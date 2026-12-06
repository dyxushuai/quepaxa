use super::*;

#[tokio::test]
async fn a_peer_connection_that_stops_draining_is_redialed() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (tx, rx) = tmpsc::channel(4096);
    let addr = listener.local_addr().unwrap();
    tokio::spawn(outbound(0, move || dial_tcp(addr), rx, FramePacing::Unpaced));
    // The first connection is accepted and never read, like a link that drops packets.
    let (_stuck, _) = listener.accept().await.unwrap();
    tokio::spawn(async move { while tx.send(vec![0; 64 << 10]).await.is_ok() {} });
    let redial = tokio::time::timeout(Duration::from_secs(5), listener.accept()).await;
    assert!(redial.is_ok(), "the sender kept waiting on a connection that drains nothing");
}

#[tokio::test]
async fn a_large_frame_to_a_slow_but_draining_peer_is_not_cut_off() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (tx, rx) = tmpsc::channel(4);
    let addr = listener.local_addr().unwrap();
    tokio::spawn(outbound(0, move || dial_tcp(addr), rx, FramePacing::Paced));
    let (s, _) = listener.accept().await.unwrap();
    const LEN: usize = 16 << 20; // a large snapshot
    tx.send(vec![7; LEN]).await.unwrap();
    // About 3 MiB/s: the frame takes far longer than `STALL`, but bytes keep moving.
    let mut s = BufReader::new(s);
    let mut got = 0;
    let mut buf = vec![0; CHUNK];
    let started = std::time::Instant::now();
    while got < 4 + 4 + LEN {
        let n = s.read(&mut buf).await.unwrap();
        assert!(n > 0, "the connection was given up after {got} bytes");
        got += n;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(started.elapsed() > STALL, "the link was not slow enough to test anything");
}

#[tokio::test]
async fn peer_link_dials_lazily_on_first_frame() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let link = peer_link(7, move || dial_tcp(addr));

    // No frame queued yet: peer_link must not connect eagerly.
    assert!(
        tokio::time::timeout(Duration::from_millis(80), listener.accept()).await.is_err(),
        "peer_link dialed before any frame was queued"
    );

    // Sending a frame triggers a lazy dial and delivers the hello + frame.
    link.send(PeerFrame::SnapshotRequest);
    let (mut s, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
        .await
        .expect("peer_link did not connect after queueing a frame")
        .unwrap();
    let hello = read_frame(&mut s).await.unwrap();
    assert_eq!(hello.as_ref(), &7u32.to_le_bytes());
    let frame = read_frame(&mut s).await.unwrap();
    assert!(!frame.is_empty());

    // Dropping the channel while a lazy frame is pending against an unreachable peer exits cleanly.
    let (tx, rx) = tmpsc::channel(4);
    tx.send(vec![1, 2, 3]).await.unwrap();
    let task = tokio::spawn(outbound_with(
        7,
        || async {
            Err::<tokio::io::DuplexStream, _>(std::io::Error::from(std::io::ErrorKind::ConnectionRefused))
        },
        rx,
        FramePacing::Unpaced,
        DialMode::Lazy,
    ));
    tokio::time::sleep(Duration::from_millis(20)).await;
    drop(tx);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("outbound_with leaked after receiver closed")
        .unwrap();
}

#[test]
fn a_full_peer_queue_drops_frames_instead_of_blocking() {
    let mut peers = Peers::default();
    // Nothing drains these queues, like a peer that is unreachable.
    let (msgs, mut rx) = tmpsc::channel(1);
    let (bulk, _bulk) = tmpsc::channel(1);
    peers.insert(1, PeerLink::new(msgs.clone(), msgs.clone(), msgs, bulk));
    peers.send(1, PeerFrame::Msg(Bytes::from_static(b"first")));
    peers.send(1, PeerFrame::Msg(Bytes::from_static(b"second")));
    assert_eq!(rx.try_recv().unwrap(), PeerFrame::Msg(Bytes::from_static(b"first")).encode());
    assert!(rx.try_recv().is_err(), "the frame that did not fit was dropped");
}

#[test]
fn snapshots_take_the_bulk_queue_and_nothing_else_does() {
    let mut peers = Peers::default();
    let (ctrl, mut ctrl_rx) = tmpsc::channel(8);
    let (msgs, mut msgs_rx) = tmpsc::channel(8);
    let (data, mut data_rx) = tmpsc::channel(8);
    let (bulk, mut bulk_rx) = tmpsc::channel(1);
    peers.insert(1, PeerLink::new(ctrl, msgs, data, bulk));
    let snapshot = || PeerFrame::Snapshot(Bytes::from_static(b"state"));
    peers.send(1, snapshot());
    peers.send(1, snapshot());
    // The full bulk queue does not hold messages back.
    peers.send(1, PeerFrame::SnapshotRequest);
    peers.send(1, PeerFrame::Msg(Bytes::from_static(b"m")));
    // OutboundClass routes Control (class 1 = 0x04), Consensus (class 0 = 0x00), Bulk (class 2 = 0x08).
    let wire = |class_code: u8| {
        let mut b = vec![b'Q', b'P', 4, class_code << 2];
        b.extend_from_slice(&[0; 34]);
        quepaxa::Outbound { to: quepaxa::NodeId(1), frame: quepaxa::Frame::from_bytes(Bytes::from(b)) }
    };
    peers.send_outbound(wire(1));
    peers.send_outbound(wire(0));
    peers.send_outbound(wire(2));
    assert_eq!(bulk_rx.try_recv().unwrap(), snapshot().encode());
    assert!(bulk_rx.try_recv().is_err(), "the snapshot that did not fit was dropped");
    assert_eq!(ctrl_rx.try_recv().unwrap(), PeerFrame::Msg(wire(1).frame.into_bytes()).encode());
    assert!(ctrl_rx.try_recv().is_err());
    assert_eq!(data_rx.try_recv().unwrap(), PeerFrame::Msg(wire(2).frame.into_bytes()).encode());
    assert!(data_rx.try_recv().is_err());
    assert_eq!(msgs_rx.try_recv().unwrap(), PeerFrame::SnapshotRequest.encode());
    assert_eq!(msgs_rx.try_recv().unwrap(), PeerFrame::Msg(Bytes::from_static(b"m")).encode());
    assert_eq!(msgs_rx.try_recv().unwrap(), PeerFrame::Msg(wire(0).frame.into_bytes()).encode());
    assert!(msgs_rx.try_recv().is_err());
}
