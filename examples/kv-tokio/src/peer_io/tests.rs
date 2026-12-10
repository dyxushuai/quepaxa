use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc as tmpsc;

use super::router::InboundSink;

#[derive(Clone)]
struct TestSink(tmpsc::Sender<(u32, PeerFrame)>);

impl InboundSink for TestSink {
    async fn deliver(&self, from: u32, frame: PeerFrame) -> bool {
        self.0.send((from, frame)).await.is_ok()
    }
}

#[tokio::test]
async fn a_peer_connection_that_stops_draining_is_redialed() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (tx, rx) = tmpsc::channel(4096);
    let addr = listener.local_addr().unwrap();
    tokio::spawn(outbound(0, move || dial_tcp(addr), rx, FramePacing::Unpaced));
    // The first connection is accepted and never read, like a link that drops packets.
    let (_stuck, _) = listener.accept().await.unwrap();
    tokio::spawn(async move {
        let frame = PeerFrame::Msg(Frame::from_bytes(Bytes::from(vec![0; 64 << 10])));
        while tx.send(frame.clone()).await.is_ok() {}
    });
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
    tx.send(PeerFrame::Snapshot(Bytes::from(vec![7; LEN]))).await.unwrap();
    // About 3 MiB/s: the frame takes far longer than `STALL`, but bytes keep moving.
    let mut s = BufReader::new(s);
    let mut got = 0;
    let mut buf = vec![0; CHUNK];
    let started = std::time::Instant::now();
    while got < QXTP_LEN + 4 + 4 + 4 + 1 + LEN {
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

    // Sending a frame triggers a lazy dial and delivers the QXTP preface + hello + frame.
    link.send(PeerFrame::SnapshotRequest);
    let (mut s, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
        .await
        .expect("peer_link did not connect after queueing a frame")
        .unwrap();
    let mut pre = [0u8; QXTP_LEN];
    s.read_exact(&mut pre).await.unwrap();
    assert_eq!(decode_preface(&pre).unwrap(), StreamRole::TcpPeer);
    let hello = read_frame(&mut s).await.unwrap();
    assert_eq!(hello.as_ref(), &7u32.to_le_bytes());
    let frame = read_frame(&mut s).await.unwrap();
    assert_eq!(PeerFrame::decode(frame), Some(PeerFrame::SnapshotRequest));

    // Dropping the channel while a lazy frame is pending against an unreachable peer exits cleanly.
    let (tx, rx) = tmpsc::channel(4);
    tx.send(PeerFrame::Msg(Frame::from_bytes(Bytes::from_static(&[1, 2, 3])))).await.unwrap();
    let task = tokio::spawn(outbound_with(
        7,
        || async { Err::<tokio::io::DuplexStream, _>(io::Error::from(io::ErrorKind::ConnectionRefused)) },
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
    peers.send(1, PeerFrame::Msg(Frame::from_bytes(Bytes::from_static(b"first"))));
    peers.send(1, PeerFrame::Msg(Frame::from_bytes(Bytes::from_static(b"second"))));
    assert_eq!(rx.try_recv().unwrap(), PeerFrame::Msg(Frame::from_bytes(Bytes::from_static(b"first"))));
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
    peers.send(1, PeerFrame::Msg(Frame::from_bytes(Bytes::from_static(b"m"))));
    // OutboundClass routes Control (class 1 = 0x04), Consensus (class 0 = 0x00), Bulk (class 2 = 0x08).
    let wire = |class_code: u8| {
        let mut b = vec![b'Q', b'P', 5, class_code << 2];
        b.extend_from_slice(&[0; 46]);
        quepaxa::Outbound::new(quepaxa::NodeId(1), Frame::from_bytes(Bytes::from(b)))
    };
    peers.send_outbound(wire(1));
    peers.send_outbound(wire(0));
    peers.send_outbound(wire(2));
    assert_eq!(bulk_rx.try_recv().unwrap(), snapshot());
    assert!(bulk_rx.try_recv().is_err(), "the snapshot that did not fit was dropped");
    assert_eq!(ctrl_rx.try_recv().unwrap(), PeerFrame::Msg(wire(1).frame));
    assert!(ctrl_rx.try_recv().is_err());
    assert_eq!(data_rx.try_recv().unwrap(), PeerFrame::Msg(wire(2).frame));
    assert!(data_rx.try_recv().is_err());
    assert_eq!(msgs_rx.try_recv().unwrap(), PeerFrame::SnapshotRequest);
    assert_eq!(msgs_rx.try_recv().unwrap(), PeerFrame::Msg(Frame::from_bytes(Bytes::from_static(b"m"))));
    assert_eq!(msgs_rx.try_recv().unwrap(), PeerFrame::Msg(wire(0).frame));
    assert!(msgs_rx.try_recv().is_err());
}

#[tokio::test]
async fn frame_slab_never_reserves_from_untrusted_length_and_shrinks_after_oversized_frame() {
    let mut slab = FrameSlab::new();
    assert!(slab.capacity() >= INITIAL_SLAB);

    // Oversized length prefix > MAX_FRAME is rejected without allocating MAX_FRAME.
    let (mut client, mut server) = tokio::io::duplex(4096);
    client.write_all(&(MAX_FRAME as u32 + 1).to_le_bytes()).await.unwrap();
    let err = slab.read_frame(&mut server).await.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::Other);
    assert!(slab.capacity() <= INITIAL_SLAB * 2);

    // Valid oversized (> 256 KiB) frame grows only as bytes arrive and shrinks slab afterward.
    let mut slab = FrameSlab::new();
    let (mut client, mut server) = tokio::io::duplex(64 << 10);
    let payload = vec![0xAB; 512 << 10];
    let len = (payload.len() as u32).to_le_bytes();
    let writer = tokio::spawn(async move {
        client.write_all(&len).await.unwrap();
        client.write_all(&payload).await.unwrap();
    });
    let got = slab.read_frame(&mut server).await.unwrap();
    writer.await.unwrap();
    assert_eq!(got.len(), 512 << 10);
    assert!(
        slab.capacity() <= SHRINK_THRESHOLD,
        "slab capacity {} remained above SHRINK_THRESHOLD after draining oversized frame",
        slab.capacity()
    );
}

#[tokio::test]
async fn qxtp_preface_mismatch_closes_tcp_connection() {
    let (events, mut rx) = tmpsc::channel(8);
    let (mut client, server) = tokio::io::duplex(256);
    let task = tokio::spawn(tcp::inbound_sink(server, TestSink(events)));
    client.write_all(b"BAD!1234").await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), task).await.unwrap().unwrap();
    assert!(rx.try_recv().is_err());

    // Wrong role (QUIC role on TCP) and bad proto_ver also close immediately.
    let (events, mut rx) = tmpsc::channel(8);
    let (mut client, server) = tokio::io::duplex(256);
    let task = tokio::spawn(tcp::inbound_sink(server, TestSink(events)));
    client.write_all(&encode_preface(StreamRole::QuicControl)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), task).await.unwrap().unwrap();
    assert!(rx.try_recv().is_err());

    let (events, mut rx) = tmpsc::channel(8);
    let (mut client, server) = tokio::io::duplex(256);
    let task = tokio::spawn(tcp::inbound_sink(server, TestSink(events)));
    let mut bad_ver = encode_preface(StreamRole::TcpPeer);
    bad_ver[4] = QXTP_VERSION + 1;
    client.write_all(&bad_ver).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), task).await.unwrap().unwrap();
    assert!(rx.try_recv().is_err());
}

pub(super) fn build_test_mtls(tag: &str, node_ids: &[u32]) -> Vec<tls::TlsConfig> {
    use rcgen::{
        BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
        Issuer, KeyPair, KeyUsagePurpose, PKCS_ED25519, SanType,
    };

    let ca_key = KeyPair::generate_for(&PKCS_ED25519).unwrap();
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let mut ca_dn = DistinguishedName::new();
    ca_dn.push(DnType::CommonName, "quepaxa-test-ca");
    ca_params.distinguished_name = ca_dn;
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::from_params(&ca_params, &ca_key);

    let dir = std::env::temp_dir().join(format!("qpx-tls-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let ca_path = dir.join("ca.pem");
    std::fs::write(&ca_path, ca_cert.pem()).unwrap();

    let mut out = Vec::with_capacity(node_ids.len());
    for &id in node_ids {
        let leaf_key = KeyPair::generate_for(&PKCS_ED25519).unwrap();
        let mut leaf_params = CertificateParams::new(["localhost".to_owned()]).unwrap();
        leaf_params.subject_alt_names.push(SanType::IpAddress("127.0.0.1".parse().unwrap()));
        leaf_params.subject_alt_names.push(SanType::URI(tls::node_san_uri(id).try_into().unwrap()));
        leaf_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        leaf_params.extended_key_usages =
            vec![ExtendedKeyUsagePurpose::ServerAuth, ExtendedKeyUsagePurpose::ClientAuth];
        let leaf_cert = leaf_params.signed_by(&leaf_key, &issuer).unwrap();
        let cert_path = dir.join(format!("cert-{id}.pem"));
        let key_path = dir.join(format!("key-{id}.pem"));
        std::fs::write(&cert_path, leaf_cert.pem()).unwrap();
        std::fs::write(&key_path, leaf_key.serialize_pem()).unwrap();
        out.push(
            tls::build_tls_config_for_node(
                &tls::TlsMode::Custom { ca: ca_path.clone(), cert: cert_path, key: key_path },
                id,
            )
            .unwrap()
            .unwrap(),
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
    out
}

#[tokio::test]
async fn alpn_mismatch_rejected_on_tcp_mtls_and_quic() {
    use quinn::crypto::rustls::QuicClientConfig;
    use std::sync::Arc;
    use tokio_rustls::TlsConnector;

    let tls = build_test_mtls("alpn", &[0]).into_iter().next().unwrap();

    let mut wrong_alpn_client = (*tls.client).clone();
    wrong_alpn_client.alpn_protocols = vec![b"wrong-alpn/99".to_vec()];
    let wrong_alpn_client = Arc::new(wrong_alpn_client);

    // 1. TCP mTLS rejects wrong ALPN during TLS 1.3 handshake.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (events, mut rx) = tmpsc::channel(8);
    spawn_tcp_inbound_sink(listener, TestSink(events), Some(&tls), []);

    let raw = TcpStream::connect(addr).await.unwrap();
    let connector = TlsConnector::from(wrong_alpn_client.clone());
    let sni = tls::tls_server_name(&tls, addr);
    let res = tokio::time::timeout(Duration::from_secs(3), connector.connect(sni, raw)).await.unwrap();
    assert!(res.is_err(), "TCP mTLS accepted peer with mismatched ALPN");
    assert!(rx.try_recv().is_err());

    // 2. QUIC rejects wrong ALPN during TLS 1.3 handshake.
    let (ep_client, _) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), &tls).unwrap();
    let (ep_server, _) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), &tls).unwrap();
    let addr1 = ep_server.local_addr().unwrap();
    let (events, mut rx) = tmpsc::channel(8);
    quic::spawn_quic_inbound_sink(ep_server, TestSink(events));

    let bad_qclient =
        quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(wrong_alpn_client).unwrap()));
    let connecting = ep_client.connect_with(bad_qclient, addr1, "localhost").unwrap();
    let res = tokio::time::timeout(Duration::from_secs(3), connecting).await.unwrap();
    assert!(res.is_err(), "QUIC accepted peer with mismatched ALPN");
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn qxtp_preface_mismatch_closes_quic_connection() {
    let cfgs = build_test_mtls("preface", &[0, 1]);
    let (tls0, tls1) = (&cfgs[0], &cfgs[1]);
    let (ep0, client0) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), tls0).unwrap();
    let (ep1, _) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), tls1).unwrap();
    let addr1 = ep1.local_addr().unwrap();
    let (events, mut rx) = tmpsc::channel(8);
    quic::spawn_quic_inbound_sink(ep1, TestSink(events));

    let cases: [[u8; QXTP_LEN]; 3] = [
        *b"BAD!1234",
        {
            let mut v = encode_preface(StreamRole::QuicControl);
            v[4] = QXTP_VERSION + 1;
            v
        },
        encode_preface(StreamRole::TcpPeer),
    ];

    for preface in cases {
        let conn = ep0.connect_with(client0.clone(), addr1, "localhost").unwrap().await.unwrap();
        let mut uni = conn.open_uni().await.unwrap();
        let mut hdr = [0u8; QXTP_LEN + 4];
        hdr[..QXTP_LEN].copy_from_slice(&preface);
        uni.write_all(&hdr).await.unwrap();
        let _ = uni.finish();
        tokio::time::timeout(Duration::from_secs(3), conn.closed())
            .await
            .expect("QUIC server did not close connection on invalid QXTP preface");
    }
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn tcp_mtls_custom_pem_and_quic_four_streams_with_slab_shrink() {
    // 1. Explicit PEM CA/cert/key (`TlsMode::Custom` with SAN URI binding) over TCP mTLS.
    let cfgs = build_test_mtls("custom-tcp-quic", &[0, 1, 2]);
    let (tls0, tls1, tls2) = (&cfgs[0], &cfgs[1], &cfgs[2]);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (events, mut rx) = tmpsc::channel(16);
    spawn_tcp_inbound_sink(listener, TestSink(events), Some(tls2), [1]);
    let (peers, _) = tcp_peers(1, [(1, "127.0.0.1:0".parse().unwrap()), (2, addr)], Some(tls1));
    let two_seg = Frame::from_parts(Bytes::from_static(b"QP\x05\x00"), Bytes::from(vec![0x3Cu8; 3072]));
    peers.send(2, PeerFrame::Msg(two_seg.clone()));
    let ev = tokio::time::timeout(Duration::from_secs(3), rx.recv()).await.unwrap().unwrap();
    assert!(matches!(ev, (1, PeerFrame::Msg(f)) if f == two_seg));

    // 2. QUIC all 4 streams (`Control`, `Consensus`, `Bulk`, `Snapshot`) + 2-segment `write_chunks`
    //    + oversized `> 256 KiB` snapshot delivery (`FrameSlab` shrink on receiver).
    let (ep0, client0) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), tls0).unwrap();
    let (ep1, _) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), tls1).unwrap();
    let addr1 = ep1.local_addr().unwrap();
    let (events, mut rx) = tmpsc::channel(32);
    quic::spawn_quic_inbound_sink(ep1, TestSink(events));
    let qpeers = quic::quic_peers(0, &ep0, &client0, tls0, [(1, addr1)]);

    let wire_with_class = |class_code: u8, fill: u8, tail_len: usize| {
        let mut head = vec![b'Q', b'P', 5, class_code << 2];
        head.extend_from_slice(&[fill; 46]);
        Frame::from_parts(Bytes::from(head), Bytes::from(vec![fill; tail_len]))
    };
    let ctrl_frame = wire_with_class(1, 0x11, 0);
    let consensus_frame = wire_with_class(0, 0x22, 1500);
    let bulk_frame = wire_with_class(2, 0x33, 2048);
    let big_snap = Bytes::from(vec![0x44u8; 320 << 10]); // > 256 KiB triggers FrameSlab shrink

    qpeers.send_outbound(quepaxa::Outbound::new(quepaxa::NodeId(1), ctrl_frame.clone()));
    qpeers.send_outbound(quepaxa::Outbound::new(quepaxa::NodeId(1), consensus_frame.clone()));
    qpeers.send_outbound(quepaxa::Outbound::new(quepaxa::NodeId(1), bulk_frame.clone()));
    qpeers.send(1, PeerFrame::Snapshot(big_snap.clone()));

    let mut got = Vec::new();
    for _ in 0..4 {
        let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.unwrap().unwrap();
        got.push(ev);
    }
    assert!(got.iter().any(|e| matches!(e, (0, PeerFrame::Msg(f)) if *f == ctrl_frame)));
    assert!(got.iter().any(|e| matches!(e, (0, PeerFrame::Msg(f)) if *f == consensus_frame)));
    assert!(got.iter().any(|e| matches!(e, (0, PeerFrame::Msg(f)) if *f == bulk_frame)));
    assert!(got.iter().any(|e| matches!(e, (0, PeerFrame::Snapshot(s)) if *s == big_snap)));

    // Direct FrameSlab check over quinn::RecvStream confirming capacity shrinks <= SHRINK_THRESHOLD.
    let (ep_a, client_a) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), tls0).unwrap();
    let (ep_b, _) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), tls1).unwrap();
    let addr_b = ep_b.local_addr().unwrap();
    let server_task = tokio::spawn(async move {
        let conn = ep_b.accept().await.unwrap().await.unwrap();
        let mut recv = conn.accept_uni().await.unwrap();
        let mut slab = FrameSlab::new();
        let frame = slab.read_frame(&mut recv).await.unwrap();
        (frame.len(), slab.capacity())
    });
    let conn = ep_a.connect_with(client_a, addr_b, "localhost").unwrap().await.unwrap();
    let mut uni = conn.open_uni().await.unwrap();
    let len = (320u32 << 10).to_le_bytes();
    uni.write_all(&len).await.unwrap();
    uni.write_all(&big_snap).await.unwrap();
    let _ = uni.finish();
    let (got_len, cap) = tokio::time::timeout(Duration::from_secs(5), server_task).await.unwrap().unwrap();
    assert_eq!(got_len, 320 << 10);
    assert!(cap <= SHRINK_THRESHOLD, "QUIC FrameSlab capacity {cap} exceeded {SHRINK_THRESHOLD}");
}

#[tokio::test]
async fn tcp_mtls_and_quic_four_streams_round_trip_two_segment_frames() {
    let cfgs = build_test_mtls("two-seg", &[0, 1]);
    let (tls0, tls1) = (&cfgs[0], &cfgs[1]);

    // 1. TCP mTLS with 2-segment Frame.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (events, mut rx) = tmpsc::channel(16);
    spawn_tcp_inbound_sink(listener, TestSink(events), Some(tls1), [0]);
    let (peers, _) = tcp_peers(0, [(0, "127.0.0.1:0".parse().unwrap()), (1, addr)], Some(tls0));
    let two_seg = Frame::from_parts(Bytes::from_static(b"QP\x05\x00"), Bytes::from(vec![5u8; 4096]));
    peers.send(1, PeerFrame::Msg(two_seg.clone()));
    let ev = tokio::time::timeout(Duration::from_secs(3), rx.recv()).await.unwrap().unwrap();
    assert!(matches!(ev, (0, PeerFrame::Msg(f)) if f == two_seg));

    // 2. QUIC 4 streams (`Control`, `Consensus`, `Bulk`, `Snapshot`) with mTLS SAN URI binding.
    let (ep0, client0) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), tls0).unwrap();
    let (ep1, _) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), tls1).unwrap();
    let addr1 = ep1.local_addr().unwrap();
    let (events, mut rx) = tmpsc::channel(16);
    quic::spawn_quic_inbound_sink(ep1, TestSink(events));
    let qpeers = quic::quic_peers(0, &ep0, &client0, tls0, [(1, addr1)]);
    qpeers.send(1, PeerFrame::Msg(two_seg.clone()));
    let ev = tokio::time::timeout(Duration::from_secs(3), rx.recv()).await.unwrap().unwrap();
    assert!(matches!(ev, (0, PeerFrame::Msg(f)) if f == two_seg));
}
