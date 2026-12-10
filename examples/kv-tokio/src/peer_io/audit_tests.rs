//! Targeted regression tests for P1/P2 transport & framing hardening (K6, K7, K8, K9, K11, K15).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use quepaxa::{Frame, NodeId, OutboundClass};
use quepaxa_multi::{GroupId, OutboundBatch, shard_for};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc as tmpsc;
use tokio_rustls::TlsConnector;

use super::router::{InboundRouter, InboundSink, ShardRouter, send_outbound_batch};
use super::tcp::{inbound_routed_checked, outbound_bulk_tracked, peer_link};
use super::tcp_net::{
    InboundPolicy, spawn_tcp_inbound_routed, spawn_tcp_inbound_with_peers, spawn_tcp_inbound_with_policy,
};
use super::tests::build_test_mtls;
use super::{
    BulkItem, PeerFrame, Peers, PriorityRx, QXTP_LEN, StreamRole, dial_tcp, encode_preface, quic, read_frame,
    tls,
};

#[tokio::test]
async fn k6_group_snapshot_chunk_wire_round_trip() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let link = peer_link(0, move || dial_tcp(addr));

    let payload = Bytes::from(vec![0xab; 128 * 1024]);
    let chunk = PeerFrame::GroupSnapshotChunk {
        cluster_id: GroupId(42).to_cluster_id(),
        through: 9,
        offset: 4096,
        total_len: 1_000_000,
        data: payload.clone(),
    };
    link.send_bulk_tracked(chunk.clone(), None);

    let (mut s, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept()).await.unwrap().unwrap();
    let mut pre = [0u8; QXTP_LEN];
    s.read_exact(&mut pre).await.unwrap();
    assert_eq!(super::decode_preface(&pre).unwrap(), StreamRole::TcpPeer);
    let _hello = read_frame(&mut s).await.unwrap();
    let raw = read_frame(&mut s).await.unwrap();
    let decoded = PeerFrame::decode(raw).expect("chunk frame decodes");
    assert_eq!(decoded, chunk);
}

#[tokio::test]
async fn k7_mtls_san_uri_rejects_mismatched_node_id_and_quic_requires_mtls() {
    assert!(
        tls::quic_tls_config(&tls::TlsMode::Disabled, 0).is_err(),
        "QUIC must reject TlsMode::Disabled with no silent dev fallback"
    );

    let cfgs = build_test_mtls("k7-san", &[0, 1]);
    let (tls0, tls1) = (&cfgs[0], &cfgs[1]);

    // Node 1's inbound mTLS listener checks leaf cert SAN URI against declared QXTP hello id.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, mut rx) = tmpsc::channel(8);
    spawn_tcp_inbound_routed(listener, InboundRouter::Single(tx), Some(tls1));

    // Spoofed connection presenting Node 0's cert while sending hello NodeId(1) must be dropped.
    let raw = TcpStream::connect(addr).await.unwrap();
    let connector = TlsConnector::from(tls0.client.clone());
    let sni = tls::tls_server_name(tls0, addr);
    let mut tls_stream = connector.connect(sni, raw).await.unwrap();
    let mut spoof = Vec::new();
    spoof.extend_from_slice(&encode_preface(StreamRole::TcpPeer));
    spoof.extend_from_slice(&4u32.to_le_bytes());
    spoof.extend_from_slice(&1u32.to_le_bytes()); // spoofed NodeId(1) using Node 0's cert!
    let msg_hdr = PeerFrame::SnapshotRequest.wire_header();
    spoof.extend_from_slice(&msg_hdr);
    let _ = tls_stream.write_all(&spoof).await;
    let _ = tls_stream.flush().await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(rx.try_recv().is_err(), "spoofed QXTP NodeId must not be dispatched");

    // QUIC inbound also rejects mismatched NodeId against leaf SAN URI.
    let (ep0, client0) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), tls0).unwrap();
    let (ep1, _) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), tls1).unwrap();
    let qaddr = ep1.local_addr().unwrap();
    let (qtx, mut qrx) = tmpsc::channel(8);
    quic::spawn_quic_inbound(ep1, qtx);
    let conn = ep0.connect_with(client0, qaddr, "localhost").unwrap().await.unwrap();
    let mut uni = conn.open_uni().await.unwrap();
    let mut qhello = Vec::new();
    qhello.extend_from_slice(&encode_preface(StreamRole::QuicControl));
    qhello.extend_from_slice(&4u32.to_le_bytes());
    qhello.extend_from_slice(&1u32.to_le_bytes()); // spoofed id
    uni.write_all(&qhello).await.unwrap();
    let _ = uni.finish();
    tokio::time::timeout(Duration::from_secs(3), conn.closed())
        .await
        .expect("QUIC must close connection on SAN URI vs QXTP NodeId mismatch");
    assert!(qrx.try_recv().is_err());
}

#[tokio::test]
async fn k8_shard_router_try_send_drops_full_shard_without_blocking_sibling() {
    let (tx0, mut rx0) = tmpsc::channel(1);
    let (tx1, mut rx1) = tmpsc::channel(4);
    let router = ShardRouter::new(vec![tx0, tx1]);

    let mut cid_shard0 = None;
    let mut cid_shard1 = None;
    for c in 1..256u64 {
        let cid = GroupId(c).to_cluster_id();
        match shard_for(cid, 2) {
            0 if cid_shard0.is_none() => cid_shard0 = Some(cid),
            1 if cid_shard1.is_none() => cid_shard1 = Some(cid),
            _ => {}
        }
    }
    let c0 = cid_shard0.unwrap();
    let c1 = cid_shard1.unwrap();

    // Saturate shard 0 and keep dispatching to shard 0; dispatch returns immediately and drops.
    let f0 = PeerFrame::GroupSnapshotRequest { cluster_id: c0, slot: 1 };
    assert!(router.dispatch(0, f0.clone()).await);
    assert!(router.dispatch(0, f0.clone()).await);
    assert_eq!(router.dropped_inbound(), 1);

    // Sibling shard 1 must still receive immediately without head-of-line blocking.
    let f1 = PeerFrame::GroupSnapshotRequest { cluster_id: c1, slot: 2 };
    assert!(router.dispatch(0, f1).await);
    assert!(rx1.try_recv().is_ok());
    assert!(rx0.try_recv().is_ok());
}

#[tokio::test]
async fn k9_high_priority_queue_isolated_and_delivered_first() {
    let (hi_tx, hi_rx) = tmpsc::channel(4);
    let (lo_tx, lo_rx) = tmpsc::channel(4);
    lo_tx.send(PeerFrame::SnapshotRequest).await.unwrap();
    hi_tx
        .send(PeerFrame::GroupSnapshotRequest { cluster_id: GroupId(7).to_cluster_id(), slot: 1 })
        .await
        .unwrap();
    let mut prx = PriorityRx::new(Some(hi_rx), lo_rx);
    let first = prx.recv().await.unwrap();
    assert!(
        matches!(first, PeerFrame::GroupSnapshotRequest { cluster_id, .. } if cluster_id == GroupId(7).to_cluster_id())
    );

    // Verify send_outbound_batch pushes high_priority bulk batch even when normal DATA_QUEUE is saturated.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut peers = Peers::default();
    peers.insert(1, peer_link(0, move || dial_tcp(addr)));
    for _ in 0..super::DATA_QUEUE + 4 {
        send_outbound_batch(
            &peers,
            OutboundBatch {
                to: NodeId(1),
                class: OutboundClass::Bulk,
                high_priority: false,
                frames: vec![Frame::from_bytes(Bytes::from_static(b"normal"))],
            },
        );
    }
    let before_hi = peers.sent_bytes(1);
    send_outbound_batch(
        &peers,
        OutboundBatch {
            to: NodeId(1),
            class: OutboundClass::Bulk,
            high_priority: true,
            frames: vec![Frame::from_bytes(Bytes::from_static(b"urgent"))],
        },
    );
    assert!(
        peers.sent_bytes(1) > before_hi,
        "high_priority batch must enqueue even when normal DATA_QUEUE is saturated"
    );
}

#[tokio::test]
async fn k11_bulk_permit_guard_drops_only_after_socket_flush() {
    let (tx, rx) = tmpsc::channel(2);
    let released = Arc::new(AtomicBool::new(false));
    struct FlagGuard(Arc<AtomicBool>);
    impl Drop for FlagGuard {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    let (dial_tx, mut dial_rx) = tmpsc::channel::<tokio::io::DuplexStream>(1);
    tokio::spawn(outbound_bulk_tracked(
        0,
        move || {
            let dtx = dial_tx.clone();
            async move {
                let (client, server) = tokio::io::duplex(4096);
                let _ = dtx.send(server).await;
                Ok(client)
            }
        },
        rx,
    ));

    let payload = Bytes::from(vec![0x5a; 96 << 10]); // > 4KB duplex buffer, forces reader drain before flush
    tx.send(BulkItem::single(PeerFrame::Snapshot(payload), Some(Arc::new(FlagGuard(released.clone())))))
        .await
        .unwrap();

    let mut server = tokio::time::timeout(Duration::from_secs(2), dial_rx.recv()).await.unwrap().unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(!released.load(Ordering::Acquire), "permit must stay held while socket send/flush is incomplete");

    tokio::spawn(async move {
        let mut sink = [0u8; 4096];
        while server.read(&mut sink).await.unwrap_or(0) > 0 {}
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while !released.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("permit guard must drop once socket transmission completes");
}

#[tokio::test]
async fn k15_inbound_idle_read_timeout_closes_silent_stream() {
    let (client, mut server) = tokio::io::duplex(256);
    let (tx, _rx) = tmpsc::channel(4);
    let task = tokio::spawn(inbound_routed_checked(
        client,
        InboundRouter::Single(tx),
        None,
        Duration::from_millis(80),
    ));
    // Send valid preface + hello then stay completely silent.
    let mut buf = Vec::new();
    buf.extend_from_slice(&encode_preface(StreamRole::TcpPeer));
    buf.extend_from_slice(&4u32.to_le_bytes());
    buf.extend_from_slice(&0u32.to_le_bytes());
    server.write_all(&buf).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("silent inbound peer stream must close on idle read timeout")
        .unwrap();
}

#[tokio::test]
async fn k6_multi_chunk_over_8mib_snapshot_streams_losslessly_without_bulk_queue_drops() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let link = peer_link(0, move || dial_tcp(addr));

    // > 2 * SNAPSHOT_CHUNK_BYTES (9 MiB -> 3 chunks) sent via single BulkItem without dropping chunks 2..3!
    let total = (9 << 20) + 123;
    let payload: Vec<u8> = (0..total).map(|i| (i % 251) as u8).collect();
    let expected = Bytes::from(payload);
    let cid = GroupId(77).to_cluster_id();
    let released = Arc::new(AtomicBool::new(false));
    struct Guard(Arc<AtomicBool>);
    impl Drop for Guard {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    assert!(link.send_bulk_chunks_tracked(
        cid,
        55,
        expected.clone(),
        super::SNAPSHOT_CHUNK_BYTES,
        Some(Arc::new(Guard(released.clone()))),
    ));

    let (mut s, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept()).await.unwrap().unwrap();
    let mut pre = [0u8; QXTP_LEN];
    s.read_exact(&mut pre).await.unwrap();
    assert_eq!(super::decode_preface(&pre).unwrap(), StreamRole::TcpPeer);
    let _hello = read_frame(&mut s).await.unwrap();

    let mut reassembled = Vec::with_capacity(total);
    let mut chunk_count = 0usize;
    while reassembled.len() < total {
        let raw = tokio::time::timeout(Duration::from_secs(5), read_frame(&mut s)).await.unwrap().unwrap();
        match PeerFrame::decode(raw).unwrap() {
            PeerFrame::GroupSnapshotChunk { cluster_id, through, offset, total_len, data } => {
                assert_eq!(cluster_id, cid);
                assert_eq!(through, 55);
                assert_eq!(total_len as usize, total);
                assert_eq!(offset as usize, reassembled.len());
                reassembled.extend_from_slice(&data);
                chunk_count += 1;
            }
            other => panic!("unexpected frame: {other:?}"),
        }
    }
    assert_eq!(chunk_count, 3);
    assert_eq!(reassembled, expected.as_ref());
    tokio::time::timeout(Duration::from_secs(2), async {
        while !released.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("permit guard must release after final chunk flush");
}

#[tokio::test]
async fn k15_inbound_peer_connection_cap_enforces_limit() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, _rx) = tmpsc::channel(8);
    spawn_tcp_inbound_routed(listener, InboundRouter::Single(tx), None);

    let mut conns = Vec::with_capacity(super::MAX_INBOUND_PEER_CONNS);
    for _ in 0..super::MAX_INBOUND_PEER_CONNS {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let mut buf = Vec::new();
        buf.extend_from_slice(&encode_preface(StreamRole::TcpPeer));
        buf.extend_from_slice(&4u32.to_le_bytes());
        buf.extend_from_slice(&0u32.to_le_bytes());
        s.write_all(&buf).await.unwrap();
        conns.push(s);
    }
    // Give the accept loop a moment to hold all MAX_INBOUND_PEER_CONNS permits.
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Connection #257 must be closed immediately by the server (EOF on read).
    let mut extra = TcpStream::connect(addr).await.unwrap();
    let mut one = [0u8; 1];
    let n = tokio::time::timeout(Duration::from_secs(2), extra.read(&mut one)).await.unwrap();
    assert!(matches!(n, Ok(0) | Err(_)), "expected 257th peer connection to be dropped, got {n:?}");
    drop(conns);
}

#[tokio::test]
async fn bulk_permit_guard_releases_immediately_on_connect_error() {
    let (tx, rx) = tmpsc::channel(2);
    let released = Arc::new(AtomicBool::new(false));
    struct FlagGuard(Arc<AtomicBool>);
    impl Drop for FlagGuard {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    tokio::spawn(outbound_bulk_tracked::<tokio::io::DuplexStream, _>(
        0,
        || async { Err(std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "offline")) },
        rx,
    ));

    tx.send(BulkItem::single(PeerFrame::SnapshotRequest, Some(Arc::new(FlagGuard(released.clone())))))
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        while !released.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("snapshot permit guard must drop promptly on connect failure");
}

#[tokio::test]
async fn c1_inbound_router_drops_spoofed_packet_header_from_on_single_and_multi() {
    let wire_packet = |cluster_id: [u8; 16], hdr_from: u32, split_tail: bool| {
        let mut buf = vec![0u8; 50];
        buf[0..2].copy_from_slice(b"QP");
        buf[2] = 5;
        buf[8..24].copy_from_slice(&cluster_id);
        buf[24..28].copy_from_slice(&hdr_from.to_le_bytes());
        buf[48..50].copy_from_slice(&1u16.to_le_bytes());
        if split_tail {
            let head = Bytes::copy_from_slice(&buf[..24]);
            let tail = Bytes::copy_from_slice(&buf[24..]);
            Frame::from_parts(head, tail)
        } else {
            Frame::from_bytes(Bytes::from(buf))
        }
    };

    let cid = GroupId(17).to_cluster_id();

    // 1. InboundRouter::Single drops mismatched sender (both contiguous and 2-segment frames).
    let (single_tx, mut single_rx) = tmpsc::channel(8);
    let single = InboundRouter::Single(single_tx);
    assert!(single.dispatch(1, PeerFrame::Msg(wire_packet(cid, 2, false))).await);
    assert!(single.dispatch(1, PeerFrame::Msg(wire_packet(cid, 3, true))).await);
    assert!(single_rx.try_recv().is_err(), "Single router must drop spoofed PacketHeader.from");
    assert!(single.dispatch(1, PeerFrame::Msg(wire_packet(cid, 1, false))).await);
    assert!(matches!(single_rx.try_recv(), Ok(crate::node::Ev::Peer { from: 1, frame: PeerFrame::Msg(_) })));

    // 2. InboundRouter::Multi drops mismatched sender and forwards matching sender.
    let (shard_tx, mut shard_rx) = tmpsc::channel(8);
    let shard_router = ShardRouter::new(vec![shard_tx]);
    let multi = InboundRouter::Multi(shard_router.clone());
    assert!(multi.dispatch(1, PeerFrame::Msg(wire_packet(cid, 2, false))).await);
    assert!(multi.dispatch(1, PeerFrame::Msg(wire_packet(cid, 3, true))).await);
    assert!(shard_rx.try_recv().is_err(), "Multi router must drop spoofed PacketHeader.from");
    assert_eq!(shard_router.dropped_inbound(), 2);
    assert!(multi.dispatch(1, PeerFrame::Msg(wire_packet(cid, 1, false))).await);
    assert!(matches!(
        shard_rx.try_recv(),
        Ok(crate::multi_node::ShardEv::Peer { from: 1, frame: PeerFrame::Msg(_) })
    ));
}

#[tokio::test]
async fn tcp_hello_rejects_oversized_length_immediately_without_allocating() {
    for bad_len in [u32::MAX, super::MAX_FRAME as u32] {
        let (client, mut server) = tokio::io::duplex(256);
        let (tx, mut rx) = tmpsc::channel(4);
        let task = tokio::spawn(inbound_routed_checked(
            client,
            InboundRouter::Single(tx),
            None,
            Duration::from_secs(30),
        ));
        let mut buf = Vec::with_capacity(16);
        buf.extend_from_slice(&encode_preface(StreamRole::TcpPeer));
        buf.extend_from_slice(&bad_len.to_le_bytes());
        buf.extend_from_slice(&0u32.to_le_bytes());
        server.write_all(&buf).await.unwrap();
        // Keep `server` open to verify handshake rejects immediately on the 8-byte hello header
        // without waiting for `bad_len` payload bytes or timing out.
        tokio::time::timeout(Duration::from_millis(500), task)
            .await
            .expect("oversized hello length must reject immediately")
            .unwrap();
        assert!(rx.try_recv().is_err());
        drop(server);
    }
}

#[tokio::test]
async fn quic_lane_open_failure_exits_when_rx_closed() {
    use quinn::crypto::rustls::QuicServerConfig;
    use quinn::{Endpoint, ServerConfig, TransportConfig};

    let cfgs = build_test_mtls("quic-leak", &[0, 1]);
    let (tls0, tls1) = (&cfgs[0], &cfgs[1]);
    let (_, client_cfg) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), tls0).unwrap();
    let (ep0, _) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), tls0).unwrap();

    // Server refuses all uni streams (`max_concurrent_uni_streams = 0`), then closes the connection
    // so client `QuicRoleWriter::open` fails while `rx` is already closed.
    let quic_server = QuicServerConfig::try_from(tls1.server.clone()).unwrap();
    let mut server_cfg = ServerConfig::with_crypto(Arc::new(quic_server));
    let mut tcfg = TransportConfig::default();
    tcfg.max_concurrent_uni_streams(0u32.into());
    server_cfg.transport_config(Arc::new(tcfg));
    let ep1 = Endpoint::server(server_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
    let addr1 = ep1.local_addr().unwrap();

    tokio::spawn(async move {
        if let Some(inc) = ep1.accept().await
            && let Ok(conn) = inc.await
        {
            tokio::time::sleep(Duration::from_millis(30)).await;
            conn.close(0u32.into(), b"no streams");
        }
    });

    let (tx, rx) = tmpsc::channel(2);
    tx.send(PeerFrame::SnapshotRequest).await.unwrap();
    let tls0_owned = tls0.clone();
    let task = tokio::spawn(async move {
        quic::test_run_quic_lane(&ep0, &client_cfg, &tls0_owned, addr1, rx).await;
    });
    drop(tx);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("QUIC lane task must exit cleanly on open failure when rx is closed")
        .unwrap();
}

#[tokio::test]
async fn m4_pre_auth_flood_per_ip_cap_and_reserved_peer_slots() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, mut rx) = tmpsc::channel(16);
    let policy = InboundPolicy {
        max_total: 6,
        max_pre_auth: 4,
        max_pre_auth_per_ip: 2,
        pre_auth_timeout: Duration::from_millis(120),
        reserved_per_peer: 2,
        idle_timeout: Duration::from_secs(10),
    };
    spawn_tcp_inbound_with_policy(listener, InboundRouter::Single(tx), None, [1], policy);

    // 1. Per-source-IP pre-auth cap (2): 3rd silent pre-auth connection from 127.0.0.1 is dropped.
    let s1 = TcpStream::connect(addr).await.unwrap();
    let s2 = TcpStream::connect(addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let mut s3 = TcpStream::connect(addr).await.unwrap();
    let mut one = [0u8; 1];
    let res = tokio::time::timeout(Duration::from_millis(500), s3.read(&mut one)).await.unwrap();
    assert!(matches!(res, Ok(0) | Err(_)), "3rd pre-auth conn from same IP must be rejected: {res:?}");

    // 2. Pre-auth timeout drops silent connections s1/s2 and frees their pre-auth slots.
    let mut s1 = s1;
    let mut s2 = s2;
    for (idx, sock) in [&mut s1, &mut s2].into_iter().enumerate() {
        let r = tokio::time::timeout(Duration::from_millis(500), sock.read(&mut one)).await.unwrap();
        assert!(matches!(r, Ok(0) | Err(_)), "stalled pre-auth conn #{idx} must time out: {r:?}");
    }
    drop((s1, s2, s3));

    // 3. Saturate all 4 shared authenticated slots (6 total - 2 reserved for peer 1) with peer 999.
    async fn send_hello(s: &mut TcpStream, id: u32) {
        let mut buf = Vec::with_capacity(16);
        buf.extend_from_slice(&encode_preface(StreamRole::TcpPeer));
        buf.extend_from_slice(&4u32.to_le_bytes());
        buf.extend_from_slice(&id.to_le_bytes());
        s.write_all(&buf).await.unwrap();
    }
    let mut unknown_conns = Vec::new();
    for _ in 0..4 {
        let mut s = TcpStream::connect(addr).await.unwrap();
        send_hello(&mut s, 999).await;
        unknown_conns.push(s);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // A 5th unknown peer (999) cannot steal peer 1's reserved slots and is closed.
    let mut extra_unknown = TcpStream::connect(addr).await.unwrap();
    send_hello(&mut extra_unknown, 999).await;
    let r = tokio::time::timeout(Duration::from_millis(500), extra_unknown.read(&mut one)).await.unwrap();
    assert!(matches!(r, Ok(0) | Err(_)), "unknown peer must not take reserved slot: {r:?}");

    // Configured peer 1 still connects via its dedicated reserved slot and delivers frames.
    let mut peer1 = TcpStream::connect(addr).await.unwrap();
    send_hello(&mut peer1, 1).await;
    let hdr = PeerFrame::SnapshotRequest.wire_header();
    peer1.write_all(&hdr).await.unwrap();
    let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await.unwrap().unwrap();
    assert!(matches!(ev, crate::node::Ev::Peer { from: 1, frame: PeerFrame::SnapshotRequest }));
    drop((unknown_conns, extra_unknown, peer1));
}

#[tokio::test]
async fn m4_spawn_tcp_inbound_with_peers_and_inbound_sink_work() {
    struct TestSink(tmpsc::Sender<(u32, PeerFrame)>);
    impl InboundSink for TestSink {
        async fn deliver(&self, from: u32, frame: PeerFrame) -> bool {
            self.0.send((from, frame)).await.is_ok()
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, mut rx) = tmpsc::channel(4);
    spawn_tcp_inbound_with_peers(listener, InboundRouter::Single(tx), None, [7]);

    let mut s = TcpStream::connect(addr).await.unwrap();
    let mut buf = Vec::new();
    buf.extend_from_slice(&encode_preface(StreamRole::TcpPeer));
    buf.extend_from_slice(&4u32.to_le_bytes());
    buf.extend_from_slice(&7u32.to_le_bytes());
    buf.extend_from_slice(&PeerFrame::SnapshotRequest.wire_header());
    s.write_all(&buf).await.unwrap();
    let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await.unwrap().unwrap();
    assert!(matches!(ev, crate::node::Ev::Peer { from: 7, frame: PeerFrame::SnapshotRequest }));

    let (client, server) = tokio::io::duplex(256);
    let (stx, mut srx) = tmpsc::channel(4);
    let task = tokio::spawn(super::tcp::inbound_sink(client, TestSink(stx)));
    let mut server = server;
    server.write_all(&buf).await.unwrap();
    drop(server);
    let got = tokio::time::timeout(Duration::from_secs(2), srx.recv()).await.unwrap().unwrap();
    assert_eq!(got, (7, PeerFrame::SnapshotRequest));
    task.await.unwrap();
}
