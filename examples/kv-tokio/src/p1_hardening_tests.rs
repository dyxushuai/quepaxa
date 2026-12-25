//! Targeted P1 regression tests for KV-H5 (client write timeout/abort), KV-H6 (QUIC pre-auth,
//! peer slot pool, uni-stream cap, open_uni stall), and KV-H7 (gRPC/ops Txn caps & tonic limits).

use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{mpsc as tmpsc, oneshot};

use crate::client::{AuthPolicy, Cmd, Reply, serve_line_with_timeouts};
use crate::grpc::{EtcdKv, KvServer};
use crate::ops::{MAX_TXN_OPS, MAX_TXN_SCANS, RangeReq, Request};
use crate::pb::etcdserverpb::kv_client::KvClient;
use crate::pb::etcdserverpb::kv_server::Kv;
use crate::pb::etcdserverpb::{PutRequest, RangeRequest, RequestOp, TxnRequest, request_op};
use crate::peer_io::{
    PeerFrame, QXTP_LEN, StreamRole, encode_preface,
    quic::{self, MAX_QUIC_UNI_STREAMS_PER_CONN, QuicInboundPolicy},
    router::InboundSink,
    tls,
};
use crate::{grpc_max_decoding_message_size, grpc_server_builder};

#[derive(Debug)]
struct TestClientEv {
    #[expect(dead_code, reason = "channel keeps reply alive to simulate stalled node/slow-loris")]
    cmd: Cmd,
    #[expect(dead_code, reason = "channel keeps reply alive to simulate stalled node/slow-loris")]
    reply: oneshot::Sender<Reply>,
}

impl From<(Cmd, oneshot::Sender<Reply>)> for TestClientEv {
    fn from((cmd, reply): (Cmd, oneshot::Sender<Reply>)) -> Self {
        Self { cmd, reply }
    }
}

#[derive(Clone)]
struct QuicSink(tmpsc::Sender<(u32, PeerFrame)>);

impl InboundSink for QuicSink {
    async fn deliver(&self, from: u32, frame: PeerFrame) -> bool {
        self.0.send((from, frame)).await.is_ok()
    }
}

fn build_test_mtls(tag: &str, node_ids: &[u32]) -> Vec<tls::TlsConfig> {
    use rcgen::{
        BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
        Issuer, KeyPair, KeyUsagePurpose, PKCS_ED25519, SanType,
    };

    let ca_key = KeyPair::generate_for(&PKCS_ED25519).unwrap();
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let mut ca_dn = DistinguishedName::new();
    ca_dn.push(DnType::CommonName, "quepaxa-p1-test-ca");
    ca_params.distinguished_name = ca_dn;
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::from_params(&ca_params, &ca_key);

    let dir = std::env::temp_dir().join(format!("qpx-p1-tls-{tag}-{}", std::process::id()));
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
async fn kv_h5_slow_loris_write_timeout_and_reader_exit_abort_writer() {
    // 1. Reader exits while writer is blocked waiting on an unanswered reply: writer must abort
    //    within `write_timeout` instead of pinning the connection slot forever.
    let (client, server) = tokio::io::duplex(64);
    let (client_r, mut client_w) = tokio::io::split(client);
    let (srv_r, srv_w) = tokio::io::split(server);
    let (events, mut rx) = tmpsc::channel::<TestClientEv>(8);
    let srv = tokio::spawn(serve_line_with_timeouts(
        srv_r,
        srv_w,
        events,
        AuthPolicy::admin(None),
        Duration::from_millis(80),
    ));
    client_w.write_all(b"GET k\n").await.unwrap();
    let _ev = tokio::time::timeout(Duration::from_secs(1), rx.recv()).await.unwrap().unwrap();
    // Client half-closes its write direction while keeping read half open (and server never answers).
    client_w.shutdown().await.unwrap();
    drop(client_w);
    tokio::time::timeout(Duration::from_secs(1), srv)
        .await
        .expect("serve_line must abort stalled writer on reader exit")
        .unwrap();
    drop(client_r);

    // 2. Client never reads while server replies exceed the tiny duplex buffer (even with the
    //    client write half kept open): writer write/flush timeout must fire and tear down `srv2`.
    let (client2, server2) = tokio::io::duplex(64);
    let (mut client_r2, mut client_w2) = tokio::io::split(client2);
    let (srv_r2, srv_w2) = tokio::io::split(server2);
    let (events2, mut rx2) = tmpsc::channel::<TestClientEv>(64);
    let srv2 = tokio::spawn(serve_line_with_timeouts(
        srv_r2,
        srv_w2,
        events2,
        AuthPolicy::admin(None),
        Duration::from_millis(80),
    ));
    // Send invalid lines so server writes >64B error replies directly without needing `events2`.
    client_w2.write_all(b"BAD\n").await.unwrap();
    while rx2.try_recv().is_ok() {}
    tokio::time::timeout(Duration::from_secs(1), srv2)
        .await
        .expect("slow-loris unread socket must close on write timeout")
        .unwrap();
    let mut buf = [0u8; 64];
    let _ = client_r2.read(&mut buf).await;
    drop(client_w2);
}

#[tokio::test]
async fn kv_h6_quic_pre_auth_reserved_slots_and_uni_stream_cap() {
    assert_eq!(MAX_QUIC_UNI_STREAMS_PER_CONN, 32);
    let cfgs = build_test_mtls("kv-h6-quic", &[0, 1, 2, 999]);
    let (tls0, tls1, tls2, tls_unknown) = (&cfgs[0], &cfgs[1], &cfgs[2], &cfgs[3]);

    let (ep_srv, _) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), tls1).unwrap();
    let srv_addr = ep_srv.local_addr().unwrap();
    let (tx, mut rx) = tmpsc::channel(32);
    let policy = QuicInboundPolicy {
        max_total: 4,
        max_pre_auth: 4,
        max_pre_auth_per_ip: 2,
        pre_auth_timeout: Duration::from_millis(180),
        reserved_per_peer: 2, // 2 reserved for peer 0, 2 shared
        max_uni_streams: 2,
        idle_timeout: Duration::from_secs(10),
    };
    quic::spawn_quic_inbound_with_policy(ep_srv, QuicSink(tx), [0], policy);

    let (ep0, cli0) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), tls0).unwrap();
    let (ep2, cli2) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), tls2).unwrap();
    let (ep_u, cli_u) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), tls_unknown).unwrap();

    // 1. Per-IP pre-auth cap (2): 2 silent connections stay in pre-auth; 3rd is refused immediately,
    //    and the 2 silent pre-auth connections time out within `pre_auth_timeout`.
    let c_pre1 = ep2.connect_with(cli2.clone(), srv_addr, "localhost").unwrap().await.unwrap();
    let c_pre2 = ep2.connect_with(cli2.clone(), srv_addr, "localhost").unwrap().await.unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    let c_pre3 = ep2.connect_with(cli2.clone(), srv_addr, "localhost").unwrap().await;
    assert!(c_pre3.is_err(), "3rd concurrent pre-auth QUIC connection from same IP must be refused");
    tokio::time::timeout(Duration::from_secs(2), c_pre1.closed()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), c_pre2.closed()).await.unwrap();

    // 2. Unknown peer 999 saturates both shared slots (2), and 3rd unknown connection is rejected
    //    while configured peer 0 still connects via its reserved slot.
    let mut unknown_conns = Vec::new();
    for _ in 0..2 {
        let c = ep_u.connect_with(cli_u.clone(), srv_addr, "localhost").unwrap().await.unwrap();
        let mut uni = c.open_uni().await.unwrap();
        let mut hdr = [0u8; QXTP_LEN + 4];
        hdr[..QXTP_LEN].copy_from_slice(&encode_preface(StreamRole::QuicControl));
        hdr[QXTP_LEN..].copy_from_slice(&999u32.to_le_bytes());
        uni.write_all(&hdr).await.unwrap();
        unknown_conns.push((c, uni));
    }
    tokio::time::sleep(Duration::from_millis(40)).await;
    let extra_u = ep_u.connect_with(cli_u, srv_addr, "localhost").unwrap().await.unwrap();
    let mut extra_uni = extra_u.open_uni().await.unwrap();
    let mut hdr_u = [0u8; QXTP_LEN + 4];
    hdr_u[..QXTP_LEN].copy_from_slice(&encode_preface(StreamRole::QuicControl));
    hdr_u[QXTP_LEN..].copy_from_slice(&999u32.to_le_bytes());
    let _ = extra_uni.write_all(&hdr_u).await;
    tokio::time::timeout(Duration::from_secs(2), extra_u.closed())
        .await
        .expect("unknown peer must not take peer 0's reserved slot");

    // 3. Configured peer 0 connects on its reserved slot and is capped at `max_uni_streams = 2`:
    //    2 silent uni streams saturate the cap, blocking a 3rd uni stream until one closes.
    let c0 = ep0.connect_with(cli0, srv_addr, "localhost").unwrap().await.unwrap();
    let qxtp_hdr = || {
        let mut hdr = [0u8; QXTP_LEN + 4];
        hdr[..QXTP_LEN].copy_from_slice(&encode_preface(StreamRole::QuicControl));
        hdr[QXTP_LEN..].copy_from_slice(&0u32.to_le_bytes());
        hdr
    };
    let mut s1 = c0.open_uni().await.unwrap();
    s1.write_all(&qxtp_hdr()).await.unwrap();
    let mut s2 = c0.open_uni().await.unwrap();
    s2.write_all(&qxtp_hdr()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;

    let mut s3 = c0.open_uni().await.unwrap();
    let frame = PeerFrame::SnapshotRequest;
    let mut msg = qxtp_hdr().to_vec();
    msg.extend_from_slice(&frame.wire_header());
    s3.write_all(&msg).await.unwrap();
    let _ = s3.finish();

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(rx.try_recv().is_err(), "3rd uni stream must wait while max_uni_streams=2 are open");

    // Closing s1 frees a uni-stream permit so s3 is accepted and delivers its frame.
    let _ = s1.finish();
    let got = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await.unwrap().unwrap();
    assert_eq!(got, (0, PeerFrame::SnapshotRequest));
    drop((s2, c0, unknown_conns));
}

#[tokio::test]
async fn kv_h6_quic_open_uni_times_out_when_peer_refuses_streams() {
    use quinn::crypto::rustls::QuicServerConfig;
    use quinn::{Endpoint, ServerConfig, TransportConfig};

    let cfgs = build_test_mtls("kv-h6-open-stall", &[0, 1]);
    let (tls0, tls1) = (&cfgs[0], &cfgs[1]);
    let (ep0, client_cfg) = quic::bind_endpoint("127.0.0.1:0".parse().unwrap(), tls0).unwrap();

    // Server keeps connection open while granting 0 uni streams -> `open_uni()` stalls until STALL.
    let quic_server = QuicServerConfig::try_from(tls1.server.clone()).unwrap();
    let mut server_cfg = ServerConfig::with_crypto(Arc::new(quic_server));
    let mut tcfg = TransportConfig::default();
    tcfg.max_concurrent_uni_streams(0u32.into());
    server_cfg.transport_config(Arc::new(tcfg));
    let ep1 = Endpoint::server(server_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
    let addr1 = ep1.local_addr().unwrap();

    let _srv = tokio::spawn(async move {
        if let Some(inc) = ep1.accept().await
            && let Ok(conn) = inc.await
        {
            tokio::time::sleep(Duration::from_secs(5)).await;
            drop(conn);
        }
    });

    let (tx, rx) = tmpsc::channel(2);
    tx.send(PeerFrame::SnapshotRequest).await.unwrap();
    let tls0_owned = tls0.clone();
    let lane = tokio::spawn(async move {
        quic::test_run_quic_lane(&ep0, &client_cfg, &tls0_owned, addr1, rx).await;
    });
    tokio::time::sleep(Duration::from_millis(2250)).await;
    drop(tx);
    tokio::time::timeout(Duration::from_secs(3), lane)
        .await
        .expect("open_uni stall timeout must let QUIC lane recover/exit within STALL")
        .unwrap();
}

#[tokio::test]
async fn kv_h7_grpc_and_ops_enforce_txn_op_and_scan_caps_and_tonic_limits() {
    let put_op = |i: usize| RequestOp {
        request: Some(request_op::Request::RequestPut(PutRequest {
            key: format!("k{i}").into_bytes(),
            value: b"v".to_vec(),
            ..Default::default()
        })),
    };
    let range_op = || RequestOp {
        request: Some(request_op::Request::RequestRange(RangeRequest {
            key: b"a".to_vec(),
            range_end: b"z".to_vec(),
            ..Default::default()
        })),
    };

    let (ev_tx, mut ev_rx) = tmpsc::channel(8);
    let svc = EtcdKv::new(ev_tx.clone(), [1; 16], 0);

    // 1. Over MAX_TXN_OPS in success/failure/compare rejected before hitting event loop.
    let too_many_puts = TxnRequest {
        compare: Vec::new(),
        success: (0..=MAX_TXN_OPS).map(put_op).collect(),
        failure: Vec::new(),
    };
    let err = svc.txn(tonic::Request::new(too_many_puts)).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(ev_rx.try_recv().is_err());

    // 2. Over MAX_TXN_SCANS range scans rejected before hitting event loop.
    let too_many_scans = TxnRequest {
        compare: Vec::new(),
        success: (0..=MAX_TXN_SCANS).map(|_| range_op()).collect(),
        failure: Vec::new(),
    };
    let err = svc.txn(tonic::Request::new(too_many_scans)).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(ev_rx.try_recv().is_err());

    // 3. Request::decode enforces the same caps while allowing exact bounds.
    let ok_txn = Request::Txn {
        compares: Vec::new(),
        success: (0..MAX_TXN_SCANS)
            .map(|_| Request::Range(RangeReq::key(b"k")))
            .chain((0..(MAX_TXN_OPS - MAX_TXN_SCANS)).map(|i| Request::Put {
                key: format!("p{i}").into_bytes(),
                value: Vec::new(),
                prev_kv: false,
            }))
            .collect(),
        failure: Vec::new(),
    };
    assert_eq!(Request::decode(&ok_txn.encode()), Some(ok_txn));

    let bad_ops_txn = Request::Txn {
        compares: Vec::new(),
        success: (0..=MAX_TXN_OPS)
            .map(|i| Request::Put { key: format!("p{i}").into_bytes(), value: Vec::new(), prev_kv: false })
            .collect(),
        failure: Vec::new(),
    };
    assert_eq!(Request::decode(&bad_ops_txn.encode()), None);

    let bad_scans_txn = Request::Txn {
        compares: Vec::new(),
        success: (0..MAX_TXN_SCANS).map(|_| Request::Range(RangeReq::key(b"k"))).collect(),
        failure: vec![Request::Range(RangeReq::key(b"k"))],
    };
    assert_eq!(Request::decode(&bad_scans_txn.encode()), None);

    // 4. Tonic server builder + max_decoding_message_size rejects oversized gRPC message at wire boundary.
    let max_msg = grpc_max_decoding_message_size(1 << 20);
    assert_eq!(max_msg, (1 << 20) + 256 * 1024);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let service = KvServer::new(EtcdKv::new(ev_tx, [1; 16], 0)).max_decoding_message_size(max_msg);
    let srv_task = tokio::spawn(async move {
        grpc_server_builder()
            .add_service(service)
            .serve_with_shutdown(addr, async move {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
    });
    let endpoint = format!("http://{addr}");
    let mut client = None;
    for _ in 0..40 {
        if let Ok(c) = KvClient::connect(endpoint.clone()).await {
            client = Some(c);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let mut client = client.expect("connect to test tonic server");
    let big_put = PutRequest { key: b"k".to_vec(), value: vec![0x55; max_msg + 1024], ..Default::default() };
    let status = client.put(big_put).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::OutOfRange);
    assert!(ev_rx.try_recv().is_err(), "oversized gRPC request must be rejected before EtcdKv");
    let _ = shutdown_tx.send(());
    srv_task.await.unwrap();
}
