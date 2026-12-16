use quepaxa::{Replica, Timestamp};

use super::*;

fn args(line: &str) -> Result<Args, String> {
    match parse_args(line.split_whitespace().map(str::to_owned))? {
        ParseOutcome::Args(a) => Ok(*a),
        ParseOutcome::Help => Err("unexpected help".to_owned()),
    }
}

#[test]
fn a_replica_listed_twice_is_rejected() {
    let base = "--id 0 --client 127.0.0.1:1 --data d --members 0=127.0.0.1:2,1=127.0.0.1:3";
    assert!(args(base).is_ok());
    assert!(args(&format!("{base} --peers 2=127.0.0.1:4")).is_ok());
    let twice = args(&format!("{base} --peers 1=127.0.0.1:4")).err().unwrap();
    assert!(twice.contains("replica 1 is listed twice"), "{twice}");
    assert!(args("--id 0 --client 127.0.0.1:1 --data d --members 0=127.0.0.1:2,0=127.0.0.1:3").is_err());
}

#[test]
fn wan_timers_reach_the_replica_config() {
    let base = "--id 0 --client 127.0.0.1:1 --data d --members 0=127.0.0.1:2";
    let wan = config(&args(&format!("{base} --retransmit-ms 400 --hedge-max-ms 3000")).unwrap());
    assert_eq!(
        (wan.retransmit_interval, wan.hedge_max),
        (Duration::from_millis(400), Duration::from_secs(3))
    );
    let pinned = config(&args(&format!("{base},1=127.0.0.1:3 --leader-order 1,0")).unwrap());
    assert_eq!(pinned.leader_order, vec![NodeId(1), NodeId(0)], "the leader stays pinned");
    let plain = config(&args(base).unwrap());
    let default = Config::new([0; 16], NodeId(0), vec![NodeId(0)], [0; 32]);
    assert_eq!(
        (plain.retransmit_interval, plain.hedge_max),
        (default.retransmit_interval, default.hedge_max)
    );
    let zero = config(&args(&format!("{base} --hedge-max-ms 0")).unwrap());
    assert!(
        wan.placement.is_none()
            && config(&args(&format!("{base} --placement on")).unwrap()).placement.is_some()
    );
    assert!(args(&format!("{base} --placement yes")).is_err());
    let periods = config(&args(&format!("{base} --placement on --placement-periods 30000,120000")).unwrap())
        .placement
        .unwrap();
    assert_eq!((periods.sustain, periods.hold), (Duration::from_secs(30), Duration::from_secs(120)));
    assert!(args(&format!("{base} --placement-periods 30000")).is_err());
    assert_eq!(config(&args(&format!("{base} --max-in-flight-slots 10")).unwrap()).max_in_flight_slots, 10);
    assert_eq!(plain.max_in_flight_slots, default.max_in_flight_slots);
    let pinned_delay = config(&args(&format!("{base} --hedge-min-ms 3000 --hedge-max-ms 3000")).unwrap());
    assert_eq!((pinned_delay.hedge_min, plain.hedge_min), (Duration::from_secs(3), default.hedge_min));
    assert_eq!(wan.inline_batch_bytes, 1024);
    assert_eq!(config(&args(&format!("{base} --inline-batch-bytes 4096")).unwrap()).inline_batch_bytes, 4096);
    assert!(args(&format!("{base} --inline-batch-bytes nope")).is_err());
    assert_eq!(plain.follow_interval, None, "members do not poll by default");
    let obs = config(
        &args("--id 3 --client 127.0.0.1:1 --data d --members 0=127.0.0.1:2 --peers 3=127.0.0.1:3").unwrap(),
    );
    assert_eq!(obs.follow_interval, Some(obs.retransmit_interval), "non-members follow by default");
    assert_eq!(
        config(&args(&format!("{base} --follow-ms 25")).unwrap()).follow_interval,
        Some(Duration::from_millis(25))
    );
    assert_eq!(
        config(&args("--id 3 --client 127.0.0.1:1 --data d --members 0=127.0.0.1:2 --peers 3=127.0.0.1:3 --follow-ms 0").unwrap()).follow_interval,
        None
    );
    assert!(Replica::bootstrap(zero, Timestamp(0)).is_err(), "the replica's own validation refuses it");
    let bad = args(&format!("{base} --retransmit-ms soon")).err().unwrap();
    assert!(bad.starts_with("--retransmit-ms"), "{bad}");
    assert_eq!(args(base).unwrap().transport, peer_io::TransportKind::Tcp);
    assert_eq!(args(&format!("{base} --transport quic")).unwrap().transport, peer_io::TransportKind::Quic);
    assert!(args(&format!("{base} --transport sctp")).is_err());
    assert!(args(&format!("{base} --tls-ca ca.pem")).is_err());
    assert!(args(&format!("{base} --tls-self-signed --tls-ca a --tls-cert b --tls-key c")).is_err());
    assert!(args(&format!("{base} --bootstrap")).unwrap().bootstrap);
    assert!(args(&format!("{base} --admin-listen 127.0.0.1:9000 --admin-token secret")).is_ok());
    let empty_token = [
        "--id",
        "0",
        "--client",
        "127.0.0.1:1",
        "--data",
        "d",
        "--members",
        "0=127.0.0.1:2",
        "--admin-token",
        "",
    ]
    .into_iter()
    .map(str::to_owned);
    assert!(parse_args(empty_token).is_err());
    assert!(matches!(parse_args(["--help".to_owned()].into_iter()), Ok(ParseOutcome::Help)));
    assert!(matches!(parse_args(["-h".to_owned()].into_iter()), Ok(ParseOutcome::Help)));
    assert!(args("--id 9 --client 127.0.0.1:1 --data d --members 0=127.0.0.1:2").is_err());
    assert!(args("--id 0 --client 127.0.0.1:1 --data d").is_err());
    assert!(args(&format!("{base} --groups 0")).is_err());
    assert!(args(&format!("{base} --shards 0")).is_err());
    assert!(args(&format!("{base} --groups 2 --etcd 127.0.0.1:2379")).is_err());
    let repeated = args(&format!("{base},1=127.0.0.1:3 --leader-order 0,1 --leader-order 1,0")).unwrap();
    assert_eq!(repeated.leader_order, vec![NodeId(1), NodeId(0)]);

    // M3: non-loopback --admin-listen without --admin-token requires --allow-unauthenticated-admin.
    assert!(args(&format!("{base} --admin-listen 127.0.0.1:9000")).is_ok());
    assert!(args(&format!("{base} --admin-listen 0.0.0.0:9000")).is_err());
    assert!(args(&format!("{base} --admin-listen 0.0.0.0:9000 --admin-token tok")).is_ok());
    assert!(
        args(&format!("{base} --admin-listen 0.0.0.0:9000 --allow-unauthenticated-admin"))
            .unwrap()
            .allow_unauthenticated_admin
    );
    let help = usage();
    assert!(help.contains("--io-uring on|off"));
    assert!(help.contains("io-uring") || help.contains("vectored-sync"));
}
