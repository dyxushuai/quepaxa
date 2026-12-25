use super::*;

fn frame(records: &[Frame]) -> Vec<u8> {
    let mut buf = Vec::new();
    write_records(&mut buf, records).unwrap();
    buf
}

fn temp_dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("kv-tokio-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    d
}

fn append_raw(dir: &Path, bytes: &[u8]) {
    OpenOptions::new().append(true).open(dir.join("records.log")).unwrap().write_all(bytes).unwrap();
}

fn ab_frames() -> [Frame; 2] {
    [Frame::from_bytes(AB[0].clone()), Frame::from_bytes(AB[1].clone())]
}

fn two_records(name: &str) -> PathBuf {
    let dir = temp_dir(name);
    let (mut disk, none) = Disk::open(&dir).unwrap();
    assert!(none.is_empty());
    disk.append(&ab_frames()).unwrap();
    dir
}

const AB: [Bytes; 2] = [Bytes::from_static(b"a"), Bytes::from_static(b"bc")];

#[test]
fn records_survive_reopen_and_a_torn_tail_is_dropped() {
    let dir = two_records("torn");
    let whole = frame(&[Frame::from_bytes(Bytes::from_static(b"ninebytes"))]);
    append_raw(&dir, &whole[..HEADER + 1]); // a frame cut short by a crash
    let (_, records) = Disk::open(&dir).unwrap();
    assert_eq!(records, AB);
    let len = fs::metadata(dir.join("records.log")).unwrap().len();
    assert_eq!(len as usize, frame(&ab_frames()).len(), "the torn tail was truncated");
}

#[test]
fn a_zero_filled_tail_is_dropped() {
    // A crash can leave the file extended over blocks whose data never reached disk.
    let dir = two_records("zeros");
    append_raw(&dir, &[0; 40]);
    assert_eq!(Disk::open(&dir).unwrap().1, AB);
    // Whole sectors are lost: here the record's last 1000 bytes.
    let mut torn = frame(&[Frame::from_bytes(Bytes::from(vec![7u8; 1100]))]);
    torn[HEADER + 100..].fill(0);
    append_raw(&dir, &torn);
    assert_eq!(Disk::open(&dir).unwrap().1, AB);
}

#[test]
fn a_corrupt_frame_before_the_tail_refuses_to_open() {
    for (name, at) in [("length", 0), ("body", HEADER)] {
        let dir = two_records(name);
        let path = dir.join("records.log");
        let mut bytes = fs::read(&path).unwrap();
        bytes[at] ^= 0x40; // the first record's length (pointing past the end) or payload
        fs::write(&path, &bytes).unwrap();
        let err = Disk::open(&dir).expect_err("corruption is not a torn tail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{name}");
        assert_eq!(fs::read(&path).unwrap(), bytes, "{name}: nothing was truncated");
    }
}

#[test]
fn a_torn_sector_may_start_inside_a_frame_header() {
    // The next frame's header straddles a sector boundary; the sector after it is lost.
    let dir = two_records("straddle");
    let filler = Bytes::from(vec![5u8; SECTOR - 6 - frame(&ab_frames()).len() - HEADER - TRAILER.len()]);
    Disk::open(&dir).unwrap().0.append(&[Frame::from_bytes(filler.clone())]).unwrap();
    let mut torn = frame(&[Frame::from_bytes(Bytes::from(vec![7u8; 600]))]);
    torn[6..].fill(0);
    append_raw(&dir, &torn);
    assert_eq!(Disk::open(&dir).unwrap().1, [AB[0].clone(), AB[1].clone(), filler]);
}

#[test]
fn a_zeroed_sector_after_a_later_record_does_not_excuse_a_corrupt_one() {
    let dir = two_records("unrelated");
    let path = dir.join("records.log");
    let mut bytes = fs::read(&path).unwrap();
    bytes[HEADER] ^= 0x40; // the first record's payload
    bytes.extend(frame(&[Frame::from_bytes(Bytes::from(vec![3u8; 600]))]));
    bytes.extend([0; 2 * SECTOR]);
    fs::write(&path, &bytes).unwrap();
    assert_eq!(Disk::open(&dir).expect_err("corrupt").kind(), io::ErrorKind::InvalidData);
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[test]
fn a_corrupt_final_record_refuses_to_open() {
    let dir = two_records("last");
    let path = dir.join("records.log");
    let mut bytes = fs::read(&path).unwrap();
    *bytes.last_mut().unwrap() ^= 0x40;
    fs::write(&path, &bytes).unwrap();
    let err = Disk::open(&dir).expect_err("an acknowledged record is not a torn tail");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[cfg(unix)]
#[test]
fn a_new_directory_whose_parent_cannot_be_synced_refuses_to_open() {
    use std::os::unix::fs::PermissionsExt;
    let root = temp_dir("unreadable");
    fs::create_dir_all(&root).unwrap();
    // Write and search, no read: the entry can be created but the parent not opened.
    fs::set_permissions(&root, fs::Permissions::from_mode(0o300)).unwrap();
    let readable = fs::File::open(&root).is_ok(); // as root
    let opened = Disk::open(&root.join("data"));
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    if readable {
        return;
    }
    assert_eq!(
        opened.expect_err("the new entry cannot be made durable").kind(),
        io::ErrorKind::PermissionDenied
    );
}

#[test]
fn nested_data_directories_are_created() {
    let root = temp_dir("nested");
    let (mut disk, _) = Disk::open(&root.join("a/b")).unwrap();
    disk.append(&[Frame::from_bytes(Bytes::from_static(b"x"))]).unwrap();
    assert_eq!(Disk::open(&root.join("a/b")).unwrap().1, [Bytes::from_static(b"x")]);
}

#[test]
fn replace_swaps_the_whole_log() {
    let dir = temp_dir("replace");
    let (mut disk, _) = Disk::open(&dir).unwrap();
    disk.append(&[Frame::from_bytes(Bytes::from_static(b"old"))]).unwrap();
    disk.replace(&[Frame::from_bytes(Bytes::from_static(b"new"))]).unwrap();
    disk.append(&[Frame::from_bytes(Bytes::from_static(b"next"))]).unwrap();
    let (_, records) = Disk::open(&dir).unwrap();
    assert_eq!(records, vec![Bytes::from_static(b"new"), Bytes::from_static(b"next")]);
}

#[test]
fn two_segment_frames_round_trip_through_append_and_replace() {
    let dir = temp_dir("two-seg");
    let (mut disk, _) = Disk::open(&dir).unwrap();
    let f1 = Frame::from_parts(Bytes::from_static(b"head-"), Bytes::from_static(b"tail-1"));
    let f2 = Frame::from_parts(Bytes::from_static(b"only-head"), Bytes::new());
    let f3 = Frame::from_parts(Bytes::from_static(b"hdr:"), Bytes::from(vec![9u8; 4096]));
    disk.append(&[f1.clone(), f2.clone()]).unwrap();
    disk.append(std::slice::from_ref(&f3)).unwrap();
    let (_, got) = Disk::open(&dir).unwrap();
    assert_eq!(got, vec![f1.to_bytes(), f2.to_bytes(), f3.to_bytes()]);
    disk.replace(std::slice::from_ref(&f3)).unwrap();
    assert_eq!(Disk::open(&dir).unwrap().1, vec![f3.to_bytes()]);
}

#[test]
fn snapshot_round_trips() {
    let kv = Kv::restore(
        4,
        [(b"k\0".to_vec(), Entry { value: b"v".as_slice().into(), create: 2, modified: 4, version: 3 })],
    );
    let s = Snapshot { through: 7, core: Bytes::from_static(b"core"), kv };
    let d = decode_snapshot(&Bytes::from(encode_snapshot(s.through, &s.core, &s.kv))).unwrap();
    assert_eq!((d.through, d.core, d.kv), (s.through, s.core, s.kv));
}

#[test]
fn a_damaged_snapshot_is_rejected() {
    let kv = Kv::restore(
        4,
        [(b"k\0".to_vec(), Entry { value: b"v".as_slice().into(), create: 2, modified: 4, version: 3 })],
    );
    let good = encode_snapshot(7, b"core", &kv);
    for i in 0..good.len() {
        let mut bad = good.clone();
        bad[i] ^= 1;
        assert!(decode_snapshot(&Bytes::from(bad)).is_none(), "flipped byte {i}");
    }
    let mut longer = good.clone();
    longer.push(0);
    assert!(decode_snapshot(&Bytes::from(longer)).is_none());
    assert!(decode_snapshot(&Bytes::from(good[..good.len() - 1].to_vec())).is_none());
}

#[test]
fn an_older_snapshot_never_replaces_a_newer_one() {
    let dir = temp_dir("snapshots");
    let (disk, _) = Disk::open(&dir).unwrap();
    let w = disk.snapshots();
    assert!(w.save(9, b"nine").unwrap());
    assert!(!w.save(5, b"five").unwrap());
    assert!(!w.save(9, b"nine again").unwrap());
    assert_eq!(disk.load_snapshot().unwrap().as_deref(), Some(&b"nine"[..]));
}

#[test]
fn k5_disk_recovers_out_of_order_sector_flush_in_tail_and_rejects_midlog_corruption() {
    let dir = temp_dir("k5-sector-tail");
    let log_path = dir.join("records.log");
    let first_rec = vec![b'F'; SECTOR - HEADER - TRAILER.len()];
    {
        let (mut disk, _) = Disk::open(&dir).unwrap();
        disk.append(&[Frame::from_bytes(Bytes::from(first_rec.clone()))]).unwrap();
    }
    assert_eq!(fs::metadata(&log_path).unwrap().len() as usize, SECTOR);

    // Append a 2-sector tail frame at SECTOR, then zero out ONLY its first sector (header sector)
    // to model out-of-order sector flush in the active tail.
    let second = frame(&[Frame::from_bytes(Bytes::from(vec![b'S'; 700]))]);
    append_raw(&dir, &second);
    let mut corrupted = fs::read(&log_path).unwrap();
    corrupted[SECTOR..SECTOR * 2].fill(0);
    fs::write(&log_path, &corrupted).unwrap();
    let (_, records) = Disk::open(&dir).unwrap();
    assert_eq!(records, vec![Bytes::from(first_rec)]);

    // Mid-log corruption: a valid frame follows the corrupted sector -> MUST fail InvalidData.
    let mut mid = fs::read(&log_path).unwrap();
    let third = frame(&[Frame::from_bytes(Bytes::from_static(b"after-gap"))]);
    mid.extend_from_slice(&vec![0u8; SECTOR]);
    mid.extend_from_slice(&third);
    fs::write(&log_path, &mid).unwrap();
    let err = Disk::open(&dir).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
}
