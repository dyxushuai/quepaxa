use super::*;

fn temp_dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("kv-tokio-p0-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    d
}

fn frame_bytes(records: &[Frame]) -> Vec<u8> {
    let mut buf = Vec::new();
    write_records(&mut buf, records).unwrap();
    buf
}

#[test]
fn last_record_bit_flip_with_zero_sector_is_invalid_data_not_truncated() {
    let dir = temp_dir("zero-sector-flip");
    let (mut disk, _) = Disk::open(&dir).unwrap();
    let mut payload = vec![0xAA; 128];
    payload.extend_from_slice(&[0u8; 2 * SECTOR]);
    payload.extend_from_slice(&[0x55; 64]);
    disk.append(&[Frame::from_bytes(Bytes::from(payload))]).unwrap();
    drop(disk);

    let path = dir.join("records.log");
    let orig = fs::read(&path).unwrap();

    // Flip a payload bit inside the last acknowledged record.
    let mut body_corrupt = orig.clone();
    body_corrupt[HEADER + 10] ^= 0x01;
    fs::write(&path, &body_corrupt).unwrap();
    let err = Disk::open(&dir).expect_err("payload bit-flip must return InvalidData");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert_eq!(fs::read(&path).unwrap(), body_corrupt, "corrupt log must not be truncated");

    // Flip a header bit inside the last acknowledged record.
    let mut hdr_corrupt = orig.clone();
    hdr_corrupt[0] ^= 0x01;
    fs::write(&path, &hdr_corrupt).unwrap();
    let err = Disk::open(&dir).expect_err("header bit-flip must return InvalidData");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert_eq!(fs::read(&path).unwrap(), hdr_corrupt, "corrupt log must not be truncated");

    // Flip a trailer bit inside the last acknowledged record.
    let mut trl_corrupt = orig;
    *trl_corrupt.last_mut().unwrap() ^= 0x01;
    fs::write(&path, &trl_corrupt).unwrap();
    let err = Disk::open(&dir).expect_err("trailer bit-flip must return InvalidData");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert_eq!(fs::read(&path).unwrap(), trl_corrupt, "corrupt log must not be truncated");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn last_record_bit_flip_with_trailing_zeros_in_payload_is_invalid_data() {
    let dir = temp_dir("trailing-zeros-flip");
    let (mut disk, _) = Disk::open(&dir).unwrap();
    let mut payload = vec![0x11; 32];
    payload.extend_from_slice(&[0u8; 2 * SECTOR + 37]);
    disk.append(&[Frame::from_bytes(Bytes::from(payload))]).unwrap();
    drop(disk);

    let path = dir.join("records.log");
    let orig = fs::read(&path).unwrap();

    // Flip a bit in the header of a record whose body ends with > 2 sectors of zeros.
    let mut hdr_corrupt = orig.clone();
    hdr_corrupt[1] ^= 0x80;
    fs::write(&path, &hdr_corrupt).unwrap();
    assert_eq!(Disk::open(&dir).unwrap_err().kind(), io::ErrorKind::InvalidData);
    assert_eq!(fs::read(&path).unwrap(), hdr_corrupt);

    // Flip a bit in the zero-filled tail of the payload itself.
    let mut body_corrupt = orig;
    body_corrupt[HEADER + 512] ^= 0x04;
    fs::write(&path, &body_corrupt).unwrap();
    assert_eq!(Disk::open(&dir).unwrap_err().kind(), io::ErrorKind::InvalidData);
    assert_eq!(fs::read(&path).unwrap(), body_corrupt);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn straddling_header_bit_flip_with_zero_sector_payload_is_invalid_data() {
    let dir = temp_dir("straddle-corrupt");
    let (mut disk, _) = Disk::open(&dir).unwrap();
    let pad = vec![0x22; SECTOR - 6 - HEADER - TRAILER.len()];
    let mut payload = vec![0u8; SECTOR + 64];
    payload[SECTOR + 60] = 0x99;
    disk.append(&[Frame::from_bytes(Bytes::from(pad.clone())), Frame::from_bytes(Bytes::from(payload))])
        .unwrap();
    drop(disk);

    let path = dir.join("records.log");
    let mut bytes = fs::read(&path).unwrap();
    // Second frame header starts at SECTOR - 6 and straddles SECTOR. Flip a byte before SECTOR.
    bytes[SECTOR - 6] ^= 0x02;
    fs::write(&path, &bytes).unwrap();
    assert_eq!(Disk::open(&dir).unwrap_err().kind(), io::ErrorKind::InvalidData);
    assert_eq!(fs::read(&path).unwrap(), bytes);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn real_torn_zero_tail_still_truncates_cleanly() {
    let dir = temp_dir("torn-zero-tail");
    let (mut disk, _) = Disk::open(&dir).unwrap();
    let rec1 = Bytes::from_static(b"ack-1");
    disk.append(&[Frame::from_bytes(rec1.clone())]).unwrap();
    drop(disk);

    let valid_len = frame_bytes(&[Frame::from_bytes(rec1.clone())]).len();
    let mut torn = frame_bytes(&[Frame::from_bytes(Bytes::from(vec![0x33; 1200]))]);
    // Simulate lost trailing sectors zeroing body and trailer.
    torn[HEADER + 400..].fill(0);
    OpenOptions::new().append(true).open(dir.join("records.log")).unwrap().write_all(&torn).unwrap();

    let (_, got) = Disk::open(&dir).unwrap();
    assert_eq!(got, vec![rec1]);
    assert_eq!(fs::metadata(dir.join("records.log")).unwrap().len() as usize, valid_len);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn has_valid_frame_after_bounds_hashed_bytes_and_fails_closed() {
    // Build a buffer with a zero sector followed by many overlapping pseudo-frames whose
    // headers have valid len_crc and trailing QREC, but invalid data_crc.
    let mut buf = vec![0u8; SECTOR];
    let rec_len: u32 = 1024;
    let len_bytes = rec_len.to_le_bytes();
    let len_crc = crc32fast::hash(&len_bytes).to_le_bytes();
    let frame_span = HEADER + rec_len as usize + TRAILER.len();
    let tail_start = SECTOR;
    let total_tail = frame_span + 64 * 16;
    buf.resize(tail_start + total_tail, 0);

    for step in 0..32usize {
        let j = tail_start + step * 16;
        let end = j + HEADER + rec_len as usize;
        if end + TRAILER.len() > buf.len() {
            break;
        }
        buf[j..j + 4].copy_from_slice(&len_bytes);
        buf[j + 4..j + 8].copy_from_slice(&len_crc);
        buf[j + 8..j + 12].copy_from_slice(&0xDEAD_BEEFu32.to_le_bytes());
        buf[end..end + TRAILER.len()].copy_from_slice(&TRAILER);
    }

    // Total payload bytes across overlapping candidate frames exceed buf[SECTOR..].len(),
    // so the hash budget triggers and fails closed (returning true -> InvalidData).
    assert!(has_valid_frame_after(&buf, HEADER));
    let err = read_frames(&buf).expect_err("hash-budget exhaustion must fail closed");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
}
