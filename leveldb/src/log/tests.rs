use super::*;
use integer_encoding::FixedInt;

#[test]
fn test_crc_sanity() {
    assert_eq!(0x8a91_36aa, crc::crc32([0_u8; 32]));
    assert_eq!(0x62a8_ab43, crc::crc32([0xff_u8; 32]));
}

#[test]
fn test_writer() {
    let data = &[
        "hello world. My first log entry.",
        "and my second",
        "and my third",
    ];
    let mut lw = LogWriter::new();
    let total_len = data.iter().fold(0, |l, d| l + d.len());

    for d in data {
        lw.add_record(d.as_bytes());
    }

    assert_eq!(lw.current_block_offset, total_len + 3 * super::HEADER_SIZE);
}

#[test]
fn test_writer_append() {
    let data = &[
        "hello world. My first log entry.",
        "and my second",
        "and my third",
    ];

    let mut lw = LogWriter::new();
    for d in data {
        lw.add_record(d.as_bytes());
    }
    let old = lw.dst;

    let offset = data[0].len() + super::HEADER_SIZE;
    let mut lw = LogWriter::new_with_off(offset);
    for d in &data[1..] {
        lw.add_record(d.as_bytes());
    }
    assert_eq!(old[offset..], lw.dst);
}

#[test]
fn test_reader_last_record_end() {
    let mut lw = LogWriter::new();
    lw.add_record(b"first");
    lw.add_record(&vec![b'x'; BLOCK_SIZE + 100]);
    let log = lw.dst;
    let end_of_first = HEADER_SIZE + 5;

    let read_to_end = |bytes: &[u8]| {
        let mut lr = LogReader::new(bytes, true);
        let mut dst = vec![];
        while lr.read(&mut dst).unwrap() {}
        lr.last_record_end()
    };
    assert_eq!(read_to_end(&log), log.len());
    assert_eq!(read_to_end(&log[..log.len() - 1]), end_of_first);
    assert_eq!(read_to_end(&log[..end_of_first + 3]), end_of_first);

    let mut corrupt = log.clone();
    let last = corrupt.len() - 1;
    corrupt[last] ^= 0xff;
    assert_eq!(read_to_end(&corrupt), end_of_first);

    let mut lw = LogWriter::new();
    lw.add_record(&vec![b'y'; BLOCK_SIZE - HEADER_SIZE - 3]);
    let near_boundary = lw.dst;
    assert_eq!(near_boundary.len(), BLOCK_SIZE - 3);
    assert_eq!(read_to_end(&near_boundary), near_boundary.len());

    let mut padded = near_boundary.clone();
    padded.extend_from_slice(&[0; 3]);
    assert_eq!(read_to_end(&padded), near_boundary.len());
}

#[test]
fn test_reader() {
    let data = [
        "abcdefghi".as_bytes().to_vec(),
        "123456789012".as_bytes().to_vec(),
        "0101010101010101010101".as_bytes().to_vec(),
    ];
    let mut lw = LogWriter::new();
    lw.block_size = super::HEADER_SIZE + 10;

    for e in &data {
        lw.add_record(e);
    }

    assert_eq!(lw.dst.len(), 93);
    lw.dst[2] += 1;

    let mut lr = LogReader::new(lw.dst.as_slice(), true);
    lr.decoder.block_size = super::HEADER_SIZE + 10;
    let mut dst = Vec::with_capacity(128);

    let mut i = 1;
    loop {
        match lr.read(&mut dst) {
            Ok(true) => {}
            Ok(false) => break,
            Err(e) => panic!("{e}"),
        }

        assert_eq!(dst, data[i]);
        i += 1;
    }
    assert_eq!(i, data.len());
}

fn build_log(records: &[&[u8]], block_size: usize) -> Vec<u8> {
    let mut lw = LogWriter::new();
    lw.block_size = block_size;
    for r in records {
        lw.add_record(r);
    }
    lw.dst
}

fn read_all(buf: &[u8], block_size: usize, max_iters: usize) -> Vec<Vec<u8>> {
    read_all_reporting(buf, block_size, max_iters).0
}

fn read_all_reporting(
    buf: &[u8],
    block_size: usize,
    max_iters: usize,
) -> (Vec<Vec<u8>>, usize, String) {
    let mut lr = LogReader::new(buf, true);
    lr.decoder.block_size = block_size;
    let mut out = vec![];
    let mut dst = Vec::with_capacity(256);
    for _ in 0..max_iters {
        match lr.read(&mut dst) {
            Ok(false) => {
                let dropped = lr.take_dropped();
                let bytes = dropped.iter().map(|d| d.bytes).sum();
                let message = dropped.iter().map(|d| d.reason.to_string()).collect();
                return (out, bytes, message);
            }
            Ok(true) => out.push(dst.clone()),
            Err(e) => panic!("unexpected read error: {e}"),
        }
    }
    panic!("reader did not terminate within {max_iters} iterations");
}

struct ShortReads<'a> {
    data: &'a [u8],
    max_read: usize,
    fail_at_end: bool,
}

impl Read for ShortReads<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.data.is_empty() && self.fail_at_end {
            self.fail_at_end = false;
            return Err(std::io::Error::other("read error"));
        }
        let n = buf.len().min(self.max_read).min(self.data.len());
        buf[..n].copy_from_slice(&self.data[..n]);
        self.data = &self.data[n..];
        Ok(n)
    }
}

fn log_with_corrupt_first_block() -> Vec<u8> {
    let mut lw = LogWriter::new();
    lw.add_record(b"corrupt");
    lw.add_record(b"same-block");
    let spill = BLOCK_SIZE - lw.current_block_offset - HEADER_SIZE + 5;
    lw.add_record(&big_string(b"p", spill));
    lw.add_record(b"survivor");
    let mut buf = lw.dst;
    buf[0] ^= 0xff;
    buf
}

#[test]
fn test_reader_resyncs_across_short_reads() {
    let buf = log_with_corrupt_first_block();
    let mut lr = LogReader::new(
        ShortReads {
            data: &buf,
            max_read: 100,
            fail_at_end: false,
        },
        true,
    );
    let mut dst = vec![];
    let mut got = vec![];
    while lr.read(&mut dst).unwrap() {
        got.push(dst.clone());
        assert!(got.len() < 10, "reader did not terminate");
    }
    assert_eq!(got, vec![b"survivor".to_vec()]);
    let dropped: usize = lr.take_dropped().iter().map(|d| d.bytes).sum();
    assert_eq!(dropped, BLOCK_SIZE + 5);
}

#[test]
fn test_reader_resync_propagates_read_error() {
    let buf = log_with_corrupt_first_block();
    let mut lr = LogReader::new(
        ShortReads {
            data: &buf[..HEADER_SIZE + b"corrupt".len()],
            max_read: BLOCK_SIZE,
            fail_at_end: true,
        },
        true,
    );
    assert!(lr.read(&mut vec![]).is_err());
}

#[test]
fn test_reader_roundtrip_multiple() {
    let bs = super::HEADER_SIZE + 10;
    let records: Vec<Vec<u8>> = vec![
        b"a".to_vec(),
        b"abcdefghi".to_vec(),
        b"123456789012".to_vec(),
        b"0101010101010101010101".to_vec(),
        b"final".to_vec(),
    ];
    let refs: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
    let buf = build_log(&refs, bs);
    let got = read_all(&buf, bs, 1000);
    assert_eq!(got, records);
}

#[test]
fn test_reader_truncated_tail() {
    let bs = super::HEADER_SIZE + 10;
    let records: Vec<&[u8]> = vec![b"hello", b"world"];
    let mut buf = build_log(&records, bs);
    buf.truncate(buf.len() - 3);

    let got = read_all(&buf, bs, 1000);
    assert_eq!(got, vec![b"hello".to_vec()]);
}

#[test]
fn test_reader_unknown_type_no_infinite_loop() {
    let bs = super::HEADER_SIZE + 10;
    let records: Vec<&[u8]> = vec![b"abcdefghi", b"second"];
    let mut buf = build_log(&records, bs);
    buf[6] = 99;

    let got = read_all(&buf, bs, 1000);
    assert_eq!(got, vec![b"second".to_vec()]);
}

#[test]
fn test_reader_corrupt_length_dropped() {
    let bs = super::HEADER_SIZE + 10;
    let records: Vec<&[u8]> = vec![b"abcdefghi", b"second"];
    let mut buf = build_log(&records, bs);
    buf[4] = 0xff;
    buf[5] = 0xff;

    let got = read_all(&buf, bs, 1000);
    assert_eq!(got, vec![b"second".to_vec()]);
}

fn big_string(partial: &[u8], n: usize) -> Vec<u8> {
    let mut result = Vec::with_capacity(n);
    while result.len() < n {
        result.extend_from_slice(partial);
    }
    result.truncate(n);
    result
}

fn fix_checksum(buf: &mut [u8], header_offset: usize, len: usize) {
    let mut digest = crc::digest();
    digest.update(&buf[header_offset + 6..header_offset + 6 + 1 + len]);
    let crc = mask_crc(digest.finalize());
    buf[header_offset..header_offset + 4].copy_from_slice(&crc.encode_fixed_vec());
}

#[test]
fn test_cpp_port_log_empty() {
    let got = read_all(&[], BLOCK_SIZE, 10);
    assert_eq!(got.len(), 0);
}

#[test]
fn test_cpp_port_log_read_write() {
    let bs = BLOCK_SIZE;
    let records: Vec<&[u8]> = vec![b"foo", b"bar", b"", b"xxxx"];
    let buf = build_log(&records, bs);
    let mut lr = LogReader::new(buf.as_slice(), true);
    let mut dst = Vec::new();
    for want in &records {
        assert!(lr.read(&mut dst).unwrap());
        assert_eq!(&dst, want);
    }
    assert!(!lr.read(&mut dst).unwrap());
    assert!(!lr.read(&mut dst).unwrap());
}

#[test]
fn test_writer_empty_record() {
    let mut lw = LogWriter::new();
    lw.add_record(&[]);
    assert_eq!(lw.current_block_offset, HEADER_SIZE);

    let mut header = mask_crc(crc::crc32([RecordType::Full as u8])).encode_fixed_vec();
    header.extend_from_slice(&[0, 0, RecordType::Full as u8]);
    assert_eq!(lw.dst, header);
}

#[test]
fn test_cpp_port_log_many_blocks() {
    const N: usize = 2000;
    let records: Vec<Vec<u8>> = (0..N).map(|i| format!("{i}.").into_bytes()).collect();
    let refs: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
    let buf = build_log(&refs, BLOCK_SIZE);
    let got = read_all(&buf, BLOCK_SIZE, N + 10);
    assert_eq!(got, records);
}

#[test]
fn test_cpp_port_log_fragmentation() {
    let records: Vec<Vec<u8>> = vec![
        b"small".to_vec(),
        big_string(b"medium", 50000),
        big_string(b"large", 100_000),
    ];
    let refs: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
    let buf = build_log(&refs, BLOCK_SIZE);
    let got = read_all(&buf, BLOCK_SIZE, 100);
    assert_eq!(got, records);
}

#[test]
fn test_cpp_port_log_marginal_trailer_with_empty_record() {
    let n = BLOCK_SIZE - 2 * HEADER_SIZE;
    let first = big_string(b"foo", n);
    let mut lw = LogWriter::new();
    lw.add_record(&first);
    assert_eq!(lw.current_block_offset, BLOCK_SIZE - HEADER_SIZE);
    lw.add_record(&[]);
    lw.add_record(b"bar");
    let buf = lw.dst;

    let got = read_all(&buf, BLOCK_SIZE, 10);
    assert_eq!(got, vec![first, vec![], b"bar".to_vec()]);
}

#[test]
fn test_cpp_port_log_marginal_trailer_without_empty_record() {
    let n = BLOCK_SIZE - 2 * HEADER_SIZE;
    let first = big_string(b"foo", n);
    let mut lw = LogWriter::new();
    lw.add_record(&first);
    assert_eq!(lw.current_block_offset, BLOCK_SIZE - HEADER_SIZE);
    lw.add_record(b"bar");
    let buf = lw.dst;

    let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
    assert_eq!(got, vec![first, b"bar".to_vec()]);
    assert_eq!(dropped_bytes, 0);
    assert_eq!(message, "");
}

#[test]
fn test_cpp_port_log_short_trailer() {
    let n = BLOCK_SIZE - 2 * HEADER_SIZE + 4;
    let first = big_string(b"foo", n);
    let mut lw = LogWriter::new();
    lw.add_record(&first);
    assert_eq!(lw.current_block_offset, BLOCK_SIZE - HEADER_SIZE + 4);
    lw.add_record(&[]);
    lw.add_record(b"bar");
    let buf = lw.dst;

    let got = read_all(&buf, BLOCK_SIZE, 10);
    assert_eq!(got, vec![first, vec![], b"bar".to_vec()]);
}

#[test]
fn test_cpp_port_log_aligned_eof() {
    let n = BLOCK_SIZE - 2 * HEADER_SIZE + 4;
    let first = big_string(b"foo", n);
    let mut lw = LogWriter::new();
    lw.add_record(&first);
    assert_eq!(lw.current_block_offset, BLOCK_SIZE - HEADER_SIZE + 4);
    let buf = lw.dst;

    let got = read_all(&buf, BLOCK_SIZE, 10);
    assert_eq!(got, vec![first]);
}

#[test]
fn test_cpp_port_log_open_for_append() {
    let mut lw = LogWriter::new();
    lw.add_record(b"hello");
    let off = lw.current_block_offset;
    let written_so_far = lw.dst.clone();

    let mut lw2 = LogWriter::new_with_off(off);
    lw2.add_record(b"world");
    let mut buf = written_so_far;
    buf.extend_from_slice(&lw2.dst);

    let got = read_all(&buf, BLOCK_SIZE, 10);
    assert_eq!(got, vec![b"hello".to_vec(), b"world".to_vec()]);
}

#[test]
fn test_cpp_port_log_read_error() {
    struct ErrOnceThenEof {
        errored: bool,
    }
    impl Read for ErrOnceThenEof {
        fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
            if self.errored {
                Ok(0)
            } else {
                self.errored = true;
                Err(std::io::Error::other("read error"))
            }
        }
    }
    let mut lr = LogReader::new(ErrOnceThenEof { errored: false }, true);
    let mut dst = Vec::new();
    assert!(lr.read(&mut dst).is_err());
}

#[test]
fn test_cpp_port_log_bad_record_type() {
    let mut lw = LogWriter::new();
    lw.add_record(b"foo");
    let mut buf = lw.dst;
    buf[6] += 100;
    fix_checksum(&mut buf, 0, 3);

    let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
    assert_eq!(got.len(), 0);
    assert_eq!(dropped_bytes, 3);
    assert!(message.contains("unknown record type"), "{message}");
}

#[test]
fn test_cpp_port_log_truncated_trailing_record_is_ignored() {
    let mut lw = LogWriter::new();
    lw.add_record(b"foo");
    let mut buf = lw.dst;
    buf.truncate(buf.len() - 4);

    let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
    assert_eq!(got.len(), 0);
    assert_eq!(dropped_bytes, 0);
    assert_eq!(message, "");
}

#[test]
fn test_cpp_port_log_bad_length() {
    let payload_size = BLOCK_SIZE - HEADER_SIZE;
    let mut lw = LogWriter::new();
    lw.add_record(&big_string(b"bar", payload_size));
    lw.add_record(b"foo");
    let mut buf = lw.dst;
    buf[4] = buf[4].wrapping_add(1);

    let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
    assert_eq!(got, vec![b"foo".to_vec()]);
    assert_eq!(dropped_bytes, BLOCK_SIZE);
    assert!(message.contains("bad record length"), "{message}");
}

#[test]
fn test_cpp_port_log_bad_length_at_end_is_ignored() {
    let mut lw = LogWriter::new();
    lw.add_record(b"foo");
    let mut buf = lw.dst;
    buf.truncate(buf.len() - 1);

    let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
    assert_eq!(got.len(), 0);
    assert_eq!(dropped_bytes, 0);
    assert_eq!(message, "");
}

#[test]
fn test_log_length_past_end_of_last_block_is_ignored() {
    let mut lw = LogWriter::new();
    lw.add_record(b"foo");
    lw.add_record(b"bar");
    let mut buf = lw.dst;
    let second_header = HEADER_SIZE + 3;
    buf[second_header + 4] = 0xff;
    buf[second_header + 5] = 0xff;

    let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
    assert_eq!(got, vec![b"foo".to_vec()]);
    assert_eq!(dropped_bytes, 0);
    assert_eq!(message, "");
}

#[test]
fn test_cpp_port_log_checksum_mismatch() {
    let mut lw = LogWriter::new();
    lw.add_record(b"foo");
    let mut buf = lw.dst;
    buf[0] = buf[0].wrapping_add(10);

    let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
    assert_eq!(got.len(), 0);
    assert_eq!(dropped_bytes, 10);
    assert!(message.contains("checksum mismatch"), "{message}");
}

#[test]
fn test_log_zero_padding_is_skipped_silently() {
    let mut lw = LogWriter::new();
    lw.add_record(b"foo");
    let mut buf = lw.dst;
    buf.resize(2 * BLOCK_SIZE + 100, 0);

    let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
    assert_eq!(got, vec![b"foo".to_vec()]);
    assert_eq!(dropped_bytes, 0);
    assert_eq!(message, "");
}

#[test]
fn test_cpp_port_log_unexpected_middle_type() {
    let mut lw = LogWriter::new();
    lw.add_record(b"foo");
    let mut buf = lw.dst;
    buf[6] = RecordType::Middle as u8;
    fix_checksum(&mut buf, 0, 3);

    let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
    assert!(
        got.is_empty(),
        "orphaned MIDDLE must not surface as a record: {got:?}"
    );
    assert_eq!(dropped_bytes, 3);
    assert!(message.contains("missing start"), "{message}");
}

#[test]
fn test_cpp_port_log_unexpected_last_type() {
    let mut lw = LogWriter::new();
    lw.add_record(b"foo");
    let mut buf = lw.dst;
    buf[6] = RecordType::Last as u8;
    fix_checksum(&mut buf, 0, 3);

    let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
    assert!(
        got.is_empty(),
        "orphaned LAST must not surface as a record: {got:?}"
    );
    assert_eq!(dropped_bytes, 3);
    assert!(message.contains("missing start"), "{message}");
}

#[test]
fn test_cpp_port_log_unexpected_full_type() {
    let mut lw = LogWriter::new();
    lw.add_record(b"foo");
    lw.add_record(b"bar");
    let mut buf = lw.dst;
    buf[6] = RecordType::First as u8;
    fix_checksum(&mut buf, 0, 3);

    let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
    assert_eq!(got, vec![b"bar".to_vec()]);
    assert_eq!(dropped_bytes, 3);
    assert!(message.contains("partial record without end"), "{message}");
}

#[test]
fn test_cpp_port_log_unexpected_first_type() {
    let mut lw = LogWriter::new();
    lw.add_record(b"foo");
    lw.add_record(&big_string(b"bar", 100_000));
    let mut buf = lw.dst;
    buf[6] = RecordType::First as u8;
    fix_checksum(&mut buf, 0, 3);

    let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
    assert_eq!(got, vec![big_string(b"bar", 100_000)]);
    assert_eq!(dropped_bytes, 3);
    assert!(message.contains("partial record without end"), "{message}");
}

#[test]
fn test_cpp_port_log_missing_last_is_ignored() {
    let mut lw = LogWriter::new();
    lw.add_record(&big_string(b"bar", BLOCK_SIZE));
    let mut buf = lw.dst;
    buf.truncate(buf.len() - 14);

    let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
    assert_eq!(got.len(), 0);
    assert_eq!(dropped_bytes, 0);
    assert_eq!(message, "");
}

#[test]
fn test_cpp_port_log_partial_last_is_ignored() {
    let mut lw = LogWriter::new();
    lw.add_record(&big_string(b"bar", BLOCK_SIZE));
    let mut buf = lw.dst;
    buf.truncate(buf.len() - 1);

    let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
    assert_eq!(got.len(), 0);
    assert_eq!(dropped_bytes, 0);
    assert_eq!(message, "");
}

#[test]
fn test_cpp_port_log_error_joins_records() {
    let mut lw = LogWriter::new();
    lw.add_record(&big_string(b"foo", BLOCK_SIZE));
    lw.add_record(&big_string(b"bar", BLOCK_SIZE));
    lw.add_record(b"correct");
    let mut buf = lw.dst;

    for b in &mut buf[BLOCK_SIZE..2 * BLOCK_SIZE] {
        *b = b'x';
    }

    let (got, dropped_bytes, _) = read_all_reporting(&buf, BLOCK_SIZE, 10);
    assert_eq!(got, vec![b"correct".to_vec()]);
    assert!(dropped_bytes >= 2 * BLOCK_SIZE, "{dropped_bytes}");
    assert!(dropped_bytes <= 2 * BLOCK_SIZE + 100, "{dropped_bytes}");
}

#[test]
fn test_cpp_port_log_random_read() {
    use rand::{RngExt, SeedableRng};

    let mut rng = rand::rngs::StdRng::seed_from_u64(301);
    let records: Vec<Vec<u8>> = (0..500)
        .map(|_| {
            let max_len = 1usize << rng.random_range(0..=17);
            let len = rng.random_range(0..max_len);
            (0..len).map(|_| rng.random()).collect()
        })
        .collect();
    let refs: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
    let buf = build_log(&refs, BLOCK_SIZE);
    assert_eq!(read_all(&buf, BLOCK_SIZE, records.len() + 10), records);
}
