use super::test_util::{LogReader, frame as frame_with_block};
use super::*;
use integer_encoding::FixedInt;
use std::io::Read;

const SMALL_BLOCK: usize = HEADER_SIZE + 10;

struct Scan {
    records: Vec<Vec<u8>>,
    dropped: usize,
    reasons: String,
}

fn repeat_unit(unit: &[u8], len: usize) -> Vec<u8> {
    unit.iter().copied().cycle().take(len).collect()
}

fn frame(records: &[&[u8]]) -> Vec<u8> {
    frame_with_block(records, BLOCK_SIZE)
}

fn scan_with_block(bytes: &[u8], block_size: usize) -> Scan {
    let mut reader = LogReader::new(bytes, true);
    reader.decoder.block_size = block_size;
    let mut scratch = Vec::new();
    let mut records = Vec::new();
    let mut budget = bytes.len() + 16;
    while reader
        .read(&mut scratch)
        .expect("in-memory read cannot fail")
    {
        records.push(scratch.clone());
        budget = budget.checked_sub(1).expect("reader failed to terminate");
    }
    let dropped = reader.take_dropped();
    Scan {
        records,
        dropped: dropped.iter().map(|d| d.bytes).sum(),
        reasons: dropped.iter().map(|d| d.reason.to_string()).collect(),
    }
}

fn scan(bytes: &[u8]) -> Scan {
    scan_with_block(bytes, BLOCK_SIZE)
}

fn records_of(bytes: &[u8]) -> Vec<Vec<u8>> {
    scan(bytes).records
}

fn restamp(bytes: &mut [u8], header_at: usize, payload_len: usize) {
    let mut digest = crc::digest();
    digest.update(&bytes[header_at + 6..header_at + HEADER_SIZE + payload_len]);
    let checksum = mask_crc(digest.finalize());
    bytes[header_at..header_at + 4].copy_from_slice(&checksum.encode_fixed_vec());
}

fn set_type(bytes: &mut [u8], kind: RecordType) {
    bytes[6] = kind as u8;
    restamp(bytes, 0, 3);
}

fn owned(records: &[&[u8]]) -> Vec<Vec<u8>> {
    records.iter().map(|r| r.to_vec()).collect()
}

fn last_end_after_draining(bytes: &[u8]) -> usize {
    let mut reader = LogReader::new(bytes, true);
    let mut scratch = Vec::new();
    while reader.read(&mut scratch).unwrap() {}
    reader.last_record_end()
}

#[test]
fn crc_of_constant_buffers() {
    assert_eq!(crc::crc32([0_u8; 32]), 0x8a91_36aa);
    assert_eq!(crc::crc32([0xff_u8; 32]), 0x62a8_ab43);
}

#[test]
fn writer_offset_accounts_for_every_header() {
    let payloads: [&[u8]; 3] = [b"alpha record, a bit longer", b"beta", b"gamma!"];
    let mut writer = LogWriter::new();
    for p in payloads {
        writer.add_record(p);
    }
    let payload_total: usize = payloads.iter().map(|p| p.len()).sum();
    assert_eq!(
        writer.current_block_offset,
        payload_total + payloads.len() * HEADER_SIZE
    );
}

#[test]
fn writer_resumed_at_offset_emits_the_remaining_suffix() {
    let payloads: [&[u8]; 4] = [b"one one one", b"two", b"three three", b"four"];
    let mut full = LogWriter::new();
    for p in payloads {
        full.add_record(p);
    }
    let resume_at = payloads[0].len() + payloads[1].len() + 2 * HEADER_SIZE;

    let mut resumed = LogWriter::new_with_off(resume_at);
    for p in &payloads[2..] {
        resumed.add_record(p);
    }
    assert_eq!(full.dst[resume_at..], resumed.dst);
}

#[test]
fn appended_bytes_extend_an_existing_log() {
    let mut first = LogWriter::new();
    first.add_record(b"before");
    let mut log = first.dst.clone();

    let mut second = LogWriter::new_with_off(first.current_block_offset);
    second.add_record(b"after");
    log.extend_from_slice(&second.dst);

    assert_eq!(records_of(&log), owned(&[b"before", b"after"]));
}

#[test]
fn take_buffered_hands_over_bytes_and_resets_buffer() {
    let mut writer = LogWriter::new();
    writer.add_record(b"payload");
    let expected = frame(&[b"payload"]);
    let taken = writer.take_buffered();
    assert_eq!(taken, expected);
    assert_eq!(writer.dst, Vec::<u8>::new());
    assert_eq!(writer.dst.capacity(), expected.len());
}

#[test]
fn empty_record_is_a_bare_full_header() {
    let mut writer = LogWriter::new();
    writer.add_record(&[]);
    assert_eq!(writer.current_block_offset, HEADER_SIZE);

    let mut expected = mask_crc(crc::crc32([RecordType::Full as u8])).encode_fixed_vec();
    expected.extend_from_slice(&[0, 0, RecordType::Full as u8]);
    assert_eq!(writer.dst, expected);
}

#[test]
fn last_record_end_tracks_the_last_intact_record() {
    let big = vec![b'x'; BLOCK_SIZE + 100];
    let log = frame(&[b"first", &big]);
    let first_end = HEADER_SIZE + 5;

    assert_eq!(last_end_after_draining(&log), log.len());
    assert_eq!(last_end_after_draining(&log[..log.len() - 1]), first_end);
    assert_eq!(last_end_after_draining(&log[..first_end + 3]), first_end);

    let mut flipped = log.clone();
    *flipped.last_mut().unwrap() ^= 0xff;
    assert_eq!(last_end_after_draining(&flipped), first_end);
}

#[test]
fn last_record_end_ignores_block_trailer_padding() {
    let tight = frame(&[&vec![b'y'; BLOCK_SIZE - HEADER_SIZE - 3]]);
    assert_eq!(tight.len(), BLOCK_SIZE - 3);
    assert_eq!(last_end_after_draining(&tight), tight.len());

    let mut padded = tight.clone();
    padded.extend_from_slice(&[0; 3]);
    assert_eq!(last_end_after_draining(&padded), tight.len());
}

#[test]
fn empty_input_yields_nothing() {
    let outcome = scan(&[]);
    assert_eq!(outcome.records, Vec::<Vec<u8>>::new());
    assert_eq!(outcome.dropped, 0);
}

#[test]
fn reader_stays_at_eof_once_exhausted() {
    let payloads: [&[u8]; 4] = [b"red", b"green", b"", b"blue!"];
    let log = frame(&payloads);
    let mut reader = LogReader::new(log.as_slice(), true);
    let mut scratch = Vec::new();
    for expected in payloads {
        assert!(reader.read(&mut scratch).unwrap());
        assert_eq!(scratch, expected);
    }
    for _ in 0..2 {
        assert!(!reader.read(&mut scratch).unwrap());
    }
}

#[test]
fn many_small_records_span_many_blocks() {
    let expected: Vec<Vec<u8>> = (0..2000).map(|i| format!("{i}.").into_bytes()).collect();
    let borrowed: Vec<&[u8]> = expected.iter().map(Vec::as_slice).collect();
    assert_eq!(records_of(&frame(&borrowed)), expected);
}

#[test]
fn records_larger_than_a_block_are_reassembled() {
    let expected = vec![
        b"tiny".to_vec(),
        repeat_unit(b"mid", 50_000),
        repeat_unit(b"huge", 100_000),
    ];
    let borrowed: Vec<&[u8]> = expected.iter().map(Vec::as_slice).collect();
    assert_eq!(records_of(&frame(&borrowed)), expected);
}

#[test]
fn random_sized_random_content_round_trips() {
    use rand::{RngExt, SeedableRng};

    let mut rng = rand::rngs::StdRng::seed_from_u64(7919);
    let expected: Vec<Vec<u8>> = (0..500)
        .map(|_| {
            let ceiling = 1usize << rng.random_range(0..=17);
            let len = rng.random_range(0..ceiling);
            (0..len).map(|_| rng.random()).collect()
        })
        .collect();
    let borrowed: Vec<&[u8]> = expected.iter().map(Vec::as_slice).collect();
    assert_eq!(records_of(&frame(&borrowed)), expected);
}

#[test]
fn tiny_blocks_round_trip_with_fragmentation() {
    let expected: Vec<Vec<u8>> = vec![
        b"z".to_vec(),
        b"abcdefghi".to_vec(),
        b"123456789012".to_vec(),
        b"0101010101010101010101".to_vec(),
        b"end".to_vec(),
    ];
    let borrowed: Vec<&[u8]> = expected.iter().map(Vec::as_slice).collect();
    let log = frame_with_block(&borrowed, SMALL_BLOCK);
    assert_eq!(scan_with_block(&log, SMALL_BLOCK).records, expected);
}

struct TinyDamage {
    name: &'static str,
    payloads: &'static [&'static [u8]],
    apply: fn(&mut Vec<u8>),
    survivors: &'static [&'static [u8]],
}

#[test]
fn tiny_block_damage_is_skipped_without_looping() {
    let cases = [
        TinyDamage {
            name: "truncated tail",
            payloads: &[b"hello", b"world"],
            apply: |b| b.truncate(b.len() - 3),
            survivors: &[b"hello"],
        },
        TinyDamage {
            name: "bad checksum",
            payloads: &[b"abcdefghi", b"123456789012", b"0101010101010101010101"],
            apply: |b| b[2] += 1,
            survivors: &[b"123456789012", b"0101010101010101010101"],
        },
        TinyDamage {
            name: "unknown type",
            payloads: &[b"abcdefghi", b"second"],
            apply: |b| b[6] = 99,
            survivors: &[b"second"],
        },
        TinyDamage {
            name: "oversized length",
            payloads: &[b"abcdefghi", b"second"],
            apply: |b| b[4..6].fill(0xff),
            survivors: &[b"second"],
        },
        TinyDamage {
            name: "zeroed header",
            payloads: &[b"abcdefghi", b"second"],
            apply: |b| b[..HEADER_SIZE].fill(0),
            survivors: &[b"second"],
        },
    ];
    for case in cases {
        let mut log = frame_with_block(case.payloads, SMALL_BLOCK);
        (case.apply)(&mut log);
        let outcome = scan_with_block(&log, SMALL_BLOCK);
        assert_eq!(outcome.records, owned(case.survivors), "{}", case.name);
    }
}

#[test]
fn block_end_layouts_decode_without_drops() {
    let trailing_empty: &[&[u8]] = &[b"", b"tail"];
    let trailing_tail: &[&[u8]] = &[b"tail"];
    let nothing: &[&[u8]] = &[];
    let cases: [(&str, usize, usize, &[&[u8]]); 4] = [
        (
            "header-sized gap then empty",
            2 * HEADER_SIZE,
            0,
            trailing_empty,
        ),
        ("header-sized gap", 2 * HEADER_SIZE, 0, trailing_tail),
        (
            "short padding then empty",
            2 * HEADER_SIZE,
            4,
            trailing_empty,
        ),
        ("log ends inside padding", 2 * HEADER_SIZE, 4, nothing),
    ];
    for (name, reserve, extra, rest) in cases {
        let head = repeat_unit(b"foo", BLOCK_SIZE - reserve + extra);
        let mut writer = LogWriter::new();
        writer.add_record(&head);
        assert_eq!(
            writer.current_block_offset,
            BLOCK_SIZE - HEADER_SIZE + extra,
            "{name}"
        );
        for r in rest {
            writer.add_record(r);
        }
        let outcome = scan(&writer.dst);
        let mut expected = vec![head];
        expected.extend(rest.iter().map(|r| r.to_vec()));
        assert_eq!(outcome.records, expected, "{name}");
        assert_eq!(outcome.dropped, 0, "{name}");
        assert_eq!(outcome.reasons, "", "{name}");
    }
}

struct Corruption {
    name: &'static str,
    log: Vec<u8>,
    records: Vec<Vec<u8>>,
    dropped: usize,
    reason: Option<&'static str>,
}

fn single_foo() -> Vec<u8> {
    frame(&[b"foo"])
}

fn header_corruption_cases() -> Vec<Corruption> {
    let mut cases = Vec::new();

    let mut log = single_foo();
    log[6] += 100;
    restamp(&mut log, 0, 3);
    cases.push(Corruption {
        name: "unrecognised type byte",
        log,
        records: vec![],
        dropped: 3,
        reason: Some("unknown record type"),
    });

    let mut log = single_foo();
    log.truncate(log.len() - 4);
    cases.push(Corruption {
        name: "payload cut short by crash",
        log,
        records: vec![],
        dropped: 0,
        reason: None,
    });

    let mut log = single_foo();
    log.truncate(log.len() - 1);
    cases.push(Corruption {
        name: "final byte missing",
        log,
        records: vec![],
        dropped: 0,
        reason: None,
    });

    let mut log = frame(&[&repeat_unit(b"bar", BLOCK_SIZE - HEADER_SIZE), b"foo"]);
    log[4] = log[4].wrapping_add(1);
    cases.push(Corruption {
        name: "length field off by one in a full block",
        log,
        records: owned(&[b"foo"]),
        dropped: BLOCK_SIZE,
        reason: Some("bad record length"),
    });

    let mut log = frame(&[b"foo", b"bar"]);
    log[HEADER_SIZE + 3 + 4..HEADER_SIZE + 3 + 6].fill(0xff);
    cases.push(Corruption {
        name: "length overruns the last block",
        log,
        records: owned(&[b"foo"]),
        dropped: 0,
        reason: None,
    });

    let mut log = single_foo();
    log[0] = log[0].wrapping_add(10);
    cases.push(Corruption {
        name: "stored checksum altered",
        log,
        records: vec![],
        dropped: 10,
        reason: Some("checksum mismatch"),
    });

    let mut log = single_foo();
    log.resize(2 * BLOCK_SIZE + 100, 0);
    cases.push(Corruption {
        name: "zero padding after the data",
        log,
        records: owned(&[b"foo"]),
        dropped: 0,
        reason: None,
    });

    cases
}

fn fragment_corruption_cases() -> Vec<Corruption> {
    let mut cases = Vec::new();

    for (name, kind) in [
        ("orphaned middle fragment", RecordType::Middle),
        ("orphaned last fragment", RecordType::Last),
    ] {
        let mut log = single_foo();
        set_type(&mut log, kind);
        cases.push(Corruption {
            name,
            log,
            records: vec![],
            dropped: 3,
            reason: Some("missing start"),
        });
    }

    let mut log = frame(&[b"foo", b"bar"]);
    set_type(&mut log, RecordType::First);
    cases.push(Corruption {
        name: "first fragment never completed before a full record",
        log,
        records: owned(&[b"bar"]),
        dropped: 3,
        reason: Some("partial record without end"),
    });

    let spanning = repeat_unit(b"bar", 100_000);
    let mut log = frame(&[b"foo", &spanning]);
    set_type(&mut log, RecordType::First);
    cases.push(Corruption {
        name: "first fragment never completed before another first",
        log,
        records: vec![spanning],
        dropped: 3,
        reason: Some("partial record without end"),
    });

    for (name, cut) in [("last fragment missing", 14), ("last fragment partial", 1)] {
        let mut log = frame(&[&repeat_unit(b"bar", BLOCK_SIZE)]);
        log.truncate(log.len() - cut);
        cases.push(Corruption {
            name,
            log,
            records: vec![],
            dropped: 0,
            reason: None,
        });
    }

    cases
}

#[test]
fn corruption_is_reported_with_exact_drop_accounting() {
    let cases = header_corruption_cases()
        .into_iter()
        .chain(fragment_corruption_cases());
    for case in cases {
        let outcome = scan(&case.log);
        assert_eq!(outcome.records, case.records, "{}", case.name);
        assert_eq!(outcome.dropped, case.dropped, "{}", case.name);
        match case.reason {
            Some(text) => assert!(
                outcome.reasons.contains(text),
                "{}: {}",
                case.name,
                outcome.reasons
            ),
            None => assert_eq!(outcome.reasons, "", "{}", case.name),
        }
    }
}

#[test]
fn wiping_two_whole_blocks_loses_only_what_they_held() {
    let mut log = frame(&[
        &repeat_unit(b"foo", BLOCK_SIZE),
        &repeat_unit(b"bar", BLOCK_SIZE),
        b"correct",
    ]);
    log[BLOCK_SIZE..2 * BLOCK_SIZE].fill(b'x');

    let outcome = scan(&log);
    assert_eq!(outcome.records, owned(&[b"correct"]));
    assert!((2 * BLOCK_SIZE..=2 * BLOCK_SIZE + 100).contains(&outcome.dropped));
}

struct Dribble<'a> {
    rest: &'a [u8],
    step: usize,
    fail_when_empty: bool,
}

impl Read for Dribble<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.rest.is_empty() && self.fail_when_empty {
            self.fail_when_empty = false;
            return Err(std::io::Error::other("injected failure"));
        }
        let n = buf.len().min(self.step).min(self.rest.len());
        buf[..n].copy_from_slice(&self.rest[..n]);
        self.rest = &self.rest[n..];
        Ok(n)
    }
}

fn log_damaged_in_first_block() -> Vec<u8> {
    let mut writer = LogWriter::new();
    writer.add_record(b"corrupt");
    writer.add_record(b"same-block");
    let overflow = BLOCK_SIZE - writer.current_block_offset - HEADER_SIZE + 5;
    writer.add_record(&repeat_unit(b"p", overflow));
    writer.add_record(b"survivor");
    let mut log = writer.dst;
    log[0] ^= 0xff;
    log
}

#[test]
fn resync_after_damage_works_with_small_reads() {
    let log = log_damaged_in_first_block();
    let mut reader = LogReader::new(
        Dribble {
            rest: &log,
            step: 100,
            fail_when_empty: false,
        },
        true,
    );
    let mut scratch = Vec::new();
    let mut found = Vec::new();
    while reader.read(&mut scratch).unwrap() {
        found.push(scratch.clone());
        assert!(found.len() < 10, "reader did not terminate");
    }
    assert_eq!(found, owned(&[b"survivor"]));
    let dropped: usize = reader.take_dropped().iter().map(|d| d.bytes).sum();
    assert_eq!(dropped, BLOCK_SIZE + 5);
}

#[test]
fn io_errors_surface_while_resyncing() {
    let log = log_damaged_in_first_block();
    let mut reader = LogReader::new(
        Dribble {
            rest: &log[..HEADER_SIZE + b"corrupt".len()],
            step: BLOCK_SIZE,
            fail_when_empty: true,
        },
        true,
    );
    assert!(reader.read(&mut Vec::new()).is_err());
}

#[test]
fn io_error_on_first_read_is_returned() {
    let mut reader = LogReader::new(
        Dribble {
            rest: &[],
            step: 1,
            fail_when_empty: true,
        },
        true,
    );
    assert!(reader.read(&mut Vec::new()).is_err());
}

#[test]
fn a_block_with_exactly_a_header_left_takes_an_empty_first_fragment() {
    let mut writer = LogWriter::new();
    let big = vec![b'a'; BLOCK_SIZE - 2 * HEADER_SIZE];
    writer.add_record(&big);
    writer.add_record(b"xyz");
    let bytes = writer.take_buffered();

    assert_eq!(bytes.len(), BLOCK_SIZE + HEADER_SIZE + 3);
    assert_eq!(bytes[BLOCK_SIZE - HEADER_SIZE + 4..BLOCK_SIZE - 1], [0, 0]);
    assert_eq!(bytes[BLOCK_SIZE - 1], RecordType::First as u8);
    assert_eq!(bytes[BLOCK_SIZE + HEADER_SIZE - 1], RecordType::Last as u8);
    assert_eq!(records_of(&bytes), owned(&[&big, b"xyz"]));
}

#[test]
fn a_block_with_less_than_a_header_left_is_zero_padded() {
    let mut writer = LogWriter::new();
    writer.add_record(&vec![b'a'; BLOCK_SIZE - HEADER_SIZE - 6]);
    writer.add_record(b"xyz");
    let bytes = writer.take_buffered();

    assert_eq!(bytes.len(), BLOCK_SIZE + HEADER_SIZE + 3);
    assert_eq!(bytes[BLOCK_SIZE - 6..BLOCK_SIZE], [0; 6]);
    assert_eq!(bytes[BLOCK_SIZE + HEADER_SIZE - 1], RecordType::Full as u8);
}

fn empty_first_then(kind: RecordType) -> Vec<u8> {
    let mut writer = LogWriter::new();
    writer.add_record(&vec![b'a'; BLOCK_SIZE - 2 * HEADER_SIZE]);
    writer.add_record(b"xyz");
    let mut bytes = writer.take_buffered();
    bytes[BLOCK_SIZE + 6] = kind as u8;
    restamp(&mut bytes, BLOCK_SIZE, 3);
    bytes
}

#[test]
fn an_empty_first_fragment_followed_by_a_full_record_drops_nothing() {
    let outcome = scan(&empty_first_then(RecordType::Full));
    assert_eq!(outcome.records.len(), 2);
    assert_eq!(outcome.records[1], b"xyz");
    assert_eq!(outcome.dropped, 0);
    assert_eq!(outcome.reasons, "");
}

#[test]
fn an_empty_first_fragment_followed_by_another_first_reports_only_the_dangling_end() {
    let outcome = scan(&empty_first_then(RecordType::First));
    assert_eq!(outcome.records.len(), 1);
    assert!(!outcome.reasons.contains("partial record without end(2)"));
}

fn drain_available(decoder: &mut LogDecoder, into: &mut Vec<Vec<u8>>) {
    while let Next::Record(record) = decoder.next_record() {
        into.push(record.to_vec());
    }
}

#[test]
fn a_feed_ending_inside_the_block_trailer_loses_no_bytes() {
    let first = vec![b'y'; BLOCK_SIZE - HEADER_SIZE - 3];
    let bytes = frame(&[&first, b"foo", b"bar"]);
    for split in [BLOCK_SIZE - 3, BLOCK_SIZE - 2, BLOCK_SIZE - 1, BLOCK_SIZE] {
        let mut decoder = LogDecoder::new(true);
        let mut records = Vec::new();
        decoder.feed(&bytes[..split]);
        drain_available(&mut decoder, &mut records);
        decoder.feed(&bytes[split..]);
        decoder.finish();
        drain_available(&mut decoder, &mut records);
        assert_eq!(
            records,
            owned(&[&first, b"foo", b"bar"]),
            "split at {split}"
        );
        assert!(decoder.take_dropped().is_empty(), "split at {split}");
    }
}
