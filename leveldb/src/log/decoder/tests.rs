use super::super::test_util::frame as build;
use super::*;

#[test]
fn full_record_is_borrowed_from_the_fed_bytes_without_a_second_copy() {
    let bytes = build(&[b"alpha".to_vec(), b"beta".to_vec()], BLOCK_SIZE);
    let mut decoder = LogDecoder::new(true);
    decoder.feed(&bytes);
    let Next::Record(first) = decoder.next_record() else {
        panic!("a record");
    };
    assert_eq!(first, b"alpha");
    let Next::Record(second) = decoder.next_record() else {
        panic!("a record");
    };
    assert_eq!(second, b"beta");
    assert_eq!(decoder.record.capacity(), 0);
}

#[test]
fn fragmented_record_is_reassembled_once() {
    let big = vec![7_u8; 100];
    let bytes = build(std::slice::from_ref(&big), 40);
    let mut decoder = LogDecoder::new(true);
    decoder.block_size = 40;
    decoder.feed(&bytes);
    let Next::Record(record) = decoder.next_record() else {
        panic!("a record");
    };
    assert_eq!(record, big.as_slice());
}

fn decode(bytes: &[u8], chunk: usize, block_size: usize) -> (Vec<Vec<u8>>, Vec<usize>, usize) {
    let mut decoder = LogDecoder::new(true);
    decoder.block_size = block_size;
    let mut records = Vec::new();
    let mut fed = 0;
    loop {
        match decoder.next_record() {
            Next::Record(record) => records.push(record.to_vec()),
            Next::Eof => break,
            Next::NeedMore => {
                if fed == bytes.len() {
                    decoder.finish();
                } else {
                    let end = (fed + chunk).min(bytes.len());
                    decoder.feed(&bytes[fed..end]);
                    fed = end;
                }
            }
        }
    }
    let dropped = decoder.take_dropped().iter().map(|d| d.bytes).collect();
    (records, dropped, decoder.last_record_end())
}

fn sample_records() -> Vec<Vec<u8>> {
    (0..40)
        .map(|i| vec![u8::try_from(i).unwrap(); (i * 7) % 53])
        .collect()
}

#[test]
fn decoder_output_is_independent_of_chunking() {
    let block_size = HEADER_SIZE + 20;
    let log = build(&sample_records(), block_size);
    let whole = decode(&log, log.len(), block_size);
    assert_eq!(whole.0, sample_records());
    for chunk in [1, 2, 3, 7, 19, 64] {
        assert_eq!(decode(&log, chunk, block_size), whole, "chunk {chunk}");
    }
}

#[test]
fn decoder_corruption_is_independent_of_chunking() {
    let block_size = HEADER_SIZE + 20;
    let mut log = build(&sample_records(), block_size);
    for at in [9, 50, 140, 300] {
        log[at] ^= 0xff;
    }
    let tail = log.len() - 5;
    log.truncate(tail);
    let whole = decode(&log, log.len(), block_size);
    assert_ne!(whole.1.len(), 0);
    for chunk in [1, 2, 3, 7, 19, 64] {
        assert_eq!(decode(&log, chunk, block_size), whole, "chunk {chunk}");
    }
}
