use super::*;
use crate::options;
use crate::table::blockhandle::BlockHandle;
use std::sync::Arc;

#[test]
fn decoding_from_a_window_shares_the_window_and_matches_decoding_a_copy() {
    use crate::util::entry_cursor::BlockingCursor;

    let opt = options::for_test().table_options();
    let mut builder = opt.data_block_builder();
    builder.add(b"alpha", b"1");
    builder.add(b"beta", b"2");
    let mut bytes = builder.finish().unwrap().to_vec();
    let data_size = bytes.len();
    bytes.push(NO_COMPRESSION);
    bytes.extend_from_slice(&[0; 4]);
    let request = ReadRequest {
        offset: 10,
        len: bytes.len(),
    };
    let mut padded = vec![9_u8; 10];
    padded.extend_from_slice(&bytes);
    padded.extend_from_slice(&[9; 10]);
    let window = Bytes::from(padded);

    let shared = opt
        .decode_in(request, &window, 10, false, &mut Scratch::default())
        .unwrap();
    let copied = opt
        .decode(request, Bytes::from(bytes), false, &mut Scratch::default())
        .unwrap();

    assert_eq!(shared.len(), data_size);
    let (mut a, mut b) = (shared.iter(), copied.iter());
    while let (Some(x), Some(y)) = (a.next_entry(), b.next_entry()) {
        assert_eq!(x, y);
    }
}

#[test]
fn inflated_blocks_do_not_keep_spare_capacity() {
    struct Padded;
    impl crate::Compressor for Padded {
        fn id(&self) -> std::num::NonZeroU8 {
            std::num::NonZeroU8::new(9).unwrap()
        }
        fn encode(&self, block: &[u8]) -> Result<Vec<u8>> {
            Ok(block.to_vec())
        }
        fn decode(&self, block: &[u8], _limit: usize) -> Result<Vec<u8>> {
            let mut out = Vec::with_capacity(1 << 20);
            out.extend_from_slice(block);
            Ok(out)
        }
    }
    let opt = options::for_test()
        .register_compressor(Padded)
        .table_options();
    let mut bytes = vec![1_u8; 4096];
    bytes.push(9);
    bytes.extend_from_slice(&[0; 4]);
    let request = ReadRequest {
        offset: 0,
        len: bytes.len(),
    };
    let decoded = opt
        .decode_payload(request, &bytes, false, &mut Scratch::default())
        .unwrap();
    let Decoded::Inflated(inflated) = decoded else {
        panic!("expected an inflated block");
    };
    assert_eq!(inflated.len(), 4096);
    assert!(inflated.capacity() <= 4096 + 4096 / 8);
}

#[test]
fn read_table_block_huge_size_errors() {
    let backing = Bytes::from(vec![0u8; 64]);
    let opt = options::for_test().table_options();
    let handle = BlockHandle::new(0, u64::MAX - 2);

    let res = read_table_block(&opt, true, &backing, &handle, backing.len());
    assert!(res.is_err());
}

#[test]
fn an_unregistered_compressor_is_not_supported_unless_the_block_is_damaged() {
    let data = b"block contents";
    let block_type = 42;
    let mut digest = crc::digest();
    digest.update(data);
    digest.update(&[block_type]);
    let mut file = data.to_vec();
    file.push(block_type);
    file.extend_from_slice(&crate::util::crc::mask_crc(digest.finalize()).to_le_bytes());

    let handle = BlockHandle::new(0, data.len() as u64);
    let opt = options::for_test().table_options();
    let read = |file: &[u8], verify| {
        read_table_block(&opt, verify, file, &handle, file.len())
            .err()
            .unwrap()
    };
    for verify in [true, false] {
        let e = read(&file, verify);
        assert_eq!(e.kind(), ErrorKind::NotSupported);
        assert!(e.message().contains("id 42"), "{e}");
        assert!(e.message().contains("register_compressor"), "{e}");
    }
    file[data.len()] = 43;
    for verify in [true, false] {
        assert_eq!(read(&file, verify).kind(), ErrorKind::Corruption);
    }
}

#[test]
fn read_table_block_oversize_non_overflowing_errors() {
    let backing = Bytes::from(vec![0u8; 64]);
    let opt = options::for_test().table_options();
    let handle = BlockHandle::new(0, 10_000_000_000);

    let res = read_table_block(&opt, true, &backing, &handle, backing.len());
    assert!(res.is_err());
}

fn stored(len: usize, kind: u8) -> (ReadRequest, Vec<u8>) {
    let mut bytes = vec![0; len];
    bytes[len - BLOCK_TRAILER_LEN] = kind;
    (ReadRequest { offset: 0, len }, bytes)
}

#[test]
fn a_compressed_block_counts_more_than_its_stored_size() {
    let mut opt = options::for_test().table_options();
    opt.inline_decode_limit = 8 * 1024;
    let (request, small) = stored(2 * 1024, 4);
    assert!(opt.is_costly(request, &small, false));
    let (request, tiny) = stored(512, 4);
    assert!(!opt.is_costly(request, &tiny, false));
    let (request, plain) = stored(2 * 1024, NO_COMPRESSION);
    assert!(!opt.is_costly(request, &plain, true));
    let (request, plain) = stored(16 * 1024, NO_COMPRESSION);
    assert!(!opt.is_costly(request, &plain, false));
    assert!(opt.is_costly(request, &plain, true));
}

#[test]
fn the_decode_weight_follows_the_compressor_and_its_override() {
    let snappy = crate::util::compressor::SnappyCompressor::ID;
    let mut opt = options::for_test().table_options();
    opt.inline_decode_limit = 8 * 1024;
    let (request, block) = stored(4 * 1024, snappy.get());
    assert!(!opt.is_costly(request, &block, false));
    Arc::make_mut(&mut opt.compressors).set_weight(snappy, 8);
    assert!(opt.is_costly(request, &block, false));
    Arc::make_mut(&mut opt.compressors).set_weight(snappy, 1);
    assert!(!opt.is_costly(request, &block, false));
}
