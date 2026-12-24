use super::*;

#[test]
fn one_scratch_serves_many_blocks_and_compressors() {
    let compressors: &[&dyn Compressor] = &[
        &SnappyCompressor,
        #[cfg(feature = "zlib")]
        &ZlibCompressor::default(),
        #[cfg(feature = "zlib")]
        &RawDeflateCompressor::default(),
        #[cfg(feature = "zstd")]
        &ZstdCompressor,
    ];
    let mut encode_scratch = Scratch::default();
    let mut decode_scratch = Scratch::default();
    for round in 0..3u8 {
        for compressor in compressors {
            let data: Vec<u8> = (0..5000u32)
                .map(|i| u8::try_from(i % 13).unwrap_or(0).wrapping_add(round))
                .collect();
            let encoded = compressor.encode_with(&data, &mut encode_scratch).unwrap();
            let decoded = compressor
                .decode_with(&encoded, DEFAULT_MAX_BLOCK_SIZE, &mut decode_scratch)
                .unwrap();
            assert_eq!(decoded, data);
            let damaged = &encoded[..encoded.len() / 2];
            assert!(
                compressor
                    .decode_with(damaged, DEFAULT_MAX_BLOCK_SIZE, &mut decode_scratch)
                    .is_err()
            );
            let again = compressor
                .decode_with(&encoded, DEFAULT_MAX_BLOCK_SIZE, &mut decode_scratch)
                .unwrap();
            assert_eq!(again, data);
        }
    }
}

#[cfg(feature = "zlib")]
#[test]
fn zlib_decode_enforces_the_limit_and_rejects_truncation() {
    let data: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
    for compressor in [
        &ZlibCompressor::default() as &dyn Compressor,
        &RawDeflateCompressor::default(),
    ] {
        let encoded = compressor.encode(&data).unwrap();
        assert_eq!(compressor.decode(&encoded, data.len()).unwrap(), data);
        let over = compressor.decode(&encoded, data.len() - 1).unwrap_err();
        assert_eq!(over.kind(), crate::ErrorKind::Corruption);
        let cut = compressor
            .decode(&encoded[..encoded.len() / 2], DEFAULT_MAX_BLOCK_SIZE)
            .unwrap_err();
        assert_eq!(cut.kind(), crate::ErrorKind::Corruption);
        assert_eq!(
            compressor
                .decode(&compressor.encode(&[]).unwrap(), 0)
                .unwrap(),
            b""
        );
    }
}

#[cfg(feature = "zlib")]
#[test]
fn a_shared_scratch_encodes_each_block_as_a_fresh_stream_would() {
    let blocks = [
        b"first block first block first block".repeat(30),
        b"second".repeat(200),
        Vec::new(),
        b"third block".repeat(50),
    ];
    let mut scratch = Scratch::default();
    for compressor in [
        &ZlibCompressor::new(6) as &dyn Compressor,
        &RawDeflateCompressor::new(6),
        &RawDeflateCompressor::new(1),
        &ZlibCompressor::new(9),
    ] {
        for block in &blocks {
            let reused = compressor.encode_with(block, &mut scratch).unwrap();
            assert_eq!(reused, compressor.encode(block).unwrap());
            assert_eq!(
                &compressor.decode(&reused, DEFAULT_MAX_BLOCK_SIZE).unwrap(),
                block
            );
        }
    }
}

#[cfg(feature = "zlib")]
#[test]
fn zlib_compressors_roundtrip_under_their_fork_ids() {
    let data = b"zlib zlib zlib zlib zlib zlib zlib zlib zlib zlib zlib".repeat(20);
    let zlib = ZlibCompressor::default();
    let raw = RawDeflateCompressor::new(9);
    assert_eq!((zlib.id().get(), raw.id().get()), (2, 4));
    for compressor in [&zlib as &dyn Compressor, &raw] {
        let encoded = compressor.encode(&data).unwrap();
        assert!(encoded.len() < data.len());
        assert_eq!(
            compressor.decode(&encoded, DEFAULT_MAX_BLOCK_SIZE).unwrap(),
            data
        );
    }
    let zlib_stream = zlib.encode(&data).unwrap();
    assert_eq!(zlib_stream[0] & 0x0f, 8, "a zlib header names deflate");
}

#[cfg(feature = "zlib")]
#[test]
fn zlib_decode_garbage_is_corruption() {
    for compressor in [
        &ZlibCompressor::default() as &dyn Compressor,
        &RawDeflateCompressor::default(),
    ] {
        let res = compressor.decode(&[0xff; 11], DEFAULT_MAX_BLOCK_SIZE);
        assert_eq!(
            res.err().map(|e| e.kind()),
            Some(crate::ErrorKind::Corruption)
        );
    }
}

#[cfg(feature = "zlib")]
#[test]
fn zlib_compressors_are_not_registered_by_default() {
    let list = crate::options::CompressorList::default();
    assert!(!list.contains(RawDeflateCompressor::ID));
    assert!(!list.contains(ZlibCompressor::ID));
}

#[test]
fn snappy_decodes_the_most_compressible_data_but_no_impossible_length() {
    let zeros = vec![0; 1 << 20];
    let block = SnappyCompressor.encode(&zeros).unwrap();
    assert!(zeros.len() / block.len() >= 20);
    assert_eq!(SnappyCompressor.decode(&block, zeros.len()).unwrap(), zeros);

    let mut declares_100_mb = vec![0x80, 0xc2, 0xd7, 0x2f];
    declares_100_mb.extend([0; 60]);
    let e = SnappyCompressor
        .decode(&declares_100_mb, usize::MAX)
        .unwrap_err();
    assert!(e.to_string().contains("more bytes than it can hold"), "{e}");
}

#[test]
fn snappy_decode_rejects_malformed_input() {
    let cases: [(&str, &[u8]); 2] = [
        (
            "huge declared length",
            &[0xff, 0xff, 0xff, 0xff, 0x0f, 0x00],
        ),
        ("garbage", &[0xff; 11]),
    ];
    for (name, block) in cases {
        let res = SnappyCompressor.decode(block, DEFAULT_MAX_BLOCK_SIZE);
        assert_eq!(
            res.err().map(|e| e.kind()),
            Some(crate::ErrorKind::Corruption),
            "{name}"
        );
    }
}

#[cfg(feature = "zstd")]
#[test]
fn zstd_compressor_id() {
    assert_eq!(ZstdCompressor::ID.get(), 2);
}

#[cfg(feature = "zstd")]
#[test]
fn zstd_compressor_roundtrip() {
    let compressor = ZstdCompressor;
    let data = b"Hello, zstd compression in LevelDB! \
                 This is a test of the round-trip encode/decode path."
        .to_vec();
    let encoded = compressor.encode(&data).unwrap();
    assert_ne!(encoded, data);
    let decoded = compressor.decode(&encoded, DEFAULT_MAX_BLOCK_SIZE).unwrap();
    assert_eq!(decoded, data);
}

#[cfg(feature = "zstd")]
#[test]
fn zstd_without_content_size_is_not_sized_to_the_limit() {
    let data = vec![7u8; 4096];
    let mut compressor = zstd::bulk::Compressor::new(3).unwrap();
    compressor.include_contentsize(false).unwrap();
    let encoded = compressor.compress(&data).unwrap();
    let decoded = ZstdCompressor
        .decode(&encoded, DEFAULT_MAX_BLOCK_SIZE)
        .unwrap();
    assert_eq!(decoded, data);
    assert!(decoded.capacity() <= 2 * 4096);
    let too_big = ZstdCompressor.decode(&encoded, 4095);
    assert_eq!(
        too_big.err().map(|e| e.kind()),
        Some(crate::ErrorKind::Corruption)
    );
}

#[cfg(feature = "zstd")]
#[test]
fn zstd_compressor_empty_input() {
    let compressor = ZstdCompressor;
    let data = Vec::new();
    let encoded = compressor.encode(&data).unwrap();
    let decoded = compressor.decode(&encoded, DEFAULT_MAX_BLOCK_SIZE).unwrap();
    assert_eq!(decoded, data);
}

#[cfg(feature = "zstd")]
#[test]
fn zstd_is_not_registered_by_default() {
    let list = crate::options::CompressorList::default();
    assert!(list.contains(SnappyCompressor::ID));
    assert!(!list.contains(ZstdCompressor::ID));
}
