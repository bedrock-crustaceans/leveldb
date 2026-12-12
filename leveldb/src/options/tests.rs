use super::*;

#[test]
fn defaults_and_debug() {
    let opt = Options::default();
    let debug = format!("{opt:?}");
    assert!(
        debug.starts_with("Options { cmp: \"leveldb.BytewiseComparator\""),
        "{debug}"
    );
    assert!(
        debug.contains("compressor_list: CompressorList([1"),
        "{debug}"
    );
}

#[test]
fn level_tuning_defaults_match_leveldb() {
    let opt = Options::default().sanitized().unwrap();
    assert_eq!(opt.l0_compaction_trigger, 4);
    assert_eq!(opt.l0_slowdown_writes_trigger, 8);
    assert_eq!(opt.l0_stop_writes_trigger, 12);
    assert_eq!(opt.level_base_bytes, 10 << 20);
    assert_eq!(opt.level_size_multiplier, 10);
}

#[test]
fn invalid_level_tuning_is_rejected() {
    let invalid = [
        Options::default().l0_compaction_trigger(0),
        Options::default().l0_compaction_trigger(9),
        Options::default().l0_stop_writes_trigger(7),
        Options::default().level_base_bytes(0),
        Options::default().level_size_multiplier(1),
    ];
    for opt in invalid {
        let error = opt.sanitized().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    }
    let valid = Options::default()
        .l0_compaction_trigger(2)
        .l0_slowdown_writes_trigger(2)
        .l0_stop_writes_trigger(2)
        .level_size_multiplier(2);
    assert!(valid.sanitized().is_ok());
}

struct Id9;

impl Compressor for Id9 {
    fn id(&self) -> NonZeroU8 {
        NonZeroU8::new(9).unwrap()
    }

    fn encode(&self, block: &[u8]) -> Result<Vec<u8>> {
        Ok(block.to_vec())
    }

    fn decode(&self, block: &[u8], _limit: usize) -> Result<Vec<u8>> {
        Ok(block.to_vec())
    }
}

#[test]
fn register_and_select_compressor() {
    let id = NonZeroU8::new(9).unwrap();
    let registered = Options::default().register_compressor(Id9);
    assert!(registered.compressor_list.get(id.get()).is_ok());
    assert_eq!(
        registered.write_compressor.as_ref().map(|c| c.id()),
        Some(compressor::SnappyCompressor::ID)
    );

    let selected = Options::default().compressor(Id9);
    assert!(selected.compressor_list.get(id.get()).is_ok());
    assert_eq!(selected.write_compressor.as_ref().map(|c| c.id()), Some(id));
    assert!(selected.no_compression().write_compressor.is_none());
}

#[test]
fn decode_weight_defaults_and_overrides() {
    let id = NonZeroU8::new(9).unwrap();
    let snappy = compressor::SnappyCompressor::ID;
    let options = Options::default().register_compressor(Id9);
    assert_eq!(options.compressor_list.decode_weight(snappy.get()), 1);
    assert_eq!(options.compressor_list.decode_weight(id.get()), 8);
    assert_eq!(options.compressor_list.decode_weight(77), 8);
    let tuned = options.decode_weight(id, 2).decode_weight(snappy, 5);
    assert_eq!(tuned.compressor_list.decode_weight(id.get()), 2);
    assert_eq!(tuned.compressor_list.decode_weight(snappy.get()), 5);
    let late = Options::default()
        .decode_weight(id, 3)
        .register_compressor(Id9);
    assert_eq!(late.compressor_list.decode_weight(id.get()), 3);
}
