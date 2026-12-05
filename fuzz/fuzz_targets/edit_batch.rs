#![no_main]
libfuzzer_sys::fuzz_target!(|data: &[u8]| {
    let Some((&k, rest)) = data.split_first() else {
        return;
    };
    if k & 1 == 0 {
        leveldb::fuzzing::edit(rest);
    } else {
        leveldb::fuzzing::batch(rest);
    }
});
