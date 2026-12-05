# C++ compatibility fixtures

`compat.cc` writes and dumps databases with google/leveldb so the Rust crates can be checked
against it. The fixtures in `leveldb/tests/fixtures/cpp` were made with it:

```sh
g++ -O2 -std=c++17 -Ileveldb/include -Ileveldb compat.cc -o compat_cc \
    leveldb/build/libleveldb.a -lsnappy -lzstd -lpthread
./compat_cc write snappy - snappy.model 101 2000 small
./compat_cc write none - none.model 102 2000 none bloom small
./compat_cc write zstd - zstd.model 103 2000 zstd compact small
./compat_cc write crash - crash.model 104 600 small crash
rm -f */LOCK */LOG */LOG.old
```

LevelDB must be built with snappy and zstd (`-DHAVE_SNAPPY=1 -DHAVE_ZSTD=1`). A model file holds
one line per live key: the key in hex, the value length and the value's FNV-1a 64 hash.
`./compat_cc dump <dir> <model_out> [zstd]` reads a database back, forward and backward, and
`lock`/`lockhold` check that the two implementations exclude each other.
