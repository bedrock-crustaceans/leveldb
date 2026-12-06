# mcpe

Registers custom compressors: zlib under id 2 and raw deflate under id 4, writing new blocks with raw deflate.

```sh
cargo run -p mcpe              # write and read back a small database
cargo run -p mcpe -- <db dir>  # compact a copy of an existing database and check nothing was lost
```
