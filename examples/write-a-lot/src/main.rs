extern crate rand;
extern crate rusty_leveldb;

use rand::distr::{Alphanumeric, SampleString};
use rusty_leveldb::{CompressorId, DB, Options, compressor};

use std::error::Error;

const KEY_LEN: usize = 16;
const VAL_LEN: usize = 48;

fn gen_string(len: usize) -> String {
    Alphanumeric.sample_string(&mut rand::rng(), len)
}

fn fill_db(db: &mut DB, entries: usize) -> Result<(), Box<dyn Error>> {
    for i in 0..entries {
        let (k, v) = (gen_string(KEY_LEN), gen_string(VAL_LEN));
        db.put(k.as_bytes(), v.as_bytes())?;

        if i % 100 == 0 {
            db.flush()?;
        }
    }
    Ok(())
}

fn main() {
    let opt = Options {
        compressor: Some(compressor::SnappyCompressor::ID),
        ..Default::default()
    };
    let mut db = DB::open(std::env::temp_dir().join("rusty-leveldb-write-a-lot"), opt).unwrap();

    fill_db(&mut db, 32768).unwrap();

    db.close().unwrap();
}
