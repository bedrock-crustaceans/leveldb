use std::fs::OpenOptions;
use std::io::{self, BufRead};
use std::path::Path;

async fn update_count(w: &str, store: &leveldb_tokio::Db) {
    let mut count: usize = 0;
    if let Some(v) = store.get(w).await.unwrap() {
        let s = String::from_utf8(v).unwrap();
        count = s.parse::<usize>().unwrap();
    }
    count += 1;
    let s = count.to_string();
    store.put(w, s).await.unwrap();
}

async fn run(store: &leveldb_tokio::Db) -> io::Result<()> {
    let files = std::env::args().skip(1);

    for f in files {
        let f = OpenOptions::new().read(true).open(Path::new(&f))?;
        for line in io::BufReader::new(f).lines() {
            for word in line.unwrap().split_whitespace() {
                let mut word = word.to_ascii_lowercase();
                word.retain(|c| c.is_ascii_alphanumeric());
                update_count(&word, store).await;
            }
        }
    }

    Ok(())
}

#[tokio::main]
async fn main() {
    let opts = leveldb_tokio::Options::default()
        .create_if_missing(true)
        .no_compression();
    let store = leveldb_tokio::Db::open("wordsdb", opts).await.unwrap();

    run(&store).await.unwrap();
    store.shutdown().await.unwrap();
}
