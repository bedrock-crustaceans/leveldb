use leveldb_tokio::{Db, Options};

#[tokio::test(flavor = "multi_thread")]
async fn database_with_small_open_file_limit_reads_many_tables() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().join("db");
    let options = Options::default()
        .create_if_missing(true)
        .max_open_files(74)
        .write_buffer_size(4 << 10)
        .max_file_size(4 << 10);
    let db = Db::open(&dir, options).await.unwrap();
    for i in 0..3000u32 {
        db.put(format!("key{i:06}").as_bytes(), [7u8; 64])
            .await
            .unwrap();
        if i % 100 == 99 {
            db.flush().await.unwrap();
        }
    }
    for i in (0..3000u32).step_by(7) {
        assert!(
            db.get(format!("key{i:06}").as_bytes())
                .await
                .unwrap()
                .is_some()
        );
    }
    db.close().await.unwrap();
}
