use std::time::Duration;

use leveldb_tokio::{Db, Options};

async fn churn_and_compact() {
    let options = Options::default()
        .create_if_missing(true)
        .write_buffer_size(64 * 1024);
    let db = Db::open_in_memory(options).await.unwrap();
    for pass in 0..4_u8 {
        for i in 0..3000_u32 {
            let key = i.wrapping_mul(2_654_435_761) % 4000;
            db.put(format!("key{key:08}"), vec![b'a' + pass; 200])
                .await
                .unwrap();
        }
        db.flush().await.unwrap();
    }
    db.compact_range(None, None).await.unwrap();
    db.wait_idle().await.unwrap();
}

fn finishes_with(blocking_threads: usize, databases: usize) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(blocking_threads)
        .enable_all()
        .build()
        .unwrap();
    let finished = runtime.block_on(async {
        let tasks: Vec<_> = (0..databases)
            .map(|_| tokio::spawn(churn_and_compact()))
            .collect();
        tokio::time::timeout(Duration::from_secs(60), async {
            for task in tasks {
                task.await.unwrap();
            }
        })
        .await
    });
    runtime.shutdown_background();
    assert!(
        finished.is_ok(),
        "{databases} databases hung on {blocking_threads} blocking threads"
    );
}

#[test]
fn test_compactions_finish_on_a_single_blocking_thread() {
    finishes_with(1, 1);
}

#[test]
fn test_several_databases_share_a_small_blocking_pool() {
    finishes_with(2, 4);
}
