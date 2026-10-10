use tokio::main;

use rusty_leveldb::{AsyncDB, Options};

#[main(flavor = "current_thread")]
async fn main() {
    // A demo database: keep it out of the working directory.
    let path = std::env::temp_dir().join("rusty-leveldb-asyncdb-tokio");
    let adb = AsyncDB::open(path, Options::default())
        .await
        .expect("open()");

    adb.put("Hello".as_bytes().to_owned(), "World".as_bytes().to_owned())
        .await
        .expect("put()");

    let r = adb.get("Hello".as_bytes().to_owned()).await;
    assert_eq!(r, Ok(Some("World".as_bytes().to_owned())));

    let snapshot = adb.get_snapshot().await.expect("get_snapshot()");

    adb.delete("Hello".as_bytes().to_owned())
        .await
        .expect("delete()");

    // A snapshot allows us to travel back in time before the deletion.
    let r2 = adb.get_at(&snapshot, "Hello".as_bytes().to_owned()).await;
    assert_eq!(r2, Ok(Some("World".as_bytes().to_owned())));

    // Snapshots are RAII handles: dropping the last clone releases the snapshot.
    drop(snapshot);

    // Without the snapshot, the deletion is visible.
    let r3 = adb.get("Hello".as_bytes().to_owned()).await;
    assert_eq!(r3, Ok(None));

    adb.flush().await.expect("flush()");
    adb.close().await.expect("close()");
}
