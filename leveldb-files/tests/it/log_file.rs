use leveldb_files::{Files, StdFiles, log_file};

#[test]
fn log_file_creates_the_directory() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().join("new").join("db");
    log_file(&dir).unwrap();
    assert!(dir.join("LOG").exists());
}

#[test]
fn log_file_keeps_the_log_of_an_open_database() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path();
    std::fs::write(dir.join("LOG"), "earlier\n").unwrap();
    std::fs::write(dir.join("LOG.old"), "oldest\n").unwrap();
    let read = |name| std::fs::read_to_string(dir.join(name)).unwrap();

    let lock = StdFiles::new(dir).lock().unwrap();
    log_file(dir).unwrap();
    assert_eq!(
        (read("LOG"), read("LOG.old")),
        ("earlier\n".into(), "oldest\n".into())
    );

    drop(lock);
    log_file(dir).unwrap();
    assert_eq!(
        (read("LOG"), read("LOG.old")),
        (String::new(), "earlier\n".into())
    );
    StdFiles::new(dir).lock().unwrap();
}
