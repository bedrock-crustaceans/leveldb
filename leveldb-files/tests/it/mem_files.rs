use leveldb::ErrorKind;
use leveldb::engine::FileId;
use leveldb_files::MemFiles;

fn database_dir(dir: &std::path::Path) {
    for (name, contents) in [
        ("CURRENT", &b"MANIFEST-000002\n"[..]),
        ("LOCK", b""),
        ("MANIFEST-000002", b"m"),
        ("000005.ldb", b"t"),
        ("notes.txt", b"foreign"),
    ] {
        std::fs::write(dir.join(name), contents).unwrap();
    }
}

#[test]
fn from_named_skips_lock_logs_and_foreign_names() {
    let files = MemFiles::from_named([
        ("CURRENT", b"MANIFEST-000002\n".to_vec()),
        ("LOCK", Vec::new()),
        ("LOG", b"info".to_vec()),
        ("LOG.old", b"info".to_vec()),
        ("notes.txt", b"foreign".to_vec()),
        ("MANIFEST-000002", b"m".to_vec()),
        ("000005.ldb", b"t".to_vec()),
    ])
    .unwrap();
    let mut names: Vec<String> = files.files().keys().map(|file| file.file_name()).collect();
    names.sort();
    assert_eq!(names, ["000005.ldb", "CURRENT", "MANIFEST-000002"]);
    assert!(files.read_file(FileId::Current).is_some());
}

#[test]
fn from_named_rejects_two_names_for_one_file() {
    let error =
        MemFiles::from_named([("000005.ldb", vec![1]), ("000005.sst", vec![2])]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
}

#[test]
fn load_skips_the_lock_and_foreign_files() {
    let dir = tempfile::tempdir().unwrap();
    database_dir(dir.path());
    let files = MemFiles::load(dir.path()).unwrap();
    let mut names: Vec<String> = files.files().keys().map(|file| file.file_name()).collect();
    names.sort();
    assert_eq!(names, ["000005.ldb", "CURRENT", "MANIFEST-000002"]);
}

#[test]
fn load_without_a_database_is_not_found() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("notes.txt"), b"foreign").unwrap();
    for path in [dir.path().to_path_buf(), dir.path().join("missing")] {
        let error = MemFiles::load(path).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound);
    }
}

#[test]
fn save_then_load_round_trips() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let nested = target.path().join("nested");
    database_dir(source.path());
    let files = MemFiles::load(source.path()).unwrap();
    files.save(&nested).unwrap();
    assert_eq!(MemFiles::load(&nested).unwrap().files(), files.files());
    let leftovers = std::fs::read_dir(&nested)
        .unwrap()
        .filter(|entry| {
            let name = entry.as_ref().unwrap().file_name();
            name.to_string_lossy().ends_with(".saving")
        })
        .count();
    assert_eq!(leftovers, 0);
}

#[test]
fn save_refuses_a_directory_that_holds_a_database() {
    let dir = tempfile::tempdir().unwrap();
    database_dir(dir.path());
    let error = MemFiles::new().save(dir.path()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
}

#[test]
fn a_failed_save_can_be_tried_again() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    database_dir(source.path());
    let files = MemFiles::load(source.path()).unwrap();
    let in_the_way = target.path().join("CURRENT.saving");
    std::fs::create_dir(&in_the_way).unwrap();
    files.save(target.path()).unwrap_err();
    std::fs::remove_dir(&in_the_way).unwrap();
    files.save(target.path()).unwrap();
    assert_eq!(
        MemFiles::load(target.path()).unwrap().files(),
        files.files()
    );
}
