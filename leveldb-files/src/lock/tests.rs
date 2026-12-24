use super::*;

fn scratch_dir(name: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    std::env::temp_dir().join(format!(
        "leveldb-lock-{name}-{}-{nanos}",
        std::process::id()
    ))
}

#[test]
fn a_second_lock_in_the_same_process_is_refused_until_the_first_drops() {
    let dir = scratch_dir("twice");
    let first = lock_dir(&dir).unwrap();
    let refused = lock_dir(&dir).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Locked);
    drop(first);
    drop(lock_dir(&dir).unwrap());
    let _ = fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn a_symlinked_path_to_a_locked_directory_is_refused_too() {
    let dir = scratch_dir("real");
    let link = scratch_dir("link");
    let first = lock_dir(&dir).unwrap();
    std::os::unix::fs::symlink(&dir, &link).unwrap();
    let refused = lock_dir(&link).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Locked);
    drop(first);
    let _ = fs::remove_file(&link);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_path_that_is_a_file_is_an_invalid_argument() {
    let path = scratch_dir("file");
    fs::write(&path, b"").unwrap();
    let refused = lock_dir(&path).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::InvalidArgument);
    assert!(refused.message().contains(&path.display().to_string()));
    let _ = fs::remove_file(&path);
}

#[cfg(windows)]
#[test]
fn a_lock_file_held_open_as_cpp_leveldb_does_counts_as_locked() {
    use std::os::windows::fs::OpenOptionsExt;

    const FILE_SHARE_READ: u32 = 1;
    let dir = scratch_dir("cpp");
    drop(lock_dir(&dir).unwrap());
    let held = OpenOptions::new()
        .read(true)
        .write(true)
        .share_mode(FILE_SHARE_READ)
        .open(dir.join("LOCK"))
        .unwrap();
    assert_eq!(lock_dir(&dir).unwrap_err().kind(), ErrorKind::Locked);
    drop(held);
    drop(lock_dir(&dir).unwrap());
    let _ = fs::remove_dir_all(&dir);
}

#[cfg(target_os = "linux")]
#[test]
fn a_dropped_lock_is_free_while_other_threads_start_programs() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = scratch_dir("spawn");
    let done = AtomicBool::new(false);
    let refused = std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    let _ = std::process::Command::new("true").status();
                }
            });
        }
        let refused = (0..2000).filter(|_| lock_dir(&dir).is_err()).count();
        done.store(true, Ordering::Relaxed);
        refused
    });
    assert_eq!(refused, 0);
    let _ = fs::remove_dir_all(&dir);
}
