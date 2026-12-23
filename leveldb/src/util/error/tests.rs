use super::{Error, ErrorKind};
use std::error::Error as _;
use std::io;

#[test]
fn from_io_error_maps_kind() {
    for (io_kind, kind) in [
        (io::ErrorKind::NotFound, ErrorKind::NotFound),
        (io::ErrorKind::AlreadyExists, ErrorKind::AlreadyExists),
        (io::ErrorKind::InvalidData, ErrorKind::Corruption),
        (io::ErrorKind::InvalidInput, ErrorKind::InvalidArgument),
        (io::ErrorKind::PermissionDenied, ErrorKind::PermissionDenied),
        (io::ErrorKind::TimedOut, ErrorKind::Io),
    ] {
        let e = Error::from(io::Error::new(io_kind, "m"));
        assert_eq!(e, Error::new(kind, "m"), "{io_kind:?}");
    }
}

#[test]
fn io_errors_are_described_once_and_stay_reachable() {
    let e = Error::from(io::Error::from_raw_os_error(2)).annotate("LOCK");
    assert!(e.source().is_none());
    assert_eq!(e.io_error().and_then(io::Error::raw_os_error), Some(2));

    let wrapped = Error::with_source(ErrorKind::Io, "x", io::Error::other("cause"));
    assert_eq!(wrapped.source().unwrap().to_string(), "cause");
    assert!(wrapped.io_error().is_some());
}

#[test]
fn converting_to_an_io_error_and_back_keeps_the_kind_and_message() {
    for (error, io_kind) in [
        (
            Error::new(ErrorKind::Locked, "m"),
            io::ErrorKind::ResourceBusy,
        ),
        (
            Error::from(io::Error::new(io::ErrorKind::TimedOut, "m")).annotate("a"),
            io::ErrorKind::TimedOut,
        ),
    ] {
        let converted = io::Error::from(error.clone());
        assert_eq!(converted.kind(), io_kind);
        assert_eq!(converted.to_string(), error.to_string());
        assert_eq!(Error::from(converted), error);
    }
}

#[test]
fn clone_keeps_the_source() {
    let e = Error::with_source(ErrorKind::Io, "x", io::Error::other("cause"));
    assert!(e.clone().source().is_some());
}

#[test]
fn error_to_string() {
    let e = Error::new(ErrorKind::Corruption, "Invalid data!");
    assert_eq!("Corruption: Invalid data!", e.to_string());
    assert_eq!("Invalid data!", e.message());
    assert_eq!(ErrorKind::Corruption, e.kind());
    assert_eq!("NotFound", Error::new(ErrorKind::NotFound, "").to_string());
}

#[test]
fn annotate_prepends_to_message() {
    let e = Error::new(ErrorKind::Corruption, "bad block").annotate("table 5");
    assert_eq!(ErrorKind::Corruption, e.kind());
    assert_eq!("table 5: bad block", e.message());
    assert_eq!("Corruption: table 5: bad block", e.to_string());
    assert_eq!(
        "Corruption: table 5",
        Error::new(ErrorKind::Corruption, "")
            .annotate("table 5")
            .to_string()
    );
}
