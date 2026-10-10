use std::convert::From;
use std::error::Error;
use std::fmt::{self, Display, Formatter};
use std::io;
use std::result;

/// `StatusCode` describes various failure modes of database operations.
///
/// It displays as its variant name, e.g. `NotFound`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum StatusCode {
    AlreadyExists,
    Corruption,
    CompressionError,
    IOError,
    InvalidArgument,
    InvalidData,
    LockError,
    NotFound,
    NotSupported,
    PermissionDenied,
    AsyncError,
    Unknown,
}

impl Display for StatusCode {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

/// Status is the error type of this crate: a [`StatusCode`] plus a human-readable message.
///
/// The message does not repeat the code; `Display` renders `"{code}: {message}"`, or just the
/// code if the message is empty. A `Status` built with [`Status::new`] and one built as a struct
/// literal from the same parts are equal and render identically.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {
    pub code: StatusCode,
    /// The message, without the code.
    pub err: String,
}

impl Display for Status {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        if self.err.is_empty() {
            write!(f, "{}", self.code)
        } else {
            write!(f, "{}: {}", self.code, self.err)
        }
    }
}

impl Error for Status {}

impl Status {
    #[must_use]
    pub fn new(code: StatusCode, msg: &str) -> Status {
        Status {
            code,
            err: msg.to_owned(),
        }
    }

    #[must_use]
    pub fn code(&self) -> StatusCode {
        self.code
    }

    /// The message, without the code.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.err
    }

    /// Prepends `msg` to the message, keeping the code.
    #[must_use]
    pub fn annotate<S: AsRef<str>>(self, msg: S) -> Status {
        let err = if self.err.is_empty() {
            msg.as_ref().to_owned()
        } else {
            format!("{}: {}", msg.as_ref(), self.err)
        };
        Status {
            code: self.code,
            err,
        }
    }
}

/// LevelDB's result type.
///
/// The error type defaults to [`Status`] but can be overridden, so a glob import of this crate
/// does not break uses of the prelude's two-parameter `Result`:
///
/// ```
/// use rusty_leveldb::*;
///
/// fn parse(s: &str) -> Result<u32, std::num::ParseIntError> {
///     s.parse()
/// }
/// fn open() -> Result<()> {
///     Ok(())
/// }
/// # parse("1").unwrap();
/// # open().unwrap();
/// ```
pub type Result<T, E = Status> = result::Result<T, E>;

/// err returns a new Status wrapped in a Result.
pub fn err<T>(code: StatusCode, msg: &str) -> Result<T> {
    Err(Status::new(code, msg))
}

/// Converts an `io::Error` by its [`io::ErrorKind`], keeping its text as the message:
///
/// | `io::ErrorKind`    | `StatusCode`       |
/// |--------------------|--------------------|
/// | `NotFound`         | `NotFound`         |
/// | `AlreadyExists`    | `AlreadyExists`    |
/// | `InvalidData`      | `Corruption`       |
/// | `InvalidInput`     | `InvalidArgument`  |
/// | `PermissionDenied` | `PermissionDenied` |
/// | anything else      | `IOError`          |
impl From<io::Error> for Status {
    fn from(e: io::Error) -> Status {
        let c = match e.kind() {
            io::ErrorKind::NotFound => StatusCode::NotFound,
            io::ErrorKind::AlreadyExists => StatusCode::AlreadyExists,
            io::ErrorKind::InvalidData => StatusCode::Corruption,
            io::ErrorKind::InvalidInput => StatusCode::InvalidArgument,
            io::ErrorKind::PermissionDenied => StatusCode::PermissionDenied,
            _ => StatusCode::IOError,
        };

        Status::new(c, &e.to_string())
    }
}

impl From<snap::Error> for Status {
    fn from(e: snap::Error) -> Status {
        Status::new(StatusCode::CompressionError, &e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::{Status, StatusCode};
    use std::io;

    #[test]
    fn test_from_io_error_maps_kind_to_code() {
        for (kind, code) in [
            (io::ErrorKind::NotFound, StatusCode::NotFound),
            (io::ErrorKind::AlreadyExists, StatusCode::AlreadyExists),
            (io::ErrorKind::InvalidData, StatusCode::Corruption),
            (io::ErrorKind::InvalidInput, StatusCode::InvalidArgument),
            (
                io::ErrorKind::PermissionDenied,
                StatusCode::PermissionDenied,
            ),
            (io::ErrorKind::TimedOut, StatusCode::IOError),
        ] {
            let s = Status::from(io::Error::new(kind, "m"));
            assert_eq!(s, Status::new(code, "m"), "{kind:?}");
        }
    }

    #[test]
    fn test_status_to_string() {
        let s = Status::new(StatusCode::InvalidData, "Invalid data!");
        assert_eq!("InvalidData: Invalid data!", s.to_string());
        assert_eq!("Invalid data!", s.message());
        assert_eq!(StatusCode::InvalidData, s.code());
        assert_eq!(
            "NotFound",
            Status::new(StatusCode::NotFound, "").to_string()
        );
    }

    #[test]
    fn test_literal_and_new_statuses_agree() {
        let literal = Status {
            code: StatusCode::NotFound,
            err: "x".into(),
        };
        assert_eq!(Status::new(StatusCode::NotFound, "x"), literal);
        assert_eq!("NotFound: x", literal.to_string());
    }

    #[test]
    fn test_annotate_prepends_to_message() {
        let s = Status::new(StatusCode::Corruption, "bad block").annotate("table 5");
        assert_eq!(StatusCode::Corruption, s.code);
        assert_eq!("table 5: bad block", s.message());
        assert_eq!("Corruption: table 5: bad block", s.to_string());
        assert_eq!(
            "Corruption: table 5",
            Status::new(StatusCode::Corruption, "")
                .annotate("table 5")
                .to_string()
        );
    }
}
