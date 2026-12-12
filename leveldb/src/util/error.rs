use std::error;
use std::fmt::{self, Display, Formatter};
use std::io;
use std::result;
use std::sync::Arc;

/// The kind of a database [`Error`]. It displays as its variant name, such as `NotFound`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorKind {
    /// The item to create already exists.
    AlreadyExists,
    /// Stored data is malformed, such as a checksum mismatch.
    Corruption,
    /// A file operation failed for a reason with no more specific kind.
    Io,
    /// An argument is not valid for the operation.
    InvalidArgument,
    /// Another process holds the database lock.
    Locked,
    /// The file or database does not exist.
    NotFound,
    /// The operation is not available, such as an unregistered compressor id.
    NotSupported,
    /// The operating system denied access.
    PermissionDenied,
    /// The database is closed or closing and accepts no requests.
    Closed,
    /// A write was refused because too many writes are queued. See
    /// [`Options::max_queued_write_bytes`](crate::Options::max_queued_write_bytes). Retry later.
    Busy,
    /// The operation was cancelled with [`Request::Cancel`](crate::engine::Request::Cancel).
    Cancelled,
    /// A failure outside the data itself, such as a job that panicked.
    Internal,
}

impl Display for ErrorKind {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

/// The error type of this crate: an [`ErrorKind`], a message and an optional cause.
///
/// `Display` renders `"{kind}: {message}"`, or just the kind if the message is empty. Equality
/// compares the kind and message, not the source.
#[derive(Clone, Debug)]
pub struct Error {
    kind: ErrorKind,
    message: String,
    source: Option<Arc<dyn error::Error + Send + Sync>>,
}

impl PartialEq for Error {
    fn eq(&self, other: &Error) -> bool {
        self.kind == other.kind && self.message == other.message
    }
}

impl Eq for Error {}

impl Display for Error {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        if self.message.is_empty() {
            write!(f, "{}", self.kind)
        } else {
            write!(f, "{}: {}", self.kind, self.message)
        }
    }
}

impl error::Error for Error {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        self.source.as_deref().map(|e| e as _)
    }
}

impl Error {
    /// Creates an error with the given kind and message.
    #[must_use]
    pub fn new(kind: ErrorKind, msg: impl Into<String>) -> Error {
        Error {
            kind,
            message: msg.into(),
            source: None,
        }
    }

    /// Returns an error with the given kind and message, caused by `source`.
    #[must_use]
    pub fn with_source<E>(kind: ErrorKind, msg: impl Into<String>, source: E) -> Error
    where
        E: error::Error + Send + Sync + 'static,
    {
        Error {
            kind,
            message: msg.into(),
            source: Some(Arc::new(source)),
        }
    }

    /// Creates a [`ErrorKind::Corruption`] error.
    #[must_use]
    pub fn corruption(msg: impl Into<String>) -> Error {
        Error::new(ErrorKind::Corruption, msg)
    }

    /// Creates an [`ErrorKind::InvalidArgument`] error.
    #[must_use]
    pub fn invalid_argument(msg: impl Into<String>) -> Error {
        Error::new(ErrorKind::InvalidArgument, msg)
    }

    /// The kind of the error.
    #[must_use]
    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// The message, without the kind.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Prepends `msg` to the message. The kind and source are kept.
    #[must_use]
    pub fn annotate<S: AsRef<str>>(self, msg: S) -> Error {
        let message = if self.message.is_empty() {
            msg.as_ref().to_owned()
        } else {
            format!("{}: {}", msg.as_ref(), self.message)
        };
        Error { message, ..self }
    }
}

/// The result type of this crate. The error type defaults to [`Error`] but can be overridden, so
/// a glob import of this crate keeps two-parameter `Result` working:
///
/// ```
/// use leveldb::*;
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
pub type Result<T, E = Error> = result::Result<T, E>;

/// Returns `Err` with a new [`Error`] of the given kind and message.
pub fn err<T>(kind: ErrorKind, msg: impl Into<String>) -> Result<T> {
    Err(Error::new(kind, msg))
}

/// The error for an answer that does not match the request that is outstanding.
pub(crate) fn mismatch() -> Error {
    Error::new(
        ErrorKind::InvalidArgument,
        "the supplied value does not answer the outstanding request",
    )
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Error {
        let kind = match e.kind() {
            io::ErrorKind::NotFound => ErrorKind::NotFound,
            io::ErrorKind::AlreadyExists => ErrorKind::AlreadyExists,
            io::ErrorKind::InvalidData => ErrorKind::Corruption,
            io::ErrorKind::InvalidInput => ErrorKind::InvalidArgument,
            io::ErrorKind::PermissionDenied => ErrorKind::PermissionDenied,
            _ => ErrorKind::Io,
        };

        Error {
            kind,
            message: e.to_string(),
            source: Some(Arc::new(e)),
        }
    }
}

#[cfg(test)]
mod tests;
