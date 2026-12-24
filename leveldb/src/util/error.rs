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
    /// The database was created with a comparator of another name than the one in the options.
    ComparatorMismatch,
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
    /// Other requests are only refused if too many wait for the database to open.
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
///
/// An error made from an [`io::Error`] has its text as the message, so `source` skips it and
/// returns what caused it. [`io_error`](Error::io_error) returns the `io::Error` itself.
#[derive(Clone, Debug)]
pub struct Error {
    kind: ErrorKind,
    message: String,
    cause: Option<Cause>,
}

#[derive(Clone, Debug)]
enum Cause {
    Described(Arc<io::Error>),
    Source(Arc<dyn error::Error + Send + Sync>),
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
        match self.cause.as_ref()? {
            Cause::Described(e) => e.source(),
            Cause::Source(e) => Some(e.as_ref()),
        }
    }
}

impl Error {
    /// Creates an error with the given kind and message.
    #[must_use]
    pub fn new(kind: ErrorKind, msg: impl Into<String>) -> Error {
        Error {
            kind,
            message: msg.into(),
            cause: None,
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
            cause: Some(Cause::Source(Arc::new(source))),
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

    /// The I/O error that directly caused this one, for example to read its
    /// [`raw_os_error`](io::Error::raw_os_error).
    #[must_use]
    pub fn io_error(&self) -> Option<&io::Error> {
        match self.cause.as_ref()? {
            Cause::Described(e) => Some(e),
            Cause::Source(e) => e.downcast_ref(),
        }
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

/// An `io::Error` that wraps an [`Error`] is unwrapped.
impl From<io::Error> for Error {
    fn from(e: io::Error) -> Error {
        let e = match e.downcast::<Error>() {
            Ok(wrapped) => return wrapped,
            Err(e) => e,
        };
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
            cause: Some(Cause::Described(Arc::new(e))),
        }
    }
}

/// The result wraps the [`Error`] and has the closest kind.
impl From<Error> for io::Error {
    fn from(e: Error) -> io::Error {
        let kind = match e.kind {
            ErrorKind::NotFound => io::ErrorKind::NotFound,
            ErrorKind::AlreadyExists => io::ErrorKind::AlreadyExists,
            ErrorKind::Corruption => io::ErrorKind::InvalidData,
            ErrorKind::InvalidArgument | ErrorKind::ComparatorMismatch => {
                io::ErrorKind::InvalidInput
            }
            ErrorKind::PermissionDenied => io::ErrorKind::PermissionDenied,
            ErrorKind::NotSupported => io::ErrorKind::Unsupported,
            ErrorKind::Locked | ErrorKind::Busy => io::ErrorKind::ResourceBusy,
            ErrorKind::Io => e.io_error().map_or(io::ErrorKind::Other, io::Error::kind),
            ErrorKind::Closed | ErrorKind::Cancelled | ErrorKind::Internal => io::ErrorKind::Other,
        };
        io::Error::new(kind, e)
    }
}

#[cfg(test)]
mod tests;
