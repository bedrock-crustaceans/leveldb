use crate::cursor::{Entry, IterReply, Page};
use crate::engine::{IterId, Response, Snapshot};
use crate::util::error::{Error, ErrorKind, Result};

fn unexpected<T>(what: &str) -> Result<T> {
    Err(Error::new(
        ErrorKind::Internal,
        format!("unexpected response to {what}"),
    ))
}

/// A value a host hands back to the caller of a request, taken from the engine's [`Response`].
pub trait FromResponse: Sized {
    /// Takes the value from the answer to one request.
    ///
    /// # Errors
    ///
    /// Fails with `Internal` if `response` does not answer a request resolving to `Self`.
    fn from_response(response: Response) -> Result<Self>;

    /// Takes the value from the answers to a request that was split into several, in order.
    ///
    /// # Errors
    ///
    /// Fails with the first error among `responses`, or with `Internal` if `Self` is not the
    /// result of a split request or an answer does not fit it.
    fn from_responses(responses: Vec<Result<Response>>) -> Result<Self> {
        let _ = responses;
        unexpected("a request")
    }
}

macro_rules! from_response {
    ($ty:ty, $name:literal, $pattern:pat => $value:expr) => {
        impl FromResponse for $ty {
            fn from_response(response: Response) -> Result<Self> {
                match response {
                    $pattern => Ok($value),
                    _ => unexpected($name),
                }
            }
        }
    };
}

from_response!(Option<Vec<u8>>, "a get", Response::Value(value) => value);
from_response!(IterId, "an iterator", Response::Iterator(id) => id);
from_response!(Snapshot, "a snapshot", Response::Snapshot(snapshot) => snapshot);
from_response!(Vec<u64>, "a size query", Response::Sizes(sizes) => sizes);
from_response!(Option<String>, "a property", Response::Property(value) => value);
from_response!(Page, "an iterator page", Response::Entries(page) => page);

impl FromResponse for Option<Entry> {
    fn from_response(response: Response) -> Result<Self> {
        match response {
            Response::Entry(entry) => Ok(entry),
            Response::Entries(page) => Ok(page.into_entries().next()),
            _ => unexpected("an iterator step"),
        }
    }
}

impl FromResponse for Response {
    fn from_response(response: Response) -> Result<Self> {
        Ok(response)
    }
}

impl FromResponse for IterReply {
    fn from_response(response: Response) -> Result<Self> {
        match response {
            Response::Entry(entry) => Ok(IterReply::Entry(entry)),
            Response::Entries(page) => Ok(IterReply::Page(page)),
            _ => unexpected("an iterator step"),
        }
    }
}

impl FromResponse for () {
    fn from_response(response: Response) -> Result<Self> {
        match response {
            Response::Written
            | Response::Closed
            | Response::Released
            | Response::Cancelled
            | Response::Flushed
            | Response::Compacted
            | Response::Idle => Ok(()),
            _ => unexpected("a request without a value"),
        }
    }

    fn from_responses(responses: Vec<Result<Response>>) -> Result<Self> {
        responses
            .into_iter()
            .try_for_each(|r| r.and_then(<() as FromResponse>::from_response))
    }
}

impl FromResponse for Vec<Option<Vec<u8>>> {
    fn from_response(_: Response) -> Result<Self> {
        unexpected("a multi-get")
    }

    fn from_responses(responses: Vec<Result<Response>>) -> Result<Self> {
        responses
            .into_iter()
            .map(|response| match response? {
                Response::Value(value) => Ok(value),
                _ => unexpected("a get"),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests;
