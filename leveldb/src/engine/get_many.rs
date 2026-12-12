use super::Request;
use crate::ReadOptions;
use crate::engine::Snapshot;

impl Request {
    /// Builds a [`Request::get`] for every key, hands each to `send` in key order so the engine
    /// walks the tables once, and returns what `send` produced in the order of `keys`.
    pub fn get_many<T>(
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
        snapshot: Option<Snapshot>,
        options: ReadOptions,
        mut send: impl FnMut(Request) -> T,
    ) -> Vec<T> {
        let mut keys = keys.into_iter().enumerate().collect::<Vec<_>>();
        keys.sort_unstable_by(|(_, a), (_, b)| a.as_ref().cmp(b.as_ref()));
        let mut results = keys
            .into_iter()
            .map(|(at, key)| (at, send(Request::get(key, snapshot, options))))
            .collect::<Vec<_>>();
        results.sort_unstable_by_key(|&(at, _)| at);
        results.into_iter().map(|(_, value)| value).collect()
    }
}

#[cfg(test)]
mod tests;
