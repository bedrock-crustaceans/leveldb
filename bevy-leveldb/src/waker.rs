use arc_swap::ArcSwapOption;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::task::Waker;

#[derive(Clone, Default)]
pub(crate) struct SharedWaker(Arc<ArcSwapOption<Waker>>);

impl SharedWaker {
    pub(crate) fn set(&self, waker: Waker) {
        self.0.store(Some(Arc::new(waker)));
    }

    pub(crate) fn is_set(&self) -> bool {
        self.0.load().is_some()
    }

    pub(crate) fn wake(&self) {
        if let Some(waker) = &*self.0.load()
            && catch_unwind(AssertUnwindSafe(|| waker.wake_by_ref())).is_err()
        {
            tracing::error!("The waker given to set_waker panicked");
        }
    }
}
