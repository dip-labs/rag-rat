//! Two small primitives the daemon's lifecycle rests on: an edge-triggered cancellation flag and a
//! live-task tracker. Both are deliberately local rather than pulled from `tokio-util` — the
//! daemon needs exactly these two behaviours, and shutdown correctness ("zero leaked tasks") is
//! easier to pin when the counter is ours.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use tokio::sync::Notify;

/// A one-shot, broadcast cancellation flag. Fires once and stays fired, so a late waiter returns
/// immediately instead of hanging.
#[derive(Debug, Default)]
pub struct Cancel {
    fired: AtomicBool,
    notify: Notify,
}

impl Cancel {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn cancel(&self) {
        // `swap` so only the FIRST caller notifies; repeated cancels are free and idempotent.
        if !self.fired.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.fired.load(Ordering::SeqCst)
    }

    /// Resolve once cancelled. The `notified()` future is ENABLED before the flag is re-checked, so
    /// a `cancel()` landing between the check and the await is not lost.
    pub async fn cancelled(&self) {
        if self.is_cancelled() {
            return;
        }
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_cancelled() {
                return;
            }
            notified.await;
            if self.is_cancelled() {
                return;
            }
        }
    }
}

/// Counts live work. Every spawned task — async or blocking — takes a [`TaskGuard`] that is MOVED
/// INTO the task body, so the count only drops when the work has actually finished. Shutdown waits
/// for the count to reach zero, which is what makes "zero leaked tasks" a checkable property
/// rather than a hope: a blocking SQLite call that outlives its dropped `JoinHandle` still holds
/// its guard.
#[derive(Debug, Default)]
pub struct TaskTracker {
    live: AtomicUsize,
    peak: AtomicUsize,
    notify: Notify,
}

impl TaskTracker {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn enter(self: &Arc<Self>) -> TaskGuard {
        let live = self.live.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(live, Ordering::SeqCst);
        TaskGuard(Arc::clone(self))
    }

    pub fn live(&self) -> usize {
        self.live.load(Ordering::SeqCst)
    }

    pub fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }

    pub async fn wait_idle(&self) {
        loop {
            if self.live() == 0 {
                return;
            }
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.live() == 0 {
                return;
            }
            notified.await;
        }
    }
}

/// Held for the lifetime of one tracked task.
#[derive(Debug)]
pub struct TaskGuard(Arc<TaskTracker>);

impl Drop for TaskGuard {
    fn drop(&mut self) {
        if self.0.live.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.0.notify.notify_waiters();
        }
    }
}
