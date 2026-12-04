//! The network work behind one measured response, and the capacity refusal it
//! met, if any (REQ-60).
//!
//! Wire bytes say nothing about what a response cost: a stream that matches
//! almost nothing can send hundreds of chunk queries to workers and return a
//! few hundred bytes. So each record also carries the worker queries, chunks and
//! throttling the stream controller already counts for its "Stream finished"
//! line, and the reason the portal refused it.
//!
//! The counts reach the tap through a task-local rather than through the
//! handlers. Everything that counts them — admission, the stream controller —
//! runs inside either the handler future or a poll of the response body, and
//! the tap is what drives both, so it scopes each one to the response's
//! [`Work`]. Nothing between the tap and the counters has to carry it, and a
//! counter hit outside a measured request finds no scope and does nothing.
//!
//! Counted, not billed: nothing here is read by an allowance or by pacing.

use std::{
    future::Future,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, OnceLock,
    },
    time::Duration,
};

tokio::task_local! {
    static WORK: Arc<Work>;
}

/// Running totals for one response. Atomics only because a body has to be
/// `Send`: every write and the tap's reads happen on the task that serves it.
#[derive(Debug, Default)]
pub(crate) struct Work {
    queries_sent: AtomicU64,
    chunks_downloaded: AtomicU64,
    throttled_nanos: AtomicU64,
    /// The first refusal wins. A response is refused at most once in practice;
    /// a second would be a stream that kept going after it.
    refusal: OnceLock<&'static str>,
}

/// What [`Work`] had counted at one instant.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Totals {
    pub queries_sent: u64,
    pub chunks_downloaded: u64,
    pub throttled: Duration,
}

impl Work {
    pub(super) fn totals(&self) -> Totals {
        Totals {
            queries_sent: self.queries_sent.load(Ordering::Relaxed),
            chunks_downloaded: self.chunks_downloaded.load(Ordering::Relaxed),
            throttled: Duration::from_nanos(self.throttled_nanos.load(Ordering::Relaxed)),
        }
    }

    pub(super) fn refusal(&self) -> Option<&'static str> {
        self.refusal.get().copied()
    }

    /// Runs the handler with this response's counters in scope.
    pub(super) async fn scope<F: Future>(self: Arc<Self>, future: F) -> F::Output {
        WORK.scope(self, future).await
    }

    /// Runs one poll of the response body with this response's counters in
    /// scope.
    pub(super) fn sync_scope<R>(self: &Arc<Self>, poll: impl FnOnce() -> R) -> R {
        WORK.sync_scope(self.clone(), poll)
    }
}

fn with(update: impl FnOnce(&Work)) {
    // Outside a measured request there is nothing to attribute the work to.
    let _ = WORK.try_with(|work| update(work));
}

/// One chunk query sent to a worker: a first attempt, a retry or a hedge.
pub(crate) fn query_sent() {
    with(|work| {
        work.queries_sent.fetch_add(1, Ordering::Relaxed);
    });
}

/// One chunk's result handed to the response.
pub(crate) fn chunk_downloaded() {
    with(|work| {
        work.chunks_downloaded.fetch_add(1, Ordering::Relaxed);
    });
}

/// Time the stream paused because every worker for a chunk asked it to back off.
pub(crate) fn throttled(duration: Duration) {
    let nanos = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
    with(|work| {
        work.throttled_nanos.fetch_add(nanos, Ordering::Relaxed);
    });
}

/// The portal turned the stream away for capacity, under the reason the
/// `streams_refused` metric counts it with.
pub(crate) fn refused(reason: &'static str) {
    with(|work| {
        let _ = work.refusal.set(reason);
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn counts_land_on_the_response_in_scope_and_nowhere_else() {
        let work = Arc::new(Work::default());
        let other = Arc::new(Work::default());

        work.clone()
            .scope(async {
                query_sent();
                query_sent();
                chunk_downloaded();
                throttled(Duration::from_millis(250));
            })
            .await;
        other.sync_scope(query_sent);
        // Outside any scope: dropped, not attributed to whatever ran last.
        query_sent();
        refused("task_limit");

        assert_eq!(
            work.totals(),
            Totals {
                queries_sent: 2,
                chunks_downloaded: 1,
                throttled: Duration::from_millis(250),
            }
        );
        assert_eq!(other.totals().queries_sent, 1);
        assert_eq!(work.refusal(), None);
    }

    #[tokio::test]
    async fn the_first_refusal_is_the_one_recorded() {
        let work = Arc::new(Work::default());
        work.sync_scope(|| {
            refused("bandwidth");
            refused("workers_rate_limited");
        });

        assert_eq!(work.refusal(), Some("bandwidth"));
    }
}
