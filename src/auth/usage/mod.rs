//! Shadow usage measurement: what was served, to whose key, in encoded bytes
//! (REQ-60, DC-9, ADR-016).
//!
//! Measurement, not metering. Nothing here can refuse, delay, shape or alter a
//! response — the only thing it does to the serving path is count bytes that
//! are already going out, and hand the count to a queue that drops rather than
//! waits (INV-32). A metering path that can reject or stall a request is
//! enforcement with the switch off, and this is deliberately not that.
//!
//! Three pieces, in the order a byte meets them:
//!
//! - [`tap`] wraps the response body on gated routes and counts encoded bytes
//!   as frames are yielded, cutting a delta record every `P-USAGE-INTERIM` and
//!   a residual at the end — including the end nobody asked for, a client that
//!   went away.
//! - [`UsageSink`] is the hand-off: one `try_send` into a bounded queue, with a
//!   full queue counted and dropped. It is the whole of what the serving path
//!   pays beyond the counting itself.
//! - [`reporter`] owns everything slow — batching, signing, POSTing, retrying,
//!   the shutdown flush — on its own task, where a failure has nowhere to
//!   propagate to. It outlives the HTTP drain by design and is stopped by
//!   [`Reporting::finish`] once serving has actually ended.
//!
//! Inert unless `auth.usage:` is present: with no block there is no sink, so
//! the gate deposits no attribution and no body is ever wrapped.

use std::sync::Arc;

use tokio::{sync::mpsc, task::JoinHandle, time::Instant};
use tokio_util::sync::CancellationToken;

use super::{cache::CachedGrant, config::ResolvedAuth, signing::RequestSigner};
use crate::metrics::{UsageDrop, UsageSignals};

mod config;
mod event;
mod reporter;
mod tap;
pub(crate) mod work;

pub use config::UsageConfig;
pub(crate) use tap::tap_middleware;

use event::UsageEvent;

/// Who a request was served to, carried in response extensions from the gate
/// to the outer egress tap (REQ-60).
///
/// Keeps only bounded attribution strings. Keeping the entire cached grant
/// would pin its dataset scopes after eviction or refresh for the lifetime of
/// a stream, bypassing the cache's memory bound.
#[derive(Debug, Clone)]
pub(crate) struct Attribution {
    key_id: String,
    organization_id: Option<String>,
    /// The canonical name, resolved by the gate, where the route names a
    /// dataset at all.
    dataset: Option<String>,
    /// The route's declared label. Shared rather than copied: it is fixed at
    /// mount time and identical for every request to that route.
    endpoint: Arc<str>,
}

impl Attribution {
    pub(super) fn new(
        grant: Arc<CachedGrant>,
        dataset: Option<String>,
        endpoint: Arc<str>,
    ) -> Self {
        Self {
            key_id: grant.key_id.clone(),
            organization_id: grant.organization_id.as_deref().map(event::capped),
            dataset: dataset.as_deref().map(event::capped),
            endpoint,
        }
    }

    pub(super) fn key_id(&self) -> &str {
        &self.key_id
    }

    pub(super) fn organization_id(&self) -> Option<&str> {
        self.organization_id.as_deref()
    }

    pub(super) fn dataset(&self) -> Option<&str> {
        self.dataset.as_deref()
    }

    pub(super) fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

/// An event with the instant it was handed over, which is what the reporter's
/// age bound is measured from.
pub(super) struct Queued {
    pub(super) event: UsageEvent,
    queued_at: Instant,
}

/// The hot path's entire view of usage reporting: a bounded queue and the
/// counters that say what happened to it.
///
/// `record` is infallible from the caller's view by construction — there is no
/// error to return, because every outcome is a counter. That is the property
/// INV-32 rests on: a caller that cannot fail cannot be made to wait for a
/// sink, and no `?` in a body wrapper can turn a reporting fault into a
/// truncated response.
pub struct UsageSink {
    events: mpsc::Sender<Queued>,
    signals: UsageSignals,
    interim: std::time::Duration,
}

impl UsageSink {
    /// Sample on scrape, so a stalled delivery cannot freeze the queue gauge.
    pub(super) fn publish_queue_depth(&self) {
        self.signals
            .queue_depth
            .set((self.events.max_capacity() - self.events.capacity()) as i64);
    }

    /// Never blocks, never allocates beyond the event, never looks up a metric
    /// family: the counters were bound at construction, and a full queue costs
    /// one increment and the drop (HZ-14). Deliberately silent — a per-drop log
    /// line would turn a sink outage into a log flood on the serving path,
    /// which is the same failure by a different route.
    fn record(&self, event: UsageEvent, at: Instant) {
        let queued = Queued {
            event,
            queued_at: at,
        };
        match self.events.try_send(queued) {
            Ok(()) => {
                self.signals.enqueued.inc();
            }
            Err(mpsc::error::TrySendError::Full(_)) => self.signals.dropped(UsageDrop::QueueFull),
            // The reporter has finished its shutdown flush and gone; a response
            // still draining after it is measured and dropped, by design.
            Err(mpsc::error::TrySendError::Closed(_)) => self.signals.dropped(UsageDrop::Stopped),
        }
    }

    /// How much measured time one record may cover (P-USAGE-INTERIM).
    fn interim(&self) -> std::time::Duration {
        self.interim
    }

    /// A sink whose queue a test drains itself, so the tap can be exercised
    /// without a control plane on the other end.
    #[cfg(test)]
    pub(super) fn for_test(
        capacity: usize,
        interim: std::time::Duration,
    ) -> (Arc<Self>, mpsc::Receiver<Queued>) {
        let (events, rx) = mpsc::channel(capacity);
        (
            Arc::new(Self {
                events,
                signals: UsageSignals::bind(),
                interim,
            }),
            rx,
        )
    }
}

/// The reporter's task and the one switch that stops it.
///
/// The switch is private on purpose. The process's cancellation token fires at
/// the *start* of the HTTP drain, up to the drain's whole length before serving
/// stops; a reporter stopping on it would finalize while responses were still
/// ending, and a drain is precisely when long streams end. This one is fired by
/// [`Reporting::finish`], which shutdown calls after the drain has returned.
pub(super) struct Reporting {
    stop: CancellationToken,
    task: JoinHandle<()>,
}

impl Reporting {
    /// Stops the reporter and waits out its bounded finalize. The budget is the
    /// reporter's own and covers the whole post-stop path, so this cannot
    /// outlast it however unreachable the sink is; a reporter that panicked is
    /// likewise nothing to fail shutdown over.
    pub(super) async fn finish(self) {
        self.stop.cancel();
        let _ = self.task.await;
    }
}

/// Builds the sink and starts the reporter behind it. Nothing is measured
/// before this runs, and nothing outside `auth::build` calls it: the sink's
/// presence *is* the switch.
pub(super) fn start(
    config: &ResolvedAuth,
    usage: &UsageConfig,
    signer: RequestSigner,
) -> anyhow::Result<(Arc<UsageSink>, Reporting)> {
    let signals = UsageSignals::bind();
    let (events, receiver) = mpsc::channel(usage.queue_capacity);
    let sink = Arc::new(UsageSink {
        events,
        signals: signals.clone(),
        interim: usage.interim_interval(),
    });

    let reporter = reporter::Reporter::new(config, usage, signer, signals)?;
    tracing::info!(
        endpoint = %reporter.endpoint(),
        queue_capacity = usage.queue_capacity,
        batch_max_events = usage.batch_max_events,
        flush_interval_ms = usage.flush_interval_ms,
        interim_interval_secs = usage.interim_interval_secs,
        "usage measurement enabled"
    );
    let stop = CancellationToken::new();
    let task = tokio::spawn(reporter.run(receiver, stop.clone()));
    Ok((sink, Reporting { stop, task }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_stream_does_not_pin_an_evicted_grants_scopes() {
        let grant = Arc::new(CachedGrant {
            key_id: "key-7".into(),
            datasets: Some((0..10_000).map(|i| format!("dataset-{i}")).collect()),
            organization_id: Some("org-7".into()),
            refresh_after: 1,
            expires_at: 2,
            usage: None,
        });
        let evicted = Arc::downgrade(&grant);
        let attribution = Attribution::new(grant, Some("dataset-1".into()), Arc::from("/stream"));
        assert!(
            evicted.upgrade().is_none(),
            "measurement must not retain scopes after the cache releases a grant"
        );
        assert_eq!(attribution.key_id(), "key-7");
        assert_eq!(attribution.organization_id(), Some("org-7"));
    }
}
