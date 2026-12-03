//! Byte accounting for buffered stream results, and the adaptive window.
//!
//! Every stream charges the result bytes in its window to one pod meter, so the
//! meter is a real number for all streams. Only adaptive streams act on it.

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use tokio::time::Instant;

use crate::{
    metrics,
    types::{AdaptiveParams, DatasetId},
    utils::Mutex,
};

/// A stream that is above its budget shrinks its window at most this often, so
/// one large result does not collapse the window at each poll.
const SHRINK_INTERVAL: Duration = Duration::from_secs(1);

/// Result bytes that all streams of the pod hold.
pub struct PodBuffers {
    bytes: AtomicU64,
    /// Zero: no budget.
    budget: u64,
    publish: bool,
}

impl PodBuffers {
    /// The pod meter. It publishes the `stream_buffered_bytes` gauge.
    pub fn new(budget: u64) -> Self {
        Self {
            bytes: AtomicU64::new(0),
            budget,
            publish: true,
        }
    }

    /// A meter with no budget that publishes nothing, for a controller outside a pod.
    pub fn unmetered() -> Self {
        Self {
            bytes: AtomicU64::new(0),
            budget: 0,
            publish: false,
        }
    }

    pub fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    pub fn over_budget(&self) -> bool {
        self.budget > 0 && self.bytes() > self.budget
    }

    /// Charges a result that arrived and that the stream has not polled yet.
    /// A stalled client does not poll, so without this its results are not seen.
    pub fn landed(self: &Arc<Self>, bytes: u64) -> LandedBytes {
        self.charge(0, bytes);
        LandedBytes {
            pod: self.clone(),
            bytes,
        }
    }

    fn charge(&self, from: u64, to: u64) {
        let total = if to >= from {
            self.bytes.fetch_add(to - from, Ordering::Relaxed) + (to - from)
        } else {
            self.bytes.fetch_sub(from - to, Ordering::Relaxed) - (from - to)
        };
        if self.publish {
            metrics::BUFFERED_BYTES.set(total as i64);
        }
    }
}

/// A result in a finished query task. Its charge returns when the stream takes
/// the result, or when the task output is dropped.
pub struct LandedBytes {
    pod: Arc<PodBuffers>,
    bytes: u64,
}

impl Drop for LandedBytes {
    fn drop(&mut self) {
        self.pod.charge(self.bytes, 0);
    }
}

/// The result bytes that one stream holds, charged to its pod.
pub struct StreamBytes {
    pod: Arc<PodBuffers>,
    held: u64,
    peak: u64,
}

impl StreamBytes {
    pub fn new(pod: Arc<PodBuffers>) -> Self {
        Self {
            pod,
            held: 0,
            peak: 0,
        }
    }

    pub fn set(&mut self, bytes: u64) {
        if bytes == self.held {
            return;
        }
        self.pod.charge(self.held, bytes);
        self.held = bytes;
        self.peak = self.peak.max(bytes);
    }

    pub fn held(&self) -> u64 {
        self.held
    }

    pub fn peak(&self) -> u64 {
        self.peak
    }

    pub fn pod(&self) -> &Arc<PodBuffers> {
        &self.pod
    }
}

impl Drop for StreamBytes {
    fn drop(&mut self) {
        self.set(0);
    }
}

/// Counts the adaptive streams of each dataset, for the share of `dataset_max_slots`.
pub struct DatasetStreams {
    counts: Mutex<HashMap<DatasetId, Arc<AtomicUsize>>>,
}

impl Default for DatasetStreams {
    fn default() -> Self {
        Self {
            counts: Mutex::new(HashMap::new(), "DatasetStreams::counts"),
        }
    }
}

impl DatasetStreams {
    pub fn join(&self, dataset: &DatasetId) -> DatasetShare {
        let count = self
            .counts
            .lock()
            .entry(dataset.clone())
            .or_default()
            .clone();
        count.fetch_add(1, Ordering::Relaxed);
        DatasetShare(count)
    }
}

/// One stream's membership in its dataset's count; it leaves on drop.
pub struct DatasetShare(Arc<AtomicUsize>);

impl DatasetShare {
    #[cfg(test)]
    pub fn standalone() -> Self {
        Self(Arc::new(AtomicUsize::new(1)))
    }

    fn streams(&self) -> usize {
        self.0.load(Ordering::Relaxed).max(1)
    }
}

impl Drop for DatasetShare {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The window of an adaptive stream: it grows while the client waits for
/// workers, holds while ready data waits for the client, and shrinks above the
/// byte budget.
///
/// A round is one window of delivered results. Results of a sparse stream come
/// in bursts, so the client waits once per round, not once per result. Growth
/// is +1 for each result of a round that follows a round with a wait, so the
/// window doubles each round, as in TCP slow start.
pub struct AdaptiveWindow {
    params: AdaptiveParams,
    cwnd: f64,
    limit: usize,
    peak: usize,
    last_shrink: Option<Instant>,
    round_size: usize,
    round_results: usize,
    waited_this_round: bool,
    waited_last_round: bool,
}

impl AdaptiveWindow {
    pub fn new(params: AdaptiveParams, limit: usize) -> Self {
        let limit = limit.max(1);
        let initial = params.initial_window.clamp(1, limit);
        Self {
            params,
            cwnd: initial as f64,
            limit,
            peak: initial,
            last_shrink: None,
            round_size: initial,
            round_results: 0,
            waited_this_round: false,
            waited_last_round: true,
        }
    }

    pub fn stream_budget(&self) -> u64 {
        self.params.stream_budget_bytes
    }

    /// The slot count the stream may fill now.
    pub fn size(&self, share: Option<&DatasetShare>) -> usize {
        let size = (self.cwnd as usize).clamp(1, self.limit);
        match share {
            Some(share) if self.params.dataset_max_slots > 0 => {
                let fair = (self.params.dataset_max_slots / share.streams()).max(1);
                size.min(fair)
            }
            _ => size,
        }
    }

    pub fn peak(&self) -> usize {
        self.peak
    }

    /// The client polled and got no data.
    pub fn on_client_wait(&mut self) {
        self.waited_this_round = true;
    }

    /// The client got one result. `full`: the last fill used every slot of the
    /// window, so a larger window can start more chunks.
    pub fn on_result(&mut self, full: bool) {
        if self.waited_last_round && full {
            self.grow();
        }

        self.round_results += 1;
        if self.round_results >= self.round_size {
            self.waited_last_round = self.waited_this_round;
            self.waited_this_round = false;
            self.round_size = (self.cwnd as usize).max(1);
            self.round_results = 0;
        }
    }

    fn grow(&mut self) {
        self.cwnd = (self.cwnd + 1.0).min(self.limit as f64);
        self.peak = self.peak.max(self.cwnd as usize);
    }

    pub fn shrink(&mut self, now: Instant) {
        let recent = self
            .last_shrink
            .is_some_and(|last| now.duration_since(last) < SHRINK_INTERVAL);
        if recent {
            return;
        }
        self.cwnd = (self.cwnd * self.params.decrease_factor).max(1.0);
        self.last_shrink = Some(now);
    }

    /// No worker was free for one more chunk: growth past the slots in use buys nothing.
    pub fn cap_at(&mut self, slots: usize) {
        self.cwnd = self.cwnd.min(slots.max(1) as f64);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params() -> AdaptiveParams {
        AdaptiveParams {
            initial_window: 10,
            stream_budget_bytes: 1000,
            decrease_factor: 0.5,
            dataset_max_slots: 0,
        }
    }

    #[test]
    fn stream_bytes_charge_the_pod_and_return_on_drop() {
        let pod = Arc::new(PodBuffers::new(100));
        let mut a = StreamBytes::new(pod.clone());
        let mut b = StreamBytes::new(pod.clone());

        a.set(80);
        b.set(30);
        assert_eq!(pod.bytes(), 110);
        assert!(pod.over_budget());

        a.set(20);
        assert_eq!(pod.bytes(), 50);
        assert_eq!(a.peak(), 80);

        drop(a);
        drop(b);
        assert_eq!(pod.bytes(), 0);
        assert!(!pod.over_budget());
    }

    #[test]
    fn a_landed_result_is_charged_until_it_is_dropped() {
        let pod = Arc::new(PodBuffers::new(0));
        let landed = pod.landed(40);
        assert_eq!(pod.bytes(), 40);
        drop(landed);
        assert_eq!(pod.bytes(), 0);
    }

    #[test]
    fn a_pod_with_no_budget_is_never_over_it() {
        let pod = Arc::new(PodBuffers::unmetered());
        let mut stream = StreamBytes::new(pod.clone());
        stream.set(u64::MAX / 2);
        assert!(!pod.over_budget());
    }

    #[test]
    fn the_window_starts_at_the_initial_size_within_the_limit() {
        assert_eq!(AdaptiveWindow::new(params(), 400).size(None), 10);
        assert_eq!(AdaptiveWindow::new(params(), 4).size(None), 4);
    }

    #[test]
    fn the_window_grows_to_the_limit_and_no_further() {
        let mut window = AdaptiveWindow::new(params(), 12);
        for _ in 0..5 {
            window.on_result(true);
        }
        assert_eq!(window.size(None), 12);
        assert_eq!(window.peak(), 12);
    }

    #[test]
    fn the_window_doubles_each_round_with_a_wait() {
        let mut window = AdaptiveWindow::new(params(), 400);
        for _ in 0..3 {
            let round = window.size(None);
            window.on_client_wait();
            for _ in 0..round {
                window.on_result(true);
            }
        }
        assert_eq!(window.size(None), 80);
    }

    #[test]
    fn the_window_holds_after_a_round_with_no_wait() {
        let mut window = AdaptiveWindow::new(params(), 400);
        for _ in 0..10 {
            window.on_result(true);
        }
        assert_eq!(window.size(None), 20);

        // The client never waited in the round that just ended.
        for _ in 0..50 {
            window.on_result(true);
        }
        assert_eq!(window.size(None), 20);
    }

    #[test]
    fn a_window_that_is_not_full_does_not_grow() {
        let mut window = AdaptiveWindow::new(params(), 400);
        window.on_client_wait();
        for _ in 0..30 {
            window.on_result(false);
        }
        assert_eq!(window.size(None), 10);
    }

    #[test]
    fn the_window_shrinks_once_per_interval_and_keeps_one_slot() {
        let mut window = AdaptiveWindow::new(params(), 400);
        let now = Instant::now();

        window.shrink(now);
        window.shrink(now + Duration::from_millis(10));
        assert_eq!(window.size(None), 5);

        for i in 1..=10 {
            window.shrink(now + SHRINK_INTERVAL * i);
        }
        assert_eq!(window.size(None), 1);
    }

    #[test]
    fn no_free_worker_caps_the_window_at_the_slots_in_use() {
        let mut window = AdaptiveWindow::new(params(), 400);
        window.cap_at(3);
        assert_eq!(window.size(None), 3);
        window.cap_at(0);
        assert_eq!(window.size(None), 1);
    }

    #[test]
    fn streams_on_one_dataset_share_its_slots() {
        let streams = DatasetStreams::default();
        let dataset = DatasetId::from_url("test-dataset");
        let window = AdaptiveWindow::new(
            AdaptiveParams {
                dataset_max_slots: 12,
                ..params()
            },
            400,
        );

        let first = streams.join(&dataset);
        assert_eq!(window.size(Some(&first)), 10);

        let second = streams.join(&dataset);
        let third = streams.join(&dataset);
        assert_eq!(window.size(Some(&first)), 4);

        drop(second);
        drop(third);
        assert_eq!(window.size(Some(&first)), 10);
    }
}
