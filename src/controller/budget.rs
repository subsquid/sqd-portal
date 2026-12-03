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

use prometheus_client::metrics::gauge::Gauge;
use tokio::time::Instant;

use crate::{
    metrics,
    types::{AdaptiveParams, DatasetId},
    utils::Mutex,
};

/// A stream that is above its budget shrinks its window at most this often, so
/// one large result does not collapse the window at each poll.
const SHRINK_INTERVAL: Duration = Duration::from_secs(1);

/// Result bytes that all streams of the pod hold, and the bytes that adaptive
/// streams reserve for their queries in flight.
///
/// Admission and claims read only `committed`, the sum of both, as one atomic.
/// Two separate reads could miss a result that lands between them. When a
/// payload changes owner, `committed` changes once, by the net amount, so it
/// neither dips nor counts the payload twice.
pub struct PodBuffers {
    committed: Gauge,
    bytes: Gauge,
    reserved: Gauge,
    /// Zero: no budget.
    budget: u64,
}

impl PodBuffers {
    /// A meter with its own totals.
    pub fn new(budget: u64) -> Self {
        Self {
            committed: Gauge::default(),
            bytes: Gauge::default(),
            reserved: Gauge::default(),
            budget,
        }
    }

    /// The pod meter, whose totals the `stream_*_bytes` metrics read.
    pub fn published(budget: u64) -> Self {
        Self {
            committed: metrics::COMMITTED_BYTES.clone(),
            bytes: metrics::BUFFERED_BYTES.clone(),
            reserved: metrics::RESERVED_BYTES.clone(),
            budget,
        }
    }

    /// A meter with no budget, for a controller outside a pod.
    pub fn unmetered() -> Self {
        Self::new(0)
    }

    pub fn bytes(&self) -> u64 {
        self.bytes.get().max(0) as u64
    }

    pub fn reserved(&self) -> u64 {
        self.reserved.get().max(0) as u64
    }

    pub fn committed(&self) -> u64 {
        self.committed.get().max(0) as u64
    }

    pub fn over_budget(&self) -> bool {
        self.budget > 0 && self.committed() > self.budget
    }

    fn add_bytes(&self, delta: i64) {
        self.committed.inc_by(delta);
        self.bytes.inc_by(delta);
    }

    fn add_reserved(&self, delta: i64) {
        self.committed.inc_by(delta);
        self.reserved.inc_by(delta);
    }

    /// A result of `bytes` replaces a reservation of `reserved` bytes.
    fn replace_reservation(&self, bytes: u64, reserved: u64) {
        self.committed.inc_by(delta(reserved, bytes));
        self.bytes.inc_by(bytes as i64);
        self.reserved.inc_by(-(reserved as i64));
    }

    /// Adds `bytes` to the committed total if the pod stays within its budget,
    /// or always when `forced`. One compare-and-swap decides, so two streams
    /// cannot claim the same remaining budget.
    fn claim(&self, bytes: u64, forced: bool) -> bool {
        let committed = self.committed.inner();
        let mut current = committed.load(Ordering::Relaxed);
        loop {
            let over = self.budget > 0 && current.max(0) as u64 + bytes > self.budget;
            if over && !forced {
                return false;
            }

            let claimed = current + bytes as i64;
            match committed.compare_exchange_weak(
                current,
                claimed,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
        }
        self.reserved.inc_by(bytes as i64);
        true
    }
}

fn delta(from: u64, to: u64) -> i64 {
    to as i64 - from as i64
}

/// The value of a released [`SlotReservation`], so a late raise cannot reopen it.
const RELEASED: u64 = u64::MAX;

/// The bytes of one stream, shared with its query tasks.
struct StreamCharge {
    pod: Arc<PodBuffers>,
    /// Results in the window.
    held: AtomicU64,
    /// Results in finished query tasks that the stream has not polled yet.
    landed: AtomicU64,
    /// The sum of the stream's open slot reservations.
    reserved: AtomicU64,
    peak: AtomicU64,
}

impl StreamCharge {
    fn note_peak(&self) {
        let total = self.held.load(Ordering::Relaxed) + self.landed.load(Ordering::Relaxed);
        self.peak.fetch_max(total, Ordering::Relaxed);
    }
}

/// The result bytes that one stream holds or reserves, charged to its pod.
pub struct StreamBytes(Arc<StreamCharge>);

impl StreamBytes {
    pub fn new(pod: Arc<PodBuffers>) -> Self {
        Self(Arc::new(StreamCharge {
            pod,
            held: AtomicU64::new(0),
            landed: AtomicU64::new(0),
            reserved: AtomicU64::new(0),
            peak: AtomicU64::new(0),
        }))
    }

    /// Sets the bytes of the results in the window.
    pub fn set(&self, bytes: u64) {
        self.set_with_handoff(bytes, 0);
    }

    /// Sets the bytes of the results in the window. `handed_over`: the
    /// charges of taken results, which the pod already counts. They become
    /// window bytes, or leave with a response, in the same single update.
    pub fn set_with_handoff(&self, bytes: u64, handed_over: u64) {
        let old = self.0.held.swap(bytes, Ordering::Relaxed);
        self.0.pod.add_bytes(delta(old + handed_over, bytes));
        self.0.note_peak();
    }

    /// Claims `bytes` for the query of one slot, before the query starts.
    /// `forced`: claim even above the pod budget. `None`: the pod is full.
    pub fn claim(&self, bytes: u64, forced: bool) -> Option<Arc<SlotReservation>> {
        if !self.0.pod.claim(bytes, forced) {
            return None;
        }
        self.0.reserved.fetch_add(bytes, Ordering::Relaxed);
        Some(Arc::new(SlotReservation {
            charge: self.0.clone(),
            bytes: AtomicU64::new(bytes),
        }))
    }

    /// A reservation of zero bytes, for a stream that does not reserve.
    pub fn no_reservation(&self) -> Arc<SlotReservation> {
        Arc::new(SlotReservation {
            charge: self.0.clone(),
            bytes: AtomicU64::new(0),
        })
    }

    pub fn held(&self) -> u64 {
        self.0.held.load(Ordering::Relaxed)
    }

    /// Window bytes, landed bytes and open reservations of the stream.
    pub fn committed(&self) -> u64 {
        self.held()
            + self.0.landed.load(Ordering::Relaxed)
            + self.0.reserved.load(Ordering::Relaxed)
    }

    /// The peak of the window bytes plus the landed bytes.
    pub fn peak(&self) -> u64 {
        self.0.peak.load(Ordering::Relaxed)
    }

    pub fn pod(&self) -> &Arc<PodBuffers> {
        &self.0.pod
    }

    /// What a query task uses to charge its result when it lands.
    pub fn lander(&self) -> ResultLander {
        ResultLander(self.0.clone())
    }
}

impl Drop for StreamBytes {
    fn drop(&mut self) {
        self.set(0);
    }
}

/// The bytes that one slot claimed for its query. Each attempt of the slot
/// holds it, and the first result that lands releases it. A later release,
/// from a hedged attempt or from the end of the slot, releases nothing.
pub struct SlotReservation {
    charge: Arc<StreamCharge>,
    /// [`RELEASED`] after the release.
    bytes: AtomicU64,
}

impl SlotReservation {
    pub fn release(&self) {
        let bytes = self.take();
        if bytes == 0 {
            return;
        }
        self.charge.reserved.fetch_sub(bytes, Ordering::Relaxed);
        self.charge.pod.add_reserved(-(bytes as i64));
    }

    /// Closes the reservation and returns its bytes, zero if it was released.
    fn take(&self) -> u64 {
        match self.bytes.swap(RELEASED, Ordering::Relaxed) {
            RELEASED => 0,
            bytes => bytes,
        }
    }

    /// Raises an open reservation to `estimate`, so a query that started with
    /// a smaller estimate, such as the zero of the first fill, is priced like
    /// the next one. The query already runs, so the budget does not apply.
    pub fn raise_to(&self, estimate: u64) {
        let mut current = self.bytes.load(Ordering::Relaxed);
        while current != RELEASED && current < estimate {
            // Charge first: a release in between then subtracts the raised value.
            let extra = estimate - current;
            self.charge.reserved.fetch_add(extra, Ordering::Relaxed);
            self.charge.pod.add_reserved(extra as i64);

            let raised = self.bytes.compare_exchange(
                current,
                estimate,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
            match raised {
                Ok(_) => return,
                Err(actual) => {
                    self.charge.reserved.fetch_sub(extra, Ordering::Relaxed);
                    self.charge.pod.add_reserved(-(extra as i64));
                    current = actual;
                }
            }
        }
    }
}

impl Drop for SlotReservation {
    fn drop(&mut self) {
        self.release();
    }
}

pub struct ResultLander(Arc<StreamCharge>);

impl ResultLander {
    /// Charges a result that arrived and that the stream has not polled yet,
    /// in place of its slot's reservation. A stalled client does not poll, so
    /// without this its results are not seen. A second hedge of the slot finds
    /// the reservation released and only adds its bytes.
    pub fn land(self, bytes: u64, reservation: &SlotReservation) -> LandedBytes {
        let charge = self.0;
        let reserved = reservation.take();
        charge.landed.fetch_add(bytes, Ordering::Relaxed);
        charge.reserved.fetch_sub(reserved, Ordering::Relaxed);
        charge.pod.replace_reservation(bytes, reserved);
        charge.note_peak();
        LandedBytes {
            charge,
            bytes,
            charged: true,
        }
    }
}

/// A result in a finished query task. Its charge returns when the stream takes
/// the result, or when the task output is dropped.
pub struct LandedBytes {
    charge: Arc<StreamCharge>,
    bytes: u64,
    /// The stream counts the result in its landed bytes, and the pod counts it
    /// as this value's charge.
    charged: bool,
}

impl LandedBytes {
    /// Hands the pod charge to [`StreamBytes::set_with_handoff`] and returns its bytes.
    pub fn hand_over(mut self) -> u64 {
        self.charge.landed.fetch_sub(self.bytes, Ordering::Relaxed);
        self.charged = false;
        self.bytes
    }
}

impl Drop for LandedBytes {
    fn drop(&mut self) {
        if self.charged {
            self.charge.landed.fetch_sub(self.bytes, Ordering::Relaxed);
            self.charge.pod.add_bytes(-(self.bytes as i64));
        }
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
/// window doubles each round, as in TCP slow start. Above the size of the last
/// worker refusal, growth is one slot per round.
pub struct AdaptiveWindow {
    params: AdaptiveParams,
    cwnd: f64,
    /// The window after the last worker refusal; infinite before the first one.
    threshold: f64,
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
            threshold: f64::INFINITY,
            limit,
            peak: 0,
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

    /// The largest window the stream filled to, with the dataset share applied.
    pub fn peak(&self) -> usize {
        self.peak
    }

    /// Records the window size that a fill applies.
    pub fn note_size(&mut self, size: usize) {
        self.peak = self.peak.max(size);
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
        let step = if self.cwnd < self.threshold {
            1.0
        } else {
            1.0 / self.cwnd
        };
        self.cwnd = (self.cwnd + step).min(self.limit as f64);
    }

    /// Returns false when the window shrank less than `SHRINK_INTERVAL` ago.
    pub fn shrink(&mut self, now: Instant) -> bool {
        let recent = self
            .last_shrink
            .is_some_and(|last| now.duration_since(last) < SHRINK_INTERVAL);
        if recent {
            return false;
        }
        self.cwnd = (self.cwnd * self.params.decrease_factor).max(1.0);
        self.last_shrink = Some(now);
        true
    }

    /// A worker refused a query for capacity: the stream sends more than the
    /// workers of its chunks take, so it shrinks and then grows slowly.
    pub fn on_refusal(&mut self, now: Instant) {
        // A shrink throttled by a recent byte-budget shrink still sets the threshold,
        // or the window returns to fast growth when the memory pressure ends.
        self.shrink(now);
        self.threshold = self.cwnd;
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
        let a = StreamBytes::new(pod.clone());
        let b = StreamBytes::new(pod.clone());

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
    fn a_claim_fails_when_the_pod_is_full_unless_forced() {
        let pod = Arc::new(PodBuffers::new(100));
        let a = StreamBytes::new(pod.clone());
        let b = StreamBytes::new(pod.clone());

        let first = a.claim(60, false).expect("fits");
        assert!(
            b.claim(60, false).is_none(),
            "the claim of the other stream counts"
        );
        let forced = b.claim(60, true).expect("a forced claim always succeeds");
        assert_eq!(pod.reserved(), 120);
        assert_eq!(b.committed(), 60);

        drop((first, forced));
        assert_eq!(pod.reserved(), 0);
        assert_eq!(b.committed(), 0);
    }

    #[test]
    fn concurrent_claims_never_share_the_remaining_budget() {
        for _ in 0..200 {
            let pod = Arc::new(PodBuffers::new(100));
            let barrier = std::sync::Barrier::new(8);
            let granted = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..8)
                    .map(|_| {
                        let stream = StreamBytes::new(pod.clone());
                        let barrier = &barrier;
                        scope.spawn(move || {
                            barrier.wait();
                            let claim = stream.claim(30, false);
                            let granted = claim.is_some();
                            std::mem::forget(claim);
                            granted
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|h| h.join().unwrap())
                    .filter(|&granted| granted)
                    .count()
            });
            assert_eq!(granted, 3, "only 3 claims of 30 fit a budget of 100");
        }
    }

    #[test]
    fn a_landed_result_never_lowers_the_committed_total_during_the_handoff() {
        let pod = Arc::new(PodBuffers::new(0));
        let stream = StreamBytes::new(pod.clone());
        let reservation = stream.claim(40, false).unwrap();
        assert_eq!(pod.committed(), 40);

        let landed = stream.lander().land(40, &reservation);
        assert_eq!(
            pod.committed(),
            40,
            "the result replaces its reservation at once"
        );
        assert_eq!((pod.bytes(), pod.reserved()), (40, 0));

        let hedge = stream.lander().land(40, &reservation);
        assert_eq!(pod.committed(), 80, "a second hedge only adds its bytes");
        drop(hedge);

        // The stream takes the result into its window in one update.
        let handed = landed.hand_over();
        stream.set_with_handoff(40, handed);
        assert_eq!(pod.committed(), 40);
        assert_eq!(
            stream.peak(),
            80,
            "both hedged copies were in memory at once"
        );

        stream.set(0);
        assert_eq!(pod.committed(), 0);
    }

    #[test]
    fn a_raise_prices_an_open_reservation_but_not_a_released_one() {
        let pod = Arc::new(PodBuffers::new(100));
        let stream = StreamBytes::new(pod.clone());
        let running = stream.claim(0, false).unwrap();
        let done = stream.claim(0, false).unwrap();
        done.release();

        running.raise_to(70);
        done.raise_to(70);
        assert_eq!(pod.reserved(), 70);
        assert_eq!(stream.committed(), 70);

        running.raise_to(30);
        assert_eq!(pod.reserved(), 70, "a raise never lowers a reservation");

        running.release();
        assert_eq!(pod.reserved(), 0);
        assert_eq!(pod.committed(), 0);
    }

    #[test]
    fn a_slot_reservation_is_released_once() {
        let pod = Arc::new(PodBuffers::new(0));
        let stream = StreamBytes::new(pod.clone());
        let chunk_a = stream.claim(50, false).unwrap();
        let chunk_b = stream.claim(50, false).unwrap();

        // Both hedged attempts of chunk A land.
        chunk_a.release();
        chunk_a.release();
        assert_eq!(pod.reserved(), 50, "chunk B keeps its reservation");

        drop(chunk_b);
        assert_eq!(pod.reserved(), 0);
    }

    #[test]
    fn a_landed_result_is_charged_until_it_is_dropped() {
        let pod = Arc::new(PodBuffers::new(0));
        let stream = StreamBytes::new(pod.clone());

        let landed = stream.lander().land(40, &stream.no_reservation());
        assert_eq!(pod.bytes(), 40);
        assert_eq!(stream.committed(), 40);

        drop(landed);
        assert_eq!(pod.bytes(), 0);
    }

    #[test]
    fn the_peak_includes_results_that_landed_while_the_stream_was_not_polled() {
        let pod = Arc::new(PodBuffers::new(0));
        let stream = StreamBytes::new(pod.clone());
        stream.set(10);

        let first = stream.lander().land(30, &stream.no_reservation());
        let second = stream.lander().land(30, &stream.no_reservation());
        assert_eq!(stream.peak(), 70);

        drop((first, second));
        assert_eq!(stream.peak(), 70);
    }

    #[test]
    fn the_peak_counts_a_taken_result_once() {
        let pod = Arc::new(PodBuffers::new(0));
        let stream = StreamBytes::new(pod.clone());
        let first = stream.lander().land(100, &stream.no_reservation());
        let second = stream.lander().land(100, &stream.no_reservation());
        assert_eq!(stream.peak(), 200);

        // The next poll takes both, sends one and keeps the other in the window.
        let handed = first.hand_over() + second.hand_over();
        stream.set_with_handoff(100, handed);
        assert_eq!(stream.peak(), 200);
        assert_eq!(
            pod.bytes(),
            100,
            "each result is counted once after the handoff"
        );
    }

    #[test]
    fn a_pod_with_no_budget_is_never_over_it() {
        let pod = Arc::new(PodBuffers::unmetered());
        let stream = StreamBytes::new(pod.clone());
        stream.set(u64::MAX / 4);
        assert!(!pod.over_budget());
        assert!(stream.claim(u64::MAX / 4, false).is_some());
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
    fn a_refusal_shrinks_the_window_and_slows_its_growth() {
        let mut window = AdaptiveWindow::new(params(), 400);
        let full_rounds = |window: &mut AdaptiveWindow, rounds: usize| {
            for _ in 0..rounds {
                let round = window.size(None);
                window.on_client_wait();
                for _ in 0..round {
                    window.on_result(true);
                }
            }
        };
        full_rounds(&mut window, 3);
        assert_eq!(window.size(None), 80);

        window.on_refusal(Instant::now());
        assert_eq!(window.size(None), 40);

        // Three more rounds with a wait double the window without the refusal.
        full_rounds(&mut window, 3);
        assert!(
            (41..=45).contains(&window.size(None)),
            "{}",
            window.size(None)
        );
    }

    #[test]
    fn a_refusal_just_after_a_budget_shrink_still_slows_the_growth() {
        let mut window = AdaptiveWindow::new(params(), 400);
        let now = Instant::now();
        window.shrink(now);
        let after_budget_shrink = window.size(None);

        window.on_refusal(now + Duration::from_millis(10));
        window.on_client_wait();
        for _ in 0..after_budget_shrink {
            window.on_result(true);
        }
        for _ in 0..window.size(None) {
            window.on_result(true);
        }

        assert!(
            window.size(None) <= after_budget_shrink + 2,
            "the window grew to {}, as in slow start",
            window.size(None)
        );
    }

    #[test]
    fn refusals_shrink_the_window_once_per_interval() {
        let mut window = AdaptiveWindow::new(params(), 400);
        let now = Instant::now();

        window.on_refusal(now);
        window.on_refusal(now + Duration::from_millis(10));

        assert_eq!(window.size(None), 5);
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

        let mut shared = window;
        shared.note_size(shared.size(Some(&first)));
        assert_eq!(shared.peak(), 4, "the peak is the window the fill applied");
        let window = shared;

        drop(second);
        drop(third);
        assert_eq!(window.size(Some(&first)), 10);
    }
}
