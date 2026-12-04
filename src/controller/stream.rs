//! Streaming query controller.
//!
//! [`StreamController`] produces an ordered stream of response chunks for a
//! client query that may span many dataset chunks. Internally it keeps a
//! sliding buffer of in-flight per-chunk requests, drains the front in chunk
//! order, and refills the back speculatively.
//!
//! ```text
//! poll_next(ctx)
//!   |- try_fill_slots: append new chunk slots while buffer capacity allows it
//!   |- poll_chunk_slot: advance each active worker request
//!   `- pop_response: drain the front chunk slot in order
//!
//! buffer: SlidingArray<ChunkSlot>
//! ChunkSlot {
//!     buffered: VecDeque<BufferedResponse>, // ready parts for this chunk
//!     active: Option<Slot>,                 // pending request or held ready part
//! }
//!
//! Slot.state:
//! NoWorkers / Paused -> Pending -> Done
//!                           `-> Partial
//!
//! Partial results are buffered and continued eagerly only while the per-chunk stored-result cap
//! leaves room for the next active response. Otherwise the active partial is held until the client
//! drains a buffered part.
//! ```

#![allow(unstable_name_collisions)]

use std::{
    collections::VecDeque,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use futures::FutureExt;
use sqd_contract_client::PeerId;
use tokio::time::Instant;
use tracing::{instrument, Instrument};

use crate::{
    controller::{
        budget::{
            AdaptiveWindow, DatasetShare, LandedBytes, PodBuffers, SlotReservation, StreamBytes,
        },
        timeouts::TimeoutManager,
    },
    metrics::{self, FillBlockedBy, LimitedBy, LimitedCounters, RefusalReason},
    network::{ChunkNotFound, NetworkClient, NoWorker, QueryResult, StreamingNetwork, WorkerLease},
    types::{
        BlockRange, ChunkId, DataChunk, ErrorCode, ExhaustionClass, QueryError, RequestError,
        ResponseChunk, SendQueryError, StreamRequest,
    },
    utils::{logging::StreamStats, SlidingArray},
};

const MAX_IDLE_TIME: Duration = Duration::from_millis(1000);
/// How long a slot waits for a busy holder to free a query place before the stream gives up.
const BUSY_MAX_WAIT: Duration = Duration::from_secs(5);
const BUSY_RETRY_INTERVAL: Duration = Duration::from_millis(100);

pub struct StreamController<N: StreamingNetwork = NetworkClient> {
    request: StreamRequest,
    network: Arc<N>,
    buffer: SlidingArray<ChunkSlot>,
    next_chunk: Option<DataChunk>,
    timeouts: TimeoutManager,
    stats: StreamStats,
    span: tracing::Span,
    last_error: Option<String>,
    stream_index: u32,
    priority_stride: u32,
    /// The usage state of a stream its age limit stopped, counted when it ends.
    aged_out: Option<&'static str>,
    /// Result bytes in the window, charged to the pod meter.
    buffered: StreamBytes,
    /// `None`: a fixed window of `buffer_size` slots.
    window: Option<AdaptiveWindow>,
    dataset_share: Option<DatasetShare>,
    limited: LimitedCounters,
    /// The last fill stopped because every slot of the window was in use.
    window_full: bool,
    /// When the last poll returned, and whether it returned no data.
    last_return: Option<(Instant, bool)>,
    /// Charges of results that this poll took from their tasks. The next byte
    /// count moves them to the window bytes in one update.
    taken_results: Vec<LandedBytes>,
}

#[derive(Clone)]
pub struct DataRange {
    pub range: BlockRange,
    pub chunk: DataChunk,
    pub chunk_index: usize,
}

struct Slot {
    data_range: DataRange,
    state: RequestState,
}

struct ChunkSlot {
    active: Option<Slot>,
    buffered: VecDeque<BufferedResponse>,
}

struct BufferedResponse {
    chunk_index: usize,
    read_range: BlockRange,
    result: Result<ResponseChunk, RequestError>,
}

enum RequestState {
    /// Couldn't find enough workers now.
    /// Retry whenever the stream is polled, or give up if this is the first slot.
    NoWorkers,
    /// It's known how long to wait until the workers will become available.
    /// If this is the first slot, it may be worth to wait.
    Paused(PausedState),
    /// Every holder runs its query limit. Retried at short intervals, and
    /// done with `Unavailable` after `BUSY_MAX_WAIT`.
    Busy(BusyState),
    /// An eager continuation waits for the byte budgets. Retried at short
    /// intervals with no time limit: the part before it waits for the client,
    /// and a client that reads slowly is not an error.
    OverBudget(Pin<Box<tokio::time::Sleep>>),
    /// Workers are allocated and queries to some of them are running. Waiting for the results.
    Pending(PendingRequests),
    /// We've got a successful result from one of the workers but it didn't cover the whole chunk
    /// range. A continuation request can be sent once buffering it won't exceed the per-chunk cap.
    Partial(PartialResult),
    /// Either a successful result has been received, or all the attempts have failed.
    Done(Result<ResponseChunk, RequestError>),
}

struct PausedState {
    until: Instant,
    timeout: Pin<Box<tokio::time::Sleep>>,
}

struct BusyState {
    since: Instant,
    retry: Pin<Box<tokio::time::Sleep>>,
}

impl BusyState {
    fn new(since: Instant) -> Self {
        Self {
            since,
            retry: Box::pin(tokio::time::sleep(BUSY_RETRY_INTERVAL)),
        }
    }
}

struct PendingRequests {
    requests: Vec<WorkerRequest>,
    timeout: Pin<Box<tokio::time::Sleep>>,
    timeout_duration: Duration,
    /// Retries whose worker is not leased yet (`lazy_lease`).
    spare_attempts: usize,
    /// Released by the first result that lands, or when the slot leaves this state.
    reservation: Arc<SlotReservation>,
    /// The latest time a lazy retry may still wait for paused workers.
    pause_limit: Option<Instant>,
}

impl Drop for PendingRequests {
    fn drop(&mut self) {
        self.reservation.release();
    }
}

struct PartialResult {
    data: ResponseChunk,
    next_range: BlockRange,
}

enum WorkerRequest {
    NotStarted(ReservedWorker),
    Running(RunningWorkerRequest),
    Finished(FinishedWorkerRequest),
}

struct ReservedWorker {
    lease: Option<WorkerLease>,
}

struct RunningWorkerRequest {
    resp: tokio::task::JoinHandle<(QueryResult, Option<LandedBytes>)>,
    start_time: tokio::time::Instant,
    worker: PeerId,
}

struct FinishedWorkerRequest {
    result: QueryResult,
    worker: PeerId,
}

impl Drop for RunningWorkerRequest {
    fn drop(&mut self) {
        self.resp.abort();
    }
}

enum UpdateStatus {
    Updated,
    NotUpdated,
}

struct PendingPollSummary {
    not_started: usize,
    running: usize,
    newly_finished: usize,
}

enum PendingSlotPoll {
    Updated(RequestState),
    NotUpdated,
}

impl UpdateStatus {
    fn updated(&self) -> bool {
        matches!(self, UpdateStatus::Updated)
    }
}

impl<N: StreamingNetwork> StreamController<N> {
    /// A controller whose bytes go to a private meter with no budget.
    #[cfg(test)]
    pub fn new(
        request: StreamRequest,
        network: Arc<N>,
        stream_index: u32,
        priority_stride: u32,
    ) -> Result<Self, RequestError> {
        let pod = Arc::new(PodBuffers::unmetered());
        Self::new_metered(request, network, stream_index, priority_stride, pod, None)
    }

    /// A controller that charges its bytes to `pod`. An adaptive stream also
    /// takes its share of the dataset's slots through `share`.
    pub fn new_metered(
        request: StreamRequest,
        network: Arc<N>,
        stream_index: u32,
        priority_stride: u32,
        pod: Arc<PodBuffers>,
        share: Option<DatasetShare>,
    ) -> Result<Self, RequestError> {
        let first_block = request.query.first_block();

        let first_chunk = match network.find_chunk(&request.dataset_id, first_block) {
            Ok(first_chunk) => first_chunk,
            Err(ChunkNotFound::BeforeFirst { first_block }) => {
                return Err(RequestError::BadRequest(format!(
                    "dataset starts from block {}",
                    first_block
                )))
            }
            Err(ChunkNotFound::AfterLast) => {
                return Err(RequestError::NoData);
            }
            Err(e) => {
                // Should not be the case under normal operation
                return Err(RequestError::Internal(format!(
                    "block {} could not be found in dataset {} ({e}), please report this to the developers",
                    first_block, request.dataset_id
                )));
            }
        };

        // Gap resolution can return a chunk on either side of the requested range.
        if request
            .query
            .intersect_with(&first_chunk.block_range())
            .is_none()
        {
            return Err(RequestError::NoData);
        }

        let window = request
            .adaptive
            .map(|params| AdaptiveWindow::new(params, request.buffer_size));

        let limited = LimitedCounters::new(window.is_some());

        Ok(Self {
            network,
            buffer: SlidingArray::with_capacity(request.buffer_size),
            next_chunk: Some(first_chunk),
            timeouts: TimeoutManager::new(request.timeout_quantile),
            request,
            stats: StreamStats::new(),
            span: tracing::Span::current(),
            last_error: None,
            stream_index,
            priority_stride,
            aged_out: None,
            buffered: StreamBytes::new(pod),
            window,
            dataset_share: share,
            limited,
            window_full: false,
            last_return: None,
            taken_results: Vec::new(),
        })
    }

    pub fn poll_next(
        &mut self,
        ctx: &mut Context<'_>,
    ) -> Poll<Option<Result<ResponseChunk, RequestError>>> {
        self.last_error = None;
        self.observe_wait();

        if self.buffer.next_index() == 0 {
            self.try_fill_slots(ctx);
        }

        // extract this field to be able to pass both its values and `&mut self` to the method
        let mut buffer = std::mem::take(&mut self.buffer);
        let mut updated = false;
        for chunk_slot in buffer.iter_mut() {
            updated |= self.poll_chunk_slot(chunk_slot, ctx).updated();
        }
        self.buffer = buffer;

        if updated {
            tracing::debug!(
                "Buffer: [{}]",
                self.buffer
                    .data()
                    .iter()
                    .map(ChunkSlot::debug_symbol)
                    .collect::<String>()
            );
        }
        self.observe_max_chunk_parts();
        self.stats.maybe_write_log();

        let result = self.pop_response(ctx);
        if matches!(result, Poll::Ready(None)) {
            if let Some(state) = self.aged_out.take() {
                metrics::report_aged_end(state);
            }
        }

        self.refresh_buffered_bytes();
        self.adapt_window(&result);
        self.try_fill_slots(ctx);

        if let Poll::Ready(Some(Err(e))) = &result {
            self.last_error = Some(e.to_string());
        }

        self.last_return = Some((Instant::now(), result.is_pending()));
        result
    }

    /// Charges the time since the last poll returned to what the stream waited on.
    fn observe_wait(&mut self) {
        let Some((returned_at, pending)) = self.last_return.take() else {
            return;
        };

        let waited = returned_at.elapsed();
        let by = if pending {
            if let Some(window) = self.window.as_mut() {
                window.on_client_wait();
            }
            self.stats.waited_for_workers += waited;
            LimitedBy::Workers
        } else {
            self.stats.waited_for_client += waited;
            LimitedBy::Client
        };
        self.limited.report(by, waited.as_secs_f64());
    }

    fn refresh_buffered_bytes(&mut self) {
        let bytes = self.buffer.data().iter().map(ChunkSlot::stored_bytes).sum();
        let handed_over = self
            .taken_results
            .drain(..)
            .map(LandedBytes::hand_over)
            .sum();
        self.buffered.set_with_handoff(bytes, handed_over);
    }

    fn adapt_window(&mut self, result: &Poll<Option<Result<ResponseChunk, RequestError>>>) {
        let Some(window) = self.window.as_mut() else {
            return;
        };

        let over_stream_budget = self.buffered.held() > window.stream_budget();
        if over_stream_budget || self.buffered.pod().over_budget() {
            window.shrink(Instant::now());
            return;
        }

        if matches!(result, Poll::Ready(Some(Ok(_)))) {
            window.on_result(self.window_full);
        }
    }

    fn poll_chunk_slot(
        &mut self,
        chunk_slot: &mut ChunkSlot,
        ctx: &mut Context<'_>,
    ) -> UpdateStatus {
        let mut updated = false;
        let waiting_part = chunk_slot.waiting_part_bytes();

        if let Some(mut slot) = chunk_slot.active.take() {
            updated |= self.poll_slot(&mut slot, waiting_part, ctx).updated();
            chunk_slot.active = Some(slot);
        }

        updated |= self.buffer_active_response(chunk_slot, ctx);

        if updated {
            UpdateStatus::Updated
        } else {
            UpdateStatus::NotUpdated
        }
    }

    #[instrument(skip_all, level="debug", fields(chunk_index = slot.data_range.chunk_index))]
    /// `waiting_part`: the size of a part of this chunk that waits in the window,
    /// if any. A new query of such a slot is an eager continuation.
    fn poll_slot(
        &mut self,
        slot: &mut Slot,
        waiting_part: Option<u64>,
        ctx: &mut Context<'_>,
    ) -> UpdateStatus {
        match &mut slot.state {
            RequestState::Pending(pending) => {
                match self.poll_pending_slot(&slot.data_range, pending, ctx) {
                    PendingSlotPoll::Updated(state) => {
                        slot.state = state;
                        UpdateStatus::Updated
                    }
                    PendingSlotPoll::NotUpdated => UpdateStatus::NotUpdated,
                }
            }
            _ => self.poll_deferred_slot(slot, waiting_part, ctx),
        }
    }

    fn poll_deferred_slot(
        &mut self,
        slot: &mut Slot,
        waiting_part: Option<u64>,
        ctx: &mut Context<'_>,
    ) -> UpdateStatus {
        let busy_since = match &mut slot.state {
            RequestState::NoWorkers => None,
            RequestState::Paused(state) => match state.timeout.as_mut().poll_unpin(ctx) {
                Poll::Pending => return UpdateStatus::NotUpdated,
                Poll::Ready(_) => None,
            },
            RequestState::Busy(state) => match state.retry.as_mut().poll_unpin(ctx) {
                Poll::Pending => return UpdateStatus::NotUpdated,
                Poll::Ready(_) => Some(state.since),
            },
            RequestState::OverBudget(retry) => match retry.as_mut().poll_unpin(ctx) {
                Poll::Pending => return UpdateStatus::NotUpdated,
                Poll::Ready(_) => None,
            },
            _ => return UpdateStatus::NotUpdated,
        };

        let reservation = match waiting_part {
            None => self.slot_reservation(),
            Some(part_bytes) => {
                let estimate = self.result_size_estimate().max(part_bytes);
                let Some(reservation) = self.claim_for_new_result(estimate, false) else {
                    let mut retry = Box::pin(tokio::time::sleep(BUSY_RETRY_INTERVAL));
                    let _ = retry.as_mut().poll_unpin(ctx);
                    slot.state = RequestState::OverBudget(retry);
                    return UpdateStatus::NotUpdated;
                };
                reservation
            }
        };
        match self.start_querying_chunk(slot.data_range.clone(), reservation, waiting_part, ctx) {
            Ok(s) => {
                *slot = s;
                UpdateStatus::Updated
            }
            Err(err) => {
                let (mut s, e) = *err;
                // The wait limit counts from the first refusal, not from this retry. It
                // is checked after one more try, so a client that did not poll for a
                // while does not end the slot without a look at the holders.
                if let (Some(since), RequestState::Busy(state)) = (busy_since, &mut s.state) {
                    if since.elapsed() >= BUSY_MAX_WAIT {
                        slot.state = RequestState::Done(Err(RequestError::Unavailable));
                        return UpdateStatus::Updated;
                    }
                    state.since = since;
                }
                *slot = s;
                self.last_error = Some(e.to_string());
                if matches!(slot.state, RequestState::NoWorkers | RequestState::Busy(_)) {
                    UpdateStatus::NotUpdated
                } else {
                    UpdateStatus::Updated
                }
            }
        }
    }

    fn poll_pending_slot(
        &mut self,
        data_range: &DataRange,
        pending: &mut PendingRequests,
        ctx: &mut Context<'_>,
    ) -> PendingSlotPoll {
        match self.poll_worker_requests(data_range, pending, ctx) {
            Ok(summary) => self.advance_pending_slot(data_range, pending, summary, ctx),
            Err(state) => PendingSlotPoll::Updated(state),
        }
    }

    fn poll_worker_requests(
        &mut self,
        data_range: &DataRange,
        pending: &mut PendingRequests,
        ctx: &mut Context<'_>,
    ) -> Result<PendingPollSummary, RequestState> {
        let mut summary = PendingPollSummary {
            not_started: 0,
            running: 0,
            newly_finished: 0,
        };

        for request in pending.requests.iter_mut() {
            self.poll_worker_request(data_range, request, &mut summary, ctx)?;
        }

        Ok(summary)
    }

    fn poll_worker_request(
        &mut self,
        data_range: &DataRange,
        request: &mut WorkerRequest,
        summary: &mut PendingPollSummary,
        ctx: &mut Context<'_>,
    ) -> Result<(), RequestState> {
        match request {
            WorkerRequest::NotStarted(_) => {
                summary.not_started += 1;
            }
            WorkerRequest::Finished(_) => {}
            WorkerRequest::Running(running) => {
                let Poll::Ready(response) = running.resp.poll_unpin(ctx) else {
                    summary.running += 1;
                    return Ok(());
                };
                summary.newly_finished += 1;

                // This is intentionally measured when the result has been polled, not when it's ready.
                // If the stream is consumed slower than generated, this duration may get
                // significantly higher than the response time.
                // This way the extra "follow up" queries won't be sent, saving on the number of queries.
                let duration = running.start_time.elapsed();
                self.timeouts.observe(duration);

                // The slot holds the result from here, and the next byte count sees it.
                let response = match response {
                    Ok((res, landed)) => {
                        self.taken_results.extend(landed);
                        res
                    }
                    Err(join_err) => {
                        tracing::error!(
                            "Worker query task failed in {}ms for {}: {}",
                            duration.as_millis(),
                            running.worker,
                            join_err,
                        );
                        return Err(RequestState::Done(Err(RequestError::Internal(format!(
                            "worker query task failed: {join_err}"
                        )))));
                    }
                };
                // Only what this layer rejects: the network reports its own, so
                // reporting every `Integrity` counted a bad signature twice.
                let response = match wrong_range(&response, &data_range.range) {
                    Some(reason) => {
                        tracing::warn!(
                            "Discarding invalid response for range {}-{} from worker {}: {}",
                            data_range.range.start(),
                            data_range.range.end(),
                            running.worker,
                            reason,
                        );
                        self.network.report_integrity_failure(running.worker);
                        Err(QueryError::Integrity(reason))
                    }
                    None => response,
                };

                if matches!(response, Err(QueryError::RateLimitExceeded)) {
                    if let Some(window) = self.window.as_mut() {
                        window.on_refusal(Instant::now());
                    }
                }

                if retriable(&response) {
                    tracing::debug!(
                        "Got retriable error in {}ms from {}: {}",
                        duration.as_millis(),
                        running.worker,
                        response.as_ref().unwrap_err().to_string(),
                    );
                    *request = WorkerRequest::Finished(FinishedWorkerRequest {
                        result: response,
                        worker: running.worker,
                    });
                } else {
                    // Work is over for this slot. All the remaining requests will be cancelled.
                    return Err(parse_response(
                        response,
                        &data_range.range,
                        running.worker,
                        duration,
                    ));
                }
            }
        }

        Ok(())
    }

    fn advance_pending_slot(
        &mut self,
        data_range: &DataRange,
        pending: &mut PendingRequests,
        mut summary: PendingPollSummary,
        ctx: &mut Context<'_>,
    ) -> PendingSlotPoll {
        let timed_out = pending.timeout.as_mut().poll(ctx).is_ready();
        let should_retry = summary.newly_finished > 0 || timed_out || summary.running == 0;

        if should_retry && summary.not_started == 0 && pending.spare_attempts > 0 {
            match self.lease_spare_worker(data_range, pending) {
                Ok(()) => summary.not_started = 1,
                Err(NoWorker::Backoff(until)) if pending.may_wait_for_pause(until) => {
                    // The workers pause for a short time: keep the spare attempt
                    // and ask again when the pause ends.
                    pending.wake_at(until, ctx);
                    return PendingSlotPoll::NotUpdated;
                }
                Err(NoWorker::Busy)
                    if summary.running == 0
                        && pending.may_wait_for_pause(Instant::now() + BUSY_RETRY_INTERVAL) =>
                {
                    // No attempt runs, and a holder frees a place when one of its
                    // queries ends: ask again soon instead of failing the slot.
                    pending.wake_at(Instant::now() + BUSY_RETRY_INTERVAL, ctx);
                    return PendingSlotPoll::NotUpdated;
                }
                Err(_) if summary.running > 0 && timed_out => {
                    // No free worker: the running attempt continues. Ask again after
                    // one more timeout, not at each poll.
                    pending.set_timeout(self.timeouts.current_timeout(), ctx);
                }
                Err(_) => {}
            }
        }

        if summary.running == 0 && summary.not_started == 0 {
            return PendingSlotPoll::Updated(Self::all_attempts_failed(pending));
        }

        if should_retry && summary.not_started > 0 {
            self.start_next_attempt(data_range, pending, timed_out, summary.running, ctx);
            return PendingSlotPoll::NotUpdated;
        }

        if should_retry {
            // The last query attempt timed out, wait for the rest to complete
            assert!(summary.running > 0);
        }

        PendingSlotPoll::NotUpdated
    }

    fn all_attempts_failed(pending: &mut PendingRequests) -> RequestState {
        let mut errors = Vec::with_capacity(pending.requests.len());
        let mut classes = Vec::with_capacity(pending.requests.len());
        for request in pending.requests.drain(..) {
            let WorkerRequest::Finished(f) = request else {
                unreachable!("all worker requests should be finished")
            };
            let error = f.result.unwrap_err();
            classes.push(error.exhaustion_class());
            // Format from the QueryError directly so every attempt is labeled with its
            // worker. Going through RequestError would drop the peer id for variants whose
            // Display is a fixed string (e.g. RateLimitExceeded, BaseBlockMismatch).
            errors.push(format!("worker {}: {}", f.worker, error));
        }
        // A class is claimed only when every attempt agrees; a mixed run stays
        // transient, and an empty one claims nothing.
        let unanimous = classes
            .first()
            .copied()
            .filter(|first| classes.iter().all(|c| c == first));
        let message = errors.join("; ");

        RequestState::Done(Err(match unanimous {
            Some(ExhaustionClass::Integrity) => {
                RequestError::Failure(format!("All query attempts failed: {message}"))
            }
            Some(ExhaustionClass::Capacity) => {
                tracing::debug!("All query attempts refused for capacity: {message}");
                RequestError::RateLimitExceeded
            }
            // RetriesExhausted prefixes the message itself.
            _ => RequestError::RetriesExhausted(message),
        }))
    }

    /// Leases the worker of a lazy retry.
    fn lease_spare_worker(
        &mut self,
        data_range: &DataRange,
        pending: &mut PendingRequests,
    ) -> Result<(), NoWorker> {
        let lease = self
            .network
            .find_worker(&self.request.dataset_id, *data_range.range.start())?;

        pending.spare_attempts -= 1;
        pending
            .requests
            .push(WorkerRequest::NotStarted(ReservedWorker {
                lease: Some(lease),
            }));
        Ok(())
    }

    fn start_next_attempt(
        &mut self,
        data_range: &DataRange,
        pending: &mut PendingRequests,
        timed_out: bool,
        running: usize,
        ctx: &mut Context<'_>,
    ) {
        if timed_out {
            tracing::trace!(
                "Request didn't complete in {}ms, sending one more query",
                pending.timeout_duration.as_millis()
            );
        }

        let reservation = pending.reservation.clone();
        for req in &mut pending.requests {
            if let WorkerRequest::NotStarted(worker) = req {
                let is_speculative = running > 0;
                let lease = worker
                    .lease
                    .take()
                    .expect("worker lease should only be used once");
                let request =
                    self.send_query(data_range, lease, is_speculative, reservation.clone());
                *req = WorkerRequest::Running(request);
                pending.set_timeout(self.timeouts.current_timeout(), ctx);
                break;
            }
        }
    }

    fn pop_response(
        &mut self,
        ctx: &mut Context<'_>,
    ) -> Poll<Option<Result<ResponseChunk, RequestError>>> {
        let Some(mut chunk_slot) = self.buffer.pop_front() else {
            return Poll::Ready(None);
        };

        if let Some(response) = chunk_slot.buffered.pop_front() {
            self.buffer_active_response(&mut chunk_slot, ctx);
            if !chunk_slot.is_empty() {
                self.buffer.push_front(chunk_slot);
            }
            return self.ready_response(response);
        }

        let Some(slot) = chunk_slot.active.take() else {
            return Poll::Pending;
        };

        let chunk_index = slot.data_range.chunk_index;
        let (result, read_range, next_slot) = match slot.state {
            RequestState::Done(result) => (Poll::Ready(Some(result)), slot.data_range.range, None),
            RequestState::NoWorkers => {
                // We don't know how long we'll have to wait, so give up immediately
                return Poll::Ready(Some(Err(RequestError::Unavailable)));
            }
            RequestState::Paused(ref s) => {
                // All workers are rate-limited, try to pause and continue streaming
                let duration = s.until.duration_since(Instant::now());
                if duration > MAX_IDLE_TIME {
                    metrics::report_stream_refused(RefusalReason::WorkersPaused);
                    return Poll::Ready(Some(Err(RequestError::BusyFor(duration))));
                } else {
                    // TODO: fix calculation in case we're polling the same paused slot multiple times
                    self.stats.throttled(duration);
                }
                chunk_slot.active = Some(slot);
                self.buffer.push_front(chunk_slot);
                return Poll::Pending;
            }
            RequestState::Pending(_) | RequestState::Busy(_) | RequestState::OverBudget(_) => {
                // The query is still running, or waits for a free worker or the budgets
                chunk_slot.active = Some(slot);
                self.buffer.push_front(chunk_slot);
                return Poll::Pending;
            }
            RequestState::Partial(partial) => {
                // Return the partial result and schedule the continuation query
                let (response, next_data_range) =
                    into_partial_continuation(slot.data_range, partial);
                let BufferedResponse {
                    result,
                    read_range,
                    chunk_index: _,
                } = response;
                let reservation = self.slot_reservation();
                let slot = match self.start_querying_chunk(next_data_range, reservation, None, ctx)
                {
                    Ok(slot) => slot,
                    Err(err) => {
                        let (slot, e) = *err;
                        tracing::debug!("Couldn't schedule continuation request: {e:?}");
                        slot
                    }
                };
                (Poll::Ready(Some(result)), read_range, Some(slot))
            }
        };

        if let Some(slot) = next_slot {
            chunk_slot.active = Some(slot);
            self.buffer.push_front(chunk_slot);
        }

        self.observe_response(chunk_index, &read_range, &result);
        result
    }

    fn ready_response(
        &mut self,
        response: BufferedResponse,
    ) -> Poll<Option<Result<ResponseChunk, RequestError>>> {
        let result = Poll::Ready(Some(response.result));
        self.observe_response(response.chunk_index, &response.read_range, &result);
        result
    }

    fn observe_response(
        &mut self,
        chunk_index: usize,
        read_range: &BlockRange,
        result: &Poll<Option<Result<ResponseChunk, RequestError>>>,
    ) {
        match result {
            Poll::Ready(Some(Ok(bytes))) => {
                self.stats
                    .sent_response_chunk(*read_range.end() - *read_range.start() + 1, bytes.len());
                tracing::trace!(
                    chunk_index,
                    "Writing response blocks {}-{} ({} bytes)",
                    *read_range.start(),
                    *read_range.end(),
                    bytes.len()
                );
            }
            // Once per stream, not once per failed chunk: both consumers — `spawn_stream`
            // and the test collector — stop at the first `Err`, so no later chunk's
            // refusal is ever surfaced.
            Poll::Ready(Some(Err(RequestError::RateLimitExceeded))) => {
                metrics::report_stream_refused(RefusalReason::WorkersRateLimited);
            }
            _ => {}
        }
    }

    fn buffer_active_response(
        &mut self,
        chunk_slot: &mut ChunkSlot,
        ctx: &mut Context<'_>,
    ) -> bool {
        let Some(slot) = chunk_slot.active.take() else {
            return false;
        };

        match slot.state {
            RequestState::Done(result)
                if chunk_slot
                    .can_buffer_terminal_response(self.request.max_stored_results_per_chunk) =>
            {
                chunk_slot.buffered.push_back(BufferedResponse {
                    chunk_index: slot.data_range.chunk_index,
                    read_range: slot.data_range.range,
                    result,
                });
                true
            }
            RequestState::Partial(partial)
                if chunk_slot.has_capacity_for_eager_continuation(
                    self.request.max_stored_results_per_chunk,
                ) =>
            {
                // Over a budget, the part stays in its slot. When the slot
                // reaches the front, `pop_response` hands the part out and
                // starts the continuation, so the stream still makes progress.
                // The window is out of `self` while slots are polled, so the part
                // itself is the floor of the estimate.
                let part_bytes = partial.data.len() as u64;
                let estimate = self.result_size_estimate().max(part_bytes);
                let Some(reservation) = self.claim_for_new_result(estimate, false) else {
                    chunk_slot.active = Some(Slot {
                        data_range: slot.data_range,
                        state: RequestState::Partial(partial),
                    });
                    return false;
                };
                let (response, next_data_range) =
                    into_partial_continuation(slot.data_range, partial);
                chunk_slot.buffered.push_back(response);
                let next_slot = match self.start_querying_chunk(
                    next_data_range,
                    reservation,
                    Some(part_bytes),
                    ctx,
                ) {
                    Ok(slot) => slot,
                    Err(err) => {
                        let (slot, e) = *err;
                        tracing::debug!("Couldn't schedule continuation request: {e:?}");
                        slot
                    }
                };
                chunk_slot.active = Some(next_slot);
                true
            }
            state => {
                chunk_slot.active = Some(Slot {
                    data_range: slot.data_range,
                    state,
                });
                false
            }
        }
    }

    fn try_fill_slots(&mut self, ctx: &mut Context<'_>) {
        if self.buffer.back().is_some_and(ChunkSlot::is_paused) {
            // Either the amount of compute units is low or the network is overloaded.
            // Don't send new queries until the existing ones complete.
            return;
        }
        let window_size = self.window_size();
        if let Some(window) = self.window.as_mut() {
            window.note_size(window_size);
        }
        let estimate = self.result_size_estimate();
        self.raise_reservations(estimate);
        while self.buffer.len() < window_size
            && self
                .request
                .max_chunks
                .is_none_or(|limit| self.buffer.total_size() < limit)
        {
            if self.past_age_limit() {
                break;
            }
            let Some(reservation) = self.claim_for_new_result(estimate, self.buffer.len() == 0)
            else {
                break;
            };
            let Some(chunk) = self.next_chunk.take() else {
                break;
            };
            let next_index = self.buffer.total_size();
            match self.start_querying_chunk(
                DataRange {
                    range: chunk.block_range(),
                    chunk,
                    chunk_index: next_index,
                },
                reservation,
                None,
                ctx,
            ) {
                Ok(slot) => {
                    let paused = slot.is_paused();
                    self.buffer.push_back(ChunkSlot::new(slot));
                    self.next_chunk = self.get_next_chunk(&chunk);
                    if paused {
                        break;
                    }
                }
                Err(err) => {
                    let (slot, e) = *err;
                    if !matches!(e, SendQueryError::NoWorkers | SendQueryError::Busy) {
                        tracing::debug!("Couldn't schedule request: {e:?}");
                    }
                    if self.buffer.len() == 0 {
                        // Couldn't schedule a new request with no ongoing requests
                        // Return the error immediately
                        let chunk_slot = ChunkSlot::new(slot);
                        self.stats
                            .observe_chunk_parts(chunk_slot.stored_result_count());
                        self.buffer.push_back(chunk_slot);
                        // The pushed slot now owns this chunk. If the stream survives
                        // (`pop_response` keeps busy slots and slots paused for less than
                        // MAX_IDLE_TIME alive), the slot is retried in place by
                        // `poll_deferred_slot`.
                        // Re-queueing the chunk into `next_chunk` as well would schedule
                        // a second slot for the same chunk once the backoff expires,
                        // duplicating the chunk's data in the response.
                        self.next_chunk = self.get_next_chunk(&chunk);
                    } else {
                        // A busy holder only stops the fill. The window keeps its size, so an
                        // adaptive stream never fills fewer slots than a fixed stream.
                        self.next_chunk = Some(chunk);
                    }
                    self.last_error = Some(e.to_string());
                    break;
                }
            }
        }
        self.window_full = self.buffer.len() >= window_size;
    }

    fn window_size(&self) -> usize {
        match &self.window {
            Some(window) => window.size(self.dataset_share.as_ref()),
            None => self.request.buffer_size,
        }
    }

    /// Claims the bytes of a query that adds a result to the window: a new chunk,
    /// or a continuation while its slot keeps the first part. `force`: claim even
    /// above the budgets, so a stream with an empty window makes progress.
    /// `None`: a budget is full.
    fn claim_for_new_result(&self, estimate: u64, force: bool) -> Option<Arc<SlotReservation>> {
        let Some(window) = &self.window else {
            return Some(self.buffered.no_reservation());
        };

        let over_stream_budget = self.buffered.committed() + estimate > window.stream_budget();
        if over_stream_budget && !force {
            metrics::report_fill_blocked(FillBlockedBy::StreamBudget);
            return None;
        }

        let reservation = self.buffered.claim(estimate, force);
        if reservation.is_none() {
            metrics::report_fill_blocked(FillBlockedBy::PodBudget);
        }
        reservation
    }

    /// The reservation of a query in a slot that the window already holds: a
    /// continuation after the client took the part, or a new try after a wait
    /// for workers. It adds no result to the window, so no budget applies.
    fn slot_reservation(&self) -> Arc<SlotReservation> {
        if self.window.is_none() {
            return self.buffered.no_reservation();
        }
        self.buffered
            .claim(self.result_size_estimate(), true)
            .expect("a forced claim always succeeds")
    }

    /// Prices the queries in flight with the current estimate, so queries that
    /// started before the stream knew a result size count against the budgets.
    fn raise_reservations(&self, estimate: u64) {
        if self.window.is_none() || estimate == 0 {
            return;
        }
        for chunk_slot in self.buffer.data() {
            if let Some(Slot {
                state: RequestState::Pending(pending),
                ..
            }) = &chunk_slot.active
            {
                pending.reservation.raise_to(estimate);
            }
        }
    }

    /// The bytes a result in flight will add: the larger of the mean delivered
    /// result and the mean result that waits in the window now.
    fn result_size_estimate(&self) -> u64 {
        if self.window.is_none() {
            return 0;
        }

        let delivered = self
            .stats
            .response_bytes
            .checked_div(self.stats.chunks_downloaded)
            .unwrap_or(0);
        let stored_slots = self
            .buffer
            .data()
            .iter()
            .filter(|slot| slot.stored_result_count() > 0)
            .count();
        let stored = self
            .buffered
            .held()
            .checked_div(stored_slots as u64)
            .unwrap_or(0);
        delivered.max(stored)
    }

    /// A paced stream starts no chunk past its deadline, the way `max_chunks`
    /// stops it: the chunks already started are sent, and the body is a whole
    /// encoding. The first chunk is exempt, so the stream is never empty
    /// (REQ-75, INV-25).
    fn past_age_limit(&mut self) -> bool {
        let Some(limit) = self.request.age_limit else {
            return false;
        };
        if self.buffer.total_size() == 0
            || self.next_chunk.is_none()
            || Instant::now() < limit.deadline
        {
            return false;
        }
        self.aged_out = Some(limit.state);
        true
    }

    fn get_next_chunk(&self, chunk: &DataChunk) -> Option<DataChunk> {
        let next_chunk = self.network.next_chunk(&self.request.dataset_id, chunk);

        if let Some(next_chunk) = &next_chunk {
            if self
                .request
                .query
                .last_block()
                .is_some_and(|last_block| last_block < next_chunk.first_block)
            {
                tracing::debug!("The end of the requested range reached");
                return None;
            }
        } else {
            tracing::debug!("No more chunks available");
        }
        next_chunk
    }

    fn observe_max_chunk_parts(&mut self) {
        let max_chunk_parts = self
            .buffer
            .data()
            .iter()
            .map(ChunkSlot::stored_result_count)
            .max()
            .unwrap_or_default();
        self.stats.observe_chunk_parts(max_chunk_parts);
    }

    /// `waiting_part`: as in [`Self::poll_slot`]. A pause that has already ended
    /// retries at once, and that retry checks the budgets too.
    fn start_querying_chunk(
        &mut self,
        range: DataRange,
        reservation: Arc<SlotReservation>,
        waiting_part: Option<u64>,
        ctx: &mut Context<'_>,
    ) -> Result<Slot, Box<(Slot, SendQueryError)>> {
        let block_range = self
            .request
            .query
            .intersect_with(&range.range)
            .expect("Chunk doesn't contain requested data");
        let data_range = range.with_range(block_range);

        let attempts = 1 + self.request.retries as usize;
        let (leased, spare) = if self.request.lazy_lease {
            (1, attempts - 1)
        } else {
            (attempts, 0)
        };
        match self.pre_lease_workers(&data_range, leased) {
            Ok(leases) => {
                let mut slot = Slot {
                    data_range,
                    state: RequestState::Pending(PendingRequests::new(
                        leases,
                        self.timeouts.current_timeout(),
                        spare,
                        reservation,
                    )),
                };
                self.poll_slot(&mut slot, waiting_part, ctx);
                Ok(slot)
            }
            Err(err @ SendQueryError::NoWorkers) => {
                let slot = Slot {
                    data_range,
                    state: RequestState::NoWorkers,
                };
                Err(Box::new((slot, err)))
            }
            Err(err @ SendQueryError::Busy) => {
                let mut slot = Slot {
                    data_range,
                    state: RequestState::Busy(BusyState::new(Instant::now())),
                };
                self.poll_slot(&mut slot, waiting_part, ctx);
                Err(Box::new((slot, err)))
            }
            Err(err @ SendQueryError::Backoff(until)) => {
                let mut slot = Slot {
                    data_range,
                    state: RequestState::Paused(PausedState::new(until)),
                };
                self.poll_slot(&mut slot, waiting_part, ctx);
                Err(Box::new((slot, err)))
            }
        }
    }

    /// Leases `count` distinct workers for the given range, releasing all on any failure.
    ///
    /// Note that if enough distinct workers can't be found, some duplicates may be returned
    /// leading to equal queries sent in parallel to the same worker. It's not a problem now,
    /// but can be improved in the future.
    fn pre_lease_workers(
        &mut self,
        range: &DataRange,
        count: usize,
    ) -> Result<Vec<WorkerLease>, SendQueryError> {
        let mut workers = Vec::with_capacity(count);
        for _ in 0..count {
            match self
                .network
                .find_worker(&self.request.dataset_id, *range.range.start())
            {
                Ok(w) => workers.push(w),
                Err(e) => {
                    return Err(match e {
                        NoWorker::AllUnavailable => SendQueryError::NoWorkers,
                        NoWorker::Busy => SendQueryError::Busy,
                        NoWorker::Backoff(until) => SendQueryError::Backoff(until),
                    });
                }
            }
        }
        Ok(workers)
    }

    /// Sends a query to an already-leased worker.
    fn send_query(
        &mut self,
        range: &DataRange,
        lease: WorkerLease,
        is_speculative: bool,
        reservation: Arc<SlotReservation>,
    ) -> RunningWorkerRequest {
        tracing::debug!(
            "Sending {}query for chunk {} ({}-{}) to worker {}",
            if is_speculative { "another " } else { "" },
            range.chunk_index,
            range.range.start(),
            range.range.end(),
            lease,
        );
        let query = if *range.range.start() == self.request.query.first_block() {
            self.request.query.to_string()
        } else {
            self.request.query.without_parent_hash()
        };
        let start_time = tokio::time::Instant::now();

        let priority = self.stream_index * self.priority_stride + range.chunk_index as u32;

        let worker = lease.worker();
        let fut = self
            .network
            .clone()
            .query_worker(
                lease,
                self.request.request_id.to_string(),
                ChunkId::new(self.request.dataset_id.clone(), range.chunk),
                range.range.clone(),
                query,
                self.request.query.engine(),
                self.request.compression,
                Some(priority),
            )
            .in_current_span();
        let lander = self.buffered.lander();
        let fut = async move {
            let result = fut.await;
            let landed = result
                .as_ref()
                .ok()
                .map(|success| lander.land(success.ok.data.len() as u64, &reservation));
            (result, landed)
        };

        self.stats.query_sent();
        RunningWorkerRequest {
            resp: tokio::spawn(fut),
            start_time,
            worker,
        }
    }
}

impl<N: StreamingNetwork> Drop for StreamController<N> {
    fn drop(&mut self) {
        let _enter = self.span.enter();
        self.stats.peak_buffered_bytes = self.buffered.peak();
        self.stats.peak_window = self.window.as_ref().map(AdaptiveWindow::peak);
        self.stats
            .write_summary(&self.request, self.last_error.take());
    }
}

impl<N: StreamingNetwork> futures::Stream for StreamController<N> {
    type Item = Result<ResponseChunk, RequestError>;

    fn poll_next(self: Pin<&mut Self>, ctx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Self::poll_next(Pin::into_inner(self), ctx)
    }
}

impl RequestState {
    fn debug_symbol(&self) -> char {
        match &self {
            RequestState::Pending(_) => '.',
            RequestState::Partial(_) => '+',
            RequestState::NoWorkers => '?',
            RequestState::Paused(_) => 'z',
            RequestState::Busy(_) => 'b',
            RequestState::OverBudget(_) => 'm',
            RequestState::Done(Ok(_)) => '#',
            RequestState::Done(Err(_)) => '!',
        }
    }
}

impl DataRange {
    fn with_range(self, range: BlockRange) -> Self {
        Self {
            range,
            chunk: self.chunk,
            chunk_index: self.chunk_index,
        }
    }
}

impl ChunkSlot {
    fn new(active: Slot) -> Self {
        Self {
            active: Some(active),
            buffered: VecDeque::new(),
        }
    }

    fn is_empty(&self) -> bool {
        self.active.is_none() && self.buffered.is_empty()
    }

    fn is_paused(&self) -> bool {
        self.active.as_ref().is_some_and(Slot::is_paused)
    }

    fn stored_result_count(&self) -> usize {
        self.buffered.len()
            + usize::from(
                self.active
                    .as_ref()
                    .is_some_and(|slot| slot.state.has_stored_response()),
            )
    }

    /// The mean size of the parts of this chunk that wait in the window.
    fn waiting_part_bytes(&self) -> Option<u64> {
        if self.buffered.is_empty() {
            return None;
        }
        let bytes: usize = self
            .buffered
            .iter()
            .map(|response| response.result.as_ref().map_or(0, |data| data.len()))
            .sum();
        Some(bytes as u64 / self.buffered.len() as u64)
    }

    fn stored_bytes(&self) -> u64 {
        let buffered: usize = self
            .buffered
            .iter()
            .map(|response| response.result.as_ref().map_or(0, |data| data.len()))
            .sum();
        let active = self
            .active
            .as_ref()
            .map_or(0, |slot| slot.state.stored_bytes());
        (buffered + active) as u64
    }

    fn can_buffer_terminal_response(&self, max_stored_results: usize) -> bool {
        self.buffered.len() < max_stored_results
    }

    // Starting a continuation can create one more ready result before the client drains this
    // chunk. Keep one slot in the cap for that active result, so the total stored results per
    // chunk (buffered responses plus active Partial/Done) stays within max_stored_results.
    fn has_capacity_for_eager_continuation(&self, max_stored_results: usize) -> bool {
        self.buffered.len() + 1 < max_stored_results
    }

    fn debug_symbol(&self) -> char {
        if !self.buffered.is_empty() && self.active.is_some() {
            '+'
        } else if let Some(response) = self.buffered.front() {
            if response.result.is_ok() {
                '#'
            } else {
                '!'
            }
        } else if let Some(active) = &self.active {
            active.state.debug_symbol()
        } else {
            '-'
        }
    }
}

impl Slot {
    fn is_paused(&self) -> bool {
        matches!(&self.state, RequestState::Paused(_))
    }
}

fn into_partial_continuation(
    data_range: DataRange,
    partial: PartialResult,
) -> (BufferedResponse, DataRange) {
    let PartialResult { data, next_range } = partial;
    let read_range = BlockRange::new(*data_range.range.start(), *next_range.start() - 1);
    let next_data_range = data_range.with_range(next_range);
    let response = BufferedResponse {
        chunk_index: next_data_range.chunk_index,
        read_range,
        result: Ok(data),
    };
    (response, next_data_range)
}

impl RequestState {
    fn has_stored_response(&self) -> bool {
        matches!(self, RequestState::Partial(_) | RequestState::Done(_))
    }

    fn stored_bytes(&self) -> usize {
        match self {
            RequestState::Done(Ok(data)) => data.len(),
            RequestState::Partial(partial) => partial.data.len(),
            _ => 0,
        }
    }
}

impl PausedState {
    fn new(until: Instant) -> Self {
        Self {
            until,
            timeout: Box::pin(tokio::time::sleep_until(until)),
        }
    }
}

impl PendingRequests {
    fn new(
        leases: impl IntoIterator<Item = WorkerLease>,
        timeout: Duration,
        spare_attempts: usize,
        reservation: Arc<SlotReservation>,
    ) -> Self {
        Self {
            requests: leases
                .into_iter()
                .map(|lease| {
                    let peer_id = lease.worker();
                    let result = WorkerRequest::NotStarted(ReservedWorker { lease: Some(lease) });
                    tracing::trace!("Reserved worker {}", peer_id);
                    result
                })
                .collect(),
            timeout: Box::pin(tokio::time::sleep(timeout)),
            timeout_duration: timeout,
            spare_attempts,
            reservation,
            pause_limit: None,
        }
    }

    fn set_timeout(&mut self, timeout: Duration, ctx: &mut Context<'_>) {
        self.timeout = Box::pin(tokio::time::sleep(timeout));
        self.timeout_duration = timeout;
        assert!(self.timeout.poll_unpin(ctx).is_pending()); // pass the context to wake
    }

    /// A lazy retry waits for paused workers for at most `MAX_IDLE_TIME` in
    /// total, the same bound as a stream that waits for a paused slot.
    fn may_wait_for_pause(&mut self, until: Instant) -> bool {
        let limit = *self
            .pause_limit
            .get_or_insert_with(|| Instant::now() + MAX_IDLE_TIME);
        until <= limit
    }

    fn wake_at(&mut self, until: Instant, ctx: &mut Context<'_>) {
        self.timeout = Box::pin(tokio::time::sleep_until(until));
        self.timeout_duration = until.saturating_duration_since(Instant::now());
        if self.timeout.poll_unpin(ctx).is_ready() {
            ctx.waker().wake_by_ref();
        }
    }
}

fn parse_response(
    response: QueryResult,
    range: &BlockRange,
    worker: PeerId,
    duration: Duration,
) -> RequestState {
    let s = match response {
        Ok(success) => success,
        Err(e) => {
            let error = RequestError::from_query_error(e, worker);
            tracing::debug!(
                "Got error in {}ms from {}: {}",
                duration.as_millis(),
                worker,
                error.to_string(),
            );
            return RequestState::Done(Err(error));
        }
    };
    let result = s.ok;

    let throughput = if s.transfer_time.is_zero() {
        0.0
    } else {
        (s.response_size as f64 / (1024.0 * 1024.0)) / s.transfer_time.as_secs_f64()
    };

    let last_block = result.last_block;

    let state = if last_block == *range.end() {
        RequestState::Done(Ok(result.data))
    } else if last_block < *range.start() {
        // Unreachable: `check_response_range` rejects this before the response
        // gets here. Kept because falling through would emit blocks below the
        // requested start (INV-21) instead of failing.
        RequestState::Done(Err(RequestError::Failure(format!(
            "worker {worker} returned last block {last_block} below the first queried block {}",
            range.start(),
        ))))
    } else {
        RequestState::Partial(PartialResult {
            data: result.data,
            next_range: BlockRange::new(last_block + 1, *range.end()),
        })
    };

    tracing::debug!(
        "Got result ({}) in {}ms from {}, {:.1} KB, ttfb={:.1?}, \
            transfer={:.1?}, throughput={throughput:.2} MB/s",
        short_code(&state),
        duration.as_millis(),
        worker,
        s.response_size as f64 / 1024.0,
        s.ttfb,
        s.transfer_time
    );

    state
}

/// Why a response falls outside the range this slot asked for, if it does.
///
/// The network rejects these at the source. This is the delivery boundary refusing to
/// emit them (INV-21) whatever a [`StreamingNetwork`] hands it — unreachable in
/// production, which is the point.
fn wrong_range(response: &QueryResult, range: &BlockRange) -> Option<String> {
    let last_block = response.as_ref().ok()?.ok.last_block;
    let bound = if last_block > *range.end() {
        format!("beyond the queried range end {}", range.end())
    } else if last_block < *range.start() {
        format!("below the first queried block {}", range.start())
    } else {
        return None;
    };
    Some(format!("worker returned last block {last_block} {bound}"))
}

fn retriable(result: &QueryResult) -> bool {
    match result {
        Ok(_) => false,
        Err(QueryError::BadRequest(_)) => false,
        Err(QueryError::Retriable(_)) => true,
        // Rerouted like a transient failure; only the exhaustion class differs.
        Err(QueryError::Integrity(_)) => true,
        Err(QueryError::Failure(_)) => false,
        Err(QueryError::RateLimitExceeded) => true,
        Err(QueryError::BaseBlockMismatch(_)) => false,
    }
}

fn short_code(result: &RequestState) -> &'static str {
    match result {
        RequestState::Done(Ok(_)) => "ok",
        // NoData is the one variant with no code: a 204 is not a failure.
        RequestState::Done(Err(RequestError::NoData)) => "no_data",
        RequestState::Done(Err(e)) => e.code().map_or("-", ErrorCode::as_str),
        RequestState::Partial(_) => "partial",
        RequestState::Pending(_)
        | RequestState::Paused(_)
        | RequestState::Busy(_)
        | RequestState::OverBudget(_)
        | RequestState::NoWorkers => "-",
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::*;

    fn test_chunk() -> DataChunk {
        DataChunk::from_str("0000000000/0000000100-0000000200-abcde").unwrap()
    }

    fn data_range(start: u64, end: u64) -> DataRange {
        DataRange {
            range: BlockRange::new(start, end),
            chunk: test_chunk(),
            chunk_index: 0,
        }
    }

    fn slot(state: RequestState) -> Slot {
        Slot {
            data_range: data_range(100, 199),
            state,
        }
    }

    fn partial_result(end: u64, last_returned: u64, data: &[u8]) -> PartialResult {
        PartialResult {
            data: data.to_vec().into(),
            next_range: BlockRange::new(last_returned + 1, end),
        }
    }

    fn buffered_response() -> BufferedResponse {
        BufferedResponse {
            chunk_index: 0,
            read_range: 100..=149,
            result: Ok(vec![1, 2, 3].into()),
        }
    }

    #[test]
    fn partial_slot_is_split_into_done_part_and_continuation_range() {
        let data_range = data_range(100, 200);
        let partial = partial_result(200, 120, b"first");

        let (response, continuation) = into_partial_continuation(data_range, partial);

        assert_eq!(response.read_range, BlockRange::new(100, 120));
        assert_eq!(response.chunk_index, 0);
        match response.result {
            Ok(data) => assert_eq!(data.as_ref(), b"first"),
            Err(_) => panic!("partial data should become an emit-ready response"),
        }
        assert_eq!(continuation.range, BlockRange::new(121, 200));
        assert_eq!(continuation.chunk, test_chunk());
        assert_eq!(continuation.chunk_index, 0);
    }

    #[test]
    fn chunk_slot_keeps_completed_response_before_active_continuation() {
        let (response, continuation) =
            into_partial_continuation(data_range(100, 200), partial_result(200, 120, b"first"));
        let mut chunk_slot = ChunkSlot {
            active: None,
            buffered: VecDeque::new(),
        };
        chunk_slot.buffered.push_back(response);
        chunk_slot.active = Some(Slot {
            data_range: continuation,
            state: RequestState::NoWorkers,
        });

        assert_eq!(chunk_slot.buffered.len(), 1);
        assert_eq!(
            chunk_slot.buffered.front().unwrap().read_range,
            BlockRange::new(100, 120)
        );
        assert_eq!(
            chunk_slot.active.as_ref().unwrap().data_range.range,
            BlockRange::new(121, 200)
        );
        assert!(matches!(
            chunk_slot.active.as_ref().unwrap().state,
            RequestState::NoWorkers
        ));
    }

    #[test]
    fn active_partial_counts_as_stored_result() {
        let chunk_slot = ChunkSlot {
            active: Some(slot(RequestState::Partial(PartialResult {
                data: vec![1].into(),
                next_range: 150..=199,
            }))),
            buffered: VecDeque::new(),
        };

        assert_eq!(chunk_slot.stored_result_count(), 1);
    }

    #[test]
    fn partial_continuation_requires_capacity_for_next_active_result() {
        let mut chunk_slot = ChunkSlot {
            active: Some(slot(RequestState::Partial(PartialResult {
                data: vec![1].into(),
                next_range: 150..=199,
            }))),
            buffered: VecDeque::new(),
        };

        assert!(!chunk_slot.has_capacity_for_eager_continuation(1));
        assert!(chunk_slot.has_capacity_for_eager_continuation(2));

        chunk_slot.buffered.push_back(buffered_response());

        assert!(!chunk_slot.has_capacity_for_eager_continuation(2));
    }

    #[test]
    fn terminal_response_can_use_last_capacity_slot() {
        let mut chunk_slot = ChunkSlot {
            active: Some(slot(RequestState::Done(Ok(vec![4, 5, 6].into())))),
            buffered: VecDeque::new(),
        };

        assert!(chunk_slot.can_buffer_terminal_response(1));

        chunk_slot.buffered.push_back(buffered_response());

        assert!(!chunk_slot.can_buffer_terminal_response(1));
    }

    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::{future::BoxFuture, StreamExt};

    use crate::network::QuerySuccess;
    use crate::types::{Compression, DatasetId, Engine, ParsedQuery, StreamRequest};

    /// A dataset of `chunk`, then `next` if set, whose workers are all in a
    /// backoff until `backoff_until`; afterwards every query succeeds and
    /// returns the queried range's full data.
    struct MockNetwork {
        chunk: DataChunk,
        next: Option<DataChunk>,
        backoff_until: Instant,
        queries_sent: AtomicUsize,
    }

    impl StreamingNetwork for MockNetwork {
        fn find_chunk(
            &self,
            _dataset: &DatasetId,
            _block: u64,
        ) -> Result<DataChunk, ChunkNotFound> {
            Ok(self.chunk)
        }

        fn next_chunk(&self, _dataset: &DatasetId, chunk: &DataChunk) -> Option<DataChunk> {
            self.next
                .filter(|next| next.first_block == chunk.last_block + 1)
        }

        fn find_worker(&self, _dataset: &DatasetId, _block: u64) -> Result<WorkerLease, NoWorker> {
            if Instant::now() < self.backoff_until {
                return Err(NoWorker::Backoff(self.backoff_until));
            }
            Ok(WorkerLease::for_tests(PeerId::random()))
        }

        fn query_worker(
            self: Arc<Self>,
            _lease: WorkerLease,
            _request_id: String,
            _chunk_id: ChunkId,
            block_range: BlockRange,
            _query: String,
            _engine: Engine,
            _compression: Compression,
            _priority: Option<u32>,
        ) -> BoxFuture<'static, QueryResult> {
            self.queries_sent.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                Ok(QuerySuccess {
                    ok: sqd_messages::QueryOk {
                        data: format!("data-{}-{}", block_range.start(), block_range.end())
                            .into_bytes()
                            .into(),
                        last_block: *block_range.end(),
                    },
                    ttfb: Duration::from_millis(1),
                    transfer_time: Duration::from_millis(1),
                    response_size: 10,
                })
            })
        }

        fn report_integrity_failure(&self, _worker: PeerId) {}
    }

    fn stream_request() -> StreamRequest {
        let query_json = r#"{
            "type": "evm",
            "fromBlock": 100,
            "toBlock": 150,
            "fields": {"block": {"number": true}},
            "includeAllBlocks": true
        }"#;
        StreamRequest {
            dataset_id: DatasetId::from_url("test-dataset"),
            dataset_name: "test-dataset".to_owned(),
            query: ParsedQuery::try_from(query_json.to_owned()).unwrap(),
            request_id: "test-request".to_owned(),
            buffer_size: 10,
            max_stored_results_per_chunk: 2,
            max_chunks: None,
            timeout_quantile: 0.5,
            retries: 1,
            compression: Compression::Gzip,
            skip_parent_hash_validation: false,
            age_limit: None,
            adaptive: None,
            lazy_lease: false,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_chunk_sharing_no_block_with_the_query_is_no_data() {
        for chunk in [
            DataChunk::new(0, 200, 299, "aaaaa").unwrap(), // portal: the gap resolved forward
            DataChunk::new(0, 0, 99, "aaaaa").unwrap(),    // legacy: the chunk before the gap
        ] {
            let network = Arc::new(MockNetwork {
                chunk,
                next: None,
                backoff_until: Instant::now(),
                queries_sent: AtomicUsize::new(0),
            });

            let result = StreamController::new(stream_request(), network, 0, 1);

            let Err(err) = result else {
                panic!("a range holding no data is not a stream ({chunk})");
            };
            assert!(matches!(err, RequestError::NoData), "{chunk}: got {err:?}");
        }
    }

    /// Regression test for the duplicated-response incident: a request whose
    /// first chunk hits a short worker backoff (all workers rate-limited)
    /// must still serve the chunk's data exactly once.
    ///
    /// Before the fix, the failed scheduling attempt left the chunk owned
    /// both by the error slot in the buffer (retried in place once the
    /// backoff expired) and by `next_chunk` (scheduled a second time by
    /// `try_fill_slots`), so the chunk's full data was queried and emitted
    /// twice within one stream.
    #[tokio::test(start_paused = true)]
    async fn chunk_hitting_short_backoff_is_served_exactly_once() {
        let network = Arc::new(MockNetwork {
            chunk: test_chunk(),
            next: None,
            backoff_until: Instant::now() + Duration::from_millis(100),
            queries_sent: AtomicUsize::new(0),
        });
        let mut controller =
            StreamController::new(stream_request(), network.clone(), 0, 1).unwrap();

        let mut responses = Vec::new();
        while let Some(item) = controller.next().await {
            responses.push(item.expect("stream should not fail"));
        }

        assert_eq!(
            responses,
            vec![b"data-100-150".to_vec()],
            "the chunk's data must be served exactly once",
        );
        assert_eq!(
            network.queries_sent.load(Ordering::SeqCst),
            1,
            "the chunk must be queried exactly once",
        );
    }

    /// A chunk assigned past the capped last block (the reported head) is left to the
    /// client's next request.
    #[tokio::test(start_paused = true)]
    async fn a_capped_stream_ignores_later_chunks() {
        let network = Arc::new(MockNetwork {
            chunk: test_chunk(),
            next: Some(DataChunk::new(0, 201, 300, "aaaaa").unwrap()),
            backoff_until: Instant::now(),
            queries_sent: AtomicUsize::new(0),
        });
        let mut request = stream_request();
        request.query =
            ParsedQuery::try_from(r#"{"type": "evm", "fromBlock": 100}"#.into()).unwrap();
        request.query.cap_last_block(200);

        let controller = StreamController::new(request, network, 0, 1).unwrap();
        let responses: Vec<_> = controller.map(Result::unwrap).collect().await;

        assert_eq!(responses, [b"data-100-200".to_vec()]);
    }

    /// REQ-75: past its deadline a paced stream starts no chunk after its
    /// first, ends whole, and is counted once; before it, nothing changes.
    #[tokio::test]
    async fn an_aged_stream_starts_no_chunk_after_its_first() {
        let run = |deadline: Instant, state: &'static str| {
            let network = Arc::new(MockNetwork {
                chunk: test_chunk(),
                next: Some(DataChunk::new(0, 201, 300, "aaaaa").unwrap()),
                backoff_until: Instant::now(),
                queries_sent: AtomicUsize::new(0),
            });
            let mut request = stream_request();
            request.query =
                ParsedQuery::try_from(r#"{"type": "evm", "fromBlock": 100}"#.into()).unwrap();
            request.query.cap_last_block(300);
            request.age_limit = Some(crate::types::AgeLimit { deadline, state });
            StreamController::new(request, network, 0, 1)
                .unwrap()
                .map(Result::unwrap)
                .collect::<Vec<_>>()
        };

        // A label of its own, so parallel tests cannot move the count.
        let aged = "test-aged";
        assert_eq!(
            run(Instant::now(), aged).await,
            [b"data-100-200".to_vec()],
            "the first chunk is exempt, the next is never started"
        );
        assert_eq!(metrics::aged_ends(aged), 1);

        let young = "test-young";
        assert_eq!(
            run(Instant::now() + Duration::from_secs(300), young).await,
            [b"data-100-200".to_vec(), b"data-201-300".to_vec()],
        );
        assert_eq!(metrics::aged_ends(young), 0);
    }

    // ------------------------------------------------------------------
    // Property-based tests: random scheduling adversity (worker backoffs,
    // partial responses, retriable failures) must never break the stream's
    // core invariants.
    // ------------------------------------------------------------------

    use std::collections::HashMap;
    use std::sync::atomic::AtomicI64;
    use std::sync::Mutex as StdMutex;

    use proptest::prelude::*;

    use crate::network::TestLeasePool;

    /// Scripted outcome of one `find_worker` call.
    #[derive(Debug, Clone)]
    enum FindWorkerEvent {
        Lease,
        /// Expires while the stream is still allowed to wait (< MAX_IDLE_TIME).
        ShortBackoff(u64),
        /// Longer than MAX_IDLE_TIME: the stream gives up with `BusyFor`.
        LongBackoff,
        /// No workers at all: the stream gives up with `Unavailable`.
        Unavailable,
        /// Every holder runs its query limit: the slot waits up to `BUSY_MAX_WAIT`.
        Busy,
    }

    /// Scripted outcome of one worker query.
    #[derive(Debug, Clone)]
    enum QueryEvent {
        Full,
        /// Serve only this percentage of the queried range, forcing a
        /// continuation request for the remainder.
        Partial(u8),
        /// Misbehave: report this many blocks beyond the queried range end.
        Overshoot(u64),
        /// Misbehave in the other direction: report this many blocks below the
        /// queried range start.
        Undershoot(u64),
        /// Serve the full range, but only after `ms` of (virtual) time. When
        /// this exceeds the request timeout the controller fires a speculative
        /// (hedged) query to another reserved worker while this one is still in
        /// flight — the only way to drive the `is_speculative` path, since every
        /// other event resolves instantly under the paused clock.
        Slow(u64),
        Retriable,
        RateLimited,
        /// Never respond. Only used by the cancellation test; including it in
        /// the random generator would (correctly) fail the liveness property,
        /// because a slot whose every attempt hangs waits forever — in
        /// production the transport read timeout, modeled here as `Retriable`,
        /// breaks that wait.
        Hang,
    }

    /// Decrements the live-query counter when the query future is dropped,
    /// whether it completed or was aborted.
    struct LiveQueryGuard(Arc<AtomicI64>);

    impl LiveQueryGuard {
        fn new(counter: &Arc<AtomicI64>) -> Self {
            counter.fetch_add(1, Ordering::SeqCst);
            Self(counter.clone())
        }
    }

    impl Drop for LiveQueryGuard {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// A network where every `find_worker` / `query_worker` call consumes the
    /// next scripted event; exhausted scripts default to success.
    struct ScriptedNetwork {
        chunks: Vec<DataChunk>,
        lease_pool: TestLeasePool,
        find_worker_script: StdMutex<VecDeque<FindWorkerEvent>>,
        query_script: StdMutex<VecDeque<QueryEvent>>,
        /// `(request_id, range)` of every in-range successful worker
        /// execution (rejected overshoots don't count: their data is never
        /// delivered, so re-executing their range is legal).
        ok_ranges: StdMutex<Vec<(String, (u64, u64))>>,
        /// Query futures currently alive (running or queued, not yet
        /// completed nor aborted).
        live_queries: Arc<AtomicI64>,
        /// Workers the controller reported as returning contract-violating data.
        integrity_failures: StdMutex<Vec<PeerId>>,
        /// The engine each query asked for, in send order.
        engines: StdMutex<Vec<Engine>>,
    }

    impl ScriptedNetwork {
        fn new(
            chunks: Vec<DataChunk>,
            find_worker_script: Vec<FindWorkerEvent>,
            query_script: Vec<QueryEvent>,
        ) -> Arc<Self> {
            Arc::new(Self {
                chunks,
                lease_pool: TestLeasePool::new(),
                find_worker_script: StdMutex::new(find_worker_script.into()),
                query_script: StdMutex::new(query_script.into()),
                ok_ranges: StdMutex::new(Vec::new()),
                live_queries: Arc::new(AtomicI64::new(0)),
                integrity_failures: StdMutex::new(Vec::new()),
                engines: StdMutex::new(Vec::new()),
            })
        }
    }

    impl StreamingNetwork for ScriptedNetwork {
        fn find_chunk(&self, _dataset: &DatasetId, block: u64) -> Result<DataChunk, ChunkNotFound> {
            if block < *self.chunks[0].block_range().start() {
                return Err(ChunkNotFound::BeforeFirst {
                    first_block: *self.chunks[0].block_range().start(),
                });
            }
            self.chunks
                .iter()
                .find(|c| c.block_range().contains(&block))
                .cloned()
                .ok_or(ChunkNotFound::AfterLast)
        }

        fn next_chunk(&self, _dataset: &DatasetId, chunk: &DataChunk) -> Option<DataChunk> {
            let pos = self.chunks.iter().position(|c| c == chunk)?;
            self.chunks.get(pos + 1).cloned()
        }

        fn find_worker(&self, _dataset: &DatasetId, _block: u64) -> Result<WorkerLease, NoWorker> {
            let event = self
                .find_worker_script
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(FindWorkerEvent::Lease);
            match event {
                FindWorkerEvent::Lease => Ok(self.lease_pool.lease(PeerId::random())),
                FindWorkerEvent::ShortBackoff(ms) => Err(NoWorker::Backoff(
                    Instant::now() + Duration::from_millis(ms),
                )),
                FindWorkerEvent::LongBackoff => Err(NoWorker::Backoff(
                    // Strictly past MAX_IDLE_TIME so the stream always gives up
                    // with `BusyFor`, however that threshold is tuned.
                    Instant::now() + MAX_IDLE_TIME + Duration::from_secs(1),
                )),
                FindWorkerEvent::Unavailable => Err(NoWorker::AllUnavailable),
                FindWorkerEvent::Busy => Err(NoWorker::Busy),
            }
        }

        fn query_worker(
            self: Arc<Self>,
            _lease: WorkerLease,
            request_id: String,
            _chunk_id: ChunkId,
            block_range: BlockRange,
            _query: String,
            engine: Engine,
            _compression: Compression,
            _priority: Option<u32>,
        ) -> BoxFuture<'static, QueryResult> {
            self.engines.lock().unwrap().push(engine);
            let event = self
                .query_script
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(QueryEvent::Full);
            let guard = LiveQueryGuard::new(&self.live_queries);
            Box::pin(async move {
                let _guard = guard;
                let (start, end) = (*block_range.start(), *block_range.end());
                let last = match event {
                    QueryEvent::Hang => {
                        futures::future::pending::<()>().await;
                        unreachable!("pending future never resolves")
                    }
                    QueryEvent::Retriable => {
                        return Err(QueryError::Retriable("scripted failure".to_owned()))
                    }
                    QueryEvent::RateLimited => return Err(QueryError::RateLimitExceeded),
                    QueryEvent::Full => end,
                    QueryEvent::Slow(ms) => {
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                        end
                    }
                    QueryEvent::Overshoot(extra) => end + extra,
                    QueryEvent::Undershoot(below) => start.saturating_sub(below.max(1)),
                    QueryEvent::Partial(_) if start == end => end,
                    QueryEvent::Partial(pct) => start + (end - start) * (pct as u64) / 100,
                };
                if (start..=end).contains(&last) {
                    self.ok_ranges
                        .lock()
                        .unwrap()
                        .push((request_id, (start, last)));
                }
                Ok(QuerySuccess {
                    ok: sqd_messages::QueryOk {
                        data: format!("{start}:{last}").into_bytes().into(),
                        last_block: last,
                    },
                    ttfb: Duration::from_millis(1),
                    transfer_time: Duration::from_millis(1),
                    response_size: 10,
                })
            })
        }

        fn report_integrity_failure(&self, worker: PeerId) {
            self.integrity_failures.lock().unwrap().push(worker);
        }
    }

    /// The block range requested by one of the concurrent streams.
    #[derive(Debug, Clone)]
    struct StreamSpec {
        from: u64,
        to: u64,
    }

    #[derive(Debug, Clone)]
    struct Scenario {
        n_chunks: usize,
        streams: Vec<StreamSpec>,
        find_worker_script: Vec<FindWorkerEvent>,
        query_script: Vec<QueryEvent>,
        buffer_size: usize,
        retries: u8,
        max_stored_results_per_chunk: usize,
        max_chunks: Option<usize>,
        window: WindowSpec,
    }

    /// The window mode of every stream in a scenario.
    #[derive(Debug, Clone, Default)]
    struct WindowSpec {
        /// (initial window, stream budget in bytes). The emissions are a few
        /// bytes each, so small budgets keep the budget checks busy.
        adaptive: Option<(usize, u64)>,
        lazy_lease: bool,
        /// Budget of the pod meter that the scenario's streams share.
        pod_budget: Option<u64>,
        dataset_max_slots: usize,
    }

    impl Scenario {
        const CHUNK_SIZE: u64 = 100;
        const FIRST_BLOCK: u64 = 100;

        fn dataset_last_block(&self) -> u64 {
            Self::FIRST_BLOCK + (self.n_chunks as u64) * Self::CHUNK_SIZE - 1
        }

        /// The last block a cleanly completed stream is expected to serve:
        /// the requested end, capped by the dataset end and by `max_chunks`.
        fn expected_end(&self, spec: &StreamSpec) -> u64 {
            let mut end = spec.to.min(self.dataset_last_block());
            if let Some(limit) = self.max_chunks {
                let first_chunk = (spec.from - Self::FIRST_BLOCK) / Self::CHUNK_SIZE;
                let limit_end =
                    Self::FIRST_BLOCK + (first_chunk + limit as u64) * Self::CHUNK_SIZE - 1;
                end = end.min(limit_end);
            }
            end
        }

        fn build_chunks(&self) -> Vec<DataChunk> {
            (0..self.n_chunks)
                .map(|i| {
                    let first = Self::FIRST_BLOCK + (i as u64) * Self::CHUNK_SIZE;
                    let last = first + Self::CHUNK_SIZE - 1;
                    DataChunk::from_str(&format!("{first:010}/{first:010}-{last:010}-abcde"))
                        .unwrap()
                })
                .collect()
        }

        fn request(&self, spec: &StreamSpec, stream_index: usize) -> StreamRequest {
            let query_json = format!(
                r#"{{
                    "type": "evm",
                    "fromBlock": {},
                    "toBlock": {},
                    "fields": {{"block": {{"number": true}}}},
                    "includeAllBlocks": true
                }}"#,
                spec.from, spec.to
            );
            StreamRequest {
                dataset_id: DatasetId::from_url("test-dataset"),
                dataset_name: "test-dataset".to_owned(),
                query: ParsedQuery::try_from(query_json).unwrap(),
                request_id: format!("stream-{stream_index}"),
                buffer_size: self.buffer_size,
                max_stored_results_per_chunk: self.max_stored_results_per_chunk,
                max_chunks: self.max_chunks,
                timeout_quantile: 0.5,
                retries: self.retries,
                compression: Compression::Gzip,
                skip_parent_hash_validation: false,
                age_limit: None,
                adaptive: self
                    .window
                    .adaptive
                    .map(
                        |(initial_window, stream_budget_bytes)| crate::types::AdaptiveParams {
                            initial_window,
                            stream_budget_bytes,
                            decrease_factor: 0.5,
                            dataset_max_slots: self.window.dataset_max_slots,
                        },
                    ),
                lazy_lease: self.window.lazy_lease,
            }
        }
    }

    fn scenario_strategy() -> impl Strategy<Value = Scenario> {
        let find_worker_event = prop_oneof![
            3 => Just(FindWorkerEvent::Lease),
            3 => (10u64..=300).prop_map(FindWorkerEvent::ShortBackoff),
            1 => Just(FindWorkerEvent::LongBackoff),
            1 => Just(FindWorkerEvent::Unavailable),
            1 => Just(FindWorkerEvent::Busy),
        ];
        let query_event = prop_oneof![
            4 => Just(QueryEvent::Full),
            2 => (10u8..=90).prop_map(QueryEvent::Partial),
            2 => (200u64..=2500).prop_map(QueryEvent::Slow),
            1 => (1u64..=20).prop_map(QueryEvent::Overshoot),
            1 => (1u64..=20).prop_map(QueryEvent::Undershoot),
            1 => Just(QueryEvent::Retriable),
            1 => Just(QueryEvent::RateLimited),
        ];
        (1usize..=4)
            .prop_flat_map(move |n_chunks| {
                let total_blocks = (n_chunks as u64) * Scenario::CHUNK_SIZE;
                (
                    Just(n_chunks),
                    prop::collection::vec((0..total_blocks, 0u64..300), 1..=3),
                    prop::collection::vec(find_worker_event.clone(), 0..6),
                    prop::collection::vec(query_event.clone(), 0..10),
                    1usize..=10,
                    0u8..=2,
                    1usize..=4,
                    prop::option::of(1usize..=4),
                    window_strategy(),
                )
            })
            .prop_map(
                |(
                    n_chunks,
                    streams,
                    fw,
                    q,
                    buffer_size,
                    retries,
                    max_stored,
                    max_chunks,
                    window,
                )| {
                    Scenario {
                        n_chunks,
                        streams: streams
                            .into_iter()
                            .map(|(offset, span)| StreamSpec {
                                from: Scenario::FIRST_BLOCK + offset,
                                to: Scenario::FIRST_BLOCK + offset + span,
                            })
                            .collect(),
                        find_worker_script: fw,
                        query_script: q,
                        buffer_size,
                        retries,
                        max_stored_results_per_chunk: max_stored,
                        max_chunks,
                        window,
                    }
                },
            )
    }

    fn window_strategy() -> impl Strategy<Value = WindowSpec> {
        (
            prop::option::of((1usize..=4, 1u64..=64)),
            any::<bool>(),
            prop::option::of(1u64..=64),
            0usize..=4,
        )
            .prop_map(
                |(adaptive, lazy_lease, pod_budget, dataset_max_slots)| WindowSpec {
                    adaptive,
                    lazy_lease,
                    pod_budget,
                    dataset_max_slots,
                },
            )
    }

    struct StreamOutcome {
        /// (first_block, last_block) of every response chunk, in emission order.
        emissions: Vec<(u64, u64)>,
        error: Option<String>,
        /// What the client is actually told. The message is prose and carries a random
        /// PeerId, so two runs differ whatever they were classified as — only the code
        /// distinguishes an integrity exhaustion from a transient one.
        code: Option<ErrorCode>,
    }

    struct ScenarioOutcome {
        streams: Vec<StreamOutcome>,
        timed_out: bool,
        ok_ranges: Vec<(String, (u64, u64))>,
        leases_outstanding: usize,
    }

    async fn collect_stream<N: StreamingNetwork>(
        request: StreamRequest,
        network: Arc<N>,
        stream_index: u32,
    ) -> StreamOutcome {
        let pod = Arc::new(PodBuffers::unmetered());
        let dataset_streams = Arc::new(crate::controller::budget::DatasetStreams::default());
        collect_stream_in(request, network, stream_index, pod, dataset_streams).await
    }

    async fn collect_stream_in<N: StreamingNetwork>(
        request: StreamRequest,
        network: Arc<N>,
        stream_index: u32,
        pod: Arc<PodBuffers>,
        dataset_streams: Arc<crate::controller::budget::DatasetStreams>,
    ) -> StreamOutcome {
        let share = request
            .adaptive
            .is_some()
            .then(|| dataset_streams.join(&request.dataset_id));
        let mut controller =
            StreamController::new_metered(request, network, stream_index, 1, pod, share).unwrap();
        let mut emissions = Vec::new();
        let mut error = None;
        let mut code = None;
        while let Some(item) = controller.next().await {
            match item {
                Ok(bytes) => {
                    let text = String::from_utf8(bytes.to_vec()).unwrap();
                    let (start, last) = text.split_once(':').unwrap();
                    emissions.push((start.parse().unwrap(), last.parse().unwrap()));
                }
                Err(e) => {
                    error = Some(e.to_string());
                    code = e.code();
                    break;
                }
            }
        }
        StreamOutcome {
            emissions,
            error,
            code,
        }
    }

    fn run_scenario(scenario: &Scenario) -> ScenarioOutcome {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        runtime.block_on(async {
            let network = ScriptedNetwork::new(
                scenario.build_chunks(),
                scenario.find_worker_script.clone(),
                scenario.query_script.clone(),
            );

            let pod = Arc::new(match scenario.window.pod_budget {
                Some(budget) => PodBuffers::new(budget),
                None => PodBuffers::unmetered(),
            });
            let dataset_streams = Arc::new(crate::controller::budget::DatasetStreams::default());
            let collect_all =
                futures::future::join_all(scenario.streams.iter().enumerate().map(|(i, spec)| {
                    collect_stream_in(
                        scenario.request(spec, i),
                        network.clone(),
                        i as u32,
                        pod.clone(),
                        dataset_streams.clone(),
                    )
                }));

            // Virtual-time deadline: liveness. A stream stuck without timers
            // would otherwise hang the auto-advancing paused clock forever.
            match tokio::time::timeout(Duration::from_secs(3600), collect_all).await {
                Ok(streams) => {
                    // The controllers are dropped; give the runtime a few
                    // turns to process the aborted query tasks so their
                    // leases get returned.
                    for _ in 0..8 {
                        tokio::task::yield_now().await;
                    }
                    ScenarioOutcome {
                        streams,
                        timed_out: false,
                        ok_ranges: network.ok_ranges.lock().unwrap().clone(),
                        leases_outstanding: network.lease_pool.outstanding(),
                    }
                }
                Err(_) => ScenarioOutcome {
                    streams: Vec::new(),
                    timed_out: true,
                    ok_ranges: network.ok_ranges.lock().unwrap().clone(),
                    leases_outstanding: network.lease_pool.outstanding(),
                },
            }
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 128, ..ProptestConfig::default() })]

        /// Whatever adversity the network throws at the controller(s) —
        /// backoffs, unavailability, partial / out-of-range / slow / failing
        /// worker responses, chunk limits, several streams sharing the network
        /// — every stream must emit a gapless, strictly increasing prefix of
        /// its requested range, fully covering it on clean completion;
        /// redundant successful execution of a range (via hedging) stays
        /// bounded by the reserved fan-out; and no worker lease may leak.
        #[test]
        fn stream_invariants_hold_under_scheduling_adversity(scenario in scenario_strategy()) {
            let outcome = run_scenario(&scenario);

            // Liveness: every stream terminates (with data or an error).
            prop_assert!(!outcome.timed_out, "streams did not terminate");

            for (i, (spec, stream)) in scenario.streams.iter().zip(&outcome.streams).enumerate() {
                // No duplicates, monotonically increasing, no gaps: each
                // emission continues exactly where the previous one ended.
                let mut expected_next = spec.from;
                let bound = scenario.expected_end(spec);
                for &(start, last) in &stream.emissions {
                    prop_assert_eq!(
                        start,
                        expected_next,
                        "stream {} emission must continue the stream exactly (emissions: {:?})",
                        i,
                        &stream.emissions
                    );
                    prop_assert!(last >= start, "emission range must not be inverted");
                    // Bounds respect, asserted on the error path too: a stream
                    // that overshoots and *then* fails would satisfy the
                    // completeness check below vacuously.
                    prop_assert!(
                        last <= bound,
                        "stream {} emitted block {} past its bound {} (emissions: {:?})",
                        i,
                        last,
                        bound,
                        &stream.emissions
                    );
                    expected_next = last + 1;
                }

                // Completeness: a stream that ended without an error must
                // have served the whole requested range (capped by the
                // dataset end and the max_chunks limit).
                //
                // Note what this cannot see: truncation is a legal outcome
                // (ADR-001), so a controller that gives up while it still had
                // reserved attempts left satisfies every assertion here. That
                // property is carried by the deterministic skip-and-retry tests
                // and by the CT-2 worker-fault matrix in `harness/`.
                if stream.error.is_none() {
                    prop_assert_eq!(
                        expected_next,
                        bound + 1,
                        "stream {} clean completion must cover the full range (emissions: {:?})",
                        i,
                        &stream.emissions
                    );
                }
            }

            // Bounded redundant execution. Hedging sends the *same* range to
            // more than one healthy worker at once (a speculative query races
            // an in-flight one — it is not a retry of a *failed* attempt), so a
            // range legitimately can be executed successfully more than once.
            // What must hold is that this redundancy stays bounded by the
            // reserved fan-out (`retries + 1`) and never runs away: the stream
            // reserves at most that many workers per range and enters the
            // query-sending phase for a range at most once. Single *delivery*
            // to the client is guaranteed separately by the no-duplicate /
            // gapless emission invariant above — the losing hedged responses
            // are discarded, never emitted.
            let max_executions = scenario.retries as usize + 1;
            let mut ok_count = HashMap::new();
            for executed in &outcome.ok_ranges {
                *ok_count.entry(executed).or_insert(0usize) += 1;
            }
            for (executed, count) in ok_count {
                prop_assert!(
                    count <= max_executions,
                    "{:?} was successfully executed {} times, over the hedging \
                     fan-out of {} (all: {:?})",
                    executed,
                    count,
                    max_executions,
                    &outcome.ok_ranges
                );
            }

            // No lease leaks: every worker slot taken is eventually returned.
            prop_assert_eq!(
                outcome.leases_outstanding,
                0,
                "worker leases leaked after all streams finished"
            );
        }
    }

    /// A wrong-range worker response — in either direction — must be rejected
    /// as an integrity failure: discarded and rerouted, not trusted, and not
    /// fatal to the stream on its own.
    #[test]
    fn wrong_range_response_is_rejected_as_integrity_failure() {
        let success = |last_block| {
            Ok(QuerySuccess {
                ok: sqd_messages::QueryOk {
                    data: b"data".to_vec().into(),
                    last_block,
                },
                ttfb: Duration::from_millis(1),
                transfer_time: Duration::from_millis(1),
                response_size: 4,
            })
        };
        let range = BlockRange::new(100, 150);

        for (last_block, case) in [(151, "overshoot"), (99, "undershoot")] {
            let reason = wrong_range(&success(last_block), &range);
            assert!(reason.is_some(), "{case} must be rejected");
            let rejected: QueryResult = Err(QueryError::Integrity(reason.unwrap()));
            assert!(retriable(&rejected), "{case} must be rerouted");
        }

        for last_block in [100, 125, 150] {
            assert!(
                wrong_range(&success(last_block), &range).is_none(),
                "in-range response {last_block} must pass through"
            );
        }

        // A failure the network already classified is not re-reported here.
        let from_network: QueryResult = Err(QueryError::Integrity("bad signature".into()));
        assert!(wrong_range(&from_network, &range).is_none());
    }

    /// Exhaustion class: transient failures report the data as temporarily
    /// unavailable, but attempts that all equivocate page instead (DC-1).
    #[tokio::test(start_paused = true)]
    async fn all_attempts_equivocating_pages_instead_of_reporting_an_outage() {
        let scenario = |query_script: Vec<QueryEvent>| Scenario {
            n_chunks: 1,
            streams: vec![StreamSpec { from: 100, to: 150 }],
            find_worker_script: Vec::new(),
            query_script,
            buffer_size: 10,
            retries: 1,
            max_stored_results_per_chunk: 1,
            max_chunks: None,
            window: WindowSpec::default(),
        };

        // Both reserved workers overshoot: integrity exhaustion.
        let all_bad = scenario(vec![QueryEvent::Overshoot(5), QueryEvent::Undershoot(5)]);
        let network = ScriptedNetwork::new(
            all_bad.build_chunks(),
            Vec::new(),
            all_bad.query_script.clone(),
        );
        let outcome =
            collect_stream(all_bad.request(&all_bad.streams[0], 0), network.clone(), 0).await;
        assert!(
            outcome.emissions.is_empty(),
            "equivocated data must never be delivered"
        );
        assert_eq!(
            network.integrity_failures.lock().unwrap().len(),
            2,
            "every discarded response must be counted against its worker"
        );
        assert_eq!(
            outcome.code,
            Some(ErrorCode::WorkerFailure),
            "an all-equivocating run is our bug to page on, not an outage to retry: {:?}",
            outcome.error
        );

        // One transient failure in the mix keeps the outcome transient.
        let mixed = scenario(vec![QueryEvent::Retriable, QueryEvent::Overshoot(5)]);
        let network =
            ScriptedNetwork::new(mixed.build_chunks(), Vec::new(), mixed.query_script.clone());
        let mixed_outcome =
            collect_stream(mixed.request(&mixed.streams[0], 0), network.clone(), 0).await;
        assert!(mixed_outcome.emissions.is_empty());
        assert_eq!(
            mixed_outcome.code,
            Some(ErrorCode::RetriesExhausted),
            "one transient attempt means a later retry can still succeed: {:?}",
            mixed_outcome.error
        );
    }

    /// A query with sets asks every worker for the dynamic engine (REQ-45).
    #[tokio::test(start_paused = true)]
    async fn a_query_with_sets_runs_on_the_dynamic_engine() {
        let scenario = Scenario {
            n_chunks: 2,
            streams: vec![StreamSpec { from: 100, to: 250 }],
            find_worker_script: Vec::new(),
            query_script: Vec::new(),
            buffer_size: 10,
            retries: 1,
            max_stored_results_per_chunk: 1,
            max_chunks: None,
            window: WindowSpec::default(),
        };
        let mut request = scenario.request(&scenario.streams[0], 0);
        request.query = ParsedQuery::try_from(
            r#"{"type": "evm", "fromBlock": 100, "toBlock": 250, "sets": {}}"#.to_owned(),
        )
        .unwrap();
        let network = ScriptedNetwork::new(scenario.build_chunks(), Vec::new(), Vec::new());

        let outcome = collect_stream(request, network.clone(), 0).await;

        assert_eq!(outcome.error, None);
        assert_eq!(*network.engines.lock().unwrap(), vec![Engine::Dynamic; 2]);
    }

    /// A refusal is counted once even when all read-ahead slots fail.
    #[tokio::test]
    async fn buffered_rate_limits_count_one_refused_stream() {
        let scenario = Scenario {
            n_chunks: 3,
            streams: vec![StreamSpec { from: 100, to: 399 }],
            find_worker_script: Vec::new(),
            query_script: vec![QueryEvent::RateLimited; 3],
            buffer_size: 3,
            retries: 0,
            max_stored_results_per_chunk: 1,
            max_chunks: None,
            window: WindowSpec::default(),
        };
        let network = ScriptedNetwork::new(
            scenario.build_chunks(),
            Vec::new(),
            scenario.query_script.clone(),
        );
        let before = metrics::refused_streams(RefusalReason::WorkersRateLimited);

        let outcome = collect_stream(scenario.request(&scenario.streams[0], 0), network, 0).await;

        assert_eq!(outcome.code, Some(ErrorCode::Overloaded));
        assert_eq!(
            metrics::refused_streams(RefusalReason::WorkersRateLimited),
            before + 1,
            "three buffered chunk failures still interrupt only one stream"
        );
    }

    /// The class is chosen here; every other taxonomy test starts from a `RequestError`
    /// that already exists. Capacity refusals used to land in `retries_exhausted`, so a
    /// rate-limited fleet answered a bare 503 — the 2026-07 storm's shape (ADR-012).
    #[tokio::test]
    async fn the_exhaustion_class_follows_what_every_attempt_agreed_on() {
        let exhaust = |errors: Vec<QueryError>| {
            let mut pending = PendingRequests::new(
                errors
                    .iter()
                    .map(|_| WorkerLease::for_tests(PeerId::random())),
                Duration::from_secs(1),
                0,
                StreamBytes::new(Arc::new(PodBuffers::unmetered())).no_reservation(),
            );
            pending.requests = errors
                .into_iter()
                .map(|e| {
                    WorkerRequest::Finished(FinishedWorkerRequest {
                        result: Err(e),
                        worker: PeerId::random(),
                    })
                })
                .collect();
            match StreamController::<ScriptedNetwork>::all_attempts_failed(&mut pending) {
                RequestState::Done(Err(e)) => e,
                _ => panic!("exhaustion must produce an error"),
            }
        };
        let integrity = || QueryError::Integrity("equivocated".into());
        let transient = || QueryError::Retriable("timed out".into());

        let cases = [
            (
                vec![QueryError::RateLimitExceeded, QueryError::RateLimitExceeded],
                ErrorCode::Overloaded,
                "capacity refusals",
            ),
            (
                vec![integrity(), integrity()],
                ErrorCode::WorkerFailure,
                "equivocation",
            ),
            (
                vec![transient(), transient()],
                ErrorCode::RetriesExhausted,
                "transient failures",
            ),
            // No class is claimed unless every attempt agrees on it.
            (
                vec![QueryError::RateLimitExceeded, transient()],
                ErrorCode::RetriesExhausted,
                "a mix with a transient attempt",
            ),
            (
                vec![QueryError::RateLimitExceeded, integrity()],
                ErrorCode::RetriesExhausted,
                "a mix of refusal and equivocation",
            ),
        ];

        for (errors, want, case) in cases {
            assert_eq!(exhaust(errors).code(), Some(want), "{case}");
        }

        // The hint INV-26 owes an overload has to survive to the wire.
        use axum::response::IntoResponse;
        let response = exhaust(vec![QueryError::RateLimitExceeded]).into_response();
        assert_eq!(response.status().as_u16(), 529);
        assert_eq!(response.headers()[axum::http::header::RETRY_AFTER], "1");
    }

    /// The undershoot half of the wrong-range contract: a worker reporting a
    /// last block below the queried start used to fail the whole stream.
    #[tokio::test(start_paused = true)]
    async fn undershooting_worker_response_is_skipped_and_retried() {
        let scenario = Scenario {
            n_chunks: 1,
            streams: vec![StreamSpec { from: 100, to: 150 }],
            find_worker_script: Vec::new(),
            query_script: vec![QueryEvent::Undershoot(10)],
            buffer_size: 10,
            retries: 1,
            max_stored_results_per_chunk: 1,
            max_chunks: None,
            window: WindowSpec::default(),
        };
        let network = ScriptedNetwork::new(
            scenario.build_chunks(),
            Vec::new(),
            scenario.query_script.clone(),
        );

        let outcome = collect_stream(
            scenario.request(&scenario.streams[0], 0),
            network.clone(),
            0,
        )
        .await;

        assert_eq!(
            outcome.error, None,
            "one bad worker must not fail the stream"
        );
        assert_eq!(
            outcome.emissions,
            vec![(100, 150)],
            "the range must be served exactly once by the retry"
        );
        assert_eq!(
            network.integrity_failures.lock().unwrap().len(),
            1,
            "the equivocating worker must be penalized"
        );
    }

    /// A single misbehaving worker must not fail the stream: its response is
    /// skipped and the range is served by the next reserved worker.
    #[tokio::test(start_paused = true)]
    async fn overshooting_worker_response_is_skipped_and_retried() {
        let scenario = Scenario {
            n_chunks: 1,
            streams: vec![StreamSpec { from: 100, to: 150 }],
            find_worker_script: Vec::new(),
            query_script: vec![QueryEvent::Overshoot(10)],
            buffer_size: 10,
            retries: 1,
            max_stored_results_per_chunk: 1,
            max_chunks: None,
            window: WindowSpec::default(),
        };
        let network = ScriptedNetwork::new(
            scenario.build_chunks(),
            Vec::new(),
            scenario.query_script.clone(),
        );

        let outcome = collect_stream(
            scenario.request(&scenario.streams[0], 0),
            network.clone(),
            0,
        )
        .await;

        assert_eq!(
            outcome.error, None,
            "one bad worker must not fail the stream"
        );
        assert_eq!(
            outcome.emissions,
            vec![(100, 150)],
            "the range must be served exactly once by the retry"
        );
    }

    /// Hedging (speculative queries) sends the *same* range to more than one
    /// healthy worker at once, so a range can be executed successfully more
    /// than once — that is by design, not a bug. What the stream must still
    /// guarantee is that the client is *delivered* the range exactly once; the
    /// losing hedged response is discarded, never emitted.
    ///
    /// Two workers are scripted to finish the same range at the same virtual
    /// instant: the first (non-speculative) query lasts 1500ms, longer than
    /// the 1000ms request timeout, so at t=1000 a speculative query is sent to
    /// the second reserved worker; sleeping 500ms, it also completes at t=1500.
    /// Both record an in-range success, so the range is executed twice.
    #[test]
    fn hedged_query_executes_twice_but_is_delivered_once() {
        let scenario = Scenario {
            n_chunks: 1,
            streams: vec![StreamSpec { from: 100, to: 199 }],
            find_worker_script: Vec::new(),
            query_script: vec![QueryEvent::Slow(1500), QueryEvent::Slow(500)],
            buffer_size: 1,
            retries: 1,
            max_stored_results_per_chunk: 1,
            max_chunks: None,
            window: WindowSpec::default(),
        };

        let outcome = run_scenario(&scenario);

        assert!(!outcome.timed_out, "stream must terminate");

        // The range was genuinely executed by *both* healthy workers.
        let executions = outcome
            .ok_ranges
            .iter()
            .filter(|entry| entry.0 == "stream-0" && entry.1 == (100, 199))
            .count();
        assert_eq!(
            executions, 2,
            "hedging should have executed the range on both workers (all: {:?})",
            outcome.ok_ranges
        );

        // Yet the client sees it exactly once, gapless and complete.
        assert_eq!(
            outcome.streams[0].error, None,
            "hedging must not fail the stream"
        );
        assert_eq!(
            outcome.streams[0].emissions,
            vec![(100, 199)],
            "the hedged range must be delivered exactly once"
        );

        // The aborted loser still returns its lease.
        assert_eq!(outcome.leases_outstanding, 0, "worker leases leaked");
    }

    /// Dropping the stream (client disconnect) must abort the in-flight
    /// worker queries and return their leases.
    #[tokio::test(start_paused = true)]
    async fn dropping_the_stream_aborts_in_flight_queries() {
        let scenario = Scenario {
            n_chunks: 2,
            streams: vec![StreamSpec { from: 100, to: 299 }],
            find_worker_script: Vec::new(),
            query_script: vec![QueryEvent::Hang; 8],
            buffer_size: 4,
            retries: 1,
            max_stored_results_per_chunk: 1,
            max_chunks: None,
            window: WindowSpec::default(),
        };
        let network = ScriptedNetwork::new(
            scenario.build_chunks(),
            Vec::new(),
            vec![QueryEvent::Hang; 8],
        );
        let mut controller = StreamController::new(
            scenario.request(&scenario.streams[0], 0),
            network.clone(),
            0,
            1,
        )
        .unwrap();

        // One poll is enough to schedule the chunk queries; they all hang.
        futures::future::poll_fn(|ctx| {
            let _ = Pin::new(&mut controller).poll_next(ctx);
            Poll::Ready(())
        })
        .await;
        assert!(
            network.live_queries.load(Ordering::SeqCst) > 0,
            "queries should be in flight"
        );

        drop(controller);
        // Aborts are processed by the runtime; give it a few turns.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }

        assert_eq!(
            network.live_queries.load(Ordering::SeqCst),
            0,
            "dropping the stream must abort all in-flight worker queries"
        );
        assert_eq!(
            network.lease_pool.outstanding(),
            0,
            "all worker leases must be returned"
        );
    }

    fn adaptive_scenario(n_chunks: usize, initial_window: usize, budget: u64) -> Scenario {
        let to = Scenario::FIRST_BLOCK + n_chunks as u64 * Scenario::CHUNK_SIZE - 1;
        Scenario {
            n_chunks,
            streams: vec![StreamSpec {
                from: Scenario::FIRST_BLOCK,
                to,
            }],
            find_worker_script: Vec::new(),
            query_script: Vec::new(),
            buffer_size: 50,
            retries: 1,
            max_stored_results_per_chunk: 2,
            max_chunks: None,
            window: WindowSpec {
                adaptive: Some((initial_window, budget)),
                ..WindowSpec::default()
            },
        }
    }

    /// A sparse stream: the client takes each result at once and waits for
    /// workers, so the window grows past its start and up to `buffer_size`.
    #[tokio::test(start_paused = true)]
    async fn an_adaptive_window_grows_while_the_client_waits() {
        let scenario = adaptive_scenario(200, 2, u64::MAX);
        let network = ScriptedNetwork::new(
            scenario.build_chunks(),
            Vec::new(),
            // Enough for the hedged retries too: an instant reply under paused
            // time makes a zero timeout.
            vec![QueryEvent::Slow(100); 1000],
        );
        let mut controller =
            StreamController::new(scenario.request(&scenario.streams[0], 0), network, 0, 1)
                .unwrap();

        let mut results = 0;
        while let Some(item) = controller.next().await {
            item.unwrap();
            results += 1;
        }

        assert_eq!(results, 200);
        assert_eq!(controller.window.as_ref().unwrap().peak(), 50);
    }

    /// A worker refusal shrinks the window, and it grows back one slot per
    /// round, so the stream stays below the window it reaches without refusals.
    #[tokio::test(start_paused = true)]
    async fn a_worker_refusal_shrinks_the_adaptive_window() {
        let scenario = adaptive_scenario(200, 2, u64::MAX);
        let mut queries = vec![QueryEvent::Slow(100); 10];
        queries.push(QueryEvent::RateLimited);
        queries.extend(vec![QueryEvent::Slow(100); 1000]);
        let network = ScriptedNetwork::new(scenario.build_chunks(), Vec::new(), queries);
        let mut controller =
            StreamController::new(scenario.request(&scenario.streams[0], 0), network, 0, 1)
                .unwrap();

        let mut results = 0;
        while let Some(item) = controller.next().await {
            item.unwrap();
            results += 1;
        }

        assert_eq!(results, 200);
        let peak = controller.window.as_ref().unwrap().peak();
        assert!(peak < 50, "the window reached {peak}, as with no refusal");
    }

    /// A stream that holds more result bytes than its budget starts a new
    /// chunk only when its window is empty, and still completes. The first
    /// fill knows no result size, so it uses the whole initial window.
    #[tokio::test(start_paused = true)]
    async fn the_stream_budget_limits_the_window_but_keeps_one_slot() {
        let scenario = adaptive_scenario(20, 10, 1);
        let network = ScriptedNetwork::new(scenario.build_chunks(), Vec::new(), Vec::new());
        let mut controller = StreamController::new(
            scenario.request(&scenario.streams[0], 0),
            network.clone(),
            0,
            1,
        )
        .unwrap();

        let mut results = 0;
        let mut max_slots_after_initial = 0;
        while let Some(item) = controller.next().await {
            item.unwrap();
            results += 1;
            // Let every query in flight finish before the client reads again.
            tokio::time::sleep(Duration::from_millis(10)).await;
            if results >= 10 {
                max_slots_after_initial = max_slots_after_initial.max(controller.buffer.len());
            }
        }

        assert_eq!(results, 20);
        assert_eq!(
            max_slots_after_initial, 1,
            "a stream above its budget must keep exactly one slot"
        );
    }

    /// The pod meter holds the bytes of results that arrived while the client
    /// did not read, then of the ready results, and gets them all back when
    /// the stream ends.
    #[tokio::test(start_paused = true)]
    async fn buffered_bytes_return_to_the_pod_when_the_stream_ends() {
        let scenario = adaptive_scenario(4, 4, u64::MAX);
        let network = ScriptedNetwork::new(scenario.build_chunks(), Vec::new(), Vec::new());
        let pod = Arc::new(PodBuffers::unmetered());
        let mut controller = StreamController::new_metered(
            scenario.request(&scenario.streams[0], 0),
            network.clone(),
            0,
            1,
            pod.clone(),
            None,
        )
        .unwrap();

        controller.next().await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            pod.bytes() > 0,
            "results of a stream that is not polled should be charged"
        );

        futures::future::poll_fn(|ctx| {
            let _ = Pin::new(&mut controller).poll_next(ctx);
            Poll::Ready(())
        })
        .await;
        assert!(
            pod.bytes() > 0,
            "ready results should be charged to the pod"
        );

        drop(controller);
        assert_eq!(pod.bytes(), 0);
    }

    /// With `lazy_lease`, a chunk holds no spare worker until its retry starts.
    /// The mock drops the lease of a started query, so only spare leases count.
    #[tokio::test(start_paused = true)]
    async fn a_lazy_lease_takes_the_retry_worker_only_on_retry() {
        for (lazy_lease, spare_leases) in [(false, 1), (true, 0)] {
            let mut scenario = adaptive_scenario(1, 1, u64::MAX);
            scenario.window.adaptive = None;
            scenario.window.lazy_lease = lazy_lease;
            let network = ScriptedNetwork::new(
                scenario.build_chunks(),
                Vec::new(),
                vec![QueryEvent::Slow(5000), QueryEvent::Full],
            );
            let mut controller = StreamController::new(
                scenario.request(&scenario.streams[0], 0),
                network.clone(),
                0,
                1,
            )
            .unwrap();

            futures::future::poll_fn(|ctx| {
                let _ = Pin::new(&mut controller).poll_next(ctx);
                Poll::Ready(())
            })
            .await;
            assert_eq!(
                network.lease_pool.outstanding(),
                spare_leases,
                "lazy_lease={lazy_lease}"
            );

            // The first attempt is slow: the timeout starts the retry, which wins.
            let data = controller.next().await.unwrap().unwrap();
            assert_eq!(data, b"100:199".to_vec(), "lazy_lease={lazy_lease}");
            assert_eq!(
                network.ok_ranges.lock().unwrap().len(),
                1,
                "the retry must answer before the slow attempt, lazy_lease={lazy_lease}"
            );

            drop(controller);
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            assert_eq!(network.lease_pool.outstanding(), 0);
        }
    }

    /// With `lazy_lease`, a failed first attempt waits for a busy holder instead
    /// of failing the slot at once.
    #[tokio::test(start_paused = true)]
    async fn a_lazy_retry_waits_for_a_busy_holder() {
        let mut scenario = adaptive_scenario(1, 1, u64::MAX);
        scenario.window.lazy_lease = true;
        let network = ScriptedNetwork::new(
            scenario.build_chunks(),
            vec![
                FindWorkerEvent::Lease,
                FindWorkerEvent::Busy,
                FindWorkerEvent::Busy,
                FindWorkerEvent::Lease,
            ],
            vec![QueryEvent::Retriable, QueryEvent::Full],
        );
        let mut controller =
            StreamController::new(scenario.request(&scenario.streams[0], 0), network, 0, 1)
                .unwrap();

        let data = controller.next().await.unwrap().unwrap();

        assert_eq!(data, b"100:199".to_vec());
    }

    /// With `lazy_lease` and no free worker for the retry, the slow attempt
    /// continues and the chunk is still served.
    #[tokio::test(start_paused = true)]
    async fn a_lazy_retry_with_no_free_worker_keeps_the_first_attempt() {
        let mut scenario = adaptive_scenario(1, 1, u64::MAX);
        scenario.window.adaptive = None;
        scenario.window.lazy_lease = true;
        let network = ScriptedNetwork::new(
            scenario.build_chunks(),
            vec![FindWorkerEvent::Lease, FindWorkerEvent::Unavailable],
            vec![QueryEvent::Slow(3000)],
        );
        let mut controller =
            StreamController::new(scenario.request(&scenario.streams[0], 0), network, 0, 1)
                .unwrap();

        let data = controller.next().await.unwrap().unwrap();
        assert_eq!(data, b"100:199".to_vec());
        assert!(controller.next().await.is_none());
    }

    /// While every holder runs its query limit, the stream waits and gets the
    /// chunk when a place frees. It does not fail at once.
    #[tokio::test(start_paused = true)]
    async fn a_stream_waits_for_a_busy_holder() {
        let mut scenario = adaptive_scenario(1, 1, u64::MAX);
        scenario.window.adaptive = None;
        let network = ScriptedNetwork::new(
            scenario.build_chunks(),
            vec![FindWorkerEvent::Busy; 10],
            vec![QueryEvent::Full],
        );
        let mut controller =
            StreamController::new(scenario.request(&scenario.streams[0], 0), network, 0, 1)
                .unwrap();

        let data = controller.next().await.unwrap().unwrap();

        assert_eq!(data, b"100:199".to_vec());
        assert!(controller.next().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_holder_does_not_shrink_the_adaptive_window() {
        let scenario = adaptive_scenario(40, 10, u64::MAX);
        // Each slot leases 2 workers (1 + retries), so the fill stops at the 4th slot.
        let mut leases = vec![FindWorkerEvent::Lease; 6];
        leases.push(FindWorkerEvent::Busy);
        let network = ScriptedNetwork::new(scenario.build_chunks(), leases, Vec::new());
        let mut controller =
            StreamController::new(scenario.request(&scenario.streams[0], 0), network, 0, 1)
                .unwrap();

        controller.next().await.unwrap().unwrap();

        let size = controller.window.as_ref().unwrap().size(None);
        assert!(
            size >= 10,
            "the window dropped to {size} after a busy holder"
        );
    }

    /// A holder that freed while the client did not poll is found by one more
    /// try before the wait limit applies.
    #[tokio::test(start_paused = true)]
    async fn a_busy_slot_tries_once_more_before_it_gives_up() {
        let mut scenario = adaptive_scenario(1, 1, u64::MAX);
        scenario.window.adaptive = None;
        let network = ScriptedNetwork::new(
            scenario.build_chunks(),
            vec![FindWorkerEvent::Busy],
            vec![QueryEvent::Full],
        );
        let mut controller =
            StreamController::new(scenario.request(&scenario.streams[0], 0), network, 0, 1)
                .unwrap();
        let mut results = Vec::new();
        poll_once(&mut controller, &mut results).await;

        tokio::time::sleep(BUSY_MAX_WAIT * 2).await;
        let data = controller.next().await.unwrap().unwrap();

        assert_eq!(data, b"100:199".to_vec());
    }

    /// Holders that stay busy past `BUSY_MAX_WAIT` end the stream with `Unavailable`.
    #[tokio::test(start_paused = true)]
    async fn a_stream_gives_up_when_holders_stay_busy() {
        let mut scenario = adaptive_scenario(1, 1, u64::MAX);
        scenario.window.adaptive = None;
        let network = ScriptedNetwork::new(
            scenario.build_chunks(),
            vec![FindWorkerEvent::Busy; 200],
            vec![QueryEvent::Full],
        );
        let mut controller =
            StreamController::new(scenario.request(&scenario.streams[0], 0), network, 0, 1)
                .unwrap();
        let start = Instant::now();

        let result = controller.next().await.unwrap();

        assert!(matches!(result, Err(RequestError::Unavailable)));
        assert!(start.elapsed() >= BUSY_MAX_WAIT);
        assert!(start.elapsed() < BUSY_MAX_WAIT + Duration::from_secs(1));
    }

    /// Once result sizes are known, an adaptive stream reserves pod bytes for
    /// its queries in flight, so other streams see them before they land.
    #[tokio::test(start_paused = true)]
    async fn queries_in_flight_reserve_pod_bytes() {
        let scenario = adaptive_scenario(8, 4, u64::MAX);
        let mut queries = vec![QueryEvent::Full];
        queries.extend(vec![QueryEvent::Slow(5000); 20]);
        let network = ScriptedNetwork::new(scenario.build_chunks(), Vec::new(), queries);
        let pod = Arc::new(PodBuffers::new(0));
        let mut controller = StreamController::new_metered(
            scenario.request(&scenario.streams[0], 0),
            network.clone(),
            0,
            1,
            pod.clone(),
            None,
        )
        .unwrap();

        let first = controller.next().await.unwrap().unwrap();
        let running = controller
            .buffer
            .data()
            .iter()
            .filter(|chunk_slot| {
                matches!(
                    chunk_slot.active,
                    Some(Slot {
                        state: RequestState::Pending(_),
                        ..
                    })
                )
            })
            .count();
        assert!(running > 3, "the first fill and the refill both run");
        assert_eq!(
            pod.reserved(),
            running as u64 * first.len() as u64,
            "queries of the first fill are priced once the size is known"
        );

        // The queries land while the client does not read: each landed result
        // releases its own reservation, and nothing writes it back.
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(pod.reserved(), 0);
        assert!(pod.bytes() > 0);

        drop(controller);
        assert_eq!(pod.reserved(), 0);
        assert_eq!(pod.bytes(), 0);
    }

    /// A continuation claims its own reservation while its slot holds the
    /// first part.
    #[tokio::test(start_paused = true)]
    async fn a_continuation_reserves_pod_bytes() {
        let scenario = adaptive_scenario(2, 1, u64::MAX);
        let network = ScriptedNetwork::new(
            scenario.build_chunks(),
            Vec::new(),
            vec![
                QueryEvent::Full,
                QueryEvent::Partial(50),
                QueryEvent::Slow(5000),
            ],
        );
        let pod = Arc::new(PodBuffers::new(0));
        let mut controller = StreamController::new_metered(
            scenario.request(&scenario.streams[0], 0),
            network.clone(),
            0,
            1,
            pod.clone(),
            None,
        )
        .unwrap();

        controller.next().await.unwrap().unwrap();
        let first_part = controller.next().await.unwrap().unwrap();
        assert_eq!(first_part, b"200:249".to_vec());
        assert!(
            pod.reserved() > 0,
            "the continuation in flight should reserve pod bytes"
        );
    }

    /// With `lazy_lease`, a retry that meets a short worker pause waits for
    /// the pause to end instead of failing the chunk.
    #[tokio::test(start_paused = true)]
    async fn a_lazy_retry_waits_for_a_short_worker_pause() {
        let mut scenario = adaptive_scenario(1, 1, u64::MAX);
        scenario.window.adaptive = None;
        scenario.window.lazy_lease = true;
        let network = ScriptedNetwork::new(
            scenario.build_chunks(),
            vec![FindWorkerEvent::Lease, FindWorkerEvent::ShortBackoff(300)],
            vec![QueryEvent::Retriable, QueryEvent::Full],
        );
        let mut controller =
            StreamController::new(scenario.request(&scenario.streams[0], 0), network, 0, 1)
                .unwrap();

        let data = controller.next().await.unwrap().unwrap();
        assert_eq!(data, b"100:199".to_vec());
        assert!(controller.next().await.is_none());
    }

    /// A pause past the wait bound still fails the chunk, as before.
    #[tokio::test(start_paused = true)]
    async fn a_lazy_retry_does_not_wait_for_a_long_worker_pause() {
        let mut scenario = adaptive_scenario(1, 1, u64::MAX);
        scenario.window.adaptive = None;
        scenario.window.lazy_lease = true;
        let network = ScriptedNetwork::new(
            scenario.build_chunks(),
            vec![FindWorkerEvent::Lease, FindWorkerEvent::LongBackoff],
            vec![QueryEvent::Retriable, QueryEvent::Full],
        );
        let mut controller =
            StreamController::new(scenario.request(&scenario.streams[0], 0), network, 0, 1)
                .unwrap();

        assert!(controller.next().await.unwrap().is_err());
    }

    /// Polls the stream once and keeps what it hands out.
    async fn poll_once(controller: &mut StreamController<ScriptedNetwork>, out: &mut Vec<Vec<u8>>) {
        futures::future::poll_fn(|ctx| {
            if let Poll::Ready(Some(item)) = Pin::new(&mut *controller).poll_next(ctx) {
                out.push(item.unwrap().to_vec());
            }
            Poll::Ready(())
        })
        .await;
    }

    /// Before any result reaches the client, the estimate knows no size, so the
    /// part itself prices the eager continuation. Parts are 7 bytes: one part
    /// fits the 10-byte budget, and a continuation of the same size does not.
    #[tokio::test(start_paused = true)]
    async fn the_part_prices_an_eager_continuation_before_any_delivery() {
        let scenario = adaptive_scenario(2, 2, 10);
        let network = ScriptedNetwork::new(
            scenario.build_chunks(),
            Vec::new(),
            vec![QueryEvent::Slow(1000), QueryEvent::Partial(50)],
        );
        let mut controller = StreamController::new(
            scenario.request(&scenario.streams[0], 0),
            network.clone(),
            0,
            1,
        )
        .unwrap();

        let mut results = Vec::new();
        poll_once(&mut controller, &mut results).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        poll_once(&mut controller, &mut results).await;
        tokio::time::sleep(Duration::from_millis(100)).await;

        let continued = network
            .ok_ranges
            .lock()
            .unwrap()
            .iter()
            .any(|(_, range)| *range == (250, 299));
        assert!(!continued, "the continuation started above the budget");
    }

    /// A continuation that waited for a busy holder checks both budgets again
    /// before it starts, while its first part still waits in the window.
    #[tokio::test(start_paused = true)]
    async fn a_deferred_eager_continuation_rechecks_the_budget() {
        // Each part is 7 bytes: the first claim fits 15 bytes, and the claim after
        // the head lands does not.
        let scenario = adaptive_scenario(2, 2, 15);
        let mut leases = vec![FindWorkerEvent::Lease; 4];
        leases.extend(vec![FindWorkerEvent::Busy; 30]);
        let network = ScriptedNetwork::new(
            scenario.build_chunks(),
            leases,
            vec![QueryEvent::Slow(1000), QueryEvent::Partial(50)],
        );
        let mut controller = StreamController::new(
            scenario.request(&scenario.streams[0], 0),
            network.clone(),
            0,
            1,
        )
        .unwrap();

        let mut results = Vec::new();
        for _ in 0..40 {
            poll_once(&mut controller, &mut results).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let continued = network
            .ok_ranges
            .lock()
            .unwrap()
            .iter()
            .any(|(_, range)| *range == (250, 299));
        assert!(!continued, "the continuation started above the budget");

        while let Some(item) = controller.next().await {
            results.push(item.unwrap().to_vec());
        }
        assert_eq!(results.concat(), b"100:199200:249250:299".to_vec());
    }

    /// A continuation that waits for the budgets has no time limit: a client
    /// that does not read for longer than `BUSY_MAX_WAIT` still gets every block.
    #[tokio::test(start_paused = true)]
    async fn a_budget_wait_survives_a_client_that_does_not_read() {
        // Each part is 7 bytes. The first eager claim fits 15 bytes. Once the
        // third chunk lands, the claim does not fit until the client reads.
        let scenario = adaptive_scenario(3, 3, 15);
        let mut leases = vec![FindWorkerEvent::Lease; 6];
        leases.extend(vec![FindWorkerEvent::Busy; 10]);
        let network = ScriptedNetwork::new(
            scenario.build_chunks(),
            leases,
            vec![
                QueryEvent::Slow(20_000),
                QueryEvent::Partial(50),
                QueryEvent::Slow(500),
            ],
        );
        let mut controller =
            StreamController::new(scenario.request(&scenario.streams[0], 0), network, 0, 1)
                .unwrap();

        let mut results = Vec::new();
        for _ in 0..10 {
            poll_once(&mut controller, &mut results).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tokio::time::sleep(BUSY_MAX_WAIT * 2).await;
        while let Some(item) = controller.next().await {
            results.push(item.unwrap().to_vec());
        }

        assert_eq!(results.concat(), b"100:199200:249250:299300:399".to_vec());
    }

    /// Over its budget, a later slot keeps its first part and starts no eager
    /// continuation. The stream still completes: the continuation starts when
    /// the client takes the part.
    #[tokio::test(start_paused = true)]
    async fn an_eager_continuation_waits_for_the_budget() {
        let scenario = adaptive_scenario(3, 3, 1);
        let network = ScriptedNetwork::new(
            scenario.build_chunks(),
            Vec::new(),
            vec![
                QueryEvent::Slow(1000),
                QueryEvent::Partial(50),
                QueryEvent::Full,
            ],
        );
        let mut controller = StreamController::new(
            scenario.request(&scenario.streams[0], 0),
            network.clone(),
            0,
            1,
        )
        .unwrap();

        futures::future::poll_fn(|ctx| {
            let _ = Pin::new(&mut controller).poll_next(ctx);
            Poll::Ready(())
        })
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        futures::future::poll_fn(|ctx| {
            let _ = Pin::new(&mut controller).poll_next(ctx);
            Poll::Ready(())
        })
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let continued = network
            .ok_ranges
            .lock()
            .unwrap()
            .iter()
            .any(|(_, range)| *range == (250, 299));
        assert!(!continued, "no eager continuation above the budget");

        let mut results = Vec::new();
        while let Some(item) = controller.next().await {
            results.push(item.unwrap());
        }
        assert_eq!(
            results,
            [
                b"100:199".to_vec(),
                b"200:249".to_vec(),
                b"250:299".to_vec(),
                b"300:399".to_vec()
            ]
        );
    }
}
