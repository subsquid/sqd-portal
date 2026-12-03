use serde::{Deserialize, Serialize};
use std::{collections::HashMap, time::Duration};
use tokio::time::Instant;

use sqd_contract_client::PeerId;

use crate::metrics;

pub type Priority = (PriorityGroup, u8, i64);

/// A worker in `Cooldown` failed recently but stays a last resort (ADR-004).
/// It ranks above `Backoff`, because a backed-off worker refuses for certain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub enum PriorityGroup {
    Best = 0,
    Cooldown = 1,
    Backoff = 2,
    Unavailable = 3,
}

/// The first penalty of a worker. It doubles on each repeat, up to the configured window.
const FIRST_COOLDOWN: Duration = Duration::from_secs(10);

#[derive(Debug)]
pub enum NoWorker {
    /// No worker holds the chunk.
    AllUnavailable,
    /// Every holder runs its query limit. A query place frees when one of them ends.
    Busy,
    Backoff(Instant),
}

#[derive(Debug, Clone)]
pub struct WorkersPool {
    config: PrioritiesConfig,
    workers: HashMap<PeerId, WorkerStats>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct PrioritiesConfig {
    pub max_queries_per_worker: u8,
    pub window_errors_secs: u32,
    pub window_timeouts_secs: u32,
}

impl Default for PrioritiesConfig {
    fn default() -> Self {
        Self {
            max_queries_per_worker: 1,
            window_errors_secs: 30,
            // Timeouts are especially painful because they cause a 60s delay.
            window_timeouts_secs: 300,
        }
    }
}

#[derive(Debug, Clone)]
struct WorkerStats {
    running_queries: u8,
    paused_until: Option<Instant>,
    last_throughput: Option<f64>,
    server_errors: Cooldown,
    timeouts: Cooldown,
}

impl WorkerStats {
    fn new(config: &PrioritiesConfig) -> Self {
        Self {
            running_queries: 0,
            paused_until: None,
            last_throughput: None,
            server_errors: Cooldown::new(config.window_errors_secs),
            timeouts: Cooldown::new(config.window_timeouts_secs),
        }
    }
}

impl WorkersPool {
    pub fn new(config: PrioritiesConfig) -> Self {
        Self {
            config,
            workers: HashMap::new(),
        }
    }

    pub fn pick(&mut self, workers: impl IntoIterator<Item = PeerId>) -> Result<PeerId, NoWorker> {
        let now = Instant::now();
        let candidates: Vec<(PeerId, Priority)> = workers
            .into_iter()
            .map(|peer_id| {
                let priority = self
                    .workers
                    .get(&peer_id)
                    .map_or_else(Self::default_priority, |stats| self.priority(stats, now));
                (peer_id, priority)
            })
            .collect();
        let (worker, best_priority) = candidates
            .iter()
            .copied()
            .min_by_key(|&(_, priority)| priority)
            .ok_or(NoWorker::AllUnavailable)?;

        tracing::trace!(
            "Picked worker {:?} with priority {:?}",
            worker,
            best_priority
        );
        metrics::report_worker_picked(&worker, &format!("{:?}", best_priority.0));

        match best_priority.0 {
            PriorityGroup::Unavailable => Err(NoWorker::Busy),
            PriorityGroup::Best | PriorityGroup::Cooldown => {
                self.lease(worker);
                Ok(worker)
            }
            PriorityGroup::Backoff => {
                // A holder at its query limit frees a place when one query ends, which
                // is usually sooner than a backoff ends, so wait for it as busy.
                let any_busy = candidates
                    .iter()
                    .any(|(_, priority)| priority.0 == PriorityGroup::Unavailable);
                if any_busy {
                    return Err(NoWorker::Busy);
                }

                let until = self
                    .workers
                    .get(&worker)
                    .and_then(|s| s.paused_until)
                    .unwrap_or_else(Instant::now);
                Err(NoWorker::Backoff(until))
            }
        }
    }

    pub fn get_priorities(
        &self,
        workers: impl IntoIterator<Item = PeerId>,
    ) -> Vec<(PeerId, Priority)> {
        let now = Instant::now();
        let default_priority = Self::default_priority();
        let mut v: Vec<_> = workers
            .into_iter()
            .map(|peer_id| {
                (
                    peer_id,
                    self.workers
                        .get(&peer_id)
                        .map_or(default_priority, |stats| self.priority(stats, now)),
                )
            })
            .collect();
        v.sort();
        v
    }

    pub fn lease(&mut self, worker: PeerId) {
        self.modify(worker, |stats| {
            stats.running_queries += 1;
        });
    }

    pub fn unlease(&mut self, worker: PeerId) {
        self.modify(worker, |stats| {
            // Normally, this should never underflow because unleasing the worker
            // requires that it had been leased before. In case of a bug,
            // an underflow should happen in the release mode.
            stats.running_queries -= 1;
        });
    }

    /// The total number of currently leased query slots across all workers.
    #[cfg(test)]
    pub(crate) fn running_queries_total(&self) -> usize {
        self.workers
            .values()
            .map(|stats| stats.running_queries as usize)
            .sum()
    }

    pub fn success(&mut self, worker: PeerId, throughput: Option<f64>) {
        self.modify(worker, |stats| {
            if let Some(t) = throughput {
                stats.last_throughput = Some(t);
            }
            // The worker answers again, so the next failure starts the short penalty.
            stats.server_errors.reset();
            stats.timeouts.reset();
        });
    }

    // Query error has been returned from the worker
    pub fn error(&mut self, worker: PeerId) {
        self.modify(worker, |stats| {
            stats.server_errors.observe(Instant::now());
        });
    }

    // Query could not be processed, e.g. because the worker couldn't be reached
    pub fn failure(&mut self, worker: PeerId) {
        self.modify(worker, |stats| {
            stats.timeouts.observe(Instant::now());
        });
    }

    pub fn hint_backoff(&mut self, worker: PeerId, backoff: Duration) {
        self.modify(worker, |stats| {
            stats.paused_until = stats.paused_until.max(Some(Instant::now() + backoff));
        });
    }

    pub fn reset_allocations(&mut self) {}

    fn modify(&mut self, worker: PeerId, f: impl FnOnce(&mut WorkerStats)) {
        f(self
            .workers
            .entry(worker)
            .or_insert_with(|| WorkerStats::new(&self.config)));
    }

    // Less is better
    fn priority(&self, worker: &WorkerStats, now: Instant) -> Priority {
        if let Some(paused_until) = worker.paused_until {
            if now < paused_until {
                // shorter remaining backoff = lower key = picked first among Backoff workers
                let remaining_ms = (paused_until - now).as_millis() as i64;
                return (PriorityGroup::Backoff, worker.running_queries, remaining_ms);
            }
        }
        if worker.running_queries >= self.config.max_queries_per_worker {
            return (PriorityGroup::Unavailable, worker.running_queries, 0);
        }

        let cooldown = worker
            .server_errors
            .remaining(now)
            .max(worker.timeouts.remaining(now));
        if let Some(remaining) = cooldown {
            // Shorter remaining penalty = lower key = picked first among Cooldown workers.
            let remaining_ms = remaining.as_millis() as i64;
            return (
                PriorityGroup::Cooldown,
                worker.running_queries,
                remaining_ms,
            );
        }

        // Higher throughput = more negative key = picked first among Best workers.
        // None = no data yet = -inf, so unknown workers rank above any measured worker.
        let throughput_key = match worker.last_throughput {
            None => i64::MIN,
            Some(t) => -(t as i64),
        };
        (PriorityGroup::Best, worker.running_queries, throughput_key)
    }

    fn default_priority() -> Priority {
        (PriorityGroup::Best, 0, i64::MIN)
    }
}

/// A penalty that starts at `FIRST_COOLDOWN` and doubles on each repeat, up to
/// `max`. A success resets it, so one timeout under load costs seconds, not minutes.
#[derive(Debug, Clone)]
struct Cooldown {
    max: Duration,
    strikes: u32,
    until: Option<Instant>,
}

impl Cooldown {
    fn new(max_seconds: u32) -> Self {
        Self {
            max: Duration::from_secs(max_seconds.into()),
            strikes: 0,
            until: None,
        }
    }

    fn observe(&mut self, now: Instant) {
        self.strikes = self.strikes.saturating_add(1);
        let doublings = (self.strikes - 1).min(16);
        let length = FIRST_COOLDOWN.saturating_mul(1 << doublings).min(self.max);
        self.until = self.until.max(Some(now + length));
    }

    fn remaining(&self, now: Instant) -> Option<Duration> {
        self.until
            .filter(|&until| now < until)
            .map(|until| until - now)
    }

    fn reset(&mut self) {
        self.strikes = 0;
        self.until = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pool(max_queries_per_worker: u8) -> WorkersPool {
        WorkersPool::new(PrioritiesConfig {
            max_queries_per_worker,
            window_errors_secs: 30,
            window_timeouts_secs: 300,
        })
    }

    fn remaining(pool: &WorkersPool, worker: PeerId) -> Duration {
        pool.workers[&worker]
            .timeouts
            .remaining(Instant::now())
            .unwrap_or_default()
    }

    #[tokio::test(start_paused = true)]
    async fn a_penalized_worker_stays_a_last_resort() {
        let mut pool = pool(10);
        let worker = PeerId::random();
        pool.failure(worker);

        let picked = pool.pick([worker]);

        assert_eq!(
            picked.ok(),
            Some(worker),
            "a fully penalized pool still serves"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_healthy_worker_wins_over_a_penalized_one() {
        let mut pool = pool(10);
        let (penalized, healthy) = (PeerId::random(), PeerId::random());
        pool.failure(penalized);

        let picked = pool.pick([penalized, healthy]);

        assert_eq!(picked.ok(), Some(healthy));
    }

    #[tokio::test(start_paused = true)]
    async fn a_penalized_worker_wins_over_a_backed_off_one() {
        let mut pool = pool(10);
        let (penalized, backed_off) = (PeerId::random(), PeerId::random());
        pool.failure(penalized);
        pool.hint_backoff(backed_off, Duration::from_secs(5));

        let picked = pool.pick([backed_off, penalized]);

        assert_eq!(
            picked.ok(),
            Some(penalized),
            "a backed-off worker refuses for certain"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_worker_at_its_query_limit_is_still_unavailable() {
        let mut pool = pool(1);
        let worker = PeerId::random();
        pool.lease(worker);

        let picked = pool.pick([worker]);

        assert!(matches!(picked, Err(NoWorker::Busy)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_holder_is_waited_for_before_a_backed_off_one() {
        let mut pool = pool(1);
        let (busy, backed_off) = (PeerId::random(), PeerId::random());
        pool.lease(busy);
        pool.hint_backoff(backed_off, Duration::from_secs(30));

        let picked = pool.pick([backed_off, busy]);

        assert!(matches!(picked, Err(NoWorker::Busy)), "got {picked:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn the_penalty_starts_short_and_doubles_up_to_the_window() {
        let mut pool = pool(10);
        let worker = PeerId::random();

        let mut lengths = Vec::new();
        for _ in 0..7 {
            pool.failure(worker);
            lengths.push(remaining(&pool, worker).as_secs());
            tokio::time::advance(remaining(&pool, worker)).await;
        }

        assert_eq!(lengths, [10, 20, 40, 80, 160, 300, 300]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_success_ends_the_penalty_and_resets_its_length() {
        let mut pool = pool(10);
        let worker = PeerId::random();
        pool.failure(worker);
        pool.failure(worker);

        pool.success(worker, None);
        let after_success = remaining(&pool, worker);
        pool.failure(worker);

        assert_eq!(after_success, Duration::ZERO);
        assert_eq!(remaining(&pool, worker), FIRST_COOLDOWN);
    }
}
