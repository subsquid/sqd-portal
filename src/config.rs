use serde::Deserialize;
use serde_with::serde_derive::Serialize;
use serde_with::{serde_as, DurationMilliSeconds, DurationSeconds};
use std::collections::BTreeMap;
use std::time::Duration;
use url::Url;

use crate::auth::AuthConfig;
use crate::network::PrioritiesConfig;
use crate::types::DatasetRef;

/// The portal config, grouped by feature. The file can also use the flat keys
/// of earlier releases: see [`RawConfig`].
#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "RawConfig")]
pub struct Config {
    pub hostname: String,
    pub streams: StreamsConfig,
    pub workers: WorkersConfig,
    pub congestion: CongestionConfig,
    pub lifecycle: LifecycleConfig,
    pub discovery: DiscoveryConfig,
    pub hotblocks: HotblocksConfig,
    pub telemetry: TelemetryConfig,
    pub sqd_network: SqdNetworkConfig,
    pub datasets: DatasetsConfig,
    pub client_id: Option<String>,

    /// Absent means no authentication at all; present, the data API requires a
    /// key. A key written with nothing under it is refused rather than folded
    /// into `None` — an open portal is the one outcome it cannot have meant.
    pub auth: Option<AuthConfig>,

    /// Keys the deserializer skipped, carried so `main` can warn about them
    /// once a tracing subscriber exists — see [`Config::read`].
    pub ignored_fields: Vec<String>,

    /// Flat keys of earlier releases that the file still uses, for the same warning.
    pub deprecated_fields: Vec<String>,
}

/// What one client stream can use.
#[derive(Debug, Clone)]
pub struct StreamsConfig {
    pub max_parallel: usize,
    /// Backoff reported to clients turned away because `max_parallel` is reached.
    pub task_limit_retry_after: Duration,
    pub max_chunks: Option<usize>,
    /// Values above 1 enable eager partial continuations with bounded per-chunk buffering.
    /// A value of 1 effectively keeps continuation requests lazy.
    pub max_stored_results_per_chunk: usize,
    /// Please avoid overriding this value. It may eventually become unsupported.
    pub query_size_limit: u64,
    pub skip_parent_hash_validation: bool,
    pub use_gzjoin: bool,
    pub window: WindowConfig,
    pub retries: RetriesConfig,
}

/// How many chunks one stream reads ahead.
#[derive(Debug, Clone)]
pub struct WindowConfig {
    /// The default of the `adaptive` request param. While false, the window
    /// stays at `initial_slots`.
    pub adaptive: bool,
    /// The window of a new stream. A client `buffer_size` replaces it on a fixed stream.
    pub initial_slots: usize,
    /// The limit of every window, and of a client `buffer_size`.
    pub max_slots: usize,
    pub decrease_factor: f64,
    /// Slots that all adaptive streams on one dataset share. Zero disables the check.
    pub dataset_max_slots: usize,
    /// Buffered result bytes of one stream, plus an estimate for its queries in flight.
    pub stream_budget_bytes: u64,
    /// Buffered result bytes of all streams. Above it, adaptive streams keep one
    /// slot and every new stream gets 529. Zero disables the check.
    pub pod_budget_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct RetriesConfig {
    pub count: u8,
    pub timeout_quantile: f32,
    /// The default of the `lazy_lease` request param.
    pub lazy_lease: bool,
}

/// How the portal picks a worker and penalizes it.
#[derive(Debug, Clone)]
pub struct WorkersConfig {
    pub max_queries_per_worker: u8,
    /// Bounds the wait for the first byte of a worker response, and each read
    /// of the body while congestion control is off.
    pub response_timeout: Duration,
    /// Backoff applied to a worker that reports overload or rate limiting
    /// without specifying an explicit `retry_after_ms`.
    pub backoff: Duration,
    pub error_cooldown_max_sec: u32,
    pub timeout_cooldown_max_sec: u32,
    pub verify_responses: bool,
    pub ignore_deprecated: bool,
}

impl WorkersConfig {
    pub fn priorities(&self) -> PrioritiesConfig {
        PrioritiesConfig {
            max_queries_per_worker: self.max_queries_per_worker,
            window_errors_secs: self.error_cooldown_max_sec,
            window_timeouts_secs: self.timeout_cooldown_max_sec,
        }
    }
}

/// Graceful shutdown. See spec/decisions/ADR-005-two-phase-shutdown.md.
///
/// The total shutdown budget is `pre_drain_grace_period + drain_timeout`. The
/// orchestrator's kill timeout must exceed it, plus a few seconds for the
/// network client and the Sentry flush.
#[derive(Debug, Clone)]
pub struct LifecycleConfig {
    /// `/ready` returns 503 for this time before the portal refuses connections,
    /// so load balancers stop new traffic first.
    pub pre_drain_grace_period: Duration,
    /// The limit of the wait for requests in flight.
    pub drain_timeout: Duration,
}

#[derive(Debug, Clone)]
pub struct DiscoveryConfig {
    pub chain_update_interval: Duration,
    pub assignments_url: String,
    pub assignments_update_interval: Duration,
    pub datasets_update_interval: Duration,
}

#[derive(Debug, Clone)]
pub struct HotblocksConfig {
    /// Must stay below caller-side request timeouts (callers default to 30s), so a
    /// stalled upstream surfaces as our 502 rather than the caller's own timeout.
    pub read_timeout: Duration,
}

#[derive(Debug, Clone)]
pub struct TelemetryConfig {
    pub send_logs: bool,
    pub sentry_dsn: String,
    pub sentry_sampling_rate: f32,
    pub sentry_is_enabled: bool,
}

/// The file as written. Every group key is optional, and so is every flat key
/// of earlier releases. [`Config::try_from`] merges the two forms.
#[serde_as]
#[derive(Deserialize)]
struct RawConfig {
    #[serde(deserialize_with = "parse_hostname")]
    hostname: String,
    #[serde(default)]
    streams: RawStreams,
    #[serde(default)]
    workers: RawWorkers,
    #[serde(default)]
    congestion: CongestionConfig,
    #[serde(default)]
    lifecycle: RawLifecycle,
    #[serde(default)]
    discovery: RawDiscovery,
    #[serde(default)]
    hotblocks: RawHotblocks,
    #[serde(default)]
    telemetry: RawTelemetry,
    sqd_network: SqdNetworkConfig,
    #[serde(default)]
    datasets: DatasetsConfig,
    client_id: Option<String>,
    #[serde(default, deserialize_with = "parse_auth")]
    auth: Option<AuthConfig>,

    // The flat keys of earlier releases.
    max_parallel_streams: Option<usize>,
    #[serde_as(as = "Option<DurationMilliSeconds<u64>>")]
    #[serde(default)]
    task_limit_retry_after_ms: Option<Duration>,
    max_chunks_per_stream: Option<usize>,
    max_stored_results_per_chunk: Option<usize>,
    query_size_limit: Option<u64>,
    skip_parent_hash_validation: Option<bool>,
    use_gzjoin: Option<bool>,
    default_buffer_size: Option<usize>,
    max_buffer_size: Option<usize>,
    default_retries: Option<u8>,
    default_timeout_quantile: Option<f32>,
    #[serde(default)]
    priorities: RawPriorities,
    #[serde_as(as = "Option<DurationSeconds>")]
    #[serde(default)]
    transport_timeout_sec: Option<Duration>,
    #[serde_as(as = "Option<DurationMilliSeconds<u64>>")]
    #[serde(default)]
    default_worker_backoff_ms: Option<Duration>,
    verify_worker_responses: Option<bool>,
    ignore_deprecated_workers: Option<bool>,
    #[serde_as(as = "Option<DurationSeconds>")]
    #[serde(default)]
    pre_drain_grace_period_sec: Option<Duration>,
    #[serde_as(as = "Option<DurationSeconds>")]
    #[serde(default)]
    drain_timeout_sec: Option<Duration>,
    #[serde_as(as = "Option<DurationSeconds>")]
    #[serde(default)]
    chain_update_interval_sec: Option<Duration>,
    assignments_url: Option<String>,
    #[serde_as(as = "Option<DurationSeconds>")]
    #[serde(default)]
    assignments_update_interval_sec: Option<Duration>,
    #[serde_as(as = "Option<DurationSeconds>")]
    #[serde(default)]
    datasets_update_interval_sec: Option<Duration>,
    #[serde_as(as = "Option<DurationSeconds>")]
    #[serde(default)]
    hotblocks_read_timeout_sec: Option<Duration>,
    send_logs: Option<bool>,
    sentry_dsn: Option<String>,
    sentry_sampling_rate: Option<f32>,
    sentry_is_enabled: Option<bool>,
}

#[serde_as]
#[derive(Deserialize, Default)]
struct RawStreams {
    max_parallel: Option<usize>,
    #[serde_as(as = "Option<DurationMilliSeconds<u64>>")]
    #[serde(default)]
    task_limit_retry_after_ms: Option<Duration>,
    max_chunks: Option<usize>,
    max_stored_results_per_chunk: Option<usize>,
    query_size_limit: Option<u64>,
    skip_parent_hash_validation: Option<bool>,
    use_gzjoin: Option<bool>,
    #[serde(default)]
    window: RawWindow,
    #[serde(default)]
    retries: RawRetries,
}

#[derive(Deserialize, Default)]
struct RawWindow {
    adaptive: Option<bool>,
    initial_slots: Option<usize>,
    max_slots: Option<usize>,
    decrease_factor: Option<f64>,
    dataset_max_slots: Option<usize>,
    stream_budget_bytes: Option<u64>,
    pod_budget_bytes: Option<u64>,
}

#[derive(Deserialize, Default)]
struct RawRetries {
    count: Option<u8>,
    timeout_quantile: Option<f32>,
    lazy_lease: Option<bool>,
}

#[serde_as]
#[derive(Deserialize, Default)]
struct RawWorkers {
    max_queries_per_worker: Option<u8>,
    #[serde_as(as = "Option<DurationSeconds>")]
    #[serde(default)]
    response_timeout_sec: Option<Duration>,
    #[serde_as(as = "Option<DurationMilliSeconds<u64>>")]
    #[serde(default)]
    backoff_ms: Option<Duration>,
    error_cooldown_max_sec: Option<u32>,
    timeout_cooldown_max_sec: Option<u32>,
    verify_responses: Option<bool>,
    ignore_deprecated: Option<bool>,
}

#[derive(Deserialize, Default)]
struct RawPriorities {
    max_queries_per_worker: Option<u8>,
    window_errors_secs: Option<u32>,
    window_timeouts_secs: Option<u32>,
}

#[serde_as]
#[derive(Deserialize, Default)]
struct RawLifecycle {
    #[serde_as(as = "Option<DurationSeconds>")]
    #[serde(default)]
    pre_drain_grace_period_sec: Option<Duration>,
    #[serde_as(as = "Option<DurationSeconds>")]
    #[serde(default)]
    drain_timeout_sec: Option<Duration>,
}

#[serde_as]
#[derive(Deserialize, Default)]
struct RawDiscovery {
    #[serde_as(as = "Option<DurationSeconds>")]
    #[serde(default)]
    chain_update_interval_sec: Option<Duration>,
    assignments_url: Option<String>,
    #[serde_as(as = "Option<DurationSeconds>")]
    #[serde(default)]
    assignments_update_interval_sec: Option<Duration>,
    #[serde_as(as = "Option<DurationSeconds>")]
    #[serde(default)]
    datasets_update_interval_sec: Option<Duration>,
}

#[serde_as]
#[derive(Deserialize, Default)]
struct RawHotblocks {
    #[serde_as(as = "Option<DurationSeconds>")]
    #[serde(default)]
    read_timeout_sec: Option<Duration>,
}

#[derive(Deserialize, Default)]
struct RawTelemetry {
    send_logs: Option<bool>,
    sentry_dsn: Option<String>,
    sentry_sampling_rate: Option<f32>,
    sentry_is_enabled: Option<bool>,
}

const DEFAULT_INITIAL_SLOTS: usize = 10;
const DEFAULT_MAX_SLOTS: usize = 400;

/// Merges one key of the grouped form with its flat key of earlier releases.
#[derive(Default)]
struct Merge {
    deprecated: Vec<String>,
    conflicts: Vec<String>,
}

impl Merge {
    /// The new key wins, and the old key fills a gap. Two different values are an
    /// error: a silent choice between them hides a mistake in the file.
    fn key<T: PartialEq>(
        &mut self,
        new_key: &str,
        new: Option<T>,
        old_key: &str,
        old: Option<T>,
    ) -> Option<T> {
        let Some(old) = old else {
            return new;
        };
        self.deprecated.push(format!("{old_key} (use {new_key})"));

        match new {
            None => Some(old),
            Some(new) => {
                if new != old {
                    self.conflicts
                        .push(format!("{old_key} and {new_key} have different values"));
                }
                Some(new)
            }
        }
    }
}

impl TryFrom<RawConfig> for Config {
    type Error = anyhow::Error;

    fn try_from(raw: RawConfig) -> anyhow::Result<Self> {
        let mut m = Merge::default();
        let s = raw.streams;
        let w = s.window;
        let r = s.retries;
        let wk = raw.workers;
        let l = raw.lifecycle;
        let d = raw.discovery;
        let t = raw.telemetry;

        let merged_max_slots = m.key(
            "streams.window.max_slots",
            w.max_slots,
            "max_buffer_size",
            raw.max_buffer_size,
        );
        // The old cap often was 1000, a value that no stream used: a fixed stream got
        // that size only on request. An adaptive stream grows to its cap by itself.
        let max_slots = match w.max_slots {
            Some(_) => merged_max_slots.unwrap_or(DEFAULT_MAX_SLOTS),
            None => merged_max_slots.map_or(DEFAULT_MAX_SLOTS, |size| size.min(DEFAULT_MAX_SLOTS)),
        };

        let merged_initial_slots = m.key(
            "streams.window.initial_slots",
            w.initial_slots,
            "default_buffer_size",
            raw.default_buffer_size,
        );
        // An inherited start above the cap was cut to the cap per request before,
        // so it is cut here. Only an explicit grouped value above the cap is an error.
        let initial_slots = match w.initial_slots {
            Some(_) => merged_initial_slots.unwrap_or(DEFAULT_INITIAL_SLOTS),
            None => merged_initial_slots
                .unwrap_or(DEFAULT_INITIAL_SLOTS)
                .min(max_slots),
        };

        let window = WindowConfig {
            adaptive: w.adaptive.unwrap_or(true),
            initial_slots,
            max_slots,
            decrease_factor: w.decrease_factor.unwrap_or(0.75),
            dataset_max_slots: w.dataset_max_slots.unwrap_or(0),
            stream_budget_bytes: w.stream_budget_bytes.unwrap_or(512 * 1024 * 1024),
            pod_budget_bytes: w.pod_budget_bytes.unwrap_or(2 * 1024 * 1024 * 1024),
        };
        let retries = RetriesConfig {
            count: m
                .key(
                    "streams.retries.count",
                    r.count,
                    "default_retries",
                    raw.default_retries,
                )
                .unwrap_or(1),
            timeout_quantile: m
                .key(
                    "streams.retries.timeout_quantile",
                    r.timeout_quantile,
                    "default_timeout_quantile",
                    raw.default_timeout_quantile,
                )
                .unwrap_or(0.5),
            lazy_lease: r.lazy_lease.unwrap_or(true),
        };
        let streams = StreamsConfig {
            max_parallel: m
                .key(
                    "streams.max_parallel",
                    s.max_parallel,
                    "max_parallel_streams",
                    raw.max_parallel_streams,
                )
                .unwrap_or(1024),
            task_limit_retry_after: m
                .key(
                    "streams.task_limit_retry_after_ms",
                    s.task_limit_retry_after_ms,
                    "task_limit_retry_after_ms",
                    raw.task_limit_retry_after_ms,
                )
                .unwrap_or(Duration::from_millis(9999)),
            max_chunks: m.key(
                "streams.max_chunks",
                s.max_chunks,
                "max_chunks_per_stream",
                raw.max_chunks_per_stream,
            ),
            max_stored_results_per_chunk: m
                .key(
                    "streams.max_stored_results_per_chunk",
                    s.max_stored_results_per_chunk,
                    "max_stored_results_per_chunk",
                    raw.max_stored_results_per_chunk,
                )
                .unwrap_or(2),
            query_size_limit: m
                .key(
                    "streams.query_size_limit",
                    s.query_size_limit,
                    "query_size_limit",
                    raw.query_size_limit,
                )
                .unwrap_or(sqd_network_transport::protocol::MAX_RAW_QUERY_SIZE),
            skip_parent_hash_validation: m
                .key(
                    "streams.skip_parent_hash_validation",
                    s.skip_parent_hash_validation,
                    "skip_parent_hash_validation",
                    raw.skip_parent_hash_validation,
                )
                .unwrap_or(false),
            use_gzjoin: m
                .key(
                    "streams.use_gzjoin",
                    s.use_gzjoin,
                    "use_gzjoin",
                    raw.use_gzjoin,
                )
                .unwrap_or(false),
            window,
            retries,
        };

        let p = raw.priorities;
        let workers = WorkersConfig {
            max_queries_per_worker: m
                .key(
                    "workers.max_queries_per_worker",
                    wk.max_queries_per_worker,
                    "priorities.max_queries_per_worker",
                    p.max_queries_per_worker,
                )
                .unwrap_or(1),
            response_timeout: m
                .key(
                    "workers.response_timeout_sec",
                    wk.response_timeout_sec,
                    "transport_timeout_sec",
                    raw.transport_timeout_sec,
                )
                .unwrap_or(Duration::from_secs(60)),
            backoff: m
                .key(
                    "workers.backoff_ms",
                    wk.backoff_ms,
                    "default_worker_backoff_ms",
                    raw.default_worker_backoff_ms,
                )
                .unwrap_or(Duration::from_millis(1000)),
            error_cooldown_max_sec: m
                .key(
                    "workers.error_cooldown_max_sec",
                    wk.error_cooldown_max_sec,
                    "priorities.window_errors_secs",
                    p.window_errors_secs,
                )
                .unwrap_or(30),
            // A timeout costs a client the full response timeout, so it gets the longer cap.
            timeout_cooldown_max_sec: m
                .key(
                    "workers.timeout_cooldown_max_sec",
                    wk.timeout_cooldown_max_sec,
                    "priorities.window_timeouts_secs",
                    p.window_timeouts_secs,
                )
                .unwrap_or(300),
            verify_responses: m
                .key(
                    "workers.verify_responses",
                    wk.verify_responses,
                    "verify_worker_responses",
                    raw.verify_worker_responses,
                )
                .unwrap_or(true),
            ignore_deprecated: m
                .key(
                    "workers.ignore_deprecated",
                    wk.ignore_deprecated,
                    "ignore_deprecated_workers",
                    raw.ignore_deprecated_workers,
                )
                .unwrap_or(false),
        };

        let lifecycle = LifecycleConfig {
            pre_drain_grace_period: m
                .key(
                    "lifecycle.pre_drain_grace_period_sec",
                    l.pre_drain_grace_period_sec,
                    "pre_drain_grace_period_sec",
                    raw.pre_drain_grace_period_sec,
                )
                .unwrap_or(Duration::from_secs(25)),
            drain_timeout: m
                .key(
                    "lifecycle.drain_timeout_sec",
                    l.drain_timeout_sec,
                    "drain_timeout_sec",
                    raw.drain_timeout_sec,
                )
                .unwrap_or(Duration::from_secs(25)),
        };
        let discovery = DiscoveryConfig {
            chain_update_interval: m
                .key(
                    "discovery.chain_update_interval_sec",
                    d.chain_update_interval_sec,
                    "chain_update_interval_sec",
                    raw.chain_update_interval_sec,
                )
                .unwrap_or(Duration::from_secs(60)),
            assignments_url: m
                .key(
                    "discovery.assignments_url",
                    d.assignments_url,
                    "assignments_url",
                    raw.assignments_url,
                )
                .unwrap_or_else(|| String::from("https://metadata.sqd-datasets.io")),
            assignments_update_interval: m
                .key(
                    "discovery.assignments_update_interval_sec",
                    d.assignments_update_interval_sec,
                    "assignments_update_interval_sec",
                    raw.assignments_update_interval_sec,
                )
                .unwrap_or(Duration::from_secs(60)),
            datasets_update_interval: m
                .key(
                    "discovery.datasets_update_interval_sec",
                    d.datasets_update_interval_sec,
                    "datasets_update_interval_sec",
                    raw.datasets_update_interval_sec,
                )
                .unwrap_or(Duration::from_secs(10 * 60)),
        };
        let hotblocks = HotblocksConfig {
            read_timeout: m
                .key(
                    "hotblocks.read_timeout_sec",
                    raw.hotblocks.read_timeout_sec,
                    "hotblocks_read_timeout_sec",
                    raw.hotblocks_read_timeout_sec,
                )
                .unwrap_or(Duration::from_secs(20)),
        };
        let telemetry = TelemetryConfig {
            send_logs: m
                .key(
                    "telemetry.send_logs",
                    t.send_logs,
                    "send_logs",
                    raw.send_logs,
                )
                .unwrap_or(true),
            sentry_dsn: m
                .key(
                    "telemetry.sentry_dsn",
                    t.sentry_dsn,
                    "sentry_dsn",
                    raw.sentry_dsn,
                )
                .unwrap_or_else(default_sentry_dsn),
            sentry_sampling_rate: m
                .key(
                    "telemetry.sentry_sampling_rate",
                    t.sentry_sampling_rate,
                    "sentry_sampling_rate",
                    raw.sentry_sampling_rate,
                )
                .unwrap_or(0.01),
            sentry_is_enabled: m
                .key(
                    "telemetry.sentry_is_enabled",
                    t.sentry_is_enabled,
                    "sentry_is_enabled",
                    raw.sentry_is_enabled,
                )
                .unwrap_or(true),
        };

        anyhow::ensure!(
            m.conflicts.is_empty(),
            "the config sets an old key and its new key to different values: {}. Remove the old key.",
            m.conflicts.join(", "),
        );

        Ok(Config {
            hostname: raw.hostname,
            streams,
            workers,
            congestion: raw.congestion,
            lifecycle,
            discovery,
            hotblocks,
            telemetry,
            sqd_network: raw.sqd_network,
            datasets: raw.datasets,
            client_id: raw.client_id,
            auth: raw.auth,
            ignored_fields: Vec::new(),
            deprecated_fields: m.deprecated,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqdNetworkConfig {
    #[serde(rename = "datasets")]
    pub datasets_url: String,

    #[serde(rename = "metadata")]
    pub metadata_url: Option<String>,

    #[serde(default)]
    pub serve: ServeMode,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ServeMode {
    #[default]
    All,
    Manual,
}

pub type DatasetsConfig = BTreeMap<String, DatasetConfigModel>;

#[derive(Serialize, Deserialize, Default, Debug, Clone)]
#[serde(default)]
pub struct DatasetConfigModel {
    pub aliases: Vec<String>,
    pub sqd_network: Option<DatasetRef>,
    pub real_time: Option<RealTimeConfig>,
    pub kind: Option<String>,
    /// Name of a built-in timestamp model (see `crate::timestamp_model`) that answers
    /// timestamp lookups below the model's end block instead of the recorded timestamps.
    pub timestamp_model: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct RealTimeConfig {
    pub url: Url,
    // By default use the dataset name as in the config key
    pub dataset: Option<String>,
    // If set, queries that don't require traces or statediffs are routed here
    pub dataset_traceless: Option<String>,
    // By default use the kind in config
    pub kind: Option<String>,
}

impl Config {
    pub fn read(config_path: &str) -> anyhow::Result<Self> {
        let file = std::fs::File::open(config_path)?;
        Self::from_reader(std::io::BufReader::new(file))
    }

    /// Unknown keys are collected onto the config rather than logged here: this
    /// runs inside clap's `value_parser`, before `setup_tracing`, so a warning
    /// emitted now goes to a subscriber that does not exist yet and a
    /// misspelled `auth.limits` knob would keep its default without a
    /// trace. `main` replays them once tracing is up.
    fn from_reader(reader: impl std::io::Read) -> anyhow::Result<Self> {
        let deser = serde_yaml::Deserializer::from_reader(reader);
        let mut ignored = Vec::new();
        let mut collect = |path: serde_ignored::Path| ignored.push(path.to_string());
        let mut config: Self = serde_yaml::with::singleton_map_recursive::deserialize(
            serde_ignored::Deserializer::new(deser, &mut collect),
        )?;
        config.ignored_fields = ignored;
        reject_unrecognized_block_without_auth(&config)?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> anyhow::Result<()> {
        self.congestion.validate()?;
        self.streams.window.validate()?;
        if let Some(auth) = &self.auth {
            // Resolved and discarded: applying the deployment overrides is what
            // checks them, and reading the file is where a bad block should
            // fail rather than the first request that needs a key.
            auth.resolve()?;
        }
        Ok(())
    }
}

fn default_sentry_dsn() -> String {
    "https://b74e352d92a89dc36c3e6064284669af@o1149243.ingest.us.sentry.io/4510617125191680".into()
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct CongestionConfig {
    pub min_window: u32,
    pub max_window: u32,
    pub decrease_factor: f64,
    pub min_shrink_interval_ms: u64,
    pub read_timeout_sec: u64,
    pub headroom_threshold: f64,
    pub priority_stride: u32,
    pub enabled: bool,
}

impl CongestionConfig {
    fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.min_window >= 1,
            "congestion.min_window must be >= 1, got {}",
            self.min_window
        );
        anyhow::ensure!(
            self.min_window <= self.max_window,
            "congestion.min_window ({}) must not exceed congestion.max_window ({})",
            self.min_window,
            self.max_window
        );
        anyhow::ensure!(
            self.decrease_factor > 0.0 && self.decrease_factor < 1.0,
            "congestion.decrease_factor must be in (0.0, 1.0), got {}",
            self.decrease_factor
        );
        anyhow::ensure!(
            self.headroom_threshold > 0.0 && self.headroom_threshold <= 1.0,
            "congestion.headroom_threshold must be in (0.0, 1.0], got {}",
            self.headroom_threshold
        );
        anyhow::ensure!(
            self.read_timeout_sec >= 1,
            "congestion.read_timeout_sec must be >= 1, got {}",
            self.read_timeout_sec
        );
        anyhow::ensure!(
            self.priority_stride >= 1,
            "congestion.priority_stride must be >= 1, got {}",
            self.priority_stride
        );
        Ok(())
    }
}

impl Default for CongestionConfig {
    fn default() -> Self {
        Self {
            min_window: 10,
            max_window: 500,
            decrease_factor: 0.75,
            min_shrink_interval_ms: 2000,
            read_timeout_sec: 1,
            headroom_threshold: 0.95,
            priority_stride: 100,
            enabled: true,
        }
    }
}

impl WindowConfig {
    fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.initial_slots >= 1,
            "streams.window.initial_slots must be >= 1, got {}",
            self.initial_slots
        );
        anyhow::ensure!(
            self.initial_slots <= self.max_slots,
            "streams.window.initial_slots ({}) must not exceed streams.window.max_slots ({})",
            self.initial_slots,
            self.max_slots
        );
        anyhow::ensure!(
            self.stream_budget_bytes > 0,
            "streams.window.stream_budget_bytes must be > 0"
        );
        anyhow::ensure!(
            self.decrease_factor > 0.0 && self.decrease_factor < 1.0,
            "streams.window.decrease_factor must be in (0.0, 1.0), got {}",
            self.decrease_factor
        );
        Ok(())
    }
}

fn parse_hostname<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    Ok(s.trim_end_matches('/').to_owned())
}

/// Reached only when the config file actually carries an `auth` key —
/// `#[serde(default)]` answers for an absent one without coming here — so a
/// null arriving at this point was written by hand.
fn parse_auth<'de, D>(deserializer: D) -> Result<Option<AuthConfig>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    match Option::<AuthConfig>::deserialize(deserializer)? {
        Some(config) => Ok(Some(config)),
        None => Err(serde::de::Error::custom(
            "auth: the block is present but empty. Remove the key to run the portal \
             without authorization, or fill the block in — an empty one would silently serve \
             the data API to anyone.",
        )),
    }
}

/// A top-level block this build does not know, on a portal that ends up with no
/// `auth:` key, has the shape of an authorization block under a wrong name:
/// serde reads an unrecognized key as absent, and absent means the data API
/// answers anyone. Refusing to start is the only fail-closed reading — the
/// alternative is a portal that was closed yesterday quietly serving today.
///
/// Nested keys elsewhere stay a warning: the worst case is one knob keeping its
/// default. Inside `auth:` that default is a different signing identity or an
/// open door, so they are fatal too — except under `limits:` and `usage:`,
/// where the fallback really is just a default and a build that predates a knob
/// would otherwise refuse the config a rollback hands it. A misspelled `usage:`
/// block itself stays fatal, like every other unknown key directly under
/// `auth:`: it is not a security shape, but it is an operator who asked for
/// measurement and would otherwise get silence.
fn reject_unrecognized_block_without_auth(config: &Config) -> anyhow::Result<()> {
    let stray: Vec<&str> = config
        .ignored_fields
        .iter()
        .filter(|path| {
            if config.auth.is_some() {
                path.starts_with("auth.") && !path.contains(".limits.") && !path.contains(".usage.")
            } else {
                !path.contains('.')
            }
        })
        .map(String::as_str)
        .collect();
    anyhow::ensure!(
        stray.is_empty(),
        "unrecognized config {}: {}. Authorization is configured under `auth:` — a key this \
         build does not know is a key that is not in force, and the value it falls back to \
         either serves the data API without a credential or signs with the wrong identity, \
         so the portal refuses to start on it.",
        if stray.len() == 1 { "key" } else { "keys" },
        stray.join(", "),
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINIMAL_YAML: &str = r#"
hostname: portal.example
sqd_network:
  datasets: https://example.invalid/datasets.yaml
"#;

    #[test]
    fn unknown_fields_are_reported_not_rejected() {
        let yaml = format!(
            "{MINIMAL_YAML}unknown_top_level: 123\n\
             congestion:\n  min_window: 5\n  bogus_nested: true\n"
        );
        let deser = serde_yaml::Deserializer::from_str(&yaml);
        let mut ignored = Vec::new();
        let config: Config = serde_yaml::with::singleton_map_recursive::deserialize(
            serde_ignored::Deserializer::new(deser, &mut |path: serde_ignored::Path| {
                ignored.push(path.to_string());
            }),
        )
        .expect("parse");

        // Known fields still deserialize correctly alongside the unknown ones.
        assert_eq!(config.congestion.min_window, 5);
        // Both the top-level and the nested unknown field are reported with paths.
        assert!(
            ignored.contains(&"unknown_top_level".to_string()),
            "missing top-level unknown field, got {ignored:?}"
        );
        assert!(
            ignored.contains(&"congestion.bogus_nested".to_string()),
            "missing nested unknown field, got {ignored:?}"
        );
    }

    #[test]
    fn shutdown_durations_default_when_omitted() {
        let config: Config = serde_yaml::from_str(MINIMAL_YAML).expect("parse");
        assert_eq!(
            config.lifecycle.pre_drain_grace_period,
            Duration::from_secs(25)
        );
        assert_eq!(config.lifecycle.drain_timeout, Duration::from_secs(25));
    }

    #[test]
    fn max_stored_results_per_chunk_defaults_to_two() {
        let config: Config = serde_yaml::from_str(MINIMAL_YAML).expect("parse");
        assert_eq!(config.streams.max_stored_results_per_chunk, 2);
    }

    #[test]
    fn shutdown_durations_can_be_overridden() {
        let yaml = format!("{MINIMAL_YAML}pre_drain_grace_period_sec: 3\ndrain_timeout_sec: 7\n");
        let config: Config = serde_yaml::from_str(&yaml).expect("parse");
        assert_eq!(
            config.lifecycle.pre_drain_grace_period,
            Duration::from_secs(3)
        );
        assert_eq!(config.lifecycle.drain_timeout, Duration::from_secs(7));
    }

    /// The kill switch: without the block the portal is byte-for-byte an OSS
    /// portal, and `run_server` installs no authorization middleware.
    #[test]
    fn auth_is_absent_unless_configured() {
        let config: Config = serde_yaml::from_str(MINIMAL_YAML).expect("parse");
        assert!(config.auth.is_none());
    }

    /// An operator who wrote the key meant to configure something. serde folds
    /// an explicit null into `None`, which is the open portal — the single
    /// outcome nobody typing `auth:` can have intended — and nothing anywhere
    /// would have said so.
    #[test]
    fn an_empty_auth_block_is_a_config_error() {
        let yaml = format!("{MINIMAL_YAML}auth:\n");

        let err = serde_yaml::from_str::<Config>(&yaml)
            .expect_err("a null auth block must not parse as absent");
        assert!(err.to_string().contains("auth"), "got {err}");

        // The production path reads through two adapters; both must agree.
        let deser = serde_yaml::Deserializer::from_str(&yaml);
        let err = serde_yaml::with::singleton_map_recursive::deserialize::<Config, _>(
            serde_ignored::Deserializer::new(deser, &mut |_: serde_ignored::Path| {}),
        )
        .expect_err("a null auth block must not parse as absent");
        assert!(err.to_string().contains("auth"), "got {err}");

        // A block that is present but has nothing usable in it fails on the
        // field it is missing, which is the message the operator needs.
        let err = serde_yaml::from_str::<Config>(&format!("{MINIMAL_YAML}auth: {{}}\n"))
            .expect_err("an empty mapping must not parse either");
        assert!(err.to_string().contains("control_plane_url"), "got {err}");
    }

    #[test]
    fn auth_block_parses_through_the_production_deserializer() {
        // `from_reader` validates, and validation reads `PORTAL_ID` — which
        // another test mutates.
        let _guard = crate::auth::test_support::env_guard();
        let yaml = format!(
            "{MINIMAL_YAML}auth:\n  \
             control_plane_url: https://cp.example/authority\n  \
             portal_id: portal-premium-eu\n  \
             enforcement: log_only\n"
        );
        let config = Config::from_reader(yaml.as_bytes()).expect("parse");

        let auth = config.auth.expect("auth block");
        assert_eq!(auth.portal_id, "portal-premium-eu");
        assert_eq!(auth.enforcement, crate::auth::Enforcement::LogOnly);
        // Doubles as a lint on this fixture: a stale key here would document a
        // knob that does not exist.
        assert_eq!(config.ignored_fields, Vec::<String>::new());
    }

    /// A misspelled limit is only audible if the unknown key survives the read,
    /// which happens before tracing exists, all the way to `main`.
    #[test]
    fn unknown_config_fields_are_carried_for_later_reporting() {
        let yaml = format!("{MINIMAL_YAML}congestion:\n  min_windo: 5\n");
        let config = Config::from_reader(yaml.as_bytes()).expect("parse");

        assert_eq!(config.ignored_fields, vec!["congestion.min_windo"]);
    }

    /// Under `auth:` the same key is fatal: it is a knob that is not in force,
    /// and the identity it falls back to is registered with nobody.
    #[test]
    fn a_misspelled_key_under_auth_refuses_to_start() {
        let yaml = format!(
            "{MINIMAL_YAML}auth:\n  \
             control_plane_url: https://cp.example/authority\n  \
             portal_id: portal-premium-eu\n  \
             key-path: /keys/exchange.key\n"
        );

        let err = Config::from_reader(yaml.as_bytes())
            .expect_err("an unknown key under `auth:` must not read as its default");
        assert!(err.to_string().contains("key-path"), "got {err}");
    }

    /// A limit is the one thing under `auth:` whose fallback is a plain default,
    /// so it stays a warning — otherwise rolling back to a build that predates a
    /// knob turns the config that build is handed into a crash loop. The pacing
    /// block lives here for that reason (ADR-018).
    #[test]
    fn a_misspelled_limit_under_auth_is_reported_rather_than_fatal() {
        let _guard = crate::auth::test_support::env_guard();
        for (knob, path) in [
            (
                "max_grant_lifetime_seconds: 60",
                "limits.max_grant_lifetime_seconds",
            ),
            (
                "pacing:\n      burst_seconds: 2",
                // `?` is serde_ignored's mark for a value inside an `Option`.
                "limits.pacing.?.burst_seconds",
            ),
        ] {
            let yaml = format!(
                "{MINIMAL_YAML}auth:\n  \
                 control_plane_url: https://cp.example/authority\n  \
                 portal_id: portal-premium-eu\n  \
                 limits:\n    \
                 {knob}\n"
            );

            let config = Config::from_reader(yaml.as_bytes()).expect("a limit typo still starts");

            assert_eq!(
                config.ignored_fields.len(),
                1,
                "{:?}",
                config.ignored_fields
            );
            assert!(
                config.ignored_fields[0].ends_with(path),
                "got {:?}",
                config.ignored_fields
            );
        }
    }

    /// A usage knob is the second thing under `auth:` whose fallback is a plain
    /// default — measurement absent is measurement missing, not a door left
    /// open — so a typo there must not turn a rollback into a crash loop.
    #[test]
    fn a_misspelled_usage_knob_is_reported_rather_than_fatal() {
        let _guard = crate::auth::test_support::env_guard();
        let yaml = format!(
            "{MINIMAL_YAML}auth:\n  \
             control_plane_url: https://cp.example/authority\n  \
             portal_id: portal-premium-eu\n  \
             usage:\n    \
             flush_interval_seconds: 5\n"
        );

        let config = Config::from_reader(yaml.as_bytes()).expect("a usage typo still starts");

        assert_eq!(
            config.ignored_fields.len(),
            1,
            "{:?}",
            config.ignored_fields
        );
        assert!(
            config.ignored_fields[0].contains("usage")
                && config.ignored_fields[0].ends_with("flush_interval_seconds"),
            "got {:?}",
            config.ignored_fields
        );
        assert!(
            config.auth.expect("the block parses").usage.is_some(),
            "the block is still in force, with the misspelled knob defaulted"
        );
    }

    /// An authorization block under a name this build does not know reads as no
    /// authorization at all, which is the one outcome nobody writing one can
    /// have meant. It must refuse to start rather than serve the data API to
    /// anyone.
    #[test]
    fn an_unrecognized_top_level_block_refuses_to_start_when_nothing_authorizes() {
        let _guard = crate::auth::test_support::env_guard();
        let block = "  control_plane_url: https://cp.example/authority\n  \
                     portal_id: portal-premium-eu\n";

        let err = Config::from_reader(format!("{MINIMAL_YAML}authorisation:\n{block}").as_bytes())
            .expect_err("a misnamed block must not read as an open portal");
        assert!(err.to_string().contains("authorisation"), "got {err}");

        // Under the name the build knows, the same block configures the gate.
        let config = Config::from_reader(format!("{MINIMAL_YAML}auth:\n{block}").as_bytes())
            .expect("the block parses under `auth:`");
        assert!(config.auth.is_some());
    }

    /// Only the fail-open shape refuses. A portal that does authorize keeps
    /// starting with a stray key, which stays the warning it always was —
    /// refusing there would turn an unknown knob into an outage.
    #[test]
    fn a_stray_key_alongside_a_real_auth_block_is_only_a_warning() {
        let _guard = crate::auth::test_support::env_guard();
        let yaml = format!(
            "{MINIMAL_YAML}stray_key: 1\nauth:\n  \
             control_plane_url: https://cp.example/authority\n  \
             portal_id: portal-premium-eu\n"
        );

        let config = Config::from_reader(yaml.as_bytes()).expect("parse");

        assert!(config.auth.is_some());
        assert_eq!(config.ignored_fields, vec!["stray_key"]);
    }

    #[test]
    fn congestion_default_is_valid() {
        assert!(CongestionConfig::default().validate().is_ok());
    }

    #[test]
    fn congestion_rejects_min_window_above_max_window() {
        let config = CongestionConfig {
            min_window: 600,
            max_window: 500,
            ..Default::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn congestion_rejects_decrease_factor_of_one() {
        let config = CongestionConfig {
            decrease_factor: 1.0,
            ..Default::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn the_default_window_is_adaptive_and_valid() {
        let config = Config::from_reader(MINIMAL_YAML.as_bytes()).expect("parse");

        assert!(config.streams.window.adaptive);
        assert!(config.streams.retries.lazy_lease);
        assert_eq!(config.streams.window.initial_slots, 10);
        assert_eq!(config.streams.window.max_slots, 400);
        assert!(config.deprecated_fields.is_empty());
    }

    #[test]
    fn the_window_rejects_initial_slots_above_max_slots() {
        let yaml = format!(
            "{MINIMAL_YAML}streams:\n  window:\n    initial_slots: 20\n    max_slots: 10\n"
        );

        assert!(Config::from_reader(yaml.as_bytes()).is_err());
    }

    const FLAT_YAML: &str = r#"
max_parallel_streams: 200
max_chunks_per_stream: 10
default_buffer_size: 20
max_buffer_size: 250
default_retries: 2
default_timeout_quantile: 0.7
max_stored_results_per_chunk: 5
task_limit_retry_after_ms: 3000
transport_timeout_sec: 30
default_worker_backoff_ms: 5000
verify_worker_responses: false
ignore_deprecated_workers: true
skip_parent_hash_validation: true
use_gzjoin: true
query_size_limit: 524288
pre_drain_grace_period_sec: 3
drain_timeout_sec: 7
chain_update_interval_sec: 30
assignments_url: https://assignments.example
assignments_update_interval_sec: 20
datasets_update_interval_sec: 100
hotblocks_read_timeout_sec: 15
send_logs: false
sentry_dsn: https://sentry.example
sentry_sampling_rate: 0.5
sentry_is_enabled: false
priorities:
  max_queries_per_worker: 10
  window_errors_secs: 60
  window_timeouts_secs: 600
"#;

    const GROUPED_YAML: &str = r#"
streams:
  max_parallel: 200
  max_chunks: 10
  max_stored_results_per_chunk: 5
  task_limit_retry_after_ms: 3000
  skip_parent_hash_validation: true
  use_gzjoin: true
  query_size_limit: 524288
  window:
    initial_slots: 20
    max_slots: 250
  retries:
    count: 2
    timeout_quantile: 0.7
workers:
  max_queries_per_worker: 10
  response_timeout_sec: 30
  backoff_ms: 5000
  error_cooldown_max_sec: 60
  timeout_cooldown_max_sec: 600
  verify_responses: false
  ignore_deprecated: true
lifecycle:
  pre_drain_grace_period_sec: 3
  drain_timeout_sec: 7
discovery:
  chain_update_interval_sec: 30
  assignments_url: https://assignments.example
  assignments_update_interval_sec: 20
  datasets_update_interval_sec: 100
hotblocks:
  read_timeout_sec: 15
telemetry:
  send_logs: false
  sentry_dsn: https://sentry.example
  sentry_sampling_rate: 0.5
  sentry_is_enabled: false
"#;

    fn parse(extra: &str) -> Config {
        Config::from_reader(format!("{MINIMAL_YAML}{extra}").as_bytes()).expect("parse")
    }

    fn settings(config: &Config) -> String {
        format!(
            "{:?} {:?} {:?} {:?} {:?} {:?}",
            config.streams,
            config.workers,
            config.lifecycle,
            config.discovery,
            config.hotblocks,
            config.telemetry
        )
    }

    #[test]
    fn the_flat_keys_of_earlier_releases_give_the_same_config() {
        let flat = parse(FLAT_YAML);
        let grouped = parse(GROUPED_YAML);

        assert_eq!(settings(&flat), settings(&grouped));
        assert!(flat.ignored_fields.is_empty(), "{:?}", flat.ignored_fields);
        assert_eq!(
            flat.deprecated_fields.len(),
            29,
            "{:?}",
            flat.deprecated_fields
        );
        assert!(grouped.deprecated_fields.is_empty());
    }

    #[test]
    fn every_setting_differs_from_its_default_in_the_test_files() {
        let defaults = parse("");
        let flat = parse(FLAT_YAML);

        // Else the equality test above could pass with a key that maps to nothing.
        for (name, default, set) in [
            (
                "streams",
                format!("{:?}", defaults.streams),
                format!("{:?}", flat.streams),
            ),
            (
                "workers",
                format!("{:?}", defaults.workers),
                format!("{:?}", flat.workers),
            ),
            (
                "lifecycle",
                format!("{:?}", defaults.lifecycle),
                format!("{:?}", flat.lifecycle),
            ),
            (
                "discovery",
                format!("{:?}", defaults.discovery),
                format!("{:?}", flat.discovery),
            ),
            (
                "hotblocks",
                format!("{:?}", defaults.hotblocks),
                format!("{:?}", flat.hotblocks),
            ),
            (
                "telemetry",
                format!("{:?}", defaults.telemetry),
                format!("{:?}", flat.telemetry),
            ),
        ] {
            assert_ne!(default, set, "{name}");
        }
    }

    #[test]
    fn a_flat_buffer_size_becomes_the_initial_window_of_an_adaptive_stream() {
        let config = parse("default_buffer_size: 100\n");

        assert!(config.streams.window.adaptive);
        assert_eq!(config.streams.window.initial_slots, 100);
        assert_eq!(
            config.deprecated_fields,
            vec!["default_buffer_size (use streams.window.initial_slots)"]
        );
    }

    #[test]
    fn a_flat_buffer_limit_above_the_default_window_limit_is_cut_to_it() {
        assert_eq!(
            parse("max_buffer_size: 1000\n").streams.window.max_slots,
            400
        );
        assert_eq!(parse("max_buffer_size: 10\n").streams.window.max_slots, 10);
        assert_eq!(
            parse("streams:\n  window:\n    max_slots: 1000\n")
                .streams
                .window
                .max_slots,
            1000,
            "the new key is not cut"
        );
    }

    #[test]
    fn an_inherited_start_window_is_cut_to_a_lower_flat_cap() {
        let config = parse("max_buffer_size: 4\n");
        assert_eq!(config.streams.window.initial_slots, 4);
        assert_eq!(config.streams.window.max_slots, 4);

        let config = parse("default_buffer_size: 20\nmax_buffer_size: 10\n");
        assert_eq!(config.streams.window.initial_slots, 10);
    }

    #[test]
    fn an_old_and_a_new_cap_with_the_same_value_are_accepted_above_the_cut() {
        let config = parse("max_buffer_size: 1000\nstreams:\n  window:\n    max_slots: 1000\n");

        assert_eq!(config.streams.window.max_slots, 1000);
    }

    #[test]
    fn an_old_and_a_new_key_with_different_values_fail_the_read() {
        let yaml = format!(
            "{MINIMAL_YAML}default_buffer_size: 20\nstreams:\n  window:\n    initial_slots: 30\n"
        );

        let err = Config::from_reader(yaml.as_bytes()).expect_err("a conflict must not start");

        assert!(err.to_string().contains("default_buffer_size"), "got {err}");
    }

    #[test]
    fn an_old_and_a_new_key_with_the_same_value_are_accepted() {
        let config = parse("max_parallel_streams: 50\nstreams:\n  max_parallel: 50\n");

        assert_eq!(config.streams.max_parallel, 50);
        assert_eq!(config.deprecated_fields.len(), 1);
    }

    #[test]
    fn congestion_rejects_zero_min_window() {
        let config = CongestionConfig {
            min_window: 0,
            ..Default::default()
        };
        assert!(config.validate().is_err());
    }
}
