use std::borrow::Cow;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use clap::builder::{PossibleValuesParser, TypedValueParser};
use clap::Parser;
use prometheus_client::registry::Registry;
use sqd_network_transport::TransportArgs;
use sqd_portal::config::Config;
use sqd_portal::controller::task_manager::TaskManager;
use sqd_portal::datasets::Datasets;
use sqd_portal::http_server::run_server;
use sqd_portal::network::{AssignmentType, NetworkClient};
use sqd_portal::utils::RwLock;
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(version)]
pub struct Cli {
    #[command(flatten)]
    pub transport: TransportArgs,

    /// HTTP server listen addr
    #[arg(long, env = "HTTP_LISTEN_ADDR", default_value = "0.0.0.0:8000")]
    pub http_listen: SocketAddr,

    /// Path to config file
    #[arg(long, env, value_parser = Config::read)]
    pub config: Config,

    /// Which published assignment artifact to route from. Unset follows the `assignment_type`
    /// the network state names; set pins the portal regardless. Either way the source in force
    /// is the only one consulted -- if it isn't published, the portal keeps serving what it
    /// already has rather than falling back.
    #[arg(long, env = "ASSIGNMENT_SOURCE", value_parser = assignment_source())]
    pub assignment_source: Option<AssignmentType>,

    /// Whether the logs should be structured in JSON format
    #[arg(long, env)]
    pub json_log: bool,

    #[arg(long, env, hide(true))]
    pub log_span_durations: bool,

    /// Show endpoints marked internal (operations carrying the `x-internal: true`
    /// OpenAPI extension) in the docs. By default such endpoints are stripped from
    /// `/docs` and `/api-docs/openapi.json`.
    #[arg(long, env = "SHOW_INTERNAL_DOCS")]
    pub show_internal_docs: bool,
}

/// `AssignmentType` is the scheduler's, so clap can neither derive `ValueEnum` for it nor be
/// given one: both the trait and the type are foreign. Naming the values here instead is what
/// keeps them in `--help` and in the error on a bad one.
fn assignment_source() -> impl TypedValueParser<Value = AssignmentType> {
    PossibleValuesParser::new(["legacy", "split"]).map(|v| match v.as_str() {
        "split" => AssignmentType::Split,
        _ => AssignmentType::Legacy,
    })
}

#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

fn setup_sentry(config: &Config, args: &Cli) -> sentry::ClientInitGuard {
    let environment = args.transport.rpc.network.to_string();
    sentry::init((
        config.telemetry.sentry_dsn.as_str(),
        sentry::ClientOptions {
            release: sentry::release_name!(),
            environment: Some(environment.into()),
            traces_sample_rate: config.telemetry.sentry_sampling_rate,
            attach_stacktrace: true,
            send_default_pii: true,
            ..Default::default()
        },
    ))
}

fn setup_tracing(json: bool, log_span_durations: bool) {
    use tracing_subscriber::fmt::format::FmtSpan;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    use tracing_subscriber::Layer;

    let env_filter = tracing_subscriber::EnvFilter::builder().parse_lossy(
        std::env::var(tracing_subscriber::EnvFilter::DEFAULT_ENV)
            .unwrap_or(format!("info,{}=debug", std::env!("CARGO_CRATE_NAME"))),
    );

    let fmt_layer = if json {
        tracing_subscriber::fmt::layer()
            .with_target(false)
            .json()
            .with_span_list(true)
            .flatten_event(true)
            .boxed()
    } else {
        tracing_subscriber::fmt::layer()
            .with_target(false)
            .with_span_events(if log_span_durations {
                FmtSpan::CLOSE
            } else {
                FmtSpan::NONE
            })
            .compact()
            .boxed()
    };

    tracing_subscriber::registry()
        .with(env_filter)
        .with(fmt_layer)
        .with(sentry::integrations::tracing::layer())
        .init();
}

/// Warnings the config read could not emit: it runs inside clap's
/// `value_parser`, before `setup_tracing`, where a `tracing::warn!` goes to no
/// subscriber. Replayed here so a misspelled key — a `auth.limits` knob
/// above all — does not keep its default in silence.
fn report_ignored_config_fields(config: &Config) {
    for path in &config.ignored_fields {
        tracing::warn!("ignoring unknown config field: {path}");
    }
    for key in &config.deprecated_fields {
        tracing::warn!("deprecated config field: {key}");
    }
}

/// States, in one line, whether the data API requires a key. The config is
/// read inside clap's `value_parser` — before `setup_tracing` — so nothing it
/// has to say about itself is recorded, and until now an operator could not
/// tell an authorizing portal from an open one by reading the log at all.
fn log_authorization_mode(auth: Option<&sqd_portal::auth::ResolvedAuth>) {
    let Some(auth) = auth else {
        tracing::warn!(
            "authorization disabled: no `auth` block in the config, \
             so the data API is served to anyone who asks"
        );
        return;
    };
    tracing::info!(
        portal_id = auth.portal_id,
        enforcement = ?auth.enforcement,
        pacing = auth.limits.pacing.mode.as_str(),
        pace_real_time = auth.limits.pacing.pace_real_time,
        "authorization enabled"
    );
}

/// The key is never generated, so a deployment that has not provisioned one
/// cannot start enforcing. Shadow mode is the exception: it exists to be
/// non-disruptive while upstream is still the real gate, so there a key it
/// cannot load costs the logged verdicts rather than the data API.
async fn load_signing_key(
    auth: &sqd_portal::auth::ResolvedAuth,
    network_key_path: std::path::PathBuf,
) -> anyhow::Result<Option<sqd_network_transport::Keypair>> {
    match sqd_portal::auth::load_keypair(auth, network_key_path).await {
        Ok(keypair) => Ok(Some(keypair)),
        Err(err) if auth.enforcement == sqd_portal::auth::Enforcement::LogOnly => {
            tracing::error!(
                error = %err,
                "shadow-mode authorization is not evaluating: no signing key"
            );
            Ok(None)
        }
        Err(err) => Err(err),
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenv::dotenv().ok();
    let args = Cli::parse();

    // Initialize Sentry before tracing to integrate them
    let _sentry_guard = args
        .config
        .telemetry
        .sentry_is_enabled
        .then(|| setup_sentry(&args.config, &args));

    setup_tracing(args.json_log, args.log_span_durations);
    report_ignored_config_fields(&args.config);
    let auth = args
        .config
        .auth
        .as_ref()
        .map(sqd_portal::auth::AuthConfig::resolve)
        .transpose()?;
    log_authorization_mode(auth.as_ref());

    // Before the first network round trip, and before the transport can create
    // the network key file this may have to find already there.
    let auth_keypair = match &auth {
        Some(auth) => load_signing_key(auth, args.transport.key.clone()).await?,
        None => None,
    };

    let datasets = Arc::new(RwLock::new(Datasets::load(&args.config).await?, "datasets"));

    // Which wire format routing came from is otherwise invisible: both artifacts describe the
    // same network, so a portal on the wrong one looks healthy while serving the wrong thing.
    let assignment_source = args.assignment_source;
    tracing::info!(?assignment_source, "assignment source selected");
    let config = Arc::new(args.config);
    let hotblocks = Arc::new(sqd_portal::hotblocks::build_client(&config).await?);
    let network_client_builder = NetworkClient::builder(
        args.transport,
        config.clone(),
        datasets.clone(),
        assignment_source,
    )
    .await?;

    let peer_id = network_client_builder.peer_id();
    sentry::configure_scope(|scope| {
        scope.set_user(Some(sentry::User {
            id: Some(peer_id.to_string()),
            ..Default::default()
        }));
    });

    let mut metrics_registry = Registry::with_labels(
        vec![(Cow::Borrowed("portal_id"), Cow::Owned(peer_id.to_string()))].into_iter(),
    );
    sqd_portal::metrics::register_metrics(metrics_registry.sub_registry_with_prefix("portal"));
    sqd_network_transport::metrics::register_metrics(
        metrics_registry.sub_registry_with_prefix("transport"),
    );

    // This should be done only when metrics are registered
    let network_client = network_client_builder.build()?;
    tracing::info!("Network client initialized");

    let task_manager = Arc::new(TaskManager::new(network_client.clone(), &config));

    let cancellation_token = CancellationToken::new();
    let authorization = match (&auth, auth_keypair) {
        (Some(auth), Some(keypair)) => Some(sqd_portal::auth::build(
            auth,
            keypair,
            network_client.clone() as Arc<dyn sqd_portal::auth::DatasetCatalog>,
        )?),
        // No block, or shadow mode without a key — which admits either way.
        _ => None,
    };
    let auth_gate = authorization
        .as_ref()
        .map(|authorization| authorization.gate.clone());
    let shutting_down = Arc::new(AtomicBool::new(false));
    let sigterm = {
        use anyhow::Context;
        use tokio::signal::unix::{signal, SignalKind};
        signal(SignalKind::terminate()).context("install SIGTERM handler")?
    };

    tokio::spawn(watch_shutdown_signal(
        sigterm,
        shutting_down.clone(),
        cancellation_token.clone(),
        config.lifecycle.pre_drain_grace_period,
    ));

    tokio::spawn(
        task_manager
            .clone()
            .observe_occupancy(cancellation_token.clone()),
    );

    // Held back from the join so the failing exit can still stop the listener:
    // `try_join!` drops the server's handle on the first error, and dropping a
    // `JoinHandle` detaches the task rather than aborting it.
    let stop_serving = cancellation_token.clone();
    let served = tokio::try_join!(
        tokio::spawn(run_server(
            task_manager,
            network_client.clone(),
            metrics_registry,
            args.http_listen,
            config.clone(),
            hotblocks,
            shutting_down,
            cancellation_token.clone(),
            args.show_internal_docs,
            auth_gate,
        )),
        network_client.run(cancellation_token),
    );

    // This, and nothing before it, stops the reporter: the drain's own token
    // fires up to a whole drain before serving ends, and the records cut while
    // streams are being closed are the ones worth keeping. Bounded by the
    // reporter's own budget — what does not go out here is dropped and counted,
    // like every other record the sink could not take.
    //
    // Ahead of the errors below rather than after them, because an exit is an
    // exit: the records already cut bought the same bytes either way, and a
    // flush the failing path skips makes DC-9's bargain a claim about the happy
    // path only.
    //
    // Cancelled first so the comment on `finalize` holds on that path too. On a
    // clean exit the server has already returned; on a failing one it is
    // detached and draining, and a record it cuts from here on finds the queue
    // shut and is counted as dropped — which is the bargain, not a hole in it.
    stop_serving.cancel();
    if let Some(authorization) = authorization {
        authorization.finish().await;
    }

    let (server_res, ()) = served?;
    server_res?;

    Ok(())
}

/// Awaits SIGTERM and runs the two-phase shutdown sequence.
///
/// See [ADR-005](../spec/decisions/ADR-005-two-phase-shutdown.md) for the two-phase
/// shutdown decision — lifecycle, timing rationale, and non-goals.
async fn watch_shutdown_signal(
    mut sigterm: tokio::signal::unix::Signal,
    shutting_down: Arc<AtomicBool>,
    cancel: CancellationToken,
    pre_drain_grace: Duration,
) {
    sigterm.recv().await;
    tracing::info!("SIGTERM received; starting shutdown sequence");
    run_shutdown_sequence(shutting_down, cancel, pre_drain_grace).await;
}

async fn run_shutdown_sequence(
    shutting_down: Arc<AtomicBool>,
    cancel: CancellationToken,
    pre_drain_grace: Duration,
) {
    shutting_down.store(true, Ordering::Relaxed);
    tracing::info!("/ready will return 503 for {pre_drain_grace:?} before draining");
    tokio::time::sleep(pre_drain_grace).await;
    tracing::info!("Pre-drain grace elapsed; starting HTTP drain and stopping background tasks");
    cancel.cancel();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn shutdown_sequence_flips_flag_then_cancels_after_grace() {
        let shutting_down = Arc::new(AtomicBool::new(false));
        let cancel = CancellationToken::new();
        let grace = Duration::from_secs(5);

        let task = tokio::spawn(run_shutdown_sequence(
            shutting_down.clone(),
            cancel.clone(),
            grace,
        ));

        // Yield to let the spawned task run up to the `sleep`.
        tokio::task::yield_now().await;
        assert!(
            shutting_down.load(Ordering::Relaxed),
            "flag flips immediately"
        );
        assert!(!cancel.is_cancelled(), "cancel held until grace elapses");

        tokio::time::advance(grace - Duration::from_millis(1)).await;
        assert!(
            !cancel.is_cancelled(),
            "cancel still pending just before grace"
        );

        tokio::time::advance(Duration::from_millis(2)).await;
        task.await.expect("shutdown sequence completes");
        assert!(cancel.is_cancelled(), "cancel fires after grace");
    }
}
