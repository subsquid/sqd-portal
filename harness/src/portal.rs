//! Black-box portal process: config generation, spawn, readiness wait,
//! SIGTERM on drop (ADR-005 two-phase shutdown, shortened for tests).

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::Context;

use crate::artifact::AssignmentType;
use crate::world::ToyWorld;

pub struct Endpoints {
    pub publisher_port: u16,
    pub registry_port: u16,
    pub hotblocks_port: u16,
    pub http_port: u16,
    /// `Some` turns authorization on: presence of the block is the switch
    /// (REQ-56), so absence has to stay expressible.
    pub control_plane_port: Option<u16>,
}

/// The `auth:` block a CT-10 fixture writes. Limits are spelled as raw
/// YAML lines because each case bounds a different one and the portal defaults
/// the rest.
pub struct Auth {
    pub portal_id: String,
    pub enforcement: &'static str,
    pub limits: Vec<String>,
    /// Sign with `auth.key_path`. The fixture then registers that key and only
    /// that key, so signing with the network identity is refused.
    pub dedicated_key: bool,
    /// `None` writes no `usage:` block at all, which is the phase-2 kill switch
    /// (REQ-60): a portal configured this way measures nothing. `Some` writes
    /// the block with these lines under it.
    pub usage: Option<Vec<String>>,
}

/// Where the fixture writes the dedicated key and where `auth.key_path` points.
pub const AUTH_KEY_FILE: &str = "auth.key";

impl Auth {
    pub fn new(portal_id: impl Into<String>) -> Self {
        Self {
            portal_id: portal_id.into(),
            enforcement: "enforce",
            limits: Vec::new(),
            dedicated_key: false,
            usage: None,
        }
    }

    /// Turns usage measurement on, with every knob defaulted.
    pub fn measuring(mut self) -> Self {
        self.usage.get_or_insert_with(Vec::new);
        self
    }

    /// One `auth.usage:` knob, and measurement on if it was not already.
    pub fn usage(mut self, key: &str, value: impl std::fmt::Display) -> Self {
        self.usage
            .get_or_insert_with(Vec::new)
            .push(format!("    {key}: {value}\n"));
        self
    }

    pub fn dedicated_key(mut self) -> Self {
        self.dedicated_key = true;
        self
    }

    pub fn enforcement(mut self, mode: &'static str) -> Self {
        self.enforcement = mode;
        self
    }

    pub fn limit(mut self, key: &str, value: impl std::fmt::Display) -> Self {
        self.limits.push(format!("    {key}: {value}\n"));
        self
    }

    /// `auth.limits.pacing` (ADR-018).
    pub fn pacing(mut self, mode: &str, pace_real_time: bool) -> Self {
        self.limits.push(format!(
            "    pacing:\n      mode: {mode}\n      pace_real_time: {pace_real_time}\n"
        ));
        self
    }
}

pub fn write_config(
    scratch: &Path,
    world: &ToyWorld,
    e: &Endpoints,
    auth: Option<&Auth>,
) -> anyhow::Result<PathBuf> {
    let mut datasets = String::new();
    for ds in &world.datasets {
        datasets.push_str(&format!("  {}:\n", ds.name));
        let extra_aliases: Vec<&String> = ds.aliases.iter().filter(|a| **a != ds.name).collect();
        if !extra_aliases.is_empty() {
            let quoted: Vec<String> = extra_aliases.iter().map(|a| format!("\"{a}\"")).collect();
            datasets.push_str(&format!("    aliases: [{}]\n", quoted.join(", ")));
        }
        datasets.push_str("    kind: \"evm\"\n");
        if ds.real_time.is_some() {
            datasets.push_str(&format!(
                "    real_time:\n      url: http://127.0.0.1:{}/\n",
                e.hotblocks_port
            ));
        }
    }

    // Loopback keeps the `https` requirement satisfied without a certificate:
    // the block carries client credentials, so the portal refuses plaintext
    // anywhere else.
    let auth_block = match (auth, e.control_plane_port) {
        (Some(c), Some(port)) => format!(
            "auth:\n  \
             control_plane_url: http://127.0.0.1:{port}/authority\n  \
             portal_id: {id}\n  \
             enforcement: {mode}\n{key_path}{limits}{usage}",
            id = c.portal_id,
            mode = c.enforcement,
            key_path = if c.dedicated_key {
                format!("  key_path: {}\n", scratch.join(AUTH_KEY_FILE).display())
            } else {
                String::new()
            },
            limits = if c.limits.is_empty() {
                String::new()
            } else {
                format!("  limits:\n{}", c.limits.concat())
            },
            // Written at all is measurement on, even with nothing under it.
            usage = match &c.usage {
                None => String::new(),
                Some(knobs) => format!("  usage:\n{}", knobs.concat()),
            },
        ),
        _ => String::new(),
    };

    let config = format!(
        r#"hostname: http://127.0.0.1:{http}
streams:
  max_parallel: 64
# Fast penalty decay: an early dial race must not wedge the tiny toy pool for
# minutes. Penalty behavior itself is CT-2's subject, not the smoke's.
workers:
  max_queries_per_worker: 1
  response_timeout_sec: 10
  error_cooldown_max_sec: 1
  timeout_cooldown_max_sec: 1
  verify_responses: true
lifecycle:
  pre_drain_grace_period_sec: 1
  drain_timeout_sec: 2
discovery:
  assignments_url: http://127.0.0.1:{publisher}
  assignments_update_interval_sec: 1
  datasets_update_interval_sec: 600
  chain_update_interval_sec: 60
telemetry:
  send_logs: false
  sentry_is_enabled: false
sqd_network:
  datasets: http://127.0.0.1:{registry}/datasets.yml
  metadata: http://127.0.0.1:{registry}/metadata.yml
  serve: "manual"
datasets:
{datasets}{auth_block}"#,
        http = e.http_port,
        publisher = e.publisher_port,
        registry = e.registry_port,
        datasets = datasets,
        auth_block = auth_block,
    );
    let path = scratch.join("portal.config.yml");
    std::fs::write(&path, config)?;
    Ok(path)
}

pub struct PortalProcess {
    child: Child,
    pub base_url: String,
    pub log_path: PathBuf,
}

pub fn default_binary() -> PathBuf {
    if let Ok(p) = std::env::var("PORTAL_BIN") {
        return PathBuf::from(p);
    }
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../target/debug/sqd-portal")
}

#[allow(clippy::too_many_arguments)]
pub fn spawn(
    scratch: &Path,
    config: &Path,
    portal_key: &Path,
    dummy_client: &Path,
    boot_nodes: &str,
    e: &Endpoints,
    assignment_source: Option<AssignmentType>,
) -> anyhow::Result<PortalProcess> {
    let log_path = scratch.join("portal.log");
    let log = std::fs::File::create(&log_path)?;
    let bin = default_binary();
    anyhow::ensure!(
        bin.exists(),
        "portal binary not found at {} — run `cargo build` in the portal repo or set PORTAL_BIN",
        bin.display()
    );

    let child = Command::new(&bin)
        .current_dir(scratch) // keeps the repo's .env out of dotenv's reach
        .env("CONFIG", config)
        .env("HTTP_LISTEN_ADDR", format!("127.0.0.1:{}", e.http_port))
        .env("KEY_PATH", portal_key)
        .env("RPC_URL", "http://127.0.0.1:9/")
        .env("L1_RPC_URL", "http://127.0.0.1:9/")
        .env("NETWORK", "tethys")
        .env("DUMMY_CLIENT_FILE_PATH", dummy_client)
        .env("BOOT_NODES", boot_nodes)
        .env("PRIVATE_NETWORK", "1")
        .env("RUST_LOG", "info,sqd_portal=debug")
        // Cleared first: unset is what makes the portal follow the network state, so an
        // inherited value would quietly pin it.
        .env_remove("ASSIGNMENT_SOURCE")
        .envs(assignment_source.map(|s| ("ASSIGNMENT_SOURCE", s.to_string())))
        .env_remove("P2P_LISTEN_ADDRS")
        .env_remove("P2P_PUBLIC_ADDRS")
        .env_remove("SENTRY_DSN")
        // Both override the config value, so an inherited one would silently
        // make every exchange unattributable or sign it with an unregistered key.
        .env_remove("PORTAL_ID")
        .env_remove("AUTH_KEY_PATH")
        .stdout(Stdio::from(log.try_clone()?))
        .stderr(Stdio::from(log))
        .spawn()
        .context("spawning portal")?;

    Ok(PortalProcess {
        child,
        base_url: format!("http://127.0.0.1:{}", e.http_port),
        log_path,
    })
}

impl PortalProcess {
    pub async fn wait_ready(&mut self, timeout: Duration) -> anyhow::Result<()> {
        let client = reqwest::Client::new();
        let url = format!("{}/ready", self.base_url);
        let start = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait()? {
                anyhow::bail!(
                    "portal exited early ({status}); log tail:\n{}",
                    self.log_tail(60)
                );
            }
            if let Ok(resp) = client.get(&url).send().await {
                if resp.status().as_u16() == 200 {
                    return Ok(());
                }
            }
            if start.elapsed() > timeout {
                anyhow::bail!(
                    "portal not ready within {timeout:?}; log tail:\n{}",
                    self.log_tail(60)
                );
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// The whole log. An audit that greps for a secret has to read every line
    /// of it, not the tail (INV-38).
    pub fn log_all(&self) -> String {
        std::fs::read_to_string(&self.log_path).unwrap_or_default()
    }

    pub fn log_tail(&self, lines: usize) -> String {
        match std::fs::read_to_string(&self.log_path) {
            Ok(s) => {
                let all: Vec<&str> = s.lines().collect();
                let start = all.len().saturating_sub(lines);
                all[start..].join("\n")
            }
            Err(e) => format!("<no log: {e}>"),
        }
    }

    pub fn terminate(&mut self) {
        let pid = self.child.id().to_string();
        let _ = Command::new("kill").args(["-TERM", &pid]).status();
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if let Ok(Some(_)) = self.child.try_wait() {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for PortalProcess {
    fn drop(&mut self) {
        self.terminate();
    }
}
