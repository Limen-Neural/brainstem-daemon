// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright 2026 Raul Montoya Cardenas

//! Brainstem daemon runtime and config-driven service registry.

use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use neuromod::{NeuroModulators, SpikingNetwork};
use tokio::signal;
use tokio::sync::watch;
use tokio::time;
use tracing::{error, info, warn};

use crate::backend::{
    BackendPair, IngressPacket, NEUROMODULATOR_COUNT, SpikeEvent as LocalSpikeEvent, SpikeSink,
    StimulusSource,
};
use crate::checkpoint::{self, ModelProvenance};
pub use crate::config::{DaemonConfig, RuntimeMode, pub_endpoint};
use crate::health::{
    CheckpointIdentity, FatalCode, HealthEvent, HealthHandle, HealthLimits, HealthSnapshot,
    RuntimeCounters,
};
#[cfg(test)]
use crate::ingress::IngressConfig;
use crate::ingress::{BoundedIngress, MessageClass, OverflowPolicy};
use crate::registry::ServiceRegistry;

/// Env var read by published `corpus-ipc` `ZmqIpcBackend::initialize`.
pub const CORPUS_IPC_READOUT_ENV: &str = "CORPUS_IPC_ZMQ_READOUT_IPC";
/// Legacy name still set by the binary for older tooling; published corpus-ipc ignores it.
pub const LEGACY_SPIKENAUT_READOUT_ENV: &str = "SPIKENAUT_ZMQ_READOUT_IPC";

/// Observable counters from a bounded tick run (smoke / integration harness).
///
/// Marked `#[non_exhaustive]` so added counters stay source-compatible. Construct
/// with [`RuntimeStats::default`] or struct-update syntax:
/// `RuntimeStats { ticks: 1, ..Default::default() }`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RuntimeStats {
    pub ticks: u64,
    /// Scheduler slots dropped by `MissedTickBehavior::Skip` after a late tick.
    ///
    /// `ticks` counts successful network steps; `ticks_skipped` counts
    /// scheduler periods that never ran. The two are not complements: a
    /// consumed tick still steps the network (on queued or zero-filled input),
    /// so `ticks` can keep rising while `ticks_skipped` grows. `run_for_ticks`
    /// / `drive_ticks` have no scheduler interval, so they always report 0.
    pub ticks_skipped: u64,
    pub accepted_batches: u64,
    pub rejected_batches: u64,
    /// Total backend receive failures, including rate-limited repeats.
    pub receive_errors: u64,
    /// Total spike emission failures, including rate-limited repeats.
    pub emit_errors: u64,
    /// Total spikes discarded because their IDs did not fit the wire type.
    pub dropped_spikes: u64,
    /// Tick diagnostics actually emitted after rate limiting.
    pub diagnostic_emissions: u64,
    /// Recurring diagnostic occurrences suppressed by rate limiting.
    pub suppressed_diagnostics: u64,
    pub last_batch_id: Option<u64>,
    pub last_valid_mask: Option<Vec<bool>>,
    pub loaded_checkpoint: Option<ModelProvenance>,
}

impl From<&RuntimeStats> for RuntimeCounters {
    fn from(stats: &RuntimeStats) -> Self {
        Self {
            ticks: stats.ticks,
            ticks_skipped: stats.ticks_skipped,
            accepted_batches: stats.accepted_batches,
            rejected_batches: stats.rejected_batches,
            receive_errors: stats.receive_errors,
            emit_errors: stats.emit_errors,
            dropped_spikes: stats.dropped_spikes,
            diagnostic_emissions: stats.diagnostic_emissions,
            suppressed_diagnostics: stats.suppressed_diagnostics,
        }
    }
}

/// Headless spiking-network daemon.
///
/// Owns the tick loop and delegates I/O to pluggable `StimulusSource` + `SpikeSink`.
pub struct BrainstemDaemon {
    config: DaemonConfig,
    registry: ServiceRegistry,
    backend: BackendPair,
    ingress: BoundedIngress,
    health: HealthHandle,
}

impl BrainstemDaemon {
    /// Build a daemon from configuration using the **stub** backend.
    ///
    /// **This always uses the in-memory stub backend**, even if the `corpus-ipc`
    /// feature is enabled at compile time.
    ///
    /// The live ZMQ backend (when the feature is on) is only constructed by the
    /// binary (`src/bin/brainstem_daemon.rs`), which knows the ports and sets the
    /// required environment variables, then passed via [`Self::with_backend`]
    /// or [`Self::try_with_backend`].
    ///
    /// This is intentional for the temporary decoupling (PR A / issues #10-14).
    /// Library users wanting the real backend must construct the pair themselves
    /// under the feature gate and call [`Self::with_backend`] or
    /// [`Self::try_with_backend`]. Prefer the fallible constructors
    /// ([`Self::try_new`], [`Self::try_with_backend`]) for user-provided
    /// configuration to get a clear validation error instead of a panic.
    pub fn new(config: DaemonConfig) -> Self {
        Self::with_backend(config, init_runtime_default())
    }

    /// Fallibly build a daemon from configuration using the **stub** backend.
    pub fn try_new(config: DaemonConfig) -> Result<Self> {
        Self::try_with_backend(config, init_runtime_default())
    }

    /// Build a daemon with an explicit backend pair (for tests and custom backends).
    ///
    /// # Panics
    ///
    /// Panics if configuration validation fails. Prefer
    /// [`Self::try_with_backend`] for user-provided configuration so callers can
    /// return a clear validation error instead of aborting construction.
    pub fn with_backend(config: DaemonConfig, backend: BackendPair) -> Self {
        Self::try_with_backend(config, backend)
            .unwrap_or_else(|err| panic!("failed to build daemon: {err}"))
    }

    /// Fallibly build a daemon with an explicit backend pair (for tests and custom backends).
    pub fn try_with_backend(mut config: DaemonConfig, backend: BackendPair) -> Result<Self> {
        config.validate()?;
        let ingress = BoundedIngress::new(config.ingress.clone())?;
        let services = std::mem::take(&mut config.services);
        let registry = ServiceRegistry::from_configs(services);
        Ok(Self {
            config,
            registry,
            backend,
            ingress,
            health: HealthHandle::started(HealthLimits::default()),
        })
    }

    /// Return a reference to the config-driven service registry.
    pub fn registry(&self) -> &ServiceRegistry {
        &self.registry
    }

    /// Restore the runtime network from config (live checkpoint or simulation).
    ///
    /// Live mode fails closed: an unreadable or incompatible checkpoint is never
    /// replaced with a blank `with_dimensions()` network.
    pub fn restore_network(&self) -> Result<(SpikingNetwork, ModelProvenance)> {
        checkpoint::restore_network(&self.config)
    }

    /// Cloneable producer handle for in-process classified ingress.
    pub fn ingress(&self) -> BoundedIngress {
        self.ingress.clone()
    }

    /// Clone the health handle (independent of the tick-loop backend lock).
    pub fn health(&self) -> HealthHandle {
        self.health.clone()
    }

    /// Current health snapshot. Does not wait on ingress or `SpikingNetwork::step`.
    pub fn health_snapshot(&self) -> HealthSnapshot {
        self.health.snapshot()
    }

    /// Run the daemon until a termination signal is received.
    ///
    /// Restores the network from config. The binary should prefer
    /// [`Self::run_with_restored_network`] so the checkpoint is read once,
    /// before sockets open.
    pub async fn run(self) -> Result<()> {
        self.run_loop(None).await
    }

    /// Run with a network already restored by the caller (typically the binary).
    ///
    /// This avoids a second disk read after the pre-socket fail-closed check.
    /// Live mode still verifies that `provenance` is a Spikenaut sidecar schema
    /// and that network dimensions match the daemon config, so a blank or
    /// mismatched pair cannot enter the tick loop.
    pub async fn run_with_restored_network(
        self,
        network: SpikingNetwork,
        provenance: ModelProvenance,
    ) -> Result<()> {
        self.run_loop(Some((network, provenance))).await
    }

    async fn run_loop(self, restored: Option<(SpikingNetwork, ModelProvenance)>) -> Result<()> {
        let cfg = self.config;
        let mut backend = self.backend;
        let ingress = self.ingress;
        let health = self.health;

        let (control_stop, control_task) =
            match start_control(cfg.control_bind.as_deref(), health.clone()).await {
                Ok(pair) => pair,
                Err(err) => {
                    abort_startup(&ingress, &mut backend, None, None).await;
                    return Err(err);
                }
            };

        let (mut network, _) = match boot_network(&mut *backend.source, &cfg, &health, restored) {
            Ok(pair) => pair,
            Err(err) => {
                abort_startup(&ingress, &mut backend, control_stop, control_task).await;
                return Err(err);
            }
        };

        let tick_duration = Duration::from_nanos(1_000_000_000 / u64::from(cfg.tick_rate_hz));
        let mut ticker = time::interval(tick_duration);
        ticker.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        let mut skip_tracker = SkipTracker::new(tick_duration);

        let mut stimuli = vec![0.0; cfg.channels];
        let mut spike_buf: Vec<LocalSpikeEvent> = Vec::with_capacity(128);
        let mut stats = RuntimeStats::default();
        let mut diagnostics = TickDiagnostics::default();
        let mut heartbeat = time::interval_at(
            time::Instant::now() + Duration::from_secs(60),
            Duration::from_secs(60),
        );
        heartbeat.set_missed_tick_behavior(time::MissedTickBehavior::Skip);

        let mut shutdown = std::pin::pin!(shutdown_signal());

        loop {
            tokio::select! {
                scheduled = ticker.tick() => {
                    observe_and_record_skips(scheduled, &mut skip_tracker, &mut stats, &mut diagnostics);
                    run_tick_published(
                        &mut *backend.source,
                        &mut network,
                        &mut *backend.sink,
                        &mut stimuli,
                        &mut spike_buf,
                        &ingress,
                        &mut TickReport {
                            health: &health,
                            stats: &mut stats,
                            diagnostics: &mut diagnostics,
                        },
                    );
                }
                _ = heartbeat.tick() => log_heartbeat(&stats),
                _ = &mut shutdown => {
                    info!("Termination signal received, shutting down");
                    health.apply(HealthEvent::BeginDrain);
                    ingress.shutdown();
                    break;
                }
            }
        }

        stop_control(control_stop, control_task).await;
        shutdown_backend(&mut backend);
        Ok(())
    }

    /// Drive a bounded number of ticks without waiting for a termination signal.
    ///
    /// Used by the CPU-only Thalamic → corpus-ipc → Brainstem smoke harness.
    /// Calls [`StimulusSource::initialize`] (same as [`Self::run`]) so a ZMQ
    /// source is connected once. Source shutdown always runs, even when sink
    /// flush fails. Does not bind `control_bind`. The returned
    /// [`RuntimeStats::ticks_skipped`] is always 0: bounded runs drive ticks
    /// directly and have no scheduler interval that could drop slots.
    pub fn run_for_ticks(self, ticks: u64) -> Result<RuntimeStats> {
        let cfg = self.config;
        let mut backend = self.backend;
        let ingress = self.ingress;
        let health = self.health;
        let mut stats = RuntimeStats::default();

        let (mut network, provenance) =
            match boot_network(&mut *backend.source, &cfg, &health, None) {
                Ok(pair) => pair,
                Err(err) => {
                    ingress.shutdown();
                    shutdown_backend(&mut backend);
                    return Err(err);
                }
            };
        stats.loaded_checkpoint = Some(provenance);
        drive_ticks(
            ticks,
            &mut backend,
            &mut network,
            &ingress,
            &health,
            &mut stats,
            cfg.channels,
        );
        finish_bounded_run(&mut backend, &ingress)?;
        Ok(stats)
    }
}

fn shutdown_backend(backend: &mut BackendPair) {
    // Explicit backend lifecycle hooks (flush sink, shutdown source) are invoked
    // for custom backends. Current built-ins are no-ops, but this satisfies
    // CodeAnt/CodeRabbit "missing cleanup" notes.
    if let Err(e) = backend.sink.flush() {
        warn!("Failed to flush spike sink on shutdown: {e}");
    }
    if let Err(e) = backend.source.shutdown() {
        warn!("Failed to shut down stimulus source: {e}");
    }
}

fn drive_ticks(
    ticks: u64,
    backend: &mut BackendPair,
    network: &mut SpikingNetwork,
    ingress: &BoundedIngress,
    health: &HealthHandle,
    stats: &mut RuntimeStats,
    channels: usize,
) {
    let mut stimuli = vec![0.0; channels];
    let mut spike_buf: Vec<LocalSpikeEvent> = Vec::with_capacity(128);
    let mut diagnostics = TickDiagnostics::default();
    for _ in 0..ticks {
        run_tick_published(
            &mut *backend.source,
            network,
            &mut *backend.sink,
            &mut stimuli,
            &mut spike_buf,
            ingress,
            &mut TickReport {
                health,
                stats,
                diagnostics: &mut diagnostics,
            },
        );
    }
}

fn finish_bounded_run(backend: &mut BackendPair, ingress: &BoundedIngress) -> Result<()> {
    let flush_err = backend
        .sink
        .flush()
        .context("failed to flush spike sink")
        .err();
    let shutdown_err = backend
        .source
        .shutdown()
        .context("failed to shut down stimulus source")
        .err();
    ingress.shutdown();
    if let Some(err) = flush_err {
        return Err(err);
    }
    if let Some(err) = shutdown_err {
        return Err(err);
    }
    Ok(())
}

/// Wait for a termination request: `SIGINT` (Ctrl-C) on every platform, plus
/// `SIGTERM` (the default `systemctl stop` / `kill` signal) on Unix.
#[cfg(unix)]
async fn shutdown_signal() {
    use tokio::signal::unix::SignalKind;

    let mut sigterm = match signal::unix::signal(SignalKind::terminate()) {
        Ok(sigterm) => sigterm,
        Err(e) => {
            warn!("Failed to install SIGTERM handler: {e}; only SIGINT will trigger shutdown");
            let _ = signal::ctrl_c().await;
            return;
        }
    };

    tokio::select! {
        _ = signal::ctrl_c() => {}
        _ = sigterm.recv() => {}
    }
}

/// Wait for a termination request. Windows has no `SIGTERM`; `Ctrl-C` is the
/// only graceful-shutdown signal available there.
#[cfg(not(unix))]
async fn shutdown_signal() {
    let _ = signal::ctrl_c().await;
}

/// Internal default backend factory.
///
/// This **always** returns the in-memory stub backend, regardless of Cargo features.
/// The real ZMQ-based backend (when `corpus-ipc` feature is enabled) is constructed
/// explicitly by the binary (`brainstem-daemon`) which knows the spine ports and sets the
/// required environment variable(s), then injected via `BrainstemDaemon::with_backend`.
///
/// Library callers that want the live ZMQ backend must do the same: build the pair
/// themselves (under `#[cfg(feature = "corpus-ipc")]`) and call `with_backend`.
///
/// NOTE: Intentionally always stub for PR A (decoupling). Codacy "MEDIUM RISK" is
/// acknowledged; the contract is documented and the binary is the only path that
/// wires a real backend. This is the intended temporary state.
fn init_runtime_default() -> BackendPair {
    BackendPair::stub()
}

async fn abort_startup(
    ingress: &BoundedIngress,
    backend: &mut BackendPair,
    control_stop: Option<watch::Sender<bool>>,
    control_task: Option<tokio::task::JoinHandle<()>>,
) {
    ingress.shutdown();
    stop_control(control_stop, control_task).await;
    shutdown_backend(backend);
}

async fn start_control(
    bind: Option<&str>,
    health: HealthHandle,
) -> Result<(
    Option<watch::Sender<bool>>,
    Option<tokio::task::JoinHandle<()>>,
)> {
    let Some(bind) = bind else {
        return Ok((None, None));
    };
    let listener = bind_control(bind).await?;
    Ok(spawn_control_task(listener, health))
}

async fn bind_control(bind: &str) -> Result<tokio::net::TcpListener> {
    let addr: SocketAddr = bind
        .parse()
        .with_context(|| format!("invalid control_bind {bind}"))?;
    tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("failed to bind control surface on {addr}"))
}

fn spawn_control_task(
    listener: tokio::net::TcpListener,
    health: HealthHandle,
) -> (
    Option<watch::Sender<bool>>,
    Option<tokio::task::JoinHandle<()>>,
) {
    let (tx, rx) = watch::channel(false);
    let task = tokio::spawn(async move {
        if let Err(e) = crate::control::serve_listener(listener, health, rx).await {
            warn!("control surface stopped: {e}");
        }
    });
    (Some(tx), Some(task))
}

async fn stop_control(
    stop: Option<watch::Sender<bool>>,
    task: Option<tokio::task::JoinHandle<()>>,
) {
    if let Some(tx) = stop {
        let _ = tx.send(true);
    }
    if let Some(task) = task {
        let _ = task.await;
    }
}

fn initialize_source(
    source: &mut dyn StimulusSource,
    cfg: &DaemonConfig,
    health: &HealthHandle,
) -> Result<()> {
    let model_path = cfg.model_path.to_string_lossy();
    if let Err(e) = source.initialize(Some(model_path.as_ref())) {
        health.apply(HealthEvent::InitializationFailed {
            detail: e.to_string(),
        });
        error!("Stimulus source initialization failed: {e}");
        return Err(e).context("failed to initialize stimulus source");
    }
    health.apply(HealthEvent::InitializationCompleted);
    Ok(())
}

fn boot_network(
    source: &mut dyn StimulusSource,
    cfg: &DaemonConfig,
    health: &HealthHandle,
    restored: Option<(SpikingNetwork, ModelProvenance)>,
) -> Result<(SpikingNetwork, ModelProvenance)> {
    initialize_source(source, cfg, health)?;
    let (network, provenance) = match take_restored_network(cfg, restored) {
        Ok(pair) => pair,
        Err(err) => {
            health.apply(HealthEvent::CheckpointRejected {
                detail: err.to_string(),
            });
            return Err(err);
        }
    };
    health.apply(HealthEvent::CheckpointValidated {
        identity: checkpoint_identity(&provenance),
    });
    log_model_provenance(cfg, &provenance);
    Ok((network, provenance))
}

fn checkpoint_identity(provenance: &ModelProvenance) -> CheckpointIdentity {
    let digest = if provenance.content_sha256 == "none" {
        None
    } else {
        Some(provenance.content_sha256.clone())
    };
    CheckpointIdentity {
        id: provenance.model_id.clone(),
        digest,
    }
}

fn packet_carries_input(packet: &IngressPacket) -> bool {
    !packet.stimuli.is_empty()
        || packet
            .modulators
            .as_ref()
            .is_some_and(|mods| !mods.is_empty())
}

/// Whether a backend packet should refresh `input_freshness`.
///
/// Finite rejected packets still count as observed ingress. Non-finite
/// payloads (live or already-`rejected`) are dropped and must not.
fn observes_ingress(packet: &IngressPacket) -> bool {
    packet_carries_input(packet) && crate::ingress::first_non_finite(packet).is_none()
}

fn apply_queue_pressure(health: &HealthHandle, ingress: &BoundedIngress) {
    let metrics = ingress.metrics();
    let cfg = ingress.config();
    let mut depth = 0u64;
    let mut capacity = 0u64;
    for class in MessageClass::ALL {
        depth += u64::try_from(metrics.class(class).depth).unwrap_or(u64::MAX);
        let cap = match cfg.policy(class) {
            OverflowPolicy::Coalesce => 1,
            _ => cfg.capacity(class),
        };
        capacity += u64::try_from(cap).unwrap_or(u64::MAX);
    }
    health.apply(HealthEvent::QueuePressure { depth, capacity });
}

fn log_model_provenance(config: &DaemonConfig, provenance: &ModelProvenance) {
    match config.runtime_mode {
        RuntimeMode::Simulation => {
            warn!(
                schema_id = %provenance.schema_id,
                model_id = %provenance.model_id,
                lif_count = config.lif_count,
                izh_count = config.izh_count,
                channels = config.channels,
                "Simulation mode: blank with_dimensions() network; not a loaded Spikenaut checkpoint"
            );
        }
        RuntimeMode::Live => {
            info!(
                schema_id = %provenance.schema_id,
                model_id = %provenance.model_id,
                path = %provenance.source_path.display(),
                sha256 = %provenance.content_sha256,
                encoder = provenance.encoder.as_deref().unwrap_or("-"),
                source = provenance.source.as_deref().unwrap_or("-"),
                lineage = provenance.frozen_lineage.as_deref().unwrap_or("-"),
                lif_count = config.lif_count,
                izh_count = config.izh_count,
                channels = config.channels,
                "Loaded Spikenaut checkpoint; entering tick loop"
            );
        }
    }
}

fn take_restored_network(
    cfg: &DaemonConfig,
    restored: Option<(SpikingNetwork, ModelProvenance)>,
) -> Result<(SpikingNetwork, ModelProvenance)> {
    let (network, provenance) = match restored {
        Some(pair) => pair,
        None => checkpoint::restore_network(cfg)
            .context("failed to restore runtime network before entering the tick loop")?,
    };
    validate_restored_pair(cfg, &network, &provenance)?;
    Ok((network, provenance))
}

fn validate_restored_pair(
    cfg: &DaemonConfig,
    network: &SpikingNetwork,
    provenance: &ModelProvenance,
) -> Result<()> {
    match cfg.runtime_mode {
        RuntimeMode::Live => {
            if provenance.schema_id != checkpoint::SCHEMA_ID {
                bail!(
                    "live mode requires a validated Spikenaut checkpoint (schema {}), got {}",
                    checkpoint::SCHEMA_ID,
                    provenance.schema_id
                );
            }
        }
        RuntimeMode::Simulation => {
            if provenance.schema_id != checkpoint::SIMULATION_SCHEMA_ID {
                bail!(
                    "simulation mode requires schema {}, got {}",
                    checkpoint::SIMULATION_SCHEMA_ID,
                    provenance.schema_id
                );
            }
        }
    }
    let restored = (
        network.neurons.len(),
        network.iz_neurons.len(),
        network.num_channels,
    );
    if restored != (cfg.lif_count, cfg.izh_count, cfg.channels) {
        bail!(
            "restored network dimensions ({}/{}/{}) do not match config lif_count/izh_count/channels ({}/{}/{})",
            restored.0,
            restored.1,
            restored.2,
            cfg.lif_count,
            cfg.izh_count,
            cfg.channels
        );
    }
    Ok(())
}

// Trait-based tick loop (works with or without corpus-ipc feature)

/// Counts scheduler slots that `MissedTickBehavior::Skip` drops.
///
/// `Interval::tick()` returns the *scheduled* instant of the slot it fires,
/// and with `Skip` consecutive returned instants are always whole periods
/// apart. The slots dropped between two consumed ticks are therefore
/// `(scheduled_n - scheduled_{n-1}) / period - 1`. A catch-up burst (lateness
/// within Tokio's ~5 ms tolerance) produces one-period gaps and counts 0, so
/// only slots Tokio really dropped are counted — this does not reproduce
/// Tokio's tolerance and never counts a skipped slot that did not happen.
/// Nothing is replayed; cadence stays aligned to the original schedule.
struct SkipTracker {
    period: Duration,
    last_scheduled: Option<time::Instant>,
}

impl SkipTracker {
    fn new(period: Duration) -> Self {
        Self {
            period,
            last_scheduled: None,
        }
    }

    /// Observe the scheduled instant of one consumed tick and return the
    /// number of scheduler slots dropped since the previous consumed tick.
    /// Returns 0 on the first observation, on non-monotonic input, and when
    /// `period` is zero.
    fn observe(&mut self, scheduled: time::Instant) -> u64 {
        let Some(previous) = self.last_scheduled.replace(scheduled) else {
            return 0;
        };
        skipped_slots(scheduled.saturating_duration_since(previous), self.period)
    }
}

/// Slots dropped between two consecutive consumed scheduled instants: the
/// whole periods elapsed in `gap` minus the one slot that did run.
/// Saturates rather than overflowing or wrapping.
fn skipped_slots(gap: Duration, period: Duration) -> u64 {
    let period_nanos = period.as_nanos();
    if period_nanos == 0 {
        return 0;
    }
    // Subtract the consumed slot before clamping so extreme gaps saturate to
    // u64::MAX rather than u64::MAX - 1.
    let periods = (gap.as_nanos() / period_nanos).saturating_sub(1);
    u64::try_from(periods).unwrap_or(u64::MAX)
}

/// Health reporter plus smoke counters updated together on every tick.
struct TickReport<'a> {
    health: &'a HealthHandle,
    stats: &'a mut RuntimeStats,
    diagnostics: &'a mut TickDiagnostics,
}

const DIAGNOSTIC_INTERVAL: u64 = 1_000;
/// Floor for diagnostic re-emission so high tick rates cannot flood logs.
const DIAGNOSTIC_MIN_GAP: Duration = Duration::from_secs(1);
/// Stable limiter identity for non-finite ingress warnings.
///
/// Must not include the offending vector index: [`OccurrenceLimiter::record`]
/// resets counters on a key change, so keying by the formatted message would let
/// a source that alternates NaN between indices bypass the count interval and
/// the one-second minimum gap.
const NON_FINITE_DIAGNOSTIC_CATEGORY: &str = "rejected non-finite ingress";
/// Stable limiter identity for scheduler-skip warnings.
///
/// Must not include the varying skip count, lateness, or message text:
/// [`OccurrenceLimiter::record`] resets counters on a key change, so a
/// per-wakeup key would bypass the count interval and the one-second minimum
/// gap.
const SCHEDULER_SKIP_DIAGNOSTIC_CATEGORY: &str = "scheduler skipped ticks";

#[derive(Debug)]
struct OccurrenceLimiter {
    interval: u64,
    min_gap: Duration,
    occurrences: u64,
    emitted: u64,
    last_key: Option<String>,
    last_emitted_at: Option<time::Instant>,
}

impl OccurrenceLimiter {
    fn new(interval: u64, min_gap: Duration) -> Self {
        Self {
            interval,
            min_gap,
            occurrences: 0,
            emitted: 0,
            last_key: None,
            last_emitted_at: None,
        }
    }

    /// Return the number suppressed since the preceding emission.
    ///
    /// The key is a stable category or the exact error text. A new identity
    /// resets suppression immediately; repeat emissions still require both
    /// the count interval and `min_gap`. Retain only the most recent key.
    fn record(&mut self, key: &str, now: time::Instant) -> Option<u64> {
        if self.last_key.as_deref() != Some(key) {
            self.occurrences = 0;
            self.emitted = 0;
            key.clone_into(self.last_key.get_or_insert_with(String::new));
            self.last_emitted_at = None;
        }
        self.occurrences = self.occurrences.saturating_add(1);
        let count_due =
            self.occurrences == 1 || (self.occurrences - 1).is_multiple_of(self.interval);
        let time_due = match self.last_emitted_at {
            None => true,
            Some(prev) => now.saturating_duration_since(prev) >= self.min_gap,
        };
        if self.occurrences == 1 || (count_due && time_due) {
            let suppressed = self.occurrences.saturating_sub(self.emitted + 1);
            self.emitted = self.occurrences;
            self.last_emitted_at = Some(now);
            Some(suppressed)
        } else {
            None
        }
    }

    #[cfg(test)]
    fn suppressed(&self) -> u64 {
        self.occurrences.saturating_sub(self.emitted)
    }
}

/// Non-finite offender in a live backend packet, or `None` when the packet is
/// already `rejected` (left to the existing `rejected_batches` accounting) or
/// carries only finite values. Flattens the backend-gate condition so the check
/// is a single `Option` combinator instead of a multi-branch `let`-chain.
fn backend_non_finite(packet: &IngressPacket) -> Option<crate::ingress::NonFiniteInput> {
    if packet.rejected {
        return None;
    }
    crate::ingress::first_non_finite(packet)
}

/// Record one non-finite ingress rejection: bump `rejected_batches`, format the
/// shared diagnostic message, and emit-or-suppress through the bounded
/// `non_finite` rate limiter. Shared by both fail-closed gates in `run_tick`
/// (backend packet and drained packet) so the counting/logging is byte-for-byte
/// identical. Callers own the surrounding control flow (dropping the backend
/// packet, or the `TickSucceeded` + early return on the drained gate).
fn record_non_finite_rejection(
    offender: crate::ingress::NonFiniteInput,
    stats: &mut RuntimeStats,
    diagnostics: &mut TickDiagnostics,
) {
    stats.rejected_batches += 1;
    let msg = format!("Rejected non-finite ingress: {offender}");
    let now = time::Instant::now();
    match diagnostics
        .non_finite
        .record(NON_FINITE_DIAGNOSTIC_CATEGORY, now)
    {
        Some(suppressed) => {
            stats.diagnostic_emissions = stats.diagnostic_emissions.saturating_add(1);
            warn!(total = stats.rejected_batches, suppressed, "{msg}");
        }
        None => {
            stats.suppressed_diagnostics = stats.suppressed_diagnostics.saturating_add(1);
        }
    }
}

/// Record scheduler slots dropped since the previous consumed tick.
///
/// Saturating-adds `skipped` into `stats.ticks_skipped` and emits (or counts
/// suppression of) a rate-limited warning through the `scheduler_skip`
/// limiter. Called only when `skipped > 0`, so on-time ticks and Tokio
/// catch-up bursts take no extra work and no health lock. Every dropped slot
/// is counted whether the diagnostic is emitted or suppressed.
fn record_scheduler_skips(
    skipped: u64,
    stats: &mut RuntimeStats,
    diagnostics: &mut TickDiagnostics,
) {
    stats.ticks_skipped = stats.ticks_skipped.saturating_add(skipped);
    let now = time::Instant::now();
    match diagnostics
        .scheduler_skip
        .record(SCHEDULER_SKIP_DIAGNOSTIC_CATEGORY, now)
    {
        Some(suppressed) => {
            stats.diagnostic_emissions = stats.diagnostic_emissions.saturating_add(1);
            warn!(
                skipped_this_wakeup = skipped,
                ticks_skipped = stats.ticks_skipped,
                suppressed,
                "scheduler skipped ticks (MissedTickBehavior::Skip dropped late slots)"
            );
        }
        None => {
            stats.suppressed_diagnostics = stats.suppressed_diagnostics.saturating_add(1);
        }
    }
}

/// Count scheduler slots dropped since the previous consumed tick, if any.
///
/// The cheap path for on-time ticks and Tokio catch-up bursts: no stats
/// update, no diagnostic occurrence, no extra work in the select arm.
fn observe_and_record_skips(
    scheduled: time::Instant,
    tracker: &mut SkipTracker,
    stats: &mut RuntimeStats,
    diagnostics: &mut TickDiagnostics,
) {
    let skipped = tracker.observe(scheduled);
    if skipped > 0 {
        record_scheduler_skips(skipped, stats, diagnostics);
    }
}

/// Periodic `info!` summary of the runtime counters.
fn log_heartbeat(stats: &RuntimeStats) {
    info!(
        ticks = stats.ticks,
        ticks_skipped = stats.ticks_skipped,
        accepted_batches = stats.accepted_batches,
        rejected_batches = stats.rejected_batches,
        receive_errors = stats.receive_errors,
        emit_errors = stats.emit_errors,
        dropped_spikes = stats.dropped_spikes,
        diagnostic_emissions = stats.diagnostic_emissions,
        suppressed_diagnostics = stats.suppressed_diagnostics,
        "runtime heartbeat and shed summary"
    );
}

/// Count accepted/rejected batches and admit onto class queues.
///
/// Already-rejected packets with a non-finite payload are counted once here
/// and not admitted, so the drained-packet gate cannot increment
/// `rejected_batches` again. Finite rejected packets still admit.
fn account_and_admit_backend_packet(
    packet: IngressPacket,
    stats: &mut RuntimeStats,
    ingress: &BoundedIngress,
) {
    if packet.rejected {
        stats.rejected_batches += 1;
        if crate::ingress::first_non_finite(&packet).is_none() {
            ingress.admit_backend_packet(packet);
        }
        return;
    }
    if packet.batch_id.is_some() {
        stats.accepted_batches += 1;
        stats.last_batch_id = packet.batch_id;
        stats.last_valid_mask.clone_from(&packet.valid_mask);
    }
    ingress.admit_backend_packet(packet);
}

#[derive(Debug)]
struct TickDiagnostics {
    receive: OccurrenceLimiter,
    emit: OccurrenceLimiter,
    dropped: OccurrenceLimiter,
    non_finite: OccurrenceLimiter,
    scheduler_skip: OccurrenceLimiter,
}

impl TickDiagnostics {
    /// Count-based limiter for tests (`min_gap` is zero so emission is deterministic).
    #[cfg(test)]
    fn new(interval: u64) -> Self {
        Self {
            receive: OccurrenceLimiter::new(interval, Duration::ZERO),
            emit: OccurrenceLimiter::new(interval, Duration::ZERO),
            dropped: OccurrenceLimiter::new(interval, Duration::ZERO),
            non_finite: OccurrenceLimiter::new(interval, Duration::ZERO),
            scheduler_skip: OccurrenceLimiter::new(interval, Duration::ZERO),
        }
    }

    #[cfg(test)]
    fn suppressed_total(&self) -> u64 {
        self.receive.suppressed()
            + self.emit.suppressed()
            + self.dropped.suppressed()
            + self.non_finite.suppressed()
            + self.scheduler_skip.suppressed()
    }
}

impl Default for TickDiagnostics {
    fn default() -> Self {
        Self {
            receive: OccurrenceLimiter::new(DIAGNOSTIC_INTERVAL, DIAGNOSTIC_MIN_GAP),
            emit: OccurrenceLimiter::new(DIAGNOSTIC_INTERVAL, DIAGNOSTIC_MIN_GAP),
            dropped: OccurrenceLimiter::new(DIAGNOSTIC_INTERVAL, DIAGNOSTIC_MIN_GAP),
            non_finite: OccurrenceLimiter::new(DIAGNOSTIC_INTERVAL, DIAGNOSTIC_MIN_GAP),
            scheduler_skip: OccurrenceLimiter::new(DIAGNOSTIC_INTERVAL, DIAGNOSTIC_MIN_GAP),
        }
    }
}

/// Run one tick, then publish the cumulative counters to the health handle.
///
/// Publishing is one in-memory event (no I/O, no backend lock) applied on every
/// exit path of the tick, so scrapers see failures even when a tick returns early.
fn run_tick_published(
    source: &mut dyn StimulusSource,
    network: &mut SpikingNetwork,
    sink: &mut dyn SpikeSink,
    stimuli: &mut [f32],
    spike_buf: &mut Vec<LocalSpikeEvent>,
    ingress: &BoundedIngress,
    report: &mut TickReport<'_>,
) {
    run_tick(source, network, sink, stimuli, spike_buf, ingress, report);
    let counters = RuntimeCounters::from(&*report.stats);
    report
        .health
        .apply(HealthEvent::CountersPublished(counters));
}

fn receive_backend_packet(
    source: &mut dyn StimulusSource,
    stats: &mut RuntimeStats,
    diagnostics: &mut TickDiagnostics,
) -> Option<IngressPacket> {
    match source.next_ingress() {
        Ok(packet) => packet,
        Err(e) => {
            stats.receive_errors = stats.receive_errors.saturating_add(1);
            stats.rejected_batches += 1;
            let msg = format!("{e}");
            let now = time::Instant::now();
            match diagnostics.receive.record(&msg, now) {
                Some(suppressed) => {
                    stats.diagnostic_emissions = stats.diagnostic_emissions.saturating_add(1);
                    warn!(
                        total = stats.receive_errors,
                        suppressed, "Failed to receive from stimulus source: {msg}"
                    );
                }
                None => {
                    stats.suppressed_diagnostics = stats.suppressed_diagnostics.saturating_add(1);
                }
            }
            None
        }
    }
}

fn run_tick(
    source: &mut dyn StimulusSource,
    network: &mut SpikingNetwork,
    sink: &mut dyn SpikeSink,
    stimuli: &mut [f32],
    spike_buf: &mut Vec<LocalSpikeEvent>,
    ingress: &BoundedIngress,
    report: &mut TickReport<'_>,
) {
    let TickReport {
        health,
        stats,
        diagnostics,
    } = report;
    let backend_packet = receive_backend_packet(source, stats, diagnostics);

    // Fail-closed finite gate: a live packet carrying any non-finite stimulus
    // or modulator (NaN/+/-Inf) is rejected and counted here, before it can
    // reach `network.step` (which errors on non-finite and would be treated as
    // fatal). Modulators are validated before any held/cached or network state
    // is updated. An already-`rejected` packet is left to the existing
    // `rejected_batches` accounting below and is not admitted when it also
    // carries a non-finite payload, so the drained-packet gate cannot count
    // it a second time. Finite inputs are untouched.
    let mut backend_packet = backend_packet;
    if let Some(offender) = backend_packet.as_ref().and_then(backend_non_finite) {
        record_non_finite_rejection(offender, stats, diagnostics);
        // Drop the packet for this tick: skip IngressObserved, do not
        // admit/enqueue it, and do not count it accepted. The tick still
        // drains anything already queued. `decode_inputs` copies that
        // sensory vector and zero-fills only the channels it does not cover.
        backend_packet = None;
    }

    if backend_packet.as_ref().is_some_and(observes_ingress) {
        health.apply(HealthEvent::IngressObserved);
    }

    // Admit through bounded class queues so a bursty backend cannot grow
    // unbounded in-process, then drain control-first for this tick.
    // `None` (skip or error) does not enqueue a placeholder that could evict
    // in-process sensory. decode_inputs zero-fills when drain yields no stimuli.
    if let Some(packet) = backend_packet {
        account_and_admit_backend_packet(packet, stats, ingress);
    }
    let drained = ingress.drain_for_tick();
    observe_control_envelopes(&drained.control);
    let packet = drained.into_packet();
    apply_queue_pressure(health, ingress);

    // Second fail-closed finite gate, on the drained/merged packet. The
    // backend-packet gate above only sees `source.next_ingress()`; packets
    // injected through the public `BoundedIngress` handle
    // (`BrainstemDaemon::ingress()` -> `enqueue`/`try_enqueue`) never pass it
    // and surface only here, in the drained packet. This drained packet is the
    // single choke point through which both the admitted-backend path and the
    // direct-enqueue path flow, so validating it before `decode_inputs` closes
    // the direct-ingress path required by issue #66. Modulators are validated
    // here too, before any held/cached or network state is updated.
    if let Some(offender) = crate::ingress::first_non_finite(&packet) {
        record_non_finite_rejection(offender, stats, diagnostics);
        // Skip the step for this tick without touching the network: do not call
        // `network.step`, do not count a successful tick (`stats.ticks`), and do
        // not emit a spike batch for the rejected input. The daemon stays live
        // and keeps ticking (not fatal), mirroring the safe no-step exit used
        // when there is nothing valid to publish.
        health.apply(HealthEvent::TickSucceeded);
        return;
    }

    let modulators = decode_inputs(&packet, stimuli);

    // Note: decode_inputs already zero-fills any remaining channels when packet.stimuli is shorter.

    // `step` is the thread-local RNG wrapper around 0.7 `step_with_rng`.
    // The generator is not stored on the network and is not checkpointed.
    let spike_ids = match network.step(stimuli, &modulators) {
        Ok(spikes) => spikes,
        Err(e) => {
            error!("Network step failed: {e}");
            health.apply(HealthEvent::Fatal {
                code: FatalCode::Unspecified,
                detail: e.to_string(),
            });
            return;
        }
    };
    stats.ticks += 1;
    publish_spike_batch(&spike_ids, spike_buf, sink, report);
}

fn publish_spike_batch(
    spike_ids: &[usize],
    spike_buf: &mut Vec<LocalSpikeEvent>,
    sink: &mut dyn SpikeSink,
    report: &mut TickReport<'_>,
) {
    // Single timestamp for both per-spike time and batch metadata (keeps them consistent).
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let dropped = prepare_spike_batch(spike_ids, spike_buf, now);
    let TickReport {
        health,
        stats,
        diagnostics,
    } = report;
    if dropped > 0 {
        record_dropped_spikes(dropped, stats, &mut diagnostics.dropped);
    }

    if spike_buf.is_empty() && !spike_ids.is_empty() {
        // Had spikes from network but all IDs were out of u16 range (dropped).
        // Nothing valid to publish; skip to avoid empty batch for dropped case.
        health.apply(HealthEvent::TickSucceeded);
        return;
    }

    // Emit the batch for this tick.
    // - May be empty if no neurons fired this tick (original behavior for some
    //   downstream consumers that expect a message per tick).
    // - We deliberately do not suppress empty batches here to keep test
    //   expectations (CollectingSpikeSink) and wire behavior stable.
    if let Err(e) = sink.emit(spike_buf, now) {
        stats.emit_errors = stats.emit_errors.saturating_add(1);
        let msg = format!("{e}");
        let now_diag = time::Instant::now();
        match diagnostics.emit.record(&msg, now_diag) {
            Some(suppressed) => {
                stats.diagnostic_emissions = stats.diagnostic_emissions.saturating_add(1);
                error!(
                    total = stats.emit_errors,
                    suppressed, "Failed to emit spikes: {msg}"
                );
            }
            None => {
                stats.suppressed_diagnostics = stats.suppressed_diagnostics.saturating_add(1);
            }
        }
        health.apply(HealthEvent::Fatal {
            code: FatalCode::Unspecified,
            detail: e.to_string(),
        });
        return;
    }
    health.apply(HealthEvent::TickSucceeded);
}

fn prepare_spike_batch(
    spike_ids: &[usize],
    spike_buf: &mut Vec<LocalSpikeEvent>,
    batch_time: Duration,
) -> usize {
    let time = batch_time.as_millis() as u32;
    spike_buf.clear();
    for &id in spike_ids {
        if let Ok(channel) = u16::try_from(id) {
            spike_buf.push(LocalSpikeEvent {
                channel,
                time,
                strength: 1.0,
            });
        }
    }
    spike_ids.len() - spike_buf.len()
}

fn record_dropped_spikes(
    dropped: usize,
    stats: &mut RuntimeStats,
    limiter: &mut OccurrenceLimiter,
) {
    stats.dropped_spikes = stats.dropped_spikes.saturating_add(dropped as u64);
    let msg = "dropped spikes with out-of-range IDs";
    match limiter.record(msg, time::Instant::now()) {
        Some(suppressed) => {
            stats.diagnostic_emissions = stats.diagnostic_emissions.saturating_add(1);
            warn!(
                dropped_this_tick = dropped,
                total_dropped_spikes = stats.dropped_spikes,
                suppressed,
                "{msg} (network may be larger than u16)"
            );
        }
        None => {
            stats.suppressed_diagnostics = stats.suppressed_diagnostics.saturating_add(1);
        }
    }
}

/// Observe drained in-band control/safety envelopes.
///
/// LIM-1216 bounds and prioritizes this class so it cannot starve behind bulk
/// telemetry. There is no network control actuator in this crate; OS
/// `SIGINT`/`SIGTERM` remain the live shutdown path. Callers that inject
/// control packets can inspect `DrainedTick.control` via `drain_for_tick`.
fn observe_control_envelopes(packets: &[IngressPacket]) {
    if packets.is_empty() {
        return;
    }
    info!(
        count = packets.len(),
        "observed in-band control envelopes (no network actuator; OS signals remain shutdown)"
    );
}

/// decode_inputs now takes an IngressPacket.
/// When packet.modulators is None (the common stub path in PR A), we return defaults.
/// This mirrors the previous "short readout" fallback behavior.
fn decode_inputs(packet: &IngressPacket, stimuli: &mut [f32]) -> NeuroModulators {
    let readout = &packet.stimuli;
    let channels = stimuli.len();
    let upto = readout.len().min(channels);
    stimuli[..upto].copy_from_slice(&readout[..upto]);
    if readout.len() < channels {
        stimuli[upto..].fill(0.0);
    }
    if let Some(mask) = packet.valid_mask.as_ref() {
        for (idx, valid) in mask.iter().enumerate().take(channels) {
            if !*valid {
                stimuli[idx] = 0.0;
            }
        }
    }

    match packet.modulators.as_ref() {
        Some(mods) if mods.len() >= NEUROMODULATOR_COUNT => {
            return NeuroModulators {
                dopamine: mods[0],
                serotonin: mods[1],
                acetylcholine: mods[2],
                norepinephrine: mods[3],
            };
        }
        _ => {}
    }

    // No modulators provided (or short) → defaults.
    // Comment: this is the hot path for stub backends in the temporary decoupling.
    NeuroModulators::default()
}

// Test hook so we can drive the tick logic from unit tests without making run_tick public.
#[cfg(test)]
pub(crate) fn run_tick_for_test(
    source: &mut dyn StimulusSource,
    network: &mut SpikingNetwork,
    sink: &mut dyn SpikeSink,
    stimuli: &mut [f32],
    spike_buf: &mut Vec<LocalSpikeEvent>,
) {
    let ingress = BoundedIngress::new(IngressConfig::default()).expect("default ingress");
    let health = HealthHandle::started(HealthLimits::default());
    run_tick(
        source,
        network,
        sink,
        stimuli,
        spike_buf,
        &ingress,
        &mut TickReport {
            health: &health,
            stats: &mut RuntimeStats::default(),
            diagnostics: &mut TickDiagnostics::default(),
        },
    );
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::backend::CollectingSpikeSink;
    use crate::registry::ServiceConfig;

    fn sample_config() -> DaemonConfig {
        DaemonConfig {
            tick_rate_hz: 1000,
            log_level: "info".to_string(),
            spine_sub_port: 5555,
            spine_pub_port: 5556,
            spine_pub_bind_host: "127.0.0.1".to_string(),
            spine_pub_sndhwm: 1000,
            spine_pub_linger_ms: 0,
            spine_pub_send_empty_batches: true,
            model_path: PathBuf::from("/tmp/model.mem"),
            lif_count: 16,
            izh_count: 5,
            channels: 16,
            runtime_mode: RuntimeMode::Simulation,
            services: vec![
                ServiceConfig::named("telemetry"),
                ServiceConfig::named("critic-ipc"),
            ],
            ingress: IngressConfig::default(),
            control_bind: None,
        }
    }

    fn tagged_packet(tag: f32) -> IngressPacket {
        IngressPacket {
            stimuli: vec![tag],
            modulators: None,
            ..Default::default()
        }
    }

    /// Shared expectation after 25 same-key diagnostic occurrences at limiter
    /// interval 10: emitted at occurrences 1, 11, and 21, so 3 emissions and
    /// 22 suppressions; `suppressed()` reports only occurrences since the last
    /// emission (25 - 21 = 4).
    fn assert_interval_10_emission_pattern(stats: &RuntimeStats, diagnostics: &TickDiagnostics) {
        assert_eq!(stats.diagnostic_emissions, 3);
        assert_eq!(stats.suppressed_diagnostics, 22);
        assert_eq!(diagnostics.suppressed_total(), 4);
    }

    fn write_config_toml(stem: &str, body: &str) -> PathBuf {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join("daemon-test-toml");
        std::fs::create_dir_all(&dir).expect("create test-toml dir");
        let path = dir.join(format!(
            "{stem}-{}-{:?}.toml",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::write(&path, body).expect("write test toml");
        path
    }

    #[test]
    fn daemon_builds_registry_from_config() {
        let daemon = BrainstemDaemon::new(sample_config());
        assert_eq!(daemon.registry().len(), 2);
        assert!(daemon.registry().contains("telemetry"));
        assert!(daemon.registry().contains("critic-ipc"));
    }

    #[test]
    fn daemon_is_live_not_ready_before_run() {
        let daemon = BrainstemDaemon::new(sample_config());
        let snap = daemon.health_snapshot();
        assert!(snap.live);
        assert!(!snap.ready);
        assert_eq!(snap.phase, crate::health::HealthPhase::Starting);
        assert!(!snap.reasons.is_empty());
    }

    #[test]
    fn daemon_ignores_disabled_services() {
        let mut cfg = sample_config();
        cfg.services.push(ServiceConfig {
            name: "mining-adapter".to_string(),
            enabled: false,
        });
        let daemon = BrainstemDaemon::new(cfg);
        assert!(!daemon.registry().contains("mining-adapter"));
    }

    #[test]
    fn decode_inputs_fills_stimuli() {
        let packet = IngressPacket {
            stimuli: vec![0.1, 0.2, 0.3, 0.4],
            modulators: None,
            ..Default::default()
        };
        let mut stimuli = vec![0.0; 4];
        let _mods = decode_inputs(&packet, &mut stimuli);
        assert_eq!(stimuli, vec![0.1, 0.2, 0.3, 0.4]);
    }

    #[test]
    fn decode_inputs_takes_modulators_when_present() {
        let packet = IngressPacket {
            stimuli: vec![0.0; 4],
            modulators: Some(vec![0.5, 0.6, 0.7, 0.8]),
            ..Default::default()
        };
        let mut stimuli = vec![0.0; 4];
        let mods = decode_inputs(&packet, &mut stimuli);
        assert_eq!(mods.dopamine, 0.5);
        assert_eq!(mods.serotonin, 0.6);
        assert_eq!(mods.acetylcholine, 0.7);
        assert_eq!(mods.norepinephrine, 0.8);
    }

    #[test]
    fn decode_inputs_ignores_extra_modulator_tail() {
        let packet = IngressPacket {
            stimuli: vec![0.0; 2],
            modulators: Some(vec![0.1, 0.2, 0.3, 0.4, 0.9]),
            ..Default::default()
        };
        let mut stimuli = vec![0.0; 2];
        let mods = decode_inputs(&packet, &mut stimuli);
        assert_eq!(
            mods,
            NeuroModulators {
                dopamine: 0.1,
                serotonin: 0.2,
                acetylcholine: 0.3,
                norepinephrine: 0.4,
            }
        );
    }

    #[test]
    fn decode_inputs_defaults_modulators_when_short() {
        let packet = IngressPacket {
            stimuli: vec![0.1, 0.2],
            modulators: None,
            ..Default::default()
        };
        let mut stimuli = vec![0.0; 4];
        let mods = decode_inputs(&packet, &mut stimuli);
        assert_eq!(stimuli, vec![0.1, 0.2, 0.0, 0.0]);
        assert_eq!(mods, NeuroModulators::default());
    }

    #[test]
    fn decode_inputs_zeros_invalid_channels() {
        let packet = IngressPacket {
            stimuli: vec![1.0, 0.5, 0.25, 0.1],
            modulators: None,
            valid_mask: Some(vec![true, false, true, true]),
            batch_id: Some(1),
            timestamp_ns: Some(1),
            ..Default::default()
        };
        let mut stimuli = vec![0.0; 4];
        let _mods = decode_inputs(&packet, &mut stimuli);
        assert_eq!(stimuli, vec![1.0, 0.0, 0.25, 0.1]);
    }

    #[test]
    fn daemon_allows_u16_max_total_neurons() {
        let mut cfg = sample_config();
        cfg.lif_count = u16::MAX as usize;
        cfg.izh_count = 0;

        let daemon = BrainstemDaemon::try_with_backend(cfg, BackendPair::stub());

        assert!(daemon.is_ok());
    }

    #[test]
    fn daemon_rejects_total_neurons_above_u16_max() {
        let mut cfg = sample_config();
        cfg.lif_count = u16::MAX as usize;
        cfg.izh_count = 1;

        let err = match BrainstemDaemon::try_with_backend(cfg, BackendPair::stub()) {
            Ok(_) => panic!("expected invalid neuron count to fail"),
            Err(err) => err,
        };
        let message = err.to_string();

        assert!(
            message.contains("lif_count + izh_count") && message.contains("exceeds u16::MAX"),
            "unexpected error: {message}"
        );
    }

    #[test]
    fn daemon_rejects_neuron_count_usize_overflow() {
        let mut cfg = sample_config();
        cfg.lif_count = usize::MAX;
        cfg.izh_count = 1;

        let err = match BrainstemDaemon::try_with_backend(cfg, BackendPair::stub()) {
            Ok(_) => panic!("expected usize overflow to fail"),
            Err(err) => err,
        };
        let message = err.to_string();

        assert!(
            message.contains("overflows usize"),
            "unexpected error: {message}"
        );
    }

    #[test]
    fn live_restore_fails_closed_without_replacing_with_blank_network() {
        let mut cfg = sample_config();
        cfg.runtime_mode = RuntimeMode::Live;
        cfg.izh_count = 0;
        cfg.model_path = PathBuf::from("/no/such/snn_model.json");
        let daemon = BrainstemDaemon::try_new(cfg).expect("construction does not load weights");
        let err = match daemon.restore_network() {
            Ok(_) => panic!("live mode must fail closed"),
            Err(err) => err,
        };
        let message = err.to_string();
        assert!(
            message.contains("checkpoint not found"),
            "unexpected error: {message}"
        );
    }

    #[tokio::test]
    async fn run_fails_before_tick_loop_when_live_checkpoint_is_missing() {
        let mut cfg = sample_config();
        cfg.runtime_mode = RuntimeMode::Live;
        cfg.izh_count = 0;
        cfg.model_path = PathBuf::from("/no/such/snn_model.json");
        let daemon = BrainstemDaemon::try_new(cfg).unwrap();
        let ingress = daemon.ingress();
        let result = tokio::time::timeout(Duration::from_millis(500), daemon.run()).await;
        let inner = result.expect("run must return immediately rather than tick");
        assert!(inner.is_err());
        assert!(
            ingress.is_shutdown(),
            "startup failure must close ingress so blocked producers do not wait out block_timeout_ms"
        );
    }

    #[test]
    fn constructor_rejects_invalid_tick_rate_before_runtime_exists() {
        let mut cfg = sample_config();
        cfg.tick_rate_hz = 0;
        let err = BrainstemDaemon::try_new(cfg)
            .err()
            .expect("invalid tick rate");
        assert!(err.to_string().contains("tick_rate_hz"));
    }

    #[tokio::test]
    async fn run_unblocks_waiting_producer_when_startup_fails() {
        use crate::ingress::{EnqueueOutcome, MessageClass, OverflowPolicy};
        use std::sync::mpsc;
        use std::thread;

        let mut cfg = sample_config();
        cfg.runtime_mode = RuntimeMode::Live;
        cfg.izh_count = 0;
        cfg.model_path = PathBuf::from("/no/such/snn_model.json");
        cfg.ingress.control_policy = OverflowPolicy::BlockTimeout;
        cfg.ingress.control_capacity = 1;
        cfg.ingress.block_timeout_ms = 60_000;
        let daemon = BrainstemDaemon::try_new(cfg).unwrap();
        let ingress = daemon.ingress();
        assert!(
            ingress
                .enqueue(MessageClass::Control, tagged_packet(1.0))
                .accepted()
        );

        let producer = ingress.clone();
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let _ = tx.send(producer.enqueue(MessageClass::Control, tagged_packet(2.0)));
        });

        let started = std::time::Instant::now();
        while ingress.metrics().control.producer_waits == 0 {
            if started.elapsed() > Duration::from_secs(2) {
                panic!("producer never entered block_timeout wait");
            }
            thread::yield_now();
        }

        let inner = tokio::time::timeout(Duration::from_millis(500), daemon.run())
            .await
            .expect("run must return immediately rather than tick");
        assert!(inner.is_err());
        let outcome = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("producer hung after failed startup");
        assert_eq!(outcome, EnqueueOutcome::Shutdown);
        assert!(ingress.is_shutdown());
    }

    #[test]
    fn live_run_rejects_simulation_provenance() {
        let mut cfg = sample_config();
        cfg.runtime_mode = RuntimeMode::Live;
        cfg.izh_count = 0;
        let network = SpikingNetwork::with_dimensions(cfg.lif_count, cfg.izh_count, cfg.channels);
        let provenance = ModelProvenance {
            schema_id: crate::checkpoint::SIMULATION_SCHEMA_ID.to_string(),
            source_path: PathBuf::from("<simulation>"),
            content_sha256: "none".to_string(),
            model_id: "simulation/blank".to_string(),
            encoder: None,
            source: None,
            frozen_lineage: None,
        };
        let err = match take_restored_network(&cfg, Some((network, provenance))) {
            Ok(_) => panic!("live mode must reject a blank simulation pair"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("validated Spikenaut checkpoint"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn live_run_rejects_dimension_mismatched_restored_network() {
        let mut cfg = sample_config();
        cfg.runtime_mode = RuntimeMode::Live;
        cfg.izh_count = 0;
        let network = SpikingNetwork::with_dimensions(1, 0, 1);
        let provenance = ModelProvenance {
            schema_id: crate::checkpoint::SCHEMA_ID.to_string(),
            source_path: PathBuf::from("snn_model.json"),
            content_sha256: "abcd".to_string(),
            model_id: "spikenaut-snn:test".to_string(),
            encoder: None,
            source: None,
            frozen_lineage: None,
        };
        let err = match take_restored_network(&cfg, Some((network, provenance))) {
            Ok(_) => panic!("live mode must reject mismatched dimensions"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("dimensions"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn stub_backend_basic_tick() {
        let mut source = crate::backend::StubStimulusSource;
        let mut sink = CollectingSpikeSink::new();
        let mut network = SpikingNetwork::with_dimensions(2, 0, 2);
        let mut stimuli = vec![0.0; 2];
        let mut spike_buf: Vec<crate::backend::SpikeEvent> = Vec::new();
        let ingress = BoundedIngress::new(IngressConfig::default()).expect("default ingress");
        let health = HealthHandle::started(HealthLimits::default());

        run_tick(
            &mut source,
            &mut network,
            &mut sink,
            &mut stimuli,
            &mut spike_buf,
            &ingress,
            &mut TickReport {
                health: &health,
                stats: &mut RuntimeStats::default(),
                diagnostics: &mut TickDiagnostics::default(),
            },
        );

        assert_eq!(sink.emitted.len(), 1);
        let snap = health.snapshot();
        assert!(snap.live);
        assert!(
            snap.last_successful_tick_ms.is_some(),
            "a successful network step must update last_successful_tick"
        );
        assert!(
            !snap.input_freshness.stale,
            "stale only applies after checkpoint validation"
        );
        assert!(
            snap.input_freshness.age_ms.is_none(),
            "empty stub packets must not count as ingress"
        );
    }

    #[test]
    fn repeated_receive_errors_are_bounded_and_fully_counted() {
        struct FailingSource;
        impl StimulusSource for FailingSource {
            fn next_ingress(&mut self) -> Result<Option<IngressPacket>> {
                bail!("synthetic receive failure")
            }

            fn initialize(&mut self, _model_path: Option<&str>) -> Result<()> {
                Ok(())
            }
        }

        let ingress = BoundedIngress::new(IngressConfig::default()).unwrap();
        let health = HealthHandle::started(HealthLimits::default());
        let mut source = FailingSource;
        let mut sink = CollectingSpikeSink::new();
        let mut network = SpikingNetwork::with_dimensions(1, 0, 1);
        let mut stimuli = [0.0];
        let mut spike_buf = Vec::new();
        let mut stats = RuntimeStats::default();
        let mut diagnostics = TickDiagnostics::new(10);

        for _ in 0..25 {
            run_tick(
                &mut source,
                &mut network,
                &mut sink,
                &mut stimuli,
                &mut spike_buf,
                &ingress,
                &mut TickReport {
                    health: &health,
                    stats: &mut stats,
                    diagnostics: &mut diagnostics,
                },
            );
        }

        assert_eq!(stats.receive_errors, 25);
        assert_eq!(stats.rejected_batches, 25);
        assert_interval_10_emission_pattern(&stats, &diagnostics);
    }

    #[test]
    fn receive_limiter_emits_immediately_for_distinct_errors_even_if_old_hash_collided() {
        struct SequenceSource {
            n: usize,
        }
        impl StimulusSource for SequenceSource {
            fn next_ingress(&mut self) -> Result<Option<IngressPacket>> {
                self.n += 1;
                // "Aa" and "BB" collided under the old diagnostic hash.
                if self.n <= 5 {
                    bail!("backend error Aa")
                } else {
                    bail!("backend error BB")
                }
            }

            fn initialize(&mut self, _model_path: Option<&str>) -> Result<()> {
                Ok(())
            }
        }

        let daemon = BrainstemDaemon::try_with_backend(
            sample_config(),
            BackendPair {
                source: Box::new(SequenceSource { n: 0 }),
                sink: Box::new(CollectingSpikeSink::new()),
            },
        )
        .expect("valid simulation config");
        let stats = daemon.run_for_ticks(6).expect("bounded run");

        assert_eq!(stats.receive_errors, 6);
        // First identity emits once; four repeats are suppressed; the new
        // identity must emit immediately instead of waiting for the interval.
        assert_eq!(stats.diagnostic_emissions, 2);
        assert_eq!(stats.suppressed_diagnostics, 4);
    }

    // ── Non-finite ingress rejection (issue #66) ─────────────────────────────

    /// Source that yields the same (cloned) packet on every tick, for driving
    /// the run_tick non-finite gate deterministically.
    struct RepeatingSource {
        packet: IngressPacket,
    }
    impl StimulusSource for RepeatingSource {
        fn next_ingress(&mut self) -> Result<Option<IngressPacket>> {
            Ok(Some(self.packet.clone()))
        }
        fn initialize(&mut self, _model_path: Option<&str>) -> Result<()> {
            Ok(())
        }
    }

    /// Shared tick harness so repeating and sequenced sources do not duplicate
    /// the `run_tick` setup (CodeScene duplication gate).
    struct TickFixture {
        ingress: BoundedIngress,
        health: HealthHandle,
        sink: CollectingSpikeSink,
        network: SpikingNetwork,
        stimuli: Vec<f32>,
        spike_buf: Vec<LocalSpikeEvent>,
        stats: RuntimeStats,
        diagnostics: TickDiagnostics,
    }

    impl TickFixture {
        fn new(channels: usize, interval: u64) -> Self {
            Self {
                ingress: BoundedIngress::new(IngressConfig::default()).unwrap(),
                health: HealthHandle::started(HealthLimits::default()),
                sink: CollectingSpikeSink::new(),
                network: SpikingNetwork::with_dimensions(channels, 0, channels),
                stimuli: vec![0.0; channels],
                spike_buf: Vec::new(),
                stats: RuntimeStats::default(),
                diagnostics: TickDiagnostics::new(interval),
            }
        }

        fn tick(&mut self, source: &mut dyn StimulusSource) {
            run_tick(
                source,
                &mut self.network,
                &mut self.sink,
                &mut self.stimuli,
                &mut self.spike_buf,
                &self.ingress,
                &mut TickReport {
                    health: &self.health,
                    stats: &mut self.stats,
                    diagnostics: &mut self.diagnostics,
                },
            );
        }
    }

    /// Drive `ticks` ticks with the same packet through a fresh 1-channel
    /// network, returning the collected sink, stats, diagnostics, and health.
    fn drive_repeating(
        packet: IngressPacket,
        ticks: usize,
        interval: u64,
    ) -> (
        CollectingSpikeSink,
        RuntimeStats,
        TickDiagnostics,
        HealthHandle,
        SpikingNetwork,
    ) {
        let mut fixture = TickFixture::new(1, interval);
        let mut source = RepeatingSource { packet };
        for _ in 0..ticks {
            fixture.tick(&mut source);
        }
        (
            fixture.sink,
            fixture.stats,
            fixture.diagnostics,
            fixture.health,
            fixture.network,
        )
    }

    fn assert_non_finite_stimulus_rejected(value: f32) {
        let packet = IngressPacket {
            stimuli: vec![value],
            batch_id: Some(7),
            ..Default::default()
        };
        let (sink, stats, diagnostics, health, _network) = drive_repeating(packet, 25, 10);

        // Counted as rejected, never accepted, and the daemon keeps ticking
        // (25 successful ticks emitted, not fatal).
        assert_eq!(stats.rejected_batches, 25, "value {value:?}");
        assert_eq!(stats.accepted_batches, 0, "value {value:?}");
        assert!(stats.last_batch_id.is_none(), "value {value:?}");
        assert_eq!(stats.ticks, 25, "value {value:?}");
        assert_eq!(sink.emitted.len(), 25, "value {value:?}");

        let snap = health.snapshot();
        assert!(snap.live, "daemon must stay live: value {value:?}");
        assert!(
            snap.input_freshness.age_ms.is_none(),
            "rejected input must not count as fresh ingress: value {value:?}"
        );

        // Diagnostics are rate-limited exactly like the receive-error path
        // (interval 10 over 25 occurrences: emit at 1, 11, 21).
        assert_eq!(stats.diagnostic_emissions, 3, "value {value:?}");
        assert_eq!(stats.suppressed_diagnostics, 22, "value {value:?}");
        assert_eq!(diagnostics.suppressed_total(), 4, "value {value:?}");
    }

    #[test]
    fn non_finite_stimulus_is_rejected_and_bounded() {
        assert_non_finite_stimulus_rejected(f32::NAN);
        assert_non_finite_stimulus_rejected(f32::INFINITY);
        assert_non_finite_stimulus_rejected(f32::NEG_INFINITY);
    }

    #[test]
    fn non_finite_modulator_is_rejected_and_state_untouched() {
        let packet = IngressPacket {
            stimuli: vec![0.0],
            modulators: Some(vec![f32::NAN, 0.0, 0.0, 0.0]),
            batch_id: Some(9),
            ..Default::default()
        };
        let (sink, stats, _diag, health, network) = drive_repeating(packet, 3, 1_000);

        assert_eq!(stats.rejected_batches, 3);
        assert_eq!(stats.accepted_batches, 0);
        assert_eq!(sink.emitted.len(), 3);
        assert!(health.snapshot().live);
        // Modulators are validated before any network/held state update, so the
        // network's modulator snapshot stays at its default.
        assert_eq!(network.modulators, NeuroModulators::default());
    }

    #[test]
    fn finite_wrong_width_packet_is_accepted_not_rejected() {
        // stimuli length (3) != channels (1): still ACCEPTED; decode_inputs
        // truncates. accepted_batches increments only because batch_id is Some.
        let packet = IngressPacket {
            stimuli: vec![0.1, 0.2, 0.3],
            batch_id: Some(11),
            ..Default::default()
        };
        let (sink, stats, _diag, _health, _network) = drive_repeating(packet, 1, 1_000);
        assert_eq!(stats.rejected_batches, 0);
        assert_eq!(stats.accepted_batches, 1);
        assert_eq!(stats.last_batch_id, Some(11));
        assert_eq!(sink.emitted.len(), 1);

        // Same shape but no batch_id: accepted (not rejected) but uncounted,
        // exactly as today.
        let packet = IngressPacket {
            stimuli: vec![0.1, 0.2, 0.3],
            ..Default::default()
        };
        let (_sink, stats, _diag, _health, _network) = drive_repeating(packet, 1, 1_000);
        assert_eq!(stats.rejected_batches, 0);
        assert_eq!(stats.accepted_batches, 0);
    }

    #[test]
    fn non_finite_in_masked_slot_is_still_rejected() {
        // Fail-closed: a non-finite value in a valid_mask==false slot is still
        // rejected. Masking does not neutralize the finite check.
        let packet = IngressPacket {
            stimuli: vec![f32::NAN],
            valid_mask: Some(vec![false]),
            batch_id: Some(13),
            ..Default::default()
        };
        let (sink, stats, _diag, _health, _network) = drive_repeating(packet, 2, 1_000);
        assert_eq!(stats.rejected_batches, 2);
        assert_eq!(stats.accepted_batches, 0);
        assert!(stats.last_valid_mask.is_none());
        assert_eq!(sink.emitted.len(), 2);
    }

    #[test]
    fn empty_input_is_accepted_and_ticks() {
        // Empty stimuli + None modulators (the stub default) is accepted and
        // ticks with zeroed stimuli; nothing is rejected.
        let (sink, stats, _diag, health, _network) =
            drive_repeating(IngressPacket::default(), 1, 1_000);
        assert_eq!(stats.rejected_batches, 0);
        assert_eq!(stats.accepted_batches, 0);
        assert_eq!(sink.emitted.len(), 1);
        assert!(health.snapshot().input_freshness.age_ms.is_none());
    }

    /// Reproduces the reported #66 gap: a non-finite packet injected through the
    /// public `BoundedIngress` handle bypasses the backend-packet gate (the
    /// backend source here yields `None`) and would previously reach
    /// `network.step` via the drained packet, tripping the fatal shutdown. The
    /// drained-packet gate must reject it, keep the daemon live, count it as a
    /// rejected batch, and never advance a successful tick for it.
    fn assert_direct_enqueue_non_finite_rejected(class: MessageClass, packet: IngressPacket) {
        // Backend source contributes nothing this tick; the only non-finite
        // data comes from the direct `enqueue`, exercising the path that never
        // passed the backend-packet gate.
        struct NoneSource;
        impl StimulusSource for NoneSource {
            fn next_ingress(&mut self) -> Result<Option<IngressPacket>> {
                Ok(None)
            }
            fn initialize(&mut self, _model_path: Option<&str>) -> Result<()> {
                Ok(())
            }
        }

        let ingress = BoundedIngress::new(IngressConfig::default()).unwrap();
        let health = HealthHandle::started(HealthLimits::default());
        let mut source = NoneSource;
        let mut sink = CollectingSpikeSink::new();
        let mut network = SpikingNetwork::with_dimensions(2, 0, 2);
        let mut stimuli = vec![0.0; 2];
        let mut spike_buf = Vec::new();
        let mut stats = RuntimeStats::default();
        let mut diagnostics = TickDiagnostics::new(1_000);

        // Inject directly through the SAME ingress handle passed to run_tick.
        assert!(ingress.enqueue(class, packet).accepted());

        run_tick_published(
            &mut source,
            &mut network,
            &mut sink,
            &mut stimuli,
            &mut spike_buf,
            &ingress,
            &mut TickReport {
                health: &health,
                stats: &mut stats,
                diagnostics: &mut diagnostics,
            },
        );

        // Daemon stays live (not fatal) and the rejected input never drove
        // network.step: no successful tick advanced and no spike batch emitted.
        let snap = health.snapshot();
        assert!(
            snap.live,
            "daemon must stay live after direct non-finite enqueue"
        );
        assert_eq!(stats.rejected_batches, 1);
        assert_eq!(
            stats.ticks, 0,
            "rejected input must not advance a network tick"
        );
        // The early-return path still publishes counters to the health handle.
        assert_eq!(snap.counters, RuntimeCounters::from(&stats));
        assert_eq!(snap.counters.rejected_batches, 1);
        assert!(sink.emitted.is_empty(), "no spike batch for rejected input");
        // Held network state is untouched (modulators validated before decode).
        assert_eq!(network.modulators, NeuroModulators::default());
    }

    #[test]
    fn direct_enqueue_non_finite_stimulus_is_rejected_not_fatal() {
        for value in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            assert_direct_enqueue_non_finite_rejected(
                MessageClass::Sensory,
                IngressPacket {
                    stimuli: vec![value, 0.0],
                    ..Default::default()
                },
            );
        }
    }

    #[test]
    fn direct_enqueue_non_finite_modulator_is_rejected_not_fatal() {
        for value in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            assert_direct_enqueue_non_finite_rejected(
                MessageClass::Reward,
                IngressPacket {
                    modulators: Some(vec![value, 0.0, 0.0, 0.0]),
                    ..Default::default()
                },
            );
        }
    }

    /// Yields one [`IngressPacket`] per tick in order, then repeats the last
    /// packet for any further ticks.
    struct SequenceIngressSource {
        packets: Vec<IngressPacket>,
        idx: usize,
    }
    impl StimulusSource for SequenceIngressSource {
        fn next_ingress(&mut self) -> Result<Option<IngressPacket>> {
            let packet = if self.idx < self.packets.len() {
                let p = self.packets[self.idx].clone();
                self.idx += 1;
                p
            } else {
                self.packets.last().cloned().unwrap_or_default()
            };
            Ok(Some(packet))
        }
        fn initialize(&mut self, _model_path: Option<&str>) -> Result<()> {
            Ok(())
        }
    }

    /// Backend yields nothing; each packet is injected with `enqueue` then one tick.
    fn drive_direct_enqueues(packets: Vec<IngressPacket>) -> TickFixture {
        struct NoneSource;
        impl StimulusSource for NoneSource {
            fn next_ingress(&mut self) -> Result<Option<IngressPacket>> {
                Ok(None)
            }
            fn initialize(&mut self, _model_path: Option<&str>) -> Result<()> {
                Ok(())
            }
        }
        let mut fixture = TickFixture::new(1, 1_000);
        let mut source = NoneSource;
        for packet in packets {
            assert!(
                fixture
                    .ingress
                    .enqueue(MessageClass::Sensory, packet)
                    .accepted()
            );
            fixture.tick(&mut source);
        }
        fixture
    }

    #[test]
    fn finite_packet_after_backend_non_finite_rejection_is_accepted() {
        let bad = IngressPacket {
            stimuli: vec![f32::NAN],
            batch_id: Some(1),
            ..Default::default()
        };
        let good = IngressPacket {
            stimuli: vec![0.25],
            batch_id: Some(2),
            ..Default::default()
        };
        let mut fixture = TickFixture::new(1, 1_000);
        let mut source = SequenceIngressSource {
            packets: vec![bad, good],
            idx: 0,
        };
        fixture.tick(&mut source);
        fixture.tick(&mut source);

        assert_eq!(fixture.stats.rejected_batches, 1);
        assert_eq!(fixture.stats.accepted_batches, 1);
        assert_eq!(fixture.stats.last_batch_id, Some(2));
        assert_eq!(fixture.stimuli, vec![0.25]);
        // Backend-path rejection still steps; the next finite packet is decoded.
        assert_eq!(fixture.stats.ticks, 2);
        assert_eq!(fixture.sink.emitted.len(), 2);
        assert!(
            fixture.health.snapshot().input_freshness.age_ms.is_some(),
            "finite packet after rejection must refresh input freshness"
        );
    }

    #[test]
    fn queued_finite_sensory_survives_backend_non_finite_drop() {
        let mut fixture = TickFixture::new(1, 1_000);
        assert!(
            fixture
                .ingress
                .enqueue(
                    MessageClass::Sensory,
                    IngressPacket {
                        stimuli: vec![0.75],
                        batch_id: Some(3),
                        ..Default::default()
                    },
                )
                .accepted()
        );
        let mut source = RepeatingSource {
            packet: IngressPacket {
                stimuli: vec![f32::NAN],
                batch_id: Some(4),
                ..Default::default()
            },
        };
        fixture.tick(&mut source);

        assert_eq!(fixture.stats.rejected_batches, 1);
        assert_eq!(fixture.stats.ticks, 1);
        assert_eq!(fixture.stimuli, vec![0.75]);
        assert_eq!(fixture.sink.emitted.len(), 1);
    }

    #[test]
    fn finite_packet_after_direct_enqueue_non_finite_rejection_is_accepted() {
        let fixture = drive_direct_enqueues(vec![
            IngressPacket {
                stimuli: vec![f32::NAN],
                batch_id: Some(10),
                ..Default::default()
            },
            IngressPacket {
                stimuli: vec![0.5],
                batch_id: Some(11),
                ..Default::default()
            },
        ]);

        assert_eq!(fixture.stats.rejected_batches, 1);
        // `accepted_batches` / `last_batch_id` update on backend admit only.
        assert_eq!(fixture.stats.accepted_batches, 0);
        assert!(fixture.stats.last_batch_id.is_none());
        assert_eq!(fixture.stats.ticks, 1);
        assert_eq!(fixture.sink.emitted.len(), 1);
        assert_eq!(fixture.stimuli, vec![0.5]);
        assert!(fixture.health.snapshot().live);
    }

    #[test]
    fn non_finite_limiter_is_stable_across_alternating_indices() {
        // The warning text includes the offending index, but the limiter key
        // must not: an alternating-index source would otherwise reset
        // OccurrenceLimiter and emit on every tick.
        struct AlternatingNanSource {
            tick: usize,
        }
        impl StimulusSource for AlternatingNanSource {
            fn next_ingress(&mut self) -> Result<Option<IngressPacket>> {
                let mut stimuli = vec![0.0, 0.0];
                stimuli[self.tick % 2] = f32::NAN;
                self.tick += 1;
                Ok(Some(IngressPacket {
                    stimuli,
                    batch_id: Some(1),
                    ..Default::default()
                }))
            }
            fn initialize(&mut self, _model_path: Option<&str>) -> Result<()> {
                Ok(())
            }
        }

        let ingress = BoundedIngress::new(IngressConfig::default()).unwrap();
        let health = HealthHandle::started(HealthLimits::default());
        let mut source = AlternatingNanSource { tick: 0 };
        let mut sink = CollectingSpikeSink::new();
        let mut network = SpikingNetwork::with_dimensions(2, 0, 2);
        let mut stimuli = vec![0.0; 2];
        let mut spike_buf = Vec::new();
        let mut stats = RuntimeStats::default();
        let mut diagnostics = TickDiagnostics::new(10);

        for _ in 0..25 {
            run_tick(
                &mut source,
                &mut network,
                &mut sink,
                &mut stimuli,
                &mut spike_buf,
                &ingress,
                &mut TickReport {
                    health: &health,
                    stats: &mut stats,
                    diagnostics: &mut diagnostics,
                },
            );
        }

        assert_eq!(stats.rejected_batches, 25);
        assert_eq!(stats.accepted_batches, 0);
        // Same cadence as a fixed-index source (emit at 1, 11, 21).
        assert_interval_10_emission_pattern(&stats, &diagnostics);
        assert!(health.snapshot().live);
    }

    #[test]
    fn already_rejected_non_finite_packet_is_counted_once() {
        for packet in [
            IngressPacket {
                rejected: true,
                stimuli: vec![f32::NAN],
                batch_id: Some(3),
                ..Default::default()
            },
            IngressPacket {
                rejected: true,
                stimuli: vec![0.0],
                modulators: Some(vec![f32::INFINITY, 0.0, 0.0, 0.0]),
                batch_id: Some(4),
                ..Default::default()
            },
        ] {
            let (sink, stats, _diag, health, _network) = drive_repeating(packet, 3, 1_000);
            assert_eq!(
                stats.rejected_batches, 3,
                "already-rejected non-finite must not double-count"
            );
            assert_eq!(stats.accepted_batches, 0);
            // Dropping the packet is equivalent to skip/None: the loop continues
            // on zero-filled stimuli (same as a rejected empty frame).
            assert_eq!(stats.ticks, 3);
            assert_eq!(sink.emitted.len(), 3);
            assert!(health.snapshot().live);
            assert!(
                health.snapshot().input_freshness.age_ms.is_none(),
                "already-rejected non-finite must not count as fresh ingress"
            );
        }
    }

    #[test]
    fn already_rejected_finite_packet_is_counted_once_and_still_ticks() {
        let packet = IngressPacket {
            rejected: true,
            stimuli: vec![0.5],
            batch_id: Some(5),
            ..Default::default()
        };
        let (sink, stats, _diag, health, _network) = drive_repeating(packet, 2, 1_000);
        assert_eq!(stats.rejected_batches, 2);
        assert_eq!(stats.accepted_batches, 0);
        assert_eq!(stats.ticks, 2);
        assert_eq!(sink.emitted.len(), 2);
        assert!(health.snapshot().live);
        assert!(
            health.snapshot().input_freshness.age_ms.is_some(),
            "finite rejected packets still refresh input freshness"
        );
    }

    #[test]
    fn first_non_finite_classifies_ingress_packets() {
        use crate::ingress::{NonFiniteInput, first_non_finite};

        // Empty packet and finite packet: accepted (None).
        assert_eq!(first_non_finite(&IngressPacket::default()), None);
        let finite = IngressPacket {
            stimuli: vec![0.0, 1.0, -2.5],
            modulators: Some(vec![0.1, 0.2, 0.3, 0.4]),
            ..Default::default()
        };
        assert_eq!(first_non_finite(&finite), None);

        // NaN/Inf/-Inf in stimuli report the first offending index.
        for value in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            let packet = IngressPacket {
                stimuli: vec![0.0, value, 3.0],
                ..Default::default()
            };
            assert_eq!(
                first_non_finite(&packet),
                Some(NonFiniteInput::Stimulus { index: 1 }),
                "value {value:?}"
            );
        }

        // Non-finite only in modulators reports a Modulator offender.
        let packet = IngressPacket {
            stimuli: vec![0.0, 1.0],
            modulators: Some(vec![0.0, f32::NAN, 0.0, 0.0]),
            ..Default::default()
        };
        assert_eq!(
            first_non_finite(&packet),
            Some(NonFiniteInput::Modulator { index: 1 })
        );

        // A non-finite value in a masked-out slot is still flagged (fail-closed).
        let packet = IngressPacket {
            stimuli: vec![f32::INFINITY],
            valid_mask: Some(vec![false]),
            ..Default::default()
        };
        assert_eq!(
            first_non_finite(&packet),
            Some(NonFiniteInput::Stimulus { index: 0 })
        );

        // A short modulator tail is still fully scanned for present elements.
        let packet = IngressPacket {
            modulators: Some(vec![0.0, f32::NAN]),
            ..Default::default()
        };
        assert_eq!(
            first_non_finite(&packet),
            Some(NonFiniteInput::Modulator { index: 1 })
        );
    }

    struct ScriptedStimulusSource {
        packet: IngressPacket,
    }

    impl StimulusSource for ScriptedStimulusSource {
        fn next_ingress(&mut self) -> Result<Option<IngressPacket>> {
            Ok(Some(self.packet.clone()))
        }

        fn initialize(&mut self, _model_path: Option<&str>) -> Result<()> {
            Ok(())
        }
    }

    fn tick_once(packet: IngressPacket, network: &mut SpikingNetwork) -> CollectingSpikeSink {
        let mut source = ScriptedStimulusSource { packet };
        let mut sink = CollectingSpikeSink::new();
        let mut stimuli = vec![0.0; network.num_channels];
        let mut spike_buf: Vec<crate::backend::SpikeEvent> = Vec::new();
        run_tick_for_test(
            &mut source,
            network,
            &mut sink,
            &mut stimuli,
            &mut spike_buf,
        );
        sink
    }

    #[test]
    fn tick_applies_neuromod_06_modulator_snapshot() {
        let mut network = SpikingNetwork::with_dimensions(2, 1, 2);
        let packet = IngressPacket {
            stimuli: vec![0.0; 2],
            modulators: Some(vec![0.5, 0.25, 0.8, 0.1]),
            ..Default::default()
        };

        let sink = tick_once(packet, &mut network);

        assert_eq!(sink.emitted.len(), 1);
        assert_eq!(network.global_step, 1);
        assert_eq!(
            network.modulators,
            NeuroModulators {
                dopamine: 0.5,
                serotonin: 0.25,
                acetylcholine: 0.8,
                norepinephrine: 0.1,
            }
        );
        // Engine assigns LIF decay from acetylcholine: 0.15 - 0.05 * ACh.
        assert!(
            network
                .neurons
                .iter()
                .all(|n| (n.decay_rate - 0.11).abs() < 1e-6)
        );
    }

    #[test]
    fn tick_defaults_modulators_when_ingress_omits_them() {
        let mut network = SpikingNetwork::with_dimensions(2, 0, 2);
        let packet = IngressPacket {
            stimuli: vec![0.2, 0.3],
            modulators: None,
            ..Default::default()
        };

        let sink = tick_once(packet, &mut network);

        assert_eq!(sink.emitted.len(), 1);
        assert_eq!(network.modulators, NeuroModulators::default());
        assert!(
            network
                .neurons
                .iter()
                .all(|n| (n.decay_rate - 0.15).abs() < 1e-6)
        );
    }

    #[test]
    fn tick_loop_emits_one_batch_per_step() {
        let mut network = SpikingNetwork::with_dimensions(2, 0, 2);
        let packet = IngressPacket {
            stimuli: vec![0.4, 0.1],
            modulators: Some(vec![0.0, 0.0, 0.0, 0.0]),
            ..Default::default()
        };

        let mut source = ScriptedStimulusSource { packet };
        let mut sink = CollectingSpikeSink::new();
        let mut stimuli = vec![0.0; 2];
        let mut spike_buf: Vec<crate::backend::SpikeEvent> = Vec::new();

        for _ in 0..3 {
            run_tick_for_test(
                &mut source,
                &mut network,
                &mut sink,
                &mut stimuli,
                &mut spike_buf,
            );
        }

        assert_eq!(sink.emitted.len(), 3);
        assert_eq!(network.global_step, 3);
    }

    #[test]
    fn publish_distinguishes_empty_mixed_and_all_dropped_batches() {
        #[derive(Default)]
        struct TimestampedSink(Vec<Vec<u16>>);
        impl SpikeSink for TimestampedSink {
            fn emit(&mut self, spikes: &[LocalSpikeEvent], batch_time: Duration) -> Result<()> {
                for spike in spikes {
                    assert_eq!(spike.time, batch_time.as_millis() as u32);
                    assert_eq!(spike.strength, 1.0);
                }
                self.0.push(spikes.iter().map(|s| s.channel).collect());
                Ok(())
            }
        }

        let health = HealthHandle::started(HealthLimits::default());
        let mut stats = RuntimeStats::default();
        let mut diagnostics = TickDiagnostics::new(10);
        let mut sink = TimestampedSink::default();
        let mut buf = Vec::new();
        let invalid = usize::from(u16::MAX) + 1;
        // The first tick succeeds without publishing; changes in the number
        // dropped on the second tick must not reset the limiter identity.
        for ids in [&[invalid, invalid][..], &[65535, invalid, 0, 65535], &[]] {
            publish_spike_batch(
                ids,
                &mut buf,
                &mut sink,
                &mut TickReport {
                    health: &health,
                    stats: &mut stats,
                    diagnostics: &mut diagnostics,
                },
            );
            assert!(health.snapshot().last_successful_tick_ms.is_some());
        }
        assert_eq!(sink.0, [vec![u16::MAX, 0, u16::MAX], vec![]]);
        assert_eq!(stats.dropped_spikes, 3);
        assert_eq!(stats.diagnostic_emissions, 1);
        assert_eq!(stats.suppressed_diagnostics, 1);
    }

    #[test]
    fn spiking_network_serde_matches_neuromod_06_contract() {
        // #41 checkpoint loading must use the crates.io `neuromod` self-describing
        // shape. 0.7.0 keeps the 0.6.0 `stdp_config` / `eligibility` fields.
        // Do not fork `stdp_config` / `eligibility` in-tree.
        let network = SpikingNetwork::with_dimensions(2, 1, 2);
        let json = serde_json::to_value(&network).expect("serialize blank network");

        let default_stdp =
            serde_json::to_value(neuromod::RmStdpConfig::default()).expect("serialize stdp_config");
        assert_eq!(json.get("stdp_config"), Some(&default_stdp));
        assert!(json.get("neurons").and_then(|n| n.get(0)).is_some());
        let eligibility = json["neurons"][0]
            .get("eligibility")
            .and_then(|e| e.as_array())
            .expect("LIF neurons serialize eligibility traces");
        assert_eq!(eligibility.len(), 2);
        let blank_trace = serde_json::to_value(neuromod::EligibilityTrace::default())
            .expect("serialize eligibility trace");
        assert_eq!(eligibility[0], blank_trace);

        let restored: SpikingNetwork =
            serde_json::from_value(json).expect("deserialize neuromod network");
        assert_eq!(restored.num_channels, 2);
        assert_eq!(restored.neurons.len(), 2);
        assert_eq!(restored.iz_neurons.len(), 1);
        assert_eq!(restored.modulators, NeuroModulators::default());
        assert_eq!(restored.stdp_config, neuromod::RmStdpConfig::default());
        assert_eq!(restored.neurons[0].eligibility.len(), 2);
    }

    #[test]
    fn pre_0_6_checkpoint_json_still_deserializes() {
        // 0.6.0 JSON self-describing formats default missing R-STDP fields.
        let network = SpikingNetwork::with_dimensions(2, 1, 2);
        let mut json = serde_json::to_value(&network).expect("serialize blank network");
        let object = json.as_object_mut().expect("network is a JSON object");
        object.remove("stdp_config");
        for neuron in object["neurons"].as_array_mut().expect("neurons array") {
            neuron
                .as_object_mut()
                .expect("neuron object")
                .remove("eligibility");
        }

        let restored: SpikingNetwork =
            serde_json::from_value(json).expect("deserialize pre-0.6 JSON");
        assert_eq!(restored.stdp_config, neuromod::RmStdpConfig::default());
        assert!(restored.neurons.iter().all(|n| n.eligibility.is_empty()));
    }

    #[test]
    fn daemon_rejects_zero_ingress_capacity() {
        let mut cfg = sample_config();
        cfg.ingress.sensory_capacity = 0;
        let err = match BrainstemDaemon::try_with_backend(cfg, BackendPair::stub()) {
            Ok(_) => panic!("expected zero ingress capacity to fail"),
            Err(err) => err,
        };
        let message = err.to_string();
        assert!(
            message.contains("sensory") && message.contains("capacity"),
            "unexpected error: {message}"
        );
    }

    #[test]
    fn config_defaults_ingress_when_section_omitted() {
        let path = write_config_toml(
            "ingress-omit",
            r#"
runtime_mode = "simulation"
tick_rate_hz = 1000
log_level = "info"
spine_sub_port = 5555
spine_pub_port = 5556
model_path = "/tmp/model.mem"
lif_count = 16
izh_count = 5
channels = 16
"#,
        );
        let cfg = DaemonConfig::load(&path).unwrap();
        let _ = std::fs::remove_file(&path);
        assert_eq!(cfg.ingress, IngressConfig::default());
    }

    #[test]
    fn config_parses_ingress_section() {
        let path = write_config_toml(
            "ingress-set",
            r#"
runtime_mode = "simulation"
tick_rate_hz = 1000
log_level = "info"
spine_sub_port = 5555
spine_pub_port = 5556
model_path = "/tmp/model.mem"
lif_count = 16
izh_count = 5
channels = 16

[ingress]
sensory_capacity = 2
sensory_policy = "drop_oldest"
reward_policy = "coalesce"
control_policy = "block_timeout"
telemetry_policy = "reject"
block_timeout_ms = 0
"#,
        );
        let cfg = DaemonConfig::load(&path).unwrap();
        let _ = std::fs::remove_file(&path);
        assert_eq!(cfg.ingress.sensory_capacity, 2);
        assert_eq!(
            cfg.ingress.sensory_policy,
            crate::ingress::OverflowPolicy::DropOldest
        );
        assert_eq!(
            cfg.ingress.reward_policy,
            crate::ingress::OverflowPolicy::Coalesce
        );
        assert_eq!(
            cfg.ingress.control_policy,
            crate::ingress::OverflowPolicy::BlockTimeout
        );
        assert_eq!(
            cfg.ingress.telemetry_policy,
            crate::ingress::OverflowPolicy::Reject
        );
        assert_eq!(cfg.ingress.block_timeout_ms, 0);
    }

    #[test]
    fn run_tick_drains_control_and_backend_sensory() {
        use crate::backend::CollectingSpikeSink;
        use crate::ingress::MessageClass;

        let ingress = BoundedIngress::new(IngressConfig::tiny_fixture()).unwrap();
        let _ = ingress.enqueue(
            MessageClass::Control,
            IngressPacket {
                stimuli: vec![9.0],
                modulators: None,
                ..Default::default()
            },
        );

        struct PacketSource;
        impl StimulusSource for PacketSource {
            fn next_ingress(&mut self) -> anyhow::Result<Option<IngressPacket>> {
                Ok(Some(IngressPacket {
                    stimuli: vec![0.1, 0.2],
                    modulators: Some(vec![0.5, 0.0, 0.0, 0.0]),
                    ..Default::default()
                }))
            }

            fn initialize(&mut self, _model_path: Option<&str>) -> anyhow::Result<()> {
                Ok(())
            }
        }

        let mut source = PacketSource;
        let mut sink = CollectingSpikeSink::new();
        let mut network = SpikingNetwork::with_dimensions(2, 0, 2);
        let mut stimuli = vec![0.0; 2];
        let mut spike_buf: Vec<crate::backend::SpikeEvent> = Vec::new();
        let health = HealthHandle::started(HealthLimits::default());
        super::run_tick(
            &mut source,
            &mut network,
            &mut sink,
            &mut stimuli,
            &mut spike_buf,
            &ingress,
            &mut super::TickReport {
                health: &health,
                stats: &mut RuntimeStats::default(),
                diagnostics: &mut super::TickDiagnostics::default(),
            },
        );

        assert_eq!(stimuli, vec![0.1, 0.2]);
        assert_eq!(ingress.metrics().control.depth, 0);
        assert_eq!(ingress.metrics().sensory.depth, 0);
        assert_eq!(ingress.metrics().reward.depth, 0);
        assert_eq!(sink.emitted.len(), 1);
    }

    #[test]
    fn run_tick_skips_backend_none_without_evicting_sensory() {
        use crate::backend::CollectingSpikeSink;
        use crate::ingress::MessageClass;

        let ingress = BoundedIngress::new(IngressConfig::tiny_fixture()).unwrap();
        let _ = ingress.enqueue(
            MessageClass::Sensory,
            IngressPacket {
                stimuli: vec![0.3, 0.4],
                modulators: None,
                ..Default::default()
            },
        );

        struct NoneSource;
        impl StimulusSource for NoneSource {
            fn next_ingress(&mut self) -> anyhow::Result<Option<IngressPacket>> {
                Ok(None)
            }

            fn initialize(&mut self, _model_path: Option<&str>) -> anyhow::Result<()> {
                Ok(())
            }
        }

        let mut source = NoneSource;
        let mut sink = CollectingSpikeSink::new();
        let mut network = SpikingNetwork::with_dimensions(2, 0, 2);
        let mut stimuli = vec![0.0; 2];
        let mut spike_buf: Vec<crate::backend::SpikeEvent> = Vec::new();
        let health = HealthHandle::started(HealthLimits::default());
        super::run_tick(
            &mut source,
            &mut network,
            &mut sink,
            &mut stimuli,
            &mut spike_buf,
            &ingress,
            &mut super::TickReport {
                health: &health,
                stats: &mut RuntimeStats::default(),
                diagnostics: &mut super::TickDiagnostics::default(),
            },
        );

        assert_eq!(stimuli, vec![0.3, 0.4]);
        assert_eq!(ingress.metrics().sensory.depth, 0);
        assert_eq!(sink.emitted.len(), 1);
    }

    // ── Scheduler-skip accounting (issue #71) ────────────────────────────────

    #[test]
    fn skipped_slots_counts_dropped_periods_between_consumed_ticks() {
        let period = Duration::from_millis(10);
        // First consumed tick / identical instants: no gap, nothing dropped.
        assert_eq!(skipped_slots(Duration::ZERO, period), 0);
        // On-time cadence and Tokio's in-tolerance catch-up bursts produce
        // one-period gaps: the consumed slot ran, nothing was dropped.
        assert_eq!(skipped_slots(period, period), 0);
        // A k-period gap means k - 1 slots were dropped (the last one ran).
        assert_eq!(skipped_slots(period * 4, period), 3);
        // Fractional gaps floor to whole dropped periods.
        assert_eq!(
            skipped_slots(period * 3 + Duration::from_millis(5), period),
            2
        );
        // A zero-length period cannot define slots and must not divide by zero.
        assert_eq!(skipped_slots(period, Duration::ZERO), 0);
    }

    #[test]
    fn skipped_slots_saturates_instead_of_wrapping() {
        // gap / period can exceed u64::MAX for extreme gaps; the count must
        // saturate, never overflow-panic or wrap to a small number.
        assert_eq!(
            skipped_slots(Duration::MAX, Duration::from_nanos(1)),
            u64::MAX
        );
    }

    #[test]
    fn skip_tracker_counts_gap_between_scheduled_instants() {
        let period = Duration::from_millis(10);
        let start = time::Instant::now();
        let mut tracker = SkipTracker::new(period);
        // First observation has no predecessor.
        assert_eq!(tracker.observe(start), 0);
        // On-time cadence: consecutive one-period gaps count nothing.
        assert_eq!(tracker.observe(start + period), 0);
        assert_eq!(tracker.observe(start + period * 2), 0);
        // A stall jumping four periods dropped three scheduler slots.
        assert_eq!(tracker.observe(start + period * 6), 3);
        // Recovery is immediate; there is no catch-up debt to burn off.
        assert_eq!(tracker.observe(start + period * 7), 0);
        // Non-monotonic input counts nothing (defensive; Instant is monotonic).
        assert_eq!(tracker.observe(start), 0);
    }

    #[tokio::test]
    async fn interval_scheduled_instants_stay_on_the_period_grid() {
        // Interval::tick() returns the scheduled instant of the slot it
        // fires; under Skip the returned instants always sit on the
        // first-tick + k*period grid. This is the invariant SkipTracker
        // relies on, whether Tokio burst through a slot or dropped it.
        let period = Duration::from_millis(5);
        let mut ticker = time::interval(period);
        ticker.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        let mut tracker = SkipTracker::new(period);

        let mut previous = ticker.tick().await;
        assert_eq!(tracker.observe(previous), 0);
        for _ in 0..3 {
            let scheduled = ticker.tick().await;
            assert!(scheduled > previous);
            assert_eq!(
                (scheduled - previous).as_nanos() % period.as_nanos(),
                0,
                "scheduled instants must stay on the period grid"
            );
            let gap = scheduled.duration_since(previous);
            assert_eq!(tracker.observe(scheduled), skipped_slots(gap, period));
            previous = scheduled;
        }
    }

    #[tokio::test]
    async fn real_interval_reports_dropped_slots_after_late_wakeup() {
        // A sleep longer than one period plus Tokio's ~5 ms tolerance forces
        // MissedTickBehavior::Skip to drop slots. poll_tick returns the
        // completed sleep's deadline, so the first post-stall tick still
        // consumes the stale slot one period later; the dropped slots become
        // visible on the next tick, whose deadline is realigned onto the
        // original grid.
        let period = Duration::from_millis(20);
        let mut ticker = time::interval(period);
        ticker.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        let mut tracker = SkipTracker::new(period);

        let first = ticker.tick().await;
        assert_eq!(tracker.observe(first), 0);
        time::sleep(period * 4).await;

        let overdue = ticker.tick().await;
        assert!(overdue > first);
        assert_eq!(
            (overdue - first).as_nanos() % period.as_nanos(),
            0,
            "the tick after a stall consumes the stale pending deadline"
        );
        let skipped_overdue = tracker.observe(overdue);

        let realigned = ticker.tick().await;
        assert!(realigned > overdue);
        assert_eq!(
            (realigned - first).as_nanos() % period.as_nanos(),
            0,
            "Skip realigns the next deadline onto the original period grid"
        );
        let skipped_realigned = tracker.observe(realigned);
        // The stalls dropped at least one slot; attribution lands on the
        // overdue tick and/or the realigned one depending on when each poll
        // ran, so assert on the combined count.
        assert!(
            skipped_overdue + skipped_realigned >= 1,
            "a wakeup more than one period + tolerance late must count dropped slots"
        );

        // Cadence continues on the grid; missed slots are never replayed.
        // The exact count is not asserted: a heavily loaded CI could
        // legitimately drop further slots.
        let next = ticker.tick().await;
        assert!(next > realigned);
        assert_eq!((next - first).as_nanos() % period.as_nanos(), 0);
    }

    #[test]
    fn scheduler_skip_recording_counts_every_drop_and_rate_limits() {
        let health = HealthHandle::started(HealthLimits::default());
        let mut stats = RuntimeStats::default();
        let mut diagnostics = TickDiagnostics::new(10);

        // Varying skip sizes share the constant category key, so the limiter
        // counts occurrences instead of resetting on each wakeup.
        for skipped in [3, 1, 4] {
            record_scheduler_skips(skipped, &mut stats, &mut diagnostics);
        }
        assert_eq!(stats.ticks_skipped, 8);
        assert_eq!(stats.diagnostic_emissions, 1);
        assert_eq!(stats.suppressed_diagnostics, 2);

        // Interval 10 emits at occurrences 1, 11, 21; suppressed occurrences
        // still count their dropped slots.
        for _ in 0..22 {
            record_scheduler_skips(1, &mut stats, &mut diagnostics);
        }
        assert_eq!(stats.ticks_skipped, 30);
        assert_interval_10_emission_pattern(&stats, &diagnostics);

        // Unrelated counters are untouched.
        assert_eq!(stats.ticks, 0);
        assert_eq!(stats.rejected_batches, 0);
        assert_eq!(stats.receive_errors, 0);
        assert_eq!(stats.emit_errors, 0);
        assert_eq!(stats.dropped_spikes, 0);

        // The published snapshot carries the same cumulative count; skips are
        // observability only, not a readiness/phase transition.
        health.apply(HealthEvent::CountersPublished(RuntimeCounters::from(
            &stats,
        )));
        let snap = health.snapshot();
        assert_eq!(snap.counters.ticks_skipped, 30);
        assert_eq!(snap.counters, RuntimeCounters::from(&stats));
        assert!(snap.live);
        assert!(snap.fatal.is_none());
    }

    #[test]
    fn run_for_ticks_reports_zero_skips_without_a_scheduler() {
        let stats = BrainstemDaemon::new(sample_config())
            .run_for_ticks(3)
            .expect("bounded run");
        assert_eq!(stats.ticks, 3);
        assert_eq!(
            stats.ticks_skipped, 0,
            "bounded runs drive ticks directly and have no scheduler interval"
        );
    }

    // Sends a real SIGTERM to this test process, so it's `#[ignore]`d by default:
    // `cargo test` runs the whole crate's tests in parallel threads of one process,
    // and a process-wide SIGTERM delivered before the handler below finishes
    // registering would fall through to the OS default disposition and kill the
    // entire test binary, taking sibling tests down with it. Run explicitly and in
    // isolation to verify: `cargo test --lib -- --ignored --test-threads=1 shutdown_signal_returns_on_sigterm`.
    #[cfg(unix)]
    #[tokio::test]
    #[ignore = "sends a real SIGTERM to the whole test process; run in isolation, see comment above"]
    async fn shutdown_signal_returns_on_sigterm() {
        let handle = tokio::spawn(shutdown_signal());

        // Give the signal handler a moment to register before raising it.
        time::sleep(Duration::from_millis(50)).await;

        let pid = std::process::id();
        let status = std::process::Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .expect("failed to invoke `kill`");
        assert!(status.success(), "`kill -TERM` failed: {status:?}");

        time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("shutdown_signal did not return after SIGTERM")
            .expect("shutdown_signal task panicked");
    }
}
