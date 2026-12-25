//! Shared ownership of heed's process-global, path-keyed environment cache.

use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, LazyLock, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

use crate::journal::{
    MAX_DEDUPE_KEY_BYTES, RowDisposition, RunKey, RunSummary, plan_run_maintenance,
};
use shared_lmdb::heed::types::{Bytes, DecodeIgnore, Str};
use shared_lmdb::heed::{Database, EnvOpenOptions, WithoutTls};
use shared_lmdb::{
    DEFAULT_LMDB_MAX_READERS, DurabilityMode, INTERNAL_RESERVED_DBS, LmdbError, LmdbMultiDbStore,
    MultiDbStoreConfig, heed,
};

type Env = heed::Env<WithoutTls>;

/// Maximum user-visible DBs passed to `LmdbMultiDbStore` so total slots equal 16
/// after `shared_lmdb::INTERNAL_RESERVED_DBS` (4) are added.
const SAGA_LMDB_MAX_DBS: u32 = 16 - INTERNAL_RESERVED_DBS;

/// Typed error returned when loading or validating [`LmdbOpenOptions`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LmdbConfigError {
    /// Reading or parsing an environment variable failed.
    #[error("invalid LMDB env var `{name}`: {reason}")]
    InvalidEnvVar {
        /// Environment variable name.
        name: &'static str,
        /// Description of the read or parse failure.
        reason: Box<str>,
    },
    /// The configured initial or maximum map size is invalid.
    #[error("invalid LMDB map size: {0}")]
    InvalidMapSize(Box<str>),
    /// The configured `max_readers` count is invalid.
    #[error("invalid LMDB max_readers: {0}")]
    InvalidMaxReaders(Box<str>),
    /// The configured background maintenance options are invalid.
    #[error("invalid LMDB maintenance configuration: {0}")]
    InvalidMaintenance(Box<str>),
}

/// Configuration for background LMDB terminal compaction.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LmdbMaintenanceConfig {
    /// Interval between background compaction sweeps.
    pub compact_interval: Duration,
    /// Maximum number of resolved runs compacted per sweep.
    pub runs_per_batch: usize,
}

impl LmdbMaintenanceConfig {
    /// Creates a maintenance configuration with the given sweep interval and batch size.
    #[must_use]
    pub fn new(compact_interval: Duration, runs_per_batch: usize) -> Self {
        Self {
            compact_interval,
            runs_per_batch,
        }
    }
}

/// Options controlling how a shared LMDB environment is opened and maintained.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LmdbOpenOptions {
    /// Initial virtual memory map size in bytes (must be a multiple of the OS page size).
    pub map_size_bytes: usize,
    /// Optional ceiling for dynamic `MDB_MAP_FULL` auto-growth (must be a multiple of OS page size
    /// and `>= map_size_bytes`). When `None`, the map size is fixed at `map_size_bytes`.
    pub max_map_size_bytes: Option<usize>,
    /// Optional override for the maximum number of concurrent LMDB reader slots.
    /// Defaults to `shared_lmdb::DEFAULT_LMDB_MAX_READERS` (`256`) when `None`.
    pub max_readers: Option<u32>,
    /// Commit durability policy for the underlying `shared_lmdb::LmdbMultiDbStore`.
    pub durability: DurabilityMode,
    /// Optional background compaction configuration for this store handle.
    pub maintenance: Option<LmdbMaintenanceConfig>,
}

const DEFAULT_LMDB_MAP_SIZE_BYTES: usize = 1024 * 1024 * 1024;
const DEFAULT_MAX_LMDB_MAP_SIZE_BYTES: usize = 16 * 1024 * 1024 * 1024;
const MIN_LMDB_MAP_SIZE_BYTES: usize = 8192;
const MIN_LMDB_MAX_READERS: u32 = 8;
const MAX_MAP_GROWTH_ATTEMPTS: u32 = 32;

impl Default for LmdbOpenOptions {
    fn default() -> Self {
        Self {
            map_size_bytes: DEFAULT_LMDB_MAP_SIZE_BYTES,
            max_map_size_bytes: Some(DEFAULT_MAX_LMDB_MAP_SIZE_BYTES),
            max_readers: None,
            durability: DurabilityMode::Sync,
            maintenance: None,
        }
    }
}

impl LmdbOpenOptions {
    /// Creates open options with a fixed map size and default reader, durability, and maintenance settings.
    ///
    /// Call [`Self::with_max_map_size_bytes`] to opt into dynamic `MDB_MAP_FULL` auto-growth.
    #[must_use]
    pub fn new(map_size_bytes: usize) -> Self {
        Self {
            map_size_bytes,
            max_map_size_bytes: None,
            max_readers: None,
            durability: DurabilityMode::Sync,
            maintenance: None,
        }
    }

    /// Sets the initial LMDB map size in bytes.
    #[must_use]
    pub fn with_map_size_bytes(mut self, map_size_bytes: usize) -> Self {
        self.map_size_bytes = map_size_bytes;
        self
    }

    /// Sets the maximum ceiling in bytes for dynamic `MDB_MAP_FULL` auto-growth.
    #[must_use]
    pub fn with_max_map_size_bytes(mut self, max_map_size_bytes: usize) -> Self {
        self.max_map_size_bytes = Some(max_map_size_bytes);
        self
    }

    /// Sets the maximum number of concurrent LMDB reader slots.
    #[must_use]
    pub fn with_max_readers(mut self, max_readers: u32) -> Self {
        self.max_readers = Some(max_readers);
        self
    }

    /// Sets the commit durability mode for the underlying LMDB environment.
    #[must_use]
    pub fn with_durability(mut self, durability: DurabilityMode) -> Self {
        self.durability = durability;
        self
    }

    /// Enables background compaction with the supplied configuration.
    #[must_use]
    pub fn with_maintenance(mut self, maintenance: LmdbMaintenanceConfig) -> Self {
        self.maintenance = Some(maintenance);
        self
    }

    /// Loads LMDB open options from `SAGA_LMDB_MAP_SIZE_BYTES` and `SAGA_LMDB_MAX_READERS`.
    pub fn from_env() -> Result<Self, LmdbConfigError> {
        let (map_size, pinned) = map_size_bytes_with_source()?;
        let map_size = validate_map_size(map_size)
            .map_err(|msg| LmdbConfigError::InvalidMapSize(msg.into_boxed_str()))?;
        let max_readers = max_readers_override()?;
        let max_map_size_bytes = if pinned {
            None
        } else {
            Some(map_size.max(DEFAULT_MAX_LMDB_MAP_SIZE_BYTES))
        };
        Ok(Self {
            map_size_bytes: map_size,
            max_map_size_bytes,
            max_readers,
            durability: DurabilityMode::Sync,
            maintenance: None,
        })
    }

    pub(crate) fn validate(&self) -> Result<(), String> {
        validate_map_size(self.map_size_bytes)?;
        if let Some(max_cap) = self.max_map_size_bytes {
            validate_map_size(max_cap)?;
            if max_cap < self.map_size_bytes {
                return Err(format!(
                    "LMDB max_map_size_bytes ({max_cap}) must be >= map_size_bytes ({})",
                    self.map_size_bytes
                ));
            }
        }
        if let Some(readers) = self.max_readers {
            validate_max_readers(readers)?;
        }
        if let Some(maint) = &self.maintenance {
            if maint.compact_interval.is_zero() {
                return Err("LMDB maintenance compact_interval must be > 0".into());
            }
            if maint.runs_per_batch == 0 {
                return Err("LMDB maintenance runs_per_batch must be > 0".into());
            }
        }
        Ok(())
    }
}

fn os_page_size() -> usize {
    #[cfg(unix)]
    {
        unsafe extern "C" {
            fn getpagesize() -> core::ffi::c_int;
        }
        let size = unsafe { getpagesize() };
        if size > 0 { size as usize } else { 4096 }
    }
    #[cfg(not(unix))]
    {
        4096
    }
}

#[cfg(unix)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct EnvKey(u64, u64);

#[cfg(not(unix))]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct EnvKey(PathBuf);

fn env_key_for_canonical(canonical: &Path) -> std::io::Result<EnvKey> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::metadata(canonical)?;
        Ok(EnvKey(meta.dev(), meta.ino()))
    }
    #[cfg(not(unix))]
    {
        Ok(EnvKey(canonical.to_path_buf()))
    }
}

#[derive(Clone, Copy)]
pub(crate) struct SchemaTables {
    pub meta: Database<Str, Str>,
    pub participant_dedupe: Database<Str, Bytes>,
    pub participant_events: Database<Str, Bytes>,
    pub participant_runs: Database<Str, Bytes>,
    pub participant_unresolved: Database<Str, Bytes>,
    pub resolver_events: Database<Str, Bytes>,
    pub resolver_runs: Database<Str, Bytes>,
    pub resolver_unresolved: Database<Str, Bytes>,
}

type MaintenanceTask = Arc<dyn Fn(&SharedEnv, usize) + Send + Sync + 'static>;

fn add_interval(base: Instant, interval: Duration) -> Instant {
    base.checked_add(interval)
        .unwrap_or_else(|| base + Duration::from_secs(3600))
}

struct RegisteredJob {
    namespace: String,
    interval: Duration,
    runs_per_batch: usize,
    last_run: Instant,
    next_due: Instant,
    owners: Vec<(Weak<()>, LmdbMaintenanceConfig)>,
    task: MaintenanceTask,
}

impl RegisteredJob {
    fn new(
        namespace: String,
        config: &LmdbMaintenanceConfig,
        alive: Weak<()>,
        task: MaintenanceTask,
        now: Instant,
    ) -> Self {
        Self {
            namespace,
            interval: config.compact_interval,
            runs_per_batch: config.runs_per_batch,
            last_run: now,
            next_due: add_interval(now, config.compact_interval),
            owners: vec![(alive, config.clone())],
            task,
        }
    }

    fn recompute_effective(&mut self) {
        let old_interval = self.interval;
        if let Some((_, best_cfg)) = self
            .owners
            .iter()
            .min_by_key(|(_, cfg)| (cfg.compact_interval, std::cmp::Reverse(cfg.runs_per_batch)))
        {
            self.interval = best_cfg.compact_interval;
            self.runs_per_batch = best_cfg.runs_per_batch;
        }
        if self.interval != old_interval {
            self.next_due = add_interval(self.last_run, self.interval);
        }
    }
}

struct MaintenanceState {
    stop: bool,
    jobs: Vec<RegisteredJob>,
}

impl MaintenanceState {
    fn retain_live(&mut self) {
        self.jobs.retain_mut(|job| {
            job.owners.retain(|(w, _)| w.strong_count() > 0);
            if job.owners.is_empty() {
                false
            } else {
                job.recompute_effective();
                true
            }
        });
    }

    #[cfg(test)]
    fn min_interval(&self) -> Option<Duration> {
        self.jobs.iter().map(|job| job.interval).min()
    }

    fn earliest_due(&self) -> Option<Instant> {
        self.jobs.iter().map(|job| job.next_due).min()
    }
}

struct MaintenanceCoordinator {
    shared: Arc<(Mutex<MaintenanceState>, Condvar)>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl std::fmt::Debug for MaintenanceCoordinator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MaintenanceCoordinator")
            .finish_non_exhaustive()
    }
}

/// Drops the owner token before waking the maintenance thread so dead jobs
/// are pruned immediately and the thread recomputes its sleep interval.
pub(crate) struct MaintenanceHandle {
    alive: Option<Arc<()>>,
    shared: Arc<(Mutex<MaintenanceState>, Condvar)>,
}

impl Drop for MaintenanceHandle {
    fn drop(&mut self) {
        {
            let mut state = self
                .shared
                .0
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let _ = self.alive.take();
            state.retain_live();
        }
        self.shared.1.notify_all();
    }
}

const MAX_POISON_SKIP_SET: usize = 1024;
const POISON_RETRY_IDLE_TICKS: u32 = 16;

struct PoisonRunTracker {
    skipped: HashSet<String>,
    order: VecDeque<String>,
    idle_ticks: u32,
    last_scanned_detail_key: Option<String>,
}

impl PoisonRunTracker {
    fn new() -> Self {
        Self {
            skipped: HashSet::new(),
            order: VecDeque::new(),
            idle_ticks: 0,
            last_scanned_detail_key: None,
        }
    }

    fn contains(&self, run: &str) -> bool {
        self.skipped.contains(run)
    }

    /// Records a failing run in a bounded FIFO skip set. Returns `true` if this
    /// is the first time the run was added (so callers can log at `warn` once
    /// and downgrade repeat retry failures to `debug`).
    fn record_failure(&mut self, run: String) -> bool {
        if self.skipped.contains(&run) {
            return false;
        }
        if self.order.len() >= MAX_POISON_SKIP_SET
            && let Some(evicted) = self.order.pop_front()
        {
            self.skipped.remove(&evicted);
        }
        self.skipped.insert(run.clone());
        self.order.push_back(run);
        true
    }

    fn remove(&mut self, run: &str) {
        if self.skipped.remove(run) {
            self.order.retain(|existing| existing != run);
        }
    }

    fn next_retry_if_due(&mut self) -> Option<String> {
        if self.order.is_empty() {
            self.idle_ticks = 0;
            return None;
        }
        self.idle_ticks = self.idle_ticks.saturating_add(1);
        if self.idle_ticks < POISON_RETRY_IDLE_TICKS {
            return None;
        }
        self.idle_ticks = 0;
        let run = self.order.pop_front()?;
        self.order.push_back(run.clone());
        Some(run)
    }

    fn reset_idle_ticks(&mut self) {
        self.idle_ticks = 0;
    }
}

fn maintenance_loop(weak_env: Weak<SharedEnv>, shared: Arc<(Mutex<MaintenanceState>, Condvar)>) {
    let (lock, cvar) = &*shared;
    loop {
        let due_tasks: Vec<(String, usize, MaintenanceTask)> = {
            let mut state = lock.lock().unwrap_or_else(|poison| poison.into_inner());
            loop {
                if state.stop {
                    return;
                }
                state.retain_live();
                let Some(earliest_due) = state.earliest_due() else {
                    // Zero-CPU idle sleep when no live maintenance jobs remain.
                    state = cvar
                        .wait(state)
                        .unwrap_or_else(|poison| poison.into_inner());
                    continue;
                };
                let now = Instant::now();
                if now >= earliest_due {
                    break;
                }
                let wait_duration = earliest_due.saturating_duration_since(now);
                let (next_state, _wait_result) = cvar
                    .wait_timeout(state, wait_duration)
                    .unwrap_or_else(|poison| poison.into_inner());
                state = next_state;
                if state.stop {
                    return;
                }
            }
            state.retain_live();
            let now = Instant::now();
            let mut selected = Vec::new();
            for job in &mut state.jobs {
                if now >= job.next_due {
                    job.last_run = now;
                    job.next_due = add_interval(now, job.interval);
                    selected.push((
                        job.namespace.clone(),
                        job.runs_per_batch,
                        Arc::clone(&job.task),
                    ));
                }
            }
            selected
        };
        let Some(env) = weak_env.upgrade() else {
            return;
        };
        for (namespace, runs_per_batch, task) in due_tasks {
            if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                task(&env, runs_per_batch);
            })) {
                let reason = payload
                    .downcast_ref::<&str>()
                    .copied()
                    .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                    .unwrap_or("unknown panic payload");
                tracing::error!(
                    target: "core::saga",
                    event = "lmdb_maintenance_task_panicked",
                    reason,
                );
            }
            let finished_at = Instant::now();
            let mut state = lock.lock().unwrap_or_else(|poison| poison.into_inner());
            if let Some(job) = state.jobs.iter_mut().find(|j| j.namespace == namespace) {
                job.last_run = finished_at;
                job.next_due = add_interval(finished_at, job.interval);
            }
        }
        drop(env);
    }
}

/// Error wrapper for transaction callbacks that allows `SharedEnv` to detect
/// recoverable `MDB_MAP_FULL`, `MDB_MAP_RESIZED`, and `MDB_READERS_FULL` errors.
#[derive(Debug)]
pub(crate) enum LmdbTxError<E = String> {
    Heed(heed::Error),
    Other(E),
}

impl From<heed::Error> for LmdbTxError<String> {
    fn from(err: heed::Error) -> Self {
        Self::Heed(err)
    }
}

fn is_map_full(err: &heed::Error) -> bool {
    matches!(err, heed::Error::Mdb(heed::MdbError::MapFull))
}

fn is_map_resized(err: &heed::Error) -> bool {
    matches!(err, heed::Error::Mdb(heed::MdbError::MapResized))
}

fn is_readers_full(err: &heed::Error) -> bool {
    matches!(err, heed::Error::Mdb(heed::MdbError::ReadersFull))
}

pub(crate) struct SharedEnv {
    id: EnvKey,
    store: Option<LmdbMultiDbStore>,
    raw_env: Option<Env>,
    gate: RwLock<()>,
    map_size: AtomicUsize,
    max_map_size: usize,
    retired: AtomicBool,
    #[cfg(unix)]
    data_dev_ino: (u64, u64),
    #[cfg(test)]
    write_txns: AtomicUsize,
}

impl std::fmt::Debug for SharedEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedEnv")
            .field("map_size", &self.map_size.load(Ordering::Acquire))
            .field("max_map_size", &self.max_map_size)
            .field("retired", &self.retired.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

impl SharedEnv {
    pub(crate) fn env(&self) -> &Env {
        if let Some(store) = &self.store {
            store.env()
        } else {
            self.raw_env.as_ref().expect("SharedEnv holds store or env")
        }
    }

    #[cfg(test)]
    pub(crate) fn map_size(&self) -> usize {
        self.map_size.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn write_txn_count(&self) -> usize {
        self.write_txns.load(Ordering::Acquire)
    }

    fn try_grow_map(&self, observed_map_size: usize) -> Result<bool, String> {
        let _write_guard = self.gate.write().unwrap_or_else(|p| p.into_inner());
        if self.retired.load(Ordering::Acquire) {
            return Err("LMDB environment retired after failed resize".into());
        }
        let actual = self.env().info().map_size;
        let current = actual.max(self.map_size.load(Ordering::Acquire));
        if current > observed_map_size {
            self.map_size.store(current, Ordering::Release);
            return Ok(true);
        }
        if current >= self.max_map_size {
            return Ok(false);
        }
        let page_size = os_page_size();
        let doubled = current.saturating_mul(2);
        let raw_next = doubled.min(self.max_map_size);
        let next_size = raw_next - (raw_next % page_size);
        if next_size <= current {
            return Ok(false);
        }
        // SAFETY: `self.gate.write()` ensures zero active read or write
        // transactions on `self.env()` through this shared owner.
        if let Err(err) = unsafe { self.env().resize(next_size) } {
            self.retired.store(true, Ordering::Release);
            return Err(format!(
                "LMDB dynamic resize from {current} to {next_size} failed: {err}"
            ));
        }
        self.map_size.store(next_size, Ordering::Release);
        tracing::info!(
            target: "core::saga",
            event = "lmdb_map_auto_resized",
            previous_bytes = current,
            new_bytes = next_size,
            max_bytes = self.max_map_size,
        );
        Ok(true)
    }

    fn remap_resized(&self) -> Result<(), String> {
        let _write_guard = self.gate.write().unwrap_or_else(|p| p.into_inner());
        if self.retired.load(Ordering::Acquire) {
            return Err("LMDB environment retired after failed resize".into());
        }
        // SAFETY: `self.gate.write()` ensures zero active read or write
        // transactions on `self.env()` through this shared owner. `resize(0)`
        // adopts the enlarged map size written by another handle/process.
        if let Err(err) = unsafe { self.env().resize(0) } {
            self.retired.store(true, Ordering::Release);
            return Err(format!("LMDB remap after MDB_MAP_RESIZED failed: {err}"));
        }
        let new_size = self.env().info().map_size;
        self.map_size.store(new_size, Ordering::Release);
        Ok(())
    }

    pub(crate) fn with_read_txn<R>(
        &self,
        mut f: impl FnMut(&heed::RoTxn<'_>) -> Result<R, LmdbTxError<String>>,
    ) -> Result<R, String> {
        let mut cleared_readers = false;
        let mut remapped = false;
        loop {
            if self.retired.load(Ordering::Acquire) {
                return Err("LMDB environment retired after failed resize".into());
            }
            let _guard = self.gate.read().unwrap_or_else(|p| p.into_inner());
            if self.retired.load(Ordering::Acquire) {
                return Err("LMDB environment retired after failed resize".into());
            }
            let txn = match self.env().read_txn() {
                Ok(txn) => txn,
                Err(err) if is_readers_full(&err) && !cleared_readers => {
                    drop(_guard);
                    cleared_readers = true;
                    let _ = self.env().clear_stale_readers();
                    continue;
                }
                Err(err) if is_map_resized(&err) && !remapped => {
                    drop(_guard);
                    remapped = true;
                    self.remap_resized()?;
                    continue;
                }
                Err(err) => return Err(err.to_string()),
            };
            match f(&txn) {
                Ok(val) => match txn.commit() {
                    Ok(()) => return Ok(val),
                    Err(err) if is_map_resized(&err) && !remapped => {
                        drop(_guard);
                        remapped = true;
                        self.remap_resized()?;
                        continue;
                    }
                    Err(err) => return Err(err.to_string()),
                },
                Err(LmdbTxError::Heed(err)) if is_map_resized(&err) && !remapped => {
                    drop(txn);
                    drop(_guard);
                    remapped = true;
                    self.remap_resized()?;
                    continue;
                }
                Err(LmdbTxError::Heed(err)) if is_readers_full(&err) && !cleared_readers => {
                    drop(txn);
                    drop(_guard);
                    cleared_readers = true;
                    let _ = self.env().clear_stale_readers();
                    continue;
                }
                Err(LmdbTxError::Heed(err)) => return Err(err.to_string()),
                Err(LmdbTxError::Other(err)) => return Err(err),
            }
        }
    }

    pub(crate) fn with_write_txn<R>(
        &self,
        mut f: impl FnMut(&mut heed::RwTxn<'_>) -> Result<R, LmdbTxError<String>>,
    ) -> Result<R, String> {
        let mut remapped = false;
        let mut growth_attempts = 0u32;
        loop {
            if self.retired.load(Ordering::Acquire) {
                return Err("LMDB environment retired after failed resize".into());
            }
            let observed_map_size = self.map_size.load(Ordering::Acquire);
            let _guard = self.gate.read().unwrap_or_else(|p| p.into_inner());
            if self.retired.load(Ordering::Acquire) {
                return Err("LMDB environment retired after failed resize".into());
            }
            #[cfg(test)]
            self.write_txns.fetch_add(1, Ordering::Relaxed);
            let mut txn = match self.env().write_txn() {
                Ok(txn) => txn,
                Err(err) if is_map_resized(&err) && !remapped => {
                    drop(_guard);
                    remapped = true;
                    self.remap_resized()?;
                    continue;
                }
                Err(err) if is_map_full(&err) && growth_attempts < MAX_MAP_GROWTH_ATTEMPTS => {
                    drop(_guard);
                    if self.try_grow_map(observed_map_size)? {
                        growth_attempts += 1;
                        continue;
                    }
                    return Err(err.to_string());
                }
                Err(err) => return Err(err.to_string()),
            };
            match f(&mut txn) {
                Ok(val) => match txn.commit() {
                    Ok(()) => return Ok(val),
                    Err(err) if is_map_full(&err) && growth_attempts < MAX_MAP_GROWTH_ATTEMPTS => {
                        drop(_guard);
                        if self.try_grow_map(observed_map_size)? {
                            growth_attempts += 1;
                            continue;
                        }
                        return Err(err.to_string());
                    }
                    Err(err) if is_map_resized(&err) && !remapped => {
                        drop(_guard);
                        remapped = true;
                        self.remap_resized()?;
                        continue;
                    }
                    Err(err) => return Err(err.to_string()),
                },
                Err(LmdbTxError::Heed(err))
                    if is_map_full(&err) && growth_attempts < MAX_MAP_GROWTH_ATTEMPTS =>
                {
                    drop(txn);
                    drop(_guard);
                    if self.try_grow_map(observed_map_size)? {
                        growth_attempts += 1;
                        continue;
                    }
                    return Err(err.to_string());
                }
                Err(LmdbTxError::Heed(err)) if is_map_resized(&err) && !remapped => {
                    drop(txn);
                    drop(_guard);
                    remapped = true;
                    self.remap_resized()?;
                    continue;
                }
                Err(LmdbTxError::Heed(err)) => return Err(err.to_string()),
                Err(LmdbTxError::Other(err)) => return Err(err),
            }
        }
    }
}

impl Drop for SharedEnv {
    fn drop(&mut self) {
        // Close the underlying LmdbMultiDbStore / Env FIRST so readers/writers
        // and shared-lmdb's OPEN_ENV_PATHS entry are fully released before
        // `OWNERS` allows another open on this path.
        if let Some(store) = self.store.take() {
            close_store_safely(store);
        }
        if let Some(env) = self.raw_env.take() {
            close_env_safely(env);
        }
        let mut owners = OWNERS.lock().unwrap_or_else(|poison| poison.into_inner());
        if matches!(owners.get(&self.id), Some(EnvSlot::Closing)) {
            owners.remove(&self.id);
            OWNERS_CVAR.notify_all();
        }
    }
}

struct ActiveEnv {
    shared: Arc<SharedEnv>,
    canonical_path: PathBuf,
    initial_map_size: usize,
    max_readers: Option<u32>,
    durability: DurabilityMode,
    count: usize,
    tables: Arc<Mutex<Option<SchemaTables>>>,
    maintenance: Arc<Mutex<Option<MaintenanceCoordinator>>>,
}

enum EnvSlot {
    Opening,
    Active(Box<ActiveEnv>),
    Closing,
}

static OWNERS: LazyLock<Mutex<HashMap<EnvKey, EnvSlot>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static OWNERS_CVAR: LazyLock<Condvar> = LazyLock::new(Condvar::new);

struct OpeningGuard {
    id: EnvKey,
    armed: bool,
}

impl Drop for OpeningGuard {
    fn drop(&mut self) {
        if self.armed {
            let mut owners = OWNERS.lock().unwrap_or_else(|poison| poison.into_inner());
            if matches!(owners.get(&self.id), Some(EnvSlot::Opening)) {
                owners.remove(&self.id);
                OWNERS_CVAR.notify_all();
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct LmdbEnvOwner {
    id: EnvKey,
    #[allow(dead_code)]
    key: PathBuf,
    shared: Option<Arc<SharedEnv>>,
    tables: Option<SchemaTables>,
    tables_cell: Arc<Mutex<Option<SchemaTables>>>,
    maintenance_cell: Arc<Mutex<Option<MaintenanceCoordinator>>>,
}

impl std::fmt::Debug for SchemaTables {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchemaTables").finish_non_exhaustive()
    }
}

fn validate_map_size(size: usize) -> Result<usize, String> {
    if size == 0 {
        return Err("LMDB map_size_bytes must be > 0".into());
    }
    let page_size = os_page_size();
    let min_size = MIN_LMDB_MAP_SIZE_BYTES.max(page_size);
    if size < min_size {
        return Err(format!(
            "LMDB map_size_bytes must be at least {min_size} bytes (OS page size {page_size}, got {size})"
        ));
    }
    if !size.is_multiple_of(page_size) {
        return Err(format!(
            "LMDB map_size_bytes must be a multiple of OS page size {page_size} bytes (got {size})"
        ));
    }
    Ok(size)
}

fn validate_max_readers(readers: u32) -> Result<u32, String> {
    if readers < MIN_LMDB_MAX_READERS {
        return Err(format!(
            "LMDB max_readers must be at least {MIN_LMDB_MAX_READERS} (got {readers})"
        ));
    }
    Ok(readers)
}

fn close_store_safely(store: LmdbMultiDbStore) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        if heed::env_closing_event(store.env_path()).is_some() {
            let _ = store.prepare_for_closing();
        } else {
            drop(store);
        }
    }));
}

fn close_env_safely(env: Env) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        if heed::env_closing_event(env.path()).is_some() {
            let _ = env.prepare_for_closing();
        } else {
            drop(env);
        }
    }));
}

#[cfg(unix)]
fn data_file_dev_ino(env: &Env) -> Result<(u64, u64), String> {
    use std::os::unix::fs::MetadataExt;
    let file = env
        .try_clone_inner_file()
        .map_err(|e| format!("failed to clone LMDB data.mdb handle for identity check: {e}"))?;
    let meta = file
        .metadata()
        .map_err(|e| format!("failed to stat LMDB data.mdb handle: {e}"))?;
    Ok((meta.dev(), meta.ino()))
}

#[cfg(unix)]
fn verify_live_data_inode(canonical_dir: &Path, expected: (u64, u64)) -> Result<(), String> {
    use std::os::unix::fs::MetadataExt;
    let data_path = canonical_dir.join("data.mdb");
    let meta = std::fs::metadata(&data_path).map_err(|e| {
        format!(
            "refusing to reuse LMDB environment at {}: data.mdb missing or unreadable: {e}",
            canonical_dir.display()
        )
    })?;
    let actual = (meta.dev(), meta.ino());
    if actual != expected {
        return Err(format!(
            "refusing to reuse LMDB environment at {}: data.mdb inode changed (expected {expected:?}, found {actual:?})",
            canonical_dir.display()
        ));
    }
    Ok(())
}

fn durability_env_flags(durability: DurabilityMode) -> Result<heed::EnvFlags, String> {
    match durability {
        DurabilityMode::NoSync => Ok(heed::EnvFlags::NO_SYNC),
        DurabilityMode::Sync => Ok(heed::EnvFlags::empty()),
        DurabilityMode::NoMetaSync => Ok(heed::EnvFlags::NO_META_SYNC),
        other => Err(format!("unsupported LMDB durability mode: {other:?}")),
    }
}

fn clear_stale_readers_read_only(key: &Path, max_readers: u32) -> Result<(), String> {
    let env = unsafe {
        EnvOpenOptions::new()
            .read_txn_without_tls()
            .flags(heed::EnvFlags::READ_ONLY)
            .max_dbs(16)
            .max_readers(max_readers)
            .open(key)
    }
    .map_err(|e| e.to_string())?;
    let result = env
        .clear_stale_readers()
        .map(|_| ())
        .map_err(|e| e.to_string());
    close_env_safely(env);
    result
}

fn probe_env_schema(
    env: &Env,
    cleared_readers: &mut bool,
) -> Result<Option<(bool, usize)>, String> {
    let on_disk_map_size = env.info().map_size;
    let rtxn = match env.read_txn() {
        Ok(txn) => txn,
        Err(err) if is_readers_full(&err) && !*cleared_readers => {
            *cleared_readers = true;
            let _ = env.clear_stale_readers();
            return Ok(None);
        }
        Err(err) => return Err(err.to_string()),
    };
    let exists = check_existing_schema(env, &rtxn)?;
    rtxn.commit().map_err(|e| e.to_string())?;
    Ok(Some((exists, on_disk_map_size)))
}

/// Probes an existing `data.mdb` read-only via `shared_lmdb::LmdbMultiDbStore`
/// (with a raw read-only fallback when `"meta"` does not yet exist so legacy/unversioned
/// databases still fail closed with `INCOMPATIBLE_SCHEMA_MSG` instead of being mutated).
///
/// Clears stale reader slots and retries once on `MDB_READERS_FULL`.
/// Returns `(has_v4_schema, on_disk_map_size)`.
fn probe_existing_schema_read_only(key: &Path, max_readers: u32) -> Result<(bool, usize), String> {
    let mut cleared_readers = false;
    loop {
        let ro_config = MultiDbStoreConfig::new(["meta"]).with_on_disk_map_size();
        let ro_config = MultiDbStoreConfig {
            max_dbs: SAGA_LMDB_MAX_DBS,
            max_readers,
            ..ro_config
        };
        match LmdbMultiDbStore::open_existing_read_only(key, ro_config, "saga-lmdb-probe") {
            Ok(ro_store) => {
                let res = probe_env_schema(ro_store.env(), &mut cleared_readers);
                close_store_safely(ro_store);
                if let Some(found) = res? {
                    return Ok(found);
                }
            }
            Err(err) if err.is_readers_full() && !cleared_readers => {
                cleared_readers = true;
                clear_stale_readers_read_only(key, max_readers)?;
            }
            Err(LmdbError::Validation(msg)) if msg.contains("does not exist") => {
                // `meta` table is absent: inspect root DB read-only to distinguish an
                // empty freshly-created env from an unversioned/legacy database.
                let probe_env = unsafe {
                    EnvOpenOptions::new()
                        .read_txn_without_tls()
                        .flags(heed::EnvFlags::READ_ONLY)
                        .max_dbs(16)
                        .max_readers(max_readers)
                        .open(key)
                }
                .map_err(|e| e.to_string())?;
                let res = probe_env_schema(&probe_env, &mut cleared_readers);
                close_env_safely(probe_env);
                if let Some(found) = res? {
                    return Ok(found);
                }
            }
            Err(err) => return Err(err.to_string()),
        }
    }
}

impl LmdbEnvOwner {
    #[cfg(test)]
    pub(crate) fn acquire(path: &Path) -> heed::Result<Self> {
        Self::acquire_inner(path, None, None, None, None, true, false)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e).into())
    }

    #[cfg(test)]
    pub(crate) fn acquire_with_map_size(path: &Path, map_size_bytes: usize) -> heed::Result<Self> {
        Self::acquire_inner(path, Some(map_size_bytes), None, None, None, true, false)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e).into())
    }

    pub(crate) fn acquire_schema(path: &Path) -> Result<Self, String> {
        Self::acquire_inner(path, None, None, None, None, true, true)
    }

    #[cfg(test)]
    pub(crate) fn acquire_schema_with_map_size(
        path: &Path,
        map_size_bytes: usize,
    ) -> Result<Self, String> {
        Self::acquire_inner(path, Some(map_size_bytes), None, None, None, true, true)
    }

    pub(crate) fn acquire_schema_with_options(
        path: &Path,
        options: &LmdbOpenOptions,
    ) -> Result<Self, String> {
        options.validate()?;
        Self::acquire_inner(
            path,
            Some(options.map_size_bytes),
            options.max_map_size_bytes,
            options.max_readers,
            Some(options.durability),
            false,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn acquire_inner(
        path: &Path,
        explicit_map_size: Option<usize>,
        explicit_max_map_size: Option<usize>,
        explicit_max_readers: Option<u32>,
        explicit_durability: Option<DurabilityMode>,
        read_env_max_readers: bool,
        init_schema: bool,
    ) -> Result<Self, String> {
        let validated_explicit_map_size = explicit_map_size.map(validate_map_size).transpose()?;
        let validated_explicit_max_map_size =
            explicit_max_map_size.map(validate_map_size).transpose()?;
        let validated_explicit_max_readers =
            explicit_max_readers.map(validate_max_readers).transpose()?;
        let (env_map_size, env_map_size_pinned) = if validated_explicit_map_size.is_none() {
            let (sz, pinned) = map_size_bytes_with_source().map_err(|e| e.to_string())?;
            (Some(validate_map_size(sz)?), pinned)
        } else {
            (None, false)
        };
        let env_max_readers = if read_env_max_readers && validated_explicit_max_readers.is_none() {
            Some(max_readers_override().map_err(|e| e.to_string())?)
        } else {
            None
        };
        for legacy in ["journal", "dedupe"] {
            if path
                .join(legacy)
                .join("data.mdb")
                .try_exists()
                .map_err(|e| e.to_string())?
            {
                return Err(format!("incompatible split LMDB layout: {legacy}"));
            }
        }
        std::fs::create_dir_all(path).map_err(|e| e.to_string())?;
        let key = path.canonicalize().map_err(|e| e.to_string())?;
        let id = env_key_for_canonical(&key).map_err(|e| e.to_string())?;

        // Only serialize conflicting opens/closes for the same canonical path;
        // different paths execute opens and schema initialization in parallel.
        let mut owners = OWNERS.lock().unwrap_or_else(|poison| poison.into_inner());
        loop {
            match owners.get_mut(&id) {
                Some(EnvSlot::Opening | EnvSlot::Closing) => {
                    owners = OWNERS_CVAR
                        .wait(owners)
                        .unwrap_or_else(|poison| poison.into_inner());
                }
                Some(EnvSlot::Active(active)) => {
                    #[cfg(unix)]
                    verify_live_data_inode(&active.canonical_path, active.shared.data_dev_ino)?;
                    if let Some(req) = validated_explicit_map_size
                        && req != active.initial_map_size
                    {
                        return Err(format!(
                            "shared LMDB path already open with map_size={} (requested {req})",
                            active.initial_map_size
                        ));
                    }
                    if let Some(req) = validated_explicit_max_readers
                        && active.max_readers != Some(req)
                    {
                        return Err(format!(
                            "shared LMDB path already open with max_readers={:?} (requested {req})",
                            active.max_readers
                        ));
                    }
                    let required_durability = explicit_durability.unwrap_or(DurabilityMode::Sync);
                    if required_durability != active.durability {
                        return Err(format!(
                            "shared LMDB path already open with durability={:?} (requested {required_durability:?})",
                            active.durability
                        ));
                    }
                    if let Some(req_initial) = validated_explicit_map_size {
                        let req_max = validated_explicit_max_map_size.unwrap_or(req_initial);
                        if req_max != active.shared.max_map_size {
                            return Err(format!(
                                "shared LMDB path already open with max_map_size={} (requested {req_max})",
                                active.shared.max_map_size
                            ));
                        }
                    }
                    active.count += 1;
                    let mut owner = Self {
                        id,
                        key: active.canonical_path.clone(),
                        shared: Some(Arc::clone(&active.shared)),
                        tables: None,
                        tables_cell: Arc::clone(&active.tables),
                        maintenance_cell: Arc::clone(&active.maintenance),
                    };
                    drop(owners);
                    if init_schema {
                        owner.ensure_schema_tables()?;
                    }
                    return Ok(owner);
                }
                None => {
                    owners.insert(id.clone(), EnvSlot::Opening);
                    break;
                }
            }
        }
        drop(owners);

        let mut guard = OpeningGuard {
            id: id.clone(),
            armed: true,
        };
        let initial_map_size = validated_explicit_map_size
            .or(env_map_size)
            .expect("map_size validated above");
        let max_map_size = match validated_explicit_max_map_size {
            Some(cap) => cap,
            None if validated_explicit_map_size.is_some() || env_map_size_pinned => {
                initial_map_size
            }
            None => initial_map_size.max(DEFAULT_MAX_LMDB_MAP_SIZE_BYTES),
        };
        let max_readers = validated_explicit_max_readers.or_else(|| env_max_readers.flatten());
        let effective_max_readers = max_readers.unwrap_or(DEFAULT_LMDB_MAX_READERS);
        let durability = explicit_durability.unwrap_or(DurabilityMode::Sync);

        let (store, raw_env, tables) = if init_schema {
            let data_mdb = key.join("data.mdb");
            let (has_v4, on_disk_map_size) = if data_mdb.try_exists().map_err(|e| e.to_string())? {
                probe_existing_schema_read_only(&key, effective_max_readers)?
            } else {
                (false, 0)
            };
            if has_v4 {
                let page_size = os_page_size();
                let capped = on_disk_map_size.min(max_map_size);
                let aligned = capped - (capped % page_size);
                let open_map_size = initial_map_size.max(aligned);
                let mut config = MultiDbStoreConfig::new(SCHEMA_TABLES).with_durability(durability);
                config.map_size_bytes = open_map_size;
                config.max_dbs = SAGA_LMDB_MAX_DBS;
                config.max_readers = effective_max_readers;
                let store =
                    LmdbMultiDbStore::open(&key, config, "saga-lmdb").map_err(|e| e.to_string())?;
                let tables = {
                    let rtxn = store.env().read_txn().map_err(|e| e.to_string())?;
                    let tables = open_existing_schema_tables(store.env(), &rtxn);
                    let _ = rtxn.commit();
                    tables
                };
                match tables {
                    Ok(tables) => (Some(store), None, Some(tables)),
                    Err(err) => {
                        close_store_safely(store);
                        return Err(err);
                    }
                }
            } else {
                let flags = durability_env_flags(durability)?;
                let env = unsafe {
                    let mut opts = EnvOpenOptions::new().read_txn_without_tls();
                    opts.max_dbs(16)
                        .map_size(initial_map_size)
                        .max_readers(effective_max_readers);
                    if !flags.is_empty() {
                        opts.flags(flags);
                    }
                    opts.open(&key)
                }
                .map_err(|e| e.to_string())?;
                let _ = env.clear_stale_readers();
                let tables = match initialize_schema_tables(&env) {
                    Ok(tables) => tables,
                    Err(err) => {
                        close_env_safely(env);
                        return Err(err);
                    }
                };
                let store = LmdbMultiDbStore::from_env(env, SCHEMA_TABLES, "saga-lmdb")
                    .map_err(|e| e.to_string())?;
                (Some(store), None, Some(tables))
            }
        } else {
            let env = unsafe {
                let mut opts = EnvOpenOptions::new().read_txn_without_tls();
                opts.max_dbs(16)
                    .map_size(initial_map_size)
                    .max_readers(effective_max_readers);
                opts.open(&key)
            }
            .map_err(|e| e.to_string())?;
            let _ = env.clear_stale_readers();
            (None, Some(env), None)
        };

        let actual_map_size = store
            .as_ref()
            .map(LmdbMultiDbStore::env)
            .or(raw_env.as_ref())
            .expect("store or raw_env present")
            .info()
            .map_size;

        #[cfg(unix)]
        let data_dev_ino = {
            let env_ref = store
                .as_ref()
                .map(LmdbMultiDbStore::env)
                .or(raw_env.as_ref())
                .expect("store or raw_env present");
            match data_file_dev_ino(env_ref) {
                Ok(id_pair) => id_pair,
                Err(err) => {
                    if let Some(s) = store {
                        close_store_safely(s);
                    }
                    if let Some(e) = raw_env {
                        close_env_safely(e);
                    }
                    return Err(err);
                }
            }
        };

        let shared_env = Arc::new(SharedEnv {
            id: id.clone(),
            store,
            raw_env,
            gate: RwLock::new(()),
            map_size: AtomicUsize::new(actual_map_size),
            max_map_size,
            retired: AtomicBool::new(false),
            #[cfg(unix)]
            data_dev_ino,
            #[cfg(test)]
            write_txns: AtomicUsize::new(0),
        });
        let tables_cell = Arc::new(Mutex::new(tables));
        let maintenance_cell = Arc::new(Mutex::new(None));
        let mut owners = OWNERS.lock().unwrap_or_else(|poison| poison.into_inner());
        guard.armed = false;
        owners.insert(
            id.clone(),
            EnvSlot::Active(Box::new(ActiveEnv {
                shared: Arc::clone(&shared_env),
                canonical_path: key.clone(),
                initial_map_size,
                max_readers,
                durability,
                count: 1,
                tables: Arc::clone(&tables_cell),
                maintenance: Arc::clone(&maintenance_cell),
            })),
        );
        OWNERS_CVAR.notify_all();
        Ok(Self {
            id,
            key,
            shared: Some(shared_env),
            tables,
            tables_cell,
            maintenance_cell,
        })
    }

    pub(crate) fn env(&self) -> &Env {
        self.shared
            .as_deref()
            .expect("live LMDB owner has a shared env")
            .env()
    }

    pub(crate) fn shared_env(&self) -> &Arc<SharedEnv> {
        self.shared
            .as_ref()
            .expect("live LMDB owner has a shared env")
    }

    pub(crate) fn identity_token(&self) -> String {
        #[cfg(unix)]
        {
            format!("{}:{}", self.id.0, self.id.1)
        }
        #[cfg(not(unix))]
        {
            self.key.to_string_lossy().into_owned()
        }
    }

    pub(crate) fn ensure_schema_tables(&mut self) -> Result<SchemaTables, String> {
        if let Some(tables) = self.tables {
            return Ok(tables);
        }
        let mut guard = self
            .tables_cell
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if guard.is_none() {
            *guard = Some(initialize_schema_tables(self.env())?);
        }
        let tables = guard.expect("schema tables initialized above");
        self.tables = Some(tables);
        Ok(tables)
    }

    pub(crate) fn register_maintenance(
        &self,
        namespace: String,
        config: &LmdbMaintenanceConfig,
        task: MaintenanceTask,
    ) -> Result<MaintenanceHandle, String> {
        let token = Arc::new(());
        let alive = Arc::downgrade(&token);
        let mut maint_guard = self
            .maintenance_cell
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let now = Instant::now();
        let shared = if let Some(maint) = &mut *maint_guard {
            let mut state = maint
                .shared
                .0
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            state.retain_live();
            if let Some(existing) = state.jobs.iter_mut().find(|job| job.namespace == namespace) {
                existing.owners.push((alive, config.clone()));
                existing.recompute_effective();
            } else {
                state
                    .jobs
                    .push(RegisteredJob::new(namespace, config, alive, task, now));
            }
            drop(state);
            maint.shared.1.notify_all();
            Arc::clone(&maint.shared)
        } else {
            let shared_env = self
                .shared
                .as_ref()
                .ok_or_else(|| "LMDB environment owner is no longer active".to_string())?;
            let shared = Arc::new((
                Mutex::new(MaintenanceState {
                    stop: false,
                    jobs: vec![RegisteredJob::new(namespace, config, alive, task, now)],
                }),
                Condvar::new(),
            ));
            let weak_env = Arc::downgrade(shared_env);
            let shared_for_thread = Arc::clone(&shared);
            let thread = std::thread::Builder::new()
                .name("saga-lmdb-maint".into())
                .spawn(move || maintenance_loop(weak_env, shared_for_thread))
                .map_err(|e| format!("failed to spawn LMDB maintenance thread: {e}"))?;
            *maint_guard = Some(MaintenanceCoordinator {
                shared: Arc::clone(&shared),
                thread: Some(thread),
            });
            shared
        };
        Ok(MaintenanceHandle {
            alive: Some(token),
            shared,
        })
    }
}

impl Drop for LmdbEnvOwner {
    fn drop(&mut self) {
        let shared = self.shared.take();
        let (is_last, maintenance_cell) = {
            let mut owners = OWNERS.lock().unwrap_or_else(|poison| poison.into_inner());
            match owners.get_mut(&self.id) {
                Some(EnvSlot::Active(active)) if active.count > 1 => {
                    active.count -= 1;
                    (false, None)
                }
                Some(EnvSlot::Active(_)) => {
                    let Some(EnvSlot::Active(active)) =
                        owners.insert(self.id.clone(), EnvSlot::Closing)
                    else {
                        unreachable!();
                    };
                    let maintenance_cell = Arc::clone(&active.maintenance);
                    drop(active);
                    (true, Some(maintenance_cell))
                }
                _ => (false, None),
            }
        };
        if !is_last {
            drop(shared);
            return;
        }
        let maintenance = maintenance_cell.and_then(|cell| {
            cell.lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .take()
        });
        if let Some(mut maint) = maintenance {
            {
                let mut state = maint
                    .shared
                    .0
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner());
                state.stop = true;
            }
            maint.shared.1.notify_all();
            if let Some(thread) = maint.thread.take()
                && thread.thread().id() != std::thread::current().id()
            {
                let _ = thread.join();
            }
        }
        // Dropping `shared` only removes `EnvSlot::Closing` from `OWNERS`
        // inside `SharedEnv::drop` *after* the last `Arc<SharedEnv>` (including
        // any self-dropping maintenance thread) has dropped and closed `Env`.
        drop(shared);
    }
}

/// Every production opener uses the same options; malformed overrides fail closed.
fn parse_map_size(raw: Option<&str>) -> std::io::Result<usize> {
    match raw {
        None => Ok(DEFAULT_LMDB_MAP_SIZE_BYTES),
        Some(raw) => raw
            .parse::<usize>()
            .ok()
            .filter(|size| *size > 0)
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "SAGA_LMDB_MAP_SIZE_BYTES must be a positive usize",
                )
            }),
    }
}
fn map_size_bytes_with_source() -> Result<(usize, bool), LmdbConfigError> {
    match std::env::var("SAGA_LMDB_MAP_SIZE_BYTES") {
        Ok(raw) => parse_map_size(Some(&raw))
            .map(|sz| (sz, true))
            .map_err(|e| LmdbConfigError::InvalidEnvVar {
                name: "SAGA_LMDB_MAP_SIZE_BYTES",
                reason: e.to_string().into_boxed_str(),
            }),
        Err(std::env::VarError::NotPresent) => Ok((DEFAULT_LMDB_MAP_SIZE_BYTES, false)),
        Err(error) => Err(LmdbConfigError::InvalidEnvVar {
            name: "SAGA_LMDB_MAP_SIZE_BYTES",
            reason: error.to_string().into_boxed_str(),
        }),
    }
}

fn parse_max_readers(raw: Option<&str>) -> Result<Option<u32>, LmdbConfigError> {
    match raw {
        None => Ok(None),
        Some(raw) => {
            let readers = raw
                .parse::<u32>()
                .map_err(|_| LmdbConfigError::InvalidEnvVar {
                    name: "SAGA_LMDB_MAX_READERS",
                    reason: "must be a positive u32".into(),
                })?;
            validate_max_readers(readers)
                .map(Some)
                .map_err(|msg| LmdbConfigError::InvalidMaxReaders(msg.into_boxed_str()))
        }
    }
}

fn max_readers_override() -> Result<Option<u32>, LmdbConfigError> {
    match std::env::var("SAGA_LMDB_MAX_READERS") {
        Ok(raw) => parse_max_readers(Some(&raw)),
        Err(std::env::VarError::NotPresent) => parse_max_readers(None),
        Err(error) => Err(LmdbConfigError::InvalidEnvVar {
            name: "SAGA_LMDB_MAX_READERS",
            reason: error.to_string().into_boxed_str(),
        }),
    }
}

const SCHEMA_VERSION: &str = "4";
const SCHEMA_TABLES: [&str; 8] = [
    "meta",
    "participant_dedupe",
    "participant_events",
    "participant_runs",
    "participant_unresolved",
    "resolver_events",
    "resolver_runs",
    "resolver_unresolved",
];
const INCOMPATIBLE_SCHEMA_MSG: &str =
    "incompatible terminal resolver journal schema / participant schema: required=4";

fn check_existing_schema(env: &Env, txn: &heed::RoTxn<'_>) -> Result<bool, String> {
    // The unnamed database lists named databases. Never create a fresh schema
    // over an old or unversioned recovery store.
    let root = env
        .open_database::<Str, Bytes>(txn, None)
        .map_err(|e| e.to_string())?;
    let meta = env
        .open_database::<Str, Str>(txn, Some("meta"))
        .map_err(|e| e.to_string())?;
    if let Some(meta) = meta {
        if meta.get(txn, "schema_version").map_err(|e| e.to_string())? != Some(SCHEMA_VERSION) {
            return Err(INCOMPATIBLE_SCHEMA_MSG.into());
        }
        let names = root
            .ok_or("missing schema directory")?
            .iter(txn)
            .map_err(|e| e.to_string())?
            .map(|row| row.map(|(name, _)| name.to_owned()))
            .collect::<heed::Result<Vec<_>>>()
            .map_err(|e| e.to_string())?;
        if !SCHEMA_TABLES
            .iter()
            .all(|required| names.iter().any(|name| name == required))
        {
            return Err("incompatible or incomplete v4 schema".into());
        }
        Ok(true)
    } else if root.is_some_and(|db| db.len(txn).unwrap_or(1) != 0) {
        Err(INCOMPATIBLE_SCHEMA_MSG.into())
    } else {
        Ok(false)
    }
}

fn open_existing_schema_tables(env: &Env, txn: &heed::RoTxn<'_>) -> Result<SchemaTables, String> {
    let open_bytes = |name: &str| {
        env.open_database::<Str, Bytes>(txn, Some(name))
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("missing database: {name}"))
    };
    let meta = env
        .open_database::<Str, Str>(txn, Some("meta"))
        .map_err(|e| e.to_string())?
        .ok_or("missing database: meta")?;
    Ok(SchemaTables {
        meta,
        participant_dedupe: open_bytes("participant_dedupe")?,
        participant_events: open_bytes("participant_events")?,
        participant_runs: open_bytes("participant_runs")?,
        participant_unresolved: open_bytes("participant_unresolved")?,
        resolver_events: open_bytes("resolver_events")?,
        resolver_runs: open_bytes("resolver_runs")?,
        resolver_unresolved: open_bytes("resolver_unresolved")?,
    })
}

/// Shared v4 schema. Read-only validation avoids taking a write transaction
/// on already-initialized environments; creation/validation is one write txn.
/// Guarded per `ActiveEnv` outside the global `OWNERS` lock so all 8 DBI
/// handles are published into `MDB_env` before any transaction runs on another
/// thread without blocking opens for unrelated paths.
fn initialize_schema_tables(env: &Env) -> Result<SchemaTables, String> {
    {
        let rtxn = env.read_txn().map_err(|e| e.to_string())?;
        if check_existing_schema(env, &rtxn)? {
            let tables = open_existing_schema_tables(env, &rtxn)?;
            rtxn.commit().map_err(|e| e.to_string())?;
            return Ok(tables);
        }
        rtxn.commit().map_err(|e| e.to_string())?;
    }
    let mut txn = env.write_txn().map_err(|e| e.to_string())?;
    if check_existing_schema(env, &txn)? {
        let tables = open_existing_schema_tables(env, &txn)?;
        txn.commit().map_err(|e| e.to_string())?;
        return Ok(tables);
    }
    let meta = env
        .create_database::<Str, Str>(&mut txn, Some("meta"))
        .map_err(|e| e.to_string())?;
    meta.put(&mut txn, "schema_version", SCHEMA_VERSION)
        .map_err(|e| e.to_string())?;
    let mut create_bytes = |name: &str| {
        env.create_database::<Str, Bytes>(&mut txn, Some(name))
            .map_err(|e| e.to_string())
    };
    let tables = SchemaTables {
        meta,
        participant_dedupe: create_bytes("participant_dedupe")?,
        participant_events: create_bytes("participant_events")?,
        participant_runs: create_bytes("participant_runs")?,
        participant_unresolved: create_bytes("participant_unresolved")?,
        resolver_events: create_bytes("resolver_events")?,
        resolver_runs: create_bytes("resolver_runs")?,
        resolver_unresolved: create_bytes("resolver_unresolved")?,
    };
    txn.commit().map_err(|e| e.to_string())?;
    Ok(tables)
}

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

fn push_hex(out: &mut String, value: &str) {
    for &byte in value.as_bytes() {
        out.push(HEX_LOWER[(byte >> 4) as usize] as char);
        out.push(HEX_LOWER[(byte & 0x0f) as usize] as char);
    }
}

pub(crate) fn hex(value: &str) -> String {
    let mut out = String::with_capacity(value.len() * 2);
    push_hex(&mut out, value);
    out
}

fn push_base64url(out: &mut String, bytes: &[u8; 32]) {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as usize;
        let b1 = chunk.get(1).copied().unwrap_or(0) as usize;
        let b2 = chunk.get(2).copied().unwrap_or(0) as usize;
        out.push(ALPHABET[b0 >> 2] as char);
        out.push(ALPHABET[((b0 & 0x03) << 4) | (b1 >> 4)] as char);
        if chunk.len() > 1 {
            out.push(ALPHABET[((b1 & 0x0f) << 2) | (b2 >> 6)] as char);
        }
        if chunk.len() > 2 {
            out.push(ALPHABET[b2 & 0x3f] as char);
        }
    }
}

/// Encodes a run-scoped dedupe marker within LMDB's 511-byte key limit.
/// Short markers stay hex-encoded for wire compatibility; longer markers (up to
/// `MAX_DEDUPE_KEY_BYTES`, e.g. UUIDs) use a disjoint `"h:"` + BLAKE3 base64url suffix.
pub(crate) fn dedupe_key(run: &str, marker: &str) -> Result<String, String> {
    if marker.len() > MAX_DEDUPE_KEY_BYTES {
        return Err(format!(
            "dedupe key exceeds maximum length of {MAX_DEDUPE_KEY_BYTES} bytes"
        ));
    }
    let hex_len = marker.len() * 2;
    if run.len() + hex_len <= 511 {
        let mut out = String::with_capacity(run.len() + hex_len);
        out.push_str(run);
        push_hex(&mut out, marker);
        return Ok(out);
    }
    let digest = *blake3::hash(marker.as_bytes()).as_bytes();
    let mut out = String::with_capacity(run.len() + 2 + 43);
    out.push_str(run);
    out.push_str("h:");
    push_base64url(&mut out, &digest);
    if out.len() > 511 {
        return Err("dedupe key exceeds LMDB key capacity".into());
    }
    Ok(out)
}

pub(crate) fn run_key(namespace: &str, key: &RunKey) -> Result<String, String> {
    let out = format!("{namespace}{:020}:{}:{:020}:", key.0, hex(&key.1), key.2);
    if out.len() + 64 > 511 {
        return Err("run identity exceeds LMDB key capacity".into());
    }
    Ok(out)
}
pub(crate) fn parse_u64_fixed_20(raw: &str, label: &str) -> Result<u64, String> {
    if raw.len() != 20 || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid 20-digit {label}"));
    }
    raw.parse::<u64>().map_err(|e| e.to_string())
}

fn validate_and_split_run<'a>(
    namespace: &str,
    key: &'a str,
) -> Result<(u64, &'a str, u64), String> {
    let mut parts = key
        .strip_prefix(namespace)
        .ok_or("foreign run namespace")?
        .split(':');
    let id_raw = parts.next().ok_or("missing saga id")?;
    let id = parse_u64_fixed_20(id_raw, "saga id")?;
    let encoded = parts.next().ok_or("missing saga type")?;
    let start_raw = parts.next().ok_or("missing run start")?;
    let start = parse_u64_fixed_20(start_raw, "run start")?;
    if parts.next() != Some("") || parts.next().is_some() {
        return Err("invalid run identity".into());
    }
    if encoded.len() % 2 != 0
        || !encoded
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err("invalid run identity".into());
    }
    Ok((id, encoded, start))
}

fn hex_matches_str(encoded: &str, plain: &str) -> bool {
    let plain_bytes = plain.as_bytes();
    let enc_bytes = encoded.as_bytes();
    if enc_bytes.len() != plain_bytes.len() * 2 {
        return false;
    }
    enc_bytes
        .as_chunks::<2>()
        .0
        .iter()
        .zip(plain_bytes)
        .all(|(&pair, &b)| {
            pair[0] == HEX_LOWER[(b >> 4) as usize] && pair[1] == HEX_LOWER[(b & 0x0f) as usize]
        })
}

pub(crate) fn parse_saga_id(namespace: &str, key: &str) -> Result<u64, String> {
    validate_and_split_run(namespace, key).map(|(id, _, _)| id)
}

pub(crate) fn saga_type_matches(
    namespace: &str,
    key: &str,
    saga_type: &str,
) -> Result<bool, String> {
    let (_, encoded, _) = validate_and_split_run(namespace, key)?;
    Ok(hex_matches_str(encoded, saga_type))
}

pub(crate) fn has_empty_saga_type(namespace: &str, key: &str) -> Result<bool, String> {
    saga_type_matches(namespace, key, "")
}

pub(crate) fn run_key_matches_parts(
    namespace: &str,
    key: &str,
    saga_id: u64,
    saga_type: &str,
    saga_started_at_millis: u64,
) -> Result<bool, String> {
    let (id, encoded, start) = validate_and_split_run(namespace, key)?;
    Ok(id == saga_id && start == saga_started_at_millis && hex_matches_str(encoded, saga_type))
}

#[cfg(test)]
pub(crate) fn run_key_matches(
    namespace: &str,
    key: &str,
    expected: &RunKey,
) -> Result<bool, String> {
    run_key_matches_parts(namespace, key, expected.0, expected.1.as_ref(), expected.2)
}

pub(crate) fn parse_row_key(key: &str) -> Result<(&str, u64), String> {
    if key.len() <= 20 {
        return Err("index row key truncated".into());
    }
    let split = key.len() - 20;
    if !key.is_char_boundary(split) {
        return Err("index row key malformed".into());
    }
    let (run_prefix, seq_suffix) = key.split_at(split);
    let seq = parse_u64_fixed_20(seq_suffix, "sequence")?;
    Ok((run_prefix, seq))
}

pub(crate) fn parse_run(namespace: &str, key: &str) -> Result<RunKey, String> {
    let (id, encoded, start) = validate_and_split_run(namespace, key)?;
    let bytes = encoded
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            let pair = std::str::from_utf8(pair).map_err(|e| e.to_string())?;
            u8::from_str_radix(pair, 16).map_err(|e| e.to_string())
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok((
        id,
        String::from_utf8(bytes).map_err(|e| e.to_string())?.into(),
        start,
    ))
}
#[repr(C, align(16))]
struct AlignedStackBuf([u8; 128]);

fn with_aligned_bytes<R>(
    bytes: &[u8],
    scratch: Option<&mut rkyv::util::AlignedVec<16>>,
    f: impl FnOnce(&[u8]) -> R,
) -> R {
    if (bytes.as_ptr() as usize).is_multiple_of(16) {
        return f(bytes);
    }
    if bytes.len() <= 128 {
        let mut buf = AlignedStackBuf([0u8; 128]);
        buf.0[..bytes.len()].copy_from_slice(bytes);
        return f(&buf.0[..bytes.len()]);
    }
    if let Some(aligned) = scratch {
        aligned.clear();
        aligned.extend_from_slice(bytes);
        return f(aligned);
    }
    let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(bytes.len());
    aligned.extend_from_slice(bytes);
    f(&aligned)
}

pub(crate) fn with_archived_rkyv<T, R>(
    bytes: &[u8],
    scratch: Option<&mut rkyv::util::AlignedVec<16>>,
    f: impl FnOnce(&T::Archived) -> Result<R, String>,
) -> Result<R, String>
where
    T: rkyv::Archive,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>,
{
    const { assert!(core::mem::align_of::<T::Archived>() <= 16) };
    with_aligned_bytes(bytes, scratch, |aligned| {
        let archived =
            rkyv::access::<T::Archived, rkyv::rancor::Error>(aligned).map_err(|e| e.to_string())?;
        f(archived)
    })
}

pub(crate) fn decode_rkyv_with_scratch<T>(
    bytes: &[u8],
    scratch: Option<&mut rkyv::util::AlignedVec<16>>,
) -> Result<T, String>
where
    T: rkyv::Archive,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>
        + rkyv::Deserialize<T, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
{
    with_archived_rkyv::<T, T>(bytes, scratch, |archived| {
        rkyv::deserialize::<T, rkyv::rancor::Error>(archived).map_err(|e| e.to_string())
    })
}

pub(crate) fn decode_rkyv<T>(bytes: &[u8]) -> Result<T, String>
where
    T: rkyv::Archive,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>
        + rkyv::Deserialize<T, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
{
    decode_rkyv_with_scratch(bytes, None)
}
pub(crate) fn decode_summary(bytes: &[u8]) -> Result<RunSummary, String> {
    decode_rkyv(bytes)
}

fn run_start_millis(key: &str) -> Result<u64, String> {
    let raw = key.rsplit(':').nth(1).ok_or("missing run start")?;
    parse_u64_fixed_20(raw, "run start")
}

/// Validates invariants on a decoded `SagaContext` read from durable storage.
pub(crate) fn validate_saga_context(ctx: &crate::SagaContext) -> Result<(), String> {
    if ctx.saga_started_at_millis == 0
        || ctx.saga_started_at_millis > crate::context::MAX_OBSERVABLE_RUN_START_MILLIS
    {
        return Err(format!(
            "corrupt SagaContext: invalid saga_started_at_millis={}",
            ctx.saga_started_at_millis
        ));
    }
    if ctx.step_name.is_empty() {
        return Err("corrupt SagaContext: empty step_name".into());
    }
    crate::workflow_contract::validate_saga_topic(&ctx.saga_type)
        .map_err(|reason| format!("corrupt SagaContext: invalid saga_type: {reason}"))
}

/// Validates invariants on a zero-copy archived `SagaContext` read from durable storage.
pub(crate) fn validate_archived_saga_context(
    ctx: &crate::context::ArchivedSagaContext,
) -> Result<(), String> {
    let started = ctx.saga_started_at_millis.to_native();
    if started == 0 || started > crate::context::MAX_OBSERVABLE_RUN_START_MILLIS {
        return Err(format!(
            "corrupt SagaContext: invalid saga_started_at_millis={started}"
        ));
    }
    if ctx.step_name.is_empty() {
        return Err("corrupt SagaContext: empty step_name".into());
    }
    crate::workflow_contract::validate_saga_topic(&ctx.saga_type)
        .map_err(|reason| format!("corrupt SagaContext: invalid saga_type: {reason}"))
}

/// Deletes every key matching `prefix` from `db` in O(1) auxiliary memory using cursor deletion.
pub(crate) fn delete_prefix_cursor(
    txn: &mut heed::RwTxn<'_>,
    db: Database<Str, Bytes>,
    prefix: &str,
) -> Result<(), heed::Error> {
    let mut iter = db
        .remap_data_type::<DecodeIgnore>()
        .prefix_iter_mut(txn, prefix)?;
    while let Some(item) = iter.next() {
        let _ = item?;
        // SAFETY: no reference to the current key/value is kept across `del_current`.
        unsafe { iter.del_current()? };
    }
    Ok(())
}

/// Row staged for transactional batch append through `IndexedStore::append_staged_rows`.
pub(crate) struct StagedRow<T> {
    pub run_key: String,
    pub known_previous: Option<RunSummary>,
    pub run_start_millis: u64,
    pub phase: u8,
    pub at_millis: u64,
    pub payload: T,
}

/// Indexed raw operations shared by participant and resolver stores. No history
/// decoding on open, and maintenance stages at most 256 keys/rows per txn.
pub(crate) struct IndexedStore {
    pub shared: Arc<SharedEnv>,
    pub rows: Database<Str, Bytes>,
    pub runs: Database<Str, Bytes>,
    pub unresolved: Database<Str, Bytes>,
    pub dedupe: Database<Str, Bytes>,
    pub meta: Database<Str, Str>,
    pub namespace: String,
    pub counter: String,
    pub counter_guard: String,
    // Dropped before `_owner` so the maintenance thread prunes this job before env close.
    _maintenance_token: Option<MaintenanceHandle>,
    _owner: LmdbEnvOwner,
}
impl std::fmt::Debug for IndexedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexedStore")
            .field("namespace", &self.namespace)
            .finish()
    }
}
impl IndexedStore {
    #[cfg(test)]
    pub fn env(&self) -> &Env {
        self.shared.env()
    }

    pub fn with_read_txn<R>(
        &self,
        f: impl FnMut(&heed::RoTxn<'_>) -> Result<R, LmdbTxError<String>>,
    ) -> Result<R, String> {
        self.shared.with_read_txn(f)
    }

    pub fn with_write_txn<R>(
        &self,
        f: impl FnMut(&mut heed::RwTxn<'_>) -> Result<R, LmdbTxError<String>>,
    ) -> Result<R, String> {
        self.shared.with_write_txn(f)
    }

    pub fn open(owner: LmdbEnvOwner, kind: &str, namespace: String) -> Result<Self, String> {
        Self::open_inner(
            owner,
            kind,
            namespace,
            None::<fn(&heed::RwTxn<'_>, &SchemaTables) -> Result<(), String>>,
        )
    }

    pub fn open_with_check(
        owner: LmdbEnvOwner,
        kind: &str,
        namespace: String,
        check: impl FnOnce(&heed::RwTxn<'_>, &SchemaTables) -> Result<(), String>,
    ) -> Result<Self, String> {
        Self::open_inner(owner, kind, namespace, Some(check))
    }

    fn open_inner(
        mut owner: LmdbEnvOwner,
        kind: &str,
        namespace: String,
        check: Option<impl FnOnce(&heed::RwTxn<'_>, &SchemaTables) -> Result<(), String>>,
    ) -> Result<Self, String> {
        let tables = owner.ensure_schema_tables()?;
        let shared = Arc::clone(owner.shared_env());
        let counter = format!("{kind}:{namespace}next_sequence");
        let counter_guard = format!("{counter}:last_allocated");
        let (rows, runs, unresolved) = match kind {
            "participant" => (
                tables.participant_events,
                tables.participant_runs,
                tables.participant_unresolved,
            ),
            "resolver" => (
                tables.resolver_events,
                tables.resolver_runs,
                tables.resolver_unresolved,
            ),
            other => return Err(format!("unknown indexed store kind: {other}")),
        };
        let meta = tables.meta;
        let dedupe = tables.participant_dedupe;
        let fast = if check.is_some() {
            None
        } else {
            shared.with_read_txn(|rtxn| {
                if meta
                    .get(rtxn, &counter)
                    .map_err(LmdbTxError::Heed)?
                    .is_some()
                    && let Some(raw) = meta
                        .get(rtxn, "max_run_start_millis")
                        .map_err(LmdbTxError::Heed)?
                {
                    let high_water = raw
                        .parse::<u64>()
                        .map_err(|e| LmdbTxError::Other(e.to_string()))?;
                    Ok(Some(high_water))
                } else {
                    Ok(None)
                }
            })?
        };
        let high_water = match fast {
            Some(high_water) => high_water,
            None => {
                let mut check = check;
                shared.with_write_txn(|txn| {
                    if let Some(check_fn) = check.take() {
                        check_fn(txn, &tables).map_err(LmdbTxError::Other)?;
                    }
                    if meta
                        .get(txn, &counter)
                        .map_err(LmdbTxError::Heed)?
                        .is_none()
                    {
                        let has_dedupe_orphans = kind == "participant"
                            && dedupe
                                .prefix_iter(txn, &namespace)
                                .map_err(LmdbTxError::Heed)?
                                .next()
                                .is_some();
                        if has_dedupe_orphans
                            || runs
                                .prefix_iter(txn, &namespace)
                                .map_err(LmdbTxError::Heed)?
                                .next()
                                .is_some()
                            || rows
                                .prefix_iter(txn, &namespace)
                                .map_err(LmdbTxError::Heed)?
                                .next()
                                .is_some()
                            || unresolved
                                .prefix_iter(txn, &namespace)
                                .map_err(LmdbTxError::Heed)?
                                .next()
                                .is_some()
                        {
                            return Err(LmdbTxError::Other("next_sequence is missing".into()));
                        }
                        meta.put(txn, &counter, "1").map_err(LmdbTxError::Heed)?;
                        meta.put(txn, &counter_guard, "0")
                            .map_err(LmdbTxError::Heed)?;
                    }
                    let high_water = match meta
                        .get(txn, "max_run_start_millis")
                        .map_err(LmdbTxError::Heed)?
                    {
                        Some(raw) => raw
                            .parse::<u64>()
                            .map_err(|e| LmdbTxError::Other(e.to_string()))?,
                        None => {
                            // Upgrade existing indexed journals once, without decoding history.
                            // The high water is environment-wide, including all namespaces.
                            let mut high_water = 0;
                            for db in [tables.participant_runs, tables.resolver_runs] {
                                for row in db.iter(txn).map_err(LmdbTxError::Heed)? {
                                    let (key, _) = row.map_err(LmdbTxError::Heed)?;
                                    if !key.starts_with('~') {
                                        high_water = high_water.max(
                                            run_start_millis(key).map_err(LmdbTxError::Other)?,
                                        );
                                    }
                                }
                            }
                            meta.put(txn, "max_run_start_millis", &high_water.to_string())
                                .map_err(LmdbTxError::Heed)?;
                            high_water
                        }
                    };
                    Ok(high_water)
                })?
            }
        };
        crate::SagaContext::observe_run_start_millis(high_water);
        Ok(Self {
            shared,
            rows,
            runs,
            unresolved,
            dedupe,
            meta,
            namespace,
            counter,
            counter_guard,
            _maintenance_token: None,
            _owner: owner,
        })
    }
    pub fn register_maintenance(
        &mut self,
        config: &LmdbMaintenanceConfig,
        keep: impl Fn(
            &str,
            &[u8],
            &RunSummary,
            &mut rkyv::util::AlignedVec<16>,
        ) -> Result<RowDisposition, String>
        + Send
        + Sync
        + 'static,
    ) -> Result<(), String> {
        let rows = self.rows;
        let runs = self.runs;
        let unresolved = self.unresolved;
        let namespace = self.namespace.clone();
        let job_key = self
            .counter
            .strip_suffix("next_sequence")
            .unwrap_or(&self.namespace)
            .to_owned();
        let tracker = Mutex::new(PoisonRunTracker::new());
        let task: MaintenanceTask =
            Arc::new(move |shared_env: &SharedEnv, runs_per_batch: usize| {
                let mut poison = tracker.lock().unwrap_or_else(|p| p.into_inner());
                if let Err(err) = maintain_with_tables(
                    shared_env,
                    rows,
                    runs,
                    unresolved,
                    &namespace,
                    None,
                    runs_per_batch,
                    &keep,
                    None,
                    Some(&mut poison),
                ) {
                    tracing::error!(
                        target: "core::saga",
                        event = "lmdb_background_maintenance_failed",
                        namespace = %namespace,
                        reason = %err,
                    );
                }
            });
        let token = self._owner.register_maintenance(job_key, config, task)?;
        self._maintenance_token = Some(token);
        Ok(())
    }
    pub fn saga_type_prefix(&self, saga_type: &str, saga_id: u64) -> String {
        format!("{}{saga_id:020}:{}:", self.namespace, hex(saga_type))
    }
    pub fn env_identity_token(&self) -> String {
        self._owner.identity_token()
    }
    /// A point lookup keeps independent handles coherent; no history scan.
    pub fn max_run_start_millis(&self) -> Result<u64, String> {
        self.with_read_txn(|txn| {
            self.meta
                .get(txn, "max_run_start_millis")
                .map_err(LmdbTxError::Heed)?
                .ok_or_else(|| LmdbTxError::Other("run token high water is missing".into()))?
                .parse::<u64>()
                .map_err(|e| LmdbTxError::Other(e.to_string()))
        })
    }

    pub fn next_tx(&self, txn: &mut heed::RwTxn<'_>, count: usize) -> Result<u64, LmdbTxError> {
        let raw = self
            .meta
            .get(txn, &self.counter)
            .map_err(LmdbTxError::Heed)?
            .ok_or_else(|| LmdbTxError::Other("next_sequence is missing".into()))?;
        let start = raw
            .parse::<u64>()
            .map_err(|e| LmdbTxError::Other(e.to_string()))?;
        let next = start
            .checked_add(count as u64)
            .ok_or_else(|| LmdbTxError::Other("sequence space exhausted".into()))?;
        let last = self
            .meta
            .get(txn, &self.counter_guard)
            .map_err(LmdbTxError::Heed)?
            .ok_or_else(|| LmdbTxError::Other("sequence guard is missing".into()))?
            .parse::<u64>()
            .map_err(|e| LmdbTxError::Other(e.to_string()))?;
        if start <= last {
            return Err(LmdbTxError::Other("sequence already allocated".into()));
        }
        if count > 0 {
            self.meta
                .put(txn, &self.counter_guard, &(next - 1).to_string())
                .map_err(LmdbTxError::Heed)?;
        }
        self.meta
            .put(txn, &self.counter, &next.to_string())
            .map_err(LmdbTxError::Heed)?;
        Ok(start)
    }
    pub fn existing_summary_tx(
        &self,
        txn: &heed::RoTxn<'_>,
        key: &str,
    ) -> Result<Option<RunSummary>, LmdbTxError> {
        self.runs
            .get(txn, key)
            .map_err(LmdbTxError::Heed)?
            .map(|bytes| decode_summary(bytes).map_err(LmdbTxError::Other))
            .transpose()
    }
    pub fn update_max_run_start_millis_tx(
        &self,
        txn: &mut heed::RwTxn<'_>,
        token: u64,
    ) -> Result<(), LmdbTxError> {
        let previous = self
            .meta
            .get(txn, "max_run_start_millis")
            .map_err(LmdbTxError::Heed)?
            .ok_or_else(|| LmdbTxError::Other("run token high water is missing".into()))?
            .parse::<u64>()
            .map_err(|e| LmdbTxError::Other(e.to_string()))?;
        if token > previous {
            self.meta
                .put(txn, "max_run_start_millis", &token.to_string())
                .map_err(LmdbTxError::Heed)?;
        }
        Ok(())
    }
    pub fn remove_summary(&self, txn: &mut heed::RwTxn<'_>, run: &str) -> Result<(), LmdbTxError> {
        if let Some(prev) = self.existing_summary_tx(txn, run)? {
            remove_indexes_tx(txn, self.runs, &self.namespace, run, &prev)?;
        }
        self.runs.delete(txn, run).map_err(LmdbTxError::Heed)?;
        self.unresolved
            .delete(txn, run)
            .map_err(LmdbTxError::Heed)?;
        Ok(())
    }
    pub fn put_summary_with_previous_tx(
        &self,
        txn: &mut heed::RwTxn<'_>,
        key: &str,
        previous: Option<&RunSummary>,
        summary: &RunSummary,
        update_high_water: bool,
    ) -> Result<(), LmdbTxError> {
        if update_high_water {
            let token = run_start_millis(key).map_err(LmdbTxError::Other)?;
            self.update_max_run_start_millis_tx(txn, token)?;
        }
        let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(summary)
            .map_err(|e| LmdbTxError::Other(e.to_string()))?;
        self.runs
            .put(txn, key, &encoded)
            .map_err(LmdbTxError::Heed)?;
        put_summary_indexes_tx(
            txn,
            self.runs,
            self.unresolved,
            &self.namespace,
            key,
            previous,
            summary,
        )
    }
    #[cfg(test)]
    pub fn put_summary(
        &self,
        txn: &mut heed::RwTxn<'_>,
        key: &str,
        summary: &RunSummary,
    ) -> Result<(), String> {
        let previous = self
            .existing_summary_tx(txn, key)
            .map_err(tx_err_to_string)?;
        self.put_summary_with_previous_tx(txn, key, previous.as_ref(), summary, true)
            .map_err(tx_err_to_string)
    }
    pub fn put_row_bytes_tx(
        &self,
        txn: &mut heed::RwTxn<'_>,
        run: &str,
        sequence: u64,
        bytes: &[u8],
    ) -> Result<(), LmdbTxError> {
        let key = format!("{run}{sequence:020}");
        // The transactional allocation guard prevents cross-run sequence reuse;
        // this check also refuses overwrites of a corrupt existing row.
        if self
            .rows
            .get(txn, &key)
            .map_err(LmdbTxError::Heed)?
            .is_some()
        {
            return Err(LmdbTxError::Other("row already exists".into()));
        }
        self.rows.put(txn, &key, bytes).map_err(LmdbTxError::Heed)
    }
    #[cfg(test)]
    pub fn put_row_bytes(
        &self,
        txn: &mut heed::RwTxn<'_>,
        run: &str,
        sequence: u64,
        bytes: &[u8],
    ) -> Result<(), String> {
        self.put_row_bytes_tx(txn, run, sequence, bytes)
            .map_err(tx_err_to_string)
    }
    /// Shared transactional batch-append helper used by both participant and
    /// resolver stores. Borrows `rows` so `SharedEnv::with_write_txn` can retry
    /// the entire batch cleanly on `MDB_MAP_FULL` or `MDB_MAP_RESIZED`.
    pub fn append_staged_rows<T>(
        &self,
        txn: &mut heed::RwTxn<'_>,
        rows: &[StagedRow<T>],
        mut encode: impl FnMut(u64, &T) -> Result<rkyv::util::AlignedVec, String>,
        after_rows: impl FnOnce(&mut heed::RwTxn<'_>) -> Result<(), LmdbTxError>,
    ) -> Result<Vec<u64>, LmdbTxError> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let first = self.next_tx(txn, rows.len())?;
        let mut sequences = Vec::with_capacity(rows.len());
        let mut pending: Vec<(&str, Option<RunSummary>, RunSummary)> = Vec::new();
        let mut max_token = 0u64;
        for (offset, row) in rows.iter().enumerate() {
            let sequence = first + offset as u64;
            let idx = if let Some(idx) = pending.iter().position(|(k, _, _)| *k == row.run_key) {
                idx
            } else {
                let prev = match &row.known_previous {
                    Some(s) => Some(s.clone()),
                    None => self.existing_summary_tx(txn, &row.run_key)?,
                };
                let cur = prev.clone().unwrap_or_default();
                pending.push((row.run_key.as_str(), prev, cur));
                pending.len() - 1
            };
            let encoded = encode(sequence, &row.payload).map_err(LmdbTxError::Other)?;
            self.put_row_bytes_tx(txn, pending[idx].0, sequence, &encoded)?;
            pending[idx].2.observe(row.phase, sequence, row.at_millis);
            max_token = max_token.max(row.run_start_millis);
            sequences.push(sequence);
        }
        if !pending.is_empty() {
            self.update_max_run_start_millis_tx(txn, max_token)?;
        }
        after_rows(txn)?;
        for (key, prev, summary) in pending {
            self.put_summary_with_previous_tx(txn, key, prev.as_ref(), &summary, false)?;
        }
        Ok(sequences)
    }
    pub fn maintain(
        &self,
        cutoff: Option<u64>,
        limit: usize,
        keep: impl Fn(
            &str,
            &[u8],
            &RunSummary,
            &mut rkyv::util::AlignedVec<16>,
        ) -> Result<RowDisposition, String>,
        dedupe: Option<Database<Str, Bytes>>,
    ) -> Result<usize, String> {
        maintain_with_tables(
            &self.shared,
            self.rows,
            self.runs,
            self.unresolved,
            &self.namespace,
            cutoff,
            limit,
            keep,
            dedupe,
            None,
        )
    }
}

#[cfg(test)]
fn tx_err_to_string(err: LmdbTxError) -> String {
    match err {
        LmdbTxError::Heed(e) => e.to_string(),
        LmdbTxError::Other(s) => s,
    }
}

fn age_key(namespace: &str, run: &str, at: u64) -> Result<String, String> {
    let identity = run.strip_prefix(namespace).ok_or("foreign run namespace")?;
    Ok(format!("~age:{namespace}{at:020}:{identity}"))
}

fn age_key_fence_at(prefix: &str, key: &str) -> Result<u64, String> {
    let rest = key.strip_prefix(prefix).ok_or("foreign age index")?;
    let (at_raw, _) = rest.split_once(':').ok_or("invalid age index")?;
    parse_u64_fixed_20(at_raw, "age fence timestamp")
}

fn remove_indexes_tx(
    txn: &mut heed::RwTxn<'_>,
    runs: Database<Str, Bytes>,
    namespace: &str,
    run: &str,
    summary: &RunSummary,
) -> Result<(), LmdbTxError> {
    if summary.ordinary() {
        runs.delete(
            txn,
            &age_key(namespace, run, summary.fence_at).map_err(LmdbTxError::Other)?,
        )
        .map_err(LmdbTxError::Heed)?;
        runs.delete(txn, &format!("~detail:{run}"))
            .map_err(LmdbTxError::Heed)?;
    }
    Ok(())
}

fn put_summary_indexes_tx(
    txn: &mut heed::RwTxn<'_>,
    runs: Database<Str, Bytes>,
    unresolved: Database<Str, Bytes>,
    namespace: &str,
    key: &str,
    previous: Option<&RunSummary>,
    summary: &RunSummary,
) -> Result<(), LmdbTxError> {
    let prev_ordinary = previous.is_some_and(RunSummary::ordinary);
    let next_ordinary = summary.ordinary();
    if next_ordinary {
        if !prev_ordinary {
            unresolved.delete(txn, key).map_err(LmdbTxError::Heed)?;
        }
        let age_changed = match previous {
            Some(prev) if prev.ordinary() => prev.fence_at != summary.fence_at,
            _ => true,
        };
        if age_changed {
            if let Some(prev) = previous
                && prev.ordinary()
            {
                runs.delete(
                    txn,
                    &age_key(namespace, key, prev.fence_at).map_err(LmdbTxError::Other)?,
                )
                .map_err(LmdbTxError::Heed)?;
            }
            runs.put(
                txn,
                &age_key(namespace, key, summary.fence_at).map_err(LmdbTxError::Other)?,
                key.as_bytes(),
            )
            .map_err(LmdbTxError::Heed)?;
        }
        let prev_has_detail = prev_ordinary && previous.is_some_and(|p| !p.compacted);
        let next_has_detail = !summary.compacted;
        if prev_has_detail && !next_has_detail {
            runs.delete(txn, &format!("~detail:{key}"))
                .map_err(LmdbTxError::Heed)?;
        } else if !prev_has_detail && next_has_detail {
            runs.put(txn, &format!("~detail:{key}"), key.as_bytes())
                .map_err(LmdbTxError::Heed)?;
        }
    } else {
        if let Some(prev) = previous
            && prev.ordinary()
        {
            remove_indexes_tx(txn, runs, namespace, key, prev)?;
        }
        if previous.is_none() || prev_ordinary {
            unresolved.put(txn, key, &[]).map_err(LmdbTxError::Heed)?;
        }
    }
    Ok(())
}

#[cfg(test)]
fn put_summary_indexes(
    txn: &mut heed::RwTxn<'_>,
    runs: Database<Str, Bytes>,
    unresolved: Database<Str, Bytes>,
    namespace: &str,
    key: &str,
    previous: Option<&RunSummary>,
    summary: &RunSummary,
) -> Result<(), String> {
    put_summary_indexes_tx(txn, runs, unresolved, namespace, key, previous, summary)
        .map_err(tx_err_to_string)
}

enum RunFailure {
    Poison(String),
    Fatal(String),
}

fn parse_maintenance_index_target<'a>(
    prefix: &str,
    namespace: &str,
    cutoff: Option<u64>,
    idx_key: &str,
    bytes: &'a [u8],
) -> Result<Option<&'a str>, String> {
    if let Some(c) = cutoff
        && age_key_fence_at(prefix, idx_key)? >= c
    {
        return Ok(None);
    }
    let run = std::str::from_utf8(bytes)
        .map_err(|e| format!("invalid UTF-8 maintenance index value: {e}"))?;
    if !run.starts_with(namespace) {
        return Err("foreign maintenance index".into());
    }
    Ok(Some(run))
}

fn record_corrupt_index(
    tracker: &mut PoisonRunTracker,
    use_cursor: bool,
    namespace: &str,
    idx_key: &str,
    err: &str,
) {
    if use_cursor {
        tracker.last_scanned_detail_key = Some(idx_key.to_owned());
    }
    let first_seen = tracker.record_failure(idx_key.to_owned());
    if first_seen {
        tracing::warn!(
            target: "core::saga",
            event = "lmdb_background_maintenance_skipped_corrupt_index",
            namespace = %namespace,
            index_key = %idx_key,
            reason = %err,
        );
    } else {
        tracing::debug!(
            target: "core::saga",
            event = "lmdb_background_maintenance_corrupt_index_retry_skipped",
            namespace = %namespace,
            index_key = %idx_key,
            reason = %err,
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn collect_maintenance_candidates(
    txn: &heed::RoTxn<'_>,
    runs: Database<Str, Bytes>,
    prefix: &str,
    namespace: &str,
    cutoff: Option<u64>,
    max_candidates: usize,
    use_cursor: bool,
    mut background: Option<&mut PoisonRunTracker>,
) -> Result<Vec<(Option<String>, String)>, LmdbTxError> {
    let mut candidates = Vec::new();
    let start_cursor = if cutoff.is_none() {
        background
            .as_deref()
            .and_then(|t| t.last_scanned_detail_key.as_deref())
            .filter(|c| c.starts_with(prefix))
            .map(str::to_owned)
    } else {
        None
    };
    let mut process_row = |idx_key: &str, bytes: &[u8]| -> Result<bool, LmdbTxError> {
        if background
            .as_deref()
            .is_some_and(|tracker| tracker.contains(idx_key))
        {
            return Ok(true);
        }
        let run = match parse_maintenance_index_target(prefix, namespace, cutoff, idx_key, bytes) {
            Ok(Some(run)) => run,
            Ok(None) => return Ok(false),
            Err(err) => {
                if let Some(tracker) = background.as_deref_mut() {
                    record_corrupt_index(tracker, use_cursor, namespace, idx_key, &err);
                    return Ok(true);
                }
                return Err(LmdbTxError::Other(err));
            }
        };
        if background
            .as_deref()
            .is_some_and(|tracker| tracker.contains(run))
        {
            return Ok(true);
        }
        candidates.push((use_cursor.then(|| idx_key.to_owned()), run.to_owned()));
        Ok(candidates.len() < max_candidates)
    };
    let mut stop_scan = false;
    if let Some(ref cursor) = start_cursor {
        for row in runs
            .range(txn, &(Bound::Excluded(cursor.as_str()), Bound::Unbounded))
            .map_err(LmdbTxError::Heed)?
        {
            let (idx_key, bytes) = row.map_err(LmdbTxError::Heed)?;
            if !idx_key.starts_with(prefix) {
                break;
            }
            if !process_row(idx_key, bytes)? {
                stop_scan = true;
                break;
            }
        }
        if !stop_scan {
            for row in runs.prefix_iter(txn, prefix).map_err(LmdbTxError::Heed)? {
                let (idx_key, bytes) = row.map_err(LmdbTxError::Heed)?;
                if idx_key > cursor.as_str() {
                    break;
                }
                if !process_row(idx_key, bytes)? {
                    break;
                }
            }
        }
    } else {
        for row in runs.prefix_iter(txn, prefix).map_err(LmdbTxError::Heed)? {
            let (idx_key, bytes) = row.map_err(LmdbTxError::Heed)?;
            if !process_row(idx_key, bytes)? {
                break;
            }
        }
    }
    Ok(candidates)
}

#[allow(clippy::too_many_arguments)]
fn maintain_with_tables(
    shared_env: &SharedEnv,
    rows: Database<Str, Bytes>,
    runs: Database<Str, Bytes>,
    unresolved: Database<Str, Bytes>,
    namespace: &str,
    cutoff: Option<u64>,
    limit: usize,
    keep: impl Fn(
        &str,
        &[u8],
        &RunSummary,
        &mut rkyv::util::AlignedVec<16>,
    ) -> Result<RowDisposition, String>,
    dedupe: Option<Database<Str, Bytes>>,
    mut background: Option<&mut PoisonRunTracker>,
) -> Result<usize, String> {
    if limit == 0 {
        return Ok(0);
    }
    let max_candidates = limit.min(256);
    let is_prune = cutoff.is_some();
    let prefix = format!("~{}:{namespace}", if is_prune { "age" } else { "detail" });
    let use_cursor = !is_prune && background.is_some();

    // Fast idle probe: open a cheap read_txn first so idle maintenance sweeps
    // never acquire LMDB's exclusive write_txn.
    let probe_has_work = shared_env.with_read_txn(|rtxn| {
        let candidates = collect_maintenance_candidates(
            rtxn,
            runs,
            &prefix,
            namespace,
            cutoff,
            1,
            use_cursor,
            background.as_deref_mut(),
        )?;
        Ok(!candidates.is_empty())
    })?;

    let mut retry_candidate: Option<String> = None;
    if !probe_has_work {
        if use_cursor && let Some(tracker) = background.as_deref_mut() {
            tracker.last_scanned_detail_key = None;
        }
        if let Some(tracker) = background.as_deref_mut()
            && let Some(retry) = tracker.next_retry_if_due()
        {
            retry_candidate = Some(retry);
        } else {
            return Ok(0);
        }
    } else if let Some(tracker) = background.as_deref_mut() {
        tracker.reset_idle_ticks();
    }

    shared_env.with_write_txn(|txn| {
        let (candidates, retrying_poison) = if let Some(ref retry) = retry_candidate {
            (vec![(None, retry.clone())], true)
        } else {
            let candidates = collect_maintenance_candidates(
                txn,
                runs,
                &prefix,
                namespace,
                cutoff,
                max_candidates,
                use_cursor,
                background.as_deref_mut(),
            )?;
            (candidates, false)
        };
        let mut changed = 0;
        let mut budget = 256;
        let mut scratch = rkyv::util::AlignedVec::<16>::new();
        for (idx_key, run) in candidates {
            if budget == 0 {
                break;
            }
            if retrying_poison {
                if run.starts_with("~detail:") || run.starts_with("~age:") {
                    match runs.get(txn, &run).map_err(LmdbTxError::Heed)? {
                        None => {
                            if let Some(tracker) = background.as_deref_mut() {
                                tracker.remove(&run);
                            }
                        }
                        Some(bytes) => {
                            if parse_maintenance_index_target(
                                &prefix, namespace, cutoff, &run, bytes,
                            )
                            .is_ok_and(|res| res.is_some())
                                && let Some(tracker) = background.as_deref_mut()
                            {
                                tracker.remove(&run);
                            }
                        }
                    }
                    continue;
                }
                let detail_missing = !is_prune
                    && runs
                        .get(txn, &format!("~detail:{run}"))
                        .map_err(LmdbTxError::Heed)?
                        .is_none();
                if detail_missing {
                    if let Some(tracker) = background.as_deref_mut() {
                        tracker.remove(&run);
                    }
                    continue;
                }
                match runs.get(txn, &run).map_err(LmdbTxError::Heed)? {
                    None => {
                        if let Some(tracker) = background.as_deref_mut() {
                            tracker.remove(&run);
                        }
                        continue;
                    }
                    Some(bytes) => {
                        if let Ok(original) = decode_summary(bytes)
                            && (!original.ordinary() || (!is_prune && original.compacted))
                        {
                            if let Some(tracker) = background.as_deref_mut() {
                                tracker.remove(&run);
                            }
                            continue;
                        }
                    }
                }
            }
            let plan_result: Result<(RunSummary, RunSummary, String, _), RunFailure> = (|| {
                let original = runs
                    .get(txn, &run)
                    .map_err(|e| RunFailure::Fatal(e.to_string()))?
                    .map(|bytes| decode_summary(bytes).map_err(RunFailure::Poison))
                    .transpose()?
                    .unwrap_or_default();
                if !original.ordinary()
                    || unresolved
                        .get(txn, &run)
                        .map_err(|e| RunFailure::Fatal(e.to_string()))?
                        .is_some()
                {
                    return Err(RunFailure::Poison(
                        "maintenance index references protected run".into(),
                    ));
                }
                if cutoff.is_some_and(|c| original.fence_at >= c) {
                    return Err(RunFailure::Poison(
                        "maintenance age index fence_at disagrees with run summary".into(),
                    ));
                }
                let summary = original.clone();
                let fence_key = format!(
                    "{run}{:020}",
                    summary
                        .fence
                        .ok_or_else(|| RunFailure::Poison("ordinary run missing fence".into()))?
                );
                let fence_bytes = rows
                    .get(txn, &fence_key)
                    .map_err(|e| RunFailure::Fatal(e.to_string()))?
                    .ok_or_else(|| {
                        RunFailure::Poison("ordinary run terminal fence is missing".into())
                    })?;
                if !is_prune {
                    let fence_disp = keep(&fence_key, fence_bytes, &summary, &mut scratch)
                        .map_err(RunFailure::Poison)?;
                    if fence_disp != RowDisposition::Delete {
                        return Err(RunFailure::Poison(
                            "ordinary run terminal fence row has unexpected disposition".into(),
                        ));
                    }
                }
                let row_iter = rows
                    .prefix_iter(txn, &run)
                    .map_err(|e| RunFailure::Fatal(e.to_string()))?
                    .map(|item| {
                        let (key, bytes) = item.map_err(|e| RunFailure::Fatal(e.to_string()))?;
                        Ok((key, bytes))
                    });
                let plan = plan_run_maintenance(
                    budget,
                    is_prune,
                    row_iter,
                    |&key, &bytes| {
                        if key == fence_key {
                            return Ok(None);
                        }
                        keep(key, bytes, &summary, &mut scratch)
                            .map(Some)
                            .map_err(RunFailure::Poison)
                    },
                    |marker_budget| {
                        let mut markers = Vec::new();
                        let mut markers_remain = false;
                        if let Some(db) = dedupe {
                            for row in db
                                .prefix_iter(txn, &run)
                                .map_err(|e| RunFailure::Fatal(e.to_string()))?
                            {
                                let (key, _) = row.map_err(|e| RunFailure::Fatal(e.to_string()))?;
                                if markers.len() == marker_budget {
                                    markers_remain = true;
                                    break;
                                }
                                markers.push(key.to_owned());
                            }
                        }
                        Ok((markers, markers_remain))
                    },
                )?;
                let owned_deletes: Vec<String> =
                    plan.deletes.into_iter().map(str::to_owned).collect();
                let owned_plan = crate::journal::RunMaintenancePlan {
                    deletes: owned_deletes,
                    markers: plan.markers,
                    remaining: plan.remaining,
                    remove_fence: plan.remove_fence,
                    budget_used: plan.budget_used,
                };
                Ok((original, summary, fence_key, owned_plan))
            })(
            );

            let (original, mut summary, fence_key, plan) = match plan_result {
                Ok(planned) => planned,
                Err(RunFailure::Fatal(err)) => return Err(LmdbTxError::Other(err)),
                Err(RunFailure::Poison(err)) => {
                    if let Some(tracker) = background.as_deref_mut() {
                        if let Some(cursor_key) = idx_key {
                            tracker.last_scanned_detail_key = Some(cursor_key);
                        }
                        let first_seen = tracker.record_failure(run.clone());
                        if first_seen {
                            tracing::warn!(
                                target: "core::saga",
                                event = "lmdb_background_maintenance_skipped_poison_run",
                                namespace = %namespace,
                                run = %run,
                                reason = %err,
                            );
                        } else {
                            tracing::debug!(
                                target: "core::saga",
                                event = "lmdb_background_maintenance_retry_failed",
                                namespace = %namespace,
                                run = %run,
                                reason = %err,
                            );
                        }
                        continue;
                    }
                    return Err(LmdbTxError::Other(err));
                }
            };

            if let Some(tracker) = background.as_deref_mut() {
                if !plan.remaining
                    && let Some(cursor_key) = idx_key
                {
                    tracker.last_scanned_detail_key = Some(cursor_key);
                }
                if retrying_poison && !plan.remaining {
                    tracker.remove(&run);
                }
            }

            for key in &plan.deletes {
                rows.delete(txn, key).map_err(LmdbTxError::Heed)?;
            }
            for key in &plan.markers {
                if let Some(db) = dedupe {
                    db.delete(txn, key).map_err(LmdbTxError::Heed)?;
                }
            }
            budget -= plan.budget_used;
            if plan.remove_fence {
                rows.delete(txn, &fence_key).map_err(LmdbTxError::Heed)?;
                remove_indexes_tx(txn, runs, namespace, &run, &original)?;
                runs.delete(txn, &run).map_err(LmdbTxError::Heed)?;
                unresolved.delete(txn, &run).map_err(LmdbTxError::Heed)?;
                changed += 1;
                continue;
            }
            let summary_changed = !plan.remaining && !summary.compacted;
            if summary_changed {
                summary.compacted = true;
                let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(&summary)
                    .map_err(|e| LmdbTxError::Other(e.to_string()))?;
                runs.put(txn, &run, &encoded).map_err(LmdbTxError::Heed)?;
                put_summary_indexes_tx(
                    txn,
                    runs,
                    unresolved,
                    namespace,
                    &run,
                    Some(&original),
                    &summary,
                )?;
            }
            if !plan.deletes.is_empty() || summary_changed || !plan.markers.is_empty() {
                changed += 1;
            }
        }
        Ok(changed)
    })
}

#[cfg(test)]
mod tests;
