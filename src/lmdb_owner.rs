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
    pub fn from_env() -> Result<Self, String> {
        let (map_size, pinned) = map_size_bytes_with_source().map_err(|e| e.to_string())?;
        let map_size = validate_map_size(map_size)?;
        let max_readers = max_readers_override().map_err(|e| e.to_string())?;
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
        let _ = self.alive.take();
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

/// Probes an existing `data.mdb` read-only via `shared_lmdb::LmdbMultiDbStore`
/// (with a raw read-only fallback when `"meta"` does not yet exist so legacy/unversioned
/// databases still fail closed with `INCOMPATIBLE_SCHEMA_MSG` instead of being mutated).
fn probe_existing_schema_read_only(key: &Path, max_readers: u32) -> Result<bool, String> {
    let ro_config = MultiDbStoreConfig::new(["meta"]).with_on_disk_map_size();
    let ro_config = MultiDbStoreConfig {
        max_dbs: SAGA_LMDB_MAX_DBS,
        max_readers,
        ..ro_config
    };
    match LmdbMultiDbStore::open_existing_read_only(key, ro_config, "saga-lmdb-probe") {
        Ok(ro_store) => {
            let result = {
                let rtxn = ro_store.env().read_txn().map_err(|e| e.to_string())?;
                let exists = check_existing_schema(ro_store.env(), &rtxn)?;
                rtxn.commit().map_err(|e| e.to_string())?;
                Ok(exists)
            };
            close_store_safely(ro_store);
            result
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
            let result = {
                let rtxn = probe_env.read_txn().map_err(|e| e.to_string())?;
                let exists = check_existing_schema(&probe_env, &rtxn)?;
                rtxn.commit().map_err(|e| e.to_string())?;
                Ok(exists)
            };
            close_env_safely(probe_env);
            result
        }
        Err(err) => Err(err.to_string()),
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
        Self::acquire_inner(
            path,
            Some(map_size_bytes),
            None,
            None,
            None,
            true,
            false,
        )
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
                    if let Some(req) = explicit_durability
                        && req != active.durability
                    {
                        return Err(format!(
                            "shared LMDB path already open with durability={:?} (requested {req:?})",
                            active.durability
                        ));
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
            let has_v4 = if data_mdb.try_exists().map_err(|e| e.to_string())? {
                probe_existing_schema_read_only(&key, effective_max_readers)?
            } else {
                false
            };
            let mut config = MultiDbStoreConfig::new(SCHEMA_TABLES).with_durability(durability);
            config.map_size_bytes = initial_map_size;
            config.max_dbs = SAGA_LMDB_MAX_DBS;
            config.max_readers = effective_max_readers;
            let store =
                LmdbMultiDbStore::open(&key, config, "saga-lmdb").map_err(|e| e.to_string())?;
            let tables = if has_v4 {
                let rtxn = store.env().read_txn().map_err(|e| e.to_string())?;
                let tables = open_existing_schema_tables(store.env(), &rtxn);
                let _ = rtxn.commit();
                tables
            } else {
                seed_new_schema_tables(store.env())
            };
            match tables {
                Ok(tables) => (Some(store), None, Some(tables)),
                Err(err) => {
                    close_store_safely(store);
                    return Err(err);
                }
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
            map_size: AtomicUsize::new(initial_map_size),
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
fn map_size_bytes_with_source() -> std::io::Result<(usize, bool)> {
    match std::env::var("SAGA_LMDB_MAP_SIZE_BYTES") {
        Ok(raw) => parse_map_size(Some(&raw)).map(|sz| (sz, true)),
        Err(std::env::VarError::NotPresent) => parse_map_size(None).map(|sz| (sz, false)),
        Err(error) => Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, error)),
    }
}

fn parse_max_readers(raw: Option<&str>) -> std::io::Result<Option<u32>> {
    match raw {
        None => Ok(None),
        Some(raw) => {
            let readers = raw.parse::<u32>().map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "SAGA_LMDB_MAX_READERS must be a positive u32",
                )
            })?;
            validate_max_readers(readers)
                .map(Some)
                .map_err(|msg| std::io::Error::new(std::io::ErrorKind::InvalidInput, msg))
        }
    }
}

fn max_readers_override() -> std::io::Result<Option<u32>> {
    match std::env::var("SAGA_LMDB_MAX_READERS") {
        Ok(raw) => parse_max_readers(Some(&raw)),
        Err(std::env::VarError::NotPresent) => parse_max_readers(None),
        Err(error) => Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, error)),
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

/// Initializes `schema_version = "4"` on a fresh environment whose 8 tables were
/// just created by `LmdbMultiDbStore::open` after `probe_existing_schema_read_only`
/// confirmed no incompatible/legacy schema existed.
fn seed_new_schema_tables(env: &Env) -> Result<SchemaTables, String> {
    let mut txn = env.write_txn().map_err(|e| e.to_string())?;
    let meta = env
        .open_database::<Str, Str>(&txn, Some("meta"))
        .map_err(|e| e.to_string())?
        .ok_or("missing database: meta")?;
    match meta.get(&txn, "schema_version").map_err(|e| e.to_string())? {
        None => meta
            .put(&mut txn, "schema_version", SCHEMA_VERSION)
            .map_err(|e| e.to_string())?,
        Some(SCHEMA_VERSION) => {}
        Some(_) => return Err(INCOMPATIBLE_SCHEMA_MSG.into()),
    }
    let open_bytes = |name: &str| {
        env.open_database::<Str, Bytes>(&txn, Some(name))
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("missing database: {name}"))
    };
    let tables = SchemaTables {
        meta,
        participant_dedupe: open_bytes("participant_dedupe")?,
        participant_events: open_bytes("participant_events")?,
        participant_runs: open_bytes("participant_runs")?,
        participant_unresolved: open_bytes("participant_unresolved")?,
        resolver_events: open_bytes("resolver_events")?,
        resolver_runs: open_bytes("resolver_runs")?,
        resolver_unresolved: open_bytes("resolver_unresolved")?,
    };
    txn.commit().map_err(|e| e.to_string())?;
    Ok(tables)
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
                    let high_water = raw.parse::<u64>().map_err(|e| LmdbTxError::Other(e.to_string()))?;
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
        let task: MaintenanceTask = Arc::new(move |shared_env: &SharedEnv, runs_per_batch: usize| {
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
        let previous = self.existing_summary_tx(txn, key).map_err(tx_err_to_string)?;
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
        if self.rows.get(txn, &key).map_err(LmdbTxError::Heed)?.is_some() {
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
            unresolved
                .put(txn, key, &[])
                .map_err(LmdbTxError::Heed)?;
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
        if use_cursor
            && let Some(tracker) = background.as_deref_mut()
        {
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
                            if parse_maintenance_index_target(&prefix, namespace, cutoff, &run, bytes)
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
                        if is_prune {
                            Ok(Some(RowDisposition::Delete))
                        } else {
                            keep(key, bytes, &summary, &mut scratch)
                                .map(Some)
                                .map_err(RunFailure::Poison)
                        }
                    },
                    |marker_budget| {
                        let mut markers = Vec::new();
                        let mut markers_remain = false;
                        if let Some(db) = dedupe {
                            for row in db
                                .prefix_iter(txn, &run)
                                .map_err(|e| RunFailure::Fatal(e.to_string()))?
                            {
                                let (key, _) =
                                    row.map_err(|e| RunFailure::Fatal(e.to_string()))?;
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
            })();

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
mod wave1c_tests {
    use super::*;

    #[test]
    fn v4_schema_has_eight_tables_and_indexed_terminal_maintenance() {
        use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};
        use crate::{DeterministicContextBuilder, ParticipantEvent, ParticipantTerminalKind};
        let dir = tempfile::tempdir().unwrap();
        let store = LmdbParticipantStore::open(dir.path(), "a").unwrap();
        let c = DeterministicContextBuilder::default()
            .with_saga_id(1)
            .build();
        store.admit_and_record_intent(&c, "x", "start").unwrap();
        store
            .append_for_run(
                &c,
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: c.saga_type.clone(),
                    saga_started_at_millis: c.saga_started_at_millis,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 10,
                },
            )
            .unwrap();
        let owner = LmdbEnvOwner::acquire(dir.path()).unwrap();
        let index_count = |prefix: &str| {
            let txn = owner.env().read_txn().unwrap();
            let runs = owner
                .env()
                .open_database::<Str, Bytes>(&txn, Some("participant_runs"))
                .unwrap()
                .unwrap();
            runs.prefix_iter(&txn, prefix).unwrap().count()
        };
        let txn = owner.env().read_txn().unwrap();
        let root = owner
            .env()
            .open_database::<Str, Bytes>(&txn, None)
            .unwrap()
            .unwrap();
        let names: Vec<_> = root
            .iter(&txn)
            .unwrap()
            .map(|r| r.unwrap().0.to_owned())
            .collect();
        assert_eq!(
            names,
            [
                "meta",
                "participant_dedupe",
                "participant_events",
                "participant_runs",
                "participant_unresolved",
                "resolver_events",
                "resolver_runs",
                "resolver_unresolved"
            ]
        );
        drop(txn);
        assert_eq!(index_count("~age:61:"), 1);
        assert_eq!(index_count("~detail:61:"), 1);
        assert_eq!(store.compact_terminal_detail(1).unwrap(), 1);
        assert_eq!(index_count("~detail:61:"), 0);
        assert_eq!(index_count("~age:61:"), 1);
        assert_eq!(store.prune_resolved_before(11, 1).unwrap(), 1);
        assert_eq!(index_count("~age:61:"), 0);
    }

    #[test]
    fn acquire_configures_sixteen_named_databases() {
        let dir = tempfile::tempdir().unwrap();
        let owner = LmdbEnvOwner::acquire(dir.path()).unwrap();
        let mut txn = owner.env().write_txn().unwrap();
        for i in 0..16 {
            owner
                .env()
                .create_database::<Str, Bytes>(&mut txn, Some(&format!("test-{i}")))
                .unwrap();
        }
        assert!(
            owner
                .env()
                .create_database::<Str, Bytes>(&mut txn, Some("seventeenth"))
                .is_err()
        );
    }

    #[test]
    fn old_and_unversioned_schemas_fail_closed_without_migration() {
        use crate::LmdbTerminalResolverJournal;
        use crate::journal::lmdb::LmdbParticipantStore;
        for version in [None, Some("1"), Some("2"), Some("3")] {
            let dir = tempfile::tempdir().unwrap();
            let owner = LmdbEnvOwner::acquire(dir.path()).unwrap();
            let mut txn = owner.env().write_txn().unwrap();
            let meta = owner
                .env()
                .create_database::<Str, Str>(&mut txn, Some("meta"))
                .unwrap();
            if let Some(version) = version {
                meta.put(&mut txn, "schema_version", version).unwrap();
            }
            meta.put(&mut txn, "evidence", "must survive").unwrap();
            txn.commit().unwrap();
            drop(owner);
            assert!(LmdbParticipantStore::open(dir.path(), "a").is_err());
            assert!(LmdbTerminalResolverJournal::open(dir.path(), "wf").is_err());
            let owner = LmdbEnvOwner::acquire(dir.path()).unwrap();
            let txn = owner.env().read_txn().unwrap();
            let meta = owner
                .env()
                .open_database::<Str, Str>(&txn, Some("meta"))
                .unwrap()
                .unwrap();
            assert_eq!(meta.get(&txn, "evidence").unwrap(), Some("must survive"));
            assert_eq!(meta.get(&txn, "schema_version").unwrap(), version);
        }
    }

    #[test]
    fn map_size_parser_refuses_invalid_overrides() {
        assert_eq!(parse_map_size(None).unwrap(), 1024 * 1024 * 1024);
        assert_eq!(parse_map_size(Some("10485760")).unwrap(), 10485760);
        for invalid in ["0", "-1", "bad", "184467440737095516160"] {
            assert!(parse_map_size(Some(invalid)).is_err());
        }
    }

    #[test]
    fn split_layout_refused_before_creating_replacement_env() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("journal")).unwrap();
        std::fs::write(dir.path().join("journal/data.mdb"), []).unwrap();
        assert!(LmdbEnvOwner::acquire(dir.path()).is_err());
        assert!(!dir.path().join("data.mdb").exists());
    }

    #[test]
    fn high_water_upgrade_scans_all_namespaces_and_handles_remain_coherent() {
        let dir = tempfile::tempdir().unwrap();
        let open = |kind: &str, namespace: &str| {
            IndexedStore::open(
                LmdbEnvOwner::acquire(dir.path()).unwrap(),
                kind,
                namespace.into(),
            )
            .unwrap()
        };
        let participant = open("participant", "61:");
        let resolver = open("resolver", "r:");
        for (db, token) in [(&participant, 900), (&resolver, 800)] {
            let key = run_key(&db.namespace, &(77, "qa_review".into(), token)).unwrap();
            let mut txn = db.env().write_txn().unwrap();
            db.put_summary(&mut txn, &key, &RunSummary::default())
                .unwrap();
            txn.commit().unwrap();
        }
        assert_eq!(resolver.max_run_start_millis().unwrap(), 900);
        let mut txn = participant.env().write_txn().unwrap();
        participant
            .meta
            .delete(&mut txn, "max_run_start_millis")
            .unwrap();
        txn.commit().unwrap();
        drop(participant);
        drop(resolver);
        // Opening an unrelated namespace must seed from both existing stores.
        let unrelated = open("participant", "62:");
        assert_eq!(unrelated.max_run_start_millis().unwrap(), 900);
        let resolver = open("resolver", "r:");
        let key = run_key(&resolver.namespace, &(77, "qa_review".into(), 1000)).unwrap();
        let mut txn = resolver.env().write_txn().unwrap();
        resolver
            .put_summary(&mut txn, &key, &RunSummary::default())
            .unwrap();
        resolver.remove_summary(&mut txn, &key).unwrap();
        txn.commit().unwrap();
        assert_eq!(unrelated.max_run_start_millis().unwrap(), 1000);
    }

    #[test]
    fn acquire_creates_canonical_shared_environment() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("missing");
        let first = LmdbEnvOwner::acquire(&base).unwrap();
        let second = LmdbEnvOwner::acquire(&base.join(".")).unwrap();
        assert_eq!(first.key, base.canonicalize().unwrap());
        assert_eq!(first.env().info().map_size, 1024 * 1024 * 1024);
        drop(first);
        second.env().write_txn().unwrap().commit().unwrap();
        assert!(base.join("data.mdb").exists());
    }

    #[test]
    fn shared_path_map_size_reuse_and_conflict_rejection() {
        let dir = tempfile::tempdir().unwrap();
        assert!(LmdbEnvOwner::acquire_with_map_size(dir.path(), 0).is_err());
        let first = LmdbEnvOwner::acquire_with_map_size(dir.path(), 16 * 1024 * 1024).unwrap();
        // Joining without an explicit map size reuses the active environment.
        let joined_default = LmdbEnvOwner::acquire(dir.path()).unwrap();
        assert_eq!(joined_default.env().info().map_size, 16 * 1024 * 1024);
        // Joining with matching explicit map size succeeds.
        let joined_same =
            LmdbEnvOwner::acquire_with_map_size(dir.path(), 16 * 1024 * 1024).unwrap();
        assert_eq!(joined_same.env().info().map_size, 16 * 1024 * 1024);
        // Joining with a conflicting explicit map size fails closed.
        let err = LmdbEnvOwner::acquire_with_map_size(dir.path(), 32 * 1024 * 1024).unwrap_err();
        assert!(err.to_string().contains("already open with map_size="));
        drop((first, joined_default, joined_same));
    }

    #[test]
    fn run_key_v4_format_capacity_and_strict_hex_parsing() {
        let key = (42, "wf_alpha".into(), 987654);
        let encoded = run_key("ns:", &key).unwrap();
        assert_eq!(
            encoded,
            format!("ns:{:020}:{}:{:020}:", 42, hex("wf_alpha"), 987654)
        );
        assert_eq!(parse_run("ns:", &encoded).unwrap(), key);
        assert_eq!(run_start_millis(&encoded).unwrap(), 987654);
        // Capacity check reserves 64 bytes (for 52-byte hex keys, sequences, and index prefixes).
        // Fixed overhead: "ns:" (3) + id (20) + ":" (1) + ":" (1) + start (20) + ":" (1) = 46.
        let max_type_len = (511 - 64 - 46) / 2;
        let max_type = "a".repeat(max_type_len);
        assert!(run_key("ns:", &(1, max_type.clone().into(), 1)).is_ok());
        let too_long = format!("{max_type}x");
        assert!(run_key("ns:", &(1, too_long.into(), 1)).is_err());
        // Reject uppercase hex, odd hex, missing trailing colon, and trailing garbage.
        let base = format!("ns:{:020}:", 42);
        assert!(parse_run("ns:", &format!("{base}AB:{:020}:", 1)).is_err());
        assert!(parse_run("ns:", &format!("{base}a:{:020}:", 1)).is_err());
        assert!(parse_run("ns:", &format!("{base}aa:{:020}", 1)).is_err());
        assert!(parse_run("ns:", &format!("{base}aa:{:020}:garbage", 1)).is_err());
    }

    #[test]
    fn missing_counter_fails_closed_when_events_or_unresolved_exist() {
        for table in ["participant_events", "participant_unresolved"] {
            let dir = tempfile::tempdir().unwrap();
            let store = IndexedStore::open(
                LmdbEnvOwner::acquire(dir.path()).unwrap(),
                "participant",
                "61:".into(),
            )
            .unwrap();
            let mut txn = store.env().write_txn().unwrap();
            store.meta.delete(&mut txn, &store.counter).unwrap();
            let db = store
                .env()
                .open_database::<Str, Bytes>(&txn, Some(table))
                .unwrap()
                .unwrap();
            db.put(&mut txn, "61:orphan", &[]).unwrap();
            txn.commit().unwrap();
            drop(store);
            let err = IndexedStore::open(
                LmdbEnvOwner::acquire(dir.path()).unwrap(),
                "participant",
                "61:".into(),
            )
            .unwrap_err();
            assert!(err.contains("next_sequence is missing"));
        }
    }

    #[test]
    fn validate_map_size_enforces_page_alignment_and_no_stray_dir() {
        let page = os_page_size();
        assert!(page >= 4096 && page.is_power_of_two());
        assert!(validate_map_size(0).is_err());
        assert!(validate_map_size(page - 1).is_err());
        assert!(validate_map_size(MIN_LMDB_MAP_SIZE_BYTES.max(page) + 1).is_err());
        assert!(validate_map_size(MIN_LMDB_MAP_SIZE_BYTES.max(page) * 2).is_ok());

        let dir = tempfile::tempdir().unwrap();
        let unaligned_dir = dir.path().join("must-not-exist-unaligned");
        assert!(
            LmdbEnvOwner::acquire_schema_with_map_size(
                &unaligned_dir,
                MIN_LMDB_MAP_SIZE_BYTES.max(page) + 1
            )
            .is_err()
        );
        assert!(!unaligned_dir.exists());

        let tiny_dir = dir.path().join("must-not-exist-tiny");
        assert!(LmdbEnvOwner::acquire_schema_with_map_size(&tiny_dir, page - 1).is_err());
        assert!(!tiny_dir.exists());
    }

    #[test]
    fn max_readers_validation_and_conflict_rejection() {
        for bad in ["0", "1", "7", "bad"] {
            assert!(parse_max_readers(Some(bad)).is_err());
        }
        assert_eq!(parse_max_readers(None).unwrap(), None);
        assert_eq!(parse_max_readers(Some("8")).unwrap(), Some(8));
        assert_eq!(parse_max_readers(Some("64")).unwrap(), Some(64));

        let dir = tempfile::tempdir().unwrap();
        let stray = dir.path().join("must-not-exist-readers");
        let bad_opts = LmdbOpenOptions::default()
            .with_map_size_bytes(16 * 1024 * 1024)
            .with_max_readers(1);
        assert!(LmdbEnvOwner::acquire_schema_with_options(&stray, &bad_opts).is_err());
        assert!(!stray.exists());

        let opts = LmdbOpenOptions::default()
            .with_map_size_bytes(16 * 1024 * 1024)
            .with_max_readers(32);
        let first = LmdbEnvOwner::acquire_schema_with_options(dir.path(), &opts).unwrap();
        // Matching max_readers and unspecified max_readers both join cleanly.
        let same = LmdbEnvOwner::acquire_schema_with_options(dir.path(), &opts).unwrap();
        let default_join = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
        // Conflicting explicit max_readers fails closed.
        let conflict = LmdbEnvOwner::acquire_schema_with_options(
            dir.path(),
            &LmdbOpenOptions::default()
                .with_map_size_bytes(16 * 1024 * 1024)
                .with_max_readers(64),
        )
        .unwrap_err();
        assert!(conflict.contains("already open with max_readers="));
        drop((first, same, default_join));

        // Fresh open without explicit max_readers rejects conflicting explicit override.
        let fresh =
            LmdbEnvOwner::acquire_schema_with_map_size(dir.path(), 16 * 1024 * 1024).unwrap();
        let conflict_default =
            LmdbEnvOwner::acquire_schema_with_options(dir.path(), &opts).unwrap_err();
        assert!(conflict_default.contains("already open with max_readers="));
        drop(fresh);
    }

    #[test]
    fn blake3_dedupe_key_stays_within_lmdb_limit_and_matches_known_vector() {
        let digest_hex = |s: &str| {
            let d = *blake3::hash(s.as_bytes()).as_bytes();
            let mut out = String::with_capacity(64);
            for b in d {
                out.push(HEX_LOWER[(b >> 4) as usize] as char);
                out.push(HEX_LOWER[(b & 0x0f) as usize] as char);
            }
            out
        };
        assert_eq!(
            digest_hex(""),
            "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"
        );
        assert_eq!(
            digest_hex("abc"),
            "6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85"
        );

        let max_ns = format!("{}:", hex(&"p".repeat(100)));
        let max_run = run_key(&max_ns, &(u64::MAX, "t".repeat(100).into(), u64::MAX)).unwrap();
        assert_eq!(max_run.len(), 444);
        let short = dedupe_key(&max_run, "short").unwrap();
        assert_eq!(short, format!("{max_run}{}", hex("short")));
        let uuid = "550e8400-e29b-41d4-a716-446655440000";
        let uuid_key = dedupe_key(&max_run, uuid).unwrap();
        assert!(uuid_key.len() <= 511);
        assert!(uuid_key.starts_with(&format!("{max_run}h:")));
        assert_ne!(
            uuid_key,
            dedupe_key(&max_run, "550e8400-e29b-41d4-a716-446655440001").unwrap()
        );
        let max_marker = "k".repeat(MAX_DEDUPE_KEY_BYTES);
        assert!(dedupe_key(&max_run, &max_marker).unwrap().len() <= 511);
        assert!(dedupe_key(&max_run, &"k".repeat(MAX_DEDUPE_KEY_BYTES + 1)).is_err());
    }

    #[test]
    fn zero_alloc_run_key_helpers_match_parse_run() {
        let key: RunKey = (42, "wf_alpha".into(), 987654);
        let encoded = run_key("ns:", &key).unwrap();
        assert_eq!(parse_saga_id("ns:", &encoded).unwrap(), 42);
        assert!(saga_type_matches("ns:", &encoded, "wf_alpha").unwrap());
        assert!(!saga_type_matches("ns:", &encoded, "wf_beta").unwrap());
        assert!(!has_empty_saga_type("ns:", &encoded).unwrap());
        assert!(run_key_matches("ns:", &encoded, &key).unwrap());
        assert!(!run_key_matches("ns:", &encoded, &(42, "wf_beta".into(), 987654)).unwrap());

        let empty_key = run_key("ns:", &(7, "".into(), 1)).unwrap();
        assert!(has_empty_saga_type("ns:", &empty_key).unwrap());

        let row_key = format!("{encoded}{:020}", 123);
        let (prefix, seq) = parse_row_key(&row_key).unwrap();
        assert_eq!(prefix, encoded);
        assert_eq!(seq, 123);
        let age = age_key("ns:", &encoded, 555).unwrap();
        assert_eq!(age_key_fence_at("~age:ns:", &age).unwrap(), 555);
    }

    #[test]
    fn lmdb_open_options_validation_and_background_maintenance_compacts_and_stops() {
        use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};
        use crate::{DeterministicContextBuilder, ParticipantEvent, ParticipantTerminalKind};
        let dir = tempfile::tempdir().unwrap();
        let bad_interval = LmdbOpenOptions::default().with_maintenance(LmdbMaintenanceConfig {
            compact_interval: Duration::ZERO,
            runs_per_batch: 16,
        });
        assert!(bad_interval.validate().is_err());
        let bad_batch = LmdbOpenOptions::default().with_maintenance(LmdbMaintenanceConfig {
            compact_interval: Duration::from_millis(10),
            runs_per_batch: 0,
        });
        assert!(bad_batch.validate().is_err());

        let opts = LmdbOpenOptions::default()
            .with_map_size_bytes(16 * 1024 * 1024)
            .with_max_readers(32)
            .with_maintenance(LmdbMaintenanceConfig {
                compact_interval: Duration::from_millis(15),
                runs_per_batch: 16,
            });
        let store = LmdbParticipantStore::open_with_options(dir.path(), "worker", opts).unwrap();
        let c = DeterministicContextBuilder::default()
            .with_saga_id(1)
            .build();
        store.admit_and_record_intent(&c, "d1", "trigger").unwrap();
        store
            .append_for_run(
                &c,
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: c.saga_type.clone(),
                    saga_started_at_millis: c.saga_started_at_millis,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "ok".into(),
                    recorded_at_millis: 10,
                },
            )
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while store
            .read_for_saga_type(&c.saga_type, c.saga_id)
            .unwrap()
            .len()
            > 1
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(15));
        }
        assert_eq!(
            store
                .read_for_saga_type(&c.saga_type, c.saga_id)
                .unwrap()
                .len(),
            1
        );
        drop(store);
        assert!(heed::env_closing_event(dir.path().canonicalize().unwrap()).is_none());
    }

    #[test]
    fn foreground_prune_fails_closed_when_age_index_disagrees_with_summary() {
        let dir = tempfile::tempdir().unwrap();
        let store = IndexedStore::open(
            LmdbEnvOwner::acquire(dir.path()).unwrap(),
            "participant",
            "61:".into(),
        )
        .unwrap();
        let key = run_key(&store.namespace, &(1, "wf".into(), 10)).unwrap();
        let summary = RunSummary {
            phase: 1,
            fence: Some(1),
            fence_at: 500,
            compacted: true,
        };
        let mut txn = store.env().write_txn().unwrap();
        store.put_row_bytes(&mut txn, &key, 1, b"fence").unwrap();
        let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(&summary).unwrap();
        store.runs.put(&mut txn, &key, &encoded).unwrap();
        // Deliberately insert a bogus age index key with fence_at=5 while summary says 500.
        store
            .runs
            .put(
                &mut txn,
                &age_key(&store.namespace, &key, 5).unwrap(),
                key.as_bytes(),
            )
            .unwrap();
        txn.commit().unwrap();
        let err = store
            .maintain(Some(100), 16, |_, _, _, _| Ok(RowDisposition::Delete), None)
            .unwrap_err();
        assert!(
            err.contains("fence_at"),
            "expected fence_at mismatch error, got: {err}"
        );
    }

    #[test]
    fn background_maintenance_isolates_poison_pill_and_compacts_healthy_runs() {
        use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};
        use crate::{DeterministicContextBuilder, ParticipantEvent, ParticipantTerminalKind};
        let dir = tempfile::tempdir().unwrap();
        let opts = LmdbOpenOptions::default()
            .with_map_size_bytes(16 * 1024 * 1024)
            .with_maintenance(LmdbMaintenanceConfig {
                compact_interval: Duration::from_millis(15),
                runs_per_batch: 1,
            });
        let store = LmdbParticipantStore::open_with_options(dir.path(), "worker", opts).unwrap();
        let bad = DeterministicContextBuilder::default()
            .with_saga_id(1)
            .build();
        let good = DeterministicContextBuilder::default()
            .with_saga_id(2)
            .build();
        for c in [&bad, &good] {
            store.admit_and_record_intent(c, "d1", "trigger").unwrap();
        }
        // Corrupt a non-terminal row of the lower-ID run (saga_id = 1).
        let owner = LmdbEnvOwner::acquire(dir.path()).unwrap();
        let bad_key = {
            let mut txn = owner.env().write_txn().unwrap();
            let rows = owner
                .env()
                .open_database::<Str, Bytes>(&txn, Some("participant_events"))
                .unwrap()
                .unwrap();
            let key = rows
                .iter(&txn)
                .unwrap()
                .map(|r| r.unwrap().0.to_owned())
                .find(|k| {
                    k.contains(":00000000000000000001:") && k.ends_with("00000000000000000001")
                })
                .unwrap();
            rows.put(&mut txn, &key, b"corrupt-poison-pill").unwrap();
            txn.commit().unwrap();
            key
        };
        for c in [&bad, &good] {
            store
                .append_for_run(
                    c,
                    ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: c.saga_type.clone(),
                        saga_started_at_millis: c.saga_started_at_millis,
                        outcome: ParticipantTerminalKind::Completed,
                        reason: "done".into(),
                        recorded_at_millis: 10,
                    },
                )
                .unwrap();
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while store
            .read_for_saga_type(&good.saga_type, good.saga_id)
            .unwrap()
            .len()
            > 1
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(15));
        }
        assert_eq!(
            store
                .read_for_saga_type(&good.saga_type, good.saga_id)
                .unwrap()
                .len(),
            1,
            "healthy run behind poison pill must still be compacted"
        );
        let rtxn = owner.env().read_txn().unwrap();
        let rows = owner
            .env()
            .open_database::<Str, Bytes>(&rtxn, Some("participant_events"))
            .unwrap()
            .unwrap();
        assert_eq!(
            rows.get(&rtxn, &bad_key).unwrap(),
            Some(b"corrupt-poison-pill".as_slice()),
            "poison-pill row must stay untouched"
        );
    }

    #[test]
    fn background_maintenance_catches_panics_dedups_namespaces_and_idles_when_empty() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
        let cfg_fast = LmdbMaintenanceConfig {
            compact_interval: Duration::from_millis(15),
            runs_per_batch: 4,
        };
        let cfg_slow = LmdbMaintenanceConfig {
            compact_interval: Duration::from_secs(60),
            runs_per_batch: 4,
        };

        // 1. Panicking task does not kill the shared thread; healthy task keeps running.
        let panics = Arc::new(AtomicUsize::new(0));
        let panics_c = Arc::clone(&panics);
        let panic_handle = owner
            .register_maintenance(
                "ns:panic".into(),
                &cfg_fast,
                Arc::new(move |_, _| {
                    panics_c.fetch_add(1, Ordering::SeqCst);
                    panic!("boom");
                }),
            )
            .unwrap();
        let healthy = Arc::new(AtomicUsize::new(0));
        let healthy_c = Arc::clone(&healthy);
        let healthy_handle = owner
            .register_maintenance(
                "ns:healthy".into(),
                &cfg_fast,
                Arc::new(move |_, _| {
                    healthy_c.fetch_add(1, Ordering::SeqCst);
                }),
            )
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while (panics.load(Ordering::SeqCst) < 2 || healthy.load(Ordering::SeqCst) < 2)
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(panics.load(Ordering::SeqCst) >= 2);
        assert!(healthy.load(Ordering::SeqCst) >= 2);

        // 2. Re-registering the same namespace deduplicates instead of duplicating jobs,
        // keeps min(interval) and existing task/tracker, and keeps the job alive while
        // either handle is live.
        let before_dup = healthy.load(Ordering::SeqCst);
        let replacement = Arc::new(AtomicUsize::new(0));
        let replacement_c = Arc::clone(&replacement);
        let dup_handle = owner
            .register_maintenance(
                "ns:healthy".into(),
                &cfg_slow,
                Arc::new(move |_, _| {
                    replacement_c.fetch_add(1, Ordering::SeqCst);
                }),
            )
            .unwrap();
        let job_count = {
            let maint_guard = owner.maintenance_cell.lock().unwrap();
            let state = maint_guard.as_ref().unwrap().shared.0.lock().unwrap();
            assert_eq!(state.jobs.len(), 2);
            let h = state
                .jobs
                .iter()
                .find(|j| j.namespace == "ns:healthy")
                .unwrap();
            assert_eq!(h.interval, cfg_fast.compact_interval);
            assert_eq!(h.owners.len(), 2);
            state.jobs.len()
        };
        assert_eq!(job_count, 2);
        drop(dup_handle);
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while healthy.load(Ordering::SeqCst) <= before_dup && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            healthy.load(Ordering::SeqCst) > before_dup,
            "job must stay alive and keep existing task while the original namespace handle is live"
        );
        assert_eq!(
            replacement.load(Ordering::SeqCst),
            0,
            "duplicate registration must preserve existing task/tracker"
        );

        // 3. Dropping all jobs leaves jobs empty so the thread sleeps on cvar with zero wakeups.
        drop(panic_handle);
        drop(healthy_handle);
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        loop {
            let empty = {
                let maint_guard = owner.maintenance_cell.lock().unwrap();
                let state = maint_guard.as_ref().unwrap().shared.0.lock().unwrap();
                state.jobs.is_empty() && state.min_interval().is_none()
            };
            if empty || std::time::Instant::now() >= deadline {
                assert!(empty);
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn maintenance_per_job_deadlines_and_owner_config_restoration() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
        let cfg_fast = LmdbMaintenanceConfig {
            compact_interval: Duration::from_millis(15),
            runs_per_batch: 2,
        };
        let cfg_slow = LmdbMaintenanceConfig {
            compact_interval: Duration::from_secs(60),
            runs_per_batch: 12,
        };

        let fast_runs = Arc::new(AtomicUsize::new(0));
        let fast_c = Arc::clone(&fast_runs);
        let slow_runs = Arc::new(AtomicUsize::new(0));
        let slow_c = Arc::clone(&slow_runs);
        let observed_batch = Arc::new(AtomicUsize::new(0));
        let observed_batch_c = Arc::clone(&observed_batch);

        let fast_handle = owner
            .register_maintenance(
                "ns:fast".into(),
                &cfg_fast,
                Arc::new(move |_, batch| {
                    fast_c.fetch_add(1, Ordering::SeqCst);
                    observed_batch_c.store(batch, Ordering::SeqCst);
                }),
            )
            .unwrap();
        let slow_handle = owner
            .register_maintenance(
                "ns:slow".into(),
                &cfg_slow,
                Arc::new(move |_, _| {
                    slow_c.fetch_add(1, Ordering::SeqCst);
                }),
            )
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        while fast_runs.load(Ordering::SeqCst) < 3 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(fast_runs.load(Ordering::SeqCst) >= 3);
        assert_eq!(
            slow_runs.load(Ordering::SeqCst),
            0,
            "fast job must not wake or execute unrelated slow job"
        );
        assert_eq!(observed_batch.load(Ordering::SeqCst), 2);

        // Register a second owner on ns:fast with a slower interval & larger batch size.
        let fast_slow_dup = owner
            .register_maintenance(
                "ns:fast".into(),
                &cfg_slow,
                Arc::new(|_, _| panic!("must not replace existing task")),
            )
            .unwrap();
        let before_max_batch = fast_runs.load(Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(2);
        while fast_runs.load(Ordering::SeqCst) <= before_max_batch && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            observed_batch.load(Ordering::SeqCst),
            2,
            "tiny compact_interval must not inherit a slower owner's larger runs_per_batch"
        );

        // Dropping the fast owner restores the surviving owner's slower interval & batch size.
        drop(fast_handle);
        let deadline = Instant::now() + Duration::from_secs(1);
        loop {
            let restored = {
                let maint_guard = owner.maintenance_cell.lock().unwrap();
                let state = maint_guard.as_ref().unwrap().shared.0.lock().unwrap();
                let job = state
                    .jobs
                    .iter()
                    .find(|j| j.namespace == "ns:fast")
                    .unwrap();
                job.interval == cfg_slow.compact_interval
                    && job.runs_per_batch == cfg_slow.runs_per_batch
                    && job.owners.len() == 1
            };
            if restored || Instant::now() >= deadline {
                assert!(
                    restored,
                    "dropping fast handle must restore slow owner config"
                );
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }

        drop(fast_slow_dup);
        drop(slow_handle);
    }

    #[test]
    fn poison_tracker_cleans_stale_entries_and_cursor_avoids_fifo_starvation() {
        use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};
        use crate::{DeterministicContextBuilder, ParticipantEvent, ParticipantTerminalKind};

        let dir = tempfile::tempdir().unwrap();
        let store = LmdbParticipantStore::open(dir.path(), "worker").unwrap();
        let mut owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
        let tables = owner.ensure_schema_tables().unwrap();
        let namespace = format!("{}:", hex("worker"));

        // 1. Stale poison entries (pruned, quarantined, or already compacted) are removed on retry.
        let pruned_c = DeterministicContextBuilder::default()
            .with_saga_id(1)
            .build();
        let quarantined_c = DeterministicContextBuilder::default()
            .with_saga_id(2)
            .build();
        let compacted_c = DeterministicContextBuilder::default()
            .with_saga_id(3)
            .build();
        for c in [&pruned_c, &quarantined_c, &compacted_c] {
            store.admit_and_record_intent(c, "d", "t").unwrap();
            store
                .append_for_run(
                    c,
                    ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: c.saga_type.clone(),
                        saga_started_at_millis: c.saga_started_at_millis,
                        outcome: ParticipantTerminalKind::Completed,
                        reason: "done".into(),
                        recorded_at_millis: 10,
                    },
                )
                .unwrap();
        }
        let pruned_run = run_key(
            &namespace,
            &(
                pruned_c.saga_id.get(),
                pruned_c.saga_type.clone(),
                pruned_c.saga_started_at_millis,
            ),
        )
        .unwrap();
        let quarantined_run = run_key(
            &namespace,
            &(
                quarantined_c.saga_id.get(),
                quarantined_c.saga_type.clone(),
                quarantined_c.saga_started_at_millis,
            ),
        )
        .unwrap();
        let compacted_run = run_key(
            &namespace,
            &(
                compacted_c.saga_id.get(),
                compacted_c.saga_type.clone(),
                compacted_c.saga_started_at_millis,
            ),
        )
        .unwrap();

        // Remove pruned run summary/index, quarantine run 2, mark run 3 compacted.
        {
            let mut txn = owner.env().write_txn().unwrap();
            tables
                .participant_runs
                .delete(&mut txn, &pruned_run)
                .unwrap();
            tables
                .participant_runs
                .delete(&mut txn, &format!("~detail:{pruned_run}"))
                .unwrap();
            let prev_q = decode_summary(
                tables
                    .participant_runs
                    .get(&txn, &quarantined_run)
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            let mut q = prev_q.clone();
            q.phase = 3;
            let q_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&q).unwrap();
            tables
                .participant_runs
                .put(&mut txn, &quarantined_run, &q_bytes)
                .unwrap();
            put_summary_indexes(
                &mut txn,
                tables.participant_runs,
                tables.participant_unresolved,
                &namespace,
                &quarantined_run,
                Some(&prev_q),
                &q,
            )
            .unwrap();
            let prev_comp = decode_summary(
                tables
                    .participant_runs
                    .get(&txn, &compacted_run)
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            let mut comp = prev_comp.clone();
            comp.compacted = true;
            let comp_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&comp).unwrap();
            tables
                .participant_runs
                .put(&mut txn, &compacted_run, &comp_bytes)
                .unwrap();
            put_summary_indexes(
                &mut txn,
                tables.participant_runs,
                tables.participant_unresolved,
                &namespace,
                &compacted_run,
                Some(&prev_comp),
                &comp,
            )
            .unwrap();
            txn.commit().unwrap();
        }
        let mut tracker = PoisonRunTracker::new();
        for stale in [&pruned_run, &quarantined_run, &compacted_run] {
            tracker.record_failure(stale.clone());
        }
        for _ in 0..3 {
            tracker.idle_ticks = POISON_RETRY_IDLE_TICKS - 1;
            let changed = maintain_with_tables(
                owner.shared_env(),
                tables.participant_events,
                tables.participant_runs,
                tables.participant_unresolved,
                &namespace,
                None,
                1,
                |_, _, _, _| Ok(RowDisposition::Delete),
                Some(tables.participant_dedupe),
                Some(&mut tracker),
            )
            .unwrap();
            assert_eq!(changed, 0);
        }
        assert!(
            tracker.order.is_empty(),
            "stale poison runs must be evicted on retry instead of looping forever"
        );

        // 2. Healthy run behind > MAX_POISON_SKIP_SET (1,024) poison runs must still be compacted
        // via the scan cursor without FIFO eviction trapping the scanner at the front.
        let poison_count = MAX_POISON_SKIP_SET + 16;
        {
            let mut txn = owner.env().write_txn().unwrap();
            for id in 100..100 + poison_count as u64 {
                let run = run_key(&namespace, &(id, "wf".into(), 1000)).unwrap();
                let summary = RunSummary {
                    phase: 1,
                    fence: Some(1),
                    fence_at: 10,
                    compacted: false,
                };
                let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(&summary).unwrap();
                tables
                    .participant_runs
                    .put(&mut txn, &run, &encoded)
                    .unwrap();
                tables
                    .participant_runs
                    .put(&mut txn, &format!("~detail:{run}"), run.as_bytes())
                    .unwrap();
                // Deliberately insert corrupt terminal fence bytes.
                tables
                    .participant_events
                    .put(&mut txn, &format!("{run}{:020}", 1), b"corrupt-fence")
                    .unwrap();
            }
            txn.commit().unwrap();
        }
        let healthy = DeterministicContextBuilder::default()
            .with_saga_id(100 + poison_count as u64 + 10)
            .build();
        store.admit_and_record_intent(&healthy, "d", "t").unwrap();
        store
            .append_for_run(
                &healthy,
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: healthy.saga_type.clone(),
                    saga_started_at_millis: healthy.saga_started_at_millis,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 10,
                },
            )
            .unwrap();
        let mut cursor_tracker = PoisonRunTracker::new();
        // Run background maintenance batches until healthy run is compacted (well under 20 ticks).
        let mut compacted_healthy = false;
        for _ in 0..20 {
            maintain_with_tables(
                owner.shared_env(),
                tables.participant_events,
                tables.participant_runs,
                tables.participant_unresolved,
                &namespace,
                None,
                256,
                |_, bytes, _, _| {
                    if bytes == b"corrupt-fence" {
                        Err("corrupt fence".into())
                    } else {
                        Ok(RowDisposition::Delete)
                    }
                },
                Some(tables.participant_dedupe),
                Some(&mut cursor_tracker),
            )
            .unwrap();
            if store
                .read_for_saga_type(&healthy.saga_type, healthy.saga_id)
                .unwrap()
                .len()
                == 1
            {
                compacted_healthy = true;
                break;
            }
        }
        assert!(
            compacted_healthy,
            "scan cursor must reach and compact healthy run behind >1024 poison runs"
        );
    }

    #[test]
    fn corrupted_terminal_fence_fails_closed_in_compaction() {
        use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};
        use crate::{DeterministicContextBuilder, ParticipantEvent, ParticipantTerminalKind};

        let dir = tempfile::tempdir().unwrap();
        let store = LmdbParticipantStore::open(dir.path(), "worker").unwrap();
        let c = DeterministicContextBuilder::default()
            .with_saga_id(42)
            .build();
        store.admit_and_record_intent(&c, "d1", "trigger").unwrap();
        let fence_seq = store
            .append_for_run(
                &c,
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: c.saga_type.clone(),
                    saga_started_at_millis: c.saga_started_at_millis,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 10,
                },
            )
            .unwrap();
        let owner = LmdbEnvOwner::acquire(dir.path()).unwrap();
        let suffix = format!("{fence_seq:020}");
        let fence_key = {
            let mut txn = owner.env().write_txn().unwrap();
            let rows = owner
                .env()
                .open_database::<Str, Bytes>(&txn, Some("participant_events"))
                .unwrap()
                .unwrap();
            let key = rows
                .iter(&txn)
                .unwrap()
                .map(|r| r.unwrap().0.to_owned())
                .find(|k| k.ends_with(&suffix))
                .unwrap();
            rows.put(&mut txn, &key, b"corrupt-terminal-fence").unwrap();
            txn.commit().unwrap();
            key
        };
        assert!(
            store.compact_terminal_detail(16).is_err(),
            "compaction must fail closed when terminal fence bytes are corrupt"
        );
        // Verify summary was NOT marked compacted and fence row stayed untouched.
        let rtxn = owner.env().read_txn().unwrap();
        let runs = owner
            .env()
            .open_database::<Str, Bytes>(&rtxn, Some("participant_runs"))
            .unwrap()
            .unwrap();
        let run_prefix = fence_key.strip_suffix(&suffix).unwrap();
        let summary = decode_summary(runs.get(&rtxn, run_prefix).unwrap().unwrap()).unwrap();
        assert!(!summary.compacted);
        assert!(
            runs.get(&rtxn, &format!("~detail:{run_prefix}"))
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn aligned_rkyv_helpers_handle_aligned_stack_and_heap_scratch() {
        let small = RunSummary {
            phase: 2,
            fence: Some(42),
            fence_at: 999,
            compacted: false,
        };
        let small_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&small).unwrap();
        assert!((small_bytes.as_ptr() as usize).is_multiple_of(16));
        assert_eq!(decode_summary(&small_bytes).unwrap().fence, Some(42));
        // Unaligned <= 128 byte stack path.
        let mut unaligned_small = Vec::with_capacity(small_bytes.len() + 1);
        unaligned_small.push(0xAA);
        unaligned_small.extend_from_slice(&small_bytes);
        let decoded: RunSummary = decode_rkyv(&unaligned_small[1..]).unwrap();
        assert_eq!(decoded.fence, Some(42));
        assert_eq!(decoded.fence_at, 999);

        // Unaligned > 128 byte reusable scratch path.
        let big = vec![7u8; 512];
        let big_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&big).unwrap();
        let mut unaligned_big = Vec::with_capacity(big_bytes.len() + 1);
        unaligned_big.push(0xBB);
        unaligned_big.extend_from_slice(&big_bytes);
        let mut scratch = rkyv::util::AlignedVec::<16>::new();
        let decoded_big: Vec<u8> =
            decode_rkyv_with_scratch(&unaligned_big[1..], Some(&mut scratch)).unwrap();
        assert_eq!(decoded_big, big);
        assert!(scratch.capacity() >= big_bytes.len());
    }

    #[test]
    fn dynamic_map_growth_vs_fixed_map_size_ceiling() {
        use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};
        use crate::DeterministicContextBuilder;

        let page = os_page_size();
        // LMDB requires 2 meta pages + root + 8 named tables + metadata pages.
        let initial = (256 * 1024usize).max(page * 32);
        let cap = (4 * 1024 * 1024usize).max(initial * 8);

        // Fixed LmdbOpenOptions::new(initial) must fail closed on MapFull.
        let fixed_dir = tempfile::tempdir().unwrap();
        let fixed_store = LmdbParticipantStore::open_with_options(
            fixed_dir.path(),
            "fixed",
            LmdbOpenOptions::new(initial),
        )
        .unwrap();
        let c = DeterministicContextBuilder::default()
            .with_saga_id(1)
            .build();
        assert!(
            fixed_store
                .admit_and_record_intent(&c, "k1", &"x".repeat(initial * 2))
                .is_err(),
            "fixed map size must fail closed on MapFull"
        );
        drop(fixed_store);

        // Dynamic LmdbOpenOptions::new(initial).with_max_map_size_bytes(cap) grows and commits.
        let grow_dir = tempfile::tempdir().unwrap();
        let grow_store = LmdbParticipantStore::open_with_options(
            grow_dir.path(),
            "grow",
            LmdbOpenOptions::new(initial).with_max_map_size_bytes(cap),
        )
        .unwrap();
        assert_eq!(
            grow_store
                .admit_and_record_intent(&c, "k1", &"x".repeat(initial * 2))
                .unwrap(),
            crate::journal::StoreAdmission::Admitted
        );
        let owner = LmdbEnvOwner::acquire_schema(grow_dir.path()).unwrap();
        assert!(
            owner.shared_env().map_size() > initial,
            "map_size should have grown beyond initial {initial}"
        );
    }

    #[test]
    fn shared_lmdb_colocated_tables_accepted_alongside_v4_schema() {
        use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};
        use crate::DeterministicContextBuilder;

        let dir = tempfile::tempdir().unwrap();
        // Create v4 saga schema first.
        let store = LmdbParticipantStore::open(dir.path(), "worker").unwrap();
        let c = DeterministicContextBuilder::default()
            .with_saga_id(7)
            .build();
        store.admit_and_record_intent(&c, "d1", "start").unwrap();
        drop(store);

        // Co-locate shared_lmdb::META_DB_NAME + a user table via raw heed inside same LMDB dir.
        {
            let env = unsafe {
                EnvOpenOptions::new()
                    .read_txn_without_tls()
                    .max_dbs(16)
                    .map_size(DEFAULT_LMDB_MAP_SIZE_BYTES)
                    .open(dir.path())
                    .unwrap()
            };
            let mut txn = env.write_txn().unwrap();
            let shared_meta = env
                .create_database::<Str, Bytes>(&mut txn, Some(shared_lmdb::META_DB_NAME))
                .unwrap();
            shared_meta.put(&mut txn, "k", b"v").unwrap();
            let app_db = env
                .create_database::<Str, Bytes>(&mut txn, Some("co_located_user_db"))
                .unwrap();
            app_db.put(&mut txn, "user_key", b"user_val").unwrap();
            txn.commit().unwrap();
        }

        // Reopening saga store must succeed and preserve both saga and co-located data.
        let reopened = LmdbParticipantStore::open(dir.path(), "worker").unwrap();
        assert_eq!(
            reopened
                .read_for_saga_type(&c.saga_type, c.saga_id)
                .unwrap()
                .len(),
            3
        );
        let owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
        let rtxn = owner.env().read_txn().unwrap();
        let app_db = owner
            .env()
            .open_database::<Str, Bytes>(&rtxn, Some("co_located_user_db"))
            .unwrap()
            .unwrap();
        assert_eq!(app_db.get(&rtxn, "user_key").unwrap(), Some(b"user_val".as_slice()));
    }

    #[test]
    fn corrupt_detail_index_entry_skipped_by_poison_tracker_without_halting_healthy_compaction() {
        use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};
        use crate::{DeterministicContextBuilder, ParticipantEvent, ParticipantTerminalKind};

        let dir = tempfile::tempdir().unwrap();
        let store = LmdbParticipantStore::open(dir.path(), "worker").unwrap();
        let mut owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
        let tables = owner.ensure_schema_tables().unwrap();
        let namespace = format!("{}:", hex("worker"));

        // Inject invalid UTF-8 and foreign namespace ~detail: entries before a healthy run.
        {
            let mut txn = owner.env().write_txn().unwrap();
            tables
                .participant_runs
                .put(&mut txn, &format!("~detail:{namespace}00000000000000000001"), &[0xff, 0xfe])
                .unwrap();
            tables
                .participant_runs
                .put(&mut txn, &format!("~detail:{namespace}00000000000000000002"), b"foreign:run")
                .unwrap();
            txn.commit().unwrap();
        }

        let healthy = DeterministicContextBuilder::default()
            .with_saga_id(99)
            .build();
        store.admit_and_record_intent(&healthy, "d", "t").unwrap();
        store
            .append_for_run(
                &healthy,
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: healthy.saga_type.clone(),
                    saga_started_at_millis: healthy.saga_started_at_millis,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 10,
                },
            )
            .unwrap();

        let mut tracker = PoisonRunTracker::new();
        let changed = maintain_with_tables(
            owner.shared_env(),
            tables.participant_events,
            tables.participant_runs,
            tables.participant_unresolved,
            &namespace,
            None,
            16,
            |_, _, _, _| Ok(RowDisposition::Delete),
            Some(tables.participant_dedupe),
            Some(&mut tracker),
        )
        .unwrap();
        assert_eq!(changed, 1);
        assert_eq!(
            store
                .read_for_saga_type(&healthy.saga_type, healthy.saga_id)
                .unwrap()
                .len(),
            1
        );
        assert!(tracker.contains(&format!("~detail:{namespace}00000000000000000001")));
        assert!(tracker.contains(&format!("~detail:{namespace}00000000000000000002")));
    }

    #[test]
    fn idle_maintenance_tick_performs_zero_write_txns() {
        let dir = tempfile::tempdir().unwrap();
        let mut owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
        let tables = owner.ensure_schema_tables().unwrap();
        let namespace = format!("{}:", hex("idle_worker"));
        let before = owner.shared_env().write_txn_count();
        let mut tracker = PoisonRunTracker::new();
        let changed = maintain_with_tables(
            owner.shared_env(),
            tables.participant_events,
            tables.participant_runs,
            tables.participant_unresolved,
            &namespace,
            None,
            16,
            |_, _, _, _| Ok(RowDisposition::Delete),
            None,
            Some(&mut tracker),
        )
        .unwrap();
        assert_eq!(changed, 0);
        assert_eq!(
            owner.shared_env().write_txn_count(),
            before,
            "idle maintenance tick must not open any write transaction"
        );
    }

    #[cfg(unix)]
    #[test]
    fn reuse_refuses_unlinked_or_replaced_data_mdb() {
        let dir = tempfile::tempdir().unwrap();
        let first = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
        let data_path = dir.path().join("data.mdb");
        let backup_path = dir.path().join("data.mdb.bak");
        std::fs::rename(&data_path, &backup_path).unwrap();
        let err = LmdbEnvOwner::acquire_schema(dir.path()).unwrap_err();
        assert!(
            err.contains("data.mdb missing"),
            "expected missing data.mdb refusal, got: {err}"
        );
        // Replace with a distinct inode.
        std::fs::copy(&backup_path, &data_path).unwrap();
        let err = LmdbEnvOwner::acquire_schema(dir.path()).unwrap_err();
        assert!(
            err.contains("inode changed"),
            "expected inode-changed refusal, got: {err}"
        );
        drop(first);
    }
}
