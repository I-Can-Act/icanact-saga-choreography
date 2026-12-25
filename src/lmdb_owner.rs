//! Shared ownership of heed's process-global, path-keyed environment cache.

use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, LazyLock, Mutex, Weak};
use std::time::{Duration, Instant};

use crate::journal::{
    MAX_DEDUPE_KEY_BYTES, RowDisposition, RunKey, RunSummary, plan_run_maintenance,
};
use shared_lmdb::heed;
use shared_lmdb::heed::types::{Bytes, Str};
use shared_lmdb::heed::{Database, EnvOpenOptions, WithoutTls};

type Env = heed::Env<WithoutTls>;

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
    /// Maximum virtual memory map size in bytes (must be a multiple of the OS page size).
    pub map_size_bytes: usize,
    /// Optional override for the maximum number of concurrent LMDB reader slots.
    pub max_readers: Option<u32>,
    /// Optional background compaction configuration for this store handle.
    pub maintenance: Option<LmdbMaintenanceConfig>,
}

const DEFAULT_LMDB_MAP_SIZE_BYTES: usize = 1024 * 1024 * 1024;
const MIN_LMDB_MAP_SIZE_BYTES: usize = 8192;
const MIN_LMDB_MAX_READERS: u32 = 8;

impl Default for LmdbOpenOptions {
    fn default() -> Self {
        Self {
            map_size_bytes: DEFAULT_LMDB_MAP_SIZE_BYTES,
            max_readers: None,
            maintenance: None,
        }
    }
}

impl LmdbOpenOptions {
    /// Creates open options with the specified map size and default reader and maintenance settings.
    #[must_use]
    pub fn new(map_size_bytes: usize) -> Self {
        Self {
            map_size_bytes,
            max_readers: None,
            maintenance: None,
        }
    }

    /// Sets the LMDB map size in bytes.
    #[must_use]
    pub fn with_map_size_bytes(mut self, map_size_bytes: usize) -> Self {
        self.map_size_bytes = map_size_bytes;
        self
    }

    /// Sets the maximum number of concurrent LMDB reader slots.
    #[must_use]
    pub fn with_max_readers(mut self, max_readers: u32) -> Self {
        self.max_readers = Some(max_readers);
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
        let map_size = validate_map_size(map_size_bytes().map_err(|e| e.to_string())?)?;
        let max_readers = max_readers_override().map_err(|e| e.to_string())?;
        Ok(Self {
            map_size_bytes: map_size,
            max_readers,
            maintenance: None,
        })
    }

    pub(crate) fn validate(&self) -> Result<(), String> {
        validate_map_size(self.map_size_bytes)?;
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

type MaintenanceTask = Arc<dyn Fn(&Env, usize) + Send + Sync + 'static>;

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
        if let Some(min_interval) = self
            .owners
            .iter()
            .map(|(_, cfg)| cfg.compact_interval)
            .min()
        {
            self.interval = min_interval;
        }
        if let Some(max_batch) = self.owners.iter().map(|(_, cfg)| cfg.runs_per_batch).max() {
            self.runs_per_batch = max_batch;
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

fn maintenance_loop(weak_env: Weak<Env>, shared: Arc<(Mutex<MaintenanceState>, Condvar)>) {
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

struct ActiveEnv {
    env: Arc<Env>,
    canonical_path: PathBuf,
    map_size: usize,
    max_readers: Option<u32>,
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
    env: Option<Arc<Env>>,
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

fn close_env_safely(env: Env) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        if heed::env_closing_event(env.path()).is_some() {
            let _ = env.prepare_for_closing();
        } else {
            drop(env);
        }
    }));
}

impl LmdbEnvOwner {
    #[cfg(test)]
    pub(crate) fn acquire(path: &Path) -> heed::Result<Self> {
        Self::acquire_inner(path, None, None, true, false)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e).into())
    }

    #[cfg(test)]
    pub(crate) fn acquire_with_map_size(path: &Path, map_size_bytes: usize) -> heed::Result<Self> {
        Self::acquire_inner(path, Some(map_size_bytes), None, true, false)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e).into())
    }

    pub(crate) fn acquire_schema(path: &Path) -> Result<Self, String> {
        Self::acquire_inner(path, None, None, true, true)
    }

    #[cfg(test)]
    pub(crate) fn acquire_schema_with_map_size(
        path: &Path,
        map_size_bytes: usize,
    ) -> Result<Self, String> {
        Self::acquire_inner(path, Some(map_size_bytes), None, true, true)
    }

    pub(crate) fn acquire_schema_with_options(
        path: &Path,
        options: &LmdbOpenOptions,
    ) -> Result<Self, String> {
        options.validate()?;
        Self::acquire_inner(
            path,
            Some(options.map_size_bytes),
            options.max_readers,
            false,
            true,
        )
    }

    fn acquire_inner(
        path: &Path,
        explicit_map_size: Option<usize>,
        explicit_max_readers: Option<u32>,
        read_env_max_readers: bool,
        init_schema: bool,
    ) -> Result<Self, String> {
        let validated_explicit_map_size = explicit_map_size.map(validate_map_size).transpose()?;
        let validated_explicit_max_readers =
            explicit_max_readers.map(validate_max_readers).transpose()?;
        let env_map_size = if validated_explicit_map_size.is_none() {
            Some(validate_map_size(
                map_size_bytes().map_err(|e| e.to_string())?,
            )?)
        } else {
            None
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
        // different paths execute `opts.open()` and schema initialization in parallel.
        let mut owners = OWNERS.lock().unwrap_or_else(|poison| poison.into_inner());
        loop {
            match owners.get_mut(&id) {
                Some(EnvSlot::Opening | EnvSlot::Closing) => {
                    owners = OWNERS_CVAR
                        .wait(owners)
                        .unwrap_or_else(|poison| poison.into_inner());
                }
                Some(EnvSlot::Active(active)) => {
                    if let Some(req) = validated_explicit_map_size
                        && req != active.map_size
                    {
                        return Err(format!(
                            "shared LMDB path already open with map_size={} (requested {req})",
                            active.map_size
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
                    active.count += 1;
                    let mut owner = Self {
                        id,
                        key: active.canonical_path.clone(),
                        env: Some(Arc::clone(&active.env)),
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
        let map_size = validated_explicit_map_size
            .or(env_map_size)
            .expect("map_size validated above");
        let max_readers = validated_explicit_max_readers.or_else(|| env_max_readers.flatten());
        let env = unsafe {
            let mut opts = EnvOpenOptions::new().read_txn_without_tls();
            opts.max_dbs(16).map_size(map_size);
            if let Some(readers) = max_readers {
                opts.max_readers(readers);
            }
            opts.open(&key)
        }
        .map_err(|e| e.to_string())?;
        let _ = env.clear_stale_readers();
        let tables = if init_schema {
            match initialize_schema_tables(&env) {
                Ok(tables) => Some(tables),
                Err(err) => {
                    close_env_safely(env);
                    return Err(err);
                }
            }
        } else {
            None
        };
        let env_arc = Arc::new(env);
        let tables_cell = Arc::new(Mutex::new(tables));
        let maintenance_cell = Arc::new(Mutex::new(None));
        let mut owners = OWNERS.lock().unwrap_or_else(|poison| poison.into_inner());
        guard.armed = false;
        owners.insert(
            id.clone(),
            EnvSlot::Active(Box::new(ActiveEnv {
                env: Arc::clone(&env_arc),
                canonical_path: key.clone(),
                map_size,
                max_readers,
                count: 1,
                tables: Arc::clone(&tables_cell),
                maintenance: Arc::clone(&maintenance_cell),
            })),
        );
        OWNERS_CVAR.notify_all();
        Ok(Self {
            id,
            key,
            env: Some(env_arc),
            tables,
            tables_cell,
            maintenance_cell,
        })
    }

    pub(crate) fn env(&self) -> &Env {
        self.env.as_deref().expect("live LMDB owner has an env")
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
            let env_arc = self
                .env
                .as_ref()
                .ok_or_else(|| "LMDB environment owner is no longer active".to_string())?;
            let shared = Arc::new((
                Mutex::new(MaintenanceState {
                    stop: false,
                    jobs: vec![RegisteredJob::new(namespace, config, alive, task, now)],
                }),
                Condvar::new(),
            ));
            let weak_env = Arc::downgrade(env_arc);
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
        let env = self.env.take();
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
            drop(env);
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
        if let Some(env_arc) = env {
            // The owner must outlive all other env handles in its struct.
            // External heed users can have prepared this path already, so Drop
            // must absorb prepare_for_closing's panic in that case.
            match Arc::try_unwrap(env_arc) {
                Ok(raw_env) => close_env_safely(raw_env),
                Err(shared) => drop(shared),
            }
        }
        let mut owners = OWNERS.lock().unwrap_or_else(|poison| poison.into_inner());
        if matches!(owners.get(&self.id), Some(EnvSlot::Closing)) {
            owners.remove(&self.id);
            OWNERS_CVAR.notify_all();
        }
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
pub(crate) fn map_size_bytes() -> std::io::Result<usize> {
    match std::env::var("SAGA_LMDB_MAP_SIZE_BYTES") {
        Ok(raw) => parse_map_size(Some(&raw)),
        Err(std::env::VarError::NotPresent) => parse_map_size(None),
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
        if names != SCHEMA_TABLES {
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

/// FIPS 180-4 SHA-256 without external dependencies.
fn sha256(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut state: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity((data.len() + 9).div_ceil(64) * 64);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    let mut w = [0u32; 64];
    for chunk in padded.as_chunks::<64>().0 {
        for (slot, word) in w[..16].iter_mut().zip(chunk.as_chunks::<4>().0) {
            *slot = u32::from_be_bytes(*word);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = state;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);
            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        for (slot, delta) in state.iter_mut().zip([a, b, c, d, e, f, g, h]) {
            *slot = slot.wrapping_add(delta);
        }
    }
    let mut out = [0u8; 32];
    for (chunk, word) in out.as_chunks_mut::<4>().0.iter_mut().zip(state) {
        *chunk = word.to_be_bytes();
    }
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
/// `MAX_DEDUPE_KEY_BYTES`, e.g. UUIDs) use a disjoint `"h:"` + SHA-256 base64url suffix.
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
    let digest = sha256(marker.as_bytes());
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

/// Indexed raw operations shared by participant and resolver stores. No history
/// decoding on open, and maintenance stages at most 256 keys/rows per txn.
pub(crate) struct IndexedStore {
    pub env: Env,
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
        let env = owner.env();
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
            let rtxn = env.read_txn().map_err(|e| e.to_string())?;
            let ready = if meta
                .get(&rtxn, &counter)
                .map_err(|e| e.to_string())?
                .is_some()
                && let Some(raw) = meta
                    .get(&rtxn, "max_run_start_millis")
                    .map_err(|e| e.to_string())?
            {
                let high_water = raw.parse::<u64>().map_err(|e| e.to_string())?;
                Some(high_water)
            } else {
                None
            };
            rtxn.commit().map_err(|e| e.to_string())?;
            ready
        };
        let high_water = match fast {
            Some(high_water) => high_water,
            None => {
                let mut txn = env.write_txn().map_err(|e| e.to_string())?;
                if let Some(check) = check {
                    check(&txn, &tables)?;
                }
                if meta
                    .get(&txn, &counter)
                    .map_err(|e| e.to_string())?
                    .is_none()
                {
                    let has_dedupe_orphans = kind == "participant"
                        && dedupe
                            .prefix_iter(&txn, &namespace)
                            .map_err(|e| e.to_string())?
                            .next()
                            .is_some();
                    if has_dedupe_orphans
                        || runs
                            .prefix_iter(&txn, &namespace)
                            .map_err(|e| e.to_string())?
                            .next()
                            .is_some()
                        || rows
                            .prefix_iter(&txn, &namespace)
                            .map_err(|e| e.to_string())?
                            .next()
                            .is_some()
                        || unresolved
                            .prefix_iter(&txn, &namespace)
                            .map_err(|e| e.to_string())?
                            .next()
                            .is_some()
                    {
                        return Err("next_sequence is missing".into());
                    }
                    meta.put(&mut txn, &counter, "1")
                        .map_err(|e| e.to_string())?;
                    meta.put(&mut txn, &counter_guard, "0")
                        .map_err(|e| e.to_string())?;
                }
                let high_water = match meta
                    .get(&txn, "max_run_start_millis")
                    .map_err(|e| e.to_string())?
                {
                    Some(raw) => raw.parse::<u64>().map_err(|e| e.to_string())?,
                    None => {
                        // Upgrade existing indexed journals once, without decoding history.
                        // The high water is environment-wide, including all namespaces.
                        let mut high_water = 0;
                        for db in [tables.participant_runs, tables.resolver_runs] {
                            for row in db.iter(&txn).map_err(|e| e.to_string())? {
                                let (key, _) = row.map_err(|e| e.to_string())?;
                                if !key.starts_with('~') {
                                    high_water = high_water.max(run_start_millis(key)?);
                                }
                            }
                        }
                        meta.put(&mut txn, "max_run_start_millis", &high_water.to_string())
                            .map_err(|e| e.to_string())?;
                        high_water
                    }
                };
                txn.commit().map_err(|e| e.to_string())?;
                high_water
            }
        };
        let env_clone = env.clone();
        crate::SagaContext::observe_run_start_millis(high_water);
        Ok(Self {
            env: env_clone,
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
        let task: MaintenanceTask = Arc::new(move |env: &Env, runs_per_batch: usize| {
            let mut poison = tracker.lock().unwrap_or_else(|p| p.into_inner());
            if let Err(err) = maintain_with_tables(
                env,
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
        let txn = self.env.read_txn().map_err(|e| e.to_string())?;
        self.meta
            .get(&txn, "max_run_start_millis")
            .map_err(|e| e.to_string())?
            .ok_or("run token high water is missing")?
            .parse::<u64>()
            .map_err(|e| e.to_string())
    }

    pub fn next(&self, txn: &mut heed::RwTxn<'_>, count: usize) -> Result<u64, String> {
        let raw = self
            .meta
            .get(txn, &self.counter)
            .map_err(|e| e.to_string())?
            .ok_or("next_sequence is missing")?;
        let start = raw.parse::<u64>().map_err(|e| e.to_string())?;
        let next = start
            .checked_add(count as u64)
            .ok_or("sequence space exhausted")?;
        let last = self
            .meta
            .get(txn, &self.counter_guard)
            .map_err(|e| e.to_string())?
            .ok_or("sequence guard is missing")?
            .parse::<u64>()
            .map_err(|e| e.to_string())?;
        if start <= last {
            return Err("sequence already allocated".into());
        }
        if count > 0 {
            self.meta
                .put(txn, &self.counter_guard, &(next - 1).to_string())
                .map_err(|e| e.to_string())?;
        }
        self.meta
            .put(txn, &self.counter, &next.to_string())
            .map_err(|e| e.to_string())?;
        Ok(start)
    }
    pub fn existing_summary(
        &self,
        txn: &heed::RoTxn<'_>,
        key: &str,
    ) -> Result<Option<RunSummary>, String> {
        self.runs
            .get(txn, key)
            .map_err(|e| e.to_string())?
            .map(decode_summary)
            .transpose()
    }
    pub fn update_max_run_start_millis(
        &self,
        txn: &mut heed::RwTxn<'_>,
        token: u64,
    ) -> Result<(), String> {
        let previous = self
            .meta
            .get(txn, "max_run_start_millis")
            .map_err(|e| e.to_string())?
            .ok_or("run token high water is missing")?
            .parse::<u64>()
            .map_err(|e| e.to_string())?;
        if token > previous {
            self.meta
                .put(txn, "max_run_start_millis", &token.to_string())
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }
    pub fn remove_summary(&self, txn: &mut heed::RwTxn<'_>, run: &str) -> Result<(), String> {
        if let Some(prev) = self.existing_summary(txn, run)? {
            remove_indexes(txn, self.runs, &self.namespace, run, &prev)?;
        }
        self.runs.delete(txn, run).map_err(|e| e.to_string())?;
        self.unresolved
            .delete(txn, run)
            .map_err(|e| e.to_string())?;
        Ok(())
    }
    pub fn put_summary_with_previous(
        &self,
        txn: &mut heed::RwTxn<'_>,
        key: &str,
        previous: Option<&RunSummary>,
        summary: &RunSummary,
        update_high_water: bool,
    ) -> Result<(), String> {
        if update_high_water {
            self.update_max_run_start_millis(txn, run_start_millis(key)?)?;
        }
        let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(summary).map_err(|e| e.to_string())?;
        self.runs
            .put(txn, key, &encoded)
            .map_err(|e| e.to_string())?;
        put_summary_indexes(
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
        let previous = self.existing_summary(txn, key)?;
        self.put_summary_with_previous(txn, key, previous.as_ref(), summary, true)
    }
    pub fn put_row_bytes(
        &self,
        txn: &mut heed::RwTxn<'_>,
        run: &str,
        sequence: u64,
        bytes: &[u8],
    ) -> Result<(), String> {
        let key = format!("{run}{sequence:020}");
        // The transactional allocation guard prevents cross-run sequence reuse;
        // this check also refuses overwrites of a corrupt existing row.
        if self
            .rows
            .get(txn, &key)
            .map_err(|e| e.to_string())?
            .is_some()
        {
            return Err("row already exists".into());
        }
        self.rows.put(txn, &key, bytes).map_err(|e| e.to_string())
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
            &self.env,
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

fn age_key(namespace: &str, run: &str, at: u64) -> Result<String, String> {
    let identity = run.strip_prefix(namespace).ok_or("foreign run namespace")?;
    Ok(format!("~age:{namespace}{at:020}:{identity}"))
}

fn age_key_fence_at(prefix: &str, key: &str) -> Result<u64, String> {
    let rest = key.strip_prefix(prefix).ok_or("foreign age index")?;
    let (at_raw, _) = rest.split_once(':').ok_or("invalid age index")?;
    parse_u64_fixed_20(at_raw, "age fence timestamp")
}

fn remove_indexes(
    txn: &mut heed::RwTxn<'_>,
    runs: Database<Str, Bytes>,
    namespace: &str,
    run: &str,
    summary: &RunSummary,
) -> Result<(), String> {
    if summary.ordinary() {
        runs.delete(txn, &age_key(namespace, run, summary.fence_at)?)
            .map_err(|e| e.to_string())?;
        runs.delete(txn, &format!("~detail:{run}"))
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

fn put_summary_indexes(
    txn: &mut heed::RwTxn<'_>,
    runs: Database<Str, Bytes>,
    unresolved: Database<Str, Bytes>,
    namespace: &str,
    key: &str,
    previous: Option<&RunSummary>,
    summary: &RunSummary,
) -> Result<(), String> {
    let prev_ordinary = previous.is_some_and(RunSummary::ordinary);
    let next_ordinary = summary.ordinary();
    if next_ordinary {
        if !prev_ordinary {
            unresolved.delete(txn, key).map_err(|e| e.to_string())?;
        }
        let age_changed = match previous {
            Some(prev) if prev.ordinary() => prev.fence_at != summary.fence_at,
            _ => true,
        };
        if age_changed {
            if let Some(prev) = previous
                && prev.ordinary()
            {
                runs.delete(txn, &age_key(namespace, key, prev.fence_at)?)
                    .map_err(|e| e.to_string())?;
            }
            runs.put(
                txn,
                &age_key(namespace, key, summary.fence_at)?,
                key.as_bytes(),
            )
            .map_err(|e| e.to_string())?;
        }
        let prev_has_detail = prev_ordinary && previous.is_some_and(|p| !p.compacted);
        let next_has_detail = !summary.compacted;
        if prev_has_detail && !next_has_detail {
            runs.delete(txn, &format!("~detail:{key}"))
                .map_err(|e| e.to_string())?;
        } else if !prev_has_detail && next_has_detail {
            runs.put(txn, &format!("~detail:{key}"), key.as_bytes())
                .map_err(|e| e.to_string())?;
        }
    } else {
        if let Some(prev) = previous
            && prev.ordinary()
        {
            remove_indexes(txn, runs, namespace, key, prev)?;
        }
        if previous.is_none() || prev_ordinary {
            unresolved.put(txn, key, &[]).map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

enum RunFailure {
    Poison(String),
    Fatal(String),
}

#[allow(clippy::too_many_arguments)]
fn maintain_with_tables(
    env: &Env,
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
    let mut txn = env.write_txn().map_err(|e| e.to_string())?;
    let mut candidates: Vec<(Option<String>, String)> = Vec::new();
    let max_candidates = limit.min(256);
    let is_prune = cutoff.is_some();
    let prefix = format!("~{}:{namespace}", if is_prune { "age" } else { "detail" });
    // Secondary keys inside the runs table avoid scanning active histories
    // or already compacted summaries under the writer lock. Collect only keys
    // here and decode each RunSummary lazily while budget remains.
    // For background detail compaction, resume from a per-namespace scan cursor
    // so > MAX_POISON_SKIP_SET poison runs at the front of the keyspace never
    // trap the scanner via FIFO eviction and starve healthy runs behind them.
    let start_cursor = if !is_prune {
        background
            .as_deref()
            .and_then(|t| t.last_scanned_detail_key.as_deref())
            .filter(|c| c.starts_with(&prefix))
            .map(str::to_owned)
    } else {
        None
    };
    let use_cursor = !is_prune && background.is_some();
    if let Some(ref cursor) = start_cursor {
        for row in runs
            .range(&txn, &(Bound::Excluded(cursor.as_str()), Bound::Unbounded))
            .map_err(|e| e.to_string())?
        {
            let (idx_key, bytes) = row.map_err(|e| e.to_string())?;
            if !idx_key.starts_with(&prefix) {
                break;
            }
            let run = std::str::from_utf8(bytes).map_err(|e| e.to_string())?;
            if !run.starts_with(namespace) {
                return Err("foreign maintenance index".into());
            }
            if background
                .as_deref()
                .is_some_and(|tracker| tracker.contains(run))
            {
                continue;
            }
            candidates.push((Some(idx_key.to_owned()), run.to_owned()));
            if candidates.len() >= max_candidates {
                break;
            }
        }
        if candidates.len() < max_candidates {
            for row in runs.prefix_iter(&txn, &prefix).map_err(|e| e.to_string())? {
                let (idx_key, bytes) = row.map_err(|e| e.to_string())?;
                if idx_key > cursor.as_str() {
                    break;
                }
                let run = std::str::from_utf8(bytes).map_err(|e| e.to_string())?;
                if !run.starts_with(namespace) {
                    return Err("foreign maintenance index".into());
                }
                if background
                    .as_deref()
                    .is_some_and(|tracker| tracker.contains(run))
                {
                    continue;
                }
                candidates.push((Some(idx_key.to_owned()), run.to_owned()));
                if candidates.len() >= max_candidates {
                    break;
                }
            }
        }
    } else {
        for row in runs.prefix_iter(&txn, &prefix).map_err(|e| e.to_string())? {
            let (idx_key, bytes) = row.map_err(|e| e.to_string())?;
            if let Some(c) = cutoff
                && age_key_fence_at(&prefix, idx_key)? >= c
            {
                break;
            }
            let run = std::str::from_utf8(bytes).map_err(|e| e.to_string())?;
            if !run.starts_with(namespace) {
                return Err("foreign maintenance index".into());
            }
            if background
                .as_deref()
                .is_some_and(|tracker| tracker.contains(run))
            {
                continue;
            }
            candidates.push((use_cursor.then(|| idx_key.to_owned()), run.to_owned()));
            if candidates.len() >= max_candidates {
                break;
            }
        }
    }
    if use_cursor
        && candidates.is_empty()
        && let Some(tracker) = background.as_deref_mut()
    {
        tracker.last_scanned_detail_key = None;
    }
    let mut retrying_poison = false;
    if candidates.is_empty()
        && let Some(tracker) = background.as_deref_mut()
        && let Some(retry) = tracker.next_retry_if_due()
    {
        candidates.push((None, retry));
        retrying_poison = true;
    } else if !candidates.is_empty()
        && let Some(tracker) = background.as_deref_mut()
    {
        tracker.reset_idle_ticks();
    }
    let mut changed = 0;
    let mut budget = 256;
    let mut scratch = rkyv::util::AlignedVec::<16>::new();
    for (idx_key, run) in candidates {
        if budget == 0 {
            break;
        }
        if retrying_poison {
            let detail_missing = !is_prune
                && runs
                    .get(&txn, &format!("~detail:{run}"))
                    .map_err(|e| e.to_string())?
                    .is_none();
            if detail_missing {
                if let Some(tracker) = background.as_deref_mut() {
                    tracker.remove(&run);
                }
                continue;
            }
            match runs.get(&txn, &run).map_err(|e| e.to_string())? {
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
                .get(&txn, &run)
                .map_err(|e| RunFailure::Fatal(e.to_string()))?
                .map(|bytes| decode_summary(bytes).map_err(RunFailure::Poison))
                .transpose()?
                .unwrap_or_default();
            if !original.ordinary()
                || unresolved
                    .get(&txn, &run)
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
                .get(&txn, &fence_key)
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
                .prefix_iter(&txn, &run)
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
                            .prefix_iter(&txn, &run)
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
            let owned_deletes: Vec<String> = plan.deletes.into_iter().map(str::to_owned).collect();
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
            Err(RunFailure::Fatal(err)) => return Err(err),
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
                return Err(err);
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
            rows.delete(&mut txn, key).map_err(|e| e.to_string())?;
        }
        for key in &plan.markers {
            if let Some(db) = dedupe {
                db.delete(&mut txn, key).map_err(|e| e.to_string())?;
            }
        }
        budget -= plan.budget_used;
        if plan.remove_fence {
            rows.delete(&mut txn, &fence_key)
                .map_err(|e| e.to_string())?;
            remove_indexes(&mut txn, runs, namespace, &run, &original)?;
            runs.delete(&mut txn, &run).map_err(|e| e.to_string())?;
            unresolved
                .delete(&mut txn, &run)
                .map_err(|e| e.to_string())?;
            changed += 1;
            continue;
        }
        let summary_changed = !plan.remaining && !summary.compacted;
        if summary_changed {
            summary.compacted = true;
            let encoded =
                rkyv::to_bytes::<rkyv::rancor::Error>(&summary).map_err(|e| e.to_string())?;
            runs.put(&mut txn, &run, &encoded)
                .map_err(|e| e.to_string())?;
            put_summary_indexes(
                &mut txn,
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
    txn.commit().map_err(|e| e.to_string())?;
    Ok(changed)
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
            let mut txn = db.env.write_txn().unwrap();
            db.put_summary(&mut txn, &key, &RunSummary::default())
                .unwrap();
            txn.commit().unwrap();
        }
        assert_eq!(resolver.max_run_start_millis().unwrap(), 900);
        let mut txn = participant.env.write_txn().unwrap();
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
        let mut txn = resolver.env.write_txn().unwrap();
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
            let mut txn = store.env.write_txn().unwrap();
            store.meta.delete(&mut txn, &store.counter).unwrap();
            let db = store
                .env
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
    fn sha256_matches_nist_vectors_and_dedupe_key_stays_within_lmdb_limit() {
        let digest_hex = |s: &str| {
            let d = sha256(s.as_bytes());
            let mut out = String::with_capacity(64);
            for b in d {
                out.push(HEX_LOWER[(b >> 4) as usize] as char);
                out.push(HEX_LOWER[(b & 0x0f) as usize] as char);
            }
            out
        };
        assert_eq!(
            digest_hex(""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            digest_hex("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            digest_hex("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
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
        let mut txn = store.env.write_txn().unwrap();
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
            12,
            "effective runs_per_batch must be max across live owners"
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
                owner.env(),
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
                owner.env(),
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
}
