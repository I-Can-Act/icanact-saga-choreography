//! Shared ownership of heed's process-global, path-keyed environment cache.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};

use heed::{Env, EnvOpenOptions};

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

struct ActiveEnv {
    env: Env,
    canonical_path: PathBuf,
    map_size: usize,
    count: usize,
    tables: Option<SchemaTables>,
}

static OWNERS: LazyLock<Mutex<HashMap<EnvKey, ActiveEnv>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[derive(Debug)]
pub(crate) struct LmdbEnvOwner {
    id: EnvKey,
    #[allow(dead_code)]
    key: PathBuf,
    env: Option<Env>,
    tables: Option<SchemaTables>,
}

impl std::fmt::Debug for SchemaTables {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchemaTables").finish_non_exhaustive()
    }
}

const MIN_LMDB_MAP_SIZE_BYTES: usize = 8192;

fn validate_map_size(size: usize) -> Result<usize, String> {
    if size == 0 {
        return Err("LMDB map_size_bytes must be > 0".into());
    }
    if size < MIN_LMDB_MAP_SIZE_BYTES {
        return Err(format!(
            "LMDB map_size_bytes must be at least {MIN_LMDB_MAP_SIZE_BYTES} bytes (got {size})"
        ));
    }
    Ok(size)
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
        Self::acquire_inner(path, None, false)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e).into())
    }

    #[cfg(test)]
    pub(crate) fn acquire_with_map_size(path: &Path, map_size_bytes: usize) -> heed::Result<Self> {
        if map_size_bytes == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "LMDB map_size_bytes must be > 0",
            )
            .into());
        }
        Self::acquire_inner(path, Some(map_size_bytes), false)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e).into())
    }

    pub(crate) fn acquire_schema(path: &Path) -> Result<Self, String> {
        Self::acquire_inner(path, None, true)
    }

    pub(crate) fn acquire_schema_with_map_size(
        path: &Path,
        map_size_bytes: usize,
    ) -> Result<Self, String> {
        if map_size_bytes == 0 {
            return Err("LMDB map_size_bytes must be > 0".into());
        }
        Self::acquire_inner(path, Some(map_size_bytes), true)
    }

    fn acquire_inner(
        path: &Path,
        explicit_map_size: Option<usize>,
        init_schema: bool,
    ) -> Result<Self, String> {
        let validated_explicit_map_size = explicit_map_size.map(validate_map_size).transpose()?;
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
        let path_missing = !path.try_exists().map_err(|e| e.to_string())?;
        let pre_validated_default_size = if path_missing && validated_explicit_map_size.is_none() {
            Some(validate_map_size(
                map_size_bytes().map_err(|e| e.to_string())?,
            )?)
        } else {
            None
        };
        let pre_validated_max_readers = if path_missing {
            Some(max_readers_override().map_err(|e| e.to_string())?)
        } else {
            None
        };
        std::fs::create_dir_all(path).map_err(|e| e.to_string())?;
        let key = path.canonicalize().map_err(|e| e.to_string())?;
        let id = env_key_for_canonical(&key).map_err(|e| e.to_string())?;
        // Serialize open + schema/DBI initialization + registration with
        // last-owner release + prepare, so no opener can acquire an env between
        // its last release and closing, and no mdb_dbi_open runs concurrently
        // with active transactions on shared environments.
        let mut owners = OWNERS.lock().unwrap_or_else(|poison| poison.into_inner());
        if let Some(active) = owners.get_mut(&id) {
            if let Some(req) = validated_explicit_map_size
                && req != active.map_size
            {
                return Err(format!(
                    "shared LMDB path already open with map_size={} (requested {req})",
                    active.map_size
                ));
            }
            if init_schema && active.tables.is_none() {
                active.tables = Some(initialize_schema_tables(&active.env)?);
            }
            active.count += 1;
            return Ok(Self {
                id,
                key: active.canonical_path.clone(),
                env: Some(active.env.clone()),
                tables: active.tables,
            });
        }
        let map_size = match validated_explicit_map_size {
            Some(size) => size,
            None => match pre_validated_default_size {
                Some(size) => size,
                None => validate_map_size(map_size_bytes().map_err(|e| e.to_string())?)?,
            },
        };
        let max_readers = match pre_validated_max_readers {
            Some(readers) => readers,
            None => max_readers_override().map_err(|e| e.to_string())?,
        };
        let mut opts = EnvOpenOptions::new();
        opts.max_dbs(16).map_size(map_size);
        if let Some(readers) = max_readers {
            opts.max_readers(readers);
        }
        let env = unsafe { opts.open(&key) }.map_err(|e| e.to_string())?;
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
        owners.insert(
            id.clone(),
            ActiveEnv {
                env: env.clone(),
                canonical_path: key.clone(),
                map_size,
                count: 1,
                tables,
            },
        );
        Ok(Self {
            id,
            key,
            env: Some(env),
            tables,
        })
    }

    pub(crate) fn env(&self) -> &Env {
        self.env.as_ref().expect("live LMDB owner has an env")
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
        let mut owners = OWNERS.lock().unwrap_or_else(|poison| poison.into_inner());
        let active = owners
            .get_mut(&self.id)
            .ok_or_else(|| "LMDB environment owner is no longer active".to_string())?;
        if active.tables.is_none() {
            active.tables = Some(initialize_schema_tables(&active.env)?);
        }
        let tables = active.tables.unwrap();
        self.tables = Some(tables);
        Ok(tables)
    }
}

fn release(owners: &mut HashMap<EnvKey, ActiveEnv>, id: &EnvKey) -> bool {
    let Some(active) = owners.get_mut(id) else {
        return false;
    };
    if active.count > 1 {
        active.count -= 1;
        false
    } else {
        owners.remove(id);
        true
    }
}

impl Drop for LmdbEnvOwner {
    fn drop(&mut self) {
        let mut owners = OWNERS.lock().unwrap_or_else(|poison| poison.into_inner());
        let env = self.env.take();
        if release(&mut owners, &self.id) {
            // The owner must outlive all other env handles in its struct. Keep
            // the lock until prepare drops the final env; never wait here.
            // External heed users can have prepared this path already, so Drop
            // must absorb prepare_for_closing's panic in that case.
            if let Some(env) = env {
                close_env_safely(env);
            }
        } else {
            drop(env);
        }
    }
}

/// Every production opener uses the same options; malformed overrides fail closed.
fn parse_map_size(raw: Option<&str>) -> std::io::Result<usize> {
    match raw {
        None => Ok(1024 * 1024 * 1024),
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
        Some(raw) => raw
            .parse::<u32>()
            .ok()
            .filter(|readers| *readers > 0)
            .map(Some)
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "SAGA_LMDB_MAX_READERS must be a positive u32",
                )
            }),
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
/// Called under `OWNERS` lock on initial open so all 8 DBI handles are published
/// into `MDB_env` before any transaction runs on another thread.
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

use crate::journal::{RunKey, RunSummary};
use heed::Database;
use heed::types::{Bytes, Str};

pub(crate) fn hex(value: &str) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(value.len() * 2);
    for byte in value.as_bytes() {
        write!(out, "{byte:02x}").unwrap();
    }
    out
}
pub(crate) fn run_key(namespace: &str, key: &RunKey) -> Result<String, String> {
    let out = format!("{namespace}{:020}:{}:{:020}:", key.0, hex(&key.1), key.2);
    if out.len() + 64 > 511 {
        return Err("run identity exceeds LMDB key capacity".into());
    }
    Ok(out)
}
fn parse_u64_fixed_20(raw: &str, label: &str) -> Result<u64, String> {
    if raw.len() != 20 || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid 20-digit {label}"));
    }
    raw.parse::<u64>().map_err(|e| e.to_string())
}

pub(crate) fn parse_run(namespace: &str, key: &str) -> Result<RunKey, String> {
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
pub(crate) fn decode_rkyv<T>(bytes: &[u8]) -> Result<T, String>
where
    T: rkyv::Archive,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>
        + rkyv::Deserialize<T, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
{
    let mut aligned = rkyv::util::AlignedVec::<16>::new();
    aligned.extend_from_slice(bytes);
    rkyv::from_bytes::<T, rkyv::rancor::Error>(&aligned).map_err(|e| e.to_string())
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
    pub fn open(mut owner: LmdbEnvOwner, kind: &str, namespace: String) -> Result<Self, String> {
        let tables = owner.ensure_schema_tables()?;
        let env = owner.env();
        let counter = format!("{kind}:{namespace}next_sequence");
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
        let fast = {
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
                    meta.put(&mut txn, &format!("{counter}:last_allocated"), "0")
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
            _owner: owner,
        })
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
        let guard_key = format!("{}:last_allocated", self.counter);
        let last = self
            .meta
            .get(txn, &guard_key)
            .map_err(|e| e.to_string())?
            .ok_or("sequence guard is missing")?
            .parse::<u64>()
            .map_err(|e| e.to_string())?;
        if start <= last {
            return Err("sequence already allocated".into());
        }
        if count > 0 {
            self.meta
                .put(txn, &guard_key, &(next - 1).to_string())
                .map_err(|e| e.to_string())?;
        }
        self.meta
            .put(txn, &self.counter, &next.to_string())
            .map_err(|e| e.to_string())?;
        Ok(start)
    }
    pub fn summary(&self, txn: &heed::RoTxn<'_>, key: &str) -> Result<RunSummary, String> {
        self.runs
            .get(txn, key)
            .map_err(|e| e.to_string())?
            .map(decode_summary)
            .transpose()
            .map(|s| s.unwrap_or_default())
    }
    fn age_key(&self, run: &str, at: u64) -> Result<String, String> {
        let identity = run
            .strip_prefix(&self.namespace)
            .ok_or("foreign run namespace")?;
        Ok(format!("~age:{}{at:020}:{identity}", self.namespace))
    }
    fn remove_indexes(
        &self,
        txn: &mut heed::RwTxn<'_>,
        run: &str,
        summary: &RunSummary,
    ) -> Result<(), String> {
        if summary.ordinary() {
            self.runs
                .delete(txn, &self.age_key(run, summary.fence_at)?)
                .map_err(|e| e.to_string())?;
            self.runs
                .delete(txn, &format!("~detail:{run}"))
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }
    pub fn remove_summary(&self, txn: &mut heed::RwTxn<'_>, run: &str) -> Result<(), String> {
        self.remove_indexes(txn, run, &self.summary(txn, run)?)?;
        self.runs.delete(txn, run).map_err(|e| e.to_string())?;
        self.unresolved
            .delete(txn, run)
            .map_err(|e| e.to_string())?;
        Ok(())
    }
    pub fn put_summary(
        &self,
        txn: &mut heed::RwTxn<'_>,
        key: &str,
        summary: &RunSummary,
    ) -> Result<(), String> {
        let token = run_start_millis(key)?;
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
        self.remove_indexes(txn, key, &self.summary(txn, key)?)?;
        let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(summary).map_err(|e| e.to_string())?;
        self.runs
            .put(txn, key, &encoded)
            .map_err(|e| e.to_string())?;
        if summary.ordinary() {
            self.unresolved
                .delete(txn, key)
                .map_err(|e| e.to_string())?;
            self.runs
                .put(txn, &self.age_key(key, summary.fence_at)?, key.as_bytes())
                .map_err(|e| e.to_string())?;
            if !summary.compacted {
                self.runs
                    .put(txn, &format!("~detail:{key}"), key.as_bytes())
                    .map_err(|e| e.to_string())?;
            }
        } else {
            self.unresolved
                .put(txn, key, &[])
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }
    pub fn put_row(
        &self,
        txn: &mut heed::RwTxn<'_>,
        run: &str,
        sequence: u64,
        bytes: &[u8],
        phase: u8,
        at: u64,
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
        self.rows.put(txn, &key, bytes).map_err(|e| e.to_string())?;
        let mut summary = self.summary(txn, run)?;
        summary.observe(phase, sequence, at);
        self.put_summary(txn, run, &summary)
    }
    pub fn maintain(
        &self,
        cutoff: Option<u64>,
        limit: usize,
        keep: impl Fn(&str, &[u8], &RunSummary) -> Result<bool, String>,
        dedupe: Option<Database<Str, Bytes>>,
    ) -> Result<usize, String> {
        if limit == 0 {
            return Ok(0);
        }
        let mut txn = self.env.write_txn().map_err(|e| e.to_string())?;
        let mut selected = Vec::new();
        let prefix = format!(
            "~{}:{}",
            if cutoff.is_some() { "age" } else { "detail" },
            self.namespace
        );
        // Secondary keys inside the runs table avoid scanning active histories
        // or already compacted summaries under the writer lock.
        for row in self
            .runs
            .prefix_iter(&txn, &prefix)
            .map_err(|e| e.to_string())?
            .take(limit.min(256))
        {
            let (_, bytes) = row.map_err(|e| e.to_string())?;
            let run = std::str::from_utf8(bytes).map_err(|e| e.to_string())?;
            if !run.starts_with(&self.namespace) {
                return Err("foreign maintenance index".into());
            }
            let summary = self.summary(&txn, run)?;
            if !summary.ordinary()
                || self
                    .unresolved
                    .get(&txn, run)
                    .map_err(|e| e.to_string())?
                    .is_some()
            {
                return Err("maintenance index references protected run".into());
            }
            if cutoff.is_some_and(|c| summary.fence_at >= c) {
                break;
            }
            selected.push((run.to_owned(), summary));
        }
        let mut changed = 0;
        let mut budget = 256;
        for (run, mut summary) in selected {
            if budget == 0 {
                break;
            }
            let fence_key = format!(
                "{run}{:020}",
                summary.fence.ok_or("ordinary run missing fence")?
            );
            if self
                .rows
                .get(&txn, &fence_key)
                .map_err(|e| e.to_string())?
                .is_none()
            {
                return Err("ordinary run terminal fence is missing".into());
            }
            // Hold back the first deletable row during detail compaction until the
            // final batch so multi-batch compaction never orphans later execution
            // rows without the leading ParticipantRunRecorded header.
            let mut first_deletable = None;
            let mut deletes = Vec::new();
            let mut remaining = false;
            for row in self
                .rows
                .prefix_iter(&txn, &run)
                .map_err(|e| e.to_string())?
            {
                let (key, bytes) = row.map_err(|e| e.to_string())?;
                if key == fence_key || (cutoff.is_none() && keep(key, bytes, &summary)?) {
                    continue;
                }
                if cutoff.is_none() && first_deletable.is_none() {
                    first_deletable = Some(key.to_owned());
                    continue;
                }
                if deletes.len() == budget {
                    remaining = true;
                    break;
                }
                deletes.push(key.to_owned());
            }
            if !remaining && let Some(first) = first_deletable {
                if deletes.len() < budget {
                    deletes.push(first);
                } else {
                    remaining = true;
                }
            }
            for key in &deletes {
                self.rows.delete(&mut txn, key).map_err(|e| e.to_string())?;
            }
            budget -= deletes.len();
            let mut marker_progress = false;
            if cutoff.is_some() && !remaining && budget > 0 {
                // Delete run-scoped markers in the same bounded transaction.
                // If marker count exhausts the budget, retain the fence until
                // a later call has removed the remaining markers.
                let mut markers = Vec::new();
                let mut markers_remain = false;
                if let Some(db) = dedupe {
                    for row in db.prefix_iter(&txn, &run).map_err(|e| e.to_string())? {
                        let (key, _) = row.map_err(|e| e.to_string())?;
                        if markers.len() == budget {
                            markers_remain = true;
                            break;
                        }
                        markers.push(key.to_owned());
                    }
                    for key in &markers {
                        db.delete(&mut txn, key).map_err(|e| e.to_string())?;
                    }
                }
                budget -= markers.len();
                if !markers_remain && budget > 0 {
                    self.rows
                        .delete(&mut txn, &fence_key)
                        .map_err(|e| e.to_string())?;
                    self.remove_summary(&mut txn, &run)?;
                    budget -= 1;
                    changed += 1;
                    continue;
                }
                marker_progress = !markers.is_empty();
            }
            let summary_changed = !remaining && !summary.compacted;
            if !remaining {
                summary.compacted = true;
            }
            self.put_summary(&mut txn, &run, &summary)?;
            if !deletes.is_empty() || summary_changed || marker_progress {
                changed += 1;
            }
        }
        txn.commit().map_err(|e| e.to_string())?;
        Ok(changed)
    }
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
            .append(
                c.saga_id,
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: c.saga_type,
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
            assert!(LmdbTerminalResolverJournal::open(dir.path()).is_err());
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
}
