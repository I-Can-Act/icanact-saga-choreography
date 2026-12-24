use std::sync::Mutex;

use crate::journal::{MemoryRuns, RowDisposition, RunSummary, context_key};
use crate::{SagaChoreographyEvent, SagaId};

#[derive(Clone, Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct TerminalResolverJournalEntry {
    pub sequence: u64,
    pub event: SagaChoreographyEvent,
}

#[derive(Debug, thiserror::Error)]
pub enum TerminalResolverJournalError {
    #[error("terminal resolver journal storage error: {0}")]
    Storage(Box<str>),
    #[error("terminal resolver journal sequence space exhausted")]
    SequenceExhausted,
}

/// Durable authority for one resolver's run admission and recovery.
///
/// Every method without a default is required: admission, eviction and recovery
/// rely on all of them, so an incomplete journal must not compile.
pub trait TerminalResolverJournal: Send + Sync + 'static {
    /// Monotonic run-token high water, independent of replay retention.
    fn max_run_start_millis(&self) -> Result<u64, TerminalResolverJournalError>;
    fn append(&self, event: SagaChoreographyEvent) -> Result<u64, TerminalResolverJournalError>;
    fn read_all(&self) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError>;
    fn read_saga(
        &self,
        saga_id: SagaId,
    ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        self.read_saga_bounded(saga_id, usize::MAX)
    }
    /// Every retained row of one saga id in sequence order. More than
    /// `max_entries` rows is an error, never a truncated history.
    fn read_saga_bounded(
        &self,
        saga_id: SagaId,
        max_entries: usize,
    ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError>;
    /// Every retained row of one `(saga_type, saga_id)` in sequence order. More
    /// than `max_entries` rows is an error, never a truncated history.
    fn read_saga_for_type_bounded(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        max_entries: usize,
    ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        let rows = self.read_saga_bounded(saga_id, max_entries)?;
        Ok(rows
            .into_iter()
            .filter(|entry| entry.event.context().saga_type.as_ref() == saga_type)
            .collect())
    }
    /// Streams unresolved/quarantined evidence without loading resolved runs.
    /// Visitors must not reenter any read, write, or `open()` method on the same
    /// journal or LMDB environment on the calling thread.
    fn visit_unresolved_runs(
        &self,
        visitor: &mut dyn FnMut(
            &TerminalResolverJournalEntry,
        ) -> Result<(), TerminalResolverJournalError>,
    ) -> Result<(), TerminalResolverJournalError>;
    /// Streams unresolved/quarantined evidence for one `saga_type` without
    /// loading resolved runs or unrelated workflow types. Visitors must not
    /// reenter any read, write, or `open()` method on the same journal or LMDB
    /// environment on the calling thread.
    fn visit_unresolved_runs_for_saga_type(
        &self,
        saga_type: &str,
        visitor: &mut dyn FnMut(
            &TerminalResolverJournalEntry,
        ) -> Result<(), TerminalResolverJournalError>,
    ) -> Result<(), TerminalResolverJournalError> {
        self.visit_unresolved_runs(&mut |entry| {
            if entry.event.context().saga_type.as_ref() == saga_type {
                visitor(entry)?;
            }
            Ok(())
        })
    }
    /// At most 256 runs and 256 detail deletions in a write transaction.
    /// Failed-run effect fingerprints and the first terminal fence survive.
    fn compact_terminal_detail_batched(
        &self,
        batch_limit: usize,
    ) -> Result<usize, TerminalResolverJournalError>;
    /// Compatibility entry point. Each iteration commits a bounded batch.
    fn compact_terminal_detail(&self) -> Result<usize, TerminalResolverJournalError> {
        let mut total = 0;
        loop {
            let changed = self.compact_terminal_detail_batched(256)?;
            total += changed;
            if changed == 0 {
                return Ok(total);
            }
        }
    }
    /// Explicitly ends replay protection for ordinary runs older than cutoff.
    fn prune_resolved_before(
        &self,
        cutoff_millis: u64,
        batch_limit: usize,
    ) -> Result<usize, TerminalResolverJournalError>;
    /// Physical storage environment and namespace identity, when backed by a
    /// shared directory/environment, so [`crate::SagaChoreographyBus`] can refuse
    /// distinct handles targeting the same durable namespace across saga types.
    #[doc(hidden)]
    fn storage_namespace_id(&self) -> Option<(Box<str>, Box<str>)> {
        None
    }
}

impl<T: TerminalResolverJournal + ?Sized> TerminalResolverJournal for std::sync::Arc<T> {
    fn max_run_start_millis(&self) -> Result<u64, TerminalResolverJournalError> {
        (**self).max_run_start_millis()
    }
    fn append(&self, event: SagaChoreographyEvent) -> Result<u64, TerminalResolverJournalError> {
        (**self).append(event)
    }
    fn read_all(&self) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        (**self).read_all()
    }
    fn read_saga(
        &self,
        saga_id: SagaId,
    ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        (**self).read_saga(saga_id)
    }
    fn read_saga_bounded(
        &self,
        saga_id: SagaId,
        max_entries: usize,
    ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        (**self).read_saga_bounded(saga_id, max_entries)
    }
    fn read_saga_for_type_bounded(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        max_entries: usize,
    ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        (**self).read_saga_for_type_bounded(saga_type, saga_id, max_entries)
    }
    fn visit_unresolved_runs(
        &self,
        visitor: &mut dyn FnMut(
            &TerminalResolverJournalEntry,
        ) -> Result<(), TerminalResolverJournalError>,
    ) -> Result<(), TerminalResolverJournalError> {
        (**self).visit_unresolved_runs(visitor)
    }
    fn visit_unresolved_runs_for_saga_type(
        &self,
        saga_type: &str,
        visitor: &mut dyn FnMut(
            &TerminalResolverJournalEntry,
        ) -> Result<(), TerminalResolverJournalError>,
    ) -> Result<(), TerminalResolverJournalError> {
        (**self).visit_unresolved_runs_for_saga_type(saga_type, visitor)
    }
    fn compact_terminal_detail_batched(
        &self,
        batch_limit: usize,
    ) -> Result<usize, TerminalResolverJournalError> {
        (**self).compact_terminal_detail_batched(batch_limit)
    }
    fn compact_terminal_detail(&self) -> Result<usize, TerminalResolverJournalError> {
        (**self).compact_terminal_detail()
    }
    fn prune_resolved_before(
        &self,
        cutoff_millis: u64,
        batch_limit: usize,
    ) -> Result<usize, TerminalResolverJournalError> {
        (**self).prune_resolved_before(cutoff_millis, batch_limit)
    }
    fn storage_namespace_id(&self) -> Option<(Box<str>, Box<str>)> {
        (**self).storage_namespace_id()
    }
}

fn phase(event: &SagaChoreographyEvent) -> u8 {
    match event {
        SagaChoreographyEvent::SagaCompleted { .. } => 1,
        SagaChoreographyEvent::SagaFailed { .. } => 2,
        SagaChoreographyEvent::SagaQuarantined { .. } => 3,
        _ => 0,
    }
}
fn keep_effect(entry: &TerminalResolverJournalEntry, summary: &RunSummary) -> bool {
    summary.phase == 2
        && matches!(
            entry.event,
            SagaChoreographyEvent::StepCompleted {
                compensation_available,
                has_declared_effect,
                ..
            } if compensation_available || has_declared_effect
        )
        || (summary.phase == 2 && matches!(entry.event, SagaChoreographyEvent::StepAccepted { .. }))
}
fn storage(error: impl std::fmt::Display) -> TerminalResolverJournalError {
    TerminalResolverJournalError::Storage(error.to_string().into())
}

pub struct InMemoryTerminalResolverJournal {
    state: Mutex<MemoryRuns<TerminalResolverJournalEntry>>,
}
impl Default for InMemoryTerminalResolverJournal {
    fn default() -> Self {
        Self::with_capacity(4096, 4096)
    }
}
impl InMemoryTerminalResolverJournal {
    pub fn with_capacity(terminal_capacity: usize, protected_capacity: usize) -> Self {
        Self {
            state: Mutex::new(MemoryRuns::new(terminal_capacity, protected_capacity)),
        }
    }
    fn state(
        &self,
    ) -> Result<
        std::sync::MutexGuard<'_, MemoryRuns<TerminalResolverJournalEntry>>,
        TerminalResolverJournalError,
    > {
        self.state
            .lock()
            .map_err(|_| storage("in-memory resolver journal lock poisoned"))
    }
}
impl TerminalResolverJournal for InMemoryTerminalResolverJournal {
    fn max_run_start_millis(&self) -> Result<u64, TerminalResolverJournalError> {
        Ok(self.state()?.max_run_start_millis)
    }

    fn append(&self, event: SagaChoreographyEvent) -> Result<u64, TerminalResolverJournalError> {
        let mut state = self.state()?;
        let key = context_key(event.context());
        let kind = phase(&event);
        state.check_new_with_phase(&key, kind).map_err(storage)?;
        let sequence = state.next;
        let next = sequence
            .checked_add(1)
            .ok_or(TerminalResolverJournalError::SequenceExhausted)?;
        let at = event.context().event_timestamp_millis;
        state.insert(
            key,
            sequence,
            TerminalResolverJournalEntry { sequence, event },
            kind,
            at,
        );
        state.next = next;
        Ok(sequence)
    }
    fn read_saga_bounded(
        &self,
        saga_id: SagaId,
        max_entries: usize,
    ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        let state = self.state()?;
        let keys = state.by_saga.get(&saga_id.get());
        if keys
            .into_iter()
            .flatten()
            .map(|k| state.runs[k].rows.len())
            .sum::<usize>()
            > max_entries
        {
            return Err(storage("per-saga lookup capacity exceeded"));
        }
        let mut rows: Vec<_> = keys
            .into_iter()
            .flatten()
            .flat_map(|key| state.runs[key].rows.values().cloned())
            .collect();
        rows.sort_by_key(|e| e.sequence);
        Ok(rows)
    }
    fn read_saga_for_type_bounded(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        max_entries: usize,
    ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        let state = self.state()?;
        let keys: Vec<_> = state
            .by_saga
            .get(&saga_id.get())
            .into_iter()
            .flatten()
            .filter(|k| k.1.as_ref() == saga_type)
            .collect();
        if keys
            .iter()
            .map(|k| state.runs[*k].rows.len())
            .sum::<usize>()
            > max_entries
        {
            return Err(storage("per-saga lookup capacity exceeded"));
        }
        let mut rows: Vec<_> = keys
            .into_iter()
            .flat_map(|key| state.runs[key].rows.values().cloned())
            .collect();
        rows.sort_by_key(|e| e.sequence);
        Ok(rows)
    }
    fn read_all(&self) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        let mut rows: Vec<_> = self
            .state()?
            .runs
            .values()
            .flat_map(|r| r.rows.values().cloned())
            .collect();
        rows.sort_by_key(|e| e.sequence);
        Ok(rows)
    }
    fn visit_unresolved_runs(
        &self,
        visitor: &mut dyn FnMut(
            &TerminalResolverJournalEntry,
        ) -> Result<(), TerminalResolverJournalError>,
    ) -> Result<(), TerminalResolverJournalError> {
        let state = self.state()?;
        for key in &state.unresolved {
            for entry in state.runs[key].rows.values() {
                visitor(entry)?;
            }
        }
        Ok(())
    }
    fn visit_unresolved_runs_for_saga_type(
        &self,
        saga_type: &str,
        visitor: &mut dyn FnMut(
            &TerminalResolverJournalEntry,
        ) -> Result<(), TerminalResolverJournalError>,
    ) -> Result<(), TerminalResolverJournalError> {
        let state = self.state()?;
        for key in state
            .unresolved
            .iter()
            .filter(|k| k.1.as_ref() == saga_type)
        {
            for entry in state.runs[key].rows.values() {
                visitor(entry)?;
            }
        }
        Ok(())
    }
    fn compact_terminal_detail_batched(
        &self,
        batch_limit: usize,
    ) -> Result<usize, TerminalResolverJournalError> {
        Ok(self.state()?.maintain(None, batch_limit, |e, s| {
            if keep_effect(e, s) {
                RowDisposition::Keep
            } else {
                RowDisposition::Delete
            }
        }))
    }
    fn prune_resolved_before(
        &self,
        cutoff_millis: u64,
        batch_limit: usize,
    ) -> Result<usize, TerminalResolverJournalError> {
        Ok(self
            .state()?
            .maintain(Some(cutoff_millis), batch_limit, |_, _| {
                RowDisposition::Delete
            }))
    }
}

#[cfg(feature = "lmdb")]
pub mod lmdb {
    use super::*;
    use crate::lmdb_owner::{
        IndexedStore, LmdbEnvOwner, decode_rkyv, hex, parse_row_key, parse_saga_id, run_key,
        run_key_matches, saga_type_matches, validate_rkyv,
    };
    pub use crate::lmdb_owner::{LmdbMaintenanceConfig, LmdbOpenOptions};
    use std::path::Path;

    fn saga_type_namespace(saga_type: &str) -> Result<String, TerminalResolverJournalError> {
        if saga_type.is_empty() || saga_type.len() > 100 {
            return Err(storage("invalid saga type namespace"));
        }
        Ok(format!("rt:{}:", hex(saga_type)))
    }

    #[derive(Debug)]
    pub struct LmdbTerminalResolverJournal {
        db: IndexedStore,
        expected_saga_type: Option<Box<str>>,
    }
    impl LmdbTerminalResolverJournal {
        pub fn open(path: &Path) -> Result<Self, TerminalResolverJournalError> {
            let owner = LmdbEnvOwner::acquire_schema(path).map_err(storage)?;
            Self::with_owner(owner, "r:".into(), None, None)
        }
        pub fn open_with_map_size(
            path: &Path,
            map_size_bytes: usize,
        ) -> Result<Self, TerminalResolverJournalError> {
            let owner = LmdbEnvOwner::acquire_schema_with_map_size(path, map_size_bytes)
                .map_err(storage)?;
            Self::with_owner(owner, "r:".into(), None, None)
        }
        pub fn open_with_options(
            path: &Path,
            options: LmdbOpenOptions,
        ) -> Result<Self, TerminalResolverJournalError> {
            let owner =
                LmdbEnvOwner::acquire_schema_with_options(path, &options).map_err(storage)?;
            Self::with_owner(owner, "r:".into(), None, options.maintenance)
        }
        pub fn open_for_saga_type(
            path: &Path,
            saga_type: &str,
        ) -> Result<Self, TerminalResolverJournalError> {
            let namespace = saga_type_namespace(saga_type)?;
            let owner = LmdbEnvOwner::acquire_schema(path).map_err(storage)?;
            Self::with_owner(owner, namespace, Some(saga_type.into()), None)
        }
        pub fn open_for_saga_type_with_map_size(
            path: &Path,
            saga_type: &str,
            map_size_bytes: usize,
        ) -> Result<Self, TerminalResolverJournalError> {
            let namespace = saga_type_namespace(saga_type)?;
            let owner = LmdbEnvOwner::acquire_schema_with_map_size(path, map_size_bytes)
                .map_err(storage)?;
            Self::with_owner(owner, namespace, Some(saga_type.into()), None)
        }
        pub fn open_for_saga_type_with_options(
            path: &Path,
            saga_type: &str,
            options: LmdbOpenOptions,
        ) -> Result<Self, TerminalResolverJournalError> {
            let namespace = saga_type_namespace(saga_type)?;
            let owner =
                LmdbEnvOwner::acquire_schema_with_options(path, &options).map_err(storage)?;
            Self::with_owner(
                owner,
                namespace,
                Some(saga_type.into()),
                options.maintenance,
            )
        }
        fn with_owner(
            owner: LmdbEnvOwner,
            namespace: String,
            expected_saga_type: Option<Box<str>>,
            maintenance: Option<LmdbMaintenanceConfig>,
        ) -> Result<Self, TerminalResolverJournalError> {
            let expected_check = expected_saga_type.clone();
            let mut db =
                IndexedStore::open_with_check(owner, "resolver", namespace, |txn, tables| {
                    if let Some(expected) = &expected_check {
                        let r_type_key = format!("resolver:r_type:{}", hex(expected));
                        if tables
                            .meta
                            .get(txn, &r_type_key)
                            .map_err(|e| e.to_string())?
                            .is_some()
                        {
                            return Err(format!(
                                "cannot open saga-type-scoped resolver journal for saga_type={expected}: unscoped \"r:\" history already exists"
                            ));
                        }
                        for row in tables
                            .resolver_runs
                            .prefix_iter(txn, "r:")
                            .map_err(|e| e.to_string())?
                        {
                            let (key, _) = row.map_err(|e| e.to_string())?;
                            if saga_type_matches("r:", key, expected)? {
                                return Err(format!(
                                    "cannot open saga-type-scoped resolver journal for saga_type={expected}: unscoped \"r:\" history already exists"
                                ));
                            }
                        }
                    } else if tables
                        .resolver_runs
                        .prefix_iter(txn, "rt:")
                        .map_err(|e| e.to_string())?
                        .next()
                        .is_some()
                        || tables
                            .meta
                            .prefix_iter(txn, "resolver:rt:")
                            .map_err(|e| e.to_string())?
                            .next()
                            .is_some()
                    {
                        return Err(
                            "cannot open unscoped resolver journal: saga-type-scoped \"rt:\" history already exists"
                                .into(),
                        );
                    }
                    Ok(())
                })
                .map_err(storage)?;
            if let Some(config) = maintenance {
                let ns = db.namespace.clone();
                db.register_maintenance(
                    &config,
                    move |key, bytes, summary| {
                        decide_resolver_compaction_row(&ns, key, bytes, summary)
                    },
                    false,
                )
                .map_err(storage)?;
            }
            Ok(Self {
                db,
                expected_saga_type,
            })
        }
        #[cfg(test)]
        pub(super) fn seed_next_sequence_for_test(&self, value: u64) {
            let mut txn = self.db.env.write_txn().unwrap();
            self.db
                .meta
                .put(&mut txn, &self.db.counter, &value.to_string())
                .unwrap();
            txn.commit().unwrap();
        }
        #[cfg(test)]
        pub(super) fn next_sequence_for_test(&self) -> String {
            let txn = self.db.env.read_txn().unwrap();
            self.db
                .meta
                .get(&txn, &self.db.counter)
                .unwrap()
                .unwrap()
                .to_owned()
        }
        #[cfg(test)]
        pub(super) fn raw_rows_for_test(&self) -> Vec<(String, Vec<u8>)> {
            let txn = self.db.env.read_txn().unwrap();
            self.db
                .rows
                .prefix_iter(&txn, &self.db.namespace)
                .unwrap()
                .map(|r| {
                    let (k, v) = r.unwrap();
                    (k.to_owned(), v.to_vec())
                })
                .collect()
        }
    }
    impl TerminalResolverJournal for LmdbTerminalResolverJournal {
        fn max_run_start_millis(&self) -> Result<u64, TerminalResolverJournalError> {
            self.db.max_run_start_millis().map_err(storage)
        }

        fn append(
            &self,
            event: SagaChoreographyEvent,
        ) -> Result<u64, TerminalResolverJournalError> {
            if let Some(expected) = &self.expected_saga_type
                && event.context().saga_type.as_ref() != expected.as_ref()
            {
                return Err(storage(format!(
                    "event saga_type={} does not match journal saga_type={expected}",
                    event.context().saga_type
                )));
            }
            let mut txn = self.db.env.write_txn().map_err(storage)?;
            if self.expected_saga_type.is_none() {
                let saga_type = event.context().saga_type.as_ref();
                let type_hex = hex(saga_type);
                let rt_counter = format!("resolver:rt:{type_hex}:next_sequence");
                if self
                    .db
                    .meta
                    .get(&txn, &rt_counter)
                    .map_err(storage)?
                    .is_some()
                {
                    return Err(storage(format!(
                        "cannot append saga_type={saga_type} to unscoped \"r:\" resolver journal: saga-type-scoped \"rt:\" history already exists"
                    )));
                }
                self.db
                    .meta
                    .put(&mut txn, &format!("resolver:r_type:{type_hex}"), "1")
                    .map_err(storage)?;
            }
            let key =
                run_key(&self.db.namespace, &context_key(event.context())).map_err(storage)?;
            let sequence = self.db.next(&mut txn, 1).map_err(|e| {
                if e == "sequence space exhausted" {
                    TerminalResolverJournalError::SequenceExhausted
                } else {
                    storage(e)
                }
            })?;
            let kind = phase(&event);
            let at = event.context().event_timestamp_millis;
            let entry = TerminalResolverJournalEntry { sequence, event };
            let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&entry).map_err(storage)?;
            self.db
                .put_row(&mut txn, &key, sequence, &bytes, kind, at)
                .map_err(storage)?;
            txn.commit().map_err(storage)?;
            Ok(sequence)
        }
        fn read_saga_bounded(
            &self,
            saga_id: SagaId,
            max_entries: usize,
        ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
            let txn = self.db.env.read_txn().map_err(storage)?;
            let prefix = self.db.saga_prefix(saga_id.get());
            let mut rows = Vec::new();
            for row in self.db.rows.prefix_iter(&txn, &prefix).map_err(storage)? {
                let (key, bytes) = row.map_err(storage)?;
                if rows.len() == max_entries {
                    return Err(storage("per-saga lookup capacity exceeded"));
                }
                rows.push(decode_indexed_entry(&self.db.namespace, key, bytes)?);
            }
            rows.sort_by_key(|e| e.sequence);
            Ok(rows)
        }
        fn read_saga_for_type_bounded(
            &self,
            saga_type: &str,
            saga_id: SagaId,
            max_entries: usize,
        ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
            let txn = self.db.env.read_txn().map_err(storage)?;
            let prefix = self.db.saga_type_prefix(saga_type, saga_id.get());
            let mut rows = Vec::new();
            for row in self.db.rows.prefix_iter(&txn, &prefix).map_err(storage)? {
                let (key, bytes) = row.map_err(storage)?;
                if rows.len() == max_entries {
                    return Err(storage("per-saga lookup capacity exceeded"));
                }
                rows.push(decode_indexed_entry(&self.db.namespace, key, bytes)?);
            }
            rows.sort_by_key(|e| e.sequence);
            Ok(rows)
        }
        fn read_all(
            &self,
        ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
            let txn = self.db.env.read_txn().map_err(storage)?;
            let mut rows = Vec::new();
            for row in self
                .db
                .rows
                .prefix_iter(&txn, &self.db.namespace)
                .map_err(storage)?
            {
                let (key, bytes) = row.map_err(storage)?;
                rows.push(decode_indexed_entry(&self.db.namespace, key, bytes)?);
            }
            rows.sort_by_key(|e| e.sequence);
            Ok(rows)
        }
        fn visit_unresolved_runs(
            &self,
            visitor: &mut dyn FnMut(
                &TerminalResolverJournalEntry,
            ) -> Result<(), TerminalResolverJournalError>,
        ) -> Result<(), TerminalResolverJournalError> {
            let txn = self.db.env.read_txn().map_err(storage)?;
            for run in self
                .db
                .unresolved
                .prefix_iter(&txn, &self.db.namespace)
                .map_err(storage)?
            {
                let (key, _) = run.map_err(storage)?;
                parse_saga_id(&self.db.namespace, key).map_err(storage)?;
                for row in self.db.rows.prefix_iter(&txn, key).map_err(storage)? {
                    let (row_key, bytes) = row.map_err(storage)?;
                    visitor(&decode_indexed_entry(&self.db.namespace, row_key, bytes)?)?;
                }
            }
            Ok(())
        }
        fn visit_unresolved_runs_for_saga_type(
            &self,
            saga_type: &str,
            visitor: &mut dyn FnMut(
                &TerminalResolverJournalEntry,
            ) -> Result<(), TerminalResolverJournalError>,
        ) -> Result<(), TerminalResolverJournalError> {
            let txn = self.db.env.read_txn().map_err(storage)?;
            for run in self
                .db
                .unresolved
                .prefix_iter(&txn, &self.db.namespace)
                .map_err(storage)?
            {
                let (key, _) = run.map_err(storage)?;
                if !saga_type_matches(&self.db.namespace, key, saga_type).map_err(storage)? {
                    continue;
                }
                for row in self.db.rows.prefix_iter(&txn, key).map_err(storage)? {
                    let (row_key, bytes) = row.map_err(storage)?;
                    visitor(&decode_indexed_entry(&self.db.namespace, row_key, bytes)?)?;
                }
            }
            Ok(())
        }
        fn compact_terminal_detail_batched(
            &self,
            batch_limit: usize,
        ) -> Result<usize, TerminalResolverJournalError> {
            self.db
                .maintain(
                    None,
                    batch_limit,
                    |key, bytes, summary| {
                        decide_resolver_compaction_row(&self.db.namespace, key, bytes, summary)
                    },
                    None,
                )
                .map_err(storage)
        }
        fn prune_resolved_before(
            &self,
            cutoff_millis: u64,
            batch_limit: usize,
        ) -> Result<usize, TerminalResolverJournalError> {
            self.db
                .maintain(
                    Some(cutoff_millis),
                    batch_limit,
                    |_, _, _| Ok(RowDisposition::Delete),
                    None,
                )
                .map_err(storage)
        }
        fn storage_namespace_id(&self) -> Option<(Box<str>, Box<str>)> {
            Some((
                self.db.env_identity_token().into_boxed_str(),
                self.db.namespace.clone().into_boxed_str(),
            ))
        }
    }
    fn decide_resolver_compaction_row(
        namespace: &str,
        key: &str,
        bytes: &[u8],
        summary: &RunSummary,
    ) -> Result<RowDisposition, String> {
        if summary.phase != 2 {
            let (run_prefix, _) = parse_row_key(key)?;
            let _ = parse_saga_id(namespace, run_prefix)?;
            validate_rkyv::<TerminalResolverJournalEntry>(bytes)?;
            return Ok(RowDisposition::Delete);
        }
        let entry = decode_indexed_entry(namespace, key, bytes).map_err(|e| e.to_string())?;
        Ok(if keep_effect(&entry, summary) {
            RowDisposition::Keep
        } else {
            RowDisposition::Delete
        })
    }
    fn decode_indexed_entry(
        namespace: &str,
        key: &str,
        bytes: &[u8],
    ) -> Result<TerminalResolverJournalEntry, TerminalResolverJournalError> {
        let entry = decode_entry(bytes)?;
        let (run_prefix, seq) = parse_row_key(key).map_err(storage)?;
        if seq != entry.sequence
            || !run_key_matches(namespace, run_prefix, &context_key(entry.event.context()))
                .map_err(storage)?
        {
            return Err(storage("resolver index row identity mismatch"));
        }
        Ok(entry)
    }
    fn decode_entry(
        bytes: &[u8],
    ) -> Result<TerminalResolverJournalEntry, TerminalResolverJournalError> {
        decode_rkyv(bytes).map_err(storage)
    }
}

#[cfg(all(test, feature = "lmdb"))]
mod tests {
    use super::lmdb::LmdbTerminalResolverJournal;
    use super::{TerminalResolverJournal, TerminalResolverJournalError};
    use crate::{DeterministicContextBuilder, saga_started};

    fn event(saga_id: u64) -> crate::SagaChoreographyEvent {
        saga_started(
            DeterministicContextBuilder::default()
                .with_saga_id(saga_id)
                .build(),
            Vec::new(),
        )
    }

    #[test]
    fn resolver_journal_envs_close_on_drop() {
        let dir = tempfile::tempdir().expect("tempdir should open");
        for iteration in 0..600 {
            let journal = LmdbTerminalResolverJournal::open(
                &dir.path().join(format!("resolver-{iteration}")),
            )
            .unwrap_or_else(|err| panic!("resolver open failed at iteration {iteration}: {err}"));
            drop(journal);
        }
    }

    #[test]
    fn resolver_journal_preserves_rows_after_drop_and_reopen() {
        let dir = tempfile::tempdir().expect("tempdir should open");
        let journal = LmdbTerminalResolverJournal::open(dir.path()).unwrap();
        let sequence = journal.append(event(100)).unwrap();
        drop(journal);

        let journal = LmdbTerminalResolverJournal::open(dir.path()).unwrap();
        let rows = journal.read_all().expect("rows should read back");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].sequence, sequence);
        assert!(matches!(
            &rows[0].event,
            crate::SagaChoreographyEvent::SagaStarted { context, .. }
                if context.saga_id == crate::SagaId::new(100)
        ));
        let saga_rows = journal.read_saga(crate::SagaId::new(100)).unwrap();
        assert_eq!(saga_rows.len(), 1);
        assert_eq!(saga_rows[0].sequence, sequence);
        assert_eq!(journal.append(event(101)).unwrap(), sequence + 1);
    }

    #[test]
    fn resolver_journal_double_open_drop_and_reopen() {
        let dir = tempfile::tempdir().expect("tempdir should open");
        let journal = LmdbTerminalResolverJournal::open(dir.path()).unwrap();
        let second_journal = LmdbTerminalResolverJournal::open(dir.path()).unwrap();
        drop(journal);
        drop(second_journal);

        let journal = LmdbTerminalResolverJournal::open(dir.path()).unwrap();
        assert!(journal.read_all().unwrap().is_empty());
        assert_eq!(journal.append(event(100)).unwrap(), 1);
    }

    #[test]
    fn resolver_journal_drop_preserves_other_same_path_owners() {
        let dir = tempfile::tempdir().expect("tempdir should open");
        let first = LmdbTerminalResolverJournal::open(dir.path()).unwrap();
        let second = LmdbTerminalResolverJournal::open(dir.path()).unwrap();
        drop(first);

        assert_eq!(second.append(event(100)).unwrap(), 1);
        assert_eq!(second.read_all().unwrap().len(), 1);
        let third = LmdbTerminalResolverJournal::open(dir.path())
            .expect("third open should succeed while the second owner is alive");
        assert_eq!(third.read_all().unwrap().len(), 1);
        drop(second);
        assert_eq!(third.append(event(101)).unwrap(), 2);
        drop(third);

        let reopened = LmdbTerminalResolverJournal::open(dir.path()).unwrap();
        assert_eq!(reopened.read_all().unwrap().len(), 2);
    }

    #[test]
    fn resolver_journal_concurrent_open_and_drop() {
        let dir = tempfile::tempdir().expect("tempdir should open");
        std::thread::scope(|scope| {
            for worker in 0..4 {
                let path = dir.path();
                scope.spawn(move || {
                    for iteration in 0..100 {
                        let journal = LmdbTerminalResolverJournal::open(path).unwrap();
                        let saga_id = worker * 100 + iteration;
                        journal.append(event(saga_id)).unwrap();
                        assert_eq!(
                            journal
                                .read_saga(crate::SagaId::new(saga_id))
                                .unwrap()
                                .len(),
                            1
                        );
                    }
                });
            }
        });
        let journal = LmdbTerminalResolverJournal::open(dir.path()).unwrap();
        assert_eq!(journal.read_all().unwrap().len(), 400);
    }

    #[test]
    fn resolver_journal_failed_open_releases_env_ownership() {
        let dir = tempfile::tempdir().expect("tempdir should open");
        let env = unsafe {
            heed::EnvOpenOptions::new()
                .max_dbs(4)
                .map_size(256 * 1024 * 1024)
                .open(dir.path())
        }
        .unwrap();
        let mut wtxn = env.write_txn().unwrap();
        let meta = env
            .create_database::<heed::types::Str, heed::types::Str>(&mut wtxn, Some("resolver_meta"))
            .unwrap();
        meta.put(&mut wtxn, "schema_version", "unsupported")
            .unwrap();
        wtxn.commit().unwrap();
        let _ = env.prepare_for_closing();

        for _ in 0..2 {
            let err = LmdbTerminalResolverJournal::open(dir.path())
                .expect_err("incompatible schema must fail");
            assert!(
                err.to_string()
                    .contains("incompatible terminal resolver journal schema")
            );
            assert!(heed::env_closing_event(dir.path().canonicalize().unwrap()).is_none());
        }
    }

    #[test]
    fn resolver_journal_sequence_exhaustion_is_error() {
        let dir = tempfile::tempdir().unwrap();
        let journal = LmdbTerminalResolverJournal::open(dir.path()).unwrap();
        journal.seed_next_sequence_for_test(u64::MAX);
        // Land a row at the maximum key so an overwrite would be observable.
        let before = journal.raw_rows_for_test();

        let result = journal.append(event(2));
        assert!(
            matches!(result, Err(TerminalResolverJournalError::SequenceExhausted)),
            "append at u64::MAX must fail, got {result:?}"
        );
        assert_eq!(before, journal.raw_rows_for_test());
        assert_eq!(
            journal.next_sequence_for_test(),
            u64::MAX.to_string(),
            "metadata must be left untouched"
        );
    }

    #[test]
    fn resolver_journal_refuses_to_overwrite_existing_sequence_row() {
        let dir = tempfile::tempdir().unwrap();
        let journal = LmdbTerminalResolverJournal::open(dir.path()).unwrap();
        assert_eq!(journal.append(event(1)).unwrap(), 1);
        let before = journal.raw_rows_for_test();
        journal.seed_next_sequence_for_test(1);

        let result = journal.append(event(2));
        assert!(result.is_err(), "existing key must not be overwritten");
        assert_eq!(before, journal.raw_rows_for_test());
    }
}

#[cfg(test)]
mod wave1c_tests {
    use super::*;
    use crate::DeterministicContextBuilder;
    fn start(id: u64) -> SagaChoreographyEvent {
        crate::saga_started(
            DeterministicContextBuilder::default()
                .with_saga_id(id)
                .build(),
            vec![],
        )
    }
    fn exercise(journal: &impl TerminalResolverJournal) {
        for id in 0..5 {
            let e = start(id);
            let context = e.context().clone();
            journal.append(e).unwrap();
            if id > 1 {
                journal
                    .append(SagaChoreographyEvent::SagaCompleted { context })
                    .unwrap();
            }
        }
        let mut count = 0;
        journal
            .visit_unresolved_runs(&mut |_entry| {
                count += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(count, 2);
        assert_eq!(journal.compact_terminal_detail_batched(1).unwrap(), 1);
        assert_eq!(journal.prune_resolved_before(u64::MAX, 1).unwrap(), 1);
        assert!(!journal.read_saga(SagaId::new(0)).unwrap().is_empty());
    }
    fn effect_and_quarantine_preservation(journal: &impl TerminalResolverJournal) {
        for id in 0..3 {
            let e = start(id);
            let context = e.context().clone();
            journal.append(e).unwrap();
            journal
                .append(SagaChoreographyEvent::StepCompleted {
                    context: context.clone(),
                    output: vec![1],
                    saga_input: vec![2],
                    compensation_available: true,
                    has_declared_effect: false,
                })
                .unwrap();
            if id == 0 {
                journal
                    .append(SagaChoreographyEvent::SagaFailed {
                        context,
                        reason: "failed".into(),
                        failure: None,
                    })
                    .unwrap();
            } else {
                journal
                    .append(SagaChoreographyEvent::SagaQuarantined {
                        context: context.clone(),
                        reason: "q".into(),
                        step: "step".into(),
                        participant_id: "p".into(),
                    })
                    .unwrap();
                journal
                    .append(SagaChoreographyEvent::SagaCompleted { context })
                    .unwrap();
            }
        }
        while journal.compact_terminal_detail_batched(1).unwrap() != 0 {}
        let failed = journal.read_saga(SagaId::new(0)).unwrap();
        assert_eq!(failed.len(), 2);
        assert!(
            failed
                .iter()
                .any(|e| matches!(e.event, SagaChoreographyEvent::StepCompleted { .. }))
        );
        assert_eq!(journal.read_saga(SagaId::new(1)).unwrap().len(), 4);
        let mut visits = 0;
        journal
            .visit_unresolved_runs(&mut |_| {
                visits += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(visits, 8);
        assert_eq!(journal.prune_resolved_before(u64::MAX, 1).unwrap(), 1);
        assert_eq!(journal.read_saga(SagaId::new(2)).unwrap().len(), 4);
        assert!(
            journal
                .visit_unresolved_runs(&mut |_| Err(storage("visitor stop")))
                .is_err()
        );
    }
    #[test]
    fn memory_failed_effects_and_quarantine_survive_compaction() {
        effect_and_quarantine_preservation(&InMemoryTerminalResolverJournal::default());
    }
    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_failed_effects_and_quarantine_survive_compaction() {
        let dir = tempfile::tempdir().unwrap();
        effect_and_quarantine_preservation(
            &lmdb::LmdbTerminalResolverJournal::open(dir.path()).unwrap(),
        );
    }
    #[test]
    fn memory_default_fifo_caps_4096_ordinary_runs() {
        let journal = InMemoryTerminalResolverJournal::default();
        for id in 0..4098 {
            journal
                .append(SagaChoreographyEvent::SagaCompleted {
                    context: start(id).context().clone(),
                })
                .unwrap();
        }
        assert_eq!(journal.read_all().unwrap().len(), 4096);
        assert!(journal.read_saga(SagaId::new(1)).unwrap().is_empty());
    }

    fn run_batch_bound(journal: &impl TerminalResolverJournal) {
        for id in 0..300 {
            let e = start(id);
            let context = e.context().clone();
            journal.append(e).unwrap();
            journal
                .append(SagaChoreographyEvent::SagaCompleted { context })
                .unwrap();
        }
        assert_eq!(
            journal.compact_terminal_detail_batched(usize::MAX).unwrap(),
            256
        );
        assert_eq!(journal.read_all().unwrap().len(), 344);
        assert_eq!(journal.compact_terminal_detail_batched(256).unwrap(), 44);
        assert_eq!(journal.compact_terminal_detail_batched(256).unwrap(), 0);
        assert_eq!(
            journal.prune_resolved_before(u64::MAX, usize::MAX).unwrap(),
            256
        );
        assert_eq!(journal.read_all().unwrap().len(), 44);
        assert_eq!(journal.prune_resolved_before(u64::MAX, 256).unwrap(), 44);
        assert_eq!(journal.append(start(500)).unwrap(), 601);
    }
    #[test]
    fn memory_maintenance_limits_runs_per_batch() {
        run_batch_bound(&InMemoryTerminalResolverJournal::default());
    }
    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_maintenance_limits_runs_per_batch() {
        let dir = tempfile::tempdir().unwrap();
        run_batch_bound(&lmdb::LmdbTerminalResolverJournal::open(dir.path()).unwrap());
    }
    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_partial_compaction_resumes_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let journal = lmdb::LmdbTerminalResolverJournal::open(dir.path()).unwrap();
        let e = start(1);
        let context = e.context().clone();
        for _ in 0..600 {
            journal.append(e.clone()).unwrap();
        }
        journal
            .append(SagaChoreographyEvent::SagaCompleted { context })
            .unwrap();
        assert_eq!(journal.compact_terminal_detail_batched(256).unwrap(), 1);
        assert_eq!(journal.read_all().unwrap().len(), 345);
        drop(journal);
        let journal = lmdb::LmdbTerminalResolverJournal::open(dir.path()).unwrap();
        assert_eq!(journal.compact_terminal_detail_batched(256).unwrap(), 1);
        assert_eq!(journal.read_all().unwrap().len(), 89);
        assert_eq!(journal.compact_terminal_detail_batched(256).unwrap(), 1);
        assert_eq!(journal.read_all().unwrap().len(), 1);
        assert_eq!(journal.append(start(2)).unwrap(), 602);
    }
    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_index_identity_mismatch_is_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let journal = lmdb::LmdbTerminalResolverJournal::open(dir.path()).unwrap();
        let sequence = journal.append(start(1)).unwrap();
        let owner = crate::lmdb_owner::LmdbEnvOwner::acquire(dir.path()).unwrap();
        let mut txn = owner.env().write_txn().unwrap();
        let rows = owner
            .env()
            .open_database::<heed::types::Str, heed::types::Bytes>(&txn, Some("resolver_events"))
            .unwrap()
            .unwrap();
        let key = rows
            .iter(&txn)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .0
            .to_owned();
        let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(&TerminalResolverJournalEntry {
            sequence,
            event: start(2),
        })
        .unwrap();
        rows.put(&mut txn, &key, &encoded).unwrap();
        txn.commit().unwrap();
        assert!(journal.read_saga(SagaId::new(1)).is_err());
        assert!(journal.visit_unresolved_runs(&mut |_| Ok(())).is_err());
    }

    #[test]
    fn memory_streaming_and_bounded_maintenance() {
        exercise(&InMemoryTerminalResolverJournal::default());
    }
    #[test]
    fn memory_ordinary_fifo_cap() {
        let journal = InMemoryTerminalResolverJournal::with_capacity(2, 8);
        for id in 0..5 {
            let e = start(id);
            let context = e.context().clone();
            journal.append(e).unwrap();
            if id > 0 {
                journal
                    .append(SagaChoreographyEvent::SagaCompleted { context })
                    .unwrap();
            }
        }
        assert!(journal.read_saga(SagaId::new(1)).unwrap().is_empty());
        assert_eq!(journal.read_saga(SagaId::new(0)).unwrap().len(), 1);
    }
    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_streaming_and_bounded_maintenance() {
        let dir = tempfile::tempdir().unwrap();
        exercise(&lmdb::LmdbTerminalResolverJournal::open(dir.path()).unwrap());
    }

    fn start_typed(saga_type: &str, id: u64, started_at: u64) -> SagaChoreographyEvent {
        let mut c = DeterministicContextBuilder::default()
            .with_saga_id(id)
            .build();
        c.saga_type = saga_type.into();
        c.saga_started_at_millis = started_at;
        crate::saga_started(c, vec![])
    }

    fn exercise_type_isolation(journal: &impl TerminalResolverJournal) {
        let a_start = start_typed("wf_a", 42, 100);
        let a_ctx = a_start.context().clone();
        let b_start = start_typed("wf_b", 42, 100);
        let b_ctx = b_start.context().clone();
        journal.append(a_start).unwrap();
        journal.append(b_start).unwrap();
        journal
            .append(SagaChoreographyEvent::StepStarted { context: b_ctx })
            .unwrap();
        assert_eq!(
            journal
                .read_saga_for_type_bounded("wf_a", SagaId::new(42), 1)
                .unwrap()
                .len(),
            1
        );
        assert!(
            journal
                .read_saga_for_type_bounded("wf_b", SagaId::new(42), 1)
                .is_err()
        );
        assert_eq!(
            journal
                .read_saga_for_type_bounded("wf_b", SagaId::new(42), 2)
                .unwrap()
                .len(),
            2
        );
        let mut seen_a = Vec::new();
        journal
            .visit_unresolved_runs_for_saga_type("wf_a", &mut |entry| {
                seen_a.push(entry.sequence);
                Ok(())
            })
            .unwrap();
        assert_eq!(seen_a, vec![1]);
        journal
            .append(SagaChoreographyEvent::SagaCompleted { context: a_ctx })
            .unwrap();
        let mut seen_b = Vec::new();
        journal
            .visit_unresolved_runs_for_saga_type("wf_b", &mut |entry| {
                seen_b.push(entry.sequence);
                Ok(())
            })
            .unwrap();
        assert_eq!(seen_b, vec![2, 3]);
    }

    #[test]
    fn memory_type_scoped_reads_and_unresolved_visits() {
        exercise_type_isolation(&InMemoryTerminalResolverJournal::default());
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_type_scoped_reads_and_open_for_saga_type_isolation() {
        let dir = tempfile::tempdir().unwrap();
        exercise_type_isolation(&lmdb::LmdbTerminalResolverJournal::open(dir.path()).unwrap());

        let ns_dir = tempfile::tempdir().unwrap();
        let wf_a =
            lmdb::LmdbTerminalResolverJournal::open_for_saga_type(ns_dir.path(), "wf_a").unwrap();
        let wf_b =
            lmdb::LmdbTerminalResolverJournal::open_for_saga_type(ns_dir.path(), "wf_b").unwrap();
        assert!(lmdb::LmdbTerminalResolverJournal::open_for_saga_type(ns_dir.path(), "").is_err());
        assert_eq!(wf_a.append(start_typed("wf_a", 42, 10)).unwrap(), 1);
        assert_eq!(wf_b.append(start_typed("wf_b", 42, 10)).unwrap(), 1);
        assert_eq!(wf_a.read_all().unwrap().len(), 1);
        assert_eq!(wf_b.read_all().unwrap().len(), 1);
        assert_eq!(wf_a.read_saga(SagaId::new(42)).unwrap().len(), 1);
        assert_eq!(wf_b.read_saga(SagaId::new(42)).unwrap().len(), 1);
        let mut a_unresolved = 0;
        wf_a.visit_unresolved_runs(&mut |_| {
            a_unresolved += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(a_unresolved, 1);
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_refuses_r_and_rt_split_brain_in_both_directions() {
        let dir_r_first = tempfile::tempdir().unwrap();
        let unscoped = lmdb::LmdbTerminalResolverJournal::open(dir_r_first.path()).unwrap();
        unscoped.append(start_typed("wf_a", 1, 10)).unwrap();
        drop(unscoped);
        let err = lmdb::LmdbTerminalResolverJournal::open_for_saga_type(dir_r_first.path(), "wf_a")
            .unwrap_err();
        assert!(err.to_string().contains("\"r:\""));
        // Distinct saga_type not present in "r:" is permitted.
        let wf_b =
            lmdb::LmdbTerminalResolverJournal::open_for_saga_type(dir_r_first.path(), "wf_b")
                .unwrap();
        assert!(wf_b.read_all().unwrap().is_empty());
        drop(wf_b);

        let dir_rt_first = tempfile::tempdir().unwrap();
        let scoped =
            lmdb::LmdbTerminalResolverJournal::open_for_saga_type(dir_rt_first.path(), "wf_a")
                .unwrap();
        scoped.append(start_typed("wf_a", 2, 20)).unwrap();
        drop(scoped);
        let err = lmdb::LmdbTerminalResolverJournal::open(dir_rt_first.path()).unwrap_err();
        assert!(err.to_string().contains("\"rt:\""));
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_resolver_open_options_and_arc_impl_work() {
        use std::sync::Arc;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let opts = lmdb::LmdbOpenOptions::default()
            .with_map_size_bytes(16 * 1024 * 1024)
            .with_max_readers(32)
            .with_maintenance(lmdb::LmdbMaintenanceConfig {
                compact_interval: Duration::from_millis(15),
                runs_per_batch: 16,
            });
        let journal = Arc::new(
            lmdb::LmdbTerminalResolverJournal::open_for_saga_type_with_options(
                dir.path(),
                "wf_opts",
                opts,
            )
            .unwrap(),
        );
        let e = start_typed("wf_opts", 10, 50);
        let ctx = e.context().clone();
        assert_eq!(journal.append(e).unwrap(), 1);
        assert_eq!(
            journal
                .append(SagaChoreographyEvent::SagaCompleted { context: ctx })
                .unwrap(),
            2
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while journal.read_saga(SagaId::new(10)).unwrap().len() > 1
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(15));
        }
        assert_eq!(
            journal
                .read_saga_for_type_bounded("wf_opts", SagaId::new(10), 10)
                .unwrap()
                .len(),
            1
        );
        assert!(journal.storage_namespace_id().is_some());
        assert_eq!(journal.max_run_start_millis().unwrap(), 50);
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_background_maintenance_rejects_corrupted_non_terminal_row_without_deleting() {
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let opts = lmdb::LmdbOpenOptions::default().with_maintenance(lmdb::LmdbMaintenanceConfig {
            compact_interval: Duration::from_millis(15),
            runs_per_batch: 16,
        });
        let journal =
            lmdb::LmdbTerminalResolverJournal::open_with_options(dir.path(), opts).unwrap();
        let e = start_typed("wf_corrupt", 1, 10);
        let ctx = e.context().clone();
        let start_seq = journal.append(e).unwrap();
        // Keep the run open briefly, corrupt the non-terminal row, then mark it completed
        // so background maintenance sees summary.phase != 2 on that row and runs validation.
        let owner = crate::lmdb_owner::LmdbEnvOwner::acquire(dir.path()).unwrap();
        let corrupt_bytes = b"not-valid-rkyv";
        let corrupted_key = {
            let mut txn = owner.env().write_txn().unwrap();
            let rows = owner
                .env()
                .open_database::<heed::types::Str, heed::types::Bytes>(
                    &txn,
                    Some("resolver_events"),
                )
                .unwrap()
                .unwrap();
            let key = rows
                .iter(&txn)
                .unwrap()
                .map(|r| r.unwrap().0.to_owned())
                .find(|k| k.ends_with(&format!("{start_seq:020}")))
                .expect("start row must exist");
            rows.put(&mut txn, &key, corrupt_bytes).unwrap();
            txn.commit().unwrap();
            key
        };
        journal
            .append(SagaChoreographyEvent::SagaCompleted { context: ctx })
            .unwrap();

        std::thread::sleep(Duration::from_millis(100));

        // Corrupted non-terminal row must not have been deleted by background maintenance.
        let rtxn = owner.env().read_txn().unwrap();
        let rows = owner
            .env()
            .open_database::<heed::types::Str, heed::types::Bytes>(&rtxn, Some("resolver_events"))
            .unwrap()
            .unwrap();
        let stored = rows
            .get(&rtxn, &corrupted_key)
            .unwrap()
            .expect("corrupted row must survive background maintenance");
        assert_eq!(stored, corrupt_bytes);
        drop(rtxn);

        // Foreground compaction must also reject the corrupted row without deleting it.
        assert!(journal.compact_terminal_detail_batched(16).is_err());
        let rtxn = owner.env().read_txn().unwrap();
        let rows = owner
            .env()
            .open_database::<heed::types::Str, heed::types::Bytes>(&rtxn, Some("resolver_events"))
            .unwrap()
            .unwrap();
        assert_eq!(
            rows.get(&rtxn, &corrupted_key).unwrap(),
            Some(corrupt_bytes.as_slice())
        );
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_refuses_r_and_rt_split_brain_across_empty_pruned_and_concurrent_handles() {
        // 1. Empty "rt:" handle blocks unscoped "r:" open.
        let dir_empty_rt = tempfile::tempdir().unwrap();
        let empty_rt =
            lmdb::LmdbTerminalResolverJournal::open_for_saga_type(dir_empty_rt.path(), "wf_a")
                .unwrap();
        drop(empty_rt);
        let err = lmdb::LmdbTerminalResolverJournal::open(dir_empty_rt.path()).unwrap_err();
        assert!(err.to_string().contains("\"rt:\""));

        // 2. Pruned "rt:" history still blocks unscoped "r:" open.
        let dir_pruned_rt = tempfile::tempdir().unwrap();
        let pruned_rt =
            lmdb::LmdbTerminalResolverJournal::open_for_saga_type(dir_pruned_rt.path(), "wf_a")
                .unwrap();
        let e = start_typed("wf_a", 1, 10);
        let ctx = e.context().clone();
        pruned_rt.append(e).unwrap();
        pruned_rt
            .append(SagaChoreographyEvent::SagaCompleted { context: ctx })
            .unwrap();
        assert_eq!(pruned_rt.prune_resolved_before(u64::MAX, 16).unwrap(), 1);
        assert!(pruned_rt.read_all().unwrap().is_empty());
        drop(pruned_rt);
        let err = lmdb::LmdbTerminalResolverJournal::open(dir_pruned_rt.path()).unwrap_err();
        assert!(err.to_string().contains("\"rt:\""));

        // 3. Pruned "r:" history still blocks scoped "rt:" open for that saga_type,
        // while still allowing a distinct saga_type.
        let dir_pruned_r = tempfile::tempdir().unwrap();
        let pruned_r = lmdb::LmdbTerminalResolverJournal::open(dir_pruned_r.path()).unwrap();
        let e = start_typed("wf_a", 2, 10);
        let ctx = e.context().clone();
        pruned_r.append(e).unwrap();
        pruned_r
            .append(SagaChoreographyEvent::SagaCompleted { context: ctx })
            .unwrap();
        assert_eq!(pruned_r.prune_resolved_before(u64::MAX, 16).unwrap(), 1);
        assert!(pruned_r.read_all().unwrap().is_empty());
        drop(pruned_r);
        let err =
            lmdb::LmdbTerminalResolverJournal::open_for_saga_type(dir_pruned_r.path(), "wf_a")
                .unwrap_err();
        assert!(err.to_string().contains("\"r:\""));
        let wf_b =
            lmdb::LmdbTerminalResolverJournal::open_for_saga_type(dir_pruned_r.path(), "wf_b")
                .unwrap();
        assert!(wf_b.read_all().unwrap().is_empty());
        drop(wf_b);

        // 4. Concurrent live handles: empty "r:" opened before "rt:wf_a:" must refuse
        // appending "wf_a", and appending "wf_b" to "r:" blocks opening "rt:wf_b:".
        let dir_live = tempfile::tempdir().unwrap();
        let unscoped = lmdb::LmdbTerminalResolverJournal::open(dir_live.path()).unwrap();
        let scoped_a =
            lmdb::LmdbTerminalResolverJournal::open_for_saga_type(dir_live.path(), "wf_a").unwrap();
        let err = unscoped.append(start_typed("wf_a", 10, 50)).unwrap_err();
        assert!(err.to_string().contains("\"rt:\""));
        assert_eq!(unscoped.append(start_typed("wf_b", 11, 50)).unwrap(), 1);
        let err = lmdb::LmdbTerminalResolverJournal::open_for_saga_type(dir_live.path(), "wf_b")
            .unwrap_err();
        assert!(err.to_string().contains("\"r:\""));
        assert_eq!(scoped_a.append(start_typed("wf_a", 12, 50)).unwrap(), 1);
        assert_eq!(scoped_a.read_all().unwrap().len(), 1);
        assert_eq!(unscoped.read_all().unwrap().len(), 1);

        // 5. Concurrent open race never lets both handles append the same saga_type.
        for round in 0..8 {
            let dir_race = tempfile::tempdir().unwrap();
            let path = dir_race.path();
            let barrier = std::sync::Barrier::new(2);
            let (r_appended, rt_appended) = std::thread::scope(|scope| {
                let b1 = &barrier;
                let h_r = scope.spawn(move || {
                    b1.wait();
                    lmdb::LmdbTerminalResolverJournal::open(path)
                        .and_then(|j| j.append(start_typed("wf_race", round, 100)))
                        .is_ok()
                });
                let b2 = &barrier;
                let h_rt = scope.spawn(move || {
                    b2.wait();
                    lmdb::LmdbTerminalResolverJournal::open_for_saga_type(path, "wf_race")
                        .and_then(|j| j.append(start_typed("wf_race", round, 100)))
                        .is_ok()
                });
                (h_r.join().unwrap(), h_rt.join().unwrap())
            });
            assert!(
                !(r_appended && rt_appended),
                "round {round}: split-brain append succeeded in both \"r:\" and \"rt:\""
            );
        }
    }
}
