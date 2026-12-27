use std::sync::Mutex;

use crate::journal::{MemoryRuns, RowDisposition, RunSummary, context_key};
use crate::{SagaChoreographyEvent, SagaId};

/// A single sequenced event stored in a terminal resolver journal.
#[derive(Clone, Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct TerminalResolverJournalEntry {
    /// Monotonically increasing sequence number assigned to this entry.
    pub sequence: u64,
    /// Recorded choreography event.
    pub event: SagaChoreographyEvent,
}

/// Errors returned by terminal resolver journal operations.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TerminalResolverJournalError {
    /// Underlying storage or validation error.
    #[error("terminal resolver journal storage error: {0}")]
    Storage(Box<str>),
    /// A per-saga or per-run lookup exceeded the configured maximum row count.
    #[error("terminal resolver journal lookup capacity exceeded: max_entries={max_entries}")]
    LookupCapacityExceeded {
        /// Maximum number of entries permitted by the lookup budget.
        max_entries: usize,
    },
    /// The `u64` journal sequence counter has reached its maximum value.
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
    /// Appends a single choreography event and returns its assigned sequence number.
    fn append(&self, event: SagaChoreographyEvent) -> Result<u64, TerminalResolverJournalError>;
    /// Atomically appends the events and returns consecutive sequence numbers in input order.
    ///
    /// An empty batch returns an empty vector without changing the journal. An error
    /// leaves the journal unchanged, including its sequence counter and run high water.
    /// Implementations must use a single transaction or an equivalent atomic operation.
    fn append_batch(
        &self,
        events: &[SagaChoreographyEvent],
    ) -> Result<Vec<u64>, TerminalResolverJournalError>;
    /// Reads all retained journal entries in sequence order.
    fn read_all(&self) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError>;
    /// Every retained row of one `(saga_type, saga_id)` in sequence order. More
    /// than `max_entries` rows is an error, never a truncated history.
    fn read_saga_for_type_bounded(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        max_entries: usize,
    ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError>;
    /// Every retained row of one exact `(saga_type, saga_id, saga_started_at_millis)`
    /// run in sequence order. Filters by `saga_started_at_millis` before counting
    /// against `max_entries` so historical sibling runs never cause false capacity
    /// errors. More than `max_entries` matching rows is an error, never truncation.
    fn read_run_for_type_bounded(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        saga_started_at_millis: u64,
        max_entries: usize,
    ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        let mut rows = self.read_saga_for_type_bounded(saga_type, saga_id, max_entries)?;
        rows.retain(|entry| entry.event.context().saga_started_at_millis == saga_started_at_millis);
        Ok(rows)
    }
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
    ) -> Result<(), TerminalResolverJournalError>;
    /// At most 256 runs and 256 detail deletions in a write transaction.
    /// Failed-run effect fingerprints and the first terminal fence survive.
    fn compact_terminal_detail(
        &self,
        batch_limit: usize,
    ) -> Result<usize, TerminalResolverJournalError>;
    /// Explicitly ends replay protection for ordinary runs older than cutoff.
    fn prune_resolved_before(
        &self,
        cutoff_millis: u64,
        batch_limit: usize,
    ) -> Result<usize, TerminalResolverJournalError>;
    /// Physical storage environment and namespace identity, when backed by a
    /// shared directory/environment, so [`crate::SagaChoreographyBus`] can refuse
    /// distinct resolver attachments targeting the same durable namespace.
    #[doc(hidden)]
    fn storage_namespace_id(&self) -> Option<(Box<str>, Box<str>)> {
        None
    }

    /// Instance identity for journals without a shared storage namespace.
    #[doc(hidden)]
    fn instance_identity(&self) -> usize {
        std::ptr::from_ref(self).cast::<()>() as usize
    }
}

impl<T: TerminalResolverJournal + ?Sized> TerminalResolverJournal for std::sync::Arc<T> {
    fn max_run_start_millis(&self) -> Result<u64, TerminalResolverJournalError> {
        (**self).max_run_start_millis()
    }
    fn append(&self, event: SagaChoreographyEvent) -> Result<u64, TerminalResolverJournalError> {
        (**self).append(event)
    }
    fn append_batch(
        &self,
        events: &[SagaChoreographyEvent],
    ) -> Result<Vec<u64>, TerminalResolverJournalError> {
        (**self).append_batch(events)
    }
    fn read_all(&self) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        (**self).read_all()
    }
    fn read_saga_for_type_bounded(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        max_entries: usize,
    ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        (**self).read_saga_for_type_bounded(saga_type, saga_id, max_entries)
    }
    fn read_run_for_type_bounded(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        saga_started_at_millis: u64,
        max_entries: usize,
    ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        (**self).read_run_for_type_bounded(saga_type, saga_id, saga_started_at_millis, max_entries)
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
    fn compact_terminal_detail(
        &self,
        batch_limit: usize,
    ) -> Result<usize, TerminalResolverJournalError> {
        (**self).compact_terminal_detail(batch_limit)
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
    fn instance_identity(&self) -> usize {
        (**self).instance_identity()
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
        && match entry.event {
            SagaChoreographyEvent::StepCompleted { .. }
            | SagaChoreographyEvent::StepAccepted { .. }
            | SagaChoreographyEvent::CompensationRequested { .. }
            | SagaChoreographyEvent::CompensationCompleted { .. } => true,
            SagaChoreographyEvent::StepFailed {
                requires_compensation,
                ..
            } => requires_compensation,
            _ => false,
        }
}
fn storage(error: impl std::fmt::Display) -> TerminalResolverJournalError {
    TerminalResolverJournalError::Storage(error.to_string().into())
}

/// Bounded in-memory implementation of `TerminalResolverJournal`.
pub struct InMemoryTerminalResolverJournal {
    state: Mutex<MemoryRuns<TerminalResolverJournalEntry>>,
    expected_saga_type: Option<Box<str>>,
}
impl Default for InMemoryTerminalResolverJournal {
    fn default() -> Self {
        Self::with_capacity(4096, 4096)
    }
}
impl InMemoryTerminalResolverJournal {
    /// Creates an in-memory resolver journal with explicit terminal and protected run capacities.
    pub fn with_capacity(terminal_capacity: usize, protected_capacity: usize) -> Self {
        Self {
            state: Mutex::new(MemoryRuns::new(terminal_capacity, protected_capacity)),
            expected_saga_type: None,
        }
    }
    /// Creates an in-memory resolver journal scoped to a single validated `saga_type`,
    /// mirroring `LmdbTerminalResolverJournal::open`'s topic scoping.
    pub fn for_saga_type(saga_type: &str) -> Result<Self, TerminalResolverJournalError> {
        crate::workflow_contract::validate_saga_topic(saga_type).map_err(storage)?;
        Ok(Self {
            state: Mutex::new(MemoryRuns::new(4096, 4096)),
            expected_saga_type: Some(saga_type.into()),
        })
    }
    fn validate_event_topic(
        &self,
        event: &SagaChoreographyEvent,
    ) -> Result<(), TerminalResolverJournalError> {
        let ctx = event.context();
        if let Some(expected) = self.expected_saga_type.as_deref()
            && ctx.saga_type.as_ref() != expected
        {
            return Err(storage(format!(
                "event saga_type={} does not match journal saga_type={expected}",
                ctx.saga_type
            )));
        }
        crate::context::validate_saga_context(ctx).map_err(storage)?;
        Ok(())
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
        self.validate_event_topic(&event)?;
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
    fn append_batch(
        &self,
        events: &[SagaChoreographyEvent],
    ) -> Result<Vec<u64>, TerminalResolverJournalError> {
        if events.is_empty() {
            return Ok(Vec::new());
        }
        for event in events {
            self.validate_event_topic(event)?;
        }
        let mut state = self.state()?;
        let next = state
            .next
            .checked_add(events.len() as u64)
            .ok_or(TerminalResolverJournalError::SequenceExhausted)?;
        let mut simulated_summaries =
            std::collections::BTreeMap::<crate::journal::RunKey, RunSummary>::new();
        let mut staged = Vec::with_capacity(events.len());
        for event in events {
            let key = context_key(event.context());
            let kind = phase(event);
            let at = event.context().event_timestamp_millis;
            simulated_summaries
                .entry(key.clone())
                .or_insert_with(|| {
                    state
                        .runs
                        .get(&key)
                        .map(|run| run.summary.clone())
                        .unwrap_or_default()
                })
                .observe(kind, 0, at);
            staged.push((key, kind, at, event.clone()));
        }
        let mut added_new_unresolved = 0usize;
        let mut escalated_existing = 0usize;
        let mut resolved_existing = 0usize;
        for (key, summary) in &simulated_summaries {
            let after_unresolved = !summary.ordinary();
            match state.runs.get(key) {
                None => {
                    if after_unresolved {
                        added_new_unresolved += 1;
                    }
                }
                Some(existing) => {
                    let before_unresolved = !existing.summary.ordinary();
                    if !before_unresolved && after_unresolved {
                        escalated_existing += 1;
                    } else if before_unresolved && !after_unresolved {
                        resolved_existing += 1;
                    }
                }
            }
        }
        if added_new_unresolved > 0
            && state
                .unresolved
                .len()
                .saturating_add(escalated_existing)
                .saturating_add(added_new_unresolved)
                .saturating_sub(resolved_existing)
                > state.protected_capacity
        {
            return Err(storage("protected run capacity exceeded"));
        }
        let mut sequences = Vec::with_capacity(staged.len());
        for (key, kind, at, event) in staged {
            let sequence = state.next;
            state.next += 1;
            // Enforce `terminal_capacity` eviction once after the whole batch is applied.
            state.insert_without_evict(
                key,
                sequence,
                TerminalResolverJournalEntry { sequence, event },
                kind,
                at,
            );
            sequences.push(sequence);
        }
        state.evict_ordinary();
        debug_assert_eq!(state.next, next);
        Ok(sequences)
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
            return Err(TerminalResolverJournalError::LookupCapacityExceeded { max_entries });
        }
        let mut rows: Vec<_> = keys
            .into_iter()
            .flat_map(|key| state.runs[key].rows.values().cloned())
            .collect();
        rows.sort_by_key(|e| e.sequence);
        Ok(rows)
    }
    fn read_run_for_type_bounded(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        saga_started_at_millis: u64,
        max_entries: usize,
    ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        let state = self.state()?;
        let key = (
            saga_id.get(),
            Box::<str>::from(saga_type),
            saga_started_at_millis,
        );
        let Some(run) = state.runs.get(&key) else {
            return Ok(Vec::new());
        };
        if run.rows.len() > max_entries {
            return Err(TerminalResolverJournalError::LookupCapacityExceeded { max_entries });
        }
        let mut rows: Vec<_> = run.rows.values().cloned().collect();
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
    fn compact_terminal_detail(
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
            .maintain(Some(cutoff_millis), batch_limit, |e, s| {
                if keep_effect(e, s) {
                    RowDisposition::Keep
                } else {
                    RowDisposition::Delete
                }
            }))
    }
}

#[cfg(feature = "lmdb")]
pub mod lmdb {
    use super::*;
    use crate::lmdb_owner::{
        IndexedStore, LmdbEnvOwner, LmdbTxError, StagedRow, decode_rkyv_with_scratch, hex,
        parse_row_key, run_key, run_key_matches_parts, saga_type_matches,
        validate_archived_saga_context, validate_saga_context, with_archived_rkyv,
    };
    pub use crate::lmdb_owner::{LmdbMaintenanceConfig, LmdbOpenOptions};
    use std::path::Path;

    fn saga_type_namespace(saga_type: &str) -> Result<String, TerminalResolverJournalError> {
        crate::workflow_contract::validate_saga_topic(saga_type).map_err(storage)?;
        Ok(format!("rt:{}:", hex(saga_type)))
    }

    /// LMDB-backed implementation of `TerminalResolverJournal` scoped to a single `saga_type`.
    #[derive(Debug)]
    pub struct LmdbTerminalResolverJournal {
        db: IndexedStore,
        expected_saga_type: Box<str>,
    }
    impl LmdbTerminalResolverJournal {
        /// Opens or creates a resolver journal for `saga_type` in the shared LMDB environment at `path`.
        pub fn open(path: &Path, saga_type: &str) -> Result<Self, TerminalResolverJournalError> {
            let namespace = saga_type_namespace(saga_type)?;
            let owner = LmdbEnvOwner::acquire_schema(path).map_err(storage)?;
            Self::with_owner(owner, namespace, saga_type.into(), None)
        }
        /// Opens or creates a resolver journal for `saga_type` using explicit `LmdbOpenOptions`.
        pub fn open_with_options(
            path: &Path,
            saga_type: &str,
            options: LmdbOpenOptions,
        ) -> Result<Self, TerminalResolverJournalError> {
            let namespace = saga_type_namespace(saga_type)?;
            let owner =
                LmdbEnvOwner::acquire_schema_with_options(path, &options).map_err(storage)?;
            Self::with_owner(owner, namespace, saga_type.into(), options.maintenance)
        }
        fn with_owner(
            owner: LmdbEnvOwner,
            namespace: String,
            expected_saga_type: Box<str>,
            maintenance: Option<LmdbMaintenanceConfig>,
        ) -> Result<Self, TerminalResolverJournalError> {
            let expected_check = expected_saga_type.clone();
            let mut db =
                IndexedStore::open_with_check(owner, "resolver", namespace, |txn, tables| {
                    if tables
                        .meta
                        .get(txn, "resolver:r:next_sequence")
                        .map_err(|e| e.to_string())?
                        .is_some()
                        || tables
                            .meta
                            .prefix_iter(txn, "resolver:r_type:")
                            .map_err(|e| e.to_string())?
                            .next()
                            .is_some()
                        || tables
                            .resolver_runs
                            .prefix_iter(txn, "r:")
                            .map_err(|e| e.to_string())?
                            .next()
                            .is_some()
                    {
                        return Err(format!(
                            "cannot open saga-type-scoped resolver journal for saga_type={expected_check}: unscoped \"r:\" history already exists"
                        ));
                    }
                    Ok(())
                })
                .map_err(storage)?;
            if let Some(config) = maintenance {
                let ns = db.namespace.clone();
                db.register_maintenance(&config, move |key, bytes, summary, scratch| {
                    decide_resolver_compaction_row(&ns, key, bytes, summary, scratch)
                })
                .map_err(storage)?;
            }
            Ok(Self {
                db,
                expected_saga_type,
            })
        }
        #[cfg(test)]
        pub(super) fn seed_next_sequence_for_test(&self, value: u64) {
            let mut txn = self.db.env().write_txn().unwrap();
            self.db
                .meta
                .put(&mut txn, &self.db.counter, &value.to_string())
                .unwrap();
            txn.commit().unwrap();
        }
        #[cfg(test)]
        pub(super) fn next_sequence_for_test(&self) -> String {
            let txn = self.db.env().read_txn().unwrap();
            self.db
                .meta
                .get(&txn, &self.db.counter)
                .unwrap()
                .unwrap()
                .to_owned()
        }
        #[cfg(test)]
        pub(super) fn raw_rows_for_test(&self) -> Vec<(String, Vec<u8>)> {
            let txn = self.db.env().read_txn().unwrap();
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
        fn append_entries(
            &self,
            events: Vec<SagaChoreographyEvent>,
        ) -> Result<Vec<u64>, TerminalResolverJournalError> {
            if events.is_empty() {
                return Ok(Vec::new());
            }
            let mut staged = Vec::with_capacity(events.len());
            for event in events {
                let ctx = event.context();
                if ctx.saga_type.as_ref() != self.expected_saga_type.as_ref() {
                    return Err(storage(format!(
                        "event saga_type={} does not match journal saga_type={}",
                        ctx.saga_type, self.expected_saga_type
                    )));
                }
                validate_saga_context(ctx).map_err(storage)?;
                let key = run_key(&self.db.namespace, &context_key(ctx)).map_err(storage)?;
                let phase = phase(&event);
                let at_millis = ctx.event_timestamp_millis;
                let run_start_millis = ctx.saga_started_at_millis;
                staged.push(StagedRow {
                    run_key: key,
                    known_previous: None,
                    run_start_millis,
                    phase,
                    at_millis,
                    payload: event,
                });
            }

            self.db
                .with_write_txn(|txn| {
                    self.db.append_staged_rows(
                        txn,
                        &staged,
                        |sequence, event| {
                            let entry = TerminalResolverJournalEntry {
                                sequence,
                                event: event.clone(),
                            };
                            rkyv::to_bytes::<rkyv::rancor::Error>(&entry).map_err(|e| e.to_string())
                        },
                        |_| Ok(()),
                    )
                })
                .map_err(|e| {
                    if e == "sequence space exhausted" {
                        TerminalResolverJournalError::SequenceExhausted
                    } else {
                        storage(e)
                    }
                })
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
            Ok(self.append_entries(vec![event])?[0])
        }
        fn append_batch(
            &self,
            events: &[SagaChoreographyEvent],
        ) -> Result<Vec<u64>, TerminalResolverJournalError> {
            if events.is_empty() {
                return Ok(Vec::new());
            }
            self.append_entries(events.to_vec())
        }
        fn read_saga_for_type_bounded(
            &self,
            saga_type: &str,
            saga_id: SagaId,
            max_entries: usize,
        ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
            let prefix = self.db.saga_type_prefix(saga_type, saga_id.get());
            self.db
                .with_read_txn(|txn| {
                    let mut rows = Vec::new();
                    let mut scratch = rkyv::util::AlignedVec::<16>::new();
                    for row in self
                        .db
                        .rows
                        .prefix_iter(txn, &prefix)
                        .map_err(LmdbTxError::Heed)?
                    {
                        let (key, bytes) = row.map_err(LmdbTxError::Heed)?;
                        if rows.len() == max_entries {
                            return Ok(Err(TerminalResolverJournalError::LookupCapacityExceeded {
                                max_entries,
                            }));
                        }
                        rows.push(
                            decode_indexed_entry(
                                &self.db.namespace,
                                key,
                                bytes,
                                Some(&mut scratch),
                            )
                            .map_err(|e| LmdbTxError::Other(e.to_string()))?,
                        );
                    }
                    rows.sort_by_key(|e| e.sequence);
                    Ok(Ok(rows))
                })
                .map_err(storage)?
        }
        fn read_run_for_type_bounded(
            &self,
            saga_type: &str,
            saga_id: SagaId,
            saga_started_at_millis: u64,
            max_entries: usize,
        ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
            let prefix = run_key(
                &self.db.namespace,
                &(saga_id.get(), saga_type.into(), saga_started_at_millis),
            )
            .map_err(storage)?;
            self.db
                .with_read_txn(|txn| {
                    let mut rows = Vec::new();
                    let mut scratch = rkyv::util::AlignedVec::<16>::new();
                    for row in self
                        .db
                        .rows
                        .prefix_iter(txn, &prefix)
                        .map_err(LmdbTxError::Heed)?
                    {
                        let (key, bytes) = row.map_err(LmdbTxError::Heed)?;
                        if rows.len() == max_entries {
                            return Ok(Err(TerminalResolverJournalError::LookupCapacityExceeded {
                                max_entries,
                            }));
                        }
                        rows.push(
                            decode_indexed_entry(
                                &self.db.namespace,
                                key,
                                bytes,
                                Some(&mut scratch),
                            )
                            .map_err(|e| LmdbTxError::Other(e.to_string()))?,
                        );
                    }
                    rows.sort_by_key(|e| e.sequence);
                    Ok(Ok(rows))
                })
                .map_err(storage)?
        }
        fn read_all(
            &self,
        ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
            self.db
                .with_read_txn(|txn| {
                    let mut rows = Vec::new();
                    let mut scratch = rkyv::util::AlignedVec::<16>::new();
                    for row in self
                        .db
                        .rows
                        .prefix_iter(txn, &self.db.namespace)
                        .map_err(LmdbTxError::Heed)?
                    {
                        let (key, bytes) = row.map_err(LmdbTxError::Heed)?;
                        rows.push(
                            decode_indexed_entry(
                                &self.db.namespace,
                                key,
                                bytes,
                                Some(&mut scratch),
                            )
                            .map_err(|e| LmdbTxError::Other(e.to_string()))?,
                        );
                    }
                    rows.sort_by_key(|e| e.sequence);
                    Ok(rows)
                })
                .map_err(storage)
        }
        fn visit_unresolved_runs_for_saga_type(
            &self,
            saga_type: &str,
            visitor: &mut dyn FnMut(
                &TerminalResolverJournalEntry,
            ) -> Result<(), TerminalResolverJournalError>,
        ) -> Result<(), TerminalResolverJournalError> {
            self.db
                .with_read_txn(|txn| {
                    let mut scratch = rkyv::util::AlignedVec::<16>::new();
                    for run in self
                        .db
                        .unresolved
                        .prefix_iter(txn, &self.db.namespace)
                        .map_err(LmdbTxError::Heed)?
                    {
                        let (key, _) = run.map_err(LmdbTxError::Heed)?;
                        if !saga_type_matches(&self.db.namespace, key, saga_type)
                            .map_err(LmdbTxError::Other)?
                        {
                            continue;
                        }
                        for row in self
                            .db
                            .rows
                            .prefix_iter(txn, key)
                            .map_err(LmdbTxError::Heed)?
                        {
                            let (row_key, bytes) = row.map_err(LmdbTxError::Heed)?;
                            let entry = decode_indexed_entry(
                                &self.db.namespace,
                                row_key,
                                bytes,
                                Some(&mut scratch),
                            )
                            .map_err(|e| LmdbTxError::Other(e.to_string()))?;
                            if let Err(err) = visitor(&entry) {
                                return Ok(Err(err));
                            }
                        }
                    }
                    Ok(Ok(()))
                })
                .map_err(storage)?
        }
        fn compact_terminal_detail(
            &self,
            batch_limit: usize,
        ) -> Result<usize, TerminalResolverJournalError> {
            self.db
                .maintain(
                    None,
                    batch_limit,
                    |key, bytes, summary, scratch| {
                        decide_resolver_compaction_row(
                            &self.db.namespace,
                            key,
                            bytes,
                            summary,
                            scratch,
                        )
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
                    |key, bytes, summary, scratch| {
                        decide_resolver_compaction_row(
                            &self.db.namespace,
                            key,
                            bytes,
                            summary,
                            scratch,
                        )
                    },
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
    fn archived_event_context(
        event: &crate::events::ArchivedSagaChoreographyEvent,
    ) -> &crate::context::ArchivedSagaContext {
        use crate::events::ArchivedSagaChoreographyEvent as E;
        match event {
            E::SagaStarted { context, .. }
            | E::SagaCompleted { context }
            | E::SagaFailed { context, .. }
            | E::StepStarted { context }
            | E::StepAccepted { context, .. }
            | E::StepCompleted { context, .. }
            | E::StepFailed { context, .. }
            | E::CompensationRequested { context, .. }
            | E::CompensationStarted { context }
            | E::CompensationAccepted { context, .. }
            | E::CompensationCompleted { context }
            | E::CompensationFailed { context, .. }
            | E::SagaQuarantined { context, .. } => context,
        }
    }
    fn decide_resolver_compaction_row(
        namespace: &str,
        key: &str,
        bytes: &[u8],
        summary: &RunSummary,
        scratch: &mut rkyv::util::AlignedVec<16>,
    ) -> Result<RowDisposition, String> {
        let (run_prefix, seq) = parse_row_key(key)?;
        with_archived_rkyv::<TerminalResolverJournalEntry, _>(bytes, Some(scratch), |archived| {
            let ctx = archived_event_context(&archived.event);
            validate_archived_saga_context(ctx)?;
            if archived.sequence.to_native() != seq
                || !run_key_matches_parts(
                    namespace,
                    run_prefix,
                    ctx.saga_id.0.to_native(),
                    &ctx.saga_type,
                    ctx.saga_started_at_millis.to_native(),
                )?
            {
                return Err("resolver index row identity mismatch".into());
            }
            let keep = summary.phase == 2
                && match &archived.event {
                    crate::events::ArchivedSagaChoreographyEvent::StepCompleted { .. }
                    | crate::events::ArchivedSagaChoreographyEvent::StepAccepted { .. }
                    | crate::events::ArchivedSagaChoreographyEvent::CompensationRequested {
                        ..
                    }
                    | crate::events::ArchivedSagaChoreographyEvent::CompensationCompleted {
                        ..
                    } => true,
                    crate::events::ArchivedSagaChoreographyEvent::StepFailed {
                        requires_compensation,
                        ..
                    } => *requires_compensation,
                    _ => false,
                };
            Ok(if keep {
                RowDisposition::Keep
            } else {
                RowDisposition::Delete
            })
        })
    }
    fn decode_indexed_entry(
        namespace: &str,
        key: &str,
        bytes: &[u8],
        scratch: Option<&mut rkyv::util::AlignedVec<16>>,
    ) -> Result<TerminalResolverJournalEntry, TerminalResolverJournalError> {
        let entry: TerminalResolverJournalEntry =
            decode_rkyv_with_scratch(bytes, scratch).map_err(storage)?;
        validate_saga_context(entry.event.context()).map_err(storage)?;
        let (run_prefix, seq) = parse_row_key(key).map_err(storage)?;
        if seq != entry.sequence
            || !run_key_matches_parts(
                namespace,
                run_prefix,
                entry.event.context().saga_id.get(),
                entry.event.context().saga_type.as_ref(),
                entry.event.context().saga_started_at_millis,
            )
            .map_err(storage)?
        {
            return Err(storage("resolver index row identity mismatch"));
        }
        Ok(entry)
    }
}

#[cfg(all(test, feature = "lmdb"))]
mod tests {
    use super::lmdb::LmdbTerminalResolverJournal;
    use super::{TerminalResolverJournal, TerminalResolverJournalError};
    use crate::{DeterministicContextBuilder, saga_started};

    const TEST_TYPE: &str = "order_lifecycle";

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
                TEST_TYPE,
            )
            .unwrap_or_else(|err| panic!("resolver open failed at iteration {iteration}: {err}"));
            drop(journal);
        }
    }

    #[test]
    fn resolver_journal_preserves_rows_after_drop_and_reopen() {
        let dir = tempfile::tempdir().expect("tempdir should open");
        let journal = LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap();
        let sequence = journal.append(event(100)).unwrap();
        drop(journal);

        let journal = LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap();
        let rows = journal.read_all().expect("rows should read back");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].sequence, sequence);
        assert!(matches!(
            &rows[0].event,
            crate::SagaChoreographyEvent::SagaStarted { context, .. }
                if context.saga_id == crate::SagaId::new(100)
        ));
        let saga_rows = journal
            .read_saga_for_type_bounded(TEST_TYPE, crate::SagaId::new(100), usize::MAX)
            .unwrap();
        assert_eq!(saga_rows.len(), 1);
        assert_eq!(saga_rows[0].sequence, sequence);
        assert_eq!(journal.append(event(101)).unwrap(), sequence + 1);
    }

    #[test]
    fn resolver_journal_double_open_drop_and_reopen() {
        let dir = tempfile::tempdir().expect("tempdir should open");
        let journal = LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap();
        let second_journal = LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap();
        drop(journal);
        drop(second_journal);

        let journal = LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap();
        assert!(journal.read_all().unwrap().is_empty());
        assert_eq!(journal.append(event(100)).unwrap(), 1);
    }

    #[test]
    fn resolver_journal_drop_preserves_other_same_path_owners() {
        let dir = tempfile::tempdir().expect("tempdir should open");
        let first = LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap();
        let second = LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap();
        drop(first);

        assert_eq!(second.append(event(100)).unwrap(), 1);
        assert_eq!(second.read_all().unwrap().len(), 1);
        let third = LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE)
            .expect("third open should succeed while the second owner is alive");
        assert_eq!(third.read_all().unwrap().len(), 1);
        drop(second);
        assert_eq!(third.append(event(101)).unwrap(), 2);
        drop(third);

        let reopened = LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap();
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
                        let journal = LmdbTerminalResolverJournal::open(path, TEST_TYPE).unwrap();
                        let saga_id = worker * 100 + iteration;
                        journal.append(event(saga_id)).unwrap();
                        assert_eq!(
                            journal
                                .read_saga_for_type_bounded(
                                    TEST_TYPE,
                                    crate::SagaId::new(saga_id),
                                    usize::MAX,
                                )
                                .unwrap()
                                .len(),
                            1
                        );
                    }
                });
            }
        });
        let journal = LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap();
        assert_eq!(journal.read_all().unwrap().len(), 400);
    }

    #[test]
    fn resolver_journal_failed_open_releases_env_ownership() {
        let dir = tempfile::tempdir().expect("tempdir should open");
        let env = unsafe {
            shared_lmdb::heed::EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(4)
                .map_size(256 * 1024 * 1024)
                .open(dir.path())
        }
        .unwrap();
        let mut wtxn = env.write_txn().unwrap();
        let meta = env
            .create_database::<shared_lmdb::heed::types::Str, shared_lmdb::heed::types::Str>(
                &mut wtxn,
                Some("resolver_meta"),
            )
            .unwrap();
        meta.put(&mut wtxn, "schema_version", "unsupported")
            .unwrap();
        wtxn.commit().unwrap();
        let _ = env.prepare_for_closing();

        for _ in 0..2 {
            let err = LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE)
                .expect_err("incompatible schema must fail");
            assert!(
                err.to_string()
                    .contains("incompatible terminal resolver journal schema")
            );
            assert!(
                shared_lmdb::heed::env_closing_event(dir.path().canonicalize().unwrap()).is_none()
            );
        }
    }

    #[test]
    fn resolver_journal_sequence_exhaustion_is_error() {
        let dir = tempfile::tempdir().unwrap();
        let journal = LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap();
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
        let journal = LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap();
        assert_eq!(journal.append(event(1)).unwrap(), 1);
        let before = journal.raw_rows_for_test();
        journal.seed_next_sequence_for_test(1);

        let result = journal.append(event(2));
        assert!(result.is_err(), "existing key must not be overwritten");
        assert_eq!(before, journal.raw_rows_for_test());
    }

    #[test]
    fn lmdb_append_batch_rolls_back_write_failures_at_every_row() {
        use crate::lmdb_owner::{LmdbEnvOwner, run_key};

        let batch = [1, 2, 3].map(event);
        for failed_row in &batch {
            let dir = tempfile::tempdir().unwrap();
            let journal = LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap();
            let (_, namespace) = journal.storage_namespace_id().unwrap();
            let key = run_key(&namespace, &super::context_key(failed_row.context())).unwrap();
            {
                let mut owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
                let runs = owner.ensure_schema_tables().unwrap().resolver_runs;
                let mut txn = owner.env().write_txn().unwrap();
                // Loading this summary fails after earlier rows have been staged in LMDB.
                runs.put(&mut txn, &key, b"").unwrap();
                txn.commit().unwrap();
            }
            assert!(journal.append_batch(&batch).is_err());
            drop(journal);

            let journal = LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap();
            assert!(journal.read_all().unwrap().is_empty());
            assert_eq!(journal.max_run_start_millis().unwrap(), 0);
            {
                let mut owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
                let runs = owner.ensure_schema_tables().unwrap().resolver_runs;
                let mut txn = owner.env().write_txn().unwrap();
                assert!(runs.delete(&mut txn, &key).unwrap());
                txn.commit().unwrap();
            }
            assert_eq!(journal.append_batch(&batch).unwrap(), vec![1, 2, 3]);
        }
    }
}

#[cfg(test)]
mod wave1c_tests {
    use super::*;
    use crate::DeterministicContextBuilder;

    const TEST_TYPE: &str = "order_lifecycle";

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
            .visit_unresolved_runs_for_saga_type(TEST_TYPE, &mut |_entry| {
                count += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(count, 2);
        assert_eq!(journal.compact_terminal_detail(1).unwrap(), 1);
        assert_eq!(journal.prune_resolved_before(u64::MAX, 1).unwrap(), 1);
        assert!(
            !journal
                .read_saga_for_type_bounded(TEST_TYPE, SagaId::new(0), usize::MAX)
                .unwrap()
                .is_empty()
        );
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
        while journal.compact_terminal_detail(1).unwrap() != 0 {}
        let failed = journal
            .read_saga_for_type_bounded(TEST_TYPE, SagaId::new(0), usize::MAX)
            .unwrap();
        assert_eq!(failed.len(), 2);
        assert!(
            failed
                .iter()
                .any(|e| matches!(e.event, SagaChoreographyEvent::StepCompleted { .. }))
        );
        assert_eq!(
            journal
                .read_saga_for_type_bounded(TEST_TYPE, SagaId::new(1), usize::MAX)
                .unwrap()
                .len(),
            4
        );
        let mut visits = 0;
        journal
            .visit_unresolved_runs_for_saga_type(TEST_TYPE, &mut |_| {
                visits += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(visits, 8);
        assert_eq!(journal.prune_resolved_before(u64::MAX, 1).unwrap(), 1);
        assert_eq!(
            journal
                .read_saga_for_type_bounded(TEST_TYPE, SagaId::new(2), usize::MAX)
                .unwrap()
                .len(),
            4
        );
        assert!(
            journal
                .visit_unresolved_runs_for_saga_type(TEST_TYPE, &mut |_| Err(storage(
                    "visitor stop"
                )))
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
            &lmdb::LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap(),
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
        assert!(
            journal
                .read_saga_for_type_bounded(TEST_TYPE, SagaId::new(1), usize::MAX)
                .unwrap()
                .is_empty()
        );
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
        assert_eq!(journal.compact_terminal_detail(usize::MAX).unwrap(), 256);
        assert_eq!(journal.read_all().unwrap().len(), 344);
        assert_eq!(journal.compact_terminal_detail(256).unwrap(), 44);
        assert_eq!(journal.compact_terminal_detail(256).unwrap(), 0);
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
        run_batch_bound(&lmdb::LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap());
    }
    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_partial_compaction_resumes_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let journal = lmdb::LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap();
        let e = start(1);
        let context = e.context().clone();
        for _ in 0..600 {
            journal.append(e.clone()).unwrap();
        }
        journal
            .append(SagaChoreographyEvent::SagaCompleted { context })
            .unwrap();
        assert_eq!(journal.compact_terminal_detail(256).unwrap(), 1);
        assert_eq!(journal.read_all().unwrap().len(), 345);
        drop(journal);
        let journal = lmdb::LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap();
        assert_eq!(journal.compact_terminal_detail(256).unwrap(), 1);
        assert_eq!(journal.read_all().unwrap().len(), 89);
        assert_eq!(journal.compact_terminal_detail(256).unwrap(), 1);
        assert_eq!(journal.read_all().unwrap().len(), 1);
        assert_eq!(journal.append(start(2)).unwrap(), 602);
    }
    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_index_identity_mismatch_is_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let journal = lmdb::LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap();
        let sequence = journal.append(start(1)).unwrap();
        let owner = crate::lmdb_owner::LmdbEnvOwner::acquire(dir.path()).unwrap();
        let mut txn = owner.env().write_txn().unwrap();
        let rows = owner
            .env()
            .open_database::<shared_lmdb::heed::types::Str, shared_lmdb::heed::types::Bytes>(
                &txn,
                Some("resolver_events"),
            )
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
        assert!(
            journal
                .read_saga_for_type_bounded(TEST_TYPE, SagaId::new(1), usize::MAX)
                .is_err()
        );
        assert!(
            journal
                .visit_unresolved_runs_for_saga_type(TEST_TYPE, &mut |_| Ok(()))
                .is_err()
        );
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
        assert!(
            journal
                .read_saga_for_type_bounded(TEST_TYPE, SagaId::new(1), usize::MAX)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            journal
                .read_saga_for_type_bounded(TEST_TYPE, SagaId::new(0), usize::MAX)
                .unwrap()
                .len(),
            1
        );
    }
    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_streaming_and_bounded_maintenance() {
        let dir = tempfile::tempdir().unwrap();
        exercise(&lmdb::LmdbTerminalResolverJournal::open(dir.path(), TEST_TYPE).unwrap());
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
    fn lmdb_type_scoped_reads_and_open_isolation() {
        let ns_dir = tempfile::tempdir().unwrap();
        let wf_a = lmdb::LmdbTerminalResolverJournal::open(ns_dir.path(), "wf_a").unwrap();
        let wf_b = lmdb::LmdbTerminalResolverJournal::open(ns_dir.path(), "wf_b").unwrap();
        assert!(lmdb::LmdbTerminalResolverJournal::open(ns_dir.path(), "").is_err());
        assert_eq!(wf_a.append(start_typed("wf_a", 42, 10)).unwrap(), 1);
        assert_eq!(wf_b.append(start_typed("wf_b", 42, 10)).unwrap(), 1);
        assert!(wf_a.append(start_typed("wf_b", 43, 10)).is_err());
        assert_eq!(wf_a.read_all().unwrap().len(), 1);
        assert_eq!(wf_b.read_all().unwrap().len(), 1);
        assert_eq!(
            wf_a.read_saga_for_type_bounded("wf_a", SagaId::new(42), usize::MAX)
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            wf_b.read_saga_for_type_bounded("wf_b", SagaId::new(42), usize::MAX)
                .unwrap()
                .len(),
            1
        );
        let mut a_unresolved = 0;
        wf_a.visit_unresolved_runs_for_saga_type("wf_a", &mut |_| {
            a_unresolved += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(a_unresolved, 1);
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_refuses_legacy_unscoped_r_history() {
        let dir = tempfile::tempdir().unwrap();
        {
            let owner = crate::lmdb_owner::LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
            let mut txn = owner.env().write_txn().unwrap();
            let meta = owner
                .env()
                .open_database::<shared_lmdb::heed::types::Str, shared_lmdb::heed::types::Str>(
                    &txn,
                    Some("meta"),
                )
                .unwrap()
                .unwrap();
            meta.put(&mut txn, "resolver:r:next_sequence", "2").unwrap();
            txn.commit().unwrap();
        }
        let err = lmdb::LmdbTerminalResolverJournal::open(dir.path(), "wf_a").unwrap_err();
        assert!(err.to_string().contains("\"r:\""));
        let wf_b_err = lmdb::LmdbTerminalResolverJournal::open(dir.path(), "wf_b").unwrap_err();
        assert!(wf_b_err.to_string().contains("\"r:\""));
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_resolver_open_options_and_arc_impl_work() {
        use std::sync::Arc;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let opts = lmdb::LmdbOpenOptions::new(16 * 1024 * 1024)
            .with_max_readers(32)
            .with_maintenance(lmdb::LmdbMaintenanceConfig::new(
                Duration::from_millis(15),
                16,
            ));
        let journal = Arc::new(
            lmdb::LmdbTerminalResolverJournal::open_with_options(dir.path(), "wf_opts", opts)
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
        while journal
            .read_saga_for_type_bounded("wf_opts", SagaId::new(10), 10)
            .unwrap()
            .len()
            > 1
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
        let opts = lmdb::LmdbOpenOptions::default().with_maintenance(
            lmdb::LmdbMaintenanceConfig::new(Duration::from_millis(15), 16),
        );
        let journal =
            lmdb::LmdbTerminalResolverJournal::open_with_options(dir.path(), "wf_corrupt", opts)
                .unwrap();
        let e = start_typed("wf_corrupt", 1, 10);
        let ctx = e.context().clone();
        let start_seq = journal.append(e).unwrap();
        let owner = crate::lmdb_owner::LmdbEnvOwner::acquire(dir.path()).unwrap();
        let corrupt_bytes = b"not-valid-rkyv";
        let corrupted_key = {
            let mut txn = owner.env().write_txn().unwrap();
            let rows = owner
                .env()
                .open_database::<shared_lmdb::heed::types::Str, shared_lmdb::heed::types::Bytes>(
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

        let rtxn = owner.env().read_txn().unwrap();
        let rows = owner
            .env()
            .open_database::<shared_lmdb::heed::types::Str, shared_lmdb::heed::types::Bytes>(
                &rtxn,
                Some("resolver_events"),
            )
            .unwrap()
            .unwrap();
        let stored = rows
            .get(&rtxn, &corrupted_key)
            .unwrap()
            .expect("corrupted row must survive background maintenance");
        assert_eq!(stored, corrupt_bytes);
        drop(rtxn);

        assert!(journal.compact_terminal_detail(16).is_err());
        let rtxn = owner.env().read_txn().unwrap();
        let rows = owner
            .env()
            .open_database::<shared_lmdb::heed::types::Str, shared_lmdb::heed::types::Bytes>(
                &rtxn,
                Some("resolver_events"),
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            rows.get(&rtxn, &corrupted_key).unwrap(),
            Some(corrupt_bytes.as_slice())
        );
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_resolver_compaction_rejects_sequence_and_identity_mismatch_for_completed_runs() {
        let dir = tempfile::tempdir().unwrap();
        let journal = lmdb::LmdbTerminalResolverJournal::open(dir.path(), "wf_ok").unwrap();
        let start_ev = start_typed("wf_ok", 1, 10);
        let ctx = start_ev.context().clone();
        let start_seq = journal.append(start_ev).unwrap();
        journal
            .append(SagaChoreographyEvent::SagaCompleted { context: ctx })
            .unwrap();

        let owner = crate::lmdb_owner::LmdbEnvOwner::acquire(dir.path()).unwrap();
        let target_key = {
            let mut txn = owner.env().write_txn().unwrap();
            let rows = owner
                .env()
                .open_database::<shared_lmdb::heed::types::Str, shared_lmdb::heed::types::Bytes>(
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
                .unwrap();
            let mismatched = rkyv::to_bytes::<rkyv::rancor::Error>(&TerminalResolverJournalEntry {
                sequence: start_seq + 99,
                event: start_typed("wf_wrong", 2, 20),
            })
            .unwrap();
            rows.put(&mut txn, &key, &mismatched).unwrap();
            txn.commit().unwrap();
            key
        };
        assert!(
            journal.compact_terminal_detail(16).is_err(),
            "completed-phase compaction must reject sequence/identity mismatch"
        );
        let rtxn = owner.env().read_txn().unwrap();
        let rows = owner
            .env()
            .open_database::<shared_lmdb::heed::types::Str, shared_lmdb::heed::types::Bytes>(
                &rtxn,
                Some("resolver_events"),
            )
            .unwrap()
            .unwrap();
        assert!(rows.get(&rtxn, &target_key).unwrap().is_some());
    }

    #[test]
    fn memory_append_batch_is_atomic_and_handles_empty() {
        let journal = InMemoryTerminalResolverJournal::with_capacity(4, 1);
        assert!(journal.append_batch(&[]).unwrap().is_empty());
        // Two distinct active runs exceed protected capacity 1 -> whole batch rejected.
        let err = journal.append_batch(&[start_typed("wf_a", 1, 10), start_typed("wf_b", 2, 10)]);
        assert!(err.is_err());
        assert!(journal.read_all().unwrap().is_empty());

        // Start + Complete for the same run finishes ordinary -> net 0 unresolved.
        let e = start_typed("wf_a", 3, 20);
        let ctx = e.context().clone();
        let seqs = journal
            .append_batch(&[e, SagaChoreographyEvent::SagaCompleted { context: ctx }])
            .unwrap();
        assert_eq!(seqs, vec![1, 2]);
        assert_eq!(journal.read_all().unwrap().len(), 2);
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_append_batch_persists_atomically_and_handles_exhaustion() {
        let dir = tempfile::tempdir().unwrap();
        let journal = lmdb::LmdbTerminalResolverJournal::open(dir.path(), "wf_batch").unwrap();
        assert!(journal.append_batch(&[]).unwrap().is_empty());

        journal.seed_next_sequence_for_test(u64::MAX);
        let e1 = start_typed("wf_batch", 1, 10);
        let e2 = start_typed("wf_batch", 2, 10);
        assert!(matches!(
            journal.append_batch(&[e1, e2]),
            Err(TerminalResolverJournalError::SequenceExhausted)
        ));
        assert!(journal.read_all().unwrap().is_empty());

        journal.seed_next_sequence_for_test(1);
        let s = start_typed("wf_batch", 10, 50);
        let ctx = s.context().clone();
        let seqs = journal
            .append_batch(&[
                s,
                SagaChoreographyEvent::StepStarted {
                    context: ctx.clone(),
                },
                SagaChoreographyEvent::SagaCompleted { context: ctx },
            ])
            .unwrap();
        assert_eq!(seqs, vec![1, 2, 3]);
        assert_eq!(
            journal
                .read_saga_for_type_bounded("wf_batch", SagaId::new(10), usize::MAX)
                .unwrap()
                .len(),
            3
        );
        assert_eq!(journal.max_run_start_millis().unwrap(), 50);
    }

    #[test]
    fn memory_read_run_for_type_bounded_ignores_sibling_generations() {
        let journal = InMemoryTerminalResolverJournal::for_saga_type("wf_gen").unwrap();
        for started_at in [10u64, 20, 30] {
            let s = start_typed("wf_gen", 7, started_at);
            let ctx = s.context().clone();
            journal
                .append_batch(&[s, SagaChoreographyEvent::SagaCompleted { context: ctx }])
                .unwrap();
        }
        // 6 total rows across 3 sibling runs -> saga-wide bounded read with max_entries=2 fails,
        // while exact-run bounded read succeeds cleanly.
        assert!(
            journal
                .read_saga_for_type_bounded("wf_gen", SagaId::new(7), 2)
                .is_err()
        );
        let run = journal
            .read_run_for_type_bounded("wf_gen", SagaId::new(7), 20, 2)
            .unwrap();
        assert_eq!(run.len(), 2);
        assert!(
            run.iter()
                .all(|e| e.event.context().saga_started_at_millis == 20)
        );
        assert!(
            journal
                .read_run_for_type_bounded("wf_gen", SagaId::new(7), 20, 1)
                .is_err()
        );
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_read_run_for_type_bounded_ignores_sibling_generations() {
        let dir = tempfile::tempdir().unwrap();
        let journal = lmdb::LmdbTerminalResolverJournal::open(dir.path(), "wf_gen").unwrap();
        for started_at in [10u64, 20, 30] {
            let s = start_typed("wf_gen", 7, started_at);
            let ctx = s.context().clone();
            journal
                .append_batch(&[s, SagaChoreographyEvent::SagaCompleted { context: ctx }])
                .unwrap();
        }
        assert!(
            journal
                .read_saga_for_type_bounded("wf_gen", SagaId::new(7), 2)
                .is_err()
        );
        let run = journal
            .read_run_for_type_bounded("wf_gen", SagaId::new(7), 20, 2)
            .unwrap();
        assert_eq!(run.len(), 2);
        assert!(
            run.iter()
                .all(|e| e.event.context().saga_started_at_millis == 20)
        );
        assert!(
            journal
                .read_run_for_type_bounded("wf_gen", SagaId::new(7), 20, 1)
                .is_err()
        );
    }

    #[test]
    fn memory_for_saga_type_and_append_batch_terminal_capacity() {
        assert!(InMemoryTerminalResolverJournal::for_saga_type("").is_err());
        assert!(InMemoryTerminalResolverJournal::for_saga_type("bad topic").is_err());
        let scoped = InMemoryTerminalResolverJournal::for_saga_type("wf_only").unwrap();
        assert!(scoped.append(start_typed("wf_other", 1, 10)).is_err());
        assert!(
            scoped
                .append_batch(&[start_typed("wf_other", 1, 10)])
                .is_err()
        );
        assert!(scoped.append(start_typed("", 1, 10)).is_err());

        let capped = InMemoryTerminalResolverJournal::with_capacity(2, 8);
        let mut events = Vec::new();
        for id in 1u64..=4 {
            let s = start_typed("wf_cap", id, id * 10);
            let mut ctx = s.context().clone();
            ctx.event_timestamp_millis = id * 100;
            events.push(s);
            events.push(SagaChoreographyEvent::SagaCompleted { context: ctx });
        }
        capped.append_batch(&events).unwrap();
        assert!(
            capped
                .read_saga_for_type_bounded("wf_cap", SagaId::new(1), 10)
                .unwrap()
                .is_empty()
        );
        assert!(
            capped
                .read_saga_for_type_bounded("wf_cap", SagaId::new(2), 10)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            capped
                .read_saga_for_type_bounded("wf_cap", SagaId::new(3), 10)
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            capped
                .read_saga_for_type_bounded("wf_cap", SagaId::new(4), 10)
                .unwrap()
                .len(),
            2
        );
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_rejects_corrupt_saga_context_invariants_on_decode() {
        let dir = tempfile::tempdir().unwrap();
        let journal = lmdb::LmdbTerminalResolverJournal::open(dir.path(), "wf_inv").unwrap();
        let good = start_typed("wf_inv", 5, 100);
        let seq = journal.append(good).unwrap();

        let owner = crate::lmdb_owner::LmdbEnvOwner::acquire(dir.path()).unwrap();
        let key = {
            let txn = owner.env().read_txn().unwrap();
            let rows = owner
                .env()
                .open_database::<shared_lmdb::heed::types::Str, shared_lmdb::heed::types::Bytes>(
                    &txn,
                    Some("resolver_events"),
                )
                .unwrap()
                .unwrap();
            rows.iter(&txn)
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .0
                .to_owned()
        };
        let mut bad_ctx = start_typed("wf_inv", 5, 100).context().clone();
        bad_ctx.step_name = "".into();
        let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(&TerminalResolverJournalEntry {
            sequence: seq,
            event: crate::saga_started(bad_ctx, vec![]),
        })
        .unwrap();
        {
            let mut txn = owner.env().write_txn().unwrap();
            let rows = owner
                .env()
                .open_database::<shared_lmdb::heed::types::Str, shared_lmdb::heed::types::Bytes>(
                    &txn,
                    Some("resolver_events"),
                )
                .unwrap()
                .unwrap();
            rows.put(&mut txn, &key, &encoded).unwrap();
            txn.commit().unwrap();
        }
        assert!(
            journal.read_all().is_err(),
            "decoded SagaContext with empty step_name must fail closed"
        );
    }

    fn failed_run_compaction_keeps_comp_and_primary_failure(
        journal: &impl TerminalResolverJournal,
    ) {
        let s = start_typed("wf_fail", 42, 100);
        let ctx = s.context().clone();
        let mut comp_ctx = ctx.clone();
        comp_ctx.step_name = "reserve".into();
        let mut req_fail_ctx = ctx.clone();
        req_fail_ctx.step_name = "charge".into();
        let mut non_req_fail_ctx = ctx.clone();
        non_req_fail_ctx.step_name = "notify".into();

        journal
            .append_batch(&[
                s,
                SagaChoreographyEvent::StepCompleted {
                    context: comp_ctx.clone(),
                    output: vec![1],
                    saga_input: vec![],
                    compensation_available: true,
                    has_declared_effect: false,
                },
                SagaChoreographyEvent::StepFailed {
                    context: req_fail_ctx.clone(),
                    participant_id: "billing".into(),
                    error_code: None,
                    error: "declined".into(),
                    requires_compensation: true,
                },
                SagaChoreographyEvent::StepFailed {
                    context: non_req_fail_ctx.clone(),
                    participant_id: "notifier".into(),
                    error_code: None,
                    error: "ignored".into(),
                    requires_compensation: false,
                },
                SagaChoreographyEvent::CompensationCompleted {
                    context: comp_ctx.clone(),
                },
                SagaChoreographyEvent::SagaFailed {
                    context: ctx.clone(),
                    reason: "declined".into(),
                    failure: None,
                },
            ])
            .unwrap();

        assert_eq!(journal.compact_terminal_detail(16).unwrap(), 1);
        let retained = journal
            .read_saga_for_type_bounded("wf_fail", SagaId::new(42), usize::MAX)
            .unwrap();
        assert!(
            retained
                .iter()
                .any(|e| matches!(e.event, SagaChoreographyEvent::CompensationCompleted { .. })),
            "CompensationCompleted must survive failed-run compaction"
        );
        assert!(
            retained.iter().any(|e| matches!(
                e.event,
                SagaChoreographyEvent::StepFailed {
                    requires_compensation: true,
                    ..
                }
            )),
            "StepFailed(requires_compensation=true) must survive failed-run compaction"
        );
        assert!(
            !retained.iter().any(|e| matches!(
                e.event,
                SagaChoreographyEvent::StepFailed {
                    requires_compensation: false,
                    ..
                }
            )),
            "StepFailed(requires_compensation=false) should be compacted away"
        );
        assert!(
            retained
                .iter()
                .any(|e| matches!(e.event, SagaChoreographyEvent::SagaFailed { .. })),
            "SagaFailed fence must survive compaction"
        );
    }

    fn failed_run_compaction_retains_compensation_requested(
        journal: &impl TerminalResolverJournal,
    ) {
        let ctx = crate::DeterministicContextBuilder::default()
            .with_saga_type("wf_fail_req")
            .with_saga_id(43)
            .with_started_at_millis(100)
            .with_event_at_millis(100)
            .build();
        journal
            .append_batch(&[
                start_typed("wf_fail_req", 43, 100),
                SagaChoreographyEvent::CompensationRequested {
                    context: ctx.next_step_unchecked(crate::TERMINAL_RESOLVER_STEP),
                    failed_step: "charge".into(),
                    reason: "rollback".into(),
                    failure: crate::SagaFailureDetails::new("charge", "pay", None, "declined", 101),
                    steps_to_compensate: vec!["reserve".into()],
                },
                SagaChoreographyEvent::CompensationCompleted {
                    context: ctx.next_step_unchecked("reserve"),
                },
                SagaChoreographyEvent::SagaFailed {
                    context: ctx.next_step_unchecked(crate::TERMINAL_RESOLVER_STEP),
                    reason: "declined".into(),
                    failure: None,
                },
            ])
            .unwrap();
        let _ = journal.compact_terminal_detail(16).unwrap();
        let retained = journal
            .read_saga_for_type_bounded("wf_fail_req", SagaId::new(43), usize::MAX)
            .unwrap();
        assert!(
            retained
                .iter()
                .any(|e| matches!(e.event, SagaChoreographyEvent::CompensationRequested { .. })),
            "CompensationRequested must survive failed-run compaction"
        );
    }

    #[test]
    fn memory_failed_run_compaction_retains_compensation_requested() {
        failed_run_compaction_retains_compensation_requested(
            &InMemoryTerminalResolverJournal::default(),
        );
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_failed_run_compaction_retains_compensation_requested() {
        let dir = tempfile::tempdir().unwrap();
        failed_run_compaction_retains_compensation_requested(
            &lmdb::LmdbTerminalResolverJournal::open(dir.path(), "wf_fail_req").unwrap(),
        );
    }

    #[test]
    fn memory_failed_run_compaction_keeps_compensation_and_primary_failure() {
        failed_run_compaction_keeps_comp_and_primary_failure(
            &InMemoryTerminalResolverJournal::default(),
        );
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_failed_run_compaction_keeps_compensation_and_primary_failure() {
        let dir = tempfile::tempdir().unwrap();
        failed_run_compaction_keeps_comp_and_primary_failure(
            &lmdb::LmdbTerminalResolverJournal::open(dir.path(), "wf_fail").unwrap(),
        );
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_visit_unresolved_preserves_typed_visitor_error() {
        let dir = tempfile::tempdir().unwrap();
        let journal = lmdb::LmdbTerminalResolverJournal::open(dir.path(), "wf_err").unwrap();
        journal.append(start_typed("wf_err", 1, 100)).unwrap();
        let err = journal
            .visit_unresolved_runs_for_saga_type("wf_err", &mut |_| {
                Err(TerminalResolverJournalError::LookupCapacityExceeded { max_entries: 7 })
            })
            .unwrap_err();
        assert_eq!(
            err,
            TerminalResolverJournalError::LookupCapacityExceeded { max_entries: 7 }
        );
    }

    fn rejects_invalid_saga_context_without_affecting_high_water(
        journal: &impl TerminalResolverJournal,
        saga_type: &str,
    ) {
        let over_max = crate::context::MAX_OBSERVABLE_RUN_START_MILLIS + 1;
        let bad_cases = [
            crate::SagaContext::from_parts_unchecked(
                SagaId::new(1),
                saga_type,
                "start",
                1,
                1,
                1,
                0,
                0,
                [0; 32],
                0,
                10,
            ),
            crate::SagaContext::from_parts_unchecked(
                SagaId::new(2),
                saga_type,
                "start",
                2,
                2,
                2,
                0,
                0,
                [0; 32],
                over_max,
                10,
            ),
            crate::SagaContext::from_parts_unchecked(
                SagaId::new(3),
                saga_type,
                "",
                3,
                3,
                3,
                0,
                0,
                [0; 32],
                50,
                10,
            ),
            crate::SagaContext::from_parts_unchecked(
                SagaId::new(4),
                "bad topic",
                "start",
                4,
                4,
                4,
                0,
                0,
                [0; 32],
                60,
                10,
            ),
        ];

        for ctx in bad_cases {
            let ev = crate::saga_started(ctx, vec![]);
            assert!(
                journal.append(ev.clone()).is_err(),
                "append must reject invalid context"
            );
            assert!(
                journal.append_batch(&[ev]).is_err(),
                "append_batch must reject invalid context"
            );
        }

        let valid = start_typed(saga_type, 10, 500);
        let invalid = crate::saga_started(
            crate::SagaContext::from_parts_unchecked(
                SagaId::new(11),
                saga_type,
                "start",
                11,
                11,
                11,
                0,
                0,
                [0; 32],
                over_max,
                10,
            ),
            vec![],
        );
        assert!(journal.append_batch(&[valid, invalid]).is_err());
        assert_eq!(journal.max_run_start_millis().unwrap(), 0);
        assert!(journal.read_all().unwrap().is_empty());
    }

    #[test]
    fn memory_rejects_invalid_saga_context_without_affecting_high_water() {
        rejects_invalid_saga_context_without_affecting_high_water(
            &InMemoryTerminalResolverJournal::default(),
            "wf_ctx",
        );
        rejects_invalid_saga_context_without_affecting_high_water(
            &InMemoryTerminalResolverJournal::for_saga_type("wf_ctx").unwrap(),
            "wf_ctx",
        );
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_rejects_invalid_saga_context_without_affecting_high_water() {
        let dir = tempfile::tempdir().unwrap();
        let journal = lmdb::LmdbTerminalResolverJournal::open(dir.path(), "wf_ctx").unwrap();
        rejects_invalid_saga_context_without_affecting_high_water(&journal, "wf_ctx");
    }

    fn failed_run_compaction_retains_non_effect_step_completed(
        journal: &impl TerminalResolverJournal,
    ) {
        let s = start_typed("wf_fail_nc", 44, 100);
        let ctx = s.context().clone();
        let mut step_a = ctx.clone();
        step_a.step_name = "a".into();
        journal
            .append_batch(&[
                s,
                SagaChoreographyEvent::StepCompleted {
                    context: step_a,
                    output: vec![],
                    saga_input: vec![],
                    compensation_available: false,
                    has_declared_effect: false,
                },
                SagaChoreographyEvent::SagaFailed {
                    context: ctx.next_step_unchecked(crate::TERMINAL_RESOLVER_STEP),
                    reason: "failed".into(),
                    failure: None,
                },
            ])
            .unwrap();
        assert_eq!(journal.compact_terminal_detail(16).unwrap(), 1);
        let retained = journal
            .read_saga_for_type_bounded("wf_fail_nc", SagaId::new(44), usize::MAX)
            .unwrap();
        assert!(
            retained.iter().any(|e| matches!(
                e.event,
                SagaChoreographyEvent::StepCompleted {
                    compensation_available: false,
                    has_declared_effect: false,
                    ..
                }
            )),
            "StepCompleted(false, false) must survive failed-run compaction"
        );
    }

    #[test]
    fn memory_failed_run_compaction_retains_non_effect_step_completed() {
        failed_run_compaction_retains_non_effect_step_completed(
            &InMemoryTerminalResolverJournal::default(),
        );
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_failed_run_compaction_retains_non_effect_step_completed() {
        let dir = tempfile::tempdir().unwrap();
        failed_run_compaction_retains_non_effect_step_completed(
            &lmdb::LmdbTerminalResolverJournal::open(dir.path(), "wf_fail_nc").unwrap(),
        );
    }

    fn resolver_ctx_at(saga_type: &str, saga_id: u64, ts: u64) -> crate::SagaContext {
        let mut c = DeterministicContextBuilder::default()
            .with_saga_type(saga_type)
            .with_saga_id(saga_id)
            .build();
        c.event_timestamp_millis = ts;
        c
    }

    fn resolver_step_completed(
        saga_type: &str,
        saga_id: u64,
        step: &str,
        ts: u64,
    ) -> SagaChoreographyEvent {
        let mut c = resolver_ctx_at(saga_type, saga_id, ts);
        c.step_name = step.into();
        SagaChoreographyEvent::StepCompleted {
            context: c,
            output: vec![],
            saga_input: vec![],
            compensation_available: true,
            has_declared_effect: true,
        }
    }

    fn resolver_step_started(
        saga_type: &str,
        saga_id: u64,
        step: &str,
        ts: u64,
    ) -> SagaChoreographyEvent {
        let mut c = resolver_ctx_at(saga_type, saga_id, ts);
        c.step_name = step.into();
        SagaChoreographyEvent::StepStarted { context: c }
    }

    fn resolver_completed(saga_type: &str, saga_id: u64, ts: u64) -> SagaChoreographyEvent {
        let mut c = resolver_ctx_at(saga_type, saga_id, ts)
            .next_step_unchecked(crate::TERMINAL_RESOLVER_STEP);
        c.event_timestamp_millis = ts;
        SagaChoreographyEvent::SagaCompleted { context: c }
    }

    fn resolver_failed(saga_type: &str, saga_id: u64, ts: u64) -> SagaChoreographyEvent {
        let mut c = resolver_ctx_at(saga_type, saga_id, ts)
            .next_step_unchecked(crate::TERMINAL_RESOLVER_STEP);
        c.event_timestamp_millis = ts;
        SagaChoreographyEvent::SagaFailed {
            context: c,
            reason: "failed".into(),
            failure: None,
        }
    }

    fn resolver_quarantined(saga_type: &str, saga_id: u64, ts: u64) -> SagaChoreographyEvent {
        let mut c = resolver_ctx_at(saga_type, saga_id, ts)
            .next_step_unchecked(crate::TERMINAL_RESOLVER_STEP);
        c.event_timestamp_millis = ts;
        SagaChoreographyEvent::SagaQuarantined {
            context: c,
            reason: "quarantined".into(),
            step: "step_a".into(),
            participant_id: "p1".into(),
        }
    }

    fn resolver_started(saga_type: &str, saga_id: u64, ts: u64) -> SagaChoreographyEvent {
        crate::saga_started(resolver_ctx_at(saga_type, saga_id, ts), vec![])
    }

    // P1-1 helper for TerminalResolverJournal: 255 expired completed runs + 1 expired failed run
    // with Keep proof rows (StepCompleted). After first prune (budget 256), the failed run's proof
    // rows MUST still be intact alongside its Failed fence. Second prune removes them together.
    fn assert_resolver_partial_prune_preserves_failed_proof(
        journal: &impl TerminalResolverJournal,
        saga_type: &str,
    ) {
        for id in 1..=255 {
            journal
                .append(resolver_completed(saga_type, id, 100 + id))
                .unwrap();
        }
        journal
            .append_batch(&[
                resolver_step_completed(saga_type, 1000, "s1", 401),
                resolver_step_completed(saga_type, 1000, "s2", 402),
                resolver_failed(saga_type, 1000, 500),
            ])
            .unwrap();

        assert_eq!(journal.prune_resolved_before(10_000, 256).unwrap(), 255);
        let after_first = journal
            .read_saga_for_type_bounded(saga_type, SagaId::new(1000), usize::MAX)
            .unwrap();
        assert_eq!(
            after_first
                .iter()
                .filter(|e| matches!(e.event, SagaChoreographyEvent::StepCompleted { .. }))
                .count(),
            2,
            "failed run proof rows must NOT be partially deleted while fence remains"
        );
        assert!(
            after_first
                .iter()
                .any(|e| matches!(e.event, SagaChoreographyEvent::SagaFailed { .. }))
        );

        assert_eq!(journal.prune_resolved_before(10_000, 256).unwrap(), 1);
        assert!(
            journal
                .read_saga_for_type_bounded(saga_type, SagaId::new(1000), usize::MAX)
                .unwrap()
                .is_empty()
        );
    }

    // P1-1 helper for TerminalResolverJournal: single expired failed run with >255 detail rows +
    // Keep proof rows + Failed fence.
    fn assert_resolver_large_failed_run_prune_preserves_proof(
        journal: &impl TerminalResolverJournal,
        saga_type: &str,
    ) {
        let mut events = Vec::new();
        for i in 1..=254 {
            events.push(resolver_step_started(
                saga_type,
                2000,
                &format!("step_{i}"),
                i,
            ));
        }
        events.push(resolver_step_completed(saga_type, 2000, "p1", 300));
        events.push(resolver_step_completed(saga_type, 2000, "p2", 301));
        events.push(resolver_failed(saga_type, 2000, 500));
        journal.append_batch(&events).unwrap();

        assert_eq!(journal.prune_resolved_before(10_000, 256).unwrap(), 1);
        let after_first = journal
            .read_saga_for_type_bounded(saga_type, SagaId::new(2000), usize::MAX)
            .unwrap();
        assert_eq!(
            after_first
                .iter()
                .filter(|e| matches!(e.event, SagaChoreographyEvent::StepCompleted { .. }))
                .count(),
            2,
            "Keep proof rows must survive intermediate prune batch"
        );
        assert!(
            after_first
                .iter()
                .any(|e| matches!(e.event, SagaChoreographyEvent::SagaFailed { .. }))
        );

        assert_eq!(journal.prune_resolved_before(10_000, 256).unwrap(), 1);
        assert!(
            journal
                .read_saga_for_type_bounded(saga_type, SagaId::new(2000), usize::MAX)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn round9_memory_resolver_partial_prune_preserves_failed_proof() {
        let journal = InMemoryTerminalResolverJournal::with_capacity(512, 16);
        assert_resolver_partial_prune_preserves_failed_proof(&journal, "wf_r9_p");
    }

    #[test]
    fn round9_memory_resolver_large_failed_run_prune_preserves_proof() {
        let journal = InMemoryTerminalResolverJournal::with_capacity(512, 16);
        assert_resolver_large_failed_run_prune_preserves_proof(&journal, "wf_r9_p");
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn round9_lmdb_resolver_partial_prune_preserves_failed_proof() {
        let dir = tempfile::tempdir().unwrap();
        let journal = lmdb::LmdbTerminalResolverJournal::open(dir.path(), "wf_r9_p").unwrap();
        assert_resolver_partial_prune_preserves_failed_proof(&journal, "wf_r9_p");
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn round9_lmdb_resolver_large_failed_run_prune_preserves_proof() {
        let dir = tempfile::tempdir().unwrap();
        let journal = lmdb::LmdbTerminalResolverJournal::open(dir.path(), "wf_r9_p").unwrap();
        assert_resolver_large_failed_run_prune_preserves_proof(&journal, "wf_r9_p");
    }

    // P1-2: InMemoryTerminalResolverJournal::append_batch must defer eviction until end of batch.
    #[test]
    fn round9_memory_resolver_append_batch_defers_eviction_until_end() {
        let saga_type = "wf_r9_evict";
        // Case 1: terminal_capacity = 1, R1 completed at ts=1000.
        // Batch [Completed(R2, ts=500), Quarantined(R2, ts=600)] must preserve both events.
        let j1 = InMemoryTerminalResolverJournal::with_capacity(1, 4);
        j1.append(resolver_completed(saga_type, 1, 1000)).unwrap();
        j1.append_batch(&[
            resolver_completed(saga_type, 2, 500),
            resolver_quarantined(saga_type, 2, 600),
        ])
        .unwrap();
        let r2_rows = j1
            .read_saga_for_type_bounded(saga_type, SagaId::new(2), usize::MAX)
            .unwrap();
        assert_eq!(r2_rows.len(), 2, "both R2 events must survive append_batch");
        assert!(
            r2_rows
                .iter()
                .any(|e| matches!(e.event, SagaChoreographyEvent::SagaCompleted { .. }))
        );
        assert!(
            r2_rows
                .iter()
                .any(|e| matches!(e.event, SagaChoreographyEvent::SagaQuarantined { .. }))
        );

        // Case 2: terminal_capacity = 2, R1 completed at ts=1000, R2 completed at ts=2000.
        // Batch [Completed(R3, ts=300), Quarantined(R3, ts=310)] must NOT spuriously evict R1.
        let j2 = InMemoryTerminalResolverJournal::with_capacity(2, 4);
        j2.append(resolver_completed(saga_type, 10, 1000)).unwrap();
        j2.append(resolver_completed(saga_type, 20, 2000)).unwrap();
        j2.append_batch(&[
            resolver_completed(saga_type, 30, 300),
            resolver_quarantined(saga_type, 30, 310),
        ])
        .unwrap();
        assert_eq!(
            j2.read_saga_for_type_bounded(saga_type, SagaId::new(10), usize::MAX)
                .unwrap()
                .len(),
            1,
            "R1 must not be spuriously evicted by R3's transient Completed->Quarantined transition"
        );
        assert_eq!(
            j2.read_saga_for_type_bounded(saga_type, SagaId::new(20), usize::MAX)
                .unwrap()
                .len(),
            1
        );
    }

    // P2-1: InMemoryTerminalResolverJournal::append_batch protected-capacity accounting must
    // track existing runs transitioning into or out of unresolved in multi-run batches.
    #[test]
    fn round9_memory_resolver_append_batch_protected_capacity_transitions() {
        let saga_type = "wf_r9_cap";
        // Case A: R1 is active (unresolved = 1 == protected_capacity).
        // Batch [SagaCompleted(R1), SagaStarted(R2)] has net unresolved = 1 -> allowed.
        let j_resolve = InMemoryTerminalResolverJournal::with_capacity(4, 1);
        j_resolve
            .append(resolver_started(saga_type, 1, 100))
            .unwrap();
        j_resolve
            .append_batch(&[
                resolver_completed(saga_type, 1, 101),
                resolver_started(saga_type, 2, 102),
            ])
            .expect("resolving R1 in the same batch should free capacity for R2");

        // Case B: R1 is completed (unresolved = 0, protected_capacity = 1).
        // Batch [SagaQuarantined(R1), SagaStarted(R2)] yields unresolved = 2 > 1 -> rejected.
        let j_escalate = InMemoryTerminalResolverJournal::with_capacity(4, 1);
        j_escalate
            .append(resolver_completed(saga_type, 1, 100))
            .unwrap();
        let err = j_escalate
            .append_batch(&[
                resolver_quarantined(saga_type, 1, 101),
                resolver_started(saga_type, 2, 102),
            ])
            .unwrap_err();
        assert!(
            matches!(err, TerminalResolverJournalError::Storage(msg) if msg.contains("protected run capacity exceeded"))
        );
    }
}
