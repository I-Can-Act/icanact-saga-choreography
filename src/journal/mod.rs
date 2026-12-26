//! Participant journal storage for SAGA event persistence.
//!
//! This module provides the journaling infrastructure that enables participant
//! services to durably record events related to SAGA orchestrations. Journaling
//! is essential for:
//!
//! - **Recovery**: Reconstructing participant state after failures
//! - **Audit**: Maintaining a complete history of actions taken
//! - **Compensation**: Enabling proper rollback by tracking what was done
//!
//! In the choreography-based SAGA pattern, each participant maintains its own
//! journal of events, allowing for independent recovery and replay.

use super::{ParticipantEvent, SagaId};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Mutex;

/// A single entry in the participant's journal.
///
/// Each entry captures an event along with metadata about when and in what
/// order it was recorded. This information is essential for:
///
/// - Ordering events during replay
/// - Debugging and auditing
/// - Time-based analysis of SAGA execution
#[derive(Clone, Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct JournalEntry {
    /// The monotonically increasing sequence number assigned to this entry.
    ///
    /// Sequence numbers provide a total ordering of all events across
    /// all SAGAs for this participant.
    pub sequence: u64,

    /// The Unix timestamp in milliseconds when this entry was recorded.
    ///
    /// This represents wall-clock time at the moment the event was
    /// persisted to the journal.
    pub recorded_at_millis: u64,

    /// The participant event that was recorded.
    ///
    /// This captures what action or state change occurred in the SAGA.
    pub event: ParticipantEvent,
}

/// Errors that can occur during journal operations.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum JournalError {
    /// A storage-layer error occurred.
    ///
    /// The contained string describes the specific error from the
    /// underlying storage mechanism.
    #[error("Storage error: {0}")]
    Storage(Box<str>),

    /// The requested SAGA was not found in the journal.
    #[error("Not found: {0}")]
    NotFound(SagaId),
}

#[cfg(test)]
mod tests;

use crate::{ParticipantAdmission, ParticipantTerminalKind, SagaContext};

/// Admission and execution intent are committed together, or not at all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreAdmission {
    /// The run was admitted and its execution intent was durably recorded.
    Admitted,
    /// The triggering dedupe key was already recorded for this exact run.
    Duplicate,
    /// Admission was refused for the reason carried in `ParticipantAdmission`.
    Rejected(ParticipantAdmission),
}

/// Durable storage abstraction for participant admission, event journaling, and dedupe markers.
pub trait ParticipantStore: Send + Sync + 'static {
    /// Largest retained or previously recorded run token. Legacy stores may
    /// return zero; durable stores must retain this across history maintenance.
    fn max_run_start_millis(&self) -> Result<u64, JournalError> {
        Ok(0)
    }

    /// Lists all SAGA IDs that have at least one journal entry.
    ///
    /// This is useful for recovery scenarios where you need to identify
    /// all SAGAs that may need to be resumed.
    fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError>;

    /// Atomically admits the run for `context` and records the execution intent for `dedupe_key`.
    fn admit_and_record_intent(
        &self,
        context: &SagaContext,
        dedupe_key: &str,
        triggering_event: &str,
    ) -> Result<StoreAdmission, JournalError>;
    /// Returns all saga IDs with unresolved or quarantined runs.
    fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError>;
    /// At most 256 runs and 256 detail rows per call/transaction. Returns runs changed.
    fn compact_terminal_detail(&self, batch_limit: usize) -> Result<usize, JournalError>;
    /// Explicit replay-retention policy; cutoff is exclusive. Returns runs changed.
    fn prune_resolved_before(
        &self,
        cutoff_millis: u64,
        batch_limit: usize,
    ) -> Result<usize, JournalError>;

    /// Appends a single event scoped to the exact run identified by `context`.
    fn append_for_run(
        &self,
        context: &SagaContext,
        event: ParticipantEvent,
    ) -> Result<u64, JournalError>;

    /// Atomically appends a batch of events scoped to the exact run identified by `context`.
    fn append_batch_for_run(
        &self,
        context: &SagaContext,
        events: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, JournalError>;

    /// Atomically appends `events` for `context` iff the exact run's latest sequence
    /// equals `expected_last_seq`. Returns `Ok(Some(sequences))` on commit, or
    /// `Ok(None)` when the run changed concurrently so callers can re-read and
    /// validate durable evidence before retrying.
    fn append_batch_for_run_if_unchanged(
        &self,
        context: &SagaContext,
        expected_last_seq: Option<u64>,
        events: Vec<ParticipantEvent>,
    ) -> Result<Option<Vec<u64>>, JournalError>;

    /// Reads all journal entries for `(saga_type, saga_id)` in sequence order.
    fn read_for_saga_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Result<Vec<JournalEntry>, JournalError>;

    /// Destructive administrative primitive removing all entries for `(saga_type, saga_id)`.
    fn prune_for_saga_type(&self, saga_type: &str, saga_id: SagaId) -> Result<(), JournalError>;

    /// Atomically marks `key` as processed for `context`, returning `true` if newly marked.
    fn check_and_mark_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<bool, JournalError>;
    /// Returns `true` if `key` is already marked processed for `context`.
    fn is_processed_for_run(&self, context: &SagaContext, key: &str) -> Result<bool, JournalError>;
    /// Marks `key` as processed for `context`, ignoring whether it was already present.
    fn mark_processed_for_run(&self, context: &SagaContext, key: &str) -> Result<(), JournalError> {
        self.check_and_mark_for_run(context, key).map(|_| ())
    }
    /// Returns an opaque `(env_id, namespace)` identifier for durable stores so
    /// callers can detect namespace collisions with other stores sharing the same
    /// backing LMDB environment. Returns `None` for non-shared or in-memory stores.
    fn storage_namespace_id(&self) -> Option<(Box<str>, Box<str>)> {
        None
    }

    /// Removes the processed marker for `key` on the run identified by `context`.
    fn remove_processed_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<(), JournalError>;
}

impl<T: ParticipantStore + ?Sized> ParticipantStore for std::sync::Arc<T> {
    fn max_run_start_millis(&self) -> Result<u64, JournalError> {
        (**self).max_run_start_millis()
    }
    fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
        (**self).list_sagas()
    }
    fn admit_and_record_intent(
        &self,
        c: &SagaContext,
        key: &str,
        trigger: &str,
    ) -> Result<StoreAdmission, JournalError> {
        (**self).admit_and_record_intent(c, key, trigger)
    }
    fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
        (**self).unresolved_saga_ids()
    }
    fn compact_terminal_detail(&self, limit: usize) -> Result<usize, JournalError> {
        (**self).compact_terminal_detail(limit)
    }
    fn prune_resolved_before(&self, cutoff: u64, limit: usize) -> Result<usize, JournalError> {
        (**self).prune_resolved_before(cutoff, limit)
    }
    fn append_for_run(
        &self,
        context: &SagaContext,
        event: ParticipantEvent,
    ) -> Result<u64, JournalError> {
        (**self).append_for_run(context, event)
    }
    fn append_batch_for_run(
        &self,
        context: &SagaContext,
        events: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, JournalError> {
        (**self).append_batch_for_run(context, events)
    }
    fn append_batch_for_run_if_unchanged(
        &self,
        context: &SagaContext,
        expected_last_seq: Option<u64>,
        events: Vec<ParticipantEvent>,
    ) -> Result<Option<Vec<u64>>, JournalError> {
        (**self).append_batch_for_run_if_unchanged(context, expected_last_seq, events)
    }
    fn read_for_saga_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Result<Vec<JournalEntry>, JournalError> {
        (**self).read_for_saga_type(saga_type, saga_id)
    }
    fn prune_for_saga_type(&self, saga_type: &str, saga_id: SagaId) -> Result<(), JournalError> {
        (**self).prune_for_saga_type(saga_type, saga_id)
    }
    fn check_and_mark_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<bool, JournalError> {
        (**self).check_and_mark_for_run(context, key)
    }
    fn is_processed_for_run(&self, context: &SagaContext, key: &str) -> Result<bool, JournalError> {
        (**self).is_processed_for_run(context, key)
    }
    fn mark_processed_for_run(&self, context: &SagaContext, key: &str) -> Result<(), JournalError> {
        (**self).mark_processed_for_run(context, key)
    }
    fn remove_processed_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<(), JournalError> {
        (**self).remove_processed_for_run(context, key)
    }
    fn storage_namespace_id(&self) -> Option<(Box<str>, Box<str>)> {
        (**self).storage_namespace_id()
    }
}

pub(crate) const MAX_DEDUPE_KEY_BYTES: usize = 4096;
pub(crate) const MAINTENANCE_BATCH_SIZE: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RowDisposition {
    Delete,
    HoldUntilFinal,
    Keep,
}

pub(crate) struct RunMaintenancePlan<K, MK> {
    pub deletes: Vec<K>,
    pub markers: Vec<MK>,
    pub remaining: bool,
    pub remove_fence: bool,
    pub budget_used: usize,
}

/// Shared 256-item batch planner for both in-memory and LMDB run maintenance.
///
/// Holds back the first `RowDisposition::HoldUntilFinal` row during detail
/// compaction until the final batch so execution rows are never orphaned
/// without their run header, and counts both row deletions and dedupe marker
/// deletions (plus terminal fence deletion) against `budget`.
pub(crate) fn plan_run_maintenance<K, MK, E, Err>(
    budget: usize,
    is_prune: bool,
    rows: impl IntoIterator<Item = Result<(K, E), Err>>,
    mut classify: impl FnMut(&K, &E) -> Result<Option<RowDisposition>, Err>,
    collect_markers: impl FnOnce(usize) -> Result<(Vec<MK>, bool), Err>,
) -> Result<RunMaintenancePlan<K, MK>, Err> {
    let mut held_header = None;
    let mut held_keeps = Vec::new();
    let mut deletes = Vec::new();
    let mut remaining = false;
    for item in rows {
        let (key, value) = item?;
        let Some(disposition) = classify(&key, &value)? else {
            continue;
        };
        match disposition {
            RowDisposition::Keep if !is_prune => continue,
            RowDisposition::Keep => {
                held_keeps.push(key);
                continue;
            }
            RowDisposition::HoldUntilFinal if held_header.is_none() => {
                held_header = Some(key);
                continue;
            }
            RowDisposition::HoldUntilFinal | RowDisposition::Delete => {}
        }
        if deletes.len() == budget {
            remaining = true;
            break;
        }
        deletes.push(key);
    }
    if !remaining && let Some(header) = held_header {
        if is_prune && !held_keeps.is_empty() {
            held_keeps.push(header);
        } else if deletes.len() < budget {
            deletes.push(header);
        } else {
            remaining = true;
        }
    }
    let mut budget_left = budget - deletes.len();
    let mut markers = Vec::new();
    let mut remove_fence = false;
    if is_prune && !remaining {
        if budget_left > 0 {
            let (collected, markers_remain) = collect_markers(budget_left)?;
            budget_left -= collected.len();
            markers = collected;
            if !markers_remain {
                let final_cost = held_keeps.len().saturating_add(1);
                if final_cost <= budget_left {
                    deletes.extend(held_keeps);
                    budget_left -= final_cost;
                    remove_fence = true;
                } else if !held_keeps.is_empty() {
                    if budget == MAINTENANCE_BATCH_SIZE && deletes.is_empty() && markers.is_empty()
                    {
                        deletes.extend(held_keeps);
                        budget_left = 0;
                        remove_fence = true;
                    } else {
                        remaining = true;
                        budget_left = 0;
                    }
                }
            } else if !held_keeps.is_empty() {
                remaining = true;
            }
        } else if !held_keeps.is_empty() {
            remaining = true;
        }
    }
    Ok(RunMaintenancePlan {
        deletes,
        markers,
        remaining,
        remove_fence,
        budget_used: budget - budget_left,
    })
}

fn validate_dedupe_key_len(marker: &str) -> Result<(), JournalError> {
    if marker.len() > MAX_DEDUPE_KEY_BYTES {
        return Err(storage(format!(
            "dedupe key exceeds maximum length of {MAX_DEDUPE_KEY_BYTES} bytes"
        )));
    }
    Ok(())
}

fn validate_saga_type(saga_type: &str) -> Result<(), JournalError> {
    crate::workflow_contract::validate_saga_topic(saga_type).map_err(storage)
}

pub(crate) type RunKey = (u64, Box<str>, u64);

#[derive(Clone, Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub(crate) struct RunSummary {
    pub phase: u8, // 0 active, 1 completed, 2 failed, 3 quarantined (absorbing)
    pub fence: Option<u64>,
    pub fence_at: u64,
    pub compacted: bool,
}
impl RunSummary {
    pub fn ordinary(&self) -> bool {
        self.phase == 1 || self.phase == 2
    }
    pub fn observe(&mut self, phase: u8, sequence: u64, at: u64) {
        if phase == 3 {
            self.phase = 3;
        } else if phase != 0 && self.phase == 0 {
            self.phase = phase;
            self.fence = Some(sequence);
            self.fence_at = at;
        }
        self.compacted = false;
    }
}

pub(crate) struct MemoryRun<E> {
    pub summary: RunSummary,
    pub rows: BTreeMap<u64, E>,
    pub dedupe: HashSet<Box<str>>,
}
impl<E> Default for MemoryRun<E> {
    fn default() -> Self {
        Self {
            summary: RunSummary::default(),
            rows: BTreeMap::new(),
            dedupe: HashSet::new(),
        }
    }
}

fn age_entry(summary: &RunSummary, key: &RunKey) -> (u64, u64, RunKey) {
    (summary.fence_at, summary.fence.unwrap_or(0), key.clone())
}

pub(crate) struct MemoryRuns<E> {
    pub runs: BTreeMap<RunKey, MemoryRun<E>>,
    pub by_saga: HashMap<u64, BTreeSet<RunKey>>,
    pub unresolved: BTreeSet<RunKey>,
    ordinary_by_age: BTreeSet<(u64, u64, RunKey)>,
    pub next: u64,
    pub max_run_start_millis: u64,
    terminal_capacity: usize,
    pub protected_capacity: usize,
}
impl<E> MemoryRuns<E> {
    pub fn new(terminal_capacity: usize, protected_capacity: usize) -> Self {
        Self {
            runs: BTreeMap::new(),
            by_saga: HashMap::new(),
            unresolved: BTreeSet::new(),
            ordinary_by_age: BTreeSet::new(),
            next: 1,
            max_run_start_millis: 0,
            terminal_capacity,
            protected_capacity,
        }
    }
    #[allow(dead_code)]
    pub fn check_new(&self, key: &RunKey) -> Result<(), JournalError> {
        self.check_new_with_phase(key, 0)
    }
    pub fn check_new_with_phase(&self, key: &RunKey, phase: u8) -> Result<(), JournalError> {
        if (phase == 1 || phase == 2) && self.runs.get(key).is_none_or(|r| !r.summary.ordinary()) {
            return Ok(());
        }
        if !self.runs.contains_key(key) && self.unresolved.len() >= self.protected_capacity {
            return Err(storage("protected run capacity exceeded"));
        }
        Ok(())
    }
    pub fn insert(&mut self, key: RunKey, sequence: u64, entry: E, phase: u8, at: u64) {
        self.insert_without_evict(key, sequence, entry, phase, at);
        self.evict_ordinary();
    }
    pub fn insert_without_evict(
        &mut self,
        key: RunKey,
        sequence: u64,
        entry: E,
        phase: u8,
        at: u64,
    ) {
        self.max_run_start_millis = self.max_run_start_millis.max(key.2);
        self.by_saga.entry(key.0).or_default().insert(key.clone());
        let run = self.runs.entry(key.clone()).or_default();
        let old_age = run
            .summary
            .ordinary()
            .then(|| age_entry(&run.summary, &key));
        run.summary.observe(phase, sequence, at);
        let new_age = run
            .summary
            .ordinary()
            .then(|| age_entry(&run.summary, &key));
        run.rows.insert(sequence, entry);
        if old_age != new_age {
            if let Some(old) = old_age {
                self.ordinary_by_age.remove(&old);
            }
            if let Some(new) = new_age {
                self.ordinary_by_age.insert(new);
            }
        }
        if run.summary.ordinary() {
            self.unresolved.remove(&key);
        } else {
            self.unresolved.insert(key);
        }
    }
    pub fn evict_ordinary(&mut self) {
        while self.ordinary_by_age.len() > self.terminal_capacity {
            let (_, _, oldest) = self.ordinary_by_age.pop_first().unwrap();
            if self.runs.get(&oldest).is_some_and(|r| r.summary.ordinary()) {
                self.remove(&oldest);
            }
        }
    }
    pub fn remove(&mut self, key: &RunKey) {
        if let Some(run) = self.runs.remove(key)
            && run.summary.ordinary()
        {
            self.ordinary_by_age.remove(&age_entry(&run.summary, key));
        }
        self.unresolved.remove(key);
        if let Some(keys) = self.by_saga.get_mut(&key.0) {
            keys.remove(key);
            if keys.is_empty() {
                self.by_saga.remove(&key.0);
            }
        }
    }
    pub fn maintain(
        &mut self,
        cutoff: Option<u64>,
        limit: usize,
        keep: impl Fn(&E, &RunSummary) -> RowDisposition,
    ) -> usize {
        let mut changed = 0;
        let mut rows_left = MAINTENANCE_BATCH_SIZE;
        let keys: Vec<_> = match cutoff {
            Some(c) => self
                .ordinary_by_age
                .iter()
                .take_while(|(fence_at, _, _)| *fence_at < c)
                .take(limit.min(MAINTENANCE_BATCH_SIZE))
                .map(|(_, _, key)| key.clone())
                .collect(),
            None => self
                .runs
                .iter()
                .filter(|(_, r)| r.summary.ordinary() && !r.summary.compacted)
                .take(limit.min(MAINTENANCE_BATCH_SIZE))
                .map(|(key, _)| key.clone())
                .collect(),
        };
        let is_prune = cutoff.is_some();
        for key in keys {
            if rows_left == 0 {
                break;
            }
            let run = self.runs.get_mut(&key).unwrap();
            let fence = run.summary.fence;
            let summary = run.summary.clone();
            let Ok(plan) = plan_run_maintenance::<u64, Box<str>, &E, std::convert::Infallible>(
                rows_left,
                is_prune,
                run.rows.iter().map(|(&seq, entry)| Ok((seq, entry))),
                |&seq, &entry| {
                    if Some(seq) == fence {
                        return Ok(None);
                    }
                    Ok(Some(keep(entry, &summary)))
                },
                |marker_budget| {
                    let mut iter = run.dedupe.iter();
                    let mut markers = Vec::new();
                    for _ in 0..marker_budget {
                        match iter.next() {
                            Some(marker) => markers.push(marker.clone()),
                            None => return Ok((markers, false)),
                        }
                    }
                    let more = iter.next().is_some();
                    Ok((markers, more))
                },
            );
            for seq in &plan.deletes {
                run.rows.remove(seq);
            }
            for marker in &plan.markers {
                run.dedupe.remove(marker);
            }
            rows_left -= plan.budget_used;
            if plan.remove_fence {
                self.remove(&key);
                changed += 1;
            } else {
                let summary_changed = !plan.remaining && !run.summary.compacted;
                if !plan.remaining {
                    run.summary.compacted = true;
                }
                if !plan.deletes.is_empty() || summary_changed || !plan.markers.is_empty() {
                    changed += 1;
                }
            }
        }
        changed
    }
}

fn keep_participant_proof(entry: &JournalEntry, summary: &RunSummary) -> RowDisposition {
    if matches!(entry.event, ParticipantEvent::ParticipantRunRecorded { .. }) {
        RowDisposition::HoldUntilFinal
    } else if summary.phase == 2
        && matches!(entry.event, ParticipantEvent::CompensationCompleted { .. })
    {
        RowDisposition::Keep
    } else {
        RowDisposition::Delete
    }
}

pub(crate) fn storage(error: impl std::fmt::Display) -> JournalError {
    JournalError::Storage(error.to_string().into())
}
pub(crate) fn context_key(c: &SagaContext) -> RunKey {
    (
        c.saga_id.get(),
        c.saga_type.clone(),
        c.saga_started_at_millis,
    )
}
fn event_key(saga_id: SagaId, event: &ParticipantEvent) -> Option<RunKey> {
    match event.run_scope() {
        crate::events::EventRunScope::RunBoundary {
            saga_type,
            started_at_millis,
        }
        | crate::events::EventRunScope::TerminalBoundary {
            saga_type,
            started_at_millis,
            ..
        } => Some((saga_id.get(), saga_type.into(), started_at_millis)),
        crate::events::EventRunScope::Explicit { context } => Some(context_key(context)),
        crate::events::EventRunScope::Implicit => None,
    }
}
fn validate_event_for_batch(
    saga_id: SagaId,
    expected_run: Option<&RunKey>,
    event: &ParticipantEvent,
) -> Result<Option<RunKey>, JournalError> {
    if let crate::events::EventRunScope::Explicit { context } = event.run_scope() {
        crate::context::validate_saga_context(context).map_err(storage)?;
    }
    let ev_key = event_key(saga_id, event);
    if let Some(ref key) = ev_key {
        if key.0 != saga_id.get() {
            return Err(storage(format!(
                "event saga_id={} does not match target saga_id={}",
                key.0,
                saga_id.get()
            )));
        }
        validate_saga_type(&key.1)?;
        if let Some(expected) = expected_run
            && key != expected
        {
            return Err(storage(format!(
                "event run identity ({}, {}, {}) does not match target run ({}, {}, {})",
                key.0, key.1, key.2, expected.0, expected.1, expected.2
            )));
        }
    }
    Ok(ev_key)
}
fn validate_batch_events(
    saga_id: SagaId,
    expected_run: Option<&RunKey>,
    events: &[ParticipantEvent],
) -> Result<Vec<Option<RunKey>>, JournalError> {
    let mut keys = Vec::with_capacity(events.len());
    for event in events {
        keys.push(validate_event_for_batch(saga_id, expected_run, event)?);
    }
    Ok(keys)
}
fn participant_phase(event: &ParticipantEvent) -> (u8, u64) {
    match event {
        ParticipantEvent::ParticipantTerminalRecorded {
            outcome,
            recorded_at_millis,
            ..
        } => (
            match outcome {
                ParticipantTerminalKind::Completed => 1,
                ParticipantTerminalKind::Failed => 2,
                ParticipantTerminalKind::Quarantined => 3,
            },
            *recorded_at_millis,
        ),
        ParticipantEvent::Quarantined {
            quarantined_at_millis,
            ..
        } => (3, *quarantined_at_millis),
        ParticipantEvent::ParticipantReconciliationEvidence { context, .. }
        | ParticipantEvent::ParticipantEffectReconciliationEvidence { context, .. } => {
            (3, context.event_timestamp_millis)
        }
        _ => (0, 0),
    }
}
fn admission<'a>(
    context: &SagaContext,
    runs: impl Iterator<Item = (&'a RunKey, &'a RunSummary)>,
) -> Option<ParticipantAdmission> {
    let key = context_key(context);
    let mut latest = 0;
    let mut terminal = None;
    let mut quarantine = None;
    let mut active = None;
    let mut legacy = false;
    for (other, summary) in runs {
        legacy |= other.1.is_empty();
        latest = latest.max(other.2);
        if other == &key && summary.phase != 0 {
            terminal = Some(ParticipantAdmission::TerminalReplay {
                outcome: match summary.phase {
                    1 => ParticipantTerminalKind::Completed,
                    2 => ParticipantTerminalKind::Failed,
                    _ => ParticipantTerminalKind::Quarantined,
                },
            });
        }
        if summary.phase == 3 {
            quarantine = Some(ParticipantAdmission::QuarantinedReuse {
                quarantined_started_at_millis: other.2,
                reason: "quarantined durable run".into(),
            });
        }
        if other != &key && !summary.ordinary() {
            active = Some(ParticipantAdmission::ActiveRunReuse {
                active_started_at_millis: other.2,
            });
        }
    }
    if legacy {
        return Some(ParticipantAdmission::LegacyHistory);
    }
    terminal
        .or_else(|| {
            (latest > key.2).then_some(ParticipantAdmission::StaleRun {
                latest_started_at_millis: latest,
            })
        })
        .or(quarantine)
        .or(active)
}
fn intent(context: &SagaContext, triggering_event: &str, new_run: bool) -> Vec<ParticipantEvent> {
    let at = SagaContext::now_millis();
    let mut events = Vec::new();
    if new_run {
        events.push(ParticipantEvent::ParticipantRunRecorded {
            saga_type: context.saga_type.clone(),
            saga_started_at_millis: context.saga_started_at_millis,
            recorded_at_millis: at,
        });
    }
    events.push(ParticipantEvent::StepTriggered {
        triggering_event: triggering_event.into(),
        triggered_at_millis: at,
    });
    events.push(ParticipantEvent::StepExecutionStarted {
        attempt: context.attempt.saturating_add(1),
        started_at_millis: at,
    });
    events
}

/// Compatibility journal name and the unified store have identical backing state.
pub struct InMemoryParticipantStore {
    state: Mutex<MemoryRuns<JournalEntry>>,
}
impl Default for InMemoryParticipantStore {
    fn default() -> Self {
        Self::new()
    }
}
impl InMemoryParticipantStore {
    /// Creates an in-memory participant store with default terminal and protected capacities (4096 each).
    pub fn new() -> Self {
        Self::with_capacity(4096, 4096)
    }
    /// Creates an in-memory participant store with explicit terminal and protected run capacities.
    pub fn with_capacity(terminal_capacity: usize, protected_capacity: usize) -> Self {
        Self {
            state: Mutex::new(MemoryRuns::new(terminal_capacity, protected_capacity)),
        }
    }
    fn state(&self) -> Result<std::sync::MutexGuard<'_, MemoryRuns<JournalEntry>>, JournalError> {
        self.state
            .lock()
            .map_err(|_| storage("in-memory participant store lock poisoned"))
    }
    fn batch(
        state: &mut MemoryRuns<JournalEntry>,
        saga_id: SagaId,
        initial_key: Option<RunKey>,
        events: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, JournalError> {
        if events.is_empty() {
            return Ok(Vec::new());
        }
        let next = state
            .next
            .checked_add(events.len() as u64)
            .ok_or_else(|| storage("sequence space exhausted"))?;
        let ev_keys = validate_batch_events(saga_id, initial_key.as_ref(), &events)?;
        let mut current = initial_key.unwrap_or_else(|| {
            state
                .by_saga
                .get(&saga_id.get())
                .and_then(|keys| keys.iter().max_by_key(|k| (k.2, &k.1)))
                .cloned()
                .unwrap_or((saga_id.get(), "".into(), 0))
        });
        // Validate the entire batch before any mutation.
        let mut staged = Vec::new();
        let mut new_summaries = BTreeMap::<RunKey, RunSummary>::new();
        for (event, ev_key) in events.into_iter().zip(ev_keys) {
            if let Some(key) = ev_key {
                current = key;
            }
            let (mut phase, at) = participant_phase(&event);
            if current.1.is_empty() && phase != 3 {
                phase = 0;
            }
            if !state.runs.contains_key(&current) {
                new_summaries
                    .entry(current.clone())
                    .or_default()
                    .observe(phase, 0, at);
            }
            staged.push((current.clone(), event, phase, at));
        }
        let added_unresolved = new_summaries
            .values()
            .filter(|summary| !summary.ordinary())
            .count();
        if added_unresolved > 0
            && state.unresolved.len().saturating_add(added_unresolved) > state.protected_capacity
        {
            return Err(storage("protected run capacity exceeded"));
        }
        let mut sequences = Vec::new();
        for (key, event, phase, at) in staged {
            let sequence = state.next;
            state.next += 1;
            state.insert_without_evict(
                key,
                sequence,
                JournalEntry {
                    sequence,
                    recorded_at_millis: SagaContext::now_millis(),
                    event,
                },
                phase,
                at,
            );
            sequences.push(sequence);
        }
        state.evict_ordinary();
        debug_assert_eq!(state.next, next);
        Ok(sequences)
    }
    #[cfg(test)]
    fn append_raw_untyped_for_test(
        &self,
        saga_id: SagaId,
        event: ParticipantEvent,
    ) -> Result<u64, JournalError> {
        Ok(Self::batch(&mut *self.state()?, saga_id, None, vec![event])?[0])
    }
}
impl ParticipantStore for InMemoryParticipantStore {
    fn max_run_start_millis(&self) -> Result<u64, JournalError> {
        Ok(self.state()?.max_run_start_millis)
    }

    fn append_for_run(
        &self,
        context: &SagaContext,
        event: ParticipantEvent,
    ) -> Result<u64, JournalError> {
        Ok(self.append_batch_for_run(context, vec![event])?[0])
    }
    fn read_for_saga_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Result<Vec<JournalEntry>, JournalError> {
        let state = self.state()?;
        let mut rows: Vec<_> = state
            .by_saga
            .get(&saga_id.get())
            .into_iter()
            .flatten()
            .filter(|key| {
                key.1.as_ref() == saga_type || (!saga_type.is_empty() && key.1.is_empty())
            })
            .flat_map(|key| state.runs[key].rows.values().cloned())
            .collect();
        rows.sort_by_key(|e| e.sequence);
        Ok(rows)
    }
    fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
        Ok(self
            .state()?
            .by_saga
            .keys()
            .copied()
            .map(SagaId::new)
            .collect())
    }
    fn prune_for_saga_type(&self, saga_type: &str, saga_id: SagaId) -> Result<(), JournalError> {
        let mut state = self.state()?;
        let keys: Vec<_> = state
            .by_saga
            .get(&saga_id.get())
            .into_iter()
            .flatten()
            .filter(|key| key.1.as_ref() == saga_type)
            .cloned()
            .collect();
        for key in keys {
            state.remove(&key);
        }
        Ok(())
    }

    fn check_and_mark_for_run(
        &self,
        context: &SagaContext,
        marker: &str,
    ) -> Result<bool, JournalError> {
        if context.saga_type.is_empty() {
            return Err(storage("empty saga type"));
        }
        validate_dedupe_key_len(marker)?;
        let mut state = self.state()?;
        let key = context_key(context);
        let run = state
            .runs
            .get_mut(&key)
            .ok_or_else(|| storage("marker requires durable run evidence"))?;
        Ok(run.dedupe.insert(marker.into()))
    }
    fn is_processed_for_run(
        &self,
        context: &SagaContext,
        marker: &str,
    ) -> Result<bool, JournalError> {
        if context.saga_type.is_empty() {
            return Err(storage("empty saga type"));
        }
        validate_dedupe_key_len(marker)?;
        let state = self.state()?;
        Ok(state
            .runs
            .get(&context_key(context))
            .is_some_and(|run| run.dedupe.contains(marker)))
    }
    fn remove_processed_for_run(
        &self,
        context: &SagaContext,
        marker: &str,
    ) -> Result<(), JournalError> {
        if context.saga_type.is_empty() {
            return Err(storage("empty saga type"));
        }
        if marker.len() > MAX_DEDUPE_KEY_BYTES {
            return Ok(());
        }
        let mut state = self.state()?;
        if let Some(run) = state.runs.get_mut(&context_key(context)) {
            run.dedupe.remove(marker);
        }
        Ok(())
    }
    fn append_batch_for_run(
        &self,
        context: &SagaContext,
        events: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, JournalError> {
        crate::context::validate_saga_context(context).map_err(storage)?;
        if events.is_empty() {
            return Ok(Vec::new());
        }
        Self::batch(
            &mut *self.state()?,
            context.saga_id,
            Some(context_key(context)),
            events,
        )
    }
    fn append_batch_for_run_if_unchanged(
        &self,
        context: &SagaContext,
        expected_last_seq: Option<u64>,
        events: Vec<ParticipantEvent>,
    ) -> Result<Option<Vec<u64>>, JournalError> {
        crate::context::validate_saga_context(context).map_err(storage)?;
        let key = context_key(context);
        validate_batch_events(context.saga_id, Some(&key), &events)?;
        let mut state = self.state()?;
        let actual_last_seq = state
            .runs
            .get(&key)
            .and_then(|run| run.rows.keys().next_back().copied());
        if actual_last_seq != expected_last_seq {
            return Ok(None);
        }
        if events.is_empty() {
            return Ok(Some(Vec::new()));
        }
        Self::batch(&mut state, context.saga_id, Some(key), events).map(Some)
    }
    fn admit_and_record_intent(
        &self,
        c: &SagaContext,
        dedupe_key: &str,
        triggering_event: &str,
    ) -> Result<StoreAdmission, JournalError> {
        crate::context::validate_saga_context(c).map_err(storage)?;
        validate_dedupe_key_len(dedupe_key)?;
        let mut state = self.state()?;
        if state
            .by_saga
            .get(&c.saga_id.get())
            .is_some_and(|keys| keys.iter().any(|k| k.1.is_empty()))
        {
            return Ok(StoreAdmission::Rejected(
                ParticipantAdmission::LegacyHistory,
            ));
        }
        if let Some(reason) = admission(
            c,
            state
                .by_saga
                .get(&c.saga_id.get())
                .into_iter()
                .flatten()
                .filter(|k| k.1 == c.saga_type)
                .map(|k| (k, &state.runs[k].summary)),
        ) {
            return Ok(StoreAdmission::Rejected(reason));
        }
        let key = context_key(c);
        if state
            .runs
            .get(&key)
            .is_some_and(|r| r.dedupe.contains(dedupe_key))
        {
            return Ok(StoreAdmission::Duplicate);
        }
        let needs_run_header = state.runs.get(&key).is_none_or(|run| {
            !run.rows
                .values()
                .any(|entry| matches!(entry.event, ParticipantEvent::ParticipantRunRecorded { .. }))
        });
        Self::batch(
            &mut state,
            c.saga_id,
            Some(key.clone()),
            intent(c, triggering_event, needs_run_header),
        )?;
        state
            .runs
            .get_mut(&key)
            .unwrap()
            .dedupe
            .insert(dedupe_key.into());
        Ok(StoreAdmission::Admitted)
    }
    fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
        {
            let mut ids: Vec<_> = self
                .state()?
                .unresolved
                .iter()
                .map(|k| SagaId::new(k.0))
                .collect();
            ids.dedup(); // Ordered index: O(U), no per-saga scans or tree inserts.
            Ok(ids)
        }
    }
    fn compact_terminal_detail(&self, batch_limit: usize) -> Result<usize, JournalError> {
        Ok(self
            .state()?
            .maintain(None, batch_limit, keep_participant_proof))
    }
    fn prune_resolved_before(
        &self,
        cutoff_millis: u64,
        batch_limit: usize,
    ) -> Result<usize, JournalError> {
        Ok(self
            .state()?
            .maintain(Some(cutoff_millis), batch_limit, keep_participant_proof))
    }
}

#[cfg(test)]
mod capacity_guard_tests {
    use super::*;
    use crate::{DeterministicContextBuilder, ParticipantTerminalKind, SagaContext};

    fn ctx(id: u64) -> SagaContext {
        DeterministicContextBuilder::default()
            .with_saga_id(id)
            .build()
    }

    fn terminal_event(c: &SagaContext, outcome: ParticipantTerminalKind) -> ParticipantEvent {
        ParticipantEvent::ParticipantTerminalRecorded {
            saga_type: c.saga_type.clone(),
            saga_started_at_millis: c.saga_started_at_millis,
            outcome,
            reason: "test".into(),
            recorded_at_millis: 10,
        }
    }

    #[test]
    fn memory_active_run_progress_and_completion_allowed_above_protected_capacity() {
        let store = InMemoryParticipantStore::with_capacity(4, 1);
        let run1 = ctx(1);
        let run2 = ctx(2);
        let run3 = ctx(3);

        // Admit and cleanly complete Run 1 so it leaves the unresolved set.
        assert_eq!(
            store
                .admit_and_record_intent(&run1, "trigger", "SagaStarted")
                .unwrap(),
            StoreAdmission::Admitted
        );
        store
            .append_for_run(
                &run1,
                terminal_event(&run1, ParticipantTerminalKind::Completed),
            )
            .unwrap();
        assert!(store.unresolved_saga_ids().unwrap().is_empty());

        // Admit Run 2 so unresolved count reaches protected_capacity (1).
        assert_eq!(
            store
                .admit_and_record_intent(&run2, "trigger", "SagaStarted")
                .unwrap(),
            StoreAdmission::Admitted
        );
        assert_eq!(store.unresolved_saga_ids().unwrap(), vec![run2.saga_id]);

        // Escalate Run 1 to Quarantined; Run 1 already exists so unresolved grows to 2 > 1.
        store
            .append_for_run(
                &run1,
                ParticipantEvent::Quarantined {
                    reason: "late quarantine".into(),
                    quarantined_at_millis: 20,
                },
            )
            .unwrap();
        assert_eq!(
            store.unresolved_saga_ids().unwrap(),
            vec![run1.saga_id, run2.saga_id]
        );

        // Brand-new unresolved Run 3 must still be rejected while above protected_capacity.
        let err = store
            .admit_and_record_intent(&run3, "trigger", "SagaStarted")
            .unwrap_err();
        assert!(
            matches!(err, JournalError::Storage(msg) if msg.contains("protected run capacity exceeded"))
        );

        // Already-active Run 2 must still be able to record progress and complete, freeing its slot.
        store
            .append_for_run(
                &run2,
                ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: 25,
                },
            )
            .unwrap();
        store
            .append_for_run(
                &run2,
                terminal_event(&run2, ParticipantTerminalKind::Completed),
            )
            .unwrap();
        assert_eq!(store.unresolved_saga_ids().unwrap(), vec![run1.saga_id]);

        // Brand-new unresolved Run 3 must still be rejected while at protected_capacity (1).
        let err = store
            .admit_and_record_intent(&run3, "trigger", "SagaStarted")
            .unwrap_err();
        assert!(
            matches!(err, JournalError::Storage(msg) if msg.contains("protected run capacity exceeded"))
        );
    }
}

#[cfg(test)]
mod round9_regression_tests {
    use super::*;
    use crate::{DeterministicContextBuilder, ParticipantTerminalKind, SagaContext};

    fn ctx(id: u64) -> SagaContext {
        DeterministicContextBuilder::default()
            .with_saga_id(id)
            .build()
    }

    fn completed_at(c: &SagaContext, at: u64) -> ParticipantEvent {
        ParticipantEvent::ParticipantTerminalRecorded {
            saga_type: c.saga_type.clone(),
            saga_started_at_millis: c.saga_started_at_millis,
            outcome: ParticipantTerminalKind::Completed,
            reason: "done".into(),
            recorded_at_millis: at,
        }
    }

    fn failed_at(c: &SagaContext, at: u64) -> ParticipantEvent {
        ParticipantEvent::ParticipantTerminalRecorded {
            saga_type: c.saga_type.clone(),
            saga_started_at_millis: c.saga_started_at_millis,
            outcome: ParticipantTerminalKind::Failed,
            reason: "failed".into(),
            recorded_at_millis: at,
        }
    }

    fn run_recorded(c: &SagaContext) -> ParticipantEvent {
        ParticipantEvent::ParticipantRunRecorded {
            saga_type: c.saga_type.clone(),
            saga_started_at_millis: c.saga_started_at_millis,
            recorded_at_millis: 1,
        }
    }

    fn comp_completed(completed_at_millis: u64) -> ParticipantEvent {
        ParticipantEvent::CompensationCompleted {
            completed_at_millis,
        }
    }

    fn detail_row(attempt: u32) -> ParticipantEvent {
        ParticipantEvent::StepExecutionStarted {
            attempt,
            started_at_millis: 2,
        }
    }

    // P1-1 helper: 255 expired completed runs (1 fence row each) + 1 expired failed run
    // with header + 2 Keep proof rows + Failed fence. First prune budget (256) deletes
    // the 255 completed runs (budget left = 1); the failed run must remain completely
    // intact (all Keep proof rows + header + fence) until the second prune call removes
    // them atomically together.
    fn assert_partial_prune_preserves_failed_proof(store: &impl ParticipantStore) {
        for id in 1..=255 {
            let c = ctx(id);
            store
                .append_for_run(&c, completed_at(&c, 100 + id))
                .unwrap();
        }
        let failed = ctx(1000);
        store
            .append_batch_for_run(
                &failed,
                vec![
                    run_recorded(&failed),
                    comp_completed(1),
                    comp_completed(2),
                    failed_at(&failed, 500),
                ],
            )
            .unwrap();

        assert_eq!(store.prune_resolved_before(10_000, 256).unwrap(), 255);
        let after_first = store
            .read_for_saga_type(&failed.saga_type, failed.saga_id)
            .unwrap();
        assert_eq!(
            after_first
                .iter()
                .filter(|e| matches!(e.event, ParticipantEvent::CompensationCompleted { .. }))
                .count(),
            2,
            "failed run proof rows must NOT be partially deleted while fence remains"
        );
        assert!(after_first.iter().any(|e| matches!(
            e.event,
            ParticipantEvent::ParticipantTerminalRecorded { .. }
        )));

        assert_eq!(store.prune_resolved_before(10_000, 256).unwrap(), 1);
        assert!(
            store
                .read_for_saga_type(&failed.saga_type, failed.saga_id)
                .unwrap()
                .is_empty()
        );
    }

    // P1-1 helper: single expired failed run with 254 detail rows + Keep proof rows + header + fence.
    // Call 1 deletes the 254 detail rows; header, both Keep proof rows, and fence must stay intact.
    fn assert_large_failed_run_prune_preserves_proof_until_final(store: &impl ParticipantStore) {
        let failed = ctx(2000);
        let mut events = vec![run_recorded(&failed)];
        for attempt in 1..=254 {
            events.push(detail_row(attempt));
        }
        events.push(comp_completed(1));
        events.push(comp_completed(2));
        events.push(failed_at(&failed, 500));
        store.append_batch_for_run(&failed, events).unwrap();

        // First prune removes 256 detail rows; Keep proof rows, header, and fence survive.
        assert_eq!(store.prune_resolved_before(10_000, 256).unwrap(), 1);
        let after_first = store
            .read_for_saga_type(&failed.saga_type, failed.saga_id)
            .unwrap();
        assert_eq!(
            after_first
                .iter()
                .filter(|e| matches!(e.event, ParticipantEvent::CompensationCompleted { .. }))
                .count(),
            2,
            "Keep proof rows must survive intermediate prune batch"
        );
        assert!(
            after_first
                .iter()
                .any(|e| matches!(e.event, ParticipantEvent::ParticipantRunRecorded { .. }))
        );
        assert!(after_first.iter().any(|e| matches!(
            e.event,
            ParticipantEvent::ParticipantTerminalRecorded { .. }
        )));

        // Second prune removes remaining detail rows + header + proof rows + fence atomically.
        assert_eq!(store.prune_resolved_before(10_000, 256).unwrap(), 1);
        assert!(
            store
                .read_for_saga_type(&failed.saga_type, failed.saga_id)
                .unwrap()
                .is_empty()
        );
    }

    // P1-1 helper: single expired failed run with >255 Keep proof rows + header + fence.
    fn assert_over_budget_keep_proof_run_prunes_atomically(store: &impl ParticipantStore) {
        let failed = ctx(3000);
        let mut events = vec![run_recorded(&failed), detail_row(1)];
        for attempt in 1u64..=260 {
            events.push(comp_completed(5 + attempt));
        }
        events.push(failed_at(&failed, 500));
        store.append_batch_for_run(&failed, events).unwrap();

        // First prune removes only the 1 Delete row; all 260 Keep rows, header, and fence stay.
        assert_eq!(store.prune_resolved_before(10_000, 256).unwrap(), 1);
        let after_first = store
            .read_for_saga_type(&failed.saga_type, failed.saga_id)
            .unwrap();
        assert_eq!(
            after_first
                .iter()
                .filter(|e| matches!(e.event, ParticipantEvent::CompensationCompleted { .. }))
                .count(),
            260,
            "all Keep proof rows must remain intact until the final atomic prune commit"
        );
        assert!(
            after_first
                .iter()
                .any(|e| matches!(e.event, ParticipantEvent::ParticipantRunRecorded { .. }))
        );
        assert!(after_first.iter().any(|e| matches!(
            e.event,
            ParticipantEvent::ParticipantTerminalRecorded { .. }
        )));

        // Second prune starts with full 256 budget and zero Delete rows/markers; deletes all
        // Keep proof rows, header, and fence atomically.
        assert_eq!(store.prune_resolved_before(10_000, 256).unwrap(), 1);
        assert!(
            store
                .read_for_saga_type(&failed.saga_type, failed.saga_id)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn round9_memory_participant_partial_prune_preserves_failed_proof() {
        assert_partial_prune_preserves_failed_proof(&InMemoryParticipantStore::with_capacity(
            512, 16,
        ));
    }

    #[test]
    fn round9_memory_participant_large_failed_run_prune_preserves_proof() {
        assert_large_failed_run_prune_preserves_proof_until_final(
            &InMemoryParticipantStore::with_capacity(512, 16),
        );
    }

    #[test]
    fn round9_memory_participant_over_budget_keep_proof_prunes_atomically() {
        assert_over_budget_keep_proof_run_prunes_atomically(
            &InMemoryParticipantStore::with_capacity(512, 16),
        );
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn round9_lmdb_participant_partial_prune_preserves_failed_proof() {
        let dir = tempfile::tempdir().unwrap();
        let store = lmdb::LmdbParticipantStore::open(dir.path(), "round9_p").unwrap();
        assert_partial_prune_preserves_failed_proof(&store);
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn round9_lmdb_participant_large_failed_run_prune_preserves_proof() {
        let dir = tempfile::tempdir().unwrap();
        let store = lmdb::LmdbParticipantStore::open(dir.path(), "round9_p").unwrap();
        assert_large_failed_run_prune_preserves_proof_until_final(&store);
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn round9_lmdb_participant_over_budget_keep_proof_prunes_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let store = lmdb::LmdbParticipantStore::open(dir.path(), "round9_p").unwrap();
        assert_over_budget_keep_proof_run_prunes_atomically(&store);
    }

    // P1-2: InMemoryParticipantStore::batch must evict ordinary runs only after the full batch.
    #[test]
    fn round9_memory_participant_batch_defers_eviction_until_end() {
        // Case 1: terminal_capacity = 1, R1 completed at ts=1000.
        // Batch on R2: [Completed(ts=500), Quarantined(ts=600)] must NOT evict R2 mid-batch.
        let store = InMemoryParticipantStore::with_capacity(1, 4);
        let r1 = ctx(1);
        let r2 = ctx(2);
        store.append_for_run(&r1, completed_at(&r1, 1000)).unwrap();
        store
            .admit_and_record_intent(&r2, "dedupe-r2", "start")
            .unwrap();
        store
            .append_batch_for_run(
                &r2,
                vec![
                    completed_at(&r2, 500),
                    ParticipantEvent::Quarantined {
                        reason: "late quarantine".into(),
                        quarantined_at_millis: 600,
                    },
                ],
            )
            .unwrap();
        assert!(store.is_processed_for_run(&r2, "dedupe-r2").unwrap());
        let r2_rows = store.read_for_saga_type(&r2.saga_type, r2.saga_id).unwrap();
        assert!(
            r2_rows
                .iter()
                .any(|e| matches!(e.event, ParticipantEvent::ParticipantRunRecorded { .. }))
        );
        assert!(r2_rows.iter().any(|e| matches!(
            e.event,
            ParticipantEvent::ParticipantTerminalRecorded { .. }
        )));
        assert!(
            r2_rows
                .iter()
                .any(|e| matches!(e.event, ParticipantEvent::Quarantined { .. }))
        );

        // Case 2: terminal_capacity = 2, R1 completed at ts=1000, R2 completed at ts=2000.
        // Batch on R3: [Completed(ts=300), Quarantined(ts=310)] must NOT spuriously evict R1.
        let store2 = InMemoryParticipantStore::with_capacity(2, 4);
        let r1 = ctx(10);
        let r2 = ctx(20);
        let r3 = ctx(30);
        store2.append_for_run(&r1, completed_at(&r1, 1000)).unwrap();
        store2.append_for_run(&r2, completed_at(&r2, 2000)).unwrap();
        store2
            .append_batch_for_run(
                &r3,
                vec![
                    completed_at(&r3, 300),
                    ParticipantEvent::Quarantined {
                        reason: "late quarantine".into(),
                        quarantined_at_millis: 310,
                    },
                ],
            )
            .unwrap();
        assert_eq!(
            store2
                .read_for_saga_type(&r1.saga_type, r1.saga_id)
                .unwrap()
                .len(),
            1,
            "R1 must not be spuriously evicted by R3's transient Completed->Quarantined transition"
        );
        assert_eq!(
            store2
                .read_for_saga_type(&r2.saga_type, r2.saga_id)
                .unwrap()
                .len(),
            1
        );
    }

    // P2-2: InMemoryParticipantStore::append_batch_for_run_if_unchanged validation-order parity with LMDB.
    #[test]
    fn round9_memory_participant_cas_validates_events_before_seq_check() {
        let store = InMemoryParticipantStore::with_capacity(16, 4);
        let target = ctx(1);
        let mut other = ctx(2);
        other.saga_started_at_millis += 1;
        store
            .append_for_run(&target, run_recorded(&target))
            .unwrap();
        let err = store
            .append_batch_for_run_if_unchanged(
                &target,
                Some(999), // stale expected_last_seq
                vec![run_recorded(&other)],
            )
            .unwrap_err();
        assert!(matches!(err, JournalError::Storage(_)));
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn round9_lmdb_participant_cas_validates_events_before_seq_check() {
        let dir = tempfile::tempdir().unwrap();
        let store = lmdb::LmdbParticipantStore::open(dir.path(), "round9_cas").unwrap();
        let target = ctx(1);
        let mut other = ctx(2);
        other.saga_started_at_millis += 1;
        store
            .append_for_run(&target, run_recorded(&target))
            .unwrap();
        let err = store
            .append_batch_for_run_if_unchanged(&target, Some(999), vec![run_recorded(&other)])
            .unwrap_err();
        assert!(matches!(err, JournalError::Storage(_)));
    }
}

#[cfg(test)]
mod round10_regression_tests {
    use super::*;
    use crate::{DeterministicContextBuilder, ParticipantTerminalKind, SagaContext};

    fn ctx(id: u64) -> SagaContext {
        DeterministicContextBuilder::default()
            .with_saga_id(id)
            .build()
    }

    fn completed_at(c: &SagaContext, at: u64) -> ParticipantEvent {
        ParticipantEvent::ParticipantTerminalRecorded {
            saga_type: c.saga_type.clone(),
            saga_started_at_millis: c.saga_started_at_millis,
            outcome: ParticipantTerminalKind::Completed,
            reason: "done".into(),
            recorded_at_millis: at,
        }
    }

    fn failed_at(c: &SagaContext, at: u64) -> ParticipantEvent {
        ParticipantEvent::ParticipantTerminalRecorded {
            saga_type: c.saga_type.clone(),
            saga_started_at_millis: c.saga_started_at_millis,
            outcome: ParticipantTerminalKind::Failed,
            reason: "failed".into(),
            recorded_at_millis: at,
        }
    }

    fn run_recorded(c: &SagaContext) -> ParticipantEvent {
        ParticipantEvent::ParticipantRunRecorded {
            saga_type: c.saga_type.clone(),
            saga_started_at_millis: c.saga_started_at_millis,
            recorded_at_millis: 1,
        }
    }

    fn comp_completed(completed_at_millis: u64) -> ParticipantEvent {
        ParticipantEvent::CompensationCompleted {
            completed_at_millis,
        }
    }

    fn assert_partial_marker_prune_keeps_run_compactable(store: &impl ParticipantStore) {
        for id in 1..=255 {
            let c = ctx(id);
            store
                .append_for_run(&c, completed_at(&c, 100 + id))
                .unwrap();
        }
        let failed = ctx(1000);
        store
            .append_batch_for_run(
                &failed,
                vec![
                    run_recorded(&failed),
                    comp_completed(1),
                    failed_at(&failed, 500),
                ],
            )
            .unwrap();
        assert!(store.check_and_mark_for_run(&failed, "m1").unwrap());
        assert!(store.check_and_mark_for_run(&failed, "m2").unwrap());

        // 255 completed runs consume 255 units of the 256 batch budget, leaving 1 unit
        // for the failed run: 1 dedupe marker is removed while markers_remain == true.
        assert_eq!(store.prune_resolved_before(10_000, 256).unwrap(), 256);

        let after_prune = store
            .read_for_saga_type(&failed.saga_type, failed.saga_id)
            .unwrap();
        assert_eq!(after_prune.len(), 3);
        assert!(
            after_prune
                .iter()
                .any(|e| matches!(e.event, ParticipantEvent::ParticipantRunRecorded { .. }))
        );
        assert!(
            after_prune
                .iter()
                .any(|e| matches!(e.event, ParticipantEvent::CompensationCompleted { .. }))
        );
        assert!(after_prune.iter().any(|e| matches!(
            e.event,
            ParticipantEvent::ParticipantTerminalRecorded {
                outcome: ParticipantTerminalKind::Failed,
                ..
            }
        )));
        let remaining_markers = [
            store.is_processed_for_run(&failed, "m1").unwrap(),
            store.is_processed_for_run(&failed, "m2").unwrap(),
        ]
        .into_iter()
        .filter(|&present| present)
        .count();
        assert_eq!(remaining_markers, 1);

        // Because ParticipantRunRecorded is still retained, the run must NOT have been
        // marked compacted: compact_terminal_detail must compact it now.
        let compacted = store.compact_terminal_detail(256).unwrap();
        assert!(
            compacted > 0,
            "expected compact_terminal_detail to compact held ParticipantRunRecorded, got {compacted}"
        );
        let after_compact = store
            .read_for_saga_type(&failed.saga_type, failed.saga_id)
            .unwrap();
        assert_eq!(after_compact.len(), 2);
        assert!(
            !after_compact
                .iter()
                .any(|e| matches!(e.event, ParticipantEvent::ParticipantRunRecorded { .. }))
        );
        assert!(
            after_compact
                .iter()
                .any(|e| matches!(e.event, ParticipantEvent::CompensationCompleted { .. }))
        );
        assert!(after_compact.iter().any(|e| matches!(
            e.event,
            ParticipantEvent::ParticipantTerminalRecorded {
                outcome: ParticipantTerminalKind::Failed,
                ..
            }
        )));

        // Subsequent prune removes the remaining marker, proof row, and fence.
        assert_eq!(store.prune_resolved_before(10_000, 256).unwrap(), 1);
        assert!(
            store
                .read_for_saga_type(&failed.saga_type, failed.saga_id)
                .unwrap()
                .is_empty()
        );
        assert!(!store.is_processed_for_run(&failed, "m1").unwrap());
        assert!(!store.is_processed_for_run(&failed, "m2").unwrap());
    }

    #[test]
    fn round10_memory_partial_marker_prune_keeps_run_compactable() {
        assert_partial_marker_prune_keeps_run_compactable(
            &InMemoryParticipantStore::with_capacity(512, 16),
        );
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn round10_lmdb_partial_marker_prune_keeps_run_compactable() {
        let dir = tempfile::tempdir().unwrap();
        let store = lmdb::LmdbParticipantStore::open(dir.path(), "round10_p").unwrap();
        assert_partial_marker_prune_keeps_run_compactable(&store);
    }
}

#[cfg(feature = "lmdb")]
pub mod lmdb {
    use super::*;
    use crate::lmdb_owner::{
        IndexedStore, LmdbEnvOwner, LmdbTxError, StagedRow, decode_rkyv_with_scratch,
        decode_summary, dedupe_key, delete_prefix_cursor, has_empty_saga_type, hex, parse_row_key,
        parse_run, parse_saga_id, run_key, validate_archived_saga_context, validate_saga_context,
        with_archived_rkyv,
    };
    pub use crate::lmdb_owner::{LmdbMaintenanceConfig, LmdbOpenOptions};
    use shared_lmdb::heed;
    use shared_lmdb::heed::{
        Database,
        types::{Bytes, Str},
    };
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// LMDB-backed implementation of `ParticipantStore` scoped to a single participant key.
    #[derive(Debug)]
    pub struct LmdbParticipantStore {
        db: IndexedStore,
        dedupe: Database<Str, Bytes>,
        legacy_flag: String,
        has_legacy_untyped: AtomicBool,
    }
    impl LmdbParticipantStore {
        fn validate_participant_key(participant_key: &str) -> Result<(), JournalError> {
            if participant_key.is_empty() || participant_key.len() > 100 {
                return Err(storage("invalid participant key"));
            }
            Ok(())
        }
        /// Opens or creates a participant store for `participant_key` in the shared LMDB environment at `path`.
        pub fn open(path: &Path, participant_key: &str) -> Result<Self, JournalError> {
            Self::validate_participant_key(participant_key)?;
            Self::with_owner(
                participant_key,
                LmdbEnvOwner::acquire_schema(path).map_err(storage)?,
                None,
            )
        }
        /// Opens or creates a participant store for `participant_key` using explicit `LmdbOpenOptions`.
        pub fn open_with_options(
            path: &Path,
            participant_key: &str,
            options: LmdbOpenOptions,
        ) -> Result<Self, JournalError> {
            Self::validate_participant_key(participant_key)?;
            let owner =
                LmdbEnvOwner::acquire_schema_with_options(path, &options).map_err(storage)?;
            Self::with_owner(participant_key, owner, options.maintenance)
        }
        fn with_owner(
            participant_key: &str,
            owner: LmdbEnvOwner,
            maintenance: Option<LmdbMaintenanceConfig>,
        ) -> Result<Self, JournalError> {
            Self::validate_participant_key(participant_key)?;
            let mut db =
                IndexedStore::open(owner, "participant", format!("{}:", hex(participant_key)))
                    .map_err(storage)?;
            let legacy_flag = format!("participant:{}has_legacy_untyped", db.namespace);
            let cached_flag = db
                .with_read_txn(|rtxn| {
                    let val = match db.meta.get(rtxn, &legacy_flag).map_err(LmdbTxError::Heed)? {
                        Some("1") => Some(true),
                        Some("0") => Some(false),
                        Some(_) => Some(true),
                        None => None,
                    };
                    Ok(val)
                })
                .map_err(storage)?;
            let has_legacy = match cached_flag {
                Some(val) => val,
                None => db
                    .with_write_txn(|txn| {
                        let val = match db.meta.get(txn, &legacy_flag).map_err(LmdbTxError::Heed)? {
                            Some("1") => true,
                            Some("0") => false,
                            Some(_) => true,
                            None => {
                                let mut found = false;
                                for row in db
                                    .runs
                                    .prefix_iter(txn, &db.namespace)
                                    .map_err(LmdbTxError::Heed)?
                                {
                                    let (key, _) = row.map_err(LmdbTxError::Heed)?;
                                    if has_empty_saga_type(&db.namespace, key)
                                        .map_err(LmdbTxError::Other)?
                                    {
                                        found = true;
                                        break;
                                    }
                                }
                                db.meta
                                    .put(txn, &legacy_flag, if found { "1" } else { "0" })
                                    .map_err(LmdbTxError::Heed)?;
                                found
                            }
                        };
                        Ok(val)
                    })
                    .map_err(storage)?,
            };
            if let Some(config) = maintenance {
                let ns = db.namespace.clone();
                db.register_maintenance(&config, move |key, bytes, summary, scratch| {
                    decide_participant_compaction_row(&ns, key, bytes, summary, scratch)
                })
                .map_err(storage)?;
            }
            let dedupe = db.dedupe;
            Ok(Self {
                db,
                dedupe,
                legacy_flag,
                has_legacy_untyped: AtomicBool::new(has_legacy),
            })
        }
        fn has_legacy_untyped(&self, txn: &heed::RoTxn<'_>) -> Result<bool, JournalError> {
            if self.has_legacy_untyped.load(Ordering::Acquire) {
                return Ok(true);
            }
            if matches!(
                self.db.meta.get(txn, &self.legacy_flag).map_err(storage)?,
                Some(v) if v != "0"
            ) {
                self.has_legacy_untyped.store(true, Ordering::Release);
                return Ok(true);
            }
            Ok(false)
        }
        fn mark_legacy_committed(&self, saw_legacy: bool) {
            if saw_legacy {
                self.has_legacy_untyped.store(true, Ordering::Release);
            }
        }
        fn prune_prefix(&self, prefix: &str) -> Result<(), JournalError> {
            self.db
                .with_write_txn(|txn| {
                    // Bounded O(1)-memory loop for `runs` because `remove_summary`
                    // deletes secondary `~age:` / `~detail:` keys in the same DB.
                    let mut batch = Vec::with_capacity(64);
                    loop {
                        batch.clear();
                        for row in self
                            .db
                            .runs
                            .prefix_iter(txn, prefix)
                            .map_err(LmdbTxError::Heed)?
                        {
                            let (k, _) = row.map_err(LmdbTxError::Heed)?;
                            batch.push(k.to_owned());
                            if batch.len() == 64 {
                                break;
                            }
                        }
                        if batch.is_empty() {
                            break;
                        }
                        for run in &batch {
                            self.db.remove_summary(txn, run)?;
                        }
                    }
                    for db in [self.db.rows, self.dedupe, self.db.unresolved] {
                        delete_prefix_cursor(txn, db, prefix).map_err(LmdbTxError::Heed)?;
                    }
                    Ok(())
                })
                .map_err(storage)
        }
        fn stage_events(
            &self,
            initial_key: (RunKey, Option<RunSummary>),
            events: &[ParticipantEvent],
            ev_keys: &[Option<RunKey>],
        ) -> Result<(Vec<StagedRow<ParticipantEvent>>, bool), String> {
            let (mut current, mut known_initial) = {
                let (key, summary) = initial_key;
                let known = summary.map(|s| (run_key(&self.db.namespace, &key), s));
                (key, known)
            };
            let mut staged = Vec::with_capacity(events.len());
            let mut saw_legacy = false;
            for (event, ev_key) in events.iter().zip(ev_keys.iter()) {
                if let Some(key) = ev_key {
                    current = key.clone();
                }
                let encoded_run = run_key(&self.db.namespace, &current)?;
                let known_previous = if let Some((Ok(ref known_key), ref known_summary)) =
                    known_initial
                    && known_key == &encoded_run
                {
                    let s = known_summary.clone();
                    known_initial = None;
                    Some(s)
                } else {
                    None
                };
                let (mut phase, at_millis) = participant_phase(event);
                if current.1.is_empty() {
                    saw_legacy = true;
                    if phase != 3 {
                        phase = 0;
                    }
                }
                staged.push(StagedRow {
                    run_key: encoded_run,
                    known_previous,
                    run_start_millis: current.2,
                    phase,
                    at_millis,
                    payload: event.clone(),
                });
            }
            Ok((staged, saw_legacy))
        }
        fn batch_tx(
            &self,
            txn: &mut heed::RwTxn<'_>,
            staged: &[StagedRow<ParticipantEvent>],
            saw_legacy: bool,
        ) -> Result<Vec<u64>, LmdbTxError> {
            let mark_legacy = saw_legacy && !self.has_legacy_untyped.load(Ordering::Acquire);
            self.db.append_staged_rows(
                txn,
                staged,
                |sequence, event| {
                    let entry = JournalEntry {
                        sequence,
                        recorded_at_millis: SagaContext::now_millis(),
                        event: event.clone(),
                    };
                    rkyv::to_bytes::<rkyv::rancor::Error>(&entry).map_err(|e| e.to_string())
                },
                |txn| {
                    if mark_legacy {
                        self.db
                            .meta
                            .put(txn, &self.legacy_flag, "1")
                            .map_err(LmdbTxError::Heed)?;
                    }
                    Ok(())
                },
            )
        }
        #[cfg(test)]
        pub(super) fn append_raw_untyped_for_test(
            &self,
            saga_id: SagaId,
            event: ParticipantEvent,
        ) -> Result<u64, JournalError> {
            let events = vec![event];
            let ev_keys = validate_batch_events(saga_id, None, &events)?;
            let (staged, saw_legacy) = self
                .stage_events(((saga_id.get(), "".into(), 0), None), &events, &ev_keys)
                .map_err(storage)?;
            let sequences = self
                .db
                .with_write_txn(|txn| self.batch_tx(txn, &staged, saw_legacy))
                .map_err(storage)?;
            self.mark_legacy_committed(saw_legacy);
            Ok(sequences[0])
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
        pub(super) fn legacy_flag_is_set_for_test(&self) -> bool {
            self.has_legacy_untyped.load(Ordering::Acquire)
        }
    }
    impl ParticipantStore for LmdbParticipantStore {
        fn max_run_start_millis(&self) -> Result<u64, JournalError> {
            self.db.max_run_start_millis().map_err(storage)
        }

        fn append_for_run(
            &self,
            context: &SagaContext,
            event: ParticipantEvent,
        ) -> Result<u64, JournalError> {
            Ok(self.append_batch_for_run(context, vec![event])?[0])
        }
        fn read_for_saga_type(
            &self,
            saga_type: &str,
            saga_id: SagaId,
        ) -> Result<Vec<JournalEntry>, JournalError> {
            self.db
                .with_read_txn(|txn| {
                    let mut rows = Vec::new();
                    let mut scratch = rkyv::util::AlignedVec::<16>::new();
                    let primary = self.db.saga_type_prefix(saga_type, saga_id.get());
                    for row in self
                        .db
                        .rows
                        .prefix_iter(txn, &primary)
                        .map_err(LmdbTxError::Heed)?
                    {
                        let (key, bytes) = row.map_err(LmdbTxError::Heed)?;
                        let (_, entry) = decode_indexed_entry_inner(
                            &self.db.namespace,
                            Some(saga_id),
                            key,
                            bytes,
                            Some(&mut scratch),
                        )
                        .map_err(LmdbTxError::Other)?;
                        rows.push(entry);
                    }
                    if !saga_type.is_empty()
                        && self
                            .has_legacy_untyped(txn)
                            .map_err(|e| LmdbTxError::Other(e.to_string()))?
                    {
                        let legacy = self.db.saga_type_prefix("", saga_id.get());
                        for row in self
                            .db
                            .rows
                            .prefix_iter(txn, &legacy)
                            .map_err(LmdbTxError::Heed)?
                        {
                            let (key, bytes) = row.map_err(LmdbTxError::Heed)?;
                            let (_, entry) = decode_indexed_entry_inner(
                                &self.db.namespace,
                                Some(saga_id),
                                key,
                                bytes,
                                Some(&mut scratch),
                            )
                            .map_err(LmdbTxError::Other)?;
                            rows.push(entry);
                        }
                    }
                    rows.sort_by_key(|e| e.sequence);
                    Ok(rows)
                })
                .map_err(storage)
        }
        fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
            self.db
                .with_read_txn(|txn| {
                    let mut ids = Vec::new();
                    for row in self
                        .db
                        .runs
                        .prefix_iter(txn, &self.db.namespace)
                        .map_err(LmdbTxError::Heed)?
                    {
                        let (key, _) = row.map_err(LmdbTxError::Heed)?;
                        let id = SagaId::new(
                            parse_saga_id(&self.db.namespace, key).map_err(LmdbTxError::Other)?,
                        );
                        if ids.last() != Some(&id) {
                            ids.push(id);
                        }
                    }
                    Ok(ids)
                })
                .map_err(storage)
        }
        fn prune_for_saga_type(
            &self,
            saga_type: &str,
            saga_id: SagaId,
        ) -> Result<(), JournalError> {
            self.prune_prefix(&self.db.saga_type_prefix(saga_type, saga_id.get()))
        }

        fn is_processed_for_run(
            &self,
            context: &SagaContext,
            marker: &str,
        ) -> Result<bool, JournalError> {
            if context.saga_type.is_empty() {
                return Err(storage("empty saga type"));
            }
            validate_dedupe_key_len(marker)?;
            let run = run_key(&self.db.namespace, &context_key(context)).map_err(storage)?;
            let key = dedupe_key(&run, marker).map_err(storage)?;
            self.db
                .with_read_txn(|rtxn| {
                    Ok(self
                        .dedupe
                        .get(rtxn, &key)
                        .map_err(LmdbTxError::Heed)?
                        .is_some())
                })
                .map_err(storage)
        }
        fn check_and_mark_for_run(
            &self,
            context: &SagaContext,
            marker: &str,
        ) -> Result<bool, JournalError> {
            if context.saga_type.is_empty() {
                return Err(storage("empty saga type"));
            }
            let run = run_key(&self.db.namespace, &context_key(context)).map_err(storage)?;
            let key = dedupe_key(&run, marker).map_err(storage)?;
            // Fast path: avoid acquiring an exclusive write transaction / fsync
            // when the marker already exists or run evidence is absent.
            let already_marked = self
                .db
                .with_read_txn(|rtxn| {
                    if self
                        .db
                        .runs
                        .get(rtxn, &run)
                        .map_err(LmdbTxError::Heed)?
                        .is_none()
                    {
                        return Err(LmdbTxError::Other(
                            "marker requires durable run evidence".into(),
                        ));
                    }
                    Ok(self
                        .dedupe
                        .get(rtxn, &key)
                        .map_err(LmdbTxError::Heed)?
                        .is_some())
                })
                .map_err(storage)?;
            if already_marked {
                return Ok(false);
            }
            self.db
                .with_write_txn(|txn| {
                    if self
                        .db
                        .runs
                        .get(txn, &run)
                        .map_err(LmdbTxError::Heed)?
                        .is_none()
                    {
                        return Err(LmdbTxError::Other(
                            "marker requires durable run evidence".into(),
                        ));
                    }
                    if self
                        .dedupe
                        .get(txn, &key)
                        .map_err(LmdbTxError::Heed)?
                        .is_some()
                    {
                        return Ok(false);
                    }
                    self.dedupe.put(txn, &key, &[]).map_err(LmdbTxError::Heed)?;
                    Ok(true)
                })
                .map_err(storage)
        }
        fn remove_processed_for_run(
            &self,
            context: &SagaContext,
            marker: &str,
        ) -> Result<(), JournalError> {
            if context.saga_type.is_empty() {
                return Err(storage("empty saga type"));
            }
            if marker.len() > MAX_DEDUPE_KEY_BYTES {
                return Ok(());
            }
            let run = run_key(&self.db.namespace, &context_key(context)).map_err(storage)?;
            let key = dedupe_key(&run, marker).map_err(storage)?;
            self.db
                .with_write_txn(|txn| {
                    self.dedupe.delete(txn, &key).map_err(LmdbTxError::Heed)?;
                    Ok(())
                })
                .map_err(storage)
        }
        fn append_batch_for_run(
            &self,
            context: &SagaContext,
            events: Vec<ParticipantEvent>,
        ) -> Result<Vec<u64>, JournalError> {
            crate::context::validate_saga_context(context).map_err(storage)?;
            if events.is_empty() {
                return Ok(Vec::new());
            }
            let expected = context_key(context);
            let ev_keys = validate_batch_events(context.saga_id, Some(&expected), &events)?;
            let (staged, saw_legacy) = self
                .stage_events((expected, None), &events, &ev_keys)
                .map_err(storage)?;
            let sequences = self
                .db
                .with_write_txn(|txn| self.batch_tx(txn, &staged, saw_legacy))
                .map_err(storage)?;
            self.mark_legacy_committed(saw_legacy);
            Ok(sequences)
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            context: &SagaContext,
            expected_last_seq: Option<u64>,
            events: Vec<ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, JournalError> {
            crate::context::validate_saga_context(context).map_err(storage)?;
            let expected = context_key(context);
            let ev_keys = validate_batch_events(context.saga_id, Some(&expected), &events)?;
            let encoded_run = run_key(&self.db.namespace, &expected).map_err(storage)?;
            let (staged, saw_legacy) = self
                .stage_events((expected, None), &events, &ev_keys)
                .map_err(storage)?;
            let result = self
                .db
                .with_write_txn(|txn| {
                    let actual_last_seq = self
                        .db
                        .rows
                        .rev_prefix_iter(txn, &encoded_run)
                        .map_err(LmdbTxError::Heed)?
                        .next()
                        .transpose()
                        .map_err(LmdbTxError::Heed)?
                        .map(|(key, _)| {
                            parse_row_key(key)
                                .map(|(_, seq)| seq)
                                .map_err(LmdbTxError::Other)
                        })
                        .transpose()?;
                    if actual_last_seq != expected_last_seq {
                        return Ok(None);
                    }
                    if staged.is_empty() {
                        return Ok(Some(Vec::new()));
                    }
                    self.batch_tx(txn, &staged, saw_legacy).map(Some)
                })
                .map_err(storage)?;
            if result.is_some() {
                self.mark_legacy_committed(saw_legacy);
            }
            Ok(result)
        }
        fn admit_and_record_intent(
            &self,
            c: &SagaContext,
            marker_key: &str,
            triggering_event: &str,
        ) -> Result<StoreAdmission, JournalError> {
            crate::context::validate_saga_context(c).map_err(storage)?;
            let run_id = context_key(c);
            let key = run_key(&self.db.namespace, &run_id).map_err(storage)?;
            let marker = dedupe_key(&key, marker_key).map_err(storage)?;
            let legacy_prefix = self.db.saga_type_prefix("", c.saga_id.get());
            let type_prefix = self.db.saga_type_prefix(&c.saga_type, c.saga_id.get());
            let (outcome, saw_legacy) = self
                .db
                .with_write_txn(|txn| {
                    if self
                        .db
                        .runs
                        .prefix_iter(txn, &legacy_prefix)
                        .map_err(LmdbTxError::Heed)?
                        .next()
                        .is_some()
                    {
                        return Ok((
                            StoreAdmission::Rejected(ParticipantAdmission::LegacyHistory),
                            false,
                        ));
                    }
                    // Indexed per-(saga_id, saga_type) summaries only, never history scans.
                    let mut summaries = Vec::new();
                    for row in self
                        .db
                        .runs
                        .prefix_iter(txn, &type_prefix)
                        .map_err(LmdbTxError::Heed)?
                    {
                        let (k, bytes) = row.map_err(LmdbTxError::Heed)?;
                        summaries.push((
                            parse_run(&self.db.namespace, k).map_err(LmdbTxError::Other)?,
                            decode_summary(bytes).map_err(LmdbTxError::Other)?,
                        ));
                    }
                    if let Some(reason) = admission(c, summaries.iter().map(|(k, s)| (k, s))) {
                        return Ok((StoreAdmission::Rejected(reason), false));
                    }
                    if self
                        .dedupe
                        .get(txn, &marker)
                        .map_err(LmdbTxError::Heed)?
                        .is_some()
                    {
                        return Ok((StoreAdmission::Duplicate, false));
                    }
                    let existing_summary = summaries
                        .into_iter()
                        .find(|(k, _)| k == &run_id)
                        .map(|(_, s)| s);
                    let needs_run_header = match existing_summary {
                        None => true,
                        Some(_) => {
                            let mut found_header = false;
                            let mut scratch = rkyv::util::AlignedVec::<16>::new();
                            for row in self
                                .db
                                .rows
                                .prefix_iter(txn, &key)
                                .map_err(LmdbTxError::Heed)?
                            {
                                let (_, bytes) = row.map_err(LmdbTxError::Heed)?;
                                let is_header = with_archived_rkyv::<JournalEntry, _>(
                                    bytes,
                                    Some(&mut scratch),
                                    |archived| {
                                        Ok(matches!(
                                            archived.event,
                                            crate::events::ArchivedParticipantEvent::ParticipantRunRecorded { .. }
                                        ))
                                    },
                                )
                                .map_err(LmdbTxError::Other)?;
                                if is_header {
                                    found_header = true;
                                    break;
                                }
                            }
                            !found_header
                        }
                    };
                    // Stage marker first: any later serialization/map-full/sequence error
                    // aborts it along with rows, summaries, indexes and the sequence.
                    self.dedupe
                        .put(txn, &marker, &[])
                        .map_err(LmdbTxError::Heed)?;
                    let intent_events = intent(c, triggering_event, needs_run_header);
                    let ev_keys = validate_batch_events(c.saga_id, Some(&run_id), &intent_events)
                        .map_err(|e| LmdbTxError::Other(e.to_string()))?;
                    let (staged, saw_legacy) = self
                        .stage_events((run_id.clone(), existing_summary), &intent_events, &ev_keys)
                        .map_err(LmdbTxError::Other)?;
                    self.batch_tx(txn, &staged, saw_legacy)?;
                    Ok((StoreAdmission::Admitted, saw_legacy))
                })
                .map_err(storage)?;
            self.mark_legacy_committed(saw_legacy);
            Ok(outcome)
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
            self.db
                .with_read_txn(|txn| {
                    let mut ids = Vec::new();
                    for row in self
                        .db
                        .unresolved
                        .prefix_iter(txn, &self.db.namespace)
                        .map_err(LmdbTxError::Heed)?
                    {
                        let (key, _) = row.map_err(LmdbTxError::Heed)?;
                        let id = SagaId::new(
                            parse_saga_id(&self.db.namespace, key).map_err(LmdbTxError::Other)?,
                        );
                        if ids.last() != Some(&id) {
                            ids.push(id);
                        }
                    }
                    Ok(ids)
                })
                .map_err(storage)
        }
        fn compact_terminal_detail(&self, batch_limit: usize) -> Result<usize, JournalError> {
            self.db
                .maintain(
                    None,
                    batch_limit,
                    |key, bytes, summary, scratch| {
                        decide_participant_compaction_row(
                            &self.db.namespace,
                            key,
                            bytes,
                            summary,
                            scratch,
                        )
                    },
                    Some(self.dedupe),
                )
                .map_err(storage)
        }
        fn prune_resolved_before(
            &self,
            cutoff_millis: u64,
            batch_limit: usize,
        ) -> Result<usize, JournalError> {
            self.db
                .maintain(
                    Some(cutoff_millis),
                    batch_limit,
                    |key, bytes, summary, scratch| {
                        decide_participant_compaction_row(
                            &self.db.namespace,
                            key,
                            bytes,
                            summary,
                            scratch,
                        )
                    },
                    Some(self.dedupe),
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
    fn decode_indexed_entry_inner(
        namespace: &str,
        expected_saga_id: Option<SagaId>,
        key: &str,
        bytes: &[u8],
        scratch: Option<&mut rkyv::util::AlignedVec<16>>,
    ) -> Result<(RunKey, JournalEntry), String> {
        let entry: JournalEntry = decode_rkyv_with_scratch(bytes, scratch)?;
        let (run_prefix, seq) = parse_row_key(key)?;
        if seq != entry.sequence {
            return Err("participant index row sequence mismatch".into());
        }
        let parsed_run = parse_run(namespace, run_prefix)?;
        if let Some(expected) = expected_saga_id
            && parsed_run.0 != expected.get()
        {
            return Err("participant index row saga_id mismatch".into());
        }
        let target_saga_id = expected_saga_id.unwrap_or_else(|| SagaId::new(parsed_run.0));
        if let crate::events::EventRunScope::Explicit { context } = entry.event.run_scope() {
            validate_saga_context(context)?;
        }
        if let Some(ev_key) = event_key(target_saga_id, &entry.event)
            && ev_key != parsed_run
        {
            return Err("participant index row identity mismatch".into());
        }
        Ok((parsed_run, entry))
    }
    fn decide_participant_compaction_row(
        namespace: &str,
        key: &str,
        bytes: &[u8],
        summary: &RunSummary,
        scratch: &mut rkyv::util::AlignedVec<16>,
    ) -> Result<RowDisposition, String> {
        use crate::events::ArchivedParticipantEvent as E;
        let (run_prefix, seq) = parse_row_key(key)?;
        let parsed_run = parse_run(namespace, run_prefix)?;
        with_archived_rkyv::<JournalEntry, _>(bytes, Some(scratch), |archived| {
            if archived.sequence.to_native() != seq {
                return Err("participant index row sequence mismatch".into());
            }
            let explicit_identity: Option<(u64, &str, u64)> = match &archived.event {
                E::ParticipantRunRecorded {
                    saga_type,
                    saga_started_at_millis,
                    ..
                }
                | E::ParticipantTerminalRecorded {
                    saga_type,
                    saga_started_at_millis,
                    ..
                } => Some((parsed_run.0, saga_type, saga_started_at_millis.to_native())),
                E::AcceptedDeadlineRenewed { context, .. }
                | E::CompensationRequestRecorded { context, .. }
                | E::AcceptedStepRecorded { context, .. }
                | E::AcceptedCompensationRecorded { context, .. }
                | E::ParticipantReconciliationEvidence { context, .. }
                | E::ParticipantDependencyCompletedRecorded { context, .. }
                | E::ParticipantEffectReconciliationEvidence { context, .. } => {
                    validate_archived_saga_context(context)?;
                    Some((
                        context.saga_id.0.to_native(),
                        &context.saga_type,
                        context.saga_started_at_millis.to_native(),
                    ))
                }
                E::ParticipantForwardOutcomeRecorded { outcome } => {
                    validate_archived_saga_context(&outcome.context)?;
                    Some((
                        outcome.context.saga_id.0.to_native(),
                        &outcome.context.saga_type,
                        outcome.context.saga_started_at_millis.to_native(),
                    ))
                }
                E::StepTriggered { .. }
                | E::StepExecutionStarted { .. }
                | E::StepExecutionCompleted { .. }
                | E::StepExecutionFailed { .. }
                | E::CompensationStarted { .. }
                | E::CompensationCompleted { .. }
                | E::CompensationFailed { .. }
                | E::Quarantined { .. } => None,
            };
            if let Some((ev_saga_id, ev_saga_type, ev_started_at)) = explicit_identity
                && (ev_saga_id != parsed_run.0
                    || ev_saga_type != parsed_run.1.as_ref()
                    || ev_started_at != parsed_run.2)
            {
                return Err("participant index row identity mismatch".into());
            }
            let disposition = if matches!(archived.event, E::ParticipantRunRecorded { .. }) {
                RowDisposition::HoldUntilFinal
            } else if summary.phase == 2
                && matches!(archived.event, E::CompensationCompleted { .. })
            {
                RowDisposition::Keep
            } else {
                RowDisposition::Delete
            };
            Ok(disposition)
        })
    }
}
