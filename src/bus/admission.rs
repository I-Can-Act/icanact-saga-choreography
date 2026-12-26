use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};

use icanact_core::local_sync;

use super::WatchdogControl;
use super::ingress::{IngressOrder, ResolverIngress};
use super::resolver_actor::{TerminalResolverActor, TerminalResolverTell};
use super::{
    DURABLE_RESOLVER_START_BACKLOG_LIMIT, RESOLVER_START_BACKLOG_LIMIT, ReleaseGuard,
    wake_watchdog_control,
};
use crate::{
    ParticipantTerminalKind, SagaChoreographyEvent, SagaContext, SagaId, TERMINAL_RESOLVER_STEP,
    TerminalResolverJournal,
};

type QuarantineMirror = Arc<Mutex<HashMap<SagaId, BTreeMap<u64, bool>>>>;

/// Admission state shared between a resolver runtime and the bus.
///
/// A durable resolver is `activated == false` from attachment until the
/// application explicitly activates recovery after binding participants.
pub(super) struct ResolverGate {
    pub(super) saga_type: Box<str>,
    pub(super) journal: Option<Arc<dyn TerminalResolverJournal>>,
    pub(super) mailbox_capacity: usize,
    pub(super) limits: AdmissionLimits,
    pub(super) activated: AtomicBool,
    pub(super) recovery_finished: AtomicBool,
    pub(super) detached: AtomicBool,
    pub(super) alive: AtomicBool,
    pub(super) backlog: AtomicUsize,
    pub(super) has_watchdog_work: AtomicBool,
    pub(super) poll_pending: AtomicBool,
    pub(super) watchdog: Arc<(Mutex<WatchdogControl>, Condvar)>,
    /// Non-I/O leaf mirror of quarantined `(saga_id, started_at_millis)` entries
    /// (both resident `RunPhase::Quarantined` and `pending_fence_keys`). Allows
    /// `BusState.write()` to check `is_quarantined` without blocking behind
    /// journal I/O held under `admission`.
    pub(super) quarantine_mirror: QuarantineMirror,
    /// Bounded run index that serializes start admission. With a journal it is
    /// only a cache: misses reload and ordinarily resolved ids are evictable.
    pub(super) admission: Mutex<AdmissionIndex>,
    /// Orders resolver ingress by publication within each run.
    pub(super) ingress: IngressOrder,
    // Last: journal and all other gate-owned fields are released first.
    pub(super) _release: ReleaseGuard,
}

/// Bounds of the in-memory admission index.
#[derive(Clone, Copy, Debug)]
pub(super) struct AdmissionLimits {
    /// Saga ids and full-run fences resident at once (each bounded by this value).
    pub(super) max_ids: usize,
    /// Effect fingerprints of unresolved or failed runs resident at once.
    pub(super) max_fingerprints: usize,
}

pub(super) const DEFAULT_ADMISSION_CAPACITY: usize = 1 << 18;
const DEFAULT_SAGA_LOOKUP_ROW_LIMIT: usize = 1 << 16;

impl Default for AdmissionLimits {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_ADMISSION_CAPACITY)
    }
}

impl AdmissionLimits {
    pub(super) fn with_capacity(max_ids: usize) -> Self {
        Self {
            max_ids,
            max_fingerprints: max_ids.saturating_mul(4),
        }
    }

    /// Raw journal rows include repeated heartbeats that add no fingerprints.
    pub(super) fn max_saga_lookup_rows(&self) -> usize {
        DEFAULT_SAGA_LOOKUP_ROW_LIMIT.max(self.max_ids.saturating_add(self.max_fingerprints))
    }

    /// Fingerprint room kept free when admitting a run, so a healthy run can
    /// record its first effects without immediately hitting the hard budget.
    /// Bounded and small: it is practical slack, not a future-run reservation.
    fn fingerprint_headroom(&self) -> usize {
        (self.max_fingerprints / 4).min(64)
    }
}

/// Lifecycle phase of one run as known from retained durable history.
///
/// A successful and a failed terminal are different: a successful run keeps
/// its business effects, so later sibling or trailing work is healthy, while
/// new uncertainty after a failure needs reconciliation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RunPhase {
    Active,
    Completed,
    Failed,
    Quarantined,
}

impl RunPhase {
    /// Quarantine dominates; the first ordinary terminal is never replaced.
    pub(super) fn merge(self, new: Self) -> Self {
        match (self, new) {
            (Self::Quarantined, _) | (_, Self::Quarantined) => Self::Quarantined,
            (Self::Active, new) => new,
            (current, _) => current,
        }
    }

    fn is_ordinary_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed)
    }
}

/// What the resolver does with a non-start event, given durable history.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Fence {
    /// Unknown or active run: the resolver handles it normally.
    Pass,
    /// Ordinarily resolved run: stale replay or healthy trailing work after
    /// success; no journal, no output.
    Drop,
    /// Quarantined run (or a quarantine of a resolved run): keep the evidence
    /// but never feed a resolver whose cache may have been evicted.
    RetainOnly,
    /// New compensable effect after a *failed* terminal, or an active/unknown
    /// run behind a quarantined older run: retain it and escalate.
    Escalate,
}

/// Result of checking whether a run is known to this resolver's authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum KnownRun {
    Known,
    Unknown,
    LookupFailed,
}

/// Whether `AdmissionIndex` can represent an incoming event before mutating
/// resolver state or committing to the durable journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ObserveCapacity {
    Fits,
    FingerprintFull,
    CannotRepresent,
}

/// Why a start was refused, and whether the refusal may fail its run waiter.
pub(super) struct Refusal {
    pub(super) reason: Box<str>,
    /// The refused run is not an already-admitted run, so its waiter may fail.
    pub(super) reject_run_waiter: bool,
}

/// Pending unpersisted quarantine keys indexed by `SagaId` for `O(1)` ID checks
/// and `O(log k)` older-run quarantine lookups.
#[derive(Default)]
pub(super) struct PendingFenceKeys {
    by_id: HashMap<SagaId, BTreeSet<u64>>,
    len: usize,
}

impl PendingFenceKeys {
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.len
    }

    pub(super) fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub(super) fn contains(&self, key: &(SagaId, u64)) -> bool {
        self.by_id
            .get(&key.0)
            .is_some_and(|starts| starts.contains(&key.1))
    }

    pub(super) fn contains_id(&self, saga_id: SagaId) -> bool {
        self.by_id.contains_key(&saga_id)
    }

    pub(super) fn has_older_than(&self, saga_id: SagaId, started_at_millis: u64) -> bool {
        self.by_id
            .get(&saga_id)
            .is_some_and(|starts| starts.range(..started_at_millis).next().is_some())
    }

    pub(super) fn has_newer_than(&self, saga_id: SagaId, started_at_millis: u64) -> bool {
        self.by_id.get(&saga_id).is_some_and(|starts| {
            starts
                .range((
                    std::ops::Bound::Excluded(started_at_millis),
                    std::ops::Bound::Unbounded,
                ))
                .next()
                .is_some()
        })
    }

    pub(super) fn insert(&mut self, key: (SagaId, u64)) -> bool {
        let inserted = self.by_id.entry(key.0).or_default().insert(key.1);
        if inserted {
            self.len += 1;
        }
        inserted
    }

    pub(super) fn remove(&mut self, key: &(SagaId, u64)) -> bool {
        let Some(starts) = self.by_id.get_mut(&key.0) else {
            return false;
        };
        let removed = starts.remove(&key.1);
        if removed {
            self.len -= 1;
            if starts.is_empty() {
                self.by_id.remove(&key.0);
            }
        }
        removed
    }
}

#[derive(Clone)]
pub(super) struct RunEntry {
    started_at_millis: u64,
    phase: RunPhase,
    /// The start's admission intent is already journaled; the resolver must not
    /// append it a second time when the fanned-out event reaches it.
    prejournaled: bool,
    /// A `SagaQuarantined` row of this exact run is known to be in the journal
    /// (read back from it, or appended successfully). A quarantined run without
    /// it is only a live fence whose durable copy is still pending.
    quarantine_durable: bool,
    /// True once any rollback/compensation event has been observed for this run.
    had_rollback: bool,
    /// Compensable steps completed while the run was open (keyed by step name).
    completed_compensable: HashSet<Box<str>>,
    /// Irreversible declared-effect steps completed while the run was open.
    completed_irreversible: HashSet<Box<str>>,
    /// Steps whose compensation obligation is settled (`CompensationCompleted`).
    compensated_steps: HashSet<Box<str>>,
    /// Steps `TerminalResolver` can own in `RollbackPlan` while the run is active.
    rollback_owned_steps: HashSet<Box<str>>,
    /// Steps explicitly requested via `CompensationRequested` while the run is active.
    rollback_requested_steps: HashSet<Box<str>>,
    /// Steps with pre-failure `StepFailed { requires_compensation: true }`.
    pending_compensating_failures: HashSet<Box<str>>,
    /// Primary failure step whose `requires_compensation: true` was already
    /// recorded before `SagaFailed` (without setting `completed_compensable`).
    settled_primary_failure: Option<Box<str>>,
    accepted: HashMap<Box<str>, HashSet<crate::StepExecutionId>>,
    fingerprint_count: usize,
}

impl RunEntry {
    fn new(started_at_millis: u64) -> Self {
        Self {
            started_at_millis,
            phase: RunPhase::Active,
            prejournaled: false,
            quarantine_durable: false,
            had_rollback: false,
            completed_compensable: HashSet::new(),
            completed_irreversible: HashSet::new(),
            compensated_steps: HashSet::new(),
            rollback_owned_steps: HashSet::new(),
            rollback_requested_steps: HashSet::new(),
            pending_compensating_failures: HashSet::new(),
            settled_primary_failure: None,
            accepted: HashMap::new(),
            fingerprint_count: 0,
        }
    }

    fn has_accepted_fingerprint(&self, step: &str, execution_id: &crate::StepExecutionId) -> bool {
        self.accepted
            .get(step)
            .is_some_and(|ids| ids.contains(execution_id))
    }

    fn insert_completed_compensable(&mut self, step: &str) -> bool {
        let inserted = if self.completed_compensable.contains(step) {
            false
        } else {
            self.completed_compensable.insert(Box::from(step))
        };
        if inserted {
            self.fingerprint_count += 1;
        }
        inserted
    }

    fn insert_completed_irreversible(&mut self, step: &str) -> bool {
        let inserted = if self.completed_irreversible.contains(step) {
            false
        } else {
            self.completed_irreversible.insert(Box::from(step))
        };
        if inserted {
            self.fingerprint_count += 1;
        }
        inserted
    }

    fn insert_accepted_fingerprint(
        &mut self,
        step: &str,
        execution_id: &crate::StepExecutionId,
    ) -> bool {
        let inserted = if let Some(ids) = self.accepted.get_mut(step) {
            if ids.contains(execution_id) {
                false
            } else {
                ids.insert(execution_id.clone())
            }
        } else {
            let mut ids = HashSet::new();
            ids.insert(execution_id.clone());
            self.accepted.insert(Box::from(step), ids);
            true
        };
        if inserted {
            self.fingerprint_count += 1;
        }
        inserted
    }

    fn clear_fingerprints(&mut self) -> usize {
        let cleared = self.fingerprint_count;
        if cleared > 0 {
            self.completed_compensable.clear();
            self.completed_irreversible.clear();
            self.accepted.clear();
            self.fingerprint_count = 0;
        }
        cleared
    }

    fn clear_quarantine_tracking(&mut self) -> usize {
        self.rollback_owned_steps.clear();
        self.rollback_requested_steps.clear();
        let cleared = self.clear_fingerprints();
        self.compensated_steps.clear();
        self.pending_compensating_failures.clear();
        self.settled_primary_failure = None;
        cleared
    }
}

#[derive(Default)]
pub(super) struct IdEntry {
    runs: Vec<RunEntry>,
    queued_for_eviction: bool,
    /// A durable run of this id could not be made resident for lack of room.
    /// The journal holds it; it is merged back in place once room returns.
    pub(super) incomplete: bool,
}

impl IdEntry {
    fn fingerprints(&self) -> usize {
        self.runs.iter().map(|run| run.fingerprint_count).sum()
    }

    fn active_count(&self) -> usize {
        self.runs
            .iter()
            .filter(|run| run.phase == RunPhase::Active)
            .count()
    }

    fn evictable(&self) -> bool {
        self.runs.iter().all(|run| run.phase.is_ordinary_terminal())
    }
}

#[derive(Default)]
pub(super) struct AdmissionIndex {
    pub(super) ids: HashMap<SagaId, IdEntry>,
    evictable: VecDeque<SagaId>,
    pub(super) runs: usize,
    active_runs: usize,
    pub(super) fingerprints: usize,
    /// Unidentified excess evidence cannot be forgotten in an ephemeral index.
    /// Refuse new ownership thereafter rather than manufacture missing fences.
    overflowed: bool,
    /// At least one resident `Quarantined && !quarantine_durable` run could not
    /// fit into `pending_durable_quarantine` and must be refilled once slots free.
    has_unqueued_pending_fence: bool,
    /// Resident unpersisted quarantine keys awaiting a slot in `pending_durable_quarantine`.
    pub(super) unqueued_pending_fences: VecDeque<(SagaId, u64)>,
    pub(super) unqueued_pending_fence_set: HashSet<(SagaId, u64)>,
    /// True when keys were removed from `pending_fence_keys` and stale queue
    /// entries may need lazy compaction before checking full capacity.
    pending_queue_dirty: bool,
    limits: AdmissionLimits,
    /// Rebuilding from history must be complete, so limits are not enforced.
    loading: bool,
    /// No journal backs this index, so evicted or lost runs cannot be reloaded.
    ephemeral: bool,
    pub(super) ordinary_runs: VecDeque<(SagaId, u64)>,
    pub(super) pending_durable_quarantine: VecDeque<SagaContext>,
    pub(super) pending_fence_keys: PendingFenceKeys,
    pub(super) quarantine_mirror: QuarantineMirror,
}

impl AdmissionIndex {
    pub(super) fn durable(limits: AdmissionLimits) -> Self {
        Self {
            limits,
            ..Self::default()
        }
    }

    pub(super) fn ephemeral(limits: AdmissionLimits) -> Self {
        Self {
            limits,
            ephemeral: true,
            ..Self::default()
        }
    }

    pub(super) fn from_events<'a>(
        limits: AdmissionLimits,
        events: impl Iterator<Item = &'a SagaChoreographyEvent>,
    ) -> Self {
        let mut index = Self::durable(limits);
        index.loading = true;
        for event in events {
            let _ = index.observe_row(event);
        }
        index.loading = false;
        index.make_room();
        index.sync_quarantine_mirror_all();
        index
    }

    fn is_mirrored_exact(&self, saga_id: SagaId, started_at_millis: u64) -> bool {
        self.quarantine_mirror
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&saga_id)
            .is_some_and(|starts| starts.contains_key(&started_at_millis))
    }

    fn is_mirrored_durable(&self, saga_id: SagaId, started_at_millis: u64) -> bool {
        self.quarantine_mirror
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&saga_id)
            .and_then(|starts| starts.get(&started_at_millis).copied())
            .unwrap_or(false)
    }

    fn has_mirrored_quarantine_for_id(&self, saga_id: SagaId) -> bool {
        self.quarantine_mirror
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&saga_id)
            .is_some_and(|starts| !starts.is_empty())
    }

    fn has_unresident_mirrored_quarantine(&self, saga_id: SagaId, runs: &[RunEntry]) -> bool {
        self.quarantine_mirror
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&saga_id)
            .is_some_and(|starts| {
                starts.keys().any(|&started| {
                    !runs.iter().any(|run| {
                        run.started_at_millis == started && run.phase == RunPhase::Quarantined
                    })
                })
            })
    }

    fn has_unresident_pending_fence(&self, saga_id: SagaId, runs: &[RunEntry]) -> bool {
        self.pending_fence_keys
            .by_id
            .get(&saga_id)
            .is_some_and(|starts| {
                starts.iter().any(|&started| {
                    !runs.iter().any(|run| {
                        run.started_at_millis == started && run.phase == RunPhase::Quarantined
                    })
                })
            })
    }

    fn mirror_quarantine(&self, saga_id: SagaId, started_at_millis: u64) {
        self.quarantine_mirror
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(saga_id)
            .or_default()
            .entry(started_at_millis)
            .or_insert(false);
    }

    fn mirror_quarantine_durable(&self, saga_id: SagaId, started_at_millis: u64) {
        self.quarantine_mirror
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(saga_id)
            .or_default()
            .insert(started_at_millis, true);
    }

    fn mirror_quarantines_for_entry(&self, saga_id: SagaId, entry: &IdEntry) {
        let mut mirror = None;
        for run in &entry.runs {
            if run.phase == RunPhase::Quarantined {
                mirror
                    .get_or_insert_with(|| {
                        self.quarantine_mirror
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                    })
                    .entry(saga_id)
                    .or_default()
                    .entry(run.started_at_millis)
                    .and_modify(|durable| *durable |= run.quarantine_durable)
                    .or_insert(run.quarantine_durable);
            }
        }
    }

    fn sync_quarantine_mirror_all(&self) {
        let mut mirror = self
            .quarantine_mirror
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (&saga_id, entry) in &self.ids {
            for run in &entry.runs {
                if run.phase == RunPhase::Quarantined {
                    mirror
                        .entry(saga_id)
                        .or_default()
                        .entry(run.started_at_millis)
                        .and_modify(|durable| *durable |= run.quarantine_durable)
                        .or_insert(run.quarantine_durable);
                }
            }
        }
        for (&saga_id, starts) in &self.pending_fence_keys.by_id {
            let mirrored = mirror.entry(saga_id).or_default();
            for &started in starts {
                mirrored.entry(started).or_insert(false);
            }
        }
    }

    pub(super) fn resident_ids(&self) -> usize {
        self.ids.len()
    }

    pub(super) fn fingerprint_count(&self) -> usize {
        self.fingerprints
    }

    pub(super) fn contains(&self, saga_id: SagaId) -> bool {
        self.ids.contains_key(&saga_id)
    }

    fn unmirror_quarantine(&self, saga_id: SagaId, started_at_millis: u64) -> bool {
        let mut mirror = self
            .quarantine_mirror
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(starts) = mirror.get_mut(&saga_id) else {
            return false;
        };
        let removed = starts.remove(&started_at_millis).is_some();
        if starts.is_empty() {
            mirror.remove(&saga_id);
        }
        removed
    }

    pub(super) fn sync_has_unqueued_pending_fence(&mut self) {
        if self.unqueued_pending_fence_set.is_empty() {
            self.unqueued_pending_fences.clear();
            self.has_unqueued_pending_fence = false;
        } else {
            if self.unqueued_pending_fences.len()
                > self
                    .unqueued_pending_fence_set
                    .len()
                    .saturating_mul(4)
                    .saturating_add(self.limits.max_ids)
            {
                let live = &self.unqueued_pending_fence_set;
                self.unqueued_pending_fences
                    .retain(|key| live.contains(key));
            }
            self.has_unqueued_pending_fence = true;
        }
    }

    /// Removes a reconciled quarantine for `(saga_id, started_at_millis)` from
    /// the index, pending retry queues, and quarantine mirror.
    pub(super) fn evict_reconciled_quarantine(
        &mut self,
        saga_id: SagaId,
        started_at_millis: u64,
    ) -> bool {
        let key = (saga_id, started_at_millis);
        let mut removed = false;
        if let Some(entry) = self.ids.get_mut(&saga_id)
            && let Some(pos) = entry.runs.iter().position(|r| {
                r.started_at_millis == started_at_millis && r.phase == RunPhase::Quarantined
            })
        {
            let run = entry.runs.remove(pos);
            self.runs = self.runs.saturating_sub(1);
            self.fingerprints = self.fingerprints.saturating_sub(run.fingerprint_count);
            if entry.runs.is_empty() {
                self.ids.remove(&saga_id);
            } else if !self.ephemeral && !entry.queued_for_eviction && entry.evictable() {
                entry.queued_for_eviction = true;
                self.evictable.push_back(saga_id);
            }
            removed = true;
        }
        if self.pending_fence_keys.remove(&key) {
            self.pending_queue_dirty = true;
            removed = true;
        }
        if self.unqueued_pending_fence_set.remove(&key) {
            self.unqueued_pending_fences.retain(|k| k != &key);
            self.sync_has_unqueued_pending_fence();
            removed = true;
        }
        removed |= self.unmirror_quarantine(saga_id, started_at_millis);
        removed
    }

    #[cfg(test)]
    pub(super) fn limits(&self) -> AdmissionLimits {
        self.limits
    }

    pub(super) fn has_unqueued_pending_fence(&self) -> bool {
        self.has_unqueued_pending_fence
    }

    fn is_incomplete(&self, saga_id: SagaId) -> bool {
        self.ids.get(&saga_id).is_some_and(|entry| entry.incomplete)
    }

    fn clear_incomplete(&mut self, saga_id: SagaId) {
        if let Some(entry) = self.ids.get_mut(&saga_id) {
            entry.incomplete = false;
        }
    }

    /// Evidence that is neither resident nor persisted can never be recovered:
    /// refuse new ownership permanently rather than forget it.
    fn mark_unpersisted(&mut self, context: &SagaContext) {
        if self.run(context).is_none() {
            self.overflowed = true;
        }
    }

    #[cfg(test)]
    pub(super) fn is_overflowed(&self) -> bool {
        self.overflowed
    }

    pub(super) fn active_runs(&self) -> usize {
        self.active_runs
    }

    fn run_by_key(&self, saga_id: SagaId, started_at_millis: u64) -> Option<&RunEntry> {
        self.ids
            .get(&saga_id)?
            .runs
            .iter()
            .find(|run| run.started_at_millis == started_at_millis)
    }

    fn run_mut_by_key(&mut self, saga_id: SagaId, started_at_millis: u64) -> Option<&mut RunEntry> {
        self.ids
            .get_mut(&saga_id)?
            .runs
            .iter_mut()
            .find(|run| run.started_at_millis == started_at_millis)
    }

    pub(super) fn run(&self, context: &SagaContext) -> Option<&RunEntry> {
        self.run_by_key(context.saga_id, context.saga_started_at_millis)
    }

    pub(super) fn phase(&self, context: &SagaContext) -> Option<RunPhase> {
        self.run(context).map(|run| run.phase)
    }

    fn run_mut(&mut self, context: &SagaContext) -> Option<&mut RunEntry> {
        self.run_mut_by_key(context.saga_id, context.saga_started_at_millis)
    }

    pub(super) fn is_run_known(&self, context: &SagaContext) -> bool {
        let key = (context.saga_id, context.saga_started_at_millis);
        self.phase(context).is_some()
            || self.pending_fence_keys.contains(&key)
            || self.is_mirrored_exact(key.0, key.1)
    }

    /// Only a validated journal row or a successful append counts as durable.
    fn mark_quarantine_durable(&mut self, context: &SagaContext) {
        if self
            .run(context)
            .is_some_and(|run| run.phase != RunPhase::Quarantined)
        {
            let _ = self.raise(
                context.saga_id,
                context.saga_started_at_millis,
                RunPhase::Quarantined,
            );
        }
        if let Some(run) = self.run_mut(context) {
            run.quarantine_durable = true;
        }
        self.mirror_quarantine_durable(context.saga_id, context.saga_started_at_millis);
    }

    pub(super) fn quarantine_durable(&self, context: &SagaContext) -> bool {
        self.run(context).is_some_and(|run| run.quarantine_durable)
            || self.is_mirrored_durable(context.saga_id, context.saga_started_at_millis)
    }

    pub(super) fn exceeds_capacity(&self) -> bool {
        self.ids.len() > self.limits.max_ids
            || self.runs > self.limits.max_ids
            || self.fingerprints > self.limits.max_fingerprints
    }

    pub(super) fn has_watchdog_work(&self) -> bool {
        self.active_runs > 0
            || !self.pending_fence_keys.is_empty()
            || self.has_unqueued_pending_fence
    }

    fn make_room(&mut self) {
        self.make_room_for(None);
    }

    /// Evict only reloadable ordinary ids, never the complete id currently used
    /// by an admission/fence decision. Evicting that id and then reserving only
    /// its new run would silently turn a complete resident history into a partial one.
    pub(super) fn make_room_for(&mut self, protected: Option<SagaId>) {
        let needed_ids = usize::from(protected.is_none_or(|id| !self.ids.contains_key(&id)));
        self.make_room_for_needed(
            protected,
            needed_ids,
            1,
            self.limits.fingerprint_headroom().saturating_add(1),
        );
    }

    #[cfg(test)]
    pub(super) fn make_room_for_needed_for_test(
        &mut self,
        protected: Option<SagaId>,
        needed_ids: usize,
        needed_runs: usize,
        needed_fps: usize,
    ) {
        self.make_room_for_needed(protected, needed_ids, needed_runs, needed_fps);
    }

    fn make_room_for_needed(
        &mut self,
        protected: Option<SagaId>,
        needed_ids: usize,
        needed_runs: usize,
        needed_fps: usize,
    ) {
        let has_room = |index: &Self| {
            index.ids.len().saturating_add(needed_ids) <= index.limits.max_ids
                && index.runs.saturating_add(needed_runs) <= index.limits.max_ids
                && index.fingerprints.saturating_add(needed_fps) <= index.limits.max_fingerprints
        };
        let only_needs_fps = needed_ids == 0 && needed_runs == 0 && needed_fps > 0;
        if self.ephemeral {
            let candidates = self.ordinary_runs.len();
            for _ in 0..candidates {
                if has_room(self) {
                    break;
                }
                let Some((id, started)) = self.ordinary_runs.pop_front() else {
                    break;
                };
                if let Some(entry) = self.ids.get_mut(&id)
                    && let Some(position) = entry.runs.iter().position(|r| {
                        r.started_at_millis == started && r.phase.is_ordinary_terminal()
                    })
                {
                    if only_needs_fps && entry.runs[position].fingerprint_count == 0 {
                        self.ordinary_runs.push_back((id, started));
                        continue;
                    }
                    if protected == Some(id) {
                        // Never evict older failed runs/fingerprints or the sole
                        // replay-fencing completed run of the protected id.
                        let subsumed_completed = entry.runs[position].phase == RunPhase::Completed
                            && entry.runs.iter().any(|other| {
                                other.phase == RunPhase::Completed
                                    && other.started_at_millis > started
                            });
                        if !subsumed_completed {
                            self.ordinary_runs.push_back((id, started));
                            continue;
                        }
                    }
                    let run = entry.runs.remove(position);
                    self.runs -= 1;
                    self.fingerprints = self.fingerprints.saturating_sub(run.fingerprint_count);
                    if entry.runs.is_empty() {
                        self.ids.remove(&id);
                    }
                }
            }
            return;
        }
        let candidates = self.evictable.len();
        for _ in 0..candidates {
            if has_room(self) {
                break;
            }
            let Some(candidate) = self.evictable.pop_front() else {
                break;
            };
            if protected == Some(candidate) {
                self.evictable.push_back(candidate);
                continue;
            }
            let Some(entry) = self.ids.get_mut(&candidate) else {
                continue;
            };
            if only_needs_fps && entry.fingerprints() == 0 {
                self.evictable.push_back(candidate);
                continue;
            }
            entry.queued_for_eviction = false;
            if entry.evictable()
                && let Some(removed) = self.ids.remove(&candidate)
            {
                self.runs = self.runs.saturating_sub(removed.runs.len());
                self.active_runs = self.active_runs.saturating_sub(removed.active_count());
                self.fingerprints = self.fingerprints.saturating_sub(removed.fingerprints());
            }
        }
    }

    /// Bound both ids and full-run fences. Reusing one id must not bypass the
    /// capacity of an ephemeral resolver by growing its run vector forever.
    pub(super) fn has_capacity_for(&mut self, context: &SagaContext) -> bool {
        self.make_room_for(Some(context.saga_id));
        if self.run(context).is_some() {
            return true;
        }
        !self.overflowed
            && (self.ids.contains_key(&context.saga_id) || self.ids.len() < self.limits.max_ids)
            && self.runs < self.limits.max_ids
            && self
                .fingerprints
                .saturating_add(self.limits.fingerprint_headroom())
                < self.limits.max_fingerprints
    }

    pub(super) fn raise(&mut self, saga_id: SagaId, started: u64, phase: RunPhase) -> bool {
        let known = self.run_by_key(saga_id, started).is_some();
        if !known && !self.loading {
            self.make_room_for(Some(saga_id));
            if self.runs >= self.limits.max_ids
                || (!self.ids.contains_key(&saga_id) && self.ids.len() >= self.limits.max_ids)
            {
                if self.ephemeral {
                    // Nothing can be reloaded: the lost run is permanent.
                    self.overflowed = true;
                } else if let Some(entry) = self.ids.get_mut(&saga_id) {
                    // The durable journal keeps the run; the resident id is just
                    // not complete until room returns. An absent id reloads whole.
                    entry.incomplete = true;
                }
                return false;
            }
        }
        let mut entered_quarantine = false;
        let entry = self.ids.entry(saga_id).or_default();
        let position = match entry
            .runs
            .iter()
            .position(|run| run.started_at_millis == started)
        {
            Some(position) => position,
            None => {
                self.runs += 1;
                self.active_runs += 1;
                entry.runs.push(RunEntry::new(started));
                entry.runs.len() - 1
            }
        };
        let run = &mut entry.runs[position];
        let was_active = run.phase == RunPhase::Active;
        let was_terminal = run.phase.is_ordinary_terminal();
        let was_quarantined = run.phase == RunPhase::Quarantined;
        run.phase = run.phase.merge(phase);
        if was_active && run.phase != RunPhase::Active {
            self.active_runs = self.active_runs.saturating_sub(1);
            run.rollback_owned_steps.clear();
            run.rollback_requested_steps.clear();
        }
        if !was_quarantined && run.phase == RunPhase::Quarantined {
            entered_quarantine = true;
        }
        if self.ephemeral && !was_terminal && run.phase.is_ordinary_terminal() {
            self.ordinary_runs.push_back((saga_id, started));
        }
        if run.phase == RunPhase::Quarantined {
            let cleared = run.clear_quarantine_tracking();
            self.fingerprints = self.fingerprints.saturating_sub(cleared);
        } else if run.phase == RunPhase::Completed && !run.had_rollback {
            let cleared = run.clear_fingerprints();
            self.fingerprints = self.fingerprints.saturating_sub(cleared);
            run.compensated_steps.clear();
        }
        if !self.ephemeral && !entry.queued_for_eviction && entry.evictable() {
            entry.queued_for_eviction = true;
            self.evictable.push_back(saga_id);
        }
        if entered_quarantine && !self.loading {
            self.mirror_quarantine(saga_id, started);
        }
        true
    }

    fn event_adds_fingerprint(run: &RunEntry, event: &SagaChoreographyEvent) -> bool {
        let context = event.context();
        match event {
            SagaChoreographyEvent::StepCompleted {
                compensation_available: true,
                ..
            } => !run
                .completed_compensable
                .contains(context.step_name.as_ref()),
            SagaChoreographyEvent::StepCompleted {
                compensation_available: false,
                has_declared_effect: true,
                ..
            } => !run
                .completed_irreversible
                .contains(context.step_name.as_ref()),
            SagaChoreographyEvent::StepAccepted { execution_id, .. } => {
                !run.has_accepted_fingerprint(context.step_name.as_ref(), execution_id)
            }
            _ => false,
        }
    }

    fn event_is_fingerprint_candidate(event: &SagaChoreographyEvent) -> bool {
        match event {
            SagaChoreographyEvent::StepCompleted {
                compensation_available,
                has_declared_effect,
                ..
            } => *compensation_available || *has_declared_effect,
            SagaChoreographyEvent::StepAccepted { .. } => true,
            _ => false,
        }
    }

    /// Non-mutating (aside from evicting reloadable cache entries) capacity
    /// check matching [`Self::observe`] so callers can fail closed before
    /// committing ordinary outputs to the journal.
    pub(super) fn can_observe_event(&mut self, event: &SagaChoreographyEvent) -> ObserveCapacity {
        let context = event.context();
        let phase = match event {
            SagaChoreographyEvent::SagaCompleted { .. } => RunPhase::Completed,
            SagaChoreographyEvent::SagaFailed { .. } => RunPhase::Failed,
            SagaChoreographyEvent::SagaQuarantined { .. } => RunPhase::Quarantined,
            _ => RunPhase::Active,
        };
        let Some(run) = self.run(context) else {
            if !self.loading {
                self.make_room_for(Some(context.saga_id));
                if self.runs >= self.limits.max_ids
                    || (!self.ids.contains_key(&context.saga_id)
                        && self.ids.len() >= self.limits.max_ids)
                {
                    return ObserveCapacity::CannotRepresent;
                }
            }
            if phase == RunPhase::Active
                && Self::event_is_fingerprint_candidate(event)
                && !self.loading
                && self.fingerprints >= self.limits.max_fingerprints
            {
                return ObserveCapacity::FingerprintFull;
            }
            return ObserveCapacity::Fits;
        };
        let merged = run.phase.merge(phase);
        if merged != RunPhase::Active {
            return ObserveCapacity::Fits;
        }
        let needs_fp = Self::event_adds_fingerprint(run, event);
        if needs_fp && !self.loading && self.fingerprints >= self.limits.max_fingerprints {
            self.make_room_for(Some(context.saga_id));
            if self.fingerprints >= self.limits.max_fingerprints {
                return ObserveCapacity::FingerprintFull;
            }
        }
        ObserveCapacity::Fits
    }

    /// False means excess evidence could not be represented safely; the caller
    /// must visibly quarantine, not publish an ordinary outcome or silently grow.
    pub(super) fn observe(&mut self, event: &SagaChoreographyEvent) -> bool {
        self.observe_with(event, false)
    }

    /// Observes a row that was read back from the journal: a quarantine row
    /// also proves that run's quarantine is durable.
    pub(super) fn observe_row(&mut self, event: &SagaChoreographyEvent) -> bool {
        self.observe_with(event, true)
    }

    fn observe_with(&mut self, event: &SagaChoreographyEvent, journal_row: bool) -> bool {
        let context = event.context();
        let phase = match event {
            SagaChoreographyEvent::SagaCompleted { .. } => RunPhase::Completed,
            SagaChoreographyEvent::SagaFailed { .. } => RunPhase::Failed,
            SagaChoreographyEvent::SagaQuarantined { .. } => RunPhase::Quarantined,
            _ => RunPhase::Active,
        };
        // Phase first: a run that is not (yet) known is created Active.
        if !self.raise(context.saga_id, context.saga_started_at_millis, phase) {
            return false;
        }
        if journal_row && phase == RunPhase::Quarantined {
            self.mark_quarantine_durable(context);
        }
        let Some(run) = self.run_mut(context) else {
            return false;
        };
        // Record rollback/compensation progress before terminal early return so
        // `had_rollback` and `compensated_steps` stay aligned with TerminalResolver.
        match event {
            SagaChoreographyEvent::StepCompleted {
                compensation_available: true,
                ..
            }
            | SagaChoreographyEvent::StepAccepted {
                compensation_available: true,
                ..
            } if run.phase == RunPhase::Active => {
                run.rollback_owned_steps.insert(context.step_name.clone());
            }
            SagaChoreographyEvent::StepCompleted {
                compensation_available: false,
                ..
            } if run.phase == RunPhase::Active
                && !run.had_rollback
                && !run
                    .completed_compensable
                    .contains(context.step_name.as_ref())
                && !run
                    .pending_compensating_failures
                    .contains(context.step_name.as_ref()) =>
            {
                run.rollback_owned_steps.remove(context.step_name.as_ref());
            }
            SagaChoreographyEvent::CompensationRequested {
                steps_to_compensate,
                ..
            } => {
                if run.phase == RunPhase::Active {
                    run.had_rollback = true;
                    for step in steps_to_compensate {
                        if !step.is_empty() && step.as_ref() != TERMINAL_RESOLVER_STEP {
                            run.rollback_owned_steps.insert(step.clone());
                            run.rollback_requested_steps.insert(step.clone());
                        }
                    }
                }
            }
            SagaChoreographyEvent::CompensationCompleted { context } => {
                if run.phase == RunPhase::Active
                    && run.had_rollback
                    && run
                        .rollback_owned_steps
                        .contains(context.step_name.as_ref())
                {
                    run.compensated_steps.insert(context.step_name.clone());
                }
            }
            SagaChoreographyEvent::StepFailed {
                context,
                requires_compensation: true,
                ..
            } if run.phase == RunPhase::Active => {
                run.rollback_owned_steps.insert(context.step_name.clone());
                run.pending_compensating_failures
                    .insert(context.step_name.clone());
            }
            SagaChoreographyEvent::StepFailed {
                context,
                requires_compensation: false,
                ..
            } if run.phase == RunPhase::Active
                && run.accepted.contains_key(context.step_name.as_ref())
                && !run
                    .rollback_requested_steps
                    .contains(context.step_name.as_ref())
                && !run
                    .completed_compensable
                    .contains(context.step_name.as_ref())
                && !run
                    .pending_compensating_failures
                    .contains(context.step_name.as_ref()) =>
            {
                run.rollback_owned_steps.remove(context.step_name.as_ref());
            }
            SagaChoreographyEvent::SagaFailed {
                failure: Some(failure),
                ..
            } if run.phase == RunPhase::Failed
                && run.settled_primary_failure.is_none()
                && run
                    .pending_compensating_failures
                    .contains(failure.step_name.as_ref()) =>
            {
                run.settled_primary_failure = Some(failure.step_name.clone());
                run.pending_compensating_failures.clear();
            }
            SagaChoreographyEvent::SagaFailed { .. }
            | SagaChoreographyEvent::SagaCompleted { .. } => {
                run.pending_compensating_failures.clear();
            }
            _ => {}
        }
        // Fingerprints matter only while the run can still fail: success never
        // escalates later siblings, and quarantine already dominates.
        if run.phase != RunPhase::Active {
            return true;
        }
        let new_fingerprint = Self::event_adds_fingerprint(run, event);
        if new_fingerprint && !self.loading && self.fingerprints >= self.limits.max_fingerprints {
            // Reloadable ordinary terminal ids are cache, not authority: reclaim
            // them (never this id) before declaring the evidence unrepresentable.
            self.make_room_for(Some(context.saga_id));
            if self.fingerprints >= self.limits.max_fingerprints {
                return false;
            }
        }
        let Some(run) = self.run_mut(context) else {
            return false;
        };
        let inserted = match event {
            SagaChoreographyEvent::StepCompleted {
                compensation_available: true,
                ..
            } => run.insert_completed_compensable(context.step_name.as_ref()),
            SagaChoreographyEvent::StepCompleted {
                compensation_available: false,
                has_declared_effect: true,
                ..
            } => run.insert_completed_irreversible(context.step_name.as_ref()),
            SagaChoreographyEvent::StepAccepted { execution_id, .. } => {
                run.insert_accepted_fingerprint(context.step_name.as_ref(), execution_id)
            }
            _ => false,
        };
        if inserted {
            self.fingerprints += 1;
        }
        true
    }

    pub(super) fn mark_prejournaled(&mut self, context: &SagaContext) {
        if let Some(run) = self.run_mut(context) {
            run.prejournaled = true;
        }
    }

    pub(super) fn take_prejournaled(&mut self, context: &SagaContext) -> bool {
        self.run_mut(context)
            .is_some_and(|run| std::mem::take(&mut run.prejournaled))
    }

    /// Queues an unpersisted quarantine fence for watchdog retry. If the
    /// bounded pending queue is full and the run is resident, sets
    /// `has_unqueued_pending_fence` so watchdog retries refill it once slots
    /// free; if the run is not resident, latches `overflowed = true`.
    pub(super) fn queue_pending_fence_or_overflow(&mut self, context: &SagaContext) {
        if self.quarantine_durable(context) {
            return;
        }
        let key = (context.saga_id, context.saga_started_at_millis);
        if self.pending_fence_keys.contains(&key) {
            return;
        }
        if self.pending_durable_quarantine.len() >= self.limits.max_ids && self.pending_queue_dirty
        {
            let keys = &self.pending_fence_keys;
            self.pending_durable_quarantine
                .retain(|c| keys.contains(&(c.saga_id, c.saga_started_at_millis)));
            self.pending_queue_dirty = false;
        }
        if self.pending_durable_quarantine.len() >= self.limits.max_ids {
            if self.run(context).is_some() {
                if self.unqueued_pending_fence_set.insert(key) {
                    self.unqueued_pending_fences.push_back(key);
                }
                self.has_unqueued_pending_fence = true;
            } else {
                self.overflowed = true;
            }
            self.mirror_quarantine(key.0, key.1);
            return;
        }
        self.pending_fence_keys.insert(key);
        self.pending_durable_quarantine.push_back(context.clone());
        self.mirror_quarantine(key.0, key.1);
    }

    /// Drains resident quarantined runs lacking durable proof from the bounded
    /// unqueued tracking queue to refill freed slots in
    /// `pending_durable_quarantine`, clearing `has_unqueued_pending_fence` once
    /// the queue is empty.
    pub(super) fn refill_pending_fences(&mut self, saga_type: &str) {
        if self.ephemeral {
            self.unqueued_pending_fences.clear();
            self.unqueued_pending_fence_set.clear();
            self.has_unqueued_pending_fence = false;
            return;
        }
        if !self.has_unqueued_pending_fence {
            return;
        }
        if self.pending_queue_dirty {
            let keys = &self.pending_fence_keys;
            self.pending_durable_quarantine
                .retain(|c| keys.contains(&(c.saga_id, c.saga_started_at_millis)));
            self.pending_queue_dirty = false;
        }
        if self.pending_durable_quarantine.len() >= self.limits.max_ids {
            return;
        }
        let mut remaining = self
            .limits
            .max_ids
            .saturating_sub(self.pending_durable_quarantine.len());
        while remaining > 0 {
            let Some((saga_id, started_at_millis)) = self.unqueued_pending_fences.pop_front()
            else {
                break;
            };
            if !self
                .unqueued_pending_fence_set
                .remove(&(saga_id, started_at_millis))
            {
                continue;
            }
            if self
                .pending_fence_keys
                .contains(&(saga_id, started_at_millis))
            {
                continue;
            }
            let still_unpersisted = self
                .run_by_key(saga_id, started_at_millis)
                .is_some_and(|run| run.phase == RunPhase::Quarantined && !run.quarantine_durable);
            if !still_unpersisted {
                continue;
            }
            let ctx = SagaContext::from_parts_unchecked(
                saga_id,
                saga_type,
                TERMINAL_RESOLVER_STEP,
                0,
                0,
                0,
                0,
                0,
                [0; 32],
                started_at_millis,
                started_at_millis,
            );
            self.pending_fence_keys.insert((saga_id, started_at_millis));
            self.pending_durable_quarantine.push_back(ctx);
            self.mirror_quarantine(saga_id, started_at_millis);
            remaining -= 1;
        }
        while let Some(front) = self.unqueued_pending_fences.front().copied() {
            let still_needed = self.unqueued_pending_fence_set.contains(&front)
                && !self.pending_fence_keys.contains(&front)
                && self.run_by_key(front.0, front.1).is_some_and(|run| {
                    run.phase == RunPhase::Quarantined && !run.quarantine_durable
                });
            if still_needed {
                break;
            }
            self.unqueued_pending_fences.pop_front();
            self.unqueued_pending_fence_set.remove(&front);
        }
        self.has_unqueued_pending_fence = !self.unqueued_pending_fence_set.is_empty();
    }

    pub(super) fn has_pending_fence_for_id(&self, saga_id: SagaId) -> bool {
        self.pending_fence_keys.contains_id(saga_id)
    }

    /// Returns `true` if any older run (`started_at_millis < context.saga_started_at_millis`)
    /// of the same `saga_id` is quarantined (resident, pending durable fence, or mirrored).
    pub(super) fn has_older_quarantine(&self, context: &SagaContext) -> bool {
        if self
            .pending_fence_keys
            .has_older_than(context.saga_id, context.saga_started_at_millis)
        {
            return true;
        }
        if self
            .quarantine_mirror
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&context.saga_id)
            .is_some_and(|starts| {
                starts
                    .range(..context.saga_started_at_millis)
                    .next()
                    .is_some()
            })
        {
            return true;
        }
        self.ids.get(&context.saga_id).is_some_and(|entry| {
            entry.runs.iter().any(|run| {
                run.started_at_millis < context.saga_started_at_millis
                    && run.phase == RunPhase::Quarantined
            })
        })
    }

    /// Returns `true` if any newer run (`started_at_millis > context.saga_started_at_millis`)
    /// of the same `saga_id` has a pending or mirrored quarantine.
    pub(super) fn has_newer_quarantine(&self, context: &SagaContext) -> bool {
        if self
            .pending_fence_keys
            .has_newer_than(context.saga_id, context.saga_started_at_millis)
        {
            return true;
        }
        self.quarantine_mirror
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&context.saga_id)
            .is_some_and(|starts| {
                starts
                    .range((
                        std::ops::Bound::Excluded(context.saga_started_at_millis),
                        std::ops::Bound::Unbounded,
                    ))
                    .next()
                    .is_some()
            })
    }

    /// Replay, quarantine and active-ownership rules for a new start.
    fn start_refusal(&self, start: &SagaContext) -> Option<String> {
        if self.has_pending_fence_for_id(start.saga_id)
            || self.has_mirrored_quarantine_for_id(start.saga_id)
        {
            return Some(format!(
                "saga id is quarantined and unresolved; saga_id={}",
                start.saga_id.get()
            ));
        }
        let runs = &self.ids.get(&start.saga_id)?.runs;
        if runs.iter().any(|run| run.phase == RunPhase::Quarantined) {
            return Some(format!(
                "saga id is quarantined and unresolved; saga_id={}",
                start.saga_id.get()
            ));
        }
        if runs.iter().any(|run| {
            run.phase.is_ordinary_terminal()
                && run.started_at_millis >= start.saga_started_at_millis
        }) {
            return Some(format!(
                "terminal saga run replay; saga_id={} run_started_at_millis={}",
                start.saga_id.get(),
                start.saga_started_at_millis
            ));
        }
        if runs.iter().any(|run| {
            run.phase == RunPhase::Active && run.started_at_millis != start.saga_started_at_millis
        }) {
            return Some(format!(
                "saga id has an unresolved active run; saga_id={}",
                start.saga_id.get()
            ));
        }
        if self.phase(start).is_some() {
            return Some(format!(
                "saga run was already admitted; saga_id={} run_started_at_millis={}",
                start.saga_id.get(),
                start.saga_started_at_millis
            ));
        }
        None
    }

    fn has_successor(&self, context: &SagaContext) -> bool {
        self.ids.get(&context.saga_id).is_some_and(|entry| {
            entry.runs.iter().any(|run| {
                run.started_at_millis > context.saga_started_at_millis
                    && run.phase != RunPhase::Quarantined
            })
        })
    }

    /// Older uncertainty also supersedes a successor's ordinary terminal, even
    /// when the resolver's volatile state/detail for that successor is gone.
    fn successor_starts(&self, context: &SagaContext) -> Vec<u64> {
        self.ids
            .get(&context.saga_id)
            .map_or_else(Vec::new, |entry| {
                entry
                    .runs
                    .iter()
                    .filter_map(|run| {
                        (run.started_at_millis > context.saga_started_at_millis
                            && run.phase != RunPhase::Quarantined)
                            .then_some(run.started_at_millis)
                    })
                    .collect()
            })
    }

    #[cfg(test)]
    pub(super) fn fence(&self, event: &SagaChoreographyEvent) -> Fence {
        self.fence_with_journal_synced(event, false)
    }

    pub(super) fn fence_with_journal_synced(
        &self,
        event: &SagaChoreographyEvent,
        journal_synced: bool,
    ) -> Fence {
        let context = event.context();
        if self
            .pending_fence_keys
            .contains(&(context.saga_id, context.saga_started_at_millis))
            || self.is_mirrored_exact(context.saga_id, context.saga_started_at_millis)
        {
            return Fence::RetainOnly;
        }
        let older_quarantine = self.has_older_quarantine(context);
        let Some(run) = self.run(context) else {
            if older_quarantine {
                return if matches!(event, SagaChoreographyEvent::SagaQuarantined { .. }) {
                    Fence::RetainOnly
                } else {
                    Fence::Escalate
                };
            }
            if self.overflowed || (!journal_synced && self.is_incomplete(context.saga_id)) {
                return Fence::RetainOnly;
            }
            if !matches!(event, SagaChoreographyEvent::SagaQuarantined { .. })
                && (self.has_newer_quarantine(context)
                    || self.ids.get(&context.saga_id).is_some_and(|entry| {
                        entry.runs.iter().any(|run| {
                            run.started_at_millis > context.saga_started_at_millis
                                || run.phase == RunPhase::Active
                        })
                    }))
            {
                return Fence::Drop;
            }
            if self.is_incomplete(context.saga_id) {
                return Fence::RetainOnly;
            }
            return Fence::Pass;
        };
        match run.phase {
            RunPhase::Quarantined => Fence::RetainOnly,
            _ if older_quarantine => {
                if matches!(event, SagaChoreographyEvent::SagaQuarantined { .. }) {
                    Fence::RetainOnly
                } else {
                    Fence::Escalate
                }
            }
            RunPhase::Active => Fence::Pass,
            RunPhase::Completed | RunPhase::Failed
                if matches!(event, SagaChoreographyEvent::SagaQuarantined { .. }) =>
            {
                Fence::RetainOnly
            }
            RunPhase::Completed | RunPhase::Failed => {
                let kind = match run.phase {
                    RunPhase::Completed => ParticipantTerminalKind::Completed,
                    RunPhase::Failed => ParticipantTerminalKind::Failed,
                    _ => unreachable!(),
                };
                if crate::resolver::post_failure_event_escalates(
                    kind,
                    run.had_rollback,
                    event,
                    |step| run.completed_compensable.contains(step),
                    |step| run.completed_irreversible.contains(step),
                    |step, execution_id| run.has_accepted_fingerprint(step, execution_id),
                    |step| {
                        run.compensated_steps.contains(step)
                            || run.settled_primary_failure.as_deref() == Some(step)
                    },
                ) {
                    Fence::Escalate
                } else {
                    Fence::Drop
                }
            }
        }
    }
}

impl ResolverGate {
    pub(super) fn index(&self) -> std::sync::MutexGuard<'_, AdmissionIndex> {
        // Entries only ever merge toward stronger phases, so a poisoned guard
        // is still a safe (conservative) view for the resolver actor.
        self.admission
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(super) fn is_detached(&self) -> bool {
        self.detached.load(Ordering::Acquire)
    }

    pub(super) fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }

    pub(super) fn sync_watchdog_work(&self, index: &AdmissionIndex) -> bool {
        let now = self.activated.load(Ordering::Acquire)
            && self.alive.load(Ordering::Acquire)
            && !self.detached.load(Ordering::Acquire)
            && index.has_watchdog_work();
        let prev = self.has_watchdog_work.swap(now, Ordering::AcqRel);
        !prev && now
    }

    pub(super) fn notify_watchdog_if_needed(&self, woke: bool) {
        if woke {
            wake_watchdog_control(&self.watchdog);
        }
    }

    pub(super) fn start_backlog_limit(&self) -> usize {
        if self.journal.is_some() {
            DURABLE_RESOLVER_START_BACKLOG_LIMIT
        } else {
            RESOLVER_START_BACKLOG_LIMIT
        }
    }

    pub(super) fn enqueue_ingest(
        &self,
        resolver: &local_sync::SyncActorRef<TerminalResolverActor>,
        ingress: Box<ResolverIngress>,
    ) -> Result<(), Box<SagaContext>> {
        let context = ingress.event.context().clone();
        self.backlog.fetch_add(1, Ordering::AcqRel);
        if resolver.tell(TerminalResolverTell::Ingest(ingress)) {
            Ok(())
        } else {
            self.backlog.fetch_sub(1, Ordering::AcqRel);
            Err(Box::new(context))
        }
    }

    /// Transactionally stages `entries` (plus any live resident runs/flags for
    /// `saga_id`), verifies net capacity deltas after evicting reloadable ids,
    /// and merges atomically into `index` only when the entire ID fits.
    fn merge_entries_transactional(
        saga_type: &str,
        index: &mut AdmissionIndex,
        saga_id: SagaId,
        entries: &[crate::TerminalResolverJournalEntry],
    ) -> Result<(), Box<str>> {
        let mut staged = AdmissionIndex::durable(index.limits);
        staged.loading = true;
        for entry in entries {
            let _ = staged.observe_row(&entry.event);
        }
        let existing_queued = index
            .ids
            .get(&saga_id)
            .is_some_and(|entry| entry.queued_for_eviction);
        let (old_runs, old_active, old_fps) = index.ids.get(&saga_id).map_or((0, 0, 0), |entry| {
            (entry.runs.len(), entry.active_count(), entry.fingerprints())
        });
        if let Some(existing) = index.ids.get(&saga_id) {
            let staged_entry = staged.ids.entry(saga_id).or_default();
            for existing_run in &existing.runs {
                if let Some(staged_run) = staged_entry
                    .runs
                    .iter_mut()
                    .find(|run| run.started_at_millis == existing_run.started_at_millis)
                {
                    staged_run.prejournaled |= existing_run.prejournaled;
                    staged_run.quarantine_durable |= existing_run.quarantine_durable;
                    staged_run.had_rollback |= existing_run.had_rollback;
                    let old_phase = staged_run.phase;
                    staged_run.phase = staged_run.phase.merge(existing_run.phase);
                    if old_phase == RunPhase::Active && staged_run.phase != RunPhase::Active {
                        staged.active_runs = staged.active_runs.saturating_sub(1);
                        staged_run.rollback_owned_steps.clear();
                        staged_run.rollback_requested_steps.clear();
                    }
                    if staged_run.phase == RunPhase::Quarantined {
                        let cleared = staged_run.clear_quarantine_tracking();
                        staged.fingerprints = staged.fingerprints.saturating_sub(cleared);
                    } else if staged_run.phase == RunPhase::Completed && !staged_run.had_rollback {
                        let cleared = staged_run.clear_fingerprints();
                        staged.fingerprints = staged.fingerprints.saturating_sub(cleared);
                        staged_run.compensated_steps.clear();
                    } else {
                        for step in &existing_run.completed_compensable {
                            if staged_run.insert_completed_compensable(step.as_ref()) {
                                staged.fingerprints += 1;
                            }
                        }
                        for step in &existing_run.completed_irreversible {
                            if staged_run.insert_completed_irreversible(step.as_ref()) {
                                staged.fingerprints += 1;
                            }
                        }
                        for step in &existing_run.compensated_steps {
                            staged_run.compensated_steps.insert(step.clone());
                        }
                        if staged_run.phase == RunPhase::Active {
                            for step in &existing_run.rollback_owned_steps {
                                staged_run.rollback_owned_steps.insert(step.clone());
                            }
                            for step in &existing_run.rollback_requested_steps {
                                staged_run.rollback_requested_steps.insert(step.clone());
                            }
                        }
                        for step in &existing_run.pending_compensating_failures {
                            staged_run
                                .pending_compensating_failures
                                .insert(step.clone());
                        }
                        if staged_run.settled_primary_failure.is_none() {
                            staged_run.settled_primary_failure =
                                existing_run.settled_primary_failure.clone();
                        }
                        for (step, exec_ids) in &existing_run.accepted {
                            for exec_id in exec_ids {
                                if staged_run.insert_accepted_fingerprint(step.as_ref(), exec_id) {
                                    staged.fingerprints += 1;
                                }
                            }
                        }
                    }
                } else {
                    staged.runs += 1;
                    if existing_run.phase == RunPhase::Active {
                        staged.active_runs += 1;
                    }
                    staged.fingerprints += existing_run.fingerprint_count;
                    staged_entry.runs.push(existing_run.clone());
                }
            }
        }
        staged.loading = false;
        let Some(mut new_entry) = staged.ids.remove(&saga_id) else {
            if !index.has_pending_fence_for_id(saga_id)
                && !index.has_mirrored_quarantine_for_id(saga_id)
            {
                index.clear_incomplete(saga_id);
            }
            return Ok(());
        };
        for run in &mut new_entry.runs {
            if index
                .pending_fence_keys
                .contains(&(saga_id, run.started_at_millis))
                || index.is_mirrored_exact(saga_id, run.started_at_millis)
            {
                run.phase = RunPhase::Quarantined;
                run.quarantine_durable |= index.is_mirrored_durable(saga_id, run.started_at_millis);
                let _ = run.clear_quarantine_tracking();
            }
        }
        let new_ids_delta = usize::from(!index.ids.contains_key(&saga_id));
        let new_runs = new_entry.runs.len();
        let new_active = new_entry.active_count();
        let new_fps = new_entry.fingerprints();
        let needed_runs = new_runs.saturating_sub(old_runs);
        let needed_fps = new_fps.saturating_sub(old_fps);
        index.make_room_for_needed(Some(saga_id), new_ids_delta, needed_runs, needed_fps);
        let fits = index.ids.len().saturating_add(new_ids_delta) <= index.limits.max_ids
            && index.runs.saturating_sub(old_runs).saturating_add(new_runs) <= index.limits.max_ids
            && index
                .fingerprints
                .saturating_sub(old_fps)
                .saturating_add(new_fps)
                <= index.limits.max_fingerprints;
        if !fits {
            return Err(format!(
                "terminal resolver admission history exceeds capacity; saga_type={saga_type} saga_id={}",
                saga_id.get()
            )
            .into());
        }
        new_entry.incomplete = index.has_unresident_pending_fence(saga_id, &new_entry.runs)
            || index.has_unresident_mirrored_quarantine(saga_id, &new_entry.runs);
        new_entry.queued_for_eviction = existing_queued;
        if !index.ephemeral && !new_entry.queued_for_eviction && new_entry.evictable() {
            new_entry.queued_for_eviction = true;
            index.evictable.push_back(saga_id);
        }
        index.mirror_quarantines_for_entry(saga_id, &new_entry);
        index.runs = index.runs.saturating_sub(old_runs).saturating_add(new_runs);
        index.active_runs = index
            .active_runs
            .saturating_sub(old_active)
            .saturating_add(new_active);
        index.fingerprints = index
            .fingerprints
            .saturating_sub(old_fps)
            .saturating_add(new_fps);
        index.ids.insert(saga_id, new_entry);
        Ok(())
    }

    /// Makes the id's complete durable history resident. Indexed resident ids
    /// marked incomplete by capacity pressure are merged transactionally before
    /// callers trust them; an absent id reloads transactionally.
    /// Lookup/merge errors remain fail-closed. Sets `*woke = true` if watchdog
    /// work transitioned from idle to active (caller must wake outside lock).
    pub(super) fn ensure_resident(
        &self,
        index: &mut AdmissionIndex,
        saga_id: SagaId,
        woke: &mut bool,
    ) -> Result<(), Box<str>> {
        let Some(journal) = &self.journal else {
            return Ok(());
        };
        if index.contains(saga_id) {
            if !index.is_incomplete(saga_id) {
                return Ok(());
            }
            let res =
                Self::complete_resident(journal.as_ref(), self.saga_type.as_ref(), index, saga_id);
            *woke |= self.sync_watchdog_work(index);
            return res;
        }
        let row_budget = index.limits.max_saga_lookup_rows();
        let entries = journal
            .read_saga_for_type_bounded(self.saga_type.as_ref(), saga_id, row_budget)
            .map_err(|error| {
                Box::<str>::from(format!(
                    "terminal resolver journal lookup failed; saga_type={} saga_id={}: {error}",
                    self.saga_type,
                    saga_id.get()
                ))
            })?;
        if entries.is_empty() {
            return Ok(());
        }
        let res =
            Self::merge_entries_transactional(self.saga_type.as_ref(), index, saga_id, &entries);
        *woke |= self.sync_watchdog_work(index);
        res
    }

    /// Transactionally merges durable runs that earlier lacked room into a
    /// resident id, preserving in-flight flags such as prejournaled starts and
    /// unpersisted quarantines. The id stays untouched (and incomplete) unless
    /// the entire merged id fits within capacity.
    pub(super) fn complete_resident(
        journal: &dyn TerminalResolverJournal,
        saga_type: &str,
        index: &mut AdmissionIndex,
        saga_id: SagaId,
    ) -> Result<(), Box<str>> {
        let row_budget = index.limits.max_saga_lookup_rows();
        let entries = journal
            .read_saga_for_type_bounded(saga_type, saga_id, row_budget)
            .map_err(|error| {
                Box::<str>::from(format!(
                    "terminal resolver journal lookup failed; saga_type={saga_type} saga_id={}: {error}",
                    saga_id.get()
                ))
            })?;
        Self::merge_entries_transactional(saga_type, index, saga_id, &entries)
    }

    /// Fence for a non-start event. A storage failure never feeds a resolver
    /// blindly: the evidence is retained and nothing is answered.
    pub(super) fn fence(&self, event: &SagaChoreographyEvent) -> Fence {
        let saga_id = event.context().saga_id;
        let mut woke = false;
        let fence = {
            let mut index = self.index();
            if let Err(reason) = self.ensure_resident(&mut index, saga_id, &mut woke) {
                tracing::error!(target: "core::saga", event = "terminal_resolver_fence_lookup_failed", reason = %reason);
                Fence::RetainOnly
            } else {
                index.fence_with_journal_synced(event, true)
            }
        };
        self.notify_watchdog_if_needed(woke);
        fence
    }

    pub(super) fn can_observe_event(&self, event: &SagaChoreographyEvent) -> ObserveCapacity {
        let saga_id = event.context().saga_id;
        let mut woke = false;
        let capacity = {
            let mut index = self.index();
            match self.ensure_resident(&mut index, saga_id, &mut woke) {
                Ok(()) => index.can_observe_event(event),
                Err(reason) => {
                    tracing::error!(target: "core::saga", event = "terminal_resolver_index_reload_failed", reason = %reason);
                    ObserveCapacity::CannotRepresent
                }
            }
        };
        self.notify_watchdog_if_needed(woke);
        capacity
    }

    pub(super) fn observe(&self, event: &SagaChoreographyEvent) -> bool {
        let saga_id = event.context().saga_id;
        let mut woke = false;
        let ok = {
            let mut index = self.index();
            match self.ensure_resident(&mut index, saga_id, &mut woke) {
                Ok(()) => {
                    let ok = index.observe(event);
                    woke |= self.sync_watchdog_work(&index);
                    ok
                }
                // The event is already journaled (or the journal is down); a later
                // admission reloads authoritative history from the journal.
                Err(reason) => {
                    tracing::error!(target: "core::saga", event = "terminal_resolver_index_reload_failed", reason = %reason);
                    false
                }
            }
        };
        self.notify_watchdog_if_needed(woke);
        ok
    }

    pub(super) fn mark_unpersisted(&self, context: &SagaContext) {
        self.index().mark_unpersisted(context);
    }

    pub(super) fn mark_quarantine_durable(&self, context: &SagaContext) {
        let mut index = self.index();
        index.mark_quarantine_durable(context);
        let key = (context.saga_id, context.saga_started_at_millis);
        if index.pending_fence_keys.remove(&key) {
            index.pending_queue_dirty = true;
        }
        if index.unqueued_pending_fence_set.remove(&key) {
            index.sync_has_unqueued_pending_fence();
        }
        let _ = self.sync_watchdog_work(&index);
    }

    /// Raises an already-persisted quarantine in memory, mirrors it for
    /// lock-decoupled checks, and marks it durable without queuing a retry fence
    /// or latching `overflowed`.
    pub(super) fn raise_durable_quarantine(&self, context: &SagaContext) {
        let mut index = self.index();
        let was_absent = !index.contains(context.saga_id);
        let _ = index.raise(
            context.saga_id,
            context.saga_started_at_millis,
            RunPhase::Quarantined,
        );
        if self.journal.is_some()
            && was_absent
            && let Some(entry) = index.ids.get_mut(&context.saga_id)
        {
            entry.incomplete = true;
        }
        index.mirror_quarantine_durable(context.saga_id, context.saga_started_at_millis);
        index.mark_quarantine_durable(context);
        let key = (context.saga_id, context.saga_started_at_millis);
        if index.pending_fence_keys.remove(&key) {
            index.pending_queue_dirty = true;
        }
        if index.unqueued_pending_fence_set.remove(&key) {
            index.sync_has_unqueued_pending_fence();
        }
        let _ = self.sync_watchdog_work(&index);
    }

    /// Raises a quarantine in memory and mirrors it for lock-decoupled checks
    /// while durable persistence is pending, without queuing a retry fence or
    /// latching `overflowed` before persistence is attempted.
    pub(crate) fn raise_quarantine_for_pending_persist(&self, context: &SagaContext) {
        let mut index = self.index();
        let was_absent = !index.contains(context.saga_id);
        let raised = index.raise(
            context.saga_id,
            context.saga_started_at_millis,
            RunPhase::Quarantined,
        );
        if raised
            && self.journal.is_some()
            && was_absent
            && let Some(entry) = index.ids.get_mut(&context.saga_id)
        {
            entry.incomplete = true;
        }
        index.mirror_quarantine(context.saga_id, context.saga_started_at_millis);
    }

    /// Atomically checks whether this exact run is already quarantined (either
    /// in memory or with a pending durable fence); if not, raises it to
    /// `RunPhase::Quarantined` (preserving `incomplete = true` if a durable
    /// `saga_id` was absent), mirrors the quarantine, queues any needed durable
    /// fence, wakes the watchdog outside `admission.lock()`, and returns `true`.
    pub(super) fn raise_quarantined_if_unquarantined(&self, context: &SagaContext) -> bool {
        let woke = {
            let mut index = self.index();
            let key = (context.saga_id, context.saga_started_at_millis);
            if index.pending_fence_keys.contains(&key)
                || index.phase(context) == Some(RunPhase::Quarantined)
                || index.is_mirrored_exact(key.0, key.1)
            {
                return false;
            }
            let was_absent = !index.contains(context.saga_id);
            let raised = index.raise(
                context.saga_id,
                context.saga_started_at_millis,
                RunPhase::Quarantined,
            );
            if self.journal.is_some()
                && was_absent
                && let Some(entry) = index.ids.get_mut(&context.saga_id)
            {
                entry.incomplete = true;
            }
            index.mirror_quarantine(context.saga_id, context.saga_started_at_millis);
            if !index.ephemeral && (!raised || self.journal.is_some()) {
                index.queue_pending_fence_or_overflow(context);
            }
            self.sync_watchdog_work(&index)
        };
        self.notify_watchdog_if_needed(woke);
        true
    }

    pub(super) fn evict_reconciled_quarantine(
        &self,
        saga_id: SagaId,
        started_at_millis: u64,
    ) -> bool {
        let mut index = self.index();
        let removed = index.evict_reconciled_quarantine(saga_id, started_at_millis);
        let _ = self.sync_watchdog_work(&index);
        removed
    }

    /// Resident or unrepresented quarantined run whose durable quarantine row is not yet proven.
    pub(super) fn quarantine_pending(&self, context: &SagaContext) -> bool {
        let index = self.index();
        let key = (context.saga_id, context.saga_started_at_millis);
        index.pending_fence_keys.contains(&key)
            || ((index.phase(context) == Some(RunPhase::Quarantined)
                || index.is_mirrored_exact(key.0, key.1))
                && !index.quarantine_durable(context))
    }

    /// Returns `true` when this exact run (not merely an older run of the same
    /// `saga_id`) is quarantined in memory, has a pending durable fence, or is
    /// mirrored as quarantined.
    pub(super) fn is_run_quarantined(&self, context: &SagaContext) -> bool {
        let index = self.index();
        let key = (context.saga_id, context.saga_started_at_millis);
        index.pending_fence_keys.contains(&key)
            || index.phase(context) == Some(RunPhase::Quarantined)
            || index.is_mirrored_exact(key.0, key.1)
    }

    pub(super) fn is_fence_pending(&self, context: &SagaContext) -> bool {
        self.index()
            .pending_fence_keys
            .contains(&(context.saga_id, context.saga_started_at_millis))
    }

    pub(super) fn quarantine_durable(&self, context: &SagaContext) -> bool {
        self.index().quarantine_durable(context)
    }

    pub(super) fn phase(&self, context: &SagaContext) -> Option<RunPhase> {
        self.index().phase(context)
    }

    /// Lock-decoupled quarantine check safe under `BusState.write()`: never
    /// acquires `admission` and therefore never blocks behind journal I/O.
    /// Returns `true` if this run OR any older run of the same `saga_id` is
    /// quarantined (resident or pending durable fence).
    pub(super) fn is_quarantined(&self, context: &SagaContext) -> bool {
        self.quarantine_mirror
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&context.saga_id)
            .is_some_and(|starts| {
                starts
                    .range(..=context.saga_started_at_millis)
                    .next()
                    .is_some()
            })
    }

    /// Run authority within this resolver's saga type: preserve a resident hit,
    /// otherwise consult complete bounded durable history before the incoming
    /// event is journaled. Distinguishes transient lookup errors from genuinely
    /// unknown runs so callers fail closed without dropping outage evidence.
    pub(super) fn known_run(&self, context: &SagaContext) -> KnownRun {
        let mut woke = false;
        let known = {
            let mut index = self.index();
            if index.is_run_known(context) {
                KnownRun::Known
            } else if let Err(reason) = self.ensure_resident(&mut index, context.saga_id, &mut woke)
            {
                tracing::error!(target: "core::saga", event = "terminal_resolver_known_run_lookup_failed", reason = %reason);
                KnownRun::LookupFailed
            } else if index.is_run_known(context) {
                KnownRun::Known
            } else {
                KnownRun::Unknown
            }
        };
        self.notify_watchdog_if_needed(woke);
        known
    }

    /// Raises the run phase, waking the watchdog outside `admission.lock()` if
    /// work transitioned from idle to active. Returns `true` on that transition.
    pub(super) fn raise(&self, context: &SagaContext, phase: RunPhase) -> bool {
        let woke = {
            let mut index = self.index();
            let was_absent = !index.contains(context.saga_id);
            let raised = index.raise(context.saga_id, context.saga_started_at_millis, phase);
            if self.journal.is_some()
                && was_absent
                && let Some(entry) = index.ids.get_mut(&context.saga_id)
            {
                entry.incomplete = true;
            }
            if phase == RunPhase::Quarantined {
                index.mirror_quarantine(context.saga_id, context.saga_started_at_millis);
                if !index.ephemeral && (!raised || self.journal.is_some()) {
                    // Keep unpersisted quarantines in `pending_durable_quarantine`
                    // so they survive even when `saga_id` is already in `ids` at
                    // run capacity, mark `has_unqueued_pending_fence` if resident
                    // and queue-full, or latch `overflowed = true` if unqueueable.
                    index.queue_pending_fence_or_overflow(context);
                }
            }
            self.sync_watchdog_work(&index)
        };
        self.notify_watchdog_if_needed(woke);
        woke
    }

    /// Raises `context` and all of its existing non-quarantined successors to
    /// `RunPhase::Quarantined` atomically under a single `admission` lock.
    /// Returns the raised successor `saga_started_at_millis` values so callers
    /// can complete replies and broadcast diagnostics after releasing the lock.
    pub(super) fn raise_with_successors_quarantined(&self, context: &SagaContext) -> Vec<u64> {
        let (successor_starts, woke) = {
            let mut index = self.index();
            let mut woke = false;
            let _ = self.ensure_resident(&mut index, context.saga_id, &mut woke);
            let was_absent = !index.contains(context.saga_id);
            let raised = index.raise(
                context.saga_id,
                context.saga_started_at_millis,
                RunPhase::Quarantined,
            );
            if self.journal.is_some()
                && was_absent
                && let Some(entry) = index.ids.get_mut(&context.saga_id)
            {
                entry.incomplete = true;
            }
            index.mirror_quarantine(context.saga_id, context.saga_started_at_millis);
            if !index.ephemeral && (!raised || self.journal.is_some()) {
                index.queue_pending_fence_or_overflow(context);
            }
            let successor_starts = index.successor_starts(context);
            for &start in &successor_starts {
                let mut successor_ctx = context.next_step_unchecked(TERMINAL_RESOLVER_STEP);
                successor_ctx.saga_started_at_millis = start;
                let succ_raised = index.raise(successor_ctx.saga_id, start, RunPhase::Quarantined);
                index.mirror_quarantine(successor_ctx.saga_id, start);
                if !index.ephemeral && (!succ_raised || self.journal.is_some()) {
                    index.queue_pending_fence_or_overflow(&successor_ctx);
                }
            }
            woke |= self.sync_watchdog_work(&index);
            (successor_starts, woke)
        };
        self.notify_watchdog_if_needed(woke);
        successor_starts
    }

    /// Ensures an unpersisted quarantine fence is queued, waking the watchdog
    /// outside `admission.lock()` if work transitioned from idle to active.
    pub(super) fn track_pending_fence(&self, context: &SagaContext) -> bool {
        if self.journal.is_none() {
            return false;
        }
        let woke = {
            let mut index = self.index();
            let key = (context.saga_id, context.saga_started_at_millis);
            if ((index.phase(context) == Some(RunPhase::Quarantined)
                || index.is_mirrored_exact(key.0, key.1))
                && !index.quarantine_durable(context))
                || index.pending_fence_keys.contains(&key)
            {
                index.queue_pending_fence_or_overflow(context);
                self.sync_watchdog_work(&index)
            } else {
                false
            }
        };
        self.notify_watchdog_if_needed(woke);
        woke
    }

    pub(super) fn has_successor(&self, context: &SagaContext) -> bool {
        self.index().has_successor(context)
    }

    pub(super) fn successor_starts(&self, context: &SagaContext) -> Vec<u64> {
        self.index().successor_starts(context)
    }

    pub(super) fn take_prejournaled(&self, context: &SagaContext) -> bool {
        self.index().take_prejournaled(context)
    }

    fn is_already_admitted(&self, context: &SagaContext) -> bool {
        self.admission
            .lock()
            .ok()
            .is_some_and(|index| index.is_run_known(context))
    }

    fn check_start_preconditions(&self, context: &SagaContext) -> Result<(), Refusal> {
        if self.is_detached() {
            return Err(Refusal {
                reason: format!(
                    "terminal resolver is detached; saga_type={} saga_id={}",
                    context.saga_type,
                    context.saga_id.get()
                )
                .into(),
                reject_run_waiter: !self.is_already_admitted(context),
            });
        }
        if !self.is_alive() {
            return Err(Refusal {
                reason: format!(
                    "terminal resolver actor is unavailable; saga_type={} saga_id={}",
                    context.saga_type,
                    context.saga_id.get()
                )
                .into(),
                reject_run_waiter: !self.is_already_admitted(context),
            });
        }
        if !self.activated.load(Ordering::Acquire) {
            return Err(Refusal {
                reason: format!(
                    "terminal resolver recovery is not activated; saga_type={} saga_id={}",
                    context.saga_type,
                    context.saga_id.get()
                )
                .into(),
                reject_run_waiter: !self.is_already_admitted(context),
            });
        }
        let backlog = self.backlog.load(Ordering::Acquire);
        let limit = self.start_backlog_limit();
        if backlog >= limit {
            return Err(Refusal {
                reason: format!(
                    "terminal resolver is overloaded; retry later; saga_type={} saga_id={} backlog={backlog}",
                    context.saga_type,
                    context.saga_id.get()
                )
                .into(),
                reject_run_waiter: !self.is_already_admitted(context),
            });
        }
        Ok(())
    }

    fn check_index_admissible(
        &self,
        index: &mut AdmissionIndex,
        context: &SagaContext,
        step_count: usize,
        woke: &mut bool,
    ) -> Result<(), Refusal> {
        if let Err(reason) = self.ensure_resident(index, context.saga_id, woke) {
            return Err(Refusal {
                reason,
                reject_run_waiter: !index.is_run_known(context),
            });
        }
        if let Some(reason) = index.start_refusal(context) {
            return Err(Refusal {
                reason: reason.into(),
                reject_run_waiter: !index.is_run_known(context),
            });
        }
        if !index.has_capacity_for(context) {
            return Err(Refusal {
                reason: format!(
                    "terminal resolver admission capacity reached; saga_type={} saga_id={} resident_ids={} fingerprints={}",
                    context.saga_type,
                    context.saga_id.get(),
                    index.resident_ids(),
                    index.fingerprint_count()
                )
                .into(),
                reject_run_waiter: !index.is_run_known(context),
            });
        }
        let backlog = self.backlog.load(Ordering::Acquire);
        let active_runs = index.active_runs();
        let reserve_per_run = step_count.saturating_mul(3).saturating_add(1).max(4);
        if active_runs
            .saturating_add(1)
            .saturating_mul(reserve_per_run)
            .saturating_add(backlog)
            > self.mailbox_capacity
        {
            return Err(Refusal {
                reason: format!(
                    "terminal resolver is overloaded; retry later; saga_type={} saga_id={} active_runs={active_runs} backlog={backlog}",
                    context.saga_type,
                    context.saga_id.get()
                )
                .into(),
                reject_run_waiter: !index.is_run_known(context),
            });
        }
        Ok(())
    }

    /// Read-only admission check used when a start also has a contract violation,
    /// so existing owner/replay/overload refusals take precedence without
    /// journaling or reserving an invalid start.
    pub(super) fn check_start_admissible(
        &self,
        context: &SagaContext,
        step_count: usize,
    ) -> Result<(), Refusal> {
        self.check_start_preconditions(context)?;
        let mut woke = false;
        let result = {
            let Ok(mut index) = self.admission.lock() else {
                return Err(Refusal {
                    reason: "terminal resolver admission index unavailable".into(),
                    reject_run_waiter: true,
                });
            };
            if self.is_detached() {
                return Err(Refusal {
                    reason: format!(
                        "terminal resolver is detached; saga_type={} saga_id={}",
                        context.saga_type,
                        context.saga_id.get()
                    )
                    .into(),
                    reject_run_waiter: !index.is_run_known(context),
                });
            }
            self.check_index_admissible(&mut index, context, step_count, &mut woke)
        };
        self.notify_watchdog_if_needed(woke);
        result
    }

    /// Serialized start admission: check, journal the intent strictly, then
    /// reserve the run. Nothing is fanned out unless this returns `Ok`.
    /// Returns `Ok(true)` when the gate transitioned from idle to having watchdog work.
    pub(super) fn admit_start(
        &self,
        event: &SagaChoreographyEvent,
        context: &SagaContext,
        step_count: usize,
    ) -> Result<bool, Refusal> {
        self.check_start_preconditions(context)?;
        let mut woke = false;
        let result = {
            let Ok(mut index) = self.admission.lock() else {
                return Err(Refusal {
                    reason: "terminal resolver admission index unavailable".into(),
                    reject_run_waiter: true,
                });
            };
            if self.is_detached() {
                return Err(Refusal {
                    reason: format!(
                        "terminal resolver is detached; saga_type={} saga_id={}",
                        context.saga_type,
                        context.saga_id.get()
                    )
                    .into(),
                    reject_run_waiter: !index.is_run_known(context),
                });
            }
            if !self.is_alive() {
                return Err(Refusal {
                    reason: format!(
                        "terminal resolver actor is unavailable; saga_type={} saga_id={}",
                        context.saga_type,
                        context.saga_id.get()
                    )
                    .into(),
                    reject_run_waiter: !index.is_run_known(context),
                });
            }
            match self.check_index_admissible(&mut index, context, step_count, &mut woke) {
                Ok(()) => {
                    if let Some(journal) = &self.journal
                        && let Err(error) = journal.append(event.clone())
                    {
                        Err(Refusal {
                            reason: format!(
                                "terminal resolver could not journal start admission; saga_id={}: {error}",
                                context.saga_id.get()
                            )
                            .into(),
                            reject_run_waiter: true,
                        })
                    } else {
                        index.raise(
                            context.saga_id,
                            context.saga_started_at_millis,
                            RunPhase::Active,
                        );
                        if self.journal.is_some() {
                            index.mark_prejournaled(context);
                        }
                        woke |= self.sync_watchdog_work(&index);
                        Ok(woke)
                    }
                }
                Err(refusal) => Err(refusal),
            }
        };
        self.notify_watchdog_if_needed(woke);
        result
    }
}
