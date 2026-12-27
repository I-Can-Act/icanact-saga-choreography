//! First-class embedded saga support for participants.

use std::borrow::Borrow;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use icanact_core::local::PublishStats;

use crate::{
    AcceptedStepPolicy, JournalEntry, JournalError, ParticipantStore, SagaBusPublishError,
    SagaChoreographyBus, SagaChoreographyEvent, SagaContext, SagaId, SagaStateEntry,
    StepExecutionId,
};

/// Error returned when publishing through `SagaParticipantSupport`.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SagaSupportPublishError {
    /// No `SagaChoreographyBus` has been attached to the support instance.
    #[error("saga bus is not attached")]
    BusNotAttached,
    /// Strict publication to the attached bus failed.
    #[error("saga bus strict publish failed: {0}")]
    PublishFailed(#[from] SagaBusPublishError),
}

/// Durable tracking record for an accepted asynchronous forward workflow step.
#[derive(Clone, Debug)]
pub struct AcceptedWorkflowStep {
    /// Saga context for the accepted step.
    pub context: SagaContext,
    /// Stable identifier of the owning participant.
    pub participant_id: Box<str>,
    /// Unique execution identifier for this accepted step.
    pub execution_id: StepExecutionId,
    /// Timeout and expiration policy governing this accepted step.
    pub policy: AcceptedStepPolicy,
    /// Original saga input bytes supplied to the step.
    pub saga_input: Vec<u8>,
    /// Compensation payload bytes captured when the step was accepted.
    pub compensation_data: Vec<u8>,
    /// Timestamp in milliseconds when the step was accepted.
    pub accepted_at_millis: u64,
    /// Current idle deadline timestamp in milliseconds.
    pub deadline_at_millis: u64,
    /// Hard deadline timestamp in milliseconds beyond which heartbeats cannot extend.
    pub hard_deadline_at_millis: u64,
}

impl AcceptedWorkflowStep {
    /// Builds the `StepAccepted` choreography event corresponding to this accepted step.
    #[must_use]
    pub fn step_accepted_event(&self) -> SagaChoreographyEvent {
        crate::durability::step_accepted_event(self, self.context.clone(), true)
    }
}

/// Durable tracking record for an accepted asynchronous workflow compensation.
#[derive(Clone, Debug)]
pub struct AcceptedWorkflowCompensation {
    /// Saga context for the accepted compensation.
    pub context: SagaContext,
    /// Stable identifier of the owning participant.
    pub participant_id: Box<str>,
    /// Unique execution identifier for this accepted compensation.
    pub execution_id: StepExecutionId,
    /// Timeout and expiration policy governing this accepted compensation.
    pub policy: AcceptedStepPolicy,
    /// Original workflow input needed to rebuild participant-owned volatile projections.
    pub saga_input: Vec<u8>,
    /// Exact compensation input used when this accepted compensation was started.
    pub compensation_data: Vec<u8>,
    /// Timestamp in milliseconds when the compensation was accepted.
    pub accepted_at_millis: u64,
    /// Current idle deadline timestamp in milliseconds.
    pub deadline_at_millis: u64,
    /// Hard deadline timestamp in milliseconds beyond which heartbeats cannot extend.
    pub hard_deadline_at_millis: u64,
}

/// Volatile state key scoping participant bookkeeping by `(saga_type, saga_id)`.
pub type SagaScopeKey = (Box<str>, SagaId);

/// Allocation-free internal map key supporting borrowed `(&str, SagaId)` lookups
/// and cheap `Arc<str>` cloning across FIFO eviction indexes and active sets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScopeKey {
    saga_type: Arc<str>,
    saga_id: SagaId,
}

impl ScopeKey {
    pub(crate) fn new(saga_type: &str, saga_id: SagaId) -> Self {
        Self {
            saga_type: Arc::from(saga_type),
            saga_id,
        }
    }

    pub(crate) fn saga_type(&self) -> &str {
        self.saga_type.as_ref()
    }

    pub(crate) fn saga_id(&self) -> SagaId {
        self.saga_id
    }
}

pub(crate) trait ScopeKeyRef {
    fn saga_type(&self) -> &str;
    fn saga_id(&self) -> SagaId;
}

impl ScopeKeyRef for ScopeKey {
    fn saga_type(&self) -> &str {
        self.saga_type.as_ref()
    }

    fn saga_id(&self) -> SagaId {
        self.saga_id
    }
}

impl ScopeKeyRef for (&str, SagaId) {
    fn saga_type(&self) -> &str {
        self.0
    }

    fn saga_id(&self) -> SagaId {
        self.1
    }
}

impl PartialEq for dyn ScopeKeyRef + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.saga_id() == other.saga_id() && self.saga_type() == other.saga_type()
    }
}

impl Eq for dyn ScopeKeyRef + '_ {}

impl Hash for dyn ScopeKeyRef + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.saga_type().hash(state);
        self.saga_id().hash(state);
    }
}

impl Hash for ScopeKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.saga_type.as_ref().hash(state);
        self.saga_id.hash(state);
    }
}

impl<'a> Borrow<dyn ScopeKeyRef + 'a> for ScopeKey {
    fn borrow(&self) -> &(dyn ScopeKeyRef + 'a) {
        self
    }
}

/// Unpersisted volatile quarantine fence (PB-10).
#[derive(Clone, Debug)]
pub(crate) struct UnpersistedQuarantineFence {
    pub(crate) context: SagaContext,
    pub(crate) reason: Box<str>,
    pub(crate) at_millis: u64,
    pub(crate) escalate_completed: bool,
}

fn is_completed_speculative(
    fence: &UnpersistedQuarantineFence,
    analysis: &crate::state_ext::JournalAnalysis<'_>,
) -> bool {
    !fence.escalate_completed
        && analysis.tombstone_of(&fence.context).map(|(k, _)| k)
            == Some(crate::ParticipantTerminalKind::Completed)
        && analysis.terminal_of(&fence.context).map(|(k, _)| k)
            != Some(crate::ParticipantTerminalKind::Quarantined)
}

/// Outcome of retrying a pending [`UnpersistedQuarantineFence`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RetryQuarantineFenceOutcome {
    NonePending,
    PersistedQuarantine(u64),
    ClearedAlreadyCompleted,
}

/// Mutually exclusive FIFO eviction queues for volatile run entries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EvictionQueue {
    Terminal,
    Orphan,
    Completed,
}

/// Consolidated per-`(saga_type, saga_id)` volatile state.
#[derive(Default)]
pub(crate) struct RunVolatileState {
    pub(crate) state: Option<SagaStateEntry>,
    pub(crate) dependency_completions: HashSet<Box<str>>,
    pub(crate) dependency_fired: bool,
    pub(crate) terminal_latch: Option<crate::ParticipantTerminalKind>,
    /// Set when volatile quarantine could not be durably persisted (PB-10).
    /// Strictly ascending by `context.saga_started_at_millis`, deduplicated by
    /// start timestamp, dropping speculative fences newer than an authoritative
    /// (`escalate_completed == true`) fence while preserving multiple authoritative
    /// fences for distinct runs. Blocks any newer run from unlatching or clearing
    /// these fences until persisted or reconciled by an operator.
    unpersisted_quarantine_fences: Vec<UnpersistedQuarantineFence>,
    pub(crate) eviction_slot: Option<(EvictionQueue, u64)>,
    pub(crate) run_started_at_millis: Option<u64>,
    pub(crate) accepted_step: Option<AcceptedWorkflowStep>,
    pub(crate) accepted_compensation: Option<AcceptedWorkflowCompensation>,
    pub(crate) in_flight_effect: Option<Box<str>>,
    pub(crate) resolved_steps: HashSet<StepExecutionId>,
    pub(crate) resolved_compensations: HashSet<StepExecutionId>,
}

/// Reusable FIFO eviction index backed by generation tokens on `RunVolatileState`.
#[derive(Default)]
pub(crate) struct FifoIndex {
    order: VecDeque<(ScopeKey, u64)>,
    pub(crate) live_count: usize,
}

impl FifoIndex {
    pub(crate) fn clear(&mut self) {
        self.order.clear();
        self.live_count = 0;
    }

    pub(crate) fn len(&self) -> usize {
        self.order.len()
    }

    #[cfg(test)]
    pub(crate) fn back_saga_id(&self) -> Option<SagaId> {
        self.order.back().map(|(k, _)| k.saga_id())
    }

    pub(crate) fn inc(&mut self) {
        self.live_count = self.live_count.saturating_add(1);
    }

    pub(crate) fn dec(&mut self) {
        self.live_count = self.live_count.saturating_sub(1);
    }

    pub(crate) fn dec_by(&mut self, n: usize) {
        self.live_count = self.live_count.saturating_sub(n);
    }

    pub(crate) fn compact_if_needed(
        &mut self,
        runs: &HashMap<ScopeKey, RunVolatileState>,
        cap: usize,
        queue: EvictionQueue,
    ) {
        let threshold = cap.saturating_mul(4).max(16);
        if self.order.len() > threshold {
            self.order.retain(|(key, generation)| {
                runs.get(key)
                    .is_some_and(|r| r.eviction_slot == Some((queue, *generation)))
            });
        }
    }

    pub(crate) fn push(
        &mut self,
        key: ScopeKey,
        generation: u64,
        queue: EvictionQueue,
        runs: &HashMap<ScopeKey, RunVolatileState>,
        cap: usize,
    ) {
        self.inc();
        self.order.push_back((key, generation));
        self.compact_if_needed(runs, cap, queue);
    }

    pub(crate) fn pop_front(&mut self) -> Option<(ScopeKey, u64)> {
        self.order.pop_front()
    }
}

impl RunVolatileState {
    pub(crate) fn is_quarantined(&self) -> bool {
        self.terminal_latch == Some(crate::ParticipantTerminalKind::Quarantined)
    }

    pub(crate) fn eviction_gen(&self, queue: EvictionQueue) -> Option<u64> {
        self.eviction_slot
            .filter(|(q, _)| *q == queue)
            .map(|(_, g)| g)
    }

    pub(crate) fn take_eviction_queue(&mut self, queue: EvictionQueue) -> bool {
        if matches!(self.eviction_slot, Some((q, _)) if q == queue) {
            self.eviction_slot = None;
            true
        } else {
            false
        }
    }

    pub(crate) fn has_accepted(&self) -> bool {
        self.accepted_step.is_some() || self.accepted_compensation.is_some()
    }

    /// Returns `true` when this run still has accepted work that timeout polling
    /// should evaluate (unresolved accepted forward step or pending compensation).
    pub(crate) fn has_active_accepted_for_polling(&self) -> bool {
        self.accepted_step
            .as_ref()
            .is_some_and(|step| !self.resolved_steps.contains(&step.execution_id))
            || self.accepted_compensation.is_some()
    }

    pub(crate) fn clear_run_tracking(&mut self) {
        self.state = None;
        self.dependency_completions.clear();
        self.dependency_fired = false;
        self.accepted_step = None;
        self.accepted_compensation = None;
        self.in_flight_effect = None;
        self.resolved_steps.clear();
        self.resolved_compensations.clear();
    }

    pub(crate) fn clear_accepted_and_effect(&mut self) {
        self.accepted_step = None;
        self.accepted_compensation = None;
        self.in_flight_effect = None;
    }

    pub(crate) fn record_unpersisted_fence(
        &mut self,
        context: SagaContext,
        reason: Box<str>,
        at_millis: u64,
        escalate_completed: bool,
    ) {
        let started_at = context.saga_started_at_millis;
        if !escalate_completed
            && self
                .unpersisted_quarantine_fences
                .iter()
                .any(|f| f.escalate_completed && f.context.saga_started_at_millis < started_at)
        {
            return;
        }
        match self
            .unpersisted_quarantine_fences
            .binary_search_by_key(&started_at, |f| f.context.saga_started_at_millis)
        {
            Ok(idx) => {
                if escalate_completed {
                    let entry = &mut self.unpersisted_quarantine_fences[idx];
                    entry.escalate_completed = true;
                    entry.reason = reason;
                    entry.at_millis = at_millis;
                }
            }
            Err(idx) => {
                self.unpersisted_quarantine_fences.insert(
                    idx,
                    UnpersistedQuarantineFence {
                        context,
                        reason,
                        at_millis,
                        escalate_completed,
                    },
                );
            }
        }
        if escalate_completed {
            self.unpersisted_quarantine_fences
                .retain(|f| f.context.saga_started_at_millis <= started_at || f.escalate_completed);
        }
    }

    pub(crate) fn earliest_unpersisted_fence(&self) -> Option<&UnpersistedQuarantineFence> {
        self.unpersisted_quarantine_fences.first()
    }

    pub(crate) fn has_unpersisted_fence(&self) -> bool {
        !self.unpersisted_quarantine_fences.is_empty()
    }

    pub(crate) fn clear_speculative_primary_and_promote(&mut self, started_at: u64) -> bool {
        if self
            .unpersisted_quarantine_fences
            .first()
            .is_some_and(|fence| {
                !fence.escalate_completed && fence.context.saga_started_at_millis == started_at
            })
        {
            self.unpersisted_quarantine_fences.remove(0);
            return true;
        }
        false
    }

    pub(crate) fn clear_persisted_fence(
        &mut self,
        started_at: u64,
        analysis: Option<&crate::state_ext::JournalAnalysis<'_>>,
    ) {
        if let Some(pos) = self
            .unpersisted_quarantine_fences
            .iter()
            .position(|fence| fence.context.saga_started_at_millis == started_at)
        {
            self.unpersisted_quarantine_fences.remove(pos);
            self.unpersisted_quarantine_fences.retain(|f| {
                if f.context.saga_started_at_millis < started_at {
                    analysis.is_none_or(|a| !is_completed_speculative(f, a))
                } else {
                    f.escalate_completed && analysis.is_none_or(|a| a.contains(&f.context))
                }
            });
        }
    }

    pub(crate) fn clear_completed_speculative_fence(
        &mut self,
        analysis: &crate::state_ext::JournalAnalysis<'_>,
    ) -> bool {
        let before = self.unpersisted_quarantine_fences.len();
        self.unpersisted_quarantine_fences
            .retain(|f| !is_completed_speculative(f, analysis));
        self.unpersisted_quarantine_fences.len() < before
            && self.unpersisted_quarantine_fences.is_empty()
    }

    pub(crate) fn matches_unpersisted_fence(
        &self,
        started_at: u64,
        previous_tombstone: Option<crate::ParticipantTerminalKind>,
    ) -> bool {
        self.unpersisted_quarantine_fences.iter().any(|f| {
            f.context.saga_started_at_millis == started_at
                && (f.escalate_completed
                    || previous_tombstone != Some(crate::ParticipantTerminalKind::Completed))
        })
    }

    pub(crate) fn is_only_run_marker(&self) -> bool {
        self.state.is_none()
            && self.dependency_completions.is_empty()
            && !self.dependency_fired
            && self.terminal_latch.is_none()
            && !self.has_unpersisted_fence()
            && self.accepted_step.is_none()
            && self.accepted_compensation.is_none()
            && self.in_flight_effect.is_none()
            && self.resolved_steps.is_empty()
            && self.resolved_compensations.is_empty()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.run_started_at_millis.is_none() && self.is_only_run_marker()
    }

    pub(crate) fn is_evictable_orphan(&self) -> bool {
        self.terminal_latch.is_none()
            && self.accepted_step.is_none()
            && self.accepted_compensation.is_none()
            && !matches!(
                self.state,
                Some(
                    SagaStateEntry::Executing(_)
                        | SagaStateEntry::Compensating(_)
                        | SagaStateEntry::Completed(_)
                )
            )
    }

    pub(crate) fn is_evictable_completed(&self) -> bool {
        self.terminal_latch.is_none()
            && self.accepted_step.is_none()
            && self.accepted_compensation.is_none()
            && matches!(self.state, Some(SagaStateEntry::Completed(_)))
    }
}

/// Outcome of [`SagaParticipantSupport::quarantine_support_run`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QuarantinePersistOutcome {
    Quarantined,
    SkippedAlreadyCompleted,
}

/// Options controlling the unified [`SagaParticipantSupport::quarantine_support_run`] path.
pub(crate) struct QuarantinePersistOptions<'a> {
    pub(crate) loaded_entries: Option<&'a [JournalEntry]>,
    pub(crate) loaded_analysis: Option<&'a crate::state_ext::JournalAnalysis<'a>>,
    pub(crate) include_terminal_tombstone: bool,
    pub(crate) resolved_execution_id: Option<&'a StepExecutionId>,
    pub(crate) strict_persistence: bool,
    pub(crate) override_completed: bool,
    pub(crate) log_event_prefix: &'static str,
}

/// Phase tag for correlating cancelled async frames with volatile projections.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AsyncCancelPhase {
    Step,
    Compensation,
    Effect,
    Unspecified,
}

/// Tracked in-flight async execution allowing nested `run_async_phase_quarantined`
/// and `SagaIngress::async_*` frames without overwriting each other's flags.
pub(crate) struct ArmedAsyncExecution {
    key: ScopeKey,
    context: Option<SagaContext>,
    participant_id: Option<Box<str>>,
    phase: AsyncCancelPhase,
    cancelled: Arc<AtomicBool>,
}

/// Drop guard signaling that an async participant step/dispatch/compensation future
/// was cancelled/dropped before completing.
pub(crate) struct InFlightAsyncGuard {
    cancelled: Option<Arc<AtomicBool>>,
}

impl InFlightAsyncGuard {
    pub(crate) fn disarm_and_clear<S: ParticipantStore>(
        &mut self,
        support: &mut SagaParticipantSupport<S>,
    ) {
        if let Some(flag) = self.cancelled.take() {
            support
                .in_flight_async
                .retain(|entry| !Arc::ptr_eq(&entry.cancelled, &flag));
        }
    }
}

impl Drop for InFlightAsyncGuard {
    fn drop(&mut self) {
        if let Some(flag) = self.cancelled.take() {
            flag.store(true, Ordering::Release);
        }
    }
}

type NamespaceKey = (Box<str>, Box<str>);

fn attached_namespace_registry() -> &'static Mutex<HashMap<NamespaceKey, Weak<()>>> {
    static REGISTRY: OnceLock<Mutex<HashMap<NamespaceKey, Weak<()>>>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

pub(crate) fn default_latch_retention_limit() -> usize {
    static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *LIMIT.get_or_init(
        || match std::env::var("SAGA_PARTICIPANT_TERMINAL_LATCH_RETENTION") {
            Ok(raw) => match raw.parse::<usize>() {
                Ok(parsed) if parsed > 0 => parsed,
                _ => 4096,
            },
            Err(_) => 4096,
        },
    )
}

fn is_valid_step_label(s: &str) -> bool {
    !s.is_empty() && s != crate::TERMINAL_RESOLVER_STEP
}

pub(crate) fn normalized_quarantine_event(
    context: &SagaContext,
    step: &str,
    participant_id: &str,
    fallback_step: &str,
    reason: Box<str>,
) -> SagaChoreographyEvent {
    let normalized_step: Box<str> = if is_valid_step_label(step) {
        step.into()
    } else if is_valid_step_label(&context.step_name) {
        context.step_name.clone()
    } else {
        fallback_step.into()
    };
    let mut q_ctx = context.clone();
    if !is_valid_step_label(&q_ctx.step_name) {
        q_ctx.step_name = normalized_step.clone();
    }
    let normalized_participant_id: Box<str> = if is_valid_step_label(participant_id) {
        participant_id.into()
    } else {
        q_ctx.step_name.clone()
    };
    SagaChoreographyEvent::SagaQuarantined {
        context: q_ctx,
        reason,
        step: normalized_step,
        participant_id: normalized_participant_id,
    }
}

/// Embedded choreography capability owned by a saga-enabled participant.
///
/// This groups all choreography plumbing into one field so application actors
/// can own `business_state + saga_support` instead of repeating multiple raw
/// storage fields in every actor.
pub struct SagaParticipantSupport<S>
where
    S: ParticipantStore,
{
    pub(crate) runs: HashMap<ScopeKey, RunVolatileState>,
    pub(crate) terminal_fifo: FifoIndex,
    pub(crate) orphan_fifo: FifoIndex,
    pub(crate) completed_fifo: FifoIndex,
    pub(crate) next_queue_gen: u64,
    pub(crate) active_accepted: HashSet<ScopeKey>,
    /// Tracks every run retaining an `accepted_step` (including steps resolved-for-compensation
    /// whose `compensation_data` must stay queryable via `accepted_workflow_steps()`).
    pub(crate) retained_accepted_steps: HashSet<ScopeKey>,
    pub(crate) latch_retention_limit: usize,
    pub(crate) in_flight_async: Vec<ArmedAsyncExecution>,
    pub(crate) store: S,
    pub(crate) startup_recovery_events: Vec<SagaChoreographyEvent>,
    pub(crate) bus: Option<SagaChoreographyBus>,
    pub(crate) high_water_error: Option<Box<str>>,
    namespace_lease: Option<Arc<()>>,
}

impl<S> SagaParticipantSupport<S>
where
    S: ParticipantStore,
{
    /// Creates a new support instance and fails if the store's durable high-water mark cannot be read or validated.
    pub fn try_new(store: S) -> Result<Self, crate::JournalError> {
        let high_water = store.max_run_start_millis()?;
        SagaContext::observe_durable_high_water_millis(high_water)
            .map_err(|error| crate::JournalError::Storage(error.into()))?;
        Ok(Self {
            runs: HashMap::new(),
            terminal_fifo: FifoIndex::default(),
            orphan_fifo: FifoIndex::default(),
            completed_fifo: FifoIndex::default(),
            next_queue_gen: 0,
            active_accepted: HashSet::new(),
            retained_accepted_steps: HashSet::new(),
            latch_retention_limit: default_latch_retention_limit(),
            in_flight_async: Vec::new(),
            store,
            startup_recovery_events: Vec::new(),
            bus: None,
            high_water_error: None,
            namespace_lease: None,
        })
    }

    /// Creates a new support instance, recording any high-water check failure for subsequent fail-closed admission.
    pub fn new(store: S) -> Self {
        let high_water_error = match store.max_run_start_millis() {
            Ok(high_water) => match SagaContext::observe_durable_high_water_millis(high_water) {
                Ok(()) => None,
                Err(error) => {
                    tracing::error!(
                        target: "core::saga",
                        event = "participant_high_water_ceiling_exceeded",
                        high_water,
                        error
                    );
                    Some(format!("participant high-water check failed: {error}").into())
                }
            },
            Err(error) => {
                tracing::error!(target: "core::saga", event = "participant_high_water_read_failed", %error);
                Some(format!("participant high-water read failed: {error}").into())
            }
        };
        Self {
            runs: HashMap::new(),
            terminal_fifo: FifoIndex::default(),
            orphan_fifo: FifoIndex::default(),
            completed_fifo: FifoIndex::default(),
            next_queue_gen: 0,
            active_accepted: HashSet::new(),
            retained_accepted_steps: HashSet::new(),
            latch_retention_limit: default_latch_retention_limit(),
            in_flight_async: Vec::new(),
            store,
            startup_recovery_events: Vec::new(),
            bus: None,
            high_water_error,
            namespace_lease: None,
        }
    }

    /// Sets the retention limit for non-quarantined terminal and orphan volatile entries (clamped to at least 1).
    #[must_use]
    pub fn with_latch_retention(mut self, limit: usize) -> Self {
        self.latch_retention_limit = limit.max(1);
        self
    }

    /// Returns the retention limit for non-quarantined terminal and orphan volatile entries.
    pub fn latch_retention_limit(&self) -> usize {
        self.latch_retention_limit
    }

    /// Returns a shared reference to the underlying participant store.
    pub fn store(&self) -> &S {
        &self.store
    }

    /// Returns the attached choreography bus, if any.
    pub fn bus(&self) -> Option<&SagaChoreographyBus> {
        self.bus.as_ref()
    }

    /// Returns the startup durable high-water check error, if one occurred.
    pub fn high_water_error(&self) -> Option<&str> {
        self.high_water_error.as_deref()
    }

    /// Clears all volatile in-memory run tracking, queues, and active accepted indexes.
    pub fn clear_volatile_state(&mut self) {
        self.runs.clear();
        self.terminal_fifo.clear();
        self.orphan_fifo.clear();
        self.completed_fifo.clear();
        self.next_queue_gen = 0;
        self.active_accepted.clear();
        self.retained_accepted_steps.clear();
        self.in_flight_async.clear();
    }

    /// Clears per-run in-memory tracking for one `(saga_type, saga_id)`.
    pub(crate) fn clear_in_memory_saga_run_tracking_for_type(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
    ) {
        let dropped_completed = if let Some(run) = self.run_state_mut(saga_type, saga_id) {
            run.clear_run_tracking();
            run.take_eviction_queue(EvictionQueue::Completed)
        } else {
            false
        };
        if dropped_completed {
            self.completed_fifo.dec();
        }
        self.sync_active_accepted(saga_type, saga_id);
        self.maybe_remove_if_empty(saga_type, saga_id);
    }

    /// Records the start timestamp in memory for one `(saga_type, saga_id)` run.
    pub(crate) fn record_saga_run_start_for_type(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
        started_at_millis: u64,
    ) {
        self.ensure_run_state(saga_type, saga_id)
            .run_started_at_millis = Some(started_at_millis);
        self.track_orphan_candidate(saga_type, saga_id);
    }

    fn bump_queue_gen(&mut self) -> u64 {
        self.next_queue_gen = self.next_queue_gen.wrapping_add(1);
        self.next_queue_gen
    }

    pub(crate) fn sync_active_accepted(&mut self, saga_type: &str, saga_id: SagaId) {
        let lookup: (&str, SagaId) = (saga_type, saga_id);
        let run = self.runs.get(&lookup as &dyn ScopeKeyRef);
        let has_polling = run.is_some_and(RunVolatileState::has_active_accepted_for_polling);
        let has_retained_step = run.is_some_and(|r| r.accepted_step.is_some());
        if has_polling {
            if !self.active_accepted.contains(&lookup as &dyn ScopeKeyRef) {
                self.active_accepted
                    .insert(ScopeKey::new(saga_type, saga_id));
            }
        } else {
            self.active_accepted.remove(&lookup as &dyn ScopeKeyRef);
        }
        if has_retained_step {
            if !self
                .retained_accepted_steps
                .contains(&lookup as &dyn ScopeKeyRef)
            {
                self.retained_accepted_steps
                    .insert(ScopeKey::new(saga_type, saga_id));
            }
        } else {
            self.retained_accepted_steps
                .remove(&lookup as &dyn ScopeKeyRef);
        }
    }

    pub(crate) fn set_accepted_step(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
        step: AcceptedWorkflowStep,
    ) {
        self.ensure_run_state(saga_type, saga_id).accepted_step = Some(step);
        self.sync_active_accepted(saga_type, saga_id);
    }

    pub(crate) fn clear_accepted_step(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Option<AcceptedWorkflowStep> {
        let taken = self
            .run_state_mut(saga_type, saga_id)
            .and_then(|run| run.accepted_step.take());
        if taken.is_some() {
            self.sync_active_accepted(saga_type, saga_id);
        }
        taken
    }

    pub(crate) fn set_accepted_compensation(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
        compensation: AcceptedWorkflowCompensation,
    ) {
        self.ensure_run_state(saga_type, saga_id)
            .accepted_compensation = Some(compensation);
        self.sync_active_accepted(saga_type, saga_id);
    }

    pub(crate) fn clear_accepted_compensation(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Option<AcceptedWorkflowCompensation> {
        let taken = self
            .run_state_mut(saga_type, saga_id)
            .and_then(|run| run.accepted_compensation.take());
        if taken.is_some() {
            self.sync_active_accepted(saga_type, saga_id);
        }
        taken
    }

    #[cfg(test)]
    pub(crate) fn arm_async_in_flight(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> InFlightAsyncGuard {
        self.arm_async_in_flight_inner(
            ScopeKey::new(saga_type, saga_id),
            None,
            None,
            AsyncCancelPhase::Unspecified,
        )
    }

    #[cfg(test)]
    pub(crate) fn arm_async_in_flight_with_context(
        &mut self,
        context: &SagaContext,
        participant_id: Option<Box<str>>,
    ) -> InFlightAsyncGuard {
        self.arm_async_in_flight_with_phase(context, participant_id, AsyncCancelPhase::Unspecified)
    }

    pub(crate) fn arm_async_in_flight_with_phase(
        &mut self,
        context: &SagaContext,
        participant_id: Option<Box<str>>,
        phase: AsyncCancelPhase,
    ) -> InFlightAsyncGuard {
        self.arm_async_in_flight_inner(
            ScopeKey::new(&context.saga_type, context.saga_id),
            Some(context.clone()),
            participant_id,
            phase,
        )
    }

    fn arm_async_in_flight_inner(
        &mut self,
        key: ScopeKey,
        context: Option<SagaContext>,
        participant_id: Option<Box<str>>,
        phase: AsyncCancelPhase,
    ) -> InFlightAsyncGuard {
        self.reconcile_cancelled_async();
        let flag = Arc::new(AtomicBool::new(false));
        self.in_flight_async.push(ArmedAsyncExecution {
            key,
            context,
            participant_id,
            phase,
            cancelled: Arc::clone(&flag),
        });
        InFlightAsyncGuard {
            cancelled: Some(flag),
        }
    }

    fn is_cancelled_in_flight(&self, saga_type: &str, saga_id: SagaId) -> bool {
        self.is_cancelled_in_flight_for(saga_type, saga_id, None, None)
    }

    fn is_cancelled_in_flight_for(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        target_started_at: Option<u64>,
        target_phase: Option<AsyncCancelPhase>,
    ) -> bool {
        self.in_flight_async.iter().any(|entry| {
            if entry.key.saga_id() != saga_id
                || entry.key.saga_type() != saga_type
                || !entry.cancelled.load(Ordering::Acquire)
            {
                return false;
            }
            if let (Some(target_ts), Some(ctx)) = (target_started_at, entry.context.as_ref())
                && ctx.saga_started_at_millis != target_ts
            {
                return false;
            }
            if let Some(target_p) = target_phase
                && entry.phase != AsyncCancelPhase::Unspecified
                && entry.phase != target_p
            {
                return false;
            }
            true
        })
    }

    /// Reconciles any async participant step, dispatch, or compensation futures
    /// that were dropped while suspended. Never clears durably accepted work;
    /// durably quarantines and emits `SagaQuarantined` when an effect dispatch
    /// or unresolved durable intent/undo/result was interrupted.
    pub(crate) fn reconcile_cancelled_async(&mut self) {
        let mut cancelled = Vec::new();
        let mut idx = 0;
        while idx < self.in_flight_async.len() {
            if self.in_flight_async[idx].cancelled.load(Ordering::Acquire) {
                cancelled.push(self.in_flight_async.swap_remove(idx));
            } else {
                idx += 1;
            }
        }
        if cancelled.is_empty() {
            return;
        }
        for entry in cancelled {
            let key = entry.key;
            let saga_type = key.saga_type();
            let saga_id = key.saga_id();
            let lookup: (&str, SagaId) = (saga_type, saga_id);
            let (
                cancelled_effect,
                already_closed,
                has_accepted,
                has_pending_accepted,
                accepted_ctx,
            ) = match self.runs.get_mut(&lookup as &dyn ScopeKeyRef) {
                Some(run) => {
                    let cancelled_effect = run.in_flight_effect.take();
                    let already_closed = run.terminal_latch.is_some();
                    let has_accepted = run.has_accepted();
                    let has_pending_accepted = run.has_active_accepted_for_polling();
                    let accepted_ctx = run
                        .accepted_step
                        .as_ref()
                        .map(|a| (a.context.clone(), a.participant_id.clone()))
                        .or_else(|| {
                            run.accepted_compensation
                                .as_ref()
                                .map(|a| (a.context.clone(), a.participant_id.clone()))
                        });
                    (
                        cancelled_effect,
                        already_closed,
                        has_accepted,
                        has_pending_accepted,
                        accepted_ctx,
                    )
                }
                None if entry.context.is_some() => (None, false, false, false, None),
                None => continue,
            };
            if let Some(effect) = cancelled_effect.as_deref() {
                tracing::warn!(
                    target: "core::saga",
                    event = "async_effect_dispatch_cancelled",
                    saga_id = saga_id.get(),
                    saga_type,
                    effect = %effect
                );
            }

            if !already_closed {
                struct PendingCancelQuarantine {
                    context: SagaContext,
                    participant_id: Box<str>,
                    reason: Box<str>,
                    loaded_entries: Option<Vec<JournalEntry>>,
                }
                let mut quarantine_target: Option<PendingCancelQuarantine> = None;
                let has_effect = cancelled_effect.is_some();
                let should_check_store = has_effect || !has_pending_accepted;
                if should_check_store
                    && let Ok(entries) = self.store.read_for_saga_type(saga_type, saga_id)
                {
                    let target_ctx = entry
                        .context
                        .clone()
                        .or_else(|| accepted_ctx.as_ref().map(|(c, _)| c.clone()))
                        .or_else(|| {
                            entries.iter().rev().find_map(|e| match &e.event {
                                crate::ParticipantEvent::ParticipantForwardOutcomeRecorded {
                                    outcome,
                                } => Some(outcome.context.clone()),
                                crate::ParticipantEvent::AcceptedStepRecorded {
                                    context, ..
                                }
                                | crate::ParticipantEvent::AcceptedCompensationRecorded {
                                    context,
                                    ..
                                }
                                | crate::ParticipantEvent::CompensationRequestRecorded {
                                    context,
                                    ..
                                } => Some(context.clone()),
                                _ => None,
                            })
                        });
                    if let Some(ctx) = target_ctx {
                        let analysis = crate::state_ext::analyze_entries(&entries, Some(&ctx));
                        let ev = &analysis.evidence;
                        let unconfirmed_result =
                            ev.forward_result_recorded && ev.forward_outcome.is_none();
                        let ambiguous_durable =
                            ev.forward_intent_open || ev.undo_intent_open || unconfirmed_result;
                        let already_completed = analysis.tombstone_of(&ctx).map(|(k, _)| k)
                            == Some(crate::ParticipantTerminalKind::Completed)
                            && analysis.terminal_of(&ctx).map(|(k, _)| k)
                                != Some(crate::ParticipantTerminalKind::Quarantined);
                        if has_effect || (!already_completed && ambiguous_durable) {
                            let reason: Box<str> = if let Some(effect) = cancelled_effect.as_deref()
                            {
                                format!("async effect dispatch '{effect}' cancelled mid-flight")
                                    .into()
                            } else if ev.undo_intent_open {
                                "async compensation cancelled with open durable undo intent".into()
                            } else if unconfirmed_result {
                                "async execution cancelled with unconfirmed durable result".into()
                            } else {
                                "async execution cancelled with open durable forward intent".into()
                            };
                            let pid = entry
                                .participant_id
                                .clone()
                                .or_else(|| accepted_ctx.as_ref().map(|(_, p)| p.clone()))
                                .unwrap_or_else(|| ctx.step_name.clone());
                            quarantine_target = Some(PendingCancelQuarantine {
                                context: ctx,
                                participant_id: pid,
                                reason,
                                loaded_entries: Some(entries),
                            });
                        }
                    }
                } else if should_check_store && let Some(ctx) = entry.context.clone() {
                    let reason: Box<str> = if has_effect {
                        format!(
                            "async effect dispatch '{}' cancelled mid-flight",
                            cancelled_effect.as_deref().unwrap_or_default()
                        )
                        .into()
                    } else {
                        "async execution cancelled and journal could not be read to verify durable intent"
                            .into()
                    };
                    let pid = entry
                        .participant_id
                        .clone()
                        .unwrap_or_else(|| ctx.step_name.clone());
                    quarantine_target = Some(PendingCancelQuarantine {
                        context: ctx,
                        participant_id: pid,
                        reason,
                        loaded_entries: None,
                    });
                }

                if let Some(PendingCancelQuarantine {
                    context: q_ctx,
                    participant_id,
                    reason,
                    loaded_entries,
                }) = quarantine_target
                {
                    let now = SagaContext::now_millis();
                    let outcome = self.quarantine_support_run(
                        &q_ctx,
                        &reason,
                        now,
                        QuarantinePersistOptions {
                            loaded_entries: loaded_entries.as_deref(),
                            loaded_analysis: None,
                            include_terminal_tombstone: true,
                            resolved_execution_id: None,
                            strict_persistence: false,
                            override_completed: has_effect,
                            log_event_prefix: "async_cancel_quarantine",
                        },
                    );
                    if !matches!(
                        outcome,
                        Ok(QuarantinePersistOutcome::SkippedAlreadyCompleted)
                    ) {
                        if let Some(bus) = &self.bus {
                            let fallback = if is_valid_step_label(&participant_id) {
                                participant_id.as_ref()
                            } else {
                                "async_cancelled"
                            };
                            let event = normalized_quarantine_event(
                                &q_ctx,
                                &q_ctx.step_name,
                                &participant_id,
                                fallback,
                                reason,
                            );
                            match bus.publish_strict(event) {
                                Ok(stats) => self.mark_quarantine_published_if_delivered(
                                    &q_ctx,
                                    stats.delivered,
                                ),
                                Err(err) => {
                                    tracing::error!(
                                        target: "core::saga",
                                        event = "async_cancel_quarantine_publish_failed",
                                        saga_id = q_ctx.saga_id.get(),
                                        error = ?err
                                    );
                                }
                            }
                        }
                        continue;
                    }
                }
            }

            let (is_empty, dropped_completed) =
                if let Some(run) = self.runs.get_mut(&lookup as &dyn ScopeKeyRef) {
                    let mut dropped_completed = false;
                    if run.terminal_latch.is_none() && !has_accepted {
                        run.state = None;
                        run.dependency_fired = false;
                        run.dependency_completions.clear();
                        dropped_completed = run.take_eviction_queue(EvictionQueue::Completed);
                    }
                    (run.is_empty(), dropped_completed)
                } else {
                    continue;
                };
            if dropped_completed {
                self.completed_fifo.dec();
            }
            if is_empty {
                let _ = self.remove_run_state(saga_type, saga_id);
            } else {
                self.track_orphan_candidate(saga_type, saga_id);
            }
        }
    }

    pub(crate) fn run_state(&self, saga_type: &str, saga_id: SagaId) -> Option<&RunVolatileState> {
        let lookup: (&str, SagaId) = (saga_type, saga_id);
        self.runs.get(&lookup as &dyn ScopeKeyRef)
    }

    pub(crate) fn run_state_mut(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Option<&mut RunVolatileState> {
        let lookup: (&str, SagaId) = (saga_type, saga_id);
        self.runs.get_mut(&lookup as &dyn ScopeKeyRef)
    }

    pub(crate) fn ensure_run_state(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> &mut RunVolatileState {
        let lookup: (&str, SagaId) = (saga_type, saga_id);
        if !self.runs.contains_key(&lookup as &dyn ScopeKeyRef) {
            let key = ScopeKey::new(saga_type, saga_id);
            self.runs.insert(key, RunVolatileState::default());
        }
        self.runs
            .get_mut(&lookup as &dyn ScopeKeyRef)
            .expect("run state just inserted")
    }

    pub(crate) fn remove_run_state(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Option<RunVolatileState> {
        let lookup: (&str, SagaId) = (saga_type, saga_id);
        let removed = self.runs.remove(&lookup as &dyn ScopeKeyRef);
        if let Some(entry) = removed.as_ref() {
            self.dec_eviction_slot(entry.eviction_slot);
            if entry.has_accepted() {
                self.active_accepted.remove(&lookup as &dyn ScopeKeyRef);
                self.retained_accepted_steps
                    .remove(&lookup as &dyn ScopeKeyRef);
            }
        }
        removed
    }

    pub(crate) fn maybe_remove_if_empty(&mut self, saga_type: &str, saga_id: SagaId) -> bool {
        let empty = self
            .run_state(saga_type, saga_id)
            .is_some_and(RunVolatileState::is_empty);
        if empty {
            let _ = self.remove_run_state(saga_type, saga_id);
            return true;
        }
        false
    }

    fn fifo_mut(&mut self, queue: EvictionQueue) -> &mut FifoIndex {
        match queue {
            EvictionQueue::Terminal => &mut self.terminal_fifo,
            EvictionQueue::Orphan => &mut self.orphan_fifo,
            EvictionQueue::Completed => &mut self.completed_fifo,
        }
    }

    fn dec_eviction_slot(&mut self, slot: Option<(EvictionQueue, u64)>) {
        if let Some((queue, _)) = slot {
            self.fifo_mut(queue).dec();
        }
    }

    fn enqueue_eviction(&mut self, saga_type: &str, saga_id: SagaId, queue: EvictionQueue) {
        let key = ScopeKey::new(saga_type, saga_id);
        let generation = self.bump_queue_gen();
        let prior = {
            let Some(run) = self.runs.get_mut(&key) else {
                return;
            };
            run.eviction_slot.replace((queue, generation))
        };
        self.dec_eviction_slot(prior);
        let cap = self.latch_retention_limit;
        let runs = &self.runs;
        let fifo = match queue {
            EvictionQueue::Terminal => &mut self.terminal_fifo,
            EvictionQueue::Orphan => &mut self.orphan_fifo,
            EvictionQueue::Completed => &mut self.completed_fifo,
        };
        fifo.push(key, generation, queue, runs, cap);
    }

    pub(crate) fn evict_excess(&mut self, queue: EvictionQueue) {
        let cap = self.latch_retention_limit;
        loop {
            let (candidate, generation) = {
                let fifo = self.fifo_mut(queue);
                if fifo.live_count <= cap {
                    break;
                }
                let Some(item) = fifo.pop_front() else {
                    fifo.live_count = 0;
                    break;
                };
                item
            };
            let should_remove = {
                let Some(run) = self.runs.get_mut(&candidate) else {
                    continue;
                };
                if run.eviction_slot != Some((queue, generation)) {
                    continue;
                }
                run.eviction_slot = None;
                match queue {
                    EvictionQueue::Orphan => run.is_evictable_orphan(),
                    EvictionQueue::Completed => run.is_evictable_completed(),
                    EvictionQueue::Terminal => !run.is_quarantined(),
                }
            };
            self.fifo_mut(queue).dec();
            if should_remove {
                let _ = self.remove_run_state(candidate.saga_type(), candidate.saga_id());
            }
        }
    }

    pub(crate) fn track_orphan_candidate(&mut self, saga_type: &str, saga_id: SagaId) {
        let needs_push = self.run_state(saga_type, saga_id).is_some_and(|run| {
            run.is_evictable_orphan() && run.eviction_gen(EvictionQueue::Orphan).is_none()
        });
        if needs_push {
            self.enqueue_eviction(saga_type, saga_id, EvictionQueue::Orphan);
        }
        self.evict_excess(EvictionQueue::Orphan);
    }

    pub(crate) fn track_completed_candidate(&mut self, saga_type: &str, saga_id: SagaId) {
        let needs_push = self.run_state(saga_type, saga_id).is_some_and(|run| {
            run.is_evictable_completed() && run.eviction_gen(EvictionQueue::Completed).is_none()
        });
        if needs_push {
            self.enqueue_eviction(saga_type, saga_id, EvictionQueue::Completed);
        }
        self.evict_excess(EvictionQueue::Completed);
    }

    pub(crate) fn latch_terminal_scope(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
        outcome: crate::ParticipantTerminalKind,
    ) {
        let is_quarantined = outcome == crate::ParticipantTerminalKind::Quarantined;
        let need_terminal_push;
        let mut dropped_slot = None;
        {
            let run = self.ensure_run_state(saga_type, saga_id);
            let already_quarantined = run.is_quarantined();
            run.clear_accepted_and_effect();
            if is_quarantined {
                run.terminal_latch = Some(crate::ParticipantTerminalKind::Quarantined);
                dropped_slot = run.eviction_slot.take();
                if matches!(run.state, Some(SagaStateEntry::Completed(_)))
                    && let Some(entry) = run.state.take()
                {
                    run.state = Some(SagaStateEntry::Quarantined(
                        entry.into_quarantined("quarantined".into(), SagaContext::now_millis()),
                    ));
                }
                run.dependency_completions.clear();
                need_terminal_push = false;
            } else if already_quarantined {
                dropped_slot = run.eviction_slot.take();
                need_terminal_push = false;
            } else {
                run.terminal_latch = Some(outcome);
                need_terminal_push =
                    !matches!(run.eviction_slot, Some((EvictionQueue::Terminal, _)));
            }
        }
        self.sync_active_accepted(saga_type, saga_id);
        self.dec_eviction_slot(dropped_slot);
        if need_terminal_push {
            self.enqueue_eviction(saga_type, saga_id, EvictionQueue::Terminal);
            self.evict_excess(EvictionQueue::Terminal);
        }
    }

    /// Unified volatile quarantine transition shared by `quarantine_support_run`,
    /// `retain_terminal_from_analysis_strict`, `hydrate_recovered_run`, and fallback
    /// ambiguous-compensation handling.
    pub(crate) fn apply_volatile_quarantine(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
        reason: &str,
        at_millis: u64,
        run_started_at_millis: Option<u64>,
        resolved_execution_id: Option<&StepExecutionId>,
    ) {
        let existing_started = self
            .run_state(saga_type, saga_id)
            .and_then(|run| run.run_started_at_millis);
        let run = self.ensure_run_state(saga_type, saga_id);
        let (is_newer, is_older) = match (existing_started, run_started_at_millis) {
            (Some(existing), Some(target)) => (existing < target, existing > target),
            _ => (false, false),
        };
        if is_newer {
            run.resolved_steps.clear();
            run.resolved_compensations.clear();
            run.dependency_completions.clear();
            run.dependency_fired = false;
        }
        if let Some(exec_id) = resolved_execution_id
            && !is_older
        {
            run.resolved_steps.insert(exec_id.clone());
        }
        run.clear_accepted_and_effect();
        if let Some(entry) = run.state.take() {
            run.state = Some(SagaStateEntry::Quarantined(
                entry.into_quarantined(reason.into(), at_millis),
            ));
        }
        if let Some(target_started) = run_started_at_millis
            && !is_older
        {
            run.run_started_at_millis = Some(target_started);
        }
        self.latch_terminal_scope(
            saga_type,
            saga_id,
            crate::ParticipantTerminalKind::Quarantined,
        );
    }

    /// Latches volatile quarantine and records an unpersisted quarantine fence (PB-10).
    pub(crate) fn latch_unpersisted_quarantine(
        &mut self,
        context: &SagaContext,
        reason: &str,
        at_millis: u64,
        escalate_completed: bool,
        resolved_execution_id: Option<&StepExecutionId>,
    ) {
        self.apply_volatile_quarantine(
            &context.saga_type,
            context.saga_id,
            reason,
            at_millis,
            Some(context.saga_started_at_millis),
            resolved_execution_id,
        );
        if let Some(run) = self.run_state_mut(&context.saga_type, context.saga_id) {
            run.record_unpersisted_fence(
                context.clone(),
                reason.into(),
                at_millis,
                escalate_completed,
            );
        }
    }

    /// Unified volatile terminal finalization for `retain_terminal_from_analysis_strict`.
    pub(crate) fn finalize_volatile_terminal(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
        started_at_millis: u64,
        outcome: crate::ParticipantTerminalKind,
        reason: &str,
        at_millis: u64,
    ) {
        if outcome == crate::ParticipantTerminalKind::Quarantined {
            self.apply_volatile_quarantine(
                saga_type,
                saga_id,
                reason,
                at_millis,
                Some(started_at_millis),
                None,
            );
        } else {
            if let Some(existing_started) = self
                .run_state(saga_type, saga_id)
                .and_then(|run| run.run_started_at_millis)
                && existing_started > started_at_millis
            {
                return;
            }
            {
                let run = self.ensure_run_state(saga_type, saga_id);
                run.run_started_at_millis = Some(started_at_millis);
                if !run.is_quarantined() {
                    // A settled run is no longer active; its resolved steps stay for dedup.
                    run.state = None;
                }
            }
            self.latch_terminal_scope(saga_type, saga_id, outcome);
        }
    }

    pub(crate) fn unlatch_terminal_scope(&mut self, saga_type: &str, saga_id: SagaId) {
        let mut dropped_terminal = false;
        if let Some(run) = self.run_state_mut(saga_type, saga_id) {
            if run.has_unpersisted_fence() {
                // PB-10: Never clear a volatile quarantine that failed durable persistence.
                return;
            }
            run.terminal_latch = None;
            dropped_terminal = run.take_eviction_queue(EvictionQueue::Terminal);
        }
        if dropped_terminal {
            self.terminal_fifo.dec();
        }
        if !self.maybe_remove_if_empty(saga_type, saga_id) {
            self.track_orphan_candidate(saga_type, saga_id);
        }
    }

    pub(crate) fn has_unpersisted_quarantine_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> bool {
        self.run_state(saga_type, saga_id)
            .is_some_and(RunVolatileState::has_unpersisted_fence)
    }

    /// Evaluates whether an active unpersisted volatile quarantine fence blocks
    /// admission for `context`. A non-authoritative speculative fence is ignored
    /// only when the journal confirms that run is durably `Completed` and not
    /// quarantined. Exact-run active fences take precedence over earlier active
    /// fences so an authoritative secondary fence on `context` reports
    /// `TerminalReplay { Quarantined }`.
    pub(crate) fn unpersisted_fence_admission(
        &self,
        context: &SagaContext,
        analysis: &crate::state_ext::JournalAnalysis<'_>,
    ) -> Option<crate::state_ext::ParticipantAdmission> {
        let run = self.run_state(&context.saga_type, context.saga_id)?;
        let mut active = run
            .unpersisted_quarantine_fences
            .iter()
            .filter(|f| !is_completed_speculative(f, analysis));
        let earliest = active.next()?;
        if earliest.context.saga_started_at_millis == context.saga_started_at_millis
            || active.any(|f| f.context.saga_started_at_millis == context.saga_started_at_millis)
        {
            return Some(crate::state_ext::ParticipantAdmission::TerminalReplay {
                outcome: crate::ParticipantTerminalKind::Quarantined,
            });
        }
        match context
            .saga_started_at_millis
            .cmp(&earliest.context.saga_started_at_millis)
        {
            std::cmp::Ordering::Greater => {
                Some(crate::state_ext::ParticipantAdmission::QuarantinedReuse {
                    quarantined_started_at_millis: earliest.context.saga_started_at_millis,
                    reason: earliest.reason.clone(),
                })
            }
            std::cmp::Ordering::Less => Some(crate::state_ext::ParticipantAdmission::StaleRun {
                latest_started_at_millis: earliest.context.saga_started_at_millis,
            }),
            std::cmp::Ordering::Equal => unreachable!("exact match checked above"),
        }
    }

    /// Retries persisting an unpersisted volatile quarantine fence (PB-10).
    pub(crate) fn retry_unpersisted_quarantine_fence(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Result<RetryQuarantineFenceOutcome, JournalError> {
        let mut saw_pending = false;
        let mut first_persisted: Option<u64> = None;
        loop {
            let Some(fence) = self
                .run_state(saga_type, saga_id)
                .and_then(RunVolatileState::earliest_unpersisted_fence)
                .cloned()
            else {
                return Ok(if let Some(ts) = first_persisted {
                    RetryQuarantineFenceOutcome::PersistedQuarantine(ts)
                } else if saw_pending {
                    RetryQuarantineFenceOutcome::ClearedAlreadyCompleted
                } else {
                    RetryQuarantineFenceOutcome::NonePending
                });
            };
            saw_pending = true;
            let cleared_already_completed = self.quarantine_support_run_inner(
                &fence.context,
                &fence.reason,
                fence.at_millis,
                QuarantinePersistOptions {
                    loaded_entries: None,
                    loaded_analysis: None,
                    include_terminal_tombstone: true,
                    resolved_execution_id: None,
                    strict_persistence: true,
                    override_completed: fence.escalate_completed,
                    log_event_prefix: "unpersisted_quarantine_retry",
                },
            )?;
            if !cleared_already_completed && first_persisted.is_none() {
                first_persisted = Some(fence.context.saga_started_at_millis);
            }
        }
    }

    /// Evicts a volatile quarantined run entry after operator reconciliation.
    /// Returns `true` only when a quarantined entry was removed; active and
    /// ordinary-terminal entries are left untouched.
    pub fn evict_reconciled_quarantine(&mut self, saga_type: &str, saga_id: SagaId) -> bool {
        let is_quarantined = self
            .run_state(saga_type, saga_id)
            .is_some_and(RunVolatileState::is_quarantined);
        if !is_quarantined {
            return false;
        }
        self.remove_run_state(saga_type, saga_id).is_some()
    }

    /// Unified durable quarantine persist-and-latch primitive shared by helpers,
    /// panic quarantine, accepted metadata failure, timeout quarantine, and late
    /// completion quarantine. Enforces coherent cross-run fencing (PB-04.4).
    pub(crate) fn quarantine_support_run(
        &mut self,
        context: &SagaContext,
        reason: &str,
        at_millis: u64,
        opts: QuarantinePersistOptions<'_>,
    ) -> Result<QuarantinePersistOutcome, JournalError> {
        self.quarantine_support_run_inner(context, reason, at_millis, opts)
            .map(|skipped_already_completed| {
                if skipped_already_completed {
                    QuarantinePersistOutcome::SkippedAlreadyCompleted
                } else {
                    QuarantinePersistOutcome::Quarantined
                }
            })
    }

    fn quarantine_support_run_inner(
        &mut self,
        context: &SagaContext,
        reason: &str,
        at_millis: u64,
        opts: QuarantinePersistOptions<'_>,
    ) -> Result<bool, JournalError> {
        let mut persist_failed = false;
        let fetched = if opts.loaded_analysis.is_none() && opts.loaded_entries.is_none() {
            match self
                .store
                .read_for_saga_type(&context.saga_type, context.saga_id)
            {
                Ok(entries) => Some(entries),
                Err(error) => {
                    if opts.strict_persistence {
                        return Err(error);
                    }
                    persist_failed = true;
                    tracing::error!(
                        target: "core::saga",
                        event = %format!("{}_read_failed", opts.log_event_prefix),
                        saga_id = context.saga_id.get(),
                        error = %error
                    );
                    None
                }
            }
        } else {
            None
        };
        let current_started = self
            .run_state(&context.saga_type, context.saga_id)
            .and_then(|run| run.run_started_at_millis)
            .unwrap_or(context.saga_started_at_millis);
        let extract_state = |a: &crate::state_ext::JournalAnalysis<'_>| {
            let q = a.terminal_of(context).map(|(k, _)| k)
                == Some(crate::ParticipantTerminalKind::Quarantined);
            let completed = a.tombstone_of(context).map(|(k, _)| k)
                == Some(crate::ParticipantTerminalKind::Completed);
            let any_q = a.runs.iter().any(|r| {
                r.saga_type == context.saga_type.as_ref()
                    && r.effective_terminal().map(|(k, _)| k)
                        == Some(crate::ParticipantTerminalKind::Quarantined)
            });
            let restore_terminal = a
                .runs
                .iter()
                .find(|r| {
                    r.saga_type == context.saga_type.as_ref() && r.started_at == current_started
                })
                .and_then(|r| r.effective_terminal())
                .map(|(k, _)| (current_started, k));
            (q, completed, any_q, restore_terminal)
        };
        let local_analysis = if opts.loaded_analysis.is_none() {
            opts.loaded_entries
                .or(fetched.as_deref())
                .map(|entries| crate::state_ext::analyze_entries(entries, Some(context)))
        } else {
            None
        };
        let active_analysis = opts.loaded_analysis.or(local_analysis.as_ref());
        let (
            target_already_quarantined,
            target_is_completed,
            any_durably_quarantined,
            restore_terminal,
        ) = active_analysis
            .map(extract_state)
            .unwrap_or((false, false, false, None));
        let batch = crate::helpers::build_quarantine_batch_from_analysis(
            active_analysis,
            context,
            reason,
            at_millis,
            opts.include_terminal_tombstone,
            opts.override_completed,
        );
        if target_is_completed && !target_already_quarantined && !opts.override_completed {
            let mut needs_refinalize = false;
            let mut needs_active_completed_cleanup = false;
            if let Some(run) = self.run_state_mut(&context.saga_type, context.saga_id) {
                run.clear_speculative_primary_and_promote(context.saga_started_at_millis);
                if run.is_quarantined() && !any_durably_quarantined && !run.has_unpersisted_fence()
                {
                    needs_refinalize = true;
                } else if !run.is_quarantined()
                    && !any_durably_quarantined
                    && !run.has_unpersisted_fence()
                    && run
                        .run_started_at_millis
                        .is_none_or(|s| s == context.saga_started_at_millis)
                    && (run.terminal_latch != Some(crate::ParticipantTerminalKind::Completed)
                        || run.state.is_some())
                {
                    needs_active_completed_cleanup = true;
                }
            }
            if needs_refinalize {
                self.unlatch_terminal_scope(&context.saga_type, context.saga_id);
                if let Some(run) = self.run_state_mut(&context.saga_type, context.saga_id)
                    && matches!(run.state, Some(SagaStateEntry::Quarantined(_)))
                {
                    run.state = None;
                }
                if let Some((restore_started_at, restore_outcome)) = restore_terminal {
                    self.finalize_volatile_terminal(
                        &context.saga_type,
                        context.saga_id,
                        restore_started_at,
                        restore_outcome,
                        reason,
                        at_millis,
                    );
                }
            } else if needs_active_completed_cleanup {
                self.clear_in_memory_saga_run_tracking_for_type(
                    &context.saga_type,
                    context.saga_id,
                );
                self.finalize_volatile_terminal(
                    &context.saga_type,
                    context.saga_id,
                    context.saga_started_at_millis,
                    crate::ParticipantTerminalKind::Completed,
                    reason,
                    at_millis,
                );
            }
            return Ok(true);
        }
        let batch_non_empty = !batch.is_empty();
        if !persist_failed
            && batch_non_empty
            && let Err(error) = self.store.append_batch_for_run(context, batch)
        {
            if opts.strict_persistence {
                return Err(error);
            }
            persist_failed = true;
            tracing::error!(
                target: "core::saga",
                event = %format!("{}_persistence_failed", opts.log_event_prefix),
                saga_id = context.saga_id.get(),
                reason = %reason,
                error = %error
            );
        }

        // Cross-run coherent volatile quarantine (PB-04.4).
        if persist_failed {
            self.latch_unpersisted_quarantine(
                context,
                reason,
                at_millis,
                opts.override_completed,
                opts.resolved_execution_id,
            );
        } else {
            self.apply_volatile_quarantine(
                &context.saga_type,
                context.saga_id,
                reason,
                at_millis,
                Some(context.saga_started_at_millis),
                opts.resolved_execution_id,
            );
            if let Some(run) = self.run_state_mut(&context.saga_type, context.saga_id)
                && (fetched.is_some()
                    || opts.loaded_entries.is_some()
                    || opts.loaded_analysis.is_some())
                && (batch_non_empty || target_already_quarantined)
            {
                run.clear_persisted_fence(
                    context.saga_started_at_millis,
                    opts.loaded_analysis.or(local_analysis.as_ref()),
                );
            }
        }
        Ok(false)
    }

    pub(crate) fn mark_quarantine_published_if_delivered(
        &self,
        context: &SagaContext,
        delivered: u32,
    ) {
        // Managed fanout can return while resolver ingress is still buffered.
        if delivered > 0
            && self
                .bus
                .as_ref()
                .is_some_and(|bus| !bus.has_resolver_authority(&context.saga_type))
            && let Err(err) = self
                .store
                .mark_processed_for_run(context, crate::durability::PANIC_QUARANTINE_PUBLISH_KEY)
        {
            tracing::error!(
                target: "core::saga",
                event = "quarantine_publish_dedupe_mark_failed",
                saga_id = context.saga_id.get(),
                error = %err
            );
        }
    }

    /// Returns the volatile state entry for `(saga_type, saga_id)`, unless its in-flight async call was cancelled.
    pub fn saga_state_for_type(&self, saga_type: &str, saga_id: SagaId) -> Option<&SagaStateEntry> {
        if self.is_cancelled_in_flight(saga_type, saga_id) {
            return None;
        }
        self.run_state(saga_type, saga_id)
            .and_then(|run| run.state.as_ref())
    }

    /// Returns the count of volatile runs with a non-cancelled state entry.
    pub fn saga_state_count(&self) -> usize {
        self.runs
            .iter()
            .filter(|(key, run)| {
                run.state.is_some() && !self.is_cancelled_in_flight(key.saga_type(), key.saga_id())
            })
            .count()
    }

    /// Returns the active accepted forward step for `(saga_type, saga_id)`, unless its in-flight async call was cancelled.
    ///
    /// Preserves resolved-for-compensation records so callers can still inspect
    /// `compensation_data`; use [`Self::accepted_workflow_steps`] to iterate only
    /// unresolved steps eligible for timeout polling.
    pub fn accepted_step_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Option<&AcceptedWorkflowStep> {
        let run = self.run_state(saga_type, saga_id)?;
        let step = run.accepted_step.as_ref()?;
        if self.is_cancelled_in_flight_for(
            saga_type,
            saga_id,
            Some(step.context.saga_started_at_millis),
            Some(AsyncCancelPhase::Step),
        ) {
            return None;
        }
        Some(step)
    }

    /// Returns the active accepted compensation for `(saga_type, saga_id)`, unless its in-flight async call was cancelled.
    pub fn accepted_compensation_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Option<&AcceptedWorkflowCompensation> {
        let run = self.run_state(saga_type, saga_id)?;
        let comp = run.accepted_compensation.as_ref()?;
        if self.is_cancelled_in_flight_for(
            saga_type,
            saga_id,
            Some(comp.context.saga_started_at_millis),
            Some(AsyncCancelPhase::Compensation),
        ) {
            return None;
        }
        Some(comp)
    }

    pub(crate) fn prune_orphan_run_markers(&mut self) {
        let mut orphan_removed = 0usize;
        let mut terminal_removed = 0usize;
        let mut completed_removed = 0usize;
        self.runs.retain(|_, run| {
            let keep = !run.is_only_run_marker();
            if !keep && let Some((queue, _)) = run.eviction_slot {
                match queue {
                    EvictionQueue::Orphan => orphan_removed += 1,
                    EvictionQueue::Terminal => terminal_removed += 1,
                    EvictionQueue::Completed => completed_removed += 1,
                }
            }
            keep
        });
        self.orphan_fifo.dec_by(orphan_removed);
        self.terminal_fifo.dec_by(terminal_removed);
        self.completed_fifo.dec_by(completed_removed);
        if orphan_removed > 0 {
            self.orphan_fifo.compact_if_needed(
                &self.runs,
                self.latch_retention_limit,
                EvictionQueue::Orphan,
            );
        }
        if terminal_removed > 0 {
            self.terminal_fifo.compact_if_needed(
                &self.runs,
                self.latch_retention_limit,
                EvictionQueue::Terminal,
            );
        }
        if completed_removed > 0 {
            self.completed_fifo.compact_if_needed(
                &self.runs,
                self.latch_retention_limit,
                EvictionQueue::Completed,
            );
        }
    }

    /// Stores choreography events recovered at startup to be drained and published later.
    #[must_use]
    pub fn with_startup_recovery_events(mut self, events: Vec<SagaChoreographyEvent>) -> Self {
        self.startup_recovery_events = events;
        self
    }

    /// Takes and clears any queued startup recovery events.
    pub fn take_startup_recovery_events(&mut self) -> Vec<SagaChoreographyEvent> {
        std::mem::take(&mut self.startup_recovery_events)
    }

    /// Returns a slice of queued startup recovery events.
    pub fn startup_recovery_events(&self) -> &[SagaChoreographyEvent] {
        &self.startup_recovery_events
    }

    /// Returns the count of volatile runs that have a recorded start timestamp.
    pub fn run_started_at_count(&self) -> usize {
        self.runs
            .values()
            .filter(|run| run.run_started_at_millis.is_some())
            .count()
    }

    fn acquire_namespace_lease(&mut self) -> Result<(), crate::SagaBindError> {
        if let Some(ns_id) = self.store.storage_namespace_id() {
            let mut guard = attached_namespace_registry()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.retain(|_, weak| weak.strong_count() > 0);
            let existing = guard.get(&ns_id).and_then(Weak::upgrade);
            let same_instance = match (existing.as_ref(), self.namespace_lease.as_ref()) {
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                _ => false,
            };
            if existing.is_some() && !same_instance {
                return Err(crate::SagaBindError::DuplicateParticipantNamespace {
                    env_id: ns_id.0,
                    namespace: ns_id.1,
                });
            }
            if !same_instance {
                let token = Arc::new(());
                guard.insert(ns_id, Arc::downgrade(&token));
                self.namespace_lease = Some(token);
            }
        }
        Ok(())
    }

    /// Attaches the choreography bus used by `publish`, failing closed if another
    /// live `SagaParticipantSupport` already holds this durable store namespace lease.
    pub fn attach_bus(&mut self, bus: SagaChoreographyBus) -> Result<(), crate::SagaBindError> {
        self.try_attach_bus(bus)
    }

    /// Attaches the choreography bus used by `publish`, failing closed if another
    /// live `SagaParticipantSupport` already holds this durable store namespace lease.
    pub fn try_attach_bus(&mut self, bus: SagaChoreographyBus) -> Result<(), crate::SagaBindError> {
        self.acquire_namespace_lease()?;
        self.bus = Some(bus);
        Ok(())
    }

    /// Strictly publishes `event` to the attached choreography bus.
    #[must_use = "publish result must be checked for strict delivery failures"]
    pub fn publish(
        &self,
        event: SagaChoreographyEvent,
    ) -> Result<PublishStats, SagaSupportPublishError> {
        if let Some(bus) = &self.bus {
            bus.publish_strict(event)
                .map_err(SagaSupportPublishError::PublishFailed)
        } else {
            Err(SagaSupportPublishError::BusNotAttached)
        }
    }

    /// Returns `true` if `(saga_type, saga_id)` currently has an active accepted forward step.
    pub fn has_accepted_workflow_step_for_type(&self, saga_type: &str, saga_id: SagaId) -> bool {
        self.accepted_step_for_type(saga_type, saga_id).is_some()
    }

    /// Returns `true` if `(saga_type, saga_id)` currently has an active accepted compensation.
    pub fn has_accepted_workflow_compensation_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> bool {
        self.accepted_compensation_for_type(saga_type, saga_id)
            .is_some()
    }

    /// Iterates over all non-cancelled accepted forward workflow steps in
    /// `O(|retained_accepted_steps|)` time.
    ///
    /// Includes steps resolved-for-compensation whose `compensation_data` is still
    /// retained; timeout polling reads the internal `active_accepted` index instead.
    pub fn accepted_workflow_steps(&self) -> impl Iterator<Item = &AcceptedWorkflowStep> {
        self.retained_accepted_steps.iter().filter_map(|key| {
            let run = self.runs.get(key)?;
            let step = run.accepted_step.as_ref()?;
            if self.is_cancelled_in_flight_for(
                key.saga_type(),
                key.saga_id(),
                Some(step.context.saga_started_at_millis),
                Some(AsyncCancelPhase::Step),
            ) {
                None
            } else {
                Some(step)
            }
        })
    }

    /// Iterates over all active, non-cancelled accepted workflow compensations
    /// in `O(|active_accepted|)` time.
    pub fn accepted_workflow_compensations(
        &self,
    ) -> impl Iterator<Item = &AcceptedWorkflowCompensation> {
        self.active_accepted.iter().filter_map(|key| {
            let run = self.runs.get(key)?;
            let comp = run.accepted_compensation.as_ref()?;
            if self.is_cancelled_in_flight_for(
                key.saga_type(),
                key.saga_id(),
                Some(comp.context.saga_started_at_millis),
                Some(AsyncCancelPhase::Compensation),
            ) {
                None
            } else {
                Some(comp)
            }
        })
    }

    /// Returns the count of active, non-cancelled accepted forward steps.
    pub fn accepted_workflow_step_count(&self) -> usize {
        self.accepted_workflow_steps().count()
    }

    /// Returns the count of active, non-cancelled accepted compensations.
    pub fn accepted_workflow_compensation_count(&self) -> usize {
        self.accepted_workflow_compensations().count()
    }

    /// Returns `true` if `execution_id` has been marked resolved for `(saga_type, saga_id)`.
    pub fn has_resolved_workflow_step_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        execution_id: &StepExecutionId,
    ) -> bool {
        self.run_state(saga_type, saga_id)
            .is_some_and(|run| run.resolved_steps.contains(execution_id))
    }

    /// Returns `true` if compensation `execution_id` has been marked resolved for `(saga_type, saga_id)`.
    pub(crate) fn has_resolved_workflow_compensation_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        execution_id: &StepExecutionId,
    ) -> bool {
        self.run_state(saga_type, saga_id)
            .is_some_and(|run| run.resolved_compensations.contains(execution_id))
    }

    /// Returns the total count of resolved step execution identifiers tracked in memory.
    pub fn resolved_workflow_step_count(&self) -> usize {
        self.runs.values().map(|run| run.resolved_steps.len()).sum()
    }

    /// Returns `true` if `(saga_type, saga_id)` is currently latched as terminal.
    pub fn is_terminal_latched_for_type(&self, saga_type: &str, saga_id: SagaId) -> bool {
        self.run_state(saga_type, saga_id)
            .is_some_and(|run| run.terminal_latch.is_some())
    }

    /// Returns the count of volatile runs currently latched as terminal.
    pub fn terminal_latched_count(&self) -> usize {
        self.runs
            .values()
            .filter(|run| run.terminal_latch.is_some())
            .count()
    }

    /// Returns recorded upstream dependency completions for `(saga_type, saga_id)`, if non-empty and not cancelled.
    pub fn dependency_completions_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Option<&HashSet<Box<str>>> {
        if self.is_cancelled_in_flight(saga_type, saga_id) {
            return None;
        }
        self.run_state(saga_type, saga_id)
            .filter(|run| !run.dependency_completions.is_empty())
            .map(|run| &run.dependency_completions)
    }

    /// Returns `true` if downstream execution has already fired for `(saga_type, saga_id)`.
    pub fn has_dependency_fired_for_type(&self, saga_type: &str, saga_id: SagaId) -> bool {
        if self.is_cancelled_in_flight(saga_type, saga_id) {
            return false;
        }
        self.run_state(saga_type, saga_id)
            .is_some_and(|run| run.dependency_fired)
    }

    /// Returns the recorded start timestamp in milliseconds for `(saga_type, saga_id)`, if present.
    pub fn run_started_at_for_type(&self, saga_type: &str, saga_id: SagaId) -> Option<u64> {
        self.run_state(saga_type, saga_id)
            .and_then(|run| run.run_started_at_millis)
    }

    /// Returns the total number of volatile run entries currently tracked.
    pub fn volatile_run_count(&self) -> usize {
        self.runs.len()
    }
}

impl<S> std::fmt::Debug for SagaParticipantSupport<S>
where
    S: ParticipantStore,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SagaParticipantSupport")
            .field("runs_len", &self.runs.len())
            .field("saga_states_len", &self.saga_state_count())
            .field("terminal_latched_len", &self.terminal_latched_count())
            .field("terminal_saga_order_len", &self.terminal_fifo.len())
            .field("orphan_order_len", &self.orphan_fifo.len())
            .field("latch_retention_limit", &self.latch_retention_limit)
            .field(
                "accepted_workflow_steps_len",
                &self.accepted_workflow_step_count(),
            )
            .field(
                "accepted_workflow_compensations_len",
                &self.accepted_workflow_compensation_count(),
            )
            .field(
                "resolved_workflow_steps_len",
                &self.resolved_workflow_step_count(),
            )
            .field(
                "startup_recovery_events_len",
                &self.startup_recovery_events.len(),
            )
            .field("bus_attached", &self.bus.is_some())
            .field("high_water_error", &self.high_water_error)
            .finish()
    }
}

/// Access trait for embedded first-class saga support.
pub trait HasSagaParticipantSupport: Send + 'static {
    /// Concrete participant store type owned by this participant.
    type Store: ParticipantStore;

    /// Returns a shared reference to the embedded saga support state.
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store>;
    /// Returns a mutable reference to the embedded saga support state.
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store>;

    /// Attaches a choreography bus to the embedded saga support instance, failing
    /// closed on durable namespace lease conflicts.
    fn attach_saga_bus(&mut self, bus: SagaChoreographyBus) -> Result<(), crate::SagaBindError> {
        self.saga_support_mut().try_attach_bus(bus)
    }

    /// Strictly publishes `event` through the embedded saga support bus.
    #[must_use = "publish result must be checked for strict delivery failures"]
    fn publish_saga_event(
        &self,
        event: SagaChoreographyEvent,
    ) -> Result<PublishStats, SagaSupportPublishError> {
        self.saga_support().publish(event)
    }

    /// Takes and clears any queued startup recovery events.
    fn take_startup_recovery_events(&mut self) -> Vec<SagaChoreographyEvent> {
        self.saga_support_mut().take_startup_recovery_events()
    }
}

/// Compatibility supertrait; methods now live directly on [`HasSagaParticipantSupport`].
pub trait SagaParticipantSupportExt: HasSagaParticipantSupport {}

impl<T> SagaParticipantSupportExt for T where T: HasSagaParticipantSupport {}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::{InMemoryParticipantStore, PeerId, SagaContext, SagaId};

    use super::*;

    #[test]
    fn support_starts_empty_and_drains_recovery_events() {
        let event = SagaChoreographyEvent::SagaFailed {
            context: SagaContext {
                saga_id: SagaId::new(7),
                saga_type: "order_lifecycle".into(),
                step_name: "risk_check".into(),
                correlation_id: 7,
                causation_id: 7,
                trace_id: 7,
                step_index: 0,
                attempt: 0,
                initiator_peer_id: PeerId::default(),
                saga_started_at_millis: 100,
                event_timestamp_millis: 100,
            },
            reason: "startup quarantine".into(),
            failure: None,
        };

        let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new())
            .with_startup_recovery_events(vec![event]);

        assert_eq!(support.saga_state_count(), 0);
        assert_eq!(support.volatile_run_count(), 0);
        assert!(support.high_water_error().is_none());
        assert_eq!(support.take_startup_recovery_events().len(), 1);
        assert!(support.take_startup_recovery_events().is_empty());
    }

    #[test]
    fn support_scopes_same_saga_id_by_saga_type_and_clears_volatile_state() {
        let mut support = SagaParticipantSupport::try_new(InMemoryParticipantStore::new())
            .expect("try_new should succeed");
        let saga_id = SagaId::new(99);
        let entry_a = SagaStateEntry::Idle(crate::SagaParticipantState::new(
            saga_id,
            "beta_flow".into(),
            "step_a".into(),
            99,
            1,
            PeerId::default(),
            100,
        ));
        let entry_b = SagaStateEntry::Idle(crate::SagaParticipantState::new(
            saga_id,
            "alpha_flow".into(),
            "step_b".into(),
            99,
            2,
            PeerId::default(),
            100,
        ));
        support.ensure_run_state("beta_flow", saga_id).state = Some(entry_a);
        support.ensure_run_state("alpha_flow", saga_id).state = Some(entry_b);
        support.latch_terminal_scope(
            "alpha_flow",
            saga_id,
            crate::ParticipantTerminalKind::Failed,
        );
        support
            .ensure_run_state("alpha_flow", saga_id)
            .run_started_at_millis = Some(100);
        support
            .ensure_run_state("orphan_flow", saga_id)
            .run_started_at_millis = Some(50);

        assert_eq!(support.saga_state_count(), 2);
        assert_eq!(
            support
                .saga_state_for_type("beta_flow", saga_id)
                .map(SagaStateEntry::step_name),
            Some("step_a")
        );
        assert_eq!(
            support
                .saga_state_for_type("alpha_flow", saga_id)
                .map(SagaStateEntry::step_name),
            Some("step_b")
        );
        assert!(support.is_terminal_latched_for_type("alpha_flow", saga_id));
        assert!(!support.is_terminal_latched_for_type("beta_flow", saga_id));

        support.prune_orphan_run_markers();
        assert_eq!(
            support.run_started_at_for_type("alpha_flow", saga_id),
            Some(100)
        );
        assert_eq!(
            support.run_started_at_for_type("orphan_flow", saga_id),
            None
        );

        support.clear_volatile_state();
        assert_eq!(support.saga_state_count(), 0);
        assert!(!support.is_terminal_latched_for_type("alpha_flow", saga_id));
        assert_eq!(support.run_started_at_for_type("alpha_flow", saga_id), None);
    }

    #[test]
    fn orphan_volatile_entries_are_fifo_evicted_and_quarantine_drops_payloads() {
        let mut support =
            SagaParticipantSupport::new(InMemoryParticipantStore::new()).with_latch_retention(2);
        for id in 1..=4 {
            let sid = SagaId::new(id);
            support
                .ensure_run_state("wf", sid)
                .dependency_completions
                .insert("upstream".into());
            support.track_orphan_candidate("wf", sid);
        }
        assert!(
            support
                .dependency_completions_for_type("wf", SagaId::new(1))
                .is_none()
        );
        assert!(
            support
                .dependency_completions_for_type("wf", SagaId::new(2))
                .is_none()
        );
        assert!(
            support
                .dependency_completions_for_type("wf", SagaId::new(3))
                .is_some()
        );
        assert!(
            support
                .dependency_completions_for_type("wf", SagaId::new(4))
                .is_some()
        );

        let qid = SagaId::new(50);
        let ctx = SagaContext::from_parts_unchecked(
            qid,
            "wf",
            "step",
            50,
            50,
            50,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        support.ensure_run_state("wf", qid).accepted_step = Some(AcceptedWorkflowStep {
            context: ctx,
            participant_id: "p".into(),
            execution_id: StepExecutionId::new("exec"),
            policy: AcceptedStepPolicy {
                idle_timeout: std::time::Duration::from_secs(1),
                hard_timeout: std::time::Duration::from_secs(10),
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
            },
            saga_input: vec![1; 1024],
            compensation_data: vec![2; 1024],
            accepted_at_millis: 100,
            deadline_at_millis: 1100,
            hard_deadline_at_millis: 10100,
        });
        support.latch_terminal_scope("wf", qid, crate::ParticipantTerminalKind::Quarantined);
        assert!(support.accepted_step_for_type("wf", qid).is_none());
        assert!(support.active_accepted.is_empty());
        assert!(support.is_terminal_latched_for_type("wf", qid));
    }

    #[test]
    fn quarantine_latch_transitions_completed_and_clears_deps_and_cross_run_coherency() {
        let mut support =
            SagaParticipantSupport::new(InMemoryParticipantStore::new()).with_latch_retention(2);
        let sid = SagaId::new(77);
        let r1 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            77,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        let completed = crate::SagaParticipantState::new(
            sid,
            "wf".into(),
            "step".into(),
            77,
            1,
            PeerId::default(),
            100,
        )
        .trigger("start", 100)
        .start_execution(101)
        .complete(vec![1; 64], vec![2; 64], 102);
        let run = support.ensure_run_state("wf", sid);
        run.state = Some(SagaStateEntry::Completed(completed));
        run.dependency_completions.insert("dep".into());
        run.run_started_at_millis = Some(100);
        support.latch_terminal_scope("wf", sid, crate::ParticipantTerminalKind::Quarantined);
        assert!(matches!(
            support.saga_state_for_type("wf", sid),
            Some(SagaStateEntry::Quarantined(_))
        ));
        assert!(support.dependency_completions_for_type("wf", sid).is_none());

        // Newer run quarantine while older run state is active transitions coherently.
        let sid2 = SagaId::new(78);
        let r_old = SagaContext::from_parts_unchecked(
            sid2,
            "wf",
            "step",
            78,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        let r_new = SagaContext::from_parts_unchecked(
            sid2,
            "wf",
            "step",
            78,
            1,
            1,
            0,
            0,
            PeerId::default(),
            200,
            200,
        );
        let executing = crate::SagaParticipantState::new(
            sid2,
            "wf".into(),
            "step".into(),
            78,
            1,
            PeerId::default(),
            100,
        )
        .trigger("start", 100)
        .start_execution(101);
        let run2 = support.ensure_run_state("wf", sid2);
        run2.state = Some(SagaStateEntry::Executing(executing));
        run2.run_started_at_millis = Some(100);
        support
            .quarantine_support_run(
                &r_new,
                "newer failed",
                201,
                QuarantinePersistOptions {
                    loaded_entries: None,
                    loaded_analysis: None,
                    include_terminal_tombstone: true,
                    resolved_execution_id: None,
                    strict_persistence: false,
                    override_completed: false,
                    log_event_prefix: "test",
                },
            )
            .unwrap();
        assert_eq!(support.run_started_at_for_type("wf", sid2), Some(200));
        assert!(matches!(
            support.saga_state_for_type("wf", sid2),
            Some(SagaStateEntry::Quarantined(_))
        ));
        assert!(support.is_terminal_latched_for_type("wf", sid2));
        let _ = r1;
        let _ = r_old;
    }

    #[test]
    fn reconcile_cancelled_async_evicts_non_empty_and_removes_empty_runs() {
        let mut support =
            SagaParticipantSupport::new(InMemoryParticipantStore::new()).with_latch_retention(1);
        let s1 = SagaId::new(10);
        let s2 = SagaId::new(11);
        let guard = support.arm_async_in_flight("wf", s1);
        support.ensure_run_state("wf", s1).in_flight_effect = Some("charge".into());
        drop(guard);
        support.reconcile_cancelled_async();
        assert_eq!(support.volatile_run_count(), 0);

        let guard = support.arm_async_in_flight("wf", s2);
        let run = support.ensure_run_state("wf", s2);
        run.run_started_at_millis = Some(500);
        run.in_flight_effect = Some("charge".into());
        drop(guard);
        support.reconcile_cancelled_async();
        assert_eq!(support.orphan_fifo.live_count, 1);

        // Another orphan pushes s2 out under cap=1.
        let s3 = SagaId::new(12);
        support.ensure_run_state("wf", s3).run_started_at_millis = Some(600);
        support.track_orphan_candidate("wf", s3);
        assert_eq!(support.run_started_at_for_type("wf", s2), None);
        assert_eq!(support.run_started_at_for_type("wf", s3), Some(600));
    }

    #[test]
    fn support_publishes_to_attached_bus() {
        let bus = SagaChoreographyBus::new();
        let delivered = Arc::new(AtomicUsize::new(0));
        let delivered_clone = Arc::clone(&delivered);
        let _sub = bus
            .subscribe_checked_fn("order_lifecycle", move |_event| {
                delivered_clone.fetch_add(1, Ordering::Relaxed);
                true
            })
            .expect("valid topic");

        let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        support.attach_bus(bus).unwrap();
        let published = support.publish(SagaChoreographyEvent::StepStarted {
            context: SagaContext {
                saga_id: SagaId::new(11),
                saga_type: "order_lifecycle".into(),
                step_name: "risk_check".into(),
                correlation_id: 11,
                causation_id: 11,
                trace_id: 11,
                step_index: 1,
                attempt: 0,
                initiator_peer_id: PeerId::default(),
                saga_started_at_millis: 200,
                event_timestamp_millis: 300,
            },
        });
        assert!(published.is_ok(), "publish should succeed: {published:?}");

        assert_eq!(delivered.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn wave2a_pb05_pb07_pb10a_support_invariants() {
        let mut support =
            SagaParticipantSupport::new(InMemoryParticipantStore::new()).with_latch_retention(2);

        // PB-05: Ordinary terminal latch also clears accepted work and active_accepted.
        let s1 = SagaId::new(101);
        let ctx1 = SagaContext::from_parts_unchecked(
            s1,
            "wf",
            "step",
            101,
            101,
            101,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        support.set_accepted_step(
            "wf",
            s1,
            AcceptedWorkflowStep {
                context: ctx1.clone(),
                participant_id: "p".into(),
                execution_id: StepExecutionId::new("e1"),
                policy: AcceptedStepPolicy {
                    idle_timeout: std::time::Duration::from_secs(1),
                    hard_timeout: std::time::Duration::from_secs(10),
                    timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                },
                saga_input: vec![1],
                compensation_data: vec![2],
                accepted_at_millis: 100,
                deadline_at_millis: 1100,
                hard_deadline_at_millis: 10100,
            },
        );
        assert!(support.active_accepted.len() == 1);
        support.latch_terminal_scope("wf", s1, crate::ParticipantTerminalKind::Failed);
        assert!(support.accepted_step_for_type("wf", s1).is_none());
        assert!(support.active_accepted.is_empty());

        // PB-07: Nested async guards keep independent flags, and healthy accepted step survives drop.
        let s2 = SagaId::new(102);
        let ctx2 = SagaContext::from_parts_unchecked(
            s2,
            "wf",
            "step",
            102,
            102,
            102,
            0,
            0,
            PeerId::default(),
            200,
            200,
        );
        support.set_accepted_step(
            "wf",
            s2,
            AcceptedWorkflowStep {
                context: ctx2.clone(),
                participant_id: "p".into(),
                execution_id: StepExecutionId::new("e2"),
                policy: AcceptedStepPolicy {
                    idle_timeout: std::time::Duration::from_secs(1),
                    hard_timeout: std::time::Duration::from_secs(10),
                    timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                },
                saga_input: vec![1],
                compensation_data: vec![2],
                accepted_at_millis: 200,
                deadline_at_millis: 1200,
                hard_deadline_at_millis: 10200,
            },
        );
        let mut outer = support.arm_async_in_flight_with_context(&ctx2, Some("p".into()));
        let inner = support.arm_async_in_flight_with_context(&ctx2, Some("p".into()));
        assert_eq!(support.in_flight_async.len(), 2);
        drop(inner);
        support.reconcile_cancelled_async();
        assert_eq!(support.in_flight_async.len(), 1);
        assert!(support.accepted_step_for_type("wf", s2).is_some());
        assert_eq!(support.active_accepted.len(), 1);
        outer.disarm_and_clear(&mut support);
        assert!(support.in_flight_async.is_empty());

        // PB-10a: Completed volatile cache is FIFO-bounded by latch_retention_limit (2).
        for id in [201u64, 202, 203] {
            let sid = SagaId::new(id);
            let completed = crate::SagaParticipantState::new(
                sid,
                "wf".into(),
                "step".into(),
                id,
                id,
                PeerId::default(),
                300 + id,
            )
            .trigger("start", 300 + id)
            .start_execution(301 + id)
            .complete(vec![1; 32], vec![2; 32], 302 + id);
            support.ensure_run_state("wf", sid).state = Some(SagaStateEntry::Completed(completed));
            support.track_completed_candidate("wf", sid);
        }
        assert!(
            support
                .saga_state_for_type("wf", SagaId::new(201))
                .is_none()
        );
        assert!(
            support
                .saga_state_for_type("wf", SagaId::new(202))
                .is_some()
        );
        assert!(
            support
                .saga_state_for_type("wf", SagaId::new(203))
                .is_some()
        );

        // PB-10a: evict_reconciled_quarantine removes only quarantined entries.
        let sq = SagaId::new(300);
        support.latch_terminal_scope("wf", sq, crate::ParticipantTerminalKind::Quarantined);
        assert!(!support.evict_reconciled_quarantine("wf", s1)); // ordinary terminal kept
        assert!(!support.evict_reconciled_quarantine("wf", s2)); // active kept
        assert!(support.evict_reconciled_quarantine("wf", sq)); // quarantined evicted
        assert!(!support.evict_reconciled_quarantine("wf", sq));

        // PB-10a: unlatch_terminal_scope tracks remaining non-empty entries as orphan candidates.
        let su = SagaId::new(301);
        support.ensure_run_state("wf", su).run_started_at_millis = Some(999);
        support.latch_terminal_scope("wf", su, crate::ParticipantTerminalKind::Failed);
        support.unlatch_terminal_scope("wf", su);
        assert!(
            support
                .run_state("wf", su)
                .is_some_and(|r| r.eviction_gen(EvictionQueue::Orphan).is_some())
        );
    }

    #[test]
    fn wave2a_pb07_cancelled_effect_quarantines_and_publishes() {
        let bus = SagaChoreographyBus::new();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_clone = Arc::clone(&seen);
        let _sub = bus
            .subscribe_checked_fn("wf", move |ev| {
                seen_clone.lock().unwrap().push(ev.clone());
                true
            })
            .expect("valid topic");

        let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        support.attach_bus(bus).unwrap();
        let sid = SagaId::new(401);
        let ctx = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "charge",
            401,
            401,
            401,
            0,
            0,
            PeerId::default(),
            400,
            400,
        );
        let guard = support.arm_async_in_flight_with_context(&ctx, Some("charge_pid".into()));
        support.ensure_run_state("wf", sid).in_flight_effect = Some("stripe_charge".into());
        drop(guard);

        support.reconcile_cancelled_async();
        assert!(support.is_terminal_latched_for_type("wf", sid));
        let events = seen.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert!(matches!(
            &events[0],
            SagaChoreographyEvent::SagaQuarantined { context, .. }
                if context.saga_id == sid
        ));
        assert!(
            support
                .store()
                .is_processed_for_run(&ctx, crate::durability::PANIC_QUARANTINE_PUBLISH_KEY)
                .unwrap()
        );
    }

    #[test]
    fn pb11_accepted_workflow_steps_filters_resolved_and_ignores_unrelated_cancelled_phase() {
        let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        let sid = SagaId::new(501);
        let ctx = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "charge",
            501,
            501,
            501,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        let exec_id = StepExecutionId::new("exec-501");
        let step = AcceptedWorkflowStep {
            context: ctx.clone(),
            participant_id: "charge".into(),
            execution_id: exec_id.clone(),
            policy: AcceptedStepPolicy::try_new(
                std::time::Duration::from_secs(10),
                std::time::Duration::from_secs(30),
                crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
            )
            .unwrap(),
            saga_input: vec![],
            compensation_data: vec![1],
            accepted_at_millis: 100,
            deadline_at_millis: 10_100,
            hard_deadline_at_millis: 30_100,
        };
        support.set_accepted_step("wf", sid, step);
        assert_eq!(support.accepted_workflow_step_count(), 1);

        // A cancelled Compensation phase must NOT hide a healthy accepted forward Step.
        let comp_guard = support.arm_async_in_flight_with_phase(
            &ctx,
            Some("charge".into()),
            AsyncCancelPhase::Compensation,
        );
        drop(comp_guard);
        assert_eq!(
            support.accepted_workflow_step_count(),
            1,
            "cancelled Compensation phase must not hide healthy accepted forward step"
        );
        assert!(support.accepted_step_for_type("wf", sid).is_some());

        // Marking the step resolved must dequeue it from timeout polling (`active_accepted`)
        // while keeping compensation_data intact in `retained_accepted_steps` / `accepted_step_for_type`.
        support
            .ensure_run_state("wf", sid)
            .resolved_steps
            .insert(exec_id);
        support.sync_active_accepted("wf", sid);
        assert!(support.active_accepted.is_empty());
        assert_eq!(support.accepted_workflow_step_count(), 1);
        assert!(
            support
                .accepted_step_for_type("wf", sid)
                .is_some_and(|s| s.compensation_data == vec![1])
        );
    }

    #[test]
    fn pb11_try_attach_bus_rejects_duplicate_durable_namespace() {
        struct SharedNsStore(InMemoryParticipantStore);
        impl ParticipantStore for SharedNsStore {
            fn storage_namespace_id(&self) -> Option<(Box<str>, Box<str>)> {
                Some(("env-pb11-test".into(), "ns-pb11-unique".into()))
            }
            fn append_for_run(
                &self,
                c: &SagaContext,
                e: crate::ParticipantEvent,
            ) -> Result<u64, JournalError> {
                self.0.append_for_run(c, e)
            }
            fn append_batch_for_run(
                &self,
                c: &SagaContext,
                e: Vec<crate::ParticipantEvent>,
            ) -> Result<Vec<u64>, JournalError> {
                self.0.append_batch_for_run(c, e)
            }
            fn append_batch_for_run_if_unchanged(
                &self,
                c: &SagaContext,
                expected_last_seq: Option<u64>,
                e: Vec<crate::ParticipantEvent>,
            ) -> Result<Option<Vec<u64>>, JournalError> {
                self.0
                    .append_batch_for_run_if_unchanged(c, expected_last_seq, e)
            }
            fn read_for_saga_type(
                &self,
                t: &str,
                id: SagaId,
            ) -> Result<Vec<JournalEntry>, JournalError> {
                self.0.read_for_saga_type(t, id)
            }
            fn prune_for_saga_type(&self, t: &str, id: SagaId) -> Result<(), JournalError> {
                self.0.prune_for_saga_type(t, id)
            }
            fn check_and_mark_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<bool, JournalError> {
                self.0.check_and_mark_for_run(c, k)
            }
            fn is_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<bool, JournalError> {
                self.0.is_processed_for_run(c, k)
            }
            fn mark_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<(), JournalError> {
                self.0.mark_processed_for_run(c, k)
            }
            fn remove_processed_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<(), JournalError> {
                self.0.remove_processed_for_run(c, k)
            }
            fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
                self.0.list_sagas()
            }
            fn admit_and_record_intent(
                &self,
                c: &SagaContext,
                k: &str,
                t: &str,
            ) -> Result<crate::StoreAdmission, JournalError> {
                self.0.admit_and_record_intent(c, k, t)
            }
            fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
                self.0.unresolved_saga_ids()
            }
            fn compact_terminal_detail(&self, limit: usize) -> Result<usize, JournalError> {
                self.0.compact_terminal_detail(limit)
            }
            fn prune_resolved_before(
                &self,
                cutoff: u64,
                limit: usize,
            ) -> Result<usize, JournalError> {
                self.0.prune_resolved_before(cutoff, limit)
            }
            fn max_run_start_millis(&self) -> Result<u64, JournalError> {
                self.0.max_run_start_millis()
            }
        }
        let bus = SagaChoreographyBus::new();
        let mut first = SagaParticipantSupport::new(SharedNsStore(InMemoryParticipantStore::new()));
        first
            .try_attach_bus(bus.clone())
            .expect("first attach acquires lease");
        // Re-attaching on the same instance succeeds.
        first
            .try_attach_bus(bus.clone())
            .expect("same instance re-attach succeeds");

        let mut second =
            SagaParticipantSupport::new(SharedNsStore(InMemoryParticipantStore::new()));
        let err = second
            .try_attach_bus(bus.clone())
            .expect_err("duplicate live namespace must fail closed");
        assert!(matches!(
            err,
            crate::SagaBindError::DuplicateParticipantNamespace { .. }
        ));
        drop(first);
        second
            .try_attach_bus(bus)
            .expect("lease released once first drops");
    }

    #[test]
    fn round1_reconcile_cancelled_async_fails_closed_on_read_error_and_missing_volatile_entry() {
        struct ReadFailStore(InMemoryParticipantStore);
        impl ParticipantStore for ReadFailStore {
            fn append_for_run(
                &self,
                c: &SagaContext,
                e: crate::ParticipantEvent,
            ) -> Result<u64, JournalError> {
                self.0.append_for_run(c, e)
            }
            fn append_batch_for_run(
                &self,
                c: &SagaContext,
                e: Vec<crate::ParticipantEvent>,
            ) -> Result<Vec<u64>, JournalError> {
                self.0.append_batch_for_run(c, e)
            }
            fn append_batch_for_run_if_unchanged(
                &self,
                c: &SagaContext,
                expected_last_seq: Option<u64>,
                e: Vec<crate::ParticipantEvent>,
            ) -> Result<Option<Vec<u64>>, JournalError> {
                self.0
                    .append_batch_for_run_if_unchanged(c, expected_last_seq, e)
            }
            fn read_for_saga_type(
                &self,
                _: &str,
                _: SagaId,
            ) -> Result<Vec<JournalEntry>, JournalError> {
                Err(JournalError::Storage("read outage".into()))
            }
            fn prune_for_saga_type(&self, t: &str, id: SagaId) -> Result<(), JournalError> {
                self.0.prune_for_saga_type(t, id)
            }
            fn check_and_mark_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<bool, JournalError> {
                self.0.check_and_mark_for_run(c, k)
            }
            fn is_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<bool, JournalError> {
                self.0.is_processed_for_run(c, k)
            }
            fn mark_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<(), JournalError> {
                self.0.mark_processed_for_run(c, k)
            }
            fn remove_processed_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<(), JournalError> {
                self.0.remove_processed_for_run(c, k)
            }
            fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
                self.0.list_sagas()
            }
            fn admit_and_record_intent(
                &self,
                c: &SagaContext,
                k: &str,
                t: &str,
            ) -> Result<crate::StoreAdmission, JournalError> {
                self.0.admit_and_record_intent(c, k, t)
            }
            fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
                self.0.unresolved_saga_ids()
            }
            fn compact_terminal_detail(&self, limit: usize) -> Result<usize, JournalError> {
                self.0.compact_terminal_detail(limit)
            }
            fn prune_resolved_before(
                &self,
                cutoff: u64,
                limit: usize,
            ) -> Result<usize, JournalError> {
                self.0.prune_resolved_before(cutoff, limit)
            }
            fn max_run_start_millis(&self) -> Result<u64, JournalError> {
                self.0.max_run_start_millis()
            }
        }

        let mut support =
            SagaParticipantSupport::new(ReadFailStore(InMemoryParticipantStore::new()));
        let ctx = SagaContext::from_parts_unchecked(
            SagaId::new(701),
            "wf",
            "step",
            701,
            701,
            701,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        // Non-effect Step phase with NO volatile run entry at all.
        let guard = support.arm_async_in_flight_with_phase(
            &ctx,
            Some("pid".into()),
            AsyncCancelPhase::Step,
        );
        drop(guard);
        support.reconcile_cancelled_async();
        assert!(
            support.is_terminal_latched_for_type("wf", SagaId::new(701)),
            "must fail closed and quarantine on read outage even without volatile entry or effect"
        );
        assert!(support.has_unpersisted_quarantine_for_type("wf", SagaId::new(701)));
    }

    #[test]
    fn round1_fifo_and_active_indexes_do_not_leak_on_orphan_eviction_or_clear() {
        let mut support =
            SagaParticipantSupport::new(InMemoryParticipantStore::new()).with_latch_retention(1);
        let s1 = SagaId::new(801);
        let s2 = SagaId::new(802);
        let completed = crate::SagaParticipantState::new(
            s1,
            "wf".into(),
            "step".into(),
            801,
            801,
            PeerId::default(),
            100,
        )
        .trigger("start", 100)
        .start_execution(101)
        .complete(vec![1], vec![2], 102);
        let run1 = support.ensure_run_state("wf", s1);
        run1.state = Some(SagaStateEntry::Completed(completed));
        support.track_completed_candidate("wf", s1);
        assert_eq!(support.completed_fifo.live_count, 1);

        // Simulate clearing tracking on s1: completed_fifo must decrement.
        let ctx1 = SagaContext::from_parts_unchecked(
            s1,
            "wf",
            "step",
            801,
            801,
            801,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        support.set_accepted_step(
            "wf",
            s1,
            AcceptedWorkflowStep {
                context: ctx1,
                participant_id: "p".into(),
                execution_id: StepExecutionId::new("e801"),
                policy: AcceptedStepPolicy::try_new(
                    std::time::Duration::from_secs(1),
                    std::time::Duration::from_secs(10),
                    crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                )
                .unwrap(),
                saga_input: vec![],
                compensation_data: vec![],
                accepted_at_millis: 100,
                deadline_at_millis: 1100,
                hard_deadline_at_millis: 10100,
            },
        );
        support.clear_in_memory_saga_run_tracking_for_type("wf", s1);
        assert_eq!(support.completed_fifo.live_count, 0);
        assert!(support.active_accepted.is_empty());
        assert!(support.retained_accepted_steps.is_empty());

        // Transitioning s2 from orphan to completed must keep it in only one queue.
        let run2 = support.ensure_run_state("wf", s2);
        run2.run_started_at_millis = Some(200);
        support.track_orphan_candidate("wf", s2);
        assert_eq!(support.orphan_fifo.live_count, 1);
        let completed2 = crate::SagaParticipantState::new(
            s2,
            "wf".into(),
            "step".into(),
            802,
            802,
            PeerId::default(),
            200,
        )
        .trigger("start", 200)
        .start_execution(201)
        .complete(vec![1], vec![2], 202);
        support.ensure_run_state("wf", s2).state = Some(SagaStateEntry::Completed(completed2));
        support.track_completed_candidate("wf", s2);
        assert_eq!(support.orphan_fifo.live_count, 0);
        assert_eq!(support.completed_fifo.live_count, 1);
        let s3 = SagaId::new(803);
        support.ensure_run_state("wf", s3).run_started_at_millis = Some(300);
        support.track_orphan_candidate("wf", s3);
        assert_eq!(support.completed_fifo.live_count, 1);
        assert_eq!(support.orphan_fifo.live_count, 1);
        let s4 = SagaId::new(804);
        let completed4 = crate::SagaParticipantState::new(
            s4,
            "wf".into(),
            "step".into(),
            804,
            804,
            PeerId::default(),
            400,
        )
        .trigger("start", 400)
        .start_execution(401)
        .complete(vec![1], vec![2], 402);
        support.ensure_run_state("wf", s4).state = Some(SagaStateEntry::Completed(completed4));
        support.track_completed_candidate("wf", s4);
        assert_eq!(support.completed_fifo.live_count, 1);
        assert!(support.run_state("wf", s2).is_none());
    }

    #[test]
    fn round1_finalize_volatile_terminal_does_not_regress_newer_run() {
        let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        let sid = SagaId::new(901);
        let run = support.ensure_run_state("wf", sid);
        run.run_started_at_millis = Some(200);
        support.finalize_volatile_terminal(
            "wf",
            sid,
            100,
            crate::ParticipantTerminalKind::Completed,
            "older done",
            101,
        );
        assert_eq!(support.run_started_at_for_type("wf", sid), Some(200));
        assert!(!support.is_terminal_latched_for_type("wf", sid));
    }

    #[test]
    fn round1_quarantine_support_run_preserves_earlier_unpersisted_fence() {
        let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        let sid = SagaId::new(902);
        let r1 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            902,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        let r2 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            902,
            2,
            2,
            0,
            0,
            PeerId::default(),
            200,
            200,
        );
        support
            .ensure_run_state("wf", sid)
            .record_unpersisted_fence(r1.clone(), "r1 fence".into(), 101, false);
        // Quarantining r2 successfully must NOT clear r1's unpersisted fence.
        support
            .quarantine_support_run(
                &r2,
                "r2 reason",
                201,
                QuarantinePersistOptions {
                    loaded_entries: None,
                    loaded_analysis: None,
                    include_terminal_tombstone: true,
                    resolved_execution_id: None,
                    strict_persistence: false,
                    override_completed: false,
                    log_event_prefix: "test",
                },
            )
            .unwrap();
        let fence = support
            .run_state("wf", sid)
            .and_then(|r| r.earliest_unpersisted_fence())
            .expect("r1 fence must remain until r1 itself is persisted");
        assert_eq!(fence.context.saga_started_at_millis, 100);
        assert_eq!(fence.reason.as_ref(), "r1 fence");
    }

    #[test]
    fn round2_quarantine_support_run_on_completed_run_clears_fence_and_restores_completed() {
        let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        let sid = SagaId::new(903);
        let ctx = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            903,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        support
            .store
            .append_batch_for_run(
                &ctx,
                vec![
                    crate::ParticipantEvent::ParticipantRunRecorded {
                        saga_type: ctx.saga_type.clone(),
                        saga_started_at_millis: 100,
                        recorded_at_millis: 100,
                    },
                    crate::ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: ctx.saga_type.clone(),
                        saga_started_at_millis: 100,
                        outcome: crate::ParticipantTerminalKind::Completed,
                        reason: "done".into(),
                        recorded_at_millis: 101,
                    },
                ],
            )
            .unwrap();
        // Simulate a stale volatile quarantine + unpersisted fence for the completed run.
        support.apply_volatile_quarantine("wf", sid, "transient read fail", 102, Some(100), None);
        support
            .ensure_run_state("wf", sid)
            .record_unpersisted_fence(ctx.clone(), "transient read fail".into(), 102, false);

        support
            .quarantine_support_run(
                &ctx,
                "late quarantine attempt",
                103,
                QuarantinePersistOptions {
                    loaded_entries: None,
                    loaded_analysis: None,
                    include_terminal_tombstone: true,
                    resolved_execution_id: None,
                    strict_persistence: false,
                    override_completed: false,
                    log_event_prefix: "test",
                },
            )
            .unwrap();

        let run = support.run_state("wf", sid).expect("run should exist");
        assert!(
            !run.has_unpersisted_fence(),
            "matching fence must clear once durable Completed is observed"
        );
        assert!(
            !run.is_quarantined(),
            "must NOT remain volatile-quarantined when durable tombstone is Completed"
        );
        assert_eq!(
            run.terminal_latch,
            Some(crate::ParticipantTerminalKind::Completed),
            "must re-finalize volatile state as Completed"
        );
    }

    #[test]
    fn round2_reconcile_cancelled_async_normalizes_reserved_step_name() {
        let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        let bus = crate::SagaChoreographyBus::new();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let cap_cb = Arc::clone(&captured);
        let _sub = bus
            .subscribe_checked_fn("wf", move |ev| {
                cap_cb.lock().unwrap().push(ev.clone());
                true
            })
            .unwrap();
        support.attach_bus(bus).unwrap();
        let sid = SagaId::new(904);
        let ctx = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            crate::TERMINAL_RESOLVER_STEP,
            904,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        support
            .store
            .append_batch_for_run(
                &ctx,
                vec![
                    crate::ParticipantEvent::ParticipantRunRecorded {
                        saga_type: ctx.saga_type.clone(),
                        saga_started_at_millis: 100,
                        recorded_at_millis: 100,
                    },
                    crate::ParticipantEvent::StepExecutionStarted {
                        attempt: 1,
                        started_at_millis: 101,
                    },
                ],
            )
            .unwrap();
        let guard = support.arm_async_in_flight_with_phase(
            &ctx,
            Some("worker_p".into()),
            AsyncCancelPhase::Step,
        );
        drop(guard);
        support.reconcile_cancelled_async();
        let got = captured
            .lock()
            .unwrap()
            .iter()
            .find(|ev| matches!(ev, SagaChoreographyEvent::SagaQuarantined { .. }))
            .cloned();
        let Some(SagaChoreographyEvent::SagaQuarantined { context, step, .. }) = got else {
            panic!("expected SagaQuarantined delivered through bus.publish_strict");
        };
        assert_ne!(context.step_name.as_ref(), crate::TERMINAL_RESOLVER_STEP);
        assert_eq!(context.step_name.as_ref(), "worker_p");
        assert_eq!(step.as_ref(), "worker_p");
    }

    #[test]
    fn round3_reconcile_cancelled_async_normalizes_reserved_participant_id() {
        for pid in [None, Some(crate::TERMINAL_RESOLVER_STEP.into())] {
            let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
            let bus = crate::SagaChoreographyBus::new();
            let captured = Arc::new(Mutex::new(Vec::new()));
            let cap_cb = Arc::clone(&captured);
            let _sub = bus
                .subscribe_checked_fn("wf", move |ev| {
                    cap_cb.lock().unwrap().push(ev.clone());
                    true
                })
                .unwrap();
            support.attach_bus(bus).unwrap();
            let sid = SagaId::new(if pid.is_none() { 914 } else { 915 });
            let ctx = SagaContext::from_parts_unchecked(
                sid,
                "wf",
                crate::TERMINAL_RESOLVER_STEP,
                sid.get(),
                1,
                1,
                0,
                0,
                PeerId::default(),
                100,
                100,
            );
            support
                .store
                .append_batch_for_run(
                    &ctx,
                    vec![
                        crate::ParticipantEvent::ParticipantRunRecorded {
                            saga_type: ctx.saga_type.clone(),
                            saga_started_at_millis: 100,
                            recorded_at_millis: 100,
                        },
                        crate::ParticipantEvent::StepExecutionStarted {
                            attempt: 1,
                            started_at_millis: 101,
                        },
                    ],
                )
                .unwrap();
            let guard = support.arm_async_in_flight_with_phase(&ctx, pid, AsyncCancelPhase::Step);
            drop(guard);
            support.reconcile_cancelled_async();
            let got = captured
                .lock()
                .unwrap()
                .iter()
                .find(|ev| matches!(ev, SagaChoreographyEvent::SagaQuarantined { .. }))
                .cloned();
            let Some(SagaChoreographyEvent::SagaQuarantined {
                context,
                step,
                participant_id,
                ..
            }) = got
            else {
                panic!("expected SagaQuarantined delivered through bus.publish_strict");
            };
            assert_ne!(context.step_name.as_ref(), crate::TERMINAL_RESOLVER_STEP);
            assert_ne!(step.as_ref(), crate::TERMINAL_RESOLVER_STEP);
            assert_ne!(participant_id.as_ref(), crate::TERMINAL_RESOLVER_STEP);
            assert_eq!(participant_id.as_ref(), context.step_name.as_ref());
        }
    }

    #[test]
    fn round4_quarantine_support_run_read_failure_does_not_overwrite_completed() {
        use std::sync::atomic::AtomicBool;
        struct ReadFailStore {
            inner: Arc<InMemoryParticipantStore>,
            fail_read: Arc<AtomicBool>,
        }
        impl ParticipantStore for ReadFailStore {
            fn append_for_run(
                &self,
                c: &SagaContext,
                e: crate::ParticipantEvent,
            ) -> Result<u64, JournalError> {
                self.inner.append_for_run(c, e)
            }
            fn append_batch_for_run(
                &self,
                c: &SagaContext,
                e: Vec<crate::ParticipantEvent>,
            ) -> Result<Vec<u64>, JournalError> {
                self.inner.append_batch_for_run(c, e)
            }
            fn append_batch_for_run_if_unchanged(
                &self,
                c: &SagaContext,
                expected: Option<u64>,
                e: Vec<crate::ParticipantEvent>,
            ) -> Result<Option<Vec<u64>>, JournalError> {
                self.inner.append_batch_for_run_if_unchanged(c, expected, e)
            }
            fn read_for_saga_type(
                &self,
                t: &str,
                id: SagaId,
            ) -> Result<Vec<JournalEntry>, JournalError> {
                if self.fail_read.load(Ordering::SeqCst) {
                    return Err(JournalError::Storage("read outage".into()));
                }
                self.inner.read_for_saga_type(t, id)
            }
            fn prune_for_saga_type(&self, t: &str, id: SagaId) -> Result<(), JournalError> {
                self.inner.prune_for_saga_type(t, id)
            }
            fn check_and_mark_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<bool, JournalError> {
                self.inner.check_and_mark_for_run(c, k)
            }
            fn is_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<bool, JournalError> {
                self.inner.is_processed_for_run(c, k)
            }
            fn mark_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<(), JournalError> {
                self.inner.mark_processed_for_run(c, k)
            }
            fn remove_processed_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<(), JournalError> {
                self.inner.remove_processed_for_run(c, k)
            }
            fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
                self.inner.list_sagas()
            }
            fn admit_and_record_intent(
                &self,
                c: &SagaContext,
                k: &str,
                t: &str,
            ) -> Result<crate::StoreAdmission, JournalError> {
                self.inner.admit_and_record_intent(c, k, t)
            }
            fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
                self.inner.unresolved_saga_ids()
            }
            fn compact_terminal_detail(&self, l: usize) -> Result<usize, JournalError> {
                self.inner.compact_terminal_detail(l)
            }
            fn prune_resolved_before(&self, c: u64, l: usize) -> Result<usize, JournalError> {
                self.inner.prune_resolved_before(c, l)
            }
            fn max_run_start_millis(&self) -> Result<u64, JournalError> {
                self.inner.max_run_start_millis()
            }
        }

        let inner = Arc::new(InMemoryParticipantStore::new());
        let fail_read = Arc::new(AtomicBool::new(false));
        let mut support = SagaParticipantSupport::new(ReadFailStore {
            inner: Arc::clone(&inner),
            fail_read: Arc::clone(&fail_read),
        });
        let sid = SagaId::new(9401);
        let r1 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9401,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        inner
            .append_batch_for_run(
                &r1,
                vec![
                    crate::ParticipantEvent::ParticipantRunRecorded {
                        saga_type: r1.saga_type.clone(),
                        saga_started_at_millis: 100,
                        recorded_at_millis: 100,
                    },
                    crate::ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: r1.saga_type.clone(),
                        saga_started_at_millis: 100,
                        outcome: crate::ParticipantTerminalKind::Completed,
                        reason: "done".into(),
                        recorded_at_millis: 101,
                    },
                ],
            )
            .unwrap();

        // Enable read-only outage (writes still succeed).
        fail_read.store(true, Ordering::SeqCst);
        support
            .quarantine_support_run(
                &r1,
                "speculative outage quarantine",
                102,
                QuarantinePersistOptions {
                    loaded_entries: None,
                    loaded_analysis: None,
                    include_terminal_tombstone: true,
                    resolved_execution_id: None,
                    strict_persistence: false,
                    override_completed: false,
                    log_event_prefix: "round4_read_fail",
                },
            )
            .unwrap();

        assert!(
            support.has_unpersisted_quarantine_for_type("wf", sid),
            "volatile fence must be latched on read failure"
        );
        let stored = inner.read_for_saga_type("wf", sid).unwrap();
        assert!(
            !stored.iter().any(|e| matches!(
                e.event,
                crate::ParticipantEvent::Quarantined { .. }
                    | crate::ParticipantEvent::ParticipantTerminalRecorded {
                        outcome: crate::ParticipantTerminalKind::Quarantined,
                        ..
                    }
            )),
            "read failure must NOT blindly append Quarantined over Completed run: {stored:?}"
        );
        let analysis = crate::state_ext::analyze_entries(&stored, Some(&r1));
        assert_eq!(
            analysis.terminal_of(&r1).map(|(k, _)| k),
            Some(crate::ParticipantTerminalKind::Completed)
        );

        // Heal read outage and retry fence.
        fail_read.store(false, Ordering::SeqCst);
        let outcome = support
            .retry_unpersisted_quarantine_fence("wf", sid)
            .unwrap();
        assert_eq!(
            outcome,
            RetryQuarantineFenceOutcome::ClearedAlreadyCompleted
        );
        let r2 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9402,
            2,
            2,
            0,
            0,
            PeerId::default(),
            200,
            200,
        );
        let stored_after = inner.read_for_saga_type("wf", sid).unwrap();
        let analysis_r2 = crate::state_ext::analyze_entries(&stored_after, Some(&r2));
        assert!(analysis_r2.inspect_admission(&r2).is_admitted());
    }

    #[test]
    fn round4_non_override_quarantine_keeps_escalate_completed_fence() {
        let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        let sid = SagaId::new(9402);
        let r1 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9402,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        support
            .store
            .append_batch_for_run(
                &r1,
                vec![
                    crate::ParticipantEvent::ParticipantRunRecorded {
                        saga_type: r1.saga_type.clone(),
                        saga_started_at_millis: 100,
                        recorded_at_millis: 100,
                    },
                    crate::ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: r1.saga_type.clone(),
                        saga_started_at_millis: 100,
                        outcome: crate::ParticipantTerminalKind::Completed,
                        reason: "done".into(),
                        recorded_at_millis: 101,
                    },
                ],
            )
            .unwrap();
        support.apply_volatile_quarantine("wf", sid, "auth q", 102, Some(100), None);
        support
            .ensure_run_state("wf", sid)
            .record_unpersisted_fence(r1.clone(), "auth q".into(), 102, true);

        support
            .quarantine_support_run(
                &r1,
                "non-override call",
                103,
                QuarantinePersistOptions {
                    loaded_entries: None,
                    loaded_analysis: None,
                    include_terminal_tombstone: true,
                    resolved_execution_id: None,
                    strict_persistence: false,
                    override_completed: false,
                    log_event_prefix: "round4_keep_auth",
                },
            )
            .unwrap();

        let run = support.run_state("wf", sid).expect("run should exist");
        assert!(
            run.earliest_unpersisted_fence()
                .is_some_and(|f| f.escalate_completed),
            "non-override quarantine_support_run must NOT clear an escalate_completed fence"
        );
        assert!(run.is_quarantined());
    }

    #[test]
    fn round4_retry_speculative_fence_clears_when_run_started_at_advanced_to_run2() {
        let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        let sid = SagaId::new(9403);
        let r1 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9403,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        let r2 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9404,
            2,
            2,
            0,
            0,
            PeerId::default(),
            200,
            200,
        );
        let r3 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9405,
            3,
            3,
            0,
            0,
            PeerId::default(),
            300,
            300,
        );
        support
            .store
            .append_batch_for_run(
                &r1,
                vec![
                    crate::ParticipantEvent::ParticipantRunRecorded {
                        saga_type: r1.saga_type.clone(),
                        saga_started_at_millis: 100,
                        recorded_at_millis: 100,
                    },
                    crate::ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: r1.saga_type.clone(),
                        saga_started_at_millis: 100,
                        outcome: crate::ParticipantTerminalKind::Completed,
                        reason: "r1 done".into(),
                        recorded_at_millis: 101,
                    },
                ],
            )
            .unwrap();
        support
            .store
            .append_batch_for_run(
                &r2,
                vec![
                    crate::ParticipantEvent::ParticipantRunRecorded {
                        saga_type: r2.saga_type.clone(),
                        saga_started_at_millis: 200,
                        recorded_at_millis: 200,
                    },
                    crate::ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: r2.saga_type.clone(),
                        saga_started_at_millis: 200,
                        outcome: crate::ParticipantTerminalKind::Completed,
                        reason: "r2 done".into(),
                        recorded_at_millis: 201,
                    },
                ],
            )
            .unwrap();

        // Simulate speculative fence on R1 while volatile run_started_at_millis already advanced to R2 (200).
        support.apply_volatile_quarantine("wf", sid, "speculative r1", 202, Some(200), None);
        support
            .ensure_run_state("wf", sid)
            .record_unpersisted_fence(r1, "speculative r1".into(), 102, false);

        let outcome = support
            .retry_unpersisted_quarantine_fence("wf", sid)
            .unwrap();
        assert_eq!(
            outcome,
            RetryQuarantineFenceOutcome::ClearedAlreadyCompleted
        );
        let run = support.run_state("wf", sid).expect("run exists");
        assert!(!run.is_quarantined());
        assert_eq!(
            run.terminal_latch,
            Some(crate::ParticipantTerminalKind::Completed)
        );
        assert_eq!(run.run_started_at_millis, Some(200));

        let entries = support.store.read_for_saga_type("wf", sid).unwrap();
        let analysis = crate::state_ext::analyze_entries(&entries, Some(&r3));
        assert!(analysis.inspect_admission(&r3).is_admitted());
        assert!(
            support
                .unpersisted_fence_admission(&r3, &analysis)
                .is_none()
        );
    }

    #[test]
    fn round5_quarantine_support_run_promotes_secondary_on_completed_primary() {
        let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        let sid = SagaId::new(9501);
        let r1 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9501,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        let r2 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9502,
            2,
            2,
            0,
            0,
            PeerId::default(),
            200,
            200,
        );
        support
            .store
            .append_batch_for_run(
                &r1,
                vec![
                    crate::ParticipantEvent::ParticipantRunRecorded {
                        saga_type: r1.saga_type.clone(),
                        saga_started_at_millis: 100,
                        recorded_at_millis: 100,
                    },
                    crate::ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: r1.saga_type.clone(),
                        saga_started_at_millis: 100,
                        outcome: crate::ParticipantTerminalKind::Completed,
                        reason: "r1 done".into(),
                        recorded_at_millis: 101,
                    },
                ],
            )
            .unwrap();
        support.apply_volatile_quarantine("wf", sid, "r2 auth", 205, Some(200), None);
        let run = support.ensure_run_state("wf", sid);
        run.record_unpersisted_fence(r1.clone(), "spec r1".into(), 102, false);
        run.record_unpersisted_fence(r2.clone(), "r2 auth".into(), 205, true);

        support
            .quarantine_support_run(
                &r1,
                "spec r1 retry",
                103,
                QuarantinePersistOptions {
                    loaded_entries: None,
                    loaded_analysis: None,
                    include_terminal_tombstone: true,
                    resolved_execution_id: None,
                    strict_persistence: false,
                    override_completed: false,
                    log_event_prefix: "round5_promote",
                },
            )
            .unwrap();

        let run = support.run_state("wf", sid).expect("run exists");
        assert_eq!(
            run.earliest_unpersisted_fence()
                .map(|f| f.context.saga_started_at_millis),
            Some(200),
            "clearing speculative primary must promote secondary into primary"
        );
        assert_eq!(
            run.unpersisted_quarantine_fences.len(),
            1,
            "secondary slot must be empty after promotion"
        );
        assert!(run.is_quarantined());
    }

    #[test]
    fn round5_quarantine_support_run_clears_secondary_when_persisting_primary() {
        let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        let sid = SagaId::new(9502);
        let r1 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9503,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        let r2 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9504,
            2,
            2,
            0,
            0,
            PeerId::default(),
            200,
            200,
        );
        support
            .store
            .append_batch_for_run(
                &r1,
                vec![
                    crate::ParticipantEvent::ParticipantRunRecorded {
                        saga_type: r1.saga_type.clone(),
                        saga_started_at_millis: 100,
                        recorded_at_millis: 100,
                    },
                    crate::ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: r1.saga_type.clone(),
                        saga_started_at_millis: 100,
                        outcome: crate::ParticipantTerminalKind::Completed,
                        reason: "r1 done".into(),
                        recorded_at_millis: 101,
                    },
                ],
            )
            .unwrap();
        support.apply_volatile_quarantine("wf", sid, "r2 auth", 205, Some(200), None);
        let run = support.ensure_run_state("wf", sid);
        run.record_unpersisted_fence(r1.clone(), "spec r1".into(), 102, false);
        run.record_unpersisted_fence(r2, "r2 auth".into(), 205, true);

        support
            .quarantine_support_run(
                &r1,
                "override r1",
                104,
                QuarantinePersistOptions {
                    loaded_entries: None,
                    loaded_analysis: None,
                    include_terminal_tombstone: true,
                    resolved_execution_id: None,
                    strict_persistence: false,
                    override_completed: true,
                    log_event_prefix: "round5_clear_both",
                },
            )
            .unwrap();

        let run = support.run_state("wf", sid).expect("run exists");
        assert!(
            !run.has_unpersisted_fence(),
            "persisting primary quarantine must also clear secondary"
        );
    }

    #[test]
    fn round5_quarantine_support_run_persist_failed_records_newer_run_behind_speculative_primary() {
        struct FailWriteStore(InMemoryParticipantStore);
        impl ParticipantStore for FailWriteStore {
            fn append_for_run(
                &self,
                _: &SagaContext,
                _: crate::ParticipantEvent,
            ) -> Result<u64, JournalError> {
                Err(JournalError::Storage("write outage".into()))
            }
            fn append_batch_for_run(
                &self,
                _: &SagaContext,
                _: Vec<crate::ParticipantEvent>,
            ) -> Result<Vec<u64>, JournalError> {
                Err(JournalError::Storage("write outage".into()))
            }
            fn append_batch_for_run_if_unchanged(
                &self,
                _: &SagaContext,
                _: Option<u64>,
                _: Vec<crate::ParticipantEvent>,
            ) -> Result<Option<Vec<u64>>, JournalError> {
                Err(JournalError::Storage("write outage".into()))
            }
            fn read_for_saga_type(
                &self,
                t: &str,
                id: SagaId,
            ) -> Result<Vec<JournalEntry>, JournalError> {
                self.0.read_for_saga_type(t, id)
            }
            fn prune_for_saga_type(&self, t: &str, id: SagaId) -> Result<(), JournalError> {
                self.0.prune_for_saga_type(t, id)
            }
            fn check_and_mark_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<bool, JournalError> {
                self.0.check_and_mark_for_run(c, k)
            }
            fn is_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<bool, JournalError> {
                self.0.is_processed_for_run(c, k)
            }
            fn mark_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<(), JournalError> {
                self.0.mark_processed_for_run(c, k)
            }
            fn remove_processed_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<(), JournalError> {
                self.0.remove_processed_for_run(c, k)
            }
            fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
                self.0.list_sagas()
            }
            fn admit_and_record_intent(
                &self,
                c: &SagaContext,
                k: &str,
                t: &str,
            ) -> Result<crate::StoreAdmission, JournalError> {
                self.0.admit_and_record_intent(c, k, t)
            }
            fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
                self.0.unresolved_saga_ids()
            }
            fn compact_terminal_detail(&self, l: usize) -> Result<usize, JournalError> {
                self.0.compact_terminal_detail(l)
            }
            fn prune_resolved_before(&self, c: u64, l: usize) -> Result<usize, JournalError> {
                self.0.prune_resolved_before(c, l)
            }
            fn max_run_start_millis(&self) -> Result<u64, JournalError> {
                self.0.max_run_start_millis()
            }
        }
        let mut support =
            SagaParticipantSupport::new(FailWriteStore(InMemoryParticipantStore::new()));
        let sid = SagaId::new(9503);
        let r1 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9505,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        let r2 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9506,
            2,
            2,
            0,
            0,
            PeerId::default(),
            200,
            200,
        );
        support
            .ensure_run_state("wf", sid)
            .record_unpersisted_fence(r1, "spec r1".into(), 102, false);

        support
            .quarantine_support_run(
                &r2,
                "r2 auth outage",
                205,
                QuarantinePersistOptions {
                    loaded_entries: None,
                    loaded_analysis: None,
                    include_terminal_tombstone: true,
                    resolved_execution_id: None,
                    strict_persistence: false,
                    override_completed: true,
                    log_event_prefix: "round5_outage_r2",
                },
            )
            .unwrap();

        let run = support.run_state("wf", sid).expect("run exists");
        let secondary = run
            .unpersisted_quarantine_fences
            .get(1)
            .expect("newer run quarantine behind speculative primary must not be dropped");
        assert_eq!(secondary.context.saga_started_at_millis, 200);
        assert!(secondary.escalate_completed);
    }

    #[test]
    fn round5_unpersisted_fence_admission_filters_speculative_completed_secondary() {
        let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        let sid = SagaId::new(9504);
        let r1 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9507,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        let r2 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9508,
            2,
            2,
            0,
            0,
            PeerId::default(),
            200,
            200,
        );
        let r3 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9509,
            3,
            3,
            0,
            0,
            PeerId::default(),
            300,
            300,
        );
        for (ctx, ts) in [(&r1, 100), (&r2, 200)] {
            support
                .store
                .append_batch_for_run(
                    ctx,
                    vec![
                        crate::ParticipantEvent::ParticipantRunRecorded {
                            saga_type: ctx.saga_type.clone(),
                            saga_started_at_millis: ts,
                            recorded_at_millis: ts,
                        },
                        crate::ParticipantEvent::ParticipantTerminalRecorded {
                            saga_type: ctx.saga_type.clone(),
                            saga_started_at_millis: ts,
                            outcome: crate::ParticipantTerminalKind::Completed,
                            reason: "done".into(),
                            recorded_at_millis: ts + 1,
                        },
                    ],
                )
                .unwrap();
        }
        let run = support.ensure_run_state("wf", sid);
        run.record_unpersisted_fence(r1, "spec r1".into(), 102, false);
        run.record_unpersisted_fence(r2, "spec r2".into(), 202, false);

        let entries = support.store.read_for_saga_type("wf", sid).unwrap();
        let analysis = crate::state_ext::analyze_entries(&entries, Some(&r3));
        assert!(
            support
                .unpersisted_fence_admission(&r3, &analysis)
                .is_none(),
            "speculative secondary fence on durably Completed R2 must be filtered"
        );
    }

    #[test]
    fn round6_record_unpersisted_fence_preserves_earlier_run_behind_speculative_primary() {
        let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        let sid = SagaId::new(9601);
        let r1 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9601,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        let r2 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9602,
            2,
            2,
            0,
            0,
            PeerId::default(),
            200,
            200,
        );
        let r3 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9603,
            3,
            3,
            0,
            0,
            PeerId::default(),
            300,
            300,
        );
        for (ctx, ts, outcome) in [
            (&r1, 100, crate::ParticipantTerminalKind::Failed),
            (&r2, 200, crate::ParticipantTerminalKind::Completed),
        ] {
            support
                .store
                .append_batch_for_run(
                    ctx,
                    vec![
                        crate::ParticipantEvent::ParticipantRunRecorded {
                            saga_type: ctx.saga_type.clone(),
                            saga_started_at_millis: ts,
                            recorded_at_millis: ts,
                        },
                        crate::ParticipantEvent::ParticipantTerminalRecorded {
                            saga_type: ctx.saga_type.clone(),
                            saga_started_at_millis: ts,
                            outcome,
                            reason: "done".into(),
                            recorded_at_millis: ts + 1,
                        },
                    ],
                )
                .unwrap();
        }
        let run = support.ensure_run_state("wf", sid);
        run.record_unpersisted_fence(r2.clone(), "spec r2".into(), 202, false);
        run.record_unpersisted_fence(r1.clone(), "late r1 fail".into(), 203, false);

        let entries = support.store.read_for_saga_type("wf", sid).unwrap();
        let analysis = crate::state_ext::analyze_entries(&entries, Some(&r3));
        assert!(matches!(
            support.unpersisted_fence_admission(&r3, &analysis),
            Some(crate::state_ext::ParticipantAdmission::QuarantinedReuse {
                quarantined_started_at_millis: 100,
                ..
            })
        ));
        assert_eq!(
            support
                .retry_unpersisted_quarantine_fence("wf", sid)
                .unwrap(),
            RetryQuarantineFenceOutcome::PersistedQuarantine(100)
        );
        let entries = support.store.read_for_saga_type("wf", sid).unwrap();
        let analysis = crate::state_ext::analyze_entries(&entries, Some(&r1));
        assert_eq!(
            analysis.terminal_of(&r1).map(|(k, _)| k),
            Some(crate::ParticipantTerminalKind::Quarantined)
        );
        assert_eq!(
            analysis.terminal_of(&r2).map(|(k, _)| k),
            Some(crate::ParticipantTerminalKind::Completed)
        );
    }

    #[test]
    fn round6_record_unpersisted_fence_never_overwrites_or_drops_authoritative_fence() {
        let mk_ctx = |sid: SagaId, trace: u64, ts: u64| {
            SagaContext::from_parts_unchecked(
                sid,
                "wf",
                "step",
                trace,
                ts,
                ts,
                0,
                0,
                PeerId::default(),
                ts,
                ts,
            )
        };
        let seed_completed = |support: &SagaParticipantSupport<InMemoryParticipantStore>,
                              ctx: &SagaContext,
                              ts: u64| {
            support
                .store
                .append_batch_for_run(
                    ctx,
                    vec![
                        crate::ParticipantEvent::ParticipantRunRecorded {
                            saga_type: ctx.saga_type.clone(),
                            saga_started_at_millis: ts,
                            recorded_at_millis: ts,
                        },
                        crate::ParticipantEvent::ParticipantTerminalRecorded {
                            saga_type: ctx.saga_type.clone(),
                            saga_started_at_millis: ts,
                            outcome: crate::ParticipantTerminalKind::Completed,
                            reason: "done".into(),
                            recorded_at_millis: ts + 1,
                        },
                    ],
                )
                .unwrap();
        };

        // Subcase B: R1(false), R3(true), R2(false) -> persists R3.
        let mut support_b = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        let sid_b = SagaId::new(9602);
        let r1 = mk_ctx(sid_b, 9611, 100);
        let r2 = mk_ctx(sid_b, 9612, 200);
        let r3 = mk_ctx(sid_b, 9613, 300);
        seed_completed(&support_b, &r1, 100);
        seed_completed(&support_b, &r2, 200);
        seed_completed(&support_b, &r3, 300);
        {
            let run = support_b.ensure_run_state("wf", sid_b);
            run.record_unpersisted_fence(r1, "spec r1".into(), 102, false);
            run.record_unpersisted_fence(r3.clone(), "auth r3".into(), 302, true);
            run.record_unpersisted_fence(r2, "spec r2".into(), 202, false);
        }
        assert_eq!(
            support_b
                .retry_unpersisted_quarantine_fence("wf", sid_b)
                .unwrap(),
            RetryQuarantineFenceOutcome::PersistedQuarantine(300)
        );
        let entries_b = support_b.store.read_for_saga_type("wf", sid_b).unwrap();
        assert_eq!(
            crate::state_ext::analyze_entries(&entries_b, Some(&r3))
                .terminal_of(&r3)
                .map(|(k, _)| k),
            Some(crate::ParticipantTerminalKind::Quarantined)
        );

        // Subcase C: R1(false), R2(false), R3(true) -> persists R3.
        let mut support_c = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        let sid_c = SagaId::new(9603);
        let c1 = mk_ctx(sid_c, 9621, 100);
        let c2 = mk_ctx(sid_c, 9622, 200);
        let c3 = mk_ctx(sid_c, 9623, 300);
        seed_completed(&support_c, &c1, 100);
        seed_completed(&support_c, &c2, 200);
        seed_completed(&support_c, &c3, 300);
        {
            let run = support_c.ensure_run_state("wf", sid_c);
            run.record_unpersisted_fence(c1, "spec c1".into(), 102, false);
            run.record_unpersisted_fence(c2, "spec c2".into(), 202, false);
            run.record_unpersisted_fence(c3.clone(), "auth c3".into(), 302, true);
        }
        assert_eq!(
            support_c
                .retry_unpersisted_quarantine_fence("wf", sid_c)
                .unwrap(),
            RetryQuarantineFenceOutcome::PersistedQuarantine(300)
        );
        let entries_c = support_c.store.read_for_saga_type("wf", sid_c).unwrap();
        assert_eq!(
            crate::state_ext::analyze_entries(&entries_c, Some(&c3))
                .terminal_of(&c3)
                .map(|(k, _)| k),
            Some(crate::ParticipantTerminalKind::Quarantined)
        );
    }

    #[test]
    fn round6_unpersisted_fence_admission_prefers_exact_run_authoritative_secondary() {
        let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        let sid = SagaId::new(9604);
        let r1 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9631,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        let r2 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9632,
            2,
            2,
            0,
            0,
            PeerId::default(),
            200,
            200,
        );
        let r3 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9633,
            3,
            3,
            0,
            0,
            PeerId::default(),
            300,
            300,
        );
        for (ctx, ts, outcome) in [
            (&r1, 100, crate::ParticipantTerminalKind::Failed),
            (&r2, 200, crate::ParticipantTerminalKind::Completed),
        ] {
            support
                .store
                .append_batch_for_run(
                    ctx,
                    vec![
                        crate::ParticipantEvent::ParticipantRunRecorded {
                            saga_type: ctx.saga_type.clone(),
                            saga_started_at_millis: ts,
                            recorded_at_millis: ts,
                        },
                        crate::ParticipantEvent::ParticipantTerminalRecorded {
                            saga_type: ctx.saga_type.clone(),
                            saga_started_at_millis: ts,
                            outcome,
                            reason: "done".into(),
                            recorded_at_millis: ts + 1,
                        },
                    ],
                )
                .unwrap();
        }
        let run = support.ensure_run_state("wf", sid);
        run.record_unpersisted_fence(r1, "spec r1".into(), 102, false);
        run.record_unpersisted_fence(r2.clone(), "auth r2".into(), 202, true);

        let entries = support.store.read_for_saga_type("wf", sid).unwrap();
        let analysis_r2 = crate::state_ext::analyze_entries(&entries, Some(&r2));
        assert_eq!(
            support.unpersisted_fence_admission(&r2, &analysis_r2),
            Some(crate::state_ext::ParticipantAdmission::TerminalReplay {
                outcome: crate::ParticipantTerminalKind::Quarantined,
            })
        );
        let analysis_r3 = crate::state_ext::analyze_entries(&entries, Some(&r3));
        assert!(matches!(
            support.unpersisted_fence_admission(&r3, &analysis_r3),
            Some(crate::state_ext::ParticipantAdmission::QuarantinedReuse {
                quarantined_started_at_millis: 100,
                ..
            })
        ));
    }

    #[test]
    fn round7_retry_unpersisted_fence_persists_authoritative_secondary_after_primary_persists() {
        let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        let sid = SagaId::new(9701);
        let r1 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9701,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        let r2 = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step",
            9702,
            2,
            2,
            0,
            0,
            PeerId::default(),
            200,
            200,
        );
        for (ctx, ts, outcome) in [
            (&r1, 100, crate::ParticipantTerminalKind::Failed),
            (&r2, 200, crate::ParticipantTerminalKind::Completed),
        ] {
            support
                .store
                .append_batch_for_run(
                    ctx,
                    vec![
                        crate::ParticipantEvent::ParticipantRunRecorded {
                            saga_type: ctx.saga_type.clone(),
                            saga_started_at_millis: ts,
                            recorded_at_millis: ts,
                        },
                        crate::ParticipantEvent::ParticipantTerminalRecorded {
                            saga_type: ctx.saga_type.clone(),
                            saga_started_at_millis: ts,
                            outcome,
                            reason: "done".into(),
                            recorded_at_millis: ts + 1,
                        },
                    ],
                )
                .unwrap();
        }
        let run = support.ensure_run_state("wf", sid);
        run.record_unpersisted_fence(r1.clone(), "spec r1".into(), 102, false);
        run.record_unpersisted_fence(r2.clone(), "auth r2".into(), 202, true);

        assert_eq!(
            support
                .retry_unpersisted_quarantine_fence("wf", sid)
                .unwrap(),
            RetryQuarantineFenceOutcome::PersistedQuarantine(100)
        );
        assert!(
            !support.has_unpersisted_quarantine_for_type("wf", sid),
            "all fences must be drained after retry persists primary and authoritative secondary"
        );
        let entries = support.store.read_for_saga_type("wf", sid).unwrap();
        assert_eq!(
            crate::state_ext::analyze_entries(&entries, Some(&r1))
                .terminal_of(&r1)
                .map(|(k, _)| k),
            Some(crate::ParticipantTerminalKind::Quarantined),
            "R1 must be durably Quarantined"
        );
        assert_eq!(
            crate::state_ext::analyze_entries(&entries, Some(&r2))
                .terminal_of(&r2)
                .map(|(k, _)| k),
            Some(crate::ParticipantTerminalKind::Quarantined),
            "R2 authoritative fence must also be durably Quarantined"
        );
    }

    #[test]
    fn round7_record_unpersisted_fence_preserves_multiple_authoritative_fences() {
        let mk_ctx = |sid: SagaId, trace: u64, ts: u64| {
            SagaContext::from_parts_unchecked(
                sid,
                "wf",
                "step",
                trace,
                ts,
                ts,
                0,
                0,
                PeerId::default(),
                ts,
                ts,
            )
        };
        let seed_completed = |support: &SagaParticipantSupport<InMemoryParticipantStore>,
                              ctx: &SagaContext,
                              ts: u64| {
            support
                .store
                .append_batch_for_run(
                    ctx,
                    vec![
                        crate::ParticipantEvent::ParticipantRunRecorded {
                            saga_type: ctx.saga_type.clone(),
                            saga_started_at_millis: ts,
                            recorded_at_millis: ts,
                        },
                        crate::ParticipantEvent::ParticipantTerminalRecorded {
                            saga_type: ctx.saga_type.clone(),
                            saga_started_at_millis: ts,
                            outcome: crate::ParticipantTerminalKind::Completed,
                            reason: "done".into(),
                            recorded_at_millis: ts + 1,
                        },
                    ],
                )
                .unwrap();
        };

        for (case_idx, r1_first) in [(0u64, true), (1u64, false)] {
            let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
            let sid = SagaId::new(9710 + case_idx);
            let r1 = mk_ctx(sid, 9710 + case_idx * 10 + 1, 100);
            let r2 = mk_ctx(sid, 9710 + case_idx * 10 + 2, 200);
            seed_completed(&support, &r1, 100);
            seed_completed(&support, &r2, 200);
            {
                let run = support.ensure_run_state("wf", sid);
                if r1_first {
                    run.record_unpersisted_fence(r1.clone(), "auth r1".into(), 102, true);
                    run.record_unpersisted_fence(r2.clone(), "auth r2".into(), 202, true);
                } else {
                    run.record_unpersisted_fence(r2.clone(), "auth r2".into(), 202, true);
                    run.record_unpersisted_fence(r1.clone(), "auth r1".into(), 102, true);
                }
            }
            let entries_before = support.store.read_for_saga_type("wf", sid).unwrap();
            let analysis_r2 = crate::state_ext::analyze_entries(&entries_before, Some(&r2));
            assert_eq!(
                support.unpersisted_fence_admission(&r2, &analysis_r2),
                Some(crate::state_ext::ParticipantAdmission::TerminalReplay {
                    outcome: crate::ParticipantTerminalKind::Quarantined,
                }),
                "order r1_first={r1_first}: R2 authoritative fence must be retained for admission"
            );
            assert_eq!(
                support
                    .retry_unpersisted_quarantine_fence("wf", sid)
                    .unwrap(),
                RetryQuarantineFenceOutcome::PersistedQuarantine(100),
                "order r1_first={r1_first}: retry must report first persisted timestamp"
            );
            assert!(
                !support.has_unpersisted_quarantine_for_type("wf", sid),
                "order r1_first={r1_first}: all fences must be cleared"
            );
            let entries = support.store.read_for_saga_type("wf", sid).unwrap();
            assert_eq!(
                crate::state_ext::analyze_entries(&entries, Some(&r1))
                    .terminal_of(&r1)
                    .map(|(k, _)| k),
                Some(crate::ParticipantTerminalKind::Quarantined),
                "order r1_first={r1_first}: R1 must be durably Quarantined"
            );
            assert_eq!(
                crate::state_ext::analyze_entries(&entries, Some(&r2))
                    .terminal_of(&r2)
                    .map(|(k, _)| k),
                Some(crate::ParticipantTerminalKind::Quarantined),
                "order r1_first={r1_first}: R2 must be durably Quarantined"
            );
        }
    }

    #[test]
    fn round8_reconcile_cancelled_async_does_not_publish_quarantine_for_completed_run_after_read_recovers()
     {
        use std::sync::atomic::AtomicUsize;
        struct FailFirstReadStore {
            inner: InMemoryParticipantStore,
            remaining_read_failures: AtomicUsize,
        }
        impl ParticipantStore for FailFirstReadStore {
            fn append_for_run(
                &self,
                c: &SagaContext,
                e: crate::ParticipantEvent,
            ) -> Result<u64, JournalError> {
                self.inner.append_for_run(c, e)
            }
            fn append_batch_for_run(
                &self,
                c: &SagaContext,
                e: Vec<crate::ParticipantEvent>,
            ) -> Result<Vec<u64>, JournalError> {
                self.inner.append_batch_for_run(c, e)
            }
            fn append_batch_for_run_if_unchanged(
                &self,
                c: &SagaContext,
                expected: Option<u64>,
                e: Vec<crate::ParticipantEvent>,
            ) -> Result<Option<Vec<u64>>, JournalError> {
                self.inner.append_batch_for_run_if_unchanged(c, expected, e)
            }
            fn read_for_saga_type(
                &self,
                t: &str,
                id: SagaId,
            ) -> Result<Vec<JournalEntry>, JournalError> {
                let prev = self.remaining_read_failures.load(Ordering::SeqCst);
                if prev > 0
                    && self
                        .remaining_read_failures
                        .compare_exchange(prev, prev - 1, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                {
                    return Err(JournalError::Storage("transient read outage".into()));
                }
                self.inner.read_for_saga_type(t, id)
            }
            fn prune_for_saga_type(&self, t: &str, id: SagaId) -> Result<(), JournalError> {
                self.inner.prune_for_saga_type(t, id)
            }
            fn check_and_mark_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<bool, JournalError> {
                self.inner.check_and_mark_for_run(c, k)
            }
            fn is_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<bool, JournalError> {
                self.inner.is_processed_for_run(c, k)
            }
            fn mark_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<(), JournalError> {
                self.inner.mark_processed_for_run(c, k)
            }
            fn remove_processed_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<(), JournalError> {
                self.inner.remove_processed_for_run(c, k)
            }
            fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
                self.inner.list_sagas()
            }
            fn admit_and_record_intent(
                &self,
                c: &SagaContext,
                k: &str,
                t: &str,
            ) -> Result<crate::StoreAdmission, JournalError> {
                self.inner.admit_and_record_intent(c, k, t)
            }
            fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
                self.inner.unresolved_saga_ids()
            }
            fn compact_terminal_detail(&self, l: usize) -> Result<usize, JournalError> {
                self.inner.compact_terminal_detail(l)
            }
            fn prune_resolved_before(&self, c: u64, l: usize) -> Result<usize, JournalError> {
                self.inner.prune_resolved_before(c, l)
            }
            fn max_run_start_millis(&self) -> Result<u64, JournalError> {
                self.inner.max_run_start_millis()
            }
        }

        let sid = SagaId::new(9801);
        let ctx = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step_a",
            9801,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        let inner = InMemoryParticipantStore::new();
        inner
            .append_batch_for_run(
                &ctx,
                vec![
                    crate::ParticipantEvent::ParticipantRunRecorded {
                        saga_type: ctx.saga_type.clone(),
                        saga_started_at_millis: 100,
                        recorded_at_millis: 100,
                    },
                    crate::ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: ctx.saga_type.clone(),
                        saga_started_at_millis: 100,
                        outcome: crate::ParticipantTerminalKind::Completed,
                        reason: "done".into(),
                        recorded_at_millis: 101,
                    },
                ],
            )
            .unwrap();
        let mut support = SagaParticipantSupport::new(FailFirstReadStore {
            inner,
            remaining_read_failures: AtomicUsize::new(1),
        });
        let bus = crate::SagaChoreographyBus::new();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let cap_cb = Arc::clone(&captured);
        let _sub = bus
            .subscribe_checked_fn("wf", move |ev| {
                cap_cb.lock().unwrap().push(ev.clone());
                true
            })
            .unwrap();
        support.attach_bus(bus).unwrap();

        let guard = support.arm_async_in_flight_with_phase(
            &ctx,
            Some("worker_p".into()),
            AsyncCancelPhase::Step,
        );
        drop(guard);
        support.reconcile_cancelled_async();

        let published = captured.lock().unwrap();
        assert!(
            !published
                .iter()
                .any(|ev| matches!(ev, SagaChoreographyEvent::SagaQuarantined { .. })),
            "must not publish SagaQuarantined when recovered read observes Completed, got {published:?}"
        );
        let entries = support.store.read_for_saga_type("wf", sid).unwrap();
        assert_eq!(
            crate::state_ext::analyze_entries(&entries, Some(&ctx))
                .terminal_of(&ctx)
                .map(|(k, _)| k),
            Some(crate::ParticipantTerminalKind::Completed),
            "Completed run must remain Completed"
        );
    }

    #[test]
    fn round9_reconcile_cancelled_async_cleans_volatile_state_on_skipped_completed() {
        use std::sync::atomic::AtomicUsize;
        struct FailFirstReadStore {
            inner: InMemoryParticipantStore,
            remaining_read_failures: AtomicUsize,
        }
        impl ParticipantStore for FailFirstReadStore {
            fn append_for_run(
                &self,
                c: &SagaContext,
                e: crate::ParticipantEvent,
            ) -> Result<u64, JournalError> {
                self.inner.append_for_run(c, e)
            }
            fn append_batch_for_run(
                &self,
                c: &SagaContext,
                e: Vec<crate::ParticipantEvent>,
            ) -> Result<Vec<u64>, JournalError> {
                self.inner.append_batch_for_run(c, e)
            }
            fn append_batch_for_run_if_unchanged(
                &self,
                c: &SagaContext,
                expected: Option<u64>,
                e: Vec<crate::ParticipantEvent>,
            ) -> Result<Option<Vec<u64>>, JournalError> {
                self.inner.append_batch_for_run_if_unchanged(c, expected, e)
            }
            fn read_for_saga_type(
                &self,
                t: &str,
                id: SagaId,
            ) -> Result<Vec<JournalEntry>, JournalError> {
                let prev = self.remaining_read_failures.load(Ordering::SeqCst);
                if prev > 0
                    && self
                        .remaining_read_failures
                        .compare_exchange(prev, prev - 1, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                {
                    return Err(JournalError::Storage("transient read outage".into()));
                }
                self.inner.read_for_saga_type(t, id)
            }
            fn prune_for_saga_type(&self, t: &str, id: SagaId) -> Result<(), JournalError> {
                self.inner.prune_for_saga_type(t, id)
            }
            fn check_and_mark_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<bool, JournalError> {
                self.inner.check_and_mark_for_run(c, k)
            }
            fn is_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<bool, JournalError> {
                self.inner.is_processed_for_run(c, k)
            }
            fn mark_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<(), JournalError> {
                self.inner.mark_processed_for_run(c, k)
            }
            fn remove_processed_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<(), JournalError> {
                self.inner.remove_processed_for_run(c, k)
            }
            fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
                self.inner.list_sagas()
            }
            fn admit_and_record_intent(
                &self,
                c: &SagaContext,
                k: &str,
                t: &str,
            ) -> Result<crate::StoreAdmission, JournalError> {
                self.inner.admit_and_record_intent(c, k, t)
            }
            fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
                self.inner.unresolved_saga_ids()
            }
            fn compact_terminal_detail(&self, l: usize) -> Result<usize, JournalError> {
                self.inner.compact_terminal_detail(l)
            }
            fn prune_resolved_before(&self, c: u64, l: usize) -> Result<usize, JournalError> {
                self.inner.prune_resolved_before(c, l)
            }
            fn max_run_start_millis(&self) -> Result<u64, JournalError> {
                self.inner.max_run_start_millis()
            }
        }

        let sid = SagaId::new(9901);
        let ctx = SagaContext::from_parts_unchecked(
            sid,
            "wf",
            "step_a",
            9901,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        let inner = InMemoryParticipantStore::new();
        inner
            .append_batch_for_run(
                &ctx,
                vec![
                    crate::ParticipantEvent::ParticipantRunRecorded {
                        saga_type: ctx.saga_type.clone(),
                        saga_started_at_millis: 100,
                        recorded_at_millis: 100,
                    },
                    crate::ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: ctx.saga_type.clone(),
                        saga_started_at_millis: 100,
                        outcome: crate::ParticipantTerminalKind::Completed,
                        reason: "done".into(),
                        recorded_at_millis: 101,
                    },
                ],
            )
            .unwrap();
        let mut support = SagaParticipantSupport::new(FailFirstReadStore {
            inner,
            remaining_read_failures: AtomicUsize::new(1),
        });
        let bus = crate::SagaChoreographyBus::new();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let cap_cb = Arc::clone(&captured);
        let _sub = bus
            .subscribe_checked_fn("wf", move |ev| {
                cap_cb.lock().unwrap().push(ev.clone());
                true
            })
            .unwrap();
        support.attach_bus(bus).unwrap();

        let state = crate::SagaParticipantState::new(
            sid,
            "wf".into(),
            "step_a".into(),
            9901,
            1,
            PeerId::default(),
            100,
        )
        .trigger("dep", 100)
        .start_execution(100);
        {
            let run = support.ensure_run_state("wf", sid);
            run.run_started_at_millis = Some(100);
            run.state = Some(SagaStateEntry::Executing(state));
            run.dependency_fired = true;
            run.dependency_completions.insert("prev".into());
        }

        let guard = support.arm_async_in_flight_with_phase(
            &ctx,
            Some("worker_p".into()),
            AsyncCancelPhase::Step,
        );
        drop(guard);
        support.reconcile_cancelled_async();

        assert!(
            captured
                .lock()
                .unwrap()
                .iter()
                .all(|ev| !matches!(ev, SagaChoreographyEvent::SagaQuarantined { .. })),
            "must not emit SagaQuarantined when recovered read sees Completed"
        );
        let run = support.run_state("wf", sid);
        assert!(
            run.is_none_or(|r| {
                r.state.is_none()
                    && !r.dependency_fired
                    && r.dependency_completions.is_empty()
                    && !r.is_quarantined()
            }),
            "volatile state must converge cleanly on SkippedAlreadyCompleted (run.state/dependency_fired cleared, not quarantined)"
        );
    }

    #[test]
    fn round12_p1_2_reconcile_cancelled_async_mid_flight_effect_overrides_completed_and_records_authoritative_fence()
     {
        use std::sync::atomic::AtomicBool;
        struct ToggleWriteFailStore {
            inner: InMemoryParticipantStore,
            fail_writes: AtomicBool,
        }
        impl ParticipantStore for ToggleWriteFailStore {
            fn append_for_run(
                &self,
                c: &SagaContext,
                e: crate::ParticipantEvent,
            ) -> Result<u64, JournalError> {
                if self.fail_writes.load(Ordering::SeqCst) {
                    return Err(JournalError::Storage("write outage".into()));
                }
                self.inner.append_for_run(c, e)
            }
            fn append_batch_for_run(
                &self,
                c: &SagaContext,
                e: Vec<crate::ParticipantEvent>,
            ) -> Result<Vec<u64>, JournalError> {
                if self.fail_writes.load(Ordering::SeqCst) {
                    return Err(JournalError::Storage("write outage".into()));
                }
                self.inner.append_batch_for_run(c, e)
            }
            fn append_batch_for_run_if_unchanged(
                &self,
                c: &SagaContext,
                expected: Option<u64>,
                e: Vec<crate::ParticipantEvent>,
            ) -> Result<Option<Vec<u64>>, JournalError> {
                if self.fail_writes.load(Ordering::SeqCst) {
                    return Err(JournalError::Storage("write outage".into()));
                }
                self.inner.append_batch_for_run_if_unchanged(c, expected, e)
            }
            fn read_for_saga_type(
                &self,
                t: &str,
                id: SagaId,
            ) -> Result<Vec<JournalEntry>, JournalError> {
                self.inner.read_for_saga_type(t, id)
            }
            fn prune_for_saga_type(&self, t: &str, id: SagaId) -> Result<(), JournalError> {
                self.inner.prune_for_saga_type(t, id)
            }
            fn check_and_mark_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<bool, JournalError> {
                self.inner.check_and_mark_for_run(c, k)
            }
            fn is_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<bool, JournalError> {
                self.inner.is_processed_for_run(c, k)
            }
            fn mark_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<(), JournalError> {
                self.inner.mark_processed_for_run(c, k)
            }
            fn remove_processed_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<(), JournalError> {
                self.inner.remove_processed_for_run(c, k)
            }
            fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
                self.inner.list_sagas()
            }
            fn admit_and_record_intent(
                &self,
                c: &SagaContext,
                k: &str,
                t: &str,
            ) -> Result<crate::StoreAdmission, JournalError> {
                self.inner.admit_and_record_intent(c, k, t)
            }
            fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
                self.inner.unresolved_saga_ids()
            }
            fn compact_terminal_detail(&self, l: usize) -> Result<usize, JournalError> {
                self.inner.compact_terminal_detail(l)
            }
            fn prune_resolved_before(&self, c: u64, l: usize) -> Result<usize, JournalError> {
                self.inner.prune_resolved_before(c, l)
            }
            fn max_run_start_millis(&self) -> Result<u64, JournalError> {
                self.inner.max_run_start_millis()
            }
        }

        // Variant A: concurrent Completed in store with in_flight_effect = Some("charge")
        // must still quarantine & publish SagaQuarantined.
        let sid_a = SagaId::new(12_201);
        let ctx_a = SagaContext::from_parts_unchecked(
            sid_a,
            "wf",
            "step_a",
            12_201,
            1,
            1,
            0,
            0,
            PeerId::default(),
            100,
            100,
        );
        let inner_a = InMemoryParticipantStore::new();
        inner_a
            .append_batch_for_run(
                &ctx_a,
                vec![
                    crate::ParticipantEvent::ParticipantRunRecorded {
                        saga_type: ctx_a.saga_type.clone(),
                        saga_started_at_millis: 100,
                        recorded_at_millis: 100,
                    },
                    crate::ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: ctx_a.saga_type.clone(),
                        saga_started_at_millis: 100,
                        outcome: crate::ParticipantTerminalKind::Completed,
                        reason: "done".into(),
                        recorded_at_millis: 101,
                    },
                ],
            )
            .unwrap();
        let mut support_a = SagaParticipantSupport::new(inner_a);
        let bus_a = crate::SagaChoreographyBus::new();
        let captured_a = Arc::new(Mutex::new(Vec::new()));
        let cap_cb_a = Arc::clone(&captured_a);
        let _sub_a = bus_a
            .subscribe_checked_fn("wf", move |ev| {
                cap_cb_a.lock().unwrap().push(ev.clone());
                true
            })
            .unwrap();
        support_a.attach_bus(bus_a).unwrap();
        {
            let run = support_a.ensure_run_state("wf", sid_a);
            run.run_started_at_millis = Some(100);
            run.in_flight_effect = Some("charge".into());
        }
        let guard_a = support_a.arm_async_in_flight_with_phase(
            &ctx_a,
            Some("worker_p".into()),
            AsyncCancelPhase::Step,
        );
        drop(guard_a);
        support_a.reconcile_cancelled_async();
        assert!(
            captured_a
                .lock()
                .unwrap()
                .iter()
                .any(|ev| matches!(ev, SagaChoreographyEvent::SagaQuarantined { .. })),
            "mid-flight effect cancel with concurrent Completed must emit SagaQuarantined"
        );
        let entries_a = support_a.store.read_for_saga_type("wf", sid_a).unwrap();
        let analysis_a = crate::state_ext::analyze_entries(&entries_a, Some(&ctx_a));
        assert_eq!(
            analysis_a.tombstone_of(&ctx_a).map(|(k, _)| k),
            Some(crate::ParticipantTerminalKind::Quarantined),
            "mid-flight effect cancel must escalate concurrent Completed tombstone to Quarantined"
        );

        // Variant B: write outage during mid-flight effect cancel records escalate_completed = true
        // fence so a subsequent Completed tombstone does not clear it on retry.
        let sid_b = SagaId::new(12_202);
        let ctx_b = SagaContext::from_parts_unchecked(
            sid_b,
            "wf",
            "step_a",
            12_202,
            1,
            1,
            0,
            0,
            PeerId::default(),
            200,
            200,
        );
        let inner_b = InMemoryParticipantStore::new();
        inner_b
            .append_for_run(
                &ctx_b,
                crate::ParticipantEvent::ParticipantRunRecorded {
                    saga_type: ctx_b.saga_type.clone(),
                    saga_started_at_millis: 200,
                    recorded_at_millis: 200,
                },
            )
            .unwrap();
        let mut support_b = SagaParticipantSupport::new(ToggleWriteFailStore {
            inner: inner_b,
            fail_writes: AtomicBool::new(true),
        });
        {
            let run = support_b.ensure_run_state("wf", sid_b);
            run.run_started_at_millis = Some(200);
            run.in_flight_effect = Some("charge".into());
        }
        let guard_b = support_b.arm_async_in_flight_with_phase(
            &ctx_b,
            Some("worker_p".into()),
            AsyncCancelPhase::Step,
        );
        drop(guard_b);
        support_b.reconcile_cancelled_async();
        let run_b = support_b
            .run_state("wf", sid_b)
            .expect("run state must exist");
        assert!(run_b.is_quarantined(), "volatile state must be quarantined");
        assert!(
            run_b
                .earliest_unpersisted_fence()
                .is_some_and(|f| f.context.saga_started_at_millis == 200 && f.escalate_completed),
            "mid-flight effect cancel write outage must record escalate_completed=true fence"
        );
        support_b
            .store
            .inner
            .append_for_run(
                &ctx_b,
                crate::ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: ctx_b.saga_type.clone(),
                    saga_started_at_millis: 200,
                    outcome: crate::ParticipantTerminalKind::Completed,
                    reason: "concurrent".into(),
                    recorded_at_millis: 201,
                },
            )
            .unwrap();
        support_b.store.fail_writes.store(false, Ordering::SeqCst);
        support_b
            .retry_unpersisted_quarantine_fence("wf", sid_b)
            .unwrap();
        let entries_b = support_b.store.read_for_saga_type("wf", sid_b).unwrap();
        let analysis_b = crate::state_ext::analyze_entries(&entries_b, Some(&ctx_b));
        assert_eq!(
            analysis_b.tombstone_of(&ctx_b).map(|(k, _)| k),
            Some(crate::ParticipantTerminalKind::Quarantined),
            "authoritative fence from mid-flight effect cancel must escalate concurrent Completed on retry"
        );
    }

    #[test]
    fn track_completed_candidate_clears_orphan_queue_membership() {
        let mut support =
            SagaParticipantSupport::new(InMemoryParticipantStore::new()).with_latch_retention(4);
        let sid = SagaId::new(1101);
        support.record_saga_run_start_for_type("wf", sid, 100);
        assert_eq!(support.orphan_fifo.live_count, 1);
        assert_eq!(support.completed_fifo.live_count, 0);

        let completed = crate::SagaParticipantState::new(
            sid,
            "wf".into(),
            "step".into(),
            1101,
            1101,
            PeerId::default(),
            100,
        )
        .trigger("start", 100)
        .start_execution(101)
        .complete(vec![1], vec![2], 102);
        support.ensure_run_state("wf", sid).state = Some(SagaStateEntry::Completed(completed));
        support.track_completed_candidate("wf", sid);

        assert_eq!(
            support.completed_fifo.live_count, 1,
            "completed run must be tracked in completed_fifo"
        );
        assert_eq!(
            support.orphan_fifo.live_count, 0,
            "completed run must no longer count in orphan_fifo"
        );
    }
}
