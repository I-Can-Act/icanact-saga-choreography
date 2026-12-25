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

/// Allocation-free internal map key supporting borrowed `(&str, SagaId)` lookups.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScopeKey {
    saga_type: Box<str>,
    saga_id: SagaId,
}

impl ScopeKey {
    pub(crate) fn new(saga_type: &str, saga_id: SagaId) -> Self {
        Self {
            saga_type: saga_type.into(),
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

/// Consolidated per-`(saga_type, saga_id)` volatile state.
#[derive(Default)]
pub(crate) struct RunVolatileState {
    pub(crate) state: Option<SagaStateEntry>,
    pub(crate) dependency_completions: HashSet<Box<str>>,
    pub(crate) dependency_fired: bool,
    pub(crate) terminal_latched: bool,
    pub(crate) quarantined: bool,
    pub(crate) terminal_gen: Option<u64>,
    pub(crate) orphan_gen: Option<u64>,
    pub(crate) completed_gen: Option<u64>,
    pub(crate) run_started_at_millis: Option<u64>,
    pub(crate) accepted_step: Option<AcceptedWorkflowStep>,
    pub(crate) accepted_compensation: Option<AcceptedWorkflowCompensation>,
    pub(crate) in_flight_effect: Option<Box<str>>,
    pub(crate) resolved_steps: HashSet<StepExecutionId>,
}

impl RunVolatileState {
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
    }

    pub(crate) fn clear_accepted_and_effect(&mut self) {
        self.accepted_step = None;
        self.accepted_compensation = None;
        self.in_flight_effect = None;
    }

    pub(crate) fn is_only_run_marker(&self) -> bool {
        self.state.is_none()
            && self.dependency_completions.is_empty()
            && !self.dependency_fired
            && !self.terminal_latched
            && !self.quarantined
            && self.accepted_step.is_none()
            && self.accepted_compensation.is_none()
            && self.in_flight_effect.is_none()
            && self.resolved_steps.is_empty()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.run_started_at_millis.is_none() && self.is_only_run_marker()
    }

    pub(crate) fn is_evictable_orphan(&self) -> bool {
        !self.quarantined
            && !self.terminal_latched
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
        !self.quarantined
            && !self.terminal_latched
            && self.accepted_step.is_none()
            && self.accepted_compensation.is_none()
            && matches!(self.state, Some(SagaStateEntry::Completed(_)))
    }
}

/// Options controlling the unified [`SagaParticipantSupport::quarantine_support_run`] path.
pub(crate) struct QuarantinePersistOptions<'a> {
    pub(crate) loaded_entries: Option<&'a [JournalEntry]>,
    pub(crate) loaded_analysis: Option<&'a crate::state_ext::JournalAnalysis<'a>>,
    pub(crate) include_terminal_tombstone: bool,
    pub(crate) resolved_execution_id: Option<&'a StepExecutionId>,
    pub(crate) strict_persistence: bool,
    pub(crate) log_event_prefix: &'static str,
}

/// Tracked in-flight async execution allowing nested `run_async_phase_quarantined`
/// and `SagaIngress::async_*` frames without overwriting each other's flags.
pub(crate) struct ArmedAsyncExecution {
    key: ScopeKey,
    context: Option<SagaContext>,
    participant_id: Option<Box<str>>,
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
    pub(crate) terminal_saga_order: VecDeque<(ScopeKey, u64)>,
    pub(crate) terminal_live_count: usize,
    pub(crate) orphan_order: VecDeque<(ScopeKey, u64)>,
    pub(crate) orphan_live_count: usize,
    pub(crate) completed_order: VecDeque<(ScopeKey, u64)>,
    pub(crate) completed_live_count: usize,
    pub(crate) next_queue_gen: u64,
    pub(crate) active_accepted: HashSet<ScopeKey>,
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
            terminal_saga_order: VecDeque::new(),
            terminal_live_count: 0,
            orphan_order: VecDeque::new(),
            orphan_live_count: 0,
            completed_order: VecDeque::new(),
            completed_live_count: 0,
            next_queue_gen: 0,
            active_accepted: HashSet::new(),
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
            terminal_saga_order: VecDeque::new(),
            terminal_live_count: 0,
            orphan_order: VecDeque::new(),
            orphan_live_count: 0,
            completed_order: VecDeque::new(),
            completed_live_count: 0,
            next_queue_gen: 0,
            active_accepted: HashSet::new(),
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

    /// Returns a mutable reference to the underlying participant store.
    pub fn store_mut(&mut self) -> &mut S {
        &mut self.store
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
        self.terminal_saga_order.clear();
        self.terminal_live_count = 0;
        self.orphan_order.clear();
        self.orphan_live_count = 0;
        self.completed_order.clear();
        self.completed_live_count = 0;
        self.next_queue_gen = 0;
        self.active_accepted.clear();
        self.in_flight_async.clear();
    }

    fn bump_queue_gen(&mut self) -> u64 {
        self.next_queue_gen = self.next_queue_gen.wrapping_add(1);
        self.next_queue_gen
    }

    pub(crate) fn sync_active_accepted(&mut self, saga_type: &str, saga_id: SagaId) {
        let lookup: (&str, SagaId) = (saga_type, saga_id);
        let has = self
            .runs
            .get(&lookup as &dyn ScopeKeyRef)
            .is_some_and(RunVolatileState::has_active_accepted_for_polling);
        if has {
            if !self.active_accepted.contains(&lookup as &dyn ScopeKeyRef) {
                self.active_accepted
                    .insert(ScopeKey::new(saga_type, saga_id));
            }
        } else {
            self.active_accepted.remove(&lookup as &dyn ScopeKeyRef);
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
        self.arm_async_in_flight_inner(ScopeKey::new(saga_type, saga_id), None, None)
    }

    pub(crate) fn arm_async_in_flight_with_context(
        &mut self,
        context: &SagaContext,
        participant_id: Option<Box<str>>,
    ) -> InFlightAsyncGuard {
        self.arm_async_in_flight_inner(
            ScopeKey::new(&context.saga_type, context.saga_id),
            Some(context.clone()),
            participant_id,
        )
    }

    fn arm_async_in_flight_inner(
        &mut self,
        key: ScopeKey,
        context: Option<SagaContext>,
        participant_id: Option<Box<str>>,
    ) -> InFlightAsyncGuard {
        self.reconcile_cancelled_async();
        let flag = Arc::new(AtomicBool::new(false));
        self.in_flight_async.push(ArmedAsyncExecution {
            key,
            context,
            participant_id,
            cancelled: Arc::clone(&flag),
        });
        InFlightAsyncGuard {
            cancelled: Some(flag),
        }
    }

    fn is_cancelled_in_flight(&self, saga_type: &str, saga_id: SagaId) -> bool {
        self.in_flight_async.iter().any(|entry| {
            entry.key.saga_id() == saga_id
                && entry.key.saga_type() == saga_type
                && entry.cancelled.load(Ordering::Acquire)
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
            let Some(run) = self.runs.get_mut(&lookup as &dyn ScopeKeyRef) else {
                continue;
            };
            let cancelled_effect = run.in_flight_effect.take();
            if let Some(effect) = cancelled_effect.as_deref() {
                tracing::warn!(
                    target: "core::saga",
                    event = "async_effect_dispatch_cancelled",
                    saga_id = saga_id.get(),
                    saga_type,
                    effect = %effect
                );
            }
            let already_closed = run.quarantined || run.terminal_latched;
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
                        let already_completed = matches!(
                            analysis.tombstone_of(&ctx).map(|(k, _)| k),
                            Some(crate::ParticipantTerminalKind::Completed)
                        );
                        if !already_completed && (has_effect || ambiguous_durable) {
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
                } else if should_check_store
                    && has_effect
                    && let Some(ctx) = entry.context.clone()
                {
                    let reason: Box<str> = format!(
                        "async effect dispatch '{}' cancelled mid-flight",
                        cancelled_effect.as_deref().unwrap_or_default()
                    )
                    .into();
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
                    let _ = self.quarantine_support_run(
                        &q_ctx,
                        &reason,
                        now,
                        QuarantinePersistOptions {
                            loaded_entries: loaded_entries.as_deref(),
                            loaded_analysis: None,
                            include_terminal_tombstone: true,
                            resolved_execution_id: None,
                            strict_persistence: false,
                            log_event_prefix: "async_cancel_quarantine",
                        },
                    );
                    if let Some(bus) = &self.bus {
                        let event = SagaChoreographyEvent::SagaQuarantined {
                            context: q_ctx.clone(),
                            reason,
                            step: q_ctx.step_name.clone(),
                            participant_id,
                        };
                        match bus.publish_strict(event) {
                            Ok(stats) => {
                                self.mark_quarantine_published_if_delivered(&q_ctx, stats.delivered)
                            }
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

            let is_empty = if let Some(run) = self.runs.get_mut(&lookup as &dyn ScopeKeyRef) {
                if !run.quarantined && !run.terminal_latched && !has_accepted {
                    run.state = None;
                    run.dependency_fired = false;
                    run.dependency_completions.clear();
                }
                run.is_empty()
            } else {
                continue;
            };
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
            if entry.terminal_gen.is_some() {
                self.terminal_live_count = self.terminal_live_count.saturating_sub(1);
            }
            if entry.orphan_gen.is_some() {
                self.orphan_live_count = self.orphan_live_count.saturating_sub(1);
            }
            if entry.completed_gen.is_some() {
                self.completed_live_count = self.completed_live_count.saturating_sub(1);
            }
            if entry.has_accepted() {
                self.active_accepted.remove(&lookup as &dyn ScopeKeyRef);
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

    fn compact_queue_if_needed(
        queue: &mut VecDeque<(ScopeKey, u64)>,
        runs: &HashMap<ScopeKey, RunVolatileState>,
        cap: usize,
        gen_of: fn(&RunVolatileState) -> Option<u64>,
    ) {
        let threshold = cap.saturating_mul(4).max(16);
        if queue.len() > threshold {
            queue.retain(|(key, generation)| {
                runs.get(key)
                    .is_some_and(|r| gen_of(r) == Some(*generation))
            });
        }
    }

    pub(crate) fn track_orphan_candidate(&mut self, saga_type: &str, saga_id: SagaId) {
        let needs_push = self
            .run_state(saga_type, saga_id)
            .is_some_and(|run| run.is_evictable_orphan() && run.orphan_gen.is_none());
        if needs_push {
            let generation = self.bump_queue_gen();
            let key = ScopeKey::new(saga_type, saga_id);
            if let Some(run) = self.runs.get_mut(&key) {
                run.orphan_gen = Some(generation);
                self.orphan_live_count = self.orphan_live_count.saturating_add(1);
            }
            self.orphan_order.push_back((key, generation));
            Self::compact_queue_if_needed(
                &mut self.orphan_order,
                &self.runs,
                self.latch_retention_limit,
                |r| r.orphan_gen,
            );
        }
        self.evict_excess_orphans();
    }

    pub(crate) fn evict_excess_orphans(&mut self) {
        let cap = self.latch_retention_limit;
        while self.orphan_live_count > cap {
            let Some((candidate, generation)) = self.orphan_order.pop_front() else {
                self.orphan_live_count = 0;
                break;
            };
            let Some(run) = self.runs.get_mut(&candidate) else {
                continue;
            };
            if run.orphan_gen != Some(generation) {
                continue;
            }
            run.orphan_gen = None;
            self.orphan_live_count = self.orphan_live_count.saturating_sub(1);
            if run.is_evictable_orphan() {
                let had_accepted = run.has_accepted();
                self.runs.remove(&candidate);
                if had_accepted {
                    self.active_accepted.remove(&candidate);
                }
            }
        }
    }

    pub(crate) fn track_completed_candidate(&mut self, saga_type: &str, saga_id: SagaId) {
        let needs_push = self
            .run_state(saga_type, saga_id)
            .is_some_and(|run| run.is_evictable_completed() && run.completed_gen.is_none());
        if needs_push {
            let generation = self.bump_queue_gen();
            let key = ScopeKey::new(saga_type, saga_id);
            if let Some(run) = self.runs.get_mut(&key) {
                run.completed_gen = Some(generation);
                self.completed_live_count = self.completed_live_count.saturating_add(1);
            }
            self.completed_order.push_back((key, generation));
            Self::compact_queue_if_needed(
                &mut self.completed_order,
                &self.runs,
                self.latch_retention_limit,
                |r| r.completed_gen,
            );
        }
        self.evict_excess_completed();
    }

    pub(crate) fn evict_excess_completed(&mut self) {
        let cap = self.latch_retention_limit;
        while self.completed_live_count > cap {
            let Some((candidate, generation)) = self.completed_order.pop_front() else {
                self.completed_live_count = 0;
                break;
            };
            let Some(run) = self.runs.get_mut(&candidate) else {
                continue;
            };
            if run.completed_gen != Some(generation) {
                continue;
            }
            run.completed_gen = None;
            self.completed_live_count = self.completed_live_count.saturating_sub(1);
            if run.is_evictable_completed() {
                if run.orphan_gen.take().is_some() {
                    self.orphan_live_count = self.orphan_live_count.saturating_sub(1);
                }
                self.runs.remove(&candidate);
            }
        }
    }

    pub(crate) fn evict_excess_terminals(&mut self) {
        let cap = self.latch_retention_limit;
        while self.terminal_live_count > cap {
            let Some((evicted, generation)) = self.terminal_saga_order.pop_front() else {
                self.terminal_live_count = 0;
                break;
            };
            let Some(run) = self.runs.get_mut(&evicted) else {
                continue;
            };
            if run.terminal_gen != Some(generation) {
                continue;
            }
            run.terminal_gen = None;
            self.terminal_live_count = self.terminal_live_count.saturating_sub(1);
            if !run.quarantined {
                let had_accepted = run.has_accepted();
                if run.completed_gen.take().is_some() {
                    self.completed_live_count = self.completed_live_count.saturating_sub(1);
                }
                if run.orphan_gen.take().is_some() {
                    self.orphan_live_count = self.orphan_live_count.saturating_sub(1);
                }
                self.runs.remove(&evicted);
                if had_accepted {
                    self.active_accepted.remove(&evicted);
                }
            }
        }
    }

    pub(crate) fn latch_terminal_scope(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
        is_quarantined: bool,
    ) {
        let need_terminal_push;
        let dropped_orphan;
        let dropped_completed;
        let mut dropped_terminal = false;
        {
            let run = self.ensure_run_state(saga_type, saga_id);
            run.terminal_latched = true;
            run.clear_accepted_and_effect();
            dropped_orphan = run.orphan_gen.take().is_some();
            dropped_completed = run.completed_gen.take().is_some();
            if is_quarantined {
                run.quarantined = true;
                dropped_terminal = run.terminal_gen.take().is_some();
                if matches!(run.state, Some(SagaStateEntry::Completed(_)))
                    && let Some(entry) = run.state.take()
                {
                    run.state = Some(SagaStateEntry::Quarantined(
                        entry.into_quarantined("quarantined".into(), SagaContext::now_millis()),
                    ));
                }
                run.dependency_completions.clear();
                need_terminal_push = false;
            } else {
                need_terminal_push = !run.quarantined && run.terminal_gen.is_none();
            }
        }
        self.sync_active_accepted(saga_type, saga_id);
        if dropped_orphan {
            self.orphan_live_count = self.orphan_live_count.saturating_sub(1);
        }
        if dropped_completed {
            self.completed_live_count = self.completed_live_count.saturating_sub(1);
        }
        if dropped_terminal {
            self.terminal_live_count = self.terminal_live_count.saturating_sub(1);
        }
        if need_terminal_push {
            let generation = self.bump_queue_gen();
            let key = ScopeKey::new(saga_type, saga_id);
            if let Some(run) = self.runs.get_mut(&key) {
                run.terminal_gen = Some(generation);
                self.terminal_live_count = self.terminal_live_count.saturating_add(1);
            }
            self.terminal_saga_order.push_back((key, generation));
            Self::compact_queue_if_needed(
                &mut self.terminal_saga_order,
                &self.runs,
                self.latch_retention_limit,
                |r| r.terminal_gen,
            );
            self.evict_excess_terminals();
        }
        self.evict_excess_orphans();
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
        self.latch_terminal_scope(saga_type, saga_id, true);
    }

    /// Unified volatile terminal finalization for `retain_terminal_from_analysis_strict`.
    pub(crate) fn finalize_volatile_terminal(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
        started_at_millis: u64,
        is_quarantined: bool,
        reason: &str,
        at_millis: u64,
    ) {
        if is_quarantined {
            self.apply_volatile_quarantine(
                saga_type,
                saga_id,
                reason,
                at_millis,
                Some(started_at_millis),
                None,
            );
        } else {
            self.ensure_run_state(saga_type, saga_id)
                .run_started_at_millis = Some(started_at_millis);
            self.latch_terminal_scope(saga_type, saga_id, false);
        }
    }

    pub(crate) fn unlatch_terminal_scope(&mut self, saga_type: &str, saga_id: SagaId) {
        if let Some(run) = self.run_state_mut(saga_type, saga_id) {
            run.terminal_latched = false;
            run.quarantined = false;
            if run.terminal_gen.take().is_some() {
                self.terminal_live_count = self.terminal_live_count.saturating_sub(1);
            }
        }
        if !self.maybe_remove_if_empty(saga_type, saga_id) {
            self.track_orphan_candidate(saga_type, saga_id);
        }
    }

    /// Evicts a volatile quarantined run entry after operator reconciliation.
    /// Returns `true` only when a quarantined entry was removed; active and
    /// ordinary-terminal entries are left untouched.
    pub fn evict_reconciled_quarantine(&mut self, saga_type: &str, saga_id: SagaId) -> bool {
        let is_quarantined = self
            .run_state(saga_type, saga_id)
            .is_some_and(|run| run.quarantined);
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
    ) -> Result<(), JournalError> {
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
        let batch = if let Some(analysis) = opts.loaded_analysis {
            crate::helpers::build_quarantine_batch_from_analysis(
                Some(analysis),
                context,
                reason,
                at_millis,
                opts.include_terminal_tombstone,
            )
        } else {
            let entries_slice = opts.loaded_entries.or(fetched.as_deref());
            crate::helpers::build_quarantine_batch_from_entries(
                entries_slice,
                context,
                reason,
                at_millis,
                opts.include_terminal_tombstone,
            )
        };
        if !batch.is_empty()
            && let Err(error) = self.store.append_batch_for_run(context, batch)
        {
            if opts.strict_persistence {
                return Err(error);
            }
            tracing::error!(
                target: "core::saga",
                event = %format!("{}_persistence_failed", opts.log_event_prefix),
                saga_id = context.saga_id.get(),
                reason = %reason,
                error = %error
            );
        }

        // Cross-run coherent volatile quarantine (PB-04.4):
        // - `None` or `started == target`: transition state to Quarantined, clear accepted work,
        //   record target run token, latch quarantined.
        // - `started < target`: transition/clear older run state coherently so active Run 1 is
        //   never left tagged with Run 2's timestamp, clear accepted work & stale resolved_steps,
        //   advance run token to target, latch quarantined.
        // - `started > target`: keep the newer run token (never downgrade), AND fence the active
        //   successor cleanly by transitioning state to Quarantined, clearing accepted work, and
        //   latching quarantined (matching PB-04.2 / resolver family quarantine).
        self.apply_volatile_quarantine(
            &context.saga_type,
            context.saga_id,
            reason,
            at_millis,
            Some(context.saga_started_at_millis),
            opts.resolved_execution_id,
        );
        Ok(())
    }

    pub(crate) fn mark_quarantine_published_if_delivered(
        &self,
        context: &SagaContext,
        delivered: u32,
    ) {
        if delivered > 0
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
    pub fn accepted_step_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Option<&AcceptedWorkflowStep> {
        if self.is_cancelled_in_flight(saga_type, saga_id) {
            return None;
        }
        self.run_state(saga_type, saga_id)
            .and_then(|run| run.accepted_step.as_ref())
    }

    /// Returns the active accepted compensation for `(saga_type, saga_id)`, unless its in-flight async call was cancelled.
    pub fn accepted_compensation_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Option<&AcceptedWorkflowCompensation> {
        if self.is_cancelled_in_flight(saga_type, saga_id) {
            return None;
        }
        self.run_state(saga_type, saga_id)
            .and_then(|run| run.accepted_compensation.as_ref())
    }

    pub(crate) fn prune_orphan_run_markers(&mut self) {
        let mut orphan_removed = 0usize;
        let mut terminal_removed = 0usize;
        let mut completed_removed = 0usize;
        let mut removed_accepted = false;
        self.runs.retain(|_, run| {
            let keep = !run.is_only_run_marker();
            if !keep {
                if run.orphan_gen.is_some() {
                    orphan_removed += 1;
                }
                if run.terminal_gen.is_some() {
                    terminal_removed += 1;
                }
                if run.completed_gen.is_some() {
                    completed_removed += 1;
                }
                if run.has_accepted() {
                    removed_accepted = true;
                }
            }
            keep
        });
        self.orphan_live_count = self.orphan_live_count.saturating_sub(orphan_removed);
        self.terminal_live_count = self.terminal_live_count.saturating_sub(terminal_removed);
        self.completed_live_count = self.completed_live_count.saturating_sub(completed_removed);
        if orphan_removed > 0 {
            Self::compact_queue_if_needed(
                &mut self.orphan_order,
                &self.runs,
                self.latch_retention_limit,
                |r| r.orphan_gen,
            );
        }
        if completed_removed > 0 {
            Self::compact_queue_if_needed(
                &mut self.completed_order,
                &self.runs,
                self.latch_retention_limit,
                |r| r.completed_gen,
            );
        }
        if removed_accepted {
            self.active_accepted.retain(|k| self.runs.contains_key(k));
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

    /// Attaches the choreography bus used by `publish`.
    pub fn attach_bus(&mut self, bus: SagaChoreographyBus) {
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
                tracing::warn!(
                    target: "core::saga",
                    event = "duplicate_participant_store_namespace_attached",
                    env_id = %ns_id.0,
                    namespace = %ns_id.1,
                    "another live SagaParticipantSupport is already attached with the same durable store namespace; participant_key collisions may occur"
                );
            } else if !same_instance {
                let token = Arc::new(());
                guard.insert(ns_id, Arc::downgrade(&token));
                self.namespace_lease = Some(token);
            }
        }
        self.bus = Some(bus);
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

    /// Iterates over all active, non-cancelled accepted forward workflow steps.
    pub fn accepted_workflow_steps(&self) -> impl Iterator<Item = &AcceptedWorkflowStep> {
        self.runs.iter().filter_map(|(key, run)| {
            if self.is_cancelled_in_flight(key.saga_type(), key.saga_id()) {
                None
            } else {
                run.accepted_step.as_ref()
            }
        })
    }

    /// Iterates over all active, non-cancelled accepted workflow compensations.
    pub fn accepted_workflow_compensations(
        &self,
    ) -> impl Iterator<Item = &AcceptedWorkflowCompensation> {
        self.runs.iter().filter_map(|(key, run)| {
            if self.is_cancelled_in_flight(key.saga_type(), key.saga_id()) {
                None
            } else {
                run.accepted_compensation.as_ref()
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

    /// Returns the total count of resolved step execution identifiers tracked in memory.
    pub fn resolved_workflow_step_count(&self) -> usize {
        self.runs.values().map(|run| run.resolved_steps.len()).sum()
    }

    /// Returns `true` if `(saga_type, saga_id)` is currently latched as terminal.
    pub fn is_terminal_latched_for_type(&self, saga_type: &str, saga_id: SagaId) -> bool {
        self.run_state(saga_type, saga_id)
            .is_some_and(|run| run.terminal_latched)
    }

    /// Returns the count of volatile runs currently latched as terminal.
    pub fn terminal_latched_count(&self) -> usize {
        self.runs
            .values()
            .filter(|run| run.terminal_latched)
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
            .field("terminal_saga_order_len", &self.terminal_saga_order.len())
            .field("orphan_order_len", &self.orphan_order.len())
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
}

/// Convenience methods for participants that embed [`SagaParticipantSupport`].
pub trait SagaParticipantSupportExt: HasSagaParticipantSupport {
    /// Attaches a choreography bus to the embedded saga support instance.
    fn attach_saga_bus(&mut self, bus: SagaChoreographyBus) {
        self.saga_support_mut().attach_bus(bus);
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
        support.latch_terminal_scope("alpha_flow", saga_id, false);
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
        let ctx = SagaContext::from_parts(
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
        support.latch_terminal_scope("wf", qid, true);
        assert!(support.accepted_step_for_type("wf", qid).is_none());
        assert!(support.active_accepted.is_empty());
        assert!(support.is_terminal_latched_for_type("wf", qid));
    }

    #[test]
    fn quarantine_latch_transitions_completed_and_clears_deps_and_cross_run_coherency() {
        let mut support =
            SagaParticipantSupport::new(InMemoryParticipantStore::new()).with_latch_retention(2);
        let sid = SagaId::new(77);
        let r1 = SagaContext::from_parts(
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
        support.latch_terminal_scope("wf", sid, true);
        assert!(matches!(
            support.saga_state_for_type("wf", sid),
            Some(SagaStateEntry::Quarantined(_))
        ));
        assert!(support.dependency_completions_for_type("wf", sid).is_none());

        // Newer run quarantine while older run state is active transitions coherently.
        let sid2 = SagaId::new(78);
        let r_old = SagaContext::from_parts(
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
        let r_new = SagaContext::from_parts(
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
        assert_eq!(support.orphan_live_count, 1);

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
        support.attach_bus(bus);
        let published = support.publish(SagaChoreographyEvent::SagaCompleted {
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
        let ctx1 = SagaContext::from_parts(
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
        support.latch_terminal_scope("wf", s1, false);
        assert!(support.accepted_step_for_type("wf", s1).is_none());
        assert!(support.active_accepted.is_empty());

        // PB-07: Nested async guards keep independent flags, and healthy accepted step survives drop.
        let s2 = SagaId::new(102);
        let ctx2 = SagaContext::from_parts(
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
        support.latch_terminal_scope("wf", sq, true);
        assert!(!support.evict_reconciled_quarantine("wf", s1)); // ordinary terminal kept
        assert!(!support.evict_reconciled_quarantine("wf", s2)); // active kept
        assert!(support.evict_reconciled_quarantine("wf", sq)); // quarantined evicted
        assert!(!support.evict_reconciled_quarantine("wf", sq));

        // PB-10a: unlatch_terminal_scope tracks remaining non-empty entries as orphan candidates.
        let su = SagaId::new(301);
        support.ensure_run_state("wf", su).run_started_at_millis = Some(999);
        support.latch_terminal_scope("wf", su, false);
        support.unlatch_terminal_scope("wf", su);
        assert!(
            support
                .run_state("wf", su)
                .is_some_and(|r| r.orphan_gen.is_some())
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
        support.attach_bus(bus);
        let sid = SagaId::new(401);
        let ctx = SagaContext::from_parts(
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
}
