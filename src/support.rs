//! First-class embedded saga support for participants.

use std::borrow::Borrow;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use icanact_core::local::PublishStats;

use crate::{
    AcceptedStepPolicy, ParticipantStore, SagaBusPublishError, SagaChoreographyBus,
    SagaChoreographyEvent, SagaContext, SagaId, SagaStateEntry, StepExecutionId,
};

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SagaSupportPublishError {
    #[error("saga bus is not attached")]
    BusNotAttached,
    #[error("saga bus strict publish failed: {0}")]
    PublishFailed(#[from] SagaBusPublishError),
}

#[derive(Clone, Debug)]
pub struct AcceptedWorkflowStep {
    pub context: SagaContext,
    pub participant_id: Box<str>,
    pub execution_id: StepExecutionId,
    pub policy: AcceptedStepPolicy,
    pub saga_input: Vec<u8>,
    pub compensation_data: Vec<u8>,
    pub accepted_at_millis: u64,
    pub deadline_at_millis: u64,
    pub hard_deadline_at_millis: u64,
}

#[derive(Clone, Debug)]
pub struct AcceptedWorkflowCompensation {
    pub context: SagaContext,
    pub participant_id: Box<str>,
    pub execution_id: StepExecutionId,
    pub policy: AcceptedStepPolicy,
    /// Original workflow input needed to rebuild participant-owned volatile projections.
    pub saga_input: Vec<u8>,
    /// Exact compensation input used when this accepted compensation was started.
    pub compensation_data: Vec<u8>,
    pub accepted_at_millis: u64,
    pub deadline_at_millis: u64,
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
    pub(crate) in_terminal_queue: bool,
    pub(crate) in_orphan_queue: bool,
    pub(crate) run_started_at_millis: Option<u64>,
    pub(crate) accepted_step: Option<AcceptedWorkflowStep>,
    pub(crate) accepted_compensation: Option<AcceptedWorkflowCompensation>,
    pub(crate) resolved_steps: HashSet<StepExecutionId>,
}

impl RunVolatileState {
    pub(crate) fn clear_run_tracking(&mut self) {
        self.state = None;
        self.dependency_completions.clear();
        self.dependency_fired = false;
        self.accepted_step = None;
        self.accepted_compensation = None;
        self.resolved_steps.clear();
    }

    pub(crate) fn drop_payload_buffers(&mut self) {
        if let Some(step) = self.accepted_step.as_mut() {
            step.saga_input = Vec::new();
            step.compensation_data = Vec::new();
        }
        if let Some(comp) = self.accepted_compensation.as_mut() {
            comp.saga_input = Vec::new();
            comp.compensation_data = Vec::new();
        }
    }

    pub(crate) fn is_only_run_marker(&self) -> bool {
        self.state.is_none()
            && self.dependency_completions.is_empty()
            && !self.dependency_fired
            && !self.terminal_latched
            && !self.quarantined
            && self.accepted_step.is_none()
            && self.accepted_compensation.is_none()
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
}

/// Drop guard signaling that an async participant step/dispatch/compensation future
/// was cancelled/dropped before completing.
pub(crate) struct InFlightAsyncGuard {
    cancelled: Option<Arc<AtomicBool>>,
}

impl InFlightAsyncGuard {
    pub(crate) fn disarm(&mut self) {
        self.cancelled = None;
    }
}

impl Drop for InFlightAsyncGuard {
    fn drop(&mut self) {
        if let Some(flag) = self.cancelled.take() {
            flag.store(true, Ordering::Release);
        }
    }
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
    pub(crate) terminal_saga_order: VecDeque<ScopeKey>,
    pub(crate) orphan_order: VecDeque<ScopeKey>,
    pub(crate) latch_retention_limit: usize,
    pub(crate) in_flight_async: Option<(ScopeKey, Arc<AtomicBool>)>,
    pub(crate) store: S,
    pub(crate) startup_recovery_events: Vec<SagaChoreographyEvent>,
    pub(crate) bus: Option<SagaChoreographyBus>,
    pub(crate) high_water_error: Option<Box<str>>,
}

impl<S> SagaParticipantSupport<S>
where
    S: ParticipantStore,
{
    pub fn try_new(store: S) -> Result<Self, crate::JournalError> {
        let high_water = store.max_run_start_millis()?;
        SagaContext::observe_durable_high_water_millis(high_water)
            .map_err(|error| crate::JournalError::Storage(error.into()))?;
        Ok(Self {
            runs: HashMap::new(),
            terminal_saga_order: VecDeque::new(),
            orphan_order: VecDeque::new(),
            latch_retention_limit: default_latch_retention_limit(),
            in_flight_async: None,
            store,
            startup_recovery_events: Vec::new(),
            bus: None,
            high_water_error: None,
        })
    }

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
            orphan_order: VecDeque::new(),
            latch_retention_limit: default_latch_retention_limit(),
            in_flight_async: None,
            store,
            startup_recovery_events: Vec::new(),
            bus: None,
            high_water_error,
        }
    }

    #[must_use]
    pub fn with_latch_retention(mut self, limit: usize) -> Self {
        self.latch_retention_limit = limit.max(1);
        self
    }

    pub fn latch_retention_limit(&self) -> usize {
        self.latch_retention_limit
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    pub fn store_mut(&mut self) -> &mut S {
        &mut self.store
    }

    pub fn bus(&self) -> Option<&SagaChoreographyBus> {
        self.bus.as_ref()
    }

    pub fn high_water_error(&self) -> Option<&str> {
        self.high_water_error.as_deref()
    }

    pub fn clear_volatile_state(&mut self) {
        self.runs.clear();
        self.terminal_saga_order.clear();
        self.orphan_order.clear();
        self.in_flight_async = None;
    }

    pub(crate) fn arm_async_in_flight(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> InFlightAsyncGuard {
        self.reconcile_cancelled_async();
        let flag = Arc::new(AtomicBool::new(false));
        self.in_flight_async = Some((ScopeKey::new(saga_type, saga_id), Arc::clone(&flag)));
        InFlightAsyncGuard {
            cancelled: Some(flag),
        }
    }

    pub(crate) fn clear_async_in_flight(&mut self) {
        self.in_flight_async = None;
    }

    fn is_cancelled_in_flight(&self, saga_type: &str, saga_id: SagaId) -> bool {
        matches!(
            &self.in_flight_async,
            Some((key, flag))
                if key.saga_id() == saga_id
                    && key.saga_type() == saga_type
                    && flag.load(Ordering::Acquire)
        )
    }

    /// Clears half-baked volatile state left behind if a previous async step,
    /// dispatch, or compensation future was dropped while suspended.
    pub(crate) fn reconcile_cancelled_async(&mut self) {
        let cancelled = matches!(
            &self.in_flight_async,
            Some((_, flag)) if flag.load(Ordering::Acquire)
        );
        if !cancelled {
            return;
        }
        let Some((key, _)) = self.in_flight_async.take() else {
            return;
        };
        let lookup: (&str, SagaId) = (key.saga_type(), key.saga_id());
        if let Some(run) = self.runs.get_mut(&lookup as &dyn ScopeKeyRef) {
            if !run.quarantined && !run.terminal_latched {
                run.state = None;
                run.dependency_fired = false;
                run.dependency_completions.clear();
                run.accepted_step = None;
                run.accepted_compensation = None;
            }
            if run.is_empty() {
                self.runs.remove(&lookup as &dyn ScopeKeyRef);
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
            if entry.in_terminal_queue {
                self.terminal_saga_order
                    .retain(|k| !(k.saga_id() == saga_id && k.saga_type() == saga_type));
            }
            if entry.in_orphan_queue {
                self.orphan_order
                    .retain(|k| !(k.saga_id() == saga_id && k.saga_type() == saga_type));
            }
        }
        removed
    }

    pub(crate) fn maybe_remove_if_empty(&mut self, saga_type: &str, saga_id: SagaId) {
        let empty = self
            .run_state(saga_type, saga_id)
            .is_some_and(RunVolatileState::is_empty);
        if empty {
            let _ = self.remove_run_state(saga_type, saga_id);
        }
    }

    pub(crate) fn track_orphan_candidate(&mut self, saga_type: &str, saga_id: SagaId) {
        let needs_push = self
            .run_state(saga_type, saga_id)
            .is_some_and(|run| run.is_evictable_orphan() && !run.in_orphan_queue);
        if needs_push {
            let key = ScopeKey::new(saga_type, saga_id);
            if let Some(run) = self.runs.get_mut(&key) {
                run.in_orphan_queue = true;
            }
            self.orphan_order.push_back(key);
        }
        self.evict_excess_orphans();
    }

    pub(crate) fn evict_excess_orphans(&mut self) {
        let cap = self.latch_retention_limit;
        let mut checked = 0usize;
        while self.orphan_order.len() > cap && checked < self.orphan_order.len() {
            let Some(candidate) = self.orphan_order.pop_front() else {
                break;
            };
            let evict = match self.runs.get_mut(&candidate) {
                Some(run) if run.is_evictable_orphan() => {
                    run.in_orphan_queue = false;
                    true
                }
                Some(run) => {
                    run.in_orphan_queue = false;
                    false
                }
                None => false,
            };
            if evict {
                self.runs.remove(&candidate);
            } else {
                checked = checked.saturating_add(1);
            }
        }
    }

    pub(crate) fn evict_excess_terminals(&mut self) {
        let cap = self.latch_retention_limit;
        while self.terminal_saga_order.len() > cap {
            let Some(evicted) = self.terminal_saga_order.pop_front() else {
                break;
            };
            let should_remove = self
                .runs
                .get_mut(&evicted)
                .map(|run| {
                    run.in_terminal_queue = false;
                    !run.quarantined
                })
                .unwrap_or(false);
            if should_remove {
                self.runs.remove(&evicted);
            }
        }
    }

    pub(crate) fn latch_terminal_scope(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
        is_quarantined: bool,
    ) {
        let was_in_terminal_queue;
        let was_in_orphan_queue;
        let need_terminal_push;
        {
            let run = self.ensure_run_state(saga_type, saga_id);
            run.terminal_latched = true;
            was_in_terminal_queue = run.in_terminal_queue;
            was_in_orphan_queue = run.in_orphan_queue;
            run.in_orphan_queue = false;
            if is_quarantined {
                run.quarantined = true;
                run.in_terminal_queue = false;
                run.drop_payload_buffers();
                need_terminal_push = false;
            } else if !run.quarantined && !run.in_terminal_queue {
                run.in_terminal_queue = true;
                need_terminal_push = true;
            } else {
                need_terminal_push = false;
            }
        }
        if was_in_orphan_queue {
            self.orphan_order
                .retain(|k| !(k.saga_id() == saga_id && k.saga_type() == saga_type));
        }
        if is_quarantined && was_in_terminal_queue {
            self.terminal_saga_order
                .retain(|k| !(k.saga_id() == saga_id && k.saga_type() == saga_type));
        }
        if need_terminal_push {
            self.terminal_saga_order
                .push_back(ScopeKey::new(saga_type, saga_id));
            self.evict_excess_terminals();
        }
        self.evict_excess_orphans();
    }

    pub(crate) fn unlatch_terminal_scope(&mut self, saga_type: &str, saga_id: SagaId) {
        let was_in_queue = if let Some(run) = self.run_state_mut(saga_type, saga_id) {
            run.terminal_latched = false;
            run.quarantined = false;
            std::mem::take(&mut run.in_terminal_queue)
        } else {
            false
        };
        if was_in_queue {
            self.terminal_saga_order
                .retain(|k| !(k.saga_id() == saga_id && k.saga_type() == saga_type));
        }
        self.maybe_remove_if_empty(saga_type, saga_id);
    }

    pub fn saga_state_for_type(&self, saga_type: &str, saga_id: SagaId) -> Option<&SagaStateEntry> {
        if self.is_cancelled_in_flight(saga_type, saga_id) {
            return None;
        }
        self.run_state(saga_type, saga_id)
            .and_then(|run| run.state.as_ref())
    }

    pub fn saga_state_count(&self) -> usize {
        self.runs
            .iter()
            .filter(|(key, run)| {
                run.state.is_some() && !self.is_cancelled_in_flight(key.saga_type(), key.saga_id())
            })
            .count()
    }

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
        let mut removed_orphan = false;
        self.runs.retain(|_, run| {
            let keep = !run.is_only_run_marker();
            if !keep && run.in_orphan_queue {
                removed_orphan = true;
            }
            keep
        });
        if removed_orphan {
            self.orphan_order.retain(|k| self.runs.contains_key(k));
        }
    }

    pub fn with_startup_recovery_events(mut self, events: Vec<SagaChoreographyEvent>) -> Self {
        self.startup_recovery_events = events;
        self
    }

    pub fn take_startup_recovery_events(&mut self) -> Vec<SagaChoreographyEvent> {
        std::mem::take(&mut self.startup_recovery_events)
    }

    pub fn startup_recovery_events(&self) -> &[SagaChoreographyEvent] {
        &self.startup_recovery_events
    }

    pub fn run_started_at_count(&self) -> usize {
        self.runs
            .values()
            .filter(|run| run.run_started_at_millis.is_some())
            .count()
    }

    pub fn attach_bus(&mut self, bus: SagaChoreographyBus) {
        self.bus = Some(bus);
    }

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

    pub fn has_accepted_workflow_step_for_type(&self, saga_type: &str, saga_id: SagaId) -> bool {
        self.accepted_step_for_type(saga_type, saga_id).is_some()
    }

    pub fn has_accepted_workflow_compensation_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> bool {
        self.accepted_compensation_for_type(saga_type, saga_id)
            .is_some()
    }

    pub fn accepted_workflow_step_count(&self) -> usize {
        self.runs
            .iter()
            .filter(|(key, run)| {
                run.accepted_step.is_some()
                    && !self.is_cancelled_in_flight(key.saga_type(), key.saga_id())
            })
            .count()
    }

    pub fn accepted_workflow_compensation_count(&self) -> usize {
        self.runs
            .iter()
            .filter(|(key, run)| {
                run.accepted_compensation.is_some()
                    && !self.is_cancelled_in_flight(key.saga_type(), key.saga_id())
            })
            .count()
    }

    pub fn has_resolved_workflow_step_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        execution_id: &StepExecutionId,
    ) -> bool {
        self.run_state(saga_type, saga_id)
            .is_some_and(|run| run.resolved_steps.contains(execution_id))
    }

    pub fn resolved_workflow_step_count(&self) -> usize {
        self.runs.values().map(|run| run.resolved_steps.len()).sum()
    }

    pub fn is_terminal_latched_for_type(&self, saga_type: &str, saga_id: SagaId) -> bool {
        self.run_state(saga_type, saga_id)
            .is_some_and(|run| run.terminal_latched)
    }

    pub fn terminal_latched_count(&self) -> usize {
        self.runs
            .values()
            .filter(|run| run.terminal_latched)
            .count()
    }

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

    pub fn has_dependency_fired_for_type(&self, saga_type: &str, saga_id: SagaId) -> bool {
        if self.is_cancelled_in_flight(saga_type, saga_id) {
            return false;
        }
        self.run_state(saga_type, saga_id)
            .is_some_and(|run| run.dependency_fired)
    }

    pub fn run_started_at_for_type(&self, saga_type: &str, saga_id: SagaId) -> Option<u64> {
        self.run_state(saga_type, saga_id)
            .and_then(|run| run.run_started_at_millis)
    }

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
    type Store: ParticipantStore;

    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store>;
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store>;
}

/// Convenience methods for participants that embed [`SagaParticipantSupport`].
pub trait SagaParticipantSupportExt: HasSagaParticipantSupport {
    fn attach_saga_bus(&mut self, bus: SagaChoreographyBus) {
        self.saga_support_mut().attach_bus(bus);
    }

    #[must_use = "publish result must be checked for strict delivery failures"]
    fn publish_saga_event(
        &self,
        event: SagaChoreographyEvent,
    ) -> Result<PublishStats, SagaSupportPublishError> {
        self.saga_support().publish(event)
    }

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
        let accepted = support.accepted_step_for_type("wf", qid).unwrap();
        assert!(accepted.saga_input.is_empty());
        assert!(accepted.compensation_data.is_empty());
        assert!(support.is_terminal_latched_for_type("wf", qid));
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
}
