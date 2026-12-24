//! First-class embedded saga support for participants.

use std::collections::{HashMap, HashSet, VecDeque};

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

impl SagaSupportPublishError {
    pub fn contains(&self, pat: &str) -> bool {
        self.to_string().contains(pat)
    }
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

pub(crate) fn scope_key(saga_type: &str, saga_id: SagaId) -> SagaScopeKey {
    (saga_type.into(), saga_id)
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
    pub(crate) saga_states: HashMap<SagaScopeKey, SagaStateEntry>,
    pub(crate) dependency_completions: HashMap<SagaScopeKey, HashSet<Box<str>>>,
    pub(crate) dependency_fired: HashSet<SagaScopeKey>,
    pub(crate) terminal_sagas: HashSet<SagaScopeKey>,
    pub(crate) terminal_saga_order: VecDeque<SagaScopeKey>,
    pub(crate) saga_run_started_at: HashMap<SagaScopeKey, u64>,
    pub(crate) accepted_workflow_steps: HashMap<SagaScopeKey, AcceptedWorkflowStep>,
    pub(crate) accepted_workflow_compensations: HashMap<SagaScopeKey, AcceptedWorkflowCompensation>,
    pub(crate) resolved_workflow_steps: HashMap<SagaScopeKey, HashSet<StepExecutionId>>,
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
        SagaContext::observe_run_start_millis(high_water);
        Ok(Self {
            saga_states: HashMap::new(),
            dependency_completions: HashMap::new(),
            dependency_fired: HashSet::new(),
            terminal_sagas: HashSet::new(),
            terminal_saga_order: VecDeque::new(),
            saga_run_started_at: HashMap::new(),
            accepted_workflow_steps: HashMap::new(),
            accepted_workflow_compensations: HashMap::new(),
            resolved_workflow_steps: HashMap::new(),
            store,
            startup_recovery_events: Vec::new(),
            bus: None,
            high_water_error: None,
        })
    }

    pub fn new(store: S) -> Self {
        let high_water_error = match store.max_run_start_millis() {
            Ok(high_water) => {
                SagaContext::observe_run_start_millis(high_water);
                None
            }
            Err(error) => {
                tracing::error!(target: "core::saga", event = "participant_high_water_read_failed", %error);
                Some(format!("participant high-water read failed: {error}").into())
            }
        };
        Self {
            saga_states: HashMap::new(),
            dependency_completions: HashMap::new(),
            dependency_fired: HashSet::new(),
            terminal_sagas: HashSet::new(),
            terminal_saga_order: VecDeque::new(),
            saga_run_started_at: HashMap::new(),
            accepted_workflow_steps: HashMap::new(),
            accepted_workflow_compensations: HashMap::new(),
            resolved_workflow_steps: HashMap::new(),
            store,
            startup_recovery_events: Vec::new(),
            bus: None,
            high_water_error,
        }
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
        self.saga_states.clear();
        self.dependency_completions.clear();
        self.dependency_fired.clear();
        self.terminal_sagas.clear();
        self.terminal_saga_order.clear();
        self.saga_run_started_at.clear();
        self.accepted_workflow_steps.clear();
        self.accepted_workflow_compensations.clear();
        self.resolved_workflow_steps.clear();
    }

    pub fn saga_state_for_type(&self, saga_type: &str, saga_id: SagaId) -> Option<&SagaStateEntry> {
        let key = scope_key(saga_type, saga_id);
        self.saga_states.get(&key)
    }

    pub fn saga_state(&self, saga_id: SagaId) -> Option<&SagaStateEntry> {
        self.saga_states
            .iter()
            .filter(|((_, id), _)| *id == saga_id)
            .max_by(|((type_a, _), entry_a), ((type_b, _), entry_b)| {
                entry_a
                    .saga_started_at_millis()
                    .cmp(&entry_b.saga_started_at_millis())
                    .then_with(|| type_b.cmp(type_a))
            })
            .map(|(_, entry)| entry)
    }

    pub fn saga_state_count(&self) -> usize {
        self.saga_states.len()
    }

    pub fn accepted_step_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Option<&AcceptedWorkflowStep> {
        let key = scope_key(saga_type, saga_id);
        self.accepted_workflow_steps.get(&key)
    }

    pub fn accepted_step(&self, saga_id: SagaId) -> Option<&AcceptedWorkflowStep> {
        self.accepted_workflow_steps
            .iter()
            .filter(|((_, id), _)| *id == saga_id)
            .max_by(|((type_a, _), step_a), ((type_b, _), step_b)| {
                step_a
                    .context
                    .saga_started_at_millis
                    .cmp(&step_b.context.saga_started_at_millis)
                    .then_with(|| type_b.cmp(type_a))
            })
            .map(|(_, step)| step)
    }

    pub fn accepted_compensation_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Option<&AcceptedWorkflowCompensation> {
        let key = scope_key(saga_type, saga_id);
        self.accepted_workflow_compensations.get(&key)
    }

    pub fn accepted_compensation(&self, saga_id: SagaId) -> Option<&AcceptedWorkflowCompensation> {
        self.accepted_workflow_compensations
            .iter()
            .filter(|((_, id), _)| *id == saga_id)
            .max_by(|((type_a, _), comp_a), ((type_b, _), comp_b)| {
                comp_a
                    .context
                    .saga_started_at_millis
                    .cmp(&comp_b.context.saga_started_at_millis)
                    .then_with(|| type_b.cmp(type_a))
            })
            .map(|(_, comp)| comp)
    }

    pub(crate) fn prune_orphan_run_markers(&mut self) {
        self.saga_run_started_at.retain(|key, _| {
            self.saga_states.contains_key(key)
                || self.dependency_completions.contains_key(key)
                || self.accepted_workflow_steps.contains_key(key)
                || self.accepted_workflow_compensations.contains_key(key)
                || self.terminal_sagas.contains(key)
        });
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
        self.saga_run_started_at.len()
    }

    pub fn attach_bus(&mut self, bus: SagaChoreographyBus) {
        self.bus = Some(bus);
    }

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

    pub fn has_accepted_workflow_step(&self, saga_id: SagaId) -> bool {
        self.accepted_workflow_steps
            .keys()
            .any(|(_, id)| *id == saga_id)
    }

    pub fn has_accepted_workflow_step_for_type(&self, saga_type: &str, saga_id: SagaId) -> bool {
        let key = scope_key(saga_type, saga_id);
        self.accepted_workflow_steps.contains_key(&key)
    }

    pub fn has_accepted_workflow_compensation(&self, saga_id: SagaId) -> bool {
        self.accepted_workflow_compensations
            .keys()
            .any(|(_, id)| *id == saga_id)
    }

    pub fn has_accepted_workflow_compensation_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> bool {
        let key = scope_key(saga_type, saga_id);
        self.accepted_workflow_compensations.contains_key(&key)
    }

    pub fn accepted_workflow_step_count(&self) -> usize {
        self.accepted_workflow_steps.len()
    }

    pub fn accepted_workflow_compensation_count(&self) -> usize {
        self.accepted_workflow_compensations.len()
    }

    pub fn has_resolved_workflow_step(
        &self,
        saga_id: SagaId,
        execution_id: &StepExecutionId,
    ) -> bool {
        self.resolved_workflow_steps
            .iter()
            .any(|((_, id), steps)| *id == saga_id && steps.contains(execution_id))
    }

    pub fn has_resolved_workflow_step_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        execution_id: &StepExecutionId,
    ) -> bool {
        let key = scope_key(saga_type, saga_id);
        self.resolved_workflow_steps
            .get(&key)
            .is_some_and(|steps| steps.contains(execution_id))
    }

    pub fn resolved_workflow_step_count(&self) -> usize {
        self.resolved_workflow_steps
            .values()
            .map(HashSet::len)
            .sum::<usize>()
    }

    pub fn is_terminal_latched(&self, saga_id: SagaId) -> bool {
        self.terminal_sagas.iter().any(|(_, id)| *id == saga_id)
    }

    pub fn is_terminal_latched_for_type(&self, saga_type: &str, saga_id: SagaId) -> bool {
        let key = scope_key(saga_type, saga_id);
        self.terminal_sagas.contains(&key)
    }

    pub fn terminal_latched_count(&self) -> usize {
        self.terminal_sagas.len()
    }

    pub fn dependency_completions_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Option<&HashSet<Box<str>>> {
        let key = scope_key(saga_type, saga_id);
        self.dependency_completions.get(&key)
    }

    pub fn has_dependency_completions(&self, saga_id: SagaId) -> bool {
        self.dependency_completions
            .keys()
            .any(|(_, id)| *id == saga_id)
    }

    pub fn has_dependency_fired(&self, saga_id: SagaId) -> bool {
        self.dependency_fired.iter().any(|(_, id)| *id == saga_id)
    }

    pub fn has_dependency_fired_for_type(&self, saga_type: &str, saga_id: SagaId) -> bool {
        let key = scope_key(saga_type, saga_id);
        self.dependency_fired.contains(&key)
    }

    pub fn run_started_at(&self, saga_id: SagaId) -> Option<u64> {
        self.saga_run_started_at
            .iter()
            .filter(|((_, id), _)| *id == saga_id)
            .map(|(_, ts)| *ts)
            .max()
    }

    pub fn run_started_at_for_type(&self, saga_type: &str, saga_id: SagaId) -> Option<u64> {
        let key = scope_key(saga_type, saga_id);
        self.saga_run_started_at.get(&key).copied()
    }
}

impl<S> std::fmt::Debug for SagaParticipantSupport<S>
where
    S: ParticipantStore,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SagaParticipantSupport")
            .field("saga_states_len", &self.saga_states.len())
            .field(
                "dependency_completions_len",
                &self.dependency_completions.len(),
            )
            .field("dependency_fired_len", &self.dependency_fired.len())
            .field("terminal_sagas_len", &self.terminal_sagas.len())
            .field("terminal_saga_order_len", &self.terminal_saga_order.len())
            .field("saga_run_started_at_len", &self.saga_run_started_at.len())
            .field(
                "accepted_workflow_steps_len",
                &self.accepted_workflow_steps.len(),
            )
            .field(
                "accepted_workflow_compensations_len",
                &self.accepted_workflow_compensations.len(),
            )
            .field(
                "resolved_workflow_steps_len",
                &self
                    .resolved_workflow_steps
                    .values()
                    .map(HashSet::len)
                    .sum::<usize>(),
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
            .with_startup_recovery_events(vec![event.clone()]);

        assert_eq!(support.saga_state_count(), 0);
        assert!(support.dependency_completions.is_empty());
        assert!(support.dependency_fired.is_empty());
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
        support
            .saga_states
            .insert(scope_key("beta_flow", saga_id), entry_a);
        support
            .saga_states
            .insert(scope_key("alpha_flow", saga_id), entry_b);
        support
            .terminal_sagas
            .insert(scope_key("alpha_flow", saga_id));
        support
            .saga_run_started_at
            .insert(scope_key("alpha_flow", saga_id), 100);
        support
            .saga_run_started_at
            .insert(scope_key("orphan_flow", saga_id), 50);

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
        // Tie on saga_started_at_millis resolves deterministically to lexicographically first saga_type.
        assert_eq!(
            support.saga_state(saga_id).map(SagaStateEntry::saga_type),
            Some("alpha_flow")
        );
        assert!(support.is_terminal_latched(saga_id));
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
        assert!(!support.is_terminal_latched(saga_id));
        assert_eq!(support.run_started_at_for_type("alpha_flow", saga_id), None);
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
