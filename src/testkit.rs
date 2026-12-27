//! Test helpers for participant choreography tests.

use std::collections::HashSet;
use std::sync::{Arc, Condvar, Mutex, Once, PoisonError};
use std::time::{Duration, Instant};

use icanact_core::local::{FirehoseSubscription, PublishStats};
use icanact_core::local_async::{self, AsyncActor, AsyncActorRef};
use icanact_core::local_sync::{self, SyncActor, SyncActorRef};

use crate::binding::{SagaBoundParticipant, SagaTellEnvelope};
use crate::bus::{SagaBusConfig, SagaBusPublishError, SagaBusSetupError};
use crate::durability::{
    AcceptedCompensationCompletion, AcceptedCompensationFailure, AcceptedStepCompletion,
    AcceptedStepFailure, SagaIngress,
};
use crate::traits::HasAsyncSagaWorkflowParticipants;
use crate::{
    AcceptedStepError, AcceptedStepPolicy, AllowsSagaTellIngress, AsyncSagaParticipant,
    HasSagaParticipantSupport, HasSagaWorkflowParticipants, SagaChoreographyBus,
    SagaChoreographyEvent, SagaContext, SagaId, SagaParticipant, SagaParticipantChannel,
    SagaStateExt, SagaTerminalOutcome, SagaWorkflowContract, StepExecutionId, TerminalPolicy,
    TerminalResolverJournal,
};

/// Small deterministic builder for saga test contexts.
#[derive(Debug, Clone)]
pub struct DeterministicContextBuilder {
    saga_id: u64,
    saga_type: String,
    step_name: String,
    correlation_id: u64,
    causation_id: u64,
    trace_id: u64,
    started_at_millis: u64,
    event_at_millis: u64,
}

impl Default for DeterministicContextBuilder {
    fn default() -> Self {
        Self {
            saga_id: 1,
            saga_type: "order_lifecycle".to_string(),
            step_name: "risk_check".to_string(),
            correlation_id: 1,
            causation_id: 1,
            trace_id: 1,
            started_at_millis: 1_700_000_000_000,
            event_at_millis: 1_700_000_000_000,
        }
    }
}

impl DeterministicContextBuilder {
    /// Sets the saga identifier.
    #[must_use]
    pub fn with_saga_id(mut self, saga_id: u64) -> Self {
        self.saga_id = saga_id;
        self
    }

    /// Sets the saga type name.
    #[must_use]
    pub fn with_saga_type(mut self, saga_type: impl Into<String>) -> Self {
        self.saga_type = saga_type.into();
        self
    }

    /// Sets the step name.
    #[must_use]
    pub fn with_step_name(mut self, step_name: impl Into<String>) -> Self {
        self.step_name = step_name.into();
        self
    }

    /// Sets the correlation identifier.
    #[must_use]
    pub fn with_correlation_id(mut self, correlation_id: u64) -> Self {
        self.correlation_id = correlation_id;
        self
    }

    /// Sets the causation identifier.
    #[must_use]
    pub fn with_causation_id(mut self, causation_id: u64) -> Self {
        self.causation_id = causation_id;
        self
    }

    /// Sets the trace identifier.
    #[must_use]
    pub fn with_trace_id(mut self, trace_id: u64) -> Self {
        self.trace_id = trace_id;
        self
    }

    /// Sets the saga start timestamp in milliseconds.
    #[must_use]
    pub fn with_started_at_millis(mut self, started_at_millis: u64) -> Self {
        self.started_at_millis = started_at_millis;
        self
    }

    /// Sets the event timestamp in milliseconds.
    #[must_use]
    pub fn with_event_at_millis(mut self, event_at_millis: u64) -> Self {
        self.event_at_millis = event_at_millis;
        self
    }

    /// Builds a validated `SagaContext` from the configured fields.
    #[must_use]
    pub fn build(self) -> SagaContext {
        SagaContext::try_from_parts(
            SagaId::new(self.saga_id),
            self.saga_type,
            self.step_name,
            self.correlation_id,
            self.causation_id,
            self.trace_id,
            0,
            0,
            [0; 32],
            self.started_at_millis,
            self.event_at_millis,
        )
        .expect("valid deterministic test context")
    }

    /// Builds an unvalidated `SagaContext` for negative/malformed-context tests.
    #[must_use]
    pub fn build_unchecked(self) -> SagaContext {
        SagaContext::from_parts_unchecked(
            SagaId::new(self.saga_id),
            self.saga_type,
            self.step_name,
            self.correlation_id,
            self.causation_id,
            self.trace_id,
            0,
            0,
            [0; 32],
            self.started_at_millis,
            self.event_at_millis,
        )
    }
}

/// Builds a `SagaStarted` choreography event.
pub fn saga_started(context: SagaContext, payload: Vec<u8>) -> SagaChoreographyEvent {
    SagaChoreographyEvent::SagaStarted { context, payload }
}

/// Builds a `StepCompleted` choreography event.
pub fn step_completed(
    context: SagaContext,
    output: Vec<u8>,
    saga_input: Vec<u8>,
    compensation_available: bool,
) -> SagaChoreographyEvent {
    SagaChoreographyEvent::step_completed(context, output, saga_input, compensation_available)
}

/// Builds a `StepFailed` choreography event attributed to `"testkit"`.
pub fn step_failed(
    context: SagaContext,
    error: impl Into<String>,
    requires_compensation: bool,
) -> SagaChoreographyEvent {
    SagaChoreographyEvent::StepFailed {
        context,
        participant_id: "testkit".into(),
        error_code: None,
        error: error.into().into_boxed_str(),
        requires_compensation,
    }
}

/// Builds a `CompensationRequested` choreography event attributed to `"testkit"`.
pub fn compensation_requested(
    context: SagaContext,
    failed_step: impl Into<String>,
    reason: impl Into<String>,
    steps_to_compensate: Vec<String>,
) -> SagaChoreographyEvent {
    let failed_step = failed_step.into().into_boxed_str();
    let reason = reason.into().into_boxed_str();
    SagaChoreographyEvent::CompensationRequested {
        context,
        failed_step: failed_step.clone(),
        reason: reason.clone(),
        failure: crate::SagaFailureDetails {
            step_name: failed_step,
            participant_id: "testkit".into(),
            error_code: None,
            error_message: reason,
            at_millis: 0,
        },
        steps_to_compensate: steps_to_compensate
            .into_iter()
            .map(|step| step.into_boxed_str())
            .collect(),
    }
}

/// Replay a deterministic event sequence against one participant.
/// Runs detached when no bus is attached, and in normal attached mode otherwise.
pub fn drive_scenario<P>(
    participant: &mut P,
    events: impl IntoIterator<Item = SagaChoreographyEvent>,
) where
    P: SagaParticipant + SagaStateExt,
{
    let detached = participant.saga_support().bus().is_none();
    for event in events {
        let ingress = SagaIngress::sync_participant(participant, event);
        if detached {
            ingress.detached().apply();
        } else {
            ingress.apply();
        }
    }
}

/// Replay a deterministic event sequence against a workflow-scoped participant actor.
/// Runs detached when no bus is attached, and in normal attached mode otherwise.
pub fn drive_workflow_scenario<A>(
    actor: &mut A,
    events: impl IntoIterator<Item = SagaChoreographyEvent>,
) where
    A: HasSagaParticipantSupport + HasSagaWorkflowParticipants + Send + 'static,
{
    let detached = actor.saga_support().bus().is_none();
    for event in events {
        let ingress = SagaIngress::sync_workflow(actor, event);
        if detached {
            ingress.detached().apply();
        } else {
            ingress.apply();
        }
    }
}

#[derive(Default)]
struct TranscriptBuffer {
    events: Mutex<Vec<SagaChoreographyEvent>>,
    condvar: Condvar,
    notify: tokio::sync::Notify,
}

impl TranscriptBuffer {
    fn lock_events(&self) -> std::sync::MutexGuard<'_, Vec<SagaChoreographyEvent>> {
        self.events.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn record(&self, event: SagaChoreographyEvent) {
        self.lock_events().push(event);
        self.condvar.notify_all();
        self.notify.notify_waiters();
    }

    fn snapshot(&self) -> Vec<SagaChoreographyEvent> {
        self.lock_events().clone()
    }

    fn wait_sync<P>(&self, predicate: P, timeout: Duration) -> SagaChoreographyEvent
    where
        P: Fn(&SagaChoreographyEvent) -> bool,
    {
        let deadline = Instant::now() + timeout;
        let mut next_index = 0usize;
        let mut guard = self.lock_events();
        loop {
            if let Some(found) = guard
                .get(next_index..)
                .unwrap_or(&[])
                .iter()
                .find(|event| predicate(event))
            {
                return found.clone();
            }
            next_index = guard.len();
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for saga testkit event"
            );
            let (next_guard, wait_result) = self
                .condvar
                .wait_timeout(guard, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            guard = next_guard;
            if wait_result.timed_out() {
                if let Some(found) = guard
                    .get(next_index..)
                    .unwrap_or(&[])
                    .iter()
                    .find(|event| predicate(event))
                {
                    return found.clone();
                }
                panic!("timed out waiting for saga testkit event");
            }
        }
    }

    async fn wait_async<P>(&self, predicate: P, timeout: Duration) -> SagaChoreographyEvent
    where
        P: Fn(&SagaChoreographyEvent) -> bool + Send + 'static,
    {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut next_index = 0usize;
        loop {
            // Enable the waiter before inspecting the buffer so a record + notify
            // between the scan and the await cannot lose a wakeup.
            let mut notified = std::pin::pin!(self.notify.notified());
            notified.as_mut().enable();

            {
                let guard = self.lock_events();
                if let Some(found) = guard
                    .get(next_index..)
                    .unwrap_or(&[])
                    .iter()
                    .find(|event| predicate(event))
                {
                    return found.clone();
                }
                next_index = guard.len();
            }

            tokio::time::timeout_at(deadline, notified)
                .await
                .expect("timed out waiting for saga testkit event");
        }
    }
}

#[derive(Default)]
struct CaptureRegistry {
    saga_types: HashSet<Box<str>>,
    subscriptions: Vec<FirehoseSubscription>,
}

/// Actor-ref-centric harness for exercising real saga participants over the real runtime path.
pub struct SagaTestWorld {
    bus: SagaChoreographyBus,
    transcript: Arc<TranscriptBuffer>,
    captures: Mutex<CaptureRegistry>,
}

impl SagaTestWorld {
    /// Creates a test world using `SagaBusConfig::from_env()`.
    pub fn new() -> Self {
        Self::with_config(SagaBusConfig::from_env())
    }

    /// Creates a test world using the provided bus configuration.
    pub fn with_config(config: SagaBusConfig) -> Self {
        Self {
            bus: SagaChoreographyBus::with_config(config),
            transcript: Arc::new(TranscriptBuffer::default()),
            captures: Mutex::new(CaptureRegistry::default()),
        }
    }

    /// Initializes a debug-level tracing subscriber for tests once per process.
    pub fn init_test_logging() {
        static INIT: Once = Once::new();
        INIT.call_once(|| {
            let _ = tracing_subscriber::fmt()
                .with_test_writer()
                .with_max_level(tracing::Level::DEBUG)
                .try_init();
        });
    }

    /// Returns a clone of the underlying choreography bus.
    pub fn bus(&self) -> SagaChoreographyBus {
        self.bus.clone()
    }

    /// Starts capturing the event's saga type and strictly publishes `event`.
    pub fn try_publish(
        &self,
        event: SagaChoreographyEvent,
    ) -> Result<PublishStats, SagaBusPublishError> {
        if let Err(err) = self.ensure_capture_saga_type(event.context().saga_type.as_ref()) {
            let context = event.context();
            return Err(SagaBusPublishError::AdmissionRejected {
                saga_id: context.saga_id,
                saga_type: context.saga_type.clone(),
                reason: err.to_string().into(),
            });
        }
        self.bus.publish_strict(event)
    }

    /// Starts capturing the event's saga type and publishes `event`, panicking on failure.
    pub fn publish(&self, event: SagaChoreographyEvent) -> PublishStats {
        let event_type = event.event_type();
        let saga_type = event.context().saga_type.clone();
        let saga_id = event.context().saga_id;
        self.try_publish(event).unwrap_or_else(|err| {
            panic!(
                "SagaTestWorld::publish failed for event={event_type} saga_type={saga_type} saga_id={saga_id}: {err}"
            )
        })
    }

    /// Strictly publishes a `SagaStarted` event for `context` and `payload`.
    pub fn try_start_saga(
        &self,
        context: SagaContext,
        payload: Vec<u8>,
    ) -> Result<PublishStats, SagaBusPublishError> {
        self.try_publish(saga_started(context, payload))
    }

    /// Publishes a `SagaStarted` event for `context` and `payload`, panicking on failure.
    pub fn start_saga(&self, context: SagaContext, payload: Vec<u8>) -> PublishStats {
        self.publish(saga_started(context, payload))
    }

    /// Starts capturing the policy's saga type and attaches a terminal resolver to the bus.
    pub fn attach_terminal_resolver(
        &self,
        policy: TerminalPolicy,
        responder: &'static str,
    ) -> Result<(), SagaBusSetupError> {
        self.ensure_capture_saga_type(policy.saga_type())?;
        self.bus.attach_terminal_resolver(policy, responder)
    }

    /// Registers workflow contract `C` and begins capturing its events.
    pub fn register_workflow_contract_provider<C: SagaWorkflowContract>(
        &self,
    ) -> Result<(), SagaBusSetupError> {
        self.bus.register_workflow_contract_provider::<C>()?;
        self.ensure_capture_saga_type(C::saga_type())
    }

    /// Attaches an in-memory terminal resolver for workflow contract `C` and captures its events.
    pub fn attach_terminal_resolver_for_contract<C: SagaWorkflowContract>(
        &self,
        responder: &'static str,
    ) -> Result<(), SagaBusSetupError> {
        self.ensure_capture_saga_type(C::saga_type())?;
        self.bus
            .attach_terminal_resolver_for_contract::<C>(responder)
    }

    /// Attaches a durable terminal resolver for workflow contract `C` and captures its events.
    pub fn attach_durable_terminal_resolver_for_contract<
        C: SagaWorkflowContract,
        J: TerminalResolverJournal,
    >(
        &self,
        responder: &'static str,
        journal: Arc<J>,
    ) -> Result<(), SagaBusSetupError> {
        self.ensure_capture_saga_type(C::saga_type())?;
        self.bus
            .attach_durable_terminal_resolver_for_contract::<C, J>(responder, journal)
    }

    /// Completes recovery activation for workflow contract `C`'s attached terminal resolver.
    pub fn activate_terminal_resolver_recovery_for_contract<C: SagaWorkflowContract>(
        &self,
    ) -> Result<(), SagaBusSetupError> {
        self.bus
            .activate_terminal_resolver_recovery_for_contract::<C>()
    }

    /// Returns a snapshot of all captured choreography events.
    pub fn transcript(&self) -> Vec<SagaChoreographyEvent> {
        self.transcript.snapshot()
    }

    /// Returns captured choreography events filtered to `saga_id`.
    pub fn transcript_for_saga(&self, saga_id: SagaId) -> Vec<SagaChoreographyEvent> {
        self.transcript()
            .into_iter()
            .filter(|event| event.context().saga_id == saga_id)
            .collect()
    }

    /// Returns captured choreography events filtered to both `saga_type` and `saga_id`.
    pub fn transcript_for_saga_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Vec<SagaChoreographyEvent> {
        self.transcript()
            .into_iter()
            .filter(|event| {
                event.context().saga_type.as_ref() == saga_type
                    && event.context().saga_id == saga_id
            })
            .collect()
    }

    /// Blocks until a captured event matches `predicate`, panicking after `timeout`.
    pub fn wait_for_event<P>(&self, predicate: P, timeout: Duration) -> SagaChoreographyEvent
    where
        P: Fn(&SagaChoreographyEvent) -> bool,
    {
        self.transcript.wait_sync(predicate, timeout)
    }

    /// Blocks until `saga_id` emits a terminal event and returns its outcome.
    pub fn wait_for_terminal(&self, saga_id: SagaId, timeout: Duration) -> SagaTerminalOutcome {
        self.wait_for_event(
            |event| event.context().saga_id == saga_id && event.terminal_outcome().is_some(),
            timeout,
        )
        .terminal_outcome()
        .expect("terminal wait predicate must only match terminal events")
    }

    /// Blocks until `(saga_type, saga_id)` emits a terminal event and returns its outcome.
    pub fn wait_for_terminal_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        timeout: Duration,
    ) -> SagaTerminalOutcome {
        self.wait_for_event(
            |event| {
                event.context().saga_type.as_ref() == saga_type
                    && event.context().saga_id == saga_id
                    && event.terminal_outcome().is_some()
            },
            timeout,
        )
        .terminal_outcome()
        .expect("terminal wait predicate must only match terminal events")
    }

    /// Blocks until `saga_id` emits `StepAccepted` for `step_name`.
    pub fn wait_for_step_accepted(
        &self,
        saga_id: SagaId,
        step_name: &str,
        timeout: Duration,
    ) -> SagaChoreographyEvent {
        self.wait_for_event(
            |event| {
                matches!(
                    event,
                    SagaChoreographyEvent::StepAccepted { context, .. }
                        if context.saga_id == saga_id && context.step_name.as_ref() == step_name
                )
            },
            timeout,
        )
    }

    /// Blocks until `(saga_type, saga_id)` emits `StepAccepted` for `step_name`.
    pub fn wait_for_step_accepted_for_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        step_name: &str,
        timeout: Duration,
    ) -> SagaChoreographyEvent {
        self.wait_for_event(
            |event| {
                matches!(
                    event,
                    SagaChoreographyEvent::StepAccepted { context, .. }
                        if context.saga_type.as_ref() == saga_type
                            && context.saga_id == saga_id
                            && context.step_name.as_ref() == step_name
                )
            },
            timeout,
        )
    }

    /// Asynchronously waits until a captured event matches `predicate`, panicking after `timeout`.
    pub async fn wait_for_event_async<P>(
        &self,
        predicate: P,
        timeout: Duration,
    ) -> SagaChoreographyEvent
    where
        P: Fn(&SagaChoreographyEvent) -> bool + Send + 'static,
    {
        self.transcript.wait_async(predicate, timeout).await
    }

    /// Asynchronously waits until `saga_id` emits a terminal event and returns its outcome.
    pub async fn wait_for_terminal_async(
        &self,
        saga_id: SagaId,
        timeout: Duration,
    ) -> SagaTerminalOutcome {
        self.wait_for_event_async(
            move |event| event.context().saga_id == saga_id && event.terminal_outcome().is_some(),
            timeout,
        )
        .await
        .terminal_outcome()
        .expect("terminal wait predicate must only match terminal events")
    }

    /// Completes an accepted step on `actor` and publishes the resulting event.
    pub fn complete_accepted_step<A>(
        &self,
        actor: &mut A,
        saga_type: &str,
        saga_id: SagaId,
        execution_id: StepExecutionId,
        completion: AcceptedStepCompletion,
    ) -> Result<PublishStats, AcceptedStepError>
    where
        A: SagaStateExt,
    {
        let event = actor
            .accepted_step(saga_type, saga_id, execution_id)
            .complete(completion)?;
        Ok(self.publish(event))
    }

    /// Accepts a step on `actor` using `actor.now_millis()` and publishes `StepAccepted`.
    #[allow(clippy::too_many_arguments)]
    pub fn accept_step<A>(
        &self,
        actor: &mut A,
        context: SagaContext,
        participant_id: Box<str>,
        execution_id: StepExecutionId,
        policy: AcceptedStepPolicy,
        saga_input: Vec<u8>,
        compensation_data: Vec<u8>,
    ) -> Result<PublishStats, AcceptedStepError>
    where
        A: SagaStateExt,
    {
        let now = actor.now_millis();
        let accepted = actor.accept_step(
            context,
            participant_id,
            execution_id,
            policy,
            saga_input,
            compensation_data,
            now,
        )?;
        Ok(self.publish(accepted.step_accepted_event()))
    }

    /// Completes an accepted compensation on a sync workflow actor and publishes the event.
    pub fn complete_accepted_workflow_compensation<A>(
        &self,
        actor: &mut A,
        saga_type: &str,
        saga_id: SagaId,
        execution_id: StepExecutionId,
        completion: AcceptedCompensationCompletion,
    ) -> Result<PublishStats, AcceptedStepError>
    where
        A: SagaStateExt + HasSagaWorkflowParticipants,
    {
        let event = actor
            .accepted_compensation(saga_type, saga_id, execution_id)
            .complete_workflow(completion)?;
        Ok(self.publish(event))
    }

    /// Completes an accepted compensation on an async workflow actor and publishes the event.
    pub fn complete_accepted_async_workflow_compensation<A>(
        &self,
        actor: &mut A,
        saga_type: &str,
        saga_id: SagaId,
        execution_id: StepExecutionId,
        completion: AcceptedCompensationCompletion,
    ) -> Result<PublishStats, AcceptedStepError>
    where
        A: SagaStateExt + HasAsyncSagaWorkflowParticipants,
    {
        let event = actor
            .accepted_compensation(saga_type, saga_id, execution_id)
            .complete_async_workflow(completion)?;
        Ok(self.publish(event))
    }

    /// Completes an accepted compensation on a sync participant and publishes the event.
    pub fn complete_accepted_participant_compensation<P>(
        &self,
        participant: &mut P,
        saga_type: &str,
        saga_id: SagaId,
        execution_id: StepExecutionId,
        completion: AcceptedCompensationCompletion,
    ) -> Result<PublishStats, AcceptedStepError>
    where
        P: SagaStateExt + SagaParticipant,
    {
        let event = participant
            .accepted_compensation(saga_type, saga_id, execution_id)
            .complete_participant(completion)?;
        Ok(self.publish(event))
    }

    /// Completes an accepted compensation on an async participant and publishes the event.
    pub fn complete_accepted_async_participant_compensation<P>(
        &self,
        participant: &mut P,
        saga_type: &str,
        saga_id: SagaId,
        execution_id: StepExecutionId,
        completion: AcceptedCompensationCompletion,
    ) -> Result<PublishStats, AcceptedStepError>
    where
        P: SagaStateExt + AsyncSagaParticipant,
    {
        let event = participant
            .accepted_compensation(saga_type, saga_id, execution_id)
            .complete_async_participant(completion)?;
        Ok(self.publish(event))
    }

    /// Fails an accepted compensation on `actor` and publishes the resulting event.
    pub fn fail_accepted_compensation<A>(
        &self,
        actor: &mut A,
        saga_type: &str,
        saga_id: SagaId,
        execution_id: StepExecutionId,
        failure: AcceptedCompensationFailure,
    ) -> Result<PublishStats, AcceptedStepError>
    where
        A: SagaStateExt,
    {
        let event = actor
            .accepted_compensation(saga_type, saga_id, execution_id)
            .fail(failure)?;
        Ok(self.publish(event))
    }

    /// Records progress for an accepted step at `now_millis` and publishes the renewal event.
    pub fn record_accepted_step_progress<A>(
        &self,
        actor: &mut A,
        saga_type: &str,
        saga_id: SagaId,
        execution_id: StepExecutionId,
        now_millis: u64,
    ) -> Result<PublishStats, AcceptedStepError>
    where
        A: SagaStateExt,
    {
        let event = actor
            .accepted_step(saga_type, saga_id, execution_id)
            .progress(now_millis)?;
        Ok(self.publish(event))
    }

    /// Records progress for an accepted compensation at `now_millis` and publishes the renewal event.
    pub fn record_accepted_compensation_progress<A>(
        &self,
        actor: &mut A,
        saga_type: &str,
        saga_id: SagaId,
        execution_id: StepExecutionId,
        now_millis: u64,
    ) -> Result<PublishStats, AcceptedStepError>
    where
        A: SagaStateExt,
    {
        let event = actor
            .accepted_compensation(saga_type, saga_id, execution_id)
            .progress(now_millis)?;
        Ok(self.publish(event))
    }

    /// Fails an accepted step on `actor` and publishes the resulting event.
    pub fn fail_accepted_step<A>(
        &self,
        actor: &mut A,
        saga_type: &str,
        saga_id: SagaId,
        execution_id: StepExecutionId,
        failure: AcceptedStepFailure,
    ) -> Result<PublishStats, AcceptedStepError>
    where
        A: SagaStateExt,
    {
        let event = actor
            .accepted_step(saga_type, saga_id, execution_id)
            .fail(failure)?;
        Ok(self.publish(event))
    }

    /// Spawns and binds a synchronous participant using tell ingress and default spawn options.
    pub fn spawn_sync_participant<A, F>(
        &self,
        actor: A,
        map_event: F,
    ) -> SyncSagaParticipantHandle<A>
    where
        A: SyncActor + SagaParticipant + HasSagaParticipantSupport + AllowsSagaTellIngress,
        A::Contract: local_sync::contract::SupportsTell<A>,
        F: Fn(SagaTellEnvelope) -> A::Tell + Send + Sync + 'static,
    {
        self.spawn_sync_participant_with_opts(actor, local_sync::SpawnOpts::default(), map_event)
    }

    /// Spawns and binds a synchronous participant using tell ingress and explicit spawn options.
    pub fn spawn_sync_participant_with_opts<A, F>(
        &self,
        actor: A,
        opts: local_sync::SpawnOpts,
        map_event: F,
    ) -> SyncSagaParticipantHandle<A>
    where
        A: SyncActor + SagaParticipant + HasSagaParticipantSupport + AllowsSagaTellIngress,
        A::Contract: local_sync::contract::SupportsTell<A>,
        F: Fn(SagaTellEnvelope) -> A::Tell + Send + Sync + 'static,
    {
        self.ensure_capture_all(actor.saga_types());
        let bound = self
            .bus
            .spawn_sync(actor)
            .spawn_opts(opts)
            .tell(map_event)
            .bind_participant()
            .expect("sync participant saga tell binding should succeed");
        self.wrap_sync_handle(bound)
    }

    /// Spawns and binds a synchronous participant using channel ingress.
    pub fn spawn_sync_channel_participant<A, C>(
        &self,
        actor: A,
        channel_name: &str,
        channel_capacity: usize,
    ) -> SyncSagaParticipantHandle<A>
    where
        A: SyncActor + SagaParticipant + HasSagaParticipantSupport,
        A::Contract: local_sync::contract::SupportsTell<A>,
        A::Channel: From<SagaParticipantChannel<C>>,
        C: Send + 'static,
    {
        self.ensure_capture_all(actor.saga_types());
        let bound = self
            .bus
            .spawn_sync(actor)
            .channel::<C>(channel_name, channel_capacity)
            .bind_participant()
            .expect("sync participant saga channel binding should succeed");
        self.wrap_sync_handle(bound)
    }

    /// Spawns and binds a synchronous workflow actor using channel ingress and default spawn options.
    pub fn spawn_sync_workflow_channel_participant<A, C>(
        &self,
        actor: A,
        channel_name: &str,
        channel_capacity: usize,
    ) -> SyncSagaParticipantHandle<A>
    where
        A: SyncActor + HasSagaParticipantSupport + HasSagaWorkflowParticipants,
        A::Contract: local_sync::contract::SupportsTell<A>,
        A::Channel: From<SagaParticipantChannel<C>>,
        C: Send + 'static,
    {
        self.spawn_sync_workflow_channel_participant_with_opts(
            actor,
            local_sync::SpawnOpts::default(),
            channel_name,
            channel_capacity,
        )
    }

    /// Spawns and binds a synchronous workflow actor using channel ingress and explicit spawn options.
    pub fn spawn_sync_workflow_channel_participant_with_opts<A, C>(
        &self,
        actor: A,
        opts: local_sync::SpawnOpts,
        channel_name: &str,
        channel_capacity: usize,
    ) -> SyncSagaParticipantHandle<A>
    where
        A: SyncActor + HasSagaParticipantSupport + HasSagaWorkflowParticipants,
        A::Contract: local_sync::contract::SupportsTell<A>,
        A::Channel: From<SagaParticipantChannel<C>>,
        C: Send + 'static,
    {
        let saga_types = A::checked_saga_types()
            .expect("workflow participant saga type registration should be valid");
        self.ensure_capture_all(&saga_types);
        let bound = self
            .bus
            .spawn_sync(actor)
            .spawn_opts(opts)
            .channel::<C>(channel_name, channel_capacity)
            .bind_workflow()
            .expect("sync workflow participant saga channel binding should succeed");
        self.wrap_sync_handle(bound)
    }

    /// Spawns and binds an asynchronous participant using tell ingress and default spawn options.
    pub async fn spawn_async_participant<A, F>(
        &self,
        actor: A,
        map_event: F,
    ) -> AsyncSagaParticipantHandle<A>
    where
        A: AsyncActor + AsyncSagaParticipant + HasSagaParticipantSupport + AllowsSagaTellIngress,
        A::Contract: local_async::contract::SupportsTell<A>,
        F: Fn(SagaTellEnvelope) -> A::Tell + Send + Sync + 'static,
    {
        self.spawn_async_participant_with_opts(actor, local_async::SpawnOpts::default(), map_event)
            .await
    }

    /// Spawns and binds an asynchronous participant using tell ingress and explicit spawn options.
    pub async fn spawn_async_participant_with_opts<A, F>(
        &self,
        actor: A,
        opts: local_async::SpawnOpts,
        map_event: F,
    ) -> AsyncSagaParticipantHandle<A>
    where
        A: AsyncActor + AsyncSagaParticipant + HasSagaParticipantSupport + AllowsSagaTellIngress,
        A::Contract: local_async::contract::SupportsTell<A>,
        F: Fn(SagaTellEnvelope) -> A::Tell + Send + Sync + 'static,
    {
        self.ensure_capture_all(actor.saga_types());
        let bound = self
            .bus
            .spawn_async(actor)
            .spawn_opts(opts)
            .tell(map_event)
            .bind_participant()
            .await
            .expect("async participant saga tell binding should succeed");
        self.wrap_async_handle(bound)
    }

    /// Spawns and binds an asynchronous participant using channel ingress.
    pub async fn spawn_async_channel_participant<A, C>(
        &self,
        actor: A,
        channel_name: &str,
        channel_capacity: usize,
    ) -> AsyncSagaParticipantHandle<A>
    where
        A: AsyncActor + AsyncSagaParticipant + HasSagaParticipantSupport,
        A::Channel: From<SagaParticipantChannel<C>>,
        C: Send + 'static,
    {
        self.ensure_capture_all(actor.saga_types());
        let bound = self
            .bus
            .spawn_async(actor)
            .channel::<C>(channel_name, channel_capacity)
            .bind_participant()
            .await
            .expect("async participant saga channel binding should succeed");
        self.wrap_async_handle(bound)
    }

    /// Spawns and binds an asynchronous workflow actor using channel ingress and default spawn options.
    pub async fn spawn_async_workflow_channel_participant<A, C>(
        &self,
        actor: A,
        channel_name: &str,
        channel_capacity: usize,
    ) -> AsyncSagaParticipantHandle<A>
    where
        A: AsyncActor + HasSagaParticipantSupport + HasAsyncSagaWorkflowParticipants,
        A::Channel: From<SagaParticipantChannel<C>>,
        C: Send + 'static,
    {
        self.spawn_async_workflow_channel_participant_with_opts(
            actor,
            local_async::SpawnOpts::default(),
            channel_name,
            channel_capacity,
        )
        .await
    }

    /// Spawns and binds an asynchronous workflow actor using channel ingress and explicit spawn options.
    pub async fn spawn_async_workflow_channel_participant_with_opts<A, C>(
        &self,
        actor: A,
        opts: local_async::SpawnOpts,
        channel_name: &str,
        channel_capacity: usize,
    ) -> AsyncSagaParticipantHandle<A>
    where
        A: AsyncActor + HasSagaParticipantSupport + HasAsyncSagaWorkflowParticipants,
        A::Channel: From<SagaParticipantChannel<C>>,
        C: Send + 'static,
    {
        let saga_types = A::checked_saga_types()
            .expect("async workflow participant saga type registration should be valid");
        self.ensure_capture_all(&saga_types);
        let bound = self
            .bus
            .spawn_async(actor)
            .spawn_opts(opts)
            .channel::<C>(channel_name, channel_capacity)
            .bind_workflow()
            .await
            .expect("async workflow participant saga channel binding should succeed");
        self.wrap_async_handle(bound)
    }

    fn wrap_sync_handle<A: SyncActor>(
        &self,
        bound: SagaBoundParticipant<crate::binding::SyncActorHandle<A>>,
    ) -> SyncSagaParticipantHandle<A> {
        let ((actor_ref, handle), subscriptions) = bound.into_parts();
        SyncSagaParticipantHandle {
            actor_ref,
            handle: Some(handle),
            bus: self.bus.clone(),
            subscriptions,
        }
    }

    fn wrap_async_handle<A: AsyncActor>(
        &self,
        bound: SagaBoundParticipant<crate::binding::AsyncActorHandle<A>>,
    ) -> AsyncSagaParticipantHandle<A> {
        let ((actor_ref, handle), subscriptions) = bound.into_parts();
        AsyncSagaParticipantHandle {
            actor_ref,
            handle: Some(handle),
            bus: self.bus.clone(),
            subscriptions,
        }
    }

    fn ensure_capture_all(&self, saga_types: &[&str]) {
        for saga_type in saga_types {
            self.ensure_capture_saga_type(saga_type)
                .expect("valid saga_type topic");
        }
    }

    fn ensure_capture_saga_type(&self, saga_type: &str) -> Result<(), SagaBusSetupError> {
        let mut captures = self.captures.lock().unwrap_or_else(PoisonError::into_inner);
        if captures.saga_types.contains(saga_type) {
            return Ok(());
        }
        let transcript = Arc::clone(&self.transcript);
        let sub = self.bus.subscribe_checked_fn(saga_type, move |event| {
            transcript.record(event.clone());
            true
        })?;
        captures.saga_types.insert(saga_type.into());
        captures.subscriptions.push(sub);
        Ok(())
    }
}

impl Drop for SagaTestWorld {
    fn drop(&mut self) {
        let subs = {
            let mut captures = self.captures.lock().unwrap_or_else(PoisonError::into_inner);
            captures.saga_types.clear();
            std::mem::take(&mut captures.subscriptions)
        };
        for sub in subs {
            self.bus.unsubscribe(sub);
        }
    }
}

impl Default for SagaTestWorld {
    fn default() -> Self {
        Self::new()
    }
}

fn unsubscribe_all(bus: &SagaChoreographyBus, subscriptions: &mut Vec<FirehoseSubscription>) {
    for subscription in subscriptions.drain(..) {
        bus.unsubscribe(subscription);
    }
}

/// Handle owning a spawned synchronous participant actor and its bus subscriptions.
pub struct SyncSagaParticipantHandle<A>
where
    A: SyncActor,
{
    actor_ref: SyncActorRef<A>,
    handle: Option<local_sync::ActorHandle>,
    bus: SagaChoreographyBus,
    subscriptions: Vec<FirehoseSubscription>,
}

impl<A> SyncSagaParticipantHandle<A>
where
    A: SyncActor,
{
    /// Returns a clone of the actor reference.
    pub fn actor_ref(&self) -> SyncActorRef<A> {
        self.actor_ref.clone()
    }

    /// Unsubscribes from the bus and shuts down the actor.
    pub fn shutdown(mut self) {
        unsubscribe_all(&self.bus, &mut self.subscriptions);
        if let Some(handle) = self.handle.take() {
            handle.shutdown();
        }
    }
}

impl<A> Drop for SyncSagaParticipantHandle<A>
where
    A: SyncActor,
{
    fn drop(&mut self) {
        unsubscribe_all(&self.bus, &mut self.subscriptions);
        if let Some(handle) = self.handle.take() {
            handle.shutdown();
        }
    }
}

/// Handle owning a spawned asynchronous participant actor and its bus subscriptions.
pub struct AsyncSagaParticipantHandle<A>
where
    A: AsyncActor,
{
    actor_ref: AsyncActorRef<A>,
    handle: Option<local_async::ActorHandle>,
    bus: SagaChoreographyBus,
    subscriptions: Vec<FirehoseSubscription>,
}

impl<A> AsyncSagaParticipantHandle<A>
where
    A: AsyncActor,
{
    /// Returns a clone of the actor reference.
    pub fn actor_ref(&self) -> AsyncActorRef<A> {
        self.actor_ref.clone()
    }

    /// Unsubscribes from the bus and awaits actor shutdown.
    pub async fn shutdown(mut self) {
        unsubscribe_all(&self.bus, &mut self.subscriptions);
        if let Some(handle) = self.handle.take() {
            handle.abort_on_drop().shutdown().await;
        }
    }
}

impl<A> Drop for AsyncSagaParticipantHandle<A>
where
    A: AsyncActor,
{
    fn drop(&mut self) {
        unsubscribe_all(&self.bus, &mut self.subscriptions);
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        CompensationError, DependencySpec, HasSagaParticipantSupport, InMemoryParticipantStore,
        SagaParticipantSupport, SagaWorkflowParticipant, StepError, StepOutput,
    };

    use super::*;

    struct TestParticipant {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        called: bool,
    }

    impl Default for TestParticipant {
        fn default() -> Self {
            Self {
                saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
                called: false,
            }
        }
    }

    impl HasSagaParticipantSupport for TestParticipant {
        type Store = InMemoryParticipantStore;

        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }

        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }

    impl SagaParticipant for TestParticipant {
        fn step_name(&self) -> &str {
            "risk_check"
        }

        fn saga_types(&self) -> &[&'static str] {
            &["order_lifecycle"]
        }

        fn depends_on(&self) -> DependencySpec {
            DependencySpec::OnSagaStart
        }

        fn execute_step(
            &mut self,
            _context: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            self.called = true;
            Ok(StepOutput::Completed {
                output: vec![],
                compensation_data: vec![],
            })
        }

        fn compensate_step(
            &mut self,
            _context: &SagaContext,
            _compensation_data: &[u8],
        ) -> Result<crate::CompensationOutput, CompensationError> {
            Ok(crate::CompensationOutput::Completed)
        }
    }

    struct TestWorkflow;
    static TEST_WF: TestWorkflow = TestWorkflow;
    static TEST_WFS: [&'static dyn SagaWorkflowParticipant<TestParticipant>; 1] = [&TEST_WF];

    impl SagaWorkflowParticipant<TestParticipant> for TestWorkflow {
        fn step_name(&self) -> &'static str {
            "risk_check"
        }

        fn saga_types(&self) -> &[&'static str] {
            &["order_lifecycle"]
        }

        fn execute_step(
            &self,
            actor: &mut TestParticipant,
            _context: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            actor.called = true;
            Ok(StepOutput::Completed {
                output: vec![],
                compensation_data: vec![],
            })
        }

        fn compensate_step(
            &self,
            _actor: &mut TestParticipant,
            _context: &SagaContext,
            _compensation_data: &[u8],
        ) -> Result<crate::CompensationOutput, CompensationError> {
            Ok(crate::CompensationOutput::Completed)
        }
    }

    impl HasSagaWorkflowParticipants for TestParticipant {
        fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
            &TEST_WFS
        }
    }

    #[test]
    fn drive_scenario_runs_on_saga_start() {
        let mut participant = TestParticipant::default();
        let ctx = DeterministicContextBuilder::default().build();
        drive_scenario(&mut participant, [saga_started(ctx, vec![1, 2, 3])]);
        assert!(participant.called);
    }

    #[test]
    fn drive_scenario_publishes_all_emitted_events_when_bus_attached() {
        let bus = SagaChoreographyBus::new();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_sub = Arc::clone(&seen);
        let sub = bus
            .subscribe_checked_fn("order_lifecycle", move |event| {
                seen_sub
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(event.clone());
                true
            })
            .expect("subscribe should succeed");

        let mut participant = TestParticipant::default();
        participant
            .saga_support_mut()
            .attach_bus(bus.clone())
            .expect("attach bus");
        let ctx = DeterministicContextBuilder::default().build();
        drive_scenario(&mut participant, [saga_started(ctx, vec![1, 2, 3])]);
        assert!(participant.called);

        let events = seen.lock().unwrap_or_else(PoisonError::into_inner).clone();
        assert!(
            events
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::StepStarted { .. })),
            "StepStarted must be published, got: {events:?}"
        );
        assert!(
            events
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::StepCompleted { .. })),
            "StepCompleted must be published (not silently dropped), got: {events:?}"
        );
        bus.unsubscribe(sub);
    }

    #[test]
    fn drive_workflow_scenario_runs_detached_without_bus() {
        let mut participant = TestParticipant::default();
        let ctx = DeterministicContextBuilder::default()
            .with_correlation_id(10)
            .with_causation_id(11)
            .with_started_at_millis(1234)
            .with_event_at_millis(1235)
            .build();
        assert_eq!(ctx.correlation_id, 10);
        assert_eq!(ctx.causation_id, 11);
        assert_eq!(ctx.saga_started_at_millis, 1234);
        assert_eq!(ctx.event_timestamp_millis, 1235);
        drive_workflow_scenario(&mut participant, [saga_started(ctx, vec![1, 2, 3])]);
        assert!(participant.called);
    }

    #[test]
    fn try_publish_rejects_invalid_saga_type_without_panicking() {
        let world = SagaTestWorld::new();
        let ctx = DeterministicContextBuilder::default()
            .with_saga_type("bad topic")
            .build_unchecked();
        let err = world
            .try_publish(saga_started(ctx, vec![]))
            .expect_err("invalid topic must return AdmissionRejected instead of panicking");
        assert!(matches!(
            err,
            SagaBusPublishError::AdmissionRejected { saga_type, .. }
                if saga_type.as_ref() == "bad topic"
        ));
    }

    #[test]
    fn type_scoped_transcript_and_wait_helpers_isolate_same_saga_id() {
        let world = SagaTestWorld::new();
        let saga_id = SagaId::new(77);
        let ctx_a = DeterministicContextBuilder::default()
            .with_saga_id(saga_id.get())
            .with_saga_type("workflow_a")
            .with_step_name("reserve")
            .build();
        let ctx_b = DeterministicContextBuilder::default()
            .with_saga_id(saga_id.get())
            .with_saga_type("workflow_b")
            .with_step_name("charge")
            .build();

        world.publish(SagaChoreographyEvent::StepAccepted {
            context: ctx_a.clone(),
            participant_id: "p_a".into(),
            execution_id: StepExecutionId::new("exec-a"),
            deadline_at_millis: 50,
            hard_deadline_at_millis: 500,
            timeouts_enabled: true,
            timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: false,
        });
        world
            .bus
            .publish_from_resolver(SagaChoreographyEvent::SagaFailed {
                context: ctx_a.clone(),
                reason: "nope".into(),
                failure: Some(crate::SagaFailureDetails {
                    step_name: "reserve".into(),
                    participant_id: "p_a".into(),
                    error_code: None,
                    error_message: "nope".into(),
                    at_millis: 0,
                }),
            });
        world.ensure_capture_saga_type("workflow_b").unwrap();
        world
            .bus
            .publish_from_resolver(SagaChoreographyEvent::SagaCompleted {
                context: ctx_b.clone(),
            });

        assert_eq!(
            world.transcript_for_saga_type("workflow_a", saga_id).len(),
            2
        );
        assert_eq!(
            world.transcript_for_saga_type("workflow_b", saga_id).len(),
            1
        );
        let accepted = world.wait_for_step_accepted_for_type(
            "workflow_a",
            saga_id,
            "reserve",
            Duration::from_secs(1),
        );
        assert_eq!(accepted.context().saga_type(), "workflow_a");
        assert!(matches!(
            world.wait_for_terminal_for_type("workflow_b", saga_id, Duration::from_secs(1)),
            SagaTerminalOutcome::Completed { .. }
        ));
        assert!(matches!(
            world.wait_for_terminal_for_type("workflow_a", saga_id, Duration::from_secs(1)),
            SagaTerminalOutcome::Failed { .. }
        ));
    }

    #[tokio::test]
    async fn wait_for_event_async_and_drop_abort_work_cleanly() {
        let world = Arc::new(SagaTestWorld::new());
        let world_pub = Arc::clone(&world);
        let ctx = DeterministicContextBuilder::default()
            .with_saga_id(88)
            .with_saga_type("async_wait_wf")
            .build();
        let publisher = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            world_pub.ensure_capture_saga_type(ctx.saga_type()).unwrap();
            world_pub
                .bus
                .publish_from_resolver(SagaChoreographyEvent::SagaCompleted { context: ctx });
        });
        let outcome = world
            .wait_for_terminal_async(SagaId::new(88), Duration::from_secs(2))
            .await;
        assert!(matches!(outcome, SagaTerminalOutcome::Completed { .. }));
        publisher.await.unwrap();

        struct IdleAsyncActor;
        impl AsyncActor for IdleAsyncActor {
            type Contract = local_async::contract::TellOnly;
            type Tell = ();
            type Ask = ();
            type Reply = ();
            type Channel = ();
            type PubSub = ();
            type Broadcast = ();
        }
        let (actor_ref, handle) = local_async::spawn(IdleAsyncActor).await;
        let wrapper = AsyncSagaParticipantHandle {
            actor_ref: actor_ref.clone(),
            handle: Some(handle),
            bus: world.bus(),
            subscriptions: Vec::new(),
        };
        drop(wrapper);
        tokio::time::timeout(Duration::from_secs(2), async {
            while actor_ref.try_tell(()).is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dropping AsyncSagaParticipantHandle must abort background actor task");
    }

    #[tokio::test]
    async fn cancelling_async_participant_shutdown_aborts_task_and_releases_lease() {
        struct BlockingAsyncActor {
            entered: Arc<tokio::sync::Notify>,
            lease_released: Arc<std::sync::atomic::AtomicBool>,
            released_notify: Arc<tokio::sync::Notify>,
        }

        impl Drop for BlockingAsyncActor {
            fn drop(&mut self) {
                self.lease_released
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                self.released_notify.notify_waiters();
            }
        }

        impl AsyncActor for BlockingAsyncActor {
            type Contract = local_async::contract::TellOnly;
            type Tell = ();
            type Ask = ();
            type Reply = ();
            type Channel = ();
            type PubSub = ();
            type Broadcast = ();

            async fn handle_tell(&mut self, _: (), _: &mut local_async::AsyncContext) {
                self.entered.notify_waiters();
                std::future::pending::<()>().await;
            }
        }

        let world = SagaTestWorld::new();
        let entered = Arc::new(tokio::sync::Notify::new());
        let lease_released = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let released_notify = Arc::new(tokio::sync::Notify::new());
        let (actor_ref, handle) = local_async::spawn(BlockingAsyncActor {
            entered: Arc::clone(&entered),
            lease_released: Arc::clone(&lease_released),
            released_notify: Arc::clone(&released_notify),
        })
        .await;
        actor_ref.try_tell(()).expect("tell should enqueue");
        tokio::time::timeout(Duration::from_secs(1), entered.notified())
            .await
            .expect("actor should enter blocking handler");

        let wrapper = AsyncSagaParticipantHandle {
            actor_ref: actor_ref.clone(),
            handle: Some(handle),
            bus: world.bus(),
            subscriptions: Vec::new(),
        };
        let mut shutdown_fut = Box::pin(wrapper.shutdown());
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut shutdown_fut)
                .await
                .is_err(),
            "shutdown should remain pending while actor blocks in handler"
        );
        drop(shutdown_fut);

        tokio::time::timeout(Duration::from_secs(1), async {
            while !lease_released.load(std::sync::atomic::Ordering::SeqCst) {
                released_notify.notified().await;
            }
        })
        .await
        .expect(
            "cancelling AsyncSagaParticipantHandle::shutdown must abort task and release lease",
        );
        assert!(
            actor_ref.try_tell(()).is_err(),
            "actor task must be terminated after shutdown cancellation"
        );
    }
}
