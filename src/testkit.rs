//! Test helpers for participant choreography tests.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, Once};
use std::time::{Duration, Instant};

use icanact_core::local::{FirehoseSubscription, PublishStats};

use crate::bus::{SagaBusConfig, SagaBusPublishError, SagaBusSetupError};
use crate::durability::{
    AcceptedCompensationCompletion, AcceptedCompensationFailure, AcceptedStepCompletion,
    AcceptedStepFailure, SagaIngress,
};
use crate::helpers::handle_saga_event_with_emit;
use crate::traits::HasAsyncSagaWorkflowParticipants;
use crate::{
    AcceptedStepError, AcceptedStepPolicy, AllowsSagaTellIngress, AsyncSagaParticipant,
    HasSagaParticipantSupport, HasSagaWorkflowParticipants, SagaChoreographyBus,
    SagaChoreographyEvent, SagaContext, SagaId, SagaParticipant, SagaParticipantChannel,
    SagaStateExt, SagaTerminalOutcome, StepExecutionId, TerminalPolicy,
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

    /// Builds a `SagaContext` from the configured fields.
    #[must_use]
    pub fn build(self) -> SagaContext {
        SagaContext::from_parts(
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
pub fn drive_scenario<P>(
    participant: &mut P,
    events: impl IntoIterator<Item = SagaChoreographyEvent>,
) where
    P: SagaParticipant + SagaStateExt,
{
    for event in events {
        handle_saga_event_with_emit(participant, event, |_| {});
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

#[derive(Clone, Debug)]
enum TranscriptTell {
    Record(SagaChoreographyEvent),
}

impl icanact_core::TellAskTell for TranscriptTell {}

#[derive(Clone, Debug)]
enum TranscriptAsk {
    Snapshot,
    SnapshotSince(usize),
    EnsureCapture(Box<str>),
}

#[derive(Clone, Debug)]
enum TranscriptReply {
    Snapshot(Vec<SagaChoreographyEvent>),
    CaptureWasNew(bool),
}

struct TranscriptActor {
    events: Vec<SagaChoreographyEvent>,
    captured_saga_types: HashSet<Box<str>>,
    notify: Arc<tokio::sync::Notify>,
}

impl TranscriptActor {
    fn new(notify: Arc<tokio::sync::Notify>) -> Self {
        Self {
            events: Vec::new(),
            captured_saga_types: HashSet::new(),
            notify,
        }
    }
}

impl icanact_core::local_sync::SyncActor for TranscriptActor {
    type Contract = icanact_core::local_sync::contract::TellAsk;
    type Tell = TranscriptTell;
    type Ask = TranscriptAsk;
    type Reply = TranscriptReply;
    type Channel = ();
    type PubSub = ();
    type Broadcast = ();

    fn handle_tell(&mut self, msg: Self::Tell) {
        match msg {
            TranscriptTell::Record(event) => {
                self.events.push(event);
                self.notify.notify_waiters();
            }
        }
    }

    fn handle_ask(&mut self, msg: Self::Ask) -> Self::Reply {
        match msg {
            TranscriptAsk::Snapshot => TranscriptReply::Snapshot(self.events.clone()),
            TranscriptAsk::SnapshotSince(start) => {
                let slice = self.events.get(start..).unwrap_or(&[]);
                TranscriptReply::Snapshot(slice.to_vec())
            }
            TranscriptAsk::EnsureCapture(saga_type) => {
                TranscriptReply::CaptureWasNew(self.captured_saga_types.insert(saga_type))
            }
        }
    }
}

/// Actor-ref-centric harness for exercising real saga participants over the real runtime path.
pub struct SagaTestWorld {
    bus: SagaChoreographyBus,
    transcript_ref: icanact_core::local_sync::SyncActorRef<TranscriptActor>,
    transcript_notify: Arc<tokio::sync::Notify>,
    transcript_handle: Option<icanact_core::local_sync::ActorHandle>,
    capture_subscriptions: Mutex<Vec<FirehoseSubscription>>,
}

impl SagaTestWorld {
    /// Creates a test world using `SagaBusConfig::from_env()`.
    pub fn new() -> Self {
        Self::with_config(SagaBusConfig::from_env())
    }

    /// Creates a test world using the provided bus configuration.
    pub fn with_config(config: SagaBusConfig) -> Self {
        let transcript_notify = Arc::new(tokio::sync::Notify::new());
        let (transcript_ref, transcript_handle) =
            icanact_core::local_sync::spawn(TranscriptActor::new(Arc::clone(&transcript_notify)));
        Self {
            bus: SagaChoreographyBus::with_config(config),
            transcript_ref,
            transcript_notify,
            transcript_handle: Some(transcript_handle),
            capture_subscriptions: Mutex::new(Vec::new()),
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
        self.ensure_capture_saga_type(event.context().saga_type.as_ref());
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
        self.ensure_capture_saga_type(policy.saga_type());
        self.bus.attach_terminal_resolver(policy, responder)
    }

    /// Returns a snapshot of all captured choreography events.
    pub fn transcript(&self) -> Vec<SagaChoreographyEvent> {
        match self
            .transcript_ref
            .ask(TranscriptAsk::Snapshot)
            .expect("saga transcript actor should reply")
        {
            TranscriptReply::Snapshot(events) => events,
            TranscriptReply::CaptureWasNew(_) => unreachable!("snapshot ask must return events"),
        }
    }

    /// Returns captured choreography events filtered to `saga_id`.
    pub fn transcript_for_saga(&self, saga_id: SagaId) -> Vec<SagaChoreographyEvent> {
        self.transcript()
            .into_iter()
            .filter(|event| event.context().saga_id == saga_id)
            .collect()
    }

    /// Blocks until a captured event matches `predicate`, panicking after `timeout`.
    pub fn wait_for_event<P>(&self, predicate: P, timeout: Duration) -> SagaChoreographyEvent
    where
        P: Fn(&SagaChoreographyEvent) -> bool,
    {
        let deadline = Instant::now() + timeout;
        let mut next_index = 0usize;
        loop {
            let batch = self.transcript_since(next_index);
            next_index = next_index.saturating_add(batch.len());
            if let Some(found) = batch.into_iter().find(|event| predicate(event)) {
                return found;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for saga testkit event"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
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

    /// Blocks until `saga_id` emits `StepAccepted` for `step_name`.
    pub fn wait_for_step_accepted(
        &self,
        saga_id: SagaId,
        step_name: &str,
        timeout: Duration,
    ) -> SagaChoreographyEvent {
        self.wait_for_event(
            {
                let step_name = step_name.to_string();
                move |event| {
                    matches!(
                        event,
                        SagaChoreographyEvent::StepAccepted { context, .. }
                            if context.saga_id == saga_id && context.step_name.as_ref() == step_name
                    )
                }
            },
            timeout,
        )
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

    /// Completes an accepted compensation on `actor` without a participant or workflow wrapper and publishes the event.
    pub fn complete_accepted_compensation<A>(
        &self,
        actor: &mut A,
        saga_type: &str,
        saga_id: SagaId,
        execution_id: StepExecutionId,
        completion: AcceptedCompensationCompletion,
    ) -> Result<PublishStats, AcceptedStepError>
    where
        A: SagaStateExt,
    {
        let event = actor
            .accepted_compensation(saga_type, saga_id, execution_id)
            .complete_raw(completion)?;
        Ok(self.publish(event))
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

    fn transcript_since(&self, start: usize) -> Vec<SagaChoreographyEvent> {
        match self
            .transcript_ref
            .ask(TranscriptAsk::SnapshotSince(start))
            .expect("saga transcript actor should reply")
        {
            TranscriptReply::Snapshot(events) => events,
            TranscriptReply::CaptureWasNew(_) => unreachable!("snapshot ask must return events"),
        }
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
        let deadline = tokio::time::Instant::now() + timeout;
        let mut next_index = 0usize;
        loop {
            // Register before reading so a Record + notify_waiters between the
            // snapshot check and awaiting cannot lose a wakeup.
            let mut notified = std::pin::pin!(self.transcript_notify.notified());
            notified.as_mut().enable();

            let batch = self.transcript_since(next_index);
            next_index = next_index.saturating_add(batch.len());
            if let Some(found) = batch.into_iter().find(|event| predicate(event)) {
                return found;
            }

            tokio::time::timeout_at(deadline, notified)
                .await
                .expect("timed out waiting for saga testkit event");
        }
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

    /// Spawns and binds a synchronous participant using tell ingress and default spawn options.
    pub fn spawn_sync_participant<A, F>(
        &self,
        actor: A,
        map_event: F,
    ) -> SyncSagaParticipantHandle<A>
    where
        A: icanact_core::local_sync::SyncActor
            + SagaParticipant
            + HasSagaParticipantSupport
            + AllowsSagaTellIngress,
        A::Contract: icanact_core::local_sync::contract::SupportsTell<A>,
        F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
    {
        self.spawn_sync_participant_with_opts(
            actor,
            icanact_core::local_sync::SpawnOpts::default(),
            map_event,
        )
    }

    /// Spawns and binds a synchronous participant using tell ingress and explicit spawn options.
    pub fn spawn_sync_participant_with_opts<A, F>(
        &self,
        actor: A,
        opts: icanact_core::local_sync::SpawnOpts,
        map_event: F,
    ) -> SyncSagaParticipantHandle<A>
    where
        A: icanact_core::local_sync::SyncActor
            + SagaParticipant
            + HasSagaParticipantSupport
            + AllowsSagaTellIngress,
        A::Contract: icanact_core::local_sync::contract::SupportsTell<A>,
        F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
    {
        for saga_type in actor.saga_types() {
            self.ensure_capture_saga_type(saga_type);
        }
        let ((actor_ref, handle), subscriptions) = self
            .bus
            .spawn_sync(actor)
            .spawn_opts(opts)
            .tell(map_event)
            .bind_participant()
            .expect("sync participant saga tell binding should succeed");
        SyncSagaParticipantHandle {
            actor_ref,
            handle: Some(handle),
            bus: self.bus.clone(),
            subscriptions,
        }
    }

    /// Spawns and binds a synchronous participant using channel ingress.
    pub fn spawn_sync_channel_participant<A, C>(
        &self,
        actor: A,
        channel_name: &str,
        channel_capacity: usize,
    ) -> SyncSagaParticipantHandle<A>
    where
        A: icanact_core::local_sync::SyncActor + SagaParticipant + HasSagaParticipantSupport,
        <A as icanact_core::local_sync::SyncActor>::Contract:
            icanact_core::local_sync::contract::SupportsTell<A>,
        <A as icanact_core::local_sync::SyncActor>::Channel: From<SagaParticipantChannel<C>>,
        C: Send + 'static,
    {
        for saga_type in actor.saga_types() {
            self.ensure_capture_saga_type(saga_type);
        }
        let ((actor_ref, handle), subscriptions) = self
            .bus
            .spawn_sync(actor)
            .channel::<C>(channel_name, channel_capacity)
            .bind_participant()
            .expect("sync participant saga channel binding should succeed");
        SyncSagaParticipantHandle {
            actor_ref,
            handle: Some(handle),
            bus: self.bus.clone(),
            subscriptions,
        }
    }

    /// Spawns and binds a synchronous workflow actor using channel ingress and default spawn options.
    pub fn spawn_sync_workflow_channel_participant<A, C>(
        &self,
        actor: A,
        channel_name: &str,
        channel_capacity: usize,
    ) -> SyncSagaParticipantHandle<A>
    where
        A: icanact_core::local_sync::SyncActor
            + HasSagaParticipantSupport
            + HasSagaWorkflowParticipants,
        <A as icanact_core::local_sync::SyncActor>::Contract:
            icanact_core::local_sync::contract::SupportsTell<A>,
        <A as icanact_core::local_sync::SyncActor>::Channel: From<SagaParticipantChannel<C>>,
        C: Send + 'static,
    {
        self.spawn_sync_workflow_channel_participant_with_opts(
            actor,
            icanact_core::local_sync::SpawnOpts::default(),
            channel_name,
            channel_capacity,
        )
    }

    /// Spawns and binds a synchronous workflow actor using channel ingress and explicit spawn options.
    pub fn spawn_sync_workflow_channel_participant_with_opts<A, C>(
        &self,
        actor: A,
        opts: icanact_core::local_sync::SpawnOpts,
        channel_name: &str,
        channel_capacity: usize,
    ) -> SyncSagaParticipantHandle<A>
    where
        A: icanact_core::local_sync::SyncActor
            + HasSagaParticipantSupport
            + HasSagaWorkflowParticipants,
        <A as icanact_core::local_sync::SyncActor>::Contract:
            icanact_core::local_sync::contract::SupportsTell<A>,
        <A as icanact_core::local_sync::SyncActor>::Channel: From<SagaParticipantChannel<C>>,
        C: Send + 'static,
    {
        let saga_types = A::checked_saga_types()
            .expect("workflow participant saga type registration should be valid");
        for saga_type in &saga_types {
            self.ensure_capture_saga_type(saga_type);
        }
        let ((actor_ref, handle), subscriptions) = self
            .bus
            .spawn_sync(actor)
            .spawn_opts(opts)
            .channel::<C>(channel_name, channel_capacity)
            .bind_workflow()
            .expect("sync workflow participant saga channel binding should succeed");
        SyncSagaParticipantHandle {
            actor_ref,
            handle: Some(handle),
            bus: self.bus.clone(),
            subscriptions,
        }
    }

    /// Constructs, spawns, and binds a synchronous participant using tell ingress and default spawn options.
    pub fn spawn_sync_participant_args<A, Args, FMake, F>(
        &self,
        args: Args,
        make: FMake,
        map_event: F,
    ) -> SyncSagaParticipantHandle<A>
    where
        A: icanact_core::local_sync::SyncActor
            + SagaParticipant
            + HasSagaParticipantSupport
            + AllowsSagaTellIngress,
        FMake: FnOnce(Args) -> A,
        A::Contract: icanact_core::local_sync::contract::SupportsTell<A>,
        F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
    {
        self.spawn_sync_participant_with_opts(make(args), Default::default(), map_event)
    }

    /// Constructs, spawns, and binds a synchronous participant using tell ingress and explicit spawn options.
    pub fn spawn_sync_participant_args_with_opts<A, Args, FMake, F>(
        &self,
        args: Args,
        make: FMake,
        opts: icanact_core::local_sync::SpawnOpts,
        map_event: F,
    ) -> SyncSagaParticipantHandle<A>
    where
        A: icanact_core::local_sync::SyncActor
            + SagaParticipant
            + HasSagaParticipantSupport
            + AllowsSagaTellIngress,
        FMake: FnOnce(Args) -> A,
        A::Contract: icanact_core::local_sync::contract::SupportsTell<A>,
        F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
    {
        self.spawn_sync_participant_with_opts(make(args), opts, map_event)
    }

    /// Spawns and binds an asynchronous participant using tell ingress and default spawn options.
    pub async fn spawn_async_participant<A, F>(
        &self,
        actor: A,
        map_event: F,
    ) -> AsyncSagaParticipantHandle<A>
    where
        A: icanact_core::local_async::AsyncActor
            + AsyncSagaParticipant
            + HasSagaParticipantSupport
            + AllowsSagaTellIngress,
        A::Contract: icanact_core::local_async::contract::SupportsTell<A>,
        F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
    {
        self.spawn_async_participant_with_opts(
            actor,
            icanact_core::local_async::SpawnOpts::default(),
            map_event,
        )
        .await
    }

    /// Spawns and binds an asynchronous participant using tell ingress and explicit spawn options.
    pub async fn spawn_async_participant_with_opts<A, F>(
        &self,
        actor: A,
        opts: icanact_core::local_async::SpawnOpts,
        map_event: F,
    ) -> AsyncSagaParticipantHandle<A>
    where
        A: icanact_core::local_async::AsyncActor
            + AsyncSagaParticipant
            + HasSagaParticipantSupport
            + AllowsSagaTellIngress,
        A::Contract: icanact_core::local_async::contract::SupportsTell<A>,
        F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
    {
        for saga_type in actor.saga_types() {
            self.ensure_capture_saga_type(saga_type);
        }
        let ((actor_ref, handle), subscriptions) = self
            .bus
            .spawn_async(actor)
            .spawn_opts(opts)
            .tell(map_event)
            .bind_participant()
            .await
            .expect("async participant saga tell binding should succeed");
        AsyncSagaParticipantHandle {
            actor_ref,
            handle: Some(handle),
            bus: self.bus.clone(),
            subscriptions,
        }
    }

    /// Spawns and binds an asynchronous participant using channel ingress.
    pub async fn spawn_async_channel_participant<A, C>(
        &self,
        actor: A,
        channel_name: &str,
        channel_capacity: usize,
    ) -> AsyncSagaParticipantHandle<A>
    where
        A: icanact_core::local_async::AsyncActor + AsyncSagaParticipant + HasSagaParticipantSupport,
        <A as icanact_core::local_async::AsyncActor>::Channel: From<SagaParticipantChannel<C>>,
        C: Send + 'static,
    {
        for saga_type in actor.saga_types() {
            self.ensure_capture_saga_type(saga_type);
        }
        let ((actor_ref, handle), subscriptions) = self
            .bus
            .spawn_async(actor)
            .channel::<C>(channel_name, channel_capacity)
            .bind_participant()
            .await
            .expect("async participant saga channel binding should succeed");
        AsyncSagaParticipantHandle {
            actor_ref,
            handle: Some(handle),
            bus: self.bus.clone(),
            subscriptions,
        }
    }

    /// Spawns and binds an asynchronous workflow actor using channel ingress and default spawn options.
    pub async fn spawn_async_workflow_channel_participant<A, C>(
        &self,
        actor: A,
        channel_name: &str,
        channel_capacity: usize,
    ) -> AsyncSagaParticipantHandle<A>
    where
        A: icanact_core::local_async::AsyncActor
            + HasSagaParticipantSupport
            + HasAsyncSagaWorkflowParticipants,
        <A as icanact_core::local_async::AsyncActor>::Channel: From<SagaParticipantChannel<C>>,
        C: Send + 'static,
    {
        self.spawn_async_workflow_channel_participant_with_opts(
            actor,
            icanact_core::local_async::SpawnOpts::default(),
            channel_name,
            channel_capacity,
        )
        .await
    }

    /// Spawns and binds an asynchronous workflow actor using channel ingress and explicit spawn options.
    pub async fn spawn_async_workflow_channel_participant_with_opts<A, C>(
        &self,
        actor: A,
        opts: icanact_core::local_async::SpawnOpts,
        channel_name: &str,
        channel_capacity: usize,
    ) -> AsyncSagaParticipantHandle<A>
    where
        A: icanact_core::local_async::AsyncActor
            + HasSagaParticipantSupport
            + HasAsyncSagaWorkflowParticipants,
        <A as icanact_core::local_async::AsyncActor>::Channel: From<SagaParticipantChannel<C>>,
        C: Send + 'static,
    {
        let saga_types = A::checked_saga_types()
            .expect("async workflow participant saga type registration should be valid");
        for saga_type in &saga_types {
            self.ensure_capture_saga_type(saga_type);
        }
        let ((actor_ref, handle), subscriptions) = self
            .bus
            .spawn_async(actor)
            .spawn_opts(opts)
            .channel::<C>(channel_name, channel_capacity)
            .bind_workflow()
            .await
            .expect("async workflow participant saga channel binding should succeed");
        AsyncSagaParticipantHandle {
            actor_ref,
            handle: Some(handle),
            bus: self.bus.clone(),
            subscriptions,
        }
    }

    /// Constructs, spawns, and binds an asynchronous participant using tell ingress and default spawn options.
    pub async fn spawn_async_participant_args<A, Args, FMake, F>(
        &self,
        args: Args,
        make: FMake,
        map_event: F,
    ) -> AsyncSagaParticipantHandle<A>
    where
        A: icanact_core::local_async::AsyncActor
            + AsyncSagaParticipant
            + HasSagaParticipantSupport
            + AllowsSagaTellIngress,
        FMake: FnOnce(Args) -> A,
        A::Contract: icanact_core::local_async::contract::SupportsTell<A>,
        F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
    {
        self.spawn_async_participant_with_opts(make(args), Default::default(), map_event)
            .await
    }

    /// Constructs, spawns, and binds an asynchronous participant using tell ingress and explicit spawn options.
    pub async fn spawn_async_participant_args_with_opts<A, Args, FMake, F>(
        &self,
        args: Args,
        make: FMake,
        opts: icanact_core::local_async::SpawnOpts,
        map_event: F,
    ) -> AsyncSagaParticipantHandle<A>
    where
        A: icanact_core::local_async::AsyncActor
            + AsyncSagaParticipant
            + HasSagaParticipantSupport
            + AllowsSagaTellIngress,
        FMake: FnOnce(Args) -> A,
        A::Contract: icanact_core::local_async::contract::SupportsTell<A>,
        F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
    {
        self.spawn_async_participant_with_opts(make(args), opts, map_event)
            .await
    }

    fn ensure_capture_saga_type(&self, saga_type: &str) {
        let capture_was_new = match self
            .transcript_ref
            .ask(TranscriptAsk::EnsureCapture(saga_type.into()))
            .expect("saga transcript actor should reply")
        {
            TranscriptReply::CaptureWasNew(was_new) => was_new,
            TranscriptReply::Snapshot(_) => unreachable!("capture ask must return capture state"),
        };
        if !capture_was_new {
            return;
        }
        let transcript_ref = self.transcript_ref.clone();
        let sub = self
            .bus
            .subscribe_checked_fn(saga_type, move |event| {
                transcript_ref.tell(TranscriptTell::Record(event.clone()));
                true
            })
            .expect("valid saga_type topic");
        self.capture_subscriptions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(sub);
    }
}

impl Drop for SagaTestWorld {
    fn drop(&mut self) {
        let subs = {
            let mut guard = self
                .capture_subscriptions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        for sub in subs {
            self.bus.unsubscribe(sub);
        }
        if let Some(handle) = self.transcript_handle.take() {
            handle.shutdown();
        }
    }
}

impl Default for SagaTestWorld {
    fn default() -> Self {
        Self::new()
    }
}

/// Handle owning a spawned synchronous participant actor and its bus subscriptions.
pub struct SyncSagaParticipantHandle<A>
where
    A: icanact_core::local_sync::SyncActor,
{
    actor_ref: icanact_core::local_sync::SyncActorRef<A>,
    handle: Option<icanact_core::local_sync::ActorHandle>,
    bus: SagaChoreographyBus,
    subscriptions: Vec<FirehoseSubscription>,
}

impl<A> SyncSagaParticipantHandle<A>
where
    A: icanact_core::local_sync::SyncActor,
{
    /// Returns a clone of the actor reference.
    pub fn actor_ref(&self) -> icanact_core::local_sync::SyncActorRef<A> {
        self.actor_ref.clone()
    }

    /// Unsubscribes from the bus and shuts down the actor.
    pub fn shutdown(mut self) {
        for subscription in self.subscriptions.drain(..) {
            self.bus.unsubscribe(subscription);
        }
        if let Some(handle) = self.handle.take() {
            handle.shutdown();
        }
    }
}

impl<A> Drop for SyncSagaParticipantHandle<A>
where
    A: icanact_core::local_sync::SyncActor,
{
    fn drop(&mut self) {
        for subscription in self.subscriptions.drain(..) {
            self.bus.unsubscribe(subscription);
        }
        if let Some(handle) = self.handle.take() {
            handle.shutdown();
        }
    }
}

/// Handle owning a spawned asynchronous participant actor and its bus subscriptions.
pub struct AsyncSagaParticipantHandle<A>
where
    A: icanact_core::local_async::AsyncActor,
{
    actor_ref: icanact_core::local_async::AsyncActorRef<A>,
    handle: Option<icanact_core::local_async::ActorHandle>,
    bus: SagaChoreographyBus,
    subscriptions: Vec<FirehoseSubscription>,
}

impl<A> AsyncSagaParticipantHandle<A>
where
    A: icanact_core::local_async::AsyncActor,
{
    /// Returns a clone of the actor reference.
    pub fn actor_ref(&self) -> icanact_core::local_async::AsyncActorRef<A> {
        self.actor_ref.clone()
    }

    /// Unsubscribes from the bus and awaits actor shutdown.
    pub async fn shutdown(mut self) {
        for subscription in self.subscriptions.drain(..) {
            self.bus.unsubscribe(subscription);
        }
        if let Some(handle) = self.handle.take() {
            handle.shutdown().await;
        }
    }
}

impl<A> Drop for AsyncSagaParticipantHandle<A>
where
    A: icanact_core::local_async::AsyncActor,
{
    fn drop(&mut self) {
        for subscription in self.subscriptions.drain(..) {
            self.bus.unsubscribe(subscription);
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
}
