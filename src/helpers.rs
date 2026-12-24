//! Helper functions for saga handling
//!
//! Both the sync and async entry points share one fail-closed protocol:
//!
//! * the durable journal (never a bounded memory cache) decides whether an event's
//!   run may be processed (`inspect_with_legacy_check` / `admit_event`);
//! * storage failures visibly quarantine rather than masquerading as duplicates;
//! * execution and undo intent are persisted before the business effect runs;
//! * user business hooks run inside panic boundaries that durably quarantine and
//!   re-unwind;
//! * success (`StepCompleted`, `CompensationCompleted`) is only published after its
//!   result was durably recorded, otherwise the run is quarantined with evidence
//!   (including declared effect and dispatch receipt);
//! * terminal outcomes leave a durable tombstone; journals and dedupe are never
//!   pruned automatically.

use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::state_ext::{
    check_high_water_healthy, completed_dependency_steps_from_entries,
    forward_execution_recorded_from_entries, inspect_with_legacy_check,
    retain_terminal_event_with_outcome_strict, run_evidence, scan_runs,
};
use crate::support::scope_key;
use crate::{
    ActiveSagaExecutionPhase, AsyncSagaParticipant, AsyncSagaWorkflowParticipant,
    CompensationError, CompensationOutput, DependencySpec, EffectDispatchError,
    EffectDispatchOutcome, EffectDispatchRequest, JournalEntry, ParticipantAdmission,
    ParticipantEvent, ParticipantForwardOutcome, ParticipantRunEvidence, ParticipantStore,
    ParticipantTerminalKind, SagaBoxFuture, SagaChoreographyEvent, SagaContext, SagaFailureDetails,
    SagaParticipant, SagaParticipantState, SagaStateEntry, SagaStateExt, SagaWorkflowParticipant,
    StepError, StepOutput, StoreAdmission,
};

/// Safe panic boundary for `Unpin` futures (including `SagaBoxFuture`).
struct CatchUnwindFuture<F>(F);

impl<F: Future + Unpin> Future for CatchUnwindFuture<F> {
    type Output = std::thread::Result<F::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match catch_unwind(AssertUnwindSafe(|| Pin::new(&mut self.0).poll(cx))) {
            Ok(Poll::Ready(val)) => Poll::Ready(Ok(val)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

/// Owned work prepared by the synchronous protocol; no actor borrow crosses business IO.
enum Prepared {
    Step {
        trigger_context: SagaContext,
        exec_context: SagaContext,
        input: Vec<u8>,
        saga_input: Vec<u8>,
    },
    Compensation {
        context: SagaContext,
        saga_input: Vec<u8>,
        data: Vec<u8>,
    },
    Notify {
        context: SagaContext,
        notification: Notification,
        terminal: bool,
    },
    Ignore,
}

enum Notification {
    Completed,
    Failed(Box<str>),
    Quarantined(Box<str>),
    Compensated,
    None,
}

/// Internal adapter unifying `SagaParticipant` and `SagaWorkflowParticipant<A>`.
trait SyncStepAdapter<A> {
    fn who(&self, actor: &A) -> Who;
    fn depends_on(&self, actor: &A) -> DependencySpec;
    fn matches_saga_type(&self, actor: &A, saga_type: &str) -> bool;
    fn execute_step(
        &self,
        actor: &mut A,
        context: &SagaContext,
        input: &[u8],
    ) -> Result<StepOutput, StepError>;
    fn dispatch_effect(
        &self,
        actor: &mut A,
        request: &EffectDispatchRequest<'_>,
    ) -> Result<EffectDispatchOutcome, EffectDispatchError>;
    fn compensate_step(
        &self,
        actor: &mut A,
        context: &SagaContext,
        data: &[u8],
    ) -> Result<CompensationOutput, CompensationError>;
    fn on_saga_completed(&self, actor: &mut A, context: &SagaContext);
    fn on_saga_failed(&self, actor: &mut A, context: &SagaContext, reason: &str);
    fn on_quarantined(&self, actor: &mut A, context: &SagaContext, reason: &str);
    fn on_compensation_completed(&self, actor: &mut A, context: &SagaContext);
}

struct SelfSyncParticipant;

impl<P: SagaParticipant> SyncStepAdapter<P> for SelfSyncParticipant {
    fn who(&self, actor: &P) -> Who {
        Who::sync(actor)
    }

    fn depends_on(&self, actor: &P) -> DependencySpec {
        actor.depends_on()
    }

    fn matches_saga_type(&self, actor: &P, saga_type: &str) -> bool {
        actor.saga_types().contains(&saga_type)
    }

    fn execute_step(
        &self,
        actor: &mut P,
        context: &SagaContext,
        input: &[u8],
    ) -> Result<StepOutput, StepError> {
        actor.execute_step(context, input)
    }

    fn dispatch_effect(
        &self,
        actor: &mut P,
        request: &EffectDispatchRequest<'_>,
    ) -> Result<EffectDispatchOutcome, EffectDispatchError> {
        actor.dispatch_effect(request)
    }

    fn compensate_step(
        &self,
        actor: &mut P,
        context: &SagaContext,
        data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        actor.compensate_step(context, data)
    }

    fn on_saga_completed(&self, actor: &mut P, context: &SagaContext) {
        actor.on_saga_completed(context);
    }

    fn on_saga_failed(&self, actor: &mut P, context: &SagaContext, reason: &str) {
        actor.on_saga_failed(context, reason);
    }

    fn on_quarantined(&self, actor: &mut P, context: &SagaContext, reason: &str) {
        actor.on_quarantined(context, reason);
    }

    fn on_compensation_completed(&self, actor: &mut P, context: &SagaContext) {
        actor.on_compensation_completed(context);
    }
}

struct WorkflowSyncAdapter<A: 'static>(&'static dyn SagaWorkflowParticipant<A>);

impl<A: 'static> SyncStepAdapter<A> for WorkflowSyncAdapter<A> {
    fn who(&self, _actor: &A) -> Who {
        Who {
            step: self.0.step_name().into(),
            participant_id: self.0.participant_id_owned(),
        }
    }

    fn depends_on(&self, _actor: &A) -> DependencySpec {
        self.0.depends_on()
    }

    fn matches_saga_type(&self, _actor: &A, saga_type: &str) -> bool {
        self.0.saga_types().contains(&saga_type)
    }

    fn execute_step(
        &self,
        actor: &mut A,
        context: &SagaContext,
        input: &[u8],
    ) -> Result<StepOutput, StepError> {
        self.0.execute_step(actor, context, input)
    }

    fn dispatch_effect(
        &self,
        actor: &mut A,
        request: &EffectDispatchRequest<'_>,
    ) -> Result<EffectDispatchOutcome, EffectDispatchError> {
        self.0.dispatch_effect(actor, request)
    }

    fn compensate_step(
        &self,
        actor: &mut A,
        context: &SagaContext,
        data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        self.0.compensate_step(actor, context, data)
    }

    fn on_saga_completed(&self, actor: &mut A, context: &SagaContext) {
        self.0.on_saga_completed(actor, context);
    }

    fn on_saga_failed(&self, actor: &mut A, context: &SagaContext, reason: &str) {
        self.0.on_saga_failed(actor, context, reason);
    }

    fn on_quarantined(&self, actor: &mut A, context: &SagaContext, reason: &str) {
        self.0.on_quarantined(actor, context, reason);
    }

    fn on_compensation_completed(&self, actor: &mut A, context: &SagaContext) {
        self.0.on_compensation_completed(actor, context);
    }
}

/// Internal adapter unifying `AsyncSagaParticipant` and `AsyncSagaWorkflowParticipant<A>`.
trait AsyncStepAdapter<A> {
    fn who(&self, actor: &A) -> Who;
    fn depends_on(&self, actor: &A) -> DependencySpec;
    fn matches_saga_type(&self, actor: &A, saga_type: &str) -> bool;
    fn execute_step<'a>(
        &'a self,
        actor: &'a mut A,
        context: &'a SagaContext,
        input: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<StepOutput, StepError>>;
    fn dispatch_effect<'a>(
        &'a self,
        actor: &'a mut A,
        request: &'a EffectDispatchRequest<'a>,
    ) -> SagaBoxFuture<'a, Result<EffectDispatchOutcome, EffectDispatchError>>;
    fn compensate_step<'a>(
        &'a self,
        actor: &'a mut A,
        context: &'a SagaContext,
        data: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>>;
    fn on_saga_completed(&self, actor: &mut A, context: &SagaContext);
    fn on_saga_failed(&self, actor: &mut A, context: &SagaContext, reason: &str);
    fn on_quarantined(&self, actor: &mut A, context: &SagaContext, reason: &str);
    fn on_compensation_completed(&self, actor: &mut A, context: &SagaContext);
}

struct SelfAsyncParticipant;

impl<P: AsyncSagaParticipant> AsyncStepAdapter<P> for SelfAsyncParticipant {
    fn who(&self, actor: &P) -> Who {
        Who::asynchronous(actor)
    }

    fn depends_on(&self, actor: &P) -> DependencySpec {
        actor.depends_on()
    }

    fn matches_saga_type(&self, actor: &P, saga_type: &str) -> bool {
        actor.saga_types().contains(&saga_type)
    }

    fn execute_step<'a>(
        &'a self,
        actor: &'a mut P,
        context: &'a SagaContext,
        input: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<StepOutput, StepError>> {
        actor.execute_step(context, input)
    }

    fn dispatch_effect<'a>(
        &'a self,
        actor: &'a mut P,
        request: &'a EffectDispatchRequest<'a>,
    ) -> SagaBoxFuture<'a, Result<EffectDispatchOutcome, EffectDispatchError>> {
        actor.dispatch_effect(request)
    }

    fn compensate_step<'a>(
        &'a self,
        actor: &'a mut P,
        context: &'a SagaContext,
        data: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>> {
        actor.compensate_step(context, data)
    }

    fn on_saga_completed(&self, actor: &mut P, context: &SagaContext) {
        actor.on_saga_completed(context);
    }

    fn on_saga_failed(&self, actor: &mut P, context: &SagaContext, reason: &str) {
        actor.on_saga_failed(context, reason);
    }

    fn on_quarantined(&self, actor: &mut P, context: &SagaContext, reason: &str) {
        actor.on_quarantined(context, reason);
    }

    fn on_compensation_completed(&self, actor: &mut P, context: &SagaContext) {
        actor.on_compensation_completed(context);
    }
}

struct WorkflowAsyncAdapter<A: 'static>(&'static dyn AsyncSagaWorkflowParticipant<A>);

impl<A: 'static> AsyncStepAdapter<A> for WorkflowAsyncAdapter<A> {
    fn who(&self, _actor: &A) -> Who {
        Who {
            step: self.0.step_name().into(),
            participant_id: self.0.participant_id_owned(),
        }
    }

    fn depends_on(&self, _actor: &A) -> DependencySpec {
        self.0.depends_on()
    }

    fn matches_saga_type(&self, _actor: &A, saga_type: &str) -> bool {
        self.0.saga_types().contains(&saga_type)
    }

    fn execute_step<'a>(
        &'a self,
        actor: &'a mut A,
        context: &'a SagaContext,
        input: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<StepOutput, StepError>> {
        self.0.execute_step(actor, context, input)
    }

    fn dispatch_effect<'a>(
        &'a self,
        actor: &'a mut A,
        request: &'a EffectDispatchRequest<'a>,
    ) -> SagaBoxFuture<'a, Result<EffectDispatchOutcome, EffectDispatchError>> {
        self.0.dispatch_effect(actor, request)
    }

    fn compensate_step<'a>(
        &'a self,
        actor: &'a mut A,
        context: &'a SagaContext,
        data: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>> {
        self.0.compensate_step(actor, context, data)
    }

    fn on_saga_completed(&self, actor: &mut A, context: &SagaContext) {
        self.0.on_saga_completed(actor, context);
    }

    fn on_saga_failed(&self, actor: &mut A, context: &SagaContext, reason: &str) {
        self.0.on_saga_failed(actor, context, reason);
    }

    fn on_quarantined(&self, actor: &mut A, context: &SagaContext, reason: &str) {
        self.0.on_quarantined(actor, context, reason);
    }

    fn on_compensation_completed(&self, actor: &mut A, context: &SagaContext) {
        self.0.on_compensation_completed(actor, context);
    }
}

fn prepare_event<A, F, S>(
    actor: &mut A,
    event: SagaChoreographyEvent,
    who: &Who,
    dependencies: &DependencySpec,
    matches_type: bool,
    emit: &mut F,
    start: &mut S,
) -> Prepared
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
    S: FnMut(&mut A, SagaChoreographyEvent) -> Result<(), Box<str>>,
{
    if !matches_type {
        return Prepared::Ignore;
    }
    if let SagaChoreographyEvent::CompensationRequested {
        steps_to_compensate,
        ..
    } = &event
        && !owns_compensation(&who.step, steps_to_compensate)
    {
        return Prepared::Ignore;
    }
    if matches!(event, SagaChoreographyEvent::StepFailed { .. })
        && actor
            .inspect_participant_event_strict(event.context())
            .is_ok_and(|admission| admission.is_admitted())
    {
        crate::durability::mark_matching_accepted_step_failed(actor, &event);
    }
    // Irrelevant events must not allocate run metadata or consume admission markers.
    let relevant = match &event {
        SagaChoreographyEvent::SagaStarted { .. } => dependencies.is_on_saga_start(),
        SagaChoreographyEvent::StepCompleted { context, .. } => match dependencies {
            DependencySpec::OnSagaStart => false,
            DependencySpec::After(step) => context.step_name.as_ref() == *step,
            DependencySpec::AnyOf(steps) | DependencySpec::AllOf(steps) => {
                steps.contains(&context.step_name.as_ref())
            }
        },
        SagaChoreographyEvent::CompensationRequested { .. } => true,
        _ => event.is_terminal(),
    };
    if !relevant {
        return Prepared::Ignore;
    }
    let Some(entries) = admit_event(actor, &event, who, dependencies, emit) else {
        return Prepared::Ignore;
    };
    let context = event.context().clone();
    let evidence = run_evidence(&entries, &context);
    let now = actor.now_millis();
    if event.is_terminal() {
        let (notification, terminal) = commit_terminal(actor, &event, &evidence, who, now, emit);
        return Prepared::Notify {
            context,
            notification,
            terminal,
        };
    }
    match event {
        SagaChoreographyEvent::SagaStarted { payload, .. } => {
            if begin_step(
                actor,
                who,
                &context,
                &entries,
                &evidence,
                "saga_started",
                now,
                emit,
                start,
            ) {
                let exec_context = context.next_step(who.step.clone());
                Prepared::Step {
                    trigger_context: context,
                    exec_context,
                    input: payload.clone(),
                    saga_input: payload,
                }
            } else {
                Prepared::Ignore
            }
        }
        SagaChoreographyEvent::StepCompleted {
            context,
            output,
            saga_input,
            ..
        } => {
            if !dependency_ready(actor, &entries, &context, dependencies)
                || forward_already_confirmed_from_evidence(&evidence)
            {
                return Prepared::Ignore;
            }
            let input = if dependencies.prefers_original_saga_input() {
                saga_input.clone()
            } else {
                output
            };
            if begin_step(
                actor,
                who,
                &context,
                &entries,
                &evidence,
                "step_completed",
                now,
                emit,
                start,
            ) {
                let exec_context = context.next_step(who.step.clone());
                Prepared::Step {
                    trigger_context: context,
                    exec_context,
                    input,
                    saga_input,
                }
            } else {
                Prepared::Ignore
            }
        }
        SagaChoreographyEvent::CompensationRequested {
            failed_step,
            reason,
            failure,
            steps_to_compensate,
            ..
        } => {
            let notification = match start_compensation(
                actor,
                who,
                &context,
                &entries,
                evidence,
                CompensationRequest {
                    failed_step,
                    reason,
                    failure,
                    steps_to_compensate,
                },
                now,
                emit,
            ) {
                CompensationStart::Run {
                    saga_input,
                    compensation_data,
                } => {
                    return Prepared::Compensation {
                        context,
                        saga_input,
                        data: compensation_data,
                    };
                }
                CompensationStart::Skip => return Prepared::Ignore,
                CompensationStart::Acknowledge => {
                    resend_compensation_ack(who, &context, emit);
                    Notification::None
                }
                CompensationStart::NoEffect => {
                    match complete_no_effect_compensation(actor, who, &context, now, emit) {
                        Ok(()) => Notification::Compensated,
                        Err(reason) => Notification::Quarantined(reason),
                    }
                }
                CompensationStart::Quarantined(reason) => Notification::Quarantined(reason),
            };
            Prepared::Notify {
                context,
                notification,
                terminal: false,
            }
        }
        _ => Prepared::Ignore,
    }
}

fn commit_terminal<A: SagaStateExt, F: FnMut(SagaChoreographyEvent)>(
    actor: &mut A,
    event: &SagaChoreographyEvent,
    evidence: &ParticipantRunEvidence,
    who: &Who,
    now: u64,
    emit: &mut F,
) -> (Notification, bool) {
    match event {
        SagaChoreographyEvent::SagaCompleted { .. } => {
            match retain_terminal_with_outcome(actor, event) {
                Some(ParticipantTerminalKind::Completed) => (Notification::Completed, true),
                Some(ParticipantTerminalKind::Quarantined) => (
                    Notification::Quarantined(
                        "saga completed on quarantined participant run".into(),
                    ),
                    false,
                ),
                Some(ParticipantTerminalKind::Failed) | None => (Notification::None, false),
            }
        }
        SagaChoreographyEvent::SagaFailed { reason, .. } => {
            match resolve_failed(actor, event, evidence, who, now, emit) {
                FailedResolution::Ordinary => (Notification::Failed(reason.clone()), true),
                FailedResolution::Escalated(reason) => (Notification::Quarantined(reason), false),
                FailedResolution::NotRetained => (Notification::None, false),
            }
        }
        SagaChoreographyEvent::SagaQuarantined { reason, .. }
            if retain_terminal_with_outcome(actor, event).is_some() =>
        {
            (Notification::Quarantined(reason.clone()), true)
        }
        _ => (Notification::None, false),
    }
}

/// Validate and strictly publish the start before invoking business code.
#[cfg(any(test, feature = "test-harness"))]
pub(crate) fn publish_start<A: SagaStateExt>(
    actor: &mut A,
    event: SagaChoreographyEvent,
) -> Result<(), Box<str>> {
    let key = scope_key(&event.context().saga_type, event.context().saga_id);
    if !crate::durability::is_valid_emitted_transition(actor.saga_states_ref().get(&key), &event) {
        return Err("invalid step start; effect not run".into());
    }
    if let Some(bus) = &actor.saga_support().bus {
        bus.publish_strict(event).map_err(|error| -> Box<str> {
            format!("step start publication failed; effect not run: {error:?}").into()
        })?;
    }
    Ok(())
}

fn handle_sync_panic<A, F>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    phase: ActiveSagaExecutionPhase,
    panic_payload: Box<dyn std::any::Any + Send>,
    emit: &mut F,
) -> !
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    crate::durability::record_and_emit_active_panic_quarantine(
        actor,
        context,
        phase,
        panic_payload.as_ref(),
        &who.step,
        who.participant_id.clone(),
        emit,
    );
    resume_unwind(panic_payload);
}

fn handle_sync_step_core<A, Ad, F, S>(
    actor: &mut A,
    adapter: &Ad,
    event: SagaChoreographyEvent,
    mut emit: F,
    mut start: S,
) -> bool
where
    A: SagaStateExt,
    Ad: SyncStepAdapter<A>,
    F: FnMut(SagaChoreographyEvent),
    S: FnMut(&mut A, SagaChoreographyEvent) -> Result<(), Box<str>>,
{
    let who = adapter.who(actor);
    let dependencies = adapter.depends_on(actor);
    let matches_type = adapter.matches_saga_type(actor, event.context().saga_type.as_ref());
    let prepared = prepare_event(
        actor,
        event,
        &who,
        &dependencies,
        matches_type,
        &mut emit,
        &mut start,
    );
    let (context, notification, terminal) = match prepared {
        Prepared::Step {
            trigger_context,
            exec_context,
            input,
            saga_input,
        } => {
            let now = actor.now_millis();
            let output = match catch_unwind(AssertUnwindSafe(|| {
                adapter.execute_step(actor, &exec_context, &input)
            })) {
                Ok(output) => output,
                Err(payload) => handle_sync_panic(
                    actor,
                    &who,
                    &trigger_context,
                    ActiveSagaExecutionPhase::StepExecution,
                    payload,
                    &mut emit,
                ),
            };
            let (dispatch, mut notification) = commit_step_result(
                actor,
                &who,
                &trigger_context,
                saga_input.clone(),
                output,
                now,
                &mut emit,
            );
            if let Some(result) = dispatch {
                let request = EffectDispatchRequest {
                    context: &exec_context,
                    effect: result.effect.as_deref().unwrap(),
                    output: &result.output,
                    compensation_data: &result.compensation_data,
                };
                let dispatched = match catch_unwind(AssertUnwindSafe(|| {
                    adapter.dispatch_effect(actor, &request)
                })) {
                    Ok(dispatched) => dispatched,
                    Err(payload) => handle_sync_panic(
                        actor,
                        &who,
                        &trigger_context,
                        ActiveSagaExecutionPhase::StepExecution,
                        payload,
                        &mut emit,
                    ),
                };
                notification = commit_dispatch_result(
                    actor,
                    &who,
                    &trigger_context,
                    (saga_input, result),
                    dispatched,
                    now,
                    &mut emit,
                );
            }
            (exec_context, notification, false)
        }
        Prepared::Compensation {
            context,
            saga_input,
            data,
        } => {
            let now = actor.now_millis();
            let result = match catch_unwind(AssertUnwindSafe(|| {
                adapter.compensate_step(actor, &context, &data)
            })) {
                Ok(result) => result,
                Err(payload) => handle_sync_panic(
                    actor,
                    &who,
                    &context,
                    ActiveSagaExecutionPhase::CompensationExecution,
                    payload,
                    &mut emit,
                ),
            };
            let notification = commit_compensation_result(
                actor,
                &who,
                &context,
                (saga_input, data),
                result,
                now,
                &mut emit,
            );
            (context, notification, false)
        }
        Prepared::Notify {
            context,
            notification,
            terminal,
        } => (context, notification, terminal),
        Prepared::Ignore => return false,
    };
    match notification {
        Notification::Completed => adapter.on_saga_completed(actor, &context),
        Notification::Failed(reason) => adapter.on_saga_failed(actor, &context, &reason),
        Notification::Quarantined(reason) => adapter.on_quarantined(actor, &context, &reason),
        Notification::Compensated => adapter.on_compensation_completed(actor, &context),
        Notification::None => {}
    }
    terminal
}

pub(crate) fn handle_saga_event_core<P, F, S>(
    participant: &mut P,
    event: SagaChoreographyEvent,
    emit: F,
    start: S,
) -> bool
where
    P: SagaParticipant + SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
    S: FnMut(&mut P, SagaChoreographyEvent) -> Result<(), Box<str>>,
{
    handle_sync_step_core(participant, &SelfSyncParticipant, event, emit, start)
}

#[cfg(any(test, feature = "test-harness"))]
pub(crate) fn handle_saga_event_with_emit<P, F>(
    participant: &mut P,
    event: SagaChoreographyEvent,
    emit: F,
) where
    P: SagaParticipant + SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    handle_saga_event_core(participant, event, emit, publish_start);
}

pub(crate) fn handle_workflow_saga_event_with_emit<A, F, S>(
    actor: &mut A,
    workflow: &'static dyn SagaWorkflowParticipant<A>,
    event: SagaChoreographyEvent,
    emit: F,
    start: S,
) -> bool
where
    A: SagaStateExt + crate::HasSagaWorkflowParticipants,
    F: FnMut(SagaChoreographyEvent),
    S: FnMut(&mut A, SagaChoreographyEvent) -> Result<(), Box<str>>,
{
    handle_sync_step_core(actor, &WorkflowSyncAdapter(workflow), event, emit, start)
}

async fn handle_async_step_core<A, Ad, F, S>(
    actor: &mut A,
    adapter: &Ad,
    event: SagaChoreographyEvent,
    mut emit: F,
    mut start: S,
) -> bool
where
    A: SagaStateExt,
    Ad: AsyncStepAdapter<A>,
    F: FnMut(SagaChoreographyEvent),
    S: FnMut(&mut A, SagaChoreographyEvent) -> Result<(), Box<str>>,
{
    let who = adapter.who(actor);
    let dependencies = adapter.depends_on(actor);
    let matches_type = adapter.matches_saga_type(actor, event.context().saga_type.as_ref());
    let prepared = prepare_event(
        actor,
        event,
        &who,
        &dependencies,
        matches_type,
        &mut emit,
        &mut start,
    );
    let (context, notification, terminal) = match prepared {
        Prepared::Step {
            trigger_context,
            exec_context,
            input,
            saga_input,
        } => {
            let now = actor.now_millis();
            let output = {
                let fut = adapter.execute_step(actor, &exec_context, &input);
                CatchUnwindFuture(fut).await
            };
            let output = match output {
                Ok(output) => output,
                Err(payload) => handle_sync_panic(
                    actor,
                    &who,
                    &trigger_context,
                    ActiveSagaExecutionPhase::StepExecution,
                    payload,
                    &mut emit,
                ),
            };
            let (dispatch, mut notification) = commit_step_result(
                actor,
                &who,
                &trigger_context,
                saga_input.clone(),
                output,
                now,
                &mut emit,
            );
            if let Some(result) = dispatch {
                let request = EffectDispatchRequest {
                    context: &exec_context,
                    effect: result.effect.as_deref().unwrap(),
                    output: &result.output,
                    compensation_data: &result.compensation_data,
                };
                let dispatched = {
                    let fut = adapter.dispatch_effect(actor, &request);
                    CatchUnwindFuture(fut).await
                };
                let dispatched = match dispatched {
                    Ok(dispatched) => dispatched,
                    Err(payload) => handle_sync_panic(
                        actor,
                        &who,
                        &trigger_context,
                        ActiveSagaExecutionPhase::StepExecution,
                        payload,
                        &mut emit,
                    ),
                };
                notification = commit_dispatch_result(
                    actor,
                    &who,
                    &trigger_context,
                    (saga_input, result),
                    dispatched,
                    now,
                    &mut emit,
                );
            }
            (exec_context, notification, false)
        }
        Prepared::Compensation {
            context,
            saga_input,
            data,
        } => {
            let now = actor.now_millis();
            let result = {
                let fut = adapter.compensate_step(actor, &context, &data);
                CatchUnwindFuture(fut).await
            };
            let result = match result {
                Ok(result) => result,
                Err(payload) => handle_sync_panic(
                    actor,
                    &who,
                    &context,
                    ActiveSagaExecutionPhase::CompensationExecution,
                    payload,
                    &mut emit,
                ),
            };
            let notification = commit_compensation_result(
                actor,
                &who,
                &context,
                (saga_input, data),
                result,
                now,
                &mut emit,
            );
            (context, notification, false)
        }
        Prepared::Notify {
            context,
            notification,
            terminal,
        } => (context, notification, terminal),
        Prepared::Ignore => return false,
    };
    match notification {
        Notification::Completed => adapter.on_saga_completed(actor, &context),
        Notification::Failed(reason) => adapter.on_saga_failed(actor, &context, &reason),
        Notification::Quarantined(reason) => adapter.on_quarantined(actor, &context, &reason),
        Notification::Compensated => adapter.on_compensation_completed(actor, &context),
        Notification::None => {}
    }
    terminal
}

pub(crate) async fn handle_async_saga_event_core<P, F, S>(
    participant: &mut P,
    event: SagaChoreographyEvent,
    emit: F,
    start: S,
) -> bool
where
    P: AsyncSagaParticipant + SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
    S: FnMut(&mut P, SagaChoreographyEvent) -> Result<(), Box<str>>,
{
    handle_async_step_core(participant, &SelfAsyncParticipant, event, emit, start).await
}

pub(crate) async fn handle_async_workflow_saga_event_with_emit<A, F, S>(
    actor: &mut A,
    workflow: &'static dyn AsyncSagaWorkflowParticipant<A>,
    event: SagaChoreographyEvent,
    emit: F,
    start: S,
) -> bool
where
    A: SagaStateExt + crate::HasAsyncSagaWorkflowParticipants,
    F: FnMut(SagaChoreographyEvent),
    S: FnMut(&mut A, SagaChoreographyEvent) -> Result<(), Box<str>>,
{
    handle_async_step_core(actor, &WorkflowAsyncAdapter(workflow), event, emit, start).await
}

/// Step identity captured once per handled event.
struct Who {
    step: Box<str>,
    participant_id: Box<str>,
}

impl Who {
    fn sync<P: SagaParticipant>(participant: &P) -> Self {
        Self {
            step: participant.step_name().into(),
            participant_id: participant.participant_id_owned(),
        }
    }

    fn asynchronous<P: AsyncSagaParticipant>(participant: &P) -> Self {
        Self {
            step: participant.step_name().into(),
            participant_id: participant.participant_id_owned(),
        }
    }
}

struct CompensationRequest {
    failed_step: Box<str>,
    reason: Box<str>,
    failure: SagaFailureDetails,
    steps_to_compensate: Vec<Box<str>>,
}

/// Singleton compensation ownership: the resolver emits one step per request, so a
/// request belongs to its only (head) step.
fn owns_compensation(step: &str, steps_to_compensate: &[Box<str>]) -> bool {
    steps_to_compensate
        .first()
        .is_some_and(|head| &**head == step)
}

/// Single-read durable admission. Returns the loaded run entries on admission,
/// or `None` when the event must be ignored/refused (quarantining on storage failure
/// or legacy history).
fn admit_event<A, F>(
    actor: &mut A,
    event: &SagaChoreographyEvent,
    who: &Who,
    dependencies: &DependencySpec,
    emit: &mut F,
) -> Option<Vec<JournalEntry>>
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let context = event.context();
    if let Err(error) = check_high_water_healthy(actor) {
        tracing::error!(
            target: "core::saga",
            event = "saga_participant_high_water_unhealthy",
            saga_id = context.saga_id.get(),
            error = %error
        );
        if !event.is_terminal() || matches!(event, SagaChoreographyEvent::SagaFailed { .. }) {
            quarantine_run(
                actor,
                who,
                context,
                format!("participant high-water check failed: {error}").into(),
                actor.now_millis(),
                emit,
            );
        }
        return None;
    }
    let mut entries = match actor
        .saga_store()
        .read_for_saga_type(&context.saga_type, context.saga_id)
    {
        Ok(entries) => entries,
        Err(error) => {
            tracing::error!(
                target: "core::saga",
                event = "saga_participant_admission_failed",
                saga_id = context.saga_id.get(),
                error = %error
            );
            if !event.is_terminal() || matches!(event, SagaChoreographyEvent::SagaFailed { .. }) {
                quarantine_run(
                    actor,
                    who,
                    context,
                    format!("participant admission failed: {error}").into(),
                    actor.now_millis(),
                    emit,
                );
            }
            return None;
        }
    };
    match inspect_with_legacy_check(actor, &entries, context) {
        Ok(ParticipantAdmission::Admitted) => {}
        Ok(ParticipantAdmission::TerminalReplay { .. })
            if matches!(event, SagaChoreographyEvent::SagaQuarantined { .. }) =>
        {
            return Some(entries);
        }
        Ok(ParticipantAdmission::TerminalReplay { .. } | ParticipantAdmission::StaleRun { .. }) => {
            return None;
        }
        Ok(other) => {
            tracing::warn!(
                target: "core::saga",
                event = "saga_participant_event_refused",
                saga_id = context.saga_id.get(),
                event_type = event.event_type(),
                admission = ?other
            );
            if matches!(other, ParticipantAdmission::LegacyHistory) && !event.is_terminal() {
                quarantine_run(
                    actor,
                    who,
                    context,
                    format!("participant admission refused: {other:?}").into(),
                    actor.now_millis(),
                    emit,
                );
            }
            return None;
        }
        Err(error) => {
            tracing::error!(
                target: "core::saga",
                event = "saga_participant_admission_failed",
                saga_id = context.saga_id.get(),
                error = %error
            );
            if !event.is_terminal() || matches!(event, SagaChoreographyEvent::SagaFailed { .. }) {
                quarantine_run(
                    actor,
                    who,
                    context,
                    format!("participant admission failed: {error}").into(),
                    actor.now_millis(),
                    emit,
                );
            }
            return None;
        }
    }
    if event.is_terminal() {
        return Some(entries);
    }
    // Persist a relevant AllOf input before counting it, reusing the single loaded entries slice.
    if matches!(event, SagaChoreographyEvent::StepCompleted { .. })
        && matches!(dependencies, DependencySpec::AllOf(steps)
            if steps.contains(&context.step_name.as_ref()))
    {
        let observed = (|| -> Result<(), crate::SagaStateStoreError> {
            if !scan_runs(&entries).contains(context) {
                let recorded_at_millis = actor.now_millis();
                let run_event = ParticipantEvent::ParticipantRunRecorded {
                    saga_type: context.saga_type.clone(),
                    saga_started_at_millis: context.saga_started_at_millis,
                    recorded_at_millis,
                };
                actor.record_event_for_run_strict(context, run_event.clone())?;
                entries.push(JournalEntry {
                    sequence: 0,
                    recorded_at_millis,
                    event: run_event,
                });
            }
            let seen = completed_dependency_steps_from_entries(&entries, context);
            if !seen.contains(&context.step_name) {
                let recorded_at_millis = actor.now_millis();
                let dep_event = ParticipantEvent::ParticipantDependencyCompletedRecorded {
                    context: context.clone(),
                    recorded_at_millis,
                };
                actor.record_event_for_run_strict(context, dep_event.clone())?;
                entries.push(JournalEntry {
                    sequence: 0,
                    recorded_at_millis,
                    event: dep_event,
                });
            }
            Ok(())
        })();
        if let Err(error) = observed {
            quarantine_run(
                actor,
                who,
                context,
                format!("dependency observation unavailable; step not run: {error}").into(),
                actor.now_millis(),
                emit,
            );
            return None;
        }
    }
    reset_in_memory_run_if_changed(actor, context);
    Some(entries)
}

/// Per-run in-memory dependency/state tracking must never leak across runs that
/// reuse a `(saga_type, saga_id)` scope.
pub(crate) fn reset_in_memory_run_if_changed<A>(actor: &mut A, context: &SagaContext)
where
    A: SagaStateExt,
{
    let key = scope_key(&context.saga_type, context.saga_id);
    if actor.saga_support().saga_run_started_at.get(&key) != Some(&context.saga_started_at_millis) {
        actor.unlatch_terminal_for_type(&context.saga_type, context.saga_id);
        actor.clear_in_memory_saga_run_tracking_for_type(&context.saga_type, context.saga_id);
        actor.record_saga_run_start_for_type(
            &context.saga_type,
            context.saga_id,
            context.saga_started_at_millis,
        );
    }
}

/// Durably retains the terminal tombstone and returns its effective outcome.
fn retain_terminal_with_outcome<A>(
    actor: &mut A,
    event: &SagaChoreographyEvent,
) -> Option<ParticipantTerminalKind>
where
    A: SagaStateExt,
{
    match retain_terminal_event_with_outcome_strict(actor, event) {
        Ok(Some(outcome)) => {
            if outcome != ParticipantTerminalKind::Quarantined {
                actor.clear_in_memory_saga_run_tracking_for_type(
                    &event.context().saga_type,
                    event.context().saga_id,
                );
            }
            Some(outcome)
        }
        Ok(None) => None,
        Err(error) => {
            tracing::error!(
                target: "core::saga",
                event = "saga_participant_terminal_retention_failed",
                saga_id = event.context().saga_id.get(),
                error = %error
            );
            None
        }
    }
}

/// Outcome of handling an ordinary `SagaFailed` for this participant.
enum FailedResolution {
    Ordinary,
    Escalated(Box<str>),
    NotRetained,
}

fn resolve_failed<A, F>(
    actor: &mut A,
    event: &SagaChoreographyEvent,
    evidence: &ParticipantRunEvidence,
    who: &Who,
    now: u64,
    emit: &mut F,
) -> FailedResolution
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let context = event.context();
    if !evidence.failure_requires_quarantine() {
        return match retain_terminal_with_outcome(actor, event) {
            Some(ParticipantTerminalKind::Failed) => FailedResolution::Ordinary,
            Some(ParticipantTerminalKind::Quarantined) => {
                let reason: Box<str> = match event {
                    SagaChoreographyEvent::SagaFailed { reason, .. } => format!(
                        "saga failed ({reason}) with unresolved participant intent/effect/undo"
                    )
                    .into(),
                    _ => "saga failed on quarantined run".into(),
                };
                FailedResolution::Escalated(reason)
            }
            Some(ParticipantTerminalKind::Completed) | None => FailedResolution::NotRetained,
        };
    }
    let SagaChoreographyEvent::SagaFailed { reason, .. } = event else {
        return FailedResolution::NotRetained;
    };
    let reason: Box<str> =
        format!("saga failed ({reason}) with unresolved participant intent/effect/undo").into();
    quarantine_run(actor, who, context, reason.clone(), now, emit);
    FailedResolution::Escalated(reason)
}

fn forward_already_confirmed_from_evidence(evidence: &ParticipantRunEvidence) -> bool {
    evidence.forward_outcome.is_some()
        && !evidence.undo_intent_open
        && !evidence.needs_reconciliation
        && !evidence.quarantined
}

/// Decides whether this completed dependency completes the participant's trigger.
fn dependency_ready<A>(
    actor: &mut A,
    entries: &[JournalEntry],
    completed: &SagaContext,
    dependency_spec: &DependencySpec,
) -> bool
where
    A: SagaStateExt,
{
    let key = scope_key(&completed.saga_type, completed.saga_id);
    let completed_step = completed.step_name.as_ref();
    match dependency_spec {
        DependencySpec::OnSagaStart => false,
        DependencySpec::After(step) => {
            completed_step == *step && actor.dependency_fired().insert(key)
        }
        DependencySpec::AnyOf(steps) => {
            steps.contains(&completed_step) && actor.dependency_fired().insert(key)
        }
        DependencySpec::AllOf(steps) => {
            if !steps.contains(&completed_step) {
                return false;
            }
            let observed = completed_dependency_steps_from_entries(entries, completed);
            let seen = actor
                .dependency_completions()
                .entry(key.clone())
                .or_default();
            seen.extend(observed);
            seen.insert(completed_step.into());
            if !steps.iter().all(|step| seen.contains(*step)) {
                return false;
            }
            actor.dependency_fired().insert(key)
        }
    }
}

/// Output of a step that completed (not accepted) and its optional declared effect.
struct StepResult {
    output: Vec<u8>,
    compensation_data: Vec<u8>,
    effect: Option<Box<str>>,
    /// Durable dispatch receipt, set once a declared effect was dispatched.
    receipt: Option<Box<str>>,
}

/// Persists forward execution intent, then publishes `StepStarted`.
#[allow(clippy::too_many_arguments)]
fn begin_step<A, F, S>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    entries: &[JournalEntry],
    evidence: &ParticipantRunEvidence,
    trigger: &str,
    now: u64,
    emit: &mut F,
    start: &mut S,
) -> bool
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
    S: FnMut(&mut A, SagaChoreographyEvent) -> Result<(), Box<str>>,
{
    if forward_already_confirmed_from_evidence(evidence) || evidence.accepted_forward_pending {
        return false;
    }
    if forward_execution_recorded_from_entries(entries, context) {
        quarantine_run(
            actor,
            who,
            context,
            "forward execution already has durable intent/evidence; reconciliation required".into(),
            now,
            emit,
        );
        return false;
    }
    match actor
        .saga_store()
        .admit_and_record_intent(context, "forward", trigger)
    {
        Ok(StoreAdmission::Admitted) => {}
        Ok(StoreAdmission::Duplicate | StoreAdmission::Rejected(_)) => return false,
        Err(error) => {
            quarantine_run(
                actor,
                who,
                context,
                format!("step intent persistence failed; effect not run: {error}").into(),
                now,
                emit,
            );
            return false;
        }
    }

    let key = scope_key(&context.saga_type, context.saga_id);
    let state = SagaParticipantState::new(
        context.saga_id,
        context.saga_type.clone(),
        who.step.clone(),
        context.correlation_id,
        context.trace_id,
        context.initiator_peer_id,
        context.saga_started_at_millis,
    )
    .trigger("dependency_satisfied", now)
    .start_execution(now);
    actor
        .saga_states()
        .insert(key, SagaStateEntry::Executing(state));
    let started = SagaChoreographyEvent::StepStarted {
        context: context.next_step(who.step.clone()),
    };
    if let Err(reason) = start(actor, started.clone()) {
        quarantine_run(actor, who, context, reason, now, emit);
        return false;
    }
    emit(started);
    true
}

fn split_output(output: StepOutput) -> Result<StepResult, AcceptedOutput> {
    match output {
        StepOutput::Completed {
            output,
            compensation_data,
        } => Ok(StepResult {
            output,
            compensation_data,
            effect: None,
            receipt: None,
        }),
        StepOutput::CompletedWithEffect {
            output,
            compensation_data,
            effect,
        } => Ok(StepResult {
            output,
            compensation_data,
            effect: Some(effect),
            receipt: None,
        }),
        StepOutput::Accepted {
            execution_id,
            policy,
            compensation_data,
        } => Err(AcceptedOutput {
            execution_id,
            policy,
            compensation_data,
        }),
    }
}

struct AcceptedOutput {
    execution_id: crate::StepExecutionId,
    policy: crate::AcceptedStepPolicy,
    compensation_data: Vec<u8>,
}

fn accept_step<A, F>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    saga_input: Vec<u8>,
    accepted: AcceptedOutput,
    now: u64,
    emit: &mut F,
) where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    match crate::durability::accept_started_workflow_step(
        actor,
        context.next_step(who.step.clone()),
        who.participant_id.clone(),
        accepted.execution_id,
        accepted.policy,
        saga_input,
        accepted.compensation_data,
    ) {
        Ok(event) => emit(event),
        Err(error) => quarantine_run(
            actor,
            who,
            context,
            format!("accepted step persistence failed: {error:?}").into(),
            now,
            emit,
        ),
    }
}

/// Durably records the step result before a declared effect dispatch.
fn persist_result<A, F>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    result: &StepResult,
    now: u64,
    emit: &mut F,
) -> Result<(), Box<str>>
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let key = scope_key(&context.saga_type, context.saga_id);
    match actor.record_event_for_run_strict(
        context,
        ParticipantEvent::StepExecutionCompleted {
            output: result.output.clone(),
            compensation_data: result.compensation_data.clone(),
            completed_at_millis: now,
        },
    ) {
        Ok(()) => {
            match actor.saga_states().remove(&key) {
                Some(SagaStateEntry::Executing(state)) => {
                    let done = state.complete(
                        result.output.clone(),
                        result.compensation_data.clone(),
                        now,
                    );
                    actor
                        .saga_states()
                        .insert(key, SagaStateEntry::Completed(done));
                }
                Some(other) => {
                    actor.saga_states().insert(key, other);
                }
                None => {}
            }
            Ok(())
        }
        Err(error) => {
            let reason: Box<str> = format!("step result persistence failed: {error}").into();
            let step_ctx = context.next_step(who.step.clone());
            let evidence_res = if result.effect.is_some() || result.receipt.is_some() {
                actor.retain_effect_reconciliation_evidence_strict(
                    &step_ctx,
                    &result.output,
                    &result.compensation_data,
                    result.effect.as_deref(),
                    result.receipt.as_deref(),
                    &reason,
                )
            } else {
                actor.retain_reconciliation_evidence_strict(
                    &step_ctx,
                    &result.output,
                    &result.compensation_data,
                    &reason,
                )
            };
            if let Err(evidence_error) = evidence_res {
                tracing::error!(
                    target: "core::saga",
                    event = "saga_reconciliation_evidence_failed",
                    saga_id = context.saga_id.get(),
                    error = %evidence_error
                );
            }
            quarantine_run(actor, who, context, reason.clone(), now, emit);
            Err(reason)
        }
    }
}

fn dispatch_failure_reason(error: &EffectDispatchError) -> Box<str> {
    format!("effect dispatch failed: {error}").into()
}

fn log_dispatch_receipt(
    context: &SagaContext,
    effect: &str,
    outcome: EffectDispatchOutcome,
) -> Box<str> {
    let EffectDispatchOutcome::Durable { receipt } = outcome;
    tracing::debug!(
        target: "core::saga",
        event = "saga_effect_dispatched",
        saga_id = context.saga_id.get(),
        effect,
        receipt = %receipt
    );
    receipt
}

/// Persists the confirmed forward proof (after business and declared-effect success)
/// and only then publishes `StepCompleted`. On failure, always persists typed
/// reconciliation evidence scoped to `outcome.context` (preserving declared effect
/// and dispatch receipt when present) and quarantines.
fn finish_step<A, F>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    saga_input: Vec<u8>,
    result: StepResult,
    now: u64,
    emit: &mut F,
) -> Result<(), Box<str>>
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let plain = result.effect.is_none();
    let outcome = ParticipantForwardOutcome {
        context: context.next_step(who.step.clone()),
        output: result.output,
        saga_input,
        compensation_data: result.compensation_data,
        effect: result.effect,
        receipt: result.receipt,
        recorded_at_millis: now,
    };
    if let Err(error) = actor.record_forward_outcome_strict(&outcome) {
        let reason: Box<str> = format!("forward outcome persistence failed: {error}").into();
        let evidence_res = if outcome.effect.is_some() || outcome.receipt.is_some() {
            actor.retain_effect_reconciliation_evidence_strict(
                &outcome.context,
                &outcome.output,
                &outcome.compensation_data,
                outcome.effect.as_deref(),
                outcome.receipt.as_deref(),
                &reason,
            )
        } else {
            actor.retain_reconciliation_evidence_strict(
                &outcome.context,
                &outcome.output,
                &outcome.compensation_data,
                &reason,
            )
        };
        if let Err(evidence_error) = evidence_res {
            tracing::error!(
                target: "core::saga",
                event = "saga_reconciliation_evidence_failed",
                saga_id = outcome.context.saga_id.get(),
                error = %evidence_error
            );
        }
        quarantine_run(actor, who, context, reason.clone(), now, emit);
        return Err(reason);
    }
    if plain {
        let key = scope_key(&context.saga_type, context.saga_id);
        match actor.saga_states().remove(&key) {
            Some(SagaStateEntry::Executing(state)) => {
                let done = state.complete(
                    outcome.output.clone(),
                    outcome.compensation_data.clone(),
                    now,
                );
                actor
                    .saga_states()
                    .insert(key, SagaStateEntry::Completed(done));
            }
            Some(other) => {
                actor.saga_states().insert(key, other);
            }
            None => {}
        }
    }
    emit(outcome.completion_event());
    Ok(())
}

/// Evidence-preserving quarantine: state, durable `Quarantined` row, durable terminal
/// tombstone (no pruning), then the `SagaQuarantined` publication.
fn quarantine_run<A, F>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    reason: Box<str>,
    now: u64,
    emit: &mut F,
) where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let key = scope_key(&context.saga_type, context.saga_id);
    if let Some(entry) = actor.saga_states().remove(&key) {
        let quarantined = entry.into_quarantined(reason.clone(), now);
        actor
            .saga_states()
            .insert(key, SagaStateEntry::Quarantined(quarantined));
    }
    if let Err(error) = actor.record_event_for_run_strict(
        context,
        ParticipantEvent::Quarantined {
            reason: reason.clone(),
            quarantined_at_millis: now,
        },
    ) {
        tracing::error!(
            target: "core::saga",
            event = "saga_quarantine_persistence_failed",
            saga_id = context.saga_id.get(),
            reason = %reason,
            error = %error
        );
    }
    if let Err(error) =
        actor.retain_terminal_saga_strict(context, ParticipantTerminalKind::Quarantined, &reason)
    {
        tracing::error!(
            target: "core::saga",
            event = "saga_quarantine_tombstone_failed",
            saga_id = context.saga_id.get(),
            error = %error
        );
    }
    emit(SagaChoreographyEvent::SagaQuarantined {
        context: context.next_step(who.step.clone()),
        reason,
        step: who.step.clone(),
        participant_id: who.participant_id.clone(),
    });
}

fn commit_step_result<A: SagaStateExt, F: FnMut(SagaChoreographyEvent)>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    saga_input: Vec<u8>,
    output: Result<StepOutput, StepError>,
    now: u64,
    emit: &mut F,
) -> (Option<StepResult>, Notification) {
    let output = match output {
        Ok(output) => output,
        Err(error) => {
            fail_step(actor, who, context, error, now, emit);
            return (None, Notification::None);
        }
    };
    let result = match split_output(output) {
        Ok(result) => result,
        Err(accepted) => {
            accept_step(actor, who, context, saga_input, accepted, now, emit);
            return (None, Notification::None);
        }
    };
    if result.effect.is_none() {
        let notification = match finish_step(actor, who, context, saga_input, result, now, emit) {
            Ok(()) => Notification::None,
            Err(reason) => Notification::Quarantined(reason),
        };
        return (None, notification);
    }
    match persist_result(actor, who, context, &result, now, emit) {
        Ok(()) => (Some(result), Notification::None),
        Err(reason) => (None, Notification::Quarantined(reason)),
    }
}

fn commit_dispatch_result<A: SagaStateExt, F: FnMut(SagaChoreographyEvent)>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    completion: (Vec<u8>, StepResult),
    dispatched: Result<EffectDispatchOutcome, EffectDispatchError>,
    now: u64,
    emit: &mut F,
) -> Notification {
    let (saga_input, mut result) = completion;
    match dispatched {
        Ok(outcome) => {
            result.receipt = Some(log_dispatch_receipt(
                context,
                result.effect.as_deref().unwrap(),
                outcome,
            ))
        }
        Err(error) => {
            let reason = dispatch_failure_reason(&error);
            let step_ctx = context.next_step(who.step.clone());
            if let Err(evidence_error) = actor.retain_effect_reconciliation_evidence_strict(
                &step_ctx,
                &result.output,
                &result.compensation_data,
                result.effect.as_deref(),
                result.receipt.as_deref(),
                &reason,
            ) {
                tracing::error!(
                    target: "core::saga",
                    event = "saga_reconciliation_evidence_failed",
                    saga_id = context.saga_id.get(),
                    error = %evidence_error
                );
            }
            quarantine_run(actor, who, context, reason.clone(), now, emit);
            return Notification::Quarantined(reason);
        }
    }
    match finish_step(actor, who, context, saga_input, result, now, emit) {
        Ok(()) => Notification::None,
        Err(reason) => Notification::Quarantined(reason),
    }
}

fn commit_compensation_result<A: SagaStateExt, F: FnMut(SagaChoreographyEvent)>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    payload: (Vec<u8>, Vec<u8>),
    result: Result<CompensationOutput, CompensationError>,
    now: u64,
    emit: &mut F,
) -> Notification {
    let (saga_input, data) = payload;
    match result {
        Ok(CompensationOutput::Completed) => {
            match complete_compensation(actor, who, context, now, emit) {
                Ok(()) => Notification::Compensated,
                Err(reason) => Notification::Quarantined(reason),
            }
        }
        Ok(CompensationOutput::Accepted {
            execution_id,
            policy,
        }) => {
            match crate::durability::accept_started_workflow_compensation(
                actor,
                context.next_step(who.step.clone()),
                who.participant_id.clone(),
                execution_id,
                policy,
                saga_input,
                data,
            ) {
                Ok(event) => {
                    emit(event);
                    Notification::None
                }
                Err(error) => Notification::Quarantined(fail_compensation(
                    actor,
                    who,
                    context,
                    CompensationError::Ambiguous {
                        reason: format!("accepted compensation persistence failed: {error:?}")
                            .into(),
                    },
                    now,
                    emit,
                )),
            }
        }
        Err(error) => {
            Notification::Quarantined(fail_compensation(actor, who, context, error, now, emit))
        }
    }
}

/// Fail a step with state transition.
fn fail_step<A, F>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    error: StepError,
    now: u64,
    emit: &mut F,
) where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let key = scope_key(&context.saga_type, context.saga_id);
    let (reason, requires_comp) = match error {
        StepError::Terminal { reason } => (reason, false),
        StepError::RequireCompensation { reason } => (reason, true),
    };

    match actor.saga_states().remove(&key) {
        Some(SagaStateEntry::Executing(state)) => {
            let failed = state.fail(reason.clone(), requires_comp, now);
            actor
                .saga_states()
                .insert(key, SagaStateEntry::Failed(failed));
        }
        Some(other) => {
            actor.saga_states().insert(key, other);
        }
        None => {}
    }

    if let Err(error) = actor.record_event_for_run_strict(
        context,
        ParticipantEvent::StepExecutionFailed {
            error: reason.clone(),
            requires_compensation: requires_comp,
            failed_at_millis: now,
        },
    ) {
        tracing::error!(
            target: "core::saga",
            event = "saga_step_failure_persistence_failed",
            saga_id = context.saga_id.get(),
            error = %error
        );
    }

    emit(SagaChoreographyEvent::StepFailed {
        context: context.next_step(who.step.clone()),
        participant_id: who.participant_id.clone(),
        error_code: None,
        error: reason,
        requires_compensation: requires_comp,
    });
}

enum CompensationStart {
    Run {
        saga_input: Vec<u8>,
        compensation_data: Vec<u8>,
    },
    Skip,
    Acknowledge,
    NoEffect,
    Quarantined(Box<str>),
}

enum UndoRecovery {
    Rebuilt(Vec<u8>),
    Acknowledge,
    NoEffect,
    Nothing,
    Unsafe(Box<str>),
}

fn recover_for_undo<A>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    evidence: &ParticipantRunEvidence,
    now: u64,
) -> UndoRecovery
where
    A: SagaStateExt,
{
    if evidence.quarantined {
        return UndoRecovery::Nothing;
    }
    let key = scope_key(&context.saga_type, context.saga_id);
    if evidence.undo_completed && !evidence.needs_reconciliation && !evidence.undo_intent_open {
        let state = SagaParticipantState::new(
            context.saga_id,
            context.saga_type.clone(),
            who.step.clone(),
            context.correlation_id,
            context.trace_id,
            context.initiator_peer_id,
            context.saga_started_at_millis,
        )
        .trigger("undo_recovered", now)
        .start_execution(now)
        .complete(
            evidence.output.clone(),
            evidence.compensation_data.clone(),
            now,
        )
        .start_compensation(now)
        .complete_compensation(now);
        actor
            .saga_states()
            .insert(key, SagaStateEntry::Compensated(state));
        return UndoRecovery::Acknowledge;
    }
    if crate::durability::no_effect_rejection_proven(evidence) {
        return UndoRecovery::NoEffect;
    }
    if evidence.needs_reconciliation {
        return UndoRecovery::Unsafe(
            "undo requested but the run has unreconciled or late forward evidence".into(),
        );
    }
    if evidence.undo_intent_open {
        return UndoRecovery::Unsafe(
            "undo intent has no durable completion; its effect is uncertain".into(),
        );
    }
    if evidence.forward_intent_open
        || evidence.accepted_forward_pending
        || (evidence.forward_result_recorded && evidence.forward_outcome.is_none())
    {
        return UndoRecovery::Unsafe(
            "undo requested but forward work is unconfirmed; reconciliation required".into(),
        );
    }
    let Some(outcome) = &evidence.forward_outcome else {
        return UndoRecovery::Nothing;
    };
    let completed = SagaParticipantState::new(
        context.saga_id,
        context.saga_type.clone(),
        who.step.clone(),
        context.correlation_id,
        context.trace_id,
        context.initiator_peer_id,
        context.saga_started_at_millis,
    )
    .trigger("recovered_forward_outcome", now)
    .start_execution(outcome.recorded_at_millis)
    .complete(
        outcome.output.clone(),
        outcome.compensation_data.clone(),
        outcome.recorded_at_millis,
    );
    actor
        .saga_states()
        .insert(key, SagaStateEntry::Completed(completed));
    UndoRecovery::Rebuilt(outcome.compensation_data.clone())
}

fn resend_compensation_ack<F>(who: &Who, context: &SagaContext, emit: &mut F)
where
    F: FnMut(SagaChoreographyEvent),
{
    emit(SagaChoreographyEvent::CompensationCompleted {
        context: context.next_step(who.step.clone()),
    });
}

fn has_matching_latest_comp_request(
    entries: &[JournalEntry],
    context: &SagaContext,
    step: &str,
) -> bool {
    entries.iter().rev().find_map(|entry| match &entry.event {
        ParticipantEvent::CompensationRequestRecorded {
            context: recorded,
            steps_to_compensate,
            ..
        } => Some(
            recorded.saga_id == context.saga_id
                && recorded.saga_type == context.saga_type
                && recorded.saga_started_at_millis == context.saga_started_at_millis
                && steps_to_compensate
                    .first()
                    .is_some_and(|head| head.as_ref() == step),
        ),
        _ => None,
    }) == Some(true)
}

#[allow(clippy::too_many_arguments)]
fn start_compensation<A, F>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    entries: &[JournalEntry],
    evidence: ParticipantRunEvidence,
    request: CompensationRequest,
    now: u64,
    emit: &mut F,
) -> CompensationStart
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let key = scope_key(&context.saga_type, context.saga_id);
    // Skip duplicate CompensationRequestRecorded when already compensating/quarantined/completed.
    if matches!(
        actor.saga_states_ref().get(&key),
        Some(SagaStateEntry::Compensating(_) | SagaStateEntry::Quarantined(_))
    ) || evidence.quarantined
    {
        return CompensationStart::Skip;
    }
    if evidence.undo_completed && !evidence.needs_reconciliation && !evidence.undo_intent_open {
        let _ = recover_for_undo(actor, who, context, &evidence, now);
        return CompensationStart::Acknowledge;
    }

    let duplicate_open_request =
        evidence.undo_intent_open && has_matching_latest_comp_request(entries, context, &who.step);
    if !duplicate_open_request
        && let Err(error) = actor.record_event_for_run_strict(
            context,
            ParticipantEvent::CompensationRequestRecorded {
                context: context.clone(),
                failed_step: request.failed_step,
                reason: request.reason,
                failure: request.failure,
                steps_to_compensate: request.steps_to_compensate,
                requested_at_millis: now,
            },
        )
    {
        let reason: Box<str> = format!("compensation request persistence failed: {error:?}").into();
        quarantine_run(actor, who, context, reason.clone(), now, emit);
        return CompensationStart::Quarantined(reason);
    }

    // Volatile Completed/Executing(accepted) cache is never authority over durable rejection.
    // Re-read strict exact-run evidence after persisting the owned request before trusting cache.
    if matches!(
        actor.saga_states_ref().get(&key),
        Some(SagaStateEntry::Completed(_) | SagaStateEntry::Executing(_))
    ) {
        match actor.participant_run_evidence_strict(context) {
            Ok(post_evidence) if crate::durability::no_effect_rejection_proven(&post_evidence) => {
                if let Some(accepted) = actor
                    .saga_support_mut()
                    .accepted_workflow_steps
                    .remove(&key)
                {
                    crate::durability::mark_accepted_step_resolved_for_type(
                        actor,
                        &context.saga_type,
                        context.saga_id,
                        accepted.execution_id,
                    );
                }
                return CompensationStart::NoEffect;
            }
            Ok(post_evidence)
                if post_evidence.undo_completed
                    && !post_evidence.needs_reconciliation
                    && !post_evidence.undo_intent_open
                    && !post_evidence.quarantined =>
            {
                let _ = recover_for_undo(actor, who, context, &post_evidence, now);
                return CompensationStart::Acknowledge;
            }
            Ok(post_evidence) if post_evidence.quarantined => {
                return CompensationStart::Skip;
            }
            Ok(post_evidence)
                if post_evidence.undo_intent_open || post_evidence.needs_reconciliation =>
            {
                let reason: Box<str> = if post_evidence.needs_reconciliation {
                    "undo requested but the run has unreconciled or late forward evidence".into()
                } else {
                    "undo intent has no durable completion; its effect is uncertain".into()
                };
                quarantine_run(actor, who, context, reason.clone(), now, emit);
                return CompensationStart::Quarantined(reason);
            }
            Ok(_) => {}
            Err(error) => {
                let reason: Box<str> =
                    format!("undo evidence unavailable before local cache use: {error}").into();
                quarantine_run(actor, who, context, reason.clone(), now, emit);
                return CompensationStart::Quarantined(reason);
            }
        }
    }

    let local = match actor.saga_states_ref().get(&key) {
        Some(SagaStateEntry::Completed(state)) => {
            Some((Vec::new(), state.state.compensation_data.clone()))
        }
        Some(SagaStateEntry::Executing(_)) => actor
            .saga_support()
            .accepted_workflow_steps
            .get(&key)
            .map(|accepted| {
                (
                    accepted.saga_input.clone(),
                    accepted.compensation_data.clone(),
                )
            }),
        Some(SagaStateEntry::Compensating(_) | SagaStateEntry::Quarantined(_)) => {
            return CompensationStart::Skip;
        }
        _ => None,
    };
    let (saga_input, compensation_data) = match local {
        Some(local) => local,
        None => match recover_for_undo(actor, who, context, &evidence, now) {
            UndoRecovery::Rebuilt(data) => (Vec::new(), data),
            UndoRecovery::Acknowledge => return CompensationStart::Acknowledge,
            UndoRecovery::NoEffect => return CompensationStart::NoEffect,
            UndoRecovery::Nothing => return CompensationStart::Skip,
            UndoRecovery::Unsafe(reason) => {
                quarantine_run(actor, who, context, reason.clone(), now, emit);
                return CompensationStart::Quarantined(reason);
            }
        },
    };

    if let Err(error) = actor.record_event_for_run_strict(
        context,
        ParticipantEvent::CompensationStarted {
            attempt: 1,
            started_at_millis: now,
        },
    ) {
        let reason: Box<str> = format!("compensation intent persistence failed: {error:?}").into();
        quarantine_run(actor, who, context, reason.clone(), now, emit);
        return CompensationStart::Quarantined(reason);
    }

    let compensating = match actor.saga_states().remove(&key) {
        Some(SagaStateEntry::Completed(state)) => state.start_compensation(now),
        Some(SagaStateEntry::Executing(state)) => state.start_compensation(now),
        Some(other) => {
            actor.saga_states().insert(key, other);
            return CompensationStart::Skip;
        }
        None => return CompensationStart::Skip,
    };
    actor
        .saga_states()
        .insert(key.clone(), SagaStateEntry::Compensating(compensating));
    if let Some(accepted) = actor
        .saga_support_mut()
        .accepted_workflow_steps
        .remove(&key)
    {
        crate::durability::mark_accepted_step_resolved_for_type(
            actor,
            &context.saga_type,
            context.saga_id,
            accepted.execution_id,
        );
    }
    let saga_input = evidence
        .forward_outcome
        .map(|outcome| outcome.saga_input)
        .unwrap_or(saga_input);
    CompensationStart::Run {
        saga_input,
        compensation_data,
    }
}

/// Persists the completion proof of a durably rejected (no-effect) forward step.
fn complete_no_effect_compensation<A, F>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    now: u64,
    emit: &mut F,
) -> Result<(), Box<str>>
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let key = scope_key(&context.saga_type, context.saga_id);
    if let Err(error) = actor.record_event_for_run_strict(
        context,
        ParticipantEvent::CompensationCompleted {
            completed_at_millis: now,
        },
    ) {
        let reason: Box<str> =
            format!("no-effect compensation proof persistence failed: {error:?}").into();
        quarantine_run(actor, who, context, reason.clone(), now, emit);
        return Err(reason);
    }
    let state = SagaParticipantState::new(
        context.saga_id,
        context.saga_type.clone(),
        who.step.clone(),
        context.correlation_id,
        context.trace_id,
        context.initiator_peer_id,
        context.saga_started_at_millis,
    )
    .trigger("no_effect_rejection", now)
    .start_execution(now)
    .complete(Vec::new(), Vec::new(), now)
    .start_compensation(now)
    .complete_compensation(now);
    actor
        .saga_states()
        .insert(key, SagaStateEntry::Compensated(state));
    resend_compensation_ack(who, context, emit);
    Ok(())
}

/// Records and publishes compensation completion only after the result is durable.
fn complete_compensation<A, F>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    now: u64,
    emit: &mut F,
) -> Result<(), Box<str>>
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let key = scope_key(&context.saga_type, context.saga_id);
    if let Err(error) = actor.record_event_for_run_strict(
        context,
        ParticipantEvent::CompensationCompleted {
            completed_at_millis: now,
        },
    ) {
        let reason: Box<str> = format!("compensation result persistence failed: {error:?}").into();
        quarantine_run(actor, who, context, reason.clone(), now, emit);
        return Err(reason);
    }
    match actor.saga_states().remove(&key) {
        Some(SagaStateEntry::Compensating(state)) => {
            actor.saga_states().insert(
                key,
                SagaStateEntry::Compensated(state.complete_compensation(now)),
            );
        }
        Some(other) => {
            actor.saga_states().insert(key, other);
        }
        None => {}
    }
    emit(SagaChoreographyEvent::CompensationCompleted {
        context: context.next_step(who.step.clone()),
    });
    Ok(())
}

/// Fail compensation. Ambiguous failures quarantine with retained evidence and a
/// durable tombstone.
fn fail_compensation<A, F>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    error: CompensationError,
    now: u64,
    emit: &mut F,
) -> Box<str>
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let key = scope_key(&context.saga_type, context.saga_id);
    let (reason, is_ambiguous) = match error {
        CompensationError::Ambiguous { reason } => (reason, true),
        CompensationError::Terminal { reason } => (reason, false),
    };

    match actor.saga_states().remove(&key) {
        Some(SagaStateEntry::Compensating(state)) => {
            if is_ambiguous {
                actor.saga_states().insert(
                    key,
                    SagaStateEntry::Quarantined(state.quarantine(reason.clone(), now)),
                );
            } else {
                actor.saga_states().insert(
                    key,
                    SagaStateEntry::Failed(state.fail(reason.clone(), false, now)),
                );
            }
        }
        Some(other) => {
            actor.saga_states().insert(key, other);
        }
        None => {}
    }

    let event = if is_ambiguous {
        ParticipantEvent::Quarantined {
            reason: reason.clone(),
            quarantined_at_millis: now,
        }
    } else {
        ParticipantEvent::CompensationFailed {
            error: reason.clone(),
            is_ambiguous,
            failed_at_millis: now,
        }
    };
    if let Err(error) = actor.record_event_for_run_strict(context, event) {
        tracing::error!(
            target: "core::saga",
            event = "saga_compensation_failure_persistence_failed",
            saga_id = context.saga_id.get(),
            error = %error
        );
    }

    let event_context = context.next_step(who.step.clone());
    emit(SagaChoreographyEvent::CompensationFailed {
        context: event_context.clone(),
        participant_id: who.participant_id.clone(),
        error: reason.clone(),
        is_ambiguous,
    });
    if is_ambiguous {
        if let Err(error) = actor.retain_terminal_saga_strict(
            context,
            ParticipantTerminalKind::Quarantined,
            &reason,
        ) {
            tracing::error!(
                target: "core::saga",
                event = "saga_quarantine_tombstone_failed",
                saga_id = context.saga_id.get(),
                error = %error
            );
        }
        emit(SagaChoreographyEvent::SagaQuarantined {
            context: event_context,
            reason: reason.clone(),
            step: who.step.clone(),
            participant_id: who.participant_id.clone(),
        });
    }
    reason
}

#[cfg(test)]
mod tests {
    use crate::support::scope_key;
    use crate::{
        DeterministicContextBuilder, HasSagaParticipantSupport, InMemoryParticipantStore,
        ParticipantStore, SagaContext, SagaId, SagaParticipantSupport,
    };

    use super::*;

    #[derive(Clone, Copy)]
    enum ExecuteMode {
        Completed,
        TerminalFail,
        Panic,
    }

    struct TestParticipant {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        execute_mode: ExecuteMode,
        compensation_error: Option<CompensationError>,
        executed: usize,
        observed_inputs: Vec<Vec<u8>>,
        dependency_spec: DependencySpec,
        completed_hooks: usize,
        quarantined_hooks: usize,
    }

    impl Default for TestParticipant {
        fn default() -> Self {
            Self {
                saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
                execute_mode: ExecuteMode::Completed,
                compensation_error: None,
                executed: 0,
                observed_inputs: Vec::new(),
                dependency_spec: DependencySpec::OnSagaStart,
                completed_hooks: 0,
                quarantined_hooks: 0,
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
            self.dependency_spec
        }

        fn execute_step(
            &mut self,
            _context: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            self.executed = self.executed.saturating_add(1);
            self.observed_inputs.push(_input.to_vec());
            match self.execute_mode {
                ExecuteMode::Completed => Ok(StepOutput::Completed {
                    output: vec![1, 2, 3],
                    compensation_data: vec![9],
                }),
                ExecuteMode::TerminalFail => Err(StepError::Terminal {
                    reason: "terminal failure".into(),
                }),
                ExecuteMode::Panic => panic!("exploded in step"),
            }
        }

        fn compensate_step(
            &mut self,
            _context: &SagaContext,
            _compensation_data: &[u8],
        ) -> Result<CompensationOutput, CompensationError> {
            if let Some(err) = self.compensation_error.clone() {
                return Err(err);
            }
            Ok(CompensationOutput::Completed)
        }

        fn on_saga_completed(&mut self, _context: &SagaContext) {
            self.completed_hooks += 1;
        }

        fn on_quarantined(&mut self, _context: &SagaContext, _reason: &str) {
            self.quarantined_hooks += 1;
        }
    }

    fn started_event() -> SagaChoreographyEvent {
        SagaChoreographyEvent::SagaStarted {
            context: DeterministicContextBuilder::default().build(),
            payload: vec![7],
        }
    }

    #[test]
    fn after_receives_output_but_preserves_original_saga_input() {
        let mut participant = TestParticipant {
            dependency_spec: DependencySpec::After("upstream"),
            ..TestParticipant::default()
        };
        let mut context = started_event().context().clone();
        context.step_name = "upstream".into();
        let incoming_trace = context.trace_id;
        let incoming_idx = context.step_index;
        let mut emitted = Vec::new();
        handle_saga_event_with_emit(
            &mut participant,
            SagaChoreographyEvent::StepCompleted {
                context,
                output: vec![42],
                saga_input: vec![7],
                compensation_available: false,
                has_declared_effect: false,
            },
            |event| emitted.push(event),
        );
        assert_eq!(participant.observed_inputs, vec![vec![42]]);
        let started = emitted
            .iter()
            .find(|e| matches!(e, SagaChoreographyEvent::StepStarted { .. }))
            .unwrap();
        let completed = emitted
            .iter()
            .find(|e| matches!(e, SagaChoreographyEvent::StepCompleted { .. }))
            .unwrap();
        assert_eq!(started.context().step_index, incoming_idx + 1);
        assert_eq!(completed.context().step_index, incoming_idx + 1);
        assert_eq!(started.context().causation_id, incoming_trace);
        assert_eq!(completed.context().causation_id, incoming_trace);
        assert!(matches!(
            completed,
            SagaChoreographyEvent::StepCompleted { saga_input, .. } if saga_input == &[7]
        ));
    }

    #[test]
    fn step_panic_durably_quarantines_and_reunwinds() {
        let mut participant = TestParticipant {
            execute_mode: ExecuteMode::Panic,
            ..TestParticipant::default()
        };
        let res = catch_unwind(AssertUnwindSafe(|| {
            handle_saga_event_with_emit(&mut participant, started_event(), |_| {});
        }));
        assert!(res.is_err());
        let key = scope_key("order_lifecycle", SagaId::new(1));
        assert!(matches!(
            participant.saga_states().get(&key),
            Some(SagaStateEntry::Quarantined(_))
        ));
        let entries = participant
            .saga
            .store
            .read_for_saga_type("order_lifecycle", SagaId::new(1))
            .unwrap();
        assert!(matches!(
            entries.last().map(|e| &e.event),
            Some(ParticipantEvent::Quarantined { reason, .. })
                if crate::durability::is_panic_quarantine_reason(reason)
        ));
    }

    #[test]
    fn saga_completed_on_quarantined_run_does_not_fire_completed_hook() {
        let mut participant = TestParticipant::default();
        let started = started_event();
        let ctx = started.context().clone();
        handle_saga_event_with_emit(&mut participant, started, |_| {});
        participant
            .record_event_for_run_strict(
                &ctx,
                ParticipantEvent::Quarantined {
                    reason: "late boom".into(),
                    quarantined_at_millis: 99,
                },
            )
            .unwrap();
        handle_saga_event_with_emit(
            &mut participant,
            SagaChoreographyEvent::SagaCompleted { context: ctx },
            |_| {},
        );
        assert_eq!(participant.completed_hooks, 0);
    }

    #[test]
    fn handle_saga_event_with_emit_emits_step_completed() {
        let mut participant = TestParticipant::default();
        let mut emitted = Vec::new();

        handle_saga_event_with_emit(&mut participant, started_event(), |event| {
            emitted.push(event)
        });

        assert_eq!(participant.executed, 1);
        assert_eq!(emitted.len(), 2);
        assert!(matches!(
            emitted.first(),
            Some(SagaChoreographyEvent::StepStarted { .. })
        ));
        assert!(matches!(
            emitted.get(1),
            Some(SagaChoreographyEvent::StepCompleted {
                compensation_available: true,
                ..
            })
        ));
        let entries = participant
            .saga
            .store
            .read(SagaId::new(1))
            .expect("journal read should succeed");
        assert!(matches!(
            entries.as_slice(),
            [
                _,
                _,
                _,
                crate::JournalEntry {
                    event: ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome },
                    ..
                }
            ] if outcome.compensation_data == [9] && outcome.effect.is_none()
        ));
    }

    #[test]
    fn handle_saga_event_with_emit_emits_step_failed_on_terminal_failure() {
        let mut participant = TestParticipant {
            execute_mode: ExecuteMode::TerminalFail,
            ..TestParticipant::default()
        };
        let mut emitted = Vec::new();

        handle_saga_event_with_emit(&mut participant, started_event(), |event| {
            emitted.push(event)
        });

        assert_eq!(participant.executed, 1);
        assert_eq!(emitted.len(), 2);
        assert!(matches!(
            emitted.first(),
            Some(SagaChoreographyEvent::StepStarted { .. })
        ));
        assert!(matches!(
            emitted.get(1),
            Some(SagaChoreographyEvent::StepFailed {
                requires_compensation: false,
                ..
            })
        ));
    }

    #[test]
    fn handle_saga_event_with_emit_dedupes_replayed_input() {
        let mut participant = TestParticipant::default();
        let input = started_event();
        let mut emitted = Vec::new();

        handle_saga_event_with_emit(&mut participant, input.clone(), |event| emitted.push(event));
        handle_saga_event_with_emit(&mut participant, input, |event| emitted.push(event));

        assert_eq!(participant.executed, 1);
        assert_eq!(emitted.len(), 2);
    }

    #[test]
    fn handle_saga_event_with_emit_accepts_reused_saga_id_for_new_run() {
        let mut participant = TestParticipant::default();
        let mut emitted = Vec::new();
        let first = started_event();
        let mut second_context = first.context().clone();
        second_context.saga_started_at_millis =
            second_context.saga_started_at_millis.saturating_add(1);
        second_context.event_timestamp_millis =
            second_context.event_timestamp_millis.saturating_add(1);
        let second = SagaChoreographyEvent::SagaStarted {
            context: second_context,
            payload: vec![8],
        };

        let first_completed = SagaChoreographyEvent::SagaCompleted {
            context: first.context().clone(),
        };

        handle_saga_event_with_emit(&mut participant, first, |event| emitted.push(event));
        handle_saga_event_with_emit(&mut participant, first_completed, |event| {
            emitted.push(event)
        });
        handle_saga_event_with_emit(&mut participant, second, |event| emitted.push(event));

        assert_eq!(participant.executed, 2);
        assert_eq!(emitted.len(), 4);
    }

    #[test]
    fn handle_saga_event_with_emit_resets_allof_dependencies_on_new_saga_started() {
        let mut participant = TestParticipant {
            dependency_spec: DependencySpec::AllOf(&["risk_check", "positions_check"]),
            ..TestParticipant::default()
        };
        let first_context = DeterministicContextBuilder::default().build();
        let mut second_context = first_context.clone();
        second_context.saga_started_at_millis =
            second_context.saga_started_at_millis.saturating_add(1);
        second_context.event_timestamp_millis =
            second_context.event_timestamp_millis.saturating_add(1);
        let mut emitted = Vec::new();

        handle_saga_event_with_emit(
            &mut participant,
            SagaChoreographyEvent::StepCompleted {
                context: first_context.next_step("risk_check".into()),
                output: vec![9],
                saga_input: vec![7],
                compensation_available: false,
                has_declared_effect: false,
            },
            |_| {},
        );
        handle_saga_event_with_emit(
            &mut participant,
            SagaChoreographyEvent::SagaCompleted {
                context: first_context.clone(),
            },
            |_| {},
        );
        handle_saga_event_with_emit(
            &mut participant,
            SagaChoreographyEvent::SagaStarted {
                context: second_context.clone(),
                payload: vec![7],
            },
            |_| {},
        );
        handle_saga_event_with_emit(
            &mut participant,
            SagaChoreographyEvent::StepCompleted {
                context: second_context.next_step("positions_check".into()),
                output: vec![8],
                saga_input: vec![7],
                compensation_available: false,
                has_declared_effect: false,
            },
            |event| emitted.push(event),
        );

        assert_eq!(participant.executed, 0);
        assert!(emitted.is_empty());
    }

    #[test]
    fn handle_saga_event_with_emit_allof_triggers_once_after_full_dependency_set() {
        let mut participant = TestParticipant {
            dependency_spec: DependencySpec::AllOf(&["risk_check", "positions_check"]),
            ..TestParticipant::default()
        };
        let mut emitted = Vec::new();
        let context = DeterministicContextBuilder::default().build();

        handle_saga_event_with_emit(
            &mut participant,
            SagaChoreographyEvent::StepCompleted {
                context: context.next_step("risk_check".into()),
                output: vec![9],
                saga_input: vec![7],
                compensation_available: false,
                has_declared_effect: false,
            },
            |event| emitted.push(event),
        );
        handle_saga_event_with_emit(
            &mut participant,
            SagaChoreographyEvent::StepCompleted {
                context: context.next_step("positions_check".into()),
                output: vec![8],
                saga_input: vec![7],
                compensation_available: false,
                has_declared_effect: false,
            },
            |event| emitted.push(event),
        );

        assert_eq!(participant.executed, 1);
    }

    #[test]
    fn handle_saga_event_with_emit_allof_uses_original_saga_input() {
        let mut participant = TestParticipant {
            dependency_spec: DependencySpec::AllOf(&["risk_check", "positions_check"]),
            ..TestParticipant::default()
        };
        let context = DeterministicContextBuilder::default().build();

        handle_saga_event_with_emit(
            &mut participant,
            SagaChoreographyEvent::StepCompleted {
                context: context.next_step("risk_check".into()),
                output: vec![9],
                saga_input: vec![7, 7, 7],
                compensation_available: false,
                has_declared_effect: false,
            },
            |_| {},
        );
        handle_saga_event_with_emit(
            &mut participant,
            SagaChoreographyEvent::StepCompleted {
                context: context.next_step("positions_check".into()),
                output: vec![8],
                saga_input: vec![7, 7, 7],
                compensation_available: false,
                has_declared_effect: false,
            },
            |_| {},
        );

        assert_eq!(participant.observed_inputs, vec![vec![7, 7, 7]]);
    }

    #[test]
    fn handle_saga_event_with_emit_emits_non_ambiguous_compensation_failure_only() {
        let mut participant = TestParticipant {
            compensation_error: Some(CompensationError::Terminal {
                reason: "cannot compensate".into(),
            }),
            ..TestParticipant::default()
        };
        let started = started_event();
        let context = started.context().clone();
        let key = scope_key(&context.saga_type, context.saga_id);
        let mut emitted = Vec::new();

        handle_saga_event_with_emit(&mut participant, started, |_| {});
        handle_saga_event_with_emit(
            &mut participant,
            SagaChoreographyEvent::CompensationRequested {
                context,
                failed_step: "risk_check".into(),
                reason: "failed downstream".into(),
                failure: crate::SagaFailureDetails {
                    step_name: "risk_check".into(),
                    participant_id: "risk".into(),
                    error_code: None,
                    error_message: "failed downstream".into(),
                    at_millis: 1,
                },
                steps_to_compensate: vec!["risk_check".into()],
            },
            |event| emitted.push(event),
        );

        assert_eq!(emitted.len(), 1);
        assert!(matches!(
            emitted.first(),
            Some(SagaChoreographyEvent::CompensationFailed { .. })
        ));
        assert!(matches!(
            participant.saga_states().get(&key),
            Some(SagaStateEntry::Failed(_))
        ));
        let entries = participant
            .saga
            .store
            .read(SagaId::new(1))
            .expect("journal read should succeed");
        assert!(matches!(
            entries.last(),
            Some(crate::JournalEntry {
                event: ParticipantEvent::CompensationFailed {
                    error,
                    is_ambiguous: false,
                    ..
                },
                ..
            }) if error.as_ref() == "cannot compensate"
        ));
    }

    #[test]
    fn handle_saga_event_with_emit_emits_quarantine_for_ambiguous_compensation_failure() {
        let mut participant = TestParticipant {
            compensation_error: Some(CompensationError::Ambiguous {
                reason: "cannot confirm rollback".into(),
            }),
            ..TestParticipant::default()
        };
        let started = started_event();
        let context = started.context().clone();
        let key = scope_key(&context.saga_type, context.saga_id);
        let mut emitted = Vec::new();

        handle_saga_event_with_emit(&mut participant, started, |_| {});
        handle_saga_event_with_emit(
            &mut participant,
            SagaChoreographyEvent::CompensationRequested {
                context,
                failed_step: "risk_check".into(),
                reason: "failed downstream".into(),
                failure: crate::SagaFailureDetails {
                    step_name: "risk_check".into(),
                    participant_id: "risk".into(),
                    error_code: None,
                    error_message: "failed downstream".into(),
                    at_millis: 1,
                },
                steps_to_compensate: vec!["risk_check".into()],
            },
            |event| emitted.push(event),
        );

        assert_eq!(emitted.len(), 2);
        assert!(matches!(
            emitted.first(),
            Some(SagaChoreographyEvent::CompensationFailed {
                is_ambiguous: true,
                ..
            })
        ));
        assert!(matches!(
            participant.saga_states().get(&key),
            Some(SagaStateEntry::Quarantined(_))
        ));
        let entries = participant
            .saga
            .store
            .read(SagaId::new(1))
            .expect("journal read should succeed");
        assert!(entries.iter().any(|entry| matches!(
            &entry.event,
            ParticipantEvent::Quarantined { reason, .. }
                if reason.as_ref() == "cannot confirm rollback"
        )));
        assert!(matches!(
            entries.last(),
            Some(crate::JournalEntry {
                event: ParticipantEvent::ParticipantTerminalRecorded {
                    outcome: crate::ParticipantTerminalKind::Quarantined,
                    ..
                },
                ..
            })
        ));
        assert!(matches!(
            emitted.get(1),
            Some(SagaChoreographyEvent::SagaQuarantined { .. })
        ));
    }

    #[test]
    fn handle_saga_event_latches_and_retains_evidence_on_quarantine() {
        let mut participant = TestParticipant::default();
        let started = started_event();
        let saga_id = started.context().saga_id;
        let key = scope_key(&started.context().saga_type, saga_id);

        handle_saga_event_with_emit(&mut participant, started, |_| {});
        assert_eq!(participant.executed, 1);
        assert!(participant.saga_states().contains_key(&key));

        handle_saga_event_with_emit(
            &mut participant,
            SagaChoreographyEvent::SagaQuarantined {
                context: DeterministicContextBuilder::default()
                    .with_saga_id(saga_id.get())
                    .build(),
                reason: "panic".into(),
                step: "risk_check".into(),
                participant_id: "risk_check".into(),
            },
            |_| {},
        );

        assert!(participant.is_terminal_saga_latched_for_type("order_lifecycle", saga_id));
        assert!(
            participant.saga_states().contains_key(&key),
            "quarantine retains evidence"
        );

        handle_saga_event_with_emit(
            &mut participant,
            SagaChoreographyEvent::StepCompleted {
                context: DeterministicContextBuilder::default()
                    .with_saga_id(saga_id.get())
                    .with_step_name("positions_check")
                    .build(),
                output: vec![1],
                saga_input: vec![1],
                compensation_available: false,
                has_declared_effect: false,
            },
            |_| {},
        );

        assert_eq!(
            participant.executed, 1,
            "post-quarantine replay should be ignored once the saga is terminal-latched"
        );
    }

    #[test]
    fn effect_outcome_failure_retains_effect_reconciliation_evidence() {
        struct EffectFailStore {
            inner: InMemoryParticipantStore,
        }
        impl ParticipantStore for EffectFailStore {
            fn append(
                &self,
                id: SagaId,
                event: ParticipantEvent,
            ) -> Result<u64, crate::JournalError> {
                if matches!(
                    event,
                    ParticipantEvent::ParticipantForwardOutcomeRecorded { .. }
                ) {
                    return Err(crate::JournalError::Storage("proof write failed".into()));
                }
                self.inner.append(id, event)
            }
            fn read(&self, id: SagaId) -> Result<Vec<JournalEntry>, crate::JournalError> {
                self.inner.read(id)
            }
            fn list_sagas(&self) -> Result<Vec<SagaId>, crate::JournalError> {
                self.inner.list_sagas()
            }
            fn prune(&self, id: SagaId) -> Result<(), crate::JournalError> {
                self.inner.prune(id)
            }
            fn check_and_mark(&self, id: SagaId, key: &str) -> Result<bool, crate::JournalError> {
                self.inner.check_and_mark(id, key)
            }
            fn remove_processed(&self, id: SagaId, key: &str) -> Result<(), crate::JournalError> {
                self.inner.remove_processed(id, key)
            }
            fn append_batch(
                &self,
                id: SagaId,
                events: Vec<ParticipantEvent>,
            ) -> Result<Vec<u64>, crate::JournalError> {
                self.inner.append_batch(id, events)
            }
            fn admit_and_record_intent(
                &self,
                c: &SagaContext,
                key: &str,
                trigger: &str,
            ) -> Result<StoreAdmission, crate::JournalError> {
                self.inner.admit_and_record_intent(c, key, trigger)
            }
            fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, crate::JournalError> {
                self.inner.unresolved_saga_ids()
            }
            fn compact_terminal_detail(&self, limit: usize) -> Result<usize, crate::JournalError> {
                self.inner.compact_terminal_detail(limit)
            }
            fn prune_resolved_before(
                &self,
                cutoff: u64,
                limit: usize,
            ) -> Result<usize, crate::JournalError> {
                self.inner.prune_resolved_before(cutoff, limit)
            }
            fn append_for_run(
                &self,
                c: &SagaContext,
                event: ParticipantEvent,
            ) -> Result<u64, crate::JournalError> {
                if matches!(
                    event,
                    ParticipantEvent::ParticipantForwardOutcomeRecorded { .. }
                ) {
                    return Err(crate::JournalError::Storage("proof write failed".into()));
                }
                self.inner.append_for_run(c, event)
            }
            fn read_for_saga_type(
                &self,
                saga_type: &str,
                saga_id: SagaId,
            ) -> Result<Vec<JournalEntry>, crate::JournalError> {
                self.inner.read_for_saga_type(saga_type, saga_id)
            }
        }
        struct EffectParticipant {
            saga: SagaParticipantSupport<EffectFailStore>,
        }
        impl HasSagaParticipantSupport for EffectParticipant {
            type Store = EffectFailStore;
            fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
                &self.saga
            }
            fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
                &mut self.saga
            }
        }
        impl SagaParticipant for EffectParticipant {
            fn step_name(&self) -> &str {
                "charge_card"
            }
            fn saga_types(&self) -> &[&'static str] {
                &["order_lifecycle"]
            }
            fn execute_step(&mut self, _: &SagaContext, _: &[u8]) -> Result<StepOutput, StepError> {
                Ok(StepOutput::CompletedWithEffect {
                    output: vec![1, 2],
                    compensation_data: vec![3, 4],
                    effect: "stripe_charge".into(),
                })
            }
            fn compensate_step(
                &mut self,
                _: &SagaContext,
                _: &[u8],
            ) -> Result<CompensationOutput, CompensationError> {
                Ok(CompensationOutput::Completed)
            }
            fn dispatch_effect(
                &mut self,
                _: &EffectDispatchRequest<'_>,
            ) -> Result<EffectDispatchOutcome, EffectDispatchError> {
                Ok(EffectDispatchOutcome::Durable {
                    receipt: "rcpt_123".into(),
                })
            }
        }
        let mut p = EffectParticipant {
            saga: SagaParticipantSupport::new(EffectFailStore {
                inner: InMemoryParticipantStore::new(),
            }),
        };
        let mut emitted = Vec::new();
        handle_saga_event_with_emit(&mut p, started_event(), |e| emitted.push(e));
        assert!(
            emitted
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. }))
        );
        let entries = p
            .saga
            .store
            .read_for_saga_type("order_lifecycle", SagaId::new(1))
            .unwrap();
        assert!(entries.iter().any(|entry| matches!(
            &entry.event,
            ParticipantEvent::ParticipantEffectReconciliationEvidence { context, effect, receipt, .. }
                if context.step_name.as_ref() == "charge_card"
                    && effect.as_deref() == Some("stripe_charge")
                    && receipt.as_deref() == Some("rcpt_123")
        )));
    }
}
