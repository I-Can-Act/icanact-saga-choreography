//! Helper functions for saga handling.
//!
//! Both the sync and async entry points share one fail-closed protocol:
//!
//! * the durable journal (never a bounded memory cache) decides whether an event's
//!   run may be processed (`analyze_entries` / `admit_event`);
//! * storage failures visibly quarantine rather than masquerading as duplicates;
//! * execution and undo intent are persisted before the business effect runs;
//! * user business hooks run inside panic boundaries (including pre-future
//!   construction in async mode) that durably quarantine and re-unwind;
//! * async futures are guarded with an RAII cancellation flag so dropped futures
//!   clear half-baked volatile state and force durable-evidence reconciliation;
//! * success (`StepCompleted`, `CompensationCompleted`) and failure (`StepFailed`,
//!   `CompensationFailed`) are only published after their journal record commits,
//!   otherwise the run is quarantined with retained evidence;
//! * terminal outcomes leave a durable tombstone; journals and dedupe are never
//!   pruned automatically.

use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::state_ext::{
    BorrowedRunEvidence, JournalAnalysis, analyze_entries, check_high_water_healthy,
    retain_terminal_event_from_analysis_strict,
};
use crate::support::QuarantinePersistOptions;
use crate::{
    ActiveSagaExecutionPhase, AsyncSagaParticipant, AsyncSagaWorkflowParticipant,
    CompensationError, CompensationOutput, DependencySpec, EffectDispatchError,
    EffectDispatchOutcome, EffectDispatchRequest, JournalEntry, ParticipantAdmission,
    ParticipantEvent, ParticipantForwardOutcome, ParticipantStore, ParticipantTerminalKind,
    SagaBoxFuture, SagaChoreographyEvent, SagaContext, SagaFailureDetails, SagaParticipant,
    SagaParticipantState, SagaStateEntry, SagaStateExt, SagaWorkflowParticipant, StepError,
    StepOutput, StoreAdmission,
};

/// Safe panic boundary for `Unpin` futures (including `SagaBoxFuture`).
pub(crate) struct CatchUnwindFuture<F>(pub(crate) F);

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

/// Step identity captured once per handled event.
pub(crate) struct Who {
    pub(crate) step: Box<str>,
    pub(crate) participant_id: Box<str>,
}

impl Who {
    pub(crate) fn sync<P: SagaParticipant>(participant: &P) -> Self {
        Self {
            step: participant.step_name().into(),
            participant_id: participant.participant_id_owned(),
        }
    }

    pub(crate) fn asynchronous<P: AsyncSagaParticipant>(participant: &P) -> Self {
        Self {
            step: participant.step_name().into(),
            participant_id: participant.participant_id_owned(),
        }
    }

    pub(crate) fn from_parts(step: impl Into<Box<str>>, participant_id: Box<str>) -> Self {
        Self {
            step: step.into(),
            participant_id,
        }
    }
}

/// Shared non-IO metadata and observer hooks across sync/async participant adapters.
pub(crate) trait ParticipantHooks<A> {
    fn who(&self, actor: &A) -> Who;
    fn depends_on(&self, actor: &A) -> DependencySpec;
    fn matches_saga_type(&self, actor: &A, saga_type: &str) -> bool;
    fn on_saga_completed(&self, actor: &mut A, context: &SagaContext);
    fn on_saga_failed(&self, actor: &mut A, context: &SagaContext, reason: &str);
    fn on_quarantined(&self, actor: &mut A, context: &SagaContext, reason: &str);
    fn on_compensation_completed(&self, actor: &mut A, context: &SagaContext);
}

pub(crate) trait SyncExec<A>: ParticipantHooks<A> {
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
}

pub(crate) trait AsyncExec<A>: ParticipantHooks<A> {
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
}

pub(crate) struct SelfSyncParticipant;
pub(crate) struct WorkflowSyncAdapter<A: 'static>(
    pub(crate) &'static dyn SagaWorkflowParticipant<A>,
);
pub(crate) struct SelfAsyncParticipant;
pub(crate) struct WorkflowAsyncAdapter<A: 'static>(
    pub(crate) &'static dyn AsyncSagaWorkflowParticipant<A>,
);

macro_rules! impl_self_hooks {
    ($adapter:ident, $trait:ident, $who:ident) => {
        impl<P: $trait> ParticipantHooks<P> for $adapter {
            fn who(&self, actor: &P) -> Who {
                Who::$who(actor)
            }
            fn depends_on(&self, actor: &P) -> DependencySpec {
                actor.depends_on()
            }
            fn matches_saga_type(&self, actor: &P, saga_type: &str) -> bool {
                actor.saga_types().contains(&saga_type)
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
    };
}

macro_rules! impl_workflow_hooks {
    ($adapter:ident) => {
        impl<A: 'static> ParticipantHooks<A> for $adapter<A> {
            fn who(&self, _actor: &A) -> Who {
                Who::from_parts(self.0.step_name(), self.0.participant_id_owned())
            }
            fn depends_on(&self, _actor: &A) -> DependencySpec {
                self.0.depends_on()
            }
            fn matches_saga_type(&self, _actor: &A, saga_type: &str) -> bool {
                self.0.saga_types().contains(&saga_type)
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
    };
}

impl_self_hooks!(SelfSyncParticipant, SagaParticipant, sync);
impl_self_hooks!(SelfAsyncParticipant, AsyncSagaParticipant, asynchronous);
impl_workflow_hooks!(WorkflowSyncAdapter);
impl_workflow_hooks!(WorkflowAsyncAdapter);

impl<P: SagaParticipant> SyncExec<P> for SelfSyncParticipant {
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
}

impl<A: 'static> SyncExec<A> for WorkflowSyncAdapter<A> {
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
}

impl<P: AsyncSagaParticipant> AsyncExec<P> for SelfAsyncParticipant {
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
}

impl<A: 'static> AsyncExec<A> for WorkflowAsyncAdapter<A> {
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
}

/// Owned work prepared by the synchronous protocol; no actor borrow crosses business IO.
enum Prepared {
    Step {
        exec_context: SagaContext,
        input: Vec<u8>,
        saga_input: Vec<u8>,
    },
    Compensation {
        context: SagaContext,
        exec_context: SagaContext,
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

fn dispatch_notification<A, H>(
    actor: &mut A,
    hooks: &H,
    context: &SagaContext,
    notification: Notification,
) where
    H: ParticipantHooks<A>,
{
    let result = catch_unwind(AssertUnwindSafe(|| match notification {
        Notification::Completed => hooks.on_saga_completed(actor, context),
        Notification::Failed(ref reason) => hooks.on_saga_failed(actor, context, reason),
        Notification::Quarantined(ref reason) => hooks.on_quarantined(actor, context, reason),
        Notification::Compensated => hooks.on_compensation_completed(actor, context),
        Notification::None => {}
    }));
    if let Err(payload) = result {
        let message = crate::durability::panic_message_from_payload(payload.as_ref());
        tracing::error!(
            target: "core::saga",
            event = "saga_observer_hook_panicked",
            saga_id = context.saga_id.get(),
            saga_type = %context.saga_type,
            reason = %message
        );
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
    actor.saga_support_mut().reconcile_cancelled_async();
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
    if matches!(event, SagaChoreographyEvent::StepFailed { .. }) {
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
    admit_event(
        actor,
        event,
        who,
        dependencies,
        emit,
        |actor, event, entries, analysis, emit| {
            let context = event.context().clone();
            let now = actor.now_millis();
            if event.is_terminal() {
                let (notification, terminal) =
                    commit_terminal(actor, entries, analysis, &event, who, now, emit);
                return Prepared::Notify {
                    context,
                    notification,
                    terminal,
                };
            }
            match event {
                SagaChoreographyEvent::SagaStarted { payload, .. } => {
                    let exec_context = context.next_step(who.step.clone());
                    if begin_step(
                        actor,
                        who,
                        &context,
                        &exec_context,
                        entries,
                        analysis,
                        "saga_started",
                        now,
                        emit,
                        start,
                    ) {
                        Prepared::Step {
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
                    if !dependency_ready(actor, analysis, &context, dependencies)
                        || forward_already_confirmed_from_evidence(&analysis.evidence)
                    {
                        return Prepared::Ignore;
                    }
                    let input = if dependencies.prefers_original_saga_input() {
                        saga_input.clone()
                    } else {
                        output
                    };
                    let exec_context = context.next_step(who.step.clone());
                    if begin_step(
                        actor,
                        who,
                        &context,
                        &exec_context,
                        entries,
                        analysis,
                        "step_completed",
                        now,
                        emit,
                        start,
                    ) {
                        Prepared::Step {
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
                    let exec_context = context.next_step(who.step.clone());
                    let notification = match start_compensation(
                        actor,
                        who,
                        &context,
                        &exec_context,
                        analysis,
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
                                exec_context,
                                saga_input,
                                data: compensation_data,
                            };
                        }
                        CompensationStart::Skip => return Prepared::Ignore,
                        CompensationStart::Acknowledge => {
                            resend_compensation_ack(&exec_context, emit);
                            Notification::None
                        }
                        CompensationStart::NoEffect => {
                            match complete_no_effect_compensation(
                                actor,
                                who,
                                &context,
                                &exec_context,
                                now,
                                emit,
                            ) {
                                Ok(()) => Notification::Compensated,
                                Err(reason) => Notification::Quarantined(reason),
                            }
                        }
                        CompensationStart::Quarantined(reason) => Notification::Quarantined(reason),
                    };
                    Prepared::Notify {
                        context: exec_context,
                        notification,
                        terminal: false,
                    }
                }
                _ => Prepared::Ignore,
            }
        },
    )
    .unwrap_or(Prepared::Ignore)
}

fn commit_terminal<A: SagaStateExt, F: FnMut(SagaChoreographyEvent)>(
    actor: &mut A,
    entries: &[JournalEntry],
    analysis: &JournalAnalysis<'_>,
    event: &SagaChoreographyEvent,
    who: &Who,
    now: u64,
    emit: &mut F,
) -> (Notification, bool) {
    // Skip writing terminal tombstones for SagaCompleted/SagaFailed when this
    // participant never touched the saga.
    if entries.is_empty()
        && matches!(
            event,
            SagaChoreographyEvent::SagaCompleted { .. } | SagaChoreographyEvent::SagaFailed { .. }
        )
    {
        let is_quarantined = actor
            .saga_support()
            .run_state(&event.context().saga_type, event.context().saga_id)
            .is_some_and(|run| run.quarantined);
        if !is_quarantined {
            let _ = actor
                .saga_support_mut()
                .remove_run_state(&event.context().saga_type, event.context().saga_id);
        }
        return (Notification::None, false);
    }
    match event {
        SagaChoreographyEvent::SagaCompleted { .. } => {
            match retain_terminal_with_outcome(actor, analysis, event) {
                Some(ParticipantTerminalKind::Completed) => (Notification::Completed, true),
                Some(ParticipantTerminalKind::Quarantined) => (
                    Notification::Quarantined(
                        "saga completed on quarantined or unresolved participant run".into(),
                    ),
                    false,
                ),
                Some(ParticipantTerminalKind::Failed) | None => (Notification::None, false),
            }
        }
        SagaChoreographyEvent::SagaFailed { reason, .. } => {
            match resolve_failed(actor, entries, analysis, event, who, now, emit) {
                FailedResolution::Ordinary => (Notification::Failed(reason.clone()), true),
                FailedResolution::Escalated(reason) => (Notification::Quarantined(reason), false),
                FailedResolution::NotRetained => (Notification::None, false),
            }
        }
        SagaChoreographyEvent::SagaQuarantined { reason, .. }
            if retain_terminal_with_outcome(actor, analysis, event).is_some() =>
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
    let state = actor
        .saga_support()
        .saga_state_for_type(&event.context().saga_type, event.context().saga_id);
    if !crate::durability::is_valid_emitted_transition(state, &event) {
        return Err("invalid step start; effect not run".into());
    }
    if let Some(bus) = &actor.saga_support().bus {
        bus.publish_strict(event).map_err(|error| -> Box<str> {
            format!("step start publication failed; effect not run: {error:?}").into()
        })?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn retain_step_reconciliation_evidence<A: SagaStateExt>(
    actor: &A,
    context: &SagaContext,
    output: &[u8],
    compensation_data: &[u8],
    effect: Option<&str>,
    receipt: Option<&str>,
    reason: &str,
    log_event: &'static str,
) {
    let evidence_res = if effect.is_some() || receipt.is_some() {
        actor.retain_effect_reconciliation_evidence_strict(
            context,
            output,
            compensation_data,
            effect,
            receipt,
            reason,
        )
    } else {
        actor.retain_reconciliation_evidence_strict(context, output, compensation_data, reason)
    };
    if let Err(evidence_error) = evidence_res {
        tracing::error!(
            target: "core::saga",
            event = log_event,
            saga_id = context.saga_id.get(),
            error = %evidence_error
        );
    }
}

fn retain_dispatch_panic_evidence<A: SagaStateExt>(
    actor: &A,
    exec_context: &SagaContext,
    result: &StepResult,
    payload: &(dyn std::any::Any + Send),
) {
    let panic_msg = crate::durability::panic_message_from_payload(payload);
    let reason = format!("effect dispatch panicked: {panic_msg}");
    retain_step_reconciliation_evidence(
        actor,
        exec_context,
        &result.output,
        &result.compensation_data,
        result.effect.as_deref(),
        result.receipt.as_deref(),
        &reason,
        "saga_dispatch_panic_evidence_failed",
    );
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

#[allow(clippy::too_many_arguments)]
fn finish_step_outcome<A: SagaStateExt, F: FnMut(SagaChoreographyEvent)>(
    actor: &mut A,
    who: &Who,
    exec_context: &SagaContext,
    saga_input: Vec<u8>,
    output: std::thread::Result<Result<StepOutput, StepError>>,
    emit: &mut F,
) -> (Option<StepResult>, Notification) {
    let output = match output {
        Ok(output) => output,
        Err(payload) => handle_sync_panic(
            actor,
            who,
            exec_context,
            ActiveSagaExecutionPhase::StepExecution,
            payload,
            emit,
        ),
    };
    let now = actor.now_millis();
    commit_step_result(actor, who, exec_context, saga_input, output, now, emit)
}

#[allow(clippy::too_many_arguments)]
fn finish_dispatch_outcome<A: SagaStateExt, F: FnMut(SagaChoreographyEvent)>(
    actor: &mut A,
    who: &Who,
    exec_context: &SagaContext,
    saga_input: Vec<u8>,
    result: StepResult,
    dispatched: std::thread::Result<Result<EffectDispatchOutcome, EffectDispatchError>>,
    emit: &mut F,
) -> Notification {
    let dispatched = match dispatched {
        Ok(dispatched) => dispatched,
        Err(payload) => {
            retain_dispatch_panic_evidence(actor, exec_context, &result, &*payload);
            handle_sync_panic(
                actor,
                who,
                exec_context,
                ActiveSagaExecutionPhase::StepExecution,
                payload,
                emit,
            );
        }
    };
    let now = actor.now_millis();
    commit_dispatch_result(
        actor,
        who,
        exec_context,
        (saga_input, result),
        dispatched,
        now,
        emit,
    )
}

#[allow(clippy::too_many_arguments)]
fn finish_compensation_outcome<A: SagaStateExt, F: FnMut(SagaChoreographyEvent)>(
    actor: &mut A,
    who: &Who,
    exec_context: &SagaContext,
    saga_input: Vec<u8>,
    data: Vec<u8>,
    result: std::thread::Result<Result<CompensationOutput, CompensationError>>,
    emit: &mut F,
) -> Notification {
    let result = match result {
        Ok(result) => result,
        Err(payload) => handle_sync_panic(
            actor,
            who,
            exec_context,
            ActiveSagaExecutionPhase::CompensationExecution,
            payload,
            emit,
        ),
    };
    let now = actor.now_millis();
    commit_compensation_result(
        actor,
        who,
        exec_context,
        (saga_input, data),
        result,
        now,
        emit,
    )
}

pub(crate) fn handle_sync_step_core<A, Ad, F, S>(
    actor: &mut A,
    adapter: &Ad,
    event: SagaChoreographyEvent,
    mut emit: F,
    mut start: S,
) -> bool
where
    A: SagaStateExt,
    Ad: SyncExec<A>,
    F: FnMut(SagaChoreographyEvent),
    S: FnMut(&mut A, SagaChoreographyEvent) -> Result<(), Box<str>>,
{
    if !adapter.matches_saga_type(actor, event.context().saga_type.as_ref()) {
        return false;
    }
    let who = adapter.who(actor);
    let dependencies = adapter.depends_on(actor);
    let prepared = prepare_event(
        actor,
        event,
        &who,
        &dependencies,
        true,
        &mut emit,
        &mut start,
    );
    let (context, notification, terminal) = match prepared {
        Prepared::Step {
            exec_context,
            input,
            saga_input,
        } => {
            let output = catch_unwind(AssertUnwindSafe(|| {
                adapter.execute_step(actor, &exec_context, &input)
            }));
            let (dispatch, mut notification) = finish_step_outcome(
                actor,
                &who,
                &exec_context,
                saga_input.clone(),
                output,
                &mut emit,
            );
            if let Some(result) = dispatch {
                let dispatched = {
                    let request = EffectDispatchRequest {
                        context: &exec_context,
                        effect: result.effect.as_deref().unwrap_or_default(),
                        output: &result.output,
                        compensation_data: &result.compensation_data,
                    };
                    catch_unwind(AssertUnwindSafe(|| {
                        adapter.dispatch_effect(actor, &request)
                    }))
                };
                notification = finish_dispatch_outcome(
                    actor,
                    &who,
                    &exec_context,
                    saga_input,
                    result,
                    dispatched,
                    &mut emit,
                );
            }
            (exec_context, notification, false)
        }
        Prepared::Compensation {
            context,
            exec_context,
            saga_input,
            data,
        } => {
            let result = catch_unwind(AssertUnwindSafe(|| {
                adapter.compensate_step(actor, &context, &data)
            }));
            let notification = finish_compensation_outcome(
                actor,
                &who,
                &exec_context,
                saga_input,
                data,
                result,
                &mut emit,
            );
            (exec_context, notification, false)
        }
        Prepared::Notify {
            context,
            notification,
            terminal,
        } => (context, notification, terminal),
        Prepared::Ignore => return false,
    };
    dispatch_notification(actor, adapter, &context, notification);
    terminal
}

#[cfg(any(test, feature = "test-harness"))]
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

fn catch_build<T, R>(arg: T, f: impl FnOnce(T) -> R) -> std::thread::Result<R> {
    catch_unwind(AssertUnwindSafe(move || f(arg)))
}

macro_rules! run_guarded_async {
    ($actor:expr, $ctx:expr, $pid:expr, $phase:expr, $effect:expr, |$actor_ref:ident| $call:expr) => {{
        let mut guard = $actor.saga_support_mut().arm_async_in_flight_with_phase(
            &$ctx,
            Some($pid.clone()),
            $phase,
        );
        let effect: Option<Box<str>> = $effect;
        if effect.is_some() {
            $actor
                .saga_support_mut()
                .ensure_run_state(&$ctx.saga_type, $ctx.saga_id)
                .in_flight_effect = effect;
        }
        let out = match catch_build(&mut *$actor, |$actor_ref| $call) {
            Ok(fut) => CatchUnwindFuture(fut).await,
            Err(payload) => Err(payload),
        };
        guard.disarm_and_clear($actor.saga_support_mut());
        if let Some(run) = $actor
            .saga_support_mut()
            .run_state_mut(&$ctx.saga_type, $ctx.saga_id)
        {
            run.in_flight_effect = None;
        }
        out
    }};
}

pub(crate) async fn handle_async_step_core<A, Ad, F, S>(
    actor: &mut A,
    adapter: &Ad,
    event: SagaChoreographyEvent,
    mut emit: F,
    mut start: S,
) -> bool
where
    A: SagaStateExt,
    Ad: AsyncExec<A>,
    F: FnMut(SagaChoreographyEvent),
    S: FnMut(&mut A, SagaChoreographyEvent) -> Result<(), Box<str>>,
{
    if !adapter.matches_saga_type(actor, event.context().saga_type.as_ref()) {
        return false;
    }
    let who = adapter.who(actor);
    let dependencies = adapter.depends_on(actor);
    let prepared = prepare_event(
        actor,
        event,
        &who,
        &dependencies,
        true,
        &mut emit,
        &mut start,
    );
    let (context, notification, terminal) = match prepared {
        Prepared::Step {
            exec_context,
            input,
            saga_input,
        } => {
            let output = run_guarded_async!(
                actor,
                exec_context,
                who.participant_id,
                crate::support::AsyncCancelPhase::Step,
                None,
                |actor_ref| { adapter.execute_step(actor_ref, &exec_context, &input) }
            );
            let (dispatch, mut notification) = finish_step_outcome(
                actor,
                &who,
                &exec_context,
                saga_input.clone(),
                output,
                &mut emit,
            );
            if let Some(result) = dispatch {
                let request = EffectDispatchRequest {
                    context: &exec_context,
                    effect: result.effect.as_deref().unwrap_or_default(),
                    output: &result.output,
                    compensation_data: &result.compensation_data,
                };
                let dispatched = run_guarded_async!(
                    actor,
                    exec_context,
                    who.participant_id,
                    crate::support::AsyncCancelPhase::Effect,
                    result.effect.clone(),
                    |actor_ref| { adapter.dispatch_effect(actor_ref, &request) }
                );
                notification = finish_dispatch_outcome(
                    actor,
                    &who,
                    &exec_context,
                    saga_input,
                    result,
                    dispatched,
                    &mut emit,
                );
            }
            (exec_context, notification, false)
        }
        Prepared::Compensation {
            context,
            exec_context,
            saga_input,
            data,
        } => {
            let result = run_guarded_async!(
                actor,
                exec_context,
                who.participant_id,
                crate::support::AsyncCancelPhase::Compensation,
                None,
                |actor_ref| { adapter.compensate_step(actor_ref, &context, &data) }
            );
            let notification = finish_compensation_outcome(
                actor,
                &who,
                &exec_context,
                saga_input,
                data,
                result,
                &mut emit,
            );
            (exec_context, notification, false)
        }
        Prepared::Notify {
            context,
            notification,
            terminal,
        } => (context, notification, terminal),
        Prepared::Ignore => return false,
    };
    dispatch_notification(actor, adapter, &context, notification);
    terminal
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

/// Single-read, single-analysis durable admission. Invokes `on_admitted` with the
/// loaded run entries and their zero-clone [`JournalAnalysis`], or returns `None`
/// when the event must be ignored/refused (quarantining on storage failure, legacy
/// history, or `QuarantinedReuse` of a run that already has durable rows).
fn admit_event<A, F, R>(
    actor: &mut A,
    event: SagaChoreographyEvent,
    who: &Who,
    dependencies: &DependencySpec,
    emit: &mut F,
    on_admitted: impl FnOnce(
        &mut A,
        SagaChoreographyEvent,
        &[JournalEntry],
        &JournalAnalysis<'_>,
        &mut F,
    ) -> R,
) -> Option<R>
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let context = event.context();
    // PB-10: Never admit a newer run over an unpersisted volatile quarantine fence.
    // Retry persisting the old fence first; whether persistence succeeds or fails,
    // keep the fence latched and refuse/quarantine the incoming event.
    if actor
        .saga_support()
        .has_unpersisted_quarantine_for_type(&context.saga_type, context.saga_id)
    {
        let retry_res = actor
            .saga_support_mut()
            .retry_unpersisted_quarantine_fence(&context.saga_type, context.saga_id);
        let reason = match retry_res {
            Ok(_) => "participant admission refused: prior unpersisted quarantine fence enforced",
            Err(_) => {
                "participant admission refused: prior quarantine fence remains unpersisted (store unavailable)"
            }
        };
        tracing::warn!(
            target: "core::saga",
            event = "saga_participant_unpersisted_quarantine_blocked",
            saga_id = context.saga_id.get(),
            saga_type = %context.saga_type,
            event_type = event.event_type(),
            reason
        );
        if !event.is_terminal() || matches!(event, SagaChoreographyEvent::SagaFailed { .. }) {
            quarantine_run(
                actor,
                who,
                context,
                None,
                None,
                reason.into(),
                actor.now_millis(),
                emit,
            );
        }
        return None;
    }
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
                None,
                None,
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
                    None,
                    None,
                    format!("participant admission failed: {error}").into(),
                    actor.now_millis(),
                    emit,
                );
            }
            return None;
        }
    };
    let mut analysis = analyze_entries(&entries, Some(context));
    let admission = analysis.inspect_admission(context);
    let already_has_run_record = analysis.contains(context);
    let seen_has_step = analysis
        .completed_dependencies
        .contains(context.step_name.as_ref());

    match admission {
        ParticipantAdmission::Admitted => {}
        ParticipantAdmission::TerminalReplay { .. }
            if matches!(event, SagaChoreographyEvent::SagaQuarantined { .. }) =>
        {
            return Some(on_admitted(actor, event, &entries, &analysis, emit));
        }
        ParticipantAdmission::TerminalReplay { .. } | ParticipantAdmission::StaleRun { .. } => {
            return None;
        }
        other => {
            tracing::warn!(
                target: "core::saga",
                event = "saga_participant_event_refused",
                saga_id = context.saga_id.get(),
                event_type = event.event_type(),
                admission = ?other
            );
            let quarantine_existing_reuse =
                matches!(other, ParticipantAdmission::QuarantinedReuse { .. })
                    && already_has_run_record;
            if quarantine_existing_reuse
                || (matches!(other, ParticipantAdmission::LegacyHistory) && !event.is_terminal())
            {
                quarantine_run(
                    actor,
                    who,
                    context,
                    Some(&entries),
                    Some(&analysis),
                    format!("participant admission refused: {other:?}").into(),
                    actor.now_millis(),
                    emit,
                );
            }
            return None;
        }
    }
    if event.is_terminal() {
        return Some(on_admitted(actor, event, &entries, &analysis, emit));
    }
    // Persist a relevant AllOf input (and run record if absent) in one batch.
    if matches!(event, SagaChoreographyEvent::StepCompleted { .. })
        && matches!(dependencies, DependencySpec::AllOf(steps)
            if steps.contains(&context.step_name.as_ref()))
    {
        let mut batch = Vec::new();
        let now = actor.now_millis();
        if !already_has_run_record {
            batch.push(ParticipantEvent::ParticipantRunRecorded {
                saga_type: context.saga_type.clone(),
                saga_started_at_millis: context.saga_started_at_millis,
                recorded_at_millis: now,
            });
        }
        if !seen_has_step {
            batch.push(ParticipantEvent::ParticipantDependencyCompletedRecorded {
                context: context.clone(),
                recorded_at_millis: now,
            });
        }
        if !batch.is_empty() {
            let sequences = match actor
                .saga_store()
                .append_batch_for_run(context, batch.clone())
            {
                Ok(sequences) => sequences,
                Err(error) => {
                    quarantine_run(
                        actor,
                        who,
                        context,
                        Some(&entries),
                        Some(&analysis),
                        format!("dependency observation unavailable; step not run: {error}").into(),
                        now,
                        emit,
                    );
                    return None;
                }
            };
            drop(analysis);
            for (ev, seq) in batch.into_iter().zip(sequences) {
                entries.push(JournalEntry {
                    sequence: seq,
                    recorded_at_millis: now,
                    event: ev,
                });
            }
            analysis = analyze_entries(&entries, Some(event.context()));
        }
    }
    reset_in_memory_run_if_changed(actor, event.context());
    Some(on_admitted(actor, event, &entries, &analysis, emit))
}

/// Per-run in-memory dependency/state tracking must never leak across runs that
/// reuse a `(saga_type, saga_id)` scope.
pub(crate) fn reset_in_memory_run_if_changed<A>(actor: &mut A, context: &SagaContext)
where
    A: SagaStateExt,
{
    if actor
        .saga_support()
        .has_unpersisted_quarantine_for_type(&context.saga_type, context.saga_id)
    {
        // PB-10: Never silently wipe a volatile quarantine fence that failed durable persistence.
        return;
    }
    if actor
        .saga_support()
        .run_started_at_for_type(&context.saga_type, context.saga_id)
        != Some(context.saga_started_at_millis)
    {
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
    analysis: &JournalAnalysis<'_>,
    event: &SagaChoreographyEvent,
) -> Option<ParticipantTerminalKind>
where
    A: SagaStateExt,
{
    match retain_terminal_event_from_analysis_strict(actor, analysis, event) {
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
    entries: &[JournalEntry],
    analysis: &JournalAnalysis<'_>,
    event: &SagaChoreographyEvent,
    who: &Who,
    now: u64,
    emit: &mut F,
) -> FailedResolution
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let context = event.context();
    if !analysis.evidence.failure_requires_quarantine() {
        return match retain_terminal_with_outcome(actor, analysis, event) {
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
    quarantine_run(
        actor,
        who,
        context,
        Some(entries),
        Some(analysis),
        reason.clone(),
        now,
        emit,
    );
    FailedResolution::Escalated(reason)
}

fn forward_already_confirmed_from_evidence(evidence: &BorrowedRunEvidence<'_>) -> bool {
    evidence.forward_outcome.is_some()
        && !evidence.undo_intent_open
        && !evidence.needs_reconciliation
        && !evidence.quarantined
}

/// Decides whether this completed dependency completes the participant's trigger.
fn dependency_ready<A>(
    actor: &mut A,
    analysis: &JournalAnalysis<'_>,
    completed: &SagaContext,
    dependency_spec: &DependencySpec,
) -> bool
where
    A: SagaStateExt,
{
    let completed_step = completed.step_name.as_ref();
    let support = actor.saga_support_mut();
    match dependency_spec {
        DependencySpec::OnSagaStart => false,
        DependencySpec::After(step) => {
            if completed_step != *step {
                return false;
            }
            let run = support.ensure_run_state(&completed.saga_type, completed.saga_id);
            let first = !run.dependency_fired;
            run.dependency_fired = true;
            if first {
                support.track_orphan_candidate(&completed.saga_type, completed.saga_id);
            }
            first
        }
        DependencySpec::AnyOf(steps) => {
            if !steps.contains(&completed_step) {
                return false;
            }
            let run = support.ensure_run_state(&completed.saga_type, completed.saga_id);
            let first = !run.dependency_fired;
            run.dependency_fired = true;
            if first {
                support.track_orphan_candidate(&completed.saga_type, completed.saga_id);
            }
            first
        }
        DependencySpec::AllOf(steps) => {
            if !steps.contains(&completed_step) {
                return false;
            }
            let ready = {
                let run = support.ensure_run_state(&completed.saga_type, completed.saga_id);
                run.dependency_completions
                    .extend(analysis.completed_dependencies.iter().copied().map(Box::from));
                run.dependency_completions.insert(completed_step.into());
                if !steps
                    .iter()
                    .all(|step| run.dependency_completions.contains(*step))
                {
                    false
                } else {
                    let first = !run.dependency_fired;
                    run.dependency_fired = true;
                    first
                }
            };
            support.track_orphan_candidate(&completed.saga_type, completed.saga_id);
            ready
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
    exec_context: &SagaContext,
    entries: &[JournalEntry],
    analysis: &JournalAnalysis<'_>,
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
    let clean_rejection = analysis.evidence.forward_failed_cleanly
        && !analysis.evidence.forward_intent_open
        && !analysis.evidence.accepted_forward_pending
        && !analysis.evidence.forward_result_recorded
        && analysis.evidence.forward_outcome.is_none()
        && !analysis.evidence.needs_reconciliation
        && !analysis.evidence.quarantined;
    if forward_already_confirmed_from_evidence(&analysis.evidence)
        || analysis.evidence.accepted_forward_pending
        || clean_rejection
    {
        return false;
    }
    if analysis.target_forward_execution_recorded {
        quarantine_run(
            actor,
            who,
            exec_context,
            Some(entries),
            Some(analysis),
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
                exec_context,
                Some(entries),
                Some(analysis),
                format!("step intent persistence failed; effect not run: {error}").into(),
                now,
                emit,
            );
            return false;
        }
    }

    let state = SagaParticipantState::new(
        exec_context.saga_id,
        exec_context.saga_type.clone(),
        who.step.clone(),
        exec_context.correlation_id,
        exec_context.trace_id,
        exec_context.initiator_peer_id,
        exec_context.saga_started_at_millis,
    )
    .trigger("dependency_satisfied", now)
    .start_execution(now);
    actor
        .saga_support_mut()
        .ensure_run_state(&exec_context.saga_type, exec_context.saga_id)
        .state = Some(SagaStateEntry::Executing(state));
    let started = SagaChoreographyEvent::StepStarted {
        context: exec_context.clone(),
    };
    if let Err(reason) = start(actor, started.clone()) {
        quarantine_run(actor, who, exec_context, None, None, reason, now, emit);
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
    exec_context: &SagaContext,
    saga_input: Vec<u8>,
    accepted: AcceptedOutput,
    now: u64,
    emit: &mut F,
) -> Notification
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    match crate::durability::accept_started_workflow_step(
        actor,
        exec_context.clone(),
        who.participant_id.clone(),
        accepted.execution_id,
        accepted.policy,
        saga_input,
        accepted.compensation_data,
    ) {
        Ok(event) => {
            emit(event);
            Notification::None
        }
        Err(error) => {
            let reason: Box<str> = format!("accepted step persistence failed: {error:?}").into();
            quarantine_run(
                actor,
                who,
                exec_context,
                None,
                None,
                reason.clone(),
                now,
                emit,
            );
            Notification::Quarantined(reason)
        }
    }
}

/// Durably records the step result before a declared effect dispatch.
/// Volatile state remains `Executing` until `finish_step` commits tag-15 proof.
fn persist_result<A, F>(
    actor: &mut A,
    who: &Who,
    exec_context: &SagaContext,
    result: &StepResult,
    now: u64,
    emit: &mut F,
) -> Result<(), Box<str>>
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    match actor.record_event_for_run_strict(
        exec_context,
        ParticipantEvent::StepExecutionCompleted {
            output: result.output.clone(),
            compensation_data: result.compensation_data.clone(),
            completed_at_millis: now,
        },
    ) {
        Ok(()) => Ok(()),
        Err(error) => {
            let reason: Box<str> = format!("step result persistence failed: {error}").into();
            retain_step_reconciliation_evidence(
                actor,
                exec_context,
                &result.output,
                &result.compensation_data,
                result.effect.as_deref(),
                result.receipt.as_deref(),
                &reason,
                "saga_reconciliation_evidence_failed",
            );
            quarantine_run(
                actor,
                who,
                exec_context,
                None,
                None,
                reason.clone(),
                now,
                emit,
            );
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
/// and only then transitions volatile state to `Completed` and publishes `StepCompleted`.
fn finish_step<A, F>(
    actor: &mut A,
    who: &Who,
    exec_context: &SagaContext,
    saga_input: Vec<u8>,
    result: StepResult,
    now: u64,
    emit: &mut F,
) -> Result<(), Box<str>>
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let mut ctx = exec_context.clone();
    ctx.event_timestamp_millis = now;
    let outcome = ParticipantForwardOutcome {
        context: ctx,
        output: result.output,
        saga_input,
        compensation_data: result.compensation_data,
        effect: result.effect,
        receipt: result.receipt,
        recorded_at_millis: now,
    };
    if let Err(error) = actor.record_forward_outcome_strict(&outcome) {
        let reason: Box<str> = format!("forward outcome persistence failed: {error}").into();
        retain_step_reconciliation_evidence(
            actor,
            &outcome.context,
            &outcome.output,
            &outcome.compensation_data,
            outcome.effect.as_deref(),
            outcome.receipt.as_deref(),
            &reason,
            "saga_reconciliation_evidence_failed",
        );
        quarantine_run(
            actor,
            who,
            exec_context,
            None,
            None,
            reason.clone(),
            now,
            emit,
        );
        return Err(reason);
    }
    let support = actor.saga_support_mut();
    let run = support.ensure_run_state(&exec_context.saga_type, exec_context.saga_id);
    if let Some(SagaStateEntry::Executing(state)) = run.state.take() {
        run.state = Some(SagaStateEntry::Completed(state.complete(
            outcome.output.clone(),
            outcome.compensation_data.clone(),
            now,
        )));
    }
    support.track_completed_candidate(&exec_context.saga_type, exec_context.saga_id);
    emit(outcome.completion_event());
    Ok(())
}

/// Builds an idempotent quarantine journal batch for `context` from a pre-computed
/// [`JournalAnalysis`], reopening a `ParticipantRunRecorded` header whenever the target
/// run lacks one or is no longer the latest open run. Refuses to overwrite an already-durable
/// `ParticipantTerminalKind::Completed` tombstone.
pub(crate) fn build_quarantine_batch_from_analysis(
    analysis: Option<&JournalAnalysis<'_>>,
    context: &SagaContext,
    reason: &str,
    at_millis: u64,
    include_terminal_tombstone: bool,
) -> Vec<ParticipantEvent> {
    let (has_run_record, already_quarantined, tombstone_is_quarantined, tombstone_is_completed) =
        match analysis {
            Some(analysis) => {
                let tombstone = analysis.tombstone_of(context).map(|(k, _)| k);
                let q = analysis.evidence.quarantined
                    || tombstone == Some(ParticipantTerminalKind::Quarantined);
                let is_latest_open_run = analysis.runs.last().is_some_and(|r| {
                    r.saga_type == context.saga_type.as_ref()
                        && r.started_at == context.saga_started_at_millis
                        && r.terminal_tombstone.is_none()
                });
                (
                    analysis.target_has_run_record && is_latest_open_run,
                    q,
                    tombstone == Some(ParticipantTerminalKind::Quarantined),
                    tombstone == Some(ParticipantTerminalKind::Completed),
                )
            }
            None => (false, false, false, false),
        };

    if tombstone_is_completed {
        return Vec::new();
    }

    let mut batch = Vec::new();
    if !already_quarantined {
        if !has_run_record {
            batch.push(ParticipantEvent::ParticipantRunRecorded {
                saga_type: context.saga_type.clone(),
                saga_started_at_millis: context.saga_started_at_millis,
                recorded_at_millis: at_millis,
            });
        }
        batch.push(ParticipantEvent::Quarantined {
            reason: reason.into(),
            quarantined_at_millis: at_millis,
        });
    }
    if include_terminal_tombstone && !tombstone_is_quarantined {
        batch.push(ParticipantEvent::ParticipantTerminalRecorded {
            saga_type: context.saga_type.clone(),
            saga_started_at_millis: context.saga_started_at_millis,
            outcome: ParticipantTerminalKind::Quarantined,
            reason: reason.into(),
            recorded_at_millis: at_millis,
        });
    }
    batch
}

pub(crate) fn build_quarantine_batch_from_entries(
    entries: Option<&[JournalEntry]>,
    context: &SagaContext,
    reason: &str,
    at_millis: u64,
    include_terminal_tombstone: bool,
) -> Vec<ParticipantEvent> {
    let analysis = entries.map(|entries| analyze_entries(entries, Some(context)));
    build_quarantine_batch_from_analysis(
        analysis.as_ref(),
        context,
        reason,
        at_millis,
        include_terminal_tombstone,
    )
}

/// Evidence-preserving quarantine delegating persist-and-latch to
/// [`crate::SagaParticipantSupport::quarantine_support_run`], then emitting `SagaQuarantined`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn quarantine_run<A, F>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    loaded_entries: Option<&[JournalEntry]>,
    loaded_analysis: Option<&JournalAnalysis<'_>>,
    reason: Box<str>,
    now: u64,
    emit: &mut F,
) where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let _ = actor.saga_support_mut().quarantine_support_run(
        context,
        &reason,
        now,
        QuarantinePersistOptions {
            loaded_entries,
            loaded_analysis,
            include_terminal_tombstone: true,
            resolved_execution_id: None,
            strict_persistence: false,
            log_event_prefix: "saga_quarantine",
        },
    );

    emit(SagaChoreographyEvent::SagaQuarantined {
        context: context.clone(),
        reason,
        step: who.step.clone(),
        participant_id: who.participant_id.clone(),
    });
}

/// Fail-closed quarantine helper for detached-bus runtime ingress.
pub(crate) fn quarantine_run_local_no_bus<A>(
    actor: &mut A,
    who: &Who,
    trigger_context: &SagaContext,
    reason: Box<str>,
    on_invalid: &mut dyn FnMut(&SagaChoreographyEvent),
) where
    A: SagaStateExt,
{
    let exec_context = trigger_context.next_step(who.step.clone());
    let now = actor.now_millis();
    let mut emitted = Vec::new();
    quarantine_run(
        actor,
        who,
        &exec_context,
        None,
        None,
        reason,
        now,
        &mut |ev| emitted.push(ev),
    );
    for ev in emitted {
        on_invalid(&ev);
    }
}

fn commit_step_result<A: SagaStateExt, F: FnMut(SagaChoreographyEvent)>(
    actor: &mut A,
    who: &Who,
    exec_context: &SagaContext,
    saga_input: Vec<u8>,
    output: Result<StepOutput, StepError>,
    now: u64,
    emit: &mut F,
) -> (Option<StepResult>, Notification) {
    let output = match output {
        Ok(output) => output,
        Err(error) => {
            let notification = fail_step(actor, who, exec_context, error, now, emit);
            return (None, notification);
        }
    };
    let result = match split_output(output) {
        Ok(result) => result,
        Err(accepted) => {
            let notification =
                accept_step(actor, who, exec_context, saga_input, accepted, now, emit);
            return (None, notification);
        }
    };
    if result.effect.is_none() {
        let notification =
            match finish_step(actor, who, exec_context, saga_input, result, now, emit) {
                Ok(()) => Notification::None,
                Err(reason) => Notification::Quarantined(reason),
            };
        return (None, notification);
    }
    match persist_result(actor, who, exec_context, &result, now, emit) {
        Ok(()) => (Some(result), Notification::None),
        Err(reason) => (None, Notification::Quarantined(reason)),
    }
}

fn commit_dispatch_result<A: SagaStateExt, F: FnMut(SagaChoreographyEvent)>(
    actor: &mut A,
    who: &Who,
    exec_context: &SagaContext,
    completion: (Vec<u8>, StepResult),
    dispatched: Result<EffectDispatchOutcome, EffectDispatchError>,
    now: u64,
    emit: &mut F,
) -> Notification {
    let (saga_input, mut result) = completion;
    match dispatched {
        Ok(outcome) => {
            result.receipt = Some(log_dispatch_receipt(
                exec_context,
                result.effect.as_deref().unwrap_or_default(),
                outcome,
            ))
        }
        Err(error) => {
            let reason = dispatch_failure_reason(&error);
            retain_step_reconciliation_evidence(
                actor,
                exec_context,
                &result.output,
                &result.compensation_data,
                result.effect.as_deref(),
                result.receipt.as_deref(),
                &reason,
                "saga_reconciliation_evidence_failed",
            );
            quarantine_run(
                actor,
                who,
                exec_context,
                None,
                None,
                reason.clone(),
                now,
                emit,
            );
            return Notification::Quarantined(reason);
        }
    }
    match finish_step(actor, who, exec_context, saga_input, result, now, emit) {
        Ok(()) => Notification::None,
        Err(reason) => Notification::Quarantined(reason),
    }
}

fn commit_compensation_result<A: SagaStateExt, F: FnMut(SagaChoreographyEvent)>(
    actor: &mut A,
    who: &Who,
    exec_context: &SagaContext,
    payload: (Vec<u8>, Vec<u8>),
    result: Result<CompensationOutput, CompensationError>,
    now: u64,
    emit: &mut F,
) -> Notification {
    let (saga_input, data) = payload;
    match result {
        Ok(CompensationOutput::Completed) => {
            match complete_compensation(actor, who, exec_context, now, emit) {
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
                exec_context.clone(),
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
                Err(error) => fail_compensation(
                    actor,
                    who,
                    exec_context,
                    CompensationError::Ambiguous {
                        reason: format!("accepted compensation persistence failed: {error:?}")
                            .into(),
                    },
                    now,
                    emit,
                ),
            }
        }
        Err(error) => fail_compensation(actor, who, exec_context, error, now, emit),
    }
}

/// Fail a step durably; if persistence fails, quarantine instead of emitting unbacked `StepFailed`.
fn fail_step<A, F>(
    actor: &mut A,
    who: &Who,
    exec_context: &SagaContext,
    error: StepError,
    now: u64,
    emit: &mut F,
) -> Notification
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let (reason, requires_comp) = match error {
        StepError::Terminal { reason } => (reason, false),
        StepError::RequireCompensation { reason } => (reason, true),
    };

    if let Err(store_error) = actor.record_event_for_run_strict(
        exec_context,
        ParticipantEvent::StepExecutionFailed {
            error: reason.clone(),
            requires_compensation: requires_comp,
            failed_at_millis: now,
        },
    ) {
        let q_reason: Box<str> = format!("step failure persistence failed: {store_error}").into();
        quarantine_run(
            actor,
            who,
            exec_context,
            None,
            None,
            q_reason.clone(),
            now,
            emit,
        );
        return Notification::Quarantined(q_reason);
    }

    if let Some(run) = actor
        .saga_support_mut()
        .run_state_mut(&exec_context.saga_type, exec_context.saga_id)
        && let Some(SagaStateEntry::Executing(state)) = run.state.take()
    {
        run.state = Some(SagaStateEntry::Failed(state.fail(
            reason.clone(),
            requires_comp,
            now,
        )));
    }

    let mut ctx = exec_context.clone();
    ctx.event_timestamp_millis = now;
    emit(SagaChoreographyEvent::StepFailed {
        context: ctx,
        participant_id: who.participant_id.clone(),
        error_code: None,
        error: reason,
        requires_compensation: requires_comp,
    });
    Notification::None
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

/// Unified durable undo classifier shared by live compensation and cold recovery.
enum UndoClassification<'a> {
    Quarantined,
    AlreadyUndone,
    NoEffect,
    Unsafe(&'static str),
    Confirmed(&'a ParticipantForwardOutcome),
    Nothing,
}

fn classify_undo_evidence<'a>(evidence: &BorrowedRunEvidence<'a>) -> UndoClassification<'a> {
    if evidence.quarantined {
        return UndoClassification::Quarantined;
    }
    if evidence.undo_completed && !evidence.needs_reconciliation && !evidence.undo_intent_open {
        return UndoClassification::AlreadyUndone;
    }
    if crate::durability::no_effect_rejection_proven_borrowed(evidence) {
        return UndoClassification::NoEffect;
    }
    if evidence.needs_reconciliation {
        return UndoClassification::Unsafe(
            "undo requested but the run has unreconciled or late forward evidence",
        );
    }
    if evidence.undo_intent_open {
        return UndoClassification::Unsafe(
            "undo intent has no durable completion; its effect is uncertain",
        );
    }
    if evidence.forward_intent_open
        || evidence.accepted_forward_pending
        || (evidence.forward_result_recorded && evidence.forward_outcome.is_none())
    {
        return UndoClassification::Unsafe(
            "undo requested but forward work is unconfirmed; reconciliation required",
        );
    }
    let Some(outcome) = evidence.forward_outcome else {
        return UndoClassification::Nothing;
    };
    if outcome.effect.is_some() && outcome.compensation_data.is_empty() {
        return UndoClassification::Unsafe(
            "undo requested for irreversible declared effect with no compensation data",
        );
    }
    UndoClassification::Confirmed(outcome)
}

fn resend_compensation_ack<F>(exec_context: &SagaContext, emit: &mut F)
where
    F: FnMut(SagaChoreographyEvent),
{
    emit(SagaChoreographyEvent::CompensationCompleted {
        context: exec_context.clone(),
    });
}

fn compensatable_accepted_step_pair<S: ParticipantStore>(
    support: &crate::SagaParticipantSupport<S>,
    evidence: &BorrowedRunEvidence<'_>,
    context: &SagaContext,
) -> Option<(Vec<u8>, Vec<u8>)> {
    let volatile_state = support.saga_state_for_type(&context.saga_type, context.saga_id);
    if !evidence.quarantined
        && !evidence.needs_reconciliation
        && !evidence.undo_intent_open
        && !evidence.forward_intent_open
        && !(evidence.forward_result_recorded && evidence.forward_outcome.is_none())
        && evidence.accepted_forward_pending
        && matches!(volatile_state, Some(SagaStateEntry::Executing(_)))
    {
        support
            .accepted_step_for_type(&context.saga_type, context.saga_id)
            .filter(|accepted| !accepted.compensation_data.is_empty())
            .map(|accepted| {
                (
                    accepted.saga_input.clone(),
                    accepted.compensation_data.clone(),
                )
            })
    } else {
        None
    }
}

fn record_already_undone_state<A: SagaStateExt>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    evidence: &BorrowedRunEvidence<'_>,
    now: u64,
) {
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
        evidence.output.to_vec(),
        evidence.compensation_data.to_vec(),
        now,
    )
    .start_compensation(now)
    .complete_compensation(now);
    actor
        .saga_support_mut()
        .ensure_run_state(&context.saga_type, context.saga_id)
        .state = Some(SagaStateEntry::Compensated(state));
}

#[allow(clippy::too_many_arguments)]
fn persist_comp_request_and_reload<A: SagaStateExt, F: FnMut(SagaChoreographyEvent)>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    exec_context: &SagaContext,
    request_event: ParticipantEvent,
    now: u64,
    emit: &mut F,
) -> Result<Vec<JournalEntry>, CompensationStart> {
    if let Err(error) = actor.record_event_for_run_strict(context, request_event) {
        let reason: Box<str> = format!("compensation request persistence failed: {error:?}").into();
        quarantine_run(
            actor,
            who,
            exec_context,
            None,
            None,
            reason.clone(),
            now,
            emit,
        );
        return Err(CompensationStart::Quarantined(reason));
    }
    actor
        .saga_store()
        .read_for_saga_type(&context.saga_type, context.saga_id)
        .map_err(|error| {
            let reason: Box<str> =
                format!("undo evidence unavailable before local cache use: {error}").into();
            quarantine_run(
                actor,
                who,
                exec_context,
                None,
                None,
                reason.clone(),
                now,
                emit,
            );
            CompensationStart::Quarantined(reason)
        })
}

#[allow(clippy::too_many_arguments)]
fn start_compensation<A, F>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    exec_context: &SagaContext,
    analysis: &JournalAnalysis<'_>,
    request: CompensationRequest,
    now: u64,
    emit: &mut F,
) -> CompensationStart
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let evidence = &analysis.evidence;
    let volatile_state = actor
        .saga_support()
        .saga_state_for_type(&context.saga_type, context.saga_id);
    if matches!(
        volatile_state,
        Some(SagaStateEntry::Compensating(_) | SagaStateEntry::Quarantined(_))
    ) || evidence.quarantined
    {
        return CompensationStart::Skip;
    }

    let has_volatile_cache = matches!(
        volatile_state,
        Some(SagaStateEntry::Completed(_) | SagaStateEntry::Executing(_))
    );
    if matches!(
        classify_undo_evidence(evidence),
        UndoClassification::AlreadyUndone
    ) {
        record_already_undone_state(actor, who, context, evidence, now);
        return CompensationStart::Acknowledge;
    }

    let duplicate_open_request =
        evidence.undo_intent_open && analysis.latest_target_comp_request_head == Some(&*who.step);
    let request_event = ParticipantEvent::CompensationRequestRecorded {
        context: context.clone(),
        failed_step: request.failed_step,
        reason: request.reason,
        failure: request.failure,
        steps_to_compensate: request.steps_to_compensate,
        requested_at_millis: now,
    };
    let started_event = ParticipantEvent::CompensationStarted {
        attempt: 1,
        started_at_millis: now,
    };

    // Fast path (PERF-01): when volatile state is Completed/Executing and the request is
    // not yet recorded, atomically commit `[CompensationRequestRecorded, CompensationStarted]`
    // in one write_txn / fsync iff no concurrent store handle modified this run since our
    // initial read. Falls back to strict persist-request -> re-read -> re-analyze on conflict
    // or for custom stores using the default `Ok(None)` fallback.
    let mut request_already_recorded = duplicate_open_request;
    let mut already_committed_batch = false;
    let post_entries;
    let post_analysis;
    let effective_evidence = if has_volatile_cache && !request_already_recorded {
        let optimistically_runnable =
            compensatable_accepted_step_pair(actor.saga_support(), evidence, context).is_some()
                || matches!(
                    classify_undo_evidence(evidence),
                    UndoClassification::Confirmed(_)
                );
        if optimistically_runnable {
            match actor.saga_store().append_batch_for_run_if_unchanged(
                context,
                analysis.target_last_seq,
                vec![request_event.clone(), started_event.clone()],
            ) {
                Ok(Some(_)) => {
                    request_already_recorded = true;
                    already_committed_batch = true;
                    evidence
                }
                Ok(None) => {
                    post_entries = match persist_comp_request_and_reload(
                        actor,
                        who,
                        context,
                        exec_context,
                        request_event.clone(),
                        now,
                        emit,
                    ) {
                        Ok(entries) => entries,
                        Err(ret) => return ret,
                    };
                    request_already_recorded = true;
                    post_analysis = analyze_entries(&post_entries, Some(context));
                    &post_analysis.evidence
                }
                Err(error) => {
                    let reason: Box<str> =
                        format!("compensation intent persistence failed: {error:?}").into();
                    quarantine_run(
                        actor,
                        who,
                        exec_context,
                        None,
                        None,
                        reason.clone(),
                        now,
                        emit,
                    );
                    return CompensationStart::Quarantined(reason);
                }
            }
        } else {
            post_entries = match persist_comp_request_and_reload(
                actor,
                who,
                context,
                exec_context,
                request_event.clone(),
                now,
                emit,
            ) {
                Ok(entries) => entries,
                Err(ret) => return ret,
            };
            request_already_recorded = true;
            post_analysis = analyze_entries(&post_entries, Some(context));
            &post_analysis.evidence
        }
    } else {
        evidence
    };

    let (saga_input, compensation_data) = if let Some(pair) =
        compensatable_accepted_step_pair(actor.saga_support(), effective_evidence, context)
    {
        pair
    } else {
        match classify_undo_evidence(effective_evidence) {
            UndoClassification::Quarantined => return CompensationStart::Skip,
            UndoClassification::AlreadyUndone => {
                record_already_undone_state(actor, who, context, effective_evidence, now);
                return CompensationStart::Acknowledge;
            }
            UndoClassification::NoEffect => {
                if !request_already_recorded
                    && let Err(error) = actor.record_event_for_run_strict(context, request_event)
                {
                    let reason: Box<str> =
                        format!("compensation request persistence failed: {error:?}").into();
                    quarantine_run(
                        actor,
                        who,
                        exec_context,
                        None,
                        None,
                        reason.clone(),
                        now,
                        emit,
                    );
                    return CompensationStart::Quarantined(reason);
                }
                if let Some(accepted) = actor
                    .saga_support_mut()
                    .clear_accepted_step(&context.saga_type, context.saga_id)
                {
                    actor
                        .saga_support_mut()
                        .ensure_run_state(&context.saga_type, context.saga_id)
                        .resolved_steps
                        .insert(accepted.execution_id);
                }
                return CompensationStart::NoEffect;
            }
            UndoClassification::Unsafe(msg) => {
                if !request_already_recorded
                    && let Err(error) = actor.record_event_for_run_strict(context, request_event)
                {
                    let reason: Box<str> =
                        format!("compensation request persistence failed: {error:?}").into();
                    quarantine_run(
                        actor,
                        who,
                        exec_context,
                        None,
                        None,
                        reason.clone(),
                        now,
                        emit,
                    );
                    return CompensationStart::Quarantined(reason);
                }
                let reason: Box<str> = msg.into();
                quarantine_run(
                    actor,
                    who,
                    exec_context,
                    None,
                    None,
                    reason.clone(),
                    now,
                    emit,
                );
                return CompensationStart::Quarantined(reason);
            }
            UndoClassification::Confirmed(outcome) => {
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
                let run = actor
                    .saga_support_mut()
                    .ensure_run_state(&context.saga_type, context.saga_id);
                if run.state.is_none() {
                    run.state = Some(SagaStateEntry::Completed(completed));
                }
                (
                    outcome.saga_input.clone(),
                    outcome.compensation_data.clone(),
                )
            }
            UndoClassification::Nothing => {
                if has_volatile_cache {
                    let reason: Box<str> =
                        "volatile state disagreed with durable journal during compensation; reconciliation required"
                            .into();
                    quarantine_run(
                        actor,
                        who,
                        exec_context,
                        None,
                        None,
                        reason.clone(),
                        now,
                        emit,
                    );
                    return CompensationStart::Quarantined(reason);
                }
                return CompensationStart::Skip;
            }
        }
    };

    // Ensure volatile state can transition to Compensating before writing CompensationStarted
    // so we never leave an orphan CompensationStarted intent in the journal.
    if !matches!(
        actor
            .saga_support()
            .saga_state_for_type(&context.saga_type, context.saga_id),
        Some(SagaStateEntry::Completed(_) | SagaStateEntry::Executing(_))
    ) {
        return CompensationStart::Skip;
    }

    if !already_committed_batch {
        let persist_res = if !request_already_recorded {
            actor.record_batch_for_run_strict(context, vec![request_event, started_event])
        } else {
            actor.record_event_for_run_strict(context, started_event)
        };
        if let Err(error) = persist_res {
            let reason: Box<str> =
                format!("compensation intent persistence failed: {error:?}").into();
            quarantine_run(
                actor,
                who,
                exec_context,
                None,
                None,
                reason.clone(),
                now,
                emit,
            );
            return CompensationStart::Quarantined(reason);
        }
    }

    let run = actor
        .saga_support_mut()
        .ensure_run_state(&context.saga_type, context.saga_id);
    let compensating = match run.state.take() {
        Some(SagaStateEntry::Completed(state)) => state.start_compensation(now),
        Some(SagaStateEntry::Executing(state)) => state.start_compensation(now),
        Some(other) => {
            run.state = Some(other);
            return CompensationStart::Skip;
        }
        None => return CompensationStart::Skip,
    };
    run.state = Some(SagaStateEntry::Compensating(compensating));
    if let Some(accepted) = actor
        .saga_support_mut()
        .clear_accepted_step(&context.saga_type, context.saga_id)
    {
        actor
            .saga_support_mut()
            .ensure_run_state(&context.saga_type, context.saga_id)
            .resolved_steps
            .insert(accepted.execution_id);
    }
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
    exec_context: &SagaContext,
    now: u64,
    emit: &mut F,
) -> Result<(), Box<str>>
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    if let Err(error) = actor.record_event_for_run_strict(
        context,
        ParticipantEvent::CompensationCompleted {
            completed_at_millis: now,
        },
    ) {
        let reason: Box<str> =
            format!("no-effect compensation proof persistence failed: {error:?}").into();
        quarantine_run(
            actor,
            who,
            exec_context,
            None,
            None,
            reason.clone(),
            now,
            emit,
        );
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
        .saga_support_mut()
        .ensure_run_state(&context.saga_type, context.saga_id)
        .state = Some(SagaStateEntry::Compensated(state));
    resend_compensation_ack(exec_context, emit);
    Ok(())
}

/// Records and publishes compensation completion only after the result is durable.
fn complete_compensation<A, F>(
    actor: &mut A,
    who: &Who,
    exec_context: &SagaContext,
    now: u64,
    emit: &mut F,
) -> Result<(), Box<str>>
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    if let Err(error) = actor.record_event_for_run_strict(
        exec_context,
        ParticipantEvent::CompensationCompleted {
            completed_at_millis: now,
        },
    ) {
        let reason: Box<str> = format!("compensation result persistence failed: {error:?}").into();
        quarantine_run(
            actor,
            who,
            exec_context,
            None,
            None,
            reason.clone(),
            now,
            emit,
        );
        return Err(reason);
    }
    if let Some(run) = actor
        .saga_support_mut()
        .run_state_mut(&exec_context.saga_type, exec_context.saga_id)
        && let Some(SagaStateEntry::Compensating(state)) = run.state.take()
    {
        run.state = Some(SagaStateEntry::Compensated(
            state.complete_compensation(now),
        ));
    }
    let mut ctx = exec_context.clone();
    ctx.event_timestamp_millis = now;
    emit(SagaChoreographyEvent::CompensationCompleted { context: ctx });
    Ok(())
}

/// Fail compensation. Ambiguous failures quarantine with retained evidence and a
/// durable tombstone; persistence failure quarantines instead of emitting unbacked failure.
fn fail_compensation<A, F>(
    actor: &mut A,
    who: &Who,
    exec_context: &SagaContext,
    error: CompensationError,
    now: u64,
    emit: &mut F,
) -> Notification
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let (reason, is_ambiguous) = match error {
        CompensationError::Ambiguous { reason } => (reason, true),
        CompensationError::Terminal { reason } => (reason, false),
    };

    let mut ctx = exec_context.clone();
    ctx.event_timestamp_millis = now;

    if is_ambiguous {
        if let Err(store_error) = actor.saga_support_mut().quarantine_support_run(
            &ctx,
            &reason,
            now,
            QuarantinePersistOptions {
                loaded_entries: None,
                loaded_analysis: None,
                include_terminal_tombstone: true,
                resolved_execution_id: None,
                strict_persistence: true,
                log_event_prefix: "ambiguous_compensation_quarantine",
            },
        ) {
            tracing::error!(
                target: "core::saga",
                event = "ambiguous_compensation_quarantine_persistence_failed",
                saga_id = ctx.saga_id.get(),
                error = %store_error
            );
            actor.saga_support_mut().apply_volatile_quarantine(
                &ctx.saga_type,
                ctx.saga_id,
                &reason,
                now,
                Some(ctx.saga_started_at_millis),
                None,
            );
        }
        emit(SagaChoreographyEvent::SagaQuarantined {
            context: ctx,
            reason: reason.clone(),
            step: who.step.clone(),
            participant_id: who.participant_id.clone(),
        });
        return Notification::Quarantined(reason);
    }

    if let Err(store_error) = actor.record_event_for_run_strict(
        exec_context,
        ParticipantEvent::CompensationFailed {
            error: reason.clone(),
            is_ambiguous: false,
            failed_at_millis: now,
        },
    ) {
        let q_reason: Box<str> =
            format!("compensation failure persistence failed: {store_error}").into();
        quarantine_run(actor, who, &ctx, None, None, q_reason.clone(), now, emit);
        return Notification::Quarantined(q_reason);
    }

    if let Some(run) = actor
        .saga_support_mut()
        .run_state_mut(&exec_context.saga_type, exec_context.saga_id)
        && let Some(SagaStateEntry::Compensating(state)) = run.state.take()
    {
        run.state = Some(SagaStateEntry::Failed(state.fail(
            reason.clone(),
            false,
            now,
        )));
    }
    emit(SagaChoreographyEvent::CompensationFailed {
        context: ctx,
        participant_id: who.participant_id.clone(),
        error: reason.clone(),
        is_ambiguous: false,
    });
    Notification::Failed(reason)
}

#[cfg(test)]
mod tests {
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
        assert_eq!(started.context().trace_id, completed.context().trace_id);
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
        assert!(matches!(
            participant
                .saga
                .saga_state_for_type("order_lifecycle", SagaId::new(1)),
            Some(SagaStateEntry::Quarantined(_))
        ));
        let entries = participant
            .saga
            .store
            .read_for_saga_type("order_lifecycle", SagaId::new(1))
            .unwrap();
        assert!(crate::durability::panic_quarantine_reason_from_entries(&entries).is_some());
        assert!(matches!(
            entries.last().map(|e| &e.event),
            Some(ParticipantEvent::ParticipantTerminalRecorded {
                outcome: ParticipantTerminalKind::Quarantined,
                ..
            })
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
            .read_for_saga_type("order_lifecycle", SagaId::new(1))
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
                context: first_context.next_step("risk_check"),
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
                context: second_context.next_step("positions_check"),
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
                context: context.next_step("risk_check"),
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
                context: context.next_step("positions_check"),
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
                context: context.next_step("risk_check"),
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
                context: context.next_step("positions_check"),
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
            participant
                .saga
                .saga_state_for_type("order_lifecycle", SagaId::new(1)),
            Some(SagaStateEntry::Failed(_))
        ));
        let entries = participant
            .saga
            .store
            .read_for_saga_type("order_lifecycle", SagaId::new(1))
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
            Some(SagaChoreographyEvent::SagaQuarantined { reason, .. })
                if reason.as_ref() == "cannot confirm rollback"
        ));
        assert!(matches!(
            participant
                .saga
                .saga_state_for_type("order_lifecycle", SagaId::new(1)),
            Some(SagaStateEntry::Quarantined(_))
        ));
        let entries = participant
            .saga
            .store
            .read_for_saga_type("order_lifecycle", SagaId::new(1))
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
            emitted.first(),
            Some(SagaChoreographyEvent::SagaQuarantined { .. })
        ));
    }

    #[test]
    fn handle_saga_event_latches_and_retains_evidence_on_quarantine() {
        let mut participant = TestParticipant::default();
        let started = started_event();
        let saga_id = started.context().saga_id;

        handle_saga_event_with_emit(&mut participant, started, |_| {});
        assert_eq!(participant.executed, 1);
        assert!(
            participant
                .saga
                .saga_state_for_type("order_lifecycle", saga_id)
                .is_some()
        );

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
            participant
                .saga
                .saga_state_for_type("order_lifecycle", saga_id)
                .is_some(),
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
    fn perf01_live_compensation_atomic_fast_path_and_concurrent_rejection_fallback() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingStore {
            inner: InMemoryParticipantStore,
            reads: AtomicUsize,
            atomic_batches: AtomicUsize,
            inject_concurrent_rejection_once: AtomicUsize,
        }
        impl ParticipantStore for CountingStore {
            fn read_for_saga_type(
                &self,
                st: &str,
                id: SagaId,
            ) -> Result<Vec<JournalEntry>, crate::JournalError> {
                self.reads.fetch_add(1, Ordering::Relaxed);
                self.inner.read_for_saga_type(st, id)
            }
            fn list_sagas(&self) -> Result<Vec<SagaId>, crate::JournalError> {
                self.inner.list_sagas()
            }
            fn prune_for_saga_type(&self, st: &str, id: SagaId) -> Result<(), crate::JournalError> {
                self.inner.prune_for_saga_type(st, id)
            }
            fn check_and_mark_for_run(
                &self,
                c: &SagaContext,
                key: &str,
            ) -> Result<bool, crate::JournalError> {
                self.inner.check_and_mark_for_run(c, key)
            }
            fn remove_processed_for_run(
                &self,
                c: &SagaContext,
                key: &str,
            ) -> Result<(), crate::JournalError> {
                self.inner.remove_processed_for_run(c, key)
            }
            fn append_for_run(
                &self,
                c: &SagaContext,
                ev: ParticipantEvent,
            ) -> Result<u64, crate::JournalError> {
                self.inner.append_for_run(c, ev)
            }
            fn append_batch_for_run(
                &self,
                c: &SagaContext,
                evs: Vec<ParticipantEvent>,
            ) -> Result<Vec<u64>, crate::JournalError> {
                self.inner.append_batch_for_run(c, evs)
            }
            fn append_batch_for_run_if_unchanged(
                &self,
                c: &SagaContext,
                expected_last_seq: Option<u64>,
                evs: Vec<ParticipantEvent>,
            ) -> Result<Option<Vec<u64>>, crate::JournalError> {
                self.atomic_batches.fetch_add(1, Ordering::Relaxed);
                if self
                    .inject_concurrent_rejection_once
                    .swap(0, Ordering::Relaxed)
                    == 1
                {
                    let _ = self.inner.append_for_run(
                        c,
                        ParticipantEvent::StepExecutionFailed {
                            error: "concurrent reject".into(),
                            requires_compensation: false,
                            failed_at_millis: 99,
                        },
                    );
                }
                self.inner
                    .append_batch_for_run_if_unchanged(c, expected_last_seq, evs)
            }
            fn admit_and_record_intent(
                &self,
                c: &SagaContext,
                k: &str,
                t: &str,
            ) -> Result<StoreAdmission, crate::JournalError> {
                self.inner.admit_and_record_intent(c, k, t)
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
        }
        struct CountingParticipant {
            saga: SagaParticipantSupport<Arc<CountingStore>>,
            compensations: usize,
        }
        impl HasSagaParticipantSupport for CountingParticipant {
            type Store = Arc<CountingStore>;
            fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
                &self.saga
            }
            fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
                &mut self.saga
            }
        }
        impl SagaParticipant for CountingParticipant {
            fn step_name(&self) -> &str {
                "risk_check"
            }
            fn saga_types(&self) -> &[&'static str] {
                &["order_lifecycle"]
            }
            fn execute_step(&mut self, _: &SagaContext, _: &[u8]) -> Result<StepOutput, StepError> {
                Ok(StepOutput::Completed {
                    output: vec![1],
                    compensation_data: vec![2],
                })
            }
            fn compensate_step(
                &mut self,
                _: &SagaContext,
                _: &[u8],
            ) -> Result<CompensationOutput, CompensationError> {
                self.compensations += 1;
                Ok(CompensationOutput::Completed)
            }
        }

        let store = Arc::new(CountingStore {
            inner: InMemoryParticipantStore::new(),
            reads: AtomicUsize::new(0),
            atomic_batches: AtomicUsize::new(0),
            inject_concurrent_rejection_once: AtomicUsize::new(0),
        });
        let mut p = CountingParticipant {
            saga: SagaParticipantSupport::new(Arc::clone(&store)),
            compensations: 0,
        };
        let started = started_event();
        let ctx = started.context().clone();
        handle_saga_event_with_emit(&mut p, started, |_| {});
        store.reads.store(0, Ordering::Relaxed);
        let comp = SagaChoreographyEvent::CompensationRequested {
            context: ctx.clone(),
            failed_step: "downstream".into(),
            reason: "boom".into(),
            failure: crate::SagaFailureDetails {
                step_name: "downstream".into(),
                participant_id: "downstream".into(),
                error_code: None,
                error_message: "boom".into(),
                at_millis: 1,
            },
            steps_to_compensate: vec!["risk_check".into()],
        };
        handle_saga_event_with_emit(&mut p, comp, |_| {});
        assert_eq!(
            store.reads.load(Ordering::Relaxed),
            1,
            "single read, zero re-reads"
        );
        assert_eq!(store.atomic_batches.load(Ordering::Relaxed), 1);
        assert_eq!(p.compensations, 1);

        // Concurrent StepExecutionFailed(false) triggers conflict fallback and blocks undo.
        let mut ctx2 = ctx;
        ctx2.saga_id = SagaId::new(2);
        let now = p.now_millis();
        let accepted_ev = crate::SagaStateExt::accept_step(
            &mut p,
            ctx2.clone(),
            "risk_check".into(),
            crate::StepExecutionId::new("acc"),
            crate::AcceptedStepPolicy {
                idle_timeout: std::time::Duration::from_secs(60),
                hard_timeout: std::time::Duration::from_secs(120),
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
            },
            vec![1],
            vec![9],
            now,
        )
        .unwrap();
        let _ = accepted_ev;
        store
            .inject_concurrent_rejection_once
            .store(1, Ordering::Relaxed);
        let comp2 = SagaChoreographyEvent::CompensationRequested {
            context: ctx2,
            failed_step: "downstream".into(),
            reason: "boom".into(),
            failure: crate::SagaFailureDetails {
                step_name: "downstream".into(),
                participant_id: "downstream".into(),
                error_code: None,
                error_message: "boom".into(),
                at_millis: 2,
            },
            steps_to_compensate: vec!["risk_check".into()],
        };
        let mut emitted = Vec::new();
        handle_saga_event_with_emit(&mut p, comp2, |e| emitted.push(e));
        assert_eq!(
            p.compensations, 1,
            "concurrent rejection must prevent running undo"
        );
        assert!(
            emitted
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::CompensationCompleted { .. }))
        );
    }

    #[test]
    fn pb04_2_and_pb08_2_admit_quarantine_existing_and_drop_untouched_marker() {
        let mut p = TestParticipant::default();
        let ctx_untouched = DeterministicContextBuilder::default()
            .with_saga_id(50)
            .build();
        p.record_saga_run_start_for_type(
            &ctx_untouched.saga_type,
            ctx_untouched.saga_id,
            ctx_untouched.saga_started_at_millis,
        );
        handle_saga_event_with_emit(
            &mut p,
            SagaChoreographyEvent::SagaCompleted {
                context: ctx_untouched.clone(),
            },
            |_| {},
        );
        assert_eq!(
            p.saga
                .run_started_at_for_type(&ctx_untouched.saga_type, ctx_untouched.saga_id),
            None
        );

        // Quarantined R1 + already-started R2 -> R2's event emits & latches quarantine.
        let r1 = DeterministicContextBuilder::default()
            .with_saga_id(51)
            .build();
        let mut r2 = r1.clone();
        r2.saga_started_at_millis += 10;
        p.record_batch_for_run_strict(
            &r1,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: r1.saga_started_at_millis,
                    recorded_at_millis: 1,
                },
                ParticipantEvent::Quarantined {
                    reason: "old boom".into(),
                    quarantined_at_millis: 2,
                },
            ],
        )
        .unwrap();
        p.record_event_for_run_strict(
            &r2,
            ParticipantEvent::ParticipantRunRecorded {
                saga_type: r2.saga_type.clone(),
                saga_started_at_millis: r2.saga_started_at_millis,
                recorded_at_millis: 3,
            },
        )
        .unwrap();
        let mut emitted = Vec::new();
        handle_saga_event_with_emit(
            &mut p,
            SagaChoreographyEvent::SagaCompleted {
                context: r2.clone(),
            },
            |e| emitted.push(e),
        );
        assert!(
            emitted
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. }))
        );
        assert!(p.is_terminal_saga_latched_for_type(&r2.saga_type, r2.saga_id));
    }

    #[test]
    fn effect_outcome_failure_retains_effect_reconciliation_evidence() {
        struct EffectFailStore {
            inner: InMemoryParticipantStore,
        }
        impl ParticipantStore for EffectFailStore {
            fn list_sagas(&self) -> Result<Vec<SagaId>, crate::JournalError> {
                self.inner.list_sagas()
            }
            fn prune_for_saga_type(&self, st: &str, id: SagaId) -> Result<(), crate::JournalError> {
                self.inner.prune_for_saga_type(st, id)
            }
            fn check_and_mark_for_run(
                &self,
                c: &SagaContext,
                key: &str,
            ) -> Result<bool, crate::JournalError> {
                self.inner.check_and_mark_for_run(c, key)
            }
            fn remove_processed_for_run(
                &self,
                c: &SagaContext,
                key: &str,
            ) -> Result<(), crate::JournalError> {
                self.inner.remove_processed_for_run(c, key)
            }
            fn append_batch_for_run(
                &self,
                c: &SagaContext,
                events: Vec<ParticipantEvent>,
            ) -> Result<Vec<u64>, crate::JournalError> {
                self.inner.append_batch_for_run(c, events)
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

    #[test]
    fn wave2a_pb08a_clean_rejection_ignores_duplicate_trigger() {
        let mut participant = TestParticipant {
            execute_mode: ExecuteMode::TerminalFail,
            ..TestParticipant::default()
        };
        let started = started_event();
        let mut first_emitted = Vec::new();
        handle_saga_event_with_emit(&mut participant, started.clone(), |e| first_emitted.push(e));
        assert!(first_emitted.iter().any(|e| matches!(
            e,
            SagaChoreographyEvent::StepFailed {
                requires_compensation: false,
                ..
            }
        )));

        let mut dup_emitted = Vec::new();
        handle_saga_event_with_emit(&mut participant, started, |e| dup_emitted.push(e));
        assert!(
            dup_emitted.is_empty(),
            "duplicate trigger after clean non-compensable failure must be ignored, got {dup_emitted:?}"
        );
        assert!(
            !participant
                .saga
                .is_terminal_latched_for_type("order_lifecycle", SagaId::new(1))
        );
    }

    #[test]
    fn wave2a_pb08b_build_quarantine_batch_preserves_completed_tombstone() {
        let ctx = DeterministicContextBuilder::default()
            .with_saga_id(77)
            .with_saga_type("order_lifecycle")
            .with_step_name("charge")
            .build();
        let entries = vec![
            JournalEntry {
                sequence: 1,
                recorded_at_millis: 100,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: ctx.saga_type.clone(),
                    saga_started_at_millis: ctx.saga_started_at_millis,
                    recorded_at_millis: 100,
                },
            },
            JournalEntry {
                sequence: 2,
                recorded_at_millis: 101,
                event: ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: ctx.saga_type.clone(),
                    saga_started_at_millis: ctx.saga_started_at_millis,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 101,
                },
            },
        ];
        let analysis = analyze_entries(&entries, Some(&ctx));
        let batch =
            build_quarantine_batch_from_analysis(Some(&analysis), &ctx, "late panic", 102, true);
        assert!(
            batch.is_empty(),
            "Completed tombstone must not be overwritten"
        );
    }
}
