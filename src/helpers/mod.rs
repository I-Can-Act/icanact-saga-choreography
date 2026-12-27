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

use crate::bus::{ForwardCheck, ForwardStatus};
use crate::state_ext::{
    BorrowedRunEvidence, JournalAnalysis, analyze_entries, check_high_water_healthy,
    retain_terminal_event_from_analysis_strict,
};
use crate::support::{
    QuarantinePersistOptions, QuarantinePersistOutcome, RetryQuarantineFenceOutcome,
};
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
    // A queued trigger can survive participant replacement. Do not consume
    // the dependency latch before activation releases the recovered completion.
    if matches!(
        event,
        SagaChoreographyEvent::StepCompleted { .. } | SagaChoreographyEvent::SagaStarted { .. }
    ) && actor
        .saga_support()
        .bus
        .as_ref()
        .is_some_and(|bus| bus.recovery_in_progress(event.context().saga_type()))
    {
        return Prepared::Ignore;
    }
    match admit_event(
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
                    let exec_context = context.next_step_unchecked(who.step.clone());
                    match begin_step(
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
                        BeginStepOutcome::Started => Prepared::Step {
                            exec_context,
                            input: payload.clone(),
                            saga_input: payload,
                        },
                        BeginStepOutcome::Ignored => Prepared::Ignore,
                        BeginStepOutcome::Quarantined(reason) => Prepared::Notify {
                            context: exec_context,
                            notification: Notification::Quarantined(reason),
                            terminal: false,
                        },
                    }
                }
                SagaChoreographyEvent::StepCompleted {
                    context,
                    output,
                    saga_input,
                    ..
                } => {
                    if !dependency_ready(actor, analysis, &context, dependencies)
                        || analysis.evidence.confirmed_forward().is_some()
                    {
                        return Prepared::Ignore;
                    }
                    let input = if dependencies.prefers_original_saga_input() {
                        saga_input.clone()
                    } else {
                        output
                    };
                    let exec_context = context.next_step_unchecked(who.step.clone());
                    match begin_step(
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
                        BeginStepOutcome::Started => Prepared::Step {
                            exec_context,
                            input,
                            saga_input,
                        },
                        BeginStepOutcome::Ignored => Prepared::Ignore,
                        BeginStepOutcome::Quarantined(reason) => Prepared::Notify {
                            context: exec_context,
                            notification: Notification::Quarantined(reason),
                            terminal: false,
                        },
                    }
                }
                SagaChoreographyEvent::CompensationRequested {
                    failed_step,
                    reason,
                    failure,
                    steps_to_compensate,
                    ..
                } => {
                    let exec_context = context.next_step_unchecked(who.step.clone());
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
                                Err(Some(reason)) => Notification::Quarantined(reason),
                                Err(None) => Notification::None,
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
    ) {
        AdmitOutcome::Admitted(prepared) => prepared,
        AdmitOutcome::Ignored => Prepared::Ignore,
        AdmitOutcome::Quarantined { context, reason } => Prepared::Notify {
            context,
            notification: Notification::Quarantined(reason),
            terminal: false,
        },
    }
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
            .is_some_and(crate::support::RunVolatileState::is_quarantined);
        if !is_quarantined {
            let _ = actor
                .saga_support_mut()
                .remove_run_state(&event.context().saga_type, event.context().saga_id);
        }
        return (Notification::None, false);
    }
    match event {
        SagaChoreographyEvent::SagaCompleted { .. } => {
            if analysis.evidence.completion_requires_quarantine() {
                let reason: Box<str> =
                    "saga completed with unresolved participant intent/effect/undo".into();
                if quarantine_run(
                    actor,
                    who,
                    event.context(),
                    Some(entries),
                    Some(analysis),
                    reason.clone(),
                    now,
                    emit,
                ) {
                    return (Notification::Quarantined(reason), false);
                }
                return (Notification::None, false);
            }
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
        SagaChoreographyEvent::SagaQuarantined { reason, .. } => {
            if retain_terminal_with_outcome(actor, analysis, event).is_some() {
                (Notification::Quarantined(reason.clone()), true)
            } else {
                actor.saga_support_mut().latch_unpersisted_quarantine(
                    event.context(),
                    reason,
                    now,
                    true,
                    None,
                );
                (Notification::Quarantined(reason.clone()), false)
            }
        }
        _ => (Notification::None, false),
    }
}

/// Validate and strictly publish the start before invoking business code.
#[cfg(test)]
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
    override_completed: bool,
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
        override_completed,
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
) -> (Option<PreparedDispatch>, Notification) {
    let output = match output {
        Ok(output) => output,
        Err(payload) => handle_sync_panic(
            actor,
            who,
            exec_context,
            ActiveSagaExecutionPhase::StepExecution,
            payload,
            false,
            emit,
        ),
    };
    let now = actor.now_millis();
    commit_step_result(actor, who, exec_context, saga_input, output, now, emit)
}

fn finish_dispatch_outcome<A: SagaStateExt, F: FnMut(SagaChoreographyEvent)>(
    actor: &mut A,
    who: &Who,
    exec_context: &SagaContext,
    dispatch: PreparedDispatch,
    dispatched: std::thread::Result<Result<EffectDispatchOutcome, EffectDispatchError>>,
    emit: &mut F,
) -> Notification {
    let dispatched = match dispatched {
        Ok(dispatched) => dispatched,
        Err(payload) => {
            retain_dispatch_panic_evidence(actor, exec_context, &dispatch.result, &*payload);
            handle_sync_panic(
                actor,
                who,
                exec_context,
                ActiveSagaExecutionPhase::StepExecution,
                payload,
                true,
                emit,
            );
        }
    };
    let now = actor.now_millis();
    commit_dispatch_result(actor, who, exec_context, dispatch, dispatched, now, emit)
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
            false,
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
            let (dispatch, mut notification) =
                finish_step_outcome(actor, &who, &exec_context, saga_input, output, &mut emit);
            if let Some(dispatch) = dispatch {
                let dispatched = {
                    let request = dispatch.request(&exec_context);
                    catch_unwind(AssertUnwindSafe(|| {
                        adapter.dispatch_effect(actor, &request)
                    }))
                };
                notification = finish_dispatch_outcome(
                    actor,
                    &who,
                    &exec_context,
                    dispatch,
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

#[cfg(test)]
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

#[cfg(test)]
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
            let (dispatch, mut notification) =
                finish_step_outcome(actor, &who, &exec_context, saga_input, output, &mut emit);
            if let Some(dispatch) = dispatch {
                let request = dispatch.request(&exec_context);
                let dispatched = run_guarded_async!(
                    actor,
                    exec_context,
                    who.participant_id,
                    crate::support::AsyncCancelPhase::Effect,
                    dispatch.result.effect.clone(),
                    |actor_ref| { adapter.dispatch_effect(actor_ref, &request) }
                );
                notification = finish_dispatch_outcome(
                    actor,
                    &who,
                    &exec_context,
                    dispatch,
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

enum AdmitOutcome<R> {
    Admitted(R),
    Ignored,
    Quarantined {
        context: SagaContext,
        reason: Box<str>,
    },
}

enum BeginStepOutcome {
    Started,
    Ignored,
    Quarantined(Box<str>),
}

/// Single-read, single-analysis durable admission. Invokes `on_admitted` with the
/// loaded run entries and their zero-clone [`JournalAnalysis`], or returns
/// [`AdmitOutcome::Ignored`] / [`AdmitOutcome::Quarantined`] when the event must
/// be ignored/refused (quarantining on storage failure, legacy history, or
/// `QuarantinedReuse` of a run that already has durable rows).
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
) -> AdmitOutcome<R>
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let context = event.context();
    // PB-10: Never admit a newer run over an unpersisted volatile quarantine fence.
    // Retry persisting the old fence first; whether persistence succeeds or fails,
    // keep the fence latched and refuse/quarantine the incoming event.
    if let Some(fence_started_at) = actor
        .saga_support()
        .run_state(&context.saga_type, context.saga_id)
        .and_then(|run| {
            run.earliest_unpersisted_fence()
                .map(|fence| fence.context.saga_started_at_millis)
        })
    {
        let retry_res = actor
            .saga_support_mut()
            .retry_unpersisted_quarantine_fence(&context.saga_type, context.saga_id);
        if !matches!(
            retry_res,
            Ok(RetryQuarantineFenceOutcome::ClearedAlreadyCompleted)
        ) {
            let effective_fence_started_at = match retry_res {
                Ok(RetryQuarantineFenceOutcome::PersistedQuarantine(ts)) => ts,
                _ => actor
                    .saga_support()
                    .run_state(&context.saga_type, context.saga_id)
                    .and_then(|run| {
                        run.earliest_unpersisted_fence()
                            .map(|f| f.context.saga_started_at_millis)
                    })
                    .unwrap_or(fence_started_at),
            };
            let is_stale_in_volatile = actor
                .saga_support()
                .run_state(&context.saga_type, context.saga_id)
                .is_some_and(|run| {
                    run.run_started_at_millis
                        .is_some_and(|started| started > context.saga_started_at_millis)
                });
            if context.saga_started_at_millis < effective_fence_started_at || is_stale_in_volatile {
                return AdmitOutcome::Ignored;
            }
            if retry_res.is_err()
                && let SagaChoreographyEvent::SagaQuarantined { reason, .. } = &event
            {
                let now = actor.now_millis();
                actor
                    .saga_support_mut()
                    .latch_unpersisted_quarantine(context, reason, now, true, None);
                return AdmitOutcome::Quarantined {
                    context: context.clone(),
                    reason: reason.clone(),
                };
            }
            let reason = match retry_res {
                Ok(_) => {
                    "participant admission refused: prior unpersisted quarantine fence enforced"
                }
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
                let reason_box: Box<str> = reason.into();
                if retry_res.is_err() {
                    let q_event = crate::support::normalized_quarantine_event(
                        context,
                        &who.step,
                        &who.participant_id,
                        &who.step,
                        reason_box.clone(),
                    );
                    if context.saga_started_at_millis > effective_fence_started_at {
                        let now_millis = actor.now_millis();
                        actor.saga_support_mut().latch_unpersisted_quarantine(
                            q_event.context(),
                            &reason_box,
                            now_millis,
                            false,
                            None,
                        );
                    }
                    emit(q_event);
                } else if !quarantine_run(
                    actor,
                    who,
                    context,
                    None,
                    None,
                    reason_box.clone(),
                    actor.now_millis(),
                    emit,
                ) {
                    return AdmitOutcome::Ignored;
                }
                return AdmitOutcome::Quarantined {
                    context: context.clone(),
                    reason: reason_box,
                };
            }
            if retry_res.is_err() {
                return AdmitOutcome::Ignored;
            }
        }
    }
    if let Err(error) = check_high_water_healthy(actor) {
        tracing::error!(
            target: "core::saga",
            event = "saga_participant_high_water_unhealthy",
            saga_id = context.saga_id.get(),
            error = %error
        );
        if let SagaChoreographyEvent::SagaQuarantined { reason, .. } = &event {
            let now = actor.now_millis();
            actor
                .saga_support_mut()
                .latch_unpersisted_quarantine(context, reason, now, true, None);
            return AdmitOutcome::Quarantined {
                context: context.clone(),
                reason: reason.clone(),
            };
        }
        if !event.is_terminal() || matches!(event, SagaChoreographyEvent::SagaFailed { .. }) {
            let reason: Box<str> = format!("participant high-water check failed: {error}").into();
            if quarantine_run(
                actor,
                who,
                context,
                None,
                None,
                reason.clone(),
                actor.now_millis(),
                emit,
            ) {
                return AdmitOutcome::Quarantined {
                    context: context.clone(),
                    reason,
                };
            }
            return AdmitOutcome::Ignored;
        }
        return AdmitOutcome::Ignored;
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
            let is_stale_in_volatile = actor
                .saga_support()
                .run_state(&context.saga_type, context.saga_id)
                .is_some_and(|run| {
                    run.run_started_at_millis
                        .is_some_and(|started| started > context.saga_started_at_millis)
                });
            if is_stale_in_volatile {
                return AdmitOutcome::Ignored;
            }
            if let SagaChoreographyEvent::SagaQuarantined { reason, .. } = &event {
                let now = actor.now_millis();
                actor
                    .saga_support_mut()
                    .latch_unpersisted_quarantine(context, reason, now, true, None);
                return AdmitOutcome::Quarantined {
                    context: context.clone(),
                    reason: reason.clone(),
                };
            }
            let is_completed_exact_run = actor
                .saga_support()
                .run_state(&context.saga_type, context.saga_id)
                .is_some_and(|run| {
                    run.terminal_latch == Some(ParticipantTerminalKind::Completed)
                        && run.run_started_at_millis == Some(context.saga_started_at_millis)
                });
            if is_completed_exact_run {
                return AdmitOutcome::Ignored;
            }
            if !event.is_terminal() || matches!(event, SagaChoreographyEvent::SagaFailed { .. }) {
                let reason: Box<str> = format!("participant admission failed: {error}").into();
                if quarantine_run(
                    actor,
                    who,
                    context,
                    None,
                    None,
                    reason.clone(),
                    actor.now_millis(),
                    emit,
                ) {
                    return AdmitOutcome::Quarantined {
                        context: context.clone(),
                        reason,
                    };
                }
                return AdmitOutcome::Ignored;
            }
            return AdmitOutcome::Ignored;
        }
    };
    let mut analysis = analyze_entries(&entries, Some(context));
    let admission = analysis.inspect_admission(context);
    let already_has_run_record = analysis.target_has_run_record;
    let target_present_in_runs = analysis.contains(context);
    let seen_has_step = analysis
        .completed_dependencies
        .contains(context.step_name.as_ref());

    match admission {
        ParticipantAdmission::Admitted => {}
        ParticipantAdmission::TerminalReplay { .. }
            if matches!(event, SagaChoreographyEvent::SagaQuarantined { .. })
                && analysis.tombstone_of(context).map(|(k, _)| k)
                    != Some(ParticipantTerminalKind::Quarantined) =>
        {
            return AdmitOutcome::Admitted(on_admitted(actor, event, &entries, &analysis, emit));
        }
        ParticipantAdmission::TerminalReplay { .. } | ParticipantAdmission::StaleRun { .. } => {
            return AdmitOutcome::Ignored;
        }
        ParticipantAdmission::QuarantinedReuse { .. }
            if target_present_in_runs
                && matches!(event, SagaChoreographyEvent::SagaQuarantined { .. }) =>
        {
            return AdmitOutcome::Admitted(on_admitted(actor, event, &entries, &analysis, emit));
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
                    && target_present_in_runs;
            if quarantine_existing_reuse
                || (matches!(other, ParticipantAdmission::LegacyHistory) && !event.is_terminal())
            {
                let reason: Box<str> = format!("participant admission refused: {other:?}").into();
                if quarantine_run(
                    actor,
                    who,
                    context,
                    Some(&entries),
                    Some(&analysis),
                    reason.clone(),
                    actor.now_millis(),
                    emit,
                ) {
                    return AdmitOutcome::Quarantined {
                        context: context.clone(),
                        reason,
                    };
                }
            }
            return AdmitOutcome::Ignored;
        }
    }
    if event.is_terminal() {
        return AdmitOutcome::Admitted(on_admitted(actor, event, &entries, &analysis, emit));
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
                    let reason: Box<str> =
                        format!("dependency observation unavailable; step not run: {error}").into();
                    if quarantine_run(
                        actor,
                        who,
                        context,
                        Some(&entries),
                        Some(&analysis),
                        reason.clone(),
                        now,
                        emit,
                    ) {
                        return AdmitOutcome::Quarantined {
                            context: context.clone(),
                            reason,
                        };
                    }
                    return AdmitOutcome::Ignored;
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
    AdmitOutcome::Admitted(on_admitted(actor, event, &entries, &analysis, emit))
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
        let support = actor.saga_support_mut();
        support.unlatch_terminal_scope(&context.saga_type, context.saga_id);
        support.clear_in_memory_saga_run_tracking_for_type(&context.saga_type, context.saga_id);
        support.record_saga_run_start_for_type(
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
                actor
                    .saga_support_mut()
                    .clear_in_memory_saga_run_tracking_for_type(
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
    if quarantine_run(
        actor,
        who,
        context,
        Some(entries),
        Some(analysis),
        reason.clone(),
        now,
        emit,
    ) {
        FailedResolution::Escalated(reason)
    } else {
        FailedResolution::NotRetained
    }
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
                run.dependency_completions.extend(
                    analysis
                        .completed_dependencies
                        .iter()
                        .copied()
                        .map(Box::from),
                );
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

struct PreparedDispatch {
    saga_input: Vec<u8>,
    result: StepResult,
}

impl PreparedDispatch {
    fn request<'a>(&'a self, context: &'a SagaContext) -> EffectDispatchRequest<'a> {
        EffectDispatchRequest {
            context,
            effect: self.result.effect.as_deref().unwrap_or_default(),
            output: &self.result.output,
            compensation_data: &self.result.compensation_data,
        }
    }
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
) -> BeginStepOutcome
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
    S: FnMut(&mut A, SagaChoreographyEvent) -> Result<(), Box<str>>,
{
    let clean_undo_completed = analysis.evidence.confirmed_undo()
        && !analysis.evidence.forward_intent_open
        && !analysis.evidence.accepted_forward_pending
        && !(analysis.evidence.forward_result_recorded
            && analysis.evidence.forward_outcome.is_none());
    if analysis.evidence.confirmed_forward().is_some()
        || (analysis.evidence.accepted_forward_pending
            && !analysis.evidence.undo_intent_open
            && !analysis.evidence.needs_reconciliation
            && !analysis.evidence.quarantined)
        || (analysis.evidence.accepted_compensation_pending
            && !analysis.evidence.needs_reconciliation
            && !analysis.evidence.quarantined)
        || analysis.evidence.clean_forward_rejection()
        || clean_undo_completed
    {
        return BeginStepOutcome::Ignored;
    }
    let bus = actor.saga_support().bus.clone();
    let check = |stage| {
        bus.as_ref().map_or(Ok(ForwardStatus::Allowed), |bus| {
            bus.check_forward_step(exec_context, stage)
        })
    };
    let admission = if analysis.target_forward_execution_recorded {
        Err("forward execution already has durable intent/evidence; reconciliation required".into())
    } else {
        check(ForwardCheck::Claim)
    };
    let intent = match admission {
        Ok(ForwardStatus::Allowed) => actor
            .saga_store()
            .admit_and_record_intent(context, "forward", trigger)
            .map_err(|error| {
                Box::<str>::from(format!(
                    "step intent persistence failed; effect not run: {error}"
                ))
            }),
        Ok(ForwardStatus::Stopped | ForwardStatus::Settled(_)) => return BeginStepOutcome::Ignored,
        Err(reason) => Err(reason),
    };
    match intent {
        Ok(StoreAdmission::Admitted) => {}
        Ok(StoreAdmission::Duplicate | StoreAdmission::Rejected(_)) => {
            return BeginStepOutcome::Ignored;
        }
        Err(reason) => {
            if quarantine_run(
                actor,
                who,
                exec_context,
                Some(entries),
                Some(analysis),
                reason.clone(),
                now,
                emit,
            ) {
                return BeginStepOutcome::Quarantined(reason);
            }
            return BeginStepOutcome::Ignored;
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
    let publication = start(actor, started.clone());
    // A subscriber may close the run inside StepStarted fanout. No business
    // code has run yet, so close the intent without inventing an effect.
    let result = match check(ForwardCheck::Confirm) {
        Ok(ForwardStatus::Settled(outcome)) => {
            match close_unused_intent(actor, exec_context, outcome, now) {
                Ok(()) => return BeginStepOutcome::Ignored,
                Err(error) => Err(format!("could not close unused step intent: {error}").into()),
            }
        }
        Ok(ForwardStatus::Stopped) if publication.is_ok() => {
            let error = StepError::Terminal {
                reason: "forward work stopped before execution".into(),
            };
            return match fail_step(actor, who, exec_context, error, now, emit) {
                Notification::Quarantined(reason) => BeginStepOutcome::Quarantined(reason),
                _ => BeginStepOutcome::Ignored,
            };
        }
        Ok(_) => publication,
        Err(reason) => Err(reason),
    };
    if let Err(reason) = result {
        if quarantine_run(
            actor,
            who,
            exec_context,
            None,
            None,
            reason.clone(),
            now,
            emit,
        ) {
            return BeginStepOutcome::Quarantined(reason);
        }
        return BeginStepOutcome::Ignored;
    }
    emit(started);
    BeginStepOutcome::Started
}

/// Settlement raced the local intent. Record the non-execution and terminal
/// together so a restart cannot recover an open intent or replay a step failure.
fn close_unused_intent<A: SagaStateExt>(
    actor: &mut A,
    context: &SagaContext,
    outcome: ParticipantTerminalKind,
    now: u64,
) -> Result<(), crate::state_ext::SagaStateStoreError> {
    let reason = "run settled before step execution";
    actor.record_batch_for_run_strict(
        context,
        vec![
            ParticipantEvent::StepExecutionFailed {
                error: reason.into(),
                requires_compensation: false,
                failed_at_millis: now,
            },
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: context.saga_type.clone(),
                saga_started_at_millis: context.saga_started_at_millis,
                outcome,
                reason: reason.into(),
                recorded_at_millis: now,
            },
        ],
    )?;
    actor.saga_support_mut().finalize_volatile_terminal(
        &context.saga_type,
        context.saga_id,
        context.saga_started_at_millis,
        outcome,
        reason,
        now,
    );
    Ok(())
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
    let has_comp_data = !accepted.compensation_data.is_empty();
    let saved_comp_data = if has_comp_data {
        accepted.compensation_data.clone()
    } else {
        Vec::new()
    };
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
            // In `accept_started_workflow_step`, only `record_accepted_step_batch` failure
            // returns `Durability` and runs `quarantine_accepted_metadata_failure`. Pre-batch
            // errors return early before retaining non-empty `compensation_data`.
            if has_comp_data
                && !matches!(error, crate::AcceptedStepError::Durability { .. })
                && let Err(evidence_error) = actor.retain_reconciliation_evidence_strict(
                    exec_context,
                    &[],
                    &saved_comp_data,
                    &reason,
                )
            {
                tracing::error!(
                    target: "core::saga",
                    event = "accepted_step_reconciliation_evidence_failed",
                    saga_id = exec_context.saga_id.get(),
                    error = %evidence_error
                );
            }
            if quarantine_run_with_override(
                actor,
                who,
                exec_context,
                None,
                None,
                reason.clone(),
                now,
                has_comp_data,
                emit,
            ) {
                Notification::Quarantined(reason)
            } else {
                Notification::None
            }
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
) -> Result<(), Option<Box<str>>>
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
            if quarantine_run_with_override(
                actor,
                who,
                exec_context,
                None,
                None,
                reason.clone(),
                now,
                true,
                emit,
            ) {
                Err(Some(reason))
            } else {
                Err(None)
            }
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
) -> Result<(), Option<Box<str>>>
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
        if quarantine_run_with_override(
            actor,
            who,
            exec_context,
            None,
            None,
            reason.clone(),
            now,
            true,
            emit,
        ) {
            return Err(Some(reason));
        }
        return Err(None);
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
    override_completed: bool,
) -> Vec<ParticipantEvent> {
    let (
        has_run_record,
        already_quarantined,
        effective_quarantined,
        tombstone_is_quarantined,
        tombstone_is_completed,
    ) = match analysis {
        Some(analysis) => {
            let tombstone = analysis.tombstone_of(context).map(|(k, _)| k);
            let q = analysis.evidence.quarantined
                || tombstone == Some(ParticipantTerminalKind::Quarantined);
            let eff_q = q
                || analysis.terminal_of(context).map(|(k, _)| k)
                    == Some(ParticipantTerminalKind::Quarantined);
            let is_latest_open_run = analysis.active_open_run
                == Some((context.saga_type.as_ref(), context.saga_started_at_millis));
            (
                analysis.target_has_run_record && is_latest_open_run,
                q,
                eff_q,
                tombstone == Some(ParticipantTerminalKind::Quarantined),
                tombstone == Some(ParticipantTerminalKind::Completed),
            )
        }
        None => (false, false, false, false, false),
    };

    if tombstone_is_completed && !effective_quarantined && !override_completed {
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

/// Evidence-preserving quarantine delegating persist-and-latch to
/// [`crate::SagaParticipantSupport::quarantine_support_run`], then emitting `SagaQuarantined`.
///
/// Returns `true` if the run was quarantined and `SagaQuarantined` was emitted, or `false`
/// if persistence was skipped because the run was already durably `Completed`.
#[must_use]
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
) -> bool
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    quarantine_run_with_override(
        actor,
        who,
        context,
        loaded_entries,
        loaded_analysis,
        reason,
        now,
        false,
        emit,
    )
}

/// Same as [`quarantine_run`], allowing post-effect and evidence-carrying callers
/// to override a concurrent durable `Completed` tombstone.
#[must_use]
#[allow(clippy::too_many_arguments)]
pub(crate) fn quarantine_run_with_override<A, F>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    loaded_entries: Option<&[JournalEntry]>,
    loaded_analysis: Option<&JournalAnalysis<'_>>,
    reason: Box<str>,
    now: u64,
    override_completed: bool,
    emit: &mut F,
) -> bool
where
    A: SagaStateExt,
    F: FnMut(SagaChoreographyEvent),
{
    let outcome = actor.saga_support_mut().quarantine_support_run(
        context,
        &reason,
        now,
        QuarantinePersistOptions {
            loaded_entries,
            loaded_analysis,
            include_terminal_tombstone: true,
            resolved_execution_id: None,
            strict_persistence: false,
            override_completed,
            log_event_prefix: "saga_quarantine",
        },
    );
    if matches!(
        outcome,
        Ok(QuarantinePersistOutcome::SkippedAlreadyCompleted)
    ) {
        return false;
    }

    emit(crate::support::normalized_quarantine_event(
        context,
        &who.step,
        &who.participant_id,
        &who.step,
        reason,
    ));
    true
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
    let exec_context = trigger_context.next_step_unchecked(who.step.clone());
    let now = actor.now_millis();
    let mut emitted = Vec::new();
    let _ = quarantine_run(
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
) -> (Option<PreparedDispatch>, Notification) {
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
                Err(Some(reason)) => Notification::Quarantined(reason),
                Err(None) => Notification::None,
            };
        return (None, notification);
    }
    if let Err(reason) = persist_result(actor, who, exec_context, &result, now, emit) {
        return (
            None,
            reason.map_or(Notification::None, Notification::Quarantined),
        );
    }
    // Execution and declared dispatch are separate handoffs. Persistence and
    // the execute callback may both take time while a fence becomes visible.
    let check = actor
        .saga_support()
        .bus
        .as_ref()
        .map_or(Ok(ForwardStatus::Allowed), |bus| {
            bus.check_forward_step(exec_context, ForwardCheck::Confirm)
        });
    let reason = match check {
        Ok(ForwardStatus::Allowed) => {
            return (
                Some(PreparedDispatch { saga_input, result }),
                Notification::None,
            );
        }
        Ok(ForwardStatus::Stopped | ForwardStatus::Settled(_)) => {
            "forward work stopped before effect dispatch".into()
        }
        Err(reason) => format!("effect dispatch refused: {reason}").into(),
    };
    let notification = quarantine_dispatch(actor, who, exec_context, &result, reason, now, emit);
    (None, notification)
}

fn commit_dispatch_result<A: SagaStateExt, F: FnMut(SagaChoreographyEvent)>(
    actor: &mut A,
    who: &Who,
    exec_context: &SagaContext,
    dispatch: PreparedDispatch,
    dispatched: Result<EffectDispatchOutcome, EffectDispatchError>,
    now: u64,
    emit: &mut F,
) -> Notification {
    let PreparedDispatch {
        saga_input,
        mut result,
    } = dispatch;
    match dispatched {
        Ok(outcome) => {
            result.receipt = Some(log_dispatch_receipt(
                exec_context,
                result.effect.as_deref().unwrap_or_default(),
                outcome,
            ))
        }
        Err(error) => {
            return quarantine_dispatch(
                actor,
                who,
                exec_context,
                &result,
                dispatch_failure_reason(&error),
                now,
                emit,
            );
        }
    }
    match finish_step(actor, who, exec_context, saga_input, result, now, emit) {
        Ok(()) => Notification::None,
        Err(Some(reason)) => Notification::Quarantined(reason),
        Err(None) => Notification::None,
    }
}

fn quarantine_dispatch<A: SagaStateExt, F: FnMut(SagaChoreographyEvent)>(
    actor: &mut A,
    who: &Who,
    exec_context: &SagaContext,
    result: &StepResult,
    reason: Box<str>,
    now: u64,
    emit: &mut F,
) -> Notification {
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
    if quarantine_run_with_override(
        actor,
        who,
        exec_context,
        None,
        None,
        reason.clone(),
        now,
        true,
        emit,
    ) {
        Notification::Quarantined(reason)
    } else {
        Notification::None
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
                Err(Some(reason)) => Notification::Quarantined(reason),
                Err(None) => Notification::None,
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
        if quarantine_run(
            actor,
            who,
            exec_context,
            None,
            None,
            q_reason.clone(),
            now,
            emit,
        ) {
            return Notification::Quarantined(q_reason);
        }
        return Notification::None;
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
    if !requires_comp {
        actor
            .saga_support_mut()
            .track_orphan_candidate(&exec_context.saga_type, exec_context.saga_id);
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

/// Live compensation decision using the durable evidence for the exact run.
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
    if evidence.confirmed_undo() {
        return UndoClassification::AlreadyUndone;
    }
    if evidence.rejected_without_effect() {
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
    let support = actor.saga_support_mut();
    support
        .ensure_run_state(&context.saga_type, context.saga_id)
        .state = Some(SagaStateEntry::Compensated(state));
    support.track_orphan_candidate(&context.saga_type, context.saga_id);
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
        if quarantine_run(
            actor,
            who,
            exec_context,
            None,
            None,
            reason.clone(),
            now,
            emit,
        ) {
            return Err(CompensationStart::Quarantined(reason));
        }
        return Err(CompensationStart::Skip);
    }
    read_compensation_entries(actor, who, context, exec_context, now, emit)
}

fn read_compensation_entries<A: SagaStateExt, F: FnMut(SagaChoreographyEvent)>(
    actor: &mut A,
    who: &Who,
    context: &SagaContext,
    exec_context: &SagaContext,
    now: u64,
    emit: &mut F,
) -> Result<Vec<JournalEntry>, CompensationStart> {
    actor
        .saga_store()
        .read_for_saga_type(&context.saga_type, context.saga_id)
        .map_err(|error| {
            let reason: Box<str> =
                format!("undo evidence unavailable before local cache use: {error}").into();
            if quarantine_run(
                actor,
                who,
                exec_context,
                None,
                None,
                reason.clone(),
                now,
                emit,
            ) {
                CompensationStart::Quarantined(reason)
            } else {
                CompensationStart::Skip
            }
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
    let bus = actor.saga_support().bus.clone();
    let check = || {
        bus.as_ref()
            .map_or(Ok(()), |bus| bus.check_compensation_step(exec_context))
    };
    if check().is_err() {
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

    let mut request_already_recorded = analysis.latest_target_comp_request_head == Some(&*who.step);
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
    // initial read. On conflict, refresh the evidence and check for a request
    // another writer has already recorded before falling back to strict writes.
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
                    if check().is_err() {
                        return CompensationStart::Skip;
                    }
                    let current_entries = match read_compensation_entries(
                        actor,
                        who,
                        context,
                        exec_context,
                        now,
                        emit,
                    ) {
                        Ok(entries) => entries,
                        Err(ret) => return ret,
                    };
                    let current = analyze_entries(&current_entries, Some(context));
                    if current.latest_target_comp_request_head == Some(&*who.step) {
                        post_entries = current_entries;
                    } else {
                        if check().is_err() {
                            return CompensationStart::Skip;
                        }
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
                    }
                    request_already_recorded = true;
                    post_analysis = analyze_entries(&post_entries, Some(context));
                    &post_analysis.evidence
                }
                Err(error) => {
                    let reason: Box<str> =
                        format!("compensation intent persistence failed: {error:?}").into();
                    if quarantine_run(
                        actor,
                        who,
                        exec_context,
                        None,
                        None,
                        reason.clone(),
                        now,
                        emit,
                    ) {
                        return CompensationStart::Quarantined(reason);
                    }
                    return CompensationStart::Skip;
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
                if check().is_err() {
                    return CompensationStart::Skip;
                }
                record_already_undone_state(actor, who, context, effective_evidence, now);
                return CompensationStart::Acknowledge;
            }
            UndoClassification::NoEffect => {
                if !request_already_recorded
                    && let Err(error) = actor.record_event_for_run_strict(context, request_event)
                {
                    let reason: Box<str> =
                        format!("compensation request persistence failed: {error:?}").into();
                    if quarantine_run(
                        actor,
                        who,
                        exec_context,
                        None,
                        None,
                        reason.clone(),
                        now,
                        emit,
                    ) {
                        return CompensationStart::Quarantined(reason);
                    }
                    return CompensationStart::Skip;
                }
                if check().is_err() {
                    return CompensationStart::Skip;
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
                    if quarantine_run(
                        actor,
                        who,
                        exec_context,
                        None,
                        None,
                        reason.clone(),
                        now,
                        emit,
                    ) {
                        return CompensationStart::Quarantined(reason);
                    }
                    return CompensationStart::Skip;
                }
                let reason: Box<str> = msg.into();
                if quarantine_run(
                    actor,
                    who,
                    exec_context,
                    None,
                    None,
                    reason.clone(),
                    now,
                    emit,
                ) {
                    return CompensationStart::Quarantined(reason);
                }
                return CompensationStart::Skip;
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
                    if quarantine_run(
                        actor,
                        who,
                        exec_context,
                        None,
                        None,
                        reason.clone(),
                        now,
                        emit,
                    ) {
                        return CompensationStart::Quarantined(reason);
                    }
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
        if check().is_err() {
            return CompensationStart::Skip;
        }
        let persist_res = if !request_already_recorded {
            actor.record_batch_for_run_strict(context, vec![request_event, started_event])
        } else {
            actor.record_event_for_run_strict(context, started_event)
        };
        if let Err(error) = persist_res {
            let reason: Box<str> =
                format!("compensation intent persistence failed: {error:?}").into();
            if quarantine_run(
                actor,
                who,
                exec_context,
                None,
                None,
                reason.clone(),
                now,
                emit,
            ) {
                return CompensationStart::Quarantined(reason);
            }
            return CompensationStart::Skip;
        }
    }

    // A fence can arrive while the local intent is being persisted. Preserve
    // that evidence and never acknowledge an undo that did not run.
    if let Err(reason) = check() {
        let reason: Box<str> = format!("compensation refused before execution: {reason}").into();
        if quarantine_run(
            actor,
            who,
            exec_context,
            None,
            None,
            reason.clone(),
            now,
            emit,
        ) {
            return CompensationStart::Quarantined(reason);
        }
        return CompensationStart::Skip;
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
) -> Result<(), Option<Box<str>>>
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
        if quarantine_run(
            actor,
            who,
            exec_context,
            None,
            None,
            reason.clone(),
            now,
            emit,
        ) {
            return Err(Some(reason));
        }
        return Err(None);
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
    let support = actor.saga_support_mut();
    support
        .ensure_run_state(&context.saga_type, context.saga_id)
        .state = Some(SagaStateEntry::Compensated(state));
    support.track_orphan_candidate(&context.saga_type, context.saga_id);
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
) -> Result<(), Option<Box<str>>>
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
        if quarantine_run(
            actor,
            who,
            exec_context,
            None,
            None,
            reason.clone(),
            now,
            emit,
        ) {
            return Err(Some(reason));
        }
        return Err(None);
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
    actor
        .saga_support_mut()
        .track_orphan_candidate(&exec_context.saga_type, exec_context.saga_id);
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
        if quarantine_run(actor, who, &ctx, None, None, reason.clone(), now, emit) {
            return Notification::Quarantined(reason);
        }
        return Notification::None;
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
        if quarantine_run(actor, who, &ctx, None, None, q_reason.clone(), now, emit) {
            return Notification::Quarantined(q_reason);
        }
        return Notification::None;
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
    actor
        .saga_support_mut()
        .track_orphan_candidate(&exec_context.saga_type, exec_context.saga_id);
    emit(SagaChoreographyEvent::CompensationFailed {
        context: ctx,
        participant_id: who.participant_id.clone(),
        error: reason.clone(),
        is_ambiguous: false,
    });
    Notification::Failed(reason)
}

#[cfg(test)]
mod tests;
