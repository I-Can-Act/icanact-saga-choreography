//! Fluent managed sync/async participant and workflow ingress and panic quarantine.

use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use super::recovery::{panic_message_from_payload, panic_quarantine_reason};
use super::{
    ActiveSagaExecution, ActiveSagaExecutionPhase, HasActiveSagaExecution,
    is_valid_emitted_transition,
};
use crate::helpers::{
    AsyncExec, CatchUnwindFuture, SelfAsyncParticipant, SelfSyncParticipant, SyncExec, Who,
    WorkflowAsyncAdapter, WorkflowSyncAdapter, handle_async_step_core, handle_sync_step_core,
    quarantine_run_local_no_bus,
};
use crate::support::{QuarantinePersistOptions, QuarantinePersistOutcome};
use crate::{
    AsyncSagaParticipant, AsyncSagaWorkflowParticipant, DependencySpec,
    HasAsyncSagaWorkflowParticipants, HasSagaParticipantSupport, HasSagaWorkflowParticipants,
    ParticipantAdmission, ParticipantStore, SagaChoreographyEvent, SagaContext, SagaParticipant,
    SagaParticipantSupport, SagaStateExt, SagaWorkflowParticipant,
};

type NoopActorHook<A> = fn(&mut A, &SagaChoreographyEvent);
type NoopEventHook = fn(&SagaChoreographyEvent);

fn noop_actor_hook<A>(_: &mut A, _: &SagaChoreographyEvent) {}
fn noop_event_hook(_: &SagaChoreographyEvent) {}

fn invoke_actor_hook_contained<A>(
    hook: &mut (impl FnMut(&mut A, &SagaChoreographyEvent) + ?Sized),
    actor: &mut A,
    event: &SagaChoreographyEvent,
    hook_name: &'static str,
) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| hook(actor, event))) {
        let message = panic_message_from_payload(payload.as_ref());
        tracing::error!(
            target: "core::saga",
            event = "saga_ingress_hook_panicked",
            hook = hook_name,
            saga_id = event.context().saga_id.get(),
            saga_type = %event.context().saga_type,
            reason = %message
        );
    }
}

fn invoke_event_hook_contained(
    hook: &mut (impl FnMut(&SagaChoreographyEvent) + ?Sized),
    event: &SagaChoreographyEvent,
    hook_name: &'static str,
) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| hook(event))) {
        let message = panic_message_from_payload(payload.as_ref());
        tracing::error!(
            target: "core::saga",
            event = "saga_ingress_hook_panicked",
            hook = hook_name,
            saga_id = event.context().saga_id.get(),
            saga_type = %event.context().saga_type,
            reason = %message
        );
    }
}

mod private {
    pub trait Sealed {}
}

/// Sealed trait implemented for [`SagaChoreographyEvent`] and
/// [`crate::binding::SagaTellEnvelope`] so handlers can pass either directly
/// into [`SagaIngress`].
pub trait IntoSagaIngressEvent: private::Sealed {
    /// Unwraps this ingress value into its underlying [`SagaChoreographyEvent`].
    fn into_saga_event(self) -> SagaChoreographyEvent;
}

impl private::Sealed for SagaChoreographyEvent {}
impl IntoSagaIngressEvent for SagaChoreographyEvent {
    fn into_saga_event(self) -> SagaChoreographyEvent {
        self
    }
}

impl private::Sealed for crate::binding::SagaTellEnvelope {}
impl IntoSagaIngressEvent for crate::binding::SagaTellEnvelope {
    fn into_saga_event(self) -> SagaChoreographyEvent {
        self.into_event()
    }
}

/// Marker mode for single-participant sync ingress.
pub struct SyncParticipantIngress;
/// Marker mode for multi-workflow sync ingress.
pub struct SyncWorkflowIngress;
/// Marker mode for single-participant async ingress.
pub struct AsyncParticipantIngress;
/// Marker mode for multi-workflow async ingress.
pub struct AsyncWorkflowIngress;

/// Fluent ingress builder unifying attached and detached sync/async participant
/// and workflow choreography event handling.
#[must_use = "SagaIngress does nothing until a terminal handling method is called"]
pub struct SagaIngress<'a, A, K, FT, FE, FI> {
    actor: &'a mut A,
    event: SagaChoreographyEvent,
    _kind: K,
    require_attached_bus: bool,
    on_terminal: FT,
    on_emitted: FE,
    on_invalid: FI,
}

impl<'a, A>
    SagaIngress<'a, A, SyncParticipantIngress, NoopActorHook<A>, NoopActorHook<A>, NoopEventHook>
where
    A: SagaParticipant + SagaStateExt,
{
    /// Starts managed ingress for a single synchronous participant.
    pub fn sync_participant(actor: &'a mut A, event: impl IntoSagaIngressEvent) -> Self {
        Self {
            actor,
            event: event.into_saga_event(),
            _kind: SyncParticipantIngress,
            require_attached_bus: true,
            on_terminal: noop_actor_hook,
            on_emitted: noop_actor_hook,
            on_invalid: noop_event_hook,
        }
    }
}

impl<'a, A>
    SagaIngress<'a, A, SyncWorkflowIngress, NoopActorHook<A>, NoopActorHook<A>, NoopEventHook>
where
    A: HasSagaParticipantSupport + HasSagaWorkflowParticipants + Send + 'static,
{
    /// Starts managed ingress for a synchronous multi-workflow actor.
    pub fn sync_workflow(actor: &'a mut A, event: impl IntoSagaIngressEvent) -> Self {
        Self {
            actor,
            event: event.into_saga_event(),
            _kind: SyncWorkflowIngress,
            require_attached_bus: true,
            on_terminal: noop_actor_hook,
            on_emitted: noop_actor_hook,
            on_invalid: noop_event_hook,
        }
    }
}

impl<'a, A>
    SagaIngress<'a, A, AsyncParticipantIngress, NoopActorHook<A>, NoopActorHook<A>, NoopEventHook>
where
    A: AsyncSagaParticipant + SagaStateExt,
{
    /// Starts managed ingress for a single asynchronous participant.
    pub fn async_participant(actor: &'a mut A, event: impl IntoSagaIngressEvent) -> Self {
        Self {
            actor,
            event: event.into_saga_event(),
            _kind: AsyncParticipantIngress,
            require_attached_bus: true,
            on_terminal: noop_actor_hook,
            on_emitted: noop_actor_hook,
            on_invalid: noop_event_hook,
        }
    }
}

impl<'a, A>
    SagaIngress<'a, A, AsyncWorkflowIngress, NoopActorHook<A>, NoopActorHook<A>, NoopEventHook>
where
    A: HasSagaParticipantSupport + HasAsyncSagaWorkflowParticipants + Send + 'static,
{
    /// Starts managed ingress for an asynchronous multi-workflow actor.
    pub fn async_workflow(actor: &'a mut A, event: impl IntoSagaIngressEvent) -> Self {
        Self {
            actor,
            event: event.into_saga_event(),
            _kind: AsyncWorkflowIngress,
            require_attached_bus: true,
            on_terminal: noop_actor_hook,
            on_emitted: noop_actor_hook,
            on_invalid: noop_event_hook,
        }
    }
}

impl<'a, A, K, FT, FE, FI> SagaIngress<'a, A, K, FT, FE, FI> {
    /// Allows running without an attached bus (for detached unit tests or hook-driven routing).
    pub fn detached(mut self) -> Self {
        self.require_attached_bus = false;
        self
    }

    /// Registers a hook invoked when a terminal event is retained for the run.
    pub fn on_terminal<FT2>(self, on_terminal: FT2) -> SagaIngress<'a, A, K, FT2, FE, FI>
    where
        FT2: FnMut(&mut A, &SagaChoreographyEvent),
    {
        SagaIngress {
            actor: self.actor,
            event: self.event,
            _kind: self._kind,
            require_attached_bus: self.require_attached_bus,
            on_terminal,
            on_emitted: self.on_emitted,
            on_invalid: self.on_invalid,
        }
    }

    /// Registers a hook invoked for each valid emitted event before publication.
    pub fn on_emitted<FE2>(self, on_emitted: FE2) -> SagaIngress<'a, A, K, FT, FE2, FI>
    where
        FE2: FnMut(&mut A, &SagaChoreographyEvent),
    {
        SagaIngress {
            actor: self.actor,
            event: self.event,
            _kind: self._kind,
            require_attached_bus: self.require_attached_bus,
            on_terminal: self.on_terminal,
            on_emitted,
            on_invalid: self.on_invalid,
        }
    }

    /// Registers a hook invoked when an emitted transition or workflow resolution is invalid.
    pub fn on_invalid<FI2>(self, on_invalid: FI2) -> SagaIngress<'a, A, K, FT, FE, FI2>
    where
        FI2: FnMut(&SagaChoreographyEvent),
    {
        SagaIngress {
            actor: self.actor,
            event: self.event,
            _kind: self._kind,
            require_attached_bus: self.require_attached_bus,
            on_terminal: self.on_terminal,
            on_emitted: self.on_emitted,
            on_invalid,
        }
    }
}

impl<'a, A, FT, FE, FI> SagaIngress<'a, A, SyncParticipantIngress, FT, FE, FI>
where
    A: SagaParticipant + SagaStateExt,
    FT: FnMut(&mut A, &SagaChoreographyEvent),
    FE: FnMut(&mut A, &SagaChoreographyEvent),
    FI: FnMut(&SagaChoreographyEvent),
{
    /// Applies the event through the synchronous participant and publishes emitted events.
    pub fn apply(self) {
        apply_sync_with_adapter(
            self.actor,
            &SelfSyncParticipant,
            self.event,
            "participant_ingress_emit_publish_failed",
            IngressHooks {
                apply_terminal: self.on_terminal,
                on_invalid: self.on_invalid,
                on_emitted: self.on_emitted,
                require_attached_bus: self.require_attached_bus,
            },
        );
    }
}

impl<'a, A, FT, FE, FI> SagaIngress<'a, A, SyncWorkflowIngress, FT, FE, FI>
where
    A: HasSagaParticipantSupport + HasSagaWorkflowParticipants + Send + 'static,
    FT: FnMut(&mut A, &SagaChoreographyEvent),
    FE: FnMut(&mut A, &SagaChoreographyEvent),
    FI: FnMut(&SagaChoreographyEvent),
{
    /// Resolves the matching synchronous workflow, applies the event, and publishes emitted events.
    pub fn apply(mut self) {
        let workflow = match workflow_for_event::<A>(&self.event) {
            Ok(Some(workflow)) => workflow,
            Ok(None) => return,
            Err(err) => {
                handle_workflow_resolution_failure(
                    self.actor,
                    &self.event,
                    err,
                    &mut self.on_invalid,
                    self.require_attached_bus,
                );
                return;
            }
        };
        apply_sync_with_adapter(
            self.actor,
            &WorkflowSyncAdapter(workflow),
            self.event,
            "workflow_participant_ingress_emit_publish_failed",
            IngressHooks {
                apply_terminal: self.on_terminal,
                on_invalid: self.on_invalid,
                on_emitted: self.on_emitted,
                require_attached_bus: self.require_attached_bus,
            },
        );
    }
}

impl<'a, A, FT, FE, FI> SagaIngress<'a, A, AsyncParticipantIngress, FT, FE, FI>
where
    A: AsyncSagaParticipant + SagaStateExt,
    FT: FnMut(&mut A, &SagaChoreographyEvent),
    FE: FnMut(&mut A, &SagaChoreographyEvent),
    FI: FnMut(&SagaChoreographyEvent),
{
    /// Applies the event through the asynchronous participant and publishes emitted events.
    pub async fn apply(self) {
        apply_async_with_adapter(
            self.actor,
            &SelfAsyncParticipant,
            self.event,
            "async_participant_ingress_emit_publish_failed",
            IngressHooks {
                apply_terminal: self.on_terminal,
                on_invalid: self.on_invalid,
                on_emitted: self.on_emitted,
                require_attached_bus: self.require_attached_bus,
            },
        )
        .await;
    }
}

impl<'a, A, FT, FE, FI> SagaIngress<'a, A, AsyncWorkflowIngress, FT, FE, FI>
where
    A: HasSagaParticipantSupport + HasAsyncSagaWorkflowParticipants + Send + 'static,
    FT: FnMut(&mut A, &SagaChoreographyEvent),
    FE: FnMut(&mut A, &SagaChoreographyEvent),
    FI: FnMut(&SagaChoreographyEvent),
{
    /// Resolves the matching asynchronous workflow, applies the event, and publishes emitted events.
    pub async fn apply(mut self) {
        let workflow = match async_workflow_for_event::<A>(&self.event) {
            Ok(Some(workflow)) => workflow,
            Ok(None) => return,
            Err(err) => {
                handle_workflow_resolution_failure(
                    self.actor,
                    &self.event,
                    err,
                    &mut self.on_invalid,
                    self.require_attached_bus,
                );
                return;
            }
        };
        apply_async_with_adapter(
            self.actor,
            &WorkflowAsyncAdapter(workflow),
            self.event,
            "async_workflow_participant_ingress_emit_publish_failed",
            IngressHooks {
                apply_terminal: self.on_terminal,
                on_invalid: self.on_invalid,
                on_emitted: self.on_emitted,
                require_attached_bus: self.require_attached_bus,
            },
        )
        .await;
    }
}

struct IngressHooks<FT, FI, FE> {
    apply_terminal: FT,
    on_invalid: FI,
    on_emitted: FE,
    require_attached_bus: bool,
}

#[allow(clippy::too_many_arguments)]
fn check_bus_attached<A, FWho>(
    actor: &mut A,
    event: &SagaChoreographyEvent,
    who: FWho,
    matches_type: bool,
    dependencies: DependencySpec,
    require_attached_bus: bool,
    on_invalid: &mut dyn FnMut(&SagaChoreographyEvent),
) -> bool
where
    A: SagaStateExt,
    FWho: FnOnce(&A) -> Who,
{
    if actor.saga_support().bus.is_some() {
        return true;
    }
    if require_attached_bus {
        if !event.is_terminal() {
            if !matches_type {
                return false;
            }
            let identity = who(actor);
            let relevant = match event {
                SagaChoreographyEvent::SagaStarted { .. } => dependencies.is_on_saga_start(),
                SagaChoreographyEvent::StepCompleted { context, .. } => match dependencies {
                    DependencySpec::OnSagaStart => false,
                    DependencySpec::After(step) => context.step_name.as_ref() == step,
                    DependencySpec::AnyOf(steps) | DependencySpec::AllOf(steps) => {
                        steps.contains(&context.step_name.as_ref())
                    }
                },
                SagaChoreographyEvent::CompensationRequested {
                    steps_to_compensate,
                    ..
                } => steps_to_compensate
                    .first()
                    .is_some_and(|head| head.as_ref() == identity.step.as_ref()),
                _ => false,
            };
            if !relevant {
                return false;
            }
            if matches!(
                actor.inspect_participant_event_strict(event.context()),
                Ok(ParticipantAdmission::TerminalReplay { .. }
                    | ParticipantAdmission::StaleRun { .. }
                    | ParticipantAdmission::ActiveRunReuse { .. }
                    | ParticipantAdmission::QuarantinedReuse { .. })
            ) {
                return false;
            }
            tracing::error!(
                target: "core::saga",
                event = "saga_ingress_bus_not_attached_fail_closed",
                saga_id = event.context().saga_id.get(),
                saga_type = %event.context().saga_type,
                event_type = event.event_type()
            );
            quarantine_run_local_no_bus(
                actor,
                &identity,
                event.context(),
                "saga bus is not attached; ingress failed closed".into(),
                &mut |ev| invoke_event_hook_contained(on_invalid, ev, "on_invalid"),
            );
            return false;
        }
        tracing::warn!(
            target: "core::saga",
            event = "saga_ingress_bus_not_attached_terminal",
            saga_id = event.context().saga_id.get(),
            saga_type = %event.context().saga_type,
            event_type = event.event_type()
        );
    } else {
        tracing::debug!(
            target: "core::saga",
            event = "saga_ingress_detached_hooks_mode",
            saga_id = event.context().saga_id.get(),
            saga_type = %event.context().saga_type,
            event_type = event.event_type()
        );
    }
    true
}

fn apply_sync_with_adapter<A, Ad, FT, FI, FE>(
    actor: &mut A,
    adapter: &Ad,
    event: SagaChoreographyEvent,
    failure_event: &'static str,
    mut hooks: IngressHooks<FT, FI, FE>,
) where
    A: SagaStateExt,
    Ad: SyncExec<A>,
    FT: FnMut(&mut A, &SagaChoreographyEvent),
    FI: FnMut(&SagaChoreographyEvent),
    FE: FnMut(&mut A, &SagaChoreographyEvent),
{
    let matches_type = adapter.matches_saga_type(actor, event.context().saga_type.as_ref());
    let dependencies = adapter.depends_on(actor);
    if !check_bus_attached(
        actor,
        &event,
        |a| adapter.who(a),
        matches_type,
        dependencies,
        hooks.require_attached_bus,
        &mut hooks.on_invalid,
    ) {
        return;
    }
    let mut emitted = Vec::new();
    let terminal_event = event.is_terminal().then(|| event.clone());
    let retained = handle_sync_step_core(
        actor,
        adapter,
        event,
        |next_event| emitted.push(next_event),
        |actor, start| {
            publish_workflow_step_started(
                actor,
                start,
                &mut hooks.on_invalid,
                &mut hooks.on_emitted,
                hooks.require_attached_bus,
            )
        },
    );
    finalize_saga_ingress(
        actor,
        retained,
        terminal_event.as_ref(),
        emitted,
        failure_event,
        hooks,
    );
}

async fn apply_async_with_adapter<A, Ad, FT, FI, FE>(
    actor: &mut A,
    adapter: &Ad,
    event: SagaChoreographyEvent,
    failure_event: &'static str,
    mut hooks: IngressHooks<FT, FI, FE>,
) where
    A: SagaStateExt,
    Ad: AsyncExec<A>,
    FT: FnMut(&mut A, &SagaChoreographyEvent),
    FI: FnMut(&SagaChoreographyEvent),
    FE: FnMut(&mut A, &SagaChoreographyEvent),
{
    let matches_type = adapter.matches_saga_type(actor, event.context().saga_type.as_ref());
    let dependencies = adapter.depends_on(actor);
    if !check_bus_attached(
        actor,
        &event,
        |a| adapter.who(a),
        matches_type,
        dependencies,
        hooks.require_attached_bus,
        &mut hooks.on_invalid,
    ) {
        return;
    }
    let mut emitted = Vec::new();
    let terminal_event = event.is_terminal().then(|| event.clone());
    let retained = handle_async_step_core(
        actor,
        adapter,
        event,
        |next_event| emitted.push(next_event),
        |actor, start| {
            publish_workflow_step_started(
                actor,
                start,
                &mut hooks.on_invalid,
                &mut hooks.on_emitted,
                hooks.require_attached_bus,
            )
        },
    )
    .await;
    finalize_saga_ingress(
        actor,
        retained,
        terminal_event.as_ref(),
        emitted,
        failure_event,
        hooks,
    );
}

fn finalize_saga_ingress<A, FT, FI, FE>(
    actor: &mut A,
    retained: bool,
    terminal_event: Option<&SagaChoreographyEvent>,
    emitted: Vec<SagaChoreographyEvent>,
    failure_event: &'static str,
    mut hooks: IngressHooks<FT, FI, FE>,
) where
    A: HasSagaParticipantSupport,
    FT: FnMut(&mut A, &SagaChoreographyEvent),
    FI: FnMut(&SagaChoreographyEvent),
    FE: FnMut(&mut A, &SagaChoreographyEvent),
{
    if retained && let Some(term) = terminal_event {
        invoke_actor_hook_contained(&mut hooks.apply_terminal, actor, term, "on_terminal");
    }

    publish_emitted(
        actor,
        emitted,
        failure_event,
        hooks.on_invalid,
        hooks.on_emitted,
        hooks.require_attached_bus,
    );
}

fn resolve_single_workflow<A, W: ?Sized>(
    workflows: &'static [&'static W],
    saga_type: &str,
    label: &str,
    matches_type: impl Fn(&W, &str) -> bool,
) -> Result<Option<&'static W>, String> {
    let mut matches = workflows
        .iter()
        .copied()
        .filter(|&workflow| matches_type(workflow, saga_type));
    let selected = matches.next();
    if matches.next().is_some() {
        return Err(format!(
            "ambiguous {label} registration for saga_type={} on actor type={}",
            saga_type,
            std::any::type_name::<A>()
        ));
    }
    Ok(selected)
}

pub(super) fn workflow_for_event<A>(
    event: &SagaChoreographyEvent,
) -> Result<Option<&'static dyn SagaWorkflowParticipant<A>>, String>
where
    A: HasSagaWorkflowParticipants,
{
    resolve_single_workflow::<A, dyn SagaWorkflowParticipant<A>>(
        A::saga_workflows(),
        event.context().saga_type.as_ref(),
        "workflow",
        |workflow, saga_type| workflow.saga_types().contains(&saga_type),
    )
}

fn async_workflow_for_event<A>(
    event: &SagaChoreographyEvent,
) -> Result<Option<&'static dyn AsyncSagaWorkflowParticipant<A>>, String>
where
    A: HasAsyncSagaWorkflowParticipants,
{
    resolve_single_workflow::<A, dyn AsyncSagaWorkflowParticipant<A>>(
        A::async_saga_workflows(),
        event.context().saga_type.as_ref(),
        "async workflow",
        |workflow, saga_type| workflow.saga_types().contains(&saga_type),
    )
}

pub(super) fn handle_workflow_resolution_failure<A>(
    actor: &mut A,
    event: &SagaChoreographyEvent,
    err: String,
    on_invalid_transition: &mut impl FnMut(&SagaChoreographyEvent),
    require_attached_bus: bool,
) where
    A: HasSagaParticipantSupport,
{
    if event.is_terminal() {
        return;
    }
    let step: Box<str> = if event.context().step_name.as_ref() == crate::TERMINAL_RESOLVER_STEP {
        match event {
            SagaChoreographyEvent::CompensationRequested {
                steps_to_compensate,
                ..
            } => steps_to_compensate
                .first()
                .cloned()
                .unwrap_or_else(|| "workflow_resolution".into()),
            _ => "workflow_resolution".into(),
        }
    } else {
        event.context().step_name.clone()
    };
    let mut quarantine_context = event.context().clone();
    quarantine_context.step_name = step.clone();
    let quarantine = SagaChoreographyEvent::SagaQuarantined {
        context: quarantine_context,
        reason: format!("workflow_participant_resolution_failed: {err}").into(),
        step: step.clone(),
        participant_id: step,
    };
    invoke_event_hook_contained(on_invalid_transition, &quarantine, "on_invalid");
    if let Some(bus) = actor.saga_support().bus.as_ref() {
        let q_ctx = quarantine.context().clone();
        match bus.publish_strict(quarantine) {
            Ok(stats) => {
                actor
                    .saga_support()
                    .mark_quarantine_published_if_delivered(&q_ctx, stats.delivered);
            }
            Err(publish_err) => {
                tracing::error!(
                    target: "core::saga",
                    event = "workflow_resolution_failure_publish_failed",
                    error = ?publish_err
                );
            }
        }
    } else if require_attached_bus {
        warn_bus_not_attached(&quarantine);
    }
}

fn warn_bus_not_attached(event: &SagaChoreographyEvent) {
    tracing::error!(
        target: "core::saga",
        event = "saga_ingress_bus_not_attached",
        saga_id = event.context().saga_id.get(),
        saga_type = %event.context().saga_type,
        event_type = event.event_type()
    );
}

/// Validates, hooks and strictly publishes what a handled event emitted. Managed
/// `StepStarted` events were already published before the work and are skipped.
fn publish_emitted<A>(
    actor: &mut A,
    emitted: Vec<SagaChoreographyEvent>,
    failure_event: &'static str,
    mut on_invalid_transition: impl FnMut(&SagaChoreographyEvent),
    mut on_emitted_transition: impl FnMut(&mut A, &SagaChoreographyEvent),
    require_attached_bus: bool,
) where
    A: HasSagaParticipantSupport,
{
    let saga_bus = actor.saga_support().bus.clone();
    for next_event in emitted {
        let state = actor.saga_support().saga_state_for_type(
            &next_event.context().saga_type,
            next_event.context().saga_id,
        );
        if !is_valid_emitted_transition(state, &next_event) {
            invoke_event_hook_contained(&mut on_invalid_transition, &next_event, "on_invalid");
            continue;
        }

        if matches!(next_event, SagaChoreographyEvent::StepStarted { .. }) {
            continue;
        }

        if let Some(bus) = &saga_bus {
            let is_quarantine = matches!(next_event, SagaChoreographyEvent::SagaQuarantined { .. });
            let ctx = next_event.context().clone();
            match bus.publish_strict(next_event.clone()) {
                Ok(stats) => {
                    if is_quarantine {
                        actor
                            .saga_support()
                            .mark_quarantine_published_if_delivered(&ctx, stats.delivered);
                    }
                    invoke_actor_hook_contained(
                        &mut on_emitted_transition,
                        actor,
                        &next_event,
                        "on_emitted",
                    );
                }
                Err(err) => {
                    tracing::error!(target: "core::saga", event = failure_event, error = ?err);
                }
            }
        } else if require_attached_bus {
            warn_bus_not_attached(&next_event);
        } else {
            invoke_actor_hook_contained(
                &mut on_emitted_transition,
                actor,
                &next_event,
                "on_emitted",
            );
        }
    }
}

/// Validates, hooks and strictly publishes a managed step's `StepStarted` before
/// its business work. `Err` means the start is not visible: the work must not run.
fn publish_workflow_step_started<A>(
    actor: &mut A,
    start: SagaChoreographyEvent,
    on_invalid_transition: &mut dyn FnMut(&SagaChoreographyEvent),
    on_emitted_transition: &mut dyn FnMut(&mut A, &SagaChoreographyEvent),
    require_attached_bus: bool,
) -> Result<(), Box<str>>
where
    A: HasSagaParticipantSupport,
{
    let state = actor
        .saga_support()
        .saga_state_for_type(&start.context().saga_type, start.context().saga_id);
    if !is_valid_emitted_transition(state, &start) {
        invoke_event_hook_contained(on_invalid_transition, &start, "on_invalid");
        return Err("step start is not a valid transition; effect not run".into());
    }
    let Some(bus) = actor.saga_support().bus.clone() else {
        if require_attached_bus {
            warn_bus_not_attached(&start);
            return Err("saga bus is not attached; effect not run".into());
        }
        invoke_actor_hook_contained(on_emitted_transition, actor, &start, "on_emitted");
        return Ok(());
    };
    bus.publish_strict(start.clone())
        .map_err(|error| -> Box<str> {
            format!("step start publication failed; effect not run: {error:?}").into()
        })?;
    invoke_actor_hook_contained(on_emitted_transition, actor, &start, "on_emitted");
    Ok(())
}

struct ActiveSlotCancelGuard(Option<Arc<AtomicBool>>);

impl ActiveSlotCancelGuard {
    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for ActiveSlotCancelGuard {
    fn drop(&mut self) {
        if let Some(flag) = self.0.take() {
            flag.store(true, Ordering::Release);
        }
    }
}

/// Runs a synchronous participant or workflow phase under a panic boundary that
/// durably quarantines the active saga run and re-unwinds.
pub fn run_phase_quarantined<A, R, F>(
    actor: &mut A,
    context: &SagaContext,
    phase: ActiveSagaExecutionPhase,
    identity: (&str, impl Into<Box<str>>),
    run: F,
) -> R
where
    A: HasSagaParticipantSupport + HasActiveSagaExecution,
    F: FnOnce(&mut A) -> R,
{
    actor.saga_support_mut().reconcile_cancelled_async();
    if actor
        .active_saga_execution_slot()
        .as_ref()
        .is_some_and(ActiveSagaExecution::is_cancelled)
    {
        *actor.active_saga_execution_slot() = None;
    }
    *actor.active_saga_execution_slot() = Some(ActiveSagaExecution::new(context.clone(), phase));

    let result = catch_unwind(AssertUnwindSafe(|| run(actor)));

    *actor.active_saga_execution_slot() = None;

    match result {
        Ok(out) => out,
        Err(panic_payload) => {
            publish_active_saga_panic_quarantine(
                actor.saga_support_mut(),
                context,
                phase,
                panic_payload.as_ref(),
                identity.0,
                identity.1.into(),
            );
            resume_unwind(panic_payload);
        }
    }
}

/// Runs an asynchronous participant or workflow phase under a panic and drop-cancellation
/// boundary that durably quarantines the active saga run and re-unwinds.
/// Does not require `Fut: Unpin`.
pub async fn run_async_phase_quarantined<A, R, F, Fut>(
    actor: &mut A,
    context: &SagaContext,
    phase: ActiveSagaExecutionPhase,
    identity: (&str, impl Into<Box<str>>),
    run: F,
) -> R
where
    A: HasSagaParticipantSupport + HasActiveSagaExecution,
    F: FnOnce(&mut A) -> Fut,
    Fut: Future<Output = R>,
{
    let participant_id: Box<str> = identity.1.into();
    let cancel_phase = match phase {
        ActiveSagaExecutionPhase::StepExecution => crate::support::AsyncCancelPhase::Step,
        ActiveSagaExecutionPhase::CompensationExecution => {
            crate::support::AsyncCancelPhase::Compensation
        }
    };
    let mut async_guard = actor.saga_support_mut().arm_async_in_flight_with_phase(
        context,
        Some(participant_id.clone()),
        cancel_phase,
    );
    if actor
        .active_saga_execution_slot()
        .as_ref()
        .is_some_and(ActiveSagaExecution::is_cancelled)
    {
        *actor.active_saga_execution_slot() = None;
    }
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut slot_guard = ActiveSlotCancelGuard(Some(Arc::clone(&cancelled)));
    *actor.active_saga_execution_slot() = Some(ActiveSagaExecution::with_cancellation(
        context.clone(),
        phase,
        cancelled,
    ));

    let result = match catch_unwind(AssertUnwindSafe(|| run(actor))) {
        Ok(fut) => CatchUnwindFuture(std::pin::pin!(fut)).await,
        Err(panic_payload) => Err(panic_payload),
    };

    slot_guard.disarm();
    async_guard.disarm_and_clear(actor.saga_support_mut());
    *actor.active_saga_execution_slot() = None;

    match result {
        Ok(out) => out,
        Err(panic_payload) => {
            publish_active_saga_panic_quarantine(
                actor.saga_support_mut(),
                context,
                phase,
                panic_payload.as_ref(),
                identity.0,
                participant_id,
            );
            resume_unwind(panic_payload);
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn record_and_emit_active_panic_quarantine<A, F>(
    actor: &mut A,
    context: &SagaContext,
    phase: ActiveSagaExecutionPhase,
    panic_payload: &(dyn std::any::Any + Send),
    step_name: &str,
    participant_id: Box<str>,
    override_completed: bool,
    emit: &mut F,
) where
    A: HasSagaParticipantSupport,
    F: FnMut(SagaChoreographyEvent),
{
    if let Some(emitted) = persist_and_publish_active_panic_quarantine(
        actor.saga_support_mut(),
        context,
        phase,
        panic_payload,
        step_name,
        participant_id,
        override_completed,
    ) {
        emit(emitted);
    }
}

/// Persists a panic quarantine record for the active run and strictly publishes it if a bus is attached.
pub fn publish_active_saga_panic_quarantine<S>(
    saga: &mut SagaParticipantSupport<S>,
    context: &SagaContext,
    phase: ActiveSagaExecutionPhase,
    panic_payload: &(dyn std::any::Any + Send),
    step_name: &str,
    participant_id: Box<str>,
) where
    S: ParticipantStore,
{
    let _ = persist_and_publish_active_panic_quarantine(
        saga,
        context,
        phase,
        panic_payload,
        step_name,
        participant_id,
        false,
    );
}

#[allow(clippy::too_many_arguments)]
fn persist_and_publish_active_panic_quarantine<S>(
    saga: &mut SagaParticipantSupport<S>,
    context: &SagaContext,
    phase: ActiveSagaExecutionPhase,
    panic_payload: &(dyn std::any::Any + Send),
    step_name: &str,
    participant_id: Box<str>,
    override_completed: bool,
) -> Option<SagaChoreographyEvent>
where
    S: ParticipantStore,
{
    let message = panic_message_from_payload(panic_payload);
    let reason = panic_quarantine_reason(phase, message.as_ref());
    let now = SagaContext::now_millis();

    let volatile_completed_exact_run = saga
        .run_state(&context.saga_type, context.saga_id)
        .is_some_and(|run| {
            run.terminal_latched
                && run.terminal_completed
                && !run.quarantined
                && run.run_started_at_millis == Some(context.saga_started_at_millis)
        });

    let read_result = saga
        .store
        .read_for_saga_type(&context.saga_type, context.saga_id);
    let entries = match read_result {
        Ok(entries) => Some(entries),
        Err(ref err) if !override_completed && volatile_completed_exact_run => {
            // PB-10: Volatile state proves this exact run already committed Completed
            // (e.g. panic inside post-commit `on_saga_completed` observer hook) and the
            // journal read failed transiently; do NOT falsely quarantine a completed run.
            tracing::warn!(
                target: "core::saga",
                event = "panic_quarantine_skipped_volatile_completed_on_read_error",
                saga_id = context.saga_id.get(),
                saga_type = %context.saga_type,
                read_error = %err,
                reason = %reason
            );
            return None;
        }
        Err(_) => None,
    };
    let analysis = entries
        .as_deref()
        .map(|e| crate::state_ext::analyze_entries(e, Some(context)));

    let outcome = saga.quarantine_support_run(
        context,
        &reason,
        now,
        QuarantinePersistOptions {
            loaded_entries: entries.as_deref(),
            loaded_analysis: analysis.as_ref(),
            include_terminal_tombstone: true,
            resolved_execution_id: None,
            strict_persistence: false,
            override_completed,
            log_event_prefix: "panic_quarantine_journal",
        },
    );
    if matches!(
        outcome,
        Ok(QuarantinePersistOutcome::SkippedAlreadyCompleted)
    ) {
        tracing::warn!(
            target: "core::saga",
            event = "panic_quarantine_skipped_completed_tombstone",
            saga_id = context.saga_id.get(),
            saga_type = %context.saga_type,
            reason = %reason
        );
        return None;
    }

    let normalized_step: Box<str> =
        if !step_name.is_empty() && step_name != crate::TERMINAL_RESOLVER_STEP {
            step_name.into()
        } else {
            "active_panic".into()
        };
    let mut q_ctx = context.clone();
    if q_ctx.step_name.as_ref() == crate::TERMINAL_RESOLVER_STEP {
        q_ctx.step_name = normalized_step.clone();
    }
    let normalized_participant_id =
        if participant_id.is_empty() || participant_id.as_ref() == crate::TERMINAL_RESOLVER_STEP {
            if !q_ctx.step_name.is_empty() {
                q_ctx.step_name.clone()
            } else {
                normalized_step.clone()
            }
        } else {
            participant_id
        };
    let emitted = SagaChoreographyEvent::SagaQuarantined {
        context: q_ctx,
        reason,
        step: normalized_step,
        participant_id: normalized_participant_id,
    };

    if let Some(bus) = &saga.bus {
        match bus.publish_strict(emitted.clone()) {
            Ok(stats) => saga.mark_quarantine_published_if_delivered(context, stats.delivered),
            Err(err) => {
                tracing::error!(
                    target: "core::saga",
                    event = "panic_quarantine_publish_failed",
                    saga_id = context.saga_id.get(),
                    error = ?err
                );
            }
        }
    }

    Some(emitted)
}
