//! Managed sync/async participant and workflow ingress and panic quarantine.

use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use super::recovery::{panic_message_from_payload, panic_quarantine_reason};
use super::{
    ActiveSagaExecution, ActiveSagaExecutionPhase, HasActiveSagaExecution,
    PANIC_QUARANTINE_PUBLISH_KEY, is_valid_emitted_transition,
};
use crate::helpers::{
    CatchUnwindFuture, Who, build_quarantine_batch_from_entries, quarantine_run_local_no_bus,
};
use crate::{
    AsyncSagaParticipant, AsyncSagaWorkflowParticipant, DependencySpec,
    HasAsyncSagaWorkflowParticipants, HasSagaParticipantSupport, HasSagaWorkflowParticipants,
    ParticipantAdmission, ParticipantStore, SagaChoreographyEvent, SagaContext, SagaParticipant,
    SagaParticipantSupport, SagaStateEntry, SagaStateExt, SagaWorkflowParticipant,
};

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
                on_invalid,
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
        (hooks.apply_terminal)(actor, term);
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

pub fn apply_sync_participant_saga_ingress<P, FApplyTerminal, FOnInvalid>(
    participant: &mut P,
    event: SagaChoreographyEvent,
    apply_terminal_side_effects: FApplyTerminal,
    on_invalid_transition: FOnInvalid,
) where
    P: SagaParticipant + SagaStateExt,
    FApplyTerminal: FnMut(&mut P, &SagaChoreographyEvent),
    FOnInvalid: FnMut(&SagaChoreographyEvent),
{
    apply_sync_participant_saga_ingress_inner(
        participant,
        event,
        apply_terminal_side_effects,
        on_invalid_transition,
        |_participant, _event| {},
        true,
    );
}

pub fn apply_sync_participant_saga_ingress_with_hooks<P, FApplyTerminal, FOnInvalid, FOnEmitted>(
    participant: &mut P,
    event: SagaChoreographyEvent,
    apply_terminal_side_effects: FApplyTerminal,
    on_invalid_transition: FOnInvalid,
    on_emitted_transition: FOnEmitted,
) where
    P: SagaParticipant + SagaStateExt,
    FApplyTerminal: FnMut(&mut P, &SagaChoreographyEvent),
    FOnInvalid: FnMut(&SagaChoreographyEvent),
    FOnEmitted: FnMut(&mut P, &SagaChoreographyEvent),
{
    apply_sync_participant_saga_ingress_inner(
        participant,
        event,
        apply_terminal_side_effects,
        on_invalid_transition,
        on_emitted_transition,
        false,
    );
}

fn apply_sync_participant_saga_ingress_inner<P, FApplyTerminal, FOnInvalid, FOnEmitted>(
    participant: &mut P,
    event: SagaChoreographyEvent,
    apply_terminal_side_effects: FApplyTerminal,
    mut on_invalid_transition: FOnInvalid,
    mut on_emitted_transition: FOnEmitted,
    require_attached_bus: bool,
) where
    P: SagaParticipant + SagaStateExt,
    FApplyTerminal: FnMut(&mut P, &SagaChoreographyEvent),
    FOnInvalid: FnMut(&SagaChoreographyEvent),
    FOnEmitted: FnMut(&mut P, &SagaChoreographyEvent),
{
    let matches_type = participant
        .saga_types()
        .contains(&event.context().saga_type.as_ref());
    let dependencies = participant.depends_on();
    if !check_bus_attached(
        participant,
        &event,
        Who::sync,
        matches_type,
        dependencies,
        require_attached_bus,
        &mut on_invalid_transition,
    ) {
        return;
    }
    let mut emitted = Vec::new();
    let terminal_event = event.is_terminal().then(|| event.clone());
    let retained = crate::helpers::handle_saga_event_core(
        participant,
        event,
        |next_event| emitted.push(next_event),
        |actor, start| {
            publish_workflow_step_started(
                actor,
                start,
                &mut on_invalid_transition,
                &mut on_emitted_transition,
                require_attached_bus,
            )
        },
    );
    finalize_saga_ingress(
        participant,
        retained,
        terminal_event.as_ref(),
        emitted,
        "participant_ingress_emit_publish_failed",
        IngressHooks {
            apply_terminal: apply_terminal_side_effects,
            on_invalid: on_invalid_transition,
            on_emitted: on_emitted_transition,
            require_attached_bus,
        },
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

fn handle_workflow_resolution_failure<A>(
    actor: &mut A,
    event: &SagaChoreographyEvent,
    err: String,
    on_invalid_transition: &mut impl FnMut(&SagaChoreographyEvent),
    require_attached_bus: bool,
) where
    A: HasSagaParticipantSupport,
{
    let framework_failure = SagaChoreographyEvent::SagaFailed {
        context: event
            .context()
            .next_step(crate::TERMINAL_RESOLVER_STEP.into()),
        reason: format!("workflow_participant_resolution_failed: {err}").into(),
        failure: None,
    };
    on_invalid_transition(&framework_failure);
    if let Some(bus) = actor.saga_support().bus.as_ref() {
        if let Err(publish_err) = bus.publish_strict(framework_failure) {
            tracing::error!(
                target: "core::saga",
                event = "workflow_resolution_failure_publish_failed",
                error = ?publish_err
            );
        }
    } else if require_attached_bus {
        warn_bus_not_attached(&framework_failure);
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

pub fn apply_sync_workflow_participant_saga_ingress<A, FApplyTerminal, FOnInvalid>(
    actor: &mut A,
    event: SagaChoreographyEvent,
    apply_terminal_side_effects: FApplyTerminal,
    on_invalid_transition: FOnInvalid,
) where
    A: HasSagaParticipantSupport + HasSagaWorkflowParticipants + Send + 'static,
    FApplyTerminal: FnMut(&mut A, &SagaChoreographyEvent),
    FOnInvalid: FnMut(&SagaChoreographyEvent),
{
    apply_sync_workflow_participant_saga_ingress_inner(
        actor,
        event,
        apply_terminal_side_effects,
        on_invalid_transition,
        |_actor, _event| {},
        true,
    );
}

pub fn apply_sync_workflow_participant_saga_ingress_with_hooks<
    A,
    FApplyTerminal,
    FOnInvalid,
    FOnEmitted,
>(
    actor: &mut A,
    event: SagaChoreographyEvent,
    apply_terminal_side_effects: FApplyTerminal,
    on_invalid_transition: FOnInvalid,
    on_emitted_transition: FOnEmitted,
) where
    A: HasSagaParticipantSupport + HasSagaWorkflowParticipants + Send + 'static,
    FApplyTerminal: FnMut(&mut A, &SagaChoreographyEvent),
    FOnInvalid: FnMut(&SagaChoreographyEvent),
    FOnEmitted: FnMut(&mut A, &SagaChoreographyEvent),
{
    apply_sync_workflow_participant_saga_ingress_inner(
        actor,
        event,
        apply_terminal_side_effects,
        on_invalid_transition,
        on_emitted_transition,
        false,
    );
}

fn apply_sync_workflow_participant_saga_ingress_inner<A, FApplyTerminal, FOnInvalid, FOnEmitted>(
    actor: &mut A,
    event: SagaChoreographyEvent,
    apply_terminal_side_effects: FApplyTerminal,
    mut on_invalid_transition: FOnInvalid,
    mut on_emitted_transition: FOnEmitted,
    require_attached_bus: bool,
) where
    A: HasSagaParticipantSupport + HasSagaWorkflowParticipants + Send + 'static,
    FApplyTerminal: FnMut(&mut A, &SagaChoreographyEvent),
    FOnInvalid: FnMut(&SagaChoreographyEvent),
    FOnEmitted: FnMut(&mut A, &SagaChoreographyEvent),
{
    let workflow = match workflow_for_event::<A>(&event) {
        Ok(Some(workflow)) => workflow,
        Ok(None) => return,
        Err(err) => {
            handle_workflow_resolution_failure(
                actor,
                &event,
                err,
                &mut on_invalid_transition,
                require_attached_bus,
            );
            return;
        }
    };
    if !check_bus_attached(
        actor,
        &event,
        |_| Who::from_parts(workflow.step_name(), workflow.participant_id_owned()),
        true,
        workflow.depends_on(),
        require_attached_bus,
        &mut on_invalid_transition,
    ) {
        return;
    }

    let mut emitted = Vec::new();
    let mut publish_start = |actor: &mut A, start: SagaChoreographyEvent| {
        publish_workflow_step_started(
            actor,
            start,
            &mut on_invalid_transition,
            &mut on_emitted_transition,
            require_attached_bus,
        )
    };
    let terminal_event = event.is_terminal().then(|| event.clone());
    let retained = crate::helpers::handle_workflow_saga_event_with_emit(
        actor,
        workflow,
        event,
        |next_event| emitted.push(next_event),
        &mut publish_start,
    );
    finalize_saga_ingress(
        actor,
        retained,
        terminal_event.as_ref(),
        emitted,
        "workflow_participant_ingress_emit_publish_failed",
        IngressHooks {
            apply_terminal: apply_terminal_side_effects,
            on_invalid: on_invalid_transition,
            on_emitted: on_emitted_transition,
            require_attached_bus,
        },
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
            on_invalid_transition(&next_event);
            continue;
        }

        if matches!(next_event, SagaChoreographyEvent::StepStarted { .. }) {
            continue;
        }
        on_emitted_transition(actor, &next_event);

        if let Some(bus) = &saga_bus {
            if let Err(err) = bus.publish_strict(next_event) {
                tracing::error!(target: "core::saga", event = failure_event, error = ?err);
            }
        } else if require_attached_bus {
            warn_bus_not_attached(&next_event);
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
        on_invalid_transition(&start);
        return Err("step start is not a valid transition; effect not run".into());
    }
    on_emitted_transition(actor, &start);
    let Some(bus) = actor.saga_support().bus.clone() else {
        if require_attached_bus {
            warn_bus_not_attached(&start);
            return Err("saga bus is not attached; effect not run".into());
        }
        return Ok(());
    };
    bus.publish_strict(start)
        .map(|_| ())
        .map_err(|error| format!("step start publication failed; effect not run: {error:?}").into())
}

pub async fn apply_async_participant_saga_ingress<P, FApplyTerminal, FOnInvalid>(
    participant: &mut P,
    event: SagaChoreographyEvent,
    apply_terminal_side_effects: FApplyTerminal,
    on_invalid_transition: FOnInvalid,
) where
    P: AsyncSagaParticipant + SagaStateExt,
    FApplyTerminal: FnMut(&mut P, &SagaChoreographyEvent),
    FOnInvalid: FnMut(&SagaChoreographyEvent),
{
    apply_async_participant_saga_ingress_inner(
        participant,
        event,
        apply_terminal_side_effects,
        on_invalid_transition,
        |_participant, _event| {},
        true,
    )
    .await;
}

pub async fn apply_async_participant_saga_ingress_with_hooks<
    P,
    FApplyTerminal,
    FOnInvalid,
    FOnEmitted,
>(
    participant: &mut P,
    event: SagaChoreographyEvent,
    apply_terminal_side_effects: FApplyTerminal,
    on_invalid_transition: FOnInvalid,
    on_emitted_transition: FOnEmitted,
) where
    P: AsyncSagaParticipant + SagaStateExt,
    FApplyTerminal: FnMut(&mut P, &SagaChoreographyEvent),
    FOnInvalid: FnMut(&SagaChoreographyEvent),
    FOnEmitted: FnMut(&mut P, &SagaChoreographyEvent),
{
    apply_async_participant_saga_ingress_inner(
        participant,
        event,
        apply_terminal_side_effects,
        on_invalid_transition,
        on_emitted_transition,
        false,
    )
    .await;
}

async fn apply_async_participant_saga_ingress_inner<P, FApplyTerminal, FOnInvalid, FOnEmitted>(
    participant: &mut P,
    event: SagaChoreographyEvent,
    apply_terminal_side_effects: FApplyTerminal,
    mut on_invalid_transition: FOnInvalid,
    mut on_emitted_transition: FOnEmitted,
    require_attached_bus: bool,
) where
    P: AsyncSagaParticipant + SagaStateExt,
    FApplyTerminal: FnMut(&mut P, &SagaChoreographyEvent),
    FOnInvalid: FnMut(&SagaChoreographyEvent),
    FOnEmitted: FnMut(&mut P, &SagaChoreographyEvent),
{
    let matches_type = participant
        .saga_types()
        .contains(&event.context().saga_type.as_ref());
    let dependencies = participant.depends_on();
    if !check_bus_attached(
        participant,
        &event,
        Who::asynchronous,
        matches_type,
        dependencies,
        require_attached_bus,
        &mut on_invalid_transition,
    ) {
        return;
    }
    let mut emitted = Vec::new();
    let terminal_event = event.is_terminal().then(|| event.clone());
    let retained = crate::helpers::handle_async_saga_event_core(
        participant,
        event,
        |next_event| emitted.push(next_event),
        |actor, start| {
            publish_workflow_step_started(
                actor,
                start,
                &mut on_invalid_transition,
                &mut on_emitted_transition,
                require_attached_bus,
            )
        },
    )
    .await;
    finalize_saga_ingress(
        participant,
        retained,
        terminal_event.as_ref(),
        emitted,
        "async_participant_ingress_emit_publish_failed",
        IngressHooks {
            apply_terminal: apply_terminal_side_effects,
            on_invalid: on_invalid_transition,
            on_emitted: on_emitted_transition,
            require_attached_bus,
        },
    );
}

pub async fn apply_async_workflow_participant_saga_ingress<A, FApplyTerminal, FOnInvalid>(
    actor: &mut A,
    event: SagaChoreographyEvent,
    apply_terminal_side_effects: FApplyTerminal,
    on_invalid_transition: FOnInvalid,
) where
    A: HasSagaParticipantSupport + HasAsyncSagaWorkflowParticipants + Send + 'static,
    FApplyTerminal: FnMut(&mut A, &SagaChoreographyEvent),
    FOnInvalid: FnMut(&SagaChoreographyEvent),
{
    apply_async_workflow_participant_saga_ingress_inner(
        actor,
        event,
        apply_terminal_side_effects,
        on_invalid_transition,
        |_actor, _event| {},
        true,
    )
    .await;
}

pub async fn apply_async_workflow_participant_saga_ingress_with_hooks<
    A,
    FApplyTerminal,
    FOnInvalid,
    FOnEmitted,
>(
    actor: &mut A,
    event: SagaChoreographyEvent,
    apply_terminal_side_effects: FApplyTerminal,
    on_invalid_transition: FOnInvalid,
    on_emitted_transition: FOnEmitted,
) where
    A: HasSagaParticipantSupport + HasAsyncSagaWorkflowParticipants + Send + 'static,
    FApplyTerminal: FnMut(&mut A, &SagaChoreographyEvent),
    FOnInvalid: FnMut(&SagaChoreographyEvent),
    FOnEmitted: FnMut(&mut A, &SagaChoreographyEvent),
{
    apply_async_workflow_participant_saga_ingress_inner(
        actor,
        event,
        apply_terminal_side_effects,
        on_invalid_transition,
        on_emitted_transition,
        false,
    )
    .await;
}

async fn apply_async_workflow_participant_saga_ingress_inner<
    A,
    FApplyTerminal,
    FOnInvalid,
    FOnEmitted,
>(
    actor: &mut A,
    event: SagaChoreographyEvent,
    apply_terminal_side_effects: FApplyTerminal,
    mut on_invalid_transition: FOnInvalid,
    mut on_emitted_transition: FOnEmitted,
    require_attached_bus: bool,
) where
    A: HasSagaParticipantSupport + HasAsyncSagaWorkflowParticipants + Send + 'static,
    FApplyTerminal: FnMut(&mut A, &SagaChoreographyEvent),
    FOnInvalid: FnMut(&SagaChoreographyEvent),
    FOnEmitted: FnMut(&mut A, &SagaChoreographyEvent),
{
    let workflow = match async_workflow_for_event::<A>(&event) {
        Ok(Some(workflow)) => workflow,
        Ok(None) => return,
        Err(err) => {
            handle_workflow_resolution_failure(
                actor,
                &event,
                err,
                &mut on_invalid_transition,
                require_attached_bus,
            );
            return;
        }
    };
    if !check_bus_attached(
        actor,
        &event,
        |_| Who::from_parts(workflow.step_name(), workflow.participant_id_owned()),
        true,
        workflow.depends_on(),
        require_attached_bus,
        &mut on_invalid_transition,
    ) {
        return;
    }

    let mut emitted = Vec::new();
    let mut publish_start = |actor: &mut A, start: SagaChoreographyEvent| {
        publish_workflow_step_started(
            actor,
            start,
            &mut on_invalid_transition,
            &mut on_emitted_transition,
            require_attached_bus,
        )
    };
    let terminal_event = event.is_terminal().then(|| event.clone());
    let retained = crate::helpers::handle_async_workflow_saga_event_with_emit(
        actor,
        workflow,
        event,
        |next_event| emitted.push(next_event),
        &mut publish_start,
    )
    .await;
    finalize_saga_ingress(
        actor,
        retained,
        terminal_event.as_ref(),
        emitted,
        "async_workflow_participant_ingress_emit_publish_failed",
        IngressHooks {
            apply_terminal: apply_terminal_side_effects,
            on_invalid: on_invalid_transition,
            on_emitted: on_emitted_transition,
            require_attached_bus,
        },
    );
}

fn run_phase_with_panic_quarantine<A, R, F, M>(
    actor: &mut A,
    context: &SagaContext,
    phase: ActiveSagaExecutionPhase,
    run: F,
    metadata: M,
) -> R
where
    A: HasSagaParticipantSupport + HasActiveSagaExecution,
    F: FnOnce(&mut A) -> R,
    M: FnOnce(&A) -> (String, Box<str>),
{
    *actor.active_saga_execution_slot() = Some(ActiveSagaExecution {
        context: context.clone(),
        phase,
    });

    let result = catch_unwind(AssertUnwindSafe(|| run(actor)));

    *actor.active_saga_execution_slot() = None;

    match result {
        Ok(out) => out,
        Err(panic_payload) => {
            let (step_name, participant_id) = metadata(actor);
            publish_active_saga_panic_quarantine(
                actor.saga_support_mut(),
                context,
                phase,
                panic_payload.as_ref(),
                step_name.as_str(),
                participant_id,
            );
            resume_unwind(panic_payload);
        }
    }
}

async fn run_async_phase_with_panic_quarantine<A, R, F, Fut, M>(
    actor: &mut A,
    context: &SagaContext,
    phase: ActiveSagaExecutionPhase,
    run: F,
    metadata: M,
) -> R
where
    A: HasSagaParticipantSupport + HasActiveSagaExecution,
    F: FnOnce(&mut A) -> Fut,
    Fut: Future<Output = R> + Unpin,
    M: FnOnce(&A) -> (String, Box<str>),
{
    *actor.active_saga_execution_slot() = Some(ActiveSagaExecution {
        context: context.clone(),
        phase,
    });

    let result = match catch_unwind(AssertUnwindSafe(|| run(actor))) {
        Ok(fut) => CatchUnwindFuture(fut).await,
        Err(panic_payload) => Err(panic_payload),
    };

    *actor.active_saga_execution_slot() = None;

    match result {
        Ok(out) => out,
        Err(panic_payload) => {
            let (step_name, participant_id) = metadata(actor);
            publish_active_saga_panic_quarantine(
                actor.saga_support_mut(),
                context,
                phase,
                panic_payload.as_ref(),
                step_name.as_str(),
                participant_id,
            );
            resume_unwind(panic_payload);
        }
    }
}

pub fn run_participant_phase_with_panic_quarantine<A, R, F>(
    actor: &mut A,
    context: &SagaContext,
    phase: ActiveSagaExecutionPhase,
    run: F,
) -> R
where
    A: SagaParticipant + HasSagaParticipantSupport + HasActiveSagaExecution,
    F: FnOnce(&mut A) -> R,
{
    run_phase_with_panic_quarantine(actor, context, phase, run, |actor| {
        (actor.step_name().to_string(), actor.participant_id_owned())
    })
}

pub fn run_workflow_participant_phase_with_panic_quarantine<A, W, R, F>(
    actor: &mut A,
    workflow: &'static W,
    context: &SagaContext,
    phase: ActiveSagaExecutionPhase,
    run: F,
) -> R
where
    A: HasSagaParticipantSupport + HasActiveSagaExecution,
    W: SagaWorkflowParticipant<A>,
    F: FnOnce(&mut A) -> R,
{
    run_phase_with_panic_quarantine(actor, context, phase, run, |_| {
        (
            workflow.step_name().to_string(),
            workflow.participant_id_owned(),
        )
    })
}

pub async fn run_async_participant_phase_with_panic_quarantine<A, R, F, Fut>(
    actor: &mut A,
    context: &SagaContext,
    phase: ActiveSagaExecutionPhase,
    run: F,
) -> R
where
    A: AsyncSagaParticipant + HasSagaParticipantSupport + HasActiveSagaExecution,
    F: FnOnce(&mut A) -> Fut,
    Fut: Future<Output = R> + Unpin,
{
    run_async_phase_with_panic_quarantine(actor, context, phase, run, |actor| {
        (actor.step_name().to_string(), actor.participant_id_owned())
    })
    .await
}

pub async fn run_async_workflow_participant_phase_with_panic_quarantine<A, W, R, F, Fut>(
    actor: &mut A,
    workflow: &'static W,
    context: &SagaContext,
    phase: ActiveSagaExecutionPhase,
    run: F,
) -> R
where
    A: HasSagaParticipantSupport + HasActiveSagaExecution,
    W: AsyncSagaWorkflowParticipant<A>,
    F: FnOnce(&mut A) -> Fut,
    Fut: Future<Output = R> + Unpin,
{
    run_async_phase_with_panic_quarantine(actor, context, phase, run, |_| {
        (
            workflow.step_name().to_string(),
            workflow.participant_id_owned(),
        )
    })
    .await
}

pub(crate) fn record_and_emit_active_panic_quarantine<A, F>(
    actor: &mut A,
    context: &SagaContext,
    phase: ActiveSagaExecutionPhase,
    panic_payload: &(dyn std::any::Any + Send),
    step_name: &str,
    participant_id: Box<str>,
    emit: &mut F,
) where
    A: HasSagaParticipantSupport,
    F: FnMut(SagaChoreographyEvent),
{
    let emitted = persist_and_publish_active_panic_quarantine(
        actor.saga_support_mut(),
        context,
        phase,
        panic_payload,
        step_name,
        participant_id,
    );
    emit(emitted);
}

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
    );
}

fn persist_and_publish_active_panic_quarantine<S>(
    saga: &mut SagaParticipantSupport<S>,
    context: &SagaContext,
    phase: ActiveSagaExecutionPhase,
    panic_payload: &(dyn std::any::Any + Send),
    step_name: &str,
    participant_id: Box<str>,
) -> SagaChoreographyEvent
where
    S: ParticipantStore,
{
    let message = panic_message_from_payload(panic_payload);
    let reason = panic_quarantine_reason(phase, message.as_ref());
    let now = SagaContext::now_millis();

    let existing_started = saga
        .run_state(&context.saga_type, context.saga_id)
        .and_then(|run| run.run_started_at_millis);
    if existing_started.is_none_or(|started| started == context.saga_started_at_millis)
        && let Some(run) = saga.run_state_mut(&context.saga_type, context.saga_id)
        && let Some(entry) = run.state.take()
    {
        run.state = Some(SagaStateEntry::Quarantined(
            entry.into_quarantined(reason.clone(), now),
        ));
    }
    if existing_started.is_none_or(|started| started <= context.saga_started_at_millis) {
        saga.ensure_run_state(&context.saga_type, context.saga_id)
            .run_started_at_millis = Some(context.saga_started_at_millis);
        saga.latch_terminal_scope(&context.saga_type, context.saga_id, true);
    }

    let entries = match saga
        .store
        .read_for_saga_type(&context.saga_type, context.saga_id)
    {
        Ok(entries) => Some(entries),
        Err(err) => {
            tracing::error!(
                target: "core::saga",
                event = "panic_quarantine_journal_read_failed",
                saga_id = context.saga_id.get(),
                error = %err
            );
            None
        }
    };

    let batch =
        build_quarantine_batch_from_entries(entries.as_deref(), context, &reason, now, true);
    if !batch.is_empty()
        && let Err(err) = saga.store.append_batch_for_run(context, batch)
    {
        tracing::error!(
            target: "core::saga",
            event = "panic_quarantine_journal_append_failed",
            saga_id = context.saga_id.get(),
            error = %err
        );
    }

    let emitted = SagaChoreographyEvent::SagaQuarantined {
        context: context.clone(),
        reason,
        step: step_name.to_string().into_boxed_str(),
        participant_id,
    };

    if let Some(bus) = &saga.bus {
        match bus.publish_strict(emitted.clone()) {
            Ok(stats) => {
                if stats.delivered > 0
                    && let Err(err) = saga
                        .store
                        .mark_processed_for_run(context, PANIC_QUARANTINE_PUBLISH_KEY)
                {
                    tracing::error!(
                        target: "core::saga",
                        event = "panic_quarantine_dedupe_mark_failed",
                        saga_id = context.saga_id.get(),
                        error = %err
                    );
                }
            }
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

    emitted
}
