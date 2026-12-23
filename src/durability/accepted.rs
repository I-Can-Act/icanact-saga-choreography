//! Accepted forward step and accepted compensation durable lifecycle.

use std::collections::HashMap;

use super::recovery::current_run;
use super::{
    compensation_accepted_event, duration_to_millis_saturating, executing_state_from_context,
    step_accepted_event,
};
use crate::state_ext::SagaStateStoreError;
use crate::support::{AcceptedWorkflowCompensation, AcceptedWorkflowStep, SagaScopeKey, scope_key};
use crate::{
    AcceptedCompensationCompletion, AcceptedCompensationFailure, AcceptedStepCompletion,
    AcceptedStepError, AcceptedStepFailure, AcceptedStepPolicy, AcceptedStepTimeoutOutcome,
    AsyncSagaParticipant, HasSagaParticipantSupport, HasSagaWorkflowParticipants,
    ParticipantAdmission, ParticipantEvent, ParticipantForwardOutcome, ParticipantStore,
    ParticipantTerminalKind, SagaChoreographyEvent, SagaContext, SagaId, SagaParticipant,
    SagaStateEntry, SagaStateExt, StepExecutionId,
};

fn accepted_durability_error(
    saga_id: SagaId,
    execution_id: StepExecutionId,
    error: Box<str>,
) -> AcceptedStepError {
    AcceptedStepError::Durability {
        saga_id,
        execution_id,
        error,
    }
}

fn validate_accepted_policy(
    policy: &AcceptedStepPolicy,
    execution_id: &StepExecutionId,
) -> Result<(), AcceptedStepError> {
    policy
        .validate()
        .map_err(|source| AcceptedStepError::InvalidPolicy {
            execution_id: execution_id.clone(),
            source,
        })
}

fn accepted_deadlines(
    accepted_at_millis: u64,
    policy: &AcceptedStepPolicy,
) -> (u64, u64, u64, u64) {
    let idle_millis = duration_to_millis_saturating(policy.idle_timeout);
    let hard_millis = duration_to_millis_saturating(policy.hard_timeout);
    let deadline_at_millis = accepted_at_millis.saturating_add(idle_millis);
    let hard_deadline_at_millis = accepted_at_millis.saturating_add(hard_millis);
    (
        idle_millis,
        hard_millis,
        deadline_at_millis,
        hard_deadline_at_millis,
    )
}

fn build_accepted_step<A: SagaStateExt>(
    actor: &A,
    context: SagaContext,
    participant_id: Box<str>,
    execution_id: StepExecutionId,
    policy: AcceptedStepPolicy,
    saga_input: Vec<u8>,
    compensation_data: Vec<u8>,
) -> AcceptedWorkflowStep {
    let accepted_at_millis = actor.now_millis();
    let mut accepted_context = context;
    accepted_context.event_timestamp_millis = accepted_at_millis;
    let (_, _, deadline_at_millis, hard_deadline_at_millis) =
        accepted_deadlines(accepted_at_millis, &policy);
    AcceptedWorkflowStep {
        context: accepted_context,
        participant_id,
        execution_id,
        policy,
        saga_input,
        compensation_data,
        accepted_at_millis,
        deadline_at_millis,
        hard_deadline_at_millis,
    }
}

fn ensure_run_non_terminal<A: SagaStateExt>(
    actor: &A,
    context: &SagaContext,
    execution_id: &StepExecutionId,
) -> Result<(), AcceptedStepError> {
    match actor.terminal_run_outcome_strict(context) {
        Ok(None) => Ok(()),
        Ok(Some(_)) => Err(AcceptedStepError::AlreadyTerminal {
            saga_id: context.saga_id,
            execution_id: execution_id.clone(),
        }),
        Err(source) => Err(accepted_durability_error(
            context.saga_id,
            execution_id.clone(),
            format!("{source:?}").into(),
        )),
    }
}

fn is_late_completion_error(error: &AcceptedStepError) -> bool {
    matches!(
        error,
        AcceptedStepError::AlreadyTerminal { .. }
            | AcceptedStepError::NotFound { .. }
            | AcceptedStepError::ExecutionIdMismatch { .. }
            | AcceptedStepError::AlreadyResolved { .. }
    )
}

pub fn accept_workflow_step<A>(
    actor: &mut A,
    context: SagaContext,
    participant_id: Box<str>,
    execution_id: StepExecutionId,
    policy: AcceptedStepPolicy,
    saga_input: Vec<u8>,
    compensation_data: Vec<u8>,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
{
    let saga_id = context.saga_id;
    let key = scope_key(&context.saga_type, saga_id);
    validate_accepted_policy(&policy, &execution_id)?;

    admit_low_level_accept(actor, &context, &execution_id)?;
    if actor.saga_support().terminal_sagas.contains(&key) {
        return Err(AcceptedStepError::AlreadyTerminal {
            saga_id,
            execution_id,
        });
    }
    if actor
        .saga_support()
        .resolved_workflow_steps
        .get(&key)
        .is_some_and(|steps| steps.contains(&execution_id))
    {
        return Err(AcceptedStepError::AlreadyResolved {
            saga_id,
            execution_id,
        });
    }
    if actor
        .saga_support()
        .accepted_workflow_steps
        .contains_key(&key)
    {
        return Err(AcceptedStepError::AlreadyAccepted {
            saga_id,
            execution_id,
        });
    }
    let accepted_step = build_accepted_step(
        actor,
        context,
        participant_id,
        execution_id.clone(),
        policy,
        saga_input,
        compensation_data,
    );
    let state = executing_state_from_context(
        &accepted_step.context,
        "step_accepted",
        accepted_step.accepted_at_millis,
    );
    actor
        .record_event_for_run_strict(
            &accepted_step.context,
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: accepted_step.accepted_at_millis,
            },
        )
        .map_err(|source| {
            accepted_durability_error(saga_id, execution_id.clone(), format!("{source:?}").into())
        })?;
    record_accepted_step_metadata(actor, &accepted_step).map_err(|source| {
        retain_accepted_compensation_evidence(actor, &accepted_step, &source);
        accepted_durability_error(saga_id, execution_id.clone(), format!("{source:?}").into())
    })?;

    let event = step_accepted_event(&accepted_step, accepted_step.context.clone(), true);
    actor
        .saga_states()
        .insert(key.clone(), SagaStateEntry::Executing(state));
    actor
        .saga_support_mut()
        .accepted_workflow_steps
        .insert(key, accepted_step);

    Ok(event)
}

/// Durable admission for the public low-level accept. Consults the journal for run
/// identity and any existing forward execution evidence for this run.
fn admit_low_level_accept<A>(
    actor: &mut A,
    context: &SagaContext,
    execution_id: &StepExecutionId,
) -> Result<(), AcceptedStepError>
where
    A: SagaStateExt,
{
    let saga_id = context.saga_id;
    let durability =
        |error: String| accepted_durability_error(saga_id, execution_id.clone(), error.into());
    match actor.admit_participant_event_strict(context) {
        Ok(ParticipantAdmission::Admitted) => {}
        Ok(ParticipantAdmission::TerminalReplay { .. } | ParticipantAdmission::StaleRun { .. }) => {
            return Err(AcceptedStepError::AlreadyTerminal {
                saga_id,
                execution_id: execution_id.clone(),
            });
        }
        Ok(rejected) => return Err(durability(format!("admission rejected: {rejected:?}"))),
        Err(source) => return Err(durability(format!("{source:?}"))),
    }
    match actor.forward_execution_recorded_strict(context) {
        Ok(false) => {
            crate::helpers::reset_in_memory_run_if_changed(actor, context);
            Ok(())
        }
        Ok(true) => Err(durability(
            "forward execution already has durable intent/evidence; reconciliation required".into(),
        )),
        Err(source) => Err(durability(format!("{source:?}"))),
    }
}

/// Keeps compensation/reconciliation evidence durably reachable when the
/// accepted-step metadata write failed after the forward intent was recorded.
/// Recovery never auto-resumes it.
fn retain_accepted_compensation_evidence<A>(
    actor: &A,
    accepted: &AcceptedWorkflowStep,
    cause: &SagaStateStoreError,
) where
    A: SagaStateExt,
{
    if accepted.compensation_data.is_empty() {
        return;
    }
    let reason = format!("accepted step metadata persistence failed: {cause}");
    if let Err(error) = actor.retain_reconciliation_evidence_strict(
        &accepted.context,
        &[],
        &accepted.compensation_data,
        &reason,
    ) {
        tracing::error!(
            target: "core::saga",
            event = "accepted_step_reconciliation_evidence_failed",
            saga_id = accepted.context.saga_id.get(),
            error = %error
        );
    }
}

pub(crate) fn accept_started_workflow_step<A>(
    actor: &mut A,
    context: SagaContext,
    participant_id: Box<str>,
    execution_id: StepExecutionId,
    policy: AcceptedStepPolicy,
    saga_input: Vec<u8>,
    compensation_data: Vec<u8>,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
{
    let saga_id = context.saga_id;
    let key = scope_key(&context.saga_type, saga_id);
    validate_accepted_policy(&policy, &execution_id)?;
    if actor.saga_support().terminal_sagas.contains(&key) {
        return Err(AcceptedStepError::AlreadyTerminal {
            saga_id,
            execution_id,
        });
    }
    if actor
        .saga_support()
        .accepted_workflow_steps
        .contains_key(&key)
    {
        return Err(AcceptedStepError::AlreadyAccepted {
            saga_id,
            execution_id,
        });
    }
    // The caller already holds a durable forward intent; only the durable terminal
    // fence (never the bounded cache alone) may refuse the acceptance.
    ensure_run_non_terminal(actor, &context, &execution_id)?;

    let accepted_step = build_accepted_step(
        actor,
        context,
        participant_id,
        execution_id.clone(),
        policy,
        saga_input,
        compensation_data,
    );
    record_accepted_step_metadata(actor, &accepted_step).map_err(|source| {
        retain_accepted_compensation_evidence(actor, &accepted_step, &source);
        accepted_durability_error(saga_id, execution_id.clone(), format!("{source:?}").into())
    })?;
    let event = step_accepted_event(&accepted_step, accepted_step.context.clone(), true);
    actor
        .saga_support_mut()
        .accepted_workflow_steps
        .insert(key, accepted_step);

    Ok(event)
}

pub fn complete_accepted_workflow_step<A>(
    actor: &mut A,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedStepCompletion,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
{
    let key = match find_accepted_step_key(actor, saga_id, &execution_id) {
        Ok(key) => key,
        Err(error) if is_late_completion_error(&error) => {
            return retain_late_accepted_completion(
                actor,
                saga_id,
                execution_id,
                &completion,
                error,
            );
        }
        Err(error) => return Err(error),
    };
    complete_accepted_workflow_step_for_type(actor, &key.0, saga_id, execution_id, completion)
}

pub fn complete_accepted_workflow_step_for_type<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedStepCompletion,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
{
    let key = scope_key(saga_type, saga_id);
    let accepted = match accepted_step_for_resolution_key(actor, &key, &execution_id) {
        Ok(accepted) => accepted,
        Err(error) if is_late_completion_error(&error) => {
            return retain_late_accepted_completion(
                actor,
                saga_id,
                execution_id,
                &completion,
                error,
            );
        }
        Err(error) => return Err(error),
    };
    let mut context = accepted.context.clone();
    context.event_timestamp_millis = completion.completed_at_millis;
    let outcome = ParticipantForwardOutcome {
        context,
        output: completion.output.clone(),
        saga_input: accepted.saga_input.clone(),
        compensation_data: completion.compensation_data.clone(),
        effect: None,
        receipt: None,
        recorded_at_millis: actor.now_millis(),
    };
    actor
        .record_forward_outcome_strict(&outcome)
        .map_err(|source| {
            retain_failed_accepted_result(actor, &accepted.context, &completion, &source);
            accepted_durability_error(saga_id, execution_id.clone(), format!("{source:?}").into())
        })?;
    actor
        .saga_support_mut()
        .accepted_workflow_steps
        .remove(&key);
    if let Some(SagaStateEntry::Executing(state)) = actor.saga_states().remove(&key) {
        let new_state = state.complete(
            completion.output.clone(),
            completion.compensation_data.clone(),
            completion.completed_at_millis,
        );
        actor
            .saga_states()
            .insert(key, SagaStateEntry::Completed(new_state));
    }
    mark_accepted_step_resolved_for_type(actor, saga_type, saga_id, execution_id);

    Ok(outcome.completion_event())
}

/// Failed result persistence retains every available byte and a durable quarantine.
/// Retrying metadata is not permission to repeat the external effect.
fn retain_failed_accepted_result<A: SagaStateExt>(
    actor: &mut A,
    context: &SagaContext,
    completion: &AcceptedStepCompletion,
    source: &SagaStateStoreError,
) {
    let reason = format!("accepted completion result persistence failed: {source}");
    if let Err(error) = actor.retain_reconciliation_evidence_strict(
        context,
        &completion.output,
        &completion.compensation_data,
        &reason,
    ) {
        tracing::error!(target: "core::saga", event = "accepted_result_evidence_failed",
            saga_id = %context.saga_id, error = %error);
    }
    if let Err(error) =
        actor.retain_terminal_saga_strict(context, ParticipantTerminalKind::Quarantined, &reason)
    {
        tracing::error!(target: "core::saga", event = "accepted_result_quarantine_failed",
            saga_id = %context.saga_id, error = %error);
    }
}

/// Late callbacks use retained accepted identity even after restart or successor
/// admission. Typed/context-bearing evidence cannot contaminate the successor's
/// implicit result rows. The returned event is quarantine, never step success.
fn retain_late_accepted_completion<A: SagaStateExt>(
    actor: &mut A,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: &AcceptedStepCompletion,
    original_error: AcceptedStepError,
) -> Result<SagaChoreographyEvent, AcceptedStepError> {
    let durability = |source: SagaStateStoreError| {
        accepted_durability_error(saga_id, execution_id.clone(), format!("{source:?}").into())
    };
    let entries = actor
        .saga_store()
        .read(saga_id)
        .map_err(|source| durability(SagaStateStoreError::Journal(source)))?;
    let mut identified: Option<SagaContext> = None;
    for entry in entries.iter().rev() {
        if let ParticipantEvent::AcceptedStepRecorded {
            context,
            execution_id: recorded,
            ..
        } = &entry.event
            && recorded == &execution_id
        {
            if let Some(previous) = &identified {
                if previous.saga_type != context.saga_type
                    || previous.saga_started_at_millis != context.saga_started_at_millis
                {
                    return Err(accepted_durability_error(
                        saga_id,
                        execution_id,
                        "callback execution id names multiple runs; explicit run-aware application reconciliation required".into(),
                    ));
                }
            } else {
                identified = Some(context.clone());
            }
        }
    }
    let Some(context) = identified else {
        return Err(original_error);
    };
    let outcome = actor
        .terminal_run_outcome_strict(&context)
        .map_err(durability)?;
    if outcome == Some(ParticipantTerminalKind::Completed) {
        return Err(original_error);
    }
    let evidence = actor
        .participant_run_evidence_strict(&context)
        .map_err(durability)?;
    if outcome.is_none() && evidence.forward_outcome.is_some() && !evidence.needs_reconciliation {
        return Err(AcceptedStepError::AlreadyResolved {
            saga_id,
            execution_id,
        });
    }
    let reason =
        "accepted completion arrived after terminal/uncertain ownership; reconciliation required";
    actor
        .retain_reconciliation_evidence_strict(
            &context,
            &completion.output,
            &completion.compensation_data,
            reason,
        )
        .map_err(durability)?;
    actor
        .retain_terminal_saga_strict(&context, ParticipantTerminalKind::Quarantined, reason)
        .map_err(durability)?;
    Ok(SagaChoreographyEvent::SagaQuarantined {
        step: context.step_name.clone(),
        participant_id: context.step_name.clone(),
        context,
        reason: reason.into(),
    })
}

fn record_accepted_step_failure<A: SagaStateExt>(
    actor: &mut A,
    key: SagaScopeKey,
    accepted: AcceptedWorkflowStep,
    reason: Box<str>,
    error_code: Option<Box<str>>,
    requires_compensation: bool,
    failed_at_millis: u64,
) -> Result<SagaChoreographyEvent, AcceptedStepError> {
    let saga_id = key.1;
    let execution_id = accepted.execution_id;
    actor
        .record_event_for_run_strict(
            &accepted.context,
            ParticipantEvent::StepExecutionFailed {
                error: reason.clone(),
                requires_compensation,
                failed_at_millis,
            },
        )
        .map_err(|source| {
            accepted_durability_error(saga_id, execution_id.clone(), format!("{source:?}").into())
        })?;
    if !requires_compensation {
        actor
            .saga_support_mut()
            .accepted_workflow_steps
            .remove(&key);
        if let Some(SagaStateEntry::Executing(state)) = actor.saga_states().remove(&key) {
            let new_state = state.fail(reason.clone(), false, failed_at_millis);
            actor
                .saga_states()
                .insert(key.clone(), SagaStateEntry::Failed(new_state));
        }
    }
    mark_accepted_step_resolved_for_type(actor, &key.0, saga_id, execution_id);

    let mut context = accepted.context;
    context.event_timestamp_millis = failed_at_millis;
    Ok(SagaChoreographyEvent::StepFailed {
        context,
        participant_id: accepted.participant_id,
        error_code,
        error: reason,
        requires_compensation,
    })
}

pub fn fail_accepted_workflow_step<A>(
    actor: &mut A,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    failure: AcceptedStepFailure,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
{
    let key = find_accepted_step_key(actor, saga_id, &execution_id)?;
    fail_accepted_workflow_step_for_type(actor, &key.0, saga_id, execution_id, failure)
}

pub fn fail_accepted_workflow_step_for_type<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    failure: AcceptedStepFailure,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
{
    let key = scope_key(saga_type, saga_id);
    let accepted = accepted_step_for_resolution_key(actor, &key, &execution_id)?;
    record_accepted_step_failure(
        actor,
        key,
        accepted,
        failure.reason,
        None,
        failure.requires_compensation,
        failure.failed_at_millis,
    )
}

pub(crate) fn accept_started_workflow_compensation<A>(
    actor: &mut A,
    context: SagaContext,
    participant_id: Box<str>,
    execution_id: StepExecutionId,
    policy: AcceptedStepPolicy,
    saga_input: Vec<u8>,
    compensation_data: Vec<u8>,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
{
    let saga_id = context.saga_id;
    let key = scope_key(&context.saga_type, saga_id);
    validate_accepted_policy(&policy, &execution_id)?;
    if actor
        .saga_support()
        .accepted_workflow_compensations
        .contains_key(&key)
    {
        return Err(AcceptedStepError::AlreadyAccepted {
            saga_id,
            execution_id,
        });
    }
    let accepted_at_millis = actor.now_millis();
    let mut accepted_context = context;
    accepted_context.event_timestamp_millis = accepted_at_millis;
    let (idle_millis, hard_millis, deadline_at_millis, hard_deadline_at_millis) =
        accepted_deadlines(accepted_at_millis, &policy);
    let accepted = AcceptedWorkflowCompensation {
        context: accepted_context.clone(),
        participant_id: participant_id.clone(),
        execution_id: execution_id.clone(),
        policy,
        saga_input,
        compensation_data,
        accepted_at_millis,
        deadline_at_millis,
        hard_deadline_at_millis,
    };
    actor
        .record_event_for_run_strict(
            &accepted.context,
            ParticipantEvent::AcceptedCompensationRecorded {
                context: accepted.context.clone(),
                participant_id: accepted.participant_id.clone(),
                execution_id: accepted.execution_id.clone(),
                saga_input: accepted.saga_input.clone(),
                compensation_data: accepted.compensation_data.clone(),
                idle_timeout_millis: idle_millis,
                hard_timeout_millis: hard_millis,
                accepted_at_millis,
                deadline_at_millis,
                hard_deadline_at_millis,
            },
        )
        .map_err(|source| {
            accepted_durability_error(saga_id, execution_id.clone(), format!("{source:?}").into())
        })?;
    let event = compensation_accepted_event(&accepted, accepted_context);
    actor
        .saga_support_mut()
        .accepted_workflow_compensations
        .insert(key, accepted);

    Ok(event)
}

pub fn complete_accepted_workflow_compensation<A>(
    actor: &mut A,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt + HasSagaWorkflowParticipants,
{
    let key = find_accepted_compensation_key(actor, saga_id, &execution_id)?;
    complete_accepted_workflow_compensation_for_type(
        actor,
        &key.0,
        saga_id,
        execution_id,
        completion,
    )
}

pub fn complete_accepted_workflow_compensation_for_type<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt + HasSagaWorkflowParticipants,
{
    let key = scope_key(saga_type, saga_id);
    let accepted = accepted_compensation_for_resolution_key(actor, &key, &execution_id)?;
    let workflow = A::saga_workflows().iter().copied().find(|workflow| {
        workflow.step_name() == accepted.context.step_name.as_ref()
            && workflow
                .saga_types()
                .contains(&accepted.context.saga_type.as_ref())
    });
    let Some(workflow) = workflow else {
        return Err(AcceptedStepError::WorkflowNotFound {
            saga_id,
            saga_type: accepted.context.saga_type.clone(),
            step_name: accepted.context.step_name.clone(),
        });
    };
    let event = complete_accepted_compensation_state_key(actor, &key, execution_id, completion)?;
    workflow.on_compensation_completed(actor, event.context());
    Ok(event)
}

pub fn complete_accepted_participant_compensation<P>(
    participant: &mut P,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    P: SagaStateExt + SagaParticipant,
{
    let key = find_accepted_compensation_key(participant, saga_id, &execution_id)?;
    let event =
        complete_accepted_compensation_state_key(participant, &key, execution_id, completion)?;
    participant.on_compensation_completed(event.context());
    Ok(event)
}

pub fn complete_accepted_async_participant_compensation<P>(
    participant: &mut P,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    P: SagaStateExt + AsyncSagaParticipant,
{
    let key = find_accepted_compensation_key(participant, saga_id, &execution_id)?;
    let event =
        complete_accepted_compensation_state_key(participant, &key, execution_id, completion)?;
    participant.on_compensation_completed(event.context());
    Ok(event)
}

fn complete_accepted_compensation_state_key<A>(
    actor: &mut A,
    key: &SagaScopeKey,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
{
    let saga_id = key.1;
    let accepted = accepted_compensation_for_resolution_key(actor, key, &execution_id)?;
    actor
        .record_event_for_run_strict(
            &accepted.context,
            ParticipantEvent::CompensationCompleted {
                completed_at_millis: completion.completed_at_millis,
            },
        )
        .map_err(|source| {
            accepted_durability_error(saga_id, execution_id.clone(), format!("{source:?}").into())
        })?;
    actor
        .saga_support_mut()
        .accepted_workflow_compensations
        .remove(key);
    if let Some(SagaStateEntry::Compensating(state)) = actor.saga_states().remove(key) {
        actor.saga_states().insert(
            key.clone(),
            SagaStateEntry::Compensated(
                state.complete_compensation(completion.completed_at_millis),
            ),
        );
    }
    mark_accepted_step_resolved_for_type(actor, &key.0, saga_id, execution_id);
    let mut context = accepted.context;
    context.event_timestamp_millis = completion.completed_at_millis;
    Ok(SagaChoreographyEvent::CompensationCompleted { context })
}

pub fn fail_accepted_workflow_compensation<A>(
    actor: &mut A,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    failure: AcceptedCompensationFailure,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
{
    let key = find_accepted_compensation_key(actor, saga_id, &execution_id)?;
    fail_accepted_workflow_compensation_for_type(actor, &key.0, saga_id, execution_id, failure)
}

pub fn fail_accepted_workflow_compensation_for_type<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    failure: AcceptedCompensationFailure,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
{
    let key = scope_key(saga_type, saga_id);
    let accepted = accepted_compensation_for_resolution_key(actor, &key, &execution_id)?;
    let durable_failure = if failure.is_ambiguous {
        ParticipantEvent::Quarantined {
            reason: failure.reason.clone(),
            quarantined_at_millis: failure.failed_at_millis,
        }
    } else {
        ParticipantEvent::CompensationFailed {
            error: failure.reason.clone(),
            is_ambiguous: false,
            failed_at_millis: failure.failed_at_millis,
        }
    };
    actor
        .record_event_for_run_strict(&accepted.context, durable_failure)
        .map_err(|source| {
            accepted_durability_error(saga_id, execution_id.clone(), format!("{source:?}").into())
        })?;
    actor
        .saga_support_mut()
        .accepted_workflow_compensations
        .remove(&key);
    if failure.is_ambiguous {
        if let Some(entry) = actor.saga_states().remove(&key) {
            actor.saga_states().insert(
                key.clone(),
                SagaStateEntry::Quarantined(
                    entry.into_quarantined(failure.reason.clone(), failure.failed_at_millis),
                ),
            );
        }
        actor.latch_terminal_for_type(saga_type, saga_id, true);
    } else {
        let state_entry = actor.saga_states().remove(&key);
        match state_entry {
            Some(SagaStateEntry::Compensating(state)) => {
                actor.saga_states().insert(
                    key,
                    SagaStateEntry::Failed(state.fail(
                        failure.reason.clone(),
                        false,
                        failure.failed_at_millis,
                    )),
                );
            }
            Some(state) => {
                actor.saga_states().insert(key, state);
            }
            None => {}
        }
    }
    mark_accepted_step_resolved_for_type(actor, saga_type, saga_id, execution_id);
    let mut context = accepted.context;
    context.event_timestamp_millis = failure.failed_at_millis;
    Ok(SagaChoreographyEvent::CompensationFailed {
        context,
        participant_id: accepted.participant_id,
        error: failure.reason,
        is_ambiguous: failure.is_ambiguous,
    })
}

fn find_accepted_key_in<T>(
    map: &HashMap<SagaScopeKey, T>,
    saga_id: SagaId,
    execution_id: &StepExecutionId,
    entry_execution_id: impl Fn(&T) -> &StepExecutionId,
    multiple_error: &'static str,
) -> Result<Option<SagaScopeKey>, AcceptedStepError> {
    let matches: Vec<SagaScopeKey> = map
        .keys()
        .filter(|(_, id)| *id == saga_id)
        .cloned()
        .collect();
    if let Some(exact) = matches
        .iter()
        .find(|k| entry_execution_id(&map[*k]) == execution_id)
    {
        return Ok(Some(exact.clone()));
    }
    if matches.len() == 1 {
        let key = matches[0].clone();
        let expected = entry_execution_id(&map[&key]).clone();
        return Err(AcceptedStepError::ExecutionIdMismatch {
            saga_id,
            expected,
            actual: execution_id.clone(),
        });
    }
    if matches.len() > 1 {
        return Err(accepted_durability_error(
            saga_id,
            execution_id.clone(),
            multiple_error.into(),
        ));
    }
    Ok(None)
}

fn find_accepted_compensation_key<A>(
    actor: &A,
    saga_id: SagaId,
    execution_id: &StepExecutionId,
) -> Result<SagaScopeKey, AcceptedStepError>
where
    A: HasSagaParticipantSupport,
{
    find_accepted_key_in(
        &actor.saga_support().accepted_workflow_compensations,
        saga_id,
        execution_id,
        |entry| &entry.execution_id,
        "multiple accepted compensations active for saga_id; use *_for_type API",
    )?
    .ok_or_else(|| AcceptedStepError::NotFound {
        saga_id,
        execution_id: execution_id.clone(),
    })
}

fn accepted_compensation_for_resolution_key<A>(
    actor: &A,
    key: &SagaScopeKey,
    execution_id: &StepExecutionId,
) -> Result<AcceptedWorkflowCompensation, AcceptedStepError>
where
    A: SagaStateExt,
{
    let saga_id = key.1;
    let Some(accepted) = actor
        .saga_support()
        .accepted_workflow_compensations
        .get(key)
        .cloned()
    else {
        return Err(AcceptedStepError::NotFound {
            saga_id,
            execution_id: execution_id.clone(),
        });
    };
    if accepted.execution_id != *execution_id {
        return Err(AcceptedStepError::ExecutionIdMismatch {
            saga_id,
            expected: accepted.execution_id,
            actual: execution_id.clone(),
        });
    }
    ensure_run_non_terminal(actor, &accepted.context, execution_id)?;
    Ok(accepted)
}

/// Persist the renewed idle deadline before returning a choreography heartbeat.
pub fn record_accepted_workflow_step_progress<A: SagaStateExt>(
    actor: &mut A,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    now_millis: u64,
) -> Result<SagaChoreographyEvent, AcceptedStepError> {
    let key = find_accepted_step_key(actor, saga_id, &execution_id)?;
    record_accepted_progress_inner(actor, &key, execution_id, now_millis, false)
}

pub fn record_accepted_workflow_step_progress_for_type<A: SagaStateExt>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    now_millis: u64,
) -> Result<SagaChoreographyEvent, AcceptedStepError> {
    let key = scope_key(saga_type, saga_id);
    record_accepted_progress_inner(actor, &key, execution_id, now_millis, false)
}

/// Persist the renewed idle deadline before returning a choreography heartbeat.
pub fn record_accepted_workflow_compensation_progress<A: SagaStateExt>(
    actor: &mut A,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    now_millis: u64,
) -> Result<SagaChoreographyEvent, AcceptedStepError> {
    let key = find_accepted_compensation_key(actor, saga_id, &execution_id)?;
    record_accepted_progress_inner(actor, &key, execution_id, now_millis, true)
}

pub fn record_accepted_workflow_compensation_progress_for_type<A: SagaStateExt>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    now_millis: u64,
) -> Result<SagaChoreographyEvent, AcceptedStepError> {
    let key = scope_key(saga_type, saga_id);
    record_accepted_progress_inner(actor, &key, execution_id, now_millis, true)
}

struct AcceptedProgressSnapshot {
    context: SagaContext,
    participant_id: Box<str>,
    execution_id: StepExecutionId,
    policy: AcceptedStepPolicy,
    compensation_available: bool,
    old_deadline: u64,
    hard_deadline: u64,
}

fn snapshot_accepted_progress<A: HasSagaParticipantSupport>(
    actor: &A,
    key: &SagaScopeKey,
    execution_id: &StepExecutionId,
    is_compensation: bool,
) -> Result<AcceptedProgressSnapshot, AcceptedStepError> {
    let not_found = || AcceptedStepError::NotFound {
        saga_id: key.1,
        execution_id: execution_id.clone(),
    };
    if is_compensation {
        let accepted = actor
            .saga_support()
            .accepted_workflow_compensations
            .get(key)
            .ok_or_else(not_found)?;
        Ok(AcceptedProgressSnapshot {
            context: accepted.context.clone(),
            participant_id: accepted.participant_id.clone(),
            execution_id: accepted.execution_id.clone(),
            policy: accepted.policy.clone(),
            compensation_available: !accepted.compensation_data.is_empty(),
            old_deadline: accepted.deadline_at_millis,
            hard_deadline: accepted.hard_deadline_at_millis,
        })
    } else {
        let accepted = actor
            .saga_support()
            .accepted_workflow_steps
            .get(key)
            .ok_or_else(not_found)?;
        Ok(AcceptedProgressSnapshot {
            context: accepted.context.clone(),
            participant_id: accepted.participant_id.clone(),
            execution_id: accepted.execution_id.clone(),
            policy: accepted.policy.clone(),
            compensation_available: !accepted.compensation_data.is_empty(),
            old_deadline: accepted.deadline_at_millis,
            hard_deadline: accepted.hard_deadline_at_millis,
        })
    }
}

fn record_accepted_progress_inner<A: SagaStateExt>(
    actor: &mut A,
    key: &SagaScopeKey,
    execution_id: StepExecutionId,
    now_millis: u64,
    is_compensation: bool,
) -> Result<SagaChoreographyEvent, AcceptedStepError> {
    let saga_id = key.1;
    let snapshot = snapshot_accepted_progress(actor, key, &execution_id, is_compensation)?;
    if snapshot.execution_id != execution_id {
        return Err(AcceptedStepError::ExecutionIdMismatch {
            saga_id,
            expected: snapshot.execution_id,
            actual: execution_id,
        });
    }
    let deadline_at_millis = now_millis
        .saturating_add(duration_to_millis_saturating(snapshot.policy.idle_timeout))
        .min(snapshot.hard_deadline)
        .max(snapshot.old_deadline);
    persist_deadline_renewal(
        actor,
        &snapshot.context,
        &execution_id,
        is_compensation,
        deadline_at_millis,
        now_millis,
    )?;
    if is_compensation {
        if let Some(entry) = actor
            .saga_support_mut()
            .accepted_workflow_compensations
            .get_mut(key)
        {
            entry.deadline_at_millis = deadline_at_millis;
        }
    } else if let Some(entry) = actor
        .saga_support_mut()
        .accepted_workflow_steps
        .get_mut(key)
    {
        entry.deadline_at_millis = deadline_at_millis;
    }
    let mut context = snapshot.context;
    context.event_timestamp_millis = now_millis;
    if is_compensation {
        Ok(SagaChoreographyEvent::CompensationAccepted {
            context,
            participant_id: snapshot.participant_id,
            execution_id,
            deadline_at_millis,
            hard_deadline_at_millis: snapshot.hard_deadline,
        })
    } else {
        Ok(SagaChoreographyEvent::StepAccepted {
            context,
            participant_id: snapshot.participant_id,
            execution_id,
            deadline_at_millis,
            hard_deadline_at_millis: snapshot.hard_deadline,
            timeouts_enabled: true,
            timeout_outcome: snapshot.policy.timeout_outcome,
            compensation_available: snapshot.compensation_available,
        })
    }
}

fn persist_deadline_renewal<A: SagaStateExt>(
    actor: &A,
    context: &SagaContext,
    execution_id: &StepExecutionId,
    is_compensation: bool,
    deadline_at_millis: u64,
    renewed_at_millis: u64,
) -> Result<(), AcceptedStepError> {
    let saga_id = context.saga_id;
    let durability = |source: SagaStateStoreError| {
        accepted_durability_error(saga_id, execution_id.clone(), source.to_string().into())
    };
    if actor
        .terminal_run_outcome_strict(context)
        .map_err(durability)?
        .is_some()
    {
        return Err(AcceptedStepError::AlreadyTerminal {
            saga_id,
            execution_id: execution_id.clone(),
        });
    }
    if !is_compensation
        && actor.saga_support().has_resolved_workflow_step_for_type(
            &context.saga_type,
            saga_id,
            execution_id,
        )
    {
        return Err(AcceptedStepError::AlreadyResolved {
            saga_id,
            execution_id: execution_id.clone(),
        });
    }
    actor
        .record_event_for_run_strict(
            context,
            ParticipantEvent::AcceptedDeadlineRenewed {
                context: context.clone(),
                execution_id: execution_id.clone(),
                is_compensation,
                deadline_at_millis,
                renewed_at_millis,
            },
        )
        .map_err(durability)
}

fn record_accepted_step_metadata<A>(
    actor: &A,
    accepted: &AcceptedWorkflowStep,
) -> Result<(), SagaStateStoreError>
where
    A: SagaStateExt,
{
    actor.record_event_for_run_strict(
        &accepted.context,
        ParticipantEvent::AcceptedStepRecorded {
            context: accepted.context.clone(),
            participant_id: accepted.participant_id.clone(),
            execution_id: accepted.execution_id.clone(),
            idle_timeout_millis: duration_to_millis_saturating(accepted.policy.idle_timeout),
            hard_timeout_millis: duration_to_millis_saturating(accepted.policy.hard_timeout),
            timeout_outcome: accepted.policy.timeout_outcome.clone(),
            saga_input: accepted.saga_input.clone(),
            compensation_data: accepted.compensation_data.clone(),
            accepted_at_millis: accepted.accepted_at_millis,
            deadline_at_millis: accepted.deadline_at_millis,
            hard_deadline_at_millis: accepted.hard_deadline_at_millis,
        },
    )
}

pub fn poll_accepted_workflow_step_timeouts<A>(
    actor: &mut A,
    now_millis: u64,
) -> Vec<SagaChoreographyEvent>
where
    A: SagaStateExt,
{
    let expired = actor
        .saga_support()
        .accepted_workflow_steps
        .iter()
        .filter_map(|(key, accepted)| {
            if actor.saga_support().has_resolved_workflow_step_for_type(
                &key.0,
                key.1,
                &accepted.execution_id,
            ) {
                return None;
            }
            if now_millis > accepted.hard_deadline_at_millis {
                Some((key.clone(), accepted.execution_id.clone(), true))
            } else if now_millis > accepted.deadline_at_millis {
                Some((key.clone(), accepted.execution_id.clone(), false))
            } else {
                None
            }
        })
        .collect::<Vec<_>>();

    expired
        .into_iter()
        .filter_map(|(key, execution_id, hard_timeout)| {
            resolve_accepted_timeout_for_type(
                actor,
                &key.0,
                key.1,
                execution_id,
                hard_timeout,
                now_millis,
            )
            .ok()
        })
        .collect()
}

pub(super) fn resolve_accepted_timeout_for_type<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    hard_timeout: bool,
    timed_out_at_millis: u64,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
{
    let key = scope_key(saga_type, saga_id);
    let accepted = accepted_step_for_resolution_key(actor, &key, &execution_id)?;
    let timeout_kind = if hard_timeout { "hard" } else { "idle" };
    let reason: Box<str> = format!(
        "accepted step {timeout_kind} timeout saga_id={} step={} execution_id={}",
        saga_id.get(),
        accepted.context.step_name,
        accepted.execution_id
    )
    .into_boxed_str();

    match accepted.policy.timeout_outcome {
        AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation,
        } => record_accepted_step_failure(
            actor,
            key,
            accepted,
            reason,
            Some(timeout_kind.into()),
            requires_compensation,
            timed_out_at_millis,
        ),
        AcceptedStepTimeoutOutcome::QuarantineSaga => {
            actor
                .record_event_for_run_strict(
                    &accepted.context,
                    ParticipantEvent::Quarantined {
                        reason: reason.clone(),
                        quarantined_at_millis: timed_out_at_millis,
                    },
                )
                .map_err(|source| {
                    accepted_durability_error(
                        saga_id,
                        execution_id.clone(),
                        format!("{source:?}").into(),
                    )
                })?;
            actor
                .saga_support_mut()
                .accepted_workflow_steps
                .remove(&key);
            mark_accepted_step_resolved_for_type(actor, saga_type, saga_id, execution_id);
            if let Some(entry) = actor.saga_states().remove(&key) {
                let new_state = entry.into_quarantined(reason.clone(), timed_out_at_millis);
                actor
                    .saga_states()
                    .insert(key, SagaStateEntry::Quarantined(new_state));
            }
            actor.latch_terminal_for_type(saga_type, saga_id, true);
            let step = accepted.context.step_name.clone();
            let mut context = accepted.context;
            context.event_timestamp_millis = timed_out_at_millis;
            Ok(SagaChoreographyEvent::SagaQuarantined {
                context,
                reason,
                step,
                participant_id: accepted.participant_id,
            })
        }
    }
}

fn find_accepted_step_key<A>(
    actor: &A,
    saga_id: SagaId,
    execution_id: &StepExecutionId,
) -> Result<SagaScopeKey, AcceptedStepError>
where
    A: HasSagaParticipantSupport,
{
    if let Some(found) = find_accepted_key_in(
        &actor.saga_support().accepted_workflow_steps,
        saga_id,
        execution_id,
        |entry| &entry.execution_id,
        "multiple accepted steps active for saga_id; use *_for_type API",
    )? {
        return Ok(found);
    }
    if actor
        .saga_support()
        .resolved_workflow_steps
        .iter()
        .any(|((_, id), steps)| *id == saga_id && steps.contains(execution_id))
    {
        return Err(AcceptedStepError::AlreadyResolved {
            saga_id,
            execution_id: execution_id.clone(),
        });
    }
    if actor
        .saga_support()
        .terminal_sagas
        .iter()
        .any(|(_, id)| *id == saga_id)
    {
        return Err(AcceptedStepError::AlreadyTerminal {
            saga_id,
            execution_id: execution_id.clone(),
        });
    }
    Err(AcceptedStepError::NotFound {
        saga_id,
        execution_id: execution_id.clone(),
    })
}

fn accepted_step_for_resolution_key<A>(
    actor: &A,
    key: &SagaScopeKey,
    execution_id: &StepExecutionId,
) -> Result<AcceptedWorkflowStep, AcceptedStepError>
where
    A: SagaStateExt,
{
    let saga_id = key.1;
    if actor.saga_support().terminal_sagas.contains(key) {
        return Err(AcceptedStepError::AlreadyTerminal {
            saga_id,
            execution_id: execution_id.clone(),
        });
    }
    if actor
        .saga_support()
        .resolved_workflow_steps
        .get(key)
        .is_some_and(|steps| steps.contains(execution_id))
    {
        return Err(AcceptedStepError::AlreadyResolved {
            saga_id,
            execution_id: execution_id.clone(),
        });
    }
    let Some(accepted) = actor.saga_support().accepted_workflow_steps.get(key) else {
        return Err(AcceptedStepError::NotFound {
            saga_id,
            execution_id: execution_id.clone(),
        });
    };
    if accepted.execution_id != *execution_id {
        let expected = accepted.execution_id.clone();
        return Err(AcceptedStepError::ExecutionIdMismatch {
            saga_id,
            expected,
            actual: execution_id.clone(),
        });
    }
    ensure_run_non_terminal(actor, &accepted.context, execution_id)?;
    Ok(accepted.clone())
}

pub(crate) fn mark_accepted_step_resolved_for_type<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
) where
    A: HasSagaParticipantSupport,
{
    let key = scope_key(saga_type, saga_id);
    actor
        .saga_support_mut()
        .resolved_workflow_steps
        .entry(key)
        .or_default()
        .insert(execution_id);
}

pub(crate) fn mark_matching_accepted_step_failed<A>(actor: &mut A, event: &SagaChoreographyEvent)
where
    A: SagaStateExt,
{
    let SagaChoreographyEvent::StepFailed {
        context,
        error_code,
        error,
        requires_compensation,
        ..
    } = event
    else {
        return;
    };
    if !matches!(error_code.as_deref(), Some("idle" | "hard"))
        || !error.starts_with("accepted step ")
        || !error.contains(" timeout")
    {
        return;
    }
    if *requires_compensation {
        return;
    }
    let saga_id = context.saga_id;
    let key = scope_key(&context.saga_type, saga_id);
    let Some(accepted) = actor.saga_support().accepted_workflow_steps.get(&key) else {
        return;
    };
    if accepted.context.step_name != context.step_name
        || accepted.context.saga_type != context.saga_type
        || accepted.context.saga_started_at_millis != context.saga_started_at_millis
    {
        return;
    }
    let execution_id = accepted.execution_id.clone();
    let accepted_context = accepted.context.clone();
    match actor
        .saga_store()
        .read_for_saga_type(&context.saga_type, saga_id)
    {
        Ok(entries) => {
            let run = current_run(&entries);
            if run.terminal.is_none() {
                let owns_run = run.identity
                    == Some((
                        accepted_context.saga_type.as_ref(),
                        accepted_context.saga_started_at_millis,
                    ));
                if !owns_run {
                    return;
                }
                if run_still_pending(actor, &accepted_context)
                    && let Err(source) = actor.record_event_for_run_strict(
                        &accepted_context,
                        ParticipantEvent::StepExecutionFailed {
                            error: error.clone(),
                            requires_compensation: false,
                            failed_at_millis: context.event_timestamp_millis,
                        },
                    )
                {
                    tracing::error!(
                        target: "core::saga",
                        event = "accepted_timeout_resolution_persistence_failed",
                        saga_id = saga_id.get(),
                        error = %source
                    );
                    return;
                }
            }
        }
        Err(source) => {
            tracing::error!(
                target: "core::saga",
                event = "accepted_timeout_resolution_unreadable",
                saga_id = saga_id.get(),
                error = %source
            );
            return;
        }
    }
    actor
        .saga_support_mut()
        .accepted_workflow_steps
        .remove(&key);
    mark_accepted_step_resolved_for_type(actor, &context.saga_type, saga_id, execution_id);
}

/// True while the run still has unresolved accepted forward work in the journal.
fn run_still_pending<A: SagaStateExt>(actor: &A, context: &SagaContext) -> bool {
    actor
        .participant_run_evidence_strict(context)
        .map(|evidence| evidence.accepted_forward_pending)
        // Unreadable evidence is not proof of resolution; attempt the write.
        .unwrap_or(true)
}
