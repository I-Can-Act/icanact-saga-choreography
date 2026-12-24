//! Accepted forward step and accepted compensation durable lifecycle.

use std::panic::{AssertUnwindSafe, catch_unwind};

use icanact_core::local::PublishStats;

use super::recovery::current_run;
use super::{
    compensation_accepted_event, duration_to_millis_saturating, executing_state_from_context,
    step_accepted_event,
};
use crate::state_ext::{SagaStateStoreError, analyze_entries};
use crate::support::{AcceptedWorkflowCompensation, AcceptedWorkflowStep};
use crate::{
    AcceptedCompensationCompletion, AcceptedCompensationFailure, AcceptedStepCompletion,
    AcceptedStepError, AcceptedStepFailure, AcceptedStepPolicy, AcceptedStepTimeoutOutcome,
    AsyncSagaParticipant, HasAsyncSagaWorkflowParticipants, HasSagaParticipantSupport,
    HasSagaWorkflowParticipants, ParticipantAdmission, ParticipantEvent, ParticipantForwardOutcome,
    ParticipantStore, ParticipantTerminalKind, SagaChoreographyEvent, SagaContext, SagaId,
    SagaParticipant, SagaStateEntry, SagaStateExt, StepExecutionId,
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

fn publish_accepted_event<A: HasSagaParticipantSupport>(
    actor: &A,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    event: SagaChoreographyEvent,
) -> Result<PublishStats, AcceptedStepError> {
    actor
        .saga_support()
        .publish(event)
        .map_err(|err| accepted_durability_error(saga_id, execution_id, err.to_string().into()))
}

fn quarantine_accepted_metadata_failure<A: SagaStateExt>(
    actor: &mut A,
    accepted: &AcceptedWorkflowStep,
    cause: &SagaStateStoreError,
) {
    let reason = format!("accepted step metadata persistence failed: {cause}");
    if !accepted.compensation_data.is_empty()
        && let Err(error) = actor.retain_reconciliation_evidence_strict(
            &accepted.context,
            &[],
            &accepted.compensation_data,
            &reason,
        )
    {
        tracing::error!(
            target: "core::saga",
            event = "accepted_step_reconciliation_evidence_failed",
            saga_id = accepted.context.saga_id.get(),
            error = %error
        );
    }
    let now = actor.now_millis();
    persist_quarantine_batch(actor, &accepted.context, &reason, now);
}

fn persist_quarantine_batch<A: SagaStateExt>(
    actor: &mut A,
    context: &SagaContext,
    reason: &str,
    at_millis: u64,
) {
    if let Some(run) = actor
        .saga_support_mut()
        .run_state_mut(&context.saga_type, context.saga_id)
        && let Some(entry) = run.state.take()
    {
        run.state = Some(SagaStateEntry::Quarantined(
            entry.into_quarantined(reason.into(), at_millis),
        ));
    }
    actor.record_saga_run_start_for_type(
        &context.saga_type,
        context.saga_id,
        context.saga_started_at_millis,
    );
    actor.latch_terminal_for_type(&context.saga_type, context.saga_id, true);

    let (has_run_record, already_quarantined, tombstone_is_quarantined) = match actor
        .saga_store()
        .read_for_saga_type(&context.saga_type, context.saga_id)
    {
        Ok(entries) => {
            let analysis = analyze_entries(&entries, Some(context));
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
            )
        }
        Err(error) => {
            tracing::error!(
                target: "core::saga",
                event = "accepted_quarantine_read_failed",
                saga_id = context.saga_id.get(),
                error = %error
            );
            (false, false, false)
        }
    };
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
    if !tombstone_is_quarantined {
        batch.push(ParticipantEvent::ParticipantTerminalRecorded {
            saga_type: context.saga_type.clone(),
            saga_started_at_millis: context.saga_started_at_millis,
            outcome: ParticipantTerminalKind::Quarantined,
            reason: reason.into(),
            recorded_at_millis: at_millis,
        });
    }
    if !batch.is_empty()
        && let Err(error) = actor.record_batch_for_run_strict(context, batch)
    {
        tracing::error!(
            target: "core::saga",
            event = "accepted_quarantine_persistence_failed",
            saga_id = context.saga_id.get(),
            error = %error
        );
    }
}

#[must_use = "accepted step event must be published or handled"]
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
    actor.saga_support_mut().reconcile_cancelled_async();
    let saga_id = context.saga_id;
    let saga_type = context.saga_type.clone();
    validate_accepted_policy(&policy, &execution_id)?;

    admit_low_level_accept(actor, &context, &execution_id)?;
    if actor
        .saga_support()
        .is_terminal_latched_for_type(&saga_type, saga_id)
    {
        return Err(AcceptedStepError::AlreadyTerminal {
            saga_id,
            execution_id,
        });
    }
    if actor
        .saga_support()
        .has_resolved_workflow_step_for_type(&saga_type, saga_id, &execution_id)
    {
        return Err(AcceptedStepError::AlreadyResolved {
            saga_id,
            execution_id,
        });
    }
    if actor
        .saga_support()
        .has_accepted_workflow_step_for_type(&saga_type, saga_id)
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
    if let Err(source) = record_accepted_step_metadata(actor, &accepted_step) {
        quarantine_accepted_metadata_failure(actor, &accepted_step, &source);
        return Err(accepted_durability_error(
            saga_id,
            execution_id,
            format!("{source:?}").into(),
        ));
    }

    let event = step_accepted_event(&accepted_step, accepted_step.context.clone(), true);
    let run = actor
        .saga_support_mut()
        .ensure_run_state(&saga_type, saga_id);
    run.state = Some(SagaStateEntry::Executing(state));
    run.accepted_step = Some(accepted_step);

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
    let saga_type = context.saga_type.clone();
    validate_accepted_policy(&policy, &execution_id)?;
    if actor
        .saga_support()
        .is_terminal_latched_for_type(&saga_type, saga_id)
    {
        return Err(AcceptedStepError::AlreadyTerminal {
            saga_id,
            execution_id,
        });
    }
    if actor
        .saga_support()
        .has_accepted_workflow_step_for_type(&saga_type, saga_id)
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
    if let Err(source) = record_accepted_step_metadata(actor, &accepted_step) {
        quarantine_accepted_metadata_failure(actor, &accepted_step, &source);
        return Err(accepted_durability_error(
            saga_id,
            execution_id,
            format!("{source:?}").into(),
        ));
    }
    let event = step_accepted_event(&accepted_step, accepted_step.context.clone(), true);
    actor
        .saga_support_mut()
        .ensure_run_state(&saga_type, saga_id)
        .accepted_step = Some(accepted_step);

    Ok(event)
}

#[must_use = "accepted step completion event must be published or handled"]
pub fn complete_accepted_step<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedStepCompletion,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
{
    actor.saga_support_mut().reconcile_cancelled_async();
    let accepted = match accepted_step_for_resolution(actor, saga_type, saga_id, &execution_id) {
        Ok(accepted) => accepted,
        Err(error) if is_late_completion_error(&error) => {
            return retain_late_accepted_completion(
                actor,
                saga_type,
                saga_id,
                execution_id,
                &completion,
                error,
            );
        }
        Err(error) => return Err(error),
    };

    // Guard against completing an accepted step that was already rejected or
    // moved into reconciliation/quarantine durably.
    let entries = actor
        .saga_store()
        .read_for_saga_type(saga_type, saga_id)
        .map_err(|source| {
            accepted_durability_error(saga_id, execution_id.clone(), format!("{source:?}").into())
        })?;
    let analysis = analyze_entries(&entries, Some(&accepted.context));
    if let Some((kind, _)) = analysis.terminal_of(&accepted.context) {
        let err = AcceptedStepError::AlreadyTerminal {
            saga_id,
            execution_id: execution_id.clone(),
        };
        if kind == ParticipantTerminalKind::Completed {
            return Err(err);
        }
        return retain_late_accepted_completion(
            actor,
            saga_type,
            saga_id,
            execution_id,
            &completion,
            err,
        );
    }
    let evidence = &analysis.evidence;
    if evidence.forward_definitively_rejected {
        return Err(AcceptedStepError::AlreadyResolved {
            saga_id,
            execution_id,
        });
    }
    if !evidence.accepted_forward_pending || evidence.quarantined || evidence.needs_reconciliation {
        let err = AcceptedStepError::AlreadyResolved {
            saga_id,
            execution_id: execution_id.clone(),
        };
        return retain_late_accepted_completion(
            actor,
            saga_type,
            saga_id,
            execution_id,
            &completion,
            err,
        );
    }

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
    if let Err(source) = actor.record_forward_outcome_strict(&outcome) {
        retain_failed_accepted_result(actor, &accepted.context, &completion, &source);
        return Err(accepted_durability_error(
            saga_id,
            execution_id,
            format!("{source:?}").into(),
        ));
    }
    let run = actor
        .saga_support_mut()
        .ensure_run_state(saga_type, saga_id);
    run.accepted_step = None;
    if let Some(SagaStateEntry::Executing(state)) = run.state.take() {
        run.state = Some(SagaStateEntry::Completed(state.complete(
            completion.output,
            completion.compensation_data,
            completion.completed_at_millis,
        )));
    }
    run.resolved_steps.insert(execution_id);

    Ok(outcome.completion_event())
}

#[must_use = "publish result must be checked for delivery errors"]
pub fn complete_accepted_step_and_publish<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedStepCompletion,
) -> Result<PublishStats, AcceptedStepError>
where
    A: SagaStateExt,
{
    let event =
        complete_accepted_step(actor, saga_type, saga_id, execution_id.clone(), completion)?;
    publish_accepted_event(actor, saga_id, execution_id, event)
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
    let now = actor.now_millis();
    persist_quarantine_batch(actor, context, &reason, now);
}

/// Late callbacks use retained accepted identity even after restart or successor
/// admission, strictly scoped by `(saga_type, saga_id)`. The returned event is
/// quarantine, never step success.
fn retain_late_accepted_completion<A: SagaStateExt>(
    actor: &mut A,
    saga_type: &str,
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
        .read_for_saga_type(saga_type, saga_id)
        .map_err(|source| durability(SagaStateStoreError::Journal(source)))?;
    let mut identified: Option<(SagaContext, Box<str>)> = None;
    for entry in entries.iter().rev() {
        if let ParticipantEvent::AcceptedStepRecorded {
            context,
            participant_id,
            execution_id: recorded,
            ..
        } = &entry.event
            && recorded == &execution_id
            && context.saga_type.as_ref() == saga_type
        {
            if let Some((previous, _)) = &identified {
                if previous.saga_started_at_millis != context.saga_started_at_millis {
                    return Err(accepted_durability_error(
                        saga_id,
                        execution_id,
                        "callback execution id names multiple runs; explicit run-aware application reconciliation required".into(),
                    ));
                }
            } else {
                identified = Some((context.clone(), participant_id.clone()));
            }
        }
    }
    let Some((context, participant_id)) = identified else {
        return Err(original_error);
    };
    let analysis = analyze_entries(&entries, Some(&context));
    let outcome = analysis.terminal_of(&context).map(|(k, _)| k);
    if outcome == Some(ParticipantTerminalKind::Completed) {
        return Err(original_error);
    }
    if outcome.is_none()
        && analysis.evidence.forward_outcome.is_some()
        && !analysis.evidence.needs_reconciliation
    {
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
    let now = actor.now_millis();
    persist_quarantine_batch(actor, &context, reason, now);
    Ok(SagaChoreographyEvent::SagaQuarantined {
        step: context.step_name.clone(),
        participant_id,
        context,
        reason: reason.into(),
    })
}

#[allow(clippy::too_many_arguments)]
fn record_accepted_step_failure<A: SagaStateExt>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    accepted: AcceptedWorkflowStep,
    reason: Box<str>,
    error_code: Option<Box<str>>,
    requires_compensation: bool,
    failed_at_millis: u64,
) -> Result<SagaChoreographyEvent, AcceptedStepError> {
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
    let run = actor
        .saga_support_mut()
        .ensure_run_state(saga_type, saga_id);
    if !requires_compensation {
        run.accepted_step = None;
        if let Some(SagaStateEntry::Executing(state)) = run.state.take() {
            run.state = Some(SagaStateEntry::Failed(state.fail(
                reason.clone(),
                false,
                failed_at_millis,
            )));
        }
    }
    run.resolved_steps.insert(execution_id);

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

#[must_use = "accepted step failure event must be published or handled"]
pub fn fail_accepted_step<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    failure: AcceptedStepFailure,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
{
    actor.saga_support_mut().reconcile_cancelled_async();
    let accepted = accepted_step_for_resolution(actor, saga_type, saga_id, &execution_id)?;
    record_accepted_step_failure(
        actor,
        saga_type,
        saga_id,
        accepted,
        failure.reason,
        None,
        failure.requires_compensation,
        failure.failed_at_millis,
    )
}

#[must_use = "publish result must be checked for delivery errors"]
pub fn fail_accepted_step_and_publish<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    failure: AcceptedStepFailure,
) -> Result<PublishStats, AcceptedStepError>
where
    A: SagaStateExt,
{
    let event = fail_accepted_step(actor, saga_type, saga_id, execution_id.clone(), failure)?;
    publish_accepted_event(actor, saga_id, execution_id, event)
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
    let saga_type = context.saga_type.clone();
    validate_accepted_policy(&policy, &execution_id)?;
    if actor
        .saga_support()
        .has_accepted_workflow_compensation_for_type(&saga_type, saga_id)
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
        .ensure_run_state(&saga_type, saga_id)
        .accepted_compensation = Some(accepted);

    Ok(event)
}

fn complete_accepted_compensation_with_hook<A, FHook>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
    on_completed: FHook,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
    FHook: FnOnce(&mut A, &SagaContext),
{
    let event = complete_accepted_compensation_for_type(
        actor,
        saga_type,
        saga_id,
        execution_id,
        completion,
    )?;
    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| on_completed(actor, event.context()))) {
        let message = super::recovery::panic_message_from_payload(payload.as_ref());
        tracing::error!(
            target: "core::saga",
            event = "accepted_compensation_completed_hook_panicked",
            saga_id = saga_id.get(),
            saga_type,
            reason = %message
        );
    }
    Ok(event)
}

#[must_use = "accepted compensation completion event must be published or handled"]
pub fn complete_accepted_workflow_compensation<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt + HasSagaWorkflowParticipants,
{
    actor.saga_support_mut().reconcile_cancelled_async();
    let accepted = accepted_compensation_for_resolution(actor, saga_type, saga_id, &execution_id)?;
    let workflow = A::saga_workflows().iter().copied().find(|workflow| {
        workflow.step_name() == accepted.context.step_name.as_ref()
            && workflow
                .saga_types()
                .contains(&accepted.context.saga_type.as_ref())
    });
    let Some(workflow) = workflow else {
        return Err(AcceptedStepError::WorkflowNotFound {
            saga_id,
            saga_type: accepted.context.saga_type,
            step_name: accepted.context.step_name,
        });
    };
    complete_accepted_compensation_with_hook(
        actor,
        saga_type,
        saga_id,
        execution_id,
        completion,
        |actor, ctx| workflow.on_compensation_completed(actor, ctx),
    )
}

#[must_use = "publish result must be checked for delivery errors"]
pub fn complete_accepted_workflow_compensation_and_publish<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<PublishStats, AcceptedStepError>
where
    A: SagaStateExt + HasSagaWorkflowParticipants,
{
    let event = complete_accepted_workflow_compensation(
        actor,
        saga_type,
        saga_id,
        execution_id.clone(),
        completion,
    )?;
    publish_accepted_event(actor, saga_id, execution_id, event)
}

#[must_use = "accepted compensation completion event must be published or handled"]
pub fn complete_accepted_async_workflow_compensation<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt + HasAsyncSagaWorkflowParticipants,
{
    actor.saga_support_mut().reconcile_cancelled_async();
    let accepted = accepted_compensation_for_resolution(actor, saga_type, saga_id, &execution_id)?;
    let workflow = A::async_saga_workflows().iter().copied().find(|workflow| {
        workflow.step_name() == accepted.context.step_name.as_ref()
            && workflow
                .saga_types()
                .contains(&accepted.context.saga_type.as_ref())
    });
    let Some(workflow) = workflow else {
        return Err(AcceptedStepError::WorkflowNotFound {
            saga_id,
            saga_type: accepted.context.saga_type,
            step_name: accepted.context.step_name,
        });
    };
    complete_accepted_compensation_with_hook(
        actor,
        saga_type,
        saga_id,
        execution_id,
        completion,
        |actor, ctx| workflow.on_compensation_completed(actor, ctx),
    )
}

#[must_use = "publish result must be checked for delivery errors"]
pub fn complete_accepted_async_workflow_compensation_and_publish<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<PublishStats, AcceptedStepError>
where
    A: SagaStateExt + HasAsyncSagaWorkflowParticipants,
{
    let event = complete_accepted_async_workflow_compensation(
        actor,
        saga_type,
        saga_id,
        execution_id.clone(),
        completion,
    )?;
    publish_accepted_event(actor, saga_id, execution_id, event)
}

#[must_use = "accepted compensation completion event must be published or handled"]
pub fn complete_accepted_participant_compensation<P>(
    participant: &mut P,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    P: SagaStateExt + SagaParticipant,
{
    actor_reconcile(participant);
    complete_accepted_compensation_with_hook(
        participant,
        saga_type,
        saga_id,
        execution_id,
        completion,
        |p, ctx| p.on_compensation_completed(ctx),
    )
}

#[must_use = "publish result must be checked for delivery errors"]
pub fn complete_accepted_participant_compensation_and_publish<P>(
    participant: &mut P,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<PublishStats, AcceptedStepError>
where
    P: SagaStateExt + SagaParticipant,
{
    let event = complete_accepted_participant_compensation(
        participant,
        saga_type,
        saga_id,
        execution_id.clone(),
        completion,
    )?;
    publish_accepted_event(participant, saga_id, execution_id, event)
}

#[must_use = "accepted compensation completion event must be published or handled"]
pub fn complete_accepted_async_participant_compensation<P>(
    participant: &mut P,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    P: SagaStateExt + AsyncSagaParticipant,
{
    actor_reconcile(participant);
    complete_accepted_compensation_with_hook(
        participant,
        saga_type,
        saga_id,
        execution_id,
        completion,
        |p, ctx| p.on_compensation_completed(ctx),
    )
}

#[must_use = "publish result must be checked for delivery errors"]
pub fn complete_accepted_async_participant_compensation_and_publish<P>(
    participant: &mut P,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<PublishStats, AcceptedStepError>
where
    P: SagaStateExt + AsyncSagaParticipant,
{
    let event = complete_accepted_async_participant_compensation(
        participant,
        saga_type,
        saga_id,
        execution_id.clone(),
        completion,
    )?;
    publish_accepted_event(participant, saga_id, execution_id, event)
}

fn actor_reconcile<A: HasSagaParticipantSupport>(actor: &mut A) {
    actor.saga_support_mut().reconcile_cancelled_async();
}

pub(crate) fn complete_accepted_compensation_for_type<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
{
    actor.saga_support_mut().reconcile_cancelled_async();
    let accepted = accepted_compensation_for_resolution(actor, saga_type, saga_id, &execution_id)?;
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
    let run = actor
        .saga_support_mut()
        .ensure_run_state(saga_type, saga_id);
    run.accepted_compensation = None;
    if let Some(SagaStateEntry::Compensating(state)) = run.state.take() {
        run.state = Some(SagaStateEntry::Compensated(
            state.complete_compensation(completion.completed_at_millis),
        ));
    }
    run.resolved_steps.insert(execution_id);
    let mut context = accepted.context;
    context.event_timestamp_millis = completion.completed_at_millis;
    Ok(SagaChoreographyEvent::CompensationCompleted { context })
}

#[must_use = "accepted compensation failure event must be published or handled"]
pub fn fail_accepted_compensation<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    failure: AcceptedCompensationFailure,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
{
    actor.saga_support_mut().reconcile_cancelled_async();
    let accepted = accepted_compensation_for_resolution(actor, saga_type, saga_id, &execution_id)?;
    if failure.is_ambiguous {
        let entries = actor
            .saga_store()
            .read_for_saga_type(saga_type, saga_id)
            .map_err(|source| {
                accepted_durability_error(
                    saga_id,
                    execution_id.clone(),
                    format!("{source:?}").into(),
                )
            })?;
        let analysis = analyze_entries(&entries, Some(&accepted.context));
        let tombstone = analysis.tombstone_of(&accepted.context).map(|(k, _)| k);
        let already_quarantined = analysis.evidence.quarantined
            || tombstone == Some(ParticipantTerminalKind::Quarantined);
        let mut batch = Vec::new();
        if !already_quarantined {
            if !analysis.target_has_run_record {
                batch.push(ParticipantEvent::ParticipantRunRecorded {
                    saga_type: accepted.context.saga_type.clone(),
                    saga_started_at_millis: accepted.context.saga_started_at_millis,
                    recorded_at_millis: failure.failed_at_millis,
                });
            }
            batch.push(ParticipantEvent::Quarantined {
                reason: failure.reason.clone(),
                quarantined_at_millis: failure.failed_at_millis,
            });
        }
        if tombstone != Some(ParticipantTerminalKind::Quarantined) {
            batch.push(ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: accepted.context.saga_type.clone(),
                saga_started_at_millis: accepted.context.saga_started_at_millis,
                outcome: ParticipantTerminalKind::Quarantined,
                reason: failure.reason.clone(),
                recorded_at_millis: failure.failed_at_millis,
            });
        }
        if !batch.is_empty() {
            actor
                .record_batch_for_run_strict(&accepted.context, batch)
                .map_err(|source| {
                    accepted_durability_error(
                        saga_id,
                        execution_id.clone(),
                        format!("{source:?}").into(),
                    )
                })?;
        }
    } else {
        actor
            .record_event_for_run_strict(
                &accepted.context,
                ParticipantEvent::CompensationFailed {
                    error: failure.reason.clone(),
                    is_ambiguous: false,
                    failed_at_millis: failure.failed_at_millis,
                },
            )
            .map_err(|source| {
                accepted_durability_error(
                    saga_id,
                    execution_id.clone(),
                    format!("{source:?}").into(),
                )
            })?;
    }
    let run = actor
        .saga_support_mut()
        .ensure_run_state(saga_type, saga_id);
    run.accepted_compensation = None;
    if failure.is_ambiguous {
        if let Some(entry) = run.state.take() {
            run.state = Some(SagaStateEntry::Quarantined(
                entry.into_quarantined(failure.reason.clone(), failure.failed_at_millis),
            ));
        }
        run.resolved_steps.insert(execution_id);
        actor.latch_terminal_for_type(saga_type, saga_id, true);
    } else {
        if let Some(SagaStateEntry::Compensating(state)) = run.state.take() {
            run.state = Some(SagaStateEntry::Failed(state.fail(
                failure.reason.clone(),
                false,
                failure.failed_at_millis,
            )));
        }
        run.resolved_steps.insert(execution_id);
    }
    let mut context = accepted.context;
    context.event_timestamp_millis = failure.failed_at_millis;
    Ok(SagaChoreographyEvent::CompensationFailed {
        context,
        participant_id: accepted.participant_id,
        error: failure.reason,
        is_ambiguous: failure.is_ambiguous,
    })
}

#[must_use = "publish result must be checked for delivery errors"]
pub fn fail_accepted_compensation_and_publish<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    failure: AcceptedCompensationFailure,
) -> Result<PublishStats, AcceptedStepError>
where
    A: SagaStateExt,
{
    let event =
        fail_accepted_compensation(actor, saga_type, saga_id, execution_id.clone(), failure)?;
    publish_accepted_event(actor, saga_id, execution_id, event)
}

fn accepted_compensation_for_resolution<A>(
    actor: &A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: &StepExecutionId,
) -> Result<AcceptedWorkflowCompensation, AcceptedStepError>
where
    A: SagaStateExt,
{
    let Some(accepted) = actor
        .saga_support()
        .accepted_compensation_for_type(saga_type, saga_id)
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
#[must_use = "accepted step progress event must be published or handled"]
pub fn record_accepted_step_progress<A: SagaStateExt>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    now_millis: u64,
) -> Result<SagaChoreographyEvent, AcceptedStepError> {
    actor.saga_support_mut().reconcile_cancelled_async();
    record_accepted_progress_inner(actor, saga_type, saga_id, execution_id, now_millis, false)
}

#[must_use = "publish result must be checked for delivery errors"]
pub fn record_accepted_step_progress_and_publish<A: SagaStateExt>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    now_millis: u64,
) -> Result<PublishStats, AcceptedStepError> {
    let event =
        record_accepted_step_progress(actor, saga_type, saga_id, execution_id.clone(), now_millis)?;
    publish_accepted_event(actor, saga_id, execution_id, event)
}

/// Persist the renewed idle deadline before returning a choreography heartbeat.
#[must_use = "accepted compensation progress event must be published or handled"]
pub fn record_accepted_compensation_progress<A: SagaStateExt>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    now_millis: u64,
) -> Result<SagaChoreographyEvent, AcceptedStepError> {
    actor.saga_support_mut().reconcile_cancelled_async();
    record_accepted_progress_inner(actor, saga_type, saga_id, execution_id, now_millis, true)
}

#[must_use = "publish result must be checked for delivery errors"]
pub fn record_accepted_compensation_progress_and_publish<A: SagaStateExt>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    now_millis: u64,
) -> Result<PublishStats, AcceptedStepError> {
    let event = record_accepted_compensation_progress(
        actor,
        saga_type,
        saga_id,
        execution_id.clone(),
        now_millis,
    )?;
    publish_accepted_event(actor, saga_id, execution_id, event)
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
    saga_type: &str,
    saga_id: SagaId,
    execution_id: &StepExecutionId,
    is_compensation: bool,
) -> Result<AcceptedProgressSnapshot, AcceptedStepError> {
    let not_found = || AcceptedStepError::NotFound {
        saga_id,
        execution_id: execution_id.clone(),
    };
    if is_compensation {
        let accepted = actor
            .saga_support()
            .accepted_compensation_for_type(saga_type, saga_id)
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
            .accepted_step_for_type(saga_type, saga_id)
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
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    now_millis: u64,
    is_compensation: bool,
) -> Result<SagaChoreographyEvent, AcceptedStepError> {
    let snapshot =
        snapshot_accepted_progress(actor, saga_type, saga_id, &execution_id, is_compensation)?;
    if snapshot.execution_id != execution_id {
        return Err(AcceptedStepError::ExecutionIdMismatch {
            saga_id,
            expected: snapshot.execution_id,
            actual: execution_id,
        });
    }
    if now_millis > snapshot.old_deadline || now_millis > snapshot.hard_deadline {
        return Err(AcceptedStepError::AlreadyResolved {
            saga_id,
            execution_id,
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
    if let Some(run) = actor.saga_support_mut().run_state_mut(saga_type, saga_id) {
        if is_compensation {
            if let Some(entry) = run.accepted_compensation.as_mut() {
                entry.deadline_at_millis = deadline_at_millis;
            }
        } else if let Some(entry) = run.accepted_step.as_mut() {
            entry.deadline_at_millis = deadline_at_millis;
        }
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

#[must_use]
pub fn poll_accepted_step_timeouts<A>(actor: &mut A, now_millis: u64) -> Vec<SagaChoreographyEvent>
where
    A: SagaStateExt,
{
    actor.saga_support_mut().reconcile_cancelled_async();
    let expired: Vec<(Box<str>, SagaId, StepExecutionId, bool)> = actor
        .saga_support()
        .runs
        .iter()
        .filter_map(|(key, run)| {
            let accepted = run.accepted_step.as_ref()?;
            if run.resolved_steps.contains(&accepted.execution_id) {
                return None;
            }
            if now_millis > accepted.hard_deadline_at_millis {
                Some((
                    key.saga_type().into(),
                    key.saga_id(),
                    accepted.execution_id.clone(),
                    true,
                ))
            } else if now_millis > accepted.deadline_at_millis {
                Some((
                    key.saga_type().into(),
                    key.saga_id(),
                    accepted.execution_id.clone(),
                    false,
                ))
            } else {
                None
            }
        })
        .collect();

    let mut out = Vec::new();
    for (saga_type, saga_id, execution_id, hard_timeout) in expired {
        match resolve_accepted_timeout_for_type(
            actor,
            &saga_type,
            saga_id,
            execution_id,
            hard_timeout,
            now_millis,
        ) {
            Ok(event) => out.push(event),
            Err(error) => {
                tracing::error!(
                    target: "core::saga",
                    event = "accepted_step_timeout_resolution_failed",
                    saga_id = saga_id.get(),
                    saga_type = %saga_type,
                    %error
                );
            }
        }
    }
    out
}

#[must_use]
pub fn poll_accepted_compensation_timeouts<A>(
    actor: &mut A,
    now_millis: u64,
) -> Vec<SagaChoreographyEvent>
where
    A: SagaStateExt,
{
    actor.saga_support_mut().reconcile_cancelled_async();
    let expired: Vec<(Box<str>, SagaId, StepExecutionId, bool)> = actor
        .saga_support()
        .runs
        .iter()
        .filter_map(|(key, run)| {
            let accepted = run.accepted_compensation.as_ref()?;
            if now_millis > accepted.hard_deadline_at_millis {
                Some((
                    key.saga_type().into(),
                    key.saga_id(),
                    accepted.execution_id.clone(),
                    true,
                ))
            } else if now_millis > accepted.deadline_at_millis {
                Some((
                    key.saga_type().into(),
                    key.saga_id(),
                    accepted.execution_id.clone(),
                    false,
                ))
            } else {
                None
            }
        })
        .collect();

    let mut out = Vec::new();
    for (saga_type, saga_id, execution_id, hard_timeout) in expired {
        let timeout_kind = if hard_timeout { "hard" } else { "idle" };
        let reason: Box<str> = format!(
            "accepted compensation {timeout_kind} timeout saga_id={} execution_id={}",
            saga_id.get(),
            execution_id
        )
        .into_boxed_str();
        let failure = AcceptedCompensationFailure {
            failed_at_millis: now_millis,
            reason: reason.clone(),
            is_ambiguous: true,
        };
        match fail_accepted_compensation(actor, &saga_type, saga_id, execution_id, failure) {
            Ok(SagaChoreographyEvent::CompensationFailed {
                context,
                participant_id,
                error,
                ..
            }) => {
                let step = context.step_name.clone();
                out.push(SagaChoreographyEvent::SagaQuarantined {
                    context,
                    reason: error,
                    step,
                    participant_id,
                });
            }
            Ok(other) => out.push(other),
            Err(error) => {
                tracing::error!(
                    target: "core::saga",
                    event = "accepted_compensation_timeout_resolution_failed",
                    saga_id = saga_id.get(),
                    saga_type = %saga_type,
                    %error
                );
            }
        }
    }
    out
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
    let accepted = accepted_step_for_resolution(actor, saga_type, saga_id, &execution_id)?;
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
            saga_type,
            saga_id,
            accepted,
            reason,
            Some(timeout_kind.into()),
            requires_compensation,
            timed_out_at_millis,
        ),
        AcceptedStepTimeoutOutcome::QuarantineSaga => {
            let entries = actor
                .saga_store()
                .read_for_saga_type(saga_type, saga_id)
                .map_err(|source| {
                    accepted_durability_error(
                        saga_id,
                        execution_id.clone(),
                        format!("{source:?}").into(),
                    )
                })?;
            let analysis = analyze_entries(&entries, Some(&accepted.context));
            let tombstone = analysis.tombstone_of(&accepted.context).map(|(k, _)| k);
            let already_quarantined = analysis.evidence.quarantined
                || tombstone == Some(ParticipantTerminalKind::Quarantined);
            let is_latest_open_run = analysis.runs.last().is_some_and(|r| {
                r.saga_type == accepted.context.saga_type.as_ref()
                    && r.started_at == accepted.context.saga_started_at_millis
                    && r.terminal_tombstone.is_none()
            });
            let mut batch = Vec::new();
            if !already_quarantined {
                if !analysis.target_has_run_record || !is_latest_open_run {
                    batch.push(ParticipantEvent::ParticipantRunRecorded {
                        saga_type: accepted.context.saga_type.clone(),
                        saga_started_at_millis: accepted.context.saga_started_at_millis,
                        recorded_at_millis: timed_out_at_millis,
                    });
                }
                batch.push(ParticipantEvent::Quarantined {
                    reason: reason.clone(),
                    quarantined_at_millis: timed_out_at_millis,
                });
            }
            if !batch.is_empty() {
                actor
                    .record_batch_for_run_strict(&accepted.context, batch)
                    .map_err(|source| {
                        accepted_durability_error(
                            saga_id,
                            execution_id.clone(),
                            format!("{source:?}").into(),
                        )
                    })?;
            }
            let run = actor
                .saga_support_mut()
                .ensure_run_state(saga_type, saga_id);
            run.accepted_step = None;
            run.resolved_steps.insert(execution_id);
            if let Some(entry) = run.state.take() {
                run.state = Some(SagaStateEntry::Quarantined(
                    entry.into_quarantined(reason.clone(), timed_out_at_millis),
                ));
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

fn accepted_step_for_resolution<A>(
    actor: &A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: &StepExecutionId,
) -> Result<AcceptedWorkflowStep, AcceptedStepError>
where
    A: SagaStateExt,
{
    if actor
        .saga_support()
        .is_terminal_latched_for_type(saga_type, saga_id)
    {
        return Err(AcceptedStepError::AlreadyTerminal {
            saga_id,
            execution_id: execution_id.clone(),
        });
    }
    if actor
        .saga_support()
        .has_resolved_workflow_step_for_type(saga_type, saga_id, execution_id)
    {
        return Err(AcceptedStepError::AlreadyResolved {
            saga_id,
            execution_id: execution_id.clone(),
        });
    }
    let Some(accepted) = actor
        .saga_support()
        .accepted_step_for_type(saga_type, saga_id)
    else {
        return Err(AcceptedStepError::NotFound {
            saga_id,
            execution_id: execution_id.clone(),
        });
    };
    if accepted.execution_id != *execution_id {
        return Err(AcceptedStepError::ExecutionIdMismatch {
            saga_id,
            expected: accepted.execution_id.clone(),
            actual: execution_id.clone(),
        });
    }
    ensure_run_non_terminal(actor, &accepted.context, execution_id)?;
    Ok(accepted.clone())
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
    let saga_type = context.saga_type.as_ref();
    let Some(accepted) = actor
        .saga_support()
        .accepted_step_for_type(saga_type, saga_id)
    else {
        return;
    };
    if accepted.context.step_name != context.step_name
        || accepted.context.saga_type != context.saga_type
        || accepted.context.saga_started_at_millis != context.saga_started_at_millis
    {
        return;
    }
    if !matches!(
        accepted.policy.timeout_outcome,
        AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false
        }
    ) {
        return;
    }
    let execution_id = accepted.execution_id.clone();
    let accepted_context = accepted.context.clone();
    match actor.saga_store().read_for_saga_type(saga_type, saga_id) {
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
                let analysis = analyze_entries(&entries, Some(&accepted_context));
                if analysis.evidence.accepted_forward_pending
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
    let run = actor
        .saga_support_mut()
        .ensure_run_state(saga_type, saga_id);
    run.accepted_step = None;
    if let Some(SagaStateEntry::Executing(state)) = run.state.take() {
        run.state = Some(SagaStateEntry::Failed(state.fail(
            error.clone(),
            false,
            context.event_timestamp_millis,
        )));
    }
    run.resolved_steps.insert(execution_id);
}
