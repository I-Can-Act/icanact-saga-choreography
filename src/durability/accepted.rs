//! Accepted forward step and accepted compensation durable lifecycle.

use std::panic::{AssertUnwindSafe, catch_unwind};

use icanact_core::local::PublishStats;

use super::recovery::current_run;
use super::{
    compensation_accepted_event, duration_to_millis_saturating, executing_state_from_context,
    step_accepted_event,
};
use crate::state_ext::{SagaStateStoreError, analyze_entries};
use crate::support::{
    AcceptedWorkflowCompensation, AcceptedWorkflowStep, QuarantinePersistOptions,
    UnpersistedQuarantineFence,
};
use crate::{
    AcceptedCompensationCompletion, AcceptedCompensationFailure, AcceptedStepCompletion,
    AcceptedStepError, AcceptedStepFailure, AcceptedStepPolicy, AcceptedStepTimeoutOutcome,
    AsyncSagaParticipant, HasAsyncSagaWorkflowParticipants, HasSagaParticipantSupport,
    HasSagaWorkflowParticipants, JournalEntry, ParticipantAdmission, ParticipantEvent,
    ParticipantForwardOutcome, ParticipantStore, ParticipantTerminalKind, SagaChoreographyEvent,
    SagaContext, SagaId, SagaParticipant, SagaStateEntry, SagaStateExt, StepExecutionId,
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
        source: None,
    }
}

fn accepted_journal_error(
    saga_id: SagaId,
    execution_id: StepExecutionId,
    source: crate::JournalError,
) -> AcceptedStepError {
    AcceptedStepError::Durability {
        saga_id,
        execution_id,
        error: source.to_string().into_boxed_str(),
        source: Some(source),
    }
}

fn accepted_store_error(
    saga_id: SagaId,
    execution_id: StepExecutionId,
    source: impl Into<SagaStateStoreError>,
) -> AcceptedStepError {
    match source.into() {
        SagaStateStoreError::Journal(journal) => {
            accepted_journal_error(saga_id, execution_id, journal)
        }
    }
}

fn validate_execution_id(execution_id: &StepExecutionId) -> Result<(), AcceptedStepError> {
    execution_id
        .validate()
        .map_err(|source| AcceptedStepError::InvalidExecutionId {
            execution_id: execution_id.clone(),
            source,
        })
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

fn build_accepted_step(
    context: SagaContext,
    participant_id: Box<str>,
    execution_id: StepExecutionId,
    policy: AcceptedStepPolicy,
    saga_input: Vec<u8>,
    compensation_data: Vec<u8>,
    accepted_at_millis: u64,
) -> AcceptedWorkflowStep {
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

/// Scoped handle for resolving or heartbeating one accepted forward step.
#[must_use = "AcceptedStepHandle does nothing until a resolution or heartbeat method is called"]
pub struct AcceptedStepHandle<'a, A: SagaStateExt> {
    actor: &'a mut A,
    saga_type: &'a str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
}

impl<'a, A: SagaStateExt> AcceptedStepHandle<'a, A> {
    pub(crate) fn new(
        actor: &'a mut A,
        saga_type: &'a str,
        saga_id: SagaId,
        execution_id: StepExecutionId,
    ) -> Self {
        Self {
            actor,
            saga_type,
            saga_id,
            execution_id,
        }
    }

    /// Durably resolves the accepted step as completed and returns the event to publish.
    #[must_use = "accepted step completion event must be published or handled"]
    pub fn complete(
        self,
        completion: AcceptedStepCompletion,
    ) -> Result<SagaChoreographyEvent, AcceptedStepError> {
        complete_accepted_step(
            self.actor,
            self.saga_type,
            self.saga_id,
            self.execution_id,
            completion,
        )
    }

    /// Durably resolves the accepted step as completed and strictly publishes the event.
    #[must_use = "publish result must be checked for delivery errors"]
    pub fn complete_and_publish(
        self,
        completion: AcceptedStepCompletion,
    ) -> Result<PublishStats, AcceptedStepError> {
        run_and_publish(
            self.actor,
            self.saga_id,
            self.execution_id,
            |actor, exec| {
                complete_accepted_step(actor, self.saga_type, self.saga_id, exec, completion)
            },
        )
    }

    /// Durably resolves the accepted step as failed and returns the event to publish.
    #[must_use = "accepted step failure event must be published or handled"]
    pub fn fail(
        self,
        failure: AcceptedStepFailure,
    ) -> Result<SagaChoreographyEvent, AcceptedStepError> {
        fail_accepted_step(
            self.actor,
            self.saga_type,
            self.saga_id,
            self.execution_id,
            failure,
        )
    }

    /// Durably resolves the accepted step as failed and strictly publishes the event.
    #[must_use = "publish result must be checked for delivery errors"]
    pub fn fail_and_publish(
        self,
        failure: AcceptedStepFailure,
    ) -> Result<PublishStats, AcceptedStepError> {
        run_and_publish(
            self.actor,
            self.saga_id,
            self.execution_id,
            |actor, exec| fail_accepted_step(actor, self.saga_type, self.saga_id, exec, failure),
        )
    }

    /// Records a heartbeat for the accepted step at `now_millis` and returns the renewal event.
    #[must_use = "accepted step progress event must be published or handled"]
    pub fn progress(self, now_millis: u64) -> Result<SagaChoreographyEvent, AcceptedStepError> {
        record_accepted_step_progress(
            self.actor,
            self.saga_type,
            self.saga_id,
            self.execution_id,
            now_millis,
        )
    }

    /// Records a heartbeat for the accepted step at `now_millis` and strictly publishes the renewal event.
    #[must_use = "publish result must be checked for delivery errors"]
    pub fn progress_and_publish(self, now_millis: u64) -> Result<PublishStats, AcceptedStepError> {
        run_and_publish(
            self.actor,
            self.saga_id,
            self.execution_id,
            |actor, exec| {
                record_accepted_step_progress(actor, self.saga_type, self.saga_id, exec, now_millis)
            },
        )
    }
}

/// Scoped handle for resolving or heartbeating one accepted compensation.
#[must_use = "AcceptedCompensationHandle does nothing until a resolution or heartbeat method is called"]
pub struct AcceptedCompensationHandle<'a, A: SagaStateExt> {
    actor: &'a mut A,
    saga_type: &'a str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
}

impl<'a, A: SagaStateExt> AcceptedCompensationHandle<'a, A> {
    pub(crate) fn new(
        actor: &'a mut A,
        saga_type: &'a str,
        saga_id: SagaId,
        execution_id: StepExecutionId,
    ) -> Self {
        Self {
            actor,
            saga_type,
            saga_id,
            execution_id,
        }
    }

    /// Durably completes an accepted compensation for a single sync participant and returns the event to publish.
    #[must_use = "accepted compensation completion event must be published or handled"]
    pub fn complete_participant(
        self,
        completion: AcceptedCompensationCompletion,
    ) -> Result<SagaChoreographyEvent, AcceptedStepError>
    where
        A: SagaParticipant,
    {
        self.finish_completion(completion, complete_accepted_participant_compensation)
    }

    /// Durably completes an accepted compensation for a single sync participant and strictly publishes the event.
    #[must_use = "publish result must be checked for delivery errors"]
    pub fn complete_participant_and_publish(
        self,
        completion: AcceptedCompensationCompletion,
    ) -> Result<PublishStats, AcceptedStepError>
    where
        A: SagaParticipant,
    {
        self.finish_completion_and_publish(completion, complete_accepted_participant_compensation)
    }

    /// Durably completes an accepted compensation for a single async participant and returns the event to publish.
    #[must_use = "accepted compensation completion event must be published or handled"]
    pub fn complete_async_participant(
        self,
        completion: AcceptedCompensationCompletion,
    ) -> Result<SagaChoreographyEvent, AcceptedStepError>
    where
        A: AsyncSagaParticipant,
    {
        self.finish_completion(completion, complete_accepted_async_participant_compensation)
    }

    /// Durably completes an accepted compensation for a single async participant and strictly publishes the event.
    #[must_use = "publish result must be checked for delivery errors"]
    pub fn complete_async_participant_and_publish(
        self,
        completion: AcceptedCompensationCompletion,
    ) -> Result<PublishStats, AcceptedStepError>
    where
        A: AsyncSagaParticipant,
    {
        self.finish_completion_and_publish(
            completion,
            complete_accepted_async_participant_compensation,
        )
    }

    /// Durably completes an accepted compensation for a sync workflow actor and returns the event to publish.
    #[must_use = "accepted compensation completion event must be published or handled"]
    pub fn complete_workflow(
        self,
        completion: AcceptedCompensationCompletion,
    ) -> Result<SagaChoreographyEvent, AcceptedStepError>
    where
        A: HasSagaWorkflowParticipants,
    {
        self.finish_completion(completion, complete_accepted_workflow_compensation)
    }

    /// Durably completes an accepted compensation for a sync workflow actor and strictly publishes the event.
    #[must_use = "publish result must be checked for delivery errors"]
    pub fn complete_workflow_and_publish(
        self,
        completion: AcceptedCompensationCompletion,
    ) -> Result<PublishStats, AcceptedStepError>
    where
        A: HasSagaWorkflowParticipants,
    {
        self.finish_completion_and_publish(completion, complete_accepted_workflow_compensation)
    }

    /// Durably completes an accepted compensation for an async workflow actor and returns the event to publish.
    #[must_use = "accepted compensation completion event must be published or handled"]
    pub fn complete_async_workflow(
        self,
        completion: AcceptedCompensationCompletion,
    ) -> Result<SagaChoreographyEvent, AcceptedStepError>
    where
        A: HasAsyncSagaWorkflowParticipants,
    {
        self.finish_completion(completion, complete_accepted_async_workflow_compensation)
    }

    /// Durably completes an accepted compensation for an async workflow actor and strictly publishes the event.
    #[must_use = "publish result must be checked for delivery errors"]
    pub fn complete_async_workflow_and_publish(
        self,
        completion: AcceptedCompensationCompletion,
    ) -> Result<PublishStats, AcceptedStepError>
    where
        A: HasAsyncSagaWorkflowParticipants,
    {
        self.finish_completion_and_publish(
            completion,
            complete_accepted_async_workflow_compensation,
        )
    }

    fn finish_completion(
        self,
        completion: AcceptedCompensationCompletion,
        complete: fn(
            &mut A,
            &str,
            SagaId,
            StepExecutionId,
            AcceptedCompensationCompletion,
        ) -> Result<SagaChoreographyEvent, AcceptedStepError>,
    ) -> Result<SagaChoreographyEvent, AcceptedStepError> {
        complete(
            self.actor,
            self.saga_type,
            self.saga_id,
            self.execution_id,
            completion,
        )
    }

    fn finish_completion_and_publish(
        self,
        completion: AcceptedCompensationCompletion,
        complete: fn(
            &mut A,
            &str,
            SagaId,
            StepExecutionId,
            AcceptedCompensationCompletion,
        ) -> Result<SagaChoreographyEvent, AcceptedStepError>,
    ) -> Result<PublishStats, AcceptedStepError> {
        run_and_publish(
            self.actor,
            self.saga_id,
            self.execution_id,
            |actor, exec| complete(actor, self.saga_type, self.saga_id, exec, completion),
        )
    }

    /// Durably fails the accepted compensation and returns the event to publish.
    #[must_use = "accepted compensation failure event must be published or handled"]
    pub fn fail(
        self,
        failure: AcceptedCompensationFailure,
    ) -> Result<SagaChoreographyEvent, AcceptedStepError> {
        fail_accepted_compensation(
            self.actor,
            self.saga_type,
            self.saga_id,
            self.execution_id,
            failure,
        )
    }

    /// Durably fails the accepted compensation and strictly publishes the event.
    #[must_use = "publish result must be checked for delivery errors"]
    pub fn fail_and_publish(
        self,
        failure: AcceptedCompensationFailure,
    ) -> Result<PublishStats, AcceptedStepError> {
        run_and_publish(
            self.actor,
            self.saga_id,
            self.execution_id,
            |actor, exec| {
                fail_accepted_compensation(actor, self.saga_type, self.saga_id, exec, failure)
            },
        )
    }

    /// Records a heartbeat for the accepted compensation at `now_millis` and returns the renewal event.
    #[must_use = "accepted compensation progress event must be published or handled"]
    pub fn progress(self, now_millis: u64) -> Result<SagaChoreographyEvent, AcceptedStepError> {
        record_accepted_compensation_progress(
            self.actor,
            self.saga_type,
            self.saga_id,
            self.execution_id,
            now_millis,
        )
    }

    /// Records a heartbeat for the accepted compensation at `now_millis` and strictly publishes the renewal event.
    #[must_use = "publish result must be checked for delivery errors"]
    pub fn progress_and_publish(self, now_millis: u64) -> Result<PublishStats, AcceptedStepError> {
        run_and_publish(
            self.actor,
            self.saga_id,
            self.execution_id,
            |actor, exec| {
                record_accepted_compensation_progress(
                    actor,
                    self.saga_type,
                    self.saga_id,
                    exec,
                    now_millis,
                )
            },
        )
    }
}

fn read_and_check_accepted_run<A: SagaStateExt>(
    actor: &A,
    context: &SagaContext,
    execution_id: &StepExecutionId,
    check: impl FnOnce(&crate::state_ext::JournalAnalysis<'_>) -> Result<(), AcceptedStepError>,
) -> Result<Vec<JournalEntry>, AcceptedStepError> {
    let entries = actor
        .saga_store()
        .read_for_saga_type(&context.saga_type, context.saga_id)
        .map_err(|source| accepted_journal_error(context.saga_id, execution_id.clone(), source))?;
    let analysis = analyze_entries(&entries, Some(context));
    check(&analysis)?;
    Ok(entries)
}

fn ensure_run_open_for_accepted(
    context: &SagaContext,
    execution_id: &StepExecutionId,
    analysis: &crate::state_ext::JournalAnalysis<'_>,
) -> Result<(), AcceptedStepError> {
    if analysis.terminal_of(context).is_some()
        || analysis.evidence.quarantined
        || matches!(
            analysis.inspect_admission(context),
            ParticipantAdmission::QuarantinedReuse { .. }
        )
    {
        return Err(AcceptedStepError::AlreadyTerminal {
            saga_id: context.saga_id,
            execution_id: execution_id.clone(),
        });
    }
    if analysis.evidence.needs_reconciliation {
        return Err(AcceptedStepError::AlreadyResolved {
            saga_id: context.saga_id,
            execution_id: execution_id.clone(),
        });
    }
    Ok(())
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

fn ensure_bus_attached_for_accepted<A: HasSagaParticipantSupport>(
    actor: &A,
    saga_id: SagaId,
    execution_id: &StepExecutionId,
) -> Result<(), AcceptedStepError> {
    if actor.saga_support().bus().is_none() {
        return Err(accepted_durability_error(
            saga_id,
            execution_id.clone(),
            crate::SagaSupportPublishError::BusNotAttached
                .to_string()
                .into(),
        ));
    }
    Ok(())
}

fn publish_accepted_event<A: HasSagaParticipantSupport>(
    actor: &A,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    event: SagaChoreographyEvent,
) -> Result<PublishStats, AcceptedStepError> {
    match actor.saga_support().publish(event.clone()) {
        Ok(stats) => {
            if matches!(event, SagaChoreographyEvent::SagaQuarantined { .. }) {
                actor
                    .saga_support()
                    .mark_quarantine_published_if_delivered(event.context(), stats.delivered);
            }
            Ok(stats)
        }
        Err(source) => Err(AcceptedStepError::PublishFailed {
            saga_id,
            execution_id,
            event: Box::new(event),
            source,
        }),
    }
}

fn run_and_publish<A: HasSagaParticipantSupport>(
    actor: &mut A,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    op: impl FnOnce(&mut A, StepExecutionId) -> Result<SagaChoreographyEvent, AcceptedStepError>,
) -> Result<PublishStats, AcceptedStepError> {
    ensure_bus_attached_for_accepted(actor, saga_id, &execution_id)?;
    let event = op(actor, execution_id.clone())?;
    publish_accepted_event(actor, saga_id, execution_id, event)
}

fn quarantine_accepted_metadata_failure<A: SagaStateExt>(
    actor: &mut A,
    accepted: &AcceptedWorkflowStep,
    cause: &SagaStateStoreError,
) {
    let reason = format!("accepted step metadata persistence failed: {cause}");
    let now = actor.now_millis();
    let entries = actor
        .saga_store()
        .read_for_saga_type(&accepted.context.saga_type, accepted.context.saga_id)
        .ok();
    let analysis = entries
        .as_deref()
        .map(|e| crate::state_ext::analyze_entries(e, Some(&accepted.context)));
    let mut batch = Vec::new();
    let mut persist_failed = entries.is_none();
    if !accepted.compensation_data.is_empty() {
        batch.push(ParticipantEvent::ParticipantReconciliationEvidence {
            context: accepted.context.clone(),
            output: Vec::new(),
            compensation_data: accepted.compensation_data.clone(),
            reason: reason.as_str().into(),
            recorded_at_millis: now,
        });
    }
    batch.extend(crate::helpers::build_quarantine_batch_from_analysis(
        analysis.as_ref(),
        &accepted.context,
        &reason,
        now,
        true,
        false,
    ));
    if !batch.is_empty()
        && let Err(error) = actor
            .saga_store()
            .append_batch_for_run(&accepted.context, batch)
    {
        persist_failed = true;
        tracing::error!(
            target: "core::saga",
            event = "accepted_step_reconciliation_and_quarantine_failed",
            saga_id = accepted.context.saga_id.get(),
            error = %error
        );
    }
    actor.saga_support_mut().apply_volatile_quarantine(
        &accepted.context.saga_type,
        accepted.context.saga_id,
        &reason,
        now,
        Some(accepted.context.saga_started_at_millis),
        None,
    );
    if persist_failed
        && let Some(run) = actor
            .saga_support_mut()
            .run_state_mut(&accepted.context.saga_type, accepted.context.saga_id)
    {
        run.unpersisted_quarantine_fence
            .get_or_insert_with(|| UnpersistedQuarantineFence {
                context: accepted.context.clone(),
                reason: reason.into(),
                at_millis: now,
                escalate_completed: false,
            });
    }
}

fn persist_quarantine_batch<A: SagaStateExt>(
    actor: &mut A,
    context: &SagaContext,
    reason: &str,
    at_millis: u64,
    loaded_entries: Option<&[JournalEntry]>,
    loaded_analysis: Option<&crate::state_ext::JournalAnalysis<'_>>,
) {
    let _ = actor.saga_support_mut().quarantine_support_run(
        context,
        reason,
        at_millis,
        QuarantinePersistOptions {
            loaded_entries,
            loaded_analysis,
            include_terminal_tombstone: true,
            resolved_execution_id: None,
            strict_persistence: false,
            override_completed: false,
            log_event_prefix: "accepted_quarantine",
        },
    );
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn accept_workflow_step_at<A>(
    actor: &mut A,
    context: SagaContext,
    participant_id: Box<str>,
    execution_id: StepExecutionId,
    policy: AcceptedStepPolicy,
    saga_input: Vec<u8>,
    compensation_data: Vec<u8>,
    now_millis: u64,
) -> Result<AcceptedWorkflowStep, AcceptedStepError>
where
    A: SagaStateExt,
{
    actor.saga_support_mut().reconcile_cancelled_async();
    let saga_id = context.saga_id;
    let saga_type = context.saga_type.clone();
    validate_execution_id(&execution_id)?;
    validate_accepted_policy(&policy, &execution_id)?;

    let has_run_record = admit_low_level_accept(actor, &context, &execution_id)?;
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
        context,
        participant_id,
        execution_id.clone(),
        policy,
        saga_input,
        compensation_data,
        now_millis,
    );
    let state = executing_state_from_context(
        &accepted_step.context,
        "step_accepted",
        accepted_step.accepted_at_millis,
    );
    if let Err(source) = record_accepted_step_batch(actor, &accepted_step, true, !has_run_record) {
        quarantine_accepted_metadata_failure(actor, &accepted_step, &source);
        return Err(accepted_store_error(saga_id, execution_id, source));
    }

    let support = actor.saga_support_mut();
    support.ensure_run_state(&saga_type, saga_id).state = Some(SagaStateEntry::Executing(state));
    support.set_accepted_step(&saga_type, saga_id, accepted_step.clone());

    Ok(accepted_step)
}

/// Single-read durable admission for the public low-level accept. Consults the journal
/// for run identity and any existing forward execution evidence for this run.
fn admit_low_level_accept<A>(
    actor: &mut A,
    context: &SagaContext,
    execution_id: &StepExecutionId,
) -> Result<bool, AcceptedStepError>
where
    A: SagaStateExt,
{
    let saga_id = context.saga_id;
    let durability =
        |error: String| accepted_durability_error(saga_id, execution_id.clone(), error.into());
    crate::state_ext::check_high_water_healthy(actor)
        .map_err(|source| accepted_store_error(saga_id, execution_id.clone(), source))?;
    let entries = actor
        .saga_store()
        .read_for_saga_type(&context.saga_type, context.saga_id)
        .map_err(|source| accepted_journal_error(saga_id, execution_id.clone(), source))?;
    let analysis = analyze_entries(&entries, Some(context));
    match analysis.inspect_admission(context) {
        ParticipantAdmission::Admitted => {}
        ParticipantAdmission::TerminalReplay { .. } | ParticipantAdmission::StaleRun { .. } => {
            return Err(AcceptedStepError::AlreadyTerminal {
                saga_id,
                execution_id: execution_id.clone(),
            });
        }
        rejected => return Err(durability(format!("admission rejected: {rejected:?}"))),
    }
    if analysis.target_forward_execution_recorded {
        return Err(durability(
            "forward execution already has durable intent/evidence; reconciliation required".into(),
        ));
    }
    let has_run_record = analysis.target_has_run_record;
    crate::helpers::reset_in_memory_run_if_changed(actor, context);
    Ok(has_run_record)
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
    validate_execution_id(&execution_id)?;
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
    // Caller (`helpers::accept_step`) already holds a durable admission and forward intent;
    // avoid a redundant full-journal re-read here.
    let now_millis = actor.now_millis();
    let accepted_step = build_accepted_step(
        context,
        participant_id,
        execution_id.clone(),
        policy,
        saga_input,
        compensation_data,
        now_millis,
    );
    if let Err(source) = record_accepted_step_batch(actor, &accepted_step, false, false) {
        quarantine_accepted_metadata_failure(actor, &accepted_step, &source);
        return Err(accepted_store_error(saga_id, execution_id, source));
    }
    let event = step_accepted_event(&accepted_step, accepted_step.context.clone(), true);
    actor
        .saga_support_mut()
        .set_accepted_step(&saga_type, saga_id, accepted_step);

    Ok(event)
}

fn complete_accepted_step<A>(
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
    let accepted = match accepted_step_from_volatile(actor, saga_type, saga_id, &execution_id) {
        Ok(accepted) => accepted,
        Err(error) if is_late_completion_error(&error) => {
            return retain_late_accepted_completion(
                actor,
                saga_type,
                saga_id,
                execution_id,
                &completion,
                error,
                None,
            );
        }
        Err(error) => return Err(error),
    };

    // Single read guarding against terminal, older-run quarantine (PB-04.2),
    // prior rejection (retaining late bytes), or reconciliation/quarantine.
    let entries = actor
        .saga_store()
        .read_for_saga_type(saga_type, saga_id)
        .map_err(|source| accepted_journal_error(saga_id, execution_id.clone(), source))?;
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
            Some((&entries, &analysis, &accepted.context)),
        );
    }
    if matches!(
        analysis.inspect_admission(&accepted.context),
        ParticipantAdmission::QuarantinedReuse { .. }
    ) {
        let err = AcceptedStepError::AlreadyTerminal {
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
            Some((&entries, &analysis, &accepted.context)),
        );
    }
    let evidence = &analysis.evidence;
    if evidence.forward_definitively_rejected
        || !evidence.accepted_forward_pending
        || evidence.undo_required
        || evidence.quarantined
        || evidence.needs_reconciliation
    {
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
            Some((&entries, &analysis, &accepted.context)),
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
        retain_failed_accepted_result(
            actor,
            &accepted.context,
            &completion,
            &source,
            Some(&entries),
            Some(&analysis),
        );
        return Err(accepted_store_error(saga_id, execution_id, source));
    }
    let support = actor.saga_support_mut();
    let _ = support.clear_accepted_step(saga_type, saga_id);
    let run = support.ensure_run_state(saga_type, saga_id);
    if let Some(SagaStateEntry::Executing(state)) = run.state.take() {
        run.state = Some(SagaStateEntry::Completed(state.complete(
            completion.output,
            completion.compensation_data,
            completion.completed_at_millis,
        )));
    }
    run.resolved_steps.insert(execution_id);
    support.track_completed_candidate(saga_type, saga_id);

    Ok(outcome.completion_event())
}

/// Failed result persistence retains every available byte and a durable quarantine.
/// Retrying metadata is not permission to repeat the external effect.
fn retain_failed_accepted_result<A: SagaStateExt>(
    actor: &mut A,
    context: &SagaContext,
    completion: &AcceptedStepCompletion,
    source: &SagaStateStoreError,
    loaded_entries: Option<&[JournalEntry]>,
    loaded_analysis: Option<&crate::state_ext::JournalAnalysis<'_>>,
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
    persist_quarantine_batch(
        actor,
        context,
        &reason,
        now,
        loaded_entries,
        loaded_analysis,
    );
}

/// Late callbacks use retained accepted identity even after restart or successor
/// admission, strictly scoped by `(saga_type, saga_id)`. The returned event is
/// quarantine, never step success.
fn retain_late_accepted_completion<'a, A: SagaStateExt>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: &AcceptedStepCompletion,
    original_error: AcceptedStepError,
    preloaded: Option<(
        &'a [JournalEntry],
        &'a crate::state_ext::JournalAnalysis<'a>,
        &'a SagaContext,
    )>,
) -> Result<SagaChoreographyEvent, AcceptedStepError> {
    let durability =
        |source: SagaStateStoreError| accepted_store_error(saga_id, execution_id.clone(), source);
    let fetched_entries;
    let entries: &[JournalEntry] = if let Some((loaded, _, _)) = preloaded {
        loaded
    } else {
        fetched_entries = actor
            .saga_store()
            .read_for_saga_type(saga_type, saga_id)
            .map_err(|source| durability(SagaStateStoreError::Journal(source)))?;
        &fetched_entries
    };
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
    let recomputed;
    let analysis = match preloaded {
        Some((_, pre_analysis, pre_ctx))
            if pre_ctx.saga_type == context.saga_type
                && pre_ctx.saga_started_at_millis == context.saga_started_at_millis =>
        {
            pre_analysis
        }
        _ => {
            recomputed = analyze_entries(entries, Some(&context));
            &recomputed
        }
    };
    let outcome = analysis.terminal_of(&context).map(|(k, _)| k);
    if outcome == Some(ParticipantTerminalKind::Completed) {
        return Err(original_error);
    }
    if outcome == Some(ParticipantTerminalKind::Failed)
        && analysis.evidence.forward_outcome.is_some()
        && !analysis.evidence.failure_requires_quarantine()
    {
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
    let now = actor.now_millis();
    let mut batch = vec![ParticipantEvent::ParticipantReconciliationEvidence {
        context: context.clone(),
        output: completion.output.clone(),
        compensation_data: completion.compensation_data.clone(),
        reason: reason.into(),
        recorded_at_millis: now,
    }];
    batch.extend(crate::helpers::build_quarantine_batch_from_analysis(
        Some(analysis),
        &context,
        reason,
        now,
        true,
        false,
    ));
    if let Err(source) = actor.record_batch_for_run_strict(&context, batch) {
        actor.saga_support_mut().apply_volatile_quarantine(
            &context.saga_type,
            context.saga_id,
            reason,
            now,
            Some(context.saga_started_at_millis),
            None,
        );
        if let Some(run) = actor
            .saga_support_mut()
            .run_state_mut(&context.saga_type, context.saga_id)
        {
            run.unpersisted_quarantine_fence
                .get_or_insert_with(|| UnpersistedQuarantineFence {
                    context: context.clone(),
                    reason: reason.into(),
                    at_millis: now,
                    escalate_completed: false,
                });
        }
        return Err(durability(source));
    }
    actor.saga_support_mut().apply_volatile_quarantine(
        &context.saga_type,
        context.saga_id,
        reason,
        now,
        Some(context.saga_started_at_millis),
        None,
    );
    if let Some(run) = actor
        .saga_support_mut()
        .run_state_mut(&context.saga_type, context.saga_id)
        && run
            .unpersisted_quarantine_fence
            .as_ref()
            .is_some_and(|fence| {
                fence.context.saga_started_at_millis == context.saga_started_at_millis
            })
    {
        run.unpersisted_quarantine_fence = None;
    }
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
        .map_err(|source| accepted_store_error(saga_id, execution_id.clone(), source))?;
    let support = actor.saga_support_mut();
    if !requires_compensation {
        let _ = support.clear_accepted_step(saga_type, saga_id);
    }
    let run = support.ensure_run_state(saga_type, saga_id);
    if !requires_compensation && let Some(SagaStateEntry::Executing(state)) = run.state.take() {
        run.state = Some(SagaStateEntry::Failed(state.fail(
            reason.clone(),
            false,
            failed_at_millis,
        )));
    }
    run.resolved_steps.insert(execution_id);
    if requires_compensation {
        support.sync_active_accepted(saga_type, saga_id);
    }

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

fn fail_accepted_step<A>(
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
    let accepted = accepted_step_from_volatile(actor, saga_type, saga_id, &execution_id)?;
    read_and_check_accepted_run(actor, &accepted.context, &execution_id, |analysis| {
        ensure_run_open_for_accepted(&accepted.context, &execution_id, analysis)?;
        if !analysis.evidence.accepted_forward_pending
            || analysis.evidence.undo_required
            || analysis.evidence.forward_result_recorded
            || analysis.evidence.forward_outcome.is_some()
        {
            return Err(AcceptedStepError::AlreadyResolved {
                saga_id,
                execution_id: execution_id.clone(),
            });
        }
        Ok(())
    })?;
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
    validate_execution_id(&execution_id)?;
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
        .map_err(|source| accepted_store_error(saga_id, execution_id.clone(), source))?;
    let event = compensation_accepted_event(&accepted, accepted_context);
    actor
        .saga_support_mut()
        .set_accepted_compensation(&saga_type, saga_id, accepted);

    Ok(event)
}

fn find_workflow_for_accepted<W: ?Sized>(
    workflows: &'static [&'static W],
    saga_id: SagaId,
    accepted: &AcceptedWorkflowCompensation,
    step_name: impl Fn(&W) -> &str,
    saga_types: impl Fn(&W) -> &[&'static str],
) -> Result<&'static W, AcceptedStepError> {
    let mut matches = workflows.iter().copied().filter(|workflow| {
        step_name(workflow) == accepted.context.step_name.as_ref()
            && saga_types(workflow).contains(&accepted.context.saga_type.as_ref())
    });
    let Some(selected) = matches.next() else {
        return Err(AcceptedStepError::WorkflowNotFound {
            saga_id,
            saga_type: accepted.context.saga_type.clone(),
            step_name: accepted.context.step_name.clone(),
        });
    };
    if matches.next().is_some() {
        return Err(accepted_durability_error(
            saga_id,
            accepted.execution_id.clone(),
            format!(
                "ambiguous workflow registration for saga_type={} step={}",
                accepted.context.saga_type, accepted.context.step_name
            )
            .into(),
        ));
    }
    Ok(selected)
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

fn complete_accepted_workflow_compensation_generic<A, W: ?Sized>(
    actor: &mut A,
    scope: (&str, SagaId, StepExecutionId),
    completion: AcceptedCompensationCompletion,
    workflows: &'static [&'static W],
    step_name: impl Fn(&W) -> &str,
    saga_types: impl Fn(&W) -> &[&'static str],
    on_completed: impl FnOnce(&W, &mut A, &SagaContext),
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
{
    let (saga_type, saga_id, execution_id) = scope;
    actor.saga_support_mut().reconcile_cancelled_async();
    let accepted = accepted_compensation_from_volatile(actor, saga_type, saga_id, &execution_id)?;
    let workflow =
        find_workflow_for_accepted(workflows, saga_id, &accepted, step_name, saga_types)?;
    complete_accepted_compensation_with_hook(
        actor,
        saga_type,
        saga_id,
        execution_id,
        completion,
        |actor, ctx| on_completed(workflow, actor, ctx),
    )
}

fn complete_accepted_workflow_compensation<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt + HasSagaWorkflowParticipants,
{
    complete_accepted_workflow_compensation_generic(
        actor,
        (saga_type, saga_id, execution_id),
        completion,
        A::saga_workflows(),
        |w| w.step_name(),
        |w| w.saga_types(),
        |w, actor, ctx| w.on_compensation_completed(actor, ctx),
    )
}

fn complete_accepted_async_workflow_compensation<A>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt + HasAsyncSagaWorkflowParticipants,
{
    complete_accepted_workflow_compensation_generic(
        actor,
        (saga_type, saga_id, execution_id),
        completion,
        A::async_saga_workflows(),
        |w| w.step_name(),
        |w| w.saga_types(),
        |w, actor, ctx| w.on_compensation_completed(actor, ctx),
    )
}

fn complete_accepted_participant_compensation<P>(
    participant: &mut P,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    P: SagaStateExt + SagaParticipant,
{
    participant.saga_support_mut().reconcile_cancelled_async();
    complete_accepted_compensation_with_hook(
        participant,
        saga_type,
        saga_id,
        execution_id,
        completion,
        |p, ctx| p.on_compensation_completed(ctx),
    )
}

fn complete_accepted_async_participant_compensation<P>(
    participant: &mut P,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    completion: AcceptedCompensationCompletion,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    P: SagaStateExt + AsyncSagaParticipant,
{
    participant.saga_support_mut().reconcile_cancelled_async();
    complete_accepted_compensation_with_hook(
        participant,
        saga_type,
        saga_id,
        execution_id,
        completion,
        |p, ctx| p.on_compensation_completed(ctx),
    )
}

fn ensure_compensation_pending(
    context: &SagaContext,
    execution_id: &StepExecutionId,
    analysis: &crate::state_ext::JournalAnalysis<'_>,
) -> Result<(), AcceptedStepError> {
    ensure_run_open_for_accepted(context, execution_id, analysis)?;
    if analysis.evidence.undo_completed || !analysis.evidence.undo_intent_open {
        return Err(AcceptedStepError::AlreadyResolved {
            saga_id: context.saga_id,
            execution_id: execution_id.clone(),
        });
    }
    Ok(())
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
    let accepted = accepted_compensation_from_volatile(actor, saga_type, saga_id, &execution_id)?;
    read_and_check_accepted_run(actor, &accepted.context, &execution_id, |analysis| {
        ensure_compensation_pending(&accepted.context, &execution_id, analysis)
    })?;
    actor
        .record_event_for_run_strict(
            &accepted.context,
            ParticipantEvent::CompensationCompleted {
                completed_at_millis: completion.completed_at_millis,
            },
        )
        .map_err(|source| accepted_store_error(saga_id, execution_id.clone(), source))?;
    let support = actor.saga_support_mut();
    let _ = support.clear_accepted_compensation(saga_type, saga_id);
    let run = support.ensure_run_state(saga_type, saga_id);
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

fn fail_accepted_compensation<A>(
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
    let accepted = accepted_compensation_from_volatile(actor, saga_type, saga_id, &execution_id)?;
    let entries =
        read_and_check_accepted_run(actor, &accepted.context, &execution_id, |analysis| {
            ensure_compensation_pending(&accepted.context, &execution_id, analysis)
        })?;
    if failure.is_ambiguous {
        actor
            .saga_support_mut()
            .quarantine_support_run(
                &accepted.context,
                &failure.reason,
                failure.failed_at_millis,
                QuarantinePersistOptions {
                    loaded_entries: Some(&entries),
                    loaded_analysis: None,
                    include_terminal_tombstone: true,
                    resolved_execution_id: Some(&execution_id),
                    strict_persistence: true,
                    override_completed: false,
                    log_event_prefix: "accepted_compensation_quarantine",
                },
            )
            .map_err(|source| accepted_store_error(saga_id, execution_id.clone(), source))?;
        let mut context = accepted.context;
        context.event_timestamp_millis = failure.failed_at_millis;
        let step = context.step_name.clone();
        return Ok(SagaChoreographyEvent::SagaQuarantined {
            context,
            reason: failure.reason,
            step,
            participant_id: accepted.participant_id,
        });
    }
    actor
        .record_event_for_run_strict(
            &accepted.context,
            ParticipantEvent::CompensationFailed {
                error: failure.reason.clone(),
                is_ambiguous: false,
                failed_at_millis: failure.failed_at_millis,
            },
        )
        .map_err(|source| accepted_store_error(saga_id, execution_id.clone(), source))?;
    let support = actor.saga_support_mut();
    let _ = support.clear_accepted_compensation(saga_type, saga_id);
    let run = support.ensure_run_state(saga_type, saga_id);
    if let Some(SagaStateEntry::Compensating(state)) = run.state.take() {
        run.state = Some(SagaStateEntry::Failed(state.fail(
            failure.reason.clone(),
            false,
            failure.failed_at_millis,
        )));
    }
    run.resolved_steps.insert(execution_id);
    let mut context = accepted.context;
    context.event_timestamp_millis = failure.failed_at_millis;
    Ok(SagaChoreographyEvent::CompensationFailed {
        context,
        participant_id: accepted.participant_id,
        error: failure.reason,
        is_ambiguous: false,
    })
}

fn accepted_compensation_from_volatile<A>(
    actor: &A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: &StepExecutionId,
) -> Result<AcceptedWorkflowCompensation, AcceptedStepError>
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
    Ok(accepted)
}

/// Persist the renewed idle deadline before returning a choreography heartbeat.
fn record_accepted_step_progress<A: SagaStateExt>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    now_millis: u64,
) -> Result<SagaChoreographyEvent, AcceptedStepError> {
    actor.saga_support_mut().reconcile_cancelled_async();
    record_accepted_progress_inner(actor, saga_type, saga_id, execution_id, now_millis, false)
}

/// Persist the renewed idle deadline before returning a choreography heartbeat.
fn record_accepted_compensation_progress<A: SagaStateExt>(
    actor: &mut A,
    saga_type: &str,
    saga_id: SagaId,
    execution_id: StepExecutionId,
    now_millis: u64,
) -> Result<SagaChoreographyEvent, AcceptedStepError> {
    actor.saga_support_mut().reconcile_cancelled_async();
    record_accepted_progress_inner(actor, saga_type, saga_id, execution_id, now_millis, true)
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

impl AcceptedProgressSnapshot {
    fn from_fields(
        context: &SagaContext,
        participant_id: &str,
        execution_id: &StepExecutionId,
        policy: &AcceptedStepPolicy,
        compensation_data: &[u8],
        old_deadline: u64,
        hard_deadline: u64,
    ) -> Self {
        Self {
            context: context.clone(),
            participant_id: participant_id.into(),
            execution_id: execution_id.clone(),
            policy: policy.clone(),
            compensation_available: !compensation_data.is_empty(),
            old_deadline,
            hard_deadline,
        }
    }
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
        let a = actor
            .saga_support()
            .accepted_compensation_for_type(saga_type, saga_id)
            .ok_or_else(not_found)?;
        Ok(AcceptedProgressSnapshot::from_fields(
            &a.context,
            &a.participant_id,
            &a.execution_id,
            &a.policy,
            &a.compensation_data,
            a.deadline_at_millis,
            a.hard_deadline_at_millis,
        ))
    } else {
        let a = actor
            .saga_support()
            .accepted_step_for_type(saga_type, saga_id)
            .ok_or_else(not_found)?;
        Ok(AcceptedProgressSnapshot::from_fields(
            &a.context,
            &a.participant_id,
            &a.execution_id,
            &a.policy,
            &a.compensation_data,
            a.deadline_at_millis,
            a.hard_deadline_at_millis,
        ))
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
    let durability =
        |source: SagaStateStoreError| accepted_store_error(saga_id, execution_id.clone(), source);
    // PERF-02: Reject already-resolved forward steps before hitting the journal store.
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
    read_and_check_accepted_run(actor, context, execution_id, |analysis| {
        ensure_run_open_for_accepted(context, execution_id, analysis)?;
        if is_compensation {
            if analysis.evidence.undo_completed || !analysis.evidence.undo_intent_open {
                return Err(AcceptedStepError::AlreadyResolved {
                    saga_id,
                    execution_id: execution_id.clone(),
                });
            }
        } else if !analysis.evidence.accepted_forward_pending || analysis.evidence.undo_required {
            return Err(AcceptedStepError::AlreadyResolved {
                saga_id,
                execution_id: execution_id.clone(),
            });
        }
        Ok(())
    })?;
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

fn record_accepted_step_batch<A>(
    actor: &A,
    accepted: &AcceptedWorkflowStep,
    include_started: bool,
    include_run_header: bool,
) -> Result<(), SagaStateStoreError>
where
    A: SagaStateExt,
{
    let recorded = ParticipantEvent::AcceptedStepRecorded {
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
    };
    if include_started {
        let mut batch = Vec::with_capacity(if include_run_header { 3 } else { 2 });
        if include_run_header {
            batch.push(ParticipantEvent::ParticipantRunRecorded {
                saga_type: accepted.context.saga_type.clone(),
                saga_started_at_millis: accepted.context.saga_started_at_millis,
                recorded_at_millis: accepted.accepted_at_millis,
            });
        }
        batch.push(ParticipantEvent::StepExecutionStarted {
            attempt: 1,
            started_at_millis: accepted.accepted_at_millis,
        });
        batch.push(recorded);
        actor.record_batch_for_run_strict(&accepted.context, batch)
    } else {
        actor.record_event_for_run_strict(&accepted.context, recorded)
    }
}

fn collect_expired_accepted<A: SagaStateExt>(
    actor: &mut A,
    now_millis: u64,
    pick: impl Fn(&crate::support::RunVolatileState) -> Option<(&StepExecutionId, u64, u64)>,
) -> Vec<(Box<str>, SagaId, StepExecutionId, bool)> {
    actor.saga_support_mut().reconcile_cancelled_async();
    let support = actor.saga_support();
    support
        .active_accepted
        .iter()
        .filter_map(|key| {
            let run = support.run_state(key.saga_type(), key.saga_id())?;
            let (execution_id, deadline, hard_deadline) = pick(run)?;
            let hard_timeout = now_millis > hard_deadline;
            if !hard_timeout && now_millis <= deadline {
                return None;
            }
            Some((
                key.saga_type().into(),
                key.saga_id(),
                execution_id.clone(),
                hard_timeout,
            ))
        })
        .collect()
}

pub(crate) fn poll_accepted_step_timeouts<A>(
    actor: &mut A,
    now_millis: u64,
) -> Vec<SagaChoreographyEvent>
where
    A: SagaStateExt,
{
    let expired = collect_expired_accepted(actor, now_millis, |run| {
        let accepted = run.accepted_step.as_ref()?;
        (!run.resolved_steps.contains(&accepted.execution_id)).then_some((
            &accepted.execution_id,
            accepted.deadline_at_millis,
            accepted.hard_deadline_at_millis,
        ))
    });
    let mut out = Vec::with_capacity(expired.len());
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

pub(crate) fn poll_accepted_compensation_timeouts<A>(
    actor: &mut A,
    now_millis: u64,
) -> Vec<SagaChoreographyEvent>
where
    A: SagaStateExt,
{
    let expired = collect_expired_accepted(actor, now_millis, |run| {
        let accepted = run.accepted_compensation.as_ref()?;
        Some((
            &accepted.execution_id,
            accepted.deadline_at_millis,
            accepted.hard_deadline_at_millis,
        ))
    });
    let mut out = Vec::with_capacity(expired.len());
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
            reason,
            is_ambiguous: true,
        };
        match fail_accepted_compensation(actor, &saga_type, saga_id, execution_id, failure) {
            Ok(event) => out.push(event),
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
    let accepted = accepted_step_from_volatile(actor, saga_type, saga_id, &execution_id)?;
    let entries =
        read_and_check_accepted_run(actor, &accepted.context, &execution_id, |analysis| {
            ensure_run_open_for_accepted(&accepted.context, &execution_id, analysis)?;
            if !analysis.evidence.accepted_forward_pending
                || analysis.evidence.undo_required
                || analysis.evidence.forward_result_recorded
                || analysis.evidence.forward_outcome.is_some()
            {
                return Err(AcceptedStepError::AlreadyResolved {
                    saga_id,
                    execution_id: execution_id.clone(),
                });
            }
            Ok(())
        })?;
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
            // Intentionally omit `ParticipantTerminalRecorded` so unpublished timeout
            // quarantine replays on startup.
            actor
                .saga_support_mut()
                .quarantine_support_run(
                    &accepted.context,
                    &reason,
                    timed_out_at_millis,
                    QuarantinePersistOptions {
                        loaded_entries: Some(&entries),
                        loaded_analysis: None,
                        include_terminal_tombstone: false,
                        resolved_execution_id: Some(&execution_id),
                        strict_persistence: true,
                        override_completed: false,
                        log_event_prefix: "accepted_step_timeout_quarantine",
                    },
                )
                .map_err(|source| accepted_store_error(saga_id, execution_id.clone(), source))?;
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

fn accepted_step_from_volatile<A>(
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
    let Some(parsed) = super::parse_accepted_step_timeout_reason(error) else {
        return;
    };
    if error_code.as_deref() != Some(parsed.kind) {
        return;
    }
    if let Some(parsed_saga_id) = parsed.saga_id
        && parsed_saga_id != context.saga_id
    {
        return;
    }
    if let Some(parsed_step) = parsed.step
        && parsed_step != context.step_name.as_ref()
    {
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
    if accepted.execution_id.as_ref() != parsed.execution_id
        || accepted.context.step_name != context.step_name
        || accepted.context.saga_type != context.saga_type
        || accepted.context.saga_started_at_millis != context.saga_started_at_millis
    {
        return;
    }
    if actor.saga_support().has_resolved_workflow_step_for_type(
        saga_type,
        saga_id,
        &accepted.execution_id,
    ) {
        return;
    }
    let matches_policy = matches!(
        accepted.policy.timeout_outcome,
        AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: policy_req_comp,
        } if policy_req_comp == *requires_compensation
    );
    if !matches_policy {
        return;
    }
    let execution_id = accepted.execution_id.clone();
    let accepted_context = accepted.context.clone();
    match actor.saga_store().read_for_saga_type(saga_type, saga_id) {
        Ok(entries) => {
            let run = current_run(&entries);
            if run.terminal.is_some() {
                return;
            }
            let owns_run = run.identity
                == Some((
                    accepted_context.saga_type.as_ref(),
                    accepted_context.saga_started_at_millis,
                ));
            if !owns_run {
                return;
            }
            let analysis = analyze_entries(&entries, Some(&accepted_context));
            if !analysis.inspect_admission(&accepted_context).is_admitted()
                || !analysis.evidence.accepted_forward_pending
                || analysis.evidence.undo_required
                || analysis.evidence.undo_intent_open
                || analysis.evidence.needs_reconciliation
                || analysis.evidence.quarantined
                || analysis.evidence.forward_result_recorded
                || analysis.evidence.forward_outcome.is_some()
            {
                return;
            }
            if let Err(source) = actor.record_event_for_run_strict(
                &accepted_context,
                ParticipantEvent::StepExecutionFailed {
                    error: error.clone(),
                    requires_compensation: *requires_compensation,
                    failed_at_millis: context.event_timestamp_millis,
                },
            ) {
                tracing::error!(
                    target: "core::saga",
                    event = "accepted_timeout_resolution_persistence_failed",
                    saga_id = saga_id.get(),
                    error = %source
                );
                return;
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
    let support = actor.saga_support_mut();
    if *requires_compensation {
        // Keep `accepted_step` bytes available for `CompensationRequested` while removing
        // this execution from `active_accepted` so timeout polling stops immediately.
        support
            .ensure_run_state(saga_type, saga_id)
            .resolved_steps
            .insert(execution_id);
        support.sync_active_accepted(saga_type, saga_id);
    } else {
        let _ = support.clear_accepted_step(saga_type, saga_id);
        let run = support.ensure_run_state(saga_type, saga_id);
        if let Some(SagaStateEntry::Executing(state)) = run.state.take() {
            run.state = Some(SagaStateEntry::Failed(state.fail(
                error.clone(),
                false,
                context.event_timestamp_millis,
            )));
        }
        run.resolved_steps.insert(execution_id);
    }
}
