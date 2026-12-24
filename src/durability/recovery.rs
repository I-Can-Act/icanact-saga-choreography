//! Startup recovery, hydration, and panic-quarantine helpers.

use std::time::Duration;

use super::{
    ActiveSagaExecutionPhase, DEFAULT_RECOVERY_SAGA_TYPE, PANIC_QUARANTINE_PUBLISH_KEY,
    PANIC_QUARANTINE_REASON_PREFIX, RecoveryCollectionError, RecoveryDecision,
    compensation_accepted_event, executing_state_from_context, step_accepted_event,
};
use crate::support::{AcceptedWorkflowCompensation, AcceptedWorkflowStep, scope_key};
use crate::{
    AcceptedStepPolicy, AcceptedStepTimeoutOutcome, JournalEntry, JournalError, ParticipantEvent,
    ParticipantForwardOutcome, ParticipantStore, ParticipantTerminalKind, SagaChoreographyEvent,
    SagaContext, SagaId, SagaParticipantSupport, SagaStateEntry, StepExecutionId,
};

pub fn panic_quarantine_reason(phase: ActiveSagaExecutionPhase, message: &str) -> Box<str> {
    format!(
        "{PANIC_QUARANTINE_REASON_PREFIX}{}:{message}",
        phase.as_str()
    )
    .into_boxed_str()
}

pub fn is_panic_quarantine_reason(reason: &str) -> bool {
    reason.starts_with(PANIC_QUARANTINE_REASON_PREFIX)
}

pub fn panic_message_from_payload(payload: &(dyn std::any::Any + Send)) -> Box<str> {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        (*s).into()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.as_str().into()
    } else {
        "panic (non-string payload)".into()
    }
}

pub fn panic_quarantine_reason_from_entries(entries: &[JournalEntry]) -> Option<Box<str>> {
    let last = entries.last()?;
    let ParticipantEvent::Quarantined { reason, .. } = &last.event else {
        return None;
    };
    if is_panic_quarantine_reason(reason.as_ref()) {
        Some(reason.clone())
    } else {
        None
    }
}

/// Upper bound for terminal fences hydrated into the in-memory cache at startup.
/// The durable journal stays authoritative; this only warms the cache.
const HYDRATED_TERMINAL_FENCE_LIMIT: usize = 4096;

/// The latest participant run recorded in a saga journal.
pub(super) struct CurrentRun<'a> {
    /// Entries belonging to the latest run (everything from its run record on).
    pub(super) entries: &'a [JournalEntry],
    /// `(saga_type, saga_started_at_millis)` of the latest run, when identified.
    pub(super) identity: Option<(&'a str, u64)>,
    /// Durable terminal tombstone of the latest run, if any.
    pub(super) terminal: Option<ParticipantTerminalKind>,
}

/// Segregates the latest run's history from earlier runs of the same saga id so
/// recovery never folds a resolved older run into the current one.
pub(super) fn current_run(entries: &[JournalEntry]) -> CurrentRun<'_> {
    let last_run = entries
        .iter()
        .rposition(|entry| matches!(entry.event, ParticipantEvent::ParticipantRunRecorded { .. }));
    let identity = match last_run {
        Some(index) => match &entries[index].event {
            ParticipantEvent::ParticipantRunRecorded {
                saga_type,
                saga_started_at_millis,
                ..
            } => Some((saga_type.as_ref(), *saga_started_at_millis)),
            _ => None,
        },
        // Journals without a run record may still carry an explicit identity: a
        // terminal tombstone or any context-bearing row names its exact run.
        None => entries.iter().rev().find_map(|entry| match &entry.event {
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type,
                saga_started_at_millis,
                ..
            } => Some((saga_type.as_ref(), *saga_started_at_millis)),
            ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome } => Some((
                outcome.context.saga_type.as_ref(),
                outcome.context.saga_started_at_millis,
            )),
            ParticipantEvent::AcceptedDeadlineRenewed { context, .. }
            | ParticipantEvent::CompensationRequestRecorded { context, .. }
            | ParticipantEvent::AcceptedStepRecorded { context, .. }
            | ParticipantEvent::AcceptedCompensationRecorded { context, .. }
            | ParticipantEvent::ParticipantReconciliationEvidence { context, .. }
            | ParticipantEvent::ParticipantEffectReconciliationEvidence { context, .. } => {
                Some((context.saga_type.as_ref(), context.saga_started_at_millis))
            }
            _ => None,
        }),
    };
    let terminal = identity.and_then(|(run_type, run_started)| {
        entries.iter().rev().find_map(|entry| match &entry.event {
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type,
                saga_started_at_millis,
                outcome,
                ..
            } if saga_type.as_ref() == run_type && *saga_started_at_millis == run_started => {
                Some(*outcome)
            }
            _ => None,
        })
    });
    CurrentRun {
        entries: last_run.map_or(entries, |index| &entries[index..]),
        identity,
        terminal,
    }
}

fn hydrate_run_fence<S>(
    support: &mut SagaParticipantSupport<S>,
    saga_type: &str,
    saga_id: SagaId,
    started_at_millis: u64,
    terminal: Option<ParticipantTerminalKind>,
) where
    S: ParticipantStore,
{
    let key = scope_key(saga_type, saga_id);
    support
        .saga_run_started_at
        .insert(key.clone(), started_at_millis);
    let Some(outcome) = terminal else {
        return;
    };
    let is_quarantined = outcome == ParticipantTerminalKind::Quarantined;
    let inserted = support.terminal_sagas.insert(key.clone());
    if is_quarantined {
        if !inserted {
            support.terminal_saga_order.retain(|entry| entry != &key);
        }
        return;
    }
    if inserted {
        support.terminal_saga_order.push_back(key);
        while support.terminal_saga_order.len() > HYDRATED_TERMINAL_FENCE_LIMIT {
            let Some(evicted) = support.terminal_saga_order.pop_front() else {
                break;
            };
            support.terminal_sagas.remove(&evicted);
            support.saga_run_started_at.remove(&evicted);
        }
    }
}

/// Restores accepted work into `support` for one saga type.
///
/// A run whose undo state is missing does not stop the others: every run is
/// visited, then the first [`RecoveryCollectionError::MissingCompensationState`]
/// is returned.
pub fn recover_accepted_workflow_steps_for_saga_type<S: ParticipantStore>(
    support: &mut SagaParticipantSupport<S>,
    step_name: &str,
    saga_type: &str,
) -> Result<(), RecoveryCollectionError> {
    let ids = support
        .store
        .unresolved_saga_ids()
        .map_err(RecoveryCollectionError::ListSagas)?;
    let now = SagaContext::now_millis();
    let mut missing = None;
    for saga_id in ids {
        let entries = support
            .store
            .read_for_saga_type(saga_type, saga_id)
            .map_err(|source| RecoveryCollectionError::ReadSaga { saga_id, source })?;
        match hydrate_recovered_run(support, saga_id, &entries, step_name, saga_type, now) {
            Err(error @ RecoveryCollectionError::MissingCompensationState { .. }) => {
                missing.get_or_insert(error);
            }
            other => other?,
        }
    }
    support.prune_orphan_run_markers();
    missing.map_or(Ok(()), Err)
}

fn hydrate_recovered_run<S: ParticipantStore>(
    support: &mut SagaParticipantSupport<S>,
    saga_id: SagaId,
    all_entries: &[JournalEntry],
    step_name: &str,
    saga_type: &str,
    now_millis: u64,
) -> Result<(), RecoveryCollectionError> {
    let key = scope_key(saga_type, saga_id);
    let run = current_run(all_entries);
    if let Some((run_type, run_started)) = run.identity
        && run_type == saga_type
    {
        hydrate_run_fence(support, saga_type, saga_id, run_started, run.terminal);
    }
    if run.terminal.is_some() {
        return Ok(());
    }
    if let Some((run_type, run_started)) = run.identity
        && run_type == saga_type
    {
        let seen: std::collections::HashSet<Box<str>> = all_entries
            .iter()
            .filter_map(|entry| match &entry.event {
                ParticipantEvent::ParticipantDependencyCompletedRecorded { context, .. }
                    if context.saga_type.as_ref() == run_type
                        && context.saga_started_at_millis == run_started =>
                {
                    Some(context.step_name.clone())
                }
                _ => None,
            })
            .collect();
        if !seen.is_empty() {
            support.dependency_completions.insert(key.clone(), seen);
        }
    }
    let entries = run.entries;
    if entries.iter().any(|entry| {
        matches!(
            entry.event,
            ParticipantEvent::ParticipantReconciliationEvidence { .. }
                | ParticipantEvent::ParticipantEffectReconciliationEvidence { .. }
        )
    }) {
        return Ok(());
    }
    if let Some(request) = recover_unstarted_compensation_request_from_entries(entries)
        && request.context().saga_type.as_ref() == saga_type
        && compensation_request_targets_step(&request, step_name)
        && recover_accepted_workflow_step_from_entries(entries).is_none()
    {
        if run
            .identity
            .is_some_and(|identity| rejected_without_effect_in_entries(entries, identity))
        {
            return Ok(());
        }
        let Some((output, compensation_data, completed_at_millis)) =
            recover_completed_step_effect_for_unstarted_compensation(entries)
        else {
            return Err(RecoveryCollectionError::MissingCompensationState { saga_id });
        };
        if compensation_data.is_empty() {
            return Err(RecoveryCollectionError::MissingCompensationState { saga_id });
        }
        let mut context = request.context().clone();
        context.step_name = step_name.into();
        let state = executing_state_from_context(&context, "step_recovered", completed_at_millis)
            .complete(output, compensation_data, completed_at_millis);
        support
            .saga_states
            .insert(key.clone(), SagaStateEntry::Completed(state));
    }
    if let AcceptedCompensationScan::Pending(accepted) =
        scan_accepted_compensation_from_entries(entries)
    {
        if accepted.context.saga_type.as_ref() != saga_type
            || accepted.context.step_name.as_ref() != step_name
            || accepted.deadline_at_millis < now_millis
            || accepted.hard_deadline_at_millis < now_millis
        {
            return Ok(());
        }
        let state = executing_state_from_context(
            &accepted.context,
            "compensation_accepted",
            accepted.accepted_at_millis,
        )
        .start_compensation(accepted.accepted_at_millis);
        support
            .saga_states
            .insert(key.clone(), SagaStateEntry::Compensating(state));
        support
            .accepted_workflow_compensations
            .insert(key, accepted);
        return Ok(());
    }
    if let Some(accepted) = recover_accepted_workflow_step_from_entries(entries) {
        let expired = accepted.deadline_at_millis < now_millis
            || accepted.hard_deadline_at_millis < now_millis;
        let failed_requiring_compensation =
            accepted_step_failure_requiring_compensation(entries).is_some();
        let retain_expired_for_compensation = expired
            && !accepted.compensation_data.is_empty()
            && (failed_requiring_compensation
                || matches!(
                    &accepted.policy.timeout_outcome,
                    AcceptedStepTimeoutOutcome::FailStep {
                        requires_compensation: true
                    }
                ));
        if accepted.context.saga_type.as_ref() != saga_type
            || accepted.context.step_name.as_ref() != step_name
            || (expired && !retain_expired_for_compensation)
        {
            return Ok(());
        }
        let execution_id = accepted.execution_id.clone();
        let forward_execution_resolved =
            retain_expired_for_compensation || failed_requiring_compensation;
        let state = executing_state_from_context(
            &accepted.context,
            "step_accepted",
            accepted.accepted_at_millis,
        );
        support
            .saga_states
            .insert(key.clone(), SagaStateEntry::Executing(state));
        support
            .accepted_workflow_steps
            .insert(key.clone(), accepted);
        if forward_execution_resolved {
            support
                .resolved_workflow_steps
                .entry(key)
                .or_default()
                .insert(execution_id);
        }
        return Ok(());
    }
    if let Some(outcome) = RunProgress::scan(entries).confirmed_clean()
        && outcome.context.saga_type.as_ref() == saga_type
        && outcome.context.step_name.as_ref() == step_name
    {
        let at = outcome.recorded_at_millis;
        let state = executing_state_from_context(&outcome.context, "step_recovered", at).complete(
            outcome.output.clone(),
            outcome.compensation_data.clone(),
            at,
        );
        support
            .saga_states
            .insert(key.clone(), SagaStateEntry::Completed(state));
        support.dependency_fired.insert(key);
    }
    Ok(())
}

fn same_run_context(left: &SagaContext, right: &SagaContext) -> bool {
    left.saga_id == right.saga_id
        && left.saga_type == right.saga_type
        && left.saga_started_at_millis == right.saga_started_at_millis
        && left.step_name == right.step_name
}

struct RecordedAcceptedStep<'a> {
    context: &'a SagaContext,
    participant_id: &'a str,
    execution_id: &'a StepExecutionId,
    idle_timeout_millis: u64,
    hard_timeout_millis: u64,
    timeout_outcome: &'a AcceptedStepTimeoutOutcome,
    saga_input: &'a [u8],
    compensation_data: &'a [u8],
    accepted_at_millis: u64,
    deadline_at_millis: u64,
    hard_deadline_at_millis: u64,
}

impl RecordedAcceptedStep<'_> {
    fn into_accepted(self) -> AcceptedWorkflowStep {
        AcceptedWorkflowStep {
            context: self.context.clone(),
            participant_id: self.participant_id.into(),
            execution_id: self.execution_id.clone(),
            policy: AcceptedStepPolicy {
                idle_timeout: Duration::from_millis(self.idle_timeout_millis),
                hard_timeout: Duration::from_millis(self.hard_timeout_millis),
                timeout_outcome: self.timeout_outcome.clone(),
            },
            saga_input: self.saga_input.to_vec(),
            compensation_data: self.compensation_data.to_vec(),
            accepted_at_millis: self.accepted_at_millis,
            deadline_at_millis: self.deadline_at_millis,
            hard_deadline_at_millis: self.hard_deadline_at_millis,
        }
    }
}

pub(super) enum AcceptedCompensationScan {
    Pending(AcceptedWorkflowCompensation),
    Completed {
        accepted: AcceptedWorkflowCompensation,
        completed_at_millis: u64,
    },
    Failed {
        accepted: AcceptedWorkflowCompensation,
        error: Box<str>,
        is_ambiguous: bool,
        failed_at_millis: u64,
    },
    None,
}

pub(super) fn scan_accepted_compensation_from_entries(
    entries: &[JournalEntry],
) -> AcceptedCompensationScan {
    let mut accepted: Option<AcceptedWorkflowCompensation> = None;
    let mut result = AcceptedCompensationScan::None;
    for entry in entries {
        match &entry.event {
            ParticipantEvent::AcceptedDeadlineRenewed {
                context,
                execution_id,
                is_compensation,
                deadline_at_millis,
                ..
            } => {
                if *is_compensation
                    && let Some(pending) = accepted.as_mut()
                    && same_run_context(&pending.context, context)
                    && pending.execution_id == *execution_id
                {
                    pending.deadline_at_millis = pending
                        .deadline_at_millis
                        .max((*deadline_at_millis).min(pending.hard_deadline_at_millis));
                }
            }
            ParticipantEvent::CompensationRequestRecorded { .. } => {
                accepted = None;
                result = AcceptedCompensationScan::None;
            }
            ParticipantEvent::AcceptedCompensationRecorded {
                context,
                participant_id,
                execution_id,
                saga_input,
                compensation_data,
                idle_timeout_millis,
                hard_timeout_millis,
                accepted_at_millis,
                deadline_at_millis,
                hard_deadline_at_millis,
            } => {
                accepted = Some(AcceptedWorkflowCompensation {
                    context: context.clone(),
                    participant_id: participant_id.clone(),
                    execution_id: execution_id.clone(),
                    policy: AcceptedStepPolicy {
                        idle_timeout: Duration::from_millis(*idle_timeout_millis),
                        hard_timeout: Duration::from_millis(*hard_timeout_millis),
                        timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                    },
                    saga_input: saga_input.clone(),
                    compensation_data: compensation_data.clone(),
                    accepted_at_millis: *accepted_at_millis,
                    deadline_at_millis: *deadline_at_millis,
                    hard_deadline_at_millis: *hard_deadline_at_millis,
                });
                result = AcceptedCompensationScan::None;
            }
            ParticipantEvent::CompensationCompleted {
                completed_at_millis,
            } => {
                result = match accepted.take() {
                    Some(acc) => AcceptedCompensationScan::Completed {
                        accepted: acc,
                        completed_at_millis: *completed_at_millis,
                    },
                    None => AcceptedCompensationScan::None,
                };
            }
            ParticipantEvent::CompensationFailed {
                error,
                is_ambiguous,
                failed_at_millis,
            } => {
                result = match accepted.take() {
                    Some(acc) => AcceptedCompensationScan::Failed {
                        accepted: acc,
                        error: error.clone(),
                        is_ambiguous: *is_ambiguous,
                        failed_at_millis: *failed_at_millis,
                    },
                    None => AcceptedCompensationScan::None,
                };
            }
            ParticipantEvent::Quarantined {
                reason,
                quarantined_at_millis,
            } => {
                result = match accepted.take() {
                    Some(acc) => AcceptedCompensationScan::Failed {
                        accepted: acc,
                        error: reason.clone(),
                        is_ambiguous: true,
                        failed_at_millis: *quarantined_at_millis,
                    },
                    None => AcceptedCompensationScan::None,
                };
            }
            ParticipantEvent::ParticipantReconciliationEvidence { .. }
            | ParticipantEvent::ParticipantEffectReconciliationEvidence { .. } => {
                accepted = None;
                result = AcceptedCompensationScan::None;
            }
            _ => {}
        }
    }
    match accepted {
        Some(pending) => AcceptedCompensationScan::Pending(pending),
        None => result,
    }
}

fn recover_compensation_request_from_entries(
    entries: &[JournalEntry],
) -> Option<SagaChoreographyEvent> {
    let mut request = None;
    for entry in entries {
        if let ParticipantEvent::CompensationRequestRecorded {
            context,
            failed_step,
            reason,
            failure,
            steps_to_compensate,
            requested_at_millis,
        } = &entry.event
        {
            let mut context = context.clone();
            context.event_timestamp_millis = *requested_at_millis;
            request = Some(SagaChoreographyEvent::CompensationRequested {
                context,
                failed_step: failed_step.clone(),
                reason: reason.clone(),
                failure: failure.clone(),
                steps_to_compensate: steps_to_compensate.clone(),
            });
        }
    }
    request
}

fn recover_unstarted_compensation_request_from_entries(
    entries: &[JournalEntry],
) -> Option<SagaChoreographyEvent> {
    let mut request = None;
    for entry in entries {
        match &entry.event {
            ParticipantEvent::ParticipantForwardOutcomeRecorded { .. }
            | ParticipantEvent::ParticipantDependencyCompletedRecorded { .. } => {}
            ParticipantEvent::CompensationRequestRecorded {
                context,
                failed_step,
                reason,
                failure,
                steps_to_compensate,
                requested_at_millis,
            } => {
                let mut context = context.clone();
                context.event_timestamp_millis = *requested_at_millis;
                request = Some(SagaChoreographyEvent::CompensationRequested {
                    context,
                    failed_step: failed_step.clone(),
                    reason: reason.clone(),
                    failure: failure.clone(),
                    steps_to_compensate: steps_to_compensate.clone(),
                });
            }
            ParticipantEvent::CompensationStarted { .. }
            | ParticipantEvent::AcceptedCompensationRecorded { .. }
            | ParticipantEvent::CompensationCompleted { .. }
            | ParticipantEvent::CompensationFailed { .. }
            | ParticipantEvent::Quarantined { .. }
            | ParticipantEvent::ParticipantReconciliationEvidence { .. }
            | ParticipantEvent::ParticipantEffectReconciliationEvidence { .. } => request = None,
            ParticipantEvent::AcceptedDeadlineRenewed { .. }
            | ParticipantEvent::ParticipantRunRecorded { .. }
            | ParticipantEvent::ParticipantTerminalRecorded { .. }
            | ParticipantEvent::StepTriggered { .. }
            | ParticipantEvent::StepExecutionStarted { .. }
            | ParticipantEvent::StepExecutionCompleted { .. }
            | ParticipantEvent::StepExecutionFailed { .. }
            | ParticipantEvent::AcceptedStepRecorded { .. } => {}
        }
    }
    request
}

fn compensation_request_targets_step(request: &SagaChoreographyEvent, step_name: &str) -> bool {
    match request {
        SagaChoreographyEvent::CompensationRequested {
            steps_to_compensate,
            ..
        } => steps_to_compensate
            .first()
            .is_some_and(|requested_step| requested_step.as_ref() == step_name),
        _ => false,
    }
}

fn recover_completed_step_effect_for_unstarted_compensation(
    entries: &[JournalEntry],
) -> Option<(Vec<u8>, Vec<u8>, u64)> {
    let mut completed = None;
    let mut effect_at_request = None;
    for entry in entries {
        match &entry.event {
            ParticipantEvent::ParticipantDependencyCompletedRecorded { .. } => {}
            // A proof-only completion (no raw row) still names the materialised effect.
            ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome } => {
                completed = Some((
                    outcome.output.clone(),
                    outcome.compensation_data.clone(),
                    outcome.recorded_at_millis,
                ));
            }
            ParticipantEvent::StepExecutionStarted { .. } => completed = None,
            ParticipantEvent::StepExecutionCompleted {
                output,
                compensation_data,
                completed_at_millis,
            } => {
                completed = Some((
                    output.clone(),
                    compensation_data.clone(),
                    *completed_at_millis,
                ));
            }
            ParticipantEvent::CompensationRequestRecorded { .. } => {
                effect_at_request = completed.clone();
            }
            ParticipantEvent::CompensationStarted { .. }
            | ParticipantEvent::AcceptedCompensationRecorded { .. }
            | ParticipantEvent::CompensationCompleted { .. }
            | ParticipantEvent::CompensationFailed { .. }
            | ParticipantEvent::Quarantined { .. }
            | ParticipantEvent::ParticipantReconciliationEvidence { .. }
            | ParticipantEvent::ParticipantEffectReconciliationEvidence { .. } => {
                effect_at_request = None
            }
            ParticipantEvent::AcceptedDeadlineRenewed { .. }
            | ParticipantEvent::ParticipantRunRecorded { .. }
            | ParticipantEvent::ParticipantTerminalRecorded { .. }
            | ParticipantEvent::StepTriggered { .. }
            | ParticipantEvent::StepExecutionFailed { .. }
            | ParticipantEvent::AcceptedStepRecorded { .. } => {}
        }
    }
    effect_at_request
}

/// True only for durable, exact-run evidence that the forward step was
/// definitively rejected with no effect and nothing since could make an undo or a
/// reconciliation necessary. Missing evidence is never rejection. This asserts safe
/// rejection, not physical remote cancellation.
pub(crate) fn no_effect_rejection_proven(evidence: &crate::ParticipantRunEvidence) -> bool {
    evidence.forward_definitively_rejected
        && !evidence.forward_intent_open
        && !evidence.accepted_forward_pending
        && !evidence.forward_result_recorded
        && evidence.forward_outcome.is_none()
        && !evidence.undo_intent_open
        && !evidence.undo_completed
        && !evidence.needs_reconciliation
        && !evidence.quarantined
}

/// Entry-level mirror of the rejection marker for startup recovery, which has no
/// actor. Deliberately conservative: any real result, compensating failure, undo
/// activity, reconciliation, quarantine or foreign-run row yields `false`.
/// Owned requests and a no-op completion proof do not clear a rejection.
fn rejected_without_effect_in_entries(entries: &[JournalEntry], run: (&str, u64)) -> bool {
    let mut accepted = false;
    let mut rejected = false;
    let mut dirty = false;
    for entry in entries {
        match &entry.event {
            ParticipantEvent::AcceptedStepRecorded { context, .. } => {
                if context.saga_type.as_ref() != run.0 || context.saga_started_at_millis != run.1 {
                    return false;
                }
                rejected = false;
                accepted = true;
            }
            ParticipantEvent::StepExecutionStarted { .. } => rejected = false,
            ParticipantEvent::StepExecutionCompleted { .. }
            | ParticipantEvent::ParticipantForwardOutcomeRecorded { .. }
            | ParticipantEvent::StepExecutionFailed {
                requires_compensation: true,
                ..
            } => {
                rejected = false;
                dirty = true;
            }
            ParticipantEvent::StepExecutionFailed {
                requires_compensation: false,
                ..
            } => {
                if accepted && !dirty {
                    rejected = true;
                }
                accepted = false;
            }
            ParticipantEvent::CompensationCompleted { .. } => dirty = true,
            ParticipantEvent::CompensationStarted { .. }
            | ParticipantEvent::AcceptedCompensationRecorded { .. }
            | ParticipantEvent::CompensationFailed { .. }
            | ParticipantEvent::ParticipantReconciliationEvidence { .. }
            | ParticipantEvent::ParticipantEffectReconciliationEvidence { .. }
            | ParticipantEvent::Quarantined { .. }
            | ParticipantEvent::ParticipantTerminalRecorded { .. } => return false,
            _ => {}
        }
    }
    rejected
}

/// The acknowledgement of an owned undo that is durably complete, if (and only
/// if) the history is unambiguous: the retained request names this step and the
/// run identity, the undo started and completed, and nothing after it reopened
/// forward work, failed the undo, quarantined, or retained reconciliation
/// evidence. The accepted-compensation protocol has its own recovery path.
fn recover_proven_undo_acknowledgement(
    entries: &[JournalEntry],
    identity: Option<(&str, u64)>,
    saga_type: &str,
    step_name: &str,
) -> Option<SagaChoreographyEvent> {
    let (run_type, run_started) = identity?;
    // A no-op completion (definitively rejected forward step) has no undo intent.
    let no_effect = rejected_without_effect_in_entries(entries, (run_type, run_started));
    let mut request: Option<&SagaContext> = None;
    let mut started = false;
    let mut completed = false;
    for entry in entries {
        match &entry.event {
            ParticipantEvent::CompensationRequestRecorded {
                context,
                steps_to_compensate,
                ..
            } => {
                if steps_to_compensate
                    .first()
                    .is_some_and(|step| step.as_ref() == step_name)
                {
                    request = Some(context);
                    started = false;
                    completed = false;
                }
            }
            ParticipantEvent::CompensationStarted { .. } if request.is_some() => {
                started = true;
                completed = false;
            }
            ParticipantEvent::CompensationCompleted { .. } if started || no_effect => {
                completed = true;
            }
            ParticipantEvent::AcceptedCompensationRecorded { .. }
            | ParticipantEvent::CompensationFailed { .. }
            | ParticipantEvent::Quarantined { .. }
            | ParticipantEvent::ParticipantReconciliationEvidence { .. }
            | ParticipantEvent::ParticipantEffectReconciliationEvidence { .. }
            | ParticipantEvent::ParticipantTerminalRecorded { .. } => return None,
            ParticipantEvent::StepExecutionStarted { .. }
            | ParticipantEvent::StepExecutionCompleted { .. }
            | ParticipantEvent::ParticipantForwardOutcomeRecorded { .. }
                if completed =>
            {
                return None;
            }
            _ => {}
        }
    }
    let request = request?;
    (completed
        && request.saga_type.as_ref() == saga_type
        && request.saga_type.as_ref() == run_type
        && request.saga_started_at_millis == run_started)
        .then(|| SagaChoreographyEvent::CompensationCompleted {
            context: request.next_step(step_name.into()),
        })
}

pub(super) fn recover_accepted_workflow_step_from_entries(
    entries: &[JournalEntry],
) -> Option<AcceptedWorkflowStep> {
    let mut accepted: Option<AcceptedWorkflowStep> = None;
    for entry in entries {
        match &entry.event {
            ParticipantEvent::AcceptedDeadlineRenewed {
                context,
                execution_id,
                is_compensation,
                deadline_at_millis,
                ..
            } => {
                if !*is_compensation
                    && let Some(pending) = accepted.as_mut()
                    && same_run_context(&pending.context, context)
                    && pending.execution_id == *execution_id
                {
                    pending.deadline_at_millis = pending
                        .deadline_at_millis
                        .max((*deadline_at_millis).min(pending.hard_deadline_at_millis));
                }
            }

            // The strict proof is the sole record of an authoritative completion.
            ParticipantEvent::ParticipantForwardOutcomeRecorded { .. } => accepted = None,
            ParticipantEvent::ParticipantDependencyCompletedRecorded { .. } => {}
            ParticipantEvent::AcceptedStepRecorded {
                context,
                participant_id,
                execution_id,
                idle_timeout_millis,
                hard_timeout_millis,
                timeout_outcome,
                saga_input,
                compensation_data,
                accepted_at_millis,
                deadline_at_millis,
                hard_deadline_at_millis,
            } => {
                accepted = Some(
                    RecordedAcceptedStep {
                        context,
                        participant_id,
                        execution_id,
                        idle_timeout_millis: *idle_timeout_millis,
                        hard_timeout_millis: *hard_timeout_millis,
                        timeout_outcome,
                        saga_input,
                        compensation_data,
                        accepted_at_millis: *accepted_at_millis,
                        deadline_at_millis: *deadline_at_millis,
                        hard_deadline_at_millis: *hard_deadline_at_millis,
                    }
                    .into_accepted(),
                );
            }
            ParticipantEvent::StepExecutionCompleted { .. }
            | ParticipantEvent::StepExecutionFailed {
                requires_compensation: false,
                ..
            }
            | ParticipantEvent::Quarantined { .. }
            | ParticipantEvent::CompensationStarted { .. }
            | ParticipantEvent::CompensationCompleted { .. }
            | ParticipantEvent::CompensationFailed { .. }
            | ParticipantEvent::ParticipantReconciliationEvidence { .. }
            | ParticipantEvent::ParticipantEffectReconciliationEvidence { .. } => {
                accepted = None;
            }
            ParticipantEvent::ParticipantRunRecorded { .. }
            | ParticipantEvent::ParticipantTerminalRecorded { .. }
            | ParticipantEvent::StepTriggered { .. }
            | ParticipantEvent::StepExecutionStarted { .. }
            | ParticipantEvent::StepExecutionFailed {
                requires_compensation: true,
                ..
            }
            | ParticipantEvent::CompensationRequestRecorded { .. }
            | ParticipantEvent::AcceptedCompensationRecorded { .. } => {}
        }
    }
    accepted
}

fn infer_timeout_code(reason: &str) -> Option<Box<str>> {
    if reason.contains(" hard timeout") {
        Some("hard".into())
    } else if reason.contains(" idle timeout") {
        Some("idle".into())
    } else {
        None
    }
}

/// Reconstructs an already-persisted definitive rejection (`StepExecutionFailed { requires_compensation: false }`)
/// for an accepted step so startup recovery replays it idempotently without re-appending.
fn recover_rejected_accepted_step_failure_from_entries(
    entries: &[JournalEntry],
) -> Option<(AcceptedWorkflowStep, Box<str>, u64)> {
    let mut accepted: Option<AcceptedWorkflowStep> = None;
    let mut rejected: Option<(AcceptedWorkflowStep, Box<str>, u64)> = None;
    let mut dirty = false;
    for entry in entries {
        match &entry.event {
            ParticipantEvent::AcceptedStepRecorded {
                context,
                participant_id,
                execution_id,
                idle_timeout_millis,
                hard_timeout_millis,
                timeout_outcome,
                saga_input,
                compensation_data,
                accepted_at_millis,
                deadline_at_millis,
                hard_deadline_at_millis,
            } => {
                accepted = Some(
                    RecordedAcceptedStep {
                        context,
                        participant_id,
                        execution_id,
                        idle_timeout_millis: *idle_timeout_millis,
                        hard_timeout_millis: *hard_timeout_millis,
                        timeout_outcome,
                        saga_input,
                        compensation_data,
                        accepted_at_millis: *accepted_at_millis,
                        deadline_at_millis: *deadline_at_millis,
                        hard_deadline_at_millis: *hard_deadline_at_millis,
                    }
                    .into_accepted(),
                );
                rejected = None;
                dirty = false;
            }
            ParticipantEvent::StepExecutionStarted { .. } => {
                rejected = None;
            }
            ParticipantEvent::StepExecutionCompleted { .. }
            | ParticipantEvent::ParticipantForwardOutcomeRecorded { .. }
            | ParticipantEvent::StepExecutionFailed {
                requires_compensation: true,
                ..
            }
            | ParticipantEvent::CompensationStarted { .. }
            | ParticipantEvent::AcceptedCompensationRecorded { .. }
            | ParticipantEvent::CompensationCompleted { .. }
            | ParticipantEvent::CompensationFailed { .. }
            | ParticipantEvent::Quarantined { .. }
            | ParticipantEvent::ParticipantReconciliationEvidence { .. }
            | ParticipantEvent::ParticipantEffectReconciliationEvidence { .. } => {
                accepted = None;
                rejected = None;
                dirty = true;
            }
            ParticipantEvent::StepExecutionFailed {
                error,
                requires_compensation: false,
                failed_at_millis,
            } => {
                if !dirty && let Some(acc) = accepted.take() {
                    rejected = Some((acc, error.clone(), *failed_at_millis));
                }
            }
            _ => {}
        }
    }
    rejected
}

fn accepted_step_failure_requiring_compensation(
    entries: &[JournalEntry],
) -> Option<(Box<str>, u64)> {
    let mut failure = None;
    for entry in entries {
        match &entry.event {
            ParticipantEvent::ParticipantForwardOutcomeRecorded { .. } => failure = None,
            ParticipantEvent::ParticipantDependencyCompletedRecorded { .. } => {}
            ParticipantEvent::AcceptedStepRecorded { .. } => {
                failure = None;
            }
            ParticipantEvent::StepExecutionFailed {
                error,
                requires_compensation: true,
                failed_at_millis,
            } => {
                failure = Some((error.clone(), *failed_at_millis));
            }
            ParticipantEvent::StepExecutionCompleted { .. }
            | ParticipantEvent::StepExecutionFailed {
                requires_compensation: false,
                ..
            }
            | ParticipantEvent::Quarantined { .. }
            | ParticipantEvent::CompensationStarted { .. }
            | ParticipantEvent::CompensationCompleted { .. }
            | ParticipantEvent::CompensationFailed { .. }
            | ParticipantEvent::ParticipantReconciliationEvidence { .. }
            | ParticipantEvent::ParticipantEffectReconciliationEvidence { .. } => {
                failure = None;
            }
            ParticipantEvent::AcceptedDeadlineRenewed { .. }
            | ParticipantEvent::ParticipantRunRecorded { .. }
            | ParticipantEvent::ParticipantTerminalRecorded { .. }
            | ParticipantEvent::StepTriggered { .. }
            | ParticipantEvent::StepExecutionStarted { .. }
            | ParticipantEvent::CompensationRequestRecorded { .. }
            | ParticipantEvent::AcceptedCompensationRecorded { .. } => {}
        }
    }
    failure
}

pub fn classify_recovery(entries: &[JournalEntry], now_ms: u64) -> RecoveryDecision {
    let Some(last) = entries.last() else {
        return RecoveryDecision::TerminalNoAction;
    };
    if matches!(
        &last.event,
        ParticipantEvent::Quarantined { reason, .. } if is_panic_quarantine_reason(reason.as_ref())
    ) {
        return RecoveryDecision::ReplayPanicQuarantine;
    }
    let terminal = matches!(
        last.event,
        ParticipantEvent::CompensationCompleted { .. }
            | ParticipantEvent::Quarantined { .. }
            | ParticipantEvent::ParticipantTerminalRecorded { .. }
            | ParticipantEvent::ParticipantReconciliationEvidence { .. }
            | ParticipantEvent::ParticipantEffectReconciliationEvidence { .. }
            | ParticipantEvent::StepExecutionFailed {
                requires_compensation: false,
                ..
            }
    );
    if terminal {
        return RecoveryDecision::TerminalNoAction;
    }
    if matches!(
        &last.event,
        ParticipantEvent::AcceptedStepRecorded {
            hard_deadline_at_millis,
            ..
        }
        | ParticipantEvent::AcceptedCompensationRecorded {
            hard_deadline_at_millis,
            ..
        } if now_ms <= *hard_deadline_at_millis
    ) {
        return RecoveryDecision::Continue;
    }
    if RunProgress::scan(entries).uncertainty().is_some() {
        RecoveryDecision::QuarantineStale
    } else {
        RecoveryDecision::Continue
    }
}

/// Journal-derived progress of one participant run, used by startup recovery.
#[derive(Default)]
struct RunProgress<'a> {
    intent_open: bool,
    result_unconfirmed: bool,
    undo_open: bool,
    undo_requested: bool,
    confirmed: Option<&'a ParticipantForwardOutcome>,
}

impl<'a> RunProgress<'a> {
    fn scan(entries: &'a [JournalEntry]) -> Self {
        let mut progress = Self::default();
        for entry in entries {
            match &entry.event {
                ParticipantEvent::StepExecutionStarted { .. } => {
                    progress.intent_open = true;
                    progress.result_unconfirmed = false;
                    progress.confirmed = None;
                }
                ParticipantEvent::AcceptedStepRecorded { .. } => {
                    progress.intent_open = false;
                }
                ParticipantEvent::StepExecutionCompleted { .. } => {
                    progress.intent_open = false;
                    progress.result_unconfirmed = true;
                    progress.confirmed = None;
                }
                ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome } => {
                    progress.intent_open = false;
                    progress.result_unconfirmed = false;
                    progress.confirmed = Some(outcome);
                }
                ParticipantEvent::StepExecutionFailed { .. } => progress.intent_open = false,
                ParticipantEvent::CompensationRequestRecorded { .. } => {
                    progress.undo_requested = true;
                }
                ParticipantEvent::CompensationStarted { .. }
                | ParticipantEvent::AcceptedCompensationRecorded { .. }
                | ParticipantEvent::CompensationFailed { .. } => {
                    progress.undo_requested = true;
                    progress.undo_open = true;
                    progress.confirmed = None;
                }
                ParticipantEvent::CompensationCompleted { .. } => {
                    progress.undo_requested = true;
                    progress.undo_open = false;
                    progress.intent_open = false;
                    progress.result_unconfirmed = false;
                    progress.confirmed = None;
                }
                _ => {}
            }
        }
        progress
    }

    /// Why startup must quarantine this run, if it must.
    fn uncertainty(&self) -> Option<&'static str> {
        if self.intent_open {
            Some("startup recovery found a forward execution intent with unknown outcome")
        } else if self.result_unconfirmed {
            Some("startup recovery found an unconfirmed forward result (declared dispatch unknown)")
        } else if self.undo_open {
            Some("startup recovery found an undo intent with unknown outcome")
        } else {
            None
        }
    }

    /// A confirmed forward proof with nothing else pending, safe to resend or hydrate.
    fn confirmed_clean(&self) -> Option<&'a ParticipantForwardOutcome> {
        if self.uncertainty().is_some() || self.undo_requested {
            return None;
        }
        self.confirmed
    }
}

pub fn collect_startup_recovery_events<S: ParticipantStore>(
    journal: &S,
    step_name: &str,
) -> Result<Vec<SagaChoreographyEvent>, RecoveryCollectionError> {
    collect_startup_recovery_events_for_saga_type(journal, step_name, DEFAULT_RECOVERY_SAGA_TYPE)
}

pub fn collect_startup_recovery_events_for_saga_type<S: ParticipantStore>(
    journal: &S,
    step_name: &str,
    saga_type: &str,
) -> Result<Vec<SagaChoreographyEvent>, RecoveryCollectionError> {
    collect_startup_recovery_events_for_saga_type_inner(journal, saga_type, step_name, true)
}

fn recorded_saga_type(entries: &[JournalEntry]) -> Option<&str> {
    entries.iter().rev().find_map(|entry| match &entry.event {
        ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome } => {
            Some(outcome.context.saga_type.as_ref())
        }
        ParticipantEvent::ParticipantRunRecorded { saga_type, .. }
        | ParticipantEvent::ParticipantTerminalRecorded { saga_type, .. } => {
            Some(saga_type.as_ref())
        }
        ParticipantEvent::AcceptedDeadlineRenewed { context, .. }
        | ParticipantEvent::CompensationRequestRecorded { context, .. }
        | ParticipantEvent::AcceptedStepRecorded { context, .. }
        | ParticipantEvent::AcceptedCompensationRecorded { context, .. }
        | ParticipantEvent::ParticipantReconciliationEvidence { context, .. }
        | ParticipantEvent::ParticipantEffectReconciliationEvidence { context, .. }
        | ParticipantEvent::ParticipantDependencyCompletedRecorded { context, .. } => {
            Some(context.saga_type.as_ref())
        }
        ParticipantEvent::StepTriggered { .. }
        | ParticipantEvent::StepExecutionStarted { .. }
        | ParticipantEvent::StepExecutionCompleted { .. }
        | ParticipantEvent::StepExecutionFailed { .. }
        | ParticipantEvent::CompensationStarted { .. }
        | ParticipantEvent::CompensationCompleted { .. }
        | ParticipantEvent::CompensationFailed { .. }
        | ParticipantEvent::Quarantined { .. } => None,
    })
}

fn collect_startup_recovery_events_for_saga_type_inner<S: ParticipantStore>(
    store: &S,
    saga_type: &str,
    step_name: &str,
    allow_untyped_recovery: bool,
) -> Result<Vec<SagaChoreographyEvent>, RecoveryCollectionError> {
    let ids = store
        .unresolved_saga_ids()
        .map_err(RecoveryCollectionError::ListSagas)?;
    let now = SagaContext::now_millis();
    let mut out = Vec::new();
    for saga_id in ids {
        let entries = store
            .read_for_saga_type(saga_type, saga_id)
            .map_err(|source| RecoveryCollectionError::ReadSaga { saga_id, source })?;
        let (recovered, _wrote) = collect_recovered_run(
            store,
            saga_id,
            &entries,
            step_name,
            saga_type,
            allow_untyped_recovery,
            now,
        )?;
        out.extend(recovered);
    }
    Ok(out)
}

fn filter_entries_for_saga_type(entries: &[JournalEntry], target_type: &str) -> Vec<JournalEntry> {
    let mut active: Option<(&str, u64)> = None;
    let mut active_closed = false;
    let mut filtered = Vec::new();
    for (index, entry) in entries.iter().enumerate() {
        if let ParticipantEvent::ParticipantRunRecorded {
            saga_type,
            saga_started_at_millis,
            ..
        } = &entry.event
        {
            active = Some((saga_type.as_ref(), *saga_started_at_millis));
            active_closed = false;
        }
        let entry_type = match &entry.event {
            ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome } => {
                Some(outcome.context.saga_type.as_ref())
            }
            ParticipantEvent::ParticipantRunRecorded { saga_type, .. }
            | ParticipantEvent::ParticipantTerminalRecorded { saga_type, .. } => {
                Some(saga_type.as_ref())
            }
            ParticipantEvent::AcceptedDeadlineRenewed { context, .. }
            | ParticipantEvent::CompensationRequestRecorded { context, .. }
            | ParticipantEvent::AcceptedStepRecorded { context, .. }
            | ParticipantEvent::AcceptedCompensationRecorded { context, .. }
            | ParticipantEvent::ParticipantReconciliationEvidence { context, .. }
            | ParticipantEvent::ParticipantEffectReconciliationEvidence { context, .. }
            | ParticipantEvent::ParticipantDependencyCompletedRecorded { context, .. } => {
                Some(context.saga_type.as_ref())
            }
            ParticipantEvent::CompensationCompleted { .. } if active.is_none() || active_closed => {
                crate::state_ext::compacted_failed_tombstone_owner(entries, index)
                    .map(|(saga_type, _)| saga_type)
                    .or_else(|| active.map(|(saga_type, _)| saga_type))
            }
            _ => active.map(|(saga_type, _)| saga_type),
        };
        if let ParticipantEvent::ParticipantTerminalRecorded {
            saga_type,
            saga_started_at_millis,
            ..
        } = &entry.event
            && active == Some((saga_type.as_ref(), *saga_started_at_millis))
        {
            active_closed = true;
        }
        if entry_type == Some(target_type) {
            filtered.push(entry.clone());
        }
    }
    filtered
}

/// Recover every registered participant in one unresolved-index pass and one read per saga.
pub fn collect_startup_recovery_events_for_participants<S: ParticipantStore>(
    support: &mut SagaParticipantSupport<S>,
    registrations: &[(&str, &str)],
) -> Result<Vec<SagaChoreographyEvent>, RecoveryCollectionError> {
    let ids = support
        .store
        .unresolved_saga_ids()
        .map_err(RecoveryCollectionError::ListSagas)?;
    let now = SagaContext::now_millis();
    let mut out = Vec::new();
    for saga_id in ids {
        let all_entries = support
            .store
            .read(saga_id)
            .map_err(|source| RecoveryCollectionError::ReadSaga { saga_id, source })?;
        if !all_entries.is_empty()
            && (recorded_saga_type(&all_entries).is_none()
                || crate::state_ext::has_legacy_untyped_entries(&all_entries))
        {
            return Err(unidentified_run_error(saga_id, "startup history"));
        }
        for &(step_name, saga_type) in registrations {
            let entries = filter_entries_for_saga_type(&all_entries, saga_type);
            if entries.is_empty() {
                continue;
            }
            let (recovered, wrote) = collect_recovered_run(
                &support.store,
                saga_id,
                &entries,
                step_name,
                saga_type,
                false,
                now,
            )?;
            out.extend(recovered);
            let hydrate_entries = if wrote {
                support
                    .store
                    .read_for_saga_type(saga_type, saga_id)
                    .map_err(|source| RecoveryCollectionError::ReadSaga { saga_id, source })?
            } else {
                entries
            };
            match hydrate_recovered_run(
                support,
                saga_id,
                &hydrate_entries,
                step_name,
                saga_type,
                now,
            ) {
                Err(RecoveryCollectionError::MissingCompensationState { .. }) => {}
                other => other?,
            }
        }
    }
    support.prune_orphan_run_markers();
    Ok(out)
}

fn missing_comp_request_quarantine(
    accepted: AcceptedWorkflowCompensation,
    reason: &'static str,
) -> SagaChoreographyEvent {
    SagaChoreographyEvent::SagaQuarantined {
        step: accepted.context.step_name.clone(),
        context: accepted.context,
        reason: reason.into(),
        participant_id: accepted.participant_id,
    }
}

fn collect_recovered_run<S: ParticipantStore>(
    journal: &S,
    saga_id: SagaId,
    all_entries: &[JournalEntry],
    step_name: &str,
    saga_type: &str,
    allow_untyped_recovery: bool,
    now: u64,
) -> Result<(Vec<SagaChoreographyEvent>, bool), RecoveryCollectionError> {
    let mut out = Vec::new();
    if all_entries.is_empty() {
        return Ok((out, false));
    }
    match recorded_saga_type(all_entries) {
        Some(recorded) if recorded != saga_type => return Ok((out, false)),
        None if !allow_untyped_recovery => return Ok((out, false)),
        Some(_) | None => {}
    }
    let run = current_run(all_entries);
    if run.terminal.is_some() {
        return Ok((out, false));
    }
    let entries = run.entries;
    if let Some((context, reason)) = entries.iter().rev().find_map(|entry| match &entry.event {
        ParticipantEvent::ParticipantReconciliationEvidence {
            context, reason, ..
        }
        | ParticipantEvent::ParticipantEffectReconciliationEvidence {
            context, reason, ..
        } if context.saga_type.as_ref() == saga_type => Some((context, reason)),
        _ => None,
    }) {
        out.push(SagaChoreographyEvent::SagaQuarantined {
            context: context.next_step(step_name.into()),
            reason: reason.clone(),
            step: step_name.into(),
            participant_id: step_name.into(),
        });
        return Ok((out, false));
    }
    match scan_accepted_compensation_from_entries(entries) {
        AcceptedCompensationScan::Failed {
            accepted,
            error,
            is_ambiguous,
            failed_at_millis,
        } if accepted.context.saga_type.as_ref() == saga_type
            && accepted.context.step_name.as_ref() == step_name =>
        {
            let Some(request) = recover_compensation_request_from_entries(entries) else {
                out.push(missing_comp_request_quarantine(
                    accepted,
                    "failed accepted compensation recovery missing durable compensation request",
                ));
                return Ok((out, false));
            };
            let mut context = accepted.context;
            context.event_timestamp_millis = failed_at_millis;
            out.push(request);
            out.push(SagaChoreographyEvent::CompensationFailed {
                context,
                participant_id: accepted.participant_id,
                error,
                is_ambiguous,
            });
            return Ok((out, false));
        }
        AcceptedCompensationScan::Completed {
            accepted,
            completed_at_millis,
        } if accepted.context.saga_type.as_ref() == saga_type
            && accepted.context.step_name.as_ref() == step_name =>
        {
            let Some(request) = recover_compensation_request_from_entries(entries) else {
                out.push(missing_comp_request_quarantine(
                    accepted,
                    "completed accepted compensation recovery missing durable compensation request",
                ));
                return Ok((out, false));
            };
            let mut context = accepted.context;
            context.event_timestamp_millis = completed_at_millis;
            out.push(request);
            out.push(SagaChoreographyEvent::CompensationCompleted { context });
            return Ok((out, false));
        }
        AcceptedCompensationScan::Pending(accepted)
            if accepted.context.saga_type.as_ref() == saga_type
                && accepted.context.step_name.as_ref() == step_name =>
        {
            let Some(request) = recover_compensation_request_from_entries(entries) else {
                out.push(missing_comp_request_quarantine(
                    accepted,
                    "accepted compensation recovery missing durable compensation request",
                ));
                return Ok((out, false));
            };
            out.push(request);
            out.push(compensation_accepted_event(
                &accepted,
                accepted.context.clone(),
            ));
            if let Some(timeout_event) = startup_accepted_compensation_timeout_event(accepted, now)
            {
                out.push(timeout_event);
            }
            return Ok((out, false));
        }
        _ => {}
    }
    if let Some(ack) =
        recover_proven_undo_acknowledgement(entries, run.identity, saga_type, step_name)
    {
        out.push(ack);
        return Ok((out, false));
    }
    if let Some(request) = recover_unstarted_compensation_request_from_entries(entries)
        && request.context().saga_type.as_ref() == saga_type
        && compensation_request_targets_step(&request, step_name)
    {
        let accepted_effect = recover_accepted_workflow_step_from_entries(entries)
            .is_some_and(|accepted| !accepted.compensation_data.is_empty());
        let completed_effect = recover_completed_step_effect_for_unstarted_compensation(entries)
            .is_some_and(|(_, compensation_data, _)| !compensation_data.is_empty());
        let no_effect_rejection = run.identity.is_some_and(|identity| {
            request.context().saga_type.as_ref() == identity.0
                && request.context().saga_started_at_millis == identity.1
                && rejected_without_effect_in_entries(entries, identity)
        });
        if !accepted_effect && !completed_effect && !no_effect_rejection {
            out.push(SagaChoreographyEvent::SagaQuarantined {
                context: request.context().clone(),
                reason: "unstarted compensation recovery missing durable compensation state".into(),
                step: request.context().step_name.clone(),
                participant_id: request.context().step_name.clone(),
            });
            return Ok((out, false));
        }
        out.push(request);
        return Ok((out, false));
    }
    if let Some(accepted) = recover_accepted_workflow_step_from_entries(entries)
        && accepted.context.saga_type.as_ref() == saga_type
        && accepted.context.step_name.as_ref() == step_name
    {
        if let Some((error, failed_at_millis)) =
            accepted_step_failure_requiring_compensation(entries)
        {
            // The immediately following durable StepFailed is authoritative. This
            // recovery-only hydration must not race that failure with a stale timeout.
            out.push(step_accepted_event(
                &accepted,
                accepted.context.clone(),
                false,
            ));
            out.push(startup_accepted_step_failure_event(
                &accepted,
                None,
                error,
                failed_at_millis,
            ));
            return Ok((out, false));
        }
        if let Some(timeout_event) = startup_accepted_step_timeout_event(accepted.clone(), now) {
            if let SagaChoreographyEvent::StepFailed {
                context,
                error_code,
                error,
                requires_compensation: true,
                ..
            } = timeout_event
            {
                // The immediately following durable StepFailed is authoritative.
                out.push(step_accepted_event(
                    &accepted,
                    accepted.context.clone(),
                    false,
                ));
                out.push(startup_accepted_step_failure_event(
                    &accepted,
                    error_code,
                    error,
                    context.event_timestamp_millis,
                ));
                return Ok((out, false));
            }
            let mut wrote = false;
            if let SagaChoreographyEvent::StepFailed {
                context,
                error,
                requires_compensation: false,
                ..
            } = &timeout_event
            {
                journal
                    .append_for_run(
                        &accepted.context,
                        ParticipantEvent::StepExecutionFailed {
                            error: error.clone(),
                            requires_compensation: false,
                            failed_at_millis: context.event_timestamp_millis,
                        },
                    )
                    .map_err(|source| RecoveryCollectionError::PersistRecovery {
                        saga_id,
                        source,
                    })?;
                wrote = true;
            }
            out.push(timeout_event);
            return Ok((out, wrote));
        }
        out.push(step_accepted_event(
            &accepted,
            accepted.context.clone(),
            true,
        ));
        return Ok((out, false));
    }
    if let Some((accepted, error, failed_at_millis)) =
        recover_rejected_accepted_step_failure_from_entries(entries)
        && accepted.context.saga_type.as_ref() == saga_type
        && accepted.context.step_name.as_ref() == step_name
    {
        let mut context = accepted.context;
        context.event_timestamp_millis = failed_at_millis;
        out.push(SagaChoreographyEvent::StepFailed {
            context,
            participant_id: accepted.participant_id,
            error_code: infer_timeout_code(&error),
            error,
            requires_compensation: false,
        });
        return Ok((out, false));
    }
    if let Some(outcome) = RunProgress::scan(entries).confirmed_clean()
        && outcome.context.saga_type.as_ref() == saga_type
        && outcome.context.step_name.as_ref() == step_name
    {
        out.push(outcome.completion_event());
        return Ok((out, false));
    }
    // Replay unpublished non-panic quarantine events when no terminal tombstone exists yet.
    if let Some(last) = entries.last()
        && let ParticipantEvent::Quarantined { reason, .. } = &last.event
        && !is_panic_quarantine_reason(reason.as_ref())
    {
        let Some((_, started_at)) = &run.identity else {
            return Err(unidentified_run_error(saga_id, "quarantine"));
        };
        let mut run_ctx = recovery_context_for_saga_type(saga_id, step_name, saga_type);
        run_ctx.saga_started_at_millis = *started_at;
        let should_emit = journal
            .check_and_mark_for_run(&run_ctx, PANIC_QUARANTINE_PUBLISH_KEY)
            .map_err(|source| RecoveryCollectionError::MarkDedupe { saga_id, source })?;
        if should_emit {
            out.push(SagaChoreographyEvent::SagaQuarantined {
                context: run_ctx,
                reason: reason.clone(),
                step: step_name.into(),
                participant_id: step_name.into(),
            });
        }
        return Ok((out, false));
    }
    match classify_recovery(entries, now) {
        RecoveryDecision::QuarantineStale => {
            let Some((_, started_at)) = &run.identity else {
                return Err(unidentified_run_error(saga_id, "unresolved execution/undo"));
            };
            let mut context = recovery_context_for_saga_type(saga_id, step_name, saga_type);
            context.saga_started_at_millis = *started_at;
            out.push(SagaChoreographyEvent::SagaQuarantined {
                context,
                reason: RunProgress::scan(entries)
                    .uncertainty()
                    .unwrap_or("startup recovery found unresolved execution/undo")
                    .into(),
                step: step_name.into(),
                participant_id: step_name.into(),
            });
        }
        RecoveryDecision::ReplayPanicQuarantine => {
            let Some((_, started_at)) = &run.identity else {
                return Err(unidentified_run_error(saga_id, "panic quarantine"));
            };
            let mut run_ctx = recovery_context_for_saga_type(saga_id, step_name, saga_type);
            run_ctx.saga_started_at_millis = *started_at;
            let should_emit = journal
                .check_and_mark_for_run(&run_ctx, PANIC_QUARANTINE_PUBLISH_KEY)
                .map_err(|source| RecoveryCollectionError::MarkDedupe { saga_id, source })?;
            if should_emit {
                let reason = panic_quarantine_reason_from_entries(entries)
                    .unwrap_or_else(|| Box::<str>::from("panic quarantined during execution"));
                out.push(SagaChoreographyEvent::SagaQuarantined {
                    context: run_ctx,
                    reason,
                    step: step_name.into(),
                    participant_id: step_name.into(),
                });
            }
        }
        RecoveryDecision::Continue | RecoveryDecision::TerminalNoAction => {}
    }
    Ok((out, false))
}

fn unidentified_run_error(saga_id: SagaId, what: &str) -> RecoveryCollectionError {
    RecoveryCollectionError::ReadSaga {
        saga_id,
        source: JournalError::Storage(
            format!("legacy {what} has no recorded run identity; operator reconciliation required")
                .into(),
        ),
    }
}

fn startup_accepted_step_failure_event(
    accepted: &AcceptedWorkflowStep,
    error_code: Option<Box<str>>,
    error: Box<str>,
    failed_at_millis: u64,
) -> SagaChoreographyEvent {
    let mut context = accepted.context.clone();
    context.event_timestamp_millis = failed_at_millis;
    SagaChoreographyEvent::StepFailed {
        context,
        participant_id: accepted.participant_id.clone(),
        error_code,
        error,
        requires_compensation: true,
    }
}

fn startup_accepted_compensation_timeout_event(
    accepted: AcceptedWorkflowCompensation,
    now_millis: u64,
) -> Option<SagaChoreographyEvent> {
    let hard_timeout = now_millis > accepted.hard_deadline_at_millis;
    let idle_timeout = now_millis > accepted.deadline_at_millis;
    if !hard_timeout && !idle_timeout {
        return None;
    }
    let timeout_kind = if hard_timeout { "hard" } else { "idle" };
    let mut context = accepted.context;
    context.event_timestamp_millis = now_millis;
    Some(SagaChoreographyEvent::SagaQuarantined {
        step: context.step_name.clone(),
        context,
        participant_id: accepted.participant_id,
        reason: format!(
            "accepted compensation {timeout_kind} timeout after restart: execution_id={} deadline_at_millis={} hard_deadline_at_millis={}",
            accepted.execution_id,
            accepted.deadline_at_millis,
            accepted.hard_deadline_at_millis
        )
        .into(),
    })
}

fn recovery_context_for_saga_type(
    saga_id: SagaId,
    step_name: &str,
    saga_type: &str,
) -> SagaContext {
    let now = SagaContext::now_millis();
    SagaContext {
        saga_id,
        saga_type: saga_type.into(),
        step_name: step_name.into(),
        correlation_id: saga_id.get(),
        causation_id: saga_id.get(),
        trace_id: saga_id.get(),
        step_index: 0,
        attempt: 0,
        initiator_peer_id: [0; 32],
        saga_started_at_millis: now,
        event_timestamp_millis: now,
    }
}

fn startup_accepted_step_timeout_event(
    accepted: AcceptedWorkflowStep,
    now_millis: u64,
) -> Option<SagaChoreographyEvent> {
    let hard_timeout = now_millis > accepted.hard_deadline_at_millis;
    let idle_timeout = now_millis > accepted.deadline_at_millis;
    if !hard_timeout && !idle_timeout {
        return None;
    }
    let timeout_kind = if hard_timeout { "hard" } else { "idle" };
    let mut context = accepted.context;
    context.event_timestamp_millis = now_millis;
    let reason: Box<str> = format!(
        "accepted step {timeout_kind} timeout after restart: step={} execution_id={} deadline_at_millis={} hard_deadline_at_millis={}",
        context.step_name,
        accepted.execution_id,
        accepted.deadline_at_millis,
        accepted.hard_deadline_at_millis
    )
    .into();
    match accepted.policy.timeout_outcome {
        AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation,
        } => Some(SagaChoreographyEvent::StepFailed {
            context,
            participant_id: accepted.participant_id,
            error_code: Some(timeout_kind.into()),
            error: reason,
            requires_compensation,
        }),
        AcceptedStepTimeoutOutcome::QuarantineSaga => {
            Some(SagaChoreographyEvent::SagaQuarantined {
                step: context.step_name.clone(),
                context,
                participant_id: accepted.participant_id,
                reason,
            })
        }
    }
}
