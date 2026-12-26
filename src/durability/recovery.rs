//! Startup recovery, hydration, and panic-quarantine helpers.

use std::collections::HashSet;
use std::time::Duration;

use super::{
    ActiveSagaExecutionPhase, PANIC_QUARANTINE_PUBLISH_KEY, PANIC_QUARANTINE_REASON_PREFIX,
    RecoveryCollectionError, RecoveryDecision, compensation_accepted_event,
    executing_state_from_context, step_accepted_event,
};
use crate::support::{AcceptedWorkflowCompensation, AcceptedWorkflowStep};
use crate::{
    AcceptedStepPolicy, AcceptedStepTimeoutOutcome, JournalEntry, JournalError, ParticipantEvent,
    ParticipantForwardOutcome, ParticipantStore, ParticipantTerminalKind, SagaChoreographyEvent,
    SagaContext, SagaId, SagaParticipantSupport, SagaStateEntry,
};

/// Formats a panic quarantine reason string for the given active phase and message.
pub fn panic_quarantine_reason(phase: ActiveSagaExecutionPhase, message: &str) -> Box<str> {
    format!(
        "{PANIC_QUARANTINE_REASON_PREFIX}{}:{message}",
        phase.as_str()
    )
    .into_boxed_str()
}

/// Returns `true` if `reason` has the panic quarantine reason prefix.
pub fn is_panic_quarantine_reason(reason: &str) -> bool {
    reason.starts_with(PANIC_QUARANTINE_REASON_PREFIX)
}

/// Extracts a message string from a panic payload, falling back for non-string payloads.
pub fn panic_message_from_payload(payload: &(dyn std::any::Any + Send)) -> Box<str> {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        (*s).into()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.as_str().into()
    } else {
        "panic (non-string payload)".into()
    }
}

/// Returns the panic quarantine reason from the journal, detecting it even when
/// followed by `ParticipantTerminalRecorded { outcome: Quarantined }`.
pub fn panic_quarantine_reason_from_entries(entries: &[JournalEntry]) -> Option<Box<str>> {
    let run = current_run(entries);
    run.entries
        .iter()
        .rev()
        .find_map(|entry| match &entry.event {
            ParticipantEvent::Quarantined { reason, .. }
                if is_panic_quarantine_reason(reason.as_ref()) =>
            {
                Some(reason.clone())
            }
            _ => None,
        })
}

/// The latest participant run recorded in a saga journal.
pub(super) struct CurrentRun<'a> {
    /// Entries belonging to the latest run (filtered by segment and explicit identity).
    pub(super) entries: Vec<&'a JournalEntry>,
    /// `(saga_type, saga_started_at_millis)` of the latest run, when identified.
    pub(super) identity: Option<(&'a str, u64)>,
    /// Durable terminal tombstone of the latest run, if any.
    pub(super) terminal: Option<ParticipantTerminalKind>,
    /// Reason recorded on the durable terminal tombstone of the latest run, if any.
    pub(super) terminal_reason: Option<&'a str>,
}

fn is_segment_anchor_event(event: &ParticipantEvent) -> bool {
    matches!(
        event,
        ParticipantEvent::ParticipantRunRecorded { .. }
            | ParticipantEvent::ParticipantForwardOutcomeRecorded { .. }
            | ParticipantEvent::AcceptedDeadlineRenewed { .. }
            | ParticipantEvent::CompensationRequestRecorded { .. }
            | ParticipantEvent::AcceptedStepRecorded { .. }
            | ParticipantEvent::AcceptedCompensationRecorded { .. }
            | ParticipantEvent::ParticipantDependencyCompletedRecorded { .. }
            | ParticipantEvent::ParticipantReconciliationEvidence { .. }
            | ParticipantEvent::ParticipantEffectReconciliationEvidence { .. }
    )
}

/// Segregates the latest run's history from earlier runs of the same saga id so
/// recovery never folds a resolved or late-quarantined older run into the
/// active successor run.
pub(super) fn current_run(entries: &[JournalEntry]) -> CurrentRun<'_> {
    let mut identity: Option<(&str, u64)> = None;
    let mut has_older_run = false;
    for entry in entries {
        if let Some((etype, estarted)) = entry.event.explicit_run_identity() {
            if let Some((_, best_started)) = identity
                && estarted != best_started
            {
                has_older_run = true;
            }
            if identity.is_none_or(|(_, best_started)| estarted >= best_started) {
                identity = Some((etype, estarted));
            }
        }
    }
    let mut terminal_info: Option<(ParticipantTerminalKind, &str)> = None;
    if let Some((run_type, run_started)) = identity {
        for entry in entries {
            if let ParticipantEvent::ParticipantTerminalRecorded {
                saga_type,
                saga_started_at_millis,
                outcome,
                reason,
                ..
            } = &entry.event
                && saga_type.as_ref() == run_type
                && *saga_started_at_millis == run_started
                && (*outcome == ParticipantTerminalKind::Quarantined || terminal_info.is_none())
            {
                terminal_info = Some((*outcome, reason.as_ref()));
            }
        }
    }
    let terminal = terminal_info.map(|(outcome, _)| outcome);
    let terminal_reason = terminal_info.map(|(_, reason)| reason);
    let run_entries = if let Some((win_type, win_started)) = identity {
        let mut active_segment: Option<(&str, u64)> = None;
        let mut win_open = false;
        let mut win_closed = false;
        let mut filtered = Vec::new();
        for entry in entries {
            let explicit = entry.event.explicit_run_identity();
            match &entry.event {
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type,
                    saga_started_at_millis,
                    ..
                } => {
                    let seg = (saga_type.as_ref(), *saga_started_at_millis);
                    if seg == (win_type, win_started) {
                        win_open = false;
                        win_closed = true;
                    } else if active_segment == Some(seg) {
                        active_segment = win_open.then_some((win_type, win_started));
                    }
                }
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type,
                    saga_started_at_millis,
                    ..
                } => {
                    let seg = (saga_type.as_ref(), *saga_started_at_millis);
                    active_segment = Some(seg);
                    if seg == (win_type, win_started) {
                        win_open = true;
                        win_closed = false;
                    }
                }
                _ => {
                    if is_segment_anchor_event(&entry.event)
                        && let Some(seg) = explicit
                        && !(win_open && seg != (win_type, win_started))
                        && !(win_closed && seg == (win_type, win_started))
                    {
                        active_segment = Some(seg);
                    }
                }
            }
            let in_matching_segment = match active_segment {
                Some(seg) => seg == (win_type, win_started),
                None => !has_older_run,
            };
            let include = explicit == Some((win_type, win_started))
                || (explicit.is_none()
                    && in_matching_segment
                    && !(win_closed
                        && matches!(entry.event, ParticipantEvent::Quarantined { .. })));
            if include {
                filtered.push(entry);
            }
        }
        filtered
    } else {
        entries.iter().collect()
    };
    CurrentRun {
        entries: run_entries,
        identity,
        terminal,
        terminal_reason,
    }
}

fn older_quarantined_run_from_analysis<'a>(
    analysis: &crate::state_ext::JournalAnalysis<'a>,
    saga_type: &str,
    current_identity: Option<(&str, u64)>,
) -> Option<(u64, &'a str)> {
    analysis.runs.iter().find_map(|run| {
        if run.saga_type != saga_type {
            return None;
        }
        if let Some((cur_type, cur_started)) = current_identity
            && run.saga_type == cur_type
            && run.started_at == cur_started
        {
            return None;
        }
        match run.effective_terminal() {
            Some((ParticipantTerminalKind::Quarantined, reason)) => Some((run.started_at, reason)),
            _ => None,
        }
    })
}

fn same_run_context(left: &SagaContext, right: &SagaContext) -> bool {
    left.saga_id == right.saga_id
        && left.saga_type == right.saga_type
        && left.saga_started_at_millis == right.saga_started_at_millis
        && left.step_name == right.step_name
}

pub(super) enum AcceptedCompensationScan<'a> {
    Pending(AcceptedWorkflowCompensation),
    Completed {
        accepted: AcceptedWorkflowCompensation,
        completed_at_millis: u64,
    },
    Failed {
        accepted: AcceptedWorkflowCompensation,
        error: &'a str,
        is_ambiguous: bool,
        failed_at_millis: u64,
    },
    None,
}

#[derive(Clone, Copy)]
struct PendingCompRef<'a> {
    context: &'a SagaContext,
    participant_id: &'a str,
    execution_id: &'a crate::StepExecutionId,
    saga_input: &'a [u8],
    compensation_data: &'a [u8],
    idle_timeout_millis: u64,
    hard_timeout_millis: u64,
    accepted_at_millis: u64,
    deadline_at_millis: u64,
    hard_deadline_at_millis: u64,
}

impl<'a> PendingCompRef<'a> {
    fn materialize(self) -> AcceptedWorkflowCompensation {
        AcceptedWorkflowCompensation {
            context: self.context.clone(),
            participant_id: self.participant_id.into(),
            execution_id: self.execution_id.clone(),
            policy: AcceptedStepPolicy {
                idle_timeout: Duration::from_millis(self.idle_timeout_millis),
                hard_timeout: Duration::from_millis(self.hard_timeout_millis),
                timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            },
            saga_input: self.saga_input.to_vec(),
            compensation_data: self.compensation_data.to_vec(),
            accepted_at_millis: self.accepted_at_millis,
            deadline_at_millis: self.deadline_at_millis,
            hard_deadline_at_millis: self.hard_deadline_at_millis,
        }
    }
}

#[derive(Clone, Copy)]
struct PendingStepRef<'a> {
    context: &'a SagaContext,
    participant_id: &'a str,
    execution_id: &'a crate::StepExecutionId,
    idle_timeout_millis: u64,
    hard_timeout_millis: u64,
    timeout_outcome: &'a AcceptedStepTimeoutOutcome,
    saga_input: &'a [u8],
    compensation_data: &'a [u8],
    accepted_at_millis: u64,
    deadline_at_millis: u64,
    hard_deadline_at_millis: u64,
}

impl<'a> PendingStepRef<'a> {
    fn materialize(self) -> AcceptedWorkflowStep {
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

#[derive(Clone, Copy)]
struct CompRequestRef<'a> {
    context: &'a SagaContext,
    failed_step: &'a str,
    reason: &'a str,
    failure: &'a crate::SagaFailureDetails,
    steps_to_compensate: &'a [Box<str>],
    requested_at_millis: u64,
}

impl<'a> CompRequestRef<'a> {
    fn materialize(self) -> SagaChoreographyEvent {
        let mut req_ctx = self.context.clone();
        req_ctx.event_timestamp_millis = self.requested_at_millis;
        SagaChoreographyEvent::CompensationRequested {
            context: req_ctx,
            failed_step: self.failed_step.into(),
            reason: self.reason.into(),
            failure: self.failure.clone(),
            steps_to_compensate: self.steps_to_compensate.to_vec(),
        }
    }

    fn targets_step(self, step_name: &str) -> bool {
        self.steps_to_compensate
            .first()
            .is_some_and(|head| head.as_ref() == step_name)
    }
}

/// Single-pass journal snapshot replacing separate scans for accepted steps,
/// accepted compensations, compensation requests, rejection proofs, undo acks,
/// reconciliation evidence, and progress uncertainty.
///
/// Borrows payload slices from the underlying journal entries so intermediate
/// entries never clone `Vec<u8>` buffers; values are materialized only for the
/// surviving state returned by `scan`.
pub(super) struct RunSnapshot<'a> {
    pub(super) panic_quarantine_reason: Option<&'a str>,
    pub(super) latest_quarantine_reason: Option<&'a str>,
    pub(super) has_quarantined: bool,
    pub(super) latest_reconciliation: Option<(&'a SagaContext, &'a str)>,
    pub(super) has_reconciliation: bool,
    pub(super) accepted_comp: AcceptedCompensationScan<'a>,
    pub(super) accepted_step: Option<AcceptedWorkflowStep>,
    pub(super) accepted_step_failure_req_comp: Option<(&'a str, u64)>,
    pub(super) plain_step_failure: Option<(&'a str, bool, u64)>,
    pub(super) rejected_accepted_step: Option<(AcceptedWorkflowStep, &'a str, u64)>,
    latest_comp_request_ref: Option<CompRequestRef<'a>>,
    unstarted_comp_request_ref: Option<CompRequestRef<'a>>,
    pub(super) completed_effect_at_request: Option<(&'a [u8], &'a [u8], u64)>,
    pub(super) rejected_without_effect: bool,
    pub(super) intent_open: bool,
    pub(super) result_unconfirmed: bool,
    pub(super) undo_open: bool,
    pub(super) undo_requested: bool,
    pub(super) confirmed: Option<&'a ParticipantForwardOutcome>,
    pub(super) last_context: Option<(&'a SagaContext, Option<&'a str>)>,
    pub(super) undo_ack_request: Option<&'a SagaContext>,
    pub(super) undo_ack_started: bool,
    pub(super) undo_ack_completed: bool,
    pub(super) undo_ack_invalidated: bool,
    pub(super) last_event_terminal_no_action: bool,
}

impl<'a> RunSnapshot<'a> {
    fn record_context(&mut self, context: &'a SagaContext, participant_id: Option<&'a str>) {
        let prev_pid = self.last_context.and_then(|(_, pid)| pid);
        self.last_context = Some((context, participant_id.or(prev_pid)));
    }

    pub(super) fn latest_comp_request(&self) -> Option<SagaChoreographyEvent> {
        self.latest_comp_request_ref
            .map(CompRequestRef::materialize)
    }

    pub(super) fn unstarted_comp_request_ctx(&self) -> Option<&'a SagaContext> {
        self.unstarted_comp_request_ref.map(|r| r.context)
    }

    pub(super) fn unstarted_comp_request_targets_step(&self, step_name: &str) -> bool {
        self.unstarted_comp_request_ref
            .is_some_and(|r| r.targets_step(step_name))
    }

    pub(super) fn unstarted_comp_request_event(&self) -> Option<SagaChoreographyEvent> {
        self.unstarted_comp_request_ref
            .map(CompRequestRef::materialize)
    }

    pub(super) fn scan(
        entries: impl IntoIterator<Item = &'a JournalEntry>,
        identity: Option<(&'a str, u64)>,
        target_step: Option<&str>,
    ) -> Self {
        let mut snap = Self {
            panic_quarantine_reason: None,
            latest_quarantine_reason: None,
            has_quarantined: false,
            latest_reconciliation: None,
            has_reconciliation: false,
            accepted_comp: AcceptedCompensationScan::None,
            accepted_step: None,
            accepted_step_failure_req_comp: None,
            plain_step_failure: None,
            rejected_accepted_step: None,
            latest_comp_request_ref: None,
            unstarted_comp_request_ref: None,
            completed_effect_at_request: None,
            rejected_without_effect: false,
            intent_open: false,
            result_unconfirmed: false,
            undo_open: false,
            undo_requested: false,
            confirmed: None,
            last_context: None,
            undo_ack_request: None,
            undo_ack_started: false,
            undo_ack_completed: false,
            undo_ack_invalidated: false,
            last_event_terminal_no_action: false,
        };

        let mut step_pending: Option<PendingStepRef<'a>> = None;
        let mut comp_pending: Option<PendingCompRef<'a>> = None;
        let mut comp_scan_final: Option<AcceptedCompensationScan<'a>> = None;
        let mut completed_effect: Option<(&'a [u8], &'a [u8], u64)> = None;
        let mut rej_accepted = false;
        let mut rej_dirty = false;
        let mut rej_poisoned = false;
        let mut rej_step_pending: Option<PendingStepRef<'a>> = None;
        let mut rej_step_final: Option<(PendingStepRef<'a>, &'a str, u64)> = None;
        let mut rej_step_dirty = false;

        for entry in entries {
            snap.last_event_terminal_no_action = matches!(
                entry.event,
                ParticipantEvent::CompensationCompleted { .. }
                    | ParticipantEvent::StepExecutionFailed {
                        requires_compensation: false,
                        ..
                    }
            );
            match &entry.event {
                ParticipantEvent::AcceptedDeadlineRenewed {
                    context,
                    execution_id,
                    is_compensation,
                    deadline_at_millis,
                    ..
                } => {
                    snap.record_context(context, None);
                    if *is_compensation {
                        if let Some(pending) = comp_pending.as_mut()
                            && same_run_context(pending.context, context)
                            && pending.execution_id == execution_id
                        {
                            pending.deadline_at_millis = pending
                                .deadline_at_millis
                                .max((*deadline_at_millis).min(pending.hard_deadline_at_millis));
                        }
                    } else if let Some(pending) = step_pending.as_mut()
                        && same_run_context(pending.context, context)
                        && pending.execution_id == execution_id
                    {
                        pending.deadline_at_millis = pending
                            .deadline_at_millis
                            .max((*deadline_at_millis).min(pending.hard_deadline_at_millis));
                    }
                }
                ParticipantEvent::StepExecutionStarted { .. } => {
                    snap.intent_open = true;
                    snap.result_unconfirmed = false;
                    snap.confirmed = None;
                    snap.plain_step_failure = None;
                    completed_effect = None;
                    snap.rejected_without_effect = false;
                    rej_step_final = None;
                    if snap.undo_ack_completed {
                        snap.undo_ack_invalidated = true;
                    }
                }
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
                    snap.record_context(context, Some(participant_id.as_ref()));
                    let accepted = PendingStepRef {
                        context,
                        participant_id: participant_id.as_ref(),
                        execution_id,
                        idle_timeout_millis: *idle_timeout_millis,
                        hard_timeout_millis: *hard_timeout_millis,
                        timeout_outcome,
                        saga_input: saga_input.as_slice(),
                        compensation_data: compensation_data.as_slice(),
                        accepted_at_millis: *accepted_at_millis,
                        deadline_at_millis: *deadline_at_millis,
                        hard_deadline_at_millis: *hard_deadline_at_millis,
                    };
                    snap.intent_open = false;
                    snap.accepted_step_failure_req_comp = None;
                    snap.plain_step_failure = None;
                    step_pending = Some(accepted);
                    rej_step_pending = Some(accepted);
                    rej_step_final = None;
                    rej_step_dirty = false;
                    if let Some(run) = identity {
                        if context.saga_type.as_ref() != run.0
                            || context.saga_started_at_millis != run.1
                        {
                            rej_poisoned = true;
                        } else {
                            snap.rejected_without_effect = false;
                            rej_accepted = true;
                        }
                    }
                }
                ParticipantEvent::StepExecutionCompleted {
                    output,
                    compensation_data,
                    completed_at_millis,
                } => {
                    snap.intent_open = false;
                    snap.result_unconfirmed = true;
                    snap.confirmed = None;
                    step_pending = None;
                    snap.accepted_step_failure_req_comp = None;
                    snap.plain_step_failure = None;
                    completed_effect = Some((
                        output.as_slice(),
                        compensation_data.as_slice(),
                        *completed_at_millis,
                    ));
                    snap.rejected_without_effect = false;
                    rej_dirty = true;
                    rej_step_pending = None;
                    rej_step_final = None;
                    rej_step_dirty = true;
                    if snap.undo_ack_completed {
                        snap.undo_ack_invalidated = true;
                    }
                }
                ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome } => {
                    snap.record_context(&outcome.context, None);
                    snap.intent_open = false;
                    snap.result_unconfirmed = false;
                    snap.confirmed = Some(outcome);
                    step_pending = None;
                    snap.accepted_step_failure_req_comp = None;
                    snap.plain_step_failure = None;
                    completed_effect = Some((
                        outcome.output.as_slice(),
                        outcome.compensation_data.as_slice(),
                        outcome.recorded_at_millis,
                    ));
                    snap.rejected_without_effect = false;
                    rej_dirty = true;
                    rej_step_pending = None;
                    rej_step_final = None;
                    rej_step_dirty = true;
                    if snap.undo_ack_completed {
                        snap.undo_ack_invalidated = true;
                    }
                }
                ParticipantEvent::StepExecutionFailed {
                    error,
                    requires_compensation,
                    failed_at_millis,
                } => {
                    snap.intent_open = false;
                    let is_plain_failure = step_pending.is_none() && rej_step_pending.is_none();
                    if is_plain_failure {
                        snap.plain_step_failure =
                            Some((error.as_ref(), *requires_compensation, *failed_at_millis));
                    }
                    if *requires_compensation {
                        snap.accepted_step_failure_req_comp =
                            Some((error.as_ref(), *failed_at_millis));
                        snap.rejected_without_effect = false;
                        rej_dirty = true;
                        rej_step_pending = None;
                        rej_step_final = None;
                        rej_step_dirty = true;
                    } else {
                        step_pending = None;
                        snap.accepted_step_failure_req_comp = None;
                        if rej_accepted && !rej_dirty && !rej_poisoned {
                            snap.rejected_without_effect = true;
                        }
                        rej_accepted = false;
                        if !rej_step_dirty && let Some(acc) = rej_step_pending.take() {
                            rej_step_final = Some((acc, error.as_ref(), *failed_at_millis));
                        }
                    }
                }
                ParticipantEvent::CompensationRequestRecorded {
                    context,
                    failed_step,
                    reason,
                    failure,
                    steps_to_compensate,
                    requested_at_millis,
                } => {
                    snap.record_context(context, None);
                    snap.undo_requested = true;
                    snap.plain_step_failure = None;
                    comp_pending = None;
                    comp_scan_final = None;
                    let req = CompRequestRef {
                        context,
                        failed_step: failed_step.as_ref(),
                        reason: reason.as_ref(),
                        failure,
                        steps_to_compensate: steps_to_compensate.as_slice(),
                        requested_at_millis: *requested_at_millis,
                    };
                    snap.latest_comp_request_ref = Some(req);
                    snap.unstarted_comp_request_ref = Some(req);
                    snap.completed_effect_at_request = completed_effect;
                    if let Some(step) = target_step
                        && req.targets_step(step)
                    {
                        snap.undo_ack_request = Some(context);
                        snap.undo_ack_started = false;
                        snap.undo_ack_completed = false;
                    }
                }
                ParticipantEvent::CompensationStarted { .. } => {
                    snap.undo_requested = true;
                    snap.undo_open = true;
                    snap.confirmed = None;
                    snap.plain_step_failure = None;
                    snap.unstarted_comp_request_ref = None;
                    snap.completed_effect_at_request = None;
                    step_pending = None;
                    snap.accepted_step_failure_req_comp = None;
                    rej_poisoned = true;
                    rej_step_pending = None;
                    rej_step_final = None;
                    rej_step_dirty = true;
                    if snap.undo_ack_request.is_some() {
                        snap.undo_ack_started = true;
                        snap.undo_ack_completed = false;
                    }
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
                    snap.record_context(context, Some(participant_id.as_ref()));
                    snap.undo_requested = true;
                    snap.undo_open = true;
                    snap.confirmed = None;
                    snap.plain_step_failure = None;
                    snap.unstarted_comp_request_ref = None;
                    snap.completed_effect_at_request = None;
                    rej_poisoned = true;
                    rej_step_pending = None;
                    rej_step_final = None;
                    rej_step_dirty = true;
                    snap.undo_ack_invalidated = true;
                    step_pending = None;
                    snap.accepted_step_failure_req_comp = None;
                    comp_pending = Some(PendingCompRef {
                        context,
                        participant_id: participant_id.as_ref(),
                        execution_id,
                        saga_input: saga_input.as_slice(),
                        compensation_data: compensation_data.as_slice(),
                        idle_timeout_millis: *idle_timeout_millis,
                        hard_timeout_millis: *hard_timeout_millis,
                        accepted_at_millis: *accepted_at_millis,
                        deadline_at_millis: *deadline_at_millis,
                        hard_deadline_at_millis: *hard_deadline_at_millis,
                    });
                    comp_scan_final = None;
                }
                ParticipantEvent::CompensationCompleted {
                    completed_at_millis,
                } => {
                    snap.undo_requested = true;
                    snap.undo_open = false;
                    snap.intent_open = false;
                    snap.result_unconfirmed = false;
                    snap.confirmed = None;
                    snap.plain_step_failure = None;
                    snap.unstarted_comp_request_ref = None;
                    snap.completed_effect_at_request = None;
                    step_pending = None;
                    snap.accepted_step_failure_req_comp = None;
                    rej_dirty = true;
                    rej_step_pending = None;
                    rej_step_final = None;
                    rej_step_dirty = true;
                    if snap.undo_ack_started || (!rej_poisoned && snap.rejected_without_effect) {
                        snap.undo_ack_completed = true;
                    }
                    comp_scan_final =
                        comp_pending
                            .take()
                            .map(|accepted| AcceptedCompensationScan::Completed {
                                accepted: accepted.materialize(),
                                completed_at_millis: *completed_at_millis,
                            });
                }
                ParticipantEvent::CompensationFailed {
                    error,
                    is_ambiguous,
                    failed_at_millis,
                } => {
                    snap.undo_requested = true;
                    snap.undo_open = true;
                    snap.confirmed = None;
                    snap.plain_step_failure = None;
                    snap.unstarted_comp_request_ref = None;
                    snap.completed_effect_at_request = None;
                    step_pending = None;
                    snap.accepted_step_failure_req_comp = None;
                    rej_poisoned = true;
                    rej_step_pending = None;
                    rej_step_final = None;
                    rej_step_dirty = true;
                    snap.undo_ack_invalidated = true;
                    comp_scan_final =
                        comp_pending
                            .take()
                            .map(|accepted| AcceptedCompensationScan::Failed {
                                accepted: accepted.materialize(),
                                error: error.as_ref(),
                                is_ambiguous: *is_ambiguous,
                                failed_at_millis: *failed_at_millis,
                            });
                }
                ParticipantEvent::Quarantined {
                    reason,
                    quarantined_at_millis,
                } => {
                    snap.has_quarantined = true;
                    snap.latest_quarantine_reason = Some(reason.as_ref());
                    if is_panic_quarantine_reason(reason.as_ref()) {
                        snap.panic_quarantine_reason = Some(reason.as_ref());
                    }
                    snap.confirmed = None;
                    snap.plain_step_failure = None;
                    snap.unstarted_comp_request_ref = None;
                    snap.completed_effect_at_request = None;
                    step_pending = None;
                    snap.accepted_step_failure_req_comp = None;
                    rej_poisoned = true;
                    rej_step_pending = None;
                    rej_step_final = None;
                    rej_step_dirty = true;
                    snap.undo_ack_invalidated = true;
                    comp_scan_final =
                        comp_pending
                            .take()
                            .map(|accepted| AcceptedCompensationScan::Failed {
                                accepted: accepted.materialize(),
                                error: reason.as_ref(),
                                is_ambiguous: true,
                                failed_at_millis: *quarantined_at_millis,
                            });
                }
                ParticipantEvent::ParticipantReconciliationEvidence {
                    context, reason, ..
                }
                | ParticipantEvent::ParticipantEffectReconciliationEvidence {
                    context,
                    reason,
                    ..
                } => {
                    snap.record_context(context, None);
                    snap.has_reconciliation = true;
                    snap.latest_reconciliation = Some((context, reason.as_ref()));
                    snap.plain_step_failure = None;
                    snap.unstarted_comp_request_ref = None;
                    snap.completed_effect_at_request = None;
                    step_pending = None;
                    snap.accepted_step_failure_req_comp = None;
                    comp_pending = None;
                    comp_scan_final = None;
                    rej_poisoned = true;
                    rej_step_pending = None;
                    rej_step_final = None;
                    rej_step_dirty = true;
                    snap.undo_ack_invalidated = true;
                }
                ParticipantEvent::ParticipantTerminalRecorded { outcome, .. } => {
                    if *outcome == ParticipantTerminalKind::Quarantined {
                        snap.has_quarantined = true;
                    }
                    rej_poisoned = true;
                    snap.undo_ack_invalidated = true;
                }
                ParticipantEvent::ParticipantDependencyCompletedRecorded { context, .. } => {
                    snap.record_context(context, None);
                }
                ParticipantEvent::ParticipantRunRecorded { .. }
                | ParticipantEvent::StepTriggered { .. } => {}
            }
        }

        snap.accepted_step = step_pending.map(PendingStepRef::materialize);
        snap.rejected_accepted_step =
            rej_step_final.map(|(acc, err, ts)| (acc.materialize(), err, ts));
        if let Some(pending) = comp_pending {
            snap.accepted_comp = AcceptedCompensationScan::Pending(pending.materialize());
        } else if let Some(finalized) = comp_scan_final {
            snap.accepted_comp = finalized;
        }
        if rej_poisoned {
            snap.rejected_without_effect = false;
        }
        snap
    }

    pub(super) fn uncertainty(&self) -> Option<&'static str> {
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

    pub(super) fn confirmed_clean(&self) -> Option<&'a ParticipantForwardOutcome> {
        if self.uncertainty().is_some() || self.undo_requested {
            return None;
        }
        self.confirmed
    }

    pub(super) fn proven_undo_ack(
        &self,
        identity: Option<(&str, u64)>,
        saga_type: &str,
        step_name: &str,
    ) -> Option<SagaChoreographyEvent> {
        let (run_type, run_started) = identity?;
        if self.undo_ack_invalidated || !self.undo_ack_completed {
            return None;
        }
        let request = self.undo_ack_request?;
        (request.saga_type.as_ref() == saga_type
            && request.saga_type.as_ref() == run_type
            && request.saga_started_at_millis == run_started)
            .then(|| SagaChoreographyEvent::CompensationCompleted {
                context: request.next_step_unchecked(step_name),
            })
    }
}

#[cfg(test)]
pub(super) fn recover_accepted_workflow_step_from_entries(
    entries: &[JournalEntry],
) -> Option<AcceptedWorkflowStep> {
    RunSnapshot::scan(entries, None, None).accepted_step
}

#[cfg(test)]
pub(super) fn scan_accepted_compensation_from_entries(
    entries: &[JournalEntry],
) -> AcceptedCompensationScan<'_> {
    RunSnapshot::scan(entries, None, None).accepted_comp
}

/// True only for durable, exact-run evidence that the forward step was
/// definitively rejected with no effect and nothing since could make an undo or a
/// reconciliation necessary. Missing evidence is never rejection.
pub(crate) fn no_effect_rejection_proven_borrowed(
    evidence: &crate::state_ext::BorrowedRunEvidence<'_>,
) -> bool {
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

#[allow(dead_code)]
pub(crate) fn no_effect_rejection_proven(evidence: &crate::state::ParticipantRunEvidence) -> bool {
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

/// Classifies the latest run in `entries` at `now_ms` into a startup recovery decision.
#[must_use]
pub fn classify_recovery(entries: &[JournalEntry], now_ms: u64) -> RecoveryDecision {
    if entries.is_empty() {
        return RecoveryDecision::TerminalNoAction;
    }
    let analysis = crate::state_ext::analyze_entries(entries, None);
    let run = current_run(entries);
    let snap = RunSnapshot::scan(run.entries.iter().copied(), run.identity, None);
    let older_quarantined = run.identity.and_then(|(saga_type, _)| {
        older_quarantined_run_from_analysis(&analysis, saga_type, run.identity)
    });
    if snap.panic_quarantine_reason.is_some()
        || run.terminal == Some(ParticipantTerminalKind::Quarantined)
        || snap.has_quarantined
        || snap.has_reconciliation
        || older_quarantined.is_some()
    {
        return RecoveryDecision::ReplayPanicQuarantine;
    }
    if matches!(
        run.terminal,
        Some(ParticipantTerminalKind::Completed | ParticipantTerminalKind::Failed)
    ) || (snap.last_event_terminal_no_action && snap.uncertainty().is_none())
    {
        return RecoveryDecision::TerminalNoAction;
    }
    if let AcceptedCompensationScan::Pending(accepted) = &snap.accepted_comp {
        return if now_ms <= accepted.deadline_at_millis
            && now_ms <= accepted.hard_deadline_at_millis
        {
            RecoveryDecision::Continue
        } else {
            RecoveryDecision::QuarantineStale
        };
    }
    if let Some(accepted) = &snap.accepted_step {
        if snap.uncertainty().is_some() {
            return RecoveryDecision::QuarantineStale;
        }
        if snap.unstarted_comp_request_targets_step(&accepted.context.step_name) {
            return if !accepted.compensation_data.is_empty() {
                RecoveryDecision::Continue
            } else {
                RecoveryDecision::QuarantineStale
            };
        }
        if snap.accepted_step_failure_req_comp.is_some() {
            return RecoveryDecision::Continue;
        }
        return if now_ms <= accepted.deadline_at_millis
            && now_ms <= accepted.hard_deadline_at_millis
        {
            RecoveryDecision::Continue
        } else {
            RecoveryDecision::QuarantineStale
        };
    }
    if snap.uncertainty().is_some() {
        RecoveryDecision::QuarantineStale
    } else {
        RecoveryDecision::Continue
    }
}

fn hydrate_run_fence<S: ParticipantStore>(
    support: &mut SagaParticipantSupport<S>,
    saga_type: &str,
    saga_id: SagaId,
    started_at_millis: u64,
    terminal: Option<ParticipantTerminalKind>,
) {
    support
        .ensure_run_state(saga_type, saga_id)
        .run_started_at_millis = Some(started_at_millis);
    if let Some(outcome) = terminal {
        support.latch_terminal_scope(
            saga_type,
            saga_id,
            outcome == ParticipantTerminalKind::Quarantined,
        );
        if outcome == ParticipantTerminalKind::Completed
            && let Some(run) = support.run_state_mut(saga_type, saga_id)
            && !run.quarantined
        {
            run.terminal_completed = true;
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn hydrate_recovered_run<S: ParticipantStore>(
    support: &mut SagaParticipantSupport<S>,
    saga_id: SagaId,
    all_entries: &[JournalEntry],
    run: &CurrentRun<'_>,
    snap: &RunSnapshot<'_>,
    older_quarantined: Option<(u64, &str)>,
    step_name: &str,
    saga_type: &str,
    now_millis: u64,
) -> Result<(), RecoveryCollectionError> {
    if let Some((run_type, run_started)) = run.identity
        && run_type == saga_type
    {
        let effective_terminal =
            if older_quarantined.is_some() || snap.has_reconciliation || snap.has_quarantined {
                Some(ParticipantTerminalKind::Quarantined)
            } else {
                run.terminal
            };
        hydrate_run_fence(support, saga_type, saga_id, run_started, effective_terminal);
    }
    if let Some((_, old_reason)) = older_quarantined {
        support.apply_volatile_quarantine(
            saga_type,
            saga_id,
            old_reason,
            now_millis,
            run.identity
                .filter(|(t, _)| *t == saga_type)
                .map(|(_, s)| s),
            None,
        );
        return Ok(());
    }
    if run.terminal == Some(ParticipantTerminalKind::Quarantined) {
        support.latch_terminal_scope(saga_type, saga_id, true);
        return Ok(());
    }
    if snap.has_reconciliation || snap.has_quarantined {
        let reason = snap
            .panic_quarantine_reason
            .or(snap.latest_quarantine_reason)
            .or(snap.latest_reconciliation.map(|(_, r)| r))
            .unwrap_or("participant run requires reconciliation");
        support.apply_volatile_quarantine(
            saga_type,
            saga_id,
            reason,
            now_millis,
            run.identity
                .filter(|(t, _)| *t == saga_type)
                .map(|(_, s)| s),
            None,
        );
        return Ok(());
    }
    if run.terminal.is_some() {
        return Ok(());
    }
    if let Some((run_type, run_started)) = run.identity
        && run_type == saga_type
    {
        let seen: HashSet<Box<str>> = all_entries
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
            support
                .ensure_run_state(saga_type, saga_id)
                .dependency_completions = seen;
            support.track_orphan_candidate(saga_type, saga_id);
        }
    }
    if let Some(req_ctx) = snap.unstarted_comp_request_ctx()
        && !snap.result_unconfirmed
        && !snap.intent_open
        && req_ctx.saga_type.as_ref() == saga_type
        && snap.unstarted_comp_request_targets_step(step_name)
        && snap.accepted_step.is_none()
    {
        if snap.rejected_without_effect {
            return Ok(());
        }
        let Some((output, compensation_data, completed_at_millis)) =
            &snap.completed_effect_at_request
        else {
            return Err(RecoveryCollectionError::MissingCompensationState { saga_id });
        };
        if compensation_data.is_empty() {
            return Err(RecoveryCollectionError::MissingCompensationState { saga_id });
        }
        let mut context = req_ctx.clone();
        context.step_name = step_name.into();
        let state = executing_state_from_context(&context, "step_recovered", *completed_at_millis)
            .complete(
                output.to_vec(),
                compensation_data.to_vec(),
                *completed_at_millis,
            );
        support.ensure_run_state(saga_type, saga_id).state = Some(SagaStateEntry::Completed(state));
        support.track_completed_candidate(saga_type, saga_id);
    }
    if let AcceptedCompensationScan::Pending(accepted) = &snap.accepted_comp {
        if accepted.context.saga_type.as_ref() != saga_type
            || accepted.context.step_name.as_ref() != step_name
            || accepted.deadline_at_millis < now_millis
            || accepted.hard_deadline_at_millis < now_millis
        {
            let _ = support.clear_accepted_compensation(saga_type, saga_id);
            return Ok(());
        }
        let state = executing_state_from_context(
            &accepted.context,
            "compensation_accepted",
            accepted.accepted_at_millis,
        )
        .start_compensation(accepted.accepted_at_millis);
        support.ensure_run_state(saga_type, saga_id).state =
            Some(SagaStateEntry::Compensating(state));
        support.set_accepted_compensation(saga_type, saga_id, accepted.clone());
        return Ok(());
    }
    if let Some(accepted) = &snap.accepted_step {
        let expired = accepted.deadline_at_millis < now_millis
            || accepted.hard_deadline_at_millis < now_millis;
        let failed_requiring_compensation = snap.accepted_step_failure_req_comp.is_some();
        let unstarted_comp_for_step = snap.unstarted_comp_request_ctx().is_some_and(|req_ctx| {
            req_ctx.saga_type.as_ref() == saga_type
                && snap.unstarted_comp_request_targets_step(step_name)
        });
        let retain_expired_for_compensation = expired
            && !accepted.compensation_data.is_empty()
            && (failed_requiring_compensation
                || unstarted_comp_for_step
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
            let _ = support.clear_accepted_step(saga_type, saga_id);
            return Ok(());
        }
        let execution_id = accepted.execution_id.clone();
        let forward_execution_resolved = retain_expired_for_compensation
            || failed_requiring_compensation
            || unstarted_comp_for_step;
        let state = executing_state_from_context(
            &accepted.context,
            "step_accepted",
            accepted.accepted_at_millis,
        );
        let run_state = support.ensure_run_state(saga_type, saga_id);
        run_state.state = Some(SagaStateEntry::Executing(state));
        run_state.dependency_fired = true;
        if forward_execution_resolved {
            run_state.resolved_steps.insert(execution_id);
        }
        support.set_accepted_step(saga_type, saga_id, accepted.clone());
        return Ok(());
    }
    if let Some((accepted, _, _)) = &snap.rejected_accepted_step
        && accepted.context.saga_type.as_ref() == saga_type
        && accepted.context.step_name.as_ref() == step_name
    {
        let run_state = support.ensure_run_state(saga_type, saga_id);
        run_state.dependency_fired = true;
        run_state
            .resolved_steps
            .insert(accepted.execution_id.clone());
        support.track_orphan_candidate(saga_type, saga_id);
        return Ok(());
    }
    if let Some(outcome) = snap.confirmed_clean()
        && outcome.context.saga_type.as_ref() == saga_type
        && outcome.context.step_name.as_ref() == step_name
    {
        let at = outcome.recorded_at_millis;
        let state = executing_state_from_context(&outcome.context, "step_recovered", at).complete(
            outcome.output.clone(),
            outcome.compensation_data.clone(),
            at,
        );
        let run_state = support.ensure_run_state(saga_type, saga_id);
        run_state.state = Some(SagaStateEntry::Completed(state));
        run_state.dependency_fired = true;
        support.track_completed_candidate(saga_type, saga_id);
    }
    Ok(())
}

fn recorded_saga_type(entries: &[JournalEntry]) -> Option<&str> {
    entries.iter().rev().find_map(|entry| {
        entry
            .event
            .explicit_run_identity()
            .map(|(saga_type, _)| saga_type)
    })
}

fn infer_timeout_code(reason: &str) -> Option<Box<str>> {
    super::parse_accepted_step_timeout_reason(reason).map(|parsed| parsed.kind.into())
}

fn recovery_context_from_snapshot(
    snap: &RunSnapshot<'_>,
    saga_id: SagaId,
    step_name: &str,
    saga_type: &str,
    started_at: u64,
    now: u64,
) -> (SagaContext, Box<str>) {
    if let Some((stored, pid)) = snap.last_context {
        let mut ctx = stored.clone();
        ctx.step_name = step_name.into();
        ctx.event_timestamp_millis = now;
        let participant_id: Box<str> = pid.unwrap_or(step_name).into();
        (ctx, participant_id)
    } else {
        (
            SagaContext::from_parts_unchecked(
                saga_id,
                saga_type,
                step_name,
                saga_id.get(),
                saga_id.get(),
                saga_id.get(),
                0,
                0,
                [0; 32],
                started_at,
                now,
            ),
            step_name.into(),
        )
    }
}

/// Atomic single-pass startup recovery + volatile hydration for one `(step_name, saga_type)`.
///
/// Writes any expired `StepExecutionFailed(false)` before hydrating `support` so volatile
/// accepted state is never left populated for an expired rejected step, and does NOT consume
/// `PANIC_QUARANTINE_PUBLISH_KEY` (use [`recover_and_publish_participant_startup`] when
/// publishing directly to an attached bus).
pub fn recover_participant_startup_for_saga_type<S: ParticipantStore>(
    support: &mut SagaParticipantSupport<S>,
    step_name: &str,
    saga_type: &str,
) -> Result<Vec<SagaChoreographyEvent>, RecoveryCollectionError> {
    recover_participants_startup(support, &[(step_name, saga_type)])
}

/// Atomic single-pass startup recovery + volatile hydration for all registered participants
/// sharing one store, sampling `now` once and performing one unresolved-index scan.
///
/// Does NOT consume `PANIC_QUARANTINE_PUBLISH_KEY`; callers that publish directly to an
/// attached bus should use [`recover_and_publish_participant_startup`].
pub fn recover_participants_startup<S: ParticipantStore>(
    support: &mut SagaParticipantSupport<S>,
    registrations: &[(&str, &str)],
) -> Result<Vec<SagaChoreographyEvent>, RecoveryCollectionError> {
    let mut seen_types = HashSet::with_capacity(registrations.len());
    for &(_, saga_type) in registrations {
        if !seen_types.insert(saga_type) {
            return Err(RecoveryCollectionError::DuplicateRegistration {
                saga_type: saga_type.into(),
            });
        }
    }
    support.reconcile_cancelled_async();
    let ids = support
        .store
        .unresolved_saga_ids()
        .map_err(RecoveryCollectionError::ListSagas)?;
    let now = SagaContext::now_millis();
    let mut out = Vec::new();
    let mut first_error: Option<RecoveryCollectionError> = None;
    for saga_id in ids {
        for &(step_name, saga_type) in registrations {
            let mut entries = match support.store.read_for_saga_type(saga_type, saga_id) {
                Ok(entries) => entries,
                Err(source) => {
                    if first_error.is_none() {
                        first_error = Some(RecoveryCollectionError::ReadSaga { saga_id, source });
                    }
                    continue;
                }
            };
            if entries.is_empty() {
                continue;
            }
            let recorded_type = recorded_saga_type(&entries);
            let initial_analysis = crate::state_ext::analyze_entries(&entries, None);
            if recorded_type.is_none() || initial_analysis.has_legacy {
                let err = unidentified_run_error(saga_id, "startup history");
                tracing::error!(
                    target: "core::saga",
                    event = "recovery_saga_isolated_error",
                    saga_id = saga_id.get(),
                    saga_type,
                    error = %err
                );
                if first_error.is_none() {
                    first_error = Some(err);
                }
                continue;
            }
            let wrote_events = {
                let run = current_run(&entries);
                let older_quarantined =
                    older_quarantined_run_from_analysis(&initial_analysis, saga_type, run.identity);
                let snap =
                    RunSnapshot::scan(run.entries.iter().copied(), run.identity, Some(step_name));
                let (recovered, wrote_events) = match collect_recovered_run(
                    &support.store,
                    &entries,
                    saga_id,
                    recorded_type,
                    &run,
                    &snap,
                    older_quarantined,
                    step_name,
                    saga_type,
                    now,
                ) {
                    Ok(res) => res,
                    Err(err) => {
                        if first_error.is_none() {
                            first_error = Some(err);
                        }
                        continue;
                    }
                };
                out.extend(recovered);
                if wrote_events.is_empty() {
                    match hydrate_recovered_run(
                        support,
                        saga_id,
                        &entries,
                        &run,
                        &snap,
                        older_quarantined,
                        step_name,
                        saga_type,
                        now,
                    ) {
                        Ok(()) | Err(RecoveryCollectionError::MissingCompensationState { .. }) => {}
                        Err(err) => {
                            if first_error.is_none() {
                                first_error = Some(err);
                            }
                            continue;
                        }
                    }
                }
                wrote_events
            };
            if !wrote_events.is_empty() {
                entries.extend(wrote_events);
                let post_analysis = crate::state_ext::analyze_entries(&entries, None);
                let run = current_run(&entries);
                let older_quarantined =
                    older_quarantined_run_from_analysis(&post_analysis, saga_type, run.identity);
                let snap =
                    RunSnapshot::scan(run.entries.iter().copied(), run.identity, Some(step_name));
                match hydrate_recovered_run(
                    support,
                    saga_id,
                    &entries,
                    &run,
                    &snap,
                    older_quarantined,
                    step_name,
                    saga_type,
                    now,
                ) {
                    Ok(()) | Err(RecoveryCollectionError::MissingCompensationState { .. }) => {}
                    Err(err) => {
                        if first_error.is_none() {
                            first_error = Some(err);
                        }
                    }
                }
            }
        }
    }
    support.prune_orphan_run_markers();
    if let Some(err) = first_error {
        return Err(err);
    }
    Ok(out)
}

/// Marks a recovered `SagaQuarantined` event as delivered so subsequent restarts
/// do not replay it.
///
/// Only marks `PANIC_QUARANTINE_PUBLISH_KEY` when `delivered > 0`; returns
/// `Ok(false)` when `delivered == 0`.
pub fn mark_recovered_quarantine_published<S: ParticipantStore>(
    support: &mut SagaParticipantSupport<S>,
    context: &SagaContext,
    delivered: u32,
) -> Result<bool, JournalError> {
    if delivered == 0 {
        return Ok(false);
    }
    support
        .store
        .mark_processed_for_run(context, PANIC_QUARANTINE_PUBLISH_KEY)?;
    Ok(true)
}

/// Publishes previously collected startup recovery events to `bus` through the
/// authenticated recovery publication path, consuming `PANIC_QUARANTINE_PUBLISH_KEY`
/// only *after* delivery is confirmed (`stats.delivered > 0`).
///
/// Use this when separating [`recover_participants_startup`] (before actor spawn/bind)
/// from publication (after binding and before resolver activation). Publication
/// continues across all recovered events even if one event fails strictly, returning
/// the first failure after attempting the remaining events.
pub fn publish_recovered_participant_events<S: ParticipantStore>(
    support: &mut SagaParticipantSupport<S>,
    bus: &crate::SagaChoreographyBus,
    events: Vec<SagaChoreographyEvent>,
) -> Result<usize, RecoveryCollectionError> {
    let mut published = 0usize;
    let mut first_error: Option<RecoveryCollectionError> = None;
    let mut events_iter = events.into_iter().peekable();
    while let Some(event) = events_iter.next() {
        let is_quarantine = matches!(event, SagaChoreographyEvent::SagaQuarantined { .. });
        let ctx = event.context().clone();
        let fanout_participants =
            if matches!(event, SagaChoreographyEvent::CompensationRequested { .. }) {
                let paired_with_followup = events_iter.peek().is_some_and(|next| {
                    matches!(
                        next,
                        SagaChoreographyEvent::CompensationAccepted { .. }
                            | SagaChoreographyEvent::CompensationCompleted { .. }
                            | SagaChoreographyEvent::CompensationFailed { .. }
                    ) && next.context().saga_type == ctx.saga_type
                        && next.context().saga_id == ctx.saga_id
                        && next.context().saga_started_at_millis == ctx.saga_started_at_millis
                });
                !paired_with_followup
            } else {
                false
            };
        if is_quarantine {
            match support
                .store
                .is_processed_for_run(&ctx, PANIC_QUARANTINE_PUBLISH_KEY)
            {
                Ok(true) => continue,
                Ok(false) => {}
                Err(source) => {
                    if first_error.is_none() {
                        first_error = Some(RecoveryCollectionError::MarkDedupe {
                            saga_id: ctx.saga_id,
                            source,
                        });
                    }
                    continue;
                }
            }
        }
        match bus.publish_participant_recovery_with_fanout(event, fanout_participants) {
            Ok(stats) => {
                if is_quarantine {
                    if stats.delivered > 0 {
                        if let Err(source) = support
                            .store
                            .mark_processed_for_run(&ctx, PANIC_QUARANTINE_PUBLISH_KEY)
                            && first_error.is_none()
                        {
                            first_error = Some(RecoveryCollectionError::MarkDedupe {
                                saga_id: ctx.saga_id,
                                source,
                            });
                        }
                        published = published.saturating_add(1);
                    }
                } else {
                    published = published.saturating_add(1);
                }
            }
            Err(error) => {
                tracing::error!(
                    target: "core::saga",
                    event = "recovery_event_publish_failed",
                    saga_id = ctx.saga_id.get(),
                    error = ?error
                );
                if first_error.is_none() {
                    first_error = Some(RecoveryCollectionError::PublishRecovery {
                        saga_id: ctx.saga_id,
                        source: error,
                    });
                }
            }
        }
    }
    if let Some(err) = first_error {
        return Err(err);
    }
    Ok(published)
}

/// Recovers all registered participants, hydrates volatile state, and strictly publishes
/// recovered events to the attached bus through the authenticated recovery path,
/// consuming `PANIC_QUARANTINE_PUBLISH_KEY` only *after* delivery is confirmed
/// (`stats.delivered > 0`).
///
/// Publication continues across all recovered events even if one event fails strictly,
/// returning the first failure after attempting the remaining events.
pub fn recover_and_publish_participant_startup<S: ParticipantStore>(
    support: &mut SagaParticipantSupport<S>,
    registrations: &[(&str, &str)],
) -> Result<usize, RecoveryCollectionError> {
    let Some(bus) = support.bus.clone() else {
        return Err(RecoveryCollectionError::BusNotAttached);
    };
    let events = recover_participants_startup(support, registrations)?;
    publish_recovered_participant_events(support, &bus, events)
}

#[allow(clippy::too_many_arguments)]
fn emit_or_persist_quarantine<S: ParticipantStore>(
    journal: &S,
    existing_entries: &[JournalEntry],
    out: &mut Vec<SagaChoreographyEvent>,
    context: &SagaContext,
    reason: &str,
    step: &str,
    participant_id: Box<str>,
    at_millis: u64,
    already_persisted: bool,
) -> Result<Vec<JournalEntry>, RecoveryCollectionError> {
    let wrote_entries = if already_persisted {
        Vec::new()
    } else {
        persist_recovery_quarantine(journal, existing_entries, context, reason, at_millis)?
    };
    if should_replay_quarantine(journal, context)? {
        let mut event_ctx = context.clone();
        event_ctx.step_name = step.into();
        event_ctx.event_timestamp_millis = at_millis;
        out.push(SagaChoreographyEvent::SagaQuarantined {
            context: event_ctx,
            reason: reason.into(),
            step: step.into(),
            participant_id,
        });
    }
    Ok(wrote_entries)
}

fn should_replay_quarantine<S: ParticipantStore>(
    journal: &S,
    context: &SagaContext,
) -> Result<bool, RecoveryCollectionError> {
    journal
        .is_processed_for_run(context, PANIC_QUARANTINE_PUBLISH_KEY)
        .map(|processed| !processed)
        .map_err(|source| RecoveryCollectionError::ReadSaga {
            saga_id: context.saga_id,
            source,
        })
}

fn persist_recovery_quarantine<S: ParticipantStore>(
    journal: &S,
    existing_entries: &[JournalEntry],
    context: &SagaContext,
    reason: &str,
    at_millis: u64,
) -> Result<Vec<JournalEntry>, RecoveryCollectionError> {
    let analysis = crate::state_ext::analyze_entries(existing_entries, Some(context));
    let batch = crate::helpers::build_quarantine_batch_from_analysis(
        Some(&analysis),
        context,
        reason,
        at_millis,
        false,
        false,
    );
    if batch.is_empty() {
        return Ok(Vec::new());
    }
    let sequences = journal
        .append_batch_for_run(context, batch.clone())
        .map_err(|source| RecoveryCollectionError::PersistRecovery {
            saga_id: context.saga_id,
            source,
        })?;
    Ok(batch
        .into_iter()
        .zip(sequences)
        .map(|(event, sequence)| JournalEntry {
            sequence,
            recorded_at_millis: at_millis,
            event,
        })
        .collect())
}

#[allow(clippy::too_many_arguments)]
fn collect_recovered_run<S: ParticipantStore>(
    journal: &S,
    existing_entries: &[JournalEntry],
    saga_id: SagaId,
    recorded_type: Option<&str>,
    run: &CurrentRun<'_>,
    snap: &RunSnapshot<'_>,
    older_quarantined: Option<(u64, &str)>,
    step_name: &str,
    saga_type: &str,
    now: u64,
) -> Result<(Vec<SagaChoreographyEvent>, Vec<JournalEntry>), RecoveryCollectionError> {
    let mut out = Vec::new();
    match recorded_type {
        Some(recorded) if recorded != saga_type => return Ok((out, Vec::new())),
        None => return Ok((out, Vec::new())),
        Some(_) => {}
    }
    if matches!(
        run.terminal,
        Some(ParticipantTerminalKind::Completed | ParticipantTerminalKind::Failed)
    ) && older_quarantined.is_none()
        && !snap.has_quarantined
        && !snap.has_reconciliation
    {
        return Ok((out, Vec::new()));
    }
    if run.terminal == Some(ParticipantTerminalKind::Quarantined)
        || older_quarantined.is_some()
        || (run.terminal.is_some() && (snap.has_quarantined || snap.has_reconciliation))
    {
        let Some((_, started_at)) = run.identity else {
            return Err(unidentified_run_error(saga_id, "quarantine"));
        };
        let (run_ctx, participant_id) =
            recovery_context_from_snapshot(snap, saga_id, step_name, saga_type, started_at, now);
        if should_replay_quarantine(journal, &run_ctx)? {
            let reason = snap
                .panic_quarantine_reason
                .or(snap.latest_quarantine_reason)
                .or(snap.latest_reconciliation.map(|(_, r)| r))
                .or_else(|| {
                    run.terminal_reason
                        .filter(|_| run.terminal == Some(ParticipantTerminalKind::Quarantined))
                })
                .or(older_quarantined.map(|(_, r)| r))
                .unwrap_or("participant run is quarantined");
            out.push(SagaChoreographyEvent::SagaQuarantined {
                context: run_ctx,
                reason: reason.into(),
                step: step_name.into(),
                participant_id,
            });
        }
        return Ok((out, Vec::new()));
    }
    if let Some((context, reason)) = snap.latest_reconciliation
        && context.saga_type.as_ref() == saga_type
    {
        let mut ctx = context.clone();
        ctx.step_name = step_name.into();
        ctx.event_timestamp_millis = now;
        if should_replay_quarantine(journal, &ctx)? {
            let participant_id: Box<str> = snap
                .last_context
                .and_then(|(_, pid)| pid)
                .unwrap_or(step_name)
                .into();
            out.push(SagaChoreographyEvent::SagaQuarantined {
                context: ctx,
                reason: reason.into(),
                step: step_name.into(),
                participant_id,
            });
        }
        return Ok((out, Vec::new()));
    }
    match &snap.accepted_comp {
        AcceptedCompensationScan::Failed {
            accepted,
            error,
            is_ambiguous,
            failed_at_millis,
        } if accepted.context.saga_type.as_ref() == saga_type
            && accepted.context.step_name.as_ref() == step_name =>
        {
            if snap.has_quarantined {
                let (run_ctx, participant_id) = match run.identity {
                    Some((_, started_at)) => recovery_context_from_snapshot(
                        snap, saga_id, step_name, saga_type, started_at, now,
                    ),
                    None => (accepted.context.clone(), accepted.participant_id.clone()),
                };
                if should_replay_quarantine(journal, &run_ctx)? {
                    if let Some(request) = snap.latest_comp_request() {
                        out.push(request);
                        out.push(compensation_accepted_event(
                            accepted,
                            accepted.context.clone(),
                        ));
                    }
                    let reason = snap
                        .panic_quarantine_reason
                        .or(snap.latest_quarantine_reason)
                        .unwrap_or(error);
                    out.push(SagaChoreographyEvent::SagaQuarantined {
                        context: run_ctx,
                        reason: reason.into(),
                        step: step_name.into(),
                        participant_id,
                    });
                }
                return Ok((out, Vec::new()));
            }
            let Some(request) = snap.latest_comp_request() else {
                let wrote = emit_or_persist_quarantine(
                    journal,
                    existing_entries,
                    &mut out,
                    &accepted.context,
                    "failed accepted compensation recovery missing durable compensation request",
                    &accepted.context.step_name,
                    accepted.participant_id.clone(),
                    now,
                    snap.has_quarantined,
                )?;
                return Ok((out, wrote));
            };
            let mut context = accepted.context.clone();
            context.event_timestamp_millis = *failed_at_millis;
            out.push(request);
            out.push(SagaChoreographyEvent::CompensationFailed {
                context,
                participant_id: accepted.participant_id.clone(),
                error: (*error).into(),
                is_ambiguous: *is_ambiguous,
            });
            return Ok((out, Vec::new()));
        }
        AcceptedCompensationScan::Completed {
            accepted,
            completed_at_millis,
        } if accepted.context.saga_type.as_ref() == saga_type
            && accepted.context.step_name.as_ref() == step_name =>
        {
            let Some(request) = snap.latest_comp_request() else {
                let wrote = emit_or_persist_quarantine(
                    journal,
                    existing_entries,
                    &mut out,
                    &accepted.context,
                    "completed accepted compensation recovery missing durable compensation request",
                    &accepted.context.step_name,
                    accepted.participant_id.clone(),
                    now,
                    snap.has_quarantined,
                )?;
                return Ok((out, wrote));
            };
            let mut context = accepted.context.clone();
            context.event_timestamp_millis = *completed_at_millis;
            out.push(request);
            out.push(SagaChoreographyEvent::CompensationCompleted { context });
            return Ok((out, Vec::new()));
        }
        AcceptedCompensationScan::Pending(accepted)
            if accepted.context.saga_type.as_ref() == saga_type
                && accepted.context.step_name.as_ref() == step_name =>
        {
            let Some(request) = snap.latest_comp_request() else {
                let wrote = emit_or_persist_quarantine(
                    journal,
                    existing_entries,
                    &mut out,
                    &accepted.context,
                    "accepted compensation recovery missing durable compensation request",
                    &accepted.context.step_name,
                    accepted.participant_id.clone(),
                    now,
                    snap.has_quarantined,
                )?;
                return Ok((out, wrote));
            };
            out.push(request);
            out.push(compensation_accepted_event(
                accepted,
                accepted.context.clone(),
            ));
            let mut wrote_entries = Vec::new();
            if let Some(timeout_event) =
                startup_accepted_compensation_timeout_event(accepted.clone(), now)
            {
                if let SagaChoreographyEvent::SagaQuarantined {
                    context, reason, ..
                } = &timeout_event
                {
                    wrote_entries = emit_or_persist_quarantine(
                        journal,
                        existing_entries,
                        &mut out,
                        &accepted.context,
                        reason,
                        &accepted.context.step_name,
                        accepted.participant_id.clone(),
                        context.event_timestamp_millis,
                        false,
                    )?;
                } else {
                    out.push(timeout_event);
                }
            }
            return Ok((out, wrote_entries));
        }
        _ => {}
    }
    if let Some(ack) = snap.proven_undo_ack(run.identity, saga_type, step_name) {
        out.push(ack);
        return Ok((out, Vec::new()));
    }
    if let Some(req_ctx) = snap.unstarted_comp_request_ctx()
        && !snap.result_unconfirmed
        && !snap.intent_open
        && req_ctx.saga_type.as_ref() == saga_type
        && snap.unstarted_comp_request_targets_step(step_name)
    {
        let accepted_effect = snap
            .accepted_step
            .as_ref()
            .is_some_and(|accepted| !accepted.compensation_data.is_empty());
        let completed_effect = snap
            .completed_effect_at_request
            .as_ref()
            .is_some_and(|(_, compensation_data, _)| !compensation_data.is_empty());
        let no_effect_rejection = run.identity.is_some_and(|identity| {
            req_ctx.saga_type.as_ref() == identity.0
                && req_ctx.saga_started_at_millis == identity.1
                && snap.rejected_without_effect
        });
        if !accepted_effect && !completed_effect && !no_effect_rejection {
            let pid: Box<str> = snap
                .last_context
                .and_then(|(_, pid)| pid)
                .unwrap_or(step_name)
                .into();
            let wrote = emit_or_persist_quarantine(
                journal,
                existing_entries,
                &mut out,
                req_ctx,
                "unstarted compensation recovery missing durable compensation state",
                step_name,
                pid,
                now,
                snap.has_quarantined,
            )?;
            return Ok((out, wrote));
        }
        if let Some(request) = snap.unstarted_comp_request_event() {
            out.push(request);
        }
        return Ok((out, Vec::new()));
    }
    if let Some(accepted) = snap.accepted_step.as_ref()
        && accepted.context.saga_type.as_ref() == saga_type
        && accepted.context.step_name.as_ref() == step_name
    {
        if let Some((error, failed_at_millis)) = snap.accepted_step_failure_req_comp {
            out.push(step_accepted_event(
                accepted,
                accepted.context.clone(),
                false,
            ));
            out.push(startup_accepted_step_failure_event(
                accepted,
                None,
                error.into(),
                failed_at_millis,
            ));
            return Ok((out, Vec::new()));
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
                out.push(step_accepted_event(
                    accepted,
                    accepted.context.clone(),
                    false,
                ));
                out.push(startup_accepted_step_failure_event(
                    accepted,
                    error_code,
                    error,
                    context.event_timestamp_millis,
                ));
                return Ok((out, Vec::new()));
            }
            let mut wrote_entries = Vec::new();
            match &timeout_event {
                SagaChoreographyEvent::StepFailed {
                    context,
                    error,
                    requires_compensation: false,
                    ..
                } => {
                    let failed_event = ParticipantEvent::StepExecutionFailed {
                        error: error.clone(),
                        requires_compensation: false,
                        failed_at_millis: context.event_timestamp_millis,
                    };
                    let seq = journal
                        .append_for_run(&accepted.context, failed_event.clone())
                        .map_err(|source| RecoveryCollectionError::PersistRecovery {
                            saga_id,
                            source,
                        })?;
                    wrote_entries.push(JournalEntry {
                        sequence: seq,
                        recorded_at_millis: context.event_timestamp_millis,
                        event: failed_event,
                    });
                    out.push(timeout_event);
                }
                SagaChoreographyEvent::SagaQuarantined {
                    context, reason, ..
                } => {
                    wrote_entries = emit_or_persist_quarantine(
                        journal,
                        existing_entries,
                        &mut out,
                        &accepted.context,
                        reason,
                        &accepted.context.step_name,
                        accepted.participant_id.clone(),
                        context.event_timestamp_millis,
                        false,
                    )?;
                }
                _ => {
                    out.push(timeout_event);
                }
            }
            return Ok((out, wrote_entries));
        }
        out.push(step_accepted_event(
            accepted,
            accepted.context.clone(),
            true,
        ));
        return Ok((out, Vec::new()));
    }
    if let Some((accepted, error, failed_at_millis)) = snap.rejected_accepted_step.as_ref()
        && accepted.context.saga_type.as_ref() == saga_type
        && accepted.context.step_name.as_ref() == step_name
    {
        let mut context = accepted.context.clone();
        context.event_timestamp_millis = *failed_at_millis;
        out.push(SagaChoreographyEvent::StepFailed {
            context,
            participant_id: accepted.participant_id.clone(),
            error_code: infer_timeout_code(error),
            error: (*error).into(),
            requires_compensation: false,
        });
        return Ok((out, Vec::new()));
    }
    if let Some(outcome) = snap.confirmed_clean()
        && outcome.context.saga_type.as_ref() == saga_type
        && outcome.context.step_name.as_ref() == step_name
    {
        out.push(outcome.completion_event());
        return Ok((out, Vec::new()));
    }
    if let Some((error, requires_compensation, failed_at_millis)) = snap.plain_step_failure
        && !snap.undo_requested
        && snap.uncertainty().is_none()
    {
        let Some((_, started_at)) = run.identity else {
            return Err(unidentified_run_error(saga_id, "step failure"));
        };
        let (mut ctx, participant_id) =
            recovery_context_from_snapshot(snap, saga_id, step_name, saga_type, started_at, now);
        ctx.event_timestamp_millis = failed_at_millis;
        out.push(SagaChoreographyEvent::StepFailed {
            context: ctx,
            participant_id,
            error_code: None,
            error: error.into(),
            requires_compensation,
        });
        return Ok((out, Vec::new()));
    }
    if let Some(reason) = snap.panic_quarantine_reason {
        let Some((_, started_at)) = run.identity else {
            return Err(unidentified_run_error(saga_id, "panic quarantine"));
        };
        let (run_ctx, participant_id) =
            recovery_context_from_snapshot(snap, saga_id, step_name, saga_type, started_at, now);
        if should_replay_quarantine(journal, &run_ctx)? {
            out.push(SagaChoreographyEvent::SagaQuarantined {
                context: run_ctx,
                reason: reason.into(),
                step: step_name.into(),
                participant_id,
            });
        }
        return Ok((out, Vec::new()));
    }
    if let Some(reason) = snap.latest_quarantine_reason {
        let Some((_, started_at)) = run.identity else {
            return Err(unidentified_run_error(saga_id, "quarantine"));
        };
        let (run_ctx, participant_id) =
            recovery_context_from_snapshot(snap, saga_id, step_name, saga_type, started_at, now);
        if should_replay_quarantine(journal, &run_ctx)? {
            out.push(SagaChoreographyEvent::SagaQuarantined {
                context: run_ctx,
                reason: reason.into(),
                step: step_name.into(),
                participant_id,
            });
        }
        return Ok((out, Vec::new()));
    }
    if let Some(uncertainty) = snap.uncertainty() {
        let Some((_, started_at)) = run.identity else {
            return Err(unidentified_run_error(saga_id, "unresolved execution/undo"));
        };
        let (context, participant_id) =
            recovery_context_from_snapshot(snap, saga_id, step_name, saga_type, started_at, now);
        let wrote = emit_or_persist_quarantine(
            journal,
            existing_entries,
            &mut out,
            &context,
            uncertainty,
            step_name,
            participant_id,
            now,
            snap.has_quarantined,
        )?;
        return Ok((out, wrote));
    }
    Ok((out, Vec::new()))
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
