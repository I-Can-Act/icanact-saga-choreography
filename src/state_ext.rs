//! Extension trait for saga state management.
//!
//! This module provides the [`SagaStateExt`] trait, which supplies common
//! state-management methods for saga participants.
//!
//! Preferred integration: embed [`crate::SagaParticipantSupport`] in your actor
//! and implement [`crate::HasSagaParticipantSupport`]. This crate will then
//! provide `SagaStateExt` automatically.

use std::collections::HashSet;

use crate::events::EventRunScope;
use crate::{
    HasSagaParticipantSupport, JournalEntry, JournalError, ParticipantEvent,
    ParticipantForwardOutcome, ParticipantStore, ParticipantTerminalKind, SagaChoreographyEvent,
    SagaContext, SagaId,
};

/// Error returned by strict participant state store operations.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SagaStateStoreError {
    /// Underlying participant journal storage error.
    #[error("journal store: {0}")]
    Journal(#[from] JournalError),
}

/// Result of shared durable participant admission for one event's run identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParticipantAdmission {
    /// The event's run may be processed; its run record is durable.
    Admitted,
    /// The same run (id, type, start time) already has a durable terminal tombstone.
    TerminalReplay {
        /// Durable terminal outcome recorded for this run.
        outcome: ParticipantTerminalKind,
    },
    /// A strictly newer run for this saga id and workflow has already been recorded.
    StaleRun {
        /// Start timestamp in milliseconds of the newer recorded run.
        latest_started_at_millis: u64,
    },
    /// An unresolved run still owns this saga id and workflow; a new run cannot replace it.
    ActiveRunReuse {
        /// Start timestamp in milliseconds of the currently unresolved run.
        active_started_at_millis: u64,
    },
    /// Legacy execution evidence has no durable run identity and needs reconciliation.
    LegacyHistory,
    /// The latest run is quarantined; the saga id and workflow cannot be reused until
    /// an operator explicitly resolves or archives it.
    QuarantinedReuse {
        /// Start timestamp in milliseconds of the quarantined run.
        quarantined_started_at_millis: u64,
        /// Recorded quarantine reason blocking reuse.
        reason: Box<str>,
    },
}

impl ParticipantAdmission {
    /// Returns `true` when this admission result is `ParticipantAdmission::Admitted`.
    pub fn is_admitted(&self) -> bool {
        matches!(self, Self::Admitted)
    }
}

/// Journal-derived current-run evidence. Confirmation is distinct from a raw
/// result written before a declared effect dispatch. No volatile cache is authority.
#[derive(Clone, Debug, Default)]
pub struct ParticipantRunEvidence {
    /// Whether forward execution intent has been opened without a matching result.
    pub forward_intent_open: bool,
    /// Whether an accepted forward step is still pending resolution.
    pub accepted_forward_pending: bool,
    /// Whether a raw forward execution result has been recorded in the journal.
    pub forward_result_recorded: bool,
    /// Durable forward outcome recorded after execution and any effect dispatch.
    pub forward_outcome: Option<ParticipantForwardOutcome>,
    /// Serialized output bytes recorded for the run's forward step.
    pub output: Vec<u8>,
    /// Serialized compensation payload recorded for undoing the forward step.
    pub compensation_data: Vec<u8>,
    /// Declared effect name preserved for reconciliation, if any.
    pub reconciliation_effect: Option<Box<str>>,
    /// Dispatch receipt preserved for reconciliation, if any.
    pub reconciliation_receipt: Option<Box<str>>,
    /// Whether compensation execution intent has been opened without completion.
    pub undo_intent_open: bool,
    /// An owned undo request or compensating accepted failure remains unresolved
    /// even before execution of the undo has started.
    pub undo_required: bool,
    /// Whether compensation for this run has completed.
    pub undo_completed: bool,
    /// Whether this run has been durably quarantined.
    pub quarantined: bool,
    /// Whether durable evidence indicates the run requires manual reconciliation.
    pub needs_reconciliation: bool,
    /// An authoritative `StepExecutionFailed { requires_compensation: false }`
    /// for accepted forward work proves no materialised effect needs undo (it is
    /// not physical remote cancellation). Derived only from exact-run durable
    /// history; later intent, acceptance, results, compensating failures, undo
    /// activity, reconciliation or quarantine never leave a misleading `true`.
    /// An owned compensation request alone does not clear it.
    pub forward_definitively_rejected: bool,
    /// True when the run recorded an effect-free `StepExecutionFailed { requires_compensation: false }`
    /// with no forward outcome, unconfirmed result, open intent, or compensable failure.
    pub forward_failed_cleanly: bool,
    /// Latest journal record timestamp in milliseconds observed for this run.
    pub last_updated_at_millis: u64,
}

#[allow(clippy::too_many_arguments)]
fn failure_requires_quarantine_fields(
    forward_intent_open: bool,
    accepted_forward_pending: bool,
    undo_intent_open: bool,
    undo_required: bool,
    undo_completed: bool,
    quarantined: bool,
    needs_reconciliation: bool,
    has_compensation_data: bool,
    has_forward_effect: bool,
    forward_result_unconfirmed: bool,
) -> bool {
    forward_intent_open
        || accepted_forward_pending
        || undo_intent_open
        || (undo_required && !undo_completed)
        || quarantined
        || needs_reconciliation
        || (has_compensation_data && !undo_completed)
        || (has_forward_effect && !undo_completed)
        || (forward_result_unconfirmed && !undo_completed)
}

#[allow(clippy::too_many_arguments)]
fn completion_requires_quarantine_fields(
    forward_intent_open: bool,
    accepted_forward_pending: bool,
    undo_intent_open: bool,
    undo_required: bool,
    undo_completed: bool,
    quarantined: bool,
    needs_reconciliation: bool,
    forward_result_unconfirmed: bool,
) -> bool {
    forward_intent_open
        || accepted_forward_pending
        || undo_intent_open
        || (undo_required && !undo_completed)
        || quarantined
        || needs_reconciliation
        || forward_result_unconfirmed
}

impl ParticipantRunEvidence {
    /// A failure may be ordinary only when this participant has no unknown or
    /// unreversed work. Successful sagas intentionally keep their business effects.
    pub fn failure_requires_quarantine(&self) -> bool {
        failure_requires_quarantine_fields(
            self.forward_intent_open,
            self.accepted_forward_pending,
            self.undo_intent_open,
            self.undo_required,
            self.undo_completed,
            self.quarantined,
            self.needs_reconciliation,
            !self.compensation_data.is_empty(),
            self.forward_outcome
                .as_ref()
                .is_some_and(|o| o.effect.is_some()),
            self.forward_result_recorded && self.forward_outcome.is_none(),
        )
    }

    /// Completion may be ordinary only when this participant has no open,
    /// unconfirmed, unreversed, quarantined, or unreconciled work for the run.
    pub fn completion_requires_quarantine(&self) -> bool {
        completion_requires_quarantine_fields(
            self.forward_intent_open,
            self.accepted_forward_pending,
            self.undo_intent_open,
            self.undo_required,
            self.undo_completed,
            self.quarantined,
            self.needs_reconciliation,
            self.forward_result_recorded && self.forward_outcome.is_none(),
        )
    }
}

/// Borrowed zero-clone run evidence produced by [`analyze_entries`].
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct BorrowedRunEvidence<'a> {
    pub(crate) forward_intent_open: bool,
    pub(crate) accepted_forward_pending: bool,
    pub(crate) forward_result_recorded: bool,
    pub(crate) forward_outcome: Option<&'a ParticipantForwardOutcome>,
    pub(crate) output: &'a [u8],
    pub(crate) compensation_data: &'a [u8],
    pub(crate) reconciliation_effect: Option<&'a str>,
    pub(crate) reconciliation_receipt: Option<&'a str>,
    pub(crate) undo_intent_open: bool,
    pub(crate) accepted_compensation_pending: bool,
    pub(crate) undo_required: bool,
    pub(crate) undo_completed: bool,
    pub(crate) quarantined: bool,
    pub(crate) needs_reconciliation: bool,
    pub(crate) late_forward_after_undo: bool,
    pub(crate) forward_definitively_rejected: bool,
    pub(crate) forward_failed_cleanly: bool,
    pub(crate) last_updated_at_millis: u64,
}

impl<'a> BorrowedRunEvidence<'a> {
    pub(crate) fn confirmed_forward(&self) -> Option<&'a ParticipantForwardOutcome> {
        self.forward_outcome
            .filter(|_| !self.undo_intent_open && !self.needs_reconciliation && !self.quarantined)
    }

    pub(crate) fn clean_forward_rejection(&self) -> bool {
        self.forward_failed_cleanly
            && !self.forward_intent_open
            && !self.accepted_forward_pending
            && !self.forward_result_recorded
            && self.forward_outcome.is_none()
            && !self.needs_reconciliation
            && !self.quarantined
    }

    /// A rejected acceptance can be acknowledged without a physical undo.
    pub(crate) fn rejected_without_effect(&self) -> bool {
        self.forward_definitively_rejected
            && self.clean_forward_rejection()
            && !self.undo_intent_open
            && !self.undo_completed
    }

    pub(crate) fn confirmed_undo(&self) -> bool {
        self.undo_completed
            && !self.undo_intent_open
            && !self.needs_reconciliation
            && !self.quarantined
    }

    pub(crate) fn failure_requires_quarantine(&self) -> bool {
        failure_requires_quarantine_fields(
            self.forward_intent_open,
            self.accepted_forward_pending,
            self.undo_intent_open,
            self.undo_required,
            self.undo_completed,
            self.quarantined,
            self.needs_reconciliation,
            !self.compensation_data.is_empty(),
            self.forward_outcome.is_some_and(|o| o.effect.is_some()),
            self.forward_result_recorded && self.forward_outcome.is_none(),
        )
    }

    pub(crate) fn completion_requires_quarantine(&self) -> bool {
        completion_requires_quarantine_fields(
            self.forward_intent_open,
            self.accepted_forward_pending,
            self.undo_intent_open,
            self.undo_required,
            self.undo_completed,
            self.quarantined,
            self.needs_reconciliation,
            self.forward_result_recorded && self.forward_outcome.is_none(),
        )
    }

    pub(crate) fn to_owned(self) -> ParticipantRunEvidence {
        ParticipantRunEvidence {
            forward_intent_open: self.forward_intent_open,
            accepted_forward_pending: self.accepted_forward_pending,
            forward_result_recorded: self.forward_result_recorded,
            forward_outcome: self.forward_outcome.cloned(),
            output: self.output.to_vec(),
            compensation_data: self.compensation_data.to_vec(),
            reconciliation_effect: self.reconciliation_effect.map(Into::into),
            reconciliation_receipt: self.reconciliation_receipt.map(Into::into),
            undo_intent_open: self.undo_intent_open,
            undo_required: self.undo_required,
            undo_completed: self.undo_completed,
            quarantined: self.quarantined,
            needs_reconciliation: self.needs_reconciliation,
            forward_definitively_rejected: self.forward_definitively_rejected,
            forward_failed_cleanly: self.forward_failed_cleanly,
            last_updated_at_millis: self.last_updated_at_millis,
        }
    }
}

/// Fail closed when the store's durable run-token high-water mark could not be read at startup.
pub(crate) fn check_high_water_healthy<A>(actor: &A) -> Result<(), SagaStateStoreError>
where
    A: HasSagaParticipantSupport + ?Sized,
{
    if let Some(err) = &actor.saga_support().high_water_error {
        return Err(SagaStateStoreError::Journal(JournalError::Storage(
            err.clone(),
        )));
    }
    Ok(())
}

mod private {
    pub trait Sealed {}
    impl<T: crate::HasSagaParticipantSupport + ?Sized> Sealed for T {}
}

/// Extension trait providing common saga state management operations.
///
/// This trait is only available to types that implement
/// [`crate::HasSagaParticipantSupport`]. Manual `SagaStateExt` implementations
/// are intentionally not supported.
pub trait SagaStateExt: HasSagaParticipantSupport + private::Sealed {
    /// Returns true when `(saga_type, saga_id)` is currently latched as terminal.
    fn is_terminal_saga_latched_for_type(&self, saga_type: &str, saga_id: SagaId) -> bool {
        self.saga_support()
            .is_terminal_latched_for_type(saga_type, saga_id)
    }

    /// Returns the maximum number of non-quarantined terminal and orphan volatile entries retained.
    fn terminal_latch_retention_limit(&self) -> usize {
        self.saga_support().latch_retention_limit()
    }

    /// Evicts a volatile quarantined run entry after operator reconciliation.
    /// Active and ordinary-terminal entries are left untouched.
    fn evict_reconciled_quarantine(&mut self, saga_type: &str, saga_id: SagaId) -> bool {
        self.saga_support_mut()
            .evict_reconciled_quarantine(saga_type, saga_id)
    }

    /// Returns the participant journal for event persistence.
    fn saga_store(&self) -> &Self::Store {
        &self.saga_support().store
    }

    /// Returns the current monotonic-anchored wall-clock timestamp in milliseconds.
    fn now_millis(&self) -> u64 {
        crate::SagaContext::now_millis()
    }

    /// Records an event scoped to the exact run identified by `context`.
    fn record_event_for_run_strict(
        &self,
        context: &SagaContext,
        event: ParticipantEvent,
    ) -> Result<(), SagaStateStoreError> {
        self.saga_store()
            .append_for_run(context, event)
            .map(|_| ())
            .map_err(SagaStateStoreError::Journal)
    }

    /// Records a batch of events scoped to the exact run identified by `context`.
    fn record_batch_for_run_strict(
        &self,
        context: &SagaContext,
        events: Vec<ParticipantEvent>,
    ) -> Result<(), SagaStateStoreError> {
        self.saga_store()
            .append_batch_for_run(context, events)
            .map(|_| ())
            .map_err(SagaStateStoreError::Journal)
    }

    /// Removes all state associated with one `(saga_type, saga_id)` scope.
    fn prune_saga_for_type_strict(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Result<(), SagaStateStoreError> {
        self.saga_store()
            .prune_for_saga_type(saga_type, saga_id)
            .map_err(SagaStateStoreError::Journal)?;
        let _ = self.saga_support_mut().remove_run_state(saga_type, saga_id);
        Ok(())
    }

    /// Returns the durable terminal outcome (tombstone or quarantine event) for exactly this run.
    fn terminal_run_outcome_strict(
        &self,
        context: &SagaContext,
    ) -> Result<Option<ParticipantTerminalKind>, SagaStateStoreError> {
        let entries = self
            .saga_store()
            .read_for_saga_type(&context.saga_type, context.saga_id)
            .map_err(SagaStateStoreError::Journal)?;
        Ok(analyze_entries(&entries, Some(context))
            .terminal_of(context)
            .map(|(kind, _)| kind))
    }

    /// Shared durable admission. Consults the journal (never a bounded cache) for run
    /// identity `(saga_id, saga_type, saga_started_at_millis)`, surfaces read and write
    /// errors, and records the run durably before returning `Admitted`.
    fn admit_participant_event_strict(
        &self,
        context: &SagaContext,
    ) -> Result<ParticipantAdmission, SagaStateStoreError> {
        check_high_water_healthy(self)?;
        let entries = self
            .saga_store()
            .read_for_saga_type(&context.saga_type, context.saga_id)
            .map_err(SagaStateStoreError::Journal)?;
        let analysis = analyze_entries(&entries, Some(context));
        let mut admission = analysis.inspect_admission(context);
        if let Some(fenced) = self
            .saga_support()
            .unpersisted_fence_admission(context, &analysis)
        {
            admission = merge_unpersisted_fence_admission(admission, fenced);
        }
        if admission.is_admitted() && !analysis.target_has_run_record {
            self.record_event_for_run_strict(
                context,
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: context.saga_type.clone(),
                    saga_started_at_millis: context.saga_started_at_millis,
                    recorded_at_millis: self.now_millis(),
                },
            )?;
        }
        Ok(admission)
    }

    /// Evaluates durable admission for `context` without writing a run record to the journal.
    fn inspect_participant_event_strict(
        &self,
        context: &SagaContext,
    ) -> Result<ParticipantAdmission, SagaStateStoreError> {
        check_high_water_healthy(self)?;
        let entries = self
            .saga_store()
            .read_for_saga_type(&context.saga_type, context.saga_id)
            .map_err(SagaStateStoreError::Journal)?;
        let analysis = analyze_entries(&entries, Some(context));
        let mut admission = analysis.inspect_admission(context);
        if let Some(fenced) = self
            .saga_support()
            .unpersisted_fence_admission(context, &analysis)
        {
            admission = merge_unpersisted_fence_admission(admission, fenced);
        }
        Ok(admission)
    }

    /// Checks the current run's durable forward intent/evidence. A changed
    /// delivery trace or cleared volatile dependency cache must not reopen it.
    fn forward_execution_recorded_strict(
        &self,
        context: &SagaContext,
    ) -> Result<bool, SagaStateStoreError> {
        let entries = self
            .saga_store()
            .read_for_saga_type(&context.saga_type, context.saga_id)
            .map_err(SagaStateStoreError::Journal)?;
        Ok(analyze_entries(&entries, Some(context)).target_forward_execution_recorded)
    }

    /// Loads only this run's evidence, separating implicit rows by run records
    /// and explicit context-bearing rows by identity. Read failures propagate.
    fn participant_run_evidence_strict(
        &self,
        context: &SagaContext,
    ) -> Result<ParticipantRunEvidence, SagaStateStoreError> {
        let entries = self
            .saga_store()
            .read_for_saga_type(&context.saga_type, context.saga_id)
            .map_err(SagaStateStoreError::Journal)?;
        Ok(analyze_entries(&entries, Some(context)).evidence.to_owned())
    }

    /// Durable proof after business/effect success and before completion publication.
    /// An append error must quarantine; callers may not publish step success.
    fn record_forward_outcome_strict(
        &self,
        outcome: &ParticipantForwardOutcome,
    ) -> Result<(), SagaStateStoreError> {
        self.record_event_for_run_strict(
            &outcome.context,
            ParticipantEvent::ParticipantForwardOutcomeRecorded {
                outcome: outcome.clone(),
            },
        )
    }

    /// Durably records, before the caller treats it as seen, that the incoming
    /// dependency step named by `context.step_name` completed for this exact run.
    fn record_dependency_completion_strict(
        &self,
        context: &SagaContext,
    ) -> Result<(), SagaStateStoreError> {
        self.record_event_for_run_strict(
            context,
            ParticipantEvent::ParticipantDependencyCompletedRecorded {
                context: context.clone(),
                recorded_at_millis: self.now_millis(),
            },
        )
    }

    /// Dependency step names durably recorded for exactly this run.
    fn completed_dependency_steps_strict(
        &self,
        context: &SagaContext,
    ) -> Result<HashSet<Box<str>>, SagaStateStoreError> {
        let entries = self
            .saga_store()
            .read_for_saga_type(&context.saga_type, context.saga_id)
            .map_err(SagaStateStoreError::Journal)?;
        Ok(analyze_entries(&entries, Some(context))
            .completed_dependencies
            .into_iter()
            .map(Box::from)
            .collect())
    }

    /// Retains typed reconciliation data after a result-write failure.
    fn retain_reconciliation_evidence_strict(
        &self,
        context: &SagaContext,
        output: &[u8],
        compensation_data: &[u8],
        reason: &str,
    ) -> Result<(), SagaStateStoreError> {
        self.record_event_for_run_strict(
            context,
            ParticipantEvent::ParticipantReconciliationEvidence {
                context: context.clone(),
                output: output.to_vec(),
                compensation_data: compensation_data.to_vec(),
                reason: reason.into(),
                recorded_at_millis: self.now_millis(),
            },
        )
    }

    /// Retains typed effect reconciliation data (preserving declared effect and dispatch receipt)
    /// after a proof-write failure.
    fn retain_effect_reconciliation_evidence_strict(
        &self,
        context: &SagaContext,
        output: &[u8],
        compensation_data: &[u8],
        effect: Option<&str>,
        receipt: Option<&str>,
        reason: &str,
    ) -> Result<(), SagaStateStoreError> {
        self.record_event_for_run_strict(
            context,
            ParticipantEvent::ParticipantEffectReconciliationEvidence {
                context: context.clone(),
                output: output.to_vec(),
                compensation_data: compensation_data.to_vec(),
                effect: effect.map(Into::into),
                receipt: receipt.map(Into::into),
                reason: reason.into(),
                recorded_at_millis: self.now_millis(),
            },
        )
    }

    /// Durably retains a terminal tombstone for this run (no pruning of journal,
    /// dedupe or accepted metadata), then latches the in-memory cache. The first
    /// ordinary outcome is absorbing, but late effect evidence or prior quarantine
    /// escalates it to quarantine. Quarantine never downgrades.
    fn retain_terminal_saga_strict(
        &mut self,
        context: &SagaContext,
        outcome: ParticipantTerminalKind,
        reason: &str,
    ) -> Result<(), SagaStateStoreError> {
        retain_terminal_saga_with_outcome_strict(self, context, outcome, reason).map(|_| ())
    }

    /// Retains the tombstone for a terminal choreography event. Returns `Ok(false)`
    /// for non-terminal events.
    fn retain_terminal_event_strict(
        &mut self,
        event: &SagaChoreographyEvent,
    ) -> Result<bool, SagaStateStoreError> {
        Ok(retain_terminal_event_with_outcome_strict(self, event)?.is_some())
    }

    /// Checks whether a specific `(saga_type, saga_id)` run is actively running.
    fn is_saga_active_for_type(&self, saga_type: &str, saga_id: SagaId) -> bool {
        self.saga_support()
            .saga_state_for_type(saga_type, saga_id)
            .is_some_and(|entry| !entry.is_terminal())
    }

    /// Returns a deduplicated list of all saga identifiers with an active run.
    fn active_saga_ids(&self) -> Vec<SagaId> {
        let mut seen = HashSet::new();
        self.saga_support()
            .runs
            .iter()
            .filter(|(key, run)| {
                run.state.as_ref().is_some_and(|e| !e.is_terminal())
                    && self
                        .saga_support()
                        .saga_state_for_type(key.saga_type(), key.saga_id())
                        .is_some()
            })
            .filter_map(|(key, _)| seen.insert(key.saga_id()).then_some(key.saga_id()))
            .collect()
    }

    /// Returns the count of currently active (non-terminal) workflow runs.
    fn active_saga_count(&self) -> usize {
        self.saga_support()
            .runs
            .iter()
            .filter(|(key, _)| {
                self.saga_support()
                    .saga_state_for_type(key.saga_type(), key.saga_id())
                    .is_some_and(|e| !e.is_terminal())
            })
            .count()
    }

    /// Durably accepts responsibility for a forward step and returns the recorded state.
    #[allow(clippy::too_many_arguments)]
    fn accept_step(
        &mut self,
        context: SagaContext,
        participant_id: Box<str>,
        execution_id: crate::StepExecutionId,
        policy: crate::AcceptedStepPolicy,
        saga_input: Vec<u8>,
        compensation_data: Vec<u8>,
        now_millis: u64,
    ) -> Result<crate::support::AcceptedWorkflowStep, crate::AcceptedStepError>
    where
        Self: Sized,
    {
        crate::durability::accept_workflow_step_at(
            self,
            context,
            participant_id,
            execution_id,
            policy,
            saga_input,
            compensation_data,
            now_millis,
        )
    }

    /// Returns a scoped handle for completing, failing, or heartbeating an accepted forward step.
    fn accepted_step<'a>(
        &'a mut self,
        saga_type: &'a str,
        saga_id: SagaId,
        execution_id: crate::StepExecutionId,
    ) -> crate::durability::AcceptedStepHandle<'a, Self>
    where
        Self: Sized,
    {
        crate::durability::AcceptedStepHandle::new(self, saga_type, saga_id, execution_id)
    }

    /// Returns a scoped handle for completing, failing, or heartbeating an accepted compensation.
    fn accepted_compensation<'a>(
        &'a mut self,
        saga_type: &'a str,
        saga_id: SagaId,
        execution_id: crate::StepExecutionId,
    ) -> crate::durability::AcceptedCompensationHandle<'a, Self>
    where
        Self: Sized,
    {
        crate::durability::AcceptedCompensationHandle::new(self, saga_type, saga_id, execution_id)
    }

    /// Evaluates deadlines for all active accepted forward steps at `now_millis`.
    #[must_use]
    fn poll_accepted_step_timeouts(&mut self, now_millis: u64) -> Vec<SagaChoreographyEvent>
    where
        Self: Sized,
    {
        crate::durability::poll_accepted_step_timeouts(self, now_millis)
    }

    /// Evaluates deadlines for all active accepted compensations at `now_millis`.
    #[must_use]
    fn poll_accepted_compensation_timeouts(&mut self, now_millis: u64) -> Vec<SagaChoreographyEvent>
    where
        Self: Sized,
    {
        crate::durability::poll_accepted_compensation_timeouts(self, now_millis)
    }
}

fn merge_unpersisted_fence_admission(
    admission: ParticipantAdmission,
    fenced: ParticipantAdmission,
) -> ParticipantAdmission {
    match (&admission, &fenced) {
        (ParticipantAdmission::Admitted, _) => fenced,
        (
            ParticipantAdmission::TerminalReplay { outcome },
            ParticipantAdmission::TerminalReplay {
                outcome: ParticipantTerminalKind::Quarantined,
            },
        ) if *outcome != ParticipantTerminalKind::Quarantined => fenced,
        (
            ParticipantAdmission::ActiveRunReuse { .. },
            ParticipantAdmission::QuarantinedReuse { .. } | ParticipantAdmission::StaleRun { .. },
        ) => fenced,
        _ => admission,
    }
}

pub(crate) fn retain_terminal_from_analysis_strict<A>(
    actor: &mut A,
    analysis: &JournalAnalysis<'_>,
    context: &SagaContext,
    outcome: ParticipantTerminalKind,
    reason: &str,
) -> Result<ParticipantTerminalKind, SagaStateStoreError>
where
    A: SagaStateExt + ?Sized,
{
    let previous_tombstone = analysis.tombstone_of(context).map(|(kind, _)| kind);
    let evidence = &analysis.evidence;
    let fenced_quarantine = actor
        .saga_support()
        .run_state(&context.saga_type, context.saga_id)
        .is_some_and(|run| {
            run.matches_unpersisted_fence(context.saga_started_at_millis, previous_tombstone)
        });
    let older_run_quarantined = analysis.runs.iter().any(|r| {
        r.saga_type == context.saga_type.as_ref()
            && r.started_at < context.saga_started_at_millis
            && r.effective_terminal().map(|(k, _)| k) == Some(ParticipantTerminalKind::Quarantined)
    }) || matches!(
        actor
            .saga_support()
            .unpersisted_fence_admission(context, analysis),
        Some(ParticipantAdmission::QuarantinedReuse { .. })
    );
    let already_quarantined = evidence.quarantined
        || previous_tombstone == Some(ParticipantTerminalKind::Quarantined)
        || fenced_quarantine
        || older_run_quarantined;
    let (unsafe_failure, unsafe_completion) = if outcome != ParticipantTerminalKind::Quarantined {
        let effective_ordinary = previous_tombstone.unwrap_or(outcome);
        (
            effective_ordinary == ParticipantTerminalKind::Failed
                && evidence.failure_requires_quarantine(),
            effective_ordinary == ParticipantTerminalKind::Completed
                && evidence.completion_requires_quarantine(),
        )
    } else {
        (false, false)
    };
    let effective_outcome = if already_quarantined || unsafe_failure || unsafe_completion {
        ParticipantTerminalKind::Quarantined
    } else {
        outcome
    };
    let escalated_reason = if effective_outcome == ParticipantTerminalKind::Quarantined
        && outcome != ParticipantTerminalKind::Quarantined
    {
        Some(if already_quarantined {
            format!("{reason}; run is already quarantined")
        } else {
            format!("{reason}; unresolved participant intent/effect/undo requires reconciliation")
        })
    } else {
        None
    };
    let reason = escalated_reason.as_deref().unwrap_or(reason);
    let need_write = previous_tombstone.is_none()
        || (effective_outcome == ParticipantTerminalKind::Quarantined
            && previous_tombstone != Some(ParticipantTerminalKind::Quarantined));
    if need_write {
        actor.record_event_for_run_strict(
            context,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: context.saga_type.clone(),
                saga_started_at_millis: context.saga_started_at_millis,
                outcome: effective_outcome,
                reason: reason.into(),
                recorded_at_millis: actor.now_millis(),
            },
        )?;
    }
    let final_outcome = if effective_outcome == ParticipantTerminalKind::Quarantined {
        ParticipantTerminalKind::Quarantined
    } else {
        previous_tombstone.unwrap_or(effective_outcome)
    };
    if final_outcome == ParticipantTerminalKind::Quarantined {
        if let Some(run) = actor
            .saga_support_mut()
            .run_state_mut(&context.saga_type, context.saga_id)
        {
            run.clear_persisted_fence(context.saga_started_at_millis, Some(analysis));
        }
    } else if actor
        .saga_support_mut()
        .run_state_mut(&context.saga_type, context.saga_id)
        .is_some_and(|run| run.clear_completed_speculative_fence(analysis))
    {
        let any_durably_quarantined = analysis.runs.iter().any(|r| {
            r.saga_type == context.saga_type.as_ref()
                && r.effective_terminal().map(|(k, _)| k)
                    == Some(ParticipantTerminalKind::Quarantined)
        });
        if !any_durably_quarantined {
            actor
                .saga_support_mut()
                .unlatch_terminal_scope(&context.saga_type, context.saga_id);
            if let Some(run) = actor
                .saga_support_mut()
                .run_state_mut(&context.saga_type, context.saga_id)
                && matches!(run.state, Some(crate::SagaStateEntry::Quarantined(_)))
            {
                run.state = None;
            }
        }
    }
    let now_millis = actor.now_millis();
    actor.saga_support_mut().finalize_volatile_terminal(
        &context.saga_type,
        context.saga_id,
        context.saga_started_at_millis,
        final_outcome,
        reason,
        now_millis,
    );
    Ok(final_outcome)
}

#[cfg(test)]
#[allow(dead_code)]
pub(crate) fn retain_terminal_from_entries_strict<A>(
    actor: &mut A,
    entries: &[JournalEntry],
    context: &SagaContext,
    outcome: ParticipantTerminalKind,
    reason: &str,
) -> Result<ParticipantTerminalKind, SagaStateStoreError>
where
    A: SagaStateExt + ?Sized,
{
    let analysis = analyze_entries(entries, Some(context));
    retain_terminal_from_analysis_strict(actor, &analysis, context, outcome, reason)
}

pub(crate) fn retain_terminal_saga_with_outcome_strict<A>(
    actor: &mut A,
    context: &SagaContext,
    outcome: ParticipantTerminalKind,
    reason: &str,
) -> Result<ParticipantTerminalKind, SagaStateStoreError>
where
    A: SagaStateExt + ?Sized,
{
    let entries = actor
        .saga_store()
        .read_for_saga_type(&context.saga_type, context.saga_id)
        .map_err(SagaStateStoreError::Journal)?;
    let analysis = analyze_entries(&entries, Some(context));
    retain_terminal_from_analysis_strict(actor, &analysis, context, outcome, reason)
}

pub(crate) fn retain_terminal_event_from_analysis_strict<A>(
    actor: &mut A,
    analysis: &JournalAnalysis<'_>,
    event: &SagaChoreographyEvent,
) -> Result<Option<ParticipantTerminalKind>, SagaStateStoreError>
where
    A: SagaStateExt + ?Sized,
{
    let (outcome, reason): (_, &str) = match event {
        SagaChoreographyEvent::SagaCompleted { .. } => {
            (ParticipantTerminalKind::Completed, "saga completed")
        }
        SagaChoreographyEvent::SagaFailed { reason, .. } => {
            (ParticipantTerminalKind::Failed, reason)
        }
        SagaChoreographyEvent::SagaQuarantined { reason, .. } => {
            (ParticipantTerminalKind::Quarantined, reason)
        }
        _ => return Ok(None),
    };
    retain_terminal_from_analysis_strict(actor, analysis, event.context(), outcome, reason)
        .map(Some)
}

pub(crate) fn retain_terminal_event_with_outcome_strict<A>(
    actor: &mut A,
    event: &SagaChoreographyEvent,
) -> Result<Option<ParticipantTerminalKind>, SagaStateStoreError>
where
    A: SagaStateExt + ?Sized,
{
    let entries = actor
        .saga_store()
        .read_for_saga_type(&event.context().saga_type, event.context().saga_id)
        .map_err(SagaStateStoreError::Journal)?;
    let analysis = analyze_entries(&entries, Some(event.context()));
    retain_terminal_event_from_analysis_strict(actor, &analysis, event)
}

pub(crate) fn compacted_failed_tombstone_owner(
    entries: &[JournalEntry],
    index: usize,
) -> Option<(&str, u64)> {
    if !matches!(
        entries[index].event,
        ParticipantEvent::CompensationCompleted { .. }
    ) {
        return None;
    }
    for entry in &entries[(index + 1)..] {
        match &entry.event {
            ParticipantEvent::CompensationCompleted { .. }
            | ParticipantEvent::ParticipantDependencyCompletedRecorded { .. } => continue,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type,
                saga_started_at_millis,
                outcome: ParticipantTerminalKind::Failed,
                ..
            } if !saga_type.is_empty() => {
                return Some((saga_type.as_ref(), *saga_started_at_millis));
            }
            _ => return None,
        }
    }
    None
}

fn is_identifying_event(event: &ParticipantEvent) -> bool {
    matches!(event.run_scope(), EventRunScope::Explicit { .. })
        && !matches!(
            event,
            ParticipantEvent::ParticipantDependencyCompletedRecorded { .. }
        )
}

fn has_empty_saga_type(event: &ParticipantEvent) -> bool {
    event
        .explicit_run_identity()
        .is_some_and(|(saga_type, _)| saga_type.is_empty())
}

fn is_forward_execution_marker(event: &ParticipantEvent) -> bool {
    matches!(
        event,
        ParticipantEvent::StepExecutionStarted { .. }
            | ParticipantEvent::AcceptedStepRecorded { .. }
            | ParticipantEvent::StepExecutionCompleted { .. }
            | ParticipantEvent::ParticipantForwardOutcomeRecorded { .. }
            | ParticipantEvent::Quarantined { .. }
            | ParticipantEvent::ParticipantReconciliationEvidence { .. }
            | ParticipantEvent::ParticipantEffectReconciliationEvidence { .. }
    )
}

#[derive(Default)]
pub(crate) struct EvidenceFold<'a> {
    pub(crate) evidence: BorrowedRunEvidence<'a>,
    undo_seen: bool,
    forward_compensation_required: bool,
}

impl<'a> EvidenceFold<'a> {
    pub(crate) fn apply(&mut self, entry: &'a JournalEntry) {
        self.evidence.last_updated_at_millis = self
            .evidence
            .last_updated_at_millis
            .max(entry.recorded_at_millis);
        match &entry.event {
            ParticipantEvent::StepExecutionStarted { .. } => {
                self.evidence.forward_intent_open = true;
                self.evidence.forward_definitively_rejected = false;
                self.evidence.forward_failed_cleanly = false;
            }
            ParticipantEvent::AcceptedStepRecorded {
                compensation_data, ..
            } => {
                self.evidence.forward_intent_open = false;
                self.evidence.forward_definitively_rejected = false;
                self.evidence.forward_failed_cleanly = false;
                self.evidence.accepted_forward_pending = true;
                self.evidence.compensation_data = compensation_data.as_slice();
            }
            ParticipantEvent::CompensationRequestRecorded { .. } => {
                self.evidence.undo_required = true;
            }
            ParticipantEvent::StepExecutionCompleted {
                output,
                compensation_data,
                ..
            } => {
                self.evidence.forward_intent_open = false;
                self.evidence.accepted_forward_pending = false;
                self.evidence.forward_definitively_rejected = false;
                self.evidence.forward_failed_cleanly = false;
                self.evidence.forward_result_recorded = true;
                self.evidence.forward_outcome = None;
                self.evidence.output = output.as_slice();
                self.evidence.compensation_data = compensation_data.as_slice();
                if self.undo_seen {
                    self.evidence.needs_reconciliation = true;
                    self.evidence.late_forward_after_undo = true;
                }
                self.evidence.undo_completed = false;
            }
            ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome } => {
                self.evidence.forward_intent_open = false;
                self.evidence.accepted_forward_pending = false;
                self.evidence.forward_definitively_rejected = false;
                self.evidence.forward_failed_cleanly = false;
                self.evidence.forward_result_recorded = true;
                self.evidence.output = outcome.output.as_slice();
                self.evidence.compensation_data = outcome.compensation_data.as_slice();
                self.evidence.forward_outcome = Some(outcome);
                if self.undo_seen {
                    self.evidence.needs_reconciliation = true;
                    self.evidence.late_forward_after_undo = true;
                }
                self.evidence.undo_completed = false;
            }
            ParticipantEvent::StepExecutionFailed {
                requires_compensation,
                ..
            } => {
                self.evidence.forward_intent_open = false;
                if *requires_compensation {
                    self.forward_compensation_required = true;
                    self.evidence.undo_required = true;
                    self.evidence.undo_completed = false;
                    self.evidence.forward_definitively_rejected = false;
                    self.evidence.forward_failed_cleanly = false;
                } else {
                    let clean_base = !self.evidence.forward_result_recorded
                        && self.evidence.forward_outcome.is_none()
                        && !self.evidence.needs_reconciliation
                        && !self.evidence.quarantined
                        && !self.forward_compensation_required
                        && !self.undo_seen;
                    if clean_base {
                        self.evidence.forward_failed_cleanly = true;
                        if self.evidence.accepted_forward_pending {
                            self.evidence.forward_definitively_rejected = true;
                        }
                    }
                    self.evidence.accepted_forward_pending = false;
                    if !self.evidence.forward_result_recorded
                        && !self.evidence.needs_reconciliation
                        && !self.evidence.undo_required
                    {
                        self.evidence.compensation_data = &[];
                    }
                }
            }
            ParticipantEvent::CompensationStarted { .. } => {
                self.undo_seen = true;
                self.evidence.undo_required = true;
                self.evidence.undo_intent_open = true;
                self.evidence.forward_definitively_rejected = false;
                self.evidence.forward_failed_cleanly = false;
            }
            ParticipantEvent::AcceptedCompensationRecorded { .. } => {
                self.undo_seen = true;
                self.evidence.undo_required = true;
                self.evidence.undo_intent_open = true;
                self.evidence.accepted_compensation_pending = true;
                self.evidence.forward_definitively_rejected = false;
                self.evidence.forward_failed_cleanly = false;
            }
            ParticipantEvent::CompensationCompleted { .. } => {
                self.undo_seen = true;
                self.evidence.undo_required = true;
                self.evidence.undo_intent_open = false;
                self.evidence.accepted_compensation_pending = false;
                self.evidence.undo_completed = true;
                self.evidence.accepted_forward_pending = false;
                self.evidence.forward_intent_open = false;
                if self.evidence.forward_result_recorded
                    || self.evidence.forward_outcome.is_some()
                    || self.forward_compensation_required
                {
                    self.evidence.forward_definitively_rejected = false;
                    self.evidence.forward_failed_cleanly = false;
                }
            }
            ParticipantEvent::CompensationFailed { .. } => {
                self.undo_seen = true;
                self.evidence.undo_required = true;
                self.evidence.undo_intent_open = true;
                self.evidence.accepted_compensation_pending = false;
                self.evidence.needs_reconciliation = true;
                self.evidence.forward_definitively_rejected = false;
                self.evidence.forward_failed_cleanly = false;
            }
            ParticipantEvent::ParticipantReconciliationEvidence {
                output,
                compensation_data,
                ..
            } => {
                self.evidence.needs_reconciliation = true;
                self.evidence.forward_definitively_rejected = false;
                self.evidence.forward_failed_cleanly = false;
                self.evidence.output = output.as_slice();
                self.evidence.compensation_data = compensation_data.as_slice();
            }
            ParticipantEvent::ParticipantEffectReconciliationEvidence {
                output,
                compensation_data,
                effect,
                receipt,
                ..
            } => {
                self.evidence.needs_reconciliation = true;
                self.evidence.forward_definitively_rejected = false;
                self.evidence.forward_failed_cleanly = false;
                self.evidence.output = output.as_slice();
                self.evidence.compensation_data = compensation_data.as_slice();
                self.evidence.reconciliation_effect = effect.as_deref();
                self.evidence.reconciliation_receipt = receipt.as_deref();
            }
            ParticipantEvent::Quarantined { .. }
            | ParticipantEvent::ParticipantTerminalRecorded {
                outcome: ParticipantTerminalKind::Quarantined,
                ..
            } => {
                self.evidence.quarantined = true;
                self.evidence.accepted_compensation_pending = false;
                self.evidence.forward_definitively_rejected = false;
                self.evidence.forward_failed_cleanly = false;
            }
            _ => {}
        }
    }
}

/// Durable run record derived during the single-pass journal analysis.
pub(crate) struct RunRecord<'a> {
    pub(crate) saga_type: &'a str,
    pub(crate) started_at: u64,
    pub(crate) terminal_tombstone: Option<(ParticipantTerminalKind, &'a str)>,
    pub(crate) quarantined_event: Option<&'a str>,
}

impl<'a> RunRecord<'a> {
    pub(crate) fn effective_terminal(&self) -> Option<(ParticipantTerminalKind, &'a str)> {
        if let Some(reason) = self.quarantined_event {
            return Some((ParticipantTerminalKind::Quarantined, reason));
        }
        if let Some((ParticipantTerminalKind::Quarantined, reason)) = self.terminal_tombstone {
            return Some((ParticipantTerminalKind::Quarantined, reason));
        }
        self.terminal_tombstone
    }
}

/// Complete result of the single-pass journal analyzer.
pub(crate) struct JournalAnalysis<'a> {
    pub(crate) has_legacy: bool,
    pub(crate) runs: Vec<RunRecord<'a>>,
    pub(crate) active_open_run: Option<(&'a str, u64)>,
    pub(crate) evidence: BorrowedRunEvidence<'a>,
    pub(crate) completed_dependencies: HashSet<&'a str>,
    pub(crate) target_forward_execution_recorded: bool,
    pub(crate) target_has_run_record: bool,
    pub(crate) target_last_seq: Option<u64>,
    pub(crate) latest_target_comp_request_head: Option<&'a str>,
}

impl<'a> JournalAnalysis<'a> {
    fn find(&self, context: &SagaContext) -> Option<&RunRecord<'a>> {
        self.runs.iter().find(|r| {
            r.saga_type == context.saga_type.as_ref()
                && r.started_at == context.saga_started_at_millis
        })
    }

    pub(crate) fn contains(&self, context: &SagaContext) -> bool {
        self.find(context).is_some()
    }

    pub(crate) fn tombstone_of(
        &self,
        context: &SagaContext,
    ) -> Option<(ParticipantTerminalKind, &'a str)> {
        self.find(context).and_then(|r| r.terminal_tombstone)
    }

    pub(crate) fn terminal_of(
        &self,
        context: &SagaContext,
    ) -> Option<(ParticipantTerminalKind, &'a str)> {
        self.find(context).and_then(RunRecord::effective_terminal)
    }

    pub(crate) fn inspect_admission(&self, context: &SagaContext) -> ParticipantAdmission {
        if self.has_legacy {
            return ParticipantAdmission::LegacyHistory;
        }
        let target_type = context.saga_type.as_ref();
        let target_start = context.saga_started_at_millis;
        let mut latest_started: Option<u64> = None;
        let mut quarantined: Option<(u64, &'a str)> = None;
        let mut active_other: Option<u64> = None;
        for run in self.runs.iter().filter(|run| run.saga_type == target_type) {
            let is_target = run.started_at == target_start;
            let term = run.effective_terminal();
            if is_target && let Some((outcome, _)) = term {
                return ParticipantAdmission::TerminalReplay { outcome };
            }
            latest_started = Some(latest_started.map_or(run.started_at, |l| l.max(run.started_at)));
            if quarantined.is_none()
                && let Some((ParticipantTerminalKind::Quarantined, reason)) = term
            {
                quarantined = Some((run.started_at, reason));
            }
            if !is_target && term.is_none() && active_other.is_none() {
                active_other = Some(run.started_at);
            }
        }
        if let Some(latest) = latest_started
            && target_start < latest
        {
            return ParticipantAdmission::StaleRun {
                latest_started_at_millis: latest,
            };
        }
        if let Some((started_at, reason)) = quarantined {
            return ParticipantAdmission::QuarantinedReuse {
                quarantined_started_at_millis: started_at,
                reason: reason.into(),
            };
        }
        if let Some(active_started_at_millis) = active_other {
            return ParticipantAdmission::ActiveRunReuse {
                active_started_at_millis,
            };
        }
        ParticipantAdmission::Admitted
    }
}

/// Single-pass journal analyzer replacing separate legacy, run, dependency,
/// forward-execution, and evidence scans.
pub(crate) fn analyze_entries<'a>(
    entries: &'a [JournalEntry],
    target_context: Option<&SagaContext>,
) -> JournalAnalysis<'a> {
    let mut has_legacy = false;
    let mut runs: Vec<RunRecord<'a>> = Vec::new();
    let mut active: Option<(&'a str, u64)> = None;
    let mut active_idx: Option<usize> = None;
    let mut active_closed = false;
    let mut suspended_open: Vec<(&'a str, u64, usize)> = Vec::new();
    let mut saw_run_record = false;
    let mut saw_terminal_record = false;
    let mut segment_has_implicit = false;
    let mut segment_has_start_orphan = false;
    let mut segment_identified = false;
    let mut segment_owner: Option<(&'a str, u64)> = None;
    let mut segment_mixed_owners = false;

    let mut fold = EvidenceFold::default();
    let mut pre_run_implicit_indices: Vec<usize> = Vec::new();
    let mut segment_implicit_start = 0usize;
    let mut completed_dependencies: HashSet<&'a str> = HashSet::new();
    let mut target_forward_execution_recorded = false;
    let mut target_has_run_record = false;
    let mut target_last_seq: Option<u64> = None;
    let mut latest_target_comp_request_head: Option<&'a str> = None;

    let matches_target_run = |run: (&str, u64)| {
        target_context.is_some_and(|ctx| {
            run.0 == ctx.saga_type.as_ref() && run.1 == ctx.saga_started_at_millis
        })
    };
    let same_target_ctx = |ctx: &SagaContext| {
        target_context.is_some_and(|target| {
            ctx.saga_id == target.saga_id
                && ctx.saga_type == target.saga_type
                && ctx.saga_started_at_millis == target.saga_started_at_millis
        })
    };
    let record_target_seq = |target_last_seq: &mut Option<u64>, seq: u64| {
        *target_last_seq = Some(target_last_seq.map_or(seq, |prev| prev.max(seq)));
    };
    let upsert_run =
        |runs: &mut Vec<RunRecord<'a>>, saga_type: &'a str, started_at: u64| -> usize {
            if let Some(idx) = runs
                .iter()
                .position(|r| r.saga_type == saga_type && r.started_at == started_at)
            {
                idx
            } else {
                runs.push(RunRecord {
                    saga_type,
                    started_at,
                    terminal_tombstone: None,
                    quarantined_event: None,
                });
                runs.len() - 1
            }
        };

    for (index, entry) in entries.iter().enumerate() {
        let event = &entry.event;
        if has_empty_saga_type(event) {
            has_legacy = true;
        }

        // 1. Update run boundaries & legacy tracking.
        match event {
            ParticipantEvent::ParticipantRunRecorded {
                saga_type,
                saga_started_at_millis,
                ..
            } => {
                // Any implicit execution/undo event before ParticipantRunRecorded must not
                // silently vanish even if preceded by receipt metadata or another run's evidence.
                if (active.is_none() && segment_has_implicit)
                    || (active_closed && segment_has_start_orphan && !segment_identified)
                {
                    has_legacy = true;
                }
                saw_run_record = true;
                suspended_open.retain(|(rt, rs, _)| {
                    !(*rt == saga_type.as_ref() && *rs == *saga_started_at_millis)
                });
                if !active_closed
                    && let Some((prev_type, prev_started)) = active
                    && let Some(prev_idx) = active_idx
                    && *saga_started_at_millis < prev_started
                {
                    suspended_open.push((prev_type, prev_started, prev_idx));
                }
                active = Some((saga_type.as_ref(), *saga_started_at_millis));
                active_closed = false;
                segment_has_implicit = false;
                segment_has_start_orphan = false;
                segment_identified = false;
                segment_owner = None;
                segment_mixed_owners = false;

                let idx = upsert_run(&mut runs, saga_type.as_ref(), *saga_started_at_millis);
                active_idx = Some(idx);

                if matches_target_run((saga_type.as_ref(), *saga_started_at_millis)) {
                    target_has_run_record = true;
                    record_target_seq(&mut target_last_seq, entry.sequence);
                }
            }
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type,
                saga_started_at_millis,
                outcome,
                reason,
                ..
            } => {
                if (active.is_none()
                    && segment_has_implicit
                    && (!segment_identified
                        || segment_mixed_owners
                        || segment_owner
                            .is_some_and(|o| o != (saga_type.as_ref(), *saga_started_at_millis))))
                    || (active_closed && segment_has_start_orphan && !segment_identified)
                {
                    has_legacy = true;
                }
                // Implicit rows closed by another run's terminal are that run's evidence.
                if !has_legacy && !matches_target_run((saga_type.as_ref(), *saga_started_at_millis))
                {
                    pre_run_implicit_indices.truncate(segment_implicit_start);
                }
                segment_implicit_start = pre_run_implicit_indices.len();
                saw_terminal_record = true;
                suspended_open.retain(|(rt, rs, _)| {
                    !(*rt == saga_type.as_ref() && *rs == *saga_started_at_millis)
                });
                match runs.iter_mut().find(|r| {
                    r.saga_type == saga_type.as_ref() && r.started_at == *saga_started_at_millis
                }) {
                    Some(run) => {
                        if *outcome == ParticipantTerminalKind::Quarantined {
                            run.terminal_tombstone = Some((*outcome, reason));
                        } else {
                            run.terminal_tombstone.get_or_insert((*outcome, reason));
                        }
                    }
                    None => {
                        runs.push(RunRecord {
                            saga_type,
                            started_at: *saga_started_at_millis,
                            terminal_tombstone: Some((*outcome, reason)),
                            quarantined_event: None,
                        });
                    }
                }
                if active == Some((saga_type.as_ref(), *saga_started_at_millis)) {
                    let mut restored = None;
                    while let Some((rt, rs, ridx)) = suspended_open.pop() {
                        if runs[ridx].terminal_tombstone.is_none() {
                            restored = Some((rt, rs, ridx));
                            break;
                        }
                    }
                    if let Some((restored_type, restored_started, restored_idx)) = restored {
                        active = Some((restored_type, restored_started));
                        active_idx = Some(restored_idx);
                        active_closed = false;
                    } else {
                        active_closed = true;
                    }
                }
                segment_has_implicit = false;
                segment_has_start_orphan = false;
                segment_identified = false;
                segment_owner = None;
                segment_mixed_owners = false;
            }
            ParticipantEvent::Quarantined { reason, .. } => {
                // Respect active_closed so a Quarantined event written after Run 1 closed
                // never poisons Run 1 from Completed to Quarantined.
                if !active_closed && let Some(idx) = active_idx.filter(|&idx| idx < runs.len()) {
                    runs[idx].quarantined_event.get_or_insert(reason);
                }
                if active.is_none() {
                    segment_has_implicit = true;
                }
            }
            e if is_identifying_event(e) => {
                segment_identified = true;
                if active.is_none()
                    && let Some(owner) = e.explicit_run_identity()
                {
                    match segment_owner {
                        None => segment_owner = Some(owner),
                        Some(prev) if prev != owner => segment_mixed_owners = true,
                        Some(_) => {}
                    }
                }
                match e {
                    ParticipantEvent::ParticipantReconciliationEvidence {
                        context, reason, ..
                    }
                    | ParticipantEvent::ParticipantEffectReconciliationEvidence {
                        context,
                        reason,
                        ..
                    } if !context.saga_type.is_empty() => {
                        let idx = upsert_run(
                            &mut runs,
                            context.saga_type.as_ref(),
                            context.saga_started_at_millis,
                        );
                        runs[idx].quarantined_event.get_or_insert(reason.as_ref());
                    }
                    ParticipantEvent::AcceptedStepRecorded { context, .. }
                    | ParticipantEvent::AcceptedCompensationRecorded { context, .. }
                    | ParticipantEvent::ParticipantForwardOutcomeRecorded {
                        outcome: ParticipantForwardOutcome { context, .. },
                    }
                    | ParticipantEvent::CompensationRequestRecorded { context, .. }
                    | ParticipantEvent::AcceptedDeadlineRenewed { context, .. }
                        if !context.saga_type.is_empty() =>
                    {
                        let _ = upsert_run(
                            &mut runs,
                            context.saga_type.as_ref(),
                            context.saga_started_at_millis,
                        );
                    }
                    _ => {}
                }
            }
            ParticipantEvent::CompensationCompleted { .. } => {
                if (active.is_none() || active_closed)
                    && compacted_failed_tombstone_owner(entries, index).is_some()
                {
                    // Preserved compacted undo completion for the following Failed tombstone.
                } else if active.is_none() {
                    segment_has_implicit = true;
                }
            }
            ParticipantEvent::StepTriggered { .. }
            | ParticipantEvent::StepExecutionStarted { .. } => {
                if active.is_none() {
                    segment_has_implicit = true;
                } else if active_closed {
                    segment_has_start_orphan = true;
                }
            }
            ParticipantEvent::ParticipantDependencyCompletedRecorded { .. } => {}
            _ => {
                if active.is_none() {
                    segment_has_implicit = true;
                }
            }
        }

        if target_context.is_none() {
            continue;
        }

        // 2. Track target dependency completions, comp request head, forward marker, and evidence.
        if let ParticipantEvent::ParticipantDependencyCompletedRecorded { context, .. } = event
            && same_target_ctx(context)
        {
            completed_dependencies.insert(context.step_name.as_ref());
        }
        if let ParticipantEvent::CompensationRequestRecorded {
            context,
            steps_to_compensate,
            ..
        } = event
            && same_target_ctx(context)
        {
            latest_target_comp_request_head = steps_to_compensate.first().map(AsRef::as_ref);
        }

        let explicit_belongs = match event.run_scope() {
            EventRunScope::Explicit { context } => Some(same_target_ctx(context)),
            EventRunScope::TerminalBoundary {
                saga_type,
                started_at_millis,
                ..
            } => Some(matches_target_run((saga_type, started_at_millis))),
            EventRunScope::RunBoundary { .. } => Some(false),
            EventRunScope::Implicit => match event {
                ParticipantEvent::CompensationCompleted { .. }
                    if active.is_none() || active_closed =>
                {
                    if let Some(owner) = compacted_failed_tombstone_owner(entries, index) {
                        Some(matches_target_run(owner))
                    } else if !saw_run_record && active.is_none() {
                        pre_run_implicit_indices.push(index);
                        Some(false)
                    } else {
                        Some(!active_closed && active.is_some_and(matches_target_run))
                    }
                }
                _ => None,
            },
        };

        match explicit_belongs {
            Some(true) => {
                record_target_seq(&mut target_last_seq, entry.sequence);
                if is_forward_execution_marker(event) {
                    target_forward_execution_recorded = true;
                }
                fold.apply(entry);
            }
            Some(false) => {}
            None => {
                let allow_after_close = !matches!(event, ParticipantEvent::Quarantined { .. });
                if (!active_closed || allow_after_close) && active.is_some_and(matches_target_run) {
                    record_target_seq(&mut target_last_seq, entry.sequence);
                    if !active_closed && is_forward_execution_marker(event) {
                        target_forward_execution_recorded = true;
                    }
                    fold.apply(entry);
                } else if !saw_run_record && active.is_none() {
                    pre_run_implicit_indices.push(index);
                }
            }
        }
    }

    if (active.is_none() && segment_has_implicit && (!segment_identified || segment_mixed_owners))
        || (active_closed && segment_has_start_orphan && !segment_identified)
    {
        has_legacy = true;
    }

    if target_context.is_some() && !saw_run_record && !pre_run_implicit_indices.is_empty() {
        // Re-fold in chronological order when no ParticipantRunRecorded exists (legacy journal).
        let mut merged = EvidenceFold::default();
        let mut pre_iter = pre_run_implicit_indices.iter().copied().peekable();
        for (index, entry) in entries.iter().enumerate() {
            let is_pre = pre_iter.peek().copied() == Some(index);
            if is_pre {
                pre_iter.next();
                merged.apply(entry);
                if !saw_terminal_record && is_forward_execution_marker(&entry.event) {
                    target_forward_execution_recorded = true;
                }
                continue;
            }
            let explicit = match entry.event.run_scope() {
                EventRunScope::Explicit { context } => same_target_ctx(context),
                EventRunScope::TerminalBoundary {
                    saga_type,
                    started_at_millis,
                    ..
                } => matches_target_run((saga_type, started_at_millis)),
                EventRunScope::RunBoundary { .. } => false,
                EventRunScope::Implicit => {
                    matches!(entry.event, ParticipantEvent::CompensationCompleted { .. })
                        && compacted_failed_tombstone_owner(entries, index)
                            .is_some_and(matches_target_run)
                }
            };
            if explicit {
                merged.apply(entry);
            }
        }
        fold = merged;
    }

    JournalAnalysis {
        has_legacy,
        runs,
        active_open_run: (!active_closed).then_some(active).flatten(),
        evidence: fold.evidence,
        completed_dependencies,
        target_forward_execution_recorded,
        target_has_run_record,
        target_last_seq,
        latest_target_comp_request_head,
    }
}

#[cfg(test)]
pub(crate) fn has_legacy_untyped_entries(entries: &[JournalEntry]) -> bool {
    analyze_entries(entries, None).has_legacy
}

impl<T> SagaStateExt for T where T: HasSagaParticipantSupport {}

#[cfg(test)]
mod tests {
    use crate::{
        DeterministicContextBuilder, HasSagaParticipantSupport, InMemoryParticipantStore,
        ParticipantAdmission, ParticipantEvent, ParticipantStore, ParticipantTerminalKind, SagaId,
        SagaParticipantSupport,
    };

    use super::{SagaStateExt, analyze_entries};

    struct DummyParticipant {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
    }

    impl DummyParticipant {
        fn new() -> Self {
            Self {
                saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
            }
        }
    }

    impl HasSagaParticipantSupport for DummyParticipant {
        type Store = InMemoryParticipantStore;

        fn saga_support(&self) -> &crate::SagaParticipantSupport<Self::Store> {
            &self.saga
        }

        fn saga_support_mut(&mut self) -> &mut crate::SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }

    #[test]
    fn prune_removes_all_volatile_metadata_and_preserves_other_sagas() {
        let mut actor = DummyParticipant::new();
        let wf = "wf_a";
        let s1 = SagaId::new(1);
        let s2 = SagaId::new(2);
        for id in [s1, s2] {
            actor
                .saga_support_mut()
                .record_saga_run_start_for_type(wf, id, 100);
            actor.saga_support_mut().latch_terminal_scope(
                wf,
                id,
                crate::ParticipantTerminalKind::Failed,
            );
            let run = actor.saga.ensure_run_state(wf, id);
            run.resolved_steps
                .insert(crate::StepExecutionId::new("one"));
            run.resolved_steps
                .insert(crate::StepExecutionId::new("two"));
            run.dependency_fired = true;
            run.dependency_completions.insert("upstream".into());
        }
        assert_eq!(actor.saga.resolved_workflow_step_count(), 4);
        actor.prune_saga_for_type_strict(wf, s1).unwrap();
        assert_eq!(actor.saga.resolved_workflow_step_count(), 2);
        assert!(!actor.saga.has_resolved_workflow_step_for_type(
            wf,
            s1,
            &crate::StepExecutionId::new("one")
        ));
        assert_eq!(actor.saga.run_started_at_for_type(wf, s1), None);
        assert!(!actor.saga.is_terminal_latched_for_type(wf, s1));
        assert_eq!(actor.saga.terminal_fifo.live_count, 1);
        assert_eq!(actor.saga.terminal_fifo.back_saga_id(), Some(s2));
        assert!(!actor.saga.has_dependency_fired_for_type(wf, s1));
        assert!(actor.saga.dependency_completions_for_type(wf, s1).is_none());
        actor
            .saga_support_mut()
            .clear_in_memory_saga_run_tracking_for_type(wf, s2);
        assert_eq!(actor.saga.resolved_workflow_step_count(), 0);
        assert!(
            actor.saga.is_terminal_latched_for_type(wf, s2),
            "ordinary settlement must preserve durable replay latch cache"
        );
    }

    #[test]
    fn quarantined_latch_is_never_evicted_by_ordinary_terminals() {
        let mut actor = DummyParticipant::new();
        let cap = actor.terminal_latch_retention_limit();
        let pinned_id = SagaId::new(999_999);
        actor.saga_support_mut().latch_terminal_scope(
            "wf",
            pinned_id,
            crate::ParticipantTerminalKind::Quarantined,
        );
        for i in 0..(cap + 5) {
            actor.saga_support_mut().latch_terminal_scope(
                "wf",
                SagaId::new(i as u64 + 1),
                crate::ParticipantTerminalKind::Failed,
            );
        }
        assert!(actor.is_terminal_saga_latched_for_type("wf", pinned_id));
        assert!(actor.saga.terminal_fifo.live_count <= cap);
        assert!(!actor.is_terminal_saga_latched_for_type("wf", SagaId::new(1)));
    }

    #[test]
    fn quarantined_event_without_tombstone_blocks_reuse_and_escalates_completed() {
        let mut actor = DummyParticipant::new();
        let ctx = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(10)
            .build();
        assert!(
            actor
                .admit_participant_event_strict(&ctx)
                .unwrap()
                .is_admitted()
        );
        actor
            .record_event_for_run_strict(
                &ctx,
                ParticipantEvent::Quarantined {
                    reason: "boom".into(),
                    quarantined_at_millis: 50,
                },
            )
            .unwrap();
        let mut next = ctx.clone();
        next.saga_started_at_millis += 1;
        assert!(matches!(
            actor.inspect_participant_event_strict(&next).unwrap(),
            ParticipantAdmission::QuarantinedReuse { .. }
        ));
        assert!(matches!(
            actor.inspect_participant_event_strict(&ctx).unwrap(),
            ParticipantAdmission::TerminalReplay {
                outcome: ParticipantTerminalKind::Quarantined
            }
        ));
        let outcome = super::retain_terminal_saga_with_outcome_strict(
            &mut actor,
            &ctx,
            ParticipantTerminalKind::Completed,
            "late complete",
        )
        .unwrap();
        assert_eq!(outcome, ParticipantTerminalKind::Quarantined);
    }

    #[test]
    fn quarantine_after_closed_run_does_not_poison_run_one() {
        let r1 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(21)
            .build();
        let entries = vec![
            crate::JournalEntry {
                sequence: 1,
                recorded_at_millis: 1,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: r1.saga_started_at_millis,
                    recorded_at_millis: 1,
                },
            },
            crate::JournalEntry {
                sequence: 2,
                recorded_at_millis: 2,
                event: ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: r1.saga_started_at_millis,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 2,
                },
            },
            crate::JournalEntry {
                sequence: 3,
                recorded_at_millis: 3,
                event: ParticipantEvent::Quarantined {
                    reason: "unrelated later error".into(),
                    quarantined_at_millis: 3,
                },
            },
        ];
        let analysis = analyze_entries(&entries, Some(&r1));
        assert!(!analysis.has_legacy);
        assert_eq!(
            analysis.terminal_of(&r1).map(|(k, _)| k),
            Some(ParticipantTerminalKind::Completed)
        );
        assert!(!analysis.evidence.quarantined);
    }

    #[test]
    fn saga_completed_escalates_to_quarantined_on_open_work() {
        let mut actor = DummyParticipant::new();
        let ctx = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(33)
            .build();
        assert!(
            actor
                .admit_participant_event_strict(&ctx)
                .unwrap()
                .is_admitted()
        );
        actor
            .record_event_for_run_strict(
                &ctx,
                ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: 10,
                },
            )
            .unwrap();
        let outcome = super::retain_terminal_saga_with_outcome_strict(
            &mut actor,
            &ctx,
            ParticipantTerminalKind::Completed,
            "premature complete",
        )
        .unwrap();
        assert_eq!(outcome, ParticipantTerminalKind::Quarantined);
    }

    #[test]
    fn forward_execution_scan_stops_at_next_run() {
        let r1 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(7)
            .build();
        let mut r2 = r1.clone();
        r2.saga_started_at_millis += 10;
        let entries = vec![
            crate::JournalEntry {
                sequence: 1,
                recorded_at_millis: 1,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: r1.saga_started_at_millis,
                    recorded_at_millis: 1,
                },
            },
            crate::JournalEntry {
                sequence: 2,
                recorded_at_millis: 2,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r2.saga_type.clone(),
                    saga_started_at_millis: r2.saga_started_at_millis,
                    recorded_at_millis: 2,
                },
            },
            crate::JournalEntry {
                sequence: 3,
                recorded_at_millis: 3,
                event: ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: 3,
                },
            },
        ];
        assert!(!analyze_entries(&entries, Some(&r1)).target_forward_execution_recorded);
        assert!(analyze_entries(&entries, Some(&r2)).target_forward_execution_recorded);
    }

    #[test]
    fn dependency_completed_identifies_segment_and_evidence_clears_flags() {
        let ctx = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(15)
            .build();
        let outcome = crate::ParticipantForwardOutcome {
            context: ctx.clone(),
            output: vec![1],
            saga_input: vec![2],
            compensation_data: vec![3],
            effect: None,
            receipt: None,
            recorded_at_millis: 5,
        };
        let entries = vec![
            crate::JournalEntry {
                sequence: 1,
                recorded_at_millis: 1,
                event: ParticipantEvent::ParticipantDependencyCompletedRecorded {
                    context: ctx.clone(),
                    recorded_at_millis: 1,
                },
            },
            crate::JournalEntry {
                sequence: 2,
                recorded_at_millis: 2,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: ctx.saga_type.clone(),
                    saga_started_at_millis: ctx.saga_started_at_millis,
                    recorded_at_millis: 2,
                },
            },
            crate::JournalEntry {
                sequence: 3,
                recorded_at_millis: 3,
                event: ParticipantEvent::CompensationCompleted {
                    completed_at_millis: 3,
                },
            },
            crate::JournalEntry {
                sequence: 4,
                recorded_at_millis: 4,
                event: ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome },
            },
        ];
        let analysis = analyze_entries(&entries, Some(&ctx));
        assert!(!analysis.has_legacy);
        assert!(!analysis.evidence.undo_completed);
        assert!(analysis.evidence.needs_reconciliation);
    }

    #[test]
    fn multi_workflow_admission_is_isolated_even_on_mixed_entries() {
        let wf_a = DeterministicContextBuilder::default()
            .with_saga_type("wf_a")
            .with_saga_id(5)
            .build();
        let wf_b = DeterministicContextBuilder::default()
            .with_saga_type("wf_b")
            .with_saga_id(5)
            .build();
        let entries = vec![crate::JournalEntry {
            sequence: 1,
            recorded_at_millis: 1,
            event: ParticipantEvent::ParticipantRunRecorded {
                saga_type: wf_a.saga_type.clone(),
                saga_started_at_millis: wf_a.saga_started_at_millis,
                recorded_at_millis: 1,
            },
        }];
        assert!(
            analyze_entries(&entries, Some(&wf_b))
                .inspect_admission(&wf_b)
                .is_admitted()
        );
    }

    #[test]
    fn high_water_error_fails_closed_on_admission() {
        let mut actor = DummyParticipant::new();
        actor.saga.high_water_error = Some("corrupt high water".into());
        let ctx = DeterministicContextBuilder::default().build();
        assert!(actor.inspect_participant_event_strict(&ctx).is_err());
        assert!(actor.admit_participant_event_strict(&ctx).is_err());
    }

    #[test]
    fn completion_requires_quarantine_for_unresolved_undo_and_quarantined_state() {
        let mut evidence = crate::state::ParticipantRunEvidence {
            undo_required: true,
            ..Default::default()
        };
        assert!(evidence.completion_requires_quarantine());
        evidence.undo_completed = true;
        assert!(!evidence.completion_requires_quarantine());
        evidence.quarantined = true;
        assert!(evidence.completion_requires_quarantine());
    }

    #[test]
    fn explicit_forward_marker_after_interleaved_run_or_terminal_is_recorded() {
        let r1 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(88)
            .build();
        let mut r2 = r1.clone();
        r2.saga_started_at_millis += 10;
        let outcome = crate::ParticipantForwardOutcome {
            context: r1.clone(),
            output: vec![1],
            saga_input: vec![2],
            compensation_data: vec![3],
            effect: None,
            receipt: None,
            recorded_at_millis: 5,
        };
        let entries = vec![
            crate::JournalEntry {
                sequence: 1,
                recorded_at_millis: 1,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r2.saga_type.clone(),
                    saga_started_at_millis: r2.saga_started_at_millis,
                    recorded_at_millis: 1,
                },
            },
            crate::JournalEntry {
                sequence: 2,
                recorded_at_millis: 2,
                event: ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r2.saga_type.clone(),
                    saga_started_at_millis: r2.saga_started_at_millis,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 2,
                },
            },
            crate::JournalEntry {
                sequence: 3,
                recorded_at_millis: 3,
                event: ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome },
            },
        ];
        assert!(analyze_entries(&entries, Some(&r1)).target_forward_execution_recorded);
    }

    #[test]
    fn pre_run_implicit_after_dependency_or_other_reconciliation_flags_legacy() {
        let r1 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(91)
            .build();
        let mut r2 = r1.clone();
        r2.saga_started_at_millis += 10;
        let dep_then_implicit = vec![
            crate::JournalEntry {
                sequence: 1,
                recorded_at_millis: 1,
                event: ParticipantEvent::ParticipantDependencyCompletedRecorded {
                    context: r1.clone(),
                    recorded_at_millis: 1,
                },
            },
            crate::JournalEntry {
                sequence: 2,
                recorded_at_millis: 2,
                event: ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: 2,
                },
            },
            crate::JournalEntry {
                sequence: 3,
                recorded_at_millis: 3,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: r1.saga_started_at_millis,
                    recorded_at_millis: 3,
                },
            },
        ];
        assert!(analyze_entries(&dep_then_implicit, Some(&r1)).has_legacy);

        let other_recon_then_implicit = vec![
            crate::JournalEntry {
                sequence: 1,
                recorded_at_millis: 1,
                event: ParticipantEvent::ParticipantReconciliationEvidence {
                    context: r1.clone(),
                    output: vec![],
                    compensation_data: vec![],
                    reason: "other".into(),
                    recorded_at_millis: 1,
                },
            },
            crate::JournalEntry {
                sequence: 2,
                recorded_at_millis: 2,
                event: ParticipantEvent::CompensationStarted {
                    attempt: 1,
                    started_at_millis: 2,
                },
            },
            crate::JournalEntry {
                sequence: 3,
                recorded_at_millis: 3,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r2.saga_type.clone(),
                    saga_started_at_millis: r2.saga_started_at_millis,
                    recorded_at_millis: 3,
                },
            },
        ];
        assert!(analyze_entries(&other_recon_then_implicit, Some(&r2)).has_legacy);
    }

    #[test]
    fn active_run_reuse_fires_even_when_target_already_has_run_record() {
        let r1 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(92)
            .build();
        let mut r2 = r1.clone();
        r2.saga_started_at_millis += 10;
        let entries = vec![
            crate::JournalEntry {
                sequence: 1,
                recorded_at_millis: 1,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: r1.saga_started_at_millis,
                    recorded_at_millis: 1,
                },
            },
            crate::JournalEntry {
                sequence: 2,
                recorded_at_millis: 2,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r2.saga_type.clone(),
                    saga_started_at_millis: r2.saga_started_at_millis,
                    recorded_at_millis: 2,
                },
            },
        ];
        assert!(matches!(
            analyze_entries(&entries, Some(&r2)).inspect_admission(&r2),
            ParticipantAdmission::ActiveRunReuse {
                active_started_at_millis
            } if active_started_at_millis == r1.saga_started_at_millis
        ));
    }

    #[test]
    fn blanket_impl_routes_state_and_storage_through_embedded_support() {
        let participant = DummyParticipant::new();
        let saga_id = SagaId::new(42);
        let ctx = DeterministicContextBuilder::default()
            .with_saga_id(42)
            .with_saga_type("wf")
            .build();

        participant
            .record_event_for_run_strict(
                &ctx,
                ParticipantEvent::StepTriggered {
                    triggering_event: "saga_started".into(),
                    triggered_at_millis: 10,
                },
            )
            .unwrap();
        assert_eq!(
            participant
                .saga_store()
                .read_for_saga_type("wf", saga_id)
                .expect("journal should read")
                .len(),
            1
        );
        assert_eq!(participant.active_saga_count(), 0);
    }

    #[test]
    fn round1_reconciliation_evidence_without_run_record_blocks_newer_run() {
        let actor = DummyParticipant::new();
        let r1 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(301)
            .with_started_at_millis(100)
            .build();
        let r2 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(301)
            .with_started_at_millis(200)
            .build();
        actor
            .retain_reconciliation_evidence_strict(&r1, &[1], &[2], "unreconciled")
            .unwrap();
        assert!(matches!(
            actor.inspect_participant_event_strict(&r2).unwrap(),
            ParticipantAdmission::QuarantinedReuse {
                quarantined_started_at_millis: 100,
                ..
            }
        ));
        assert!(matches!(
            actor.inspect_participant_event_strict(&r1).unwrap(),
            ParticipantAdmission::TerminalReplay {
                outcome: ParticipantTerminalKind::Quarantined
            }
        ));

        let r3 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(302)
            .with_started_at_millis(100)
            .build();
        let r4 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(302)
            .with_started_at_millis(200)
            .build();
        actor
            .retain_effect_reconciliation_evidence_strict(
                &r3,
                &[1],
                &[2],
                Some("eff"),
                Some("rcpt"),
                "effect unreconciled",
            )
            .unwrap();
        assert!(matches!(
            actor.inspect_participant_event_strict(&r4).unwrap(),
            ParticipantAdmission::QuarantinedReuse {
                quarantined_started_at_millis: 100,
                ..
            }
        ));
    }

    #[test]
    fn round1_explicit_only_execution_event_blocks_reuse_and_admits_with_run_header() {
        let actor = DummyParticipant::new();
        let r1 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(303)
            .with_started_at_millis(100)
            .build();
        let r2 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(303)
            .with_started_at_millis(200)
            .build();
        actor
            .record_forward_outcome_strict(&crate::ParticipantForwardOutcome {
                context: r1.clone(),
                output: vec![1],
                saga_input: vec![2],
                compensation_data: vec![3],
                effect: None,
                receipt: None,
                recorded_at_millis: 101,
            })
            .unwrap();
        assert!(matches!(
            actor.inspect_participant_event_strict(&r2).unwrap(),
            ParticipantAdmission::ActiveRunReuse {
                active_started_at_millis: 100
            }
        ));
        // Admitting r1 itself must still append a ParticipantRunRecorded header.
        assert!(
            actor
                .admit_participant_event_strict(&r1)
                .unwrap()
                .is_admitted()
        );
        let entries = actor
            .saga_store()
            .read_for_saga_type("wf", r1.saga_id)
            .unwrap();
        assert!(entries.iter().any(|e| matches!(
            &e.event,
            ParticipantEvent::ParticipantRunRecorded {
                saga_started_at_millis: 100,
                ..
            }
        )));
    }

    #[test]
    fn round1_interleaved_older_run_quarantine_preserves_newer_active_run_slice() {
        let r2 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(304)
            .with_started_at_millis(200)
            .build();
        let r1 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(304)
            .with_started_at_millis(100)
            .build();
        let entries = vec![
            crate::JournalEntry {
                sequence: 1,
                recorded_at_millis: 200,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r2.saga_type.clone(),
                    saga_started_at_millis: 200,
                    recorded_at_millis: 200,
                },
            },
            crate::JournalEntry {
                sequence: 2,
                recorded_at_millis: 201,
                event: ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: 201,
                },
            },
            crate::JournalEntry {
                sequence: 3,
                recorded_at_millis: 202,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    recorded_at_millis: 202,
                },
            },
            crate::JournalEntry {
                sequence: 4,
                recorded_at_millis: 203,
                event: ParticipantEvent::Quarantined {
                    reason: "old run boom".into(),
                    quarantined_at_millis: 203,
                },
            },
            crate::JournalEntry {
                sequence: 5,
                recorded_at_millis: 204,
                event: ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    outcome: ParticipantTerminalKind::Quarantined,
                    reason: "old run boom".into(),
                    recorded_at_millis: 204,
                },
            },
            crate::JournalEntry {
                sequence: 6,
                recorded_at_millis: 205,
                event: ParticipantEvent::StepExecutionCompleted {
                    output: vec![9],
                    compensation_data: vec![8],
                    completed_at_millis: 205,
                },
            },
        ];
        let analysis = analyze_entries(&entries, Some(&r2));
        assert!(!analysis.has_legacy, "must not falsely flag LegacyHistory");
        assert!(
            analysis.evidence.forward_result_recorded,
            "StepExecutionCompleted after closed older run must belong to active Run 200"
        );
        assert_eq!(analysis.evidence.output, &[9]);
        assert!(!analysis.evidence.quarantined);
    }

    #[test]
    fn round2_target_forward_execution_marker_not_cleared_by_late_header_or_polluted_by_other_explicit()
     {
        let r1 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(401)
            .with_started_at_millis(100)
            .build();
        let r2 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(401)
            .with_started_at_millis(200)
            .build();
        let policy = crate::AcceptedStepPolicy::try_new(
            std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(10),
            crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
        )
        .unwrap();

        // Case A: explicit marker before ParticipantRunRecorded for r1 must NOT be cleared.
        let before_header = vec![
            crate::JournalEntry {
                sequence: 1,
                recorded_at_millis: 100,
                event: ParticipantEvent::AcceptedStepRecorded {
                    context: r1.clone(),
                    participant_id: "p".into(),
                    execution_id: crate::StepExecutionId::new("e1"),
                    idle_timeout_millis: policy.idle_timeout.as_millis() as u64,
                    hard_timeout_millis: policy.hard_timeout.as_millis() as u64,
                    timeout_outcome: policy.timeout_outcome.clone(),
                    saga_input: vec![],
                    compensation_data: vec![],
                    accepted_at_millis: 100,
                    deadline_at_millis: 1100,
                    hard_deadline_at_millis: 10100,
                },
            },
            crate::JournalEntry {
                sequence: 2,
                recorded_at_millis: 101,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    recorded_at_millis: 101,
                },
            },
        ];
        assert!(
            analyze_entries(&before_header, Some(&r1)).target_forward_execution_recorded,
            "ParticipantRunRecorded must not clear prior explicit forward marker"
        );

        // Case B: explicit marker belonging to r2 inside r1's open slice must NOT pollute r1.
        let polluted_slice = vec![
            crate::JournalEntry {
                sequence: 1,
                recorded_at_millis: 100,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    recorded_at_millis: 100,
                },
            },
            crate::JournalEntry {
                sequence: 2,
                recorded_at_millis: 200,
                event: ParticipantEvent::ParticipantForwardOutcomeRecorded {
                    outcome: crate::ParticipantForwardOutcome {
                        context: r2.clone(),
                        output: vec![1],
                        saga_input: vec![],
                        compensation_data: vec![],
                        effect: None,
                        receipt: None,
                        recorded_at_millis: 200,
                    },
                },
            },
        ];
        assert!(
            !analyze_entries(&polluted_slice, Some(&r1)).target_forward_execution_recorded,
            "other run's explicit marker must not pollute r1's forward marker"
        );

        // Case C: explicit AcceptedStepRecorded alone counts as forward execution marker.
        let accepted_only = vec![crate::JournalEntry {
            sequence: 1,
            recorded_at_millis: 100,
            event: ParticipantEvent::AcceptedStepRecorded {
                context: r1.clone(),
                participant_id: "p".into(),
                execution_id: crate::StepExecutionId::new("e2"),
                idle_timeout_millis: 1000,
                hard_timeout_millis: 10000,
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                saga_input: vec![],
                compensation_data: vec![],
                accepted_at_millis: 100,
                deadline_at_millis: 1100,
                hard_deadline_at_millis: 10100,
            },
        }];
        assert!(
            analyze_entries(&accepted_only, Some(&r1)).target_forward_execution_recorded,
            "AcceptedStepRecorded must be treated as a forward execution marker"
        );
    }

    #[test]
    fn round2_retain_terminal_preserves_completed_on_late_failed_and_escalates_failed_with_effect()
    {
        let mut actor = DummyParticipant::new();
        let c1 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(402)
            .with_started_at_millis(100)
            .build();
        actor.admit_participant_event_strict(&c1).unwrap();
        actor
            .record_forward_outcome_strict(&crate::ParticipantForwardOutcome {
                context: c1.clone(),
                output: vec![1],
                saga_input: vec![],
                compensation_data: vec![9],
                effect: Some("charge".into()),
                receipt: Some("r1".into()),
                recorded_at_millis: 101,
            })
            .unwrap();
        actor
            .retain_terminal_saga_strict(&c1, ParticipantTerminalKind::Completed, "done")
            .unwrap();
        // Late Failed on a Completed run with business effect MUST stay Completed, not Quarantined.
        let outcome = super::retain_terminal_saga_with_outcome_strict(
            &mut actor,
            &c1,
            ParticipantTerminalKind::Failed,
            "late failed",
        )
        .unwrap();
        assert_eq!(outcome, ParticipantTerminalKind::Completed);
        assert_eq!(
            actor.terminal_run_outcome_strict(&c1).unwrap(),
            Some(ParticipantTerminalKind::Completed)
        );

        // Failed tombstone followed by late unreversed forward effect + late Completed MUST escalate to Quarantined.
        let c2 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(403)
            .with_started_at_millis(100)
            .build();
        actor.admit_participant_event_strict(&c2).unwrap();
        actor
            .retain_terminal_saga_strict(&c2, ParticipantTerminalKind::Failed, "failed early")
            .unwrap();
        actor
            .record_forward_outcome_strict(&crate::ParticipantForwardOutcome {
                context: c2.clone(),
                output: vec![2],
                saga_input: vec![],
                compensation_data: vec![8],
                effect: Some("charge".into()),
                receipt: Some("r2".into()),
                recorded_at_millis: 105,
            })
            .unwrap();
        let outcome2 = super::retain_terminal_saga_with_outcome_strict(
            &mut actor,
            &c2,
            ParticipantTerminalKind::Completed,
            "late completed",
        )
        .unwrap();
        assert_eq!(outcome2, ParticipantTerminalKind::Quarantined);
    }

    #[test]
    fn round2_suspended_open_skips_closed_runs_and_tracks_active_open_run() {
        let r2 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(404)
            .with_started_at_millis(200)
            .build();
        let r1 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(404)
            .with_started_at_millis(100)
            .build();
        let entries = vec![
            crate::JournalEntry {
                sequence: 1,
                recorded_at_millis: 200,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r2.saga_type.clone(),
                    saga_started_at_millis: 200,
                    recorded_at_millis: 200,
                },
            },
            // Interleaved older r1 pushes r2 onto suspended_open.
            crate::JournalEntry {
                sequence: 2,
                recorded_at_millis: 201,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    recorded_at_millis: 201,
                },
            },
            // r2 closes out-of-band while r1 is active!
            crate::JournalEntry {
                sequence: 3,
                recorded_at_millis: 202,
                event: ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r2.saga_type.clone(),
                    saga_started_at_millis: 200,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "r2 done".into(),
                    recorded_at_millis: 202,
                },
            },
            // Now r1 closes; suspended_open must NOT reopen already-closed r2!
            crate::JournalEntry {
                sequence: 4,
                recorded_at_millis: 203,
                event: ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "r1 done".into(),
                    recorded_at_millis: 203,
                },
            },
        ];
        let analysis = analyze_entries(&entries, Some(&r2));
        assert_eq!(analysis.active_open_run, None);

        // Also ensure re-recording r1 while r2 is suspended doesn't duplicate/corrupt stack.
        let reopen_entries = vec![
            crate::JournalEntry {
                sequence: 1,
                recorded_at_millis: 200,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r2.saga_type.clone(),
                    saga_started_at_millis: 200,
                    recorded_at_millis: 200,
                },
            },
            crate::JournalEntry {
                sequence: 2,
                recorded_at_millis: 201,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    recorded_at_millis: 201,
                },
            },
            crate::JournalEntry {
                sequence: 3,
                recorded_at_millis: 202,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r2.saga_type.clone(),
                    saga_started_at_millis: 200,
                    recorded_at_millis: 202,
                },
            },
        ];
        let a2 = analyze_entries(&reopen_entries, Some(&r2));
        assert_eq!(a2.active_open_run, Some(("wf", 200)));
    }

    #[test]
    fn round2_dependency_completed_does_not_suppress_legacy_and_mismatched_owner_flags_legacy() {
        let r1 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(405)
            .with_started_at_millis(100)
            .build();
        let r2 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(405)
            .with_started_at_millis(200)
            .build();

        // Case A: DependencyCompleted + implicit event + TerminalRecorded must flag LegacyHistory.
        let dep_entries = vec![
            crate::JournalEntry {
                sequence: 1,
                recorded_at_millis: 100,
                event: ParticipantEvent::ParticipantDependencyCompletedRecorded {
                    context: r1.clone(),
                    recorded_at_millis: 100,
                },
            },
            crate::JournalEntry {
                sequence: 2,
                recorded_at_millis: 101,
                event: ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: 101,
                },
            },
            crate::JournalEntry {
                sequence: 3,
                recorded_at_millis: 102,
                event: ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 102,
                },
            },
        ];
        assert!(
            analyze_entries(&dep_entries, Some(&r1)).has_legacy,
            "ParticipantDependencyCompletedRecorded must not suppress LegacyHistory before terminal"
        );

        // Case B: Implicit event owned by r1 closed by r2's terminal must flag LegacyHistory.
        let mismatch_entries = vec![
            crate::JournalEntry {
                sequence: 1,
                recorded_at_millis: 100,
                event: ParticipantEvent::ParticipantForwardOutcomeRecorded {
                    outcome: crate::ParticipantForwardOutcome {
                        context: r1.clone(),
                        output: vec![1],
                        saga_input: vec![],
                        compensation_data: vec![],
                        effect: None,
                        receipt: None,
                        recorded_at_millis: 100,
                    },
                },
            },
            crate::JournalEntry {
                sequence: 2,
                recorded_at_millis: 101,
                event: ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: 101,
                },
            },
            crate::JournalEntry {
                sequence: 3,
                recorded_at_millis: 200,
                event: ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r2.saga_type.clone(),
                    saga_started_at_millis: 200,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "r2 done".into(),
                    recorded_at_millis: 200,
                },
            },
        ];
        assert!(
            analyze_entries(&mismatch_entries, Some(&r2)).has_legacy,
            "mismatched segment_owner at ParticipantTerminalRecorded must flag LegacyHistory"
        );
    }

    #[test]
    fn round3_state_ext_admission_and_retain_terminal_respect_unpersisted_fence() {
        use crate::{JournalEntry, SagaContext};
        struct ToggleStore {
            inner: InMemoryParticipantStore,
            fail: std::sync::Arc<std::sync::atomic::AtomicBool>,
        }
        impl ParticipantStore for ToggleStore {
            fn append_for_run(
                &self,
                c: &SagaContext,
                e: ParticipantEvent,
            ) -> Result<u64, crate::JournalError> {
                if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(crate::JournalError::Storage("down".into()));
                }
                self.inner.append_for_run(c, e)
            }
            fn append_batch_for_run(
                &self,
                c: &SagaContext,
                e: Vec<ParticipantEvent>,
            ) -> Result<Vec<u64>, crate::JournalError> {
                if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(crate::JournalError::Storage("down".into()));
                }
                self.inner.append_batch_for_run(c, e)
            }
            fn append_batch_for_run_if_unchanged(
                &self,
                c: &SagaContext,
                expected_last_seq: Option<u64>,
                e: Vec<ParticipantEvent>,
            ) -> Result<Option<Vec<u64>>, crate::JournalError> {
                if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(crate::JournalError::Storage("down".into()));
                }
                self.inner
                    .append_batch_for_run_if_unchanged(c, expected_last_seq, e)
            }
            fn read_for_saga_type(
                &self,
                t: &str,
                id: SagaId,
            ) -> Result<Vec<JournalEntry>, crate::JournalError> {
                if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(crate::JournalError::Storage("down".into()));
                }
                self.inner.read_for_saga_type(t, id)
            }
            fn prune_for_saga_type(&self, t: &str, id: SagaId) -> Result<(), crate::JournalError> {
                self.inner.prune_for_saga_type(t, id)
            }
            fn check_and_mark_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<bool, crate::JournalError> {
                self.inner.check_and_mark_for_run(c, k)
            }
            fn is_processed_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<bool, crate::JournalError> {
                self.inner.is_processed_for_run(c, k)
            }
            fn mark_processed_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<(), crate::JournalError> {
                self.inner.mark_processed_for_run(c, k)
            }
            fn remove_processed_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<(), crate::JournalError> {
                self.inner.remove_processed_for_run(c, k)
            }
            fn list_sagas(&self) -> Result<Vec<SagaId>, crate::JournalError> {
                self.inner.list_sagas()
            }
            fn admit_and_record_intent(
                &self,
                c: &SagaContext,
                k: &str,
                t: &str,
            ) -> Result<crate::StoreAdmission, crate::JournalError> {
                self.inner.admit_and_record_intent(c, k, t)
            }
            fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, crate::JournalError> {
                self.inner.unresolved_saga_ids()
            }
            fn compact_terminal_detail(&self, l: usize) -> Result<usize, crate::JournalError> {
                self.inner.compact_terminal_detail(l)
            }
            fn prune_resolved_before(
                &self,
                c: u64,
                l: usize,
            ) -> Result<usize, crate::JournalError> {
                self.inner.prune_resolved_before(c, l)
            }
            fn max_run_start_millis(&self) -> Result<u64, crate::JournalError> {
                self.inner.max_run_start_millis()
            }
        }
        struct ToggleActor {
            saga: SagaParticipantSupport<ToggleStore>,
            fail: std::sync::Arc<std::sync::atomic::AtomicBool>,
        }
        impl HasSagaParticipantSupport for ToggleActor {
            type Store = ToggleStore;
            fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
                &self.saga
            }
            fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
                &mut self.saga
            }
        }

        let fail = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut actor = ToggleActor {
            saga: SagaParticipantSupport::new(ToggleStore {
                inner: InMemoryParticipantStore::new(),
                fail: std::sync::Arc::clone(&fail),
            }),
            fail,
        };
        let r1 = DeterministicContextBuilder::default()
            .with_saga_id(771)
            .with_saga_type("wf")
            .with_step_name("step_a")
            .with_started_at_millis(100)
            .build();
        let r2 = DeterministicContextBuilder::default()
            .with_saga_id(771)
            .with_saga_type("wf")
            .with_step_name("step_a")
            .with_started_at_millis(200)
            .build();

        // Trigger unpersisted quarantine fence on Run 1 via store failure.
        actor.fail.store(true, std::sync::atomic::Ordering::SeqCst);
        let _ = actor.saga.quarantine_support_run(
            &r1,
            "outage_fence",
            105,
            crate::support::QuarantinePersistOptions {
                loaded_entries: None,
                loaded_analysis: None,
                include_terminal_tombstone: true,
                resolved_execution_id: None,
                strict_persistence: false,
                override_completed: false,
                log_event_prefix: "round3_test",
            },
        );
        assert!(
            actor
                .saga
                .has_unpersisted_quarantine_for_type("wf", r1.saga_id)
        );

        // Clear fault; public admission must honor the unpersisted fence without writing r2.
        actor.fail.store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(matches!(
            actor.inspect_participant_event_strict(&r2).unwrap(),
            ParticipantAdmission::QuarantinedReuse { .. }
        ));
        assert!(matches!(
            actor.admit_participant_event_strict(&r2).unwrap(),
            ParticipantAdmission::QuarantinedReuse { .. }
        ));
        let entries = actor
            .saga_store()
            .read_for_saga_type("wf", r2.saga_id)
            .unwrap();
        assert!(
            !analyze_entries(&entries, Some(&r2)).target_has_run_record,
            "admit_participant_event_strict must NOT write ParticipantRunRecorded(r2) behind unpersisted fence"
        );

        // retain_terminal_saga_strict(&r1, Completed, "done") must escalate to Quarantined and clear the fence.
        actor
            .retain_terminal_saga_strict(&r1, ParticipantTerminalKind::Completed, "done")
            .unwrap();
        assert!(
            !actor
                .saga
                .has_unpersisted_quarantine_for_type("wf", r1.saga_id),
            "fence must clear once ParticipantTerminalRecorded(Quarantined) commits"
        );
        let entries = actor
            .saga_store()
            .read_for_saga_type("wf", r1.saga_id)
            .unwrap();
        assert_eq!(
            analyze_entries(&entries, Some(&r1))
                .tombstone_of(&r1)
                .map(|(k, _)| k),
            Some(ParticipantTerminalKind::Quarantined)
        );
    }

    #[test]
    fn round4_retain_terminal_clears_speculative_fence_and_sticky_quarantine() {
        let mut actor = DummyParticipant::new();
        let r1 = DeterministicContextBuilder::default()
            .with_saga_id(781)
            .with_saga_type("wf")
            .with_step_name("step_a")
            .with_started_at_millis(100)
            .build();
        let r2 = DeterministicContextBuilder::default()
            .with_saga_id(781)
            .with_saga_type("wf")
            .with_step_name("step_a")
            .with_started_at_millis(200)
            .build();
        assert!(
            actor
                .admit_participant_event_strict(&r1)
                .unwrap()
                .is_admitted()
        );
        actor
            .retain_terminal_saga_strict(&r1, ParticipantTerminalKind::Completed, "r1 done")
            .unwrap();

        // Install speculative fence on durably Completed Run 1.
        actor
            .saga
            .apply_volatile_quarantine("wf", r1.saga_id, "spec r1", 105, Some(100), None);
        actor
            .saga
            .ensure_run_state("wf", r1.saga_id)
            .record_unpersisted_fence(r1.clone(), "spec r1".into(), 105, false);

        assert!(
            actor
                .admit_participant_event_strict(&r2)
                .unwrap()
                .is_admitted()
        );
        actor
            .retain_terminal_saga_strict(&r2, ParticipantTerminalKind::Completed, "r2 done")
            .unwrap();
        let run = actor
            .saga
            .run_state("wf", r2.saga_id)
            .expect("run state exists");
        assert!(
            !run.has_unpersisted_fence(),
            "speculative fence on Completed R1 must clear when R2 completes"
        );
        assert!(
            !run.is_quarantined(),
            "sticky run.quarantined must be cleared"
        );
        assert_eq!(
            run.terminal_latch,
            Some(crate::ParticipantTerminalKind::Completed),
            "run.terminal_latch must be Completed for completed R2"
        );
    }

    #[test]
    fn round4_prune_saga_for_type_strict_preserves_volatile_state_on_store_failure() {
        use crate::{JournalEntry, SagaContext};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        struct FailPruneStore {
            inner: InMemoryParticipantStore,
            fail_prune: Arc<AtomicBool>,
        }
        impl ParticipantStore for FailPruneStore {
            fn append_for_run(
                &self,
                c: &SagaContext,
                e: ParticipantEvent,
            ) -> Result<u64, crate::JournalError> {
                self.inner.append_for_run(c, e)
            }
            fn append_batch_for_run(
                &self,
                c: &SagaContext,
                e: Vec<ParticipantEvent>,
            ) -> Result<Vec<u64>, crate::JournalError> {
                self.inner.append_batch_for_run(c, e)
            }
            fn append_batch_for_run_if_unchanged(
                &self,
                c: &SagaContext,
                expected_last_seq: Option<u64>,
                e: Vec<ParticipantEvent>,
            ) -> Result<Option<Vec<u64>>, crate::JournalError> {
                self.inner
                    .append_batch_for_run_if_unchanged(c, expected_last_seq, e)
            }
            fn read_for_saga_type(
                &self,
                t: &str,
                id: SagaId,
            ) -> Result<Vec<JournalEntry>, crate::JournalError> {
                self.inner.read_for_saga_type(t, id)
            }
            fn prune_for_saga_type(&self, t: &str, id: SagaId) -> Result<(), crate::JournalError> {
                if self.fail_prune.load(Ordering::SeqCst) {
                    return Err(crate::JournalError::Storage("prune down".into()));
                }
                self.inner.prune_for_saga_type(t, id)
            }
            fn check_and_mark_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<bool, crate::JournalError> {
                self.inner.check_and_mark_for_run(c, k)
            }
            fn is_processed_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<bool, crate::JournalError> {
                self.inner.is_processed_for_run(c, k)
            }
            fn mark_processed_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<(), crate::JournalError> {
                self.inner.mark_processed_for_run(c, k)
            }
            fn remove_processed_for_run(
                &self,
                c: &SagaContext,
                k: &str,
            ) -> Result<(), crate::JournalError> {
                self.inner.remove_processed_for_run(c, k)
            }
            fn list_sagas(&self) -> Result<Vec<SagaId>, crate::JournalError> {
                self.inner.list_sagas()
            }
            fn admit_and_record_intent(
                &self,
                c: &SagaContext,
                k: &str,
                t: &str,
            ) -> Result<crate::StoreAdmission, crate::JournalError> {
                self.inner.admit_and_record_intent(c, k, t)
            }
            fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, crate::JournalError> {
                self.inner.unresolved_saga_ids()
            }
            fn compact_terminal_detail(&self, l: usize) -> Result<usize, crate::JournalError> {
                self.inner.compact_terminal_detail(l)
            }
            fn prune_resolved_before(
                &self,
                c: u64,
                l: usize,
            ) -> Result<usize, crate::JournalError> {
                self.inner.prune_resolved_before(c, l)
            }
            fn max_run_start_millis(&self) -> Result<u64, crate::JournalError> {
                self.inner.max_run_start_millis()
            }
        }
        struct PruneActor {
            saga: SagaParticipantSupport<FailPruneStore>,
        }
        impl HasSagaParticipantSupport for PruneActor {
            type Store = FailPruneStore;
            fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
                &self.saga
            }
            fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
                &mut self.saga
            }
        }

        let fail_prune = Arc::new(AtomicBool::new(true));
        let mut actor = PruneActor {
            saga: SagaParticipantSupport::new(FailPruneStore {
                inner: InMemoryParticipantStore::new(),
                fail_prune: Arc::clone(&fail_prune),
            }),
        };
        let ctx = DeterministicContextBuilder::default()
            .with_saga_id(782)
            .with_saga_type("wf")
            .with_step_name("step_a")
            .with_started_at_millis(100)
            .build();
        actor
            .saga
            .ensure_run_state("wf", ctx.saga_id)
            .record_unpersisted_fence(ctx.clone(), "fence".into(), 100, true);
        actor.saga.set_accepted_step(
            "wf",
            ctx.saga_id,
            crate::support::AcceptedWorkflowStep {
                context: ctx.clone(),
                participant_id: "p".into(),
                execution_id: crate::StepExecutionId::new("exec_782"),
                policy: crate::AcceptedStepPolicy {
                    idle_timeout: std::time::Duration::from_secs(10),
                    hard_timeout: std::time::Duration::from_secs(60),
                    timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                },
                saga_input: vec![],
                compensation_data: vec![],
                accepted_at_millis: 100,
                deadline_at_millis: 10_100,
                hard_deadline_at_millis: 60_100,
            },
        );

        assert!(actor.prune_saga_for_type_strict("wf", ctx.saga_id).is_err());
        assert!(
            actor
                .saga
                .has_unpersisted_quarantine_for_type("wf", ctx.saga_id),
            "failing prune must preserve unpersisted_quarantine_fence"
        );
        assert!(
            actor
                .saga
                .accepted_step_for_type("wf", ctx.saga_id)
                .is_some(),
            "failing prune must preserve active accepted_step"
        );

        fail_prune.store(false, Ordering::SeqCst);
        actor.prune_saga_for_type_strict("wf", ctx.saga_id).unwrap();
        assert!(actor.saga.run_state("wf", ctx.saga_id).is_none());
    }

    #[test]
    fn round4_admission_merges_unpersisted_fence_over_non_admitted_results() {
        let mut actor = DummyParticipant::new();
        let r0 = DeterministicContextBuilder::default()
            .with_saga_id(783)
            .with_saga_type("wf")
            .with_step_name("step_a")
            .with_started_at_millis(50)
            .build();
        let r1 = DeterministicContextBuilder::default()
            .with_saga_id(783)
            .with_saga_type("wf")
            .with_step_name("step_a")
            .with_started_at_millis(100)
            .build();
        let r2 = DeterministicContextBuilder::default()
            .with_saga_id(783)
            .with_saga_type("wf")
            .with_step_name("step_a")
            .with_started_at_millis(200)
            .build();

        // Case A: Completed R1 with escalate_completed: true -> TerminalReplay { Quarantined }; false -> Completed.
        assert!(
            actor
                .admit_participant_event_strict(&r0)
                .unwrap()
                .is_admitted()
        );
        actor
            .retain_terminal_saga_strict(&r0, ParticipantTerminalKind::Completed, "r0 done")
            .unwrap();
        assert!(
            actor
                .admit_participant_event_strict(&r1)
                .unwrap()
                .is_admitted()
        );
        actor
            .retain_terminal_saga_strict(&r1, ParticipantTerminalKind::Completed, "r1 done")
            .unwrap();

        actor
            .saga
            .ensure_run_state("wf", r1.saga_id)
            .record_unpersisted_fence(r1.clone(), "spec".into(), 105, false);
        assert_eq!(
            actor.inspect_participant_event_strict(&r1).unwrap(),
            ParticipantAdmission::TerminalReplay {
                outcome: ParticipantTerminalKind::Completed
            }
        );
        assert_eq!(
            actor.admit_participant_event_strict(&r1).unwrap(),
            ParticipantAdmission::TerminalReplay {
                outcome: ParticipantTerminalKind::Completed
            }
        );

        actor
            .saga
            .ensure_run_state("wf", r1.saga_id)
            .record_unpersisted_fence(r1.clone(), "auth".into(), 105, true);
        assert_eq!(
            actor.inspect_participant_event_strict(&r1).unwrap(),
            ParticipantAdmission::TerminalReplay {
                outcome: ParticipantTerminalKind::Quarantined
            }
        );
        assert_eq!(
            actor.admit_participant_event_strict(&r1).unwrap(),
            ParticipantAdmission::TerminalReplay {
                outcome: ParticipantTerminalKind::Quarantined
            }
        );

        // Case C: Older completed R0(50) + fence on R1(100) -> R0 stays TerminalReplay { Completed }.
        assert_eq!(
            actor.inspect_participant_event_strict(&r0).unwrap(),
            ParticipantAdmission::TerminalReplay {
                outcome: ParticipantTerminalKind::Completed
            }
        );
        assert_eq!(
            actor.admit_participant_event_strict(&r0).unwrap(),
            ParticipantAdmission::TerminalReplay {
                outcome: ParticipantTerminalKind::Completed
            }
        );

        // Case B: Open R1 + fence -> R2 gets QuarantinedReuse instead of ActiveRunReuse.
        let mut actor_b = DummyParticipant::new();
        let b1 = DeterministicContextBuilder::default()
            .with_saga_id(784)
            .with_saga_type("wf")
            .with_step_name("step_a")
            .with_started_at_millis(100)
            .build();
        let b2 = DeterministicContextBuilder::default()
            .with_saga_id(784)
            .with_saga_type("wf")
            .with_step_name("step_a")
            .with_started_at_millis(200)
            .build();
        assert!(
            actor_b
                .admit_participant_event_strict(&b1)
                .unwrap()
                .is_admitted()
        );
        actor_b
            .saga
            .ensure_run_state("wf", b1.saga_id)
            .record_unpersisted_fence(b1.clone(), "open fence".into(), 105, false);
        assert!(matches!(
            actor_b.inspect_participant_event_strict(&b2).unwrap(),
            ParticipantAdmission::QuarantinedReuse { .. }
        ));
        assert!(matches!(
            actor_b.admit_participant_event_strict(&b2).unwrap(),
            ParticipantAdmission::QuarantinedReuse { .. }
        ));
        let _ = r2;
    }

    #[test]
    fn round5_retain_terminal_respects_secondary_unpersisted_fence() {
        let mut actor = DummyParticipant::new();
        let r1 = DeterministicContextBuilder::default()
            .with_saga_id(785)
            .with_saga_type("wf")
            .with_step_name("step_a")
            .with_started_at_millis(100)
            .build();
        let r2 = DeterministicContextBuilder::default()
            .with_saga_id(785)
            .with_saga_type("wf")
            .with_step_name("step_a")
            .with_started_at_millis(200)
            .build();
        assert!(
            actor
                .admit_participant_event_strict(&r1)
                .unwrap()
                .is_admitted()
        );
        actor
            .retain_terminal_saga_strict(&r1, ParticipantTerminalKind::Completed, "r1 done")
            .unwrap();
        assert!(
            actor
                .admit_participant_event_strict(&r2)
                .unwrap()
                .is_admitted()
        );
        {
            let run = actor.saga.ensure_run_state("wf", r2.saga_id);
            run.record_unpersisted_fence(r1, "spec r1".into(), 105, false);
            run.record_unpersisted_fence(r2.clone(), "auth r2".into(), 205, true);
        }

        let outcome = super::retain_terminal_saga_with_outcome_strict(
            &mut actor,
            &r2,
            ParticipantTerminalKind::Completed,
            "r2 done",
        )
        .unwrap();
        assert_eq!(
            outcome,
            ParticipantTerminalKind::Quarantined,
            "authoritative secondary fence on R2 must escalate R2 terminal to Quarantined"
        );
        assert_eq!(
            actor.terminal_run_outcome_strict(&r2).unwrap(),
            Some(ParticipantTerminalKind::Quarantined)
        );
        let run = actor.saga.run_state("wf", r2.saga_id).expect("run exists");
        assert!(!run.has_unpersisted_fence());
    }

    #[test]
    fn round6_retain_terminal_respects_earlier_run_quarantine() {
        let mk_ctx = |sid: u64, ts: u64| {
            DeterministicContextBuilder::default()
                .with_saga_id(sid)
                .with_saga_type("wf")
                .with_step_name("step_a")
                .with_started_at_millis(ts)
                .build()
        };

        // Case A: durable R1 quarantined -> retain_terminal_saga_strict(&R2, Completed) escalates to Quarantined.
        let mut actor_a = DummyParticipant::new();
        let a1 = mk_ctx(790, 100);
        let a2 = mk_ctx(790, 200);
        assert!(
            actor_a
                .admit_participant_event_strict(&a1)
                .unwrap()
                .is_admitted()
        );
        actor_a
            .retain_terminal_saga_strict(&a1, ParticipantTerminalKind::Quarantined, "r1 q")
            .unwrap();
        actor_a
            .record_event_for_run_strict(
                &a2,
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: a2.saga_type.clone(),
                    saga_started_at_millis: 200,
                    recorded_at_millis: 200,
                },
            )
            .unwrap();
        actor_a
            .retain_terminal_saga_strict(&a2, ParticipantTerminalKind::Completed, "r2 done")
            .unwrap();
        assert_eq!(
            actor_a.terminal_run_outcome_strict(&a2).unwrap(),
            Some(ParticipantTerminalKind::Quarantined)
        );

        // Case B: unpersisted R1 fence -> retain_terminal_saga_strict(&R2, Completed) escalates to Quarantined without clearing R1's fence.
        let mut actor_b = DummyParticipant::new();
        let b1 = mk_ctx(791, 100);
        let b2 = mk_ctx(791, 200);
        assert!(
            actor_b
                .admit_participant_event_strict(&b1)
                .unwrap()
                .is_admitted()
        );
        actor_b
            .retain_terminal_saga_strict(&b1, ParticipantTerminalKind::Failed, "r1 failed")
            .unwrap();
        assert!(
            actor_b
                .admit_participant_event_strict(&b2)
                .unwrap()
                .is_admitted()
        );
        actor_b
            .saga
            .ensure_run_state("wf", b1.saga_id)
            .record_unpersisted_fence(b1, "r1 unpersisted".into(), 105, false);
        actor_b
            .retain_terminal_saga_strict(&b2, ParticipantTerminalKind::Completed, "r2 done")
            .unwrap();
        assert_eq!(
            actor_b.terminal_run_outcome_strict(&b2).unwrap(),
            Some(ParticipantTerminalKind::Quarantined)
        );
        let run_b = actor_b
            .saga
            .run_state("wf", b2.saga_id)
            .expect("run exists");
        assert_eq!(
            run_b
                .earliest_unpersisted_fence()
                .map(|f| f.context.saga_started_at_millis),
            Some(100),
            "escalating R2 must not clear R1's unpersisted fence"
        );

        // Case C: regression guard: R0 Completed, R1 Quarantined -> retain_terminal_saga_strict(&R0, Completed) stays Completed.
        let mut actor_c = DummyParticipant::new();
        let c0 = mk_ctx(792, 50);
        let c1 = mk_ctx(792, 100);
        assert!(
            actor_c
                .admit_participant_event_strict(&c0)
                .unwrap()
                .is_admitted()
        );
        actor_c
            .retain_terminal_saga_strict(&c0, ParticipantTerminalKind::Completed, "c0 done")
            .unwrap();
        assert!(
            actor_c
                .admit_participant_event_strict(&c1)
                .unwrap()
                .is_admitted()
        );
        actor_c
            .retain_terminal_saga_strict(&c1, ParticipantTerminalKind::Quarantined, "c1 q")
            .unwrap();
        actor_c
            .retain_terminal_saga_strict(&c0, ParticipantTerminalKind::Completed, "c0 replay")
            .unwrap();
        assert_eq!(
            actor_c.terminal_run_outcome_strict(&c0).unwrap(),
            Some(ParticipantTerminalKind::Completed)
        );
    }

    #[test]
    fn retain_terminal_saga_strict_clears_ordinary_run_tracking_and_keeps_quarantined() {
        let policy = crate::AcceptedStepPolicy {
            idle_timeout: std::time::Duration::from_secs(1),
            hard_timeout: std::time::Duration::from_secs(10),
            timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
        };
        let run_accepted_and_completed = |actor: &mut DummyParticipant, saga_id: u64| {
            let ctx = DeterministicContextBuilder::default()
                .with_saga_type("wf")
                .with_saga_id(saga_id)
                .with_started_at_millis(100)
                .build();
            let exec_id = crate::StepExecutionId::new(format!("exec-{saga_id}"));
            let now = actor.now_millis();
            actor
                .accept_step(
                    ctx.clone(),
                    "worker".into(),
                    exec_id.clone(),
                    policy.clone(),
                    vec![1],
                    vec![2],
                    now,
                )
                .unwrap();
            let _ = actor
                .accepted_step(&ctx.saga_type, ctx.saga_id, exec_id)
                .complete(crate::AcceptedStepCompletion {
                    completed_at_millis: now,
                    output: vec![3],
                    compensation_data: vec![4],
                })
                .unwrap();
            ctx
        };

        // Completed: latched, not active, count 0, ids empty.
        let mut completed_actor = DummyParticipant::new();
        let completed_ctx = run_accepted_and_completed(&mut completed_actor, 901);
        assert!(completed_actor.is_saga_active_for_type("wf", completed_ctx.saga_id));
        completed_actor
            .retain_terminal_saga_strict(&completed_ctx, ParticipantTerminalKind::Completed, "done")
            .unwrap();
        assert!(
            completed_actor
                .saga_support()
                .is_terminal_latched_for_type("wf", completed_ctx.saga_id)
        );
        assert!(!completed_actor.is_saga_active_for_type("wf", completed_ctx.saga_id));
        assert_eq!(completed_actor.active_saga_count(), 0);
        assert!(completed_actor.active_saga_ids().is_empty());

        // Failed: latched, not active, count 0, ids empty.
        let mut failed_actor = DummyParticipant::new();
        let failed_ctx = run_accepted_and_completed(&mut failed_actor, 902);
        failed_actor
            .retain_terminal_saga_strict(&failed_ctx, ParticipantTerminalKind::Failed, "boom")
            .unwrap();
        assert!(
            failed_actor
                .saga_support()
                .is_terminal_latched_for_type("wf", failed_ctx.saga_id)
        );
        assert!(!failed_actor.is_saga_active_for_type("wf", failed_ctx.saga_id));
        assert_eq!(failed_actor.active_saga_count(), 0);
        assert!(failed_actor.active_saga_ids().is_empty());

        // Quarantined: latched and retains its in-memory state.
        let mut quarantined_actor = DummyParticipant::new();
        let q_ctx = run_accepted_and_completed(&mut quarantined_actor, 903);
        quarantined_actor
            .retain_terminal_saga_strict(
                &q_ctx,
                ParticipantTerminalKind::Quarantined,
                "manual quarantine",
            )
            .unwrap();
        assert!(
            quarantined_actor
                .saga_support()
                .is_terminal_latched_for_type("wf", q_ctx.saga_id)
        );
        assert!(matches!(
            quarantined_actor
                .saga_support()
                .saga_state_for_type("wf", q_ctx.saga_id),
            Some(crate::SagaStateEntry::Quarantined(_))
        ));
    }

    #[test]
    fn round20_3_identified_pre_run_implicit_does_not_leak_into_successor_run() {
        let mut actor = DummyParticipant::new();
        let r1 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(950)
            .with_started_at_millis(100)
            .build();
        let r2 = DeterministicContextBuilder::default()
            .with_saga_type("wf")
            .with_saga_id(950)
            .with_started_at_millis(200)
            .build();

        actor
            .record_event_for_run_strict(
                &r1,
                ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: 100,
                },
            )
            .unwrap();
        actor
            .record_forward_outcome_strict(&crate::ParticipantForwardOutcome {
                context: r1.clone(),
                output: vec![1],
                saga_input: vec![2],
                compensation_data: vec![3],
                effect: None,
                receipt: None,
                recorded_at_millis: 101,
            })
            .unwrap();
        actor
            .retain_terminal_saga_strict(&r1, ParticipantTerminalKind::Completed, "r1 done")
            .unwrap();

        assert!(
            actor
                .inspect_participant_event_strict(&r2)
                .unwrap()
                .is_admitted()
        );
        let ev2 = actor.participant_run_evidence_strict(&r2).unwrap();
        assert!(
            !ev2.forward_intent_open,
            "r1 implicit intent must not leak into r2"
        );
        assert!(!ev2.completion_requires_quarantine());

        actor
            .retain_terminal_saga_strict(&r2, ParticipantTerminalKind::Completed, "r2 done")
            .unwrap();
        assert_eq!(
            actor.terminal_run_outcome_strict(&r2).unwrap(),
            Some(ParticipantTerminalKind::Completed),
            "clean r2 must not be escalated to Quarantined by r1's pre-run implicit event"
        );
    }
}
