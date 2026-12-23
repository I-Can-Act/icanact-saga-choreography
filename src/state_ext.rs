//! Extension trait for saga state management.
//!
//! This module provides the [`SagaStateExt`] trait, which supplies common
//! state-management methods for saga participants.
//!
//! Preferred integration: embed [`crate::SagaParticipantSupport`] in your actor
//! and implement [`crate::HasSagaParticipantSupport`]. This crate will then
//! provide `SagaStateExt` automatically.

use crate::support::{SagaScopeKey, scope_key};
use crate::{
    HasSagaParticipantSupport, JournalEntry, JournalError, ParticipantEvent,
    ParticipantForwardOutcome, ParticipantStore, ParticipantTerminalKind, SagaChoreographyEvent,
    SagaContext, SagaId, SagaStateEntry,
};
use std::collections::{HashMap, HashSet, VecDeque};

#[derive(Debug, thiserror::Error)]
pub enum SagaStateStoreError {
    #[error("journal store: {0}")]
    Journal(#[from] JournalError),
}

/// Result of shared durable participant admission for one event's run identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParticipantAdmission {
    /// The event's run may be processed; its run record is durable.
    Admitted,
    /// The same run (id, type, start time) already has a durable terminal tombstone.
    TerminalReplay { outcome: ParticipantTerminalKind },
    /// A strictly newer run for this saga id and workflow has already been recorded.
    StaleRun { latest_started_at_millis: u64 },
    /// An unresolved run still owns this saga id and workflow; a new run cannot replace it.
    ActiveRunReuse { active_started_at_millis: u64 },
    /// Legacy execution evidence has no durable run identity and needs reconciliation.
    LegacyHistory,
    /// The latest run is quarantined; the saga id and workflow cannot be reused until
    /// an operator explicitly resolves or archives it.
    QuarantinedReuse {
        quarantined_started_at_millis: u64,
        reason: Box<str>,
    },
}

impl ParticipantAdmission {
    pub fn is_admitted(&self) -> bool {
        matches!(self, Self::Admitted)
    }
}

/// Result of a run-scoped dedupe mark. Storage failures are `Err`, never `Duplicate`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunDedupe {
    First,
    Duplicate,
}

/// Journal-derived current-run evidence. Confirmation is distinct from a raw
/// result written before a declared effect dispatch. No volatile cache is authority.
#[derive(Clone, Debug, Default)]
pub struct ParticipantRunEvidence {
    pub forward_intent_open: bool,
    pub accepted_forward_pending: bool,
    pub forward_result_recorded: bool,
    pub forward_outcome: Option<ParticipantForwardOutcome>,
    pub output: Vec<u8>,
    pub compensation_data: Vec<u8>,
    pub reconciliation_effect: Option<Box<str>>,
    pub reconciliation_receipt: Option<Box<str>>,
    pub undo_intent_open: bool,
    /// An owned undo request or compensating accepted failure remains unresolved
    /// even before execution of the undo has started.
    pub undo_required: bool,
    pub undo_completed: bool,
    pub quarantined: bool,
    pub needs_reconciliation: bool,
    /// An authoritative `StepExecutionFailed { requires_compensation: false }`
    /// for accepted forward work proves no materialised effect needs undo (it is
    /// not physical remote cancellation). Derived only from exact-run durable
    /// history; later intent, acceptance, results, compensating failures, undo
    /// activity, reconciliation or quarantine never leave a misleading `true`.
    /// An owned compensation request alone does not clear it.
    pub forward_definitively_rejected: bool,
    pub last_updated_at_millis: u64,
}

impl ParticipantRunEvidence {
    /// A failure may be ordinary only when this participant has no unknown or
    /// unreversed work. Successful sagas intentionally keep their business effects.
    pub fn failure_requires_quarantine(&self) -> bool {
        self.forward_intent_open
            || self.accepted_forward_pending
            || self.undo_intent_open
            || (self.undo_required && !self.undo_completed)
            || self.quarantined
            || self.needs_reconciliation
            || (!self.compensation_data.is_empty() && !self.undo_completed)
            || (self
                .forward_outcome
                .as_ref()
                .is_some_and(|o| o.effect.is_some())
                && !self.undo_completed)
            || (self.forward_result_recorded
                && self.forward_outcome.is_none()
                && !self.undo_completed)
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

/// Bound an orphan volatile map without evicting protected keys.
pub(crate) fn bound_orphan_map<V>(
    map: &mut HashMap<SagaScopeKey, V>,
    cap: usize,
    mut is_protected: impl FnMut(&SagaScopeKey) -> bool,
) {
    if map.len() <= cap {
        return;
    }
    let mut excess = map.len() - cap;
    let evictable: Vec<SagaScopeKey> = map
        .keys()
        .filter(|key| !is_protected(key))
        .take(excess)
        .cloned()
        .collect();
    for key in evictable {
        if map.remove(&key).is_some() {
            excess = excess.saturating_sub(1);
            if excess == 0 {
                break;
            }
        }
    }
}

/// Extension trait providing common saga state management operations.
///
/// This trait is only available to types that implement
/// [`crate::HasSagaParticipantSupport`]. Manual `SagaStateExt` implementations
/// are intentionally not supported.
pub trait SagaStateExt: HasSagaParticipantSupport {
    /// Returns mutable access to the workflow-scoped saga state map.
    fn saga_states(&mut self) -> &mut HashMap<SagaScopeKey, SagaStateEntry> {
        &mut self.saga_support_mut().saga_states
    }

    /// Returns immutable access to the workflow-scoped saga state map.
    fn saga_states_ref(&self) -> &HashMap<SagaScopeKey, SagaStateEntry> {
        &self.saga_support().saga_states
    }

    /// Returns mutable access to per-run dependency completion tracking.
    fn dependency_completions(&mut self) -> &mut HashMap<SagaScopeKey, HashSet<Box<str>>> {
        &mut self.saga_support_mut().dependency_completions
    }

    /// Returns mutable access to per-run dependency fire tracking.
    fn dependency_fired(&mut self) -> &mut HashSet<SagaScopeKey> {
        &mut self.saga_support_mut().dependency_fired
    }

    /// Clears per-run in-memory tracking for one `(saga_type, saga_id)` before a new run or prune.
    fn clear_in_memory_saga_run_tracking_for_type(&mut self, saga_type: &str, saga_id: SagaId) {
        let key = scope_key(saga_type, saga_id);
        let support = self.saga_support_mut();
        support.saga_states.remove(&key);
        support.dependency_completions.remove(&key);
        support.dependency_fired.remove(&key);
        support.accepted_workflow_steps.remove(&key);
        support.accepted_workflow_compensations.remove(&key);
        support.resolved_workflow_steps.remove(&key);
    }

    /// Clears per-run in-memory tracking across all workflows for a saga id.
    fn clear_in_memory_saga_run_tracking(&mut self, saga_id: SagaId) {
        let support = self.saga_support_mut();
        support.saga_states.retain(|(_, id), _| *id != saga_id);
        support
            .dependency_completions
            .retain(|(_, id), _| *id != saga_id);
        support.dependency_fired.retain(|(_, id)| *id != saga_id);
        support
            .accepted_workflow_steps
            .retain(|(_, id), _| *id != saga_id);
        support
            .accepted_workflow_compensations
            .retain(|(_, id), _| *id != saga_id);
        support
            .resolved_workflow_steps
            .retain(|(_, id), _| *id != saga_id);
    }

    /// Returns mutable access to terminal saga latches.
    fn terminal_sagas(&mut self) -> &mut HashSet<SagaScopeKey> {
        &mut self.saga_support_mut().terminal_sagas
    }

    fn terminal_saga_order(&mut self) -> &mut VecDeque<SagaScopeKey> {
        &mut self.saga_support_mut().terminal_saga_order
    }

    /// Returns true when any workflow for `saga_id` is currently latched as terminal.
    fn is_terminal_saga_latched(&self, saga_id: SagaId) -> bool {
        self.saga_support()
            .terminal_sagas
            .iter()
            .any(|(_, id)| *id == saga_id)
    }

    /// Returns true when `(saga_type, saga_id)` is currently latched as terminal.
    fn is_terminal_saga_latched_for_type(&self, saga_type: &str, saga_id: SagaId) -> bool {
        self.saga_support()
            .terminal_sagas
            .contains(&scope_key(saga_type, saga_id))
    }

    fn record_saga_run_start_for_type(
        &mut self,
        saga_type: &str,
        saga_id: SagaId,
        started_at_millis: u64,
    ) {
        let key = scope_key(saga_type, saga_id);
        self.saga_support_mut()
            .saga_run_started_at
            .insert(key, started_at_millis);
    }

    fn terminal_latch_retention_limit(&self) -> usize {
        static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
        *LIMIT.get_or_init(
            || match std::env::var("SAGA_PARTICIPANT_TERMINAL_LATCH_RETENTION") {
                Ok(raw) => match raw.parse::<usize>() {
                    Ok(parsed) if parsed > 0 => parsed,
                    _ => 4096,
                },
                Err(_) => 4096,
            },
        )
    }

    /// Latches `(saga_type, saga_id)` as terminal. Quarantined runs are pinned in
    /// `terminal_sagas` and never enqueued into the FIFO eviction queue.
    fn latch_terminal_for_type(&mut self, saga_type: &str, saga_id: SagaId, is_quarantined: bool) {
        let key = scope_key(saga_type, saga_id);
        let cap = self.terminal_latch_retention_limit();
        let inserted = self.terminal_sagas().insert(key.clone());
        if is_quarantined {
            if !inserted {
                self.terminal_saga_order().retain(|entry| entry != &key);
            }
            return;
        }
        if !inserted {
            return;
        }
        self.terminal_saga_order().push_back(key);
        while self.terminal_saga_order().len() > cap {
            let Some(evicted) = self.terminal_saga_order().pop_front() else {
                break;
            };
            self.terminal_sagas().remove(&evicted);
            let support = self.saga_support_mut();
            support.saga_states.remove(&evicted);
            support.dependency_completions.remove(&evicted);
            support.dependency_fired.remove(&evicted);
            support.accepted_workflow_steps.remove(&evicted);
            support.accepted_workflow_compensations.remove(&evicted);
            support.resolved_workflow_steps.remove(&evicted);
            support.saga_run_started_at.remove(&evicted);
        }
        let support = self.saga_support_mut();
        let states = &support.saga_states;
        let accepted_steps = &support.accepted_workflow_steps;
        let accepted_comps = &support.accepted_workflow_compensations;
        let terminals = &support.terminal_sagas;
        bound_orphan_map(&mut support.dependency_completions, cap, |k| {
            states.contains_key(k)
                || accepted_steps.contains_key(k)
                || accepted_comps.contains_key(k)
                || terminals.contains(k)
        });
        bound_orphan_map(&mut support.resolved_workflow_steps, cap, |k| {
            states.contains_key(k)
                || accepted_steps.contains_key(k)
                || accepted_comps.contains_key(k)
                || terminals.contains(k)
        });
    }

    fn unlatch_terminal_for_type(&mut self, saga_type: &str, saga_id: SagaId) {
        let key = scope_key(saga_type, saga_id);
        if self.terminal_sagas().remove(&key) {
            self.terminal_saga_order().retain(|entry| entry != &key);
        }
    }

    /// Returns the participant journal for event persistence.
    fn saga_store(&self) -> &Self::Store {
        &self.saga_support().store
    }

    /// Returns the current monotonic-anchored wall-clock timestamp in milliseconds.
    fn now_millis(&self) -> u64 {
        crate::SagaContext::now_millis()
    }

    /// Records an event to the saga journal (unscoped compatibility wrapper).
    fn record_event_strict(
        &self,
        saga_id: SagaId,
        event: ParticipantEvent,
    ) -> Result<(), SagaStateStoreError> {
        self.saga_store()
            .append(saga_id, event)
            .map(|_| ())
            .map_err(SagaStateStoreError::Journal)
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
        let key = scope_key(saga_type, saga_id);
        self.clear_in_memory_saga_run_tracking_for_type(saga_type, saga_id);
        self.unlatch_terminal_for_type(saga_type, saga_id);
        self.saga_support_mut().saga_run_started_at.remove(&key);
        self.saga_store()
            .prune_for_saga_type(saga_type, saga_id)
            .map_err(SagaStateStoreError::Journal)
    }

    /// Removes all state associated with a saga id across all workflows.
    ///
    /// This destructive administrative primitive removes the durable replay fence
    /// as well as volatile state, journal history and dedupe entries. Never use it
    /// as routine terminal cleanup or to unblock a quarantine.
    fn prune_saga_strict(&mut self, saga_id: SagaId) -> Result<(), SagaStateStoreError> {
        self.clear_in_memory_saga_run_tracking(saga_id);
        let support = self.saga_support_mut();
        support.terminal_sagas.retain(|(_, id)| *id != saga_id);
        support.terminal_saga_order.retain(|(_, id)| *id != saga_id);
        support
            .saga_run_started_at
            .retain(|(_, id), _| *id != saga_id);
        self.saga_store()
            .prune(saga_id)
            .map_err(SagaStateStoreError::Journal)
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
        Ok(scan_runs(&entries)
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
        let admission = inspect_with_legacy_check(self, &entries, context)?;
        if admission.is_admitted() && !scan_runs(&entries).contains(context) {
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

    fn inspect_participant_event_strict(
        &self,
        context: &SagaContext,
    ) -> Result<ParticipantAdmission, SagaStateStoreError> {
        check_high_water_healthy(self)?;
        let entries = self
            .saga_store()
            .read_for_saga_type(&context.saga_type, context.saga_id)
            .map_err(SagaStateStoreError::Journal)?;
        inspect_with_legacy_check(self, &entries, context)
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
        Ok(forward_execution_recorded_from_entries(&entries, context))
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
        Ok(run_evidence(&entries, context))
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
        Ok(completed_dependency_steps_from_entries(&entries, context))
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
        self.saga_states_ref()
            .get(&scope_key(saga_type, saga_id))
            .is_some_and(|entry| !entry.is_terminal())
    }

    /// Checks whether any workflow run for `saga_id` is still actively running.
    fn is_saga_active(&self, saga_id: SagaId) -> bool {
        self.saga_states_ref()
            .iter()
            .any(|((_, id), entry)| *id == saga_id && !entry.is_terminal())
    }

    /// Returns a deduplicated list of all saga identifiers with an active run.
    fn active_saga_ids(&self) -> Vec<SagaId> {
        let mut seen = HashSet::new();
        self.saga_states_ref()
            .iter()
            .filter(|(_, entry)| !entry.is_terminal())
            .filter_map(|((_, id), _)| seen.insert(*id).then_some(*id))
            .collect()
    }

    /// Returns the count of currently active (non-terminal) workflow runs.
    fn active_saga_count(&self) -> usize {
        self.saga_states_ref()
            .values()
            .filter(|e| !e.is_terminal())
            .count()
    }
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
    let runs = scan_runs(&entries);
    let previous_tombstone = runs.tombstone_of(context).map(|(kind, _)| kind);
    let evidence = run_evidence(&entries, context);
    let already_quarantined =
        evidence.quarantined || previous_tombstone == Some(ParticipantTerminalKind::Quarantined);
    let unsafe_failure =
        outcome == ParticipantTerminalKind::Failed && evidence.failure_requires_quarantine();
    let effective_outcome = if already_quarantined || unsafe_failure {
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
    actor.record_saga_run_start_for_type(
        &context.saga_type,
        context.saga_id,
        context.saga_started_at_millis,
    );
    actor.latch_terminal_for_type(
        &context.saga_type,
        context.saga_id,
        final_outcome == ParticipantTerminalKind::Quarantined,
    );
    Ok(final_outcome)
}

pub(crate) fn retain_terminal_event_with_outcome_strict<A>(
    actor: &mut A,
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
    retain_terminal_saga_with_outcome_strict(actor, event.context(), outcome, reason).map(Some)
}

pub(crate) fn inspect_with_legacy_check<A>(
    _actor: &A,
    entries: &[JournalEntry],
    context: &SagaContext,
) -> Result<ParticipantAdmission, SagaStateStoreError>
where
    A: SagaStateExt + ?Sized,
{
    Ok(inspect_participant_event_from_entries(entries, context))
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
    matches!(
        event,
        ParticipantEvent::AcceptedDeadlineRenewed { .. }
            | ParticipantEvent::CompensationRequestRecorded { .. }
            | ParticipantEvent::AcceptedStepRecorded { .. }
            | ParticipantEvent::AcceptedCompensationRecorded { .. }
            | ParticipantEvent::ParticipantReconciliationEvidence { .. }
            | ParticipantEvent::ParticipantEffectReconciliationEvidence { .. }
            | ParticipantEvent::ParticipantForwardOutcomeRecorded { .. }
    )
}

pub(crate) fn has_legacy_untyped_entries(entries: &[JournalEntry]) -> bool {
    let any_empty_type = entries.iter().any(|entry| match &entry.event {
        ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome } => {
            outcome.context.saga_type.is_empty()
        }
        ParticipantEvent::ParticipantRunRecorded { saga_type, .. }
        | ParticipantEvent::ParticipantTerminalRecorded { saga_type, .. } => saga_type.is_empty(),
        ParticipantEvent::AcceptedDeadlineRenewed { context, .. }
        | ParticipantEvent::CompensationRequestRecorded { context, .. }
        | ParticipantEvent::AcceptedStepRecorded { context, .. }
        | ParticipantEvent::AcceptedCompensationRecorded { context, .. }
        | ParticipantEvent::ParticipantReconciliationEvidence { context, .. }
        | ParticipantEvent::ParticipantEffectReconciliationEvidence { context, .. }
        | ParticipantEvent::ParticipantDependencyCompletedRecorded { context, .. } => {
            context.saga_type.is_empty()
        }
        _ => false,
    });
    if any_empty_type {
        return true;
    }

    // Track segments between run boundaries:
    // - Before the first `ParticipantRunRecorded`, every non-tombstone /
    //   non-dependency segment must either contain an identifying typed event
    //   or consist solely of `CompensationCompleted` rows belonging to a
    //   following `ParticipantTerminalRecorded { outcome: Failed }` (produced
    //   when `compact_terminal_detail` preserves undo completion on Failed runs).
    // - After a `ParticipantTerminalRecorded` closes the active run, an orphan
    //   `StepTriggered` / `StepExecutionStarted` before the next
    //   `ParticipantRunRecorded` is legacy unless identified in the same segment.
    let mut active: Option<(&str, u64)> = None;
    let mut active_closed = false;
    let mut segment_has_implicit = false;
    let mut segment_has_start_orphan = false;
    let mut segment_identified = false;

    for (index, entry) in entries.iter().enumerate() {
        match &entry.event {
            ParticipantEvent::ParticipantRunRecorded {
                saga_type,
                saga_started_at_millis,
                ..
            } => {
                if (active.is_none() && segment_has_implicit && !segment_identified)
                    || (active_closed && segment_has_start_orphan && !segment_identified)
                {
                    return true;
                }
                active = Some((saga_type.as_ref(), *saga_started_at_millis));
                active_closed = false;
                segment_has_implicit = false;
                segment_has_start_orphan = false;
                segment_identified = false;
            }
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type,
                saga_started_at_millis,
                ..
            } => {
                if (active.is_none() && segment_has_implicit && !segment_identified)
                    || (active_closed && segment_has_start_orphan && !segment_identified)
                {
                    return true;
                }
                if active == Some((saga_type.as_ref(), *saga_started_at_millis)) {
                    active_closed = true;
                }
                segment_has_implicit = false;
                segment_has_start_orphan = false;
                segment_identified = false;
            }
            ParticipantEvent::ParticipantDependencyCompletedRecorded { .. } => {}
            event if is_identifying_event(event) => {
                segment_identified = true;
            }
            ParticipantEvent::CompensationCompleted { .. } => {
                if (active.is_none() || active_closed)
                    && compacted_failed_tombstone_owner(entries, index).is_some()
                {
                    continue;
                }
                if active.is_none() {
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
            _ => {
                if active.is_none() {
                    segment_has_implicit = true;
                }
            }
        }
    }

    (active.is_none() && segment_has_implicit && !segment_identified)
        || (active_closed && segment_has_start_orphan && !segment_identified)
}

pub(crate) fn inspect_participant_event_from_entries(
    entries: &[JournalEntry],
    context: &SagaContext,
) -> ParticipantAdmission {
    if has_legacy_untyped_entries(entries) {
        return ParticipantAdmission::LegacyHistory;
    }
    let runs = scan_runs(entries);
    let type_runs: Vec<&RunRecord<'_>> = runs
        .runs
        .iter()
        .filter(|run| run.saga_type == context.saga_type.as_ref())
        .collect();
    if let Some((outcome, _)) = runs.terminal_of(context) {
        return ParticipantAdmission::TerminalReplay { outcome };
    }
    if let Some(latest) = type_runs.iter().map(|r| r.started_at).max()
        && context.saga_started_at_millis < latest
    {
        return ParticipantAdmission::StaleRun {
            latest_started_at_millis: latest,
        };
    }
    if let Some((started_at, reason)) =
        type_runs
            .iter()
            .find_map(|run| match run.effective_terminal() {
                Some((ParticipantTerminalKind::Quarantined, reason)) => {
                    Some((run.started_at, reason))
                }
                _ => None,
            })
    {
        return ParticipantAdmission::QuarantinedReuse {
            quarantined_started_at_millis: started_at,
            reason: reason.into(),
        };
    }
    if !runs.contains(context)
        && let Some(active) = type_runs
            .iter()
            .find(|run| run.effective_terminal().is_none())
    {
        return ParticipantAdmission::ActiveRunReuse {
            active_started_at_millis: active.started_at,
        };
    }
    ParticipantAdmission::Admitted
}

pub(crate) fn completed_dependency_steps_from_entries(
    entries: &[JournalEntry],
    context: &SagaContext,
) -> HashSet<Box<str>> {
    entries
        .iter()
        .filter_map(|entry| match &entry.event {
            ParticipantEvent::ParticipantDependencyCompletedRecorded { context: seen, .. }
                if seen.saga_id == context.saga_id
                    && seen.saga_type == context.saga_type
                    && seen.saga_started_at_millis == context.saga_started_at_millis =>
            {
                Some(seen.step_name.clone())
            }
            _ => None,
        })
        .collect()
}

pub(crate) fn forward_execution_recorded_from_entries(
    entries: &[JournalEntry],
    context: &SagaContext,
) -> bool {
    let start = entries.iter().rposition(|entry| {
        matches!(
            &entry.event,
            ParticipantEvent::ParticipantRunRecorded {
                saga_type,
                saga_started_at_millis,
                ..
            } if saga_type == &context.saga_type
                && *saga_started_at_millis == context.saga_started_at_millis
        )
    });
    if start.is_none()
        && entries.iter().any(|entry| {
            matches!(
                entry.event,
                ParticipantEvent::ParticipantRunRecorded { .. }
                    | ParticipantEvent::ParticipantTerminalRecorded { .. }
            )
        })
    {
        return false;
    }
    let slice_start = start.unwrap_or(0);
    let slice = &entries[slice_start..];
    // Stop at the next ParticipantRunRecorded belonging to a different run.
    let end = if start.is_some() {
        slice[1..]
            .iter()
            .position(|entry| {
                matches!(
                    &entry.event,
                    ParticipantEvent::ParticipantRunRecorded {
                        saga_type,
                        saga_started_at_millis,
                        ..
                    } if saga_type != &context.saga_type
                        || *saga_started_at_millis != context.saga_started_at_millis
                )
            })
            .map_or(slice.len(), |offset| offset + 1)
    } else {
        slice.len()
    };
    slice[..end].iter().any(|entry| {
        matches!(
            entry.event,
            ParticipantEvent::StepExecutionStarted { .. }
                | ParticipantEvent::StepExecutionCompleted { .. }
                | ParticipantEvent::ParticipantForwardOutcomeRecorded { .. }
                | ParticipantEvent::Quarantined { .. }
                | ParticipantEvent::ParticipantReconciliationEvidence { .. }
                | ParticipantEvent::ParticipantEffectReconciliationEvidence { .. }
        )
    })
}

pub(crate) fn run_evidence(
    entries: &[JournalEntry],
    context: &SagaContext,
) -> ParticipantRunEvidence {
    let mut evidence = ParticipantRunEvidence::default();
    let legacy = !entries
        .iter()
        .any(|entry| matches!(entry.event, ParticipantEvent::ParticipantRunRecorded { .. }));
    let mut active: Option<(&str, u64)> = None;
    let mut active_closed = false;
    let mut undo_seen = false;
    let mut forward_compensation_required = false;
    let matches_target = |run: (&str, u64)| {
        run.0 == context.saga_type.as_ref() && run.1 == context.saga_started_at_millis
    };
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
        let same = |ctx: &SagaContext| {
            ctx.saga_id == context.saga_id
                && ctx.saga_type == context.saga_type
                && ctx.saga_started_at_millis == context.saga_started_at_millis
        };
        let belongs = match &entry.event {
            ParticipantEvent::AcceptedDeadlineRenewed { context, .. }
            | ParticipantEvent::AcceptedStepRecorded { context, .. }
            | ParticipantEvent::AcceptedCompensationRecorded { context, .. }
            | ParticipantEvent::CompensationRequestRecorded { context, .. }
            | ParticipantEvent::ParticipantReconciliationEvidence { context, .. }
            | ParticipantEvent::ParticipantEffectReconciliationEvidence { context, .. }
            | ParticipantEvent::ParticipantDependencyCompletedRecorded { context, .. } => {
                same(context)
            }
            ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome } => {
                same(&outcome.context)
            }
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type,
                saga_started_at_millis,
                ..
            } => {
                saga_type == &context.saga_type
                    && *saga_started_at_millis == context.saga_started_at_millis
            }
            ParticipantEvent::CompensationCompleted { .. } if active.is_none() || active_closed => {
                if let Some(owner) = compacted_failed_tombstone_owner(entries, index) {
                    matches_target(owner)
                } else {
                    legacy || active.is_some_and(matches_target)
                }
            }
            _ => legacy || active.is_some_and(matches_target),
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
        if !belongs {
            continue;
        }
        evidence.last_updated_at_millis = evidence
            .last_updated_at_millis
            .max(entry.recorded_at_millis);
        match &entry.event {
            ParticipantEvent::StepExecutionStarted { .. } => {
                evidence.forward_intent_open = true;
                evidence.forward_definitively_rejected = false;
            }
            ParticipantEvent::AcceptedStepRecorded {
                compensation_data, ..
            } => {
                evidence.forward_definitively_rejected = false;
                evidence.accepted_forward_pending = true;
                evidence.compensation_data = compensation_data.clone();
            }
            ParticipantEvent::CompensationRequestRecorded { .. } => {
                evidence.undo_required = true;
            }
            ParticipantEvent::StepExecutionCompleted {
                output,
                compensation_data,
                ..
            } => {
                evidence.forward_intent_open = false;
                evidence.accepted_forward_pending = false;
                evidence.forward_definitively_rejected = false;
                evidence.forward_result_recorded = true;
                evidence.forward_outcome = None;
                evidence.output = output.clone();
                evidence.compensation_data = compensation_data.clone();
                if undo_seen {
                    evidence.needs_reconciliation = true;
                }
                evidence.undo_completed = false;
            }
            ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome } => {
                evidence.forward_intent_open = false;
                evidence.accepted_forward_pending = false;
                evidence.forward_definitively_rejected = false;
                evidence.forward_result_recorded = true;
                evidence.output = outcome.output.clone();
                evidence.compensation_data = outcome.compensation_data.clone();
                evidence.forward_outcome = Some(outcome.clone());
                if undo_seen {
                    evidence.needs_reconciliation = true;
                }
            }
            ParticipantEvent::StepExecutionFailed {
                requires_compensation,
                ..
            } => {
                evidence.forward_intent_open = false;
                if *requires_compensation {
                    forward_compensation_required = true;
                    evidence.undo_required = true;
                    evidence.undo_completed = false;
                    evidence.forward_definitively_rejected = false;
                } else {
                    if evidence.accepted_forward_pending
                        && !evidence.forward_result_recorded
                        && !evidence.needs_reconciliation
                        && !evidence.quarantined
                        && !forward_compensation_required
                        && !undo_seen
                    {
                        evidence.forward_definitively_rejected = true;
                    }
                    evidence.accepted_forward_pending = false;
                    if !evidence.forward_result_recorded
                        && !evidence.needs_reconciliation
                        && !evidence.undo_required
                    {
                        evidence.compensation_data.clear();
                    }
                }
            }
            ParticipantEvent::CompensationStarted { .. }
            | ParticipantEvent::AcceptedCompensationRecorded { .. } => {
                undo_seen = true;
                evidence.undo_required = true;
                evidence.undo_intent_open = true;
                evidence.forward_definitively_rejected = false;
            }
            ParticipantEvent::CompensationCompleted { .. } => {
                undo_seen = true;
                evidence.undo_required = true;
                evidence.undo_intent_open = false;
                evidence.undo_completed = true;
                evidence.accepted_forward_pending = false;
                evidence.forward_intent_open = false;
            }
            ParticipantEvent::CompensationFailed { .. } => {
                undo_seen = true;
                evidence.undo_required = true;
                evidence.undo_intent_open = true;
                evidence.needs_reconciliation = true;
                evidence.forward_definitively_rejected = false;
            }
            ParticipantEvent::ParticipantReconciliationEvidence {
                output,
                compensation_data,
                ..
            } => {
                evidence.needs_reconciliation = true;
                evidence.forward_definitively_rejected = false;
                evidence.output = output.clone();
                evidence.compensation_data = compensation_data.clone();
            }
            ParticipantEvent::ParticipantEffectReconciliationEvidence {
                output,
                compensation_data,
                effect,
                receipt,
                ..
            } => {
                evidence.needs_reconciliation = true;
                evidence.forward_definitively_rejected = false;
                evidence.output = output.clone();
                evidence.compensation_data = compensation_data.clone();
                evidence.reconciliation_effect = effect.clone();
                evidence.reconciliation_receipt = receipt.clone();
            }
            ParticipantEvent::Quarantined { .. }
            | ParticipantEvent::ParticipantTerminalRecorded {
                outcome: ParticipantTerminalKind::Quarantined,
                ..
            } => {
                evidence.quarantined = true;
                evidence.forward_definitively_rejected = false;
            }
            _ => {}
        }
    }
    evidence
}

/// Durable run history of one saga id, derived from journal run/terminal/quarantine records.
pub(crate) struct RunScan<'a> {
    pub(crate) runs: Vec<RunRecord<'a>>,
}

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

pub(crate) fn scan_runs(entries: &[JournalEntry]) -> RunScan<'_> {
    let mut runs: Vec<RunRecord<'_>> = Vec::new();
    let mut active_idx: Option<usize> = None;
    for entry in entries {
        match &entry.event {
            ParticipantEvent::ParticipantRunRecorded {
                saga_type,
                saga_started_at_millis,
                ..
            } => {
                if let Some(idx) = runs.iter().position(|r| {
                    r.saga_type == &**saga_type && r.started_at == *saga_started_at_millis
                }) {
                    active_idx = Some(idx);
                } else {
                    runs.push(RunRecord {
                        saga_type,
                        started_at: *saga_started_at_millis,
                        terminal_tombstone: None,
                        quarantined_event: None,
                    });
                    active_idx = Some(runs.len() - 1);
                }
            }
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type,
                saga_started_at_millis,
                outcome,
                reason,
                ..
            } => match runs
                .iter_mut()
                .find(|r| r.saga_type == &**saga_type && r.started_at == *saga_started_at_millis)
            {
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
            },
            ParticipantEvent::Quarantined { reason, .. } => {
                let target_idx = active_idx
                    .filter(|&idx| idx < runs.len())
                    .or_else(|| runs.len().checked_sub(1));
                if let Some(run) = target_idx.and_then(|idx| runs.get_mut(idx)) {
                    run.quarantined_event.get_or_insert(reason);
                }
            }
            _ => {}
        }
    }
    RunScan { runs }
}

impl<'a> RunScan<'a> {
    fn find(&self, context: &SagaContext) -> Option<&RunRecord<'a>> {
        self.runs.iter().find(|r| {
            r.saga_type == &*context.saga_type && r.started_at == context.saga_started_at_millis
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
}

impl<T> SagaStateExt for T where T: HasSagaParticipantSupport {}

#[cfg(test)]
mod tests {
    use crate::support::scope_key;
    use crate::{
        DeterministicContextBuilder, HasSagaParticipantSupport, InMemoryParticipantStore,
        ParticipantAdmission, ParticipantEvent, ParticipantStore, ParticipantTerminalKind, SagaId,
        SagaParticipantSupport,
    };

    use super::{
        SagaStateExt, forward_execution_recorded_from_entries,
        inspect_participant_event_from_entries,
    };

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
        let k1 = scope_key(wf, SagaId::new(1));
        let k2 = scope_key(wf, SagaId::new(2));
        for id in [SagaId::new(1), SagaId::new(2)] {
            let key = scope_key(wf, id);
            actor.record_saga_run_start_for_type(wf, id, 100);
            actor.latch_terminal_for_type(wf, id, false);
            actor
                .saga
                .resolved_workflow_steps
                .entry(key.clone())
                .or_default()
                .insert(crate::StepExecutionId::new("one"));
            actor
                .saga
                .resolved_workflow_steps
                .entry(key.clone())
                .or_default()
                .insert(crate::StepExecutionId::new("two"));
            actor.saga.dependency_fired.insert(key.clone());
            actor
                .saga
                .dependency_completions
                .entry(key)
                .or_default()
                .insert("upstream".into());
        }
        assert_eq!(actor.saga.resolved_workflow_step_count(), 4);
        actor.prune_saga_strict(SagaId::new(1)).unwrap();
        assert_eq!(actor.saga.resolved_workflow_step_count(), 2);
        assert!(!actor.saga.resolved_workflow_steps.contains_key(&k1));
        assert!(!actor.saga.saga_run_started_at.contains_key(&k1));
        assert!(!actor.saga.terminal_sagas.contains(&k1));
        assert_eq!(
            actor
                .saga
                .terminal_saga_order
                .iter()
                .cloned()
                .collect::<Vec<_>>(),
            vec![k2.clone()]
        );
        assert!(!actor.saga.dependency_fired.contains(&k1));
        assert!(!actor.saga.dependency_completions.contains_key(&k1));
        actor.clear_in_memory_saga_run_tracking(SagaId::new(2));
        assert!(actor.saga.resolved_workflow_steps.is_empty());
        assert!(
            actor.saga.terminal_sagas.contains(&k2),
            "ordinary settlement must preserve durable replay latch cache"
        );
    }

    #[test]
    fn quarantined_latch_is_never_evicted_by_ordinary_terminals() {
        let mut actor = DummyParticipant::new();
        let cap = actor.terminal_latch_retention_limit();
        let pinned_id = SagaId::new(999_999);
        actor.latch_terminal_for_type("wf", pinned_id, true);
        for i in 0..(cap + 5) {
            actor.latch_terminal_for_type("wf", SagaId::new(i as u64 + 1), false);
        }
        assert!(actor.is_terminal_saga_latched_for_type("wf", pinned_id));
        assert!(actor.terminal_saga_order().len() <= cap);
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
        assert!(!forward_execution_recorded_from_entries(&entries, &r1));
        assert!(forward_execution_recorded_from_entries(&entries, &r2));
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
        assert!(inspect_participant_event_from_entries(&entries, &wf_b).is_admitted());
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
}
