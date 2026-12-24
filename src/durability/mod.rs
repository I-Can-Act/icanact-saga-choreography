//! Durable participant lifecycle, startup recovery, and managed ingress.

mod accepted;
mod ingress;
mod recovery;
#[cfg(test)]
mod tests;

use std::time::Duration;

use crate::support::{AcceptedWorkflowCompensation, AcceptedWorkflowStep};
use crate::{
    Executing, JournalError, SagaChoreographyEvent, SagaContext, SagaId, SagaParticipantState,
    SagaStateEntry,
};

#[cfg(any(test, feature = "test-harness"))]
pub(crate) use accepted::complete_accepted_compensation_for_type;
pub(crate) use accepted::{
    accept_started_workflow_compensation, accept_started_workflow_step,
    mark_matching_accepted_step_failed,
};
pub use accepted::{
    accept_workflow_step, complete_accepted_async_participant_compensation,
    complete_accepted_async_participant_compensation_and_publish,
    complete_accepted_async_workflow_compensation,
    complete_accepted_async_workflow_compensation_and_publish,
    complete_accepted_participant_compensation,
    complete_accepted_participant_compensation_and_publish, complete_accepted_step,
    complete_accepted_step_and_publish, complete_accepted_workflow_compensation,
    complete_accepted_workflow_compensation_and_publish, fail_accepted_compensation,
    fail_accepted_compensation_and_publish, fail_accepted_step, fail_accepted_step_and_publish,
    poll_accepted_compensation_timeouts, poll_accepted_step_timeouts,
    record_accepted_compensation_progress, record_accepted_compensation_progress_and_publish,
    record_accepted_step_progress, record_accepted_step_progress_and_publish,
};

pub(crate) use ingress::record_and_emit_active_panic_quarantine;
pub use ingress::{
    apply_async_participant_saga_ingress, apply_async_participant_saga_ingress_with_hooks,
    apply_async_workflow_participant_saga_ingress,
    apply_async_workflow_participant_saga_ingress_with_hooks, apply_sync_participant_saga_ingress,
    apply_sync_participant_saga_ingress_with_hooks, apply_sync_workflow_participant_saga_ingress,
    apply_sync_workflow_participant_saga_ingress_with_hooks, publish_active_saga_panic_quarantine,
    run_async_participant_phase_with_panic_quarantine,
    run_async_workflow_participant_phase_with_panic_quarantine,
    run_participant_phase_with_panic_quarantine,
    run_workflow_participant_phase_with_panic_quarantine,
};

pub(crate) use recovery::no_effect_rejection_proven_borrowed;
pub use recovery::{
    classify_recovery, is_panic_quarantine_reason, panic_message_from_payload,
    panic_quarantine_reason, panic_quarantine_reason_from_entries,
    recover_and_publish_participant_startup, recover_participant_startup_for_saga_type,
    recover_participants_startup,
};

pub(super) fn duration_to_millis_saturating(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

pub(super) fn executing_state_from_context(
    context: &SagaContext,
    trigger_reason: &'static str,
    at_millis: u64,
) -> SagaParticipantState<Executing> {
    SagaParticipantState::new(
        context.saga_id,
        context.saga_type.clone(),
        context.step_name.clone(),
        context.correlation_id,
        context.trace_id,
        context.initiator_peer_id,
        context.saga_started_at_millis,
    )
    .trigger(trigger_reason, at_millis)
    .start_execution(at_millis)
}

pub(super) fn step_accepted_event(
    accepted: &AcceptedWorkflowStep,
    context: SagaContext,
    timeouts_enabled: bool,
) -> SagaChoreographyEvent {
    SagaChoreographyEvent::StepAccepted {
        context,
        participant_id: accepted.participant_id.clone(),
        execution_id: accepted.execution_id.clone(),
        deadline_at_millis: accepted.deadline_at_millis,
        hard_deadline_at_millis: accepted.hard_deadline_at_millis,
        timeouts_enabled,
        timeout_outcome: accepted.policy.timeout_outcome.clone(),
        compensation_available: !accepted.compensation_data.is_empty(),
    }
}

pub(super) fn compensation_accepted_event(
    accepted: &AcceptedWorkflowCompensation,
    context: SagaContext,
) -> SagaChoreographyEvent {
    SagaChoreographyEvent::CompensationAccepted {
        context,
        participant_id: accepted.participant_id.clone(),
        execution_id: accepted.execution_id.clone(),
        deadline_at_millis: accepted.deadline_at_millis,
        hard_deadline_at_millis: accepted.hard_deadline_at_millis,
    }
}

pub const PANIC_QUARANTINE_REASON_PREFIX: &str = "panic_during_active_";
pub const PANIC_QUARANTINE_PUBLISH_KEY: &str = "panic_quarantine_published";

#[derive(Debug, thiserror::Error)]
pub enum RecoveryCollectionError {
    #[error("failed to list sagas for recovery: {0}")]
    ListSagas(#[source] JournalError),
    #[error("failed to read saga {saga_id} for recovery: {source}")]
    ReadSaga {
        saga_id: SagaId,
        #[source]
        source: JournalError,
    },
    #[error("failed to mark recovery dedupe key for saga {saga_id}: {source}")]
    MarkDedupe {
        saga_id: SagaId,
        #[source]
        source: JournalError,
    },
    #[error("missing durable compensation state for saga {saga_id}")]
    MissingCompensationState { saga_id: SagaId },
    #[error("duplicate recovery registration for saga_type `{saga_type}`")]
    DuplicateRegistration { saga_type: Box<str> },
    /// A recovery decision could not be made durable, so it was not published.
    #[error("failed to persist recovery decision for saga {saga_id}: {source}")]
    PersistRecovery {
        saga_id: SagaId,
        #[source]
        source: JournalError,
    },
    /// Publishing recovered events requires an attached bus.
    #[error("saga bus is not attached for startup recovery publication")]
    BusNotAttached,
    /// Publishing a recovered event failed strictly.
    #[error("failed to publish recovered event for saga {saga_id}: {source}")]
    PublishRecovery {
        saga_id: SagaId,
        #[source]
        source: crate::SagaBusPublishError,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActiveSagaExecutionPhase {
    StepExecution,
    CompensationExecution,
}

impl ActiveSagaExecutionPhase {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StepExecution => "step_execution",
            Self::CompensationExecution => "compensation_execution",
        }
    }
}

#[derive(Debug, Clone)]
pub struct ActiveSagaExecution {
    pub context: SagaContext,
    pub phase: ActiveSagaExecutionPhase,
    cancelled: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
}

impl ActiveSagaExecution {
    #[must_use]
    pub fn new(context: SagaContext, phase: ActiveSagaExecutionPhase) -> Self {
        Self {
            context,
            phase,
            cancelled: None,
        }
    }

    pub(crate) fn with_cancellation(
        context: SagaContext,
        phase: ActiveSagaExecutionPhase,
        cancelled: std::sync::Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        Self {
            context,
            phase,
            cancelled: Some(cancelled),
        }
    }

    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled
            .as_ref()
            .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
    }
}

pub trait HasActiveSagaExecution {
    fn active_saga_execution_slot(&mut self) -> &mut Option<ActiveSagaExecution>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryDecision {
    Continue,
    QuarantineStale,
    ReplayPanicQuarantine,
    TerminalNoAction,
}

pub(crate) fn is_valid_emitted_transition(
    entry: Option<&SagaStateEntry>,
    event: &SagaChoreographyEvent,
) -> bool {
    match event {
        SagaChoreographyEvent::StepAccepted { .. } => {
            matches!(
                entry,
                Some(
                    SagaStateEntry::Executing(_)
                        | SagaStateEntry::Completed(_)
                        | SagaStateEntry::Failed(_)
                        | SagaStateEntry::Quarantined(_)
                )
            )
        }
        SagaChoreographyEvent::StepCompleted { .. } => {
            matches!(entry, Some(SagaStateEntry::Completed(_)))
        }
        SagaChoreographyEvent::StepFailed { .. } => {
            matches!(entry, Some(SagaStateEntry::Failed(_)))
        }
        SagaChoreographyEvent::CompensationCompleted { .. } => {
            matches!(entry, Some(SagaStateEntry::Compensated(_)))
        }
        SagaChoreographyEvent::CompensationFailed { .. } => {
            matches!(
                entry,
                Some(SagaStateEntry::Failed(_) | SagaStateEntry::Quarantined(_))
            )
        }
        // Quarantine is the fail-closed signal: it must stay publishable when the
        // in-memory state is absent (admission, dedupe or store outage before any
        // state existed) or still shows retained completed evidence.
        SagaChoreographyEvent::SagaQuarantined { .. } => true,
        _ => true,
    }
}
