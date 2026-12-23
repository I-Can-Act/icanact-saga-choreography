//! Durable participant lifecycle, startup recovery, and managed ingress.

mod accepted;
mod ingress;
mod recovery;
#[cfg(test)]
mod tests;

use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::support::{AcceptedWorkflowCompensation, AcceptedWorkflowStep};
use crate::{
    Executing, JournalError, SagaChoreographyEvent, SagaContext, SagaId, SagaParticipantState,
    SagaStateEntry,
};

pub(crate) use accepted::{
    accept_started_workflow_compensation, accept_started_workflow_step,
    mark_accepted_step_resolved_for_type, mark_matching_accepted_step_failed,
};
pub use accepted::{
    accept_workflow_step, complete_accepted_async_participant_compensation,
    complete_accepted_participant_compensation, complete_accepted_workflow_compensation,
    complete_accepted_workflow_compensation_for_type, complete_accepted_workflow_step,
    complete_accepted_workflow_step_for_type, fail_accepted_workflow_compensation,
    fail_accepted_workflow_compensation_for_type, fail_accepted_workflow_step,
    fail_accepted_workflow_step_for_type, poll_accepted_workflow_step_timeouts,
    record_accepted_workflow_compensation_progress,
    record_accepted_workflow_compensation_progress_for_type,
    record_accepted_workflow_step_progress, record_accepted_workflow_step_progress_for_type,
};

pub(crate) use ingress::record_and_emit_active_panic_quarantine;
pub use ingress::{
    apply_async_participant_saga_ingress, apply_async_participant_saga_ingress_with_hooks,
    apply_async_workflow_participant_saga_ingress,
    apply_async_workflow_participant_saga_ingress_with_hooks, apply_sync_participant_saga_ingress,
    apply_sync_participant_saga_ingress_with_hooks, apply_sync_workflow_participant_saga_ingress,
    apply_sync_workflow_participant_saga_ingress_with_hooks, publish_active_saga_panic_quarantine,
    run_participant_phase_with_panic_quarantine,
    run_workflow_participant_phase_with_panic_quarantine,
};

pub(crate) use recovery::no_effect_rejection_proven;
pub use recovery::{
    classify_recovery, collect_startup_recovery_events,
    collect_startup_recovery_events_for_participants,
    collect_startup_recovery_events_for_saga_type, is_panic_quarantine_reason,
    panic_message_from_payload, panic_quarantine_reason, panic_quarantine_reason_from_entries,
    recover_accepted_workflow_steps_for_saga_type,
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
pub const DEFAULT_RECOVERY_SAGA_TYPE: &str = "default_workflow";

#[derive(Debug, thiserror::Error)]
pub enum RecoveryCollectionError {
    #[error("failed to list sagas for recovery: {0}")]
    ListSagas(JournalError),
    #[error("failed to read saga {saga_id} for recovery: {source}")]
    ReadSaga {
        saga_id: SagaId,
        source: JournalError,
    },
    #[error("failed to mark recovery dedupe key for saga {saga_id}: {source}")]
    MarkDedupe {
        saga_id: SagaId,
        source: JournalError,
    },
    #[error("missing durable compensation state for saga {saga_id}")]
    MissingCompensationState { saga_id: SagaId },
    /// A recovery decision could not be made durable, so it was not published.
    #[error("failed to persist recovery decision for saga {saga_id}: {source}")]
    PersistRecovery {
        saga_id: SagaId,
        source: JournalError,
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

pub fn is_valid_emitted_transition(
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

pub fn default_runtime_dir(var: &str, fallback: &str) -> PathBuf {
    default_runtime_dir_from_value(std::env::var_os(var), fallback)
}

pub(crate) fn default_runtime_dir_from_value(
    value: Option<std::ffi::OsString>,
    fallback: &str,
) -> PathBuf {
    if let Some(value) = value {
        return PathBuf::from(value);
    }
    if cfg!(test) {
        use std::sync::OnceLock;
        static TEST_RUNTIME_DIR: OnceLock<PathBuf> = OnceLock::new();
        return TEST_RUNTIME_DIR
            .get_or_init(|| {
                let nanos = SagaContext::now_millis();
                PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                    .join("target")
                    .join("test-tmp")
                    .join(format!("saga-runtime-{}-{nanos}", std::process::id()))
            })
            .clone();
    }
    PathBuf::from(fallback)
}

pub trait SagaLmdbBackedActor: Sized {
    fn open_with_saga_lmdb_base(
        actor_id: &'static str,
        saga_lmdb_base: &Path,
    ) -> Result<Self, String>;
}

pub fn open_saga_lmdb_actor<A: SagaLmdbBackedActor>(
    actor_id: &'static str,
    saga_lmdb_base: &Path,
) -> Result<A, String> {
    A::open_with_saga_lmdb_base(actor_id, saga_lmdb_base)
}
