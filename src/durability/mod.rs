//! Durable participant lifecycle, startup recovery, and managed ingress.

mod accepted;
mod ingress;
mod recovery;
#[cfg(test)]
mod tests;

use std::time::Duration;

use crate::{
    Executing, JournalError, SagaChoreographyEvent, SagaContext, SagaId, SagaParticipantState,
    SagaStateEntry,
};

pub use accepted::{AcceptedCompensationHandle, AcceptedStepHandle};
pub(crate) use accepted::{
    accept_started_workflow_compensation, accept_started_workflow_step, accept_workflow_step_at,
    mark_matching_accepted_step_failed, poll_accepted_compensation_timeouts,
    poll_accepted_step_timeouts,
};

pub(crate) use ingress::record_and_emit_active_panic_quarantine;
pub use ingress::{
    AsyncParticipantIngress, AsyncWorkflowIngress, IntoSagaIngressEvent, SagaIngress,
    SyncParticipantIngress, SyncWorkflowIngress, publish_active_saga_panic_quarantine,
    run_async_phase_quarantined, run_phase_quarantined,
};

pub use crate::errors::{
    AcceptedCompensationCompletion, AcceptedCompensationFailure, AcceptedStepCompletion,
    AcceptedStepFailure, AcceptedStepPolicyError,
};
pub use crate::support::{AcceptedWorkflowCompensation, AcceptedWorkflowStep};

pub use recovery::{
    classify_recovery, is_panic_quarantine_reason, mark_recovered_quarantine_published,
    panic_message_from_payload, panic_quarantine_reason, panic_quarantine_reason_from_entries,
    publish_recovered_participant_events, recover_and_publish_participant_startup,
    recover_participant_startup_for_saga_type, recover_participants_startup,
};

pub(super) struct ParsedAcceptedStepTimeout<'a> {
    pub(super) kind: &'a str,
    pub(super) saga_id: Option<SagaId>,
    pub(super) step: Option<&'a str>,
    pub(super) execution_id: &'a str,
}

/// Strictly parses accepted step timeout reasons emitted by `TerminalResolver`,
/// `poll_accepted_step_timeouts`, and startup recovery.
pub(super) fn parse_accepted_step_timeout_reason(
    reason: &str,
) -> Option<ParsedAcceptedStepTimeout<'_>> {
    let after_prefix = reason.strip_prefix("accepted step ")?;
    let (kind, after_kind) = if let Some(rest) = after_prefix.strip_prefix("idle timeout") {
        ("idle", rest)
    } else {
        let rest = after_prefix.strip_prefix("hard timeout")?;
        ("hard", rest)
    };
    let kv_str = if let Some(rest) = after_kind.strip_prefix(" saga_id=") {
        // Format: "accepted step {idle|hard} timeout saga_id={id} [step={step}] execution_id={exec_id}"
        let mut iter = rest.split_whitespace();
        let id_raw = iter.next()?;
        let saga_id = id_raw.parse::<u64>().ok().map(SagaId::new)?;
        let mut step = None;
        let mut execution_id = None;
        for token in iter {
            if let Some(v) = token.strip_prefix("step=") {
                if step.is_some() || v.is_empty() {
                    return None;
                }
                step = Some(v);
            } else {
                let v = token.strip_prefix("execution_id=")?;
                if execution_id.is_some() || v.is_empty() {
                    return None;
                }
                execution_id = Some(v);
            }
        }
        return execution_id.map(|exec| ParsedAcceptedStepTimeout {
            kind,
            saga_id: Some(saga_id),
            step,
            execution_id: exec,
        });
    } else if let Some(rest) = after_kind.strip_prefix(" after restart: ") {
        rest
    } else {
        after_kind
            .strip_prefix(": ")
            .or_else(|| after_kind.strip_prefix(' '))?
    };

    let mut step = None;
    let mut execution_id = None;
    for token in kv_str.split_whitespace() {
        if let Some(v) = token.strip_prefix("step=") {
            if step.is_some() || v.is_empty() {
                return None;
            }
            step = Some(v);
        } else if let Some(v) = token.strip_prefix("execution_id=") {
            if execution_id.is_some() || v.is_empty() {
                return None;
            }
            execution_id = Some(v);
        } else {
            let v = token
                .strip_prefix("deadline_at_millis=")
                .or_else(|| token.strip_prefix("hard_deadline_at_millis="))?;
            v.parse::<u64>().ok()?;
        }
    }
    execution_id.map(|exec| ParsedAcceptedStepTimeout {
        kind,
        saga_id: None,
        step,
        execution_id: exec,
    })
}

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

pub(crate) fn step_accepted_event(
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

/// Reason prefix attached to quarantine records emitted after a panic during active execution.
pub const PANIC_QUARANTINE_REASON_PREFIX: &str = "panic_during_active_";
/// Delivery marker used for standalone quarantine publication. Existing markers are
/// delivery hints for managed workflows, which require an exact durable resolver fence.
pub const PANIC_QUARANTINE_PUBLISH_KEY: &str = "panic_quarantine_published";

/// Errors returned when collecting, persisting, or publishing startup recovery decisions.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum RecoveryCollectionError {
    /// Failed to list saga IDs from the journal store.
    #[error("failed to list sagas for recovery: {0}")]
    ListSagas(#[source] JournalError),
    /// Failed to read journal entries for a saga.
    #[error("failed to read saga {saga_id} for recovery: {source}")]
    ReadSaga {
        /// Identifier of the saga that could not be read.
        saga_id: SagaId,
        /// Underlying journal error.
        #[source]
        source: JournalError,
    },
    /// Failed to check the exact run for a durable terminal resolver quarantine.
    #[error("failed to read resolver quarantine for saga {saga_id}: {source}")]
    ReadResolverQuarantine {
        /// Identifier of the saga whose quarantine could not be checked.
        saga_id: SagaId,
        /// Underlying resolver query error.
        #[source]
        source: crate::SagaBusQueryError,
    },
    /// Failed to mark a recovery deduplication key for a saga.
    #[error("failed to mark recovery dedupe key for saga {saga_id}: {source}")]
    MarkDedupe {
        /// Identifier of the saga being marked.
        saga_id: SagaId,
        /// Underlying journal error.
        #[source]
        source: JournalError,
    },
    /// Compensation state required for recovery was absent from the journal.
    #[error("missing durable compensation state for saga {saga_id}")]
    MissingCompensationState {
        /// Identifier of the saga missing compensation state.
        saga_id: SagaId,
    },
    /// Multiple recovery handlers were registered for the same saga type.
    #[error("duplicate recovery registration for saga_type `{saga_type}`")]
    DuplicateRegistration {
        /// Saga type with duplicate registration.
        saga_type: Box<str>,
    },
    /// The recovery step does not match the workflow contract.
    #[error(
        "invalid recovery registration ({step_name}, {saga_type}); expected a declared (step_name, saga_type) pair"
    )]
    InvalidRegistration {
        /// Step supplied for recovery.
        step_name: Box<str>,
        /// Saga type supplied for recovery.
        saga_type: Box<str>,
    },
    /// Stored execution evidence names a different participant step.
    #[error(
        "recovery registration for saga {saga_id} of type {saga_type} names step {step_name}, but participant evidence names {recorded_step}"
    )]
    RegistrationOwnerMismatch {
        /// Identifier of the saga with contradictory evidence.
        saga_id: SagaId,
        /// Saga type supplied for recovery.
        saga_type: Box<str>,
        /// Step supplied for recovery.
        step_name: Box<str>,
        /// Step named by stored execution evidence.
        recorded_step: Box<str>,
    },
    /// A recovery decision could not be made durable, so it was not published.
    #[error("failed to persist recovery decision for saga {saga_id}: {source}")]
    PersistRecovery {
        /// Identifier of the saga whose recovery decision failed to persist.
        saga_id: SagaId,
        /// Underlying journal error.
        #[source]
        source: JournalError,
    },
    /// Publishing recovered events requires an attached bus.
    #[error("saga bus is not attached for startup recovery publication")]
    BusNotAttached,
    /// The support is attached to a different bus than the workflow setup.
    #[error("participant support is attached to a different bus than the workflow setup")]
    BusMismatch,
    /// Publishing a recovered event failed strictly.
    #[error("failed to publish recovered event for saga {saga_id}: {source}")]
    PublishRecovery {
        /// Identifier of the saga whose recovered event failed to publish.
        saga_id: SagaId,
        /// Underlying publish error.
        #[source]
        source: crate::SagaBusPublishError,
    },
}

/// Execution phase currently active inside a participant or workflow invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActiveSagaExecutionPhase {
    /// Executing forward step logic.
    StepExecution,
    /// Executing compensation logic.
    CompensationExecution,
}

impl ActiveSagaExecutionPhase {
    /// Returns the stable lowercase label for this phase.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StepExecution => "step_execution",
            Self::CompensationExecution => "compensation_execution",
        }
    }
}

/// Metadata describing an in-flight saga phase execution on an actor.
#[derive(Debug, Clone)]
pub struct ActiveSagaExecution {
    /// Saga context for the active execution.
    pub context: SagaContext,
    /// Phase currently running.
    pub phase: ActiveSagaExecutionPhase,
    cancelled: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
}

impl ActiveSagaExecution {
    /// Creates an execution record with no cancellation flag attached.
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

    /// Returns `true` if the associated async execution guard was dropped before completion.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled
            .as_ref()
            .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
    }
}

/// Provides mutable access to an actor's active saga execution slot for panic quarantine.
pub trait HasActiveSagaExecution {
    /// Returns a mutable reference to the slot tracking the currently active execution.
    fn active_saga_execution_slot(&mut self) -> &mut Option<ActiveSagaExecution>;
}

/// Classification produced when evaluating a saga journal during startup recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryDecision {
    /// Safe to resume or keep the saga running normally.
    Continue,
    /// In-flight state is stale or ambiguous and should be quarantined.
    QuarantineStale,
    /// A prior quarantine or reconciliation record must be replayed on startup.
    ReplayPanicQuarantine,
    /// The run is already terminal or empty and requires no recovery action.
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
