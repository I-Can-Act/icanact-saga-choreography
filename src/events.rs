//! Saga events

use super::{AcceptedStepTimeoutOutcome, SagaContext, StepExecutionId};

#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SagaReplyError {
    #[error("terminal waiter expired after ttl")]
    Expired,
    #[error("saga bus shut down before terminal outcome")]
    BusShutdown,
    #[error("saga start rejected: {reason}")]
    StartRejected { reason: Box<str> },
    #[error("{0}")]
    Closed(Box<str>),
}

impl SagaReplyError {
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Expired => "terminal waiter expired after ttl",
            Self::BusShutdown => "saga bus shut down before terminal outcome",
            Self::StartRejected { reason } => reason.as_ref(),
            Self::Closed(message) => message.as_ref(),
        }
    }
}

pub type SagaReplyToResult = Result<SagaReplyTo, SagaReplyError>;
pub type SagaReplyToHandle = icanact_core::local_sync::ReplyTo<SagaReplyToResult>;

#[derive(Clone, Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct SagaFailureDetails {
    pub step_name: Box<str>,
    pub participant_id: Box<str>,
    pub error_code: Option<Box<str>>,
    pub error_message: Box<str>,
    pub at_millis: u64,
}

/// Events published via the local saga event bus.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum SagaChoreographyEvent {
    /// Emitted when a new SAGA orchestration begins.
    SagaStarted {
        /// The saga context containing identifiers and metadata.
        context: SagaContext,
        /// The initial payload for the saga execution.
        payload: Vec<u8>,
    },
    /// Emitted when the entire saga completes successfully.
    SagaCompleted {
        /// The saga context containing identifiers and metadata.
        context: SagaContext,
    },
    /// Emitted when the saga fails and cannot proceed.
    SagaFailed {
        /// The saga context containing identifiers and metadata.
        context: SagaContext,
        /// The reason for the saga failure.
        reason: Box<str>,
        /// Optional structured failure metadata preserved from the failing step.
        failure: Option<SagaFailureDetails>,
    },

    /// Emitted when a step within the saga begins execution.
    StepStarted {
        /// The saga context containing identifiers and metadata.
        context: SagaContext,
    },
    /// Emitted when a participant accepts async responsibility for a step.
    #[non_exhaustive]
    StepAccepted {
        /// The saga context containing identifiers and metadata.
        context: SagaContext,
        /// Participant that accepted responsibility for this step.
        participant_id: Box<str>,
        /// External or participant-local execution identifier.
        execution_id: StepExecutionId,
        /// Resettable idle deadline in epoch milliseconds.
        deadline_at_millis: u64,
        /// Non-resettable hard deadline in epoch milliseconds.
        hard_deadline_at_millis: u64,
        /// Whether timeout evaluation is armed for this accepted state.
        /// Recovery hydration disarms it until the immediately following
        /// authoritative failure is ingested.
        timeouts_enabled: bool,
        /// Terminal outcome to apply when accepted step deadline expires.
        timeout_outcome: AcceptedStepTimeoutOutcome,
        /// Whether this accepted step owns an effect that must be compensated on failure.
        compensation_available: bool,
    },
    /// Emitted when a step completes successfully.
    StepCompleted {
        /// The saga context containing identifiers and metadata.
        context: SagaContext,
        /// The output produced by the completed step.
        output: Vec<u8>,
        /// The original input payload executed by the completed step.
        saga_input: Vec<u8>,
        /// Whether compensation logic is available for this step if rollback is needed.
        compensation_available: bool,
        /// Whether an external declared effect (`CompletedWithEffect`) was durably dispatched.
        /// When `true` and `compensation_available == false`, the effect is irreversible and
        /// any subsequent rollback/failure must quarantine rather than report ordinary failure.
        has_declared_effect: bool,
    },
    /// Emitted when a step fails during execution.
    StepFailed {
        /// The saga context containing identifiers and metadata.
        context: SagaContext,
        /// The participant that emitted the failure.
        participant_id: Box<str>,
        /// Optional machine-readable failure code.
        error_code: Option<Box<str>>,
        /// The error message describing why the step failed.
        error: Box<str>,
        /// Whether compensation is required due to this failure.
        requires_compensation: bool,
    },

    /// Emitted when compensation is requested for one or more steps.
    CompensationRequested {
        /// The saga context containing identifiers and metadata.
        context: SagaContext,
        /// The name of the step that triggered the compensation request.
        failed_step: Box<str>,
        /// The reason compensation was requested.
        reason: Box<str>,
        /// Exact failure evidence that triggered compensation.
        failure: SagaFailureDetails,
        /// The list of step names that need to be compensated, in reverse execution order.
        steps_to_compensate: Vec<Box<str>>,
    },
    /// Emitted when compensation begins execution.
    CompensationStarted {
        /// The saga context containing identifiers and metadata.
        context: SagaContext,
    },
    /// Emitted when compensation was dispatched and awaits authoritative resolution.
    #[non_exhaustive]
    CompensationAccepted {
        context: SagaContext,
        participant_id: Box<str>,
        execution_id: StepExecutionId,
        deadline_at_millis: u64,
        hard_deadline_at_millis: u64,
    },
    /// Emitted when compensation completes successfully.
    CompensationCompleted {
        /// The saga context containing identifiers and metadata.
        context: SagaContext,
    },
    /// Emitted when compensation fails.
    CompensationFailed {
        /// The saga context containing identifiers and metadata.
        context: SagaContext,
        /// The participant that failed compensation.
        participant_id: Box<str>,
        /// The error message describing why compensation failed.
        error: Box<str>,
        /// Whether the system state is ambiguous (partial compensation may have occurred).
        is_ambiguous: bool,
    },
    /// Emitted when a saga is quarantined due to unrecoverable errors.
    SagaQuarantined {
        /// The saga context containing identifiers and metadata.
        context: SagaContext,
        /// The reason the saga was quarantined.
        reason: Box<str>,
        /// The step during which the quarantine occurred.
        step: Box<str>,
        /// The participant that caused quarantine.
        participant_id: Box<str>,
    },
}

#[derive(Clone, Debug)]
pub enum SagaTerminalOutcome {
    Completed {
        context: SagaContext,
    },
    Failed {
        context: SagaContext,
        reason: Box<str>,
        failure: Option<SagaFailureDetails>,
    },
    Quarantined {
        context: SagaContext,
        reason: Box<str>,
        step: Box<str>,
        participant_id: Box<str>,
    },
}

#[derive(Clone, Debug)]
pub struct SagaReplyTo {
    pub responder: Box<str>,
    pub outcome: SagaTerminalOutcome,
}

impl SagaChoreographyEvent {
    #[must_use]
    pub fn step_completed(
        context: SagaContext,
        output: Vec<u8>,
        saga_input: Vec<u8>,
        compensation_available: bool,
    ) -> Self {
        Self::StepCompleted {
            context,
            output,
            saga_input,
            compensation_available,
            has_declared_effect: false,
        }
    }

    #[must_use]
    pub fn step_completed_with_effect(
        context: SagaContext,
        output: Vec<u8>,
        saga_input: Vec<u8>,
        compensation_available: bool,
    ) -> Self {
        Self::StepCompleted {
            context,
            output,
            saga_input,
            compensation_available,
            has_declared_effect: true,
        }
    }

    #[must_use]
    pub fn saga_failed_default(context: SagaContext, reason: Box<str>) -> Self {
        Self::SagaFailed {
            context,
            reason,
            failure: None,
        }
    }

    #[must_use]
    pub fn step_failed_default(
        context: SagaContext,
        error: Box<str>,
        requires_compensation: bool,
    ) -> Self {
        let participant_id = context.step_name.clone();
        Self::step_failed_for_participant(
            context,
            participant_id,
            None,
            error,
            requires_compensation,
        )
    }

    #[must_use]
    pub fn step_failed_for_participant(
        context: SagaContext,
        participant_id: Box<str>,
        error_code: Option<Box<str>>,
        error: Box<str>,
        requires_compensation: bool,
    ) -> Self {
        Self::StepFailed {
            context,
            participant_id,
            error_code,
            error,
            requires_compensation,
        }
    }

    /// Returns a reference to the saga context associated with this event.
    ///
    /// @return A reference to the `SagaContext` containing saga identifiers and metadata.
    pub fn context(&self) -> &SagaContext {
        match self {
            Self::SagaStarted { context, .. } => context,
            Self::SagaCompleted { context } => context,
            Self::SagaFailed { context, .. } => context,
            Self::StepStarted { context } => context,
            Self::StepAccepted { context, .. } => context,
            Self::StepCompleted { context, .. } => context,
            Self::StepFailed { context, .. } => context,
            Self::CompensationRequested { context, .. } => context,
            Self::CompensationStarted { context } => context,
            Self::CompensationAccepted { context, .. } => context,
            Self::CompensationCompleted { context } => context,
            Self::CompensationFailed { context, .. } => context,
            Self::SagaQuarantined { context, .. } => context,
        }
    }

    /// The run outcome a terminal event announces; `None` for any other event.
    pub(crate) fn terminal_kind(&self) -> Option<ParticipantTerminalKind> {
        match self {
            Self::SagaCompleted { .. } => Some(ParticipantTerminalKind::Completed),
            Self::SagaFailed { .. } => Some(ParticipantTerminalKind::Failed),
            Self::SagaQuarantined { .. } => Some(ParticipantTerminalKind::Quarantined),
            _ => None,
        }
    }

    pub(crate) fn is_terminal(&self) -> bool {
        self.terminal_kind().is_some()
    }

    /// Returns a static string identifier for this event type.
    ///
    /// @return A `&'static str` representing the event type name (e.g., "saga_started", "step_completed").
    pub fn event_type(&self) -> &'static str {
        match self {
            Self::SagaStarted { .. } => "saga_started",
            Self::SagaCompleted { .. } => "saga_completed",
            Self::SagaFailed { .. } => "saga_failed",
            Self::StepStarted { .. } => "step_started",
            Self::StepAccepted { .. } => "step_accepted",
            Self::StepCompleted { .. } => "step_completed",
            Self::StepFailed { .. } => "step_failed",
            Self::CompensationRequested { .. } => "compensation_requested",
            Self::CompensationStarted { .. } => "compensation_started",
            Self::CompensationAccepted { .. } => "compensation_accepted",
            Self::CompensationCompleted { .. } => "compensation_completed",
            Self::CompensationFailed { .. } => "compensation_failed",
            Self::SagaQuarantined { .. } => "saga_quarantined",
        }
    }

    pub fn terminal_outcome(&self) -> Option<SagaTerminalOutcome> {
        match self {
            Self::SagaCompleted { context } => Some(SagaTerminalOutcome::Completed {
                context: context.clone(),
            }),
            Self::SagaFailed {
                context,
                reason,
                failure,
            } => Some(SagaTerminalOutcome::Failed {
                context: context.clone(),
                reason: reason.clone(),
                failure: failure.clone(),
            }),
            Self::SagaQuarantined {
                context,
                reason,
                step,
                participant_id,
            } => Some(SagaTerminalOutcome::Quarantined {
                context: context.clone(),
                reason: reason.clone(),
                step: step.clone(),
                participant_id: participant_id.clone(),
            }),
            _ => None,
        }
    }
}

/// Durable confirmation that forward business execution and any declared effect
/// dispatch succeeded. Recorded strictly before publishing the original completion.
/// Its stored context is reused verbatim on recovery, not re-traced.
#[derive(Clone, Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ParticipantForwardOutcome {
    pub context: SagaContext,
    pub output: Vec<u8>,
    pub saga_input: Vec<u8>,
    pub compensation_data: Vec<u8>,
    pub effect: Option<Box<str>>,
    pub receipt: Option<Box<str>>,
    pub recorded_at_millis: u64,
}

impl ParticipantForwardOutcome {
    #[must_use]
    pub fn completion_event(&self) -> SagaChoreographyEvent {
        SagaChoreographyEvent::StepCompleted {
            context: self.context.clone(),
            output: self.output.clone(),
            saga_input: self.saga_input.clone(),
            compensation_available: !self.compensation_data.is_empty(),
            has_declared_effect: self.effect.is_some(),
        }
    }
}

/// Events stored in participant's local journal for durability and recovery.
#[derive(Clone, Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum ParticipantEvent {
    /// Compact progress evidence; never repeats business or compensation payloads.
    AcceptedDeadlineRenewed {
        context: SagaContext,
        execution_id: crate::StepExecutionId,
        is_compensation: bool,
        deadline_at_millis: u64,
        renewed_at_millis: u64,
    },
    /// Emitted when a step is triggered by an incoming choreography event.
    StepTriggered {
        /// The type of event that triggered this step.
        triggering_event: Box<str>,
        /// The timestamp (in milliseconds since epoch) when the step was triggered.
        triggered_at_millis: u64,
    },
    /// Emitted when step execution begins.
    StepExecutionStarted {
        /// The current attempt number (1 for initial attempt, incremented on retries).
        attempt: u32,
        /// The timestamp (in milliseconds since epoch) when execution started.
        started_at_millis: u64,
    },
    /// Emitted when step execution completes successfully.
    StepExecutionCompleted {
        /// The output produced by the step execution.
        output: Vec<u8>,
        /// Data stored for potential compensation if rollback is needed.
        compensation_data: Vec<u8>,
        /// The timestamp (in milliseconds since epoch) when execution completed.
        completed_at_millis: u64,
    },
    /// Emitted when step execution fails.
    StepExecutionFailed {
        /// The error message describing why execution failed.
        error: Box<str>,
        /// Whether compensation is required due to this failure.
        requires_compensation: bool,
        /// The timestamp (in milliseconds since epoch) when execution failed.
        failed_at_millis: u64,
    },
    /// Emitted when compensation execution begins.
    CompensationStarted {
        /// The current attempt number (1 for initial attempt, incremented on retries).
        attempt: u32,
        /// The timestamp (in milliseconds since epoch) when compensation started.
        started_at_millis: u64,
    },
    /// Emitted when compensation completes successfully.
    CompensationCompleted {
        /// The timestamp (in milliseconds since epoch) when compensation completed.
        completed_at_millis: u64,
    },
    /// Emitted when compensation fails.
    CompensationFailed {
        /// The error message describing why compensation failed.
        error: Box<str>,
        /// Whether the system state is ambiguous (partial compensation may have occurred).
        is_ambiguous: bool,
        /// The timestamp (in milliseconds since epoch) when compensation failed.
        failed_at_millis: u64,
    },
    /// Durable copy of the compensation request that caused external rollback work.
    CompensationRequestRecorded {
        context: SagaContext,
        failed_step: Box<str>,
        reason: Box<str>,
        failure: SagaFailureDetails,
        steps_to_compensate: Vec<Box<str>>,
        requested_at_millis: u64,
    },
    /// Emitted when a participant is quarantined due to unrecoverable errors.
    Quarantined {
        /// The reason the participant was quarantined.
        reason: Box<str>,
        /// The timestamp (in milliseconds since epoch) when quarantine occurred.
        quarantined_at_millis: u64,
    },
    /// Emitted when an async step is accepted and must survive participant restart.
    AcceptedStepRecorded {
        /// Saga context stamped at acceptance time.
        context: SagaContext,
        /// Participant that accepted responsibility for the step.
        participant_id: Box<str>,
        /// External or participant-local execution identifier.
        execution_id: StepExecutionId,
        /// Resettable idle timeout duration in milliseconds.
        idle_timeout_millis: u64,
        /// Non-resettable hard timeout duration in milliseconds.
        hard_timeout_millis: u64,
        /// Terminal outcome used when the accepted step times out.
        timeout_outcome: AcceptedStepTimeoutOutcome,
        /// Original workflow input needed for deterministic recovery.
        saga_input: Vec<u8>,
        /// Compensation data for an accepted step that owns an external effect.
        compensation_data: Vec<u8>,
        /// Timestamp when the participant accepted the step.
        accepted_at_millis: u64,
        /// Current resettable idle deadline in epoch milliseconds.
        deadline_at_millis: u64,
        /// Non-resettable hard deadline in epoch milliseconds.
        hard_deadline_at_millis: u64,
    },
    /// Durable metadata for compensation awaiting authoritative resolution.
    AcceptedCompensationRecorded {
        context: SagaContext,
        participant_id: Box<str>,
        execution_id: StepExecutionId,
        /// Original workflow input needed for deterministic participant recovery.
        saga_input: Vec<u8>,
        /// Exact compensation input accepted by the participant.
        compensation_data: Vec<u8>,
        idle_timeout_millis: u64,
        hard_timeout_millis: u64,
        accepted_at_millis: u64,
        deadline_at_millis: u64,
        hard_deadline_at_millis: u64,
    },
    /// Durable identity of a participant run (appended; never reorders earlier variants).
    ///
    /// A run is identified by saga id (journal key), `saga_type` and
    /// `saga_started_at_millis`.
    ParticipantRunRecorded {
        saga_type: Box<str>,
        saga_started_at_millis: u64,
        recorded_at_millis: u64,
    },
    /// Durable terminal tombstone for one participant run. Retained so replay of the
    /// same run stays fenced after restart and after in-memory cache eviction.
    ParticipantTerminalRecorded {
        saga_type: Box<str>,
        saga_started_at_millis: u64,
        outcome: ParticipantTerminalKind,
        reason: Box<str>,
        recorded_at_millis: u64,
    },
    /// Typed recovery evidence when the ordinary result write failed after an
    /// effect. This is not a successful result and never authorizes replay.
    /// Compensation bytes stay out of public quarantine reasons and logs.
    ParticipantReconciliationEvidence {
        context: SagaContext,
        output: Vec<u8>,
        compensation_data: Vec<u8>,
        reason: Box<str>,
        recorded_at_millis: u64,
    },
    /// Confirmed forward outcome, including the original input/context for safe
    /// retransmission. Appended tag 15; unconfirmed result rows are not this proof.
    ParticipantForwardOutcomeRecorded { outcome: ParticipantForwardOutcome },
    /// Durable observation that an incoming dependency step completed for this
    /// run. The context names the dependency step (`context.step_name`) and the
    /// exact run identity. Appended tag 16. This is receipt metadata, not
    /// execution evidence: a history of only these rows is idle.
    ParticipantDependencyCompletedRecorded {
        context: SagaContext,
        recorded_at_millis: u64,
    },
    /// Typed recovery evidence when forward outcome persistence failed after a
    /// declared external effect was dispatched. Preserves `effect` and `receipt`
    /// for operator reconciliation without authorizing automatic replay. Appended tag 17.
    ParticipantEffectReconciliationEvidence {
        context: SagaContext,
        output: Vec<u8>,
        compensation_data: Vec<u8>,
        effect: Option<Box<str>>,
        receipt: Option<Box<str>>,
        reason: Box<str>,
        recorded_at_millis: u64,
    },
}

/// Run-scoping classification for a [`ParticipantEvent`].
#[allow(dead_code)] // Consumed by subsequent remediation waves
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EventRunScope<'a> {
    RunBoundary {
        saga_type: &'a str,
        started_at_millis: u64,
    },
    TerminalBoundary {
        saga_type: &'a str,
        started_at_millis: u64,
        outcome: ParticipantTerminalKind,
    },
    Explicit {
        context: &'a SagaContext,
    },
    Implicit,
}

impl ParticipantEvent {
    #[allow(dead_code)] // Consumed by subsequent remediation waves
    pub(crate) fn run_scope(&self) -> EventRunScope<'_> {
        match self {
            Self::ParticipantRunRecorded {
                saga_type,
                saga_started_at_millis,
                ..
            } => EventRunScope::RunBoundary {
                saga_type: saga_type.as_ref(),
                started_at_millis: *saga_started_at_millis,
            },
            Self::ParticipantTerminalRecorded {
                saga_type,
                saga_started_at_millis,
                outcome,
                ..
            } => EventRunScope::TerminalBoundary {
                saga_type: saga_type.as_ref(),
                started_at_millis: *saga_started_at_millis,
                outcome: *outcome,
            },
            Self::AcceptedDeadlineRenewed { context, .. }
            | Self::CompensationRequestRecorded { context, .. }
            | Self::AcceptedStepRecorded { context, .. }
            | Self::AcceptedCompensationRecorded { context, .. }
            | Self::ParticipantReconciliationEvidence { context, .. }
            | Self::ParticipantDependencyCompletedRecorded { context, .. }
            | Self::ParticipantEffectReconciliationEvidence { context, .. } => {
                EventRunScope::Explicit { context }
            }
            Self::ParticipantForwardOutcomeRecorded { outcome } => EventRunScope::Explicit {
                context: &outcome.context,
            },
            Self::StepTriggered { .. }
            | Self::StepExecutionStarted { .. }
            | Self::StepExecutionCompleted { .. }
            | Self::StepExecutionFailed { .. }
            | Self::CompensationStarted { .. }
            | Self::CompensationCompleted { .. }
            | Self::CompensationFailed { .. }
            | Self::Quarantined { .. } => EventRunScope::Implicit,
        }
    }

    #[allow(dead_code)] // Consumed by subsequent remediation waves
    pub(crate) fn explicit_run_identity(&self) -> Option<(&str, u64)> {
        match self.run_scope() {
            EventRunScope::RunBoundary {
                saga_type,
                started_at_millis,
            }
            | EventRunScope::TerminalBoundary {
                saga_type,
                started_at_millis,
                ..
            } => Some((saga_type, started_at_millis)),
            EventRunScope::Explicit { context } => {
                Some((context.saga_type(), context.saga_started_at_millis()))
            }
            EventRunScope::Implicit => None,
        }
    }
}

/// Terminal classification stored in a participant terminal tombstone.
#[derive(Clone, Copy, Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum ParticipantTerminalKind {
    Completed,
    Failed,
    /// Needs explicit operator resolution; blocks reuse of the saga id.
    Quarantined,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AcceptedStepTimeoutOutcome, SagaId, StepExecutionId};

    fn sample_context() -> SagaContext {
        SagaContext::from_parts(
            SagaId::new(42),
            "order_flow",
            "reserve",
            42,
            1,
            2,
            0,
            0,
            [0; 32],
            1234,
            1234,
        )
    }

    #[test]
    fn participant_event_run_scope_classifies_all_variants() {
        let ctx = sample_context();
        let exec_id = StepExecutionId::new("exec-1");

        let run_boundary = ParticipantEvent::ParticipantRunRecorded {
            saga_type: "order_flow".into(),
            saga_started_at_millis: 1234,
            recorded_at_millis: 1234,
        };
        assert_eq!(
            run_boundary.run_scope(),
            EventRunScope::RunBoundary {
                saga_type: "order_flow",
                started_at_millis: 1234,
            }
        );
        assert_eq!(
            run_boundary.explicit_run_identity(),
            Some(("order_flow", 1234))
        );

        let terminal_boundary = ParticipantEvent::ParticipantTerminalRecorded {
            saga_type: "order_flow".into(),
            saga_started_at_millis: 1234,
            outcome: ParticipantTerminalKind::Quarantined,
            reason: "bad".into(),
            recorded_at_millis: 1235,
        };
        assert_eq!(
            terminal_boundary.run_scope(),
            EventRunScope::TerminalBoundary {
                saga_type: "order_flow",
                started_at_millis: 1234,
                outcome: ParticipantTerminalKind::Quarantined,
            }
        );
        assert_eq!(
            terminal_boundary.explicit_run_identity(),
            Some(("order_flow", 1234))
        );

        let explicit_events = vec![
            ParticipantEvent::AcceptedDeadlineRenewed {
                context: ctx.clone(),
                execution_id: exec_id.clone(),
                is_compensation: false,
                deadline_at_millis: 2000,
                renewed_at_millis: 1500,
            },
            ParticipantEvent::CompensationRequestRecorded {
                context: ctx.clone(),
                failed_step: "charge".into(),
                reason: "declined".into(),
                failure: SagaFailureDetails {
                    step_name: "charge".into(),
                    participant_id: "billing".into(),
                    error_code: None,
                    error_message: "declined".into(),
                    at_millis: 1500,
                },
                steps_to_compensate: vec!["reserve".into()],
                requested_at_millis: 1500,
            },
            ParticipantEvent::AcceptedStepRecorded {
                context: ctx.clone(),
                participant_id: "reserve".into(),
                execution_id: exec_id.clone(),
                idle_timeout_millis: 100,
                hard_timeout_millis: 200,
                timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                saga_input: Vec::new(),
                compensation_data: Vec::new(),
                accepted_at_millis: 1500,
                deadline_at_millis: 1600,
                hard_deadline_at_millis: 1700,
            },
            ParticipantEvent::AcceptedCompensationRecorded {
                context: ctx.clone(),
                participant_id: "reserve".into(),
                execution_id: exec_id,
                saga_input: Vec::new(),
                compensation_data: Vec::new(),
                idle_timeout_millis: 100,
                hard_timeout_millis: 200,
                accepted_at_millis: 1500,
                deadline_at_millis: 1600,
                hard_deadline_at_millis: 1700,
            },
            ParticipantEvent::ParticipantReconciliationEvidence {
                context: ctx.clone(),
                output: Vec::new(),
                compensation_data: Vec::new(),
                reason: "reconcile".into(),
                recorded_at_millis: 1500,
            },
            ParticipantEvent::ParticipantForwardOutcomeRecorded {
                outcome: ParticipantForwardOutcome {
                    context: ctx.clone(),
                    output: Vec::new(),
                    saga_input: Vec::new(),
                    compensation_data: Vec::new(),
                    effect: None,
                    receipt: None,
                    recorded_at_millis: 1500,
                },
            },
            ParticipantEvent::ParticipantDependencyCompletedRecorded {
                context: ctx.clone(),
                recorded_at_millis: 1500,
            },
            ParticipantEvent::ParticipantEffectReconciliationEvidence {
                context: ctx.clone(),
                output: Vec::new(),
                compensation_data: Vec::new(),
                effect: Some("charge".into()),
                receipt: Some("r1".into()),
                reason: "reconcile".into(),
                recorded_at_millis: 1500,
            },
        ];
        for event in &explicit_events {
            assert_eq!(event.run_scope(), EventRunScope::Explicit { context: &ctx });
            assert_eq!(event.explicit_run_identity(), Some(("order_flow", 1234)));
        }

        let implicit_events = vec![
            ParticipantEvent::StepTriggered {
                triggering_event: "saga_started".into(),
                triggered_at_millis: 1,
            },
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 2,
            },
            ParticipantEvent::StepExecutionCompleted {
                output: Vec::new(),
                compensation_data: Vec::new(),
                completed_at_millis: 3,
            },
            ParticipantEvent::StepExecutionFailed {
                error: "err".into(),
                requires_compensation: false,
                failed_at_millis: 4,
            },
            ParticipantEvent::CompensationStarted {
                attempt: 1,
                started_at_millis: 5,
            },
            ParticipantEvent::CompensationCompleted {
                completed_at_millis: 6,
            },
            ParticipantEvent::CompensationFailed {
                error: "err".into(),
                is_ambiguous: false,
                failed_at_millis: 7,
            },
            ParticipantEvent::Quarantined {
                reason: "boom".into(),
                quarantined_at_millis: 8,
            },
        ];
        for event in &implicit_events {
            assert_eq!(event.run_scope(), EventRunScope::Implicit);
            assert_eq!(event.explicit_run_identity(), None);
        }
    }

    #[test]
    fn saga_reply_error_display_and_as_str() {
        let expired = SagaReplyError::Expired;
        assert_eq!(expired.as_str(), "terminal waiter expired after ttl");
        assert_eq!(expired.to_string(), "terminal waiter expired after ttl");

        let shutdown = SagaReplyError::BusShutdown;
        assert_eq!(
            shutdown.as_str(),
            "saga bus shut down before terminal outcome"
        );
        assert_eq!(
            shutdown.to_string(),
            "saga bus shut down before terminal outcome"
        );

        let rejected = SagaReplyError::StartRejected {
            reason: "capacity full".into(),
        };
        assert_eq!(rejected.as_str(), "capacity full");
        assert_eq!(rejected.to_string(), "saga start rejected: capacity full");

        let closed = SagaReplyError::Closed("terminal waiter registry full".into());
        assert_eq!(closed.as_str(), "terminal waiter registry full");
        assert_eq!(closed.to_string(), "terminal waiter registry full");
    }
}
