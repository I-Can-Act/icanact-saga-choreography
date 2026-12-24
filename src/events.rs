//! Saga events

use super::{AcceptedStepTimeoutOutcome, SagaContext, StepExecutionId};

pub type SagaReplyToResult = Result<SagaReplyTo, String>;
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

/// Terminal classification stored in a participant terminal tombstone.
#[derive(Clone, Copy, Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum ParticipantTerminalKind {
    Completed,
    Failed,
    /// Needs explicit operator resolution; blocks reuse of the saga id.
    Quarantined,
}
