//! Saga events

use super::{AcceptedStepTimeoutOutcome, SagaContext, StepExecutionId};

/// Error returned to a caller waiting for a saga terminal outcome.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SagaReplyError {
    /// The terminal waiter expired after its TTL elapsed.
    #[error("terminal waiter expired after ttl")]
    Expired,
    /// The saga bus shut down before a terminal outcome arrived.
    #[error("saga bus shut down before terminal outcome")]
    BusShutdown,
    /// Starting the saga was rejected before execution began.
    #[error("saga start rejected: {reason}")]
    StartRejected {
        /// Reason the saga start was rejected.
        reason: Box<str>,
    },
    /// The reply channel closed with the provided error message.
    #[error("{0}")]
    Closed(Box<str>),
}

impl SagaReplyError {
    /// Returns the error message string without the variant prefix.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Expired => "terminal waiter expired after ttl",
            Self::BusShutdown => "saga bus shut down before terminal outcome",
            Self::StartRejected { reason } => reason.as_ref(),
            Self::Closed(message) => message.as_ref(),
        }
    }

    /// Returns a stable variant identifier distinguishing all error kinds.
    #[must_use]
    pub fn kind_str(&self) -> &'static str {
        match self {
            Self::Expired => "expired",
            Self::BusShutdown => "bus_shutdown",
            Self::StartRejected { .. } => "start_rejected",
            Self::Closed(_) => "closed",
        }
    }
}

/// Result delivered to a saga terminal outcome waiter.
pub type SagaTerminalReplyResult = Result<SagaTerminalReply, SagaReplyError>;
/// Backward-compatible alias for [`SagaTerminalReplyResult`].
pub type SagaReplyToResult = SagaTerminalReplyResult;
/// One-shot reply handle used to deliver a [`SagaTerminalReplyResult`].
pub type SagaReplyToHandle = icanact_core::local_sync::ReplyTo<SagaTerminalReplyResult>;

/// Structured failure metadata captured from a failing saga step.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct SagaFailureDetails {
    /// Name of the step that failed.
    pub step_name: Box<str>,
    /// Identifier of the participant that reported the failure.
    pub participant_id: Box<str>,
    /// Optional machine-readable error code.
    pub error_code: Option<Box<str>>,
    /// Human-readable error message describing the failure.
    pub error_message: Box<str>,
    /// Failure timestamp in epoch milliseconds.
    pub at_millis: u64,
}

impl SagaFailureDetails {
    /// Constructs a new [`SagaFailureDetails`] record.
    #[must_use]
    pub fn new(
        step_name: impl Into<Box<str>>,
        participant_id: impl Into<Box<str>>,
        error_code: Option<Box<str>>,
        error_message: impl Into<Box<str>>,
        at_millis: u64,
    ) -> Self {
        Self {
            step_name: step_name.into(),
            participant_id: participant_id.into(),
            error_code,
            error_message: error_message.into(),
            at_millis,
        }
    }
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
        /// The saga context containing identifiers and metadata.
        context: SagaContext,
        /// Participant that accepted responsibility for this compensation.
        participant_id: Box<str>,
        /// External or participant-local compensation execution identifier.
        execution_id: StepExecutionId,
        /// Resettable idle deadline in epoch milliseconds.
        deadline_at_millis: u64,
        /// Non-resettable hard deadline in epoch milliseconds.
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

/// Terminal outcome reported for a completed, failed, or quarantined saga.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SagaTerminalOutcome {
    /// The saga completed successfully.
    Completed {
        /// The saga context containing identifiers and metadata.
        context: SagaContext,
    },
    /// The saga failed and reached a terminal failure state.
    Failed {
        /// The saga context containing identifiers and metadata.
        context: SagaContext,
        /// The reason for the saga failure.
        reason: Box<str>,
        /// Optional structured failure metadata preserved from the failing step.
        failure: Option<SagaFailureDetails>,
    },
    /// The saga was quarantined due to unrecoverable or ambiguous state.
    Quarantined {
        /// The saga context containing identifiers and metadata.
        context: SagaContext,
        /// The reason the saga was quarantined.
        reason: Box<str>,
        /// The step during which quarantine occurred.
        step: Box<str>,
        /// The participant that triggered quarantine.
        participant_id: Box<str>,
    },
}

/// Reply payload delivered to a waiter when a saga reaches a terminal outcome.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SagaTerminalReply {
    /// Identifier of the participant or component sending the terminal reply.
    pub responder: Box<str>,
    /// Terminal outcome of the saga.
    pub outcome: SagaTerminalOutcome,
}

/// Backward-compatible alias for [`SagaTerminalReply`].
pub type SagaReplyTo = SagaTerminalReply;

impl SagaChoreographyEvent {
    /// Constructs a `StepCompleted` event without a declared external effect.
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

    /// Constructs a `StepCompleted` event carrying a declared external effect.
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

    /// Constructs a `SagaFailed` event with `failure` set to `None`.
    #[must_use]
    pub fn saga_failed_default(context: SagaContext, reason: Box<str>) -> Self {
        Self::SagaFailed {
            context,
            reason,
            failure: None,
        }
    }

    /// Constructs a `StepFailed` event using `context.step_name` as the participant identifier and no error code.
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

    /// Constructs a `StepFailed` event for an explicit participant and optional error code.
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

    /// Converts a terminal event into its corresponding `SagaTerminalOutcome`, or `None` for non-terminal events.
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
    /// Saga context captured when the forward outcome was recorded.
    pub context: SagaContext,
    /// Output bytes produced by forward step execution.
    pub output: Vec<u8>,
    /// Original input payload executed by the step.
    pub saga_input: Vec<u8>,
    /// Data stored for potential compensation if rollback is needed.
    pub compensation_data: Vec<u8>,
    /// Optional declared external effect identifier.
    pub effect: Option<Box<str>>,
    /// Optional durable receipt returned when dispatching the declared effect.
    pub receipt: Option<Box<str>>,
    /// Timestamp in epoch milliseconds when the outcome was recorded.
    pub recorded_at_millis: u64,
}

impl ParticipantForwardOutcome {
    /// Builds the `StepCompleted` choreography event corresponding to this forward outcome.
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
        /// Saga context for the renewed accepted execution.
        context: SagaContext,
        /// Identifier of the accepted execution whose deadline was renewed.
        execution_id: crate::StepExecutionId,
        /// Whether the renewed execution is a compensation rather than a forward step.
        is_compensation: bool,
        /// Updated resettable idle deadline in epoch milliseconds.
        deadline_at_millis: u64,
        /// Timestamp in epoch milliseconds when the deadline was renewed.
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
        /// Saga context for the compensation request.
        context: SagaContext,
        /// Name of the step that triggered compensation.
        failed_step: Box<str>,
        /// Reason compensation was requested.
        reason: Box<str>,
        /// Failure evidence that triggered compensation.
        failure: SagaFailureDetails,
        /// Names of steps to compensate, in reverse execution order.
        steps_to_compensate: Vec<Box<str>>,
        /// Timestamp in epoch milliseconds when compensation was requested.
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
        /// Saga context stamped at acceptance time.
        context: SagaContext,
        /// Participant that accepted responsibility for the compensation.
        participant_id: Box<str>,
        /// External or participant-local compensation execution identifier.
        execution_id: StepExecutionId,
        /// Original workflow input needed for deterministic participant recovery.
        saga_input: Vec<u8>,
        /// Exact compensation input accepted by the participant.
        compensation_data: Vec<u8>,
        /// Resettable idle timeout duration in milliseconds.
        idle_timeout_millis: u64,
        /// Non-resettable hard timeout duration in milliseconds.
        hard_timeout_millis: u64,
        /// Timestamp in epoch milliseconds when compensation was accepted.
        accepted_at_millis: u64,
        /// Current resettable idle deadline in epoch milliseconds.
        deadline_at_millis: u64,
        /// Non-resettable hard deadline in epoch milliseconds.
        hard_deadline_at_millis: u64,
    },
    /// Durable identity of a participant run (appended; never reorders earlier variants).
    ///
    /// A run is identified by saga id (journal key), `saga_type` and
    /// `saga_started_at_millis`.
    ParticipantRunRecorded {
        /// Saga workflow type name for the run.
        saga_type: Box<str>,
        /// Start timestamp of the saga run in epoch milliseconds.
        saga_started_at_millis: u64,
        /// Timestamp in epoch milliseconds when the run identity was recorded.
        recorded_at_millis: u64,
    },
    /// Durable terminal tombstone for one participant run. Retained so replay of the
    /// same run stays fenced after restart and after in-memory cache eviction.
    ParticipantTerminalRecorded {
        /// Saga workflow type name for the run.
        saga_type: Box<str>,
        /// Start timestamp of the saga run in epoch milliseconds.
        saga_started_at_millis: u64,
        /// Terminal classification recorded for the run.
        outcome: ParticipantTerminalKind,
        /// Reason associated with the terminal outcome.
        reason: Box<str>,
        /// Timestamp in epoch milliseconds when the terminal tombstone was recorded.
        recorded_at_millis: u64,
    },
    /// Typed recovery evidence when the ordinary result write failed after an
    /// effect. This is not a successful result and never authorizes replay.
    /// Compensation bytes stay out of public quarantine reasons and logs.
    ParticipantReconciliationEvidence {
        /// Saga context for the execution requiring reconciliation.
        context: SagaContext,
        /// Output bytes produced before the result write failed.
        output: Vec<u8>,
        /// Compensation bytes retained for operator reconciliation.
        compensation_data: Vec<u8>,
        /// Reason the ordinary result write failed.
        reason: Box<str>,
        /// Timestamp in epoch milliseconds when the evidence was recorded.
        recorded_at_millis: u64,
    },
    /// Confirmed forward outcome, including the original input/context for safe
    /// retransmission. Appended tag 15; unconfirmed result rows are not this proof.
    ParticipantForwardOutcomeRecorded {
        /// Durable forward outcome snapshot for safe retransmission.
        outcome: ParticipantForwardOutcome,
    },
    /// Durable observation that an incoming dependency step completed for this
    /// run. The context names the dependency step (`context.step_name`) and the
    /// exact run identity. Appended tag 16. This is receipt metadata, not
    /// execution evidence: a history of only these rows is idle.
    ParticipantDependencyCompletedRecorded {
        /// Saga context naming the completed dependency step and run identity.
        context: SagaContext,
        /// Timestamp in epoch milliseconds when completion was observed.
        recorded_at_millis: u64,
    },
    /// Typed recovery evidence when forward outcome persistence failed after a
    /// declared external effect was dispatched. Preserves `effect` and `receipt`
    /// for operator reconciliation without authorizing automatic replay. Appended tag 17.
    ParticipantEffectReconciliationEvidence {
        /// Saga context for the execution requiring reconciliation.
        context: SagaContext,
        /// Output bytes produced before persistence failed.
        output: Vec<u8>,
        /// Compensation bytes retained for operator reconciliation.
        compensation_data: Vec<u8>,
        /// Optional declared external effect identifier.
        effect: Option<Box<str>>,
        /// Optional durable receipt returned when dispatching the effect.
        receipt: Option<Box<str>>,
        /// Reason forward outcome persistence failed.
        reason: Box<str>,
        /// Timestamp in epoch milliseconds when the evidence was recorded.
        recorded_at_millis: u64,
    },
}

/// Run-scoping classification for a [`ParticipantEvent`].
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
    /// The participant run completed successfully.
    Completed,
    /// The participant run failed without requiring operator quarantine.
    Failed,
    /// Needs explicit operator resolution; blocks reuse of the saga id.
    Quarantined,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AcceptedStepTimeoutOutcome, SagaId, StepExecutionId};

    fn sample_context() -> SagaContext {
        SagaContext::from_parts_unchecked(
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
