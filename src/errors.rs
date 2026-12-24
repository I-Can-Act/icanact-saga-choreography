//! Error types for saga execution and compensation

use std::time::Duration;

#[derive(Clone, Debug, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct StepExecutionId(Box<str>);

impl StepExecutionId {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into().into_boxed_str())
    }
}

impl AsRef<str> for StepExecutionId {
    fn as_ref(&self) -> &str {
        self.0.as_ref()
    }
}

impl std::fmt::Display for StepExecutionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_ref())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum AcceptedStepTimeoutOutcome {
    FailStep { requires_compensation: bool },
    QuarantineSaga,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedStepPolicy {
    pub idle_timeout: Duration,
    pub hard_timeout: Duration,
    pub timeout_outcome: AcceptedStepTimeoutOutcome,
}

impl AcceptedStepPolicy {
    #[must_use = "policy validation errors must be checked before accepting step work"]
    pub fn validate(&self) -> Result<(), AcceptedStepPolicyError> {
        if self.idle_timeout < Duration::from_millis(1) {
            return Err(AcceptedStepPolicyError::ZeroIdleTimeout);
        }
        if self.hard_timeout < Duration::from_millis(1) {
            return Err(AcceptedStepPolicyError::ZeroHardTimeout);
        }
        if self.idle_timeout > self.hard_timeout {
            return Err(AcceptedStepPolicyError::IdleTimeoutExceedsHardTimeout {
                idle_timeout: self.idle_timeout,
                hard_timeout: self.hard_timeout,
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AcceptedStepPolicyError {
    #[error("accepted step idle timeout must be at least 1ms")]
    ZeroIdleTimeout,
    #[error("accepted step hard timeout must be at least 1ms")]
    ZeroHardTimeout,
    #[error(
        "accepted step idle timeout ({idle_timeout:?}) exceeds hard timeout ({hard_timeout:?})"
    )]
    IdleTimeoutExceedsHardTimeout {
        idle_timeout: Duration,
        hard_timeout: Duration,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedStepCompletion {
    pub completed_at_millis: u64,
    pub output: Vec<u8>,
    pub compensation_data: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedStepFailure {
    pub failed_at_millis: u64,
    pub reason: Box<str>,
    pub requires_compensation: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AcceptedStepError {
    #[error("step execution {execution_id} for saga {saga_id} is already accepted")]
    AlreadyAccepted {
        saga_id: super::SagaId,
        execution_id: StepExecutionId,
    },
    #[error("step execution {execution_id} for saga {saga_id} was not found")]
    NotFound {
        saga_id: super::SagaId,
        execution_id: StepExecutionId,
    },
    #[error("execution id mismatch for saga {saga_id}: expected {expected}, actual {actual}")]
    ExecutionIdMismatch {
        saga_id: super::SagaId,
        expected: StepExecutionId,
        actual: StepExecutionId,
    },
    #[error(
        "workflow participant not found for saga {saga_id} (type `{saga_type}`, step `{step_name}`)"
    )]
    WorkflowNotFound {
        saga_id: super::SagaId,
        saga_type: Box<str>,
        step_name: Box<str>,
    },
    #[error("step execution {execution_id} for saga {saga_id} is already resolved")]
    AlreadyResolved {
        saga_id: super::SagaId,
        execution_id: StepExecutionId,
    },
    #[error("step execution {execution_id} for saga {saga_id} is already terminal")]
    AlreadyTerminal {
        saga_id: super::SagaId,
        execution_id: StepExecutionId,
    },
    #[error("invalid policy for step execution {execution_id}: {source}")]
    InvalidPolicy {
        execution_id: StepExecutionId,
        #[source]
        source: AcceptedStepPolicyError,
    },
    #[error("durability error for step execution {execution_id} in saga {saga_id}: {error}")]
    Durability {
        saga_id: super::SagaId,
        execution_id: StepExecutionId,
        error: Box<str>,
    },
    #[error(
        "step execution {execution_id} for saga {saga_id} committed durably, but publishing `{}` failed: {source}",
        event.event_type()
    )]
    PublishFailed {
        saga_id: super::SagaId,
        execution_id: StepExecutionId,
        event: Box<crate::SagaChoreographyEvent>,
        #[source]
        source: crate::SagaSupportPublishError,
    },
}

/// Output from step execution
#[derive(Clone, Debug)]
pub enum StepOutput {
    /// The participant durably accepted responsibility and will resolve later.
    Accepted {
        /// Stable external or participant-local execution identity.
        execution_id: StepExecutionId,
        /// Per-execution timeout policy.
        policy: AcceptedStepPolicy,
        /// Data required to release any side effect if the accepted step fails.
        compensation_data: Vec<u8>,
    },
    /// Step completed successfully
    Completed {
        /// Output data (passed to next step or stored)
        output: Vec<u8>,
        /// Data needed for compensation (stored until saga completes)
        compensation_data: Vec<u8>,
    },
    /// Step completed with an effect to emit
    CompletedWithEffect {
        /// Output data
        output: Vec<u8>,
        /// Compensation data
        compensation_data: Vec<u8>,
        /// Effect identifier. It must be handed to the participant's
        /// `dispatch_effect` hook; framework code must not discard it or treat the
        /// step as durably complete until the hook returns durable evidence.
        effect: Box<str>,
    },
}

/// Borrowed request handed to a participant `dispatch_effect` hook.
#[derive(Clone, Copy, Debug)]
pub struct EffectDispatchRequest<'a> {
    pub context: &'a super::SagaContext,
    /// Effect identifier carried by `StepOutput::CompletedWithEffect`.
    pub effect: &'a str,
    pub output: &'a [u8],
    pub compensation_data: &'a [u8],
}

/// Durable evidence that an effect was handed off.
///
/// Returning this asserts the hand-off survives a restart (for example an outbox
/// row or an idempotent downstream acknowledgement). Fire-and-forget remote
/// sends must NOT return it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EffectDispatchOutcome {
    Durable {
        /// Stable receipt/idempotency reference recorded as evidence.
        receipt: Box<str>,
    },
}

/// Effect dispatch failure. Both variants fail closed: the step must not be
/// reported as successfully completed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EffectDispatchError {
    /// The participant has no durable dispatch implementation (the default).
    Unsupported { effect: Box<str> },
    /// Dispatch failed; `ambiguous` means the effect may have been handed off.
    Failed { reason: Box<str>, ambiguous: bool },
}

impl std::fmt::Display for EffectDispatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unsupported { effect } => {
                write!(f, "no durable dispatch implemented for effect `{effect}`")
            }
            Self::Failed { reason, ambiguous } => {
                write!(
                    f,
                    "effect dispatch failed (ambiguous={ambiguous}): {reason}"
                )
            }
        }
    }
}

impl std::error::Error for EffectDispatchError {}

/// Output from compensation execution.
#[derive(Clone, Debug)]
pub enum CompensationOutput {
    /// Compensation completed synchronously.
    Completed,
    /// Compensation was dispatched and will resolve from authoritative state later.
    Accepted {
        /// Stable compensation execution identity.
        execution_id: StepExecutionId,
        /// Deadline policy; compensation timeout must quarantine ambiguous state.
        policy: AcceptedStepPolicy,
    },
}

/// Completion data for a previously accepted compensation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedCompensationCompletion {
    pub completed_at_millis: u64,
}

/// Failure data for a previously accepted compensation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedCompensationFailure {
    pub failed_at_millis: u64,
    pub reason: Box<str>,
    pub is_ambiguous: bool,
}

/// Error from step execution
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StepError {
    /// Permanent error - fail saga without compensation
    #[error("terminal step error: {reason}")]
    Terminal {
        /// Error description
        reason: Box<str>,
    },
    /// Error that requires compensation
    #[error("step error requiring compensation: {reason}")]
    RequireCompensation {
        /// Error description
        reason: Box<str>,
    },
}

impl StepError {
    /// Check if this error requires compensation
    pub fn requires_compensation(&self) -> bool {
        matches!(self, Self::RequireCompensation { .. })
    }
}

/// Error from compensation execution
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CompensationError {
    /// Ambiguous state - compensation may or may not have applied
    #[error("ambiguous compensation error: {reason}")]
    Ambiguous {
        /// Error description
        reason: Box<str>,
    },
    /// Terminal failure - cannot compensate
    #[error("terminal compensation error: {reason}")]
    Terminal {
        /// Error description
        reason: Box<str>,
    },
}

impl CompensationError {
    /// Check if state is ambiguous
    pub fn is_ambiguous(&self) -> bool {
        matches!(self, Self::Ambiguous { .. })
    }
}
