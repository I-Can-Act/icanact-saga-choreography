//! Error types for saga execution and compensation

use std::time::Duration;

/// Maximum permitted byte length for a [`StepExecutionId`].
const MAX_STEP_EXECUTION_ID_LEN: usize = 256;

/// Validation error returned by [`StepExecutionId::try_new`] and [`StepExecutionId::validate`].
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StepExecutionIdError {
    /// The step execution identifier was empty.
    #[error("step execution id must not be empty")]
    Empty,
    /// The step execution identifier exceeded the maximum permitted byte length.
    #[error("step execution id length ({len}) exceeds maximum ({max})")]
    TooLong {
        /// Byte length of the rejected identifier.
        len: usize,
        /// Maximum permitted byte length.
        max: usize,
    },
    /// The step execution identifier contained non-ASCII, whitespace, or control characters.
    #[error("step execution id must contain only printable non-whitespace ASCII characters")]
    InvalidCharacters,
}

/// Stable identifier for an accepted step or compensation execution.
#[derive(Clone, Debug, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct StepExecutionId(Box<str>);

impl StepExecutionId {
    /// Creates a new step execution identifier from the given string value.
    pub fn new(value: impl Into<Box<str>>) -> Self {
        Self(value.into())
    }

    /// Constructs and validates a [`StepExecutionId`].
    pub fn try_new(value: impl Into<Box<str>>) -> Result<Self, StepExecutionIdError> {
        let id = Self(value.into());
        id.validate()?;
        Ok(id)
    }

    /// Validates that this identifier is non-empty, printable non-whitespace ASCII, and at most 256 bytes.
    pub fn validate(&self) -> Result<(), StepExecutionIdError> {
        let raw = self.0.as_ref();
        if raw.is_empty() {
            return Err(StepExecutionIdError::Empty);
        }
        if raw.len() > MAX_STEP_EXECUTION_ID_LEN {
            return Err(StepExecutionIdError::TooLong {
                len: raw.len(),
                max: MAX_STEP_EXECUTION_ID_LEN,
            });
        }
        if !raw
            .bytes()
            .all(|b| b.is_ascii() && !b.is_ascii_whitespace() && !b.is_ascii_control())
        {
            return Err(StepExecutionIdError::InvalidCharacters);
        }
        Ok(())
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

/// Outcome applied when an accepted step reaches its timeout deadline.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum AcceptedStepTimeoutOutcome {
    /// Fails the step when the deadline expires.
    FailStep {
        /// Whether failing the step should trigger compensation.
        requires_compensation: bool,
    },
    /// Quarantines the saga when the deadline expires.
    QuarantineSaga,
}

/// Timeout policy governing an accepted step or compensation execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedStepPolicy {
    pub(crate) idle_timeout: Duration,
    pub(crate) hard_timeout: Duration,
    pub(crate) timeout_outcome: AcceptedStepTimeoutOutcome,
}

impl AcceptedStepPolicy {
    /// Constructs and validates an [`AcceptedStepPolicy`].
    pub fn try_new(
        idle_timeout: Duration,
        hard_timeout: Duration,
        timeout_outcome: AcceptedStepTimeoutOutcome,
    ) -> Result<Self, AcceptedStepPolicyError> {
        let policy = Self {
            idle_timeout,
            hard_timeout,
            timeout_outcome,
        };
        policy.validate()?;
        Ok(policy)
    }

    /// Returns the resettable idle timeout duration.
    #[must_use]
    pub fn idle_timeout(&self) -> Duration {
        self.idle_timeout
    }

    /// Returns the non-resettable maximum lifetime duration.
    #[must_use]
    pub fn hard_timeout(&self) -> Duration {
        self.hard_timeout
    }

    /// Returns the outcome applied when either timeout deadline expires.
    #[must_use]
    pub fn timeout_outcome(&self) -> &AcceptedStepTimeoutOutcome {
        &self.timeout_outcome
    }

    /// Validates that timeout durations are at least 1 ms and `idle_timeout` does not exceed `hard_timeout`.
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

/// Validation error returned by `AcceptedStepPolicy::validate`.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AcceptedStepPolicyError {
    /// The idle timeout was less than 1 ms.
    #[error("accepted step idle timeout must be at least 1ms")]
    ZeroIdleTimeout,
    /// The hard timeout was less than 1 ms.
    #[error("accepted step hard timeout must be at least 1ms")]
    ZeroHardTimeout,
    /// The idle timeout exceeded the hard timeout.
    #[error(
        "accepted step idle timeout ({idle_timeout:?}) exceeds hard timeout ({hard_timeout:?})"
    )]
    IdleTimeoutExceedsHardTimeout {
        /// Configured idle timeout duration.
        idle_timeout: Duration,
        /// Configured hard timeout duration.
        hard_timeout: Duration,
    },
}

/// Completion payload for a previously accepted step execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedStepCompletion {
    /// Completion timestamp in epoch milliseconds.
    pub completed_at_millis: u64,
    /// Output bytes produced by the completed step.
    pub output: Vec<u8>,
    /// Data retained for compensation if the saga rolls back.
    pub compensation_data: Vec<u8>,
}

/// Failure payload for a previously accepted step execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedStepFailure {
    /// Failure timestamp in epoch milliseconds.
    pub failed_at_millis: u64,
    /// Description of why the step failed.
    pub reason: Box<str>,
    /// Whether this failure requires compensating previously completed steps.
    pub requires_compensation: bool,
}

/// Error returned when managing or resolving accepted step or compensation executions.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AcceptedStepError {
    /// The step execution has already been accepted for this saga.
    #[error("step execution {execution_id} for saga {saga_id} is already accepted")]
    AlreadyAccepted {
        /// Identifier of the saga.
        saga_id: super::SagaId,
        /// Identifier of the step execution.
        execution_id: StepExecutionId,
    },
    /// No matching accepted execution was found for this saga.
    #[error("step execution {execution_id} for saga {saga_id} was not found")]
    NotFound {
        /// Identifier of the saga.
        saga_id: super::SagaId,
        /// Identifier of the step execution.
        execution_id: StepExecutionId,
    },
    /// The supplied execution identifier does not match the recorded one.
    #[error("execution id mismatch for saga {saga_id}: expected {expected}, actual {actual}")]
    ExecutionIdMismatch {
        /// Identifier of the saga.
        saga_id: super::SagaId,
        /// Recorded execution identifier.
        expected: StepExecutionId,
        /// Supplied execution identifier.
        actual: StepExecutionId,
    },
    /// No workflow participant matched the saga type and step name.
    #[error(
        "workflow participant not found for saga {saga_id} (type `{saga_type}`, step `{step_name}`)"
    )]
    WorkflowNotFound {
        /// Identifier of the saga.
        saga_id: super::SagaId,
        /// Saga workflow type name.
        saga_type: Box<str>,
        /// Step name within the workflow.
        step_name: Box<str>,
    },
    /// The accepted execution has already been resolved.
    #[error("step execution {execution_id} for saga {saga_id} is already resolved")]
    AlreadyResolved {
        /// Identifier of the saga.
        saga_id: super::SagaId,
        /// Identifier of the step execution.
        execution_id: StepExecutionId,
    },
    /// The saga or execution is already in a terminal state.
    #[error("step execution {execution_id} for saga {saga_id} is already terminal")]
    AlreadyTerminal {
        /// Identifier of the saga.
        saga_id: super::SagaId,
        /// Identifier of the step execution.
        execution_id: StepExecutionId,
    },
    /// The supplied execution identifier failed validation.
    #[error("invalid execution id `{execution_id}`: {source}")]
    InvalidExecutionId {
        /// Identifier of the step execution.
        execution_id: StepExecutionId,
        /// Underlying execution identifier validation error.
        #[source]
        source: StepExecutionIdError,
    },
    /// The supplied timeout policy failed validation.
    #[error("invalid policy for step execution {execution_id}: {source}")]
    InvalidPolicy {
        /// Identifier of the step execution.
        execution_id: StepExecutionId,
        /// Underlying policy validation error.
        #[source]
        source: AcceptedStepPolicyError,
    },
    /// Persisting accepted execution state failed.
    #[error("durability error for step execution {execution_id} in saga {saga_id}: {error}")]
    Durability {
        /// Identifier of the saga.
        saga_id: super::SagaId,
        /// Identifier of the step execution.
        execution_id: StepExecutionId,
        /// Underlying durability error message.
        error: Box<str>,
        /// Underlying participant journal error when caused by a storage failure.
        #[source]
        source: Option<crate::storage::JournalError>,
    },
    /// State committed durably, but publishing the corresponding choreography event failed.
    #[error(
        "step execution {execution_id} for saga {saga_id} committed durably, but publishing `{}` failed: {source}",
        event.event_type()
    )]
    PublishFailed {
        /// Identifier of the saga.
        saga_id: super::SagaId,
        /// Identifier of the step execution.
        execution_id: StepExecutionId,
        /// Choreography event that failed to publish.
        event: Box<crate::SagaChoreographyEvent>,
        /// Underlying publish error.
        #[source]
        source: crate::SagaSupportPublishError,
    },
}

/// Output from step execution
#[non_exhaustive]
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
    /// Saga context for the completed step.
    pub context: &'a super::SagaContext,
    /// Effect identifier carried by `StepOutput::CompletedWithEffect`.
    pub effect: &'a str,
    /// Output bytes produced by the step.
    pub output: &'a [u8],
    /// Compensation bytes recorded for the step.
    pub compensation_data: &'a [u8],
}

/// Durable evidence that an effect was handed off.
///
/// Returning this asserts the hand-off survives a restart (for example an outbox
/// row or an idempotent downstream acknowledgement). Fire-and-forget remote
/// sends must NOT return it.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EffectDispatchOutcome {
    /// The effect hand-off was durably recorded.
    Durable {
        /// Stable receipt/idempotency reference recorded as evidence.
        receipt: Box<str>,
    },
}

/// Effect dispatch failure. Both variants fail closed: the step must not be
/// reported as successfully completed.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum EffectDispatchError {
    /// The participant has no durable dispatch implementation (the default).
    #[error("no durable dispatch implemented for effect `{effect}`")]
    Unsupported {
        /// Effect identifier lacking a durable dispatch implementation.
        effect: Box<str>,
    },
    /// Dispatch failed; `ambiguous` means the effect may have been handed off.
    #[error("effect dispatch failed (ambiguous={ambiguous}): {reason}")]
    Failed {
        /// Description of why effect dispatch failed.
        reason: Box<str>,
        /// Whether the effect may already have been handed off before failing.
        ambiguous: bool,
    },
}

/// Output from compensation execution.
#[non_exhaustive]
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
    /// Completion timestamp in epoch milliseconds.
    pub completed_at_millis: u64,
}

/// Failure data for a previously accepted compensation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedCompensationFailure {
    /// Failure timestamp in epoch milliseconds.
    pub failed_at_millis: u64,
    /// Description of why compensation failed.
    pub reason: Box<str>,
    /// Whether compensation may have partially applied before failing.
    pub is_ambiguous: bool,
}

/// Error from step execution
#[non_exhaustive]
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
#[non_exhaustive]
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn step_execution_id_accepts_str_string_and_boxed_str() {
        let a = StepExecutionId::new("exec-1");
        let b = StepExecutionId::new(String::from("exec-1"));
        let c = StepExecutionId::new(Box::<str>::from("exec-1"));
        assert_eq!(a, b);
        assert_eq!(b, c);
        assert_eq!(a.as_ref(), "exec-1");
    }

    #[test]
    fn round1_step_execution_id_validation_rejects_invalid_values() {
        assert!(StepExecutionId::try_new("exec-1_OK:foo/bar").is_ok());
        assert_eq!(
            StepExecutionId::try_new(""),
            Err(StepExecutionIdError::Empty)
        );
        assert_eq!(
            StepExecutionId::try_new("exec 1"),
            Err(StepExecutionIdError::InvalidCharacters)
        );
        assert_eq!(
            StepExecutionId::try_new("exec\t1"),
            Err(StepExecutionIdError::InvalidCharacters)
        );
        assert_eq!(
            StepExecutionId::try_new("exec\n1"),
            Err(StepExecutionIdError::InvalidCharacters)
        );
        assert_eq!(
            StepExecutionId::try_new("exec-\u{00e9}"),
            Err(StepExecutionIdError::InvalidCharacters)
        );
        assert_eq!(
            StepExecutionId::try_new("a".repeat(257)),
            Err(StepExecutionIdError::TooLong { len: 257, max: 256 })
        );
        assert!(StepExecutionId::try_new("a".repeat(256)).is_ok());
    }

    #[test]
    fn accepted_step_policy_try_new_validates_and_exposes_getters() {
        let outcome = AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: true,
        };
        let policy = AcceptedStepPolicy::try_new(
            Duration::from_millis(50),
            Duration::from_millis(500),
            outcome.clone(),
        )
        .expect("valid policy must succeed");
        assert_eq!(policy.idle_timeout(), Duration::from_millis(50));
        assert_eq!(policy.hard_timeout(), Duration::from_millis(500));
        assert_eq!(policy.timeout_outcome(), &outcome);

        assert_eq!(
            AcceptedStepPolicy::try_new(
                Duration::ZERO,
                Duration::from_millis(500),
                AcceptedStepTimeoutOutcome::QuarantineSaga,
            ),
            Err(AcceptedStepPolicyError::ZeroIdleTimeout)
        );
        assert_eq!(
            AcceptedStepPolicy::try_new(
                Duration::from_millis(50),
                Duration::from_micros(999),
                AcceptedStepTimeoutOutcome::QuarantineSaga,
            ),
            Err(AcceptedStepPolicyError::ZeroHardTimeout)
        );
        assert_eq!(
            AcceptedStepPolicy::try_new(
                Duration::from_millis(600),
                Duration::from_millis(500),
                AcceptedStepTimeoutOutcome::QuarantineSaga,
            ),
            Err(AcceptedStepPolicyError::IdleTimeoutExceedsHardTimeout {
                idle_timeout: Duration::from_millis(600),
                hard_timeout: Duration::from_millis(500),
            })
        );
    }
}
