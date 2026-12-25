//! Typestate states for saga participants

/// Marker traits for participant typestate states.
pub mod markers {
    pub(crate) mod sealed {
        pub trait Sealed {}
    }

    /// Marker trait implemented by valid participant step state types.
    ///
    /// Sealed to prevent external implementations outside this crate.
    pub trait StepState: sealed::Sealed + Send + 'static {}
}

macro_rules! impl_step_state {
    ($($ty:ty),* $(,)?) => {
        $(
            impl markers::sealed::Sealed for $ty {}
            impl markers::StepState for $ty {}
        )*
    };
}

macro_rules! impl_quarantine {
    ($($ty:ty),* $(,)?) => {
        $(
            impl SagaParticipantState<$ty> {
                /// Transitions to `Quarantined` with the given `reason`.
                pub fn quarantine(
                    self,
                    reason: Box<str>,
                    now_millis: u64,
                ) -> SagaParticipantState<Quarantined> {
                    self.transition(
                        Quarantined {
                            quarantined_at_millis: now_millis,
                            reason,
                        },
                        now_millis,
                    )
                }
            }
        )*
    };
}

macro_rules! delegate_state_entry {
    ($self:expr, |$s:ident| $body:expr) => {
        match $self {
            Self::Idle($s) => $body,
            Self::Triggered($s) => $body,
            Self::Executing($s) => $body,
            Self::Completed($s) => $body,
            Self::Failed($s) => $body,
            Self::Compensating($s) => $body,
            Self::Compensated($s) => $body,
            Self::Quarantined($s) => $body,
        }
    };
}

// State types
/// Initial state before a triggering event has been received.
pub struct Idle;
/// State after a triggering event has been received and before execution starts.
pub struct Triggered {
    pub(crate) triggered_at_millis: u64,
    pub(crate) triggering_event: Box<str>,
}
impl Triggered {
    /// Timestamp in milliseconds when the step was triggered.
    pub fn triggered_at_millis(&self) -> u64 {
        self.triggered_at_millis
    }

    /// Name of the event that triggered this step.
    pub fn triggering_event(&self) -> &str {
        &self.triggering_event
    }
}

/// State while forward step execution is in progress.
pub struct Executing {
    pub(crate) started_at_millis: u64,
    pub(crate) attempt: u32,
}
impl Executing {
    /// Timestamp in milliseconds when execution started.
    pub fn started_at_millis(&self) -> u64 {
        self.started_at_millis
    }

    /// One-based execution attempt number.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }
}

/// State after forward step execution completed.
pub struct Completed {
    pub(crate) completed_at_millis: u64,
    pub(crate) output: Vec<u8>,
    pub(crate) compensation_data: Vec<u8>,
}
impl Completed {
    /// Timestamp in milliseconds when execution completed.
    pub fn completed_at_millis(&self) -> u64 {
        self.completed_at_millis
    }

    /// Serialized output bytes produced by the step.
    pub fn output(&self) -> &[u8] {
        &self.output
    }

    /// Serialized data required to compensate the step if needed.
    pub fn compensation_data(&self) -> &[u8] {
        &self.compensation_data
    }
}

/// State after step or compensation execution failed.
pub struct Failed {
    pub(crate) failed_at_millis: u64,
    pub(crate) error: Box<str>,
    pub(crate) requires_compensation: bool,
}
impl Failed {
    /// Timestamp in milliseconds when the failure occurred.
    pub fn failed_at_millis(&self) -> u64 {
        self.failed_at_millis
    }

    /// Error message describing the failure.
    pub fn error(&self) -> &str {
        &self.error
    }

    /// Whether this failure requires compensation.
    pub fn requires_compensation(&self) -> bool {
        self.requires_compensation
    }
}

/// State while compensation execution is in progress.
pub struct Compensating {
    pub(crate) started_at_millis: u64,
    pub(crate) attempt: u32,
}
impl Compensating {
    /// Timestamp in milliseconds when compensation started.
    pub fn started_at_millis(&self) -> u64 {
        self.started_at_millis
    }

    /// One-based compensation attempt number.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }
}

/// Terminal state after compensation completed.
pub struct Compensated {
    pub(crate) completed_at_millis: u64,
}
impl Compensated {
    /// Timestamp in milliseconds when compensation completed.
    pub fn completed_at_millis(&self) -> u64 {
        self.completed_at_millis
    }
}

/// Terminal state requiring operator reconciliation before further progress.
pub struct Quarantined {
    pub(crate) quarantined_at_millis: u64,
    pub(crate) reason: Box<str>,
}
impl Quarantined {
    /// Timestamp in milliseconds when the participant was quarantined.
    pub fn quarantined_at_millis(&self) -> u64 {
        self.quarantined_at_millis
    }

    /// Reason why the participant was quarantined.
    pub fn reason(&self) -> &str {
        &self.reason
    }
}

impl_step_state!(
    Idle,
    Triggered,
    Executing,
    Completed,
    Failed,
    Compensating,
    Compensated,
    Quarantined,
);

impl_quarantine!(
    Idle,
    Triggered,
    Executing,
    Completed,
    Failed,
    Compensating,
    Compensated,
);

/// State container with typestate
pub struct SagaParticipantState<S: markers::StepState> {
    pub(crate) saga_id: super::SagaId,
    pub(crate) saga_type: Box<str>,
    pub(crate) step_name: Box<str>,
    pub(crate) correlation_id: u64,
    pub(crate) trace_id: u64,
    pub(crate) initiator_peer_id: super::PeerId,
    pub(crate) saga_started_at_millis: u64,
    pub(crate) last_updated_at_millis: u64,
    pub(crate) state: S,
}

impl<S: markers::StepState> SagaParticipantState<S> {
    /// Returns the saga identifier.
    pub fn saga_id(&self) -> super::SagaId {
        self.saga_id
    }

    /// Returns the workflow or saga type name.
    pub fn saga_type(&self) -> &str {
        &self.saga_type
    }

    /// Returns the step name handled by this participant.
    pub fn step_name(&self) -> &str {
        &self.step_name
    }

    /// Returns the correlation identifier for this saga run.
    pub fn correlation_id(&self) -> u64 {
        self.correlation_id
    }

    /// Returns the trace identifier for this saga run.
    pub fn trace_id(&self) -> u64 {
        self.trace_id
    }

    /// Returns the peer identifier of the saga initiator.
    pub fn initiator_peer_id(&self) -> super::PeerId {
        self.initiator_peer_id
    }

    /// Returns the timestamp in milliseconds when the saga run started.
    pub fn saga_started_at_millis(&self) -> u64 {
        self.saga_started_at_millis
    }

    /// Returns the timestamp in milliseconds of the last state transition.
    pub fn last_updated_at_millis(&self) -> u64 {
        self.last_updated_at_millis
    }

    /// Returns a reference to the current typestate payload.
    pub fn state(&self) -> &S {
        &self.state
    }

    fn transition<T: markers::StepState>(
        self,
        state: T,
        now_millis: u64,
    ) -> SagaParticipantState<T> {
        SagaParticipantState {
            saga_id: self.saga_id,
            saga_type: self.saga_type,
            step_name: self.step_name,
            correlation_id: self.correlation_id,
            trace_id: self.trace_id,
            initiator_peer_id: self.initiator_peer_id,
            saga_started_at_millis: self.saga_started_at_millis,
            last_updated_at_millis: now_millis,
            state,
        }
    }
}

impl SagaParticipantState<Idle> {
    /// Creates a new participant state in the `Idle` state.
    pub fn new(
        saga_id: super::SagaId,
        saga_type: Box<str>,
        step_name: Box<str>,
        correlation_id: u64,
        trace_id: u64,
        initiator_peer_id: super::PeerId,
        saga_started_at_millis: u64,
    ) -> Self {
        Self {
            saga_id,
            saga_type,
            step_name,
            correlation_id,
            trace_id,
            initiator_peer_id,
            saga_started_at_millis,
            last_updated_at_millis: saga_started_at_millis,
            state: Idle,
        }
    }

    /// Transitions from `Idle` to `Triggered` for `triggering_event`.
    pub fn trigger(
        self,
        triggering_event: &str,
        now_millis: u64,
    ) -> SagaParticipantState<Triggered> {
        self.transition(
            Triggered {
                triggered_at_millis: now_millis,
                triggering_event: triggering_event.into(),
            },
            now_millis,
        )
    }
}

impl SagaParticipantState<Triggered> {
    /// Transitions from `Triggered` to `Executing` at attempt 1.
    pub fn start_execution(self, now_millis: u64) -> SagaParticipantState<Executing> {
        self.transition(
            Executing {
                started_at_millis: now_millis,
                attempt: 1,
            },
            now_millis,
        )
    }
}

impl SagaParticipantState<Executing> {
    /// Transitions from `Executing` to `Compensating` at attempt 1.
    pub fn start_compensation(self, now_millis: u64) -> SagaParticipantState<Compensating> {
        self.transition(
            Compensating {
                started_at_millis: now_millis,
                attempt: 1,
            },
            now_millis,
        )
    }

    /// Transitions from `Executing` to `Completed` with step output and compensation data.
    pub fn complete(
        self,
        output: Vec<u8>,
        compensation_data: Vec<u8>,
        now_millis: u64,
    ) -> SagaParticipantState<Completed> {
        self.transition(
            Completed {
                completed_at_millis: now_millis,
                output,
                compensation_data,
            },
            now_millis,
        )
    }

    /// Transitions from `Executing` to `Failed` with the given error and compensation flag.
    pub fn fail(
        self,
        error: Box<str>,
        requires_compensation: bool,
        now_millis: u64,
    ) -> SagaParticipantState<Failed> {
        self.transition(
            Failed {
                failed_at_millis: now_millis,
                error,
                requires_compensation,
            },
            now_millis,
        )
    }
}

impl SagaParticipantState<Completed> {
    /// Transitions from `Completed` to `Compensating` at attempt 1.
    pub fn start_compensation(self, now_millis: u64) -> SagaParticipantState<Compensating> {
        self.transition(
            Compensating {
                started_at_millis: now_millis,
                attempt: 1,
            },
            now_millis,
        )
    }
}

impl SagaParticipantState<Compensating> {
    /// Transitions from `Compensating` to `Compensated`.
    pub fn complete_compensation(self, now_millis: u64) -> SagaParticipantState<Compensated> {
        self.transition(
            Compensated {
                completed_at_millis: now_millis,
            },
            now_millis,
        )
    }

    /// Transitions from `Compensating` to `Failed` with the given error and compensation flag.
    pub fn fail(
        self,
        error: Box<str>,
        requires_compensation: bool,
        now_millis: u64,
    ) -> SagaParticipantState<Failed> {
        self.transition(
            Failed {
                failed_at_millis: now_millis,
                error,
                requires_compensation,
            },
            now_millis,
        )
    }
}

/// Type-erased state entry for HashMap storage
pub enum SagaStateEntry {
    /// Participant is in the `Idle` state.
    Idle(SagaParticipantState<Idle>),
    /// Participant is in the `Triggered` state.
    Triggered(SagaParticipantState<Triggered>),
    /// Participant is in the `Executing` state.
    Executing(SagaParticipantState<Executing>),
    /// Participant is in the `Completed` state.
    Completed(SagaParticipantState<Completed>),
    /// Participant is in the `Failed` state.
    Failed(SagaParticipantState<Failed>),
    /// Participant is in the `Compensating` state.
    Compensating(SagaParticipantState<Compensating>),
    /// Participant is in the `Compensated` state.
    Compensated(SagaParticipantState<Compensated>),
    /// Participant is in the `Quarantined` state.
    Quarantined(SagaParticipantState<Quarantined>),
}

impl SagaStateEntry {
    /// Returns the saga identifier.
    pub fn saga_id(&self) -> super::SagaId {
        delegate_state_entry!(self, |s| s.saga_id)
    }

    /// Returns the workflow or saga type name.
    pub fn saga_type(&self) -> &str {
        delegate_state_entry!(self, |s| &s.saga_type)
    }

    /// Returns the timestamp in milliseconds when the saga run started.
    pub fn saga_started_at_millis(&self) -> u64 {
        delegate_state_entry!(self, |s| s.saga_started_at_millis)
    }

    /// Returns the timestamp in milliseconds of the last state transition.
    pub fn last_updated_at_millis(&self) -> u64 {
        delegate_state_entry!(self, |s| s.last_updated_at_millis)
    }

    /// Transitions any state entry into `Quarantined` with the given `reason` and timestamp.
    pub fn into_quarantined(
        self,
        reason: Box<str>,
        now_millis: u64,
    ) -> SagaParticipantState<Quarantined> {
        match self {
            Self::Quarantined(s) => s,
            Self::Idle(s) => s.quarantine(reason, now_millis),
            Self::Triggered(s) => s.quarantine(reason, now_millis),
            Self::Executing(s) => s.quarantine(reason, now_millis),
            Self::Completed(s) => s.quarantine(reason, now_millis),
            Self::Failed(s) => s.quarantine(reason, now_millis),
            Self::Compensating(s) => s.quarantine(reason, now_millis),
            Self::Compensated(s) => s.quarantine(reason, now_millis),
        }
    }

    /// Returns `true` if the state is `Compensated`, `Quarantined`, or `Failed` without required compensation.
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Compensated(_) | Self::Quarantined(_))
            || matches!(self, Self::Failed(s) if !s.state.requires_compensation)
    }

    /// Returns the step name handled by this participant.
    pub fn step_name(&self) -> &str {
        delegate_state_entry!(self, |s| &s.step_name)
    }
}

pub use crate::state_ext::{ParticipantAdmission, ParticipantRunEvidence, SagaStateStoreError};
pub use crate::support::{
    AcceptedWorkflowCompensation, AcceptedWorkflowStep, SagaScopeKey, SagaSupportPublishError,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn into_quarantined_preserves_original_quarantine_reason_and_timestamp() {
        let initial = SagaParticipantState::new(
            crate::SagaId::new(1),
            "wf".into(),
            "step".into(),
            1,
            1,
            [0u8; 32],
            100,
        )
        .quarantine("root cause".into(), 150);

        let entry = SagaStateEntry::Quarantined(initial);
        let result = entry.into_quarantined("secondary overwrite".into(), 999);
        assert_eq!(result.state().reason(), "root cause");
        assert_eq!(result.state().quarantined_at_millis(), 150);
        assert_eq!(result.last_updated_at_millis(), 150);
    }
}
