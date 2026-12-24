//! Typestate states for saga participants

pub mod markers {
    pub trait StepState: Send + 'static {}
}

// State types
pub struct Idle;
pub struct Triggered {
    pub(crate) triggered_at_millis: u64,
    pub(crate) triggering_event: Box<str>,
}
impl Triggered {
    pub fn triggered_at_millis(&self) -> u64 {
        self.triggered_at_millis
    }

    pub fn triggering_event(&self) -> &str {
        &self.triggering_event
    }
}

pub struct Executing {
    pub(crate) started_at_millis: u64,
    pub(crate) attempt: u32,
}
impl Executing {
    pub fn started_at_millis(&self) -> u64 {
        self.started_at_millis
    }

    pub fn attempt(&self) -> u32 {
        self.attempt
    }
}

pub struct Completed {
    pub(crate) completed_at_millis: u64,
    pub(crate) output: Vec<u8>,
    pub(crate) compensation_data: Vec<u8>,
}
impl Completed {
    pub fn completed_at_millis(&self) -> u64 {
        self.completed_at_millis
    }

    pub fn output(&self) -> &[u8] {
        &self.output
    }

    pub fn compensation_data(&self) -> &[u8] {
        &self.compensation_data
    }
}

pub struct Failed {
    pub(crate) failed_at_millis: u64,
    pub(crate) error: Box<str>,
    pub(crate) requires_compensation: bool,
}
impl Failed {
    pub fn failed_at_millis(&self) -> u64 {
        self.failed_at_millis
    }

    pub fn error(&self) -> &str {
        &self.error
    }

    pub fn requires_compensation(&self) -> bool {
        self.requires_compensation
    }
}

pub struct Compensating {
    pub(crate) started_at_millis: u64,
    pub(crate) attempt: u32,
}
impl Compensating {
    pub fn started_at_millis(&self) -> u64 {
        self.started_at_millis
    }

    pub fn attempt(&self) -> u32 {
        self.attempt
    }
}

pub struct Compensated {
    pub(crate) completed_at_millis: u64,
}
impl Compensated {
    pub fn completed_at_millis(&self) -> u64 {
        self.completed_at_millis
    }
}

pub struct Quarantined {
    pub(crate) quarantined_at_millis: u64,
    pub(crate) reason: Box<str>,
}
impl Quarantined {
    pub fn quarantined_at_millis(&self) -> u64 {
        self.quarantined_at_millis
    }

    pub fn reason(&self) -> &str {
        &self.reason
    }
}

impl markers::StepState for Idle {}
impl markers::StepState for Triggered {}
impl markers::StepState for Executing {}
impl markers::StepState for Completed {}
impl markers::StepState for Failed {}
impl markers::StepState for Compensating {}
impl markers::StepState for Compensated {}
impl markers::StepState for Quarantined {}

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
    pub fn saga_id(&self) -> super::SagaId {
        self.saga_id
    }

    pub fn saga_type(&self) -> &str {
        &self.saga_type
    }

    pub fn step_name(&self) -> &str {
        &self.step_name
    }

    pub fn correlation_id(&self) -> u64 {
        self.correlation_id
    }

    pub fn trace_id(&self) -> u64 {
        self.trace_id
    }

    pub fn initiator_peer_id(&self) -> super::PeerId {
        self.initiator_peer_id
    }

    pub fn saga_started_at_millis(&self) -> u64 {
        self.saga_started_at_millis
    }

    pub fn last_updated_at_millis(&self) -> u64 {
        self.last_updated_at_millis
    }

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

impl SagaParticipantState<Triggered> {
    pub fn start_execution(self, now_millis: u64) -> SagaParticipantState<Executing> {
        self.transition(
            Executing {
                started_at_millis: now_millis,
                attempt: 1,
            },
            now_millis,
        )
    }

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

impl SagaParticipantState<Executing> {
    pub fn start_compensation(self, now_millis: u64) -> SagaParticipantState<Compensating> {
        self.transition(
            Compensating {
                started_at_millis: now_millis,
                attempt: 1,
            },
            now_millis,
        )
    }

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

impl SagaParticipantState<Completed> {
    pub fn start_compensation(self, now_millis: u64) -> SagaParticipantState<Compensating> {
        self.transition(
            Compensating {
                started_at_millis: now_millis,
                attempt: 1,
            },
            now_millis,
        )
    }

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

impl SagaParticipantState<Failed> {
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

impl SagaParticipantState<Compensating> {
    pub fn complete_compensation(self, now_millis: u64) -> SagaParticipantState<Compensated> {
        self.transition(
            Compensated {
                completed_at_millis: now_millis,
            },
            now_millis,
        )
    }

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

impl SagaParticipantState<Compensated> {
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

/// Type-erased state entry for HashMap storage
pub enum SagaStateEntry {
    Idle(SagaParticipantState<Idle>),
    Triggered(SagaParticipantState<Triggered>),
    Executing(SagaParticipantState<Executing>),
    Completed(SagaParticipantState<Completed>),
    Failed(SagaParticipantState<Failed>),
    Compensating(SagaParticipantState<Compensating>),
    Compensated(SagaParticipantState<Compensated>),
    Quarantined(SagaParticipantState<Quarantined>),
}

impl SagaStateEntry {
    pub fn saga_id(&self) -> super::SagaId {
        match self {
            Self::Idle(s) => s.saga_id,
            Self::Triggered(s) => s.saga_id,
            Self::Executing(s) => s.saga_id,
            Self::Completed(s) => s.saga_id,
            Self::Failed(s) => s.saga_id,
            Self::Compensating(s) => s.saga_id,
            Self::Compensated(s) => s.saga_id,
            Self::Quarantined(s) => s.saga_id,
        }
    }

    pub fn saga_type(&self) -> &str {
        match self {
            Self::Idle(s) => &s.saga_type,
            Self::Triggered(s) => &s.saga_type,
            Self::Executing(s) => &s.saga_type,
            Self::Completed(s) => &s.saga_type,
            Self::Failed(s) => &s.saga_type,
            Self::Compensating(s) => &s.saga_type,
            Self::Compensated(s) => &s.saga_type,
            Self::Quarantined(s) => &s.saga_type,
        }
    }

    pub fn saga_started_at_millis(&self) -> u64 {
        match self {
            Self::Idle(s) => s.saga_started_at_millis,
            Self::Triggered(s) => s.saga_started_at_millis,
            Self::Executing(s) => s.saga_started_at_millis,
            Self::Completed(s) => s.saga_started_at_millis,
            Self::Failed(s) => s.saga_started_at_millis,
            Self::Compensating(s) => s.saga_started_at_millis,
            Self::Compensated(s) => s.saga_started_at_millis,
            Self::Quarantined(s) => s.saga_started_at_millis,
        }
    }

    pub fn last_updated_at_millis(&self) -> u64 {
        match self {
            Self::Idle(s) => s.last_updated_at_millis,
            Self::Triggered(s) => s.last_updated_at_millis,
            Self::Executing(s) => s.last_updated_at_millis,
            Self::Completed(s) => s.last_updated_at_millis,
            Self::Failed(s) => s.last_updated_at_millis,
            Self::Compensating(s) => s.last_updated_at_millis,
            Self::Compensated(s) => s.last_updated_at_millis,
            Self::Quarantined(s) => s.last_updated_at_millis,
        }
    }

    pub fn into_quarantined(
        self,
        reason: Box<str>,
        now_millis: u64,
    ) -> SagaParticipantState<Quarantined> {
        match self {
            Self::Idle(s) => s.quarantine(reason, now_millis),
            Self::Triggered(s) => s.quarantine(reason, now_millis),
            Self::Executing(s) => s.quarantine(reason, now_millis),
            Self::Completed(s) => s.quarantine(reason, now_millis),
            Self::Failed(s) => s.quarantine(reason, now_millis),
            Self::Compensating(s) => s.quarantine(reason, now_millis),
            Self::Compensated(s) => s.quarantine(reason, now_millis),
            Self::Quarantined(mut s) => {
                s.last_updated_at_millis = now_millis;
                s.state = Quarantined {
                    quarantined_at_millis: now_millis,
                    reason,
                };
                s
            }
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Compensated(_) | Self::Quarantined(_))
            || matches!(self, Self::Failed(s) if !s.state.requires_compensation)
    }

    pub fn step_name(&self) -> &str {
        match self {
            Self::Idle(s) => &s.step_name,
            Self::Triggered(s) => &s.step_name,
            Self::Executing(s) => &s.step_name,
            Self::Completed(s) => &s.step_name,
            Self::Failed(s) => &s.step_name,
            Self::Compensating(s) => &s.step_name,
            Self::Compensated(s) => &s.step_name,
            Self::Quarantined(s) => &s.step_name,
        }
    }
}

pub use crate::state_ext::{ParticipantAdmission, ParticipantRunEvidence, SagaStateStoreError};
pub use crate::support::{
    AcceptedWorkflowCompensation, AcceptedWorkflowStep, SagaScopeKey, SagaSupportPublishError,
};
