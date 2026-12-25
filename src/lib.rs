//! Choreography-Based SAGA for icanact-core Actors
//!
//! A choreography-based SAGA pattern that integrates natively with `icanact-core` actors.
//! Actors implement saga business behavior via `SagaParticipant` (or
//! `AsyncSagaParticipant` / `SagaWorkflowParticipant` / `AsyncSagaWorkflowParticipant`) and embed
//! `SagaParticipantSupport`, implementing `HasSagaParticipantSupport` to expose it.
//! `SagaStateExt` is then blanket-implemented for the actor; it is not implemented
//! directly.
//!
//! # Quick Start
//!
//! ```rust,no_run
//! use icanact_saga_choreography::{
//!     CompensationError, CompensationOutput, HasSagaParticipantSupport, InMemoryParticipantStore,
//!     SagaChoreographyBus, SagaChoreographyEvent, SagaContext, SagaIngress, SagaParticipant,
//!     SagaParticipantSupport, SagaParticipantSupportExt, StepError, StepOutput,
//! };
//!
//! // 1. Add one embedded saga support field to your actor
//! pub struct MyActor {
//!     saga: SagaParticipantSupport<InMemoryParticipantStore>,
//! }
//!
//! // 2. Expose the embedded support
//! impl HasSagaParticipantSupport for MyActor {
//!     type Store = InMemoryParticipantStore;
//!
//!     fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
//!         &self.saga
//!     }
//!     fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
//!         &mut self.saga
//!     }
//! }
//!
//! // 3. Implement SagaParticipant (business logic)
//! impl SagaParticipant for MyActor {
//!     fn step_name(&self) -> &str {
//!         "create_order"
//!     }
//!     fn saga_types(&self) -> &[&'static str] {
//!         &["order_workflow"]
//!     }
//!     fn execute_step(
//!         &mut self,
//!         _ctx: &SagaContext,
//!         _input: &[u8],
//!     ) -> Result<StepOutput, StepError> {
//!         Ok(StepOutput::Completed {
//!             output: Vec::new(),
//!             compensation_data: Vec::new(),
//!         })
//!     }
//!     fn compensate_step(
//!         &mut self,
//!         _ctx: &SagaContext,
//!         _data: &[u8],
//!     ) -> Result<CompensationOutput, CompensationError> {
//!         Ok(CompensationOutput::Completed)
//!     }
//! }
//!
//! impl MyActor {
//!     pub fn handle_saga_event(&mut self, event: SagaChoreographyEvent) {
//!         // 5. Route saga events through the fluent ingress builder, which validates
//!         //    emitted transitions and republishes them through the attached bus:
//!         SagaIngress::sync_participant(self, event).apply();
//!     }
//! }
//!
//! fn main() -> Result<(), icanact_saga_choreography::SagaBindError> {
//!     let bus = SagaChoreographyBus::new();
//!     let mut actor = MyActor {
//!         saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
//!     };
//!     // 4. Attach the bus so ingress can republish emitted events
//!     //    (bus.spawn_sync / bus.spawn_async and SagaTestWorld::spawn_* do this automatically):
//!     actor.attach_saga_bus(bus)?;
//!     Ok(())
//! }
//! ```

#![warn(missing_docs)]

// === Public Submodules ===
pub mod binding;
mod bus;
mod context;
pub mod durability;
mod errors;
mod events;
mod helpers;
mod journal;
#[cfg(feature = "lmdb")]
mod lmdb_owner;
/// Terminal resolution policy, state machine, and resolver journal types.
pub mod resolver;
mod resolver_journal;
mod state_ext;
mod support;
#[cfg(any(test, feature = "test-harness"))]
pub mod testkit;
mod traits;
mod workflow_contract;

/// Workflow contract trait, step descriptor, error type, validator, and macro.
pub mod contracts {
    pub use crate::define_saga_workflow_contract;
    pub use crate::workflow_contract::{
        MAX_SAGA_TYPE_BYTES, SagaContractError, SagaWorkflowContract, SagaWorkflowStepContract,
        required_steps_from_success_criteria, validate_workflow_contract,
    };
}

/// Participant journal storage traits, errors, entries, and backends.
pub mod storage {
    pub use crate::events::{ParticipantEvent, ParticipantForwardOutcome, ParticipantTerminalKind};
    #[cfg(feature = "lmdb")]
    pub use crate::journal::lmdb::{LmdbMaintenanceConfig, LmdbOpenOptions, LmdbParticipantStore};
    pub use crate::journal::{
        InMemoryParticipantStore, JournalEntry, JournalError, ParticipantStore, StoreAdmission,
    };
    #[cfg(feature = "lmdb")]
    pub use crate::lmdb_owner::LmdbConfigError;
    #[cfg(feature = "lmdb")]
    pub use shared_lmdb::DurabilityMode;
}

/// Participant typestate containers and runtime admission/support types.
pub mod state;

/// Convenient glob-import bundle for actor authors.
pub mod prelude {
    pub use crate::binding::{
        ChannelMode, SagaBindError, SagaBoundParticipant, SagaParticipantChannel, SagaTellEnvelope,
    };
    pub use crate::bus::{
        SagaBusConfig, SagaBusPublishError, SagaBusQueryError, SagaBusSetupError,
        SagaChoreographyBus, WorkflowContractRegistered, WorkflowResolverAttached, WorkflowSetup,
    };
    pub use crate::context::{PeerId, SagaContext, SagaContextError, SagaId};
    pub use crate::contracts::{
        SagaContractError, SagaWorkflowContract, SagaWorkflowStepContract,
        define_saga_workflow_contract,
    };
    pub use crate::durability::{
        AcceptedWorkflowCompensation, AcceptedWorkflowStep, IntoSagaIngressEvent, SagaIngress,
    };
    pub use crate::errors::{
        AcceptedStepError, AcceptedStepPolicy, AcceptedStepPolicyError, AcceptedStepTimeoutOutcome,
        CompensationError, CompensationOutput, EffectDispatchError, EffectDispatchOutcome,
        EffectDispatchRequest, StepError, StepExecutionId, StepExecutionIdError, StepOutput,
    };
    pub use crate::events::{
        SagaChoreographyEvent, SagaFailureDetails, SagaReplyError, SagaReplyTo, SagaReplyToHandle,
        SagaReplyToResult, SagaTerminalOutcome, SagaTerminalReply, SagaTerminalReplyResult,
    };
    #[cfg(feature = "lmdb")]
    pub use crate::resolver::LmdbTerminalResolverJournal;
    pub use crate::resolver::{
        FailureAuthority, InMemoryTerminalResolverJournal, SuccessCriteria, TerminalPolicy,
        TerminalPolicyError, TerminalResolverJournal, TerminalResolverJournalEntry,
        TerminalResolverJournalError,
    };
    pub use crate::state_ext::SagaStateExt;
    #[cfg(feature = "lmdb")]
    pub use crate::storage::{
        DurabilityMode, LmdbConfigError, LmdbMaintenanceConfig, LmdbOpenOptions,
        LmdbParticipantStore,
    };
    pub use crate::storage::{InMemoryParticipantStore, JournalError, ParticipantStore};
    pub use crate::support::{
        HasSagaParticipantSupport, SagaParticipantSupport, SagaParticipantSupportExt,
        SagaSupportPublishError,
    };
    pub use crate::traits::{
        AllowsSagaTellIngress, AsyncSagaParticipant, AsyncSagaWorkflowParticipant, DependencySpec,
        HasAsyncSagaWorkflowParticipants, HasSagaWorkflowParticipants, SagaBoxFuture,
        SagaParticipant, SagaWorkflowParticipant,
    };
}

// === Curated Crate-Root Re-exports ===
pub use binding::{
    ChannelMode, SagaBindError, SagaBoundParticipant, SagaParticipantChannel, SagaTellEnvelope,
};
pub use bus::{
    SagaBusConfig, SagaBusPublishError, SagaBusQueryError, SagaBusReleaseWaiter, SagaBusSetupError,
    SagaChoreographyBus, WorkflowContractRegistered, WorkflowResolverAttached, WorkflowSetup,
};
pub use context::{PeerId, SagaContext, SagaContextError, SagaId};
pub use contracts::{SagaContractError, SagaWorkflowContract, SagaWorkflowStepContract};
pub use durability::{
    AcceptedWorkflowCompensation, AcceptedWorkflowStep, IntoSagaIngressEvent, SagaIngress,
};
pub use errors::{
    AcceptedStepError, AcceptedStepPolicy, AcceptedStepPolicyError, AcceptedStepTimeoutOutcome,
    CompensationError, CompensationOutput, EffectDispatchError, EffectDispatchOutcome,
    EffectDispatchRequest, StepError, StepExecutionId, StepExecutionIdError, StepOutput,
};
pub use events::{
    SagaChoreographyEvent, SagaFailureDetails, SagaReplyError, SagaReplyTo, SagaReplyToHandle,
    SagaReplyToResult, SagaTerminalOutcome, SagaTerminalReply, SagaTerminalReplyResult,
};
#[cfg(feature = "lmdb")]
pub use resolver::LmdbTerminalResolverJournal;
pub use resolver::{
    FailureAuthority, InMemoryTerminalResolverJournal, SuccessCriteria, TerminalPolicy,
    TerminalPolicyError, TerminalResolverJournal, TerminalResolverJournalEntry,
    TerminalResolverJournalError,
};
pub use state_ext::SagaStateExt;
#[cfg(feature = "lmdb")]
pub use storage::{
    DurabilityMode, LmdbConfigError, LmdbMaintenanceConfig, LmdbOpenOptions, LmdbParticipantStore,
};
pub use storage::{InMemoryParticipantStore, JournalError, ParticipantStore};
pub use support::{
    HasSagaParticipantSupport, SagaParticipantSupport, SagaParticipantSupportExt,
    SagaSupportPublishError,
};
pub use traits::{
    AllowsSagaTellIngress, AsyncSagaParticipant, AsyncSagaWorkflowParticipant, DependencySpec,
    HasAsyncSagaWorkflowParticipants, HasSagaWorkflowParticipants, SagaBoxFuture, SagaParticipant,
    SagaWorkflowParticipant,
};

// === Crate-Internal Re-exports (keeps crate root strictly curated) ===
pub(crate) use contracts::{required_steps_from_success_criteria, validate_workflow_contract};
pub(crate) use durability::{
    AcceptedCompensationCompletion, AcceptedCompensationFailure, AcceptedStepCompletion,
    AcceptedStepFailure, ActiveSagaExecutionPhase,
};
pub(crate) use resolver::{TERMINAL_RESOLVER_STEP, TerminalResolver};
pub(crate) use state::{Executing, SagaParticipantState, SagaStateEntry};
pub(crate) use state_ext::ParticipantAdmission;
pub(crate) use storage::{
    JournalEntry, ParticipantEvent, ParticipantForwardOutcome, ParticipantTerminalKind,
    StoreAdmission,
};
#[cfg(test)]
pub(crate) use testkit::{DeterministicContextBuilder, saga_started};

#[cfg(all(doctest, feature = "lmdb"))]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
