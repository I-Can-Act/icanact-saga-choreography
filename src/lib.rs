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
//!     SagaChoreographyBus, SagaChoreographyEvent, SagaContext, SagaParticipant,
//!     SagaParticipantSupport, SagaParticipantSupportExt, StepError, StepOutput,
//!     apply_sync_participant_saga_ingress,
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
//!         // 5. Route saga events through the ingress helper, which validates emitted
//!         //    transitions and republishes them through the attached bus:
//!         apply_sync_participant_saga_ingress(self, event, |_actor, _incoming| {}, |_invalid| {});
//!     }
//! }
//!
//! fn main() {
//!     let bus = SagaChoreographyBus::new();
//!     let mut actor = MyActor {
//!         saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
//!     };
//!     // 4. Attach the bus so ingress can republish emitted events
//!     //    (spawn_and_bind_* and SagaTestWorld::spawn_* do this automatically):
//!     actor.attach_saga_bus(bus);
//! }
//! ```

#![allow(missing_docs)]

// === Core Types ===
mod binding;
mod bus;
mod context;
pub mod durability;
mod errors;
mod events;
mod state;
mod support;

// === Traits ===
mod state_ext;
mod traits;

// === Storage ===
mod journal;
#[cfg(feature = "lmdb")]
mod lmdb_owner;

// === Helpers ===
mod helpers;
mod resolver;
mod resolver_journal;
#[cfg(any(test, feature = "test-harness"))]
mod testkit;
mod workflow_contract;

// === Re-exports ===

// Types & Bindings
pub use binding::{
    ChannelMode, SagaBindError, SagaParticipantChannel, bind_async_participant_channel,
    bind_async_participant_channel_lazy, bind_async_participant_tell,
    bind_async_workflow_participant_channel_lazy_strict,
    bind_async_workflow_participant_channel_strict, bind_async_workflow_participant_tell_strict,
    bind_sync_participant_channel, bind_sync_participant_channel_lazy, bind_sync_participant_tell,
    bind_sync_workflow_participant_channel_lazy_strict,
    bind_sync_workflow_participant_channel_strict, bind_sync_workflow_participant_tell_strict,
    checked_async_workflow_saga_types, checked_workflow_saga_types,
    spawn_and_bind_async_participant_channel, spawn_and_bind_async_workflow_channel_strict,
    spawn_and_bind_async_workflow_channel_with_opts, spawn_and_bind_sync_participant_channel,
    spawn_and_bind_sync_workflow_channel_strict, spawn_and_bind_sync_workflow_channel_with_opts,
};
pub use bus::{
    SagaBusConfig, SagaBusPublishError, SagaBusReleaseWaiter, SagaBusSetupError,
    SagaChoreographyBus,
};
pub use context::{PeerId, SagaContext, SagaContextError, SagaId};
pub use durability::{
    ActiveSagaExecution, ActiveSagaExecutionPhase, HasActiveSagaExecution, RecoveryCollectionError,
    RecoveryDecision, accept_workflow_step, apply_async_participant_saga_ingress,
    apply_async_participant_saga_ingress_with_hooks, apply_async_workflow_participant_saga_ingress,
    apply_async_workflow_participant_saga_ingress_with_hooks, apply_sync_participant_saga_ingress,
    apply_sync_participant_saga_ingress_with_hooks, apply_sync_workflow_participant_saga_ingress,
    apply_sync_workflow_participant_saga_ingress_with_hooks, classify_recovery,
    complete_accepted_async_participant_compensation,
    complete_accepted_async_participant_compensation_and_publish,
    complete_accepted_async_workflow_compensation,
    complete_accepted_async_workflow_compensation_and_publish,
    complete_accepted_participant_compensation,
    complete_accepted_participant_compensation_and_publish, complete_accepted_step,
    complete_accepted_step_and_publish, complete_accepted_workflow_compensation,
    complete_accepted_workflow_compensation_and_publish, fail_accepted_compensation,
    fail_accepted_compensation_and_publish, fail_accepted_step, fail_accepted_step_and_publish,
    poll_accepted_compensation_timeouts, poll_accepted_step_timeouts,
    publish_active_saga_panic_quarantine, record_accepted_compensation_progress,
    record_accepted_compensation_progress_and_publish, record_accepted_step_progress,
    record_accepted_step_progress_and_publish, recover_and_publish_participant_startup,
    recover_participant_startup_for_saga_type, recover_participants_startup,
    run_async_participant_phase_with_panic_quarantine,
    run_async_workflow_participant_phase_with_panic_quarantine,
    run_participant_phase_with_panic_quarantine,
    run_workflow_participant_phase_with_panic_quarantine,
};

// State (typestate)
pub use state::{
    Compensated, Compensating, Completed, Executing, Failed, Idle, Quarantined,
    SagaParticipantState, SagaStateEntry, Triggered,
};
pub use support::{
    AcceptedWorkflowCompensation, AcceptedWorkflowStep, HasSagaParticipantSupport,
    SagaParticipantSupport, SagaParticipantSupportExt, SagaScopeKey, SagaSupportPublishError,
};

// Events
pub use events::{
    ParticipantEvent, ParticipantForwardOutcome, ParticipantTerminalKind, SagaChoreographyEvent,
    SagaFailureDetails, SagaReplyError, SagaReplyTo, SagaReplyToHandle, SagaReplyToResult,
    SagaTerminalOutcome,
};

// Errors
pub use errors::{
    AcceptedCompensationCompletion, AcceptedCompensationFailure, AcceptedStepCompletion,
    AcceptedStepError, AcceptedStepFailure, AcceptedStepPolicy, AcceptedStepPolicyError,
    AcceptedStepTimeoutOutcome, CompensationError, CompensationOutput, EffectDispatchError,
    EffectDispatchOutcome, EffectDispatchRequest, StepError, StepExecutionId, StepOutput,
};

// Traits
pub use state_ext::{
    ParticipantAdmission, ParticipantRunEvidence, SagaStateExt, SagaStateStoreError,
};
pub use traits::{
    AllowsSagaTellIngress, AsyncSagaParticipant, AsyncSagaWorkflowParticipant, DependencySpec,
    HasAsyncSagaWorkflowParticipants, HasSagaWorkflowParticipants, SagaBoxFuture, SagaParticipant,
    SagaWorkflowParticipant,
};

// Storage
#[cfg(feature = "lmdb")]
pub use journal::lmdb::{LmdbMaintenanceConfig, LmdbOpenOptions, LmdbParticipantStore};
pub use journal::{
    InMemoryParticipantStore, JournalEntry, JournalError, ParticipantStore, StoreAdmission,
};

// Resolver & Contracts
pub use resolver::{
    FailureAuthority, SuccessCriteria, TERMINAL_RESOLVER_STEP, TerminalPolicy, TerminalPolicyError,
    TerminalResolver,
};
#[cfg(feature = "lmdb")]
pub use resolver_journal::lmdb::LmdbTerminalResolverJournal;
pub use resolver_journal::{
    InMemoryTerminalResolverJournal, TerminalResolverJournal, TerminalResolverJournalEntry,
    TerminalResolverJournalError,
};
#[cfg(any(test, feature = "test-harness"))]
pub use testkit::AsyncSagaParticipantHandle;
#[cfg(any(test, feature = "test-harness"))]
pub use testkit::{
    DeterministicContextBuilder, compensation_requested, drive_scenario, drive_workflow_scenario,
    saga_started, step_completed, step_failed,
};
#[cfg(any(test, feature = "test-harness"))]
pub use testkit::{SagaTestWorld, SyncSagaParticipantHandle};
pub use workflow_contract::{
    SagaContractError, SagaWorkflowContract, SagaWorkflowStepContract,
    required_steps_from_success_criteria, validate_workflow_contract,
};

#[cfg(all(doctest, feature = "lmdb"))]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
