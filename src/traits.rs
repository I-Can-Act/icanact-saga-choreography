//! Core traits for saga participants

use std::future::Future;
use std::pin::Pin;

use crate::{
    CompensationError, CompensationOutput, EffectDispatchError, EffectDispatchOutcome,
    EffectDispatchRequest, SagaContext, StepError, StepOutput,
};

use icanact_core::{ActorId, ActorIdError};

fn format_participant_id(raw: &str) -> Box<str> {
    Box::from(raw)
}

/// Trait for actors that participate in choreography-based sagas.
///
/// Actors implementing this trait handle saga events alongside their
/// normal business messages. The saga state is isolated from business
/// state using the typestate pattern.
///
/// # Example
///
/// ```rust,no_run
/// use icanact_saga_choreography::{
///     CompensationError, CompensationOutput, SagaContext, SagaParticipant, StepError, StepOutput,
/// };
///
/// pub struct OrderManagerActor;
///
/// impl SagaParticipant for OrderManagerActor {
///     fn step_name(&self) -> &str {
///         "create_order"
///     }
///     fn saga_types(&self) -> &[&'static str] {
///         &["order_workflow"]
///     }
///
///     fn execute_step(
///         &mut self,
///         _ctx: &SagaContext,
///         _input: &[u8],
///     ) -> Result<StepOutput, StepError> {
///         // Use your actor client/handle here to place the order
///         Ok(StepOutput::Completed {
///             output: Vec::new(),
///             compensation_data: Vec::new(),
///         })
///     }
///
///     fn compensate_step(
///         &mut self,
///         _ctx: &SagaContext,
///         _data: &[u8],
///     ) -> Result<CompensationOutput, CompensationError> {
///         // Cancel the order and return Completed or Accepted
///         Ok(CompensationOutput::Completed)
///     }
/// }
/// ```
pub trait SagaParticipant {
    /// The step name this participant handles
    fn step_name(&self) -> &str;

    /// Stable participant identity used for terminal failure fidelity.
    ///
    /// Defaults to the step name so existing participants remain compatible.
    fn participant_id(&self) -> &str {
        self.step_name()
    }

    /// Parsed `ActorId` view of participant identity when valid.
    fn participant_actor_id(&self) -> Result<ActorId, ActorIdError> {
        ActorId::new(self.participant_id())
    }

    /// Owned participant identity for event payloads.
    ///
    /// Framework internals should prefer this when constructing events that
    /// carry participant identity to avoid repeating ad-hoc conversion logic.
    fn participant_id_owned(&self) -> Box<str> {
        format_participant_id(self.participant_id())
    }

    /// Which saga types this participant joins
    fn saga_types(&self) -> &[&'static str];

    /// Execute the forward step
    ///
    /// Called when a triggering event is received (based on `depends_on`).
    fn execute_step(
        &mut self,
        context: &SagaContext,
        input: &[u8],
    ) -> Result<StepOutput, StepError>;

    /// Execute compensation (undo)
    ///
    /// Called when `CompensationRequested` is received and this step
    /// is in the compensation list.
    fn compensate_step(
        &mut self,
        context: &SagaContext,
        compensation_data: &[u8],
    ) -> Result<CompensationOutput, CompensationError>;

    /// Dispatch the effect of `StepOutput::CompletedWithEffect`.
    ///
    /// The default fails closed with [`EffectDispatchError::Unsupported`]; a
    /// participant must override it and return durable evidence before the step
    /// may be reported complete.
    fn dispatch_effect(
        &mut self,
        request: &EffectDispatchRequest<'_>,
    ) -> Result<EffectDispatchOutcome, EffectDispatchError> {
        Err(EffectDispatchError::Unsupported {
            effect: request.effect.into(),
        })
    }

    // === Optional Hooks ===

    /// Called after saga completes successfully
    fn on_saga_completed(&mut self, _context: &SagaContext) {}

    /// Called after saga fails
    fn on_saga_failed(&mut self, _context: &SagaContext, _reason: &str) {}

    /// Called after compensation completes
    fn on_compensation_completed(&mut self, _context: &SagaContext) {}

    /// Called when saga is quarantined
    fn on_quarantined(&mut self, _context: &SagaContext, _reason: &str) {}

    /// When does this participant execute?
    /// Default: execute when saga starts
    fn depends_on(&self) -> DependencySpec {
        DependencySpec::OnSagaStart
    }
}

/// Workflow-scoped participant contract for actors that join multiple saga workflows.
///
/// This allows one actor instance to expose several distinct participant
/// contracts without collapsing them into one monolithic `SagaParticipant`
/// implementation with ad-hoc branching on `saga_type`.
pub trait SagaWorkflowParticipant<A>: Send + Sync + 'static {
    /// The step name this workflow participant handles.
    fn step_name(&self) -> &'static str;

    /// Stable participant identity used for terminal failure fidelity.
    fn participant_id(&self) -> &'static str {
        self.step_name()
    }

    /// Parsed `ActorId` view of participant identity when valid.
    fn participant_actor_id(&self) -> Result<ActorId, ActorIdError> {
        ActorId::new(self.participant_id())
    }

    /// Owned participant identity for event payloads.
    fn participant_id_owned(&self) -> Box<str> {
        format_participant_id(self.participant_id())
    }

    /// Which saga types this workflow participant joins.
    fn saga_types(&self) -> &[&'static str];

    /// Execute the forward step for this workflow.
    fn execute_step(
        &self,
        actor: &mut A,
        context: &SagaContext,
        input: &[u8],
    ) -> Result<StepOutput, StepError>;

    /// Execute compensation for this workflow.
    fn compensate_step(
        &self,
        actor: &mut A,
        context: &SagaContext,
        compensation_data: &[u8],
    ) -> Result<CompensationOutput, CompensationError>;

    /// Dispatch the effect of `StepOutput::CompletedWithEffect` for this workflow.
    ///
    /// The default fails closed with [`EffectDispatchError::Unsupported`].
    fn dispatch_effect(
        &self,
        _actor: &mut A,
        request: &EffectDispatchRequest<'_>,
    ) -> Result<EffectDispatchOutcome, EffectDispatchError> {
        Err(EffectDispatchError::Unsupported {
            effect: request.effect.into(),
        })
    }

    /// Called after saga completes successfully.
    fn on_saga_completed(&self, _actor: &mut A, _context: &SagaContext) {}

    /// Called after saga fails.
    fn on_saga_failed(&self, _actor: &mut A, _context: &SagaContext, _reason: &str) {}

    /// Called after compensation completes.
    fn on_compensation_completed(&self, _actor: &mut A, _context: &SagaContext) {}

    /// Called when saga is quarantined.
    fn on_quarantined(&self, _actor: &mut A, _context: &SagaContext, _reason: &str) {}

    /// When does this participant execute?
    fn depends_on(&self) -> DependencySpec {
        DependencySpec::OnSagaStart
    }
}

/// Access trait for actors that register distinct workflow-scoped participant contracts.
pub trait HasSagaWorkflowParticipants: Sized + Send + 'static {
    /// Returns the static list of workflow-scoped participants registered on this actor.
    fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>];

    /// Returns all registered saga types after validating there are no duplicate bindings.
    fn checked_saga_types() -> Result<Vec<&'static str>, crate::SagaBindError> {
        crate::binding::checked_unique_saga_types::<Self>(
            Self::saga_workflows().iter().map(|w| w.saga_types()),
        )
    }
}

/// Explicit opt-in for routing saga choreography events through an actor's public `Tell` command.
///
/// Most actors should prefer internal channel ingress with [`SagaParticipantChannel`](crate::SagaParticipantChannel)
/// so saga events stay on the choreography/control plane and are then handled by
/// [`SagaIngress`](crate::SagaIngress).
///
/// Implement this trait only when saga events are intentionally part of the actor's public command
/// surface, and the actor's `Tell` type has a dedicated internal saga event variant.
pub trait AllowsSagaTellIngress {}

/// Boxed, `Send` future returned by async saga participant methods.
pub type SagaBoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Async variant of [`SagaParticipant`].
///
/// Use this when a participant step needs to await actor asks or other async IO.
/// This keeps sync and async choreography execution models distinct at the type level.
pub trait AsyncSagaParticipant {
    /// The step name this participant handles.
    fn step_name(&self) -> &str;

    /// Stable participant identity used for terminal failure fidelity.
    fn participant_id(&self) -> &str {
        self.step_name()
    }

    /// Parsed `ActorId` view of participant identity when valid.
    fn participant_actor_id(&self) -> Result<ActorId, ActorIdError> {
        ActorId::new(self.participant_id())
    }

    /// Owned participant identity for event payloads.
    fn participant_id_owned(&self) -> Box<str> {
        format_participant_id(self.participant_id())
    }

    /// Which saga types this participant joins.
    fn saga_types(&self) -> &[&'static str];

    /// Asynchronously executes the forward step.
    fn execute_step<'a>(
        &'a mut self,
        context: &'a SagaContext,
        input: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<StepOutput, StepError>>;

    /// Asynchronously executes compensation (undo).
    fn compensate_step<'a>(
        &'a mut self,
        context: &'a SagaContext,
        compensation_data: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>>;

    /// Async dispatch of the effect of `StepOutput::CompletedWithEffect`.
    ///
    /// The default fails closed with [`EffectDispatchError::Unsupported`].
    fn dispatch_effect<'a>(
        &'a mut self,
        request: &'a EffectDispatchRequest<'a>,
    ) -> SagaBoxFuture<'a, Result<EffectDispatchOutcome, EffectDispatchError>> {
        Box::pin(async move {
            Err(EffectDispatchError::Unsupported {
                effect: request.effect.into(),
            })
        })
    }

    /// Called after the saga completes successfully.
    fn on_saga_completed(&mut self, _context: &SagaContext) {}

    /// Called after the saga fails.
    fn on_saga_failed(&mut self, _context: &SagaContext, _reason: &str) {}

    /// Called after compensation completes.
    fn on_compensation_completed(&mut self, _context: &SagaContext) {}

    /// Called when the saga is quarantined.
    fn on_quarantined(&mut self, _context: &SagaContext, _reason: &str) {}

    /// Dependency specification controlling when this participant executes.
    fn depends_on(&self) -> DependencySpec {
        DependencySpec::OnSagaStart
    }
}

/// Async workflow-scoped participant contract for actors that join multiple saga workflows.
pub trait AsyncSagaWorkflowParticipant<A>: Send + Sync + 'static {
    /// The step name this workflow participant handles.
    fn step_name(&self) -> &'static str;

    /// Stable participant identity used for terminal failure fidelity.
    fn participant_id(&self) -> &'static str {
        self.step_name()
    }

    /// Parsed `ActorId` view of participant identity when valid.
    fn participant_actor_id(&self) -> Result<ActorId, ActorIdError> {
        ActorId::new(self.participant_id())
    }

    /// Owned participant identity for event payloads.
    fn participant_id_owned(&self) -> Box<str> {
        format_participant_id(self.participant_id())
    }

    /// Which saga types this workflow participant joins.
    fn saga_types(&self) -> &[&'static str];

    /// Asynchronously executes the forward step for this workflow.
    fn execute_step<'a>(
        &'a self,
        actor: &'a mut A,
        context: &'a SagaContext,
        input: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<StepOutput, StepError>>;

    /// Asynchronously executes compensation for this workflow.
    fn compensate_step<'a>(
        &'a self,
        actor: &'a mut A,
        context: &'a SagaContext,
        compensation_data: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>>;

    /// Asynchronously dispatches the effect of `StepOutput::CompletedWithEffect` for this workflow.
    fn dispatch_effect<'a>(
        &'a self,
        _actor: &'a mut A,
        request: &'a EffectDispatchRequest<'a>,
    ) -> SagaBoxFuture<'a, Result<EffectDispatchOutcome, EffectDispatchError>> {
        Box::pin(async move {
            Err(EffectDispatchError::Unsupported {
                effect: request.effect.into(),
            })
        })
    }

    /// Called after the saga completes successfully.
    fn on_saga_completed(&self, _actor: &mut A, _context: &SagaContext) {}
    /// Called after the saga fails.
    fn on_saga_failed(&self, _actor: &mut A, _context: &SagaContext, _reason: &str) {}
    /// Called after compensation completes.
    fn on_compensation_completed(&self, _actor: &mut A, _context: &SagaContext) {}
    /// Called when the saga is quarantined.
    fn on_quarantined(&self, _actor: &mut A, _context: &SagaContext, _reason: &str) {}

    /// Dependency specification controlling when this participant executes.
    fn depends_on(&self) -> DependencySpec {
        DependencySpec::OnSagaStart
    }
}

/// Access trait for actors that register distinct async workflow-scoped participant contracts.
pub trait HasAsyncSagaWorkflowParticipants: Sized + Send + 'static {
    /// Returns the static list of async workflow-scoped participants registered on this actor.
    fn async_saga_workflows() -> &'static [&'static dyn AsyncSagaWorkflowParticipant<Self>];

    /// Returns all registered saga types after validating there are no duplicate bindings.
    fn checked_saga_types() -> Result<Vec<&'static str>, crate::SagaBindError> {
        crate::binding::checked_unique_saga_types::<Self>(
            Self::async_saga_workflows().iter().map(|w| w.saga_types()),
        )
    }
}

/// Dependency specification - when does this step execute?
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DependencySpec {
    /// Execute when saga starts (no dependencies)
    OnSagaStart,
    /// Execute after ANY of these steps complete
    AnyOf(&'static [&'static str]),
    /// Execute after ALL of these steps complete
    AllOf(&'static [&'static str]),
    /// Execute after this specific step
    After(&'static str),
}

impl DependencySpec {
    /// Check if a completed step satisfies this dependency
    pub fn is_satisfied_by(&self, completed_step: &str) -> bool {
        match self {
            DependencySpec::OnSagaStart => false,
            DependencySpec::After(step) => completed_step == *step,
            DependencySpec::AnyOf(steps) => steps.contains(&completed_step),
            DependencySpec::AllOf(steps) => steps.contains(&completed_step),
        }
    }

    /// Check if this is OnSagaStart
    pub fn is_on_saga_start(&self) -> bool {
        matches!(self, DependencySpec::OnSagaStart)
    }

    /// Whether dependent execution should use the original saga input
    /// rather than the upstream step output.
    pub fn prefers_original_saga_input(&self) -> bool {
        matches!(self, DependencySpec::AllOf(_))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_dependency_spec() {
        let spec = DependencySpec::After("reserve_inventory");
        assert!(spec.is_satisfied_by("reserve_inventory"));
        assert!(!spec.is_satisfied_by("other_step"));
        assert!(!spec.is_on_saga_start());
    }
}
