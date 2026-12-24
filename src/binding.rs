use icanact_core::local::FirehoseSubscription;
use std::sync::{Arc, Mutex};

use crate::bus::SagaBusSetupError;
use crate::traits::HasAsyncSagaWorkflowParticipants;
use crate::{
    AllowsSagaTellIngress, DependencySpec, HasSagaParticipantSupport, HasSagaWorkflowParticipants,
    SagaChoreographyBus, SagaChoreographyEvent,
};

/// Channel registration mode for saga participant bindings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChannelMode {
    Eager,
    Lazy,
}

impl ChannelMode {
    fn is_lazy(self) -> bool {
        matches!(self, Self::Lazy)
    }
}

/// Typed error returned when binding or spawning saga participant routes fails.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SagaBindError {
    #[error("failed to register saga channel `{channel_name}`")]
    ChannelRegistrationFailed { channel_name: Box<str> },
    #[error(
        "duplicate workflow registration for saga_type `{saga_type}` on actor type `{actor_type}`"
    )]
    DuplicateWorkflowSagaType {
        saga_type: Box<str>,
        actor_type: &'static str,
    },
    #[error("{0}")]
    BusSetup(#[from] SagaBusSetupError),
}

fn lock_or_recover<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn log_forward_failure(channel_name: &str, event: &SagaChoreographyEvent) {
    let context = event.context();
    tracing::error!(
        target: "core::saga",
        event = "saga_participant_forward_failed",
        saga_type = context.saga_type.as_ref(),
        saga_id = context.saga_id.get(),
        step = context.step_name.as_ref(),
        channel_name = %channel_name
    );
}

#[derive(Clone, Debug)]
// Keep the public channel shape direct so actor channel conversions stay simple.
#[allow(clippy::large_enum_variant)]
pub enum SagaParticipantChannel<C> {
    Saga(SagaChoreographyEvent),
    Business(C),
}

// The sender is shared by all subscriptions. Failed lazy registration is not
// cached, so a later publication retries; eager registration fails at bind time.
fn channel_forwarder<S, R, D>(
    channel_name: &str,
    lazy: bool,
    mut register: R,
    deliver: D,
) -> Result<impl Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static, SagaBindError>
where
    S: Send + 'static,
    R: FnMut() -> Option<S> + Send + 'static,
    D: Fn(&S, SagaChoreographyEvent) -> bool + Send + Sync + 'static,
{
    let sender = if lazy {
        None
    } else {
        Some(
            register().ok_or_else(|| SagaBindError::ChannelRegistrationFailed {
                channel_name: channel_name.into(),
            })?,
        )
    };
    let state = Mutex::new((sender, register));
    let channel_name = channel_name.to_string();
    Ok(move |event: &SagaChoreographyEvent| {
        let mut state = lock_or_recover(&state);
        if state.0.is_none() {
            state.0 = (state.1)();
        }
        let delivered = state
            .0
            .as_ref()
            .is_some_and(|sender| deliver(sender, event.clone()));
        if !delivered {
            log_forward_failure(&channel_name, event);
        }
        delivered
    })
}

fn sync_channel_forwarder<A, C>(
    actor_ref: &icanact_core::local_sync::SyncActorRef<A>,
    channel_name: &str,
    capacity: usize,
    lazy: bool,
) -> Result<impl Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static, SagaBindError>
where
    A: icanact_core::local_sync::SyncActor + Send + 'static,
    A::Channel: From<SagaParticipantChannel<C>> + Send + 'static,
    A::Contract: icanact_core::local_sync::contract::SupportsTell<A>,
    C: Send + 'static,
{
    let actor_ref = actor_ref.clone();
    let name = channel_name.to_string();
    channel_forwarder(
        channel_name,
        lazy,
        move || actor_ref.add_channel(name.clone(), capacity.max(1)),
        |sender, event| {
            sender
                .try_send(SagaParticipantChannel::<C>::Saga(event).into())
                .is_ok()
        },
    )
}

fn async_channel_forwarder<A, C>(
    actor_ref: &icanact_core::local_async::AsyncActorRef<A>,
    channel_name: &str,
    capacity: usize,
    lazy: bool,
) -> Result<impl Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static, SagaBindError>
where
    A: icanact_core::local_async::AsyncActor + Send + 'static,
    A::Channel: From<SagaParticipantChannel<C>> + Send + 'static,
    C: Send + 'static,
{
    let actor_ref = actor_ref.clone();
    let name = channel_name.to_string();
    channel_forwarder(
        channel_name,
        lazy,
        move || actor_ref.add_channel(name.clone(), capacity.max(1)),
        |sender, event| {
            sender
                .try_send(SagaParticipantChannel::<C>::Saga(event).into())
                .is_ok()
        },
    )
}

fn sync_tell_forwarder<A, F>(
    actor_ref: &icanact_core::local_sync::SyncActorRef<A>,
    map_event: F,
) -> impl Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static
where
    A: icanact_core::local_sync::SyncActor + AllowsSagaTellIngress + Send + 'static,
    A::Contract: icanact_core::local_sync::contract::SupportsTell<A>,
    F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
{
    let actor_ref = actor_ref.clone();
    move |event: &SagaChoreographyEvent| actor_ref.try_tell(map_event(event.clone())).is_ok()
}

fn async_tell_forwarder<A, F>(
    actor_ref: &icanact_core::local_async::AsyncActorRef<A>,
    map_event: F,
) -> impl Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static
where
    A: icanact_core::local_async::AsyncActor + AllowsSagaTellIngress + Send + 'static,
    A::Contract: icanact_core::local_async::contract::SupportsTell<A>,
    F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
{
    let actor_ref = actor_ref.clone();
    move |event: &SagaChoreographyEvent| actor_ref.try_tell(map_event(event.clone())).is_ok()
}

impl<C> From<C> for SagaParticipantChannel<C> {
    fn from(value: C) -> Self {
        Self::Business(value)
    }
}

fn validate_topic(saga_type: &str) -> Result<(), SagaBindError> {
    crate::workflow_contract::validate_saga_topic(saga_type)
        .map_err(|reason| SagaBindError::BusSetup(SagaBusSetupError::InvalidTopic(reason.into())))
}

fn validate_saga_types(saga_types: &[&'static str]) -> Result<(), SagaBindError> {
    for saga_type in saga_types {
        validate_topic(saga_type)?;
    }
    Ok(())
}

fn checked_unique_saga_types<A>(
    saga_type_lists: impl IntoIterator<Item = &'static [&'static str]>,
) -> Result<Vec<&'static str>, SagaBindError> {
    let mut saga_types = Vec::new();
    for list in saga_type_lists {
        for saga_type in list {
            validate_topic(saga_type)?;
            if saga_types.contains(saga_type) {
                return Err(SagaBindError::DuplicateWorkflowSagaType {
                    saga_type: (*saga_type).into(),
                    actor_type: std::any::type_name::<A>(),
                });
            }
            saga_types.push(*saga_type);
        }
    }
    Ok(saga_types)
}

pub fn checked_workflow_saga_types<A>() -> Result<Vec<&'static str>, SagaBindError>
where
    A: HasSagaWorkflowParticipants,
{
    checked_unique_saga_types::<A>(A::saga_workflows().iter().map(|w| w.saga_types()))
}

pub fn checked_async_workflow_saga_types<A>() -> Result<Vec<&'static str>, SagaBindError>
where
    A: HasAsyncSagaWorkflowParticipants,
{
    checked_unique_saga_types::<A>(A::async_saga_workflows().iter().map(|w| w.saga_types()))
}

fn subscribe_with_rollback<T>(
    bus: &SagaChoreographyBus,
    items: impl IntoIterator<Item = T>,
    mut subscribe: impl FnMut(T) -> Result<FirehoseSubscription, SagaBusSetupError>,
) -> Result<Vec<FirehoseSubscription>, SagaBindError> {
    let mut subscriptions = Vec::new();
    for item in items {
        match subscribe(item) {
            Ok(sub) => subscriptions.push(sub),
            Err(error) => {
                for sub in subscriptions {
                    bus.unsubscribe(sub);
                }
                return Err(SagaBindError::BusSetup(error));
            }
        }
    }
    Ok(subscriptions)
}

fn subscribe_saga_types<F>(
    bus: &SagaChoreographyBus,
    saga_types: &[&'static str],
    forward: F,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    F: Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static,
{
    let forward = Arc::new(forward);
    let mut unique: Vec<&'static str> = Vec::with_capacity(saga_types.len());
    for saga_type in saga_types {
        if !unique.contains(saga_type) {
            unique.push(*saga_type);
        }
    }
    subscribe_with_rollback(bus, unique, |saga_type| {
        let forward = Arc::clone(&forward);
        bus.subscribe_checked_fn(saga_type, move |event| forward(event))
    })
}

struct WorkflowRoute {
    saga_type: &'static str,
    step_name: &'static str,
    participant_id: &'static str,
    depends_on: DependencySpec,
}

fn subscribe_workflow_routes<F>(
    bus: &SagaChoreographyBus,
    routes: impl IntoIterator<Item = WorkflowRoute>,
    forward: F,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    F: Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static,
{
    let forward = Arc::new(forward);
    subscribe_with_rollback(bus, routes, |route| {
        let forward = Arc::clone(&forward);
        bus.subscribe_workflow_step_with_contract_fn(
            route.saga_type,
            route.step_name,
            Some(route.participant_id),
            Some(route.depends_on),
            move |event| forward(event),
        )
    })
}

fn sync_workflow_routes<A: HasSagaWorkflowParticipants>() -> impl Iterator<Item = WorkflowRoute> {
    A::saga_workflows().iter().flat_map(|workflow| {
        let step_name = workflow.step_name();
        let participant_id = workflow.participant_id();
        let depends_on = workflow.depends_on();
        workflow.saga_types().iter().map(move |saga_type| WorkflowRoute {
            saga_type,
            step_name,
            participant_id,
            depends_on,
        })
    })
}

fn async_workflow_routes<A: HasAsyncSagaWorkflowParticipants>() -> impl Iterator<Item = WorkflowRoute>
{
    A::async_saga_workflows().iter().flat_map(|workflow| {
        let step_name = workflow.step_name();
        let participant_id = workflow.participant_id();
        let depends_on = workflow.depends_on();
        workflow.saga_types().iter().map(move |saga_type| WorkflowRoute {
            saga_type,
            step_name,
            participant_id,
            depends_on,
        })
    })
}

fn bind_sync_participant_channel_with_mode<A, C>(
    bus: &SagaChoreographyBus,
    actor_ref: &icanact_core::local_sync::SyncActorRef<A>,
    saga_types: &[&'static str],
    channel_name: &str,
    capacity: usize,
    mode: ChannelMode,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    A: icanact_core::local_sync::SyncActor + Send + 'static,
    <A as icanact_core::local_sync::SyncActor>::Channel:
        From<SagaParticipantChannel<C>> + Send + 'static,
    A::Contract: icanact_core::local_sync::contract::SupportsTell<A>,
    C: Send + 'static,
{
    validate_saga_types(saga_types)?;
    let forward =
        sync_channel_forwarder::<A, C>(actor_ref, channel_name, capacity, mode.is_lazy())?;
    subscribe_saga_types(bus, saga_types, forward)
}

fn bind_sync_workflow_participant_channel_with_mode<A, C>(
    bus: &SagaChoreographyBus,
    actor_ref: &icanact_core::local_sync::SyncActorRef<A>,
    channel_name: &str,
    capacity: usize,
    mode: ChannelMode,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    A: icanact_core::local_sync::SyncActor + HasSagaWorkflowParticipants + Send + 'static,
    <A as icanact_core::local_sync::SyncActor>::Channel:
        From<SagaParticipantChannel<C>> + Send + 'static,
    A::Contract: icanact_core::local_sync::contract::SupportsTell<A>,
    C: Send + 'static,
{
    checked_workflow_saga_types::<A>()?;
    let forward =
        sync_channel_forwarder::<A, C>(actor_ref, channel_name, capacity, mode.is_lazy())?;
    subscribe_workflow_routes(bus, sync_workflow_routes::<A>(), forward)
}

fn bind_async_participant_channel_with_mode<A, C>(
    bus: &SagaChoreographyBus,
    actor_ref: &icanact_core::local_async::AsyncActorRef<A>,
    saga_types: &[&'static str],
    channel_name: &str,
    capacity: usize,
    mode: ChannelMode,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    A: icanact_core::local_async::AsyncActor + Send + 'static,
    <A as icanact_core::local_async::AsyncActor>::Channel:
        From<SagaParticipantChannel<C>> + Send + 'static,
    C: Send + 'static,
{
    validate_saga_types(saga_types)?;
    let forward =
        async_channel_forwarder::<A, C>(actor_ref, channel_name, capacity, mode.is_lazy())?;
    subscribe_saga_types(bus, saga_types, forward)
}

fn bind_async_workflow_participant_channel_with_mode<A, C>(
    bus: &SagaChoreographyBus,
    actor_ref: &icanact_core::local_async::AsyncActorRef<A>,
    channel_name: &str,
    capacity: usize,
    mode: ChannelMode,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    A: icanact_core::local_async::AsyncActor + HasAsyncSagaWorkflowParticipants + Send + 'static,
    <A as icanact_core::local_async::AsyncActor>::Channel:
        From<SagaParticipantChannel<C>> + Send + 'static,
    C: Send + 'static,
{
    checked_async_workflow_saga_types::<A>()?;
    let forward =
        async_channel_forwarder::<A, C>(actor_ref, channel_name, capacity, mode.is_lazy())?;
    subscribe_workflow_routes(bus, async_workflow_routes::<A>(), forward)
}

pub fn bind_sync_participant_channel_lazy<A, C>(
    bus: &SagaChoreographyBus,
    actor_ref: &icanact_core::local_sync::SyncActorRef<A>,
    saga_types: &[&'static str],
    channel_name: &str,
    capacity: usize,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    A: icanact_core::local_sync::SyncActor + Send + 'static,
    <A as icanact_core::local_sync::SyncActor>::Channel: Send + 'static,
    <A as icanact_core::local_sync::SyncActor>::Channel: From<SagaParticipantChannel<C>>,
    A::Contract: icanact_core::local_sync::contract::SupportsTell<A>,
    C: Send + 'static,
{
    bind_sync_participant_channel_with_mode::<A, C>(
        bus,
        actor_ref,
        saga_types,
        channel_name,
        capacity,
        ChannelMode::Lazy,
    )
}

pub fn bind_sync_participant_channel<A, C>(
    bus: &SagaChoreographyBus,
    actor_ref: &icanact_core::local_sync::SyncActorRef<A>,
    saga_types: &[&'static str],
    channel_name: &str,
    capacity: usize,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    A: icanact_core::local_sync::SyncActor + Send + 'static,
    <A as icanact_core::local_sync::SyncActor>::Channel: Send + 'static,
    <A as icanact_core::local_sync::SyncActor>::Channel: From<SagaParticipantChannel<C>>,
    A::Contract: icanact_core::local_sync::contract::SupportsTell<A>,
    C: Send + 'static,
{
    bind_sync_participant_channel_with_mode::<A, C>(
        bus,
        actor_ref,
        saga_types,
        channel_name,
        capacity,
        ChannelMode::Eager,
    )
}

pub fn bind_sync_workflow_participant_channel_strict<A, C>(
    bus: &SagaChoreographyBus,
    actor_ref: &icanact_core::local_sync::SyncActorRef<A>,
    channel_name: &str,
    capacity: usize,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    A: icanact_core::local_sync::SyncActor + HasSagaWorkflowParticipants + Send + 'static,
    <A as icanact_core::local_sync::SyncActor>::Channel: Send + 'static,
    <A as icanact_core::local_sync::SyncActor>::Channel: From<SagaParticipantChannel<C>>,
    A::Contract: icanact_core::local_sync::contract::SupportsTell<A>,
    C: Send + 'static,
{
    bind_sync_workflow_participant_channel_with_mode::<A, C>(
        bus,
        actor_ref,
        channel_name,
        capacity,
        ChannelMode::Eager,
    )
}

pub fn bind_sync_workflow_participant_channel_lazy_strict<A, C>(
    bus: &SagaChoreographyBus,
    actor_ref: &icanact_core::local_sync::SyncActorRef<A>,
    channel_name: &str,
    capacity: usize,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    A: icanact_core::local_sync::SyncActor + HasSagaWorkflowParticipants + Send + 'static,
    <A as icanact_core::local_sync::SyncActor>::Channel: Send + 'static,
    <A as icanact_core::local_sync::SyncActor>::Channel: From<SagaParticipantChannel<C>>,
    A::Contract: icanact_core::local_sync::contract::SupportsTell<A>,
    C: Send + 'static,
{
    bind_sync_workflow_participant_channel_with_mode::<A, C>(
        bus,
        actor_ref,
        channel_name,
        capacity,
        ChannelMode::Lazy,
    )
}

pub fn bind_sync_participant_tell<A, F>(
    bus: &SagaChoreographyBus,
    actor_ref: &icanact_core::local_sync::SyncActorRef<A>,
    saga_types: &[&'static str],
    map_event: F,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    A: icanact_core::local_sync::SyncActor + AllowsSagaTellIngress + Send + 'static,
    A::Contract: icanact_core::local_sync::contract::SupportsTell<A>,
    F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
{
    subscribe_saga_types(bus, saga_types, sync_tell_forwarder(actor_ref, map_event))
}

pub fn bind_sync_workflow_participant_tell_strict<A, F>(
    bus: &SagaChoreographyBus,
    actor_ref: &icanact_core::local_sync::SyncActorRef<A>,
    map_event: F,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    A: icanact_core::local_sync::SyncActor
        + HasSagaWorkflowParticipants
        + AllowsSagaTellIngress
        + Send
        + 'static,
    A::Contract: icanact_core::local_sync::contract::SupportsTell<A>,
    F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
{
    checked_workflow_saga_types::<A>()?;
    subscribe_workflow_routes(
        bus,
        sync_workflow_routes::<A>(),
        sync_tell_forwarder(actor_ref, map_event),
    )
}

pub fn bind_async_participant_channel_lazy<A, C>(
    bus: &SagaChoreographyBus,
    actor_ref: &icanact_core::local_async::AsyncActorRef<A>,
    saga_types: &[&'static str],
    channel_name: &str,
    capacity: usize,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    A: icanact_core::local_async::AsyncActor + Send + 'static,
    <A as icanact_core::local_async::AsyncActor>::Channel: Send + 'static,
    <A as icanact_core::local_async::AsyncActor>::Channel: From<SagaParticipantChannel<C>>,
    C: Send + 'static,
{
    bind_async_participant_channel_with_mode::<A, C>(
        bus,
        actor_ref,
        saga_types,
        channel_name,
        capacity,
        ChannelMode::Lazy,
    )
}

pub fn bind_async_participant_channel<A, C>(
    bus: &SagaChoreographyBus,
    actor_ref: &icanact_core::local_async::AsyncActorRef<A>,
    saga_types: &[&'static str],
    channel_name: &str,
    capacity: usize,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    A: icanact_core::local_async::AsyncActor + Send + 'static,
    <A as icanact_core::local_async::AsyncActor>::Channel: Send + 'static,
    <A as icanact_core::local_async::AsyncActor>::Channel: From<SagaParticipantChannel<C>>,
    C: Send + 'static,
{
    bind_async_participant_channel_with_mode::<A, C>(
        bus,
        actor_ref,
        saga_types,
        channel_name,
        capacity,
        ChannelMode::Eager,
    )
}

pub fn bind_async_workflow_participant_channel_strict<A, C>(
    bus: &SagaChoreographyBus,
    actor_ref: &icanact_core::local_async::AsyncActorRef<A>,
    channel_name: &str,
    capacity: usize,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    A: icanact_core::local_async::AsyncActor + HasAsyncSagaWorkflowParticipants + Send + 'static,
    <A as icanact_core::local_async::AsyncActor>::Channel: Send + 'static,
    <A as icanact_core::local_async::AsyncActor>::Channel: From<SagaParticipantChannel<C>>,
    C: Send + 'static,
{
    bind_async_workflow_participant_channel_with_mode::<A, C>(
        bus,
        actor_ref,
        channel_name,
        capacity,
        ChannelMode::Eager,
    )
}

pub fn bind_async_workflow_participant_channel_lazy_strict<A, C>(
    bus: &SagaChoreographyBus,
    actor_ref: &icanact_core::local_async::AsyncActorRef<A>,
    channel_name: &str,
    capacity: usize,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    A: icanact_core::local_async::AsyncActor + HasAsyncSagaWorkflowParticipants + Send + 'static,
    <A as icanact_core::local_async::AsyncActor>::Channel: Send + 'static,
    <A as icanact_core::local_async::AsyncActor>::Channel: From<SagaParticipantChannel<C>>,
    C: Send + 'static,
{
    bind_async_workflow_participant_channel_with_mode::<A, C>(
        bus,
        actor_ref,
        channel_name,
        capacity,
        ChannelMode::Lazy,
    )
}

pub fn bind_async_participant_tell<A, F>(
    bus: &SagaChoreographyBus,
    actor_ref: &icanact_core::local_async::AsyncActorRef<A>,
    saga_types: &[&'static str],
    map_event: F,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    A: icanact_core::local_async::AsyncActor + AllowsSagaTellIngress + Send + 'static,
    A::Contract: icanact_core::local_async::contract::SupportsTell<A>,
    F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
{
    subscribe_saga_types(bus, saga_types, async_tell_forwarder(actor_ref, map_event))
}

pub fn bind_async_workflow_participant_tell_strict<A, F>(
    bus: &SagaChoreographyBus,
    actor_ref: &icanact_core::local_async::AsyncActorRef<A>,
    map_event: F,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    A: icanact_core::local_async::AsyncActor
        + HasAsyncSagaWorkflowParticipants
        + AllowsSagaTellIngress
        + Send
        + 'static,
    A::Contract: icanact_core::local_async::contract::SupportsTell<A>,
    F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
{
    checked_async_workflow_saga_types::<A>()?;
    subscribe_workflow_routes(
        bus,
        async_workflow_routes::<A>(),
        async_tell_forwarder(actor_ref, map_event),
    )
}

/// Spawns a sync participant actor with `bus` attached and binds its channel route.
#[allow(dead_code)] // Re-exported from src/lib.rs during Wave 2 merge.
pub fn spawn_and_bind_sync_participant_channel<A, C>(
    bus: &SagaChoreographyBus,
    mut actor: A,
    saga_types: &[&'static str],
    channel_name: &str,
    capacity: usize,
    mode: ChannelMode,
) -> Result<
    (
        icanact_core::local_sync::SyncActorRef<A>,
        icanact_core::local_sync::ActorHandle,
        Vec<FirehoseSubscription>,
    ),
    SagaBindError,
>
where
    A: icanact_core::local_sync::SyncActor + HasSagaParticipantSupport + Send + 'static,
    <A as icanact_core::local_sync::SyncActor>::Channel:
        From<SagaParticipantChannel<C>> + Send + 'static,
    A::Contract: icanact_core::local_sync::contract::SupportsTell<A>,
    C: Send + 'static,
{
    validate_saga_types(saga_types)?;
    actor.saga_support_mut().attach_bus(bus.clone());
    let (actor_ref, handle) = icanact_core::local_sync::spawn(actor);
    match bind_sync_participant_channel_with_mode::<A, C>(
        bus,
        &actor_ref,
        saga_types,
        channel_name,
        capacity,
        mode,
    ) {
        Ok(subs) => Ok((actor_ref, handle, subs)),
        Err(err) => {
            handle.shutdown();
            Err(err)
        }
    }
}

/// Spawns an async participant actor with `bus` attached and binds its channel route.
#[allow(dead_code)] // Re-exported from src/lib.rs during Wave 2 merge.
pub async fn spawn_and_bind_async_participant_channel<A, C>(
    bus: &SagaChoreographyBus,
    mut actor: A,
    saga_types: &[&'static str],
    channel_name: &str,
    capacity: usize,
    mode: ChannelMode,
) -> Result<
    (
        icanact_core::local_async::AsyncActorRef<A>,
        icanact_core::local_async::ActorHandle,
        Vec<FirehoseSubscription>,
    ),
    SagaBindError,
>
where
    A: icanact_core::local_async::AsyncActor + HasSagaParticipantSupport + Send + 'static,
    <A as icanact_core::local_async::AsyncActor>::Channel:
        From<SagaParticipantChannel<C>> + Send + 'static,
    C: Send + 'static,
{
    validate_saga_types(saga_types)?;
    actor.saga_support_mut().attach_bus(bus.clone());
    let (actor_ref, handle) =
        icanact_core::local_async::spawn_with_opts(actor, Default::default()).await;
    match bind_async_participant_channel_with_mode::<A, C>(
        bus,
        &actor_ref,
        saga_types,
        channel_name,
        capacity,
        mode,
    ) {
        Ok(subs) => Ok((actor_ref, handle, subs)),
        Err(err) => {
            handle.shutdown().await;
            Err(err)
        }
    }
}

/// Spawns a sync workflow actor with `bus` attached, custom spawn options, and
/// validated workflow-step channel bindings.
pub fn spawn_and_bind_sync_workflow_channel_with_opts<A, C>(
    bus: &SagaChoreographyBus,
    mut actor: A,
    channel_name: &str,
    capacity: usize,
    mode: ChannelMode,
    spawn_opts: icanact_core::local_sync::SpawnOpts,
) -> Result<
    (
        icanact_core::local_sync::SyncActorRef<A>,
        icanact_core::local_sync::ActorHandle,
        Vec<FirehoseSubscription>,
    ),
    SagaBindError,
>
where
    A: icanact_core::local_sync::SyncActor
        + HasSagaParticipantSupport
        + HasSagaWorkflowParticipants
        + Send
        + 'static,
    <A as icanact_core::local_sync::SyncActor>::Channel:
        From<SagaParticipantChannel<C>> + Send + 'static,
    A::Contract: icanact_core::local_sync::contract::SupportsTell<A>,
    C: Send + 'static,
{
    checked_workflow_saga_types::<A>()?;
    actor.saga_support_mut().attach_bus(bus.clone());
    let (actor_ref, handle) = icanact_core::local_sync::spawn_with_opts(actor, spawn_opts);
    match bind_sync_workflow_participant_channel_with_mode::<A, C>(
        bus,
        &actor_ref,
        channel_name,
        capacity,
        mode,
    ) {
        Ok(subs) => Ok((actor_ref, handle, subs)),
        Err(err) => {
            handle.shutdown();
            Err(err)
        }
    }
}

/// Spawns an async workflow actor with `bus` attached, custom spawn options, and
/// validated workflow-step channel bindings.
pub async fn spawn_and_bind_async_workflow_channel_with_opts<A, C>(
    bus: &SagaChoreographyBus,
    mut actor: A,
    channel_name: &str,
    capacity: usize,
    mode: ChannelMode,
    spawn_opts: icanact_core::local_async::SpawnOpts,
) -> Result<
    (
        icanact_core::local_async::AsyncActorRef<A>,
        icanact_core::local_async::ActorHandle,
        Vec<FirehoseSubscription>,
    ),
    SagaBindError,
>
where
    A: icanact_core::local_async::AsyncActor
        + HasSagaParticipantSupport
        + HasAsyncSagaWorkflowParticipants
        + Send
        + 'static,
    <A as icanact_core::local_async::AsyncActor>::Channel:
        From<SagaParticipantChannel<C>> + Send + 'static,
    C: Send + 'static,
{
    checked_async_workflow_saga_types::<A>()?;
    actor.saga_support_mut().attach_bus(bus.clone());
    let (actor_ref, handle) = icanact_core::local_async::spawn_with_opts(actor, spawn_opts).await;
    match bind_async_workflow_participant_channel_with_mode::<A, C>(
        bus,
        &actor_ref,
        channel_name,
        capacity,
        mode,
    ) {
        Ok(subs) => Ok((actor_ref, handle, subs)),
        Err(err) => {
            handle.shutdown().await;
            Err(err)
        }
    }
}

pub fn spawn_and_bind_sync_workflow_channel_strict<A, C>(
    bus: &SagaChoreographyBus,
    actor: A,
    channel_name: &str,
    capacity: usize,
) -> Result<
    (
        icanact_core::local_sync::SyncActorRef<A>,
        icanact_core::local_sync::ActorHandle,
        Vec<FirehoseSubscription>,
    ),
    SagaBindError,
>
where
    A: icanact_core::local_sync::SyncActor
        + HasSagaParticipantSupport
        + HasSagaWorkflowParticipants
        + Send
        + 'static,
    <A as icanact_core::local_sync::SyncActor>::Channel:
        From<SagaParticipantChannel<C>> + Send + 'static,
    A::Contract: icanact_core::local_sync::contract::SupportsTell<A>,
    C: Send + 'static,
{
    spawn_and_bind_sync_workflow_channel_with_opts::<A, C>(
        bus,
        actor,
        channel_name,
        capacity,
        ChannelMode::Eager,
        Default::default(),
    )
}

pub async fn spawn_and_bind_async_workflow_channel_strict<A, C>(
    bus: &SagaChoreographyBus,
    actor: A,
    channel_name: &str,
    capacity: usize,
) -> Result<
    (
        icanact_core::local_async::AsyncActorRef<A>,
        icanact_core::local_async::ActorHandle,
        Vec<FirehoseSubscription>,
    ),
    SagaBindError,
>
where
    A: icanact_core::local_async::AsyncActor
        + HasSagaParticipantSupport
        + HasAsyncSagaWorkflowParticipants
        + Send
        + 'static,
    <A as icanact_core::local_async::AsyncActor>::Channel:
        From<SagaParticipantChannel<C>> + Send + 'static,
    C: Send + 'static,
{
    spawn_and_bind_async_workflow_channel_with_opts::<A, C>(
        bus,
        actor,
        channel_name,
        capacity,
        ChannelMode::Eager,
        Default::default(),
    )
    .await
}

#[cfg(test)]
mod tests {
    use crate::{
        CompensationError, HasSagaWorkflowParticipants, SagaChoreographyBus, SagaChoreographyEvent,
        SagaContext, SagaId, SagaWorkflowParticipant, StepError, StepOutput,
        define_saga_workflow_contract,
    };
    use icanact_core::local_sync::{self, SyncActor};

    use super::{
        SagaParticipantChannel, bind_sync_workflow_participant_channel_lazy_strict,
        bind_sync_workflow_participant_channel_strict,
    };

    #[derive(Clone, Debug)]
    struct TestTell;

    impl icanact_core::TellAskTell for TestTell {}

    #[derive(Default)]
    struct BindingActor(std::sync::Arc<std::sync::atomic::AtomicUsize>);

    impl crate::AllowsSagaTellIngress for BindingActor {}

    struct DuplicateBindingActor;

    impl SyncActor for BindingActor {
        type Contract = local_sync::contract::TellAsk;
        type Tell = TestTell;
        type Ask = ();
        type Reply = ();
        type Channel = SagaParticipantChannel<()>;
        type PubSub = ();
        type Broadcast = ();

        fn handle_tell(&mut self, _msg: Self::Tell) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }

        fn handle_ask(&mut self, _msg: Self::Ask) -> Self::Reply {}

        fn handle_channel(&mut self, _channel_id: local_sync::ChannelId, _msg: Self::Channel) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl SyncActor for DuplicateBindingActor {
        type Contract = local_sync::contract::TellAsk;
        type Tell = TestTell;
        type Ask = ();
        type Reply = ();
        type Channel = SagaParticipantChannel<()>;
        type PubSub = ();
        type Broadcast = ();

        fn handle_tell(&mut self, _msg: Self::Tell) {}

        fn handle_ask(&mut self, _msg: Self::Ask) -> Self::Reply {}

        fn handle_channel(&mut self, _channel_id: local_sync::ChannelId, _msg: Self::Channel) {}
    }

    struct BindingWorkflow;
    struct DuplicateWorkflowOne;
    struct DuplicateWorkflowTwo;

    static BINDING_WORKFLOW: BindingWorkflow = BindingWorkflow;
    static DUPLICATE_WORKFLOW_ONE: DuplicateWorkflowOne = DuplicateWorkflowOne;
    static DUPLICATE_WORKFLOW_TWO: DuplicateWorkflowTwo = DuplicateWorkflowTwo;
    static BINDING_WORKFLOWS: [&'static dyn SagaWorkflowParticipant<BindingActor>; 1] =
        [&BINDING_WORKFLOW];
    static DUPLICATE_WORKFLOWS: [&'static dyn SagaWorkflowParticipant<DuplicateBindingActor>; 2] =
        [&DUPLICATE_WORKFLOW_ONE, &DUPLICATE_WORKFLOW_TWO];

    impl SagaWorkflowParticipant<BindingActor> for BindingWorkflow {
        fn step_name(&self) -> &'static str {
            "gate_step"
        }

        fn saga_types(&self) -> &[&'static str] {
            &["binding_test"]
        }

        fn execute_step(
            &self,
            _actor: &mut BindingActor,
            _context: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Completed {
                output: Vec::new(),
                compensation_data: Vec::new(),
            })
        }

        fn compensate_step(
            &self,
            _actor: &mut BindingActor,
            _context: &SagaContext,
            _compensation_data: &[u8],
        ) -> Result<crate::CompensationOutput, CompensationError> {
            Ok(crate::CompensationOutput::Completed)
        }
    }

    impl SagaWorkflowParticipant<DuplicateBindingActor> for DuplicateWorkflowOne {
        fn step_name(&self) -> &'static str {
            "dup_one"
        }

        fn saga_types(&self) -> &[&'static str] {
            &["binding_test"]
        }

        fn execute_step(
            &self,
            _actor: &mut DuplicateBindingActor,
            _context: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Completed {
                output: Vec::new(),
                compensation_data: Vec::new(),
            })
        }

        fn compensate_step(
            &self,
            _actor: &mut DuplicateBindingActor,
            _context: &SagaContext,
            _compensation_data: &[u8],
        ) -> Result<crate::CompensationOutput, CompensationError> {
            Ok(crate::CompensationOutput::Completed)
        }
    }

    impl SagaWorkflowParticipant<DuplicateBindingActor> for DuplicateWorkflowTwo {
        fn step_name(&self) -> &'static str {
            "dup_two"
        }

        fn saga_types(&self) -> &[&'static str] {
            &["binding_test"]
        }

        fn execute_step(
            &self,
            _actor: &mut DuplicateBindingActor,
            _context: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Completed {
                output: Vec::new(),
                compensation_data: Vec::new(),
            })
        }

        fn compensate_step(
            &self,
            _actor: &mut DuplicateBindingActor,
            _context: &SagaContext,
            _compensation_data: &[u8],
        ) -> Result<crate::CompensationOutput, CompensationError> {
            Ok(crate::CompensationOutput::Completed)
        }
    }

    impl HasSagaWorkflowParticipants for BindingActor {
        fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
            &BINDING_WORKFLOWS
        }
    }

    impl HasSagaWorkflowParticipants for DuplicateBindingActor {
        fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
            &DUPLICATE_WORKFLOWS
        }
    }

    define_saga_workflow_contract! {
        struct BindingWorkflowContract {
            saga_type: "binding_test",
            first_step: gate_step,
            failure_authority: any (),
            required_steps: [gate_step],
            overall_timeout_ms: 30_000,
            stalled_timeout_ms: 10_000,
            steps: {
                gate_step => {
                    participant: "binding-actor",
                    depends_on: on_start ()
                }
            }
        }
    }

    fn context(step_name: &str, saga_id: u64) -> SagaContext {
        let now = SagaContext::now_millis();
        SagaContext {
            saga_id: SagaId::new(saga_id),
            saga_type: "binding_test".into(),
            step_name: step_name.into(),
            correlation_id: saga_id,
            causation_id: saga_id,
            trace_id: saga_id,
            step_index: 0,
            attempt: 0,
            initiator_peer_id: [0; 32],
            saga_started_at_millis: now,
            event_timestamp_millis: now,
        }
    }

    #[test]
    fn workflow_binding_registers_live_step_routes() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<BindingWorkflowContract>()
            .expect("workflow contract registration should succeed");
        let _resolver = bus
            .attach_terminal_resolver_for_contract::<BindingWorkflowContract>("binding-resolver")
            .expect("terminal resolver should attach");
        let (actor_ref, handle) = local_sync::spawn(BindingActor::default());
        let subs = bind_sync_workflow_participant_channel_strict::<BindingActor, ()>(
            &bus, &actor_ref, "saga", 8,
        )
        .expect("non-strict workflow binding should succeed");

        let start_ctx = context("gate_step", 7001);
        let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
            context: start_ctx.clone(),
            payload: Vec::new(),
        });

        assert!(
            bus.take_terminal_outcome_for_run(&start_ctx).is_none(),
            "workflow bindings now supply live step routes"
        );

        for sub in subs {
            let _ = bus.unsubscribe(sub);
        }
        handle.shutdown();
    }

    #[test]
    fn strict_workflow_binding_registers_steps_and_saga_start_is_accepted() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<BindingWorkflowContract>()
            .expect("workflow contract registration should succeed");
        let _resolver = bus
            .attach_terminal_resolver_for_contract::<BindingWorkflowContract>("binding-resolver")
            .expect("terminal resolver should attach");
        let (actor_ref, handle) = local_sync::spawn(BindingActor::default());
        let subs = bind_sync_workflow_participant_channel_strict::<BindingActor, ()>(
            &bus, &actor_ref, "saga", 8,
        )
        .expect("strict workflow binding should succeed");

        let start_ctx = context("gate_step", 7002);
        let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
            context: start_ctx.clone(),
            payload: Vec::new(),
        });

        assert!(
            bus.take_terminal_outcome_for_run(&start_ctx).is_none(),
            "strict binding should avoid immediate unbound-step failure"
        );

        for sub in subs {
            let _ = bus.unsubscribe(sub);
        }
        handle.shutdown();
    }

    #[test]
    fn lazy_strict_workflow_binding_does_not_require_eager_channel_registration() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<BindingWorkflowContract>()
            .expect("workflow contract registration should succeed");
        let actor_ref = icanact_core::SyncActorRef::<BindingActor>::new_unset();

        let subs = bind_sync_workflow_participant_channel_lazy_strict::<BindingActor, ()>(
            &bus, &actor_ref, "saga", 8,
        )
        .expect("lazy strict workflow binding should not require the channel lane yet");

        assert_eq!(subs.len(), 1);

        for sub in subs {
            let _ = bus.unsubscribe(sub);
        }
    }

    #[test]
    fn lazy_channel_delivery_failure_is_reported_to_strict_publish() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<BindingWorkflowContract>()
            .expect("workflow contract registration should succeed");
        let _resolver = bus
            .attach_terminal_resolver_for_contract::<BindingWorkflowContract>("binding-resolver")
            .expect("terminal resolver should attach");
        let actor_ref = icanact_core::SyncActorRef::<BindingActor>::new_unset();
        let subs = bind_sync_workflow_participant_channel_lazy_strict::<BindingActor, ()>(
            &bus, &actor_ref, "saga", 1,
        )
        .expect("lazy strict workflow binding should not require channel lane yet");

        let err = bus
            .publish_strict(SagaChoreographyEvent::SagaStarted {
                context: context("gate_step", 7004),
                payload: Vec::new(),
            })
            .expect_err("unset lazy channel must not count as delivered");

        assert!(
            matches!(
                err,
                // The terminal resolver (needed for start admission) is the one
                // delivery; the unset lazy participant channel must not count.
                crate::SagaBusPublishError::RequiredPathDeliveryShortfall {
                    delivered: 1,
                    required_min_delivered: 2,
                    ..
                }
            ),
            "unexpected strict publish error: {err:?}"
        );
        for sub in subs {
            let _ = bus.unsubscribe(sub);
        }
    }

    #[test]
    fn strict_workflow_binding_rejects_duplicate_saga_type_registration() {
        let bus = SagaChoreographyBus::new();
        let (actor_ref, handle) = local_sync::spawn(DuplicateBindingActor);
        let err = bind_sync_workflow_participant_channel_strict::<DuplicateBindingActor, ()>(
            &bus, &actor_ref, "saga", 8,
        )
        .expect_err("duplicate workflow saga type must be rejected");
        assert!(
            err.to_string()
                .contains("duplicate workflow registration for saga_type"),
            "unexpected error: {err}"
        );
        handle.shutdown();
    }
    #[test]
    fn workflow_tell_and_channel_variants_report_truthful_delivery() {
        for variant in 0..3 {
            let bus = SagaChoreographyBus::new();
            bus.register_workflow_contract_provider::<BindingWorkflowContract>()
                .unwrap();
            let _resolver = bus
                .attach_terminal_resolver_for_contract::<BindingWorkflowContract>("receipts")
                .unwrap();
            let actor = BindingActor::default();
            let received = actor.0.clone();
            let (actor_ref, handle) = local_sync::spawn(actor);
            let subs = match variant {
                0 => super::bind_sync_workflow_participant_channel_strict::<_, ()>(
                    &bus, &actor_ref, "saga", 0,
                ),
                1 => super::bind_sync_workflow_participant_channel_lazy_strict::<_, ()>(
                    &bus, &actor_ref, "saga", 0,
                ),
                _ => super::bind_sync_workflow_participant_tell_strict(&bus, &actor_ref, |_| {
                    TestTell
                }),
            }
            .unwrap();
            let stats = bus
                .publish_strict(SagaChoreographyEvent::SagaStarted {
                    context: context("gate_step", 7100 + variant * 2),
                    payload: vec![],
                })
                .expect("live participant supplies required role receipt");
            assert_eq!(
                stats.delivered, 2,
                "participant + resolver; variant={variant}"
            );
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            while received.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                assert!(
                    std::time::Instant::now() < deadline,
                    "actor never received event; variant={variant}"
                );
                std::thread::yield_now();
            }
            handle.shutdown();
            let fail_ctx = context("gate_step", 7101 + variant * 2);
            let err = bus
                .publish_strict(SagaChoreographyEvent::SagaStarted {
                    context: fail_ctx.clone(),
                    payload: vec![],
                })
                .expect_err("stopped participant must return false");
            assert!(
                matches!(
                    err,
                    crate::SagaBusPublishError::RequiredPathDeliveryShortfall {
                        delivered: 1,
                        required_min_delivered: 2,
                        ..
                    }
                ),
                "variant={variant}: {err:?}"
            );
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            loop {
                if let Some(outcome) = bus.take_terminal_outcome_for_run(&fail_ctx) {
                    assert!(matches!(
                        outcome,
                        crate::SagaTerminalOutcome::Quarantined { .. }
                    ));
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "shortfall not quarantined"
                );
                std::thread::yield_now();
            }
            for sub in subs {
                bus.unsubscribe(sub);
            }
        }
    }

    #[test]
    fn eager_channel_registration_failure_is_immediate() {
        let bus = SagaChoreographyBus::new();
        let actor_ref = icanact_core::SyncActorRef::<BindingActor>::new_unset();
        assert!(
            super::bind_sync_participant_channel::<_, ()>(
                &bus,
                &actor_ref,
                &["binding_test"],
                "saga",
                0
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn async_tell_and_channel_bindings_report_delivery_after_shutdown() {
        use icanact_core::local_async::{self, AsyncActor, AsyncContext};
        struct Actor(std::sync::Arc<std::sync::atomic::AtomicUsize>);
        impl crate::AllowsSagaTellIngress for Actor {}
        impl AsyncActor for Actor {
            type Contract = local_async::contract::TellAsk;
            type Tell = TestTell;
            type Ask = ();
            type Reply = ();
            type Channel = SagaParticipantChannel<()>;
            type PubSub = ();
            type Broadcast = ();
            fn supports_channels() -> bool {
                true
            }
            async fn handle_tell(&mut self, _: TestTell, _: &mut AsyncContext) {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            async fn handle_ask(&mut self, _: ()) {}
            async fn handle_channel(&mut self, _: local_async::ChannelId, _: Self::Channel) {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
        for variant in 0..3 {
            let bus = SagaChoreographyBus::new();
            let received = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let (actor_ref, handle) = local_async::spawn(Actor(received.clone())).await;
            let subs = match variant {
                0 => super::bind_async_participant_channel::<_, ()>(
                    &bus,
                    &actor_ref,
                    &["binding_test"],
                    "saga",
                    0,
                ),
                1 => super::bind_async_participant_channel_lazy::<_, ()>(
                    &bus,
                    &actor_ref,
                    &["binding_test"],
                    "saga",
                    0,
                ),
                _ => {
                    super::bind_async_participant_tell(&bus, &actor_ref, &["binding_test"], |_| {
                        TestTell
                    })
                }
            }
            .unwrap();
            let event = SagaChoreographyEvent::SagaCompleted {
                context: context("gate_step", 7200 + variant),
            };
            assert_eq!(bus.publish_best_effort(event.clone()).delivered, 1);
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                while received.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("actor received event");
            handle.shutdown().await;
            assert_eq!(
                bus.publish_best_effort(event).delivered,
                0,
                "stopped actor; variant={variant}"
            );
            for sub in subs {
                bus.unsubscribe(sub);
            }
        }
    }

    #[test]
    fn lazy_channel_registration_retries_and_shares_sender() {
        let attempts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let registrations = attempts.clone();
        let forward = super::channel_forwarder(
            "retry",
            true,
            move || {
                (registrations.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0).then_some(())
            },
            |_, _| true,
        )
        .unwrap();
        let event = SagaChoreographyEvent::SagaCompleted {
            context: context("gate_step", 7300),
        };
        assert!(!forward(&event));
        assert!(forward(&event));
        assert!(forward(&event));
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[test]
    fn invalid_topic_returns_error_without_panicking() {
        struct BadTopicActor;
        struct BadTopicWorkflow;
        static BAD_TOPIC_WORKFLOW: BadTopicWorkflow = BadTopicWorkflow;
        static BAD_TOPIC_WORKFLOWS: [&'static dyn SagaWorkflowParticipant<BadTopicActor>; 1] =
            [&BAD_TOPIC_WORKFLOW];

        impl SagaWorkflowParticipant<BadTopicActor> for BadTopicWorkflow {
            fn step_name(&self) -> &'static str {
                "gate_step"
            }

            fn saga_types(&self) -> &[&'static str] {
                &["bad topic"]
            }

            fn execute_step(
                &self,
                _actor: &mut BadTopicActor,
                _context: &SagaContext,
                _input: &[u8],
            ) -> Result<StepOutput, StepError> {
                Ok(StepOutput::Completed {
                    output: Vec::new(),
                    compensation_data: Vec::new(),
                })
            }

            fn compensate_step(
                &self,
                _actor: &mut BadTopicActor,
                _context: &SagaContext,
                _compensation_data: &[u8],
            ) -> Result<crate::CompensationOutput, CompensationError> {
                Ok(crate::CompensationOutput::Completed)
            }
        }

        impl HasSagaWorkflowParticipants for BadTopicActor {
            fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
                &BAD_TOPIC_WORKFLOWS
            }
        }

        let bus = SagaChoreographyBus::new();
        let (actor_ref, handle) = local_sync::spawn(BindingActor::default());
        let err = super::bind_sync_participant_channel::<_, ()>(
            &bus,
            &actor_ref,
            &["binding_test", "bad topic"],
            "saga",
            4,
        )
        .expect_err("invalid topic must return Err without panicking");
        assert!(matches!(
            err,
            super::SagaBindError::BusSetup(crate::bus::SagaBusSetupError::InvalidTopic(_))
        ));

        let err = super::checked_workflow_saga_types::<BadTopicActor>()
            .expect_err("invalid workflow saga_type must return Err");
        assert!(matches!(
            err,
            super::SagaBindError::BusSetup(crate::bus::SagaBusSetupError::InvalidTopic(_))
        ));

        let err = super::subscribe_saga_types(&bus, &["binding_test", "bad topic"], |_| true)
            .expect_err("subscribe_saga_types must return Err on invalid topic");
        assert!(matches!(
            err,
            super::SagaBindError::BusSetup(crate::bus::SagaBusSetupError::InvalidTopic(_))
        ));
        assert_eq!(
            bus.publish_best_effort(SagaChoreographyEvent::SagaCompleted {
                context: context("gate_step", 7400),
            })
            .attempted,
            0,
            "earlier valid subscription must be unsubscribed on error"
        );
        handle.shutdown();
    }

    #[tokio::test]
    async fn async_workflow_strict_bindings_and_spawn_helper() {
        use crate::traits::{AsyncSagaWorkflowParticipant, HasAsyncSagaWorkflowParticipants};
        use crate::{
            HasSagaParticipantSupport, InMemoryParticipantStore, SagaBoxFuture,
            SagaParticipantSupport,
        };
        use icanact_core::local_async::{self, AsyncActor, AsyncContext};

        struct AsyncWfActor {
            saga: SagaParticipantSupport<InMemoryParticipantStore>,
            received: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        }
        impl AsyncWfActor {
            fn new() -> Self {
                Self {
                    saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
                    received: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                }
            }
        }
        impl crate::AllowsSagaTellIngress for AsyncWfActor {}
        impl HasSagaParticipantSupport for AsyncWfActor {
            type Store = InMemoryParticipantStore;
            fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
                &self.saga
            }
            fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
                &mut self.saga
            }
        }
        impl AsyncActor for AsyncWfActor {
            type Contract = local_async::contract::TellAsk;
            type Tell = TestTell;
            type Ask = ();
            type Reply = ();
            type Channel = SagaParticipantChannel<()>;
            type PubSub = ();
            type Broadcast = ();
            fn supports_channels() -> bool {
                true
            }
            async fn handle_tell(&mut self, _: TestTell, _: &mut AsyncContext) {
                self.received
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            async fn handle_ask(&mut self, _: ()) {}
            async fn handle_channel(&mut self, _: local_async::ChannelId, _: Self::Channel) {
                self.received
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }

        struct AsyncWf;
        static ASYNC_WF: AsyncWf = AsyncWf;
        static ASYNC_WFS: [&'static dyn AsyncSagaWorkflowParticipant<AsyncWfActor>; 1] =
            [&ASYNC_WF];
        impl AsyncSagaWorkflowParticipant<AsyncWfActor> for AsyncWf {
            fn step_name(&self) -> &'static str {
                "gate_step"
            }
            fn saga_types(&self) -> &[&'static str] {
                &["binding_test"]
            }
            fn execute_step<'a>(
                &'a self,
                _actor: &'a mut AsyncWfActor,
                _context: &'a SagaContext,
                _input: &'a [u8],
            ) -> SagaBoxFuture<'a, Result<StepOutput, StepError>> {
                Box::pin(async {
                    Ok(StepOutput::Completed {
                        output: Vec::new(),
                        compensation_data: Vec::new(),
                    })
                })
            }
            fn compensate_step<'a>(
                &'a self,
                _actor: &'a mut AsyncWfActor,
                _context: &'a SagaContext,
                _compensation_data: &'a [u8],
            ) -> SagaBoxFuture<'a, Result<crate::CompensationOutput, CompensationError>>
            {
                Box::pin(async { Ok(crate::CompensationOutput::Completed) })
            }
        }
        impl HasAsyncSagaWorkflowParticipants for AsyncWfActor {
            fn async_saga_workflows() -> &'static [&'static dyn AsyncSagaWorkflowParticipant<Self>]
            {
                &ASYNC_WFS
            }
        }

        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<BindingWorkflowContract>()
            .unwrap();
        let actor = AsyncWfActor::new();
        let received = actor.received.clone();
        let (_actor_ref, handle, subs) = super::spawn_and_bind_async_workflow_channel_strict::<
            AsyncWfActor,
            (),
        >(&bus, actor, "saga", 8)
        .await
        .expect("spawn_and_bind_async_workflow_channel_strict should succeed");
        assert_eq!(subs.len(), 1);
        let event = SagaChoreographyEvent::SagaCompleted {
            context: context("gate_step", 7401),
        };
        assert_eq!(bus.publish_best_effort(event).delivered, 1);
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while received.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("async workflow actor received event");
        for sub in subs {
            bus.unsubscribe(sub);
        }
        handle.shutdown().await;
    }

    #[test]
    fn spawn_and_bind_sync_workflow_channel_strict_works() {
        use crate::{HasSagaParticipantSupport, InMemoryParticipantStore, SagaParticipantSupport};

        struct SyncWfActor {
            saga: SagaParticipantSupport<InMemoryParticipantStore>,
            received: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        }
        impl SyncWfActor {
            fn new() -> Self {
                Self {
                    saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
                    received: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                }
            }
        }
        impl HasSagaParticipantSupport for SyncWfActor {
            type Store = InMemoryParticipantStore;
            fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
                &self.saga
            }
            fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
                &mut self.saga
            }
        }
        impl SyncActor for SyncWfActor {
            type Contract = local_sync::contract::TellAsk;
            type Tell = TestTell;
            type Ask = ();
            type Reply = ();
            type Channel = SagaParticipantChannel<()>;
            type PubSub = ();
            type Broadcast = ();
            fn handle_tell(&mut self, _msg: Self::Tell) {}
            fn handle_ask(&mut self, _msg: Self::Ask) -> Self::Reply {}
            fn handle_channel(&mut self, _channel_id: local_sync::ChannelId, _msg: Self::Channel) {
                self.received
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
        struct SyncWf;
        static SYNC_WF: SyncWf = SyncWf;
        static SYNC_WFS: [&'static dyn SagaWorkflowParticipant<SyncWfActor>; 1] = [&SYNC_WF];
        impl SagaWorkflowParticipant<SyncWfActor> for SyncWf {
            fn step_name(&self) -> &'static str {
                "gate_step"
            }
            fn saga_types(&self) -> &[&'static str] {
                &["binding_test"]
            }
            fn execute_step(
                &self,
                _actor: &mut SyncWfActor,
                _context: &SagaContext,
                _input: &[u8],
            ) -> Result<StepOutput, StepError> {
                Ok(StepOutput::Completed {
                    output: Vec::new(),
                    compensation_data: Vec::new(),
                })
            }
            fn compensate_step(
                &self,
                _actor: &mut SyncWfActor,
                _context: &SagaContext,
                _compensation_data: &[u8],
            ) -> Result<crate::CompensationOutput, CompensationError> {
                Ok(crate::CompensationOutput::Completed)
            }
        }
        impl HasSagaWorkflowParticipants for SyncWfActor {
            fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
                &SYNC_WFS
            }
        }

        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<BindingWorkflowContract>()
            .unwrap();
        let actor = SyncWfActor::new();
        let received = actor.received.clone();
        let (_actor_ref, handle, subs) = super::spawn_and_bind_sync_workflow_channel_strict::<
            SyncWfActor,
            (),
        >(&bus, actor, "saga", 8)
        .expect("spawn_and_bind_sync_workflow_channel_strict should succeed");
        assert_eq!(subs.len(), 1);
        assert_eq!(
            bus.publish_best_effort(SagaChoreographyEvent::SagaCompleted {
                context: context("gate_step", 7402),
            })
            .delivered,
            1
        );
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while received.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "sync workflow actor never received event"
            );
            std::thread::yield_now();
        }
        for sub in subs {
            bus.unsubscribe(sub);
        }
        handle.shutdown();
    }

    #[test]
    fn workflow_binding_rejects_depends_on_mismatch_in_both_orders() {
        use crate::DependencySpec;

        struct MismatchedActor;
        struct MismatchedWorkflow;
        static MISMATCHED_WF: MismatchedWorkflow = MismatchedWorkflow;
        static MISMATCHED_WFS: [&'static dyn SagaWorkflowParticipant<MismatchedActor>; 1] =
            [&MISMATCHED_WF];

        impl SyncActor for MismatchedActor {
            type Contract = local_sync::contract::TellAsk;
            type Tell = TestTell;
            type Ask = ();
            type Reply = ();
            type Channel = SagaParticipantChannel<()>;
            type PubSub = ();
            type Broadcast = ();
            fn handle_tell(&mut self, _msg: Self::Tell) {}
            fn handle_ask(&mut self, _msg: Self::Ask) -> Self::Reply {}
            fn handle_channel(&mut self, _channel_id: local_sync::ChannelId, _msg: Self::Channel) {}
        }

        impl SagaWorkflowParticipant<MismatchedActor> for MismatchedWorkflow {
            fn step_name(&self) -> &'static str {
                "gate_step"
            }
            fn saga_types(&self) -> &[&'static str] {
                &["binding_test"]
            }
            fn depends_on(&self) -> DependencySpec {
                DependencySpec::After("nonexistent_upstream")
            }
            fn execute_step(
                &self,
                _actor: &mut MismatchedActor,
                _context: &SagaContext,
                _input: &[u8],
            ) -> Result<StepOutput, StepError> {
                Ok(StepOutput::Completed {
                    output: Vec::new(),
                    compensation_data: Vec::new(),
                })
            }
            fn compensate_step(
                &self,
                _actor: &mut MismatchedActor,
                _context: &SagaContext,
                _compensation_data: &[u8],
            ) -> Result<crate::CompensationOutput, CompensationError> {
                Ok(crate::CompensationOutput::Completed)
            }
        }

        impl HasSagaWorkflowParticipants for MismatchedActor {
            fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
                &MISMATCHED_WFS
            }
        }

        // Order 1: contract registered before binding.
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<BindingWorkflowContract>()
            .unwrap();
        let (actor_ref, handle) = local_sync::spawn(MismatchedActor);
        let err = bind_sync_workflow_participant_channel_strict::<MismatchedActor, ()>(
            &bus, &actor_ref, "saga", 4,
        )
        .expect_err("contract-first bind must reject depends_on mismatch");
        assert!(matches!(
            err,
            super::SagaBindError::BusSetup(
                crate::bus::SagaBusSetupError::StepDependencyMismatch { .. }
            )
        ));
        handle.shutdown();

        // Order 2: binding registered before contract.
        let bus = SagaChoreographyBus::new();
        let (actor_ref, handle) = local_sync::spawn(MismatchedActor);
        let subs = bind_sync_workflow_participant_channel_strict::<MismatchedActor, ()>(
            &bus, &actor_ref, "saga", 4,
        )
        .expect("bind before contract registers dependency spec");
        let err = bus
            .register_workflow_contract_provider::<BindingWorkflowContract>()
            .expect_err("bind-first contract registration must reject depends_on mismatch");
        assert!(matches!(
            err,
            crate::bus::SagaBusSetupError::StepDependencyMismatch { .. }
        ));
        for sub in subs {
            bus.unsubscribe(sub);
        }
        handle.shutdown();
    }

    #[test]
    fn spawn_and_bind_sync_participant_channel_attaches_bus() {
        use crate::{HasSagaParticipantSupport, InMemoryParticipantStore, SagaParticipantSupport};

        struct ParticipantActor {
            saga: SagaParticipantSupport<InMemoryParticipantStore>,
        }
        impl HasSagaParticipantSupport for ParticipantActor {
            type Store = InMemoryParticipantStore;
            fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
                &self.saga
            }
            fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
                &mut self.saga
            }
        }
        impl SyncActor for ParticipantActor {
            type Contract = local_sync::contract::TellAsk;
            type Tell = TestTell;
            type Ask = bool;
            type Reply = bool;
            type Channel = SagaParticipantChannel<()>;
            type PubSub = ();
            type Broadcast = ();
            fn handle_tell(&mut self, _msg: Self::Tell) {}
            fn handle_ask(&mut self, _msg: Self::Ask) -> Self::Reply {
                self.saga.bus().is_some()
            }
            fn handle_channel(&mut self, _channel_id: local_sync::ChannelId, _msg: Self::Channel) {}
        }

        let bus = SagaChoreographyBus::new();
        let actor = ParticipantActor {
            saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        };
        let (actor_ref, handle, subs) = super::spawn_and_bind_sync_participant_channel::<
            ParticipantActor,
            (),
        >(
            &bus,
            actor,
            &["binding_test"],
            "saga",
            4,
            super::ChannelMode::Eager,
        )
        .expect("spawn_and_bind_sync_participant_channel should succeed");
        assert!(actor_ref.ask(true).expect("bus should be attached"));
        assert_eq!(subs.len(), 1);
        for sub in subs {
            bus.unsubscribe(sub);
        }
        handle.shutdown();
    }

    #[tokio::test]
    async fn spawn_and_bind_async_participant_channel_attaches_bus() {
        use crate::{HasSagaParticipantSupport, InMemoryParticipantStore, SagaParticipantSupport};
        use icanact_core::local_async::{self, AsyncActor, AsyncContext};

        struct AsyncParticipantActor {
            saga: SagaParticipantSupport<InMemoryParticipantStore>,
        }
        impl HasSagaParticipantSupport for AsyncParticipantActor {
            type Store = InMemoryParticipantStore;
            fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
                &self.saga
            }
            fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
                &mut self.saga
            }
        }
        impl AsyncActor for AsyncParticipantActor {
            type Contract = local_async::contract::TellAsk;
            type Tell = TestTell;
            type Ask = bool;
            type Reply = bool;
            type Channel = SagaParticipantChannel<()>;
            type PubSub = ();
            type Broadcast = ();
            fn supports_channels() -> bool {
                true
            }
            async fn handle_tell(&mut self, _: TestTell, _: &mut AsyncContext) {}
            async fn handle_ask(&mut self, _: bool) -> bool {
                self.saga.bus().is_some()
            }
            async fn handle_channel(&mut self, _: local_async::ChannelId, _: Self::Channel) {}
        }

        let bus = SagaChoreographyBus::new();
        let actor = AsyncParticipantActor {
            saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        };
        let (actor_ref, handle, subs) = super::spawn_and_bind_async_participant_channel::<
            AsyncParticipantActor,
            (),
        >(
            &bus,
            actor,
            &["binding_test"],
            "saga",
            4,
            super::ChannelMode::Eager,
        )
        .await
        .expect("spawn_and_bind_async_participant_channel should succeed");
        assert!(actor_ref.ask(true).await.expect("bus should be attached"));
        assert_eq!(subs.len(), 1);
        for sub in subs {
            bus.unsubscribe(sub);
        }
        handle.shutdown().await;
    }
}
