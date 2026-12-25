//! Fluent saga participant spawning and binding builders.

use icanact_core::local::FirehoseSubscription;
use icanact_core::local_async::{self, AsyncActor, AsyncActorRef};
use icanact_core::local_sync::{self, SyncActor, SyncActorRef};
use std::marker::PhantomData;
use std::sync::{Arc, Mutex, RwLock};

use crate::bus::SagaBusSetupError;
use crate::traits::HasAsyncSagaWorkflowParticipants;
use crate::{
    AllowsSagaTellIngress, AsyncSagaParticipant, DependencySpec, HasSagaParticipantSupport,
    HasSagaWorkflowParticipants, SagaChoreographyBus, SagaChoreographyEvent, SagaParticipant,
};

/// Spawned sync actor reference and lifecycle handle returned by [`SagaChoreographyBus::spawn_sync`].
pub type SyncActorHandle<A> = (SyncActorRef<A>, local_sync::ActorHandle);

/// Spawned async actor reference and lifecycle handle returned by [`SagaChoreographyBus::spawn_async`].
pub type AsyncActorHandle<A> = (AsyncActorRef<A>, local_async::ActorHandle);

/// Unconfigured delivery marker for [`SpawnBuilder`] and [`BindBuilder`].
pub struct Unconfigured;

/// Channel delivery configuration for [`SpawnBuilder`] and [`BindBuilder`].
pub struct ChannelDelivery<'a, C> {
    channel_name: &'a str,
    capacity: usize,
    mode: ChannelMode,
    _channel: PhantomData<C>,
}

/// Tell delivery configuration for [`SpawnBuilder`] and [`BindBuilder`].
pub struct TellDelivery<F> {
    map_event: F,
}

/// Generic fluent builder for attaching a bus, spawning an actor, and binding its saga routes.
#[must_use = "SpawnBuilder does nothing until bind_workflow or bind_participant is called"]
pub struct SpawnBuilder<'a, A, Opts, D = Unconfigured> {
    bus: &'a SagaChoreographyBus,
    actor: A,
    opts: Opts,
    delivery: D,
}

/// Generic fluent builder for binding saga routes onto a pre-spawned actor reference.
#[must_use = "BindBuilder does nothing until bind_workflow, bind_participant, or bind_observer is called"]
pub struct BindBuilder<'a, R, D = Unconfigured> {
    bus: &'a SagaChoreographyBus,
    actor_ref: &'a R,
    delivery: D,
}

/// Builder returned by [`SagaChoreographyBus::spawn_sync`].
pub type SyncSpawnBuilder<'a, A> = SpawnBuilder<'a, A, local_sync::SpawnOpts>;

/// Channel-configured builder for spawning and binding a sync actor.
pub type SyncChannelSpawnBuilder<'a, A, C> =
    SpawnBuilder<'a, A, local_sync::SpawnOpts, ChannelDelivery<'a, C>>;

/// Tell-configured builder for spawning and binding a sync actor.
pub type SyncTellSpawnBuilder<'a, A, F> =
    SpawnBuilder<'a, A, local_sync::SpawnOpts, TellDelivery<F>>;

/// Builder returned by [`SagaChoreographyBus::spawn_async`].
pub type AsyncSpawnBuilder<'a, A> = SpawnBuilder<'a, A, local_async::SpawnOpts>;

/// Channel-configured builder for spawning and binding an async actor.
pub type AsyncChannelSpawnBuilder<'a, A, C> =
    SpawnBuilder<'a, A, local_async::SpawnOpts, ChannelDelivery<'a, C>>;

/// Tell-configured builder for spawning and binding an async actor.
pub type AsyncTellSpawnBuilder<'a, A, F> =
    SpawnBuilder<'a, A, local_async::SpawnOpts, TellDelivery<F>>;

/// Builder returned by [`SagaChoreographyBus::bind_sync`].
pub type SyncBindBuilder<'a, A> = BindBuilder<'a, SyncActorRef<A>>;

/// Channel-configured builder for binding a pre-spawned sync actor ref.
pub type SyncChannelBindBuilder<'a, A, C> =
    BindBuilder<'a, SyncActorRef<A>, ChannelDelivery<'a, C>>;

/// Tell-configured builder for binding a pre-spawned sync actor ref.
pub type SyncTellBindBuilder<'a, A, F> = BindBuilder<'a, SyncActorRef<A>, TellDelivery<F>>;

/// Builder returned by [`SagaChoreographyBus::bind_async`].
pub type AsyncBindBuilder<'a, A> = BindBuilder<'a, AsyncActorRef<A>>;

/// Channel-configured builder for binding a pre-spawned async actor ref.
pub type AsyncChannelBindBuilder<'a, A, C> =
    BindBuilder<'a, AsyncActorRef<A>, ChannelDelivery<'a, C>>;

/// Tell-configured builder for binding a pre-spawned async actor ref.
pub type AsyncTellBindBuilder<'a, A, F> = BindBuilder<'a, AsyncActorRef<A>, TellDelivery<F>>;

/// Channel registration mode for saga participant bindings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChannelMode {
    /// Register the actor channel during binding and fail immediately on error.
    Eager,
    /// Defer actor channel registration until the first delivered event.
    Lazy,
}

impl ChannelMode {
    fn is_lazy(self) -> bool {
        matches!(self, Self::Lazy)
    }
}

/// Typed error returned when binding or spawning saga participant routes fails.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SagaBindError {
    /// Channel capacity must be greater than zero.
    #[error("saga channel capacity must be greater than zero")]
    InvalidChannelCapacity,
    /// Eager registration of the actor's saga channel failed.
    #[error("failed to register saga channel `{channel_name}`")]
    ChannelRegistrationFailed {
        /// Name of the channel that failed to register.
        channel_name: Box<str>,
    },
    /// An actor declared the same `saga_type` in multiple workflow participants.
    #[error(
        "duplicate workflow registration for saga_type `{saga_type}` on actor type `{actor_type}`"
    )]
    DuplicateWorkflowSagaType {
        /// Duplicated saga type name.
        saga_type: Box<str>,
        /// Rust type name of the offending actor.
        actor_type: &'static str,
    },
    /// Another live `SagaParticipantSupport` already holds the durable namespace lease.
    #[error(
        "duplicate live participant store namespace `{namespace}` in env `{env_id}`"
    )]
    DuplicateParticipantNamespace {
        /// Environment identifier owning the durable store.
        env_id: Box<str>,
        /// Durable participant namespace / key.
        namespace: Box<str>,
    },
    /// Underlying bus validation or subscription setup failed.
    #[error("{0}")]
    BusSetup(#[from] SagaBusSetupError),
}

fn lock_or_recover<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn read_or_recover<T>(rwlock: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    rwlock
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn write_or_recover<T>(rwlock: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    rwlock
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChannelSendOutcome {
    Delivered,
    Full,
    Closed,
}

fn log_forward_failure(channel_name: &str, event: &SagaChoreographyEvent, reason: &str) {
    let context = event.context();
    tracing::error!(
        target: "core::saga",
        event = "saga_participant_forward_failed",
        saga_type = context.saga_type.as_ref(),
        saga_id = context.saga_id.get(),
        step = context.step_name.as_ref(),
        channel_name = %channel_name,
        reason
    );
}

/// Channel message wrapper carrying either a saga event or business payload.
#[derive(Clone, Debug)]
// Keep the public channel shape direct so actor channel conversions stay simple.
#[allow(clippy::large_enum_variant)]
pub enum SagaParticipantChannel<C> {
    /// Saga choreography event forwarded from the bus.
    Saga(SagaChoreographyEvent),
    /// Ordinary business message for the actor.
    Business(C),
}

impl<C> From<C> for SagaParticipantChannel<C> {
    fn from(value: C) -> Self {
        Self::Business(value)
    }
}

fn validate_channel_capacity(capacity: usize) -> Result<usize, SagaBindError> {
    if capacity == 0 {
        return Err(SagaBindError::InvalidChannelCapacity);
    }
    Ok(capacity)
}

// `Sync` senders (e.g. `local_async::ChannelSender`) use a `RwLock<Option<S>>`:
// steady-state sends take only a shared `read()` lock (zero mutex bottleneck),
// upgrading to `write()` only on lazy initialization or when a supervised actor
// restart closes the previous channel lane and requires re-registration.
fn channel_forwarder<S, R, D>(
    channel_name: &str,
    lazy: bool,
    mut register: R,
    deliver: D,
) -> Result<
    impl Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static + use<S, R, D>,
    SagaBindError,
>
where
    S: Send + Sync + 'static,
    R: FnMut() -> Option<S> + Send + 'static,
    D: Fn(&S, SagaChoreographyEvent) -> ChannelSendOutcome + Send + Sync + 'static,
{
    let initial = if lazy {
        None
    } else {
        Some(
            register().ok_or_else(|| SagaBindError::ChannelRegistrationFailed {
                channel_name: channel_name.into(),
            })?,
        )
    };
    let slot = RwLock::new(initial);
    let registrar = Mutex::new(register);
    let channel_name: Box<str> = channel_name.into();
    Ok(move |event: &SagaChoreographyEvent| {
        let cloned = event.clone();
        // Fast path: concurrent shared read.
        let outcome = {
            let guard = read_or_recover(&slot);
            guard.as_ref().map(|sender| deliver(sender, cloned.clone()))
        };
        match outcome {
            Some(ChannelSendOutcome::Delivered) => return true,
            Some(ChannelSendOutcome::Full) => {
                log_forward_failure(&channel_name, event, "channel_full");
                return false;
            }
            Some(ChannelSendOutcome::Closed) | None => {}
        }

        // Slow path: lazy init or supervised restart closed the previous sender.
        let mut reg = lock_or_recover(&registrar);
        let Some(fresh) = reg() else {
            let reason = if matches!(outcome, Some(ChannelSendOutcome::Closed)) {
                "channel_closed"
            } else {
                "registration_failed"
            };
            log_forward_failure(&channel_name, event, reason);
            return false;
        };
        let retry = deliver(&fresh, cloned);
        *write_or_recover(&slot) = Some(fresh);
        drop(reg);
        match retry {
            ChannelSendOutcome::Delivered => true,
            ChannelSendOutcome::Full => {
                log_forward_failure(&channel_name, event, "channel_full");
                false
            }
            ChannelSendOutcome::Closed => {
                log_forward_failure(&channel_name, event, "channel_closed");
                false
            }
        }
    })
}

// `local_sync::ChannelSender` wraps an SPSC `UnsafeCell` producer (`Send + !Sync`),
// so calls to `try_send_classified` must be serialized by a mutex. On `Closed`,
// re-register once so supervised actor restarts reconnect seamlessly.
fn channel_forwarder_mutex<S, R, D>(
    channel_name: &str,
    lazy: bool,
    mut register: R,
    deliver: D,
) -> Result<
    impl Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static + use<S, R, D>,
    SagaBindError,
>
where
    S: Send + 'static,
    R: FnMut() -> Option<S> + Send + 'static,
    D: Fn(&S, SagaChoreographyEvent) -> ChannelSendOutcome + Send + Sync + 'static,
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
    let channel_name: Box<str> = channel_name.into();
    Ok(move |event: &SagaChoreographyEvent| {
        let cloned = event.clone();
        let mut state = lock_or_recover(&state);
        if state.0.is_none() {
            state.0 = (state.1)();
        }
        let outcome = match state.0.as_ref() {
            Some(sender) => deliver(sender, cloned.clone()),
            None => {
                drop(state);
                log_forward_failure(&channel_name, event, "registration_failed");
                return false;
            }
        };
        match outcome {
            ChannelSendOutcome::Delivered => true,
            ChannelSendOutcome::Full => {
                drop(state);
                log_forward_failure(&channel_name, event, "channel_full");
                false
            }
            ChannelSendOutcome::Closed => {
                state.0 = None;
                let Some(fresh) = (state.1)() else {
                    drop(state);
                    log_forward_failure(&channel_name, event, "channel_closed");
                    return false;
                };
                let retry = deliver(&fresh, cloned);
                state.0 = Some(fresh);
                drop(state);
                match retry {
                    ChannelSendOutcome::Delivered => true,
                    ChannelSendOutcome::Full => {
                        log_forward_failure(&channel_name, event, "channel_full");
                        false
                    }
                    ChannelSendOutcome::Closed => {
                        log_forward_failure(&channel_name, event, "channel_closed");
                        false
                    }
                }
            }
        }
    })
}

fn sync_channel_forwarder<A, C>(
    actor_ref: &SyncActorRef<A>,
    delivery: &ChannelDelivery<'_, C>,
) -> Result<
    impl Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static + use<A, C>,
    SagaBindError,
>
where
    A: SyncActor + Send + 'static,
    A::Contract: local_sync::contract::SupportsTell<A>,
    A::Channel: From<SagaParticipantChannel<C>> + Send + 'static,
    C: Send + 'static,
{
    let capacity = validate_channel_capacity(delivery.capacity)?;
    let actor_ref = actor_ref.clone();
    let name = delivery.channel_name.to_string();
    channel_forwarder_mutex(
        delivery.channel_name,
        delivery.mode.is_lazy(),
        move || actor_ref.add_channel(name.clone(), capacity),
        |sender, event| {
            match sender.try_send_classified(SagaParticipantChannel::<C>::Saga(event).into()) {
                Ok(()) => ChannelSendOutcome::Delivered,
                Err(local_sync::ChannelTrySendError::Full(_)) => ChannelSendOutcome::Full,
                Err(local_sync::ChannelTrySendError::Closed(_)) => ChannelSendOutcome::Closed,
            }
        },
    )
}

fn async_channel_forwarder<A, C>(
    actor_ref: &AsyncActorRef<A>,
    delivery: &ChannelDelivery<'_, C>,
) -> Result<
    impl Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static + use<A, C>,
    SagaBindError,
>
where
    A: AsyncActor + Send + 'static,
    A::Channel: From<SagaParticipantChannel<C>> + Send + 'static,
    C: Send + 'static,
{
    let capacity = validate_channel_capacity(delivery.capacity)?;
    let actor_ref = actor_ref.clone();
    let name = delivery.channel_name.to_string();
    channel_forwarder(
        delivery.channel_name,
        delivery.mode.is_lazy(),
        move || actor_ref.add_channel(name.clone(), capacity),
        |sender, event| match sender.try_send(SagaParticipantChannel::<C>::Saga(event).into()) {
            Ok(()) => ChannelSendOutcome::Delivered,
            Err(local_async::TryTellError::Full(_)) => ChannelSendOutcome::Full,
            Err(local_async::TryTellError::Closed(_)) => ChannelSendOutcome::Closed,
        },
    )
}

fn sync_tell_forwarder<A, F>(
    actor_ref: &SyncActorRef<A>,
    map_event: F,
) -> impl Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static + use<A, F>
where
    A: SyncActor + AllowsSagaTellIngress + Send + 'static,
    A::Contract: local_sync::contract::SupportsTell<A>,
    F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
{
    let actor_ref = actor_ref.clone();
    move |event: &SagaChoreographyEvent| {
        let delivered = actor_ref.try_tell(map_event(event.clone())).is_ok();
        if !delivered {
            log_forward_failure("tell", event, "tell_rejected");
        }
        delivered
    }
}

fn async_tell_forwarder<A, F>(
    actor_ref: &AsyncActorRef<A>,
    map_event: F,
) -> impl Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static + use<A, F>
where
    A: AsyncActor + AllowsSagaTellIngress + Send + 'static,
    A::Contract: local_async::contract::SupportsTell<A>,
    F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
{
    let actor_ref = actor_ref.clone();
    move |event: &SagaChoreographyEvent| {
        let delivered = actor_ref.try_tell(map_event(event.clone())).is_ok();
        if !delivered {
            log_forward_failure("tell", event, "tell_rejected");
        }
        delivered
    }
}

fn empty_step_name_error() -> SagaBindError {
    SagaBindError::BusSetup(SagaBusSetupError::InvalidTopic(
        "step_name must be non-empty".into(),
    ))
}

fn validate_topic(saga_type: &str) -> Result<(), SagaBindError> {
    crate::workflow_contract::validate_saga_topic(saga_type)
        .map_err(|reason| SagaBindError::BusSetup(SagaBusSetupError::InvalidTopic(reason.into())))
}

fn validate_saga_types(saga_types: &[&str]) -> Result<(), SagaBindError> {
    for saga_type in saga_types {
        validate_topic(saga_type)?;
    }
    Ok(())
}

pub(crate) fn checked_unique_saga_types<A>(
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
    saga_types: &[&str],
    forward: F,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    F: Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static,
{
    let forward = Arc::new(forward);
    let mut unique: Vec<&str> = Vec::with_capacity(saga_types.len());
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
    step_name: Box<str>,
    participant_id: Box<str>,
    depends_on: DependencySpec,
}

fn validate_routes(
    bus: &SagaChoreographyBus,
    routes: &[WorkflowRoute],
) -> Result<(), SagaBindError> {
    for route in routes {
        if route.step_name.is_empty() {
            return Err(empty_step_name_error());
        }
        bus.validate_workflow_route(
            route.saga_type,
            &route.step_name,
            Some(&route.participant_id),
            Some(route.depends_on),
        )?;
    }
    Ok(())
}

fn subscribe_routes<F>(
    bus: &SagaChoreographyBus,
    routes: Vec<WorkflowRoute>,
    forward: F,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    F: Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static,
{
    let forward = Arc::new(forward);
    subscribe_with_rollback(bus, routes, |route| {
        if route.step_name.is_empty() {
            return Err(SagaBusSetupError::InvalidTopic(
                "step_name must be non-empty".into(),
            ));
        }
        let forward = Arc::clone(&forward);
        bus.subscribe_workflow_step_with_contract_fn(
            route.saga_type,
            &route.step_name,
            Some(&route.participant_id),
            Some(route.depends_on),
            move |event| forward(event),
        )
    })
}

fn collect_workflow_routes(
    step_name: &'static str,
    participant_id: Box<str>,
    depends_on: DependencySpec,
    saga_types: &[&'static str],
) -> Vec<WorkflowRoute> {
    let step_name: Box<str> = step_name.into();
    saga_types
        .iter()
        .map(|saga_type| WorkflowRoute {
            saga_type,
            step_name: step_name.clone(),
            participant_id: participant_id.clone(),
            depends_on,
        })
        .collect()
}

fn sync_workflow_routes<A: HasSagaWorkflowParticipants>() -> Vec<WorkflowRoute> {
    A::saga_workflows()
        .iter()
        .flat_map(|w| {
            collect_workflow_routes(
                w.step_name(),
                w.participant_id_owned(),
                w.depends_on(),
                w.saga_types(),
            )
        })
        .collect()
}

fn async_workflow_routes<A: HasAsyncSagaWorkflowParticipants>() -> Vec<WorkflowRoute> {
    A::async_saga_workflows()
        .iter()
        .flat_map(|w| {
            collect_workflow_routes(
                w.step_name(),
                w.participant_id_owned(),
                w.depends_on(),
                w.saga_types(),
            )
        })
        .collect()
}

fn participant_routes(
    saga_types: &[&'static str],
    step_name: &str,
    participant_id: Box<str>,
    depends_on: DependencySpec,
) -> Vec<WorkflowRoute> {
    let mut unique: Vec<&'static str> = Vec::with_capacity(saga_types.len());
    for saga_type in saga_types {
        if !unique.contains(saga_type) {
            unique.push(*saga_type);
        }
    }
    let step_name: Box<str> = step_name.into();
    unique
        .into_iter()
        .map(|saga_type| WorkflowRoute {
            saga_type,
            step_name: step_name.clone(),
            participant_id: participant_id.clone(),
            depends_on,
        })
        .collect()
}

fn spawn_sync_and_subscribe<A, F>(
    bus: &SagaChoreographyBus,
    mut actor: A,
    opts: local_sync::SpawnOpts,
    routes: Vec<WorkflowRoute>,
    make_forwarder: impl FnOnce(&SyncActorRef<A>) -> Result<F, SagaBindError>,
) -> Result<(SyncActorHandle<A>, Vec<FirehoseSubscription>), SagaBindError>
where
    A: SyncActor + HasSagaParticipantSupport + Send + 'static,
    F: Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static,
{
    validate_routes(bus, &routes)?;
    actor.saga_support_mut().try_attach_bus(bus.clone())?;
    let (actor_ref, handle) = local_sync::spawn_with_opts(actor, opts);
    let result = make_forwarder(&actor_ref).and_then(|fwd| subscribe_routes(bus, routes, fwd));
    match result {
        Ok(subs) => Ok(((actor_ref, handle), subs)),
        Err(err) => {
            handle.shutdown();
            Err(err)
        }
    }
}

async fn spawn_async_and_subscribe<A, F>(
    bus: &SagaChoreographyBus,
    mut actor: A,
    opts: local_async::SpawnOpts,
    routes: Vec<WorkflowRoute>,
    make_forwarder: impl FnOnce(&AsyncActorRef<A>) -> Result<F, SagaBindError>,
) -> Result<(AsyncActorHandle<A>, Vec<FirehoseSubscription>), SagaBindError>
where
    A: AsyncActor + HasSagaParticipantSupport + Send + 'static,
    F: Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static,
{
    validate_routes(bus, &routes)?;
    actor.saga_support_mut().try_attach_bus(bus.clone())?;
    let (actor_ref, handle) = local_async::spawn_with_opts(actor, opts).await;
    let result = make_forwarder(&actor_ref).and_then(|fwd| subscribe_routes(bus, routes, fwd));
    match result {
        Ok(subs) => Ok(((actor_ref, handle), subs)),
        Err(err) => {
            handle.shutdown().await;
            Err(err)
        }
    }
}

fn bind_routes_with<F>(
    bus: &SagaChoreographyBus,
    routes: Vec<WorkflowRoute>,
    make_forwarder: impl FnOnce() -> Result<F, SagaBindError>,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    F: Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static,
{
    validate_routes(bus, &routes)?;
    let forward = make_forwarder()?;
    subscribe_routes(bus, routes, forward)
}

fn bind_observer_with<F>(
    bus: &SagaChoreographyBus,
    saga_types: &[&str],
    make_forwarder: impl FnOnce() -> Result<F, SagaBindError>,
) -> Result<Vec<FirehoseSubscription>, SagaBindError>
where
    F: Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static,
{
    validate_saga_types(saga_types)?;
    let forward = make_forwarder()?;
    subscribe_saga_types(bus, saga_types, forward)
}

// === Shared Builder Methods ===

impl<'a, A, Opts, D> SpawnBuilder<'a, A, Opts, D> {
    /// Sets spawn options for the actor.
    pub fn spawn_opts(mut self, opts: Opts) -> Self {
        self.opts = opts;
        self
    }
}

impl<'a, A, Opts, C> SpawnBuilder<'a, A, Opts, ChannelDelivery<'a, C>> {
    /// Sets whether the channel is registered eagerly or lazily.
    pub fn mode(mut self, mode: ChannelMode) -> Self {
        self.delivery.mode = mode;
        self
    }

    /// Defers channel registration until the first delivered event.
    pub fn lazy(mut self) -> Self {
        self.delivery.mode = ChannelMode::Lazy;
        self
    }
}

impl<'a, R, C> BindBuilder<'a, R, ChannelDelivery<'a, C>> {
    /// Sets whether the channel is registered eagerly or lazily.
    pub fn mode(mut self, mode: ChannelMode) -> Self {
        self.delivery.mode = mode;
        self
    }

    /// Defers channel registration until the first delivered event.
    pub fn lazy(mut self) -> Self {
        self.delivery.mode = ChannelMode::Lazy;
        self
    }
}

// === Sync Spawn Builder ===

impl<'a, A> SpawnBuilder<'a, A, local_sync::SpawnOpts, Unconfigured>
where
    A: SyncActor + HasSagaParticipantSupport + Send + 'static,
{
    pub(crate) fn new(bus: &'a SagaChoreographyBus, actor: A) -> Self {
        Self {
            bus,
            actor,
            opts: local_sync::SpawnOpts::default(),
            delivery: Unconfigured,
        }
    }

    /// Configures channel-based event delivery with the given name and capacity.
    pub fn channel<C>(
        self,
        channel_name: &'a str,
        capacity: usize,
    ) -> SyncChannelSpawnBuilder<'a, A, C>
    where
        A::Contract: local_sync::contract::SupportsTell<A>,
        A::Channel: From<SagaParticipantChannel<C>> + Send + 'static,
        C: Send + 'static,
    {
        SpawnBuilder {
            bus: self.bus,
            actor: self.actor,
            opts: self.opts,
            delivery: ChannelDelivery {
                channel_name,
                capacity,
                mode: ChannelMode::Eager,
                _channel: PhantomData,
            },
        }
    }

    /// Configures tell-based event delivery using `map_event`.
    pub fn tell<F>(self, map_event: F) -> SyncTellSpawnBuilder<'a, A, F>
    where
        A: AllowsSagaTellIngress,
        A::Contract: local_sync::contract::SupportsTell<A>,
        F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
    {
        SpawnBuilder {
            bus: self.bus,
            actor: self.actor,
            opts: self.opts,
            delivery: TellDelivery { map_event },
        }
    }
}

macro_rules! impl_spawn_bind_methods {
    (
        sync,
        $handle:ty,
        $workflow_trait:path,
        $participant_trait:path,
        $workflow_routes:ident,
        $prevalidate:expr,
        $make_forwarder:expr $(,)?
    ) => {
        /// Spawns the actor and subscribes all workflow participant routes declared by `A`.
        pub fn bind_workflow(
            self,
        ) -> Result<($handle, Vec<FirehoseSubscription>), SagaBindError>
        where
            A: $workflow_trait,
        {
            ($prevalidate)(&self.delivery)?;
            A::checked_saga_types()?;
            let routes = $workflow_routes::<A>();
            let delivery = self.delivery;
            spawn_sync_and_subscribe(self.bus, self.actor, self.opts, routes, |actor_ref| {
                ($make_forwarder)(actor_ref, delivery)
            })
        }

        /// Spawns the actor and subscribes the participant routes declared by `A`.
        pub fn bind_participant(
            self,
        ) -> Result<($handle, Vec<FirehoseSubscription>), SagaBindError>
        where
            A: $participant_trait,
        {
            ($prevalidate)(&self.delivery)?;
            let routes = participant_routes(
                self.actor.saga_types(),
                self.actor.step_name(),
                self.actor.participant_id_owned(),
                self.actor.depends_on(),
            );
            let delivery = self.delivery;
            spawn_sync_and_subscribe(self.bus, self.actor, self.opts, routes, |actor_ref| {
                ($make_forwarder)(actor_ref, delivery)
            })
        }
    };
    (
        async,
        $handle:ty,
        $workflow_trait:path,
        $participant_trait:path,
        $workflow_routes:ident,
        $prevalidate:expr,
        $make_forwarder:expr $(,)?
    ) => {
        /// Spawns the actor and subscribes all workflow participant routes declared by `A`.
        pub async fn bind_workflow(
            self,
        ) -> Result<($handle, Vec<FirehoseSubscription>), SagaBindError>
        where
            A: $workflow_trait,
        {
            ($prevalidate)(&self.delivery)?;
            A::checked_saga_types()?;
            let routes = $workflow_routes::<A>();
            let delivery = self.delivery;
            spawn_async_and_subscribe(self.bus, self.actor, self.opts, routes, |actor_ref| {
                ($make_forwarder)(actor_ref, delivery)
            })
            .await
        }

        /// Spawns the actor and subscribes the participant routes declared by `A`.
        pub async fn bind_participant(
            self,
        ) -> Result<($handle, Vec<FirehoseSubscription>), SagaBindError>
        where
            A: $participant_trait,
        {
            ($prevalidate)(&self.delivery)?;
            let routes = participant_routes(
                self.actor.saga_types(),
                self.actor.step_name(),
                self.actor.participant_id_owned(),
                self.actor.depends_on(),
            );
            let delivery = self.delivery;
            spawn_async_and_subscribe(self.bus, self.actor, self.opts, routes, |actor_ref| {
                ($make_forwarder)(actor_ref, delivery)
            })
            .await
        }
    };
}

impl<'a, A, C> SpawnBuilder<'a, A, local_sync::SpawnOpts, ChannelDelivery<'a, C>>
where
    A: SyncActor + HasSagaParticipantSupport + Send + 'static,
    A::Contract: local_sync::contract::SupportsTell<A>,
    A::Channel: From<SagaParticipantChannel<C>> + Send + 'static,
    C: Send + 'static,
{
    impl_spawn_bind_methods!(
        sync,
        SyncActorHandle<A>,
        HasSagaWorkflowParticipants,
        SagaParticipant,
        sync_workflow_routes,
        |delivery: &ChannelDelivery<'a, C>| validate_channel_capacity(delivery.capacity).map(|_| ()),
        |actor_ref, delivery: ChannelDelivery<'a, C>| {
            sync_channel_forwarder::<A, C>(actor_ref, &delivery)
        }
    );
}

impl<'a, A, F> SpawnBuilder<'a, A, local_sync::SpawnOpts, TellDelivery<F>>
where
    A: SyncActor + HasSagaParticipantSupport + AllowsSagaTellIngress + Send + 'static,
    A::Contract: local_sync::contract::SupportsTell<A>,
    F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
{
    impl_spawn_bind_methods!(
        sync,
        SyncActorHandle<A>,
        HasSagaWorkflowParticipants,
        SagaParticipant,
        sync_workflow_routes,
        |_delivery: &TellDelivery<F>| Ok::<(), SagaBindError>(()),
        |actor_ref, delivery: TellDelivery<F>| Ok(sync_tell_forwarder(actor_ref, delivery.map_event))
    );
}

// === Async Spawn Builder ===

impl<'a, A> SpawnBuilder<'a, A, local_async::SpawnOpts, Unconfigured>
where
    A: AsyncActor + HasSagaParticipantSupport + Send + 'static,
{
    pub(crate) fn new(bus: &'a SagaChoreographyBus, actor: A) -> Self {
        Self {
            bus,
            actor,
            opts: local_async::SpawnOpts::default(),
            delivery: Unconfigured,
        }
    }

    /// Configures channel-based event delivery with the given name and capacity.
    pub fn channel<C>(
        self,
        channel_name: &'a str,
        capacity: usize,
    ) -> AsyncChannelSpawnBuilder<'a, A, C>
    where
        A::Channel: From<SagaParticipantChannel<C>> + Send + 'static,
        C: Send + 'static,
    {
        SpawnBuilder {
            bus: self.bus,
            actor: self.actor,
            opts: self.opts,
            delivery: ChannelDelivery {
                channel_name,
                capacity,
                mode: ChannelMode::Eager,
                _channel: PhantomData,
            },
        }
    }

    /// Configures tell-based event delivery using `map_event`.
    pub fn tell<F>(self, map_event: F) -> AsyncTellSpawnBuilder<'a, A, F>
    where
        A: AllowsSagaTellIngress,
        A::Contract: local_async::contract::SupportsTell<A>,
        F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
    {
        SpawnBuilder {
            bus: self.bus,
            actor: self.actor,
            opts: self.opts,
            delivery: TellDelivery { map_event },
        }
    }
}

impl<'a, A, C> SpawnBuilder<'a, A, local_async::SpawnOpts, ChannelDelivery<'a, C>>
where
    A: AsyncActor + HasSagaParticipantSupport + Send + 'static,
    A::Channel: From<SagaParticipantChannel<C>> + Send + 'static,
    C: Send + 'static,
{
    impl_spawn_bind_methods!(
        async,
        AsyncActorHandle<A>,
        HasAsyncSagaWorkflowParticipants,
        AsyncSagaParticipant,
        async_workflow_routes,
        |delivery: &ChannelDelivery<'a, C>| validate_channel_capacity(delivery.capacity).map(|_| ()),
        |actor_ref, delivery: ChannelDelivery<'a, C>| {
            async_channel_forwarder::<A, C>(actor_ref, &delivery)
        }
    );
}

impl<'a, A, F> SpawnBuilder<'a, A, local_async::SpawnOpts, TellDelivery<F>>
where
    A: AsyncActor + HasSagaParticipantSupport + AllowsSagaTellIngress + Send + 'static,
    A::Contract: local_async::contract::SupportsTell<A>,
    F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
{
    impl_spawn_bind_methods!(
        async,
        AsyncActorHandle<A>,
        HasAsyncSagaWorkflowParticipants,
        AsyncSagaParticipant,
        async_workflow_routes,
        |_delivery: &TellDelivery<F>| Ok::<(), SagaBindError>(()),
        |actor_ref, delivery: TellDelivery<F>| Ok(async_tell_forwarder(actor_ref, delivery.map_event))
    );
}

// === Pre-Spawned Bind Builders ===

impl<'a, A> BindBuilder<'a, SyncActorRef<A>, Unconfigured>
where
    A: SyncActor + Send + 'static,
{
    pub(crate) fn new(bus: &'a SagaChoreographyBus, actor_ref: &'a SyncActorRef<A>) -> Self {
        Self {
            bus,
            actor_ref,
            delivery: Unconfigured,
        }
    }

    /// Configures channel-based event delivery with the given name and capacity.
    pub fn channel<C>(
        self,
        channel_name: &'a str,
        capacity: usize,
    ) -> SyncChannelBindBuilder<'a, A, C>
    where
        A::Contract: local_sync::contract::SupportsTell<A>,
        A::Channel: From<SagaParticipantChannel<C>> + Send + 'static,
        C: Send + 'static,
    {
        BindBuilder {
            bus: self.bus,
            actor_ref: self.actor_ref,
            delivery: ChannelDelivery {
                channel_name,
                capacity,
                mode: ChannelMode::Eager,
                _channel: PhantomData,
            },
        }
    }

    /// Configures tell-based event delivery using `map_event`.
    pub fn tell<F>(self, map_event: F) -> SyncTellBindBuilder<'a, A, F>
    where
        A: AllowsSagaTellIngress,
        A::Contract: local_sync::contract::SupportsTell<A>,
        F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
    {
        BindBuilder {
            bus: self.bus,
            actor_ref: self.actor_ref,
            delivery: TellDelivery { map_event },
        }
    }
}

impl<'a, A> BindBuilder<'a, AsyncActorRef<A>, Unconfigured>
where
    A: AsyncActor + Send + 'static,
{
    pub(crate) fn new(bus: &'a SagaChoreographyBus, actor_ref: &'a AsyncActorRef<A>) -> Self {
        Self {
            bus,
            actor_ref,
            delivery: Unconfigured,
        }
    }

    /// Configures channel-based event delivery with the given name and capacity.
    pub fn channel<C>(
        self,
        channel_name: &'a str,
        capacity: usize,
    ) -> AsyncChannelBindBuilder<'a, A, C>
    where
        A::Channel: From<SagaParticipantChannel<C>> + Send + 'static,
        C: Send + 'static,
    {
        BindBuilder {
            bus: self.bus,
            actor_ref: self.actor_ref,
            delivery: ChannelDelivery {
                channel_name,
                capacity,
                mode: ChannelMode::Eager,
                _channel: PhantomData,
            },
        }
    }

    /// Configures tell-based event delivery using `map_event`.
    pub fn tell<F>(self, map_event: F) -> AsyncTellBindBuilder<'a, A, F>
    where
        A: AllowsSagaTellIngress,
        A::Contract: local_async::contract::SupportsTell<A>,
        F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
    {
        BindBuilder {
            bus: self.bus,
            actor_ref: self.actor_ref,
            delivery: TellDelivery { map_event },
        }
    }
}

macro_rules! impl_bind_methods {
    (
        ref_ty = $ref_ty:ident,
        delivery_ty = $delivery_ty:ty,
        actor_bounds = [ $($actor_bounds:tt)* ],
        delivery_bounds = [ $($delivery_bounds:tt)* ],
        wf_trait = $wf_trait:path,
        wf_routes = $wf_routes:ident,
        make_forwarder = |$actor_ref:ident, $delivery:ident| $make_forwarder:expr
    ) => {
        impl<'a, A, T> BindBuilder<'a, $ref_ty<A>, $delivery_ty>
        where
            $($actor_bounds)*
            $($delivery_bounds)*
        {
            /// Subscribes all workflow participant routes declared by `A`.
            pub fn bind_workflow(self) -> Result<Vec<FirehoseSubscription>, SagaBindError>
            where
                A: $wf_trait,
            {
                A::checked_saga_types()?;
                let routes = $wf_routes::<A>();
                let $actor_ref = self.actor_ref;
                let $delivery = self.delivery;
                bind_routes_with(self.bus, routes, || $make_forwarder)
            }

            /// Subscribes contract-validated step routes for a pre-spawned participant whose
            /// `participant_id` defaults to `step_name`.
            pub fn bind_participant(
                self,
                step_name: &str,
                depends_on: DependencySpec,
                saga_types: &[&'static str],
            ) -> Result<Vec<FirehoseSubscription>, SagaBindError> {
                self.bind_participant_with_id(step_name, step_name, depends_on, saga_types)
            }

            /// Subscribes contract-validated step routes for a pre-spawned participant with an
            /// explicit `participant_id`.
            pub fn bind_participant_with_id(
                self,
                step_name: &str,
                participant_id: &str,
                depends_on: DependencySpec,
                saga_types: &[&'static str],
            ) -> Result<Vec<FirehoseSubscription>, SagaBindError> {
                let routes = participant_routes(
                    saga_types,
                    step_name,
                    participant_id.into(),
                    depends_on,
                );
                let $actor_ref = self.actor_ref;
                let $delivery = self.delivery;
                bind_routes_with(self.bus, routes, || $make_forwarder)
            }

            /// Subscribes a topic-only observer to each unique topic in `saga_types` without
            /// registering workflow step coverage.
            pub fn bind_observer(
                self,
                saga_types: &[&str],
            ) -> Result<Vec<FirehoseSubscription>, SagaBindError> {
                let $actor_ref = self.actor_ref;
                let $delivery = self.delivery;
                bind_observer_with(self.bus, saga_types, || $make_forwarder)
            }
        }
    };
}

impl_bind_methods!(
    ref_ty = SyncActorRef,
    delivery_ty = ChannelDelivery<'a, T>,
    actor_bounds = [
        A: SyncActor + Send + 'static,
        A::Contract: local_sync::contract::SupportsTell<A>,
        A::Channel: From<SagaParticipantChannel<T>> + Send + 'static,
    ],
    delivery_bounds = [T: Send + 'static,],
    wf_trait = HasSagaWorkflowParticipants,
    wf_routes = sync_workflow_routes,
    make_forwarder = |actor_ref, delivery| sync_channel_forwarder::<A, T>(actor_ref, &delivery)
);

impl_bind_methods!(
    ref_ty = SyncActorRef,
    delivery_ty = TellDelivery<T>,
    actor_bounds = [
        A: SyncActor + AllowsSagaTellIngress + Send + 'static,
        A::Contract: local_sync::contract::SupportsTell<A>,
    ],
    delivery_bounds = [T: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,],
    wf_trait = HasSagaWorkflowParticipants,
    wf_routes = sync_workflow_routes,
    make_forwarder = |actor_ref, delivery| Ok(sync_tell_forwarder(actor_ref, delivery.map_event))
);

impl_bind_methods!(
    ref_ty = AsyncActorRef,
    delivery_ty = ChannelDelivery<'a, T>,
    actor_bounds = [
        A: AsyncActor + Send + 'static,
        A::Channel: From<SagaParticipantChannel<T>> + Send + 'static,
    ],
    delivery_bounds = [T: Send + 'static,],
    wf_trait = HasAsyncSagaWorkflowParticipants,
    wf_routes = async_workflow_routes,
    make_forwarder = |actor_ref, delivery| async_channel_forwarder::<A, T>(actor_ref, &delivery)
);

impl_bind_methods!(
    ref_ty = AsyncActorRef,
    delivery_ty = TellDelivery<T>,
    actor_bounds = [
        A: AsyncActor + AllowsSagaTellIngress + Send + 'static,
        A::Contract: local_async::contract::SupportsTell<A>,
    ],
    delivery_bounds = [T: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,],
    wf_trait = HasAsyncSagaWorkflowParticipants,
    wf_routes = async_workflow_routes,
    make_forwarder = |actor_ref, delivery| Ok(async_tell_forwarder(actor_ref, delivery.map_event))
);

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    use std::time::{Duration, Instant};

    use crate::{
        AsyncSagaParticipant, CompensationError, CompensationOutput, DependencySpec,
        HasSagaParticipantSupport, HasSagaWorkflowParticipants, InMemoryParticipantStore,
        SagaBoxFuture, SagaChoreographyBus, SagaChoreographyEvent, SagaContext, SagaId,
        SagaParticipant, SagaParticipantSupport, SagaWorkflowParticipant, StepError, StepOutput,
        define_saga_workflow_contract,
    };
    use icanact_core::local_async::{self, AsyncActor, AsyncContext};
    use icanact_core::local_sync::{self, SyncActor};

    use super::{ChannelMode, SagaBindError, SagaParticipantChannel};

    #[derive(Clone, Debug)]
    struct TestTell;

    impl icanact_core::TellAskTell for TestTell {}

    struct SyncTestActor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        received: Arc<AtomicUsize>,
        started: Arc<AtomicBool>,
    }

    impl Default for SyncTestActor {
        fn default() -> Self {
            Self {
                saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
                received: Arc::new(AtomicUsize::new(0)),
                started: Arc::new(AtomicBool::new(false)),
            }
        }
    }

    impl crate::AllowsSagaTellIngress for SyncTestActor {}

    impl HasSagaParticipantSupport for SyncTestActor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }

    impl SagaParticipant for SyncTestActor {
        fn step_name(&self) -> &str {
            "gate_step"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["binding_test"]
        }
        fn execute_step(
            &mut self,
            _context: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Completed {
                output: Vec::new(),
                compensation_data: Vec::new(),
            })
        }
        fn compensate_step(
            &mut self,
            _context: &SagaContext,
            _compensation_data: &[u8],
        ) -> Result<CompensationOutput, CompensationError> {
            Ok(CompensationOutput::Completed)
        }
    }

    impl SyncActor for SyncTestActor {
        type Contract = local_sync::contract::TellAsk;
        type Tell = TestTell;
        type Ask = bool;
        type Reply = bool;
        type Channel = SagaParticipantChannel<()>;
        type PubSub = ();
        type Broadcast = ();

        fn on_start(&mut self, _ctx: &mut local_sync::SyncContext<'_, Self>) {
            self.started.store(true, Ordering::SeqCst);
        }
        fn handle_tell(&mut self, _msg: Self::Tell) {
            self.received.fetch_add(1, Ordering::SeqCst);
        }
        fn handle_ask(&mut self, _msg: Self::Ask) -> Self::Reply {
            self.saga.bus().is_some()
        }
        fn handle_channel(&mut self, _channel_id: local_sync::ChannelId, _msg: Self::Channel) {
            self.received.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct AsyncTestActor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        received: Arc<AtomicUsize>,
    }

    impl Default for AsyncTestActor {
        fn default() -> Self {
            Self {
                saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
                received: Arc::new(AtomicUsize::new(0)),
            }
        }
    }

    impl crate::AllowsSagaTellIngress for AsyncTestActor {}

    impl HasSagaParticipantSupport for AsyncTestActor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }

    impl AsyncSagaParticipant for AsyncTestActor {
        fn step_name(&self) -> &str {
            "gate_step"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["binding_test"]
        }
        fn execute_step<'a>(
            &'a mut self,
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
            &'a mut self,
            _context: &'a SagaContext,
            _compensation_data: &'a [u8],
        ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>> {
            Box::pin(async { Ok(CompensationOutput::Completed) })
        }
    }

    impl AsyncActor for AsyncTestActor {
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
        async fn handle_tell(&mut self, _: TestTell, _: &mut AsyncContext) {
            self.received.fetch_add(1, Ordering::SeqCst);
        }
        async fn handle_ask(&mut self, _: bool) -> bool {
            self.saga.bus().is_some()
        }
        async fn handle_channel(&mut self, _: local_async::ChannelId, _: Self::Channel) {
            self.received.fetch_add(1, Ordering::SeqCst);
        }
    }

    macro_rules! noop_sync_workflow {
        ($ty:ident, $actor:ty, $step:expr, $sagas:expr, $dep:expr) => {
            struct $ty;
            impl SagaWorkflowParticipant<$actor> for $ty {
                fn step_name(&self) -> &'static str {
                    $step
                }
                fn saga_types(&self) -> &[&'static str] {
                    $sagas
                }
                fn depends_on(&self) -> DependencySpec {
                    $dep
                }
                fn execute_step(
                    &self,
                    _actor: &mut $actor,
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
                    _actor: &mut $actor,
                    _context: &SagaContext,
                    _compensation_data: &[u8],
                ) -> Result<CompensationOutput, CompensationError> {
                    Ok(CompensationOutput::Completed)
                }
            }
        };
    }

    noop_sync_workflow!(
        BindingWorkflow,
        SyncTestActor,
        "gate_step",
        &["binding_test"],
        DependencySpec::OnSagaStart
    );
    static BINDING_WORKFLOW: BindingWorkflow = BindingWorkflow;
    static BINDING_WORKFLOWS: [&'static dyn SagaWorkflowParticipant<SyncTestActor>; 1] =
        [&BINDING_WORKFLOW];

    impl HasSagaWorkflowParticipants for SyncTestActor {
        fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
            &BINDING_WORKFLOWS
        }
    }

    struct AsyncWf;
    static ASYNC_WF: AsyncWf = AsyncWf;
    static ASYNC_WFS: [&'static dyn crate::traits::AsyncSagaWorkflowParticipant<AsyncTestActor>;
        1] = [&ASYNC_WF];
    impl crate::traits::AsyncSagaWorkflowParticipant<AsyncTestActor> for AsyncWf {
        fn step_name(&self) -> &'static str {
            "gate_step"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["binding_test"]
        }
        fn execute_step<'a>(
            &'a self,
            _actor: &'a mut AsyncTestActor,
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
            _actor: &'a mut AsyncTestActor,
            _context: &'a SagaContext,
            _compensation_data: &'a [u8],
        ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>> {
            Box::pin(async { Ok(CompensationOutput::Completed) })
        }
    }
    impl crate::traits::HasAsyncSagaWorkflowParticipants for AsyncTestActor {
        fn async_saga_workflows()
        -> &'static [&'static dyn crate::traits::AsyncSagaWorkflowParticipant<Self>] {
            &ASYNC_WFS
        }
    }

    define_saga_workflow_contract! {
        struct BindingWorkflowContract {
            saga_type: "binding_test",
            first_step: gate_step,
            failure_authority: any,
            success_criteria: all_of [gate_step],
            overall_timeout_ms: 30_000,
            stalled_timeout_ms: 10_000,
            steps: {
                gate_step => {
                    participant: "binding-actor",
                    depends_on: on_start
                }
            }
        }
    }

    fn context(step_name: &str, saga_id: u64) -> SagaContext {
        let now = SagaContext::now_millis();
        SagaContext::from_parts(
            SagaId::new(saga_id),
            "binding_test",
            step_name,
            saga_id,
            saga_id,
            saga_id,
            0,
            0,
            [0; 32],
            now,
            now,
        )
    }

    fn wait_for_atomic(flag: &AtomicUsize) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while flag.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "actor never received event");
            std::thread::yield_now();
        }
    }

    fn bus_with_contract() -> SagaChoreographyBus {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<BindingWorkflowContract>()
            .expect("workflow contract registration should succeed");
        bus
    }

    #[test]
    fn workflow_binding_registers_live_step_routes() {
        let bus = bus_with_contract();
        bus.attach_terminal_resolver_for_contract::<BindingWorkflowContract>("binding-resolver")
            .expect("terminal resolver should attach");
        let (actor_ref, handle) = local_sync::spawn(SyncTestActor::default());
        let subs = bus
            .bind_sync(&actor_ref)
            .channel::<()>("saga", 8)
            .bind_workflow()
            .expect("workflow binding should succeed");

        let start_ctx = context("gate_step", 7001);
        let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
            context: start_ctx.clone(),
            payload: Vec::new(),
        });
        assert!(bus.take_terminal_outcome_for_run(&start_ctx).is_none());

        for sub in subs {
            let _ = bus.unsubscribe(sub);
        }
        handle.shutdown();
    }

    #[test]
    fn lazy_workflow_binding_defers_channel_and_reports_delivery_failure() {
        let bus = bus_with_contract();
        bus.attach_terminal_resolver_for_contract::<BindingWorkflowContract>("binding-resolver")
            .expect("terminal resolver should attach");
        let actor_ref = icanact_core::SyncActorRef::<SyncTestActor>::new_unset();
        let subs = bus
            .bind_sync(&actor_ref)
            .channel::<()>("saga", 1)
            .lazy()
            .bind_workflow()
            .expect("lazy workflow binding should not require channel lane yet");
        assert_eq!(subs.len(), 1);

        let err = bus
            .publish_strict(SagaChoreographyEvent::SagaStarted {
                context: context("gate_step", 7004),
                payload: Vec::new(),
            })
            .expect_err("unset lazy channel must not count as delivered");
        assert!(matches!(
            err,
            crate::SagaBusPublishError::RequiredPathDeliveryShortfall {
                delivered: 1,
                required_min_delivered: 2,
                ..
            }
        ));
        for sub in subs {
            let _ = bus.unsubscribe(sub);
        }
    }

    #[test]
    fn strict_workflow_binding_rejects_duplicate_saga_type_registration() {
        struct DupActor;
        impl SyncActor for DupActor {
            type Contract = local_sync::contract::TellAsk;
            type Tell = TestTell;
            type Ask = ();
            type Reply = ();
            type Channel = SagaParticipantChannel<()>;
            type PubSub = ();
            type Broadcast = ();
            fn handle_tell(&mut self, _: Self::Tell) {}
            fn handle_ask(&mut self, _: Self::Ask) -> Self::Reply {}
            fn handle_channel(&mut self, _: local_sync::ChannelId, _: Self::Channel) {}
        }
        noop_sync_workflow!(
            DupWfOne,
            DupActor,
            "dup_one",
            &["binding_test"],
            DependencySpec::OnSagaStart
        );
        noop_sync_workflow!(
            DupWfTwo,
            DupActor,
            "dup_two",
            &["binding_test"],
            DependencySpec::OnSagaStart
        );
        static ONE: DupWfOne = DupWfOne;
        static TWO: DupWfTwo = DupWfTwo;
        static LIST: [&'static dyn SagaWorkflowParticipant<DupActor>; 2] = [&ONE, &TWO];
        impl HasSagaWorkflowParticipants for DupActor {
            fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
                &LIST
            }
        }

        let bus = SagaChoreographyBus::new();
        let (actor_ref, handle) = local_sync::spawn(DupActor);
        let err = bus
            .bind_sync(&actor_ref)
            .channel::<()>("saga", 8)
            .bind_workflow()
            .expect_err("duplicate workflow saga type must be rejected");
        assert!(matches!(
            err,
            SagaBindError::DuplicateWorkflowSagaType { .. }
        ));
        handle.shutdown();
    }

    #[test]
    fn workflow_tell_and_channel_variants_report_truthful_delivery() {
        for variant in 0..3 {
            let bus = bus_with_contract();
            bus.attach_terminal_resolver_for_contract::<BindingWorkflowContract>("receipts")
                .unwrap();
            let actor = SyncTestActor::default();
            let received = actor.received.clone();
            let (actor_ref, handle) = local_sync::spawn(actor);
            let subs = match variant {
                0 => bus
                    .bind_sync(&actor_ref)
                    .channel::<()>("saga", 4)
                    .bind_workflow(),
                1 => bus
                    .bind_sync(&actor_ref)
                    .channel::<()>("saga", 4)
                    .lazy()
                    .bind_workflow(),
                _ => bus.bind_sync(&actor_ref).tell(|_| TestTell).bind_workflow(),
            }
            .unwrap();
            let stats = bus
                .publish_strict(SagaChoreographyEvent::SagaStarted {
                    context: context("gate_step", 7100 + variant * 2),
                    payload: vec![],
                })
                .expect("live participant supplies required role receipt");
            assert_eq!(stats.delivered, 2);
            wait_for_atomic(&received);
            handle.shutdown();

            let fail_ctx = context("gate_step", 7101 + variant * 2);
            let err = bus
                .publish_strict(SagaChoreographyEvent::SagaStarted {
                    context: fail_ctx.clone(),
                    payload: vec![],
                })
                .expect_err("stopped participant must return false");
            assert!(matches!(
                err,
                crate::SagaBusPublishError::RequiredPathDeliveryShortfall {
                    delivered: 1,
                    required_min_delivered: 2,
                    ..
                }
            ));
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                if let Some(outcome) = bus.take_terminal_outcome_for_run(&fail_ctx) {
                    assert!(matches!(
                        outcome,
                        crate::SagaTerminalOutcome::Quarantined { .. }
                    ));
                    break;
                }
                assert!(Instant::now() < deadline, "shortfall not quarantined");
                std::thread::yield_now();
            }
            for sub in subs {
                bus.unsubscribe(sub);
            }
        }
    }

    #[test]
    fn zero_channel_capacity_is_rejected_without_clamping_or_spawning() {
        let bus = SagaChoreographyBus::new();
        let actor = SyncTestActor::default();
        let started = actor.started.clone();
        let err = match bus
            .spawn_sync(actor)
            .channel::<()>("saga", 0)
            .bind_participant()
        {
            Ok(_) => panic!("zero capacity must fail"),
            Err(err) => err,
        };
        assert_eq!(err, SagaBindError::InvalidChannelCapacity);
        assert!(
            !started.load(Ordering::SeqCst),
            "zero-capacity rejection must happen before spawning"
        );

        let (actor_ref, handle) = local_sync::spawn(SyncTestActor::default());
        assert_eq!(
            bus.bind_sync(&actor_ref)
                .channel::<()>("saga", 0)
                .bind_observer(&["binding_test"])
                .unwrap_err(),
            SagaBindError::InvalidChannelCapacity
        );
        assert_eq!(
            bus.bind_sync(&actor_ref)
                .channel::<()>("saga", 0)
                .lazy()
                .bind_participant("gate_step", DependencySpec::OnSagaStart, &["binding_test"])
                .unwrap_err(),
            SagaBindError::InvalidChannelCapacity
        );
        handle.shutdown();
    }

    #[test]
    fn eager_channel_registration_failure_is_immediate() {
        let bus = SagaChoreographyBus::new();
        let actor_ref = icanact_core::SyncActorRef::<SyncTestActor>::new_unset();
        assert!(matches!(
            bus.bind_sync(&actor_ref)
                .channel::<()>("saga", 4)
                .bind_observer(&["binding_test"]),
            Err(SagaBindError::ChannelRegistrationFailed { .. })
        ));
    }

    #[tokio::test]
    async fn ask_only_async_actor_binds_channel_without_supports_tell() {
        struct AskOnlyAsyncActor;
        impl AsyncActor for AskOnlyAsyncActor {
            type Contract = local_async::contract::AskOnly;
            type Tell = ();
            type Ask = ();
            type Reply = ();
            type Channel = SagaParticipantChannel<()>;
            type PubSub = ();
            type Broadcast = ();
            fn supports_channels() -> bool {
                true
            }
            async fn handle_ask(&mut self, _: ()) {}
            async fn handle_channel(&mut self, _: local_async::ChannelId, _: Self::Channel) {}
        }

        let bus = SagaChoreographyBus::new();
        let (actor_ref, handle) = local_async::spawn(AskOnlyAsyncActor).await;
        let subs = bus
            .bind_async(&actor_ref)
            .channel::<()>("saga", 4)
            .bind_observer(&["binding_test"])
            .expect("ask-only async actor must bind observer channel without SupportsTell");
        assert_eq!(subs.len(), 1);
        for sub in subs {
            bus.unsubscribe(sub);
        }
        handle.shutdown().await;
    }

    #[tokio::test]
    async fn async_tell_and_channel_bindings_report_delivery_after_shutdown() {
        for variant in 0..3 {
            let bus = bus_with_contract();
            let actor = AsyncTestActor::default();
            let received = actor.received.clone();
            let (actor_ref, handle) = local_async::spawn(actor).await;
            let subs = match variant {
                0 => bus
                    .bind_async(&actor_ref)
                    .channel::<()>("saga", 4)
                    .bind_participant("gate_step", DependencySpec::OnSagaStart, &["binding_test"]),
                1 => bus
                    .bind_async(&actor_ref)
                    .channel::<()>("saga", 4)
                    .lazy()
                    .bind_participant("gate_step", DependencySpec::OnSagaStart, &["binding_test"]),
                _ => bus
                    .bind_async(&actor_ref)
                    .tell(|_| TestTell)
                    .bind_participant("gate_step", DependencySpec::OnSagaStart, &["binding_test"]),
            }
            .unwrap();
            let event = SagaChoreographyEvent::SagaCompleted {
                context: context("gate_step", 7200 + variant),
            };
            assert_eq!(bus.publish_best_effort(event.clone()).delivered, 1);
            tokio::time::timeout(Duration::from_secs(2), async {
                while received.load(Ordering::SeqCst) == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("actor received event");
            handle.shutdown().await;
            assert_eq!(bus.publish_best_effort(event).delivered, 0);
            for sub in subs {
                bus.unsubscribe(sub);
            }
        }
    }

    #[test]
    fn lazy_channel_registration_retries_and_caches_sender() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let registrations = attempts.clone();
        let forward = super::channel_forwarder(
            "retry",
            true,
            move || (registrations.fetch_add(1, Ordering::SeqCst) > 0).then_some(()),
            |_, _| super::ChannelSendOutcome::Delivered,
        )
        .unwrap();
        let event = SagaChoreographyEvent::SagaCompleted {
            context: context("gate_step", 7300),
        };
        assert!(!forward(&event));
        assert!(forward(&event));
        assert!(forward(&event));
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn pre_spawned_bind_participant_registers_contract_step_and_prevalidates_before_add_channel() {
        let bus = bus_with_contract();
        bus.attach_terminal_resolver_for_contract::<BindingWorkflowContract>("receipts")
            .unwrap();

        // Validation failures must happen before eager add_channel on the actor.
        let unset_ref = icanact_core::SyncActorRef::<SyncTestActor>::new_unset();
        let empty_step_err = bus
            .bind_sync(&unset_ref)
            .channel::<()>("saga", 4)
            .bind_participant("", DependencySpec::OnSagaStart, &["binding_test"])
            .expect_err("empty step_name must fail");
        assert!(matches!(
            empty_step_err,
            SagaBindError::BusSetup(crate::bus::SagaBusSetupError::InvalidTopic(_))
        ));

        let bad_dep_err = bus
            .bind_sync(&unset_ref)
            .channel::<()>("saga", 4)
            .bind_participant(
                "gate_step",
                DependencySpec::After("missing"),
                &["binding_test"],
            )
            .expect_err("dependency mismatch must fail before eager add_channel");
        assert!(matches!(
            bad_dep_err,
            SagaBindError::BusSetup(crate::bus::SagaBusSetupError::StepDependencyMismatch { .. })
        ));

        let bad_observer_err = bus
            .bind_sync(&unset_ref)
            .channel::<()>("saga", 4)
            .bind_observer(&["bad topic"])
            .expect_err("invalid observer topic must fail before eager add_channel");
        assert!(matches!(
            bad_observer_err,
            SagaBindError::BusSetup(crate::bus::SagaBusSetupError::InvalidTopic(_))
        ));

        // Valid pre-spawned participant satisfies required workflow step delivery.
        let actor = SyncTestActor::default();
        let received = actor.received.clone();
        let (actor_ref, handle) = local_sync::spawn(actor);
        let subs = bus
            .bind_sync(&actor_ref)
            .channel::<()>("saga", 4)
            .bind_participant_with_id(
                "gate_step",
                "custom-participant",
                DependencySpec::OnSagaStart,
                &["binding_test"],
            )
            .expect("valid pre-spawned participant bind should succeed");
        let stats = bus
            .publish_strict(SagaChoreographyEvent::SagaStarted {
                context: context("gate_step", 7350),
                payload: vec![],
            })
            .expect("pre-spawned bind_participant must register real step coverage");
        assert_eq!(stats.delivered, 2);
        wait_for_atomic(&received);

        for sub in subs {
            bus.unsubscribe(sub);
        }
        handle.shutdown();
    }

    #[test]
    fn invalid_topic_and_empty_step_return_errors_without_panicking() {
        let bus = SagaChoreographyBus::new();
        let (actor_ref, handle) = local_sync::spawn(SyncTestActor::default());
        assert!(matches!(
            bus.bind_sync(&actor_ref)
                .channel::<()>("saga", 4)
                .bind_observer(&["binding_test", "bad topic"]),
            Err(SagaBindError::BusSetup(
                crate::bus::SagaBusSetupError::InvalidTopic(_)
            ))
        ));

        let err = super::subscribe_saga_types(&bus, &["binding_test", "bad topic"], |_| true)
            .expect_err("subscribe_saga_types must return Err on invalid topic");
        assert!(matches!(
            err,
            SagaBindError::BusSetup(crate::bus::SagaBusSetupError::InvalidTopic(_))
        ));
        assert_eq!(
            bus.publish_best_effort(SagaChoreographyEvent::SagaCompleted {
                context: context("gate_step", 7400),
            })
            .attempted,
            0,
            "earlier valid subscription must be unsubscribed on error"
        );

        let err = super::subscribe_routes(
            &bus,
            vec![super::WorkflowRoute {
                saga_type: "binding_test",
                step_name: "".into(),
                participant_id: "p".into(),
                depends_on: DependencySpec::OnSagaStart,
            }],
            |_| true,
        )
        .expect_err("subscribe_routes must reject empty step_name");
        assert!(matches!(
            err,
            SagaBindError::BusSetup(crate::bus::SagaBusSetupError::InvalidTopic(_))
        ));
        handle.shutdown();
    }

    #[tokio::test]
    async fn async_and_sync_spawn_helpers_and_prevalidation_work() {
        let bus = bus_with_contract();

        let sync_actor = SyncTestActor::default();
        let sync_received = sync_actor.received.clone();
        let ((sync_ref, sync_handle), sync_subs) = bus
            .spawn_sync(sync_actor)
            .channel::<()>("saga", 8)
            .mode(ChannelMode::Eager)
            .bind_workflow()
            .expect("spawn_sync workflow channel bind should succeed");
        assert!(sync_ref.ask(true).expect("bus should be attached"));
        assert_eq!(sync_subs.len(), 1);
        assert_eq!(
            bus.publish_best_effort(SagaChoreographyEvent::SagaCompleted {
                context: context("gate_step", 7402),
            })
            .delivered,
            1
        );
        wait_for_atomic(&sync_received);
        for sub in sync_subs {
            bus.unsubscribe(sub);
        }
        sync_handle.shutdown();

        let async_actor = AsyncTestActor::default();
        let async_received = async_actor.received.clone();
        let ((async_ref, async_handle), async_subs) = bus
            .spawn_async(async_actor)
            .channel::<()>("saga", 8)
            .bind_participant()
            .await
            .expect("spawn_async participant channel bind should succeed");
        assert!(async_ref.ask(true).await.expect("bus should be attached"));
        assert_eq!(async_subs.len(), 1);
        assert_eq!(
            bus.publish_best_effort(SagaChoreographyEvent::SagaCompleted {
                context: context("gate_step", 7401),
            })
            .delivered,
            1
        );
        tokio::time::timeout(Duration::from_secs(2), async {
            while async_received.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("async participant received event");
        for sub in async_subs {
            bus.unsubscribe(sub);
        }
        async_handle.shutdown().await;
    }

    #[test]
    fn spawn_sync_prevalidates_contract_before_running_on_start() {
        struct BadDepActor {
            saga: SagaParticipantSupport<InMemoryParticipantStore>,
            started: Arc<AtomicBool>,
        }
        impl HasSagaParticipantSupport for BadDepActor {
            type Store = InMemoryParticipantStore;
            fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
                &self.saga
            }
            fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
                &mut self.saga
            }
        }
        impl SyncActor for BadDepActor {
            type Contract = local_sync::contract::TellOnly;
            type Tell = ();
            type Ask = ();
            type Reply = ();
            type Channel = SagaParticipantChannel<()>;
            type PubSub = ();
            type Broadcast = ();
            fn on_start(&mut self, _ctx: &mut local_sync::SyncContext<'_, Self>) {
                self.started.store(true, Ordering::SeqCst);
            }
            fn handle_channel(&mut self, _: local_sync::ChannelId, _: Self::Channel) {}
        }
        noop_sync_workflow!(
            BadDepWf,
            BadDepActor,
            "gate_step",
            &["binding_test"],
            DependencySpec::After("missing")
        );
        static BAD_DEP_WF: BadDepWf = BadDepWf;
        static BAD_DEP_WFS: [&'static dyn SagaWorkflowParticipant<BadDepActor>; 1] = [&BAD_DEP_WF];
        impl HasSagaWorkflowParticipants for BadDepActor {
            fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
                &BAD_DEP_WFS
            }
        }

        let bus = bus_with_contract();
        let started = Arc::new(AtomicBool::new(false));
        let actor = BadDepActor {
            saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
            started: Arc::clone(&started),
        };
        let err = match bus
            .spawn_sync(actor)
            .channel::<()>("saga", 4)
            .bind_workflow()
        {
            Ok(_) => panic!("invalid depends_on must fail before spawn"),
            Err(err) => err,
        };
        assert!(matches!(
            err,
            SagaBindError::BusSetup(crate::bus::SagaBusSetupError::StepDependencyMismatch { .. })
        ));
        assert!(!started.load(Ordering::SeqCst));
    }

    #[test]
    fn api_03_crate_root_and_prelude_exports_exist() {
        let _root_policy_err: Option<crate::AcceptedStepPolicyError> = None;
        let _prelude_policy_err: Option<crate::prelude::AcceptedStepPolicyError> = None;
        let _root_pub_err: Option<crate::SagaSupportPublishError> = None;
        let _prelude_pub_err: Option<crate::prelude::SagaSupportPublishError> = None;
    }

    #[test]
    fn pb03_channel_forwarder_reconnects_after_closed_and_not_when_full() {
        // RwLock forwarder (async channel)
        let reg_count = Arc::new(AtomicUsize::new(0));
        let deliver_count = Arc::new(AtomicUsize::new(0));
        let reg_c = Arc::clone(&reg_count);
        let del_c = Arc::clone(&deliver_count);
        let forward = super::channel_forwarder(
            "async_sup",
            false,
            move || Some(reg_c.fetch_add(1, Ordering::SeqCst)),
            move |generation, _| {
                let n = del_c.fetch_add(1, Ordering::SeqCst);
                if *generation == 0 && n == 0 {
                    // Simulate supervised restart closing generation 0 sender.
                    super::ChannelSendOutcome::Closed
                } else if *generation == 1 && n == 2 {
                    // Full ring must NOT trigger re-registration.
                    super::ChannelSendOutcome::Full
                } else {
                    super::ChannelSendOutcome::Delivered
                }
            },
        )
        .expect("eager registration succeeds");
        let event = SagaChoreographyEvent::SagaCompleted {
            context: context("gate_step", 7501),
        };
        assert!(forward(&event), "Closed must re-register once and deliver");
        assert_eq!(reg_count.load(Ordering::SeqCst), 2);
        assert!(!forward(&event), "Full must fail without re-registering");
        assert_eq!(reg_count.load(Ordering::SeqCst), 2);
        assert!(forward(&event), "subsequent delivery uses reconnected gen 1");
        assert_eq!(reg_count.load(Ordering::SeqCst), 2);

        // Mutex forwarder (sync SPSC channel)
        let reg_count = Arc::new(AtomicUsize::new(0));
        let reg_c = Arc::clone(&reg_count);
        let forward_mutex = super::channel_forwarder_mutex(
            "sync_sup",
            false,
            move || Some(reg_c.fetch_add(1, Ordering::SeqCst)),
            |generation, _| {
                if *generation == 0 {
                    super::ChannelSendOutcome::Closed
                } else {
                    super::ChannelSendOutcome::Delivered
                }
            },
        )
        .expect("eager sync registration succeeds");
        assert!(
            forward_mutex(&event),
            "sync forwarder must re-register once on Closed and deliver"
        );
        assert_eq!(reg_count.load(Ordering::SeqCst), 2);
        assert!(forward_mutex(&event));
        assert_eq!(reg_count.load(Ordering::SeqCst), 2);
    }
}
