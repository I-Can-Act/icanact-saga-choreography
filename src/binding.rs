//! Fluent saga participant spawning and binding builders.

use icanact_core::local::FirehoseSubscription;
use icanact_core::local_async::{self, AsyncActor, AsyncActorRef};
use icanact_core::local_sync::{self, SyncActor, SyncActorRef};
use std::marker::PhantomData;
use std::sync::{Arc, Mutex};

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
    /// Underlying bus validation or subscription setup failed.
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
    actor_ref: &SyncActorRef<A>,
    channel_name: &str,
    capacity: usize,
    lazy: bool,
) -> Result<impl Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static, SagaBindError>
where
    A: SyncActor + Send + 'static,
    // Required by `icanact_core::local_sync::actor_ref::SyncActorRef::add_channel`.
    A::Contract: local_sync::contract::SupportsTell<A>,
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

fn async_channel_forwarder<A, C>(
    actor_ref: &AsyncActorRef<A>,
    channel_name: &str,
    capacity: usize,
    lazy: bool,
) -> Result<impl Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static, SagaBindError>
where
    A: AsyncActor + Send + 'static,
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
    actor_ref: &SyncActorRef<A>,
    map_event: F,
) -> impl Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static
where
    A: SyncActor + AllowsSagaTellIngress + Send + 'static,
    A::Contract: local_sync::contract::SupportsTell<A>,
    F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
{
    let actor_ref = actor_ref.clone();
    move |event: &SagaChoreographyEvent| {
        let delivered = actor_ref.try_tell(map_event(event.clone())).is_ok();
        if !delivered {
            log_forward_failure("tell", event);
        }
        delivered
    }
}

fn async_tell_forwarder<A, F>(
    actor_ref: &AsyncActorRef<A>,
    map_event: F,
) -> impl Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static
where
    A: AsyncActor + AllowsSagaTellIngress + Send + 'static,
    A::Contract: local_async::contract::SupportsTell<A>,
    F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
{
    let actor_ref = actor_ref.clone();
    move |event: &SagaChoreographyEvent| {
        let delivered = actor_ref.try_tell(map_event(event.clone())).is_ok();
        if !delivered {
            log_forward_failure("tell", event);
        }
        delivered
    }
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
            validate_topic(route.saga_type)?;
        } else {
            bus.validate_workflow_route(
                route.saga_type,
                &route.step_name,
                Some(&route.participant_id),
                Some(route.depends_on),
            )?;
        }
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
        let forward = Arc::clone(&forward);
        if route.step_name.is_empty() {
            bus.subscribe_checked_fn(route.saga_type, move |event| forward(event))
        } else {
            bus.subscribe_workflow_step_with_contract_fn(
                route.saga_type,
                &route.step_name,
                Some(&route.participant_id),
                Some(route.depends_on),
                move |event| forward(event),
            )
        }
    })
}

fn sync_workflow_routes<A: HasSagaWorkflowParticipants>() -> Vec<WorkflowRoute> {
    A::saga_workflows()
        .iter()
        .flat_map(|workflow| {
            let step_name: Box<str> = workflow.step_name().into();
            let participant_id = workflow.participant_id_owned();
            let depends_on = workflow.depends_on();
            workflow
                .saga_types()
                .iter()
                .map(move |saga_type| WorkflowRoute {
                    saga_type,
                    step_name: step_name.clone(),
                    participant_id: participant_id.clone(),
                    depends_on,
                })
        })
        .collect()
}

fn async_workflow_routes<A: HasAsyncSagaWorkflowParticipants>() -> Vec<WorkflowRoute> {
    A::async_saga_workflows()
        .iter()
        .flat_map(|workflow| {
            let step_name: Box<str> = workflow.step_name().into();
            let participant_id = workflow.participant_id_owned();
            let depends_on = workflow.depends_on();
            workflow
                .saga_types()
                .iter()
                .map(move |saga_type| WorkflowRoute {
                    saga_type,
                    step_name: step_name.clone(),
                    participant_id: participant_id.clone(),
                    depends_on,
                })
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

// === Fluent Spawn Builders ===

/// Builder returned by [`SagaChoreographyBus::spawn_sync`].
pub struct SyncSpawnBuilder<'a, A> {
    bus: &'a SagaChoreographyBus,
    actor: A,
    opts: local_sync::SpawnOpts,
}

impl<'a, A> SyncSpawnBuilder<'a, A>
where
    A: SyncActor + HasSagaParticipantSupport + Send + 'static,
{
    pub(crate) fn new(bus: &'a SagaChoreographyBus, actor: A) -> Self {
        Self {
            bus,
            actor,
            opts: local_sync::SpawnOpts::default(),
        }
    }

    /// Sets spawn options for the sync actor.
    #[must_use]
    pub fn spawn_opts(mut self, opts: local_sync::SpawnOpts) -> Self {
        self.opts = opts;
        self
    }

    /// Configures channel-based event delivery with the given name and capacity.
    #[must_use]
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
        SyncChannelSpawnBuilder {
            bus: self.bus,
            actor: self.actor,
            opts: self.opts,
            channel_name,
            capacity,
            mode: ChannelMode::Eager,
            _channel: PhantomData,
        }
    }

    /// Configures tell-based event delivery using `map_event`.
    #[must_use]
    pub fn tell<F>(self, map_event: F) -> SyncTellSpawnBuilder<'a, A, F>
    where
        A: AllowsSagaTellIngress,
        A::Contract: local_sync::contract::SupportsTell<A>,
        F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
    {
        SyncTellSpawnBuilder {
            bus: self.bus,
            actor: self.actor,
            opts: self.opts,
            map_event,
        }
    }
}

/// Channel-configured builder for spawning and binding a sync actor.
pub struct SyncChannelSpawnBuilder<'a, A, C> {
    bus: &'a SagaChoreographyBus,
    actor: A,
    opts: local_sync::SpawnOpts,
    channel_name: &'a str,
    capacity: usize,
    mode: ChannelMode,
    _channel: PhantomData<C>,
}

impl<'a, A, C> SyncChannelSpawnBuilder<'a, A, C>
where
    A: SyncActor + HasSagaParticipantSupport + Send + 'static,
    // Required by `icanact_core::local_sync::actor_ref::SyncActorRef::add_channel`.
    A::Contract: local_sync::contract::SupportsTell<A>,
    A::Channel: From<SagaParticipantChannel<C>> + Send + 'static,
    C: Send + 'static,
{
    /// Sets whether the channel is registered eagerly or lazily.
    #[must_use]
    pub fn mode(mut self, mode: ChannelMode) -> Self {
        self.mode = mode;
        self
    }

    /// Defers channel registration until the first delivered event.
    #[must_use]
    pub fn lazy(mut self) -> Self {
        self.mode = ChannelMode::Lazy;
        self
    }

    /// Sets spawn options for the sync actor.
    #[must_use]
    pub fn spawn_opts(mut self, opts: local_sync::SpawnOpts) -> Self {
        self.opts = opts;
        self
    }

    fn spawn_and_subscribe(
        mut self,
        routes: Vec<WorkflowRoute>,
    ) -> Result<(SyncActorHandle<A>, Vec<FirehoseSubscription>), SagaBindError> {
        validate_routes(self.bus, &routes)?;
        self.actor.saga_support_mut().attach_bus(self.bus.clone());
        let (actor_ref, handle) = local_sync::spawn_with_opts(self.actor, self.opts);
        let result = (|| {
            let forward = sync_channel_forwarder::<A, C>(
                &actor_ref,
                self.channel_name,
                self.capacity,
                self.mode.is_lazy(),
            )?;
            subscribe_routes(self.bus, routes, forward)
        })();
        match result {
            Ok(subs) => Ok(((actor_ref, handle), subs)),
            Err(err) => {
                handle.shutdown();
                Err(err)
            }
        }
    }

    /// Spawns the actor and subscribes all workflow participant routes declared by `A`.
    pub fn bind_workflow(
        self,
    ) -> Result<(SyncActorHandle<A>, Vec<FirehoseSubscription>), SagaBindError>
    where
        A: HasSagaWorkflowParticipants,
    {
        A::checked_saga_types()?;
        let routes = sync_workflow_routes::<A>();
        self.spawn_and_subscribe(routes)
    }

    /// Spawns the actor and subscribes the participant routes declared by `A`.
    pub fn bind_participant(
        self,
    ) -> Result<(SyncActorHandle<A>, Vec<FirehoseSubscription>), SagaBindError>
    where
        A: SagaParticipant,
    {
        let routes = participant_routes(
            self.actor.saga_types(),
            self.actor.step_name(),
            self.actor.participant_id_owned(),
            self.actor.depends_on(),
        );
        self.spawn_and_subscribe(routes)
    }
}

/// Tell-configured builder for spawning and binding a sync actor.
pub struct SyncTellSpawnBuilder<'a, A, F> {
    bus: &'a SagaChoreographyBus,
    actor: A,
    opts: local_sync::SpawnOpts,
    map_event: F,
}

impl<'a, A, F> SyncTellSpawnBuilder<'a, A, F>
where
    A: SyncActor + HasSagaParticipantSupport + AllowsSagaTellIngress + Send + 'static,
    A::Contract: local_sync::contract::SupportsTell<A>,
    F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
{
    /// Sets spawn options for the sync actor.
    #[must_use]
    pub fn spawn_opts(mut self, opts: local_sync::SpawnOpts) -> Self {
        self.opts = opts;
        self
    }

    fn spawn_and_subscribe(
        mut self,
        routes: Vec<WorkflowRoute>,
    ) -> Result<(SyncActorHandle<A>, Vec<FirehoseSubscription>), SagaBindError> {
        validate_routes(self.bus, &routes)?;
        self.actor.saga_support_mut().attach_bus(self.bus.clone());
        let (actor_ref, handle) = local_sync::spawn_with_opts(self.actor, self.opts);
        let forward = sync_tell_forwarder(&actor_ref, self.map_event);
        match subscribe_routes(self.bus, routes, forward) {
            Ok(subs) => Ok(((actor_ref, handle), subs)),
            Err(err) => {
                handle.shutdown();
                Err(err)
            }
        }
    }

    /// Spawns the actor and subscribes all workflow participant routes declared by `A`.
    pub fn bind_workflow(
        self,
    ) -> Result<(SyncActorHandle<A>, Vec<FirehoseSubscription>), SagaBindError>
    where
        A: HasSagaWorkflowParticipants,
    {
        A::checked_saga_types()?;
        let routes = sync_workflow_routes::<A>();
        self.spawn_and_subscribe(routes)
    }

    /// Spawns the actor and subscribes the participant routes declared by `A`.
    pub fn bind_participant(
        self,
    ) -> Result<(SyncActorHandle<A>, Vec<FirehoseSubscription>), SagaBindError>
    where
        A: SagaParticipant,
    {
        let routes = participant_routes(
            self.actor.saga_types(),
            self.actor.step_name(),
            self.actor.participant_id_owned(),
            self.actor.depends_on(),
        );
        self.spawn_and_subscribe(routes)
    }
}

/// Builder returned by [`SagaChoreographyBus::spawn_async`].
pub struct AsyncSpawnBuilder<'a, A> {
    bus: &'a SagaChoreographyBus,
    actor: A,
    opts: local_async::SpawnOpts,
}

impl<'a, A> AsyncSpawnBuilder<'a, A>
where
    A: AsyncActor + HasSagaParticipantSupport + Send + 'static,
{
    pub(crate) fn new(bus: &'a SagaChoreographyBus, actor: A) -> Self {
        Self {
            bus,
            actor,
            opts: local_async::SpawnOpts::default(),
        }
    }

    /// Sets spawn options for the async actor.
    #[must_use]
    pub fn spawn_opts(mut self, opts: local_async::SpawnOpts) -> Self {
        self.opts = opts;
        self
    }

    /// Configures channel-based event delivery with the given name and capacity.
    #[must_use]
    pub fn channel<C>(
        self,
        channel_name: &'a str,
        capacity: usize,
    ) -> AsyncChannelSpawnBuilder<'a, A, C>
    where
        A::Channel: From<SagaParticipantChannel<C>> + Send + 'static,
        C: Send + 'static,
    {
        AsyncChannelSpawnBuilder {
            bus: self.bus,
            actor: self.actor,
            opts: self.opts,
            channel_name,
            capacity,
            mode: ChannelMode::Eager,
            _channel: PhantomData,
        }
    }

    /// Configures tell-based event delivery using `map_event`.
    #[must_use]
    pub fn tell<F>(self, map_event: F) -> AsyncTellSpawnBuilder<'a, A, F>
    where
        A: AllowsSagaTellIngress,
        A::Contract: local_async::contract::SupportsTell<A>,
        F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
    {
        AsyncTellSpawnBuilder {
            bus: self.bus,
            actor: self.actor,
            opts: self.opts,
            map_event,
        }
    }
}

/// Channel-configured builder for spawning and binding an async actor.
pub struct AsyncChannelSpawnBuilder<'a, A, C> {
    bus: &'a SagaChoreographyBus,
    actor: A,
    opts: local_async::SpawnOpts,
    channel_name: &'a str,
    capacity: usize,
    mode: ChannelMode,
    _channel: PhantomData<C>,
}

impl<'a, A, C> AsyncChannelSpawnBuilder<'a, A, C>
where
    A: AsyncActor + HasSagaParticipantSupport + Send + 'static,
    A::Channel: From<SagaParticipantChannel<C>> + Send + 'static,
    C: Send + 'static,
{
    /// Sets whether the channel is registered eagerly or lazily.
    #[must_use]
    pub fn mode(mut self, mode: ChannelMode) -> Self {
        self.mode = mode;
        self
    }

    /// Defers channel registration until the first delivered event.
    #[must_use]
    pub fn lazy(mut self) -> Self {
        self.mode = ChannelMode::Lazy;
        self
    }

    /// Sets spawn options for the async actor.
    #[must_use]
    pub fn spawn_opts(mut self, opts: local_async::SpawnOpts) -> Self {
        self.opts = opts;
        self
    }

    async fn spawn_and_subscribe(
        mut self,
        routes: Vec<WorkflowRoute>,
    ) -> Result<(AsyncActorHandle<A>, Vec<FirehoseSubscription>), SagaBindError> {
        validate_routes(self.bus, &routes)?;
        self.actor.saga_support_mut().attach_bus(self.bus.clone());
        let (actor_ref, handle) = local_async::spawn_with_opts(self.actor, self.opts).await;
        let result = (|| {
            let forward = async_channel_forwarder::<A, C>(
                &actor_ref,
                self.channel_name,
                self.capacity,
                self.mode.is_lazy(),
            )?;
            subscribe_routes(self.bus, routes, forward)
        })();
        match result {
            Ok(subs) => Ok(((actor_ref, handle), subs)),
            Err(err) => {
                handle.shutdown().await;
                Err(err)
            }
        }
    }

    /// Spawns the actor and subscribes all workflow participant routes declared by `A`.
    pub async fn bind_workflow(
        self,
    ) -> Result<(AsyncActorHandle<A>, Vec<FirehoseSubscription>), SagaBindError>
    where
        A: HasAsyncSagaWorkflowParticipants,
    {
        A::checked_saga_types()?;
        let routes = async_workflow_routes::<A>();
        self.spawn_and_subscribe(routes).await
    }

    /// Spawns the actor and subscribes the participant routes declared by `A`.
    pub async fn bind_participant(
        self,
    ) -> Result<(AsyncActorHandle<A>, Vec<FirehoseSubscription>), SagaBindError>
    where
        A: AsyncSagaParticipant,
    {
        let routes = participant_routes(
            self.actor.saga_types(),
            self.actor.step_name(),
            self.actor.participant_id_owned(),
            self.actor.depends_on(),
        );
        self.spawn_and_subscribe(routes).await
    }
}

/// Tell-configured builder for spawning and binding an async actor.
pub struct AsyncTellSpawnBuilder<'a, A, F> {
    bus: &'a SagaChoreographyBus,
    actor: A,
    opts: local_async::SpawnOpts,
    map_event: F,
}

impl<'a, A, F> AsyncTellSpawnBuilder<'a, A, F>
where
    A: AsyncActor + HasSagaParticipantSupport + AllowsSagaTellIngress + Send + 'static,
    A::Contract: local_async::contract::SupportsTell<A>,
    F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
{
    /// Sets spawn options for the async actor.
    #[must_use]
    pub fn spawn_opts(mut self, opts: local_async::SpawnOpts) -> Self {
        self.opts = opts;
        self
    }

    async fn spawn_and_subscribe(
        mut self,
        routes: Vec<WorkflowRoute>,
    ) -> Result<(AsyncActorHandle<A>, Vec<FirehoseSubscription>), SagaBindError> {
        validate_routes(self.bus, &routes)?;
        self.actor.saga_support_mut().attach_bus(self.bus.clone());
        let (actor_ref, handle) = local_async::spawn_with_opts(self.actor, self.opts).await;
        let forward = async_tell_forwarder(&actor_ref, self.map_event);
        match subscribe_routes(self.bus, routes, forward) {
            Ok(subs) => Ok(((actor_ref, handle), subs)),
            Err(err) => {
                handle.shutdown().await;
                Err(err)
            }
        }
    }

    /// Spawns the actor and subscribes all workflow participant routes declared by `A`.
    pub async fn bind_workflow(
        self,
    ) -> Result<(AsyncActorHandle<A>, Vec<FirehoseSubscription>), SagaBindError>
    where
        A: HasAsyncSagaWorkflowParticipants,
    {
        A::checked_saga_types()?;
        let routes = async_workflow_routes::<A>();
        self.spawn_and_subscribe(routes).await
    }

    /// Spawns the actor and subscribes the participant routes declared by `A`.
    pub async fn bind_participant(
        self,
    ) -> Result<(AsyncActorHandle<A>, Vec<FirehoseSubscription>), SagaBindError>
    where
        A: AsyncSagaParticipant,
    {
        let routes = participant_routes(
            self.actor.saga_types(),
            self.actor.step_name(),
            self.actor.participant_id_owned(),
            self.actor.depends_on(),
        );
        self.spawn_and_subscribe(routes).await
    }
}

// === Fluent Bind Builders (pre-spawned actor refs) ===

/// Builder returned by [`SagaChoreographyBus::bind_sync`].
pub struct SyncBindBuilder<'a, A: SyncActor> {
    bus: &'a SagaChoreographyBus,
    actor_ref: &'a SyncActorRef<A>,
}

impl<'a, A> SyncBindBuilder<'a, A>
where
    A: SyncActor + Send + 'static,
{
    pub(crate) fn new(bus: &'a SagaChoreographyBus, actor_ref: &'a SyncActorRef<A>) -> Self {
        Self { bus, actor_ref }
    }

    /// Configures channel-based event delivery with the given name and capacity.
    #[must_use]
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
        SyncChannelBindBuilder {
            bus: self.bus,
            actor_ref: self.actor_ref,
            channel_name,
            capacity,
            mode: ChannelMode::Eager,
            _channel: PhantomData,
        }
    }

    /// Configures tell-based event delivery using `map_event`.
    #[must_use]
    pub fn tell<F>(self, map_event: F) -> SyncTellBindBuilder<'a, A, F>
    where
        A: AllowsSagaTellIngress,
        A::Contract: local_sync::contract::SupportsTell<A>,
        F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
    {
        SyncTellBindBuilder {
            bus: self.bus,
            actor_ref: self.actor_ref,
            map_event,
        }
    }
}

/// Channel-configured builder for binding a pre-spawned sync actor ref.
pub struct SyncChannelBindBuilder<'a, A: SyncActor, C> {
    bus: &'a SagaChoreographyBus,
    actor_ref: &'a SyncActorRef<A>,
    channel_name: &'a str,
    capacity: usize,
    mode: ChannelMode,
    _channel: PhantomData<C>,
}

impl<'a, A, C> SyncChannelBindBuilder<'a, A, C>
where
    A: SyncActor + Send + 'static,
    // Required by `icanact_core::local_sync::actor_ref::SyncActorRef::add_channel`.
    A::Contract: local_sync::contract::SupportsTell<A>,
    A::Channel: From<SagaParticipantChannel<C>> + Send + 'static,
    C: Send + 'static,
{
    /// Sets whether the channel is registered eagerly or lazily.
    #[must_use]
    pub fn mode(mut self, mode: ChannelMode) -> Self {
        self.mode = mode;
        self
    }

    /// Defers channel registration until the first delivered event.
    #[must_use]
    pub fn lazy(mut self) -> Self {
        self.mode = ChannelMode::Lazy;
        self
    }

    /// Subscribes all workflow participant routes declared by `A`.
    pub fn bind_workflow(self) -> Result<Vec<FirehoseSubscription>, SagaBindError>
    where
        A: HasSagaWorkflowParticipants,
    {
        A::checked_saga_types()?;
        let routes = sync_workflow_routes::<A>();
        validate_routes(self.bus, &routes)?;
        let forward = sync_channel_forwarder::<A, C>(
            self.actor_ref,
            self.channel_name,
            self.capacity,
            self.mode.is_lazy(),
        )?;
        subscribe_routes(self.bus, routes, forward)
    }

    /// Subscribes the actor to events for each unique topic in `saga_types`.
    pub fn bind_participant(
        self,
        saga_types: &[&str],
    ) -> Result<Vec<FirehoseSubscription>, SagaBindError> {
        validate_saga_types(saga_types)?;
        let forward = sync_channel_forwarder::<A, C>(
            self.actor_ref,
            self.channel_name,
            self.capacity,
            self.mode.is_lazy(),
        )?;
        subscribe_saga_types(self.bus, saga_types, forward)
    }
}

/// Tell-configured builder for binding a pre-spawned sync actor ref.
pub struct SyncTellBindBuilder<'a, A: SyncActor, F> {
    bus: &'a SagaChoreographyBus,
    actor_ref: &'a SyncActorRef<A>,
    map_event: F,
}

impl<'a, A, F> SyncTellBindBuilder<'a, A, F>
where
    A: SyncActor + AllowsSagaTellIngress + Send + 'static,
    A::Contract: local_sync::contract::SupportsTell<A>,
    F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
{
    /// Subscribes all workflow participant routes declared by `A`.
    pub fn bind_workflow(self) -> Result<Vec<FirehoseSubscription>, SagaBindError>
    where
        A: HasSagaWorkflowParticipants,
    {
        A::checked_saga_types()?;
        let routes = sync_workflow_routes::<A>();
        validate_routes(self.bus, &routes)?;
        let forward = sync_tell_forwarder(self.actor_ref, self.map_event);
        subscribe_routes(self.bus, routes, forward)
    }

    /// Subscribes the actor to events for each unique topic in `saga_types`.
    pub fn bind_participant(
        self,
        saga_types: &[&str],
    ) -> Result<Vec<FirehoseSubscription>, SagaBindError> {
        validate_saga_types(saga_types)?;
        let forward = sync_tell_forwarder(self.actor_ref, self.map_event);
        subscribe_saga_types(self.bus, saga_types, forward)
    }
}

/// Builder returned by [`SagaChoreographyBus::bind_async`].
pub struct AsyncBindBuilder<'a, A: AsyncActor> {
    bus: &'a SagaChoreographyBus,
    actor_ref: &'a AsyncActorRef<A>,
}

impl<'a, A> AsyncBindBuilder<'a, A>
where
    A: AsyncActor + Send + 'static,
{
    pub(crate) fn new(bus: &'a SagaChoreographyBus, actor_ref: &'a AsyncActorRef<A>) -> Self {
        Self { bus, actor_ref }
    }

    /// Configures channel-based event delivery with the given name and capacity.
    #[must_use]
    pub fn channel<C>(
        self,
        channel_name: &'a str,
        capacity: usize,
    ) -> AsyncChannelBindBuilder<'a, A, C>
    where
        A::Channel: From<SagaParticipantChannel<C>> + Send + 'static,
        C: Send + 'static,
    {
        AsyncChannelBindBuilder {
            bus: self.bus,
            actor_ref: self.actor_ref,
            channel_name,
            capacity,
            mode: ChannelMode::Eager,
            _channel: PhantomData,
        }
    }

    /// Configures tell-based event delivery using `map_event`.
    #[must_use]
    pub fn tell<F>(self, map_event: F) -> AsyncTellBindBuilder<'a, A, F>
    where
        A: AllowsSagaTellIngress,
        A::Contract: local_async::contract::SupportsTell<A>,
        F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
    {
        AsyncTellBindBuilder {
            bus: self.bus,
            actor_ref: self.actor_ref,
            map_event,
        }
    }
}

/// Channel-configured builder for binding a pre-spawned async actor ref.
pub struct AsyncChannelBindBuilder<'a, A: AsyncActor, C> {
    bus: &'a SagaChoreographyBus,
    actor_ref: &'a AsyncActorRef<A>,
    channel_name: &'a str,
    capacity: usize,
    mode: ChannelMode,
    _channel: PhantomData<C>,
}

impl<'a, A, C> AsyncChannelBindBuilder<'a, A, C>
where
    A: AsyncActor + Send + 'static,
    A::Channel: From<SagaParticipantChannel<C>> + Send + 'static,
    C: Send + 'static,
{
    /// Sets whether the channel is registered eagerly or lazily.
    #[must_use]
    pub fn mode(mut self, mode: ChannelMode) -> Self {
        self.mode = mode;
        self
    }

    /// Defers channel registration until the first delivered event.
    #[must_use]
    pub fn lazy(mut self) -> Self {
        self.mode = ChannelMode::Lazy;
        self
    }

    /// Subscribes all workflow participant routes declared by `A`.
    pub fn bind_workflow(self) -> Result<Vec<FirehoseSubscription>, SagaBindError>
    where
        A: HasAsyncSagaWorkflowParticipants,
    {
        A::checked_saga_types()?;
        let routes = async_workflow_routes::<A>();
        validate_routes(self.bus, &routes)?;
        let forward = async_channel_forwarder::<A, C>(
            self.actor_ref,
            self.channel_name,
            self.capacity,
            self.mode.is_lazy(),
        )?;
        subscribe_routes(self.bus, routes, forward)
    }

    /// Subscribes the actor to events for each unique topic in `saga_types`.
    pub fn bind_participant(
        self,
        saga_types: &[&str],
    ) -> Result<Vec<FirehoseSubscription>, SagaBindError> {
        validate_saga_types(saga_types)?;
        let forward = async_channel_forwarder::<A, C>(
            self.actor_ref,
            self.channel_name,
            self.capacity,
            self.mode.is_lazy(),
        )?;
        subscribe_saga_types(self.bus, saga_types, forward)
    }
}

/// Tell-configured builder for binding a pre-spawned async actor ref.
pub struct AsyncTellBindBuilder<'a, A: AsyncActor, F> {
    bus: &'a SagaChoreographyBus,
    actor_ref: &'a AsyncActorRef<A>,
    map_event: F,
}

impl<'a, A, F> AsyncTellBindBuilder<'a, A, F>
where
    A: AsyncActor + AllowsSagaTellIngress + Send + 'static,
    A::Contract: local_async::contract::SupportsTell<A>,
    F: Fn(SagaChoreographyEvent) -> A::Tell + Send + Sync + 'static,
{
    /// Subscribes all workflow participant routes declared by `A`.
    pub fn bind_workflow(self) -> Result<Vec<FirehoseSubscription>, SagaBindError>
    where
        A: HasAsyncSagaWorkflowParticipants,
    {
        A::checked_saga_types()?;
        let routes = async_workflow_routes::<A>();
        validate_routes(self.bus, &routes)?;
        let forward = async_tell_forwarder(self.actor_ref, self.map_event);
        subscribe_routes(self.bus, routes, forward)
    }

    /// Subscribes the actor to events for each unique topic in `saga_types`.
    pub fn bind_participant(
        self,
        saga_types: &[&str],
    ) -> Result<Vec<FirehoseSubscription>, SagaBindError> {
        validate_saga_types(saga_types)?;
        let forward = async_tell_forwarder(self.actor_ref, self.map_event);
        subscribe_saga_types(self.bus, saga_types, forward)
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        CompensationError, DependencySpec, HasSagaWorkflowParticipants, SagaChoreographyBus,
        SagaChoreographyEvent, SagaContext, SagaId, SagaParticipant, SagaWorkflowParticipant,
        StepError, StepOutput, define_saga_workflow_contract,
    };
    use icanact_core::local_sync::{self, SyncActor};

    use super::{ChannelMode, SagaBindError, SagaParticipantChannel};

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
        bus.attach_terminal_resolver_for_contract::<BindingWorkflowContract>("binding-resolver")
            .expect("terminal resolver should attach");
        let (actor_ref, handle) = local_sync::spawn(BindingActor::default());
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

        assert!(
            bus.take_terminal_outcome_for_run(&start_ctx).is_none(),
            "workflow bindings supply live step routes"
        );

        for sub in subs {
            let _ = bus.unsubscribe(sub);
        }
        handle.shutdown();
    }

    #[test]
    fn lazy_workflow_binding_does_not_require_eager_channel_registration() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<BindingWorkflowContract>()
            .expect("workflow contract registration should succeed");
        let actor_ref = icanact_core::SyncActorRef::<BindingActor>::new_unset();

        let subs = bus
            .bind_sync(&actor_ref)
            .channel::<()>("saga", 8)
            .lazy()
            .bind_workflow()
            .expect("lazy workflow binding should not require the channel lane yet");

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
        bus.attach_terminal_resolver_for_contract::<BindingWorkflowContract>("binding-resolver")
            .expect("terminal resolver should attach");
        let actor_ref = icanact_core::SyncActorRef::<BindingActor>::new_unset();
        let subs = bus
            .bind_sync(&actor_ref)
            .channel::<()>("saga", 1)
            .lazy()
            .bind_workflow()
            .expect("lazy workflow binding should not require channel lane yet");

        let err = bus
            .publish_strict(SagaChoreographyEvent::SagaStarted {
                context: context("gate_step", 7004),
                payload: Vec::new(),
            })
            .expect_err("unset lazy channel must not count as delivered");

        assert!(
            matches!(
                err,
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
        let err = bus
            .bind_sync(&actor_ref)
            .channel::<()>("saga", 8)
            .bind_workflow()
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
            bus.attach_terminal_resolver_for_contract::<BindingWorkflowContract>("receipts")
                .unwrap();
            let actor = BindingActor::default();
            let received = actor.0.clone();
            let (actor_ref, handle) = local_sync::spawn(actor);
            let subs = match variant {
                0 => bus
                    .bind_sync(&actor_ref)
                    .channel::<()>("saga", 0)
                    .bind_workflow(),
                1 => bus
                    .bind_sync(&actor_ref)
                    .channel::<()>("saga", 0)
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
            bus.bind_sync(&actor_ref)
                .channel::<()>("saga", 0)
                .bind_participant(&["binding_test"])
                .is_err()
        );
    }

    #[tokio::test]
    async fn ask_only_async_actor_binds_channel_without_supports_tell() {
        use icanact_core::local_async::{self, AsyncActor};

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
            async fn handle_channel(
                &mut self,
                _channel_id: local_async::ChannelId,
                _msg: Self::Channel,
            ) {
            }
        }

        let bus = SagaChoreographyBus::new();
        let (actor_ref, handle) = local_async::spawn(AskOnlyAsyncActor).await;
        let subs = bus
            .bind_async(&actor_ref)
            .channel::<()>("saga", 4)
            .bind_participant(&["binding_test"])
            .expect("ask-only async actor must bind channel without SupportsTell");
        assert_eq!(subs.len(), 1);
        for sub in subs {
            bus.unsubscribe(sub);
        }
        handle.shutdown().await;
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
                0 => bus
                    .bind_async(&actor_ref)
                    .channel::<()>("saga", 0)
                    .bind_participant(&["binding_test"]),
                1 => bus
                    .bind_async(&actor_ref)
                    .channel::<()>("saga", 0)
                    .lazy()
                    .bind_participant(&["binding_test"]),
                _ => bus
                    .bind_async(&actor_ref)
                    .tell(|_| TestTell)
                    .bind_participant(&["binding_test"]),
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
        let err = bus
            .bind_sync(&actor_ref)
            .channel::<()>("saga", 4)
            .bind_participant(&["binding_test", "bad topic"])
            .expect_err("invalid topic must return Err without panicking");
        assert!(matches!(
            err,
            SagaBindError::BusSetup(crate::bus::SagaBusSetupError::InvalidTopic(_))
        ));

        let err = BadTopicActor::checked_saga_types()
            .expect_err("invalid workflow saga_type must return Err");
        assert!(matches!(
            err,
            SagaBindError::BusSetup(crate::bus::SagaBusSetupError::InvalidTopic(_))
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
        let ((_actor_ref, handle), subs) = bus
            .spawn_async(actor)
            .channel::<()>("saga", 8)
            .bind_workflow()
            .await
            .expect("spawn_async workflow channel bind should succeed");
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
    fn spawn_sync_workflow_channel_works() {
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
        let ((_actor_ref, handle), subs) = bus
            .spawn_sync(actor)
            .channel::<()>("saga", 8)
            .bind_workflow()
            .expect("spawn_sync workflow channel bind should succeed");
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
    fn spawn_sync_prevalidates_contract_before_running_on_start() {
        use crate::{HasSagaParticipantSupport, InMemoryParticipantStore, SagaParticipantSupport};
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };

        struct SideEffectActor {
            saga: SagaParticipantSupport<InMemoryParticipantStore>,
            started: Arc<AtomicBool>,
        }
        impl HasSagaParticipantSupport for SideEffectActor {
            type Store = InMemoryParticipantStore;
            fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
                &self.saga
            }
            fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
                &mut self.saga
            }
        }
        impl SyncActor for SideEffectActor {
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
            fn handle_channel(&mut self, _channel_id: local_sync::ChannelId, _msg: Self::Channel) {}
        }
        struct BadDepWf;
        static BAD_DEP_WF: BadDepWf = BadDepWf;
        static BAD_DEP_WFS: [&'static dyn SagaWorkflowParticipant<SideEffectActor>; 1] =
            [&BAD_DEP_WF];
        impl SagaWorkflowParticipant<SideEffectActor> for BadDepWf {
            fn step_name(&self) -> &'static str {
                "gate_step"
            }
            fn saga_types(&self) -> &[&'static str] {
                &["binding_test"]
            }
            fn depends_on(&self) -> DependencySpec {
                DependencySpec::After("missing")
            }
            fn execute_step(
                &self,
                _actor: &mut SideEffectActor,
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
                _actor: &mut SideEffectActor,
                _context: &SagaContext,
                _compensation_data: &[u8],
            ) -> Result<crate::CompensationOutput, CompensationError> {
                Ok(crate::CompensationOutput::Completed)
            }
        }
        impl HasSagaWorkflowParticipants for SideEffectActor {
            fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
                &BAD_DEP_WFS
            }
        }

        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<BindingWorkflowContract>()
            .unwrap();
        let started = Arc::new(AtomicBool::new(false));
        let actor = SideEffectActor {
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
        assert!(
            !started.load(Ordering::SeqCst),
            "invalid binding must never spawn actor or execute on_start"
        );
    }

    #[test]
    fn workflow_binding_rejects_depends_on_mismatch_in_both_orders() {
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
        let err = bus
            .bind_sync(&actor_ref)
            .channel::<()>("saga", 4)
            .bind_workflow()
            .expect_err("contract-first bind must reject depends_on mismatch");
        assert!(matches!(
            err,
            SagaBindError::BusSetup(crate::bus::SagaBusSetupError::StepDependencyMismatch { .. })
        ));
        handle.shutdown();

        // Order 2: binding registered before contract.
        let bus = SagaChoreographyBus::new();
        let (actor_ref, handle) = local_sync::spawn(MismatchedActor);
        let subs = bus
            .bind_sync(&actor_ref)
            .channel::<()>("saga", 4)
            .bind_workflow()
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
    fn spawn_sync_participant_channel_attaches_bus() {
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
        impl SagaParticipant for ParticipantActor {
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
            ) -> Result<crate::CompensationOutput, CompensationError> {
                Ok(crate::CompensationOutput::Completed)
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
        let ((actor_ref, handle), subs) = bus
            .spawn_sync(actor)
            .channel::<()>("saga", 4)
            .mode(ChannelMode::Eager)
            .bind_participant()
            .expect("spawn_sync participant channel bind should succeed");
        assert!(actor_ref.ask(true).expect("bus should be attached"));
        assert_eq!(subs.len(), 1);
        for sub in subs {
            bus.unsubscribe(sub);
        }
        handle.shutdown();
    }

    #[tokio::test]
    async fn spawn_async_participant_channel_attaches_bus() {
        use crate::{
            AsyncSagaParticipant, HasSagaParticipantSupport, InMemoryParticipantStore,
            SagaBoxFuture, SagaParticipantSupport,
        };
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
        impl AsyncSagaParticipant for AsyncParticipantActor {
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
            ) -> SagaBoxFuture<'a, Result<crate::CompensationOutput, CompensationError>>
            {
                Box::pin(async { Ok(crate::CompensationOutput::Completed) })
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
        let ((actor_ref, handle), subs) = bus
            .spawn_async(actor)
            .channel::<()>("saga", 4)
            .mode(ChannelMode::Eager)
            .bind_participant()
            .await
            .expect("spawn_async participant channel bind should succeed");
        assert!(actor_ref.ask(true).await.expect("bus should be attached"));
        assert_eq!(subs.len(), 1);
        for sub in subs {
            bus.unsubscribe(sub);
        }
        handle.shutdown().await;
    }
}
