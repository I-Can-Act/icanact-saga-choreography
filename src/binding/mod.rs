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

/// Crate-constructed capability wrapper confirming that a choreography event crossed
/// the bus's tell-ingress boundary.
///
/// External callers holding a `SyncActorRef<A>` or `AsyncActorRef<A>` cannot
/// construct a `SagaTellEnvelope` in production builds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SagaTellEnvelope(pub(crate) SagaChoreographyEvent);

impl SagaTellEnvelope {
    pub(crate) fn new(event: SagaChoreographyEvent) -> Self {
        Self(event)
    }

    /// Returns a read-only reference to the wrapped choreography event.
    #[must_use]
    pub fn event(&self) -> &SagaChoreographyEvent {
        &self.0
    }

    /// Returns the saga context carried by the wrapped event.
    #[must_use]
    pub fn context(&self) -> &crate::SagaContext {
        self.0.context()
    }

    pub(crate) fn into_event(self) -> SagaChoreographyEvent {
        self.0
    }

    /// Constructs a [`SagaTellEnvelope`] directly for unit or integration tests.
    #[cfg(any(test, feature = "test-harness"))]
    #[must_use]
    pub fn for_testing(event: SagaChoreographyEvent) -> Self {
        Self(event)
    }
}

/// RAII guard owning a spawned actor handle and its saga bus subscriptions.
///
/// Dropping this guard unsubscribes all owned subscriptions from the bus and
/// stops the spawned actor (sync: `shutdown()`, async: `abort()`).
/// Call [`Self::into_parts`] or [`Self::unsubscribe`] to detach the handle so
/// it remains running.
#[must_use = "dropping SagaBoundParticipant unsubscribes and stops the participant"]
pub struct SagaBoundParticipant<H> {
    bus: Option<SagaChoreographyBus>,
    handle: Option<H>,
    subscriptions: Vec<FirehoseSubscription>,
    stop_on_drop: fn(H),
}

impl<H> SagaBoundParticipant<H> {
    pub(crate) fn new(
        bus: SagaChoreographyBus,
        handle: H,
        subscriptions: Vec<FirehoseSubscription>,
        stop_on_drop: fn(H),
    ) -> Self {
        Self {
            bus: Some(bus),
            handle: Some(handle),
            subscriptions,
            stop_on_drop,
        }
    }

    fn unsubscribe_all(&mut self) {
        if let Some(bus) = self.bus.take() {
            for subscription in self.subscriptions.drain(..) {
                bus.unsubscribe(subscription);
            }
        }
    }

    /// Returns a shared reference to the underlying actor handle.
    #[must_use]
    pub fn handle(&self) -> &H {
        self.handle
            .as_ref()
            .expect("SagaBoundParticipant handle present until consumed")
    }

    /// Returns the bus subscriptions owned by this guard.
    #[must_use]
    pub fn subscriptions(&self) -> &[FirehoseSubscription] {
        &self.subscriptions
    }

    /// Detaches and returns the underlying handle and subscriptions without unsubscribing
    /// or stopping the actor.
    #[must_use]
    pub fn into_parts(mut self) -> (H, Vec<FirehoseSubscription>) {
        self.bus = None;
        let handle = self
            .handle
            .take()
            .expect("SagaBoundParticipant handle present until consumed");
        let subscriptions = std::mem::take(&mut self.subscriptions);
        (handle, subscriptions)
    }

    /// Unsubscribes all owned subscriptions from the bus and returns the underlying handle
    /// without stopping the actor.
    #[must_use]
    pub fn unsubscribe(mut self) -> H {
        self.unsubscribe_all();
        self.handle
            .take()
            .expect("SagaBoundParticipant handle present until consumed")
    }
}

impl<H> Drop for SagaBoundParticipant<H> {
    fn drop(&mut self) {
        self.unsubscribe_all();
        if let Some(handle) = self.handle.take() {
            (self.stop_on_drop)(handle);
        }
    }
}

impl<A: SyncActor> SagaBoundParticipant<SyncActorHandle<A>> {
    /// Returns a cloned reference to the underlying synchronous actor.
    #[must_use]
    pub fn actor_ref(&self) -> SyncActorRef<A> {
        self.handle().0.clone()
    }

    /// Unsubscribes all owned subscriptions from the bus and shuts down the sync actor.
    pub fn shutdown(mut self) {
        self.unsubscribe_all();
        if let Some((_, handle)) = self.handle.take() {
            handle.shutdown();
        }
    }
}

impl<A: AsyncActor> SagaBoundParticipant<AsyncActorHandle<A>> {
    /// Returns a cloned reference to the underlying asynchronous actor.
    #[must_use]
    pub fn actor_ref(&self) -> AsyncActorRef<A> {
        self.handle().0.clone()
    }

    /// Unsubscribes all owned subscriptions from the bus and gracefully shuts down the async actor.
    ///
    /// Cancelling the returned future still aborts the underlying actor task.
    pub async fn shutdown(mut self) {
        self.unsubscribe_all();
        if let Some((_, handle)) = self.handle.take() {
            handle.abort_on_drop().shutdown().await;
        }
    }
}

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
    #[error("duplicate live participant store namespace `{namespace}` in env `{env_id}`")]
    DuplicateParticipantNamespace {
        /// Environment identifier owning the durable store.
        env_id: Box<str>,
        /// Durable participant namespace / key.
        namespace: Box<str>,
    },
    /// The participant actor is attached to a different saga choreography bus instance.
    #[error("participant actor is attached to a different saga bus instance")]
    BusMismatch,
    /// The participant actor does not have a saga choreography bus attached.
    #[error("participant actor does not have a saga bus attached")]
    BusNotAttached,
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

// `Sync` senders (e.g. `local_async::ChannelSender`) use a `RwLock<(u64, Option<S>)>`:
// steady-state sends take only a shared `read()` lock (zero mutex bottleneck),
// upgrading to the serialized `registrar` slow path only on lazy initialization or
// when a supervised actor restart closes the previous channel lane. The generation
// counter enables double-checked locking so concurrent slow-path entrants reuse
// a single fresh registration instead of triggering duplicate-channel rejection.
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
    let slot = RwLock::new((0u64, initial));
    let registrar = Mutex::new(register);
    let channel_name: Box<str> = channel_name.into();
    Ok(move |event: &SagaChoreographyEvent| {
        let cloned = event.clone();
        // Fast path: concurrent shared read.
        let (observed_gen, outcome) = {
            let guard = read_or_recover(&slot);
            let outcome = guard
                .1
                .as_ref()
                .map(|sender| deliver(sender, cloned.clone()));
            (guard.0, outcome)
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
        let (current_gen, refreshed_outcome) = {
            let guard = read_or_recover(&slot);
            if guard.0 != observed_gen {
                let outcome = guard
                    .1
                    .as_ref()
                    .map(|sender| deliver(sender, cloned.clone()));
                (guard.0, Some(outcome))
            } else {
                (guard.0, None)
            }
        };
        if let Some(refreshed) = refreshed_outcome {
            match refreshed {
                Some(ChannelSendOutcome::Delivered) => return true,
                Some(ChannelSendOutcome::Full) => {
                    log_forward_failure(&channel_name, event, "channel_full");
                    return false;
                }
                Some(ChannelSendOutcome::Closed) | None => {}
            }
        }
        // Drop any stale closed sender before calling `reg()` so capacity-bounded
        // lane registries can recycle its slot during re-registration.
        let stale = {
            let mut guard = write_or_recover(&slot);
            if guard.0 == current_gen {
                guard.1.take()
            } else {
                None
            }
        };
        drop(stale);
        let Some(fresh) = reg() else {
            let mut guard = write_or_recover(&slot);
            if guard.0 == current_gen {
                guard.1 = None;
            }
            drop(guard);
            let closed = match refreshed_outcome {
                Some(inner) => matches!(inner, Some(ChannelSendOutcome::Closed)),
                None => matches!(outcome, Some(ChannelSendOutcome::Closed)),
            };
            let reason = if closed {
                "channel_closed"
            } else {
                "registration_failed"
            };
            log_forward_failure(&channel_name, event, reason);
            return false;
        };
        let retry = deliver(&fresh, cloned);
        {
            let mut guard = write_or_recover(&slot);
            guard.0 = guard.0.wrapping_add(1);
            guard.1 = Some(fresh);
        }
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
        |sender, event| match sender
            .try_send_classified(SagaParticipantChannel::<C>::Saga(event).into())
        {
            Ok(()) => ChannelSendOutcome::Delivered,
            Err(local_sync::ChannelTrySendError::Full(_)) => ChannelSendOutcome::Full,
            Err(local_sync::ChannelTrySendError::Closed(_)) => ChannelSendOutcome::Closed,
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
    F: Fn(SagaTellEnvelope) -> A::Tell + Send + Sync + 'static,
{
    let actor_ref = actor_ref.clone();
    move |event: &SagaChoreographyEvent| {
        let delivered = actor_ref
            .try_tell(map_event(SagaTellEnvelope::new(event.clone())))
            .is_ok();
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
    F: Fn(SagaTellEnvelope) -> A::Tell + Send + Sync + 'static,
{
    let actor_ref = actor_ref.clone();
    move |event: &SagaChoreographyEvent| {
        let delivered = actor_ref
            .try_tell(map_event(SagaTellEnvelope::new(event.clone())))
            .is_ok();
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
) -> Result<SagaBoundParticipant<SyncActorHandle<A>>, SagaBindError>
where
    A: SyncActor + HasSagaParticipantSupport + Send + 'static,
    F: Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static,
{
    validate_routes(bus, &routes)?;
    actor.saga_support_mut().try_attach_bus(bus.clone())?;
    let (actor_ref, handle) = local_sync::spawn_with_opts(actor, opts);
    let result = make_forwarder(&actor_ref).and_then(|fwd| subscribe_routes(bus, routes, fwd));
    match result {
        Ok(subs) => Ok(SagaBoundParticipant::new(
            bus.clone(),
            (actor_ref, handle),
            subs,
            |(_, handle)| handle.shutdown(),
        )),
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
) -> Result<SagaBoundParticipant<AsyncActorHandle<A>>, SagaBindError>
where
    A: AsyncActor + HasSagaParticipantSupport + Send + 'static,
    F: Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static,
{
    validate_routes(bus, &routes)?;
    actor.saga_support_mut().try_attach_bus(bus.clone())?;
    let (actor_ref, handle) = local_async::spawn_with_opts(actor, opts).await;
    let result = make_forwarder(&actor_ref).and_then(|fwd| subscribe_routes(bus, routes, fwd));
    match result {
        Ok(subs) => Ok(SagaBoundParticipant::new(
            bus.clone(),
            (actor_ref, handle),
            subs,
            |(_, handle)| handle.abort(),
        )),
        Err(err) => {
            handle.abort_on_drop().shutdown().await;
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

impl<'a, R, D> BindBuilder<'a, R, D> {
    /// Verifies that `actor` has this exact choreography bus instance attached.
    pub fn verify_bus_attached(
        &self,
        actor: &impl HasSagaParticipantSupport,
    ) -> Result<(), SagaBindError> {
        match actor.saga_support().bus() {
            Some(attached) if self.bus.same_bus(attached) => Ok(()),
            Some(_) => Err(SagaBindError::BusMismatch),
            None => Err(SagaBindError::BusNotAttached),
        }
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
        F: Fn(SagaTellEnvelope) -> A::Tell + Send + Sync + 'static,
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
        pub fn bind_workflow(self) -> Result<SagaBoundParticipant<$handle>, SagaBindError>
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
        pub fn bind_participant(self) -> Result<SagaBoundParticipant<$handle>, SagaBindError>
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

        /// Spawns the actor and subscribes participant routes using an explicit `participant_id`.
        pub fn bind_participant_with_id(
            self,
            participant_id: &str,
        ) -> Result<SagaBoundParticipant<$handle>, SagaBindError>
        where
            A: $participant_trait,
        {
            ($prevalidate)(&self.delivery)?;
            let routes = participant_routes(
                self.actor.saga_types(),
                self.actor.step_name(),
                participant_id.into(),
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
        pub async fn bind_workflow(self) -> Result<SagaBoundParticipant<$handle>, SagaBindError>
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
        pub async fn bind_participant(self) -> Result<SagaBoundParticipant<$handle>, SagaBindError>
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

        /// Spawns the actor and subscribes participant routes using an explicit `participant_id`.
        pub async fn bind_participant_with_id(
            self,
            participant_id: &str,
        ) -> Result<SagaBoundParticipant<$handle>, SagaBindError>
        where
            A: $participant_trait,
        {
            ($prevalidate)(&self.delivery)?;
            let routes = participant_routes(
                self.actor.saga_types(),
                self.actor.step_name(),
                participant_id.into(),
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
        |delivery: &ChannelDelivery<'a, C>| validate_channel_capacity(delivery.capacity)
            .map(|_| ()),
        |actor_ref, delivery: ChannelDelivery<'a, C>| {
            sync_channel_forwarder::<A, C>(actor_ref, &delivery)
        }
    );
}

impl<'a, A, F> SpawnBuilder<'a, A, local_sync::SpawnOpts, TellDelivery<F>>
where
    A: SyncActor + HasSagaParticipantSupport + AllowsSagaTellIngress + Send + 'static,
    A::Contract: local_sync::contract::SupportsTell<A>,
    F: Fn(SagaTellEnvelope) -> A::Tell + Send + Sync + 'static,
{
    impl_spawn_bind_methods!(
        sync,
        SyncActorHandle<A>,
        HasSagaWorkflowParticipants,
        SagaParticipant,
        sync_workflow_routes,
        |_delivery: &TellDelivery<F>| Ok::<(), SagaBindError>(()),
        |actor_ref, delivery: TellDelivery<F>| Ok(sync_tell_forwarder(
            actor_ref,
            delivery.map_event
        ))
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
        F: Fn(SagaTellEnvelope) -> A::Tell + Send + Sync + 'static,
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
        |delivery: &ChannelDelivery<'a, C>| validate_channel_capacity(delivery.capacity)
            .map(|_| ()),
        |actor_ref, delivery: ChannelDelivery<'a, C>| {
            async_channel_forwarder::<A, C>(actor_ref, &delivery)
        }
    );
}

impl<'a, A, F> SpawnBuilder<'a, A, local_async::SpawnOpts, TellDelivery<F>>
where
    A: AsyncActor + HasSagaParticipantSupport + AllowsSagaTellIngress + Send + 'static,
    A::Contract: local_async::contract::SupportsTell<A>,
    F: Fn(SagaTellEnvelope) -> A::Tell + Send + Sync + 'static,
{
    impl_spawn_bind_methods!(
        async,
        AsyncActorHandle<A>,
        HasAsyncSagaWorkflowParticipants,
        AsyncSagaParticipant,
        async_workflow_routes,
        |_delivery: &TellDelivery<F>| Ok::<(), SagaBindError>(()),
        |actor_ref, delivery: TellDelivery<F>| Ok(async_tell_forwarder(
            actor_ref,
            delivery.map_event
        ))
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
        F: Fn(SagaTellEnvelope) -> A::Tell + Send + Sync + 'static,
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
        F: Fn(SagaTellEnvelope) -> A::Tell + Send + Sync + 'static,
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
    delivery_bounds = [T: Fn(SagaTellEnvelope) -> A::Tell + Send + Sync + 'static,],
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
    delivery_bounds = [T: Fn(SagaTellEnvelope) -> A::Tell + Send + Sync + 'static,],
    wf_trait = HasAsyncSagaWorkflowParticipants,
    wf_routes = async_workflow_routes,
    make_forwarder = |actor_ref, delivery| Ok(async_tell_forwarder(actor_ref, delivery.map_event))
);

#[cfg(test)]
mod tests;
