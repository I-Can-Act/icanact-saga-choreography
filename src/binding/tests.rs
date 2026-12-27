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
static ASYNC_WFS: [&'static dyn crate::traits::AsyncSagaWorkflowParticipant<AsyncTestActor>; 1] =
    [&ASYNC_WF];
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
    SagaContext::from_parts_unchecked(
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
            attempted: 1,
            delivered: 0,
            required_min_delivered: 1,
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
                attempted: 1,
                delivered: 0,
                required_min_delivered: 1,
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
        bus.attach_terminal_resolver_for_contract::<BindingWorkflowContract>("receipts")
            .unwrap();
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
        let stats = bus
            .publish_strict(SagaChoreographyEvent::SagaStarted {
                context: context("gate_step", 7200 + variant * 2),
                payload: vec![],
            })
            .expect("live participant supplies required role receipt");
        assert_eq!(stats.delivered, 2);
        tokio::time::timeout(Duration::from_secs(2), async {
            while received.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("actor received event");
        handle.shutdown().await;
        let error = bus
            .publish_strict(SagaChoreographyEvent::SagaStarted {
                context: context("gate_step", 7201 + variant * 2),
                payload: vec![],
            })
            .expect_err("stopped participant must return false");
        assert!(matches!(
            error,
            crate::SagaBusPublishError::RequiredPathDeliveryShortfall {
                attempted: 1,
                delivered: 0,
                required_min_delivered: 1,
                ..
            }
        ));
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
    bus.attach_terminal_resolver_for_contract::<BindingWorkflowContract>("receipts")
        .unwrap();

    let sync_actor = SyncTestActor::default();
    let sync_received = sync_actor.received.clone();
    let ((sync_ref, sync_handle), sync_subs) = bus
        .spawn_sync(sync_actor)
        .channel::<()>("saga", 8)
        .mode(ChannelMode::Eager)
        .bind_workflow()
        .expect("spawn_sync workflow channel bind should succeed")
        .into_parts();
    assert!(sync_ref.ask(true).expect("bus should be attached"));
    assert_eq!(sync_subs.len(), 1);
    assert_eq!(
        bus.publish_strict(SagaChoreographyEvent::SagaStarted {
            context: context("gate_step", 7402),
            payload: vec![],
        })
        .unwrap()
        .delivered,
        2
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
        .expect("spawn_async participant channel bind should succeed")
        .into_parts();
    assert!(async_ref.ask(true).await.expect("bus should be attached"));
    assert_eq!(async_subs.len(), 1);
    assert_eq!(
        bus.publish_strict(SagaChoreographyEvent::SagaStarted {
            context: context("gate_step", 7401),
            payload: vec![],
        })
        .unwrap()
        .delivered,
        2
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
    assert!(
        forward(&event),
        "subsequent delivery uses reconnected gen 1"
    );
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

#[test]
fn wave4a_bound_participant_drop_unsubscribes_and_verify_bus_attached_checks_identity() {
    let bus_a = bus_with_contract();
    let bus_b = bus_with_contract();
    bus_a
        .attach_terminal_resolver_for_contract::<BindingWorkflowContract>("receipts")
        .unwrap();
    let actor = SyncTestActor::default();
    let received = actor.received.clone();
    let bound = bus_a
        .spawn_sync(actor)
        .channel::<()>("saga", 8)
        .bind_workflow()
        .expect("spawn_sync workflow bind should succeed");
    assert_eq!(bound.subscriptions().len(), 1);
    let actor_ref = bound.actor_ref();
    assert!(actor_ref.ask(true).expect("bus should be attached"));
    drop(bound);

    let error = bus_a
        .publish_strict(SagaChoreographyEvent::SagaStarted {
            context: context("gate_step", 9901),
            payload: vec![],
        })
        .expect_err("dropping the participant removes step coverage");
    assert!(matches!(
        error,
        crate::SagaBusPublishError::AdmissionRejected { reason, .. }
            if reason.contains("missing_steps=gate_step")
    ));
    assert_eq!(received.load(Ordering::SeqCst), 0);

    let mut unattached = SyncTestActor::default();
    assert!(matches!(
        bus_a.bind_sync(&actor_ref).verify_bus_attached(&unattached),
        Err(SagaBindError::BusNotAttached)
    ));
    unattached.saga.attach_bus(bus_b.clone()).unwrap();
    assert!(matches!(
        bus_a.bind_sync(&actor_ref).verify_bus_attached(&unattached),
        Err(SagaBindError::BusMismatch)
    ));
    assert!(
        bus_b
            .bind_sync(&actor_ref)
            .verify_bus_attached(&unattached)
            .is_ok()
    );

    let ev = SagaChoreographyEvent::SagaCompleted {
        context: context("gate_step", 9902),
    };
    let env = super::SagaTellEnvelope::for_testing(ev.clone());
    assert_eq!(env.event(), &ev);
    assert_eq!(env.context(), ev.context());
    assert_eq!(crate::IntoSagaIngressEvent::into_saga_event(env), ev);
}

#[test]
fn channel_forwarder_concurrent_lazy_init_registers_once() {
    use std::sync::Barrier;

    let reg_calls = Arc::new(AtomicUsize::new(0));
    let reg_c = Arc::clone(&reg_calls);
    // Mimic AsyncActorRef::add_channel: first registration succeeds, duplicate returns None.
    let forward = Arc::new(
        super::channel_forwarder(
            "concurrent_lazy",
            true,
            move || {
                let n = reg_c.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(20));
                (n == 0).then_some(1usize)
            },
            |_, _| super::ChannelSendOutcome::Delivered,
        )
        .unwrap(),
    );

    let barrier = Arc::new(Barrier::new(2));
    let handles: Vec<_> = (0..2)
        .map(|i| {
            let fwd = Arc::clone(&forward);
            let bar = Arc::clone(&barrier);
            std::thread::spawn(move || {
                let event = SagaChoreographyEvent::SagaCompleted {
                    context: context("gate_step", 8100 + i),
                };
                bar.wait();
                fwd(&event)
            })
        })
        .collect();
    let results: Vec<bool> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    assert_eq!(results, vec![true, true]);
    assert_eq!(
        reg_calls.load(Ordering::SeqCst),
        1,
        "concurrent lazy init must register channel exactly once"
    );
}

#[test]
fn channel_forwarder_concurrent_reconnect_registers_once() {
    use std::sync::Barrier;

    let reg_calls = Arc::new(AtomicUsize::new(0));
    let reg_c = Arc::clone(&reg_calls);
    let closed_seen = Arc::new(Barrier::new(2));
    let closed_c = Arc::clone(&closed_seen);
    // Mimic AsyncActorRef::add_channel after actor restart:
    // gen 0 is closed; both threads observe gen 0 Closed before either enters registrar.
    // Reconnect succeeds once (gen 1); duplicate registration returns None.
    let forward = Arc::new(
        super::channel_forwarder(
            "concurrent_reconnect",
            false,
            move || {
                let n = reg_c.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    Some(0usize)
                } else {
                    std::thread::sleep(Duration::from_millis(20));
                    (n == 1).then_some(1usize)
                }
            },
            move |generation, _| {
                if *generation == 0 {
                    closed_c.wait();
                    super::ChannelSendOutcome::Closed
                } else {
                    super::ChannelSendOutcome::Delivered
                }
            },
        )
        .unwrap(),
    );

    let handles: Vec<_> = (0..2)
        .map(|i| {
            let fwd = Arc::clone(&forward);
            std::thread::spawn(move || {
                let event = SagaChoreographyEvent::SagaCompleted {
                    context: context("gate_step", 8200 + i),
                };
                fwd(&event)
            })
        })
        .collect();
    let results: Vec<bool> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    assert_eq!(results, vec![true, true]);
    assert_eq!(
        reg_calls.load(Ordering::SeqCst),
        2,
        "concurrent reconnect must re-register channel exactly once"
    );
}

#[test]
fn channel_forwarder_clears_stale_closed_sender_when_reregister_fails() {
    let deliver_calls = Arc::new(AtomicUsize::new(0));
    let del_c = Arc::clone(&deliver_calls);
    let reg_calls = Arc::new(AtomicUsize::new(0));
    let reg_c = Arc::clone(&reg_calls);
    let forward = super::channel_forwarder(
        "stale_closed",
        false,
        move || (reg_c.fetch_add(1, Ordering::SeqCst) == 0).then_some(0usize),
        move |_, _| {
            del_c.fetch_add(1, Ordering::SeqCst);
            super::ChannelSendOutcome::Closed
        },
    )
    .unwrap();
    let event = SagaChoreographyEvent::SagaCompleted {
        context: context("gate_step", 8300),
    };
    assert!(!forward(&event));
    assert_eq!(deliver_calls.load(Ordering::SeqCst), 1);
    assert!(!forward(&event));
    assert_eq!(
        deliver_calls.load(Ordering::SeqCst),
        1,
        "stale closed sender must be cleared when re-registration returns None"
    );
}

#[tokio::test]
async fn bound_participant_drop_stops_sync_and_async_actors_and_shutdown_works() {
    let bus = bus_with_contract();

    // Sync drop stops actor and unsubscribes.
    let sync_bound = bus
        .spawn_sync(SyncTestActor::default())
        .channel::<()>("saga", 8)
        .bind_workflow()
        .expect("spawn_sync should succeed");
    let sync_ref = sync_bound.actor_ref();
    assert!(sync_ref.ask(true).expect("sync actor running before drop"));
    drop(sync_bound);
    assert!(
        sync_ref.ask(true).is_err(),
        "dropping sync SagaBoundParticipant must stop actor"
    );

    // Sync shutdown() stops actor and unsubscribes.
    let sync_bound2 = bus
        .spawn_sync(SyncTestActor::default())
        .channel::<()>("saga", 8)
        .bind_workflow()
        .expect("spawn_sync should succeed");
    let sync_ref2 = sync_bound2.actor_ref();
    assert!(sync_ref2.ask(true).expect("sync actor running"));
    sync_bound2.shutdown();
    assert!(
        sync_ref2.ask(true).is_err(),
        "sync shutdown() must stop actor"
    );

    // Async drop aborts actor task and unsubscribes.
    let async_bound = bus
        .spawn_async(AsyncTestActor::default())
        .channel::<()>("saga", 8)
        .bind_workflow()
        .await
        .expect("spawn_async should succeed");
    let async_ref = async_bound.actor_ref();
    assert!(
        async_ref
            .ask(true)
            .await
            .expect("async actor running before drop")
    );
    drop(async_bound);
    tokio::time::timeout(Duration::from_secs(2), async {
        while async_ref.try_tell(TestTell).is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("dropping async SagaBoundParticipant must abort actor task");

    // Async shutdown().await stops actor gracefully.
    let async_bound2 = bus
        .spawn_async(AsyncTestActor::default())
        .channel::<()>("saga", 8)
        .bind_workflow()
        .await
        .expect("spawn_async should succeed");
    let async_ref2 = async_bound2.actor_ref();
    assert!(async_ref2.ask(true).await.expect("async actor running"));
    async_bound2.shutdown().await;
    assert!(
        async_ref2.try_tell(TestTell).is_err(),
        "async shutdown().await must stop actor"
    );

    // Cancelling async shutdown() future must still abort actor.
    let async_bound3 = bus
        .spawn_async(AsyncTestActor::default())
        .channel::<()>("saga", 8)
        .bind_workflow()
        .await
        .expect("spawn_async should succeed");
    let async_ref3 = async_bound3.actor_ref();
    {
        let shutdown_fut = async_bound3.shutdown();
        drop(shutdown_fut);
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        while async_ref3.try_tell(TestTell).is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("dropping cancelled async shutdown() future must still stop actor");

    // unsubscribe() detaches handle without stopping actor.
    let sync_detached = bus
        .spawn_sync(SyncTestActor::default())
        .channel::<()>("saga", 8)
        .bind_workflow()
        .expect("spawn_sync should succeed");
    let (detached_ref, detached_handle) = sync_detached.unsubscribe();
    assert!(
        detached_ref
            .ask(true)
            .expect("unsubscribe() must leave actor running")
    );
    detached_handle.shutdown();
}

#[tokio::test]
async fn spawn_async_and_subscribe_error_path_aborts_on_drop_and_releases_lease() {
    struct BlockingAsyncActor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        entered: Arc<tokio::sync::Notify>,
        lease_released: Arc<AtomicBool>,
        released_notify: Arc<tokio::sync::Notify>,
    }

    impl Drop for BlockingAsyncActor {
        fn drop(&mut self) {
            self.lease_released.store(true, Ordering::SeqCst);
            self.released_notify.notify_waiters();
        }
    }

    impl HasSagaParticipantSupport for BlockingAsyncActor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }

    impl AsyncActor for BlockingAsyncActor {
        type Contract = local_async::contract::TellOnly;
        type Tell = TestTell;
        type Ask = ();
        type Reply = ();
        type Channel = ();
        type PubSub = ();
        type Broadcast = ();

        async fn handle_tell(&mut self, _: TestTell, _: &mut AsyncContext) {
            self.entered.notify_waiters();
            std::future::pending::<()>().await;
        }
    }

    let bus = bus_with_contract();
    let entered = Arc::new(tokio::sync::Notify::new());
    let lease_released = Arc::new(AtomicBool::new(false));
    let released_notify = Arc::new(tokio::sync::Notify::new());
    let actor = BlockingAsyncActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        entered: Arc::clone(&entered),
        lease_released: Arc::clone(&lease_released),
        released_notify: Arc::clone(&released_notify),
    };
    let captured_ref = Arc::new(std::sync::Mutex::new(None));
    let captured_ref_c = Arc::clone(&captured_ref);

    let mut fut = Box::pin(super::spawn_async_and_subscribe(
        &bus,
        actor,
        local_async::SpawnOpts::default(),
        Vec::new(),
        move |actor_ref: &local_async::AsyncActorRef<BlockingAsyncActor>| {
            *captured_ref_c.lock().unwrap() = Some(actor_ref.clone());
            actor_ref.try_tell(TestTell).expect("tell should enqueue");
            Err::<fn(&SagaChoreographyEvent) -> bool, SagaBindError>(
                SagaBindError::ChannelRegistrationFailed {
                    channel_name: "forced_failure".into(),
                },
            )
        },
    ));

    tokio::select! {
        res = &mut fut => panic!("spawn_async_and_subscribe unexpectedly completed: ok={}", res.is_ok()),
        () = entered.notified() => {}
        () = tokio::time::sleep(Duration::from_secs(2)) => panic!("actor never entered blocking handler"),
    }

    // Cancelling the future during error-path shutdown must abort the task and drop the actor.
    drop(fut);
    let actor_ref = captured_ref.lock().unwrap().take().unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while !lease_released.load(Ordering::SeqCst) {
            released_notify.notified().await;
        }
    })
    .await
    .expect("cancelling spawn_async_and_subscribe error path must abort actor and release lease");
    assert!(
        actor_ref.try_tell(TestTell).is_err(),
        "actor task must be terminated after cancellation"
    );
}

#[test]
fn channel_forwarder_drops_stale_closed_sender_before_reregister() {
    struct TrackedSender {
        slot_in_use: Arc<AtomicBool>,
    }

    impl Drop for TrackedSender {
        fn drop(&mut self) {
            self.slot_in_use.store(false, Ordering::SeqCst);
        }
    }

    let slot_in_use = Arc::new(AtomicBool::new(false));
    let slot_reg = Arc::clone(&slot_in_use);
    let reg_calls = Arc::new(AtomicUsize::new(0));
    let reg_c = Arc::clone(&reg_calls);
    let deliver_calls = Arc::new(AtomicUsize::new(0));
    let del_c = Arc::clone(&deliver_calls);
    let forward = super::channel_forwarder(
        "lane_capacity",
        false,
        move || {
            let call = reg_c.fetch_add(1, Ordering::SeqCst);
            if slot_reg.swap(true, Ordering::SeqCst) {
                return None;
            }
            assert!(call <= 1);
            Some(TrackedSender {
                slot_in_use: Arc::clone(&slot_reg),
            })
        },
        move |_, _| {
            if del_c.fetch_add(1, Ordering::SeqCst) == 0 {
                super::ChannelSendOutcome::Closed
            } else {
                super::ChannelSendOutcome::Delivered
            }
        },
    )
    .unwrap();

    let event = SagaChoreographyEvent::SagaCompleted {
        context: context("gate_step", 8301),
    };
    assert!(
        forward(&event),
        "channel_forwarder must drop stale closed sender before calling register()"
    );
    assert_eq!(reg_calls.load(Ordering::SeqCst), 2);
    assert_eq!(deliver_calls.load(Ordering::SeqCst), 2);
}
