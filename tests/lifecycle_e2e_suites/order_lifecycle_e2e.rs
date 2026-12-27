//! End-to-end multi-participant saga choreography tests.
//!
//! Tests a 3-participant order lifecycle saga:
//!   PositionActor ("check_position", OnSagaStart)
//!   BalanceActor  ("check_balance",  OnSagaStart)
//!   OrderActor    ("create_order",   AllOf(["check_position", "check_balance"]))
//!
//! Covers: happy path, step failures, compensation chains, compensation failures,
//! panics, idempotency, dependency gating, and terminal latch.

use std::collections::HashSet;
use std::time::Duration;

use icanact_core::local_sync;
use icanact_core::local_sync::contract::TellAsk;
use icanact_core::testkit::TestWorld;

use icanact_saga_choreography::durability::{
    ActiveSagaExecution, ActiveSagaExecutionPhase, HasActiveSagaExecution, SagaIngress,
    run_phase_quarantined,
};
use icanact_saga_choreography::{
    CompensationError, DependencySpec, FailureAuthority, HasSagaParticipantSupport,
    InMemoryParticipantStore, SagaChoreographyBus, SagaChoreographyEvent, SagaContext, SagaId,
    SagaParticipant, SagaParticipantChannel, SagaParticipantSupport, SagaWorkflowContract,
    SagaWorkflowStepContract, StepError, StepOutput, SuccessCriteria, TerminalPolicy,
};

const SAGA_TYPE: &str = "order_lifecycle";
const STEP_START: &str = "start";
const STEP_POSITION: &str = "check_position";
const STEP_BALANCE: &str = "check_balance";
const STEP_ORDER: &str = "create_order";
const TIMEOUT: Duration = Duration::from_secs(30);

// ---------------------------------------------------------------------------
// Participant actor
// ---------------------------------------------------------------------------

/// Query message to inspect participant state from tests.
#[derive(Debug)]
struct QueryState;

#[derive(Debug)]
struct ParticipantCtl;

impl icanact_core::TellAskTell for ParticipantCtl {}

/// Reply with current execution and compensation counts.
#[derive(Debug, PartialEq, Eq)]
struct ParticipantState {
    executed_count: usize,
    compensated_count: usize,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct TerminalCounts {
    completed: usize,
    failed: usize,
    quarantined: usize,
}

#[derive(Debug)]
struct QueryTerminalCounts;

struct TerminalProbeMsg(SagaChoreographyEvent);

impl icanact_core::TellAskTell for TerminalProbeMsg {}

struct TerminalProbe {
    counts: TerminalCounts,
}

impl TerminalProbe {
    fn new() -> Self {
        Self {
            counts: TerminalCounts::default(),
        }
    }
}

struct SpawnedParticipant {
    bus: SagaChoreographyBus,
    subscriptions: Vec<icanact_core::local::FirehoseSubscription>,
    handle: Option<local_sync::ActorHandle>,
}

impl SpawnedParticipant {
    fn shutdown(mut self) {
        self.teardown();
    }

    fn teardown(&mut self) {
        for sub in self.subscriptions.drain(..) {
            let _ = self.bus.unsubscribe(sub);
        }
        if let Some(handle) = self.handle.take() {
            handle.shutdown();
        }
    }
}

impl Drop for SpawnedParticipant {
    fn drop(&mut self) {
        self.teardown();
    }
}

struct SpawnedTerminalProbe {
    bus: SagaChoreographyBus,
    subscription: Option<icanact_core::local::FirehoseSubscription>,
    handle: Option<local_sync::ActorHandle>,
}

impl SpawnedTerminalProbe {
    fn shutdown(mut self) {
        self.teardown();
    }

    fn teardown(&mut self) {
        if let Some(sub) = self.subscription.take() {
            let _ = self.bus.unsubscribe(sub);
        }
        if let Some(handle) = self.handle.take() {
            handle.shutdown();
        }
    }
}

impl Drop for SpawnedTerminalProbe {
    fn drop(&mut self) {
        self.teardown();
    }
}

/// A configurable saga participant spawned as a real SyncActor.
///
/// Receives `SagaChoreographyEvent` via channel, processes them through
/// `SagaIngress::sync_participant`, and re-publishes emitted events to the attached bus.
struct ConfigurableParticipant {
    step_name: &'static str,
    dependency_spec: DependencySpec,
    execute_result: Option<Result<StepOutput, StepError>>,
    compensate_result: Result<icanact_saga_choreography::CompensationOutput, CompensationError>,
    should_panic: bool,
    saga: SagaParticipantSupport<InMemoryParticipantStore>,
    active_saga_execution: Option<ActiveSagaExecution>,
    bus: Option<SagaChoreographyBus>,
    executed_count: usize,
    compensated_count: usize,
}

impl ConfigurableParticipant {
    fn new(step_name: &'static str, dependency_spec: DependencySpec) -> Self {
        Self {
            step_name,
            dependency_spec,
            execute_result: Some(Ok(StepOutput::Completed {
                output: vec![],
                compensation_data: vec![1],
            })),
            compensate_result: Ok(icanact_saga_choreography::CompensationOutput::Completed),
            should_panic: false,
            saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
            active_saga_execution: None,
            bus: None,
            executed_count: 0,
            compensated_count: 0,
        }
    }

    fn with_execute_result(mut self, result: Result<StepOutput, StepError>) -> Self {
        self.execute_result = Some(result);
        self
    }

    fn with_compensate_result(mut self, result: Result<(), CompensationError>) -> Self {
        self.compensate_result =
            result.map(|()| icanact_saga_choreography::CompensationOutput::Completed);
        self
    }

    fn with_panic(mut self) -> Self {
        self.should_panic = true;
        self
    }

    fn attach_bus(&mut self, bus: SagaChoreographyBus) {
        self.saga.attach_bus(bus.clone()).unwrap();
        self.bus = Some(bus);
    }
}

impl local_sync::SyncActor for ConfigurableParticipant {
    type Contract = TellAsk;
    type Tell = ParticipantCtl;
    type Ask = QueryState;
    type Reply = ParticipantState;
    type Channel = SagaParticipantChannel<()>;
    type PubSub = ();
    type Broadcast = ();

    fn handle_ask(&mut self, _msg: Self::Ask) -> Self::Reply {
        ParticipantState {
            executed_count: self.executed_count,
            compensated_count: self.compensated_count,
        }
    }

    fn handle_tell(&mut self, _msg: Self::Tell) {}

    fn handle_channel(&mut self, _channel_id: local_sync::ChannelId, msg: Self::Channel) {
        match msg {
            SagaParticipantChannel::Saga(event) => {
                if self.bus.is_some() {
                    SagaIngress::sync_participant(self, event).apply();
                }
            }
            SagaParticipantChannel::Business(()) => {}
        }
    }
}

impl local_sync::SyncActor for TerminalProbe {
    type Contract = TellAsk;
    type Tell = TerminalProbeMsg;
    type Ask = QueryTerminalCounts;
    type Reply = TerminalCounts;
    type Channel = ();
    type PubSub = ();
    type Broadcast = ();

    fn handle_tell(&mut self, msg: Self::Tell) {
        match &msg.0 {
            SagaChoreographyEvent::SagaCompleted { .. } => {
                self.counts.completed += 1;
            }
            SagaChoreographyEvent::SagaFailed { .. } => {
                self.counts.failed += 1;
            }
            SagaChoreographyEvent::SagaQuarantined { .. } => {
                self.counts.quarantined += 1;
            }
            _ => {}
        }
    }

    fn handle_ask(&mut self, _msg: Self::Ask) -> Self::Reply {
        self.counts
    }
}

impl HasSagaParticipantSupport for ConfigurableParticipant {
    type Store = InMemoryParticipantStore;

    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }

    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl HasActiveSagaExecution for ConfigurableParticipant {
    fn active_saga_execution_slot(&mut self) -> &mut Option<ActiveSagaExecution> {
        &mut self.active_saga_execution
    }
}

impl SagaParticipant for ConfigurableParticipant {
    fn step_name(&self) -> &str {
        self.step_name
    }

    fn saga_types(&self) -> &[&'static str] {
        &[SAGA_TYPE]
    }

    fn depends_on(&self) -> DependencySpec {
        self.dependency_spec
    }

    fn execute_step(
        &mut self,
        _context: &SagaContext,
        _input: &[u8],
    ) -> Result<StepOutput, StepError> {
        if matches!(self.dependency_spec, DependencySpec::AllOf(_)) {
            assert_eq!(
                _input,
                &[42],
                "AllOf receives original saga input, not predecessor output"
            );
        }
        self.executed_count += 1;
        if self.should_panic {
            panic!("deliberate panic from {}", self.step_name);
        }
        match &self.execute_result {
            Some(result) => result.clone(),
            None => Ok(StepOutput::Completed {
                output: vec![],
                compensation_data: vec![1],
            }),
        }
    }

    fn compensate_step(
        &mut self,
        _context: &SagaContext,
        _compensation_data: &[u8],
    ) -> Result<icanact_saga_choreography::CompensationOutput, CompensationError> {
        self.compensated_count += 1;
        self.compensate_result.clone()
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn context_for(saga_id: u64) -> SagaContext {
    let now = SagaContext::now_millis();
    SagaContext::try_from_parts(
        SagaId::new(saga_id),
        SAGA_TYPE,
        STEP_START,
        saga_id,
        saga_id,
        saga_id,
        0,
        0,
        [0; 32],
        SagaContext::next_run_start_millis(),
        now,
    )
    .unwrap()
}

fn terminal_error(reason: &str) -> StepError {
    StepError::Terminal {
        reason: reason.into(),
    }
}

fn require_compensation_error(reason: &str) -> StepError {
    StepError::RequireCompensation {
        reason: reason.into(),
    }
}

fn test_policy() -> TerminalPolicy {
    let mut required: HashSet<Box<str>> = HashSet::new();
    required.insert(STEP_POSITION.into());
    required.insert(STEP_BALANCE.into());
    required.insert(STEP_ORDER.into());
    TerminalPolicy::try_new(
        SAGA_TYPE.into(),
        "order_lifecycle/e2e_test".into(),
        FailureAuthority::AnyParticipant,
        SuccessCriteria::AllOf(required),
        Duration::from_secs(60),
        Duration::from_secs(60),
        OrderLifecycleE2eContract::steps(),
    )
    .unwrap()
}

struct OrderLifecycleE2eContract;

impl SagaWorkflowContract for OrderLifecycleE2eContract {
    fn saga_type() -> &'static str {
        SAGA_TYPE
    }

    fn first_step() -> &'static str {
        STEP_START
    }

    fn steps() -> &'static [SagaWorkflowStepContract] {
        &[
            SagaWorkflowStepContract {
                step_name: STEP_START,
                participant_id: "saga-start",
                depends_on: DependencySpec::OnSagaStart,
            },
            SagaWorkflowStepContract {
                step_name: STEP_POSITION,
                participant_id: "position",
                depends_on: DependencySpec::OnSagaStart,
            },
            SagaWorkflowStepContract {
                step_name: STEP_BALANCE,
                participant_id: "balance",
                depends_on: DependencySpec::OnSagaStart,
            },
            SagaWorkflowStepContract {
                step_name: STEP_ORDER,
                participant_id: "order",
                depends_on: DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
            },
        ]
    }

    fn terminal_policy() -> TerminalPolicy {
        test_policy()
    }
}

/// Queue ingress for a test-controlled participant rather than claiming an
/// observer is a workflow step. The test drives business results explicitly.
fn manual_step_inbox(
    bus: &SagaChoreographyBus,
    step: &str,
) -> std::sync::Arc<std::sync::Mutex<Vec<SagaChoreographyEvent>>> {
    let inbox = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = inbox.clone();
    bus.subscribe_workflow_step_fn(SAGA_TYPE, step, move |event| {
        sink.lock().unwrap().push(event.clone());
        true
    })
    .expect("manual participant ingress should bind");
    inbox
}

fn new_e2e_bus() -> SagaChoreographyBus {
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<OrderLifecycleE2eContract>()
        .expect("order lifecycle test workflow contract registration should succeed");

    bus
}

// Replay the admitted start before publishing dependency results. No start
// fanout is needed here because the test controls the upstream actors.
fn restore_start(bus: &SagaChoreographyBus, context: &SagaContext) {
    use icanact_saga_choreography::{InMemoryTerminalResolverJournal, TerminalResolverJournal};
    let journal = InMemoryTerminalResolverJournal::default();
    journal
        .append(SagaChoreographyEvent::SagaStarted {
            context: context.clone(),
            payload: vec![42],
        })
        .unwrap();
    bus.attach_durable_terminal_resolver(
        test_policy(),
        "e2e-resolver",
        std::sync::Arc::new(journal),
    )
    .unwrap();
    bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
}

/// Mailbox capacity large enough for synchronous re-entrant bus dispatch cascades.
/// Each bus.publish dispatches to all subscribers, which may trigger nested publishes.
/// With N subscribers, a single publish can generate O(N^2) messages per actor.
const MAILBOX_CAPACITY: usize = 512;

/// Spawn a participant as a real SyncActor, subscribe it to the bus, return the actor ref.
fn spawn_and_subscribe(
    world: &TestWorld,
    bus: &SagaChoreographyBus,
    mut participant: ConfigurableParticipant,
) -> (
    local_sync::SyncActorRef<ConfigurableParticipant>,
    SpawnedParticipant,
) {
    let step_name = participant.step_name;
    participant.attach_bus(bus.clone());
    let opts = local_sync::SpawnOpts {
        mailbox_capacity: MAILBOX_CAPACITY,
        ..Default::default()
    };
    let (actor_ref, handle) = world.spawn_sync_with_opts(participant, opts);
    handle.wait_for_startup();
    let sender = actor_ref
        .add_channel("saga", MAILBOX_CAPACITY)
        .expect("participant saga channel should bind");
    let sender = std::sync::Mutex::new(sender);
    let subscriptions = vec![
        bus.subscribe_workflow_step_fn(SAGA_TYPE, step_name, move |event| {
            sender
                .lock()
                .unwrap()
                .try_send(
                    icanact_saga_choreography::SagaParticipantChannel::<()>::Saga(event.clone()),
                )
                .is_ok()
        })
        .expect("participant workflow route should bind"),
    ];
    (
        actor_ref,
        SpawnedParticipant {
            bus: bus.clone(),
            subscriptions,
            handle: Some(handle),
        },
    )
}

fn spawn_terminal_probe(
    world: &TestWorld,
    bus: &SagaChoreographyBus,
) -> (
    local_sync::SyncActorRef<TerminalProbe>,
    SpawnedTerminalProbe,
) {
    let opts = local_sync::SpawnOpts {
        mailbox_capacity: MAILBOX_CAPACITY,
        ..Default::default()
    };
    let (probe_ref, handle) = world.spawn_sync_with_opts(TerminalProbe::new(), opts);
    handle.wait_for_startup();
    let ref_clone = probe_ref.clone();
    let probe = bus
        .subscribe_checked_fn(SAGA_TYPE, move |event: &SagaChoreographyEvent| {
            let _ = ref_clone.try_tell(TerminalProbeMsg(event.clone()));
            true
        })
        .unwrap();
    (
        probe_ref,
        SpawnedTerminalProbe {
            bus: bus.clone(),
            subscription: Some(probe),
            handle: Some(handle),
        },
    )
}

/// Query a participant's state via ask.
fn query_state(actor_ref: &local_sync::SyncActorRef<ConfigurableParticipant>) -> ParticipantState {
    actor_ref
        .ask(QueryState)
        .expect("participant should respond")
}

fn query_terminal_counts(actor_ref: &local_sync::SyncActorRef<TerminalProbe>) -> TerminalCounts {
    actor_ref
        .ask(QueryTerminalCounts)
        .expect("terminal probe should respond")
}

/// Wait until a predicate is true or timeout.
fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        if pred() {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("wait_until timed out after {timeout:?}");
}

fn serial_test_guard() -> std::sync::MutexGuard<'static, ()> {
    static GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());
    GUARD
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

// ===========================================================================
// Test 1: Happy Path
// ===========================================================================

#[test]
fn all_succeed_saga_completed() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();

    bus.attach_terminal_resolver(test_policy(), "e2e-resolver")
        .expect("terminal resolver should attach");
    let (terminal_ref, terminal_h) = spawn_terminal_probe(&world, &bus);

    let (p_ref, p_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart),
    );
    let (b_ref, b_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_BALANCE, DependencySpec::OnSagaStart),
    );
    let (o_ref, o_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(
            STEP_ORDER,
            DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
        ),
    );

    let ctx = context_for(1);
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
        context: ctx,
        payload: vec![42],
    });

    wait_until(TIMEOUT, || {
        query_terminal_counts(&terminal_ref).completed >= 1
    });

    assert_eq!(
        query_terminal_counts(&terminal_ref),
        TerminalCounts {
            completed: 1,
            failed: 0,
            quarantined: 0,
        }
    );
    assert_eq!(
        query_state(&p_ref),
        ParticipantState {
            executed_count: 1,
            compensated_count: 0
        }
    );
    assert_eq!(
        query_state(&b_ref),
        ParticipantState {
            executed_count: 1,
            compensated_count: 0
        }
    );
    assert_eq!(
        query_state(&o_ref),
        ParticipantState {
            executed_count: 1,
            compensated_count: 0
        }
    );
    p_h.shutdown();
    b_h.shutdown();
    o_h.shutdown();
    terminal_h.shutdown();
}

// ===========================================================================
// Test 2: Position fails Terminal after a known Balance effect; undo is required
// ===========================================================================

#[test]
fn position_terminal_failure_undoes_the_known_balance_effect() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();
    bus.attach_terminal_resolver(test_policy(), "e2e-resolver")
        .expect("terminal resolver should attach");
    let (terminal_ref, terminal_h) = spawn_terminal_probe(&world, &bus);

    let (p_ref, p_h) = spawn_and_subscribe(
        &world,
        &bus,
        // Establish the earlier effect deterministically; concurrent-unknown
        // failure/quarantine is covered by qa_review_resolver and qa_review_bus.
        ConfigurableParticipant::new(STEP_POSITION, DependencySpec::After(STEP_BALANCE))
            .with_execute_result(Err(terminal_error("position unavailable"))),
    );
    let (b_ref, b_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_BALANCE, DependencySpec::OnSagaStart),
    );
    let (o_ref, o_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(
            STEP_ORDER,
            DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
        ),
    );

    let ctx = context_for(2);
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
        context: ctx,
        payload: vec![42],
    });

    wait_until(TIMEOUT, || query_terminal_counts(&terminal_ref).failed >= 1);

    assert_eq!(
        query_terminal_counts(&terminal_ref),
        TerminalCounts {
            completed: 0,
            failed: 1,
            quarantined: 0,
        }
    );
    assert_eq!(
        query_state(&p_ref),
        ParticipantState {
            executed_count: 1,
            compensated_count: 0
        }
    );
    assert_eq!(
        query_state(&b_ref),
        ParticipantState {
            executed_count: 1,
            compensated_count: 1
        }
    ); // Known effect must be undone before ordinary failure
    assert_eq!(
        query_state(&o_ref),
        ParticipantState {
            executed_count: 0,
            compensated_count: 0
        }
    ); // Never fires
    p_h.shutdown();
    b_h.shutdown();
    o_h.shutdown();
    terminal_h.shutdown();
}

// ===========================================================================
// Test 3: Balance fails Terminal after Position succeeds
// ===========================================================================

#[test]
fn balance_fails_terminal_after_position_succeeds() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();
    bus.attach_terminal_resolver(test_policy(), "e2e-resolver")
        .expect("terminal resolver should attach");
    let (terminal_ref, terminal_h) = spawn_terminal_probe(&world, &bus);

    let (p_ref, p_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart),
    );
    let (b_ref, b_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_BALANCE, DependencySpec::After(STEP_POSITION))
            .with_execute_result(Err(terminal_error("insufficient balance"))),
    );
    let (o_ref, o_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(
            STEP_ORDER,
            DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
        ),
    );

    let ctx = context_for(3);
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
        context: ctx,
        payload: vec![42],
    });

    wait_until(TIMEOUT, || query_terminal_counts(&terminal_ref).failed >= 1);

    assert_eq!(
        query_state(&p_ref),
        ParticipantState {
            executed_count: 1,
            compensated_count: 1
        }
    );
    assert_eq!(
        query_state(&b_ref),
        ParticipantState {
            executed_count: 1,
            compensated_count: 0
        }
    );
    assert_eq!(
        query_state(&o_ref),
        ParticipantState {
            executed_count: 0,
            compensated_count: 0
        }
    );
    p_h.shutdown();
    b_h.shutdown();
    o_h.shutdown();
    terminal_h.shutdown();
}

// ===========================================================================
// Test 4: Order fails Terminal after both succeed
// ===========================================================================

#[test]
fn order_fails_terminal_after_both_succeed() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();
    bus.attach_terminal_resolver(test_policy(), "e2e-resolver")
        .expect("terminal resolver should attach");
    let (terminal_ref, terminal_h) = spawn_terminal_probe(&world, &bus);

    let (p_ref, p_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart),
    );
    let (b_ref, b_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_BALANCE, DependencySpec::OnSagaStart),
    );
    let (o_ref, o_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(
            STEP_ORDER,
            DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
        )
        .with_execute_result(Err(terminal_error("order rejected"))),
    );

    let ctx = context_for(4);
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
        context: ctx,
        payload: vec![42],
    });

    wait_until(TIMEOUT, || query_terminal_counts(&terminal_ref).failed >= 1);

    assert_eq!(
        query_state(&p_ref),
        ParticipantState {
            executed_count: 1,
            compensated_count: 1
        }
    );
    assert_eq!(
        query_state(&b_ref),
        ParticipantState {
            executed_count: 1,
            compensated_count: 1
        }
    );
    assert_eq!(
        query_state(&o_ref),
        ParticipantState {
            executed_count: 1,
            compensated_count: 0
        }
    );
    p_h.shutdown();
    b_h.shutdown();
    o_h.shutdown();
    terminal_h.shutdown();
}

// ===========================================================================
// Test 5: RequireCompensation triggers full compensation chain
// ===========================================================================

#[test]
fn order_fails_require_compensation_triggers_full_compensation() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();
    bus.attach_terminal_resolver(test_policy(), "e2e-resolver")
        .expect("terminal resolver should attach");
    let (terminal_ref, terminal_h) = spawn_terminal_probe(&world, &bus);

    let (p_ref, p_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart),
    );
    let (b_ref, b_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_BALANCE, DependencySpec::OnSagaStart),
    );
    let (o_ref, o_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(
            STEP_ORDER,
            DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
        )
        .with_execute_result(Err(require_compensation_error("order partially created"))),
    );

    let ctx = context_for(5);
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
        context: ctx,
        payload: vec![42],
    });

    wait_until(TIMEOUT, || {
        let counts = query_terminal_counts(&terminal_ref);
        counts.failed >= 1 || counts.quarantined >= 1
    });

    let p = query_state(&p_ref);
    let b = query_state(&b_ref);
    let o = query_state(&o_ref);

    assert_eq!(p.executed_count, 1);
    assert_eq!(b.executed_count, 1);
    assert_eq!(o.executed_count, 1);
    assert_eq!(p.compensated_count, 1, "position should be compensated");
    assert_eq!(b.compensated_count, 1, "balance should be compensated");
    assert_eq!(o.compensated_count, 0, "order is Failed, not Completed");
    p_h.shutdown();
    b_h.shutdown();
    o_h.shutdown();
    terminal_h.shutdown();
}

// ===========================================================================
// Test 6: Position compensation fails Terminal -> SagaFailed
// ===========================================================================

#[test]
fn position_compensation_fails_terminal_causes_quarantine() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();
    let _manual_step_balance = manual_step_inbox(&bus, STEP_BALANCE);
    let _manual_step_order = manual_step_inbox(&bus, STEP_ORDER);
    bus.attach_terminal_resolver(test_policy(), "e2e-resolver")
        .expect("terminal resolver should attach");
    let (terminal_ref, terminal_h) = spawn_terminal_probe(&world, &bus);

    let (p_ref, p_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart)
            .with_compensate_result(Err(CompensationError::Terminal {
                reason: "cannot undo position".into(),
            })),
    );
    let ctx = context_for(6);
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
        context: ctx.clone(),
        payload: vec![42],
    });

    wait_until(TIMEOUT, || query_state(&p_ref).executed_count >= 1);

    let _ = bus.publish_best_effort(SagaChoreographyEvent::StepFailed {
        context: ctx.try_next_step(STEP_BALANCE).unwrap(),
        participant_id: STEP_BALANCE.into(),
        error_code: None,
        error: "balance check fatal".into(),
        requires_compensation: true,
    });

    wait_until(TIMEOUT, || {
        query_terminal_counts(&terminal_ref).quarantined >= 1
    });

    wait_until(TIMEOUT, || query_state(&p_ref).compensated_count >= 1);

    assert_eq!(
        query_terminal_counts(&terminal_ref),
        TerminalCounts {
            completed: 0,
            failed: 0,
            quarantined: 1,
        }
    );
    assert_eq!(
        query_state(&p_ref).compensated_count,
        1,
        "compensation attempted"
    );
    p_h.shutdown();
    terminal_h.shutdown();
}

// ===========================================================================
// Test 7: Balance compensation fails Ambiguous -> SagaQuarantined
// ===========================================================================

#[test]
fn balance_compensation_fails_ambiguous_causes_quarantine() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();
    bus.attach_terminal_resolver(test_policy(), "e2e-resolver")
        .expect("terminal resolver should attach");
    let (terminal_ref, terminal_h) = spawn_terminal_probe(&world, &bus);

    let (_p_ref, p_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart),
    );
    let (_b_ref, b_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_BALANCE, DependencySpec::OnSagaStart)
            .with_compensate_result(Err(CompensationError::Ambiguous {
                reason: "partial rollback".into(),
            })),
    );
    let (_o_ref, o_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(
            STEP_ORDER,
            DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
        )
        .with_execute_result(Err(require_compensation_error("order failed"))),
    );

    let ctx = context_for(7);
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
        context: ctx,
        payload: vec![42],
    });

    wait_until(TIMEOUT, || {
        query_terminal_counts(&terminal_ref).quarantined >= 1
    });
    p_h.shutdown();
    b_h.shutdown();
    o_h.shutdown();
    terminal_h.shutdown();
}

// ===========================================================================
// Test 8: Balance compensation fails Terminal -> retained quarantine
// ===========================================================================

#[test]
fn balance_compensation_fails_terminal_causes_quarantine() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();
    bus.attach_terminal_resolver(test_policy(), "e2e-resolver")
        .expect("terminal resolver should attach");
    let (terminal_ref, terminal_h) = spawn_terminal_probe(&world, &bus);

    let (_p_ref, p_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart),
    );
    let (_b_ref, b_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_BALANCE, DependencySpec::OnSagaStart)
            .with_compensate_result(Err(CompensationError::Terminal {
                reason: "transient".into(),
            })),
    );
    let (_o_ref, o_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(
            STEP_ORDER,
            DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
        )
        .with_execute_result(Err(require_compensation_error("order failed"))),
    );

    let ctx = context_for(8);
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
        context: ctx,
        payload: vec![42],
    });

    wait_until(TIMEOUT, || {
        query_terminal_counts(&terminal_ref).quarantined >= 1
    });
    assert_eq!(
        query_terminal_counts(&terminal_ref),
        TerminalCounts {
            completed: 0,
            failed: 0,
            quarantined: 1,
        }
    );
    p_h.shutdown();
    b_h.shutdown();
    o_h.shutdown();
    terminal_h.shutdown();
}

// ===========================================================================
// Test 9: Position panics -> SagaQuarantined
// ===========================================================================

#[test]
fn position_panics_emits_quarantined() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();
    let _manual_step_position = manual_step_inbox(&bus, STEP_POSITION);
    bus.attach_terminal_resolver(test_policy(), "e2e-resolver")
        .expect("terminal resolver should attach");
    let (terminal_ref, terminal_h) = spawn_terminal_probe(&world, &bus);

    // Subscribe balance and order as normal actors
    let (_b_ref, b_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_BALANCE, DependencySpec::OnSagaStart),
    );
    let (_o_ref, o_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(
            STEP_ORDER,
            DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
        ),
    );

    // Position: NOT subscribed as actor -- driven manually with panic quarantine after start
    let mut position =
        ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart).with_panic();
    position.attach_bus(bus.clone());

    let ctx = context_for(9);
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
        context: ctx.clone(),
        payload: vec![42],
    });
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run_phase_quarantined(
            &mut position,
            &ctx,
            ActiveSagaExecutionPhase::StepExecution,
            (STEP_POSITION, STEP_POSITION),
            |actor| {
                let _ = actor.execute_step(&ctx, &[]);
            },
        );
    }));

    wait_until(TIMEOUT, || {
        query_terminal_counts(&terminal_ref).quarantined >= 1
    });
    assert!(query_terminal_counts(&terminal_ref).quarantined >= 1);
    b_h.shutdown();
    o_h.shutdown();
    terminal_h.shutdown();
}

// ===========================================================================
// Test 10: Balance panics after Position succeeds
// ===========================================================================

#[test]
fn balance_panics_after_position_succeeds() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();
    let _manual_step_balance = manual_step_inbox(&bus, STEP_BALANCE);
    bus.attach_terminal_resolver(test_policy(), "e2e-resolver")
        .expect("terminal resolver should attach");
    let (terminal_ref, terminal_h) = spawn_terminal_probe(&world, &bus);

    let (p_ref, p_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart),
    );
    let (_o_ref, o_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(
            STEP_ORDER,
            DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
        ),
    );

    // Balance: NOT subscribed -- driven manually
    let mut balance =
        ConfigurableParticipant::new(STEP_BALANCE, DependencySpec::OnSagaStart).with_panic();
    balance.attach_bus(bus.clone());

    let ctx = context_for(10);
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
        context: ctx.clone(),
        payload: vec![42],
    });

    // Give position a moment to process
    std::thread::sleep(Duration::from_millis(100));

    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run_phase_quarantined(
            &mut balance,
            &ctx,
            ActiveSagaExecutionPhase::StepExecution,
            (STEP_BALANCE, STEP_BALANCE),
            |actor| {
                let _ = actor.execute_step(&ctx, &[]);
            },
        );
    }));

    wait_until(TIMEOUT, || {
        query_terminal_counts(&terminal_ref).quarantined >= 1
    });
    assert_eq!(query_state(&p_ref).executed_count, 1);
    p_h.shutdown();
    o_h.shutdown();
    terminal_h.shutdown();
}

// ===========================================================================
// Test 11: Order panics after both succeed
// ===========================================================================

#[test]
fn order_panics_after_both_succeed() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();
    let _manual_step_order = manual_step_inbox(&bus, STEP_ORDER);
    bus.attach_terminal_resolver(test_policy(), "e2e-resolver")
        .expect("terminal resolver should attach");
    let (terminal_ref, terminal_h) = spawn_terminal_probe(&world, &bus);

    let (p_ref, p_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart),
    );
    let (b_ref, b_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_BALANCE, DependencySpec::OnSagaStart),
    );

    // Order: NOT subscribed -- driven manually
    let mut order = ConfigurableParticipant::new(
        STEP_ORDER,
        DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
    )
    .with_panic();
    order.attach_bus(bus.clone());

    let ctx = context_for(11);
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
        context: ctx.clone(),
        payload: vec![42],
    });

    // Give participants a moment to process
    std::thread::sleep(Duration::from_millis(100));

    assert_eq!(query_state(&p_ref).executed_count, 1);
    assert_eq!(query_state(&b_ref).executed_count, 1);

    let order_ctx = ctx.try_next_step(STEP_ORDER).unwrap();
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run_phase_quarantined(
            &mut order,
            &order_ctx,
            ActiveSagaExecutionPhase::StepExecution,
            (STEP_ORDER, STEP_ORDER),
            |actor| {
                let _ = actor.execute_step(&order_ctx, &[]);
            },
        );
    }));

    wait_until(TIMEOUT, || {
        query_terminal_counts(&terminal_ref).quarantined >= 1
    });
    assert_eq!(
        query_state(&p_ref).compensated_count,
        0,
        "no compensation from panic"
    );
    assert_eq!(
        query_state(&b_ref).compensated_count,
        0,
        "no compensation from panic"
    );
    p_h.shutdown();
    b_h.shutdown();
    terminal_h.shutdown();
}

// ===========================================================================
// Test 12: Idempotency
// ===========================================================================

#[test]
fn duplicate_saga_started_is_deduped() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();
    bus.attach_terminal_resolver(test_policy(), "e2e-resolver")
        .expect("terminal resolver should attach");
    let (terminal_ref, terminal_h) = spawn_terminal_probe(&world, &bus);

    let (p_ref, p_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart),
    );
    let (b_ref, b_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_BALANCE, DependencySpec::OnSagaStart),
    );
    let (o_ref, o_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(
            STEP_ORDER,
            DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
        ),
    );

    let ctx = context_for(12);
    let event = SagaChoreographyEvent::SagaStarted {
        context: ctx,
        payload: vec![42],
    };
    let _ = bus.publish_best_effort(event.clone());
    let _ = bus.publish_best_effort(event);

    wait_until(TIMEOUT, || {
        query_terminal_counts(&terminal_ref).completed >= 1
    });

    assert_eq!(query_state(&p_ref).executed_count, 1);
    assert_eq!(query_state(&b_ref).executed_count, 1);
    assert_eq!(query_state(&o_ref).executed_count, 1);
    p_h.shutdown();
    b_h.shutdown();
    o_h.shutdown();
    terminal_h.shutdown();
}

// ===========================================================================
// Test 13: AllOf partial dependency does not fire
// ===========================================================================

#[test]
fn order_does_not_fire_on_partial_dependency() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();
    let _manual_step_position = manual_step_inbox(&bus, STEP_POSITION);
    let _manual_step_balance = manual_step_inbox(&bus, STEP_BALANCE);

    let (o_ref, o_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(
            STEP_ORDER,
            DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
        ),
    );

    let ctx = context_for(13);
    restore_start(&bus, &ctx);

    // Only one StepCompleted
    let _ = bus.publish_best_effort(SagaChoreographyEvent::step_completed(
        ctx.try_next_step(STEP_POSITION).unwrap(),
        vec![],
        vec![42],
        false,
    ));

    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        query_state(&o_ref).executed_count,
        0,
        "should not fire with only one dependency"
    );

    // Second StepCompleted
    let _ = bus.publish_best_effort(SagaChoreographyEvent::step_completed(
        ctx.try_next_step(STEP_BALANCE).unwrap(),
        vec![],
        vec![42],
        false,
    ));

    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        query_state(&o_ref).executed_count,
        1,
        "should fire once both dependencies met"
    );
    o_h.shutdown();
}

// ===========================================================================
// Test 14: Terminal latch
// ===========================================================================

#[test]
fn terminal_latch_prevents_duplicate_events() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();
    bus.attach_terminal_resolver(test_policy(), "e2e-resolver")
        .expect("terminal resolver should attach");
    let (terminal_ref, terminal_h) = spawn_terminal_probe(&world, &bus);

    let (_p_ref, p_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart),
    );
    let (_b_ref, b_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_BALANCE, DependencySpec::OnSagaStart),
    );
    let (_o_ref, o_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(
            STEP_ORDER,
            DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
        ),
    );

    let ctx = context_for(14);
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
        context: ctx.clone(),
        payload: vec![42],
    });

    wait_until(TIMEOUT, || {
        query_terminal_counts(&terminal_ref).completed >= 1
    });
    assert_eq!(query_terminal_counts(&terminal_ref).completed, 1);

    // Publish extra StepCompleted for same saga
    let _ = bus.publish_best_effort(SagaChoreographyEvent::step_completed(
        ctx.try_next_step("extra_step").unwrap(),
        vec![],
        vec![],
        false,
    ));

    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        query_terminal_counts(&terminal_ref).completed,
        1,
        "terminal latch should prevent duplicates"
    );
    p_h.shutdown();
    b_h.shutdown();
    o_h.shutdown();
    terminal_h.shutdown();
}

// ===========================================================================
// Test 15: Duplicate dependency replay after execution does not re-fire order
// ===========================================================================

#[test]
fn duplicate_dependency_completion_after_order_executes_is_deduped() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();
    bus.attach_terminal_resolver(test_policy(), "e2e-resolver")
        .expect("terminal resolver should attach");
    let (terminal_ref, terminal_h) = spawn_terminal_probe(&world, &bus);

    let (_p_ref, p_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart),
    );
    let (_b_ref, b_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_BALANCE, DependencySpec::OnSagaStart),
    );
    let (o_ref, o_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(
            STEP_ORDER,
            DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
        ),
    );

    let ctx = context_for(15);
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
        context: ctx.clone(),
        payload: vec![42],
    });

    wait_until(TIMEOUT, || {
        query_terminal_counts(&terminal_ref).completed >= 1
    });
    assert_eq!(query_state(&o_ref).executed_count, 1);

    let _ = bus.publish_best_effort(SagaChoreographyEvent::step_completed(
        ctx.try_next_step(STEP_BALANCE).unwrap(),
        vec![],
        vec![42],
        true,
    ));

    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        query_state(&o_ref).executed_count,
        1,
        "duplicate dependency replay must not re-execute the dependent actor"
    );
    assert_eq!(query_terminal_counts(&terminal_ref).completed, 1);
    p_h.shutdown();
    b_h.shutdown();
    o_h.shutdown();
    terminal_h.shutdown();
}

// ===========================================================================
// Test 16: Duplicate compensation request does not re-run compensation
// ===========================================================================

#[test]
fn duplicate_compensation_request_is_deduped() {
    let _serial = serial_test_guard();
    let ctx = context_for(16);

    // Part 1: participant-side duplicate CompensationRequested deduplication
    // without an activated resolver owning this saga type.
    let mut position = ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart);
    SagaIngress::sync_participant(
        &mut position,
        SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: vec![42],
        },
    )
    .detached()
    .apply();
    assert_eq!(position.executed_count, 1);
    assert_eq!(position.compensated_count, 0);

    let compensation = SagaChoreographyEvent::CompensationRequested {
        context: ctx.try_next_step(STEP_ORDER).unwrap(),
        failed_step: STEP_ORDER.into(),
        reason: "order failed after partial side effects".into(),
        failure: icanact_saga_choreography::SagaFailureDetails::new(
            STEP_ORDER,
            "order-participant",
            None,
            "order failed after partial side effects",
            1,
        ),
        steps_to_compensate: vec![STEP_POSITION.into()],
    };
    SagaIngress::sync_participant(&mut position, compensation.clone())
        .detached()
        .apply();
    SagaIngress::sync_participant(&mut position, compensation.clone())
        .detached()
        .apply();
    assert_eq!(
        position.compensated_count, 1,
        "duplicate compensation requests must not re-run compensation"
    );

    // Part 2: PB-08 authority check — external CompensationRequested on a bus
    // with an activated terminal resolver must be rejected.
    let resolver_bus = new_e2e_bus();
    resolver_bus
        .attach_terminal_resolver(test_policy(), "e2e-resolver")
        .expect("terminal resolver should attach");
    let rejected = resolver_bus.publish_strict(compensation);
    assert!(
        matches!(
            rejected,
            Err(icanact_saga_choreography::SagaBusPublishError::AdmissionRejected { .. })
        ),
        "external CompensationRequested on an activated resolver must be rejected: {rejected:?}"
    );
}

// ===========================================================================
// Test 17: Duplicate position approval does not double-fire order
// ===========================================================================

#[test]
fn duplicate_position_approval_before_balance_keeps_order_exactly_once() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();

    let (p_ref, p_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart),
    );
    let (b_ref, b_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_BALANCE, DependencySpec::OnSagaStart),
    );
    let (o_ref, o_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(
            STEP_ORDER,
            DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
        ),
    );

    let ctx = context_for(17);
    restore_start(&bus, &ctx);
    let _ = bus.publish_best_effort(SagaChoreographyEvent::step_completed(
        ctx.try_next_step(STEP_POSITION).unwrap(),
        vec![],
        vec![42],
        true,
    ));
    let _ = bus.publish_best_effort(SagaChoreographyEvent::step_completed(
        ctx.try_next_step(STEP_POSITION).unwrap(),
        vec![],
        vec![42],
        true,
    ));

    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(query_state(&o_ref).executed_count, 0);

    let _ = bus.publish_best_effort(SagaChoreographyEvent::step_completed(
        ctx.try_next_step(STEP_BALANCE).unwrap(),
        vec![],
        vec![42],
        true,
    ));

    wait_until(TIMEOUT, || query_state(&o_ref).executed_count >= 1);
    assert_eq!(query_state(&p_ref).executed_count, 0);
    assert_eq!(query_state(&b_ref).executed_count, 0);
    assert_eq!(query_state(&o_ref).executed_count, 1);

    let _ = bus.publish_best_effort(SagaChoreographyEvent::step_completed(
        ctx.try_next_step(STEP_POSITION).unwrap(),
        vec![],
        vec![42],
        true,
    ));

    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(query_state(&o_ref).executed_count, 1);
    p_h.shutdown();
    b_h.shutdown();
    o_h.shutdown();
}

// ===========================================================================
// Test 18: Duplicate balance approval does not double-fire order
// ===========================================================================

#[test]
fn duplicate_balance_approval_before_position_keeps_order_exactly_once() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();

    let (p_ref, p_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart),
    );
    let (b_ref, b_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_BALANCE, DependencySpec::OnSagaStart),
    );
    let (o_ref, o_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(
            STEP_ORDER,
            DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
        ),
    );

    let ctx = context_for(18);
    restore_start(&bus, &ctx);
    let _ = bus.publish_best_effort(SagaChoreographyEvent::step_completed(
        ctx.try_next_step(STEP_BALANCE).unwrap(),
        vec![],
        vec![42],
        true,
    ));
    let _ = bus.publish_best_effort(SagaChoreographyEvent::step_completed(
        ctx.try_next_step(STEP_BALANCE).unwrap(),
        vec![],
        vec![42],
        true,
    ));

    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(query_state(&o_ref).executed_count, 0);

    let _ = bus.publish_best_effort(SagaChoreographyEvent::step_completed(
        ctx.try_next_step(STEP_POSITION).unwrap(),
        vec![],
        vec![42],
        true,
    ));

    wait_until(TIMEOUT, || query_state(&o_ref).executed_count >= 1);
    assert_eq!(query_state(&p_ref).executed_count, 0);
    assert_eq!(query_state(&b_ref).executed_count, 0);
    assert_eq!(query_state(&o_ref).executed_count, 1);

    let _ = bus.publish_best_effort(SagaChoreographyEvent::step_completed(
        ctx.try_next_step(STEP_BALANCE).unwrap(),
        vec![],
        vec![42],
        true,
    ));

    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(query_state(&o_ref).executed_count, 1);
    p_h.shutdown();
    b_h.shutdown();
    o_h.shutdown();
}

// ===========================================================================
// Test 19: Duplicate approvals on both sides still produce one order
// ===========================================================================

#[test]
fn duplicate_both_approvals_still_produce_single_order_execution() {
    let _serial = serial_test_guard();
    let world = TestWorld::new();
    let bus = new_e2e_bus();
    bus.attach_terminal_resolver(test_policy(), "e2e-resolver")
        .expect("terminal resolver should attach");
    let (terminal_ref, terminal_h) = spawn_terminal_probe(&world, &bus);

    let (p_ref, p_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart),
    );
    let (b_ref, b_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(STEP_BALANCE, DependencySpec::OnSagaStart),
    );
    let (o_ref, o_h) = spawn_and_subscribe(
        &world,
        &bus,
        ConfigurableParticipant::new(
            STEP_ORDER,
            DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
        ),
    );

    let ctx = context_for(19);
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
        context: ctx.clone(),
        payload: vec![42],
    });

    wait_until(TIMEOUT, || {
        query_terminal_counts(&terminal_ref).completed >= 1
    });
    assert_eq!(query_state(&p_ref).executed_count, 1);
    assert_eq!(query_state(&b_ref).executed_count, 1);
    assert_eq!(query_state(&o_ref).executed_count, 1);

    let duplicate_position = SagaChoreographyEvent::step_completed(
        ctx.try_next_step(STEP_POSITION).unwrap(),
        vec![],
        vec![42],
        true,
    );
    let duplicate_balance = SagaChoreographyEvent::step_completed(
        ctx.try_next_step(STEP_BALANCE).unwrap(),
        vec![],
        vec![42],
        true,
    );
    let _ = bus.publish_best_effort(duplicate_position.clone());
    let _ = bus.publish_best_effort(duplicate_balance.clone());
    let _ = bus.publish_best_effort(duplicate_position);
    let _ = bus.publish_best_effort(duplicate_balance);

    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(query_state(&p_ref).executed_count, 1);
    assert_eq!(query_state(&b_ref).executed_count, 1);
    assert_eq!(query_state(&o_ref).executed_count, 1);
    assert_eq!(query_terminal_counts(&terminal_ref).completed, 1);
    p_h.shutdown();
    b_h.shutdown();
    o_h.shutdown();
    terminal_h.shutdown();
}

#[cfg(feature = "lmdb")]
mod publication_admission {
    use super::*;
    use icanact_saga_choreography::{
        LmdbTerminalResolverJournal, SagaBusPublishError, SagaReplyToHandle, SagaTerminalOutcome,
    };
    use std::sync::{Arc, mpsc};

    fn attach(bus: &SagaChoreographyBus, path: &std::path::Path) {
        let journal = LmdbTerminalResolverJournal::open(path, SAGA_TYPE).unwrap();
        bus.attach_durable_terminal_resolver(test_policy(), "e2e-resolver", Arc::new(journal))
            .unwrap();
    }

    fn started(context: &SagaContext) -> SagaChoreographyEvent {
        SagaChoreographyEvent::SagaStarted {
            context: context.clone(),
            payload: vec![42],
        }
    }

    fn completed(context: &SagaContext, step: &str) -> SagaChoreographyEvent {
        SagaChoreographyEvent::step_completed(
            context.try_next_step(step).unwrap(),
            vec![],
            vec![42],
            false,
        )
    }

    #[test]
    fn unadmitted_publications_do_not_trigger_participants() {
        let dir = tempfile::tempdir().unwrap();
        let world = TestWorld::new();
        let bus = new_e2e_bus();
        attach(&bus, dir.path());
        let inbox = manual_step_inbox(&bus, STEP_POSITION);
        manual_step_inbox(&bus, STEP_BALANCE);
        let (order, _handle) = spawn_and_subscribe(
            &world,
            &bus,
            ConfigurableParticipant::new(
                STEP_ORDER,
                DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
            ),
        );
        bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();

        let unknown = context_for(9201);
        let admitted = context_for(9202);
        let same_id_other_start = context_for(9202);
        bus.publish_strict(started(&admitted)).unwrap();
        inbox.lock().unwrap().clear();
        for context in [unknown, same_id_other_start] {
            let strict = bus.publish_strict(completed(&context, STEP_POSITION));
            let best_effort = bus.publish_best_effort(completed(&context, STEP_BALANCE));
            assert!(matches!(
                strict,
                Err(SagaBusPublishError::AdmissionRejected { .. })
            ));
            assert_eq!((best_effort.attempted, best_effort.delivered), (0, 0));
            assert!(inbox.lock().unwrap().is_empty());
            assert!(bus.read_durable_run_events(&context).unwrap().is_empty());
            assert!(bus.take_terminal_outcome_for_run(&context).is_none());
        }
        assert!(bus.detach_terminal_resolver(SAGA_TYPE));
        assert!(matches!(
            bus.publish_strict(completed(&admitted, STEP_POSITION)),
            Err(SagaBusPublishError::AdmissionRejected { .. })
        ));
        let best_effort = bus.publish_best_effort(completed(&admitted, STEP_BALANCE));
        assert_eq!((best_effort.attempted, best_effort.delivered), (0, 0));
        assert!(inbox.lock().unwrap().is_empty());
        assert!(bus.take_terminal_outcome_for_run(&admitted).is_none());
        assert_eq!(query_state(&order).executed_count, 0);
    }

    #[test]
    fn delayed_start_cannot_execute_after_the_run_is_quarantined() {
        let dir = tempfile::tempdir().unwrap();
        let bus = new_e2e_bus();
        attach(&bus, dir.path());
        let inbox = manual_step_inbox(&bus, STEP_POSITION);
        manual_step_inbox(&bus, STEP_BALANCE);
        manual_step_inbox(&bus, STEP_ORDER);
        bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
        let ctx = context_for(9206);
        bus.publish_strict(started(&ctx)).unwrap();
        let delayed = inbox.lock().unwrap().remove(0);
        bus.publish_strict(SagaChoreographyEvent::SagaQuarantined {
            context: ctx.try_next_step(STEP_BALANCE).unwrap(),
            reason: "balance outcome unknown".into(),
            step: STEP_BALANCE.into(),
            participant_id: "balance".into(),
        })
        .unwrap();
        wait_until(Duration::from_secs(3), || {
            matches!(
                bus.take_terminal_outcome_for_run(&ctx),
                Some(SagaTerminalOutcome::Quarantined { .. })
            )
        });
        let mut position = ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart);
        position.attach_bus(bus);
        SagaIngress::sync_participant(&mut position, delayed).apply();
        assert_eq!(position.executed_count, 0);
    }

    #[test]
    fn late_effects_after_failure_reach_the_resolver_without_triggering_participants() {
        let dir = tempfile::tempdir().unwrap();
        let world = TestWorld::new();
        let bus = new_e2e_bus();
        attach(&bus, dir.path());
        let inbox = manual_step_inbox(&bus, STEP_POSITION);
        manual_step_inbox(&bus, STEP_BALANCE);
        let (order, _handle) = spawn_and_subscribe(
            &world,
            &bus,
            ConfigurableParticipant::new(
                STEP_ORDER,
                DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
            ),
        );
        bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();

        let context = context_for(9205);
        bus.publish_strict(started(&context)).unwrap();
        // Settle both expected on-start branches before publishing late evidence.
        for step in [STEP_POSITION, STEP_BALANCE] {
            bus.publish_strict(SagaChoreographyEvent::step_failed_default(
                context.try_next_step(step).unwrap(),
                "rejected".into(),
                false,
            ))
            .unwrap();
        }
        wait_until(Duration::from_secs(3), || {
            matches!(
                bus.take_terminal_outcome_for_run(&context),
                Some(SagaTerminalOutcome::Failed { .. })
            )
        });
        inbox.lock().unwrap().clear();

        let late = |step| {
            SagaChoreographyEvent::step_completed(
                context.try_next_step(step).unwrap(),
                vec![],
                vec![42],
                true,
            )
        };
        let strict = bus.publish_strict(late(STEP_POSITION)).unwrap();
        let best_effort = bus.publish_best_effort(late(STEP_BALANCE));
        assert_eq!((strict.attempted, strict.delivered), (1, 1));
        assert_eq!((best_effort.attempted, best_effort.delivered), (1, 1));
        wait_until(Duration::from_secs(3), || {
            matches!(
                bus.take_terminal_outcome_for_run(&context),
                Some(SagaTerminalOutcome::Quarantined { .. })
            )
        });
        let history = bus.read_durable_run_events(&context).unwrap();
        assert!(
            history
                .iter()
                .any(|entry| matches!(entry.event, SagaChoreographyEvent::StepCompleted { .. }))
        );
        assert!(
            history
                .iter()
                .any(|entry| matches!(entry.event, SagaChoreographyEvent::SagaQuarantined { .. }))
        );
        assert!(
            inbox
                .lock()
                .unwrap()
                .iter()
                .all(|event| !matches!(event, SagaChoreographyEvent::StepCompleted { .. }))
        );
        assert_eq!(query_state(&order).executed_count, 0);
    }

    #[test]
    fn pre_attach_terminal_cannot_satisfy_a_waiter_or_replace_durable_success() {
        let dir = tempfile::tempdir().unwrap();
        let bus = new_e2e_bus();
        let context = context_for(9203);
        let (registered, registration) = mpsc::channel();
        let waiter_bus = bus.clone();
        let waiter_context = context.clone();
        let (probe, _handle) = local_sync::mpsc::spawn(8, move |reply: SagaReplyToHandle| {
            registered
                .send(waiter_bus.register_terminal_reply_for_run(&waiter_context, reply))
                .unwrap();
        });
        let pending = probe.ask_delegated(|reply| reply).unwrap();
        registration
            .recv_timeout(Duration::from_secs(3))
            .unwrap()
            .unwrap();

        let strict = bus.publish_strict(SagaChoreographyEvent::saga_failed_default(
            context.clone(),
            "early".into(),
        ));
        let best_effort = bus.publish_best_effort(SagaChoreographyEvent::saga_failed_default(
            context.clone(),
            "early best effort".into(),
        ));

        attach(&bus, dir.path());
        for step in [STEP_POSITION, STEP_BALANCE, STEP_ORDER] {
            manual_step_inbox(&bus, step);
        }
        bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
        bus.publish_strict(started(&context)).unwrap();
        for step in [STEP_POSITION, STEP_BALANCE, STEP_ORDER] {
            bus.publish_strict(completed(&context, step)).unwrap();
        }

        assert!(matches!(
            pending
                .wait_timeout(Duration::from_secs(3))
                .unwrap()
                .unwrap()
                .outcome,
            SagaTerminalOutcome::Completed { .. }
        ));
        assert!(matches!(
            bus.take_terminal_outcome_for_run(&context),
            Some(SagaTerminalOutcome::Completed { .. })
        ));
        assert!(
            bus.read_durable_run_events(&context)
                .unwrap()
                .iter()
                .any(|entry| matches!(entry.event, SagaChoreographyEvent::SagaCompleted { .. }))
        );
        assert!(matches!(
            strict,
            Err(SagaBusPublishError::AdmissionRejected { .. })
        ));
        assert_eq!((best_effort.attempted, best_effort.delivered), (0, 0));
    }

    #[test]
    fn admitted_start_can_publish_reentrant_completions_during_fanout() {
        let dir = tempfile::tempdir().unwrap();
        let bus = new_e2e_bus();
        attach(&bus, dir.path());
        for step in [STEP_POSITION, STEP_BALANCE, STEP_ORDER] {
            manual_step_inbox(&bus, step);
        }
        bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
        let callback_bus = bus.clone();
        let sub = bus
            .subscribe_checked_fn(SAGA_TYPE, move |event| {
                if let SagaChoreographyEvent::SagaStarted { context, .. } = event {
                    for step in [STEP_POSITION, STEP_BALANCE, STEP_ORDER] {
                        callback_bus
                            .publish_strict(completed(context, step))
                            .unwrap();
                    }
                }
                true
            })
            .unwrap();
        let context = context_for(9204);
        bus.publish_strict(started(&context)).unwrap();
        assert!(bus.unsubscribe(sub));
        wait_until(Duration::from_secs(3), || {
            matches!(
                bus.take_terminal_outcome_for_run(&context),
                Some(SagaTerminalOutcome::Completed { .. })
            )
        });
        let history = bus.read_durable_run_events(&context).unwrap();
        assert!(matches!(
            history.first().unwrap().event,
            SagaChoreographyEvent::SagaStarted { .. }
        ));
        assert!(matches!(
            history.last().unwrap().event,
            SagaChoreographyEvent::SagaCompleted { .. }
        ));
    }
}
