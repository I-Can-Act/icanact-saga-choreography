//! Managed execution, replay and delivery boundaries with LMDB on both sides.
use icanact_saga_choreography::*;
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

const SAGA_TYPE: &str = "order_lifecycle";
const STEP_POSITION: &str = "check_position";
const STEP_BALANCE: &str = "check_balance";
const STEP_ORDER: &str = "create_order";

define_saga_workflow_contract! {
    struct Order {
        saga_type: "order_lifecycle",
        first_step: check_position,
        failure_authority: any,
        success_criteria: all_of [check_position, check_balance, create_order],
        overall_timeout_ms: 60_000,
        stalled_timeout_ms: 30_000,
        steps: {
            check_position => { participant: "position", depends_on: on_start },
            check_balance => { participant: "balance", depends_on: on_start },
            create_order => { participant: "order", depends_on: all_of [check_position, check_balance] }
        }
    }
}

define_saga_workflow_contract! {
    struct Serial {
        saga_type: "order_lifecycle",
        first_step: check_position,
        failure_authority: any,
        success_criteria: all_of [create_order],
        overall_timeout_ms: 60_000,
        stalled_timeout_ms: 30_000,
        steps: {
            check_position => { participant: "position", depends_on: on_start },
            check_balance => { participant: "balance", depends_on: after [check_position] },
            create_order => { participant: "order", depends_on: after [check_balance] }
        }
    }
}

fn context_for(id: u64) -> SagaContext {
    SagaContext::try_new_root(SagaId::new(id), SAGA_TYPE, STEP_POSITION).unwrap()
}

fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) {
    let start = Instant::now();
    while !pred() {
        assert!(start.elapsed() < timeout, "event timeout");
        std::thread::sleep(Duration::from_millis(2));
    }
}

// Capture FIFO event delivery so the test can choose exactly when a participant
// dequeues the event. Business code runs only via managed SagaIngress.
fn manual_step_inbox(
    bus: &SagaChoreographyBus,
    step: &str,
) -> Arc<Mutex<Vec<SagaChoreographyEvent>>> {
    let inbox = Arc::new(Mutex::new(Vec::new()));
    let tx = inbox.clone();
    bus.subscribe_workflow_step_fn(SAGA_TYPE, step, move |e| {
        tx.lock().unwrap().push(e.clone());
        true
    })
    .unwrap();
    inbox
}
struct Participant {
    step: &'static str,
    deps: DependencySpec,
    support: SagaParticipantSupport<LmdbParticipantStore>,
    executed_count: usize,
}
impl HasSagaParticipantSupport for Participant {
    type Store = LmdbParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.support
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.support
    }
}
impl SagaParticipant for Participant {
    fn step_name(&self) -> &str {
        self.step
    }
    fn saga_types(&self) -> &[&'static str] {
        &[SAGA_TYPE]
    }
    fn depends_on(&self) -> DependencySpec {
        self.deps
    }
    fn execute_step(&mut self, _: &SagaContext, _: &[u8]) -> Result<StepOutput, StepError> {
        self.executed_count += 1;
        Ok(StepOutput::Completed {
            output: vec![1],
            compensation_data: vec![2],
        })
    }
    fn compensate_step(
        &mut self,
        _: &SagaContext,
        _: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        Ok(CompensationOutput::Completed)
    }
}

fn actor(
    bus: &SagaChoreographyBus,
    dir: &tempfile::TempDir,
    key: &str,
    step: &'static str,
    deps: DependencySpec,
) -> Participant {
    let store = LmdbParticipantStore::open(dir.path(), key).unwrap();
    let mut support = SagaParticipantSupport::new(store);
    support.attach_bus(bus.clone()).unwrap();
    Participant {
        step,
        deps,
        support,
        executed_count: 0,
    }
}

fn apply(p: &mut Participant, e: SagaChoreographyEvent) {
    SagaIngress::sync_participant(p, e).apply();
}
// A no-op request for an unrelated identity waits for earlier resolver messages.
fn drain(bus: &SagaChoreographyBus) {
    assert!(!bus.evict_reconciled_quarantine(&context_for(9999)).unwrap());
}
const WAIT: Duration = Duration::from_secs(4);
fn setup<C: SagaWorkflowContract>(dir: &tempfile::TempDir) -> SagaChoreographyBus {
    let bus = SagaChoreographyBus::new();
    let j = LmdbTerminalResolverJournal::open(dir.path(), SAGA_TYPE).unwrap();
    let _setup = bus
        .workflow::<C>()
        .unwrap()
        .attach_durable_resolver("qa", Arc::new(j))
        .unwrap();
    bus
}

fn start(bus: &SagaChoreographyBus, c: &SagaContext) {
    bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: c.clone(),
        payload: vec![42],
    })
    .unwrap();
}

fn done(c: &SagaContext, name: &str) -> SagaChoreographyEvent {
    SagaChoreographyEvent::step_completed(c.try_next_step(name).unwrap(), vec![], vec![42], true)
}

fn history(bus: &SagaChoreographyBus, c: &SagaContext) -> Vec<&'static str> {
    bus.read_durable_run_events(c)
        .unwrap()
        .iter()
        .map(|e| e.event.event_type())
        .collect()
}

#[test]
fn quarantine_accepted_while_earlier_ticket_is_busy() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Order>(&dir);
    let inbox = manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    manual_step_inbox(&bus, STEP_ORDER);
    let mut p = actor(
        &bus,
        &dir,
        "position",
        STEP_POSITION,
        DependencySpec::OnSagaStart,
    );
    let c = context_for(9801);
    start(&bus, &c);
    let delayed = inbox.lock().unwrap().remove(0);
    let (entered, ready) = mpsc::channel();
    let (release, rx) = mpsc::channel();
    let rx = Mutex::new(rx);
    bus.subscribe_checked_fn(SAGA_TYPE, move |e| {
        if let SagaChoreographyEvent::StepStarted { context } = e
            && context.step_name() == STEP_BALANCE
        {
            entered.send(()).unwrap();
            rx.lock().unwrap().recv_timeout(WAIT).unwrap();
        }
        true
    })
    .unwrap();
    let b = bus.clone();
    let context = c.try_next_step(STEP_BALANCE).unwrap();
    let busy = std::thread::spawn(move || {
        b.publish_strict(SagaChoreographyEvent::StepStarted { context })
    });
    ready.recv_timeout(WAIT).unwrap();
    bus.publish_strict(SagaChoreographyEvent::SagaQuarantined {
        context: c.try_next_step(STEP_BALANCE).unwrap(),
        reason: "uncertain".into(),
        step: STEP_BALANCE.into(),
        participant_id: "balance".into(),
    })
    .unwrap();
    assert!(
        inbox
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. }))
    );
    apply(&mut p, delayed);
    release.send(()).unwrap();
    busy.join().unwrap().unwrap();
    drain(&bus);
    assert!(history(&bus, &c).contains(&"saga_quarantined"));
    assert_eq!(
        history(&bus, &c)
            .iter()
            .filter(|e| **e == "saga_quarantined")
            .count(),
        1
    );
    assert_eq!(p.executed_count, 0);
    // The admission stop is per run, not a pause on the workflow.
    let other = context_for(9807);
    start(&bus, &other);
    let event = inbox.lock().unwrap().iter().find(|e| matches!(
        e, SagaChoreographyEvent::SagaStarted { context,.. } if context.saga_id() == other.saga_id()
    )).unwrap().clone();
    apply(&mut p, event);
    assert_eq!(p.executed_count, 1);
}

#[test]
fn no_new_order_during_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Order>(&dir);
    let undo = manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    let inbox = manual_step_inbox(&bus, STEP_ORDER);
    let mut order = actor(
        &bus,
        &dir,
        "order",
        STEP_ORDER,
        DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
    );
    let c = context_for(9802);
    start(&bus, &c);
    bus.publish_strict(done(&c, STEP_POSITION)).unwrap();
    bus.publish_strict(SagaChoreographyEvent::step_failed_default(
        c.try_next_step(STEP_BALANCE).unwrap(),
        "declined".into(),
        false,
    ))
    .unwrap();
    wait_until(WAIT, || {
        undo.lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::CompensationRequested { .. }))
    });
    let before = history(&bus, &c);
    assert!(before.contains(&"compensation_requested"));
    let late = bus.publish_strict(done(&c, STEP_BALANCE)).unwrap();
    assert_eq!((late.attempted, late.delivered), (1, 1));
    drain(&bus);
    let queued = std::mem::take(&mut *inbox.lock().unwrap());
    for e in queued {
        apply(&mut order, e);
    }
    drain(&bus);
    let after = history(&bus, &c);
    assert_eq!(after.iter().filter(|e| **e == "step_completed").count(), 2);
    assert!(!after.contains(&"step_started"));
    assert_eq!(order.executed_count, 0);

    // Reopen while the first undo is pending. The late balance result remains
    // owed even though it did not trigger the order participant.
    drop(order);
    let released = bus.release_waiter();
    drop(bus);
    assert!(released.wait_timeout(WAIT));
    let bus = setup::<Order>(&dir);
    manual_step_inbox(&bus, STEP_POSITION);
    let balance = manual_step_inbox(&bus, STEP_BALANCE);
    manual_step_inbox(&bus, STEP_ORDER);
    bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
    assert!(
        bus.publish_strict(SagaChoreographyEvent::StepStarted {
            context: c.try_next_step(STEP_ORDER).unwrap(),
        })
        .is_err()
    );
    let ack = |step: &str| {
        bus.publish_strict(SagaChoreographyEvent::CompensationCompleted {
            context: c.try_next_step(step).unwrap(),
        })
        .unwrap();
        drain(&bus);
    };
    ack(STEP_POSITION);
    assert!(balance.lock().unwrap().iter().any(|event| matches!(
        event, SagaChoreographyEvent::CompensationRequested { steps_to_compensate, .. }
            if steps_to_compensate.len() == 1 && steps_to_compensate[0].as_ref() == STEP_BALANCE
    )));
    assert!(bus.take_terminal_outcome_for_run(&c).is_none());
    ack(STEP_BALANCE);
    assert!(matches!(
        bus.take_terminal_outcome_for_run(&c),
        Some(SagaTerminalOutcome::Failed { .. })
    ));
}

icanact_saga_choreography::define_saga_workflow_contract! {
    struct Race {
        saga_type: "order_lifecycle",
        first_step: check_position,
        failure_authority: any,
        success_criteria: any_of [check_position, check_balance],
        overall_timeout_ms: 60_000,
        stalled_timeout_ms: 30_000,
        steps: {
            check_position => { participant: "position", depends_on: on_start },
            check_balance => { participant: "balance", depends_on: on_start }
        }
    }
}

#[test]
fn late_loser_does_not_reverse_success() {
    finish_race::<Race>(false);
}

#[test]
fn terminal_before_idle_branch_does_not_reverse_success() {
    finish_race::<Race>(true);
}

define_saga_workflow_contract! {
    struct PartialQuorum {
        saga_type: "order_lifecycle",
        first_step: check_position,
        failure_authority: any,
        success_criteria: quorum (1, [check_position, check_balance]),
        overall_timeout_ms: 60_000,
        stalled_timeout_ms: 30_000,
        steps: {
            check_position => { participant: "position", depends_on: on_start },
            check_balance => { participant: "balance", depends_on: on_start }
        }
    }
}

#[test]
fn partial_quorum_ignores_a_late_branch_in_either_order() {
    finish_race::<PartialQuorum>(false);
    finish_race::<PartialQuorum>(true);
}

fn finish_race<C: SagaWorkflowContract>(terminal_first: bool) {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<C>(&dir);
    manual_step_inbox(&bus, STEP_POSITION);
    let inbox = manual_step_inbox(&bus, STEP_BALANCE);
    let mut loser = actor(
        &bus,
        &dir,
        "balance",
        STEP_BALANCE,
        DependencySpec::OnSagaStart,
    );
    let c = context_for(9803);
    start(&bus, &c);
    let delayed = inbox.lock().unwrap().remove(0);
    bus.publish_strict(done(&c, STEP_POSITION)).unwrap();
    wait_until(WAIT, || {
        matches!(
            bus.take_terminal_outcome_for_run(&c),
            Some(SagaTerminalOutcome::Completed { .. })
        )
    });
    if terminal_first {
        wait_until(WAIT, || {
            inbox
                .lock()
                .unwrap()
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaCompleted { .. }))
        });
        let terminal = inbox
            .lock()
            .unwrap()
            .iter()
            .find(|e| matches!(e, SagaChoreographyEvent::SagaCompleted { .. }))
            .unwrap()
            .clone();
        apply(&mut loser, terminal);
    }
    apply(&mut loser, delayed);
    drain(&bus);
    let expected = ["saga_started", "step_completed", "saga_completed"];
    assert_eq!(history(&bus, &c), expected);
    assert_eq!(loser.executed_count, 0);
    drop(loser);
    let released = bus.release_waiter();
    drop(bus);
    assert!(released.wait_timeout(WAIT));
    let reopened = setup::<C>(&dir);
    let mut cold = actor(
        &reopened,
        &dir,
        "balance",
        STEP_BALANCE,
        DependencySpec::OnSagaStart,
    );
    let events = icanact_saga_choreography::durability::recover_participant_startup_for_saga_type(
        &mut cold.support,
        STEP_BALANCE,
        SAGA_TYPE,
    )
    .unwrap();
    assert!(events.is_empty(), "{events:?}");
    reopened
        .activate_terminal_resolver_recovery(SAGA_TYPE)
        .unwrap();
    assert_eq!(history(&reopened, &c), expected);
    assert!(reopened.take_terminal_outcome_for_run(&c).is_none());
}

icanact_saga_choreography::define_saga_workflow_contract! {
    struct Chain {
        saga_type: "order_lifecycle",
        first_step: check_position,
        failure_authority: any,
        success_criteria: all_of [check_balance, create_order],
        overall_timeout_ms: 60_000,
        stalled_timeout_ms: 30_000,
        steps: {
            check_position => { participant: "position", depends_on: on_start },
            check_balance => { participant: "balance", depends_on: on_start },
            create_order => { participant: "order", depends_on: after [check_position] }
        }
    }
}

#[test]
fn replacement_same_store_control() {
    replace(false, false);
    replace(false, true);
}

#[test]
fn replacement_fresh_store() {
    replace(true, false);
    replace(true, true);
}

fn replace(new_key: bool, reopen: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut bus = setup::<Chain>(&dir);
    manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    let c = context_for(9804);
    let mut total = 0;
    for first in [true, false] {
        if !first && reopen {
            let released = bus.release_waiter();
            drop(bus);
            assert!(released.wait_timeout(WAIT));
            bus = setup::<Chain>(&dir);
            manual_step_inbox(&bus, STEP_POSITION);
            manual_step_inbox(&bus, STEP_BALANCE);
        }
        let key = if first || !new_key {
            "order"
        } else {
            "order-replacement"
        };
        let mut p = actor(
            &bus,
            &dir,
            key,
            STEP_ORDER,
            DependencySpec::After(STEP_POSITION),
        );
        let (tx, rx) = mpsc::channel();
        let sub = bus
            .subscribe_workflow_step_fn(SAGA_TYPE, STEP_ORDER, move |e| {
                if let SagaChoreographyEvent::StepCompleted { context, .. } = e
                    && context.step_name() == STEP_POSITION
                {
                    tx.send(e.clone()).unwrap();
                }
                true
            })
            .unwrap();
        if first {
            start(&bus, &c);
        } else if reopen {
            bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
        }
        bus.publish_strict(done(&c, STEP_POSITION)).unwrap();
        apply(&mut p, rx.recv_timeout(WAIT).unwrap());
        drain(&bus);
        total += p.executed_count;
        assert!(bus.unsubscribe(sub));
    }
    let completed = bus
        .read_durable_run_events(&c)
        .unwrap()
        .iter()
        .filter(|r| {
            r.event.context().step_name() == STEP_ORDER
                && matches!(r.event, SagaChoreographyEvent::StepCompleted { .. })
        })
        .count();
    assert_eq!(completed, 1);
    assert_eq!(history(&bus, &c).contains(&"saga_quarantined"), new_key);
    assert_eq!(total, 1);
}

#[test]
fn shortfall_reports_agree() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Order>(&dir);
    manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    bus.subscribe_workflow_step_fn(SAGA_TYPE, STEP_ORDER, |_| false)
        .unwrap();
    bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
    let c = context_for(9805);
    let err = bus
        .publish_strict(SagaChoreographyEvent::SagaStarted {
            context: c.clone(),
            payload: vec![42],
        })
        .unwrap_err();
    let SagaBusPublishError::RequiredPathDeliveryShortfall { delivered, .. } = &err else {
        panic!("{err:?}")
    };
    let SagaTerminalOutcome::Quarantined { reason, .. } =
        bus.take_terminal_outcome_for_run(&c).unwrap()
    else {
        panic!()
    };
    assert_eq!(*delivered, 2);
    assert_eq!(reason.as_ref(), err.to_string());
    assert!(reason.contains(&format!(" delivered={delivered} ")));
}

#[test]
fn quarantine_inside_step_started_fanout_prevents_the_effect() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Order>(&dir);
    let inbox = manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    manual_step_inbox(&bus, STEP_ORDER);
    let mut p = actor(
        &bus,
        &dir,
        "position",
        STEP_POSITION,
        DependencySpec::OnSagaStart,
    );
    let c = context_for(9806);
    start(&bus, &c);
    let callback_bus = bus.clone();
    let sub = bus
        .subscribe_checked_fn(SAGA_TYPE, move |e| {
            if let SagaChoreographyEvent::StepStarted { context } = e {
                callback_bus
                    .publish_strict(SagaChoreographyEvent::SagaQuarantined {
                        context: context.clone(),
                        reason: "stop".into(),
                        step: STEP_POSITION.into(),
                        participant_id: "position".into(),
                    })
                    .unwrap();
            }
            true
        })
        .unwrap();
    let delayed = inbox.lock().unwrap().remove(0);
    apply(&mut p, delayed);
    bus.unsubscribe(sub);
    drain(&bus);
    assert!(history(&bus, &c).contains(&"saga_quarantined"));
    assert_eq!(p.executed_count, 0);
}

#[test]
fn winner_settling_during_start_closes_the_unused_intent() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Race>(&dir);
    manual_step_inbox(&bus, STEP_POSITION);
    let inbox = manual_step_inbox(&bus, STEP_BALANCE);
    let mut loser = actor(
        &bus,
        &dir,
        "balance",
        STEP_BALANCE,
        DependencySpec::OnSagaStart,
    );
    let c = context_for(9808);
    start(&bus, &c);
    let delayed = inbox.lock().unwrap().remove(0);
    SagaIngress::sync_participant(&mut loser, delayed)
        .on_emitted(|_, e| {
            if matches!(e, SagaChoreographyEvent::StepStarted { .. }) {
                bus.publish_strict(done(&c, STEP_POSITION)).unwrap();
                drain(&bus);
            }
        })
        .apply();
    drain(&bus);
    assert_eq!(loser.executed_count, 0);
    assert!(matches!(
        bus.take_terminal_outcome_for_run(&c),
        Some(SagaTerminalOutcome::Completed { .. })
    ));
    assert!(
        loser
            .support
            .store()
            .unresolved_saga_ids()
            .unwrap()
            .is_empty()
    );
    assert!(!history(&bus, &c).contains(&"saga_quarantined"));
}

#[test]
fn buffered_shortfall_keeps_the_same_owner_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Order>(&dir);
    manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    bus.subscribe_workflow_step_fn(SAGA_TYPE, STEP_ORDER, |event| {
        !matches!(event, SagaChoreographyEvent::StepCompleted { .. })
    })
    .unwrap();
    let (tx, rx) = mpsc::channel();
    let nested = bus.clone();
    let sub = bus
        .subscribe_checked_fn(SAGA_TYPE, move |event| {
            if let SagaChoreographyEvent::SagaStarted { context, .. } = event {
                tx.send(nested.publish_strict(done(context, STEP_POSITION)))
                    .unwrap();
            }
            true
        })
        .unwrap();
    let c = context_for(9809);
    start(&bus, &c);
    bus.unsubscribe(sub);
    let err = rx.recv_timeout(WAIT).unwrap().unwrap_err();
    let SagaTerminalOutcome::Quarantined { reason, .. } =
        bus.take_terminal_outcome_for_run(&c).unwrap()
    else {
        panic!("expected quarantine")
    };
    assert_eq!(reason.as_ref(), err.to_string());
    assert!(matches!(
        err,
        SagaBusPublishError::RequiredPathDeliveryShortfall {
            attempted: 3,
            delivered: 2,
            required_min_delivered: 3,
            ..
        }
    ));
}

#[path = "forward_admission/restart.rs"]
mod restart;

#[path = "forward_admission/delivery_edge_cases.rs"]
mod delivery_edge_cases;

#[path = "forward_admission/rollback_edge_cases.rs"]
mod rollback_edge_cases;
