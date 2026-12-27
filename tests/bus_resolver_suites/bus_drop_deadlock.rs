use std::process::{Command, Stdio};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use icanact_core::local_sync::{self, PoolConfig, SyncActor};
use icanact_saga_choreography::{
    InMemoryTerminalResolverJournal, SagaBusSetupError, SagaChoreographyBus, SagaChoreographyEvent,
    SagaContext, SagaId, TerminalResolverJournal, define_saga_workflow_contract,
};

struct BusOwner {
    _bus: SagaChoreographyBus,
}

impl SyncActor for BusOwner {
    type Contract = local_sync::contract::TellOnly;
    type Tell = ();
    type Ask = ();
    type Reply = ();
    type Channel = ();
    type PubSub = ();
    type Broadcast = ();
}

#[test]
fn dropping_last_bus_clone_from_actor_releases_bus_resources() {
    if !in_single_worker_child("dropping_last_bus_clone_from_actor_releases_bus_resources") {
        return;
    }
    let bus = SagaChoreographyBus::new();
    let waiter = bus.release_waiter();
    let (_actor_ref, handle) = local_sync::spawn(BusOwner { _bus: bus.clone() });
    drop(bus);

    std::thread::spawn(move || handle.shutdown());
    let released = waiter.wait_timeout(Duration::from_secs(10));
    assert!(
        released,
        "last-owner actor shutdown must release bus resources"
    );
}

const SAGA_TYPE: &str = "resolver_callback";
const CALLBACK_DEADLINE: Duration = Duration::from_secs(3);

define_saga_workflow_contract! {
    struct CallbackWorkflow {
        saga_type: "resolver_callback",
        first_step: work,
        failure_authority: any,
        success_criteria: all_of [work],
        overall_timeout_ms: 60_000,
        stalled_timeout_ms: 60_000,
        steps: { work => { participant: "worker", depends_on: on_start } }
    }
}

fn in_single_worker_child(test: &str) -> bool {
    const CHILD: &str = "BUS_DEADLOCK_CHILD";
    if std::env::var(CHILD).as_deref() == Ok(test) {
        local_sync::set_default_pool_config(PoolConfig::new(1)).unwrap();
        return true;
    }

    // A deadlocked resolver must never leave a worker parked in the test runner.
    let mut child = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg(format!("bus_drop_deadlock::{test}"))
        .arg("--nocapture")
        .env(CHILD, test)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    let timed_out = loop {
        if child.try_wait().unwrap().is_some() {
            break false;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            break true;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        !timed_out && output.status.success() && stdout.contains("1 passed"),
        "bus deadlock subprocess (timed out: {timed_out}):\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    false
}

fn resolver_callback_bus(journal: InMemoryTerminalResolverJournal) -> SagaChoreographyBus {
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<CallbackWorkflow>()
        .unwrap();
    bus.subscribe_workflow_step_fn(SAGA_TYPE, "work", |_| true)
        .unwrap();
    bus.attach_durable_terminal_resolver_for_contract::<CallbackWorkflow, _>(
        "resolver_callback",
        Arc::new(journal),
    )
    .unwrap();
    bus
}

fn run(id: u64) -> SagaContext {
    SagaContext::try_new_root(SagaId::new(id), SAGA_TYPE, "work").unwrap()
}

fn started(context: &SagaContext) -> SagaChoreographyEvent {
    SagaChoreographyEvent::SagaStarted {
        context: context.clone(),
        payload: vec![],
    }
}

fn step_completed(context: &SagaContext) -> SagaChoreographyEvent {
    SagaChoreographyEvent::step_completed(
        context.try_next_step("work").unwrap(),
        vec![],
        vec![],
        false,
    )
}

#[test]
fn resolver_callback_eviction_is_refused_without_evicting_later() {
    if !in_single_worker_child("resolver_callback_eviction_is_refused_without_evicting_later") {
        return;
    }

    let quarantine = run(1);
    let journal = InMemoryTerminalResolverJournal::default();
    journal.append(started(&quarantine)).unwrap();
    journal
        .append(SagaChoreographyEvent::SagaQuarantined {
            context: quarantine.try_next_step("work").unwrap(),
            reason: "requires reconciliation".into(),
            step: "work".into(),
            participant_id: "worker".into(),
        })
        .unwrap();
    let bus = resolver_callback_bus(journal);
    bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();

    let first = run(2);
    let first_id = first.saga_id();
    let (completed_tx, completed_rx) = mpsc::channel();
    let (refusal_tx, refusal_rx) = mpsc::channel();
    let callback_bus = bus.clone();
    let eviction_target = quarantine.clone();
    let sub = bus
        .subscribe_checked_fn(SAGA_TYPE, move |event| {
            if let SagaChoreographyEvent::SagaCompleted { context } = event {
                completed_tx.send(context.saga_id()).unwrap();
                if context.saga_id() == first_id {
                    let eviction = callback_bus.evict_reconciled_quarantine(&eviction_target);
                    let activation = callback_bus.activate_terminal_resolver_recovery(SAGA_TYPE);
                    refusal_tx.send((eviction, activation)).unwrap();
                }
            }
            true
        })
        .unwrap();

    bus.publish_strict(started(&first)).unwrap();
    bus.publish_strict(step_completed(&first)).unwrap();
    assert_eq!(completed_rx.recv_timeout(CALLBACK_DEADLINE), Ok(first_id));
    assert_eq!(
        refusal_rx
            .recv_timeout(CALLBACK_DEADLINE)
            .expect("eviction must return from the completion callback"),
        (
            Err(SagaBusSetupError::BlockingResolverOperation {
                saga_type: SAGA_TYPE.into(),
                operation: "quarantine eviction",
            }),
            Ok(())
        )
    );

    let second = run(3);
    bus.publish_strict(started(&second)).unwrap();
    bus.publish_strict(step_completed(&second)).unwrap();
    assert_eq!(
        completed_rx.recv_timeout(CALLBACK_DEADLINE),
        Ok(second.saga_id())
    );
    assert!(bus.evict_reconciled_quarantine(&quarantine).unwrap());
    assert!(!bus.evict_reconciled_quarantine(&quarantine).unwrap());
    assert!(bus.unsubscribe(sub));
}

#[test]
fn resolver_callback_cannot_reenter_recovery_activation() {
    if !in_single_worker_child("resolver_callback_cannot_reenter_recovery_activation") {
        return;
    }

    let recovering = run(1);
    let journal = InMemoryTerminalResolverJournal::default();
    journal.append(started(&recovering)).unwrap();
    journal.append(step_completed(&recovering)).unwrap();
    let bus = resolver_callback_bus(journal);
    let (entered_tx, entered_rx) = mpsc::channel();
    let (refusal_tx, refusal_rx) = mpsc::channel();
    let callback_bus = bus.clone();
    let sub = bus
        .subscribe_checked_fn(SAGA_TYPE, move |event| {
            if let SagaChoreographyEvent::SagaCompleted { context } = event {
                entered_tx.send(context.saga_id()).unwrap();
                refusal_tx
                    .send(callback_bus.activate_terminal_resolver_recovery(SAGA_TYPE))
                    .unwrap();
            }
            true
        })
        .unwrap();

    let activating_bus = bus.clone();
    let activation =
        std::thread::spawn(move || activating_bus.activate_terminal_resolver_recovery(SAGA_TYPE));
    assert_eq!(
        entered_rx.recv_timeout(CALLBACK_DEADLINE),
        Ok(recovering.saga_id())
    );
    assert_eq!(
        refusal_rx
            .recv_timeout(CALLBACK_DEADLINE)
            .expect("activation must return from the recovery callback"),
        Err(SagaBusSetupError::BlockingResolverOperation {
            saga_type: SAGA_TYPE.into(),
            operation: "recovery activation",
        })
    );
    activation.join().unwrap().unwrap();
    bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
    assert!(bus.unsubscribe(sub));
}
