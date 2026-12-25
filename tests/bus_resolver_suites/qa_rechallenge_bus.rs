//! Re-challenge regressions for the resolver bus: a successful terminal must not
//! turn healthy trailing work into quarantine, genuinely new uncertainty after a
//! failure must still escalate, and the id-scoped compatibility waiter must bind
//! to its unique active run.

use std::collections::HashSet;
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use icanact_core::local_sync;
use icanact_saga_choreography::resolver::TERMINAL_RESOLVER_STEP;
use icanact_saga_choreography::*;

macro_rules! contract {
    ($name:ident, $type:literal, $criteria:expr, [$(($step:literal, $dep:expr)),+ $(,)?]) => {
        struct $name;
        impl SagaWorkflowContract for $name {
            fn saga_type() -> &'static str {
                $type
            }
            fn first_step() -> &'static str {
                "a"
            }
            fn steps() -> &'static [SagaWorkflowStepContract] {
                &[$(SagaWorkflowStepContract {
                    step_name: $step,
                    participant_id: $step,
                    depends_on: $dep,
                }),+]
            }
            fn terminal_policy() -> TerminalPolicy {
                TerminalPolicy::try_new(
                    $type.into(),
                    concat!($type, "/policy").into(),
                    FailureAuthority::AnyParticipant,
                    $criteria,
                    Duration::from_secs(60),
                    Duration::from_secs(60),
                    Self::steps(),
                )
                .expect("valid policy")
            }
        }
    };
}

fn set(steps: &[&str]) -> HashSet<Box<str>> {
    steps.iter().map(|s| Box::<str>::from(*s)).collect()
}

contract!(
    AnyOfContract,
    "qa_rc_any",
    SuccessCriteria::AnyOf(set(&["a", "b"])),
    [
        ("a", DependencySpec::OnSagaStart),
        ("b", DependencySpec::OnSagaStart)
    ]
);
contract!(
    QuorumContract,
    "qa_rc_quorum",
    SuccessCriteria::Quorum {
        group_steps: set(&["a", "b", "c"]),
        required_count: 2
    },
    [
        ("a", DependencySpec::OnSagaStart),
        ("b", DependencySpec::OnSagaStart),
        ("c", DependencySpec::OnSagaStart)
    ]
);
contract!(
    TrailingContract,
    "qa_rc_trailing",
    SuccessCriteria::AllOf(set(&["b"])),
    [
        ("a", DependencySpec::OnSagaStart),
        ("b", DependencySpec::After("a")),
        ("c", DependencySpec::After("b"))
    ]
);
contract!(
    OwnerOneContract,
    "qa_rc_owner_one",
    SuccessCriteria::AllOf(set(&["b"])),
    [
        ("a", DependencySpec::OnSagaStart),
        ("b", DependencySpec::After("a"))
    ]
);
contract!(
    OwnerTwoContract,
    "qa_rc_owner_two",
    SuccessCriteria::AllOf(set(&["b"])),
    [
        ("a", DependencySpec::OnSagaStart),
        ("b", DependencySpec::After("a"))
    ]
);

fn context_for(saga_type: &str, id: u64, step: &str, started_at: u64) -> SagaContext {
    SagaContext::try_from_parts(
        SagaId(id),
        saga_type,
        step,
        id,
        0,
        id,
        0,
        0,
        [0; 32],
        started_at,
        started_at,
    )
    .expect("valid test context")
}

fn resolver_step(ctx: &SagaContext) -> SagaContext {
    SagaContext::try_from_parts(
        ctx.saga_id(),
        ctx.saga_type(),
        TERMINAL_RESOLVER_STEP,
        ctx.correlation_id(),
        ctx.trace_id(),
        SagaContext::next_trace_id(),
        ctx.step_index().saturating_add(1),
        0,
        ctx.initiator_peer_id(),
        ctx.saga_started_at_millis(),
        SagaContext::now_millis(),
    )
    .expect("valid resolver context")
}

fn started(ctx: &SagaContext) -> SagaChoreographyEvent {
    SagaChoreographyEvent::SagaStarted {
        context: ctx.clone(),
        payload: vec![9],
    }
}

fn step_completed(ctx: &SagaContext, step: &str, compensable: bool) -> SagaChoreographyEvent {
    SagaChoreographyEvent::step_completed(
        ctx.try_next_step(step).expect("valid step"),
        vec![1],
        vec![9],
        compensable,
    )
}

fn wait_until(limit: Duration, mut pred: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if pred() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    pred()
}

type Seen = Arc<Mutex<Vec<SagaChoreographyEvent>>>;

fn count(seen: &Seen, pred: impl Fn(&SagaChoreographyEvent) -> bool) -> usize {
    seen.lock().unwrap().iter().filter(|e| pred(e)).count()
}

fn is_completed(e: &SagaChoreographyEvent) -> bool {
    matches!(e, SagaChoreographyEvent::SagaCompleted { .. })
}

fn is_quarantined(e: &SagaChoreographyEvent) -> bool {
    matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })
}

fn bus_for<C: SagaWorkflowContract>(
    attach: impl FnOnce(&SagaChoreographyBus),
) -> (SagaChoreographyBus, Seen) {
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<C>().unwrap();
    for step in C::steps() {
        bus.subscribe_workflow_step_fn(C::saga_type(), step.step_name, |_| true)
            .unwrap();
    }
    let seen: Seen = Arc::default();
    let sink = Arc::clone(&seen);
    bus.subscribe_checked_fn(C::saga_type(), move |event| {
        sink.lock().unwrap().push(event.clone());
        true
    })
    .unwrap();
    // Additional untagged observers supply diagnostics, not role coverage.
    for _ in 0..3 {
        bus.subscribe_checked_fn(C::saga_type(), |_| true).unwrap();
    }
    attach(&bus);
    (bus, seen)
}

fn ephemeral<C: SagaWorkflowContract>() -> (SagaChoreographyBus, Seen) {
    bus_for::<C>(|bus| {
        bus.attach_terminal_resolver_for_contract::<C>("qa")
            .unwrap();
    })
}

fn durable<C: SagaWorkflowContract, J: TerminalResolverJournal>(
    journal: Arc<J>,
) -> (SagaChoreographyBus, Seen) {
    bus_for::<C>(|bus| {
        bus.attach_durable_terminal_resolver_for_contract::<C, _>("qa", journal)
            .unwrap();
        bus.activate_terminal_resolver_recovery_for_contract::<C>()
            .unwrap();
    })
}

fn settle() {
    std::thread::sleep(Duration::from_millis(300));
}

// ------------------------------------------------- P1-A successful siblings

#[test]
fn anyof_sibling_after_success_does_not_manufacture_quarantine() {
    for durable_resolver in [false, true] {
        let (bus, seen) = if durable_resolver {
            durable::<AnyOfContract, _>(Arc::new(InMemoryTerminalResolverJournal::default()))
        } else {
            ephemeral::<AnyOfContract>()
        };
        let ctx = context_for("qa_rc_any", 7_001, "a", SagaContext::now_millis());
        bus.publish_strict(started(&ctx)).unwrap();
        bus.publish_strict(step_completed(&ctx, "a", true)).unwrap();
        assert!(
            wait_until(Duration::from_secs(2), || count(&seen, is_completed) == 1),
            "AnyOf completes on the first member (durable={durable_resolver})"
        );
        // The other member also started on SagaStarted and finishes later.
        let mut sibling = step_completed(&ctx, "b", true);
        if let SagaChoreographyEvent::StepCompleted { context, .. } = &mut sibling {
            *context = context.clone().with_trace_id(99);
        }
        bus.publish_strict(sibling).unwrap();
        settle();
        assert_eq!(
            count(&seen, is_quarantined),
            0,
            "a successful run keeps its business effects (durable={durable_resolver})"
        );
        assert!(matches!(
            bus.take_terminal_outcome_for_run(&ctx),
            Some(SagaTerminalOutcome::Completed { .. })
        ));
    }
}

#[test]
fn quorum_compensable_and_accepted_siblings_after_success_stay_successful() {
    for durable_resolver in [false, true] {
        let (bus, seen) = if durable_resolver {
            durable::<QuorumContract, _>(Arc::new(InMemoryTerminalResolverJournal::default()))
        } else {
            ephemeral::<QuorumContract>()
        };
        let ctx = context_for("qa_rc_quorum", 7_002, "a", SagaContext::now_millis());
        bus.publish_strict(started(&ctx)).unwrap();
        bus.publish_strict(step_completed(&ctx, "a", true)).unwrap();
        bus.publish_strict(step_completed(&ctx, "b", true)).unwrap();
        assert!(wait_until(Duration::from_secs(2), || count(
            &seen,
            is_completed
        ) == 1));
        // The third member completes compensably, and an accepted sibling appears.
        bus.publish_strict(step_completed(&ctx, "c", true)).unwrap();
        settle();
        assert_eq!(
            count(&seen, is_quarantined),
            0,
            "durable={durable_resolver}"
        );
        assert!(matches!(
            bus.take_terminal_outcome_for_run(&ctx),
            Some(SagaTerminalOutcome::Completed { .. })
        ));
    }
}

#[test]
fn trailing_step_after_the_required_step_stays_successful() {
    let (bus, seen) = ephemeral::<TrailingContract>();
    let ctx = context_for("qa_rc_trailing", 7_003, "a", SagaContext::now_millis());
    bus.publish_strict(started(&ctx)).unwrap();
    bus.publish_strict(step_completed(&ctx, "a", true)).unwrap();
    bus.publish_strict(step_completed(&ctx, "b", true)).unwrap();
    assert!(wait_until(Duration::from_secs(2), || count(
        &seen,
        is_completed
    ) == 1));
    bus.publish_strict(step_completed(&ctx, "c", true)).unwrap();
    settle();
    assert_eq!(count(&seen, is_quarantined), 0);
}

#[test]
fn exact_confirmed_completion_after_reopen_of_successful_history_stays_successful() {
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    let ctx = context_for("qa_rc_any", 7_004, "a", 1_000_000);
    for event in [
        started(&ctx),
        step_completed(&ctx, "a", true),
        SagaChoreographyEvent::SagaCompleted {
            context: resolver_step(&ctx),
        },
    ] {
        journal.append(event).unwrap();
    }
    let (bus, seen) = durable::<AnyOfContract, _>(journal);
    // Participant crashed before SagaCompleted: it resends its confirmed work,
    // and the sibling is new compensable evidence.
    bus.publish_strict(step_completed(&ctx, "a", true)).unwrap();
    let mut sibling = step_completed(&ctx, "b", true);
    if let SagaChoreographyEvent::StepCompleted { context, .. } = &mut sibling {
        *context = context.clone().with_trace_id(99);
    }
    bus.publish_strict(sibling).unwrap();
    settle();
    assert_eq!(count(&seen, is_quarantined), 0);
}

// ----------------------------------------------- P2-c run-scoped waiter isolation

type WaiterOutcome = Result<SagaReplyToResult, String>;

enum ProbeMsg {
    Register {
        bus: SagaChoreographyBus,
        context: SagaContext,
        reply: SagaReplyToHandle,
    },
}

fn run_waiter(bus: &SagaChoreographyBus, context: &SagaContext) -> mpsc::Receiver<WaiterOutcome> {
    let (probe, handle) = local_sync::mpsc::spawn(8, |msg: ProbeMsg| match msg {
        ProbeMsg::Register {
            bus,
            context,
            reply,
        } => {
            let _ = bus.register_terminal_reply_for_run(&context, reply);
        }
    });
    let pending = probe
        .ask_delegated(|reply| ProbeMsg::Register {
            bus: bus.clone(),
            context: context.clone(),
            reply,
        })
        .expect("waiter registered");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _keep = handle;
        let _ = tx.send(pending.wait().map_err(|e| format!("{e:?}")));
    });
    std::thread::sleep(Duration::from_millis(50));
    rx
}

#[test]
fn run_waiter_registered_after_admission_resolves_its_exact_run() {
    let (bus, _seen) = ephemeral::<OwnerOneContract>();
    let ctx = context_for("qa_rc_owner_one", 7_101, "a", SagaContext::now_millis());
    bus.publish_strict(started(&ctx)).unwrap();
    // Registered after the start was admitted (and so after its start time).
    std::thread::sleep(Duration::from_millis(20));
    let rx = run_waiter(&bus, &ctx);
    bus.publish_strict(step_completed(&ctx, "a", true)).unwrap();
    bus.publish_strict(step_completed(&ctx, "b", true)).unwrap();
    let reply = rx
        .recv_timeout(Duration::from_secs(2))
        .expect("late-registered run waiter resolves with its run's terminal")
        .expect("ask completed")
        .expect("terminal reply");
    assert!(matches!(
        reply.outcome,
        SagaTerminalOutcome::Completed { .. }
    ));
}

#[test]
fn run_waiters_isolate_concurrent_active_runs_sharing_a_saga_id() {
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<OwnerOneContract>()
        .unwrap();
    bus.register_workflow_contract_provider::<OwnerTwoContract>()
        .unwrap();
    for ty in ["qa_rc_owner_one", "qa_rc_owner_two"] {
        for step in ["a", "b"] {
            bus.subscribe_workflow_step_fn(ty, step, |_| true).unwrap();
        }
        for _ in 0..3 {
            bus.subscribe_checked_fn(ty, |_| true).unwrap();
        }
    }
    bus.attach_terminal_resolver_for_contract::<OwnerOneContract>("qa")
        .unwrap();
    bus.attach_terminal_resolver_for_contract::<OwnerTwoContract>("qa")
        .unwrap();
    let base = SagaContext::now_millis();
    let one = context_for("qa_rc_owner_one", 7_102, "a", base);
    let two = context_for("qa_rc_owner_two", 7_102, "a", base);
    bus.publish_strict(started(&one)).unwrap();
    bus.publish_strict(started(&two)).unwrap();
    std::thread::sleep(Duration::from_millis(20));
    let rx_one = run_waiter(&bus, &one);
    let rx_two = run_waiter(&bus, &two);
    bus.publish_strict(step_completed(&one, "a", true)).unwrap();
    bus.publish_strict(step_completed(&one, "b", true)).unwrap();
    assert!(
        rx_one
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap()
            .is_ok(),
        "run one waiter resolves with run one's terminal"
    );
    assert!(
        rx_two.recv_timeout(Duration::from_millis(500)).is_err(),
        "run two waiter must not resolve from run one sharing the same SagaId"
    );
    bus.publish_strict(step_completed(&two, "a", true)).unwrap();
    bus.publish_strict(step_completed(&two, "b", true)).unwrap();
    assert!(
        rx_two
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap()
            .is_ok(),
        "run two waiter resolves with run two's terminal"
    );
}

#[test]
fn run_waiter_ignores_stale_terminal_history() {
    let (bus, _seen) = ephemeral::<OwnerOneContract>();
    let base = SagaContext::now_millis();
    let old = context_for("qa_rc_owner_one", 7_103, "a", base);
    bus.publish_strict(started(&old)).unwrap();
    bus.publish_strict(step_completed(&old, "a", true)).unwrap();
    bus.publish_strict(step_completed(&old, "b", true)).unwrap();
    assert!(wait_until(Duration::from_secs(2), || matches!(
        bus.take_terminal_outcome_for_run(&old),
        Some(SagaTerminalOutcome::Completed { .. })
    )));
    std::thread::sleep(Duration::from_millis(20));
    let later = context_for("qa_rc_owner_one", 7_103, "a", base + 60_000);
    let rx = run_waiter(&bus, &later);
    // A replay of the old terminal is stale history, not the waiter's run.
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaCompleted {
        context: resolver_step(&old),
    });
    assert!(rx.recv_timeout(Duration::from_millis(400)).is_err());
    // The waiter's own run does resolve it.
    bus.publish_strict(started(&later)).unwrap();
    bus.publish_strict(step_completed(&later, "a", true))
        .unwrap();
    bus.publish_strict(step_completed(&later, "b", true))
        .unwrap();
    assert!(
        rx.recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap()
            .is_ok()
    );
}

// --------------------------------------- failed versus successful, compacted

#[cfg(feature = "lmdb")]
mod lmdb {
    use super::*;

    fn saga_failed(ctx: &SagaContext) -> SagaChoreographyEvent {
        SagaChoreographyEvent::SagaFailed {
            context: resolver_step(ctx),
            reason: "ordinary".into(),
            failure: None,
        }
    }

    fn failed_history(
        journal: &LmdbTerminalResolverJournal,
        ctx: &SagaContext,
        known: &SagaChoreographyEvent,
    ) {
        journal.append(started(ctx)).unwrap();
        journal.append(known.clone()).unwrap();
        journal.append(saga_failed(ctx)).unwrap();
    }

    #[test]
    fn successful_history_compacted_and_reopened_keeps_siblings_successful() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = context_for("qa_rc_any", 7_201, "a", 1_000_000);
        {
            let journal = LmdbTerminalResolverJournal::open(dir.path(), "qa_rc_any").unwrap();
            journal.append(started(&ctx)).unwrap();
            journal.append(step_completed(&ctx, "a", true)).unwrap();
            journal
                .append(SagaChoreographyEvent::SagaCompleted {
                    context: resolver_step(&ctx),
                })
                .unwrap();
            assert!(journal.compact_terminal_detail(256).unwrap() > 0);
        }
        let journal = Arc::new(LmdbTerminalResolverJournal::open(dir.path(), "qa_rc_any").unwrap());
        let (bus, seen) = durable::<AnyOfContract, _>(journal);
        // The exact confirmed completion resent after the participant restart.
        bus.publish_strict(step_completed(&ctx, "a", true)).unwrap();
        let mut sibling = step_completed(&ctx, "b", true);
        if let SagaChoreographyEvent::StepCompleted { context, .. } = &mut sibling {
            *context = context.clone().with_trace_id(99);
        }
        bus.publish_strict(sibling).unwrap();
        settle();
        assert_eq!(count(&seen, is_quarantined), 0);
    }

    #[test]
    fn known_failed_replay_after_compaction_is_quiet_but_new_late_effect_escalates() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = context_for("qa_rc_owner_one", 7_202, "a", 1_000_000);
        // The very event a participant would redeliver (same trace identity).
        let known = step_completed(&ctx, "a", true);
        {
            let journal = LmdbTerminalResolverJournal::open(dir.path(), "qa_rc_owner_one").unwrap();
            failed_history(&journal, &ctx, &known);
            journal.compact_terminal_detail(256).unwrap();
        }
        let journal =
            Arc::new(LmdbTerminalResolverJournal::open(dir.path(), "qa_rc_owner_one").unwrap());
        let (bus, seen) = durable::<OwnerOneContract, _>(Arc::clone(&journal));
        // Exact replay of an effect the failed run already knew about.
        bus.publish_strict(known).unwrap();
        settle();
        assert_eq!(
            count(&seen, is_quarantined),
            0,
            "known replay of a failed run is not new uncertainty"
        );
        // A genuinely new compensable effect still escalates.
        bus.publish_strict(step_completed(&ctx, "x", true)).unwrap();
        assert!(
            wait_until(Duration::from_secs(2), || count(&seen, is_quarantined) == 1),
            "new effect after Failed escalates"
        );
        // And the quarantine evidence is retained through compaction.
        assert!(wait_until(Duration::from_secs(1), || journal
            .read_all()
            .unwrap()
            .iter()
            .any(|entry| is_quarantined(&entry.event))));
        journal.compact_terminal_detail(256).unwrap();
        assert!(
            journal
                .read_all()
                .unwrap()
                .iter()
                .any(|entry| is_quarantined(&entry.event))
        );
    }
}

contract!(
    BooleanBranchContract,
    "qa_rc_boolean",
    SuccessCriteria::AllOf(set(&["finish"])),
    [
        ("a", DependencySpec::OnSagaStart),
        ("b", DependencySpec::OnSagaStart),
        ("finish", DependencySpec::AnyOf(&["a", "b"]))
    ]
);

#[test]
fn anyof_dependency_completes_with_one_live_branch_and_a_dead_observer() {
    for live in ["a", "b"] {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<BooleanBranchContract>()
            .unwrap();
        bus.attach_terminal_resolver_for_contract::<BooleanBranchContract>("qa")
            .unwrap();
        for step in [live, "finish"] {
            bus.subscribe_workflow_step_fn(BooleanBranchContract::saga_type(), step, |_| true)
                .unwrap();
        }
        // Untagged observer failures are diagnostics, never workflow obligations.
        bus.subscribe_checked_fn(BooleanBranchContract::saga_type(), |_| false)
            .unwrap();
        let ctx = context_for(
            BooleanBranchContract::saga_type(),
            9_001,
            "a",
            SagaContext::now_millis(),
        );
        bus.publish_strict(started(&ctx)).unwrap();
        bus.publish_strict(step_completed(&ctx, live, false))
            .unwrap();
        bus.publish_strict(step_completed(&ctx, "finish", false))
            .unwrap();
        assert!(wait_until(Duration::from_secs(2), || matches!(
            bus.take_terminal_outcome_for_run(&ctx),
            Some(SagaTerminalOutcome::Completed { .. })
        )));
    }
}

#[test]
fn anyof_dependency_without_a_live_branch_cannot_be_masked_by_observers() {
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<BooleanBranchContract>()
        .unwrap();
    bus.attach_terminal_resolver_for_contract::<BooleanBranchContract>("qa")
        .unwrap();
    bus.subscribe_workflow_step_fn(BooleanBranchContract::saga_type(), "finish", |_| true)
        .unwrap();
    for _ in 0..8 {
        bus.subscribe_checked_fn(BooleanBranchContract::saga_type(), |_| true)
            .unwrap();
    }
    let ctx = context_for(
        BooleanBranchContract::saga_type(),
        9_002,
        "a",
        SagaContext::now_millis(),
    );
    assert!(matches!(
        bus.publish_strict(started(&ctx)),
        Err(SagaBusPublishError::AdmissionRejected { .. })
    ));
    assert!(bus.take_terminal_outcome_for_run(&ctx).is_none());
}

#[test]
fn anyof_delivery_receipts_require_at_least_one_successful_branch() {
    for live in [true, false] {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<BooleanBranchContract>()
            .unwrap();
        bus.attach_terminal_resolver_for_contract::<BooleanBranchContract>("qa")
            .unwrap();
        for (step, delivered) in [("a", live), ("b", false), ("finish", true)] {
            bus.subscribe_workflow_step_fn(BooleanBranchContract::saga_type(), step, move |_| {
                delivered
            })
            .unwrap();
        }
        let ctx = context_for(
            BooleanBranchContract::saga_type(),
            9_003,
            "a",
            SagaContext::now_millis(),
        );
        let result = bus.publish_strict(started(&ctx));
        if live {
            result.unwrap();
            bus.publish_strict(step_completed(&ctx, "a", false))
                .unwrap();
            bus.publish_strict(step_completed(&ctx, "finish", false))
                .unwrap();
            assert!(wait_until(Duration::from_secs(2), || matches!(
                bus.take_terminal_outcome_for_run(&ctx),
                Some(SagaTerminalOutcome::Completed { .. })
            )));
        } else {
            assert!(matches!(
                result,
                Err(SagaBusPublishError::RequiredPathDeliveryShortfall { .. })
            ));
            assert!(matches!(
                bus.take_terminal_outcome_for_run(&ctx),
                Some(SagaTerminalOutcome::Quarantined { .. })
            ));
        }
    }
}
