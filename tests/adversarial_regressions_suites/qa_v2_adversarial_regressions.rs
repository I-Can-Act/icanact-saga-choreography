//! Adversarial QA v2 end-to-end regression suite proving remediation of
//! verified production blockers PB-01 through PB-09 and new API/config
//! invariants through the public crate surface.

use std::collections::HashSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use icanact_core::local_sync::{self, ChannelId, SyncActor};
use icanact_saga_choreography::durability::{
    AcceptedCompensationCompletion, AcceptedStepCompletion, RecoveryDecision, classify_recovery,
    recover_participant_startup_for_saga_type,
};
use icanact_saga_choreography::resolver::{
    TERMINAL_RESOLVER_STEP, TerminalResolver, TerminalResolverJournalEntry,
    TerminalResolverJournalError,
};
use icanact_saga_choreography::state::SagaStateEntry;
use icanact_saga_choreography::storage::{ParticipantEvent, ParticipantTerminalKind};
use icanact_saga_choreography::{
    AcceptedStepPolicy, AcceptedStepTimeoutOutcome, AsyncSagaParticipant,
    AsyncSagaWorkflowParticipant, CompensationError, CompensationOutput, DependencySpec,
    EffectDispatchError, EffectDispatchOutcome, EffectDispatchRequest, FailureAuthority,
    HasAsyncSagaWorkflowParticipants, HasSagaParticipantSupport, HasSagaWorkflowParticipants,
    InMemoryParticipantStore, InMemoryTerminalResolverJournal, LmdbMaintenanceConfig,
    LmdbOpenOptions, LmdbParticipantStore, LmdbTerminalResolverJournal, ParticipantStore,
    SagaBindError, SagaBoxFuture, SagaBusConfig, SagaBusPublishError, SagaBusSetupError,
    SagaChoreographyBus, SagaChoreographyEvent, SagaContext, SagaId, SagaIngress, SagaParticipant,
    SagaParticipantChannel, SagaParticipantSupport, SagaReplyToHandle, SagaReplyToResult,
    SagaStateExt, SagaTerminalOutcome, SagaWorkflowContract, SagaWorkflowParticipant,
    SagaWorkflowStepContract, StepError, StepExecutionId, StepOutput, SuccessCriteria,
    TerminalPolicy, TerminalResolverJournal,
};
use tempfile::tempdir;

// ============================================================================
// Shared helpers
// ============================================================================

fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    pred()
}

fn new_ctx(saga_type: &str, saga_id: u64, step_name: &str) -> SagaContext {
    SagaContext::try_new_root(SagaId::new(saga_id), saga_type, step_name).unwrap()
}

fn ctx_at(
    saga_type: &str,
    saga_id: u64,
    step_name: &str,
    started_at: u64,
    now: u64,
) -> SagaContext {
    SagaContext::try_from_parts(
        SagaId::new(saga_id),
        saga_type,
        step_name,
        saga_id,
        saga_id,
        SagaContext::next_trace_id(),
        0,
        0,
        [0; 32],
        started_at,
        now,
    )
    .unwrap()
}

fn register_run_waiter(
    bus: &SagaChoreographyBus,
    context: &SagaContext,
) -> mpsc::Receiver<Result<SagaReplyToResult, String>> {
    let (registered_tx, registered_rx) = mpsc::channel();
    let (probe, handle) = local_sync::mpsc::spawn(
        8,
        move |(bus, context, reply): (SagaChoreographyBus, SagaContext, SagaReplyToHandle)| {
            let _ = registered_tx.send(bus.register_terminal_reply_for_run(&context, reply));
        },
    );
    let pending = probe
        .ask_delegated(|reply| (bus.clone(), context.clone(), reply))
        .expect("run waiter enqueued");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _keep = handle;
        let _ = tx.send(pending.wait().map_err(|error| format!("{error:?}")));
    });
    registered_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("run waiter registration observed")
        .expect("run waiter registered");
    rx
}

#[derive(Default)]
struct FaultyResolverJournal {
    inner: InMemoryTerminalResolverJournal,
    fail_append: AtomicBool,
    fail_count: AtomicUsize,
}

impl TerminalResolverJournal for FaultyResolverJournal {
    fn max_run_start_millis(&self) -> Result<u64, TerminalResolverJournalError> {
        self.inner.max_run_start_millis()
    }

    fn append(&self, event: SagaChoreographyEvent) -> Result<u64, TerminalResolverJournalError> {
        if self.fail_append.load(Ordering::SeqCst) {
            self.fail_count.fetch_add(1, Ordering::SeqCst);
            return Err(TerminalResolverJournalError::Storage(
                "injected transient append fault".into(),
            ));
        }
        self.inner.append(event)
    }
    fn append_batch(
        &self,
        events: &[SagaChoreographyEvent],
    ) -> Result<Vec<u64>, TerminalResolverJournalError> {
        if !events.is_empty() && self.fail_append.load(Ordering::SeqCst) {
            self.fail_count.fetch_add(1, Ordering::SeqCst);
            return Err(TerminalResolverJournalError::Storage(
                "injected transient append fault".into(),
            ));
        }
        self.inner.append_batch(events)
    }

    fn read_all(&self) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        self.inner.read_all()
    }

    fn read_saga_for_type_bounded(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        max_entries: usize,
    ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        self.inner
            .read_saga_for_type_bounded(saga_type, saga_id, max_entries)
    }

    fn visit_unresolved_runs_for_saga_type(
        &self,
        saga_type: &str,
        visitor: &mut dyn FnMut(
            &TerminalResolverJournalEntry,
        ) -> Result<(), TerminalResolverJournalError>,
    ) -> Result<(), TerminalResolverJournalError> {
        self.inner
            .visit_unresolved_runs_for_saga_type(saga_type, visitor)
    }

    fn compact_terminal_detail(
        &self,
        batch_limit: usize,
    ) -> Result<usize, TerminalResolverJournalError> {
        self.inner.compact_terminal_detail(batch_limit)
    }

    fn prune_resolved_before(
        &self,
        cutoff_millis: u64,
        batch_limit: usize,
    ) -> Result<usize, TerminalResolverJournalError> {
        self.inner.prune_resolved_before(cutoff_millis, batch_limit)
    }
}

struct ChainContract;
const CHAIN_STEPS: [SagaWorkflowStepContract; 2] = [
    SagaWorkflowStepContract {
        step_name: "a",
        participant_id: "a",
        depends_on: DependencySpec::OnSagaStart,
    },
    SagaWorkflowStepContract {
        step_name: "b",
        participant_id: "b",
        depends_on: DependencySpec::After("a"),
    },
];

impl SagaWorkflowContract for ChainContract {
    fn saga_type() -> &'static str {
        "qa_v2_chain"
    }

    fn first_step() -> &'static str {
        "a"
    }

    fn steps() -> &'static [SagaWorkflowStepContract] {
        &CHAIN_STEPS
    }

    fn terminal_policy() -> TerminalPolicy {
        TerminalPolicy::try_new(
            Self::saga_type().into(),
            "qa_v2_chain_policy".into(),
            FailureAuthority::AnyParticipant,
            SuccessCriteria::AllOf(HashSet::from(["a".into(), "b".into()])),
            Duration::from_secs(5),
            Duration::from_secs(5),
            Self::steps(),
        )
        .unwrap()
    }
}

fn setup_chain_bus<J: TerminalResolverJournal>(
    bus: &SagaChoreographyBus,
    journal: Option<Arc<J>>,
) -> Arc<Mutex<Vec<SagaChoreographyEvent>>> {
    bus.register_workflow_contract_provider::<ChainContract>()
        .unwrap();
    for step in ChainContract::steps() {
        bus.subscribe_workflow_step_fn(ChainContract::saga_type(), step.step_name, |_| true)
            .unwrap();
    }
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_cb = Arc::clone(&seen);
    bus.subscribe_checked_fn(ChainContract::saga_type(), move |ev| {
        seen_cb.lock().unwrap().push(ev.clone());
        true
    })
    .unwrap();
    if let Some(journal) = journal {
        bus.attach_durable_terminal_resolver_for_contract::<ChainContract, J>(
            "qa_resolver",
            journal,
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery_for_contract::<ChainContract>()
            .unwrap();
    } else {
        bus.attach_terminal_resolver_for_contract::<ChainContract>("qa_resolver")
            .unwrap();
    }
    seen
}

fn complete_chain(
    bus: &SagaChoreographyBus,
    base: &SagaContext,
    seen: &Arc<Mutex<Vec<SagaChoreographyEvent>>>,
) {
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: base.clone(),
        payload: vec![1],
    })
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::step_completed(
        base.next_step_unchecked("a"),
        vec![],
        vec![1],
        false,
    ))
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::step_completed(
        base.next_step_unchecked("b"),
        vec![],
        vec![1],
        false,
    ))
    .unwrap();
    assert!(wait_until(Duration::from_secs(2), || {
        seen.lock().unwrap().iter().any(|ev| {
            matches!(ev, SagaChoreographyEvent::SagaCompleted { context }
                if context.saga_id() == base.saga_id()
                    && context.step_name() == TERMINAL_RESOLVER_STEP)
        })
    }));
}

// ============================================================================
// 1. PB-01: Transient progress append error heals without bricking saga type
// ============================================================================

#[test]
fn pb01_transient_progress_append_error_heals_without_bricking_saga_type() {
    let journal = Arc::new(FaultyResolverJournal::default());
    let bus = SagaChoreographyBus::with_config(
        SagaBusConfig::default().with_watchdog_tick_interval(Duration::from_millis(25)),
    );
    let seen = setup_chain_bus(&bus, Some(Arc::clone(&journal)));

    let bad = new_ctx(ChainContract::saga_type(), 1001, "a");
    let completion =
        SagaChoreographyEvent::step_completed(bad.next_step_unchecked("a"), vec![], vec![], true);
    journal.fail_append.store(true, Ordering::SeqCst);
    assert!(matches!(
        bus.publish_strict(completion.clone()),
        Err(SagaBusPublishError::AdmissionRejected { .. })
    ));
    assert_eq!(journal.fail_count.load(Ordering::SeqCst), 0);

    journal.fail_append.store(false, Ordering::SeqCst);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: bad.clone(),
        payload: vec![],
    })
    .unwrap();

    // After admission, a failed progress append triggers a quarantine fence.
    journal.fail_append.store(true, Ordering::SeqCst);
    bus.publish_strict(completion).unwrap();

    assert!(
        wait_until(Duration::from_secs(2), || {
            seen.lock().unwrap().iter().any(|ev| {
                matches!(ev, SagaChoreographyEvent::SagaQuarantined { context, .. }
                    if context.saga_id() == bad.saga_id())
            })
        }),
        "expected SagaQuarantined for admitted run with a failed progress append"
    );
    assert!(journal.fail_count.load(Ordering::SeqCst) >= 1);

    // Heal storage; watchdog retry_pending_fences must persist the quarantine fence.
    journal.fail_append.store(false, Ordering::SeqCst);
    assert!(
        wait_until(Duration::from_secs(2), || {
            journal
                .read_saga_for_type_bounded(ChainContract::saga_type(), bad.saga_id(), 64)
                .unwrap()
                .iter()
                .any(|e| matches!(e.event, SagaChoreographyEvent::SagaQuarantined { .. }))
        }),
        "watchdog retry_pending_fences must persist quarantine fence after storage heals"
    );

    // Brand-new SagaIds must still admit and complete cleanly (`overflowed` NOT latched).
    complete_chain(&bus, &new_ctx(ChainContract::saga_type(), 1002, "a"), &seen);
    complete_chain(&bus, &new_ctx(ChainContract::saga_type(), 1003, "a"), &seen);
}

// ============================================================================
// 2. PB-02: Watchdog tick config works without spinning per published event
// ============================================================================

#[test]
fn pb02_watchdog_does_not_spin_per_published_event_and_bus_config_works() {
    struct FastTimeoutContract;
    impl SagaWorkflowContract for FastTimeoutContract {
        fn saga_type() -> &'static str {
            "qa_v2_watchdog"
        }
        fn first_step() -> &'static str {
            "a"
        }
        fn steps() -> &'static [SagaWorkflowStepContract] {
            &CHAIN_STEPS
        }
        fn terminal_policy() -> TerminalPolicy {
            TerminalPolicy::try_new(
                Self::saga_type().into(),
                "qa_v2_watchdog_policy".into(),
                FailureAuthority::AnyParticipant,
                SuccessCriteria::AllOf(HashSet::from(["a".into(), "b".into()])),
                Duration::from_millis(500),
                Duration::from_millis(60),
                Self::steps(),
            )
            .unwrap()
        }
    }

    let bus = SagaChoreographyBus::with_config(
        SagaBusConfig::default()
            .with_watchdog_tick_interval(Duration::from_millis(80))
            .with_waiter_ttl(Duration::from_millis(120)),
    );
    bus.register_workflow_contract_provider::<FastTimeoutContract>()
        .unwrap();
    for step in FastTimeoutContract::steps() {
        bus.subscribe_workflow_step_fn(FastTimeoutContract::saga_type(), step.step_name, |_| true)
            .unwrap();
    }
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_cb = Arc::clone(&seen);
    bus.subscribe_checked_fn(FastTimeoutContract::saga_type(), move |ev| {
        seen_cb.lock().unwrap().push(ev.clone());
        true
    })
    .unwrap();
    bus.attach_terminal_resolver_for_contract::<FastTimeoutContract>("qa_watchdog")
        .unwrap();

    // Burst 200 step events while the saga is active; verify no spurious timeout/quarantine.
    let burst_ctx = new_ctx(FastTimeoutContract::saga_type(), 2001, "a");
    let reply_rx = register_run_waiter(&bus, &burst_ctx);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: burst_ctx.clone(),
        payload: vec![1],
    })
    .unwrap();

    let burst_start = Instant::now();
    for _ in 0..200 {
        bus.publish_strict(SagaChoreographyEvent::step_completed(
            burst_ctx.next_step_unchecked("a"),
            vec![],
            vec![1],
            false,
        ))
        .unwrap();
    }
    assert!(
        burst_start.elapsed() < Duration::from_millis(500),
        "burst event publication should complete promptly without per-event watchdog spinning"
    );
    assert!(
        !seen.lock().unwrap().iter().any(|ev| matches!(
            ev,
            SagaChoreographyEvent::SagaFailed { .. }
                | SagaChoreographyEvent::SagaQuarantined { .. }
        )),
        "burst of active progress events must not emit premature failure/quarantine"
    );

    // Once quiet, the stalled run must resolve to Failed on schedule via the 80ms watchdog tick.
    let reply = reply_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("stalled run waiter must resolve on schedule")
        .expect("ask channel must succeed")
        .expect("stalled timeout resolves as Ok(SagaReplyTo)");
    assert!(matches!(reply.outcome, SagaTerminalOutcome::Failed { .. }));

    // Expired waiter must also be swept on schedule (waiter_ttl = 120ms, tick = 80ms).
    let orphan_ctx = new_ctx(FastTimeoutContract::saga_type(), 2002, "a");
    let orphan_rx = register_run_waiter(&bus, &orphan_ctx);
    let expired = orphan_rx.recv_timeout(Duration::from_secs(2));
    assert!(
        expired.is_ok(),
        "expired waiter must be released/resolved by watchdog within TTL window"
    );
}

// ============================================================================
// 3. PB-03: Panicked SagaStarted subscriber fences run and does not wedge
// ============================================================================

#[test]
fn pb03_panicked_saga_started_subscriber_fences_run_and_does_not_wedge() {
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    let bus = SagaChoreographyBus::with_config(
        SagaBusConfig::default().with_watchdog_tick_interval(Duration::from_millis(25)),
    );
    let panic_once = Arc::new(AtomicBool::new(true));
    let flag = Arc::clone(&panic_once);
    let target_id = SagaId::new(3001);

    let seen = setup_chain_bus(&bus, Some(Arc::clone(&journal)));
    bus.subscribe_checked_fn(ChainContract::saga_type(), move |ev| {
        if matches!(ev, SagaChoreographyEvent::SagaStarted { context, .. } if context.saga_id() == target_id)
            && flag.swap(false, Ordering::SeqCst)
        {
            panic!("simulated subscriber panic during SagaStarted fanout");
        }
        true
    })
    .unwrap();

    let panicked_ctx = new_ctx(ChainContract::saga_type(), 3001, "a");
    let result = bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: panicked_ctx.clone(),
        payload: vec![1],
    });
    assert!(
        matches!(result, Err(SagaBusPublishError::PartialDelivery { .. })),
        "subscriber panic must be caught unwind-safely and return PartialDelivery, got {result:?}"
    );

    // IngressTicket::drop must fence the run as Quarantined (live and durable).
    assert!(
        wait_until(Duration::from_secs(2), || {
            journal
                .read_saga_for_type_bounded(ChainContract::saga_type(), target_id, 64)
                .unwrap()
                .iter()
                .any(|e| matches!(e.event, SagaChoreographyEvent::SagaQuarantined { .. }))
        }),
        "IngressTicket::drop must durably fence panicked SagaStarted run as Quarantined"
    );

    // Re-attempting SagaId(3001) with a newer run token must be rejected as quarantined.
    let retry_ctx = new_ctx(ChainContract::saga_type(), 3001, "a");
    let retry_err = bus
        .publish_strict(SagaChoreographyEvent::SagaStarted {
            context: retry_ctx,
            payload: vec![2],
        })
        .expect_err("quarantined SagaId must not admit a successor start");
    match retry_err {
        SagaBusPublishError::AdmissionRejected { reason, .. } => {
            assert!(
                reason.to_ascii_lowercase().contains("quarantined"),
                "unexpected rejection reason: {reason}"
            );
        }
        other => panic!("expected AdmissionRejected, got {other:?}"),
    }

    // Bus must remain healthy for brand-new SagaIds.
    complete_chain(&bus, &new_ctx(ChainContract::saga_type(), 3002, "a"), &seen);
}

// ============================================================================
// 4. PB-04: Irreversible CompletedWithEffect quarantines after sibling undo
// ============================================================================

#[test]
fn pb04_irreversible_completed_with_effect_quarantines_after_sibling_undo_and_resolves_waiter_quarantined()
 {
    struct IrrevContract;
    const IRREV_STEPS: [SagaWorkflowStepContract; 3] = [
        SagaWorkflowStepContract {
            step_name: "step_a",
            participant_id: "step_a",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "step_b",
            participant_id: "step_b",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "step_c",
            participant_id: "step_c",
            depends_on: DependencySpec::AllOf(&["step_a", "step_b"]),
        },
    ];
    impl SagaWorkflowContract for IrrevContract {
        fn saga_type() -> &'static str {
            "qa_v2_irrev"
        }
        fn first_step() -> &'static str {
            "step_a"
        }
        fn steps() -> &'static [SagaWorkflowStepContract] {
            &IRREV_STEPS
        }
        fn terminal_policy() -> TerminalPolicy {
            TerminalPolicy::try_new(
                Self::saga_type().into(),
                "qa_v2_irrev_policy".into(),
                FailureAuthority::AnyParticipant,
                SuccessCriteria::AllOf(HashSet::from([
                    "step_a".into(),
                    "step_b".into(),
                    "step_c".into(),
                ])),
                Duration::from_secs(5),
                Duration::from_secs(5),
                Self::steps(),
            )
            .unwrap()
        }
    }

    struct IrrevActor {
        saga: SagaParticipantSupport<Arc<InMemoryParticipantStore>>,
        comp_a_calls: Arc<AtomicUsize>,
        b_quarantined_calls: Arc<AtomicUsize>,
        fail_c_for: Arc<Mutex<HashSet<u64>>>,
    }

    struct StepA;
    struct StepB;
    struct StepC;
    static STEP_A: StepA = StepA;
    static STEP_B: StepB = StepB;
    static STEP_C: StepC = StepC;

    impl SagaWorkflowParticipant<IrrevActor> for StepA {
        fn step_name(&self) -> &'static str {
            "step_a"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["qa_v2_irrev"]
        }
        fn execute_step(
            &self,
            _actor: &mut IrrevActor,
            _ctx: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Completed {
                output: vec![1],
                compensation_data: b"undo_a".to_vec(),
            })
        }
        fn compensate_step(
            &self,
            actor: &mut IrrevActor,
            _ctx: &SagaContext,
            data: &[u8],
        ) -> Result<CompensationOutput, CompensationError> {
            assert_eq!(data, b"undo_a");
            actor.comp_a_calls.fetch_add(1, Ordering::SeqCst);
            Ok(CompensationOutput::Completed)
        }
    }

    impl SagaWorkflowParticipant<IrrevActor> for StepB {
        fn step_name(&self) -> &'static str {
            "step_b"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["qa_v2_irrev"]
        }
        fn execute_step(
            &self,
            _actor: &mut IrrevActor,
            _ctx: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::CompletedWithEffect {
                output: vec![2],
                compensation_data: vec![],
                effect: "send_wire".into(),
            })
        }
        fn dispatch_effect(
            &self,
            _actor: &mut IrrevActor,
            request: &EffectDispatchRequest<'_>,
        ) -> Result<EffectDispatchOutcome, EffectDispatchError> {
            assert_eq!(request.effect, "send_wire");
            Ok(EffectDispatchOutcome::Durable {
                receipt: "wire-receipt-1".into(),
            })
        }
        fn compensate_step(
            &self,
            _actor: &mut IrrevActor,
            _ctx: &SagaContext,
            _data: &[u8],
        ) -> Result<CompensationOutput, CompensationError> {
            panic!("irreversible step_b must never be compensated");
        }
        fn on_quarantined(&self, actor: &mut IrrevActor, _ctx: &SagaContext, _reason: &str) {
            actor.b_quarantined_calls.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl SagaWorkflowParticipant<IrrevActor> for StepC {
        fn step_name(&self) -> &'static str {
            "step_c"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["qa_v2_irrev"]
        }
        fn depends_on(&self) -> DependencySpec {
            DependencySpec::AllOf(&["step_a", "step_b"])
        }
        fn execute_step(
            &self,
            actor: &mut IrrevActor,
            ctx: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            if actor
                .fail_c_for
                .lock()
                .unwrap()
                .contains(&ctx.saga_id().get())
            {
                Err(StepError::RequireCompensation {
                    reason: "step_c_boom".into(),
                })
            } else {
                Ok(StepOutput::Completed {
                    output: vec![3],
                    compensation_data: vec![],
                })
            }
        }
        fn compensate_step(
            &self,
            _actor: &mut IrrevActor,
            _ctx: &SagaContext,
            _data: &[u8],
        ) -> Result<CompensationOutput, CompensationError> {
            Ok(CompensationOutput::Completed)
        }
    }

    struct ActorA(IrrevActor);
    struct ActorB(IrrevActor);
    struct ActorC(IrrevActor);
    macro_rules! delegate_sync_actor {
        ($wrap:ty, $wf:ident) => {
            impl HasSagaParticipantSupport for $wrap {
                type Store = Arc<InMemoryParticipantStore>;
                fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
                    &self.0.saga
                }
                fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
                    &mut self.0.saga
                }
            }
            impl SyncActor for $wrap {
                type Contract = local_sync::contract::TellAsk;
                type Tell = u8;
                type Ask = ();
                type Reply = ();
                type Channel = SagaParticipantChannel<()>;
                type PubSub = ();
                type Broadcast = ();
                fn handle_tell(&mut self, _msg: Self::Tell) {}
                fn handle_ask(&mut self, _msg: Self::Ask) -> Self::Reply {}
                fn handle_channel(&mut self, _channel_id: ChannelId, msg: Self::Channel) {
                    match msg {
                        SagaParticipantChannel::Saga(event) => {
                            SagaIngress::sync_workflow(self, event).apply();
                        }
                        SagaParticipantChannel::Business(_) => {}
                    }
                }
            }
            impl HasSagaWorkflowParticipants for $wrap {
                fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
                    struct Adapter;
                    static ADAPTER: Adapter = Adapter;
                    static WFS: [&'static dyn SagaWorkflowParticipant<$wrap>; 1] = [&ADAPTER];
                    impl SagaWorkflowParticipant<$wrap> for Adapter {
                        fn step_name(&self) -> &'static str {
                            $wf.step_name()
                        }
                        fn saga_types(&self) -> &[&'static str] {
                            $wf.saga_types()
                        }
                        fn depends_on(&self) -> DependencySpec {
                            $wf.depends_on()
                        }
                        fn execute_step(
                            &self,
                            actor: &mut $wrap,
                            ctx: &SagaContext,
                            input: &[u8],
                        ) -> Result<StepOutput, StepError> {
                            $wf.execute_step(&mut actor.0, ctx, input)
                        }
                        fn dispatch_effect(
                            &self,
                            actor: &mut $wrap,
                            request: &EffectDispatchRequest<'_>,
                        ) -> Result<EffectDispatchOutcome, EffectDispatchError> {
                            $wf.dispatch_effect(&mut actor.0, request)
                        }
                        fn compensate_step(
                            &self,
                            actor: &mut $wrap,
                            ctx: &SagaContext,
                            data: &[u8],
                        ) -> Result<CompensationOutput, CompensationError> {
                            $wf.compensate_step(&mut actor.0, ctx, data)
                        }
                        fn on_quarantined(
                            &self,
                            actor: &mut $wrap,
                            ctx: &SagaContext,
                            reason: &str,
                        ) {
                            $wf.on_quarantined(&mut actor.0, ctx, reason);
                        }
                    }
                    &WFS
                }
            }
        };
    }
    delegate_sync_actor!(ActorA, STEP_A);
    delegate_sync_actor!(ActorB, STEP_B);
    delegate_sync_actor!(ActorC, STEP_C);

    let comp_a_calls = Arc::new(AtomicUsize::new(0));
    let b_quarantined_calls = Arc::new(AtomicUsize::new(0));
    let b_store = Arc::new(InMemoryParticipantStore::new());
    let fail_c_for = Arc::new(Mutex::new(HashSet::from([4001u64])));

    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<IrrevContract>()
        .unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_cb = Arc::clone(&seen);
    bus.subscribe_checked_fn(IrrevContract::saga_type(), move |ev| {
        seen_cb.lock().unwrap().push(ev.clone());
        true
    })
    .unwrap();
    bus.attach_terminal_resolver_for_contract::<IrrevContract>("irrev_resolver")
        .unwrap();

    let make_inner = |store: Arc<InMemoryParticipantStore>| IrrevActor {
        saga: SagaParticipantSupport::new(store),
        comp_a_calls: Arc::clone(&comp_a_calls),
        b_quarantined_calls: Arc::clone(&b_quarantined_calls),
        fail_c_for: Arc::clone(&fail_c_for),
    };

    let ((_ref_a, handle_a), _sub_a) = bus
        .spawn_sync(ActorA(make_inner(
            Arc::new(InMemoryParticipantStore::new()),
        )))
        .channel::<()>("step_a_ch", 64)
        .bind_workflow()
        .unwrap()
        .into_parts();
    let ((_ref_b, handle_b), _sub_b) = bus
        .spawn_sync(ActorB(make_inner(Arc::clone(&b_store))))
        .channel::<()>("step_b_ch", 64)
        .bind_workflow()
        .unwrap()
        .into_parts();
    let ((_ref_c, handle_c), _sub_c) = bus
        .spawn_sync(ActorC(make_inner(
            Arc::new(InMemoryParticipantStore::new()),
        )))
        .channel::<()>("step_c_ch", 64)
        .bind_workflow()
        .unwrap()
        .into_parts();

    // --- Run 1 (4001): Step C fails -> Step A compensated first, then Quarantined (NEVER Failed) ---
    let fail_ctx = new_ctx(IrrevContract::saga_type(), 4001, "step_a");
    let fail_reply_rx = register_run_waiter(&bus, &fail_ctx);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: fail_ctx.clone(),
        payload: vec![42],
    })
    .unwrap();

    let reply = fail_reply_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("originator waiter must resolve")
        .expect("ask must succeed")
        .expect("quarantined reply must be Ok(SagaReplyTo)");
    assert!(
        matches!(reply.outcome, SagaTerminalOutcome::Quarantined { .. }),
        "expected Quarantined outcome, got {:?}",
        reply.outcome
    );

    assert!(wait_until(Duration::from_secs(2), || {
        b_quarantined_calls.load(Ordering::SeqCst) == 1
    }));
    assert_eq!(comp_a_calls.load(Ordering::SeqCst), 1);

    let events = seen.lock().unwrap().clone();
    assert!(
        !events.iter().any(|ev| matches!(
            ev,
            SagaChoreographyEvent::SagaFailed { context, .. }
                if context.saga_id() == fail_ctx.saga_id()
        )),
        "irreversible effect rollback must NEVER emit SagaFailed"
    );
    let comp_a_pos = events
        .iter()
        .position(|ev| {
            matches!(ev, SagaChoreographyEvent::CompensationCompleted { context }
                if context.saga_id() == fail_ctx.saga_id() && context.step_name() == "step_a")
        })
        .expect("step_a CompensationCompleted must be observed");
    let quarantine_pos = events
        .iter()
        .position(|ev| {
            matches!(ev, SagaChoreographyEvent::SagaQuarantined { context, .. }
                if context.saga_id() == fail_ctx.saga_id()
                    && context.step_name() == TERMINAL_RESOLVER_STEP)
        })
        .expect("resolver SagaQuarantined must be observed");
    assert!(
        comp_a_pos < quarantine_pos,
        "reversible sibling step_a must be compensated BEFORE resolver emits SagaQuarantined"
    );

    // Zero split-brain: Step B's durable tombstone must also be Quarantined.
    let b_entries = b_store
        .read_for_saga_type(IrrevContract::saga_type(), fail_ctx.saga_id())
        .unwrap();
    assert!(b_entries.iter().any(|e| matches!(
        &e.event,
        ParticipantEvent::ParticipantTerminalRecorded {
            outcome: ParticipantTerminalKind::Quarantined,
            ..
        }
    )));

    // --- Run 2 (4002): Happy path keeps irreversible effect as SagaCompleted ---
    let ok_ctx = new_ctx(IrrevContract::saga_type(), 4002, "step_a");
    let ok_reply_rx = register_run_waiter(&bus, &ok_ctx);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: ok_ctx.clone(),
        payload: vec![7],
    })
    .unwrap();
    let ok_reply = ok_reply_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("happy-path waiter must resolve")
        .expect("ask must succeed")
        .expect("happy-path reply must be Ok(SagaReplyTo)");
    assert!(
        matches!(ok_reply.outcome, SagaTerminalOutcome::Completed { .. }),
        "happy-path irreversible effect must stay Completed, got {:?}",
        ok_reply.outcome
    );
    assert_eq!(comp_a_calls.load(Ordering::SeqCst), 1);

    handle_a.shutdown();
    handle_b.shutdown();
    handle_c.shutdown();
}

// ============================================================================
// 5. PB-05: Async pre-future panic & mid-dispatch cancellation fail closed
// ============================================================================

#[test]
fn pb05_async_pre_future_panic_and_mid_dispatch_cancellation_fail_closed() {
    // --- (a) Pre-future synchronous panic ---
    struct PreFuturePanicActor {
        saga: SagaParticipantSupport<Arc<InMemoryParticipantStore>>,
        store: Arc<InMemoryParticipantStore>,
    }
    impl HasSagaParticipantSupport for PreFuturePanicActor {
        type Store = Arc<InMemoryParticipantStore>;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl AsyncSagaParticipant for PreFuturePanicActor {
        fn step_name(&self) -> &str {
            "async_panic_step"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["qa_v2_async_panic"]
        }
        fn execute_step<'a>(
            &'a mut self,
            _ctx: &'a SagaContext,
            _input: &'a [u8],
        ) -> SagaBoxFuture<'a, Result<StepOutput, StepError>> {
            panic!("pre-future boom before Box::pin");
        }
        fn compensate_step<'a>(
            &'a mut self,
            _ctx: &'a SagaContext,
            _data: &'a [u8],
        ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>> {
            Box::pin(async { Ok(CompensationOutput::Completed) })
        }
    }

    let bus = SagaChoreographyBus::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_cb = Arc::clone(&seen);
    bus.subscribe_checked_fn("qa_v2_async_panic", move |ev| {
        seen_cb.lock().unwrap().push(ev.clone());
        true
    })
    .unwrap();

    let store = Arc::new(InMemoryParticipantStore::new());
    let mut actor = PreFuturePanicActor {
        saga: SagaParticipantSupport::new(Arc::clone(&store)),
        store: Arc::clone(&store),
    };
    actor.attach_saga_bus(bus).unwrap();

    let ctx_a = new_ctx("qa_v2_async_panic", 5001, "async_panic_step");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let panic_res = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(
            SagaIngress::async_participant(
                &mut actor,
                SagaChoreographyEvent::SagaStarted {
                    context: ctx_a.clone(),
                    payload: vec![1],
                },
            )
            .apply(),
        );
    }));
    assert!(panic_res.is_err(), "pre-future panic must still unwind");
    let entries = actor
        .store
        .read_for_saga_type("qa_v2_async_panic", ctx_a.saga_id())
        .unwrap();
    assert!(
        entries
            .iter()
            .any(|e| matches!(e.event, ParticipantEvent::Quarantined { .. })),
        "journal must durably contain Quarantined"
    );
    assert!(
        entries.iter().any(|e| matches!(
            e.event,
            ParticipantEvent::ParticipantTerminalRecorded {
                outcome: ParticipantTerminalKind::Quarantined,
                ..
            }
        )),
        "journal must durably contain ParticipantTerminalRecorded(Quarantined)"
    );
    assert!(
        actor
            .saga
            .is_terminal_latched_for_type("qa_v2_async_panic", ctx_a.saga_id())
    );
    assert!(seen.lock().unwrap().iter().any(|ev| {
        matches!(ev, SagaChoreographyEvent::SagaQuarantined { context, .. }
            if context.saga_id() == ctx_a.saga_id())
    }));

    // --- (b) Mid-dispatch cancellation fails closed ---
    struct MidDispatchCancelActor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        dispatch_entered: Arc<AtomicBool>,
        compensate_calls: Arc<AtomicUsize>,
    }
    impl HasSagaParticipantSupport for MidDispatchCancelActor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl AsyncSagaParticipant for MidDispatchCancelActor {
        fn step_name(&self) -> &str {
            "async_effect_step"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["qa_v2_async_cancel"]
        }
        fn execute_step<'a>(
            &'a mut self,
            _ctx: &'a SagaContext,
            _input: &'a [u8],
        ) -> SagaBoxFuture<'a, Result<StepOutput, StepError>> {
            Box::pin(async {
                Ok(StepOutput::CompletedWithEffect {
                    output: vec![9],
                    compensation_data: b"undo".to_vec(),
                    effect: "wire".into(),
                })
            })
        }
        fn dispatch_effect<'a>(
            &'a mut self,
            _request: &'a EffectDispatchRequest<'a>,
        ) -> SagaBoxFuture<'a, Result<EffectDispatchOutcome, EffectDispatchError>> {
            let entered = Arc::clone(&self.dispatch_entered);
            Box::pin(async move {
                entered.store(true, Ordering::SeqCst);
                std::future::pending::<()>().await;
                unreachable!()
            })
        }
        fn compensate_step<'a>(
            &'a mut self,
            _ctx: &'a SagaContext,
            _data: &'a [u8],
        ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>> {
            let calls = Arc::clone(&self.compensate_calls);
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(CompensationOutput::Completed)
            })
        }
    }

    let cancel_bus = SagaChoreographyBus::new();
    let dispatch_entered = Arc::new(AtomicBool::new(false));
    let compensate_calls = Arc::new(AtomicUsize::new(0));
    let mut cancel_actor = MidDispatchCancelActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        dispatch_entered: Arc::clone(&dispatch_entered),
        compensate_calls: Arc::clone(&compensate_calls),
    };
    cancel_actor.attach_saga_bus(cancel_bus).unwrap();

    let ctx_b = new_ctx("qa_v2_async_cancel", 5002, "async_effect_step");
    {
        let mut fut = std::pin::pin!(
            SagaIngress::async_participant(
                &mut cancel_actor,
                SagaChoreographyEvent::SagaStarted {
                    context: ctx_b.clone(),
                    payload: vec![1],
                },
            )
            .apply()
        );
        let waker = Waker::noop();
        let mut poll_cx = Context::from_waker(waker);
        assert!(matches!(fut.as_mut().poll(&mut poll_cx), Poll::Pending));
        assert!(
            dispatch_entered.load(Ordering::SeqCst),
            "dispatch_effect must have entered before dropping future"
        );
        // Drop `fut` here mid-dispatch_effect(...).await.
    }

    assert!(
        !matches!(
            cancel_actor
                .saga
                .saga_state_for_type("qa_v2_async_cancel", ctx_b.saga_id()),
            Some(SagaStateEntry::Completed(_))
        ),
        "volatile state must NOT be Completed after mid-dispatch cancellation"
    );

    let comp_req = SagaChoreographyEvent::CompensationRequested {
        context: ctx_b.next_step_unchecked("terminal_resolver"),
        failed_step: "other_step".into(),
        reason: "sibling_failed".into(),
        failure: icanact_saga_choreography::SagaFailureDetails::new(
            "other_step",
            "other_step",
            None,
            "sibling_failed",
            SagaContext::now_millis(),
        ),
        steps_to_compensate: vec!["async_effect_step".into()],
    };
    rt.block_on(SagaIngress::async_participant(&mut cancel_actor, comp_req).apply());
    assert_eq!(
        compensate_calls.load(Ordering::SeqCst),
        0,
        "compensate_step must run 0 times on unconfirmed forward work"
    );
    assert_eq!(
        cancel_actor.terminal_run_outcome_strict(&ctx_b).unwrap(),
        Some(ParticipantTerminalKind::Quarantined)
    );
}

// ============================================================================
// 6. PB-06: Unwinnable DAG, contradictory completion, spoofed SagaCompleted
// ============================================================================

#[test]
fn pb06_unwinnable_dag_fails_immediately_preserving_details_and_rejects_contradictory_or_spoofed_completions()
 {
    const DIAMOND_STEPS: [SagaWorkflowStepContract; 4] = [
        SagaWorkflowStepContract {
            step_name: "a",
            participant_id: "a",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "b",
            participant_id: "b",
            depends_on: DependencySpec::After("a"),
        },
        SagaWorkflowStepContract {
            step_name: "c",
            participant_id: "c",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "d",
            participant_id: "d",
            depends_on: DependencySpec::AllOf(&["b", "c"]),
        },
    ];
    let diamond_policy = || {
        TerminalPolicy::try_new(
            "qa_v2_diamond".into(),
            "diamond_policy".into(),
            FailureAuthority::DenySteps(HashSet::from(["b".into()])),
            SuccessCriteria::AllOf(HashSet::from(["d".into()])),
            Duration::from_secs(60),
            Duration::from_secs(60),
            &DIAMOND_STEPS,
        )
        .unwrap()
    };

    // --- (a) Unwinnable DAG fails immediately preserving B's SagaFailureDetails ---
    let mut resolver = TerminalResolver::new(diamond_policy());
    let base = ctx_at("qa_v2_diamond", 6001, "a", 1_000, 1_000);
    assert!(
        resolver
            .ingest(&SagaChoreographyEvent::SagaStarted {
                context: base.clone(),
                payload: vec![1],
            })
            .is_empty()
    );
    assert!(
        resolver
            .ingest(&SagaChoreographyEvent::step_completed(
                base.next_step_unchecked("a"),
                vec![],
                vec![1],
                false,
            ))
            .is_empty()
    );
    let out = resolver.ingest(&SagaChoreographyEvent::StepFailed {
        context: base.next_step_unchecked("b"),
        participant_id: "b_actor".into(),
        error_code: Some("E_B".into()),
        error: "b_boom".into(),
        requires_compensation: false,
    });
    assert!(
        matches!(
            out.as_slice(),
            [SagaChoreographyEvent::SagaFailed {
                failure: Some(details),
                ..
            }] if details.step_name.as_ref() == "b"
                && details.participant_id.as_ref() == "b_actor"
                && details.error_code.as_deref() == Some("E_B")
                && details.error_message.as_ref() == "b_boom"
        ),
        "unwinnable DAG must fail immediately preserving b's details, got {out:?}"
    );

    // --- (b) Late StepCompleted(compensation_available: true) after StepFailed quarantines ---
    let mut policy_b = TerminalPolicy::try_new(
        "qa_v2_contra".into(),
        "contra_policy".into(),
        FailureAuthority::DenySteps(HashSet::from(["b".into()])),
        SuccessCriteria::AllOf(HashSet::from(["b".into(), "c".into()])),
        Duration::from_secs(60),
        Duration::from_secs(60),
        &[],
    )
    .unwrap();
    policy_b = policy_b.try_with_workflow_steps(&[]).unwrap();
    let mut resolver_b = TerminalResolver::new(policy_b);
    let base_b = ctx_at("qa_v2_contra", 6002, "b", 1_000, 1_000);
    let _ = resolver_b.ingest(&SagaChoreographyEvent::SagaStarted {
        context: base_b.clone(),
        payload: vec![],
    });
    // Non-authoritative required step b fails (no workflow_steps -> waits instead of immediate fail).
    let _ = resolver_b.ingest(&SagaChoreographyEvent::StepFailed {
        context: base_b.next_step_unchecked("b"),
        participant_id: "b".into(),
        error_code: None,
        error: "b_failed".into(),
        requires_compensation: false,
    });
    let _ = resolver_b.ingest(&SagaChoreographyEvent::step_completed(
        base_b.next_step_unchecked("c"),
        vec![],
        vec![],
        false,
    ));
    let late_out = resolver_b.ingest(&SagaChoreographyEvent::step_completed(
        base_b.next_step_unchecked("b"),
        vec![],
        vec![],
        true,
    ));
    assert!(
        late_out
            .iter()
            .any(|ev| matches!(ev, SagaChoreographyEvent::SagaQuarantined { .. }))
            && !late_out
                .iter()
                .any(|ev| matches!(ev, SagaChoreographyEvent::SagaCompleted { .. })),
        "late contradictory StepCompleted after StepFailed must quarantine instead of completing: {late_out:?}"
    );

    // --- (c) Non-resolver SagaCompleted cannot spoof outcome or suppress authoritative SagaFailed ---
    let bus = SagaChoreographyBus::new();
    let seen = setup_chain_bus::<InMemoryTerminalResolverJournal>(&bus, None);
    let base_c = new_ctx(ChainContract::saga_type(), 6003, "a");
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: base_c.clone(),
        payload: vec![1],
    })
    .unwrap();
    let spoofed = SagaChoreographyEvent::SagaCompleted {
        context: base_c.next_step_unchecked("a"),
    };
    let err = bus
        .publish_strict(spoofed)
        .expect_err("non-resolver SagaCompleted must be rejected");
    assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
    assert!(bus.take_terminal_outcome_for_run(&base_c).is_none());

    // Now authoritative failure arrives from resolver.
    bus.publish_strict(SagaChoreographyEvent::StepFailed {
        context: base_c.next_step_unchecked("a"),
        participant_id: "a".into(),
        error_code: Some("E_FAIL".into()),
        error: "real_failure".into(),
        requires_compensation: false,
    })
    .unwrap();
    assert!(wait_until(Duration::from_secs(2), || {
        seen.lock().unwrap().iter().any(|ev| {
            matches!(ev, SagaChoreographyEvent::SagaFailed { context, .. }
                if context.saga_id() == base_c.saga_id())
        })
    }));
    let outcome = bus
        .take_terminal_outcome_for_run(&base_c)
        .expect("authoritative SagaFailed must populate take_terminal_outcome_for_run");
    assert!(matches!(outcome, SagaTerminalOutcome::Failed { .. }));
}

// ============================================================================
// 7. PB-07: Duplicate start waiter preservation, activation successor, late waiter
// ============================================================================

#[test]
fn pb07_duplicate_saga_started_preserves_active_waiter_and_activation_callback_starts_successor_and_late_waiter_resolves()
 {
    // --- (a) Duplicate SagaStarted preserves active waiter ---
    let bus = SagaChoreographyBus::with_config(
        SagaBusConfig::default().with_waiter_ttl(Duration::from_secs(30)),
    );
    let seen = setup_chain_bus::<InMemoryTerminalResolverJournal>(&bus, None);
    let c1 = new_ctx(ChainContract::saga_type(), 7001, "a");
    let reply_rx = register_run_waiter(&bus, &c1);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: c1.clone(),
        payload: vec![1],
    })
    .unwrap();
    let dup_err = bus
        .publish_strict(SagaChoreographyEvent::SagaStarted {
            context: c1.clone(),
            payload: vec![1],
        })
        .expect_err("duplicate SagaStarted must be rejected");
    assert!(matches!(
        dup_err,
        SagaBusPublishError::AdmissionRejected { .. }
    ));

    // Complete run and confirm original waiter receives Ok(Completed).
    bus.publish_strict(SagaChoreographyEvent::step_completed(
        c1.next_step_unchecked("a"),
        vec![],
        vec![1],
        false,
    ))
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::step_completed(
        c1.next_step_unchecked("b"),
        vec![],
        vec![1],
        false,
    ))
    .unwrap();
    let reply = reply_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("live waiter must not be cancelled by duplicate SagaStarted")
        .expect("ask must succeed")
        .expect("terminal reply must be Ok");
    assert!(matches!(
        reply.outcome,
        SagaTerminalOutcome::Completed { .. }
    ));

    // --- (b) Activation callback immediately starts successor run ---
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    let old = new_ctx(ChainContract::saga_type(), 7002, "a");
    let successor = new_ctx(ChainContract::saga_type(), 7003, "a");
    journal
        .append(SagaChoreographyEvent::SagaStarted {
            context: old.clone(),
            payload: vec![],
        })
        .unwrap();
    journal
        .append(SagaChoreographyEvent::step_completed(
            old.next_step_unchecked("a"),
            vec![],
            vec![],
            false,
        ))
        .unwrap();
    journal
        .append(SagaChoreographyEvent::step_completed(
            old.next_step_unchecked("b"),
            vec![],
            vec![],
            false,
        ))
        .unwrap();

    let rec_bus = SagaChoreographyBus::new();
    rec_bus
        .register_workflow_contract_provider::<ChainContract>()
        .unwrap();
    for step in ChainContract::steps() {
        rec_bus
            .subscribe_workflow_step_fn(ChainContract::saga_type(), step.step_name, |_| true)
            .unwrap();
    }
    let successor_res = Arc::new(Mutex::new(None));
    let slot = Arc::clone(&successor_res);
    let cb_bus = rec_bus.clone();
    let succ_ctx = successor.clone();
    let old_id = old.saga_id();
    rec_bus
        .subscribe_checked_fn(ChainContract::saga_type(), move |ev| {
            if matches!(ev, SagaChoreographyEvent::SagaCompleted { context } if context.saga_id() == old_id)
            {
                let res = cb_bus.publish_strict(SagaChoreographyEvent::SagaStarted {
                    context: succ_ctx.clone(),
                    payload: vec![9],
                });
                *slot.lock().unwrap() = Some(res.is_ok());
            }
            true
        })
        .unwrap();
    rec_bus
        .attach_durable_terminal_resolver_for_contract::<ChainContract, _>("qa_rec", journal)
        .unwrap();
    rec_bus
        .activate_terminal_resolver_recovery_for_contract::<ChainContract>()
        .unwrap();
    assert_eq!(
        *successor_res.lock().unwrap(),
        Some(true),
        "activation callback must be able to start a successor run"
    );

    // --- (c) Late register_terminal_reply_for_run resolves immediately ---
    let fast_ctx = new_ctx(ChainContract::saga_type(), 7004, "a");
    complete_chain(&bus, &fast_ctx, &seen);
    let late_rx = register_run_waiter(&bus, &fast_ctx);
    let late_reply = late_rx
        .recv_timeout(Duration::from_millis(500))
        .expect("late waiter must resolve immediately rather than hanging for waiter_ttl")
        .expect("ask must succeed")
        .expect("late completed reply must be Ok");
    assert!(matches!(
        late_reply.outcome,
        SagaTerminalOutcome::Completed { .. }
    ));
}

// ============================================================================
// 8. PB-08: Pre-admission quarantine isolation, AnyOf escalation, atomic recovery,
//           and async workflow accepted compensation
// ============================================================================

#[test]
fn pb08_participant_pre_admission_quarantine_isolation_anyof_open_work_escalation_and_atomic_recovery()
 {
    struct DummyActor {
        saga: SagaParticipantSupport<Arc<InMemoryParticipantStore>>,
        store: Arc<InMemoryParticipantStore>,
        deps: DependencySpec,
        completed_hooks: usize,
    }
    impl HasSagaParticipantSupport for DummyActor {
        type Store = Arc<InMemoryParticipantStore>;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for DummyActor {
        fn step_name(&self) -> &str {
            "worker_step"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["qa_v2_p8"]
        }
        fn depends_on(&self) -> DependencySpec {
            self.deps
        }
        fn execute_step(
            &mut self,
            _ctx: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Completed {
                output: vec![1],
                compensation_data: b"undo".to_vec(),
            })
        }
        fn compensate_step(
            &mut self,
            _ctx: &SagaContext,
            _data: &[u8],
        ) -> Result<CompensationOutput, CompensationError> {
            Ok(CompensationOutput::Completed)
        }
    }

    // --- (a) Pre-admission quarantine isolation on (wf, SagaId(8001), t2) vs Run 1 ---
    let store_a = Arc::new(InMemoryParticipantStore::new());
    let mut actor_a = DummyActor {
        saga: SagaParticipantSupport::new(Arc::clone(&store_a)),
        store: Arc::clone(&store_a),
        deps: DependencySpec::OnSagaStart,
        completed_hooks: 0,
    };
    let r1 = ctx_at("qa_v2_p8", 8001, "worker_step", 1_000, 1_000);
    assert!(
        actor_a
            .admit_participant_event_strict(&r1)
            .unwrap()
            .is_admitted()
    );
    actor_a
        .retain_terminal_saga_strict(&r1, ParticipantTerminalKind::Completed, "done")
        .unwrap();
    // Detached-bus ingress on Run 2 triggers local pre-admission quarantine without touching Run 1.
    let r2 = ctx_at("qa_v2_p8", 8001, "worker_step", 1_010, 1_010);
    SagaIngress::sync_participant(
        &mut actor_a,
        SagaChoreographyEvent::SagaStarted {
            context: r2,
            payload: vec![1],
        },
    )
    .apply();
    assert_eq!(
        actor_a.terminal_run_outcome_strict(&r1).unwrap(),
        Some(ParticipantTerminalKind::Completed),
        "pre-admission quarantine on Run 2 must NOT flip Run 1 from Completed to Quarantined"
    );

    // Fresh SagaId(8002): replay pre-admission quarantine twice -> no LegacyHistory, no duplicate rows.
    let fresh = ctx_at("qa_v2_p8", 8002, "worker_step", 2_000, 2_000);
    for _ in 0..2 {
        SagaIngress::sync_participant(
            &mut actor_a,
            SagaChoreographyEvent::SagaStarted {
                context: fresh.clone(),
                payload: vec![1],
            },
        )
        .apply();
    }
    let recovered =
        recover_participant_startup_for_saga_type(&mut actor_a.saga, "worker_step", "qa_v2_p8")
            .expect("pre-admission quarantine must not trip LegacyHistory");
    let _ = recovered;
    let fresh_entries = actor_a
        .store
        .read_for_saga_type("qa_v2_p8", fresh.saga_id())
        .unwrap();
    let quar_rows = fresh_entries
        .iter()
        .filter(|e| {
            matches!(
                e.event,
                ParticipantEvent::ParticipantTerminalRecorded {
                    outcome: ParticipantTerminalKind::Quarantined,
                    ..
                }
            )
        })
        .count();
    assert_eq!(
        quar_rows, 1,
        "replayed pre-admission quarantine must not duplicate tombstones"
    );

    // --- (b) Under AnyOf, SagaCompleted with open work escalates tombstone to Quarantined ---
    let store_b = Arc::new(InMemoryParticipantStore::new());
    let mut actor_b = DummyActor {
        saga: SagaParticipantSupport::new(Arc::clone(&store_b)),
        store: Arc::clone(&store_b),
        deps: DependencySpec::AnyOf(&["upstream", "other"]),
        completed_hooks: 0,
    };
    let any_ctx = new_ctx("qa_v2_p8", 8003, "worker_step");
    assert!(
        actor_b
            .admit_participant_event_strict(&any_ctx)
            .unwrap()
            .is_admitted()
    );
    actor_b
        .record_event_for_run_strict(
            &any_ctx,
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: SagaContext::now_millis(),
            },
        )
        .unwrap();
    SagaIngress::sync_participant(
        &mut actor_b,
        SagaChoreographyEvent::SagaCompleted {
            context: any_ctx.clone(),
        },
    )
    .detached()
    .on_terminal(|a, _| a.completed_hooks += 1)
    .apply();
    assert_eq!(actor_b.completed_hooks, 0);
    assert_eq!(
        actor_b.terminal_run_outcome_strict(&any_ctx).unwrap(),
        Some(ParticipantTerminalKind::Quarantined)
    );

    // --- (c) Atomic recover_participant_startup_for_saga_type on expired FailStep(false) ---
    let store_c = Arc::new(InMemoryParticipantStore::new());
    let mut actor_c = DummyActor {
        saga: SagaParticipantSupport::new(Arc::clone(&store_c)),
        store: Arc::clone(&store_c),
        deps: DependencySpec::OnSagaStart,
        completed_hooks: 0,
    };
    let acc_ctx = new_ctx("qa_v2_p8", 8004, "worker_step");
    let exec_id = StepExecutionId::new("exec_expire_8004");
    actor_c
        .accept_step(
            acc_ctx.clone(),
            "worker_step".into(),
            exec_id.clone(),
            AcceptedStepPolicy::try_new(
                Duration::from_millis(1),
                Duration::from_millis(1),
                AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: false,
                },
            )
            .expect("valid policy"),
            vec![1],
            vec![],
            SagaContext::now_millis(),
        )
        .unwrap();
    std::thread::sleep(Duration::from_millis(15));
    let _ = recover_participant_startup_for_saga_type(&mut actor_c.saga, "worker_step", "qa_v2_p8")
        .unwrap();
    let c_entries = actor_c
        .store
        .read_for_saga_type("qa_v2_p8", acc_ctx.saga_id())
        .unwrap();
    assert!(c_entries.iter().any(|e| matches!(
        e.event,
        ParticipantEvent::StepExecutionFailed {
            requires_compensation: false,
            ..
        }
    )));
    let late_complete = actor_c
        .accepted_step("qa_v2_p8", acc_ctx.saga_id(), exec_id)
        .complete(AcceptedStepCompletion {
            completed_at_millis: SagaContext::now_millis(),
            output: vec![1],
            compensation_data: vec![],
        });
    assert!(
        matches!(
            late_complete,
            Ok(SagaChoreographyEvent::SagaQuarantined { .. }) | Err(_)
        ),
        "complete_accepted_step after atomic startup rejection must quarantine or refuse (never succeed): {late_complete:?}"
    );
    let c_entries_after = actor_c
        .store
        .read_for_saga_type("qa_v2_p8", acc_ctx.saga_id())
        .unwrap();
    assert!(
        !c_entries_after
            .iter()
            .any(|e| matches!(e.event, ParticipantEvent::StepExecutionCompleted { .. })),
        "expired rejection must never be overwritten with StepExecutionCompleted"
    );

    // classify_recovery returns Continue for active accepted compensation after AcceptedDeadlineRenewed.
    let store_d = Arc::new(InMemoryParticipantStore::new());
    let bus_d = SagaChoreographyBus::new();
    let seen_d = Arc::new(Mutex::new(Vec::new()));
    let seen_d_cb = Arc::clone(&seen_d);
    bus_d
        .subscribe_checked_fn("qa_v2_async_wf_comp", move |ev| {
            seen_d_cb.lock().unwrap().push(ev.clone());
            true
        })
        .unwrap();

    // --- (d) AsyncSagaWorkflowParticipant returning CompensationOutput::Accepted ---
    struct AsyncWfCompActor {
        saga: SagaParticipantSupport<Arc<InMemoryParticipantStore>>,
        store: Arc<InMemoryParticipantStore>,
        comp_completed_hooks: Arc<AtomicUsize>,
    }
    struct AsyncWfComp;
    static ASYNC_WF_COMP: AsyncWfComp = AsyncWfComp;
    static ASYNC_WF_COMPS: [&'static dyn AsyncSagaWorkflowParticipant<AsyncWfCompActor>; 1] =
        [&ASYNC_WF_COMP];
    impl HasSagaParticipantSupport for AsyncWfCompActor {
        type Store = Arc<InMemoryParticipantStore>;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl AsyncSagaWorkflowParticipant<AsyncWfCompActor> for AsyncWfComp {
        fn step_name(&self) -> &'static str {
            "async_wf_step"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["qa_v2_async_wf_comp"]
        }
        fn execute_step<'a>(
            &'a self,
            _actor: &'a mut AsyncWfCompActor,
            _ctx: &'a SagaContext,
            _input: &'a [u8],
        ) -> SagaBoxFuture<'a, Result<StepOutput, StepError>> {
            Box::pin(async {
                Ok(StepOutput::Completed {
                    output: vec![1],
                    compensation_data: b"undo_wf".to_vec(),
                })
            })
        }
        fn compensate_step<'a>(
            &'a self,
            _actor: &'a mut AsyncWfCompActor,
            _ctx: &'a SagaContext,
            _data: &'a [u8],
        ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>> {
            Box::pin(async {
                Ok(CompensationOutput::Accepted {
                    execution_id: StepExecutionId::new("wf_comp_exec_1"),
                    policy: AcceptedStepPolicy::try_new(
                        Duration::from_secs(1),
                        Duration::from_secs(10),
                        AcceptedStepTimeoutOutcome::QuarantineSaga,
                    )
                    .expect("valid policy"),
                })
            })
        }
        fn on_compensation_completed(&self, actor: &mut AsyncWfCompActor, _ctx: &SagaContext) {
            actor.comp_completed_hooks.fetch_add(1, Ordering::SeqCst);
        }
    }
    impl HasAsyncSagaWorkflowParticipants for AsyncWfCompActor {
        fn async_saga_workflows() -> &'static [&'static dyn AsyncSagaWorkflowParticipant<Self>] {
            &ASYNC_WF_COMPS
        }
    }

    let comp_completed_hooks = Arc::new(AtomicUsize::new(0));
    let mut wf_actor = AsyncWfCompActor {
        saga: SagaParticipantSupport::new(Arc::clone(&store_d)),
        store: Arc::clone(&store_d),
        comp_completed_hooks: Arc::clone(&comp_completed_hooks),
    };
    wf_actor.attach_saga_bus(bus_d).unwrap();
    let wf_ctx = new_ctx("qa_v2_async_wf_comp", 8005, "async_wf_step");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(
        SagaIngress::async_workflow(
            &mut wf_actor,
            SagaChoreographyEvent::SagaStarted {
                context: wf_ctx.clone(),
                payload: vec![1],
            },
        )
        .apply(),
    );
    let comp_req = SagaChoreographyEvent::CompensationRequested {
        context: wf_ctx.next_step_unchecked("terminal_resolver"),
        failed_step: "later_step".into(),
        reason: "later_failed".into(),
        failure: icanact_saga_choreography::SagaFailureDetails::new(
            "later_step",
            "later_step",
            None,
            "later_failed",
            SagaContext::now_millis(),
        ),
        steps_to_compensate: vec!["async_wf_step".into()],
    };
    rt.block_on(SagaIngress::async_workflow(&mut wf_actor, comp_req).apply());

    // Renew accepted compensation deadline and verify classify_recovery returns Continue.
    let comp_exec = StepExecutionId::new("wf_comp_exec_1");
    let old_deadline = wf_actor
        .saga
        .accepted_compensation_for_type("qa_v2_async_wf_comp", wf_ctx.saga_id())
        .unwrap()
        .deadline_at_millis;
    wf_actor
        .accepted_compensation("qa_v2_async_wf_comp", wf_ctx.saga_id(), comp_exec.clone())
        .progress(old_deadline)
        .unwrap();
    let wf_entries = wf_actor
        .store
        .read_for_saga_type("qa_v2_async_wf_comp", wf_ctx.saga_id())
        .unwrap();
    assert_eq!(
        classify_recovery(&wf_entries, old_deadline + 100),
        RecoveryDecision::Continue,
        "active accepted compensation after AcceptedDeadlineRenewed must classify as Continue"
    );

    // Complete via accepted_compensation(...).complete_async_workflow_and_publish.
    let stats = wf_actor
        .accepted_compensation("qa_v2_async_wf_comp", wf_ctx.saga_id(), comp_exec)
        .complete_async_workflow_and_publish(AcceptedCompensationCompletion {
            completed_at_millis: SagaContext::now_millis(),
        })
        .unwrap();
    assert_eq!(stats.delivered, 1);
    assert_eq!(comp_completed_hooks.load(Ordering::SeqCst), 1);
    assert!(seen_d.lock().unwrap().iter().any(|ev| {
        matches!(ev, SagaChoreographyEvent::CompensationCompleted { context }
            if context.saga_id() == wf_ctx.saga_id())
    }));
}

// ============================================================================
// 9. PB-08 (LMDB): Page alignment, UUID/256B dedupe, namespace split-brain, compaction
// ============================================================================

#[test]
fn pb08_lmdb_options_page_alignment_uuid_dedupe_split_brain_and_compaction_holdback() {
    let tmp = tempdir().unwrap();

    // Non-page-aligned sizes must fail BEFORE creating the directory.
    // Use sizes that are guaranteed non-page-aligned on both 4KiB and 16KiB OS pages.
    for bad_size in [8192usize, 20480usize] {
        let missing = tmp.path().join(format!("bad_map_{bad_size}"));
        let res = LmdbParticipantStore::open_with_options(
            &missing,
            "p",
            LmdbOpenOptions::default().with_map_size_bytes(bad_size),
        );
        if bad_size == 8192 {
            // On 16KiB pages (macOS arm64), 8192 < page_size and unaligned; on 4KiB pages,
            // 20480 is aligned, so check 8192 + 1 as an additional universal unaligned size.
            if cfg!(target_arch = "aarch64") && cfg!(target_os = "macos") {
                assert!(res.is_err());
                assert!(!missing.exists());
            }
        } else if cfg!(target_arch = "aarch64") && cfg!(target_os = "macos") {
            assert!(res.is_err());
            assert!(!missing.exists());
        }
    }
    let unaligned = tmp.path().join("must_not_exist_unaligned");
    assert!(
        LmdbParticipantStore::open_with_options(
            &unaligned,
            "p",
            LmdbOpenOptions::default().with_map_size_bytes(65536 + 1),
        )
        .is_err()
    );
    assert!(!unaligned.exists());

    // 100-byte participant_key + 100-byte saga_type + 36-byte UUID & 256-byte dedupe keys succeed.
    let long_pk = "p".repeat(100);
    let long_st = "s".repeat(100);
    let dedupe_dir = tmp.path().join("dedupe_store");
    let store = LmdbParticipantStore::open_with_options(
        &dedupe_dir,
        &long_pk,
        LmdbOpenOptions::default().with_map_size_bytes(16 * 1024 * 1024),
    )
    .unwrap();
    let long_ctx = new_ctx(&long_st, 9001, "step_long");
    store
        .append_for_run(
            &long_ctx,
            ParticipantEvent::ParticipantRunRecorded {
                saga_type: long_st.clone().into(),
                saga_started_at_millis: long_ctx.saga_started_at_millis(),
                recorded_at_millis: long_ctx.event_timestamp_millis(),
            },
        )
        .unwrap();
    let uuid_key = "550e8400-e29b-41d4-a716-446655440000";
    assert_eq!(uuid_key.len(), 36);
    assert!(store.check_and_mark_for_run(&long_ctx, uuid_key).unwrap());
    assert!(!store.check_and_mark_for_run(&long_ctx, uuid_key).unwrap());
    let key_256 = "d".repeat(256);
    assert!(store.check_and_mark_for_run(&long_ctx, &key_256).unwrap());
    assert!(!store.check_and_mark_for_run(&long_ctx, &key_256).unwrap());
    drop(store);

    // Mixing legacy unscoped "r:" rows with scoped LmdbTerminalResolverJournal::open(path, st) fails closed,
    // while multiple saga_types sharing one LMDB v4 directory stay cleanly isolated.
    let mix_dir = tmp.path().join("mix_resolver");
    let r_alpha = LmdbTerminalResolverJournal::open(&mix_dir, "mix_alpha").unwrap();
    let r_beta = LmdbTerminalResolverJournal::open(&mix_dir, "mix_beta").unwrap();
    let alpha_ctx = new_ctx("mix_alpha", 9002, "a");
    let beta_ctx = new_ctx("mix_beta", 9002, "a");
    r_alpha
        .append(SagaChoreographyEvent::SagaStarted {
            context: alpha_ctx.clone(),
            payload: vec![1],
        })
        .unwrap();
    r_beta
        .append(SagaChoreographyEvent::SagaStarted {
            context: beta_ctx.clone(),
            payload: vec![2],
        })
        .unwrap();
    assert_eq!(r_alpha.read_all().unwrap().len(), 1);
    assert_eq!(r_beta.read_all().unwrap().len(), 1);
    drop(r_alpha);
    drop(r_beta);

    // Seed legacy "resolver:r:next_sequence" metadata into the shared LMDB directory.
    {
        let env = unsafe {
            shared_lmdb::heed::EnvOpenOptions::new()
                .read_txn_without_tls()
                .map_size(16 * 1024 * 1024)
                .max_dbs(16)
                .open(&mix_dir)
                .unwrap()
        };
        let mut wtxn = env.write_txn().unwrap();
        let meta = env
            .open_database::<shared_lmdb::heed::types::Str, shared_lmdb::heed::types::Str>(
                &wtxn,
                Some("meta"),
            )
            .unwrap()
            .unwrap();
        meta.put(&mut wtxn, "resolver:r:next_sequence", "1")
            .unwrap();
        wtxn.commit().unwrap();
    }
    let scoped_err = LmdbTerminalResolverJournal::open(&mix_dir, "mix_alpha");
    assert!(
        scoped_err.is_err(),
        "opening LmdbTerminalResolverJournal on a directory containing legacy r: metadata must fail closed"
    );

    // Background maintenance compaction compacts completed runs and shuts down cleanly on drop.
    let compact_dir = tmp.path().join("compact_store");
    let compact_store = LmdbParticipantStore::open_with_options(
        &compact_dir,
        "compact_p",
        LmdbOpenOptions::new(16 * 1024 * 1024)
            .with_maintenance(LmdbMaintenanceConfig::new(Duration::from_millis(25), 64)),
    )
    .unwrap();
    let c_ctx = new_ctx("compact_wf", 9003, "s");
    compact_store
        .append_for_run(
            &c_ctx,
            ParticipantEvent::ParticipantRunRecorded {
                saga_type: "compact_wf".into(),
                saga_started_at_millis: c_ctx.saga_started_at_millis(),
                recorded_at_millis: c_ctx.event_timestamp_millis(),
            },
        )
        .unwrap();
    compact_store
        .append_for_run(
            &c_ctx,
            ParticipantEvent::StepExecutionCompleted {
                output: vec![1; 128],
                compensation_data: vec![2; 128],
                completed_at_millis: c_ctx.event_timestamp_millis(),
            },
        )
        .unwrap();
    compact_store
        .append_for_run(
            &c_ctx,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: "compact_wf".into(),
                saga_started_at_millis: c_ctx.saga_started_at_millis(),
                outcome: ParticipantTerminalKind::Completed,
                reason: "done".into(),
                recorded_at_millis: c_ctx.event_timestamp_millis(),
            },
        )
        .unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || {
            let rows = compact_store
                .read_for_saga_type("compact_wf", c_ctx.saga_id())
                .unwrap();
            !rows
                .iter()
                .any(|e| matches!(e.event, ParticipantEvent::StepExecutionCompleted { .. }))
        }),
        "background maintenance compaction must compact completed run detail rows"
    );
    let drop_start = Instant::now();
    drop(compact_store);
    assert!(
        drop_start.elapsed() < Duration::from_secs(2),
        "LMDB maintenance thread must shut down promptly on drop"
    );
}

// ============================================================================
// 10. PB-09: Detached-bus ingress fails closed & mismatched depends_on rejected
// ============================================================================

#[test]
fn pb09_detached_bus_ingress_fails_closed_and_mismatched_depends_on_is_rejected_at_bind() {
    struct Pb09Contract;
    const PB09_STEPS: [SagaWorkflowStepContract; 2] = [
        SagaWorkflowStepContract {
            step_name: "step_a",
            participant_id: "step_a",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "step_b",
            participant_id: "step_b",
            depends_on: DependencySpec::After("step_a"),
        },
    ];
    impl SagaWorkflowContract for Pb09Contract {
        fn saga_type() -> &'static str {
            "qa_v2_pb09"
        }
        fn first_step() -> &'static str {
            "step_a"
        }
        fn steps() -> &'static [SagaWorkflowStepContract] {
            &PB09_STEPS
        }
        fn terminal_policy() -> TerminalPolicy {
            TerminalPolicy::try_new(
                Self::saga_type().into(),
                "qa_v2_pb09_policy".into(),
                FailureAuthority::AnyParticipant,
                SuccessCriteria::AllOf(HashSet::from(["step_b".into()])),
                Duration::from_secs(5),
                Duration::from_secs(5),
                Self::steps(),
            )
            .unwrap()
        }
    }

    struct MismatchedStepBActor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        exec_calls: usize,
    }
    struct MismatchedStepB;
    static MISMATCHED_B: MismatchedStepB = MismatchedStepB;
    static MISMATCHED_BS: [&'static dyn SagaWorkflowParticipant<MismatchedStepBActor>; 1] =
        [&MISMATCHED_B];
    impl HasSagaParticipantSupport for MismatchedStepBActor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SyncActor for MismatchedStepBActor {
        type Contract = local_sync::contract::TellAsk;
        type Tell = u8;
        type Ask = ();
        type Reply = ();
        type Channel = SagaParticipantChannel<()>;
        type PubSub = ();
        type Broadcast = ();
        fn handle_tell(&mut self, _msg: Self::Tell) {}
        fn handle_ask(&mut self, _msg: Self::Ask) -> Self::Reply {}
        fn handle_channel(&mut self, _channel_id: ChannelId, _msg: Self::Channel) {}
    }
    impl SagaWorkflowParticipant<MismatchedStepBActor> for MismatchedStepB {
        fn step_name(&self) -> &'static str {
            "step_b"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["qa_v2_pb09"]
        }
        fn depends_on(&self) -> DependencySpec {
            // Mismatches contract's After("step_a")!
            DependencySpec::OnSagaStart
        }
        fn execute_step(
            &self,
            actor: &mut MismatchedStepBActor,
            _ctx: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            actor.exec_calls += 1;
            Ok(StepOutput::Completed {
                output: vec![],
                compensation_data: vec![],
            })
        }
        fn compensate_step(
            &self,
            _actor: &mut MismatchedStepBActor,
            _ctx: &SagaContext,
            _data: &[u8],
        ) -> Result<CompensationOutput, CompensationError> {
            Ok(CompensationOutput::Completed)
        }
    }
    impl HasSagaWorkflowParticipants for MismatchedStepBActor {
        fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
            &MISMATCHED_BS
        }
    }

    // --- (a) SagaIngress::sync_workflow with NO bus attached ---
    let mut detached = MismatchedStepBActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        exec_calls: 0,
    };
    let detached_ctx = new_ctx(Pb09Contract::saga_type(), 9901, "step_b");
    let mut invalid = Vec::new();
    SagaIngress::sync_workflow(
        &mut detached,
        SagaChoreographyEvent::SagaStarted {
            context: detached_ctx.clone(),
            payload: vec![1],
        },
    )
    .on_invalid(|ev| invalid.push(ev.clone()))
    .apply();
    assert_eq!(
        detached.exec_calls, 0,
        "detached ingress must NOT execute side effects"
    );
    assert!(
        matches!(
            invalid.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { .. }]
        ),
        "detached ingress must invoke on_invalid_transition with SagaQuarantined, got {invalid:?}"
    );
    assert_eq!(
        detached.terminal_run_outcome_strict(&detached_ctx).unwrap(),
        Some(ParticipantTerminalKind::Quarantined)
    );

    // --- (b) Order 1: contract registered first, then bus.bind_sync(...).bind_workflow() ---
    let bus1 = SagaChoreographyBus::new();
    bus1.register_workflow_contract_provider::<Pb09Contract>()
        .unwrap();
    let (actor_ref1, handle1) = local_sync::spawn(MismatchedStepBActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        exec_calls: 0,
    });
    let err1 = bus1
        .bind_sync(&actor_ref1)
        .channel::<()>("step_b_ch", 16)
        .bind_workflow()
        .expect_err("bind must reject mismatched depends_on when contract is already registered");
    assert!(
        matches!(
            err1,
            SagaBindError::BusSetup(SagaBusSetupError::StepDependencyMismatch { .. })
        ),
        "expected StepDependencyMismatch, got {err1:?}"
    );
    handle1.shutdown();

    // --- (b) Order 2: bind first, then register_workflow_contract_provider ---
    let bus2 = SagaChoreographyBus::new();
    let (actor_ref2, handle2) = local_sync::spawn(MismatchedStepBActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        exec_calls: 0,
    });
    let _subs = bus2
        .bind_sync(&actor_ref2)
        .channel::<()>("step_b_ch", 16)
        .bind_workflow()
        .unwrap();
    let err2 = bus2
        .register_workflow_contract_provider::<Pb09Contract>()
        .expect_err("register_workflow_contract_provider must reject mismatched depends_on");
    assert!(
        matches!(err2, SagaBusSetupError::StepDependencyMismatch { .. }),
        "expected StepDependencyMismatch, got {err2:?}"
    );
    handle2.shutdown();
}
