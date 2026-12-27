//! Review-remediation regressions for bus run admission: serialized/reserved
//! starts, one-time durable history indexing, waiter isolation, durable fencing
//! of non-start ingress after resolver cache loss, and strict start journaling.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Barrier, Mutex};
use std::time::{Duration, Instant};

use icanact_core::local_sync;
use icanact_saga_choreography::resolver::{
    TerminalResolverJournalEntry, TerminalResolverJournalError,
};
use icanact_saga_choreography::storage::{
    ParticipantEvent, ParticipantTerminalKind, StoreAdmission,
};
use icanact_saga_choreography::*;

define_saga_workflow_contract! {
    struct ReviewContract {
        saga_type: "qa_review",
        first_step: a,
        failure_authority: any,
        success_criteria: all_of [b],
        overall_timeout_ms: 60_000,
        stalled_timeout_ms: 60_000,
        steps: {
            a => { participant: "a", depends_on: on_start },
            b => { participant: "b", depends_on: after [a] }
        }
    }
}

const TYPE: &str = "qa_review";
const OTHER_TYPE: &str = "other-type";

define_saga_workflow_contract! {
    struct OtherContract {
        saga_type: "other-type",
        first_step: a,
        failure_authority: any,
        success_criteria: all_of [a],
        overall_timeout_ms: 60_000,
        stalled_timeout_ms: 60_000,
        steps: {
            a => { participant: "a", depends_on: on_start }
        }
    }
}

fn context_at(id: u64, step: &str, started_at: u64) -> SagaContext {
    SagaContext::try_from_parts(
        SagaId(id),
        TYPE,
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

fn started(ctx: &SagaContext) -> SagaChoreographyEvent {
    SagaChoreographyEvent::SagaStarted {
        context: ctx.clone(),
        payload: vec![9],
    }
}

fn step_completed(ctx: &SagaContext, step: &str, compensable: bool) -> SagaChoreographyEvent {
    SagaChoreographyEvent::StepCompleted {
        context: ctx.try_next_step(step).expect("valid step"),
        output: vec![1],
        saga_input: vec![9],
        compensation_available: compensable,
        has_declared_effect: false,
    }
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

fn is_start(e: &SagaChoreographyEvent) -> bool {
    matches!(e, SagaChoreographyEvent::SagaStarted { .. })
}

fn is_failed(e: &SagaChoreographyEvent) -> bool {
    matches!(e, SagaChoreographyEvent::SagaFailed { .. })
}

fn is_quarantined(e: &SagaChoreographyEvent) -> bool {
    matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })
}

fn prepared_bus() -> (SagaChoreographyBus, Seen) {
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<ReviewContract>()
        .unwrap();
    bus.subscribe_workflow_step_fn(TYPE, "a", |_| true).unwrap();
    bus.subscribe_workflow_step_fn(TYPE, "b", |_| true).unwrap();
    let seen: Seen = Arc::default();
    let sink = Arc::clone(&seen);
    bus.subscribe_checked_fn(TYPE, move |event| {
        sink.lock().unwrap().push(event.clone());
        true
    })
    .unwrap();
    // Additional untagged observers supply diagnostics, not role coverage.
    for _ in 0..2 {
        bus.subscribe_checked_fn(TYPE, |_| true).unwrap();
    }
    (bus, seen)
}

fn durable_bus<J: TerminalResolverJournal>(journal: Arc<J>) -> (SagaChoreographyBus, Seen) {
    let (bus, seen) = prepared_bus();
    bus.attach_durable_terminal_resolver_for_contract::<ReviewContract, _>("qa", journal)
        .unwrap();
    bus.activate_terminal_resolver_recovery_for_contract::<ReviewContract>()
        .unwrap();
    (bus, seen)
}

/// Journal that counts whole-history scans and can fail appends on demand.
#[derive(Default)]
struct ProbeJournal {
    inner: InMemoryTerminalResolverJournal,
    scans: AtomicUsize,
    fail_appends: AtomicBool,
}

impl TerminalResolverJournal for ProbeJournal {
    fn max_run_start_millis(&self) -> Result<u64, TerminalResolverJournalError> {
        self.inner.max_run_start_millis()
    }

    fn append(&self, event: SagaChoreographyEvent) -> Result<u64, TerminalResolverJournalError> {
        if self.fail_appends.load(Ordering::SeqCst) {
            return Err(TerminalResolverJournalError::Storage("append down".into()));
        }
        self.inner.append(event)
    }
    fn append_batch(
        &self,
        events: &[SagaChoreographyEvent],
    ) -> Result<Vec<u64>, TerminalResolverJournalError> {
        if !events.is_empty() && self.fail_appends.load(Ordering::SeqCst) {
            return Err(TerminalResolverJournalError::Storage("append down".into()));
        }
        self.inner.append_batch(events)
    }
    fn read_all(&self) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        self.scans.fetch_add(1, Ordering::SeqCst);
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
        self.scans.fetch_add(1, Ordering::SeqCst);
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

fn journal_has(journal: &ProbeJournal, pred: impl Fn(&SagaChoreographyEvent) -> bool) -> bool {
    journal
        .inner
        .read_all()
        .unwrap()
        .iter()
        .any(|entry| pred(&entry.event))
}

fn journal_count(journal: &ProbeJournal, pred: impl Fn(&SagaChoreographyEvent) -> bool) -> usize {
    journal
        .inner
        .read_all()
        .unwrap()
        .iter()
        .filter(|entry| pred(&entry.event))
        .count()
}

enum ProbeMsg {
    Register {
        bus: SagaChoreographyBus,
        context: SagaContext,
        reply: SagaReplyToHandle,
        registered: mpsc::Sender<()>,
    },
}

type WaiterOutcome = Result<SagaReplyToResult, String>;

/// Registers a run-scoped terminal waiter and returns a channel carrying its eventual resolution.
fn waiter(bus: &SagaChoreographyBus, context: &SagaContext) -> mpsc::Receiver<WaiterOutcome> {
    let (probe, _handle) = local_sync::mpsc::spawn(8, |msg: ProbeMsg| match msg {
        ProbeMsg::Register {
            bus,
            context,
            reply,
            registered,
        } => {
            let _ = bus.register_terminal_reply_for_run(&context, reply);
            registered.send(()).unwrap();
        }
    });
    let (registered, ready) = mpsc::channel();
    let pending = probe
        .ask_delegated(|reply| ProbeMsg::Register {
            bus: bus.clone(),
            context: context.clone(),
            reply,
            registered,
        })
        .expect("waiter registered");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _keep = _handle;
        let _ = tx.send(pending.wait().map_err(|e| format!("{e:?}")));
    });
    ready
        .recv_timeout(Duration::from_secs(2))
        .expect("registration acknowledged");
    rx
}

// ------------------------------------------------------------ P2-4 admission

#[test]
fn concurrent_duplicate_starts_admit_and_fan_out_exactly_once() {
    let journal = Arc::new(ProbeJournal::default());
    let (bus, seen) = durable_bus(Arc::clone(&journal));
    let ctx = context_at(1_001, "a", SagaContext::now_millis());
    let threads = 8;
    let barrier = Arc::new(Barrier::new(threads));
    let handles: Vec<_> = (0..threads)
        .map(|_| {
            let (bus, ctx, barrier) = (bus.clone(), ctx.clone(), Arc::clone(&barrier));
            std::thread::spawn(move || {
                barrier.wait();
                bus.publish_strict(started(&ctx)).is_ok()
            })
        })
        .collect();
    let admitted = handles
        .into_iter()
        .map(|h| h.join().unwrap())
        .filter(|ok| *ok)
        .count();
    assert_eq!(admitted, 1, "exactly one concurrent start owns the run");
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(count(&seen, is_start), 1, "start fanned out once");
    assert_eq!(
        journal_count(&journal, is_start),
        1,
        "admission intent journaled exactly once (no double append)"
    );
}

#[test]
fn concurrent_distinct_runs_for_one_id_admit_exactly_one() {
    let journal = Arc::new(ProbeJournal::default());
    let (bus, seen) = durable_bus(Arc::clone(&journal));
    let base = SagaContext::now_millis();
    let threads = 6;
    let barrier = Arc::new(Barrier::new(threads));
    let handles: Vec<_> = (0..threads as u64)
        .map(|i| {
            let (bus, barrier) = (bus.clone(), Arc::clone(&barrier));
            let ctx = context_at(1_002, "a", base + i * 10);
            std::thread::spawn(move || {
                barrier.wait();
                bus.publish_strict(started(&ctx)).is_ok()
            })
        })
        .collect();
    let admitted = handles
        .into_iter()
        .map(|h| h.join().unwrap())
        .filter(|ok| *ok)
        .count();
    assert_eq!(admitted, 1);
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(count(&seen, is_start), 1);
}

#[test]
fn back_to_back_start_for_active_id_is_refused_without_waiting_for_the_journal() {
    let journal = Arc::new(ProbeJournal::default());
    let (bus, seen) = durable_bus(journal);
    let base = SagaContext::now_millis();
    bus.publish_strict(started(&context_at(1_003, "a", base)))
        .unwrap();
    // No pause: the resolver actor may not yet have journaled the first start.
    let err = bus
        .publish_strict(started(&context_at(1_003, "a", base + 5_000)))
        .unwrap_err();
    assert!(
        matches!(&err, SagaBusPublishError::AdmissionRejected { reason, .. }
            if reason.contains("unresolved")),
        "{err:?}"
    );
    std::thread::sleep(Duration::from_millis(150));
    assert_eq!(count(&seen, is_start), 1);
}

#[test]
fn start_admission_scans_history_once_not_per_start() {
    let journal = Arc::new(ProbeJournal::default());
    let (bus, seen) = durable_bus(Arc::clone(&journal));
    let base = SagaContext::now_millis();
    for id in 0..25 {
        bus.publish_strict(started(&context_at(2_000 + id, "a", base)))
            .unwrap();
    }
    // Refusals consult the same index.
    assert!(
        bus.publish_strict(started(&context_at(2_000, "a", base + 1)))
            .is_err()
    );
    assert!(wait_until(Duration::from_secs(1), || count(
        &seen, is_start
    ) == 25));
    assert_eq!(
        journal.scans.load(Ordering::SeqCst),
        1,
        "history is streamed once at attach, never scanned per start"
    );
}

#[test]
fn append_failure_rejects_start_before_any_effect_and_allows_retry() {
    let journal = Arc::new(ProbeJournal::default());
    let (bus, seen) = durable_bus(Arc::clone(&journal));
    let ctx = context_at(1_004, "a", SagaContext::now_millis());
    journal.fail_appends.store(true, Ordering::SeqCst);
    let err = bus.publish_strict(started(&ctx)).unwrap_err();
    assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        count(&seen, is_start),
        0,
        "no fanout without durable intent"
    );
    assert_eq!(count(&seen, is_failed), 0);
    assert!(!journal_has(&journal, |_| true), "nothing was journaled");

    // A failed reservation leaves no phantom ownership behind.
    journal.fail_appends.store(false, Ordering::SeqCst);
    bus.publish_strict(started(&ctx)).unwrap();
    assert!(wait_until(Duration::from_secs(1), || count(
        &seen, is_start
    ) == 1));
    assert_eq!(journal_count(&journal, is_start), 1);
}

#[test]
fn start_published_from_a_subscriber_during_fanout_does_not_deadlock() {
    let journal = Arc::new(ProbeJournal::default());
    let (bus, seen) = durable_bus(journal);
    let inner_bus = bus.clone();
    let base = SagaContext::now_millis();
    bus.subscribe_checked_fn(TYPE, move |event| {
        if let SagaChoreographyEvent::SagaStarted { context, .. } = event
            && context.saga_id() == SagaId(3_001)
        {
            // Reentrant admission while the outer fanout is in progress.
            let _ = inner_bus.publish_strict(started(&context_at(3_002, "a", base)));
        }
        true
    })
    .unwrap();
    let (tx, rx) = mpsc::channel();
    let outer = bus.clone();
    std::thread::spawn(move || {
        let _ = tx.send(outer.publish_strict(started(&context_at(3_001, "a", base))));
    });
    let result = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("reentrant publish must not deadlock admission");
    assert!(result.is_ok());
    assert!(wait_until(Duration::from_secs(1), || count(
        &seen, is_start
    ) == 2));
}

// ------------------------------------------------------------ P2-3 waiters

#[test]
fn refused_start_does_not_resolve_or_affect_the_active_owners_waiter() {
    let journal = Arc::new(ProbeJournal::default());
    let (bus, _seen) = durable_bus(journal);
    let base = SagaContext::now_millis();
    let owner = context_at(1_005, "a", base);
    let rx = waiter(&bus, &owner);
    bus.publish_strict(started(&owner)).unwrap();

    let refused = context_at(1_005, "a", base + 5_000);
    assert!(bus.publish_strict(started(&refused)).is_err());
    assert!(
        rx.recv_timeout(Duration::from_millis(400)).is_err(),
        "owner waiter must stay pending after a refused foreign start"
    );

    // The owner still resolves normally.
    bus.publish_strict(step_completed(&owner, "a", false))
        .unwrap();
    bus.publish_strict(step_completed(&owner, "b", true))
        .unwrap();
    let resolved = rx
        .recv_timeout(Duration::from_secs(2))
        .expect("owner waiter resolves with the owner's terminal")
        .expect("ask completed")
        .expect("terminal reply, not an admission error");
    assert!(matches!(
        resolved.outcome,
        SagaTerminalOutcome::Completed { .. }
    ));
}

// ------------------------------------------------------------ P2-8 fencing

/// Journal with a terminal run, then a fresh bus: the resolver cache starts
/// empty exactly as after eviction, so only the durable fence can protect it.
fn terminal_history(id: u64, t0: u64) -> (Arc<ProbeJournal>, SagaContext) {
    let journal = Arc::new(ProbeJournal::default());
    let ctx = context_at(id, "a", t0);
    journal.inner.append(started(&ctx)).unwrap();
    journal
        .inner
        .append(SagaChoreographyEvent::SagaFailed {
            context: ctx.try_next_step("resolver").expect("valid step"),
            reason: "ordinary".into(),
            failure: None,
        })
        .unwrap();
    (journal, ctx)
}

#[test]
fn non_start_replay_for_terminal_run_is_dropped_after_cache_loss() {
    let (journal, ctx) = terminal_history(4_001, 1_000_000);
    let (bus, seen) = durable_bus(Arc::clone(&journal));
    let before = journal.inner.read_all().unwrap().len();
    // Would make a fresh resolver state emit a contradictory terminal failure.
    bus.publish_strict(SagaChoreographyEvent::StepFailed {
        context: ctx.try_next_step("a").expect("valid step"),
        participant_id: "a".into(),
        error: "late".into(),
        error_code: None,
        requires_compensation: false,
    })
    .unwrap();
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        count(&seen, is_failed),
        0,
        "no contradictory terminal output"
    );
    assert_eq!(count(&seen, is_quarantined), 0);
    assert_eq!(
        journal.inner.read_all().unwrap().len(),
        before,
        "fenced replay is not journaled"
    );
}

#[test]
fn late_compensable_completion_after_terminal_fence_quarantines_and_retains_evidence() {
    let (journal, ctx) = terminal_history(4_002, 1_000_000);
    let (bus, seen) = durable_bus(Arc::clone(&journal));
    bus.publish_strict(step_completed(&ctx, "a", true)).unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || count(&seen, is_quarantined) == 1),
        "late effect evidence escalates to quarantine"
    );
    assert!(wait_until(Duration::from_secs(1), || journal_has(
        &journal,
        is_quarantined
    )));
    assert!(journal_has(&journal, |e| matches!(
        e,
        SagaChoreographyEvent::StepCompleted {
            compensation_available: true,
            ..
        }
    )));
    // The id is now quarantined: reuse is blocked.
    let err = bus
        .publish_strict(started(&context_at(4_002, "a", 9_000_000)))
        .unwrap_err();
    assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
    // Further late evidence is retained without re-escalation.
    bus.publish_strict(step_completed(&ctx, "b", true)).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(count(&seen, is_quarantined), 1);
}

// ------------------------------------------------------------ run-scoped API

#[test]
fn old_terminal_does_not_resolve_later_run_waiter_or_outcome() {
    let journal = Arc::new(ProbeJournal::default());
    let (bus, _seen) = durable_bus(journal);
    let base = SagaContext::now_millis();
    let first = context_at(5_001, "a", base);
    bus.publish_strict(started(&first)).unwrap();
    bus.publish_strict(step_completed(&first, "a", false))
        .unwrap();
    bus.publish_strict(step_completed(&first, "b", true))
        .unwrap();
    assert!(wait_until(Duration::from_secs(2), || {
        matches!(
            bus.take_terminal_outcome_for_run(&first),
            Some(SagaTerminalOutcome::Completed { .. })
        )
    }));
    // Outcome is consumed exactly once.
    assert!(bus.take_terminal_outcome_for_run(&first).is_none());

    let second = context_at(5_001, "a", base + 10_000);
    // Valid later reuse: strictly later run of an ordinarily resolved id.
    let rx = waiter(&bus, &second);
    bus.publish_strict(started(&second)).unwrap();
    assert!(
        bus.take_terminal_outcome_for_run(&second).is_none(),
        "first run's terminal must not leak into the second run"
    );
    // A late replay of the old run's terminal must not resolve the new waiter.
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaFailed {
        context: first.try_next_step("resolver").expect("valid step"),
        reason: "stale".into(),
        failure: None,
    });
    assert!(rx.recv_timeout(Duration::from_millis(400)).is_err());

    bus.publish_strict(step_completed(&second, "a", false))
        .unwrap();
    bus.publish_strict(step_completed(&second, "b", true))
        .unwrap();
    let reply = rx
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        reply.outcome,
        SagaTerminalOutcome::Completed { .. }
    ));
}

#[test]
fn refused_start_rejects_only_its_own_run_waiter() {
    let journal = Arc::new(ProbeJournal::default());
    let (bus, _seen) = durable_bus(journal);
    let base = SagaContext::now_millis();
    let owner = context_at(5_002, "a", base);
    let owner_rx = waiter(&bus, &owner);
    bus.publish_strict(started(&owner)).unwrap();

    let foreign = context_at(5_002, "a", base + 1);
    let foreign_rx = waiter(&bus, &foreign);
    assert!(bus.publish_strict(started(&foreign)).is_err());
    let rejected = foreign_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("the refused run's own waiter observes the refusal")
        .expect("ask completed");
    assert!(rejected.is_err());
    assert!(
        owner_rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "owner waiter untouched"
    );
}

#[test]
fn unreadable_history_fails_attach_so_no_start_can_be_admitted() {
    #[derive(Default)]
    struct Unreadable(InMemoryTerminalResolverJournal);
    impl TerminalResolverJournal for Unreadable {
        fn append(
            &self,
            event: SagaChoreographyEvent,
        ) -> Result<u64, TerminalResolverJournalError> {
            self.0.append(event)
        }
        fn append_batch(
            &self,
            events: &[SagaChoreographyEvent],
        ) -> Result<Vec<u64>, TerminalResolverJournalError> {
            self.0.append_batch(events)
        }
        fn read_all(
            &self,
        ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
            Err(TerminalResolverJournalError::Storage("read down".into()))
        }
        fn visit_unresolved_runs_for_saga_type(
            &self,
            _: &str,
            _: &mut dyn FnMut(
                &TerminalResolverJournalEntry,
            ) -> Result<(), TerminalResolverJournalError>,
        ) -> Result<(), TerminalResolverJournalError> {
            Err(TerminalResolverJournalError::Storage("read down".into()))
        }
        fn max_run_start_millis(&self) -> Result<u64, TerminalResolverJournalError> {
            self.0.max_run_start_millis()
        }
        fn read_saga_for_type_bounded(
            &self,
            saga_type: &str,
            saga_id: SagaId,
            max_entries: usize,
        ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
            self.0
                .read_saga_for_type_bounded(saga_type, saga_id, max_entries)
        }
        fn compact_terminal_detail(
            &self,
            batch_limit: usize,
        ) -> Result<usize, TerminalResolverJournalError> {
            self.0.compact_terminal_detail(batch_limit)
        }
        fn prune_resolved_before(
            &self,
            cutoff_millis: u64,
            batch_limit: usize,
        ) -> Result<usize, TerminalResolverJournalError> {
            self.0.prune_resolved_before(cutoff_millis, batch_limit)
        }
    }
    let (bus, seen) = prepared_bus();
    assert!(
        bus.attach_durable_terminal_resolver_for_contract::<ReviewContract, _>(
            "qa",
            Arc::new(Unreadable::default())
        )
        .is_err()
    );
    // No resolver owns the type, so nothing was indexed or admitted durably.
    assert_eq!(count(&seen, is_start), 0);
}

#[test]
fn a_known_completed_effect_replay_does_not_quarantine_healthy_terminal_history() {
    let journal = Arc::new(ProbeJournal::default());
    let c = context_at(6_001, "a", 1_000_000);
    let completed = step_completed(&c, "b", true);
    journal.inner.append(started(&c)).unwrap();
    journal.inner.append(completed.clone()).unwrap();
    journal
        .inner
        .append(SagaChoreographyEvent::SagaCompleted {
            context: c.try_next_step("resolver").expect("valid step"),
        })
        .unwrap();
    let (bus, seen) = durable_bus(Arc::clone(&journal));
    bus.publish_strict(completed).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        count(&seen, is_quarantined),
        0,
        "known result redelivery is not a new materialised effect"
    );
    assert_eq!(journal.inner.read_all().unwrap().len(), 3);
}

#[test]
fn old_quarantine_and_new_late_effect_fence_an_already_active_successor() {
    for explicit_quarantine in [true, false] {
        let (journal, old) = terminal_history(6_002 + u64::from(explicit_quarantine), 1_000_000);
        let successor = context_at(old.saga_id().get(), "a", 2_000_000);
        journal.inner.append(started(&successor)).unwrap();
        let (bus, seen) = durable_bus(journal);
        let event = if explicit_quarantine {
            SagaChoreographyEvent::SagaQuarantined {
                context: old.try_next_step("a").expect("valid step"),
                reason: "old uncertainty".into(),
                step: "a".into(),
                participant_id: "a".into(),
            }
        } else {
            step_completed(&old, "a", true)
        };
        bus.publish_strict(event).unwrap();
        assert!(
            wait_until(Duration::from_secs(2), || count(&seen, |e| is_quarantined(
                e
            ) && e
                .context()
                .saga_started_at_millis()
                == successor.saga_started_at_millis())
                > 0),
            "old-run uncertainty must fence the active successor, explicit={explicit_quarantine}"
        );
        bus.publish_strict(step_completed(&successor, "b", false))
            .unwrap();
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(
            count(&seen, |e| matches!(
                e,
                SagaChoreographyEvent::SagaCompleted { .. }
            ) && e.context().saga_started_at_millis()
                == successor.saga_started_at_millis()),
            0
        );
    }
}

#[test]
fn legacy_waiter_is_bound_by_type_id_and_start_not_just_start() {
    let (bus, _) = durable_bus(Arc::new(ProbeJournal::default()));
    bus.register_workflow_contract_provider::<OtherContract>()
        .unwrap();
    bus.subscribe_workflow_step_fn(OTHER_TYPE, "a", |_| true)
        .unwrap();
    let other_seen: Seen = Arc::default();
    let other_sink = Arc::clone(&other_seen);
    bus.subscribe_checked_fn(OTHER_TYPE, move |event| {
        other_sink.lock().unwrap().push(event.clone());
        true
    })
    .unwrap();
    bus.attach_durable_terminal_resolver_for_contract::<OtherContract, _>(
        "other-resolver",
        Arc::new(ProbeJournal::default()),
    )
    .unwrap();
    bus.activate_terminal_resolver_recovery_for_contract::<OtherContract>()
        .unwrap();
    let owner = context_at(6_004, "a", SagaContext::now_millis());
    let rx = waiter(&bus, &owner);
    bus.publish_strict(started(&owner)).unwrap();
    let foreign = SagaContext::try_from_parts(
        owner.saga_id(),
        OTHER_TYPE,
        owner.step_name(),
        owner.correlation_id(),
        owner.causation_id(),
        owner.trace_id(),
        owner.step_index(),
        owner.attempt(),
        owner.initiator_peer_id(),
        owner.saga_started_at_millis(),
        owner.event_timestamp_millis(),
    )
    .expect("valid test context");
    bus.publish_strict(started(&foreign)).unwrap();
    bus.publish_strict(step_completed(&foreign, "a", false))
        .unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || {
            count(&other_seen, |e| {
                matches!(e, SagaChoreographyEvent::SagaCompleted { .. })
            }) == 1
        }),
        "other-type resolver must complete the foreign run"
    );
    assert!(
        rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "same timestamp in another saga type must not satisfy the owner"
    );
    bus.publish_strict(step_completed(&owner, "a", false))
        .unwrap();
    bus.publish_strict(step_completed(&owner, "b", false))
        .unwrap();
    assert!(
        rx.recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap()
            .is_ok()
    );
}

#[test]
fn legacy_outcome_cannot_return_the_previous_run_while_successor_is_active() {
    let journal = Arc::new(ProbeJournal::default());
    let (bus, seen) = durable_bus(journal);
    let old = context_at(6_005, "a", 1_000_000);
    bus.publish_strict(started(&old)).unwrap();
    bus.publish_strict(SagaChoreographyEvent::StepFailed {
        context: old.try_next_step("a").expect("valid step"),
        participant_id: "a".into(),
        error_code: None,
        error: "old failure".into(),
        requires_compensation: false,
    })
    .unwrap();
    assert!(wait_until(Duration::from_secs(2), || {
        count(&seen, is_failed) == 1
    }));
    let successor = context_at(old.saga_id().get(), "a", 2_000_000);
    bus.publish_strict(started(&successor)).unwrap();
    assert!(
        bus.take_terminal_outcome_for_run(&successor).is_none(),
        "the current active run has no outcome yet"
    );
    assert!(
        matches!(
            bus.take_terminal_outcome_for_run(&old),
            Some(SagaTerminalOutcome::Failed { .. })
        ),
        "explicit old-run lookup may still retrieve old history"
    );
}

#[test]
fn cached_terminal_outcomes_preserve_first_ordinary_result_and_quarantine_dominance() {
    let (bus, seen) = prepared_bus();
    bus.attach_terminal_resolver_for_contract::<ReviewContract>("qa")
        .unwrap();
    let c = context_at(6_006, "a", SagaContext::now_millis());
    bus.publish_strict(started(&c)).unwrap();
    bus.publish_strict(step_completed(&c, "a", false)).unwrap();
    bus.publish_strict(step_completed(&c, "b", false)).unwrap();
    assert!(wait_until(Duration::from_secs(2), || count(
        &seen,
        |event| { matches!(event, SagaChoreographyEvent::SagaCompleted { .. }) }
    ) == 1));
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaFailed {
        context: c.clone(),
        reason: "contradictory replay".into(),
        failure: None,
    });
    assert!(matches!(
        bus.take_terminal_outcome_for_run(&c),
        Some(SagaTerminalOutcome::Completed { .. })
    ));
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaQuarantined {
        context: c.clone(),
        reason: "late uncertainty".into(),
        step: "a".into(),
        participant_id: "a".into(),
    });
    let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaFailed {
        context: c.clone(),
        reason: "stale ordinary failure".into(),
        failure: None,
    });
    assert!(wait_until(Duration::from_secs(2), || matches!(
        bus.take_terminal_outcome_for_run(&c),
        Some(SagaTerminalOutcome::Quarantined { .. })
    )));
}

#[test]
fn ephemeral_resolver_also_serializes_concurrent_live_admission() {
    let (bus, seen) = prepared_bus();
    bus.attach_terminal_resolver_for_contract::<ReviewContract>("ephemeral")
        .unwrap();
    let c = context_at(6_007, "a", SagaContext::now_millis());
    let barrier = Arc::new(Barrier::new(6));
    let threads: Vec<_> = (0..6)
        .map(|_| {
            let (bus, c, barrier) = (bus.clone(), c.clone(), Arc::clone(&barrier));
            std::thread::spawn(move || {
                barrier.wait();
                bus.publish_strict(started(&c)).is_ok()
            })
        })
        .collect();
    let admitted = threads
        .into_iter()
        .map(|h| h.join().unwrap())
        .filter(|ok| *ok)
        .count();
    assert_eq!(admitted, 1);
    assert_eq!(count(&seen, is_start), 1);
}

#[test]
fn invalid_start_settles_both_preregistered_waiters_without_diagnostic_delivery() {
    for invalid in [
        "no resolver",
        "no contract",
        "wrong first step",
        "missing role",
    ] {
        let bus = SagaChoreographyBus::new();
        if invalid != "no contract" {
            bus.register_workflow_contract_provider::<ReviewContract>()
                .unwrap();
        }
        if invalid != "no resolver" {
            bus.attach_terminal_resolver_for_contract::<ReviewContract>("qa")
                .unwrap();
        }
        if invalid != "missing role" {
            for step in ["a", "b"] {
                bus.subscribe_workflow_step_fn(TYPE, step, |_| true)
                    .unwrap();
            }
        }
        // No diagnostic subscriber is capable of delivering a reply.
        bus.subscribe_checked_fn(TYPE, |_| false).unwrap();
        let ctx = context_at(
            9_100,
            if invalid == "wrong first step" {
                "b"
            } else {
                "a"
            },
            SagaContext::now_millis(),
        );
        let run = waiter(&bus, &ctx);
        assert!(bus.publish_strict(started(&ctx)).is_err(), "{invalid}");
        assert!(
            run.recv_timeout(Duration::from_secs(1))
                .unwrap()
                .unwrap()
                .is_err(),
            "{invalid}"
        );
        assert!(
            !bus.cancel_terminal_reply_for_run(&ctx),
            "settled run waiter removed"
        );
    }
}

#[test]
fn waiter_ttl_expires_and_cancel_releases_both_registration_kinds() {
    let bus = SagaChoreographyBus::with_config(
        SagaBusConfig::default().with_waiter_ttl(Duration::from_millis(100)),
    );
    let ctx = context_at(9_101, "a", SagaContext::now_millis());
    let run = waiter(&bus, &ctx);
    // Expiry replies with Err(SagaReplyError::Expired); it does not fabricate a saga failure.
    assert!(matches!(
        run.recv_timeout(Duration::from_secs(2)).unwrap(),
        Ok(Err(SagaReplyError::Expired))
    ));
    assert!(!bus.cancel_terminal_reply_for_run(&ctx));
    assert!(bus.take_terminal_outcome_for_run(&ctx).is_none());

    // Expired registrations leave neither duplicate handles nor stale outcomes.
    let run = waiter(&bus, &ctx);
    assert!(bus.cancel_terminal_reply_for_run(&ctx));
    assert!(run.recv_timeout(Duration::from_secs(1)).unwrap().is_err());
    assert!(!bus.cancel_terminal_reply_for_run(&ctx));
}

#[test]
fn ephemeral_bus_fifo_evicts_ordinary_runs_but_pins_active_and_quarantined() {
    const CHILD: &str = "W3A_FIFO_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // Environment-based admission limits are isolated from parallel tests.
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "qa_review_bus::ephemeral_bus_fifo_evicts_ordinary_runs_but_pins_active_and_quarantined",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("SAGA_ADMISSION_CAPACITY", "4")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let (bus, seen) = prepared_bus();
    bus.attach_terminal_resolver_for_contract::<ReviewContract>("qa")
        .unwrap();
    let base = SagaContext::now_millis();
    let contexts: Vec<_> = (0..5).map(|id| context_at(9_200 + id, "a", base)).collect();
    let [active, quarantined, completed, failed, fresh] = contexts.as_slice() else {
        unreachable!()
    };
    for ctx in [active, quarantined, completed, failed] {
        bus.publish_strict(started(ctx)).unwrap();
    }
    bus.publish_strict(SagaChoreographyEvent::SagaQuarantined {
        context: quarantined.clone(),
        reason: "pinned".into(),
        step: "a".into(),
        participant_id: "a".into(),
    })
    .unwrap();
    bus.publish_strict(step_completed(completed, "a", false))
        .unwrap();
    bus.publish_strict(step_completed(completed, "b", false))
        .unwrap();
    assert!(wait_until(Duration::from_secs(2), || matches!(
        bus.publish_strict(started(completed)),
        Err(ref err) if err.to_string().contains("terminal saga run replay")
    )));
    bus.publish_strict(SagaChoreographyEvent::StepFailed {
        context: failed.try_next_step("a").expect("valid step"),
        participant_id: "a".into(),
        error_code: None,
        error: "ordinary".into(),
        requires_compensation: false,
    })
    .unwrap();
    assert!(wait_until(Duration::from_secs(2), || matches!(
        bus.publish_strict(started(failed)),
        Err(ref err) if err.to_string().contains("terminal saga run replay")
    )));
    assert!(bus.publish_strict(started(fresh)).is_ok());
    // The newer ordinary failure remains; only the oldest completion was evicted.
    assert!(bus.publish_strict(started(failed)).is_err());
    assert!(bus.publish_strict(started(completed)).is_ok());
    // Re-admitting that evicted run consumes the slot of the ordinary failure.
    assert!(
        bus.publish_strict(started(failed)).is_err(),
        "all slots are now protected"
    );
    for ctx in [active, quarantined] {
        assert!(bus.publish_strict(started(ctx)).is_err());
        let successor = context_at(
            ctx.saga_id().get(),
            ctx.step_name(),
            ctx.saga_started_at_millis() + 1,
        );
        assert!(bus.publish_strict(started(&successor)).is_err());
    }
    assert_eq!(
        count(&seen, |event| is_start(event)
            && event.context().saga_id() == completed.saga_id()),
        2
    );
    assert_eq!(
        count(&seen, |event| is_start(event)
            && event.context().saga_id() == failed.saga_id()),
        1
    );
}

fn record_closed_journal(journal: &impl TerminalResolverJournal, ctx: &SagaContext) {
    journal.append(started(ctx)).unwrap();
    journal
        .append(SagaChoreographyEvent::SagaCompleted {
            context: ctx.clone(),
        })
        .unwrap();
}

fn record_closed_store(store: &impl ParticipantStore, ctx: &SagaContext) {
    assert_eq!(
        store
            .admit_and_record_intent(ctx, "start", "SagaStarted")
            .unwrap(),
        StoreAdmission::Admitted
    );
    store
        .append_for_run(
            ctx,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: ctx.saga_type().into(),
                saga_started_at_millis: ctx.saga_started_at_millis(),
                outcome: ParticipantTerminalKind::Completed,
                reason: "done".into(),
                recorded_at_millis: SagaContext::now_millis(),
            },
        )
        .unwrap();
}

fn assert_fresh_journal_run(journal: impl TerminalResolverJournal, old: u64) {
    let (bus, _) = durable_bus(Arc::new(journal));
    let token = SagaContext::next_run_start_millis();
    assert!(
        token > old,
        "new token {token} must exceed retained token {old}"
    );
    bus.publish_strict(started(&context_at(77, "a", token)))
        .unwrap();
}

fn assert_fresh_store_run(store: impl ParticipantStore, old: u64) {
    let support = SagaParticipantSupport::new(store);
    let token = SagaContext::next_run_start_millis();
    assert!(
        token > old,
        "new token {token} must exceed retained token {old}"
    );
    assert_eq!(
        support
            .store()
            .admit_and_record_intent(&context_at(77, "a", token), "start", "SagaStarted")
            .unwrap(),
        StoreAdmission::Admitted
    );
}

#[test]
fn closed_memory_history_seeds_run_allocator() {
    const CHILD: &str = "PR57_MEMORY_HIGH_WATER";
    if let Ok(kind) = std::env::var(CHILD) {
        // Simulate retained logical tokens ahead of this process's allocator.
        let old = SagaContext::now_millis() + 60_000;
        let ctx = context_at(77, "a", old);
        match kind.as_str() {
            "memory" => {
                let journal = InMemoryTerminalResolverJournal::default();
                record_closed_journal(&journal, &ctx);
                assert_fresh_journal_run(journal, old);
            }
            "participant" => {
                let store = InMemoryParticipantStore::new();
                record_closed_store(&store, &ctx);
                assert_fresh_store_run(store, old);
            }
            "memory-evicted" => {
                let journal = InMemoryTerminalResolverJournal::with_capacity(0, 2);
                record_closed_journal(&journal, &ctx);
                assert!(journal.read_all().unwrap().is_empty());
                assert_fresh_journal_run(journal, old);
            }
            "participant-evicted" => {
                let store = InMemoryParticipantStore::with_capacity(0, 2);
                record_closed_store(&store, &ctx);
                assert!(
                    store
                        .read_for_saga_type(ctx.saga_type(), ctx.saga_id())
                        .unwrap()
                        .is_empty()
                );
                assert_fresh_store_run(store, old);
            }
            "participant-deleted" => {
                let store = InMemoryParticipantStore::new();
                record_closed_store(&store, &ctx);
                store
                    .prune_for_saga_type(ctx.saga_type(), ctx.saga_id())
                    .unwrap();
                assert_fresh_store_run(store, old);
            }
            "memory-pruned" => {
                let journal = InMemoryTerminalResolverJournal::default();
                record_closed_journal(&journal, &ctx);
                journal.compact_terminal_detail(256).unwrap();
                journal.prune_resolved_before(u64::MAX, 256).unwrap();
                assert!(journal.read_all().unwrap().is_empty());
                assert_fresh_journal_run(journal, old);
            }
            "participant-pruned" => {
                let store = InMemoryParticipantStore::new();
                record_closed_store(&store, &ctx);
                store.compact_terminal_detail(256).unwrap();
                store.prune_resolved_before(u64::MAX, 256).unwrap();
                assert!(
                    store
                        .read_for_saga_type(ctx.saga_type(), ctx.saga_id())
                        .unwrap()
                        .is_empty()
                );
                assert_fresh_store_run(store, old);
            }
            _ => unreachable!(),
        }
        return;
    }
    let mut failures = Vec::new();
    for kind in [
        "memory",
        "participant",
        "memory-pruned",
        "participant-pruned",
        "memory-evicted",
        "participant-evicted",
        "participant-deleted",
    ] {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "qa_review_bus::closed_memory_history_seeds_run_allocator",
                "--nocapture",
            ])
            .env(CHILD, kind)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        if !output.status.success() || !stdout.contains("1 passed") {
            failures.push(format!(
                "{kind}: {stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_restart_seeds_allocator_from_closed_and_pruned_history() {
    const CHILD: &str = "PR57_LMDB_HIGH_WATER";
    if let Ok(phase) = std::env::var(CHILD) {
        let root = std::path::PathBuf::from(std::env::var_os("PR57_LMDB_DIR").unwrap());
        let kind = std::env::var("PR57_LMDB_KIND").unwrap();
        let participant = kind.starts_with("participant");
        let compact = kind.ends_with("compact");
        let prune = kind.ends_with("prune");
        if phase == "write" {
            for _ in 0..5_000 {
                SagaContext::next_run_start_millis();
            }
            let old = SagaContext::next_run_start_millis();
            assert!(SagaContext::now_millis() < old);
            let ctx = context_at(77, "a", old);
            if participant {
                let store = LmdbParticipantStore::open(&root, "a").unwrap();
                record_closed_store(&store, &ctx);
                if compact || prune {
                    store.compact_terminal_detail(256).unwrap();
                }
                if prune {
                    store.prune_resolved_before(u64::MAX, 256).unwrap();
                }
            } else {
                let journal = LmdbTerminalResolverJournal::open(&root, TYPE).unwrap();
                record_closed_journal(&journal, &ctx);
                if compact || prune {
                    journal.compact_terminal_detail(256).unwrap();
                }
                if prune {
                    journal.prune_resolved_before(u64::MAX, 256).unwrap();
                }
            }
            std::fs::write(root.join("token"), old.to_string()).unwrap();
        } else {
            let old = std::fs::read_to_string(root.join("token"))
                .unwrap()
                .parse::<u64>()
                .unwrap();
            assert!(
                SagaContext::now_millis() < old,
                "restart must precede wall-clock catchup"
            );
            if participant {
                assert_fresh_store_run(LmdbParticipantStore::open(&root, "a").unwrap(), old);
            } else {
                assert_fresh_journal_run(
                    LmdbTerminalResolverJournal::open(&root, TYPE).unwrap(),
                    old,
                );
            }
        }
        return;
    }
    let mut failures = Vec::new();
    for kind in [
        "resolver",
        "resolver-compact",
        "resolver-prune",
        "participant",
        "participant-compact",
        "participant-prune",
    ] {
        let dir = tempfile::tempdir().unwrap();
        for phase in ["write", "read"] {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "qa_review_bus::lmdb_restart_seeds_allocator_from_closed_and_pruned_history",
                    "--nocapture",
                ])
                .env(CHILD, phase)
                .env("PR57_LMDB_DIR", dir.path())
                .env("PR57_LMDB_KIND", kind)
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            if !output.status.success() || !stdout.contains("1 passed") {
                failures.push(format!(
                    "{kind}/{phase}: {stdout}\n{}",
                    String::from_utf8_lossy(&output.stderr)
                ));
                break;
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
