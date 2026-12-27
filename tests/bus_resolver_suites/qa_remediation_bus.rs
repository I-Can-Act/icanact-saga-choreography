//! Safety regressions for bus admission, recovery activation, and delivery
//! failure handling. These assert the *safe* behavior.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use icanact_core::local_sync::{self, SyncActor};
use icanact_saga_choreography::resolver::{
    TerminalResolverJournalEntry, TerminalResolverJournalError,
};
use icanact_saga_choreography::*;

define_saga_workflow_contract! {
    struct BusContract {
        saga_type: "qa",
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

struct Accepter {
    saga: SagaParticipantSupport<InMemoryParticipantStore>,
}

impl HasSagaParticipantSupport for Accepter {
    type Store = InMemoryParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<InMemoryParticipantStore> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<InMemoryParticipantStore> {
        &mut self.saga
    }
}

impl SagaParticipant for Accepter {
    fn step_name(&self) -> &str {
        "a"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["qa"]
    }
    fn execute_step(&mut self, _: &SagaContext, _: &[u8]) -> Result<StepOutput, StepError> {
        Ok(StepOutput::Completed {
            output: vec![1],
            compensation_data: vec![42],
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

fn context_at(id: u64, step: &str, started_at: u64) -> SagaContext {
    SagaContext::try_from_parts(
        SagaId(id),
        "qa",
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

fn context(id: u64, step: &str) -> SagaContext {
    context_at(id, step, SagaContext::now_millis())
}

fn started(ctx: &SagaContext) -> SagaChoreographyEvent {
    SagaChoreographyEvent::SagaStarted {
        context: ctx.clone(),
        payload: vec![9],
    }
}

fn completed(ctx: &SagaContext, step: &str) -> SagaChoreographyEvent {
    SagaChoreographyEvent::step_completed(
        ctx.try_next_step(step).expect("valid step"),
        vec![1],
        vec![9],
        true,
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

/// Bus with live step roles and a capturing observer. The resolver is attached by the caller.
fn prepared_bus() -> (SagaChoreographyBus, Seen) {
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<BusContract>()
        .unwrap();
    bus.subscribe_workflow_step_fn("qa", "a", |_| true).unwrap();
    bus.subscribe_workflow_step_fn("qa", "b", |_| true).unwrap();
    let seen: Seen = Arc::default();
    let sink = Arc::clone(&seen);
    bus.subscribe_checked_fn("qa", move |event| {
        sink.lock().unwrap().push(event.clone());
        true
    })
    .unwrap();
    for _ in 0..2 {
        bus.subscribe_checked_fn("qa", |_| true).unwrap();
    }
    (bus, seen)
}

fn count(seen: &Seen, pred: impl Fn(&SagaChoreographyEvent) -> bool) -> usize {
    seen.lock().unwrap().iter().filter(|e| pred(e)).count()
}

fn is_start(e: &SagaChoreographyEvent) -> bool {
    matches!(e, SagaChoreographyEvent::SagaStarted { .. })
}

fn durable_bus(journal: Arc<InMemoryTerminalResolverJournal>) -> (SagaChoreographyBus, Seen) {
    let (bus, seen) = prepared_bus();
    bus.attach_durable_terminal_resolver_for_contract::<BusContract, _>("qa", journal)
        .unwrap();
    (bus, seen)
}

// ---------------------------------------------------------------- B8

#[test]
fn recovered_deadline_is_held_until_activation_then_delivered_once() {
    let mut p = Accepter {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
    };
    let ctx = context(121, "a");
    let accepted = p
        .accept_step(
            ctx.clone(),
            "a".into(),
            StepExecutionId::new("recovered-external-effect"),
            AcceptedStepPolicy::try_new(
                Duration::from_secs(1),
                Duration::from_secs(1),
                AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: true,
                },
            )
            .expect("valid policy"),
            vec![9],
            vec![42],
            SagaContext::now_millis(),
        )
        .unwrap()
        .step_accepted_event();
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    journal.append(started(&ctx)).unwrap();
    journal.append(accepted).unwrap();

    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<BusContract>()
        .unwrap();
    for step in ["a", "b"] {
        bus.subscribe_workflow_step_fn("qa", step, |_| true)
            .unwrap();
    }
    let (tx, rx) = mpsc::channel();
    bus.subscribe_checked_fn("qa", move |event| {
        if matches!(event, SagaChoreographyEvent::CompensationRequested { .. }) {
            tx.send(event.clone()).unwrap();
        }
        true
    })
    .unwrap();
    bus.attach_durable_terminal_resolver_for_contract::<BusContract, _>("qa", Arc::clone(&journal))
        .unwrap();

    // Deadline (1s) expires well inside this window; nothing may be published.
    assert!(
        rx.recv_timeout(Duration::from_millis(2_500)).is_err(),
        "recovered rollback published before binding/activation"
    );

    bus.activate_terminal_resolver_recovery_for_contract::<BusContract>()
        .unwrap();
    let request = rx
        .recv_timeout(Duration::from_secs(2))
        .unwrap_or_else(|error| {
            panic!(
                "retained obligation missing: {error:?}; rows={:?}",
                journal.read_all().unwrap()
            )
        });
    assert!(matches!(
        request,
        SagaChoreographyEvent::CompensationRequested { steps_to_compensate, .. }
            if steps_to_compensate == vec![Box::<str>::from("a")]
    ));
    assert!(
        rx.recv_timeout(Duration::from_millis(600)).is_err(),
        "obligation must be delivered exactly once"
    );
}

#[test]
fn new_start_is_not_admitted_before_recovery_activation() {
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    let (bus, seen) = durable_bus(journal);
    let ctx = context(201, "a");
    let err = bus.publish_strict(started(&ctx)).unwrap_err();
    assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
    assert_eq!(count(&seen, is_start), 0, "start must not fan out");

    bus.activate_terminal_resolver_recovery_for_contract::<BusContract>()
        .unwrap();
    bus.publish_strict(started(&ctx)).unwrap();
    assert!(wait_until(Duration::from_secs(1), || count(
        &seen, is_start
    ) == 1));
}

// ---------------------------------------------------------------- B3 bus side

#[test]
fn terminal_run_replay_is_rejected_before_fanout_across_bus_restart() {
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    let t0 = 1_000_000;
    let ctx = context_at(301, "a", t0);
    journal.append(started(&ctx)).unwrap();
    journal
        .append(SagaChoreographyEvent::SagaCompleted {
            context: ctx.try_next_step("terminal").expect("valid step"),
        })
        .unwrap();

    let (bus, seen) = durable_bus(journal);
    bus.activate_terminal_resolver_recovery_for_contract::<BusContract>()
        .unwrap();

    // Same run identity: rejected, no participant ever sees it.
    let err = bus.publish_strict(started(&ctx)).unwrap_err();
    assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
    assert_eq!(count(&seen, is_start), 0);
    // An older run is equally dead.
    let older = context_at(301, "a", t0 - 1);
    assert!(bus.publish_strict(started(&older)).is_err());
    assert_eq!(count(&seen, is_start), 0);

    // A strictly later run of the ordinarily resolved id is admitted.
    let later = context_at(301, "a", t0 + 5_000);
    bus.publish_strict(started(&later)).unwrap();
    assert!(wait_until(Duration::from_secs(1), || count(
        &seen, is_start
    ) == 1));
}

#[test]
fn unresolved_quarantine_blocks_reuse_of_the_saga_id() {
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    let t0 = 1_000_000;
    let ctx = context_at(302, "a", t0);
    journal.append(started(&ctx)).unwrap();
    journal
        .append(SagaChoreographyEvent::SagaQuarantined {
            context: ctx.try_next_step("terminal").expect("valid step"),
            reason: "operator review".into(),
            step: "a".into(),
            participant_id: "a".into(),
        })
        .unwrap();
    let (bus, seen) = durable_bus(journal);
    bus.activate_terminal_resolver_recovery_for_contract::<BusContract>()
        .unwrap();
    let later = context_at(302, "a", t0 + 5_000);
    let err = bus.publish_strict(started(&later)).unwrap_err();
    assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
    assert_eq!(count(&seen, is_start), 0);
    // Unrelated ids are unaffected.
    bus.publish_strict(started(&context(303, "a"))).unwrap();
}

struct ReadFailJournal {
    inner: InMemoryTerminalResolverJournal,
    fail_reads: AtomicBool,
}

impl TerminalResolverJournal for ReadFailJournal {
    fn append(&self, event: SagaChoreographyEvent) -> Result<u64, TerminalResolverJournalError> {
        self.inner.append(event)
    }
    fn append_batch(
        &self,
        events: &[SagaChoreographyEvent],
    ) -> Result<Vec<u64>, TerminalResolverJournalError> {
        self.inner.append_batch(events)
    }
    fn read_all(&self) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        self.inner.read_all()
    }
    fn max_run_start_millis(&self) -> Result<u64, TerminalResolverJournalError> {
        self.inner.max_run_start_millis()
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
        if self.fail_reads.load(Ordering::SeqCst) {
            return Err(TerminalResolverJournalError::Storage("read down".into()));
        }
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

#[test]
fn journal_read_failure_blocks_resolver_attachment_before_admission() {
    let journal = Arc::new(ReadFailJournal {
        inner: InMemoryTerminalResolverJournal::default(),
        fail_reads: AtomicBool::new(true),
    });
    let (bus, seen) = prepared_bus();
    // History is indexed once at attachment, not re-read for every start.
    assert!(
        bus.attach_durable_terminal_resolver_for_contract::<BusContract, _>("qa", journal.clone())
            .is_err()
    );
    assert_eq!(count(&seen, is_start), 0);
    journal.fail_reads.store(false, Ordering::SeqCst);
    bus.attach_durable_terminal_resolver_for_contract::<BusContract, _>("qa", journal.clone())
        .unwrap();
    bus.activate_terminal_resolver_recovery_for_contract::<BusContract>()
        .unwrap();
    bus.publish_strict(started(&context(401, "a"))).unwrap();
}

// ---------------------------------------------------------------- B6 (real actor)

/// Participant actor whose first saga event parks it, so a capacity-1 bound
/// channel fills and further forwards fail.
struct ParkedActor {
    release: Arc<Mutex<mpsc::Receiver<()>>>,
    handled: Arc<AtomicUsize>,
}

#[derive(Clone, Debug)]
struct NoTell;
impl icanact_core::TellAskTell for NoTell {}

impl SyncActor for ParkedActor {
    type Contract = local_sync::contract::TellOnly;
    type Tell = NoTell;
    type Ask = ();
    type Reply = ();
    type Channel = SagaParticipantChannel<()>;
    type PubSub = ();
    type Broadcast = ();
    fn handle_tell(&mut self, _: NoTell) {}
    fn handle_channel(&mut self, _: local_sync::ChannelId, _: Self::Channel) {
        self.handled.fetch_add(1, Ordering::SeqCst);
        let _ = self.release.lock().unwrap().recv();
    }
}

static PARKED_POOL_LOCK: Mutex<()> = Mutex::new(());

struct Parked {
    // Drop `release` before `bus` so disconnecting the channel unblocks every
    // queued `ParkedActor::handle_channel` call on the shared sync worker pool
    // before `BusInner::drop` waits for `TerminalResolverActor` shutdown.
    // Hold `_pool_guard` until last so concurrent tests never park two shared
    // `local_sync` worker threads simultaneously.
    release: mpsc::Sender<()>,
    bus: SagaChoreographyBus,
    seen: Seen,
    journal: Arc<InMemoryTerminalResolverJournal>,
    _handle: local_sync::ActorHandle,
    _pool_guard: std::sync::MutexGuard<'static, ()>,
}

fn parked_bus_with_setup(saga_id: u64, complete_a_first: bool) -> (Parked, SagaContext) {
    let pool_guard = PARKED_POOL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<BusContract>()
        .unwrap();
    bus.subscribe_workflow_step_fn("qa", "b", |_| true).unwrap();
    let seen: Seen = Arc::default();
    let sink = Arc::clone(&seen);
    bus.subscribe_checked_fn("qa", move |event| {
        sink.lock().unwrap().push(event.clone());
        true
    })
    .unwrap();
    bus.attach_durable_terminal_resolver_for_contract::<BusContract, _>("qa", Arc::clone(&journal))
        .unwrap();
    bus.activate_terminal_resolver_recovery_for_contract::<BusContract>()
        .unwrap();
    let (release, rx) = mpsc::channel();
    let handled = Arc::new(AtomicUsize::new(0));
    let (actor_ref, handle) = local_sync::spawn(ParkedActor {
        release: Arc::new(Mutex::new(rx)),
        handled: Arc::clone(&handled),
    });
    let sender = Arc::new(Mutex::new(actor_ref.add_channel("saga", 1).unwrap()));
    let forward = Arc::clone(&sender);
    bus.subscribe_workflow_step_fn("qa", "a", move |event| {
        forward
            .lock()
            .unwrap()
            .try_send(SagaParticipantChannel::Saga(event.clone()))
            .is_ok()
    })
    .unwrap();
    let ctx = context(saga_id, "a");
    bus.publish_strict(started(&ctx)).unwrap();
    // Actor parks on the start; the next event fills the single slot.
    assert!(wait_until(Duration::from_secs(1), || handled
        .load(Ordering::SeqCst)
        == 1));
    if complete_a_first {
        bus.publish_strict(completed(&ctx, "a")).unwrap();
        assert!(wait_until(Duration::from_secs(1), || journal
            .read_all()
            .unwrap()
            .iter()
            .any(|entry| matches!(
                entry.event,
                SagaChoreographyEvent::StepCompleted { .. }
            ))));
    }
    // Fill the actor channel directly: even non-strict bus publication now
    // quarantines a failed required-role receipt, so it cannot be used to
    // prepare saturation before the event under test.
    let mut saturated = false;
    for _ in 0..4_096 {
        if sender
            .lock()
            .unwrap()
            .try_send(SagaParticipantChannel::Saga(
                SagaChoreographyEvent::StepStarted {
                    context: ctx.try_next_step("a").expect("valid step"),
                },
            ))
            .is_err()
        {
            saturated = true;
            break;
        }
    }
    assert!(saturated, "actor channel never saturated");
    (
        Parked {
            release,
            bus,
            seen,
            journal,
            _handle: handle,
            _pool_guard: pool_guard,
        },
        ctx,
    )
}

fn parked_bus(saga_id: u64) -> (Parked, SagaContext) {
    parked_bus_with_setup(saga_id, false)
}

fn no_plain_failure(seen: &Seen) {
    assert_eq!(
        count(seen, |e| matches!(
            e,
            SagaChoreographyEvent::SagaFailed { .. }
        )),
        0,
        "delivery failure must not manufacture ordinary SagaFailed over effects"
    );
}

#[test]
fn actor_forward_failure_after_effect_quarantines_instead_of_failing() {
    let (p, ctx) = parked_bus(501);
    let err = p
        .bus
        .publish_strict(completed(&ctx, "a"))
        .expect_err("caller must not see success");
    assert!(
        matches!(
            err,
            SagaBusPublishError::PartialDelivery { .. }
                | SagaBusPublishError::RequiredPathDeliveryShortfall { .. }
        ),
        "{err:?}"
    );
    assert!(
        wait_until(Duration::from_secs(1), || count(&p.seen, |e| {
            matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })
        }) == 1),
        "seen={:?}",
        p.seen.lock().unwrap()
    );
    no_plain_failure(&p.seen);
    let outcome = p.bus.take_terminal_outcome_for_run(&ctx);
    assert!(
        matches!(outcome, Some(SagaTerminalOutcome::Quarantined { .. })),
        "{outcome:?}"
    );
    // Durable evidence retained in the resolver journal.
    assert!(wait_until(Duration::from_secs(1), || {
        p.journal
            .read_all()
            .unwrap()
            .iter()
            .any(|entry| matches!(entry.event, SagaChoreographyEvent::SagaQuarantined { .. }))
    }));
    let _ = p.release.send(());
}

#[test]
fn partially_delivered_compensation_retains_reconciliation_evidence() {
    let (p, ctx) = parked_bus_with_setup(502, true);
    // External CompensationRequested is rejected while the resolver is activated (PB-08).
    let external_err = p
        .bus
        .publish_strict(SagaChoreographyEvent::CompensationRequested {
            context: ctx.try_next_step("resolver").expect("valid step"),
            failed_step: "a".into(),
            reason: "rollback".into(),
            failure: SagaFailureDetails::new(
                "a",
                "a",
                None,
                "forward failed",
                ctx.saga_started_at_millis(),
            ),
            steps_to_compensate: vec!["a".into()],
        })
        .expect_err("external CompensationRequested must be rejected");
    assert!(
        matches!(external_err, SagaBusPublishError::AdmissionRejected { .. }),
        "{external_err:?}"
    );
    // Trigger compensation legitimately via an authorized StepFailed from step "b";
    // the resolver emits CompensationRequested targeting saturated step "a".
    p.bus
        .publish_strict(SagaChoreographyEvent::StepFailed {
            context: ctx.try_next_step("b").expect("valid step"),
            participant_id: "b".into(),
            error_code: None,
            error: "downstream failed".into(),
            requires_compensation: true,
        })
        .expect("resolver-owned StepFailed should be accepted");
    assert!(wait_until(Duration::from_secs(1), || p
        .journal
        .read_all()
        .unwrap()
        .iter()
        .any(|entry| matches!(
            &entry.event,
            SagaChoreographyEvent::SagaQuarantined { reason, .. }
                if reason.contains("compensation_requested")
        ))));
    no_plain_failure(&p.seen);
    let _ = p.release.send(());
}

#[test]
fn ingress_driven_recovery_output_is_held_until_activation_too() {
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    let ctx = context(601, "a");
    journal.append(started(&ctx)).unwrap();
    let (bus, seen) = durable_bus(Arc::clone(&journal));
    let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
    support.attach_bus(bus.clone()).unwrap();
    // A later FIFO marker proves the resolver has finished handling completion.
    durability::publish_recovered_participant_events(
        &mut support,
        &bus,
        vec![
            completed(&ctx, "a"),
            completed(&ctx, "b"),
            SagaChoreographyEvent::StepStarted {
                context: ctx.try_next_step("b").expect("valid step"),
            },
        ],
    )
    .unwrap();
    assert!(wait_until(Duration::from_secs(1), || journal
        .read_all()
        .unwrap()
        .iter()
        .any(|entry| matches!(
            entry.event,
            SagaChoreographyEvent::StepStarted { .. }
        ))));
    assert_eq!(
        count(&seen, |e| matches!(
            e,
            SagaChoreographyEvent::SagaCompleted { .. }
        )),
        0,
        "ingress-driven recovery output was published before activation"
    );
    bus.activate_terminal_resolver_recovery("qa").unwrap();
    assert!(wait_until(Duration::from_secs(1), || count(
        &seen,
        |e| matches!(e, SagaChoreographyEvent::SagaCompleted { .. })
    ) == 1));
}

#[test]
fn durable_restore_replays_historical_completion_before_evaluating_timeouts_once() {
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    let past = SagaContext::now_millis().saturating_sub(120_000);
    for (id, timeout_outcome) in [
        (
            9_301,
            AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: true,
            },
        ),
        (9_302, AcceptedStepTimeoutOutcome::QuarantineSaga),
    ] {
        let ctx = context_at(id, "a", past);
        journal.append(started(&ctx)).unwrap();
        let mut participant = Accepter {
            saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        };
        let mut accepted = participant
            .accept_step(
                ctx.clone(),
                "a".into(),
                StepExecutionId::new(format!("historical-{id}")),
                AcceptedStepPolicy::try_new(
                    Duration::from_millis(10),
                    Duration::from_millis(20),
                    timeout_outcome,
                )
                .expect("valid policy"),
                vec![9],
                vec![42],
                SagaContext::now_millis(),
            )
            .unwrap()
            .step_accepted_event();
        if let SagaChoreographyEvent::StepAccepted {
            context,
            deadline_at_millis,
            hard_deadline_at_millis,
            ..
        } = &mut accepted
        {
            *context = context.clone().with_event_timestamp_millis(past + 1);
            *deadline_at_millis = past + 10;
            *hard_deadline_at_millis = past + 20;
        }
        journal.append(accepted).unwrap();
        let later = ctx.clone().with_event_timestamp_millis(past + 100);
        journal
            .append(SagaChoreographyEvent::StepStarted {
                context: later.try_next_step("b").expect("valid step"),
            })
            .unwrap();
        journal.append(completed(&later, "a")).unwrap();
        journal.append(completed(&later, "b")).unwrap();
    }
    let control = context_at(9_303, "a", past);
    journal.append(started(&control)).unwrap();
    let (bus, seen) = durable_bus(Arc::clone(&journal));
    assert_eq!(count(&seen, |_| true), 0, "recovery outputs stay held");
    bus.activate_terminal_resolver_recovery_for_contract::<BusContract>()
        .unwrap();
    assert!(wait_until(Duration::from_secs(2), || count(
        &seen,
        |event| event.terminal_outcome().is_some()
    ) == 3));
    std::thread::sleep(Duration::from_millis(200));
    for id in [9_301, 9_302] {
        assert_eq!(
            count(&seen, |event| event.context().saga_id() == SagaId::new(id)
                && matches!(
                    event,
                    SagaChoreographyEvent::SagaCompleted { .. }
                )),
            1
        );
        assert_eq!(
            count(&seen, |event| event.context().saga_id() == SagaId::new(id)
                && matches!(
                    event,
                    SagaChoreographyEvent::StepFailed { .. }
                        | SagaChoreographyEvent::CompensationRequested { .. }
                        | SagaChoreographyEvent::SagaQuarantined { .. }
                )),
            0
        );
    }
    assert_eq!(
        count(
            &seen,
            |event| matches!(event, SagaChoreographyEvent::SagaFailed { context, reason, .. }
        if context.saga_id() == control.saga_id() && reason.contains("overall_timeout"))
        ),
        1
    );
}
