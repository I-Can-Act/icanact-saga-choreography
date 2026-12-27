//! Recovery, run reuse and failure ordering with durable participant and resolver stores.
use super::*;
use icanact_saga_choreography::durability::{
    publish_recovered_participant_events as replay,
    recover_participant_startup_for_saga_type as recover,
};
use icanact_saga_choreography::storage::{
    ParticipantEvent, ParticipantForwardOutcome, ParticipantTerminalKind,
};

fn seed_stop(store: &LmdbParticipantStore, c: &SagaContext) {
    store
        .append_for_run(
            c,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: SAGA_TYPE.into(),
                saga_started_at_millis: c.saga_started_at_millis(),
                outcome: ParticipantTerminalKind::Quarantined,
                reason: "uncertain external effect".into(),
                recorded_at_millis: c.event_timestamp_millis(),
            },
        )
        .unwrap();
}

fn seed_result(store: &LmdbParticipantStore, c: &SagaContext) {
    store
        .append_for_run(
            c,
            ParticipantEvent::ParticipantForwardOutcomeRecorded {
                outcome: ParticipantForwardOutcome {
                    context: c.clone(),
                    output: vec![1],
                    saga_input: vec![42],
                    compensation_data: vec![2],
                    effect: None,
                    receipt: None,
                    recorded_at_millis: c.event_timestamp_millis(),
                },
            },
        )
        .unwrap();
}

fn bind_all(bus: &SagaChoreographyBus) -> Arc<Mutex<Vec<SagaChoreographyEvent>>> {
    manual_step_inbox(bus, STEP_POSITION);
    manual_step_inbox(bus, STEP_BALANCE);
    manual_step_inbox(bus, STEP_ORDER)
}

fn run_order(
    bus: &SagaChoreographyBus,
    dir: &tempfile::TempDir,
    inbox: &Mutex<Vec<SagaChoreographyEvent>>,
) -> usize {
    let mut order = actor(
        bus,
        dir,
        "order",
        STEP_ORDER,
        DependencySpec::After(STEP_POSITION),
    );
    let queued = std::mem::take(&mut *inbox.lock().unwrap());
    for event in queued {
        apply(&mut order, event);
    }
    drain(bus);
    order.executed_count
}

#[test]
fn audit_recovery_order() {
    recover_chain(false);
}

#[test]
fn audit_quarantine_first_control() {
    recover_chain(true);
}

fn recover_chain(stop_first: bool) {
    let dir = tempfile::tempdir().unwrap();
    let c = context_for(9911);
    let bus = setup::<Chain>(&dir);
    bind_all(&bus);
    start(&bus, &c);
    drain(&bus);
    let release = bus.release_waiter();
    drop(bus);
    assert!(release.wait_timeout(WAIT));
    let bus = setup::<Chain>(&dir);
    let mut a =
        SagaParticipantSupport::new(LmdbParticipantStore::open(dir.path(), "position").unwrap());
    let mut b =
        SagaParticipantSupport::new(LmdbParticipantStore::open(dir.path(), "balance").unwrap());
    seed_result(a.store(), &c);
    seed_stop(b.store(), &c.try_next_step(STEP_BALANCE).unwrap());
    let success = recover(&mut a, STEP_POSITION, SAGA_TYPE).unwrap();
    let stop = recover(&mut b, STEP_BALANCE, SAGA_TYPE).unwrap();
    assert!(matches!(
        &stop[..],
        [SagaChoreographyEvent::SagaQuarantined { .. }]
    ));
    let inbox = bind_all(&bus);
    if stop_first {
        assert_eq!(replay(&mut b, &bus, stop.clone()).unwrap(), 1);
        drain(&bus);
    }
    replay(&mut a, &bus, success).unwrap();
    let calls = run_order(&bus, &dir, &inbox);
    if !stop_first {
        assert_eq!(replay(&mut b, &bus, stop).unwrap(), 1);
    }
    bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
    drain(&bus);
    assert_eq!(run_order(&bus, &dir, &inbox), 0);
    assert!(history(&bus, &c).contains(&"saga_quarantined"));
    assert_eq!(
        calls,
        0,
        "executed before recovery activation: {:?}",
        history(&bus, &c)
    );
}

#[test]
fn audit_held_failure() {
    held_failure(false);
}

#[test]
fn restored_held_failure() {
    held_failure(true);
}

fn held_failure(reopen: bool) {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Chain>(&dir);
    let position_inbox = manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    let inbox = manual_step_inbox(&bus, STEP_ORDER);
    let c = context_for(9912);
    start(&bus, &c);
    if reopen {
        bus.publish_strict(SagaChoreographyEvent::StepStarted {
            context: c.try_next_step(STEP_POSITION).unwrap(),
        })
        .unwrap();
    }
    bus.publish_strict(SagaChoreographyEvent::step_failed_default(
        c.try_next_step(STEP_BALANCE).unwrap(),
        "declined".into(),
        false,
    ))
    .unwrap();
    drain(&bus);
    let (bus, inbox) = if reopen {
        assert_eq!(
            history(&bus, &c),
            ["saga_started", "step_started", "step_failed"]
        );
        let released = bus.release_waiter();
        drop(bus);
        assert!(released.wait_timeout(WAIT));
        let bus = setup::<Chain>(&dir);
        let inbox = bind_all(&bus);
        bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
        let published = bus.publish_strict(done(&c, STEP_POSITION)).unwrap();
        assert_eq!((published.attempted, published.delivered), (1, 1));
        (bus, inbox)
    } else {
        assert_eq!(history(&bus, &c), ["saga_started", "step_failed"]);
        let mut position = actor(
            &bus,
            &dir,
            "position",
            STEP_POSITION,
            DependencySpec::OnSagaStart,
        );
        let trigger = position_inbox.lock().unwrap().remove(0);
        apply(&mut position, trigger);
        assert_eq!(position.executed_count, 1);
        (bus, inbox)
    };
    drain(&bus);
    assert!(
        inbox
            .lock()
            .unwrap()
            .iter()
            .all(|event| !matches!(event, SagaChoreographyEvent::StepCompleted { .. })),
        "a sibling completion after decisive failure is resolver evidence"
    );
    let calls = run_order(&bus, &dir, &inbox);
    assert_eq!(
        calls,
        0,
        "new dependent after decisive failure: {:?}",
        history(&bus, &c)
    );
    let rows = bus.read_durable_run_events(&c).unwrap();
    assert!(matches!(
        rows.last().map(|row| &row.event),
        Some(SagaChoreographyEvent::CompensationRequested { failure, steps_to_compensate, .. })
            if failure.step_name.as_ref() == STEP_BALANCE
                && steps_to_compensate.as_slice() == [Box::<str>::from(STEP_POSITION)]
    ));
}

// Pause this workflow's resolver in an unrelated callback. The current thread
// remains free to observe the difference between acceptance and persistence.
fn pause_resolver(bus: &SagaChoreographyBus) -> mpsc::Sender<()> {
    let blocker = context_for(9913);
    let id = blocker.saga_id();
    let (tx, rx) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let wait = Mutex::new(wait);
    bus.subscribe_checked_fn(SAGA_TYPE, move |e| {
        if matches!(e, SagaChoreographyEvent::SagaCompleted{context,..} if context.saga_id()==id) {
            tx.send(()).unwrap();
            let _ = wait.lock().unwrap().recv_timeout(WAIT);
        }
        true
    })
    .unwrap();
    start(bus, &blocker);
    bus.publish_strict(done(&blocker, STEP_POSITION)).unwrap();
    rx.recv_timeout(WAIT).unwrap();
    release
}

#[test]
fn audit_successor() {
    successor(false);
}

#[test]
fn audit_persisted_stop_control() {
    successor(true);
}

fn successor(wait_for_stop: bool) {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Race>(&dir);
    let inbox = manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    let old = context_for(9914);
    start(&bus, &old);
    bus.publish_strict(done(&old, STEP_POSITION)).unwrap();
    drain(&bus);
    assert!(history(&bus, &old).contains(&"saga_completed"));
    let release = (!wait_for_stop).then(|| pause_resolver(&bus));
    let stats = bus
        .publish_strict(SagaChoreographyEvent::SagaQuarantined {
            context: old.clone(),
            reason: "uncertain".into(),
            step: STEP_POSITION.into(),
            participant_id: "position".into(),
        })
        .unwrap();
    if wait_for_stop {
        drain(&bus);
    }
    let next = context_for(9914);
    assert!(next.saga_started_at_millis() > old.saga_started_at_millis());
    inbox.lock().unwrap().clear();
    let admitted = bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: next.clone(),
        payload: vec![42],
    });
    let mut p = actor(
        &bus,
        &dir,
        "position",
        STEP_POSITION,
        DependencySpec::OnSagaStart,
    );
    let queued = std::mem::take(&mut *inbox.lock().unwrap());
    for event in queued {
        apply(&mut p, event);
    }
    if let Some(tx) = release {
        tx.send(()).unwrap();
    }
    drain(&bus);
    assert!(
        admitted.is_err() && p.executed_count == 0,
        "old stop={stats:?}, successor={admitted:?}, calls={}, journal={:?}",
        p.executed_count,
        history(&bus, &next)
    );
}

#[test]
fn queued_successor_trigger_stops_before_old_quarantine_is_journaled() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Race>(&dir);
    let inbox = manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    let old = context_for(9918);
    start(&bus, &old);
    bus.publish_strict(done(&old, STEP_POSITION)).unwrap();
    drain(&bus);
    assert!(history(&bus, &old).contains(&"saga_completed"));

    let next = context_for(9918);
    start(&bus, &next);
    let queued = std::mem::take(&mut *inbox.lock().unwrap())
        .into_iter()
        .find(|event| matches!(event, SagaChoreographyEvent::SagaStarted { context, .. } if context == &next))
        .unwrap();
    let release = pause_resolver(&bus);
    bus.publish_strict(SagaChoreographyEvent::SagaQuarantined {
        context: old.clone(),
        reason: "uncertain old effect".into(),
        step: STEP_POSITION.into(),
        participant_id: "position".into(),
    })
    .unwrap();
    let durable_during_pause = history(&bus, &old).contains(&"saga_quarantined");
    let mut participant = actor(
        &bus,
        &dir,
        "position",
        STEP_POSITION,
        DependencySpec::OnSagaStart,
    );
    apply(&mut participant, queued);
    release.send(()).unwrap();
    drain(&bus);

    assert!(!durable_during_pause);
    assert_eq!(participant.executed_count, 0);
    assert_eq!(
        history(&bus, &next),
        vec!["saga_started", "saga_quarantined"]
    );
    bus.publish_strict(done(&next, STEP_POSITION)).unwrap();
    drain(&bus);
    assert_eq!(
        history(&bus, &next),
        vec!["saga_started", "saga_quarantined", "step_completed"]
    );
    let released = bus.release_waiter();
    drop(participant);
    drop(bus);
    assert!(released.wait_timeout(WAIT));

    let reopened = setup::<Race>(&dir);
    reopened
        .activate_terminal_resolver_recovery(SAGA_TYPE)
        .unwrap();
    assert!(history(&reopened, &old).contains(&"saga_quarantined"));
    assert!(history(&reopened, &next).contains(&"saga_quarantined"));
    assert!(matches!(
        reopened.publish_strict(SagaChoreographyEvent::SagaStarted {
            context: context_for(9918),
            payload: vec![42],
        }),
        Err(SagaBusPublishError::AdmissionRejected { reason, .. }) if reason.contains("quarantined")
    ));
}

#[test]
fn audit_crash_after_replay() {
    crash_window(ExitPoint::Buffered);
}

#[test]
fn audit_before_replay_control() {
    crash_window(ExitPoint::Before);
}

#[test]
fn crash_after_enqueue() {
    crash_window(ExitPoint::Enqueued);
}

#[test]
fn crash_after_resolver_commit() {
    crash_window(ExitPoint::Committed);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExitPoint {
    Before,
    Buffered,
    Enqueued,
    Committed,
}

fn crash_window(point: ExitPoint) {
    const KEY: &str = "SAGA_QA_CHILD_DIR";
    if let Some(path) = std::env::var_os(KEY) {
        let path = std::path::PathBuf::from(path);
        let bus = SagaChoreographyBus::new();
        let j = LmdbTerminalResolverJournal::open(&path, SAGA_TYPE).unwrap();
        let _setup = bus
            .workflow::<Race>()
            .unwrap()
            .attach_durable_resolver("qa", Arc::new(j))
            .unwrap();
        manual_step_inbox(&bus, STEP_POSITION);
        manual_step_inbox(&bus, STEP_BALANCE);
        let mut p =
            SagaParticipantSupport::new(LmdbParticipantStore::open(&path, "position").unwrap());
        let stop = recover(&mut p, STEP_POSITION, SAGA_TYPE).unwrap();
        assert!(matches!(
            &stop[..],
            [SagaChoreographyEvent::SagaQuarantined { .. }]
        ));
        let c = stop[0].context().clone();
        if matches!(point, ExitPoint::Enqueued | ExitPoint::Committed) {
            let _release = (point == ExitPoint::Enqueued).then(|| pause_resolver(&bus));
            assert_eq!(replay(&mut p, &bus, stop).unwrap(), 1);
            if point == ExitPoint::Committed {
                drain(&bus);
            }
            assert_eq!(
                history(&bus, &c).contains(&"saga_quarantined"),
                point == ExitPoint::Committed
            );
            assert!(
                !p.store()
                    .is_processed_for_run(&c, durability::PANIC_QUARANTINE_PUBLISH_KEY)
                    .unwrap()
            );
            std::process::exit(42);
        }
        // StepCompleted now waits until activation. Use a non-triggering event
        // to hold an earlier ticket while the nested quarantine is buffered.
        let busy = SagaChoreographyEvent::StepStarted {
            context: c.try_next_step(STEP_BALANCE).unwrap(),
        };
        let nested = bus.clone();
        let pending = Mutex::new(Some((p, stop)));
        bus.subscribe_checked_fn(SAGA_TYPE, move |e| {
            if matches!(e, SagaChoreographyEvent::StepStarted { .. }) {
                let (mut p, stop) = pending.lock().unwrap().take().unwrap();
                if point == ExitPoint::Buffered {
                    assert_eq!(replay(&mut p, &nested, stop).unwrap(), 1);
                }
                assert_eq!(history(&nested, &c), ["saga_started"]);
                if point == ExitPoint::Buffered {
                    // Simulate the marker left behind by the affected release.
                    p.store()
                        .mark_processed_for_run(&c, durability::PANIC_QUARANTINE_PUBLISH_KEY)
                        .unwrap();
                }
                std::process::exit(42);
            }
            true
        })
        .unwrap();
        bus.publish_strict(busy).unwrap();
        panic!("expected child exit during earlier fanout");
    }
    let dir = tempfile::tempdir().unwrap();
    let c = context_for(9915);
    let bus = setup::<Race>(&dir);
    manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    start(&bus, &c);
    drain(&bus);
    seed_stop(
        &LmdbParticipantStore::open(dir.path(), "position").unwrap(),
        &c,
    );
    seed_result(
        &LmdbParticipantStore::open(dir.path(), "balance").unwrap(),
        &c.try_next_step(STEP_BALANCE).unwrap(),
    );
    let released = bus.release_waiter();
    drop(bus);
    assert!(released.wait_timeout(WAIT));
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            std::thread::current().name().unwrap(),
            "--nocapture",
        ])
        .env(KEY, dir.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(42));
    let bus = setup::<Race>(&dir);
    let mut p =
        SagaParticipantSupport::new(LmdbParticipantStore::open(dir.path(), "position").unwrap());
    let stop = recover(&mut p, STEP_POSITION, SAGA_TYPE).unwrap();
    manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    let count = replay(&mut p, &bus, stop).unwrap();
    assert_eq!(count, usize::from(point != ExitPoint::Committed));
    let mut b =
        SagaParticipantSupport::new(LmdbParticipantStore::open(dir.path(), "balance").unwrap());
    let success = recover(&mut b, STEP_BALANCE, SAGA_TYPE).unwrap();
    replay(&mut b, &bus, success).unwrap();
    bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
    drain(&bus);
    let h = history(&bus, &c);
    assert!(
        h.contains(&"saga_quarantined") && !h.contains(&"saga_completed"),
        "replayed={count}, history={h:?}"
    );
    assert_eq!(h.iter().filter(|&&e| e == "saga_quarantined").count(), 1);
    drop(p);
    drop(b);
    let released = bus.release_waiter();
    drop(bus);
    assert!(released.wait_timeout(WAIT));
    let bus = setup::<Race>(&dir);
    let mut p =
        SagaParticipantSupport::new(LmdbParticipantStore::open(dir.path(), "position").unwrap());
    let stop = recover(&mut p, STEP_POSITION, SAGA_TYPE).unwrap();
    assert_eq!(replay(&mut p, &bus, stop).unwrap(), 0);
    bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
    drain(&bus);
    assert_eq!(history(&bus, &c), h);
}

#[test]
fn audit_wrong_declared_step() {
    let dir = tempfile::tempdir().unwrap();
    let bus = SagaChoreographyBus::new();
    let j = LmdbTerminalResolverJournal::open(dir.path(), SAGA_TYPE).unwrap();
    let c = context_for(9916);
    j.append(SagaChoreographyEvent::SagaStarted {
        context: c.clone(),
        payload: vec![42],
    })
    .unwrap();
    let setup = bus
        .workflow::<Chain>()
        .unwrap()
        .attach_durable_resolver("qa", Arc::new(j))
        .unwrap();
    bind_all(&bus);
    let mut p = actor(
        &bus,
        &dir,
        "position",
        STEP_POSITION,
        DependencySpec::OnSagaStart,
    );
    seed_result(p.support.store(), &c);
    let wrong = setup.recover_and_publish_step(&mut p.support, STEP_BALANCE);
    let correct = setup
        .recover_and_publish_step(&mut p.support, STEP_POSITION)
        .unwrap();
    assert_eq!(correct, 1);
    assert!(
        wrong.is_err(),
        "wrong recovery returned {wrong:?} with one pending result"
    );
}

#[test]
fn audit_undeclared_failure() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Race>(&dir);
    manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    let c = context_for(9917);
    start(&bus, &c);
    let unknown = bus.publish_strict(SagaChoreographyEvent::step_failed_default(
        c.try_next_step("retired_step").unwrap(),
        "declined".into(),
        false,
    ));
    drain(&bus);
    bus.publish_strict(done(&c, STEP_POSITION)).unwrap();
    bus.publish_strict(done(&c, STEP_BALANCE)).unwrap();
    drain(&bus);
    let h = history(&bus, &c);
    assert!(
        unknown.is_err() && !h.contains(&"compensation_requested"),
        "unknown step={unknown:?}, history={h:?}"
    );
}

#[test]
fn audit_replay_count() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Race>(&dir);
    manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    let c = context_for(9918);
    start(&bus, &c);
    let mut p =
        SagaParticipantSupport::new(LmdbParticipantStore::open(dir.path(), "position").unwrap());
    seed_result(p.store(), &c);
    let events = recover(&mut p, STEP_POSITION, SAGA_TYPE).unwrap();
    bus.publish_strict(events[0].clone()).unwrap();
    drain(&bus);
    let h = history(&bus, &c);
    assert!(h.contains(&"saga_completed"));
    drop(p);
    let release = bus.release_waiter();
    drop(bus);
    assert!(release.wait_timeout(WAIT));
    let bus = setup::<Race>(&dir);
    let mut p =
        SagaParticipantSupport::new(LmdbParticipantStore::open(dir.path(), "position").unwrap());
    let events = recover(&mut p, STEP_POSITION, SAGA_TYPE).unwrap();
    assert_eq!(events.len(), 1);
    manual_step_inbox(&bus, STEP_POSITION);
    let inbox = manual_step_inbox(&bus, STEP_BALANCE);
    let count = replay(&mut p, &bus, events).unwrap();
    drain(&bus);
    assert!(inbox.lock().unwrap().is_empty());
    assert_eq!(h, history(&bus, &c));
    assert_eq!(count, 0, "nothing reached participants or resolver");
}

#[test]
fn healthy_recovery_releases_a_dependency_once_after_activation() {
    let dir = tempfile::tempdir().unwrap();
    let c = context_for(9919);
    let bus = setup::<Chain>(&dir);
    bind_all(&bus);
    start(&bus, &c);
    drain(&bus);
    seed_result(
        &LmdbParticipantStore::open(dir.path(), "position").unwrap(),
        &c,
    );
    let released = bus.release_waiter();
    drop(bus);
    assert!(released.wait_timeout(WAIT));
    for first in [true, false] {
        let bus = setup::<Chain>(&dir);
        let inbox = bind_all(&bus);
        let mut p = SagaParticipantSupport::new(
            LmdbParticipantStore::open(dir.path(), "position").unwrap(),
        );
        let events = recover(&mut p, STEP_POSITION, SAGA_TYPE).unwrap();
        let expected = events[0].clone();
        assert_eq!(replay(&mut p, &bus, events).unwrap(), 1);
        drain(&bus);
        assert!(
            inbox.lock().unwrap().is_empty(),
            "dependency was released before activation"
        );
        bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
        bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
        if first {
            assert_eq!(inbox.lock().unwrap().as_slice(), &[expected]);
        }
        assert_eq!(run_order(&bus, &dir, &inbox), usize::from(first));
        let h = history(&bus, &c);
        assert_eq!(h.iter().filter(|&&name| name == "step_started").count(), 1);
        assert!(!h.contains(&"saga_quarantined"));
        drop(p);
        let released = bus.release_waiter();
        drop(bus);
        assert!(released.wait_timeout(WAIT));
    }
}

impl AsyncSagaParticipant for Participant {
    fn step_name(&self) -> &str {
        self.step
    }
    fn saga_types(&self) -> &[&'static str] {
        &[SAGA_TYPE]
    }
    fn depends_on(&self) -> DependencySpec {
        self.deps
    }
    fn execute_step<'a>(
        &'a mut self,
        context: &'a SagaContext,
        input: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<StepOutput, StepError>> {
        Box::pin(async move { SagaParticipant::execute_step(self, context, input) })
    }
    fn compensate_step<'a>(
        &'a mut self,
        context: &'a SagaContext,
        data: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>> {
        Box::pin(async move { SagaParticipant::compensate_step(self, context, data) })
    }
}

#[tokio::test]
async fn queued_async_dependency_needs_activation_and_a_healthy_run() {
    for fail in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let c = context_for(9920);
        let journal = LmdbTerminalResolverJournal::open(dir.path(), SAGA_TYPE).unwrap();
        journal
            .append(SagaChoreographyEvent::SagaStarted {
                context: c.clone(),
                payload: vec![42],
            })
            .unwrap();
        drop(journal);
        let bus = setup::<Chain>(&dir);
        let inbox = bind_all(&bus);
        let mut order = actor(
            &bus,
            &dir,
            "order",
            STEP_ORDER,
            DependencySpec::After(STEP_POSITION),
        );
        let event = done(&c, STEP_POSITION);
        bus.publish_strict(event.clone()).unwrap();
        drain(&bus);
        // Model a message already queued across participant replacement.
        SagaIngress::async_participant(&mut order, event)
            .apply()
            .await;
        assert_eq!(order.executed_count, 0);
        if fail {
            bus.publish_strict(SagaChoreographyEvent::step_failed_default(
                c.try_next_step(STEP_BALANCE).unwrap(),
                "declined".into(),
                false,
            ))
            .unwrap();
        }
        bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
        let queued = std::mem::take(&mut *inbox.lock().unwrap());
        for e in queued {
            SagaIngress::async_participant(&mut order, e).apply().await;
        }
        drain(&bus);
        assert_eq!(order.executed_count, usize::from(!fail));
        let h = history(&bus, &c);
        assert_eq!(h.contains(&"compensation_requested"), fail, "{h:?}");
        assert!(!h.contains(&"saga_quarantined"), "{h:?}");
    }
}

#[test]
fn undeclared_effect_blocks_queued_work_while_the_resolver_is_busy() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Race>(&dir);
    let inbox = manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    let c = context_for(9921);
    start(&bus, &c);
    drain(&bus);
    let delayed = inbox.lock().unwrap().remove(0);
    let release = pause_resolver(&bus);
    let evidence = done(&c, "retired_step");
    bus.publish_strict(evidence.clone()).unwrap();
    let mut p = actor(
        &bus,
        &dir,
        "position",
        STEP_POSITION,
        DependencySpec::OnSagaStart,
    );
    apply(&mut p, delayed);
    release.send(()).unwrap();
    drain(&bus);
    let rows = bus.read_durable_run_events(&c).unwrap();
    assert!(rows.iter().any(|e| e.event == evidence));
    assert!(history(&bus, &c).contains(&"saga_quarantined"));
    assert_eq!(p.executed_count, 0);
}
