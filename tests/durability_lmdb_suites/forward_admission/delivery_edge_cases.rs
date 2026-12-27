//! Managed delivery, stop and recovery boundaries.
use super::*;
use std::task::{Context, Waker};

fn stop(bus: &SagaChoreographyBus, c: &SagaContext) {
    bus.publish_strict(SagaChoreographyEvent::SagaQuarantined {
        context: c.try_next_step(STEP_BALANCE).unwrap(),
        reason: "balance uncertain".into(),
        step: STEP_BALANCE.into(),
        participant_id: "balance".into(),
    })
    .unwrap();
    drain(bus);
    assert!(history(bus, c).contains(&"saga_quarantined"));
}

struct Owner {
    inner: Participant,
    stop_before_dispatch: Option<bool>,
    dispatches: usize,
    undos: usize,
}

impl HasSagaParticipantSupport for Owner {
    type Store = LmdbParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.inner.support
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.inner.support
    }
}

impl SagaParticipant for Owner {
    fn step_name(&self) -> &str {
        self.inner.step
    }
    fn saga_types(&self) -> &[&'static str] {
        &[SAGA_TYPE]
    }
    fn depends_on(&self) -> DependencySpec {
        DependencySpec::OnSagaStart
    }
    fn execute_step(&mut self, c: &SagaContext, input: &[u8]) -> Result<StepOutput, StepError> {
        if self.inner.step == STEP_BALANCE {
            return Err(StepError::Terminal {
                reason: "declined".into(),
            });
        }
        let Some(should_stop) = self.stop_before_dispatch else {
            return SagaParticipant::execute_step(&mut self.inner, c, input);
        };
        if should_stop {
            stop(self.inner.support.bus().unwrap(), c);
        }
        Ok(StepOutput::CompletedWithEffect {
            output: vec![1],
            compensation_data: vec![2],
            effect: "reserve".into(),
        })
    }
    fn dispatch_effect(
        &mut self,
        _: &EffectDispatchRequest<'_>,
    ) -> Result<EffectDispatchOutcome, EffectDispatchError> {
        self.dispatches += 1;
        Ok(EffectDispatchOutcome::Durable {
            receipt: "local".into(),
        })
    }
    fn compensate_step(
        &mut self,
        _: &SagaContext,
        _: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        self.undos += 1;
        Ok(CompensationOutput::Completed)
    }
}

impl AsyncSagaParticipant for Owner {
    fn step_name(&self) -> &str {
        SagaParticipant::step_name(self)
    }

    fn saga_types(&self) -> &[&'static str] {
        SagaParticipant::saga_types(self)
    }

    fn execute_step<'a>(
        &'a mut self,
        c: &'a SagaContext,
        input: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<StepOutput, StepError>> {
        Box::pin(async move {
            if self.stop_before_dispatch.is_some() {
                tokio::task::yield_now().await;
            }
            SagaParticipant::execute_step(self, c, input)
        })
    }

    fn dispatch_effect<'a>(
        &'a mut self,
        request: &'a EffectDispatchRequest<'a>,
    ) -> SagaBoxFuture<'a, Result<EffectDispatchOutcome, EffectDispatchError>> {
        Box::pin(async move { SagaParticipant::dispatch_effect(self, request) })
    }

    fn compensate_step<'a>(
        &'a mut self,
        c: &'a SagaContext,
        data: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>> {
        Box::pin(async move { SagaParticipant::compensate_step(self, c, data) })
    }
}

type StepInbox = Arc<Mutex<Vec<SagaChoreographyEvent>>>;

fn hook_fixture(
    dir: &tempfile::TempDir,
    dispatch: Option<bool>,
) -> (SagaChoreographyBus, StepInbox, Owner) {
    let bus = setup::<Order>(dir);
    let inbox = manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    manual_step_inbox(&bus, STEP_ORDER);
    let owner = Owner {
        inner: actor(
            &bus,
            dir,
            "position",
            STEP_POSITION,
            DependencySpec::OnSagaStart,
        ),
        stop_before_dispatch: dispatch,
        dispatches: 0,
        undos: 0,
    };
    (bus, inbox, owner)
}

fn queue_undo(
    bus: &SagaChoreographyBus,
    c: &SagaContext,
    inbox: &StepInbox,
) -> SagaChoreographyEvent {
    bus.publish_strict(SagaChoreographyEvent::step_failed_default(
        c.try_next_step(STEP_BALANCE).unwrap(),
        "declined".into(),
        false,
    ))
    .unwrap();
    drain(bus);
    inbox
        .lock()
        .unwrap()
        .iter()
        .find(|e| matches!(e, SagaChoreographyEvent::CompensationRequested { .. }))
        .unwrap()
        .clone()
}

fn hooks(dispatch: Option<bool>, stop_before_undo: bool) {
    let dir = tempfile::tempdir().unwrap();
    let (bus, inbox, mut owner) = hook_fixture(&dir, dispatch);
    let c = context_for(8801);
    start(&bus, &c);
    let event = inbox.lock().unwrap().remove(0);
    SagaIngress::sync_participant(&mut owner, event).apply();
    drain(&bus);
    if let Some(stopped) = dispatch {
        assert_eq!(
            owner.dispatches,
            usize::from(!stopped),
            "{:?}",
            history(&bus, &c)
        );
        return;
    }
    let request = queue_undo(&bus, &c, &inbox);
    if stop_before_undo {
        stop(&bus, &c);
    }
    SagaIngress::sync_participant(&mut owner, request).apply();
    drain(&bus);
    assert_eq!(
        owner.undos,
        usize::from(!stop_before_undo),
        "{:?}",
        history(&bus, &c)
    );
}

#[test]
fn queued_undo_after_quarantine() {
    hooks(None, true);
}
#[test]
fn queued_undo_control() {
    hooks(None, false);
}
#[test]
fn dispatch_after_quarantine() {
    hooks(Some(true), false);
}
#[test]
fn dispatch_control() {
    hooks(Some(false), false);
}

async fn async_undo(quarantined: bool) {
    let dir = tempfile::tempdir().unwrap();
    let (bus, inbox, mut owner) = hook_fixture(&dir, None);
    let c = context_for(8807);
    start(&bus, &c);
    let event = inbox.lock().unwrap().remove(0);
    SagaIngress::async_participant(&mut owner, event)
        .apply()
        .await;
    drain(&bus);
    let request = queue_undo(&bus, &c, &inbox);
    if quarantined {
        stop(&bus, &c);
    }
    SagaIngress::async_participant(&mut owner, request)
        .apply()
        .await;
    drain(&bus);
    let h = history(&bus, &c);
    assert_eq!(owner.undos, usize::from(!quarantined), "{h:?}");
    assert_eq!(h.contains(&"compensation_completed"), !quarantined, "{h:?}");
}

async fn async_dispatch(quarantined: bool) {
    let dir = tempfile::tempdir().unwrap();
    let (bus, inbox, mut owner) = hook_fixture(&dir, Some(false));
    let c = context_for(8808);
    start(&bus, &c);
    let event = inbox.lock().unwrap().remove(0);
    {
        let mut step = std::pin::pin!(SagaIngress::async_participant(&mut owner, event).apply());
        // Poll once to suspend inside execute_step before it returns the effect.
        assert!(
            step.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        if quarantined {
            stop(&bus, &c);
        }
        step.await;
    }
    drain(&bus);
    let h = history(&bus, &c);
    assert_eq!(owner.dispatches, usize::from(!quarantined), "{h:?}");
    assert_eq!(h.contains(&"step_completed"), !quarantined, "{h:?}");
}

#[tokio::test]
async fn queued_async_undo_after_quarantine() {
    async_undo(true).await;
}

#[tokio::test]
async fn queued_async_undo_control() {
    async_undo(false).await;
}

#[tokio::test]
async fn async_dispatch_after_quarantine() {
    async_dispatch(true).await;
}

#[tokio::test]
async fn async_dispatch_control() {
    async_dispatch(false).await;
}

// A terminal callback on a different run occupies the resolver. The three
// participants on the run under test use normal managed ingress throughout.
fn ordered_failure(blocked: bool) {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Chain>(&dir);
    let pos = manual_step_inbox(&bus, STEP_POSITION);
    let bal = manual_step_inbox(&bus, STEP_BALANCE);
    let inbox = manual_step_inbox(&bus, STEP_ORDER);
    let mut position = actor(
        &bus,
        &dir,
        "position",
        STEP_POSITION,
        DependencySpec::OnSagaStart,
    );
    let mut balance = Owner {
        inner: actor(
            &bus,
            &dir,
            "balance",
            STEP_BALANCE,
            DependencySpec::OnSagaStart,
        ),
        stop_before_dispatch: None,
        dispatches: 0,
        undos: 0,
    };
    let mut order = actor(
        &bus,
        &dir,
        "order",
        STEP_ORDER,
        DependencySpec::After(STEP_POSITION),
    );
    let c = context_for(8802);
    start(&bus, &c);
    drain(&bus);
    let (entered, ready) = mpsc::channel();
    let (release, rx) = mpsc::channel();
    let rx = Mutex::new(rx);
    let other = context_for(8806);
    let other_id = other.saga_id();
    bus.subscribe_checked_fn(SAGA_TYPE, move |event| {
        if matches!(event, SagaChoreographyEvent::SagaCompleted { context } if context.saga_id() == other_id) {
            entered.send(()).unwrap();
            rx.lock().unwrap().recv_timeout(WAIT).unwrap();
        }
        true
    }).unwrap();
    if blocked {
        start(&bus, &other);
        for step in [STEP_POSITION, STEP_BALANCE, STEP_ORDER] {
            bus.publish_strict(done(&other, step)).unwrap();
        }
        ready.recv_timeout(WAIT).unwrap();
    }
    let event = bal.lock().unwrap().remove(0);
    SagaIngress::sync_participant(&mut balance, event).apply();
    assert!(inbox.lock().unwrap().iter().any(|e| matches!(e,
        SagaChoreographyEvent::StepFailed { context, .. } if context.saga_id()==c.saga_id() && context.step_name()==STEP_BALANCE
    )));
    if !blocked {
        drain(&bus);
    }
    let event = pos.lock().unwrap().remove(0);
    apply(&mut position, event);
    assert_eq!(position.executed_count, 1);
    let queued = std::mem::take(&mut *inbox.lock().unwrap());
    for event in queued {
        if event.context().saga_id() == c.saga_id() {
            apply(&mut order, event);
        }
    }
    if blocked {
        release.send(()).unwrap();
    }
    drain(&bus);
    let h = history(&bus, &c);
    assert!(h.contains(&"compensation_requested"), "{h:?}");
    assert_eq!(order.executed_count, 0, "{h:?}");
}

#[test]
fn queued_failure_then_new_dependency() {
    ordered_failure(true);
}
#[test]
fn drained_failure_control() {
    ordered_failure(false);
}

#[test]
fn terminal_before_prerequisite() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Chain>(&dir);
    manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    manual_step_inbox(&bus, STEP_ORDER);
    let c = context_for(8803);
    start(&bus, &c);
    bus.publish_strict(done(&c, STEP_BALANCE)).unwrap();
    bus.publish_strict(done(&c, STEP_ORDER)).unwrap();
    drain(&bus);
    let h = history(&bus, &c);
    assert!(!h.contains(&"saga_completed"), "{h:?}");
}

#[test]
fn prerequisites_present_control() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Chain>(&dir);
    manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    manual_step_inbox(&bus, STEP_ORDER);
    let c = context_for(8804);
    start(&bus, &c);
    for step in [STEP_BALANCE, STEP_POSITION, STEP_ORDER] {
        bus.publish_strict(done(&c, step)).unwrap();
    }
    drain(&bus);
    assert!(history(&bus, &c).contains(&"saga_completed"));
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UndoAtShutdown {
    Requested,
    Received,
    Started,
    Accepted,
    Completed,
    Acknowledged,
}

fn reopen_undo(stage: UndoAtShutdown, stop_first: Option<bool>) {
    use icanact_saga_choreography::durability::{
        AcceptedCompensationCompletion, publish_recovered_participant_events,
        recover_participant_startup_for_saga_type,
    };
    use icanact_saga_choreography::storage::ParticipantEvent;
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
    let c = context_for(8805);
    start(&bus, &c);
    let event = inbox.lock().unwrap().remove(0);
    apply(&mut p, event);
    bus.publish_strict(SagaChoreographyEvent::step_failed_default(
        c.try_next_step(STEP_BALANCE).unwrap(),
        "declined".into(),
        false,
    ))
    .unwrap();
    drain(&bus);
    assert_eq!(history(&bus, &c).last(), Some(&"compensation_requested"));
    let request = inbox
        .lock()
        .unwrap()
        .iter()
        .find(|e| matches!(e, SagaChoreographyEvent::CompensationRequested { .. }))
        .unwrap()
        .clone();
    let now = SagaContext::now_millis();
    let execution = StepExecutionId::new("position-undo");
    let store = p.support.store();
    let append = |event| store.append_for_run(&c, event).unwrap();
    if stage != UndoAtShutdown::Requested {
        let SagaChoreographyEvent::CompensationRequested {
            context,
            failed_step,
            reason,
            failure,
            steps_to_compensate,
        } = request
        else {
            unreachable!()
        };
        append(ParticipantEvent::CompensationRequestRecorded {
            requested_at_millis: context.event_timestamp_millis(),
            context,
            failed_step,
            reason,
            failure,
            steps_to_compensate,
        });
    }
    if !matches!(stage, UndoAtShutdown::Requested | UndoAtShutdown::Received) {
        append(ParticipantEvent::CompensationStarted {
            attempt: 1,
            started_at_millis: now,
        });
    }
    if stage == UndoAtShutdown::Accepted {
        append(ParticipantEvent::AcceptedCompensationRecorded {
            context: c.clone(),
            participant_id: "position".into(),
            execution_id: execution.clone(),
            saga_input: vec![1],
            compensation_data: vec![2],
            idle_timeout_millis: 10_000,
            hard_timeout_millis: 20_000,
            accepted_at_millis: now,
            deadline_at_millis: now + 10_000,
            hard_deadline_at_millis: now + 20_000,
        });
    }
    if matches!(
        stage,
        UndoAtShutdown::Completed | UndoAtShutdown::Acknowledged
    ) {
        append(ParticipantEvent::CompensationCompleted {
            completed_at_millis: now,
        });
    }
    if stage == UndoAtShutdown::Acknowledged {
        bus.publish_strict(SagaChoreographyEvent::CompensationCompleted {
            context: c.try_next_step(STEP_POSITION).unwrap(),
        })
        .unwrap();
        drain(&bus);
    }
    // Model a second participant whose stop was durable before shutdown
    // but whose event had not yet reached this resolver.
    if stop_first.is_some() {
        let balance = LmdbParticipantStore::open(dir.path(), "balance").unwrap();
        balance
            .append_for_run(
                &c.try_next_step(STEP_BALANCE).unwrap(),
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: SAGA_TYPE.into(),
                    saga_started_at_millis: c.saga_started_at_millis(),
                    outcome:
                        icanact_saga_choreography::storage::ParticipantTerminalKind::Quarantined,
                    reason: "uncertain balance".into(),
                    recorded_at_millis: c.event_timestamp_millis(),
                },
            )
            .unwrap();
    }
    drop(p);
    drop(inbox);
    let released = bus.release_waiter();
    drop(bus);
    assert!(released.wait_timeout(WAIT));
    let bus = setup::<Order>(&dir);
    let mut owner = Owner {
        inner: actor(
            &bus,
            &dir,
            "position",
            STEP_POSITION,
            DependencySpec::OnSagaStart,
        ),
        stop_before_dispatch: None,
        dispatches: 0,
        undos: 0,
    };
    let recovered = recover_participant_startup_for_saga_type(
        &mut owner.inner.support,
        STEP_POSITION,
        SAGA_TYPE,
    )
    .unwrap();
    let mut balance =
        SagaParticipantSupport::new(LmdbParticipantStore::open(dir.path(), "balance").unwrap());
    let mut stops =
        recover_participant_startup_for_saga_type(&mut balance, STEP_BALANCE, SAGA_TYPE).unwrap();
    if stop_first.is_some() {
        assert!(matches!(
            stops.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { .. }]
        ));
    }
    let inbox = manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    manual_step_inbox(&bus, STEP_ORDER);
    if stop_first == Some(true) {
        publish_recovered_participant_events(&mut balance, &bus, std::mem::take(&mut stops))
            .unwrap();
        drain(&bus);
    }
    let count =
        publish_recovered_participant_events(&mut owner.inner.support, &bus, recovered).unwrap();
    let process_inbox = |owner: &mut Owner| {
        let queued = std::mem::take(&mut *inbox.lock().unwrap());
        for e in queued {
            SagaIngress::sync_participant(owner, e).apply();
        }
        drain(&bus);
    };
    if stop_first == Some(false) {
        process_inbox(&mut owner);
        publish_recovered_participant_events(&mut balance, &bus, stops).unwrap();
        drain(&bus);
    }
    bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
    let stopped = stop_first.is_some() || stage == UndoAtShutdown::Started;
    let should_undo =
        !stopped && matches!(stage, UndoAtShutdown::Requested | UndoAtShutdown::Received);
    assert_eq!(
        inbox
            .lock()
            .unwrap()
            .iter()
            .filter(|event| matches!(event, SagaChoreographyEvent::CompensationRequested { .. }))
            .count(),
        usize::from(should_undo),
        "{stage:?}"
    );
    process_inbox(&mut owner);
    if stage == UndoAtShutdown::Accepted {
        assert_eq!(
            history(&bus, &c)
                .iter()
                .filter(|event| **event == "compensation_accepted")
                .count(),
            1
        );
        owner
            .accepted_compensation(SAGA_TYPE, c.saga_id(), execution)
            .complete_participant_and_publish(AcceptedCompensationCompletion {
                completed_at_millis: SagaContext::now_millis(),
            })
            .unwrap();
        drain(&bus);
    }
    let h = history(&bus, &c);
    if stopped {
        assert!(h.contains(&"saga_quarantined"), "{h:?}");
    } else {
        assert!(h.contains(&"saga_failed"), "{h:?}");
    }
    assert_eq!(
        owner.undos,
        usize::from(should_undo),
        "replayed={count}, {h:?}"
    );
    assert_eq!(
        h.iter()
            .filter(|event| **event == "compensation_requested")
            .count(),
        1,
        "{h:?}"
    );
    assert_eq!(
        h.iter()
            .filter(|event| **event == "compensation_completed")
            .count(),
        usize::from(!stopped),
        "{h:?}"
    );
    assert_eq!(
        owner
            .inner
            .support
            .store()
            .read_for_saga_type(SAGA_TYPE, c.saga_id())
            .unwrap()
            .iter()
            .filter(|entry| {
                matches!(&entry.event, ParticipantEvent::CompensationRequestRecorded { context, .. }
                    if context.saga_started_at_millis() == c.saga_started_at_millis())
            })
            .count(),
        1,
        "{stage:?}"
    );
}

#[test]
fn restart_before_owner_receipt() {
    reopen_undo(UndoAtShutdown::Requested, None);
}
#[test]
fn restart_after_owner_receipt_control() {
    reopen_undo(UndoAtShutdown::Received, None);
}
#[test]
fn undo_before_recovery_finishes() {
    reopen_undo(UndoAtShutdown::Received, Some(false));
}
#[test]
fn recovery_stop_first_control() {
    reopen_undo(UndoAtShutdown::Received, Some(true));
}

#[test]
fn restart_after_undo_intent_quarantines() {
    reopen_undo(UndoAtShutdown::Started, None);
}

#[test]
fn restart_after_undo_acceptance_keeps_execution() {
    reopen_undo(UndoAtShutdown::Accepted, None);
}

#[test]
fn restart_after_lost_undo_acknowledgement_resends_proof() {
    reopen_undo(UndoAtShutdown::Completed, None);
}

#[test]
fn restart_after_acknowledged_undo_keeps_one_acknowledgement() {
    reopen_undo(UndoAtShutdown::Acknowledged, None);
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

#[test]
fn intermediate_result_waits_for_its_own_prerequisite() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Serial>(&dir);
    manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    let inbox = manual_step_inbox(&bus, STEP_ORDER);
    let mut order = actor(
        &bus,
        &dir,
        "order",
        STEP_ORDER,
        DependencySpec::After(STEP_BALANCE),
    );
    let c = context_for(8807);
    start(&bus, &c);
    for (step, expected) in [(STEP_BALANCE, 0), (STEP_POSITION, 1)] {
        bus.publish_strict(done(&c, step)).unwrap();
        drain(&bus);
        let queued = std::mem::take(&mut *inbox.lock().unwrap());
        for event in queued {
            apply(&mut order, event);
        }
        drain(&bus);
        assert_eq!(order.executed_count, expected, "{:?}", history(&bus, &c));
    }
    assert!(history(&bus, &c).contains(&"saga_completed"));
    assert_eq!(
        history(&bus, &c)
            .iter()
            .filter(|e| **e == "step_completed")
            .count(),
        3
    );
}

define_saga_workflow_contract! {
    struct OptionalBalance {
        saga_type: "order_lifecycle",
        first_step: check_position,
        failure_authority: deny_steps [check_balance],
        success_criteria: all_of [create_order],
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
fn reentrant_result_behind_nonfatal_failure_still_reaches_order() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<OptionalBalance>(&dir);
    manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    let inbox = manual_step_inbox(&bus, STEP_ORDER);
    let c = context_for(8810);
    start(&bus, &c);
    let nested = bus.clone();
    let step = done(&c, STEP_POSITION);
    let (send, recv) = mpsc::channel();
    let sub = bus
        .subscribe_checked_fn(SAGA_TYPE, move |e| {
            if matches!(e, SagaChoreographyEvent::StepFailed { .. }) {
                send.send(nested.publish_strict(step.clone())).unwrap();
            }
            true
        })
        .unwrap();
    bus.publish_strict(SagaChoreographyEvent::step_failed_default(
        c.try_next_step(STEP_BALANCE).unwrap(),
        "optional".into(),
        false,
    ))
    .unwrap();
    bus.unsubscribe(sub);
    let stats = recv.recv_timeout(WAIT).unwrap().unwrap();
    assert_eq!((stats.attempted, stats.delivered), (1, 1));
    drain(&bus);
    let mut order = actor(
        &bus,
        &dir,
        "order",
        STEP_ORDER,
        DependencySpec::After(STEP_POSITION),
    );
    let queued = std::mem::take(&mut *inbox.lock().unwrap());
    for event in queued {
        apply(&mut order, event);
    }
    drain(&bus);
    let h = history(&bus, &c);
    assert_eq!(order.executed_count, 1, "{h:?}");
    assert!(h.contains(&"saga_completed"), "{h:?}");
}

#[test]
fn intermediate_with_prerequisites_reports_live_shortfall() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Serial>(&dir);
    manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    bus.subscribe_workflow_step_fn(SAGA_TYPE, STEP_ORDER, |e| {
        !matches!(e, SagaChoreographyEvent::StepCompleted { context, .. }
            if context.step_name() == STEP_BALANCE)
    })
    .unwrap();
    let c = context_for(8811);
    start(&bus, &c);
    bus.publish_strict(done(&c, STEP_POSITION)).unwrap();
    let result = bus.publish_strict(done(&c, STEP_BALANCE));
    assert!(
        matches!(
            result,
            Err(SagaBusPublishError::RequiredPathDeliveryShortfall { .. })
        ),
        "{result:?}"
    );
    drain(&bus);
    assert!(history(&bus, &c).contains(&"saga_quarantined"));
}

#[test]
fn reopen_before_missing_prerequisite_preserves_waiting_result() {
    reopen_waiting_result(false);
}

#[test]
fn repeated_recovery_result_releases_one_trigger() {
    reopen_waiting_result(true);
}

fn reopen_waiting_result(replay: bool) {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Serial>(&dir);
    manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    manual_step_inbox(&bus, STEP_ORDER);
    let c = context_for(8812);
    start(&bus, &c);
    let balance = done(&c, STEP_BALANCE);
    bus.publish_strict(balance.clone()).unwrap();
    drain(&bus);
    let released = bus.release_waiter();
    drop(bus);
    assert!(released.wait_timeout(WAIT));
    let bus = setup::<Serial>(&dir);
    manual_step_inbox(&bus, STEP_POSITION);
    manual_step_inbox(&bus, STEP_BALANCE);
    let inbox = manual_step_inbox(&bus, STEP_ORDER);
    if replay {
        bus.publish_strict(balance).unwrap();
        bus.publish_strict(done(&c, STEP_POSITION)).unwrap();
        drain(&bus);
    }
    assert!(inbox.lock().unwrap().is_empty());
    bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
    if !replay {
        assert!(inbox.lock().unwrap().is_empty());
        bus.publish_strict(done(&c, STEP_POSITION)).unwrap();
    }
    drain(&bus);
    let inbox = inbox.lock().unwrap();
    let balances = inbox.iter().filter(|e| {
        matches!(e, SagaChoreographyEvent::StepCompleted { context, .. }
            if context.step_name() == STEP_BALANCE)
    });
    assert_eq!(balances.count(), 1);
}
