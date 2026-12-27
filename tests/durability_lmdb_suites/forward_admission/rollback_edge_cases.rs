//! Regression tests for rollback ownership, ordering and failed dependencies.
use super::*;

fn bind(bus: &SagaChoreographyBus) -> Arc<Mutex<Vec<SagaChoreographyEvent>>> {
    manual_step_inbox(bus, STEP_POSITION);
    manual_step_inbox(bus, STEP_BALANCE);
    manual_step_inbox(bus, STEP_ORDER)
}

fn fail(c: &SagaContext, step: &str) -> SagaChoreographyEvent {
    SagaChoreographyEvent::step_failed_default(
        c.try_next_step(step).unwrap(),
        "declined".into(),
        false,
    )
}

fn requests(bus: &SagaChoreographyBus, c: &SagaContext) -> Vec<String> {
    bus.read_durable_run_events(c)
        .unwrap()
        .into_iter()
        .filter_map(|entry| {
            if let SagaChoreographyEvent::CompensationRequested {
                steps_to_compensate,
                ..
            } = entry.event
            {
                Some(steps_to_compensate[0].to_string())
            } else {
                None
            }
        })
        .collect()
}

fn rollback(bus: &SagaChoreographyBus, c: &SagaContext, sequence: [&str; 2]) {
    bind(bus);
    start(bus, c);
    for step in sequence {
        bus.publish_strict(done(c, step)).unwrap();
        drain(bus);
    }
    bus.publish_strict(fail(c, STEP_ORDER)).unwrap();
    drain(bus);
}

fn ack(bus: &SagaChoreographyBus, c: &SagaContext, step: &str) {
    bus.publish_strict(SagaChoreographyEvent::CompensationCompleted {
        context: c.try_next_step(step).unwrap(),
    })
    .unwrap();
    drain(bus);
}

fn close(bus: SagaChoreographyBus) {
    let release = bus.release_waiter();
    drop(bus);
    assert!(release.wait_timeout(WAIT));
}

#[test]
fn rollback_head_control() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Order>(&dir);
    let c = context_for(9901);
    rollback(&bus, &c, [STEP_POSITION, STEP_BALANCE]);
    assert_eq!(requests(&bus, &c), [STEP_BALANCE]);
    ack(&bus, &c, STEP_BALANCE);
    assert_eq!(requests(&bus, &c), [STEP_BALANCE, STEP_POSITION]);
    ack(&bus, &c, STEP_POSITION);
    assert!(history(&bus, &c).contains(&"saga_failed"));
}

fn early_ack(reopen: bool) {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Order>(&dir);
    let c = context_for(9902);
    rollback(&bus, &c, [STEP_POSITION, STEP_BALANCE]);
    assert_eq!(requests(&bus, &c), [STEP_BALANCE]);
    ack(&bus, &c, STEP_POSITION);
    let bus = if reopen {
        close(bus);
        let bus = setup::<Order>(&dir);
        bind(&bus);
        bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
        bus
    } else {
        bus
    };
    ack(&bus, &c, STEP_BALANCE);
    let h = history(&bus, &c);
    assert!(
        !h.contains(&"saga_failed"),
        "requests={:?}, history={h:?}",
        requests(&bus, &c)
    );
    assert!(h.contains(&"saga_quarantined"));
    assert_eq!(requests(&bus, &c), [STEP_BALANCE]);
}

#[test]
fn unrequested_ack_cannot_discharge_queued_undo() {
    early_ack(false);
}

#[test]
fn unrequested_ack_cannot_discharge_queued_undo_after_reopen() {
    early_ack(true);
}

fn check_reverse_path(reverse_delivery: bool) {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Serial>(&dir);
    let c = context_for(9903);
    let mut sequence = [STEP_POSITION, STEP_BALANCE];
    if reverse_delivery {
        sequence.reverse();
    }
    rollback(&bus, &c, sequence);
    assert_eq!(
        requests(&bus, &c),
        [STEP_BALANCE],
        "{:?}",
        history(&bus, &c)
    );
    close(bus);
    let bus = setup::<Serial>(&dir);
    let inbox = bind(&bus);
    bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
    assert!(inbox.lock().unwrap().iter().any(|event| matches!(event,
        SagaChoreographyEvent::CompensationRequested { steps_to_compensate, .. }
            if steps_to_compensate.first().is_some_and(|step| step.as_ref() == STEP_BALANCE)
    )));
    ack(&bus, &c, STEP_BALANCE);
    assert_eq!(requests(&bus, &c), [STEP_BALANCE, STEP_POSITION]);
    ack(&bus, &c, STEP_POSITION);
    assert_eq!(history(&bus, &c).last(), Some(&"saga_failed"));
}

#[test]
fn serial_path_control() {
    check_reverse_path(false);
}

#[test]
fn child_proof_before_parent_preserves_undo_order() {
    check_reverse_path(true);
}

define_saga_workflow_contract! {
    struct Alternative {
        saga_type: "order_lifecycle",
        first_step: check_position,
        failure_authority: deny_steps [check_balance],
        success_criteria: any_of [check_position, create_order],
        overall_timeout_ms: 60_000,
        stalled_timeout_ms: 30_000,
        steps: {
            check_position => { participant: "position", depends_on: on_start },
            check_balance => { participant: "balance", depends_on: on_start },
            create_order => { participant: "order", depends_on: after [check_balance] }
        }
    }
}

#[derive(Clone, Copy)]
enum Balance {
    Ready,
    Failed,
    Expired,
}

fn branch(balance: Balance, reopen: bool) {
    let dir = tempfile::tempdir().unwrap();
    let c = context_for(9904);
    let mut bus = setup::<Alternative>(&dir);
    let mut inbox = bind(&bus);
    start(&bus, &c);
    match balance {
        Balance::Ready => (),
        Balance::Failed => {
            bus.publish_strict(fail(&c, STEP_BALANCE)).unwrap();
            drain(&bus);
            assert!(history(&bus, &c).contains(&"step_failed"));
        }
        Balance::Expired => {
            let now = SagaContext::now_millis();
            let accepted = AcceptedWorkflowStep {
                context: c.try_next_step(STEP_BALANCE).unwrap(),
                participant_id: "balance".into(),
                execution_id: StepExecutionId::try_new("balance-9904").unwrap(),
                policy: AcceptedStepPolicy::try_new(
                    Duration::from_millis(300),
                    Duration::from_secs(60),
                    AcceptedStepTimeoutOutcome::FailStep {
                        requires_compensation: false,
                    },
                )
                .unwrap(),
                saga_input: vec![42],
                compensation_data: vec![],
                accepted_at_millis: now,
                deadline_at_millis: now + 300,
                hard_deadline_at_millis: now + 60_000,
            };
            bus.publish_strict(accepted.step_accepted_event()).unwrap();
            drain(&bus);
            assert!(history(&bus, &c).contains(&"step_accepted"));
            wait_until(WAIT, || history(&bus, &c).contains(&"step_failed"));
            drain(&bus);
        }
    }
    if reopen {
        close(bus);
        bus = setup::<Alternative>(&dir);
        inbox = bind(&bus);
        bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
    }
    let late = SagaChoreographyEvent::step_completed(
        c.try_next_step(STEP_BALANCE).unwrap(),
        vec![1],
        vec![42],
        false,
    );
    for _ in 0..2 {
        bus.publish_strict(late.clone()).unwrap();
        drain(&bus);
    }
    let mut order = actor(
        &bus,
        &dir,
        "order",
        STEP_ORDER,
        DependencySpec::After(STEP_BALANCE),
    );
    let queued = std::mem::take(&mut *inbox.lock().unwrap());
    for event in queued {
        apply(&mut order, event);
    }
    drain(&bus);
    assert_eq!(
        order.executed_count,
        usize::from(matches!(balance, Balance::Ready)),
        "{:?}",
        history(&bus, &c)
    );
    if !matches!(balance, Balance::Ready) {
        bus.publish_strict(done(&c, STEP_POSITION)).unwrap();
        drain(&bus);
    }
    assert!(history(&bus, &c).contains(&"saga_completed"));
}

#[test]
fn failed_branch_effect_is_retained_without_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let c = context_for(9908);
    let bus = setup::<Alternative>(&dir);
    let inbox = bind(&bus);
    start(&bus, &c);
    bus.publish_strict(fail(&c, STEP_BALANCE)).unwrap();
    drain(&bus);
    let effect = done(&c, STEP_BALANCE);
    bus.publish_strict(effect.clone()).unwrap();
    drain(&bus);
    assert!(history(&bus, &c).ends_with(&["step_completed", "saga_quarantined"]));
    assert!(!inbox.lock().unwrap().contains(&effect));
}

#[test]
fn valid_alternative_control() {
    branch(Balance::Ready, false);
}
#[test]
fn failed_branch_cannot_trigger_order() {
    branch(Balance::Failed, false);
}
#[test]
fn failed_branch_cannot_trigger_order_after_reopen() {
    branch(Balance::Failed, true);
}

#[test]
fn expired_branch_cannot_trigger_order() {
    branch(Balance::Expired, false);
}

fn acceptance_order(with_acceptance: bool) {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Order>(&dir);
    let c = context_for(9905);
    bind(&bus);
    start(&bus, &c);
    if with_acceptance {
        let now = c.event_timestamp_millis();
        let accepted = AcceptedWorkflowStep {
            context: c.clone(),
            participant_id: "position".into(),
            execution_id: StepExecutionId::try_new("position-9905").unwrap(),
            policy: AcceptedStepPolicy::try_new(
                Duration::from_secs(30),
                Duration::from_secs(60),
                AcceptedStepTimeoutOutcome::QuarantineSaga,
            )
            .unwrap(),
            saga_input: vec![42],
            compensation_data: vec![2],
            accepted_at_millis: now,
            deadline_at_millis: now + 30_000,
            hard_deadline_at_millis: now + 60_000,
        };
        bus.publish_strict(accepted.step_accepted_event()).unwrap();
        drain(&bus);
        assert!(history(&bus, &c).contains(&"step_accepted"));
    }
    for event in [
        done(&c, STEP_BALANCE),
        done(&c, STEP_POSITION),
        // Duplicate evidence must not change the last real completion.
        done(&c, STEP_BALANCE),
        fail(&c, STEP_ORDER),
    ] {
        bus.publish_strict(event).unwrap();
        drain(&bus);
    }
    assert_eq!(
        requests(&bus, &c),
        [STEP_POSITION],
        "{:?}",
        history(&bus, &c)
    );
    close(bus);
    let bus = setup::<Order>(&dir);
    bind(&bus);
    bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
    ack(&bus, &c, STEP_POSITION);
    assert_eq!(requests(&bus, &c), [STEP_POSITION, STEP_BALANCE]);
    ack(&bus, &c, STEP_BALANCE);
    assert_eq!(history(&bus, &c).last(), Some(&"saga_failed"));
}

#[test]
fn completion_order_control() {
    acceptance_order(false);
}

#[test]
fn acceptance_must_not_replace_completion_order() {
    acceptance_order(true);
}

fn reopen_second_request(early_start: bool) {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Order>(&dir);
    let c = context_for(9906);
    rollback(&bus, &c, [STEP_POSITION, STEP_BALANCE]);
    assert_eq!(requests(&bus, &c), [STEP_BALANCE]);
    if early_start {
        bus.publish_strict(SagaChoreographyEvent::CompensationStarted {
            context: c.try_next_step(STEP_POSITION).unwrap(),
        })
        .unwrap();
        drain(&bus);
    }
    ack(&bus, &c, STEP_BALANCE);
    if early_start {
        assert_eq!(requests(&bus, &c), [STEP_BALANCE]);
    } else {
        assert_eq!(requests(&bus, &c), [STEP_BALANCE, STEP_POSITION]);
    }
    close(bus);
    let bus = setup::<Order>(&dir);
    let inbox = bind(&bus);
    bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
    drain(&bus);
    let h = history(&bus, &c);
    let count = inbox
        .lock()
        .unwrap()
        .iter()
        .filter(|event| {
            matches!(event,
                SagaChoreographyEvent::CompensationRequested { steps_to_compensate, .. }
                if steps_to_compensate.first().map(AsRef::as_ref)==Some(STEP_POSITION)
            )
        })
        .count();
    assert_eq!(count, usize::from(!early_start), "{h:?}");
    assert_eq!(h.contains(&"saga_quarantined"), early_start, "{h:?}");
    assert!(!h.contains(&"saga_failed"));
}

#[test]
fn second_request_after_reopen_control() {
    reopen_second_request(false);
}

#[test]
fn unrequested_start_cannot_suppress_recovered_undo() {
    reopen_second_request(true);
}

#[test]
fn rejected_progress_does_not_report_rejected_start() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Order>(&dir);
    let c = context_for(9907);
    bind(&bus);
    start(&bus, &c);
    drain(&bus);
    let err = bus
        .publish_strict(SagaChoreographyEvent::StepStarted {
            context: c.try_next_step("undeclared_step").unwrap(),
        })
        .unwrap_err();
    assert!(history(&bus, &c).contains(&"saga_started"));
    assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
    assert!(
        err.to_string().contains("undeclared_step")
            && !err.to_string().contains("saga start admission rejected"),
        "{err}"
    );
}

#[test]
fn completion_buffered_behind_its_own_failure_cannot_trigger_order() {
    let dir = tempfile::tempdir().unwrap();
    let bus = setup::<Alternative>(&dir);
    let c = context_for(9909);
    let inbox = bind(&bus);
    start(&bus, &c);
    let nested = bus.clone();
    let late = SagaChoreographyEvent::step_completed(
        c.try_next_step(STEP_BALANCE).unwrap(),
        vec![1],
        vec![42],
        false,
    );
    let effect = late.clone();
    let (tx, rx) = mpsc::channel();
    let sub = bus
        .subscribe_checked_fn(SAGA_TYPE, move |event| {
            if matches!(event, SagaChoreographyEvent::StepFailed { .. }) {
                tx.send(nested.publish_strict(late.clone())).unwrap();
            }
            true
        })
        .unwrap();
    bus.publish_strict(fail(&c, STEP_BALANCE)).unwrap();
    bus.unsubscribe(sub);
    assert_eq!(rx.recv_timeout(WAIT).unwrap().unwrap().delivered, 1);
    drain(&bus);
    assert!(!inbox.lock().unwrap().contains(&effect));
    assert!(history(&bus, &c).ends_with(&["step_failed", "step_completed"]));
    bus.publish_strict(done(&c, STEP_POSITION)).unwrap();
    drain(&bus);
    assert_eq!(history(&bus, &c).last(), Some(&"saga_completed"));
}
