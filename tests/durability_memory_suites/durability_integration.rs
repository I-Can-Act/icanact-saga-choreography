use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[cfg(feature = "lmdb")]
use icanact_saga_choreography::durability::AcceptedStepCompletion;
use icanact_saga_choreography::durability::{
    ActiveSagaExecution, ActiveSagaExecutionPhase, HasActiveSagaExecution,
    PANIC_QUARANTINE_PUBLISH_KEY, RecoveryDecision, SagaIngress, classify_recovery,
    is_panic_quarantine_reason, panic_message_from_payload, panic_quarantine_reason,
    panic_quarantine_reason_from_entries, publish_active_saga_panic_quarantine,
    recover_and_publish_participant_startup, recover_participant_startup_for_saga_type,
    run_phase_quarantined,
};
use icanact_saga_choreography::resolver::TERMINAL_RESOLVER_STEP;
use icanact_saga_choreography::state::SagaStateEntry;
use icanact_saga_choreography::storage::{
    JournalEntry, JournalError, ParticipantEvent, StoreAdmission,
};
#[cfg(feature = "lmdb")]
use icanact_saga_choreography::{AcceptedStepPolicy, AcceptedStepTimeoutOutcome, SagaStateExt};
use icanact_saga_choreography::{
    CompensationError, DependencySpec, HasSagaParticipantSupport, InMemoryParticipantStore,
    ParticipantStore, SagaChoreographyBus, SagaChoreographyEvent, SagaContext, SagaId,
    SagaParticipant, SagaParticipantSupport, StepError, StepExecutionId, StepOutput,
};

const ORDER_LIFECYCLE: &str = "order_lifecycle";
const TEST_STEP: &str = "test_step";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExecuteMode {
    Normal,
    DropStateBeforeReturn,
}

struct TestParticipant<S: ParticipantStore = InMemoryParticipantStore> {
    step_name: &'static str,
    mode: ExecuteMode,
    saga: SagaParticipantSupport<S>,
    active_saga_execution: Option<ActiveSagaExecution>,
}

impl TestParticipant {
    fn new(step_name: &'static str, mode: ExecuteMode) -> Self {
        Self {
            step_name,
            mode,
            saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
            active_saga_execution: None,
        }
    }
}

impl<S: ParticipantStore> HasSagaParticipantSupport for TestParticipant<S> {
    type Store = S;

    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }

    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

#[cfg(feature = "lmdb")]
struct LmdbAcceptedStepActor {
    saga: SagaParticipantSupport<icanact_saga_choreography::LmdbParticipantStore>,
}

#[cfg(feature = "lmdb")]
impl HasSagaParticipantSupport for LmdbAcceptedStepActor {
    type Store = icanact_saga_choreography::LmdbParticipantStore;

    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }

    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl<S: ParticipantStore> HasActiveSagaExecution for TestParticipant<S> {
    fn active_saga_execution_slot(&mut self) -> &mut Option<ActiveSagaExecution> {
        &mut self.active_saga_execution
    }
}

impl<S: ParticipantStore> SagaParticipant for TestParticipant<S> {
    fn step_name(&self) -> &str {
        self.step_name
    }

    fn saga_types(&self) -> &[&'static str] {
        &[ORDER_LIFECYCLE, "mature_pool_refresh"]
    }

    fn depends_on(&self) -> DependencySpec {
        DependencySpec::OnSagaStart
    }

    fn execute_step(
        &mut self,
        _context: &SagaContext,
        _input: &[u8],
    ) -> Result<StepOutput, StepError> {
        if self.mode == ExecuteMode::DropStateBeforeReturn {
            self.saga.clear_volatile_state();
        }

        Ok(StepOutput::Completed {
            output: b"ok".to_vec(),
            compensation_data: vec![],
        })
    }

    fn compensate_step(
        &mut self,
        _context: &SagaContext,
        _compensation_data: &[u8],
    ) -> Result<icanact_saga_choreography::CompensationOutput, CompensationError> {
        Ok(icanact_saga_choreography::CompensationOutput::Completed)
    }
}

fn context(saga_id: u64, saga_type: &'static str, step_name: &'static str) -> SagaContext {
    let now = SagaContext::now_millis();
    SagaContext::try_from_parts(
        SagaId::new(saga_id),
        saga_type,
        step_name,
        saga_id,
        saga_id,
        saga_id,
        0,
        0,
        [0; 32],
        now,
        now,
    )
    .unwrap()
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_open_recovers_accepted_step_metadata_for_restart_completion() {
    let temp = tempfile::tempdir().expect("tempdir should open");
    let ctx = context(90, ORDER_LIFECYCLE, TEST_STEP);
    let execution_id = StepExecutionId::new("external-90");
    let policy = AcceptedStepPolicy::try_new(
        std::time::Duration::from_secs(60),
        std::time::Duration::from_secs(60),
        AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        },
    )
    .expect("valid policy");

    let support =
        open_lmdb_participant_support_for_saga_type(temp.path(), TEST_STEP, ORDER_LIFECYCLE)
            .expect("support should open before restart");
    let mut actor = LmdbAcceptedStepActor { saga: support };
    let now = actor.now_millis();
    actor
        .accept_step(
            ctx.clone(),
            "order-manager".into(),
            execution_id.clone(),
            policy,
            b"order-input".to_vec(),
            Vec::new(),
            now,
        )
        .expect("step should be accepted before restart");
    drop(actor);

    let support =
        open_lmdb_participant_support_for_saga_type(temp.path(), TEST_STEP, ORDER_LIFECYCLE)
            .expect("support should reopen after restart");
    let mut reopened = LmdbAcceptedStepActor { saga: support };
    let completed = reopened
        .accepted_step(ORDER_LIFECYCLE, ctx.saga_id(), execution_id)
        .complete(AcceptedStepCompletion {
            completed_at_millis: 1_700_000_000_900,
            output: b"completed-after-lmdb-restart".to_vec(),
            compensation_data: Vec::new(),
        })
        .expect("recovered accepted step should complete after lmdb restart");

    assert!(matches!(
        completed,
        SagaChoreographyEvent::StepCompleted {
            ref context,
            ref output,
            ..
        } if context.saga_id() == ctx.saga_id()
            && context.event_timestamp_millis() == 1_700_000_000_900
            && output == b"completed-after-lmdb-restart"
    ));
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_open_recovers_accepted_steps_for_each_declared_saga_type() {
    const OPEN_POSITION: &str = "open_position";
    const CLOSE_POSITION: &str = "close_position";

    let temp = tempfile::tempdir().expect("tempdir should open");
    let open_context = context(190, OPEN_POSITION, TEST_STEP);
    let close_context = context(191, CLOSE_POSITION, TEST_STEP);
    let policy = AcceptedStepPolicy::try_new(
        std::time::Duration::from_secs(60),
        std::time::Duration::from_secs(60),
        AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: true,
        },
    )
    .expect("valid policy");
    let support = open_lmdb_participant_support_for_saga_types(
        temp.path(),
        TEST_STEP,
        &[OPEN_POSITION, CLOSE_POSITION],
    )
    .expect("multi-workflow support should open before restart");
    let mut actor = LmdbAcceptedStepActor { saga: support };
    let now = actor.now_millis();
    actor
        .accept_step(
            open_context.clone(),
            "order-manager".into(),
            StepExecutionId::new("open-190"),
            policy.clone(),
            b"open-input".to_vec(),
            Vec::new(),
            now,
        )
        .expect("open workflow step should be accepted");
    actor
        .accept_step(
            close_context.clone(),
            "order-manager".into(),
            StepExecutionId::new("close-191"),
            policy,
            b"close-input".to_vec(),
            Vec::new(),
            now,
        )
        .expect("close workflow step should be accepted");
    drop(actor);

    let support = open_lmdb_participant_support_for_saga_types(
        temp.path(),
        TEST_STEP,
        &[OPEN_POSITION, CLOSE_POSITION],
    )
    .expect("multi-workflow support should reopen after restart");
    assert!(support.has_accepted_workflow_step_for_type(OPEN_POSITION, open_context.saga_id()));
    assert!(support.has_accepted_workflow_step_for_type(CLOSE_POSITION, close_context.saga_id()));
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_multi_saga_open_only_replays_stale_journal_with_exact_type_evidence() {
    const OPEN_POSITION: &str = "open_position";
    const CLOSE_POSITION: &str = "close_position";

    let temp = tempfile::tempdir().expect("tempdir should open");
    let support = open_lmdb_participant_support_for_saga_types(
        temp.path(),
        TEST_STEP,
        &[OPEN_POSITION, CLOSE_POSITION],
    )
    .expect("multi-workflow support should open");
    let unidentified_ctx = context(192, OPEN_POSITION, TEST_STEP);
    let typed_ctx = SagaContext::try_from_parts(
        SagaId::new(193),
        OPEN_POSITION,
        TEST_STEP,
        193,
        193,
        193,
        0,
        0,
        [0; 32],
        9_001,
        9_001,
    )
    .unwrap();
    support
        .store()
        .append_for_run(
            &unidentified_ctx,
            ParticipantEvent::Quarantined {
                reason: panic_quarantine_reason(
                    ActiveSagaExecutionPhase::StepExecution,
                    "untyped panic",
                ),
                quarantined_at_millis: SagaContext::now_millis(),
            },
        )
        .expect("untyped legacy event should persist");
    support
        .store()
        .append_for_run(
            &typed_ctx,
            ParticipantEvent::ParticipantRunRecorded {
                saga_type: OPEN_POSITION.into(),
                saga_started_at_millis: 9_001,
                recorded_at_millis: 9_001,
            },
        )
        .expect("typed run identity should persist");
    support
        .store()
        .append_for_run(
            &typed_ctx,
            ParticipantEvent::Quarantined {
                reason: panic_quarantine_reason(
                    ActiveSagaExecutionPhase::StepExecution,
                    "typed panic",
                ),
                quarantined_at_millis: SagaContext::now_millis(),
            },
        )
        .expect("typed stale execution should persist");
    drop(support);

    let err = match open_lmdb_participant_support_for_saga_types(
        temp.path(),
        TEST_STEP,
        &[OPEN_POSITION, CLOSE_POSITION],
    ) {
        Err(err) => err,
        Ok(_) => panic!("untyped recovery evidence must fail closed"),
    };
    assert!(err.contains("operator reconciliation required"));
    let store =
        icanact_saga_choreography::LmdbParticipantStore::open(temp.path(), TEST_STEP).unwrap();
    store
        .prune_for_saga_type(OPEN_POSITION, SagaId::new(192))
        .expect("explicit operator reconciliation removes unidentified history");
    drop(store);
    let support = open_lmdb_participant_support_for_saga_types(
        temp.path(),
        TEST_STEP,
        &[OPEN_POSITION, CLOSE_POSITION],
    )
    .expect("multi-workflow support should reopen");
    assert!(matches!(
        support.startup_recovery_events(),
        [SagaChoreographyEvent::SagaQuarantined { context, .. }]
            if context.saga_id() == SagaId::new(193)
                && context.saga_type() == OPEN_POSITION
                && context.saga_started_at_millis() == 9_001
    ));
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_open_does_not_rehydrate_expired_accepted_step() {
    let temp = tempfile::tempdir().expect("tempdir should open");
    let ctx = context(91, ORDER_LIFECYCLE, TEST_STEP);
    let execution_id = StepExecutionId::new("external-91");
    let support =
        open_lmdb_participant_support_for_saga_type(temp.path(), TEST_STEP, ORDER_LIFECYCLE)
            .expect("support should open before restart");
    support
        .store()
        .append_for_run(
            &ctx,
            ParticipantEvent::AcceptedStepRecorded {
                context: ctx.clone(),
                participant_id: "order-manager".into(),
                execution_id: execution_id.clone(),
                saga_input: Vec::new(),
                compensation_data: Vec::new(),
                idle_timeout_millis: 1,
                hard_timeout_millis: 1,
                timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: false,
                },
                accepted_at_millis: 1,
                deadline_at_millis: 1,
                hard_deadline_at_millis: 1,
            },
        )
        .expect("accepted metadata append should succeed");
    drop(support);

    let support =
        open_lmdb_participant_support_for_saga_type(temp.path(), TEST_STEP, ORDER_LIFECYCLE)
            .expect("support should reopen after restart");
    assert_eq!(support.accepted_workflow_step_count(), 0);
    assert!(
        support
            .startup_recovery_events()
            .iter()
            .any(|event| matches!(
                event,
                SagaChoreographyEvent::StepFailed { context, .. } if context.saga_id() == ctx.saga_id()
            )),
        "expired accepted step should recover as timeout event"
    );
    let mut reopened = LmdbAcceptedStepActor { saga: support };
    let completion = AcceptedStepCompletion {
        completed_at_millis: SagaContext::now_millis(),
        output: Vec::new(),
        compensation_data: Vec::new(),
    };
    assert!(matches!(
        reopened
            .accepted_step(ORDER_LIFECYCLE, ctx.saga_id(), execution_id)
            .complete(completion),
        Ok(SagaChoreographyEvent::SagaQuarantined { .. })
    ));
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_open_rehydrates_expired_compensable_step_with_forward_tombstone() {
    let temp = tempfile::tempdir().expect("tempdir should open");
    let ctx = context(92, ORDER_LIFECYCLE, TEST_STEP);
    let execution_id = StepExecutionId::new("external-92");
    let support =
        open_lmdb_participant_support_for_saga_type(temp.path(), TEST_STEP, ORDER_LIFECYCLE)
            .expect("support should open before restart");
    support
        .store()
        .append_for_run(
            &ctx,
            ParticipantEvent::AcceptedStepRecorded {
                context: ctx.clone(),
                participant_id: "order-manager".into(),
                execution_id: execution_id.clone(),
                saga_input: b"create-order-input".to_vec(),
                compensation_data: b"cancel-order-92".to_vec(),
                idle_timeout_millis: 1,
                hard_timeout_millis: 1,
                timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: true,
                },
                accepted_at_millis: 1,
                deadline_at_millis: 1,
                hard_deadline_at_millis: 1,
            },
        )
        .expect("accepted metadata append should succeed");
    drop(support);

    let support =
        open_lmdb_participant_support_for_saga_type(temp.path(), TEST_STEP, ORDER_LIFECYCLE)
            .expect("support should reopen after restart");
    assert_eq!(support.accepted_workflow_step_count(), 1);
    assert_eq!(support.resolved_workflow_step_count(), 1);
    assert_eq!(
        support
            .accepted_step_for_type(ORDER_LIFECYCLE, ctx.saga_id())
            .expect("expired compensable step must recover")
            .compensation_data,
        b"cancel-order-92"
    );
    assert!(
        support
            .startup_recovery_events()
            .iter()
            .any(|event| matches!(
                event,
                SagaChoreographyEvent::StepFailed {
                    context,
                    requires_compensation: true,
                    ..
                } if context.saga_id() == ctx.saga_id()
            ))
    );

    let mut reopened = LmdbAcceptedStepActor { saga: support };
    assert!(matches!(
        reopened
            .accepted_step(ORDER_LIFECYCLE, ctx.saga_id(), execution_id)
            .complete(AcceptedStepCompletion {
                completed_at_millis: SagaContext::now_millis(),
                output: b"stale-success".to_vec(),
                compensation_data: b"cancel-order-92".to_vec(),
            }),
        Ok(SagaChoreographyEvent::SagaQuarantined { .. })
    ));
}

#[test]
fn ingress_applies_side_effects_and_publishes_valid_emitted_events() {
    let mut participant = TestParticipant::new(TEST_STEP, ExecuteMode::Normal);

    let bus = SagaChoreographyBus::new();
    static DELIVERED_STEP_COMPLETED: AtomicUsize = AtomicUsize::new(0);
    DELIVERED_STEP_COMPLETED.store(0, Ordering::Relaxed);
    let _sub = bus
        .subscribe_checked_fn(ORDER_LIFECYCLE, move |event| {
            if matches!(event, SagaChoreographyEvent::StepCompleted { .. }) {
                DELIVERED_STEP_COMPLETED.fetch_add(1, Ordering::Relaxed);
            }
            true
        })
        .unwrap();
    participant.saga.attach_bus(bus).unwrap();

    let mut terminal_side_effect_calls = 0usize;
    let mut invalid_transition_calls = 0usize;
    let mut emitted_transition_calls = 0usize;

    let start = SagaChoreographyEvent::SagaStarted {
        context: context(10, ORDER_LIFECYCLE, "start"),
        payload: b"payload".to_vec(),
    };

    SagaIngress::sync_participant(&mut participant, start)
        .detached()
        .on_terminal(|_actor, _incoming| {
            terminal_side_effect_calls += 1;
        })
        .on_invalid(|_invalid| {
            invalid_transition_calls += 1;
        })
        .on_emitted(|_actor, _emitted| {
            emitted_transition_calls += 1;
        })
        .apply();

    assert_eq!(terminal_side_effect_calls, 0);
    assert_eq!(invalid_transition_calls, 0);
    assert_eq!(emitted_transition_calls, 2);
    assert_eq!(DELIVERED_STEP_COMPLETED.load(Ordering::Relaxed), 1);
    assert!(matches!(
        participant
            .saga
            .saga_state_for_type(ORDER_LIFECYCLE, SagaId::new(10)),
        Some(SagaStateEntry::Completed(_))
    ));
}

#[test]
fn ingress_suppresses_invalid_emitted_transition_when_state_is_missing() {
    let mut participant = TestParticipant::new(TEST_STEP, ExecuteMode::DropStateBeforeReturn);

    let bus = SagaChoreographyBus::new();
    static DELIVERED_STEP_COMPLETED: AtomicUsize = AtomicUsize::new(0);
    DELIVERED_STEP_COMPLETED.store(0, Ordering::Relaxed);
    let _sub = bus
        .subscribe_checked_fn(ORDER_LIFECYCLE, move |event| {
            if matches!(event, SagaChoreographyEvent::StepCompleted { .. }) {
                DELIVERED_STEP_COMPLETED.fetch_add(1, Ordering::Relaxed);
            }
            true
        })
        .unwrap();
    participant.saga.attach_bus(bus).unwrap();

    let mut invalid_transition_calls = 0usize;
    let mut emitted_transition_calls = 0usize;

    let start = SagaChoreographyEvent::SagaStarted {
        context: context(11, ORDER_LIFECYCLE, "start"),
        payload: b"payload".to_vec(),
    };

    SagaIngress::sync_participant(&mut participant, start)
        .detached()
        .on_invalid(|_invalid| {
            invalid_transition_calls += 1;
        })
        .on_emitted(|_actor, _emitted| {
            emitted_transition_calls += 1;
        })
        .apply();

    assert_eq!(invalid_transition_calls, 1);
    assert_eq!(emitted_transition_calls, 1);
    assert_eq!(DELIVERED_STEP_COMPLETED.load(Ordering::Relaxed), 0);
    assert!(
        participant
            .saga
            .saga_state_for_type(ORDER_LIFECYCLE, SagaId::new(11))
            .is_none()
    );
}

#[test]
fn panic_quarantine_records_journal_marks_dedupe_and_publishes() {
    let mut participant = TestParticipant::new(TEST_STEP, ExecuteMode::Normal);

    let bus = SagaChoreographyBus::new();
    static DELIVERED_QUARANTINE: AtomicUsize = AtomicUsize::new(0);
    DELIVERED_QUARANTINE.store(0, Ordering::Relaxed);
    let _sub = bus
        .subscribe_checked_fn(ORDER_LIFECYCLE, move |event| {
            if matches!(event, SagaChoreographyEvent::SagaQuarantined { .. }) {
                DELIVERED_QUARANTINE.fetch_add(1, Ordering::Relaxed);
            }
            true
        })
        .unwrap();
    participant.saga.attach_bus(bus).unwrap();

    let saga_context = context(12, ORDER_LIFECYCLE, TEST_STEP);

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run_phase_quarantined(
            &mut participant,
            &saga_context,
            ActiveSagaExecutionPhase::StepExecution,
            (TEST_STEP, TEST_STEP),
            |_actor| -> () {
                panic!("panic-from-test");
            },
        )
    }));

    assert!(
        result.is_err(),
        "panic should be rethrown after quarantine publish"
    );
    assert!(participant.active_saga_execution.is_none());
    assert_eq!(DELIVERED_QUARANTINE.load(Ordering::Relaxed), 1);

    let entries = participant
        .saga
        .store()
        .read_for_saga_type(ORDER_LIFECYCLE, saga_context.saga_id())
        .expect("journal read should succeed");
    let panic_reason = panic_quarantine_reason_from_entries(&entries)
        .expect("panic quarantine reason should be recorded");
    assert!(is_panic_quarantine_reason(panic_reason.as_ref()));

    assert!(
        participant
            .saga
            .store()
            .check_and_mark_for_run(&saga_context, PANIC_QUARANTINE_PUBLISH_KEY)
            .map(|fresh| !fresh)
            .expect("dedupe contains should succeed")
    );
}

#[test]
fn recovery_collection_replays_panic_quarantine_once_and_classifies_states() {
    let journal = InMemoryParticipantStore::new();

    let saga_id = SagaId::new(13);
    let ctx_13 = SagaContext::try_from_parts(
        saga_id,
        "mature_pool_refresh",
        "risk_gate",
        13,
        13,
        13,
        0,
        0,
        [0; 32],
        4_242,
        4_242,
    )
    .unwrap();
    let reason = panic_quarantine_reason(ActiveSagaExecutionPhase::CompensationExecution, "boom");
    // A panic can only follow an admitted run, whose identity the recovery must reuse.
    journal
        .append_for_run(
            &ctx_13,
            ParticipantEvent::ParticipantRunRecorded {
                saga_type: "mature_pool_refresh".into(),
                saga_started_at_millis: 4_242,
                recorded_at_millis: 4_242,
            },
        )
        .expect("run record should append");
    journal
        .append_for_run(
            &ctx_13,
            ParticipantEvent::Quarantined {
                reason,
                quarantined_at_millis: SagaContext::now_millis(),
            },
        )
        .expect("append should succeed");

    let bus = SagaChoreographyBus::new();
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_sink = std::sync::Arc::clone(&seen);
    let _sub = bus
        .subscribe_checked_fn("mature_pool_refresh", move |event| {
            seen_sink.lock().unwrap().push(event.clone());
            true
        })
        .unwrap();
    let mut support = SagaParticipantSupport::new(journal);
    support.attach_bus(bus).unwrap();
    let first = recover_and_publish_participant_startup(
        &mut support,
        &[("risk_gate", "mature_pool_refresh")],
    )
    .expect("startup recovery should publish");
    assert_eq!(first, 1);
    let captured = seen.lock().unwrap().clone();
    assert_eq!(captured.len(), 1);
    assert!(matches!(
        &captured[0],
        SagaChoreographyEvent::SagaQuarantined { context, .. }
            if context.saga_type() == "mature_pool_refresh"
                && context.saga_started_at_millis() == 4_242
    ));

    let second = recover_and_publish_participant_startup(
        &mut support,
        &[("risk_gate", "mature_pool_refresh")],
    )
    .expect("startup recovery should collect");
    assert_eq!(second, 0, "dedupe should prevent duplicate replay events");

    let stale_entries = vec![JournalEntry {
        sequence: 1,
        recorded_at_millis: 100,
        event: ParticipantEvent::StepExecutionStarted {
            attempt: 1,
            started_at_millis: 100,
        },
    }];
    assert_eq!(
        classify_recovery(&stale_entries, 10_000),
        RecoveryDecision::QuarantineStale
    );

    let accepted_entries = vec![JournalEntry {
        sequence: 2,
        recorded_at_millis: 100,
        event: ParticipantEvent::AcceptedStepRecorded {
            context: context(14, ORDER_LIFECYCLE, TEST_STEP),
            participant_id: TEST_STEP.into(),
            execution_id: StepExecutionId::new("external-14"),
            saga_input: Vec::new(),
            compensation_data: Vec::new(),
            idle_timeout_millis: 1_000,
            hard_timeout_millis: 20_000,
            timeout_outcome: icanact_saga_choreography::AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: false,
            },
            accepted_at_millis: 100,
            deadline_at_millis: 1_100,
            hard_deadline_at_millis: 20_100,
        },
    }];
    assert_eq!(
        classify_recovery(&accepted_entries, 1_000),
        RecoveryDecision::Continue
    );
    assert_eq!(
        classify_recovery(&accepted_entries, 10_000),
        RecoveryDecision::QuarantineStale
    );

    let expired_ctx = context(15, ORDER_LIFECYCLE, TEST_STEP);
    let expired_journal = InMemoryParticipantStore::new();
    expired_journal
        .append_for_run(
            &expired_ctx,
            ParticipantEvent::AcceptedStepRecorded {
                context: expired_ctx.clone(),
                participant_id: TEST_STEP.into(),
                execution_id: StepExecutionId::new("external-15"),
                saga_input: Vec::new(),
                // The accepted step itself has no release, but the resolver may
                // still need to compensate an earlier completed effect.
                compensation_data: Vec::new(),
                idle_timeout_millis: 1,
                hard_timeout_millis: 1,
                timeout_outcome: icanact_saga_choreography::AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: true,
                },
                accepted_at_millis: 1,
                deadline_at_millis: 1,
                hard_deadline_at_millis: 1,
            },
        )
        .expect("append should succeed");
    let mut expired_support = SagaParticipantSupport::new(expired_journal);
    let expired =
        recover_participant_startup_for_saga_type(&mut expired_support, TEST_STEP, ORDER_LIFECYCLE)
            .expect("startup recovery should collect expired accepted step");
    assert!(matches!(
        expired.as_slice(),
        [SagaChoreographyEvent::StepAccepted {
            timeouts_enabled: false,
            ..
        }, SagaChoreographyEvent::StepFailed {
            error,
            requires_compensation: true,
            ..
        }] if error.contains("accepted step hard timeout after restart")
    ));

    let failed_ctx = context(16, ORDER_LIFECYCLE, TEST_STEP);
    let failed_journal = InMemoryParticipantStore::new();
    failed_journal
        .append_for_run(
            &failed_ctx,
            ParticipantEvent::AcceptedStepRecorded {
                context: failed_ctx.clone(),
                participant_id: TEST_STEP.into(),
                execution_id: StepExecutionId::new("external-16"),
                saga_input: b"input".to_vec(),
                compensation_data: b"release-external-16".to_vec(),
                idle_timeout_millis: 1_000,
                hard_timeout_millis: 20_000,
                timeout_outcome:
                    icanact_saga_choreography::AcceptedStepTimeoutOutcome::QuarantineSaga,
                accepted_at_millis: 100,
                deadline_at_millis: 101,
                hard_deadline_at_millis: 102,
            },
        )
        .expect("accepted step should be durable");
    failed_journal
        .append_for_run(
            &failed_ctx,
            ParticipantEvent::StepExecutionFailed {
                error: "authoritative order rejection".into(),
                requires_compensation: true,
                failed_at_millis: 200,
            },
        )
        .expect("accepted-step failure should be durable");
    let mut failed_support = SagaParticipantSupport::new(failed_journal);
    let failed =
        recover_participant_startup_for_saga_type(&mut failed_support, TEST_STEP, ORDER_LIFECYCLE)
            .expect("startup recovery should replay the durable accepted-step failure");
    assert!(matches!(
        failed.as_slice(),
        [SagaChoreographyEvent::StepAccepted {
            timeouts_enabled: false,
            ..
        }, SagaChoreographyEvent::StepFailed {
            context,
            participant_id,
            error,
            requires_compensation: true,
            ..
        }] if context.saga_id() == SagaId::new(16)
            && context.event_timestamp_millis() == 200
            && participant_id.as_ref() == TEST_STEP
            && error.as_ref() == "authoritative order rejection"
    ));

    let terminal_entries = vec![JournalEntry {
        sequence: 2,
        recorded_at_millis: 100,
        event: ParticipantEvent::CompensationCompleted {
            completed_at_millis: 100,
        },
    }];
    assert_eq!(
        classify_recovery(&terminal_entries, 10_000),
        RecoveryDecision::TerminalNoAction
    );

    let replay_entries = vec![JournalEntry {
        sequence: 3,
        recorded_at_millis: 100,
        event: ParticipantEvent::Quarantined {
            reason: panic_quarantine_reason(ActiveSagaExecutionPhase::StepExecution, "panic"),
            quarantined_at_millis: 100,
        },
    }];
    assert_eq!(
        classify_recovery(&replay_entries, 10_000),
        RecoveryDecision::ReplayPanicQuarantine
    );
}

#[derive(Clone)]
struct ToggleFailJournal {
    fail_appends: std::sync::Arc<AtomicBool>,
    failed_appends: std::sync::Arc<AtomicUsize>,
    inner: std::sync::Arc<InMemoryParticipantStore>,
}

impl ToggleFailJournal {
    fn new() -> Self {
        Self {
            fail_appends: std::sync::Arc::new(AtomicBool::new(false)),
            failed_appends: std::sync::Arc::new(AtomicUsize::new(0)),
            inner: std::sync::Arc::new(InMemoryParticipantStore::new()),
        }
    }
}

impl ParticipantStore for ToggleFailJournal {
    fn check_and_mark_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<bool, JournalError> {
        self.inner.check_and_mark_for_run(context, key)
    }
    fn is_processed_for_run(&self, context: &SagaContext, key: &str) -> Result<bool, JournalError> {
        self.inner.is_processed_for_run(context, key)
    }
    fn remove_processed_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<(), JournalError> {
        self.inner.remove_processed_for_run(context, key)
    }
    fn append_batch_for_run(
        &self,
        context: &SagaContext,
        events: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, JournalError> {
        if self.fail_appends.load(Ordering::SeqCst) {
            self.failed_appends.fetch_add(1, Ordering::SeqCst);
            return Err(JournalError::Storage(
                "append failed in ToggleFailJournal".into(),
            ));
        }
        self.inner.append_batch_for_run(context, events)
    }
    fn append_batch_for_run_if_unchanged(
        &self,
        context: &SagaContext,
        expected_last_seq: Option<u64>,
        events: Vec<ParticipantEvent>,
    ) -> Result<Option<Vec<u64>>, JournalError> {
        if self.fail_appends.load(Ordering::SeqCst) {
            self.failed_appends.fetch_add(1, Ordering::SeqCst);
            return Err(JournalError::Storage(
                "append failed in ToggleFailJournal".into(),
            ));
        }
        self.inner
            .append_batch_for_run_if_unchanged(context, expected_last_seq, events)
    }
    fn admit_and_record_intent(
        &self,
        context: &SagaContext,
        key: &str,
        trigger: &str,
    ) -> Result<StoreAdmission, JournalError> {
        if self.fail_appends.load(Ordering::SeqCst) {
            self.failed_appends.fetch_add(1, Ordering::SeqCst);
            return Err(JournalError::Storage(
                "append failed in ToggleFailJournal".into(),
            ));
        }
        self.inner.admit_and_record_intent(context, key, trigger)
    }
    fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
        self.inner.unresolved_saga_ids()
    }
    fn compact_terminal_detail(&self, limit: usize) -> Result<usize, JournalError> {
        self.inner.compact_terminal_detail(limit)
    }
    fn prune_resolved_before(&self, cutoff: u64, limit: usize) -> Result<usize, JournalError> {
        self.inner.prune_resolved_before(cutoff, limit)
    }
    fn append_for_run(
        &self,
        context: &SagaContext,
        event: ParticipantEvent,
    ) -> Result<u64, JournalError> {
        if self.fail_appends.load(Ordering::SeqCst) {
            self.failed_appends.fetch_add(1, Ordering::SeqCst);
            return Err(JournalError::Storage(
                "append failed in ToggleFailJournal".into(),
            ));
        }
        self.inner.append_for_run(context, event)
    }
    fn read_for_saga_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Result<Vec<JournalEntry>, JournalError> {
        self.inner.read_for_saga_type(saga_type, saga_id)
    }
    fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
        self.inner.list_sagas()
    }
    fn prune_for_saga_type(&self, saga_type: &str, saga_id: SagaId) -> Result<(), JournalError> {
        self.inner.prune_for_saga_type(saga_type, saga_id)
    }
}

#[derive(Clone)]
struct StaticJournal {
    failed_appends: std::sync::Arc<AtomicUsize>,
    inner: std::sync::Arc<InMemoryParticipantStore>,
    rows: Vec<(SagaId, Vec<JournalEntry>)>,
}

impl StaticJournal {
    fn new(rows: Vec<(SagaId, Vec<JournalEntry>)>) -> Self {
        Self {
            rows,
            failed_appends: std::sync::Arc::new(AtomicUsize::new(0)),
            inner: std::sync::Arc::new(InMemoryParticipantStore::new()),
        }
    }
}

impl ParticipantStore for StaticJournal {
    fn check_and_mark_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<bool, JournalError> {
        self.inner.check_and_mark_for_run(context, key)
    }
    fn is_processed_for_run(&self, context: &SagaContext, key: &str) -> Result<bool, JournalError> {
        self.inner.is_processed_for_run(context, key)
    }
    fn remove_processed_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<(), JournalError> {
        self.inner.remove_processed_for_run(context, key)
    }
    fn append_batch_for_run(
        &self,
        context: &SagaContext,
        events: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, JournalError> {
        let _ = (context, events);
        Err(JournalError::Storage("static store is read-only".into()))
    }
    fn append_batch_for_run_if_unchanged(
        &self,
        context: &SagaContext,
        expected_last_seq: Option<u64>,
        events: Vec<ParticipantEvent>,
    ) -> Result<Option<Vec<u64>>, JournalError> {
        let _ = (context, expected_last_seq, events);
        Err(JournalError::Storage("static store is read-only".into()))
    }
    fn admit_and_record_intent(
        &self,
        context: &SagaContext,
        key: &str,
        trigger: &str,
    ) -> Result<StoreAdmission, JournalError> {
        let _ = (context, key, trigger);
        Err(JournalError::Storage("static store is read-only".into()))
    }
    fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
        self.list_sagas()
    }
    fn compact_terminal_detail(&self, limit: usize) -> Result<usize, JournalError> {
        self.inner.compact_terminal_detail(limit)
    }
    fn prune_resolved_before(&self, cutoff: u64, limit: usize) -> Result<usize, JournalError> {
        self.inner.prune_resolved_before(cutoff, limit)
    }

    fn append_for_run(
        &self,
        _context: &SagaContext,
        _event: ParticipantEvent,
    ) -> Result<u64, JournalError> {
        self.failed_appends.fetch_add(1, Ordering::SeqCst);
        Err(JournalError::Storage(
            "append not supported in StaticJournal".into(),
        ))
    }

    fn read_for_saga_type(
        &self,
        _saga_type: &str,
        saga_id: SagaId,
    ) -> Result<Vec<JournalEntry>, JournalError> {
        Ok(self
            .rows
            .iter()
            .find(|(id, _)| *id == saga_id)
            .map(|(_, entries)| entries.clone())
            .unwrap_or_default())
    }

    fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
        Ok(self.rows.iter().map(|(id, _)| *id).collect())
    }

    fn prune_for_saga_type(&self, _saga_type: &str, _saga_id: SagaId) -> Result<(), JournalError> {
        Ok(())
    }
}

#[test]
fn helper_and_wrapper_apis_cover_default_branches() {
    let static_payload: &'static str = "boom-static";
    assert_eq!(
        panic_message_from_payload(&static_payload as &(dyn std::any::Any + Send)),
        "boom-static".into()
    );

    let owned_payload = String::from("boom-owned");
    assert_eq!(
        panic_message_from_payload(&owned_payload as &(dyn std::any::Any + Send)),
        "boom-owned".into()
    );

    let numeric_payload: u64 = 99;
    assert_eq!(
        panic_message_from_payload(&numeric_payload as &(dyn std::any::Any + Send)),
        "panic (non-string payload)".into()
    );

    assert!(panic_quarantine_reason_from_entries(&[]).is_none());

    let non_quarantine_entries = vec![JournalEntry {
        sequence: 1,
        recorded_at_millis: 1,
        event: ParticipantEvent::StepExecutionStarted {
            attempt: 1,
            started_at_millis: 1,
        },
    }];
    assert!(panic_quarantine_reason_from_entries(&non_quarantine_entries).is_none());

    let non_panic_quarantine_entries = vec![JournalEntry {
        sequence: 2,
        recorded_at_millis: 2,
        event: ParticipantEvent::Quarantined {
            reason: "manual_quarantine".into(),
            quarantined_at_millis: 2,
        },
    }];
    assert!(panic_quarantine_reason_from_entries(&non_panic_quarantine_entries).is_none());

    assert_eq!(
        classify_recovery(&[], 10_000),
        RecoveryDecision::TerminalNoAction
    );

    let recent_entries = vec![JournalEntry {
        sequence: 3,
        recorded_at_millis: 9_900,
        event: ParticipantEvent::StepExecutionStarted {
            attempt: 1,
            started_at_millis: 9_900,
        },
    }];
    // An open forward intent has an unknown outcome and is unsafe at any age.
    assert_eq!(
        classify_recovery(&recent_entries, 10_000),
        RecoveryDecision::QuarantineStale
    );
    // An idle run record is healthy in-flight state however old it is.
    let idle_entries = vec![JournalEntry {
        sequence: 3,
        recorded_at_millis: 1,
        event: ParticipantEvent::ParticipantRunRecorded {
            saga_type: "mature_pool_refresh".into(),
            saga_started_at_millis: 1,
            recorded_at_millis: 1,
        },
    }];
    assert_eq!(
        classify_recovery(&idle_entries, 10_000),
        RecoveryDecision::Continue
    );

    let mut participant = TestParticipant::new(TEST_STEP, ExecuteMode::Normal);
    participant
        .saga
        .attach_bus(SagaChoreographyBus::new())
        .unwrap();
    SagaIngress::sync_participant(
        &mut participant,
        SagaChoreographyEvent::SagaStarted {
            context: context(77, ORDER_LIFECYCLE, "start"),
            payload: b"payload".to_vec(),
        },
    )
    .apply();
    assert!(matches!(
        participant
            .saga
            .saga_state_for_type(ORDER_LIFECYCLE, SagaId::new(77)),
        Some(SagaStateEntry::Completed(_))
    ));

    let normal_context = context(78, ORDER_LIFECYCLE, TEST_STEP);
    let returned_value = run_phase_quarantined(
        &mut participant,
        &normal_context,
        ActiveSagaExecutionPhase::CompensationExecution,
        (TEST_STEP, TEST_STEP),
        |_actor| -> u64 { 42 },
    );
    assert_eq!(returned_value, 42);
    assert!(participant.active_saga_execution.is_none());
}

#[test]
fn startup_recovery_collectors_cover_default_and_stale_paths() {
    let stale_saga = SagaId::new(88);
    let stale_journal = StaticJournal::new(vec![(
        stale_saga,
        vec![JournalEntry {
            sequence: 1,
            recorded_at_millis: 0,
            event: ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 0,
            },
        }],
    )]);
    let mut stale_support = SagaParticipantSupport::new(stale_journal);
    let error = recover_participant_startup_for_saga_type(
        &mut stale_support,
        "risk_gate",
        "mature_pool_refresh",
    )
    .expect_err("unidentified execution history must not fabricate a terminal outcome");
    assert!(format!("{error:?}").contains("reconciliation required"));

    let mixed_saga_empty = SagaId::new(90);
    let mixed_saga_continue = SagaId::new(91);
    let mixed_saga_terminal = SagaId::new(92);
    let mixed_journal = StaticJournal::new(vec![
        (mixed_saga_empty, vec![]),
        (
            mixed_saga_continue,
            // Healthy idle in-flight work: a run record with no open intent.
            vec![JournalEntry {
                sequence: 1,
                recorded_at_millis: SagaContext::now_millis(),
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: "mature_pool_refresh".into(),
                    saga_started_at_millis: SagaContext::now_millis(),
                    recorded_at_millis: SagaContext::now_millis(),
                },
            }],
        ),
        (
            mixed_saga_terminal,
            vec![
                JournalEntry {
                    sequence: 1,
                    recorded_at_millis: SagaContext::now_millis(),
                    event: ParticipantEvent::ParticipantRunRecorded {
                        saga_type: "mature_pool_refresh".into(),
                        saga_started_at_millis: SagaContext::now_millis(),
                        recorded_at_millis: SagaContext::now_millis(),
                    },
                },
                JournalEntry {
                    sequence: 2,
                    recorded_at_millis: SagaContext::now_millis(),
                    event: ParticipantEvent::CompensationCompleted {
                        completed_at_millis: SagaContext::now_millis(),
                    },
                },
            ],
        ),
    ]);
    let mut mixed_support = SagaParticipantSupport::new(mixed_journal);
    let mixed_events = recover_participant_startup_for_saga_type(
        &mut mixed_support,
        "risk_gate",
        "mature_pool_refresh",
    )
    .expect("startup recovery should collect");
    assert!(
        mixed_events.is_empty(),
        "empty, continue and terminal recovery states should not emit recovery events"
    );
}

#[test]
fn panic_quarantine_without_bus_does_not_mark_dedupe_key() {
    let mut support_without_bus = SagaParticipantSupport::new(InMemoryParticipantStore::new());
    let no_bus_context = context(93, ORDER_LIFECYCLE, TEST_STEP);
    publish_active_saga_panic_quarantine(
        &mut support_without_bus,
        &no_bus_context,
        ActiveSagaExecutionPhase::StepExecution,
        &"boom-without-bus",
        TEST_STEP,
        TEST_STEP.into(),
    );
    assert!(
        !support_without_bus
            .store()
            .check_and_mark_for_run(&no_bus_context, PANIC_QUARANTINE_PUBLISH_KEY)
            .map(|fresh| !fresh)
            .expect("dedupe contains should succeed"),
        "without bus delivery we should not mark panic quarantine dedupe key"
    );
}

#[cfg(feature = "lmdb")]
fn open_lmdb_participant_support_for_saga_types(
    base: &std::path::Path,
    participant_key: &str,
    saga_types: &[&str],
) -> Result<SagaParticipantSupport<icanact_saga_choreography::LmdbParticipantStore>, String> {
    let store = icanact_saga_choreography::LmdbParticipantStore::open(base, participant_key)
        .map_err(|err| err.to_string())?;
    let mut support = SagaParticipantSupport::new(store);
    let registrations: Vec<_> = saga_types
        .iter()
        .map(|kind| (participant_key, *kind))
        .collect();
    let events = icanact_saga_choreography::durability::recover_participants_startup(
        &mut support,
        &registrations,
    )
    .map_err(|err| format!("{err:?}"))?;
    Ok(support.with_startup_recovery_events(events))
}

#[cfg(feature = "lmdb")]
fn open_lmdb_participant_support_for_saga_type(
    base: &std::path::Path,
    participant_key: &str,
    saga_type: &str,
) -> Result<SagaParticipantSupport<icanact_saga_choreography::LmdbParticipantStore>, String> {
    open_lmdb_participant_support_for_saga_types(base, participant_key, &[saga_type])
}

#[test]
fn failed_terminal_tombstone_persistence_suppresses_terminal_side_effects() {
    let store = ToggleFailJournal::new();
    let mut saga = SagaParticipantSupport::new(store.clone());
    saga.attach_bus(SagaChoreographyBus::new()).unwrap();
    let mut participant = TestParticipant {
        step_name: TEST_STEP,
        mode: ExecuteMode::Normal,
        saga,
        active_saga_execution: None,
    };
    let ctx = context(501, ORDER_LIFECYCLE, "start");
    SagaIngress::sync_participant(
        &mut participant,
        SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: b"original".to_vec(),
        },
    )
    .on_terminal(|_, _| panic!("nonterminal must not invoke terminal side effects"))
    .apply();
    let rows = participant
        .saga
        .store()
        .read_for_saga_type(ORDER_LIFECYCLE, ctx.saga_id())
        .unwrap();
    store.fail_appends.store(true, Ordering::SeqCst);
    let resolver_ctx = SagaContext::try_from_parts(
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
    .unwrap();
    for terminal in [
        SagaChoreographyEvent::SagaCompleted {
            context: resolver_ctx.clone(),
        },
        SagaChoreographyEvent::SagaFailed {
            context: resolver_ctx,
            reason: "clean failure".into(),
            failure: None,
        },
    ] {
        let before_attempts = participant
            .saga
            .store()
            .failed_appends
            .load(Ordering::SeqCst);
        let mut calls = 0;
        SagaIngress::sync_participant(&mut participant, terminal)
            .on_terminal(|_, _| calls += 1)
            .apply();
        assert_eq!(
            calls, 0,
            "failed terminal retention never authorizes business cleanup"
        );
        assert!(
            participant
                .saga
                .store()
                .failed_appends
                .load(Ordering::SeqCst)
                > before_attempts,
            "test must actually simulate terminal persistence failure"
        );
        assert!(
            participant
                .saga
                .saga_state_for_type(ctx.saga_type(), ctx.saga_id())
                .is_some()
        );
        assert!(
            !participant
                .saga
                .is_terminal_latched_for_type(ctx.saga_type(), ctx.saga_id())
        );
        assert_eq!(
            participant
                .saga
                .store()
                .read_for_saga_type(ORDER_LIFECYCLE, ctx.saga_id())
                .unwrap()
                .len(),
            rows.len()
        );
    }
}
