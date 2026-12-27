//! QA v4 end-to-end regression suite covering PB-01 through PB-10
//! and API-01 through API-03 across real actors, `SagaChoreographyBus`,
//! `TerminalResolver`, and LMDB v4 stores.

use std::collections::HashSet;
use std::error::Error as _;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use icanact_core::local_sync::{self, ChannelId, SyncActor};
use icanact_saga_choreography::contracts::define_saga_workflow_contract;
use icanact_saga_choreography::durability::{
    AcceptedCompensationCompletion, AcceptedStepCompletion, ActiveSagaExecution,
    ActiveSagaExecutionPhase, HasActiveSagaExecution, recover_and_publish_participant_startup,
    recover_participant_startup_for_saga_type, run_async_phase_quarantined, run_phase_quarantined,
};
use icanact_saga_choreography::resolver::{TERMINAL_RESOLVER_STEP, TerminalResolver};
use icanact_saga_choreography::storage::{
    JournalError, ParticipantEvent, ParticipantForwardOutcome, ParticipantTerminalKind,
    StoreAdmission,
};
use icanact_saga_choreography::{
    AcceptedStepError, AcceptedStepPolicy, AcceptedStepPolicyError, AcceptedStepTimeoutOutcome,
    AllowsSagaTellIngress, AsyncSagaParticipant, CompensationError, CompensationOutput,
    DependencySpec, FailureAuthority, HasSagaParticipantSupport, InMemoryParticipantStore,
    LmdbMaintenanceConfig, LmdbOpenOptions, LmdbParticipantStore, LmdbTerminalResolverJournal,
    ParticipantStore, SagaBindError, SagaBoxFuture, SagaBusConfig, SagaBusPublishError,
    SagaChoreographyBus, SagaChoreographyEvent, SagaContext, SagaContextError, SagaFailureDetails,
    SagaId, SagaIngress, SagaParticipant, SagaParticipantChannel, SagaParticipantSupport,
    SagaReplyError, SagaReplyToHandle, SagaStateExt, SagaSupportPublishError, SagaTerminalOutcome,
    SagaWorkflowContract, SagaWorkflowStepContract, StepError, StepExecutionId, StepOutput,
    SuccessCriteria, TerminalPolicy, TerminalResolverJournal,
};
use tempfile::tempdir;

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

fn step_failure(step: &str, participant: &str, msg: &str) -> SagaFailureDetails {
    SagaFailureDetails::new(step, participant, None, msg, SagaContext::now_millis())
}

fn spawn_terminal_waiter(
    bus: &SagaChoreographyBus,
    ctx: &SagaContext,
) -> std::sync::mpsc::Receiver<
    Result<
        Result<icanact_saga_choreography::SagaReplyTo, SagaReplyError>,
        icanact_core::local_sync::AskError,
    >,
> {
    let (reg_tx, reg_rx) = std::sync::mpsc::channel();
    let (probe, handle) = local_sync::mpsc::spawn(
        4,
        move |(bus, ctx, reply): (SagaChoreographyBus, SagaContext, SagaReplyToHandle)| {
            let _ = reg_tx.send(bus.register_terminal_reply_for_run(&ctx, reply));
        },
    );
    let pending = probe
        .ask_delegated(|reply| (bus.clone(), ctx.clone(), reply))
        .expect("waiter probe ask must succeed");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _keep_probe = probe;
        let _keep_handle = handle;
        let _ = tx.send(pending.wait());
    });
    reg_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("waiter registration must complete")
        .expect("waiter registration must succeed");
    rx
}

/// Helper participant that produces genuine `StepAccepted` events via the public API.
fn emit_genuine_step_accepted(
    ctx: SagaContext,
    participant_id: &'static str,
    execution_id: &str,
    policy: AcceptedStepPolicy,
    compensation_data: Vec<u8>,
) -> SagaChoreographyEvent {
    struct Acceptor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        step: Box<str>,
        saga_types: Vec<&'static str>,
        exec_id: StepExecutionId,
        policy: AcceptedStepPolicy,
        comp_data: Vec<u8>,
    }
    impl HasSagaParticipantSupport for Acceptor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for Acceptor {
        fn step_name(&self) -> &str {
            &self.step
        }
        fn participant_id(&self) -> &str {
            self.step.as_ref()
        }
        fn saga_types(&self) -> &[&'static str] {
            &self.saga_types
        }
        fn execute_step(
            &mut self,
            _ctx: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Accepted {
                execution_id: self.exec_id.clone(),
                policy: self.policy.clone(),
                compensation_data: self.comp_data.clone(),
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
    let saga_type: &'static str = Box::leak(ctx.saga_type().to_owned().into_boxed_str());
    let mut actor = Acceptor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        step: participant_id.into(),
        saga_types: vec![saga_type],
        exec_id: StepExecutionId::new(execution_id),
        policy,
        comp_data: compensation_data,
    };
    let mut emitted = Vec::new();
    SagaIngress::sync_participant(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: ctx,
            payload: vec![1],
        },
    )
    .detached()
    .on_emitted(|_, ev| emitted.push(ev.clone()))
    .apply();
    emitted
        .into_iter()
        .find(|e| matches!(e, SagaChoreographyEvent::StepAccepted { .. }))
        .expect("acceptor must emit StepAccepted")
}

/// Helper participant that produces genuine `CompensationAccepted` events via the public API.
fn emit_genuine_compensation_accepted(
    ctx: SagaContext,
    participant_id: &'static str,
    execution_id: &str,
    policy: AcceptedStepPolicy,
) -> SagaChoreographyEvent {
    struct CompAcceptor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        step: &'static str,
        saga_types: Vec<&'static str>,
        exec_id: StepExecutionId,
        policy: AcceptedStepPolicy,
    }
    impl HasSagaParticipantSupport for CompAcceptor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for CompAcceptor {
        fn step_name(&self) -> &str {
            self.step
        }
        fn participant_id(&self) -> &str {
            self.step
        }
        fn saga_types(&self) -> &[&'static str] {
            &self.saga_types
        }
        fn execute_step(
            &mut self,
            _ctx: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Completed {
                output: vec![1],
                compensation_data: vec![2],
            })
        }
        fn compensate_step(
            &mut self,
            _ctx: &SagaContext,
            _data: &[u8],
        ) -> Result<CompensationOutput, CompensationError> {
            Ok(CompensationOutput::Accepted {
                execution_id: self.exec_id.clone(),
                policy: self.policy.clone(),
            })
        }
    }
    let saga_type: &'static str = Box::leak(ctx.saga_type().to_owned().into_boxed_str());
    let mut actor = CompAcceptor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        step: participant_id,
        saga_types: vec![saga_type],
        exec_id: StepExecutionId::new(execution_id),
        policy,
    };
    SagaIngress::sync_participant(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: vec![1],
        },
    )
    .detached()
    .apply();

    let mut emitted = Vec::new();
    SagaIngress::sync_participant(
        &mut actor,
        SagaChoreographyEvent::CompensationRequested {
            context: ctx.clone(),
            failed_step: "downstream".into(),
            reason: "rollback".into(),
            failure: step_failure("downstream", "downstream", "rollback"),
            steps_to_compensate: vec![participant_id.into()],
        },
    )
    .detached()
    .on_emitted(|_, ev| emitted.push(ev.clone()))
    .apply();
    emitted
        .into_iter()
        .find(|e| matches!(e, SagaChoreographyEvent::CompensationAccepted { .. }))
        .expect("comp acceptor must emit CompensationAccepted")
}

// ============================================================================
// PB-01: External unknown and detached quarantine rejected without affecting
// ============================================================================

define_saga_workflow_contract! {
    struct Pb01Contract {
        saga_type: "qa_v4_pb01",
        first_step: step_a,
        failure_authority: any,
        success_criteria: all_of [step_a],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            step_a => { participant: "p-a", depends_on: on_start }
        }
    }
}

#[test]
fn pb01_external_unknown_and_detached_quarantine_rejected_without_affecting_journal_or_admission() {
    let dir = tempdir().unwrap();
    let journal =
        Arc::new(LmdbTerminalResolverJournal::open(dir.path(), Pb01Contract::saga_type()).unwrap());

    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<Pb01Contract>()
        .unwrap();
    let _step_a = bus
        .subscribe_workflow_step_fn(Pb01Contract::saga_type(), "step_a", |_| true)
        .unwrap();

    bus.attach_durable_terminal_resolver_for_contract::<Pb01Contract, _>(
        "qa4-pb01-resolver",
        Arc::clone(&journal),
    )
    .unwrap();

    let target_id = SagaId::new(1001);
    let target_ctx =
        SagaContext::try_new_root(target_id, Pb01Contract::saga_type(), "step_a").unwrap();

    // 1. Pre-activation external quarantine on unknown SagaId.
    let err = bus
        .publish_strict(SagaChoreographyEvent::SagaQuarantined {
            context: target_ctx.clone().try_with_step_name("step_a").unwrap(),
            reason: "pre-activation external event".into(),
            step: "step_a".into(),
            participant_id: "p-a".into(),
        })
        .expect_err("pre-activation unknown external quarantine must be rejected");
    assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
    assert!(bus.take_terminal_outcome_for_run(&target_ctx).is_none());
    assert!(
        journal
            .read_saga_for_type_bounded(Pb01Contract::saga_type(), target_id, 16)
            .unwrap()
            .is_empty(),
        "0 journal rows must be written for rejected pre-activation quarantine"
    );

    // 2. Post-activation external quarantine on unknown SagaId.
    bus.activate_terminal_resolver_recovery_for_contract::<Pb01Contract>()
        .unwrap();
    let err = bus
        .publish_strict(SagaChoreographyEvent::SagaQuarantined {
            context: target_ctx.clone().try_with_step_name("step_a").unwrap(),
            reason: "post-activation external event".into(),
            step: "step_a".into(),
            participant_id: "p-a".into(),
        })
        .expect_err("post-activation unknown external quarantine must be rejected");
    assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
    assert!(bus.take_terminal_outcome_for_run(&target_ctx).is_none());
    assert!(
        journal
            .read_saga_for_type_bounded(Pb01Contract::saga_type(), target_id, 16)
            .unwrap()
            .is_empty(),
        "0 journal rows must be written for rejected post-activation quarantine"
    );

    // 3. Detached external quarantine on unknown SagaId.
    assert!(bus.detach_terminal_resolver(Pb01Contract::saga_type()));
    let err = bus
        .publish_strict(SagaChoreographyEvent::SagaQuarantined {
            context: target_ctx.clone().try_with_step_name("step_a").unwrap(),
            reason: "detached external event".into(),
            step: "step_a".into(),
            participant_id: "p-a".into(),
        })
        .expect_err("detached external quarantine must be rejected");
    assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
    assert!(bus.take_terminal_outcome_for_run(&target_ctx).is_none());
    assert!(
        journal
            .read_saga_for_type_bounded(Pb01Contract::saga_type(), target_id, 16)
            .unwrap()
            .is_empty(),
        "0 journal rows must be written for rejected detached quarantine"
    );

    // 4. Reattach, activate, and run a real SagaStarted for that exact SagaId to SagaCompleted.
    bus.attach_durable_terminal_resolver_for_contract::<Pb01Contract, _>(
        "qa4-pb01-resolver-reattached",
        Arc::clone(&journal),
    )
    .unwrap();
    bus.activate_terminal_resolver_recovery_for_contract::<Pb01Contract>()
        .unwrap();

    let waiter = spawn_terminal_waiter(&bus, &target_ctx);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: target_ctx.clone(),
        payload: b"go".to_vec(),
    })
    .expect("real SagaStarted for unaffected SagaId must be admitted");
    bus.publish_strict(SagaChoreographyEvent::step_completed(
        target_ctx.clone().try_with_step_name("step_a").unwrap(),
        b"ok".to_vec(),
        b"go".to_vec(),
        false,
    ))
    .unwrap();

    let reply = waiter
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap()
        .expect("saga must complete cleanly");
    assert!(matches!(
        reply.outcome,
        SagaTerminalOutcome::Completed { .. }
    ));

    assert!(wait_until(Duration::from_secs(2), || {
        journal
            .read_saga_for_type_bounded(Pb01Contract::saga_type(), target_id, 16)
            .unwrap()
            .iter()
            .any(|e| matches!(e.event, SagaChoreographyEvent::SagaCompleted { .. }))
    }));
}

// ============================================================================
// PB-02: Pre-admission contract violation does not split-brain or affect retry
// ============================================================================

define_saga_workflow_contract! {
    struct Pb02Contract {
        saga_type: "qa_v4_pb02",
        first_step: step_a,
        failure_authority: any,
        success_criteria: all_of [step_a, step_b],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            step_a => { participant: "step_a", depends_on: on_start },
            step_b => { participant: "step_b", depends_on: after [step_a] }
        }
    }
}

struct RealLmdbChannelStepActor {
    saga: SagaParticipantSupport<LmdbParticipantStore>,
    step_name: &'static str,
    saga_types: &'static [&'static str],
    depends_on: DependencySpec,
    executions: Arc<AtomicUsize>,
    comp_data: Vec<u8>,
}

impl HasSagaParticipantSupport for RealLmdbChannelStepActor {
    type Store = LmdbParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for RealLmdbChannelStepActor {
    fn step_name(&self) -> &str {
        self.step_name
    }
    fn saga_types(&self) -> &[&'static str] {
        self.saga_types
    }
    fn depends_on(&self) -> DependencySpec {
        self.depends_on
    }
    fn execute_step(&mut self, _ctx: &SagaContext, _input: &[u8]) -> Result<StepOutput, StepError> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        Ok(StepOutput::Completed {
            output: self.step_name.as_bytes().to_vec(),
            compensation_data: self.comp_data.clone(),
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

enum Pb02Msg {
    Saga(Box<SagaChoreographyEvent>),
    ReadCount(SagaId, std::sync::mpsc::Sender<usize>),
}

impl AllowsSagaTellIngress for RealLmdbChannelStepActor {}

impl SyncActor for RealLmdbChannelStepActor {
    type Contract = local_sync::contract::TellOnly;
    type Tell = Pb02Msg;
    type Ask = ();
    type Reply = ();
    type Channel = ();
    type PubSub = ();
    type Broadcast = ();
    fn handle_tell(&mut self, msg: Self::Tell) {
        match msg {
            Pb02Msg::Saga(ev) => SagaIngress::sync_participant(self, *ev).apply(),
            Pb02Msg::ReadCount(id, tx) => {
                let count = self
                    .saga
                    .store()
                    .read_for_saga_type(Pb02Contract::saga_type(), id)
                    .unwrap()
                    .len();
                let _ = tx.send(count);
            }
        }
    }
}

#[test]
fn pb02_pre_admission_contract_violation_does_not_split_brain_half_bound_participants_or_affect_retry()
 {
    let dir_a = tempdir().unwrap();
    let dir_b = tempdir().unwrap();
    let store_a = LmdbParticipantStore::open(dir_a.path(), "pb02-step-a").unwrap();
    let store_b = LmdbParticipantStore::open(dir_b.path(), "pb02-step-b").unwrap();

    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<Pb02Contract>()
        .unwrap();
    bus.attach_terminal_resolver_for_contract::<Pb02Contract>("qa4-pb02-resolver")
        .unwrap();

    let exec_a = Arc::new(AtomicUsize::new(0));
    let exec_b = Arc::new(AtomicUsize::new(0));

    let ((ref_a, _handle_a), _sub_a) = bus
        .spawn_sync(RealLmdbChannelStepActor {
            saga: SagaParticipantSupport::new(store_a),
            step_name: "step_a",
            saga_types: &["qa_v4_pb02"],
            depends_on: DependencySpec::OnSagaStart,
            executions: Arc::clone(&exec_a),
            comp_data: vec![1],
        })
        .tell(|env| Pb02Msg::Saga(Box::new(env.event().clone())))
        .bind_participant()
        .unwrap()
        .into_parts();

    let ctx =
        SagaContext::try_new_root(SagaId::new(2001), Pb02Contract::saga_type(), "step_a").unwrap();
    let waiter1 = spawn_terminal_waiter(&bus, &ctx);

    let err = bus
        .publish_strict(SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: b"init".to_vec(),
        })
        .expect_err("missing step_b must reject SagaStarted before admission");
    match err {
        SagaBusPublishError::AdmissionRejected { ref reason, .. } => {
            assert!(
                reason.contains("step_b"),
                "rejection reason must mention missing step_b, got: {reason}"
            );
        }
        other => panic!("expected AdmissionRejected, got {other:?}"),
    }

    let waiter1_res = waiter1
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap();
    assert!(
        matches!(waiter1_res, Err(SagaReplyError::StartRejected { .. })),
        "waiter must receive StartRejected, got {waiter1_res:?}"
    );
    assert!(bus.take_terminal_outcome_for_run(&ctx).is_none());
    assert_eq!(exec_a.load(Ordering::SeqCst), 0);
    let (cnt_tx, cnt_rx) = std::sync::mpsc::channel();
    assert!(ref_a.tell(Pb02Msg::ReadCount(ctx.saga_id(), cnt_tx)));
    assert_eq!(
        cnt_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        0,
        "step_a LMDB store must contain zero tombstones/entries for rejected start"
    );

    // Bind step_b, re-register waiter for the exact same ctx, and retry!
    let ((_ref_b, _handle_b), _sub_b) = bus
        .spawn_sync(RealLmdbChannelStepActor {
            saga: SagaParticipantSupport::new(store_b),
            step_name: "step_b",
            saga_types: &["qa_v4_pb02"],
            depends_on: DependencySpec::After("step_a"),
            executions: Arc::clone(&exec_b),
            comp_data: vec![2],
        })
        .tell(|env| Pb02Msg::Saga(Box::new(env.event().clone())))
        .bind_participant()
        .unwrap()
        .into_parts();

    let waiter2 = spawn_terminal_waiter(&bus, &ctx);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: ctx.clone(),
        payload: b"init".to_vec(),
    })
    .expect("retry with exact same ctx must succeed once step_b is bound");

    let reply = waiter2
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap()
        .expect("retried saga must resolve Ok");
    assert!(matches!(
        reply.outcome,
        SagaTerminalOutcome::Completed { .. }
    ));
    assert_eq!(exec_a.load(Ordering::SeqCst), 1);
    assert_eq!(exec_b.load(Ordering::SeqCst), 1);
}

// ============================================================================
// PB-03: Activated durable resolver completes at fingerprint ceiling & fences overflow
// ============================================================================

define_saga_workflow_contract! {
    struct Pb03Contract {
        saga_type: "qa_v4_pb03",
        first_step: step_a,
        failure_authority: any,
        success_criteria: all_of [step_a, step_b, step_c, step_d, step_e],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            step_a => { participant: "p-a", depends_on: on_start },
            step_b => { participant: "p-b", depends_on: after [step_a] },
            step_c => { participant: "p-c", depends_on: after [step_a] },
            step_d => { participant: "p-d", depends_on: after [step_a] },
            step_e => { participant: "p-e", depends_on: after [step_a] }
        }
    }
}

define_saga_workflow_contract! {
    struct Pb03OverflowContract {
        saga_type: "qa_v4_pb03_ovf",
        first_step: step_a,
        failure_authority: any,
        success_criteria: all_of [step_a, step_b, step_c, step_d, step_e, step_f],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            step_a => { participant: "p-a", depends_on: on_start },
            step_b => { participant: "p-b", depends_on: after [step_a] },
            step_c => { participant: "p-c", depends_on: after [step_a] },
            step_d => { participant: "p-d", depends_on: after [step_a] },
            step_e => { participant: "p-e", depends_on: after [step_a] },
            step_f => { participant: "p-f", depends_on: after [step_a] }
        }
    }
}

#[test]
fn pb03_activated_durable_resolver_completes_at_fingerprint_ceiling_and_fences_genuine_overflow_without_false_commit()
 {
    // Part A: Completing StepCompleted at full fingerprint capacity succeeds & commits SagaCompleted.
    // Completed fingerprints are keyed by step_name (not (step_name, trace_id)).
    let dir_ok = tempdir().unwrap();
    let journal_ok = Arc::new(
        LmdbTerminalResolverJournal::open(dir_ok.path(), Pb03Contract::saga_type()).unwrap(),
    );
    let bus_ok =
        SagaChoreographyBus::with_config(SagaBusConfig::default().with_admission_capacity(1));
    bus_ok
        .register_workflow_contract_provider::<Pb03Contract>()
        .unwrap();
    for step in Pb03Contract::steps() {
        bus_ok
            .subscribe_workflow_step_fn(Pb03Contract::saga_type(), step.step_name, |_| true)
            .unwrap();
    }
    bus_ok
        .attach_durable_terminal_resolver_for_contract::<Pb03Contract, _>(
            "qa4-pb03-ok",
            Arc::clone(&journal_ok),
        )
        .unwrap();
    bus_ok
        .activate_terminal_resolver_recovery_for_contract::<Pb03Contract>()
        .unwrap();

    let ctx_ok =
        SagaContext::try_new_root(SagaId::new(3001), Pb03Contract::saga_type(), "step_a").unwrap();
    let waiter_ok = spawn_terminal_waiter(&bus_ok, &ctx_ok);
    bus_ok
        .publish_strict(SagaChoreographyEvent::SagaStarted {
            context: ctx_ok.clone(),
            payload: b"go".to_vec(),
        })
        .unwrap();
    // Duplicate StepCompleted on step_a with distinct trace_ids must NOT consume extra slots!
    for trace in 1..=6u64 {
        let step_ctx = ctx_ok
            .clone()
            .try_with_step_name("step_a")
            .unwrap()
            .with_trace_id(trace);
        bus_ok
            .publish_strict(SagaChoreographyEvent::step_completed(
                step_ctx,
                vec![trace as u8],
                b"go".to_vec(),
                true,
            ))
            .unwrap();
    }
    // Fill remaining 3 slots (step_b, step_c, step_d) so 4/4 fingerprint slots are occupied.
    for (idx, step_name) in ["step_b", "step_c", "step_d"].iter().enumerate() {
        let step_ctx = ctx_ok
            .clone()
            .try_with_step_name(*step_name)
            .unwrap()
            .with_trace_id(10 + idx as u64);
        bus_ok
            .publish_strict(SagaChoreographyEvent::step_completed(
                step_ctx,
                vec![idx as u8],
                b"go".to_vec(),
                true,
            ))
            .unwrap();
    }
    // Wait briefly so resolver actor has ingested the 4 compensable step completions.
    std::thread::sleep(Duration::from_millis(50));
    // Now publish completing step_e with a 5th distinct step fingerprint.
    let complete_ctx = ctx_ok
        .clone()
        .try_with_step_name("step_e")
        .unwrap()
        .with_trace_id(20);
    bus_ok
        .publish_strict(SagaChoreographyEvent::step_completed(
            complete_ctx,
            b"done".to_vec(),
            b"go".to_vec(),
            true,
        ))
        .unwrap();
    let reply_ok = waiter_ok
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap()
        .expect("completing step at full fingerprint ceiling must succeed");
    assert!(matches!(
        reply_ok.outcome,
        SagaTerminalOutcome::Completed { .. }
    ));
    assert!(wait_until(Duration::from_secs(2), || {
        journal_ok
            .read_saga_for_type_bounded(Pb03Contract::saga_type(), ctx_ok.saga_id(), 32)
            .unwrap()
            .iter()
            .any(|e| matches!(e.event, SagaChoreographyEvent::SagaCompleted { .. }))
    }));

    // Part B: Genuine overflow on a non-completing compensable step quarantines and never commits SagaCompleted.
    let dir_ovf = tempdir().unwrap();
    let journal_ovf = Arc::new(
        LmdbTerminalResolverJournal::open(dir_ovf.path(), Pb03OverflowContract::saga_type())
            .unwrap(),
    );
    let bus_ovf =
        SagaChoreographyBus::with_config(SagaBusConfig::default().with_admission_capacity(1));
    bus_ovf
        .register_workflow_contract_provider::<Pb03OverflowContract>()
        .unwrap();
    for step in Pb03OverflowContract::steps() {
        bus_ovf
            .subscribe_workflow_step_fn(Pb03OverflowContract::saga_type(), step.step_name, |_| true)
            .unwrap();
    }
    bus_ovf
        .attach_durable_terminal_resolver_for_contract::<Pb03OverflowContract, _>(
            "qa4-pb03-ovf",
            Arc::clone(&journal_ovf),
        )
        .unwrap();
    bus_ovf
        .activate_terminal_resolver_recovery_for_contract::<Pb03OverflowContract>()
        .unwrap();

    let ctx_ovf = SagaContext::try_new_root(
        SagaId::new(3002),
        Pb03OverflowContract::saga_type(),
        "step_a",
    )
    .unwrap();
    let waiter_ovf = spawn_terminal_waiter(&bus_ovf, &ctx_ovf);
    bus_ovf
        .publish_strict(SagaChoreographyEvent::SagaStarted {
            context: ctx_ovf.clone(),
            payload: b"go".to_vec(),
        })
        .unwrap();
    for (idx, step_name) in ["step_a", "step_b", "step_c", "step_d", "step_e"]
        .iter()
        .enumerate()
    {
        let step_ctx = ctx_ovf
            .clone()
            .try_with_step_name(*step_name)
            .unwrap()
            .with_trace_id(1 + idx as u64);
        let _ = bus_ovf.publish_strict(SagaChoreographyEvent::step_completed(
            step_ctx,
            vec![idx as u8],
            b"go".to_vec(),
            true,
        ));
    }
    let reply_ovf = waiter_ovf
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap()
        .expect("overflow must emit terminal quarantine outcome");
    assert!(
        matches!(reply_ovf.outcome, SagaTerminalOutcome::Quarantined { .. }),
        "expected Quarantined on genuine fingerprint overflow, got {:?}",
        reply_ovf.outcome
    );

    // Wait for durable quarantine row, then drop bus + journal and reopen LMDB.
    assert!(wait_until(Duration::from_secs(2), || {
        journal_ovf
            .read_saga_for_type_bounded(Pb03OverflowContract::saga_type(), ctx_ovf.saga_id(), 32)
            .unwrap()
            .iter()
            .any(|e| matches!(e.event, SagaChoreographyEvent::SagaQuarantined { .. }))
    }));
    drop(bus_ovf);
    drop(journal_ovf);

    let reopened =
        LmdbTerminalResolverJournal::open(dir_ovf.path(), Pb03OverflowContract::saga_type())
            .unwrap();
    let rows = reopened
        .read_saga_for_type_bounded(Pb03OverflowContract::saga_type(), ctx_ovf.saga_id(), 32)
        .unwrap();
    assert!(
        !rows
            .iter()
            .any(|e| matches!(e.event, SagaChoreographyEvent::SagaCompleted { .. })),
        "SagaCompleted must NEVER be committed on disk after fingerprint overflow"
    );
    assert!(
        rows.iter()
            .any(|e| matches!(e.event, SagaChoreographyEvent::SagaQuarantined { .. })),
        "reopened LMDB journal must preserve SagaQuarantined"
    );
}

// ============================================================================
// PB-04: Rollback upgrade, conflicting execution_ids, completed DAG, cyclic policy
// ============================================================================

#[test]
fn pb04_resolver_rollback_upgrade_conflicting_execution_ids_completed_dag_and_backward_clock_clamp()
{
    let base = SagaContext::now_millis();
    let accepted_policy = AcceptedStepPolicy::try_new(
        Duration::from_secs(30),
        Duration::from_secs(60),
        AcceptedStepTimeoutOutcome::QuarantineSaga,
    )
    .unwrap();

    // 4a: StepFailed(b, requires_compensation: false) -> RollingBack undoing a
    //     -> StepFailed(b, requires_compensation: true) arrives during rollback
    //     -> b is ALSO compensated before SagaFailed!
    {
        let policy = TerminalPolicy::try_new(
            "qa_v4_pb04a".into(),
            "pb04a".into(),
            FailureAuthority::AnyParticipant,
            SuccessCriteria::AllOf(["a".into(), "b".into()].into_iter().collect()),
            Duration::from_secs(60),
            Duration::from_secs(60),
            &[],
        )
        .unwrap();
        let mut resolver = TerminalResolver::try_new(policy).unwrap();
        let c = ctx_at("qa_v4_pb04a", 4001, "a", base, base);
        let _ = resolver.ingest(&SagaChoreographyEvent::SagaStarted {
            context: c.clone(),
            payload: vec![],
        });
        let _ = resolver.ingest(&SagaChoreographyEvent::step_completed(
            c.clone().try_with_step_name("a").unwrap(),
            vec![1],
            vec![],
            true,
        ));
        let first_fail_out = resolver.ingest(&SagaChoreographyEvent::step_failed_for_participant(
            c.clone().try_with_step_name("b").unwrap(),
            "p-b".into(),
            None,
            "initial non-comp fail".into(),
            false,
        ));
        assert!(first_fail_out.iter().any(|e| matches!(
            e,
            SagaChoreographyEvent::CompensationRequested { steps_to_compensate, .. }
                if steps_to_compensate == &vec![Box::<str>::from("a")]
        )));
        let upgrade_out = resolver.ingest(&SagaChoreographyEvent::step_failed_for_participant(
            c.clone().try_with_step_name("b").unwrap(),
            "p-b".into(),
            None,
            "upgraded comp fail".into(),
            true,
        ));
        assert!(
            upgrade_out.is_empty(),
            "upgraded StepFailed(b, requires_compensation: true) queues b behind a, got {upgrade_out:?}"
        );
        // Compensate a first: must request compensation for b instead of emitting SagaFailed!
        let after_a = resolver.ingest(&SagaChoreographyEvent::CompensationCompleted {
            context: c.clone().try_with_step_name("a").unwrap(),
        });
        assert!(
            after_a.iter().any(|e| matches!(
                e,
                SagaChoreographyEvent::CompensationRequested { steps_to_compensate, .. }
                    if steps_to_compensate == &vec![Box::<str>::from("b")]
            )),
            "completing compensation for a must request compensation for upgraded step b, got {after_a:?}"
        );
        assert!(
            !after_a
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaFailed { .. })),
            "SagaFailed must wait for upgraded step b compensation"
        );
        // Compensate b: now SagaFailed emits.
        let after_b = resolver.ingest(&SagaChoreographyEvent::CompensationCompleted {
            context: c.clone().try_with_step_name("b").unwrap(),
        });
        assert!(
            after_b
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaFailed { .. })),
            "SagaFailed must emit once both a and b are compensated"
        );
    }

    // 4b: Unseen conflicting StepAccepted execution_id while rollback_owns or after completion quarantines
    //     (while replay of seen execution_id is ignored), and unseen conflicting CompensationAccepted after
    //     CompensationCompleted quarantines.
    {
        let policy = TerminalPolicy::try_new(
            "qa_v4_pb04b".into(),
            "pb04b".into(),
            FailureAuthority::AnyParticipant,
            SuccessCriteria::AllOf(["a".into(), "b".into()].into_iter().collect()),
            Duration::from_secs(60),
            Duration::from_secs(60),
            &[],
        )
        .unwrap();
        let mut resolver = TerminalResolver::try_new(policy).unwrap();
        let c = ctx_at("qa_v4_pb04b", 4002, "a", base, base);
        let _ = resolver.ingest(&SagaChoreographyEvent::SagaStarted {
            context: c.clone(),
            payload: vec![],
        });
        let accepted_a1 = emit_genuine_step_accepted(
            c.clone().try_with_step_name("a").unwrap(),
            "a",
            "exec-a1",
            accepted_policy.clone(),
            vec![1],
        );
        assert!(resolver.ingest(&accepted_a1).is_empty());
        // Replay of the exact seen execution_id is ignored (no quarantine).
        assert!(
            !resolver
                .ingest(&accepted_a1)
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
            "replayed StepAccepted with seen execution_id must be ignored"
        );
        // Complete a, then send unseen conflicting StepAccepted execution_id for settled step a.
        let _ = resolver.ingest(&SagaChoreographyEvent::step_completed(
            c.clone().try_with_step_name("a").unwrap(),
            vec![1],
            vec![],
            true,
        ));
        let conflicting_a2 = emit_genuine_step_accepted(
            c.clone().try_with_step_name("a").unwrap(),
            "a",
            "exec-a2-conflict",
            accepted_policy.clone(),
            vec![1],
        );
        let out_conflict = resolver.ingest(&conflicting_a2);
        assert!(
            out_conflict
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
            "unseen conflicting StepAccepted after step completion must quarantine, got {out_conflict:?}"
        );

        // Conflicting CompensationAccepted execution_id after CompensationCompleted.
        let policy2 = TerminalPolicy::try_new(
            "qa_v4_pb04b_comp".into(),
            "pb04b-comp".into(),
            FailureAuthority::AnyParticipant,
            SuccessCriteria::AllOf(["a".into(), "b".into(), "c".into()].into_iter().collect()),
            Duration::from_secs(60),
            Duration::from_secs(60),
            &[],
        )
        .unwrap();
        let mut resolver2 = TerminalResolver::try_new(policy2).unwrap();
        let c2 = ctx_at("qa_v4_pb04b_comp", 4003, "a", base, base);
        let _ = resolver2.ingest(&SagaChoreographyEvent::SagaStarted {
            context: c2.clone(),
            payload: vec![],
        });
        let _ = resolver2.ingest(&SagaChoreographyEvent::step_completed(
            c2.clone().try_with_step_name("a").unwrap(),
            vec![1],
            vec![],
            true,
        ));
        let _ = resolver2.ingest(&SagaChoreographyEvent::step_completed(
            c2.clone().try_with_step_name("b").unwrap(),
            vec![2],
            vec![],
            true,
        ));
        // Failing c starts rollback: b is requested first, then a after b completes.
        let _ = resolver2.ingest(&SagaChoreographyEvent::step_failed_for_participant(
            c2.clone().try_with_step_name("c").unwrap(),
            "c".into(),
            None,
            "trigger rollback".into(),
            true,
        ));
        // Complete compensation for b while a is still pending rollback (saga remains in RollingBack).
        let _ = resolver2.ingest(&SagaChoreographyEvent::CompensationCompleted {
            context: c2.clone().try_with_step_name("b").unwrap(),
        });
        let conflicting_comp = emit_genuine_compensation_accepted(
            c2.clone().try_with_step_name("b").unwrap(),
            "b",
            "comp-conflict",
            accepted_policy,
        );
        let out_comp_conflict = resolver2.ingest(&conflicting_comp);
        assert!(
            out_comp_conflict
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
            "unseen conflicting CompensationAccepted after CompensationCompleted must quarantine, got {out_comp_conflict:?}"
        );
    }

    // 4c: A late non-authoritative failure of a does not abort the run after b completes.
    // Settling successfully still requires a completed path through a, b, and c.
    {
        static CHAIN: &[SagaWorkflowStepContract] = &[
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
                depends_on: DependencySpec::After("b"),
            },
        ];
        let policy = TerminalPolicy::try_new(
            "qa_v4_pb04c".into(),
            "pb04c".into(),
            FailureAuthority::OnlySteps(["c".into()].into_iter().collect()),
            SuccessCriteria::AllOf(["c".into()].into_iter().collect()),
            Duration::from_secs(60),
            Duration::from_secs(60),
            CHAIN,
        )
        .unwrap();
        for a_completed in [false, true] {
            let mut resolver = TerminalResolver::try_new(policy.clone()).unwrap();
            let c = ctx_at("qa_v4_pb04c", 4004, "a", base, base);
            assert!(
                resolver
                    .ingest(&SagaChoreographyEvent::SagaStarted {
                        context: c.clone(),
                        payload: vec![],
                    })
                    .is_empty()
            );
            if a_completed {
                assert!(
                    resolver
                        .ingest(&SagaChoreographyEvent::step_completed(
                            c.clone(),
                            vec![1],
                            vec![],
                            false,
                        ))
                        .is_empty()
                );
            }
            let b = SagaChoreographyEvent::step_completed(
                c.clone().try_with_step_name("b").unwrap(),
                vec![2],
                vec![],
                false,
            );
            assert!(resolver.ingest(&b).is_empty());
            let late_a = resolver.ingest(&SagaChoreographyEvent::step_failed_for_participant(
                c.clone(),
                "a".into(),
                None,
                "late upstream error".into(),
                false,
            ));
            assert!(
                late_a.is_empty(),
                "late non-authoritative failure of a aborted the run after b completed: {late_a:?}"
            );
            let done = resolver.ingest(&SagaChoreographyEvent::step_completed(
                c.try_with_step_name("c").unwrap(),
                vec![3],
                vec![],
                false,
            ));
            if a_completed {
                assert!(matches!(
                    done.as_slice(),
                    [SagaChoreographyEvent::SagaCompleted { .. }]
                ));
            } else {
                assert!(
                    done.is_empty(),
                    "completed without a prerequisite: {done:?}"
                );
            }
        }
    }

    // 4d: Cyclic workflow_steps rejected by TerminalResolver::try_new.
    //     (Note: backward clock jump clamping via crate-private poll_timeouts_at is unit-tested
    //     in src/resolver/tests.rs::pb04d_poll_timeouts_at_clamps_anchors_on_backward_clock_jump.)
    {
        static CYCLIC: &[SagaWorkflowStepContract] = &[
            SagaWorkflowStepContract {
                step_name: "x",
                participant_id: "x",
                depends_on: DependencySpec::After("y"),
            },
            SagaWorkflowStepContract {
                step_name: "y",
                participant_id: "y",
                depends_on: DependencySpec::After("x"),
            },
        ];
        let _cyclic_policy = TerminalPolicy::try_new(
            "qa_v4_pb04d".into(),
            "pb04d".into(),
            FailureAuthority::AnyParticipant,
            SuccessCriteria::AllOf(["x".into()].into_iter().collect()),
            Duration::from_secs(60),
            Duration::from_secs(60),
            &[],
        )
        .unwrap()
        .try_with_workflow_steps(CYCLIC)
        .expect_err("try_with_workflow_steps must reject cyclic workflow_steps");
        let _ = TerminalResolver::try_new(TerminalPolicy::new_unchecked(
            "qa_v4_pb04d".into(),
            "pb04d".into(),
            FailureAuthority::AnyParticipant,
            SuccessCriteria::AllOf(["x".into()].into_iter().collect()),
            Duration::from_secs(60),
            Duration::from_secs(60),
            CYCLIC,
        ))
        .expect_err("TerminalResolver::try_new must reject cyclic workflow_steps");
    }
}

// ============================================================================
// PB-05: Resolver watchdog quarantine clears active_accepted & stops poll spam
// ============================================================================

define_saga_workflow_contract! {
    struct Pb05Contract {
        saga_type: "qa_v4_pb05",
        first_step: step_a,
        failure_authority: any,
        success_criteria: all_of [step_a],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 10_000,
        steps: {
            step_a => { participant: "step_a", depends_on: on_start }
        }
    }
}

struct Pb05Actor {
    saga: SagaParticipantSupport<InMemoryParticipantStore>,
    exec_id: StepExecutionId,
    quarantine_seen: Arc<AtomicBool>,
    poll_results: Arc<Mutex<Vec<usize>>>,
}

impl HasSagaParticipantSupport for Pb05Actor {
    type Store = InMemoryParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for Pb05Actor {
    fn step_name(&self) -> &str {
        "step_a"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["qa_v4_pb05"]
    }
    fn execute_step(&mut self, _ctx: &SagaContext, _input: &[u8]) -> Result<StepOutput, StepError> {
        Ok(StepOutput::Accepted {
            execution_id: self.exec_id.clone(),
            policy: AcceptedStepPolicy::try_new(
                Duration::from_millis(40),
                Duration::from_millis(80),
                AcceptedStepTimeoutOutcome::QuarantineSaga,
            )
            .unwrap(),
            compensation_data: vec![7],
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

enum Pb05Msg {
    Saga(Box<SagaChoreographyEvent>),
    CheckPolled(
        u64,
        std::sync::mpsc::Sender<(Vec<SagaChoreographyEvent>, AcceptedStepError)>,
    ),
}

impl AllowsSagaTellIngress for Pb05Actor {}

impl SyncActor for Pb05Actor {
    type Contract = local_sync::contract::TellOnly;
    type Tell = Pb05Msg;
    type Ask = ();
    type Reply = ();
    type Channel = ();
    type PubSub = ();
    type Broadcast = ();
    fn handle_tell(&mut self, msg: Self::Tell) {
        match msg {
            Pb05Msg::Saga(ev) => {
                let is_q = matches!(*ev, SagaChoreographyEvent::SagaQuarantined { .. });
                SagaIngress::sync_participant(self, *ev).apply();
                if is_q {
                    self.quarantine_seen.store(true, Ordering::SeqCst);
                }
            }
            Pb05Msg::CheckPolled(far_future, tx) => {
                let polled = self.poll_accepted_step_timeouts(far_future);
                self.poll_results.lock().unwrap().push(polled.len());
                let comp_err = self
                    .accepted_compensation(
                        Pb05Contract::saga_type(),
                        SagaId::new(5001),
                        self.exec_id.clone(),
                    )
                    .complete_participant(AcceptedCompensationCompletion {
                        completed_at_millis: far_future,
                    })
                    .expect_err("accepted_compensation on quarantined terminal run must fail");
                let _ = tx.send((polled, comp_err));
            }
        }
    }
}

#[test]
fn pb05_resolver_watchdog_quarantine_clears_participant_active_accepted_and_stops_timeout_poll_spam()
 {
    let bus = SagaChoreographyBus::with_config(
        SagaBusConfig::default().with_watchdog_tick_interval(Duration::from_millis(15)),
    );
    bus.register_workflow_contract_provider::<Pb05Contract>()
        .unwrap();
    bus.attach_terminal_resolver_for_contract::<Pb05Contract>("qa4-pb05-resolver")
        .unwrap();

    let quarantine_seen = Arc::new(AtomicBool::new(false));
    let poll_results = Arc::new(Mutex::new(Vec::new()));
    let ((actor_ref, _handle), _sub) = bus
        .spawn_sync(Pb05Actor {
            saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
            exec_id: StepExecutionId::new("exec-pb05"),
            quarantine_seen: Arc::clone(&quarantine_seen),
            poll_results: Arc::clone(&poll_results),
        })
        .tell(|env| Pb05Msg::Saga(Box::new(env.event().clone())))
        .bind_participant()
        .unwrap()
        .into_parts();

    let ctx =
        SagaContext::try_new_root(SagaId::new(5001), Pb05Contract::saga_type(), "step_a").unwrap();
    let waiter = spawn_terminal_waiter(&bus, &ctx);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: ctx.clone(),
        payload: b"go".to_vec(),
    })
    .unwrap();

    let reply = waiter
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap()
        .expect("watchdog must quarantine accepted step");
    assert!(
        matches!(reply.outcome, SagaTerminalOutcome::Quarantined { .. }),
        "expected Quarantined from resolver watchdog, got {:?}",
        reply.outcome
    );
    assert!(wait_until(Duration::from_secs(2), || {
        quarantine_seen.load(Ordering::SeqCst)
    }));

    let far_future = SagaContext::now_millis().saturating_add(10_000_000);
    let (tx, rx) = std::sync::mpsc::channel();
    assert!(actor_ref.tell(Pb05Msg::CheckPolled(far_future, tx)));
    let (polled, comp_err) = rx.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(
        polled.is_empty(),
        "poll_accepted_step_timeouts must return empty after resolver quarantine, got {polled:?}"
    );
    assert!(
        matches!(
            comp_err,
            AcceptedStepError::AlreadyTerminal { .. } | AcceptedStepError::AlreadyResolved { .. }
        ),
        "accepted_compensation on quarantined/terminal run must return AlreadyTerminal or AlreadyResolved, got {comp_err:?}"
    );
}

// ============================================================================
// PB-06: Startup recovery persists open-intent & unconfirmed effect quarantine
// ============================================================================

define_saga_workflow_contract! {
    struct Pb06FailContract {
        saga_type: "qa_v4_pb06_fail",
        first_step: step_f,
        failure_authority: any,
        success_criteria: all_of [step_f],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            step_f => { participant: "step_f", depends_on: on_start }
        }
    }
}

#[test]
fn pb06_startup_recovery_persists_open_intent_quarantine_blocks_unconfirmed_effect_hydration_and_continues_past_publish_error()
 {
    let dir = tempdir().unwrap();
    let store = LmdbParticipantStore::open(dir.path(), "pb06-worker").unwrap();
    let base = SagaContext::now_millis();

    // (a) Open StepExecutionStarted crash run.
    let ctx_open = ctx_at("qa_v4_pb06", 6001, "step_a", base, base);
    store
        .append_batch_for_run(
            &ctx_open,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: ctx_open.saga_type().into(),
                    saga_started_at_millis: ctx_open.saga_started_at_millis(),
                    recorded_at_millis: base,
                },
                ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: base + 1,
                },
            ],
        )
        .unwrap();

    // (b) Unconfirmed CompletedWithEffect raw StepExecutionCompleted + CompensationRequestRecorded.
    let ctx_unconfirmed = ctx_at("qa_v4_pb06", 6002, "step_a", base + 10, base + 10);
    store
        .append_batch_for_run(
            &ctx_unconfirmed,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: ctx_unconfirmed.saga_type().into(),
                    saga_started_at_millis: ctx_unconfirmed.saga_started_at_millis(),
                    recorded_at_millis: base + 10,
                },
                ParticipantEvent::StepExecutionCompleted {
                    output: vec![1],
                    compensation_data: vec![2],
                    completed_at_millis: base + 11,
                },
                ParticipantEvent::CompensationRequestRecorded {
                    context: ctx_unconfirmed.clone(),
                    failed_step: "later".into(),
                    reason: "boom".into(),
                    failure: step_failure("later", "later", "boom"),
                    steps_to_compensate: vec!["step_a".into()],
                    requested_at_millis: base + 12,
                },
            ],
        )
        .unwrap();

    // (c) Healthy confirmed ParticipantForwardOutcomeRecorded run.
    let ctx_healthy = ctx_at("qa_v4_pb06", 6003, "step_a", base + 20, base + 20);
    store
        .append_batch_for_run(
            &ctx_healthy,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: ctx_healthy.saga_type().into(),
                    saga_started_at_millis: ctx_healthy.saga_started_at_millis(),
                    recorded_at_millis: base + 20,
                },
                ParticipantEvent::ParticipantForwardOutcomeRecorded {
                    outcome: ParticipantForwardOutcome {
                        context: ctx_healthy.clone(),
                        output: vec![42],
                        saga_input: vec![],
                        compensation_data: vec![99],
                        effect: None,
                        receipt: None,
                        recorded_at_millis: base + 21,
                    },
                },
            ],
        )
        .unwrap();

    let mut support = SagaParticipantSupport::new(store);
    let recovered =
        recover_participant_startup_for_saga_type(&mut support, "step_a", "qa_v4_pb06").unwrap();

    // Both (a) and (b) must have durably persisted ParticipantEvent::Quarantined and be latched.
    for id in [ctx_open.saga_id(), ctx_unconfirmed.saga_id()] {
        assert!(
            support.is_terminal_latched_for_type("qa_v4_pb06", id),
            "run {id:?} must be latched as quarantined"
        );
        let rows = support
            .store()
            .read_for_saga_type("qa_v4_pb06", id)
            .unwrap();
        assert!(
            rows.iter()
                .any(|e| matches!(e.event, ParticipantEvent::Quarantined { .. })),
            "run {id:?} must persist ParticipantEvent::Quarantined"
        );
        assert!(
            recovered.iter().any(|ev| {
                ev.context().saga_id() == id
                    && matches!(ev, SagaChoreographyEvent::SagaQuarantined { .. })
            }),
            "run {id:?} must emit SagaQuarantined during startup recovery"
        );
    }
    // (b) must never hydrate as Completed.
    assert!(
        support
            .saga_state_for_type("qa_v4_pb06", ctx_unconfirmed.saga_id())
            .is_none(),
        "unconfirmed raw completion must never hydrate as Completed"
    );
    // (c) must hydrate as Completed cleanly.
    assert!(
        support
            .saga_state_for_type("qa_v4_pb06", ctx_healthy.saga_id())
            .is_some(),
        "healthy confirmed forward outcome must hydrate"
    );

    // Now prove recover_and_publish_participant_startup continues past an earlier run's publish failure.
    let dir2 = tempdir().unwrap();
    let store2 = LmdbParticipantStore::open(dir2.path(), "pb06-pub-worker").unwrap();
    let bad_ctx = ctx_at(
        Pb06FailContract::saga_type(),
        6010,
        "step_f",
        base + 30,
        base + 30,
    );
    let good_ctx = ctx_at("qa_v4_pb06_good", 6011, "step_g", base + 40, base + 40);
    store2
        .append_batch_for_run(
            &bad_ctx,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: bad_ctx.saga_type().into(),
                    saga_started_at_millis: bad_ctx.saga_started_at_millis(),
                    recorded_at_millis: base + 30,
                },
                ParticipantEvent::ParticipantForwardOutcomeRecorded {
                    outcome: ParticipantForwardOutcome {
                        context: bad_ctx.clone(),
                        output: vec![1],
                        saga_input: vec![],
                        compensation_data: vec![],
                        effect: None,
                        receipt: None,
                        recorded_at_millis: base + 31,
                    },
                },
            ],
        )
        .unwrap();
    store2
        .append_batch_for_run(
            &good_ctx,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: good_ctx.saga_type().into(),
                    saga_started_at_millis: good_ctx.saga_started_at_millis(),
                    recorded_at_millis: base + 40,
                },
                ParticipantEvent::ParticipantForwardOutcomeRecorded {
                    outcome: ParticipantForwardOutcome {
                        context: good_ctx.clone(),
                        output: vec![2],
                        saga_input: vec![],
                        compensation_data: vec![],
                        effect: None,
                        receipt: None,
                        recorded_at_millis: base + 41,
                    },
                },
            ],
        )
        .unwrap();

    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<Pb06FailContract>()
        .unwrap();
    let _fail_sub = bus
        .subscribe_workflow_step_fn(Pb06FailContract::saga_type(), "step_f", |_| false)
        .unwrap();
    let good_delivered = Arc::new(AtomicUsize::new(0));
    let good_cb = Arc::clone(&good_delivered);
    let _good_sub = bus
        .subscribe_checked_fn("qa_v4_pb06_good", move |ev| {
            if matches!(ev, SagaChoreographyEvent::StepCompleted { .. }) {
                good_cb.fetch_add(1, Ordering::SeqCst);
            }
            true
        })
        .unwrap();

    let mut pub_support = SagaParticipantSupport::new(store2);
    pub_support.attach_bus(bus).unwrap();
    let pub_err = recover_and_publish_participant_startup(
        &mut pub_support,
        &[
            ("step_f", Pb06FailContract::saga_type()),
            ("step_g", "qa_v4_pb06_good"),
        ],
    )
    .expect_err("earlier failing publish must return error");
    let _ = pub_err;
    assert_eq!(
        good_delivered.load(Ordering::SeqCst),
        1,
        "healthy run (c) must still be published even when an earlier run's publish fails"
    );
}

// ============================================================================
// PB-07: Async drop cancellation quarantines open intent without wiping accepted work
// ============================================================================

struct AsyncPb07Actor {
    saga: SagaParticipantSupport<InMemoryParticipantStore>,
    slot: Option<ActiveSagaExecution>,
    accept_id: SagaId,
    hang_entered: Arc<AtomicBool>,
}

impl HasSagaParticipantSupport for AsyncPb07Actor {
    type Store = InMemoryParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl HasActiveSagaExecution for AsyncPb07Actor {
    fn active_saga_execution_slot(&mut self) -> &mut Option<ActiveSagaExecution> {
        &mut self.slot
    }
}

impl AsyncSagaParticipant for AsyncPb07Actor {
    fn step_name(&self) -> &str {
        "async_step"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["qa_v4_pb07"]
    }
    fn execute_step<'a>(
        &'a mut self,
        ctx: &'a SagaContext,
        _input: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<StepOutput, StepError>> {
        let is_accept = ctx.saga_id() == self.accept_id;
        let hang_entered = Arc::clone(&self.hang_entered);
        Box::pin(async move {
            if is_accept {
                Ok(StepOutput::Accepted {
                    execution_id: StepExecutionId::new("exec-accepted"),
                    policy: AcceptedStepPolicy::try_new(
                        Duration::from_secs(30),
                        Duration::from_secs(60),
                        AcceptedStepTimeoutOutcome::QuarantineSaga,
                    )
                    .unwrap(),
                    compensation_data: vec![5],
                })
            } else {
                hang_entered.store(true, Ordering::SeqCst);
                std::future::pending::<()>().await;
                unreachable!("dropped mid-await")
            }
        })
    }
    fn compensate_step<'a>(
        &'a mut self,
        _ctx: &'a SagaContext,
        _data: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>> {
        Box::pin(async { Ok(CompensationOutput::Completed) })
    }
}

#[test]
fn pb07_async_drop_cancellation_quarantines_open_intent_without_wiping_active_accepted_work() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let bus = SagaChoreographyBus::new();
    let quarantined = Arc::new(Mutex::new(Vec::new()));
    let completed = Arc::new(Mutex::new(Vec::new()));
    let q_cb = Arc::clone(&quarantined);
    let c_cb = Arc::clone(&completed);
    let _sub = bus
        .subscribe_checked_fn("qa_v4_pb07", move |ev| {
            match ev {
                SagaChoreographyEvent::SagaQuarantined { context, .. } => {
                    q_cb.lock().unwrap().push(context.saga_id());
                }
                SagaChoreographyEvent::StepCompleted { context, .. } => {
                    c_cb.lock().unwrap().push(context.saga_id());
                }
                _ => {}
            }
            true
        })
        .unwrap();

    let accept_id = SagaId::new(7001);
    let drop_id = SagaId::new(7002);
    let hang_entered = Arc::new(AtomicBool::new(false));
    let mut actor = AsyncPb07Actor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        slot: None,
        accept_id,
        hang_entered: Arc::clone(&hang_entered),
    };
    actor.attach_saga_bus(bus).unwrap();

    let accept_ctx = SagaContext::try_new_root(accept_id, "qa_v4_pb07", "async_step").unwrap();
    rt.block_on(async {
        SagaIngress::async_participant(
            &mut actor,
            SagaChoreographyEvent::SagaStarted {
                context: accept_ctx.clone(),
                payload: vec![1],
            },
        )
        .apply()
        .await;
    });

    // Drop the second run's execute_step future mid-await after durable intent is recorded.
    let drop_ctx = SagaContext::try_new_root(drop_id, "qa_v4_pb07", "async_step").unwrap();
    {
        let mut fut = std::pin::pin!(
            SagaIngress::async_participant(
                &mut actor,
                SagaChoreographyEvent::SagaStarted {
                    context: drop_ctx.clone(),
                    payload: vec![2],
                },
            )
            .apply()
        );
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        assert!(hang_entered.load(Ordering::SeqCst));
        // Future drops here while open intent is durably recorded.
    }

    // Reconcile occurs inside complete_and_publish for the accepted run.
    let stats = actor
        .accepted_step(
            "qa_v4_pb07",
            accept_id,
            StepExecutionId::new("exec-accepted"),
        )
        .complete_and_publish(AcceptedStepCompletion {
            completed_at_millis: SagaContext::now_millis(),
            output: b"accepted-done".to_vec(),
            compensation_data: vec![5],
        })
        .expect("exec-accepted must remain intact and complete cleanly");
    assert_eq!(stats.delivered, 1);

    assert_eq!(*completed.lock().unwrap(), vec![accept_id]);
    assert_eq!(*quarantined.lock().unwrap(), vec![drop_id]);
    let drop_entries = actor
        .saga_support()
        .store()
        .read_for_saga_type("qa_v4_pb07", drop_id)
        .unwrap();
    assert!(
        drop_entries
            .iter()
            .any(|e| matches!(e.event, ParticipantEvent::Quarantined { .. })),
        "dropped async run must be durably quarantined"
    );

    // Also confirm run_async_phase_quarantined marks active execution slot cancelled on drop.
    let slot_ctx =
        SagaContext::try_new_root(SagaId::new(7003), "qa_v4_pb07", "async_step").unwrap();
    {
        let mut fut = std::pin::pin!(run_async_phase_quarantined(
            &mut actor,
            &slot_ctx,
            ActiveSagaExecutionPhase::StepExecution,
            ("async_step", "async_step"),
            |_a| async move {
                std::future::pending::<()>().await;
            },
        ));
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    }
    assert!(
        actor
            .slot
            .as_ref()
            .is_some_and(ActiveSagaExecution::is_cancelled)
    );
}

// ============================================================================
// PB-08: Clean rejection dup trigger, hook panic containment, strict ambiguous undo
// ============================================================================

#[test]
fn pb08_clean_rejection_duplicate_trigger_hook_panic_containment_and_strict_ambiguous_undo() {
    enum Mode {
        TerminalReject,
        AmbiguousComp,
    }
    struct Pb08Actor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        slot: Option<ActiveSagaExecution>,
        mode: Mode,
    }
    impl HasActiveSagaExecution for Pb08Actor {
        fn active_saga_execution_slot(&mut self) -> &mut Option<ActiveSagaExecution> {
            &mut self.slot
        }
    }
    impl HasSagaParticipantSupport for Pb08Actor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for Pb08Actor {
        fn step_name(&self) -> &str {
            "step_p8"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["qa_v4_pb08"]
        }
        fn execute_step(
            &mut self,
            _ctx: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            match self.mode {
                Mode::TerminalReject => Err(StepError::Terminal {
                    reason: "clean rejection".into(),
                }),
                Mode::AmbiguousComp => Ok(StepOutput::Completed {
                    output: vec![1],
                    compensation_data: vec![2],
                }),
            }
        }
        fn compensate_step(
            &mut self,
            _ctx: &SagaContext,
            _data: &[u8],
        ) -> Result<CompensationOutput, CompensationError> {
            match self.mode {
                Mode::TerminalReject => Ok(CompensationOutput::Completed),
                Mode::AmbiguousComp => Err(CompensationError::Ambiguous {
                    reason: "network drop during undo".into(),
                }),
            }
        }
    }

    // 8a: Duplicate trigger after StepError::Terminal(requires_compensation=false) is ignored.
    let mut actor = Pb08Actor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        slot: None,
        mode: Mode::TerminalReject,
    };
    let rej_ctx = SagaContext::try_new_root(SagaId::new(8001), "qa_v4_pb08", "step_p8").unwrap();
    let started = SagaChoreographyEvent::SagaStarted {
        context: rej_ctx.clone(),
        payload: vec![],
    };
    let mut first_emitted = Vec::new();
    SagaIngress::sync_participant(&mut actor, started.clone())
        .detached()
        .on_emitted(|_, ev| first_emitted.push(ev.clone()))
        .apply();
    assert!(first_emitted.iter().any(|e| matches!(
        e,
        SagaChoreographyEvent::StepFailed {
            requires_compensation: false,
            ..
        }
    )));
    let mut dup_emitted = Vec::new();
    SagaIngress::sync_participant(&mut actor, started)
        .detached()
        .on_emitted(|_, ev| dup_emitted.push(ev.clone()))
        .apply();
    assert!(
        dup_emitted.is_empty(),
        "duplicate trigger after clean rejection must be ignored, got {dup_emitted:?}"
    );
    assert!(
        !actor
            .saga
            .is_terminal_latched_for_type("qa_v4_pb08", rej_ctx.saga_id())
    );

    // 8b: Panicking SagaIngress::on_terminal hook inside run_phase_quarantined after SagaCompleted
    //     is contained and does NOT overwrite the Completed tombstone with Quarantined.
    let comp_ctx = SagaContext::try_new_root(SagaId::new(8002), "qa_v4_pb08", "step_p8").unwrap();
    let now_8b = SagaContext::now_millis();
    actor
        .saga
        .store()
        .append_batch_for_run(
            &comp_ctx,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: "qa_v4_pb08".into(),
                    saga_started_at_millis: comp_ctx.saga_started_at_millis(),
                    recorded_at_millis: now_8b,
                },
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: "qa_v4_pb08".into(),
                    saga_started_at_millis: comp_ctx.saga_started_at_millis(),
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: now_8b + 1,
                },
            ],
        )
        .unwrap();
    let bus = SagaChoreographyBus::new();
    let _obs = bus.subscribe_checked_fn("qa_v4_pb08", |_| true).unwrap();
    actor.attach_saga_bus(bus).unwrap();
    let _ = catch_unwind(AssertUnwindSafe(|| {
        run_phase_quarantined(
            &mut actor,
            &comp_ctx,
            ActiveSagaExecutionPhase::StepExecution,
            ("step_p8", "step_p8"),
            |a| {
                SagaIngress::sync_participant(
                    a,
                    SagaChoreographyEvent::SagaCompleted {
                        context: comp_ctx.clone(),
                    },
                )
                .on_terminal(|_, _| panic!("on_terminal hook boom"))
                .apply();
            },
        );
    }));
    let comp_entries = actor
        .saga
        .store()
        .read_for_saga_type("qa_v4_pb08", comp_ctx.saga_id())
        .unwrap();
    assert!(
        comp_entries.iter().any(|e| matches!(
            e.event,
            ParticipantEvent::ParticipantTerminalRecorded {
                outcome: ParticipantTerminalKind::Completed,
                ..
            }
        )),
        "Completed tombstone must remain durable"
    );
    assert!(
        !comp_entries
            .iter()
            .any(|e| matches!(e.event, ParticipantEvent::Quarantined { .. })),
        "panicking on_terminal hook after SagaCompleted must NOT overwrite Completed with Quarantined"
    );

    // 8c: CompensationError::Ambiguous persists quarantine strictly and emits SagaQuarantined
    //     without an unjournaled CompensationFailed.
    let mut amb_actor = Pb08Actor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        slot: None,
        mode: Mode::AmbiguousComp,
    };
    let amb_ctx = SagaContext::try_new_root(SagaId::new(8003), "qa_v4_pb08", "step_p8").unwrap();
    SagaIngress::sync_participant(
        &mut amb_actor,
        SagaChoreographyEvent::SagaStarted {
            context: amb_ctx.clone(),
            payload: vec![],
        },
    )
    .detached()
    .apply();
    let mut amb_emitted = Vec::new();
    SagaIngress::sync_participant(
        &mut amb_actor,
        SagaChoreographyEvent::CompensationRequested {
            context: amb_ctx.clone(),
            failed_step: "downstream".into(),
            reason: "undo needed".into(),
            failure: step_failure("downstream", "downstream", "undo needed"),
            steps_to_compensate: vec!["step_p8".into()],
        },
    )
    .detached()
    .on_emitted(|_, ev| amb_emitted.push(ev.clone()))
    .apply();
    assert!(
        amb_emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
        "ambiguous compensation must emit SagaQuarantined, got {amb_emitted:?}"
    );
    assert!(
        !amb_emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::CompensationFailed { .. })),
        "ambiguous compensation must NOT emit unjournaled CompensationFailed, got {amb_emitted:?}"
    );
    let amb_rows = amb_actor
        .saga
        .store()
        .read_for_saga_type("qa_v4_pb08", amb_ctx.saga_id())
        .unwrap();
    assert!(
        amb_rows
            .iter()
            .any(|e| matches!(e.event, ParticipantEvent::Quarantined { .. })),
        "ambiguous compensation must durably persist Quarantine"
    );
}

// ============================================================================
// PB-09 & PB-10: Detach hygiene, participant quarantine eviction, shared LMDB maintenance
// ============================================================================

define_saga_workflow_contract! {
    struct Pb09Contract {
        saga_type: "qa_v4_pb09",
        first_step: step_a,
        failure_authority: any,
        success_criteria: all_of [step_a],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            step_a => { participant: "p-a", depends_on: on_start }
        }
    }
}

#[test]
fn pb09_pb10_unsubscribe_detach_guard_participant_quarantine_eviction_and_lmdb_maintenance_isolation()
 {
    let dir = tempdir().unwrap();
    let opts = LmdbOpenOptions::new(16 * 1024 * 1024)
        .with_maintenance(LmdbMaintenanceConfig::new(Duration::from_millis(20), 16));
    let p_store =
        LmdbParticipantStore::open_with_options(dir.path(), "pb09-worker", opts.clone()).unwrap();
    let r_journal = Arc::new(
        LmdbTerminalResolverJournal::open_with_options(dir.path(), Pb09Contract::saga_type(), opts)
            .unwrap(),
    );

    // Part A: Detach hygiene and participant unsubscribe behavior.
    // (Direct bus.unsubscribe(resolver_sub) is unit-tested in src/bus/tests.rs because
    // TerminalResolverRuntime.subscription is crate-private.)
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<Pb09Contract>()
        .unwrap();
    let sub_a = bus
        .subscribe_workflow_step_fn(Pb09Contract::saga_type(), "step_a", |_| true)
        .unwrap();
    bus.attach_durable_terminal_resolver_for_contract::<Pb09Contract, _>(
        "qa4-pb09-res",
        Arc::clone(&r_journal),
    )
    .unwrap();
    bus.activate_terminal_resolver_recovery_for_contract::<Pb09Contract>()
        .unwrap();

    // Unsubscribing participant subscription drops step coverage without disturbing resolver.
    assert!(bus.unsubscribe(sub_a));
    let c_missing =
        SagaContext::try_new_root(SagaId::new(9001), Pb09Contract::saga_type(), "step_a").unwrap();
    assert!(matches!(
        bus.publish_strict(SagaChoreographyEvent::SagaStarted {
            context: c_missing,
            payload: vec![],
        }),
        Err(SagaBusPublishError::AdmissionRejected { .. })
    ));

    // Detach enforces guard: duplicate detach returns false, subsequent start fails closed,
    // and clean reattach + activation succeeds on the same LMDB journal.
    assert!(bus.detach_terminal_resolver(Pb09Contract::saga_type()));
    assert!(!bus.detach_terminal_resolver(Pb09Contract::saga_type()));
    let _sub_a2 = bus
        .subscribe_workflow_step_fn(Pb09Contract::saga_type(), "step_a", |_| true)
        .unwrap();
    let c_detached =
        SagaContext::try_new_root(SagaId::new(9002), Pb09Contract::saga_type(), "step_a").unwrap();
    assert!(matches!(
        bus.publish_strict(SagaChoreographyEvent::SagaStarted {
            context: c_detached,
            payload: vec![],
        }),
        Err(SagaBusPublishError::AdmissionRejected { .. })
    ));
    bus.attach_durable_terminal_resolver_for_contract::<Pb09Contract, _>(
        "qa4-pb09-res-2",
        Arc::clone(&r_journal),
    )
    .unwrap();
    bus.activate_terminal_resolver_recovery_for_contract::<Pb09Contract>()
        .unwrap();

    // Run a healthy saga end-to-end through the shared LMDB resolver journal.
    let c_ok =
        SagaContext::try_new_root(SagaId::new(9003), Pb09Contract::saga_type(), "step_a").unwrap();
    let waiter = spawn_terminal_waiter(&bus, &c_ok);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: c_ok.clone(),
        payload: vec![1],
    })
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::step_completed(
        c_ok.clone().try_with_step_name("step_a").unwrap(),
        vec![2],
        vec![1],
        false,
    ))
    .unwrap();
    let reply = waiter
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        reply.outcome,
        SagaTerminalOutcome::Completed { .. }
    ));

    // Part B: evict_reconciled_quarantine evicts only quarantined volatile state while
    // keeping durable replay fences intact across restart.
    let base = SagaContext::now_millis();
    let c_healthy = ctx_at(Pb09Contract::saga_type(), 9010, "step_a", base, base);
    let c_quar = ctx_at(
        Pb09Contract::saga_type(),
        9011,
        "step_a",
        base + 1,
        base + 1,
    );
    let c_active = ctx_at(
        Pb09Contract::saga_type(),
        9012,
        "step_a",
        base + 2,
        base + 2,
    );

    p_store
        .append_batch_for_run(
            &c_healthy,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: Pb09Contract::saga_type().into(),
                    saga_started_at_millis: c_healthy.saga_started_at_millis(),
                    recorded_at_millis: base,
                },
                ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: base + 1,
                },
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: Pb09Contract::saga_type().into(),
                    saga_started_at_millis: c_healthy.saga_started_at_millis(),
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: base + 2,
                },
            ],
        )
        .unwrap();
    p_store
        .append_batch_for_run(
            &c_quar,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: Pb09Contract::saga_type().into(),
                    saga_started_at_millis: c_quar.saga_started_at_millis(),
                    recorded_at_millis: base + 1,
                },
                ParticipantEvent::Quarantined {
                    reason: "manual quarantine".into(),
                    quarantined_at_millis: base + 2,
                },
            ],
        )
        .unwrap();
    p_store
        .append_batch_for_run(
            &c_active,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: Pb09Contract::saga_type().into(),
                    saga_started_at_millis: c_active.saga_started_at_millis(),
                    recorded_at_millis: base + 2,
                },
                ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: base + 3,
                },
            ],
        )
        .unwrap();

    // Shared LMDB maintenance compacts healthy completed run down to its single terminal summary row
    // while keeping quarantined run intact.
    assert!(
        wait_until(Duration::from_secs(2), || {
            p_store
                .read_for_saga_type(Pb09Contract::saga_type(), c_healthy.saga_id())
                .unwrap()
                .len()
                == 1
        }),
        "shared LMDB maintenance must compact healthy completed participant run"
    );
    assert!(
        p_store
            .read_for_saga_type(Pb09Contract::saga_type(), c_quar.saga_id())
            .unwrap()
            .iter()
            .any(|e| matches!(e.event, ParticipantEvent::Quarantined { .. })),
        "shared LMDB maintenance must preserve quarantined run"
    );

    // Hydrate healthy + quarantined into SagaParticipantSupport and exercise evict_reconciled_quarantine.
    // Note: an open StepExecutionStarted row (c_active) is intentionally quarantined on startup recovery;
    // to test that an active non-quarantined volatile entry is protected, start a live accepted step after recovery.
    let _ = c_active;
    struct ActivePb09Actor {
        saga: SagaParticipantSupport<LmdbParticipantStore>,
    }
    impl HasSagaParticipantSupport for ActivePb09Actor {
        type Store = LmdbParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for ActivePb09Actor {
        fn step_name(&self) -> &str {
            "step_a"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["qa_v4_pb09"]
        }
        fn execute_step(
            &mut self,
            _ctx: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Accepted {
                execution_id: StepExecutionId::new("exec-pb09-live"),
                policy: AcceptedStepPolicy::try_new(
                    Duration::from_secs(30),
                    Duration::from_secs(60),
                    AcceptedStepTimeoutOutcome::QuarantineSaga,
                )
                .unwrap(),
                compensation_data: vec![],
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

    let mut support_actor = ActivePb09Actor {
        saga: SagaParticipantSupport::new(p_store),
    };
    let _ = recover_participant_startup_for_saga_type(
        &mut support_actor.saga,
        "step_a",
        Pb09Contract::saga_type(),
    )
    .unwrap();
    let live_ctx = ctx_at(
        Pb09Contract::saga_type(),
        9013,
        "step_a",
        base + 10,
        base + 10,
    );
    SagaIngress::sync_participant(
        &mut support_actor,
        SagaChoreographyEvent::SagaStarted {
            context: live_ctx.clone(),
            payload: vec![],
        },
    )
    .detached()
    .apply();

    assert!(
        !support_actor
            .saga
            .evict_reconciled_quarantine(Pb09Contract::saga_type(), c_healthy.saga_id())
    );
    assert!(
        !support_actor
            .saga
            .evict_reconciled_quarantine(Pb09Contract::saga_type(), live_ctx.saga_id())
    );
    assert!(
        support_actor
            .saga
            .evict_reconciled_quarantine(Pb09Contract::saga_type(), c_quar.saga_id())
    );
    assert!(
        !support_actor
            .saga
            .evict_reconciled_quarantine(Pb09Contract::saga_type(), c_quar.saga_id())
    );

    // Durable replay fence remains intact across restart.
    drop(support_actor);
    let reopened_store = LmdbParticipantStore::open(dir.path(), "pb09-worker").unwrap();
    assert!(
        reopened_store
            .read_for_saga_type(Pb09Contract::saga_type(), c_quar.saga_id())
            .unwrap()
            .iter()
            .any(|e| matches!(e.event, ParticipantEvent::Quarantined { .. })),
        "durable quarantine replay fence must survive volatile eviction and restart"
    );
}

// ============================================================================
// API-01..03: Pre-spawned bind_participant, re-exports, try_with_step_name, Error::source
// ============================================================================

define_saga_workflow_contract! {
    struct ApiContract {
        saga_type: "qa_v4_api",
        first_step: step_a,
        failure_authority: any,
        success_criteria: all_of [step_a],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            step_a => { participant: "step_a", depends_on: on_start }
        }
    }
}

struct PreSpawnedActor {
    saga: SagaParticipantSupport<InMemoryParticipantStore>,
    observed: Arc<Mutex<HashSet<String>>>,
}

impl HasSagaParticipantSupport for PreSpawnedActor {
    type Store = InMemoryParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for PreSpawnedActor {
    fn step_name(&self) -> &str {
        "step_a"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["qa_v4_api"]
    }
    fn execute_step(&mut self, _ctx: &SagaContext, _input: &[u8]) -> Result<StepOutput, StepError> {
        Ok(StepOutput::Completed {
            output: b"ok".to_vec(),
            compensation_data: vec![],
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

impl SyncActor for PreSpawnedActor {
    type Contract = local_sync::contract::TellOnly;
    type Tell = ();
    type Ask = ();
    type Reply = ();
    type Channel = SagaParticipantChannel<()>;
    type PubSub = ();
    type Broadcast = ();
    fn handle_tell(&mut self, _msg: Self::Tell) {}
    fn handle_channel(&mut self, _channel_id: ChannelId, msg: Self::Channel) {
        if let SagaParticipantChannel::Saga(event) = msg {
            self.observed
                .lock()
                .unwrap()
                .insert(event.event_type().to_owned());
            SagaIngress::sync_participant(self, event).apply();
        }
    }
}

struct PreSpawnedObserver {
    seen: Arc<AtomicUsize>,
}

impl SyncActor for PreSpawnedObserver {
    type Contract = local_sync::contract::TellOnly;
    type Tell = ();
    type Ask = ();
    type Reply = ();
    type Channel = SagaParticipantChannel<()>;
    type PubSub = ();
    type Broadcast = ();
    fn handle_tell(&mut self, _msg: Self::Tell) {}
    fn handle_channel(&mut self, _channel_id: ChannelId, msg: Self::Channel) {
        if let SagaParticipantChannel::Saga(_) = msg {
            self.seen.fetch_add(1, Ordering::SeqCst);
        }
    }
}

struct FailingStore {
    inner: InMemoryParticipantStore,
    fail_writes: Arc<AtomicBool>,
}

impl ParticipantStore for FailingStore {
    fn max_run_start_millis(&self) -> Result<u64, JournalError> {
        self.inner.max_run_start_millis()
    }
    fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
        self.inner.list_sagas()
    }
    fn admit_and_record_intent(
        &self,
        context: &SagaContext,
        dedup_key: &str,
        trigger_event_type: &str,
    ) -> Result<StoreAdmission, JournalError> {
        self.inner
            .admit_and_record_intent(context, dedup_key, trigger_event_type)
    }
    fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
        self.inner.unresolved_saga_ids()
    }
    fn compact_terminal_detail(&self, max_runs: usize) -> Result<usize, JournalError> {
        self.inner.compact_terminal_detail(max_runs)
    }
    fn prune_resolved_before(
        &self,
        cutoff_millis: u64,
        batch_limit: usize,
    ) -> Result<usize, JournalError> {
        self.inner.prune_resolved_before(cutoff_millis, batch_limit)
    }
    fn append_for_run(
        &self,
        context: &SagaContext,
        event: ParticipantEvent,
    ) -> Result<u64, JournalError> {
        if self.fail_writes.load(Ordering::SeqCst) {
            return Err(JournalError::Storage("simulated write failure".into()));
        }
        self.inner.append_for_run(context, event)
    }
    fn append_batch_for_run(
        &self,
        context: &SagaContext,
        events: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, JournalError> {
        if self.fail_writes.load(Ordering::SeqCst) {
            return Err(JournalError::Storage("simulated batch failure".into()));
        }
        self.inner.append_batch_for_run(context, events)
    }
    fn append_batch_for_run_if_unchanged(
        &self,
        context: &SagaContext,
        expected_last_seq: Option<u64>,
        events: Vec<ParticipantEvent>,
    ) -> Result<Option<Vec<u64>>, JournalError> {
        if self.fail_writes.load(Ordering::SeqCst) {
            return Err(JournalError::Storage("simulated batch failure".into()));
        }
        self.inner
            .append_batch_for_run_if_unchanged(context, expected_last_seq, events)
    }
    fn is_processed_for_run(&self, context: &SagaContext, key: &str) -> Result<bool, JournalError> {
        self.inner.is_processed_for_run(context, key)
    }
    fn read_for_saga_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Result<Vec<icanact_saga_choreography::storage::JournalEntry>, JournalError> {
        self.inner.read_for_saga_type(saga_type, saga_id)
    }
    fn prune_for_saga_type(&self, saga_type: &str, saga_id: SagaId) -> Result<(), JournalError> {
        self.inner.prune_for_saga_type(saga_type, saga_id)
    }
    fn check_and_mark_for_run(
        &self,
        context: &SagaContext,
        dedupe_key: &str,
    ) -> Result<bool, JournalError> {
        self.inner.check_and_mark_for_run(context, dedupe_key)
    }
    fn remove_processed_for_run(
        &self,
        context: &SagaContext,
        dedupe_key: &str,
    ) -> Result<(), JournalError> {
        self.inner.remove_processed_for_run(context, dedupe_key)
    }
}

#[test]
fn api01_to_03_prespawned_bind_participant_step_coverage_nonpanicking_context_and_error_sources() {
    // 1. Crate-root and prelude exports for AcceptedStepPolicyError & SagaSupportPublishError.
    let _: fn() -> std::any::TypeId = || {
        use icanact_saga_choreography::prelude::{
            AcceptedStepPolicyError as PreludePolicyErr, SagaSupportPublishError as PreludePubErr,
        };
        assert_eq!(
            std::any::TypeId::of::<AcceptedStepPolicyError>(),
            std::any::TypeId::of::<PreludePolicyErr>()
        );
        assert_eq!(
            std::any::TypeId::of::<SagaSupportPublishError>(),
            std::any::TypeId::of::<PreludePubErr>()
        );
        std::any::TypeId::of::<PreludePolicyErr>()
    };
    assert_eq!(
        AcceptedStepPolicy::try_new(
            Duration::ZERO,
            Duration::from_secs(1),
            AcceptedStepTimeoutOutcome::QuarantineSaga,
        ),
        Err(AcceptedStepPolicyError::ZeroIdleTimeout)
    );

    // 2. try_with_step_name rejects TERMINAL_RESOLVER_STEP.
    let base_ctx =
        SagaContext::try_new_root(SagaId::new(10001), ApiContract::saga_type(), "step_a").unwrap();
    assert!(matches!(
        base_ctx.clone().try_with_step_name(TERMINAL_RESOLVER_STEP),
        Err(SagaContextError::ReservedStepName { .. })
    ));

    // 3. Pre-spawned bind_participant + bind_observer + capacity == 0 guard + real SagaCompleted.
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<ApiContract>()
        .unwrap();
    bus.attach_terminal_resolver_for_contract::<ApiContract>("qa4-api-resolver")
        .unwrap();

    let observed = Arc::new(Mutex::new(HashSet::new()));
    let mut actor = PreSpawnedActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        observed: Arc::clone(&observed),
    };
    actor.attach_saga_bus(bus.clone()).unwrap();
    let (actor_ref, _actor_handle) = local_sync::spawn(actor);

    let obs_seen = Arc::new(AtomicUsize::new(0));
    let (obs_ref, _obs_handle) = local_sync::spawn(PreSpawnedObserver {
        seen: Arc::clone(&obs_seen),
    });

    assert!(matches!(
        bus.bind_sync(&actor_ref)
            .channel::<()>("saga", 0)
            .bind_participant("step_a", DependencySpec::OnSagaStart, &["qa_v4_api"]),
        Err(SagaBindError::InvalidChannelCapacity)
    ));
    let _obs_subs = bus
        .bind_sync(&obs_ref)
        .channel::<()>("obs", 16)
        .bind_observer(&["qa_v4_api"])
        .expect("bind_observer must succeed");
    let _part_subs = bus
        .bind_sync(&actor_ref)
        .channel::<()>("saga", 16)
        .bind_participant("step_a", DependencySpec::OnSagaStart, &["qa_v4_api"])
        .expect("bind_participant must register step coverage");

    let waiter = spawn_terminal_waiter(&bus, &base_ctx);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: base_ctx,
        payload: b"api".to_vec(),
    })
    .unwrap();
    let reply = waiter
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap()
        .expect("pre-spawned participant saga must complete");
    assert!(matches!(
        reply.outcome,
        SagaTerminalOutcome::Completed { .. }
    ));
    assert!(wait_until(Duration::from_secs(2), || {
        obs_seen.load(Ordering::SeqCst) >= 2
    }));

    // 4. AcceptedStepError::Durability chains Error::source() to JournalError on store failure.
    struct FailingParticipant {
        saga: SagaParticipantSupport<FailingStore>,
    }
    impl HasSagaParticipantSupport for FailingParticipant {
        type Store = FailingStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for FailingParticipant {
        fn step_name(&self) -> &str {
            "step_fail"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["qa_v4_api_err"]
        }
        fn execute_step(
            &mut self,
            _ctx: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Accepted {
                execution_id: StepExecutionId::new("exec-dur-err"),
                policy: AcceptedStepPolicy::try_new(
                    Duration::from_secs(30),
                    Duration::from_secs(60),
                    AcceptedStepTimeoutOutcome::QuarantineSaga,
                )
                .unwrap(),
                compensation_data: vec![],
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

    let fail_writes = Arc::new(AtomicBool::new(false));
    let mut fp = FailingParticipant {
        saga: SagaParticipantSupport::new(FailingStore {
            inner: InMemoryParticipantStore::new(),
            fail_writes: Arc::clone(&fail_writes),
        }),
    };
    let err_ctx =
        SagaContext::try_new_root(SagaId::new(10002), "qa_v4_api_err", "step_fail").unwrap();
    SagaIngress::sync_participant(
        &mut fp,
        SagaChoreographyEvent::SagaStarted {
            context: err_ctx.clone(),
            payload: vec![],
        },
    )
    .detached()
    .apply();

    assert_eq!(fp.saga.accepted_workflow_steps().count(), 1);
    assert_eq!(fp.saga.accepted_workflow_compensations().count(), 0);
    assert_eq!(
        fp.saga
            .accepted_workflow_steps()
            .next()
            .unwrap()
            .execution_id,
        StepExecutionId::new("exec-dur-err")
    );

    fail_writes.store(true, Ordering::SeqCst);
    let err = fp
        .accepted_step(
            "qa_v4_api_err",
            err_ctx.saga_id(),
            StepExecutionId::new("exec-dur-err"),
        )
        .complete(AcceptedStepCompletion {
            completed_at_millis: SagaContext::now_millis(),
            output: vec![],
            compensation_data: vec![],
        })
        .expect_err("store failure must return AcceptedStepError::Durability");
    match &err {
        AcceptedStepError::Durability { .. } => {
            let src = err.source().expect(
                "AcceptedStepError::Durability must expose JournalError via Error::source()",
            );
            assert!(
                src.downcast_ref::<JournalError>().is_some(),
                "Error::source() must downcast to JournalError, got {src:?}"
            );
        }
        other => panic!("expected AcceptedStepError::Durability, got {other:?}"),
    }

    // Durable run history query via SagaChoreographyBus::read_durable_run_events:
    let bus_hist = SagaChoreographyBus::new();
    let mem_journal =
        Arc::new(icanact_saga_choreography::InMemoryTerminalResolverJournal::default());
    bus_hist
        .register_workflow_contract_provider::<ApiContract>()
        .unwrap();
    bus_hist
        .attach_durable_terminal_resolver_for_contract::<ApiContract, _>(
            "qa4-hist",
            Arc::clone(&mem_journal),
        )
        .unwrap();
    let hist_ctx =
        SagaContext::try_new_root(SagaId::new(10003), ApiContract::saga_type(), "api_step")
            .unwrap();
    mem_journal
        .append(SagaChoreographyEvent::SagaStarted {
            context: hist_ctx.clone(),
            payload: vec![1],
        })
        .unwrap();
    mem_journal
        .append(SagaChoreographyEvent::SagaCompleted {
            context: hist_ctx.clone(),
        })
        .unwrap();
    let recorded = bus_hist.read_durable_run_events(&hist_ctx).unwrap();
    assert_eq!(recorded.len(), 2);
    let shifted_ctx = SagaContext::from_parts_unchecked(
        hist_ctx.saga_id(),
        ApiContract::saga_type(),
        "api_step",
        hist_ctx.correlation_id(),
        hist_ctx.causation_id(),
        hist_ctx.trace_id(),
        hist_ctx.step_index(),
        hist_ctx.attempt(),
        hist_ctx.initiator_peer_id(),
        hist_ctx.saga_started_at_millis() + 1,
        hist_ctx.event_timestamp_millis(),
    );
    assert!(
        bus_hist
            .read_durable_run_events(&shifted_ctx)
            .unwrap()
            .is_empty()
    );
    let unattached_ctx =
        SagaContext::try_new_root(hist_ctx.saga_id(), "unattached_wf", "api_step").unwrap();
    assert!(bus_hist.read_durable_run_events(&unattached_ctx).is_err());
}
