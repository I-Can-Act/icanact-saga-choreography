//! QA v3 end-to-end regression suite covering PB-01 through PB-12
//! across real actors, `SagaChoreographyBus`, `TerminalResolver`, and LMDB v4 stores.

use std::collections::HashSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use icanact_core::local_sync::{self, ChannelId, SyncActor};
use icanact_saga_choreography::contracts::define_saga_workflow_contract;
use icanact_saga_choreography::durability::{
    AcceptedStepCompletion, ActiveSagaExecution, ActiveSagaExecutionPhase, HasActiveSagaExecution,
    PANIC_QUARANTINE_PUBLISH_KEY, recover_and_publish_participant_startup,
    run_async_phase_quarantined,
};
use icanact_saga_choreography::resolver::{TERMINAL_RESOLVER_STEP, TerminalResolver};
use icanact_saga_choreography::storage::{ParticipantEvent, ParticipantTerminalKind};
use icanact_saga_choreography::testkit::SagaTestWorld;
use icanact_saga_choreography::{
    AcceptedStepError, AcceptedStepPolicy, AcceptedStepTimeoutOutcome, CompensationError,
    CompensationOutput, DependencySpec, FailureAuthority, HasSagaParticipantSupport,
    HasSagaWorkflowParticipants, InMemoryParticipantStore, InMemoryTerminalResolverJournal,
    LmdbMaintenanceConfig, LmdbOpenOptions, LmdbParticipantStore, LmdbTerminalResolverJournal,
    ParticipantStore, SagaBindError, SagaBusConfig, SagaBusPublishError, SagaBusSetupError,
    SagaChoreographyBus, SagaChoreographyEvent, SagaContext, SagaContextError, SagaFailureDetails,
    SagaId, SagaIngress, SagaParticipant, SagaParticipantChannel, SagaParticipantSupport,
    SagaStateExt, SagaTerminalOutcome, SagaWorkflowContract, SagaWorkflowParticipant,
    SagaWorkflowStepContract, StepError, StepExecutionId, StepOutput, SuccessCriteria,
    TerminalPolicy, TerminalResolverJournal,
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

fn step_failure(step: &str, participant: &str, msg: &str) -> SagaFailureDetails {
    SagaFailureDetails::new(step, participant, None, msg, SagaContext::now_millis())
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

// ============================================================================
// PB-01: External TERMINAL_RESOLVER_STEP events are rejected
// ============================================================================

define_saga_workflow_contract! {
    struct TwoStepPb01Contract {
        saga_type: "qa_v3_pb01",
        first_step: step_a,
        failure_authority: any,
        success_criteria: all_of [step_b],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            step_a => { participant: "p-a", depends_on: on_start },
            step_b => { participant: "p-b", depends_on: after [step_a] }
        }
    }
}

#[test]
fn pb01_external_terminal_is_rejected_and_rollback_still_runs() {
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<TwoStepPb01Contract>()
        .unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_cb = Arc::clone(&seen);
    let _obs = bus
        .subscribe_checked_fn(TwoStepPb01Contract::saga_type(), move |ev| {
            seen_cb.lock().unwrap().push(ev.clone());
            true
        })
        .unwrap();
    let _sub_a = bus
        .subscribe_workflow_step_fn(TwoStepPb01Contract::saga_type(), "step_a", |_| true)
        .unwrap();
    let _sub_b = bus
        .subscribe_workflow_step_fn(TwoStepPb01Contract::saga_type(), "step_b", |_| true)
        .unwrap();
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    bus.attach_durable_terminal_resolver_for_contract::<TwoStepPb01Contract, _>(
        "pb01-resolver",
        Arc::clone(&journal),
    )
    .unwrap();

    // External SagaQuarantined on a pre-activation unknown run must NOT populate terminal outcomes.
    let pre_act =
        SagaContext::try_new_root(SagaId::new(100), TwoStepPb01Contract::saga_type(), "step_a")
            .unwrap();
    let _ = bus.publish_strict(SagaChoreographyEvent::SagaQuarantined {
        context: pre_act.next_step_unchecked(TERMINAL_RESOLVER_STEP),
        reason: "external pre-activation quarantine".into(),
        step: TERMINAL_RESOLVER_STEP.into(),
        participant_id: TERMINAL_RESOLVER_STEP.into(),
    });
    assert!(
        bus.take_terminal_outcome_for_run(&pre_act).is_none(),
        "external SagaQuarantined before activation must not store terminal outcome"
    );

    bus.activate_terminal_resolver_recovery_for_contract::<TwoStepPb01Contract>()
        .unwrap();

    // External SagaQuarantined on an unknown post-activation run must also not store terminal outcome.
    let unknown =
        SagaContext::try_new_root(SagaId::new(101), TwoStepPb01Contract::saga_type(), "step_a")
            .unwrap();
    let _ = bus.publish_strict(SagaChoreographyEvent::SagaQuarantined {
        context: unknown.next_step_unchecked(TERMINAL_RESOLVER_STEP),
        reason: "external unknown-run quarantine".into(),
        step: TERMINAL_RESOLVER_STEP.into(),
        participant_id: TERMINAL_RESOLVER_STEP.into(),
    });
    assert!(
        bus.take_terminal_outcome_for_run(&unknown).is_none(),
        "external SagaQuarantined for unknown run must not store terminal outcome"
    );

    // Start real run and complete step_a with compensation_available=true.
    let root =
        SagaContext::try_new_root(SagaId::new(102), TwoStepPb01Contract::saga_type(), "step_a")
            .unwrap();
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: root.clone(),
        payload: b"order".to_vec(),
    })
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::step_completed(
        root.next_step_unchecked("step_a"),
        b"a_out".to_vec(),
        b"order".to_vec(),
        true,
    ))
    .unwrap();

    // External SagaCompleted and SagaFailed claiming TERMINAL_RESOLVER_STEP must be rejected.
    let external_complete = bus.publish_strict(SagaChoreographyEvent::SagaCompleted {
        context: root.next_step_unchecked(TERMINAL_RESOLVER_STEP),
    });
    assert!(
        matches!(
            external_complete,
            Err(SagaBusPublishError::AdmissionRejected { .. })
        ),
        "external SagaCompleted with TERMINAL_RESOLVER_STEP must be rejected, got {external_complete:?}"
    );
    let external_fail = bus.publish_strict(SagaChoreographyEvent::SagaFailed {
        context: root.next_step_unchecked(TERMINAL_RESOLVER_STEP),
        reason: "external failure skipping rollback".into(),
        failure: Some(step_failure("step_b", "p-b", "external")),
    });
    assert!(
        matches!(
            external_fail,
            Err(SagaBusPublishError::AdmissionRejected { .. })
        ),
        "external SagaFailed with TERMINAL_RESOLVER_STEP must be rejected, got {external_fail:?}"
    );
    assert!(
        bus.take_terminal_outcome_for_run(&root).is_none(),
        "external terminals must not latch terminal outcome"
    );

    // Real StepFailed triggers CompensationRequested for step_a instead of skipping rollback.
    bus.publish_strict(SagaChoreographyEvent::StepFailed {
        context: root.next_step_unchecked("step_b"),
        participant_id: "p-b".into(),
        error_code: Some("E_B".into()),
        error: "step_b failed".into(),
        requires_compensation: true,
    })
    .unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || {
            seen.lock().unwrap().iter().any(|ev| {
                matches!(
                    ev,
                    SagaChoreographyEvent::CompensationRequested {
                        context,
                        steps_to_compensate,
                        ..
                    } if context.saga_id() == root.saga_id()
                        && steps_to_compensate.iter().any(|s| s.as_ref() == "step_a")
                )
            })
        }),
        "compensable step_a must still be compensated after external terminals"
    );

    bus.publish_strict(SagaChoreographyEvent::CompensationCompleted {
        context: root.next_step_unchecked("step_a"),
    })
    .unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || {
            bus.take_terminal_outcome_for_run(&root)
                .is_some_and(|out| matches!(out, SagaTerminalOutcome::Failed { .. }))
        }),
        "authoritative SagaFailed must emit after step_a finishes compensating"
    );

    // Ambiguous workflow resolution (same saga_type + step_name claimed by two handlers)
    // must emit SagaQuarantined rather than an incorrect SagaFailed.
    struct AmbiguousActor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
    }
    struct WfA;
    struct WfB;
    static WF_A: WfA = WfA;
    static WF_B: WfB = WfB;
    static AMBIG_WFS: [&'static dyn SagaWorkflowParticipant<AmbiguousActor>; 2] = [&WF_A, &WF_B];
    impl HasSagaParticipantSupport for AmbiguousActor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl HasSagaWorkflowParticipants for AmbiguousActor {
        fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
            &AMBIG_WFS
        }
    }
    macro_rules! impl_ambig_wf {
        ($ty:ty) => {
            impl SagaWorkflowParticipant<AmbiguousActor> for $ty {
                fn step_name(&self) -> &'static str {
                    "dup_step"
                }
                fn saga_types(&self) -> &[&'static str] {
                    &["qa_v3_ambig"]
                }
                fn execute_step(
                    &self,
                    _actor: &mut AmbiguousActor,
                    _ctx: &SagaContext,
                    _input: &[u8],
                ) -> Result<StepOutput, StepError> {
                    Ok(StepOutput::Completed {
                        output: vec![],
                        compensation_data: vec![],
                    })
                }
                fn compensate_step(
                    &self,
                    _actor: &mut AmbiguousActor,
                    _ctx: &SagaContext,
                    _data: &[u8],
                ) -> Result<CompensationOutput, CompensationError> {
                    Ok(CompensationOutput::Completed)
                }
            }
        };
    }
    impl_ambig_wf!(WfA);
    impl_ambig_wf!(WfB);

    let mut ambig_actor = AmbiguousActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
    };
    let ambig_ctx = SagaContext::try_new_root(SagaId::new(103), "qa_v3_ambig", "dup_step").unwrap();
    let mut invalid = Vec::new();
    SagaIngress::sync_workflow(
        &mut ambig_actor,
        SagaChoreographyEvent::SagaStarted {
            context: ambig_ctx.clone(),
            payload: vec![],
        },
    )
    .detached()
    .on_invalid(|ev| invalid.push(ev.clone()))
    .apply();
    assert!(
        matches!(
            invalid.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { .. }]
        ),
        "ambiguous workflow resolution must emit SagaQuarantined (never SagaFailed), got {invalid:?}"
    );
}

// ============================================================================
// PB-02: LMDB resolver journal unifies on rt: and refuses legacy r:
// ============================================================================

#[test]
fn pb02_lmdb_resolver_journal_unifies_on_rt_and_refuses_legacy_r_without_lockout() {
    let tmp = tempdir().unwrap();
    let dir = tmp.path();
    let opts = LmdbOpenOptions::new(16 * 1024 * 1024);

    let j_alpha =
        LmdbTerminalResolverJournal::open_with_options(dir, "qa_v3_alpha", opts.clone()).unwrap();
    let j_beta =
        LmdbTerminalResolverJournal::open_with_options(dir, "qa_v3_beta", opts.clone()).unwrap();
    let c_alpha = SagaContext::try_new_root(SagaId::new(201), "qa_v3_alpha", "s1").unwrap();
    let c_beta = SagaContext::try_new_root(SagaId::new(201), "qa_v3_beta", "s1").unwrap();
    j_alpha
        .append(SagaChoreographyEvent::SagaStarted {
            context: c_alpha.clone(),
            payload: b"a".to_vec(),
        })
        .unwrap();
    j_beta
        .append(SagaChoreographyEvent::SagaStarted {
            context: c_beta.clone(),
            payload: b"b".to_vec(),
        })
        .unwrap();
    drop(j_alpha);
    drop(j_beta);

    // Reopen cleanly across restarts and verify complete isolation per saga_type.
    let j_alpha2 =
        LmdbTerminalResolverJournal::open_with_options(dir, "qa_v3_alpha", opts.clone()).unwrap();
    let j_beta2 =
        LmdbTerminalResolverJournal::open_with_options(dir, "qa_v3_beta", opts.clone()).unwrap();
    assert_eq!(j_alpha2.read_all().unwrap().len(), 1);
    assert_eq!(j_beta2.read_all().unwrap().len(), 1);
    assert_eq!(
        j_alpha2.read_all().unwrap()[0].event.context().saga_type(),
        "qa_v3_alpha"
    );
    assert_eq!(
        j_beta2.read_all().unwrap()[0].event.context().saga_type(),
        "qa_v3_beta"
    );
    drop(j_alpha2);
    drop(j_beta2);

    // Seed directory with legacy "resolver:r:next_sequence" metadata.
    {
        let env = unsafe {
            shared_lmdb::heed::EnvOpenOptions::new()
                .read_txn_without_tls()
                .map_size(16 * 1024 * 1024)
                .max_dbs(16)
                .open(dir)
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
        meta.put(&mut wtxn, "resolver:r:next_sequence", "7")
            .unwrap();
        wtxn.commit().unwrap();
    }

    assert!(
        LmdbTerminalResolverJournal::open_with_options(dir, "qa_v3_alpha", opts.clone()).is_err(),
        "legacy r: metadata must prevent opening scoped rt: resolver journal"
    );

    // Remove the seeded legacy key and confirm existing rt: state was NOT corrupted.
    {
        let env = unsafe {
            shared_lmdb::heed::EnvOpenOptions::new()
                .read_txn_without_tls()
                .map_size(16 * 1024 * 1024)
                .max_dbs(16)
                .open(dir)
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
        meta.delete(&mut wtxn, "resolver:r:next_sequence").unwrap();
        wtxn.commit().unwrap();
    }
    let j_alpha3 =
        LmdbTerminalResolverJournal::open_with_options(dir, "qa_v3_alpha", opts).unwrap();
    assert_eq!(
        j_alpha3.read_all().unwrap().len(),
        1,
        "existing rt: rows must survive refused legacy r: open"
    );
}

// ============================================================================
// PB-03: Unpublished panic & startup-detected expired QuarantineSaga replay
// ============================================================================

define_saga_workflow_contract! {
    struct Pb03Contract {
        saga_type: "qa_v3_pb03",
        first_step: work,
        failure_authority: any,
        success_criteria: all_of [work],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            work => { participant: "p-work", depends_on: on_start }
        }
    }
}

struct PanickingLmdbActor {
    saga: SagaParticipantSupport<LmdbParticipantStore>,
}

impl HasSagaParticipantSupport for PanickingLmdbActor {
    type Store = LmdbParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for PanickingLmdbActor {
    fn step_name(&self) -> &str {
        "work"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["qa_v3_pb03"]
    }
    fn execute_step(&mut self, _ctx: &SagaContext, _input: &[u8]) -> Result<StepOutput, StepError> {
        panic!("boom while bus detached");
    }
    fn compensate_step(
        &mut self,
        _ctx: &SagaContext,
        _data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        Ok(CompensationOutput::Completed)
    }
}

#[test]
fn pb03_unpublished_panic_and_timeout_quarantines_replay_on_startup_recovery() {
    let tmp = tempdir().unwrap();

    // --- (a) Panic while detached writes Quarantined without PANIC_QUARANTINE_PUBLISH_KEY ---
    let panic_dir = tmp.path().join("panic_store");
    let store = LmdbParticipantStore::open(&panic_dir, "worker-pb03").unwrap();
    let mut actor = PanickingLmdbActor {
        saga: SagaParticipantSupport::new(store),
    };
    let panic_ctx = SagaContext::try_new_root(SagaId::new(301), "qa_v3_pb03", "work").unwrap();
    let caught = catch_unwind(AssertUnwindSafe(|| {
        SagaIngress::sync_participant(
            &mut actor,
            SagaChoreographyEvent::SagaStarted {
                context: panic_ctx.clone(),
                payload: b"go".to_vec(),
            },
        )
        .detached()
        .apply();
    }));
    assert!(caught.is_err(), "panic must re-unwind");
    assert!(
        !actor
            .saga
            .store()
            .is_processed_for_run(&panic_ctx, PANIC_QUARANTINE_PUBLISH_KEY)
            .unwrap(),
        "detached panic must not mark PANIC_QUARANTINE_PUBLISH_KEY"
    );
    drop(actor);

    // Reopen LMDB store, attach live resolver, replay startup recovery, and verify SagaQuarantined fences the run.
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<Pb03Contract>()
        .unwrap();
    let _step = bus
        .subscribe_workflow_step_fn("qa_v3_pb03", "work", |_| true)
        .unwrap();
    let resolver_journal =
        Arc::new(LmdbTerminalResolverJournal::open(&panic_dir, "qa_v3_pb03").unwrap());
    bus.attach_durable_terminal_resolver_for_contract::<Pb03Contract, _>(
        "pb03-res",
        Arc::clone(&resolver_journal),
    )
    .unwrap();
    // Seed the run as known/active on the resolver before replaying participant panic quarantine.
    resolver_journal
        .append(SagaChoreographyEvent::SagaStarted {
            context: panic_ctx.clone(),
            payload: b"go".to_vec(),
        })
        .unwrap();
    bus.activate_terminal_resolver_recovery_for_contract::<Pb03Contract>()
        .unwrap();

    let reopened = LmdbParticipantStore::open(&panic_dir, "worker-pb03").unwrap();
    let mut rec_support = SagaParticipantSupport::new(reopened);
    rec_support.attach_bus(bus.clone()).unwrap();
    let replayed =
        recover_and_publish_participant_startup(&mut rec_support, &[("work", "qa_v3_pb03")])
            .unwrap();
    assert_eq!(replayed, 1, "unpublished panic quarantine must replay once");
    assert!(
        wait_until(Duration::from_secs(2), || {
            bus.take_terminal_outcome_for_run(&panic_ctx)
                .is_some_and(|o| matches!(o, SagaTerminalOutcome::Quarantined { .. }))
        }),
        "replayed panic quarantine must fence the run on live resolver"
    );
    assert!(
        !rec_support
            .store()
            .is_processed_for_run(&panic_ctx, PANIC_QUARANTINE_PUBLISH_KEY)
            .unwrap()
    );
    assert!(
        bus.read_durable_run_events(&panic_ctx)
            .unwrap()
            .iter()
            .any(|row| matches!(row.event, SagaChoreographyEvent::SagaQuarantined { .. }))
    );
    assert_eq!(
        recover_and_publish_participant_startup(&mut rec_support, &[("work", "qa_v3_pb03")])
            .unwrap(),
        0
    );

    // --- (b) Startup-detected expired QuarantineSaga accepted step persists ParticipantEvent::Quarantined ---
    let exp_dir = tmp.path().join("expired_step");
    let exp_store = LmdbParticipantStore::open(&exp_dir, "worker-exp").unwrap();
    let exp_ctx = SagaContext::try_new_root(SagaId::new(302), "qa_v3_pb03", "work").unwrap();
    let past = 100u64;
    exp_store
        .append_batch_for_run(
            &exp_ctx,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: "qa_v3_pb03".into(),
                    saga_started_at_millis: exp_ctx.saga_started_at_millis(),
                    recorded_at_millis: past,
                },
                ParticipantEvent::AcceptedStepRecorded {
                    context: exp_ctx.clone(),
                    participant_id: "work".into(),
                    execution_id: StepExecutionId::new("exec-exp-step"),
                    idle_timeout_millis: 10,
                    hard_timeout_millis: 20,
                    timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                    saga_input: b"in".to_vec(),
                    compensation_data: b"undo".to_vec(),
                    accepted_at_millis: past,
                    deadline_at_millis: past + 10,
                    hard_deadline_at_millis: past + 20,
                },
            ],
        )
        .unwrap();
    drop(exp_store);

    let exp_bus = SagaChoreographyBus::new();
    let _exp_sub = exp_bus
        .subscribe_checked_fn("qa_v3_pb03", |_| true)
        .unwrap();
    let exp_reopened = LmdbParticipantStore::open(&exp_dir, "worker-exp").unwrap();
    let mut exp_support = SagaParticipantSupport::new(exp_reopened);
    exp_support.attach_bus(exp_bus).unwrap();
    let _ = recover_and_publish_participant_startup(&mut exp_support, &[("work", "qa_v3_pb03")])
        .unwrap();
    let step_rows = exp_support
        .store()
        .read_for_saga_type("qa_v3_pb03", exp_ctx.saga_id())
        .unwrap();
    assert!(
        step_rows
            .iter()
            .any(|e| matches!(e.event, ParticipantEvent::Quarantined { .. })),
        "startup-detected expired QuarantineSaga accepted step must persist ParticipantEvent::Quarantined"
    );

    // --- (c) Startup-detected expired QuarantineSaga accepted compensation persists ParticipantEvent::Quarantined ---
    let comp_dir = tmp.path().join("expired_comp");
    let comp_store = LmdbParticipantStore::open(&comp_dir, "worker-comp").unwrap();
    let comp_ctx = SagaContext::try_new_root(SagaId::new(303), "qa_v3_pb03", "work").unwrap();
    comp_store
        .append_batch_for_run(
            &comp_ctx,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: "qa_v3_pb03".into(),
                    saga_started_at_millis: comp_ctx.saga_started_at_millis(),
                    recorded_at_millis: past,
                },
                ParticipantEvent::StepExecutionCompleted {
                    output: b"ok".to_vec(),
                    compensation_data: b"undo".to_vec(),
                    completed_at_millis: past + 1,
                },
                ParticipantEvent::CompensationRequestRecorded {
                    context: comp_ctx.clone(),
                    failed_step: "later".into(),
                    reason: "rollback".into(),
                    failure: step_failure("later", "p-later", "rollback"),
                    steps_to_compensate: vec!["work".into()],
                    requested_at_millis: past + 2,
                },
                ParticipantEvent::AcceptedCompensationRecorded {
                    context: comp_ctx.clone(),
                    participant_id: "work".into(),
                    execution_id: StepExecutionId::new("exec-exp-comp"),
                    saga_input: b"in".to_vec(),
                    compensation_data: b"undo".to_vec(),
                    idle_timeout_millis: 10,
                    hard_timeout_millis: 20,
                    accepted_at_millis: past + 3,
                    deadline_at_millis: past + 13,
                    hard_deadline_at_millis: past + 23,
                },
            ],
        )
        .unwrap();
    drop(comp_store);

    let comp_bus = SagaChoreographyBus::new();
    let _comp_sub = comp_bus
        .subscribe_checked_fn("qa_v3_pb03", |_| true)
        .unwrap();
    let comp_reopened = LmdbParticipantStore::open(&comp_dir, "worker-comp").unwrap();
    let mut comp_support = SagaParticipantSupport::new(comp_reopened);
    comp_support.attach_bus(comp_bus).unwrap();
    let _ = recover_and_publish_participant_startup(&mut comp_support, &[("work", "qa_v3_pb03")])
        .unwrap();
    let comp_rows = comp_support
        .store()
        .read_for_saga_type("qa_v3_pb03", comp_ctx.saga_id())
        .unwrap();
    assert!(
        comp_rows
            .iter()
            .any(|e| matches!(e.event, ParticipantEvent::Quarantined { .. })),
        "startup-detected expired QuarantineSaga accepted compensation must persist ParticipantEvent::Quarantined"
    );
}

// ============================================================================
// PB-04: Cross-run older quarantine fences active successor live & directional isolation
// ============================================================================

define_saga_workflow_contract! {
    struct Pb04Contract {
        saga_type: "qa_v3_pb04",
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
fn pb04_cross_run_older_quarantine_fences_active_successor_live_and_directional_isolation_holds() {
    let bus = SagaChoreographyBus::with_config(
        SagaBusConfig::default().with_watchdog_tick_interval(Duration::from_millis(25)),
    );
    bus.register_workflow_contract_provider::<Pb04Contract>()
        .unwrap();
    let _step = bus
        .subscribe_workflow_step_fn("qa_v3_pb04", "step_a", |_| true)
        .unwrap();
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    let panic_next_progress = Arc::new(AtomicBool::new(false));
    let panic_next_progress_cb = Arc::clone(&panic_next_progress);
    let _obs = bus
        .subscribe_checked_fn("qa_v3_pb04", move |ev| {
            if matches!(ev, SagaChoreographyEvent::StepStarted { .. })
                && panic_next_progress_cb.swap(false, Ordering::SeqCst)
            {
                panic!("subscriber panic on progress");
            }
            true
        })
        .unwrap();
    bus.attach_durable_terminal_resolver_for_contract::<Pb04Contract, _>(
        "pb04-res",
        Arc::clone(&journal),
    )
    .unwrap();
    bus.activate_terminal_resolver_recovery_for_contract::<Pb04Contract>()
        .unwrap();

    // Run 1 fails cleanly. Late uncertainty on Run 1 fences its active successor.
    let r1 = ctx_at("qa_v3_pb04", 401, "step_a", 100, 100);
    let r2 = ctx_at("qa_v3_pb04", 401, "step_a", 200, 200);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: r1.clone(),
        payload: vec![1],
    })
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::StepFailed {
        context: r1.next_step_unchecked("step_a"),
        participant_id: "p-a".into(),
        error_code: None,
        error: "r1 failed cleanly".into(),
        requires_compensation: false,
    })
    .unwrap();
    assert!(wait_until(Duration::from_secs(2), || {
        bus.take_terminal_outcome_for_run(&r1)
            .is_some_and(|o| matches!(o, SagaTerminalOutcome::Failed { .. }))
    }));

    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: r2.clone(),
        payload: vec![2],
    })
    .unwrap();

    panic_next_progress.store(true, Ordering::SeqCst);
    assert!(matches!(
        bus.publish_strict(SagaChoreographyEvent::StepStarted {
            context: r1.next_step_unchecked("step_a"),
        }),
        Err(SagaBusPublishError::AdmissionRejected { .. })
    ));
    assert!(panic_next_progress.load(Ordering::SeqCst));

    bus.publish_strict(SagaChoreographyEvent::CompensationFailed {
        context: r1.next_step_unchecked("step_a"),
        participant_id: "p-a".into(),
        error: "late undo failure".into(),
        is_ambiguous: true,
    })
    .unwrap();

    let _ = bus.publish_strict(SagaChoreographyEvent::step_completed(
        r2.next_step_unchecked("step_a"),
        b"done".to_vec(),
        vec![2],
        false,
    ));
    assert!(
        wait_until(Duration::from_secs(2), || {
            bus.take_terminal_outcome_for_run(&r2)
                .is_some_and(|o| matches!(o, SagaTerminalOutcome::Quarantined { .. }))
        }),
        "older-run quarantine must fence active successor Run 2 live"
    );

    // Live progress still reaches the subscriber. A panic fences that exact run.
    let active = ctx_at("qa_v3_pb04", 404, "step_a", 300, 300);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: active.clone(),
        payload: vec![],
    })
    .unwrap();
    let panicked = bus.publish_strict(SagaChoreographyEvent::StepStarted {
        context: active.next_step_unchecked("step_a"),
    });
    assert!(
        matches!(panicked, Err(SagaBusPublishError::PartialDelivery { .. })),
        "subscriber panic must return PartialDelivery, got {panicked:?}"
    );
    assert!(wait_until(Duration::from_secs(2), || {
        bus.take_terminal_outcome_for_run(&active)
            .is_some_and(|o| matches!(o, SagaTerminalOutcome::Quarantined { .. }))
    }));

    // --- (b) Directional isolation: pre-admission quarantine on Run 2 after Run 1 Completed does NOT overwrite Run 1 ---
    struct IsoActor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
    }
    impl HasSagaParticipantSupport for IsoActor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for IsoActor {
        fn step_name(&self) -> &str {
            "step_a"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["qa_v3_pb04"]
        }
        fn execute_step(
            &mut self,
            _ctx: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Completed {
                output: vec![],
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

    let mut iso_actor = IsoActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
    };
    let ok_r1 = ctx_at("qa_v3_pb04", 402, "step_a", 100, 100);
    let late_r2 = ctx_at("qa_v3_pb04", 402, "step_a", 200, 200);
    assert!(
        iso_actor
            .admit_participant_event_strict(&ok_r1)
            .unwrap()
            .is_admitted()
    );
    iso_actor
        .retain_terminal_saga_strict(&ok_r1, ParticipantTerminalKind::Completed, "done")
        .unwrap();
    // Detached ingress triggers pre-admission quarantine on Run 2.
    SagaIngress::sync_participant(
        &mut iso_actor,
        SagaChoreographyEvent::SagaStarted {
            context: late_r2,
            payload: vec![],
        },
    )
    .apply();
    assert_eq!(
        iso_actor.terminal_run_outcome_strict(&ok_r1).unwrap(),
        Some(ParticipantTerminalKind::Completed),
        "Run 2 pre-admission quarantine must NOT overwrite Run 1 Completed outcome"
    );

    // --- (c) Late accepted_step.complete on older Run 1 (with undo data) after Run 2 started fences Run 2 live ---
    let late_bus = SagaChoreographyBus::with_config(
        SagaBusConfig::default().with_watchdog_tick_interval(Duration::from_millis(25)),
    );
    late_bus
        .register_workflow_contract_provider::<Pb04Contract>()
        .unwrap();
    let _late_step = late_bus
        .subscribe_workflow_step_fn("qa_v3_pb04", "step_a", |_| true)
        .unwrap();
    let late_journal = Arc::new(InMemoryTerminalResolverJournal::default());
    late_bus
        .attach_durable_terminal_resolver_for_contract::<Pb04Contract, _>(
            "pb04-late-res",
            Arc::clone(&late_journal),
        )
        .unwrap();
    late_bus
        .activate_terminal_resolver_recovery_for_contract::<Pb04Contract>()
        .unwrap();

    let mut acc_actor = IsoActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
    };
    acc_actor.attach_saga_bus(late_bus.clone()).unwrap();

    let acc_r1 = ctx_at("qa_v3_pb04", 403, "step_a", 100, 100);
    let acc_r2 = ctx_at("qa_v3_pb04", 403, "step_a", 200, 200);
    late_bus
        .publish_strict(SagaChoreographyEvent::SagaStarted {
            context: acc_r1.clone(),
            payload: vec![1],
        })
        .unwrap();
    let exec1 = StepExecutionId::new("exec-r1");
    acc_actor
        .accept_step(
            acc_r1.clone(),
            "p-a".into(),
            exec1.clone(),
            AcceptedStepPolicy::try_new(
                Duration::from_secs(30),
                Duration::from_secs(60),
                AcceptedStepTimeoutOutcome::QuarantineSaga,
            )
            .expect("valid policy"),
            vec![1],
            b"undo-r1".to_vec(),
            100,
        )
        .unwrap();
    // Run 1 fails cleanly before late accepted_step.complete publishes.
    late_bus
        .publish_strict(SagaChoreographyEvent::StepFailed {
            context: acc_r1.next_step_unchecked("step_a"),
            participant_id: "p-a".into(),
            error_code: None,
            error: "r1 failed".into(),
            requires_compensation: false,
        })
        .unwrap();
    assert!(wait_until(Duration::from_secs(2), || {
        late_bus
            .take_terminal_outcome_for_run(&acc_r1)
            .is_some_and(|o| matches!(o, SagaTerminalOutcome::Failed { .. }))
    }));

    // Run 2 starts and is active.
    late_bus
        .publish_strict(SagaChoreographyEvent::SagaStarted {
            context: acc_r2.clone(),
            payload: vec![2],
        })
        .unwrap();

    // Late accepted_step.complete on Run 1 with compensable effect publishes -> escalates Run 1 to Quarantined.
    let late_ev = acc_actor
        .accepted_step("qa_v3_pb04", acc_r1.saga_id(), exec1)
        .complete(AcceptedStepCompletion {
            completed_at_millis: 250,
            output: vec![1],
            compensation_data: b"undo-r1".to_vec(),
        })
        .unwrap();
    let _ = late_bus.publish_strict(late_ev);
    assert!(wait_until(Duration::from_secs(2), || {
        late_journal
            .read_saga_for_type_bounded("qa_v3_pb04", acc_r1.saga_id(), 32)
            .unwrap()
            .iter()
            .any(|e| {
                e.event.context().saga_started_at_millis() == 100
                    && matches!(e.event, SagaChoreographyEvent::SagaQuarantined { .. })
            })
    }));

    // Run 2 must NEVER commit SagaCompleted once older Run 1 quarantined!
    let _ = late_bus.publish_strict(SagaChoreographyEvent::step_completed(
        acc_r2.next_step_unchecked("step_a"),
        b"done".to_vec(),
        vec![2],
        false,
    ));
    assert!(
        wait_until(Duration::from_secs(2), || {
            late_bus
                .take_terminal_outcome_for_run(&acc_r2)
                .is_some_and(|o| matches!(o, SagaTerminalOutcome::Quarantined { .. }))
        }),
        "late accepted_step.complete quarantine on Run 1 must fence active Run 2 live"
    );
}

// ============================================================================
// PB-05: Concurrent detach and reattach serializes single-writer journal ownership
// ============================================================================

define_saga_workflow_contract! {
    struct Pb05Contract {
        saga_type: "qa_v3_pb05",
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
fn pb05_concurrent_detach_and_reattach_serializes_single_writer_journal_ownership() {
    let tmp = tempdir().unwrap();
    let journal = Arc::new(LmdbTerminalResolverJournal::open(tmp.path(), "qa_v3_pb05").unwrap());
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<Pb05Contract>()
        .unwrap();
    let _step = bus
        .subscribe_workflow_step_fn("qa_v3_pb05", "step_a", |_| true)
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let mut workers = Vec::new();

    for t in 0..4 {
        let bus_c = bus.clone();
        let journal_c = Arc::clone(&journal);
        let stop_c = Arc::clone(&stop);
        workers.push(std::thread::spawn(move || {
            for i in 0..12u64 {
                if stop_c.load(Ordering::Relaxed) {
                    break;
                }
                let _ = bus_c.attach_durable_terminal_resolver_for_contract::<Pb05Contract, _>(
                    "pb05-res",
                    Arc::clone(&journal_c),
                );
                let _ = bus_c.activate_terminal_resolver_recovery_for_contract::<Pb05Contract>();
                let ctx = SagaContext::try_new_root(
                    SagaId::new(500 + t * 100 + i),
                    "qa_v3_pb05",
                    "step_a",
                )
                .unwrap();
                let _ = bus_c.publish_strict(SagaChoreographyEvent::SagaStarted {
                    context: ctx,
                    payload: vec![],
                });
                let _ = bus_c.detach_terminal_resolver("qa_v3_pb05");
            }
        }));
    }

    for w in workers {
        w.join().expect("detach/reattach worker must not panic");
    }
    stop.store(true, Ordering::Relaxed);

    // Drop the storm bus and confirm every resolver actor releases its ReleaseGuard promptly.
    let waiter = bus.release_waiter();
    drop(_step);
    drop(bus);
    assert!(
        waiter.wait_timeout(Duration::from_secs(5)),
        "detached resolver handles must release promptly once bus drops"
    );

    // Attach a fresh bus to the same LMDB journal and verify clean recovery & completion.
    let bus2 = SagaChoreographyBus::new();
    bus2.register_workflow_contract_provider::<Pb05Contract>()
        .unwrap();
    let _step2 = bus2
        .subscribe_workflow_step_fn("qa_v3_pb05", "step_a", |_| true)
        .unwrap();
    bus2.attach_durable_terminal_resolver_for_contract::<Pb05Contract, _>(
        "pb05-res-final",
        Arc::clone(&journal),
    )
    .unwrap();
    bus2.activate_terminal_resolver_recovery_for_contract::<Pb05Contract>()
        .unwrap();
    let final_ctx = SagaContext::try_new_root(SagaId::new(5999), "qa_v3_pb05", "step_a").unwrap();
    bus2.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: final_ctx.clone(),
        payload: vec![],
    })
    .unwrap();
    bus2.publish_strict(SagaChoreographyEvent::step_completed(
        final_ctx.next_step_unchecked("step_a"),
        b"ok".to_vec(),
        vec![],
        false,
    ))
    .unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || {
            bus2.take_terminal_outcome_for_run(&final_ctx)
                .is_some_and(|o| matches!(o, SagaTerminalOutcome::Completed { .. }))
        }),
        "post-storm reattached resolver must settle final run cleanly"
    );
}

// ============================================================================
// PB-06: Resolver accepted timeout unwinnable DAG, AnyOf rollback, hard deadline, conflict
// ============================================================================

#[test]
fn pb06_resolver_accepted_timeout_unwinnable_dag_and_rollback_invariants() {
    // --- (a) Non-authoritative step timeout FailStep(false) immediately fails unwinnable DAG ---
    static AUTH_STEPS: [SagaWorkflowStepContract; 2] = [
        SagaWorkflowStepContract {
            step_name: "create_order",
            participant_id: "p-order",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "risk_check",
            participant_id: "p-risk",
            depends_on: DependencySpec::After("create_order"),
        },
    ];
    let unwinnable_policy = TerminalPolicy::try_new(
        "qa_v3_pb06_dag".into(),
        "pb06-dag".into(),
        FailureAuthority::OnlySteps(HashSet::from([Box::<str>::from("create_order")])),
        SuccessCriteria::AllOf(HashSet::from([
            Box::<str>::from("create_order"),
            Box::<str>::from("risk_check"),
        ])),
        Duration::from_secs(60),
        Duration::from_secs(60),
        &AUTH_STEPS,
    )
    .unwrap();
    let mut dag_resolver = TerminalResolver::new(unwinnable_policy);
    let dag_ctx =
        SagaContext::try_new_root(SagaId::new(601), "qa_v3_pb06_dag", "create_order").unwrap();
    let _ = dag_resolver.ingest(&SagaChoreographyEvent::SagaStarted {
        context: dag_ctx.clone(),
        payload: vec![],
    });
    let _ = dag_resolver.ingest(&SagaChoreographyEvent::step_completed(
        dag_ctx.next_step_unchecked("create_order"),
        vec![],
        vec![],
        false,
    ));
    // Helper participant to emit genuine StepAccepted events through the public API.
    struct AcceptorActor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        step: &'static str,
        saga_type: &'static str,
    }
    impl HasSagaParticipantSupport for AcceptorActor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for AcceptorActor {
        fn step_name(&self) -> &str {
            self.step
        }
        fn saga_types(&self) -> &[&'static str] {
            std::slice::from_ref(&self.saga_type)
        }
        fn execute_step(
            &mut self,
            _ctx: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Completed {
                output: vec![],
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

    let now = SagaContext::now_millis();
    let mut risk_actor = AcceptorActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        step: "risk_check",
        saga_type: "qa_v3_pb06_dag",
    };
    let risk_accepted = risk_actor
        .accept_step(
            dag_ctx.next_step_unchecked("risk_check"),
            "p-risk".into(),
            StepExecutionId::new("risk-exec-1"),
            AcceptedStepPolicy::try_new(
                Duration::from_millis(10),
                Duration::from_millis(20),
                AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: false,
                },
            )
            .expect("valid policy"),
            vec![],
            vec![],
            now,
        )
        .unwrap();
    let _ = dag_resolver.ingest(&risk_accepted.step_accepted_event());
    std::thread::sleep(Duration::from_millis(30));
    let timeout_events = dag_resolver.poll_timeouts();
    assert!(
        timeout_events.iter().any(|ev| matches!(
            ev,
            SagaChoreographyEvent::SagaFailed {
                failure: Some(details),
                ..
            } if details.step_name.as_ref() == "risk_check"
        )),
        "non-authoritative risk_check accepted timeout must immediately fail unwinnable DAG preserving failure details: {timeout_events:?}"
    );

    // --- (b) AnyOf with non-authoritative StepFailed(requires_compensation: true) must NOT strand uncompensated effects on SagaCompleted ---
    static ANY_STEPS: [SagaWorkflowStepContract; 2] = [
        SagaWorkflowStepContract {
            step_name: "fast_ok",
            participant_id: "p-fast",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "side_branch",
            participant_id: "p-side",
            depends_on: DependencySpec::OnSagaStart,
        },
    ];
    let any_policy = TerminalPolicy::try_new(
        "qa_v3_pb06_any".into(),
        "pb06-any".into(),
        FailureAuthority::OnlySteps(HashSet::from([Box::<str>::from("fast_ok")])),
        SuccessCriteria::AnyOf(HashSet::from([
            Box::<str>::from("fast_ok"),
            Box::<str>::from("side_branch"),
        ])),
        Duration::from_secs(60),
        Duration::from_secs(60),
        &ANY_STEPS,
    )
    .unwrap();
    let mut any_resolver = TerminalResolver::new(any_policy);
    let any_ctx = SagaContext::try_new_root(SagaId::new(602), "qa_v3_pb06_any", "fast_ok").unwrap();
    let _ = any_resolver.ingest(&SagaChoreographyEvent::SagaStarted {
        context: any_ctx.clone(),
        payload: vec![],
    });
    let _ = any_resolver.ingest(&SagaChoreographyEvent::StepFailed {
        context: any_ctx.next_step_unchecked("side_branch"),
        participant_id: "p-side".into(),
        error_code: None,
        error: "partial write needs compensation".into(),
        requires_compensation: true,
    });
    let complete_out = any_resolver.ingest(&SagaChoreographyEvent::step_completed(
        any_ctx.next_step_unchecked("fast_ok"),
        vec![],
        vec![],
        false,
    ));
    assert!(
        !complete_out
            .iter()
            .any(|ev| matches!(ev, SagaChoreographyEvent::SagaCompleted { .. })),
        "AnyOf must not emit SagaCompleted while non-authoritative branch has uncompensated effect: {complete_out:?}"
    );
    assert!(
        complete_out.iter().any(|ev| matches!(
            ev,
            SagaChoreographyEvent::CompensationRequested {
                steps_to_compensate,
                ..
            } if steps_to_compensate.iter().any(|s| s.as_ref() == "side_branch")
        )),
        "AnyOf with uncompensated failed branch must request compensation of side_branch before terminating: {complete_out:?}"
    );

    // --- (c) Non-resettable hard_deadline_at_millis caps renewals & conflicting execution_id quarantines ---
    let mut hard_resolver = TerminalResolver::new(
        TerminalPolicy::try_new(
            "qa_v3_pb06_hard".into(),
            "pb06-hard".into(),
            FailureAuthority::AnyParticipant,
            SuccessCriteria::AllOf(HashSet::from([Box::<str>::from("create_order")])),
            Duration::from_secs(60),
            Duration::from_secs(60),
            &AUTH_STEPS[..1],
        )
        .unwrap(),
    );
    let hard_ctx =
        SagaContext::try_new_root(SagaId::new(603), "qa_v3_pb06_hard", "create_order").unwrap();
    let _ = hard_resolver.ingest(&SagaChoreographyEvent::SagaStarted {
        context: hard_ctx.clone(),
        payload: vec![],
    });
    let base_now = SagaContext::now_millis();
    let mut order_actor = AcceptorActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        step: "create_order",
        saga_type: "qa_v3_pb06_hard",
    };
    let hard_accepted = order_actor
        .accept_step(
            hard_ctx.next_step_unchecked("create_order"),
            "p-order".into(),
            StepExecutionId::new("exec-1"),
            AcceptedStepPolicy::try_new(
                Duration::from_millis(10),
                Duration::from_millis(25),
                AcceptedStepTimeoutOutcome::QuarantineSaga,
            )
            .expect("valid policy"),
            vec![],
            vec![],
            base_now,
        )
        .unwrap();
    let _ = hard_resolver.ingest(&hard_accepted.step_accepted_event());
    // Attempt to push deadline beyond original hard_deadline_at_millis via a second accepted event for the same exec_id.
    let mut order_actor2 = AcceptorActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        step: "create_order",
        saga_type: "qa_v3_pb06_hard",
    };
    let renew_attempt = order_actor2
        .accept_step(
            hard_ctx.next_step_unchecked("create_order"),
            "p-order".into(),
            StepExecutionId::new("exec-1"),
            AcceptedStepPolicy::try_new(
                Duration::from_secs(60),
                Duration::from_secs(60),
                AcceptedStepTimeoutOutcome::QuarantineSaga,
            )
            .expect("valid policy"),
            vec![],
            vec![],
            base_now,
        )
        .unwrap();
    let _ = hard_resolver.ingest(&renew_attempt.step_accepted_event());
    std::thread::sleep(Duration::from_millis(40));
    let hard_out = hard_resolver.poll_timeouts();
    assert!(
        hard_out
            .iter()
            .any(|ev| matches!(ev, SagaChoreographyEvent::SagaQuarantined { .. })),
        "renewal must NOT reset hard_deadline_at_millis: {hard_out:?}"
    );

    // Conflicting concurrent execution_id immediately quarantines.
    let mut conflict_resolver = TerminalResolver::new(
        TerminalPolicy::try_new(
            "qa_v3_pb06_conflict".into(),
            "pb06-conflict".into(),
            FailureAuthority::AnyParticipant,
            SuccessCriteria::AllOf(HashSet::from([Box::<str>::from("create_order")])),
            Duration::from_secs(60),
            Duration::from_secs(60),
            &AUTH_STEPS[..1],
        )
        .unwrap(),
    );
    let c_ctx =
        SagaContext::try_new_root(SagaId::new(604), "qa_v3_pb06_conflict", "create_order").unwrap();
    let _ = conflict_resolver.ingest(&SagaChoreographyEvent::SagaStarted {
        context: c_ctx.clone(),
        payload: vec![],
    });
    let mut c_actor_a = AcceptorActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        step: "create_order",
        saga_type: "qa_v3_pb06_conflict",
    };
    let mut c_actor_b = AcceptorActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        step: "create_order",
        saga_type: "qa_v3_pb06_conflict",
    };
    let exec_a = c_actor_a
        .accept_step(
            c_ctx.next_step_unchecked("create_order"),
            "p-order".into(),
            StepExecutionId::new("exec-A"),
            AcceptedStepPolicy::try_new(
                Duration::from_secs(5),
                Duration::from_secs(10),
                AcceptedStepTimeoutOutcome::QuarantineSaga,
            )
            .expect("valid policy"),
            vec![],
            vec![],
            base_now,
        )
        .unwrap();
    let exec_b = c_actor_b
        .accept_step(
            c_ctx.next_step_unchecked("create_order"),
            "p-order".into(),
            StepExecutionId::new("exec-B"),
            AcceptedStepPolicy::try_new(
                Duration::from_secs(5),
                Duration::from_secs(10),
                AcceptedStepTimeoutOutcome::QuarantineSaga,
            )
            .expect("valid policy"),
            vec![],
            vec![],
            base_now,
        )
        .unwrap();
    let _ = conflict_resolver.ingest(&exec_a.step_accepted_event());
    let conflict_out = conflict_resolver.ingest(&exec_b.step_accepted_event());
    assert!(
        conflict_out
            .iter()
            .any(|ev| matches!(ev, SagaChoreographyEvent::SagaQuarantined { .. })),
        "conflicting concurrent execution_id must quarantine immediately: {conflict_out:?}"
    );
}

// ============================================================================
// PB-07: Astronomical from_parts tokens & validated constructors
// ============================================================================

#[test]
fn pb07_from_parts_astronomical_token_never_exhausts_process_run_allocator() {
    let before = SagaContext::current_run_start_millis();
    let _hi1 = SagaContext::from_parts_unchecked(
        SagaId::new(701),
        "qa_v3_pb07",
        "s1",
        1,
        1,
        1,
        0,
        0,
        [0; 32],
        u64::MAX - 1,
        1,
    );
    let _hi2 = SagaContext::from_parts_unchecked(
        SagaId::new(702),
        "qa_v3_pb07",
        "s1",
        2,
        2,
        2,
        0,
        0,
        [0; 32],
        u64::MAX,
        1,
    );
    let after = SagaContext::current_run_start_millis();
    assert_eq!(
        before, after,
        "from_parts with astronomical tokens must not advance global run allocator"
    );
    let next = SagaContext::try_new_root(SagaId::new(703), "qa_v3_pb07", "s1").unwrap();
    assert!(next.saga_started_at_millis() > 0 && next.saga_started_at_millis() < u64::MAX - 1);

    // try_new_root validations
    assert!(matches!(
        SagaContext::try_new_root(SagaId::new(704), "bad topic", "s1"),
        Err(SagaContextError::InvalidSagaType { .. })
    ));
    assert!(matches!(
        SagaContext::try_new_root(SagaId::new(705), "qa_v3_pb07", TERMINAL_RESOLVER_STEP),
        Err(SagaContextError::ReservedStepName { .. })
    ));

    // try_from_parts validations
    assert!(matches!(
        SagaContext::try_from_parts(
            SagaId::new(706),
            "qa_v3_pb07",
            "s1",
            1,
            1,
            1,
            0,
            0,
            [0; 32],
            0,
            1,
        ),
        Err(SagaContextError::ZeroRunStart)
    ));
    assert!(matches!(
        SagaContext::try_from_parts(
            SagaId::new(707),
            "qa_v3_pb07",
            "s1",
            1,
            1,
            1,
            0,
            0,
            [0; 32],
            u64::MAX,
            1,
        ),
        Err(SagaContextError::ExhaustedRunStart)
    ));
    // Resolver replay step name remains valid via try_from_parts.
    assert!(
        SagaContext::try_from_parts(
            SagaId::new(708),
            "qa_v3_pb07",
            TERMINAL_RESOLVER_STEP,
            1,
            1,
            1,
            0,
            0,
            [0; 32],
            1_000,
            1_000,
        )
        .is_ok()
    );
}

// ============================================================================
// PB-08: Async cancellation clears active slot & double subscriber panic unwind safe
// ============================================================================

#[test]
fn pb08_async_cancellation_clears_active_panic_slot_and_evicts_orphans_and_unwind_drop_never_aborts()
 {
    struct SlotActor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        slot: Option<ActiveSagaExecution>,
    }
    impl HasSagaParticipantSupport for SlotActor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl HasActiveSagaExecution for SlotActor {
        fn active_saga_execution_slot(&mut self) -> &mut Option<ActiveSagaExecution> {
            &mut self.slot
        }
    }

    let mut actor = SlotActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        slot: None,
    };
    let cancel_ctx = SagaContext::try_new_root(SagaId::new(801), "qa_v3_pb08", "s1").unwrap();
    let entered = Arc::new(AtomicBool::new(false));
    let entered_cb = Arc::clone(&entered);
    {
        let mut fut = std::pin::pin!(run_async_phase_quarantined(
            &mut actor,
            &cancel_ctx,
            ActiveSagaExecutionPhase::StepExecution,
            ("s1", "p1"),
            |_a| {
                let entered = Arc::clone(&entered_cb);
                async move {
                    entered.store(true, Ordering::SeqCst);
                    std::future::pending::<()>().await;
                }
            },
        ));
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        assert!(entered.load(Ordering::SeqCst));
        // Drop future mid-.await.
    }
    assert!(
        actor
            .slot
            .as_ref()
            .is_some_and(ActiveSagaExecution::is_cancelled),
        "dropped run_async_phase_quarantined must mark active_saga_execution_slot as cancelled"
    );

    // Double-panic subscriber scenario: two subscribers panic on the same topic; must unwind cleanly (no SIGABRT).
    define_saga_workflow_contract! {
        struct DoublePanicContract {
            saga_type: "qa_v3_pb08_bus",
            first_step: step_a,
            failure_authority: any,
            success_criteria: all_of [step_a],
            overall_timeout_ms: 5_000,
            stalled_timeout_ms: 5_000,
            steps: {
                step_a => { participant: "p-a", depends_on: on_start }
            }
        }
    }
    let bus = SagaChoreographyBus::with_config(
        SagaBusConfig::default().with_watchdog_tick_interval(Duration::from_millis(25)),
    );
    bus.register_workflow_contract_provider::<DoublePanicContract>()
        .unwrap();
    let _step = bus
        .subscribe_workflow_step_fn("qa_v3_pb08_bus", "step_a", |_| true)
        .unwrap();
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    bus.attach_durable_terminal_resolver_for_contract::<DoublePanicContract, _>(
        "pb08-res",
        Arc::clone(&journal),
    )
    .unwrap();
    bus.activate_terminal_resolver_recovery_for_contract::<DoublePanicContract>()
        .unwrap();
    let _p1 = bus
        .subscribe_checked_fn("qa_v3_pb08_bus", |ev| {
            if matches!(ev, SagaChoreographyEvent::SagaStarted { .. }) {
                panic!("first subscriber panic");
            }
            if matches!(ev, SagaChoreographyEvent::SagaQuarantined { .. }) {
                panic!("second subscriber panic during IngressTicket::drop fence diagnostic");
            }
            true
        })
        .unwrap();

    let panic_ctx =
        SagaContext::try_new_root(SagaId::new(802), "qa_v3_pb08_bus", "step_a").unwrap();
    let caught = bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: panic_ctx.clone(),
        payload: vec![],
    });
    assert!(
        matches!(caught, Err(SagaBusPublishError::PartialDelivery { .. })),
        "primary panic must be caught unwind-safely without double-panic SIGABRT, got {caught:?}"
    );
    assert!(
        wait_until(Duration::from_secs(2), || {
            journal
                .read_saga_for_type_bounded("qa_v3_pb08_bus", panic_ctx.saga_id(), 16)
                .unwrap()
                .iter()
                .any(|e| matches!(e.event, SagaChoreographyEvent::SagaQuarantined { .. }))
        }),
        "IngressTicket::drop must durably fence the run despite panicking quarantine subscriber"
    );
}

// ============================================================================
// PB-09 / PB-10 / PB-11: PublishFailed returns committed event & LMDB maintenance isolates unreadable run
// ============================================================================

#[test]
fn pb09_pb10_pb11_accepted_publish_failed_recovers_committed_event_and_lmdb_maintenance_skips_unreadable_run()
 {
    // --- Part A: PublishFailed preserves committed StepCompleted event ---
    struct AccActor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
    }
    impl HasSagaParticipantSupport for AccActor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for AccActor {
        fn step_name(&self) -> &str {
            "step_a"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["qa_v3_pb09"]
        }
        fn execute_step(
            &mut self,
            _ctx: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Completed {
                output: vec![],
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

    define_saga_workflow_contract! {
        struct Pb09Contract {
            saga_type: "qa_v3_pb09",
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
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<Pb09Contract>()
        .unwrap();
    // Subscribe a rejecting listener so publish_strict fails with RequiredPathDeliveryShortfall.
    let _reject = bus.subscribe_checked_fn("qa_v3_pb09", |_| false).unwrap();
    let mut actor = AccActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
    };
    actor.attach_saga_bus(bus).unwrap();
    let ctx = SagaContext::try_new_root(SagaId::new(901), "qa_v3_pb09", "step_a").unwrap();
    let exec_id = StepExecutionId::new("exec-pb09");
    actor
        .accept_step(
            ctx.clone(),
            "p-a".into(),
            exec_id.clone(),
            AcceptedStepPolicy::try_new(
                Duration::from_secs(30),
                Duration::from_secs(60),
                AcceptedStepTimeoutOutcome::QuarantineSaga,
            )
            .expect("valid policy"),
            vec![],
            vec![],
            SagaContext::now_millis(),
        )
        .unwrap();
    let err = actor
        .accepted_step("qa_v3_pb09", ctx.saga_id(), exec_id)
        .complete_and_publish(AcceptedStepCompletion {
            completed_at_millis: SagaContext::now_millis(),
            output: b"committed".to_vec(),
            compensation_data: vec![],
        })
        .expect_err("delivery shortfall after durable commit must return PublishFailed");
    match err {
        AcceptedStepError::PublishFailed { event, .. } => {
            assert!(
                matches!(
                    event.as_ref(),
                    SagaChoreographyEvent::StepCompleted { output, .. } if output == b"committed"
                ),
                "PublishFailed must return the durably committed StepCompleted event, got {event:?}"
            );
        }
        other => panic!("expected AcceptedStepError::PublishFailed, got {other:?}"),
    }

    // --- Part B: LMDB background maintenance isolates unreadable run while foreground fails closed ---
    let tmp = tempdir().unwrap();
    let bad_ctx = ctx_at("qa_v3_pb11", 1, "s", 100, 100);
    let good_ctx = ctx_at("qa_v3_pb11", 2, "s", 100, 100);
    {
        let seed_store = LmdbParticipantStore::open_with_options(
            tmp.path(),
            "maintenance-worker",
            LmdbOpenOptions::new(16 * 1024 * 1024),
        )
        .unwrap();
        for c in [&bad_ctx, &good_ctx] {
            seed_store
                .admit_and_record_intent(c, "d1", "trigger")
                .unwrap();
        }
    }

    let bad_key = {
        let env = unsafe {
            shared_lmdb::heed::EnvOpenOptions::new()
                .read_txn_without_tls()
                .map_size(16 * 1024 * 1024)
                .max_dbs(16)
                .open(tmp.path())
                .unwrap()
        };
        let mut wtxn = env.write_txn().unwrap();
        let rows = env
            .open_database::<shared_lmdb::heed::types::Str, shared_lmdb::heed::types::Bytes>(
                &wtxn,
                Some("participant_events"),
            )
            .unwrap()
            .unwrap();
        let key = rows
            .iter(&wtxn)
            .unwrap()
            .map(|r| r.unwrap().0.to_owned())
            .find(|k| k.contains(":00000000000000000001:") && k.ends_with("00000000000000000001"))
            .expect("low SagaId row must exist");
        rows.put(&mut wtxn, &key, b"corrupt-row").unwrap();
        wtxn.commit().unwrap();
        env.prepare_for_closing().wait();
        key
    };

    let store = LmdbParticipantStore::open_with_options(
        tmp.path(),
        "maintenance-worker",
        LmdbOpenOptions::new(16 * 1024 * 1024)
            .with_maintenance(LmdbMaintenanceConfig::new(Duration::from_millis(20), 16)),
    )
    .unwrap();

    for c in [&bad_ctx, &good_ctx] {
        store
            .append_for_run(
                c,
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: "qa_v3_pb11".into(),
                    saga_started_at_millis: 100,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 110,
                },
            )
            .unwrap();
    }

    assert!(
        wait_until(Duration::from_secs(2), || {
            store
                .read_for_saga_type("qa_v3_pb11", good_ctx.saga_id())
                .unwrap()
                .len()
                == 1
        }),
        "background maintenance must skip unreadable run and still compact healthy runs behind it"
    );
    // Foreground compact_terminal_detail must fail closed on the unreadable row.
    assert!(
        store.compact_terminal_detail(16).is_err(),
        "foreground compact_terminal_detail must fail closed on corrupted row"
    );
    drop(store);

    let env = unsafe {
        shared_lmdb::heed::EnvOpenOptions::new()
            .read_txn_without_tls()
            .map_size(16 * 1024 * 1024)
            .max_dbs(16)
            .open(tmp.path())
            .unwrap()
    };
    let rtxn = env.read_txn().unwrap();
    let rows = env
        .open_database::<shared_lmdb::heed::types::Str, shared_lmdb::heed::types::Bytes>(
            &rtxn,
            Some("participant_events"),
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        rows.get(&rtxn, &bad_key).unwrap(),
        Some(b"corrupt-row".as_slice()),
        "corrupted row must remain untouched"
    );
}

// ============================================================================
// PB-12: Fluent spawn prevalidates depends_on before on_start & testkit Drop unsubscribes
// ============================================================================

define_saga_workflow_contract! {
    struct Pb12Contract {
        saga_type: "qa_v3_pb12",
        first_step: step_a,
        failure_authority: any,
        success_criteria: all_of [step_b],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            step_a => { participant: "p-a", depends_on: on_start },
            step_b => { participant: "p-b", depends_on: after [step_a] }
        }
    }
}

#[test]
fn pb12_fluent_spawn_prevalidates_depends_on_before_actor_on_start_and_testkit_drop_cleans_up() {
    struct BadDepsActor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        on_start_called: Arc<AtomicBool>,
    }
    struct BadStepB;
    static BAD_STEP_B: BadStepB = BadStepB;
    static BAD_WFS: [&'static dyn SagaWorkflowParticipant<BadDepsActor>; 1] = [&BAD_STEP_B];
    impl HasSagaParticipantSupport for BadDepsActor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl HasSagaWorkflowParticipants for BadDepsActor {
        fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
            &BAD_WFS
        }
    }
    impl SagaWorkflowParticipant<BadDepsActor> for BadStepB {
        fn step_name(&self) -> &'static str {
            "step_b"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["qa_v3_pb12"]
        }
        fn depends_on(&self) -> DependencySpec {
            DependencySpec::OnSagaStart
        }
        fn execute_step(
            &self,
            _actor: &mut BadDepsActor,
            _ctx: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Completed {
                output: vec![],
                compensation_data: vec![],
            })
        }
        fn compensate_step(
            &self,
            _actor: &mut BadDepsActor,
            _ctx: &SagaContext,
            _data: &[u8],
        ) -> Result<CompensationOutput, CompensationError> {
            Ok(CompensationOutput::Completed)
        }
    }
    impl SyncActor for BadDepsActor {
        type Contract = local_sync::contract::TellOnly;
        type Tell = ();
        type Ask = ();
        type Reply = ();
        type Channel = SagaParticipantChannel<()>;
        type PubSub = ();
        type Broadcast = ();
        fn on_start(&mut self, _ctx: &mut local_sync::SyncContext<'_, Self>) {
            self.on_start_called.store(true, Ordering::SeqCst);
        }
        fn handle_tell(&mut self, _msg: Self::Tell) {}
        fn handle_channel(&mut self, _id: ChannelId, _msg: Self::Channel) {}
    }

    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<Pb12Contract>()
        .unwrap();
    let on_start_called = Arc::new(AtomicBool::new(false));
    let actor = BadDepsActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        on_start_called: Arc::clone(&on_start_called),
    };
    let err = match bus
        .spawn_sync(actor)
        .channel::<()>("saga", 16)
        .bind_workflow()
    {
        Ok(_) => panic!("spawn_sync must prevalidate depends_on mismatch before spawning"),
        Err(err) => err,
    };
    assert!(
        matches!(
            err,
            SagaBindError::BusSetup(SagaBusSetupError::StepDependencyMismatch { .. })
        ),
        "expected StepDependencyMismatch, got {err:?}"
    );
    assert!(
        !on_start_called.load(Ordering::SeqCst),
        "actor on_start must NOT run when depends_on prevalidation fails"
    );

    // Dropping SyncSagaParticipantHandle must automatically unsubscribe its bus routes.
    struct GoodParticipant {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        calls: Arc<AtomicUsize>,
    }
    impl HasSagaParticipantSupport for GoodParticipant {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for GoodParticipant {
        fn step_name(&self) -> &str {
            "step_a"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["qa_v3_drop"]
        }
        fn execute_step(
            &mut self,
            _ctx: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(StepOutput::Completed {
                output: vec![],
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
    impl SyncActor for GoodParticipant {
        type Contract = local_sync::contract::TellOnly;
        type Tell = ();
        type Ask = ();
        type Reply = ();
        type Channel = SagaParticipantChannel<()>;
        type PubSub = ();
        type Broadcast = ();
        fn handle_tell(&mut self, _msg: Self::Tell) {}
        fn handle_channel(&mut self, _id: ChannelId, msg: Self::Channel) {
            if let SagaParticipantChannel::Saga(event) = msg {
                SagaIngress::sync_participant(self, event).apply();
            }
        }
    }

    define_saga_workflow_contract! {
        struct Pb12DropContract {
            saga_type: "qa_v3_drop",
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
    let world = SagaTestWorld::new();
    world
        .bus()
        .register_workflow_contract_provider::<Pb12DropContract>()
        .unwrap();
    world
        .attach_terminal_resolver(Pb12DropContract::effective_terminal_policy(), "drop-res")
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let handle = world.spawn_sync_channel_participant::<GoodParticipant, ()>(
        GoodParticipant {
            saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
            calls: Arc::clone(&calls),
        },
        "saga",
        16,
    );
    let c1 = SagaContext::try_new_root(SagaId::new(1201), "qa_v3_drop", "step_a").unwrap();
    let stats_live = world
        .bus()
        .publish_best_effort(SagaChoreographyEvent::SagaStarted {
            context: c1.clone(),
            payload: vec![],
        });
    assert!(
        stats_live.delivered >= 2,
        "live testkit handle + capture subscriber must both receive events: {stats_live:?}"
    );
    assert!(
        wait_until(Duration::from_secs(2), || {
            calls.load(Ordering::SeqCst) == 1
        }),
        "calls stayed {} (transcript={:?})",
        calls.load(Ordering::SeqCst),
        world.transcript_for_saga(c1.saga_id())
    );

    drop(handle);

    let c2 = SagaContext::try_new_root(SagaId::new(1202), "qa_v3_drop", "step_a").unwrap();
    let stats_after_drop = world
        .bus()
        .publish_best_effort(SagaChoreographyEvent::SagaStarted {
            context: c2,
            payload: vec![],
        });
    assert!(
        stats_after_drop.attempted < stats_live.attempted,
        "dropped SyncSagaParticipantHandle must unsubscribe participant route: live={stats_live:?} after_drop={stats_after_drop:?}"
    );
    std::thread::sleep(Duration::from_millis(30));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "dropped participant must not receive further events"
    );
}
