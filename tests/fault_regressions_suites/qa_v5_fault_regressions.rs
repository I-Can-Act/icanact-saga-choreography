//! Permanent end-to-end fault regression suite for QA v5 findings (PB-01..PB-12).
#![cfg(all(feature = "lmdb", feature = "test-harness"))]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use icanact_core::local_sync;
use icanact_core::supervision::{Intensity, Strategy, SupervisorBuilder, SupervisorSpec};
use icanact_saga_choreography::contracts::define_saga_workflow_contract;
use icanact_saga_choreography::durability::recover_participants_startup;
use icanact_saga_choreography::resolver::{TERMINAL_RESOLVER_STEP, TerminalResolver};
use icanact_saga_choreography::state::SagaStateEntry;
use icanact_saga_choreography::storage::{
    JournalEntry, JournalError, LmdbMaintenanceConfig, LmdbOpenOptions, LmdbParticipantStore,
    ParticipantEvent, ParticipantTerminalKind, StoreAdmission,
};
use icanact_saga_choreography::{
    AllowsSagaTellIngress, CompensationError, CompensationOutput, DependencySpec,
    HasSagaParticipantSupport, InMemoryParticipantStore, InMemoryTerminalResolverJournal,
    LmdbTerminalResolverJournal, ParticipantStore, SagaBindError, SagaBusConfig,
    SagaBusPublishError, SagaBusQueryError, SagaChoreographyBus, SagaChoreographyEvent,
    SagaContext, SagaFailureDetails, SagaId, SagaIngress, SagaParticipant, SagaParticipantChannel,
    SagaParticipantSupport, SagaReplyError, SagaReplyToHandle, SagaTellEnvelope,
    SagaTerminalOutcome, SagaWorkflowContract, StepError, StepExecutionId, StepOutput,
    TerminalResolverJournal,
};
use shared_lmdb::heed::types::{Bytes, Str};
use shared_lmdb::{LmdbMultiDbStore, MultiDbStoreConfig};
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

fn hex_namespace(value: &str) -> String {
    let mut out = String::with_capacity(value.len() * 2 + 1);
    for byte in value.bytes() {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out.push(':');
    out
}

fn sample_failure(step: &str, participant: &str, msg: &str) -> SagaFailureDetails {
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

// ============================================================================
// 1. QA5 PB-01: shared-lmdb co-location & dynamic MDB_MAP_FULL auto-growth
// ============================================================================

define_saga_workflow_contract! {
    struct Qa5Pb01Contract {
        saga_type: "qa5_pb01",
        first_step: step_a,
        failure_authority: any,
        success_criteria: all_of [step_a, step_b],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            step_a => { participant: "p-a", depends_on: on_start },
            step_b => { participant: "p-b", depends_on: after [step_a] }
        }
    }
}

#[test]
fn qa5_pb01_shared_lmdb_colocation_and_dynamic_map_growth_under_load() {
    let dir = tempdir().unwrap();
    let opts = || LmdbOpenOptions::new(256 * 1024).with_max_map_size_bytes(8 * 1024 * 1024);

    // 1. Seed schema v4 via LmdbParticipantStore + LmdbTerminalResolverJournal.
    {
        let _ps =
            LmdbParticipantStore::open_with_options(dir.path(), "qa5-pb01-worker", opts()).unwrap();
        let _rj = LmdbTerminalResolverJournal::open_with_options(
            dir.path(),
            Qa5Pb01Contract::saga_type(),
            opts(),
        )
        .unwrap();
    }

    // 2. Co-locate user application table using shared_lmdb::LmdbMultiDbStore.
    let app_rows: Vec<(String, Vec<u8>)> = (0..32)
        .map(|i| (format!("order:{i:04}"), vec![i as u8; 256]))
        .collect();
    {
        let mut cfg = MultiDbStoreConfig::new(["meta", "user_app"]);
        cfg.map_size_bytes = 256 * 1024;
        cfg.max_dbs = 16;
        let app_store = LmdbMultiDbStore::open(dir.path(), cfg, "qa5-app").unwrap();
        let env = app_store.env();
        let mut txn = env.write_txn().unwrap();
        let user_db = env
            .create_database::<Str, Bytes>(&mut txn, Some("user_app"))
            .unwrap();
        for (k, v) in &app_rows {
            user_db.put(&mut txn, k, v).unwrap();
        }
        txn.commit().unwrap();
    }

    // 3. Reopen saga stores with 64 KiB initial map and 8 MiB ceiling and run 24 payload-heavy sagas.
    let p_store =
        LmdbParticipantStore::open_with_options(dir.path(), "qa5-pb01-worker", opts()).unwrap();
    let r_journal = Arc::new(
        LmdbTerminalResolverJournal::open_with_options(
            dir.path(),
            Qa5Pb01Contract::saga_type(),
            opts(),
        )
        .unwrap(),
    );

    let bus = SagaChoreographyBus::new();
    bus.workflow::<Qa5Pb01Contract>()
        .unwrap()
        .attach_durable_resolver("qa5-pb01-res", Arc::clone(&r_journal))
        .unwrap()
        .activate()
        .unwrap();
    let _step_sub = bus
        .subscribe_workflow_step_fn(Qa5Pb01Contract::saga_type(), "step_a", |_| true)
        .unwrap();
    let _step_b_sub = bus
        .subscribe_workflow_step_fn(Qa5Pb01Contract::saga_type(), "step_b", |_| true)
        .unwrap();

    let payload = vec![0x5a_u8; 16 * 1024];
    for i in 1..=24u64 {
        let ctx = SagaContext::try_new_root(SagaId::new(i), Qa5Pb01Contract::saga_type(), "step_a")
            .unwrap();
        p_store
            .admit_and_record_intent(&ctx, &format!("d-{i}"), "SagaStarted")
            .unwrap();
        p_store
            .append_for_run(
                &ctx,
                ParticipantEvent::StepExecutionCompleted {
                    output: payload.clone(),
                    compensation_data: payload.clone(),
                    completed_at_millis: ctx.saga_started_at_millis() + 1,
                },
            )
            .unwrap();

        let waiter = spawn_terminal_waiter(&bus, &ctx);
        bus.publish_strict(SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: payload.clone(),
        })
        .unwrap();

        if i % 2 == 0 {
            bus.publish_strict(SagaChoreographyEvent::step_completed(
                ctx.next_step_unchecked("step_a"),
                payload.clone(),
                payload.clone(),
                false,
            ))
            .unwrap();
            bus.publish_strict(SagaChoreographyEvent::step_completed(
                ctx.next_step_unchecked("step_b"),
                payload.clone(),
                payload.clone(),
                false,
            ))
            .unwrap();
            let reply = waiter
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(matches!(
                reply.outcome,
                SagaTerminalOutcome::Completed { .. }
            ));
            p_store
                .append_for_run(
                    &ctx,
                    ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: ctx.saga_type().into(),
                        saga_started_at_millis: ctx.saga_started_at_millis(),
                        outcome: ParticipantTerminalKind::Completed,
                        reason: "ok".into(),
                        recorded_at_millis: ctx.saga_started_at_millis() + 2,
                    },
                )
                .unwrap();
        } else {
            bus.publish_strict(SagaChoreographyEvent::step_completed(
                ctx.next_step_unchecked("step_a"),
                payload.clone(),
                payload.clone(),
                true,
            ))
            .unwrap();
            bus.publish_strict(SagaChoreographyEvent::StepFailed {
                context: ctx.next_step_unchecked("step_b"),
                participant_id: "p-b".into(),
                error_code: Some("E_RB".into()),
                error: "rollback under growth".into(),
                requires_compensation: false,
            })
            .unwrap();
            assert!(wait_until(Duration::from_secs(5), || {
                r_journal
                    .read_run_for_type_bounded(
                        ctx.saga_type(),
                        ctx.saga_id(),
                        ctx.saga_started_at_millis(),
                        32,
                    )
                    .unwrap()
                    .iter()
                    .any(|e| matches!(e.event, SagaChoreographyEvent::CompensationRequested { .. }))
            }));
            bus.publish_strict(SagaChoreographyEvent::CompensationCompleted {
                context: ctx.next_step_unchecked("step_a"),
            })
            .unwrap();
            let reply = waiter
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(matches!(reply.outcome, SagaTerminalOutcome::Failed { .. }));
            p_store
                .append_for_run(
                    &ctx,
                    ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: ctx.saga_type().into(),
                        saga_started_at_millis: ctx.saga_started_at_millis(),
                        outcome: ParticipantTerminalKind::Failed,
                        reason: "rolled_back".into(),
                        recorded_at_millis: ctx.saga_started_at_millis() + 2,
                    },
                )
                .unwrap();
        }
    }

    let data_len = std::fs::metadata(dir.path().join("data.mdb"))
        .unwrap()
        .len();
    assert!(
        data_len > 256 * 1024,
        "expected dynamic MDB_MAP_FULL auto-growth above 256 KiB, got {data_len}"
    );

    drop(bus);
    drop(r_journal);
    drop(p_store);

    // 4. Verify all co-located user app rows remain intact byte-for-byte.
    let mut cfg = MultiDbStoreConfig::new(["meta", "user_app"]);
    cfg.map_size_bytes = 8 * 1024 * 1024;
    cfg.max_dbs = 16;
    let app_store = LmdbMultiDbStore::open(dir.path(), cfg, "qa5-app-verify").unwrap();
    let rtxn = app_store.env().read_txn().unwrap();
    let user_db = app_store
        .env()
        .open_database::<Str, Bytes>(&rtxn, Some("user_app"))
        .unwrap()
        .unwrap();
    for (k, expected) in &app_rows {
        assert_eq!(
            user_db.get(&rtxn, k).unwrap(),
            Some(expected.as_slice()),
            "co-located user row {k} must survive dynamic map growth"
        );
    }
}

// ============================================================================
// 2. QA5 PB-02: corrupt ~detail: index isolated without halting compaction
// ============================================================================

#[test]
fn qa5_pb02_corrupt_maintenance_index_isolated_without_halting_background_compaction() {
    let dir = tempdir().unwrap();
    let worker = "qa5-pb02-worker";
    let namespace = hex_namespace(worker);
    let healthy_ctx = SagaContext::try_new_root(SagaId::new(201), "qa5_pb02", "work").unwrap();
    let healthy_ctx_2 = SagaContext::try_new_root(SagaId::new(202), "qa5_pb02", "work").unwrap();

    // Seed two healthy completed runs with heavy detail rows, then close store to write corrupt index rows.
    {
        let store = LmdbParticipantStore::open(dir.path(), worker).unwrap();
        for (idx, ctx) in [&healthy_ctx, &healthy_ctx_2].iter().enumerate() {
            store
                .admit_and_record_intent(ctx, &format!("d-{idx}"), "SagaStarted")
                .unwrap();
            store
                .append_for_run(
                    ctx,
                    ParticipantEvent::StepExecutionCompleted {
                        output: vec![2; 1024],
                        compensation_data: vec![3; 1024],
                        completed_at_millis: ctx.saga_started_at_millis() + 1,
                    },
                )
                .unwrap();
            store
                .append_for_run(
                    ctx,
                    ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: ctx.saga_type().into(),
                        saga_started_at_millis: ctx.saga_started_at_millis(),
                        outcome: ParticipantTerminalKind::Completed,
                        reason: "done".into(),
                        recorded_at_millis: ctx.saga_started_at_millis() + 2,
                    },
                )
                .unwrap();
        }
        assert!(
            store
                .read_for_saga_type("qa5_pb02", healthy_ctx.saga_id())
                .unwrap()
                .len()
                > 1
        );
    }

    // Write malformed ~detail: rows (invalid UTF-8 and foreign namespace target).
    {
        let mut cfg = MultiDbStoreConfig::new(["meta", "participant_runs"]);
        cfg.map_size_bytes = 1024 * 1024;
        cfg.max_dbs = 16;
        let raw_store = LmdbMultiDbStore::open(dir.path(), cfg, "qa5-pb02-simulate").unwrap();
        let mut txn = raw_store.env().write_txn().unwrap();
        let runs = raw_store
            .env()
            .open_database::<Str, Bytes>(&txn, Some("participant_runs"))
            .unwrap()
            .unwrap();
        runs.put(
            &mut txn,
            &format!("~detail:{namespace}00000000000000000001"),
            &[0xff, 0xfe],
        )
        .unwrap();
        runs.put(
            &mut txn,
            &format!("~detail:{namespace}00000000000000000002"),
            b"foreign:run",
        )
        .unwrap();
        txn.commit().unwrap();
    }

    // Reopen with active background maintenance and prove healthy runs still compact.
    let maint_opts = LmdbOpenOptions::new(1024 * 1024)
        .with_maintenance(LmdbMaintenanceConfig::new(Duration::from_millis(25), 16));
    let store = LmdbParticipantStore::open_with_options(dir.path(), worker, maint_opts).unwrap();
    assert!(
        wait_until(Duration::from_secs(5), || {
            let len1 = store
                .read_for_saga_type("qa5_pb02", healthy_ctx.saga_id())
                .unwrap()
                .len();
            let len2 = store
                .read_for_saga_type("qa5_pb02", healthy_ctx_2.saga_id())
                .unwrap()
                .len();
            len1 == 1 && len2 == 1
        }),
        "background compaction must isolate corrupt ~detail: rows and still compact healthy runs"
    );
}

// ============================================================================
// 3. QA5 PB-03: supervised channel participant restart reconnects automatically
// ============================================================================

define_saga_workflow_contract! {
    struct Qa5Pb03Contract {
        saga_type: "qa5_pb03",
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

struct SupervisedParticipantActor {
    saga: SagaParticipantSupport<Arc<InMemoryParticipantStore>>,
    panic_next: Arc<AtomicBool>,
    executions: Arc<AtomicUsize>,
}

enum SupervisedMsg {
    Saga(Box<SagaChoreographyEvent>),
}

impl From<SagaParticipantChannel<()>> for SupervisedMsg {
    fn from(value: SagaParticipantChannel<()>) -> Self {
        match value {
            SagaParticipantChannel::Saga(ev) => Self::Saga(Box::new(ev)),
            SagaParticipantChannel::Business(()) => unreachable!(),
        }
    }
}

impl HasSagaParticipantSupport for SupervisedParticipantActor {
    type Store = Arc<InMemoryParticipantStore>;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for SupervisedParticipantActor {
    fn step_name(&self) -> &str {
        "step_a"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["qa5_pb03"]
    }
    fn execute_step(&mut self, _ctx: &SagaContext, _input: &[u8]) -> Result<StepOutput, StepError> {
        self.executions.fetch_add(1, Ordering::SeqCst);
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

impl local_sync::SyncActor for SupervisedParticipantActor {
    type Contract = icanact_core::local_sync::contract::TellOnly;
    type Tell = SupervisedMsg;
    type Ask = ();
    type Reply = ();
    type Channel = SupervisedMsg;
    type PubSub = ();
    type Broadcast = ();

    fn handle_tell(&mut self, msg: Self::Tell) {
        let SupervisedMsg::Saga(ev) = msg;
        if self.panic_next.swap(false, Ordering::SeqCst) {
            panic!("simulated crash forcing supervised restart");
        }
        SagaIngress::sync_participant(self, *ev).apply();
    }

    fn handle_channel(&mut self, _channel_id: local_sync::ChannelId, msg: Self::Channel) {
        self.handle_tell(msg);
    }
}

#[test]
fn qa5_pb03_supervised_channel_participant_restart_reconnects_automatically() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let bus = SagaChoreographyBus::new();
    bus.workflow::<Qa5Pb03Contract>()
        .unwrap()
        .attach_in_memory_resolver("qa5-pb03-res")
        .unwrap()
        .activate()
        .unwrap();

    let store = Arc::new(InMemoryParticipantStore::new());
    let panic_next = Arc::new(AtomicBool::new(false));
    let executions = Arc::new(AtomicUsize::new(0));
    let bus_for_factory = bus.clone();
    let store_for_factory = Arc::clone(&store);
    let panic_for_factory = Arc::clone(&panic_next);
    let exec_for_factory = Arc::clone(&executions);

    let mut sup = SupervisorBuilder::from_spec(SupervisorSpec::new(
        Strategy::OneForOne,
        Intensity::default(),
    ));
    let stable_ref = sup
        .supervise()
        .supervise_with(move || {
            let mut saga = SagaParticipantSupport::new(Arc::clone(&store_for_factory));
            let _ = saga.attach_bus(bus_for_factory.clone());
            SupervisedParticipantActor {
                saga,
                panic_next: Arc::clone(&panic_for_factory),
                executions: Arc::clone(&exec_for_factory),
            }
        })
        .spawn_sync();
    let node = rt.block_on(sup.build().spawn()).unwrap();

    let _subs = bus
        .bind_sync(&stable_ref)
        .channel::<()>("qa5_pb03_ch", 16)
        .bind_participant("step_a", DependencySpec::OnSagaStart, &["qa5_pb03"])
        .unwrap();

    // Saga 1 succeeds on generation 0.
    let c1 = SagaContext::try_new_root(SagaId::new(301), Qa5Pb03Contract::saga_type(), "step_a")
        .unwrap();
    let w1 = spawn_terminal_waiter(&bus, &c1);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: c1,
        payload: vec![1],
    })
    .unwrap();
    let r1 = w1
        .recv_timeout(Duration::from_secs(3))
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(r1.outcome, SagaTerminalOutcome::Completed { .. }));
    assert_eq!(executions.load(Ordering::SeqCst), 1);

    // Crash generation 0 so supervisor restarts the actor on the same stable ref (closing gen-0 channel).
    panic_next.store(true, Ordering::SeqCst);
    let dummy_ctx =
        SagaContext::try_new_root(SagaId::new(302), Qa5Pb03Contract::saga_type(), "step_a")
            .unwrap();
    assert!(stable_ref.tell(SupervisedMsg::Saga(Box::new(
        SagaChoreographyEvent::StepStarted { context: dummy_ctx },
    ))));
    // Wait until supervisor finishes restarting the child.
    std::thread::sleep(Duration::from_millis(200));

    // Saga 2 must transparently reconnect the channel forwarder on `Closed` and complete!
    let c2 = SagaContext::try_new_root(SagaId::new(303), Qa5Pb03Contract::saga_type(), "step_a")
        .unwrap();
    let w2 = spawn_terminal_waiter(&bus, &c2);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: c2,
        payload: vec![2],
    })
    .unwrap();
    let r2 = w2
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(r2.outcome, SagaTerminalOutcome::Completed { .. }));
    assert_eq!(executions.load(Ordering::SeqCst), 2);

    rt.block_on(node.shutdown());
}

// ============================================================================
// 4. QA5 PB-04: panicking subscriber during resolver fanout keeps resolver alive
// ============================================================================

define_saga_workflow_contract! {
    struct Qa5Pb04Contract {
        saga_type: "qa5_pb04",
        first_step: step_a,
        failure_authority: any,
        success_criteria: all_of [step_a, step_b],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            step_a => { participant: "p-a", depends_on: on_start },
            step_b => { participant: "p-b", depends_on: after [step_a] }
        }
    }
}

#[test]
fn qa5_pb04_panicking_subscriber_during_resolver_fanout_keeps_resolver_alive() {
    let dir = tempdir().unwrap();
    let journal = Arc::new(
        LmdbTerminalResolverJournal::open(dir.path(), Qa5Pb04Contract::saga_type()).unwrap(),
    );
    let bus = SagaChoreographyBus::new();
    bus.workflow::<Qa5Pb04Contract>()
        .unwrap()
        .attach_durable_resolver("qa5-pb04-res", Arc::clone(&journal))
        .unwrap()
        .activate()
        .unwrap();
    let _step = bus
        .subscribe_workflow_step_fn(Qa5Pb04Contract::saga_type(), "step_a", |_| true)
        .unwrap();
    let _step_b = bus
        .subscribe_workflow_step_fn(Qa5Pb04Contract::saga_type(), "step_b", |_| true)
        .unwrap();

    let panic_completed = Arc::new(AtomicBool::new(true));
    let panic_comp_req = Arc::new(AtomicBool::new(true));
    let p_done = Arc::clone(&panic_completed);
    let p_req = Arc::clone(&panic_comp_req);
    let _obs = bus
        .subscribe_checked_fn(Qa5Pb04Contract::saga_type(), move |ev| {
            if matches!(ev, SagaChoreographyEvent::SagaCompleted { .. })
                && p_done.swap(false, Ordering::SeqCst)
            {
                panic!("observer panic on SagaCompleted");
            }
            if matches!(ev, SagaChoreographyEvent::CompensationRequested { .. })
                && p_req.swap(false, Ordering::SeqCst)
            {
                panic!("observer panic on CompensationRequested");
            }
            true
        })
        .unwrap();

    // Saga 1 triggers observer panic during SagaCompleted fanout.
    let c1 = SagaContext::try_new_root(SagaId::new(401), Qa5Pb04Contract::saga_type(), "step_a")
        .unwrap();
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: c1.clone(),
        payload: vec![],
    })
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::step_completed(
        c1.next_step_unchecked("step_a"),
        vec![],
        vec![],
        false,
    ))
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::step_completed(
        c1.next_step_unchecked("step_b"),
        vec![],
        vec![],
        false,
    ))
    .unwrap();
    assert!(wait_until(Duration::from_secs(3), || {
        !panic_completed.load(Ordering::SeqCst)
    }));

    // Saga 2 triggers observer panic during CompensationRequested fanout.
    let c2 = SagaContext::try_new_root(SagaId::new(402), Qa5Pb04Contract::saga_type(), "step_a")
        .unwrap();
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: c2.clone(),
        payload: vec![],
    })
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::step_completed(
        c2.next_step_unchecked("step_a"),
        vec![],
        vec![],
        true,
    ))
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::StepFailed {
        context: c2.next_step_unchecked("step_b"),
        participant_id: "p-b".into(),
        error_code: None,
        error: "rollback".into(),
        requires_compensation: false,
    })
    .unwrap();
    assert!(
        wait_until(Duration::from_secs(3), || {
            !panic_comp_req.load(Ordering::SeqCst)
        }),
        "expected observer panic on CompensationRequested; journal rows: {:?}",
        journal
            .read_run_for_type_bounded(
                c2.saga_type(),
                c2.saga_id(),
                c2.saga_started_at_millis(),
                16,
            )
            .unwrap()
    );
    // Because the observer panicked during CompensationRequested fanout, Saga 2 is
    // fenced safely while TerminalResolverActor stays alive.
    assert!(wait_until(Duration::from_secs(3), || {
        journal
            .read_run_for_type_bounded(
                c2.saga_type(),
                c2.saga_id(),
                c2.saga_started_at_millis(),
                16,
            )
            .unwrap()
            .iter()
            .any(|e| {
                matches!(
                    e.event,
                    SagaChoreographyEvent::SagaQuarantined { .. }
                        | SagaChoreographyEvent::SagaFailed { .. }
                )
            })
    }));

    // Saga 3 must prove TerminalResolverActor survived both panics and resolves cleanly!
    let c3 = SagaContext::try_new_root(SagaId::new(403), Qa5Pb04Contract::saga_type(), "step_a")
        .unwrap();
    let w3 = spawn_terminal_waiter(&bus, &c3);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: c3.clone(),
        payload: vec![],
    })
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::step_completed(
        c3.next_step_unchecked("step_a"),
        vec![],
        vec![],
        false,
    ))
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::step_completed(
        c3.next_step_unchecked("step_b"),
        vec![],
        vec![],
        false,
    ))
    .unwrap();
    let r3 = w3
        .recv_timeout(Duration::from_secs(3))
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(r3.outcome, SagaTerminalOutcome::Completed { .. }));
}

// ============================================================================
// 5. QA5 PB-05: concurrent detach & reattach blocks stale start split-brain
// ============================================================================

define_saga_workflow_contract! {
    struct Qa5Pb05Contract {
        saga_type: "qa5_pb05",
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
fn qa5_pb05_concurrent_detach_and_reattach_blocks_stale_start_split_brain() {
    let dir = tempdir().unwrap();
    let journal = Arc::new(
        LmdbTerminalResolverJournal::open(dir.path(), Qa5Pb05Contract::saga_type()).unwrap(),
    );
    let bus = Arc::new(SagaChoreographyBus::new());
    bus.workflow::<Qa5Pb05Contract>()
        .unwrap()
        .attach_durable_resolver("qa5-pb05-res", Arc::clone(&journal))
        .unwrap()
        .activate()
        .unwrap();
    let _step = bus
        .subscribe_workflow_step_fn(Qa5Pb05Contract::saga_type(), "step_a", |_| true)
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();
    for worker in 0..3u64 {
        let b = Arc::clone(&bus);
        let stop_flag = Arc::clone(&stop);
        handles.push(std::thread::spawn(move || {
            let mut seq = 0u64;
            let mut admitted = Vec::new();
            while !stop_flag.load(Ordering::Relaxed) {
                seq += 1;
                let id = 5000 + worker * 1000 + seq;
                let ctx = SagaContext::try_new_root(
                    SagaId::new(id),
                    Qa5Pb05Contract::saga_type(),
                    "step_a",
                )
                .unwrap();
                match b.publish_strict(SagaChoreographyEvent::SagaStarted {
                    context: ctx.clone(),
                    payload: vec![],
                }) {
                    Ok(_) => admitted.push(ctx),
                    Err(
                        SagaBusPublishError::AdmissionRejected { .. }
                        | SagaBusPublishError::PartialDelivery { .. },
                    ) => {}
                    Err(other) => panic!("unexpected error during detach/reattach: {other:?}"),
                }
            }
            admitted
        }));
    }

    for _ in 0..12 {
        let _ = bus.detach_terminal_resolver(Qa5Pb05Contract::saga_type());
        // Starts while detached must fail closed with AdmissionRejected.
        let detached_ctx =
            SagaContext::try_new_root(SagaId::new(99_999), Qa5Pb05Contract::saga_type(), "step_a")
                .unwrap();
        let err = bus
            .publish_strict(SagaChoreographyEvent::SagaStarted {
                context: detached_ctx,
                payload: vec![],
            })
            .expect_err("start while detached must fail closed");
        assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));

        let _ = bus.attach_durable_terminal_resolver_for_contract::<Qa5Pb05Contract, _>(
            "qa5-pb05-res",
            Arc::clone(&journal),
        );
        let _ = bus.activate_terminal_resolver_recovery_for_contract::<Qa5Pb05Contract>();
        std::thread::sleep(Duration::from_millis(5));
    }

    stop.store(true, Ordering::Relaxed);
    let mut all_admitted = Vec::new();
    for h in handles {
        all_admitted.extend(h.join().unwrap());
    }

    // Check every admitted run has at most one SagaStarted row in the journal (no split-brain duplicates).
    for ctx in &all_admitted {
        let rows = journal
            .read_run_for_type_bounded(
                ctx.saga_type(),
                ctx.saga_id(),
                ctx.saga_started_at_millis(),
                32,
            )
            .unwrap();
        let starts = rows
            .iter()
            .filter(|e| matches!(e.event, SagaChoreographyEvent::SagaStarted { .. }))
            .count();
        assert!(starts <= 1, "split-brain duplicate SagaStarted for {ctx:?}");
    }

    // Ensure a single active resolver cleanly handles a fresh saga post-race.
    let final_ctx =
        SagaContext::try_new_root(SagaId::new(59_001), Qa5Pb05Contract::saga_type(), "step_a")
            .unwrap();
    let w = spawn_terminal_waiter(&bus, &final_ctx);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: final_ctx.clone(),
        payload: vec![],
    })
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::step_completed(
        final_ctx.next_step_unchecked("step_a"),
        vec![],
        vec![],
        false,
    ))
    .unwrap();
    let r = w
        .recv_timeout(Duration::from_secs(3))
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(r.outcome, SagaTerminalOutcome::Completed { .. }));
}

// ============================================================================
// 6. QA5 PB-06: ActivateRecovery suppresses held Completed when also quarantined
// ============================================================================

define_saga_workflow_contract! {
    struct Qa5Pb06Contract {
        saga_type: "qa5_pb06",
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
fn qa5_pb06_activate_recovery_suppresses_held_completed_when_run_also_quarantines() {
    let dir = tempdir().unwrap();
    let journal = Arc::new(
        LmdbTerminalResolverJournal::open(dir.path(), Qa5Pb06Contract::saga_type()).unwrap(),
    );
    let ctx = SagaContext::try_new_root(SagaId::new(6001), Qa5Pb06Contract::saga_type(), "step_a")
        .unwrap();
    journal
        .append(SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: b"go".to_vec(),
        })
        .unwrap();

    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<Qa5Pb06Contract>()
        .unwrap();
    let _step = bus
        .subscribe_workflow_step_fn(Qa5Pb06Contract::saga_type(), "step_a", |_| true)
        .unwrap();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let obs_cb = Arc::clone(&observed);
    let _obs = bus
        .subscribe_checked_fn(Qa5Pb06Contract::saga_type(), move |ev| {
            obs_cb.lock().unwrap().push(ev.clone());
            true
        })
        .unwrap();

    // Attach WITHOUT activating recovery so computed outputs stay in `held_events`.
    bus.attach_durable_terminal_resolver_for_contract::<Qa5Pb06Contract, _>(
        "qa5-pb06-res",
        Arc::clone(&journal),
    )
    .unwrap();
    let waiter = spawn_terminal_waiter(&bus, &ctx);

    // 1. Complete step_a -> resolver holds SagaCompleted in `held_events`.
    bus.publish_strict(SagaChoreographyEvent::step_completed(
        ctx.next_step_unchecked("step_a"),
        b"done".to_vec(),
        b"go".to_vec(),
        false,
    ))
    .unwrap();
    // 2. Late CompensationFailed escalates the run to SagaQuarantined pre-activation.
    bus.publish_strict(SagaChoreographyEvent::CompensationFailed {
        context: ctx.next_step_unchecked("step_a"),
        participant_id: "p-a".into(),
        error: "late undo failure".into(),
        is_ambiguous: false,
    })
    .unwrap();
    std::thread::sleep(Duration::from_millis(50));

    // 3. Activate recovery: SagaCompleted MUST be suppressed; ONLY SagaQuarantined persists & delivers.
    bus.activate_terminal_resolver_recovery_for_contract::<Qa5Pb06Contract>()
        .unwrap();
    let reply = waiter
        .recv_timeout(Duration::from_secs(3))
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        matches!(reply.outcome, SagaTerminalOutcome::Quarantined { .. }),
        "waiter must receive Quarantined, got {:?}",
        reply.outcome
    );

    let rows = journal
        .read_run_for_type_bounded(
            ctx.saga_type(),
            ctx.saga_id(),
            ctx.saga_started_at_millis(),
            32,
        )
        .unwrap();
    assert!(
        !rows
            .iter()
            .any(|e| matches!(e.event, SagaChoreographyEvent::SagaCompleted { .. })),
        "SagaCompleted must NEVER be persisted when run also quarantined before activation: {rows:?}"
    );
    assert!(
        rows.iter()
            .any(|e| matches!(e.event, SagaChoreographyEvent::SagaQuarantined { .. })),
        "SagaQuarantined must be persisted: {rows:?}"
    );
    let obs = observed.lock().unwrap();
    assert!(
        !obs.iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaCompleted { .. })),
        "SagaCompleted must NEVER be delivered to observers"
    );
}

// ============================================================================
// 7. QA5 PB-07: post-terminal escalation parity between admission & resolver
// ============================================================================

define_saga_workflow_contract! {
    struct Qa5Pb07Contract {
        saga_type: "qa5_pb07",
        first_step: step_a,
        failure_authority: any,
        success_criteria: all_of [step_a, step_b],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            step_a => { participant: "p-a", depends_on: on_start },
            step_b => { participant: "p-b", depends_on: after [step_a] }
        }
    }
}

#[test]
fn qa5_pb07_post_terminal_escalation_parity_between_admission_and_resolver() {
    let dir = tempdir().unwrap();
    let journal = Arc::new(
        LmdbTerminalResolverJournal::open(dir.path(), Qa5Pb07Contract::saga_type()).unwrap(),
    );
    let bus = SagaChoreographyBus::new();
    bus.workflow::<Qa5Pb07Contract>()
        .unwrap()
        .attach_durable_resolver("qa5-pb07-res", Arc::clone(&journal))
        .unwrap()
        .activate()
        .unwrap();
    for step in Qa5Pb07Contract::steps() {
        bus.subscribe_workflow_step_fn(Qa5Pb07Contract::saga_type(), step.step_name, |_| true)
            .unwrap();
    }

    // (a) After SagaFailed with step_a already compensated, replaying StepFailed or StepCompleted
    // with a new trace_id for step_a is dropped without quarantining.
    let failed_ctx =
        SagaContext::try_new_root(SagaId::new(7001), Qa5Pb07Contract::saga_type(), "step_a")
            .unwrap();
    let wf = spawn_terminal_waiter(&bus, &failed_ctx);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: failed_ctx.clone(),
        payload: vec![1],
    })
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::step_completed(
        failed_ctx.next_step_unchecked("step_a"),
        vec![],
        vec![1],
        true,
    ))
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::StepFailed {
        context: failed_ctx.next_step_unchecked("step_b"),
        participant_id: "p-b".into(),
        error_code: None,
        error: "b failed".into(),
        requires_compensation: false,
    })
    .unwrap();
    assert!(wait_until(Duration::from_secs(3), || {
        journal
            .read_run_for_type_bounded(
                failed_ctx.saga_type(),
                failed_ctx.saga_id(),
                failed_ctx.saga_started_at_millis(),
                32,
            )
            .unwrap()
            .iter()
            .any(|e| matches!(e.event, SagaChoreographyEvent::CompensationRequested { .. }))
    }));
    bus.publish_strict(SagaChoreographyEvent::CompensationCompleted {
        context: failed_ctx.next_step_unchecked("step_a"),
    })
    .unwrap();
    assert!(matches!(
        wf.recv_timeout(Duration::from_secs(3))
            .unwrap()
            .unwrap()
            .unwrap()
            .outcome,
        SagaTerminalOutcome::Failed { .. }
    ));

    // Replay duplicate StepFailed(requires_compensation: true) & StepCompleted with new trace_ids for already-compensated step_a.
    let _ = bus.publish_strict(SagaChoreographyEvent::StepFailed {
        context: failed_ctx.next_step_unchecked("step_a").with_trace_id(901),
        participant_id: "p-a".into(),
        error_code: None,
        error: "dup".into(),
        requires_compensation: true,
    });
    let _ = bus.publish_strict(SagaChoreographyEvent::step_completed(
        failed_ctx.next_step_unchecked("step_a").with_trace_id(902),
        vec![],
        vec![1],
        true,
    ));
    std::thread::sleep(Duration::from_millis(50));
    let failed_rows = journal
        .read_run_for_type_bounded(
            failed_ctx.saga_type(),
            failed_ctx.saga_id(),
            failed_ctx.saga_started_at_millis(),
            32,
        )
        .unwrap();
    assert!(
        !failed_rows
            .iter()
            .any(|e| matches!(e.event, SagaChoreographyEvent::SagaQuarantined { .. })),
        "replaying already-compensated step_a after SagaFailed must NOT quarantine: {failed_rows:?}"
    );

    // (b) After SagaCompleted, late CompensationFailed escalates to SagaQuarantined on both bus & resolver.
    let comp_ctx =
        SagaContext::try_new_root(SagaId::new(7002), Qa5Pb07Contract::saga_type(), "step_a")
            .unwrap();
    let wc = spawn_terminal_waiter(&bus, &comp_ctx);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: comp_ctx.clone(),
        payload: vec![2],
    })
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::step_completed(
        comp_ctx.next_step_unchecked("step_a"),
        vec![],
        vec![2],
        false,
    ))
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::step_completed(
        comp_ctx.next_step_unchecked("step_b"),
        vec![],
        vec![2],
        false,
    ))
    .unwrap();
    assert!(matches!(
        wc.recv_timeout(Duration::from_secs(3))
            .unwrap()
            .unwrap()
            .unwrap()
            .outcome,
        SagaTerminalOutcome::Completed { .. }
    ));

    let _ = bus.publish_strict(SagaChoreographyEvent::CompensationFailed {
        context: comp_ctx.next_step_unchecked("step_a"),
        participant_id: "p-a".into(),
        error: "late undo failed".into(),
        is_ambiguous: false,
    });
    assert!(
        wait_until(Duration::from_secs(3), || {
            journal
                .read_run_for_type_bounded(
                    comp_ctx.saga_type(),
                    comp_ctx.saga_id(),
                    comp_ctx.saga_started_at_millis(),
                    32,
                )
                .unwrap()
                .iter()
                .any(|e| matches!(e.event, SagaChoreographyEvent::SagaQuarantined { .. }))
        }),
        "late CompensationFailed after SagaCompleted must escalate to SagaQuarantined"
    );

    // Also verify parity directly on pure TerminalResolver for uncompensated late StepFailed after SagaCompleted.
    let mut resolver = TerminalResolver::try_new(Qa5Pb07Contract::terminal_policy()).unwrap();
    let pure_ctx =
        SagaContext::try_new_root(SagaId::new(7003), Qa5Pb07Contract::saga_type(), "step_a")
            .unwrap();
    let _ = resolver.ingest(&SagaChoreographyEvent::SagaStarted {
        context: pure_ctx.clone(),
        payload: vec![],
    });
    let _ = resolver.ingest(&SagaChoreographyEvent::step_completed(
        pure_ctx.next_step_unchecked("step_a"),
        vec![],
        vec![],
        false,
    ));
    let done = resolver.ingest(&SagaChoreographyEvent::step_completed(
        pure_ctx.next_step_unchecked("step_b"),
        vec![],
        vec![],
        false,
    ));
    assert!(
        done.iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaCompleted { .. }))
    );
    let escalated = resolver.ingest(&SagaChoreographyEvent::StepFailed {
        context: pure_ctx.next_step_unchecked("step_b"),
        participant_id: "p-b".into(),
        error_code: None,
        error: "late uncompensated failure".into(),
        requires_compensation: true,
    });
    assert!(
        escalated
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
        "late uncompensated StepFailed after SagaCompleted must quarantine: {escalated:?}"
    );
}

// ============================================================================
// 8. QA5 PB-08: non-owner events rejected & SagaTellEnvelope enforced
// ============================================================================

define_saga_workflow_contract! {
    struct Qa5Pb08Contract {
        saga_type: "qa5_pb08",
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

struct TellEnvelopeActor {
    saga: SagaParticipantSupport<InMemoryParticipantStore>,
    saw_env_context: Arc<AtomicBool>,
}

enum TellEnvelopeMsg {
    Saga(Box<SagaChoreographyEvent>),
}

impl HasSagaParticipantSupport for TellEnvelopeActor {
    type Store = InMemoryParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for TellEnvelopeActor {
    fn step_name(&self) -> &str {
        "step_a"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["qa5_pb08"]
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

impl AllowsSagaTellIngress for TellEnvelopeActor {}

impl local_sync::SyncActor for TellEnvelopeActor {
    type Contract = icanact_core::local_sync::contract::TellOnly;
    type Tell = TellEnvelopeMsg;
    type Ask = ();
    type Reply = ();
    type Channel = ();
    type PubSub = ();
    type Broadcast = ();

    fn handle_tell(&mut self, msg: Self::Tell) {
        let TellEnvelopeMsg::Saga(ev) = msg;
        self.saw_env_context.store(true, Ordering::SeqCst);
        SagaIngress::sync_participant(self, *ev).apply();
    }
}

#[test]
fn qa5_pb08_non_owner_events_rejected_and_tell_envelope_enforced() {
    let dir = tempdir().unwrap();
    let journal = Arc::new(
        LmdbTerminalResolverJournal::open(dir.path(), Qa5Pb08Contract::saga_type()).unwrap(),
    );
    let saw_env_context = Arc::new(AtomicBool::new(false));
    let bus = SagaChoreographyBus::new();
    let setup = bus
        .workflow::<Qa5Pb08Contract>()
        .unwrap()
        .attach_durable_resolver("qa5-pb08-res", Arc::clone(&journal))
        .unwrap();
    let ((_ref_a, handle_a), _subs) = setup
        .spawn_sync(TellEnvelopeActor {
            saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
            saw_env_context: Arc::clone(&saw_env_context),
        })
        .tell(|env: SagaTellEnvelope| {
            assert_eq!(env.context().saga_type(), Qa5Pb08Contract::saga_type());
            TellEnvelopeMsg::Saga(Box::new(env.event().clone()))
        })
        .bind_participant()
        .unwrap()
        .into_parts();
    setup.activate().unwrap();

    let ctx = SagaContext::try_new_root(SagaId::new(8001), Qa5Pb08Contract::saga_type(), "step_a")
        .unwrap();

    // 1. External CompensationRequested on activated resolver must be rejected.
    let err = bus
        .publish_strict(SagaChoreographyEvent::CompensationRequested {
            context: ctx.next_step_unchecked("step_a"),
            failed_step: "step_a".into(),
            reason: "not from resolver".into(),
            failure: sample_failure("step_a", "p-a", "not from resolver"),
            steps_to_compensate: vec!["step_a".into()],
        })
        .expect_err("external CompensationRequested must be rejected");
    assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));

    // 2. External event with step_name == TERMINAL_RESOLVER_STEP must be rejected.
    let err = bus
        .publish_strict(SagaChoreographyEvent::StepFailed {
            context: ctx.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            participant_id: "p-a".into(),
            error_code: None,
            error: "reserved step name".into(),
            requires_compensation: false,
        })
        .expect_err("step_name == terminal_resolver must be rejected");
    assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));

    // 3. External event with participant_id == TERMINAL_RESOLVER_STEP must be rejected.
    let err = bus
        .publish_strict(SagaChoreographyEvent::StepFailed {
            context: ctx.next_step_unchecked("step_a"),
            participant_id: TERMINAL_RESOLVER_STEP.into(),
            error_code: None,
            error: "reserved participant id".into(),
            requires_compensation: false,
        })
        .expect_err("participant_id == terminal_resolver must be rejected");
    assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));

    // 4. Legitimate saga executes end-to-end through the SagaTellEnvelope binding.
    let w = spawn_terminal_waiter(&bus, &ctx);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: ctx,
        payload: b"go".to_vec(),
    })
    .unwrap();
    let reply = w
        .recv_timeout(Duration::from_secs(3))
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        reply.outcome,
        SagaTerminalOutcome::Completed { .. }
    ));
    assert!(saw_env_context.load(Ordering::SeqCst));

    handle_a.shutdown();
}

// ============================================================================
// 9. QA5 PB-09 / PB-10: accepted-comp timeout restart loop & volatile quarantine retention
// ============================================================================

define_saga_workflow_contract! {
    struct Qa5Pb09Contract {
        saga_type: "qa5_pb09",
        first_step: pb09_step,
        failure_authority: any,
        success_criteria: all_of [pb09_step],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            pb09_step => { participant: "p-9", depends_on: on_start }
        }
    }
}

struct FlakyQuarantineStore {
    inner: InMemoryParticipantStore,
    fail_quarantine_writes: Arc<AtomicBool>,
}

impl ParticipantStore for FlakyQuarantineStore {
    fn max_run_start_millis(&self) -> Result<u64, JournalError> {
        self.inner.max_run_start_millis()
    }
    fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
        self.inner.list_sagas()
    }
    fn admit_and_record_intent(
        &self,
        context: &SagaContext,
        dedupe_key: &str,
        triggering_event: &str,
    ) -> Result<StoreAdmission, JournalError> {
        self.inner
            .admit_and_record_intent(context, dedupe_key, triggering_event)
    }
    fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
        self.inner.unresolved_saga_ids()
    }
    fn compact_terminal_detail(&self, batch_limit: usize) -> Result<usize, JournalError> {
        self.inner.compact_terminal_detail(batch_limit)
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
        if self.fail_quarantine_writes.load(Ordering::SeqCst)
            && matches!(event, ParticipantEvent::Quarantined { .. })
        {
            return Err(JournalError::Storage(
                "simulated quarantine write error".into(),
            ));
        }
        self.inner.append_for_run(context, event)
    }
    fn append_batch_for_run(
        &self,
        context: &SagaContext,
        events: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, JournalError> {
        if self.fail_quarantine_writes.load(Ordering::SeqCst)
            && events
                .iter()
                .any(|e| matches!(e, ParticipantEvent::Quarantined { .. }))
        {
            return Err(JournalError::Storage(
                "simulated quarantine batch error".into(),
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
        if self.fail_quarantine_writes.load(Ordering::SeqCst)
            && events
                .iter()
                .any(|e| matches!(e, ParticipantEvent::Quarantined { .. }))
        {
            return Err(JournalError::Storage(
                "simulated quarantine cas error".into(),
            ));
        }
        self.inner
            .append_batch_for_run_if_unchanged(context, expected_last_seq, events)
    }
    fn read_for_saga_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Result<Vec<JournalEntry>, JournalError> {
        self.inner.read_for_saga_type(saga_type, saga_id)
    }
    fn prune_for_saga_type(&self, saga_type: &str, saga_id: SagaId) -> Result<(), JournalError> {
        self.inner.prune_for_saga_type(saga_type, saga_id)
    }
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
}

struct FlakyPanicActor {
    saga: SagaParticipantSupport<Arc<FlakyQuarantineStore>>,
    runs: usize,
}

impl HasSagaParticipantSupport for FlakyPanicActor {
    type Store = Arc<FlakyQuarantineStore>;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for FlakyPanicActor {
    fn step_name(&self) -> &str {
        "pb09_step"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["qa5_pb09"]
    }
    fn execute_step(&mut self, _ctx: &SagaContext, _input: &[u8]) -> Result<StepOutput, StepError> {
        self.runs += 1;
        if self.runs == 1 {
            panic!("boom triggering unpersisted volatile quarantine");
        }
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

#[test]
fn qa5_pb09_pb10_recovery_publish_atomicity_restart2_comp_timeout_and_volatile_quarantine_retention()
 {
    // Part A: Accepted-compensation timeout recovery across Restart 1 -> Restart 2 -> Restart 3.
    let store = Arc::new(InMemoryParticipantStore::new());
    let ctx =
        SagaContext::try_new_root(SagaId::new(9001), Qa5Pb09Contract::saga_type(), "pb09_step")
            .unwrap();
    let past = SagaContext::now_millis().saturating_sub(10_000);
    store
        .append_batch_for_run(
            &ctx,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: ctx.saga_type().into(),
                    saga_started_at_millis: ctx.saga_started_at_millis(),
                    recorded_at_millis: past,
                },
                ParticipantEvent::StepExecutionCompleted {
                    output: vec![],
                    compensation_data: vec![1],
                    completed_at_millis: past + 1,
                },
                ParticipantEvent::CompensationRequestRecorded {
                    context: ctx.next_step_unchecked("terminal_resolver"),
                    failed_step: "other".into(),
                    reason: "rollback".into(),
                    failure: sample_failure("other", "other-p", "rollback"),
                    steps_to_compensate: vec!["pb09_step".into()],
                    requested_at_millis: past + 2,
                },
                ParticipantEvent::AcceptedCompensationRecorded {
                    context: ctx.clone(),
                    participant_id: "p-9".into(),
                    execution_id: StepExecutionId::new("comp-exec-9001"),
                    saga_input: vec![],
                    compensation_data: vec![1],
                    idle_timeout_millis: 100,
                    hard_timeout_millis: 100,
                    accepted_at_millis: past + 3,
                    deadline_at_millis: past + 100,
                    hard_deadline_at_millis: past + 100,
                },
            ],
        )
        .unwrap();

    // Restart 1: persists Quarantined and emits [CompensationRequested, CompensationAccepted, SagaQuarantined].
    let mut r1 = SagaParticipantSupport::new(Arc::clone(&store));
    let ev1 = recover_participants_startup(&mut r1, &[("pb09_step", "qa5_pb09")]).unwrap();
    assert!(
        ev1.iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. }))
    );
    assert!(
        !ev1.iter()
            .any(|e| matches!(e, SagaChoreographyEvent::CompensationFailed { .. }))
    );

    // Restart 2 (before delivery key is marked): replays SagaQuarantined, does NOT loop CompensationFailed.
    let mut r2 = SagaParticipantSupport::new(Arc::clone(&store));
    let ev2 = recover_participants_startup(&mut r2, &[("pb09_step", "qa5_pb09")]).unwrap();
    assert!(
        ev2.iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. }))
    );
    assert!(
        !ev2.iter()
            .any(|e| matches!(e, SagaChoreographyEvent::CompensationFailed { .. })),
        "Restart 2 must NOT loop CompensationFailed: {ev2:?}"
    );

    // Publish via bus on Restart 2 during pre-activation recovery on a durable resolver,
    // then activate. Collection still exposes the unresolved local quarantine.
    let bus = SagaChoreographyBus::new();
    let rj = Arc::new(InMemoryTerminalResolverJournal::default());
    rj.append(SagaChoreographyEvent::SagaStarted {
        context: ctx.clone(),
        payload: vec![],
    })
    .unwrap();
    let setup = bus
        .workflow::<Qa5Pb09Contract>()
        .unwrap()
        .attach_durable_resolver("qa5-pb09-res", Arc::clone(&rj))
        .unwrap();
    let _step = bus
        .subscribe_workflow_step_fn(Qa5Pb09Contract::saga_type(), "pb09_step", |_| true)
        .unwrap();
    r2.attach_bus(bus.clone()).unwrap();
    let _ = setup
        .recover_and_publish_participant(&mut r2, &[("pb09_step", "qa5_pb09")])
        .unwrap();
    setup.activate().unwrap();

    let mut r3 = SagaParticipantSupport::new(store);
    let ev3 = recover_participants_startup(&mut r3, &[("pb09_step", "qa5_pb09")]).unwrap();
    assert!(matches!(
        ev3.last(),
        Some(SagaChoreographyEvent::SagaQuarantined { .. })
    ));
    assert_eq!(
        bus.read_durable_run_events(&ctx)
            .unwrap()
            .iter()
            .filter(|row| matches!(row.event, SagaChoreographyEvent::SagaQuarantined { .. }))
            .count(),
        1
    );

    // A proven quarantine suppresses its entire recovery bundle. Repeating
    // the request and acceptance would grow the journal on every restart.
    let before = rj.read_all().unwrap().len();
    let released = bus.release_waiter();
    drop(r2);
    drop(bus);
    assert!(released.wait_timeout(Duration::from_secs(3)));
    let reopened = SagaChoreographyBus::new();
    let setup = reopened
        .workflow::<Qa5Pb09Contract>()
        .unwrap()
        .attach_durable_resolver("qa5-pb09-res", Arc::clone(&rj))
        .unwrap();
    reopened
        .subscribe_workflow_step_fn(Qa5Pb09Contract::saga_type(), "pb09_step", |_| true)
        .unwrap();
    let replayed = icanact_saga_choreography::durability::publish_recovered_participant_events(
        &mut r3, &reopened, ev3,
    )
    .unwrap();
    setup.activate().unwrap();
    assert_eq!(replayed, 0);
    assert_eq!(rj.read_all().unwrap().len(), before);

    // Part B: Unpersisted volatile quarantine during store failure blocks newer (saga_id, t2 > t1) even after store recovers.
    let fail_q = Arc::new(AtomicBool::new(true));
    let flaky = Arc::new(FlakyQuarantineStore {
        inner: InMemoryParticipantStore::new(),
        fail_quarantine_writes: Arc::clone(&fail_q),
    });
    let mut actor = FlakyPanicActor {
        saga: SagaParticipantSupport::new(flaky),
        runs: 0,
    };
    let t1_ctx =
        SagaContext::try_new_root(SagaId::new(9002), Qa5Pb09Contract::saga_type(), "pb09_step")
            .unwrap();
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        SagaIngress::sync_participant(
            &mut actor,
            SagaChoreographyEvent::SagaStarted {
                context: t1_ctx.clone(),
                payload: vec![1],
            },
        )
        .detached()
        .apply();
    }));
    assert!(caught.is_err(), "panic must re-unwind");
    assert!(matches!(
        actor
            .saga
            .saga_state_for_type(Qa5Pb09Contract::saga_type(), t1_ctx.saga_id()),
        Some(SagaStateEntry::Quarantined(_))
    ));

    // Recover store writes and attempt successor run (saga_id, t2 > t1) on the SAME actor support.
    fail_q.store(false, Ordering::SeqCst);
    let t2_ctx =
        SagaContext::try_new_root(SagaId::new(9002), Qa5Pb09Contract::saga_type(), "pb09_step")
            .unwrap();
    assert!(t2_ctx.saga_started_at_millis() > t1_ctx.saga_started_at_millis());
    SagaIngress::sync_participant(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: t2_ctx,
            payload: vec![2],
        },
    )
    .detached()
    .apply();
    assert_eq!(
        actor.runs, 1,
        "retained volatile quarantine must block successor run (saga_id, t2 > t1) even after store recovery"
    );
}

// ============================================================================
// 10. QA5 PB-11 / PB-12: WorkflowSetup, DuplicateParticipantNamespace,
//     evict_reconciled_quarantine, and bounded read_durable_run_events
// ============================================================================

define_saga_workflow_contract! {
    struct Qa5Pb11Contract {
        saga_type: "qa5_pb11",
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

struct LeaseActor {
    saga: SagaParticipantSupport<LmdbParticipantStore>,
}

impl HasSagaParticipantSupport for LeaseActor {
    type Store = LmdbParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for LeaseActor {
    fn step_name(&self) -> &str {
        "step_a"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["qa5_pb11"]
    }
    fn execute_step(&mut self, _ctx: &SagaContext, _input: &[u8]) -> Result<StepOutput, StepError> {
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

impl AllowsSagaTellIngress for LeaseActor {}

impl local_sync::SyncActor for LeaseActor {
    type Contract = icanact_core::local_sync::contract::TellOnly;
    type Tell = SagaChoreographyEvent;
    type Ask = ();
    type Reply = ();
    type Channel = ();
    type PubSub = ();
    type Broadcast = ();

    fn handle_tell(&mut self, ev: Self::Tell) {
        SagaIngress::sync_participant(self, ev).apply();
    }
}

#[test]
fn qa5_pb11_pb12_api_workflow_setup_quarantine_eviction_and_bounded_run_query() {
    let dir = tempdir().unwrap();
    let journal = Arc::new(
        LmdbTerminalResolverJournal::open(dir.path(), Qa5Pb11Contract::saga_type()).unwrap(),
    );
    let bus = SagaChoreographyBus::with_config(SagaBusConfig::default().with_admission_capacity(2));
    let setup = bus
        .workflow::<Qa5Pb11Contract>()
        .unwrap()
        .attach_durable_resolver("qa5-pb11-res", Arc::clone(&journal))
        .unwrap();

    let store1 = LmdbParticipantStore::open(dir.path(), "qa5-dup-key").unwrap();
    let store2 = LmdbParticipantStore::open(dir.path(), "qa5-dup-key").unwrap();
    let ((_ref1, handle1), _subs1) = setup
        .spawn_sync(LeaseActor {
            saga: SagaParticipantSupport::new(store1),
        })
        .tell(|env| env.event().clone())
        .bind_participant()
        .unwrap()
        .into_parts();

    // Second live actor on the exact same durable participant_key must fail closed with DuplicateParticipantNamespace!
    let mut dup_actor = LeaseActor {
        saga: SagaParticipantSupport::new(store2),
    };
    let dup_err = dup_actor.attach_saga_bus(bus.clone()).unwrap_err();
    assert!(
        matches!(dup_err, SagaBindError::DuplicateParticipantNamespace { .. }),
        "expected DuplicateParticipantNamespace, got {dup_err:?}"
    );
    drop(dup_actor);

    setup.activate().unwrap();

    // Saturate max_ids=2 with 2 quarantined runs, then evict them via bus.evict_reconciled_quarantine(&ctx).
    let mut quarantined = Vec::new();
    for id in [11_001u64, 11_002u64] {
        let ctx =
            SagaContext::try_new_root(SagaId::new(id), Qa5Pb11Contract::saga_type(), "step_a")
                .unwrap();
        bus.publish_strict(SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: vec![],
        })
        .unwrap();
        // Wait for the live participant to finish before introducing late undo evidence.
        assert!(wait_until(Duration::from_secs(3), || {
            matches!(
                bus.take_terminal_outcome_for_run(&ctx),
                Some(SagaTerminalOutcome::Completed { .. })
            )
        }));
        let w = spawn_terminal_waiter(&bus, &ctx);
        bus.publish_strict(SagaChoreographyEvent::CompensationFailed {
            context: ctx.next_step_unchecked("step_a"),
            participant_id: "p-a".into(),
            error: "quarantine".into(),
            is_ambiguous: false,
        })
        .unwrap();
        assert!(matches!(
            w.recv_timeout(Duration::from_secs(3))
                .unwrap()
                .unwrap()
                .unwrap()
                .outcome,
            SagaTerminalOutcome::Quarantined { .. }
        ));
        quarantined.push(ctx);
    }

    for ctx in &quarantined {
        assert!(bus.evict_reconciled_quarantine(ctx).unwrap());
        assert!(!bus.evict_reconciled_quarantine(ctx).unwrap());
    }

    // Fresh run succeeds cleanly after quarantine eviction freed max_ids capacity.
    let fresh =
        SagaContext::try_new_root(SagaId::new(11_003), Qa5Pb11Contract::saga_type(), "step_a")
            .unwrap();
    let wf = spawn_terminal_waiter(&bus, &fresh);
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: fresh.clone(),
        payload: vec![],
    })
    .unwrap();
    assert!(matches!(
        wf.recv_timeout(Duration::from_secs(3))
            .unwrap()
            .unwrap()
            .unwrap()
            .outcome,
        SagaTerminalOutcome::Completed { .. }
    ));

    // Sibling generations on the same (saga_type, saga_id) collectively exceeding max_saga_lookup_rows
    // must still allow exact-run query via read_durable_run_events(&ctx)!
    let shared_id = SagaId::new(11_999);
    let mut target_ctx = None;
    for gen_idx in 0..80u64 {
        let ctx = SagaContext::from_parts_unchecked(
            shared_id,
            Qa5Pb11Contract::saga_type(),
            "step_a",
            shared_id.get(),
            gen_idx,
            gen_idx,
            0,
            0,
            [0; 32],
            1_000_000 + gen_idx,
            1_000_000 + gen_idx,
        );
        journal
            .append(SagaChoreographyEvent::SagaStarted {
                context: ctx.clone(),
                payload: vec![gen_idx as u8],
            })
            .unwrap();
        journal
            .append(SagaChoreographyEvent::SagaCompleted {
                context: ctx.clone(),
            })
            .unwrap();
        if gen_idx == 42 {
            target_ctx = Some(ctx);
        }
    }
    let target_ctx = target_ctx.unwrap();
    let rows = bus.read_durable_run_events(&target_ctx).unwrap();
    assert_eq!(rows.len(), 2);
    assert!(matches!(
        rows[0].event,
        SagaChoreographyEvent::SagaStarted { .. }
    ));
    assert!(matches!(
        rows[1].event,
        SagaChoreographyEvent::SagaCompleted { .. }
    ));

    // Verify typed SagaBusQueryError variants.
    let invalid_ctx = SagaContext::from_parts_unchecked(
        SagaId::new(1),
        "",
        "step_a",
        1,
        1,
        1,
        0,
        0,
        [0; 32],
        1,
        1,
    );
    assert!(matches!(
        bus.read_durable_run_events(&invalid_ctx),
        Err(SagaBusQueryError::InvalidContext { .. })
    ));
    let unattached_ctx = SagaContext::try_new_root(SagaId::new(1), "qa5_unattached", "s").unwrap();
    assert!(matches!(
        bus.read_durable_run_events(&unattached_ctx),
        Err(SagaBusQueryError::ResolverNotAttached { .. })
    ));
    let mem_bus = SagaChoreographyBus::new();
    mem_bus
        .workflow::<Qa5Pb11Contract>()
        .unwrap()
        .attach_in_memory_resolver("mem-res")
        .unwrap()
        .activate()
        .unwrap();
    assert!(matches!(
        mem_bus.read_durable_run_events(&target_ctx),
        Err(SagaBusQueryError::NotDurable { .. })
    ));
    assert!(bus.detach_terminal_resolver(Qa5Pb11Contract::saga_type()));
    assert!(matches!(
        bus.read_durable_run_events(&target_ctx),
        Err(SagaBusQueryError::ResolverDetached { .. })
    ));

    handle1.shutdown();
}
