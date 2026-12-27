use std::path::PathBuf;

use icanact_saga_choreography::durability::{ActiveSagaExecutionPhase, panic_quarantine_reason};
use icanact_saga_choreography::resolver::TERMINAL_RESOLVER_STEP;
use icanact_saga_choreography::state::SagaStateEntry;
use icanact_saga_choreography::storage::{
    ParticipantEvent, ParticipantTerminalKind, StoreAdmission,
};
use icanact_saga_choreography::{
    HasSagaParticipantSupport, LmdbParticipantStore, ParticipantStore, SagaChoreographyEvent,
    SagaContext, SagaId, SagaIngress, SagaParticipantSupport, SagaStateExt,
};
use shared_lmdb::heed;
use shared_lmdb::heed::EnvOpenOptions;
use shared_lmdb::heed::types::{Bytes, Str};

fn test_ctx(saga_id: SagaId, saga_type: &str, started_at: u64) -> SagaContext {
    SagaContext::try_from_parts(
        saga_id,
        saga_type,
        "test_participant",
        saga_id.get(),
        0,
        saga_id.get(),
        0,
        0,
        [0; 32],
        started_at,
        started_at,
    )
    .expect("valid test context")
}

#[test]
fn lmdb_envs_close_on_drop_allowing_many_sequential_participants() {
    let temp = tempfile::tempdir().expect("tempdir should open");
    for iteration in 0..300 {
        let journal = LmdbParticipantStore::open(temp.path(), "test_participant")
            .unwrap_or_else(|err| panic!("journal open failed at iteration {iteration}: {err}"));
        let dedupe = LmdbParticipantStore::open(temp.path(), "test_participant")
            .unwrap_or_else(|err| panic!("dedupe open failed at iteration {iteration}: {err}"));
        let ctx = test_ctx(SagaId::new(iteration), "probe", iteration + 1);
        journal
            .append_for_run(
                &ctx,
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: "probe".into(),
                    saga_started_at_millis: iteration + 1,
                    recorded_at_millis: iteration + 1,
                },
            )
            .unwrap();
        assert!(
            dedupe
                .check_and_mark_for_run(&ctx, "probe")
                .unwrap_or_else(|err| panic!(
                    "check_and_mark failed at iteration {iteration}: {err}"
                ))
        );
        drop(journal);
        drop(dedupe);
    }
}

#[test]
fn lmdb_journal_and_dedupe_preserve_rows_after_drop_and_reopen() {
    let temp = tempfile::tempdir().expect("tempdir should open");
    let journal_path = temp.path().to_path_buf();
    let dedupe_path = temp.path().to_path_buf();
    let saga_id = SagaId::new(100);
    let ctx = test_ctx(saga_id, "probe", 1000);
    let journal =
        LmdbParticipantStore::open(&journal_path, "test_participant").expect("journal should open");
    let dedupe =
        LmdbParticipantStore::open(&dedupe_path, "test_participant").expect("dedupe should open");
    let sequence = journal
        .append_for_run(
            &ctx,
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 1000,
            },
        )
        .expect("append should succeed");
    assert!(dedupe.check_and_mark_for_run(&ctx, "probe").unwrap());
    drop(journal);
    drop(dedupe);

    let journal = LmdbParticipantStore::open(&journal_path, "test_participant")
        .expect("journal should reopen");
    let dedupe =
        LmdbParticipantStore::open(&dedupe_path, "test_participant").expect("dedupe should reopen");
    let rows = journal
        .read_for_saga_type("probe", saga_id)
        .expect("rows should read back");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].sequence, sequence);
    assert!(matches!(
        rows[0].event,
        ParticipantEvent::StepExecutionStarted {
            attempt: 1,
            started_at_millis: 1000,
        }
    ));
    assert_eq!(journal.list_sagas().unwrap(), vec![saga_id]);
    assert!(!dedupe.check_and_mark_for_run(&ctx, "probe").unwrap());
}

#[test]
fn lmdb_journal_and_dedupe_double_open_drop_and_reopen() {
    let temp = tempfile::tempdir().expect("tempdir should open");
    let journal_path = temp.path().to_path_buf();
    let dedupe_path = temp.path().to_path_buf();
    let journal = LmdbParticipantStore::open(&journal_path, "test_participant")
        .expect("first journal should open");
    let second_journal = LmdbParticipantStore::open(&journal_path, "test_participant")
        .expect("second journal should open");
    let dedupe = LmdbParticipantStore::open(&dedupe_path, "test_participant")
        .expect("first dedupe should open");
    let second_dedupe = LmdbParticipantStore::open(&dedupe_path, "test_participant")
        .expect("second dedupe should open");
    drop(journal);
    drop(second_journal);
    drop(dedupe);
    drop(second_dedupe);

    let journal = LmdbParticipantStore::open(&journal_path, "test_participant")
        .expect("journal should reopen");
    let dedupe =
        LmdbParticipantStore::open(&dedupe_path, "test_participant").expect("dedupe should reopen");
    assert!(journal.list_sagas().unwrap().is_empty());
    let ctx = test_ctx(SagaId::new(100), "probe", 1000);
    journal
        .append_for_run(
            &ctx,
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 1000,
            },
        )
        .unwrap();
    assert!(dedupe.check_and_mark_for_run(&ctx, "probe").unwrap());
}

#[test]
fn lmdb_journal_and_dedupe_drop_preserves_other_same_path_owners() {
    let temp = tempfile::tempdir().expect("tempdir should open");
    let journal_path = temp.path().to_path_buf();
    let dedupe_path = temp.path().to_path_buf();
    let first_journal = LmdbParticipantStore::open(&journal_path, "test_participant").unwrap();
    let first_dedupe = LmdbParticipantStore::open(&dedupe_path, "test_participant").unwrap();
    let second_journal =
        LmdbParticipantStore::open(&journal_path.join("."), "test_participant").unwrap();
    let second_dedupe =
        LmdbParticipantStore::open(&dedupe_path.join("."), "test_participant").unwrap();
    drop(first_journal);
    drop(first_dedupe);

    let saga_id = SagaId::new(100);
    let ctx = test_ctx(saga_id, "probe", 1000);
    second_journal
        .append_for_run(
            &ctx,
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 1000,
            },
        )
        .unwrap();
    assert_eq!(
        second_journal
            .read_for_saga_type("probe", saga_id)
            .unwrap()
            .len(),
        1
    );
    assert!(second_dedupe.check_and_mark_for_run(&ctx, "probe").unwrap());
    assert!(!second_dedupe.check_and_mark_for_run(&ctx, "probe").unwrap());

    let third_journal = LmdbParticipantStore::open(&journal_path, "test_participant")
        .expect("third journal should open while the second owner is alive");
    let third_dedupe = LmdbParticipantStore::open(&dedupe_path, "test_participant")
        .expect("third dedupe should open while the second owner is alive");
    drop(second_journal);
    drop(second_dedupe);
    assert_eq!(
        third_journal
            .read_for_saga_type("probe", saga_id)
            .unwrap()
            .len(),
        1
    );
    assert!(!third_dedupe.check_and_mark_for_run(&ctx, "probe").unwrap());
    drop(third_journal);
    drop(third_dedupe);

    let reopened_journal = LmdbParticipantStore::open(&journal_path, "test_participant").unwrap();
    let reopened_dedupe = LmdbParticipantStore::open(&dedupe_path, "test_participant").unwrap();
    assert_eq!(
        reopened_journal
            .read_for_saga_type("probe", saga_id)
            .unwrap()
            .len(),
        1
    );
    assert!(
        !reopened_dedupe
            .check_and_mark_for_run(&ctx, "probe")
            .unwrap()
    );
}

#[test]
fn lmdb_failed_opens_release_env_ownership() {
    let temp = tempfile::tempdir().expect("tempdir should open");
    for (name, max_dbs) in [("participant-a", 16), ("participant-b", 16)] {
        let path = temp.path().join(name);
        std::fs::create_dir_all(&path).unwrap();
        let env = unsafe {
            EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(max_dbs)
                .map_size(1024 * 1024 * 1024)
                .open(&path)
        }
        .unwrap();
        let mut wtxn = env.write_txn().unwrap();
        for index in 0..max_dbs {
            env.create_database::<Str, Str>(&mut wtxn, Some(&format!("occupied-{index}")))
                .unwrap();
        }
        wtxn.commit().unwrap();
        env.prepare_for_closing().wait();

        // Seeded env has all 16 database slots occupied on disk, so schema creation must fail
        // and release env ownership cleanly.
        LmdbParticipantStore::open(&path, "test_participant")
            .expect_err("database creation must fail");
        assert!(
            heed::env_closing_event(path.canonicalize().unwrap()).is_none(),
            "failed {name} open must release and close its env"
        );
    }
}

#[test]
fn lmdb_journal_and_dedupe_roundtrip() {
    let temp = tempfile::tempdir().expect("tempdir should open");
    let journal_path = temp.path().to_path_buf();
    let dedupe_path = temp.path().to_path_buf();

    let journal =
        LmdbParticipantStore::open(&journal_path, "test_participant").expect("journal should open");
    let dedupe =
        LmdbParticipantStore::open(&dedupe_path, "test_participant").expect("dedupe should open");

    let saga_a = SagaId::new(100);
    let saga_b = SagaId::new(101);
    let ctx_a = test_ctx(saga_a, "probe", 1000);
    let ctx_b = test_ctx(saga_b, "probe", 1100);

    journal
        .append_for_run(
            &ctx_a,
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 1000,
            },
        )
        .expect("append for saga_a should succeed");
    journal
        .append_for_run(
            &ctx_b,
            ParticipantEvent::StepExecutionCompleted {
                output: b"ok".to_vec(),
                compensation_data: vec![],
                completed_at_millis: 1100,
            },
        )
        .expect("append for saga_b should succeed");

    let read_a = journal
        .read_for_saga_type("probe", saga_a)
        .expect("read saga_a should succeed");
    assert_eq!(read_a.len(), 1);
    assert!(matches!(
        read_a[0].event,
        ParticipantEvent::StepExecutionStarted { .. }
    ));

    let mut saga_ids = journal.list_sagas().expect("list_sagas should succeed");
    saga_ids.sort_by_key(|id| id.get());
    assert_eq!(saga_ids, vec![saga_a, saga_b]);

    journal
        .prune_for_saga_type("probe", saga_a)
        .expect("journal prune should succeed");
    assert!(
        journal
            .read_for_saga_type("probe", saga_a)
            .expect("read pruned saga should succeed")
            .is_empty(),
        "journal prune must remove saga rows"
    );
    assert_eq!(
        journal
            .list_sagas()
            .expect("list after prune should succeed"),
        vec![saga_b],
        "journal prune must remove saga index entry"
    );

    assert!(
        dedupe.check_and_mark_for_run(&ctx_a, "probe").is_err(),
        "pruned run has no dedupe namespace"
    );
    journal
        .append_for_run(
            &ctx_a,
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 2000,
            },
        )
        .unwrap();
    assert!(
        dedupe
            .check_and_mark_for_run(&ctx_a, "probe")
            .expect("first check_and_mark should succeed")
    );
    assert!(
        !dedupe
            .check_and_mark_for_run(&ctx_a, "probe")
            .expect("second check_and_mark should succeed")
    );
    assert!(
        !dedupe
            .check_and_mark_for_run(&ctx_a, "probe")
            .expect("contains should succeed")
    );

    dedupe
        .mark_processed_for_run(&ctx_b, "manual")
        .expect("mark_processed should succeed");
    assert!(
        !dedupe
            .check_and_mark_for_run(&ctx_b, "manual")
            .expect("contains should succeed")
    );

    dedupe
        .prune_for_saga_type("probe", saga_a)
        .expect("prune should succeed");
    assert!(
        dedupe.check_and_mark_for_run(&ctx_a, "probe").is_err(),
        "administrative prune removes the run and its dedupe namespace"
    );
}

struct LmdbParticipant {
    saga: SagaParticipantSupport<LmdbParticipantStore>,
}

impl HasSagaParticipantSupport for LmdbParticipant {
    type Store = LmdbParticipantStore;

    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }

    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

#[test]
fn prune_saga_removes_lmdb_journal_and_dedupe_state() {
    let temp = tempfile::tempdir().expect("tempdir should open");
    let journal =
        LmdbParticipantStore::open(temp.path(), "test_participant").expect("journal should open");
    let dedupe =
        LmdbParticipantStore::open(temp.path(), "test_participant").expect("dedupe should open");
    let saga_a = SagaId::new(300);
    let saga_b = SagaId::new(301);
    let ctx_a = test_ctx(saga_a, "test_saga", 1200);
    let ctx_b = test_ctx(saga_b, "test_saga", 1300);

    journal
        .append_for_run(
            &ctx_a,
            ParticipantEvent::ParticipantRunRecorded {
                saga_type: "test_saga".into(),
                saga_started_at_millis: 1200,
                recorded_at_millis: 1200,
            },
        )
        .expect("run record saga_a should succeed");
    journal
        .append_for_run(
            &ctx_a,
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 1200,
            },
        )
        .expect("append saga_a should succeed");
    journal
        .append_for_run(
            &ctx_b,
            ParticipantEvent::ParticipantRunRecorded {
                saga_type: "test_saga".into(),
                saga_started_at_millis: 1300,
                recorded_at_millis: 1300,
            },
        )
        .expect("run record saga_b should succeed");
    journal
        .append_for_run(
            &ctx_b,
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 1300,
            },
        )
        .expect("append saga_b should succeed");
    dedupe
        .mark_processed_for_run(&ctx_a, "started")
        .expect("dedupe mark should succeed");

    let mut actor = LmdbParticipant {
        saga: SagaParticipantSupport::new(journal),
    };
    actor
        .prune_saga_for_type_strict("test_saga", saga_a)
        .expect("terminal saga prune should succeed");

    assert!(
        actor
            .saga
            .store()
            .read_for_saga_type("test_saga", saga_a)
            .expect("read pruned saga should succeed")
            .is_empty(),
        "terminal cleanup must remove durable journal rows"
    );
    assert_eq!(
        actor
            .saga
            .store()
            .list_sagas()
            .expect("list after prune should succeed"),
        vec![saga_b],
        "terminal cleanup must remove only the pruned saga index"
    );
    assert!(
        actor
            .saga
            .store()
            .check_and_mark_for_run(&ctx_a, "started")
            .is_err(),
        "pruned run cannot retain a dedupe namespace"
    );
    actor
        .saga
        .store()
        .append_for_run(
            &ctx_a,
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 2000,
            },
        )
        .unwrap();
    assert!(
        actor
            .saga
            .store()
            .check_and_mark_for_run(&ctx_a, "started")
            .unwrap(),
        "explicit reuse after administrative prune must not retain old dedupe rows"
    );
}

#[test]
fn open_support_replays_panic_quarantine_once() {
    let temp = tempfile::tempdir().expect("tempdir should open");
    let base: PathBuf = temp.path().join("support");

    let journal = LmdbParticipantStore::open(&base, "risk_gate").expect("journal should open");
    let saga_id = SagaId::new(202);
    let ctx = test_ctx(saga_id, "mature_pool_refresh", 2_020);
    journal
        .append_for_run(
            &ctx,
            ParticipantEvent::ParticipantRunRecorded {
                saga_type: "mature_pool_refresh".into(),
                saga_started_at_millis: 2_020,
                recorded_at_millis: 2_020,
            },
        )
        .expect("append run record should succeed");
    journal
        .append_for_run(
            &ctx,
            ParticipantEvent::Quarantined {
                reason: panic_quarantine_reason(ActiveSagaExecutionPhase::StepExecution, "boom"),
                quarantined_at_millis: SagaContext::now_millis(),
            },
        )
        .expect("append quarantined event should succeed");

    let bus = icanact_saga_choreography::SagaChoreographyBus::new();
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = std::sync::Arc::clone(&seen);
    let _sub = bus
        .subscribe_checked_fn("mature_pool_refresh", move |event| {
            sink.lock().unwrap().push(event.clone());
            true
        })
        .unwrap();

    let mut first = SagaParticipantSupport::new(
        LmdbParticipantStore::open(&base, "risk_gate").expect("journal should reopen"),
    );
    first
        .attach_bus(bus.clone())
        .expect("first attach should succeed");
    let first_published =
        icanact_saga_choreography::durability::recover_and_publish_participant_startup(
            &mut first,
            &[("risk_gate", "mature_pool_refresh")],
        )
        .expect("startup recovery should publish");
    assert_eq!(first_published, 1);
    let first_events = seen.lock().unwrap().clone();
    assert_eq!(first_events.len(), 1);
    assert!(matches!(
        &first_events[0],
        SagaChoreographyEvent::SagaQuarantined { context, .. }
            if context.saga_type() == "mature_pool_refresh"
                && context.saga_id() == saga_id
                && context.saga_started_at_millis() == 2_020
    ));

    let mut second = SagaParticipantSupport::new(
        LmdbParticipantStore::open(&base, "risk_gate").expect("journal should reopen"),
    );
    assert!(matches!(
        second.attach_bus(bus.clone()),
        Err(icanact_saga_choreography::SagaBindError::DuplicateParticipantNamespace { .. })
    ));
    drop(first);
    second
        .attach_bus(bus)
        .expect("second attach after first owner drops should succeed");
    let second_published =
        icanact_saga_choreography::durability::recover_and_publish_participant_startup(
            &mut second,
            &[("risk_gate", "mature_pool_refresh")],
        )
        .expect("startup recovery should reopen");
    assert_eq!(
        second_published, 0,
        "dedupe should prevent replaying panic quarantine more than once"
    );
}

#[test]
fn lmdb_open_fails_for_file_paths() {
    let temp = tempfile::tempdir().expect("tempdir should open");
    let journal_file = temp.path().join("journal-file");
    let dedupe_file = temp.path().join("dedupe-file");
    std::fs::write(&journal_file, b"not-a-directory").expect("journal file should be created");
    std::fs::write(&dedupe_file, b"not-a-directory").expect("dedupe file should be created");

    let journal_err = LmdbParticipantStore::open(&journal_file, "test_participant")
        .expect_err("file path must fail");
    assert!(
        !journal_err.to_string().is_empty(),
        "journal open error should include a storage message"
    );

    let dedupe_err = LmdbParticipantStore::open(&dedupe_file, "test_participant")
        .expect_err("file path must fail");
    assert!(
        !dedupe_err.to_string().is_empty(),
        "dedupe open error should include a storage message"
    );
}

#[test]
fn lmdb_journal_rejects_unversioned_persisted_rows() {
    let temp = tempfile::tempdir().expect("tempdir should open");
    let journal_path = temp.path().join("legacy-journal");
    std::fs::create_dir_all(&journal_path).expect("legacy journal directory should exist");
    {
        let env = unsafe {
            EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(16)
                .map_size(1024 * 1024 * 1024)
                .open(&journal_path)
        }
        .expect("legacy environment should open");
        let mut wtxn = env
            .write_txn()
            .expect("legacy write transaction should open");
        let rows = env
            .create_database::<Str, Bytes>(&mut wtxn, Some("participant_events"))
            .expect("legacy rows database should open");
        rows.put(
            &mut wtxn,
            "00000000000000000001:00000000000000000001",
            b"legacy",
        )
        .expect("legacy row should be persisted");
        wtxn.commit().expect("legacy row should commit");
    }

    let err = LmdbParticipantStore::open(&journal_path, "test_participant")
        .expect_err("unversioned persisted rows must fail closed before decoding");
    assert!(
        err.to_string().contains("required=4"),
        "unexpected schema error: {err}"
    );
}

// ---- U6: reopened LMDB workflow replay safety ------------------------------------

mod workflow_reopen {
    use std::cell::RefCell;
    use std::path::Path;

    use super::*;
    use icanact_saga_choreography::{
        CompensationError, CompensationOutput, HasSagaWorkflowParticipants, PeerId,
        SagaWorkflowParticipant, StepError, StepOutput,
    };

    struct Actor {
        saga: SagaParticipantSupport<LmdbParticipantStore>,
        pay_calls: usize,
        declared_effect: bool,
        comp_calls: usize,
        last_comp_data: Vec<u8>,
    }

    impl Actor {
        fn open(base: &Path) -> Self {
            Self {
                saga: open_lmdb_participant_support_for_saga_type(base, "pay", "wf_pay")
                    .expect("support should open"),
                pay_calls: 0,
                declared_effect: false,
                comp_calls: 0,
                last_comp_data: Vec::new(),
            }
        }
    }

    impl HasSagaParticipantSupport for Actor {
        type Store = LmdbParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<LmdbParticipantStore> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<LmdbParticipantStore> {
            &mut self.saga
        }
    }

    struct Pay;
    static PAY: Pay = Pay;
    static WORKFLOWS: [&'static dyn SagaWorkflowParticipant<Actor>; 1] = [&PAY];

    impl HasSagaWorkflowParticipants for Actor {
        fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
            &WORKFLOWS
        }
    }

    impl SagaWorkflowParticipant<Actor> for Pay {
        fn step_name(&self) -> &'static str {
            "pay"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["wf_pay"]
        }
        fn execute_step(
            &self,
            actor: &mut Actor,
            _context: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            actor.pay_calls += 1;
            if actor.declared_effect {
                return Ok(StepOutput::CompletedWithEffect {
                    output: b"paid".to_vec(),
                    compensation_data: b"refund".to_vec(),
                    effect: "payment-outbox".into(),
                });
            }
            Ok(StepOutput::Completed {
                output: b"paid".to_vec(),
                compensation_data: b"refund".to_vec(),
            })
        }
        fn dispatch_effect(
            &self,
            actor: &mut Actor,
            request: &icanact_saga_choreography::EffectDispatchRequest<'_>,
        ) -> Result<
            icanact_saga_choreography::EffectDispatchOutcome,
            icanact_saga_choreography::EffectDispatchError,
        > {
            let rows = actor
                .saga
                .store()
                .read_for_saga_type("wf_pay", request.context.saga_id())
                .unwrap();
            assert!(
                rows.iter().any(|row| matches!(&row.event,
                ParticipantEvent::StepExecutionCompleted { output, compensation_data, .. }
                    if output == b"paid" && compensation_data == b"refund")),
                "declared effect bytes must be durable before dispatch"
            );
            assert!(!rows.iter().any(|row| matches!(
                row.event,
                ParticipantEvent::ParticipantForwardOutcomeRecorded { .. }
            )));
            Ok(icanact_saga_choreography::EffectDispatchOutcome::Durable {
                receipt: "outbox-1".into(),
            })
        }
        fn compensate_step(
            &self,
            actor: &mut Actor,
            _context: &SagaContext,
            data: &[u8],
        ) -> Result<CompensationOutput, CompensationError> {
            actor.comp_calls += 1;
            actor.last_comp_data = data.to_vec();
            Ok(CompensationOutput::Completed)
        }
    }

    fn ctx(started_at: u64) -> SagaContext {
        SagaContext::try_from_parts(
            SagaId::new(61),
            "wf_pay",
            "pay",
            61,
            61,
            61,
            0,
            0,
            PeerId::default(),
            started_at,
            started_at,
        )
        .expect("valid context")
    }

    fn resolver_ctx(run: &SagaContext) -> SagaContext {
        SagaContext::try_from_parts(
            run.saga_id(),
            run.saga_type(),
            TERMINAL_RESOLVER_STEP,
            run.correlation_id(),
            run.trace_id(),
            SagaContext::next_trace_id(),
            run.step_index().saturating_add(1),
            0,
            run.initiator_peer_id(),
            run.saga_started_at_millis(),
            SagaContext::now_millis(),
        )
        .expect("valid resolver context")
    }

    fn deliver(actor: &mut Actor, event: SagaChoreographyEvent) -> Vec<SagaChoreographyEvent> {
        let out = RefCell::new(Vec::new());
        SagaIngress::sync_workflow(actor, event)
            .detached()
            .on_invalid(|event| panic!("valid transition rejected: {event:?}"))
            .on_emitted(|_actor, event| out.borrow_mut().push(event.clone()))
            .apply();
        out.into_inner()
    }

    fn start(context: &SagaContext) -> SagaChoreographyEvent {
        SagaChoreographyEvent::SagaStarted {
            context: context.clone(),
            payload: b"in".to_vec(),
        }
    }

    fn undo_request(run: &SagaContext) -> SagaChoreographyEvent {
        SagaChoreographyEvent::CompensationRequested {
            context: resolver_ctx(run),
            failed_step: "later".into(),
            reason: "rollback".into(),
            failure: icanact_saga_choreography::SagaFailureDetails::new(
                "later", "p", None, "rollback", 100,
            ),
            steps_to_compensate: vec!["pay".into()],
        }
    }

    #[test]
    fn confirmed_forward_proof_resends_original_completion_after_lmdb_reopen() {
        let temp = tempfile::tempdir().expect("tempdir");
        let run = ctx(100);
        let original = {
            let mut actor = Actor::open(temp.path());
            let out = deliver(&mut actor, start(&run));
            assert_eq!(actor.pay_calls, 1);
            out.into_iter()
                .find(|e| matches!(e, SagaChoreographyEvent::StepCompleted { .. }))
                .expect("original completion")
        };

        let mut reopened = Actor::open(temp.path());
        let resent = reopened.saga.take_startup_recovery_events();
        assert_eq!(resent.len(), 1, "{resent:?}");
        match (&resent[0], &original) {
            (
                SagaChoreographyEvent::StepCompleted {
                    context: replay,
                    output: out,
                    saga_input: input,
                    compensation_available: comp,
                    ..
                },
                SagaChoreographyEvent::StepCompleted {
                    context: first,
                    output,
                    saga_input,
                    compensation_available,
                    ..
                },
            ) => {
                assert_eq!(
                    (out, input, comp),
                    (output, saga_input, compensation_available)
                );
                assert_eq!(
                    (
                        replay.saga_id(),
                        replay.saga_type(),
                        replay.step_name(),
                        replay.saga_started_at_millis(),
                        replay.event_timestamp_millis(),
                        replay.trace_id(),
                        replay.causation_id(),
                        replay.correlation_id(),
                        replay.step_index(),
                        replay.attempt(),
                        replay.initiator_peer_id()
                    ),
                    (
                        first.saga_id(),
                        first.saga_type(),
                        first.step_name(),
                        first.saga_started_at_millis(),
                        first.event_timestamp_millis(),
                        first.trace_id(),
                        first.causation_id(),
                        first.correlation_id(),
                        first.step_index(),
                        first.attempt(),
                        first.initiator_peer_id()
                    )
                );
            }
            _ => panic!("confirmed recovery must preserve the exact completion"),
        }
        assert_eq!(reopened.pay_calls, 0, "recovery must never re-run the step");
        assert!(matches!(
            reopened.saga.saga_state_for_type("wf_pay", run.saga_id()),
            Some(SagaStateEntry::Completed(_))
        ));
        assert!(
            reopened
                .saga
                .has_dependency_fired_for_type("wf_pay", run.saga_id())
        );

        // A re-delivered start (new trace) still cannot repeat the effect.
        let retry = run.clone().with_trace_id(999);
        let replay = deliver(&mut reopened, start(&retry));
        assert_eq!(reopened.pay_calls, 0, "{replay:?}");
    }

    #[test]
    fn undo_after_lmdb_cold_restart_uses_journaled_compensation() {
        let temp = tempfile::tempdir().expect("tempdir");
        let run = ctx(100);
        {
            let mut actor = Actor::open(temp.path());
            deliver(&mut actor, start(&run));
        }
        let mut reopened = Actor::open(temp.path());
        let out = deliver(&mut reopened, undo_request(&run));
        assert_eq!(reopened.comp_calls, 1, "{out:?}");
        assert_eq!(reopened.last_comp_data, b"refund");
        assert!(
            out.iter()
                .any(|e| matches!(e, SagaChoreographyEvent::CompensationCompleted { .. })),
            "{out:?}"
        );
    }

    #[test]
    fn open_intent_and_unconfirmed_result_quarantine_visibly_after_lmdb_reopen() {
        let temp = tempfile::tempdir().expect("tempdir");
        let run = ctx(100);
        {
            // Crash between durable intent and result: nothing else was written.
            let actor = Actor::open(temp.path());
            actor.admit_participant_event_strict(&run).expect("admit");
            actor
                .record_event_for_run_strict(
                    &run,
                    ParticipantEvent::StepExecutionStarted {
                        attempt: 1,
                        started_at_millis: SagaContext::now_millis(),
                    },
                )
                .expect("intent");
        }
        let mut reopened = Actor::open(temp.path());
        let events = reopened.saga.take_startup_recovery_events();
        assert!(
            matches!(events.as_slice(), [SagaChoreographyEvent::SagaQuarantined { context, .. }]
                if context.saga_started_at_millis() == 100),
            "{events:?}"
        );
        assert_eq!(reopened.pay_calls, 0);
        // Drop this owner to exercise a cold reopen; overlapping owners keep the env open.
        drop(reopened);

        // Partial failure: the result landed but the confirming proof did not.
        let other = SagaContext::try_from_parts(
            SagaId::new(62),
            "wf_pay",
            "pay",
            62,
            62,
            62,
            0,
            0,
            PeerId::default(),
            300,
            300,
        )
        .expect("valid context");
        {
            let actor = Actor::open(temp.path());
            actor.admit_participant_event_strict(&other).expect("admit");
            for event in [
                ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: 1,
                },
                ParticipantEvent::StepExecutionCompleted {
                    output: b"paid".to_vec(),
                    compensation_data: b"refund".to_vec(),
                    completed_at_millis: 2,
                },
            ] {
                actor
                    .record_event_for_run_strict(&other, event)
                    .expect("append");
            }
        }
        let mut again = Actor::open(temp.path());
        let events = again.saga.take_startup_recovery_events();
        assert!(
            events.iter().any(
                |e| matches!(e, SagaChoreographyEvent::SagaQuarantined { context, .. }
                if context.saga_id() == SagaId::new(62) && context.saga_started_at_millis() == 300)
            ),
            "{events:?}"
        );
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::StepCompleted { saga_input, .. } if saga_input == b"input")),
            "an unconfirmed result must never be resent as success: {events:?}"
        );
    }

    #[test]
    fn idle_participant_is_not_quarantined_by_lmdb_reopen() {
        let temp = tempfile::tempdir().expect("tempdir");
        let run = ctx(100);
        {
            let actor = Actor::open(temp.path());
            // Only the run record: this participant is still waiting on dependencies.
            actor.admit_participant_event_strict(&run).expect("admit");
        }
        let mut reopened = Actor::open(temp.path());
        let events = reopened.saga.take_startup_recovery_events();
        assert!(events.is_empty(), "{events:?}");
    }

    #[test]
    fn completed_run_does_not_repeat_effect_after_lmdb_reopen() {
        let temp = tempfile::tempdir().expect("tempdir");
        let run = ctx(100);
        {
            let mut actor = Actor::open(temp.path());
            deliver(&mut actor, start(&run));
            deliver(
                &mut actor,
                SagaChoreographyEvent::SagaCompleted {
                    context: resolver_ctx(&run),
                },
            );
            assert_eq!(actor.pay_calls, 1);
        }

        let mut reopened = Actor::open(temp.path());
        let replay = deliver(&mut reopened, start(&run));
        assert_eq!(reopened.pay_calls, 0, "terminal run repeated its effect");
        assert!(replay.is_empty(), "{replay:?}");

        let later = ctx(200);
        deliver(&mut reopened, start(&later));
        assert_eq!(
            reopened.pay_calls, 1,
            "a later valid run must still execute"
        );
    }

    #[test]
    fn quarantined_run_keeps_evidence_and_blocks_reuse_after_lmdb_reopen() {
        let temp = tempfile::tempdir().expect("tempdir");
        let run = ctx(100);
        {
            let mut actor = Actor::open(temp.path());
            deliver(&mut actor, start(&run));
            deliver(
                &mut actor,
                SagaChoreographyEvent::SagaQuarantined {
                    context: run.clone(),
                    reason: "operator review".into(),
                    step: "pay".into(),
                    participant_id: "pay".into(),
                },
            );
        }

        let mut reopened = Actor::open(temp.path());
        let recovered = reopened.saga.take_startup_recovery_events();
        assert!(
            matches!(
                recovered.as_slice(),
                [SagaChoreographyEvent::SagaQuarantined { context, reason, .. }]
                    if context.saga_id() == run.saga_id()
                        && context.saga_started_at_millis() == 100
                        && reason.as_ref() == "operator review"
            ),
            "restart must replay quarantine rather than auto-resolving it: {recovered:?}"
        );
        let entries = reopened
            .saga
            .store()
            .read_for_saga_type("wf_pay", run.saga_id())
            .expect("read");
        // A plain completion's single proof append retains the compensation bytes.
        assert!(entries.iter().any(|e| matches!(
            &e.event,
            ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome }
                if outcome.compensation_data == b"refund"
        )));
        assert!(entries.iter().any(|e| matches!(
            &e.event,
            ParticipantEvent::ParticipantTerminalRecorded {
                outcome: ParticipantTerminalKind::Quarantined,
                ..
            }
        )));
        let reuse = deliver(&mut reopened, start(&ctx(200)));
        assert_eq!(reopened.pay_calls, 0);
        assert!(
            reuse.is_empty(),
            "refusal must not create a foreign quarantine: {reuse:?}"
        );
        assert!(
            reopened
                .saga
                .store()
                .read_for_saga_type("wf_pay", run.saga_id())
                .unwrap()
                .iter()
                .any(|entry| matches!(
                    &entry.event,
                    ParticipantEvent::ParticipantTerminalRecorded {
                        outcome: ParticipantTerminalKind::Quarantined,
                        saga_started_at_millis: 100,
                        ..
                    }
                )),
            "retained original quarantine must continue fencing reuse"
        );
    }

    fn raw_last_txn_id(path: &std::path::Path) -> usize {
        let env = unsafe {
            EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(16)
                .map_size(1024 * 1024 * 1024)
                .open(path)
        }
        .unwrap();
        let id = env.info().last_txn_id;
        env.prepare_for_closing().wait();
        id
    }

    #[test]
    fn declared_effect_uses_three_commits_and_preserves_predispatch_bytes() {
        let temp = tempfile::tempdir().unwrap();
        let run = ctx(100);
        {
            let _init = Actor::open(temp.path());
        }
        let before = raw_last_txn_id(temp.path());
        {
            let mut actor = Actor::open(temp.path());
            actor.declared_effect = true;
            let emitted = deliver(&mut actor, start(&run));
            assert!(
                emitted
                    .iter()
                    .any(|event| matches!(event, SagaChoreographyEvent::StepCompleted { .. }))
            );
        }
        assert_eq!(raw_last_txn_id(temp.path()) - before, 3);
        let reopened = Actor::open(temp.path());
        let rows = reopened
            .saga
            .store()
            .read_for_saga_type("wf_pay", run.saga_id())
            .unwrap();
        let raw = rows
            .iter()
            .position(|row| matches!(row.event, ParticipantEvent::StepExecutionCompleted { .. }))
            .unwrap();
        let proof = rows.iter().position(|row| matches!(&row.event,
            ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome }
                if outcome.effect.as_deref() == Some("payment-outbox") && outcome.receipt.as_deref() == Some("outbox-1"))).unwrap();
        assert!(raw < proof);
    }

    #[test]
    fn plain_completion_is_one_proof_append_that_survives_lmdb_reopen() {
        let temp = tempfile::tempdir().expect("tempdir");
        let run = ctx(100);
        {
            let _init = Actor::open(temp.path());
        }
        let before = raw_last_txn_id(temp.path());
        {
            let mut actor = Actor::open(temp.path());
            deliver(&mut actor, start(&run));
        }
        assert_eq!(
            raw_last_txn_id(temp.path()) - before,
            2,
            "atomic admission plus proof, not an extra raw completion commit"
        );
        let reopened = Actor::open(temp.path());
        let rows = reopened
            .saga
            .store()
            .read_for_saga_type("wf_pay", run.saga_id())
            .expect("read");
        assert!(
            !rows
                .iter()
                .any(|e| matches!(e.event, ParticipantEvent::StepExecutionCompleted { .. })),
            "a plain completion has no raw result row: {rows:?}"
        );
        let proof = reopened
            .participant_run_evidence_strict(&run)
            .expect("evidence")
            .forward_outcome
            .expect("the proof alone confirms the completion");
        assert_eq!(proof.output, b"paid");
        assert_eq!(proof.compensation_data, b"refund");
    }

    #[test]
    fn lost_undo_acknowledgement_is_resent_after_lmdb_reopen_without_a_new_undo() {
        let temp = tempfile::tempdir().expect("tempdir");
        let run = ctx(100);
        {
            let mut actor = Actor::open(temp.path());
            deliver(&mut actor, start(&run));
            deliver(&mut actor, undo_request(&run));
            assert_eq!(actor.comp_calls, 1);
            // The acknowledgement published by that undo is lost with the process.
        }

        let mut reopened = Actor::open(temp.path());
        let resent = reopened.saga.take_startup_recovery_events();
        assert!(
            matches!(resent.as_slice(), [SagaChoreographyEvent::CompensationCompleted { context }]
                if context.saga_id() == run.saga_id()
                    && context.saga_type() == "wf_pay"
                    && context.saga_started_at_millis() == 100
                    && context.step_name() == "pay"),
            "{resent:?}"
        );
        assert_eq!(reopened.comp_calls, 0, "startup must not undo again");
        let rows = reopened
            .saga
            .store()
            .read_for_saga_type("wf_pay", run.saga_id())
            .expect("read");
        let count = |kind: &str| {
            rows.iter()
                .filter(|e| format!("{:?}", e.event).starts_with(kind))
                .count()
        };
        assert_eq!(count("CompensationRequestRecorded"), 1);
        assert_eq!(count("CompensationStarted"), 1);
        assert_eq!(count("CompensationCompleted"), 1);

        // Once the resolver's terminal failure lands, nothing is resent again.
        deliver(
            &mut reopened,
            SagaChoreographyEvent::SagaFailed {
                context: resolver_ctx(&run),
                reason: "rolled back".into(),
                failure: None,
            },
        );
        drop(reopened);
        let mut after_terminal = Actor::open(temp.path());
        assert!(
            after_terminal
                .saga
                .take_startup_recovery_events()
                .is_empty(),
            "terminally resolved history must not fabricate a rollback"
        );
    }

    #[test]
    fn clean_rejection_acknowledges_undo_live_and_after_lmdb_reopen() {
        use icanact_saga_choreography::{
            AcceptedStepPolicy, AcceptedStepTimeoutOutcome, StepExecutionId,
            durability::AcceptedStepFailure,
        };
        use std::time::Duration;

        let run = ctx(100);
        for reopen in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let now = SagaContext::now_millis();
            let execution_id = StepExecutionId::new("rejected-payment");
            let mut actor = Actor::open(temp.path());
            actor
                .accept_step(
                    run.clone(),
                    "pay".into(),
                    execution_id.clone(),
                    AcceptedStepPolicy::try_new(
                        Duration::from_secs(60),
                        Duration::from_secs(120),
                        AcceptedStepTimeoutOutcome::QuarantineSaga,
                    )
                    .unwrap(),
                    b"in".to_vec(),
                    Vec::new(),
                    now,
                )
                .unwrap();
            let failure = actor
                .accepted_step("wf_pay", run.saga_id(), execution_id)
                .fail(AcceptedStepFailure {
                    failed_at_millis: now,
                    reason: "payment rejected".into(),
                    requires_compensation: false,
                })
                .unwrap();
            let assert_rejection = |event| {
                assert!(matches!(
                    event,
                    SagaChoreographyEvent::StepFailed {
                        context, error, requires_compensation: false, ..
                    } if context.saga_id() == run.saga_id() && error.as_ref() == "payment rejected"
                ));
            };
            assert_rejection(failure);

            if reopen {
                drop(actor);
                actor = Actor::open(temp.path());
                let [failure] = actor
                    .saga
                    .take_startup_recovery_events()
                    .try_into()
                    .unwrap();
                assert_rejection(failure);
            }
            let evidence = actor.participant_run_evidence_strict(&run).unwrap();
            assert!(evidence.forward_definitively_rejected);
            assert!(!evidence.undo_intent_open);
            let assert_ack = |events: Vec<SagaChoreographyEvent>| {
                assert!(
                    matches!(events.as_slice(), [SagaChoreographyEvent::CompensationCompleted { context }]
                        if context.saga_id() == run.saga_id() && context.step_name() == "pay"),
                    "{events:?}"
                );
            };
            assert_ack(deliver(&mut actor, undo_request(&run)));
            assert_eq!((actor.pay_calls, actor.comp_calls), (0, 0));
            drop(actor);
            let mut actor = Actor::open(temp.path());
            assert_ack(actor.saga.take_startup_recovery_events());
            deliver(
                &mut actor,
                SagaChoreographyEvent::SagaFailed {
                    context: resolver_ctx(&run),
                    reason: "rolled back".into(),
                    failure: None,
                },
            );
            assert_eq!(actor.saga.store().compact_terminal_detail(1).unwrap(), 1);
            drop(actor);
            let mut compacted = Actor::open(temp.path());
            assert!(compacted.saga.take_startup_recovery_events().is_empty());
            assert!(deliver(&mut compacted, start(&run)).is_empty());
            assert_eq!((compacted.pay_calls, compacted.comp_calls), (0, 0));
        }
    }

    #[test]
    fn late_forward_proof_after_undo_quarantines_live_and_after_lmdb_reopen() {
        let older = ctx(100);
        let run = ctx(200);
        for reopen in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let older_fence = {
                let mut actor = Actor::open(temp.path());
                deliver(&mut actor, start(&older));
                deliver(&mut actor, undo_request(&older));
                deliver(
                    &mut actor,
                    SagaChoreographyEvent::SagaFailed {
                        context: resolver_ctx(&older),
                        reason: "older run rolled back".into(),
                        failure: None,
                    },
                );
                assert_eq!(actor.saga.store().compact_terminal_detail(1).unwrap(), 1);
                actor
                    .saga
                    .store()
                    .read_for_saga_type("wf_pay", older.saga_id())
                    .unwrap()
                    .into_iter()
                    .find(|entry| {
                        matches!(
                            entry.event,
                            ParticipantEvent::ParticipantTerminalRecorded {
                                outcome: ParticipantTerminalKind::Failed,
                                ..
                            }
                        )
                    })
                    .expect("compacted failed fence")
                    .event
            };
            let mut actor = Actor::open(temp.path());
            assert!(actor.saga.take_startup_recovery_events().is_empty());
            assert!(deliver(&mut actor, start(&older)).is_empty());
            deliver(&mut actor, start(&run));
            deliver(&mut actor, undo_request(&run));
            assert_eq!((actor.pay_calls, actor.comp_calls), (1, 1));

            // An old terminal boundary can arrive between rows for the active run.
            actor
                .saga
                .store()
                .append_for_run(&older, older_fence)
                .unwrap();
            let proof = actor
                .saga
                .store()
                .read_for_saga_type("wf_pay", run.saga_id())
                .unwrap()
                .into_iter()
                .find(|entry| {
                    matches!(
                        entry.event,
                        ParticipantEvent::ParticipantForwardOutcomeRecorded { .. }
                    )
                })
                .expect("forward proof")
                .event;
            actor.saga.store().append_for_run(&run, proof).unwrap();
            let evidence = actor.participant_run_evidence_strict(&run).unwrap();
            assert!(evidence.needs_reconciliation);
            assert!(!evidence.undo_completed);

            let emitted = if reopen {
                drop(actor);
                actor = Actor::open(temp.path());
                actor.saga.take_startup_recovery_events()
            } else {
                deliver(&mut actor, undo_request(&run))
            };
            assert!(
                matches!(
                    emitted.as_slice(),
                    [SagaChoreographyEvent::SagaQuarantined { context, .. }]
                        if context.saga_started_at_millis() == run.saga_started_at_millis()
                ),
                "reopen={reopen}, emitted={emitted:?}"
            );
            let prior_calls = if reopen { 0 } else { 1 };
            assert_eq!(
                (actor.pay_calls, actor.comp_calls),
                (prior_calls, prior_calls)
            );
        }
    }

    icanact_saga_choreography::define_saga_workflow_contract! {
        struct ReopenContract {
            saga_type: "wf_pay", first_step: pay, failure_authority: any,
            success_criteria: all_of [pay], overall_timeout_ms: 60_000, stalled_timeout_ms: 60_000,
            steps: { pay => { participant: "pay", depends_on: on_start } }
        }
    }

    icanact_saga_choreography::define_saga_workflow_contract! {
        struct StartupRecoveryContract {
            saga_type: "wf_pay", first_step: pay, failure_authority: any,
            success_criteria: all_of [later], overall_timeout_ms: 60_000, stalled_timeout_ms: 60_000,
            steps: {
                pay => { participant: "pay", depends_on: on_start },
                later => { participant: "later", depends_on: after [pay] }
            }
        }
    }

    icanact_saga_choreography::define_saga_workflow_contract! {
        struct ReverseNamedContract {
            saga_type: "pay", first_step: wf_pay, failure_authority: any,
            success_criteria: all_of [wf_pay], overall_timeout_ms: 60_000, stalled_timeout_ms: 60_000,
            steps: { wf_pay => { participant: "pay", depends_on: on_start } }
        }
    }

    #[test]
    fn workflow_setup_replays_lmdb_completion_and_pending_compensation() {
        use icanact_saga_choreography::durability::RecoveryCollectionError;
        use icanact_saga_choreography::{
            LmdbTerminalResolverJournal, SagaChoreographyBus, StepExecutionId,
            TerminalResolverJournal,
        };
        use std::sync::Arc;

        let temp = tempfile::tempdir().unwrap();
        let completed_run = ctx(SagaContext::now_millis());
        let undo_run = SagaContext::try_new_root(SagaId::new(62), "wf_pay", "pay").unwrap();
        let undo_context = undo_run.try_next_step("pay").unwrap();
        let pending = StepExecutionId::new("pending-undo");
        let journal = Arc::new(LmdbTerminalResolverJournal::open(temp.path(), "wf_pay").unwrap());
        {
            let mut actor = Actor::open(temp.path());
            for run in [&completed_run, &undo_run] {
                journal.append(start(run)).unwrap();
                let completion = deliver(&mut actor, start(run))
                    .into_iter()
                    .find(|event| matches!(event, SagaChoreographyEvent::StepCompleted { .. }))
                    .expect("original completion");
                if run.saga_id() == undo_run.saga_id() {
                    journal.append(completion).unwrap();
                }
            }
            assert_eq!(actor.pay_calls, 2);
            let SagaChoreographyEvent::CompensationRequested {
                context,
                failed_step,
                reason,
                failure,
                steps_to_compensate,
            } = undo_request(&undo_run)
            else {
                unreachable!();
            };
            let now = context.event_timestamp_millis();
            actor
                .saga
                .store()
                .append_batch_for_run(
                    &undo_context,
                    vec![
                        ParticipantEvent::CompensationRequestRecorded {
                            context,
                            failed_step,
                            reason,
                            failure,
                            steps_to_compensate,
                            requested_at_millis: now,
                        },
                        ParticipantEvent::AcceptedCompensationRecorded {
                            context: undo_context.clone(),
                            participant_id: "pay".into(),
                            execution_id: pending.clone(),
                            saga_input: b"in".to_vec(),
                            compensation_data: b"refund".to_vec(),
                            idle_timeout_millis: 60_000,
                            hard_timeout_millis: 60_000,
                            accepted_at_millis: now,
                            deadline_at_millis: now + 60_000,
                            hard_deadline_at_millis: now + 60_000,
                        },
                    ],
                )
                .unwrap();
        }

        let bus = SagaChoreographyBus::new();
        let setup = bus
            .workflow::<StartupRecoveryContract>()
            .unwrap()
            .attach_durable_resolver("qa", Arc::clone(&journal))
            .unwrap();
        let _pay = bus
            .subscribe_workflow_step_fn("wf_pay", "pay", |_| true)
            .unwrap();
        let _later = bus
            .subscribe_workflow_step_fn("wf_pay", "later", |_| true)
            .unwrap();
        let mut actor = Actor {
            saga: SagaParticipantSupport::new(
                LmdbParticipantStore::open(temp.path(), "pay").unwrap(),
            ),
            pay_calls: 0,
            declared_effect: false,
            comp_calls: 0,
            last_comp_data: Vec::new(),
        };
        assert!(matches!(
            setup.recover_and_publish_step(&mut actor.saga, "pay"),
            Err(RecoveryCollectionError::BusNotAttached)
        ));
        actor.saga.attach_bus(SagaChoreographyBus::new()).unwrap();
        assert!(matches!(
            setup.recover_and_publish_step(&mut actor.saga, "pay"),
            Err(RecoveryCollectionError::BusMismatch)
        ));
        actor.saga.attach_bus(bus.clone()).unwrap();
        assert!(matches!(
            setup.recover_and_publish_participant(&mut actor.saga, &[("wf_pay", "pay")]),
            Err(RecoveryCollectionError::InvalidRegistration { .. })
        ));
        assert!(matches!(
            setup.recover_and_publish_step(&mut actor.saga, "unknown_step"),
            Err(RecoveryCollectionError::InvalidRegistration { .. })
        ));
        assert_eq!(
            setup
                .recover_and_publish_step(&mut actor.saga, "pay")
                .unwrap(),
            3
        );
        // The same pair is valid when another workflow really declares it.
        bus.register_workflow_contract_provider::<ReverseNamedContract>()
            .unwrap();
        assert_eq!(
            setup
                .recover_and_publish_participant(&mut actor.saga, &[("wf_pay", "pay")])
                .unwrap(),
            0
        );
        assert!(matches!(
            actor
                .saga
                .saga_state_for_type("wf_pay", completed_run.saga_id()),
            Some(SagaStateEntry::Completed(_))
        ));
        assert!(matches!(
            actor.saga.saga_state_for_type("wf_pay", undo_run.saga_id()),
            Some(SagaStateEntry::Compensating(_))
        ));
        assert!(deliver(&mut actor, start(&completed_run)).is_empty());
        assert!(deliver(&mut actor, undo_request(&undo_run)).is_empty());
        assert_eq!((actor.pay_calls, actor.comp_calls), (0, 0));
        setup.activate().unwrap();

        let completed: Vec<_> = bus
            .read_durable_run_events(&completed_run)
            .unwrap()
            .into_iter()
            .map(|entry| entry.event)
            .collect();
        assert!(
            matches!(completed.as_slice(), [SagaChoreographyEvent::SagaStarted { .. },
            SagaChoreographyEvent::StepCompleted { output, .. }]
            if output == b"paid"),
            "{completed:?}"
        );
        let undo: Vec<_> = bus
            .read_durable_run_events(&undo_run)
            .unwrap()
            .into_iter()
            .map(|entry| entry.event)
            .collect();
        assert!(
            matches!(undo.as_slice(), [SagaChoreographyEvent::SagaStarted { .. },
            SagaChoreographyEvent::StepCompleted { .. }, SagaChoreographyEvent::CompensationRequested { .. },
            SagaChoreographyEvent::CompensationAccepted { execution_id, .. }]
            if execution_id == &pending),
            "{undo:?}"
        );
    }

    #[test]
    fn resolver_and_participant_lmdb_reopen_fence_replay_before_fanout() {
        use icanact_saga_choreography::{
            LmdbTerminalResolverJournal, SagaBusPublishError, SagaChoreographyBus,
            TerminalResolverJournal,
        };
        use std::sync::{Arc, Mutex};
        use std::time::{Duration, Instant};
        let temp = tempfile::tempdir().unwrap();
        let participant_path = temp.path().join("participant");
        let resolver_path = participant_path.clone();
        let run = ctx(SagaContext::now_millis());
        {
            let mut actor = Actor::open(&participant_path);
            let journal =
                Arc::new(LmdbTerminalResolverJournal::open(&resolver_path, "wf_pay").unwrap());
            let bus = SagaChoreographyBus::new();
            bus.register_workflow_contract_provider::<ReopenContract>()
                .unwrap();
            let inbox = Arc::new(Mutex::new(Vec::new()));
            let sink = Arc::clone(&inbox);
            bus.subscribe_workflow_step_fn("wf_pay", "pay", move |event| {
                sink.lock().unwrap().push(event.clone());
                true
            })
            .unwrap();
            bus.attach_durable_terminal_resolver_for_contract::<ReopenContract, _>(
                "qa",
                Arc::clone(&journal),
            )
            .unwrap();
            bus.activate_terminal_resolver_recovery("wf_pay").unwrap();
            bus.publish_strict(start(&run)).unwrap();
            let admitted_start = inbox.lock().unwrap().remove(0);
            for event in deliver(&mut actor, admitted_start) {
                bus.publish_strict(event).unwrap();
            }
            let deadline = Instant::now() + Duration::from_secs(2);
            let terminal = loop {
                if let Some(event) = journal.read_all().unwrap().into_iter().find(|entry| {
                    matches!(entry.event, SagaChoreographyEvent::SagaCompleted { .. })
                }) {
                    break event.event;
                }
                assert!(
                    Instant::now() < deadline,
                    "resolver did not durably record completion"
                );
                std::thread::sleep(Duration::from_millis(10));
            };
            deliver(&mut actor, terminal);
            assert_eq!(actor.pay_calls, 1);
        }
        // Both LMDB environments and their owning actors/bus are really reopened.
        let mut actor = Actor::open(&participant_path);
        let journal =
            Arc::new(LmdbTerminalResolverJournal::open(&resolver_path, "wf_pay").unwrap());
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<ReopenContract>()
            .unwrap();
        let fanout = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&fanout);
        bus.subscribe_workflow_step_fn("wf_pay", "pay", move |event| {
            sink.lock().unwrap().push(event.clone());
            true
        })
        .unwrap();
        bus.attach_durable_terminal_resolver_for_contract::<ReopenContract, _>("qa", journal)
            .unwrap();
        bus.activate_terminal_resolver_recovery("wf_pay").unwrap();
        assert!(matches!(
            bus.publish_strict(start(&run)),
            Err(SagaBusPublishError::AdmissionRejected { .. })
        ));
        assert!(
            !fanout
                .lock()
                .unwrap()
                .iter()
                .any(|event| matches!(event, SagaChoreographyEvent::SagaStarted { .. }))
        );
        assert!(
            deliver(&mut actor, start(&run)).is_empty(),
            "participant fence independently survives reopen"
        );
        assert_eq!(actor.pay_calls, 0, "terminal effect must not run again");
    }
}

#[test]
fn lmdb_journal_reads_varied_payload_lengths_and_survives_reopen() {
    let temp = tempfile::tempdir().expect("tempdir");
    let path = temp.path().join("journal");
    let saga = SagaId::new(70);
    let ctx = test_ctx(saga, "probe", 1);
    {
        let journal = LmdbParticipantStore::open(&path, "test_participant").expect("open");
        for len in 0..9usize {
            journal
                .append_for_run(
                    &ctx,
                    ParticipantEvent::StepExecutionCompleted {
                        output: vec![7; len],
                        compensation_data: vec![9; len],
                        completed_at_millis: len as u64,
                    },
                )
                .expect("append");
        }
        assert_eq!(
            journal
                .read_for_saga_type("probe", saga)
                .expect("live read")
                .len(),
            9
        );
    }
    let reopened = LmdbParticipantStore::open(&path, "test_participant").expect("reopen");
    let entries = reopened
        .read_for_saga_type("probe", saga)
        .expect("reopened read");
    assert_eq!(entries.len(), 9);
    assert!(entries.iter().enumerate().all(|(len, e)| matches!(
        &e.event,
        ParticipantEvent::StepExecutionCompleted { output, .. } if output.len() == len
    )));
}

#[test]
fn lmdb_journal_rejects_malformed_archive_rows_instead_of_decoding_them() {
    let temp = tempfile::tempdir().expect("tempdir");
    let path = temp.path().join("journal");
    let saga = SagaId::new(71);
    let ctx = test_ctx(saga, "probe", 1);
    {
        let journal = LmdbParticipantStore::open(&path, "test_participant").expect("open");
        journal
            .append_for_run(
                &ctx,
                ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: 1,
                },
            )
            .expect("append");
    }
    {
        let env = unsafe {
            EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(16)
                .map_size(1024 * 1024 * 1024)
                .open(&path)
        }
        .expect("raw env");
        let mut wtxn = env.write_txn().expect("write txn");
        let rows = env
            .create_database::<Str, Bytes>(&mut wtxn, Some("participant_events"))
            .expect("rows db");
        let key = rows
            .iter(&wtxn)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .0
            .to_string();
        rows.put(&mut wtxn, &key, &[0xAB; 37]).expect("corrupt row");
        wtxn.commit().expect("commit");
    }
    let reopened = LmdbParticipantStore::open(&path, "test_participant").expect("reopen");
    let err = reopened
        .read_for_saga_type("probe", saga)
        .expect_err("a malformed archive must fail validation");
    assert!(!err.to_string().is_empty());
}

// ---- AllOf liveness across a real LMDB close/reopen -------------------------------

mod allof_reopen {
    use std::cell::RefCell;
    use std::path::Path;

    use super::*;
    use icanact_saga_choreography::durability::recover_participant_startup_for_saga_type;
    use icanact_saga_choreography::{
        CompensationError, CompensationOutput, DependencySpec, HasSagaWorkflowParticipants, PeerId,
        SagaWorkflowParticipant, StepError, StepOutput,
    };

    struct Actor {
        saga: SagaParticipantSupport<LmdbParticipantStore>,
        joins: usize,
    }

    impl Actor {
        fn open(base: &Path) -> Self {
            Self {
                saga: open_lmdb_participant_support_for_saga_type(base, "join", "wf_join")
                    .expect("support should open"),
                joins: 0,
            }
        }
    }

    impl HasSagaParticipantSupport for Actor {
        type Store = LmdbParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<LmdbParticipantStore> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<LmdbParticipantStore> {
            &mut self.saga
        }
    }

    struct Join;
    static JOIN: Join = Join;
    static WORKFLOWS: [&'static dyn SagaWorkflowParticipant<Actor>; 1] = [&JOIN];

    impl HasSagaWorkflowParticipants for Actor {
        fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
            &WORKFLOWS
        }
    }

    impl SagaWorkflowParticipant<Actor> for Join {
        fn step_name(&self) -> &'static str {
            "join"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["wf_join"]
        }
        fn depends_on(&self) -> DependencySpec {
            DependencySpec::AllOf(&["a", "b"])
        }
        fn execute_step(
            &self,
            actor: &mut Actor,
            _context: &SagaContext,
            input: &[u8],
        ) -> Result<StepOutput, StepError> {
            assert_eq!(
                input, b"input",
                "AllOf must receive immutable SagaStarted payload, not predecessor output"
            );
            actor.joins += 1;
            Ok(StepOutput::Completed {
                output: b"joined".to_vec(),
                compensation_data: Vec::new(),
            })
        }
        fn compensate_step(
            &self,
            _actor: &mut Actor,
            _context: &SagaContext,
            _data: &[u8],
        ) -> Result<CompensationOutput, CompensationError> {
            Ok(CompensationOutput::Completed)
        }
    }

    fn ctx(started_at: u64) -> SagaContext {
        SagaContext::try_from_parts(
            SagaId::new(81),
            "wf_join",
            "join",
            81,
            81,
            81,
            0,
            0,
            PeerId::default(),
            started_at,
            started_at,
        )
        .expect("valid context")
    }

    fn deliver(actor: &mut Actor, event: SagaChoreographyEvent) -> Vec<SagaChoreographyEvent> {
        let out = RefCell::new(Vec::new());
        SagaIngress::sync_workflow(actor, event)
            .detached()
            .on_invalid(|event| panic!("valid transition rejected: {event:?}"))
            .on_emitted(|_actor, event| out.borrow_mut().push(event.clone()))
            .apply();
        out.into_inner()
    }

    fn dependency(run: &SagaContext, step: &str) -> SagaChoreographyEvent {
        let context = run
            .clone()
            .try_with_step_name(step)
            .expect("valid step name");
        SagaChoreographyEvent::step_completed(context, b"in".to_vec(), b"input".to_vec(), false)
    }

    #[test]
    fn allof_input_seen_before_an_lmdb_reopen_still_fires_the_join() {
        for (first, second) in [("a", "b"), ("b", "a")] {
            let temp = tempfile::tempdir().expect("tempdir");
            let run = ctx(100);
            {
                let mut actor = Actor::open(temp.path());
                deliver(
                    &mut actor,
                    SagaChoreographyEvent::SagaStarted {
                        context: run.clone(),
                        payload: b"input".to_vec(),
                    },
                );
                deliver(&mut actor, dependency(&run, first));
                assert_eq!(actor.joins, 0);
            }

            // Real close/reopen between the two inputs; the replayed first input is a
            // persistent-dedupe duplicate, so only the durable observation can carry it.
            let mut reopened = Actor::open(temp.path());
            recover_participant_startup_for_saga_type(&mut reopened.saga, "join", "wf_join")
                .expect("recovery hydrates");
            assert!(reopened.saga.take_startup_recovery_events().is_empty());
            deliver(&mut reopened, dependency(&run, first));
            assert_eq!(reopened.joins, 0, "a duplicate cannot fire the join alone");
            let out = deliver(&mut reopened, dependency(&run, second));
            assert_eq!(reopened.joins, 1, "{out:?}");
            assert!(
            out.iter()
                .any(|e| matches!(e, SagaChoreographyEvent::StepCompleted { saga_input, .. } if saga_input == b"input"))
        );

            // A second reopen after the join confirmed never re-executes it.
            drop(reopened);
            let mut again = Actor::open(temp.path());
            deliver(&mut again, dependency(&run, second));
            assert_eq!(again.joins, 0);
        }
    }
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

fn lmdb_v3_ctx(saga_id: u64, saga_type: &str, step_name: &str) -> SagaContext {
    let ts = SagaContext::next_run_start_millis();
    SagaContext::try_from_parts(
        SagaId::new(saga_id),
        saga_type,
        step_name,
        saga_id,
        saga_id,
        saga_id,
        0,
        1,
        [0; 32],
        ts,
        ts,
    )
    .expect("valid context")
}

#[test]
fn recovery_owner_is_scoped_to_workflow_and_ignores_receipt_contexts() {
    use icanact_saga_choreography::durability::{
        RecoveryCollectionError, recover_participants_startup,
    };
    use icanact_saga_choreography::storage::ParticipantForwardOutcome;

    let temp = tempfile::tempdir().unwrap();
    let open =
        || SagaParticipantSupport::new(LmdbParticipantStore::open(temp.path(), "worker").unwrap());
    let owner = lmdb_v3_ctx(906, "owner_proof", "pay");
    let other_workflow = lmdb_v3_ctx(906, "metadata_only", "upstream");
    {
        let mut support = open();
        assert!(
            recover_participants_startup(&mut support, &[("pack", owner.saga_type())])
                .unwrap()
                .is_empty()
        );
        support
            .store()
            .append_batch_for_run(
                &owner,
                vec![
                    ParticipantEvent::ParticipantForwardOutcomeRecorded {
                        outcome: ParticipantForwardOutcome {
                            context: owner.clone(),
                            saga_input: b"in".to_vec(),
                            output: b"out".to_vec(),
                            compensation_data: Vec::new(),
                            effect: None,
                            receipt: None,
                            recorded_at_millis: owner.event_timestamp_millis(),
                        },
                    },
                    ParticipantEvent::ParticipantDependencyCompletedRecorded {
                        context: owner.try_next_step("pack").unwrap(),
                        recorded_at_millis: owner.event_timestamp_millis(),
                    },
                ],
            )
            .unwrap();
        support
            .store()
            .append_batch_for_run(
                &other_workflow,
                vec![
                    ParticipantEvent::ParticipantDependencyCompletedRecorded {
                        context: other_workflow.clone(),
                        recorded_at_millis: other_workflow.event_timestamp_millis(),
                    },
                    ParticipantEvent::CompensationRequestRecorded {
                        context: SagaContext::try_from_parts(
                            other_workflow.saga_id(),
                            other_workflow.saga_type(),
                            TERMINAL_RESOLVER_STEP,
                            other_workflow.correlation_id(),
                            other_workflow.trace_id(),
                            SagaContext::next_trace_id(),
                            1,
                            0,
                            other_workflow.initiator_peer_id(),
                            other_workflow.saga_started_at_millis(),
                            other_workflow.event_timestamp_millis(),
                        )
                        .unwrap(),
                        failed_step: "later".into(),
                        reason: "rollback".into(),
                        failure: icanact_saga_choreography::SagaFailureDetails::new(
                            "later",
                            "later",
                            None,
                            "rollback",
                            other_workflow.event_timestamp_millis(),
                        ),
                        steps_to_compensate: vec!["upstream".into(), "pack".into()],
                        requested_at_millis: other_workflow.event_timestamp_millis(),
                    },
                ],
            )
            .unwrap();
    }

    let mut support = open();
    let wrong = recover_participants_startup(&mut support, &[("pack", owner.saga_type())]);
    assert!(
        matches!(
            &wrong,
            Err(RecoveryCollectionError::RegistrationOwnerMismatch {
                saga_id, saga_type, step_name, recorded_step,
            }) if *saga_id == owner.saga_id() && saga_type.as_ref() == owner.saga_type()
                && step_name.as_ref() == "pack" && recorded_step.as_ref() == "pay"
        ),
        "{wrong:?}"
    );
    assert!(
        support
            .saga_state_for_type(owner.saga_type(), owner.saga_id())
            .is_none()
    );
    let events = recover_participants_startup(
        &mut support,
        &[
            ("pay", owner.saga_type()),
            ("pack", other_workflow.saga_type()),
        ],
    )
    .unwrap();
    assert!(
        matches!(events.as_slice(), [SagaChoreographyEvent::StepCompleted { context, .. }]
        if context.step_name() == "pay" && context.saga_type() == owner.saga_type())
    );
}

#[test]
fn v3_shared_base_isolates_participants_and_resolver_through_maintenance_and_reopen() {
    use icanact_saga_choreography::{LmdbTerminalResolverJournal, TerminalResolverJournal};
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path();
    let run = lmdb_v3_ctx(801, "order_lifecycle", "step");
    let active = lmdb_v3_ctx(802, "order_lifecycle", "step");
    let quarantined = lmdb_v3_ctx(803, "order_lifecycle", "step");
    {
        let a = LmdbParticipantStore::open(base, "a").unwrap();
        let b = LmdbParticipantStore::open(&base.join("."), "b").unwrap();
        let resolver = LmdbTerminalResolverJournal::open(base, "order_lifecycle").unwrap();
        for store in [&a, &b] {
            assert_eq!(
                store
                    .admit_and_record_intent(&run, "start", "saga_started")
                    .unwrap(),
                StoreAdmission::Admitted
            );
        }
        for context in [&run, &active, &quarantined] {
            resolver
                .append(SagaChoreographyEvent::SagaStarted {
                    context: context.clone(),
                    payload: b"original".to_vec(),
                })
                .unwrap();
        }
        for context in [&active, &quarantined] {
            a.admit_and_record_intent(context, "start", "saga_started")
                .unwrap();
        }
        for (context, outcome) in [
            (&run, ParticipantTerminalKind::Completed),
            (&quarantined, ParticipantTerminalKind::Quarantined),
        ] {
            a.append_for_run(
                context,
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: context.saga_type().into(),
                    saga_started_at_millis: context.saga_started_at_millis(),
                    outcome,
                    reason: "terminal".into(),
                    recorded_at_millis: 100,
                },
            )
            .unwrap();
        }
        let terminal = run.clone().with_event_timestamp_millis(100);
        resolver
            .append(SagaChoreographyEvent::SagaCompleted { context: terminal })
            .unwrap();
        resolver
            .append(SagaChoreographyEvent::SagaQuarantined {
                context: quarantined.clone(),
                reason: "uncertain".into(),
                step: "step".into(),
                participant_id: "a".into(),
            })
            .unwrap();
        assert_eq!(a.compact_terminal_detail(1).unwrap(), 1);
        assert_eq!(
            a.read_for_saga_type("order_lifecycle", run.saga_id())
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            b.read_for_saga_type("order_lifecycle", run.saga_id())
                .unwrap()
                .len(),
            3,
            "other participant's active run survives"
        );
        assert_eq!(resolver.compact_terminal_detail(256).unwrap(), 1);
        assert_eq!(
            resolver
                .read_saga_for_type_bounded("order_lifecycle", run.saga_id(), 256)
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            a.prune_resolved_before(100, 1).unwrap(),
            0,
            "cutoff is exclusive"
        );
        assert_eq!(resolver.prune_resolved_before(100, 1).unwrap(), 0);
        assert_eq!(a.prune_resolved_before(101, 1).unwrap(), 1);
        assert_eq!(resolver.prune_resolved_before(101, 1).unwrap(), 1);
        assert!(
            !a.read_for_saga_type("order_lifecycle", active.saga_id())
                .unwrap()
                .is_empty()
        );
        assert!(
            !a.read_for_saga_type("order_lifecycle", quarantined.saga_id())
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            resolver
                .read_saga_for_type_bounded("order_lifecycle", active.saga_id(), 256)
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            resolver
                .read_saga_for_type_bounded("order_lifecycle", quarantined.saga_id(), 256)
                .unwrap()
                .len(),
            2
        );
        drop(a);
        // Dropping one participant must not close the common environment.
        assert_eq!(
            b.admit_and_record_intent(&run, "start", "saga_started")
                .unwrap(),
            StoreAdmission::Duplicate
        );
        resolver.read_all().unwrap();
    }
    assert!(base.join("data.mdb").is_file());
    assert!(!base.join("journal").exists());
    assert!(!base.join("dedupe").exists());
    assert!(!base.join("resolver").exists());
    let a = LmdbParticipantStore::open(base, "a").unwrap();
    let b = LmdbParticipantStore::open(base, "b").unwrap();
    let resolver = LmdbTerminalResolverJournal::open(base, "order_lifecycle").unwrap();
    assert!(
        a.read_for_saga_type("order_lifecycle", run.saga_id())
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        b.read_for_saga_type("order_lifecycle", run.saga_id())
            .unwrap()
            .len(),
        3
    );
    assert!(
        resolver
            .read_saga_for_type_bounded("order_lifecycle", run.saga_id(), 256)
            .unwrap()
            .is_empty()
    );
    let before = a
        .read_for_saga_type("order_lifecycle", active.saga_id())
        .unwrap()
        .last()
        .unwrap()
        .sequence;
    let after = a
        .append_for_run(
            &active,
            ParticipantEvent::StepExecutionStarted {
                attempt: 2,
                started_at_millis: 200,
            },
        )
        .unwrap();
    assert!(
        after > before,
        "maintenance never resets sequence allocation"
    );
}

#[test]
fn accepted_step_and_compensation_renewals_survive_v3_reopen_without_payload_duplication() {
    use icanact_saga_choreography::durability::{
        recover_participant_startup_for_saga_type, recover_participants_startup,
    };
    use icanact_saga_choreography::{
        AcceptedStepPolicy, AcceptedStepTimeoutOutcome, StepExecutionId,
    };
    let temp = tempfile::tempdir().unwrap();
    let now = SagaContext::now_millis();
    let step = lmdb_v3_ctx(901, "renewals", "work");
    let undo = lmdb_v3_ctx(902, "renewals", "work");
    let forward_id = StepExecutionId::new("forward");
    let undo_id = StepExecutionId::new("undo");
    let payload = vec![7; 4096];
    let compensation = vec![9; 4096];
    let forward_deadline;
    let undo_deadline = now + 90_000;
    {
        let mut actor = LmdbParticipant {
            saga: SagaParticipantSupport::new(
                LmdbParticipantStore::open(temp.path(), "work").unwrap(),
            ),
        };
        actor
            .accept_step(
                step.clone(),
                "worker".into(),
                forward_id.clone(),
                AcceptedStepPolicy::try_new(
                    std::time::Duration::from_secs(60),
                    std::time::Duration::from_secs(180),
                    AcceptedStepTimeoutOutcome::QuarantineSaga,
                )
                .expect("valid policy"),
                payload.clone(),
                compensation.clone(),
                now,
            )
            .unwrap();
        let old = actor
            .saga
            .accepted_step_for_type("renewals", step.saga_id())
            .unwrap()
            .deadline_at_millis;
        forward_deadline = old + 30_000;
        let heartbeat = actor
            .accepted_step("renewals", step.saga_id(), forward_id.clone())
            .progress(old - 30_000)
            .unwrap();
        assert!(
            matches!(heartbeat, SagaChoreographyEvent::StepAccepted { deadline_at_millis, .. } if deadline_at_millis == forward_deadline)
        );
        actor
            .saga
            .store()
            .append_batch_for_run(
                &undo,
                vec![
                    ParticipantEvent::ParticipantRunRecorded {
                        saga_type: undo.saga_type().into(),
                        saga_started_at_millis: undo.saga_started_at_millis(),
                        recorded_at_millis: now,
                    },
                    ParticipantEvent::CompensationRequestRecorded {
                        context: undo.clone(),
                        failed_step: "work".into(),
                        reason: "rollback".into(),
                        failure: icanact_saga_choreography::SagaFailureDetails::new(
                            "work", "worker", None, "rollback", now,
                        ),
                        steps_to_compensate: vec!["work".into()],
                        requested_at_millis: now,
                    },
                    ParticipantEvent::AcceptedCompensationRecorded {
                        context: undo.clone(),
                        participant_id: "worker".into(),
                        execution_id: undo_id.clone(),
                        saga_input: payload.clone(),
                        compensation_data: compensation.clone(),
                        idle_timeout_millis: 60_000,
                        hard_timeout_millis: 180_000,
                        accepted_at_millis: now,
                        deadline_at_millis: now + 60_000,
                        hard_deadline_at_millis: now + 180_000,
                    },
                ],
            )
            .unwrap();
        recover_participant_startup_for_saga_type(&mut actor.saga, "work", "renewals").unwrap();
        let heartbeat = actor
            .accepted_compensation("renewals", undo.saga_id(), undo_id.clone())
            .progress(now + 30_000)
            .unwrap();
        assert!(
            matches!(heartbeat, SagaChoreographyEvent::CompensationAccepted { deadline_at_millis, .. } if deadline_at_millis == undo_deadline)
        );
        for (context, execution, is_compensation) in
            [(&step, &forward_id, false), (&undo, &undo_id, true)]
        {
            let rows = actor
                .saga
                .store()
                .read_for_saga_type("renewals", context.saga_id())
                .unwrap();
            assert_eq!(
                rows.iter()
                    .filter(|row| matches!(
                        row.event,
                        ParticipantEvent::AcceptedStepRecorded { .. }
                            | ParticipantEvent::AcceptedCompensationRecorded { .. }
                    ))
                    .count(),
                1
            );
            assert_eq!(rows.iter().filter(|row| matches!(&row.event, ParticipantEvent::AcceptedDeadlineRenewed { context: recorded, execution_id, is_compensation: phase, .. }
                if recorded.saga_started_at_millis() == context.saga_started_at_millis() && execution_id == execution && *phase == is_compensation)).count(), 1);
        }
    }
    let mut support =
        SagaParticipantSupport::new(LmdbParticipantStore::open(temp.path(), "work").unwrap());
    let wrong = recover_participants_startup(&mut support, &[("other", "renewals")]);
    assert!(wrong.is_err(), "{wrong:?}");
    for context in [&step, &undo] {
        assert!(
            support
                .saga_state_for_type("renewals", context.saga_id())
                .is_none()
        );
    }
    let replay = recover_participants_startup(&mut support, &[("work", "renewals")]).unwrap();
    assert!(replay.iter().any(|event| matches!(event, SagaChoreographyEvent::StepAccepted { execution_id, deadline_at_millis, .. }
        if execution_id == &forward_id && *deadline_at_millis == forward_deadline)));
    assert!(replay.iter().any(|event| matches!(event, SagaChoreographyEvent::CompensationAccepted { execution_id, deadline_at_millis, .. }
        if execution_id == &undo_id && *deadline_at_millis == undo_deadline)));
    assert!(
        !replay
            .iter()
            .any(|event| matches!(event, SagaChoreographyEvent::SagaQuarantined { .. }))
    );
    let forward = support
        .accepted_step_for_type("renewals", step.saga_id())
        .unwrap();
    assert_eq!(forward.deadline_at_millis, forward_deadline);
    assert_eq!(forward.saga_input, payload);
    assert_eq!(forward.compensation_data, compensation);
    let recovered_undo = support
        .accepted_compensation_for_type("renewals", undo.saga_id())
        .unwrap();
    assert_eq!(recovered_undo.deadline_at_millis, undo_deadline);
    assert_eq!(recovered_undo.hard_deadline_at_millis, now + 180_000);
    assert_eq!(recovered_undo.saga_input, payload);
    assert_eq!(recovered_undo.compensation_data, compensation);
}
