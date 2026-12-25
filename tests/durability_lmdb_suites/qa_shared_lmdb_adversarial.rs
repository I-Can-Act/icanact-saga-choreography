//! Dedicated adversarial QA & stress regression suite for the shared-LMDB v4 subsystem.
#![cfg(feature = "lmdb")]

use std::sync::{Arc, Barrier};
use std::thread;

use icanact_saga_choreography::durability::{
    RecoveryCollectionError, recover_participants_startup,
};
use icanact_saga_choreography::resolver::TERMINAL_RESOLVER_STEP;
use icanact_saga_choreography::state::ParticipantAdmission;
use icanact_saga_choreography::storage::{
    JournalEntry, ParticipantEvent, ParticipantForwardOutcome, ParticipantTerminalKind,
    StoreAdmission,
};
use icanact_saga_choreography::*;

define_saga_workflow_contract! {
    struct OrdersLmdbContract {
        saga_type: "orders_lmdb",
        first_step: step_a,
        failure_authority: any,
        success_criteria: all_of [step_a],
        overall_timeout_ms: 30_000,
        stalled_timeout_ms: 10_000,
        steps: {
            step_a => { participant: "p-a", depends_on: on_start }
        }
    }
}

define_saga_workflow_contract! {
    struct RefundsLmdbContract {
        saga_type: "refunds_lmdb",
        first_step: step_a,
        failure_authority: any,
        success_criteria: all_of [step_a],
        overall_timeout_ms: 30_000,
        stalled_timeout_ms: 10_000,
        steps: {
            step_a => { participant: "p-a", depends_on: on_start }
        }
    }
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

// ---------------------------------------------------------------------------
// SLMDB-01: Concurrent shared-dir open/drop + participant + resolver traffic
// ---------------------------------------------------------------------------

#[test]
fn slmdb01_concurrent_shared_dir_open_drop_read_write_compact_and_prune_stress() {
    let dir = tempfile::tempdir().unwrap();
    let base_path = dir.path().to_path_buf();

    // Seed with an explicit 64 MiB map size and verify concurrent late openers
    // (both participant and resolver handles) never trigger DBI open races or
    // close the environment while sibling handles are active.
    let anchor = LmdbParticipantStore::open_with_options(
        &base_path,
        "anchor",
        LmdbOpenOptions::new(64 * 1024 * 1024),
    )
    .unwrap();

    let barrier = Arc::new(Barrier::new(8));
    thread::scope(|scope| {
        // 3 concurrent participant workers
        for worker_idx in 0..3u64 {
            let path = base_path.clone();
            let gate = Arc::clone(&barrier);
            scope.spawn(move || {
                let p_name = format!("participant-{worker_idx}");
                let store = LmdbParticipantStore::open(&path, &p_name).unwrap();
                gate.wait();
                for i in 0..40u64 {
                    let saga_id = SagaId::new(worker_idx * 1_000 + i + 1);
                    let ctx = SagaContext::try_new_root(saga_id, "wf_shared", "step_a").unwrap();
                    assert_eq!(
                        store
                            .admit_and_record_intent(&ctx, "forward", "saga_started")
                            .unwrap(),
                        StoreAdmission::Admitted
                    );
                    assert!(store.check_and_mark_for_run(&ctx, "effect-1").unwrap());
                    assert!(!store.check_and_mark_for_run(&ctx, "effect-1").unwrap());
                    store
                        .append_for_run(
                            &ctx,
                            ParticipantEvent::ParticipantTerminalRecorded {
                                saga_type: ctx.saga_type().into(),
                                saga_started_at_millis: ctx.saga_started_at_millis(),
                                outcome: ParticipantTerminalKind::Completed,
                                reason: "ok".into(),
                                recorded_at_millis: ctx.saga_started_at_millis() + 5,
                            },
                        )
                        .unwrap();
                    if i % 8 == 0 {
                        let _ = store.compact_terminal_detail(16).unwrap();
                    }
                    if i % 16 == 0 {
                        let _ = store.read_for_saga_type("wf_shared", saga_id).unwrap();
                    }
                }
            });
        }

        // 2 concurrent type-scoped resolver workers
        for (wf_idx, wf_type) in ["orders_lmdb", "refunds_lmdb"].into_iter().enumerate() {
            let path = base_path.clone();
            let gate = Arc::clone(&barrier);
            scope.spawn(move || {
                let journal = LmdbTerminalResolverJournal::open(&path, wf_type).unwrap();
                gate.wait();
                for i in 0..40u64 {
                    let saga_id = SagaId::new((wf_idx as u64 + 10) * 1_000 + i + 1);
                    let ctx = SagaContext::try_new_root(saga_id, wf_type, "step_a").unwrap();
                    journal
                        .append(SagaChoreographyEvent::SagaStarted {
                            context: ctx.clone(),
                            payload: vec![1, 2, 3],
                        })
                        .unwrap();
                    journal
                        .append(SagaChoreographyEvent::SagaCompleted {
                            context: resolver_ctx(&ctx),
                        })
                        .unwrap();
                    if i % 10 == 0 {
                        let _ = journal.compact_terminal_detail(16).unwrap();
                    }
                }
                journal.compact_terminal_detail(256).unwrap();
                assert_eq!(journal.read_all().unwrap().len(), 40);
            });
        }

        // 3 concurrent open/read/drop churn workers exercising DBI cache & refcounting
        for churn_idx in 0..3u64 {
            let path = base_path.clone();
            let gate = Arc::clone(&barrier);
            scope.spawn(move || {
                gate.wait();
                for round in 0..30u64 {
                    let p =
                        LmdbParticipantStore::open(&path, &format!("churn-{churn_idx}-{round}"))
                            .unwrap();
                    assert!(p.unresolved_saga_ids().unwrap().is_empty());
                    let r =
                        LmdbTerminalResolverJournal::open(&path, &format!("churn_wf_{churn_idx}"))
                            .unwrap();
                    let mut visited = 0usize;
                    r.visit_unresolved_runs_for_saga_type(
                        &format!("churn_wf_{churn_idx}"),
                        &mut |_| {
                            visited += 1;
                            Ok(())
                        },
                    )
                    .unwrap();
                    assert_eq!(visited, 0);
                    drop((r, p));
                }
            });
        }
    });

    drop(anchor);
    // Reopen cleanly after all handles dropped.
    let reopened = LmdbTerminalResolverJournal::open(&base_path, "orders_lmdb").unwrap();
    assert_eq!(reopened.read_all().unwrap().len(), 40);
}

// ---------------------------------------------------------------------------
// SLMDB-02: Interleaved multi-workflow implicit events & legacy fail-closed
// ---------------------------------------------------------------------------

struct ProbeActor<S: ParticipantStore> {
    saga: SagaParticipantSupport<S>,
}

impl<S: ParticipantStore> HasSagaParticipantSupport for ProbeActor<S> {
    type Store = S;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

#[test]
fn slmdb02_multi_workflow_same_saga_id_interleaved_implicit_events_stay_isolated() {
    let dir = tempfile::tempdir().unwrap();
    let shared_id = SagaId::new(42);
    let ctx_a = SagaContext::try_new_root(shared_id, "wf_alpha", "shared_step").unwrap();
    let ctx_b = SagaContext::try_new_root(shared_id, "wf_beta", "shared_step").unwrap();

    {
        let store = LmdbParticipantStore::open_with_options(
            dir.path(),
            "multi-wf-actor",
            LmdbOpenOptions::new(32 * 1024 * 1024),
        )
        .unwrap();
        // 1. wf_alpha admits and records open forward intent (seqs 1..=3).
        assert_eq!(
            store
                .admit_and_record_intent(&ctx_a, "forward", "saga_started")
                .unwrap(),
            StoreAdmission::Admitted
        );
        // 2. wf_beta admits on the SAME SagaId(42) and completes cleanly (seqs 4..=8).
        assert_eq!(
            store
                .admit_and_record_intent(&ctx_b, "forward", "saga_started")
                .unwrap(),
            StoreAdmission::Admitted
        );
        store
            .append_for_run(
                &ctx_b,
                ParticipantEvent::ParticipantForwardOutcomeRecorded {
                    outcome: ParticipantForwardOutcome {
                        context: ctx_b.clone(),
                        saga_input: vec![],
                        output: b"beta-ok".to_vec(),
                        compensation_data: vec![],
                        effect: None,
                        receipt: None,
                        recorded_at_millis: ctx_b.saga_started_at_millis() + 5,
                    },
                },
            )
            .unwrap();
        store
            .append_for_run(
                &ctx_b,
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: ctx_b.saga_type().into(),
                    saga_started_at_millis: ctx_b.saga_started_at_millis(),
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "beta done".into(),
                    recorded_at_millis: ctx_b.saga_started_at_millis() + 10,
                },
            )
            .unwrap();

        // 3. wf_alpha NOW appends an implicit Quarantined row at seq 9 (AFTER wf_beta's
        // ParticipantRunRecorded!). In `store.read(42)`, seq 9 must stay grouped with
        // wf_alpha and NEVER get attributed to wf_beta!
        store
            .append_for_run(
                &ctx_a,
                ParticipantEvent::Quarantined {
                    reason: "alpha hardware fault".into(),
                    quarantined_at_millis: ctx_a.saga_started_at_millis() + 20,
                },
            )
            .unwrap();
    }

    let store = LmdbParticipantStore::open_with_options(
        dir.path(),
        "multi-wf-actor",
        LmdbOpenOptions::new(32 * 1024 * 1024),
    )
    .unwrap();
    let mut support = SagaParticipantSupport::new(store);
    let recovered = recover_participants_startup(
        &mut support,
        &[("shared_step", "wf_alpha"), ("shared_step", "wf_beta")],
    )
    .unwrap();

    // wf_alpha must emit SagaQuarantined; wf_beta completed cleanly and must NOT quarantine!
    assert_eq!(
        recovered.len(),
        1,
        "unexpected recovery output: {recovered:?}"
    );
    assert!(matches!(
        &recovered[0],
        SagaChoreographyEvent::SagaQuarantined { context, reason, .. }
            if context.saga_type() == "wf_alpha"
                && context.saga_id() == shared_id
                && reason.contains("alpha hardware fault")
    ));
}

#[test]
fn slmdb02_legacy_untyped_row_coexisting_with_typed_run_fails_closed() {
    use shared_lmdb::heed::EnvOpenOptions;
    use shared_lmdb::heed::types::{Bytes, Str};

    let dir = tempfile::tempdir().unwrap();
    let id = SagaId::new(99);
    let participant = "legacy-probe";
    let p_hex = hex_encode(participant);
    {
        let _store = LmdbParticipantStore::open_with_options(
            dir.path(),
            participant,
            LmdbOpenOptions::new(32 * 1024 * 1024),
        )
        .unwrap();
    }

    // Inject a legacy untyped execution row (`saga_type == ""`) at sequence 1 and clear the
    // cached flag so reopening discovers it and fails closed alongside the later typed run.
    {
        let env = unsafe {
            EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(16)
                .map_size(32 * 1024 * 1024)
                .open(dir.path())
                .unwrap()
        };
        let mut txn = env.write_txn().unwrap();
        let meta = env
            .open_database::<Str, Str>(&txn, Some("meta"))
            .unwrap()
            .unwrap();
        let runs = env
            .open_database::<Str, Bytes>(&txn, Some("participant_runs"))
            .unwrap()
            .unwrap();
        let events = env
            .open_database::<Str, Bytes>(&txn, Some("participant_events"))
            .unwrap()
            .unwrap();
        let legacy_run = format!("{p_hex}:{:020}::00000000000000000000:", id.get());
        let legacy_event = format!("{legacy_run}00000000000000000001");
        let entry = JournalEntry {
            sequence: 1,
            event: ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 50,
            },
            recorded_at_millis: 50,
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&entry).unwrap();
        runs.put(&mut txn, &legacy_run, &[]).unwrap();
        events.put(&mut txn, &legacy_event, &bytes).unwrap();
        meta.put(&mut txn, &format!("participant:{p_hex}:next_sequence"), "2")
            .unwrap();
        meta.delete(&mut txn, &format!("participant:{p_hex}:has_legacy_untyped"))
            .unwrap();
        txn.commit().unwrap();
    }

    let store = LmdbParticipantStore::open_with_options(
        dir.path(),
        participant,
        LmdbOpenOptions::new(32 * 1024 * 1024),
    )
    .unwrap();
    let typed_ctx = SagaContext::try_new_root(id, "orders_lmdb", "step_a").unwrap();
    store
        .append_for_run(
            &typed_ctx,
            ParticipantEvent::ParticipantRunRecorded {
                saga_type: typed_ctx.saga_type().into(),
                saga_started_at_millis: typed_ctx.saga_started_at_millis(),
                recorded_at_millis: typed_ctx.saga_started_at_millis(),
            },
        )
        .unwrap();
    let actor = ProbeActor {
        saga: SagaParticipantSupport::new(store),
    };
    let next_ctx = SagaContext::try_new_root(id, "orders_lmdb", "step_a").unwrap();
    assert_eq!(
        actor.inspect_participant_event_strict(&next_ctx).unwrap(),
        ParticipantAdmission::LegacyHistory
    );

    let mut support = actor.saga;
    let err = recover_participants_startup(&mut support, &[("step_a", "orders_lmdb")]).unwrap_err();
    assert!(matches!(
        err,
        RecoveryCollectionError::ReadSaga { saga_id, .. } if saga_id == id
    ));
}

// ---------------------------------------------------------------------------
// SLMDB-03: Tag-17 reconciliation evidence attribution & compaction/prune guard
// ---------------------------------------------------------------------------

#[test]
fn slmdb03_tag17_reconciliation_evidence_survives_compaction_and_pruning() {
    let dir = tempfile::tempdir().unwrap();
    let store = LmdbParticipantStore::open_with_options(
        dir.path(),
        "tag17-guard",
        LmdbOpenOptions::new(32 * 1024 * 1024),
    )
    .unwrap();
    let id = SagaId::new(515);
    let ctx = SagaContext::try_new_root(id, "orders_lmdb", "step_a").unwrap();
    store
        .admit_and_record_intent(&ctx, "forward", "saga_started")
        .unwrap();
    // Suppose an ordinary terminal was written, and then late tag-17 effect
    // reconciliation evidence arrived before quarantine tombstone.
    store
        .append_for_run(
            &ctx,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: ctx.saga_type().into(),
                saga_started_at_millis: ctx.saga_started_at_millis(),
                outcome: ParticipantTerminalKind::Failed,
                reason: "ordinary fail".into(),
                recorded_at_millis: ctx.saga_started_at_millis() + 5,
            },
        )
        .unwrap();
    store
        .append_for_run(
            &ctx,
            ParticipantEvent::ParticipantEffectReconciliationEvidence {
                context: ctx.clone(),
                output: b"out".to_vec(),
                compensation_data: b"undo".to_vec(),
                effect: Some("wire_transfer".into()),
                receipt: Some("wire-rcpt-515".into()),
                reason: "late proof failure".into(),
                recorded_at_millis: ctx.saga_started_at_millis() + 10,
            },
        )
        .unwrap();

    // Neither detail compaction nor age pruning with u64::MAX cutoff may erase tag-17 evidence!
    assert_eq!(store.compact_terminal_detail(256).unwrap(), 0);
    assert_eq!(store.prune_resolved_before(u64::MAX, 256).unwrap(), 0);
    assert_eq!(store.unresolved_saga_ids().unwrap(), vec![id]);

    let actor = ProbeActor {
        saga: SagaParticipantSupport::new(store),
    };
    let evidence = actor.participant_run_evidence_strict(&ctx).unwrap();
    assert!(evidence.needs_reconciliation);
    assert_eq!(
        evidence.reconciliation_receipt.as_deref(),
        Some("wire-rcpt-515")
    );
}

// ---------------------------------------------------------------------------
// SLMDB-04: Distinct unscoped `"r:"` handles & inode aliases refused across types
// ---------------------------------------------------------------------------

#[test]
fn slmdb04_distinct_unscoped_lmdb_handles_and_symlinks_refused_while_scoped_allowed() {
    let dir = tempfile::tempdir().unwrap();
    let real_db = dir.path().join("shared_lmdb");
    std::fs::create_dir_all(&real_db).unwrap();

    #[cfg(unix)]
    let alias_db = {
        let link = dir.path().join("alias_lmdb");
        std::os::unix::fs::symlink(&real_db, &link).unwrap();
        link
    };
    #[cfg(not(unix))]
    let alias_db = real_db.clone();

    let orders_1 = Arc::new(
        LmdbTerminalResolverJournal::open_with_options(
            &real_db,
            "orders_lmdb",
            LmdbOpenOptions::new(32 * 1024 * 1024),
        )
        .unwrap(),
    );
    let orders_2 = Arc::new(LmdbTerminalResolverJournal::open(&alias_db, "orders_lmdb").unwrap());
    assert!(!Arc::ptr_eq(&orders_1, &orders_2));

    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<OrdersLmdbContract>()
        .unwrap();
    bus.register_workflow_contract_provider::<RefundsLmdbContract>()
        .unwrap();
    bus.attach_durable_terminal_resolver_for_contract::<OrdersLmdbContract, _>("r1", orders_1)
        .unwrap();

    // Even though `orders_2` is a separate `Arc` opened through an alias path,
    // it targets the exact same `(inode, "rt:...")` namespace and MUST be refused!
    let err = bus
        .attach_durable_terminal_resolver_for_contract::<RefundsLmdbContract, _>("r2", orders_2)
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("already used by saga_type=orders_lmdb"),
        "expected namespace collision refusal, got: {err}"
    );

    // By contrast, a separate per-saga-type handle (`rt:{hex}:`) on the same directory succeeds!
    let scoped_refunds =
        Arc::new(LmdbTerminalResolverJournal::open(&alias_db, "refunds_lmdb").unwrap());
    // And attempting to append a foreign `orders_lmdb` event directly into `scoped_refunds` fails closed!
    let foreign_ctx = SagaContext::try_new_root(SagaId::new(1), "orders_lmdb", "step_a").unwrap();
    assert!(
        scoped_refunds
            .append(SagaChoreographyEvent::SagaStarted {
                context: foreign_ctx,
                payload: vec![],
            })
            .is_err()
    );

    bus.attach_durable_terminal_resolver_for_contract::<RefundsLmdbContract, _>(
        "r2",
        scoped_refunds,
    )
    .unwrap();

    // A directory containing legacy unscoped `"r:"` metadata must be refused by `open`.
    let legacy_dir = dir.path().join("legacy_r");
    {
        use shared_lmdb::heed::EnvOpenOptions;
        use shared_lmdb::heed::types::Str;
        drop(LmdbParticipantStore::open(&legacy_dir, "seed").unwrap());
        let env = unsafe {
            EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(16)
                .map_size(1024 * 1024 * 1024)
                .open(&legacy_dir)
                .unwrap()
        };
        let mut txn = env.write_txn().unwrap();
        let meta = env
            .open_database::<Str, Str>(&txn, Some("meta"))
            .unwrap()
            .unwrap();
        meta.put(&mut txn, "resolver:r:next_sequence", "2").unwrap();
        txn.commit().unwrap();
    }
    assert!(LmdbTerminalResolverJournal::open(&legacy_dir, "orders_lmdb").is_err());
}

// ---------------------------------------------------------------------------
// SLMDB-05: Pre-open validation, overlong sibling marker skip & high-water monotonicity
// ---------------------------------------------------------------------------

#[test]
fn slmdb05_pre_open_validation_overlong_marker_skip_and_post_prune_high_water() {
    let dir = tempfile::tempdir().unwrap();
    let invalid_dir = dir.path().join("must_not_be_created");

    // Empty and >100-byte participant keys fail BEFORE creating directories or data.mdb.
    assert!(LmdbParticipantStore::open(&invalid_dir, "").is_err());
    assert!(LmdbParticipantStore::open(&invalid_dir, &"p".repeat(101)).is_err());
    assert!(!invalid_dir.exists());

    // Overlong sibling run under same SagaId must not roll back valid `remove_processed`.
    let db_dir = dir.path().join("valid_db");
    let store = LmdbParticipantStore::open_with_options(
        &db_dir,
        "p",
        LmdbOpenOptions::new(32 * 1024 * 1024),
    )
    .unwrap();
    let id = SagaId::new(808);
    let short_run = SagaContext::try_new_root(id, "short_wf", "step_a").unwrap();
    assert!(SagaContext::try_new_root(id, "x".repeat(101).as_str(), "step_a").is_err());
    #[cfg(feature = "test-harness")]
    {
        let overlong_run = SagaContext::from_parts_unchecked(
            id,
            "x".repeat(101),
            "step_a",
            id.get(),
            1,
            1,
            0,
            0,
            PeerId::default(),
            SagaContext::next_run_start_millis(),
            SagaContext::now_millis(),
        );
        assert!(
            store
                .admit_and_record_intent(&overlong_run, "fwd", "saga_started")
                .is_err()
        );
    }
    let max_type = "x".repeat(100);
    let long_run = SagaContext::try_new_root(id, max_type.as_str(), "step_a").unwrap();

    store
        .admit_and_record_intent(&short_run, "fwd", "saga_started")
        .unwrap();
    store
        .admit_and_record_intent(&long_run, "fwd", "saga_started")
        .unwrap();

    // 36-byte UUID marker succeeds on both `short_run` and `long_run` via SHA-256 key compaction;
    // dedupe keys exceeding 4096 bytes are rejected before LMDB write.
    let uuid_marker = "550e8400-e29b-41d4-a716-446655440000";
    assert!(
        store
            .check_and_mark_for_run(&short_run, uuid_marker)
            .unwrap()
    );
    assert!(
        store
            .check_and_mark_for_run(&long_run, uuid_marker)
            .unwrap()
    );
    assert!(
        !store
            .check_and_mark_for_run(&long_run, uuid_marker)
            .unwrap()
    );
    assert!(
        store
            .check_and_mark_for_run(&long_run, &"k".repeat(4097))
            .is_err()
    );

    // `remove_processed_for_run` removes the marker for each scoped run cleanly!
    store
        .remove_processed_for_run(&short_run, uuid_marker)
        .unwrap();
    store
        .remove_processed_for_run(&long_run, uuid_marker)
        .unwrap();
    assert!(
        store
            .check_and_mark_for_run(&short_run, uuid_marker)
            .unwrap()
    );
    assert!(
        store
            .check_and_mark_for_run(&long_run, uuid_marker)
            .unwrap()
    );

    // High-water mark must remain monotonic across full pruning and reopen!
    let hw_before = store.max_run_start_millis().unwrap();
    assert!(hw_before >= long_run.saga_started_at_millis());
    store.prune_for_saga_type("short_wf", id).unwrap();
    store.prune_for_saga_type(max_type.as_str(), id).unwrap();
    assert_eq!(store.max_run_start_millis().unwrap(), hw_before);
    drop(store);

    let reopened = LmdbParticipantStore::open_with_options(
        &db_dir,
        "p",
        LmdbOpenOptions::new(32 * 1024 * 1024),
    )
    .unwrap();
    assert_eq!(reopened.max_run_start_millis().unwrap(), hw_before);
}

// ---------------------------------------------------------------------------
// SLMDB-06..11: Regressions for Shared-LMDB & compaction fixes
// ---------------------------------------------------------------------------

fn hex_encode(s: &str) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(s.len() * 2);
    for b in s.as_bytes() {
        write!(out, "{b:02x}").unwrap();
    }
    out
}

fn sample_failure(step: &str) -> SagaFailureDetails {
    SagaFailureDetails::new(step, "p-b", None, "boom", 1)
}

struct CompensatingProbeActor<S: ParticipantStore> {
    saga: SagaParticipantSupport<S>,
    compensate_calls: usize,
}

impl<S: ParticipantStore> HasSagaParticipantSupport for CompensatingProbeActor<S> {
    type Store = S;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl<S: ParticipantStore> SagaParticipant for CompensatingProbeActor<S> {
    fn step_name(&self) -> &str {
        "step_a"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["orders_lmdb"]
    }
    fn execute_step(
        &mut self,
        _context: &SagaContext,
        _input: &[u8],
    ) -> Result<StepOutput, StepError> {
        Ok(StepOutput::Completed {
            output: b"ok".to_vec(),
            compensation_data: b"undo".to_vec(),
        })
    }
    fn compensate_step(
        &mut self,
        _context: &SagaContext,
        _data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        self.compensate_calls += 1;
        Ok(CompensationOutput::Completed)
    }
}

fn assert_compact_preserves_failed_undo_and_compacts_completed<S: ParticipantStore>(store: S) {
    let ok_id = SagaId::new(601);
    let ok_ctx = SagaContext::try_new_root(ok_id, "orders_lmdb", "step_a").unwrap();
    store
        .admit_and_record_intent(&ok_ctx, "forward", "saga_started")
        .unwrap();
    store
        .append_for_run(
            &ok_ctx,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: ok_ctx.saga_type().into(),
                saga_started_at_millis: ok_ctx.saga_started_at_millis(),
                outcome: ParticipantTerminalKind::Completed,
                reason: "done".into(),
                recorded_at_millis: ok_ctx.saga_started_at_millis() + 5,
            },
        )
        .unwrap();

    let fail_id = SagaId::new(602);
    let fail_ctx = SagaContext::try_new_root(fail_id, "orders_lmdb", "step_a").unwrap();
    store
        .admit_and_record_intent(&fail_ctx, "forward", "saga_started")
        .unwrap();
    store
        .append_for_run(
            &fail_ctx,
            ParticipantEvent::CompensationRequestRecorded {
                context: fail_ctx.clone(),
                failed_step: "step_b".into(),
                reason: "boom".into(),
                failure: sample_failure("step_b"),
                steps_to_compensate: vec!["step_a".into()],
                requested_at_millis: fail_ctx.saga_started_at_millis() + 2,
            },
        )
        .unwrap();
    store
        .append_for_run(
            &fail_ctx,
            ParticipantEvent::CompensationCompleted {
                completed_at_millis: fail_ctx.saga_started_at_millis() + 3,
            },
        )
        .unwrap();
    store
        .append_for_run(
            &fail_ctx,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: fail_ctx.saga_type().into(),
                saga_started_at_millis: fail_ctx.saga_started_at_millis(),
                outcome: ParticipantTerminalKind::Failed,
                reason: "rolled back".into(),
                recorded_at_millis: fail_ctx.saga_started_at_millis() + 4,
            },
        )
        .unwrap();

    assert!(store.compact_terminal_detail(256).unwrap() > 0);

    // Completed run compacts to exactly 1 fence row.
    let ok_rows = store.read_for_saga_type("orders_lmdb", ok_id).unwrap();
    assert_eq!(ok_rows.len(), 1);
    assert!(matches!(
        ok_rows[0].event,
        ParticipantEvent::ParticipantTerminalRecorded {
            outcome: ParticipantTerminalKind::Completed,
            ..
        }
    ));

    // Failed run preserves [CompensationCompleted, ParticipantTerminalRecorded(Failed)].
    let fail_rows = store.read_for_saga_type("orders_lmdb", fail_id).unwrap();
    assert_eq!(fail_rows.len(), 2, "unexpected fail rows: {fail_rows:?}");
    assert!(matches!(
        fail_rows[0].event,
        ParticipantEvent::CompensationCompleted { .. }
    ));
    assert!(matches!(
        fail_rows[1].event,
        ParticipantEvent::ParticipantTerminalRecorded {
            outcome: ParticipantTerminalKind::Failed,
            ..
        }
    ));

    let mut actor = CompensatingProbeActor {
        saga: SagaParticipantSupport::new(store),
        compensate_calls: 0,
    };
    assert_eq!(
        actor.inspect_participant_event_strict(&fail_ctx).unwrap(),
        ParticipantAdmission::TerminalReplay {
            outcome: ParticipantTerminalKind::Failed,
        }
    );
    let evidence = actor.participant_run_evidence_strict(&fail_ctx).unwrap();
    assert!(evidence.undo_completed);

    // Duplicate CompensationRequested on a compacted Failed run never re-runs undo
    // (admit_event drops TerminalReplay for non-SagaQuarantined events; resend of
    // CompensationCompleted runs when ParticipantTerminalRecorded(Failed) is absent).
    let mut emitted = Vec::new();
    SagaIngress::sync_participant(
        &mut actor,
        SagaChoreographyEvent::CompensationRequested {
            context: fail_ctx.clone(),
            failed_step: "step_b".into(),
            reason: "retry".into(),
            failure: sample_failure("step_b"),
            steps_to_compensate: vec!["step_a".into()],
        },
    )
    .on_emitted(|_, ev| emitted.push(ev.clone()))
    .detached()
    .apply();
    assert_eq!(actor.compensate_calls, 0);
    assert!(emitted.is_empty());

    // Age pruning deletes all rows for both runs.
    let store = actor.saga.store();
    assert!(store.prune_resolved_before(u64::MAX, 256).unwrap() > 0);
    assert!(
        store
            .read_for_saga_type("orders_lmdb", ok_id)
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .read_for_saga_type("orders_lmdb", fail_id)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn slmdb06_compact_terminal_detail_preserves_failed_undo_proof_and_resends_duplicate() {
    assert_compact_preserves_failed_undo_and_compacts_completed(InMemoryParticipantStore::new());

    let dir = tempfile::tempdir().unwrap();
    let store = LmdbParticipantStore::open_with_options(
        dir.path(),
        "compact-proof",
        LmdbOpenOptions::new(32 * 1024 * 1024),
    )
    .unwrap();
    assert_compact_preserves_failed_undo_and_compacts_completed(store);
}

fn assert_multibatch_compaction_holds_back_run_identity<S: ParticipantStore>(store: S) {
    let id = SagaId::new(701);
    let ctx = SagaContext::try_new_root(id, "orders_lmdb", "step_a").unwrap();
    let mut events = Vec::with_capacity(262);
    events.push(ParticipantEvent::ParticipantRunRecorded {
        saga_type: ctx.saga_type().into(),
        saga_started_at_millis: ctx.saga_started_at_millis(),
        recorded_at_millis: ctx.saga_started_at_millis(),
    });
    for attempt in 1..=260u32 {
        events.push(ParticipantEvent::StepExecutionStarted {
            attempt,
            started_at_millis: ctx.saga_started_at_millis() + u64::from(attempt),
        });
    }
    events.push(ParticipantEvent::ParticipantTerminalRecorded {
        saga_type: ctx.saga_type().into(),
        saga_started_at_millis: ctx.saga_started_at_millis(),
        outcome: ParticipantTerminalKind::Completed,
        reason: "done".into(),
        recorded_at_millis: ctx.saga_started_at_millis() + 300,
    });
    store.append_batch_for_run(&ctx, events).unwrap();
    assert_eq!(
        store.read_for_saga_type("orders_lmdb", id).unwrap().len(),
        262
    );

    // Batch 1 deletes 256 rows (returns 1 compacted run), leaving ParticipantRunRecorded + 4 started + 1 terminal fence.
    assert_eq!(store.compact_terminal_detail(256).unwrap(), 1);
    let mid = store.read_for_saga_type("orders_lmdb", id).unwrap();
    assert_eq!(mid.len(), 6);
    assert!(matches!(
        mid[0].event,
        ParticipantEvent::ParticipantRunRecorded { .. }
    ));
    let actor = ProbeActor {
        saga: SagaParticipantSupport::new(store),
    };
    assert_ne!(
        actor.inspect_participant_event_strict(&ctx).unwrap(),
        ParticipantAdmission::LegacyHistory
    );

    // Batch 2 removes the remaining 5 deletable rows (including ParticipantRunRecorded).
    let store = actor.saga.store();
    assert_eq!(store.compact_terminal_detail(256).unwrap(), 1);
    let final_rows = store.read_for_saga_type("orders_lmdb", id).unwrap();
    assert_eq!(final_rows.len(), 1);
    assert!(matches!(
        final_rows[0].event,
        ParticipantEvent::ParticipantTerminalRecorded {
            outcome: ParticipantTerminalKind::Completed,
            ..
        }
    ));
}

#[test]
fn slmdb07_multibatch_detail_compaction_preserves_run_identity_until_final_batch() {
    assert_multibatch_compaction_holds_back_run_identity(InMemoryParticipantStore::new());

    let dir = tempfile::tempdir().unwrap();
    let store = LmdbParticipantStore::open_with_options(
        dir.path(),
        "multibatch-compact",
        LmdbOpenOptions::new(32 * 1024 * 1024),
    )
    .unwrap();
    assert_multibatch_compaction_holds_back_run_identity(store);
}

#[test]
fn slmdb08_prune_prefix_sweeps_orphaned_unresolved_entries() {
    use shared_lmdb::heed::EnvOpenOptions;
    use shared_lmdb::heed::types::{Bytes, Str};

    let dir = tempfile::tempdir().unwrap();
    let id = SagaId::new(812);
    let participant = "sweep-actor";
    let p_hex = hex_encode(participant);
    let orders_orphan = format!(
        "{p_hex}:{:020}:{}:{:020}:",
        id.get(),
        hex_encode("orders_lmdb"),
        11
    );
    let refunds_orphan = format!(
        "{p_hex}:{:020}:{}:{:020}:",
        id.get(),
        hex_encode("refunds_lmdb"),
        12
    );

    {
        let store = LmdbParticipantStore::open_with_options(
            dir.path(),
            participant,
            LmdbOpenOptions::new(32 * 1024 * 1024),
        )
        .unwrap();
        let ctx = SagaContext::try_new_root(id, "orders_lmdb", "step_a").unwrap();
        store
            .admit_and_record_intent(&ctx, "forward", "saga_started")
            .unwrap();
    }

    {
        let env = unsafe {
            EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(16)
                .map_size(32 * 1024 * 1024)
                .open(dir.path())
                .unwrap()
        };
        let mut txn = env.write_txn().unwrap();
        let unresolved = env
            .open_database::<Str, Bytes>(&txn, Some("participant_unresolved"))
            .unwrap()
            .unwrap();
        unresolved.put(&mut txn, &orders_orphan, &[]).unwrap();
        unresolved.put(&mut txn, &refunds_orphan, &[]).unwrap();
        txn.commit().unwrap();
    }

    let store = LmdbParticipantStore::open_with_options(
        dir.path(),
        participant,
        LmdbOpenOptions::new(32 * 1024 * 1024),
    )
    .unwrap();
    // Pruning orders_lmdb clears its orphaned unresolved row while leaving refunds_lmdb intact.
    store.prune_for_saga_type("orders_lmdb", id).unwrap();
    drop(store);

    {
        let env = unsafe {
            EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(16)
                .map_size(32 * 1024 * 1024)
                .open(dir.path())
                .unwrap()
        };
        let txn = env.read_txn().unwrap();
        let unresolved = env
            .open_database::<Str, Bytes>(&txn, Some("participant_unresolved"))
            .unwrap()
            .unwrap();
        assert!(unresolved.get(&txn, &orders_orphan).unwrap().is_none());
        assert!(unresolved.get(&txn, &refunds_orphan).unwrap().is_some());
    }

    let store = LmdbParticipantStore::open_with_options(
        dir.path(),
        participant,
        LmdbOpenOptions::new(32 * 1024 * 1024),
    )
    .unwrap();
    store.prune_for_saga_type("refunds_lmdb", id).unwrap();
    assert!(store.unresolved_saga_ids().unwrap().is_empty());
    drop(store);

    {
        let env = unsafe {
            EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(16)
                .map_size(32 * 1024 * 1024)
                .open(dir.path())
                .unwrap()
        };
        let txn = env.read_txn().unwrap();
        let unresolved = env
            .open_database::<Str, Bytes>(&txn, Some("participant_unresolved"))
            .unwrap()
            .unwrap();
        assert!(unresolved.get(&txn, &refunds_orphan).unwrap().is_none());
    }
}

#[test]
fn slmdb09_decode_indexed_entry_rejects_multibyte_utf8_split_without_panic() {
    use shared_lmdb::heed::EnvOpenOptions;
    use shared_lmdb::heed::types::{Bytes, Str};

    let dir = tempfile::tempdir().unwrap();
    let id = SagaId::new(909);
    let participant = "utf8-boundary";
    let p_hex = hex_encode(participant);

    {
        let store = LmdbParticipantStore::open_with_options(
            dir.path(),
            participant,
            LmdbOpenOptions::new(32 * 1024 * 1024),
        )
        .unwrap();
        let ctx = SagaContext::try_new_root(id, "orders_lmdb", "step_a").unwrap();
        store
            .admit_and_record_intent(&ctx, "forward", "saga_started")
            .unwrap();
    }

    // Grab valid rkyv entry bytes, then write them under a key where `len - 20`
    // lands in the middle of the 2-byte UTF-8 char 'é'.
    {
        let env = unsafe {
            EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(16)
                .map_size(32 * 1024 * 1024)
                .open(dir.path())
                .unwrap()
        };
        let mut txn = env.write_txn().unwrap();
        let events = env
            .open_database::<Str, Bytes>(&txn, Some("participant_events"))
            .unwrap()
            .unwrap();
        let sample_bytes = events
            .iter(&txn)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .1
            .to_vec();
        let bad_key = format!(
            "{p_hex}:{:020}:{}:é1234567890123456789",
            id.get(),
            hex_encode("orders_lmdb")
        );
        assert!(!bad_key.is_char_boundary(bad_key.len() - 20));
        events.put(&mut txn, &bad_key, &sample_bytes).unwrap();
        txn.commit().unwrap();
    }

    let store = LmdbParticipantStore::open_with_options(
        dir.path(),
        participant,
        LmdbOpenOptions::new(32 * 1024 * 1024),
    )
    .unwrap();
    let err = store.read_for_saga_type("orders_lmdb", id).unwrap_err();
    assert!(
        err.to_string().contains("malformed"),
        "expected malformed key error, got: {err}"
    );
}

#[test]
fn slmdb10_pre_open_validation_rejects_tiny_map_size_before_creating_dir() {
    let dir = tempfile::tempdir().unwrap();
    let missing_zero = dir.path().join("no_dir_zero");
    let missing_tiny = dir.path().join("no_dir_tiny");
    let missing_resolver = dir.path().join("no_dir_resolver");

    assert!(
        LmdbParticipantStore::open_with_options(&missing_zero, "p", LmdbOpenOptions::new(0))
            .is_err()
    );
    assert!(!missing_zero.exists());

    assert!(
        LmdbParticipantStore::open_with_options(&missing_tiny, "p", LmdbOpenOptions::new(4096))
            .is_err()
    );
    assert!(!missing_tiny.exists());

    assert!(
        LmdbTerminalResolverJournal::open_with_options(
            &missing_resolver,
            "orders_lmdb",
            LmdbOpenOptions::new(4096),
        )
        .is_err()
    );
    assert!(!missing_resolver.exists());
}

#[test]
fn slmdb11_visit_unresolved_runs_rejects_corrupt_empty_resolver_unresolved_key() {
    use shared_lmdb::heed::EnvOpenOptions;
    use shared_lmdb::heed::types::{Bytes, Str};

    let dir = tempfile::tempdir().unwrap();
    let ns = format!("rt:{}:", hex_encode("orders_lmdb"));
    {
        let _journal = LmdbTerminalResolverJournal::open_with_options(
            dir.path(),
            "orders_lmdb",
            LmdbOpenOptions::new(32 * 1024 * 1024),
        )
        .unwrap();
    }

    {
        let env = unsafe {
            EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(16)
                .map_size(32 * 1024 * 1024)
                .open(dir.path())
                .unwrap()
        };
        let mut txn = env.write_txn().unwrap();
        let unresolved = env
            .open_database::<Str, Bytes>(&txn, Some("resolver_unresolved"))
            .unwrap()
            .unwrap();
        unresolved.put(&mut txn, &ns, &[]).unwrap();
        txn.commit().unwrap();
    }

    let journal = LmdbTerminalResolverJournal::open_with_options(
        dir.path(),
        "orders_lmdb",
        LmdbOpenOptions::new(32 * 1024 * 1024),
    )
    .unwrap();
    let err = journal
        .visit_unresolved_runs_for_saga_type("orders_lmdb", &mut |_| Ok(()))
        .unwrap_err();
    assert!(
        !err.to_string().is_empty(),
        "expected corrupt resolver_unresolved key error"
    );
}
