use super::*;
use crate::{DeterministicContextBuilder, ParticipantTerminalKind, SagaContext};

fn context(id: u64) -> SagaContext {
    DeterministicContextBuilder::default()
        .with_saga_id(id)
        .build()
}
fn terminal(c: &SagaContext, outcome: ParticipantTerminalKind) -> ParticipantEvent {
    ParticipantEvent::ParticipantTerminalRecorded {
        saga_type: c.saga_type.clone(),
        saga_started_at_millis: c.saga_started_at_millis,
        outcome,
        reason: "test".into(),
        recorded_at_millis: 10,
    }
}
fn admit(store: &impl ParticipantStore, c: &SagaContext) -> StoreAdmission {
    store
        .admit_and_record_intent(c, "trigger", "SagaStarted")
        .unwrap()
}

fn concurrent_one_winner(store: &impl ParticipantStore) {
    let c = context(99);
    let wins = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let (c, wins) = (&c, &wins);
            scope.spawn(move || {
                if admit(store, c) == StoreAdmission::Admitted {
                    wins.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
            });
        }
    });
    assert_eq!(wins.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(
        store
            .read_for_saga_type(&c.saga_type, c.saga_id)
            .unwrap()
            .len(),
        3
    );
}
#[test]
fn memory_concurrent_admission_has_one_winner() {
    concurrent_one_winner(&InMemoryParticipantStore::new());
}
#[cfg(feature = "lmdb")]
#[test]
fn lmdb_concurrent_admission_has_one_winner() {
    let dir = tempfile::tempdir().unwrap();
    concurrent_one_winner(&lmdb::LmdbParticipantStore::open(dir.path(), "a").unwrap());
}
#[test]
fn memory_sequence_exhaustion_is_atomic() {
    let store = InMemoryParticipantStore::new();
    store.state().unwrap().next = u64::MAX - 1;
    assert!(
        store
            .admit_and_record_intent(&context(1), "x", "start")
            .is_err()
    );
    assert!(store.list_sagas().unwrap().is_empty());
    assert!(store.unresolved_saga_ids().unwrap().is_empty());
    store.state().unwrap().next = 1;
    assert_eq!(
        store
            .admit_and_record_intent(&context(1), "x", "start")
            .unwrap(),
        StoreAdmission::Admitted
    );
}
#[cfg(feature = "lmdb")]
#[test]
fn lmdb_map_full_rolls_back_marker_rows_and_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let store = lmdb::LmdbParticipantStore::open_with_options(
        dir.path(),
        "a",
        lmdb::LmdbOpenOptions::new(1024 * 1024),
    )
    .unwrap();
    let c = context(1);
    assert!(
        store
            .admit_and_record_intent(&c, "x", &"x".repeat(2 * 1024 * 1024))
            .is_err()
    );
    assert!(
        store
            .read_for_saga_type(&c.saga_type, c.saga_id)
            .unwrap()
            .is_empty()
    );
    assert!(store.unresolved_saga_ids().unwrap().is_empty());
    assert_eq!(
        store.admit_and_record_intent(&c, "x", "start").unwrap(),
        StoreAdmission::Admitted
    );
    assert_eq!(
        store.read_for_saga_type(&c.saga_type, c.saga_id).unwrap()[0].sequence,
        1
    );
}
#[test]
fn memory_fifo_default_caps_4096_runs_and_quarantine_dominates() {
    let store = InMemoryParticipantStore::new();
    let pinned = context(10000);
    admit(&store, &pinned);
    store
        .append_for_run(
            &pinned,
            terminal(&pinned, ParticipantTerminalKind::Completed),
        )
        .unwrap();
    store
        .append_for_run(
            &pinned,
            terminal(&pinned, ParticipantTerminalKind::Quarantined),
        )
        .unwrap();
    store
        .append_for_run(&pinned, terminal(&pinned, ParticipantTerminalKind::Failed))
        .unwrap();
    for id in 0..4098 {
        let c = context(id);
        admit(&store, &c);
        store
            .append_for_run(&c, terminal(&c, ParticipantTerminalKind::Completed))
            .unwrap();
    }
    assert_eq!(store.list_sagas().unwrap().len(), 4097);
    assert!(
        store
            .read_for_saga_type("order_lifecycle", SagaId::new(0))
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .read_for_saga_type("order_lifecycle", SagaId::new(1))
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.unresolved_saga_ids().unwrap(), vec![pinned.saga_id]);
    assert!(matches!(
        admit(&store, &pinned),
        StoreAdmission::Rejected(ParticipantAdmission::TerminalReplay {
            outcome: ParticipantTerminalKind::Quarantined
        })
    ));
}

#[test]
fn memory_atomic_admission_and_unresolved_index() {
    let store = InMemoryParticipantStore::new();
    let c = context(1);
    assert_eq!(admit(&store, &c), StoreAdmission::Admitted);
    assert_eq!(admit(&store, &c), StoreAdmission::Duplicate);
    assert_eq!(
        store
            .read_for_saga_type(&c.saga_type, c.saga_id)
            .unwrap()
            .len(),
        3
    );
    assert_eq!(store.unresolved_saga_ids().unwrap(), vec![c.saga_id]);
    store
        .append_for_run(&c, terminal(&c, ParticipantTerminalKind::Completed))
        .unwrap();
    assert!(store.unresolved_saga_ids().unwrap().is_empty());
    assert!(matches!(admit(&store, &c), StoreAdmission::Rejected(_)));
}

#[test]
fn memory_fifo_pins_quarantine_and_active_exact_runs() {
    let store = InMemoryParticipantStore::with_capacity(2, 8);
    for id in 0..6 {
        let c = context(id);
        admit(&store, &c);
        if id != 0 {
            store
                .append_for_run(
                    &c,
                    terminal(
                        &c,
                        if id == 1 {
                            ParticipantTerminalKind::Quarantined
                        } else {
                            ParticipantTerminalKind::Completed
                        },
                    ),
                )
                .unwrap();
        }
    }
    assert!(
        !store
            .read_for_saga_type("order_lifecycle", SagaId::new(0))
            .unwrap()
            .is_empty()
    );
    assert!(
        !store
            .read_for_saga_type("order_lifecycle", SagaId::new(1))
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .read_for_saga_type("order_lifecycle", SagaId::new(2))
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.prune_resolved_before(11, 1).unwrap(), 1);
    assert_eq!(store.compact_terminal_detail(256).unwrap(), 1);
}

#[test]
fn protected_capacity_and_sequence_failure_leave_no_intent() {
    let store = InMemoryParticipantStore::with_capacity(2, 1);
    admit(&store, &context(1));
    assert!(
        store
            .admit_and_record_intent(&context(2), "x", "start")
            .is_err()
    );
    assert!(
        store
            .read_for_saga_type("order_lifecycle", SagaId::new(2))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn compaction_advances_past_fence_only_runs() {
    let store = InMemoryParticipantStore::new();
    for id in 0..257 {
        let c = context(id);
        store
            .append_for_run(&c, terminal(&c, ParticipantTerminalKind::Completed))
            .unwrap();
    }
    let c = context(300);
    admit(&store, &c);
    store
        .append_for_run(&c, terminal(&c, ParticipantTerminalKind::Completed))
        .unwrap();
    while store.compact_terminal_detail(256).unwrap() != 0 {}
    assert_eq!(
        store
            .read_for_saga_type(&c.saga_type, c.saga_id)
            .unwrap()
            .len(),
        1
    );
}

fn maintenance_preserves_exact_run(store: &impl ParticipantStore) {
    let c = context(50);
    admit(store, &c);
    for _ in 0..600 {
        store
            .append_for_run(
                &c,
                ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: 1,
                },
            )
            .unwrap();
    }
    store
        .append_for_run(&c, terminal(&c, ParticipantTerminalKind::Failed))
        .unwrap();
    let mut newer = c.clone();
    newer.saga_started_at_millis += 1;
    assert_eq!(admit(store, &newer), StoreAdmission::Admitted);
    let before = store
        .read_for_saga_type(&c.saga_type, c.saga_id)
        .unwrap()
        .len();
    assert_eq!(store.compact_terminal_detail(usize::MAX).unwrap(), 1);
    let after = store
        .read_for_saga_type(&c.saga_type, c.saga_id)
        .unwrap()
        .len();
    assert_eq!(before - after, 256);
    assert_eq!(store.prune_resolved_before(10, 256).unwrap(), 0);
    while store.prune_resolved_before(11, 1).unwrap() != 0 {}
    assert_eq!(
        store
            .read_for_saga_type(&c.saga_type, c.saga_id)
            .unwrap()
            .len(),
        3
    );
    assert_eq!(admit(store, &newer), StoreAdmission::Duplicate);
    assert_eq!(store.unresolved_saga_ids().unwrap(), vec![c.saga_id]);
}
#[test]
fn memory_row_budget_preserves_newer_run_and_dedupe() {
    maintenance_preserves_exact_run(&InMemoryParticipantStore::new());
}
#[cfg(feature = "lmdb")]
#[test]
fn lmdb_row_budget_preserves_newer_run_and_dedupe() {
    let dir = tempfile::tempdir().unwrap();
    maintenance_preserves_exact_run(
        &lmdb::LmdbParticipantStore::open(dir.path(), "worker").unwrap(),
    );
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_shared_v4_atomic_reopen_and_rollback() {
    use super::lmdb::LmdbParticipantStore;
    use crate::{LmdbTerminalResolverJournal, TerminalResolverJournal};
    let dir = tempfile::tempdir().unwrap();
    let a = LmdbParticipantStore::open(dir.path(), "a").unwrap();
    let b = LmdbParticipantStore::open(dir.path(), "b").unwrap();
    let resolver = LmdbTerminalResolverJournal::open(dir.path(), "order_lifecycle").unwrap();
    let c = context(1);
    assert_eq!(admit(&a, &c), StoreAdmission::Admitted);
    assert_eq!(admit(&b, &c), StoreAdmission::Admitted);
    assert!(resolver.read_all().unwrap().is_empty());
    a.seed_next_sequence_for_test(u64::MAX - 1);
    assert!(
        a.admit_and_record_intent(&context(2), "x", "start")
            .is_err()
    );
    assert!(
        a.read_for_saga_type("order_lifecycle", SagaId::new(2))
            .unwrap()
            .is_empty()
    );
    a.seed_next_sequence_for_test(4);
    assert_eq!(
        a.admit_and_record_intent(&context(2), "x", "start")
            .unwrap(),
        StoreAdmission::Admitted
    );
    drop((a, b, resolver));
    let a = LmdbParticipantStore::open(dir.path(), "a").unwrap();
    assert_eq!(admit(&a, &c), StoreAdmission::Duplicate);
    assert_eq!(
        a.unresolved_saga_ids().unwrap(),
        vec![c.saga_id, SagaId::new(2)]
    );
    assert!(!dir.path().join("journal").exists());
}

fn typed_context(saga_type: &str, id: u64, started_at: u64) -> SagaContext {
    let mut c = context(id);
    c.saga_type = saga_type.into();
    c.saga_started_at_millis = started_at;
    c
}

fn exercise_multi_workflow_isolation(store: &impl ParticipantStore) {
    let a = typed_context("wf_a", 42, 100);
    let b = typed_context("wf_b", 42, 100);
    let a_later = typed_context("wf_a", 42, 200);
    assert_eq!(admit(store, &a), StoreAdmission::Admitted);
    assert_eq!(admit(store, &b), StoreAdmission::Admitted);
    // Same SagaId across distinct saga_types does not collide on run-scoped ops.
    store
        .append_for_run(
            &a,
            ParticipantEvent::StepExecutionStarted {
                attempt: 2,
                started_at_millis: 101,
            },
        )
        .unwrap();
    store
        .append_batch_for_run(
            &b,
            vec![ParticipantEvent::StepExecutionStarted {
                attempt: 2,
                started_at_millis: 102,
            }],
        )
        .unwrap();
    assert_eq!(
        store.read_for_saga_type("wf_a", a.saga_id).unwrap().len(),
        4
    );
    assert_eq!(
        store.read_for_saga_type("wf_b", b.saga_id).unwrap().len(),
        4
    );
    assert!(store.check_and_mark_for_run(&a, "step-marker").unwrap());
    assert!(!store.check_and_mark_for_run(&a, "step-marker").unwrap());
    assert!(store.check_and_mark_for_run(&b, "step-marker").unwrap());
    store.remove_processed_for_run(&a, "step-marker").unwrap();
    assert!(store.check_and_mark_for_run(&a, "step-marker").unwrap());
    assert!(!store.check_and_mark_for_run(&b, "step-marker").unwrap());
    // Different start timestamp within the SAME saga_type is still blocked while active.
    assert!(matches!(
        admit(store, &a_later),
        StoreAdmission::Rejected(ParticipantAdmission::ActiveRunReuse { .. })
    ));
    store
        .append_for_run(&a, terminal(&a, ParticipantTerminalKind::Completed))
        .unwrap();
    // Pruning wf_a leaves wf_b intact.
    store.prune_for_saga_type("wf_a", a.saga_id).unwrap();
    assert!(
        store
            .read_for_saga_type("wf_a", a.saga_id)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.read_for_saga_type("wf_b", b.saga_id).unwrap().len(),
        4
    );
}

#[test]
fn memory_multi_workflow_admission_and_run_scoping() {
    let store = InMemoryParticipantStore::new();
    exercise_multi_workflow_isolation(&store);
    // Unidentified legacy history on a saga_id still blocks admission for every workflow.
    store
        .append_raw_untyped_for_test(
            SagaId::new(77),
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 10,
            },
        )
        .unwrap();
    assert_eq!(
        admit(&store, &typed_context("wf_a", 77, 100)),
        StoreAdmission::Rejected(ParticipantAdmission::LegacyHistory)
    );
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_multi_workflow_admission_and_run_scoping() {
    let dir = tempfile::tempdir().unwrap();
    let store = lmdb::LmdbParticipantStore::open(dir.path(), "w").unwrap();
    exercise_multi_workflow_isolation(&store);
    // Unidentified legacy history on a saga_id still blocks admission for every workflow.
    store
        .append_raw_untyped_for_test(
            SagaId::new(77),
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 10,
            },
        )
        .unwrap();
    assert_eq!(
        admit(&store, &typed_context("wf_a", 77, 100)),
        StoreAdmission::Rejected(ParticipantAdmission::LegacyHistory)
    );
}

#[test]
fn memory_direct_terminal_append_is_not_limited_by_protected_capacity() {
    let store = InMemoryParticipantStore::with_capacity(4, 1);
    admit(&store, &context(1));
    assert!(
        store
            .admit_and_record_intent(&context(2), "x", "start")
            .is_err()
    );
    let done = context(3);
    store
        .append_for_run(&done, terminal(&done, ParticipantTerminalKind::Completed))
        .unwrap();
    assert_eq!(
        store
            .read_for_saga_type(&done.saga_type, done.saga_id)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(store.unresolved_saga_ids().unwrap(), vec![SagaId::new(1)]);
}

#[test]
fn memory_age_index_prunes_oldest_fence_first() {
    let store = InMemoryParticipantStore::with_capacity(2, 4);
    for (id, at) in [(1, 50), (2, 10), (3, 30)] {
        let c = context(id);
        let mut event = terminal(&c, ParticipantTerminalKind::Completed);
        if let ParticipantEvent::ParticipantTerminalRecorded {
            recorded_at_millis, ..
        } = &mut event
        {
            *recorded_at_millis = at;
        }
        store.append_for_run(&c, event).unwrap();
    }
    // Capacity 2 evicts id=2 (fence_at=10) even though id=1 (fence_at=50) was inserted first.
    assert!(
        store
            .read_for_saga_type("order_lifecycle", SagaId::new(2))
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .read_for_saga_type("order_lifecycle", SagaId::new(1))
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        store
            .read_for_saga_type("order_lifecycle", SagaId::new(3))
            .unwrap()
            .len(),
        1
    );
    assert_eq!(store.prune_resolved_before(40, 10).unwrap(), 1);
    assert!(
        store
            .read_for_saga_type("order_lifecycle", SagaId::new(3))
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .read_for_saga_type("order_lifecycle", SagaId::new(1))
            .unwrap()
            .len(),
        1
    );
}

fn exercise_long_dedupe_keys(store: &impl ParticipantStore) {
    let mut c = typed_context(&"t".repeat(100), 501, 1000);
    c.saga_id = SagaId::new(501);
    for marker in [
        "550e8400-e29b-41d4-a716-446655440000".to_string(),
        "x".repeat(256),
        "y".repeat(MAX_DEDUPE_KEY_BYTES),
    ] {
        assert_eq!(
            store.admit_and_record_intent(&c, &marker, "start").unwrap(),
            StoreAdmission::Admitted
        );
        assert_eq!(
            store.admit_and_record_intent(&c, &marker, "start").unwrap(),
            StoreAdmission::Duplicate
        );
        let m2 = format!("m-{marker}");
        let m2 = &m2[..marker.len()];
        assert!(store.check_and_mark_for_run(&c, m2).unwrap());
        assert!(!store.check_and_mark_for_run(&c, m2).unwrap());
        store.remove_processed_for_run(&c, m2).unwrap();
        assert!(store.check_and_mark_for_run(&c, m2).unwrap());
    }
    let too_long = "z".repeat(MAX_DEDUPE_KEY_BYTES + 1);
    assert!(
        store
            .admit_and_record_intent(&c, &too_long, "start")
            .is_err()
    );
    assert!(store.check_and_mark_for_run(&c, &too_long).is_err());
    store.remove_processed_for_run(&c, &too_long).unwrap();
}

#[test]
fn memory_supports_uuid_and_long_dedupe_keys() {
    exercise_long_dedupe_keys(&InMemoryParticipantStore::new());
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_supports_uuid_and_long_dedupe_keys_at_max_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let store = lmdb::LmdbParticipantStore::open(dir.path(), &"p".repeat(100)).unwrap();
    exercise_long_dedupe_keys(&store);
}

fn exercise_admit_after_dependency_completed(store: &impl ParticipantStore) {
    let c = typed_context("wf_dep", 601, 200);
    store
        .append_for_run(
            &c,
            ParticipantEvent::ParticipantDependencyCompletedRecorded {
                context: c.clone(),
                recorded_at_millis: 201,
            },
        )
        .unwrap();
    assert_eq!(admit(store, &c), StoreAdmission::Admitted);
    let rows = store.read_for_saga_type("wf_dep", c.saga_id).unwrap();
    assert_eq!(
        rows.iter()
            .filter(|e| matches!(e.event, ParticipantEvent::ParticipantRunRecorded { .. }))
            .count(),
        1
    );
    // A second distinct trigger on the same run must not duplicate ParticipantRunRecorded.
    assert_eq!(
        store
            .admit_and_record_intent(&c, "trigger-2", "SagaStarted")
            .unwrap(),
        StoreAdmission::Admitted
    );
    let rows = store.read_for_saga_type("wf_dep", c.saga_id).unwrap();
    assert_eq!(
        rows.iter()
            .filter(|e| matches!(e.event, ParticipantEvent::ParticipantRunRecorded { .. }))
            .count(),
        1
    );
}

#[test]
fn memory_admit_after_dependency_records_run_header() {
    exercise_admit_after_dependency_completed(&InMemoryParticipantStore::new());
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_admit_after_dependency_records_run_header() {
    let dir = tempfile::tempdir().unwrap();
    exercise_admit_after_dependency_completed(
        &lmdb::LmdbParticipantStore::open(dir.path(), "worker").unwrap(),
    );
}

fn exercise_multibatch_compaction_holds_run_header(store: &impl ParticipantStore) {
    let c = typed_context("wf_compact", 701, 300);
    // Sequence 1 is ParticipantDependencyCompletedRecorded, BEFORE ParticipantRunRecorded!
    store
        .append_for_run(
            &c,
            ParticipantEvent::ParticipantDependencyCompletedRecorded {
                context: c.clone(),
                recorded_at_millis: 301,
            },
        )
        .unwrap();
    assert_eq!(admit(store, &c), StoreAdmission::Admitted);
    for _ in 0..600 {
        store
            .append_for_run(
                &c,
                ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: 302,
                },
            )
            .unwrap();
    }
    store
        .append_for_run(&c, terminal(&c, ParticipantTerminalKind::Completed))
        .unwrap();

    assert_eq!(store.compact_terminal_detail(1).unwrap(), 1);
    let mid = store.read_for_saga_type("wf_compact", c.saga_id).unwrap();
    assert!(
        !mid.iter().any(|e| matches!(
            e.event,
            ParticipantEvent::ParticipantDependencyCompletedRecorded { .. }
        )),
        "dependency row must not be mistaken for the run header"
    );
    assert!(
        mid.iter()
            .any(|e| matches!(e.event, ParticipantEvent::ParticipantRunRecorded { .. })),
        "ParticipantRunRecorded must be held back until the final compaction batch"
    );
    while store.compact_terminal_detail(1).unwrap() != 0 {}
    let done = store.read_for_saga_type("wf_compact", c.saga_id).unwrap();
    assert_eq!(done.len(), 1);
    assert!(matches!(
        done[0].event,
        ParticipantEvent::ParticipantTerminalRecorded { .. }
    ));
}

#[test]
fn memory_multibatch_compaction_holds_run_header_not_dependency() {
    exercise_multibatch_compaction_holds_run_header(&InMemoryParticipantStore::new());
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_multibatch_compaction_holds_run_header_not_dependency() {
    let dir = tempfile::tempdir().unwrap();
    exercise_multibatch_compaction_holds_run_header(
        &lmdb::LmdbParticipantStore::open(dir.path(), "worker").unwrap(),
    );
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_legacy_flag_skips_until_untyped_row_exists_across_handles() {
    let dir = tempfile::tempdir().unwrap();
    let a = lmdb::LmdbParticipantStore::open(dir.path(), "worker").unwrap();
    let b = lmdb::LmdbParticipantStore::open(dir.path(), "worker").unwrap();
    let c = typed_context("wf_typed", 801, 400);
    assert_eq!(admit(&a, &c), StoreAdmission::Admitted);
    assert!(!a.legacy_flag_is_set_for_test());
    assert_eq!(a.list_sagas().unwrap(), vec![c.saga_id]);
    // Append an untyped row on a fresh saga_id through handle `b`; handle `a` must observe it via meta.
    let untyped_id = SagaId::new(802);
    b.append_raw_untyped_for_test(
        untyped_id,
        ParticipantEvent::StepExecutionStarted {
            attempt: 1,
            started_at_millis: 1,
        },
    )
    .unwrap();
    assert!(b.legacy_flag_is_set_for_test());
    assert_eq!(
        a.read_for_saga_type("wf_typed", untyped_id).unwrap().len(),
        1
    );
    assert!(a.legacy_flag_is_set_for_test());
    // Typed-only legacy check: duplicate check_and_mark_for_run stays false cleanly.
    assert!(a.check_and_mark_for_run(&c, "once").unwrap());
    assert!(!a.check_and_mark_for_run(&c, "once").unwrap());
}

fn exercise_pb11_1_event_key_and_empty_saga_type_validation(store: &impl ParticipantStore) {
    let target = typed_context("wf_target", 901, 100);
    let foreign_saga = typed_context("wf_target", 902, 100);
    let foreign_type = typed_context("wf_other", 901, 100);
    let foreign_start = typed_context("wf_target", 901, 200);

    // Empty batch returns Ok(vec![]) cleanly.
    assert!(
        store
            .append_batch_for_run(&target, Vec::new())
            .unwrap()
            .is_empty()
    );

    // append_batch_for_run rejects empty context saga_type and empty event saga_type.
    let empty_ctx = typed_context("", 901, 100);
    assert!(store.append_batch_for_run(&empty_ctx, Vec::new()).is_err());
    assert!(
        store
            .append_batch_for_run(
                &target,
                vec![ParticipantEvent::ParticipantRunRecorded {
                    saga_type: "".into(),
                    saga_started_at_millis: 100,
                    recorded_at_millis: 1,
                }],
            )
            .is_err()
    );
    assert!(
        store
            .append_batch_for_run(
                &target,
                vec![ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: "".into(),
                    saga_started_at_millis: 100,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "bad".into(),
                    recorded_at_millis: 1,
                }],
            )
            .is_err()
    );

    // append_batch_for_run rejects cross-saga, cross-type, and cross-start event keys.
    for bad_ctx in [&foreign_saga, &foreign_type, &foreign_start] {
        assert!(
            store
                .append_batch_for_run(
                    &target,
                    vec![ParticipantEvent::ParticipantDependencyCompletedRecorded {
                        context: bad_ctx.clone(),
                        recorded_at_millis: 1,
                    }],
                )
                .is_err()
        );
    }
    assert!(
        store
            .append_batch_for_run(
                &target,
                vec![ParticipantEvent::ParticipantRunRecorded {
                    saga_type: "wf_other".into(),
                    saga_started_at_millis: 100,
                    recorded_at_millis: 1,
                }],
            )
            .is_err()
    );

    assert!(
        store
            .read_for_saga_type(&target.saga_type, target.saga_id)
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .read_for_saga_type(&foreign_saga.saga_type, foreign_saga.saga_id)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn memory_rejects_cross_run_event_keys_and_empty_saga_type() {
    exercise_pb11_1_event_key_and_empty_saga_type_validation(&InMemoryParticipantStore::new());
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_rejects_cross_run_event_keys_and_empty_saga_type() {
    let dir = tempfile::tempdir().unwrap();
    exercise_pb11_1_event_key_and_empty_saga_type_validation(
        &lmdb::LmdbParticipantStore::open(dir.path(), "worker").unwrap(),
    );
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_participant_compaction_rejects_sequence_and_identity_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    let store = lmdb::LmdbParticipantStore::open(dir.path(), "worker").unwrap();
    let c = typed_context("wf_comp", 905, 100);
    assert_eq!(admit(&store, &c), StoreAdmission::Admitted);
    store
        .append_for_run(&c, terminal(&c, ParticipantTerminalKind::Completed))
        .unwrap();
    let owner = crate::lmdb_owner::LmdbEnvOwner::acquire(dir.path()).unwrap();
    let target_key = {
        let mut txn = owner.env().write_txn().unwrap();
        let rows = owner
            .env()
            .open_database::<shared_lmdb::heed::types::Str, shared_lmdb::heed::types::Bytes>(
                &txn,
                Some("participant_events"),
            )
            .unwrap()
            .unwrap();
        let key = rows
            .iter(&txn)
            .unwrap()
            .map(|r| r.unwrap().0.to_owned())
            .find(|k| k.ends_with("00000000000000000001"))
            .unwrap();
        let mismatched = rkyv::to_bytes::<rkyv::rancor::Error>(&JournalEntry {
            sequence: 99,
            recorded_at_millis: 1,
            event: ParticipantEvent::ParticipantRunRecorded {
                saga_type: "wf_wrong".into(),
                saga_started_at_millis: 100,
                recorded_at_millis: 1,
            },
        })
        .unwrap();
        rows.put(&mut txn, &key, &mismatched).unwrap();
        txn.commit().unwrap();
        key
    };
    assert!(
        store.compact_terminal_detail(16).is_err(),
        "compaction must reject row with mismatched sequence or run identity"
    );
    let rtxn = owner.env().read_txn().unwrap();
    let rows = owner
        .env()
        .open_database::<shared_lmdb::heed::types::Str, shared_lmdb::heed::types::Bytes>(
            &rtxn,
            Some("participant_events"),
        )
        .unwrap()
        .unwrap();
    assert!(rows.get(&rtxn, &target_key).unwrap().is_some());
}

#[test]
fn memory_prune_counts_dedupe_markers_against_batch_budget() {
    let store = InMemoryParticipantStore::new();
    let c = typed_context("wf_budget", 906, 100);
    store
        .append_for_run(&c, terminal(&c, ParticipantTerminalKind::Completed))
        .unwrap();
    for i in 0..300 {
        assert!(store.check_and_mark_for_run(&c, &format!("m-{i}")).unwrap());
    }
    assert_eq!(store.prune_resolved_before(11, 1).unwrap(), 1);
    // 256-item budget cannot delete all 300 dedupe markers + 1 terminal fence in one call.
    assert_eq!(
        store
            .read_for_saga_type(&c.saga_type, c.saga_id)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(store.prune_resolved_before(11, 1).unwrap(), 1);
    assert!(
        store
            .read_for_saga_type(&c.saga_type, c.saga_id)
            .unwrap()
            .is_empty()
    );
}

fn exercise_api03_parity(store: &impl ParticipantStore, expect_ns_id: bool) {
    let c = typed_context("wf_api03", 950, 100);
    assert_eq!(store.storage_namespace_id().is_some(), expect_ns_id);
    let too_long_marker = "m".repeat(MAX_DEDUPE_KEY_BYTES + 1);
    assert!(
        store.is_processed_for_run(&c, &too_long_marker).is_err(),
        "is_processed_for_run must reject markers > MAX_DEDUPE_KEY_BYTES"
    );

    let overlong_type = "a".repeat(crate::workflow_contract::MAX_SAGA_TYPE_BYTES + 1);
    let mut bad_ctxs = vec![
        typed_context(&overlong_type, 951, 100),
        typed_context("bad topic", 952, 100),
        typed_context("café", 953, 100),
    ];
    for bad in bad_ctxs.drain(..) {
        assert!(store.admit_and_record_intent(&bad, "d", "t").is_err());
        assert!(
            store
                .append_for_run(&bad, terminal(&bad, ParticipantTerminalKind::Completed))
                .is_err()
        );
        assert!(store.append_batch_for_run(&bad, Vec::new()).is_err());
        assert!(
            store
                .append_batch_for_run_if_unchanged(&bad, None, Vec::new())
                .is_err()
        );
    }
}

#[test]
fn memory_api03_validation_and_namespace_id() {
    let store = InMemoryParticipantStore::new();
    exercise_api03_parity(&store, false);
    assert!(std::sync::Arc::new(store).storage_namespace_id().is_none());
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_api03_validation_and_namespace_id() {
    let dir = tempfile::tempdir().unwrap();
    let a = lmdb::LmdbParticipantStore::open(dir.path(), "worker_a").unwrap();
    let b = lmdb::LmdbParticipantStore::open(dir.path(), "worker_b").unwrap();
    exercise_api03_parity(&a, true);
    let ns_a = a.storage_namespace_id().unwrap();
    let ns_b = b.storage_namespace_id().unwrap();
    assert_eq!(ns_a.0, ns_b.0, "same LMDB env must share env_id");
    assert_ne!(ns_a.1, ns_b.1, "distinct participants must differ in ns");
    assert_eq!(std::sync::Arc::new(a).storage_namespace_id(), Some(ns_a));
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_append_if_unchanged_rev_lookup_and_zero_copy_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let store = lmdb::LmdbParticipantStore::open(dir.path(), "worker").unwrap();
    let c = typed_context("wf_rev", 960, 500);
    // Empty run: wrong expected seq returns Ok(None).
    assert!(
        store
            .append_batch_for_run_if_unchanged(&c, Some(1), Vec::new())
            .unwrap()
            .is_none()
    );
    // Matching None succeeds and appends first row.
    let seqs = store
        .append_batch_for_run_if_unchanged(
            &c,
            None,
            vec![ParticipantEvent::ParticipantRunRecorded {
                saga_type: c.saga_type.clone(),
                saga_started_at_millis: c.saga_started_at_millis,
                recorded_at_millis: 500,
            }],
        )
        .unwrap()
        .unwrap();
    assert_eq!(seqs.len(), 1);
    let last = seqs[0];
    // Append several execution events including compensation proof.
    let step_seqs = store
        .append_batch_for_run_if_unchanged(
            &c,
            Some(last),
            vec![
                ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: 501,
                },
                ParticipantEvent::CompensationCompleted {
                    completed_at_millis: 502,
                },
            ],
        )
        .unwrap()
        .unwrap();
    let last = *step_seqs.last().unwrap();
    // Stale sequence must be rejected.
    assert!(
        store
            .append_batch_for_run_if_unchanged(
                &c,
                Some(last - 1),
                vec![terminal(&c, ParticipantTerminalKind::Failed)],
            )
            .unwrap()
            .is_none()
    );
    // Exact latest sequence commits terminal Failed event.
    assert!(
        store
            .append_batch_for_run_if_unchanged(
                &c,
                Some(last),
                vec![terminal(&c, ParticipantTerminalKind::Failed)],
            )
            .unwrap()
            .is_some()
    );
    // Zero-copy compaction retains CompensationCompleted proof + terminal fence for Failed run.
    assert_eq!(store.compact_terminal_detail(16).unwrap(), 1);
    let retained = store.read_for_saga_type(&c.saga_type, c.saga_id).unwrap();
    assert_eq!(retained.len(), 2);
    assert!(matches!(
        retained[0].event,
        ParticipantEvent::CompensationCompleted { .. }
    ));
    assert!(matches!(
        retained[1].event,
        ParticipantEvent::ParticipantTerminalRecorded { .. }
    ));
}

fn exercise_multibatch_prune_holds_run_header(store: &impl ParticipantStore) {
    let c = typed_context("wf_prune", 970, 500);
    let exec_id = crate::StepExecutionId::new("exec-1");
    let mut events = vec![
        ParticipantEvent::ParticipantRunRecorded {
            saga_type: c.saga_type.clone(),
            saga_started_at_millis: c.saga_started_at_millis,
            recorded_at_millis: 500,
        },
        ParticipantEvent::StepExecutionStarted {
            attempt: 1,
            started_at_millis: 501,
        },
        ParticipantEvent::AcceptedStepRecorded {
            context: c.clone(),
            participant_id: "worker".into(),
            execution_id: exec_id.clone(),
            idle_timeout_millis: 100,
            hard_timeout_millis: 200,
            timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
            saga_input: Vec::new(),
            compensation_data: Vec::new(),
            accepted_at_millis: 502,
            deadline_at_millis: 602,
            hard_deadline_at_millis: 702,
        },
    ];
    for i in 0..253u64 {
        events.push(ParticipantEvent::AcceptedDeadlineRenewed {
            context: c.clone(),
            execution_id: exec_id.clone(),
            is_compensation: false,
            deadline_at_millis: 700 + i,
            renewed_at_millis: 503 + i,
        });
    }
    events.push(ParticipantEvent::StepExecutionFailed {
        error: "boom".into(),
        requires_compensation: false,
        failed_at_millis: 900,
    });
    events.push(terminal(&c, ParticipantTerminalKind::Failed));
    store.append_batch_for_run(&c, events).unwrap();

    // Batch 1 deletes 256 rows and must hold ParticipantRunRecorded until the final batch.
    assert_eq!(store.prune_resolved_before(11, 1).unwrap(), 1);
    let mid = store.read_for_saga_type(&c.saga_type, c.saga_id).unwrap();
    assert!(
        mid.iter()
            .any(|e| matches!(e.event, ParticipantEvent::ParticipantRunRecorded { .. })),
        "ParticipantRunRecorded must survive non-final prune batches"
    );
    let analysis = crate::state_ext::analyze_entries(&mid, None);
    assert!(
        !analysis.has_legacy,
        "partial multi-batch prune must not turn run history into LegacyHistory"
    );

    while store.prune_resolved_before(11, 1).unwrap() != 0 {}
    assert!(
        store
            .read_for_saga_type(&c.saga_type, c.saga_id)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn memory_multibatch_prune_holds_run_header_until_final_batch() {
    exercise_multibatch_prune_holds_run_header(&InMemoryParticipantStore::new());
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_multibatch_prune_holds_run_header_until_final_batch() {
    let dir = tempfile::tempdir().unwrap();
    exercise_multibatch_prune_holds_run_header(
        &lmdb::LmdbParticipantStore::open(dir.path(), "worker").unwrap(),
    );
}

fn exercise_participant_store_rejects_invalid_saga_context_writes(store: &impl ParticipantStore) {
    let overflow = crate::context::MAX_OBSERVABLE_RUN_START_MILLIS + 1;
    let mut empty_step = typed_context("wf_ctx_val", 982, 100);
    empty_step.step_name = "".into();

    let invalid_outer_contexts = [
        typed_context("wf_ctx_val", 980, 0),
        typed_context("wf_ctx_val", 981, overflow),
        empty_step,
        typed_context("bad topic", 983, 100),
    ];

    for bad in &invalid_outer_contexts {
        assert!(
            store.admit_and_record_intent(bad, "d", "t").is_err(),
            "admit_and_record_intent must reject invalid context (id={}, type={:?}, start={}, step={:?})",
            bad.saga_id,
            bad.saga_type,
            bad.saga_started_at_millis,
            bad.step_name
        );
        assert!(
            store
                .append_for_run(bad, terminal(bad, ParticipantTerminalKind::Completed))
                .is_err(),
            "append_for_run must reject invalid context (id={}, type={:?}, start={}, step={:?})",
            bad.saga_id,
            bad.saga_type,
            bad.saga_started_at_millis,
            bad.step_name
        );
        assert!(
            store.append_batch_for_run(bad, Vec::new()).is_err(),
            "append_batch_for_run must reject invalid context (id={}, type={:?}, start={}, step={:?})",
            bad.saga_id,
            bad.saga_type,
            bad.saga_started_at_millis,
            bad.step_name
        );
        assert!(
            store
                .append_batch_for_run_if_unchanged(bad, None, Vec::new())
                .is_err(),
            "append_batch_for_run_if_unchanged must reject invalid context (id={}, type={:?}, start={}, step={:?})",
            bad.saga_id,
            bad.saga_type,
            bad.saga_started_at_millis,
            bad.step_name
        );
    }

    // Valid outer context with an embedded explicit event whose step_name is empty.
    let valid_outer = typed_context("wf_ctx_val", 984, 100);
    let mut bad_embedded_ctx = valid_outer.clone();
    bad_embedded_ctx.step_name = "".into();
    let bad_embedded_event = ParticipantEvent::ParticipantDependencyCompletedRecorded {
        context: bad_embedded_ctx,
        recorded_at_millis: 101,
    };
    assert!(
        store
            .append_for_run(&valid_outer, bad_embedded_event.clone())
            .is_err(),
        "append_for_run must reject embedded explicit context with empty step_name"
    );
    assert!(
        store
            .append_batch_for_run(&valid_outer, vec![bad_embedded_event.clone()])
            .is_err(),
        "append_batch_for_run must reject embedded explicit context with empty step_name"
    );
    assert!(
        store
            .append_batch_for_run_if_unchanged(&valid_outer, None, vec![bad_embedded_event])
            .is_err(),
        "append_batch_for_run_if_unchanged must reject embedded explicit context with empty step_name"
    );

    assert_eq!(store.max_run_start_millis().unwrap(), 0);
    assert!(store.list_sagas().unwrap().is_empty());
}

#[test]
fn memory_participant_store_rejects_invalid_saga_context_writes() {
    exercise_participant_store_rejects_invalid_saga_context_writes(&InMemoryParticipantStore::new());
}

#[cfg(feature = "lmdb")]
#[test]
fn lmdb_participant_store_rejects_invalid_saga_context_writes_and_keeps_env_clean() {
    use crate::{LmdbTerminalResolverJournal, SagaParticipantSupport};

    let dir = tempfile::tempdir().unwrap();
    let store = lmdb::LmdbParticipantStore::open(dir.path(), "worker").unwrap();
    exercise_participant_store_rejects_invalid_saga_context_writes(&store);

    let sibling = LmdbTerminalResolverJournal::open(dir.path(), "wf_sibling").unwrap();
    drop(sibling);
    let support = SagaParticipantSupport::try_new(store).unwrap();
    assert!(support.store().list_sagas().unwrap().is_empty());
}
