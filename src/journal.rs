//! Participant journal storage for SAGA event persistence.
//!
//! This module provides the journaling infrastructure that enables participant
//! services to durably record events related to SAGA orchestrations. Journaling
//! is essential for:
//!
//! - **Recovery**: Reconstructing participant state after failures
//! - **Audit**: Maintaining a complete history of actions taken
//! - **Compensation**: Enabling proper rollback by tracking what was done
//!
//! In the choreography-based SAGA pattern, each participant maintains its own
//! journal of events, allowing for independent recovery and replay.

use super::{ParticipantEvent, SagaId};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Mutex;

/// A single entry in the participant's journal.
///
/// Each entry captures an event along with metadata about when and in what
/// order it was recorded. This information is essential for:
///
/// - Ordering events during replay
/// - Debugging and auditing
/// - Time-based analysis of SAGA execution
#[derive(Clone, Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct JournalEntry {
    /// The monotonically increasing sequence number assigned to this entry.
    ///
    /// Sequence numbers provide a total ordering of all events across
    /// all SAGAs for this participant.
    pub sequence: u64,

    /// The Unix timestamp in milliseconds when this entry was recorded.
    ///
    /// This represents wall-clock time at the moment the event was
    /// persisted to the journal.
    pub recorded_at_millis: u64,

    /// The participant event that was recorded.
    ///
    /// This captures what action or state change occurred in the SAGA.
    pub event: ParticipantEvent,
}

/// Errors that can occur during journal operations.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum JournalError {
    /// A storage-layer error occurred.
    ///
    /// The contained string describes the specific error from the
    /// underlying storage mechanism.
    #[error("Storage error: {0}")]
    Storage(Box<str>),

    /// The requested SAGA was not found in the journal.
    #[error("Not found: {0}")]
    NotFound(SagaId),
}

#[cfg(test)]
mod wave1c_tests {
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
    fn memory_direct_terminal_append_bypasses_protected_capacity() {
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
}

use crate::{ParticipantAdmission, ParticipantTerminalKind, SagaContext};

/// Admission and execution intent are committed together, or not at all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreAdmission {
    /// The run was admitted and its execution intent was durably recorded.
    Admitted,
    /// The triggering dedupe key was already recorded for this exact run.
    Duplicate,
    /// Admission was refused for the reason carried in `ParticipantAdmission`.
    Rejected(ParticipantAdmission),
}

/// Durable storage abstraction for participant admission, event journaling, and dedupe markers.
pub trait ParticipantStore: Send + Sync + 'static {
    /// Largest retained or previously recorded run token. Legacy stores may
    /// return zero; durable stores must retain this across history maintenance.
    fn max_run_start_millis(&self) -> Result<u64, JournalError> {
        Ok(0)
    }

    /// Lists all SAGA IDs that have at least one journal entry.
    ///
    /// This is useful for recovery scenarios where you need to identify
    /// all SAGAs that may need to be resumed.
    fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError>;

    /// Atomically admits the run for `context` and records the execution intent for `dedupe_key`.
    fn admit_and_record_intent(
        &self,
        context: &SagaContext,
        dedupe_key: &str,
        triggering_event: &str,
    ) -> Result<StoreAdmission, JournalError>;
    /// Returns all saga IDs with unresolved or quarantined runs.
    fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError>;
    /// At most 256 runs and 256 detail rows per call/transaction. Returns runs changed.
    fn compact_terminal_detail(&self, batch_limit: usize) -> Result<usize, JournalError>;
    /// Explicit replay-retention policy; cutoff is exclusive. Returns runs changed.
    fn prune_resolved_before(
        &self,
        cutoff_millis: u64,
        batch_limit: usize,
    ) -> Result<usize, JournalError>;

    /// Appends a single event scoped to the exact run identified by `context`.
    fn append_for_run(
        &self,
        context: &SagaContext,
        event: ParticipantEvent,
    ) -> Result<u64, JournalError>;

    /// Atomically appends a batch of events scoped to the exact run identified by `context`.
    fn append_batch_for_run(
        &self,
        context: &SagaContext,
        events: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, JournalError>;

    /// Atomically appends `events` for `context` iff the exact run's latest sequence
    /// equals `expected_last_seq`. Returns `Ok(Some(sequences))` on commit, or
    /// `Ok(None)` when the run changed concurrently or the store uses the default
    /// fallback so callers can re-read and validate durable evidence before retrying.
    fn append_batch_for_run_if_unchanged(
        &self,
        _context: &SagaContext,
        _expected_last_seq: Option<u64>,
        _events: Vec<ParticipantEvent>,
    ) -> Result<Option<Vec<u64>>, JournalError> {
        Ok(None)
    }

    /// Reads all journal entries for `(saga_type, saga_id)` in sequence order.
    fn read_for_saga_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Result<Vec<JournalEntry>, JournalError>;

    /// Destructive administrative primitive removing all entries for `(saga_type, saga_id)`.
    fn prune_for_saga_type(&self, saga_type: &str, saga_id: SagaId) -> Result<(), JournalError>;

    /// Atomically marks `key` as processed for `context`, returning `true` if newly marked.
    fn check_and_mark_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<bool, JournalError>;
    /// Returns `true` if `key` is already marked processed for `context`.
    fn is_processed_for_run(
        &self,
        _context: &SagaContext,
        _key: &str,
    ) -> Result<bool, JournalError> {
        Ok(false)
    }
    /// Marks `key` as processed for `context`, ignoring whether it was already present.
    fn mark_processed_for_run(&self, context: &SagaContext, key: &str) -> Result<(), JournalError> {
        self.check_and_mark_for_run(context, key).map(|_| ())
    }
    /// Returns an opaque `(env_id, namespace)` identifier for durable stores so
    /// callers can detect namespace collisions with other stores sharing the same
    /// backing LMDB environment. Returns `None` for non-shared or in-memory stores.
    fn storage_namespace_id(&self) -> Option<(Box<str>, Box<str>)> {
        None
    }

    /// Removes the processed marker for `key` on the run identified by `context`.
    fn remove_processed_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<(), JournalError>;
}

impl<T: ParticipantStore + ?Sized> ParticipantStore for std::sync::Arc<T> {
    fn max_run_start_millis(&self) -> Result<u64, JournalError> {
        (**self).max_run_start_millis()
    }
    fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
        (**self).list_sagas()
    }
    fn admit_and_record_intent(
        &self,
        c: &SagaContext,
        key: &str,
        trigger: &str,
    ) -> Result<StoreAdmission, JournalError> {
        (**self).admit_and_record_intent(c, key, trigger)
    }
    fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
        (**self).unresolved_saga_ids()
    }
    fn compact_terminal_detail(&self, limit: usize) -> Result<usize, JournalError> {
        (**self).compact_terminal_detail(limit)
    }
    fn prune_resolved_before(&self, cutoff: u64, limit: usize) -> Result<usize, JournalError> {
        (**self).prune_resolved_before(cutoff, limit)
    }
    fn append_for_run(
        &self,
        context: &SagaContext,
        event: ParticipantEvent,
    ) -> Result<u64, JournalError> {
        (**self).append_for_run(context, event)
    }
    fn append_batch_for_run(
        &self,
        context: &SagaContext,
        events: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, JournalError> {
        (**self).append_batch_for_run(context, events)
    }
    fn append_batch_for_run_if_unchanged(
        &self,
        context: &SagaContext,
        expected_last_seq: Option<u64>,
        events: Vec<ParticipantEvent>,
    ) -> Result<Option<Vec<u64>>, JournalError> {
        (**self).append_batch_for_run_if_unchanged(context, expected_last_seq, events)
    }
    fn read_for_saga_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Result<Vec<JournalEntry>, JournalError> {
        (**self).read_for_saga_type(saga_type, saga_id)
    }
    fn prune_for_saga_type(&self, saga_type: &str, saga_id: SagaId) -> Result<(), JournalError> {
        (**self).prune_for_saga_type(saga_type, saga_id)
    }
    fn check_and_mark_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<bool, JournalError> {
        (**self).check_and_mark_for_run(context, key)
    }
    fn is_processed_for_run(&self, context: &SagaContext, key: &str) -> Result<bool, JournalError> {
        (**self).is_processed_for_run(context, key)
    }
    fn mark_processed_for_run(&self, context: &SagaContext, key: &str) -> Result<(), JournalError> {
        (**self).mark_processed_for_run(context, key)
    }
    fn remove_processed_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<(), JournalError> {
        (**self).remove_processed_for_run(context, key)
    }
    fn storage_namespace_id(&self) -> Option<(Box<str>, Box<str>)> {
        (**self).storage_namespace_id()
    }
}

pub(crate) const MAX_DEDUPE_KEY_BYTES: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RowDisposition {
    Delete,
    HoldUntilFinal,
    Keep,
}

pub(crate) struct RunMaintenancePlan<K, MK> {
    pub deletes: Vec<K>,
    pub markers: Vec<MK>,
    pub remaining: bool,
    pub remove_fence: bool,
    pub budget_used: usize,
}

/// Shared 256-item batch planner for both in-memory and LMDB run maintenance.
///
/// Holds back the first `RowDisposition::HoldUntilFinal` row during detail
/// compaction until the final batch so execution rows are never orphaned
/// without their run header, and counts both row deletions and dedupe marker
/// deletions (plus terminal fence deletion) against `budget`.
pub(crate) fn plan_run_maintenance<K, MK, E, Err>(
    budget: usize,
    is_prune: bool,
    rows: impl IntoIterator<Item = Result<(K, E), Err>>,
    mut classify: impl FnMut(&K, &E) -> Result<Option<RowDisposition>, Err>,
    collect_markers: impl FnOnce(usize) -> Result<(Vec<MK>, bool), Err>,
) -> Result<RunMaintenancePlan<K, MK>, Err> {
    let mut held_header = None;
    let mut deletes = Vec::new();
    let mut remaining = false;
    for item in rows {
        let (key, value) = item?;
        let Some(disposition) = classify(&key, &value)? else {
            continue;
        };
        if !is_prune {
            match disposition {
                RowDisposition::Keep => continue,
                RowDisposition::HoldUntilFinal if held_header.is_none() => {
                    held_header = Some(key);
                    continue;
                }
                RowDisposition::HoldUntilFinal | RowDisposition::Delete => {}
            }
        }
        if deletes.len() == budget {
            remaining = true;
            break;
        }
        deletes.push(key);
    }
    if !remaining && let Some(header) = held_header {
        if deletes.len() < budget {
            deletes.push(header);
        } else {
            remaining = true;
        }
    }
    let mut budget_left = budget - deletes.len();
    let mut markers = Vec::new();
    let mut remove_fence = false;
    if is_prune && !remaining && budget_left > 0 {
        let (collected, markers_remain) = collect_markers(budget_left)?;
        budget_left -= collected.len();
        markers = collected;
        if !markers_remain && budget_left > 0 {
            budget_left -= 1;
            remove_fence = true;
        }
    }
    Ok(RunMaintenancePlan {
        deletes,
        markers,
        remaining,
        remove_fence,
        budget_used: budget - budget_left,
    })
}

fn validate_dedupe_key_len(marker: &str) -> Result<(), JournalError> {
    if marker.len() > MAX_DEDUPE_KEY_BYTES {
        return Err(storage(format!(
            "dedupe key exceeds maximum length of {MAX_DEDUPE_KEY_BYTES} bytes"
        )));
    }
    Ok(())
}

fn validate_saga_type(saga_type: &str) -> Result<(), JournalError> {
    crate::workflow_contract::validate_saga_topic(saga_type).map_err(storage)
}

pub(crate) type RunKey = (u64, Box<str>, u64);

#[derive(Clone, Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub(crate) struct RunSummary {
    pub phase: u8, // 0 active, 1 completed, 2 failed, 3 quarantined (absorbing)
    pub fence: Option<u64>,
    pub fence_at: u64,
    pub compacted: bool,
}
impl RunSummary {
    pub fn ordinary(&self) -> bool {
        self.phase == 1 || self.phase == 2
    }
    pub fn observe(&mut self, phase: u8, sequence: u64, at: u64) {
        if phase == 3 {
            self.phase = 3;
        } else if phase != 0 && self.phase == 0 {
            self.phase = phase;
            self.fence = Some(sequence);
            self.fence_at = at;
        }
        self.compacted = false;
    }
}

pub(crate) struct MemoryRun<E> {
    pub summary: RunSummary,
    pub rows: BTreeMap<u64, E>,
    pub dedupe: HashSet<Box<str>>,
}
impl<E> Default for MemoryRun<E> {
    fn default() -> Self {
        Self {
            summary: RunSummary::default(),
            rows: BTreeMap::new(),
            dedupe: HashSet::new(),
        }
    }
}

fn age_entry(summary: &RunSummary, key: &RunKey) -> (u64, u64, RunKey) {
    (summary.fence_at, summary.fence.unwrap_or(0), key.clone())
}

pub(crate) struct MemoryRuns<E> {
    pub runs: BTreeMap<RunKey, MemoryRun<E>>,
    pub by_saga: HashMap<u64, BTreeSet<RunKey>>,
    pub unresolved: BTreeSet<RunKey>,
    ordinary_by_age: BTreeSet<(u64, u64, RunKey)>,
    pub next: u64,
    pub max_run_start_millis: u64,
    terminal_capacity: usize,
    pub protected_capacity: usize,
}
impl<E> MemoryRuns<E> {
    pub fn new(terminal_capacity: usize, protected_capacity: usize) -> Self {
        Self {
            runs: BTreeMap::new(),
            by_saga: HashMap::new(),
            unresolved: BTreeSet::new(),
            ordinary_by_age: BTreeSet::new(),
            next: 1,
            max_run_start_millis: 0,
            terminal_capacity,
            protected_capacity,
        }
    }
    #[allow(dead_code)]
    pub fn check_new(&self, key: &RunKey) -> Result<(), JournalError> {
        self.check_new_with_phase(key, 0)
    }
    pub fn check_new_with_phase(&self, key: &RunKey, phase: u8) -> Result<(), JournalError> {
        if (phase == 1 || phase == 2) && self.runs.get(key).is_none_or(|r| !r.summary.ordinary()) {
            return Ok(());
        }
        if !self.runs.contains_key(key) && self.unresolved.len() >= self.protected_capacity {
            return Err(storage("protected run capacity exceeded"));
        }
        Ok(())
    }
    pub fn insert(&mut self, key: RunKey, sequence: u64, entry: E, phase: u8, at: u64) {
        self.max_run_start_millis = self.max_run_start_millis.max(key.2);
        self.by_saga.entry(key.0).or_default().insert(key.clone());
        let run = self.runs.entry(key.clone()).or_default();
        let old_age = run
            .summary
            .ordinary()
            .then(|| age_entry(&run.summary, &key));
        run.summary.observe(phase, sequence, at);
        let new_age = run
            .summary
            .ordinary()
            .then(|| age_entry(&run.summary, &key));
        run.rows.insert(sequence, entry);
        if old_age != new_age {
            if let Some(old) = old_age {
                self.ordinary_by_age.remove(&old);
            }
            if let Some(new) = new_age {
                self.ordinary_by_age.insert(new);
            }
        }
        if run.summary.ordinary() {
            self.unresolved.remove(&key);
        } else {
            self.unresolved.insert(key);
        }
        while self.ordinary_by_age.len() > self.terminal_capacity {
            let (_, _, oldest) = self.ordinary_by_age.pop_first().unwrap();
            if self.runs.get(&oldest).is_some_and(|r| r.summary.ordinary()) {
                self.remove(&oldest);
            }
        }
    }
    pub fn remove(&mut self, key: &RunKey) {
        if let Some(run) = self.runs.remove(key)
            && run.summary.ordinary()
        {
            self.ordinary_by_age.remove(&age_entry(&run.summary, key));
        }
        self.unresolved.remove(key);
        if let Some(keys) = self.by_saga.get_mut(&key.0) {
            keys.remove(key);
            if keys.is_empty() {
                self.by_saga.remove(&key.0);
            }
        }
    }
    pub fn maintain(
        &mut self,
        cutoff: Option<u64>,
        limit: usize,
        keep: impl Fn(&E, &RunSummary) -> RowDisposition,
    ) -> usize {
        let mut changed = 0;
        let mut rows_left = 256;
        let keys: Vec<_> = match cutoff {
            Some(c) => self
                .ordinary_by_age
                .iter()
                .take_while(|(fence_at, _, _)| *fence_at < c)
                .take(limit.min(256))
                .map(|(_, _, key)| key.clone())
                .collect(),
            None => self
                .runs
                .iter()
                .filter(|(_, r)| r.summary.ordinary() && !r.summary.compacted)
                .take(limit.min(256))
                .map(|(key, _)| key.clone())
                .collect(),
        };
        let is_prune = cutoff.is_some();
        for key in keys {
            if rows_left == 0 {
                break;
            }
            let run = self.runs.get_mut(&key).unwrap();
            let fence = run.summary.fence;
            let summary = run.summary.clone();
            let Ok(plan) = plan_run_maintenance::<u64, Box<str>, &E, std::convert::Infallible>(
                rows_left,
                is_prune,
                run.rows.iter().map(|(&seq, entry)| Ok((seq, entry))),
                |&seq, &entry| {
                    if Some(seq) == fence {
                        return Ok(None);
                    }
                    if is_prune {
                        Ok(Some(RowDisposition::Delete))
                    } else {
                        Ok(Some(keep(entry, &summary)))
                    }
                },
                |marker_budget| {
                    let mut iter = run.dedupe.iter();
                    let mut markers = Vec::new();
                    for _ in 0..marker_budget {
                        match iter.next() {
                            Some(marker) => markers.push(marker.clone()),
                            None => return Ok((markers, false)),
                        }
                    }
                    let more = iter.next().is_some();
                    Ok((markers, more))
                },
            );
            for seq in &plan.deletes {
                run.rows.remove(seq);
            }
            for marker in &plan.markers {
                run.dedupe.remove(marker);
            }
            rows_left -= plan.budget_used;
            if plan.remove_fence {
                self.remove(&key);
                changed += 1;
            } else {
                let summary_changed = !plan.remaining && !run.summary.compacted;
                if !plan.remaining {
                    run.summary.compacted = true;
                }
                if !plan.deletes.is_empty() || summary_changed || !plan.markers.is_empty() {
                    changed += 1;
                }
            }
        }
        changed
    }
}

fn keep_participant_proof(entry: &JournalEntry, summary: &RunSummary) -> RowDisposition {
    if matches!(entry.event, ParticipantEvent::ParticipantRunRecorded { .. }) {
        RowDisposition::HoldUntilFinal
    } else if summary.phase == 2
        && matches!(entry.event, ParticipantEvent::CompensationCompleted { .. })
    {
        RowDisposition::Keep
    } else {
        RowDisposition::Delete
    }
}

pub(crate) fn storage(error: impl std::fmt::Display) -> JournalError {
    JournalError::Storage(error.to_string().into())
}
pub(crate) fn context_key(c: &SagaContext) -> RunKey {
    (
        c.saga_id.get(),
        c.saga_type.clone(),
        c.saga_started_at_millis,
    )
}
fn event_key(saga_id: SagaId, event: &ParticipantEvent) -> Option<RunKey> {
    match event.run_scope() {
        crate::events::EventRunScope::RunBoundary {
            saga_type,
            started_at_millis,
        }
        | crate::events::EventRunScope::TerminalBoundary {
            saga_type,
            started_at_millis,
            ..
        } => Some((saga_id.get(), saga_type.into(), started_at_millis)),
        crate::events::EventRunScope::Explicit { context } => Some(context_key(context)),
        crate::events::EventRunScope::Implicit => None,
    }
}
fn validate_event_for_batch(
    saga_id: SagaId,
    expected_run: Option<&RunKey>,
    event: &ParticipantEvent,
) -> Result<Option<RunKey>, JournalError> {
    let ev_key = event_key(saga_id, event);
    if let Some(ref key) = ev_key {
        if key.0 != saga_id.get() {
            return Err(storage(format!(
                "event saga_id={} does not match target saga_id={}",
                key.0,
                saga_id.get()
            )));
        }
        validate_saga_type(&key.1)?;
        if let Some(expected) = expected_run
            && key != expected
        {
            return Err(storage(format!(
                "event run identity ({}, {}, {}) does not match target run ({}, {}, {})",
                key.0, key.1, key.2, expected.0, expected.1, expected.2
            )));
        }
    }
    Ok(ev_key)
}
fn validate_batch_events(
    saga_id: SagaId,
    expected_run: Option<&RunKey>,
    events: &[ParticipantEvent],
) -> Result<Vec<Option<RunKey>>, JournalError> {
    let mut keys = Vec::with_capacity(events.len());
    for event in events {
        keys.push(validate_event_for_batch(saga_id, expected_run, event)?);
    }
    Ok(keys)
}
fn participant_phase(event: &ParticipantEvent) -> (u8, u64) {
    match event {
        ParticipantEvent::ParticipantTerminalRecorded {
            outcome,
            recorded_at_millis,
            ..
        } => (
            match outcome {
                ParticipantTerminalKind::Completed => 1,
                ParticipantTerminalKind::Failed => 2,
                ParticipantTerminalKind::Quarantined => 3,
            },
            *recorded_at_millis,
        ),
        ParticipantEvent::Quarantined {
            quarantined_at_millis,
            ..
        } => (3, *quarantined_at_millis),
        ParticipantEvent::ParticipantReconciliationEvidence { context, .. }
        | ParticipantEvent::ParticipantEffectReconciliationEvidence { context, .. } => {
            (3, context.event_timestamp_millis)
        }
        _ => (0, 0),
    }
}
fn admission<'a>(
    context: &SagaContext,
    runs: impl Iterator<Item = (&'a RunKey, &'a RunSummary)>,
) -> Option<ParticipantAdmission> {
    let key = context_key(context);
    let mut latest = 0;
    let mut terminal = None;
    let mut quarantine = None;
    let mut active = None;
    let mut legacy = false;
    for (other, summary) in runs {
        legacy |= other.1.is_empty();
        latest = latest.max(other.2);
        if other == &key && summary.phase != 0 {
            terminal = Some(ParticipantAdmission::TerminalReplay {
                outcome: match summary.phase {
                    1 => ParticipantTerminalKind::Completed,
                    2 => ParticipantTerminalKind::Failed,
                    _ => ParticipantTerminalKind::Quarantined,
                },
            });
        }
        if summary.phase == 3 {
            quarantine = Some(ParticipantAdmission::QuarantinedReuse {
                quarantined_started_at_millis: other.2,
                reason: "quarantined durable run".into(),
            });
        }
        if other != &key && !summary.ordinary() {
            active = Some(ParticipantAdmission::ActiveRunReuse {
                active_started_at_millis: other.2,
            });
        }
    }
    if legacy {
        return Some(ParticipantAdmission::LegacyHistory);
    }
    terminal
        .or_else(|| {
            (latest > key.2).then_some(ParticipantAdmission::StaleRun {
                latest_started_at_millis: latest,
            })
        })
        .or(quarantine)
        .or(active)
}
fn intent(context: &SagaContext, triggering_event: &str, new_run: bool) -> Vec<ParticipantEvent> {
    let at = SagaContext::now_millis();
    let mut events = Vec::new();
    if new_run {
        events.push(ParticipantEvent::ParticipantRunRecorded {
            saga_type: context.saga_type.clone(),
            saga_started_at_millis: context.saga_started_at_millis,
            recorded_at_millis: at,
        });
    }
    events.push(ParticipantEvent::StepTriggered {
        triggering_event: triggering_event.into(),
        triggered_at_millis: at,
    });
    events.push(ParticipantEvent::StepExecutionStarted {
        attempt: context.attempt.saturating_add(1),
        started_at_millis: at,
    });
    events
}

/// Compatibility journal name and the unified store have identical backing state.
pub struct InMemoryParticipantStore {
    state: Mutex<MemoryRuns<JournalEntry>>,
}
impl Default for InMemoryParticipantStore {
    fn default() -> Self {
        Self::new()
    }
}
impl InMemoryParticipantStore {
    /// Creates an in-memory participant store with default terminal and protected capacities (4096 each).
    pub fn new() -> Self {
        Self::with_capacity(4096, 4096)
    }
    /// Creates an in-memory participant store with explicit terminal and protected run capacities.
    pub fn with_capacity(terminal_capacity: usize, protected_capacity: usize) -> Self {
        Self {
            state: Mutex::new(MemoryRuns::new(terminal_capacity, protected_capacity)),
        }
    }
    fn state(&self) -> Result<std::sync::MutexGuard<'_, MemoryRuns<JournalEntry>>, JournalError> {
        self.state
            .lock()
            .map_err(|_| storage("in-memory participant store lock poisoned"))
    }
    fn batch(
        state: &mut MemoryRuns<JournalEntry>,
        saga_id: SagaId,
        initial_key: Option<RunKey>,
        events: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, JournalError> {
        if events.is_empty() {
            return Ok(Vec::new());
        }
        let next = state
            .next
            .checked_add(events.len() as u64)
            .ok_or_else(|| storage("sequence space exhausted"))?;
        let ev_keys = validate_batch_events(saga_id, initial_key.as_ref(), &events)?;
        let mut current = initial_key.unwrap_or_else(|| {
            state
                .by_saga
                .get(&saga_id.get())
                .and_then(|keys| keys.iter().max_by_key(|k| (k.2, &k.1)))
                .cloned()
                .unwrap_or((saga_id.get(), "".into(), 0))
        });
        // Validate the entire batch before any mutation.
        let mut staged = Vec::new();
        let mut new_summaries = BTreeMap::<RunKey, RunSummary>::new();
        for (event, ev_key) in events.into_iter().zip(ev_keys) {
            if let Some(key) = ev_key {
                current = key;
            }
            let (mut phase, at) = participant_phase(&event);
            if current.1.is_empty() && phase != 3 {
                phase = 0;
            }
            if !state.runs.contains_key(&current) {
                new_summaries
                    .entry(current.clone())
                    .or_default()
                    .observe(phase, 0, at);
            }
            staged.push((current.clone(), event, phase, at));
        }
        let added_unresolved = new_summaries
            .values()
            .filter(|summary| !summary.ordinary())
            .count();
        if state.unresolved.len().saturating_add(added_unresolved) > state.protected_capacity {
            return Err(storage("protected run capacity exceeded"));
        }
        let mut sequences = Vec::new();
        for (key, event, phase, at) in staged {
            let sequence = state.next;
            state.next += 1;
            state.insert(
                key,
                sequence,
                JournalEntry {
                    sequence,
                    recorded_at_millis: SagaContext::now_millis(),
                    event,
                },
                phase,
                at,
            );
            sequences.push(sequence);
        }
        debug_assert_eq!(state.next, next);
        Ok(sequences)
    }
    #[cfg(test)]
    fn append_raw_untyped_for_test(
        &self,
        saga_id: SagaId,
        event: ParticipantEvent,
    ) -> Result<u64, JournalError> {
        Ok(Self::batch(&mut *self.state()?, saga_id, None, vec![event])?[0])
    }
}
impl ParticipantStore for InMemoryParticipantStore {
    fn max_run_start_millis(&self) -> Result<u64, JournalError> {
        Ok(self.state()?.max_run_start_millis)
    }

    fn append_for_run(
        &self,
        context: &SagaContext,
        event: ParticipantEvent,
    ) -> Result<u64, JournalError> {
        Ok(self.append_batch_for_run(context, vec![event])?[0])
    }
    fn read_for_saga_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Result<Vec<JournalEntry>, JournalError> {
        let state = self.state()?;
        let mut rows: Vec<_> = state
            .by_saga
            .get(&saga_id.get())
            .into_iter()
            .flatten()
            .filter(|key| {
                key.1.as_ref() == saga_type || (!saga_type.is_empty() && key.1.is_empty())
            })
            .flat_map(|key| state.runs[key].rows.values().cloned())
            .collect();
        rows.sort_by_key(|e| e.sequence);
        Ok(rows)
    }
    fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
        Ok(self
            .state()?
            .by_saga
            .keys()
            .copied()
            .map(SagaId::new)
            .collect())
    }
    fn prune_for_saga_type(&self, saga_type: &str, saga_id: SagaId) -> Result<(), JournalError> {
        let mut state = self.state()?;
        let keys: Vec<_> = state
            .by_saga
            .get(&saga_id.get())
            .into_iter()
            .flatten()
            .filter(|key| key.1.as_ref() == saga_type)
            .cloned()
            .collect();
        for key in keys {
            state.remove(&key);
        }
        Ok(())
    }

    fn check_and_mark_for_run(
        &self,
        context: &SagaContext,
        marker: &str,
    ) -> Result<bool, JournalError> {
        if context.saga_type.is_empty() {
            return Err(storage("empty saga type"));
        }
        validate_dedupe_key_len(marker)?;
        let mut state = self.state()?;
        let key = context_key(context);
        let run = state
            .runs
            .get_mut(&key)
            .ok_or_else(|| storage("marker requires durable run evidence"))?;
        Ok(run.dedupe.insert(marker.into()))
    }
    fn is_processed_for_run(
        &self,
        context: &SagaContext,
        marker: &str,
    ) -> Result<bool, JournalError> {
        if context.saga_type.is_empty() {
            return Err(storage("empty saga type"));
        }
        validate_dedupe_key_len(marker)?;
        let state = self.state()?;
        Ok(state
            .runs
            .get(&context_key(context))
            .is_some_and(|run| run.dedupe.contains(marker)))
    }
    fn remove_processed_for_run(
        &self,
        context: &SagaContext,
        marker: &str,
    ) -> Result<(), JournalError> {
        if context.saga_type.is_empty() {
            return Err(storage("empty saga type"));
        }
        if marker.len() > MAX_DEDUPE_KEY_BYTES {
            return Ok(());
        }
        let mut state = self.state()?;
        if let Some(run) = state.runs.get_mut(&context_key(context)) {
            run.dedupe.remove(marker);
        }
        Ok(())
    }
    fn append_batch_for_run(
        &self,
        context: &SagaContext,
        events: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, JournalError> {
        validate_saga_type(&context.saga_type)?;
        if events.is_empty() {
            return Ok(Vec::new());
        }
        Self::batch(
            &mut *self.state()?,
            context.saga_id,
            Some(context_key(context)),
            events,
        )
    }
    fn append_batch_for_run_if_unchanged(
        &self,
        context: &SagaContext,
        expected_last_seq: Option<u64>,
        events: Vec<ParticipantEvent>,
    ) -> Result<Option<Vec<u64>>, JournalError> {
        validate_saga_type(&context.saga_type)?;
        let key = context_key(context);
        let mut state = self.state()?;
        let actual_last_seq = state
            .runs
            .get(&key)
            .and_then(|run| run.rows.keys().next_back().copied());
        if actual_last_seq != expected_last_seq {
            return Ok(None);
        }
        if events.is_empty() {
            return Ok(Some(Vec::new()));
        }
        Self::batch(&mut state, context.saga_id, Some(key), events).map(Some)
    }
    fn admit_and_record_intent(
        &self,
        c: &SagaContext,
        dedupe_key: &str,
        triggering_event: &str,
    ) -> Result<StoreAdmission, JournalError> {
        validate_saga_type(&c.saga_type)?;
        validate_dedupe_key_len(dedupe_key)?;
        let mut state = self.state()?;
        if state
            .by_saga
            .get(&c.saga_id.get())
            .is_some_and(|keys| keys.iter().any(|k| k.1.is_empty()))
        {
            return Ok(StoreAdmission::Rejected(
                ParticipantAdmission::LegacyHistory,
            ));
        }
        if let Some(reason) = admission(
            c,
            state
                .by_saga
                .get(&c.saga_id.get())
                .into_iter()
                .flatten()
                .filter(|k| k.1 == c.saga_type)
                .map(|k| (k, &state.runs[k].summary)),
        ) {
            return Ok(StoreAdmission::Rejected(reason));
        }
        let key = context_key(c);
        if state
            .runs
            .get(&key)
            .is_some_and(|r| r.dedupe.contains(dedupe_key))
        {
            return Ok(StoreAdmission::Duplicate);
        }
        let needs_run_header = state.runs.get(&key).is_none_or(|run| {
            !run.rows
                .values()
                .any(|entry| matches!(entry.event, ParticipantEvent::ParticipantRunRecorded { .. }))
        });
        Self::batch(
            &mut state,
            c.saga_id,
            Some(key.clone()),
            intent(c, triggering_event, needs_run_header),
        )?;
        state
            .runs
            .get_mut(&key)
            .unwrap()
            .dedupe
            .insert(dedupe_key.into());
        Ok(StoreAdmission::Admitted)
    }
    fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
        {
            let mut ids: Vec<_> = self
                .state()?
                .unresolved
                .iter()
                .map(|k| SagaId::new(k.0))
                .collect();
            ids.dedup(); // Ordered index: O(U), no per-saga scans or tree inserts.
            Ok(ids)
        }
    }
    fn compact_terminal_detail(&self, batch_limit: usize) -> Result<usize, JournalError> {
        Ok(self
            .state()?
            .maintain(None, batch_limit, keep_participant_proof))
    }
    fn prune_resolved_before(
        &self,
        cutoff_millis: u64,
        batch_limit: usize,
    ) -> Result<usize, JournalError> {
        Ok(self
            .state()?
            .maintain(Some(cutoff_millis), batch_limit, |_e, _s| {
                RowDisposition::Delete
            }))
    }
}

#[cfg(feature = "lmdb")]
pub mod lmdb {
    use super::*;
    use crate::lmdb_owner::{
        IndexedStore, LmdbEnvOwner, LmdbTxError, StagedRow, decode_rkyv_with_scratch,
        decode_summary, dedupe_key, delete_prefix_cursor, has_empty_saga_type, hex, parse_row_key,
        parse_run, parse_saga_id, run_key, validate_archived_saga_context, validate_saga_context,
        with_archived_rkyv,
    };
    pub use crate::lmdb_owner::{LmdbMaintenanceConfig, LmdbOpenOptions};
    use shared_lmdb::heed;
    use shared_lmdb::heed::{
        Database,
        types::{Bytes, Str},
    };
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// LMDB-backed implementation of `ParticipantStore` scoped to a single participant key.
    #[derive(Debug)]
    pub struct LmdbParticipantStore {
        db: IndexedStore,
        dedupe: Database<Str, Bytes>,
        legacy_flag: String,
        has_legacy_untyped: AtomicBool,
    }
    impl LmdbParticipantStore {
        fn validate_participant_key(participant_key: &str) -> Result<(), JournalError> {
            if participant_key.is_empty() || participant_key.len() > 100 {
                return Err(storage("invalid participant key"));
            }
            Ok(())
        }
        /// Opens or creates a participant store for `participant_key` in the shared LMDB environment at `path`.
        pub fn open(path: &Path, participant_key: &str) -> Result<Self, JournalError> {
            Self::validate_participant_key(participant_key)?;
            Self::with_owner(
                participant_key,
                LmdbEnvOwner::acquire_schema(path).map_err(storage)?,
                None,
            )
        }
        /// Opens or creates a participant store for `participant_key` using explicit `LmdbOpenOptions`.
        pub fn open_with_options(
            path: &Path,
            participant_key: &str,
            options: LmdbOpenOptions,
        ) -> Result<Self, JournalError> {
            Self::validate_participant_key(participant_key)?;
            let owner =
                LmdbEnvOwner::acquire_schema_with_options(path, &options).map_err(storage)?;
            Self::with_owner(participant_key, owner, options.maintenance)
        }
        fn with_owner(
            participant_key: &str,
            owner: LmdbEnvOwner,
            maintenance: Option<LmdbMaintenanceConfig>,
        ) -> Result<Self, JournalError> {
            Self::validate_participant_key(participant_key)?;
            let mut db =
                IndexedStore::open(owner, "participant", format!("{}:", hex(participant_key)))
                    .map_err(storage)?;
            let legacy_flag = format!("participant:{}has_legacy_untyped", db.namespace);
            let cached_flag = db
                .with_read_txn(|rtxn| {
                    let val = match db.meta.get(rtxn, &legacy_flag).map_err(LmdbTxError::Heed)? {
                        Some("1") => Some(true),
                        Some("0") => Some(false),
                        Some(_) => Some(true),
                        None => None,
                    };
                    Ok(val)
                })
                .map_err(storage)?;
            let has_legacy = match cached_flag {
                Some(val) => val,
                None => db
                    .with_write_txn(|txn| {
                        let val = match db.meta.get(txn, &legacy_flag).map_err(LmdbTxError::Heed)? {
                            Some("1") => true,
                            Some("0") => false,
                            Some(_) => true,
                            None => {
                                let mut found = false;
                                for row in db
                                    .runs
                                    .prefix_iter(txn, &db.namespace)
                                    .map_err(LmdbTxError::Heed)?
                                {
                                    let (key, _) = row.map_err(LmdbTxError::Heed)?;
                                    if has_empty_saga_type(&db.namespace, key)
                                        .map_err(LmdbTxError::Other)?
                                    {
                                        found = true;
                                        break;
                                    }
                                }
                                db.meta
                                    .put(txn, &legacy_flag, if found { "1" } else { "0" })
                                    .map_err(LmdbTxError::Heed)?;
                                found
                            }
                        };
                        Ok(val)
                    })
                    .map_err(storage)?,
            };
            if let Some(config) = maintenance {
                let ns = db.namespace.clone();
                db.register_maintenance(&config, move |key, bytes, summary, scratch| {
                    decide_participant_compaction_row(&ns, key, bytes, summary, scratch)
                })
                .map_err(storage)?;
            }
            let dedupe = db.dedupe;
            Ok(Self {
                db,
                dedupe,
                legacy_flag,
                has_legacy_untyped: AtomicBool::new(has_legacy),
            })
        }
        fn has_legacy_untyped(&self, txn: &heed::RoTxn<'_>) -> Result<bool, JournalError> {
            if self.has_legacy_untyped.load(Ordering::Acquire) {
                return Ok(true);
            }
            if matches!(
                self.db.meta.get(txn, &self.legacy_flag).map_err(storage)?,
                Some(v) if v != "0"
            ) {
                self.has_legacy_untyped.store(true, Ordering::Release);
                return Ok(true);
            }
            Ok(false)
        }
        fn mark_legacy_committed(&self, saw_legacy: bool) {
            if saw_legacy {
                self.has_legacy_untyped.store(true, Ordering::Release);
            }
        }
        fn prune_prefix(&self, prefix: &str) -> Result<(), JournalError> {
            self.db
                .with_write_txn(|txn| {
                    // Bounded O(1)-memory loop for `runs` because `remove_summary`
                    // deletes secondary `~age:` / `~detail:` keys in the same DB.
                    let mut batch = Vec::with_capacity(64);
                    loop {
                        batch.clear();
                        for row in self
                            .db
                            .runs
                            .prefix_iter(txn, prefix)
                            .map_err(LmdbTxError::Heed)?
                        {
                            let (k, _) = row.map_err(LmdbTxError::Heed)?;
                            batch.push(k.to_owned());
                            if batch.len() == 64 {
                                break;
                            }
                        }
                        if batch.is_empty() {
                            break;
                        }
                        for run in &batch {
                            self.db.remove_summary(txn, run)?;
                        }
                    }
                    for db in [self.db.rows, self.dedupe, self.db.unresolved] {
                        delete_prefix_cursor(txn, db, prefix).map_err(LmdbTxError::Heed)?;
                    }
                    Ok(())
                })
                .map_err(storage)
        }
        fn stage_events(
            &self,
            initial_key: (RunKey, Option<RunSummary>),
            events: &[ParticipantEvent],
            ev_keys: &[Option<RunKey>],
        ) -> Result<(Vec<StagedRow<ParticipantEvent>>, bool), String> {
            let (mut current, mut known_initial) = {
                let (key, summary) = initial_key;
                let known = summary.map(|s| (run_key(&self.db.namespace, &key), s));
                (key, known)
            };
            let mut staged = Vec::with_capacity(events.len());
            let mut saw_legacy = false;
            for (event, ev_key) in events.iter().zip(ev_keys.iter()) {
                if let Some(key) = ev_key {
                    current = key.clone();
                }
                let encoded_run = run_key(&self.db.namespace, &current)?;
                let known_previous = if let Some((Ok(ref known_key), ref known_summary)) =
                    known_initial
                    && known_key == &encoded_run
                {
                    let s = known_summary.clone();
                    known_initial = None;
                    Some(s)
                } else {
                    None
                };
                let (mut phase, at_millis) = participant_phase(event);
                if current.1.is_empty() {
                    saw_legacy = true;
                    if phase != 3 {
                        phase = 0;
                    }
                }
                staged.push(StagedRow {
                    run_key: encoded_run,
                    known_previous,
                    run_start_millis: current.2,
                    phase,
                    at_millis,
                    payload: event.clone(),
                });
            }
            Ok((staged, saw_legacy))
        }
        fn batch_tx(
            &self,
            txn: &mut heed::RwTxn<'_>,
            staged: &[StagedRow<ParticipantEvent>],
            saw_legacy: bool,
        ) -> Result<Vec<u64>, LmdbTxError> {
            let mark_legacy = saw_legacy && !self.has_legacy_untyped.load(Ordering::Acquire);
            self.db.append_staged_rows(
                txn,
                staged,
                |sequence, event| {
                    let entry = JournalEntry {
                        sequence,
                        recorded_at_millis: SagaContext::now_millis(),
                        event: event.clone(),
                    };
                    rkyv::to_bytes::<rkyv::rancor::Error>(&entry).map_err(|e| e.to_string())
                },
                |txn| {
                    if mark_legacy {
                        self.db
                            .meta
                            .put(txn, &self.legacy_flag, "1")
                            .map_err(LmdbTxError::Heed)?;
                    }
                    Ok(())
                },
            )
        }
        #[cfg(test)]
        pub(super) fn append_raw_untyped_for_test(
            &self,
            saga_id: SagaId,
            event: ParticipantEvent,
        ) -> Result<u64, JournalError> {
            let events = vec![event];
            let ev_keys = validate_batch_events(saga_id, None, &events)?;
            let (staged, saw_legacy) = self
                .stage_events(((saga_id.get(), "".into(), 0), None), &events, &ev_keys)
                .map_err(storage)?;
            let sequences = self
                .db
                .with_write_txn(|txn| self.batch_tx(txn, &staged, saw_legacy))
                .map_err(storage)?;
            self.mark_legacy_committed(saw_legacy);
            Ok(sequences[0])
        }
        #[cfg(test)]
        pub(super) fn seed_next_sequence_for_test(&self, value: u64) {
            let mut txn = self.db.env().write_txn().unwrap();
            self.db
                .meta
                .put(&mut txn, &self.db.counter, &value.to_string())
                .unwrap();
            txn.commit().unwrap();
        }
        #[cfg(test)]
        pub(super) fn legacy_flag_is_set_for_test(&self) -> bool {
            self.has_legacy_untyped.load(Ordering::Acquire)
        }
    }
    impl ParticipantStore for LmdbParticipantStore {
        fn max_run_start_millis(&self) -> Result<u64, JournalError> {
            self.db.max_run_start_millis().map_err(storage)
        }

        fn append_for_run(
            &self,
            context: &SagaContext,
            event: ParticipantEvent,
        ) -> Result<u64, JournalError> {
            Ok(self.append_batch_for_run(context, vec![event])?[0])
        }
        fn read_for_saga_type(
            &self,
            saga_type: &str,
            saga_id: SagaId,
        ) -> Result<Vec<JournalEntry>, JournalError> {
            self.db
                .with_read_txn(|txn| {
                    let mut rows = Vec::new();
                    let mut scratch = rkyv::util::AlignedVec::<16>::new();
                    let primary = self.db.saga_type_prefix(saga_type, saga_id.get());
                    for row in self
                        .db
                        .rows
                        .prefix_iter(txn, &primary)
                        .map_err(LmdbTxError::Heed)?
                    {
                        let (key, bytes) = row.map_err(LmdbTxError::Heed)?;
                        let (_, entry) = decode_indexed_entry_inner(
                            &self.db.namespace,
                            Some(saga_id),
                            key,
                            bytes,
                            Some(&mut scratch),
                        )
                        .map_err(LmdbTxError::Other)?;
                        rows.push(entry);
                    }
                    if !saga_type.is_empty()
                        && self.has_legacy_untyped(txn).map_err(|e| LmdbTxError::Other(e.to_string()))?
                    {
                        let legacy = self.db.saga_type_prefix("", saga_id.get());
                        for row in self
                            .db
                            .rows
                            .prefix_iter(txn, &legacy)
                            .map_err(LmdbTxError::Heed)?
                        {
                            let (key, bytes) = row.map_err(LmdbTxError::Heed)?;
                            let (_, entry) = decode_indexed_entry_inner(
                                &self.db.namespace,
                                Some(saga_id),
                                key,
                                bytes,
                                Some(&mut scratch),
                            )
                            .map_err(LmdbTxError::Other)?;
                            rows.push(entry);
                        }
                    }
                    rows.sort_by_key(|e| e.sequence);
                    Ok(rows)
                })
                .map_err(storage)
        }
        fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
            self.db
                .with_read_txn(|txn| {
                    let mut ids = Vec::new();
                    for row in self
                        .db
                        .runs
                        .prefix_iter(txn, &self.db.namespace)
                        .map_err(LmdbTxError::Heed)?
                    {
                        let (key, _) = row.map_err(LmdbTxError::Heed)?;
                        let id = SagaId::new(
                            parse_saga_id(&self.db.namespace, key).map_err(LmdbTxError::Other)?,
                        );
                        if ids.last() != Some(&id) {
                            ids.push(id);
                        }
                    }
                    Ok(ids)
                })
                .map_err(storage)
        }
        fn prune_for_saga_type(
            &self,
            saga_type: &str,
            saga_id: SagaId,
        ) -> Result<(), JournalError> {
            self.prune_prefix(&self.db.saga_type_prefix(saga_type, saga_id.get()))
        }

        fn is_processed_for_run(
            &self,
            context: &SagaContext,
            marker: &str,
        ) -> Result<bool, JournalError> {
            if context.saga_type.is_empty() {
                return Err(storage("empty saga type"));
            }
            validate_dedupe_key_len(marker)?;
            let run = run_key(&self.db.namespace, &context_key(context)).map_err(storage)?;
            let key = dedupe_key(&run, marker).map_err(storage)?;
            self.db
                .with_read_txn(|rtxn| {
                    Ok(self.dedupe.get(rtxn, &key).map_err(LmdbTxError::Heed)?.is_some())
                })
                .map_err(storage)
        }
        fn check_and_mark_for_run(
            &self,
            context: &SagaContext,
            marker: &str,
        ) -> Result<bool, JournalError> {
            if context.saga_type.is_empty() {
                return Err(storage("empty saga type"));
            }
            let run = run_key(&self.db.namespace, &context_key(context)).map_err(storage)?;
            let key = dedupe_key(&run, marker).map_err(storage)?;
            // Fast path: avoid acquiring an exclusive write transaction / fsync
            // when the marker already exists or run evidence is absent.
            let already_marked = self
                .db
                .with_read_txn(|rtxn| {
                    if self
                        .db
                        .runs
                        .get(rtxn, &run)
                        .map_err(LmdbTxError::Heed)?
                        .is_none()
                    {
                        return Err(LmdbTxError::Other(
                            "marker requires durable run evidence".into(),
                        ));
                    }
                    Ok(self.dedupe.get(rtxn, &key).map_err(LmdbTxError::Heed)?.is_some())
                })
                .map_err(storage)?;
            if already_marked {
                return Ok(false);
            }
            self.db
                .with_write_txn(|txn| {
                    if self
                        .db
                        .runs
                        .get(txn, &run)
                        .map_err(LmdbTxError::Heed)?
                        .is_none()
                    {
                        return Err(LmdbTxError::Other(
                            "marker requires durable run evidence".into(),
                        ));
                    }
                    if self
                        .dedupe
                        .get(txn, &key)
                        .map_err(LmdbTxError::Heed)?
                        .is_some()
                    {
                        return Ok(false);
                    }
                    self.dedupe.put(txn, &key, &[]).map_err(LmdbTxError::Heed)?;
                    Ok(true)
                })
                .map_err(storage)
        }
        fn remove_processed_for_run(
            &self,
            context: &SagaContext,
            marker: &str,
        ) -> Result<(), JournalError> {
            if context.saga_type.is_empty() {
                return Err(storage("empty saga type"));
            }
            if marker.len() > MAX_DEDUPE_KEY_BYTES {
                return Ok(());
            }
            let run = run_key(&self.db.namespace, &context_key(context)).map_err(storage)?;
            let key = dedupe_key(&run, marker).map_err(storage)?;
            self.db
                .with_write_txn(|txn| {
                    self.dedupe.delete(txn, &key).map_err(LmdbTxError::Heed)?;
                    Ok(())
                })
                .map_err(storage)
        }
        fn append_batch_for_run(
            &self,
            context: &SagaContext,
            events: Vec<ParticipantEvent>,
        ) -> Result<Vec<u64>, JournalError> {
            validate_saga_type(&context.saga_type)?;
            if events.is_empty() {
                return Ok(Vec::new());
            }
            let expected = context_key(context);
            let ev_keys = validate_batch_events(context.saga_id, Some(&expected), &events)?;
            let (staged, saw_legacy) = self
                .stage_events((expected, None), &events, &ev_keys)
                .map_err(storage)?;
            let sequences = self
                .db
                .with_write_txn(|txn| self.batch_tx(txn, &staged, saw_legacy))
                .map_err(storage)?;
            self.mark_legacy_committed(saw_legacy);
            Ok(sequences)
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            context: &SagaContext,
            expected_last_seq: Option<u64>,
            events: Vec<ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, JournalError> {
            validate_saga_type(&context.saga_type)?;
            let expected = context_key(context);
            let ev_keys = validate_batch_events(context.saga_id, Some(&expected), &events)?;
            let encoded_run = run_key(&self.db.namespace, &expected).map_err(storage)?;
            let (staged, saw_legacy) = self
                .stage_events((expected, None), &events, &ev_keys)
                .map_err(storage)?;
            let result = self
                .db
                .with_write_txn(|txn| {
                    let actual_last_seq = self
                        .db
                        .rows
                        .rev_prefix_iter(txn, &encoded_run)
                        .map_err(LmdbTxError::Heed)?
                        .next()
                        .transpose()
                        .map_err(LmdbTxError::Heed)?
                        .map(|(key, _)| {
                            parse_row_key(key)
                                .map(|(_, seq)| seq)
                                .map_err(LmdbTxError::Other)
                        })
                        .transpose()?;
                    if actual_last_seq != expected_last_seq {
                        return Ok(None);
                    }
                    if staged.is_empty() {
                        return Ok(Some(Vec::new()));
                    }
                    self.batch_tx(txn, &staged, saw_legacy).map(Some)
                })
                .map_err(storage)?;
            if result.is_some() {
                self.mark_legacy_committed(saw_legacy);
            }
            Ok(result)
        }
        fn admit_and_record_intent(
            &self,
            c: &SagaContext,
            marker_key: &str,
            triggering_event: &str,
        ) -> Result<StoreAdmission, JournalError> {
            validate_saga_type(&c.saga_type)?;
            let run_id = context_key(c);
            let key = run_key(&self.db.namespace, &run_id).map_err(storage)?;
            let marker = dedupe_key(&key, marker_key).map_err(storage)?;
            let legacy_prefix = self.db.saga_type_prefix("", c.saga_id.get());
            let type_prefix = self.db.saga_type_prefix(&c.saga_type, c.saga_id.get());
            let (outcome, saw_legacy) = self
                .db
                .with_write_txn(|txn| {
                    if self
                        .db
                        .runs
                        .prefix_iter(txn, &legacy_prefix)
                        .map_err(LmdbTxError::Heed)?
                        .next()
                        .is_some()
                    {
                        return Ok((
                            StoreAdmission::Rejected(ParticipantAdmission::LegacyHistory),
                            false,
                        ));
                    }
                    // Indexed per-(saga_id, saga_type) summaries only, never history scans.
                    let mut summaries = Vec::new();
                    for row in self
                        .db
                        .runs
                        .prefix_iter(txn, &type_prefix)
                        .map_err(LmdbTxError::Heed)?
                    {
                        let (k, bytes) = row.map_err(LmdbTxError::Heed)?;
                        summaries.push((
                            parse_run(&self.db.namespace, k).map_err(LmdbTxError::Other)?,
                            decode_summary(bytes).map_err(LmdbTxError::Other)?,
                        ));
                    }
                    if let Some(reason) = admission(c, summaries.iter().map(|(k, s)| (k, s))) {
                        return Ok((StoreAdmission::Rejected(reason), false));
                    }
                    if self
                        .dedupe
                        .get(txn, &marker)
                        .map_err(LmdbTxError::Heed)?
                        .is_some()
                    {
                        return Ok((StoreAdmission::Duplicate, false));
                    }
                    let existing_summary = summaries
                        .into_iter()
                        .find(|(k, _)| k == &run_id)
                        .map(|(_, s)| s);
                    let needs_run_header = match existing_summary {
                        None => true,
                        Some(_) => {
                            let mut found_header = false;
                            let mut scratch = rkyv::util::AlignedVec::<16>::new();
                            for row in self
                                .db
                                .rows
                                .prefix_iter(txn, &key)
                                .map_err(LmdbTxError::Heed)?
                            {
                                let (_, bytes) = row.map_err(LmdbTxError::Heed)?;
                                let is_header = with_archived_rkyv::<JournalEntry, _>(
                                    bytes,
                                    Some(&mut scratch),
                                    |archived| {
                                        Ok(matches!(
                                            archived.event,
                                            crate::events::ArchivedParticipantEvent::ParticipantRunRecorded { .. }
                                        ))
                                    },
                                )
                                .map_err(LmdbTxError::Other)?;
                                if is_header {
                                    found_header = true;
                                    break;
                                }
                            }
                            !found_header
                        }
                    };
                    // Stage marker first: any later serialization/map-full/sequence error
                    // aborts it along with rows, summaries, indexes and the sequence.
                    self.dedupe
                        .put(txn, &marker, &[])
                        .map_err(LmdbTxError::Heed)?;
                    let intent_events = intent(c, triggering_event, needs_run_header);
                    let ev_keys = validate_batch_events(c.saga_id, Some(&run_id), &intent_events)
                        .map_err(|e| LmdbTxError::Other(e.to_string()))?;
                    let (staged, saw_legacy) = self
                        .stage_events((run_id.clone(), existing_summary), &intent_events, &ev_keys)
                        .map_err(LmdbTxError::Other)?;
                    self.batch_tx(txn, &staged, saw_legacy)?;
                    Ok((StoreAdmission::Admitted, saw_legacy))
                })
                .map_err(storage)?;
            self.mark_legacy_committed(saw_legacy);
            Ok(outcome)
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
            self.db
                .with_read_txn(|txn| {
                    let mut ids = Vec::new();
                    for row in self
                        .db
                        .unresolved
                        .prefix_iter(txn, &self.db.namespace)
                        .map_err(LmdbTxError::Heed)?
                    {
                        let (key, _) = row.map_err(LmdbTxError::Heed)?;
                        let id = SagaId::new(
                            parse_saga_id(&self.db.namespace, key).map_err(LmdbTxError::Other)?,
                        );
                        if ids.last() != Some(&id) {
                            ids.push(id);
                        }
                    }
                    Ok(ids)
                })
                .map_err(storage)
        }
        fn compact_terminal_detail(&self, batch_limit: usize) -> Result<usize, JournalError> {
            self.db
                .maintain(
                    None,
                    batch_limit,
                    |key, bytes, summary, scratch| {
                        decide_participant_compaction_row(
                            &self.db.namespace,
                            key,
                            bytes,
                            summary,
                            scratch,
                        )
                    },
                    Some(self.dedupe),
                )
                .map_err(storage)
        }
        fn prune_resolved_before(
            &self,
            cutoff_millis: u64,
            batch_limit: usize,
        ) -> Result<usize, JournalError> {
            self.db
                .maintain(
                    Some(cutoff_millis),
                    batch_limit,
                    |_, _, _, _| Ok(RowDisposition::Delete),
                    Some(self.dedupe),
                )
                .map_err(storage)
        }
        fn storage_namespace_id(&self) -> Option<(Box<str>, Box<str>)> {
            Some((
                self.db.env_identity_token().into_boxed_str(),
                self.db.namespace.clone().into_boxed_str(),
            ))
        }
    }
    fn decode_indexed_entry_inner(
        namespace: &str,
        expected_saga_id: Option<SagaId>,
        key: &str,
        bytes: &[u8],
        scratch: Option<&mut rkyv::util::AlignedVec<16>>,
    ) -> Result<(RunKey, JournalEntry), String> {
        let entry: JournalEntry = decode_rkyv_with_scratch(bytes, scratch)?;
        let (run_prefix, seq) = parse_row_key(key)?;
        if seq != entry.sequence {
            return Err("participant index row sequence mismatch".into());
        }
        let parsed_run = parse_run(namespace, run_prefix)?;
        if let Some(expected) = expected_saga_id
            && parsed_run.0 != expected.get()
        {
            return Err("participant index row saga_id mismatch".into());
        }
        let target_saga_id = expected_saga_id.unwrap_or_else(|| SagaId::new(parsed_run.0));
        if let crate::events::EventRunScope::Explicit { context } = entry.event.run_scope() {
            validate_saga_context(context)?;
        }
        if let Some(ev_key) = event_key(target_saga_id, &entry.event)
            && ev_key != parsed_run
        {
            return Err("participant index row identity mismatch".into());
        }
        Ok((parsed_run, entry))
    }
    fn decide_participant_compaction_row(
        namespace: &str,
        key: &str,
        bytes: &[u8],
        summary: &RunSummary,
        scratch: &mut rkyv::util::AlignedVec<16>,
    ) -> Result<RowDisposition, String> {
        use crate::events::ArchivedParticipantEvent as E;
        let (run_prefix, seq) = parse_row_key(key)?;
        let parsed_run = parse_run(namespace, run_prefix)?;
        with_archived_rkyv::<JournalEntry, _>(bytes, Some(scratch), |archived| {
            if archived.sequence.to_native() != seq {
                return Err("participant index row sequence mismatch".into());
            }
            let explicit_identity: Option<(u64, &str, u64)> = match &archived.event {
                E::ParticipantRunRecorded {
                    saga_type,
                    saga_started_at_millis,
                    ..
                }
                | E::ParticipantTerminalRecorded {
                    saga_type,
                    saga_started_at_millis,
                    ..
                } => Some((parsed_run.0, saga_type, saga_started_at_millis.to_native())),
                E::AcceptedDeadlineRenewed { context, .. }
                | E::CompensationRequestRecorded { context, .. }
                | E::AcceptedStepRecorded { context, .. }
                | E::AcceptedCompensationRecorded { context, .. }
                | E::ParticipantReconciliationEvidence { context, .. }
                | E::ParticipantDependencyCompletedRecorded { context, .. }
                | E::ParticipantEffectReconciliationEvidence { context, .. } => {
                    validate_archived_saga_context(context)?;
                    Some((
                        context.saga_id.0.to_native(),
                        &context.saga_type,
                        context.saga_started_at_millis.to_native(),
                    ))
                }
                E::ParticipantForwardOutcomeRecorded { outcome } => {
                    validate_archived_saga_context(&outcome.context)?;
                    Some((
                        outcome.context.saga_id.0.to_native(),
                        &outcome.context.saga_type,
                        outcome.context.saga_started_at_millis.to_native(),
                    ))
                }
                E::StepTriggered { .. }
                | E::StepExecutionStarted { .. }
                | E::StepExecutionCompleted { .. }
                | E::StepExecutionFailed { .. }
                | E::CompensationStarted { .. }
                | E::CompensationCompleted { .. }
                | E::CompensationFailed { .. }
                | E::Quarantined { .. } => None,
            };
            if let Some((ev_saga_id, ev_saga_type, ev_started_at)) = explicit_identity
                && (ev_saga_id != parsed_run.0
                    || ev_saga_type != parsed_run.1.as_ref()
                    || ev_started_at != parsed_run.2)
            {
                return Err("participant index row identity mismatch".into());
            }
            let disposition = if matches!(archived.event, E::ParticipantRunRecorded { .. }) {
                RowDisposition::HoldUntilFinal
            } else if summary.phase == 2
                && matches!(archived.event, E::CompensationCompleted { .. })
            {
                RowDisposition::Keep
            } else {
                RowDisposition::Delete
            };
            Ok(disposition)
        })
    }
}
