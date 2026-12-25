#![cfg(feature = "lmdb")]

use std::path::Path;

use icanact_saga_choreography::resolver::{
    TerminalResolverJournalEntry, TerminalResolverJournalError,
};
use icanact_saga_choreography::{
    InMemoryTerminalResolverJournal, LmdbOpenOptions, LmdbTerminalResolverJournal,
    SagaChoreographyEvent, SagaContext, SagaId, TerminalResolverJournal,
};
use shared_lmdb::heed;
use shared_lmdb::heed::EnvOpenOptions;
use shared_lmdb::heed::types::{Bytes, Str};

fn ctx(saga_id: u64, saga_type: &str, started_at: u64) -> SagaContext {
    SagaContext::try_from_parts(
        SagaId::new(saga_id),
        saga_type,
        "step",
        1,
        1,
        1,
        0,
        0,
        [0; 32],
        started_at,
        started_at,
    )
    .expect("valid test context")
}

fn started(saga_id: u64, saga_type: &str, started_at: u64, len: usize) -> SagaChoreographyEvent {
    SagaChoreographyEvent::SagaStarted {
        context: ctx(saga_id, saga_type, started_at),
        payload: vec![9; len],
    }
}

fn step(saga_id: u64, saga_type: &str, started_at: u64) -> SagaChoreographyEvent {
    SagaChoreographyEvent::StepStarted {
        context: ctx(saga_id, saga_type, started_at),
    }
}

fn completed(saga_id: u64, saga_type: &str, started_at: u64) -> SagaChoreographyEvent {
    SagaChoreographyEvent::SagaCompleted {
        context: ctx(saga_id, saga_type, started_at),
    }
}

fn quarantined(saga_id: u64, saga_type: &str, started_at: u64) -> SagaChoreographyEvent {
    SagaChoreographyEvent::SagaQuarantined {
        context: ctx(saga_id, saga_type, started_at),
        reason: "r".into(),
        step: "s".into(),
        participant_id: "p".into(),
    }
}

fn tamper_rows(
    path: &Path,
    map_size: usize,
    edit: impl FnOnce(&heed::Database<Str, Bytes>, &mut heed::RwTxn<'_>),
) {
    let env = unsafe {
        EnvOpenOptions::new()
            .read_txn_without_tls()
            .max_dbs(16)
            .map_size(map_size)
            .open(path)
    }
    .unwrap();
    let mut wtxn = env.write_txn().unwrap();
    let rows = env
        .open_database::<Str, Bytes>(&wtxn, Some("resolver_events"))
        .unwrap()
        .unwrap();
    edit(&rows, &mut wtxn);
    wtxn.commit().unwrap();
}

#[test]
fn varied_payload_lengths_survive_live_read_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let journal = LmdbTerminalResolverJournal::open(dir.path(), "a").unwrap();
    for len in 0..8usize {
        let seq = journal
            .append(started(100 + len as u64, "a", 1, len))
            .unwrap();
        assert_eq!(seq, len as u64 + 1);
    }
    let check = |entries: Vec<TerminalResolverJournalEntry>| {
        assert_eq!(entries.len(), 8);
        for (len, entry) in entries.iter().enumerate() {
            assert_eq!(entry.sequence, len as u64 + 1);
            assert_eq!(entry.event, started(100 + len as u64, "a", 1, len));
        }
    };
    check(journal.read_all().unwrap());
    drop(journal);
    let reopened = LmdbTerminalResolverJournal::open(dir.path(), "a").unwrap();
    check(reopened.read_all().unwrap());
    // Appending after reopen keeps the sequence monotonic.
    assert_eq!(reopened.append(started(1, "a", 1, 3)).unwrap(), 9);
}

#[test]
fn corrupted_rows_remain_errors() {
    for corrupt in [
        |bytes: &[u8]| bytes[..bytes.len() - 5].to_vec(),
        |bytes: &[u8]| vec![0xff; bytes.len()],
        |_: &[u8]| Vec::new(),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let journal = LmdbTerminalResolverJournal::open(dir.path(), "a").unwrap();
        journal.append(started(1, "a", 1, 3)).unwrap();
        journal.append(started(2, "a", 1, 4)).unwrap();
        journal.append(completed(2, "a", 1)).unwrap();
        drop(journal);
        tamper_rows(dir.path(), 1024 * 1024 * 1024, |rows, wtxn| {
            let key = rows
                .iter(wtxn)
                .unwrap()
                .map(|row| row.unwrap().0.to_owned())
                .find(|key| key.ends_with(&format!(":{:020}", 2)))
                .unwrap();
            let original = rows.get(wtxn, &key).unwrap().unwrap().to_vec();
            rows.put(wtxn, &key, &corrupt(&original)).unwrap();
        });
        let journal = LmdbTerminalResolverJournal::open(dir.path(), "a").unwrap();
        assert!(matches!(
            journal.read_all(),
            Err(TerminalResolverJournalError::Storage(_))
        ));
        let before = journal.compact_terminal_detail(256);
        assert!(before.is_err(), "compaction must not trust corrupt rows");
    }
}

#[test]
fn compaction_keeps_unresolved_runs_and_terminal_fences() {
    let dir = tempfile::tempdir().unwrap();
    let journal = LmdbTerminalResolverJournal::open(dir.path(), "a").unwrap();
    // Run 1: completed. Run 2: unresolved. Run 3: quarantined.
    // Run 4: same saga id/type as run 1 but a later start, unresolved.
    journal.append(started(1, "a", 10, 1)).unwrap(); // 1
    journal.append(started(2, "a", 10, 2)).unwrap(); // 2
    journal.append(started(3, "a", 10, 3)).unwrap(); // 3
    journal.append(step(1, "a", 10)).unwrap(); // 4
    journal.append(step(2, "a", 10)).unwrap(); // 5
    journal.append(completed(1, "a", 10)).unwrap(); // 6
    journal.append(quarantined(3, "a", 10)).unwrap(); // 7
    journal.append(started(1, "a", 20, 4)).unwrap(); // 8
    let other = LmdbTerminalResolverJournal::open(dir.path(), "b").unwrap();
    other.append(started(1, "b", 10, 5)).unwrap(); // other type, unresolved in its own namespace

    let removed = journal.compact_terminal_detail(256).unwrap();
    assert_eq!(
        removed, 1,
        "quarantined runs are unresolved: all their evidence must remain"
    );

    let kept: Vec<u64> = journal
        .read_all()
        .unwrap()
        .iter()
        .map(|entry| entry.sequence)
        .collect();
    assert_eq!(kept, vec![2, 3, 5, 6, 7, 8]);
    assert_eq!(other.read_all().unwrap().len(), 1);

    // Idempotent, and sequence numbering stays monotonic and never reused.
    assert_eq!(journal.compact_terminal_detail(256).unwrap(), 0);
    assert_eq!(journal.append(completed(2, "a", 10)).unwrap(), 9);
    drop(journal);
    drop(other);
    let reopened = LmdbTerminalResolverJournal::open(dir.path(), "a").unwrap();
    let seqs: Vec<u64> = reopened
        .read_all()
        .unwrap()
        .iter()
        .map(|entry| entry.sequence)
        .collect();
    assert_eq!(seqs, vec![2, 3, 5, 6, 7, 8, 9]);
    assert_eq!(reopened.append(step(9, "a", 1)).unwrap(), 10);
    let reopened_other = LmdbTerminalResolverJournal::open(dir.path(), "b").unwrap();
    assert_eq!(reopened_other.read_all().unwrap().len(), 1);
}

#[test]
fn small_map_size_fails_visibly_without_losing_old_records() {
    let dir = tempfile::tempdir().unwrap();
    let map_size = 256 * 1024;
    let journal = LmdbTerminalResolverJournal::open_with_options(
        dir.path(),
        "a",
        LmdbOpenOptions::new(map_size),
    )
    .unwrap();
    let mut accepted = Vec::new();
    let mut failure = None;
    for id in 0..10_000u64 {
        match journal.append(started(id, "a", 1, 2048)) {
            Ok(sequence) => accepted.push(sequence),
            Err(error) => {
                failure = Some(error);
                break;
            }
        }
    }
    let failure = failure.expect("journal must report capacity exhaustion");
    assert!(matches!(failure, TerminalResolverJournalError::Storage(_)));
    assert!(!accepted.is_empty());
    let entries = journal.read_all().unwrap();
    let seqs: Vec<u64> = entries.iter().map(|entry| entry.sequence).collect();
    assert_eq!(seqs, accepted, "failed append must not lose or add rows");
}

fn failed(saga_id: u64, saga_type: &str, started_at: u64) -> SagaChoreographyEvent {
    SagaChoreographyEvent::SagaFailed {
        context: ctx(saga_id, saga_type, started_at),
        reason: "ordinary".into(),
        failure: None,
    }
}

fn effect(saga_id: u64, saga_type: &str, started_at: u64, trace: u64) -> SagaChoreographyEvent {
    let context = ctx(saga_id, saga_type, started_at).with_trace_id(trace);
    SagaChoreographyEvent::step_completed(context, vec![1], vec![1], true)
}

fn sequences(entries: &[TerminalResolverJournalEntry]) -> Vec<u64> {
    entries.iter().map(|entry| entry.sequence).collect()
}

#[test]
fn in_memory_journal_reads_one_saga_in_sequence_order() {
    let journal = InMemoryTerminalResolverJournal::default();
    journal.append(started(1, "a", 1, 1)).unwrap(); // 0
    journal.append(started(2, "a", 1, 1)).unwrap(); // 1
    journal.append(step(1, "a", 1)).unwrap(); // 2
    journal.append(completed(1, "a", 1)).unwrap(); // 3
    assert_eq!(
        sequences(
            &journal
                .read_saga_for_type_bounded("a", SagaId::new(1), 256)
                .unwrap()
        ),
        vec![1, 3, 4]
    );
    assert_eq!(
        sequences(
            &journal
                .read_saga_for_type_bounded("a", SagaId::new(2), 256)
                .unwrap()
        ),
        vec![2]
    );
    assert!(
        journal
            .read_saga_for_type_bounded("a", SagaId::new(3), 256)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn lmdb_per_saga_lookup_is_bounded_ordered_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let journal = LmdbTerminalResolverJournal::open(dir.path(), "a").unwrap();
    // Ids that share a decimal prefix must not bleed into each other.
    for id in [1u64, 10, 100, 1] {
        journal.append(started(id, "a", id, 1)).unwrap();
    }
    journal.append(completed(1, "a", 1)).unwrap();
    let check = |journal: &LmdbTerminalResolverJournal| {
        assert_eq!(
            sequences(
                &journal
                    .read_saga_for_type_bounded("a", SagaId::new(1), 256)
                    .unwrap()
            ),
            vec![1, 4, 5]
        );
        assert_eq!(
            sequences(
                &journal
                    .read_saga_for_type_bounded("a", SagaId::new(10), 256)
                    .unwrap()
            ),
            vec![2]
        );
        assert_eq!(
            sequences(
                &journal
                    .read_saga_for_type_bounded("a", SagaId::new(100), 256)
                    .unwrap()
            ),
            vec![3]
        );
        assert!(
            journal
                .read_saga_for_type_bounded("a", SagaId::new(u64::MAX), 256)
                .unwrap()
                .is_empty()
        );
    };
    check(&journal);
    drop(journal);
    check(&LmdbTerminalResolverJournal::open(dir.path(), "a").unwrap());
}

#[test]
fn lmdb_old_or_unversioned_schema_is_rejected_without_relabeling_rows() {
    for version in [Some("1"), Some("2"), Some("3"), None] {
        let dir = tempfile::tempdir().unwrap();
        {
            let journal = LmdbTerminalResolverJournal::open(dir.path(), "a").unwrap();
            journal.append(started(7, "a", 1, 1)).unwrap();
        }
        let env = unsafe {
            EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(16)
                .map_size(1024 * 1024 * 1024)
                .open(dir.path())
        }
        .unwrap();
        let mut txn = env.write_txn().unwrap();
        let meta = env
            .open_database::<Str, Str>(&txn, Some("meta"))
            .unwrap()
            .unwrap();
        let rows = env
            .open_database::<Str, Bytes>(&txn, Some("resolver_events"))
            .unwrap()
            .unwrap();
        let before: Vec<_> = rows
            .iter(&txn)
            .unwrap()
            .map(|row| {
                let (key, value) = row.unwrap();
                (key.to_owned(), value.to_vec())
            })
            .collect();
        match version {
            Some(version) => meta.put(&mut txn, "schema_version", version).unwrap(),
            None => {
                meta.delete(&mut txn, "schema_version").unwrap();
            }
        }
        txn.commit().unwrap();
        assert!(LmdbTerminalResolverJournal::open(dir.path(), "a").is_err());
        let txn = env.read_txn().unwrap();
        assert_eq!(meta.get(&txn, "schema_version").unwrap(), version);
        let after: Vec<_> = rows
            .iter(&txn)
            .unwrap()
            .map(|row| {
                let (key, value) = row.unwrap();
                (key.to_owned(), value.to_vec())
            })
            .collect();
        assert_eq!(
            before, after,
            "failed open must not rewrite old recovery evidence"
        );
    }
}

#[test]
fn lmdb_compaction_keeps_lookup_consistent_and_retains_failed_run_effect_fingerprints() {
    let dir = tempfile::tempdir().unwrap();
    let journal = LmdbTerminalResolverJournal::open(dir.path(), "a").unwrap();
    // Run 1 succeeded (detail removable); run 2 failed after a compensable effect.
    journal.append(started(1, "a", 10, 1)).unwrap(); // 1
    journal.append(effect(1, "a", 10, 5)).unwrap(); // 2
    journal.append(completed(1, "a", 10)).unwrap(); // 3
    journal.append(started(2, "a", 10, 1)).unwrap(); // 4
    journal.append(step(2, "a", 10)).unwrap(); // 5
    journal.append(effect(2, "a", 10, 6)).unwrap(); // 6
    journal.append(failed(2, "a", 10)).unwrap(); // 7

    assert_eq!(journal.compact_terminal_detail(256).unwrap(), 2);
    let kept = |id| {
        sequences(
            &journal
                .read_saga_for_type_bounded("a", SagaId::new(id), 256)
                .unwrap(),
        )
    };
    assert_eq!(kept(1), vec![3], "only the completion fence remains");
    assert_eq!(
        kept(2),
        vec![6, 7],
        "a failed run keeps its compensable-effect fingerprint and fence"
    );
    // The lookup index and the rows agree after compaction and reopen.
    let all = sequences(&journal.read_all().unwrap());
    assert_eq!(all, vec![3, 6, 7]);
    drop(journal);
    let reopened = LmdbTerminalResolverJournal::open(dir.path(), "a").unwrap();
    assert_eq!(
        sequences(
            &reopened
                .read_saga_for_type_bounded("a", SagaId::new(2), 256)
                .unwrap()
        ),
        vec![6, 7]
    );
    assert_eq!(reopened.compact_terminal_detail(256).unwrap(), 0);
}

#[test]
fn per_saga_lookup_refuses_excess_detail_without_returning_a_partial_history() {
    let memory = InMemoryTerminalResolverJournal::default();
    let dir = tempfile::tempdir().unwrap();
    let lmdb = LmdbTerminalResolverJournal::open(dir.path(), "a").unwrap();
    for journal in [&memory as &dyn TerminalResolverJournal, &lmdb] {
        journal.append(started(901, "a", 1, 1)).unwrap();
        journal.append(completed(901, "a", 1)).unwrap();
        let error = journal
            .read_saga_for_type_bounded("a", SagaId::new(901), 1)
            .unwrap_err();
        assert!(error.to_string().contains("capacity"), "{error}");
        assert_eq!(
            journal
                .read_saga_for_type_bounded("a", SagaId::new(901), 2)
                .unwrap()
                .len(),
            2
        );
        assert!(
            journal
                .read_saga_for_type_bounded("a", SagaId::new(902), 0)
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn lmdb_failed_append_leaves_rows_and_lookup_index_consistent() {
    let dir = tempfile::tempdir().unwrap();
    let journal = LmdbTerminalResolverJournal::open_with_options(
        dir.path(),
        "a",
        LmdbOpenOptions::new(256 * 1024),
    )
    .unwrap();
    let mut failed_at = None;
    for id in 1..=10_000u64 {
        if journal.append(started(id % 5, "a", id, 2048)).is_err() {
            failed_at = Some(id);
            break;
        }
    }
    assert!(failed_at.is_some(), "the small map must fill up visibly");
    let all = journal.read_all().unwrap();
    for id in 0..5u64 {
        let expected: Vec<u64> = all
            .iter()
            .filter(|entry| entry.event.context().saga_id() == SagaId::new(id))
            .map(|entry| entry.sequence)
            .collect();
        assert_eq!(
            sequences(
                &journal
                    .read_saga_for_type_bounded("a", SagaId::new(id), 10_000)
                    .unwrap()
            ),
            expected,
            "index and rows must commit or fail together (id {id})"
        );
    }
}

#[test]
fn indexed_streaming_compaction_and_explicit_pruning_preserve_protected_runs() {
    let memory = InMemoryTerminalResolverJournal::default();
    let dir = tempfile::tempdir().unwrap();
    let lmdb = LmdbTerminalResolverJournal::open(dir.path(), "a").unwrap();
    for journal in [&memory as &dyn TerminalResolverJournal, &lmdb] {
        journal.append(started(1, "a", 10, 1)).unwrap();
        journal.append(completed(1, "a", 10)).unwrap();
        journal.append(started(2, "a", 10, 1)).unwrap();
        journal.append(effect(2, "a", 10, 2)).unwrap();
        journal.append(failed(2, "a", 10)).unwrap();
        journal.append(started(3, "a", 10, 1)).unwrap();
        journal.append(started(4, "a", 10, 1)).unwrap();
        journal.append(quarantined(4, "a", 10)).unwrap();
        let protected = || {
            let mut rows = Vec::new();
            journal
                .visit_unresolved_runs_for_saga_type("a", &mut |entry| {
                    rows.push(entry.sequence);
                    Ok(())
                })
                .unwrap();
            rows.sort_unstable();
            rows
        };
        assert_eq!(protected(), vec![6, 7, 8]);
        assert_eq!(journal.compact_terminal_detail(0).unwrap(), 0);
        assert_eq!(journal.compact_terminal_detail(1).unwrap(), 1);
        assert_eq!(journal.compact_terminal_detail(1).unwrap(), 1);
        assert_eq!(journal.compact_terminal_detail(1).unwrap(), 0);
        assert_eq!(
            sequences(
                &journal
                    .read_saga_for_type_bounded("a", SagaId::new(1), 256)
                    .unwrap()
            ),
            vec![2]
        );
        assert_eq!(
            sequences(
                &journal
                    .read_saga_for_type_bounded("a", SagaId::new(2), 256)
                    .unwrap()
            ),
            vec![4, 5]
        );
        assert_eq!(protected(), vec![6, 7, 8]);
        // The strict cutoff excludes equal timestamps; zero batches do nothing.
        assert_eq!(journal.prune_resolved_before(10, 1).unwrap(), 0);
        assert_eq!(journal.prune_resolved_before(11, 0).unwrap(), 0);
        assert_eq!(journal.prune_resolved_before(11, 1).unwrap(), 1);
        assert_eq!(journal.prune_resolved_before(11, 1).unwrap(), 1);
        assert_eq!(journal.prune_resolved_before(u64::MAX, 256).unwrap(), 0);
        assert_eq!(sequences(&journal.read_all().unwrap()), vec![6, 7, 8]);
        assert_eq!(
            protected(),
            vec![6, 7, 8],
            "active and quarantine never pruned"
        );
        assert_eq!(journal.append(started(5, "a", 20, 1)).unwrap(), 9);
    }
    drop(lmdb);
    let reopened = LmdbTerminalResolverJournal::open(dir.path(), "a").unwrap();
    assert_eq!(sequences(&reopened.read_all().unwrap()), vec![6, 7, 8, 9]);
}

#[test]
fn resolver_and_participant_namespaces_share_one_schema_four_environment() {
    use icanact_saga_choreography::storage::ParticipantEvent;
    use icanact_saga_choreography::{LmdbParticipantStore, ParticipantStore};
    let dir = tempfile::tempdir().unwrap();
    let participant = LmdbParticipantStore::open(dir.path(), "worker").unwrap();
    let other = LmdbParticipantStore::open(dir.path(), "other").unwrap();
    let resolver = LmdbTerminalResolverJournal::open(dir.path(), "a").unwrap();
    let run = ctx(1, "a", 10);
    let event = ParticipantEvent::StepExecutionStarted {
        attempt: 1,
        started_at_millis: 10,
    };
    assert_eq!(participant.append_for_run(&run, event.clone()).unwrap(), 1);
    assert_eq!(other.append_for_run(&run, event).unwrap(), 1);
    assert_eq!(resolver.append(started(1, "a", 10, 1)).unwrap(), 1);
    // Closing one owner must not poison the other live owners of this base.
    drop(participant);
    assert_eq!(resolver.append(step(1, "a", 10)).unwrap(), 2);
    assert_eq!(
        other.read_for_saga_type("a", SagaId::new(1)).unwrap().len(),
        1
    );
    drop(other);
    drop(resolver);
    let resolver = LmdbTerminalResolverJournal::open(dir.path(), "a").unwrap();
    let participant = LmdbParticipantStore::open(dir.path(), "worker").unwrap();
    assert_eq!(
        participant
            .read_for_saga_type("a", SagaId::new(1))
            .unwrap()
            .len(),
        1
    );
    assert_eq!(sequences(&resolver.read_all().unwrap()), vec![1, 2]);
    assert!(!dir.path().join("journal").exists());
    assert!(!dir.path().join("dedupe").exists());
}
