#![cfg(feature = "lmdb")]

use std::path::Path;

use icanact_saga_choreography::storage::ParticipantEvent;
use icanact_saga_choreography::{LmdbParticipantStore, ParticipantStore, SagaContext, SagaId};
use shared_lmdb::heed;
use shared_lmdb::heed::EnvOpenOptions;
use shared_lmdb::heed::types::{Bytes, Str};

fn run_ctx(saga_id: u64) -> SagaContext {
    SagaContext::try_new_root(SagaId::new(saga_id), "r29_wf", "worker").expect("valid root context")
}

fn event() -> ParticipantEvent {
    ParticipantEvent::StepExecutionStarted {
        attempt: 1,
        started_at_millis: 1000,
    }
}

/// Applies `edit` to the meta db and returns a snapshot of all journal rows.
fn tamper_meta(
    path: &Path,
    edit: impl FnOnce(&heed::Database<Str, Str>, &mut heed::RwTxn<'_>),
) -> Vec<(String, Vec<u8>)> {
    let env = unsafe {
        EnvOpenOptions::new()
            .read_txn_without_tls()
            .max_dbs(16)
            .map_size(1024 * 1024 * 1024)
            .open(path)
    }
    .expect("raw env should open");
    let mut wtxn = env.write_txn().expect("write txn");
    let meta = env
        .create_database::<Str, Str>(&mut wtxn, Some("meta"))
        .expect("meta db");
    edit(&meta, &mut wtxn);
    wtxn.commit().expect("commit");
    snapshot_rows(&env)
}

fn snapshot_rows(env: &heed::Env<heed::WithoutTls>) -> Vec<(String, Vec<u8>)> {
    let mut wtxn = env.write_txn().expect("write txn");
    let rows = env
        .create_database::<Str, Bytes>(&mut wtxn, Some("participant_events"))
        .expect("rows db");
    let out = rows
        .iter(&wtxn)
        .expect("iter")
        .map(|r| {
            let (k, v) = r.expect("row");
            (k.to_owned(), v.to_vec())
        })
        .collect();
    wtxn.commit().expect("commit");
    out
}

fn seeded(path: &Path) {
    let journal = LmdbParticipantStore::open(path, "worker").expect("open");
    let ctx = run_ctx(7);
    assert_eq!(journal.append_for_run(&ctx, event()).expect("append 1"), 1);
    assert_eq!(journal.append_for_run(&ctx, event()).expect("append 2"), 2);
}

#[test]
fn journal_rejects_bad_sequence_metadata_without_overwriting_existing_row() {
    for corruption in ["missing", "non-numeric"] {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("journal");
        seeded(&path);
        let before = tamper_meta(&path, |meta, wtxn| match corruption {
            "missing" => {
                meta.delete(wtxn, "participant:776f726b6572:next_sequence")
                    .expect("delete");
            }
            _ => meta
                .put(wtxn, "participant:776f726b6572:next_sequence", "garbage")
                .expect("put"),
        });
        assert_eq!(before.len(), 2);

        let result = LmdbParticipantStore::open(&path, "worker")
            .and_then(|journal| journal.append_for_run(&run_ctx(7), event()));
        assert!(
            result.is_err(),
            "{corruption}: append must fail, got {result:?}"
        );

        let after = tamper_meta(&path, |_, _| {});
        assert_eq!(
            before, after,
            "{corruption}: existing rows must be unchanged"
        );
    }
}

#[test]
fn journal_rejects_exhausted_sequence_space() {
    let temp = tempfile::tempdir().expect("tempdir");
    let path = temp.path().join("journal");
    seeded(&path);
    let before = tamper_meta(&path, |meta, wtxn| {
        meta.put(
            wtxn,
            "participant:776f726b6572:next_sequence",
            &u64::MAX.to_string(),
        )
        .expect("put")
    });

    let journal = LmdbParticipantStore::open(&path, "worker").expect("reopen");
    let result = journal.append_for_run(&run_ctx(7), event());
    assert!(
        result.is_err(),
        "u64::MAX allocator must fail, got {result:?}"
    );
    drop(journal);
    assert_eq!(before, tamper_meta(&path, |_, _| {}));
}

#[test]
fn fresh_empty_journal_starts_at_one() {
    let temp = tempfile::tempdir().expect("tempdir");
    let journal = LmdbParticipantStore::open(&temp.path().join("journal"), "worker").expect("open");
    assert_eq!(
        journal
            .append_for_run(&run_ctx(1), event())
            .expect("append"),
        1
    );
}
