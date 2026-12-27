use super::*;

#[test]
fn v4_schema_has_eight_tables_and_indexed_terminal_maintenance() {
    use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};
    use crate::{DeterministicContextBuilder, ParticipantEvent, ParticipantTerminalKind};
    let dir = tempfile::tempdir().unwrap();
    let store = LmdbParticipantStore::open(dir.path(), "a").unwrap();
    let c = DeterministicContextBuilder::default()
        .with_saga_id(1)
        .build();
    store.admit_and_record_intent(&c, "x", "start").unwrap();
    store
        .append_for_run(
            &c,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: c.saga_type.clone(),
                saga_started_at_millis: c.saga_started_at_millis,
                outcome: ParticipantTerminalKind::Completed,
                reason: "done".into(),
                recorded_at_millis: 10,
            },
        )
        .unwrap();
    let owner = LmdbEnvOwner::acquire(dir.path()).unwrap();
    let index_count = |prefix: &str| {
        let txn = owner.env().read_txn().unwrap();
        let runs = owner
            .env()
            .open_database::<Str, Bytes>(&txn, Some("participant_runs"))
            .unwrap()
            .unwrap();
        runs.prefix_iter(&txn, prefix).unwrap().count()
    };
    let txn = owner.env().read_txn().unwrap();
    let root = owner
        .env()
        .open_database::<Str, Bytes>(&txn, None)
        .unwrap()
        .unwrap();
    let names: Vec<_> = root
        .iter(&txn)
        .unwrap()
        .map(|r| r.unwrap().0.to_owned())
        .collect();
    assert_eq!(
        names,
        [
            "meta",
            "participant_dedupe",
            "participant_events",
            "participant_runs",
            "participant_unresolved",
            "resolver_events",
            "resolver_runs",
            "resolver_unresolved"
        ]
    );
    drop(txn);
    assert_eq!(index_count("~age:61:"), 1);
    assert_eq!(index_count("~detail:61:"), 1);
    assert_eq!(store.compact_terminal_detail(1).unwrap(), 1);
    assert_eq!(index_count("~detail:61:"), 0);
    assert_eq!(index_count("~age:61:"), 1);
    assert_eq!(store.prune_resolved_before(11, 1).unwrap(), 1);
    assert_eq!(index_count("~age:61:"), 0);
}

#[test]
fn acquire_configures_sixteen_named_databases() {
    let dir = tempfile::tempdir().unwrap();
    let owner = LmdbEnvOwner::acquire(dir.path()).unwrap();
    let mut txn = owner.env().write_txn().unwrap();
    for i in 0..16 {
        owner
            .env()
            .create_database::<Str, Bytes>(&mut txn, Some(&format!("test-{i}")))
            .unwrap();
    }
    assert!(
        owner
            .env()
            .create_database::<Str, Bytes>(&mut txn, Some("seventeenth"))
            .is_err()
    );
}

#[test]
fn old_and_unversioned_schemas_fail_closed_without_migration() {
    use crate::LmdbTerminalResolverJournal;
    use crate::journal::lmdb::LmdbParticipantStore;
    for version in [None, Some("1"), Some("2"), Some("3")] {
        let dir = tempfile::tempdir().unwrap();
        let owner = LmdbEnvOwner::acquire(dir.path()).unwrap();
        let mut txn = owner.env().write_txn().unwrap();
        let meta = owner
            .env()
            .create_database::<Str, Str>(&mut txn, Some("meta"))
            .unwrap();
        if let Some(version) = version {
            meta.put(&mut txn, "schema_version", version).unwrap();
        }
        meta.put(&mut txn, "evidence", "must survive").unwrap();
        txn.commit().unwrap();
        drop(owner);
        assert!(LmdbParticipantStore::open(dir.path(), "a").is_err());
        assert!(LmdbTerminalResolverJournal::open(dir.path(), "wf").is_err());
        let owner = LmdbEnvOwner::acquire(dir.path()).unwrap();
        let txn = owner.env().read_txn().unwrap();
        let meta = owner
            .env()
            .open_database::<Str, Str>(&txn, Some("meta"))
            .unwrap()
            .unwrap();
        assert_eq!(meta.get(&txn, "evidence").unwrap(), Some("must survive"));
        assert_eq!(meta.get(&txn, "schema_version").unwrap(), version);
    }
}

#[test]
fn map_size_parser_refuses_invalid_overrides() {
    assert_eq!(parse_map_size(None).unwrap(), 1024 * 1024 * 1024);
    assert_eq!(parse_map_size(Some("10485760")).unwrap(), 10485760);
    for invalid in ["0", "-1", "bad", "184467440737095516160"] {
        assert!(parse_map_size(Some(invalid)).is_err());
    }
}

#[test]
fn split_layout_refused_before_creating_replacement_env() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("journal")).unwrap();
    std::fs::write(dir.path().join("journal/data.mdb"), []).unwrap();
    assert!(LmdbEnvOwner::acquire(dir.path()).is_err());
    assert!(!dir.path().join("data.mdb").exists());
}

#[test]
fn high_water_upgrade_scans_all_namespaces_and_handles_remain_coherent() {
    let dir = tempfile::tempdir().unwrap();
    let open = |kind: &str, namespace: &str| {
        IndexedStore::open(
            LmdbEnvOwner::acquire(dir.path()).unwrap(),
            kind,
            namespace.into(),
        )
        .unwrap()
    };
    let participant = open("participant", "61:");
    let resolver = open("resolver", "r:");
    for (db, token) in [(&participant, 900), (&resolver, 800)] {
        let key = run_key(&db.namespace, &(77, "qa_review".into(), token)).unwrap();
        let mut txn = db.env().write_txn().unwrap();
        db.put_summary(&mut txn, &key, &RunSummary::default())
            .unwrap();
        txn.commit().unwrap();
    }
    assert_eq!(resolver.max_run_start_millis().unwrap(), 900);
    let mut txn = participant.env().write_txn().unwrap();
    participant
        .meta
        .delete(&mut txn, "max_run_start_millis")
        .unwrap();
    txn.commit().unwrap();
    drop(participant);
    drop(resolver);
    // Opening an unrelated namespace must seed from both existing stores.
    let unrelated = open("participant", "62:");
    assert_eq!(unrelated.max_run_start_millis().unwrap(), 900);
    let resolver = open("resolver", "r:");
    let key = run_key(&resolver.namespace, &(77, "qa_review".into(), 1000)).unwrap();
    let mut txn = resolver.env().write_txn().unwrap();
    resolver
        .put_summary(&mut txn, &key, &RunSummary::default())
        .unwrap();
    resolver.remove_summary(&mut txn, &key).unwrap();
    txn.commit().unwrap();
    assert_eq!(unrelated.max_run_start_millis().unwrap(), 1000);
}

#[test]
fn acquire_creates_canonical_shared_environment() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("missing");
    let first = LmdbEnvOwner::acquire(&base).unwrap();
    let second = LmdbEnvOwner::acquire(&base.join(".")).unwrap();
    assert_eq!(first.key, base.canonicalize().unwrap());
    assert_eq!(first.env().info().map_size, 1024 * 1024 * 1024);
    drop(first);
    second.env().write_txn().unwrap().commit().unwrap();
    assert!(base.join("data.mdb").exists());
}

#[test]
fn shared_path_map_size_reuse_and_conflict_rejection() {
    let dir = tempfile::tempdir().unwrap();
    assert!(LmdbEnvOwner::acquire_with_map_size(dir.path(), 0).is_err());
    let first = LmdbEnvOwner::acquire_with_map_size(dir.path(), 16 * 1024 * 1024).unwrap();
    // Joining without an explicit map size reuses the active environment.
    let joined_default = LmdbEnvOwner::acquire(dir.path()).unwrap();
    assert_eq!(joined_default.env().info().map_size, 16 * 1024 * 1024);
    // Joining with matching explicit map size succeeds.
    let joined_same = LmdbEnvOwner::acquire_with_map_size(dir.path(), 16 * 1024 * 1024).unwrap();
    assert_eq!(joined_same.env().info().map_size, 16 * 1024 * 1024);
    // Joining with a conflicting explicit map size fails closed.
    let err = LmdbEnvOwner::acquire_with_map_size(dir.path(), 32 * 1024 * 1024).unwrap_err();
    assert!(err.to_string().contains("already open with map_size="));
    drop((first, joined_default, joined_same));
}

#[test]
fn run_key_v4_format_capacity_and_strict_hex_parsing() {
    let key = (42, "wf_alpha".into(), 987654);
    let encoded = run_key("ns:", &key).unwrap();
    assert_eq!(
        encoded,
        format!("ns:{:020}:{}:{:020}:", 42, hex("wf_alpha"), 987654)
    );
    assert_eq!(parse_run("ns:", &encoded).unwrap(), key);
    assert_eq!(run_start_millis(&encoded).unwrap(), 987654);
    // Capacity check reserves 64 bytes (for 52-byte hex keys, sequences, and index prefixes).
    // Fixed overhead: "ns:" (3) + id (20) + ":" (1) + ":" (1) + start (20) + ":" (1) = 46.
    let max_type_len = (511 - 64 - 46) / 2;
    let max_type = "a".repeat(max_type_len);
    assert!(run_key("ns:", &(1, max_type.clone().into(), 1)).is_ok());
    let too_long = format!("{max_type}x");
    assert!(run_key("ns:", &(1, too_long.into(), 1)).is_err());
    // Reject uppercase hex, odd hex, missing trailing colon, and trailing garbage.
    let base = format!("ns:{:020}:", 42);
    assert!(parse_run("ns:", &format!("{base}AB:{:020}:", 1)).is_err());
    assert!(parse_run("ns:", &format!("{base}a:{:020}:", 1)).is_err());
    assert!(parse_run("ns:", &format!("{base}aa:{:020}", 1)).is_err());
    assert!(parse_run("ns:", &format!("{base}aa:{:020}:garbage", 1)).is_err());
}

#[test]
fn missing_counter_fails_closed_when_events_or_unresolved_exist() {
    for table in ["participant_events", "participant_unresolved"] {
        let dir = tempfile::tempdir().unwrap();
        let store = IndexedStore::open(
            LmdbEnvOwner::acquire(dir.path()).unwrap(),
            "participant",
            "61:".into(),
        )
        .unwrap();
        let mut txn = store.env().write_txn().unwrap();
        store.meta.delete(&mut txn, &store.counter).unwrap();
        let db = store
            .env()
            .open_database::<Str, Bytes>(&txn, Some(table))
            .unwrap()
            .unwrap();
        db.put(&mut txn, "61:orphan", &[]).unwrap();
        txn.commit().unwrap();
        drop(store);
        let err = IndexedStore::open(
            LmdbEnvOwner::acquire(dir.path()).unwrap(),
            "participant",
            "61:".into(),
        )
        .unwrap_err();
        assert!(err.contains("next_sequence is missing"));
    }
}

#[test]
fn missing_counter_after_all_runs_pruned_fails_closed_via_counter_guard() {
    use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};
    use crate::{DeterministicContextBuilder, ParticipantEvent, ParticipantTerminalKind};

    let dir = tempfile::tempdir().unwrap();
    let store = LmdbParticipantStore::open(dir.path(), "a").unwrap();
    let c = DeterministicContextBuilder::default()
        .with_saga_id(1)
        .build();
    store.admit_and_record_intent(&c, "x", "start").unwrap();
    store
        .append_for_run(
            &c,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: c.saga_type.clone(),
                saga_started_at_millis: c.saga_started_at_millis,
                outcome: ParticipantTerminalKind::Completed,
                reason: "done".into(),
                recorded_at_millis: 10,
            },
        )
        .unwrap();
    assert_eq!(store.prune_resolved_before(11, 10).unwrap(), 1);
    drop(store);

    let owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
    let counter_key = format!("participant:{}:next_sequence", hex("a"));
    let guard_key = format!("{counter_key}:last_allocated");
    let previous_guard = {
        let mut txn = owner.env().write_txn().unwrap();
        let meta = owner
            .env()
            .open_database::<Str, Str>(&txn, Some("meta"))
            .unwrap()
            .unwrap();
        let prev = meta.get(&txn, &guard_key).unwrap().unwrap().to_owned();
        assert!(prev.parse::<u64>().unwrap() >= 2);
        assert!(meta.delete(&mut txn, &counter_key).unwrap());
        txn.commit().unwrap();
        prev
    };
    drop(owner);

    let err = LmdbParticipantStore::open(dir.path(), "a").unwrap_err();
    assert!(
        err.to_string().contains("next_sequence is missing"),
        "expected missing counter failure when counter_guard exists, got: {err}"
    );

    let owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
    let txn = owner.env().read_txn().unwrap();
    let meta = owner
        .env()
        .open_database::<Str, Str>(&txn, Some("meta"))
        .unwrap()
        .unwrap();
    assert_eq!(
        meta.get(&txn, &guard_key).unwrap(),
        Some(previous_guard.as_str())
    );
    assert_eq!(meta.get(&txn, &counter_key).unwrap(), None);
}

#[test]
fn validate_map_size_enforces_page_alignment_and_no_stray_dir() {
    let page = os_page_size();
    assert!(page >= 4096 && page.is_power_of_two());
    assert!(validate_map_size(0).is_err());
    assert!(validate_map_size(page - 1).is_err());
    assert!(validate_map_size(MIN_LMDB_MAP_SIZE_BYTES.max(page) + 1).is_err());
    assert!(validate_map_size(MIN_LMDB_MAP_SIZE_BYTES.max(page) * 2).is_ok());

    let dir = tempfile::tempdir().unwrap();
    let unaligned_dir = dir.path().join("must-not-exist-unaligned");
    assert!(
        LmdbEnvOwner::acquire_schema_with_map_size(
            &unaligned_dir,
            MIN_LMDB_MAP_SIZE_BYTES.max(page) + 1
        )
        .is_err()
    );
    assert!(!unaligned_dir.exists());

    let tiny_dir = dir.path().join("must-not-exist-tiny");
    assert!(LmdbEnvOwner::acquire_schema_with_map_size(&tiny_dir, page - 1).is_err());
    assert!(!tiny_dir.exists());
}

#[test]
fn max_readers_validation_and_conflict_rejection() {
    for bad in ["0", "1", "7", "bad"] {
        assert!(parse_max_readers(Some(bad)).is_err());
    }
    assert_eq!(parse_max_readers(None).unwrap(), None);
    assert_eq!(parse_max_readers(Some("8")).unwrap(), Some(8));
    assert_eq!(parse_max_readers(Some("64")).unwrap(), Some(64));

    let dir = tempfile::tempdir().unwrap();
    let stray = dir.path().join("must-not-exist-readers");
    let bad_opts = LmdbOpenOptions::default()
        .with_map_size_bytes(16 * 1024 * 1024)
        .with_max_readers(1);
    assert!(LmdbEnvOwner::acquire_schema_with_options(&stray, &bad_opts).is_err());
    assert!(!stray.exists());

    let opts = LmdbOpenOptions::default()
        .with_map_size_bytes(16 * 1024 * 1024)
        .with_max_readers(32);
    let first = LmdbEnvOwner::acquire_schema_with_options(dir.path(), &opts).unwrap();
    // Matching max_readers and unspecified max_readers both join cleanly.
    let same = LmdbEnvOwner::acquire_schema_with_options(dir.path(), &opts).unwrap();
    let default_join = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
    // Conflicting explicit max_readers fails closed.
    let conflict = LmdbEnvOwner::acquire_schema_with_options(
        dir.path(),
        &LmdbOpenOptions::default()
            .with_map_size_bytes(16 * 1024 * 1024)
            .with_max_readers(64),
    )
    .unwrap_err();
    assert!(conflict.contains("already open with max_readers="));
    drop((first, same, default_join));

    // Fresh open without explicit max_readers rejects conflicting explicit override.
    let fresh = LmdbEnvOwner::acquire_schema_with_map_size(dir.path(), 16 * 1024 * 1024).unwrap();
    let conflict_default =
        LmdbEnvOwner::acquire_schema_with_options(dir.path(), &opts).unwrap_err();
    assert!(conflict_default.contains("already open with max_readers="));
    drop(fresh);
}

#[test]
fn blake3_dedupe_key_stays_within_lmdb_limit_and_matches_known_vector() {
    let digest_hex = |s: &str| {
        let d = *blake3::hash(s.as_bytes()).as_bytes();
        let mut out = String::with_capacity(64);
        for b in d {
            out.push(HEX_LOWER[(b >> 4) as usize] as char);
            out.push(HEX_LOWER[(b & 0x0f) as usize] as char);
        }
        out
    };
    assert_eq!(
        digest_hex(""),
        "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"
    );
    assert_eq!(
        digest_hex("abc"),
        "6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85"
    );

    let max_ns = format!("{}:", hex(&"p".repeat(100)));
    let max_run = run_key(&max_ns, &(u64::MAX, "t".repeat(100).into(), u64::MAX)).unwrap();
    assert_eq!(max_run.len(), 444);
    let short = dedupe_key(&max_run, "short").unwrap();
    assert_eq!(short, format!("{max_run}{}", hex("short")));
    let uuid = "550e8400-e29b-41d4-a716-446655440000";
    let uuid_key = dedupe_key(&max_run, uuid).unwrap();
    assert!(uuid_key.len() <= 511);
    assert!(uuid_key.starts_with(&format!("{max_run}h:")));
    assert_ne!(
        uuid_key,
        dedupe_key(&max_run, "550e8400-e29b-41d4-a716-446655440001").unwrap()
    );
    let max_marker = "k".repeat(MAX_DEDUPE_KEY_BYTES);
    assert!(dedupe_key(&max_run, &max_marker).unwrap().len() <= 511);
    assert!(dedupe_key(&max_run, &"k".repeat(MAX_DEDUPE_KEY_BYTES + 1)).is_err());
}

#[test]
fn zero_alloc_run_key_helpers_match_parse_run() {
    let key: RunKey = (42, "wf_alpha".into(), 987654);
    let encoded = run_key("ns:", &key).unwrap();
    assert_eq!(parse_saga_id("ns:", &encoded).unwrap(), 42);
    assert!(saga_type_matches("ns:", &encoded, "wf_alpha").unwrap());
    assert!(!saga_type_matches("ns:", &encoded, "wf_beta").unwrap());
    assert!(!has_empty_saga_type("ns:", &encoded).unwrap());
    assert!(run_key_matches("ns:", &encoded, &key).unwrap());
    assert!(!run_key_matches("ns:", &encoded, &(42, "wf_beta".into(), 987654)).unwrap());

    let empty_key = run_key("ns:", &(7, "".into(), 1)).unwrap();
    assert!(has_empty_saga_type("ns:", &empty_key).unwrap());

    let row_key = format!("{encoded}{:020}", 123);
    let (prefix, seq) = parse_row_key(&row_key).unwrap();
    assert_eq!(prefix, encoded);
    assert_eq!(seq, 123);
    let age = age_key("ns:", &encoded, 555).unwrap();
    assert_eq!(age_key_fence_at("~age:ns:", &age).unwrap(), 555);
}

#[test]
fn lmdb_open_options_validation_and_background_maintenance_compacts_and_stops() {
    use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};
    use crate::{DeterministicContextBuilder, ParticipantEvent, ParticipantTerminalKind};
    let dir = tempfile::tempdir().unwrap();
    let bad_interval = LmdbOpenOptions::default().with_maintenance(LmdbMaintenanceConfig {
        compact_interval: Duration::ZERO,
        runs_per_batch: 16,
    });
    assert!(bad_interval.validate().is_err());
    let bad_batch = LmdbOpenOptions::default().with_maintenance(LmdbMaintenanceConfig {
        compact_interval: Duration::from_millis(10),
        runs_per_batch: 0,
    });
    assert!(bad_batch.validate().is_err());

    let opts = LmdbOpenOptions::default()
        .with_map_size_bytes(16 * 1024 * 1024)
        .with_max_readers(32)
        .with_maintenance(LmdbMaintenanceConfig {
            compact_interval: Duration::from_millis(15),
            runs_per_batch: 16,
        });
    let store = LmdbParticipantStore::open_with_options(dir.path(), "worker", opts).unwrap();
    let c = DeterministicContextBuilder::default()
        .with_saga_id(1)
        .build();
    store.admit_and_record_intent(&c, "d1", "trigger").unwrap();
    store
        .append_for_run(
            &c,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: c.saga_type.clone(),
                saga_started_at_millis: c.saga_started_at_millis,
                outcome: ParticipantTerminalKind::Completed,
                reason: "ok".into(),
                recorded_at_millis: 10,
            },
        )
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while store
        .read_for_saga_type(&c.saga_type, c.saga_id)
        .unwrap()
        .len()
        > 1
        && std::time::Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(15));
    }
    assert_eq!(
        store
            .read_for_saga_type(&c.saga_type, c.saga_id)
            .unwrap()
            .len(),
        1
    );
    drop(store);
    assert!(heed::env_closing_event(dir.path().canonicalize().unwrap()).is_none());
}

#[test]
fn foreground_prune_fails_closed_when_age_index_disagrees_with_summary() {
    let dir = tempfile::tempdir().unwrap();
    let store = IndexedStore::open(
        LmdbEnvOwner::acquire(dir.path()).unwrap(),
        "participant",
        "61:".into(),
    )
    .unwrap();
    let key = run_key(&store.namespace, &(1, "wf".into(), 10)).unwrap();
    let summary = RunSummary {
        phase: 1,
        fence: Some(1),
        fence_at: 500,
        compacted: true,
    };
    let mut txn = store.env().write_txn().unwrap();
    store.put_row_bytes(&mut txn, &key, 1, b"fence").unwrap();
    let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(&summary).unwrap();
    store.runs.put(&mut txn, &key, &encoded).unwrap();
    // Deliberately insert a bogus age index key with fence_at=5 while summary says 500.
    store
        .runs
        .put(
            &mut txn,
            &age_key(&store.namespace, &key, 5).unwrap(),
            key.as_bytes(),
        )
        .unwrap();
    txn.commit().unwrap();
    let err = store
        .maintain(Some(100), 16, |_, _, _, _| Ok(RowDisposition::Delete), None)
        .unwrap_err();
    assert!(
        err.contains("fence_at"),
        "expected fence_at mismatch error, got: {err}"
    );
}

#[test]
fn background_maintenance_isolates_unreadable_run_and_compacts_healthy_runs() {
    use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};
    use crate::{DeterministicContextBuilder, ParticipantEvent, ParticipantTerminalKind};
    let dir = tempfile::tempdir().unwrap();
    let opts = LmdbOpenOptions::default()
        .with_map_size_bytes(16 * 1024 * 1024)
        .with_maintenance(LmdbMaintenanceConfig {
            compact_interval: Duration::from_millis(15),
            runs_per_batch: 1,
        });
    let store = LmdbParticipantStore::open_with_options(dir.path(), "worker", opts).unwrap();
    let bad = DeterministicContextBuilder::default()
        .with_saga_id(1)
        .build();
    let good = DeterministicContextBuilder::default()
        .with_saga_id(2)
        .build();
    for c in [&bad, &good] {
        store.admit_and_record_intent(c, "d1", "trigger").unwrap();
    }
    // Corrupt a non-terminal row of the lower-ID run (saga_id = 1).
    let owner = LmdbEnvOwner::acquire(dir.path()).unwrap();
    let bad_key = {
        let mut txn = owner.env().write_txn().unwrap();
        let rows = owner
            .env()
            .open_database::<Str, Bytes>(&txn, Some("participant_events"))
            .unwrap()
            .unwrap();
        let key = rows
            .iter(&txn)
            .unwrap()
            .map(|r| r.unwrap().0.to_owned())
            .find(|k| k.contains(":00000000000000000001:") && k.ends_with("00000000000000000001"))
            .unwrap();
        rows.put(&mut txn, &key, b"corrupt-row").unwrap();
        txn.commit().unwrap();
        key
    };
    for c in [&bad, &good] {
        store
            .append_for_run(
                c,
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: c.saga_type.clone(),
                    saga_started_at_millis: c.saga_started_at_millis,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 10,
                },
            )
            .unwrap();
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while store
        .read_for_saga_type(&good.saga_type, good.saga_id)
        .unwrap()
        .len()
        > 1
        && std::time::Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(15));
    }
    assert_eq!(
        store
            .read_for_saga_type(&good.saga_type, good.saga_id)
            .unwrap()
            .len(),
        1,
        "healthy run behind unreadable run must still be compacted"
    );
    let rtxn = owner.env().read_txn().unwrap();
    let rows = owner
        .env()
        .open_database::<Str, Bytes>(&rtxn, Some("participant_events"))
        .unwrap()
        .unwrap();
    assert_eq!(
        rows.get(&rtxn, &bad_key).unwrap(),
        Some(b"corrupt-row".as_slice()),
        "unreadable row must stay untouched"
    );
}

#[test]
fn background_maintenance_catches_panics_dedups_namespaces_and_idles_when_empty() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
    let cfg_fast = LmdbMaintenanceConfig {
        compact_interval: Duration::from_millis(15),
        runs_per_batch: 4,
    };
    let cfg_slow = LmdbMaintenanceConfig {
        compact_interval: Duration::from_secs(60),
        runs_per_batch: 4,
    };

    // 1. Panicking task does not kill the shared thread; healthy task keeps running.
    let panics = Arc::new(AtomicUsize::new(0));
    let panics_c = Arc::clone(&panics);
    let panic_handle = owner
        .register_maintenance(
            "ns:panic".into(),
            &cfg_fast,
            Arc::new(move |_, _| {
                panics_c.fetch_add(1, Ordering::SeqCst);
                panic!("boom");
            }),
        )
        .unwrap();
    let healthy = Arc::new(AtomicUsize::new(0));
    let healthy_c = Arc::clone(&healthy);
    let healthy_handle = owner
        .register_maintenance(
            "ns:healthy".into(),
            &cfg_fast,
            Arc::new(move |_, _| {
                healthy_c.fetch_add(1, Ordering::SeqCst);
            }),
        )
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while (panics.load(Ordering::SeqCst) < 2 || healthy.load(Ordering::SeqCst) < 2)
        && std::time::Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(panics.load(Ordering::SeqCst) >= 2);
    assert!(healthy.load(Ordering::SeqCst) >= 2);

    // 2. Re-registering the same namespace deduplicates instead of duplicating jobs,
    // keeps min(interval) and existing task/tracker, and keeps the job alive while
    // either handle is live.
    let before_dup = healthy.load(Ordering::SeqCst);
    let replacement = Arc::new(AtomicUsize::new(0));
    let replacement_c = Arc::clone(&replacement);
    let dup_handle = owner
        .register_maintenance(
            "ns:healthy".into(),
            &cfg_slow,
            Arc::new(move |_, _| {
                replacement_c.fetch_add(1, Ordering::SeqCst);
            }),
        )
        .unwrap();
    let job_count = {
        let maint_guard = owner.maintenance_cell.lock().unwrap();
        let state = maint_guard.as_ref().unwrap().shared.0.lock().unwrap();
        assert_eq!(state.jobs.len(), 2);
        let h = state
            .jobs
            .iter()
            .find(|j| j.namespace == "ns:healthy")
            .unwrap();
        assert_eq!(h.interval, cfg_fast.compact_interval);
        assert_eq!(h.owners.len(), 2);
        state.jobs.len()
    };
    assert_eq!(job_count, 2);
    drop(dup_handle);
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while healthy.load(Ordering::SeqCst) <= before_dup && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        healthy.load(Ordering::SeqCst) > before_dup,
        "job must stay alive and keep existing task while the original namespace handle is live"
    );
    assert_eq!(
        replacement.load(Ordering::SeqCst),
        0,
        "duplicate registration must preserve existing task/tracker"
    );

    // 3. Dropping all jobs leaves jobs empty so the thread sleeps on cvar with zero wakeups.
    drop(panic_handle);
    drop(healthy_handle);
    let deadline = std::time::Instant::now() + Duration::from_secs(1);
    loop {
        let empty = {
            let maint_guard = owner.maintenance_cell.lock().unwrap();
            let state = maint_guard.as_ref().unwrap().shared.0.lock().unwrap();
            state.jobs.is_empty() && state.min_interval().is_none()
        };
        if empty || std::time::Instant::now() >= deadline {
            assert!(empty);
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn maintenance_per_job_deadlines_and_owner_config_restoration() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
    let cfg_fast = LmdbMaintenanceConfig {
        compact_interval: Duration::from_millis(15),
        runs_per_batch: 2,
    };
    let cfg_slow = LmdbMaintenanceConfig {
        compact_interval: Duration::from_secs(60),
        runs_per_batch: 12,
    };

    let fast_runs = Arc::new(AtomicUsize::new(0));
    let fast_c = Arc::clone(&fast_runs);
    let slow_runs = Arc::new(AtomicUsize::new(0));
    let slow_c = Arc::clone(&slow_runs);
    let observed_batch = Arc::new(AtomicUsize::new(0));
    let observed_batch_c = Arc::clone(&observed_batch);

    let fast_handle = owner
        .register_maintenance(
            "ns:fast".into(),
            &cfg_fast,
            Arc::new(move |_, batch| {
                fast_c.fetch_add(1, Ordering::SeqCst);
                observed_batch_c.store(batch, Ordering::SeqCst);
            }),
        )
        .unwrap();
    let slow_handle = owner
        .register_maintenance(
            "ns:slow".into(),
            &cfg_slow,
            Arc::new(move |_, _| {
                slow_c.fetch_add(1, Ordering::SeqCst);
            }),
        )
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    while fast_runs.load(Ordering::SeqCst) < 3 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(fast_runs.load(Ordering::SeqCst) >= 3);
    assert_eq!(
        slow_runs.load(Ordering::SeqCst),
        0,
        "fast job must not wake or execute unrelated slow job"
    );
    assert_eq!(observed_batch.load(Ordering::SeqCst), 2);

    // Register a second owner on ns:fast with a slower interval & larger batch size.
    let fast_slow_dup = owner
        .register_maintenance(
            "ns:fast".into(),
            &cfg_slow,
            Arc::new(|_, _| panic!("must not replace existing task")),
        )
        .unwrap();
    let before_max_batch = fast_runs.load(Ordering::SeqCst);
    let deadline = Instant::now() + Duration::from_secs(2);
    while fast_runs.load(Ordering::SeqCst) <= before_max_batch && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        observed_batch.load(Ordering::SeqCst),
        2,
        "tiny compact_interval must not inherit a slower owner's larger runs_per_batch"
    );

    // Dropping the fast owner restores the surviving owner's slower interval & batch size.
    drop(fast_handle);
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        let restored = {
            let maint_guard = owner.maintenance_cell.lock().unwrap();
            let state = maint_guard.as_ref().unwrap().shared.0.lock().unwrap();
            let job = state
                .jobs
                .iter()
                .find(|j| j.namespace == "ns:fast")
                .unwrap();
            job.interval == cfg_slow.compact_interval
                && job.runs_per_batch == cfg_slow.runs_per_batch
                && job.owners.len() == 1
        };
        if restored || Instant::now() >= deadline {
            assert!(
                restored,
                "dropping fast handle must restore slow owner config"
            );
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    drop(fast_slow_dup);
    drop(slow_handle);
}

#[test]
fn unreadable_run_tracker_cleans_stale_entries_and_cursor_avoids_fifo_starvation() {
    use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};
    use crate::{DeterministicContextBuilder, ParticipantEvent, ParticipantTerminalKind};

    let dir = tempfile::tempdir().unwrap();
    let store = LmdbParticipantStore::open(dir.path(), "worker").unwrap();
    let mut owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
    let tables = owner.ensure_schema_tables().unwrap();
    let namespace = format!("{}:", hex("worker"));

    // 1. Stale unreadable entries (pruned, quarantined, or already compacted) are removed on retry.
    let pruned_c = DeterministicContextBuilder::default()
        .with_saga_id(1)
        .build();
    let quarantined_c = DeterministicContextBuilder::default()
        .with_saga_id(2)
        .build();
    let compacted_c = DeterministicContextBuilder::default()
        .with_saga_id(3)
        .build();
    for c in [&pruned_c, &quarantined_c, &compacted_c] {
        store.admit_and_record_intent(c, "d", "t").unwrap();
        store
            .append_for_run(
                c,
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: c.saga_type.clone(),
                    saga_started_at_millis: c.saga_started_at_millis,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 10,
                },
            )
            .unwrap();
    }
    let pruned_run = run_key(
        &namespace,
        &(
            pruned_c.saga_id.get(),
            pruned_c.saga_type.clone(),
            pruned_c.saga_started_at_millis,
        ),
    )
    .unwrap();
    let quarantined_run = run_key(
        &namespace,
        &(
            quarantined_c.saga_id.get(),
            quarantined_c.saga_type.clone(),
            quarantined_c.saga_started_at_millis,
        ),
    )
    .unwrap();
    let compacted_run = run_key(
        &namespace,
        &(
            compacted_c.saga_id.get(),
            compacted_c.saga_type.clone(),
            compacted_c.saga_started_at_millis,
        ),
    )
    .unwrap();

    // Remove pruned run summary/index, quarantine run 2, mark run 3 compacted.
    {
        let mut txn = owner.env().write_txn().unwrap();
        tables
            .participant_runs
            .delete(&mut txn, &pruned_run)
            .unwrap();
        tables
            .participant_runs
            .delete(&mut txn, &format!("~detail:{pruned_run}"))
            .unwrap();
        let prev_q = decode_summary(
            tables
                .participant_runs
                .get(&txn, &quarantined_run)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        let mut q = prev_q.clone();
        q.phase = 3;
        let q_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&q).unwrap();
        tables
            .participant_runs
            .put(&mut txn, &quarantined_run, &q_bytes)
            .unwrap();
        put_summary_indexes(
            &mut txn,
            tables.participant_runs,
            tables.participant_unresolved,
            &namespace,
            &quarantined_run,
            Some(&prev_q),
            &q,
        )
        .unwrap();
        let prev_comp = decode_summary(
            tables
                .participant_runs
                .get(&txn, &compacted_run)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        let mut comp = prev_comp.clone();
        comp.compacted = true;
        let comp_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&comp).unwrap();
        tables
            .participant_runs
            .put(&mut txn, &compacted_run, &comp_bytes)
            .unwrap();
        put_summary_indexes(
            &mut txn,
            tables.participant_runs,
            tables.participant_unresolved,
            &namespace,
            &compacted_run,
            Some(&prev_comp),
            &comp,
        )
        .unwrap();
        txn.commit().unwrap();
    }
    let mut tracker = UnreadableRunTracker::new();
    for stale in [&pruned_run, &quarantined_run, &compacted_run] {
        tracker.record_failure(stale.clone());
    }
    for _ in 0..3 {
        tracker.idle_ticks = UNREADABLE_RETRY_IDLE_TICKS - 1;
        let changed = maintain_with_tables(
            owner.shared_env(),
            tables.participant_events,
            tables.participant_runs,
            tables.participant_unresolved,
            &namespace,
            None,
            1,
            |_, _, _, _| Ok(RowDisposition::Delete),
            Some(tables.participant_dedupe),
            Some(&mut tracker),
        )
        .unwrap();
        assert_eq!(changed, 0);
    }
    assert!(
        tracker.order.is_empty(),
        "stale unreadable runs must be evicted on retry instead of looping forever"
    );

    // 2. Healthy run behind > MAX_UNREADABLE_SKIP_SET (1,024) unreadable runs must still be compacted
    // via the scan cursor without FIFO eviction trapping the scanner at the front.
    let unreadable_count = MAX_UNREADABLE_SKIP_SET + 16;
    {
        let mut txn = owner.env().write_txn().unwrap();
        for id in 100..100 + unreadable_count as u64 {
            let run = run_key(&namespace, &(id, "wf".into(), 1000)).unwrap();
            let summary = RunSummary {
                phase: 1,
                fence: Some(1),
                fence_at: 10,
                compacted: false,
            };
            let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(&summary).unwrap();
            tables
                .participant_runs
                .put(&mut txn, &run, &encoded)
                .unwrap();
            tables
                .participant_runs
                .put(&mut txn, &format!("~detail:{run}"), run.as_bytes())
                .unwrap();
            // Deliberately insert corrupt terminal fence bytes.
            tables
                .participant_events
                .put(&mut txn, &format!("{run}{:020}", 1), b"corrupt-fence")
                .unwrap();
        }
        txn.commit().unwrap();
    }
    let healthy = DeterministicContextBuilder::default()
        .with_saga_id(100 + unreadable_count as u64 + 10)
        .build();
    store.admit_and_record_intent(&healthy, "d", "t").unwrap();
    store
        .append_for_run(
            &healthy,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: healthy.saga_type.clone(),
                saga_started_at_millis: healthy.saga_started_at_millis,
                outcome: ParticipantTerminalKind::Completed,
                reason: "done".into(),
                recorded_at_millis: 10,
            },
        )
        .unwrap();
    let mut cursor_tracker = UnreadableRunTracker::new();
    // Run background maintenance batches until healthy run is compacted (well under 20 ticks).
    let mut compacted_healthy = false;
    for _ in 0..20 {
        maintain_with_tables(
            owner.shared_env(),
            tables.participant_events,
            tables.participant_runs,
            tables.participant_unresolved,
            &namespace,
            None,
            256,
            |_, bytes, _, _| {
                if bytes == b"corrupt-fence" {
                    Err("corrupt fence".into())
                } else {
                    Ok(RowDisposition::Delete)
                }
            },
            Some(tables.participant_dedupe),
            Some(&mut cursor_tracker),
        )
        .unwrap();
        if store
            .read_for_saga_type(&healthy.saga_type, healthy.saga_id)
            .unwrap()
            .len()
            == 1
        {
            compacted_healthy = true;
            break;
        }
    }
    assert!(
        compacted_healthy,
        "scan cursor must reach and compact healthy run behind >1024 unreadable runs"
    );
}

#[test]
fn corrupted_terminal_fence_fails_closed_in_compaction() {
    use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};
    use crate::{DeterministicContextBuilder, ParticipantEvent, ParticipantTerminalKind};

    let dir = tempfile::tempdir().unwrap();
    let store = LmdbParticipantStore::open(dir.path(), "worker").unwrap();
    let c = DeterministicContextBuilder::default()
        .with_saga_id(42)
        .build();
    store.admit_and_record_intent(&c, "d1", "trigger").unwrap();
    let fence_seq = store
        .append_for_run(
            &c,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: c.saga_type.clone(),
                saga_started_at_millis: c.saga_started_at_millis,
                outcome: ParticipantTerminalKind::Completed,
                reason: "done".into(),
                recorded_at_millis: 10,
            },
        )
        .unwrap();
    let owner = LmdbEnvOwner::acquire(dir.path()).unwrap();
    let suffix = format!("{fence_seq:020}");
    let fence_key = {
        let mut txn = owner.env().write_txn().unwrap();
        let rows = owner
            .env()
            .open_database::<Str, Bytes>(&txn, Some("participant_events"))
            .unwrap()
            .unwrap();
        let key = rows
            .iter(&txn)
            .unwrap()
            .map(|r| r.unwrap().0.to_owned())
            .find(|k| k.ends_with(&suffix))
            .unwrap();
        rows.put(&mut txn, &key, b"corrupt-terminal-fence").unwrap();
        txn.commit().unwrap();
        key
    };
    assert!(
        store.compact_terminal_detail(16).is_err(),
        "compaction must fail closed when terminal fence bytes are corrupt"
    );
    // Verify summary was NOT marked compacted and fence row stayed untouched.
    let rtxn = owner.env().read_txn().unwrap();
    let runs = owner
        .env()
        .open_database::<Str, Bytes>(&rtxn, Some("participant_runs"))
        .unwrap()
        .unwrap();
    let run_prefix = fence_key.strip_suffix(&suffix).unwrap();
    let summary = decode_summary(runs.get(&rtxn, run_prefix).unwrap().unwrap()).unwrap();
    assert!(!summary.compacted);
    assert!(
        runs.get(&rtxn, &format!("~detail:{run_prefix}"))
            .unwrap()
            .is_some()
    );
}

#[test]
fn aligned_rkyv_helpers_handle_aligned_stack_and_heap_scratch() {
    let small = RunSummary {
        phase: 2,
        fence: Some(42),
        fence_at: 999,
        compacted: false,
    };
    let small_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&small).unwrap();
    assert!((small_bytes.as_ptr() as usize).is_multiple_of(16));
    assert_eq!(decode_summary(&small_bytes).unwrap().fence, Some(42));
    // Unaligned <= 128 byte stack path.
    let mut unaligned_small = Vec::with_capacity(small_bytes.len() + 1);
    unaligned_small.push(0xAA);
    unaligned_small.extend_from_slice(&small_bytes);
    let decoded: RunSummary = decode_rkyv(&unaligned_small[1..]).unwrap();
    assert_eq!(decoded.fence, Some(42));
    assert_eq!(decoded.fence_at, 999);

    // Unaligned > 128 byte reusable scratch path.
    let big = vec![7u8; 512];
    let big_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&big).unwrap();
    let mut unaligned_big = Vec::with_capacity(big_bytes.len() + 1);
    unaligned_big.push(0xBB);
    unaligned_big.extend_from_slice(&big_bytes);
    let mut scratch = rkyv::util::AlignedVec::<16>::new();
    let decoded_big: Vec<u8> =
        decode_rkyv_with_scratch(&unaligned_big[1..], Some(&mut scratch)).unwrap();
    assert_eq!(decoded_big, big);
    assert!(scratch.capacity() >= big_bytes.len());
}

#[test]
fn dynamic_map_growth_vs_fixed_map_size_ceiling() {
    use crate::DeterministicContextBuilder;
    use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};

    let page = os_page_size();
    // LMDB requires 2 meta pages + root + 8 named tables + metadata pages.
    let initial = (256 * 1024usize).max(page * 32);
    let cap = (4 * 1024 * 1024usize).max(initial * 8);

    // Fixed LmdbOpenOptions::new(initial) must fail closed on MapFull.
    let fixed_dir = tempfile::tempdir().unwrap();
    let fixed_store = LmdbParticipantStore::open_with_options(
        fixed_dir.path(),
        "fixed",
        LmdbOpenOptions::new(initial),
    )
    .unwrap();
    let c = DeterministicContextBuilder::default()
        .with_saga_id(1)
        .build();
    assert!(
        fixed_store
            .admit_and_record_intent(&c, "k1", &"x".repeat(initial * 2))
            .is_err(),
        "fixed map size must fail closed on MapFull"
    );
    drop(fixed_store);

    // Dynamic LmdbOpenOptions::new(initial).with_max_map_size_bytes(cap) grows and commits.
    let grow_dir = tempfile::tempdir().unwrap();
    let grow_store = LmdbParticipantStore::open_with_options(
        grow_dir.path(),
        "grow",
        LmdbOpenOptions::new(initial).with_max_map_size_bytes(cap),
    )
    .unwrap();
    assert_eq!(
        grow_store
            .admit_and_record_intent(&c, "k1", &"x".repeat(initial * 2))
            .unwrap(),
        crate::journal::StoreAdmission::Admitted
    );
    let owner = LmdbEnvOwner::acquire_schema(grow_dir.path()).unwrap();
    assert!(
        owner.shared_env().map_size() > initial,
        "map_size should have grown beyond initial {initial}"
    );
}

#[test]
fn shared_lmdb_colocated_tables_accepted_alongside_v4_schema() {
    use crate::DeterministicContextBuilder;
    use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};

    let dir = tempfile::tempdir().unwrap();
    // Create v4 saga schema first.
    let store = LmdbParticipantStore::open(dir.path(), "worker").unwrap();
    let c = DeterministicContextBuilder::default()
        .with_saga_id(7)
        .build();
    store.admit_and_record_intent(&c, "d1", "start").unwrap();
    drop(store);

    // Co-locate shared_lmdb::META_DB_NAME + a user table via raw heed inside same LMDB dir.
    {
        let env = unsafe {
            EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(16)
                .map_size(DEFAULT_LMDB_MAP_SIZE_BYTES)
                .open(dir.path())
                .unwrap()
        };
        let mut txn = env.write_txn().unwrap();
        let shared_meta = env
            .create_database::<Str, Bytes>(&mut txn, Some(shared_lmdb::META_DB_NAME))
            .unwrap();
        shared_meta.put(&mut txn, "k", b"v").unwrap();
        let app_db = env
            .create_database::<Str, Bytes>(&mut txn, Some("co_located_user_db"))
            .unwrap();
        app_db.put(&mut txn, "user_key", b"user_val").unwrap();
        txn.commit().unwrap();
    }

    // Reopening saga store must succeed and preserve both saga and co-located data.
    let reopened = LmdbParticipantStore::open(dir.path(), "worker").unwrap();
    assert_eq!(
        reopened
            .read_for_saga_type(&c.saga_type, c.saga_id)
            .unwrap()
            .len(),
        3
    );
    let owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
    let rtxn = owner.env().read_txn().unwrap();
    let app_db = owner
        .env()
        .open_database::<Str, Bytes>(&rtxn, Some("co_located_user_db"))
        .unwrap()
        .unwrap();
    assert_eq!(
        app_db.get(&rtxn, "user_key").unwrap(),
        Some(b"user_val".as_slice())
    );
}

#[test]
fn corrupt_detail_index_entry_skipped_by_unreadable_run_tracker_without_halting_healthy_compaction()
{
    use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};
    use crate::{DeterministicContextBuilder, ParticipantEvent, ParticipantTerminalKind};

    let dir = tempfile::tempdir().unwrap();
    let store = LmdbParticipantStore::open(dir.path(), "worker").unwrap();
    let mut owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
    let tables = owner.ensure_schema_tables().unwrap();
    let namespace = format!("{}:", hex("worker"));

    // Write invalid UTF-8 and foreign namespace ~detail: entries before a healthy run.
    {
        let mut txn = owner.env().write_txn().unwrap();
        tables
            .participant_runs
            .put(
                &mut txn,
                &format!("~detail:{namespace}00000000000000000001"),
                &[0xff, 0xfe],
            )
            .unwrap();
        tables
            .participant_runs
            .put(
                &mut txn,
                &format!("~detail:{namespace}00000000000000000002"),
                b"foreign:run",
            )
            .unwrap();
        txn.commit().unwrap();
    }

    let healthy = DeterministicContextBuilder::default()
        .with_saga_id(99)
        .build();
    store.admit_and_record_intent(&healthy, "d", "t").unwrap();
    store
        .append_for_run(
            &healthy,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: healthy.saga_type.clone(),
                saga_started_at_millis: healthy.saga_started_at_millis,
                outcome: ParticipantTerminalKind::Completed,
                reason: "done".into(),
                recorded_at_millis: 10,
            },
        )
        .unwrap();

    let mut tracker = UnreadableRunTracker::new();
    let changed = maintain_with_tables(
        owner.shared_env(),
        tables.participant_events,
        tables.participant_runs,
        tables.participant_unresolved,
        &namespace,
        None,
        16,
        |_, _, _, _| Ok(RowDisposition::Delete),
        Some(tables.participant_dedupe),
        Some(&mut tracker),
    )
    .unwrap();
    assert_eq!(changed, 1);
    assert_eq!(
        store
            .read_for_saga_type(&healthy.saga_type, healthy.saga_id)
            .unwrap()
            .len(),
        1
    );
    assert!(tracker.contains(&format!("~detail:{namespace}00000000000000000001")));
    assert!(tracker.contains(&format!("~detail:{namespace}00000000000000000002")));
}

#[test]
fn idle_maintenance_tick_performs_zero_write_txns() {
    let dir = tempfile::tempdir().unwrap();
    let mut owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
    let tables = owner.ensure_schema_tables().unwrap();
    let namespace = format!("{}:", hex("idle_worker"));
    let before = owner.shared_env().write_txn_count();
    let mut tracker = UnreadableRunTracker::new();
    let changed = maintain_with_tables(
        owner.shared_env(),
        tables.participant_events,
        tables.participant_runs,
        tables.participant_unresolved,
        &namespace,
        None,
        16,
        |_, _, _, _| Ok(RowDisposition::Delete),
        None,
        Some(&mut tracker),
    )
    .unwrap();
    assert_eq!(changed, 0);
    assert_eq!(
        owner.shared_env().write_txn_count(),
        before,
        "idle maintenance tick must not open any write transaction"
    );
}

#[cfg(unix)]
#[test]
fn reuse_refuses_unlinked_or_replaced_data_mdb() {
    let dir = tempfile::tempdir().unwrap();
    let first = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
    let data_path = dir.path().join("data.mdb");
    let backup_path = dir.path().join("data.mdb.bak");
    std::fs::rename(&data_path, &backup_path).unwrap();
    let err = LmdbEnvOwner::acquire_schema(dir.path()).unwrap_err();
    assert!(
        err.contains("data.mdb missing"),
        "expected missing data.mdb refusal, got: {err}"
    );
    // Replace with a distinct inode.
    std::fs::copy(&backup_path, &data_path).unwrap();
    let err = LmdbEnvOwner::acquire_schema(dir.path()).unwrap_err();
    assert!(
        err.contains("inode changed"),
        "expected inode-changed refusal, got: {err}"
    );
    drop(first);
}

#[test]
fn fresh_tiny_map_full_does_not_brick_directory() {
    use crate::journal::lmdb::LmdbParticipantStore;
    let dir = tempfile::tempdir().unwrap();
    let tiny = 4 * os_page_size();
    let err =
        LmdbParticipantStore::open_with_options(dir.path(), "worker", LmdbOpenOptions::new(tiny));
    assert!(
        err.is_err(),
        "4-page map should fail schema init with MapFull"
    );
    // Reopening with a normal map size must succeed instead of failing closed as incompatible schema.
    let store = LmdbParticipantStore::open_with_options(
        dir.path(),
        "worker",
        LmdbOpenOptions::new(16 * 1024 * 1024),
    )
    .expect("directory must not be bricked after failed fresh schema initialization");
    drop(store);
}

#[cfg(unix)]
#[test]
fn probe_existing_schema_recovers_from_stale_reader_slots() {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::process::{Command, Stdio};

    // Subprocess helper modes:
    // - "holder": keeps a live env open with 0 txns so LMDB retains lock.mdb across the crash.
    // - "crasher": fills all 8 reader slots and calls _exit(0) so the slots stay stale.
    if let (Ok(target), Ok(role)) = (
        std::env::var("SAGA_TEST_STALE_READERS_DIR"),
        std::env::var("SAGA_TEST_STALE_READERS_ROLE"),
    ) {
        let env = unsafe {
            EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(16)
                .max_readers(8)
                .open(Path::new(&target))
                .unwrap()
        };
        if role == "holder" {
            let mut stdout = std::io::stdout();
            writeln!(stdout, "ready").unwrap();
            stdout.flush().unwrap();
            let mut buf = Vec::new();
            let _ = std::io::stdin().read_to_end(&mut buf);
            drop(env);
            return;
        }
        let mut txns = Vec::new();
        for _ in 0..8 {
            txns.push(env.read_txn().unwrap());
        }
        unsafe extern "C" {
            fn _exit(status: core::ffi::c_int) -> !;
        }
        std::mem::forget(txns);
        std::mem::forget(env);
        unsafe { _exit(0) };
    }

    use crate::journal::lmdb::LmdbParticipantStore;
    let dir = tempfile::tempdir().unwrap();
    let opts = LmdbOpenOptions::new(16 * 1024 * 1024).with_max_readers(8);
    let store =
        LmdbParticipantStore::open_with_options(dir.path(), "worker", opts.clone()).unwrap();
    drop(store);

    let exe = std::env::current_exe().unwrap();
    let test_name = "lmdb_owner::tests::probe_existing_schema_recovers_from_stale_reader_slots";
    let mut holder = Command::new(&exe)
        .arg("--exact")
        .arg(test_name)
        .arg("--nocapture")
        .env("SAGA_TEST_STALE_READERS_DIR", dir.path())
        .env("SAGA_TEST_STALE_READERS_ROLE", "holder")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    let mut stdout = BufReader::new(holder.stdout.take().unwrap());
    loop {
        line.clear();
        if stdout.read_line(&mut line).unwrap() == 0 {
            panic!("holder exited before signaling ready");
        }
        if line.trim() == "ready" {
            break;
        }
    }

    let status = Command::new(&exe)
        .arg("--exact")
        .arg(test_name)
        .env("SAGA_TEST_STALE_READERS_DIR", dir.path())
        .env("SAGA_TEST_STALE_READERS_ROLE", "crasher")
        .status()
        .unwrap();
    assert!(status.success());

    // Confirm probe_existing_schema_read_only clears stale reader slots and recovers.
    let result = LmdbParticipantStore::open_with_options(dir.path(), "worker", opts);
    drop(holder.stdin.take());
    let _ = holder.wait();
    result.expect("probe_existing_schema_read_only must clear stale reader slots and recover");
}

#[test]
fn joining_open_env_rejects_durability_downgrade() {
    use crate::LmdbTerminalResolverJournal;
    use crate::journal::lmdb::LmdbParticipantStore;

    let dir = tempfile::tempdir().unwrap();
    let nosync = LmdbOpenOptions::new(16 * 1024 * 1024).with_durability(DurabilityMode::NoSync);
    let first = LmdbParticipantStore::open_with_options(dir.path(), "a", nosync).unwrap();

    let err_participant = LmdbParticipantStore::open(dir.path(), "b").unwrap_err();
    assert!(
        err_participant.to_string().contains("durability="),
        "expected durability conflict for participant open(), got: {err_participant}"
    );
    let err_resolver = LmdbTerminalResolverJournal::open(dir.path(), "wf_a").unwrap_err();
    assert!(
        err_resolver.to_string().contains("durability="),
        "expected durability conflict for resolver open(), got: {err_resolver}"
    );
    drop(first);
}

#[test]
fn reopen_auto_grown_env_preserves_map_size_and_rejects_max_map_size_mismatch() {
    use crate::DeterministicContextBuilder;
    use crate::journal::{ParticipantStore, lmdb::LmdbParticipantStore};

    let page = os_page_size();
    let initial = (256 * 1024usize).max(page * 32);
    let cap = (4 * 1024 * 1024usize).max(initial * 8);
    let dir = tempfile::tempdir().unwrap();
    let opts = LmdbOpenOptions::new(initial).with_max_map_size_bytes(cap);

    let store = LmdbParticipantStore::open_with_options(dir.path(), "grow", opts.clone()).unwrap();
    let c = DeterministicContextBuilder::default()
        .with_saga_id(1)
        .build();
    store
        .admit_and_record_intent(&c, "k1", &"x".repeat(initial * 2))
        .unwrap();
    let grown_size = LmdbEnvOwner::acquire_schema(dir.path())
        .unwrap()
        .shared_env()
        .map_size();
    assert!(grown_size > initial);

    // Joining an active env with a different max_map_size_bytes must fail closed.
    let err = LmdbEnvOwner::acquire_schema_with_options(
        dir.path(),
        &LmdbOpenOptions::new(initial).with_max_map_size_bytes(cap * 2),
    )
    .unwrap_err();
    assert!(
        err.contains("max_map_size="),
        "expected max_map_size mismatch error, got: {err}"
    );
    drop(store);

    // Reopening after close must adopt on-disk grown mm_mapsize instead of reverting to `initial`.
    let reopened = LmdbParticipantStore::open_with_options(dir.path(), "grow", opts).unwrap();
    let reopened_owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
    assert_eq!(reopened_owner.shared_env().map_size(), grown_size);
    drop((reopened_owner, reopened));
}

#[test]
fn maintenance_handle_drop_immediately_prunes_job() {
    let dir = tempfile::tempdir().unwrap();
    let owner = LmdbEnvOwner::acquire_schema(dir.path()).unwrap();
    let cfg = LmdbMaintenanceConfig {
        compact_interval: Duration::from_secs(60),
        runs_per_batch: 4,
    };
    let handle = owner
        .register_maintenance("ns:drop_immediate".into(), &cfg, Arc::new(|_, _| {}))
        .unwrap();
    drop(handle);
    let maint_guard = owner.maintenance_cell.lock().unwrap();
    let state = maint_guard.as_ref().unwrap().shared.0.lock().unwrap();
    assert!(
        state.jobs.is_empty(),
        "MaintenanceHandle::drop must prune dead jobs under the mutex before notifying"
    );
}

#[test]
fn update_max_run_start_millis_rejects_overflow_and_preserves_zero() {
    let dir = tempfile::tempdir().unwrap();
    let db = IndexedStore::open(
        LmdbEnvOwner::acquire(dir.path()).unwrap(),
        "participant",
        "61:".into(),
    )
    .unwrap();
    let overflow = crate::context::MAX_OBSERVABLE_RUN_START_MILLIS + 1;
    let key = run_key(&db.namespace, &(77, "qa_overflow".into(), overflow)).unwrap();
    let mut txn = db.env().write_txn().unwrap();
    let err = db
        .put_summary(&mut txn, &key, &RunSummary::default())
        .unwrap_err();
    assert!(
        err.contains("corrupt SagaContext: invalid saga_started_at_millis="),
        "unexpected error: {err}"
    );
    txn.abort();
    let mut txn = db.env().write_txn().unwrap();
    db.update_max_run_start_millis_tx(&mut txn, 0).unwrap();
    txn.commit().unwrap();
    assert_eq!(db.max_run_start_millis().unwrap(), 0);
}
