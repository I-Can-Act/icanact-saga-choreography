//! One live resolver owns a durable journal in this process.

use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use icanact_saga_choreography::*;

define_saga_workflow_contract! {
    struct Orders { saga_type: "orders", first_step: a, failure_authority: any, success_criteria: all_of [a],
        overall_timeout_ms: 60_000, stalled_timeout_ms: 60_000,
        steps: { a => { participant: "a", depends_on: on_start } } }
}
define_saga_workflow_contract! {
    struct Refunds { saga_type: "refunds", first_step: a, failure_authority: any, success_criteria: all_of [a],
        overall_timeout_ms: 60_000, stalled_timeout_ms: 60_000,
        steps: { a => { participant: "a", depends_on: on_start } } }
}

/// Sharing used to be accepted while the journal was empty, and then blocked both
/// resolvers from attaching after a restart with unresolved sagas.
#[test]
fn a_journal_in_use_by_another_saga_type_is_refused_at_attach() {
    let bus = SagaChoreographyBus::new();
    let shared = Arc::new(InMemoryTerminalResolverJournal::default());
    bus.attach_durable_terminal_resolver_for_contract::<Orders, _>("r", Arc::clone(&shared))
        .unwrap();
    // Attaching the same resolver again stays idempotent.
    bus.attach_durable_terminal_resolver_for_contract::<Orders, _>("r", Arc::clone(&shared))
        .unwrap();

    let error = bus
        .attach_durable_terminal_resolver_for_contract::<Refunds, _>("r", shared)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("already used by saga_type=orders"),
        "{error}"
    );

    // The refusal leaves the type free to attach with its own journal.
    bus.attach_durable_terminal_resolver_for_contract::<Refunds, _>(
        "r",
        Arc::new(InMemoryTerminalResolverJournal::default()),
    )
    .unwrap();
}

#[test]
fn concurrent_attaches_of_one_journal_have_one_winner() {
    for _ in 0..50 {
        let bus = SagaChoreographyBus::new();
        let shared = Arc::new(InMemoryTerminalResolverJournal::default());
        let gate = std::sync::Barrier::new(2);
        let (orders, refunds) = std::thread::scope(|scope| {
            let orders = scope.spawn(|| {
                gate.wait();
                bus.attach_durable_terminal_resolver_for_contract::<Orders, _>(
                    "r",
                    Arc::clone(&shared),
                )
            });
            let refunds = scope.spawn(|| {
                gate.wait();
                bus.attach_durable_terminal_resolver_for_contract::<Refunds, _>(
                    "r",
                    Arc::clone(&shared),
                )
            });
            (orders.join().unwrap(), refunds.join().unwrap())
        });
        assert!(
            orders.is_ok() != refunds.is_ok(),
            "orders={orders:?} refunds={refunds:?}"
        );
        let error = orders.err().or(refunds.err()).unwrap();
        assert!(
            error.to_string().contains("already used by saga_type="),
            "{error}"
        );
    }
}

#[test]
fn journal_instance_is_exclusive_until_detach_or_last_bus_drop() {
    let first = SagaChoreographyBus::new();
    let second = SagaChoreographyBus::new();
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    let attach = |bus: &SagaChoreographyBus| {
        bus.attach_durable_terminal_resolver_for_contract::<Orders, _>("r", Arc::clone(&journal))
    };

    attach(&first).unwrap();
    attach(&first).unwrap();
    assert!(matches!(
        attach(&second),
        Err(SagaBusSetupError::ConflictingPolicy { .. })
    ));
    assert!(matches!(
        second.attach_durable_terminal_resolver_for_contract::<Orders, _>(
            "r",
            Arc::new(Arc::clone(&journal)),
        ),
        Err(SagaBusSetupError::ConflictingPolicy { .. })
    ));
    assert!(first.detach_terminal_resolver(Orders::saga_type()));
    attach(&second).unwrap();

    let clone = second.clone();
    let released = second.release_waiter();
    drop(second);
    assert!(matches!(
        attach(&first),
        Err(SagaBusSetupError::ConflictingPolicy { .. })
    ));
    drop(clone);
    assert!(released.wait_timeout(Duration::from_secs(3)));
    attach(&first).unwrap();
}

#[cfg(feature = "lmdb")]
#[test]
fn reopened_lmdb_alias_is_refused_before_it_can_warm_a_second_cache() {
    let dir = tempfile::tempdir().unwrap();
    let first = SagaChoreographyBus::new();
    let second = SagaChoreographyBus::new();
    let saga_type = Orders::saga_type();
    let journal = Arc::new(LmdbTerminalResolverJournal::open(dir.path(), saga_type).unwrap());
    let alias =
        Arc::new(LmdbTerminalResolverJournal::open(&dir.path().join("."), saga_type).unwrap());

    first
        .register_workflow_contract_provider::<Orders>()
        .unwrap();
    let _step = first
        .subscribe_workflow_step_fn(saga_type, "a", |_| true)
        .unwrap();
    first
        .attach_durable_terminal_resolver_for_contract::<Orders, _>("r", Arc::clone(&journal))
        .unwrap();
    first
        .activate_terminal_resolver_recovery(saga_type)
        .unwrap();

    let context = SagaContext::try_new_root(SagaId::new(9203), saga_type, "a").unwrap();
    first
        .publish_strict(SagaChoreographyEvent::SagaStarted {
            context: context.clone(),
            payload: vec![],
        })
        .unwrap();
    first
        .publish_strict(SagaChoreographyEvent::step_completed(
            context.try_next_step("a").unwrap(),
            vec![],
            vec![],
            false,
        ))
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while first.take_terminal_outcome_for_run(&context).is_none() {
        assert!(
            std::time::Instant::now() < deadline,
            "orders run did not complete"
        );
        std::thread::sleep(Duration::from_millis(5));
    }

    // An independently opened gate used to cache this resolved run on a
    // rejected replay and miss a successor admitted through the first gate.
    let attach_alias = || {
        second.attach_durable_terminal_resolver_for_contract::<Orders, _>("r", Arc::clone(&alias))
    };
    assert!(matches!(
        attach_alias(),
        Err(SagaBusSetupError::ConflictingPolicy { .. })
    ));

    let refunds =
        Arc::new(LmdbTerminalResolverJournal::open(dir.path(), Refunds::saga_type()).unwrap());
    second
        .attach_durable_terminal_resolver_for_contract::<Refunds, _>("r", refunds)
        .unwrap();
    assert!(first.detach_terminal_resolver(saga_type));
    attach_alias().unwrap();
}

struct FailFirstRestore {
    journal: InMemoryTerminalResolverJournal,
    first_restore: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
}

impl TerminalResolverJournal for FailFirstRestore {
    fn max_run_start_millis(&self) -> Result<u64, TerminalResolverJournalError> {
        let first_restore = self.first_restore.lock().unwrap().take();
        if let Some((entered, resume)) = first_restore {
            entered.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(3)).unwrap();
            return Err(TerminalResolverJournalError::Storage(
                "restore failed".into(),
            ));
        }
        self.journal.max_run_start_millis()
    }

    fn append(&self, event: SagaChoreographyEvent) -> Result<u64, TerminalResolverJournalError> {
        self.journal.append(event)
    }

    fn append_batch(
        &self,
        events: &[SagaChoreographyEvent],
    ) -> Result<Vec<u64>, TerminalResolverJournalError> {
        self.journal.append_batch(events)
    }

    fn read_all(&self) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        self.journal.read_all()
    }

    fn read_saga_for_type_bounded(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        max_entries: usize,
    ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        self.journal
            .read_saga_for_type_bounded(saga_type, saga_id, max_entries)
    }

    fn visit_unresolved_runs_for_saga_type(
        &self,
        saga_type: &str,
        visitor: &mut dyn FnMut(
            &TerminalResolverJournalEntry,
        ) -> Result<(), TerminalResolverJournalError>,
    ) -> Result<(), TerminalResolverJournalError> {
        self.journal
            .visit_unresolved_runs_for_saga_type(saga_type, visitor)
    }

    fn compact_terminal_detail(
        &self,
        batch_limit: usize,
    ) -> Result<usize, TerminalResolverJournalError> {
        self.journal.compact_terminal_detail(batch_limit)
    }

    fn prune_resolved_before(
        &self,
        cutoff_millis: u64,
        batch_limit: usize,
    ) -> Result<usize, TerminalResolverJournalError> {
        self.journal
            .prune_resolved_before(cutoff_millis, batch_limit)
    }
}

#[test]
fn restore_claim_blocks_competitors_and_is_released_on_failure() {
    let (entered_tx, entered_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let journal = Arc::new(FailFirstRestore {
        journal: InMemoryTerminalResolverJournal::default(),
        first_restore: Mutex::new(Some((entered_tx, resume_rx))),
    });
    let first = SagaChoreographyBus::new();
    let second = SagaChoreographyBus::new();
    let attach = |bus: &SagaChoreographyBus| {
        bus.attach_durable_terminal_resolver_for_contract::<Orders, _>("r", Arc::clone(&journal))
    };
    let (first_result, second_result) = std::thread::scope(|scope| {
        let attempt = scope.spawn(|| attach(&first));
        entered_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        let second_result = attach(&second);
        resume_tx.send(()).unwrap();
        (attempt.join().unwrap(), second_result)
    });
    assert!(matches!(
        first_result,
        Err(SagaBusSetupError::JournalError(_))
    ));
    assert!(matches!(
        second_result,
        Err(SagaBusSetupError::ConflictingPolicy { .. })
    ));
    attach(&second).unwrap();
}
