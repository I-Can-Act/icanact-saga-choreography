use std::collections::HashSet;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use icanact_saga_choreography::{
    DependencySpec, FailureAuthority, InMemoryTerminalResolverJournal, SagaBusPublishError,
    SagaBusSetupError, SagaChoreographyBus, SagaChoreographyEvent, SagaContext, SagaId,
    SagaWorkflowContract, SagaWorkflowStepContract, SuccessCriteria, TerminalPolicy,
    TerminalResolverJournal, TerminalResolverJournalEntry, TerminalResolverJournalError,
};

const TOPIC: &str = "contract_ownership";
const STEPS: &[SagaWorkflowStepContract] = &[
    SagaWorkflowStepContract {
        step_name: "a",
        participant_id: "participant_a",
        depends_on: DependencySpec::OnSagaStart,
    },
    SagaWorkflowStepContract {
        step_name: "b",
        participant_id: "participant_b",
        depends_on: DependencySpec::OnSagaStart,
    },
    SagaWorkflowStepContract {
        step_name: "c",
        participant_id: "participant_c",
        depends_on: DependencySpec::After("a"),
    },
];
const TIMEOUT: Duration = Duration::from_secs(60);
const REQUIRED_COUNT: usize = 2;

fn names<const N: usize>(steps: [&str; N]) -> HashSet<Box<str>> {
    steps.into_iter().map(Box::from).collect()
}

fn policy(required_count: usize, steps: &'static [SagaWorkflowStepContract]) -> TerminalPolicy {
    TerminalPolicy::try_new(
        TOPIC.into(),
        "contract_ownership/v1".into(),
        FailureAuthority::AnyParticipant,
        SuccessCriteria::Quorum {
            group_steps: names(["a", "b", "c"]),
            required_count,
        },
        TIMEOUT,
        TIMEOUT,
        steps,
    )
    .unwrap()
}

struct Contract<const QUORUM: usize, const FIRST_STEP_B: bool = false>;

impl<const QUORUM: usize, const FIRST_STEP_B: bool> SagaWorkflowContract
    for Contract<QUORUM, FIRST_STEP_B>
{
    fn saga_type() -> &'static str {
        TOPIC
    }

    fn first_step() -> &'static str {
        if FIRST_STEP_B { "b" } else { "a" }
    }

    fn steps() -> &'static [SagaWorkflowStepContract] {
        STEPS
    }

    fn terminal_policy() -> TerminalPolicy {
        policy(QUORUM, &[])
    }
}

type RegisteredContract = Contract<REQUIRED_COUNT>;

fn assert_policy_conflict(result: Result<(), SagaBusSetupError>) {
    assert!(
        matches!(result, Err(SagaBusSetupError::ConflictingPolicy { .. })),
        "expected a policy conflict, got {result:?}"
    );
}

#[test]
fn contract_first_rejects_every_policy_disagreement() {
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<RegisteredContract>()
        .unwrap();
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    let base = RegisteredContract::effective_terminal_policy();
    let changed_criteria = TerminalPolicy::try_new(
        TOPIC.into(),
        base.policy_id().into(),
        FailureAuthority::AnyParticipant,
        SuccessCriteria::AllOf(names(["a"])),
        TIMEOUT,
        TIMEOUT,
        STEPS,
    )
    .unwrap();
    for mismatched in [
        changed_criteria,
        policy(1, STEPS),
        base.clone()
            .try_with_failure_authority(FailureAuthority::DenySteps(names(["c"])))
            .unwrap(),
        base.clone()
            .try_with_overall_timeout(Duration::from_secs(90))
            .unwrap(),
        base.try_with_stalled_timeout(Duration::from_secs(30))
            .unwrap(),
    ] {
        assert_policy_conflict(bus.attach_durable_terminal_resolver(
            mismatched,
            "resolver",
            Arc::clone(&journal),
        ));
    }
    assert!(journal.read_all().unwrap().is_empty());

    // Attaching with omitted descriptors uses the registered graph, and the same
    // effective policy can be attached again using an explicit graph.
    bus.attach_durable_terminal_resolver(
        RegisteredContract::terminal_policy(),
        "resolver",
        Arc::clone(&journal),
    )
    .unwrap();
    bus.attach_durable_terminal_resolver_for_contract::<RegisteredContract, _>("resolver", journal)
        .unwrap();
}

#[test]
fn resolver_first_rejects_conflicting_contract() {
    let bus = SagaChoreographyBus::new();
    bus.attach_terminal_resolver(policy(1, STEPS), "resolver")
        .unwrap();
    assert_policy_conflict(bus.register_workflow_contract_provider::<RegisteredContract>());
    bus.register_workflow_contract_provider::<Contract<1>>()
        .unwrap();
    bus.register_workflow_contract_provider::<Contract<1>>()
        .unwrap();
}

#[test]
fn reregistering_does_not_replace_the_contract() {
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<RegisteredContract>()
        .unwrap();
    assert_policy_conflict(bus.register_workflow_contract_provider::<Contract<1>>());
    assert_policy_conflict(
        bus.register_workflow_contract_provider::<Contract<REQUIRED_COUNT, true>>(),
    );
    bus.register_workflow_contract_provider::<RegisteredContract>()
        .unwrap();
    bus.attach_terminal_resolver_for_contract::<RegisteredContract>("resolver")
        .unwrap();
}

struct PausedJournal {
    inner: InMemoryTerminalResolverJournal,
    entered: mpsc::Sender<()>,
    resume: Mutex<mpsc::Receiver<()>>,
}

impl TerminalResolverJournal for PausedJournal {
    fn max_run_start_millis(&self) -> Result<u64, TerminalResolverJournalError> {
        self.entered.send(()).unwrap();
        self.resume
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(3))
            .unwrap();
        self.inner.max_run_start_millis()
    }

    fn append(&self, event: SagaChoreographyEvent) -> Result<u64, TerminalResolverJournalError> {
        self.inner.append(event)
    }

    fn append_batch(
        &self,
        events: &[SagaChoreographyEvent],
    ) -> Result<Vec<u64>, TerminalResolverJournalError> {
        self.inner.append_batch(events)
    }

    fn read_all(&self) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        self.inner.read_all()
    }

    fn read_saga_for_type_bounded(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        max_entries: usize,
    ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
        self.inner
            .read_saga_for_type_bounded(saga_type, saga_id, max_entries)
    }

    fn visit_unresolved_runs_for_saga_type(
        &self,
        saga_type: &str,
        visitor: &mut dyn FnMut(
            &TerminalResolverJournalEntry,
        ) -> Result<(), TerminalResolverJournalError>,
    ) -> Result<(), TerminalResolverJournalError> {
        self.inner
            .visit_unresolved_runs_for_saga_type(saga_type, visitor)
    }

    fn compact_terminal_detail(
        &self,
        batch_limit: usize,
    ) -> Result<usize, TerminalResolverJournalError> {
        self.inner.compact_terminal_detail(batch_limit)
    }

    fn prune_resolved_before(
        &self,
        cutoff_millis: u64,
        batch_limit: usize,
    ) -> Result<usize, TerminalResolverJournalError> {
        self.inner.prune_resolved_before(cutoff_millis, batch_limit)
    }
}

#[test]
fn final_install_checks_contract_registered_during_restore() {
    let bus = SagaChoreographyBus::new();
    let (entered, during_restore) = mpsc::channel();
    let (finish_restore, resume) = mpsc::channel();
    let journal = Arc::new(PausedJournal {
        inner: InMemoryTerminalResolverJournal::default(),
        entered,
        resume: Mutex::new(resume),
    });
    let (registered, attached) = std::thread::scope(|scope| {
        let attach = scope.spawn(|| {
            bus.attach_durable_terminal_resolver(policy(1, STEPS), "resolver", Arc::clone(&journal))
        });
        during_restore.recv_timeout(Duration::from_secs(3)).unwrap();
        let registered = bus.register_workflow_contract_provider::<RegisteredContract>();
        finish_restore.send(()).unwrap();
        (registered, attach.join().unwrap())
    });
    registered.unwrap();
    assert_policy_conflict(attached);
    bus.attach_terminal_resolver_for_contract::<RegisteredContract>("resolver")
        .unwrap();
}

fn attach_membership_bus(journal: &Arc<InMemoryTerminalResolverJournal>) -> SagaChoreographyBus {
    let bus = SagaChoreographyBus::new();
    let setup = bus
        .workflow::<RegisteredContract>()
        .unwrap()
        .attach_durable_resolver("resolver", Arc::clone(journal))
        .unwrap();
    for step in STEPS {
        bus.subscribe_workflow_step_fn(TOPIC, step.step_name, |_| true)
            .unwrap();
    }
    setup.activate().unwrap();
    bus
}

fn start_membership_run(bus: &SagaChoreographyBus) -> SagaContext {
    let context = SagaContext::try_new_root(SagaId::new(1), TOPIC, "a").unwrap();
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: context.clone(),
        payload: vec![],
    })
    .unwrap();
    context
}

#[test]
fn undeclared_clean_step_progress_is_rejected_before_fanout() {
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    let bus = attach_membership_bus(&journal);
    let (send, observed) = mpsc::channel();
    bus.subscribe_checked_fn(TOPIC, move |event| send.send(event.clone()).is_ok())
        .unwrap();
    let context = start_membership_run(&bus);
    let retired = context.try_next_step("retired_step").unwrap();
    let failure =
        SagaChoreographyEvent::step_failed_default(retired.clone(), "declined".into(), false);
    for event in [
        failure,
        SagaChoreographyEvent::StepStarted {
            context: retired.clone(),
        },
        SagaChoreographyEvent::step_completed(retired, vec![], vec![], false),
    ] {
        let result = bus.publish_strict(event.clone());
        assert!(matches!(
            result,
            Err(SagaBusPublishError::AdmissionRejected { reason, .. })
                if reason.contains("retired_step")
        ));
        let stats = bus.publish_best_effort(event);
        assert_eq!((stats.attempted, stats.delivered), (0, 0));
    }
    for step in ["a", "b"] {
        bus.publish_strict(SagaChoreographyEvent::step_completed(
            context.try_next_step(step).unwrap(),
            vec![],
            vec![],
            false,
        ))
        .unwrap();
    }
    while let Ok(event) = observed.recv_timeout(Duration::from_secs(3)) {
        assert_ne!(event.context().step_name(), "retired_step");
        assert!(!matches!(
            event,
            SagaChoreographyEvent::CompensationRequested { .. }
        ));
        if event.terminal_outcome().is_some() {
            assert!(matches!(event, SagaChoreographyEvent::SagaCompleted { .. }));
            return;
        }
    }
    panic!("declared steps did not complete the workflow");
}

#[test]
fn undeclared_effect_evidence_is_retained_without_an_undo_request() {
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    let bus = attach_membership_bus(&journal);
    let (send, observed) = mpsc::channel();
    bus.subscribe_checked_fn(TOPIC, move |event| send.send(event.clone()).is_ok())
        .unwrap();
    let context = start_membership_run(&bus);
    let evidence = SagaChoreographyEvent::step_failed_default(
        context.try_next_step("retired_step").unwrap(),
        "an effect needs cleanup".into(),
        true,
    );
    let stats = bus.publish_strict(evidence.clone()).unwrap();
    assert_eq!((stats.attempted, stats.delivered), (1, 1));
    let quarantine = loop {
        let event = observed.recv_timeout(Duration::from_secs(3)).unwrap();
        assert_ne!(event, evidence);
        assert!(!matches!(
            event,
            SagaChoreographyEvent::CompensationRequested { .. }
        ));
        if event.terminal_outcome().is_some() {
            assert!(matches!(
                &event,
                SagaChoreographyEvent::SagaQuarantined { reason, step, .. }
                    if reason.contains("undeclared") && step.as_ref() == "retired_step"
            ));
            break event;
        }
    };
    let release = bus.release_waiter();
    drop(bus);
    assert!(release.wait_timeout(Duration::from_secs(3)));

    let reopened = attach_membership_bus(&journal);
    let rows = journal.read_all().unwrap();
    assert_eq!(rows.len(), 3, "unexpected rows after recovery: {rows:?}");
    assert!(rows.iter().any(|row| row.event == evidence));
    assert!(rows.iter().any(|row| row.event == quarantine));
    let rejected_start = reopened.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: SagaContext::try_new_root(context.saga_id(), TOPIC, "a").unwrap(),
        payload: vec![],
    });
    assert!(matches!(
        rejected_start,
        Err(SagaBusPublishError::AdmissionRejected { .. })
    ));
}

#[test]
fn undeclared_recovered_effect_does_not_trigger_work_under_a_renamed_step() {
    use icanact_saga_choreography::{
        InMemoryParticipantStore, SagaParticipantSupport,
        durability::publish_recovered_participant_events,
    };

    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    let context = SagaContext::try_new_root(SagaId::new(2), TOPIC, "a").unwrap();
    let retired = context.try_next_step("retired_step").unwrap();
    let history = [
        SagaChoreographyEvent::SagaStarted {
            context: context.clone(),
            payload: vec![4],
        },
        SagaChoreographyEvent::StepStarted {
            context: retired.clone(),
        },
    ];
    journal.append_batch(&history).unwrap();
    let bus = SagaChoreographyBus::new();
    let setup = bus
        .workflow::<RegisteredContract>()
        .unwrap()
        .attach_durable_resolver("resolver", Arc::clone(&journal))
        .unwrap();
    let (send, observed) = mpsc::channel();
    bus.subscribe_checked_fn(TOPIC, move |event| send.send(event.clone()).is_ok())
        .unwrap();
    let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
    support.attach_bus(bus.clone()).unwrap();
    let evidence =
        SagaChoreographyEvent::step_completed_with_effect(retired, vec![2], vec![4], false);
    assert_eq!(
        publish_recovered_participant_events(&mut support, &bus, vec![evidence.clone()]).unwrap(),
        1
    );
    assert!(observed.try_recv().is_err());
    setup.activate().unwrap();
    let quarantine = observed.recv_timeout(Duration::from_secs(3)).unwrap();
    assert!(matches!(
        &quarantine,
        SagaChoreographyEvent::SagaQuarantined { .. }
    ));
    assert!(observed.try_recv().is_err());
    let rows: Vec<_> = journal
        .read_all()
        .unwrap()
        .into_iter()
        .map(|row| row.event)
        .collect();
    assert_eq!(&rows[..history.len()], &history);
    assert_eq!(rows[history.len()..], [evidence, quarantine]);
}

mod step_ownership {
    use super::*;
    use icanact_core::local_sync::{self, SyncActor, SyncActorRef};
    use icanact_saga_choreography::durability::SagaIngress;
    use icanact_saga_choreography::{
        CompensationError, CompensationOutput, HasSagaParticipantSupport, InMemoryParticipantStore,
        ParticipantStore, SagaBindError, SagaContext, SagaParticipant, SagaParticipantChannel,
        SagaParticipantSupport, StepError, StepOutput,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct EffectOwner<S: ParticipantStore> {
        support: SagaParticipantSupport<S>,
        executions: Arc<AtomicUsize>,
    }

    impl<S: ParticipantStore> HasSagaParticipantSupport for EffectOwner<S> {
        type Store = S;

        fn saga_support(&self) -> &SagaParticipantSupport<S> {
            &self.support
        }

        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<S> {
            &mut self.support
        }
    }

    impl<S: ParticipantStore> SagaParticipant for EffectOwner<S> {
        fn step_name(&self) -> &str {
            "a"
        }

        fn saga_types(&self) -> &[&'static str] {
            &[TOPIC]
        }

        fn execute_step(&mut self, _: &SagaContext, _: &[u8]) -> Result<StepOutput, StepError> {
            self.executions.fetch_add(1, Ordering::SeqCst);
            Ok(StepOutput::Completed {
                output: vec![],
                compensation_data: vec![],
            })
        }

        fn compensate_step(
            &mut self,
            _: &SagaContext,
            _: &[u8],
        ) -> Result<CompensationOutput, CompensationError> {
            Ok(CompensationOutput::Completed)
        }
    }

    impl<S: ParticipantStore> SyncActor for EffectOwner<S> {
        type Contract = local_sync::contract::TellAsk;
        type Tell = bool;
        type Ask = ();
        type Reply = ();
        type Channel = SagaParticipantChannel<()>;
        type PubSub = ();
        type Broadcast = ();

        fn handle_tell(&mut self, _: bool) {}
        fn handle_ask(&mut self, _: ()) {}

        fn handle_channel(&mut self, _: local_sync::ChannelId, message: Self::Channel) {
            if let SagaParticipantChannel::Saga(event) = message {
                SagaIngress::sync_participant(self, event).apply();
            }
        }
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn concurrent_bindings_with_distinct_store_keys_have_one_effect_owner() {
        use icanact_saga_choreography::LmdbParticipantStore;
        use std::sync::Barrier;

        let bus = SagaChoreographyBus::new();
        bus.workflow::<Contract<1>>()
            .unwrap()
            .attach_in_memory_resolver("resolver")
            .unwrap()
            .activate()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let executions = Arc::new(AtomicUsize::new(0));
        let bind = |key| {
            let store = LmdbParticipantStore::open(dir.path(), key).unwrap();
            bus.spawn_sync(EffectOwner {
                support: SagaParticipantSupport::new(store),
                executions: Arc::clone(&executions),
            })
            .channel::<()>("saga", 16)
            .bind_participant_with_id(key)
        };
        let barrier = Barrier::new(2);
        let (first, second) = std::thread::scope(|scope| {
            let first = scope.spawn(|| {
                barrier.wait();
                bind("first")
            });
            let second = scope.spawn(|| {
                barrier.wait();
                bind("second")
            });
            (first.join().unwrap(), second.join().unwrap())
        });
        use SagaBindError::BusSetup;
        use SagaBusSetupError::WorkflowStepAlreadyBound;
        let owner = match (first, second) {
            (Ok(owner), Err(BusSetup(WorkflowStepAlreadyBound { .. })))
            | (Err(BusSetup(WorkflowStepAlreadyBound { .. })), Ok(owner)) => owner,
            (first, second) => panic!(
                "expected exactly one duplicate binding error, got {:?} and {:?}",
                first.err(),
                second.err(),
            ),
        };
        let stale = owner.subscriptions()[0].clone();

        let observed_starts = Arc::new(AtomicUsize::new(0));
        let (terminal_tx, terminal_rx) = std::sync::mpsc::channel();
        let observer = {
            let observed_starts = Arc::clone(&observed_starts);
            bus.subscribe_checked_fn(TOPIC, move |event| {
                match event {
                    SagaChoreographyEvent::SagaStarted { .. } => {
                        observed_starts.fetch_add(1, Ordering::SeqCst);
                    }
                    SagaChoreographyEvent::SagaCompleted { .. } => {
                        terminal_tx.send(()).unwrap();
                    }
                    _ => {}
                }
                true
            })
            .unwrap()
        };
        let start = |id| SagaChoreographyEvent::SagaStarted {
            context: SagaContext::try_new_root(SagaId::new(id), TOPIC, "a").unwrap(),
            payload: vec![],
        };
        bus.publish_strict(start(1)).unwrap();
        terminal_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        assert_eq!(executions.load(Ordering::SeqCst), 1);
        drop(owner);

        let replacement = bind("replacement").unwrap();
        assert!(!bus.unsubscribe(stale));
        bus.publish_strict(start(2)).unwrap();
        terminal_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        assert_eq!(executions.load(Ordering::SeqCst), 2);
        assert_eq!(observed_starts.load(Ordering::SeqCst), 2);
        drop(replacement);
        assert!(bus.unsubscribe(observer));
    }

    #[test]
    fn duplicate_on_second_route_rolls_back_the_first_route() {
        const SECOND_TOPIC: &str = "contract_ownership_second";
        let bus = SagaChoreographyBus::new();
        let occupied = bus
            .subscribe_workflow_step_fn(SECOND_TOPIC, "a", |_| true)
            .unwrap();
        let actor = SyncActorRef::<EffectOwner<InMemoryParticipantStore>>::new_unset();
        let failed = bus
            .bind_sync(&actor)
            .channel::<()>("saga", 16)
            .lazy()
            .bind_participant("a", DependencySpec::OnSagaStart, &[TOPIC, SECOND_TOPIC]);
        assert!(matches!(
            failed,
            Err(SagaBindError::BusSetup(SagaBusSetupError::WorkflowStepAlreadyBound {
                saga_type,
                step_name,
            })) if saga_type.as_ref() == SECOND_TOPIC && step_name.as_ref() == "a"
        ));
        let first = bus
            .subscribe_workflow_step_fn(TOPIC, "a", |_| true)
            .expect("failed binding must release its first route");
        assert!(
            bus.subscribe_workflow_step_fn(SECOND_TOPIC, "a", |_| true)
                .is_err(),
            "failed binding must leave the existing owner in place"
        );
        assert!(bus.unsubscribe(occupied));
        assert!(
            bus.subscribe_workflow_step_fn(SECOND_TOPIC, "a", |_| true)
                .is_ok()
        );
        assert!(bus.unsubscribe(first));
    }
}
