//! Overload refuses new starts before fanout instead of quarantining sagas that
//! are already running.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};

use icanact_core::local_sync::{self, SyncActor};
use icanact_saga_choreography::resolver::{
    TerminalResolverJournalEntry, TerminalResolverJournalError,
};
use icanact_saga_choreography::*;

const T: &str = "backpressure";

define_saga_workflow_contract! {
    struct Linear { saga_type: "backpressure", first_step: a, failure_authority: any, success_criteria: all_of [b],
        overall_timeout_ms: 60_000, stalled_timeout_ms: 60_000,
        steps: { a => { participant: "a", depends_on: on_start }, b => { participant: "b", depends_on: after [a] } } }
}

/// Storage that is slower than the participants, so the resolver falls behind.
struct SlowJournal(InMemoryTerminalResolverJournal);

type Rows = Vec<TerminalResolverJournalEntry>;
type JournalResult<V> = Result<V, TerminalResolverJournalError>;

impl TerminalResolverJournal for SlowJournal {
    fn max_run_start_millis(&self) -> JournalResult<u64> {
        self.0.max_run_start_millis()
    }
    fn append(&self, event: SagaChoreographyEvent) -> JournalResult<u64> {
        if !matches!(event, SagaChoreographyEvent::SagaStarted { .. }) {
            std::thread::sleep(Duration::from_millis(1));
        }
        self.0.append(event)
    }
    fn append_batch(&self, events: &[SagaChoreographyEvent]) -> JournalResult<Vec<u64>> {
        for event in events {
            if !matches!(event, SagaChoreographyEvent::SagaStarted { .. }) {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        self.0.append_batch(events)
    }
    fn read_all(&self) -> JournalResult<Rows> {
        self.0.read_all()
    }
    fn read_saga_for_type_bounded(
        &self,
        saga_type: &str,
        saga_id: SagaId,
        max_entries: usize,
    ) -> JournalResult<Rows> {
        self.0
            .read_saga_for_type_bounded(saga_type, saga_id, max_entries)
    }
    fn visit_unresolved_runs_for_saga_type(
        &self,
        saga_type: &str,
        visitor: &mut dyn FnMut(&TerminalResolverJournalEntry) -> JournalResult<()>,
    ) -> JournalResult<()> {
        self.0
            .visit_unresolved_runs_for_saga_type(saga_type, visitor)
    }
    fn compact_terminal_detail(&self, batch_limit: usize) -> JournalResult<usize> {
        self.0.compact_terminal_detail(batch_limit)
    }
    fn prune_resolved_before(&self, cutoff: u64, batch_limit: usize) -> JournalResult<usize> {
        self.0.prune_resolved_before(cutoff, batch_limit)
    }
}

struct P {
    saga: SagaParticipantSupport<InMemoryParticipantStore>,
    step: &'static str,
    dep: DependencySpec,
    runs: Arc<AtomicUsize>,
}
impl HasSagaParticipantSupport for P {
    type Store = InMemoryParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<InMemoryParticipantStore> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<InMemoryParticipantStore> {
        &mut self.saga
    }
}
impl SagaParticipant for P {
    fn step_name(&self) -> &str {
        self.step
    }
    fn saga_types(&self) -> &[&'static str] {
        &[T]
    }
    fn depends_on(&self) -> DependencySpec {
        self.dep
    }
    fn execute_step(&mut self, _: &SagaContext, _: &[u8]) -> Result<StepOutput, StepError> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        Ok(StepOutput::Completed {
            output: vec![1],
            compensation_data: vec![9],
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
impl SyncActor for P {
    type Contract = local_sync::contract::TellAsk;
    type Tell = bool;
    type Ask = ();
    type Reply = ();
    type Channel = SagaParticipantChannel<()>;
    type PubSub = ();
    type Broadcast = ();
    fn handle_tell(&mut self, _: bool) {}
    fn handle_ask(&mut self, _: ()) {}
    fn handle_channel(&mut self, _: local_sync::ChannelId, m: Self::Channel) {
        if let SagaParticipantChannel::Saga(e) = m {
            SagaIngress::sync_participant(self, e)
                .on_invalid(|e| println!("INVALID {e:?}"))
                .apply();
        }
    }
}
fn ctx(id: u64, step: &str) -> SagaContext {
    SagaContext::try_from_parts(
        SagaId::new(id),
        T,
        step,
        id,
        id,
        id,
        0,
        0,
        [0; 32],
        SagaContext::next_run_start_millis(),
        SagaContext::now_millis(),
    )
    .expect("valid test context")
}

fn spawn(
    bus: &SagaChoreographyBus,
    step: &'static str,
    dep: DependencySpec,
) -> (local_sync::ActorHandle, Arc<AtomicUsize>) {
    let runs = Arc::new(AtomicUsize::new(0));
    let mut saga = SagaParticipantSupport::new(InMemoryParticipantStore::new());
    saga.attach_bus(bus.clone()).expect("attach bus");
    let (actor, handle) = local_sync::spawn(P {
        saga,
        step,
        dep,
        runs: Arc::clone(&runs),
    });
    handle.wait_for_startup();
    let channel = Mutex::new(actor.add_channel("saga", 1 << 16).unwrap());
    bus.subscribe_workflow_step_fn(T, step, move |event| {
        channel
            .lock()
            .unwrap()
            .try_send(SagaParticipantChannel::Saga(event.clone()))
            .is_ok()
    })
    .unwrap();
    (handle, runs)
}

fn start(bus: &SagaChoreographyBus, run: &SagaContext) -> Result<(), SagaBusPublishError> {
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: run.clone(),
        payload: vec![],
    })
    .map(drop)
}

fn assert_completes(bus: &SagaChoreographyBus, run: &SagaContext, deadline: Instant) {
    loop {
        match bus.take_terminal_outcome_for_run(run) {
            Some(SagaTerminalOutcome::Completed { .. }) => return,
            Some(other) => panic!("admitted run {} ended {other:?}", run.saga_id()),
            None => assert!(
                Instant::now() < deadline,
                "run {} did not end",
                run.saga_id()
            ),
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn burst_is_refused_before_fanout_and_every_admitted_saga_completes() {
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<Linear>().unwrap();
    bus.attach_durable_terminal_resolver_for_contract::<Linear, _>(
        "r",
        Arc::new(SlowJournal(InMemoryTerminalResolverJournal::default())),
    )
    .unwrap();
    let a = spawn(&bus, "a", DependencySpec::OnSagaStart);
    let b = spawn(&bus, "b", DependencySpec::After("a"));
    bus.activate_terminal_resolver_recovery_for_contract::<Linear>()
        .unwrap();

    let (mut admitted, mut refused) = (Vec::new(), Vec::new());
    for id in 1..=1_000 {
        let run = ctx(id, "a");
        match start(&bus, &run) {
            Ok(()) => admitted.push(run),
            Err(SagaBusPublishError::AdmissionRejected { reason, .. }) => {
                assert!(
                    reason.starts_with("terminal resolver is overloaded"),
                    "{reason}"
                );
                refused.push(run);
            }
            Err(error) => panic!("run {id}: {error:?}"),
        }
    }
    assert!(!refused.is_empty(), "the burst must exceed the limit");
    let deadline = Instant::now() + Duration::from_secs(50);
    for run in &admitted {
        assert_completes(&bus, run, deadline);
    }
    assert_eq!(a.1.load(Ordering::SeqCst), admitted.len());
    assert_eq!(b.1.load(Ordering::SeqCst), admitted.len());

    // The refusal left nothing behind: the same run is admitted once it drained.
    let retry = &refused[0];
    while start(&bus, retry).is_err() {
        assert!(Instant::now() < deadline, "the backlog never drained");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_completes(&bus, retry, deadline);
    a.0.shutdown();
    b.0.shutdown();
}
