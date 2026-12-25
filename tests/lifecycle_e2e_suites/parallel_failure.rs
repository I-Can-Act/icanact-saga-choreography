//! A step failure waits for forward work that is already running, then undoes
//! every effect in reverse completion order. Uses real actors, so publication
//! races between participants are exercised.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};

use icanact_core::local_sync::{self, SyncActor};
use icanact_saga_choreography::*;

const T: &str = "parallel_failure";

define_saga_workflow_contract! {
    struct Parallel { saga_type: "parallel_failure", first_step: a, failure_authority: any, success_criteria: all_of [a, b],
        overall_timeout_ms: 30_000, stalled_timeout_ms: 30_000,
        steps: { a => { participant: "a", depends_on: on_start }, b => { participant: "b", depends_on: on_start } } }
}
define_saga_workflow_contract! {
    struct Chain { saga_type: "parallel_failure", first_step: a, failure_authority: any, success_criteria: all_of [c],
        overall_timeout_ms: 30_000, stalled_timeout_ms: 30_000,
        steps: { a => { participant: "a", depends_on: on_start }, b => { participant: "b", depends_on: after [a] }, c => { participant: "c", depends_on: after [b] } } }
}

struct P<S: ParticipantStore> {
    saga: SagaParticipantSupport<S>,
    step: &'static str,
    dep: DependencySpec,
    delay: Duration,
    fail: Option<StepError>,
    comp: Arc<AtomicUsize>,
}
impl<S: ParticipantStore + Send + 'static> HasSagaParticipantSupport for P<S> {
    type Store = S;
    fn saga_support(&self) -> &SagaParticipantSupport<S> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<S> {
        &mut self.saga
    }
}
impl<S: ParticipantStore + Send + 'static> SagaParticipant for P<S> {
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
        std::thread::sleep(self.delay);
        match &self.fail {
            Some(e) => Err(e.clone()),
            None => Ok(StepOutput::Completed {
                output: vec![1],
                compensation_data: vec![9],
            }),
        }
    }
    fn compensate_step(
        &mut self,
        _: &SagaContext,
        _: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        self.comp.fetch_add(1, Ordering::SeqCst);
        Ok(CompensationOutput::Completed)
    }
}
impl<S: ParticipantStore + Send + 'static> SyncActor for P<S> {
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
    .unwrap()
}
fn spawn<S: ParticipantStore + Send + 'static>(
    bus: &SagaChoreographyBus,
    step: &'static str,
    dep: DependencySpec,
    delay: u64,
    fail: Option<StepError>,
    store: S,
    cap: usize,
) -> (
    local_sync::ActorHandle,
    Arc<AtomicUsize>,
    local_sync::SyncActorRef<P<S>>,
) {
    let comp = Arc::new(AtomicUsize::new(0));
    let mut saga = SagaParticipantSupport::new(store);
    saga.attach_bus(bus.clone()).unwrap();
    let p = P {
        saga,
        step,
        dep,
        delay: Duration::from_millis(delay),
        fail,
        comp: comp.clone(),
    };
    let (r, h) = local_sync::spawn(p);
    h.wait_for_startup();
    let tx = Mutex::new(r.add_channel("saga", cap).unwrap());
    bus.subscribe_workflow_step_fn(T, step, move |e| {
        tx.lock()
            .unwrap()
            .try_send(SagaParticipantChannel::Saga(e.clone()))
            .is_ok()
    })
    .unwrap();
    (h, comp, r)
}

fn outcome(bus: &SagaChoreographyBus, run: &SagaContext) -> SagaTerminalOutcome {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(outcome) = bus.take_terminal_outcome_for_run(run) {
            return outcome;
        }
        assert!(
            Instant::now() < deadline,
            "run {} did not end",
            run.saga_id()
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn start(bus: &SagaChoreographyBus, id: u64) -> SagaContext {
    let run = ctx(id, "a");
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: run.clone(),
        payload: vec![],
    })
    .unwrap();
    run
}

fn reject() -> Option<StepError> {
    Some(StepError::Terminal {
        reason: "limit".into(),
    })
}

/// The sibling may finish before, during or after the failure is published.
#[test]
fn parallel_step_failure_always_undoes_its_sibling_and_fails_ordinarily() {
    for delay in [0, 1, 20] {
        let runs = if delay == 20 { 10 } else { 200 };
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<Parallel>()
            .unwrap();
        bus.attach_terminal_resolver_for_contract::<Parallel>("r")
            .unwrap();
        let memory = InMemoryParticipantStore::new;
        let a = spawn(
            &bus,
            "a",
            DependencySpec::OnSagaStart,
            delay,
            None,
            memory(),
            256,
        );
        let b = spawn(
            &bus,
            "b",
            DependencySpec::OnSagaStart,
            0,
            reject(),
            memory(),
            256,
        );
        for i in 0..runs {
            let run = start(&bus, 1 + i);
            let end = outcome(&bus, &run);
            assert!(
                matches!(&end, SagaTerminalOutcome::Failed { failure: Some(f), .. } if &*f.step_name == "b"),
                "delay={delay} run={i}: {end:?}"
            );
            assert_eq!(a.1.load(Ordering::SeqCst) as u64, i + 1, "delay={delay}");
        }
        a.0.shutdown();
        b.0.shutdown();
    }
}

/// A slow observer delays one publisher, so a dependent's events are published
/// before its cause is handed to the resolver. Undo order must not change.
#[test]
fn undo_order_follows_the_workflow_when_an_observer_is_slow() {
    for slow in ["none", "a", "b"] {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<Chain>().unwrap();
        bus.attach_terminal_resolver_for_contract::<Chain>("r")
            .unwrap();
        let memory = InMemoryParticipantStore::new;
        let a = spawn(
            &bus,
            "a",
            DependencySpec::OnSagaStart,
            0,
            None,
            memory(),
            256,
        );
        let b = spawn(
            &bus,
            "b",
            DependencySpec::After("a"),
            0,
            None,
            memory(),
            256,
        );
        let c = spawn(
            &bus,
            "c",
            DependencySpec::After("b"),
            0,
            reject(),
            memory(),
            256,
        );
        let undone = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&undone);
        let _sub = bus
            .subscribe_checked_fn(T, move |event| {
                match event {
                    SagaChoreographyEvent::StepCompleted { context, .. }
                        if context.step_name() == slow =>
                    {
                        std::thread::sleep(Duration::from_millis(60));
                    }
                    SagaChoreographyEvent::CompensationRequested {
                        steps_to_compensate,
                        ..
                    } => seen
                        .lock()
                        .unwrap()
                        .push(steps_to_compensate[0].to_string()),
                    _ => {}
                }
                true
            })
            .unwrap();
        let end = outcome(&bus, &start(&bus, 1));
        assert!(
            matches!(end, SagaTerminalOutcome::Failed { .. }),
            "slow={slow}: {end:?}"
        );
        assert_eq!(*undone.lock().unwrap(), ["b", "a"], "slow={slow}");
        for actor in [a.0, b.0, c.0] {
            actor.shutdown();
        }
    }
}
