//! Permanent regression suite for Adversarial QA findings PB-01..PB-08 and v0.2.0 API parity.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use icanact_core::{local_async, local_sync};
use icanact_saga_choreography::contracts::{
    define_saga_workflow_contract, validate_workflow_contract,
};
use icanact_saga_choreography::durability::{
    AcceptedCompensationCompletion, AcceptedCompensationFailure,
    recover_and_publish_participant_startup, recover_participants_startup,
};
use icanact_saga_choreography::resolver::{TERMINAL_RESOLVER_STEP, TerminalResolver};
use icanact_saga_choreography::state::{ParticipantAdmission, SagaStateEntry};
use icanact_saga_choreography::storage::{
    JournalEntry, JournalError, ParticipantEvent, ParticipantTerminalKind, StoreAdmission,
};
use icanact_saga_choreography::{
    AcceptedStepError, AcceptedStepPolicy, AcceptedStepTimeoutOutcome,
    AsyncSagaWorkflowParticipant, CompensationError, CompensationOutput, EffectDispatchError,
    EffectDispatchOutcome, EffectDispatchRequest, HasAsyncSagaWorkflowParticipants,
    HasSagaParticipantSupport, HasSagaWorkflowParticipants, InMemoryParticipantStore,
    InMemoryTerminalResolverJournal, ParticipantStore, SagaBoxFuture, SagaChoreographyBus,
    SagaChoreographyEvent, SagaContext, SagaId, SagaIngress, SagaParticipant,
    SagaParticipantChannel, SagaParticipantSupport, SagaStateExt, SagaTerminalOutcome,
    SagaWorkflowContract, SagaWorkflowParticipant, StepError, StepExecutionId, StepOutput,
    TerminalResolverJournal,
};

fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(pred(), "condition not satisfied within {timeout:?}");
}

// ---------------------------------------------------------------------------
// PB-02: Dead downstream forward step must not block rollback compensation
// ---------------------------------------------------------------------------

define_saga_workflow_contract! {
    struct TwoStepRollbackContract {
        saga_type: "pb02_rollback",
        first_step: step_a,
        failure_authority: any,
        success_criteria: all_of [step_b],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            step_a => { participant: "actor-a", depends_on: on_start },
            step_b => { participant: "actor-b", depends_on: after [step_a] }
        }
    }
}

struct RollbackStepAActor {
    saga: SagaParticipantSupport<InMemoryParticipantStore>,
    compensated: Arc<AtomicUsize>,
}

impl HasSagaParticipantSupport for RollbackStepAActor {
    type Store = InMemoryParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for RollbackStepAActor {
    fn step_name(&self) -> &str {
        "step_a"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["pb02_rollback"]
    }
    fn execute_step(
        &mut self,
        _context: &SagaContext,
        _input: &[u8],
    ) -> Result<StepOutput, StepError> {
        Ok(StepOutput::Completed {
            output: b"a_done".to_vec(),
            compensation_data: b"undo_a".to_vec(),
        })
    }
    fn compensate_step(
        &mut self,
        _context: &SagaContext,
        data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        assert_eq!(data, b"undo_a");
        self.compensated.fetch_add(1, Ordering::SeqCst);
        Ok(CompensationOutput::Completed)
    }
}

impl local_sync::SyncActor for RollbackStepAActor {
    type Contract = local_sync::contract::TellOnly;
    type Tell = ();
    type Ask = ();
    type Reply = ();
    type Channel = SagaParticipantChannel<()>;
    type PubSub = ();
    type Broadcast = ();

    fn handle_tell(&mut self, _msg: Self::Tell) {}

    fn handle_channel(&mut self, _id: local_sync::ChannelId, msg: Self::Channel) {
        if let SagaParticipantChannel::Saga(event) = msg {
            SagaIngress::sync_participant(self, event).apply();
        }
    }
}

#[test]
fn pb02_rollback_compensates_cleanly_when_downstream_forward_step_is_dead() {
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<TwoStepRollbackContract>()
        .unwrap();
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    bus.attach_durable_terminal_resolver_for_contract::<TwoStepRollbackContract, _>(
        "pb02-resolver",
        Arc::clone(&journal),
    )
    .unwrap();

    let compensated = Arc::new(AtomicUsize::new(0));
    let mut actor_a = RollbackStepAActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        compensated: Arc::clone(&compensated),
    };
    actor_a.attach_saga_bus(bus.clone()).unwrap();
    let (ref_a, handle_a) = local_sync::spawn(actor_a);
    let sender_a = MutexSender(std::sync::Mutex::new(
        ref_a.add_channel("saga", 32).unwrap(),
    ));
    let _sub_a = bus
        .subscribe_workflow_step_fn("pb02_rollback", "step_a", move |ev| sender_a.send(ev))
        .unwrap();

    let step_b_alive = Arc::new(AtomicBool::new(true));
    let step_b_alive_sub = Arc::clone(&step_b_alive);
    let bus_for_b = bus.clone();
    let _sub_b = bus
        .subscribe_workflow_step_fn("pb02_rollback", "step_b", move |ev| {
            if !step_b_alive_sub.load(Ordering::SeqCst) {
                return false;
            }
            if let SagaChoreographyEvent::StepCompleted { context, .. } = ev
                && context.step_name() == "step_a"
            {
                // step_b emits StepFailed(requires_compensation=true) and dies immediately.
                step_b_alive_sub.store(false, Ordering::SeqCst);
                let fail = SagaChoreographyEvent::StepFailed {
                    context: context.try_next_step("step_b").unwrap(),
                    participant_id: "actor-b".into(),
                    error_code: None,
                    error: "step_b crashed during execution".into(),
                    requires_compensation: true,
                };
                let bus_clone = bus_for_b.clone();
                std::thread::spawn(move || {
                    bus_clone.publish_strict(fail).unwrap();
                });
            }
            true
        })
        .unwrap();

    bus.activate_terminal_resolver_recovery_for_contract::<TwoStepRollbackContract>()
        .unwrap();

    let root = SagaContext::try_new_root(SagaId::new(202), "pb02_rollback", "step_a").unwrap();
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: root.clone(),
        payload: b"order".to_vec(),
    })
    .unwrap();

    wait_until(Duration::from_secs(5), || {
        bus.take_terminal_outcome_for_run(&root)
            .is_some_and(|outcome| matches!(outcome, SagaTerminalOutcome::Failed { .. }))
    });
    assert_eq!(
        compensated.load(Ordering::SeqCst),
        1,
        "step_a must compensate even though step_b died before StepFailed/CompensationRequested fanout"
    );
    handle_a.shutdown();
}

struct MutexSender(std::sync::Mutex<local_sync::ChannelSender<SagaParticipantChannel<()>>>);
impl MutexSender {
    fn send(&self, ev: &SagaChoreographyEvent) -> bool {
        self.0
            .lock()
            .unwrap()
            .try_send(SagaParticipantChannel::Saga(ev.clone()))
            .is_ok()
    }
}

// ---------------------------------------------------------------------------
// PB-03: Multi-workflow actor sharing SagaId + Shared-LMDB v4 isolation
// ---------------------------------------------------------------------------

struct MultiWfActor {
    saga: SagaParticipantSupport<Arc<InMemoryParticipantStore>>,
    alpha_runs: usize,
    beta_runs: usize,
}

impl HasSagaParticipantSupport for MultiWfActor {
    type Store = Arc<InMemoryParticipantStore>;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

struct AlphaWf;
struct BetaWf;

static ALPHA_WF: AlphaWf = AlphaWf;
static BETA_WF: BetaWf = BetaWf;
static MULTI_WFS: [&'static dyn SagaWorkflowParticipant<MultiWfActor>; 2] = [&ALPHA_WF, &BETA_WF];

impl HasSagaWorkflowParticipants for MultiWfActor {
    fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
        &MULTI_WFS
    }
}

impl SagaWorkflowParticipant<MultiWfActor> for AlphaWf {
    fn step_name(&self) -> &'static str {
        "shared_step"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["alpha_wf"]
    }
    fn execute_step(
        &self,
        actor: &mut MultiWfActor,
        _ctx: &SagaContext,
        _input: &[u8],
    ) -> Result<StepOutput, StepError> {
        actor.alpha_runs += 1;
        Ok(StepOutput::Completed {
            output: b"alpha".to_vec(),
            compensation_data: b"undo_alpha".to_vec(),
        })
    }
    fn compensate_step(
        &self,
        _actor: &mut MultiWfActor,
        _ctx: &SagaContext,
        _data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        Ok(CompensationOutput::Completed)
    }
}

impl SagaWorkflowParticipant<MultiWfActor> for BetaWf {
    fn step_name(&self) -> &'static str {
        "shared_step"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["beta_wf"]
    }
    fn execute_step(
        &self,
        actor: &mut MultiWfActor,
        _ctx: &SagaContext,
        _input: &[u8],
    ) -> Result<StepOutput, StepError> {
        actor.beta_runs += 1;
        Ok(StepOutput::Completed {
            output: b"beta".to_vec(),
            compensation_data: b"undo_beta".to_vec(),
        })
    }
    fn compensate_step(
        &self,
        _actor: &mut MultiWfActor,
        _ctx: &SagaContext,
        _data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        Ok(CompensationOutput::Completed)
    }
}

#[test]
fn pb03_multi_workflow_actor_isolates_concurrent_same_saga_id_runs() {
    let store = Arc::new(InMemoryParticipantStore::new());
    let mut actor = MultiWfActor {
        saga: SagaParticipantSupport::new(Arc::clone(&store)),
        alpha_runs: 0,
        beta_runs: 0,
    };
    actor.attach_saga_bus(SagaChoreographyBus::new()).unwrap();

    let shared_id = SagaId::new(42);
    // Start beta_wf with a LOWER run token after alpha_wf is already active with a HIGHER token!
    let alpha_ctx = SagaContext::try_from_parts(
        shared_id,
        "alpha_wf",
        "shared_step",
        shared_id.get(),
        1,
        1,
        0,
        0,
        [0; 32],
        2_000,
        SagaContext::now_millis(),
    )
    .unwrap();
    let beta_ctx = SagaContext::try_from_parts(
        shared_id,
        "beta_wf",
        "shared_step",
        shared_id.get(),
        2,
        2,
        0,
        0,
        [0; 32],
        1_000,
        SagaContext::now_millis(),
    )
    .unwrap();

    SagaIngress::sync_workflow(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: alpha_ctx.clone(),
            payload: b"a".to_vec(),
        },
    )
    .apply();
    SagaIngress::sync_workflow(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: beta_ctx.clone(),
            payload: b"b".to_vec(),
        },
    )
    .apply();

    assert_eq!(actor.alpha_runs, 1);
    assert_eq!(actor.beta_runs, 1);
    assert!(matches!(
        actor.saga.saga_state_for_type("alpha_wf", shared_id),
        Some(SagaStateEntry::Completed(_))
    ));
    assert!(matches!(
        actor.saga.saga_state_for_type("beta_wf", shared_id),
        Some(SagaStateEntry::Completed(_))
    ));
}

#[cfg(feature = "lmdb")]
#[test]
fn pb03_shared_lmdb_v4_reuses_open_env_and_isolates_multi_workflow_resolvers() {
    use icanact_saga_choreography::{
        LmdbOpenOptions, LmdbParticipantStore, LmdbTerminalResolverJournal,
    };

    define_saga_workflow_contract! {
        struct SharedAlphaContract {
            saga_type: "alpha_lmdb",
            first_step: step_one,
            failure_authority: any,
            success_criteria: all_of [step_one],
            overall_timeout_ms: 10_000,
            stalled_timeout_ms: 5_000,
            steps: {
                step_one => { participant: "p1", depends_on: on_start }
            }
        }
    }
    define_saga_workflow_contract! {
        struct SharedBetaContract {
            saga_type: "beta_lmdb",
            first_step: step_one,
            failure_authority: any,
            success_criteria: all_of [step_one],
            overall_timeout_ms: 10_000,
            stalled_timeout_ms: 5_000,
            steps: {
                step_one => { participant: "p1", depends_on: on_start }
            }
        }
    }

    let dir = tempfile::tempdir().unwrap();
    // Open first handle with custom 32 MiB map size, then join via default `open` without BadOpenOptions!
    let p_store = LmdbParticipantStore::open_with_options(
        dir.path(),
        "shared-actor",
        LmdbOpenOptions::new(32 * 1024 * 1024),
    )
    .unwrap();
    let r_alpha = Arc::new(LmdbTerminalResolverJournal::open(dir.path(), "alpha_lmdb").unwrap());
    let r_beta = Arc::new(LmdbTerminalResolverJournal::open(dir.path(), "beta_lmdb").unwrap());

    // Conflicting explicit map size must fail cleanly.
    assert!(
        LmdbParticipantStore::open_with_options(
            dir.path(),
            "other",
            LmdbOpenOptions::new(64 * 1024 * 1024),
        )
        .is_err()
    );

    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<SharedAlphaContract>()
        .unwrap();
    bus.register_workflow_contract_provider::<SharedBetaContract>()
        .unwrap();
    bus.subscribe_workflow_step_fn("alpha_lmdb", "step_one", |_| true)
        .unwrap();
    bus.subscribe_workflow_step_fn("beta_lmdb", "step_one", |_| true)
        .unwrap();
    bus.attach_durable_terminal_resolver_for_contract::<SharedAlphaContract, _>(
        "res-alpha",
        Arc::clone(&r_alpha),
    )
    .unwrap();
    bus.attach_durable_terminal_resolver_for_contract::<SharedBetaContract, _>(
        "res-beta",
        Arc::clone(&r_beta),
    )
    .unwrap();
    bus.activate_terminal_resolver_recovery_for_contract::<SharedAlphaContract>()
        .unwrap();
    bus.activate_terminal_resolver_recovery_for_contract::<SharedBetaContract>()
        .unwrap();

    let id = SagaId::new(777);
    let a_ctx = SagaContext::try_new_root(id, "alpha_lmdb", "step_one").unwrap();
    let b_ctx = SagaContext::try_new_root(id, "beta_lmdb", "step_one").unwrap();
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: a_ctx,
        payload: vec![],
    })
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: b_ctx,
        payload: vec![],
    })
    .unwrap();

    assert_eq!(r_alpha.read_all().unwrap().len(), 1);
    assert_eq!(r_beta.read_all().unwrap().len(), 1);
    drop(p_store);
}

// ---------------------------------------------------------------------------
// PB-04: Contract violation on durable resolver must leave zero orphaned runs
// ---------------------------------------------------------------------------

#[test]
fn pb04_durable_contract_violation_leaves_zero_orphaned_unresolved_runs() {
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<TwoStepRollbackContract>()
        .unwrap();
    bus.subscribe_workflow_step_fn("pb02_rollback", "step_a", |_| true)
        .unwrap();
    // Deliberately omit step_b binding!
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    bus.attach_durable_terminal_resolver_for_contract::<TwoStepRollbackContract, _>(
        "pb04-res",
        Arc::clone(&journal),
    )
    .unwrap();
    bus.activate_terminal_resolver_recovery_for_contract::<TwoStepRollbackContract>()
        .unwrap();

    let bad_start = SagaContext::try_new_root(SagaId::new(404), "pb02_rollback", "step_a").unwrap();
    assert!(
        bus.publish_strict(SagaChoreographyEvent::SagaStarted {
            context: bad_start,
            payload: vec![],
        })
        .is_err()
    );
    let mut unresolved = 0usize;
    journal
        .visit_unresolved_runs_for_saga_type("pb02_rollback", &mut |_| {
            unresolved += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(unresolved, 0);
    assert!(journal.read_all().unwrap().is_empty());
}

// ---------------------------------------------------------------------------
// PB-05 (Probes 6, 7a, 7b, 8 + Panic Quarantine)
// ---------------------------------------------------------------------------

struct Probe5Participant {
    saga: SagaParticipantSupport<Arc<FaultyProofStore>>,
    completed_hook_calls: usize,
    quarantined_hook_calls: usize,
    mode: ProbeMode,
}

#[derive(Clone, Copy)]
enum ProbeMode {
    AcceptQuarantineTimeout,
    CompletedWithEffect,
    PanicInExecute,
}

struct FaultyProofStore {
    inner: InMemoryParticipantStore,
    fail_forward_proof: AtomicBool,
}

impl FaultyProofStore {
    fn new() -> Self {
        Self {
            inner: InMemoryParticipantStore::new(),
            fail_forward_proof: AtomicBool::new(false),
        }
    }
}

impl ParticipantStore for FaultyProofStore {
    fn max_run_start_millis(&self) -> Result<u64, JournalError> {
        self.inner.max_run_start_millis()
    }
    fn append_for_run(
        &self,
        context: &SagaContext,
        event: ParticipantEvent,
    ) -> Result<u64, JournalError> {
        if self.fail_forward_proof.load(Ordering::SeqCst)
            && matches!(
                event,
                ParticipantEvent::ParticipantForwardOutcomeRecorded { .. }
            )
        {
            return Err(JournalError::Storage("injected tag-15 failure".into()));
        }
        self.inner.append_for_run(context, event)
    }
    fn append_batch_for_run(
        &self,
        context: &SagaContext,
        events: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, JournalError> {
        self.inner.append_batch_for_run(context, events)
    }
    fn append_batch_for_run_if_unchanged(
        &self,
        context: &SagaContext,
        expected_last_seq: Option<u64>,
        events: Vec<ParticipantEvent>,
    ) -> Result<Option<Vec<u64>>, JournalError> {
        if self.fail_forward_proof.load(Ordering::SeqCst)
            && events.iter().any(|event| {
                matches!(
                    event,
                    ParticipantEvent::ParticipantForwardOutcomeRecorded { .. }
                )
            })
        {
            return Err(JournalError::Storage("injected tag-15 failure".into()));
        }
        self.inner
            .append_batch_for_run_if_unchanged(context, expected_last_seq, events)
    }
    fn is_processed_for_run(&self, context: &SagaContext, key: &str) -> Result<bool, JournalError> {
        self.inner.is_processed_for_run(context, key)
    }
    fn read_for_saga_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Result<Vec<JournalEntry>, JournalError> {
        self.inner.read_for_saga_type(saga_type, saga_id)
    }
    fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
        self.inner.list_sagas()
    }
    fn prune_for_saga_type(&self, saga_type: &str, saga_id: SagaId) -> Result<(), JournalError> {
        self.inner.prune_for_saga_type(saga_type, saga_id)
    }
    fn check_and_mark_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<bool, JournalError> {
        self.inner.check_and_mark_for_run(context, key)
    }
    fn remove_processed_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<(), JournalError> {
        self.inner.remove_processed_for_run(context, key)
    }
    fn admit_and_record_intent(
        &self,
        context: &SagaContext,
        dedupe_key: &str,
        triggering_event: &str,
    ) -> Result<StoreAdmission, JournalError> {
        self.inner
            .admit_and_record_intent(context, dedupe_key, triggering_event)
    }
    fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
        self.inner.unresolved_saga_ids()
    }
    fn compact_terminal_detail(&self, batch_limit: usize) -> Result<usize, JournalError> {
        self.inner.compact_terminal_detail(batch_limit)
    }
    fn prune_resolved_before(
        &self,
        cutoff_millis: u64,
        batch_limit: usize,
    ) -> Result<usize, JournalError> {
        self.inner.prune_resolved_before(cutoff_millis, batch_limit)
    }
}

impl HasSagaParticipantSupport for Probe5Participant {
    type Store = Arc<FaultyProofStore>;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for Probe5Participant {
    fn step_name(&self) -> &str {
        "probe_step"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["probe_wf"]
    }
    fn execute_step(
        &mut self,
        _context: &SagaContext,
        _input: &[u8],
    ) -> Result<StepOutput, StepError> {
        match self.mode {
            ProbeMode::AcceptQuarantineTimeout => Ok(StepOutput::Accepted {
                execution_id: StepExecutionId::new("exec-q"),
                policy: AcceptedStepPolicy::try_new(
                    Duration::from_millis(10),
                    Duration::from_millis(20),
                    AcceptedStepTimeoutOutcome::QuarantineSaga,
                )
                .expect("valid policy"),
                compensation_data: b"undo_q".to_vec(),
            }),
            ProbeMode::CompletedWithEffect => Ok(StepOutput::CompletedWithEffect {
                output: b"effect_out".to_vec(),
                compensation_data: b"undo_effect".to_vec(),
                effect: "wire_transfer".into(),
            }),
            ProbeMode::PanicInExecute => panic!("boom inside execute_step"),
        }
    }
    fn dispatch_effect(
        &mut self,
        _request: &EffectDispatchRequest<'_>,
    ) -> Result<EffectDispatchOutcome, EffectDispatchError> {
        Ok(EffectDispatchOutcome::Durable {
            receipt: "rcpt-9001".into(),
        })
    }
    fn compensate_step(
        &mut self,
        _context: &SagaContext,
        _data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        Ok(CompensationOutput::Completed)
    }
    fn on_saga_completed(&mut self, _context: &SagaContext) {
        self.completed_hook_calls += 1;
    }
    fn on_quarantined(&mut self, _context: &SagaContext, _reason: &str) {
        self.quarantined_hook_calls += 1;
    }
}

#[test]
fn pb05_quarantined_participant_blocks_inflight_completed_and_replays_unpublished_quarantine() {
    let store = Arc::new(FaultyProofStore::new());
    let mut actor = Probe5Participant {
        saga: SagaParticipantSupport::new(Arc::clone(&store)),
        completed_hook_calls: 0,
        quarantined_hook_calls: 0,
        mode: ProbeMode::AcceptQuarantineTimeout,
    };

    let root = SagaContext::try_new_root(SagaId::new(507), "probe_wf", "probe_step").unwrap();
    SagaIngress::sync_participant(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: root.clone(),
            payload: b"in".to_vec(),
        },
    )
    .detached()
    .apply();

    let future_now = SagaContext::now_millis() + 1_000;
    let timed_out = actor.poll_accepted_step_timeouts(future_now);
    assert!(matches!(
        timed_out.as_slice(),
        [SagaChoreographyEvent::SagaQuarantined { .. }]
    ));

    // Probe 7a: Simulate crash BEFORE publishing `timed_out` — startup recovery must replay it once!
    let recovery_bus = SagaChoreographyBus::new();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_sink = Arc::clone(&seen);
    let _sub = recovery_bus
        .subscribe_checked_fn("probe_wf", move |ev| {
            seen_sink.lock().unwrap().push(ev.clone());
            true
        })
        .unwrap();
    let mut recovery_support = SagaParticipantSupport::new(Arc::clone(&store));
    recovery_support.attach_bus(recovery_bus).unwrap();
    let recovered_first = recover_and_publish_participant_startup(
        &mut recovery_support,
        &[("probe_step", "probe_wf")],
    )
    .unwrap();
    assert_eq!(recovered_first, 1);
    assert!(matches!(
        seen.lock().unwrap().as_slice(),
        [SagaChoreographyEvent::SagaQuarantined { .. }]
    ));
    let recovered_second = recover_and_publish_participant_startup(
        &mut recovery_support,
        &[("probe_step", "probe_wf")],
    )
    .unwrap();
    assert_eq!(recovered_second, 0);

    // Probe 7b: An in-flight SagaCompleted must NEVER fire on_saga_completed on the quarantined actor!
    SagaIngress::sync_participant(
        &mut actor,
        SagaChoreographyEvent::SagaCompleted {
            context: SagaContext::try_from_parts(
                root.saga_id(),
                root.saga_type(),
                TERMINAL_RESOLVER_STEP,
                root.correlation_id(),
                root.causation_id(),
                root.trace_id(),
                root.step_index(),
                root.attempt(),
                root.initiator_peer_id(),
                root.saga_started_at_millis(),
                root.event_timestamp_millis(),
            )
            .unwrap(),
        },
    )
    .detached()
    .apply();
    assert_eq!(actor.completed_hook_calls, 0);
}

#[test]
fn pb05_crash_after_expired_no_undo_accepted_step_replays_step_failed_idempotently() {
    let store = Arc::new(InMemoryParticipantStore::new());
    let root = SagaContext::try_new_root(SagaId::new(506), "probe_wf", "probe_step").unwrap();
    let past = 100u64;
    store
        .append_batch_for_run(
            &root,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: "probe_wf".into(),
                    saga_started_at_millis: root.saga_started_at_millis(),
                    recorded_at_millis: past,
                },
                ParticipantEvent::AcceptedStepRecorded {
                    context: root.clone(),
                    participant_id: "probe_step".into(),
                    execution_id: StepExecutionId::new("exec-506"),
                    idle_timeout_millis: 10,
                    hard_timeout_millis: 20,
                    timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                        requires_compensation: false,
                    },
                    saga_input: b"in".to_vec(),
                    compensation_data: Vec::new(),
                    accepted_at_millis: past,
                    deadline_at_millis: past + 10,
                    hard_deadline_at_millis: past + 20,
                },
            ],
        )
        .unwrap();

    // Boot #1 collects StepFailed(false), persisting StepExecutionFailed(false), then crashes before bus publish!
    let mut boot1 = SagaParticipantSupport::new(Arc::clone(&store));
    let events_boot1 =
        recover_participants_startup(&mut boot1, &[("probe_step", "probe_wf")]).unwrap();
    assert!(matches!(
        events_boot1.as_slice(),
        [SagaChoreographyEvent::StepFailed {
            requires_compensation: false,
            ..
        }]
    ));
    assert!(!boot1.has_accepted_workflow_step_for_type("probe_wf", root.saga_id()));
    let rows_after_boot1 = store
        .read_for_saga_type("probe_wf", root.saga_id())
        .unwrap()
        .len();

    // Boot #2 must idempotently re-emit StepFailed(false) without appending duplicate rows!
    let mut boot2 = SagaParticipantSupport::new(Arc::clone(&store));
    let events_boot2 =
        recover_participants_startup(&mut boot2, &[("probe_step", "probe_wf")]).unwrap();
    assert!(matches!(
        events_boot2.as_slice(),
        [SagaChoreographyEvent::StepFailed {
            requires_compensation: false,
            ..
        }]
    ));
    assert_eq!(
        store
            .read_for_saga_type("probe_wf", root.saga_id())
            .unwrap()
            .len(),
        rows_after_boot1
    );
}

#[test]
fn pb05_completed_with_effect_proof_failure_preserves_receipt_in_tag_17_evidence() {
    let store = Arc::new(FaultyProofStore::new());
    store.fail_forward_proof.store(true, Ordering::SeqCst);
    let mut actor = Probe5Participant {
        saga: SagaParticipantSupport::new(Arc::clone(&store)),
        completed_hook_calls: 0,
        quarantined_hook_calls: 0,
        mode: ProbeMode::CompletedWithEffect,
    };

    let root = SagaContext::try_new_root(SagaId::new(508), "probe_wf", "probe_step").unwrap();
    let mut emitted = Vec::new();
    SagaIngress::sync_participant(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: root.clone(),
            payload: b"in".to_vec(),
        },
    )
    .detached()
    .on_emitted(|_, ev| emitted.push(ev.clone()))
    .apply();

    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. }))
    );
    assert!(
        !emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::StepCompleted { .. }))
    );
    let evidence = actor.participant_run_evidence_strict(&root).unwrap();
    assert!(evidence.needs_reconciliation);
    assert!(evidence.quarantined);
    assert_eq!(
        evidence.reconciliation_effect.as_deref(),
        Some("wire_transfer")
    );
    assert_eq!(
        evidence.reconciliation_receipt.as_deref(),
        Some("rcpt-9001")
    );
}

#[test]
fn pb05_managed_ingress_panic_durably_quarantines_and_reunwinds() {
    let store = Arc::new(FaultyProofStore::new());
    let mut actor = Probe5Participant {
        saga: SagaParticipantSupport::new(Arc::clone(&store)),
        completed_hook_calls: 0,
        quarantined_hook_calls: 0,
        mode: ProbeMode::PanicInExecute,
    };

    let root = SagaContext::try_new_root(SagaId::new(509), "probe_wf", "probe_step").unwrap();
    let mut emitted = Vec::new();
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        SagaIngress::sync_participant(
            &mut actor,
            SagaChoreographyEvent::SagaStarted {
                context: root.clone(),
                payload: b"in".to_vec(),
            },
        )
        .detached()
        .on_emitted(|_, ev| emitted.push(ev.clone()))
        .apply();
    }));
    assert!(
        caught.is_err(),
        "panic must re-unwind after durable quarantine"
    );
    assert!(matches!(
        actor.saga.saga_state_for_type("probe_wf", root.saga_id()),
        Some(SagaStateEntry::Quarantined(_))
    ));
    let evidence = actor.participant_run_evidence_strict(&root).unwrap();
    assert!(evidence.quarantined);
}

// ---------------------------------------------------------------------------
// PB-06 (Probe 5): Restored parallel failure settles idle unstarted siblings
// ---------------------------------------------------------------------------

define_saga_workflow_contract! {
    struct ParallelBranchContract {
        saga_type: "pb06_parallel",
        first_step: branch_a,
        failure_authority: any,
        success_criteria: all_of [join_step],
        overall_timeout_ms: 60_000,
        stalled_timeout_ms: 60_000,
        steps: {
            branch_a => { participant: "p-a", depends_on: on_start },
            branch_b => { participant: "p-b", depends_on: on_start },
            join_step => { participant: "p-join", depends_on: all_of [branch_a, branch_b] }
        }
    }
}

#[test]
fn pb06_crash_recovered_parallel_failure_emits_saga_failed_at_activation_without_timeout_stall() {
    let journal = Arc::new(InMemoryTerminalResolverJournal::default());
    let root = SagaContext::try_new_root(SagaId::new(605), "pb06_parallel", "branch_a").unwrap();
    journal
        .append(SagaChoreographyEvent::SagaStarted {
            context: root.clone(),
            payload: vec![],
        })
        .unwrap();
    journal
        .append(SagaChoreographyEvent::StepFailed {
            context: root.try_next_step("branch_a").unwrap(),
            participant_id: "p-a".into(),
            error_code: None,
            error: "fast rejection before branch_b started".into(),
            requires_compensation: false,
        })
        .unwrap();

    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<ParallelBranchContract>()
        .unwrap();
    for step in ["branch_a", "branch_b", "join_step"] {
        bus.subscribe_workflow_step_fn("pb06_parallel", step, |_| true)
            .unwrap();
    }
    bus.attach_durable_terminal_resolver_for_contract::<ParallelBranchContract, _>(
        "pb06-res",
        Arc::clone(&journal),
    )
    .unwrap();
    bus.activate_terminal_resolver_recovery_for_contract::<ParallelBranchContract>()
        .unwrap();

    // Must settle IMMEDIATELY without waiting for the 60s stalled/overall timeout!
    wait_until(Duration::from_secs(2), || {
        bus.take_terminal_outcome_for_run(&root)
            .is_some_and(|outcome| matches!(outcome, SagaTerminalOutcome::Failed { .. }))
    });
}

// ---------------------------------------------------------------------------
// API-02: AsyncSagaWorkflowParticipant strict binding + managed ingress E2E
// ---------------------------------------------------------------------------

define_saga_workflow_contract! {
    struct AsyncWfOneContract {
        saga_type: "async_wf_one",
        first_step: async_gate,
        failure_authority: any,
        success_criteria: all_of [async_gate],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            async_gate => { participant: "async-multi", depends_on: on_start }
        }
    }
}

define_saga_workflow_contract! {
    struct AsyncWfTwoContract {
        saga_type: "async_wf_two",
        first_step: async_gate,
        failure_authority: any,
        success_criteria: all_of [async_gate],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            async_gate => { participant: "async-multi", depends_on: on_start }
        }
    }
}

struct AsyncMultiActor {
    saga: SagaParticipantSupport<InMemoryParticipantStore>,
    ran_one: Arc<AtomicUsize>,
    ran_two: Arc<AtomicUsize>,
}

impl HasSagaParticipantSupport for AsyncMultiActor {
    type Store = InMemoryParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

struct AsyncFlowOne;
struct AsyncFlowTwo;
static ASYNC_FLOW_ONE: AsyncFlowOne = AsyncFlowOne;
static ASYNC_FLOW_TWO: AsyncFlowTwo = AsyncFlowTwo;
static ASYNC_FLOWS: [&'static dyn AsyncSagaWorkflowParticipant<AsyncMultiActor>; 2] =
    [&ASYNC_FLOW_ONE, &ASYNC_FLOW_TWO];

impl HasAsyncSagaWorkflowParticipants for AsyncMultiActor {
    fn async_saga_workflows() -> &'static [&'static dyn AsyncSagaWorkflowParticipant<Self>] {
        &ASYNC_FLOWS
    }
}

impl AsyncSagaWorkflowParticipant<AsyncMultiActor> for AsyncFlowOne {
    fn step_name(&self) -> &'static str {
        "async_gate"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["async_wf_one"]
    }
    fn execute_step<'a>(
        &'a self,
        actor: &'a mut AsyncMultiActor,
        _context: &'a SagaContext,
        _input: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<StepOutput, StepError>> {
        Box::pin(async move {
            actor.ran_one.fetch_add(1, Ordering::SeqCst);
            Ok(StepOutput::Completed {
                output: b"one".to_vec(),
                compensation_data: Vec::new(),
            })
        })
    }
    fn compensate_step<'a>(
        &'a self,
        _actor: &'a mut AsyncMultiActor,
        _context: &'a SagaContext,
        _data: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>> {
        Box::pin(async { Ok(CompensationOutput::Completed) })
    }
}

impl AsyncSagaWorkflowParticipant<AsyncMultiActor> for AsyncFlowTwo {
    fn step_name(&self) -> &'static str {
        "async_gate"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["async_wf_two"]
    }
    fn execute_step<'a>(
        &'a self,
        actor: &'a mut AsyncMultiActor,
        _context: &'a SagaContext,
        _input: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<StepOutput, StepError>> {
        Box::pin(async move {
            actor.ran_two.fetch_add(1, Ordering::SeqCst);
            Ok(StepOutput::Completed {
                output: b"two".to_vec(),
                compensation_data: Vec::new(),
            })
        })
    }
    fn compensate_step<'a>(
        &'a self,
        _actor: &'a mut AsyncMultiActor,
        _context: &'a SagaContext,
        _data: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>> {
        Box::pin(async { Ok(CompensationOutput::Completed) })
    }
}

impl local_async::AsyncActor for AsyncMultiActor {
    type Contract = local_async::contract::TellOnly;
    type Tell = ();
    type Ask = ();
    type Reply = ();
    type Channel = SagaParticipantChannel<()>;
    type PubSub = ();
    type Broadcast = ();

    fn supports_channels() -> bool {
        true
    }

    async fn handle_tell(&mut self, _msg: Self::Tell, _ctx: &mut local_async::AsyncContext) {}

    async fn handle_channel(&mut self, _id: local_async::ChannelId, msg: Self::Channel) {
        if let SagaParticipantChannel::Saga(event) = msg {
            SagaIngress::async_workflow(self, event).apply().await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn api02_async_workflow_participant_strict_binding_and_managed_ingress_e2e() {
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<AsyncWfOneContract>()
        .unwrap();
    bus.register_workflow_contract_provider::<AsyncWfTwoContract>()
        .unwrap();
    bus.attach_terminal_resolver_for_contract::<AsyncWfOneContract>("r1")
        .unwrap();
    bus.attach_terminal_resolver_for_contract::<AsyncWfTwoContract>("r2")
        .unwrap();

    let ran_one = Arc::new(AtomicUsize::new(0));
    let ran_two = Arc::new(AtomicUsize::new(0));
    let actor = AsyncMultiActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        ran_one: Arc::clone(&ran_one),
        ran_two: Arc::clone(&ran_two),
    };
    let bound = bus
        .spawn_async(actor)
        .channel::<()>("saga", 16)
        .bind_workflow()
        .await
        .unwrap();
    let ((_actor_ref, handle), subs) = bound.into_parts();

    // Both workflows use SagaId(88) simultaneously on the same async actor!
    let c1 = SagaContext::try_new_root(SagaId::new(88), "async_wf_one", "async_gate").unwrap();
    let c2 = SagaContext::try_new_root(SagaId::new(88), "async_wf_two", "async_gate").unwrap();
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: c1.clone(),
        payload: vec![],
    })
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: c2.clone(),
        payload: vec![],
    })
    .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let (mut d1, mut d2) = (false, false);
    while tokio::time::Instant::now() < deadline && !(d1 && d2) {
        if let Some(out) = bus.take_terminal_outcome_for_run(&c1) {
            assert!(matches!(out, SagaTerminalOutcome::Completed { .. }));
            d1 = true;
        }
        if let Some(out) = bus.take_terminal_outcome_for_run(&c2) {
            assert!(matches!(out, SagaTerminalOutcome::Completed { .. }));
            d2 = true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(d1 && d2);
    assert_eq!(ran_one.load(Ordering::SeqCst), 1);
    assert_eq!(ran_two.load(Ordering::SeqCst), 1);

    for sub in subs {
        bus.unsubscribe(sub);
    }
    handle.shutdown().await;
}

#[test]
fn api03_typed_errors_implement_std_error_and_reject_sub_millisecond_policies() {
    let err = AcceptedStepPolicy::try_new(
        Duration::from_micros(500),
        Duration::from_secs(1),
        AcceptedStepTimeoutOutcome::QuarantineSaga,
    )
    .unwrap_err();
    let std_err: &dyn std::error::Error = &err;
    assert!(!std_err.to_string().is_empty());

    let step_err = AcceptedStepError::InvalidPolicy {
        execution_id: StepExecutionId::new("e1"),
        source: err,
    };
    let std_step_err: &dyn std::error::Error = &step_err;
    assert!(std_step_err.source().is_some());
}

// ---------------------------------------------------------------------------
// Fixes 7–11: Durability & protocol regressions
// ---------------------------------------------------------------------------

fn sample_failure(step: &str) -> icanact_saga_choreography::SagaFailureDetails {
    icanact_saga_choreography::SagaFailureDetails::new(step, "p-other", None, "rollback", 1)
}

#[test]
fn fix07_post_tombstone_orphan_implicit_start_fails_closed_as_legacy() {
    let store = Arc::new(InMemoryParticipantStore::new());
    let ctx = SagaContext::try_new_root(SagaId::new(7001), "probe_wf", "probe_step").unwrap();
    store
        .append_batch_for_run(
            &ctx,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: ctx.saga_type().into(),
                    saga_started_at_millis: ctx.saga_started_at_millis(),
                    recorded_at_millis: ctx.saga_started_at_millis(),
                },
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: ctx.saga_type().into(),
                    saga_started_at_millis: ctx.saga_started_at_millis(),
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: ctx.saga_started_at_millis() + 1,
                },
                ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: ctx.saga_started_at_millis() + 2,
                },
            ],
        )
        .unwrap();

    let actor = Probe5Participant {
        saga: SagaParticipantSupport::new({
            let f = Arc::new(FaultyProofStore::new());
            // Copy into FaultyProofStore via inner append_batch_for_run
            f.inner
                .append_batch_for_run(
                    &ctx,
                    store
                        .read_for_saga_type("probe_wf", ctx.saga_id())
                        .unwrap()
                        .into_iter()
                        .map(|e| e.event)
                        .collect(),
                )
                .unwrap();
            f
        }),
        completed_hook_calls: 0,
        quarantined_hook_calls: 0,
        mode: ProbeMode::CompletedWithEffect,
    };
    let next_ctx = SagaContext::try_new_root(ctx.saga_id(), "probe_wf", "probe_step").unwrap();
    assert_eq!(
        actor.inspect_participant_event_strict(&next_ctx).unwrap(),
        ParticipantAdmission::LegacyHistory
    );
}

struct AcceptUndoActor {
    saga: SagaParticipantSupport<InMemoryParticipantStore>,
    compensate_calls: usize,
}

impl HasSagaParticipantSupport for AcceptUndoActor {
    type Store = InMemoryParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for AcceptUndoActor {
    fn step_name(&self) -> &str {
        "probe_step"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["probe_wf"]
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
        Ok(CompensationOutput::Accepted {
            execution_id: StepExecutionId::new("undo-exec-1"),
            policy: AcceptedStepPolicy::try_new(
                Duration::from_secs(30),
                Duration::from_secs(60),
                AcceptedStepTimeoutOutcome::QuarantineSaga,
            )
            .expect("valid policy"),
        })
    }
}

#[test]
fn fix08_accepted_compensation_mutations_return_already_terminal_after_durable_terminal() {
    let store = InMemoryParticipantStore::new();
    let mut actor = AcceptUndoActor {
        saga: SagaParticipantSupport::new(store),
        compensate_calls: 0,
    };
    let root = SagaContext::try_new_root(SagaId::new(8001), "probe_wf", "probe_step").unwrap();
    SagaIngress::sync_participant(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: root.clone(),
            payload: b"in".to_vec(),
        },
    )
    .detached()
    .apply();
    SagaIngress::sync_participant(
        &mut actor,
        SagaChoreographyEvent::CompensationRequested {
            context: root.clone(),
            failed_step: "other_step".into(),
            reason: "rollback".into(),
            failure: sample_failure("other_step"),
            steps_to_compensate: vec!["probe_step".into()],
        },
    )
    .detached()
    .apply();
    assert_eq!(actor.compensate_calls, 1);

    // Record durable terminal outcome out-of-band while accepted compensation is still cached.
    actor
        .saga
        .store()
        .append_for_run(
            &root,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: root.saga_type().into(),
                saga_started_at_millis: root.saga_started_at_millis(),
                outcome: ParticipantTerminalKind::Failed,
                reason: "already finalized".into(),
                recorded_at_millis: SagaContext::now_millis(),
            },
        )
        .unwrap();

    let exec_id = StepExecutionId::new("undo-exec-1");
    let complete_err = actor
        .accepted_compensation("probe_wf", root.saga_id(), exec_id.clone())
        .complete_participant(AcceptedCompensationCompletion {
            completed_at_millis: SagaContext::now_millis(),
        })
        .unwrap_err();
    assert!(matches!(
        complete_err,
        AcceptedStepError::AlreadyTerminal { .. }
    ));

    let fail_err = actor
        .accepted_compensation("probe_wf", root.saga_id(), exec_id)
        .fail(AcceptedCompensationFailure {
            failed_at_millis: SagaContext::now_millis(),
            reason: "late fail".into(),
            is_ambiguous: false,
        })
        .unwrap_err();
    assert!(matches!(
        fail_err,
        AcceptedStepError::AlreadyTerminal { .. }
    ));
}

#[test]
fn fix09_hydrate_recovered_run_retains_expired_quarantine_policy_step_after_compensable_failure() {
    let store = Arc::new(InMemoryParticipantStore::new());
    let root = SagaContext::try_new_root(SagaId::new(9001), "probe_wf", "probe_step").unwrap();
    let past = 100u64;
    store
        .append_batch_for_run(
            &root,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: "probe_wf".into(),
                    saga_started_at_millis: root.saga_started_at_millis(),
                    recorded_at_millis: past,
                },
                ParticipantEvent::AcceptedStepRecorded {
                    context: root.clone(),
                    participant_id: "probe_step".into(),
                    execution_id: StepExecutionId::new("exec-9001"),
                    idle_timeout_millis: 10,
                    hard_timeout_millis: 20,
                    timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                    saga_input: b"in".to_vec(),
                    compensation_data: b"undo-9001".to_vec(),
                    accepted_at_millis: past,
                    deadline_at_millis: past + 10,
                    hard_deadline_at_millis: past + 20,
                },
                ParticipantEvent::StepExecutionFailed {
                    error: "async failure requiring undo".into(),
                    requires_compensation: true,
                    failed_at_millis: past + 15,
                },
            ],
        )
        .unwrap();

    let mut support = SagaParticipantSupport::new(Arc::clone(&store));
    let _recovered =
        recover_participants_startup(&mut support, &[("probe_step", "probe_wf")]).unwrap();
    assert!(
        support.has_accepted_workflow_step_for_type("probe_wf", root.saga_id()),
        "expired QuarantineSaga accepted step with StepExecutionFailed(requires_compensation=true) must be retained for compensation"
    );
}

struct DispatchErrorParticipant {
    saga: SagaParticipantSupport<InMemoryParticipantStore>,
}

impl HasSagaParticipantSupport for DispatchErrorParticipant {
    type Store = InMemoryParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for DispatchErrorParticipant {
    fn step_name(&self) -> &str {
        "probe_step"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["probe_wf"]
    }
    fn execute_step(
        &mut self,
        _context: &SagaContext,
        _input: &[u8],
    ) -> Result<StepOutput, StepError> {
        Ok(StepOutput::CompletedWithEffect {
            output: b"effect_out".to_vec(),
            compensation_data: b"undo_effect".to_vec(),
            effect: "wire_transfer".into(),
        })
    }
    fn dispatch_effect(
        &mut self,
        _request: &EffectDispatchRequest<'_>,
    ) -> Result<EffectDispatchOutcome, EffectDispatchError> {
        Err(EffectDispatchError::Failed {
            reason: "downstream timeout".into(),
            ambiguous: true,
        })
    }
    fn compensate_step(
        &mut self,
        _context: &SagaContext,
        _data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        Ok(CompensationOutput::Completed)
    }
}

#[test]
fn fix10_completed_with_effect_retains_tag17_effect_name_on_dispatch_error() {
    let mut actor = DispatchErrorParticipant {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
    };
    let root = SagaContext::try_new_root(SagaId::new(10001), "probe_wf", "probe_step").unwrap();
    let mut emitted = Vec::new();
    SagaIngress::sync_participant(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: root.clone(),
            payload: b"in".to_vec(),
        },
    )
    .detached()
    .on_emitted(|_, ev| emitted.push(ev.clone()))
    .apply();
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. }))
    );
    assert!(
        !emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::StepCompleted { .. }))
    );
    let evidence = actor.participant_run_evidence_strict(&root).unwrap();
    assert!(evidence.needs_reconciliation);
    assert!(evidence.quarantined);
    assert_eq!(
        evidence.reconciliation_effect.as_deref(),
        Some("wire_transfer")
    );
}

#[derive(Clone, Copy)]
enum PostRequestInjection {
    UndoCompleted,
    Quarantined,
    NeedsReconciliation,
}

struct PostRequestFlipStore {
    inner: InMemoryParticipantStore,
    inject_on_comp_request: std::sync::Mutex<Option<(SagaContext, PostRequestInjection)>>,
}

impl PostRequestFlipStore {
    fn new(ctx: SagaContext, kind: PostRequestInjection) -> Self {
        Self {
            inner: InMemoryParticipantStore::new(),
            inject_on_comp_request: std::sync::Mutex::new(Some((ctx, kind))),
        }
    }
    fn maybe_inject(&self, event: &ParticipantEvent) {
        if !matches!(event, ParticipantEvent::CompensationRequestRecorded { .. }) {
            return;
        }
        let Some((ctx, kind)) = self.inject_on_comp_request.lock().unwrap().take() else {
            return;
        };
        let extra = match kind {
            PostRequestInjection::UndoCompleted => ParticipantEvent::CompensationCompleted {
                completed_at_millis: ctx.saga_started_at_millis() + 50,
            },
            PostRequestInjection::Quarantined => ParticipantEvent::Quarantined {
                reason: "concurrent quarantine".into(),
                quarantined_at_millis: ctx.saga_started_at_millis() + 50,
            },
            PostRequestInjection::NeedsReconciliation => {
                ParticipantEvent::ParticipantReconciliationEvidence {
                    context: ctx.clone(),
                    output: b"out".to_vec(),
                    compensation_data: b"undo".to_vec(),
                    reason: "late forward proof".into(),
                    recorded_at_millis: ctx.saga_started_at_millis() + 50,
                }
            }
        };
        self.inner.append_for_run(&ctx, extra).unwrap();
    }
}

impl ParticipantStore for PostRequestFlipStore {
    fn max_run_start_millis(&self) -> Result<u64, JournalError> {
        self.inner.max_run_start_millis()
    }
    fn append_for_run(
        &self,
        context: &SagaContext,
        event: ParticipantEvent,
    ) -> Result<u64, JournalError> {
        let seq = self.inner.append_for_run(context, event.clone())?;
        self.maybe_inject(&event);
        Ok(seq)
    }
    fn append_batch_for_run(
        &self,
        context: &SagaContext,
        events: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, JournalError> {
        self.inner.append_batch_for_run(context, events)
    }
    fn append_batch_for_run_if_unchanged(
        &self,
        context: &SagaContext,
        expected_last_seq: Option<u64>,
        events: Vec<ParticipantEvent>,
    ) -> Result<Option<Vec<u64>>, JournalError> {
        if self.inject_on_comp_request.lock().unwrap().is_some()
            && events
                .iter()
                .any(|e| matches!(e, ParticipantEvent::CompensationRequestRecorded { .. }))
        {
            // Force the strict persist-request -> re-read -> re-analyze path so the
            // armed concurrent flip runs between CompensationRequestRecorded and CompensationStarted.
            return Ok(None);
        }
        self.inner
            .append_batch_for_run_if_unchanged(context, expected_last_seq, events)
    }
    fn is_processed_for_run(&self, context: &SagaContext, key: &str) -> Result<bool, JournalError> {
        self.inner.is_processed_for_run(context, key)
    }
    fn read_for_saga_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Result<Vec<JournalEntry>, JournalError> {
        self.inner.read_for_saga_type(saga_type, saga_id)
    }
    fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
        self.inner.list_sagas()
    }
    fn prune_for_saga_type(&self, saga_type: &str, saga_id: SagaId) -> Result<(), JournalError> {
        self.inner.prune_for_saga_type(saga_type, saga_id)
    }
    fn check_and_mark_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<bool, JournalError> {
        self.inner.check_and_mark_for_run(context, key)
    }
    fn remove_processed_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<(), JournalError> {
        self.inner.remove_processed_for_run(context, key)
    }
    fn admit_and_record_intent(
        &self,
        context: &SagaContext,
        dedupe_key: &str,
        triggering_event: &str,
    ) -> Result<StoreAdmission, JournalError> {
        self.inner
            .admit_and_record_intent(context, dedupe_key, triggering_event)
    }
    fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
        self.inner.unresolved_saga_ids()
    }
    fn compact_terminal_detail(&self, batch_limit: usize) -> Result<usize, JournalError> {
        self.inner.compact_terminal_detail(batch_limit)
    }
    fn prune_resolved_before(
        &self,
        cutoff_millis: u64,
        batch_limit: usize,
    ) -> Result<usize, JournalError> {
        self.inner.prune_resolved_before(cutoff_millis, batch_limit)
    }
}

struct FlipActor {
    saga: SagaParticipantSupport<Arc<PostRequestFlipStore>>,
    compensate_calls: usize,
}

impl HasSagaParticipantSupport for FlipActor {
    type Store = Arc<PostRequestFlipStore>;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for FlipActor {
    fn step_name(&self) -> &str {
        "probe_step"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["probe_wf"]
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

#[test]
fn fix11_start_compensation_rechecks_durable_state_before_volatile_cache() {
    for (idx, kind) in [
        PostRequestInjection::UndoCompleted,
        PostRequestInjection::Quarantined,
        PostRequestInjection::NeedsReconciliation,
    ]
    .into_iter()
    .enumerate()
    {
        let root =
            SagaContext::try_new_root(SagaId::new(11_000 + idx as u64), "probe_wf", "probe_step")
                .unwrap();
        let store = Arc::new(PostRequestFlipStore::new(root.clone(), kind));
        let mut actor = FlipActor {
            saga: SagaParticipantSupport::new(store),
            compensate_calls: 0,
        };
        SagaIngress::sync_participant(
            &mut actor,
            SagaChoreographyEvent::SagaStarted {
                context: root.clone(),
                payload: b"in".to_vec(),
            },
        )
        .detached()
        .apply();
        let mut emitted = Vec::new();
        SagaIngress::sync_participant(
            &mut actor,
            SagaChoreographyEvent::CompensationRequested {
                context: root.clone(),
                failed_step: "other".into(),
                reason: "rollback".into(),
                failure: sample_failure("other"),
                steps_to_compensate: vec!["probe_step".into()],
            },
        )
        .detached()
        .on_emitted(|_, ev| emitted.push(ev.clone()))
        .apply();
        assert_eq!(
            actor.compensate_calls, 0,
            "must never re-run compensate_step from stale volatile cache"
        );
        match kind {
            PostRequestInjection::UndoCompleted => assert!(matches!(
                emitted.as_slice(),
                [SagaChoreographyEvent::CompensationCompleted { .. }]
            )),
            PostRequestInjection::Quarantined => assert!(emitted.is_empty()),
            PostRequestInjection::NeedsReconciliation => assert!(
                emitted
                    .iter()
                    .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. }))
            ),
        }
    }
}

// ---------------------------------------------------------------------------
// Fixes 12–17: Resolver, contract & binding regressions
// ---------------------------------------------------------------------------

use icanact_saga_choreography::{
    DependencySpec, FailureAuthority, SagaWorkflowStepContract, SuccessCriteria, TerminalPolicy,
};

struct AcceptBranchCParticipant {
    saga: SagaParticipantSupport<InMemoryParticipantStore>,
}

impl HasSagaParticipantSupport for AcceptBranchCParticipant {
    type Store = InMemoryParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for AcceptBranchCParticipant {
    fn step_name(&self) -> &str {
        "branch_c"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["fix12_wf"]
    }
    fn execute_step(
        &mut self,
        _context: &SagaContext,
        _input: &[u8],
    ) -> Result<StepOutput, StepError> {
        Ok(StepOutput::Accepted {
            execution_id: StepExecutionId::new("exec-c"),
            policy: AcceptedStepPolicy::try_new(
                Duration::from_millis(5),
                Duration::from_millis(10),
                AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: true,
                },
            )
            .expect("valid policy"),
            compensation_data: b"undo-c".to_vec(),
        })
    }
    fn compensate_step(
        &mut self,
        _context: &SagaContext,
        _data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        Ok(CompensationOutput::Completed)
    }
}

fn three_branch_policy() -> TerminalPolicy {
    static STEPS: [SagaWorkflowStepContract; 3] = [
        SagaWorkflowStepContract {
            step_name: "branch_a",
            participant_id: "p-a",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "branch_b",
            participant_id: "p-b",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "branch_c",
            participant_id: "p-c",
            depends_on: DependencySpec::OnSagaStart,
        },
    ];
    let mut required = std::collections::HashSet::new();
    required.insert(Box::<str>::from("branch_a"));
    required.insert(Box::<str>::from("branch_b"));
    required.insert(Box::<str>::from("branch_c"));
    let mut auth = std::collections::HashSet::new();
    auth.insert(Box::<str>::from("branch_a"));
    auth.insert(Box::<str>::from("branch_b"));
    TerminalPolicy::try_new(
        "fix12_wf".into(),
        "fix12-policy".into(),
        FailureAuthority::OnlySteps(auth),
        SuccessCriteria::AllOf(required),
        Duration::from_secs(60),
        Duration::from_secs(60),
        &STEPS,
    )
    .unwrap()
}

#[test]
fn fix12_resolver_retains_compensation_for_secondary_step_failed_and_accepted_timeouts() {
    let mut resolver = TerminalResolver::new(three_branch_policy());
    let root = SagaContext::try_new_root(SagaId::new(12001), "fix12_wf", "branch_a").unwrap();
    let _ = resolver.ingest(&SagaChoreographyEvent::SagaStarted {
        context: root.clone(),
        payload: vec![],
    });
    // Produce a genuine StepAccepted event for UNAUTHORIZED branch_c with FailStep(requires_compensation: true).
    let mut branch_c_actor = AcceptBranchCParticipant {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
    };
    let mut branch_c_emitted = Vec::new();
    SagaIngress::sync_participant(
        &mut branch_c_actor,
        SagaChoreographyEvent::SagaStarted {
            context: root.clone(),
            payload: vec![],
        },
    )
    .detached()
    .on_emitted(|_, ev| branch_c_emitted.push(ev.clone()))
    .apply();
    let step_accepted = branch_c_emitted
        .into_iter()
        .find(|e| matches!(e, SagaChoreographyEvent::StepAccepted { .. }))
        .expect("branch_c must emit StepAccepted");
    let _ = resolver.ingest(&step_accepted);

    std::thread::sleep(Duration::from_millis(20));
    let timeout_out = resolver.poll_timeouts();
    assert!(timeout_out.iter().any(|e| matches!(
        e,
        SagaChoreographyEvent::StepFailed {
            context,
            requires_compensation: true,
            ..
        } if context.step_name() == "branch_c"
    )));
    // Under QA v3 unwinnable-DAG semantics, branch_c's timeout immediately begins rollback
    // with branch_c recorded as compensable.
    let initial_comp = timeout_out.iter().find_map(|e| match e {
        SagaChoreographyEvent::CompensationRequested {
            steps_to_compensate,
            ..
        } => Some(steps_to_compensate.clone()),
        _ => None,
    });

    // branch_a (authorized) fails first; branch_b (authorized secondary!) fails with requires_compensation=true.
    let _ = resolver.ingest(&SagaChoreographyEvent::StepStarted {
        context: root.try_next_step("branch_b").unwrap(),
    });
    let _ = resolver.ingest(&SagaChoreographyEvent::StepFailed {
        context: root.try_next_step("branch_a").unwrap(),
        participant_id: "p-a".into(),
        error_code: None,
        error: "primary failure".into(),
        requires_compensation: false,
    });
    let out = resolver.ingest(&SagaChoreographyEvent::StepFailed {
        context: root.try_next_step("branch_b").unwrap(),
        participant_id: "p-b".into(),
        error_code: None,
        error: "secondary failure".into(),
        requires_compensation: true,
    });
    let mut compensated = Vec::new();
    if let Some(first_steps) = initial_comp {
        let first = first_steps[0].clone();
        compensated.push(first.clone());
        let follow = resolver.ingest(&SagaChoreographyEvent::CompensationCompleted {
            context: root.try_next_step(first).unwrap(),
        });
        let next_steps = follow
            .iter()
            .find_map(|e| match e {
                SagaChoreographyEvent::CompensationRequested {
                    steps_to_compensate,
                    ..
                } => Some(steps_to_compensate.clone()),
                _ => None,
            })
            .expect("branch_b CompensationRequested must follow branch_c CompensationCompleted");
        compensated.extend(next_steps);
    } else {
        let first_steps = out
            .iter()
            .find_map(|e| match e {
                SagaChoreographyEvent::CompensationRequested {
                    steps_to_compensate,
                    ..
                } => Some(steps_to_compensate.clone()),
                _ => None,
            })
            .expect("rollback CompensationRequested must be emitted");
        let first = first_steps[0].clone();
        compensated.extend(first_steps);
        let follow = resolver.ingest(&SagaChoreographyEvent::CompensationCompleted {
            context: root.try_next_step(first).unwrap(),
        });
        if let Some(next_steps) = follow.iter().find_map(|e| match e {
            SagaChoreographyEvent::CompensationRequested {
                steps_to_compensate,
                ..
            } => Some(steps_to_compensate.clone()),
            _ => None,
        }) {
            compensated.extend(next_steps);
        }
    }
    assert!(
        compensated.iter().any(|s| s.as_ref() == "branch_b"),
        "secondary authorized StepFailed(requires_compensation=true) must be compensated: {compensated:?}"
    );
    assert!(
        compensated.iter().any(|s| s.as_ref() == "branch_c"),
        "unauthorized accepted-step timeout FailStep(requires_compensation=true) must be compensated: {compensated:?}"
    );
}

#[test]
fn fix13_duplicate_step_completed_false_preserves_recorded_compensable_step() {
    let mut resolver = TerminalResolver::new(TwoStepRollbackContract::terminal_policy());
    let root = SagaContext::try_new_root(SagaId::new(13001), "pb02_rollback", "step_a").unwrap();
    let _ = resolver.ingest(&SagaChoreographyEvent::SagaStarted {
        context: root.clone(),
        payload: vec![],
    });
    let _ = resolver.ingest(&SagaChoreographyEvent::StepCompleted {
        context: root.try_next_step("step_a").unwrap(),
        output: b"a".to_vec(),
        saga_input: vec![],
        compensation_available: true,
        has_declared_effect: false,
    });
    // Duplicate/stale StepCompleted(compensation_available: false) must NOT erase step_a!
    let _ = resolver.ingest(&SagaChoreographyEvent::StepCompleted {
        context: root.try_next_step("step_a").unwrap(),
        output: b"a".to_vec(),
        saga_input: vec![],
        compensation_available: false,
        has_declared_effect: false,
    });
    let out = resolver.ingest(&SagaChoreographyEvent::StepFailed {
        context: root.try_next_step("step_b").unwrap(),
        participant_id: "actor-b".into(),
        error_code: None,
        error: "b failed".into(),
        requires_compensation: false,
    });
    let comp = out
        .iter()
        .find_map(|e| match e {
            SagaChoreographyEvent::CompensationRequested {
                steps_to_compensate,
                ..
            } => Some(steps_to_compensate.clone()),
            _ => None,
        })
        .expect("step_a must still trigger CompensationRequested");
    assert!(comp.iter().any(|s| s.as_ref() == "step_a"));
}

#[test]
fn fix14_late_compensable_completion_after_no_undo_saga_failed_quarantines() {
    let mut resolver = TerminalResolver::new(TwoStepRollbackContract::terminal_policy());
    let root = SagaContext::try_new_root(SagaId::new(14001), "pb02_rollback", "step_a").unwrap();
    let _ = resolver.ingest(&SagaChoreographyEvent::SagaStarted {
        context: root.clone(),
        payload: vec![],
    });
    let _ = resolver.ingest(&SagaChoreographyEvent::StepCompleted {
        context: root.try_next_step("step_a").unwrap(),
        output: b"a".to_vec(),
        saga_input: vec![],
        compensation_available: false,
        has_declared_effect: false,
    });
    let fail_out = resolver.ingest(&SagaChoreographyEvent::StepFailed {
        context: root.try_next_step("step_b").unwrap(),
        participant_id: "actor-b".into(),
        error_code: None,
        error: "b failed".into(),
        requires_compensation: false,
    });
    assert!(
        fail_out
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaFailed { .. }))
    );

    // Late StepCompleted(compensation_available: true) after SagaFailed must quarantine!
    let late_out = resolver.ingest(&SagaChoreographyEvent::StepCompleted {
        context: root.try_next_step("step_a").unwrap(),
        output: b"a".to_vec(),
        saga_input: vec![],
        compensation_available: true,
        has_declared_effect: false,
    });
    assert!(
        late_out
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
        "expected SagaQuarantined on late compensable completion, got: {late_out:?}"
    );
}

struct DupSagaTypeActor {
    saga: SagaParticipantSupport<InMemoryParticipantStore>,
    exec_count: Arc<AtomicUsize>,
}

impl HasSagaParticipantSupport for DupSagaTypeActor {
    type Store = InMemoryParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for DupSagaTypeActor {
    fn step_name(&self) -> &str {
        "step_a"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["dup_wf", "dup_wf"]
    }
    fn execute_step(
        &mut self,
        _context: &SagaContext,
        _input: &[u8],
    ) -> Result<StepOutput, StepError> {
        self.exec_count.fetch_add(1, Ordering::SeqCst);
        Ok(StepOutput::Completed {
            output: b"ok".to_vec(),
            compensation_data: vec![],
        })
    }
    fn compensate_step(
        &mut self,
        _context: &SagaContext,
        _data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        Ok(CompensationOutput::Completed)
    }
}

impl local_sync::SyncActor for DupSagaTypeActor {
    type Contract = local_sync::contract::TellOnly;
    type Tell = ();
    type Ask = ();
    type Reply = ();
    type Channel = SagaParticipantChannel<()>;
    type PubSub = ();
    type Broadcast = ();

    fn handle_tell(&mut self, _msg: Self::Tell) {}

    fn handle_channel(&mut self, _id: local_sync::ChannelId, msg: Self::Channel) {
        if let SagaParticipantChannel::Saga(event) = msg {
            SagaIngress::sync_participant(self, event).apply();
        }
    }
}

define_saga_workflow_contract! {
    struct DupWfContract {
        saga_type: "dup_wf",
        first_step: step_a,
        failure_authority: any,
        success_criteria: all_of [step_a],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            step_a => { participant: "p-dup", depends_on: on_start }
        }
    }
}

#[test]
fn fix16_bind_sync_participant_channel_deduplicates_repeated_saga_types() {
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<DupWfContract>()
        .unwrap();
    bus.attach_terminal_resolver_for_contract::<DupWfContract>("dup-resolver")
        .unwrap();
    let _step_route = bus
        .subscribe_workflow_step_fn("dup_wf", "step_a", |_| true)
        .unwrap();
    let exec_count = Arc::new(AtomicUsize::new(0));
    let mut actor = DupSagaTypeActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        exec_count: Arc::clone(&exec_count),
    };
    actor.attach_saga_bus(bus.clone()).unwrap();
    let (actor_ref, handle) = local_sync::spawn(actor);
    let subs = bus
        .bind_sync(&actor_ref)
        .channel::<()>("saga", 16)
        .bind_observer(&["dup_wf", "dup_wf"])
        .unwrap();
    assert_eq!(
        subs.len(),
        1,
        "duplicate saga_type must create 1 subscription"
    );

    let root = SagaContext::try_new_root(SagaId::new(16001), "dup_wf", "step_a").unwrap();
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: root,
        payload: vec![],
    })
    .unwrap();
    wait_until(Duration::from_secs(2), || {
        exec_count.load(Ordering::SeqCst) == 1
    });
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(exec_count.load(Ordering::SeqCst), 1);

    for sub in subs {
        bus.unsubscribe(sub);
    }
    handle.shutdown();
}

#[test]
fn fix17_validate_workflow_contract_rejects_terminal_resolver_step_name() {
    static STEPS: [SagaWorkflowStepContract; 1] = [SagaWorkflowStepContract {
        step_name: TERMINAL_RESOLVER_STEP,
        participant_id: "p-res",
        depends_on: DependencySpec::OnSagaStart,
    }];
    let policy_err = TerminalPolicy::try_new(
        "bad_contract".into(),
        "bad-policy".into(),
        FailureAuthority::AnyParticipant,
        SuccessCriteria::AnyOf(std::collections::HashSet::from([Box::<str>::from(
            TERMINAL_RESOLVER_STEP,
        )])),
        Duration::from_secs(10),
        Duration::from_secs(5),
        &STEPS,
    )
    .unwrap_err();
    assert!(
        policy_err
            .to_string()
            .contains("reserved for terminal resolver"),
        "unexpected error: {policy_err}"
    );
    let empty_policy = TerminalPolicy::try_new(
        "bad_contract".into(),
        "bad-policy".into(),
        FailureAuthority::AnyParticipant,
        SuccessCriteria::AnyOf(std::collections::HashSet::from([Box::<str>::from(
            TERMINAL_RESOLVER_STEP,
        )])),
        Duration::from_secs(10),
        Duration::from_secs(5),
        &[],
    )
    .unwrap();
    let err = validate_workflow_contract(
        "bad_contract",
        TERMINAL_RESOLVER_STEP,
        &STEPS,
        &empty_policy,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("reserved for terminal resolver"),
        "unexpected error: {err}"
    );
}

// ---------------------------------------------------------------------------
// Wave 2: success_criteria macro forms & owned workflow_steps end-to-end
// ---------------------------------------------------------------------------

define_saga_workflow_contract! {
    struct AnyOfBusContract {
        saga_type: "wave2_any_of",
        first_step: branch_a,
        failure_authority: any,
        success_criteria: any_of [branch_a, branch_b],
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            branch_a => { participant: "p-a", depends_on: on_start },
            branch_b => { participant: "p-b", depends_on: on_start }
        }
    }
}

define_saga_workflow_contract! {
    struct QuorumBusContract {
        saga_type: "wave2_quorum",
        first_step: branch_a,
        failure_authority: any,
        success_criteria: quorum (2, [branch_a, branch_b, branch_c]),
        overall_timeout_ms: 10_000,
        stalled_timeout_ms: 5_000,
        steps: {
            branch_a => { participant: "p-a", depends_on: on_start },
            branch_b => { participant: "p-b", depends_on: on_start },
            branch_c => { participant: "p-c", depends_on: on_start }
        }
    }
}

#[test]
fn wave2_define_contract_any_of_completes_on_first_branch_on_bus() {
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<AnyOfBusContract>()
        .unwrap();
    let _sa = bus
        .subscribe_workflow_step_fn("wave2_any_of", "branch_a", |_| true)
        .unwrap();
    let _sb = bus
        .subscribe_workflow_step_fn("wave2_any_of", "branch_b", |_| true)
        .unwrap();
    bus.attach_terminal_resolver_for_contract::<AnyOfBusContract>("any-of-res")
        .unwrap();

    let root = SagaContext::try_new_root(SagaId::new(20_001), "wave2_any_of", "branch_a").unwrap();
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: root.clone(),
        payload: vec![],
    })
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::StepCompleted {
        context: root.try_next_step("branch_a").unwrap(),
        output: b"a".to_vec(),
        saga_input: vec![],
        compensation_available: false,
        has_declared_effect: false,
    })
    .unwrap();

    wait_until(Duration::from_secs(2), || {
        bus.take_terminal_outcome_for_run(&root)
            .is_some_and(|outcome| matches!(outcome, SagaTerminalOutcome::Completed { .. }))
    });
}

#[test]
fn wave2_define_contract_quorum_completes_after_two_of_three_branches_on_bus() {
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<QuorumBusContract>()
        .unwrap();
    let _sa = bus
        .subscribe_workflow_step_fn("wave2_quorum", "branch_a", |_| true)
        .unwrap();
    let _sb = bus
        .subscribe_workflow_step_fn("wave2_quorum", "branch_b", |_| true)
        .unwrap();
    let _sc = bus
        .subscribe_workflow_step_fn("wave2_quorum", "branch_c", |_| true)
        .unwrap();
    bus.attach_terminal_resolver_for_contract::<QuorumBusContract>("quorum-res")
        .unwrap();

    let root = SagaContext::try_new_root(SagaId::new(20_002), "wave2_quorum", "branch_a").unwrap();
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: root.clone(),
        payload: vec![],
    })
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::StepCompleted {
        context: root.try_next_step("branch_a").unwrap(),
        output: b"a".to_vec(),
        saga_input: vec![],
        compensation_available: false,
        has_declared_effect: false,
    })
    .unwrap();
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        bus.take_terminal_outcome_for_run(&root).is_none(),
        "quorum(2, 3) must not complete after only 1 branch"
    );

    bus.publish_strict(SagaChoreographyEvent::StepCompleted {
        context: root.try_next_step("branch_b").unwrap(),
        output: b"b".to_vec(),
        saga_input: vec![],
        compensation_available: false,
        has_declared_effect: false,
    })
    .unwrap();

    wait_until(Duration::from_secs(2), || {
        bus.take_terminal_outcome_for_run(&root)
            .is_some_and(|outcome| matches!(outcome, SagaTerminalOutcome::Completed { .. }))
    });
}

#[test]
fn wave2_terminal_policy_with_owned_workflow_steps_attaches_without_leak() {
    let dynamic_steps = vec![SagaWorkflowStepContract {
        step_name: "dyn_step",
        participant_id: "dyn-p",
        depends_on: DependencySpec::OnSagaStart,
    }];
    let policy = TerminalPolicy::try_new(
        "wave2_owned".into(),
        OwnedBusContract::terminal_policy().policy_id().into(),
        FailureAuthority::AnyParticipant,
        SuccessCriteria::AllOf(std::collections::HashSet::from([Box::<str>::from(
            "dyn_step",
        )])),
        Duration::from_secs(10),
        Duration::from_secs(5),
        &[],
    )
    .unwrap()
    .try_with_owned_workflow_steps(dynamic_steps)
    .unwrap();
    assert_eq!(policy.workflow_steps().len(), 1);
    assert_eq!(policy.workflow_steps()[0].step_name, "dyn_step");

    define_saga_workflow_contract! {
        struct OwnedBusContract {
            saga_type: "wave2_owned",
            first_step: dyn_step,
            failure_authority: any,
            success_criteria: all_of [dyn_step],
            overall_timeout_ms: 10_000,
            stalled_timeout_ms: 5_000,
            steps: {
                dyn_step => { participant: "dyn-p", depends_on: on_start }
            }
        }
    }

    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<OwnedBusContract>()
        .unwrap();
    let _step = bus
        .subscribe_workflow_step_fn("wave2_owned", "dyn_step", |_| true)
        .unwrap();
    bus.attach_terminal_resolver(policy, "owned-res").unwrap();

    let root = SagaContext::try_new_root(SagaId::new(20_003), "wave2_owned", "dyn_step").unwrap();
    bus.publish_strict(SagaChoreographyEvent::SagaStarted {
        context: root.clone(),
        payload: vec![],
    })
    .unwrap();
    bus.publish_strict(SagaChoreographyEvent::StepCompleted {
        context: root.try_next_step("dyn_step").unwrap(),
        output: b"ok".to_vec(),
        saga_input: vec![],
        compensation_available: false,
        has_declared_effect: false,
    })
    .unwrap();

    wait_until(Duration::from_secs(2), || {
        bus.take_terminal_outcome_for_run(&root)
            .is_some_and(|outcome| matches!(outcome, SagaTerminalOutcome::Completed { .. }))
    });
}
