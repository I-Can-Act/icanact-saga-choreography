use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use icanact_saga_choreography::durability::{
    AcceptedCompensationCompletion, AcceptedCompensationFailure, AcceptedStepCompletion,
    AcceptedStepFailure, PANIC_QUARANTINE_PUBLISH_KEY, SagaIngress,
    recover_participant_startup_for_saga_type,
};
use icanact_saga_choreography::resolver::{TERMINAL_RESOLVER_STEP, TerminalResolver};
use icanact_saga_choreography::state::SagaStateEntry;
use icanact_saga_choreography::storage::{
    JournalEntry, JournalError, ParticipantEvent, ParticipantForwardOutcome,
    ParticipantTerminalKind, StoreAdmission,
};
use icanact_saga_choreography::testkit::SagaTestWorld;
use icanact_saga_choreography::{
    AcceptedStepError, AcceptedStepPolicy, AcceptedStepTimeoutOutcome, CompensationError,
    CompensationOutput, DependencySpec, FailureAuthority, HasSagaParticipantSupport,
    HasSagaWorkflowParticipants, InMemoryParticipantStore, ParticipantStore, SagaChoreographyBus,
    SagaChoreographyEvent, SagaContext, SagaId, SagaParticipant, SagaParticipantSupport,
    SagaStateExt, SagaTerminalOutcome, SagaWorkflowContract, SagaWorkflowParticipant,
    SagaWorkflowStepContract, StepError, StepExecutionId, StepOutput, SuccessCriteria,
    TerminalPolicy,
};

struct HarnessActor {
    saga: SagaParticipantSupport<InMemoryParticipantStore>,
}

impl Default for HarnessActor {
    fn default() -> Self {
        Self {
            saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        }
    }
}

impl HasSagaParticipantSupport for HarnessActor {
    type Store = InMemoryParticipantStore;

    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }

    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

struct DeferredWorkflowActor {
    saga: SagaParticipantSupport<InMemoryParticipantStore>,
    emitted: Vec<SagaChoreographyEvent>,
    compensation_completed_hooks: usize,
}

impl Default for DeferredWorkflowActor {
    fn default() -> Self {
        Self {
            saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
            emitted: Vec::new(),
            compensation_completed_hooks: 0,
        }
    }
}

impl HasSagaParticipantSupport for DeferredWorkflowActor {
    type Store = InMemoryParticipantStore;

    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }

    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

struct DeferredOrderWorkflow;

static DEFERRED_ORDER_WORKFLOW: DeferredOrderWorkflow = DeferredOrderWorkflow;
static DEFERRED_ORDER_WORKFLOWS: [&'static dyn SagaWorkflowParticipant<DeferredWorkflowActor>; 1] =
    [&DEFERRED_ORDER_WORKFLOW];

impl SagaWorkflowParticipant<DeferredWorkflowActor> for DeferredOrderWorkflow {
    fn step_name(&self) -> &'static str {
        "create_order"
    }

    fn saga_types(&self) -> &[&'static str] {
        &["order_lifecycle"]
    }

    fn depends_on(&self) -> DependencySpec {
        DependencySpec::OnSagaStart
    }

    fn execute_step(
        &self,
        _actor: &mut DeferredWorkflowActor,
        _context: &SagaContext,
        _input: &[u8],
    ) -> Result<StepOutput, StepError> {
        Ok(StepOutput::Accepted {
            execution_id: StepExecutionId::new("order-request-36"),
            policy: AcceptedStepPolicy::try_new(
                Duration::from_millis(1),
                Duration::from_millis(1),
                AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: true,
                },
            )
            .expect("valid policy"),
            compensation_data: b"release-order-request-36".to_vec(),
        })
    }

    fn compensate_step(
        &self,
        _actor: &mut DeferredWorkflowActor,
        _context: &SagaContext,
        compensation_data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        assert_eq!(compensation_data, b"release-order-request-36");
        Ok(CompensationOutput::Accepted {
            execution_id: StepExecutionId::new("cancel-order-request-36"),
            policy: AcceptedStepPolicy::try_new(
                Duration::from_secs(1),
                Duration::from_secs(1),
                AcceptedStepTimeoutOutcome::QuarantineSaga,
            )
            .expect("valid policy"),
        })
    }

    fn on_compensation_completed(&self, actor: &mut DeferredWorkflowActor, _context: &SagaContext) {
        actor.compensation_completed_hooks += 1;
    }
}

impl HasSagaWorkflowParticipants for DeferredWorkflowActor {
    fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
        &DEFERRED_ORDER_WORKFLOWS
    }
}

impl HasSagaWorkflowParticipants for HarnessActor {
    fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
        &[]
    }
}

struct FailOnAppendJournal {
    inner: InMemoryParticipantStore,
    fail_on_append: AtomicUsize,
    appends: AtomicUsize,
}

impl FailOnAppendJournal {
    // Reserve a whole operation before mutation: a simulated failure must never
    // leave a partial batch or a dedupe marker without its execution intent.
    fn check_appends(&self, count: usize) -> Result<(), JournalError> {
        let fail_on_append = self.fail_on_append.load(Ordering::SeqCst);
        let previous = self.appends.fetch_add(count, Ordering::SeqCst);
        if previous < fail_on_append && fail_on_append <= previous + count {
            return Err(JournalError::Storage(
                format!("forced append failure {fail_on_append}").into(),
            ));
        }
        Ok(())
    }

    fn new(fail_on_append: usize) -> Self {
        Self {
            inner: InMemoryParticipantStore::new(),
            fail_on_append: AtomicUsize::new(fail_on_append),
            appends: AtomicUsize::new(0),
        }
    }
}

impl ParticipantStore for FailOnAppendJournal {
    fn is_processed_for_run(&self, context: &SagaContext, key: &str) -> Result<bool, JournalError> {
        self.inner.is_processed_for_run(context, key)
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
    fn append_batch_for_run(
        &self,
        context: &SagaContext,
        events: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, JournalError> {
        self.check_appends(events.len())?;
        self.inner.append_batch_for_run(context, events)
    }
    fn append_batch_for_run_if_unchanged(
        &self,
        context: &SagaContext,
        expected_last_seq: Option<u64>,
        events: Vec<ParticipantEvent>,
    ) -> Result<Option<Vec<u64>>, JournalError> {
        self.check_appends(events.len())?;
        self.inner
            .append_batch_for_run_if_unchanged(context, expected_last_seq, events)
    }
    fn admit_and_record_intent(
        &self,
        context: &SagaContext,
        key: &str,
        trigger: &str,
    ) -> Result<StoreAdmission, JournalError> {
        self.check_appends(3)?;
        self.inner.admit_and_record_intent(context, key, trigger)
    }
    fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
        self.inner.unresolved_saga_ids()
    }
    fn compact_terminal_detail(&self, limit: usize) -> Result<usize, JournalError> {
        self.inner.compact_terminal_detail(limit)
    }
    fn prune_resolved_before(&self, cutoff: u64, limit: usize) -> Result<usize, JournalError> {
        self.inner.prune_resolved_before(cutoff, limit)
    }

    fn append_for_run(
        &self,
        context: &SagaContext,
        event: ParticipantEvent,
    ) -> Result<u64, JournalError> {
        let append_number = self.appends.fetch_add(1, Ordering::SeqCst) + 1;
        if append_number == self.fail_on_append.load(Ordering::SeqCst) {
            return Err(JournalError::Storage(
                format!("forced append failure {append_number}").into(),
            ));
        }
        self.inner.append_for_run(context, event)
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
}

struct FailingJournalActor {
    saga: SagaParticipantSupport<FailOnAppendJournal>,
}

impl FailingJournalActor {
    fn fail_on_append(fail_on_append: usize) -> Self {
        Self {
            saga: SagaParticipantSupport::new(FailOnAppendJournal::new(fail_on_append)),
        }
    }
}

impl HasSagaParticipantSupport for FailingJournalActor {
    type Store = FailOnAppendJournal;

    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }

    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl HasSagaWorkflowParticipants for FailingJournalActor {
    fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
        &[]
    }
}

impl SagaParticipant for FailingJournalActor {
    fn step_name(&self) -> &str {
        "create_order"
    }

    fn saga_types(&self) -> &[&'static str] {
        &["order_lifecycle"]
    }

    fn depends_on(&self) -> DependencySpec {
        DependencySpec::OnSagaStart
    }

    fn execute_step(
        &mut self,
        _context: &SagaContext,
        _input: &[u8],
    ) -> Result<StepOutput, StepError> {
        Ok(StepOutput::Accepted {
            execution_id: StepExecutionId::new("external-create"),
            policy: policy(AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: true,
            }),
            compensation_data: b"cancel-external-create".to_vec(),
        })
    }

    fn compensate_step(
        &mut self,
        _context: &SagaContext,
        _compensation_data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        Ok(CompensationOutput::Completed)
    }
}

struct RestartedHarnessActor {
    saga: SagaParticipantSupport<Arc<InMemoryParticipantStore>>,
}

struct RestartedHarnessWorkflow;

static RESTARTED_HARNESS_WORKFLOW: RestartedHarnessWorkflow = RestartedHarnessWorkflow;
static RESTARTED_HARNESS_WORKFLOWS: [&'static dyn SagaWorkflowParticipant<RestartedHarnessActor>;
    1] = [&RESTARTED_HARNESS_WORKFLOW];

impl SagaWorkflowParticipant<RestartedHarnessActor> for RestartedHarnessWorkflow {
    fn step_name(&self) -> &'static str {
        "create_order"
    }

    fn saga_types(&self) -> &[&'static str] {
        &["order_lifecycle"]
    }

    fn execute_step(
        &self,
        _actor: &mut RestartedHarnessActor,
        _context: &SagaContext,
        _input: &[u8],
    ) -> Result<StepOutput, StepError> {
        unreachable!("restart harness only resolves persisted work")
    }

    fn compensate_step(
        &self,
        _actor: &mut RestartedHarnessActor,
        _context: &SagaContext,
        _compensation_data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        unreachable!("restart harness only resolves persisted work")
    }
}

impl HasSagaWorkflowParticipants for RestartedHarnessActor {
    fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
        &RESTARTED_HARNESS_WORKFLOWS
    }
}

impl RestartedHarnessActor {
    fn new(journal: Arc<InMemoryParticipantStore>) -> Self {
        Self {
            saga: SagaParticipantSupport::new(journal),
        }
    }
}

impl HasSagaParticipantSupport for RestartedHarnessActor {
    type Store = Arc<InMemoryParticipantStore>;

    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }

    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

fn context(step_name: &str, saga_id: u64) -> SagaContext {
    SagaContext::try_from_parts(
        SagaId::new(saga_id),
        "order_lifecycle",
        step_name,
        saga_id,
        saga_id,
        saga_id,
        0,
        0,
        [0; 32],
        1_700_000_000_000,
        1_700_000_000_000,
    )
    .unwrap()
}

fn policy(timeout_outcome: AcceptedStepTimeoutOutcome) -> AcceptedStepPolicy {
    AcceptedStepPolicy::try_new(
        Duration::from_millis(100),
        Duration::from_millis(250),
        timeout_outcome,
    )
    .expect("valid policy")
}

fn accept_workflow_step<A>(
    actor: &mut A,
    context: SagaContext,
    participant_id: Box<str>,
    execution_id: StepExecutionId,
    policy: AcceptedStepPolicy,
) -> Result<SagaChoreographyEvent, AcceptedStepError>
where
    A: SagaStateExt,
{
    let now = actor.now_millis();
    actor
        .accept_step(
            context,
            participant_id,
            execution_id,
            policy,
            b"original-saga-input".to_vec(),
            Vec::new(),
            now,
        )
        .map(|accepted| accepted.step_accepted_event())
}

fn completion(
    completed_at_millis: u64,
    output: impl Into<Vec<u8>>,
    _saga_input: impl Into<Vec<u8>>,
    compensation_data: impl Into<Vec<u8>>,
) -> AcceptedStepCompletion {
    AcceptedStepCompletion {
        completed_at_millis,
        output: output.into(),
        compensation_data: compensation_data.into(),
    }
}

fn failure(
    failed_at_millis: u64,
    reason: impl Into<Box<str>>,
    requires_compensation: bool,
) -> AcceptedStepFailure {
    AcceptedStepFailure {
        failed_at_millis,
        reason: reason.into(),
        requires_compensation,
    }
}

fn terminal_policy() -> TerminalPolicy {
    let mut required = std::collections::HashSet::new();
    required.insert("create_order".into());
    TerminalPolicy::try_new(
        "order_lifecycle".into(),
        "order_lifecycle/default".into(),
        FailureAuthority::AnyParticipant,
        SuccessCriteria::AllOf(required),
        Duration::from_secs(30),
        Duration::from_secs(10),
        &[],
    )
    .unwrap()
}

#[test]
fn accepted_step_rejects_idle_timeout_after_hard_timeout() {
    let result = AcceptedStepPolicy::try_new(
        Duration::from_millis(300),
        Duration::from_millis(100),
        AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        },
    );

    assert!(result.is_err());
}

#[test]
fn accepted_step_rejects_zero_duration_timeouts() {
    let zero_idle = AcceptedStepPolicy::try_new(
        Duration::ZERO,
        Duration::from_millis(100),
        AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        },
    );
    assert!(zero_idle.is_err());

    let zero_hard = AcceptedStepPolicy::try_new(
        Duration::from_millis(100),
        Duration::ZERO,
        AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        },
    );
    assert!(zero_hard.is_err());
}

#[test]
fn accepted_step_does_not_complete_saga_until_late_completion() {
    let mut actor = HarnessActor::default();
    let ctx = context("create_order", 1);
    let mut resolver = TerminalResolver::new(terminal_policy());
    let execution_id = StepExecutionId::new("effect-1");

    let accepted = accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "order-manager".into(),
        execution_id.clone(),
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    )
    .expect("step should be accepted");

    assert!(matches!(
        accepted,
        SagaChoreographyEvent::StepAccepted {
            ref context,
            ref execution_id,
            ..
        } if context.step_name() == "create_order"
            && execution_id.as_ref() == "effect-1"
    ));
    assert!(
        resolver.ingest(&accepted).is_empty(),
        "accepted step is progress, not completion"
    );

    let completed = actor
        .accepted_step("order_lifecycle", ctx.saga_id(), execution_id)
        .complete(completion(
            1_700_000_000_050,
            b"created",
            b"ignored-completion-input",
            Vec::new(),
        ))
        .expect("authoritative completion should resolve the accepted step");
    assert!(matches!(
        &completed,
        SagaChoreographyEvent::StepCompleted { saga_input, .. }
            if saga_input.as_slice() == b"original-saga-input"
    ));
    assert!(matches!(
        resolver.ingest(&completed).as_slice(),
        [SagaChoreographyEvent::SagaCompleted { .. }]
    ));
}

#[test]
fn accepted_order_timeout_compensates_the_current_step_before_terminal_failure() {
    let ctx = context("create_order", 35);
    let mut actor = HarnessActor::default();
    let mut resolver = TerminalResolver::new(terminal_policy());
    let execution_id = StepExecutionId::new("order-request-35");
    let now = actor.now_millis();
    let accepted = actor
        .accept_step(
            ctx.clone(),
            "order-manager".into(),
            execution_id.clone(),
            AcceptedStepPolicy::try_new(
                Duration::from_millis(25),
                Duration::from_millis(25),
                AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: true,
                },
            )
            .expect("valid policy"),
            Vec::new(),
            b"order-request-35".to_vec(),
            now,
        )
        .expect("order step should be accepted")
        .step_accepted_event();

    assert!(resolver.ingest(&accepted).is_empty());
    std::thread::sleep(Duration::from_millis(40));
    let timeout_events = resolver.poll_timeouts();

    assert!(
        matches!(
            timeout_events.as_slice(),
            [SagaChoreographyEvent::StepFailed { requires_compensation: true, .. },
             SagaChoreographyEvent::CompensationRequested {
                failed_step,
                steps_to_compensate,
                ..
            }] if failed_step.as_ref() == "create_order"
                && steps_to_compensate.as_slice() == [Box::<str>::from("create_order")]
        ),
        "an accepted order step owns possible exchange effects and must compensate itself before the saga can fail: {timeout_events:?}"
    );

    let late_completion = actor
        .accepted_step("order_lifecycle", ctx.saga_id(), execution_id)
        .complete(completion(
            SagaContext::now_millis(),
            b"late-created-order",
            b"ignored-completion-input",
            b"order-request-35",
        ))
        .expect("authoritative completion can race with the compensation request");
    assert!(
        resolver.ingest(&late_completion).is_empty(),
        "a timed-out forward step must not complete the saga after compensation is pending"
    );
    let compensation_completed = SagaChoreographyEvent::CompensationCompleted {
        context: ctx.try_next_step("create_order").unwrap(),
    };
    assert!(matches!(
        resolver.ingest(&compensation_completed).as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));
}

#[test]
fn workflow_owned_order_and_release_wait_for_authoritative_completion() {
    let ctx = context("create_order", 36);
    let started = SagaChoreographyEvent::SagaStarted {
        context: ctx.clone(),
        payload: b"create-order-intent".to_vec(),
    };
    let mut actor = DeferredWorkflowActor::default();
    let mut resolver = TerminalResolver::new(terminal_policy());
    assert!(resolver.ingest(&started).is_empty());

    SagaIngress::sync_workflow(&mut actor, started)
        .detached()
        .on_invalid(|_event| panic!("workflow emitted an invalid transition"))
        .on_emitted(|actor, event| actor.emitted.push(event.clone()))
        .apply();
    let accepted = actor
        .emitted
        .iter()
        .find(|event| matches!(event, SagaChoreographyEvent::StepAccepted { .. }))
        .cloned()
        .expect("workflow should emit StepAccepted instead of premature StepCompleted");
    assert!(matches!(
        accepted,
        SagaChoreographyEvent::StepAccepted {
            compensation_available: true,
            ..
        }
    ));
    assert!(resolver.ingest(&accepted).is_empty());

    std::thread::sleep(Duration::from_millis(3));
    let timeout_events = resolver.poll_timeouts();
    // The resolver now publishes the authoritative timeout disposition before
    // requesting undo. A compensating failure must still retain accepted ownership.
    let [step_failed, compensation_requested] = timeout_events.as_slice() else {
        panic!("accepted order timeout must request its own compensation: {timeout_events:?}");
    };
    assert!(matches!(
        step_failed,
        SagaChoreographyEvent::StepFailed {
            requires_compensation: true,
            ..
        }
    ));
    SagaIngress::sync_workflow(&mut actor, step_failed.clone())
        .detached()
        .on_invalid(|_event| panic!("timeout disposition emitted an invalid transition"))
        .on_emitted(|actor, event| actor.emitted.push(event.clone()))
        .apply();
    assert!(matches!(
        compensation_requested,
        SagaChoreographyEvent::CompensationRequested {
            steps_to_compensate,
            ..
        } if steps_to_compensate.as_slice() == [Box::<str>::from("create_order")]
    ));

    SagaIngress::sync_workflow(&mut actor, compensation_requested.clone())
        .detached()
        .on_invalid(|_event| panic!("compensation emitted an invalid transition"))
        .on_emitted(|actor, event| actor.emitted.push(event.clone()))
        .apply();
    let compensation_accepted = actor
        .emitted
        .iter()
        .find(|event| matches!(event, SagaChoreographyEvent::CompensationAccepted { .. }))
        .cloned()
        .expect("exchange release should remain pending until authoritative completion");
    assert!(resolver.ingest(&compensation_accepted).is_empty());

    let compensation_completed = actor
        .accepted_compensation(
            "order_lifecycle",
            ctx.saga_id(),
            StepExecutionId::new("cancel-order-request-36"),
        )
        .complete_workflow(AcceptedCompensationCompletion {
            completed_at_millis: SagaContext::now_millis(),
        })
        .expect("authoritative release should resolve the accepted compensation");
    assert_eq!(actor.compensation_completed_hooks, 1);
    let terminal = resolver.ingest(&compensation_completed);
    assert!(matches!(
        terminal.as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));
}

#[test]
fn accept_failure_on_run_identity_append_leaves_no_accepted_metadata() {
    let mut actor = FailingJournalActor::fail_on_append(1);
    let ctx = context("create_order", 30);

    assert!(matches!(
        accept_workflow_step(
            &mut actor,
            ctx.clone(),
            "order-manager".into(),
            StepExecutionId::new("effect-start-fail"),
            policy(AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: false,
            }),
        ),
        Err(AcceptedStepError::Durability { .. })
    ));
    assert_eq!(actor.saga.accepted_workflow_step_count(), 0);
    // Atomic accept batch failed before committing any run/start/accepted rows;
    // accept_workflow_step_at fails closed by persisting run header + quarantine + tombstone.
    let entries = actor
        .saga
        .store()
        .read_for_saga_type("order_lifecycle", ctx.saga_id())
        .expect("journal read should succeed");
    assert!(matches!(
        entries.as_slice(),
        [
            JournalEntry {
                event: ParticipantEvent::ParticipantRunRecorded { .. },
                ..
            },
            JournalEntry {
                event: ParticipantEvent::Quarantined { .. },
                ..
            },
            JournalEntry {
                event: ParticipantEvent::ParticipantTerminalRecorded {
                    outcome: ParticipantTerminalKind::Quarantined,
                    ..
                },
                ..
            }
        ]
    ));
}

#[test]
fn accept_failure_on_metadata_append_does_not_orphan_accepted_metadata() {
    // Atomic batch writes run identity, forward intent, and accepted metadata together.
    let mut actor = FailingJournalActor::fail_on_append(3);
    let ctx = context("create_order", 31);

    assert!(matches!(
        accept_workflow_step(
            &mut actor,
            ctx.clone(),
            "order-manager".into(),
            StepExecutionId::new("effect-metadata-fail"),
            policy(AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: false,
            }),
        ),
        Err(AcceptedStepError::Durability { .. })
    ));
    assert_eq!(actor.saga.accepted_workflow_step_count(), 0);
    let entries = actor
        .saga
        .store()
        .read_for_saga_type("order_lifecycle", ctx.saga_id())
        .expect("journal read should succeed");
    assert!(matches!(
        entries.as_slice(),
        [
            JournalEntry {
                event: ParticipantEvent::ParticipantRunRecorded { .. },
                ..
            },
            JournalEntry {
                event: ParticipantEvent::Quarantined { .. },
                ..
            },
            JournalEntry {
                event: ParticipantEvent::ParticipantTerminalRecorded {
                    outcome: ParticipantTerminalKind::Quarantined,
                    ..
                },
                ..
            }
        ]
    ));
    assert!(
        !entries
            .iter()
            .any(|entry| matches!(entry.event, ParticipantEvent::AcceptedStepRecorded { .. }))
    );
}

#[test]
fn accepted_completion_append_failure_preserves_evidence_without_reopening_success() {
    let mut actor = FailingJournalActor::fail_on_append(4);
    let ctx = context("create_order", 32);
    let execution_id = StepExecutionId::new("effect-complete-retry");
    accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "order-manager".into(),
        execution_id.clone(),
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    )
    .expect("accept should journal start and metadata");

    assert!(matches!(
        actor
            .accepted_step("order_lifecycle", ctx.saga_id(), execution_id.clone())
            .complete(completion(1_700_000_000_060, b"created", b"input", b"undo")),
        Err(AcceptedStepError::Durability { .. })
    ));
    // Quarantining after a failed result write clears volatile accepted ownership (PB-04.4)
    // while retaining the durable AcceptedStepRecorded row for late-evidence retention.
    assert_eq!(actor.saga.accepted_workflow_step_count(), 0);
    assert_eq!(actor.saga.resolved_workflow_step_count(), 0);

    let retry = actor
        .accepted_step("order_lifecycle", ctx.saga_id(), execution_id)
        .complete(completion(1_700_000_000_070, b"created", b"input", b"undo"))
        .expect("late authoritative evidence should remain retainable");
    assert!(matches!(
        retry,
        SagaChoreographyEvent::SagaQuarantined { .. }
    ));
    assert_eq!(actor.saga.accepted_workflow_step_count(), 0);
    assert_eq!(actor.saga.resolved_workflow_step_count(), 0);
    assert!(
        actor
            .saga
            .store()
            .read_for_saga_type("order_lifecycle", ctx.saga_id())
            .unwrap()
            .iter()
            .any(|entry| matches!(
                &entry.event,
                ParticipantEvent::ParticipantReconciliationEvidence { compensation_data, .. }
                    if compensation_data == b"undo"
            ))
    );
}

#[test]
fn accepted_step_metadata_persistence_failure_quarantines_external_effect() {
    // Run identity + execution intent precede accepted metadata.
    let mut actor = FailingJournalActor::fail_on_append(4);
    let ctx = context("create_order", 42);
    let mut emitted = Vec::new();

    SagaIngress::sync_participant(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: b"create-order-input".to_vec(),
        },
    )
    .detached()
    .on_emitted(|_actor, event| emitted.push(event.clone()))
    .apply();

    assert!(matches!(
        emitted.as_slice(),
        [SagaChoreographyEvent::StepStarted { .. }, SagaChoreographyEvent::SagaQuarantined {
            reason,
            step,
            participant_id,
            ..
        }] if reason.contains("accepted step persistence failed")
            && step.as_ref() == "create_order"
            && participant_id.as_ref() == "create_order"
    ));
    assert!(matches!(
        actor
            .saga
            .saga_state_for_type("order_lifecycle", ctx.saga_id()),
        Some(SagaStateEntry::Quarantined(_))
    ));
    let journal = actor
        .saga
        .store()
        .read_for_saga_type("order_lifecycle", ctx.saga_id())
        .expect("quarantine evidence should remain readable");
    assert!(matches!(
        journal.last().map(|entry| &entry.event),
        Some(ParticipantEvent::ParticipantTerminalRecorded { reason, outcome, .. })
            if reason.contains("accepted step metadata persistence failed")
                && *outcome == ParticipantTerminalKind::Quarantined
    ));
}

#[test]
fn accepted_failure_append_failure_keeps_step_pending_for_retry() {
    let mut actor = FailingJournalActor::fail_on_append(4);
    let ctx = context("create_order", 33);
    let execution_id = StepExecutionId::new("effect-fail-retry");
    accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "order-manager".into(),
        execution_id.clone(),
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    )
    .expect("accept should journal start and metadata");

    assert!(matches!(
        actor
            .accepted_step("order_lifecycle", ctx.saga_id(), execution_id.clone())
            .fail(failure(1_700_000_000_060, "dispatch failed", false)),
        Err(AcceptedStepError::Durability { .. })
    ));
    assert_eq!(actor.saga.accepted_workflow_step_count(), 1);
    assert_eq!(actor.saga.resolved_workflow_step_count(), 0);

    actor
        .accepted_step("order_lifecycle", ctx.saga_id(), execution_id)
        .fail(failure(1_700_000_000_070, "dispatch failed", false))
        .expect("retry should append terminal record and fail");
    assert_eq!(actor.saga.accepted_workflow_step_count(), 0);
    assert_eq!(actor.saga.resolved_workflow_step_count(), 1);
}

#[test]
fn compensating_failure_tombstones_forward_execution_but_keeps_compensation_data() {
    let mut actor = HarnessActor::default();
    let ctx = context("create_order", 38);
    let execution_id = StepExecutionId::new("effect-38");
    let now = actor.now_millis();
    actor
        .accept_step(
            ctx.clone(),
            "order-manager".into(),
            execution_id.clone(),
            policy(AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: true,
            }),
            b"create-order-input".to_vec(),
            b"cancel-order-38".to_vec(),
            now,
        )
        .expect("step should be accepted");

    actor
        .accepted_step("order_lifecycle", ctx.saga_id(), execution_id.clone())
        .fail(failure(
            1_700_000_000_080,
            "authoritative create failure",
            true,
        ))
        .expect("compensating failure should resolve the forward execution");

    assert_eq!(actor.saga.accepted_workflow_step_count(), 1);
    assert_eq!(actor.saga.resolved_workflow_step_count(), 1);
    assert_eq!(
        actor
            .saga
            .accepted_step_for_type("order_lifecycle", ctx.saga_id())
            .expect("compensation data must remain available")
            .compensation_data,
        b"cancel-order-38"
    );
    assert!(matches!(
        actor
            .accepted_step("order_lifecycle", ctx.saga_id(), execution_id)
            .complete(completion(
                1_700_000_000_090,
                b"stale-success",
                b"create-order-input",
                b"cancel-order-38",
            )),
        Ok(SagaChoreographyEvent::SagaQuarantined { .. })
    ));
}

#[test]
fn live_accepted_step_replays_its_exact_deadline_policy_after_restart() {
    let journal = Arc::new(InMemoryParticipantStore::new());
    let mut actor = RestartedHarnessActor::new(journal.clone());
    let ctx = context("create_order", 42);
    let now = actor.now_millis();
    let accepted = actor
        .accept_step(
            ctx.clone(),
            "order-manager".into(),
            StepExecutionId::new("effect-42"),
            AcceptedStepPolicy::try_new(
                Duration::from_secs(60),
                Duration::from_secs(120),
                AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: true,
                },
            )
            .expect("valid policy"),
            b"create-order-input".to_vec(),
            b"cancel-order-42".to_vec(),
            now,
        )
        .expect("step should be accepted before restart")
        .step_accepted_event();
    let SagaChoreographyEvent::StepAccepted {
        deadline_at_millis,
        hard_deadline_at_millis,
        ..
    } = accepted
    else {
        panic!("expected accepted step event");
    };

    let mut recovery_support = SagaParticipantSupport::new(journal.clone());
    let recovery_events = recover_participant_startup_for_saga_type(
        &mut recovery_support,
        "create_order",
        "order_lifecycle",
    )
    .expect("live accepted step should recover");
    assert!(matches!(
        recovery_events.as_slice(),
        [SagaChoreographyEvent::StepAccepted {
            context,
            execution_id,
            deadline_at_millis: replayed_deadline,
            hard_deadline_at_millis: replayed_hard_deadline,
            timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: true,
            },
            compensation_available: true,
            ..
        }] if context.saga_id() == ctx.saga_id()
            && execution_id.as_ref() == "effect-42"
            && *replayed_deadline == deadline_at_millis
            && *replayed_hard_deadline == hard_deadline_at_millis
    ));
}

#[test]
fn compensating_failure_restart_keeps_forward_execution_tombstoned() {
    let journal = Arc::new(InMemoryParticipantStore::new());
    let mut actor = RestartedHarnessActor::new(journal.clone());
    let ctx = context("create_order", 39);
    let execution_id = StepExecutionId::new("effect-39");
    let now = actor.now_millis();
    actor
        .accept_step(
            ctx.clone(),
            "order-manager".into(),
            execution_id.clone(),
            policy(AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: true,
            }),
            b"create-order-input".to_vec(),
            b"cancel-order-39".to_vec(),
            now,
        )
        .expect("step should be accepted before restart");
    actor
        .accepted_step("order_lifecycle", ctx.saga_id(), execution_id.clone())
        .fail(failure(
            1_700_000_000_100,
            "authoritative create failure",
            true,
        ))
        .expect("compensating failure should be durable");
    drop(actor);

    let mut reopened = RestartedHarnessActor::new(journal);
    let recovery_events = recover_participant_startup_for_saga_type(
        reopened.saga_support_mut(),
        "create_order",
        "order_lifecycle",
    )
    .expect("compensating failure should recover");
    assert!(matches!(
        recovery_events.as_slice(),
        [SagaChoreographyEvent::StepAccepted {
            timeouts_enabled: false,
            ..
        }, SagaChoreographyEvent::StepFailed {
            context,
            error,
            requires_compensation: true,
            ..
        }] if context.step_name() == "create_order"
            && error.as_ref() == "authoritative create failure"
    ));
    let mut restarted_resolver = TerminalResolver::new(terminal_policy());
    let mut resolver_events = Vec::new();
    for event in &recovery_events {
        resolver_events.extend(restarted_resolver.ingest(event));
    }
    assert!(matches!(
        resolver_events.as_slice(),
        [SagaChoreographyEvent::CompensationRequested {
            steps_to_compensate,
            ..
        }] if steps_to_compensate.as_slice() == [Box::<str>::from("create_order")]
    ));

    assert_eq!(reopened.saga.accepted_workflow_step_count(), 1);
    assert_eq!(reopened.saga.resolved_workflow_step_count(), 1);
    assert_eq!(
        reopened
            .saga
            .accepted_step_for_type("order_lifecycle", ctx.saga_id())
            .expect("compensation data must recover")
            .compensation_data,
        b"cancel-order-39"
    );
    assert!(matches!(
        reopened
            .accepted_step("order_lifecycle", ctx.saga_id(), execution_id)
            .complete(completion(
                1_700_000_000_110,
                b"stale-success",
                b"create-order-input",
                b"cancel-order-39",
            )),
        Ok(SagaChoreographyEvent::SagaQuarantined { .. })
    ));
}

#[test]
fn accepted_timeout_append_failure_keeps_step_pending_for_retry() {
    let mut actor = FailingJournalActor::fail_on_append(4);
    let ctx = context("create_order", 34);
    let accepted = accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "order-manager".into(),
        StepExecutionId::new("effect-timeout-retry"),
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    )
    .expect("accept should journal start and metadata");
    let SagaChoreographyEvent::StepAccepted {
        deadline_at_millis, ..
    } = accepted
    else {
        panic!("expected accepted step");
    };

    assert!(
        actor
            .poll_accepted_step_timeouts(deadline_at_millis + 1)
            .is_empty(),
        "timeout event must not publish when terminal append fails"
    );
    assert_eq!(actor.saga.accepted_workflow_step_count(), 1);
    assert_eq!(actor.saga.resolved_workflow_step_count(), 0);

    let timed_out = actor.poll_accepted_step_timeouts(deadline_at_millis + 2);
    assert!(matches!(
        timed_out.as_slice(),
        [SagaChoreographyEvent::StepFailed { error, .. }]
            if error.contains("accepted step idle timeout")
    ));
    assert_eq!(actor.saga.accepted_workflow_step_count(), 0);
    assert_eq!(actor.saga.resolved_workflow_step_count(), 1);
}

#[test]
fn accepted_step_uses_actor_clock_for_context_and_deadlines() {
    let mut actor = HarnessActor::default();
    let ctx = context("create_order", 20).with_event_timestamp_millis(1);

    let accepted = accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "order-manager".into(),
        StepExecutionId::new("effect-20"),
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    )
    .expect("step should be accepted");

    let SagaChoreographyEvent::StepAccepted {
        context,
        deadline_at_millis,
        hard_deadline_at_millis,
        ..
    } = accepted
    else {
        panic!("expected step accepted event");
    };

    assert!(
        context.event_timestamp_millis() > ctx.event_timestamp_millis(),
        "acceptance timestamp must come from participant local time"
    );
    assert_eq!(
        deadline_at_millis,
        context.event_timestamp_millis() + Duration::from_millis(100).as_millis() as u64
    );
    assert_eq!(
        hard_deadline_at_millis,
        context.event_timestamp_millis() + Duration::from_millis(250).as_millis() as u64
    );
}

#[test]
fn volatile_run_tracking_reset_cannot_reaccept_durably_recorded_execution() {
    let journal = Arc::new(InMemoryParticipantStore::new());
    let mut actor = RestartedHarnessActor::new(journal.clone());
    let ctx = context("create_order", 22);
    let execution_id = StepExecutionId::new("effect-22");

    accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "order-manager".into(),
        execution_id.clone(),
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    )
    .expect("first run should accept step");

    let failed = actor
        .accepted_step("order_lifecycle", ctx.saga_id(), execution_id.clone())
        .fail(failure(
            1_700_000_000_175,
            "late participant failure",
            false,
        ))
        .expect("first run should resolve step");
    assert!(matches!(failed, SagaChoreographyEvent::StepFailed { .. }));

    drop(actor);
    let mut reopened = RestartedHarnessActor::new(journal);

    let accepted_again = accept_workflow_step(
        &mut reopened,
        ctx,
        "order-manager".into(),
        execution_id,
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    );
    assert!(
        matches!(accepted_again, Err(AcceptedStepError::Durability { .. })),
        "losing volatile maps must not remove the current run's execution fence"
    );
}

#[test]
fn accepted_step_can_complete_after_participant_restart() {
    let journal = Arc::new(InMemoryParticipantStore::new());
    let mut actor = RestartedHarnessActor::new(journal.clone());
    let ctx = context("create_order", 23);
    let execution_id = StepExecutionId::new("effect-23");

    accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "order-manager".into(),
        execution_id.clone(),
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    )
    .expect("step should be accepted before restart");

    let mut reopened = RestartedHarnessActor::new(journal);
    recover_participant_startup_for_saga_type(
        reopened.saga_support_mut(),
        "create_order",
        "order_lifecycle",
    )
    .expect("accepted step metadata should recover");

    let completed = reopened
        .accepted_step("order_lifecycle", ctx.saga_id(), execution_id)
        .complete(completion(
            1_700_000_000_230,
            b"created-after-restart",
            b"input",
            Vec::new(),
        ))
        .expect("recovered accepted step should complete after restart");
    assert!(matches!(
        completed,
        SagaChoreographyEvent::StepCompleted {
            ref context,
            ref output,
            ..
        } if context.saga_id() == ctx.saga_id()
            && context.event_timestamp_millis() == 1_700_000_000_230
            && output == b"created-after-restart"
    ));
}

#[test]
fn accepted_compensation_can_complete_after_participant_restart() {
    let journal = Arc::new(InMemoryParticipantStore::new());
    let ctx = context("create_order", 37);
    let execution_id = StepExecutionId::new("cancel-order-request-37");
    let accepted_at_millis = SagaContext::now_millis();
    journal
        .append_for_run(
            &ctx,
            ParticipantEvent::CompensationRequestRecorded {
                context: ctx.clone(),
                failed_step: "create_order".into(),
                reason: "authoritative create failure".into(),
                failure: icanact_saga_choreography::SagaFailureDetails::new(
                    "create_order",
                    "order-manager",
                    Some("exchange_rejected".into()),
                    "authoritative create failure",
                    accepted_at_millis,
                ),
                steps_to_compensate: vec!["create_order".into()],
                requested_at_millis: accepted_at_millis,
            },
        )
        .expect("compensation request should be durable before restart");
    journal
        .append_for_run(
            &ctx,
            ParticipantEvent::AcceptedCompensationRecorded {
                context: ctx.clone(),
                participant_id: "order-manager".into(),
                execution_id: execution_id.clone(),
                saga_input: b"original-order-saga-input".to_vec(),
                compensation_data: b"req-order-37".to_vec(),
                idle_timeout_millis: 5_000,
                hard_timeout_millis: 10_000,
                accepted_at_millis,
                deadline_at_millis: accepted_at_millis + 5_000,
                hard_deadline_at_millis: accepted_at_millis + 10_000,
            },
        )
        .expect("accepted compensation should be durable before restart");

    let mut reopened = RestartedHarnessActor::new(journal);
    let recovery_events = recover_participant_startup_for_saga_type(
        reopened.saga_support_mut(),
        "create_order",
        "order_lifecycle",
    )
    .expect("accepted compensation lifecycle should recover");
    assert!(matches!(
        recovery_events.as_slice(),
        [SagaChoreographyEvent::CompensationRequested { steps_to_compensate, .. }, SagaChoreographyEvent::CompensationAccepted { .. }]
            if steps_to_compensate.as_slice() == [Box::<str>::from("create_order")]
    ));
    let mut restarted_resolver = TerminalResolver::new(terminal_policy());
    for event in &recovery_events {
        assert!(restarted_resolver.ingest(event).is_empty());
    }

    assert_eq!(reopened.saga.accepted_workflow_compensation_count(), 1);
    let recovered = reopened
        .saga
        .accepted_compensation_for_type("order_lifecycle", ctx.saga_id())
        .expect("accepted compensation recovery projection should exist");
    assert_eq!(
        recovered.saga_input, b"original-order-saga-input",
        "the native accepted-compensation journal must preserve the original workflow input needed to rebuild participant projections"
    );
    assert_eq!(
        recovered.compensation_data, b"req-order-37",
        "the native accepted-compensation journal must preserve the exact compensation input"
    );

    let completed = reopened
        .accepted_compensation("order_lifecycle", ctx.saga_id(), execution_id)
        .complete_workflow(AcceptedCompensationCompletion {
            completed_at_millis: accepted_at_millis + 100,
        })
        .expect("authoritative release should resolve after restart");
    assert!(matches!(
        &completed,
        SagaChoreographyEvent::CompensationCompleted { context }
            if context.saga_id() == ctx.saga_id()
    ));
    assert!(matches!(
        restarted_resolver.ingest(&completed).as_slice(),
        [SagaChoreographyEvent::SagaFailed {
            failure: Some(failure),
            ..
        }] if failure.step_name.as_ref() == "create_order"
            && failure.participant_id.as_ref() == "order-manager"
            && failure.error_code.as_deref() == Some("exchange_rejected")
            && failure.error_message.as_ref() == "authoritative create failure"
            && failure.at_millis == accepted_at_millis
    ));
}

#[test]
fn unstarted_compensation_request_replays_without_erasing_its_ingress_marker() {
    let journal = Arc::new(InMemoryParticipantStore::new());
    let ctx = context("create_order", 43);
    journal
        .append_for_run(
            &ctx,
            ParticipantEvent::ParticipantRunRecorded {
                saga_type: ctx.saga_type().into(),
                saga_started_at_millis: ctx.saga_started_at_millis(),
                recorded_at_millis: ctx.saga_started_at_millis(),
            },
        )
        .unwrap();
    journal
        .append_for_run(
            &ctx,
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 1_700_000_000_050,
            },
        )
        .expect("forward execution start should persist");
    journal
        .append_for_run(
            &ctx,
            ParticipantEvent::ParticipantForwardOutcomeRecorded {
                outcome: ParticipantForwardOutcome {
                    context: ctx.clone(),
                    output: b"created-order".to_vec(),
                    saga_input: b"original-order-input".to_vec(),
                    compensation_data: b"cancel-order-43".to_vec(),
                    effect: None,
                    receipt: None,
                    recorded_at_millis: 1_700_000_000_090,
                },
            },
        )
        .expect("forward effect and compensation payload should persist");
    let resolver_context = SagaContext::try_from_parts(
        ctx.saga_id(),
        ctx.saga_type(),
        TERMINAL_RESOLVER_STEP,
        ctx.correlation_id(),
        ctx.causation_id(),
        ctx.trace_id(),
        ctx.step_index(),
        ctx.attempt(),
        ctx.initiator_peer_id(),
        ctx.saga_started_at_millis(),
        ctx.event_timestamp_millis(),
    )
    .unwrap();
    let request = ParticipantEvent::CompensationRequestRecorded {
        context: resolver_context.clone(),
        failed_step: "create_order".into(),
        reason: "authoritative create failure".into(),
        failure: icanact_saga_choreography::SagaFailureDetails::new(
            "create_order",
            "order-manager",
            Some("exchange_rejected".into()),
            "authoritative create failure",
            1_700_000_000_100,
        ),
        steps_to_compensate: vec!["create_order".into()],
        requested_at_millis: 1_700_000_000_100,
    };
    journal
        .append_for_run(&resolver_context, request)
        .expect("compensation request should persist");
    let dedupe_key = format!(
        "{}:{}:compensation_requested:{}:{}",
        resolver_context.trace_id(),
        resolver_context.saga_started_at_millis(),
        resolver_context.step_name(),
        "create_order"
    );
    journal
        .mark_processed_for_run(&resolver_context, &dedupe_key)
        .expect("original ingress should be marked");

    let mut recovery_support = SagaParticipantSupport::new(journal.clone());
    let recovery_events = recover_participant_startup_for_saga_type(
        &mut recovery_support,
        "create_order",
        "order_lifecycle",
    )
    .expect("unstarted compensation request should recover");
    assert!(matches!(
        recovery_events.as_slice(),
        [SagaChoreographyEvent::CompensationRequested { context, .. }]
            if context.saga_id() == ctx.saga_id()
    ));
    assert!(
        !journal
            .check_and_mark_for_run(&resolver_context, &dedupe_key)
            .expect("ingress marker should remain readable"),
        "recovery uses durable compensation intent, not deletion of an ingress marker"
    );

    let mut replay_actor = FailingJournalActor::fail_on_append(usize::MAX);
    replay_actor
        .saga
        .store()
        .inner
        .append_batch_for_run(
            &ctx,
            journal
                .read_for_saga_type("order_lifecycle", ctx.saga_id())
                .unwrap()
                .into_iter()
                .map(|row| row.event)
                .collect(),
        )
        .unwrap();
    replay_actor
        .saga
        .store()
        .mark_processed_for_run(&resolver_context, &dedupe_key)
        .unwrap();
    recover_participant_startup_for_saga_type(
        &mut replay_actor.saga,
        "create_order",
        "order_lifecycle",
    )
    .unwrap();
    let mut replayed = Vec::new();
    for _ in 0..2 {
        SagaIngress::sync_participant(&mut replay_actor, recovery_events[0].clone())
            .detached()
            .on_emitted(|_actor, event| replayed.push(event.clone()))
            .apply();
    }
    assert!(
        replayed
            .iter()
            .any(|event| matches!(event, SagaChoreographyEvent::CompensationCompleted { .. })),
        "{replayed:?}"
    );
    let rows = replay_actor
        .saga
        .store()
        .read_for_saga_type("order_lifecycle", ctx.saga_id())
        .unwrap();
    assert_eq!(
        rows.iter()
            .filter(|row| matches!(row.event, ParticipantEvent::CompensationStarted { .. }))
            .count(),
        1,
        "normal replay performs the physical undo only once despite the old marker"
    );

    let mut support = SagaParticipantSupport::new(journal);
    recover_participant_startup_for_saga_type(&mut support, "create_order", "order_lifecycle")
        .expect("compensable state should rehydrate before request replay");
    assert!(matches!(
        support.saga_state_for_type("order_lifecycle", ctx.saga_id()),
        Some(SagaStateEntry::Completed(state))
            if state.step_name() == "create_order"
                && state.state().compensation_data() == b"cancel-order-43"
    ));

    support
        .store()
        .append_for_run(
            &ctx,
            ParticipantEvent::CompensationStarted {
                attempt: 1,
                started_at_millis: 1_700_000_000_110,
            },
        )
        .expect("compensation start should persist");
    support
        .store()
        .mark_processed_for_run(&resolver_context, &dedupe_key)
        .expect("started request should remain deduped");
    let after_start =
        recover_participant_startup_for_saga_type(&mut support, "create_order", "order_lifecycle")
            .expect("started compensation recovery should classify");
    assert!(
        matches!(after_start.as_slice(), [SagaChoreographyEvent::SagaQuarantined { context, .. }]
        if context.saga_started_at_millis() == ctx.saga_started_at_millis()),
        "unknown undo outcome must be visible: {after_start:?}"
    );
    assert!(
        support
            .store()
            .check_and_mark_for_run(&resolver_context, &dedupe_key)
            .map(|fresh| !fresh)
            .expect("started dedupe key should remain readable")
    );
}

#[test]
fn completed_accepted_compensation_replays_terminal_resolution_after_restart() {
    let journal = InMemoryParticipantStore::new();
    let ctx = context("create_order", 44);
    let accepted_at_millis = 1_700_000_000_200;
    journal
        .append_for_run(
            &ctx,
            ParticipantEvent::CompensationRequestRecorded {
                context: ctx.clone(),
                failed_step: "create_order".into(),
                reason: "authoritative create failure".into(),
                failure: icanact_saga_choreography::SagaFailureDetails::new(
                    "create_order",
                    "order-manager",
                    Some("exchange_rejected".into()),
                    "authoritative create failure",
                    accepted_at_millis - 10,
                ),
                steps_to_compensate: vec!["create_order".into()],
                requested_at_millis: accepted_at_millis - 10,
            },
        )
        .expect("compensation request should persist");
    journal
        .append_for_run(
            &ctx,
            ParticipantEvent::AcceptedCompensationRecorded {
                context: ctx.clone(),
                participant_id: "order-manager".into(),
                execution_id: StepExecutionId::new("cancel-44"),
                saga_input: Vec::new(),
                compensation_data: Vec::new(),
                idle_timeout_millis: 5_000,
                hard_timeout_millis: 10_000,
                accepted_at_millis,
                deadline_at_millis: accepted_at_millis + 5_000,
                hard_deadline_at_millis: accepted_at_millis + 10_000,
            },
        )
        .expect("accepted compensation should persist");
    journal
        .append_for_run(
            &ctx,
            ParticipantEvent::CompensationCompleted {
                completed_at_millis: accepted_at_millis + 100,
            },
        )
        .expect("authoritative compensation completion should persist");

    let mut recovery_support = SagaParticipantSupport::new(journal);
    let recovery_events = recover_participant_startup_for_saga_type(
        &mut recovery_support,
        "create_order",
        "order_lifecycle",
    )
    .expect("completed accepted compensation should recover");
    assert!(matches!(
        recovery_events.as_slice(),
        [SagaChoreographyEvent::CompensationRequested { .. }, SagaChoreographyEvent::CompensationCompleted { context }]
            if context.saga_id() == ctx.saga_id()
                && context.event_timestamp_millis() == accepted_at_millis + 100
    ));
    let mut resolver = TerminalResolver::new(terminal_policy());
    assert!(resolver.ingest(&recovery_events[0]).is_empty());
    assert!(matches!(
        resolver.ingest(&recovery_events[1]).as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));
}

#[test]
fn accepted_compensation_failure_leaves_no_compensating_state() {
    for is_ambiguous in [false, true] {
        let mut actor = HarnessActor::default();
        let ctx = context("create_order", if is_ambiguous { 41 } else { 40 });
        let execution_id = StepExecutionId::new(if is_ambiguous {
            "cancel-order-request-41"
        } else {
            "cancel-order-request-40"
        });
        let accepted_at_millis = SagaContext::now_millis();
        actor
            .saga
            .store()
            .append_for_run(
                &ctx,
                ParticipantEvent::CompensationRequestRecorded {
                    context: ctx.clone(),
                    failed_step: "create_order".into(),
                    reason: "create failed".into(),
                    failure: icanact_saga_choreography::SagaFailureDetails::new(
                        "create_order",
                        "order-manager",
                        Some("exchange_rejected".into()),
                        "create failed",
                        accepted_at_millis - 10,
                    ),
                    steps_to_compensate: vec!["create_order".into()],
                    requested_at_millis: accepted_at_millis - 10,
                },
            )
            .expect("compensation request should persist");
        actor
            .saga
            .store()
            .append_for_run(
                &ctx,
                ParticipantEvent::AcceptedCompensationRecorded {
                    context: ctx.clone(),
                    participant_id: "order-manager".into(),
                    execution_id: execution_id.clone(),
                    saga_input: Vec::new(),
                    compensation_data: Vec::new(),
                    idle_timeout_millis: 10_000,
                    hard_timeout_millis: 25_000,
                    accepted_at_millis,
                    deadline_at_millis: accepted_at_millis + 10_000,
                    hard_deadline_at_millis: accepted_at_millis + 25_000,
                },
            )
            .expect("accepted compensation should persist");
        recover_participant_startup_for_saga_type(
            &mut actor.saga,
            "create_order",
            "order_lifecycle",
        )
        .expect("accepted compensation should recover");

        let failed = actor
            .accepted_compensation("order_lifecycle", ctx.saga_id(), execution_id)
            .fail(AcceptedCompensationFailure {
                failed_at_millis: accepted_at_millis + 50,
                reason: "authoritative cancel failure".into(),
                is_ambiguous,
            })
            .expect("accepted compensation failure should resolve");

        if is_ambiguous {
            assert!(matches!(
                failed,
                SagaChoreographyEvent::SagaQuarantined { .. }
            ));
            assert!(matches!(
                actor
                    .saga
                    .saga_state_for_type("order_lifecycle", ctx.saga_id()),
                Some(SagaStateEntry::Quarantined(_))
            ));
        } else {
            assert!(matches!(
                failed,
                SagaChoreographyEvent::CompensationFailed {
                    is_ambiguous: false,
                    ..
                }
            ));
            assert!(matches!(
                actor
                    .saga
                    .saga_state_for_type("order_lifecycle", ctx.saga_id()),
                Some(SagaStateEntry::Failed(_))
            ));
        }
        let journal = actor
            .saga
            .store()
            .read_for_saga_type("order_lifecycle", ctx.saga_id())
            .expect("compensation failure should be durable");
        if is_ambiguous {
            assert!(journal.iter().any(|entry| matches!(
                &entry.event,
                ParticipantEvent::Quarantined { reason, .. }
                    if reason.as_ref() == "authoritative cancel failure"
            )));
            assert!(matches!(
                journal.last().map(|entry| &entry.event),
                Some(ParticipantEvent::ParticipantTerminalRecorded {
                    outcome: ParticipantTerminalKind::Quarantined,
                    reason,
                    ..
                }) if reason.as_ref() == "authoritative cancel failure"
            ));
        } else {
            assert!(matches!(
                journal.last().map(|entry| &entry.event),
                Some(ParticipantEvent::CompensationFailed {
                    error,
                    is_ambiguous: false,
                    ..
                }) if error.as_ref() == "authoritative cancel failure"
            ));
        }
        assert_eq!(actor.saga.accepted_workflow_compensation_count(), 0);

        let recovery_events = recover_participant_startup_for_saga_type(
            &mut actor.saga,
            "create_order",
            "order_lifecycle",
        )
        .expect("accepted compensation failure should recover");
        if is_ambiguous {
            // Unconfirmed quarantine replays as SagaQuarantined (never auto-resolves or
            // retries compensation). Collection alone cannot prove resolver persistence.
            assert!(
                matches!(
                    recovery_events.as_slice(),
                    [SagaChoreographyEvent::SagaQuarantined { reason, .. }]
                        if reason.as_ref() == "authoritative cancel failure"
                ),
                "terminally quarantined ambiguous compensation must only replay quarantine: {recovery_events:?}"
            );
            actor
                .saga
                .store()
                .mark_processed_for_run(&ctx, PANIC_QUARANTINE_PUBLISH_KEY)
                .unwrap();
            let after_ack = recover_participant_startup_for_saga_type(
                &mut actor.saga,
                "create_order",
                "order_lifecycle",
            )
            .expect("acknowledged quarantine recovery should succeed");
            assert!(
                matches!(after_ack.as_slice(), [SagaChoreographyEvent::SagaQuarantined {reason,..}] if reason.as_ref() == "authoritative cancel failure"),
                "a local delivery marker alone cannot suppress quarantine: {after_ack:?}"
            );
        } else {
            assert!(matches!(
                recovery_events.as_slice(),
                [SagaChoreographyEvent::CompensationRequested { .. }, SagaChoreographyEvent::CompensationFailed {
                    error,
                    is_ambiguous: false,
                    ..
                }] if error.as_ref() == "authoritative cancel failure"
            ));
            let mut resolver = TerminalResolver::new(terminal_policy());
            assert!(resolver.ingest(&recovery_events[0]).is_empty());
            let terminal = resolver.ingest(&recovery_events[1]);
            assert!(
                matches!(
                    terminal.as_slice(),
                    [SagaChoreographyEvent::SagaQuarantined { .. }]
                ),
                "failed undo remains unreversed even when failure is definitive"
            );
        }
    }
}

#[test]
fn accepted_step_restart_recovers_refreshed_progress_deadline() {
    let journal = Arc::new(InMemoryParticipantStore::new());
    let mut actor = RestartedHarnessActor::new(journal.clone());
    let ctx = context("create_order", 24);
    let execution_id = StepExecutionId::new("effect-24");

    let accepted = accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "order-manager".into(),
        execution_id.clone(),
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    )
    .expect("step should be accepted before restart");
    let SagaChoreographyEvent::StepAccepted { context, .. } = accepted else {
        panic!("expected accepted step event");
    };
    let accepted_at_millis = context.event_timestamp_millis();

    actor
        .accepted_step("order_lifecycle", ctx.saga_id(), execution_id)
        .progress(accepted_at_millis + 90)
        .expect("progress should refresh deadline before restart");

    let mut reopened = RestartedHarnessActor::new(journal);
    recover_participant_startup_for_saga_type(
        reopened.saga_support_mut(),
        "create_order",
        "order_lifecycle",
    )
    .expect("accepted step metadata should recover");

    assert!(
        reopened
            .poll_accepted_step_timeouts(accepted_at_millis + 180)
            .is_empty(),
        "recovered accepted step must use the refreshed progress deadline"
    );
}

#[test]
fn accepted_step_late_completion_completes_saga_once() {
    let mut actor = HarnessActor::default();
    let ctx = context("create_order", 2);
    let execution_id = StepExecutionId::new("effect-2");
    let mut resolver = TerminalResolver::new(terminal_policy());

    let accepted = accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "order-manager".into(),
        execution_id.clone(),
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    )
    .expect("step should be accepted");
    assert!(resolver.ingest(&accepted).is_empty());

    let completed = actor
        .accepted_step("order_lifecycle", ctx.saga_id(), execution_id.clone())
        .complete(completion(
            1_700_000_000_050,
            b"created",
            b"input",
            Vec::new(),
        ))
        .expect("late completion should resolve accepted step");
    let terminal = resolver.ingest(&completed);

    assert!(matches!(
        completed,
        SagaChoreographyEvent::StepCompleted { .. }
    ));
    assert!(matches!(
        terminal.as_slice(),
        [SagaChoreographyEvent::SagaCompleted { .. }]
    ));
    assert!(matches!(
        actor
            .accepted_step("order_lifecycle", ctx.saga_id(), execution_id)
            .complete(completion(
                1_700_000_000_060,
                b"created-again",
                Vec::new(),
                Vec::new(),
            )),
        Err(AcceptedStepError::AlreadyResolved { .. })
    ));
}

#[test]
fn accepted_step_completion_records_actual_completion_time() {
    let mut actor = HarnessActor::default();
    let ctx = context("create_order", 21);
    let execution_id = StepExecutionId::new("effect-21");
    let completed_at_millis = 1_700_000_000_175;

    accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "order-manager".into(),
        execution_id.clone(),
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    )
    .expect("step should be accepted");

    let completed = actor
        .accepted_step("order_lifecycle", ctx.saga_id(), execution_id)
        .complete(completion(
            completed_at_millis,
            b"created",
            b"input",
            Vec::new(),
        ))
        .expect("late completion should resolve accepted step");
    assert!(matches!(
    completed,
    SagaChoreographyEvent::StepCompleted { ref context, .. }
    if context.event_timestamp_millis() == completed_at_millis
    ));

    let entries = actor
        .saga
        .store()
        .read_for_saga_type("order_lifecycle", ctx.saga_id())
        .expect("journal read should succeed");
    // The single strict proof append carries the actual completion time; no raw
    // result row precedes it for an authoritative accepted completion.
    assert!(entries.iter().any(|entry| {
        matches!(
            &entry.event,
            ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome }
                if outcome.context.event_timestamp_millis() == completed_at_millis
        )
    }));
    assert!(
        !entries
            .iter()
            .any(|entry| matches!(entry.event, ParticipantEvent::StepExecutionCompleted { .. }))
    );
}

#[test]
fn prune_clears_accepted_and_resolved_workflow_step_state() {
    let mut actor = HarnessActor::default();
    let ctx = context("create_order", 23);
    let execution_id = StepExecutionId::new("effect-23");

    accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "order-manager".into(),
        execution_id.clone(),
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    )
    .expect("step should be accepted");
    actor
        .accepted_step("order_lifecycle", ctx.saga_id(), execution_id.clone())
        .complete(completion(
            1_700_000_000_050,
            b"created",
            b"input",
            Vec::new(),
        ))
        .expect("accepted step should complete");

    actor
        .prune_saga_for_type_strict("order_lifecycle", ctx.saga_id())
        .unwrap();

    accept_workflow_step(
        &mut actor,
        ctx,
        "order-manager".into(),
        execution_id,
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    )
    .expect("pruned saga id should be reusable with the same execution id");
}

#[test]
fn duplicate_accept_for_same_saga_is_rejected_without_losing_original_step() {
    let mut actor = HarnessActor::default();
    let ctx = context("create_order", 22);
    let original = StepExecutionId::new("effect-22-a");

    accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "order-manager".into(),
        original.clone(),
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    )
    .expect("first execution should be accepted");
    assert!(matches!(
        accept_workflow_step(
            &mut actor,
            ctx.clone(),
            "order-manager".into(),
            StepExecutionId::new("effect-22-b"),
            policy(AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: false,
            }),
        ),
        Err(AcceptedStepError::Durability { error, .. }) if error.contains("durable intent/evidence")
    ));

    actor
        .accepted_step("order_lifecycle", ctx.saga_id(), original)
        .fail(failure(
            1_700_000_000_060,
            "original execution failed later",
            false,
        ))
        .expect("original execution should remain pending after duplicate rejection");
}

#[test]
fn accepted_step_late_failure_fails_saga_with_authority() {
    let mut actor = HarnessActor::default();
    let ctx = context("create_order", 3);
    let execution_id = StepExecutionId::new("effect-3");
    let mut resolver = TerminalResolver::new(terminal_policy());

    let accepted = accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "order-manager".into(),
        execution_id.clone(),
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    )
    .expect("step should be accepted");
    assert!(resolver.ingest(&accepted).is_empty());

    let failed = actor
        .accepted_step("order_lifecycle", ctx.saga_id(), execution_id)
        .fail(failure(
            1_700_000_000_070,
            "transport dispatch failed",
            false,
        ))
        .expect("late failure should resolve accepted step");
    let terminal = resolver.ingest(&failed);

    assert!(matches!(
            failed,
            SagaChoreographyEvent::StepFailed {
                ref participant_id,
                ref error,
                ..
    } if participant_id.as_ref() == "order-manager"
    && error.contains("transport dispatch failed")
    ));
    assert!(matches!(
    failed,
    SagaChoreographyEvent::StepFailed { ref context, .. }
    if context.event_timestamp_millis() == 1_700_000_000_070
    ));
    assert!(matches!(
    terminal.as_slice(),
    [SagaChoreographyEvent::SagaFailed { failure: Some(details), .. }]
                if details.participant_id.as_ref() == "order-manager"
        ));
}

#[test]
fn accepted_step_timeout_can_quarantine_ambiguous_saga() {
    let mut actor = HarnessActor::default();
    let ctx = context("create_order", 4);
    let mut resolver = TerminalResolver::new(terminal_policy());

    let accepted = accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "order-manager".into(),
        StepExecutionId::new("effect-4"),
        policy(AcceptedStepTimeoutOutcome::QuarantineSaga),
    )
    .expect("step should be accepted");
    let SagaChoreographyEvent::StepAccepted {
        deadline_at_millis, ..
    } = &accepted
    else {
        panic!("expected accepted step");
    };
    assert!(resolver.ingest(&accepted).is_empty());

    let timed_out_at_millis = deadline_at_millis + 1;
    let timed_out = actor.poll_accepted_step_timeouts(timed_out_at_millis);

    assert!(matches!(
                timed_out.as_slice(),
        [SagaChoreographyEvent::SagaQuarantined {
        context,
        reason,
        participant_id,
    ..
    }] if context.event_timestamp_millis() == timed_out_at_millis
    && reason.contains("accepted step idle timeout")
    && participant_id.as_ref() == "order-manager"
    ));
}

#[test]
fn accepted_step_progress_extends_idle_deadline_but_not_hard_deadline() {
    let mut actor = HarnessActor::default();
    let ctx = context("create_order", 5);
    let execution_id = StepExecutionId::new("effect-5");
    let mut resolver = TerminalResolver::new(
        TerminalPolicy::try_new(
            "order_lifecycle".into(),
            "order_lifecycle/stalled-test".into(),
            FailureAuthority::AnyParticipant,
            SuccessCriteria::AllOf(["create_order".into()].into()),
            Duration::from_secs(30),
            Duration::from_millis(100),
            &[],
        )
        .unwrap(),
    );

    let accepted = accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "order-manager".into(),
        execution_id.clone(),
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    )
    .expect("step should be accepted");
    let SagaChoreographyEvent::StepAccepted {
        context,
        hard_deadline_at_millis,
        ..
    } = &accepted
    else {
        panic!("expected accepted step");
    };
    let accepted_at_millis = context.event_timestamp_millis();
    assert!(resolver.ingest(&accepted).is_empty());

    let progress = actor
        .accepted_step("order_lifecycle", ctx.saga_id(), execution_id.clone())
        .progress(accepted_at_millis + 90)
        .expect("progress should extend idle deadline");
    assert!(matches!(
        progress,
        SagaChoreographyEvent::StepAccepted {
            ref context,
            ref execution_id,
            deadline_at_millis,
            ..
        } if context.event_timestamp_millis() == accepted_at_millis + 90
            && execution_id.as_ref() == "effect-5"
            && deadline_at_millis > accepted_at_millis + 180
    ));
    assert!(resolver.ingest(&progress).is_empty());
    assert!(
        actor
            .poll_accepted_step_timeouts(accepted_at_millis + 180)
            .is_empty(),
        "idle timeout should be refreshed by progress"
    );

    let hard_timed_out_at_millis = hard_deadline_at_millis + 1;
    let hard_timed_out = actor.poll_accepted_step_timeouts(hard_timed_out_at_millis);
    assert!(matches!(
    hard_timed_out.as_slice(),
    [SagaChoreographyEvent::StepFailed { context, error, .. }]
    if context.event_timestamp_millis() == hard_timed_out_at_millis
    && error.contains("accepted step hard timeout")
    ));
    assert!(matches!(
        actor
            .accepted_step("order_lifecycle", ctx.saga_id(), execution_id)
            .complete(completion(
                1_700_000_000_260,
                b"too-late",
                Vec::new(),
                Vec::new()
            )),
        Ok(SagaChoreographyEvent::SagaQuarantined { .. })
    ));
}

#[test]
fn resolver_timeout_step_failure_blocks_late_accepted_completion() {
    let mut actor = DeferredWorkflowActor::default();
    actor.saga.attach_bus(SagaChoreographyBus::new()).unwrap();
    let ctx = context("create_order", 7);
    let execution_id = StepExecutionId::new("effect-7");

    let accepted = accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "order-manager".into(),
        execution_id.clone(),
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    )
    .expect("step should be accepted");
    if !matches!(accepted, SagaChoreographyEvent::StepAccepted { .. }) {
        panic!("expected accepted step");
    }
    let timeout_context = ctx
        .try_next_step("create_order")
        .unwrap()
        .with_event_timestamp_millis(1_700_000_000_101);
    let timeout_event = SagaChoreographyEvent::StepFailed {
        context: timeout_context,
        participant_id: "order-manager".into(),
        error_code: Some("idle".into()),
        error: "accepted step idle timeout: step=create_order execution_id=effect-7 deadline_at_millis=1700000000100 hard_deadline_at_millis=1700000000250".into(),
        requires_compensation: false,
    };

    SagaIngress::sync_workflow(&mut actor, timeout_event).apply();

    assert!(matches!(
        actor
            .accepted_step("order_lifecycle", ctx.saga_id(), execution_id)
            .complete(completion(
                1_700_000_000_260,
                b"too-late",
                Vec::new(),
                Vec::new()
            )),
        Ok(SagaChoreographyEvent::SagaQuarantined { .. })
    ));
}

struct AcceptedStepTestContract<const STALLED_TIMEOUT_MS: u64>;

impl<const STALLED_TIMEOUT_MS: u64> SagaWorkflowContract
    for AcceptedStepTestContract<STALLED_TIMEOUT_MS>
{
    fn saga_type() -> &'static str {
        "order_lifecycle"
    }

    fn first_step() -> &'static str {
        "create_order"
    }

    fn steps() -> &'static [SagaWorkflowStepContract] {
        &[SagaWorkflowStepContract {
            step_name: "create_order",
            participant_id: "order-manager",
            depends_on: DependencySpec::OnSagaStart,
        }]
    }

    fn terminal_policy() -> TerminalPolicy {
        terminal_policy()
            .try_with_stalled_timeout(Duration::from_millis(STALLED_TIMEOUT_MS))
            .unwrap()
    }
}

fn start_test_world_order<const STALLED_TIMEOUT_MS: u64>(
    world: &SagaTestWorld,
    saga_id: u64,
) -> SagaContext {
    world
        .register_workflow_contract_provider::<AcceptedStepTestContract<STALLED_TIMEOUT_MS>>()
        .expect("workflow contract should register");
    world
        .attach_terminal_resolver_for_contract::<AcceptedStepTestContract<STALLED_TIMEOUT_MS>>(
            "testkit-terminal",
        )
        .expect("terminal resolver should attach");
    // The harness drives the bound step's acceptance and outcome explicitly.
    world
        .bus()
        .subscribe_workflow_step_fn("order_lifecycle", "create_order", |_| true)
        .expect("order step should bind");
    let context =
        SagaContext::try_new_root(SagaId::new(saga_id), "order_lifecycle", "create_order").unwrap();
    world.start_saga(context.clone(), b"original-saga-input".to_vec());
    context
}

#[test]
fn saga_test_world_waits_for_and_resolves_accepted_steps() {
    let world = SagaTestWorld::new();
    let mut actor = HarnessActor::default();
    let ctx = start_test_world_order::<10_000>(&world, 6);
    let execution_id = StepExecutionId::new("effect-6");

    let accepted = accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "order-manager".into(),
        execution_id.clone(),
        policy(AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        }),
    )
    .expect("step should be accepted");
    let accepted_at_millis = accepted.context().event_timestamp_millis();
    world.publish(accepted);

    let observed =
        world.wait_for_step_accepted(ctx.saga_id(), "create_order", Duration::from_secs(1));
    assert!(matches!(
        observed,
        SagaChoreographyEvent::StepAccepted {
            ref execution_id,
            ..
        } if execution_id.as_ref() == "effect-6"
    ));

    world
        .complete_accepted_step(
            &mut actor,
            "order_lifecycle",
            ctx.saga_id(),
            execution_id,
            completion(accepted_at_millis + 50, b"created", b"input", Vec::new()),
        )
        .expect("testkit helper should publish late completion");

    assert!(matches!(
        world.wait_for_terminal(ctx.saga_id(), Duration::from_secs(1)),
        SagaTerminalOutcome::Completed { .. }
    ));
}

#[test]
fn saga_test_world_progress_helper_publishes_resolver_heartbeat() {
    let world = SagaTestWorld::new();
    let mut actor = HarnessActor::default();
    let ctx = start_test_world_order::<100>(&world, 8);
    let execution_id = StepExecutionId::new("effect-8");

    world
        .accept_step(
            &mut actor,
            ctx.clone(),
            "order-manager".into(),
            execution_id.clone(),
            policy(AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: false,
            }),
            b"testkit-saga-input".to_vec(),
            Vec::new(),
        )
        .expect("testkit helper should publish accepted step");
    let accepted =
        world.wait_for_step_accepted(ctx.saga_id(), "create_order", Duration::from_secs(1));
    let SagaChoreographyEvent::StepAccepted {
        context,
        deadline_at_millis,
        ..
    } = accepted
    else {
        panic!("expected accepted step");
    };
    let accepted_at_millis = context.event_timestamp_millis();

    world
        .record_accepted_step_progress(
            &mut actor,
            "order_lifecycle",
            ctx.saga_id(),
            execution_id,
            accepted_at_millis + 90,
        )
        .expect("testkit helper should publish progress heartbeat");
    let progress = world.wait_for_event(
        move |event| {
            matches!(
                event,
                SagaChoreographyEvent::StepAccepted { context, .. }
                    if context.saga_id() == SagaId::new(8)
                        && context.step_name() == "create_order"
                        && context.event_timestamp_millis() == accepted_at_millis + 90
            )
        },
        Duration::from_secs(1),
    );
    assert!(matches!(
        progress,
        SagaChoreographyEvent::StepAccepted {
            context,
            deadline_at_millis: refreshed_deadline_at_millis,
            ..
        } if context.event_timestamp_millis() == accepted_at_millis + 90
            && refreshed_deadline_at_millis > deadline_at_millis
    ));

    assert!(
        world
            .transcript_for_saga(ctx.saga_id())
            .into_iter()
            .all(|event| !matches!(event, SagaChoreographyEvent::StepFailed { .. })),
        "published progress should refresh resolver deadline before the old deadline fires"
    );

    world
        .complete_accepted_step(
            &mut actor,
            "order_lifecycle",
            ctx.saga_id(),
            StepExecutionId::new("effect-8"),
            completion(SagaContext::now_millis(), b"created", b"input", Vec::new()),
        )
        .expect("completion after refreshed deadline should publish");
    assert!(matches!(
        world.wait_for_terminal(ctx.saga_id(), Duration::from_secs(1)),
        SagaTerminalOutcome::Completed { .. }
    ));
}

#[test]
fn failed_progress_append_preserves_deadline_and_returns_no_heartbeat() {
    let mut actor = FailingJournalActor::fail_on_append(usize::MAX);
    let ctx = context("create_order", 909);
    let execution_id = StepExecutionId::new("renewal-failure");
    accept_workflow_step(
        &mut actor,
        ctx.clone(),
        "worker".into(),
        execution_id.clone(),
        policy(AcceptedStepTimeoutOutcome::QuarantineSaga),
    )
    .unwrap();
    let before = actor
        .saga
        .accepted_step_for_type("order_lifecycle", ctx.saga_id())
        .unwrap()
        .clone();
    let row_count = actor
        .saga
        .store()
        .read_for_saga_type("order_lifecycle", ctx.saga_id())
        .unwrap()
        .len();
    let next_fail = actor.saga.store().appends.load(Ordering::SeqCst) + 1;
    actor
        .saga
        .store()
        .fail_on_append
        .store(next_fail, Ordering::SeqCst);
    let result = actor
        .accepted_step("order_lifecycle", ctx.saga_id(), execution_id)
        .progress(before.deadline_at_millis - 50);
    assert!(matches!(result, Err(AcceptedStepError::Durability { .. })));
    let after = actor
        .saga
        .accepted_step_for_type("order_lifecycle", ctx.saga_id())
        .unwrap();
    assert_eq!(after.deadline_at_millis, before.deadline_at_millis);
    assert_eq!(
        after.hard_deadline_at_millis,
        before.hard_deadline_at_millis
    );
    assert_eq!(after.context, before.context);
    assert_eq!(
        actor
            .saga
            .store()
            .read_for_saga_type("order_lifecycle", ctx.saga_id())
            .unwrap()
            .len(),
        row_count
    );
}
