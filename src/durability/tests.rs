//! Unit, property, and loom tests for `crate::durability`.

use super::accepted::resolve_accepted_timeout_for_type;
use super::ingress::workflow_for_event;
use super::recovery::{
    AcceptedCompensationScan, recover_accepted_workflow_step_from_entries,
    scan_accepted_compensation_from_entries,
};
use super::{
    ActiveSagaExecution, HasActiveSagaExecution,
    apply_sync_workflow_participant_saga_ingress_with_hooks, default_runtime_dir_from_value,
};
use crate::{
    DependencySpec, DeterministicContextBuilder, HasSagaParticipantSupport,
    HasSagaWorkflowParticipants, InMemoryParticipantStore, ParticipantStore,
    SagaParticipantSupport, SagaWorkflowParticipant, StepOutput,
};
use std::path::PathBuf;

#[test]
fn workflow_nonterminal_does_not_apply_terminal_side_effects() {
    let mut actor = WorkflowTestActor::default();
    let mut calls = 0;
    let mut context = DeterministicContextBuilder::default().build();
    context.saga_type = "alpha_workflow".into();
    apply_sync_workflow_participant_saga_ingress_with_hooks(
        &mut actor,
        crate::SagaChoreographyEvent::SagaStarted {
            context,
            payload: vec![7],
        },
        |_, _| calls += 1,
        |_| {},
        |_, _| {},
    );
    assert_eq!(calls, 0);
}

#[test]
fn local_quarantine_echo_reaches_terminal_callback() {
    use crate::SagaStateExt;
    let mut actor = WorkflowTestActor::default();
    let context = DeterministicContextBuilder::default()
        .with_saga_type("alpha_workflow")
        .build();
    actor
        .retain_terminal_saga_strict(
            &context,
            crate::ParticipantTerminalKind::Quarantined,
            "local failure",
        )
        .unwrap();
    let mut calls = 0;
    super::apply_sync_workflow_participant_saga_ingress(
        &mut actor,
        crate::SagaChoreographyEvent::SagaQuarantined {
            context,
            reason: "local failure".into(),
            step: "alpha_step".into(),
            participant_id: "alpha_step".into(),
        },
        |_, _| calls += 1,
        |_| {},
    );
    assert_eq!(calls, 1);
}

#[tokio::test]
async fn terminal_callbacks_require_persisted_tombstone_in_every_mode() {
    use crate::SagaStateExt;
    for mode in 0..3 {
        for failed in [false, true] {
            let mut actor = WorkflowTestActor::default();
            let context = DeterministicContextBuilder::default()
                .with_saga_type("alpha_workflow")
                .build();
            let key = crate::support::scope_key(&context.saga_type, context.saga_id);
            actor.record_saga_run_start_for_type(
                &context.saga_type,
                context.saga_id,
                context.saga_started_at_millis,
            );
            actor
                .saga
                .dependency_completions
                .entry(key.clone())
                .or_default()
                .insert("upstream".into());
            let event = if failed {
                crate::SagaChoreographyEvent::SagaFailed {
                    context: context.clone(),
                    reason: "clean failure".into(),
                    failure: None,
                }
            } else {
                crate::SagaChoreographyEvent::SagaCompleted {
                    context: context.clone(),
                }
            };
            actor
                .saga
                .store
                .fail
                .store(true, std::sync::atomic::Ordering::Relaxed);
            let mut external = 0;
            for retry in 0..3 {
                match mode {
                    0 => super::apply_sync_participant_saga_ingress(
                        &mut actor,
                        event.clone(),
                        |_, _| external += 1,
                        |_| {},
                    ),
                    1 => {
                        super::apply_async_participant_saga_ingress(
                            &mut actor,
                            event.clone(),
                            |_, _| external += 1,
                            |_| {},
                        )
                        .await
                    }
                    _ => super::apply_sync_workflow_participant_saga_ingress(
                        &mut actor,
                        event.clone(),
                        |_, _| external += 1,
                        |_| {},
                    ),
                }
                if retry == 0 {
                    assert_eq!(external, 0);
                    assert_eq!(actor.terminal_hooks, 0);
                    assert!(!actor.saga.terminal_sagas.contains(&key));
                    assert!(actor.saga.dependency_completions.contains_key(&key));
                    actor
                        .saga
                        .store
                        .fail
                        .store(false, std::sync::atomic::Ordering::Relaxed);
                } else {
                    assert_eq!(external, 1);
                    assert_eq!(actor.terminal_hooks, 1);
                    assert!(!actor.saga.dependency_completions.contains_key(&key));
                }
            }
        }
    }
}

#[test]
fn compensation_renewal_is_durable_capped_and_replayed_without_payload_duplication() {
    let (mut actor, context, _) = accepted_actor();
    let execution = crate::StepExecutionId::new("undo");
    super::accept_started_workflow_compensation(
        &mut actor,
        context.clone(),
        "worker".into(),
        execution.clone(),
        crate::AcceptedStepPolicy {
            idle_timeout: std::time::Duration::from_secs(1),
            hard_timeout: std::time::Duration::from_secs(10),
            timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
        },
        vec![7; 4096],
        vec![9; 4096],
    )
    .unwrap();
    let key = crate::support::scope_key(&context.saga_type, context.saga_id);
    let hard = actor.saga.accepted_workflow_compensations[&key].hard_deadline_at_millis;
    let heartbeat = super::record_accepted_workflow_compensation_progress(
        &mut actor,
        context.saga_id,
        execution.clone(),
        hard,
    )
    .unwrap();
    assert!(
        matches!(heartbeat, crate::SagaChoreographyEvent::CompensationAccepted { deadline_at_millis, .. } if deadline_at_millis == hard)
    );
    let entries = actor.saga.store.read(context.saga_id).unwrap();
    assert!(matches!(
        entries.last().unwrap().event,
        crate::ParticipantEvent::AcceptedDeadlineRenewed {
            is_compensation: true,
            ..
        }
    ));
    let archived = rkyv::to_bytes::<rkyv::rancor::Error>(&entries.last().unwrap().event).unwrap();
    assert!(archived.len() < 1024);
    assert!(matches!(
        scan_accepted_compensation_from_entries(&entries),
        AcceptedCompensationScan::Pending(acc) if acc.deadline_at_millis == hard
    ));
    actor
        .saga
        .store
        .fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(
        super::record_accepted_workflow_compensation_progress(
            &mut actor,
            context.saga_id,
            execution,
            hard + 1
        )
        .is_err()
    );
    assert_eq!(
        actor.saga.accepted_workflow_compensations[&key].deadline_at_millis,
        hard
    );
}

#[test]
fn renewal_replay_matches_run_execution_and_phase_and_never_resurrects_completion() {
    let (mut actor, context, execution) = accepted_actor();
    let key = crate::support::scope_key(&context.saga_type, context.saga_id);
    let old = actor.saga.accepted_workflow_steps[&key].deadline_at_millis;
    let mut foreign = context.clone();
    foreign.saga_started_at_millis += 1;
    for (context, execution_id, is_compensation) in [
        (foreign, execution.clone(), false),
        (context.clone(), crate::StepExecutionId::new("wrong"), false),
        (context.clone(), execution.clone(), true),
    ] {
        actor
            .saga
            .store
            .append(
                context.saga_id,
                crate::ParticipantEvent::AcceptedDeadlineRenewed {
                    context,
                    execution_id,
                    is_compensation,
                    deadline_at_millis: old + 500,
                    renewed_at_millis: old,
                },
            )
            .unwrap();
    }
    let entries = actor.saga.store.read(context.saga_id).unwrap();
    assert_eq!(
        recover_accepted_workflow_step_from_entries(&entries)
            .unwrap()
            .deadline_at_millis,
        old
    );
    super::record_accepted_workflow_step_progress(
        &mut actor,
        context.saga_id,
        execution.clone(),
        old,
    )
    .unwrap();
    let entries = actor.saga.store.read(context.saga_id).unwrap();
    assert_eq!(
        recover_accepted_workflow_step_from_entries(&entries)
            .unwrap()
            .deadline_at_millis,
        old + 1000
    );
    super::complete_accepted_workflow_step(
        &mut actor,
        context.saga_id,
        execution.clone(),
        crate::AcceptedStepCompletion {
            completed_at_millis: old,
            output: vec![42],
            compensation_data: vec![],
        },
    )
    .unwrap();
    actor
        .saga
        .store
        .append(
            context.saga_id,
            crate::ParticipantEvent::AcceptedDeadlineRenewed {
                context: context.clone(),
                execution_id: execution,
                is_compensation: false,
                deadline_at_millis: old + 5000,
                renewed_at_millis: old,
            },
        )
        .unwrap();
    assert!(
        recover_accepted_workflow_step_from_entries(
            &actor.saga.store.read(context.saga_id).unwrap()
        )
        .is_none()
    );
}

#[cfg(feature = "lmdb")]
#[test]
fn renewed_deadlines_survive_lmdb_reopen() {
    let (mut actor, context, execution) = accepted_actor();
    let key = crate::support::scope_key(&context.saga_type, context.saga_id);
    let old = actor.saga.accepted_workflow_steps[&key].deadline_at_millis;
    super::record_accepted_workflow_step_progress(&mut actor, context.saga_id, execution, old)
        .unwrap();
    let entries = actor.saga.store.read(context.saga_id).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let store = crate::LmdbParticipantStore::open(dir.path(), "renewals").unwrap();
    store
        .append_batch(
            context.saga_id,
            entries.into_iter().map(|row| row.event).collect(),
        )
        .unwrap();
    drop(store);
    let store = crate::LmdbParticipantStore::open(dir.path(), "renewals").unwrap();
    let mut support = SagaParticipantSupport::new(store);
    let events = super::collect_startup_recovery_events_for_participants(
        &mut support,
        &[(context.step_name.as_ref(), context.saga_type.as_ref())],
    )
    .unwrap();
    assert!(
        matches!(&events[0], crate::SagaChoreographyEvent::StepAccepted { deadline_at_millis, .. } if *deadline_at_millis == old + 1000)
    );
    assert_eq!(
        support.accepted_workflow_steps[&key].deadline_at_millis,
        old + 1000
    );
    assert_eq!(
        support.accepted_workflow_steps[&key].saga_input,
        vec![7; 4096]
    );
}

#[derive(Default)]
struct FaultStore {
    inner: InMemoryParticipantStore,
    fail: std::sync::atomic::AtomicBool,
    commits: std::sync::atomic::AtomicUsize,
    reads: std::sync::atomic::AtomicUsize,
    scans: std::sync::atomic::AtomicUsize,
}

impl ParticipantStore for FaultStore {
    fn append(
        &self,
        id: crate::SagaId,
        event: crate::ParticipantEvent,
    ) -> Result<u64, crate::JournalError> {
        if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(crate::JournalError::Storage(
                "injected append failure".into(),
            ));
        }
        self.commits
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.append(id, event)
    }
    fn read(&self, id: crate::SagaId) -> Result<Vec<crate::JournalEntry>, crate::JournalError> {
        self.reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.read(id)
    }
    fn list_sagas(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
        panic!("startup must use unresolved index")
    }
    fn prune(&self, id: crate::SagaId) -> Result<(), crate::JournalError> {
        self.inner.prune(id)
    }
    fn append_batch(
        &self,
        id: crate::SagaId,
        events: Vec<crate::ParticipantEvent>,
    ) -> Result<Vec<u64>, crate::JournalError> {
        if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(crate::JournalError::Storage(
                "injected batch failure".into(),
            ));
        }
        self.commits
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.append_batch(id, events)
    }
    fn admit_and_record_intent(
        &self,
        c: &crate::SagaContext,
        key: &str,
        trigger: &str,
    ) -> Result<crate::StoreAdmission, crate::JournalError> {
        if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(crate::JournalError::Storage(
                "injected admission failure".into(),
            ));
        }
        let result = self.inner.admit_and_record_intent(c, key, trigger)?;
        if matches!(result, crate::StoreAdmission::Admitted) {
            self.commits
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(result)
    }
    fn unresolved_saga_ids(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
        self.scans
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.unresolved_saga_ids()
    }
    fn compact_terminal_detail(&self, limit: usize) -> Result<usize, crate::JournalError> {
        self.inner.compact_terminal_detail(limit)
    }
    fn prune_resolved_before(
        &self,
        cutoff: u64,
        limit: usize,
    ) -> Result<usize, crate::JournalError> {
        self.inner.prune_resolved_before(cutoff, limit)
    }
    fn check_and_mark(&self, id: crate::SagaId, key: &str) -> Result<bool, crate::JournalError> {
        self.inner.check_and_mark(id, key)
    }
    fn remove_processed(&self, id: crate::SagaId, key: &str) -> Result<(), crate::JournalError> {
        self.inner.remove_processed(id, key)
    }
}

fn accepted_actor() -> (
    WorkflowTestActor,
    crate::SagaContext,
    crate::StepExecutionId,
) {
    let mut actor = WorkflowTestActor::default();
    let context = DeterministicContextBuilder::default().build();
    let execution = crate::StepExecutionId::new("accepted");
    super::accept_workflow_step(
        &mut actor,
        context.clone(),
        "worker".into(),
        execution.clone(),
        crate::AcceptedStepPolicy {
            idle_timeout: std::time::Duration::from_secs(1),
            hard_timeout: std::time::Duration::from_secs(10),
            timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
        },
        vec![7; 4096],
        vec![9; 4096],
    )
    .unwrap();
    (actor, context, execution)
}

#[test]
fn startup_recovers_all_registered_workflows_across_unresolved_ids() {
    let (mut actor, mut context, _) = accepted_actor();
    context.saga_id = crate::SagaId::new(2);
    context.saga_type = "another".into();
    super::accept_workflow_step(
        &mut actor,
        context.clone(),
        "worker".into(),
        crate::StepExecutionId::new("another"),
        crate::AcceptedStepPolicy {
            idle_timeout: std::time::Duration::from_secs(1),
            hard_timeout: std::time::Duration::from_secs(10),
            timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
        },
        vec![7],
        vec![],
    )
    .unwrap();
    let mut support = SagaParticipantSupport::new(actor.saga.store);
    support
        .store
        .reads
        .store(0, std::sync::atomic::Ordering::Relaxed);
    let events = super::collect_startup_recovery_events_for_participants(
        &mut support,
        &[
            (context.step_name.as_ref(), "order_lifecycle"),
            (context.step_name.as_ref(), "another"),
        ],
    )
    .unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(support.accepted_workflow_steps.len(), 2);
    assert_eq!(
        support
            .store
            .scans
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
}

#[test]
fn renewal_failure_keeps_old_deadline() {
    let (mut actor, context, execution) = accepted_actor();
    let key = crate::support::scope_key(&context.saga_type, context.saga_id);
    let old = actor.saga.accepted_workflow_steps[&key].deadline_at_millis;
    actor
        .saga
        .store
        .fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(
        super::record_accepted_workflow_step_progress(&mut actor, context.saga_id, execution, old)
            .is_err()
    );
    assert_eq!(
        actor.saga.accepted_workflow_steps[&key].deadline_at_millis,
        old
    );
}

#[test]
fn renewal_records_compact_payload_free_evidence() {
    let (mut actor, context, execution) = accepted_actor();
    let key = crate::support::scope_key(&context.saga_type, context.saga_id);
    let now = actor.saga.accepted_workflow_steps[&key].deadline_at_millis;
    super::record_accepted_workflow_step_progress(&mut actor, context.saga_id, execution, now)
        .unwrap();
    let entries = actor.saga.store.read(context.saga_id).unwrap();
    assert!(matches!(
        entries.last().unwrap().event,
        crate::ParticipantEvent::AcceptedDeadlineRenewed {
            is_compensation: false,
            ..
        }
    ));
}

#[test]
fn low_level_accept_admits_successor_before_old_terminal_cache() {
    use crate::SagaStateExt;
    let mut actor = WorkflowTestActor::default();
    let mut context = DeterministicContextBuilder::default().build();
    actor
        .retain_terminal_saga_strict(&context, crate::ParticipantTerminalKind::Completed, "done")
        .unwrap();
    context.saga_started_at_millis += 1;
    assert!(
        super::accept_workflow_step(
            &mut actor,
            context,
            "worker".into(),
            crate::StepExecutionId::new("new"),
            crate::AcceptedStepPolicy {
                idle_timeout: std::time::Duration::from_secs(1),
                hard_timeout: std::time::Duration::from_secs(10),
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga
            },
            vec![7],
            vec![]
        )
        .is_ok()
    );
}

struct WorkflowTestActor {
    saga: SagaParticipantSupport<FaultStore>,
    active: Option<ActiveSagaExecution>,
    alpha_calls: usize,
    beta_calls: usize,
    inputs: Vec<Vec<u8>>,
    kind: u8,
    dispatched: usize,
    terminal_hooks: usize,
    dependencies: DependencySpec,
}

impl Default for WorkflowTestActor {
    fn default() -> Self {
        Self {
            saga: SagaParticipantSupport::new(FaultStore::default()),
            active: None,
            alpha_calls: 0,
            beta_calls: 0,
            inputs: Vec::new(),
            kind: 0,
            dispatched: 0,
            terminal_hooks: 0,
            dependencies: DependencySpec::OnSagaStart,
        }
    }
}

impl HasSagaParticipantSupport for WorkflowTestActor {
    type Store = FaultStore;

    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }

    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl HasActiveSagaExecution for WorkflowTestActor {
    fn active_saga_execution_slot(&mut self) -> &mut Option<ActiveSagaExecution> {
        &mut self.active
    }
}

struct AlphaWorkflow(DependencySpec);
struct BetaWorkflow;

static ALPHA_WORKFLOW: AlphaWorkflow = AlphaWorkflow(DependencySpec::OnSagaStart);
static AFTER_WORKFLOW: AlphaWorkflow = AlphaWorkflow(DependencySpec::After("upstream"));
static ANY_WORKFLOW: AlphaWorkflow = AlphaWorkflow(DependencySpec::AnyOf(&["upstream", "other"]));
static ALLOF_WORKFLOW: AlphaWorkflow = AlphaWorkflow(DependencySpec::AllOf(&["upstream", "other"]));
static BETA_WORKFLOW: BetaWorkflow = BetaWorkflow;
static WORKFLOWS: [&'static dyn SagaWorkflowParticipant<WorkflowTestActor>; 5] = [
    &ALPHA_WORKFLOW,
    &BETA_WORKFLOW,
    &AFTER_WORKFLOW,
    &ANY_WORKFLOW,
    &ALLOF_WORKFLOW,
];

impl SagaWorkflowParticipant<WorkflowTestActor> for AlphaWorkflow {
    fn step_name(&self) -> &'static str {
        "alpha_step"
    }

    fn saga_types(&self) -> &[&'static str] {
        match self.0 {
            DependencySpec::OnSagaStart => &["alpha_workflow"],
            DependencySpec::After(_) => &["after_workflow"],
            DependencySpec::AnyOf(_) => &["any_workflow"],
            DependencySpec::AllOf(_) => &["allof_workflow"],
        }
    }

    fn execute_step(
        &self,
        actor: &mut WorkflowTestActor,
        _context: &crate::SagaContext,
        _input: &[u8],
    ) -> Result<crate::StepOutput, crate::StepError> {
        actor.alpha_calls += 1;
        actor.inputs.push(_input.to_vec());
        match actor.kind {
            0 => Ok(StepOutput::Completed {
                output: vec![42],
                compensation_data: vec![9],
            }),
            1 => Ok(StepOutput::CompletedWithEffect {
                output: vec![42],
                compensation_data: vec![9],
                effect: "dispatch".into(),
            }),
            2 => Ok(StepOutput::Accepted {
                execution_id: crate::StepExecutionId::new("work"),
                policy: crate::AcceptedStepPolicy {
                    idle_timeout: std::time::Duration::from_secs(1),
                    hard_timeout: std::time::Duration::from_secs(10),
                    timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                },
                compensation_data: vec![9],
            }),
            _ => Err(crate::StepError::Terminal {
                reason: "failed".into(),
            }),
        }
    }

    fn compensate_step(
        &self,
        _actor: &mut WorkflowTestActor,
        _context: &crate::SagaContext,
        _compensation_data: &[u8],
    ) -> Result<crate::CompensationOutput, crate::CompensationError> {
        Ok(crate::CompensationOutput::Completed)
    }
    fn depends_on(&self) -> DependencySpec {
        self.0
    }

    fn dispatch_effect(
        &self,
        actor: &mut WorkflowTestActor,
        request: &crate::EffectDispatchRequest<'_>,
    ) -> Result<crate::EffectDispatchOutcome, crate::EffectDispatchError> {
        let entries = actor.saga.store.read(request.context.saga_id).unwrap();
        assert!(
            matches!(&entries.last().unwrap().event, crate::ParticipantEvent::StepExecutionCompleted { output, compensation_data, .. } if output == &[42] && compensation_data == &[9])
        );
        actor.dispatched += 1;
        Ok(crate::EffectDispatchOutcome::Durable {
            receipt: "receipt".into(),
        })
    }
    fn on_saga_completed(&self, actor: &mut WorkflowTestActor, _: &crate::SagaContext) {
        actor.terminal_hooks += 1;
    }
    fn on_saga_failed(&self, actor: &mut WorkflowTestActor, _: &crate::SagaContext, _: &str) {
        actor.terminal_hooks += 1;
    }
}

impl SagaWorkflowParticipant<WorkflowTestActor> for BetaWorkflow {
    fn step_name(&self) -> &'static str {
        "beta_step"
    }

    fn saga_types(&self) -> &[&'static str] {
        &["beta_workflow"]
    }

    fn depends_on(&self) -> DependencySpec {
        DependencySpec::OnSagaStart
    }

    fn execute_step(
        &self,
        actor: &mut WorkflowTestActor,
        _context: &crate::SagaContext,
        _input: &[u8],
    ) -> Result<crate::StepOutput, crate::StepError> {
        actor.beta_calls += 1;
        Ok(StepOutput::Completed {
            output: Vec::new(),
            compensation_data: vec![8],
        })
    }

    fn compensate_step(
        &self,
        _actor: &mut WorkflowTestActor,
        _context: &crate::SagaContext,
        _compensation_data: &[u8],
    ) -> Result<crate::CompensationOutput, crate::CompensationError> {
        Ok(crate::CompensationOutput::Completed)
    }
}

impl HasSagaWorkflowParticipants for WorkflowTestActor {
    fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
        &WORKFLOWS
    }
}

impl crate::SagaParticipant for WorkflowTestActor {
    fn step_name(&self) -> &str {
        "alpha_step"
    }
    fn saga_types(&self) -> &[&'static str] {
        &[
            "alpha_workflow",
            "after_workflow",
            "any_workflow",
            "allof_workflow",
        ]
    }
    fn depends_on(&self) -> DependencySpec {
        self.dependencies
    }
    fn execute_step(
        &mut self,
        context: &crate::SagaContext,
        input: &[u8],
    ) -> Result<StepOutput, crate::StepError> {
        ALPHA_WORKFLOW.execute_step(self, context, input)
    }
    fn compensate_step(
        &mut self,
        context: &crate::SagaContext,
        data: &[u8],
    ) -> Result<crate::CompensationOutput, crate::CompensationError> {
        ALPHA_WORKFLOW.compensate_step(self, context, data)
    }
    fn dispatch_effect(
        &mut self,
        request: &crate::EffectDispatchRequest<'_>,
    ) -> Result<crate::EffectDispatchOutcome, crate::EffectDispatchError> {
        ALPHA_WORKFLOW.dispatch_effect(self, request)
    }
    fn on_saga_completed(&mut self, _: &crate::SagaContext) {
        self.terminal_hooks += 1;
    }
    fn on_saga_failed(&mut self, _: &crate::SagaContext, _: &str) {
        self.terminal_hooks += 1;
    }
}

impl crate::AsyncSagaParticipant for WorkflowTestActor {
    fn step_name(&self) -> &str {
        "alpha_step"
    }
    fn saga_types(&self) -> &[&'static str] {
        <Self as crate::SagaParticipant>::saga_types(self)
    }
    fn depends_on(&self) -> DependencySpec {
        self.dependencies
    }
    fn execute_step<'a>(
        &'a mut self,
        context: &'a crate::SagaContext,
        input: &'a [u8],
    ) -> crate::SagaBoxFuture<'a, Result<StepOutput, crate::StepError>> {
        Box::pin(async move { ALPHA_WORKFLOW.execute_step(self, context, input) })
    }
    fn compensate_step<'a>(
        &'a mut self,
        context: &'a crate::SagaContext,
        data: &'a [u8],
    ) -> crate::SagaBoxFuture<'a, Result<crate::CompensationOutput, crate::CompensationError>> {
        Box::pin(async move { ALPHA_WORKFLOW.compensate_step(self, context, data) })
    }
    fn dispatch_effect<'a>(
        &'a mut self,
        request: &'a crate::EffectDispatchRequest<'a>,
    ) -> crate::SagaBoxFuture<'a, Result<crate::EffectDispatchOutcome, crate::EffectDispatchError>>
    {
        Box::pin(async move { ALPHA_WORKFLOW.dispatch_effect(self, request) })
    }
    fn on_saga_completed(&mut self, _: &crate::SagaContext) {
        self.terminal_hooks += 1;
    }
    fn on_saga_failed(&mut self, _: &crate::SagaContext, _: &str) {
        self.terminal_hooks += 1;
    }
}

async fn drive_mode(
    actor: &mut WorkflowTestActor,
    mode: u8,
    event: crate::SagaChoreographyEvent,
) -> Vec<crate::SagaChoreographyEvent> {
    let mut emitted = Vec::new();
    match mode {
        0 => super::apply_sync_participant_saga_ingress_with_hooks(
            actor,
            event,
            |_, _| {},
            |_| panic!("invalid transition"),
            |_, event| emitted.push(event.clone()),
        ),
        1 => {
            super::apply_async_participant_saga_ingress_with_hooks(
                actor,
                event,
                |_, _| {},
                |_| panic!("invalid transition"),
                |_, event| emitted.push(event.clone()),
            )
            .await
        }
        _ => super::apply_sync_workflow_participant_saga_ingress_with_hooks(
            actor,
            event,
            |_, _| {},
            |_| panic!("invalid transition"),
            |_, event| emitted.push(event.clone()),
        ),
    }
    emitted
}

#[tokio::test]
async fn protocol_modes_preserve_original_input_and_commit_boundaries() {
    for kind in 0..=3 {
        for (dependency, saga_type) in [
            (DependencySpec::OnSagaStart, "alpha_workflow"),
            (DependencySpec::After("upstream"), "after_workflow"),
            (
                DependencySpec::AnyOf(&["upstream", "other"]),
                "any_workflow",
            ),
            (
                DependencySpec::AllOf(&["upstream", "other"]),
                "allof_workflow",
            ),
        ] {
            for reverse in [false, true] {
                let mut expected_history = None;
                let mut expected_emitted = None;
                for mode in 0..3 {
                    let mut actor = WorkflowTestActor {
                        kind,
                        dependencies: dependency,
                        ..Default::default()
                    };
                    let context = DeterministicContextBuilder::default()
                        .with_saga_type(saga_type)
                        .build();
                    let mut emitted = Vec::new();
                    if dependency.is_on_saga_start() {
                        emitted.extend(
                            drive_mode(
                                &mut actor,
                                mode,
                                crate::SagaChoreographyEvent::SagaStarted {
                                    context: context.clone(),
                                    payload: vec![7],
                                },
                            )
                            .await,
                        );
                        assert_eq!(
                            actor
                                .saga
                                .store
                                .commits
                                .load(std::sync::atomic::Ordering::Relaxed),
                            if kind == 1 { 3 } else { 2 }
                        );
                    } else {
                        for name in if reverse {
                            ["other", "upstream"]
                        } else {
                            ["upstream", "other"]
                        } {
                            let mut predecessor = context.clone();
                            predecessor.step_name = name.into();
                            emitted.extend(
                                drive_mode(
                                    &mut actor,
                                    mode,
                                    crate::SagaChoreographyEvent::StepCompleted {
                                        context: predecessor,
                                        output: vec![55],
                                        saga_input: vec![7],
                                        compensation_available: false,
                                        has_declared_effect: false,
                                    },
                                )
                                .await,
                            );
                        }
                    }
                    assert_eq!(actor.alpha_calls, 1);
                    assert_eq!(
                        actor.inputs,
                        vec![if dependency.is_on_saga_start()
                            || dependency.prefers_original_saga_input()
                        {
                            vec![7]
                        } else {
                            vec![55]
                        }]
                    );
                    assert_eq!(actor.dispatched, usize::from(kind == 1));
                    if kind == 2 {
                        let key = crate::support::scope_key(&context.saga_type, context.saga_id);
                        assert_eq!(actor.saga.accepted_workflow_steps[&key].saga_input, vec![7]);
                        // Replaying an accepted trigger must not quarantine or execute twice.
                        let replay = if dependency.is_on_saga_start() {
                            crate::SagaChoreographyEvent::SagaStarted {
                                context: context.clone(),
                                payload: vec![7],
                            }
                        } else {
                            let mut c = context.clone();
                            c.step_name = "upstream".into();
                            crate::SagaChoreographyEvent::StepCompleted {
                                context: c,
                                output: vec![55],
                                saga_input: vec![7],
                                compensation_available: false,
                                has_declared_effect: false,
                            }
                        };
                        assert!(drive_mode(&mut actor, mode, replay).await.is_empty());
                        assert_eq!(actor.alpha_calls, 1);
                        let completed = super::complete_accepted_workflow_step(
                            &mut actor,
                            context.saga_id,
                            crate::StepExecutionId::new("work"),
                            crate::AcceptedStepCompletion {
                                completed_at_millis: crate::SagaContext::now_millis(),
                                output: vec![42],
                                compensation_data: vec![9],
                            },
                        )
                        .unwrap();
                        emitted.push(completed);
                    }
                    for event in &emitted {
                        if let crate::SagaChoreographyEvent::StepCompleted { saga_input, .. } =
                            event
                        {
                            assert_eq!(saga_input, &[7]);
                        }
                    }
                    let history: Vec<_> = actor
                        .saga
                        .store
                        .read(context.saga_id)
                        .unwrap()
                        .iter()
                        .map(|row| std::mem::discriminant(&row.event))
                        .collect();
                    if let Some(expected) = &expected_history {
                        assert_eq!(&history, expected);
                    } else {
                        expected_history = Some(history);
                    }
                    let types: Vec<_> = emitted.iter().map(|event| event.event_type()).collect();
                    if let Some(expected) = &expected_emitted {
                        assert_eq!(&types, expected);
                    } else {
                        expected_emitted = Some(types);
                    }
                    if kind <= 2 {
                        let recovered = super::collect_startup_recovery_events_for_saga_type(
                            &actor.saga.store,
                            "alpha_step",
                            saga_type,
                        )
                        .unwrap();
                        assert!(recovered.iter().any(|event| matches!(event, crate::SagaChoreographyEvent::StepCompleted { saga_input, output, .. } if saga_input == &[7] && output == &[42])));
                    }
                }
            }
        }
    }
}

struct DuplicateWorkflowTestActor;

struct DuplicateWorkflowAlpha;
struct DuplicateWorkflowBeta;

static DUPLICATE_ALPHA_WORKFLOW: DuplicateWorkflowAlpha = DuplicateWorkflowAlpha;
static DUPLICATE_BETA_WORKFLOW: DuplicateWorkflowBeta = DuplicateWorkflowBeta;
static DUPLICATE_WORKFLOWS: [&'static dyn SagaWorkflowParticipant<DuplicateWorkflowTestActor>; 2] =
    [&DUPLICATE_ALPHA_WORKFLOW, &DUPLICATE_BETA_WORKFLOW];

impl SagaWorkflowParticipant<DuplicateWorkflowTestActor> for DuplicateWorkflowAlpha {
    fn step_name(&self) -> &'static str {
        "alpha"
    }

    fn saga_types(&self) -> &[&'static str] {
        &["shared_workflow"]
    }

    fn execute_step(
        &self,
        _actor: &mut DuplicateWorkflowTestActor,
        _context: &crate::SagaContext,
        _input: &[u8],
    ) -> Result<crate::StepOutput, crate::StepError> {
        Ok(StepOutput::Completed {
            output: Vec::new(),
            compensation_data: Vec::new(),
        })
    }

    fn compensate_step(
        &self,
        _actor: &mut DuplicateWorkflowTestActor,
        _context: &crate::SagaContext,
        _compensation_data: &[u8],
    ) -> Result<crate::CompensationOutput, crate::CompensationError> {
        Ok(crate::CompensationOutput::Completed)
    }
}

impl SagaWorkflowParticipant<DuplicateWorkflowTestActor> for DuplicateWorkflowBeta {
    fn step_name(&self) -> &'static str {
        "beta"
    }

    fn saga_types(&self) -> &[&'static str] {
        &["shared_workflow"]
    }

    fn execute_step(
        &self,
        _actor: &mut DuplicateWorkflowTestActor,
        _context: &crate::SagaContext,
        _input: &[u8],
    ) -> Result<crate::StepOutput, crate::StepError> {
        Ok(StepOutput::Completed {
            output: Vec::new(),
            compensation_data: Vec::new(),
        })
    }

    fn compensate_step(
        &self,
        _actor: &mut DuplicateWorkflowTestActor,
        _context: &crate::SagaContext,
        _compensation_data: &[u8],
    ) -> Result<crate::CompensationOutput, crate::CompensationError> {
        Ok(crate::CompensationOutput::Completed)
    }
}

impl HasSagaWorkflowParticipants for DuplicateWorkflowTestActor {
    fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
        &DUPLICATE_WORKFLOWS
    }
}

#[test]
fn default_runtime_dir_uses_test_tmp_path_when_env_is_missing() {
    let runtime_dir = default_runtime_dir_from_value(None, "fallback-runtime");
    assert!(
        runtime_dir.to_string_lossy().contains("target/test-tmp"),
        "expected test runtime dir under target/test-tmp, got {:?}",
        runtime_dir
    );
}

#[test]
fn default_runtime_dir_uses_provided_env_value() {
    let runtime_dir = default_runtime_dir_from_value(
        Some(std::ffi::OsString::from("/tmp/durability-runtime-dir")),
        "unused-fallback",
    );
    assert_eq!(runtime_dir, PathBuf::from("/tmp/durability-runtime-dir"));
}

#[test]
fn workflow_ingress_routes_to_matching_workflow_spec() {
    use std::cell::RefCell;

    let mut actor = WorkflowTestActor::default();
    let emitted = RefCell::new(Vec::new());
    let event = crate::SagaChoreographyEvent::SagaStarted {
        context: DeterministicContextBuilder::default()
            .with_saga_id(77)
            .with_saga_type("beta_workflow")
            .with_step_name("beta_step")
            .build(),
        payload: Vec::new(),
    };

    apply_sync_workflow_participant_saga_ingress_with_hooks(
        &mut actor,
        event,
        |_actor, _event| {},
        |event| emitted.borrow_mut().push(event.clone()),
        |_actor, event| emitted.borrow_mut().push(event.clone()),
    );

    assert_eq!(actor.alpha_calls, 0);
    assert_eq!(actor.beta_calls, 1);
    assert_eq!(actor.saga.accepted_workflow_step_count(), 0);
    let emitted = emitted.into_inner();
    let started_index = emitted
    .iter()
    .position(|event| matches!(event, crate::SagaChoreographyEvent::StepStarted { context } if context.step_name.as_ref() == "beta_step"))
    .expect("workflow ingress should emit step started");
    assert!(
        !emitted.iter().any(|event| matches!(
            event,
            crate::SagaChoreographyEvent::StepAccepted { context, .. }
                if context.step_name.as_ref() == "beta_step"
        )),
        "sync workflow ingress must not emit accepted-step events: {emitted:?}"
    );
    let completed_index = emitted
        .iter()
        .position(|event| matches!(event, crate::SagaChoreographyEvent::StepCompleted { context, .. } if context.step_name.as_ref() == "beta_step"))
        .expect("workflow ingress should emit step completed");
    assert!(
        started_index < completed_index,
        "workflow ingress should emit started before completed: {emitted:?}"
    );
    let entries = actor
        .saga
        .store
        .read(crate::SagaId::new(77))
        .expect("journal read should succeed");
    assert!(matches!(
        entries.as_slice(),
        [
            crate::JournalEntry {
                event: crate::ParticipantEvent::ParticipantRunRecorded { .. },
                ..
            },
            _,
            _,
            // A plain completion is one strict proof append carrying the full
            // result; no raw result row precedes it.
            crate::JournalEntry {
                event: crate::ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome },
                ..
            }
        ] if outcome.compensation_data == [8]
    ));
}

#[test]
fn workflow_lookup_rejects_duplicate_saga_type_registration() {
    let event = crate::SagaChoreographyEvent::SagaStarted {
        context: DeterministicContextBuilder::default()
            .with_saga_type("shared_workflow")
            .build(),
        payload: Vec::new(),
    };

    let err = match workflow_for_event::<DuplicateWorkflowTestActor>(&event) {
        Ok(_) => panic!("duplicate workflow registration should be rejected"),
        Err(err) => err,
    };
    assert!(
        err.contains("ambiguous workflow registration"),
        "unexpected error: {err}"
    );
}

#[test]
fn classify_recovery_continues_after_accepted_deadline_renewed() {
    let (mut actor, context, execution) = accepted_actor();
    let key = crate::support::scope_key(&context.saga_type, context.saga_id);
    let now = actor.saga.accepted_workflow_steps[&key].deadline_at_millis;
    super::record_accepted_workflow_step_progress(&mut actor, context.saga_id, execution, now)
        .unwrap();
    let entries = actor.saga.store.read(context.saga_id).unwrap();
    assert_eq!(
        super::classify_recovery(&entries, now),
        super::RecoveryDecision::Continue
    );
}

#[test]
fn expired_accepted_rejection_replays_idempotently_without_reappending() {
    let mut actor = WorkflowTestActor::default();
    let context = DeterministicContextBuilder::default().build();
    let exec = crate::StepExecutionId::new("exp");
    super::accept_workflow_step(
        &mut actor,
        context.clone(),
        "worker".into(),
        exec,
        crate::AcceptedStepPolicy {
            idle_timeout: std::time::Duration::from_millis(1),
            hard_timeout: std::time::Duration::from_millis(1),
            timeout_outcome: crate::AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: false,
            },
        },
        vec![7],
        vec![],
    )
    .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));
    let mut support = SagaParticipantSupport::new(actor.saga.store);
    let first = super::collect_startup_recovery_events_for_participants(
        &mut support,
        &[(context.step_name.as_ref(), context.saga_type.as_ref())],
    )
    .unwrap();
    assert!(matches!(
        first.as_slice(),
        [crate::SagaChoreographyEvent::StepFailed {
            requires_compensation: false,
            ..
        }]
    ));
    assert!(support.accepted_workflow_steps.is_empty());
    let len_after_first = support.store.read(context.saga_id).unwrap().len();
    let second = super::collect_startup_recovery_events_for_participants(
        &mut support,
        &[(context.step_name.as_ref(), context.saga_type.as_ref())],
    )
    .unwrap();
    assert!(matches!(
        second.as_slice(),
        [crate::SagaChoreographyEvent::StepFailed {
            requires_compensation: false,
            ..
        }]
    ));
    assert_eq!(
        support.store.read(context.saga_id).unwrap().len(),
        len_after_first
    );
}

#[test]
fn unpublished_non_panic_quarantine_replays_once_on_recovery() {
    let (mut actor, context, execution) = accepted_actor();
    let key = crate::support::scope_key(&context.saga_type, context.saga_id);
    let past_hard = actor.saga.accepted_workflow_steps[&key].hard_deadline_at_millis + 1;
    let _ = resolve_accepted_timeout_for_type(
        &mut actor,
        &context.saga_type,
        context.saga_id,
        execution,
        true,
        past_hard,
    )
    .unwrap();
    let first = super::collect_startup_recovery_events_for_saga_type(
        &actor.saga.store,
        context.step_name.as_ref(),
        context.saga_type.as_ref(),
    )
    .unwrap();
    assert!(matches!(
        first.as_slice(),
        [crate::SagaChoreographyEvent::SagaQuarantined { .. }]
    ));
    let second = super::collect_startup_recovery_events_for_saga_type(
        &actor.saga.store,
        context.step_name.as_ref(),
        context.saga_type.as_ref(),
    )
    .unwrap();
    assert!(second.is_empty());
}

/// Property-based and chaos (loom) tests for the runtime FSM.
///
/// These close the largest testing gap in the crate: the runtime state machine
/// (transition validator, journal-replay recovery, and the dedupe atomicity
/// contract) was previously exercised only by hand-written integration tests.
/// The modules below pin the full (state × event) transition matrix and the
/// replay contract with `proptest`, and model-check the dedupe check-and-mark
/// atomicity with `loom`.
mod property_tests {
    use super::recover_accepted_workflow_step_from_entries;
    use crate::durability::is_valid_emitted_transition;
    use crate::{
        AcceptedStepTimeoutOutcome, JournalEntry, ParticipantEvent, SagaChoreographyEvent,
        SagaContext, SagaId, SagaParticipantState, SagaStateEntry,
    };
    use proptest::prelude::*;

    /// Fixed context so generators only vary the FSM-relevant discriminants.
    fn ctx(saga_id: u64) -> SagaContext {
        SagaContext {
            saga_id: SagaId::new(saga_id),
            saga_type: "pt".into(),
            step_name: "pt_step".into(),
            correlation_id: 1,
            causation_id: 1,
            trace_id: 1,
            step_index: 0,
            attempt: 0,
            initiator_peer_id: [0u8; 32],
            saga_started_at_millis: 1_000,
            event_timestamp_millis: 2_000,
        }
    }

    /// Build every `SagaStateEntry` variant (and `None`) by index.
    ///
    /// Index map: 0=None, 1=Idle, 2=Triggered, 3=Executing, 4=Completed,
    /// 5=Failed, 6=Compensating, 7=Compensated, 8=Quarantined.
    fn entry_for(idx: u8) -> Option<SagaStateEntry> {
        use SagaStateEntry as E;
        let idle = SagaParticipantState::new(
            SagaId::new(7),
            "pt".into(),
            "pt_step".into(),
            1,
            1,
            [0u8; 32],
            1_000,
        );
        Some(match idx {
            0 => return None,
            1 => E::Idle(idle),
            2 => E::Triggered(idle.trigger("e", 1_001)),
            3 => E::Executing(idle.trigger("e", 1_001).start_execution(1_002)),
            4 => E::Completed(idle.trigger("e", 1_001).start_execution(1_002).complete(
                vec![],
                vec![],
                1_003,
            )),
            5 => E::Failed(idle.trigger("e", 1_001).start_execution(1_002).fail(
                "err".into(),
                false,
                1_004,
            )),
            6 => E::Compensating(
                idle.trigger("e", 1_001)
                    .start_execution(1_002)
                    .complete(vec![], vec![], 1_003)
                    .start_compensation(1_005),
            ),
            7 => E::Compensated(
                idle.trigger("e", 1_001)
                    .start_execution(1_002)
                    .complete(vec![], vec![], 1_003)
                    .start_compensation(1_005)
                    .complete_compensation(1_006),
            ),
            8 => E::Quarantined(
                idle.trigger("e", 1_001)
                    .start_execution(1_002)
                    .quarantine("r".into(), 1_007),
            ),
            _ => unreachable!("entry index out of range: {idx}"),
        })
    }

    /// Build a representative `SagaChoreographyEvent` per validator branch.
    ///
    /// Index map: 0=StepAccepted, 1=StepCompleted, 2=StepFailed,
    /// 3=CompensationCompleted, 4=CompensationFailed, 5=SagaQuarantined,
    /// 6=StepStarted (stands in for the `_ => true` wildcard class).
    fn event_for(idx: u8) -> SagaChoreographyEvent {
        let c = ctx(7);
        match idx {
            0 => SagaChoreographyEvent::StepAccepted {
                context: c,
                participant_id: "pid".into(),
                execution_id: crate::StepExecutionId::new("exec"),
                deadline_at_millis: 5_000,
                hard_deadline_at_millis: 9_000,
                timeouts_enabled: true,
                timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                compensation_available: false,
            },
            1 => SagaChoreographyEvent::StepCompleted {
                context: c,
                output: vec![],
                saga_input: vec![],
                compensation_available: false,
                has_declared_effect: false,
            },
            2 => SagaChoreographyEvent::StepFailed {
                context: c,
                participant_id: "pid".into(),
                error_code: None,
                error: "err".into(),
                requires_compensation: false,
            },
            3 => SagaChoreographyEvent::CompensationCompleted { context: c },
            4 => SagaChoreographyEvent::CompensationFailed {
                context: c,
                participant_id: "pid".into(),
                error: "err".into(),
                is_ambiguous: false,
            },
            5 => SagaChoreographyEvent::SagaQuarantined {
                context: c,
                reason: "r".into(),
                step: "step".into(),
                participant_id: "pid".into(),
            },
            6 => SagaChoreographyEvent::StepStarted { context: c },
            _ => unreachable!("event index out of range: {idx}"),
        }
    }

    /// Authoritative reference table for `is_valid_emitted_transition`.
    ///
    /// This closure IS the FSM transition contract. Any change to the
    /// validator must be a deliberate, reflected change here — the property
    /// test below fails loudly on accidental drift.
    fn reference_valid(entry_idx: u8, event_idx: u8) -> bool {
        match event_idx {
            // StepAccepted: only valid once execution has begun/ended.
            0 => matches!(entry_idx, 3 | 4 | 5 | 8),
            // StepCompleted: only from Completed.
            1 => entry_idx == 4,
            // StepFailed: only from Failed.
            2 => entry_idx == 5,
            // CompensationCompleted: only from Compensated (idempotent re-ack).
            3 => entry_idx == 7,
            // CompensationFailed: non-ambiguous errors are Failed; ambiguous errors are Quarantined.
            4 => matches!(entry_idx, 5 | 8),
            // SagaQuarantined: fail-closed signal, always publishable (absent or
            // retained-completed state must not suppress it).
            5 => true,
            // Wildcard class (StepStarted, SagaStarted, ...): always allowed.
            _ => true,
        }
    }

    proptest! {
        /// The validator must agree with the reference table for every
        /// (state, event) pair. With a 9-state × 7-event space this is an
        /// exhaustive matrix lock.
        #[test]
        fn transition_validator_matches_reference_table(
            entry_idx in 0u8..9u8,
            event_idx in 0u8..7u8,
        ) {
            let entry = entry_for(entry_idx);
            let event = event_for(event_idx);
            let actual = is_valid_emitted_transition(entry.as_ref(), &event);
            let expected = reference_valid(entry_idx, event_idx);
            prop_assert_eq!(
                actual, expected,
                "validator drift at entry_idx={} event_idx={}", entry_idx, event_idx
            );
        }

        /// No guarded progress/terminal event is ever valid from a
        /// non-matching or pre-execution state (None/Idle/Triggered/
        /// Compensating). This is the safety invariant that prevents phantom
        /// transitions early in the lifecycle.
        #[test]
        fn guarded_events_rejected_from_pre_terminal_states(
            entry_idx in 0u8..9u8,
            event_idx in 0u8..5u8, // guarded events only (SagaQuarantined is always valid)
        ) {
            let is_pre_terminal = matches!(entry_idx, 0 | 1 | 2 | 6);
            let entry = entry_for(entry_idx);
            let event = event_for(event_idx);
            let actual = is_valid_emitted_transition(entry.as_ref(), &event);
            if is_pre_terminal {
                prop_assert!(!actual, "guarded event {} accepted from pre-terminal state {}", event_idx, entry_idx);
            }
        }
    }

    /// Build a `JournalEntry` wrapping the `ParticipantEvent` variant at `idx`.
    ///
    /// Variant index map (mirrors declaration order in `ParticipantEvent`):
    /// 0=StepTriggered, 1=StepTriggered, 2=StepExecutionStarted,
    /// 3=StepExecutionCompleted, 4=StepExecutionFailed, 5=CompensationStarted,
    /// 6=CompensationCompleted, 7=CompensationFailed, 8=Quarantined,
    /// 9=AcceptedStepRecorded.
    fn participant_event_for(idx: u8) -> ParticipantEvent {
        let now = 1_234u64;
        match idx {
            0 => ParticipantEvent::StepTriggered {
                triggering_event: "registration_removed".into(),
                triggered_at_millis: 0,
            },
            1 => ParticipantEvent::StepTriggered {
                triggering_event: "e".into(),
                triggered_at_millis: now,
            },
            2 => ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: now,
            },
            3 => ParticipantEvent::StepExecutionCompleted {
                output: vec![],
                compensation_data: vec![],
                completed_at_millis: now,
            },
            4 => ParticipantEvent::StepExecutionFailed {
                error: "err".into(),
                requires_compensation: false,
                failed_at_millis: now,
            },
            5 => ParticipantEvent::CompensationStarted {
                attempt: 1,
                started_at_millis: now,
            },
            6 => ParticipantEvent::CompensationCompleted {
                completed_at_millis: now,
            },
            7 => ParticipantEvent::CompensationFailed {
                error: "err".into(),
                is_ambiguous: false,
                failed_at_millis: now,
            },
            8 => ParticipantEvent::Quarantined {
                reason: "r".into(),
                quarantined_at_millis: now,
            },
            9 => ParticipantEvent::AcceptedStepRecorded {
                context: ctx(7),
                participant_id: "pid".into(),
                execution_id: crate::StepExecutionId::new("exec"),
                idle_timeout_millis: 1_000,
                hard_timeout_millis: 5_000,
                timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                saga_input: Vec::new(),
                compensation_data: Vec::new(),
                accepted_at_millis: now,
                deadline_at_millis: now + 1_000,
                hard_deadline_at_millis: now + 5_000,
            },
            _ => unreachable!("participant event index out of range: {idx}"),
        }
    }

    fn journal_entry_for(seq: u64, idx: u8) -> JournalEntry {
        JournalEntry {
            sequence: seq,
            recorded_at_millis: 1_234,
            event: participant_event_for(idx),
        }
    }

    /// Reference model of `recover_accepted_workflow_step_from_entries`:
    /// returns whether a recoverable accepted step survives the log. An
    /// `AcceptedStepRecorded` is superseded (cleared) by any later terminal
    /// participant event.
    fn reference_recovered_some(seq: &[u8]) -> bool {
        let mut some = false;
        for &idx in seq {
            match idx {
                9 => some = true,      // AcceptedStepRecorded
                3..=8 => some = false, // terminal/clearing events
                _ => {}                // registration/trigger/start: unchanged
            }
        }
        some
    }

    proptest! {
        /// Recovery must be a pure, deterministic function of the journaled
        /// event log: re-running it on identical entries yields the same
        /// result, and that result matches the reference model for every
        /// generated sequence (including interleaved accept/complete/quarantine).
        #[test]
        fn recovery_is_pure_function_of_log(
            seq in proptest::collection::vec(0u8..10u8, 0..24),
        ) {
            let entries: Vec<JournalEntry> = seq
                .iter()
                .enumerate()
                .map(|(i, &idx)| journal_entry_for(i as u64, idx))
                .collect();

            let first = recover_accepted_workflow_step_from_entries(&entries);
            let again = recover_accepted_workflow_step_from_entries(&entries);

            // Determinism: identical input must produce identical output.
            prop_assert_eq!(
                first.is_some(),
                again.is_some(),
                "recovery is non-deterministic for sequence {:?}", seq
            );
            // Correctness: observable result agrees with the reference model.
            prop_assert_eq!(
                first.is_some(),
                reference_recovered_some(&seq),
                "recovery disagrees with model for sequence {:?}", seq
            );
        }

        /// Recovery convergence: appending any clearing event after an accept
        /// must drop the recovered step (the accepted step is no longer live).
        #[test]
        fn recovery_clears_accepted_step_after_terminal_event(
            clearing in 3u8..9u8, // one of the clearing variants
        ) {
            let entries = vec![
                journal_entry_for(0, 9),          // AcceptedStepRecorded
                journal_entry_for(1, clearing),   // terminal/clearing event
            ];
            let recovered = recover_accepted_workflow_step_from_entries(&entries);
            prop_assert!(
                recovered.is_none(),
                "accepted step should be cleared by clearing event {}", clearing
            );
        }
    }
}

/// Loom (exhaustive concurrency model-checking) scaffold for the dedupe
/// `check_and_mark` atomicity contract.
///
/// Every participant store backend MUST make check-and-mark atomic:
/// across all thread interleavings, exactly one concurrent first-mark for a
/// given (saga_id, key) wins, and every duplicate observes a miss. The in-tree
/// `InMemoryParticipantStore` uses the same canonical mutex-protected check-and-mark
/// operation modeled below. Real backends (LMDB/heed, SQL, KV stores) use
/// shared mutable state and SHOULD be exercised here.
///
/// This module models the canonical shared-state algorithm a backend would
/// write and proves it race-free under loom's exhaustive scheduler. Extend it
/// by swapping `MutexDedupe` for a wrapper around your real backend.
///
/// Run with: `cargo test --features loom`.
#[cfg(feature = "loom")]
mod loom_dedupe_model {
    use std::collections::HashMap;
    use std::sync::Arc;

    /// Reference check-and-mark implementation using loom-modeled primitives.
    /// Structurally identical to what a real Mutex/DB-backed dedupe store does.
    struct MutexDedupe {
        seen: loom::sync::Mutex<HashMap<(u64, String), ()>>,
    }

    impl MutexDedupe {
        fn new() -> Self {
            Self {
                seen: loom::sync::Mutex::new(HashMap::new()),
            }
        }

        /// Atomic check-and-mark — the contract under test.
        fn check_and_mark(&self, saga_id: u64, key: &str) -> bool {
            let mut guard = self.seen.lock().unwrap();
            let entry = (saga_id, key.to_string());
            match guard.entry(entry) {
                std::collections::hash_map::Entry::Occupied(_) => false,
                std::collections::hash_map::Entry::Vacant(v) => {
                    v.insert(());
                    true
                }
            }
        }
    }

    #[test]
    fn concurrent_check_and_mark_yields_exactly_one_winner() {
        loom::model(|| {
            let store = Arc::new(MutexDedupe::new());
            let store_b = store.clone();

            let h1 = loom::thread::spawn(move || store.check_and_mark(42, "reserve_inventory"));
            let h2 = loom::thread::spawn(move || store_b.check_and_mark(42, "reserve_inventory"));

            let (a, b) = (h1.join().unwrap(), h2.join().unwrap());

            // Idempotency invariant holds under EVERY interleaving: exactly
            // one concurrent first-mark wins, the duplicate observes a miss.
            // If this assertion ever fires, the dedupe backend is not atomic
            // and double-execution of saga steps is possible.
            assert!(
                a ^ b,
                "dedupe atomicity violated: expected exactly one winner, got ({a}, {b})"
            );
        });
    }

    #[test]
    fn distinct_keys_are_independent() {
        loom::model(|| {
            let store = Arc::new(MutexDedupe::new());
            let store_b = store.clone();

            let h1 = loom::thread::spawn(move || store.check_and_mark(42, "a"));
            let h2 = loom::thread::spawn(move || store_b.check_and_mark(42, "b"));

            let (a, b) = (h1.join().unwrap(), h2.join().unwrap());
            // Distinct keys must both win — never falsely deduplicated.
            assert!(a && b, "distinct keys falsely collided: ({a}, {b})");
        });
    }
}
