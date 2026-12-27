//! Unit and property tests for `crate::durability`.

use super::accepted::resolve_accepted_timeout_for_type;
use super::ingress::workflow_for_event;
use super::recovery::{
    AcceptedCompensationScan, recover_accepted_workflow_step_from_entries,
    scan_accepted_compensation_from_entries,
};
use super::{ActiveSagaExecution, HasActiveSagaExecution, SagaIngress};
use crate::{
    DependencySpec, DeterministicContextBuilder, HasSagaParticipantSupport,
    HasSagaWorkflowParticipants, InMemoryParticipantStore, ParticipantStore,
    SagaParticipantSupport, SagaStateExt, SagaWorkflowParticipant, StepOutput,
};

#[test]
fn workflow_nonterminal_does_not_apply_terminal_side_effects() {
    let mut actor = WorkflowTestActor::default();
    let mut calls = 0;
    let mut context = DeterministicContextBuilder::default().build();
    context.saga_type = "alpha_workflow".into();
    SagaIngress::sync_workflow(
        &mut actor,
        crate::SagaChoreographyEvent::SagaStarted {
            context,
            payload: vec![7],
        },
    )
    .detached()
    .on_terminal(|_, _| calls += 1)
    .apply();
    assert_eq!(calls, 0);
}

#[test]
fn local_quarantine_echo_reaches_terminal_callback() {
    use crate::SagaStateExt;
    let mut actor = WorkflowTestActor::default();
    let context = DeterministicContextBuilder::default()
        .with_saga_type("alpha_workflow")
        .build();
    // Pre-tombstone Quarantined event records quarantine without a terminal tombstone yet.
    actor
        .record_batch_for_run_strict(
            &context,
            vec![
                crate::ParticipantEvent::ParticipantRunRecorded {
                    saga_type: context.saga_type.clone(),
                    saga_started_at_millis: context.saga_started_at_millis,
                    recorded_at_millis: context.saga_started_at_millis,
                },
                crate::ParticipantEvent::Quarantined {
                    reason: "local failure".into(),
                    quarantined_at_millis: context.saga_started_at_millis + 1,
                },
            ],
        )
        .unwrap();
    let mut calls = 0;
    SagaIngress::sync_workflow(
        &mut actor,
        crate::SagaChoreographyEvent::SagaQuarantined {
            context: context.clone(),
            reason: "local failure".into(),
            step: "alpha_step".into(),
            participant_id: "alpha_step".into(),
        },
    )
    .on_terminal(|_, _| calls += 1)
    .apply();
    assert_eq!(calls, 1);

    // Duplicate replay once the Quarantined tombstone is durable must be ignored.
    SagaIngress::sync_workflow(
        &mut actor,
        crate::SagaChoreographyEvent::SagaQuarantined {
            context,
            reason: "local failure".into(),
            step: "alpha_step".into(),
            participant_id: "alpha_step".into(),
        },
    )
    .on_terminal(|_, _| calls += 1)
    .apply();
    assert_eq!(calls, 1);
}

#[tokio::test]
async fn terminal_callbacks_require_persisted_tombstone_in_every_mode() {
    use crate::SagaStateExt;
    for mode in 0..3 {
        for failed in [false, true] {
            let mut actor = WorkflowTestActor::default();
            actor
                .saga
                .attach_bus(crate::SagaChoreographyBus::new())
                .unwrap();
            let context = DeterministicContextBuilder::default()
                .with_saga_type("alpha_workflow")
                .build();
            actor
                .record_event_for_run_strict(
                    &context,
                    crate::ParticipantEvent::ParticipantRunRecorded {
                        saga_type: context.saga_type.clone(),
                        saga_started_at_millis: context.saga_started_at_millis,
                        recorded_at_millis: 1,
                    },
                )
                .unwrap();
            actor.saga_support_mut().record_saga_run_start_for_type(
                &context.saga_type,
                context.saga_id,
                context.saga_started_at_millis,
            );
            actor
                .saga
                .ensure_run_state(&context.saga_type, context.saga_id)
                .dependency_completions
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
                    0 => SagaIngress::sync_participant(&mut actor, event.clone())
                        .on_terminal(|_, _| external += 1)
                        .apply(),
                    1 => {
                        SagaIngress::async_participant(&mut actor, event.clone())
                            .on_terminal(|_, _| external += 1)
                            .apply()
                            .await
                    }
                    _ => SagaIngress::sync_workflow(&mut actor, event.clone())
                        .on_terminal(|_, _| external += 1)
                        .apply(),
                }
                if retry == 0 {
                    assert_eq!(external, 0);
                    assert_eq!(actor.terminal_hooks, 0);
                    assert!(
                        !actor
                            .saga
                            .is_terminal_latched_for_type(&context.saga_type, context.saga_id)
                    );
                    assert!(
                        actor
                            .saga
                            .dependency_completions_for_type(&context.saga_type, context.saga_id)
                            .is_some()
                    );
                    actor
                        .saga
                        .store
                        .fail
                        .store(false, std::sync::atomic::Ordering::Relaxed);
                } else {
                    assert_eq!(external, 1);
                    assert_eq!(actor.terminal_hooks, 1);
                    assert!(
                        actor
                            .saga
                            .dependency_completions_for_type(&context.saga_type, context.saga_id)
                            .is_none()
                    );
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
    let mut current_deadline = actor
        .saga
        .accepted_compensation_for_type(&context.saga_type, context.saga_id)
        .unwrap()
        .deadline_at_millis;
    let hard = actor
        .saga
        .accepted_compensation_for_type(&context.saga_type, context.saga_id)
        .unwrap()
        .hard_deadline_at_millis;
    // Skipping past the idle deadline must be rejected.
    assert!(matches!(
        actor
            .accepted_compensation(&context.saga_type, context.saga_id, execution.clone())
            .progress(current_deadline + 1),
        Err(crate::AcceptedStepError::AlreadyResolved { .. })
    ));
    // Valid renewals advance up to and cap at `hard`.
    let mut heartbeat = None;
    while current_deadline < hard {
        heartbeat = Some(
            actor
                .accepted_compensation(&context.saga_type, context.saga_id, execution.clone())
                .progress(current_deadline)
                .unwrap(),
        );
        current_deadline = actor
            .saga
            .accepted_compensation_for_type(&context.saga_type, context.saga_id)
            .unwrap()
            .deadline_at_millis;
    }
    let heartbeat = heartbeat.unwrap();
    assert!(
        matches!(heartbeat, crate::SagaChoreographyEvent::CompensationAccepted { deadline_at_millis, .. } if deadline_at_millis == hard)
    );
    let entries = actor
        .saga
        .store
        .read_for_saga_type(&context.saga_type, context.saga_id)
        .unwrap();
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
    // Expired renewal (past deadline / hard_deadline) must be rejected.
    assert!(matches!(
        actor
            .accepted_compensation(&context.saga_type, context.saga_id, execution.clone())
            .progress(hard + 1),
        Err(crate::AcceptedStepError::AlreadyResolved { .. })
    ));
    actor
        .saga
        .store
        .fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(
        actor
            .accepted_compensation(&context.saga_type, context.saga_id, execution)
            .progress(hard)
            .is_err()
    );
    assert_eq!(
        actor
            .saga
            .accepted_compensation_for_type(&context.saga_type, context.saga_id)
            .unwrap()
            .deadline_at_millis,
        hard
    );
}

#[test]
fn renewal_replay_matches_run_execution_and_phase_and_never_resurrects_completion() {
    let (mut actor, context, execution) = accepted_actor();
    let old = actor
        .saga
        .accepted_step_for_type(&context.saga_type, context.saga_id)
        .unwrap()
        .deadline_at_millis;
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
            .append_for_run(
                &context,
                crate::ParticipantEvent::AcceptedDeadlineRenewed {
                    context: context.clone(),
                    execution_id,
                    is_compensation,
                    deadline_at_millis: old + 500,
                    renewed_at_millis: old,
                },
            )
            .unwrap();
    }
    let entries = actor
        .saga
        .store
        .read_for_saga_type(&context.saga_type, context.saga_id)
        .unwrap();
    assert_eq!(
        recover_accepted_workflow_step_from_entries(&entries)
            .unwrap()
            .deadline_at_millis,
        old
    );
    actor
        .accepted_step(&context.saga_type, context.saga_id, execution.clone())
        .progress(old)
        .unwrap();
    let entries = actor
        .saga
        .store
        .read_for_saga_type(&context.saga_type, context.saga_id)
        .unwrap();
    assert_eq!(
        recover_accepted_workflow_step_from_entries(&entries)
            .unwrap()
            .deadline_at_millis,
        old + 1000
    );
    actor
        .accepted_step(&context.saga_type, context.saga_id, execution.clone())
        .complete(crate::AcceptedStepCompletion {
            completed_at_millis: old,
            output: vec![42],
            compensation_data: vec![],
        })
        .unwrap();
    actor
        .saga
        .store
        .append_for_run(
            &context,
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
            &actor
                .saga
                .store
                .read_for_saga_type(&context.saga_type, context.saga_id)
                .unwrap()
        )
        .is_none()
    );
}

#[cfg(feature = "lmdb")]
#[test]
fn renewed_deadlines_survive_lmdb_reopen() {
    let (mut actor, context, execution) = accepted_actor();
    let old = actor
        .saga
        .accepted_step_for_type(&context.saga_type, context.saga_id)
        .unwrap()
        .deadline_at_millis;
    actor
        .accepted_step(&context.saga_type, context.saga_id, execution)
        .progress(old)
        .unwrap();
    let entries = actor
        .saga
        .store
        .read_for_saga_type(&context.saga_type, context.saga_id)
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let store = crate::LmdbParticipantStore::open(dir.path(), "renewals").unwrap();
    store
        .append_batch_for_run(&context, entries.into_iter().map(|row| row.event).collect())
        .unwrap();
    drop(store);
    let store = crate::LmdbParticipantStore::open(dir.path(), "renewals").unwrap();
    let mut support = SagaParticipantSupport::new(store);
    let events = super::recover_participants_startup(
        &mut support,
        &[(context.step_name.as_ref(), context.saga_type.as_ref())],
    )
    .unwrap();
    assert!(
        matches!(&events[0], crate::SagaChoreographyEvent::StepAccepted { deadline_at_millis, .. } if *deadline_at_millis == old + 1000)
    );
    let accepted = support
        .accepted_step_for_type(&context.saga_type, context.saga_id)
        .unwrap();
    assert_eq!(accepted.deadline_at_millis, old + 1000);
    assert_eq!(accepted.saga_input, vec![7; 4096]);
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
    fn append_for_run(
        &self,
        context: &crate::SagaContext,
        event: crate::ParticipantEvent,
    ) -> Result<u64, crate::JournalError> {
        if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(crate::JournalError::Storage(
                "simulated append failure".into(),
            ));
        }
        self.commits
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.append_for_run(context, event)
    }
    fn append_batch_for_run(
        &self,
        context: &crate::SagaContext,
        events: Vec<crate::ParticipantEvent>,
    ) -> Result<Vec<u64>, crate::JournalError> {
        if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(crate::JournalError::Storage(
                "simulated batch failure".into(),
            ));
        }
        self.commits
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.append_batch_for_run(context, events)
    }
    fn read_for_saga_type(
        &self,
        saga_type: &str,
        saga_id: crate::SagaId,
    ) -> Result<Vec<crate::JournalEntry>, crate::JournalError> {
        self.reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.read_for_saga_type(saga_type, saga_id)
    }
    fn prune_for_saga_type(
        &self,
        saga_type: &str,
        saga_id: crate::SagaId,
    ) -> Result<(), crate::JournalError> {
        self.inner.prune_for_saga_type(saga_type, saga_id)
    }
    fn check_and_mark_for_run(
        &self,
        context: &crate::SagaContext,
        key: &str,
    ) -> Result<bool, crate::JournalError> {
        self.inner.check_and_mark_for_run(context, key)
    }
    fn remove_processed_for_run(
        &self,
        context: &crate::SagaContext,
        key: &str,
    ) -> Result<(), crate::JournalError> {
        self.inner.remove_processed_for_run(context, key)
    }
    fn list_sagas(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
        panic!("startup must use unresolved index")
    }
    fn admit_and_record_intent(
        &self,
        c: &crate::SagaContext,
        key: &str,
        trigger: &str,
    ) -> Result<crate::StoreAdmission, crate::JournalError> {
        if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(crate::JournalError::Storage(
                "simulated admission failure".into(),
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
    fn is_processed_for_run(
        &self,
        context: &crate::SagaContext,
        key: &str,
    ) -> Result<bool, crate::JournalError> {
        self.inner.is_processed_for_run(context, key)
    }
    fn append_batch_for_run_if_unchanged(
        &self,
        context: &crate::SagaContext,
        expected_last_seq: Option<u64>,
        events: Vec<crate::ParticipantEvent>,
    ) -> Result<Option<Vec<u64>>, crate::JournalError> {
        if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(crate::JournalError::Storage(
                "simulated atomic batch failure".into(),
            ));
        }
        let res =
            self.inner
                .append_batch_for_run_if_unchanged(context, expected_last_seq, events)?;
        if res.is_some() {
            self.commits
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(res)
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
    let now = actor.now_millis();
    actor
        .accept_step(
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
            now,
        )
        .unwrap();
    (actor, context, execution)
}

#[test]
fn startup_recovers_all_registered_workflows_across_unresolved_ids() {
    let (mut actor, mut context, _) = accepted_actor();
    context.saga_id = crate::SagaId::new(2);
    context.saga_type = "another".into();
    let now = actor.now_millis();
    actor
        .accept_step(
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
            now,
        )
        .unwrap();
    let mut support = SagaParticipantSupport::new(actor.saga.store);
    support
        .store
        .reads
        .store(0, std::sync::atomic::Ordering::Relaxed);
    let events = super::recover_participants_startup(
        &mut support,
        &[
            (context.step_name.as_ref(), "order_lifecycle"),
            (context.step_name.as_ref(), "another"),
        ],
    )
    .unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(support.accepted_workflow_step_count(), 2);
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
    let old = actor
        .saga
        .accepted_step_for_type(&context.saga_type, context.saga_id)
        .unwrap()
        .deadline_at_millis;
    actor
        .saga
        .store
        .fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(
        actor
            .accepted_step(&context.saga_type, context.saga_id, execution)
            .progress(old)
            .is_err()
    );
    assert_eq!(
        actor
            .saga
            .accepted_step_for_type(&context.saga_type, context.saga_id)
            .unwrap()
            .deadline_at_millis,
        old
    );
}

#[test]
fn renewal_records_compact_payload_free_evidence() {
    let (mut actor, context, execution) = accepted_actor();
    let now = actor
        .saga
        .accepted_step_for_type(&context.saga_type, context.saga_id)
        .unwrap()
        .deadline_at_millis;
    actor
        .accepted_step(&context.saga_type, context.saga_id, execution)
        .progress(now)
        .unwrap();
    let entries = actor
        .saga
        .store
        .read_for_saga_type(&context.saga_type, context.saga_id)
        .unwrap();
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
    let now = actor.now_millis();
    assert!(
        actor
            .accept_step(
                context,
                "worker".into(),
                crate::StepExecutionId::new("new"),
                crate::AcceptedStepPolicy {
                    idle_timeout: std::time::Duration::from_secs(1),
                    hard_timeout: std::time::Duration::from_secs(10),
                    timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga
                },
                vec![7],
                vec![],
                now,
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
        let entries = actor
            .saga
            .store
            .read_for_saga_type(&request.context.saga_type, request.context.saga_id)
            .unwrap();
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
        0 => SagaIngress::sync_participant(actor, event)
            .detached()
            .on_invalid(|_| panic!("invalid transition"))
            .on_emitted(|_, event| emitted.push(event.clone()))
            .apply(),
        1 => {
            SagaIngress::async_participant(actor, event)
                .detached()
                .on_invalid(|_| panic!("invalid transition"))
                .on_emitted(|_, event| emitted.push(event.clone()))
                .apply()
                .await
        }
        _ => SagaIngress::sync_workflow(actor, event)
            .detached()
            .on_invalid(|_| panic!("invalid transition"))
            .on_emitted(|_, event| emitted.push(event.clone()))
            .apply(),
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
                        assert_eq!(
                            actor
                                .saga
                                .accepted_step_for_type(&context.saga_type, context.saga_id)
                                .unwrap()
                                .saga_input,
                            vec![7]
                        );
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
                        let completed = actor
                            .accepted_step(
                                &context.saga_type,
                                context.saga_id,
                                crate::StepExecutionId::new("work"),
                            )
                            .complete(crate::AcceptedStepCompletion {
                                completed_at_millis: crate::SagaContext::now_millis(),
                                output: vec![42],
                                compensation_data: vec![9],
                            })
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
                        .read_for_saga_type(&context.saga_type, context.saga_id)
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
                        let recovered = super::recover_participant_startup_for_saga_type(
                            &mut actor.saga,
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

    SagaIngress::sync_workflow(&mut actor, event)
        .detached()
        .on_invalid(|event| emitted.borrow_mut().push(event.clone()))
        .on_emitted(|_actor, event| emitted.borrow_mut().push(event.clone()))
        .apply();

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
        .read_for_saga_type("beta_workflow", crate::SagaId::new(77))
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
    let now = actor
        .saga
        .accepted_step_for_type(&context.saga_type, context.saga_id)
        .unwrap()
        .deadline_at_millis;
    actor
        .accepted_step(&context.saga_type, context.saga_id, execution)
        .progress(now)
        .unwrap();
    let entries = actor
        .saga
        .store
        .read_for_saga_type(&context.saga_type, context.saga_id)
        .unwrap();
    assert_eq!(
        super::classify_recovery(&entries, now),
        super::RecoveryDecision::Continue
    );
}

#[test]
fn classify_recovery_continues_after_accepted_compensation_renewal_and_detects_panic_behind_tombstone()
 {
    let (mut actor, context, _) = accepted_actor();
    let exec = crate::StepExecutionId::new("comp_renew");
    super::accept_started_workflow_compensation(
        &mut actor,
        context.clone(),
        "worker".into(),
        exec.clone(),
        crate::AcceptedStepPolicy {
            idle_timeout: std::time::Duration::from_secs(1),
            hard_timeout: std::time::Duration::from_secs(10),
            timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
        },
        vec![1],
        vec![2],
    )
    .unwrap();
    let old = actor
        .saga
        .accepted_compensation_for_type(&context.saga_type, context.saga_id)
        .unwrap()
        .deadline_at_millis;
    actor
        .accepted_compensation(&context.saga_type, context.saga_id, exec)
        .progress(old)
        .unwrap();
    let entries = actor
        .saga
        .store
        .read_for_saga_type(&context.saga_type, context.saga_id)
        .unwrap();
    assert_eq!(
        super::classify_recovery(&entries, old + 500),
        super::RecoveryDecision::Continue
    );
    assert_eq!(
        super::classify_recovery(&entries, old + 50_000),
        super::RecoveryDecision::QuarantineStale
    );

    let pctx = DeterministicContextBuilder::default()
        .with_saga_id(91)
        .with_saga_type("alpha_workflow")
        .build();
    let reason =
        super::panic_quarantine_reason(super::ActiveSagaExecutionPhase::StepExecution, "boom");
    let panic_entries = vec![
        crate::JournalEntry {
            sequence: 1,
            recorded_at_millis: 1,
            event: crate::ParticipantEvent::ParticipantRunRecorded {
                saga_type: pctx.saga_type.clone(),
                saga_started_at_millis: pctx.saga_started_at_millis,
                recorded_at_millis: 1,
            },
        },
        crate::JournalEntry {
            sequence: 2,
            recorded_at_millis: 2,
            event: crate::ParticipantEvent::Quarantined {
                reason: reason.clone(),
                quarantined_at_millis: 2,
            },
        },
        crate::JournalEntry {
            sequence: 3,
            recorded_at_millis: 3,
            event: crate::ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: pctx.saga_type,
                saga_started_at_millis: pctx.saga_started_at_millis,
                outcome: crate::ParticipantTerminalKind::Quarantined,
                reason,
                recorded_at_millis: 3,
            },
        },
    ];
    assert_eq!(
        super::classify_recovery(&panic_entries, 10),
        super::RecoveryDecision::ReplayPanicQuarantine
    );
}

#[test]
fn expired_accepted_rejection_replays_idempotently_and_blocks_late_completion() {
    let mut actor = WorkflowTestActor::default();
    let context = DeterministicContextBuilder::default().build();
    let exec = crate::StepExecutionId::new("exp");
    let now = actor.now_millis();
    actor
        .accept_step(
            context.clone(),
            "worker".into(),
            exec.clone(),
            crate::AcceptedStepPolicy {
                idle_timeout: std::time::Duration::from_millis(1),
                hard_timeout: std::time::Duration::from_millis(1),
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: false,
                },
            },
            vec![7],
            vec![],
            now,
        )
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));
    let mut support = SagaParticipantSupport::new(actor.saga.store);
    let first = super::recover_participant_startup_for_saga_type(
        &mut support,
        context.step_name.as_ref(),
        context.saga_type.as_ref(),
    )
    .unwrap();
    assert!(matches!(
        first.as_slice(),
        [crate::SagaChoreographyEvent::StepFailed {
            requires_compensation: false,
            ..
        }]
    ));
    assert_eq!(support.accepted_workflow_step_count(), 0);
    let len_after_first = support
        .store
        .read_for_saga_type(&context.saga_type, context.saga_id)
        .unwrap()
        .len();
    let second = super::recover_participants_startup(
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
        support
            .store
            .read_for_saga_type(&context.saga_type, context.saga_id)
            .unwrap()
            .len(),
        len_after_first
    );
    // Completing the expired rejected step must fail, never emit StepCompleted.
    let mut recovered_actor = WorkflowTestActor {
        saga: support,
        ..Default::default()
    };
    let complete_res = recovered_actor
        .accepted_step(&context.saga_type, context.saga_id, exec)
        .complete(crate::AcceptedStepCompletion {
            completed_at_millis: crate::SagaContext::now_millis(),
            output: vec![1],
            compensation_data: vec![],
        });
    assert!(!matches!(
        complete_res,
        Ok(crate::SagaChoreographyEvent::StepCompleted { .. })
    ));
}

#[test]
fn unpublished_non_panic_quarantine_does_not_consume_key_until_published() {
    let (mut actor, context, execution) = accepted_actor();
    let past_hard = actor
        .saga
        .accepted_step_for_type(&context.saga_type, context.saga_id)
        .unwrap()
        .hard_deadline_at_millis
        + 1;
    let _ = resolve_accepted_timeout_for_type(
        &mut actor,
        &context.saga_type,
        context.saga_id,
        execution,
        true,
        past_hard,
    )
    .unwrap();
    // Without tombstone, test replay semantics by stripping the terminal row.
    let entries = actor
        .saga
        .store
        .read_for_saga_type(&context.saga_type, context.saga_id)
        .unwrap();
    let raw_store = InMemoryParticipantStore::new();
    for row in entries {
        if !matches!(
            row.event,
            crate::ParticipantEvent::ParticipantTerminalRecorded { .. }
        ) {
            raw_store.append_for_run(&context, row.event).unwrap();
        }
    }
    let bus = crate::SagaChoreographyBus::new();
    let received = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let received_clone = std::sync::Arc::clone(&received);
    let _sub = bus
        .subscribe_checked_fn(&context.saga_type, move |_| {
            received_clone.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            true
        })
        .unwrap();
    let mut support = SagaParticipantSupport::new(raw_store);
    support.attach_bus(bus).unwrap();
    // Non-publishing recover MUST NOT consume PANIC_QUARANTINE_PUBLISH_KEY.
    let first = super::recover_participant_startup_for_saga_type(
        &mut support,
        context.step_name.as_ref(),
        context.saga_type.as_ref(),
    )
    .unwrap();
    assert!(matches!(
        first.as_slice(),
        [crate::SagaChoreographyEvent::SagaQuarantined { .. }]
    ));
    let published = super::recover_and_publish_participant_startup(
        &mut support,
        &[(context.step_name.as_ref(), context.saga_type.as_ref())],
    )
    .unwrap();
    assert_eq!(published, 1);
    assert_eq!(received.load(std::sync::atomic::Ordering::Relaxed), 1);
    let published_again = super::recover_and_publish_participant_startup(
        &mut support,
        &[(context.step_name.as_ref(), context.saga_type.as_ref())],
    )
    .unwrap();
    assert_eq!(published_again, 0);
}

#[tokio::test]
async fn detached_bus_4arg_ingress_fails_closed_without_running_side_effects() {
    for mode in 0u64..3 {
        let mut actor = WorkflowTestActor::default();
        let context = DeterministicContextBuilder::default()
            .with_saga_id(300 + mode)
            .with_saga_type("alpha_workflow")
            .build();
        let mut invalid = Vec::new();
        let event = crate::SagaChoreographyEvent::SagaStarted {
            context: context.clone(),
            payload: vec![1],
        };
        match mode {
            0 => super::SagaIngress::sync_participant(&mut actor, event)
                .on_invalid(|ev| invalid.push(ev.clone()))
                .apply(),
            1 => {
                super::SagaIngress::async_participant(&mut actor, event)
                    .on_invalid(|ev| invalid.push(ev.clone()))
                    .apply()
                    .await
            }
            _ => super::SagaIngress::sync_workflow(&mut actor, event)
                .on_invalid(|ev| invalid.push(ev.clone()))
                .apply(),
        }
        assert_eq!(actor.alpha_calls, 0);
        assert!(matches!(
            invalid.as_slice(),
            [crate::SagaChoreographyEvent::SagaQuarantined { .. }]
        ));
        assert!(
            actor
                .saga
                .is_terminal_latched_for_type(&context.saga_type, context.saga_id)
        );
    }
}

#[test]
fn async_pre_future_panic_and_dispatch_panic_quarantine_durably() {
    struct PreFuturePanicActor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        panic_on: u8,
    }
    impl HasSagaParticipantSupport for PreFuturePanicActor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl crate::AsyncSagaParticipant for PreFuturePanicActor {
        fn step_name(&self) -> &str {
            "p"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["wf"]
        }
        fn execute_step<'a>(
            &'a mut self,
            _: &'a crate::SagaContext,
            _: &'a [u8],
        ) -> crate::SagaBoxFuture<'a, Result<StepOutput, crate::StepError>> {
            if self.panic_on == 0 {
                panic!("pre-future execute panic");
            }
            Box::pin(async move {
                Ok(StepOutput::CompletedWithEffect {
                    output: vec![1],
                    compensation_data: vec![2],
                    effect: "stripe".into(),
                })
            })
        }
        fn dispatch_effect<'a>(
            &'a mut self,
            _: &'a crate::EffectDispatchRequest<'a>,
        ) -> crate::SagaBoxFuture<
            'a,
            Result<crate::EffectDispatchOutcome, crate::EffectDispatchError>,
        > {
            if self.panic_on == 1 {
                panic!("pre-future dispatch panic");
            }
            Box::pin(async move {
                Ok(crate::EffectDispatchOutcome::Durable {
                    receipt: "r".into(),
                })
            })
        }
        fn compensate_step<'a>(
            &'a mut self,
            _: &'a crate::SagaContext,
            _: &'a [u8],
        ) -> crate::SagaBoxFuture<'a, Result<crate::CompensationOutput, crate::CompensationError>>
        {
            panic!("pre-future compensate panic");
        }
    }

    // execute_step pre-future panic
    let mut a0 = PreFuturePanicActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        panic_on: 0,
    };
    let c0 = DeterministicContextBuilder::default()
        .with_saga_id(401)
        .with_saga_type("wf")
        .build();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        rt.block_on(
            super::SagaIngress::async_participant(
                &mut a0,
                crate::SagaChoreographyEvent::SagaStarted {
                    context: c0.clone(),
                    payload: vec![1],
                },
            )
            .detached()
            .apply(),
        )
    }));
    assert!(res.is_err());
    let entries0 = a0.saga.store.read_for_saga_type("wf", c0.saga_id).unwrap();
    assert!(super::panic_quarantine_reason_from_entries(&entries0).is_some());

    // dispatch_effect pre-future panic retains effect reconciliation evidence
    let mut a1 = PreFuturePanicActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        panic_on: 1,
    };
    let c1 = DeterministicContextBuilder::default()
        .with_saga_id(402)
        .with_saga_type("wf")
        .build();
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        rt.block_on(
            super::SagaIngress::async_participant(
                &mut a1,
                crate::SagaChoreographyEvent::SagaStarted {
                    context: c1.clone(),
                    payload: vec![1],
                },
            )
            .detached()
            .apply(),
        )
    }));
    assert!(res.is_err());
    let entries1 = a1.saga.store.read_for_saga_type("wf", c1.saga_id).unwrap();
    assert!(entries1.iter().any(|e| matches!(
        &e.event,
        crate::ParticipantEvent::ParticipantEffectReconciliationEvidence { effect, .. }
            if effect.as_deref() == Some("stripe")
    )));
    assert!(super::panic_quarantine_reason_from_entries(&entries1).is_some());
}

#[test]
fn mid_dispatch_drop_does_not_compensate_on_live_compensation_requested() {
    use std::future::Future;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

    fn noop_waker() -> Waker {
        fn clone(_: *const ()) -> RawWaker {
            RawWaker::new(std::ptr::null(), &VTABLE)
        }
        fn noop(_: *const ()) {}
        static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);
        // SAFETY: vtable functions are no-ops and ignore the null pointer.
        unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
    }

    struct PendingDispatchActor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        comp_calls: std::sync::Arc<AtomicUsize>,
    }
    impl HasSagaParticipantSupport for PendingDispatchActor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl crate::AsyncSagaParticipant for PendingDispatchActor {
        fn step_name(&self) -> &str {
            "charge"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["pay_wf"]
        }
        fn execute_step<'a>(
            &'a mut self,
            _: &'a crate::SagaContext,
            _: &'a [u8],
        ) -> crate::SagaBoxFuture<'a, Result<StepOutput, crate::StepError>> {
            Box::pin(async move {
                Ok(StepOutput::CompletedWithEffect {
                    output: vec![1],
                    compensation_data: vec![9],
                    effect: "charge_card".into(),
                })
            })
        }
        fn dispatch_effect<'a>(
            &'a mut self,
            _: &'a crate::EffectDispatchRequest<'a>,
        ) -> crate::SagaBoxFuture<
            'a,
            Result<crate::EffectDispatchOutcome, crate::EffectDispatchError>,
        > {
            Box::pin(std::future::pending())
        }
        fn compensate_step<'a>(
            &'a mut self,
            _: &'a crate::SagaContext,
            _: &'a [u8],
        ) -> crate::SagaBoxFuture<'a, Result<crate::CompensationOutput, crate::CompensationError>>
        {
            self.comp_calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move { Ok(crate::CompensationOutput::Completed) })
        }
    }

    let comp_calls = std::sync::Arc::new(AtomicUsize::new(0));
    let mut actor = PendingDispatchActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        comp_calls: std::sync::Arc::clone(&comp_calls),
    };
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(505)
        .with_saga_type("pay_wf")
        .build();
    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    {
        let mut fut = std::pin::pin!(
            super::SagaIngress::async_participant(
                &mut actor,
                crate::SagaChoreographyEvent::SagaStarted {
                    context: ctx.clone(),
                    payload: vec![1],
                },
            )
            .detached()
            .apply(),
        );
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        // Dropping `fut` cancels mid-dispatch_effect.
    }
    assert!(
        actor
            .saga
            .saga_state_for_type("pay_wf", ctx.saga_id)
            .is_none()
    );
    let comp_req = crate::testkit::compensation_requested(
        ctx.clone(),
        "downstream",
        "failed",
        vec!["charge".into()],
    );
    {
        let mut fut = std::pin::pin!(
            super::SagaIngress::async_participant(&mut actor, comp_req)
                .detached()
                .apply(),
        );
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Ready(())));
    }
    assert_eq!(comp_calls.load(Ordering::Relaxed), 0);
    assert!(
        actor
            .saga
            .is_terminal_latched_for_type("pay_wf", ctx.saga_id),
        "dropped mid-dispatch async future must quarantine immediately on reconcile"
    );
    let entries = actor
        .saga
        .store
        .read_for_saga_type("pay_wf", ctx.saga_id)
        .unwrap();
    assert!(
        entries
            .iter()
            .any(|e| matches!(e.event, crate::ParticipantEvent::Quarantined { .. })),
        "dropped mid-dispatch async future must persist durable quarantine"
    );
}

#[test]
fn complete_accepted_async_workflow_compensation_fires_hook_and_poll_comp_timeouts() {
    struct AsyncCompActor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        comp_hooks: usize,
    }
    struct AsyncCompWorkflow;
    static ASYNC_COMP_WF: AsyncCompWorkflow = AsyncCompWorkflow;
    static ASYNC_COMP_WFS: [&'static dyn crate::AsyncSagaWorkflowParticipant<AsyncCompActor>; 1] =
        [&ASYNC_COMP_WF];
    impl HasSagaParticipantSupport for AsyncCompActor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl crate::HasAsyncSagaWorkflowParticipants for AsyncCompActor {
        fn async_saga_workflows()
        -> &'static [&'static dyn crate::AsyncSagaWorkflowParticipant<Self>] {
            &ASYNC_COMP_WFS
        }
    }
    impl crate::AsyncSagaWorkflowParticipant<AsyncCompActor> for AsyncCompWorkflow {
        fn step_name(&self) -> &'static str {
            "async_comp_step"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["async_comp_wf"]
        }
        fn execute_step<'a>(
            &'a self,
            _: &'a mut AsyncCompActor,
            _: &'a crate::SagaContext,
            _: &'a [u8],
        ) -> crate::SagaBoxFuture<'a, Result<StepOutput, crate::StepError>> {
            Box::pin(async move {
                Ok(StepOutput::Completed {
                    output: vec![],
                    compensation_data: vec![1],
                })
            })
        }
        fn compensate_step<'a>(
            &'a self,
            _: &'a mut AsyncCompActor,
            _: &'a crate::SagaContext,
            _: &'a [u8],
        ) -> crate::SagaBoxFuture<'a, Result<crate::CompensationOutput, crate::CompensationError>>
        {
            Box::pin(async move { Ok(crate::CompensationOutput::Completed) })
        }
        fn on_compensation_completed(&self, actor: &mut AsyncCompActor, _: &crate::SagaContext) {
            actor.comp_hooks += 1;
        }
    }

    let mut actor = AsyncCompActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        comp_hooks: 0,
    };
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(601)
        .with_saga_type("async_comp_wf")
        .with_step_name("async_comp_step")
        .build();
    let exec = crate::StepExecutionId::new("c1");
    super::accept_started_workflow_compensation(
        &mut actor,
        ctx.clone(),
        "pid".into(),
        exec.clone(),
        crate::AcceptedStepPolicy {
            idle_timeout: std::time::Duration::from_secs(1),
            hard_timeout: std::time::Duration::from_secs(10),
            timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
        },
        vec![],
        vec![1],
    )
    .unwrap();
    let completed = {
        use crate::SagaStateExt;
        actor
            .accepted_compensation("async_comp_wf", ctx.saga_id, exec)
            .complete_async_workflow(crate::AcceptedCompensationCompletion {
                completed_at_millis: crate::SagaContext::now_millis(),
            })
            .unwrap()
    };
    assert!(matches!(
        completed,
        crate::SagaChoreographyEvent::CompensationCompleted { .. }
    ));
    assert_eq!(actor.comp_hooks, 1);

    // Poll accepted compensation timeout quarantines durably.
    let ctx2 = DeterministicContextBuilder::default()
        .with_saga_id(602)
        .with_saga_type("async_comp_wf")
        .with_step_name("async_comp_step")
        .build();
    super::accept_started_workflow_compensation(
        &mut actor,
        ctx2.clone(),
        "pid".into(),
        crate::StepExecutionId::new("c2"),
        crate::AcceptedStepPolicy {
            idle_timeout: std::time::Duration::from_millis(10),
            hard_timeout: std::time::Duration::from_millis(50),
            timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
        },
        vec![],
        vec![1],
    )
    .unwrap();
    let hard = actor
        .saga
        .accepted_compensation_for_type("async_comp_wf", ctx2.saga_id)
        .unwrap()
        .hard_deadline_at_millis;
    let timed_out = super::poll_accepted_compensation_timeouts(&mut actor, hard + 1);
    assert!(matches!(
        timed_out.as_slice(),
        [crate::SagaChoreographyEvent::SagaQuarantined { .. }]
    ));
    assert!(
        actor
            .saga
            .is_terminal_latched_for_type("async_comp_wf", ctx2.saga_id)
    );
}

#[test]
fn anyof_open_work_escalates_saga_completed_and_untouched_skips_tombstone() {
    use crate::SagaStateExt;

    let mut actor = WorkflowTestActor {
        dependencies: DependencySpec::AnyOf(&["upstream", "other"]),
        ..Default::default()
    };
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(701)
        .with_saga_type("any_workflow")
        .build();
    // Untouched saga skips writing ParticipantTerminalRecorded on SagaCompleted.
    super::SagaIngress::sync_participant(
        &mut actor,
        crate::SagaChoreographyEvent::SagaCompleted {
            context: ctx.clone(),
        },
    )
    .detached()
    .apply();
    assert!(
        actor
            .saga
            .store
            .read_for_saga_type("any_workflow", ctx.saga_id)
            .unwrap()
            .is_empty()
    );

    // Open AnyOf participant work escalates SagaCompleted to Quarantined.
    let ctx2 = DeterministicContextBuilder::default()
        .with_saga_id(702)
        .with_saga_type("any_workflow")
        .build();
    assert!(
        actor
            .admit_participant_event_strict(&ctx2)
            .unwrap()
            .is_admitted()
    );
    actor
        .record_event_for_run_strict(
            &ctx2,
            crate::ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 10,
            },
        )
        .unwrap();
    let mut completed_hooks = 0;
    super::SagaIngress::sync_participant(
        &mut actor,
        crate::SagaChoreographyEvent::SagaCompleted {
            context: ctx2.clone(),
        },
    )
    .detached()
    .on_terminal(|_, _| completed_hooks += 1)
    .apply();
    assert_eq!(completed_hooks, 0);
    assert_eq!(
        actor.terminal_run_outcome_strict(&ctx2).unwrap(),
        Some(crate::ParticipantTerminalKind::Quarantined)
    );
}

#[test]
fn pre_admission_quarantine_run_does_not_affect_completed_run_one_or_trip_legacy() {
    use crate::SagaStateExt;

    let mut actor = WorkflowTestActor::default();
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(801)
        .with_saga_type("alpha_workflow")
        .build();
    assert!(
        actor
            .admit_participant_event_strict(&r1)
            .unwrap()
            .is_admitted()
    );
    actor
        .retain_terminal_saga_strict(&r1, crate::ParticipantTerminalKind::Completed, "done")
        .unwrap();
    let mut r2 = r1.clone();
    r2.saga_started_at_millis += 10;
    let who = crate::helpers::Who::from_parts("alpha_step", "alpha_step".into());
    assert!(crate::helpers::quarantine_run(
        &mut actor,
        &who,
        &r2,
        None,
        None,
        "pre-admission failure".into(),
        r2.saga_started_at_millis,
        &mut |_| {},
    ));
    let entries = actor
        .saga
        .store
        .read_for_saga_type("alpha_workflow", r1.saga_id)
        .unwrap();
    assert!(!crate::state_ext::has_legacy_untyped_entries(&entries));
    assert_eq!(
        actor.terminal_run_outcome_strict(&r1).unwrap(),
        Some(crate::ParticipantTerminalKind::Completed)
    );
    assert_eq!(
        actor.terminal_run_outcome_strict(&r2).unwrap(),
        Some(crate::ParticipantTerminalKind::Quarantined)
    );
}

/// Property-based tests for the runtime FSM.
///
/// These pin the full (state × event) transition matrix and the journal-replay
/// contract with `proptest`.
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

#[test]
fn late_accepted_step_quarantine_of_failed_older_run_fences_active_successor() {
    use crate::SagaStateExt;

    let mut actor = WorkflowTestActor::default();
    actor
        .saga
        .attach_bus(crate::SagaChoreographyBus::new())
        .unwrap();
    let now = actor.now_millis();
    let policy = crate::AcceptedStepPolicy {
        idle_timeout: std::time::Duration::from_secs(60),
        hard_timeout: std::time::Duration::from_secs(120),
        timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
    };

    let mut ctx1 = DeterministicContextBuilder::default()
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .build();
    ctx1.saga_started_at_millis = 100;
    ctx1.event_timestamp_millis = now;
    let saga_id = ctx1.saga_id;
    let exec1 = crate::StepExecutionId::new("exec_r1");
    actor
        .record_event_for_run_strict(
            &ctx1,
            crate::ParticipantEvent::ParticipantRunRecorded {
                saga_type: ctx1.saga_type.clone(),
                saga_started_at_millis: ctx1.saga_started_at_millis,
                recorded_at_millis: now,
            },
        )
        .unwrap();
    let _ = actor
        .accept_step(
            ctx1.clone(),
            "alpha_step".into(),
            exec1.clone(),
            policy.clone(),
            vec![10],
            vec![11],
            now,
        )
        .unwrap();
    actor
        .record_event_for_run_strict(
            &ctx1,
            crate::ParticipantEvent::StepExecutionFailed {
                error: "r1 clean failure".into(),
                requires_compensation: false,
                failed_at_millis: now + 1,
            },
        )
        .unwrap();
    actor
        .retain_terminal_saga_strict(
            &ctx1,
            crate::ParticipantTerminalKind::Failed,
            "r1 clean failure",
        )
        .unwrap();

    // Admit successor R2 (t = 200) and accept active work.
    let mut ctx2 = ctx1.clone();
    ctx2.saga_started_at_millis = 200;
    ctx2.event_timestamp_millis = now + 2;
    let exec2 = crate::StepExecutionId::new("exec_r2");
    actor
        .record_event_for_run_strict(
            &ctx2,
            crate::ParticipantEvent::ParticipantRunRecorded {
                saga_type: ctx2.saga_type.clone(),
                saga_started_at_millis: ctx2.saga_started_at_millis,
                recorded_at_millis: now + 2,
            },
        )
        .unwrap();
    actor
        .saga_support_mut()
        .unlatch_terminal_scope("alpha_workflow", saga_id);
    let _ = actor
        .accept_step(
            ctx2.clone(),
            "alpha_step".into(),
            exec2.clone(),
            policy,
            vec![20],
            vec![21],
            now + 2,
        )
        .unwrap();

    // Late completion arrives for R1's execution id.
    let late = actor
        .accepted_step("alpha_workflow", saga_id, exec1)
        .complete(crate::AcceptedStepCompletion {
            output: vec![99],
            compensation_data: vec![98],
            completed_at_millis: now + 3,
        })
        .unwrap();
    assert!(matches!(
        late,
        crate::SagaChoreographyEvent::SagaQuarantined { ref context, .. }
            if context.saga_started_at_millis == 100
    ));

    // Active successor R2 must be fenced (no split-brain) while keeping R2's run token (200).
    assert_eq!(
        actor
            .saga
            .run_state("alpha_workflow", saga_id)
            .and_then(|run| run.run_started_at_millis),
        Some(200)
    );
    assert!(
        actor
            .saga
            .is_terminal_latched_for_type("alpha_workflow", saga_id)
    );
    assert!(
        actor
            .saga
            .accepted_step_for_type("alpha_workflow", saga_id)
            .is_none()
    );
    assert!(matches!(
        actor.saga.saga_state_for_type("alpha_workflow", saga_id),
        Some(crate::SagaStateEntry::Quarantined(_))
    ));

    // Startup recovery must replay quarantine for R2 and keep R2 fenced.
    let mut restarted = SagaParticipantSupport::new(std::mem::take(&mut actor.saga.store));
    let recovered =
        super::recover_participants_startup(&mut restarted, &[("alpha_step", "alpha_workflow")])
            .unwrap();
    assert!(
        recovered
            .iter()
            .any(|ev| matches!(ev, crate::SagaChoreographyEvent::SagaQuarantined { .. })),
        "expected quarantine replay on startup for fenced successor: {recovered:?}"
    );
    assert_eq!(
        restarted
            .run_state("alpha_workflow", saga_id)
            .and_then(|run| run.run_started_at_millis),
        Some(200)
    );
    assert!(restarted.is_terminal_latched_for_type("alpha_workflow", saga_id));
    assert!(
        restarted
            .accepted_step_for_type("alpha_workflow", saga_id)
            .is_none()
    );
}

#[test]
fn pb01_workflow_resolution_failure_emits_quarantine_and_ignores_terminal() {
    let mut actor = WorkflowTestActor::default();
    let bus = crate::SagaChoreographyBus::new();
    actor.saga.attach_bus(bus).unwrap();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_type("dup_wf")
        .with_step_name("step_a")
        .build();
    let mut invalid = Vec::new();
    let mut probe_a = DuplicateProbeActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
    };
    super::SagaIngress::sync_workflow(
        &mut probe_a,
        crate::SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: vec![1],
        },
    )
    .detached()
    .on_invalid(|ev| invalid.push(ev.clone()))
    .apply();
    assert!(matches!(
        invalid.as_slice(),
        [crate::SagaChoreographyEvent::SagaQuarantined { step, participant_id, .. }]
            if step.as_ref() == "step_a" && participant_id.as_ref() == "step_a"
    ));

    invalid.clear();
    let mut probe_b = DuplicateProbeActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
    };
    super::SagaIngress::sync_workflow(
        &mut probe_b,
        crate::SagaChoreographyEvent::SagaCompleted { context: ctx },
    )
    .detached()
    .on_invalid(|ev| invalid.push(ev.clone()))
    .apply();
    assert!(invalid.is_empty());
}

struct DuplicateProbeActor {
    saga: SagaParticipantSupport<InMemoryParticipantStore>,
}
struct DupWfA;
struct DupWfB;
static DUP_WF_A: DupWfA = DupWfA;
static DUP_WF_B: DupWfB = DupWfB;
static DUP_WFS: [&'static dyn SagaWorkflowParticipant<DuplicateProbeActor>; 2] =
    [&DUP_WF_A, &DUP_WF_B];
impl HasSagaParticipantSupport for DuplicateProbeActor {
    type Store = InMemoryParticipantStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}
impl HasSagaWorkflowParticipants for DuplicateProbeActor {
    fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
        &DUP_WFS
    }
}
impl SagaWorkflowParticipant<DuplicateProbeActor> for DupWfA {
    fn step_name(&self) -> &'static str {
        "a"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["dup_wf"]
    }
    fn execute_step(
        &self,
        _: &mut DuplicateProbeActor,
        _: &crate::SagaContext,
        _: &[u8],
    ) -> Result<StepOutput, crate::StepError> {
        unreachable!()
    }
    fn compensate_step(
        &self,
        _: &mut DuplicateProbeActor,
        _: &crate::SagaContext,
        _: &[u8],
    ) -> Result<crate::CompensationOutput, crate::CompensationError> {
        unreachable!()
    }
}
impl SagaWorkflowParticipant<DuplicateProbeActor> for DupWfB {
    fn step_name(&self) -> &'static str {
        "b"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["dup_wf"]
    }
    fn execute_step(
        &self,
        _: &mut DuplicateProbeActor,
        _: &crate::SagaContext,
        _: &[u8],
    ) -> Result<StepOutput, crate::StepError> {
        unreachable!()
    }
    fn compensate_step(
        &self,
        _: &mut DuplicateProbeActor,
        _: &crate::SagaContext,
        _: &[u8],
    ) -> Result<crate::CompensationOutput, crate::CompensationError> {
        unreachable!()
    }
}

#[test]
fn pb03_recovery_replays_tombstoned_quarantine_preserves_pid_and_rejects_dup_registration() {
    use crate::SagaStateExt;
    let mut actor = WorkflowTestActor::default();
    let bus = crate::SagaChoreographyBus::new();
    let received = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let recv_clone = std::sync::Arc::clone(&received);
    let _sub = bus
        .subscribe_checked_fn("alpha_workflow", move |ev| {
            if matches!(ev, crate::SagaChoreographyEvent::SagaQuarantined { .. }) {
                recv_clone.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            true
        })
        .unwrap();
    actor.saga.attach_bus(bus.clone()).unwrap();

    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(601)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .build();
    let exec = crate::StepExecutionId::new("exec_pid");
    let accept_now = actor.now_millis();
    let _ = actor
        .accept_step(
            ctx.clone(),
            "billing_worker".into(),
            exec.clone(),
            crate::AcceptedStepPolicy {
                idle_timeout: std::time::Duration::from_secs(60),
                hard_timeout: std::time::Duration::from_secs(120),
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
            },
            vec![1],
            vec![2],
            accept_now,
        )
        .unwrap();
    // Follow with a non-participant-id row and a tombstoned Quarantine.
    actor
        .record_batch_for_run_strict(
            &ctx,
            vec![
                crate::ParticipantEvent::AcceptedDeadlineRenewed {
                    context: ctx.clone(),
                    execution_id: exec,
                    is_compensation: false,
                    deadline_at_millis: actor.now_millis() + 1000,
                    renewed_at_millis: actor.now_millis(),
                },
                crate::ParticipantEvent::Quarantined {
                    reason: "boom".into(),
                    quarantined_at_millis: actor.now_millis(),
                },
                crate::ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: ctx.saga_type.clone(),
                    saga_started_at_millis: ctx.saga_started_at_millis,
                    outcome: crate::ParticipantTerminalKind::Quarantined,
                    reason: "boom".into(),
                    recorded_at_millis: actor.now_millis(),
                },
            ],
        )
        .unwrap();

    // Duplicate registration rejected.
    let mut dup_support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
    assert!(matches!(
        super::recover_participants_startup(
            &mut dup_support,
            &[("s1", "alpha_workflow"), ("s2", "alpha_workflow")]
        ),
        Err(super::RecoveryCollectionError::DuplicateRegistration { .. })
    ));

    // Tombstoned quarantine replays and preserves participant_id.
    let mut restarted = SagaParticipantSupport::new(std::mem::take(&mut actor.saga.store));
    restarted.attach_bus(bus).unwrap();
    let recovered =
        super::recover_participants_startup(&mut restarted, &[("alpha_step", "alpha_workflow")])
            .unwrap();
    assert!(matches!(
        recovered.as_slice(),
        [crate::SagaChoreographyEvent::SagaQuarantined { participant_id, .. }]
            if participant_id.as_ref() == "billing_worker"
    ));
    let published = super::recover_and_publish_participant_startup(
        &mut restarted,
        &[("alpha_step", "alpha_workflow")],
    )
    .unwrap();
    assert_eq!(published, 1);
    assert_eq!(received.load(std::sync::atomic::Ordering::Relaxed), 1);
    // Collection remains safe to use before binding to a durable resolver.
    let replay_after_publish =
        super::recover_participants_startup(&mut restarted, &[("alpha_step", "alpha_workflow")])
            .unwrap();
    assert!(matches!(
        replay_after_publish.as_slice(),
        [crate::SagaChoreographyEvent::SagaQuarantined { .. }]
    ));
    assert_eq!(
        super::recover_and_publish_participant_startup(
            &mut restarted,
            &[("alpha_step", "alpha_workflow")],
        )
        .unwrap(),
        0
    );
    assert_eq!(received.load(std::sync::atomic::Ordering::Relaxed), 1);
}

#[test]
fn pb08_1_dropped_async_phase_marks_active_slot_cancelled() {
    use std::future::Future;
    use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};
    fn noop_waker() -> Waker {
        fn clone(_: *const ()) -> RawWaker {
            RawWaker::new(std::ptr::null(), &VTABLE)
        }
        fn noop(_: *const ()) {}
        static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);
        // SAFETY: vtable functions are no-ops and ignore the null pointer.
        unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
    }
    let mut actor = WorkflowTestActor::default();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(777)
        .with_saga_type("alpha_workflow")
        .build();
    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    {
        let mut fut = std::pin::pin!(super::run_async_phase_quarantined(
            &mut actor,
            &ctx,
            super::ActiveSagaExecutionPhase::StepExecution,
            ("alpha_step", "alpha_step"),
            |_| async { std::future::pending::<()>().await },
        ));
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    }
    assert!(
        actor
            .active_saga_execution_slot()
            .as_ref()
            .is_some_and(super::ActiveSagaExecution::is_cancelled)
    );
}

#[test]
fn pb10_accepted_lifecycle_publish_failed_detached_bus_and_mark_failed_guard() {
    use crate::SagaStateExt;
    // Detached bus check runs BEFORE durable mutation.
    let mut detached = WorkflowTestActor::default();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(810)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .build();
    let exec = crate::StepExecutionId::new("exec_detached");
    let detached_now = detached.now_millis();
    let _ = detached
        .accept_step(
            ctx.clone(),
            "worker".into(),
            exec.clone(),
            crate::AcceptedStepPolicy {
                idle_timeout: std::time::Duration::from_secs(60),
                hard_timeout: std::time::Duration::from_secs(120),
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: false,
                },
            },
            vec![1],
            vec![],
            detached_now,
        )
        .unwrap();
    let completed_at = detached.now_millis();
    let err = detached
        .accepted_step("alpha_workflow", ctx.saga_id, exec.clone())
        .complete_and_publish(crate::AcceptedStepCompletion {
            completed_at_millis: completed_at,
            output: vec![9],
            compensation_data: vec![],
        })
        .unwrap_err();
    assert!(matches!(err, crate::AcceptedStepError::Durability { .. }));
    assert!(
        detached
            .saga
            .has_accepted_workflow_step_for_type("alpha_workflow", ctx.saga_id)
    );

    // Publish failure after commit returns AcceptedStepError::PublishFailed with committed event.
    struct Pb10Contract;
    impl crate::SagaWorkflowContract for Pb10Contract {
        fn saga_type() -> &'static str {
            "alpha_workflow"
        }
        fn first_step() -> &'static str {
            "alpha_step"
        }
        fn steps() -> &'static [crate::SagaWorkflowStepContract] {
            &[crate::SagaWorkflowStepContract {
                step_name: "alpha_step",
                participant_id: "worker",
                depends_on: crate::DependencySpec::OnSagaStart,
            }]
        }
        fn terminal_policy() -> crate::TerminalPolicy {
            crate::TerminalPolicy::new_unchecked(
                "alpha_workflow".into(),
                "pb10".into(),
                crate::FailureAuthority::AnyParticipant,
                crate::SuccessCriteria::AllOf(std::iter::once("alpha_step".into()).collect()),
                std::time::Duration::from_secs(60),
                std::time::Duration::from_secs(60),
                Self::steps(),
            )
        }
    }
    let bus = crate::SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<Pb10Contract>()
        .unwrap();
    let _sub = bus
        .subscribe_workflow_step_fn("alpha_workflow", "alpha_step", |_| false)
        .unwrap();
    detached.saga.attach_bus(bus).unwrap();
    let completed_at = detached.now_millis();
    let err = detached
        .accepted_step("alpha_workflow", ctx.saga_id, exec.clone())
        .complete_and_publish(crate::AcceptedStepCompletion {
            completed_at_millis: completed_at,
            output: vec![9],
            compensation_data: vec![],
        })
        .unwrap_err();
    assert!(matches!(
        err,
        crate::AcceptedStepError::PublishFailed { ref event, .. }
            if matches!(**event, crate::SagaChoreographyEvent::StepCompleted { .. })
    ));

    // mark_matching_accepted_step_failed must NOT wipe accepted_step or clobber state when
    // forward outcome is already recorded durably.
    let mut actor2 = WorkflowTestActor::default();
    let ctx2 = DeterministicContextBuilder::default()
        .with_saga_id(811)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .build();
    let exec2 = crate::StepExecutionId::new("exec_guard");
    let now2 = actor2.now_millis();
    let _ = actor2
        .accept_step(
            ctx2.clone(),
            "worker".into(),
            exec2.clone(),
            crate::AcceptedStepPolicy {
                idle_timeout: std::time::Duration::from_secs(60),
                hard_timeout: std::time::Duration::from_secs(120),
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: false,
                },
            },
            vec![1],
            vec![],
            now2,
        )
        .unwrap();
    actor2
        .record_forward_outcome_strict(&crate::ParticipantForwardOutcome {
            context: ctx2.clone(),
            output: vec![7],
            saga_input: vec![1],
            compensation_data: vec![],
            effect: None,
            receipt: None,
            recorded_at_millis: actor2.now_millis(),
        })
        .unwrap();
    super::mark_matching_accepted_step_failed(
        &mut actor2,
        &crate::SagaChoreographyEvent::StepFailed {
            context: ctx2.clone(),
            participant_id: "worker".into(),
            error_code: Some("idle".into()),
            error: "accepted step idle timeout: step=alpha_step execution_id=exec_guard deadline_at_millis=1 hard_deadline_at_millis=2".into(),
            requires_compensation: false,
        },
    );
    assert!(
        actor2
            .saga
            .has_accepted_workflow_step_for_type("alpha_workflow", ctx2.saga_id),
        "must not wipe accepted_step when forward outcome was already recorded"
    );
    assert!(matches!(
        actor2
            .saga
            .saga_state_for_type("alpha_workflow", ctx2.saga_id),
        Some(crate::SagaStateEntry::Executing(_))
    ));

    // Late completion after definitive forward rejection retains bytes & quarantines.
    let mut actor3 = WorkflowTestActor::default();
    let ctx3 = DeterministicContextBuilder::default()
        .with_saga_id(812)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .build();
    let exec3 = crate::StepExecutionId::new("exec_rej");
    let now3 = actor3.now_millis();
    let _ = actor3
        .accept_step(
            ctx3.clone(),
            "worker".into(),
            exec3.clone(),
            crate::AcceptedStepPolicy {
                idle_timeout: std::time::Duration::from_secs(60),
                hard_timeout: std::time::Duration::from_secs(120),
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: false,
                },
            },
            vec![1],
            vec![],
            now3,
        )
        .unwrap();
    actor3
        .record_event_for_run_strict(
            &ctx3,
            crate::ParticipantEvent::StepExecutionFailed {
                error: "rejected".into(),
                requires_compensation: false,
                failed_at_millis: actor3.now_millis(),
            },
        )
        .unwrap();
    let completed_at3 = actor3.now_millis();
    let late = actor3
        .accepted_step("alpha_workflow", ctx3.saga_id, exec3)
        .complete(crate::AcceptedStepCompletion {
            completed_at_millis: completed_at3,
            output: vec![42],
            compensation_data: vec![99],
        })
        .unwrap();
    assert!(matches!(
        late,
        crate::SagaChoreographyEvent::SagaQuarantined { .. }
    ));
    let entries3 = actor3
        .saga
        .store
        .read_for_saga_type("alpha_workflow", ctx3.saga_id)
        .unwrap();
    assert!(entries3.iter().any(|e| matches!(
        &e.event,
        crate::ParticipantEvent::ParticipantReconciliationEvidence {
            output,
            compensation_data,
            ..
        } if output == &[42] && compensation_data == &[99]
    )));
}

#[test]
fn pb03_recovery_persists_quarantine_for_expired_quarantine_saga_step_and_comp() {
    use crate::SagaStateExt;
    let mut actor = WorkflowTestActor::default();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(820)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .build();
    let now = actor.now_millis();
    let _ = actor
        .accept_step(
            ctx.clone(),
            "worker".into(),
            crate::StepExecutionId::new("exp_q"),
            crate::AcceptedStepPolicy {
                idle_timeout: std::time::Duration::from_millis(1),
                hard_timeout: std::time::Duration::from_millis(1),
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
            },
            vec![1],
            vec![2],
            now,
        )
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));
    let mut support = SagaParticipantSupport::new(actor.saga.store);
    let recovered =
        super::recover_participants_startup(&mut support, &[("alpha_step", "alpha_workflow")])
            .unwrap();
    assert!(matches!(
        recovered.as_slice(),
        [crate::SagaChoreographyEvent::SagaQuarantined { .. }]
    ));
    let entries = support
        .store
        .read_for_saga_type("alpha_workflow", ctx.saga_id)
        .unwrap();
    assert!(
        entries
            .iter()
            .any(|e| matches!(e.event, crate::ParticipantEvent::Quarantined { .. }))
    );
    assert!(!support.has_accepted_workflow_step_for_type("alpha_workflow", ctx.saga_id));
    assert!(support.is_terminal_latched_for_type("alpha_workflow", ctx.saga_id));
    let _ = actor.alpha_calls;
}

#[test]
fn detached_bus_4arg_ingress_filters_irrelevant_and_replays_but_fails_closed_on_admitted_start() {
    use crate::SagaStateExt;

    let mut actor = WorkflowTestActor::default();
    assert!(actor.saga.bus.is_none());

    // A: unrelated saga_type is ignored without quarantining.
    let mut other_ctx = DeterministicContextBuilder::default()
        .with_saga_type("other_workflow")
        .with_saga_id(901)
        .build();
    other_ctx.saga_started_at_millis = 100;
    let mut invalid = Vec::new();
    super::SagaIngress::sync_participant(
        &mut actor,
        crate::SagaChoreographyEvent::SagaStarted {
            context: other_ctx.clone(),
            payload: vec![1],
        },
    )
    .on_invalid(|ev| invalid.push(ev.clone()))
    .apply();
    assert!(invalid.is_empty());
    assert!(
        actor
            .saga
            .store
            .read_for_saga_type("other_workflow", other_ctx.saga_id)
            .unwrap()
            .is_empty()
    );

    // B: irrelevant SagaStarted and unrelated StepCompleted for After("upstream") are ignored.
    actor.dependencies = DependencySpec::After("upstream");
    let mut after_ctx = DeterministicContextBuilder::default()
        .with_saga_type("after_workflow")
        .with_saga_id(902)
        .with_step_name("unrelated_step")
        .build();
    after_ctx.saga_started_at_millis = 100;
    super::SagaIngress::sync_participant(
        &mut actor,
        crate::SagaChoreographyEvent::SagaStarted {
            context: after_ctx.clone(),
            payload: vec![1],
        },
    )
    .on_invalid(|ev| invalid.push(ev.clone()))
    .apply();
    super::SagaIngress::sync_participant(
        &mut actor,
        crate::SagaChoreographyEvent::StepCompleted {
            context: after_ctx.clone(),
            saga_input: vec![],
            output: vec![],
            compensation_available: false,
            has_declared_effect: false,
        },
    )
    .on_invalid(|ev| invalid.push(ev.clone()))
    .apply();
    assert!(invalid.is_empty());
    assert!(
        actor
            .saga
            .store
            .read_for_saga_type("after_workflow", after_ctx.saga_id)
            .unwrap()
            .is_empty()
    );

    // C: TerminalReplay of an already-completed run is ignored without quarantining.
    actor.dependencies = DependencySpec::OnSagaStart;
    let mut completed_ctx = DeterministicContextBuilder::default()
        .with_saga_type("alpha_workflow")
        .with_saga_id(903)
        .build();
    completed_ctx.saga_started_at_millis = 100;
    actor
        .record_batch_for_run_strict(
            &completed_ctx,
            vec![
                crate::ParticipantEvent::ParticipantRunRecorded {
                    saga_type: completed_ctx.saga_type.clone(),
                    saga_started_at_millis: completed_ctx.saga_started_at_millis,
                    recorded_at_millis: 100,
                },
                crate::ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: completed_ctx.saga_type.clone(),
                    saga_started_at_millis: completed_ctx.saga_started_at_millis,
                    outcome: crate::ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 101,
                },
            ],
        )
        .unwrap();
    super::SagaIngress::sync_participant(
        &mut actor,
        crate::SagaChoreographyEvent::SagaStarted {
            context: completed_ctx.clone(),
            payload: vec![1],
        },
    )
    .on_invalid(|ev| invalid.push(ev.clone()))
    .apply();
    assert!(invalid.is_empty());
    let completed_entries = actor
        .saga
        .store
        .read_for_saga_type("alpha_workflow", completed_ctx.saga_id)
        .unwrap();
    assert!(
        !completed_entries
            .iter()
            .any(|e| matches!(e.event, crate::ParticipantEvent::Quarantined { .. }))
    );

    // D: admitted relevant SagaStarted still fails closed with SagaQuarantined.
    let mut fresh_ctx = DeterministicContextBuilder::default()
        .with_saga_type("alpha_workflow")
        .with_saga_id(904)
        .build();
    fresh_ctx.saga_started_at_millis = 200;
    super::SagaIngress::sync_participant(
        &mut actor,
        crate::SagaChoreographyEvent::SagaStarted {
            context: fresh_ctx.clone(),
            payload: vec![1],
        },
    )
    .on_invalid(|ev| invalid.push(ev.clone()))
    .apply();
    assert_eq!(invalid.len(), 1);
    assert!(matches!(
        &invalid[0],
        crate::SagaChoreographyEvent::SagaQuarantined { context, .. }
            if context.saga_id == fresh_ctx.saga_id && context.saga_started_at_millis == 200
    ));
    let fresh_entries = actor
        .saga
        .store
        .read_for_saga_type("alpha_workflow", fresh_ctx.saga_id)
        .unwrap();
    assert!(
        fresh_entries
            .iter()
            .any(|e| matches!(e.event, crate::ParticipantEvent::Quarantined { .. }))
    );
    assert!(fresh_entries.iter().any(|e| matches!(
        e.event,
        crate::ParticipantEvent::ParticipantTerminalRecorded {
            outcome: crate::ParticipantTerminalKind::Quarantined,
            ..
        }
    )));
}

#[test]
fn wave2a_pb05_structured_timeout_matching_and_comp_required_dequeues_polling() {
    let mut actor = WorkflowTestActor::default();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(950)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .build();
    let exec = crate::StepExecutionId::new("exec_match");
    let now = actor.now_millis();
    let _ = actor
        .accept_step(
            ctx.clone(),
            "worker".into(),
            exec.clone(),
            crate::AcceptedStepPolicy {
                idle_timeout: std::time::Duration::from_secs(60),
                hard_timeout: std::time::Duration::from_secs(120),
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: true,
                },
            },
            vec![1],
            vec![9],
            now,
        )
        .unwrap();

    // Mismatched execution_id must be ignored.
    super::mark_matching_accepted_step_failed(
        &mut actor,
        &crate::SagaChoreographyEvent::StepFailed {
            context: ctx.clone(),
            participant_id: "worker".into(),
            error_code: Some("idle".into()),
            error: "accepted step idle timeout: step=alpha_step execution_id=other_exec deadline_at_millis=1 hard_deadline_at_millis=2".into(),
            requires_compensation: true,
        },
    );
    assert!(!actor.saga.active_accepted.is_empty());

    // Resolver-formatted timeout with matching execution_id dequeues from active_accepted
    // while keeping accepted_step compensation bytes intact.
    super::mark_matching_accepted_step_failed(
        &mut actor,
        &crate::SagaChoreographyEvent::StepFailed {
            context: ctx.clone(),
            participant_id: "worker".into(),
            error_code: Some("idle".into()),
            error: "accepted step idle timeout: step=alpha_step execution_id=exec_match deadline_at_millis=1 hard_deadline_at_millis=2".into(),
            requires_compensation: true,
        },
    );
    assert!(actor.saga.active_accepted.is_empty());
    assert!(
        actor
            .saga
            .accepted_step_for_type("alpha_workflow", ctx.saga_id)
            .is_some_and(|a| a.compensation_data == vec![9])
    );
    assert!(actor.poll_accepted_step_timeouts(now + 200_000).is_empty());
}

#[test]
fn wave2a_pb05_accepted_compensation_guards_and_pb08c_ambiguous_returns_quarantined() {
    let (mut actor, ctx, _) = accepted_actor();
    let exec = crate::StepExecutionId::new("comp_ambig");
    super::accept_started_workflow_compensation(
        &mut actor,
        ctx.clone(),
        "worker".into(),
        exec.clone(),
        crate::AcceptedStepPolicy {
            idle_timeout: std::time::Duration::from_secs(10),
            hard_timeout: std::time::Duration::from_secs(60),
            timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
        },
        vec![1],
        vec![2],
    )
    .unwrap();
    let now = actor.now_millis();
    let event = actor
        .accepted_compensation(&ctx.saga_type, ctx.saga_id, exec.clone())
        .fail(crate::AcceptedCompensationFailure {
            reason: "ambiguous undo".into(),
            failed_at_millis: now,
            is_ambiguous: true,
        })
        .unwrap();
    assert!(matches!(
        event,
        crate::SagaChoreographyEvent::SagaQuarantined { .. }
    ));
    let now = actor.now_millis();
    let err = actor
        .accepted_compensation(&ctx.saga_type, ctx.saga_id, exec)
        .progress(now);
    assert!(matches!(
        err,
        Err(crate::AcceptedStepError::AlreadyTerminal { .. })
            | Err(crate::AcceptedStepError::NotFound { .. })
    ));

    // Guard returns AlreadyTerminal when terminal latched.
    let (mut actor2, ctx2, _) = accepted_actor();
    let exec2 = crate::StepExecutionId::new("comp_term");
    actor2.saga_support_mut().latch_terminal_scope(
        &ctx2.saga_type,
        ctx2.saga_id,
        crate::ParticipantTerminalKind::Failed,
    );
    let now2 = actor2.now_millis();
    let err2 = actor2
        .accepted_compensation(&ctx2.saga_type, ctx2.saga_id, exec2)
        .fail(crate::AcceptedCompensationFailure {
            reason: "late".into(),
            failed_at_millis: now2,
            is_ambiguous: false,
        });
    assert!(matches!(
        err2,
        Err(crate::AcceptedStepError::AlreadyTerminal { .. })
    ));
}

#[test]
fn wave2a_pb06_unconfirmed_result_quarantines_persisted_and_non_aborting_publish() {
    let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(960)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .build();
    support
        .store
        .append_batch_for_run(
            &ctx,
            vec![
                crate::ParticipantEvent::ParticipantRunRecorded {
                    saga_type: ctx.saga_type.clone(),
                    saga_started_at_millis: ctx.saga_started_at_millis,
                    recorded_at_millis: 100,
                },
                crate::ParticipantEvent::StepExecutionCompleted {
                    output: vec![1],
                    compensation_data: vec![2],
                    completed_at_millis: 101,
                },
                crate::ParticipantEvent::CompensationRequestRecorded {
                    context: ctx.clone(),
                    failed_step: "later".into(),
                    reason: "boom".into(),
                    failure: crate::SagaFailureDetails {
                        step_name: "later".into(),
                        participant_id: "later".into(),
                        error_code: None,
                        error_message: "boom".into(),
                        at_millis: 102,
                    },
                    steps_to_compensate: vec!["alpha_step".into()],
                    requested_at_millis: 102,
                },
            ],
        )
        .unwrap();

    let recovered = super::recover_participant_startup_for_saga_type(
        &mut support,
        "alpha_step",
        "alpha_workflow",
    )
    .unwrap();
    assert_eq!(recovered.len(), 1);
    assert!(matches!(
        recovered[0],
        crate::SagaChoreographyEvent::SagaQuarantined { .. }
    ));
    assert!(support.is_terminal_latched_for_type("alpha_workflow", ctx.saga_id));
    let entries = support
        .store
        .read_for_saga_type("alpha_workflow", ctx.saga_id)
        .unwrap();
    assert!(
        entries
            .iter()
            .any(|e| matches!(e.event, crate::ParticipantEvent::Quarantined { .. }))
    );

    // Non-aborting publish: one failing event (contracted beta_workflow rejecting delivery)
    // does not block publishing healthy recovered event for alpha_workflow.
    struct BetaContract;
    impl crate::SagaWorkflowContract for BetaContract {
        fn saga_type() -> &'static str {
            "beta_workflow"
        }
        fn first_step() -> &'static str {
            "beta_step"
        }
        fn steps() -> &'static [crate::SagaWorkflowStepContract] {
            &[crate::SagaWorkflowStepContract {
                step_name: "beta_step",
                participant_id: "worker",
                depends_on: crate::DependencySpec::OnSagaStart,
            }]
        }
        fn terminal_policy() -> crate::TerminalPolicy {
            crate::TerminalPolicy::new_unchecked(
                "beta_workflow".into(),
                "pb06".into(),
                crate::FailureAuthority::AnyParticipant,
                crate::SuccessCriteria::AllOf(std::iter::once("beta_step".into()).collect()),
                std::time::Duration::from_secs(60),
                std::time::Duration::from_secs(60),
                Self::steps(),
            )
        }
    }
    let bus = crate::SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<BetaContract>()
        .unwrap();
    let delivered = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let delivered_c = std::sync::Arc::clone(&delivered);
    let _sub = bus
        .subscribe_checked_fn("alpha_workflow", move |ev| {
            if matches!(ev, crate::SagaChoreographyEvent::SagaQuarantined { .. }) {
                delivered_c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            true
        })
        .unwrap();
    let _beta_sub = bus
        .subscribe_workflow_step_fn("beta_workflow", "beta_step", |_ev| false)
        .unwrap();
    let mut pub_support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
    pub_support.attach_bus(bus).unwrap();
    let bad_ctx = DeterministicContextBuilder::default()
        .with_saga_id(1)
        .with_saga_type("beta_workflow")
        .with_step_name("beta_step")
        .build();
    let good_ctx = DeterministicContextBuilder::default()
        .with_saga_id(2)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .build();
    pub_support
        .store
        .append_batch_for_run(
            &bad_ctx,
            vec![
                crate::ParticipantEvent::ParticipantRunRecorded {
                    saga_type: bad_ctx.saga_type.clone(),
                    saga_started_at_millis: bad_ctx.saga_started_at_millis,
                    recorded_at_millis: 100,
                },
                crate::ParticipantEvent::ParticipantForwardOutcomeRecorded {
                    outcome: crate::ParticipantForwardOutcome {
                        context: bad_ctx.clone(),
                        output: vec![1],
                        saga_input: vec![],
                        compensation_data: vec![],
                        effect: None,
                        receipt: None,
                        recorded_at_millis: 101,
                    },
                },
            ],
        )
        .unwrap();
    pub_support
        .store
        .append_batch_for_run(
            &good_ctx,
            vec![
                crate::ParticipantEvent::ParticipantRunRecorded {
                    saga_type: good_ctx.saga_type.clone(),
                    saga_started_at_millis: good_ctx.saga_started_at_millis,
                    recorded_at_millis: 100,
                },
                crate::ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: 101,
                },
            ],
        )
        .unwrap();
    let pub_err = super::recover_and_publish_participant_startup(
        &mut pub_support,
        &[
            ("beta_step", "beta_workflow"),
            ("alpha_step", "alpha_workflow"),
        ],
    )
    .unwrap_err();
    assert!(matches!(
        pub_err,
        super::RecoveryCollectionError::PublishRecovery { .. }
    ));
    assert_eq!(delivered.load(std::sync::atomic::Ordering::Relaxed), 1);
}

#[test]
fn wave2a_pb08b_ingress_hook_panics_are_contained_and_panic_quarantine_skips_completed() {
    let mut actor = WorkflowTestActor::default();
    let bus = crate::SagaChoreographyBus::new();
    let _sub = bus
        .subscribe_checked_fn("alpha_workflow", |_| true)
        .unwrap();
    actor.saga.attach_bus(bus).unwrap();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(970)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .build();
    super::SagaIngress::sync_participant(
        &mut actor,
        crate::SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: vec![1],
        },
    )
    .on_emitted(|_, _| panic!("hook boom"))
    .on_invalid(|_| panic!("invalid hook boom"))
    .on_terminal(|_, _| panic!("terminal hook boom"))
    .apply();

    // Completed tombstone prevents panic quarantine overwrite.
    let cctx = DeterministicContextBuilder::default()
        .with_saga_id(971)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .build();
    actor
        .record_batch_for_run_strict(
            &cctx,
            vec![
                crate::ParticipantEvent::ParticipantRunRecorded {
                    saga_type: cctx.saga_type.clone(),
                    saga_started_at_millis: cctx.saga_started_at_millis,
                    recorded_at_millis: 100,
                },
                crate::ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: cctx.saga_type.clone(),
                    saga_started_at_millis: cctx.saga_started_at_millis,
                    outcome: crate::ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 101,
                },
            ],
        )
        .unwrap();
    super::publish_active_saga_panic_quarantine(
        &mut actor.saga,
        &cctx,
        super::ActiveSagaExecutionPhase::StepExecution,
        &"post-complete panic",
        "alpha_step",
        "worker".into(),
    );
    let entries = actor
        .saga
        .store
        .read_for_saga_type(&cctx.saga_type, cctx.saga_id)
        .unwrap();
    assert!(
        !entries
            .iter()
            .any(|e| matches!(e.event, crate::ParticipantEvent::Quarantined { .. }))
    );
}

#[test]
fn pb09a_failed_publish_leaves_quarantine_publish_key_unmarked() {
    let store = std::sync::Arc::new(InMemoryParticipantStore::new());
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(9801)
        .with_saga_type("pb09_wf")
        .with_step_name("pb09_step")
        .with_started_at_millis(1_000)
        .build();
    store
        .append_batch_for_run(
            &ctx,
            vec![
                crate::ParticipantEvent::ParticipantRunRecorded {
                    saga_type: ctx.saga_type.clone(),
                    saga_started_at_millis: ctx.saga_started_at_millis,
                    recorded_at_millis: 1_000,
                },
                crate::ParticipantEvent::Quarantined {
                    reason: "panic_during_active_step_execution:boom".into(),
                    quarantined_at_millis: 1_001,
                },
                crate::ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: ctx.saga_type.clone(),
                    saga_started_at_millis: ctx.saga_started_at_millis,
                    outcome: crate::ParticipantTerminalKind::Quarantined,
                    reason: "panic_during_active_step_execution:boom".into(),
                    recorded_at_millis: 1_002,
                },
            ],
        )
        .unwrap();

    // First attempt: subscriber rejects delivery (delivered == 0) -> must NOT mark key.
    let bus_fail = crate::SagaChoreographyBus::new();
    let _sub_fail = bus_fail.subscribe_checked_fn("pb09_wf", |_| false).unwrap();
    let mut support_fail = crate::SagaParticipantSupport::new(std::sync::Arc::clone(&store));
    support_fail.attach_bus(bus_fail).unwrap();
    assert_eq!(
        super::recover_and_publish_participant_startup(
            &mut support_fail,
            &[("pb09_step", "pb09_wf")],
        )
        .unwrap(),
        0,
        "undelivered quarantine must not count as published"
    );
    assert!(
        !store
            .is_processed_for_run(&ctx, super::PANIC_QUARANTINE_PUBLISH_KEY)
            .unwrap(),
        "undelivered publish must leave PANIC_QUARANTINE_PUBLISH_KEY unmarked"
    );

    // Second attempt: subscriber accepts -> delivered and marked.
    let bus_ok = crate::SagaChoreographyBus::new();
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_c = std::sync::Arc::clone(&seen);
    let _sub_ok = bus_ok
        .subscribe_checked_fn("pb09_wf", move |ev| {
            seen_c.lock().unwrap().push(ev.clone());
            true
        })
        .unwrap();
    let mut support_ok = crate::SagaParticipantSupport::new(std::sync::Arc::clone(&store));
    support_ok.attach_bus(bus_ok).unwrap();
    assert_eq!(
        super::recover_and_publish_participant_startup(
            &mut support_ok,
            &[("pb09_step", "pb09_wf")],
        )
        .unwrap(),
        1
    );
    assert!(
        store
            .is_processed_for_run(&ctx, super::PANIC_QUARANTINE_PUBLISH_KEY)
            .unwrap(),
        "successful delivery must mark PANIC_QUARANTINE_PUBLISH_KEY"
    );
    assert_eq!(seen.lock().unwrap().len(), 1);
    assert!(matches!(
        &seen.lock().unwrap()[0],
        crate::SagaChoreographyEvent::SagaQuarantined { .. }
    ));

    // Third attempt: already marked -> skipped (0 published).
    assert_eq!(
        super::recover_and_publish_participant_startup(
            &mut support_ok,
            &[("pb09_step", "pb09_wf")],
        )
        .unwrap(),
        0
    );

    // Non-publishing helper mark_recovered_quarantine_published honors delivered == 0.
    let mut helper_support = crate::SagaParticipantSupport::new(InMemoryParticipantStore::new());
    helper_support
        .store()
        .append_for_run(
            &ctx,
            crate::ParticipantEvent::ParticipantRunRecorded {
                saga_type: ctx.saga_type.clone(),
                saga_started_at_millis: ctx.saga_started_at_millis,
                recorded_at_millis: 1_000,
            },
        )
        .unwrap();
    assert!(!super::mark_recovered_quarantine_published(&mut helper_support, &ctx, 0).unwrap());
    assert!(
        !helper_support
            .store()
            .is_processed_for_run(&ctx, super::PANIC_QUARANTINE_PUBLISH_KEY)
            .unwrap()
    );
    assert!(super::mark_recovered_quarantine_published(&mut helper_support, &ctx, 1).unwrap());
    assert!(
        helper_support
            .store()
            .is_processed_for_run(&ctx, super::PANIC_QUARANTINE_PUBLISH_KEY)
            .unwrap()
    );
}

#[test]
fn recovered_publication_counts_positive_delivery_and_preserves_the_first_error() {
    let bus = crate::SagaChoreographyBus::new();
    let positive = DeterministicContextBuilder::default()
        .with_saga_id(9_804)
        .with_saga_type("recover_delivered")
        .build();
    let ignored = DeterministicContextBuilder::default()
        .with_saga_id(9_805)
        .with_saga_type("recover_no_subscribers")
        .build();
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_in_callback = std::sync::Arc::clone(&seen);
    let _subscriber = bus
        .subscribe_checked_fn("recover_delivered", move |event| {
            seen_in_callback
                .lock()
                .unwrap()
                .push(event.context().saga_id);
            true
        })
        .unwrap();
    let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
    let failure = |context| crate::SagaChoreographyEvent::StepFailed {
        context,
        participant_id: "worker".into(),
        error_code: None,
        error: "rejected work".into(),
        requires_compensation: false,
    };
    assert_eq!(
        super::publish_recovered_participant_events(
            &mut support,
            &bus,
            vec![failure(ignored.clone()), failure(positive.clone())],
        )
        .unwrap(),
        1
    );
    assert_eq!(*seen.lock().unwrap(), [positive.saga_id]);

    let error = super::publish_recovered_participant_events(
        &mut support,
        &bus,
        vec![
            crate::SagaChoreographyEvent::SagaCompleted {
                context: ignored.clone(),
            },
            failure(positive.clone()),
            crate::SagaChoreographyEvent::SagaCompleted {
                context: positive.clone(),
            },
        ],
    )
    .unwrap_err();
    assert!(matches!(
        error,
        super::RecoveryCollectionError::PublishRecovery { saga_id, .. }
            if saga_id == ignored.saga_id
    ));
    assert_eq!(*seen.lock().unwrap(), [positive.saga_id, positive.saga_id]);
}

#[test]
fn managed_panic_and_cancel_quarantines_use_the_resolver_fence_for_replay() {
    use crate::{
        InMemoryTerminalResolverJournal, SagaChoreographyEvent, SagaContext, TerminalPolicy,
        TerminalResolverJournal,
    };
    use std::sync::{Arc, Mutex};

    let saga_type = "order_lifecycle";
    let step_name = "create_order";
    let journal = Arc::new(InMemoryTerminalResolverJournal::for_saga_type(saga_type).unwrap());
    let contexts = [9_806, 9_807].map(|id| {
        let context = DeterministicContextBuilder::default()
            .with_saga_id(id)
            .with_saga_type(saga_type)
            .with_step_name(step_name)
            .with_started_at_millis(SagaContext::now_millis())
            .build();
        journal
            .append(SagaChoreographyEvent::SagaStarted {
                context: context.clone(),
                payload: vec![],
            })
            .unwrap();
        context
    });
    let bus = crate::SagaChoreographyBus::new();
    bus.attach_durable_terminal_resolver(TerminalPolicy::order_lifecycle_default(), "qa", journal)
        .unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_in_callback = Arc::clone(&seen);
    let _subscriber = bus
        .subscribe_checked_fn(saga_type, move |event| {
            if matches!(event, SagaChoreographyEvent::SagaQuarantined { .. }) {
                seen_in_callback.lock().unwrap().push(event.clone());
            }
            true
        })
        .unwrap();
    let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
    support.attach_bus(bus.clone()).unwrap();
    super::publish_active_saga_panic_quarantine(
        &mut support,
        &contexts[0],
        super::ActiveSagaExecutionPhase::StepExecution,
        &"boom",
        step_name,
        step_name.into(),
    );

    let cancelled = &contexts[1];
    let guard = support.arm_async_in_flight_with_context(cancelled, Some(step_name.into()));
    support
        .ensure_run_state(saga_type, cancelled.saga_id)
        .in_flight_effect = Some("effect".into());
    drop(guard);
    support.reconcile_cancelled_async();

    bus.activate_terminal_resolver_recovery(saga_type).unwrap();
    for context in &contexts {
        assert!(
            !support
                .store()
                .is_processed_for_run(context, super::PANIC_QUARANTINE_PUBLISH_KEY)
                .unwrap()
        );
        let rows = bus.read_durable_run_events(context).unwrap();
        assert!(
            rows.iter()
                .any(|row| matches!(row.event, SagaChoreographyEvent::SagaQuarantined { .. }))
        );
        assert!(
            seen.lock()
                .unwrap()
                .iter()
                .any(|event| { event.context().saga_id == context.saga_id })
        );
    }

    // Reconciliation evicts the live index entry while retaining the journal row.
    assert!(bus.evict_reconciled_quarantine(&contexts[0]).unwrap());
    let collected =
        super::recover_participants_startup(&mut support, &[(step_name, saga_type)]).unwrap();
    assert_eq!(collected.len(), 2);
    let before = seen.lock().unwrap().len();
    assert_eq!(
        super::publish_recovered_participant_events(&mut support, &bus, collected).unwrap(),
        0
    );
    assert_eq!(seen.lock().unwrap().len(), before);
}

#[test]
fn pb09b_accepted_comp_timeout_restart2_replays_quarantine_without_loop() {
    let store = std::sync::Arc::new(InMemoryParticipantStore::new());
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(9802)
        .with_saga_type("pb09_wf")
        .with_step_name("pb09_step")
        .with_started_at_millis(1_000)
        .build();
    let exec_id = crate::StepExecutionId::new("comp-exec-9802");
    store
        .append_batch_for_run(
            &ctx,
            vec![
                crate::ParticipantEvent::ParticipantRunRecorded {
                    saga_type: ctx.saga_type.clone(),
                    saga_started_at_millis: ctx.saga_started_at_millis,
                    recorded_at_millis: 1_000,
                },
                crate::ParticipantEvent::CompensationRequestRecorded {
                    context: ctx.clone(),
                    failed_step: "downstream".into(),
                    reason: "boom".into(),
                    failure: crate::SagaFailureDetails {
                        step_name: "downstream".into(),
                        participant_id: "downstream".into(),
                        error_code: None,
                        error_message: "boom".into(),
                        at_millis: 1_005,
                    },
                    steps_to_compensate: vec!["pb09_step".into()],
                    requested_at_millis: 1_005,
                },
                crate::ParticipantEvent::AcceptedCompensationRecorded {
                    context: ctx.clone(),
                    participant_id: "pb09_pid".into(),
                    execution_id: exec_id,
                    saga_input: vec![],
                    compensation_data: vec![1, 2],
                    idle_timeout_millis: 10,
                    hard_timeout_millis: 20,
                    accepted_at_millis: 1_010,
                    deadline_at_millis: 1_020,
                    hard_deadline_at_millis: 1_030,
                },
            ],
        )
        .unwrap();

    // Restart 1: expired accepted compensation persists Quarantined and emits
    // [CompensationRequested, CompensationAccepted, SagaQuarantined].
    let mut r1 = crate::SagaParticipantSupport::new(std::sync::Arc::clone(&store));
    let ev1 = super::recover_participants_startup(&mut r1, &[("pb09_step", "pb09_wf")]).unwrap();
    assert_eq!(ev1.len(), 3);
    assert!(matches!(
        &ev1[0],
        crate::SagaChoreographyEvent::CompensationRequested { .. }
    ));
    assert!(matches!(
        &ev1[1],
        crate::SagaChoreographyEvent::CompensationAccepted { .. }
    ));
    assert!(matches!(
        &ev1[2],
        crate::SagaChoreographyEvent::SagaQuarantined { .. }
    ));

    // Restart 2 (before delivery key is marked): MUST replay SagaQuarantined, NOT CompensationFailed.
    let mut r2 = crate::SagaParticipantSupport::new(std::sync::Arc::clone(&store));
    let ev2 = super::recover_participants_startup(&mut r2, &[("pb09_step", "pb09_wf")]).unwrap();
    assert_eq!(ev2.len(), 3);
    assert!(matches!(
        &ev2[2],
        crate::SagaChoreographyEvent::SagaQuarantined { .. }
    ));
    assert!(
        !ev2.iter()
            .any(|e| matches!(e, crate::SagaChoreographyEvent::CompensationFailed { .. })),
        "Restart 2+ must NOT loop CompensationFailed after Quarantined was persisted"
    );

    // An old delivery marker cannot prove the resolver retained the quarantine.
    super::mark_recovered_quarantine_published(&mut r2, &ctx, 1).unwrap();
    let mut r3 = crate::SagaParticipantSupport::new(store);
    let ev3 = super::recover_participants_startup(&mut r3, &[("pb09_step", "pb09_wf")]).unwrap();
    assert_eq!(ev3.len(), 3);
    assert!(matches!(
        &ev3[2],
        crate::SagaChoreographyEvent::SagaQuarantined { context, .. }
            if context.saga_id == ctx.saga_id
                && context.saga_started_at_millis == ctx.saga_started_at_millis
    ));
}

#[test]
fn pb09c_recover_participants_startup_isolates_legacy_saga_errors() {
    let store = InMemoryParticipantStore::new();
    let legacy_ctx = DeterministicContextBuilder::default()
        .with_saga_id(9803)
        .with_saga_type("pb09_wf")
        .with_step_name("pb09_step")
        .with_started_at_millis(1_000)
        .build();
    // Legacy unidentified entry (no ParticipantRunRecorded).
    store
        .append_for_run(
            &legacy_ctx,
            crate::ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 1_000,
            },
        )
        .unwrap();

    // Healthy quarantined saga that MUST still be recovered even when saga 9803 fails.
    let healthy_ctx = DeterministicContextBuilder::default()
        .with_saga_id(9804)
        .with_saga_type("pb09_wf")
        .with_step_name("pb09_step")
        .with_started_at_millis(2_000)
        .build();
    store
        .append_batch_for_run(
            &healthy_ctx,
            vec![
                crate::ParticipantEvent::ParticipantRunRecorded {
                    saga_type: healthy_ctx.saga_type.clone(),
                    saga_started_at_millis: healthy_ctx.saga_started_at_millis,
                    recorded_at_millis: 2_000,
                },
                crate::ParticipantEvent::Quarantined {
                    reason: "healthy_quarantine".into(),
                    quarantined_at_millis: 2_001,
                },
                crate::ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: healthy_ctx.saga_type.clone(),
                    saga_started_at_millis: healthy_ctx.saga_started_at_millis,
                    outcome: crate::ParticipantTerminalKind::Quarantined,
                    reason: "healthy_quarantine".into(),
                    recorded_at_millis: 2_002,
                },
            ],
        )
        .unwrap();

    let mut support = crate::SagaParticipantSupport::new(store);
    let err = super::recover_participants_startup(&mut support, &[("pb09_step", "pb09_wf")])
        .expect_err("legacy saga must still surface an error");
    assert!(matches!(
        err,
        super::RecoveryCollectionError::ReadSaga { saga_id, .. }
            if saga_id == crate::SagaId::new(9803)
    ));
    assert!(
        support.is_terminal_latched_for_type("pb09_wf", crate::SagaId::new(9804)),
        "healthy saga 9804 must still be hydrated despite legacy saga 9803 error"
    );
}

#[test]
fn pb10a_unpersisted_volatile_quarantine_survives_newer_run_after_recovery() {
    let mut actor = WorkflowTestActor::default();
    let bus = crate::SagaChoreographyBus::new();
    let _sub = bus
        .subscribe_checked_fn("alpha_workflow", |_| true)
        .unwrap();
    actor.saga.attach_bus(bus).unwrap();
    let t1_ctx = DeterministicContextBuilder::default()
        .with_saga_id(9901)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let t2_ctx = DeterministicContextBuilder::default()
        .with_saga_id(9901)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(2_000)
        .build();

    // Simulate append failure so quarantine fails durable persistence.
    actor
        .saga
        .store
        .fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let _ = actor.saga.quarantine_support_run(
        &t1_ctx,
        "transient_outage_quarantine",
        1_005,
        crate::support::QuarantinePersistOptions {
            loaded_entries: None,
            loaded_analysis: None,
            include_terminal_tombstone: true,
            resolved_execution_id: None,
            strict_persistence: false,
            override_completed: false,
            log_event_prefix: "pb10a_test",
        },
    );
    assert!(
        actor
            .saga
            .has_unpersisted_quarantine_for_type("alpha_workflow", t1_ctx.saga_id)
    );
    assert!(actor.is_terminal_saga_latched_for_type("alpha_workflow", t1_ctx.saga_id));

    // Store recovers; direct reset_in_memory_run_if_changed must NOT unlatch.
    actor
        .saga
        .store
        .fail
        .store(false, std::sync::atomic::Ordering::Relaxed);
    crate::helpers::reset_in_memory_run_if_changed(&mut actor, &t2_ctx);
    assert!(actor.is_terminal_saga_latched_for_type("alpha_workflow", t1_ctx.saga_id));

    // Incoming newer run t2 MUST be refused and the t1 fence retried durably.
    let mut emitted = Vec::new();
    super::SagaIngress::sync_workflow(
        &mut actor,
        crate::SagaChoreographyEvent::SagaStarted {
            context: t2_ctx,
            payload: vec![1],
        },
    )
    .on_emitted(|_, ev| emitted.push(ev.clone()))
    .apply();
    assert_eq!(actor.alpha_calls, 0);
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, crate::SagaChoreographyEvent::SagaQuarantined { .. })),
        "newer run over unpersisted quarantine must emit SagaQuarantined"
    );
    assert!(
        actor.is_terminal_saga_latched_for_type("alpha_workflow", t1_ctx.saga_id),
        "quarantine latch must remain active"
    );
    let entries = actor
        .saga
        .store
        .read_for_saga_type("alpha_workflow", t1_ctx.saga_id)
        .unwrap();
    assert!(
        entries
            .iter()
            .any(|e| matches!(e.event, crate::ParticipantEvent::Quarantined { .. })),
        "t1 quarantine fence must be persisted once store recovers"
    );
}

#[test]
fn pb10b_post_commit_panic_during_read_error_does_not_quarantine_completed_run() {
    struct ReadFailStore(std::sync::Arc<InMemoryParticipantStore>);
    impl ParticipantStore for ReadFailStore {
        fn append_for_run(
            &self,
            c: &crate::SagaContext,
            e: crate::ParticipantEvent,
        ) -> Result<u64, crate::JournalError> {
            self.0.append_for_run(c, e)
        }
        fn append_batch_for_run(
            &self,
            c: &crate::SagaContext,
            e: Vec<crate::ParticipantEvent>,
        ) -> Result<Vec<u64>, crate::JournalError> {
            self.0.append_batch_for_run(c, e)
        }
        fn read_for_saga_type(
            &self,
            _: &str,
            _: crate::SagaId,
        ) -> Result<Vec<crate::JournalEntry>, crate::JournalError> {
            Err(crate::JournalError::Storage("transient read error".into()))
        }
        fn prune_for_saga_type(
            &self,
            t: &str,
            id: crate::SagaId,
        ) -> Result<(), crate::JournalError> {
            self.0.prune_for_saga_type(t, id)
        }
        fn check_and_mark_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.0.check_and_mark_for_run(c, k)
        }
        fn is_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.0.is_processed_for_run(c, k)
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            c: &crate::SagaContext,
            expected_last_seq: Option<u64>,
            events: Vec<crate::ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, crate::JournalError> {
            self.0
                .append_batch_for_run_if_unchanged(c, expected_last_seq, events)
        }
        fn mark_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.0.mark_processed_for_run(c, k)
        }
        fn remove_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.0.remove_processed_for_run(c, k)
        }
        fn list_sagas(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
            self.0.list_sagas()
        }
        fn admit_and_record_intent(
            &self,
            c: &crate::SagaContext,
            k: &str,
            t: &str,
        ) -> Result<crate::StoreAdmission, crate::JournalError> {
            self.0.admit_and_record_intent(c, k, t)
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
            self.0.unresolved_saga_ids()
        }
        fn compact_terminal_detail(&self, limit: usize) -> Result<usize, crate::JournalError> {
            self.0.compact_terminal_detail(limit)
        }
        fn prune_resolved_before(
            &self,
            cutoff: u64,
            limit: usize,
        ) -> Result<usize, crate::JournalError> {
            self.0.prune_resolved_before(cutoff, limit)
        }
        fn max_run_start_millis(&self) -> Result<u64, crate::JournalError> {
            self.0.max_run_start_millis()
        }
    }

    let inner = std::sync::Arc::new(InMemoryParticipantStore::new());
    let mut support =
        crate::SagaParticipantSupport::new(ReadFailStore(std::sync::Arc::clone(&inner)));
    let bus = crate::SagaChoreographyBus::new();
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_c = std::sync::Arc::clone(&seen);
    let _sub = bus
        .subscribe_checked_fn("alpha_workflow", move |ev| {
            seen_c.lock().unwrap().push(ev.clone());
            true
        })
        .unwrap();
    support.attach_bus(bus).unwrap();

    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(9902)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(3_000)
        .build();
    let completed =
        super::executing_state_from_context(&ctx, "test", 3_000).complete(vec![], vec![], 3_001);
    let run = support.ensure_run_state(&ctx.saga_type, ctx.saga_id);
    run.run_started_at_millis = Some(ctx.saga_started_at_millis);
    run.state = Some(crate::SagaStateEntry::Completed(completed));
    support.finalize_volatile_terminal(
        &ctx.saga_type,
        ctx.saga_id,
        ctx.saga_started_at_millis,
        crate::ParticipantTerminalKind::Completed,
        "completed",
        3_002,
    );

    super::publish_active_saga_panic_quarantine(
        &mut support,
        &ctx,
        super::ActiveSagaExecutionPhase::StepExecution,
        &"observer panic",
        "alpha_step",
        "worker".into(),
    );
    assert!(
        !support
            .run_state(&ctx.saga_type, ctx.saga_id)
            .is_some_and(|r| r.is_quarantined()),
        "must NOT falsely latch volatile quarantine over an already-completed run on transient read error"
    );
    assert!(
        seen.lock().unwrap().is_empty(),
        "must NOT broadcast SagaQuarantined over an already-completed run on transient read error"
    );
    assert!(
        inner
            .read_for_saga_type(&ctx.saga_type, ctx.saga_id)
            .unwrap()
            .is_empty(),
        "must NOT append Quarantined event"
    );
}

#[test]
fn round1_retain_late_accepted_completion_is_single_atomic_batch() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct CountingStore {
        inner: InMemoryParticipantStore,
        appends: AtomicUsize,
        batches: AtomicUsize,
    }
    impl ParticipantStore for CountingStore {
        fn append_for_run(
            &self,
            c: &crate::SagaContext,
            e: crate::ParticipantEvent,
        ) -> Result<u64, crate::JournalError> {
            self.appends.fetch_add(1, Ordering::SeqCst);
            self.inner.append_for_run(c, e)
        }
        fn append_batch_for_run(
            &self,
            c: &crate::SagaContext,
            e: Vec<crate::ParticipantEvent>,
        ) -> Result<Vec<u64>, crate::JournalError> {
            self.batches.fetch_add(1, Ordering::SeqCst);
            self.inner.append_batch_for_run(c, e)
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            c: &crate::SagaContext,
            expected_last_seq: Option<u64>,
            e: Vec<crate::ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, crate::JournalError> {
            self.inner
                .append_batch_for_run_if_unchanged(c, expected_last_seq, e)
        }
        fn read_for_saga_type(
            &self,
            t: &str,
            id: crate::SagaId,
        ) -> Result<Vec<crate::JournalEntry>, crate::JournalError> {
            self.inner.read_for_saga_type(t, id)
        }
        fn prune_for_saga_type(
            &self,
            t: &str,
            id: crate::SagaId,
        ) -> Result<(), crate::JournalError> {
            self.inner.prune_for_saga_type(t, id)
        }
        fn check_and_mark_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.check_and_mark_for_run(c, k)
        }
        fn is_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.is_processed_for_run(c, k)
        }
        fn mark_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.inner.mark_processed_for_run(c, k)
        }
        fn remove_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.inner.remove_processed_for_run(c, k)
        }
        fn list_sagas(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
            self.inner.list_sagas()
        }
        fn admit_and_record_intent(
            &self,
            c: &crate::SagaContext,
            k: &str,
            t: &str,
        ) -> Result<crate::StoreAdmission, crate::JournalError> {
            self.inner.admit_and_record_intent(c, k, t)
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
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
        fn max_run_start_millis(&self) -> Result<u64, crate::JournalError> {
            self.inner.max_run_start_millis()
        }
    }

    struct LocalActor {
        saga: SagaParticipantSupport<CountingStore>,
    }
    impl HasSagaParticipantSupport for LocalActor {
        type Store = CountingStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }

    let mut actor = LocalActor {
        saga: SagaParticipantSupport::new(CountingStore {
            inner: InMemoryParticipantStore::new(),
            appends: AtomicUsize::new(0),
            batches: AtomicUsize::new(0),
        }),
    };
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(9910)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let exec_id = crate::StepExecutionId::new("late-atomic-1");
    let policy = crate::AcceptedStepPolicy::try_new(
        std::time::Duration::from_secs(1),
        std::time::Duration::from_secs(10),
        crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
    )
    .unwrap();
    actor
        .accept_step(
            ctx.clone(),
            "alpha_step".into(),
            exec_id.clone(),
            policy,
            vec![1],
            vec![2],
            1_000,
        )
        .unwrap();
    // Simulate restart (no volatile accepted step).
    actor.saga.clear_volatile_state();
    actor.saga.store.appends.store(0, Ordering::SeqCst);
    actor.saga.store.batches.store(0, Ordering::SeqCst);

    let ev = actor
        .accepted_step(&ctx.saga_type, ctx.saga_id, exec_id)
        .complete(crate::AcceptedStepCompletion {
            completed_at_millis: 1_500,
            output: vec![9],
            compensation_data: vec![8],
        })
        .unwrap();
    assert!(matches!(
        ev,
        crate::SagaChoreographyEvent::SagaQuarantined { .. }
    ));
    assert_eq!(actor.saga.store.appends.load(Ordering::SeqCst), 0);
    assert_eq!(
        actor.saga.store.batches.load(Ordering::SeqCst),
        1,
        "retain_late_accepted_completion must commit evidence + quarantine in one atomic batch"
    );
}

#[test]
fn round1_plain_step_execution_failed_recovers_step_failed_event() {
    let mut actor = WorkflowTestActor::default();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(9911)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    actor
        .record_batch_for_run_strict(
            &ctx,
            vec![
                crate::ParticipantEvent::ParticipantRunRecorded {
                    saga_type: ctx.saga_type.clone(),
                    saga_started_at_millis: ctx.saga_started_at_millis,
                    recorded_at_millis: 1_000,
                },
                crate::ParticipantEvent::StepExecutionStarted {
                    attempt: 1,
                    started_at_millis: 1_001,
                },
                crate::ParticipantEvent::StepExecutionFailed {
                    error: "plain failure".into(),
                    requires_compensation: true,
                    failed_at_millis: 1_002,
                },
            ],
        )
        .unwrap();
    let recovered = super::recover_participant_startup_for_saga_type(
        &mut actor.saga,
        "alpha_step",
        "alpha_workflow",
    )
    .unwrap();
    assert!(
        recovered.iter().any(|e| matches!(
            e,
            crate::SagaChoreographyEvent::StepFailed {
                error,
                requires_compensation: true,
                ..
            } if error.as_ref() == "plain failure"
        )),
        "expected StepFailed recovery for plain StepExecutionFailed, got {recovered:?}"
    );
}

#[test]
fn round1_unstarted_comp_recovery_quarantine_uses_participant_step_not_resolver() {
    let mut actor = WorkflowTestActor::default();
    let mut req_ctx = DeterministicContextBuilder::default()
        .with_saga_id(9912)
        .with_saga_type("alpha_workflow")
        .with_step_name(crate::TERMINAL_RESOLVER_STEP)
        .with_started_at_millis(1_000)
        .build();
    req_ctx.event_timestamp_millis = 1_010;
    actor
        .record_batch_for_run_strict(
            &req_ctx,
            vec![
                crate::ParticipantEvent::ParticipantRunRecorded {
                    saga_type: req_ctx.saga_type.clone(),
                    saga_started_at_millis: req_ctx.saga_started_at_millis,
                    recorded_at_millis: 1_000,
                },
                crate::ParticipantEvent::CompensationRequestRecorded {
                    context: req_ctx.clone(),
                    failed_step: "beta_step".into(),
                    reason: "boom".into(),
                    failure: crate::SagaFailureDetails::new(
                        "beta_step",
                        "beta_step",
                        None,
                        "boom",
                        1_010,
                    ),
                    steps_to_compensate: vec!["alpha_step".into()],
                    requested_at_millis: 1_010,
                },
            ],
        )
        .unwrap();
    let recovered = super::recover_participant_startup_for_saga_type(
        &mut actor.saga,
        "alpha_step",
        "alpha_workflow",
    )
    .unwrap();
    assert!(
        recovered.iter().any(|e| matches!(
            e,
            crate::SagaChoreographyEvent::SagaQuarantined { context, step, .. }
                if context.step_name.as_ref() == "alpha_step" && step.as_ref() == "alpha_step"
        )),
        "expected participant step name instead of TERMINAL_RESOLVER_STEP, got {recovered:?}"
    );
}

#[test]
fn round1_accepted_step_with_comp_request_retained_post_deadline_and_blocks_forward_ops() {
    let mut actor = WorkflowTestActor::default();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(9913)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let exec_id = crate::StepExecutionId::new("exec-comp-req-9913");
    let now = crate::SagaContext::now_millis();
    let policy = crate::AcceptedStepPolicy::try_new(
        std::time::Duration::from_millis(10),
        std::time::Duration::from_millis(100),
        crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
    )
    .unwrap();
    // Accept pre-deadline first (tests guard against late forward ops pre-deadline).
    actor
        .accept_step(
            ctx.clone(),
            "alpha_step".into(),
            exec_id.clone(),
            policy.clone(),
            vec![1],
            vec![42],
            now,
        )
        .unwrap();
    let mut req_ctx = ctx.clone();
    req_ctx.step_name = crate::TERMINAL_RESOLVER_STEP.into();
    actor
        .record_event_for_run_strict(
            &ctx,
            crate::ParticipantEvent::CompensationRequestRecorded {
                context: req_ctx,
                failed_step: "downstream".into(),
                reason: "rollback".into(),
                failure: crate::SagaFailureDetails::new(
                    "downstream",
                    "downstream",
                    None,
                    "rollback",
                    now + 1,
                ),
                steps_to_compensate: vec!["alpha_step".into()],
                requested_at_millis: now + 1,
            },
        )
        .unwrap();
    // Pre-deadline fail / progress / timeout must fail with AlreadyResolved.
    assert!(matches!(
        actor
            .accepted_step(&ctx.saga_type, ctx.saga_id, exec_id.clone())
            .fail(crate::AcceptedStepFailure {
                failed_at_millis: now + 2,
                reason: "late fail".into(),
                requires_compensation: false,
            }),
        Err(crate::AcceptedStepError::AlreadyResolved { .. })
    ));
    assert!(matches!(
        actor
            .accepted_step(&ctx.saga_type, ctx.saga_id, exec_id.clone())
            .progress(now + 2),
        Err(crate::AcceptedStepError::AlreadyResolved { .. })
    ));
    assert!(matches!(
        resolve_accepted_timeout_for_type(
            &mut actor,
            &ctx.saga_type,
            ctx.saga_id,
            exec_id.clone(),
            false,
            now + 20,
        ),
        Err(crate::AcceptedStepError::AlreadyResolved { .. })
    ));

    // Post-deadline restart: accepted step with compensation_data MUST be retained and marked resolved.
    let mut restarted = WorkflowTestActor::default();
    let past = now.saturating_sub(10_000);
    let ctx2 = DeterministicContextBuilder::default()
        .with_saga_id(9914)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(past)
        .build();
    let exec_id2 = crate::StepExecutionId::new("exec-comp-req-9914");
    restarted
        .accept_step(
            ctx2.clone(),
            "alpha_step".into(),
            exec_id2.clone(),
            policy,
            vec![1],
            vec![77],
            past,
        )
        .unwrap();
    let mut req_ctx2 = ctx2.clone();
    req_ctx2.step_name = crate::TERMINAL_RESOLVER_STEP.into();
    restarted
        .record_event_for_run_strict(
            &ctx2,
            crate::ParticipantEvent::CompensationRequestRecorded {
                context: req_ctx2,
                failed_step: "downstream".into(),
                reason: "rollback".into(),
                failure: crate::SagaFailureDetails::new(
                    "downstream",
                    "downstream",
                    None,
                    "rollback",
                    past + 1,
                ),
                steps_to_compensate: vec!["alpha_step".into()],
                requested_at_millis: past + 1,
            },
        )
        .unwrap();
    restarted.saga.clear_volatile_state();
    let _ = super::recover_participant_startup_for_saga_type(
        &mut restarted.saga,
        "alpha_step",
        "alpha_workflow",
    )
    .unwrap();
    assert!(
        restarted
            .saga
            .accepted_step_for_type("alpha_workflow", ctx2.saga_id)
            .is_some_and(|s| s.compensation_data == vec![77]),
        "post-deadline restart must retain accepted step compensation_data when CompensationRequestRecorded exists"
    );
    assert!(
        restarted.saga.has_resolved_workflow_step_for_type(
            "alpha_workflow",
            ctx2.saga_id,
            &exec_id2
        ),
        "forward execution must be marked resolved"
    );
}

#[test]
fn round1_handle_workflow_resolution_failure_avoids_terminal_resolver_step() {
    let mut actor = WorkflowTestActor::default();
    let req_ctx = DeterministicContextBuilder::default()
        .with_saga_id(9915)
        .with_saga_type("alpha_workflow")
        .with_step_name(crate::TERMINAL_RESOLVER_STEP)
        .with_started_at_millis(1_000)
        .build();
    let ev = crate::SagaChoreographyEvent::CompensationRequested {
        context: req_ctx,
        failed_step: "beta_step".into(),
        reason: "boom".into(),
        failure: crate::SagaFailureDetails::new("beta_step", "beta_step", None, "boom", 1_010),
        steps_to_compensate: vec!["alpha_step".into()],
    };
    let mut invalid = Vec::new();
    super::ingress::handle_workflow_resolution_failure(
        &mut actor,
        &ev,
        "ambiguous".into(),
        &mut |e| invalid.push(e.clone()),
        false,
    );
    assert_eq!(invalid.len(), 1);
    assert!(matches!(
        &invalid[0],
        crate::SagaChoreographyEvent::SagaQuarantined {
            context,
            step,
            participant_id,
            ..
        } if context.step_name.as_ref() == "alpha_step"
            && step.as_ref() == "alpha_step"
            && participant_id.as_ref() == "alpha_step"
    ));
}

#[test]
fn round1_forward_step_completed_without_terminal_still_quarantines_on_read_error() {
    struct ReadFailStore(std::sync::Arc<InMemoryParticipantStore>);
    impl ParticipantStore for ReadFailStore {
        fn append_for_run(
            &self,
            c: &crate::SagaContext,
            e: crate::ParticipantEvent,
        ) -> Result<u64, crate::JournalError> {
            self.0.append_for_run(c, e)
        }
        fn append_batch_for_run(
            &self,
            c: &crate::SagaContext,
            e: Vec<crate::ParticipantEvent>,
        ) -> Result<Vec<u64>, crate::JournalError> {
            self.0.append_batch_for_run(c, e)
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            c: &crate::SagaContext,
            expected_last_seq: Option<u64>,
            e: Vec<crate::ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, crate::JournalError> {
            self.0
                .append_batch_for_run_if_unchanged(c, expected_last_seq, e)
        }
        fn read_for_saga_type(
            &self,
            _: &str,
            _: crate::SagaId,
        ) -> Result<Vec<crate::JournalEntry>, crate::JournalError> {
            Err(crate::JournalError::Storage("read outage".into()))
        }
        fn prune_for_saga_type(
            &self,
            t: &str,
            id: crate::SagaId,
        ) -> Result<(), crate::JournalError> {
            self.0.prune_for_saga_type(t, id)
        }
        fn check_and_mark_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.0.check_and_mark_for_run(c, k)
        }
        fn is_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.0.is_processed_for_run(c, k)
        }
        fn mark_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.0.mark_processed_for_run(c, k)
        }
        fn remove_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.0.remove_processed_for_run(c, k)
        }
        fn list_sagas(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
            self.0.list_sagas()
        }
        fn admit_and_record_intent(
            &self,
            c: &crate::SagaContext,
            k: &str,
            t: &str,
        ) -> Result<crate::StoreAdmission, crate::JournalError> {
            self.0.admit_and_record_intent(c, k, t)
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
            self.0.unresolved_saga_ids()
        }
        fn compact_terminal_detail(&self, limit: usize) -> Result<usize, crate::JournalError> {
            self.0.compact_terminal_detail(limit)
        }
        fn prune_resolved_before(
            &self,
            cutoff: u64,
            limit: usize,
        ) -> Result<usize, crate::JournalError> {
            self.0.prune_resolved_before(cutoff, limit)
        }
        fn max_run_start_millis(&self) -> Result<u64, crate::JournalError> {
            self.0.max_run_start_millis()
        }
    }

    let inner = std::sync::Arc::new(InMemoryParticipantStore::new());
    let mut support =
        crate::SagaParticipantSupport::new(ReadFailStore(std::sync::Arc::clone(&inner)));
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(9916)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(3_000)
        .build();
    let completed =
        super::executing_state_from_context(&ctx, "test", 3_000).complete(vec![], vec![], 3_001);
    let run = support.ensure_run_state(&ctx.saga_type, ctx.saga_id);
    run.run_started_at_millis = Some(ctx.saga_started_at_millis);
    run.state = Some(crate::SagaStateEntry::Completed(completed));
    support.finalize_volatile_terminal(
        &ctx.saga_type,
        ctx.saga_id,
        ctx.saga_started_at_millis,
        crate::ParticipantTerminalKind::Completed,
        "completed",
        3_002,
    );
    // Notice: terminal_latched is FALSE (only forward step completed, not saga terminal!).
    super::publish_active_saga_panic_quarantine(
        &mut support,
        &ctx,
        super::ActiveSagaExecutionPhase::CompensationExecution,
        &"comp panic",
        "alpha_step",
        "worker".into(),
    );
    assert!(
        support.is_terminal_latched_for_type(&ctx.saga_type, ctx.saga_id),
        "forward-step Completed without saga-terminal Completed must still quarantine on read error"
    );
}

#[test]
fn round1_accept_rejects_invalid_execution_id_without_mutating_state() {
    let mut actor = WorkflowTestActor::default();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(9917)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let policy = crate::AcceptedStepPolicy::try_new(
        std::time::Duration::from_secs(1),
        std::time::Duration::from_secs(10),
        crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
    )
    .unwrap();
    for bad in ["", "bad id", "bad\tid", "bad\nid"] {
        let exec = crate::StepExecutionId::new(bad);
        assert!(matches!(
            actor.accept_step(
                ctx.clone(),
                "alpha_step".into(),
                exec.clone(),
                policy.clone(),
                vec![1],
                vec![2],
                1_000,
            ),
            Err(crate::AcceptedStepError::InvalidExecutionId { .. })
        ));
        assert!(matches!(
            super::accept_started_workflow_step(
                &mut actor,
                ctx.clone(),
                "alpha_step".into(),
                exec.clone(),
                policy.clone(),
                vec![1],
                vec![2],
            ),
            Err(crate::AcceptedStepError::InvalidExecutionId { .. })
        ));
        assert!(matches!(
            super::accept_started_workflow_compensation(
                &mut actor,
                ctx.clone(),
                "alpha_step".into(),
                exec,
                policy.clone(),
                vec![1],
                vec![2],
            ),
            Err(crate::AcceptedStepError::InvalidExecutionId { .. })
        ));
    }
    assert!(
        actor
            .saga_store()
            .read_for_saga_type(&ctx.saga_type, ctx.saga_id)
            .unwrap()
            .is_empty(),
        "invalid StepExecutionId must not mutate journal"
    );
    assert_eq!(actor.saga.volatile_run_count(), 0);
}

#[test]
fn round2_current_run_anchors_reconciliation_and_folds_terminal_and_interleaved_open() {
    let r2 = DeterministicContextBuilder::default()
        .with_saga_id(9920)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(2_000)
        .build();
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(9920)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let entries = vec![
        crate::JournalEntry {
            sequence: 1,
            recorded_at_millis: 1_000,
            event: crate::ParticipantEvent::ParticipantRunRecorded {
                saga_type: r1.saga_type.clone(),
                saga_started_at_millis: 1_000,
                recorded_at_millis: 1_000,
            },
        },
        crate::JournalEntry {
            sequence: 2,
            recorded_at_millis: 2_000,
            event: crate::ParticipantEvent::ParticipantRunRecorded {
                saga_type: r2.saga_type.clone(),
                saga_started_at_millis: 2_000,
                recorded_at_millis: 2_000,
            },
        },
        // Interleaved older r1 runs and closes; r2 stays open.
        crate::JournalEntry {
            sequence: 3,
            recorded_at_millis: 2_001,
            event: crate::ParticipantEvent::ParticipantRunRecorded {
                saga_type: r1.saga_type.clone(),
                saga_started_at_millis: 1_000,
                recorded_at_millis: 2_001,
            },
        },
        crate::JournalEntry {
            sequence: 4,
            recorded_at_millis: 2_002,
            event: crate::ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: r1.saga_type.clone(),
                saga_started_at_millis: 1_000,
                outcome: crate::ParticipantTerminalKind::Completed,
                reason: "r1 done".into(),
                recorded_at_millis: 2_002,
            },
        },
        // Implicit event for r2 after interleaved r1 closed.
        crate::JournalEntry {
            sequence: 5,
            recorded_at_millis: 2_003,
            event: crate::ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 2_003,
            },
        },
        // Explicit reconciliation evidence for r2 even inside another segment.
        crate::JournalEntry {
            sequence: 6,
            recorded_at_millis: 2_004,
            event: crate::ParticipantEvent::ParticipantReconciliationEvidence {
                context: r2.clone(),
                output: vec![1],
                compensation_data: vec![2],
                reason: "r2 recon".into(),
                recorded_at_millis: 2_004,
            },
        },
        // Quarantined tombstone followed by late ordinary Completed tombstone -> Quarantined must win.
        crate::JournalEntry {
            sequence: 7,
            recorded_at_millis: 2_005,
            event: crate::ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: r2.saga_type.clone(),
                saga_started_at_millis: 2_000,
                outcome: crate::ParticipantTerminalKind::Quarantined,
                reason: "r2 q".into(),
                recorded_at_millis: 2_005,
            },
        },
        crate::JournalEntry {
            sequence: 8,
            recorded_at_millis: 2_006,
            event: crate::ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: r2.saga_type.clone(),
                saga_started_at_millis: 2_000,
                outcome: crate::ParticipantTerminalKind::Completed,
                reason: "late completed".into(),
                recorded_at_millis: 2_006,
            },
        },
    ];
    let run = super::recovery::current_run(&entries);
    assert_eq!(
        run.terminal,
        Some(crate::ParticipantTerminalKind::Quarantined),
        "Quarantined tombstone must dominate later Completed"
    );
    assert!(
        run.entries.iter().any(|e| matches!(
            e.event,
            crate::ParticipantEvent::StepExecutionStarted { .. }
        )),
        "closing interleaved older r1 must restore r2 segment"
    );
    assert!(
        run.entries.iter().any(|e| matches!(
            e.event,
            crate::ParticipantEvent::ParticipantReconciliationEvidence { .. }
        )),
        "explicit reconciliation evidence for winning run must be retained"
    );
}

#[test]
fn round2_retain_late_accepted_completion_latches_fence_on_write_failure() {
    struct AppendFailStore(InMemoryParticipantStore);
    impl ParticipantStore for AppendFailStore {
        fn append_for_run(
            &self,
            c: &crate::SagaContext,
            e: crate::ParticipantEvent,
        ) -> Result<u64, crate::JournalError> {
            self.0.append_for_run(c, e)
        }
        fn append_batch_for_run(
            &self,
            _: &crate::SagaContext,
            _: Vec<crate::ParticipantEvent>,
        ) -> Result<Vec<u64>, crate::JournalError> {
            Err(crate::JournalError::Storage("batch write down".into()))
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            _: &crate::SagaContext,
            _: Option<u64>,
            _: Vec<crate::ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, crate::JournalError> {
            Err(crate::JournalError::Storage("batch write down".into()))
        }
        fn read_for_saga_type(
            &self,
            t: &str,
            id: crate::SagaId,
        ) -> Result<Vec<crate::JournalEntry>, crate::JournalError> {
            self.0.read_for_saga_type(t, id)
        }
        fn prune_for_saga_type(
            &self,
            t: &str,
            id: crate::SagaId,
        ) -> Result<(), crate::JournalError> {
            self.0.prune_for_saga_type(t, id)
        }
        fn check_and_mark_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.0.check_and_mark_for_run(c, k)
        }
        fn is_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.0.is_processed_for_run(c, k)
        }
        fn mark_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.0.mark_processed_for_run(c, k)
        }
        fn remove_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.0.remove_processed_for_run(c, k)
        }
        fn list_sagas(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
            self.0.list_sagas()
        }
        fn admit_and_record_intent(
            &self,
            c: &crate::SagaContext,
            k: &str,
            t: &str,
        ) -> Result<crate::StoreAdmission, crate::JournalError> {
            self.0.admit_and_record_intent(c, k, t)
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
            self.0.unresolved_saga_ids()
        }
        fn compact_terminal_detail(&self, l: usize) -> Result<usize, crate::JournalError> {
            self.0.compact_terminal_detail(l)
        }
        fn prune_resolved_before(&self, c: u64, l: usize) -> Result<usize, crate::JournalError> {
            self.0.prune_resolved_before(c, l)
        }
        fn max_run_start_millis(&self) -> Result<u64, crate::JournalError> {
            self.0.max_run_start_millis()
        }
    }
    struct Actor(SagaParticipantSupport<AppendFailStore>);
    impl HasSagaParticipantSupport for Actor {
        type Store = AppendFailStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.0
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.0
        }
    }

    let mut actor = Actor(SagaParticipantSupport::new(AppendFailStore(
        InMemoryParticipantStore::new(),
    )));
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(9921)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let exec = crate::StepExecutionId::new("late_9921");
    actor
        .record_event_for_run_strict(
            &ctx,
            crate::ParticipantEvent::AcceptedStepRecorded {
                context: ctx.clone(),
                participant_id: "alpha_step".into(),
                execution_id: exec.clone(),
                idle_timeout_millis: 1000,
                hard_timeout_millis: 10000,
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                saga_input: vec![],
                compensation_data: vec![],
                accepted_at_millis: 1_000,
                deadline_at_millis: 2_000,
                hard_deadline_at_millis: 11_000,
            },
        )
        .unwrap();
    let err = actor
        .accepted_step(&ctx.saga_type, ctx.saga_id, exec)
        .complete(crate::AcceptedStepCompletion {
            completed_at_millis: 1_500,
            output: vec![1],
            compensation_data: vec![2],
        })
        .unwrap_err();
    assert!(matches!(err, crate::AcceptedStepError::Durability { .. }));
    assert!(
        actor
            .0
            .has_unpersisted_quarantine_for_type(&ctx.saga_type, ctx.saga_id),
        "retain_late_accepted_completion write failure must latch unpersisted_quarantine_fence"
    );
}

#[test]
fn round2_persist_recovery_quarantine_prepends_run_header_when_target_not_active_open() {
    let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(9922)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let r2 = DeterministicContextBuilder::default()
        .with_saga_id(9922)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(2_000)
        .build();
    // Explicit r2 marker with NO ParticipantRunRecorded header for r2.
    // Open StepExecutionStarted on r1 followed by r2 run header is avoided; instead use
    // AcceptedCompensationRecorded missing request on r2 so recovery calls persist_recovery_quarantine.
    support
        .store
        .append_batch_for_run(
            &r1,
            vec![
                crate::ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 1_000,
                    recorded_at_millis: 1_000,
                },
                crate::ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 1_000,
                    outcome: crate::ParticipantTerminalKind::Completed,
                    reason: "r1 done".into(),
                    recorded_at_millis: 1_001,
                },
            ],
        )
        .unwrap();
    support
        .store
        .append_for_run(
            &r2,
            crate::ParticipantEvent::AcceptedCompensationRecorded {
                context: r2.clone(),
                participant_id: "alpha_step".into(),
                execution_id: crate::StepExecutionId::new("ac_9922"),
                saga_input: vec![],
                compensation_data: vec![1],
                idle_timeout_millis: 1000,
                hard_timeout_millis: 10000,
                accepted_at_millis: 2_000,
                deadline_at_millis: 3_000,
                hard_deadline_at_millis: 12_000,
            },
        )
        .unwrap();
    let events = super::recovery::recover_participants_startup(
        &mut support,
        &[("alpha_step", "alpha_workflow")],
    )
    .unwrap();
    assert!(
        events
            .iter()
            .any(|e| matches!(e, crate::SagaChoreographyEvent::SagaQuarantined { .. })),
        "expected recovery quarantine event, got {events:?}"
    );
    let stored = support
        .store
        .read_for_saga_type(&r2.saga_type, r2.saga_id)
        .unwrap();
    let q_pos = stored
        .iter()
        .position(|e| matches!(e.event, crate::ParticipantEvent::Quarantined { .. }))
        .expect("Quarantined must be persisted");
    assert!(
        q_pos > 0
            && matches!(
                &stored[q_pos - 1].event,
                crate::ParticipantEvent::ParticipantRunRecorded {
                    saga_started_at_millis: 2_000,
                    ..
                }
            ),
        "must prepend ParticipantRunRecorded(2000) before Quarantined when target is not active_open_run: {stored:?}"
    );
}

#[test]
fn round2_active_panic_quarantine_normalizes_reserved_step_name() {
    let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
    let bus = crate::SagaChoreographyBus::new();
    let captured = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let cap_cb = std::sync::Arc::clone(&captured);
    let _sub = bus
        .subscribe_checked_fn("alpha_workflow", move |ev| {
            cap_cb.lock().unwrap().push(ev.clone());
            true
        })
        .unwrap();
    support.attach_bus(bus).unwrap();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(9923)
        .with_saga_type("alpha_workflow")
        .with_step_name(crate::TERMINAL_RESOLVER_STEP)
        .with_started_at_millis(1_000)
        .build();
    super::publish_active_saga_panic_quarantine(
        &mut support,
        &ctx,
        super::ActiveSagaExecutionPhase::StepExecution,
        &"boom",
        crate::TERMINAL_RESOLVER_STEP,
        "worker_p".into(),
    );
    let got = captured
        .lock()
        .unwrap()
        .iter()
        .find(|ev| matches!(ev, crate::SagaChoreographyEvent::SagaQuarantined { .. }))
        .cloned();
    let Some(crate::SagaChoreographyEvent::SagaQuarantined { context, step, .. }) = got else {
        panic!("expected normalized SagaQuarantined delivered through bus.publish_strict");
    };
    assert_eq!(context.step_name.as_ref(), "active_panic");
    assert_eq!(step.as_ref(), "active_panic");
}

#[test]
fn round2_unstarted_comp_request_end_to_end_recovery_executes_compensation_and_settles_failed() {
    use crate::resolver::{
        FailureAuthority, InMemoryTerminalResolverJournal, SuccessCriteria, TerminalPolicy,
        TerminalResolverJournal,
    };
    use crate::{
        AcceptedStepTimeoutOutcome, CompensationError, CompensationOutput, DependencySpec,
        HasSagaParticipantSupport, ParticipantStore, SagaChoreographyBus, SagaChoreographyEvent,
        SagaFailureDetails, SagaParticipant, SagaParticipantSupport, SagaWorkflowContract,
        SagaWorkflowStepContract, StepError, StepExecutionId, StepOutput,
    };
    use std::collections::HashSet;
    use std::sync::{Arc, mpsc};
    use std::time::Duration;

    struct TwoStepContract;
    impl SagaWorkflowContract for TwoStepContract {
        fn saga_type() -> &'static str {
            "r2_unstarted_comp_wf"
        }
        fn first_step() -> &'static str {
            "step1"
        }
        fn steps() -> &'static [SagaWorkflowStepContract] {
            const STEPS: &[SagaWorkflowStepContract] = &[
                SagaWorkflowStepContract {
                    step_name: "step1",
                    participant_id: "step1",
                    depends_on: DependencySpec::OnSagaStart,
                },
                SagaWorkflowStepContract {
                    step_name: "step2",
                    participant_id: "step2",
                    depends_on: DependencySpec::After("step1"),
                },
            ];
            STEPS
        }
        fn terminal_policy() -> TerminalPolicy {
            let criteria = SuccessCriteria::AllOf(
                ["step1", "step2"]
                    .into_iter()
                    .map(Into::into)
                    .collect::<HashSet<_>>(),
            );
            TerminalPolicy::try_new(
                Self::saga_type().into(),
                "r2_unstarted_comp_policy".into(),
                FailureAuthority::AnyParticipant,
                criteria,
                Duration::from_secs(10),
                Duration::from_secs(5),
                Self::steps(),
            )
            .unwrap()
        }
    }

    struct CompParticipant {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        comp_count: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl HasSagaParticipantSupport for CompParticipant {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for CompParticipant {
        fn step_name(&self) -> &str {
            "step1"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["r2_unstarted_comp_wf"]
        }
        fn execute_step(
            &mut self,
            _context: &crate::SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Completed {
                output: vec![1],
                compensation_data: vec![9],
            })
        }
        fn compensate_step(
            &mut self,
            _context: &crate::SagaContext,
            _compensation_data: &[u8],
        ) -> Result<CompensationOutput, CompensationError> {
            self.comp_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(CompensationOutput::Completed)
        }
    }

    let base_now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    // Test all 3 unstarted_comp_request shapes:
    // 0 = confirmed effect, 1 = compensable accepted step, 2 = no-effect rejection.
    for case in 0..3u64 {
        let saga_id = crate::SagaId::new(9950 + case);
        let started_at = base_now.saturating_sub(500) + case;
        let root_ctx = DeterministicContextBuilder::default()
            .with_saga_id(saga_id.get())
            .with_saga_type("r2_unstarted_comp_wf")
            .with_step_name("step1")
            .with_started_at_millis(started_at)
            .with_event_at_millis(started_at)
            .build();
        let step2_ctx = root_ctx
            .try_next_step("step2")
            .unwrap()
            .with_event_timestamp_millis(started_at + 2);
        let comp_req_ctx = root_ctx
            .next_step_unchecked(crate::TERMINAL_RESOLVER_STEP)
            .with_event_timestamp_millis(started_at + 3);
        let failure = SagaFailureDetails::new("step2", "step2", None, "boom", started_at + 2);

        let resolver_journal = Arc::new(
            InMemoryTerminalResolverJournal::for_saga_type("r2_unstarted_comp_wf").unwrap(),
        );
        let mut r_events = vec![
            SagaChoreographyEvent::SagaStarted {
                context: root_ctx.clone(),
                payload: vec![1],
            },
            SagaChoreographyEvent::StepStarted {
                context: root_ctx.clone(),
            },
        ];
        if case == 1 || case == 2 {
            r_events.push(SagaChoreographyEvent::StepAccepted {
                context: root_ctx.clone(),
                participant_id: "step1".into(),
                execution_id: StepExecutionId::new("exec-1"),
                compensation_available: true,
                timeouts_enabled: true,
                deadline_at_millis: started_at + 60_000,
                hard_deadline_at_millis: started_at + 120_000,
                timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            });
        } else {
            r_events.push(SagaChoreographyEvent::StepCompleted {
                context: root_ctx.clone(),
                saga_input: vec![1],
                output: vec![1],
                compensation_available: true,
                has_declared_effect: true,
            });
        }
        r_events.push(SagaChoreographyEvent::StepStarted {
            context: step2_ctx.clone(),
        });
        r_events.push(SagaChoreographyEvent::StepFailed {
            context: step2_ctx.clone(),
            participant_id: "step2".into(),
            error_code: None,
            error: "boom".into(),
            requires_compensation: true,
        });
        r_events.push(SagaChoreographyEvent::CompensationRequested {
            context: comp_req_ctx.clone(),
            failed_step: "step2".into(),
            reason: "boom".into(),
            failure: failure.clone(),
            steps_to_compensate: vec!["step1".into()],
        });
        resolver_journal.append_batch(&r_events).unwrap();

        let p_store = InMemoryParticipantStore::new();
        let mut p_events = vec![
            crate::ParticipantEvent::ParticipantRunRecorded {
                saga_type: "r2_unstarted_comp_wf".into(),
                saga_started_at_millis: started_at,
                recorded_at_millis: started_at,
            },
            crate::ParticipantEvent::StepTriggered {
                triggering_event: "SagaStarted".into(),
                triggered_at_millis: started_at,
            },
            crate::ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: started_at,
            },
        ];
        match case {
            0 => p_events.push(crate::ParticipantEvent::ParticipantForwardOutcomeRecorded {
                outcome: crate::ParticipantForwardOutcome {
                    context: root_ctx.clone(),
                    saga_input: vec![1],
                    output: vec![1],
                    compensation_data: vec![9],
                    effect: None,
                    receipt: None,
                    recorded_at_millis: started_at + 1,
                },
            }),
            1 => p_events.push(crate::ParticipantEvent::AcceptedStepRecorded {
                context: root_ctx.clone(),
                participant_id: "step1".into(),
                execution_id: StepExecutionId::new("exec-1"),
                saga_input: vec![1],
                compensation_data: vec![9],
                accepted_at_millis: started_at + 1,
                idle_timeout_millis: 60_000,
                hard_timeout_millis: 120_000,
                deadline_at_millis: started_at + 60_000,
                hard_deadline_at_millis: started_at + 120_000,
                timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            }),
            _ => {
                p_events.push(crate::ParticipantEvent::AcceptedStepRecorded {
                    context: root_ctx.clone(),
                    participant_id: "step1".into(),
                    execution_id: StepExecutionId::new("exec-1"),
                    saga_input: vec![1],
                    compensation_data: vec![9],
                    accepted_at_millis: started_at + 1,
                    idle_timeout_millis: 60_000,
                    hard_timeout_millis: 120_000,
                    deadline_at_millis: started_at + 60_000,
                    hard_deadline_at_millis: started_at + 120_000,
                    timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                });
                p_events.push(crate::ParticipantEvent::StepExecutionFailed {
                    error: "clean reject".into(),
                    requires_compensation: false,
                    failed_at_millis: started_at + 2,
                });
            }
        }
        p_events.push(crate::ParticipantEvent::CompensationRequestRecorded {
            context: comp_req_ctx.clone(),
            failed_step: "step2".into(),
            reason: "boom".into(),
            failure,
            steps_to_compensate: vec!["step1".into()],
            requested_at_millis: started_at + 3,
        });
        p_store.append_batch_for_run(&root_ctx, p_events).unwrap();

        let bus = SagaChoreographyBus::new();
        let setup = bus
            .workflow::<TwoStepContract>()
            .unwrap()
            .attach_durable_resolver("resolver", Arc::clone(&resolver_journal))
            .unwrap();

        let (term_tx, term_rx) = mpsc::channel();
        let _obs = bus
            .subscribe_checked_fn("r2_unstarted_comp_wf", move |ev| {
                if ev.is_terminal() {
                    let _ = term_tx.send(ev.clone());
                }
                true
            })
            .unwrap();

        let comp_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut actor = CompParticipant {
            saga: SagaParticipantSupport::new(p_store),
            comp_count: Arc::clone(&comp_count),
        };
        actor.saga.attach_bus(bus.clone()).unwrap();
        let (step1_tx, step1_rx) = mpsc::channel();
        let _sub1 = bus
            .subscribe_workflow_step_fn("r2_unstarted_comp_wf", "step1", move |ev| {
                step1_tx.send(ev.clone()).is_ok()
            })
            .unwrap();
        let _sub2 = bus
            .subscribe_workflow_step_fn("r2_unstarted_comp_wf", "step2", |_| true)
            .unwrap();

        let recovered = super::recover_and_publish_participant_startup(
            &mut actor.saga,
            &[("step1", "r2_unstarted_comp_wf")],
        )
        .unwrap();
        assert_eq!(
            recovered, 1,
            "case {case} must publish recovered CompensationRequested"
        );
        setup.activate().unwrap();

        // Drain step1's mailbox (modeling real actor mailbox delivery).
        while let Ok(ev) = step1_rx.recv_timeout(Duration::from_millis(150)) {
            super::SagaIngress::sync_participant(&mut actor, ev).apply();
        }

        let terminal = term_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap_or_else(|err| panic!("case {case} hung waiting for SagaFailed: {err:?}"));
        assert!(
            matches!(terminal, SagaChoreographyEvent::SagaFailed { .. }),
            "case {case} must settle SagaFailed, got {terminal:?}"
        );
        assert_eq!(
            comp_count.load(std::sync::atomic::Ordering::SeqCst),
            usize::from(case != 2),
            "case {case} compensation execution count mismatch"
        );
    }
}

#[test]
fn round3_duplicate_complete_after_cleanly_compensated_failure_does_not_quarantine() {
    use crate::{
        AcceptedStepCompletion, AcceptedStepError, AcceptedStepPolicy, AcceptedStepTimeoutOutcome,
        HasSagaParticipantSupport, ParticipantEvent, ParticipantTerminalKind,
        SagaParticipantSupport, StepExecutionId,
    };
    use std::time::Duration;

    struct Actor(SagaParticipantSupport<InMemoryParticipantStore>);
    impl HasSagaParticipantSupport for Actor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.0
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.0
        }
    }

    let mut actor = Actor(SagaParticipantSupport::new(InMemoryParticipantStore::new()));
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(9931)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let r2 = DeterministicContextBuilder::default()
        .with_saga_id(9931)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(2_000)
        .build();
    let policy = AcceptedStepPolicy {
        idle_timeout: Duration::from_secs(5),
        hard_timeout: Duration::from_secs(10),
        timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
    };
    let exec1 = StepExecutionId::new("exec_1");
    super::accept_workflow_step_at(
        &mut actor,
        r1.clone(),
        "alpha_step".into(),
        exec1.clone(),
        policy.clone(),
        vec![],
        vec![],
        1_000,
    )
    .unwrap();
    actor
        .accepted_step(&r1.saga_type, r1.saga_id, exec1.clone())
        .complete(AcceptedStepCompletion {
            completed_at_millis: 1_100,
            output: vec![1],
            compensation_data: vec![2],
        })
        .unwrap();
    actor
        .record_batch_for_run_strict(
            &r1,
            vec![
                ParticipantEvent::CompensationStarted {
                    attempt: 1,
                    started_at_millis: 1_200,
                },
                ParticipantEvent::CompensationCompleted {
                    completed_at_millis: 1_250,
                },
            ],
        )
        .unwrap();
    actor
        .retain_terminal_saga_strict(&r1, ParticipantTerminalKind::Failed, "downstream failed")
        .unwrap();

    // Without Run 2, redelivering complete(exec_1) returns Err(AlreadyTerminal) without quarantine.
    let err_no_r2 = actor
        .accepted_step(&r1.saga_type, r1.saga_id, exec1.clone())
        .complete(AcceptedStepCompletion {
            completed_at_millis: 1_300,
            output: vec![1],
            compensation_data: vec![2],
        })
        .unwrap_err();
    assert!(
        matches!(err_no_r2, AcceptedStepError::AlreadyTerminal { .. }),
        "expected AlreadyTerminal without Run 2, got {err_no_r2:?}"
    );
    let entries = actor
        .saga_store()
        .read_for_saga_type(&r1.saga_type, r1.saga_id)
        .unwrap();
    assert_eq!(
        crate::state_ext::analyze_entries(&entries, Some(&r1))
            .terminal_of(&r1)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Failed),
        "Run 1 must remain Failed (not Quarantined)"
    );

    // Start Run 2 with exec_2 and redeliver complete(exec_1).
    let exec2 = StepExecutionId::new("exec_2");
    super::accept_workflow_step_at(
        &mut actor,
        r2.clone(),
        "alpha_step".into(),
        exec2.clone(),
        policy,
        vec![],
        vec![],
        2_000,
    )
    .unwrap();
    let err_with_r2 = actor
        .accepted_step(&r1.saga_type, r1.saga_id, exec1)
        .complete(AcceptedStepCompletion {
            completed_at_millis: 2_100,
            output: vec![1],
            compensation_data: vec![2],
        })
        .unwrap_err();
    assert!(
        matches!(err_with_r2, AcceptedStepError::ExecutionIdMismatch { .. }),
        "expected ExecutionIdMismatch with active Run 2, got {err_with_r2:?}"
    );
    let entries = actor
        .saga_store()
        .read_for_saga_type(&r1.saga_type, r1.saga_id)
        .unwrap();
    assert_eq!(
        crate::state_ext::analyze_entries(&entries, Some(&r1))
            .terminal_of(&r1)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Failed),
        "Run 1 must NOT be quarantined on duplicate complete after clean compensation"
    );
    assert_eq!(
        crate::state_ext::analyze_entries(&entries, Some(&r2)).terminal_of(&r2),
        None,
        "Run 2 must remain active"
    );
}

#[test]
fn round3_publish_active_panic_quarantine_normalizes_reserved_participant_id() {
    let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
    let bus = crate::SagaChoreographyBus::new();
    let captured = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let cap_cb = std::sync::Arc::clone(&captured);
    let _sub = bus
        .subscribe_checked_fn("alpha_workflow", move |ev| {
            cap_cb.lock().unwrap().push(ev.clone());
            true
        })
        .unwrap();
    support.attach_bus(bus).unwrap();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(9932)
        .with_saga_type("alpha_workflow")
        .with_step_name(crate::TERMINAL_RESOLVER_STEP)
        .with_started_at_millis(1_000)
        .build();
    super::publish_active_saga_panic_quarantine(
        &mut support,
        &ctx,
        super::ActiveSagaExecutionPhase::StepExecution,
        &"boom",
        "alpha_step",
        crate::TERMINAL_RESOLVER_STEP.into(),
    );
    let got = captured
        .lock()
        .unwrap()
        .iter()
        .find(|ev| matches!(ev, crate::SagaChoreographyEvent::SagaQuarantined { .. }))
        .cloned();
    let Some(crate::SagaChoreographyEvent::SagaQuarantined {
        context,
        step,
        participant_id,
        ..
    }) = got
    else {
        panic!("expected SagaQuarantined delivered through bus.publish_strict");
    };
    assert_ne!(context.step_name.as_ref(), crate::TERMINAL_RESOLVER_STEP);
    assert_ne!(step.as_ref(), crate::TERMINAL_RESOLVER_STEP);
    assert_ne!(participant_id.as_ref(), crate::TERMINAL_RESOLVER_STEP);
    assert_eq!(participant_id.as_ref(), "alpha_step");
}

#[test]
fn round3_current_run_ignores_duplicate_recon_evidence_for_older_quarantined_run() {
    use crate::{JournalEntry, ParticipantEvent, ParticipantTerminalKind};
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(9933)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(100)
        .build();
    let r2 = DeterministicContextBuilder::default()
        .with_saga_id(9933)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(200)
        .build();
    let panic_reason =
        super::panic_quarantine_reason(super::ActiveSagaExecutionPhase::StepExecution, "boom");
    let entries = vec![
        JournalEntry {
            sequence: 1,
            recorded_at_millis: 100,
            event: ParticipantEvent::ParticipantRunRecorded {
                saga_type: r1.saga_type.clone(),
                saga_started_at_millis: 100,
                recorded_at_millis: 100,
            },
        },
        JournalEntry {
            sequence: 2,
            recorded_at_millis: 200,
            event: ParticipantEvent::ParticipantRunRecorded {
                saga_type: r2.saga_type.clone(),
                saga_started_at_millis: 200,
                recorded_at_millis: 200,
            },
        },
        // First late callback on r1 (quarantines r1 + terminal).
        JournalEntry {
            sequence: 3,
            recorded_at_millis: 205,
            event: ParticipantEvent::ParticipantReconciliationEvidence {
                context: r1.clone(),
                output: vec![1],
                compensation_data: vec![],
                reason: "late r1 #1".into(),
                recorded_at_millis: 205,
            },
        },
        JournalEntry {
            sequence: 4,
            recorded_at_millis: 205,
            event: ParticipantEvent::Quarantined {
                reason: "late r1 #1".into(),
                quarantined_at_millis: 205,
            },
        },
        JournalEntry {
            sequence: 5,
            recorded_at_millis: 205,
            event: ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: r1.saga_type.clone(),
                saga_started_at_millis: 100,
                outcome: ParticipantTerminalKind::Quarantined,
                reason: "late r1 #1".into(),
                recorded_at_millis: 205,
            },
        },
        // Second duplicate standalone recon evidence on already-quarantined r1 while r2 is open.
        JournalEntry {
            sequence: 6,
            recorded_at_millis: 210,
            event: ParticipantEvent::ParticipantReconciliationEvidence {
                context: r1.clone(),
                output: vec![2],
                compensation_data: vec![],
                reason: "late r1 #2".into(),
                recorded_at_millis: 210,
            },
        },
        // Active panic on r2 appends implicit Quarantined.
        JournalEntry {
            sequence: 7,
            recorded_at_millis: 220,
            event: ParticipantEvent::Quarantined {
                reason: panic_reason.clone(),
                quarantined_at_millis: 220,
            },
        },
        JournalEntry {
            sequence: 8,
            recorded_at_millis: 220,
            event: ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: r2.saga_type.clone(),
                saga_started_at_millis: 200,
                outcome: ParticipantTerminalKind::Quarantined,
                reason: panic_reason.clone(),
                recorded_at_millis: 220,
            },
        },
    ];
    let got_reason = super::panic_quarantine_reason_from_entries(&entries);
    assert_eq!(got_reason.as_deref(), Some(panic_reason.as_ref()));
    let run = super::recovery::current_run(&entries);
    assert!(
        run.entries.iter().any(|e| matches!(
            &e.event,
            ParticipantEvent::Quarantined { reason, .. } if reason == &panic_reason
        )),
        "current_run must retain r2's Quarantined entry"
    );
}

#[test]
fn round3_collect_recovered_run_preserves_older_quarantine_reason_over_newer_completed_reason() {
    use crate::{ParticipantEvent, ParticipantTerminalKind, SagaChoreographyEvent};
    let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(9934)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(100)
        .build();
    let r2 = DeterministicContextBuilder::default()
        .with_saga_id(9934)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(200)
        .build();
    support
        .store
        .append_batch_for_run(
            &r1,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    recorded_at_millis: 100,
                },
                ParticipantEvent::Quarantined {
                    reason: "late_r1_quarantine".into(),
                    quarantined_at_millis: 105,
                },
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    outcome: ParticipantTerminalKind::Quarantined,
                    reason: "late_r1_quarantine".into(),
                    recorded_at_millis: 105,
                },
            ],
        )
        .unwrap();
    support
        .store
        .append_batch_for_run(
            &r2,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r2.saga_type.clone(),
                    saga_started_at_millis: 200,
                    recorded_at_millis: 200,
                },
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r2.saga_type.clone(),
                    saga_started_at_millis: 200,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "saga completed".into(),
                    recorded_at_millis: 210,
                },
            ],
        )
        .unwrap();

    let recovered =
        super::recover_participants_startup(&mut support, &[("alpha_step", "alpha_workflow")])
            .unwrap();
    let q = recovered
        .into_iter()
        .find_map(|ev| match ev {
            SagaChoreographyEvent::SagaQuarantined { reason, .. } => Some(reason),
            _ => None,
        })
        .expect("expected SagaQuarantined from older quarantined run");
    assert_eq!(q.as_ref(), "late_r1_quarantine");
}

#[test]
fn round3_timeout_poll_skips_accepted_step_with_durable_forward_outcome() {
    use crate::{
        AcceptedStepPolicy, AcceptedStepTimeoutOutcome, HasSagaParticipantSupport,
        ParticipantEvent, ParticipantForwardOutcome, SagaId, SagaParticipantSupport,
        StepExecutionId,
    };
    use std::sync::Arc;
    use std::time::Duration;

    struct SharedStore(Arc<InMemoryParticipantStore>);
    impl ParticipantStore for SharedStore {
        fn append_for_run(
            &self,
            c: &crate::SagaContext,
            e: ParticipantEvent,
        ) -> Result<u64, crate::JournalError> {
            self.0.append_for_run(c, e)
        }
        fn append_batch_for_run(
            &self,
            c: &crate::SagaContext,
            e: Vec<ParticipantEvent>,
        ) -> Result<Vec<u64>, crate::JournalError> {
            self.0.append_batch_for_run(c, e)
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            c: &crate::SagaContext,
            expected_last_seq: Option<u64>,
            e: Vec<ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, crate::JournalError> {
            self.0
                .append_batch_for_run_if_unchanged(c, expected_last_seq, e)
        }
        fn read_for_saga_type(
            &self,
            t: &str,
            id: SagaId,
        ) -> Result<Vec<crate::JournalEntry>, crate::JournalError> {
            self.0.read_for_saga_type(t, id)
        }
        fn prune_for_saga_type(&self, t: &str, id: SagaId) -> Result<(), crate::JournalError> {
            self.0.prune_for_saga_type(t, id)
        }
        fn check_and_mark_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.0.check_and_mark_for_run(c, k)
        }
        fn is_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.0.is_processed_for_run(c, k)
        }
        fn mark_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.0.mark_processed_for_run(c, k)
        }
        fn remove_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.0.remove_processed_for_run(c, k)
        }
        fn list_sagas(&self) -> Result<Vec<SagaId>, crate::JournalError> {
            self.0.list_sagas()
        }
        fn admit_and_record_intent(
            &self,
            c: &crate::SagaContext,
            k: &str,
            t: &str,
        ) -> Result<crate::StoreAdmission, crate::JournalError> {
            self.0.admit_and_record_intent(c, k, t)
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, crate::JournalError> {
            self.0.unresolved_saga_ids()
        }
        fn compact_terminal_detail(&self, l: usize) -> Result<usize, crate::JournalError> {
            self.0.compact_terminal_detail(l)
        }
        fn prune_resolved_before(&self, c: u64, l: usize) -> Result<usize, crate::JournalError> {
            self.0.prune_resolved_before(c, l)
        }
        fn max_run_start_millis(&self) -> Result<u64, crate::JournalError> {
            self.0.max_run_start_millis()
        }
    }
    struct Actor(SagaParticipantSupport<SharedStore>);
    impl HasSagaParticipantSupport for Actor {
        type Store = SharedStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.0
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.0
        }
    }

    let shared = Arc::new(InMemoryParticipantStore::new());
    let mut actor = Actor(SagaParticipantSupport::new(SharedStore(Arc::clone(
        &shared,
    ))));
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(9935)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let policy = AcceptedStepPolicy {
        idle_timeout: Duration::from_millis(500),
        hard_timeout: Duration::from_millis(1_000),
        timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
    };
    let exec = StepExecutionId::new("exec_1");
    super::accept_workflow_step_at(
        &mut actor,
        ctx.clone(),
        "alpha_step".into(),
        exec,
        policy,
        vec![],
        vec![],
        1_000,
    )
    .unwrap();

    // Commit ParticipantForwardOutcomeRecorded directly on shared store (simulating another instance / crash boundary).
    shared
        .append_for_run(
            &ctx,
            ParticipantEvent::ParticipantForwardOutcomeRecorded {
                outcome: ParticipantForwardOutcome {
                    context: ctx.clone(),
                    output: vec![42],
                    saga_input: vec![],
                    compensation_data: vec![],
                    effect: None,
                    receipt: None,
                    recorded_at_millis: 1_100,
                },
            },
        )
        .unwrap();

    let events = actor.poll_accepted_step_timeouts(2_000);
    assert!(
        events.is_empty(),
        "poll_accepted_step_timeouts must not timeout a durably resolved step, got {events:?}"
    );
    let entries = shared
        .read_for_saga_type(&ctx.saga_type, ctx.saga_id)
        .unwrap();
    assert!(
        !entries.iter().any(|e| matches!(
            e.event,
            ParticipantEvent::Quarantined { .. } | ParticipantEvent::StepExecutionFailed { .. }
        )),
        "must not append Quarantined or StepExecutionFailed when forward outcome is already durable"
    );
}

#[test]
fn round4_mark_matching_accepted_step_failed_skips_when_undo_or_reconciliation_durable() {
    use crate::{
        AcceptedStepPolicy, AcceptedStepTimeoutOutcome, JournalEntry, ParticipantEvent,
        SagaChoreographyEvent, SagaContext, SagaId, StepExecutionId,
    };
    use std::sync::Arc;
    use std::time::Duration;

    struct SharedStore(Arc<InMemoryParticipantStore>);
    impl ParticipantStore for SharedStore {
        fn append_for_run(
            &self,
            c: &SagaContext,
            e: ParticipantEvent,
        ) -> Result<u64, crate::JournalError> {
            self.0.append_for_run(c, e)
        }
        fn append_batch_for_run(
            &self,
            c: &SagaContext,
            e: Vec<ParticipantEvent>,
        ) -> Result<Vec<u64>, crate::JournalError> {
            self.0.append_batch_for_run(c, e)
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            c: &SagaContext,
            expected: Option<u64>,
            e: Vec<ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, crate::JournalError> {
            self.0.append_batch_for_run_if_unchanged(c, expected, e)
        }
        fn read_for_saga_type(
            &self,
            t: &str,
            id: SagaId,
        ) -> Result<Vec<JournalEntry>, crate::JournalError> {
            self.0.read_for_saga_type(t, id)
        }
        fn prune_for_saga_type(&self, t: &str, id: SagaId) -> Result<(), crate::JournalError> {
            self.0.prune_for_saga_type(t, id)
        }
        fn check_and_mark_for_run(
            &self,
            c: &SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.0.check_and_mark_for_run(c, k)
        }
        fn is_processed_for_run(
            &self,
            c: &SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.0.is_processed_for_run(c, k)
        }
        fn mark_processed_for_run(
            &self,
            c: &SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.0.mark_processed_for_run(c, k)
        }
        fn remove_processed_for_run(
            &self,
            c: &SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.0.remove_processed_for_run(c, k)
        }
        fn list_sagas(&self) -> Result<Vec<SagaId>, crate::JournalError> {
            self.0.list_sagas()
        }
        fn admit_and_record_intent(
            &self,
            c: &SagaContext,
            k: &str,
            t: &str,
        ) -> Result<crate::StoreAdmission, crate::JournalError> {
            self.0.admit_and_record_intent(c, k, t)
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, crate::JournalError> {
            self.0.unresolved_saga_ids()
        }
        fn compact_terminal_detail(&self, l: usize) -> Result<usize, crate::JournalError> {
            self.0.compact_terminal_detail(l)
        }
        fn prune_resolved_before(&self, c: u64, l: usize) -> Result<usize, crate::JournalError> {
            self.0.prune_resolved_before(c, l)
        }
        fn max_run_start_millis(&self) -> Result<u64, crate::JournalError> {
            self.0.max_run_start_millis()
        }
    }
    struct Actor(SagaParticipantSupport<SharedStore>);
    impl HasSagaParticipantSupport for Actor {
        type Store = SharedStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.0
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.0
        }
    }

    for (idx, extra_event) in [
        ParticipantEvent::CompensationStarted {
            attempt: 1,
            started_at_millis: 1_100,
        },
        ParticipantEvent::CompensationFailed {
            error: "boom".into(),
            is_ambiguous: true,
            failed_at_millis: 1_100,
        },
    ]
    .into_iter()
    .enumerate()
    {
        let shared = Arc::new(InMemoryParticipantStore::new());
        let mut actor = Actor(SagaParticipantSupport::new(SharedStore(Arc::clone(
            &shared,
        ))));
        let ctx = DeterministicContextBuilder::default()
            .with_saga_id(9940 + idx as u64)
            .with_saga_type("alpha_workflow")
            .with_step_name("alpha_step")
            .with_started_at_millis(1_000)
            .build();
        let exec = StepExecutionId::new("exec_r4");
        let policy = AcceptedStepPolicy {
            idle_timeout: Duration::from_millis(500),
            hard_timeout: Duration::from_millis(1_000),
            timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: false,
            },
        };
        super::accept_workflow_step_at(
            &mut actor,
            ctx.clone(),
            "alpha_step".into(),
            exec.clone(),
            policy,
            vec![],
            vec![],
            1_000,
        )
        .unwrap();
        shared.append_for_run(&ctx, extra_event).unwrap();

        let reason: Box<str> = format!(
            "accepted step idle timeout saga_id={} step={} execution_id={}",
            ctx.saga_id.get(),
            ctx.step_name,
            exec
        )
        .into_boxed_str();
        let mut fail_ctx = ctx.clone();
        fail_ctx.event_timestamp_millis = 1_600;
        let event = SagaChoreographyEvent::StepFailed {
            context: fail_ctx,
            error_code: Some("idle".into()),
            error: reason,
            participant_id: "alpha_step".into(),
            requires_compensation: false,
        };
        super::accepted::mark_matching_accepted_step_failed(&mut actor, &event);

        let entries = shared
            .read_for_saga_type(&ctx.saga_type, ctx.saga_id)
            .unwrap();
        assert!(
            !entries
                .iter()
                .any(|e| matches!(e.event, ParticipantEvent::StepExecutionFailed { .. })),
            "mark_matching_accepted_step_failed must skip write when undo/reconciliation is durable (case {idx})"
        );
    }
}

#[test]
fn round4_classify_recovery_does_not_let_terminal_no_action_mask_uncertainty() {
    use crate::{JournalEntry, ParticipantEvent};
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(9945)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let entries = vec![
        JournalEntry {
            sequence: 1,
            recorded_at_millis: 1_000,
            event: ParticipantEvent::ParticipantRunRecorded {
                saga_type: ctx.saga_type.clone(),
                saga_started_at_millis: 1_000,
                recorded_at_millis: 1_000,
            },
        },
        JournalEntry {
            sequence: 2,
            recorded_at_millis: 1_001,
            event: ParticipantEvent::CompensationStarted {
                attempt: 1,
                started_at_millis: 1_001,
            },
        },
        JournalEntry {
            sequence: 3,
            recorded_at_millis: 1_002,
            event: ParticipantEvent::StepExecutionFailed {
                error: "late".into(),
                requires_compensation: false,
                failed_at_millis: 1_002,
            },
        },
    ];
    assert_eq!(
        super::classify_recovery(&entries, 2_000),
        super::RecoveryDecision::QuarantineStale
    );
}

#[test]
fn round4_check_bus_attached_contains_on_invalid_panic() {
    use crate::ParticipantEvent;
    let mut actor = WorkflowTestActor::default();
    let context = DeterministicContextBuilder::default()
        .with_saga_id(9946)
        .with_saga_type("alpha_workflow")
        .build();
    let event = crate::SagaChoreographyEvent::SagaStarted {
        context: context.clone(),
        payload: vec![1],
    };
    super::SagaIngress::sync_participant(&mut actor, event)
        .on_invalid(|_| panic!("boom"))
        .apply();
    let entries = actor
        .saga
        .store
        .read_for_saga_type(&context.saga_type, context.saga_id)
        .unwrap();
    assert!(
        entries
            .iter()
            .any(|e| matches!(e.event, ParticipantEvent::Quarantined { .. })),
        "run must be durably quarantined even when on_invalid panics"
    );
}

#[test]
fn round5_accepted_compensation_reusing_forward_execution_id_completes_and_times_out() {
    use crate::{
        AcceptedCompensationCompletion, AcceptedStepCompletion, AcceptedStepError,
        AcceptedStepPolicy, AcceptedStepTimeoutOutcome, CompensationError, CompensationOutput,
        DependencySpec, ParticipantEvent, SagaChoreographyEvent, SagaContext, SagaParticipant,
        SagaStateExt, StepError, StepExecutionId, StepOutput,
    };
    use std::time::Duration;
    struct ReuseExecIdParticipant {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
    }
    impl HasSagaParticipantSupport for ReuseExecIdParticipant {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for ReuseExecIdParticipant {
        fn participant_id(&self) -> &'static str {
            "reuse_exec_p"
        }
        fn step_name(&self) -> &'static str {
            "alpha_step"
        }
        fn saga_types(&self) -> &'static [&'static str] {
            &["alpha_workflow"]
        }
        fn depends_on(&self) -> DependencySpec {
            DependencySpec::OnSagaStart
        }
        fn execute_step(&mut self, _: &SagaContext, _: &[u8]) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Completed {
                output: vec![1],
                compensation_data: vec![2],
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

    let make_policy = || AcceptedStepPolicy {
        idle_timeout: Duration::from_secs(10),
        hard_timeout: Duration::from_secs(60),
        timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
    };
    let setup = |id: u64| {
        let mut actor = ReuseExecIdParticipant {
            saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        };
        let ctx = DeterministicContextBuilder::default()
            .with_saga_id(id)
            .with_saga_type("alpha_workflow")
            .with_step_name("alpha_step")
            .with_started_at_millis(1_000)
            .build();
        let exec = StepExecutionId::new("order-42");
        actor
            .accept_step(
                ctx.clone(),
                "reuse_exec_p".into(),
                exec.clone(),
                make_policy(),
                vec![1],
                vec![9],
                1_000,
            )
            .unwrap();
        let _ = actor
            .accepted_step("alpha_workflow", ctx.saga_id, exec.clone())
            .complete(AcceptedStepCompletion {
                completed_at_millis: 1_100,
                output: vec![2],
                compensation_data: vec![9],
            })
            .unwrap();
        actor
            .record_event_for_run_strict(
                &ctx,
                ParticipantEvent::CompensationRequestRecorded {
                    context: ctx.clone(),
                    failed_step: "downstream".into(),
                    reason: "boom".into(),
                    failure: crate::SagaFailureDetails::new(
                        "downstream",
                        "downstream",
                        None,
                        "boom",
                        1_200,
                    ),
                    steps_to_compensate: vec!["alpha_step".into()],
                    requested_at_millis: 1_200,
                },
            )
            .unwrap();
        actor
            .record_event_for_run_strict(
                &ctx,
                ParticipantEvent::CompensationStarted {
                    attempt: 1,
                    started_at_millis: 1_201,
                },
            )
            .unwrap();
        let _ = super::accepted::accept_started_workflow_compensation(
            &mut actor,
            ctx.clone(),
            "reuse_exec_p".into(),
            exec.clone(),
            make_policy(),
            vec![1],
            vec![9],
        )
        .unwrap();
        (actor, ctx, exec)
    };

    // (A) complete_participant succeeds & duplicate returns AlreadyResolved.
    let (mut actor_a, ctx_a, exec_a) = setup(9950);
    let ev = actor_a
        .accepted_compensation("alpha_workflow", ctx_a.saga_id, exec_a.clone())
        .complete_participant(AcceptedCompensationCompletion {
            completed_at_millis: 1_300,
        })
        .expect("reused execution_id must NOT be blocked by forward resolved_steps");
    assert!(matches!(
        ev,
        SagaChoreographyEvent::CompensationCompleted { .. }
    ));
    let dup = actor_a
        .accepted_compensation("alpha_workflow", ctx_a.saga_id, exec_a)
        .complete_participant(AcceptedCompensationCompletion {
            completed_at_millis: 1_301,
        });
    assert!(matches!(
        dup,
        Err(AcceptedStepError::AlreadyResolved { .. })
    ));

    // (B) poll_accepted_compensation_timeouts quarantines and clears pending compensation.
    let (mut actor_b, ctx_b, _exec_b) = setup(9951);
    let events = actor_b.poll_accepted_compensation_timeouts(
        actor_b
            .saga
            .accepted_compensation_for_type("alpha_workflow", ctx_b.saga_id)
            .unwrap()
            .hard_deadline_at_millis
            + 1,
    );
    assert_eq!(
        events.len(),
        1,
        "expected [SagaQuarantined], got {events:?}"
    );
    assert!(matches!(
        events[0],
        SagaChoreographyEvent::SagaQuarantined { .. }
    ));
    assert_eq!(actor_b.saga.accepted_workflow_compensation_count(), 0);
    assert!(
        actor_b
            .saga
            .is_terminal_latched_for_type("alpha_workflow", ctx_b.saga_id)
    );
}

#[test]
fn round5_accept_step_validates_saga_context_before_admission() {
    use crate::{
        AcceptedStepError, AcceptedStepPolicy, AcceptedStepTimeoutOutcome, ParticipantTerminalKind,
        SagaStateExt, StepExecutionId,
    };
    use std::time::Duration;
    let mut actor = WorkflowTestActor::default();
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(9952)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    assert!(
        actor
            .admit_participant_event_strict(&r1)
            .unwrap()
            .is_admitted()
    );
    actor
        .retain_terminal_saga_strict(&r1, ParticipantTerminalKind::Completed, "r1 done")
        .unwrap();

    let invalid_r2 = crate::SagaContext::from_parts_unchecked(
        r1.saga_id,
        "alpha_workflow",
        "",
        9952,
        2,
        2,
        0,
        0,
        crate::PeerId::default(),
        2_000,
        2_000,
    );
    let policy = AcceptedStepPolicy {
        idle_timeout: Duration::from_secs(10),
        hard_timeout: Duration::from_secs(60),
        timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
    };
    let err = actor
        .accept_step(
            invalid_r2,
            "p".into(),
            StepExecutionId::new("bad_ctx"),
            policy.clone(),
            vec![1],
            vec![],
            2_000,
        )
        .unwrap_err();
    assert!(matches!(err, AcceptedStepError::Durability { .. }));
    assert!(
        !actor
            .saga
            .has_unpersisted_quarantine_for_type("alpha_workflow", r1.saga_id),
        "invalid context must fail before mutating volatile state or fencing"
    );
    let run = actor.saga.run_state("alpha_workflow", r1.saga_id).unwrap();
    assert_eq!(
        run.terminal_latch,
        Some(crate::ParticipantTerminalKind::Completed)
    );

    let valid_r2 = DeterministicContextBuilder::default()
        .with_saga_id(9952)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(2_000)
        .build();
    assert!(
        actor
            .accept_step(
                valid_r2,
                "p".into(),
                StepExecutionId::new("good_ctx"),
                policy,
                vec![1],
                vec![],
                2_000,
            )
            .is_ok()
    );
}

#[test]
fn round5_classify_recovery_preserves_failed_and_rollback_pending_expired_accepted_step() {
    use crate::{AcceptedStepTimeoutOutcome, JournalEntry, ParticipantEvent, StepExecutionId};
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(9953)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let base = |comp_data: Vec<u8>| {
        vec![
            JournalEntry {
                sequence: 1,
                recorded_at_millis: 1_000,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: ctx.saga_type.clone(),
                    saga_started_at_millis: 1_000,
                    recorded_at_millis: 1_000,
                },
            },
            JournalEntry {
                sequence: 2,
                recorded_at_millis: 1_001,
                event: ParticipantEvent::AcceptedStepRecorded {
                    context: ctx.clone(),
                    participant_id: "p".into(),
                    execution_id: StepExecutionId::new("exec_9953"),
                    idle_timeout_millis: 1_000,
                    hard_timeout_millis: 5_000,
                    timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                    saga_input: vec![1],
                    compensation_data: comp_data,
                    accepted_at_millis: 1_001,
                    deadline_at_millis: 2_001,
                    hard_deadline_at_millis: 6_001,
                },
            },
        ]
    };

    // 1. Expired accepted step with StepExecutionFailed(requires_compensation: true) -> Continue.
    let mut failed_req_comp = base(vec![9]);
    failed_req_comp.push(JournalEntry {
        sequence: 3,
        recorded_at_millis: 1_500,
        event: ParticipantEvent::StepExecutionFailed {
            error: "needs undo".into(),
            requires_compensation: true,
            failed_at_millis: 1_500,
        },
    });
    assert_eq!(
        super::classify_recovery(&failed_req_comp, 10_000),
        super::RecoveryDecision::Continue
    );

    // 2. Expired accepted step with CompensationRequestRecorded + non-empty compensation_data -> Continue.
    let mut comp_req_non_empty = base(vec![9]);
    comp_req_non_empty.push(JournalEntry {
        sequence: 3,
        recorded_at_millis: 1_500,
        event: ParticipantEvent::CompensationRequestRecorded {
            context: ctx.clone(),
            failed_step: "downstream".into(),
            reason: "boom".into(),
            failure: crate::SagaFailureDetails::new(
                "downstream",
                "downstream",
                None,
                "boom",
                1_500,
            ),
            steps_to_compensate: vec!["alpha_step".into()],
            requested_at_millis: 1_500,
        },
    });
    assert_eq!(
        super::classify_recovery(&comp_req_non_empty, 10_000),
        super::RecoveryDecision::Continue
    );

    // 3. Expired accepted step with CompensationRequestRecorded + empty compensation_data -> QuarantineStale.
    let mut comp_req_empty = base(vec![]);
    comp_req_empty.push(JournalEntry {
        sequence: 3,
        recorded_at_millis: 1_500,
        event: ParticipantEvent::CompensationRequestRecorded {
            context: ctx.clone(),
            failed_step: "downstream".into(),
            reason: "boom".into(),
            failure: crate::SagaFailureDetails::new(
                "downstream",
                "downstream",
                None,
                "boom",
                1_500,
            ),
            steps_to_compensate: vec!["alpha_step".into()],
            requested_at_millis: 1_500,
        },
    });
    assert_eq!(
        super::classify_recovery(&comp_req_empty, 10_000),
        super::RecoveryDecision::QuarantineStale
    );

    // 4. Unresolved expired accepted step -> QuarantineStale.
    let unresolved = base(vec![9]);
    assert_eq!(
        super::classify_recovery(&unresolved, 10_000),
        super::RecoveryDecision::QuarantineStale
    );
}

#[test]
fn round7_accept_step_retries_unpersisted_quarantine_fence() {
    use crate::{
        AcceptedStepError, AcceptedStepPolicy, AcceptedStepTimeoutOutcome, ParticipantTerminalKind,
        StepExecutionId,
    };
    use std::time::Duration;
    let policy = AcceptedStepPolicy {
        idle_timeout: Duration::from_secs(10),
        hard_timeout: Duration::from_secs(60),
        timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
    };

    // Subcase A: R1 Completed + speculative fence -> heal -> accept_step(R2) succeeds & clears fence.
    let mut actor_a = WorkflowTestActor::default();
    let r1_a = DeterministicContextBuilder::default()
        .with_saga_id(9971)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let r2_a = DeterministicContextBuilder::default()
        .with_saga_id(9971)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(2_000)
        .build();
    assert!(
        actor_a
            .admit_participant_event_strict(&r1_a)
            .unwrap()
            .is_admitted()
    );
    actor_a
        .retain_terminal_saga_strict(&r1_a, ParticipantTerminalKind::Completed, "r1 done")
        .unwrap();
    actor_a
        .saga
        .ensure_run_state("alpha_workflow", r1_a.saga_id)
        .record_unpersisted_fence(r1_a.clone(), "spec r1".into(), 1_005, false);
    assert!(
        actor_a
            .accept_step(
                r2_a,
                "p".into(),
                StepExecutionId::new("exec_9971"),
                policy.clone(),
                vec![1],
                vec![],
                2_000,
            )
            .is_ok(),
        "speculative fence on Completed R1 must clear and allow accept_step(R2)"
    );
    assert!(
        !actor_a
            .saga
            .has_unpersisted_quarantine_for_type("alpha_workflow", r1_a.saga_id),
        "speculative fence must be cleared after accept_step retry"
    );

    // Subcase B: R1 Failed + unpersisted fence -> heal -> accept_step(R2) returns Durability(QuarantinedReuse)
    // AND persists R1 as Quarantined.
    let mut actor_b = WorkflowTestActor::default();
    let r1_b = DeterministicContextBuilder::default()
        .with_saga_id(9972)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let r2_b = DeterministicContextBuilder::default()
        .with_saga_id(9972)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(2_000)
        .build();
    assert!(
        actor_b
            .admit_participant_event_strict(&r1_b)
            .unwrap()
            .is_admitted()
    );
    actor_b
        .retain_terminal_saga_strict(&r1_b, ParticipantTerminalKind::Failed, "r1 failed")
        .unwrap();
    actor_b
        .saga
        .ensure_run_state("alpha_workflow", r1_b.saga_id)
        .record_unpersisted_fence(r1_b.clone(), "r1 fence".into(), 1_005, false);
    let err = actor_b
        .accept_step(
            r2_b,
            "p".into(),
            StepExecutionId::new("exec_9972"),
            policy,
            vec![1],
            vec![],
            2_000,
        )
        .unwrap_err();
    match err {
        AcceptedStepError::Durability { error, .. } => {
            assert!(
                error.contains("QuarantinedReuse"),
                "expected QuarantinedReuse in durability error, got: {error}"
            );
        }
        other => panic!("expected AcceptedStepError::Durability, got: {other:?}"),
    }
    let entries_b = actor_b
        .saga
        .store
        .read_for_saga_type("alpha_workflow", r1_b.saga_id)
        .unwrap();
    assert_eq!(
        crate::state_ext::analyze_entries(&entries_b, Some(&r1_b))
            .terminal_of(&r1_b)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Quarantined),
        "accept_step retry must durably persist R1 as Quarantined"
    );
}

#[test]
fn round9_persist_active_panic_quarantine_escalates_completed_run_with_effect_reconciliation() {
    use crate::{ParticipantEvent, ParticipantTerminalKind, SagaChoreographyEvent};
    let mut actor = WorkflowTestActor::default();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(9981)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    actor
        .saga
        .store
        .append_batch_for_run(
            &ctx,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: ctx.saga_type.clone(),
                    saga_started_at_millis: 1_000,
                    recorded_at_millis: 1_000,
                },
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: ctx.saga_type.clone(),
                    saga_started_at_millis: 1_000,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 1_005,
                },
                ParticipantEvent::ParticipantEffectReconciliationEvidence {
                    context: ctx.clone(),
                    output: vec![1],
                    compensation_data: vec![2],
                    effect: Some("charge".into()),
                    receipt: Some("rcpt-1".into()),
                    reason: "late effect outcome mismatch".into(),
                    recorded_at_millis: 1_010,
                },
            ],
        )
        .unwrap();

    let bus = crate::SagaChoreographyBus::new();
    let captured = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let cap_cb = std::sync::Arc::clone(&captured);
    let _sub = bus
        .subscribe_checked_fn("alpha_workflow", move |ev| {
            cap_cb.lock().unwrap().push(ev.clone());
            true
        })
        .unwrap();
    actor.saga.attach_bus(bus).unwrap();

    let payload: &(dyn std::any::Any + Send) = &"boom";
    super::publish_active_saga_panic_quarantine(
        &mut actor.saga,
        &ctx,
        crate::ActiveSagaExecutionPhase::StepExecution,
        payload,
        "alpha_step",
        "alpha_step".into(),
    );

    let entries = actor
        .saga
        .store
        .read_for_saga_type("alpha_workflow", ctx.saga_id)
        .unwrap();
    assert!(
        entries
            .iter()
            .any(|e| matches!(e.event, ParticipantEvent::Quarantined { .. })),
        "expected durable ParticipantEvent::Quarantined on Completed run with effect reconciliation evidence, got {entries:?}"
    );
    assert!(
        entries.iter().any(|e| matches!(
            e.event,
            ParticipantEvent::ParticipantTerminalRecorded {
                outcome: ParticipantTerminalKind::Quarantined,
                ..
            }
        )),
        "expected durable ParticipantTerminalRecorded(Quarantined), got {entries:?}"
    );
    let published = captured.lock().unwrap();
    assert!(
        published
            .iter()
            .any(|ev| matches!(ev, SagaChoreographyEvent::SagaQuarantined { .. })),
        "expected SagaQuarantined to be published, got {published:?}"
    );
}

#[test]
fn round9_recovery_completed_and_failed_runs_with_reconciliation_emit_and_hydrate_quarantined() {
    use crate::{ParticipantEvent, ParticipantTerminalKind, SagaChoreographyEvent};
    for (idx, outcome) in [
        ParticipantTerminalKind::Completed,
        ParticipantTerminalKind::Failed,
    ]
    .into_iter()
    .enumerate()
    {
        let mut support = SagaParticipantSupport::new(InMemoryParticipantStore::new());
        let ctx = DeterministicContextBuilder::default()
            .with_saga_id(9985 + idx as u64)
            .with_saga_type("alpha_workflow")
            .with_step_name("alpha_step")
            .with_started_at_millis(1_000)
            .build();
        support
            .store
            .append_batch_for_run(
                &ctx,
                vec![
                    ParticipantEvent::ParticipantRunRecorded {
                        saga_type: ctx.saga_type.clone(),
                        saga_started_at_millis: 1_000,
                        recorded_at_millis: 1_000,
                    },
                    ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: ctx.saga_type.clone(),
                        saga_started_at_millis: 1_000,
                        outcome,
                        reason: "terminal".into(),
                        recorded_at_millis: 1_005,
                    },
                    ParticipantEvent::ParticipantReconciliationEvidence {
                        context: ctx.clone(),
                        output: vec![1],
                        compensation_data: vec![2],
                        reason: "post-terminal reconciliation evidence".into(),
                        recorded_at_millis: 1_010,
                    },
                ],
            )
            .unwrap();

        let events = super::recover_participant_startup_for_saga_type(
            &mut support,
            "alpha_step",
            "alpha_workflow",
        )
        .unwrap();
        assert!(
            events
                .iter()
                .any(|ev| matches!(ev, SagaChoreographyEvent::SagaQuarantined { .. })),
            "outcome={outcome:?}: recovery must emit SagaQuarantined when reconciliation evidence exists, got {events:?}"
        );
        let run = support
            .run_state("alpha_workflow", ctx.saga_id)
            .expect("recovered run must be hydrated");
        assert_eq!(
            run.terminal_latch,
            Some(crate::ParticipantTerminalKind::Quarantined),
            "outcome={outcome:?}: hydrated volatile run must be quarantined"
        );
    }
}

#[derive(Default)]
struct Round10FaultStore {
    inner: InMemoryParticipantStore,
    fail_accepted_append: std::sync::atomic::AtomicBool,
    fail_read_once: std::sync::atomic::AtomicBool,
    override_unresolved: std::sync::Mutex<Option<Vec<crate::SagaId>>>,
}

impl ParticipantStore for Round10FaultStore {
    fn append_for_run(
        &self,
        context: &crate::SagaContext,
        event: crate::ParticipantEvent,
    ) -> Result<u64, crate::JournalError> {
        if self
            .fail_accepted_append
            .load(std::sync::atomic::Ordering::Relaxed)
            && matches!(event, crate::ParticipantEvent::AcceptedStepRecorded { .. })
        {
            return Err(crate::JournalError::Storage(
                "simulated accepted metadata append failure".into(),
            ));
        }
        self.inner.append_for_run(context, event)
    }
    fn append_batch_for_run(
        &self,
        context: &crate::SagaContext,
        events: Vec<crate::ParticipantEvent>,
    ) -> Result<Vec<u64>, crate::JournalError> {
        self.inner.append_batch_for_run(context, events)
    }
    fn read_for_saga_type(
        &self,
        saga_type: &str,
        saga_id: crate::SagaId,
    ) -> Result<Vec<crate::JournalEntry>, crate::JournalError> {
        if self
            .fail_read_once
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            return Err(crate::JournalError::Storage(
                "simulated transient read failure".into(),
            ));
        }
        self.inner.read_for_saga_type(saga_type, saga_id)
    }
    fn prune_for_saga_type(
        &self,
        saga_type: &str,
        saga_id: crate::SagaId,
    ) -> Result<(), crate::JournalError> {
        self.inner.prune_for_saga_type(saga_type, saga_id)
    }
    fn check_and_mark_for_run(
        &self,
        context: &crate::SagaContext,
        key: &str,
    ) -> Result<bool, crate::JournalError> {
        self.inner.check_and_mark_for_run(context, key)
    }
    fn remove_processed_for_run(
        &self,
        context: &crate::SagaContext,
        key: &str,
    ) -> Result<(), crate::JournalError> {
        self.inner.remove_processed_for_run(context, key)
    }
    fn list_sagas(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
        self.inner.list_sagas()
    }
    fn admit_and_record_intent(
        &self,
        c: &crate::SagaContext,
        key: &str,
        trigger: &str,
    ) -> Result<crate::StoreAdmission, crate::JournalError> {
        self.inner.admit_and_record_intent(c, key, trigger)
    }
    fn unresolved_saga_ids(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
        if let Some(ids) = self.override_unresolved.lock().unwrap().clone() {
            return Ok(ids);
        }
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
    fn is_processed_for_run(
        &self,
        context: &crate::SagaContext,
        key: &str,
    ) -> Result<bool, crate::JournalError> {
        self.inner.is_processed_for_run(context, key)
    }
    fn append_batch_for_run_if_unchanged(
        &self,
        context: &crate::SagaContext,
        expected_last_seq: Option<u64>,
        events: Vec<crate::ParticipantEvent>,
    ) -> Result<Option<Vec<u64>>, crate::JournalError> {
        self.inner
            .append_batch_for_run_if_unchanged(context, expected_last_seq, events)
    }
}

struct Round10Actor {
    saga: SagaParticipantSupport<Round10FaultStore>,
    active: Option<ActiveSagaExecution>,
}

impl Default for Round10Actor {
    fn default() -> Self {
        Self {
            saga: SagaParticipantSupport::new(Round10FaultStore::default()),
            active: None,
        }
    }
}

impl HasSagaParticipantSupport for Round10Actor {
    type Store = Round10FaultStore;

    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }

    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl HasActiveSagaExecution for Round10Actor {
    fn active_saga_execution_slot(&mut self) -> &mut Option<ActiveSagaExecution> {
        &mut self.active
    }
}

fn round10_seed_completed_run(store: &Round10FaultStore, ctx: &crate::SagaContext) {
    use crate::{ParticipantEvent, ParticipantTerminalKind};
    store
        .inner
        .append_batch_for_run(
            ctx,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: ctx.saga_type.clone(),
                    saga_started_at_millis: ctx.saga_started_at_millis,
                    recorded_at_millis: ctx.saga_started_at_millis,
                },
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: ctx.saga_type.clone(),
                    saga_started_at_millis: ctx.saga_started_at_millis,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: ctx.saga_started_at_millis + 5,
                },
            ],
        )
        .unwrap();
}

fn round10_accepted_policy() -> crate::AcceptedStepPolicy {
    crate::AcceptedStepPolicy::try_new(
        std::time::Duration::from_secs(1),
        std::time::Duration::from_secs(10),
        crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
    )
    .unwrap()
}

#[test]
fn round10_accepted_metadata_failure_read_error_does_not_overwrite_completed_run() {
    use crate::{ParticipantEvent, ParticipantTerminalKind};
    let mut actor = Round10Actor::default();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(10_001)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    round10_seed_completed_run(&actor.saga.store, &ctx);
    actor
        .saga
        .store
        .fail_accepted_append
        .store(true, std::sync::atomic::Ordering::Relaxed);
    actor
        .saga
        .store
        .fail_read_once
        .store(true, std::sync::atomic::Ordering::Relaxed);

    let err = super::accept_started_workflow_step(
        &mut actor,
        ctx.clone(),
        "alpha_step".into(),
        crate::StepExecutionId::new("exec-10001"),
        round10_accepted_policy(),
        vec![1],
        Vec::new(),
    );
    assert!(err.is_err(), "expected metadata append failure");

    let entries = actor
        .saga
        .store
        .read_for_saga_type("alpha_workflow", ctx.saga_id)
        .unwrap();
    assert!(
        !entries
            .iter()
            .any(|e| matches!(e.event, ParticipantEvent::Quarantined { .. })),
        "read failure during accepted metadata quarantine must not overwrite Completed run with Quarantined, got {entries:?}"
    );
    assert!(
        !entries.iter().any(|e| matches!(
            e.event,
            ParticipantEvent::ParticipantTerminalRecorded {
                outcome: ParticipantTerminalKind::Quarantined,
                ..
            }
        )),
        "read failure during accepted metadata quarantine must not append Quarantined terminal tombstone, got {entries:?}"
    );
    let analysis = crate::state_ext::analyze_entries(&entries, Some(&ctx));
    assert_eq!(
        analysis.tombstone_of(&ctx).map(|(k, _)| k),
        Some(ParticipantTerminalKind::Completed),
        "durable journal must remain Completed"
    );
}

#[test]
fn round10_accepted_metadata_failure_healthy_completed_empty_comp_data_does_not_latch_volatile_quarantine()
 {
    use crate::{ParticipantEvent, ParticipantTerminalKind};
    let mut actor = Round10Actor::default();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(10_002)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    round10_seed_completed_run(&actor.saga.store, &ctx);
    actor
        .saga
        .ensure_run_state(&ctx.saga_type, ctx.saga_id)
        .run_started_at_millis = Some(ctx.saga_started_at_millis);
    actor
        .saga
        .store
        .fail_accepted_append
        .store(true, std::sync::atomic::Ordering::Relaxed);

    let err = super::accept_started_workflow_step(
        &mut actor,
        ctx.clone(),
        "alpha_step".into(),
        crate::StepExecutionId::new("exec-10002"),
        round10_accepted_policy(),
        vec![1],
        Vec::new(),
    );
    assert!(err.is_err(), "expected metadata append failure");

    let entries = actor
        .saga
        .store
        .read_for_saga_type("alpha_workflow", ctx.saga_id)
        .unwrap();
    assert!(
        !entries
            .iter()
            .any(|e| matches!(e.event, ParticipantEvent::Quarantined { .. })),
        "healthy Completed run with empty compensation_data must stay Completed durably, got {entries:?}"
    );
    let analysis = crate::state_ext::analyze_entries(&entries, Some(&ctx));
    assert_eq!(
        analysis.tombstone_of(&ctx).map(|(k, _)| k),
        Some(ParticipantTerminalKind::Completed),
    );

    let run = actor
        .saga
        .run_state("alpha_workflow", ctx.saga_id)
        .expect("run state should be converged to Completed");
    assert_eq!(
        run.terminal_latch,
        Some(ParticipantTerminalKind::Completed),
        "healthy Completed run with empty compensation_data should converge volatile state to Completed"
    );
}

#[test]
fn round10_accepted_metadata_failure_healthy_completed_non_empty_comp_data_persists_full_quarantine()
 {
    use crate::{ParticipantEvent, ParticipantTerminalKind};
    let mut actor = Round10Actor::default();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(10_003)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    round10_seed_completed_run(&actor.saga.store, &ctx);
    actor
        .saga
        .store
        .fail_accepted_append
        .store(true, std::sync::atomic::Ordering::Relaxed);

    let err = super::accept_started_workflow_step(
        &mut actor,
        ctx.clone(),
        "alpha_step".into(),
        crate::StepExecutionId::new("exec-10003"),
        round10_accepted_policy(),
        vec![1],
        vec![42, 43],
    );
    assert!(err.is_err(), "expected metadata append failure");

    let entries = actor
        .saga
        .store
        .read_for_saga_type("alpha_workflow", ctx.saga_id)
        .unwrap();
    assert!(
        entries.iter().any(|e| matches!(
            e.event,
            ParticipantEvent::ParticipantReconciliationEvidence { .. }
        )),
        "expected durable ParticipantReconciliationEvidence, got {entries:?}"
    );
    assert!(
        entries
            .iter()
            .any(|e| matches!(e.event, ParticipantEvent::Quarantined { .. })),
        "expected durable ParticipantEvent::Quarantined, got {entries:?}"
    );
    assert!(
        entries.iter().any(|e| matches!(
            e.event,
            ParticipantEvent::ParticipantTerminalRecorded {
                outcome: ParticipantTerminalKind::Quarantined,
                ..
            }
        )),
        "expected durable ParticipantTerminalRecorded(Quarantined), got {entries:?}"
    );
    let run = actor
        .saga
        .run_state("alpha_workflow", ctx.saga_id)
        .expect("run state must exist");
    assert!(run.is_quarantined(), "volatile state must be quarantined");
}

#[test]
fn round10_hydrate_recovered_run_reconciled_completed_does_not_evict_unrelated_terminal_latch() {
    use crate::{ParticipantEvent, ParticipantTerminalKind};
    let mut support =
        SagaParticipantSupport::new(Round10FaultStore::default()).with_latch_retention(1);
    let ctx1 = DeterministicContextBuilder::default()
        .with_saga_id(10_011)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let ctx2 = DeterministicContextBuilder::default()
        .with_saga_id(10_012)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(2_000)
        .build();
    round10_seed_completed_run(&support.store, &ctx1);
    round10_seed_completed_run(&support.store, &ctx2);
    support
        .store
        .inner
        .append_for_run(
            &ctx2,
            ParticipantEvent::ParticipantReconciliationEvidence {
                context: ctx2.clone(),
                output: vec![1],
                compensation_data: vec![2],
                reason: "post-terminal reconciliation evidence".into(),
                recorded_at_millis: 2_010,
            },
        )
        .unwrap();
    *support.store.override_unresolved.lock().unwrap() = Some(vec![ctx1.saga_id, ctx2.saga_id]);

    let events = super::recover_participant_startup_for_saga_type(
        &mut support,
        "alpha_step",
        "alpha_workflow",
    )
    .unwrap();
    assert!(
        events
            .iter()
            .any(|ev| matches!(ev, crate::SagaChoreographyEvent::SagaQuarantined { .. })),
        "expected SagaQuarantined for reconciled run, got {events:?}"
    );

    let run1 = support
        .run_state("alpha_workflow", ctx1.saga_id)
        .expect("unrelated Completed terminal latch for Saga 1 must NOT be evicted by Saga 2");
    assert_eq!(
        run1.terminal_latch,
        Some(ParticipantTerminalKind::Completed)
    );

    let run2 = support
        .run_state("alpha_workflow", ctx2.saga_id)
        .expect("reconciled Saga 2 must be hydrated");
    assert_eq!(
        run2.terminal_latch,
        Some(ParticipantTerminalKind::Quarantined)
    );
    let entries2 = support
        .store
        .read_for_saga_type("alpha_workflow", ctx2.saga_id)
        .unwrap();
    let analysis2 = crate::state_ext::analyze_entries(&entries2, Some(&ctx2));
    assert_eq!(
        analysis2.tombstone_of(&ctx2).map(|(k, _)| k),
        Some(ParticipantTerminalKind::Completed),
    );
}

#[test]
fn round11_retain_failed_accepted_result_write_outage_records_authoritative_fence() {
    use crate::{ParticipantEvent, ParticipantTerminalKind};
    use std::sync::atomic::{AtomicBool, Ordering};

    struct WriteOutageStore {
        inner: InMemoryParticipantStore,
        fail_writes: AtomicBool,
    }
    impl ParticipantStore for WriteOutageStore {
        fn append_for_run(
            &self,
            c: &crate::SagaContext,
            e: ParticipantEvent,
        ) -> Result<u64, crate::JournalError> {
            if self.fail_writes.load(Ordering::Relaxed) {
                return Err(crate::JournalError::Storage("write outage".into()));
            }
            self.inner.append_for_run(c, e)
        }
        fn append_batch_for_run(
            &self,
            c: &crate::SagaContext,
            e: Vec<ParticipantEvent>,
        ) -> Result<Vec<u64>, crate::JournalError> {
            if self.fail_writes.load(Ordering::Relaxed) {
                return Err(crate::JournalError::Storage("write outage".into()));
            }
            self.inner.append_batch_for_run(c, e)
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            c: &crate::SagaContext,
            expected: Option<u64>,
            e: Vec<ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, crate::JournalError> {
            if self.fail_writes.load(Ordering::Relaxed) {
                return Err(crate::JournalError::Storage("write outage".into()));
            }
            self.inner.append_batch_for_run_if_unchanged(c, expected, e)
        }
        fn read_for_saga_type(
            &self,
            t: &str,
            id: crate::SagaId,
        ) -> Result<Vec<crate::JournalEntry>, crate::JournalError> {
            self.inner.read_for_saga_type(t, id)
        }
        fn prune_for_saga_type(
            &self,
            t: &str,
            id: crate::SagaId,
        ) -> Result<(), crate::JournalError> {
            self.inner.prune_for_saga_type(t, id)
        }
        fn check_and_mark_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.check_and_mark_for_run(c, k)
        }
        fn is_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.is_processed_for_run(c, k)
        }
        fn remove_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.inner.remove_processed_for_run(c, k)
        }
        fn list_sagas(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
            self.inner.list_sagas()
        }
        fn admit_and_record_intent(
            &self,
            c: &crate::SagaContext,
            k: &str,
            t: &str,
        ) -> Result<crate::StoreAdmission, crate::JournalError> {
            self.inner.admit_and_record_intent(c, k, t)
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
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
    }
    struct OutageActor {
        saga: SagaParticipantSupport<WriteOutageStore>,
        active: Option<ActiveSagaExecution>,
    }
    impl HasSagaParticipantSupport for OutageActor {
        type Store = WriteOutageStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl HasActiveSagaExecution for OutageActor {
        fn active_saga_execution_slot(&mut self) -> &mut Option<ActiveSagaExecution> {
            &mut self.active
        }
    }

    let mut actor = OutageActor {
        saga: SagaParticipantSupport::new(WriteOutageStore {
            inner: InMemoryParticipantStore::new(),
            fail_writes: AtomicBool::new(false),
        }),
        active: None,
    };
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(11_011)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let exec = crate::StepExecutionId::new("exec-11011");
    super::accept_workflow_step_at(
        &mut actor,
        ctx.clone(),
        "alpha_step".into(),
        exec.clone(),
        round10_accepted_policy(),
        vec![1],
        vec![2],
        1_001,
    )
    .unwrap();

    // Simulate write-only outage during completion.
    actor.saga.store.fail_writes.store(true, Ordering::Relaxed);
    let err = super::AcceptedStepHandle::new(&mut actor, "alpha_workflow", ctx.saga_id, exec)
        .complete(crate::AcceptedStepCompletion {
            output: vec![9],
            compensation_data: vec![10],
            completed_at_millis: 1_005,
        });
    assert!(err.is_err(), "expected forward outcome write failure");

    let run = actor
        .saga
        .run_state("alpha_workflow", ctx.saga_id)
        .expect("run state must exist");
    assert!(run.is_quarantined(), "volatile state must be quarantined");
    assert!(
        run.earliest_unpersisted_fence()
            .is_some_and(
                |f| f.context.saga_started_at_millis == ctx.saga_started_at_millis
                    && f.escalate_completed
            ),
        "retain_failed_accepted_result write outage must record authoritative (escalate_completed=true) fence"
    );

    // Concurrent Completed tombstone arrives before write recovery.
    actor
        .saga
        .store
        .inner
        .append_for_run(
            &ctx,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: ctx.saga_type.clone(),
                saga_started_at_millis: ctx.saga_started_at_millis,
                outcome: ParticipantTerminalKind::Completed,
                reason: "concurrent".into(),
                recorded_at_millis: 1_006,
            },
        )
        .unwrap();

    // Writes recover; retry must persist Quarantined instead of clearing the fence.
    actor.saga.store.fail_writes.store(false, Ordering::Relaxed);
    actor
        .saga
        .retry_unpersisted_quarantine_fence(&ctx.saga_type, ctx.saga_id)
        .unwrap();
    let entries = actor
        .saga
        .store
        .read_for_saga_type("alpha_workflow", ctx.saga_id)
        .unwrap();
    let analysis = crate::state_ext::analyze_entries(&entries, Some(&ctx));
    assert_eq!(
        analysis.tombstone_of(&ctx).map(|(k, _)| k),
        Some(ParticipantTerminalKind::Quarantined),
        "authoritative fence must escalate concurrent Completed tombstone to Quarantined on retry"
    );
}

#[test]
fn round11_recovery_ignores_implicit_quarantined_after_closed_completed_run() {
    use crate::{ParticipantEvent, ParticipantTerminalKind};
    let mut support = SagaParticipantSupport::new(Round10FaultStore::default());
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(11_012)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(100)
        .build();
    support
        .store
        .inner
        .append_batch_for_run(
            &ctx,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: ctx.saga_type.clone(),
                    saga_started_at_millis: 100,
                    recorded_at_millis: 100,
                },
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: ctx.saga_type.clone(),
                    saga_started_at_millis: 100,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 101,
                },
                ParticipantEvent::Quarantined {
                    reason: "implicit post-close".into(),
                    quarantined_at_millis: 105,
                },
            ],
        )
        .unwrap();

    let entries = support
        .store
        .read_for_saga_type("alpha_workflow", ctx.saga_id)
        .unwrap();
    let analysis = crate::state_ext::analyze_entries(&entries, Some(&ctx));
    assert_eq!(
        analysis.terminal_of(&ctx).map(|(k, _)| k),
        Some(ParticipantTerminalKind::Completed),
    );
    assert_eq!(
        super::classify_recovery(&entries, 200),
        super::RecoveryDecision::TerminalNoAction,
        "classify_recovery must ignore implicit Quarantined after closed Completed run"
    );

    *support.store.override_unresolved.lock().unwrap() = Some(vec![ctx.saga_id]);
    let events = super::recover_participant_startup_for_saga_type(
        &mut support,
        "alpha_step",
        "alpha_workflow",
    )
    .unwrap();
    assert!(
        events.is_empty(),
        "recovery must emit zero events for closed Completed run with trailing implicit Quarantined, got {events:?}"
    );
    let run = support
        .run_state("alpha_workflow", ctx.saga_id)
        .expect("run 100 must be hydrated");
    assert_eq!(
        run.terminal_latch,
        Some(ParticipantTerminalKind::Completed),
        "run 100 must hydrate as Completed and not quarantined"
    );
}

#[test]
fn round12_p1_3_retain_late_accepted_completion_write_outage_records_authoritative_fence() {
    use crate::{ParticipantEvent, ParticipantTerminalKind};
    use std::sync::atomic::{AtomicBool, Ordering};

    struct WriteOutageStore {
        inner: InMemoryParticipantStore,
        fail_writes: AtomicBool,
    }
    impl ParticipantStore for WriteOutageStore {
        fn append_for_run(
            &self,
            c: &crate::SagaContext,
            e: ParticipantEvent,
        ) -> Result<u64, crate::JournalError> {
            if self.fail_writes.load(Ordering::Relaxed) {
                return Err(crate::JournalError::Storage("write outage".into()));
            }
            self.inner.append_for_run(c, e)
        }
        fn append_batch_for_run(
            &self,
            c: &crate::SagaContext,
            e: Vec<ParticipantEvent>,
        ) -> Result<Vec<u64>, crate::JournalError> {
            if self.fail_writes.load(Ordering::Relaxed) {
                return Err(crate::JournalError::Storage("write outage".into()));
            }
            self.inner.append_batch_for_run(c, e)
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            c: &crate::SagaContext,
            expected: Option<u64>,
            e: Vec<ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, crate::JournalError> {
            if self.fail_writes.load(Ordering::Relaxed) {
                return Err(crate::JournalError::Storage("write outage".into()));
            }
            self.inner.append_batch_for_run_if_unchanged(c, expected, e)
        }
        fn read_for_saga_type(
            &self,
            t: &str,
            id: crate::SagaId,
        ) -> Result<Vec<crate::JournalEntry>, crate::JournalError> {
            self.inner.read_for_saga_type(t, id)
        }
        fn prune_for_saga_type(
            &self,
            t: &str,
            id: crate::SagaId,
        ) -> Result<(), crate::JournalError> {
            self.inner.prune_for_saga_type(t, id)
        }
        fn check_and_mark_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.check_and_mark_for_run(c, k)
        }
        fn is_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.is_processed_for_run(c, k)
        }
        fn remove_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.inner.remove_processed_for_run(c, k)
        }
        fn list_sagas(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
            self.inner.list_sagas()
        }
        fn admit_and_record_intent(
            &self,
            c: &crate::SagaContext,
            k: &str,
            t: &str,
        ) -> Result<crate::StoreAdmission, crate::JournalError> {
            self.inner.admit_and_record_intent(c, k, t)
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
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
    }
    struct Actor(SagaParticipantSupport<WriteOutageStore>);
    impl HasSagaParticipantSupport for Actor {
        type Store = WriteOutageStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.0
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.0
        }
    }

    let mut actor = Actor(SagaParticipantSupport::new(WriteOutageStore {
        inner: InMemoryParticipantStore::new(),
        fail_writes: AtomicBool::new(false),
    }));
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(12_013)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let exec = crate::StepExecutionId::new("late_12013");
    actor
        .record_event_for_run_strict(
            &ctx,
            ParticipantEvent::AcceptedStepRecorded {
                context: ctx.clone(),
                participant_id: "alpha_step".into(),
                execution_id: exec.clone(),
                idle_timeout_millis: 1000,
                hard_timeout_millis: 10000,
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                saga_input: vec![],
                compensation_data: vec![],
                accepted_at_millis: 1_000,
                deadline_at_millis: 2_000,
                hard_deadline_at_millis: 11_000,
            },
        )
        .unwrap();

    // Simulate write outage so retain_late_accepted_completion fails to persist batch.
    actor.0.store.fail_writes.store(true, Ordering::Relaxed);
    let err = actor
        .accepted_step(&ctx.saga_type, ctx.saga_id, exec)
        .complete(crate::AcceptedStepCompletion {
            completed_at_millis: 1_500,
            output: vec![1],
            compensation_data: vec![2],
        })
        .unwrap_err();
    assert!(matches!(err, crate::AcceptedStepError::Durability { .. }));

    let run = actor
        .0
        .run_state(&ctx.saga_type, ctx.saga_id)
        .expect("run state must exist");
    assert!(run.is_quarantined(), "volatile state must be quarantined");
    assert!(
        run.earliest_unpersisted_fence()
            .is_some_and(
                |f| f.context.saga_started_at_millis == ctx.saga_started_at_millis
                    && f.escalate_completed
            ),
        "retain_late_accepted_completion write outage must record escalate_completed=true fence"
    );

    // Concurrent Completed tombstone arrives before write recovery.
    actor
        .0
        .store
        .inner
        .append_for_run(
            &ctx,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: ctx.saga_type.clone(),
                saga_started_at_millis: ctx.saga_started_at_millis,
                outcome: ParticipantTerminalKind::Completed,
                reason: "concurrent".into(),
                recorded_at_millis: 1_501,
            },
        )
        .unwrap();
    actor.0.store.fail_writes.store(false, Ordering::Relaxed);
    actor
        .0
        .retry_unpersisted_quarantine_fence(&ctx.saga_type, ctx.saga_id)
        .unwrap();
    let entries = actor
        .0
        .store
        .read_for_saga_type(&ctx.saga_type, ctx.saga_id)
        .unwrap();
    let analysis = crate::state_ext::analyze_entries(&entries, Some(&ctx));
    assert_eq!(
        analysis.tombstone_of(&ctx).map(|(k, _)| k),
        Some(ParticipantTerminalKind::Quarantined),
        "authoritative fence must escalate concurrent Completed tombstone to Quarantined on retry"
    );
}

#[test]
fn round12_p2_1_current_run_non_boundary_events_do_not_reset_win_closed_or_take_over_active_segment()
 {
    use crate::{ParticipantEvent, ParticipantTerminalKind};
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(12_021)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(100)
        .build();
    let r2 = DeterministicContextBuilder::default()
        .with_saga_id(12_021)
        .with_saga_type("alpha_workflow")
        .with_step_name("alpha_step")
        .with_started_at_millis(200)
        .build();

    // Scenario 1: [ParticipantRunRecorded(R1), ParticipantTerminalRecorded(R1, Completed),
    //              ParticipantDependencyCompletedRecorded(R1), Quarantined] -> TerminalNoAction.
    let s1_entries = vec![
        crate::JournalEntry {
            sequence: 1,
            recorded_at_millis: 100,
            event: ParticipantEvent::ParticipantRunRecorded {
                saga_type: r1.saga_type.clone(),
                saga_started_at_millis: 100,
                recorded_at_millis: 100,
            },
        },
        crate::JournalEntry {
            sequence: 2,
            recorded_at_millis: 101,
            event: ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: r1.saga_type.clone(),
                saga_started_at_millis: 100,
                outcome: ParticipantTerminalKind::Completed,
                reason: "done".into(),
                recorded_at_millis: 101,
            },
        },
        crate::JournalEntry {
            sequence: 3,
            recorded_at_millis: 102,
            event: ParticipantEvent::ParticipantDependencyCompletedRecorded {
                context: r1.clone(),
                recorded_at_millis: 102,
            },
        },
        crate::JournalEntry {
            sequence: 4,
            recorded_at_millis: 103,
            event: ParticipantEvent::Quarantined {
                reason: "implicit post-close".into(),
                quarantined_at_millis: 103,
            },
        },
    ];
    let s1_analysis = crate::state_ext::analyze_entries(&s1_entries, Some(&r1));
    assert_eq!(
        s1_analysis.terminal_of(&r1).map(|(k, _)| k),
        Some(ParticipantTerminalKind::Completed),
    );
    assert_eq!(
        super::classify_recovery(&s1_entries, 200),
        super::RecoveryDecision::TerminalNoAction,
        "non-boundary ParticipantDependencyCompletedRecorded must not reset win_closed"
    );

    // Scenario 2: [ParticipantRunRecorded(R1=100), ParticipantTerminalRecorded(R1=100, Completed),
    //              ParticipantRunRecorded(R2=200), ParticipantDependencyCompletedRecorded(R1=100),
    //              Quarantined] -> ReplayPanicQuarantine for R2.
    let s2_entries = vec![
        crate::JournalEntry {
            sequence: 1,
            recorded_at_millis: 100,
            event: ParticipantEvent::ParticipantRunRecorded {
                saga_type: r1.saga_type.clone(),
                saga_started_at_millis: 100,
                recorded_at_millis: 100,
            },
        },
        crate::JournalEntry {
            sequence: 2,
            recorded_at_millis: 101,
            event: ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: r1.saga_type.clone(),
                saga_started_at_millis: 100,
                outcome: ParticipantTerminalKind::Completed,
                reason: "done".into(),
                recorded_at_millis: 101,
            },
        },
        crate::JournalEntry {
            sequence: 3,
            recorded_at_millis: 200,
            event: ParticipantEvent::ParticipantRunRecorded {
                saga_type: r2.saga_type.clone(),
                saga_started_at_millis: 200,
                recorded_at_millis: 200,
            },
        },
        crate::JournalEntry {
            sequence: 4,
            recorded_at_millis: 201,
            event: ParticipantEvent::ParticipantDependencyCompletedRecorded {
                context: r1.clone(),
                recorded_at_millis: 201,
            },
        },
        crate::JournalEntry {
            sequence: 5,
            recorded_at_millis: 202,
            event: ParticipantEvent::Quarantined {
                reason: "r2 implicit panic quarantine".into(),
                quarantined_at_millis: 202,
            },
        },
    ];
    let cur = super::recovery::current_run(&s2_entries);
    assert_eq!(cur.identity, Some(("alpha_workflow", 200)));
    assert!(
        cur.entries
            .iter()
            .any(|e| matches!(e.event, ParticipantEvent::Quarantined { .. })),
        "R1 non-boundary event must not take over R2 active_segment and drop R2's implicit Quarantined"
    );
    assert_eq!(
        super::classify_recovery(&s2_entries, 300),
        super::RecoveryDecision::ReplayPanicQuarantine,
        "R2 implicit Quarantined must classify as ReplayPanicQuarantine"
    );
}

#[test]
fn round13_p1_retain_late_accepted_completion_retry_escalates_concurrent_completed_with_authoritative_fence()
 {
    use crate::{ParticipantEvent, ParticipantTerminalKind};
    use std::sync::atomic::{AtomicBool, Ordering};

    struct WriteOutageStore {
        inner: InMemoryParticipantStore,
        fail_writes: AtomicBool,
    }
    impl ParticipantStore for WriteOutageStore {
        fn append_for_run(
            &self,
            c: &crate::SagaContext,
            e: ParticipantEvent,
        ) -> Result<u64, crate::JournalError> {
            if self.fail_writes.load(Ordering::Relaxed) {
                return Err(crate::JournalError::Storage("write outage".into()));
            }
            self.inner.append_for_run(c, e)
        }
        fn append_batch_for_run(
            &self,
            c: &crate::SagaContext,
            e: Vec<ParticipantEvent>,
        ) -> Result<Vec<u64>, crate::JournalError> {
            if self.fail_writes.load(Ordering::Relaxed) {
                return Err(crate::JournalError::Storage("write outage".into()));
            }
            self.inner.append_batch_for_run(c, e)
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            c: &crate::SagaContext,
            expected: Option<u64>,
            e: Vec<ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, crate::JournalError> {
            if self.fail_writes.load(Ordering::Relaxed) {
                return Err(crate::JournalError::Storage("write outage".into()));
            }
            self.inner.append_batch_for_run_if_unchanged(c, expected, e)
        }
        fn read_for_saga_type(
            &self,
            t: &str,
            id: crate::SagaId,
        ) -> Result<Vec<crate::JournalEntry>, crate::JournalError> {
            self.inner.read_for_saga_type(t, id)
        }
        fn prune_for_saga_type(
            &self,
            t: &str,
            id: crate::SagaId,
        ) -> Result<(), crate::JournalError> {
            self.inner.prune_for_saga_type(t, id)
        }
        fn check_and_mark_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.check_and_mark_for_run(c, k)
        }
        fn is_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.is_processed_for_run(c, k)
        }
        fn remove_processed_for_run(
            &self,
            c: &crate::SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.inner.remove_processed_for_run(c, k)
        }
        fn list_sagas(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
            self.inner.list_sagas()
        }
        fn admit_and_record_intent(
            &self,
            c: &crate::SagaContext,
            k: &str,
            t: &str,
        ) -> Result<crate::StoreAdmission, crate::JournalError> {
            self.inner.admit_and_record_intent(c, k, t)
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<crate::SagaId>, crate::JournalError> {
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
    }
    struct Actor(SagaParticipantSupport<WriteOutageStore>);
    impl HasSagaParticipantSupport for Actor {
        type Store = WriteOutageStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.0
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.0
        }
    }

    let make_actor = || {
        Actor(SagaParticipantSupport::new(WriteOutageStore {
            inner: InMemoryParticipantStore::new(),
            fail_writes: AtomicBool::new(false),
        }))
    };

    let record_accepted =
        |actor: &mut Actor, ctx: &crate::SagaContext, exec: &crate::StepExecutionId| {
            actor
                .record_event_for_run_strict(
                    ctx,
                    ParticipantEvent::AcceptedStepRecorded {
                        context: ctx.clone(),
                        participant_id: "alpha_step".into(),
                        execution_id: exec.clone(),
                        idle_timeout_millis: 1_000,
                        hard_timeout_millis: 10_000,
                        timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                        saga_input: vec![],
                        compensation_data: vec![],
                        accepted_at_millis: 1_000,
                        deadline_at_millis: 2_000,
                        hard_deadline_at_millis: 11_000,
                    },
                )
                .unwrap();
        };

    let completion = crate::AcceptedStepCompletion {
        completed_at_millis: 1_500,
        output: vec![10, 20, 30],
        compensation_data: vec![40, 50],
    };

    // Case 1: Authoritative fence (escalate_completed = true) latched on write outage,
    // concurrent Completed tombstone lands, then caller retries accepted_step.complete().
    let mut actor = make_actor();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(13_001)
        .with_saga_type("wf")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let exec = crate::StepExecutionId::new("late_1");
    record_accepted(&mut actor, &ctx, &exec);

    // No volatile accepted_step; first call hits write outage and latches authoritative fence.
    actor.0.store.fail_writes.store(true, Ordering::Relaxed);
    let err = actor
        .accepted_step(&ctx.saga_type, ctx.saga_id, exec.clone())
        .complete(completion.clone())
        .unwrap_err();
    assert!(matches!(err, crate::AcceptedStepError::Durability { .. }));
    {
        let run = actor
            .0
            .run_state(&ctx.saga_type, ctx.saga_id)
            .expect("run state must exist after write outage");
        assert!(
            run.earliest_unpersisted_fence().is_some_and(|f| {
                f.context.saga_started_at_millis == ctx.saga_started_at_millis
                    && f.escalate_completed
            }),
            "expected authoritative unpersisted fence after write outage"
        );
    }

    // Concurrent Completed tombstone lands and writes recover.
    actor
        .0
        .store
        .inner
        .append_for_run(
            &ctx,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: ctx.saga_type.clone(),
                saga_started_at_millis: ctx.saga_started_at_millis,
                outcome: ParticipantTerminalKind::Completed,
                reason: "concurrent completed".into(),
                recorded_at_millis: 1_501,
            },
        )
        .unwrap();
    actor.0.store.fail_writes.store(false, Ordering::Relaxed);

    // Retry complete(): must escalate to Quarantined and persist reconciliation evidence.
    let event = actor
        .accepted_step(&ctx.saga_type, ctx.saga_id, exec)
        .complete(completion.clone())
        .expect(
            "retry with authoritative fence must quarantine rather than return AlreadyTerminal",
        );
    assert!(
        matches!(event, crate::SagaChoreographyEvent::SagaQuarantined { .. }),
        "expected SagaQuarantined event, got {event:?}"
    );

    let entries = actor
        .0
        .store
        .read_for_saga_type(&ctx.saga_type, ctx.saga_id)
        .unwrap();
    assert!(
        entries.iter().any(|entry| matches!(
            &entry.event,
            ParticipantEvent::ParticipantReconciliationEvidence {
                output,
                compensation_data,
                ..
            } if output == &completion.output && compensation_data == &completion.compensation_data
        )),
        "journal must retain ParticipantReconciliationEvidence with output and compensation_data"
    );
    assert!(
        entries
            .iter()
            .any(|entry| matches!(&entry.event, ParticipantEvent::Quarantined { .. })),
        "journal must contain ParticipantEvent::Quarantined"
    );
    let analysis = crate::state_ext::analyze_entries(&entries, Some(&ctx));
    assert_eq!(
        analysis.tombstone_of(&ctx).map(|(k, _)| k),
        Some(ParticipantTerminalKind::Quarantined),
        "journal tombstone must be escalated to Quarantined"
    );
    let run = actor
        .0
        .run_state(&ctx.saga_type, ctx.saga_id)
        .expect("run state must still exist");
    assert!(
        !run.has_unpersisted_fence(),
        "authoritative unpersisted fence must be cleared after durable quarantine"
    );

    // Case 2 (negative guard): cleanly Completed run with NO fence still returns AlreadyTerminal.
    let mut clean_actor = make_actor();
    let clean_ctx = DeterministicContextBuilder::default()
        .with_saga_id(13_002)
        .with_saga_type("wf")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let clean_exec = crate::StepExecutionId::new("late_1");
    record_accepted(&mut clean_actor, &clean_ctx, &clean_exec);
    clean_actor
        .0
        .store
        .inner
        .append_for_run(
            &clean_ctx,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: clean_ctx.saga_type.clone(),
                saga_started_at_millis: clean_ctx.saga_started_at_millis,
                outcome: ParticipantTerminalKind::Completed,
                reason: "clean completed".into(),
                recorded_at_millis: 1_501,
            },
        )
        .unwrap();
    clean_actor
        .0
        .ensure_run_state(&clean_ctx.saga_type, clean_ctx.saga_id)
        .terminal_latch = Some(ParticipantTerminalKind::Completed);
    let err = clean_actor
        .accepted_step(&clean_ctx.saga_type, clean_ctx.saga_id, clean_exec)
        .complete(completion.clone())
        .unwrap_err();
    assert!(
        matches!(err, crate::AcceptedStepError::AlreadyTerminal { .. }),
        "cleanly Completed run without fence must return AlreadyTerminal, got {err:?}"
    );
    let clean_entries = clean_actor
        .0
        .store
        .read_for_saga_type(&clean_ctx.saga_type, clean_ctx.saga_id)
        .unwrap();
    let clean_analysis = crate::state_ext::analyze_entries(&clean_entries, Some(&clean_ctx));
    assert_eq!(
        clean_analysis.tombstone_of(&clean_ctx).map(|(k, _)| k),
        Some(ParticipantTerminalKind::Completed),
        "clean Completed tombstone must not be overwritten"
    );
    assert!(
        !clean_entries.iter().any(|entry| matches!(
            entry.event,
            ParticipantEvent::ParticipantReconciliationEvidence { .. }
                | ParticipantEvent::Quarantined { .. }
        )),
        "clean Completed run must not gain evidence or quarantine events"
    );

    // Case 3 (negative guard): Completed run with only a speculative (escalate_completed=false)
    // fence still returns AlreadyTerminal without overwriting Completed.
    let mut spec_actor = make_actor();
    let spec_ctx = DeterministicContextBuilder::default()
        .with_saga_id(13_003)
        .with_saga_type("wf")
        .with_step_name("alpha_step")
        .with_started_at_millis(1_000)
        .build();
    let spec_exec = crate::StepExecutionId::new("late_1");
    record_accepted(&mut spec_actor, &spec_ctx, &spec_exec);
    spec_actor
        .0
        .store
        .inner
        .append_for_run(
            &spec_ctx,
            ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: spec_ctx.saga_type.clone(),
                saga_started_at_millis: spec_ctx.saga_started_at_millis,
                outcome: ParticipantTerminalKind::Completed,
                reason: "clean completed".into(),
                recorded_at_millis: 1_501,
            },
        )
        .unwrap();
    let spec_run = spec_actor
        .0
        .ensure_run_state(&spec_ctx.saga_type, spec_ctx.saga_id);
    spec_run.terminal_latch = Some(ParticipantTerminalKind::Completed);
    spec_run.record_unpersisted_fence(spec_ctx.clone(), "speculative".into(), 1_500, false);
    let err = spec_actor
        .accepted_step(&spec_ctx.saga_type, spec_ctx.saga_id, spec_exec)
        .complete(completion)
        .unwrap_err();
    assert!(
        matches!(err, crate::AcceptedStepError::AlreadyTerminal { .. }),
        "Completed run with only speculative fence must return AlreadyTerminal, got {err:?}"
    );
    let spec_entries = spec_actor
        .0
        .store
        .read_for_saga_type(&spec_ctx.saga_type, spec_ctx.saga_id)
        .unwrap();
    let spec_analysis = crate::state_ext::analyze_entries(&spec_entries, Some(&spec_ctx));
    assert_eq!(
        spec_analysis.tombstone_of(&spec_ctx).map(|(k, _)| k),
        Some(ParticipantTerminalKind::Completed),
        "Completed tombstone must not be overwritten by speculative fence"
    );
    assert!(
        !spec_entries.iter().any(|entry| matches!(
            entry.event,
            ParticipantEvent::ParticipantReconciliationEvidence { .. }
                | ParticipantEvent::Quarantined { .. }
        )),
        "speculative-fence Completed run must not gain evidence or quarantine events"
    );
}
