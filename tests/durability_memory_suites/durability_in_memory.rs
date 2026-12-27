//! U6 participant recovery over durable journals (in-memory stores): current-run
//! segregation, fence hydration, quarantine preservation, singleton compensation
//! requests and accepted-step ingress/recovery parity.

// Each test crate uses only a subset of the shared fixture re-exports.
#[allow(unused_imports)]
use crate::support;
use std::cell::RefCell;
use std::time::Duration;

use icanact_saga_choreography::durability::{
    PANIC_QUARANTINE_PUBLISH_KEY, SagaIngress, recover_participant_startup_for_saga_type,
};
use icanact_saga_choreography::storage::{
    JournalEntry, JournalError, ParticipantEvent, ParticipantForwardOutcome,
    ParticipantTerminalKind, StoreAdmission,
};
use icanact_saga_choreography::{
    AcceptedStepPolicy, AcceptedStepTimeoutOutcome, CompensationError, CompensationOutput,
    HasSagaParticipantSupport, HasSagaWorkflowParticipants, InMemoryParticipantStore,
    ParticipantStore, PeerId, SagaChoreographyEvent, SagaContext, SagaFailureDetails, SagaId,
    SagaParticipantSupport, SagaStateExt, SagaWorkflowParticipant, StepError, StepExecutionId,
    StepOutput,
};
use support::FaultStore;

type Journal = FaultStore<InMemoryParticipantStore>;

struct Actor {
    saga: SagaParticipantSupport<Journal>,
    comp_calls: usize,
    pay_calls: usize,
}

impl Actor {
    fn new(journal: &Journal) -> Self {
        Self {
            saga: SagaParticipantSupport::new(journal.clone()),
            comp_calls: 0,
            pay_calls: 0,
        }
    }
}

impl HasSagaParticipantSupport for Actor {
    type Store = Journal;
    fn saga_support(&self) -> &SagaParticipantSupport<Journal> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Journal> {
        &mut self.saga
    }
}

struct PayWorkflow;
struct AcceptingWorkflow;
static PAY: PayWorkflow = PayWorkflow;
static ACCEPTING: AcceptingWorkflow = AcceptingWorkflow;
static WORKFLOWS: [&'static dyn SagaWorkflowParticipant<Actor>; 2] = [&PAY, &ACCEPTING];

impl HasSagaWorkflowParticipants for Actor {
    fn saga_workflows() -> &'static [&'static dyn SagaWorkflowParticipant<Self>] {
        &WORKFLOWS
    }
}

struct OldJournal(std::sync::Mutex<Vec<JournalEntry>>);
impl ParticipantStore for OldJournal {
    fn is_processed_for_run(
        &self,
        _context: &SagaContext,
        _key: &str,
    ) -> Result<bool, JournalError> {
        Ok(false)
    }

    fn check_and_mark_for_run(
        &self,
        _context: &SagaContext,
        _key: &str,
    ) -> Result<bool, JournalError> {
        unreachable!("read-only recovery fixture")
    }

    fn remove_processed_for_run(
        &self,
        _context: &SagaContext,
        _key: &str,
    ) -> Result<(), JournalError> {
        unreachable!("read-only recovery fixture")
    }

    fn append_batch_for_run(
        &self,
        _context: &SagaContext,
        events: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, JournalError> {
        let mut entries = self.0.lock().unwrap();
        let mut seqs = Vec::with_capacity(events.len());
        for event in events {
            let seq = entries.len() as u64 + 1;
            entries.push(JournalEntry {
                sequence: seq,
                recorded_at_millis: 30,
                event,
            });
            seqs.push(seq);
        }
        Ok(seqs)
    }

    fn append_batch_for_run_if_unchanged(
        &self,
        _context: &SagaContext,
        expected_last_seq: Option<u64>,
        events: Vec<ParticipantEvent>,
    ) -> Result<Option<Vec<u64>>, JournalError> {
        let mut entries = self.0.lock().unwrap();
        if entries.last().map(|entry| entry.sequence) != expected_last_seq {
            return Ok(None);
        }
        let mut seqs = Vec::with_capacity(events.len());
        for event in events {
            let seq = entries.len() as u64 + 1;
            entries.push(JournalEntry {
                sequence: seq,
                recorded_at_millis: 30,
                event,
            });
            seqs.push(seq);
        }
        Ok(Some(seqs))
    }

    fn admit_and_record_intent(
        &self,
        _context: &SagaContext,
        _key: &str,
        _trigger: &str,
    ) -> Result<StoreAdmission, JournalError> {
        unreachable!("read-only recovery fixture")
    }

    fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
        self.list_sagas()
    }

    fn compact_terminal_detail(&self, _limit: usize) -> Result<usize, JournalError> {
        unreachable!("read-only recovery fixture")
    }

    fn prune_resolved_before(&self, _cutoff: u64, _limit: usize) -> Result<usize, JournalError> {
        unreachable!("read-only recovery fixture")
    }

    fn append_for_run(
        &self,
        _context: &SagaContext,
        event: ParticipantEvent,
    ) -> Result<u64, JournalError> {
        let mut entries = self.0.lock().unwrap();
        let seq = entries.len() as u64 + 1;
        entries.push(JournalEntry {
            sequence: seq,
            recorded_at_millis: 30,
            event,
        });
        Ok(seq)
    }
    fn read_for_saga_type(
        &self,
        _saga_type: &str,
        _saga_id: SagaId,
    ) -> Result<Vec<JournalEntry>, JournalError> {
        Ok(self.0.lock().unwrap().clone())
    }
    fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
        Ok(vec![SagaId::new(909)])
    }
    fn prune_for_saga_type(&self, _saga_type: &str, _saga_id: SagaId) -> Result<(), JournalError> {
        unreachable!("no recovery pruning")
    }
}

#[test]
fn stale_generic_execution_or_undo_recovers_as_quarantine_with_original_identity() {
    for event in [
        ParticipantEvent::StepExecutionStarted {
            attempt: 1,
            started_at_millis: 20,
        },
        ParticipantEvent::CompensationStarted {
            attempt: 1,
            started_at_millis: 20,
        },
    ] {
        let journal = OldJournal(std::sync::Mutex::new(vec![
            JournalEntry {
                sequence: 1,
                recorded_at_millis: 10,
                event: ParticipantEvent::ParticipantRunRecorded {
                    saga_type: "wf_pay".into(),
                    saga_started_at_millis: 10,
                    recorded_at_millis: 10,
                },
            },
            JournalEntry {
                sequence: 2,
                recorded_at_millis: 20,
                event,
            },
        ]));
        let mut support = SagaParticipantSupport::new(journal);
        let events =
            recover_participant_startup_for_saga_type(&mut support, "pay", "wf_pay").unwrap();
        assert!(
            matches!(events.as_slice(), [SagaChoreographyEvent::SagaQuarantined { context, .. }]
            if context.saga_started_at_millis() == 10),
            "stale intent is uncertain, not an ordinary failure: {events:?}"
        );
    }
}

#[test]
fn stale_accepted_timeout_cannot_resolve_a_new_run_with_the_same_execution_id() {
    let journal = Journal::new(InMemoryParticipantStore::new());

    let c = ctx("wf_accept", "reserve", 300);
    append(&journal, &c, run_recorded("wf_accept", 300));
    let mut actor = Actor::new(&journal);
    let now = actor.now_millis();
    actor
        .accept_step(
            c.clone(),
            "reserve".into(),
            StepExecutionId::new("ext-77"),
            policy(),
            vec![],
            b"release".to_vec(),
            now,
        )
        .unwrap();
    deliver(
        &mut actor,
        SagaChoreographyEvent::step_failed_for_participant(
            ctx("wf_accept", "reserve", 100),
            "reserve".into(),
            Some("idle".into()),
            "accepted step reserve idle timeout".into(),
            false,
        ),
    );
    assert!(
        actor
            .saga
            .has_accepted_workflow_step_for_type("wf_accept", c.saga_id()),
        "stale timeout must not remove the later run's accepted owner"
    );
}

fn comp(actor: &mut Actor) -> Result<CompensationOutput, CompensationError> {
    actor.comp_calls += 1;
    Ok(CompensationOutput::Completed)
}

impl SagaWorkflowParticipant<Actor> for PayWorkflow {
    fn step_name(&self) -> &'static str {
        "pay"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["wf_pay"]
    }
    fn execute_step(
        &self,
        actor: &mut Actor,
        _context: &SagaContext,
        _input: &[u8],
    ) -> Result<StepOutput, StepError> {
        actor.pay_calls += 1;
        Ok(StepOutput::Completed {
            output: b"paid".to_vec(),
            compensation_data: b"refund".to_vec(),
        })
    }
    fn compensate_step(
        &self,
        actor: &mut Actor,
        _context: &SagaContext,
        _data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        comp(actor)
    }
}

fn policy() -> AcceptedStepPolicy {
    AcceptedStepPolicy::try_new(
        Duration::from_secs(3600),
        Duration::from_secs(7200),
        AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: true,
        },
    )
    .expect("valid policy")
}

impl SagaWorkflowParticipant<Actor> for AcceptingWorkflow {
    fn step_name(&self) -> &'static str {
        "reserve"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["wf_accept"]
    }
    fn execute_step(
        &self,
        _actor: &mut Actor,
        _context: &SagaContext,
        _input: &[u8],
    ) -> Result<StepOutput, StepError> {
        Ok(StepOutput::Accepted {
            execution_id: StepExecutionId::new("ext-77"),
            policy: policy(),
            compensation_data: b"release".to_vec(),
        })
    }
    fn compensate_step(
        &self,
        actor: &mut Actor,
        _context: &SagaContext,
        _data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        comp(actor)
    }
}

fn ctx(saga_type: &str, step: &str, started_at: u64) -> SagaContext {
    SagaContext::try_from_parts(
        SagaId::new(52),
        saga_type,
        step,
        52,
        52,
        52,
        1,
        0,
        PeerId::default(),
        started_at,
        started_at,
    )
    .unwrap()
}

fn deliver(actor: &mut Actor, event: SagaChoreographyEvent) -> Vec<SagaChoreographyEvent> {
    let out = RefCell::new(Vec::new());
    SagaIngress::sync_workflow(actor, event)
        .detached()
        .on_invalid(|event| panic!("valid transition rejected: {event:?}"))
        .on_emitted(|_actor, event| out.borrow_mut().push(event.clone()))
        .apply();
    out.into_inner()
}

fn append(journal: &Journal, context: &SagaContext, event: ParticipantEvent) {
    journal.append_for_run(context, event).expect("append");
}

fn run_recorded(saga_type: &str, started: u64) -> ParticipantEvent {
    ParticipantEvent::ParticipantRunRecorded {
        saga_type: saga_type.into(),
        saga_started_at_millis: started,
        recorded_at_millis: started,
    }
}

fn terminal(saga_type: &str, started: u64, outcome: ParticipantTerminalKind) -> ParticipantEvent {
    ParticipantEvent::ParticipantTerminalRecorded {
        saga_type: saga_type.into(),
        saga_started_at_millis: started,
        outcome,
        reason: "test".into(),
        recorded_at_millis: started + 1,
    }
}

fn far_future() -> u64 {
    SagaContext::now_millis() + 3_600_000
}

fn accepted_step(context: &SagaContext, expired: bool) -> ParticipantEvent {
    let deadline = if expired { 1 } else { far_future() };
    ParticipantEvent::AcceptedStepRecorded {
        context: context.clone(),
        participant_id: "reserve".into(),
        execution_id: StepExecutionId::new("ext-old"),
        idle_timeout_millis: 1000,
        hard_timeout_millis: 2000,
        timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: true,
        },
        saga_input: b"in".to_vec(),
        compensation_data: b"release".to_vec(),
        accepted_at_millis: 1,
        deadline_at_millis: deadline,
        hard_deadline_at_millis: deadline,
    }
}

fn started_event() -> ParticipantEvent {
    ParticipantEvent::StepExecutionStarted {
        attempt: 1,
        started_at_millis: 1,
    }
}

#[test]
fn recovery_does_not_fold_a_resolved_old_run_into_the_current_run() {
    let journal = FaultStore::new(InMemoryParticipantStore::new());

    let old = ctx("wf_accept", "reserve", 100);
    append(&journal, &old, run_recorded("wf_accept", 100));
    append(&journal, &old, started_event());
    append(&journal, &old, accepted_step(&old, false));
    append(
        &journal,
        &old,
        terminal("wf_accept", 100, ParticipantTerminalKind::Completed),
    );
    let new_run = ctx("wf_accept", "reserve", 200);
    append(&journal, &new_run, run_recorded("wf_accept", 200));
    append(&journal, &new_run, started_event());

    // The new run holds an open forward intent with unknown outcome, which is unsafe
    // at any age and must be quarantined visibly. The resolved old run's accepted step
    // must neither be replayed nor attributed to the new run.
    let mut support = SagaParticipantSupport::new(journal.clone());
    let events =
        recover_participant_startup_for_saga_type(&mut support, "reserve", "wf_accept").unwrap();
    assert!(
        matches!(events.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { context, .. }]
                if context.saga_started_at_millis() == 200),
        "old run replayed into new run, or the new run's open intent was not quarantined: {events:?}"
    );
    assert_eq!(
        support.accepted_workflow_step_count(),
        0,
        "old accepted metadata hydrated into the current run"
    );
    assert_eq!(support.saga_state_count(), 0);
}

#[test]
fn recovery_skips_resolved_run_but_durable_fence_survives() {
    let journal = FaultStore::new(InMemoryParticipantStore::new());
    let run = ctx("wf_pay", "pay", 100);
    append(&journal, &run, run_recorded("wf_pay", 100));
    append(&journal, &run, started_event());
    append(
        &journal,
        &run,
        terminal("wf_pay", 100, ParticipantTerminalKind::Completed),
    );

    let mut support = SagaParticipantSupport::new(journal);
    recover_participant_startup_for_saga_type(&mut support, "pay", "wf_pay").unwrap();
    // Startup scans only unresolved runs, so resolved fences stay in storage,
    // not in an eagerly warmed (bounded) cache.
    assert_eq!(support.terminal_latched_count(), 0);
    assert_eq!(support.run_started_at_count(), 0);
    let actor = Actor {
        saga: support,
        comp_calls: 0,
        pay_calls: 0,
    };
    assert!(
        !actor
            .admit_participant_event_strict(&ctx("wf_pay", "pay", 100))
            .unwrap()
            .is_admitted()
    );
}

#[test]
fn restart_never_auto_resolves_quarantined_accepted_work() {
    let journal = FaultStore::new(InMemoryParticipantStore::new());

    let run = ctx("wf_accept", "reserve", 100);
    let id = run.saga_id();
    append(&journal, &run, run_recorded("wf_accept", 100));
    append(&journal, &run, started_event());
    // Expired accepted step that would otherwise be failed and compensated.
    append(&journal, &run, accepted_step(&run, true));
    append(
        &journal,
        &run,
        terminal("wf_accept", 100, ParticipantTerminalKind::Quarantined),
    );
    let before = journal.read_for_saga_type("wf_accept", id).unwrap().len();

    let mut support = SagaParticipantSupport::new(journal.clone());
    let events =
        recover_participant_startup_for_saga_type(&mut support, "reserve", "wf_accept").unwrap();
    // Unconfirmed quarantine may only replay SagaQuarantined (never auto-resolve the expired step).
    assert!(
        matches!(
            events.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { context, .. }]
                if context.saga_id() == id && context.saga_started_at_millis() == 100
        ),
        "quarantined work auto-resolved: {events:?}"
    );
    assert_eq!(support.accepted_workflow_step_count(), 0);
    assert_eq!(
        journal.read_for_saga_type("wf_accept", id).unwrap().len(),
        before,
        "evidence mutated"
    );

    journal
        .mark_processed_for_run(&run, PANIC_QUARANTINE_PUBLISH_KEY)
        .unwrap();
    let mut reopened = SagaParticipantSupport::new(journal.clone());
    let after_marker =
        recover_participant_startup_for_saga_type(&mut reopened, "reserve", "wf_accept").unwrap();
    assert!(
        matches!(
            after_marker.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { context, .. }]
                if context.saga_id() == id && context.saga_started_at_millis() == 100
        ),
        "pre-bind recovery must surface a quarantine behind an old marker: {after_marker:?}"
    );
    assert_eq!(reopened.accepted_workflow_step_count(), 0);
    assert_eq!(
        journal.read_for_saga_type("wf_accept", id).unwrap().len(),
        before,
        "evidence mutated"
    );
}

#[test]
fn singleton_unstarted_compensation_request_is_replayed_and_executes_once() {
    let journal = FaultStore::new(InMemoryParticipantStore::new());

    let run = ctx("wf_pay", "pay", 100);
    let request_ctx = ctx("wf_pay", "coordinator", 100);
    append(&journal, &run, run_recorded("wf_pay", 100));
    append(&journal, &run, started_event());
    append(
        &journal,
        &run,
        ParticipantEvent::ParticipantForwardOutcomeRecorded {
            outcome: ParticipantForwardOutcome {
                context: run.clone(),
                output: b"paid".to_vec(),
                saga_input: b"in".to_vec(),
                compensation_data: b"refund".to_vec(),
                effect: None,
                receipt: None,
                recorded_at_millis: 2,
            },
        },
    );
    append(
        &journal,
        &request_ctx,
        ParticipantEvent::CompensationRequestRecorded {
            context: request_ctx.clone(),
            failed_step: "ship".into(),
            reason: "ship failed".into(),
            failure: SagaFailureDetails::new("ship", "ship", None, "ship failed", 3),
            steps_to_compensate: vec!["pay".into()],
            requested_at_millis: 3,
        },
    );
    // The request was already dedupe-marked before the crash.
    let probe = Actor::new(&journal);
    let key = format!(
        "{}:{}:compensation_requested:{}:ship",
        request_ctx.trace_id(),
        request_ctx.saga_started_at_millis(),
        request_ctx.step_name()
    );
    probe
        .saga
        .store()
        .check_and_mark_for_run(&request_ctx, &key)
        .unwrap();

    let mut restarted = Actor::new(&journal);
    let events =
        recover_participant_startup_for_saga_type(&mut restarted.saga, "pay", "wf_pay").unwrap();
    let [
        request @ SagaChoreographyEvent::CompensationRequested {
            steps_to_compensate,
            ..
        },
    ] = events.as_slice()
    else {
        panic!("expected exactly one singleton compensation request: {events:?}");
    };
    assert_eq!(steps_to_compensate.len(), 1);

    let emitted = deliver(&mut restarted, request.clone());
    assert_eq!(restarted.comp_calls, 1);
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::CompensationCompleted { .. })),
        "{emitted:?}"
    );
    // Redelivery after completion does not compensate again.
    deliver(&mut restarted, request.clone());
    assert_eq!(restarted.comp_calls, 1);
}

#[test]
fn accepted_step_recovery_matches_what_ingress_emitted() {
    let journal = FaultStore::new(InMemoryParticipantStore::new());

    let run = ctx("wf_accept", "reserve", 100);
    let mut actor = Actor::new(&journal);
    let emitted = deliver(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: run.clone(),
            payload: b"in".to_vec(),
        },
    );
    let Some(SagaChoreographyEvent::StepAccepted {
        execution_id,
        deadline_at_millis,
        hard_deadline_at_millis,
        compensation_available,
        ..
    }) = emitted
        .iter()
        .find(|e| matches!(e, SagaChoreographyEvent::StepAccepted { .. }))
    else {
        panic!("ingress must emit StepAccepted: {emitted:?}");
    };

    let mut recovery_support = SagaParticipantSupport::new(journal.clone());
    let recovered =
        recover_participant_startup_for_saga_type(&mut recovery_support, "reserve", "wf_accept")
            .unwrap();
    let [
        SagaChoreographyEvent::StepAccepted {
            execution_id: r_exec,
            deadline_at_millis: r_deadline,
            hard_deadline_at_millis: r_hard,
            compensation_available: r_comp,
            ..
        },
    ] = recovered.as_slice()
    else {
        panic!("expected one recovered StepAccepted: {recovered:?}");
    };
    assert_eq!(r_exec, execution_id);
    assert_eq!(r_deadline, deadline_at_millis);
    assert_eq!(r_hard, hard_deadline_at_millis);
    assert_eq!(r_comp, compensation_available);
}
