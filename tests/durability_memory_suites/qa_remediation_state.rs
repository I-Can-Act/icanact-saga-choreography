//! U1 shared participant protocol: durable run admission, terminal retention,
//! run-scoped dedupe, archive compatibility and effect-dispatch defaults.

// Each test crate uses only a subset of the shared fixture re-exports.
#[allow(unused_imports)]
use crate::support;
use std::future::Future;
use std::task::{Context, Poll, Waker};

use icanact_saga_choreography::SagaBoxFuture;
use icanact_saga_choreography::state::ParticipantAdmission;
use icanact_saga_choreography::storage::{
    JournalEntry, JournalError, ParticipantEvent, ParticipantTerminalKind, StoreAdmission,
};
use icanact_saga_choreography::{
    AsyncSagaParticipant, CompensationError, CompensationOutput, EffectDispatchError,
    EffectDispatchRequest, HasSagaParticipantSupport, InMemoryParticipantStore, ParticipantStore,
    PeerId, SagaContext, SagaId, SagaParticipant, SagaParticipantSupport, SagaStateExt,
    SagaWorkflowParticipant, StepError, StepOutput,
};
use support::{FaultStore, FaultTrigger, JournalOp};

type Journal = FaultStore<InMemoryParticipantStore>;

struct Actor {
    saga: SagaParticipantSupport<Journal>,
}

impl Actor {
    fn new(journal: &Journal) -> Self {
        Self {
            saga: SagaParticipantSupport::new(journal.clone()),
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

fn stores() -> Journal {
    FaultStore::new(InMemoryParticipantStore::new())
}

fn ctx(saga_type: &str, started_at: u64) -> SagaContext {
    SagaContext::try_from_parts(
        SagaId::new(9),
        saga_type,
        "step",
        9,
        9,
        9,
        0,
        0,
        PeerId::default(),
        started_at,
        started_at,
    )
    .unwrap()
}

#[test]
fn terminal_run_stays_fenced_after_reconstruction_and_cache_eviction() {
    let journal = stores();
    let run = ctx("order", 100);
    let mut actor = Actor::new(&journal);
    assert!(
        actor
            .admit_participant_event_strict(&run)
            .unwrap()
            .is_admitted()
    );
    actor
        .retain_terminal_saga_strict(&run, ParticipantTerminalKind::Completed, "done")
        .unwrap();

    // Simulated restart: fresh in-memory caches over the same durable stores.
    let restarted = Actor::new(&journal);
    assert_eq!(
        restarted.admit_participant_event_strict(&run).unwrap(),
        ParticipantAdmission::TerminalReplay {
            outcome: ParticipantTerminalKind::Completed
        }
    );

    // Bounded in-memory latch evicted: durable authority still rejects.
    actor.saga_support_mut().clear_volatile_state();
    assert!(matches!(
        actor.admit_participant_event_strict(&run).unwrap(),
        ParticipantAdmission::TerminalReplay { .. }
    ));

    // Evidence is retained, not pruned.
    let entries = journal
        .read_for_saga_type(run.saga_type(), run.saga_id())
        .unwrap();
    assert!(entries.iter().any(|e| matches!(
        e.event,
        ParticipantEvent::ParticipantTerminalRecorded {
            saga_started_at_millis: 100,
            ..
        }
    )));
}

#[test]
fn later_ordinary_run_is_admitted_and_older_events_become_stale() {
    let journal = stores();
    let old = ctx("order", 100);
    let new = ctx("order", 200);
    let mut actor = Actor::new(&journal);
    assert!(
        actor
            .admit_participant_event_strict(&old)
            .unwrap()
            .is_admitted()
    );
    actor
        .retain_terminal_saga_strict(&old, ParticipantTerminalKind::Failed, "failed")
        .unwrap();

    let restarted = Actor::new(&journal);
    assert!(
        restarted
            .admit_participant_event_strict(&new)
            .unwrap()
            .is_admitted()
    );
    // Old run replay: still terminal (identity-exact), and a never-terminal stale run is stale.
    assert!(matches!(
        restarted.admit_participant_event_strict(&old).unwrap(),
        ParticipantAdmission::TerminalReplay { .. }
    ));
    assert_eq!(
        restarted
            .admit_participant_event_strict(&ctx("order", 150))
            .unwrap(),
        ParticipantAdmission::StaleRun {
            latest_started_at_millis: 200
        }
    );
    // The new run is not poisoned by the old tombstone.
    assert!(
        restarted
            .admit_participant_event_strict(&new)
            .unwrap()
            .is_admitted()
    );
}

#[test]
fn quarantined_run_blocks_reuse_and_retains_all_evidence() {
    let journal = stores();
    let run = ctx("order", 100);
    let mut actor = Actor::new(&journal);
    actor.admit_participant_event_strict(&run).unwrap();
    assert!(
        actor
            .saga_support()
            .store()
            .check_and_mark_for_run(&run, "step_started")
            .unwrap(),
        "first mark for run should be accepted"
    );
    actor
        .retain_terminal_saga_strict(&run, ParticipantTerminalKind::Quarantined, "ambiguous")
        .unwrap();

    let restarted = Actor::new(&journal);
    let admission = restarted
        .admit_participant_event_strict(&ctx("order", 200))
        .unwrap();
    assert_eq!(
        admission,
        ParticipantAdmission::QuarantinedReuse {
            quarantined_started_at_millis: 100,
            reason: "ambiguous".into()
        }
    );
    // Same run is a terminal replay of the quarantine, never admitted.
    assert!(matches!(
        restarted.admit_participant_event_strict(&run).unwrap(),
        ParticipantAdmission::TerminalReplay {
            outcome: ParticipantTerminalKind::Quarantined
        }
    ));
    assert_eq!(journal.call_count(JournalOp::Prune), 0);
    assert!(
        !restarted
            .saga_support()
            .store()
            .check_and_mark_for_run(&run, "step_started")
            .unwrap(),
        "dedupe evidence survives quarantine"
    );
}

#[test]
fn a_new_run_cannot_replace_an_unresolved_run() {
    let journal = stores();
    let actor = Actor::new(&journal);
    let active = ctx("order", 100);
    assert!(
        actor
            .admit_participant_event_strict(&active)
            .unwrap()
            .is_admitted()
    );
    assert!(
        !actor
            .admit_participant_event_strict(&ctx("order", 200))
            .unwrap()
            .is_admitted()
    );
    assert!(
        actor
            .admit_participant_event_strict(&active)
            .unwrap()
            .is_admitted()
    );
    assert_eq!(
        journal
            .read_for_saga_type(active.saga_type(), active.saga_id())
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn run_histories_stay_separate_by_saga_type_and_start() {
    let journal = stores();
    let mut actor = Actor::new(&journal);
    let a = ctx("alpha", 100);
    let b = ctx("beta", 100);
    actor.admit_participant_event_strict(&a).unwrap();
    actor
        .retain_terminal_saga_strict(&a, ParticipantTerminalKind::Completed, "done")
        .unwrap();
    // Same id and start time, different saga type: a distinct run identity.
    assert!(
        actor
            .admit_participant_event_strict(&b)
            .unwrap()
            .is_admitted()
    );
}

#[test]
fn admission_and_terminal_retention_fail_closed_on_journal_errors() {
    let journal = stores();
    let run = ctx("order", 100);
    let mut actor = Actor::new(&journal);

    journal.fail_once(JournalOp::Read, FaultTrigger::NthCall(1));
    assert!(actor.admit_participant_event_strict(&run).is_err());

    journal.fail_once(
        JournalOp::Append,
        FaultTrigger::EventKind("ParticipantRunRecorded"),
    );
    assert!(actor.admit_participant_event_strict(&run).is_err());
    assert!(
        journal
            .read_for_saga_type(run.saga_type(), run.saga_id())
            .unwrap()
            .is_empty(),
        "failed run write leaves no record"
    );

    assert!(
        actor
            .admit_participant_event_strict(&run)
            .unwrap()
            .is_admitted()
    );
    journal.fail_once(
        JournalOp::Append,
        FaultTrigger::EventKind("ParticipantTerminalRecorded"),
    );
    assert!(
        actor
            .retain_terminal_saga_strict(&run, ParticipantTerminalKind::Completed, "done")
            .is_err()
    );
    assert!(
        !actor.is_terminal_saga_latched_for_type(run.saga_type(), run.saga_id()),
        "no in-memory terminal latch without a durable tombstone"
    );
    assert!(
        actor
            .admit_participant_event_strict(&run)
            .unwrap()
            .is_admitted()
    );
}

#[test]
fn run_dedupe_separates_duplicates_runs_and_errors() {
    let journal = stores();
    let mut actor = Actor::new(&journal);
    let r1 = ctx("order", 100);
    let r2 = ctx("order", 200);
    actor.admit_participant_event_strict(&r1).unwrap();
    assert!(
        actor
            .saga_support()
            .store()
            .check_and_mark_for_run(&r1, "k")
            .unwrap()
    );
    assert!(
        !actor
            .saga_support()
            .store()
            .check_and_mark_for_run(&r1, "k")
            .unwrap()
    );
    actor
        .retain_terminal_event_strict(
            &icanact_saga_choreography::SagaChoreographyEvent::SagaFailed {
                context: r1.clone(),
                reason: "no effect".into(),
                failure: None,
            },
        )
        .unwrap();
    actor.admit_participant_event_strict(&r2).unwrap();
    assert!(
        actor
            .saga_support()
            .store()
            .check_and_mark_for_run(&r2, "k")
            .unwrap()
    );

    journal.fail_once(JournalOp::CheckAndMark, FaultTrigger::NthCall(4));
    assert!(
        actor
            .saga_support()
            .store()
            .check_and_mark_for_run(&r1, "other")
            .is_err()
    );
}

#[test]
fn current_schema_archives_roundtrip_with_expected_variant_layout() {
    let events = [
        ParticipantEvent::AcceptedDeadlineRenewed {
            context: ctx("s", 1),
            execution_id: icanact_saga_choreography::StepExecutionId::new("exec-1"),
            is_compensation: false,
            deadline_at_millis: 10,
            renewed_at_millis: 1,
        },
        ParticipantEvent::Quarantined {
            reason: "r".into(),
            quarantined_at_millis: 2,
        },
    ];
    for event in events {
        let entry = JournalEntry {
            sequence: 1,
            recorded_at_millis: 1,
            event,
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&entry).unwrap();
        let back = rkyv::from_bytes::<JournalEntry, rkyv::rancor::Error>(&bytes).unwrap();
        assert_eq!(format!("{back:?}"), format!("{entry:?}"));
    }
    // Current-schema variants have stable archived discriminants. Old schemas are rejected.
    let tag = |event: ParticipantEvent| {
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&event).unwrap();
        let size = size_of::<<ParticipantEvent as rkyv::Archive>::Archived>();
        bytes[bytes.len() - size]
    };
    assert_eq!(
        tag(ParticipantEvent::AcceptedDeadlineRenewed {
            context: ctx("s", 1),
            execution_id: icanact_saga_choreography::StepExecutionId::new("exec-1"),
            is_compensation: false,
            deadline_at_millis: 10,
            renewed_at_millis: 1,
        }),
        0
    );
    assert_eq!(
        tag(ParticipantEvent::Quarantined {
            reason: "r".into(),
            quarantined_at_millis: 2
        }),
        9
    );
    assert_eq!(
        tag(ParticipantEvent::ParticipantRunRecorded {
            saga_type: "s".into(),
            saga_started_at_millis: 1,
            recorded_at_millis: 1
        }),
        12
    );
    assert_eq!(
        tag(ParticipantEvent::ParticipantTerminalRecorded {
            saga_type: "s".into(),
            saga_started_at_millis: 1,
            outcome: ParticipantTerminalKind::Failed,
            reason: "x".into(),
            recorded_at_millis: 1
        }),
        13
    );
    assert_eq!(
        tag(ParticipantEvent::ParticipantReconciliationEvidence {
            context: ctx("s", 1),
            output: vec![1],
            compensation_data: vec![2],
            reason: "result write failed".into(),
            recorded_at_millis: 1,
        }),
        14
    );
}

#[derive(Clone)]
struct LegacyStore {
    inner: std::sync::Arc<InMemoryParticipantStore>,
    legacy: std::sync::Arc<std::sync::Mutex<Vec<(SagaId, JournalEntry)>>>,
}

impl LegacyStore {
    fn new() -> Self {
        Self {
            inner: std::sync::Arc::new(InMemoryParticipantStore::new()),
            legacy: std::sync::Arc::default(),
        }
    }

    fn append_legacy(&self, saga_id: SagaId, event: ParticipantEvent) {
        let mut rows = self.legacy.lock().unwrap();
        let sequence = rows.len() as u64 + 1;
        rows.push((
            saga_id,
            JournalEntry {
                sequence,
                recorded_at_millis: 1,
                event,
            },
        ));
    }
}

impl ParticipantStore for LegacyStore {
    fn max_run_start_millis(&self) -> Result<u64, JournalError> {
        self.inner.max_run_start_millis()
    }
    fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
        let mut ids = self.inner.list_sagas()?;
        for (id, _) in self.legacy.lock().unwrap().iter() {
            if !ids.contains(id) {
                ids.push(*id);
            }
        }
        Ok(ids)
    }
    fn admit_and_record_intent(
        &self,
        context: &SagaContext,
        dedupe_key: &str,
        triggering_event: &str,
    ) -> Result<StoreAdmission, JournalError> {
        if self
            .legacy
            .lock()
            .unwrap()
            .iter()
            .any(|(id, _)| *id == context.saga_id())
        {
            return Ok(StoreAdmission::Rejected(
                ParticipantAdmission::LegacyHistory,
            ));
        }
        self.inner
            .admit_and_record_intent(context, dedupe_key, triggering_event)
    }
    fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
        let mut ids = self.inner.unresolved_saga_ids()?;
        for (id, _) in self.legacy.lock().unwrap().iter() {
            if !ids.contains(id) {
                ids.push(*id);
            }
        }
        Ok(ids)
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
    fn append_for_run(
        &self,
        context: &SagaContext,
        event: ParticipantEvent,
    ) -> Result<u64, JournalError> {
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
        self.inner
            .append_batch_for_run_if_unchanged(context, expected_last_seq, events)
    }
    fn read_for_saga_type(
        &self,
        saga_type: &str,
        saga_id: SagaId,
    ) -> Result<Vec<JournalEntry>, JournalError> {
        let mut rows: Vec<JournalEntry> = self
            .legacy
            .lock()
            .unwrap()
            .iter()
            .filter(|(id, _)| *id == saga_id)
            .map(|(_, entry)| entry.clone())
            .collect();
        rows.extend(self.inner.read_for_saga_type(saga_type, saga_id)?);
        Ok(rows)
    }
    fn prune_for_saga_type(&self, saga_type: &str, saga_id: SagaId) -> Result<(), JournalError> {
        self.legacy.lock().unwrap().retain(|(id, _)| *id != saga_id);
        self.inner.prune_for_saga_type(saga_type, saga_id)
    }
    fn check_and_mark_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<bool, JournalError> {
        self.inner.check_and_mark_for_run(context, key)
    }
    fn is_processed_for_run(&self, context: &SagaContext, key: &str) -> Result<bool, JournalError> {
        self.inner.is_processed_for_run(context, key)
    }
    fn remove_processed_for_run(
        &self,
        context: &SagaContext,
        key: &str,
    ) -> Result<(), JournalError> {
        self.inner.remove_processed_for_run(context, key)
    }
}

struct LegacyActor(SagaParticipantSupport<LegacyStore>);

impl HasSagaParticipantSupport for LegacyActor {
    type Store = LegacyStore;
    fn saga_support(&self) -> &SagaParticipantSupport<LegacyStore> {
        &self.0
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<LegacyStore> {
        &mut self.0
    }
}

#[test]
fn legacy_execution_history_without_identity_requires_reconciliation() {
    let journal = LegacyStore::new();
    let run = ctx("order", 100);
    journal.append_legacy(
        run.saga_id(),
        ParticipantEvent::StepTriggered {
            triggering_event: "saga_started".into(),
            triggered_at_millis: 1,
        },
    );
    let actor = LegacyActor(SagaParticipantSupport::new(journal.clone()));
    assert!(
        !actor
            .admit_participant_event_strict(&run)
            .unwrap()
            .is_admitted(),
        "unidentified legacy execution evidence must not permit another effect"
    );
    assert_eq!(
        journal
            .read_for_saga_type(run.saga_type(), run.saga_id())
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn empty_store_can_admit_a_first_run() {
    let journal = stores();
    let run = ctx("order", 100);
    let actor = Actor::new(&journal);
    assert!(
        actor
            .admit_participant_event_strict(&run)
            .unwrap()
            .is_admitted()
    );
}

// === effect dispatch defaults fail closed ===

struct Sync;
impl SagaParticipant for Sync {
    fn step_name(&self) -> &str {
        "s"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["order"]
    }
    fn execute_step(&mut self, _: &SagaContext, _: &[u8]) -> Result<StepOutput, StepError> {
        unreachable!()
    }
    fn compensate_step(
        &mut self,
        _: &SagaContext,
        _: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        unreachable!()
    }
}

struct Async;
impl AsyncSagaParticipant for Async {
    fn step_name(&self) -> &str {
        "s"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["order"]
    }
    fn execute_step<'a>(
        &'a mut self,
        _: &'a SagaContext,
        _: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<StepOutput, StepError>> {
        unreachable!()
    }
    fn compensate_step<'a>(
        &'a mut self,
        _: &'a SagaContext,
        _: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>> {
        unreachable!()
    }
}

struct Wf;
impl SagaWorkflowParticipant<()> for Wf {
    fn step_name(&self) -> &'static str {
        "s"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["order"]
    }
    fn execute_step(&self, _: &mut (), _: &SagaContext, _: &[u8]) -> Result<StepOutput, StepError> {
        unreachable!()
    }
    fn compensate_step(
        &self,
        _: &mut (),
        _: &SagaContext,
        _: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        unreachable!()
    }
}

#[test]
fn effect_dispatch_defaults_fail_closed_for_sync_async_and_workflow() {
    let context = ctx("order", 1);
    let request = EffectDispatchRequest {
        context: &context,
        effect: "notify",
        output: b"o",
        compensation_data: b"c",
    };
    let expected = Err(EffectDispatchError::Unsupported {
        effect: "notify".into(),
    });
    assert_eq!(Sync.dispatch_effect(&request), expected);
    assert_eq!(Wf.dispatch_effect(&mut (), &request), expected);
    let mut participant = Async;
    let mut fut = std::pin::pin!(participant.dispatch_effect(&request));
    let mut cx = Context::from_waker(Waker::noop());
    let Poll::Ready(result) = fut.as_mut().poll(&mut cx) else {
        panic!("default async dispatch should be immediately ready");
    };
    assert_eq!(result, expected);
}

#[test]
fn terminal_tombstone_is_terminal_for_startup_recovery() {
    use icanact_saga_choreography::durability::{RecoveryDecision, classify_recovery};
    let journal = stores();
    let run = ctx("order", 100);
    let mut actor = Actor::new(&journal);
    actor.admit_participant_event_strict(&run).unwrap();
    actor
        .retain_terminal_saga_strict(&run, ParticipantTerminalKind::Completed, "done")
        .unwrap();
    let entries = journal
        .read_for_saga_type(run.saga_type(), run.saga_id())
        .unwrap();
    let decision = classify_recovery(&entries, u64::MAX / 2);
    assert!(matches!(decision, RecoveryDecision::TerminalNoAction));
}
