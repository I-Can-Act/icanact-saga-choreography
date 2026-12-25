//! U5 safety regressions for the sync and async participant event helpers: durable
//! admission, intent-before-effect, no success without durable evidence, terminal
//! fences, declared effect dispatch and singleton compensation ownership.

// Each test crate uses only a subset of the shared fixture re-exports.
#[allow(unused_imports)]
use crate::support;
use std::future::Future;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::task::{Context, Poll, Waker};

use icanact_saga_choreography::state::ParticipantAdmission;
use icanact_saga_choreography::storage::{
    JournalEntry, JournalError, ParticipantEvent, StoreAdmission,
};
use icanact_saga_choreography::{
    AsyncSagaParticipant, CompensationError, CompensationOutput, EffectDispatchError,
    EffectDispatchOutcome, EffectDispatchRequest, HasSagaParticipantSupport,
    InMemoryParticipantStore, ParticipantStore, PeerId, SagaBoxFuture, SagaChoreographyEvent,
    SagaContext, SagaFailureDetails, SagaId, SagaIngress, SagaParticipant, SagaParticipantSupport,
    StepError, StepOutput,
};
use support::{FaultStore, FaultTrigger, JournalOp};

type Journal = FaultStore<InMemoryParticipantStore>;

#[derive(Clone, Copy, Debug)]
enum Mode {
    Sync,
    Async,
}
const MODES: [Mode; 2] = [Mode::Sync, Mode::Async];

#[derive(Clone)]
enum Dispatch {
    /// Trait default: unsupported.
    Default,
    Durable,
    Failed {
        ambiguous: bool,
    },
}

#[derive(Default)]
struct Counters {
    effects: AtomicUsize,
    undos: AtomicUsize,
    dispatched: Mutex<Vec<String>>,
}

struct Actor {
    saga: SagaParticipantSupport<Journal>,
    shared: Arc<Counters>,
    step: &'static str,
    with_effect: bool,
    dispatch: Dispatch,
}

impl Actor {
    fn new(journal: &Journal, shared: &Arc<Counters>) -> Self {
        Self {
            saga: SagaParticipantSupport::new(journal.clone()),
            shared: shared.clone(),
            step: "a",
            with_effect: false,
            dispatch: Dispatch::Default,
        }
    }

    fn effect(&self) -> Result<StepOutput, StepError> {
        self.shared.effects.fetch_add(1, Ordering::SeqCst);
        Ok(if self.with_effect {
            StepOutput::CompletedWithEffect {
                output: vec![1],
                compensation_data: vec![42],
                effect: "notify".into(),
            }
        } else {
            StepOutput::Completed {
                output: vec![1],
                compensation_data: vec![42],
            }
        })
    }

    fn undo(&self) -> Result<CompensationOutput, CompensationError> {
        self.shared.undos.fetch_add(1, Ordering::SeqCst);
        Ok(CompensationOutput::Completed)
    }

    fn do_dispatch(
        &self,
        request: &EffectDispatchRequest<'_>,
    ) -> Result<EffectDispatchOutcome, EffectDispatchError> {
        match &self.dispatch {
            Dispatch::Default => Err(EffectDispatchError::Unsupported {
                effect: request.effect.into(),
            }),
            Dispatch::Durable => {
                self.shared
                    .dispatched
                    .lock()
                    .unwrap()
                    .push(request.effect.to_owned());
                Ok(EffectDispatchOutcome::Durable {
                    receipt: "r-1".into(),
                })
            }
            Dispatch::Failed { ambiguous } => Err(EffectDispatchError::Failed {
                reason: "outbox down".into(),
                ambiguous: *ambiguous,
            }),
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

impl SagaParticipant for Actor {
    fn step_name(&self) -> &str {
        self.step
    }
    fn saga_types(&self) -> &[&'static str] {
        &["order"]
    }
    fn execute_step(&mut self, _: &SagaContext, _: &[u8]) -> Result<StepOutput, StepError> {
        self.effect()
    }
    fn compensate_step(
        &mut self,
        _: &SagaContext,
        _: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        self.undo()
    }
    fn dispatch_effect(
        &mut self,
        request: &EffectDispatchRequest<'_>,
    ) -> Result<EffectDispatchOutcome, EffectDispatchError> {
        self.do_dispatch(request)
    }
}

impl AsyncSagaParticipant for Actor {
    fn step_name(&self) -> &str {
        self.step
    }
    fn saga_types(&self) -> &[&'static str] {
        &["order"]
    }
    fn execute_step<'a>(
        &'a mut self,
        _: &'a SagaContext,
        _: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<StepOutput, StepError>> {
        Box::pin(async move { self.effect() })
    }
    fn compensate_step<'a>(
        &'a mut self,
        _: &'a SagaContext,
        _: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>> {
        Box::pin(async move { self.undo() })
    }
    fn dispatch_effect<'a>(
        &'a mut self,
        request: &'a EffectDispatchRequest<'a>,
    ) -> SagaBoxFuture<'a, Result<EffectDispatchOutcome, EffectDispatchError>> {
        Box::pin(async move { self.do_dispatch(request) })
    }
}

struct World {
    journal: Journal,
    shared: Arc<Counters>,
}

impl World {
    fn new() -> Self {
        Self {
            journal: FaultStore::new(InMemoryParticipantStore::new()),
            shared: Arc::default(),
        }
    }
    /// A fresh actor over the same durable stores (simulated restart).
    fn actor(&self) -> Actor {
        Actor::new(&self.journal, &self.shared)
    }
    fn effects(&self) -> usize {
        self.shared.effects.load(Ordering::SeqCst)
    }
    fn undos(&self) -> usize {
        self.shared.undos.load(Ordering::SeqCst)
    }
    fn rows(&self) -> Vec<ParticipantEvent> {
        self.journal
            .read_for_saga_type("order", SagaId::new(7))
            .unwrap()
            .into_iter()
            .map(|e| e.event)
            .collect()
    }
}

fn ctx(started_at: u64) -> SagaContext {
    SagaContext::try_from_parts(
        SagaId::new(7),
        "order",
        "start",
        7,
        7,
        7,
        0,
        0,
        PeerId::default(),
        started_at,
        started_at,
    )
    .unwrap()
}

fn start(started_at: u64) -> SagaChoreographyEvent {
    SagaChoreographyEvent::SagaStarted {
        context: ctx(started_at),
        payload: vec![9],
    }
}

fn completed(started_at: u64) -> SagaChoreographyEvent {
    SagaChoreographyEvent::SagaCompleted {
        context: ctx(started_at),
    }
}

fn quarantined(started_at: u64) -> SagaChoreographyEvent {
    SagaChoreographyEvent::SagaQuarantined {
        context: ctx(started_at),
        reason: "operator".into(),
        step: "a".into(),
        participant_id: "a".into(),
    }
}

fn comp_request(started_at: u64, steps: &[&str]) -> SagaChoreographyEvent {
    SagaChoreographyEvent::CompensationRequested {
        context: ctx(started_at),
        failed_step: "b".into(),
        reason: "downstream failed".into(),
        failure: SagaFailureDetails::new("b", "b", None, "downstream failed", started_at),
        steps_to_compensate: steps.iter().map(|s| (*s).into()).collect(),
    }
}

fn drive(
    mode: Mode,
    actor: &mut Actor,
    event: SagaChoreographyEvent,
) -> Vec<SagaChoreographyEvent> {
    let mut out = Vec::new();
    match mode {
        Mode::Sync => {
            SagaIngress::sync_participant(actor, event)
                .detached()
                .on_emitted(|_, e| out.push(e.clone()))
                .apply();
        }
        Mode::Async => {
            let mut fut = std::pin::pin!(
                SagaIngress::async_participant(actor, event)
                    .detached()
                    .on_emitted(|_, e| out.push(e.clone()))
                    .apply()
            );
            let mut cx = Context::from_waker(Waker::noop());
            loop {
                if let Poll::Ready(()) = fut.as_mut().poll(&mut cx) {
                    break;
                }
            }
        }
    }
    out
}

fn has_step_completed(events: &[SagaChoreographyEvent]) -> bool {
    events
        .iter()
        .any(|e| matches!(e, SagaChoreographyEvent::StepCompleted { .. }))
}

fn has_quarantine(events: &[SagaChoreographyEvent]) -> bool {
    events
        .iter()
        .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. }))
}

#[test]
fn failed_intent_write_runs_no_effect_and_publishes_no_success() {
    for mode in MODES {
        let world = World::new();
        world
            .journal
            .fail_always(JournalOp::AdmitAndRecordIntent, FaultTrigger::NthCall(1));
        let mut actor = world.actor();
        let out = drive(mode, &mut actor, start(100));
        assert_eq!(world.effects(), 0, "{mode:?}: effect ran without intent");
        assert!(!has_step_completed(&out), "{mode:?}");
    }
}

/// Plain results are durable through the ONE strict forward-proof append; a declared
/// effect still persists its raw result before dispatch. Each variant's only durable
/// write is faulted: no success, no dispatch, compensation bytes kept, no re-execution.
#[test]
fn failed_result_write_publishes_no_success_and_keeps_compensation_evidence() {
    let variants = [
        (false, "ParticipantForwardOutcomeRecorded"),
        (true, "StepExecutionCompleted"),
    ];
    for mode in MODES {
        for (with_effect, faulted_kind) in variants {
            let world = World::new();
            world
                .journal
                .fail_always(JournalOp::Append, FaultTrigger::EventKind(faulted_kind));
            let mut actor = world.actor();
            actor.with_effect = with_effect;
            actor.dispatch = Dispatch::Durable;
            let out = drive(mode, &mut actor, start(100));
            assert_eq!(world.effects(), 1, "{mode:?} {faulted_kind}");
            assert!(
                !has_step_completed(&out),
                "{mode:?} {faulted_kind}: success without evidence"
            );
            assert!(
                has_quarantine(&out),
                "{mode:?} {faulted_kind}: must surface quarantine"
            );
            assert!(
                world.shared.dispatched.lock().unwrap().is_empty(),
                "{mode:?} {faulted_kind}: dispatched without a durable result"
            );
            let rows = world.rows();
            assert!(
                rows.iter().any(|e| matches!(
                    e,
                    ParticipantEvent::ParticipantReconciliationEvidence { compensation_data, .. }
                        if compensation_data.as_slice() == [42]
                ) || matches!(
                    e,
                    ParticipantEvent::ParticipantEffectReconciliationEvidence {
                        compensation_data,
                        effect,
                        ..
                    } if compensation_data.as_slice() == [42]
                        && effect.as_deref() == Some("notify")
                )),
                "{mode:?} {faulted_kind}: compensation data must survive in durable evidence: {rows:?}"
            );
            // Restart must not repeat the effect.
            let mut restarted = world.actor();
            drive(mode, &mut restarted, start(100));
            assert_eq!(
                world.effects(),
                1,
                "{mode:?} {faulted_kind}: effect repeated after restart"
            );
        }
    }
}

#[test]
fn dedupe_outage_is_a_visible_quarantine_not_a_silent_duplicate() {
    for mode in MODES {
        let world = World::new();
        world
            .journal
            .fail_once(JournalOp::AdmitAndRecordIntent, FaultTrigger::NthCall(1));
        let mut actor = world.actor();
        let out = drive(mode, &mut actor, start(100));
        assert_eq!(world.effects(), 0, "{mode:?}: fail closed on outage");
        assert!(!has_step_completed(&out), "{mode:?}");
        assert!(
            has_quarantine(&out),
            "{mode:?}: callers must observe storage failure"
        );
        world.journal.disarm();
        drive(mode, &mut actor, start(100));
        assert_eq!(
            world.effects(),
            0,
            "{mode:?}: quarantine requires reconciliation, not automatic retry"
        );
    }
}

#[test]
fn changed_delivery_trace_cannot_reopen_a_durably_started_step() {
    for mode in MODES {
        let world = World::new();
        let mut actor = world.actor();
        drive(mode, &mut actor, start(100));
        let mut retry = start(100);
        if let SagaChoreographyEvent::SagaStarted { context, .. } = &mut retry {
            *context = context.clone().with_trace_id(999).with_attempt(1);
        }
        let out = drive(mode, &mut actor, retry);
        assert_eq!(
            world.effects(),
            1,
            "{mode:?}: a new trace reopened durable execution"
        );
        assert!(!has_quarantine(&out), "confirmed replay is safe to ignore");
        assert!(world.rows().iter().any(|event| matches!(
            event,
            ParticipantEvent::ParticipantForwardOutcomeRecorded { .. }
        )));
    }
}

#[test]
fn terminal_run_replay_after_restart_does_not_repeat_effect() {
    for mode in MODES {
        let world = World::new();
        let mut actor = world.actor();
        drive(mode, &mut actor, start(100));
        drive(mode, &mut actor, completed(100));
        assert_eq!(world.effects(), 1);

        let mut restarted = world.actor();
        drive(mode, &mut restarted, start(100));
        assert_eq!(world.effects(), 1, "{mode:?}: completed run re-executed");
        assert!(
            world
                .rows()
                .iter()
                .any(|e| matches!(e, ParticipantEvent::ParticipantTerminalRecorded { .. })),
            "{mode:?}: terminal fence must be durable"
        );
    }
}

#[test]
fn failed_run_fence_survives_cache_eviction() {
    for mode in MODES {
        let world = World::new();
        let mut actor = world.actor();
        drive(mode, &mut actor, start(100));
        drive(
            mode,
            &mut actor,
            SagaChoreographyEvent::SagaFailed {
                context: ctx(100),
                reason: "boom".into(),
                failure: None,
            },
        );
        let mut evicted = world.actor();
        drive(mode, &mut evicted, start(100));
        assert_eq!(world.effects(), 1, "{mode:?}");
    }
}

#[test]
fn quarantine_retains_journal_and_dedupe_and_blocks_restart_reexecution() {
    for mode in MODES {
        let world = World::new();
        let mut actor = world.actor();
        drive(mode, &mut actor, start(100));
        let before = world.rows().len();
        drive(mode, &mut actor, quarantined(100));
        assert!(world.rows().len() > before, "{mode:?}: evidence kept");
        assert_eq!(world.journal.call_count(JournalOp::Prune), 0, "{mode:?}");
        let mut restarted = world.actor();
        drive(mode, &mut restarted, start(100));
        assert_eq!(world.effects(), 1, "{mode:?}");
        // A newer run may not silently reuse a quarantined saga id either.
        drive(mode, &mut restarted, start(200));
        assert_eq!(world.effects(), 1, "{mode:?}: quarantine reuse");
    }
}

#[test]
fn later_valid_run_executes_after_resolution_and_stale_events_are_ignored() {
    for mode in MODES {
        let world = World::new();
        let mut actor = world.actor();
        drive(mode, &mut actor, start(100));
        drive(mode, &mut actor, completed(100));
        let mut restarted = world.actor();
        let out = drive(mode, &mut restarted, start(200));
        assert_eq!(world.effects(), 2, "{mode:?}: later run must execute");
        assert!(has_step_completed(&out), "{mode:?}");
        // Late events of the old run are fenced.
        drive(mode, &mut restarted, start(100));
        drive(mode, &mut restarted, comp_request(100, &["a"]));
        assert_eq!(world.effects(), 2, "{mode:?}");
        assert_eq!(world.undos(), 0, "{mode:?}: stale rollback ran");
    }
}

#[test]
fn unresolved_run_ownership_is_never_reset_by_a_newer_start() {
    for mode in MODES {
        let world = World::new();
        let mut actor = world.actor();
        drive(mode, &mut actor, start(100));
        let runs_before = world.rows().len();
        drive(mode, &mut actor, start(200));
        assert_eq!(world.effects(), 1, "{mode:?}: active run overwritten");
        assert_eq!(world.rows().len(), runs_before, "{mode:?}");
        // The original run can still be rolled back.
        drive(mode, &mut actor, comp_request(100, &["a"]));
        assert_eq!(world.undos(), 1, "{mode:?}");
    }
}

#[derive(Clone)]
struct LegacyJournal {
    inner: Arc<InMemoryParticipantStore>,
    legacy: Arc<Mutex<Vec<(SagaId, JournalEntry)>>>,
}

impl LegacyJournal {
    fn new() -> Self {
        Self {
            inner: Arc::new(InMemoryParticipantStore::new()),
            legacy: Arc::default(),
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

impl ParticipantStore for LegacyJournal {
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

struct LegacyActor {
    saga: SagaParticipantSupport<LegacyJournal>,
    shared: Arc<Counters>,
}

impl HasSagaParticipantSupport for LegacyActor {
    type Store = LegacyJournal;
    fn saga_support(&self) -> &SagaParticipantSupport<LegacyJournal> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<LegacyJournal> {
        &mut self.saga
    }
}

impl SagaParticipant for LegacyActor {
    fn step_name(&self) -> &str {
        "a"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["order"]
    }
    fn execute_step(&mut self, _: &SagaContext, _: &[u8]) -> Result<StepOutput, StepError> {
        self.shared.effects.fetch_add(1, Ordering::SeqCst);
        Ok(StepOutput::Completed {
            output: vec![1],
            compensation_data: vec![42],
        })
    }
    fn compensate_step(
        &mut self,
        _: &SagaContext,
        _: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        self.shared.undos.fetch_add(1, Ordering::SeqCst);
        Ok(CompensationOutput::Completed)
    }
}

impl AsyncSagaParticipant for LegacyActor {
    fn step_name(&self) -> &str {
        "a"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["order"]
    }
    fn execute_step<'a>(
        &'a mut self,
        _: &'a SagaContext,
        _: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<StepOutput, StepError>> {
        Box::pin(async move {
            self.shared.effects.fetch_add(1, Ordering::SeqCst);
            Ok(StepOutput::Completed {
                output: vec![1],
                compensation_data: vec![42],
            })
        })
    }
    fn compensate_step<'a>(
        &'a mut self,
        _: &'a SagaContext,
        _: &'a [u8],
    ) -> SagaBoxFuture<'a, Result<CompensationOutput, CompensationError>> {
        Box::pin(async move {
            self.shared.undos.fetch_add(1, Ordering::SeqCst);
            Ok(CompensationOutput::Completed)
        })
    }
}

#[test]
fn legacy_history_without_run_identity_requires_reconciliation() {
    for mode in MODES {
        let journal = LegacyJournal::new();
        journal.append_legacy(
            SagaId::new(7),
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 50,
            },
        );
        let shared = Arc::new(Counters::default());
        let mut actor = LegacyActor {
            saga: SagaParticipantSupport::new(journal),
            shared: shared.clone(),
        };
        let mut out = Vec::new();
        match mode {
            Mode::Sync => {
                SagaIngress::sync_participant(&mut actor, start(100))
                    .detached()
                    .on_emitted(|_, e| out.push(e.clone()))
                    .apply();
            }
            Mode::Async => {
                let mut fut = std::pin::pin!(
                    SagaIngress::async_participant(&mut actor, start(100))
                        .detached()
                        .on_emitted(|_, e| out.push(e.clone()))
                        .apply()
                );
                let mut cx = Context::from_waker(Waker::noop());
                loop {
                    if let Poll::Ready(()) = fut.as_mut().poll(&mut cx) {
                        break;
                    }
                }
            }
        }
        assert_eq!(
            shared.effects.load(Ordering::SeqCst),
            0,
            "{mode:?}: legacy history re-executed"
        );
        assert!(!has_step_completed(&out), "{mode:?}");
    }
}

#[test]
fn empty_history_is_admitted() {
    for mode in MODES {
        let world = World::new();
        let mut actor = world.actor();
        drive(mode, &mut actor, start(100));
        assert_eq!(world.effects(), 1, "{mode:?}");
    }
}

#[test]
fn declared_effect_is_dispatched_once_before_success() {
    for mode in MODES {
        let world = World::new();
        let mut actor = world.actor();
        actor.with_effect = true;
        actor.dispatch = Dispatch::Durable;
        let out = drive(mode, &mut actor, start(100));
        assert!(has_step_completed(&out), "{mode:?}");
        assert_eq!(
            *world.shared.dispatched.lock().unwrap(),
            vec!["notify".to_owned()],
            "{mode:?}"
        );
        drive(mode, &mut actor, start(100));
        assert_eq!(world.shared.dispatched.lock().unwrap().len(), 1, "{mode:?}");
    }
}

#[test]
fn unsupported_or_failed_effect_dispatch_quarantines_without_success() {
    for mode in MODES {
        for dispatch in [
            Dispatch::Default,
            Dispatch::Failed { ambiguous: false },
            Dispatch::Failed { ambiguous: true },
        ] {
            let world = World::new();
            let mut actor = world.actor();
            actor.with_effect = true;
            actor.dispatch = dispatch;
            let out = drive(mode, &mut actor, start(100));
            assert!(
                !has_step_completed(&out),
                "{mode:?}: success without dispatch"
            );
            assert!(has_quarantine(&out), "{mode:?}");
            assert!(
                world
                    .rows()
                    .iter()
                    .any(|e| matches!(e, ParticipantEvent::Quarantined { .. })),
                "{mode:?}"
            );
            let mut restarted = world.actor();
            drive(mode, &mut restarted, start(100));
            assert_eq!(world.effects(), 1, "{mode:?}: effect repeated");
        }
    }
}

#[test]
fn failed_undo_intent_write_runs_no_undo_and_quarantines() {
    for mode in MODES {
        let world = World::new();
        let mut actor = world.actor();
        drive(mode, &mut actor, start(100));
        world.journal.fail_always(
            JournalOp::Append,
            FaultTrigger::EventKind("CompensationStarted"),
        );
        world.journal.fail_always(
            JournalOp::AppendBatch,
            FaultTrigger::EventKind("CompensationStarted"),
        );
        let out = drive(mode, &mut actor, comp_request(100, &["a"]));
        assert_eq!(world.undos(), 0, "{mode:?}: undo ran without intent");
        assert!(
            has_quarantine(&out),
            "{mode:?}: obligation must not be lost"
        );
        assert!(
            !out.iter()
                .any(|e| matches!(e, SagaChoreographyEvent::CompensationCompleted { .. })),
            "{mode:?}"
        );
    }
}

#[test]
fn failed_undo_result_write_cannot_claim_completion() {
    for mode in MODES {
        let world = World::new();
        let mut actor = world.actor();
        drive(mode, &mut actor, start(100));
        world.journal.fail_always(
            JournalOp::Append,
            FaultTrigger::EventKind("CompensationCompleted"),
        );
        let out = drive(mode, &mut actor, comp_request(100, &["a"]));
        assert_eq!(world.undos(), 1, "{mode:?}");
        assert!(
            !out.iter()
                .any(|e| matches!(e, SagaChoreographyEvent::CompensationCompleted { .. })),
            "{mode:?}: completion claimed without durable evidence"
        );
        assert!(has_quarantine(&out), "{mode:?}");
    }
}

#[test]
fn compensation_completes_and_emits_when_all_writes_succeed() {
    for mode in MODES {
        let world = World::new();
        let mut actor = world.actor();
        drive(mode, &mut actor, start(100));
        let out = drive(mode, &mut actor, comp_request(100, &["a"]));
        assert_eq!(world.undos(), 1, "{mode:?}");
        assert!(
            out.iter()
                .any(|e| matches!(e, SagaChoreographyEvent::CompensationCompleted { .. })),
            "{mode:?}"
        );
    }
}

#[test]
fn legacy_multi_step_request_is_owned_only_by_the_head_step() {
    for mode in MODES {
        let world = World::new();
        let mut actor = world.actor();
        drive(mode, &mut actor, start(100));
        // Reverse completion order: "b" is next; "a" must wait for a singleton request.
        let out = drive(mode, &mut actor, comp_request(100, &["b", "a"]));
        assert_eq!(world.undos(), 0, "{mode:?}: non-head rolled back early");
        assert!(out.is_empty(), "{mode:?}: {out:?}");
        // Later singleton request for "a" is honored.
        let out = drive(mode, &mut actor, comp_request(100, &["a"]));
        assert_eq!(world.undos(), 1, "{mode:?}");
        assert!(!out.is_empty(), "{mode:?}");
    }
}

#[test]
fn legacy_multi_step_request_runs_for_head_step() {
    for mode in MODES {
        let world = World::new();
        let mut actor = world.actor();
        drive(mode, &mut actor, start(100));
        drive(mode, &mut actor, comp_request(100, &["a", "b"]));
        assert_eq!(world.undos(), 1, "{mode:?}");
    }
}
