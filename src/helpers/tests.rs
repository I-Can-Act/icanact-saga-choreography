use crate::{
    DeterministicContextBuilder, HasSagaParticipantSupport, InMemoryParticipantStore,
    ParticipantStore, SagaContext, SagaId, SagaParticipantSupport,
};

use super::*;

#[derive(Clone, Copy)]
enum ExecuteMode {
    Completed,
    TerminalFail,
    Panic,
}

struct TestParticipant {
    saga: SagaParticipantSupport<InMemoryParticipantStore>,
    execute_mode: ExecuteMode,
    compensation_error: Option<CompensationError>,
    executed: usize,
    observed_inputs: Vec<Vec<u8>>,
    dependency_spec: DependencySpec,
    completed_hooks: usize,
    quarantined_hooks: usize,
}

impl Default for TestParticipant {
    fn default() -> Self {
        Self {
            saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
            execute_mode: ExecuteMode::Completed,
            compensation_error: None,
            executed: 0,
            observed_inputs: Vec::new(),
            dependency_spec: DependencySpec::OnSagaStart,
            completed_hooks: 0,
            quarantined_hooks: 0,
        }
    }
}

impl HasSagaParticipantSupport for TestParticipant {
    type Store = InMemoryParticipantStore;

    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }

    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for TestParticipant {
    fn step_name(&self) -> &str {
        "risk_check"
    }

    fn saga_types(&self) -> &[&'static str] {
        &["order_lifecycle"]
    }

    fn depends_on(&self) -> DependencySpec {
        self.dependency_spec
    }

    fn execute_step(
        &mut self,
        _context: &SagaContext,
        _input: &[u8],
    ) -> Result<StepOutput, StepError> {
        self.executed = self.executed.saturating_add(1);
        self.observed_inputs.push(_input.to_vec());
        match self.execute_mode {
            ExecuteMode::Completed => Ok(StepOutput::Completed {
                output: vec![1, 2, 3],
                compensation_data: vec![9],
            }),
            ExecuteMode::TerminalFail => Err(StepError::Terminal {
                reason: "terminal failure".into(),
            }),
            ExecuteMode::Panic => panic!("exploded in step"),
        }
    }

    fn compensate_step(
        &mut self,
        _context: &SagaContext,
        _compensation_data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        if let Some(err) = self.compensation_error.clone() {
            return Err(err);
        }
        Ok(CompensationOutput::Completed)
    }

    fn on_saga_completed(&mut self, _context: &SagaContext) {
        self.completed_hooks += 1;
    }

    fn on_quarantined(&mut self, _context: &SagaContext, _reason: &str) {
        self.quarantined_hooks += 1;
    }
}

fn started_event() -> SagaChoreographyEvent {
    SagaChoreographyEvent::SagaStarted {
        context: DeterministicContextBuilder::default().build(),
        payload: vec![7],
    }
}

#[test]
fn after_receives_output_but_preserves_original_saga_input() {
    let mut participant = TestParticipant {
        dependency_spec: DependencySpec::After("upstream"),
        ..TestParticipant::default()
    };
    let mut context = started_event().context().clone();
    context.step_name = "upstream".into();
    let incoming_trace = context.trace_id;
    let incoming_idx = context.step_index;
    let mut emitted = Vec::new();
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::StepCompleted {
            context,
            output: vec![42],
            saga_input: vec![7],
            compensation_available: false,
            has_declared_effect: false,
        },
        |event| emitted.push(event),
    );
    assert_eq!(participant.observed_inputs, vec![vec![42]]);
    let started = emitted
        .iter()
        .find(|e| matches!(e, SagaChoreographyEvent::StepStarted { .. }))
        .unwrap();
    let completed = emitted
        .iter()
        .find(|e| matches!(e, SagaChoreographyEvent::StepCompleted { .. }))
        .unwrap();
    assert_eq!(started.context().step_index, incoming_idx + 1);
    assert_eq!(completed.context().step_index, incoming_idx + 1);
    assert_eq!(started.context().causation_id, incoming_trace);
    assert_eq!(completed.context().causation_id, incoming_trace);
    assert_eq!(started.context().trace_id, completed.context().trace_id);
    assert!(matches!(
        completed,
        SagaChoreographyEvent::StepCompleted { saga_input, .. } if saga_input == &[7]
    ));
}

#[test]
fn step_panic_durably_quarantines_and_reunwinds() {
    let mut participant = TestParticipant {
        execute_mode: ExecuteMode::Panic,
        ..TestParticipant::default()
    };
    let res = catch_unwind(AssertUnwindSafe(|| {
        handle_saga_event_with_emit(&mut participant, started_event(), |_| {});
    }));
    assert!(res.is_err());
    assert!(matches!(
        participant
            .saga
            .saga_state_for_type("order_lifecycle", SagaId::new(1)),
        Some(SagaStateEntry::Quarantined(_))
    ));
    let entries = participant
        .saga
        .store
        .read_for_saga_type("order_lifecycle", SagaId::new(1))
        .unwrap();
    assert!(crate::durability::panic_quarantine_reason_from_entries(&entries).is_some());
    assert!(matches!(
        entries.last().map(|e| &e.event),
        Some(ParticipantEvent::ParticipantTerminalRecorded {
            outcome: ParticipantTerminalKind::Quarantined,
            ..
        })
    ));
}

#[test]
fn saga_completed_on_quarantined_run_does_not_fire_completed_hook() {
    let mut participant = TestParticipant::default();
    let started = started_event();
    let ctx = started.context().clone();
    handle_saga_event_with_emit(&mut participant, started, |_| {});
    participant
        .record_event_for_run_strict(
            &ctx,
            ParticipantEvent::Quarantined {
                reason: "late boom".into(),
                quarantined_at_millis: 99,
            },
        )
        .unwrap();
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::SagaCompleted { context: ctx },
        |_| {},
    );
    assert_eq!(participant.completed_hooks, 0);
}

#[test]
fn handle_saga_event_with_emit_emits_step_completed() {
    let mut participant = TestParticipant::default();
    let mut emitted = Vec::new();

    handle_saga_event_with_emit(&mut participant, started_event(), |event| {
        emitted.push(event)
    });

    assert_eq!(participant.executed, 1);
    assert_eq!(emitted.len(), 2);
    assert!(matches!(
        emitted.first(),
        Some(SagaChoreographyEvent::StepStarted { .. })
    ));
    assert!(matches!(
        emitted.get(1),
        Some(SagaChoreographyEvent::StepCompleted {
            compensation_available: true,
            ..
        })
    ));
    let entries = participant
        .saga
        .store
        .read_for_saga_type("order_lifecycle", SagaId::new(1))
        .expect("journal read should succeed");
    assert!(matches!(
        entries.as_slice(),
        [
            _,
            _,
            _,
            crate::JournalEntry {
                event: ParticipantEvent::ParticipantForwardOutcomeRecorded { outcome },
                ..
            }
        ] if outcome.compensation_data == [9] && outcome.effect.is_none()
    ));
}

#[test]
fn handle_saga_event_with_emit_emits_step_failed_on_terminal_failure() {
    let mut participant = TestParticipant {
        execute_mode: ExecuteMode::TerminalFail,
        ..TestParticipant::default()
    };
    let mut emitted = Vec::new();

    handle_saga_event_with_emit(&mut participant, started_event(), |event| {
        emitted.push(event)
    });

    assert_eq!(participant.executed, 1);
    assert_eq!(emitted.len(), 2);
    assert!(matches!(
        emitted.first(),
        Some(SagaChoreographyEvent::StepStarted { .. })
    ));
    assert!(matches!(
        emitted.get(1),
        Some(SagaChoreographyEvent::StepFailed {
            requires_compensation: false,
            ..
        })
    ));
}

#[test]
fn handle_saga_event_with_emit_dedupes_replayed_input() {
    let mut participant = TestParticipant::default();
    let input = started_event();
    let mut emitted = Vec::new();

    handle_saga_event_with_emit(&mut participant, input.clone(), |event| emitted.push(event));
    handle_saga_event_with_emit(&mut participant, input, |event| emitted.push(event));

    assert_eq!(participant.executed, 1);
    assert_eq!(emitted.len(), 2);
}

#[test]
fn handle_saga_event_with_emit_accepts_reused_saga_id_for_new_run() {
    let mut participant = TestParticipant::default();
    let mut emitted = Vec::new();
    let first = started_event();
    let mut second_context = first.context().clone();
    second_context.saga_started_at_millis = second_context.saga_started_at_millis.saturating_add(1);
    second_context.event_timestamp_millis = second_context.event_timestamp_millis.saturating_add(1);
    let second = SagaChoreographyEvent::SagaStarted {
        context: second_context,
        payload: vec![8],
    };

    let first_completed = SagaChoreographyEvent::SagaCompleted {
        context: first.context().clone(),
    };

    handle_saga_event_with_emit(&mut participant, first, |event| emitted.push(event));
    handle_saga_event_with_emit(&mut participant, first_completed, |event| {
        emitted.push(event)
    });
    handle_saga_event_with_emit(&mut participant, second, |event| emitted.push(event));

    assert_eq!(participant.executed, 2);
    assert_eq!(emitted.len(), 4);
}

#[test]
fn handle_saga_event_with_emit_resets_allof_dependencies_on_new_saga_started() {
    let mut participant = TestParticipant {
        dependency_spec: DependencySpec::AllOf(&["risk_check", "positions_check"]),
        ..TestParticipant::default()
    };
    let first_context = DeterministicContextBuilder::default().build();
    let mut second_context = first_context.clone();
    second_context.saga_started_at_millis = second_context.saga_started_at_millis.saturating_add(1);
    second_context.event_timestamp_millis = second_context.event_timestamp_millis.saturating_add(1);
    let mut emitted = Vec::new();

    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::StepCompleted {
            context: first_context.next_step_unchecked("risk_check"),
            output: vec![9],
            saga_input: vec![7],
            compensation_available: false,
            has_declared_effect: false,
        },
        |_| {},
    );
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::SagaCompleted {
            context: first_context.clone(),
        },
        |_| {},
    );
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::SagaStarted {
            context: second_context.clone(),
            payload: vec![7],
        },
        |_| {},
    );
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::StepCompleted {
            context: second_context.next_step_unchecked("positions_check"),
            output: vec![8],
            saga_input: vec![7],
            compensation_available: false,
            has_declared_effect: false,
        },
        |event| emitted.push(event),
    );

    assert_eq!(participant.executed, 0);
    assert!(emitted.is_empty());
}

#[test]
fn handle_saga_event_with_emit_allof_triggers_once_after_full_dependency_set() {
    let mut participant = TestParticipant {
        dependency_spec: DependencySpec::AllOf(&["risk_check", "positions_check"]),
        ..TestParticipant::default()
    };
    let mut emitted = Vec::new();
    let context = DeterministicContextBuilder::default().build();

    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::StepCompleted {
            context: context.next_step_unchecked("risk_check"),
            output: vec![9],
            saga_input: vec![7],
            compensation_available: false,
            has_declared_effect: false,
        },
        |event| emitted.push(event),
    );
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::StepCompleted {
            context: context.next_step_unchecked("positions_check"),
            output: vec![8],
            saga_input: vec![7],
            compensation_available: false,
            has_declared_effect: false,
        },
        |event| emitted.push(event),
    );

    assert_eq!(participant.executed, 1);
}

#[test]
fn handle_saga_event_with_emit_allof_uses_original_saga_input() {
    let mut participant = TestParticipant {
        dependency_spec: DependencySpec::AllOf(&["risk_check", "positions_check"]),
        ..TestParticipant::default()
    };
    let context = DeterministicContextBuilder::default().build();

    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::StepCompleted {
            context: context.next_step_unchecked("risk_check"),
            output: vec![9],
            saga_input: vec![7, 7, 7],
            compensation_available: false,
            has_declared_effect: false,
        },
        |_| {},
    );
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::StepCompleted {
            context: context.next_step_unchecked("positions_check"),
            output: vec![8],
            saga_input: vec![7, 7, 7],
            compensation_available: false,
            has_declared_effect: false,
        },
        |_| {},
    );

    assert_eq!(participant.observed_inputs, vec![vec![7, 7, 7]]);
}

#[test]
fn handle_saga_event_with_emit_emits_non_ambiguous_compensation_failure_only() {
    let mut participant = TestParticipant {
        compensation_error: Some(CompensationError::Terminal {
            reason: "cannot compensate".into(),
        }),
        ..TestParticipant::default()
    };
    let started = started_event();
    let context = started.context().clone();
    let mut emitted = Vec::new();

    handle_saga_event_with_emit(&mut participant, started, |_| {});
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::CompensationRequested {
            context,
            failed_step: "risk_check".into(),
            reason: "failed downstream".into(),
            failure: crate::SagaFailureDetails {
                step_name: "risk_check".into(),
                participant_id: "risk".into(),
                error_code: None,
                error_message: "failed downstream".into(),
                at_millis: 1,
            },
            steps_to_compensate: vec!["risk_check".into()],
        },
        |event| emitted.push(event),
    );

    assert_eq!(emitted.len(), 1);
    assert!(matches!(
        emitted.first(),
        Some(SagaChoreographyEvent::CompensationFailed { .. })
    ));
    assert!(matches!(
        participant
            .saga
            .saga_state_for_type("order_lifecycle", SagaId::new(1)),
        Some(SagaStateEntry::Failed(_))
    ));
    let entries = participant
        .saga
        .store
        .read_for_saga_type("order_lifecycle", SagaId::new(1))
        .expect("journal read should succeed");
    assert!(matches!(
        entries.last(),
        Some(crate::JournalEntry {
            event: ParticipantEvent::CompensationFailed {
                error,
                is_ambiguous: false,
                ..
            },
            ..
        }) if error.as_ref() == "cannot compensate"
    ));
}

#[test]
fn handle_saga_event_with_emit_emits_quarantine_for_ambiguous_compensation_failure() {
    let mut participant = TestParticipant {
        compensation_error: Some(CompensationError::Ambiguous {
            reason: "cannot confirm rollback".into(),
        }),
        ..TestParticipant::default()
    };
    let started = started_event();
    let context = started.context().clone();
    let mut emitted = Vec::new();

    handle_saga_event_with_emit(&mut participant, started, |_| {});
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::CompensationRequested {
            context,
            failed_step: "risk_check".into(),
            reason: "failed downstream".into(),
            failure: crate::SagaFailureDetails {
                step_name: "risk_check".into(),
                participant_id: "risk".into(),
                error_code: None,
                error_message: "failed downstream".into(),
                at_millis: 1,
            },
            steps_to_compensate: vec!["risk_check".into()],
        },
        |event| emitted.push(event),
    );

    assert_eq!(emitted.len(), 1);
    assert!(matches!(
        emitted.first(),
        Some(SagaChoreographyEvent::SagaQuarantined { reason, .. })
            if reason.as_ref() == "cannot confirm rollback"
    ));
    assert!(matches!(
        participant
            .saga
            .saga_state_for_type("order_lifecycle", SagaId::new(1)),
        Some(SagaStateEntry::Quarantined(_))
    ));
    let entries = participant
        .saga
        .store
        .read_for_saga_type("order_lifecycle", SagaId::new(1))
        .expect("journal read should succeed");
    assert!(entries.iter().any(|entry| matches!(
        &entry.event,
        ParticipantEvent::Quarantined { reason, .. }
            if reason.as_ref() == "cannot confirm rollback"
    )));
    assert!(matches!(
        entries.last(),
        Some(crate::JournalEntry {
            event: ParticipantEvent::ParticipantTerminalRecorded {
                outcome: crate::ParticipantTerminalKind::Quarantined,
                ..
            },
            ..
        })
    ));
    assert!(matches!(
        emitted.first(),
        Some(SagaChoreographyEvent::SagaQuarantined { .. })
    ));
}

#[test]
fn handle_saga_event_latches_and_retains_evidence_on_quarantine() {
    let mut participant = TestParticipant::default();
    let started = started_event();
    let saga_id = started.context().saga_id;

    handle_saga_event_with_emit(&mut participant, started, |_| {});
    assert_eq!(participant.executed, 1);
    assert!(
        participant
            .saga
            .saga_state_for_type("order_lifecycle", saga_id)
            .is_some()
    );

    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::SagaQuarantined {
            context: DeterministicContextBuilder::default()
                .with_saga_id(saga_id.get())
                .build(),
            reason: "panic".into(),
            step: "risk_check".into(),
            participant_id: "risk_check".into(),
        },
        |_| {},
    );

    assert!(participant.is_terminal_saga_latched_for_type("order_lifecycle", saga_id));
    assert!(
        participant
            .saga
            .saga_state_for_type("order_lifecycle", saga_id)
            .is_some(),
        "quarantine retains evidence"
    );

    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::StepCompleted {
            context: DeterministicContextBuilder::default()
                .with_saga_id(saga_id.get())
                .with_step_name("positions_check")
                .build(),
            output: vec![1],
            saga_input: vec![1],
            compensation_available: false,
            has_declared_effect: false,
        },
        |_| {},
    );

    assert_eq!(
        participant.executed, 1,
        "post-quarantine replay should be ignored once the saga is terminal-latched"
    );
}

#[test]
fn perf01_live_compensation_atomic_fast_path_and_concurrent_rejection_fallback() {
    use crate::{
        SagaChoreographyBus, SagaWorkflowContract, SagaWorkflowStepContract, TerminalPolicy,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    struct CountingStore {
        inner: InMemoryParticipantStore,
        reads: AtomicUsize,
        atomic_batches: AtomicUsize,
        simulate_concurrent_rejection_once: AtomicUsize,
        quarantine_on_conflict: Mutex<Option<SagaChoreographyBus>>,
    }
    impl ParticipantStore for CountingStore {
        fn read_for_saga_type(
            &self,
            st: &str,
            id: SagaId,
        ) -> Result<Vec<JournalEntry>, crate::JournalError> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.inner.read_for_saga_type(st, id)
        }
        fn list_sagas(&self) -> Result<Vec<SagaId>, crate::JournalError> {
            self.inner.list_sagas()
        }
        fn prune_for_saga_type(&self, st: &str, id: SagaId) -> Result<(), crate::JournalError> {
            self.inner.prune_for_saga_type(st, id)
        }
        fn check_and_mark_for_run(
            &self,
            c: &SagaContext,
            key: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.check_and_mark_for_run(c, key)
        }
        fn is_processed_for_run(
            &self,
            c: &SagaContext,
            key: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.is_processed_for_run(c, key)
        }
        fn remove_processed_for_run(
            &self,
            c: &SagaContext,
            key: &str,
        ) -> Result<(), crate::JournalError> {
            self.inner.remove_processed_for_run(c, key)
        }
        fn append_for_run(
            &self,
            c: &SagaContext,
            ev: ParticipantEvent,
        ) -> Result<u64, crate::JournalError> {
            self.inner.append_for_run(c, ev)
        }
        fn append_batch_for_run(
            &self,
            c: &SagaContext,
            evs: Vec<ParticipantEvent>,
        ) -> Result<Vec<u64>, crate::JournalError> {
            self.inner.append_batch_for_run(c, evs)
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            c: &SagaContext,
            expected_last_seq: Option<u64>,
            evs: Vec<ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, crate::JournalError> {
            self.atomic_batches.fetch_add(1, Ordering::Relaxed);
            if self
                .simulate_concurrent_rejection_once
                .swap(0, Ordering::Relaxed)
                == 1
            {
                let _ = self.inner.append_for_run(
                    c,
                    ParticipantEvent::StepExecutionFailed {
                        error: "concurrent reject".into(),
                        requires_compensation: false,
                        failed_at_millis: 99,
                    },
                );
            }
            let quarantine_bus = self.quarantine_on_conflict.lock().unwrap().take();
            if let Some(bus) = quarantine_bus {
                bus.publish_strict(SagaChoreographyEvent::SagaQuarantined {
                    context: c.next_step_unchecked("create_order"),
                    reason: "sibling outcome uncertain".into(),
                    step: "create_order".into(),
                    participant_id: "create_order".into(),
                })
                .unwrap();
            }
            self.inner
                .append_batch_for_run_if_unchanged(c, expected_last_seq, evs)
        }
        fn admit_and_record_intent(
            &self,
            c: &SagaContext,
            k: &str,
            t: &str,
        ) -> Result<StoreAdmission, crate::JournalError> {
            self.inner.admit_and_record_intent(c, k, t)
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, crate::JournalError> {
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
    struct CountingParticipant {
        saga: SagaParticipantSupport<Arc<CountingStore>>,
        compensations: usize,
    }
    impl HasSagaParticipantSupport for CountingParticipant {
        type Store = Arc<CountingStore>;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for CountingParticipant {
        fn step_name(&self) -> &str {
            "risk_check"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["order_lifecycle"]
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
            self.compensations += 1;
            Ok(CompensationOutput::Completed)
        }
    }

    let store = Arc::new(CountingStore {
        inner: InMemoryParticipantStore::new(),
        reads: AtomicUsize::new(0),
        atomic_batches: AtomicUsize::new(0),
        simulate_concurrent_rejection_once: AtomicUsize::new(0),
        quarantine_on_conflict: Mutex::new(None),
    });
    let mut p = CountingParticipant {
        saga: SagaParticipantSupport::new(Arc::clone(&store)),
        compensations: 0,
    };
    let started = started_event();
    let ctx = started.context().clone();
    handle_saga_event_with_emit(&mut p, started, |_| {});
    store.reads.store(0, Ordering::Relaxed);
    let comp = SagaChoreographyEvent::CompensationRequested {
        context: ctx.clone(),
        failed_step: "downstream".into(),
        reason: "boom".into(),
        failure: crate::SagaFailureDetails {
            step_name: "downstream".into(),
            participant_id: "downstream".into(),
            error_code: None,
            error_message: "boom".into(),
            at_millis: 1,
        },
        steps_to_compensate: vec!["risk_check".into()],
    };
    handle_saga_event_with_emit(&mut p, comp, |_| {});
    assert_eq!(
        store.reads.load(Ordering::Relaxed),
        1,
        "single read, zero re-reads"
    );
    assert_eq!(store.atomic_batches.load(Ordering::Relaxed), 1);
    assert_eq!(p.compensations, 1);

    // Concurrent StepExecutionFailed(false) triggers conflict fallback and blocks undo.
    let mut ctx2 = ctx;
    ctx2.saga_id = SagaId::new(2);
    let now = p.now_millis();
    let accepted_ev = crate::SagaStateExt::accept_step(
        &mut p,
        ctx2.clone(),
        "risk_check".into(),
        crate::StepExecutionId::new("acc"),
        crate::AcceptedStepPolicy {
            idle_timeout: std::time::Duration::from_secs(60),
            hard_timeout: std::time::Duration::from_secs(120),
            timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
        },
        vec![1],
        vec![9],
        now,
    )
    .unwrap();
    let _ = accepted_ev;
    store
        .simulate_concurrent_rejection_once
        .store(1, Ordering::Relaxed);
    let comp2 = SagaChoreographyEvent::CompensationRequested {
        context: ctx2,
        failed_step: "downstream".into(),
        reason: "boom".into(),
        failure: crate::SagaFailureDetails {
            step_name: "downstream".into(),
            participant_id: "downstream".into(),
            error_code: None,
            error_message: "boom".into(),
            at_millis: 2,
        },
        steps_to_compensate: vec!["risk_check".into()],
    };
    let mut emitted = Vec::new();
    handle_saga_event_with_emit(&mut p, comp2, |e| emitted.push(e));
    assert_eq!(
        p.compensations, 1,
        "concurrent rejection must prevent running undo"
    );
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::CompensationCompleted { .. }))
    );

    struct ManagedOrder;
    impl SagaWorkflowContract for ManagedOrder {
        fn saga_type() -> &'static str {
            "order_lifecycle"
        }

        fn first_step() -> &'static str {
            "risk_check"
        }

        fn steps() -> &'static [SagaWorkflowStepContract] {
            &[
                SagaWorkflowStepContract {
                    step_name: "risk_check",
                    participant_id: "risk_check",
                    depends_on: DependencySpec::OnSagaStart,
                },
                SagaWorkflowStepContract {
                    step_name: "create_order",
                    participant_id: "create_order",
                    depends_on: DependencySpec::After("risk_check"),
                },
            ]
        }

        fn terminal_policy() -> TerminalPolicy {
            TerminalPolicy::order_lifecycle_default()
        }
    }
    let bus = SagaChoreographyBus::new();
    bus.register_workflow_contract_provider::<ManagedOrder>()
        .unwrap();
    for step in ManagedOrder::steps() {
        bus.subscribe_workflow_step_fn(ManagedOrder::saga_type(), step.step_name, |_| true)
            .unwrap();
    }
    bus.attach_terminal_resolver_for_contract::<ManagedOrder>("compensation-conflict")
        .unwrap();
    p.saga.attach_bus(bus.clone()).unwrap();
    let now = SagaContext::now_millis();
    let managed = DeterministicContextBuilder::default()
        .with_saga_id(3)
        .with_started_at_millis(now)
        .with_event_at_millis(now)
        .build();
    let start = SagaChoreographyEvent::SagaStarted {
        context: managed.clone(),
        payload: vec![7],
    };
    let (tx, rx) = std::sync::mpsc::channel();
    bus.subscribe_checked_fn(ManagedOrder::saga_type(), move |event| {
        if matches!(event, SagaChoreographyEvent::CompensationRequested { .. }) {
            tx.send(event.clone()).unwrap();
        }
        true
    })
    .unwrap();
    bus.publish_strict(start.clone()).unwrap();
    crate::SagaIngress::sync_participant(&mut p, start).apply();
    bus.publish_strict(SagaChoreographyEvent::step_failed_default(
        managed.next_step_unchecked("create_order"),
        "declined".into(),
        false,
    ))
    .unwrap();
    let request = rx.recv_timeout(std::time::Duration::from_secs(4)).unwrap();
    bus.check_compensation_step(&managed).unwrap();
    let previous_batches = store.atomic_batches.load(Ordering::Relaxed);
    store
        .simulate_concurrent_rejection_once
        .store(1, Ordering::Relaxed);
    *store.quarantine_on_conflict.lock().unwrap() = Some(bus);
    emitted.clear();
    handle_saga_event_with_emit(&mut p, request, |event| emitted.push(event));

    assert_eq!(
        store.atomic_batches.load(Ordering::Relaxed),
        previous_batches + 1
    );
    assert_eq!(p.compensations, 1);
    assert!(emitted.is_empty());
    let entries = store
        .read_for_saga_type(managed.saga_type(), managed.saga_id)
        .unwrap();
    assert!(!entries.iter().any(|entry| matches!(
        entry.event,
        ParticipantEvent::CompensationRequestRecorded { .. }
            | ParticipantEvent::CompensationStarted { .. }
    )));
}

#[test]
fn pb04_2_and_pb08_2_admit_quarantine_existing_and_drop_untouched_marker() {
    let mut p = TestParticipant::default();
    let ctx_untouched = DeterministicContextBuilder::default()
        .with_saga_id(50)
        .build();
    p.saga_support_mut().record_saga_run_start_for_type(
        &ctx_untouched.saga_type,
        ctx_untouched.saga_id,
        ctx_untouched.saga_started_at_millis,
    );
    handle_saga_event_with_emit(
        &mut p,
        SagaChoreographyEvent::SagaCompleted {
            context: ctx_untouched.clone(),
        },
        |_| {},
    );
    assert_eq!(
        p.saga
            .run_started_at_for_type(&ctx_untouched.saga_type, ctx_untouched.saga_id),
        None
    );

    // Quarantined R1 + already-started R2 -> R2's event emits & latches quarantine.
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(51)
        .build();
    let mut r2 = r1.clone();
    r2.saga_started_at_millis += 10;
    p.record_batch_for_run_strict(
        &r1,
        vec![
            ParticipantEvent::ParticipantRunRecorded {
                saga_type: r1.saga_type.clone(),
                saga_started_at_millis: r1.saga_started_at_millis,
                recorded_at_millis: 1,
            },
            ParticipantEvent::Quarantined {
                reason: "old boom".into(),
                quarantined_at_millis: 2,
            },
        ],
    )
    .unwrap();
    p.record_event_for_run_strict(
        &r2,
        ParticipantEvent::ParticipantRunRecorded {
            saga_type: r2.saga_type.clone(),
            saga_started_at_millis: r2.saga_started_at_millis,
            recorded_at_millis: 3,
        },
    )
    .unwrap();
    let mut emitted = Vec::new();
    handle_saga_event_with_emit(
        &mut p,
        SagaChoreographyEvent::SagaCompleted {
            context: r2.clone(),
        },
        |e| emitted.push(e),
    );
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. }))
    );
    assert!(p.is_terminal_saga_latched_for_type(&r2.saga_type, r2.saga_id));
}

#[test]
fn effect_outcome_failure_retains_effect_reconciliation_evidence() {
    struct EffectFailStore {
        inner: InMemoryParticipantStore,
    }
    impl ParticipantStore for EffectFailStore {
        fn list_sagas(&self) -> Result<Vec<SagaId>, crate::JournalError> {
            self.inner.list_sagas()
        }
        fn prune_for_saga_type(&self, st: &str, id: SagaId) -> Result<(), crate::JournalError> {
            self.inner.prune_for_saga_type(st, id)
        }
        fn check_and_mark_for_run(
            &self,
            c: &SagaContext,
            key: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.check_and_mark_for_run(c, key)
        }
        fn is_processed_for_run(
            &self,
            c: &SagaContext,
            key: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.is_processed_for_run(c, key)
        }
        fn remove_processed_for_run(
            &self,
            c: &SagaContext,
            key: &str,
        ) -> Result<(), crate::JournalError> {
            self.inner.remove_processed_for_run(c, key)
        }
        fn append_batch_for_run(
            &self,
            c: &SagaContext,
            events: Vec<ParticipantEvent>,
        ) -> Result<Vec<u64>, crate::JournalError> {
            self.inner.append_batch_for_run(c, events)
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            c: &SagaContext,
            expected_last_seq: Option<u64>,
            events: Vec<ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, crate::JournalError> {
            self.inner
                .append_batch_for_run_if_unchanged(c, expected_last_seq, events)
        }
        fn admit_and_record_intent(
            &self,
            c: &SagaContext,
            key: &str,
            trigger: &str,
        ) -> Result<StoreAdmission, crate::JournalError> {
            self.inner.admit_and_record_intent(c, key, trigger)
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, crate::JournalError> {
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
        fn append_for_run(
            &self,
            c: &SagaContext,
            event: ParticipantEvent,
        ) -> Result<u64, crate::JournalError> {
            if matches!(
                event,
                ParticipantEvent::ParticipantForwardOutcomeRecorded { .. }
            ) {
                return Err(crate::JournalError::Storage("proof write failed".into()));
            }
            self.inner.append_for_run(c, event)
        }
        fn read_for_saga_type(
            &self,
            saga_type: &str,
            saga_id: SagaId,
        ) -> Result<Vec<JournalEntry>, crate::JournalError> {
            self.inner.read_for_saga_type(saga_type, saga_id)
        }
    }
    struct EffectParticipant {
        saga: SagaParticipantSupport<EffectFailStore>,
    }
    impl HasSagaParticipantSupport for EffectParticipant {
        type Store = EffectFailStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for EffectParticipant {
        fn step_name(&self) -> &str {
            "charge_card"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["order_lifecycle"]
        }
        fn execute_step(&mut self, _: &SagaContext, _: &[u8]) -> Result<StepOutput, StepError> {
            Ok(StepOutput::CompletedWithEffect {
                output: vec![1, 2],
                compensation_data: vec![3, 4],
                effect: "stripe_charge".into(),
            })
        }
        fn compensate_step(
            &mut self,
            _: &SagaContext,
            _: &[u8],
        ) -> Result<CompensationOutput, CompensationError> {
            Ok(CompensationOutput::Completed)
        }
        fn dispatch_effect(
            &mut self,
            _: &EffectDispatchRequest<'_>,
        ) -> Result<EffectDispatchOutcome, EffectDispatchError> {
            Ok(EffectDispatchOutcome::Durable {
                receipt: "rcpt_123".into(),
            })
        }
    }
    let mut p = EffectParticipant {
        saga: SagaParticipantSupport::new(EffectFailStore {
            inner: InMemoryParticipantStore::new(),
        }),
    };
    let mut emitted = Vec::new();
    handle_saga_event_with_emit(&mut p, started_event(), |e| emitted.push(e));
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. }))
    );
    let entries = p
        .saga
        .store
        .read_for_saga_type("order_lifecycle", SagaId::new(1))
        .unwrap();
    assert!(entries.iter().any(|entry| matches!(
        &entry.event,
        ParticipantEvent::ParticipantEffectReconciliationEvidence { context, effect, receipt, .. }
            if context.step_name.as_ref() == "charge_card"
                && effect.as_deref() == Some("stripe_charge")
                && receipt.as_deref() == Some("rcpt_123")
    )));
}

#[test]
fn wave2a_pb08a_clean_rejection_ignores_duplicate_trigger() {
    let mut participant = TestParticipant {
        execute_mode: ExecuteMode::TerminalFail,
        ..TestParticipant::default()
    };
    let started = started_event();
    let mut first_emitted = Vec::new();
    handle_saga_event_with_emit(&mut participant, started.clone(), |e| first_emitted.push(e));
    assert!(first_emitted.iter().any(|e| matches!(
        e,
        SagaChoreographyEvent::StepFailed {
            requires_compensation: false,
            ..
        }
    )));

    let mut dup_emitted = Vec::new();
    handle_saga_event_with_emit(&mut participant, started, |e| dup_emitted.push(e));
    assert!(
        dup_emitted.is_empty(),
        "duplicate trigger after clean non-compensable failure must be ignored, got {dup_emitted:?}"
    );
    assert!(
        !participant
            .saga
            .is_terminal_latched_for_type("order_lifecycle", SagaId::new(1))
    );
}

#[test]
fn wave2a_pb08b_build_quarantine_batch_preserves_completed_tombstone() {
    let ctx = DeterministicContextBuilder::default()
        .with_saga_id(77)
        .with_saga_type("order_lifecycle")
        .with_step_name("charge")
        .build();
    let entries = vec![
        JournalEntry {
            sequence: 1,
            recorded_at_millis: 100,
            event: ParticipantEvent::ParticipantRunRecorded {
                saga_type: ctx.saga_type.clone(),
                saga_started_at_millis: ctx.saga_started_at_millis,
                recorded_at_millis: 100,
            },
        },
        JournalEntry {
            sequence: 2,
            recorded_at_millis: 101,
            event: ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: ctx.saga_type.clone(),
                saga_started_at_millis: ctx.saga_started_at_millis,
                outcome: ParticipantTerminalKind::Completed,
                reason: "done".into(),
                recorded_at_millis: 101,
            },
        },
    ];
    let analysis = analyze_entries(&entries, Some(&ctx));
    let batch =
        build_quarantine_batch_from_analysis(Some(&analysis), &ctx, "late panic", 102, true, false);
    assert!(
        batch.is_empty(),
        "Completed tombstone must not be overwritten"
    );
}

struct ToggleFailStore {
    inner: InMemoryParticipantStore,
    fail: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl ParticipantStore for ToggleFailStore {
    fn append_for_run(
        &self,
        c: &SagaContext,
        e: ParticipantEvent,
    ) -> Result<u64, crate::JournalError> {
        if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(crate::JournalError::Storage("store unavailable".into()));
        }
        self.inner.append_for_run(c, e)
    }
    fn append_batch_for_run(
        &self,
        c: &SagaContext,
        e: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, crate::JournalError> {
        if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(crate::JournalError::Storage("store unavailable".into()));
        }
        self.inner.append_batch_for_run(c, e)
    }
    fn append_batch_for_run_if_unchanged(
        &self,
        c: &SagaContext,
        expected_last_seq: Option<u64>,
        e: Vec<ParticipantEvent>,
    ) -> Result<Option<Vec<u64>>, crate::JournalError> {
        if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(crate::JournalError::Storage("store unavailable".into()));
        }
        self.inner
            .append_batch_for_run_if_unchanged(c, expected_last_seq, e)
    }
    fn read_for_saga_type(
        &self,
        t: &str,
        id: SagaId,
    ) -> Result<Vec<JournalEntry>, crate::JournalError> {
        if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(crate::JournalError::Storage("store unavailable".into()));
        }
        self.inner.read_for_saga_type(t, id)
    }
    fn prune_for_saga_type(&self, t: &str, id: SagaId) -> Result<(), crate::JournalError> {
        self.inner.prune_for_saga_type(t, id)
    }
    fn check_and_mark_for_run(
        &self,
        c: &SagaContext,
        k: &str,
    ) -> Result<bool, crate::JournalError> {
        self.inner.check_and_mark_for_run(c, k)
    }
    fn is_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<bool, crate::JournalError> {
        self.inner.is_processed_for_run(c, k)
    }
    fn mark_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<(), crate::JournalError> {
        self.inner.mark_processed_for_run(c, k)
    }
    fn remove_processed_for_run(
        &self,
        c: &SagaContext,
        k: &str,
    ) -> Result<(), crate::JournalError> {
        self.inner.remove_processed_for_run(c, k)
    }
    fn list_sagas(&self) -> Result<Vec<SagaId>, crate::JournalError> {
        self.inner.list_sagas()
    }
    fn admit_and_record_intent(
        &self,
        c: &SagaContext,
        k: &str,
        t: &str,
    ) -> Result<StoreAdmission, crate::JournalError> {
        self.inner.admit_and_record_intent(c, k, t)
    }
    fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, crate::JournalError> {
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

struct ToggleTestParticipant {
    saga: SagaParticipantSupport<ToggleFailStore>,
    fail: std::sync::Arc<std::sync::atomic::AtomicBool>,
    compensation_error: Option<CompensationError>,
    quarantined_hooks: usize,
}

impl HasSagaParticipantSupport for ToggleTestParticipant {
    type Store = ToggleFailStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for ToggleTestParticipant {
    fn step_name(&self) -> &str {
        "risk_check"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["order_lifecycle"]
    }
    fn execute_step(
        &mut self,
        _context: &SagaContext,
        _input: &[u8],
    ) -> Result<StepOutput, StepError> {
        Ok(StepOutput::Completed {
            output: vec![1, 2, 3],
            compensation_data: vec![9],
        })
    }
    fn compensate_step(
        &mut self,
        _context: &SagaContext,
        _compensation_data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        if let Some(err) = self.compensation_error.clone() {
            return Err(err);
        }
        Ok(CompensationOutput::Completed)
    }
    fn on_quarantined(&mut self, _context: &SagaContext, _reason: &str) {
        self.quarantined_hooks += 1;
    }
}

impl ToggleTestParticipant {
    fn new(compensation_error: Option<CompensationError>) -> Self {
        let fail = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        Self {
            saga: SagaParticipantSupport::new(ToggleFailStore {
                inner: InMemoryParticipantStore::new(),
                fail: std::sync::Arc::clone(&fail),
            }),
            fail,
            compensation_error,
            quarantined_hooks: 0,
        }
    }
}

#[test]
fn round1_admit_event_retry_failure_preserves_run1_fence_and_calls_on_quarantined() {
    let mut participant = ToggleTestParticipant::new(None);
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(501)
        .with_saga_type("order_lifecycle")
        .with_started_at_millis(100)
        .build();
    let r2 = DeterministicContextBuilder::default()
        .with_saga_id(501)
        .with_saga_type("order_lifecycle")
        .with_started_at_millis(200)
        .build();
    participant
        .fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    participant
        .saga
        .ensure_run_state(&r1.saga_type, r1.saga_id)
        .record_unpersisted_fence(r1.clone(), "r1 original fence".into(), 101, false);

    let mut emitted = Vec::new();
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::SagaStarted {
            context: r2,
            payload: vec![1],
        },
        |e| emitted.push(e),
    );
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. }))
    );
    let fence = participant
        .saga
        .run_state("order_lifecycle", r1.saga_id)
        .and_then(|r| r.earliest_unpersisted_fence())
        .expect("r1 fence must stay intact");
    assert_eq!(fence.context.saga_started_at_millis, 100);
    assert_eq!(fence.reason.as_ref(), "r1 original fence");
    assert_eq!(
        participant.quarantined_hooks, 1,
        "admit_event quarantine must invoke on_quarantined"
    );
}

#[test]
fn round1_fail_compensation_ambiguous_sets_unpersisted_fence_on_store_failure() {
    let mut participant = ToggleTestParticipant::new(Some(CompensationError::Ambiguous {
        reason: "maybe refunded".into(),
    }));
    let mut emitted = Vec::new();
    handle_saga_event_with_emit(&mut participant, started_event(), |e| emitted.push(e));
    let ctx = started_event().context().clone();
    participant
        .fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let mut comp_emitted = Vec::new();
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::CompensationRequested {
            context: ctx.clone(),
            failed_step: "downstream".into(),
            reason: "boom".into(),
            failure: SagaFailureDetails::new("downstream", "downstream", None, "boom", 10),
            steps_to_compensate: vec!["risk_check".into()],
        },
        |e| comp_emitted.push(e),
    );
    let fence = participant
        .saga
        .run_state(&ctx.saga_type, ctx.saga_id)
        .and_then(|r| r.earliest_unpersisted_fence())
        .expect(
            "ambiguous compensation with store failure must latch unpersisted_quarantine_fence",
        );
    assert_eq!(
        fence.context.saga_started_at_millis,
        ctx.saga_started_at_millis
    );
    // Also exercise fail_compensation directly with write-only failure so admit_event read succeeds.
    let mut participant2 = TestParticipant {
        compensation_error: Some(CompensationError::Ambiguous {
            reason: "maybe refunded".into(),
        }),
        ..TestParticipant::default()
    };
    let mut e2 = Vec::new();
    let ev2 = SagaChoreographyEvent::SagaStarted {
        context: DeterministicContextBuilder::default()
            .with_saga_id(502)
            .with_saga_type("order_lifecycle")
            .build(),
        payload: vec![7],
    };
    let ctx2 = ev2.context().clone();
    handle_saga_event_with_emit(&mut participant2, ev2, |e| e2.push(e));
    struct AppendFailStore(InMemoryParticipantStore);
    impl ParticipantStore for AppendFailStore {
        fn append_for_run(
            &self,
            _: &SagaContext,
            _: ParticipantEvent,
        ) -> Result<u64, crate::JournalError> {
            Err(crate::JournalError::Storage("write failed".into()))
        }
        fn append_batch_for_run(
            &self,
            _: &SagaContext,
            _: Vec<ParticipantEvent>,
        ) -> Result<Vec<u64>, crate::JournalError> {
            Err(crate::JournalError::Storage("write failed".into()))
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            _: &SagaContext,
            _: Option<u64>,
            _: Vec<ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, crate::JournalError> {
            Err(crate::JournalError::Storage("write failed".into()))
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
        ) -> Result<StoreAdmission, crate::JournalError> {
            self.0.admit_and_record_intent(c, k, t)
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, crate::JournalError> {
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
    struct DirectActor(SagaParticipantSupport<AppendFailStore>);
    impl HasSagaParticipantSupport for DirectActor {
        type Store = AppendFailStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.0
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.0
        }
    }
    let mut direct = DirectActor(SagaParticipantSupport::new(AppendFailStore(
        InMemoryParticipantStore::new(),
    )));
    let who = Who::from_parts("risk_check", "risk_check".into());
    let mut out = Vec::new();
    let notif = fail_compensation(
        &mut direct,
        &who,
        &ctx2,
        CompensationError::Ambiguous {
            reason: "maybe refunded".into(),
        },
        200,
        &mut |e| out.push(e),
    );
    assert!(matches!(notif, Notification::Quarantined(_)));
    let direct_fence = direct
        .0
        .run_state(&ctx2.saga_type, ctx2.saga_id)
        .and_then(|r| r.earliest_unpersisted_fence())
        .expect(
            "fail_compensation ambiguous on write outage must latch unpersisted_quarantine_fence",
        );
    assert_eq!(direct_fence.reason.as_ref(), "maybe refunded");
}

#[test]
fn round1_begin_step_quarantine_invokes_on_quarantined() {
    let mut participant = TestParticipant::default();
    let ev = started_event();
    let ctx = ev.context().clone();
    // Seed forward execution marker so begin_step quarantines on duplicate forward intent.
    participant.admit_participant_event_strict(&ctx).unwrap();
    participant
        .record_event_for_run_strict(
            &ctx,
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 10,
            },
        )
        .unwrap();
    let mut emitted = Vec::new();
    handle_saga_event_with_emit(&mut participant, ev, |e| emitted.push(e));
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. }))
    );
    assert_eq!(
        participant.quarantined_hooks, 1,
        "begin_step quarantine must invoke on_quarantined"
    );
}

#[test]
fn round2_build_quarantine_batch_uses_active_open_run_not_runs_last() {
    let r1 = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(501)
        .with_started_at_millis(100)
        .build();
    let r2 = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(501)
        .with_started_at_millis(200)
        .build();
    // r2 recorded first, then r1 interleaved and closed -> active_open_run is r2, runs.last() is r1.
    let entries = vec![
        JournalEntry {
            sequence: 1,
            recorded_at_millis: 200,
            event: ParticipantEvent::ParticipantRunRecorded {
                saga_type: r2.saga_type.clone(),
                saga_started_at_millis: 200,
                recorded_at_millis: 200,
            },
        },
        JournalEntry {
            sequence: 2,
            recorded_at_millis: 201,
            event: ParticipantEvent::ParticipantRunRecorded {
                saga_type: r1.saga_type.clone(),
                saga_started_at_millis: 100,
                recorded_at_millis: 201,
            },
        },
        JournalEntry {
            sequence: 3,
            recorded_at_millis: 202,
            event: ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: r1.saga_type.clone(),
                saga_started_at_millis: 100,
                outcome: ParticipantTerminalKind::Completed,
                reason: "r1 done".into(),
                recorded_at_millis: 202,
            },
        },
    ];
    let analysis = analyze_entries(&entries, Some(&r2));
    let batch =
        build_quarantine_batch_from_analysis(Some(&analysis), &r2, "boom", 205, true, false);
    assert!(
        !matches!(
            batch.first(),
            Some(ParticipantEvent::ParticipantRunRecorded { .. })
        ),
        "r2 is the active_open_run so no redundant header should be prepended: {batch:?}"
    );
}

#[test]
fn round2_quarantine_run_normalizes_reserved_step_name() {
    let mut participant = TestParticipant::default();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(502)
        .with_step_name(crate::TERMINAL_RESOLVER_STEP)
        .with_started_at_millis(100)
        .build();
    let who = Who::from_parts("risk_check", "risk_check".into());
    let mut emitted = Vec::new();
    assert!(quarantine_run(
        &mut participant,
        &who,
        &ctx,
        None,
        None,
        "boom".into(),
        101,
        &mut |e| emitted.push(e),
    ));
    match emitted.as_slice() {
        [SagaChoreographyEvent::SagaQuarantined { context, step, .. }] => {
            assert_eq!(context.step_name.as_ref(), "risk_check");
            assert_eq!(step.as_ref(), "risk_check");
        }
        other => panic!("expected normalized SagaQuarantined, got {other:?}"),
    }
}

#[test]
fn round2_commit_terminal_saga_completed_with_unresolved_work_emits_quarantine() {
    let mut participant = TestParticipant::default();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(503)
        .with_step_name(crate::TERMINAL_RESOLVER_STEP)
        .with_started_at_millis(100)
        .build();
    participant.admit_participant_event_strict(&ctx).unwrap();
    participant
        .record_event_for_run_strict(
            &ctx,
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 101,
            },
        )
        .unwrap();
    let mut emitted = Vec::new();
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::SagaCompleted {
            context: ctx.clone(),
        },
        |e| emitted.push(e),
    );
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { context, .. } if context.step_name.as_ref() == "risk_check")),
        "SagaCompleted on unresolved run must emit normalized SagaQuarantined, got {emitted:?}"
    );
    assert_eq!(participant.quarantined_hooks, 1);
}

#[test]
fn round2_duplicate_saga_quarantined_replay_does_not_double_fire() {
    let mut participant = TestParticipant::default();
    let ctx = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(504)
        .with_started_at_millis(100)
        .build();
    let q_ev = SagaChoreographyEvent::SagaQuarantined {
        context: ctx.clone(),
        reason: "boom".into(),
        step: "risk_check".into(),
        participant_id: "risk_check".into(),
    };
    let who = Who::from_parts("risk_check", "risk_check".into());
    let first = handle_sync_step_core(
        &mut participant,
        &SelfSyncParticipant,
        q_ev.clone(),
        |_| {},
        publish_start,
    );
    assert!(first);
    assert_eq!(participant.quarantined_hooks, 1);
    let second = handle_sync_step_core(
        &mut participant,
        &SelfSyncParticipant,
        q_ev,
        |_| {},
        publish_start,
    );
    assert!(!second, "duplicate SagaQuarantined replay must not re-fire");
    assert_eq!(participant.quarantined_hooks, 1);
    let _ = who;
}

#[test]
fn round2_saga_quarantined_ingress_latches_fence_on_high_water_and_read_and_write_errors() {
    struct FailStore {
        inner: InMemoryParticipantStore,
        fail_read: bool,
        fail_write: bool,
    }
    impl ParticipantStore for FailStore {
        fn append_for_run(
            &self,
            c: &SagaContext,
            e: ParticipantEvent,
        ) -> Result<u64, crate::JournalError> {
            if self.fail_write {
                return Err(crate::JournalError::Storage("write down".into()));
            }
            self.inner.append_for_run(c, e)
        }
        fn append_batch_for_run(
            &self,
            c: &SagaContext,
            e: Vec<ParticipantEvent>,
        ) -> Result<Vec<u64>, crate::JournalError> {
            if self.fail_write {
                return Err(crate::JournalError::Storage("write down".into()));
            }
            self.inner.append_batch_for_run(c, e)
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            c: &SagaContext,
            expected_last_seq: Option<u64>,
            e: Vec<ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, crate::JournalError> {
            if self.fail_write {
                return Err(crate::JournalError::Storage("write down".into()));
            }
            self.inner
                .append_batch_for_run_if_unchanged(c, expected_last_seq, e)
        }
        fn read_for_saga_type(
            &self,
            t: &str,
            id: SagaId,
        ) -> Result<Vec<JournalEntry>, crate::JournalError> {
            if self.fail_read {
                return Err(crate::JournalError::Storage("read down".into()));
            }
            self.inner.read_for_saga_type(t, id)
        }
        fn prune_for_saga_type(&self, t: &str, id: SagaId) -> Result<(), crate::JournalError> {
            self.inner.prune_for_saga_type(t, id)
        }
        fn check_and_mark_for_run(
            &self,
            c: &SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.check_and_mark_for_run(c, k)
        }
        fn is_processed_for_run(
            &self,
            c: &SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.is_processed_for_run(c, k)
        }
        fn mark_processed_for_run(
            &self,
            c: &SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.inner.mark_processed_for_run(c, k)
        }
        fn remove_processed_for_run(
            &self,
            c: &SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.inner.remove_processed_for_run(c, k)
        }
        fn list_sagas(&self) -> Result<Vec<SagaId>, crate::JournalError> {
            self.inner.list_sagas()
        }
        fn admit_and_record_intent(
            &self,
            c: &SagaContext,
            k: &str,
            t: &str,
        ) -> Result<StoreAdmission, crate::JournalError> {
            self.inner.admit_and_record_intent(c, k, t)
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, crate::JournalError> {
            self.inner.unresolved_saga_ids()
        }
        fn compact_terminal_detail(&self, l: usize) -> Result<usize, crate::JournalError> {
            self.inner.compact_terminal_detail(l)
        }
        fn prune_resolved_before(&self, c: u64, l: usize) -> Result<usize, crate::JournalError> {
            self.inner.prune_resolved_before(c, l)
        }
        fn max_run_start_millis(&self) -> Result<u64, crate::JournalError> {
            self.inner.max_run_start_millis()
        }
    }
    struct Actor {
        saga: SagaParticipantSupport<FailStore>,
        q_hooks: usize,
    }
    impl HasSagaParticipantSupport for Actor {
        type Store = FailStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for Actor {
        fn step_name(&self) -> &str {
            "risk_check"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["order_lifecycle"]
        }
        fn execute_step(&mut self, _: &SagaContext, _: &[u8]) -> Result<StepOutput, StepError> {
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
        fn on_quarantined(&mut self, _: &SagaContext, _: &str) {
            self.q_hooks += 1;
        }
    }

    let ctx = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(505)
        .with_started_at_millis(100)
        .build();
    let q_ev = SagaChoreographyEvent::SagaQuarantined {
        context: ctx.clone(),
        reason: "remote q".into(),
        step: "other".into(),
        participant_id: "other".into(),
    };

    // High-water unhealthy.
    let mut a_hw = Actor {
        saga: SagaParticipantSupport::new(FailStore {
            inner: InMemoryParticipantStore::new(),
            fail_read: false,
            fail_write: false,
        }),
        q_hooks: 0,
    };
    a_hw.saga.high_water_error = Some("hw err".into());
    let mut emitted = Vec::new();
    handle_saga_event_with_emit(&mut a_hw, q_ev.clone(), |e| emitted.push(e));
    assert!(
        a_hw.saga
            .has_unpersisted_quarantine_for_type(&ctx.saga_type, ctx.saga_id)
    );
    assert!(emitted.is_empty(), "must not re-emit SagaQuarantined");
    assert_eq!(a_hw.q_hooks, 1);

    // Read error.
    let mut a_rd = Actor {
        saga: SagaParticipantSupport::new(FailStore {
            inner: InMemoryParticipantStore::new(),
            fail_read: true,
            fail_write: false,
        }),
        q_hooks: 0,
    };
    let mut emitted = Vec::new();
    handle_saga_event_with_emit(&mut a_rd, q_ev.clone(), |e| emitted.push(e));
    assert!(
        a_rd.saga
            .has_unpersisted_quarantine_for_type(&ctx.saga_type, ctx.saga_id)
    );
    assert!(emitted.is_empty());
    assert_eq!(a_rd.q_hooks, 1);

    // Write error during commit_terminal.
    let mut a_wr = Actor {
        saga: SagaParticipantSupport::new(FailStore {
            inner: InMemoryParticipantStore::new(),
            fail_read: false,
            fail_write: true,
        }),
        q_hooks: 0,
    };
    let mut emitted = Vec::new();
    let retained = handle_saga_event_core(&mut a_wr, q_ev, |e| emitted.push(e), publish_start);
    assert!(!retained);
    assert!(
        a_wr.saga
            .has_unpersisted_quarantine_for_type(&ctx.saga_type, ctx.saga_id)
    );
    assert!(emitted.is_empty());
    assert_eq!(a_wr.q_hooks, 1);

    // Also verify read error for older/completed non-quarantine event returns Ignored without emitting SagaQuarantined.
    let mut older_ctx = ctx.clone();
    older_ctx.saga_started_at_millis = 50;
    let mut a_old = Actor {
        saga: SagaParticipantSupport::new(FailStore {
            inner: InMemoryParticipantStore::new(),
            fail_read: true,
            fail_write: false,
        }),
        q_hooks: 0,
    };
    a_old
        .saga
        .ensure_run_state(&ctx.saga_type, ctx.saga_id)
        .run_started_at_millis = Some(100);
    let mut emitted = Vec::new();
    handle_saga_event_with_emit(
        &mut a_old,
        SagaChoreographyEvent::SagaFailed {
            context: older_ctx,
            reason: "old fail".into(),
            failure: None,
        },
        |e| emitted.push(e),
    );
    assert!(
        emitted.is_empty(),
        "older run during read error must be ignored"
    );

    // And older run when newer run holds unpersisted_quarantine_fence must be ignored.
    let mut a_fence = Actor {
        saga: SagaParticipantSupport::new(FailStore {
            inner: InMemoryParticipantStore::new(),
            fail_read: false,
            fail_write: false,
        }),
        q_hooks: 0,
    };
    a_fence
        .saga
        .ensure_run_state(&ctx.saga_type, ctx.saga_id)
        .record_unpersisted_fence(ctx.clone(), "newer fence".into(), 100, false);
    let mut older_ctx2 = ctx;
    older_ctx2.saga_started_at_millis = 50;
    let mut emitted = Vec::new();
    handle_saga_event_with_emit(
        &mut a_fence,
        SagaChoreographyEvent::SagaFailed {
            context: older_ctx2,
            reason: "old fail".into(),
            failure: None,
        },
        |e| emitted.push(e),
    );
    assert!(
        emitted.is_empty(),
        "older run behind newer unpersisted fence must be ignored, got {emitted:?}"
    );
}

#[test]
fn round3_authoritative_quarantine_fence_on_completed_run_persists_and_blocks_run2() {
    let mut participant = ToggleTestParticipant::new(None);
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(530)
        .with_saga_type("order_lifecycle")
        .with_started_at_millis(100)
        .build();
    let r2 = DeterministicContextBuilder::default()
        .with_saga_id(530)
        .with_saga_type("order_lifecycle")
        .with_started_at_millis(200)
        .build();

    // Run 1 is durably Completed.
    participant
        .saga
        .store
        .append_batch_for_run(
            &r1,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    recorded_at_millis: 100,
                },
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 101,
                },
            ],
        )
        .unwrap();

    // Store outage when authoritative SagaQuarantined arrives for Run 1.
    participant
        .fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let mut emitted = Vec::new();
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::SagaQuarantined {
            context: r1.clone(),
            reason: "authoritative quarantine".into(),
            step: "order_step".into(),
            participant_id: "order_step".into(),
        },
        |e| emitted.push(e),
    );
    assert!(
        participant
            .saga
            .has_unpersisted_quarantine_for_type(&r1.saga_type, r1.saga_id)
    );

    // Store recovers; Run 2 must be blocked and Run 1 must be durably Quarantined.
    participant
        .fail
        .store(false, std::sync::atomic::Ordering::Relaxed);
    emitted.clear();
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::SagaStarted {
            context: r2.clone(),
            payload: vec![2],
        },
        |e| emitted.push(e),
    );

    let entries = participant
        .saga
        .store
        .read_for_saga_type(&r1.saga_type, r1.saga_id)
        .unwrap();
    let analysis = analyze_entries(&entries, Some(&r1));
    assert_eq!(
        analysis.terminal_of(&r1).map(|(k, _)| k),
        Some(ParticipantTerminalKind::Quarantined),
        "authoritative quarantine over Completed run must persist on retry"
    );
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
        "Run 2 must be refused/quarantined behind authoritative Run 1 quarantine, got {emitted:?}"
    );
}

#[test]
fn round3_speculative_read_outage_fence_on_completed_run_clears_and_admits_run2() {
    let mut participant = ToggleTestParticipant::new(None);
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(531)
        .with_saga_type("order_lifecycle")
        .with_started_at_millis(100)
        .build();
    let r2 = DeterministicContextBuilder::default()
        .with_saga_id(531)
        .with_saga_type("order_lifecycle")
        .with_started_at_millis(200)
        .build();

    // Run 1 is durably Completed and evicted from volatile state.
    participant
        .saga
        .store
        .append_batch_for_run(
            &r1,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    recorded_at_millis: 100,
                },
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 101,
                },
            ],
        )
        .unwrap();

    // Speculative read-outage fence triggered on Run 1 during outage.
    participant
        .fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let mut emitted = Vec::new();
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::SagaStarted {
            context: r1.clone(),
            payload: vec![1],
        },
        |e| emitted.push(e),
    );
    assert!(
        participant
            .saga
            .has_unpersisted_quarantine_for_type(&r1.saga_type, r1.saga_id)
    );

    // Store recovers; Run 2 arrives and must clear the speculative fence and be admitted cleanly.
    participant
        .fail
        .store(false, std::sync::atomic::Ordering::Relaxed);
    emitted.clear();
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::SagaStarted {
            context: r2.clone(),
            payload: vec![2],
        },
        |e| emitted.push(e),
    );
    assert!(
        !participant
            .saga
            .has_unpersisted_quarantine_for_type(&r1.saga_type, r1.saga_id),
        "speculative fence on Completed Run 1 must clear once store recovers"
    );
    assert!(
        !emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
        "healthy Run 2 must NOT be quarantined when speculative Run 1 fence clears, got {emitted:?}"
    );
    let entries = participant
        .saga
        .store
        .read_for_saga_type(&r2.saga_type, r2.saga_id)
        .unwrap();
    let analysis_r1 = analyze_entries(&entries, Some(&r1));
    assert_eq!(
        analysis_r1.terminal_of(&r1).map(|(k, _)| k),
        Some(ParticipantTerminalKind::Completed),
        "Completed Run 1 must remain Completed"
    );
    let analysis_r2 = analyze_entries(&entries, Some(&r2));
    assert!(
        analysis_r2.target_has_run_record,
        "Run 2 must be durably admitted"
    );
    assert_ne!(
        analysis_r2.terminal_of(&r2).map(|(k, _)| k),
        Some(ParticipantTerminalKind::Quarantined),
        "Run 2 must NOT be quarantined"
    );
}

#[test]
fn round4_same_run_authoritative_quarantine_upgrades_speculative_fence_during_outage() {
    let mut participant = ToggleTestParticipant::new(None);
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(540)
        .with_saga_type("order_lifecycle")
        .with_started_at_millis(100)
        .build();
    let r2 = DeterministicContextBuilder::default()
        .with_saga_id(540)
        .with_saga_type("order_lifecycle")
        .with_started_at_millis(200)
        .build();
    participant
        .saga
        .store
        .append_batch_for_run(
            &r1,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    recorded_at_millis: 100,
                },
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "done".into(),
                    recorded_at_millis: 101,
                },
            ],
        )
        .unwrap();

    // Speculative R1 fence during outage.
    participant
        .fail
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut emitted = Vec::new();
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::SagaStarted {
            context: r1.clone(),
            payload: vec![1],
        },
        |e| emitted.push(e),
    );
    assert!(
        participant
            .saga
            .has_unpersisted_quarantine_for_type(&r1.saga_type, r1.saga_id)
    );

    // Same-run authoritative SagaQuarantined(R1) arrives during outage -> must upgrade speculative fence.
    emitted.clear();
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::SagaQuarantined {
            context: r1.clone(),
            reason: "authoritative R1 quarantine".into(),
            step: "order_step".into(),
            participant_id: "order_step".into(),
        },
        |e| emitted.push(e),
    );

    // Store heals; R2 arrives -> R1 must be durably Quarantined and R2 blocked.
    participant
        .fail
        .store(false, std::sync::atomic::Ordering::SeqCst);
    emitted.clear();
    handle_saga_event_with_emit(
        &mut participant,
        SagaChoreographyEvent::SagaStarted {
            context: r2.clone(),
            payload: vec![2],
        },
        |e| emitted.push(e),
    );
    let entries = participant
        .saga
        .store
        .read_for_saga_type(&r1.saga_type, r1.saga_id)
        .unwrap();
    assert_eq!(
        analyze_entries(&entries, Some(&r1))
            .terminal_of(&r1)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Quarantined),
        "upgraded R1 fence must persist Quarantined over Completed R1"
    );
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
        "R2 must be blocked behind upgraded R1 quarantine, got {emitted:?}"
    );
}

#[test]
fn round4_newer_run_quarantine_during_outage_behind_speculative_fence_persists_after_r1_clears() {
    for send_explicit_quarantine in [true, false] {
        let mut participant = ToggleTestParticipant::new(None);
        let sid = if send_explicit_quarantine { 541 } else { 542 };
        let r1 = DeterministicContextBuilder::default()
            .with_saga_id(sid)
            .with_saga_type("order_lifecycle")
            .with_started_at_millis(100)
            .build();
        let r2 = DeterministicContextBuilder::default()
            .with_saga_id(sid)
            .with_saga_type("order_lifecycle")
            .with_started_at_millis(200)
            .build();
        let r3 = DeterministicContextBuilder::default()
            .with_saga_id(sid)
            .with_saga_type("order_lifecycle")
            .with_started_at_millis(300)
            .build();
        participant
            .saga
            .store
            .append_batch_for_run(
                &r1,
                vec![
                    ParticipantEvent::ParticipantRunRecorded {
                        saga_type: r1.saga_type.clone(),
                        saga_started_at_millis: 100,
                        recorded_at_millis: 100,
                    },
                    ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: r1.saga_type.clone(),
                        saga_started_at_millis: 100,
                        outcome: ParticipantTerminalKind::Completed,
                        reason: "done".into(),
                        recorded_at_millis: 101,
                    },
                ],
            )
            .unwrap();

        // Install speculative R1 fence during outage.
        participant
            .fail
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let mut emitted = Vec::new();
        handle_saga_event_with_emit(
            &mut participant,
            SagaChoreographyEvent::SagaStarted {
                context: r1.clone(),
                payload: vec![1],
            },
            |e| emitted.push(e),
        );

        // During outage, newer run R2 triggers quarantine behind speculative R1 fence.
        emitted.clear();
        let r2_event = if send_explicit_quarantine {
            SagaChoreographyEvent::SagaQuarantined {
                context: r2.clone(),
                reason: "authoritative R2 quarantine".into(),
                step: "order_step".into(),
                participant_id: "order_step".into(),
            }
        } else {
            SagaChoreographyEvent::SagaStarted {
                context: r2.clone(),
                payload: vec![2],
            }
        };
        handle_saga_event_with_emit(&mut participant, r2_event, |e| emitted.push(e));

        // Store recovers; R3 arrives -> R1 stays Completed, R2 durably Quarantined, R2 & R3 blocked.
        participant
            .fail
            .store(false, std::sync::atomic::Ordering::SeqCst);
        emitted.clear();
        handle_saga_event_with_emit(
            &mut participant,
            SagaChoreographyEvent::SagaStarted {
                context: r3.clone(),
                payload: vec![3],
            },
            |e| emitted.push(e),
        );

        let entries = participant
            .saga
            .store
            .read_for_saga_type(&r1.saga_type, r1.saga_id)
            .unwrap();
        assert_eq!(
            analyze_entries(&entries, Some(&r1))
                .terminal_of(&r1)
                .map(|(k, _)| k),
            Some(ParticipantTerminalKind::Completed),
            "Completed R1 must remain Completed (mode={send_explicit_quarantine})"
        );
        assert_eq!(
            analyze_entries(&entries, Some(&r2))
                .terminal_of(&r2)
                .map(|(k, _)| k),
            Some(ParticipantTerminalKind::Quarantined),
            "R2 must be durably Quarantined (mode={send_explicit_quarantine})"
        );
        assert!(
            emitted
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
            "R3 must be blocked behind R2 quarantine (mode={send_explicit_quarantine}), got {emitted:?}"
        );
        assert!(matches!(
            participant.inspect_participant_event_strict(&r2).unwrap(),
            ParticipantAdmission::TerminalReplay {
                outcome: ParticipantTerminalKind::Quarantined
            }
        ));
    }
}

#[test]
fn round4_stale_saga_quarantined_during_read_outage_ignored_and_preserves_live_run2() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    struct ReadOutageStore {
        inner: InMemoryParticipantStore,
        fail_read: Arc<AtomicBool>,
    }
    impl ParticipantStore for ReadOutageStore {
        fn append_for_run(
            &self,
            c: &SagaContext,
            e: ParticipantEvent,
        ) -> Result<u64, crate::JournalError> {
            self.inner.append_for_run(c, e)
        }
        fn append_batch_for_run(
            &self,
            c: &SagaContext,
            e: Vec<ParticipantEvent>,
        ) -> Result<Vec<u64>, crate::JournalError> {
            self.inner.append_batch_for_run(c, e)
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            c: &SagaContext,
            expected: Option<u64>,
            e: Vec<ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, crate::JournalError> {
            self.inner.append_batch_for_run_if_unchanged(c, expected, e)
        }
        fn read_for_saga_type(
            &self,
            t: &str,
            id: SagaId,
        ) -> Result<Vec<JournalEntry>, crate::JournalError> {
            if self.fail_read.load(Ordering::SeqCst) {
                return Err(crate::JournalError::Storage("read outage".into()));
            }
            self.inner.read_for_saga_type(t, id)
        }
        fn prune_for_saga_type(&self, t: &str, id: SagaId) -> Result<(), crate::JournalError> {
            self.inner.prune_for_saga_type(t, id)
        }
        fn check_and_mark_for_run(
            &self,
            c: &SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.check_and_mark_for_run(c, k)
        }
        fn is_processed_for_run(
            &self,
            c: &SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.is_processed_for_run(c, k)
        }
        fn mark_processed_for_run(
            &self,
            c: &SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.inner.mark_processed_for_run(c, k)
        }
        fn remove_processed_for_run(
            &self,
            c: &SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.inner.remove_processed_for_run(c, k)
        }
        fn list_sagas(&self) -> Result<Vec<SagaId>, crate::JournalError> {
            self.inner.list_sagas()
        }
        fn admit_and_record_intent(
            &self,
            c: &SagaContext,
            k: &str,
            t: &str,
        ) -> Result<crate::StoreAdmission, crate::JournalError> {
            self.inner.admit_and_record_intent(c, k, t)
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, crate::JournalError> {
            self.inner.unresolved_saga_ids()
        }
        fn compact_terminal_detail(&self, l: usize) -> Result<usize, crate::JournalError> {
            self.inner.compact_terminal_detail(l)
        }
        fn prune_resolved_before(&self, c: u64, l: usize) -> Result<usize, crate::JournalError> {
            self.inner.prune_resolved_before(c, l)
        }
        fn max_run_start_millis(&self) -> Result<u64, crate::JournalError> {
            self.inner.max_run_start_millis()
        }
    }
    struct Actor {
        saga: SagaParticipantSupport<ReadOutageStore>,
        q_hooks: usize,
    }
    impl HasSagaParticipantSupport for Actor {
        type Store = ReadOutageStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for Actor {
        fn participant_id(&self) -> &str {
            "order_step"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["order_lifecycle"]
        }
        fn step_name(&self) -> &str {
            "order_step"
        }
        fn depends_on(&self) -> DependencySpec {
            DependencySpec::OnSagaStart
        }
        fn execute_step(&mut self, _: &SagaContext, _: &[u8]) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Completed {
                output: vec![1],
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
        fn on_quarantined(&mut self, _: &SagaContext, _: &str) {
            self.q_hooks += 1;
        }
    }

    let fail_read = Arc::new(AtomicBool::new(false));
    let mut actor = Actor {
        saga: SagaParticipantSupport::new(ReadOutageStore {
            inner: InMemoryParticipantStore::new(),
            fail_read: Arc::clone(&fail_read),
        }),
        q_hooks: 0,
    };
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(543)
        .with_saga_type("order_lifecycle")
        .with_step_name("order_step")
        .with_started_at_millis(100)
        .build();
    let r2 = DeterministicContextBuilder::default()
        .with_saga_id(543)
        .with_saga_type("order_lifecycle")
        .with_step_name("order_step")
        .with_started_at_millis(200)
        .build();
    // R1 completed.
    actor
        .saga
        .store
        .append_batch_for_run(
            &r1,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    recorded_at_millis: 100,
                },
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "r1 done".into(),
                    recorded_at_millis: 101,
                },
            ],
        )
        .unwrap();
    // R2 active forward step.
    actor
        .saga
        .store
        .append_batch_for_run(
            &r2,
            vec![ParticipantEvent::ParticipantRunRecorded {
                saga_type: r2.saga_type.clone(),
                saga_started_at_millis: 200,
                recorded_at_millis: 200,
            }],
        )
        .unwrap();
    actor
        .saga
        .record_saga_run_start_for_type("order_lifecycle", r2.saga_id, 200);
    actor.saga.set_accepted_step(
        "order_lifecycle",
        r2.saga_id,
        crate::support::AcceptedWorkflowStep {
            context: r2.clone(),
            participant_id: "order_step".into(),
            execution_id: crate::StepExecutionId::new("exec_r2"),
            policy: crate::AcceptedStepPolicy {
                idle_timeout: std::time::Duration::from_secs(10),
                hard_timeout: std::time::Duration::from_secs(60),
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
            },
            saga_input: vec![],
            compensation_data: vec![],
            accepted_at_millis: 200,
            deadline_at_millis: 10_200,
            hard_deadline_at_millis: 60_200,
        },
    );

    // Read outage -> stale SagaQuarantined(R1, 100) arrives.
    fail_read.store(true, Ordering::SeqCst);
    let mut emitted = Vec::new();
    handle_saga_event_with_emit(
        &mut actor,
        SagaChoreographyEvent::SagaQuarantined {
            context: r1.clone(),
            reason: "stale quarantine".into(),
            step: "order_step".into(),
            participant_id: "order_step".into(),
        },
        |e| emitted.push(e),
    );
    assert_eq!(actor.q_hooks, 0, "stale SagaQuarantined must be ignored");
    assert!(
        !actor
            .saga
            .has_unpersisted_quarantine_for_type("order_lifecycle", r2.saga_id),
        "stale SagaQuarantined must NOT latch unpersisted fence"
    );
    assert!(
        actor
            .saga
            .accepted_step_for_type("order_lifecycle", r2.saga_id)
            .is_some(),
        "stale SagaQuarantined must NOT destroy live R2 accepted step"
    );

    // Store heals -> SagaCompleted(R2) commits Completed, R1 stays Completed.
    fail_read.store(false, Ordering::SeqCst);
    emitted.clear();
    handle_saga_event_with_emit(
        &mut actor,
        SagaChoreographyEvent::SagaCompleted {
            context: r2.clone(),
        },
        |e| emitted.push(e),
    );
    let entries = actor
        .saga
        .store
        .read_for_saga_type("order_lifecycle", r2.saga_id)
        .unwrap();
    assert_eq!(
        analyze_entries(&entries, Some(&r1))
            .terminal_of(&r1)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Completed)
    );
    assert_eq!(
        analyze_entries(&entries, Some(&r2))
            .terminal_of(&r2)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Completed)
    );
}

#[test]
fn round5_admit_event_uses_promoted_fence_timestamp_after_persisting_secondary() {
    let mut actor = ToggleTestParticipant::new(None);
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(9550)
        .with_saga_type("order_lifecycle")
        .with_step_name("risk_check")
        .with_started_at_millis(100)
        .build();
    let r1_5 = DeterministicContextBuilder::default()
        .with_saga_id(9550)
        .with_saga_type("order_lifecycle")
        .with_step_name("risk_check")
        .with_started_at_millis(150)
        .build();
    let r2 = DeterministicContextBuilder::default()
        .with_saga_id(9550)
        .with_saga_type("order_lifecycle")
        .with_step_name("risk_check")
        .with_started_at_millis(200)
        .build();
    actor
        .saga
        .store
        .append_batch_for_run(
            &r1,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    recorded_at_millis: 100,
                },
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "r1 done".into(),
                    recorded_at_millis: 101,
                },
            ],
        )
        .unwrap();
    actor.saga.apply_volatile_quarantine(
        "order_lifecycle",
        r2.saga_id,
        "auth r2",
        205,
        Some(200),
        None,
    );
    {
        let run = actor.saga.ensure_run_state("order_lifecycle", r2.saga_id);
        run.record_unpersisted_fence(r1.clone(), "spec r1".into(), 102, false);
        run.record_unpersisted_fence(r2.clone(), "auth r2".into(), 205, true);
    }

    let mut emitted = Vec::new();
    handle_saga_event_with_emit(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: r1_5.clone(),
            payload: vec![1],
        },
        |e| emitted.push(e),
    );
    assert!(
        emitted.is_empty(),
        "R1.5(150) < promoted persisted R2(200) must be ignored, got {emitted:?}"
    );
    let entries = actor
        .saga
        .store
        .read_for_saga_type("order_lifecycle", r1.saga_id)
        .unwrap();
    assert_eq!(
        analyze_entries(&entries, Some(&r1))
            .terminal_of(&r1)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Completed)
    );
    assert_eq!(
        analyze_entries(&entries, Some(&r2))
            .terminal_of(&r2)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Quarantined)
    );
    assert_eq!(
        analyze_entries(&entries, Some(&r1_5)).terminal_of(&r1_5),
        None,
        "phantom R1.5 must NOT be durably quarantined"
    );
}

#[test]
fn round5_admit_event_outage_ignores_stale_intermediate_run_over_secondary_fence() {
    let mut actor = ToggleTestParticipant::new(None);
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(9551)
        .with_saga_type("order_lifecycle")
        .with_step_name("risk_check")
        .with_started_at_millis(100)
        .build();
    let r2 = DeterministicContextBuilder::default()
        .with_saga_id(9551)
        .with_saga_type("order_lifecycle")
        .with_step_name("risk_check")
        .with_started_at_millis(200)
        .build();
    let r3 = DeterministicContextBuilder::default()
        .with_saga_id(9551)
        .with_saga_type("order_lifecycle")
        .with_step_name("risk_check")
        .with_started_at_millis(300)
        .build();
    actor
        .saga
        .store
        .append_batch_for_run(
            &r1,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    recorded_at_millis: 100,
                },
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    outcome: ParticipantTerminalKind::Completed,
                    reason: "r1 done".into(),
                    recorded_at_millis: 101,
                },
            ],
        )
        .unwrap();
    actor.fail.store(true, std::sync::atomic::Ordering::SeqCst);
    actor.saga.apply_volatile_quarantine(
        "order_lifecycle",
        r3.saga_id,
        "auth r3",
        305,
        Some(300),
        None,
    );
    {
        let run = actor.saga.ensure_run_state("order_lifecycle", r3.saga_id);
        run.record_unpersisted_fence(r1.clone(), "spec r1".into(), 102, false);
        run.record_unpersisted_fence(r3.clone(), "auth r3".into(), 305, true);
    }

    let mut emitted = Vec::new();
    handle_saga_event_with_emit(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: r2.clone(),
            payload: vec![1],
        },
        |e| emitted.push(e),
    );
    assert!(
        emitted.is_empty(),
        "stale intermediate R2(200) must be ignored when volatile run is R3(300), got {emitted:?}"
    );
    // Once store heals, retrying the fence clears speculative R1 and persists R3(300) — never R2(200)!
    actor.fail.store(false, std::sync::atomic::Ordering::SeqCst);
    let outcome = actor
        .saga
        .retry_unpersisted_quarantine_fence("order_lifecycle", r1.saga_id)
        .unwrap();
    assert_eq!(
        outcome,
        crate::support::RetryQuarantineFenceOutcome::PersistedQuarantine(300)
    );
    let entries = actor
        .saga
        .store
        .read_for_saga_type("order_lifecycle", r1.saga_id)
        .unwrap();
    assert_eq!(
        analyze_entries(&entries, Some(&r3))
            .terminal_of(&r3)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Quarantined)
    );
    assert_eq!(analyze_entries(&entries, Some(&r2)).terminal_of(&r2), None);
}

#[test]
fn round6_admit_event_outage_secondary_fence_is_speculative_and_advances_volatile_start() {
    let seed_completed = |actor: &ToggleTestParticipant, ctx: &SagaContext, ts: u64| {
        actor
            .saga
            .store
            .append_batch_for_run(
                ctx,
                vec![
                    ParticipantEvent::ParticipantRunRecorded {
                        saga_type: ctx.saga_type.clone(),
                        saga_started_at_millis: ts,
                        recorded_at_millis: ts,
                    },
                    ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: ctx.saga_type.clone(),
                        saga_started_at_millis: ts,
                        outcome: ParticipantTerminalKind::Completed,
                        reason: "done".into(),
                        recorded_at_millis: ts + 1,
                    },
                ],
            )
            .unwrap();
    };
    let mk_ctx = |sid: u64, ts: u64| {
        DeterministicContextBuilder::default()
            .with_saga_id(sid)
            .with_saga_type("order_lifecycle")
            .with_step_name("risk_check")
            .with_started_at_millis(ts)
            .build()
    };

    // Subcase A: R1(100) Completed + R2(200) Completed -> outage -> SagaStarted(R1) then SagaStarted(R2) -> heal -> SagaStarted(R3) -> R1 & R2 stay Completed, R3 admitted!
    let mut actor_a = ToggleTestParticipant::new(None);
    let r1 = mk_ctx(9650, 100);
    let r2 = mk_ctx(9650, 200);
    let r3 = mk_ctx(9650, 300);
    seed_completed(&actor_a, &r1, 100);
    seed_completed(&actor_a, &r2, 200);
    actor_a
        .fail
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut emitted_a = Vec::new();
    handle_saga_event_with_emit(
        &mut actor_a,
        SagaChoreographyEvent::SagaStarted {
            context: r1.clone(),
            payload: vec![1],
        },
        |e| emitted_a.push(e),
    );
    handle_saga_event_with_emit(
        &mut actor_a,
        SagaChoreographyEvent::SagaStarted {
            context: r2.clone(),
            payload: vec![1],
        },
        |e| emitted_a.push(e),
    );
    actor_a
        .fail
        .store(false, std::sync::atomic::Ordering::SeqCst);
    emitted_a.clear();
    handle_saga_event_with_emit(
        &mut actor_a,
        SagaChoreographyEvent::SagaStarted {
            context: r3.clone(),
            payload: vec![1],
        },
        |e| emitted_a.push(e),
    );
    let entries_a = actor_a
        .saga
        .store
        .read_for_saga_type("order_lifecycle", r1.saga_id)
        .unwrap();
    assert_eq!(
        analyze_entries(&entries_a, Some(&r1))
            .terminal_of(&r1)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Completed)
    );
    assert_eq!(
        analyze_entries(&entries_a, Some(&r2))
            .terminal_of(&r2)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Completed),
        "durably Completed R2 must not be corrupted into Quarantined by speculative outage fence"
    );
    assert!(
        emitted_a
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::StepCompleted { context, .. } if context.saga_started_at_millis == 300)),
        "R3 should be admitted once store heals and speculative R1+R2 clear, got {emitted_a:?}"
    );

    // Companion check: R2 absent from store -> R2 persists Quarantined and blocks R3.
    let mut actor_absent = ToggleTestParticipant::new(None);
    let a1 = mk_ctx(9651, 100);
    let a2 = mk_ctx(9651, 200);
    let a3 = mk_ctx(9651, 300);
    seed_completed(&actor_absent, &a1, 100);
    actor_absent
        .fail
        .store(true, std::sync::atomic::Ordering::SeqCst);
    handle_saga_event_with_emit(
        &mut actor_absent,
        SagaChoreographyEvent::SagaStarted {
            context: a1.clone(),
            payload: vec![1],
        },
        |_| {},
    );
    handle_saga_event_with_emit(
        &mut actor_absent,
        SagaChoreographyEvent::SagaStarted {
            context: a2.clone(),
            payload: vec![1],
        },
        |_| {},
    );
    actor_absent
        .fail
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let mut emitted_absent = Vec::new();
    handle_saga_event_with_emit(
        &mut actor_absent,
        SagaChoreographyEvent::SagaStarted {
            context: a3.clone(),
            payload: vec![1],
        },
        |e| emitted_absent.push(e),
    );
    let entries_absent = actor_absent
        .saga
        .store
        .read_for_saga_type("order_lifecycle", a1.saga_id)
        .unwrap();
    assert_eq!(
        analyze_entries(&entries_absent, Some(&a2))
            .terminal_of(&a2)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Quarantined)
    );
    assert!(
        !emitted_absent
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::StepCompleted { .. })),
        "R3 must be blocked by quarantined R2"
    );

    // Subcase B: R1(100) Completed -> outage -> SagaStarted(R1) -> SagaStarted(R3, 300) (no manual apply_volatile_quarantine!) -> stale SagaStarted(R2, 200) -> assert R2 emits nothing, heal -> retry returns PersistedQuarantine(300) and R2 has no journal record.
    let mut actor_b = ToggleTestParticipant::new(None);
    let b1 = mk_ctx(9652, 100);
    let b2 = mk_ctx(9652, 200);
    let b3 = mk_ctx(9652, 300);
    seed_completed(&actor_b, &b1, 100);
    actor_b
        .fail
        .store(true, std::sync::atomic::Ordering::SeqCst);
    handle_saga_event_with_emit(
        &mut actor_b,
        SagaChoreographyEvent::SagaStarted {
            context: b1.clone(),
            payload: vec![1],
        },
        |_| {},
    );
    handle_saga_event_with_emit(
        &mut actor_b,
        SagaChoreographyEvent::SagaStarted {
            context: b3.clone(),
            payload: vec![1],
        },
        |_| {},
    );
    let mut emitted_b2 = Vec::new();
    handle_saga_event_with_emit(
        &mut actor_b,
        SagaChoreographyEvent::SagaStarted {
            context: b2.clone(),
            payload: vec![1],
        },
        |e| emitted_b2.push(e),
    );
    assert!(
        emitted_b2.is_empty(),
        "stale R2(200) must emit nothing after R3(300) outage fence advanced volatile run start, got {emitted_b2:?}"
    );
    actor_b
        .fail
        .store(false, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        actor_b
            .saga
            .retry_unpersisted_quarantine_fence("order_lifecycle", b1.saga_id)
            .unwrap(),
        crate::support::RetryQuarantineFenceOutcome::PersistedQuarantine(300)
    );
    let entries_b = actor_b
        .saga
        .store
        .read_for_saga_type("order_lifecycle", b1.saga_id)
        .unwrap();
    assert_eq!(
        analyze_entries(&entries_b, Some(&b2)).terminal_of(&b2),
        None
    );
}

#[test]
fn round6_duplicate_saga_started_during_accepted_compensation_is_ignored() {
    struct AcceptedCompParticipant {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        quarantined_hooks: usize,
    }
    impl HasSagaParticipantSupport for AcceptedCompParticipant {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for AcceptedCompParticipant {
        fn step_name(&self) -> &str {
            "risk_check"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["order_lifecycle"]
        }
        fn execute_step(
            &mut self,
            _context: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Completed {
                output: vec![1],
                compensation_data: vec![9],
            })
        }
        fn compensate_step(
            &mut self,
            _context: &SagaContext,
            _compensation_data: &[u8],
        ) -> Result<CompensationOutput, CompensationError> {
            Ok(CompensationOutput::Accepted {
                execution_id: crate::StepExecutionId::new("comp-1"),
                policy: crate::AcceptedStepPolicy::try_new(
                    std::time::Duration::from_millis(5_000),
                    std::time::Duration::from_millis(10_000),
                    crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                )
                .unwrap(),
            })
        }
        fn on_quarantined(&mut self, _context: &SagaContext, _reason: &str) {
            self.quarantined_hooks += 1;
        }
    }

    let mut actor = AcceptedCompParticipant {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        quarantined_hooks: 0,
    };
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(9660)
        .with_saga_type("order_lifecycle")
        .with_step_name("risk_check")
        .with_started_at_millis(100)
        .build();
    let mut emitted = Vec::new();
    handle_saga_event_with_emit(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: r1.clone(),
            payload: vec![1],
        },
        |e| emitted.push(e),
    );
    handle_saga_event_with_emit(
        &mut actor,
        SagaChoreographyEvent::CompensationRequested {
            context: r1.clone(),
            failed_step: "downstream".into(),
            reason: "downstream fail".into(),
            failure: crate::SagaFailureDetails {
                step_name: "downstream".into(),
                participant_id: "downstream".into(),
                error_code: None,
                error_message: "downstream fail".into(),
                at_millis: 1,
            },
            steps_to_compensate: vec!["risk_check".into()],
        },
        |e| emitted.push(e),
    );
    assert!(
        actor
            .saga
            .accepted_compensation_for_type("order_lifecycle", r1.saga_id)
            .is_some()
    );

    emitted.clear();
    handle_saga_event_with_emit(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: r1.clone(),
            payload: vec![1],
        },
        |e| emitted.push(e),
    );
    assert_eq!(
        actor.quarantined_hooks, 0,
        "duplicate SagaStarted during healthy AcceptedCompensation must not quarantine"
    );
    assert!(
        !emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
        "must not emit SagaQuarantined, got {emitted:?}"
    );
    assert!(
        actor
            .saga
            .accepted_compensation_for_type("order_lifecycle", r1.saga_id)
            .is_some(),
        "accepted_compensation must remain tracked"
    );
    let completed = actor
        .accepted_compensation(
            "order_lifecycle",
            r1.saga_id,
            crate::StepExecutionId::new("comp-1"),
        )
        .complete_participant(crate::AcceptedCompensationCompletion {
            completed_at_millis: 200,
        })
        .expect("accepted compensation completion must succeed");
    assert!(matches!(
        completed,
        SagaChoreographyEvent::CompensationCompleted { .. }
    ));
}

#[test]
fn round6_admit_event_saga_completed_after_persisted_fence_quarantines_existing_successor() {
    let mut actor = ToggleTestParticipant::new(None);
    let r1 = DeterministicContextBuilder::default()
        .with_saga_id(9670)
        .with_saga_type("order_lifecycle")
        .with_step_name("risk_check")
        .with_started_at_millis(100)
        .build();
    let r2 = DeterministicContextBuilder::default()
        .with_saga_id(9670)
        .with_saga_type("order_lifecycle")
        .with_step_name("risk_check")
        .with_started_at_millis(200)
        .build();
    actor
        .saga
        .store
        .append_batch_for_run(
            &r1,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    recorded_at_millis: 100,
                },
                ParticipantEvent::AcceptedStepRecorded {
                    context: r1.clone(),
                    participant_id: "risk_check".into(),
                    execution_id: crate::StepExecutionId::new("exec_r1"),
                    idle_timeout_millis: 5_000,
                    hard_timeout_millis: 10_000,
                    timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                    saga_input: vec![1],
                    compensation_data: vec![],
                    accepted_at_millis: 100,
                    deadline_at_millis: 5_100,
                    hard_deadline_at_millis: 10_100,
                },
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    outcome: ParticipantTerminalKind::Failed,
                    reason: "r1 failed".into(),
                    recorded_at_millis: 101,
                },
            ],
        )
        .unwrap();
    actor
        .saga
        .store
        .append_batch_for_run(
            &r2,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r2.saga_type.clone(),
                    saga_started_at_millis: 200,
                    recorded_at_millis: 200,
                },
                ParticipantEvent::ParticipantForwardOutcomeRecorded {
                    outcome: crate::ParticipantForwardOutcome {
                        context: r2.clone(),
                        saga_input: vec![1],
                        output: vec![1],
                        compensation_data: vec![],
                        effect: None,
                        receipt: None,
                        recorded_at_millis: 201,
                    },
                },
            ],
        )
        .unwrap();
    {
        let run = actor.saga.ensure_run_state("order_lifecycle", r1.saga_id);
        run.run_started_at_millis = Some(200);
        run.record_unpersisted_fence(r1.clone(), "r1 fence".into(), 102, false);
    }

    let mut emitted = Vec::new();
    handle_saga_event_with_emit(
        &mut actor,
        SagaChoreographyEvent::SagaCompleted {
            context: r2.clone(),
        },
        |e| emitted.push(e),
    );
    let entries = actor
        .saga
        .store
        .read_for_saga_type("order_lifecycle", r1.saga_id)
        .unwrap();
    assert_eq!(
        analyze_entries(&entries, Some(&r1))
            .terminal_of(&r1)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Quarantined),
        "R1 fence must be persisted as Quarantined"
    );
    assert_eq!(
        analyze_entries(&entries, Some(&r2))
            .terminal_of(&r2)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Quarantined),
        "already-recorded successor R2 must be durably Quarantined via quarantine_existing_reuse"
    );
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { context, .. } if context.saga_started_at_millis == 200)),
        "must emit SagaQuarantined(R2), got {emitted:?}"
    );
    assert!(
        actor.quarantined_hooks > 0,
        "on_quarantined hook must fire for quarantined successor R2"
    );
}

#[test]
fn round7_begin_step_ignores_redelivered_start_after_clean_undo_of_accepted_step() {
    struct AcceptedForwardCompParticipant {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
        comp_accepted: bool,
        quarantined_hooks: usize,
        exec_id: crate::StepExecutionId,
        comp_exec_id: crate::StepExecutionId,
    }
    impl HasSagaParticipantSupport for AcceptedForwardCompParticipant {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for AcceptedForwardCompParticipant {
        fn step_name(&self) -> &str {
            "risk_check"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["order_lifecycle"]
        }
        fn execute_step(
            &mut self,
            _context: &SagaContext,
            _input: &[u8],
        ) -> Result<StepOutput, StepError> {
            Ok(StepOutput::Accepted {
                execution_id: self.exec_id.clone(),
                policy: crate::AcceptedStepPolicy::try_new(
                    std::time::Duration::from_millis(5_000),
                    std::time::Duration::from_millis(10_000),
                    crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                )
                .unwrap(),
                compensation_data: vec![7],
            })
        }
        fn compensate_step(
            &mut self,
            _context: &SagaContext,
            _compensation_data: &[u8],
        ) -> Result<CompensationOutput, CompensationError> {
            if self.comp_accepted {
                Ok(CompensationOutput::Accepted {
                    execution_id: self.comp_exec_id.clone(),
                    policy: crate::AcceptedStepPolicy::try_new(
                        std::time::Duration::from_millis(5_000),
                        std::time::Duration::from_millis(10_000),
                        crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                    )
                    .unwrap(),
                })
            } else {
                Ok(CompensationOutput::Completed)
            }
        }
        fn on_quarantined(&mut self, _context: &SagaContext, _reason: &str) {
            self.quarantined_hooks += 1;
        }
    }

    for (idx, comp_accepted) in [(0u64, false), (1u64, true)] {
        let exec_id = crate::StepExecutionId::new(format!("fwd-exec-{idx}"));
        let comp_exec_id = crate::StepExecutionId::new(format!("comp-exec-{idx}"));
        let mut actor = AcceptedForwardCompParticipant {
            saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
            comp_accepted,
            quarantined_hooks: 0,
            exec_id: exec_id.clone(),
            comp_exec_id: comp_exec_id.clone(),
        };
        let r1 = DeterministicContextBuilder::default()
            .with_saga_id(9720 + idx)
            .with_saga_type("order_lifecycle")
            .with_step_name("risk_check")
            .with_started_at_millis(100)
            .build();
        let mut emitted = Vec::new();
        handle_saga_event_with_emit(
            &mut actor,
            SagaChoreographyEvent::SagaStarted {
                context: r1.clone(),
                payload: vec![1],
            },
            |e| emitted.push(e),
        );
        if comp_accepted {
            actor
                .accepted_step("order_lifecycle", r1.saga_id, exec_id.clone())
                .fail(crate::AcceptedStepFailure {
                    reason: "partial".into(),
                    requires_compensation: true,
                    failed_at_millis: 110,
                })
                .expect("accepted step fail(requires_compensation=true) must succeed");
        }
        handle_saga_event_with_emit(
            &mut actor,
            SagaChoreographyEvent::CompensationRequested {
                context: r1.clone(),
                failed_step: "downstream".into(),
                reason: "downstream fail".into(),
                failure: crate::SagaFailureDetails::new(
                    "downstream",
                    "downstream",
                    None,
                    "downstream fail",
                    120,
                ),
                steps_to_compensate: vec!["risk_check".into()],
            },
            |e| emitted.push(e),
        );
        if comp_accepted {
            actor
                .accepted_compensation("order_lifecycle", r1.saga_id, comp_exec_id.clone())
                .complete_participant(crate::AcceptedCompensationCompletion {
                    completed_at_millis: 130,
                })
                .expect("accepted compensation complete must succeed");
        }

        // Redeliver SagaStarted(R1) before SagaFailed(R1).
        emitted.clear();
        handle_saga_event_with_emit(
            &mut actor,
            SagaChoreographyEvent::SagaStarted {
                context: r1.clone(),
                payload: vec![1],
            },
            |e| emitted.push(e),
        );
        assert_eq!(
            actor.quarantined_hooks, 0,
            "comp_accepted={comp_accepted}: redelivered SagaStarted after clean undo must not quarantine"
        );
        assert!(
            !emitted
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
            "comp_accepted={comp_accepted}: must not emit SagaQuarantined, got {emitted:?}"
        );

        // SagaFailed must settle cleanly as ordinary Failed.
        emitted.clear();
        handle_saga_event_with_emit(
            &mut actor,
            SagaChoreographyEvent::SagaFailed {
                context: r1.clone(),
                reason: "downstream fail".into(),
                failure: Some(crate::SagaFailureDetails::new(
                    "downstream",
                    "downstream",
                    None,
                    "downstream fail",
                    140,
                )),
            },
            |e| emitted.push(e),
        );
        assert!(
            !emitted
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
            "comp_accepted={comp_accepted}: SagaFailed must not escalate to quarantine, got {emitted:?}"
        );
        let entries = actor
            .saga
            .store
            .read_for_saga_type("order_lifecycle", r1.saga_id)
            .unwrap();
        assert_eq!(
            analyze_entries(&entries, Some(&r1))
                .terminal_of(&r1)
                .map(|(k, _)| k),
            Some(ParticipantTerminalKind::Failed),
            "comp_accepted={comp_accepted}: SagaFailed must settle as ordinary Failed"
        );
    }
}

#[test]
fn round7_begin_step_quarantines_redelivered_start_when_accepted_forward_has_open_or_failed_undo() {
    for (idx, append_failed_undo) in [(0u64, false), (1u64, true)] {
        let mut actor = TestParticipant::default();
        let r1 = DeterministicContextBuilder::default()
            .with_saga_id(9730 + idx)
            .with_saga_type("order_lifecycle")
            .with_step_name("risk_check")
            .with_started_at_millis(100)
            .build();
        let mut seed = vec![
            ParticipantEvent::ParticipantRunRecorded {
                saga_type: r1.saga_type.clone(),
                saga_started_at_millis: 100,
                recorded_at_millis: 100,
            },
            ParticipantEvent::StepExecutionStarted {
                attempt: 1,
                started_at_millis: 101,
            },
            ParticipantEvent::AcceptedStepRecorded {
                context: r1.clone(),
                participant_id: "risk_check".into(),
                execution_id: crate::StepExecutionId::new(format!("exec-9730-{idx}")),
                idle_timeout_millis: 5_000,
                hard_timeout_millis: 10_000,
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                saga_input: vec![1],
                compensation_data: vec![7],
                accepted_at_millis: 102,
                deadline_at_millis: 5_102,
                hard_deadline_at_millis: 10_102,
            },
            ParticipantEvent::CompensationRequestRecorded {
                context: r1.clone(),
                failed_step: "downstream".into(),
                reason: "boom".into(),
                failure: crate::SagaFailureDetails::new(
                    "downstream",
                    "downstream",
                    None,
                    "boom",
                    103,
                ),
                steps_to_compensate: vec!["risk_check".into()],
                requested_at_millis: 103,
            },
            ParticipantEvent::CompensationStarted {
                attempt: 1,
                started_at_millis: 104,
            },
        ];
        if append_failed_undo {
            seed.push(ParticipantEvent::CompensationFailed {
                error: "undo failed".into(),
                is_ambiguous: false,
                failed_at_millis: 105,
            });
        }
        actor.saga.store.append_batch_for_run(&r1, seed).unwrap();

        let mut emitted = Vec::new();
        handle_saga_event_with_emit(
            &mut actor,
            SagaChoreographyEvent::SagaStarted {
                context: r1.clone(),
                payload: vec![1],
            },
            |e| emitted.push(e),
        );
        assert!(
            emitted
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
            "append_failed_undo={append_failed_undo}: must emit SagaQuarantined, got {emitted:?}"
        );
        assert!(
            actor.quarantined_hooks > 0,
            "append_failed_undo={append_failed_undo}: must fire on_quarantined hook"
        );
        let entries = actor
            .saga
            .store
            .read_for_saga_type("order_lifecycle", r1.saga_id)
            .unwrap();
        assert_eq!(
            analyze_entries(&entries, Some(&r1))
                .terminal_of(&r1)
                .map(|(k, _)| k),
            Some(ParticipantTerminalKind::Quarantined),
            "append_failed_undo={append_failed_undo}: must durably persist Quarantined"
        );
    }
}

#[test]
fn round7_admit_event_preserves_saga_quarantined_reason_for_existing_successor_under_quarantined_reuse()
 {
    for (idx, r1_already_quarantined) in [(0u64, false), (1u64, true)] {
        let mut actor = ToggleTestParticipant::new(None);
        let r1 = DeterministicContextBuilder::default()
            .with_saga_id(9740 + idx)
            .with_saga_type("order_lifecycle")
            .with_step_name("risk_check")
            .with_started_at_millis(100)
            .build();
        let r2 = DeterministicContextBuilder::default()
            .with_saga_id(9740 + idx)
            .with_saga_type("order_lifecycle")
            .with_step_name("risk_check")
            .with_started_at_millis(200)
            .build();
        actor
            .saga
            .store
            .append_batch_for_run(
                &r1,
                vec![
                    ParticipantEvent::ParticipantRunRecorded {
                        saga_type: r1.saga_type.clone(),
                        saga_started_at_millis: 100,
                        recorded_at_millis: 100,
                    },
                    ParticipantEvent::ParticipantTerminalRecorded {
                        saga_type: r1.saga_type.clone(),
                        saga_started_at_millis: 100,
                        outcome: if r1_already_quarantined {
                            ParticipantTerminalKind::Quarantined
                        } else {
                            ParticipantTerminalKind::Failed
                        },
                        reason: "r1 terminal".into(),
                        recorded_at_millis: 101,
                    },
                ],
            )
            .unwrap();
        actor
            .saga
            .store
            .append_batch_for_run(
                &r2,
                vec![
                    ParticipantEvent::ParticipantRunRecorded {
                        saga_type: r2.saga_type.clone(),
                        saga_started_at_millis: 200,
                        recorded_at_millis: 200,
                    },
                    ParticipantEvent::ParticipantForwardOutcomeRecorded {
                        outcome: crate::ParticipantForwardOutcome {
                            context: r2.clone(),
                            saga_input: vec![1],
                            output: vec![1],
                            compensation_data: vec![],
                            effect: None,
                            receipt: None,
                            recorded_at_millis: 201,
                        },
                    },
                ],
            )
            .unwrap();
        if !r1_already_quarantined {
            let run = actor.saga.ensure_run_state("order_lifecycle", r1.saga_id);
            run.run_started_at_millis = Some(200);
            run.record_unpersisted_fence(r1.clone(), "r1 fence".into(), 102, false);
        }

        let mut emitted = Vec::new();
        let retained = handle_saga_event_core(
            &mut actor,
            SagaChoreographyEvent::SagaQuarantined {
                context: r2.clone(),
                step: "payment".into(),
                participant_id: "payment".into(),
                reason: "downstream payment panic".into(),
            },
            |e| emitted.push(e),
            publish_start,
        );
        assert!(
            retained,
            "r1_already_quarantined={r1_already_quarantined}: SagaQuarantined must be retained"
        );
        assert!(
            emitted.is_empty(),
            "r1_already_quarantined={r1_already_quarantined}: must not re-emit SagaQuarantined, got {emitted:?}"
        );
        let entries = actor
            .saga
            .store
            .read_for_saga_type("order_lifecycle", r1.saga_id)
            .unwrap();
        assert_eq!(
            analyze_entries(&entries, Some(&r1))
                .terminal_of(&r1)
                .map(|(k, _)| k),
            Some(ParticipantTerminalKind::Quarantined),
            "r1_already_quarantined={r1_already_quarantined}: R1 must be durably Quarantined"
        );
        assert_eq!(
            analyze_entries(&entries, Some(&r2)).terminal_of(&r2),
            Some((
                ParticipantTerminalKind::Quarantined,
                "downstream payment panic"
            )),
            "r1_already_quarantined={r1_already_quarantined}: R2 must preserve original reason"
        );
    }
}

#[test]
fn round8_admit_event_unpersisted_fence_on_r1_does_not_quarantine_completed_r2() {
    let mut actor = TestParticipant::default();
    let sid = SagaId::new(8801);
    let r1 = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(sid.get())
        .with_step_name("risk_check")
        .with_started_at_millis(100)
        .build();
    let r2 = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(sid.get())
        .with_step_name("risk_check")
        .with_started_at_millis(200)
        .build();
    actor
        .saga
        .store
        .append_batch_for_run(
            &r1,
            vec![
                ParticipantEvent::ParticipantRunRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    recorded_at_millis: 100,
                },
                ParticipantEvent::ParticipantTerminalRecorded {
                    saga_type: r1.saga_type.clone(),
                    saga_started_at_millis: 100,
                    outcome: ParticipantTerminalKind::Failed,
                    reason: "r1 failed".into(),
                    recorded_at_millis: 101,
                },
            ],
        )
        .unwrap();
    actor
        .saga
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
                    reason: "r2 completed".into(),
                    recorded_at_millis: 201,
                },
            ],
        )
        .unwrap();

    // Unpersisted non-escalating fence on R1(100); store is now healthy so retry persists R1(100).
    let run = actor.saga.ensure_run_state("order_lifecycle", sid);
    run.record_unpersisted_fence(r1.clone(), "r1 outage fence".into(), 102, false);

    let who = Who::from_parts("risk_check", "risk_check".into());
    let mut emitted = Vec::new();
    let outcome = admit_event(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: r2.clone(),
            payload: vec![],
        },
        &who,
        &DependencySpec::OnSagaStart,
        &mut |e| emitted.push(e),
        |_actor, _ev, _entries, _analysis, _emit| panic!("completed R2 must not be admitted"),
    );
    assert!(
        matches!(outcome, AdmitOutcome::Ignored),
        "expected AdmitOutcome::Ignored for durably Completed R2"
    );
    assert!(
        emitted.is_empty(),
        "must emit zero SagaQuarantined events for durably Completed R2, got {emitted:?}"
    );
    let entries = actor
        .saga
        .store
        .read_for_saga_type("order_lifecycle", sid)
        .unwrap();
    assert_eq!(
        analyze_entries(&entries, Some(&r1))
            .terminal_of(&r1)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Quarantined),
        "R1 fence must have been persisted as Quarantined"
    );
    assert_eq!(
        analyze_entries(&entries, Some(&r2))
            .tombstone_of(&r2)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Completed),
        "R2 must remain durably Completed"
    );
    assert_eq!(
        analyze_entries(&entries, Some(&r2))
            .terminal_of(&r2)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Completed),
        "R2 effective terminal must remain Completed"
    );
}

#[test]
fn round8_admit_event_high_water_error_on_completed_run_ignores() {
    let mut actor = TestParticipant::default();
    let sid = SagaId::new(8802);
    let r2 = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(sid.get())
        .with_step_name("risk_check")
        .with_started_at_millis(200)
        .build();
    actor
        .saga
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
                    reason: "r2 completed".into(),
                    recorded_at_millis: 201,
                },
            ],
        )
        .unwrap();
    actor.saga.high_water_error = Some("hw err".into());

    let who = Who::from_parts("risk_check", "risk_check".into());
    let mut emitted = Vec::new();
    let outcome = admit_event(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: r2.clone(),
            payload: vec![],
        },
        &who,
        &DependencySpec::OnSagaStart,
        &mut |e| emitted.push(e),
        |_actor, _ev, _entries, _analysis, _emit| panic!("completed R2 must not be admitted"),
    );
    assert!(
        matches!(outcome, AdmitOutcome::Ignored),
        "expected AdmitOutcome::Ignored for durably Completed R2 on high-water error"
    );
    assert!(
        emitted.is_empty(),
        "must emit zero SagaQuarantined events for durably Completed R2, got {emitted:?}"
    );
    let entries = actor
        .saga
        .store
        .read_for_saga_type("order_lifecycle", sid)
        .unwrap();
    assert_eq!(
        analyze_entries(&entries, Some(&r2))
            .terminal_of(&r2)
            .map(|(k, _)| k),
        Some(ParticipantTerminalKind::Completed),
        "R2 must remain durably Completed"
    );
}

#[test]
fn round8_admit_event_transient_read_failure_on_completed_run_ignores() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct FailFirstReadStore {
        inner: InMemoryParticipantStore,
        remaining_read_failures: AtomicUsize,
    }
    impl ParticipantStore for FailFirstReadStore {
        fn append_for_run(
            &self,
            c: &SagaContext,
            e: ParticipantEvent,
        ) -> Result<u64, crate::JournalError> {
            self.inner.append_for_run(c, e)
        }
        fn append_batch_for_run(
            &self,
            c: &SagaContext,
            e: Vec<ParticipantEvent>,
        ) -> Result<Vec<u64>, crate::JournalError> {
            self.inner.append_batch_for_run(c, e)
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            c: &SagaContext,
            expected_last_seq: Option<u64>,
            e: Vec<ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, crate::JournalError> {
            self.inner
                .append_batch_for_run_if_unchanged(c, expected_last_seq, e)
        }
        fn read_for_saga_type(
            &self,
            t: &str,
            id: SagaId,
        ) -> Result<Vec<JournalEntry>, crate::JournalError> {
            let prev = self.remaining_read_failures.load(Ordering::SeqCst);
            if prev > 0
                && self
                    .remaining_read_failures
                    .compare_exchange(prev, prev - 1, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
            {
                return Err(crate::JournalError::Storage("transient read outage".into()));
            }
            self.inner.read_for_saga_type(t, id)
        }
        fn prune_for_saga_type(&self, t: &str, id: SagaId) -> Result<(), crate::JournalError> {
            self.inner.prune_for_saga_type(t, id)
        }
        fn check_and_mark_for_run(
            &self,
            c: &SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.check_and_mark_for_run(c, k)
        }
        fn is_processed_for_run(
            &self,
            c: &SagaContext,
            k: &str,
        ) -> Result<bool, crate::JournalError> {
            self.inner.is_processed_for_run(c, k)
        }
        fn mark_processed_for_run(
            &self,
            c: &SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.inner.mark_processed_for_run(c, k)
        }
        fn remove_processed_for_run(
            &self,
            c: &SagaContext,
            k: &str,
        ) -> Result<(), crate::JournalError> {
            self.inner.remove_processed_for_run(c, k)
        }
        fn list_sagas(&self) -> Result<Vec<SagaId>, crate::JournalError> {
            self.inner.list_sagas()
        }
        fn admit_and_record_intent(
            &self,
            c: &SagaContext,
            k: &str,
            t: &str,
        ) -> Result<StoreAdmission, crate::JournalError> {
            self.inner.admit_and_record_intent(c, k, t)
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, crate::JournalError> {
            self.inner.unresolved_saga_ids()
        }
        fn compact_terminal_detail(&self, l: usize) -> Result<usize, crate::JournalError> {
            self.inner.compact_terminal_detail(l)
        }
        fn prune_resolved_before(&self, c: u64, l: usize) -> Result<usize, crate::JournalError> {
            self.inner.prune_resolved_before(c, l)
        }
        fn max_run_start_millis(&self) -> Result<u64, crate::JournalError> {
            self.inner.max_run_start_millis()
        }
    }
    struct Actor {
        saga: SagaParticipantSupport<FailFirstReadStore>,
    }
    impl HasSagaParticipantSupport for Actor {
        type Store = FailFirstReadStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for Actor {
        fn step_name(&self) -> &str {
            "risk_check"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["order_lifecycle"]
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

    let sid = SagaId::new(8803);
    let r2 = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(sid.get())
        .with_step_name("risk_check")
        .with_started_at_millis(200)
        .build();
    let inner = InMemoryParticipantStore::new();
    inner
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
                    reason: "r2 completed".into(),
                    recorded_at_millis: 201,
                },
            ],
        )
        .unwrap();
    let mut actor = Actor {
        saga: SagaParticipantSupport::new(FailFirstReadStore {
            inner,
            remaining_read_failures: AtomicUsize::new(1),
        }),
    };
    let who = Who::from_parts("risk_check", "risk_check".into());
    let mut emitted = Vec::new();
    let outcome = admit_event(
        &mut actor,
        SagaChoreographyEvent::SagaStarted {
            context: r2.clone(),
            payload: vec![],
        },
        &who,
        &DependencySpec::OnSagaStart,
        &mut |e| emitted.push(e),
        |_actor, _ev, _entries, _analysis, _emit| panic!("completed R2 must not be admitted"),
    );
    assert!(
        matches!(outcome, AdmitOutcome::Ignored),
        "expected AdmitOutcome::Ignored when retry read sees durably Completed R2"
    );
    assert!(
        emitted.is_empty(),
        "must emit zero SagaQuarantined events for durably Completed R2, got {emitted:?}"
    );
}

#[test]
fn round9_build_quarantine_batch_escalates_completed_run_with_effect_reconciliation() {
    let ctx = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(9001)
        .with_step_name("risk_check")
        .with_started_at_millis(100)
        .build();
    let entries = vec![
        JournalEntry {
            sequence: 1,
            recorded_at_millis: 100,
            event: ParticipantEvent::ParticipantRunRecorded {
                saga_type: ctx.saga_type.clone(),
                saga_started_at_millis: 100,
                recorded_at_millis: 100,
            },
        },
        JournalEntry {
            sequence: 2,
            recorded_at_millis: 101,
            event: ParticipantEvent::ParticipantTerminalRecorded {
                saga_type: ctx.saga_type.clone(),
                saga_started_at_millis: 100,
                outcome: ParticipantTerminalKind::Completed,
                reason: "done".into(),
                recorded_at_millis: 101,
            },
        },
        JournalEntry {
            sequence: 3,
            recorded_at_millis: 102,
            event: ParticipantEvent::ParticipantEffectReconciliationEvidence {
                context: ctx.clone(),
                output: vec![1],
                compensation_data: vec![2],
                effect: Some("charge".into()),
                receipt: Some("rcpt-1".into()),
                reason: "effect mismatch".into(),
                recorded_at_millis: 102,
            },
        },
    ];
    let analysis = analyze_entries(&entries, Some(&ctx));
    assert_eq!(
        analysis.terminal_of(&ctx).map(|(k, _)| k),
        Some(ParticipantTerminalKind::Quarantined)
    );
    let batch =
        build_quarantine_batch_from_analysis(Some(&analysis), &ctx, "panic", 103, true, false);
    assert!(
        batch
            .iter()
            .any(|e| matches!(e, ParticipantEvent::Quarantined { .. })),
        "batch must include Quarantined when reconciliation escalated Completed run, got {batch:?}"
    );
    assert!(
        batch.iter().any(|e| matches!(
            e,
            ParticipantEvent::ParticipantTerminalRecorded {
                outcome: ParticipantTerminalKind::Quarantined,
                ..
            }
        )),
        "batch must include ParticipantTerminalRecorded(Quarantined), got {batch:?}"
    );
}

struct WriteFailReadableStore {
    inner: InMemoryParticipantStore,
}

impl ParticipantStore for WriteFailReadableStore {
    fn append_for_run(
        &self,
        _c: &SagaContext,
        _e: ParticipantEvent,
    ) -> Result<u64, crate::JournalError> {
        Err(crate::JournalError::Storage("write failed".into()))
    }
    fn append_batch_for_run(
        &self,
        _c: &SagaContext,
        _e: Vec<ParticipantEvent>,
    ) -> Result<Vec<u64>, crate::JournalError> {
        Err(crate::JournalError::Storage("write failed".into()))
    }
    fn append_batch_for_run_if_unchanged(
        &self,
        _c: &SagaContext,
        _expected: Option<u64>,
        _e: Vec<ParticipantEvent>,
    ) -> Result<Option<Vec<u64>>, crate::JournalError> {
        Err(crate::JournalError::Storage("write failed".into()))
    }
    fn read_for_saga_type(
        &self,
        t: &str,
        id: SagaId,
    ) -> Result<Vec<JournalEntry>, crate::JournalError> {
        self.inner.read_for_saga_type(t, id)
    }
    fn prune_for_saga_type(&self, t: &str, id: SagaId) -> Result<(), crate::JournalError> {
        self.inner.prune_for_saga_type(t, id)
    }
    fn check_and_mark_for_run(
        &self,
        c: &SagaContext,
        k: &str,
    ) -> Result<bool, crate::JournalError> {
        self.inner.check_and_mark_for_run(c, k)
    }
    fn is_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<bool, crate::JournalError> {
        self.inner.is_processed_for_run(c, k)
    }
    fn mark_processed_for_run(&self, c: &SagaContext, k: &str) -> Result<(), crate::JournalError> {
        self.inner.mark_processed_for_run(c, k)
    }
    fn remove_processed_for_run(
        &self,
        c: &SagaContext,
        k: &str,
    ) -> Result<(), crate::JournalError> {
        self.inner.remove_processed_for_run(c, k)
    }
    fn list_sagas(&self) -> Result<Vec<SagaId>, crate::JournalError> {
        self.inner.list_sagas()
    }
    fn admit_and_record_intent(
        &self,
        _c: &SagaContext,
        _k: &str,
        _t: &str,
    ) -> Result<StoreAdmission, crate::JournalError> {
        Ok(StoreAdmission::Admitted)
    }
    fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, crate::JournalError> {
        self.inner.unresolved_saga_ids()
    }
    fn compact_terminal_detail(&self, l: usize) -> Result<usize, crate::JournalError> {
        self.inner.compact_terminal_detail(l)
    }
    fn prune_resolved_before(&self, c: u64, l: usize) -> Result<usize, crate::JournalError> {
        self.inner.prune_resolved_before(c, l)
    }
    fn max_run_start_millis(&self) -> Result<u64, crate::JournalError> {
        self.inner.max_run_start_millis()
    }
}

struct WriteFailActor {
    saga: SagaParticipantSupport<WriteFailReadableStore>,
}

impl HasSagaParticipantSupport for WriteFailActor {
    type Store = WriteFailReadableStore;
    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }
    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for WriteFailActor {
    fn step_name(&self) -> &str {
        "risk_check"
    }
    fn saga_types(&self) -> &[&'static str] {
        &["order_lifecycle"]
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

fn completed_write_fail_actor(ctx: &SagaContext) -> WriteFailActor {
    let inner = InMemoryParticipantStore::new();
    inner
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
                    recorded_at_millis: ctx.saga_started_at_millis + 1,
                },
            ],
        )
        .unwrap();
    WriteFailActor {
        saga: SagaParticipantSupport::new(WriteFailReadableStore { inner }),
    }
}

#[test]
fn round9_post_admission_fail_compensation_skipped_completed_returns_none_and_clears_volatile() {
    let who = Who::from_parts("risk_check", "risk_check".into());
    for (idx, err) in [
        CompensationError::Ambiguous {
            reason: "ambig".into(),
        },
        CompensationError::Terminal {
            reason: "term".into(),
        },
    ]
    .into_iter()
    .enumerate()
    {
        let ctx = DeterministicContextBuilder::default()
            .with_saga_type("order_lifecycle")
            .with_saga_id(9010 + idx as u64)
            .with_step_name("risk_check")
            .with_started_at_millis(100)
            .build();
        let mut actor = completed_write_fail_actor(&ctx);
        let compensating = SagaParticipantState::new(
            ctx.saga_id,
            ctx.saga_type.clone(),
            "risk_check".into(),
            ctx.correlation_id,
            ctx.trace_id,
            ctx.initiator_peer_id,
            ctx.saga_started_at_millis,
        )
        .trigger("dep", 100)
        .start_execution(100)
        .complete(vec![], vec![], 101)
        .start_compensation(102);
        {
            let run = actor
                .saga_support_mut()
                .ensure_run_state(&ctx.saga_type, ctx.saga_id);
            run.run_started_at_millis = Some(ctx.saga_started_at_millis);
            run.state = Some(SagaStateEntry::Compensating(compensating));
        }
        let mut emitted = Vec::new();
        let notif = fail_compensation(&mut actor, &who, &ctx, err, 105, &mut |e| emitted.push(e));
        assert!(
            matches!(notif, Notification::None),
            "case {idx}: expected Notification::None when Completed"
        );
        assert!(
            emitted.is_empty(),
            "case {idx}: must emit no SagaQuarantined when Completed, got {emitted:?}"
        );
        assert!(
            !actor.is_saga_active_for_type(&ctx.saga_type, ctx.saga_id),
            "case {idx}: volatile Compensating state must converge to non-active Completed"
        );
        let run = actor
            .saga_support()
            .run_state(&ctx.saga_type, ctx.saga_id)
            .expect("completed latch must remain");
        assert_eq!(run.terminal_latch, Some(ParticipantTerminalKind::Completed));
    }
}

#[test]
fn round9_post_admission_fail_step_and_begin_step_skipped_completed_return_none_and_clear_volatile()
{
    let who = Who::from_parts("risk_check", "risk_check".into());

    // fail_step persistence failure on already-Completed journal
    let ctx1 = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(9020)
        .with_step_name("risk_check")
        .with_started_at_millis(100)
        .build();
    let mut actor1 = completed_write_fail_actor(&ctx1);
    let executing = SagaParticipantState::new(
        ctx1.saga_id,
        ctx1.saga_type.clone(),
        "risk_check".into(),
        ctx1.correlation_id,
        ctx1.trace_id,
        ctx1.initiator_peer_id,
        ctx1.saga_started_at_millis,
    )
    .trigger("dep", 100)
    .start_execution(100);
    {
        let run = actor1
            .saga_support_mut()
            .ensure_run_state(&ctx1.saga_type, ctx1.saga_id);
        run.run_started_at_millis = Some(ctx1.saga_started_at_millis);
        run.state = Some(SagaStateEntry::Executing(executing));
    }
    let mut emitted1 = Vec::new();
    let notif = fail_step(
        &mut actor1,
        &who,
        &ctx1,
        StepError::Terminal {
            reason: "boom".into(),
        },
        105,
        &mut |e| emitted1.push(e),
    );
    assert!(
        matches!(notif, Notification::None),
        "fail_step on Completed run must return Notification::None"
    );
    assert!(
        emitted1.is_empty(),
        "fail_step on Completed run must emit no SagaQuarantined, got {emitted1:?}"
    );
    assert!(
        !actor1.is_saga_active_for_type(&ctx1.saga_type, ctx1.saga_id),
        "fail_step on Completed run must clear Executing volatile state to Completed"
    );

    // begin_step start failure on already-Completed journal
    let ctx2 = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(9021)
        .with_step_name("risk_check")
        .with_started_at_millis(100)
        .build();
    let mut actor2 = completed_write_fail_actor(&ctx2);
    let entries = actor2
        .saga_store()
        .read_for_saga_type(&ctx2.saga_type, ctx2.saga_id)
        .unwrap();
    let analysis = analyze_entries(&entries, Some(&ctx2));
    let mut emitted2 = Vec::new();
    let outcome = begin_step(
        &mut actor2,
        &who,
        &ctx2,
        &ctx2,
        &entries,
        &analysis,
        "start",
        105,
        &mut |e| emitted2.push(e),
        &mut |_a, _ev| Err("publish start failed".into()),
    );
    assert!(
        matches!(outcome, BeginStepOutcome::Ignored),
        "begin_step start failure on Completed run must return Ignored"
    );
    assert!(
        emitted2.is_empty(),
        "begin_step start failure on Completed run must emit no SagaQuarantined, got {emitted2:?}"
    );
    assert!(
        !actor2.is_saga_active_for_type(&ctx2.saga_type, ctx2.saga_id),
        "begin_step start failure on Completed run must clear Executing volatile state to Completed"
    );
}

#[test]
fn round11_accept_step_write_outage_completed_non_empty_comp_data_emits_quarantine() {
    let who = Who::from_parts("risk_check", "risk_check".into());
    let ctx = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(11_001)
        .with_step_name("risk_check")
        .with_started_at_millis(100)
        .build();
    let mut actor = completed_write_fail_actor(&ctx);
    let policy = crate::AcceptedStepPolicy::try_new(
        std::time::Duration::from_secs(1),
        std::time::Duration::from_secs(10),
        crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
    )
    .unwrap();
    let mut emitted = Vec::new();
    let notif = accept_step(
        &mut actor,
        &who,
        &ctx,
        vec![1],
        AcceptedOutput {
            execution_id: crate::StepExecutionId::new("exec-11001"),
            policy,
            compensation_data: vec![42, 43],
        },
        105,
        &mut |e| emitted.push(e),
    );
    assert!(
        matches!(notif, Notification::Quarantined(_)),
        "expected Notification::Quarantined on write outage with non-empty compensation_data"
    );
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
        "expected SagaQuarantined event to be emitted, got {emitted:?}"
    );
    let run = actor
        .saga_support()
        .run_state(&ctx.saga_type, ctx.saga_id)
        .expect("run state must exist");
    assert!(run.is_quarantined(), "volatile state must be quarantined");
    assert!(
        run.earliest_unpersisted_fence()
            .is_some_and(
                |f| f.context.saga_started_at_millis == ctx.saga_started_at_millis
                    && f.escalate_completed
            ),
        "must retain authoritative escalate_completed unpersisted fence"
    );
}

#[test]
fn round11_accept_step_pre_batch_error_retains_compensation_data_and_overrides_completed() {
    struct HealthyActor {
        saga: SagaParticipantSupport<InMemoryParticipantStore>,
    }
    impl HasSagaParticipantSupport for HealthyActor {
        type Store = InMemoryParticipantStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    impl SagaParticipant for HealthyActor {
        fn step_name(&self) -> &str {
            "risk_check"
        }
        fn saga_types(&self) -> &[&'static str] {
            &["order_lifecycle"]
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

    let who = Who::from_parts("risk_check", "risk_check".into());
    let ctx = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(11_002)
        .with_step_name("risk_check")
        .with_started_at_millis(100)
        .build();
    let mut actor = HealthyActor {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
    };
    actor
        .saga
        .store
        .append_batch_for_run(
            &ctx,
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
                    recorded_at_millis: ctx.saga_started_at_millis + 1,
                },
            ],
        )
        .unwrap();

    let policy = crate::AcceptedStepPolicy::try_new(
        std::time::Duration::from_secs(1),
        std::time::Duration::from_secs(10),
        crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
    )
    .unwrap();
    let mut emitted = Vec::new();
    let notif = accept_step(
        &mut actor,
        &who,
        &ctx,
        vec![1],
        AcceptedOutput {
            execution_id: crate::StepExecutionId::new(""),
            policy,
            compensation_data: vec![7, 8, 9],
        },
        105,
        &mut |e| emitted.push(e),
    );
    assert!(
        matches!(notif, Notification::Quarantined(_)),
        "expected Notification::Quarantined on pre-batch error with non-empty compensation_data"
    );
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
        "expected SagaQuarantined event, got {emitted:?}"
    );
    let entries = actor
        .saga
        .store
        .read_for_saga_type(&ctx.saga_type, ctx.saga_id)
        .unwrap();
    assert!(
        entries.iter().any(|e| matches!(
            &e.event,
            ParticipantEvent::ParticipantReconciliationEvidence { compensation_data, .. }
                if compensation_data == &vec![7, 8, 9]
        )),
        "expected durable ParticipantReconciliationEvidence with compensation_data, got {entries:?}"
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
}

#[test]
fn round11_post_effect_persist_result_write_outage_overrides_completed() {
    let who = Who::from_parts("risk_check", "risk_check".into());
    let ctx = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(11_003)
        .with_step_name("risk_check")
        .with_started_at_millis(100)
        .build();
    let mut actor = completed_write_fail_actor(&ctx);
    let result = StepResult {
        output: vec![1, 2],
        compensation_data: vec![3, 4],
        effect: Some("charge".into()),
        receipt: None,
    };
    let mut emitted = Vec::new();
    let res = persist_result(&mut actor, &who, &ctx, &result, 105, &mut |e| {
        emitted.push(e)
    });
    assert!(
        matches!(res, Err(Some(_))),
        "expected Err(Some(..)) on write outage with concurrent Completed, got {res:?}"
    );
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
        "expected SagaQuarantined event, got {emitted:?}"
    );
    let run = actor
        .saga_support()
        .run_state(&ctx.saga_type, ctx.saga_id)
        .expect("run state must exist");
    assert!(run.is_quarantined(), "volatile state must be quarantined");
    assert!(
        run.earliest_unpersisted_fence()
            .is_some_and(
                |f| f.context.saga_started_at_millis == ctx.saga_started_at_millis
                    && f.escalate_completed
            ),
        "must retain authoritative escalate_completed unpersisted fence"
    );
}

#[test]
fn round12_p1_1_dispatch_effect_panic_write_outage_overrides_completed() {
    use crate::JournalError;
    let who = Who::from_parts("risk_check", "risk_check".into());
    let ctx = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(12_001)
        .with_step_name("risk_check")
        .with_started_at_millis(100)
        .build();
    let make_dispatch = || PreparedDispatch {
        saga_input: vec![0],
        result: StepResult {
            output: vec![1, 2],
            compensation_data: vec![3, 4],
            effect: Some("charge".into()),
            receipt: None,
        },
    };

    // Case A: readable store with concurrent Completed tombstone + write outage.
    let mut actor = completed_write_fail_actor(&ctx);
    let mut emitted = Vec::new();
    let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        finish_dispatch_outcome(
            &mut actor,
            &who,
            &ctx,
            make_dispatch(),
            Err(Box::new("dispatch boom")),
            &mut |e| emitted.push(e),
        )
    }));
    assert!(panic_res.is_err(), "dispatch panic must re-unwind");
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
        "expected SagaQuarantined event on dispatch panic with concurrent Completed + write outage, got {emitted:?}"
    );
    let run = actor
        .saga_support()
        .run_state(&ctx.saga_type, ctx.saga_id)
        .expect("run state must exist");
    assert!(run.is_quarantined(), "volatile state must be quarantined");
    assert!(
        run.earliest_unpersisted_fence()
            .is_some_and(
                |f| f.context.saga_started_at_millis == ctx.saga_started_at_millis
                    && f.escalate_completed
            ),
        "dispatch panic write outage must retain authoritative escalate_completed fence"
    );

    // Case B: volatile Completed exact run + read error must NOT skip quarantine for dispatch panic.
    struct FailAllStore;
    impl ParticipantStore for FailAllStore {
        fn append_for_run(
            &self,
            _: &SagaContext,
            _: ParticipantEvent,
        ) -> Result<u64, JournalError> {
            Err(JournalError::Storage("write outage".into()))
        }
        fn append_batch_for_run(
            &self,
            _: &SagaContext,
            _: Vec<ParticipantEvent>,
        ) -> Result<Vec<u64>, JournalError> {
            Err(JournalError::Storage("write outage".into()))
        }
        fn append_batch_for_run_if_unchanged(
            &self,
            _: &SagaContext,
            _: Option<u64>,
            _: Vec<ParticipantEvent>,
        ) -> Result<Option<Vec<u64>>, JournalError> {
            Err(JournalError::Storage("write outage".into()))
        }
        fn read_for_saga_type(
            &self,
            _: &str,
            _: SagaId,
        ) -> Result<Vec<JournalEntry>, JournalError> {
            Err(JournalError::Storage("read outage".into()))
        }
        fn prune_for_saga_type(&self, _: &str, _: SagaId) -> Result<(), JournalError> {
            Err(JournalError::Storage("prune outage".into()))
        }
        fn check_and_mark_for_run(&self, _: &SagaContext, _: &str) -> Result<bool, JournalError> {
            Err(JournalError::Storage("idempotency outage".into()))
        }
        fn is_processed_for_run(&self, _: &SagaContext, _: &str) -> Result<bool, JournalError> {
            Err(JournalError::Storage("idempotency outage".into()))
        }
        fn mark_processed_for_run(&self, _: &SagaContext, _: &str) -> Result<(), JournalError> {
            Err(JournalError::Storage("idempotency outage".into()))
        }
        fn remove_processed_for_run(&self, _: &SagaContext, _: &str) -> Result<(), JournalError> {
            Err(JournalError::Storage("idempotency outage".into()))
        }
        fn list_sagas(&self) -> Result<Vec<SagaId>, JournalError> {
            Ok(Vec::new())
        }
        fn admit_and_record_intent(
            &self,
            _: &SagaContext,
            _: &str,
            _: &str,
        ) -> Result<crate::StoreAdmission, JournalError> {
            Err(JournalError::Storage("admit outage".into()))
        }
        fn unresolved_saga_ids(&self) -> Result<Vec<SagaId>, JournalError> {
            Ok(Vec::new())
        }
        fn compact_terminal_detail(&self, _: usize) -> Result<usize, JournalError> {
            Ok(0)
        }
        fn prune_resolved_before(&self, _: u64, _: usize) -> Result<usize, JournalError> {
            Ok(0)
        }
    }
    struct FailAllActor {
        saga: SagaParticipantSupport<FailAllStore>,
    }
    impl HasSagaParticipantSupport for FailAllActor {
        type Store = FailAllStore;
        fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
            &self.saga
        }
        fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
            &mut self.saga
        }
    }
    let ctx_b = DeterministicContextBuilder::default()
        .with_saga_type("order_lifecycle")
        .with_saga_id(12_002)
        .with_step_name("risk_check")
        .with_started_at_millis(200)
        .build();
    let mut actor_b = FailAllActor {
        saga: SagaParticipantSupport::new(FailAllStore),
    };
    {
        let run = actor_b
            .saga
            .ensure_run_state(&ctx_b.saga_type, ctx_b.saga_id);
        run.run_started_at_millis = Some(ctx_b.saga_started_at_millis);
        run.terminal_latch = Some(ParticipantTerminalKind::Completed);
    }
    let mut emitted_b = Vec::new();
    let panic_res_b = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        finish_dispatch_outcome(
            &mut actor_b,
            &who,
            &ctx_b,
            make_dispatch(),
            Err(Box::new("dispatch boom during read outage")),
            &mut |e| emitted_b.push(e),
        )
    }));
    assert!(panic_res_b.is_err(), "dispatch panic must re-unwind");
    assert!(
        emitted_b
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
        "dispatch panic with volatile Completed + read outage must still emit SagaQuarantined, got {emitted_b:?}"
    );
    let run_b = actor_b
        .saga_support()
        .run_state(&ctx_b.saga_type, ctx_b.saga_id)
        .expect("run state must exist");
    assert!(
        run_b.is_quarantined(),
        "volatile state must be quarantined even on read outage"
    );
    assert!(
        run_b
            .earliest_unpersisted_fence()
            .is_some_and(
                |f| f.context.saga_started_at_millis == ctx_b.saga_started_at_millis
                    && f.escalate_completed
            ),
        "dispatch panic read+write outage must record authoritative escalate_completed fence"
    );
}

#[test]
fn round20_2a_compensated_runs_without_terminal_broadcast_are_bounded() {
    let mut actor = TestParticipant {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()).with_latch_retention(2),
        ..TestParticipant::default()
    };
    let make_ctx = |id: u64| {
        DeterministicContextBuilder::default()
            .with_saga_type("order_lifecycle")
            .with_step_name("risk_check")
            .with_saga_id(id)
            .with_started_at_millis(100 * id)
            .build()
    };

    for id in 1..=10u64 {
        let ctx = make_ctx(id);
        handle_saga_event_with_emit(
            &mut actor,
            SagaChoreographyEvent::SagaStarted {
                context: ctx.clone(),
                payload: vec![7],
            },
            |_| {},
        );
        handle_saga_event_with_emit(
            &mut actor,
            SagaChoreographyEvent::CompensationRequested {
                context: ctx,
                failed_step: "downstream".into(),
                reason: "boom".into(),
                failure: crate::SagaFailureDetails {
                    step_name: "downstream".into(),
                    participant_id: "downstream".into(),
                    error_code: None,
                    error_message: "boom".into(),
                    at_millis: 100 * id + 1,
                },
                steps_to_compensate: vec!["risk_check".into()],
            },
            |_| {},
        );
    }

    // Complete 2 more forward sagas to flush completed_fifo.
    for id in 11..=12u64 {
        let ctx = make_ctx(id);
        handle_saga_event_with_emit(
            &mut actor,
            SagaChoreographyEvent::SagaStarted {
                context: ctx,
                payload: vec![7],
            },
            |_| {},
        );
    }

    let count = actor.saga_support().volatile_run_count();
    assert!(
        count <= 4,
        "compensated runs without SagaFailed broadcast must stay bounded by latch retention (got {count})"
    );
}

#[test]
fn round20_2b_executing_runs_above_limit_then_failed_are_bounded() {
    let mut actor = TestParticipant {
        saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()).with_latch_retention(2),
        ..TestParticipant::default()
    };
    let make_ctx = |id: u64| {
        DeterministicContextBuilder::default()
            .with_saga_type("order_lifecycle")
            .with_step_name("risk_check")
            .with_saga_id(id)
            .with_started_at_millis(100 * id)
            .build()
    };

    for id in 1..=10u64 {
        let ctx = make_ctx(id);
        let now = 100 * id;
        let _ = crate::SagaStateExt::accept_step(
            &mut actor,
            ctx,
            "risk_check".into(),
            crate::StepExecutionId::new(format!("exec-{id}")),
            crate::AcceptedStepPolicy {
                idle_timeout: std::time::Duration::from_secs(60),
                hard_timeout: std::time::Duration::from_secs(120),
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
            },
            vec![1],
            vec![9],
            now,
        )
        .unwrap();
    }

    for id in 1..=10u64 {
        let _ = crate::SagaStateExt::accepted_step(
            &mut actor,
            "order_lifecycle",
            SagaId::new(id),
            crate::StepExecutionId::new(format!("exec-{id}")),
        )
        .fail(crate::AcceptedStepFailure {
            failed_at_millis: 100 * id + 1,
            reason: "failed".into(),
            requires_compensation: false,
        })
        .unwrap();
    }

    let count = actor.saga_support().volatile_run_count();
    assert!(
        count <= 2,
        "executing runs evicted above limit then failed must stay bounded by latch retention (got {count})"
    );
}
