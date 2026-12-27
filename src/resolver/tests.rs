use std::collections::HashSet;
use std::time::Duration;

use crate::{
    AcceptedStepTimeoutOutcome, DependencySpec, ParticipantTerminalKind, SagaChoreographyEvent,
    SagaContext, SagaId, SagaWorkflowStepContract, StepExecutionId,
};

use super::{
    FailureAuthority, ResolutionPhase, SuccessCriteria, TERMINAL_RESOLVER_STEP, TerminalPolicy,
    TerminalResolver,
};

static OPEN_POSITION_STEPS: &[SagaWorkflowStepContract] = &[
    SagaWorkflowStepContract {
        step_name: "risk_check",
        participant_id: "account-balance",
        depends_on: DependencySpec::OnSagaStart,
    },
    SagaWorkflowStepContract {
        step_name: "positions_check",
        participant_id: "positions",
        depends_on: DependencySpec::OnSagaStart,
    },
    SagaWorkflowStepContract {
        step_name: "universe_filter_hold",
        participant_id: "options-universe",
        depends_on: DependencySpec::OnSagaStart,
    },
    SagaWorkflowStepContract {
        step_name: "book_snapshot_check",
        participant_id: "options-books",
        depends_on: DependencySpec::AllOf(&[
            "risk_check",
            "positions_check",
            "universe_filter_hold",
        ]),
    },
    SagaWorkflowStepContract {
        step_name: "create_order",
        participant_id: "order-manager",
        depends_on: DependencySpec::After("book_snapshot_check"),
    },
];

fn open_position_policy(stalled_timeout: Duration) -> TerminalPolicy {
    let mut required_steps = HashSet::new();
    required_steps.insert("create_order".into());
    TerminalPolicy {
        saga_type: "order_lifecycle".into(),
        policy_id: "open_position/default".into(),
        failure_authority: FailureAuthority::AnyParticipant,
        success_criteria: SuccessCriteria::AllOf(required_steps),
        overall_timeout: Duration::from_secs(5),
        stalled_timeout,
        workflow_steps: std::borrow::Cow::Borrowed(OPEN_POSITION_STEPS),
    }
}

fn ctx(step: &str) -> SagaContext {
    // One fixed run identity: contexts of a single saga share a start time.
    static RUN_STARTED_AT: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    let run_started_at = *RUN_STARTED_AT.get_or_init(SagaContext::now_millis);
    SagaContext {
        saga_id: SagaId::new(9),
        saga_type: "order_lifecycle".into(),
        step_name: step.into(),
        correlation_id: 9,
        causation_id: 9,
        trace_id: 9,
        step_index: 0,
        attempt: 0,
        initiator_peer_id: [0; 32],
        saga_started_at_millis: run_started_at,
        event_timestamp_millis: SagaContext::now_millis(),
    }
}

fn ctx_at(
    step: &str,
    saga_id: u64,
    started_at_millis: u64,
    event_timestamp_millis: u64,
) -> SagaContext {
    SagaContext {
        saga_id: SagaId::new(saga_id),
        saga_type: "order_lifecycle".into(),
        step_name: step.into(),
        correlation_id: saga_id,
        causation_id: saga_id,
        trace_id: saga_id,
        step_index: 0,
        attempt: 0,
        initiator_peer_id: [0; 32],
        saga_started_at_millis: started_at_millis,
        event_timestamp_millis,
    }
}

fn completed_effect(base: &SagaContext, step: &str) -> SagaChoreographyEvent {
    SagaChoreographyEvent::StepCompleted {
        context: base.next_step_unchecked(step),
        output: Vec::new(),
        saga_input: Vec::new(),
        compensation_available: true,
        has_declared_effect: false,
    }
}

fn complete_open_position_run(resolver: &mut TerminalResolver, saga_id: u64, started_at: u64) {
    let start = SagaChoreographyEvent::SagaStarted {
        context: ctx_at("risk_check", saga_id, started_at, started_at),
        payload: vec![],
    };
    assert!(resolver.ingest_at(&start, started_at).is_empty());

    let (last, prerequisites) = OPEN_POSITION_STEPS.split_last().unwrap();
    for step in prerequisites {
        let at = started_at + 1;
        let context = ctx_at(step.step_name, saga_id, started_at, at);
        let completed = SagaChoreographyEvent::step_completed(context, vec![], vec![], true);
        assert!(resolver.ingest_at(&completed, at).is_empty());
    }
    let at = started_at + 2;
    let context = ctx_at(last.step_name, saga_id, started_at, at);
    let completed = SagaChoreographyEvent::step_completed(context, vec![], vec![], false);
    assert!(matches!(
        resolver.ingest_at(&completed, at).as_slice(),
        [SagaChoreographyEvent::SagaCompleted { .. }]
    ));
}

fn completed_irreversible_effect(base: &SagaContext, step: &str) -> SagaChoreographyEvent {
    SagaChoreographyEvent::StepCompleted {
        context: base.next_step_unchecked(step),
        output: Vec::new(),
        saga_input: Vec::new(),
        compensation_available: false,
        has_declared_effect: true,
    }
}

fn compensating_failure(base: &SagaContext, step: &str) -> SagaChoreographyEvent {
    SagaChoreographyEvent::StepFailed {
        context: base.next_step_unchecked(step),
        participant_id: step.into(),
        error_code: None,
        error: "boom".into(),
        requires_compensation: true,
    }
}

fn singleton_request(step: &str) -> impl Fn(&[SagaChoreographyEvent]) -> bool + '_ {
    move |events| {
        matches!(
            events,
            [SagaChoreographyEvent::CompensationRequested { steps_to_compensate, .. }]
                if steps_to_compensate.as_slice() == [Box::<str>::from(step)]
        )
    }
}

fn accepted_potential(base: &SagaContext, step: &str) -> SagaChoreographyEvent {
    SagaChoreographyEvent::StepAccepted {
        context: base.next_step_unchecked(step),
        participant_id: step.into(),
        execution_id: StepExecutionId::new(format!("exec-{step}")),
        deadline_at_millis: u64::MAX / 2,
        hard_deadline_at_millis: u64::MAX / 2,
        timeouts_enabled: true,
        timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
        compensation_available: true,
    }
}

fn safe_rejection(base: &SagaContext, step: &str) -> SagaChoreographyEvent {
    SagaChoreographyEvent::StepFailed {
        context: base.next_step_unchecked(step),
        participant_id: step.into(),
        error_code: None,
        error: "safe rejection".into(),
        requires_compensation: false,
    }
}

fn undone(base: &SagaContext, step: &str) -> SagaChoreographyEvent {
    SagaChoreographyEvent::CompensationCompleted {
        context: base.next_step_unchecked(step),
    }
}

#[test]
fn restore_replays_settled_history_before_expiring_active_work() {
    let now = SagaContext::now_millis();
    let past = now.saturating_sub(60_000);
    let mut policy = open_position_policy(Duration::from_secs(5));
    policy.overall_timeout = Duration::from_millis(100);
    let mut events = Vec::new();
    // Each disposition used to invent a different outcome while replaying
    // the late sibling, before seeing the recorded completion/terminal.
    for (id, disposition) in [
        (80, AcceptedStepTimeoutOutcome::QuarantineSaga),
        (
            81,
            AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: false,
            },
        ),
        (
            82,
            AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: true,
            },
        ),
    ] {
        events.extend([
            SagaChoreographyEvent::SagaStarted {
                context: ctx_at("risk_check", id, past, past),
                payload: vec![],
            },
            SagaChoreographyEvent::StepCompleted {
                context: ctx_at("risk_check", id, past, past + 1),
                output: vec![],
                saga_input: vec![],
                compensation_available: true,
                has_declared_effect: false,
            },
            SagaChoreographyEvent::StepAccepted {
                context: ctx_at("create_order", id, past, past + 2),
                participant_id: "order-manager".into(),
                execution_id: StepExecutionId::new(format!("historical-{id}")),
                deadline_at_millis: past + 10,
                hard_deadline_at_millis: past + 20,
                timeouts_enabled: true,
                timeout_outcome: disposition,
                compensation_available: true,
            },
            SagaChoreographyEvent::StepStarted {
                context: ctx_at("sibling", id, past, past + 200),
            },
            SagaChoreographyEvent::StepCompleted {
                context: ctx_at("create_order", id, past, past + 201),
                output: vec![],
                saga_input: vec![],
                compensation_available: true,
                has_declared_effect: false,
            },
            SagaChoreographyEvent::SagaCompleted {
                context: ctx_at(TERMINAL_RESOLVER_STEP, id, past, past + 202),
            },
        ]);
    }
    // The unresolved control must still expire after all facts are loaded.
    events.push(SagaChoreographyEvent::SagaStarted {
        context: ctx_at("risk_check", 83, past, past),
        payload: vec![],
    });
    let (mut restored, out) = TerminalResolver::restore_from_events(policy, &events);
    assert!(
        out.iter()
            .all(|event| event.context().saga_id == SagaId::new(83)),
        "settled history must not emit timeout/undo/quarantine events: {out:?}"
    );
    assert!(
        matches!(out.as_slice(), [SagaChoreographyEvent::SagaFailed { reason, .. }]
        if reason.contains("overall_timeout")),
        "active run must expire once: {out:?}"
    );
    assert!(
        restored.poll_timeouts().is_empty(),
        "expiry must be latched"
    );
}

#[test]
fn restore_does_not_quarantine_recorded_completed_compensation() {
    let past = SagaContext::now_millis().saturating_sub(60_000);
    let events = vec![
        SagaChoreographyEvent::SagaStarted {
            context: ctx_at("risk_check", 84, past, past),
            payload: vec![],
        },
        SagaChoreographyEvent::StepCompleted {
            context: ctx_at("risk_check", 84, past, past + 1),
            output: vec![],
            saga_input: vec![],
            compensation_available: true,
            has_declared_effect: false,
        },
        SagaChoreographyEvent::StepFailed {
            context: ctx_at("create_order", 84, past, past + 2),
            participant_id: "order-manager".into(),
            error_code: None,
            error: "rejected".into(),
            requires_compensation: true,
        },
        SagaChoreographyEvent::CompensationRequested {
            context: ctx_at(TERMINAL_RESOLVER_STEP, 84, past, past + 2),
            failed_step: "create_order".into(),
            reason: "rejected".into(),
            failure: crate::SagaFailureDetails {
                step_name: "create_order".into(),
                participant_id: "order-manager".into(),
                error_code: None,
                error_message: "rejected".into(),
                at_millis: past + 2,
            },
            steps_to_compensate: vec!["risk_check".into()],
        },
        SagaChoreographyEvent::CompensationAccepted {
            context: ctx_at("risk_check", 84, past, past + 3),
            participant_id: "account-balance".into(),
            execution_id: StepExecutionId::new("historical-undo"),
            deadline_at_millis: past + 10,
            hard_deadline_at_millis: past + 20,
        },
        SagaChoreographyEvent::StepCompleted {
            context: ctx_at("sibling", 84, past, past + 200),
            output: vec![],
            saga_input: vec![],
            compensation_available: false,
            has_declared_effect: false,
        },
        SagaChoreographyEvent::CompensationCompleted {
            context: ctx_at("risk_check", 84, past, past + 201),
        },
        SagaChoreographyEvent::SagaFailed {
            context: ctx_at(TERMINAL_RESOLVER_STEP, 84, past, past + 202),
            reason: "compensation finished after failure at step=create_order".into(),
            failure: Some(crate::SagaFailureDetails {
                step_name: "create_order".into(),
                participant_id: "order-manager".into(),
                error_code: None,
                error_message: "rejected".into(),
                at_millis: past + 2,
            }),
        },
    ];
    let (mut restored, out) = TerminalResolver::restore_from_events(
        open_position_policy(Duration::from_secs(5)),
        &events,
    );
    assert!(
        out.is_empty(),
        "settled undo must not invent output: {out:?}"
    );
    assert!(restored.poll_timeouts().is_empty());
}

#[test]
fn restore_observes_retained_run_identity_floor() {
    // Larger than the entire concurrent burst, so allocations alone cannot
    // accidentally satisfy this assertion without observing the floor.
    let token = SagaContext::next_run_start_millis() + 1_000_000;
    let events = [SagaChoreographyEvent::SagaCompleted {
        context: ctx_at(TERMINAL_RESOLVER_STEP, 86, token, SagaContext::now_millis()),
    }];
    let (_, out) = TerminalResolver::restore_from_events(
        open_position_policy(Duration::from_secs(5)),
        &events,
    );
    assert!(out.is_empty());
    assert!(SagaContext::next_run_start_millis() > token);
}

#[test]
fn logical_run_token_does_not_delay_overall_timeout() {
    let observed = SagaContext::now_millis();
    let token = observed + 50_000;
    let mut policy = open_position_policy(Duration::from_secs(60));
    policy.overall_timeout = Duration::from_millis(100);
    let mut resolver = TerminalResolver::new(policy);
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::SagaStarted {
                    context: ctx_at("risk_check", 85, token, observed),
                    payload: vec![],
                },
                observed
            )
            .is_empty()
    );
    let state = &resolver.states[&SagaId::new(85)];
    assert_eq!(state.run_started_at_millis, token);
    assert_eq!(state.overall_anchor_millis, observed);
    assert_eq!(state.last_progress_at_millis, observed);
    assert!(resolver.poll_timeouts_at(observed + 100).is_empty());
    assert!(
        matches!(resolver.poll_timeouts_at(observed + 101).as_slice(),
        [SagaChoreographyEvent::SagaFailed { reason, .. }] if reason.contains("overall_timeout"))
    );
    assert!(resolver.poll_timeouts_at(observed + 102).is_empty());
}

#[test]
fn allof_success_emits_single_saga_completed() {
    let mut required: HashSet<Box<str>> = HashSet::new();
    required.insert("a".into());
    required.insert("b".into());
    let policy = TerminalPolicy {
        saga_type: "order_lifecycle".into(),
        policy_id: "test".into(),
        failure_authority: FailureAuthority::AnyParticipant,
        success_criteria: SuccessCriteria::AllOf(required),
        overall_timeout: Duration::from_secs(60),
        stalled_timeout: Duration::from_secs(60),
        workflow_steps: std::borrow::Cow::Borrowed(&[]),
    };
    let mut resolver = TerminalResolver::new(policy);

    let out1 = resolver.ingest(&SagaChoreographyEvent::StepCompleted {
        context: ctx("a"),
        output: vec![],
        saga_input: vec![],
        compensation_available: false,
        has_declared_effect: false,
    });
    assert!(out1.is_empty());

    let out2 = resolver.ingest(&SagaChoreographyEvent::StepCompleted {
        context: ctx("b"),
        output: vec![],
        saga_input: vec![],
        compensation_available: false,
        has_declared_effect: false,
    });
    assert!(matches!(
        out2.first(),
        Some(SagaChoreographyEvent::SagaCompleted { .. })
    ));
}

#[test]
fn reverse_replay_waits_for_every_required_ancestor() {
    let policy = open_position_policy(Duration::from_secs(5));
    let now = SagaContext::now_millis();
    let base = ctx_at("risk_check", 1790, now, now);
    let order = completed_effect(&base, "create_order");
    let history = [
        SagaChoreographyEvent::SagaStarted {
            context: base.clone(),
            payload: vec![],
        },
        order.clone(),
        order.clone(),
        completed_effect(&base, "book_snapshot_check"),
        completed_effect(&base, "universe_filter_hold"),
        completed_effect(&base, "positions_check"),
    ];
    let mut resolver = TerminalResolver::new(policy.clone());
    assert!(resolver.restore_for_recovery(&history).is_empty());
    let root = completed_effect(&base, "risk_check");
    let done = resolver.ingest_at(&root, now + 1);
    assert!(matches!(
        done.as_slice(),
        [SagaChoreographyEvent::SagaCompleted { .. }]
    ));
    assert!(resolver.ingest_at(&root, now + 2).is_empty());
    assert!(resolver.ingest_at(&order, now + 3).is_empty());

    let mut compacted = TerminalResolver::new(policy);
    assert!(compacted.restore_for_recovery(&done).is_empty());
    assert!(compacted.ingest_at(&order, now + 4).is_empty());
    assert_eq!(
        compacted.states[&base.saga_id].terminal_kind(),
        Some(ParticipantTerminalKind::Completed)
    );
}

#[test]
fn anyof_and_quorum_count_only_distinct_steps_with_satisfied_paths() {
    static STEPS: &[SagaWorkflowStepContract] = &[
        SagaWorkflowStepContract {
            step_name: "blocked_root",
            participant_id: "p1",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "ready_root",
            participant_id: "p2",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "blocked_branch",
            participant_id: "p3",
            depends_on: DependencySpec::After("blocked_root"),
        },
        SagaWorkflowStepContract {
            step_name: "ready_branch",
            participant_id: "p4",
            depends_on: DependencySpec::After("ready_root"),
        },
        SagaWorkflowStepContract {
            step_name: "join",
            participant_id: "p5",
            depends_on: DependencySpec::AnyOf(&["blocked_branch", "ready_branch"]),
        },
    ];
    for criteria in [
        SuccessCriteria::AnyOf(HashSet::from(["blocked_branch".into(), "join".into()])),
        SuccessCriteria::Quorum {
            group_steps: HashSet::from([
                "blocked_branch".into(),
                "ready_branch".into(),
                "join".into(),
            ]),
            required_count: 2,
        },
    ] {
        let policy = TerminalPolicy::try_new(
            "order_lifecycle".into(),
            "branch_success".into(),
            FailureAuthority::AnyParticipant,
            criteria,
            Duration::from_secs(5),
            Duration::from_secs(5),
            STEPS,
        )
        .expect("valid workflow graph");
        let mut resolver = TerminalResolver::new(policy);
        let base = ctx_at("ready_root", 1791, 1_000, 1_000);
        let started = SagaChoreographyEvent::SagaStarted {
            context: base.clone(),
            payload: vec![],
        };
        assert!(resolver.ingest_at(&started, 1_000).is_empty());
        for step in [
            "blocked_branch",
            "ready_branch",
            "ready_root",
            "ready_branch",
        ] {
            let out = resolver.ingest_at(&completed_effect(&base, step), 1_001);
            assert!(out.is_empty(), "unexpected terminal after {step}: {out:?}");
        }
        let done = resolver.ingest_at(&completed_effect(&base, "join"), 1_002);
        assert!(matches!(
            done.as_slice(),
            [SagaChoreographyEvent::SagaCompleted { .. }]
        ));
    }
}

#[test]
fn delivery_receipt_requires_transitive_dependencies_to_mark_work_expected() {
    let mut steps = OPEN_POSITION_STEPS.to_vec();
    steps
        .iter_mut()
        .find(|step| step.step_name == "create_order")
        .unwrap()
        .depends_on = DependencySpec::AllOf(&["book_snapshot_check", "risk_check"]);
    let policy = open_position_policy(Duration::from_secs(5))
        .try_with_owned_workflow_steps(steps)
        .expect("valid workflow graph");
    let mut resolver = TerminalResolver::new(policy);
    let base = ctx_at("risk_check", 1792, 1_000, 1_000);
    let started = SagaChoreographyEvent::SagaStarted {
        context: base.clone(),
        payload: vec![],
    };
    let book = completed_effect(&base, "book_snapshot_check");
    let risk = completed_effect(&base, "risk_check");
    let delivered = HashSet::from([std::sync::Arc::from("create_order")]);
    assert!(resolver.ingest_at(&started, 1_000).is_empty());
    assert!(resolver.ingest_at(&book, 1_001).is_empty());
    assert!(resolver.ingest_at(&risk, 1_002).is_empty());
    resolver.record_recovered_delivery(&risk, &delivered);
    assert!(!resolver.states[&base.saga_id].has_flag("create_order", super::StepFlags::EXPECTED));

    for step in ["positions_check", "universe_filter_hold"] {
        assert!(
            resolver
                .ingest_at(&completed_effect(&base, step), 1_003)
                .is_empty()
        );
    }
    resolver.record_recovered_delivery(&book, &delivered);
    assert!(resolver.states[&base.saga_id].has_flag("create_order", super::StepFlags::EXPECTED));
}

#[test]
fn step_failed_without_compensation_is_terminal() {
    let mut resolver = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());
    let out = resolver.ingest(&SagaChoreographyEvent::StepFailed {
        context: ctx("a"),
        participant_id: "actor-a".into(),
        error_code: Some("TEMP".into()),
        error: "try again".into(),
        requires_compensation: false,
    });
    assert!(matches!(
        out.first(),
        Some(SagaChoreographyEvent::SagaFailed { reason, .. }) if reason.as_ref() == "try again"
    ));
}

#[test]
fn non_authoritative_step_failure_is_ignored() {
    let mut only_steps = HashSet::new();
    only_steps.insert("allowed".into());
    let policy = TerminalPolicy {
        saga_type: "order_lifecycle".into(),
        policy_id: "test".into(),
        failure_authority: FailureAuthority::OnlySteps(only_steps),
        success_criteria: SuccessCriteria::AnyOf(HashSet::new()),
        overall_timeout: Duration::from_secs(30),
        stalled_timeout: Duration::from_secs(30),
        workflow_steps: std::borrow::Cow::Borrowed(&[]),
    };
    let mut resolver = TerminalResolver::new(policy);
    let out = resolver.ingest(&SagaChoreographyEvent::StepFailed {
        context: ctx("denied"),
        participant_id: "actor-a".into(),
        error_code: None,
        error: "no".into(),
        requires_compensation: false,
    });
    assert!(out.is_empty());
}

#[test]
fn authoritative_quarantine_is_absorbing_live_and_after_restore() {
    let mut required_steps = HashSet::new();
    required_steps.insert("create_order".into());
    let policy = TerminalPolicy {
        saga_type: "order_lifecycle".into(),
        policy_id: "absorbing".into(),
        failure_authority: FailureAuthority::AnyParticipant,
        success_criteria: SuccessCriteria::AllOf(required_steps),
        overall_timeout: Duration::from_millis(100),
        stalled_timeout: Duration::from_secs(60),
        workflow_steps: std::borrow::Cow::Borrowed(&[]),
    };
    let started = SagaChoreographyEvent::SagaStarted {
        context: ctx_at("risk_check", 9, 1_000, 1_000),
        payload: Vec::new(),
    };
    let quarantined = SagaChoreographyEvent::SagaQuarantined {
        context: ctx_at("participant", 9, 1_000, 1_010),
        reason: "ambiguous".into(),
        step: "create_order".into(),
        participant_id: "order-manager".into(),
    };
    let late_completed = SagaChoreographyEvent::StepCompleted {
        context: ctx_at("create_order", 9, 1_000, 1_020),
        output: vec![],
        saga_input: vec![],
        compensation_available: false,
        has_declared_effect: false,
    };

    let mut resolver = TerminalResolver::new(policy.clone());
    assert!(resolver.ingest_at(&started, 1_000).is_empty());
    assert!(resolver.ingest_at(&quarantined, 1_010).is_empty());
    let late = resolver.ingest_at(&late_completed, 1_020);
    assert!(
        late.is_empty(),
        "late completion after quarantine: {late:?}"
    );
    let timed_out = resolver.poll_timeouts_at(5_000);
    assert!(
        timed_out.is_empty(),
        "timeout after quarantine: {timed_out:?}"
    );

    let (mut restored, unpublished) =
        TerminalResolver::restore_from_events(policy, std::slice::from_ref(&quarantined));
    assert!(unpublished.is_empty(), "restore emitted: {unpublished:?}");
    assert!(restored.poll_timeouts_at(5_000).is_empty());
    assert!(restored.ingest_at(&late_completed, 5_000).is_empty());
}

#[test]
fn hard_timeout_triggers_without_new_events() {
    let mut required_steps = HashSet::new();
    required_steps.insert("create_order".into());
    let policy = TerminalPolicy {
        saga_type: "order_lifecycle".into(),
        policy_id: "hard-timeout".into(),
        failure_authority: FailureAuthority::AnyParticipant,
        success_criteria: SuccessCriteria::AllOf(required_steps),
        overall_timeout: Duration::from_millis(100),
        stalled_timeout: Duration::from_secs(60),
        workflow_steps: std::borrow::Cow::Borrowed(&[]),
    };
    let mut resolver = TerminalResolver::new(policy);
    let start = SagaChoreographyEvent::SagaStarted {
        context: ctx_at("risk_check", 9, 1_000, 1_000),
        payload: Vec::new(),
    };
    let _ = resolver.ingest_at(&start, 1_000);

    assert!(resolver.poll_timeouts_at(1_099).is_empty());
    let timed_out = resolver.poll_timeouts_at(1_101);
    assert!(
        matches!(
            timed_out.first(),
            Some(SagaChoreographyEvent::SagaFailed { reason, .. })
            if reason.as_ref().contains("overall_timeout")
        ),
        "expected hard-timeout failure, got: {timed_out:?}"
    );
}

#[test]
fn accepted_step_idle_timeout_is_enforced_by_terminal_resolver() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(5)));
    let start = SagaChoreographyEvent::SagaStarted {
        context: ctx_at("create_order", 9, 1_000, 1_000),
        payload: Vec::new(),
    };
    let _ = resolver.ingest_at(&start, 1_000);
    let accepted = SagaChoreographyEvent::StepAccepted {
        context: ctx_at("create_order", 9, 1_000, 1_010),
        participant_id: "order-manager".into(),
        execution_id: StepExecutionId::new("external-9"),
        deadline_at_millis: 1_110,
        hard_deadline_at_millis: 1_300,
        timeouts_enabled: true,
        timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
            requires_compensation: false,
        },
        compensation_available: false,
    };
    let _ = resolver.ingest_at(&accepted, 1_010);

    assert!(resolver.poll_timeouts_at(1_110).is_empty());
    let timed_out = resolver.poll_timeouts_at(1_111);
    assert!(matches!(
        timed_out.as_slice(),
        [SagaChoreographyEvent::StepFailed { error_code: Some(code), requires_compensation: false, .. },
         SagaChoreographyEvent::SagaFailed { reason, failure: Some(failure), .. }]
            if code.as_ref() == "idle" && reason.contains("accepted step idle timeout")
                && failure.step_name.as_ref() == "create_order"
                && failure.participant_id.as_ref() == "order-manager"
    ));
}

#[test]
fn accepted_step_hard_timeout_can_quarantine_from_terminal_resolver() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(5)));
    let start = SagaChoreographyEvent::SagaStarted {
        context: ctx_at("create_order", 9, 1_000, 1_000),
        payload: Vec::new(),
    };
    let _ = resolver.ingest_at(&start, 1_000);
    let accepted = SagaChoreographyEvent::StepAccepted {
        context: ctx_at("create_order", 9, 1_000, 1_010),
        participant_id: "order-manager".into(),
        execution_id: StepExecutionId::new("external-9"),
        deadline_at_millis: 1_110,
        hard_deadline_at_millis: 1_120,
        timeouts_enabled: true,
        timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
        compensation_available: false,
    };
    let _ = resolver.ingest_at(&accepted, 1_010);

    let timed_out = resolver.poll_timeouts_at(1_121);
    assert!(matches!(
        timed_out.as_slice(),
        [SagaChoreographyEvent::SagaQuarantined { reason, step, participant_id, .. }]
            if reason.contains("accepted step hard timeout")
                && step.as_ref() == "create_order"
                && participant_id.as_ref() == "order-manager"
    ));
}

#[test]
fn accepted_step_quarantine_timeout_ignores_failure_authority() {
    let mut denied_steps = HashSet::new();
    denied_steps.insert("create_order".into());
    let mut required_steps = HashSet::new();
    required_steps.insert("create_order".into());
    let policy = TerminalPolicy {
        saga_type: "order_lifecycle".into(),
        policy_id: "accepted-timeout-deny".into(),
        failure_authority: FailureAuthority::DenySteps(denied_steps),
        success_criteria: SuccessCriteria::AllOf(required_steps),
        overall_timeout: Duration::from_secs(5),
        stalled_timeout: Duration::from_secs(5),
        workflow_steps: std::borrow::Cow::Borrowed(&[]),
    };
    let mut resolver = TerminalResolver::new(policy);
    let start = SagaChoreographyEvent::SagaStarted {
        context: ctx_at("create_order", 9, 1_000, 1_000),
        payload: Vec::new(),
    };
    let _ = resolver.ingest_at(&start, 1_000);
    let accepted = SagaChoreographyEvent::StepAccepted {
        context: ctx_at("create_order", 9, 1_000, 1_010),
        participant_id: "order-manager".into(),
        execution_id: StepExecutionId::new("external-9"),
        deadline_at_millis: 1_110,
        hard_deadline_at_millis: 1_120,
        timeouts_enabled: true,
        timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
        compensation_available: false,
    };
    let _ = resolver.ingest_at(&accepted, 1_010);

    let timed_out = resolver.poll_timeouts_at(1_121);
    assert!(matches!(
        timed_out.as_slice(),
        [SagaChoreographyEvent::SagaQuarantined { step, participant_id, .. }]
            if step.as_ref() == "create_order"
                && participant_id.as_ref() == "order-manager"
    ));
}

#[test]
fn non_authoritative_accepted_timeout_does_not_swallow_sibling_timeout_events() {
    let mut authorized = HashSet::new();
    authorized.insert("create_order".into());
    let mut required = HashSet::new();
    required.insert("create_order".into());
    let policy = TerminalPolicy {
        saga_type: "order_lifecycle".into(),
        policy_id: "accepted-timeout/sibling".into(),
        failure_authority: FailureAuthority::OnlySteps(authorized),
        success_criteria: SuccessCriteria::AllOf(required),
        overall_timeout: Duration::from_secs(5),
        stalled_timeout: Duration::from_secs(5),
        workflow_steps: std::borrow::Cow::Borrowed(OPEN_POSITION_STEPS),
    };
    let mut resolver = TerminalResolver::new(policy);
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::SagaStarted {
            context: ctx_at("risk_check", 19, 1_000, 1_000),
            payload: Vec::new(),
        },
        1_000,
    );
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepCompleted {
            context: ctx_at("risk_check", 19, 1_000, 1_010),
            output: Vec::new(),
            saga_input: Vec::new(),
            compensation_available: true,
            has_declared_effect: false,
        },
        1_010,
    );
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: ctx_at("positions_check", 19, 1_000, 1_020),
            participant_id: "positions".into(),
            execution_id: StepExecutionId::new("external-positions"),
            deadline_at_millis: 1_100,
            hard_deadline_at_millis: 1_500,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: false,
            },
            compensation_available: false,
        },
        1_020,
    );
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: ctx_at("create_order", 19, 1_000, 1_030),
            participant_id: "order-manager".into(),
            execution_id: StepExecutionId::new("external-order"),
            deadline_at_millis: 1_100,
            hard_deadline_at_millis: 1_500,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: true,
            },
            compensation_available: false,
        },
        1_030,
    );

    let timed_out = resolver.poll_timeouts_at(1_101);
    assert!(
        matches!(
            timed_out.iter().find(|event| matches!(event, SagaChoreographyEvent::CompensationRequested { .. })),
            Some(SagaChoreographyEvent::CompensationRequested { failed_step, steps_to_compensate, .. })
                if failed_step.as_ref() == "create_order"
                    && steps_to_compensate.as_slice() == ["create_order".into()]
        ),
        "accepted primary timeout requiring compensation must be undone first: {timed_out:?}"
    );
    assert_eq!(
        timed_out
            .iter()
            .filter(|event| matches!(event, SagaChoreographyEvent::StepFailed { .. }))
            .count(),
        2,
        "both step dispositions must reach their owners without granting sibling failure authority"
    );
    let next = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationCompleted {
            context: ctx_at("create_order", 19, 1_000, 1_102),
        },
        1_102,
    );
    assert!(singleton_request("risk_check")(&next), "{next:?}");
}

#[test]
fn rejected_accepted_sibling_has_no_undo_obligation_without_saga_failure_authority() {
    for timeout in [false, true] {
        // Leave workflow_steps empty so the non-authoritative sibling does not make
        // the workflow DAG unwinnable before create_order fails.
        let mut policy =
            open_position_policy(Duration::from_secs(5)).with_workflow_steps_unchecked(&[]);
        policy.failure_authority =
            FailureAuthority::OnlySteps(HashSet::from(["create_order".into()]));
        let mut resolver = TerminalResolver::new(policy);
        let seed = ctx_at("create_order", 20, 1_000, 1_000);
        resolver.ingest_at(
            &SagaChoreographyEvent::SagaStarted {
                context: seed.clone(),
                payload: vec![],
            },
            1_000,
        );
        resolver.ingest_at(
            &SagaChoreographyEvent::StepAccepted {
                context: ctx_at("risk_check", 20, 1_000, 1_010),
                participant_id: "risk".into(),
                execution_id: StepExecutionId::new("risk-potential"),
                deadline_at_millis: 1_100,
                hard_deadline_at_millis: 1_500,
                timeouts_enabled: true,
                timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: false,
                },
                compensation_available: true,
            },
            1_010,
        );
        if timeout {
            let _ = resolver.poll_timeouts_at(1_101);
        } else {
            assert!(
                resolver
                    .ingest_at(
                        &SagaChoreographyEvent::StepFailed {
                            context: ctx_at("risk_check", 20, 1_000, 1_100),
                            participant_id: "risk".into(),
                            error: "remote rejected".into(),
                            error_code: None,
                            requires_compensation: false,
                        },
                        1_100
                    )
                    .is_empty()
            );
        }
        let out = resolver.ingest_at(
            &SagaChoreographyEvent::StepFailed {
                context: ctx_at("create_order", 20, 1_000, 1_110),
                participant_id: "order".into(),
                error: "safe rejection".into(),
                error_code: None,
                requires_compensation: false,
            },
            1_110,
        );
        assert!(
            matches!(out.as_slice(), [SagaChoreographyEvent::SagaFailed { .. }]),
            "a definitively rejected sibling owns no effect, even when it cannot fail the saga (timeout={timeout}): {out:?}"
        );
    }
}

#[test]
fn terminal_cache_is_bounded_and_eviction_is_not_a_durable_fence() {
    let mut resolver =
        TerminalResolver::with_latch_retention(open_position_policy(Duration::from_secs(5)), 2);

    for (saga_id, started) in [(21_u64, 1_000_u64), (22, 2_000), (23, 3_000)] {
        complete_open_position_run(&mut resolver, saga_id, started);
        assert!(resolver.terminal_latched_order.len() <= 2);
        assert!(resolver.states.len() <= 2);
        assert!(resolver.deadline_index.is_empty());
    }
    assert!(
        !resolver.states.contains_key(&SagaId::new(21)),
        "the oldest terminal saga is evicted at capacity"
    );
    // Still-cached terminal sagas stay absorbing.
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepCompleted {
                    context: ctx_at("create_order", 23, 3_000, 4_000),
                    output: Vec::new(),
                    saga_input: Vec::new(),
                    compensation_available: false,
                    has_declared_effect: false,
                },
                4_000,
            )
            .is_empty()
    );
}

#[test]
fn accepted_undo_blocks_successor_until_it_resolves() {
    let mut resolver = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());
    let base = ctx_at("a", 30, 1_000, 1_000);
    let _ = resolver.ingest_at(&completed_effect(&base, "a"), 1_001);
    let _ = resolver.ingest_at(&completed_effect(&base, "b"), 1_002);
    let first = resolver.ingest_at(&compensating_failure(&base, "c"), 1_010);
    assert!(singleton_request("b")(&first), "{first:?}");
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::CompensationAccepted {
                    context: base.next_step_unchecked("b"),
                    participant_id: "b".into(),
                    execution_id: StepExecutionId::new("undo-b"),
                    deadline_at_millis: 5_000,
                    hard_deadline_at_millis: 9_000,
                },
                1_020,
            )
            .is_empty(),
        "accepted undo must not release its successor"
    );
    assert!(resolver.poll_timeouts_at(1_500).is_empty());
    let next = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationCompleted {
            context: base.next_step_unchecked("b"),
        },
        1_600,
    );
    assert!(singleton_request("a")(&next), "{next:?}");
}

#[test]
fn late_accepted_effect_during_rollback_joins_queue_first() {
    let mut resolver = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());
    let base = ctx_at("a", 31, 1_000, 1_000);
    let _ = resolver.ingest_at(&completed_effect(&base, "a"), 1_001);
    let _ = resolver.ingest_at(&compensating_failure(&base, "x"), 1_002);
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepAccepted {
                    context: base.next_step_unchecked("late"),
                    participant_id: "late-p".into(),
                    execution_id: StepExecutionId::new("late-1"),
                    deadline_at_millis: 9_000,
                    hard_deadline_at_millis: 9_500,
                    timeouts_enabled: true,
                    timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                    compensation_available: true,
                },
                1_003,
            )
            .is_empty()
    );
    let after_a = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationCompleted {
            context: base.next_step_unchecked("a"),
        },
        1_004,
    );
    assert!(singleton_request("late")(&after_a), "{after_a:?}");
}

#[test]
fn effect_completing_after_its_undo_quarantines() {
    let mut resolver = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());
    let base = ctx_at("a", 32, 1_000, 1_000);
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: base.next_step_unchecked("a"),
            participant_id: "a-p".into(),
            execution_id: StepExecutionId::new("a-1"),
            deadline_at_millis: 9_000,
            hard_deadline_at_millis: 9_500,
            timeouts_enabled: false,
            timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: true,
        },
        1_001,
    );
    let _ = resolver.ingest_at(&compensating_failure(&base, "x"), 1_002);
    // A second obligation keeps the rollback open after a's undo resolves.
    let _ = resolver.ingest_at(&completed_effect(&base, "b"), 1_003);
    let out = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationCompleted {
            context: base.next_step_unchecked("a"),
        },
        1_004,
    );
    assert!(singleton_request("b")(&out), "{out:?}");
    let out = resolver.ingest_at(&completed_effect(&base, "a"), 1_005);
    assert!(matches!(
        out.as_slice(),
        [SagaChoreographyEvent::SagaQuarantined { step, participant_id, .. }]
            if step.as_ref() == "a" && participant_id.as_ref() == "a-p"
    ));
}

#[test]
fn failed_undo_with_remaining_obligations_quarantines() {
    let mut resolver = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());
    let base = ctx_at("a", 33, 1_000, 1_000);
    let _ = resolver.ingest_at(&completed_effect(&base, "a"), 1_001);
    let _ = resolver.ingest_at(&completed_effect(&base, "b"), 1_002);
    let _ = resolver.ingest_at(&compensating_failure(&base, "x"), 1_010);
    let out = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationFailed {
            context: base.next_step_unchecked("b"),
            participant_id: "b-p".into(),
            error: "undo failed".into(),
            is_ambiguous: false,
        },
        1_011,
    );
    assert!(matches!(
        out.as_slice(),
        [SagaChoreographyEvent::SagaQuarantined { step, .. }] if step.as_ref() == "b"
    ));
}

#[test]
fn duplicate_compensation_request_does_not_reopen_a_completed_step() {
    let mut resolver = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());
    let context = ctx_at("create_order", 23, 1_000, 1_000);
    let failure = crate::SagaFailureDetails {
        step_name: "create_order".into(),
        participant_id: "order-manager".into(),
        error_code: Some("exchange_rejected".into()),
        error_message: "create failed".into(),
        at_millis: 1_010,
    };
    let request = SagaChoreographyEvent::CompensationRequested {
        context: context.clone(),
        failed_step: "create_order".into(),
        reason: "create failed".into(),
        failure,
        steps_to_compensate: vec!["reserve".into(), "create_order".into()],
    };

    assert!(resolver.ingest_at(&request, 1_010).is_empty());
    assert!(matches!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::CompensationCompleted {
                    context: context.next_step_unchecked("reserve"),
                },
                1_020,
            )
            .as_slice(),
        [SagaChoreographyEvent::CompensationRequested {
            steps_to_compensate,
            ..
        }] if steps_to_compensate.as_slice() == [Box::<str>::from("create_order")]
    ));
    assert!(resolver.ingest_at(&request, 1_030).is_empty());
    assert!(matches!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::CompensationCompleted {
                    context: context.next_step_unchecked("create_order"),
                },
                1_040,
            )
            .as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));
}

#[test]
fn compensation_request_suppresses_forward_timeout_for_the_same_step() {
    let mut resolver = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());
    let context = ctx_at("reserve", 24, 1_000, 1_000);
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::SagaStarted {
                    context: context.clone(),
                    payload: Vec::new(),
                },
                1_000,
            )
            .is_empty()
    );
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepAccepted {
                    context: context.clone(),
                    participant_id: "reserve-participant".into(),
                    execution_id: StepExecutionId::new("reserve-24"),
                    deadline_at_millis: 1_100,
                    hard_deadline_at_millis: 1_200,
                    timeouts_enabled: true,
                    timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                    compensation_available: true,
                },
                1_010,
            )
            .is_empty()
    );

    let failure_events = resolver.ingest_at(
        &SagaChoreographyEvent::StepFailed {
            context: context.next_step_unchecked("create_order"),
            participant_id: "order-manager".into(),
            error_code: Some("exchange_rejected".into()),
            error: "create failed".into(),
            requires_compensation: true,
        },
        1_020,
    );
    assert!(matches!(
        failure_events.as_slice(),
        [SagaChoreographyEvent::CompensationRequested {
            steps_to_compensate,
            ..
        }] if steps_to_compensate.as_slice() == [Box::<str>::from("reserve")]
    ));
    // Replaying the already-seen execution_id while rollback owns the step is ignored.
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepAccepted {
                    context: context.clone(),
                    participant_id: "reserve-participant".into(),
                    execution_id: StepExecutionId::new("reserve-24"),
                    deadline_at_millis: 1_100,
                    hard_deadline_at_millis: 1_200,
                    timeouts_enabled: true,
                    timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                    compensation_available: true,
                },
                1_030,
            )
            .is_empty()
    );
    assert!(
        resolver.poll_timeouts_at(1_201).is_empty(),
        "the forward timeout must not overwrite failure evidence while rollback owns the step"
    );
}

#[test]
fn accepted_compensation_preserves_hard_overall_timeout() {
    let mut policy = TerminalPolicy::order_lifecycle_default();
    policy.overall_timeout = Duration::from_millis(100);
    policy.stalled_timeout = Duration::from_millis(50);
    let mut resolver = TerminalResolver::new(policy);
    let context = ctx_at("create_order", 25, 1_000, 1_000);
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::SagaStarted {
                    context: context.clone(),
                    payload: Vec::new(),
                },
                1_000,
            )
            .is_empty()
    );
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::CompensationRequested {
                    context: context.clone(),
                    failed_step: "create_order".into(),
                    reason: "create failed".into(),
                    failure: crate::SagaFailureDetails {
                        step_name: "create_order".into(),
                        participant_id: "order-manager".into(),
                        error_code: Some("exchange_rejected".into()),
                        error_message: "create failed".into(),
                        at_millis: 1_010,
                    },
                    steps_to_compensate: vec!["create_order".into()],
                },
                1_010,
            )
            .is_empty()
    );
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::CompensationAccepted {
                    context: context.clone(),
                    participant_id: "order-manager".into(),
                    execution_id: StepExecutionId::new("cancel-25"),
                    deadline_at_millis: 5_000,
                    hard_deadline_at_millis: 10_000,
                },
                1_020,
            )
            .is_empty()
    );
    assert!(
        resolver.poll_timeouts_at(1_060).is_empty(),
        "accepted compensation should suppress only the stalled-progress timeout"
    );
    assert!(
        resolver.poll_timeouts_at(1_110).is_empty(),
        "rollback gets its own overall_timeout budget anchored at CompensationRequested (1_010 + 100)"
    );
    assert!(matches!(
        resolver.poll_timeouts_at(1_111).as_slice(),
        [SagaChoreographyEvent::SagaQuarantined {
            reason,
            step,
            ..
        }] if reason.contains("overall_timeout") && step.as_ref() == "create_order"
    ));
}

#[test]
fn progress_timeout_resets_after_progress_event() {
    let mut required_steps = HashSet::new();
    required_steps.insert("create_order".into());
    let policy = TerminalPolicy {
        saga_type: "order_lifecycle".into(),
        policy_id: "progress-timeout".into(),
        failure_authority: FailureAuthority::AnyParticipant,
        success_criteria: SuccessCriteria::AllOf(required_steps),
        overall_timeout: Duration::from_secs(5),
        stalled_timeout: Duration::from_millis(100),
        workflow_steps: std::borrow::Cow::Borrowed(&[]),
    };
    let mut resolver = TerminalResolver::new(policy);
    let start = SagaChoreographyEvent::SagaStarted {
        context: ctx_at("risk_check", 9, 1_000, 1_000),
        payload: Vec::new(),
    };
    let _ = resolver.ingest_at(&start, 1_000);

    assert!(resolver.poll_timeouts_at(1_080).is_empty());

    let progress = SagaChoreographyEvent::StepStarted {
        context: ctx_at("positions_check", 9, 1_000, 1_090),
    };
    let _ = resolver.ingest_at(&progress, 1_090);

    assert!(resolver.poll_timeouts_at(1_180).is_empty());
    let timed_out = resolver.poll_timeouts_at(1_191);
    assert!(
        matches!(
            timed_out.first(),
            Some(SagaChoreographyEvent::SagaQuarantined { reason, .. })
            if reason.as_ref().contains("stalled_timeout")
        ),
        // A started step is unresolved forward work: never an ordinary failure.
        "expected stalled-timeout quarantine, got: {timed_out:?}"
    );
}

#[test]
fn stalled_timeout_reports_ready_root_blocker_and_dependency_chain() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_millis(100)));
    let start = SagaChoreographyEvent::SagaStarted {
        context: ctx_at("risk_check", 10, 1_000, 1_000),
        payload: Vec::new(),
    };
    let _ = resolver.ingest_at(&start, 1_000);
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepCompleted {
            context: ctx_at("positions_check", 10, 1_000, 1_010),
            output: Vec::new(),
            saga_input: Vec::new(),
            compensation_available: false,
            has_declared_effect: false,
        },
        1_010,
    );
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepCompleted {
            context: ctx_at("universe_filter_hold", 10, 1_000, 1_020),
            output: Vec::new(),
            saga_input: Vec::new(),
            compensation_available: false,
            has_declared_effect: false,
        },
        1_020,
    );

    let timed_out = resolver.poll_timeouts_at(1_121);
    let Some(SagaChoreographyEvent::SagaFailed { reason, .. }) = timed_out.first() else {
        panic!("expected stalled timeout, got: {timed_out:?}");
    };
    assert!(
        reason.contains("missing_steps=create_order"),
        "missing terminal step was not reported: {reason}"
    );
    assert!(
        reason.contains("ready_not_started=risk_check(account-balance)"),
        "root ready step was not reported: {reason}"
    );
    assert!(
        reason.contains("book_snapshot_check(options-books)<-risk_check"),
        "intermediate dependency blocker was not reported: {reason}"
    );
    assert!(
        reason.contains("create_order(order-manager)<-book_snapshot_check"),
        "terminal dependency blocker was not reported: {reason}"
    );
    assert!(
        reason.contains("completed_steps=positions_check,universe_filter_hold"),
        "completed progress was not reported: {reason}"
    );
    assert!(
        reason.contains("started_steps=positions_check,universe_filter_hold"),
        "started progress was not reported: {reason}"
    );
}

#[test]
fn stalled_timeout_reports_started_but_uncompleted_blocker() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_millis(100)));
    let start = SagaChoreographyEvent::SagaStarted {
        context: ctx_at("risk_check", 11, 1_000, 1_000),
        payload: Vec::new(),
    };
    let _ = resolver.ingest_at(&start, 1_000);
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepStarted {
            context: ctx_at("risk_check", 11, 1_000, 1_010),
        },
        1_010,
    );

    let timed_out = resolver.poll_timeouts_at(1_111);
    let Some(SagaChoreographyEvent::SagaQuarantined { reason, .. }) = timed_out.first() else {
        panic!("expected stalled-timeout quarantine, got: {timed_out:?}");
    };
    assert!(
        reason.contains("started_not_completed=risk_check(account-balance)"),
        "started root blocker was not reported: {reason}"
    );
    assert!(
        !reason.contains("ready_not_started=risk_check(account-balance)"),
        "started blocker must not also be reported as never started: {reason}"
    );
}

#[test]
fn durable_restore_reconstructs_complete_rollback_scope_before_recovered_failure() {
    let mut required = HashSet::new();
    required.insert(Box::<str>::from("finalize"));
    let policy = TerminalPolicy::new_unchecked(
        "order_lifecycle".into(),
        "multi_step/test".into(),
        FailureAuthority::AnyParticipant,
        SuccessCriteria::AllOf(required),
        Duration::from_secs(3_600),
        Duration::from_secs(3_600),
        &[],
    );
    let now = SagaContext::now_millis();
    let events = vec![
        SagaChoreographyEvent::SagaStarted {
            context: ctx_at("first_effect", 41, now, now),
            payload: Vec::new(),
        },
        SagaChoreographyEvent::StepCompleted {
            context: ctx_at("first_effect", 41, now, now.saturating_add(1)),
            output: Vec::new(),
            saga_input: Vec::new(),
            compensation_available: true,
            has_declared_effect: false,
        },
        SagaChoreographyEvent::StepAccepted {
            context: ctx_at("second_effect", 41, now, now.saturating_add(2)),
            participant_id: "second-participant".into(),
            execution_id: StepExecutionId::new("external-41"),
            deadline_at_millis: now.saturating_add(30_000),
            hard_deadline_at_millis: now.saturating_add(60_000),
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: true,
            },
            compensation_available: true,
        },
    ];
    let (mut restored, unpublished) = TerminalResolver::restore_from_events(policy, &events);
    assert!(unpublished.is_empty());

    let recovered_failure = SagaChoreographyEvent::StepFailed {
        context: ctx_at("second_effect", 41, now, now.saturating_add(3)),
        participant_id: "second-participant".into(),
        error_code: Some("exchange_reject".into()),
        error: "authoritative failure recovered after restart".into(),
        requires_compensation: true,
    };
    let emitted = restored.ingest_at(&recovered_failure, now.saturating_add(3));

    assert!(
        matches!(
            emitted.as_slice(),
            [SagaChoreographyEvent::CompensationRequested {
                steps_to_compensate,
                ..
            }] if steps_to_compensate.as_slice() == [Box::<str>::from("second_effect")]
        ),
        "unexpected recovery output: {emitted:?}"
    );
    // The complete scope is preserved as a reverse-ordered queue: the next
    // undo is only released once the first resolves.
    let next = restored.ingest_at(
        &SagaChoreographyEvent::CompensationCompleted {
            context: ctx_at("second_effect", 41, now, now.saturating_add(4)),
        },
        now.saturating_add(4),
    );
    assert!(
        matches!(
            next.as_slice(),
            [SagaChoreographyEvent::CompensationRequested {
                steps_to_compensate,
                ..
            }] if steps_to_compensate.as_slice() == [Box::<str>::from("first_effect")]
        ),
        "unexpected follow-up output: {next:?}"
    );
}

#[test]
fn accepted_step_without_compensation_yet_is_uncertain_at_generic_expiry() {
    let now = 1_000_000;
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_millis(50)));
    resolver.ingest_at(
        &SagaChoreographyEvent::SagaStarted {
            context: ctx_at("risk_check", 60, now, now),
            payload: vec![],
        },
        now,
    );
    resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: ctx_at("risk_check", 60, now, now),
            participant_id: "account-balance".into(),
            execution_id: StepExecutionId::new("exec-60"),
            deadline_at_millis: now + 3_600_000,
            hard_deadline_at_millis: now + 3_600_000,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: false,
        },
        now,
    );
    let out = resolver.poll_timeouts_at(now + 1_000);
    assert!(
        matches!(
            out.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, participant_id, .. }]
                if step.as_ref() == "risk_check" && participant_id.as_ref() == "account-balance"
        ),
        "unexpected output: {out:?}"
    );
}

#[test]
fn restored_terminal_only_history_escalates_a_late_compensable_effect() {
    let now = 2_000_000;
    let started = SagaChoreographyEvent::SagaStarted {
        context: ctx_at("risk_check", 61, now, now),
        payload: vec![],
    };
    let failed = SagaChoreographyEvent::SagaFailed {
        context: ctx_at(TERMINAL_RESOLVER_STEP, 61, now, now + 1),
        reason: "boom".into(),
        failure: None,
    };
    let (mut restored, unpublished) = TerminalResolver::restore_from_events(
        open_position_policy(Duration::from_secs(60)),
        &[started, failed],
    );
    assert!(unpublished.is_empty());
    let out = restored.ingest_at(
        &SagaChoreographyEvent::StepCompleted {
            context: ctx_at("risk_check", 61, now, now + 2),
            output: vec![],
            saga_input: vec![],
            compensation_available: true,
            has_declared_effect: false,
        },
        now + 2,
    );
    assert!(
        matches!(out.as_slice(), [SagaChoreographyEvent::SagaQuarantined { step, .. }] if step.as_ref() == "risk_check"),
        "unexpected output: {out:?}"
    );
}

#[test]
fn queued_safe_rejection_is_not_requested_and_real_sibling_undo_stays() {
    let mut resolver = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());
    let base = ctx_at("a", 70, 1_000, 1_000);
    // b is only potential and queued behind the real effect a.
    let _ = resolver.ingest_at(&accepted_potential(&base, "b"), 1_001);
    let _ = resolver.ingest_at(&completed_effect(&base, "a"), 1_002);
    let first = resolver.ingest_at(&compensating_failure(&base, "x"), 1_003);
    assert!(singleton_request("a")(&first), "{first:?}");
    assert!(
        resolver
            .ingest_at(&safe_rejection(&base, "b"), 1_004)
            .is_empty()
    );
    let out = resolver.ingest_at(&undone(&base, "a"), 1_005);
    match out.as_slice() {
        [
            SagaChoreographyEvent::SagaFailed {
                failure: Some(failure),
                ..
            },
        ] => assert_eq!(failure.step_name.as_ref(), "x", "first failure kept"),
        other => panic!("rejected b must not be requested: {other:?}"),
    }
}

#[test]
fn requested_undo_stays_owned_after_a_later_safe_rejection() {
    let mut resolver = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());
    let base = ctx_at("a", 71, 1_000, 1_000);
    let _ = resolver.ingest_at(&completed_effect(&base, "a"), 1_001);
    let _ = resolver.ingest_at(&accepted_potential(&base, "b"), 1_002);
    let first = resolver.ingest_at(&compensating_failure(&base, "x"), 1_003);
    assert!(singleton_request("b")(&first), "{first:?}");
    assert!(
        resolver
            .ingest_at(&safe_rejection(&base, "b"), 1_004)
            .is_empty()
    );
    let next = resolver.ingest_at(&undone(&base, "b"), 1_005);
    assert!(singleton_request("a")(&next), "{next:?}");
    let done = resolver.ingest_at(&undone(&base, "a"), 1_006);
    assert!(matches!(
        done.as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));
}

#[test]
fn completed_effect_survives_a_queued_false_rejection() {
    let mut resolver = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());
    let base = ctx_at("a", 72, 1_000, 1_000);
    let _ = resolver.ingest_at(&accepted_potential(&base, "b"), 1_001);
    let _ = resolver.ingest_at(&completed_effect(&base, "b"), 1_002);
    let _ = resolver.ingest_at(&completed_effect(&base, "a"), 1_003);
    let first = resolver.ingest_at(&compensating_failure(&base, "x"), 1_004);
    assert!(singleton_request("a")(&first), "{first:?}");
    let _ = resolver.ingest_at(&safe_rejection(&base, "b"), 1_005);
    let next = resolver.ingest_at(&undone(&base, "a"), 1_006);
    assert!(singleton_request("b")(&next), "{next:?}");
}

#[test]
fn policy_validate_rejects_invalid_topics_and_sub_millisecond_timeouts() {
    use super::{TerminalPolicyError, duration_millis_sat};

    let mut p = TerminalPolicy::order_lifecycle_default();
    p.saga_type = "".into();
    assert!(matches!(
        p.validate(),
        Err(TerminalPolicyError::InvalidSagaType(_))
    ));

    p.saga_type = "bad topic".into();
    assert!(matches!(
        p.validate(),
        Err(TerminalPolicyError::InvalidSagaType(_))
    ));

    p.saga_type = "order_lifecycle".into();
    p.overall_timeout = Duration::from_micros(500);
    assert_eq!(p.validate(), Err(TerminalPolicyError::ZeroOverallTimeout));

    p.overall_timeout = Duration::from_secs(1);
    p.stalled_timeout = Duration::from_micros(999);
    assert_eq!(p.validate(), Err(TerminalPolicyError::ZeroStalledTimeout));

    p.stalled_timeout = Duration::from_millis(1);
    assert_eq!(p.validate(), Ok(()));
    assert_eq!(duration_millis_sat(Duration::MAX), u64::MAX);
}

#[test]
fn settle_restored_unstarted_steps_releases_held_failure_after_hydration() {
    let now = SagaContext::now_millis();
    let events = vec![
        SagaChoreographyEvent::SagaStarted {
            context: ctx_at("risk_check", 90, now, now),
            payload: vec![],
        },
        SagaChoreographyEvent::StepFailed {
            context: ctx_at("risk_check", 90, now, now + 1),
            participant_id: "account-balance".into(),
            error_code: None,
            error: "insufficient margin".into(),
            requires_compensation: false,
        },
    ];
    let (mut restored, unpublished) = TerminalResolver::restore_from_events(
        open_position_policy(Duration::from_secs(60)),
        &events,
    );
    assert!(unpublished.is_empty());
    assert!(matches!(
        restored.states[&SagaId::new(90)].phase,
        ResolutionPhase::Forward {
            held_failure: Some(_),
            ..
        }
    ));

    // Pre-activation hydration delivers a compensable sibling completion;
    // the unstarted sibling still holds the failure until activation.
    let during_hydration = restored.ingest_at(
        &completed_effect(
            &ctx_at("positions_check", 90, now, now + 2),
            "positions_check",
        ),
        now + 2,
    );
    assert!(during_hydration.is_empty());

    let settled = restored.settle_restored_unstarted_steps();
    assert!(
        matches!(
            settled.as_slice(),
            [SagaChoreographyEvent::CompensationRequested { steps_to_compensate, .. }]
                if steps_to_compensate.as_slice() == [Box::<str>::from("positions_check")]
        ),
        "expected compensation request for hydrated sibling, got: {settled:?}"
    );
    assert!(
        restored.states[&SagaId::new(90)]
            .restored_live_expected
            .is_none()
    );
}

#[test]
fn decisive_failure_waits_for_prior_work_without_expecting_new_dependents() {
    static STEPS: &[SagaWorkflowStepContract] = &[
        SagaWorkflowStepContract {
            step_name: "balance",
            participant_id: "balance",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "position",
            participant_id: "position",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "order",
            participant_id: "order",
            depends_on: DependencySpec::After("position"),
        },
    ];
    let roots = HashSet::from(["balance".into(), "position".into()]);
    let order = HashSet::from(["order".into()]);
    let now = SagaContext::now_millis();
    let base = ctx_at("balance", 307, now, now);
    let started = SagaChoreographyEvent::SagaStarted {
        context: base.clone(),
        payload: Vec::new(),
    };
    let failure = safe_rejection(&base, "balance");
    let position_complete = completed_effect(&base, "position");

    for (restore, authorized, required) in [
        (false, true, false),
        (false, false, true),
        (true, false, true),
        (false, false, false),
    ] {
        let criteria = if required {
            SuccessCriteria::AllOf(HashSet::from(["balance".into(), "order".into()]))
        } else {
            SuccessCriteria::AllOf(order.clone())
        };
        let authority = if authorized {
            FailureAuthority::AnyParticipant
        } else {
            FailureAuthority::OnlySteps(order.clone())
        };
        let policy = TerminalPolicy::try_new(
            "order_lifecycle".into(),
            "order/held-failure".into(),
            authority,
            criteria,
            Duration::from_secs(30),
            Duration::from_secs(30),
            STEPS,
        )
        .unwrap();
        let mut resolver = TerminalResolver::new(policy);
        if restore {
            assert!(
                resolver
                    .restore_for_recovery(&[started.clone(), failure.clone()])
                    .is_empty()
            );
        } else {
            assert!(
                resolver
                    .ingest_delivered_with_timeouts(&started, &roots, true)
                    .is_empty()
            );
            assert!(resolver.ingest(&failure).is_empty());
        }

        let eligible = resolver
            .held_forward_steps_for_run(base.saga_id, base.saga_started_at_millis)
            .map(|steps| steps.collect::<Vec<_>>());
        if restore {
            assert_eq!(eligible, Some(Vec::new()));
        } else if authorized || required {
            assert_eq!(eligible, Some(vec!["position"]));
        } else {
            assert!(eligible.is_none());
        }

        let out = resolver.ingest_delivered_with_timeouts(&position_complete, &order, !restore);
        if authorized || required {
            assert!(
                matches!(
                    out.as_slice(),
                    [SagaChoreographyEvent::CompensationRequested { failure, steps_to_compensate, .. }]
                        if failure.step_name.as_ref() == "balance"
                            && steps_to_compensate.as_slice() == [Box::<str>::from("position")]
                ),
                "restore={restore}, authorized={authorized}, required={required}: {out:?}"
            );
        } else {
            assert!(out.is_empty());
            assert!(resolver.states[&base.saga_id].has_flag("order", super::StepFlags::EXPECTED));
            assert!(
                matches!(
                    resolver
                        .ingest(&completed_effect(&base, "order"))
                        .as_slice(),
                    [SagaChoreographyEvent::SagaCompleted { .. }]
                ),
                "a nonfatal branch failure preserves the remaining path to success"
            );
        }
    }
}

#[test]
fn settle_restored_unstarted_steps_retains_accepted_steps_and_latches_failed() {
    let now = SagaContext::now_millis();
    let events = vec![
        SagaChoreographyEvent::SagaStarted {
            context: ctx_at("risk_check", 91, now, now),
            payload: vec![],
        },
        SagaChoreographyEvent::StepFailed {
            context: ctx_at("risk_check", 91, now, now + 1),
            participant_id: "account-balance".into(),
            error_code: None,
            error: "rejected".into(),
            requires_compensation: false,
        },
    ];
    let (mut restored, _) = TerminalResolver::restore_from_events(
        open_position_policy(Duration::from_secs(60)),
        &events,
    );
    let accepted = SagaChoreographyEvent::StepAccepted {
        context: ctx_at("positions_check", 91, now, now + 2),
        participant_id: "positions".into(),
        execution_id: StepExecutionId::new("pos-91"),
        deadline_at_millis: now + 60_000,
        hard_deadline_at_millis: now + 60_000,
        timeouts_enabled: true,
        timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
        compensation_available: false,
    };
    assert!(restored.ingest_at(&accepted, now + 2).is_empty());
    assert!(
        restored.settle_restored_unstarted_steps().is_empty(),
        "accepted non-compensable step must still be awaited"
    );
    assert!(
        restored.states[&SagaId::new(91)].has_flag("positions_check", super::StepFlags::EXPECTED)
    );
    assert!(
        !restored.states[&SagaId::new(91)]
            .has_flag("universe_filter_hold", super::StepFlags::EXPECTED)
    );

    // Plain failure with no hydrated siblings resolves and latches terminal.
    let events2 = vec![
        SagaChoreographyEvent::SagaStarted {
            context: ctx_at("risk_check", 92, now, now),
            payload: vec![],
        },
        SagaChoreographyEvent::StepFailed {
            context: ctx_at("risk_check", 92, now, now + 1),
            participant_id: "account-balance".into(),
            error_code: None,
            error: "rejected".into(),
            requires_compensation: false,
        },
    ];
    let (mut restored2, _) = TerminalResolver::restore_from_events(
        open_position_policy(Duration::from_secs(60)),
        &events2,
    );
    let settled2 = restored2.settle_restored_unstarted_steps();
    assert!(matches!(
        settled2.as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));
    assert!(restored2.terminal_latched_set.contains(&SagaId::new(92)));
    assert!(
        !restored2
            .deadline_index
            .iter()
            .any(|&(_, id)| id == SagaId::new(92))
    );
}

#[test]
fn delayed_step_accepted_on_settled_step_is_ignored() {
    // Keep saga active in Forward after `positions_check` fails; post-Terminal::Failed
    // unseen execution_ids intentionally escalate (see pb06_4 test).
    let mut policy =
        open_position_policy(Duration::from_secs(60)).with_workflow_steps_unchecked(&[]);
    policy.failure_authority = FailureAuthority::OnlySteps(HashSet::from(["create_order".into()]));
    let mut resolver = TerminalResolver::new(policy);
    let base = ctx_at("risk_check", 93, 1_000, 1_000);
    // Record seen execution_ids before each step settles so delayed replays are ignored.
    for step in ["risk_check", "positions_check"] {
        let accepted = SagaChoreographyEvent::StepAccepted {
            context: base.next_step_unchecked(step),
            participant_id: step.into(),
            execution_id: StepExecutionId::new(format!("late-{step}")),
            deadline_at_millis: 1_010,
            hard_deadline_at_millis: 1_020,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: false,
        };
        assert!(resolver.ingest_at(&accepted, 1_000).is_empty());
    }
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepCompleted {
            context: base.next_step_unchecked("risk_check"),
            output: vec![],
            saga_input: vec![],
            compensation_available: false,
            has_declared_effect: false,
        },
        1_001,
    );
    let _ = resolver.ingest_at(&safe_rejection(&base, "positions_check"), 1_002);

    for step in ["risk_check", "positions_check"] {
        let delayed = SagaChoreographyEvent::StepAccepted {
            context: base.next_step_unchecked(step),
            participant_id: step.into(),
            execution_id: StepExecutionId::new(format!("late-{step}")),
            deadline_at_millis: 1_010,
            hard_deadline_at_millis: 1_020,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: true,
        };
        assert!(resolver.ingest_at(&delayed, 1_003).is_empty());
    }
    let state = &resolver.states[&SagaId::new(93)];
    assert!(state.accepted_steps.is_empty());
    assert!(state.compensable_steps.is_empty());
    assert!(!state.has_any_flag(super::StepFlags::COMPENSABLE));
    assert!(resolver.poll_timeouts_at(2_000).is_empty());
}

#[test]
fn late_accepted_compensable_effect_after_failure_quarantines_and_unlatches() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let base = ctx_at("risk_check", 94, 1_000, 1_000);
    let failed = resolver.ingest_at(&safe_rejection(&base, "risk_check"), 1_001);
    assert!(matches!(
        failed.as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));
    assert!(resolver.terminal_latched_set.contains(&SagaId::new(94)));

    let late = SagaChoreographyEvent::StepAccepted {
        context: base.next_step_unchecked("positions_check"),
        participant_id: "positions".into(),
        execution_id: StepExecutionId::new("late-94"),
        deadline_at_millis: 5_000,
        hard_deadline_at_millis: 6_000,
        timeouts_enabled: true,
        timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
        compensation_available: true,
    };
    let escalated = resolver.ingest_at(&late, 1_002);
    assert!(matches!(
        escalated.as_slice(),
        [SagaChoreographyEvent::SagaQuarantined { reason, step, participant_id, .. }]
            if reason.contains("accepted compensable effect arrived after rollback resolved")
                && step.as_ref() == "positions_check"
                && participant_id.as_ref() == "positions"
    ));
    assert!(!resolver.terminal_latched_set.contains(&SagaId::new(94)));
    assert_eq!(resolver.states[&SagaId::new(94)].latch_gen, 0);
    assert!(
        !resolver
            .deadline_index
            .iter()
            .any(|&(_, id)| id == SagaId::new(94))
    );
}

#[test]
fn step_completed_while_rollback_owns_prevents_false_quarantine_on_duplicate() {
    let mut resolver = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());
    let base = ctx_at("a", 95, 1_000, 1_000);
    let _ = resolver.ingest_at(&accepted_potential(&base, "a"), 1_001);
    let req = resolver.ingest_at(&compensating_failure(&base, "x"), 1_002);
    assert!(singleton_request("a")(&req));

    // Completion arrives while rollback owns `a`.
    assert!(
        resolver
            .ingest_at(&completed_effect(&base, "a"), 1_003)
            .is_empty()
    );
    // Undo resolves and saga fails cleanly.
    let done = resolver.ingest_at(&undone(&base, "a"), 1_004);
    assert!(matches!(
        done.as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));

    // Duplicate of the already-seen completion must not falsely escalate.
    assert!(
        resolver
            .ingest_at(&completed_effect(&base, "a"), 1_005)
            .is_empty()
    );
}

#[test]
fn stale_non_compensable_completion_after_failure_does_not_satisfy_success() {
    let mut policy = open_position_policy(Duration::from_secs(60));
    policy.failure_authority = FailureAuthority::OnlySteps(HashSet::from(["risk_check".into()]));
    let mut resolver = TerminalResolver::new(policy);
    let base = ctx_at("create_order", 96, 1_000, 1_000);
    // `create_order` is required, so failing it settles immediately as unwinnable DAG.
    let failed = resolver.ingest_at(&safe_rejection(&base, "create_order"), 1_001);
    assert!(matches!(
        failed.as_slice(),
        [SagaChoreographyEvent::SagaFailed {
            failure: Some(failure),
            ..
        }] if failure.step_name.as_ref() == "create_order"
    ));
    let out = resolver.ingest_at(
        &SagaChoreographyEvent::StepCompleted {
            context: base.next_step_unchecked("create_order"),
            output: vec![],
            saga_input: vec![],
            compensation_available: false,
            has_declared_effect: false,
        },
        1_002,
    );
    assert!(
        out.is_empty(),
        "stale completion must not emit SagaCompleted: {out:?}"
    );
    assert!(
        !resolver.states[&SagaId::new(96)].has_flag("create_order", super::StepFlags::COMPLETED)
    );
}

#[test]
fn non_authoritative_step_failure_requiring_compensation_is_retained_for_rollback() {
    let mut policy =
        open_position_policy(Duration::from_secs(60)).with_workflow_steps_unchecked(&[]);
    policy.failure_authority = FailureAuthority::OnlySteps(HashSet::from(["create_order".into()]));
    let mut resolver = TerminalResolver::new(policy);
    let base = ctx_at("risk_check", 97, 1_000, 1_000);

    assert!(
        resolver
            .ingest_at(&compensating_failure(&base, "risk_check"), 1_001)
            .is_empty()
    );
    let out = resolver.ingest_at(&safe_rejection(&base, "create_order"), 1_002);
    assert!(
        singleton_request("risk_check")(&out),
        "non-authoritative step's self-declared compensation obligation must be undone: {out:?}"
    );
}

#[test]
fn duplicate_started_and_completed_do_not_reset_stalled_timeout() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_millis(100)));
    let base = ctx_at("risk_check", 98, 1_000, 1_000);
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepStarted {
                    context: base.next_step_unchecked("risk_check"),
                },
                1_000
            )
            .is_empty()
    );
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepCompleted {
                    context: base.next_step_unchecked("positions_check"),
                    output: vec![],
                    saga_input: vec![],
                    compensation_available: false,
                    has_declared_effect: false,
                },
                1_010
            )
            .is_empty()
    );
    // Duplicates at 1_090 must not advance last_progress_at_millis beyond 1_010.
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepStarted {
                    context: base.next_step_unchecked("risk_check"),
                },
                1_090
            )
            .is_empty()
    );
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepCompleted {
                    context: base.next_step_unchecked("positions_check"),
                    output: vec![],
                    saga_input: vec![],
                    compensation_available: false,
                    has_declared_effect: false,
                },
                1_090
            )
            .is_empty()
    );
    let timed_out = resolver.poll_timeouts_at(1_111);
    assert!(
        matches!(timed_out.as_slice(), [SagaChoreographyEvent::SagaQuarantined { reason, .. }] if reason.contains("stalled_timeout")),
        "duplicates must not postpone stalled timeout: {timed_out:?}"
    );
}

#[test]
fn resolver_output_matches_requires_full_run_identity_and_restore_skips_other_saga_types() {
    use super::resolver_output_matches;

    let mut other_type_ctx = ctx_at(TERMINAL_RESOLVER_STEP, 99, 1_000, 1_001);
    other_type_ctx.saga_type = "other_saga".into();
    let left = SagaChoreographyEvent::SagaCompleted {
        context: ctx_at(TERMINAL_RESOLVER_STEP, 99, 1_000, 1_001),
    };
    let wrong_type = SagaChoreographyEvent::SagaCompleted {
        context: other_type_ctx.clone(),
    };
    let wrong_run = SagaChoreographyEvent::SagaCompleted {
        context: ctx_at(TERMINAL_RESOLVER_STEP, 99, 2_000, 2_001),
    };
    assert!(!resolver_output_matches(&left, &wrong_type));
    assert!(!resolver_output_matches(&left, &wrong_run));

    let other_started = SagaChoreographyEvent::SagaStarted {
        context: other_type_ctx,
        payload: vec![],
    };
    let (restored, unpublished) = TerminalResolver::restore_from_events(
        open_position_policy(Duration::from_secs(60)),
        &[other_started],
    );
    assert!(restored.states.is_empty());
    assert!(unpublished.is_empty());
}

#[test]
fn quarantined_runs_are_never_evicted_from_resolver_states() {
    let mut resolver =
        TerminalResolver::with_latch_retention(open_position_policy(Duration::from_secs(5)), 1);

    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::SagaQuarantined {
            context: ctx_at("participant", 100, 1_000, 1_001),
            reason: "ambiguous".into(),
            step: "create_order".into(),
            participant_id: "order-manager".into(),
        },
        1_001,
    );
    assert!(!resolver.terminal_latched_set.contains(&SagaId::new(100)));
    assert!(
        !resolver
            .deadline_index
            .iter()
            .any(|&(_, id)| id == SagaId::new(100))
    );

    for (id, ts) in [(101, 2_000), (102, 3_000)] {
        complete_open_position_run(&mut resolver, id, ts);
    }
    assert!(
        resolver.states.contains_key(&SagaId::new(100)),
        "quarantined run must stay resident as a live fence"
    );
    assert!(!resolver.states.contains_key(&SagaId::new(101)));
    assert!(resolver.states.contains_key(&SagaId::new(102)));
}

#[test]
fn accepted_step_timeout_preserves_earlier_step_failed_before_quarantine() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let base = ctx_at("risk_check", 103, 1_000, 1_000);
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: base.next_step_unchecked("a_fail"),
            participant_id: "p-a".into(),
            execution_id: StepExecutionId::new("exec-a"),
            deadline_at_millis: 1_050,
            hard_deadline_at_millis: 1_500,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: false,
            },
            compensation_available: false,
        },
        1_001,
    );
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: base.next_step_unchecked("b_quarantine"),
            participant_id: "p-b".into(),
            execution_id: StepExecutionId::new("exec-b"),
            deadline_at_millis: 1_060,
            hard_deadline_at_millis: 1_500,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: false,
        },
        1_002,
    );

    let out = resolver.poll_timeouts_at(1_100);
    assert!(
        matches!(
            out.as_slice(),
            [
                SagaChoreographyEvent::StepFailed { context, .. },
                SagaChoreographyEvent::SagaQuarantined { step, context: qctx, .. },
            ] if context.step_name.as_ref() == "a_fail"
                && step.as_ref() == "b_quarantine"
                && qctx.step_index == base.step_index + 2
        ),
        "earlier StepFailed must be preserved and quarantine must not double-bump step_index: {out:?}"
    );
}

#[test]
fn generic_timeout_releasing_held_failure_uses_now_millis_and_timeout_reason() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_millis(100)));
    let base = ctx_at("risk_check", 104, 1_000, 1_000);
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepStarted {
            context: base.next_step_unchecked("positions_check"),
        },
        1_001,
    );
    assert!(
        resolver
            .ingest_at(&safe_rejection(&base, "risk_check"), 1_002)
            .is_empty()
    );

    let out = resolver.poll_timeouts_at(1_200);
    assert!(
        matches!(
            out.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { context, reason, .. }]
                if context.event_timestamp_millis == 1_200
                    && reason.contains("stalled_timeout")
                    && reason.contains("unresolved forward work")
        ),
        "expected timeout-attributed quarantine with deterministic timestamp: {out:?}"
    );
}

#[test]
fn with_owned_workflow_steps_stores_dynamic_steps_without_leaking() {
    let dynamic_steps = OPEN_POSITION_STEPS.to_vec();
    let policy = TerminalPolicy::order_lifecycle_default()
        .with_owned_workflow_steps_unchecked(dynamic_steps.clone());
    assert_eq!(policy.workflow_steps(), dynamic_steps.as_slice());
}

// --- PB-04: Irreversible declared effects & same-run quarantine upgrade ---

#[test]
fn irreversible_effect_succeeds_normally_on_happy_path_and_after_completed() {
    let mut resolver = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());
    let base = ctx_at("notify", 200, 1_000, 1_000);
    assert!(
        resolver
            .ingest_at(&completed_irreversible_effect(&base, "notify"), 1_001)
            .is_empty()
    );
    let done = resolver.ingest_at(
        &SagaChoreographyEvent::StepCompleted {
            context: base.next_step_unchecked("create_order"),
            output: vec![],
            saga_input: vec![],
            compensation_available: false,
            has_declared_effect: true,
        },
        1_002,
    );
    assert!(matches!(
        done.as_slice(),
        [SagaChoreographyEvent::SagaCompleted { .. }]
    ));

    // Late irreversible effect arriving after Completed is kept without quarantining.
    let late = resolver.ingest_at(&completed_irreversible_effect(&base, "audit"), 1_003);
    assert!(
        late.is_empty(),
        "post-success effect must not quarantine: {late:?}"
    );
    assert_eq!(
        resolver.states[&SagaId::new(200)].terminal_kind(),
        Some(ParticipantTerminalKind::Completed)
    );
}

#[test]
fn irreversible_effect_undoes_reversible_siblings_first_then_quarantines() {
    let mut resolver = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());
    let base = ctx_at("reserve", 201, 1_000, 1_000);
    let _ = resolver.ingest_at(&completed_effect(&base, "reserve"), 1_001);
    let _ = resolver.ingest_at(
        &completed_irreversible_effect(&base, "wire_transfer"),
        1_002,
    );
    let _ = resolver.ingest_at(&completed_effect(&base, "lock_quote"), 1_003);

    // Failure triggers reverse-order undo of reversible siblings first.
    let req1 = resolver.ingest_at(&safe_rejection(&base, "create_order"), 1_010);
    assert!(singleton_request("lock_quote")(&req1), "{req1:?}");

    // Duplicate of the pre-rollback irreversible completion must not interrupt undo.
    assert!(
        resolver
            .ingest_at(
                &completed_irreversible_effect(&base, "wire_transfer"),
                1_011
            )
            .is_empty()
    );

    let req2 = resolver.ingest_at(&undone(&base, "lock_quote"), 1_012);
    assert!(singleton_request("reserve")(&req2), "{req2:?}");

    let final_out = resolver.ingest_at(&undone(&base, "reserve"), 1_013);
    assert!(
        matches!(
            final_out.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, reason, .. }]
                if step.as_ref() == "wire_transfer"
                    && reason.contains("irreversible declared effect cannot be compensated")
        ),
        "expected quarantine naming irreversible step after reversible undo drained: {final_out:?}"
    );
    assert!(!resolver.terminal_latched_set.contains(&SagaId::new(201)));
    assert!(
        !resolver
            .deadline_index
            .iter()
            .any(|&(_, id)| id == SagaId::new(201))
    );
}

#[test]
fn irreversible_effect_without_reversible_siblings_quarantines_on_failure_and_timeout() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_millis(100)));
    let base1 = ctx_at("wire", 202, 1_000, 1_000);
    let _ = resolver.ingest_at(&completed_irreversible_effect(&base1, "wire"), 1_001);
    let failed = resolver.ingest_at(&safe_rejection(&base1, "create_order"), 1_002);
    assert!(
        matches!(
            failed.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, reason, .. }]
                if step.as_ref() == "wire"
                    && reason.contains("irreversible declared effect cannot be compensated")
        ),
        "{failed:?}"
    );

    let base2 = ctx_at("wire", 203, 1_000, 1_000);
    let _ = resolver.ingest_at(&completed_irreversible_effect(&base2, "wire"), 1_001);
    let timed_out = resolver.poll_timeouts_at(1_200);
    assert!(
        matches!(
            timed_out.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, reason, .. }]
                if step.as_ref() == "wire"
                    && reason.contains("stalled_timeout")
                    && reason.contains("irreversible declared effect cannot be compensated")
        ),
        "{timed_out:?}"
    );
}

#[test]
fn late_irreversible_effect_during_rollback_and_after_failed_quarantines() {
    let mut resolver = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());
    let base = ctx_at("a", 204, 1_000, 1_000);
    let _ = resolver.ingest_at(&completed_effect(&base, "a"), 1_001);
    let req = resolver.ingest_at(&safe_rejection(&base, "x"), 1_002);
    assert!(singleton_request("a")(&req));

    let late_rb = resolver.ingest_at(&completed_irreversible_effect(&base, "email"), 1_003);
    assert!(
        matches!(
            late_rb.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, .. }] if step.as_ref() == "email"
        ),
        "{late_rb:?}"
    );

    // Late irreversible effect on a rollback-owned accepted step also escalates.
    let base_owned = ctx_at("a", 205, 1_000, 1_000);
    let _ = resolver.ingest_at(&accepted_potential(&base_owned, "a"), 1_001);
    let req = resolver.ingest_at(&safe_rejection(&base_owned, "x"), 1_002);
    assert!(singleton_request("a")(&req));
    let late_owned = resolver.ingest_at(&completed_irreversible_effect(&base_owned, "a"), 1_003);
    assert!(
        matches!(
            late_owned.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, .. }] if step.as_ref() == "a"
        ),
        "{late_owned:?}"
    );

    // Late irreversible effect after Terminal::Failed escalates and unlatches.
    let base_failed = ctx_at("a", 206, 1_000, 1_000);
    let failed = resolver.ingest_at(&safe_rejection(&base_failed, "x"), 1_001);
    assert!(matches!(
        failed.as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));
    assert!(resolver.terminal_latched_set.contains(&SagaId::new(206)));
    let late_after_fail =
        resolver.ingest_at(&completed_irreversible_effect(&base_failed, "email"), 1_002);
    assert!(
        matches!(
            late_after_fail.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, .. }] if step.as_ref() == "email"
        ),
        "{late_after_fail:?}"
    );
    assert!(!resolver.terminal_latched_set.contains(&SagaId::new(206)));

    // Late compensable effect with has_declared_effect=true after its undo finished quarantines.
    let base_post_undo = ctx_at("a", 207, 1_000, 1_000);
    let _ = resolver.ingest_at(&accepted_potential(&base_post_undo, "a"), 1_001);
    let _ = resolver.ingest_at(&safe_rejection(&base_post_undo, "x"), 1_002);
    let _ = resolver.ingest_at(&completed_effect(&base_post_undo, "b"), 1_003);
    let req_b = resolver.ingest_at(&undone(&base_post_undo, "a"), 1_004);
    assert!(singleton_request("b")(&req_b));
    let late_post_undo = resolver.ingest_at(
        &SagaChoreographyEvent::StepCompleted {
            context: base_post_undo.next_step_unchecked("a"),
            output: vec![],
            saga_input: vec![],
            compensation_available: true,
            has_declared_effect: true,
        },
        1_005,
    );
    assert!(matches!(
        late_post_undo.as_slice(),
        [SagaChoreographyEvent::SagaQuarantined { step, .. }] if step.as_ref() == "a"
    ));
}

#[test]
fn same_run_quarantine_upgrades_failed_and_completed_and_prevents_eviction_or_overwrite() {
    let mut resolver =
        TerminalResolver::with_latch_retention(TerminalPolicy::order_lifecycle_default(), 1);
    let base_completed = ctx_at("create_order", 210, 1_000, 1_000);
    let completed = resolver.ingest_at(
        &SagaChoreographyEvent::StepCompleted {
            context: base_completed.clone(),
            output: vec![],
            saga_input: vec![],
            compensation_available: false,
            has_declared_effect: false,
        },
        1_001,
    );
    assert!(matches!(
        completed.as_slice(),
        [SagaChoreographyEvent::SagaCompleted { .. }]
    ));
    assert!(resolver.terminal_latched_set.contains(&SagaId::new(210)));

    // Same-run SagaQuarantined upgrades Completed -> Quarantined and unlatches.
    let upgrade = resolver.ingest_at(
        &SagaChoreographyEvent::SagaQuarantined {
            context: base_completed.next_step_unchecked("participant"),
            reason: "late ambiguity".into(),
            step: "create_order".into(),
            participant_id: "order-manager".into(),
        },
        1_002,
    );
    assert!(upgrade.is_empty());
    assert_eq!(
        resolver.states[&SagaId::new(210)].terminal_kind(),
        Some(ParticipantTerminalKind::Quarantined)
    );
    assert!(!resolver.terminal_latched_set.contains(&SagaId::new(210)));

    // Successor run cannot overwrite the upgraded quarantine.
    let successor = resolver.ingest_at(
        &SagaChoreographyEvent::SagaStarted {
            context: ctx_at("create_order", 210, 2_000, 2_000),
            payload: vec![],
        },
        2_000,
    );
    assert!(matches!(
        successor.as_slice(),
        [SagaChoreographyEvent::SagaQuarantined { .. }]
    ));

    // Same-run SagaQuarantined upgrades Failed -> Quarantined and prevents eviction.
    let base_failed = ctx_at("create_order", 211, 1_000, 1_000);
    let failed = resolver.ingest_at(&safe_rejection(&base_failed, "create_order"), 1_001);
    assert!(matches!(
        failed.as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::SagaQuarantined {
                    context: base_failed.next_step_unchecked("participant"),
                    reason: "late fence".into(),
                    step: "create_order".into(),
                    participant_id: "order-manager".into(),
                },
                1_002,
            )
            .is_empty()
    );
    assert!(!resolver.terminal_latched_set.contains(&SagaId::new(211)));

    // Fill retention capacity (1) with unrelated terminal runs; neither 210 nor 211 is evicted.
    for (id, ts) in [(212, 3_000), (213, 4_000)] {
        let _ = resolver.ingest_at(
            &SagaChoreographyEvent::StepCompleted {
                context: ctx_at("create_order", id, ts, ts),
                output: vec![],
                saga_input: vec![],
                compensation_available: false,
                has_declared_effect: false,
            },
            ts,
        );
    }
    assert!(resolver.states.contains_key(&SagaId::new(210)));
    assert!(resolver.states.contains_key(&SagaId::new(211)));
    assert!(!resolver.states.contains_key(&SagaId::new(212)));
}

#[test]
fn late_unseen_non_compensable_step_accepted_after_failed_quarantines() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let base = ctx_at("risk_check", 220, 1_000, 1_000);
    let failed = resolver.ingest_at(&safe_rejection(&base, "risk_check"), 1_001);
    assert!(matches!(
        failed.as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));

    let late = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: base.next_step_unchecked("positions_check"),
            participant_id: "positions".into(),
            execution_id: StepExecutionId::new("late-non-comp"),
            deadline_at_millis: 5_000,
            hard_deadline_at_millis: 6_000,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: false,
        },
        1_002,
    );
    assert!(
        matches!(
            late.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, participant_id, .. }]
                if step.as_ref() == "positions_check" && participant_id.as_ref() == "positions"
        ),
        "unseen StepAccepted after Failed must escalate even when compensation_available=false: {late:?}"
    );
}

// --- PB-06: DAG soundness, authority, recovery separation & progress hygiene ---

#[test]
fn unwinnable_dag_fails_immediately_on_non_authoritative_step_failed_preserving_details() {
    let mut policy = open_position_policy(Duration::from_secs(60));
    policy.failure_authority = FailureAuthority::OnlySteps(HashSet::from(["create_order".into()]));
    let mut resolver = TerminalResolver::new(policy);
    let base = ctx_at("risk_check", 230, 1_000, 1_000);

    let out = resolver.ingest_at(
        &SagaChoreographyEvent::StepFailed {
            context: base.next_step_unchecked("risk_check"),
            participant_id: "account-balance".into(),
            error_code: Some("MARGIN".into()),
            error: "insufficient funds".into(),
            requires_compensation: false,
        },
        1_005,
    );
    assert!(
        matches!(
            out.as_slice(),
            [SagaChoreographyEvent::SagaFailed {
                failure: Some(failure),
                ..
            }] if failure.step_name.as_ref() == "risk_check"
                && failure.participant_id.as_ref() == "account-balance"
                && failure.error_code.as_deref() == Some("MARGIN")
                && failure.error_message.as_ref() == "insufficient funds"
        ),
        "unwinnable DAG must fail immediately with preserved failure details: {out:?}"
    );

    // Same when non-authoritative failing ancestor requires compensation.
    let mut policy2 = open_position_policy(Duration::from_secs(60));
    policy2.failure_authority = FailureAuthority::OnlySteps(HashSet::from(["create_order".into()]));
    let mut resolver2 = TerminalResolver::new(policy2);
    let base2 = ctx_at("risk_check", 231, 1_000, 1_000);
    let rb = resolver2.ingest_at(&compensating_failure(&base2, "risk_check"), 1_005);
    assert!(singleton_request("risk_check")(&rb), "{rb:?}");
    let done = resolver2.ingest_at(&undone(&base2, "risk_check"), 1_006);
    assert!(matches!(
        done.as_slice(),
        [SagaChoreographyEvent::SagaFailed {
            failure: Some(failure),
            ..
        }] if failure.step_name.as_ref() == "risk_check"
    ));
}

#[test]
fn contradictory_step_completed_after_step_failed_quarantines_instead_of_completing() {
    let mut policy =
        open_position_policy(Duration::from_secs(60)).with_workflow_steps_unchecked(&[]);
    policy.failure_authority = FailureAuthority::OnlySteps(HashSet::from(["risk_check".into()]));
    let mut resolver = TerminalResolver::new(policy);
    let base = ctx_at("create_order", 240, 1_000, 1_000);

    // Non-authoritative failure on create_order.
    assert!(
        resolver
            .ingest_at(&safe_rejection(&base, "create_order"), 1_001)
            .is_empty()
    );
    // No effect and no compensation -> ignored.
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepCompleted {
                    context: base.next_step_unchecked("create_order"),
                    output: vec![],
                    saga_input: vec![],
                    compensation_available: false,
                    has_declared_effect: false,
                },
                1_002,
            )
            .is_empty()
    );
    // Compensation available (or declared effect) -> quarantine, never SagaCompleted.
    let out = resolver.ingest_at(&completed_effect(&base, "create_order"), 1_003);
    assert!(
        matches!(
            out.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, reason, .. }]
                if step.as_ref() == "create_order"
                    && reason.contains("completed with effect after reporting failure")
        ),
        "contradictory completion with effect must quarantine: {out:?}"
    );
    assert_eq!(
        resolver.states[&SagaId::new(240)].terminal_kind(),
        Some(ParticipantTerminalKind::Quarantined)
    );
}

#[test]
fn non_resolver_ordinary_terminals_are_ignored() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let base = ctx_at("risk_check", 250, 1_000, 1_000);
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::SagaStarted {
                    context: base.clone(),
                    payload: vec![],
                },
                1_000,
            )
            .is_empty()
    );
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::SagaCompleted {
                    context: base.next_step_unchecked("undeclared_participant"),
                },
                1_001,
            )
            .is_empty()
    );
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::SagaFailed {
                    context: base.next_step_unchecked("undeclared_participant"),
                    reason: "external".into(),
                    failure: None,
                },
                1_002,
            )
            .is_empty()
    );
    assert!(
        resolver.states[&SagaId::new(250)].terminal_kind().is_none(),
        "non-resolver ordinary terminals must not latch the resolver"
    );
    // Real failure is still processed normally.
    let failed = resolver.ingest_at(&safe_rejection(&base, "create_order"), 1_003);
    assert!(matches!(
        failed.as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));

    // Resolver-authored terminal IS accepted.
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::SagaCompleted {
                    context: ctx_at(TERMINAL_RESOLVER_STEP, 251, 1_000, 1_001),
                },
                1_001,
            )
            .is_empty()
    );
    assert_eq!(
        resolver.states[&SagaId::new(251)].terminal_kind(),
        Some(ParticipantTerminalKind::Completed)
    );
}

#[test]
fn restore_for_recovery_defers_timeouts_and_tracks_active_ids() {
    let past = SagaContext::now_millis().saturating_sub(60_000);
    let mut policy = open_position_policy(Duration::from_millis(50));
    policy.overall_timeout = Duration::from_millis(100);
    let events = vec![
        SagaChoreographyEvent::SagaStarted {
            context: ctx_at("risk_check", 260, past, past),
            payload: vec![],
        },
        SagaChoreographyEvent::StepFailed {
            context: ctx_at("create_order", 260, past, past + 1),
            participant_id: "order-manager".into(),
            error_code: None,
            error: "rejected".into(),
            requires_compensation: false,
        },
        // Duplicate matching output that should be matched and removed from unpublished.
        SagaChoreographyEvent::SagaStarted {
            context: ctx_at("risk_check", 261, past, past),
            payload: vec![],
        },
        SagaChoreographyEvent::StepCompleted {
            context: ctx_at("create_order", 261, past, past + 1),
            output: vec![],
            saga_input: vec![],
            compensation_available: false,
            has_declared_effect: false,
        },
        SagaChoreographyEvent::SagaCompleted {
            context: ctx_at(TERMINAL_RESOLVER_STEP, 261, past, past + 2),
        },
    ];

    let mut resolver = TerminalResolver::new(policy);
    let unpublished = resolver.restore_for_recovery(&events);
    assert!(
        unpublished.is_empty(),
        "restore_for_recovery must not fire premature timeouts: {unpublished:?}"
    );
    assert!(
        resolver
            .deadline_index
            .iter()
            .any(|&(_, id)| id == SagaId::new(260))
    );
    assert!(
        !resolver
            .deadline_index
            .iter()
            .any(|&(_, id)| id == SagaId::new(261))
    );
    assert!(
        resolver.states[&SagaId::new(260)]
            .restored_live_expected
            .is_some()
    );

    // Calling settle releases the held failure for 260 once hydration finishes.
    let settled = resolver.settle_restored_unstarted_steps();
    assert!(matches!(
        settled.as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));
    assert!(resolver.deadline_index.is_empty());
}

#[test]
fn primary_failure_upgrade_from_false_to_true_adds_step_to_compensable_steps() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let base = ctx_at("risk_check", 270, 1_000, 1_000);
    // Keep failure held behind an unstarted started sibling.
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepStarted {
            context: base.next_step_unchecked("positions_check"),
        },
        1_001,
    );
    // First failure on create_order says requires_compensation=false.
    assert!(
        resolver
            .ingest_at(&safe_rejection(&base, "create_order"), 1_002)
            .is_empty()
    );
    // Second failure on the SAME step upgrades requires_compensation to true.
    assert!(
        resolver
            .ingest_at(&compensating_failure(&base, "create_order"), 1_003)
            .is_empty()
    );
    // Once positions_check finishes failing safely, create_order must be compensated!
    let rb = resolver.ingest_at(&safe_rejection(&base, "positions_check"), 1_004);
    assert!(
        singleton_request("create_order")(&rb),
        "upgraded primary failure must be compensated: {rb:?}"
    );
}

#[test]
fn duplicate_progress_events_and_out_of_order_renewals_are_hygienic() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_millis(100)));
    let base = ctx_at("risk_check", 280, 1_000, 1_000);
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::SagaStarted {
                    context: base.clone(),
                    payload: vec![],
                },
                1_000,
            )
            .is_empty()
    );
    // Duplicate SagaStarted at 1_080 must not reset stalled_timeout.
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::SagaStarted {
                    context: base.next_step_unchecked("dup"),
                    payload: vec![],
                },
                1_080,
            )
            .is_empty()
    );
    assert_eq!(
        resolver.states[&SagaId::new(280)].last_progress_at_millis,
        1_000
    );
    assert_eq!(
        resolver.states[&SagaId::new(280)]
            .last_context
            .step_name
            .as_ref(),
        "risk_check"
    );

    // First StepAccepted at 1_010 advances progress.
    let accept_v2 = SagaChoreographyEvent::StepAccepted {
        context: base.next_step_unchecked("risk_check"),
        participant_id: "account-balance".into(),
        execution_id: StepExecutionId::new("exec-280"),
        deadline_at_millis: 5_000,
        hard_deadline_at_millis: 9_000,
        timeouts_enabled: true,
        timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
        compensation_available: false,
    };
    assert!(resolver.ingest_at(&accept_v2, 1_010).is_empty());
    assert_eq!(
        resolver.states[&SagaId::new(280)].last_progress_at_millis,
        1_010
    );

    // Duplicate StepAccepted and out-of-order lower deadline do not advance progress or regress deadline.
    let accept_older = SagaChoreographyEvent::StepAccepted {
        context: base.next_step_unchecked("risk_check"),
        participant_id: "account-balance".into(),
        execution_id: StepExecutionId::new("exec-280"),
        deadline_at_millis: 2_000,
        hard_deadline_at_millis: 3_000,
        timeouts_enabled: true,
        timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
        compensation_available: false,
    };
    assert!(resolver.ingest_at(&accept_v2, 1_090).is_empty());
    assert!(resolver.ingest_at(&accept_older, 1_095).is_empty());
    let state = &resolver.states[&SagaId::new(280)];
    assert_eq!(state.last_progress_at_millis, 1_010);
    assert_eq!(state.accepted_steps["risk_check"].deadline_at_millis, 5_000);
    assert_eq!(
        state.accepted_steps["risk_check"].hard_deadline_at_millis,
        9_000
    );

    // Strictly increased deadline DOES advance progress (and earlier event timestamp does not pull back last_progress_at_millis).
    let accept_v3 = SagaChoreographyEvent::StepAccepted {
        context: base.next_step_unchecked("risk_check"),
        participant_id: "account-balance".into(),
        execution_id: StepExecutionId::new("exec-280"),
        deadline_at_millis: 6_000,
        hard_deadline_at_millis: 9_000,
        timeouts_enabled: true,
        timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
        compensation_available: false,
    };
    assert!(resolver.ingest_at(&accept_v3, 1_005).is_empty());
    assert_eq!(
        resolver.states[&SagaId::new(280)].last_progress_at_millis,
        1_010
    );
    assert_eq!(
        resolver.states[&SagaId::new(280)].accepted_steps["risk_check"].deadline_at_millis,
        6_000
    );

    // CompensationAccepted outside RollingBack is ignored.
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::CompensationAccepted {
                    context: base.next_step_unchecked("risk_check"),
                    participant_id: "account-balance".into(),
                    execution_id: StepExecutionId::new("undo-unmatched"),
                    deadline_at_millis: 9_000,
                    hard_deadline_at_millis: 10_000,
                },
                1_090,
            )
            .is_empty()
    );
    assert!(
        resolver.states[&SagaId::new(280)]
            .accepted_compensations
            .is_empty()
    );
    assert_eq!(
        resolver.states[&SagaId::new(280)].last_progress_at_millis,
        1_010
    );

    // Duplicate CompensationStarted only counts once.
    let mut resolver_rb = TerminalResolver::new(open_position_policy(Duration::from_millis(100)));
    let base_rb = ctx_at("a", 281, 1_000, 1_000);
    let _ = resolver_rb.ingest_at(&completed_effect(&base_rb, "a"), 1_001);
    let req = resolver_rb.ingest_at(&safe_rejection(&base_rb, "create_order"), 1_010);
    assert!(singleton_request("a")(&req));
    // Rollback timeout anchor renewed on StepFailed -> RollingBack.
    assert_eq!(
        resolver_rb.states[&SagaId::new(281)].overall_anchor_millis,
        1_010
    );
    assert!(
        resolver_rb
            .ingest_at(
                &SagaChoreographyEvent::CompensationStarted {
                    context: base_rb.next_step_unchecked("a"),
                },
                1_020,
            )
            .is_empty()
    );
    assert_eq!(
        resolver_rb.states[&SagaId::new(281)].last_progress_at_millis,
        1_020
    );
    assert!(
        resolver_rb
            .ingest_at(
                &SagaChoreographyEvent::CompensationStarted {
                    context: base_rb.next_step_unchecked("a"),
                },
                1_090,
            )
            .is_empty()
    );
    assert_eq!(
        resolver_rb.states[&SagaId::new(281)].last_progress_at_millis,
        1_020
    );
    // CompensationAccepted for non-requested step is ignored.
    assert!(
        resolver_rb
            .ingest_at(
                &SagaChoreographyEvent::CompensationAccepted {
                    context: base_rb.next_step_unchecked("other"),
                    participant_id: "other".into(),
                    execution_id: StepExecutionId::new("undo-other"),
                    deadline_at_millis: 9_000,
                    hard_deadline_at_millis: 10_000,
                },
                1_090,
            )
            .is_empty()
    );
    assert!(
        resolver_rb.states[&SagaId::new(281)]
            .accepted_compensations
            .is_empty()
    );
}

#[test]
fn step_failed_after_step_completed_distinguishes_effect_and_no_effect() {
    // Use a non-AnyParticipant failure authority so only unwinnable DAG checks trigger holds.
    let mut policy = open_position_policy(Duration::from_millis(100));
    policy.failure_authority = FailureAuthority::OnlySteps(HashSet::new());

    // Case 1: No-effect StepCompleted followed by no-effect StepFailed is ignored
    // and must not make the downstream DAG appear unwinnable.
    let mut resolver = TerminalResolver::new(policy.clone());
    let base = ctx_at("risk_check", 991, 1_000, 1_000);
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::SagaStarted {
                    context: base.clone(),
                    payload: vec![],
                },
                1_000,
            )
            .is_empty()
    );
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepCompleted {
                    context: base.next_step_unchecked("risk_check"),
                    output: vec![],
                    saga_input: vec![],
                    compensation_available: false,
                    has_declared_effect: false,
                },
                1_001,
            )
            .is_empty()
    );
    let after_contradictory = resolver.ingest_at(
        &SagaChoreographyEvent::StepFailed {
            context: base.next_step_unchecked("risk_check"),
            participant_id: "account-balance".into(),
            error_code: Some("late_err".into()),
            error: "stale failure".into(),
            requires_compensation: false,
        },
        1_002,
    );
    assert!(
        after_contradictory.is_empty(),
        "late no-effect StepFailed after no-effect StepCompleted must be ignored: {after_contradictory:?}"
    );
    assert!(
        !resolver.states[&SagaId::new(991)].is_terminal(),
        "saga must remain active after ignored no-effect StepFailed"
    );
    for step in [
        "positions_check",
        "universe_filter_hold",
        "book_snapshot_check",
    ] {
        assert!(
            resolver
                .ingest_at(
                    &SagaChoreographyEvent::StepCompleted {
                        context: base.next_step_unchecked(step),
                        output: vec![],
                        saga_input: vec![],
                        compensation_available: false,
                        has_declared_effect: false,
                    },
                    1_003,
                )
                .is_empty()
        );
    }
    let final_out = resolver.ingest_at(
        &SagaChoreographyEvent::StepCompleted {
            context: base.next_step_unchecked("create_order"),
            output: vec![],
            saga_input: vec![],
            compensation_available: false,
            has_declared_effect: false,
        },
        1_004,
    );
    assert!(
        matches!(
            final_out.as_slice(),
            [SagaChoreographyEvent::SagaCompleted { .. }]
        ),
        "saga must still complete cleanly: {final_out:?}"
    );

    // Case 2: StepCompleted with effect followed by StepFailed quarantines the saga.
    let mut resolver_fx = TerminalResolver::new(policy.clone());
    let base_fx = ctx_at("risk_check", 992, 2_000, 2_000);
    let _ = resolver_fx.ingest_at(&completed_effect(&base_fx, "risk_check"), 2_001);
    let quarantined = resolver_fx.ingest_at(
        &SagaChoreographyEvent::StepFailed {
            context: base_fx.next_step_unchecked("risk_check"),
            participant_id: "account-balance".into(),
            error_code: Some("late_err".into()),
            error: "contradictory failure after effect".into(),
            requires_compensation: false,
        },
        2_002,
    );
    assert!(
        matches!(
            quarantined.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, .. }] if step.as_ref() == "risk_check"
        ),
        "contradictory StepFailed after effect completion must quarantine: {quarantined:?}"
    );
    assert_eq!(
        resolver_fx.states[&SagaId::new(992)].terminal_kind(),
        Some(ParticipantTerminalKind::Quarantined)
    );

    // Case 3: No-effect StepCompleted followed by StepFailed requiring compensation
    // records the step as compensable and quarantines the saga.
    let mut resolver_req = TerminalResolver::new(policy);
    let base_req = ctx_at("risk_check", 993, 3_000, 3_000);
    let _ = resolver_req.ingest_at(
        &SagaChoreographyEvent::StepCompleted {
            context: base_req.next_step_unchecked("risk_check"),
            output: vec![],
            saga_input: vec![],
            compensation_available: false,
            has_declared_effect: false,
        },
        3_001,
    );
    let quarantined_req = resolver_req.ingest_at(
        &SagaChoreographyEvent::StepFailed {
            context: base_req.next_step_unchecked("risk_check"),
            participant_id: "account-balance".into(),
            error_code: Some("late_err".into()),
            error: "contradictory compensable failure".into(),
            requires_compensation: true,
        },
        3_002,
    );
    assert!(
        matches!(
            quarantined_req.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, .. }] if step.as_ref() == "risk_check"
        ),
        "contradictory compensable StepFailed must quarantine: {quarantined_req:?}"
    );
    assert!(
        resolver_req.states[&SagaId::new(993)]
            .compensable_steps
            .is_empty()
            && resolver_req.states[&SagaId::new(993)]
                .compensable_steps
                .capacity()
                == 0,
        "step-tracking collections are freed upon entering Terminal::Quarantined"
    );
    assert_eq!(
        resolver_req.states[&SagaId::new(993)].terminal_kind(),
        Some(ParticipantTerminalKind::Quarantined)
    );
}

#[test]
fn pb06_1_accepted_non_authoritative_step_timeout_detects_unwinnable_dag_immediately() {
    let mut policy = open_position_policy(Duration::from_secs(60));
    policy.failure_authority = FailureAuthority::OnlySteps(HashSet::from(["create_order".into()]));
    let mut resolver = TerminalResolver::new(policy);
    let base = ctx_at("risk_check", 1001, 1_000, 1_000);

    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepAccepted {
                    context: base.next_step_unchecked("risk_check"),
                    participant_id: "account-balance".into(),
                    execution_id: StepExecutionId::new("risk-timeout-1"),
                    deadline_at_millis: 1_100,
                    hard_deadline_at_millis: 2_000,
                    timeouts_enabled: true,
                    timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                        requires_compensation: false,
                    },
                    compensation_available: false,
                },
                1_000,
            )
            .is_empty()
    );

    let out = resolver.poll_timeouts_at(1_101);
    assert!(
        matches!(
            out.as_slice(),
            [
                SagaChoreographyEvent::StepFailed { context, .. },
                SagaChoreographyEvent::SagaFailed {
                    failure: Some(failure),
                    ..
                },
            ] if context.step_name.as_ref() == "risk_check"
                && failure.step_name.as_ref() == "risk_check"
                && failure.error_code.as_deref() == Some("idle")
        ),
        "non-authoritative accepted timeout on unwinnable DAG must fail immediately with StepFailed root cause: {out:?}"
    );
}

#[test]
fn pb06_2_external_compensation_requested_clears_queued_accepted_steps_and_renews_anchor() {
    let mut policy = open_position_policy(Duration::from_secs(60));
    policy.overall_timeout = Duration::from_secs(10);
    let mut resolver = TerminalResolver::new(policy);
    let base = ctx_at("risk_check", 1002, 1_000, 1_000);

    // Step `risk_check` is accepted with compensation_available=true and an aggressive forward deadline.
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepAccepted {
                    context: base.next_step_unchecked("risk_check"),
                    participant_id: "account-balance".into(),
                    execution_id: StepExecutionId::new("risk-exec-1"),
                    deadline_at_millis: 1_200,
                    hard_deadline_at_millis: 1_500,
                    timeouts_enabled: true,
                    timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                    compensation_available: true,
                },
                1_000,
            )
            .is_empty()
    );
    // External CompensationRequested arrives targeting `other_step`, leaving `risk_check` in plan.queue.
    let req = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationRequested {
            context: base.next_step_unchecked("external"),
            failed_step: "other_step".into(),
            reason: "external failure".into(),
            failure: crate::SagaFailureDetails {
                step_name: "other_step".into(),
                participant_id: "ext".into(),
                error_code: None,
                error_message: "boom".into(),
                at_millis: 5_000,
            },
            steps_to_compensate: vec!["other_step".into()],
        },
        5_000,
    );
    assert!(req.is_empty(), "{req:?}");
    let state = &resolver.states[&SagaId::new(1002)];
    assert!(
        !state.accepted_steps.contains_key("risk_check"),
        "queued rollback step must be removed from accepted_steps so forward timeout cannot fire"
    );
    assert_eq!(
        state.overall_anchor_millis, 5_000,
        "rollback transition via CompensationRequested must renew overall_anchor_millis"
    );
    // Older replayed timestamp must not pull overall_anchor_millis backward.
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationRequested {
            context: base.next_step_unchecked("external2"),
            failed_step: "other_step".into(),
            reason: "replayed".into(),
            failure: crate::SagaFailureDetails {
                step_name: "other_step".into(),
                participant_id: "ext".into(),
                error_code: None,
                error_message: "boom".into(),
                at_millis: 2_000,
            },
            steps_to_compensate: vec!["third_step".into()],
        },
        2_000,
    );
    assert_eq!(
        resolver.states[&SagaId::new(1002)].overall_anchor_millis,
        5_000
    );
    assert!(
        resolver.poll_timeouts_at(2_000).is_empty(),
        "forward accepted timeout for queued rollback step must not fire"
    );
}

#[test]
fn pb06_3_post_terminal_step_failed_and_comp_failed_and_premature_comp_completed() {
    // 1. After Terminal::Failed, uncompensated StepFailed(requires_compensation: true) quarantines.
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let base = ctx_at("risk_check", 1003, 1_000, 1_000);
    let _ = resolver.ingest_at(&completed_effect(&base, "risk_check"), 1_001);
    let req = resolver.ingest_at(&safe_rejection(&base, "create_order"), 1_002);
    assert!(singleton_request("risk_check")(&req));
    let done = resolver.ingest_at(&undone(&base, "risk_check"), 1_003);
    assert!(matches!(
        done.as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));
    // Replaying StepFailed(req_comp: true) for already-compensated `risk_check` stays Failed.
    assert!(
        resolver
            .ingest_at(&compensating_failure(&base, "risk_check"), 1_004)
            .is_empty()
    );
    assert_eq!(
        resolver.states[&SagaId::new(1003)].terminal_kind(),
        Some(ParticipantTerminalKind::Failed)
    );
    // Uncompensated StepFailed(req_comp: true) for `positions_check` escalates to Quarantined.
    let esc = resolver.ingest_at(&compensating_failure(&base, "positions_check"), 1_005);
    assert!(
        matches!(
            esc.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, .. }] if step.as_ref() == "positions_check"
        ),
        "post-Failed uncompensated StepFailed(requires_compensation=true) must quarantine: {esc:?}"
    );
    assert_eq!(
        resolver.states[&SagaId::new(1003)].terminal_kind(),
        Some(ParticipantTerminalKind::Quarantined)
    );

    // 2. After Terminal::Failed, CompensationFailed escalates to Quarantined.
    let base2 = ctx_at("create_order", 1004, 1_000, 1_000);
    let _ = resolver.ingest_at(&safe_rejection(&base2, "create_order"), 1_001);
    let cf = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationFailed {
            context: base2.next_step_unchecked("risk_check"),
            participant_id: "account-balance".into(),
            error: "undo failed late".into(),
            is_ambiguous: false,
        },
        1_002,
    );
    assert!(
        matches!(
            cf.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, .. }] if step.as_ref() == "risk_check"
        ),
        "post-Failed CompensationFailed must quarantine: {cf:?}"
    );

    // 3. After Terminal::Completed, StepFailed(req_comp: true) and CompensationFailed quarantine.
    let mut resolver_c = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());
    let base_c1 = ctx_at("create_order", 1005, 1_000, 1_000);
    let comp = resolver_c.ingest_at(
        &SagaChoreographyEvent::StepCompleted {
            context: base_c1.clone(),
            output: vec![],
            saga_input: vec![],
            compensation_available: false,
            has_declared_effect: false,
        },
        1_001,
    );
    assert!(matches!(
        comp.as_slice(),
        [SagaChoreographyEvent::SagaCompleted { .. }]
    ));
    let esc_c1 = resolver_c.ingest_at(&compensating_failure(&base_c1, "risk_check"), 1_002);
    assert!(
        matches!(
            esc_c1.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, .. }] if step.as_ref() == "risk_check"
        ),
        "post-Completed StepFailed(req_comp=true) must quarantine: {esc_c1:?}"
    );

    let base_c2 = ctx_at("create_order", 1006, 1_000, 1_000);
    let _ = resolver_c.ingest_at(
        &SagaChoreographyEvent::StepCompleted {
            context: base_c2.clone(),
            output: vec![],
            saga_input: vec![],
            compensation_available: false,
            has_declared_effect: false,
        },
        1_001,
    );
    let esc_c2 = resolver_c.ingest_at(
        &SagaChoreographyEvent::CompensationFailed {
            context: base_c2.next_step_unchecked("risk_check"),
            participant_id: "account-balance".into(),
            error: "late comp failure".into(),
            is_ambiguous: false,
        },
        1_002,
    );
    assert!(
        matches!(
            esc_c2.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, .. }] if step.as_ref() == "risk_check"
        ),
        "post-Completed CompensationFailed must quarantine: {esc_c2:?}"
    );

    // 4. Spurious CompensationCompleted during Forward or for unowned step must be ignored.
    let mut resolver_sp = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let base_sp = ctx_at("risk_check", 1007, 1_000, 1_000);
    let _ = resolver_sp.ingest_at(&completed_effect(&base_sp, "risk_check"), 1_001);
    assert!(
        resolver_sp
            .ingest_at(&undone(&base_sp, "risk_check"), 1_002)
            .is_empty()
    );
    let rb = resolver_sp.ingest_at(&safe_rejection(&base_sp, "create_order"), 1_003);
    assert!(
        singleton_request("risk_check")(&rb),
        "premature CompensationCompleted in Forward must not suppress rollback: {rb:?}"
    );
    // Unowned step during RollingBack must also be ignored.
    assert!(
        resolver_sp
            .ingest_at(&undone(&base_sp, "positions_check"), 1_004)
            .is_empty()
    );
    assert!(
        !resolver_sp.states[&SagaId::new(1007)]
            .has_flag("positions_check", super::StepFlags::COMP_COMPLETED)
    );
}

#[test]
fn pb06_3_anyof_and_quorum_do_not_complete_with_uncompensated_failed_sibling() {
    let steps = Box::leak(Box::new([
        SagaWorkflowStepContract {
            step_name: "a",
            participant_id: "pa",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "b",
            participant_id: "pb",
            depends_on: DependencySpec::OnSagaStart,
        },
    ]));
    for criteria in [
        SuccessCriteria::AnyOf(HashSet::from(["a".into(), "b".into()])),
        SuccessCriteria::Quorum {
            group_steps: HashSet::from(["a".into(), "b".into()]),
            required_count: 1,
        },
    ] {
        let policy = TerminalPolicy::new_unchecked(
            "order_lifecycle".into(),
            "anyof-uncomp/default".into(),
            FailureAuthority::OnlySteps(HashSet::from(["b".into()])),
            criteria,
            Duration::from_secs(60),
            Duration::from_secs(60),
            steps,
        );
        let mut resolver = TerminalResolver::new(policy);
        let base = ctx_at("a", 1010, 1_000, 1_000);
        // Non-authoritative sibling `a` fails with requires_compensation=true.
        assert!(
            resolver
                .ingest_at(&compensating_failure(&base, "a"), 1_001)
                .is_empty()
        );
        // Authorized sibling `b` completes; criteria would be satisfied, but `a` is uncompensated!
        let out = resolver.ingest_at(
            &SagaChoreographyEvent::StepCompleted {
                context: base.next_step_unchecked("b"),
                output: vec![],
                saga_input: vec![],
                compensation_available: false,
                has_declared_effect: false,
            },
            1_002,
        );
        assert!(
            !out.iter()
                .any(|ev| matches!(ev, SagaChoreographyEvent::SagaCompleted { .. })),
            "must never emit SagaCompleted while failed sibling `a` is uncompensated: {out:?}"
        );
        assert!(
            singleton_request("a")(&out),
            "must initiate compensation of failed sibling `a`: {out:?}"
        );
        let done = resolver.ingest_at(&undone(&base, "a"), 1_003);
        assert!(matches!(
            done.as_slice(),
            [SagaChoreographyEvent::SagaFailed { .. }]
        ));
    }
}

#[test]
fn pb06_4_conflicting_execution_ids_immutable_renewals_and_late_effects() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let base = ctx_at("risk_check", 1020, 1_000, 1_000);

    // 1. Conflicting concurrent StepAccepted execution_id quarantines instead of overwriting.
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepAccepted {
                    context: base.next_step_unchecked("risk_check"),
                    participant_id: "p1".into(),
                    execution_id: StepExecutionId::new("exec-1"),
                    deadline_at_millis: 2_000,
                    hard_deadline_at_millis: 4_000,
                    timeouts_enabled: true,
                    timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                    compensation_available: false,
                },
                1_001,
            )
            .is_empty()
    );
    let conflict = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: base.next_step_unchecked("risk_check"),
            participant_id: "p2".into(),
            execution_id: StepExecutionId::new("exec-2"),
            deadline_at_millis: 5_000,
            hard_deadline_at_millis: 9_000,
            timeouts_enabled: false,
            timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: false,
            },
            compensation_available: false,
        },
        1_002,
    );
    assert!(
        matches!(
            conflict.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { reason, step, .. }]
                if step.as_ref() == "risk_check"
                    && reason.contains("conflicting concurrent accepted execution_id")
        ),
        "conflicting StepAccepted execution_id must quarantine: {conflict:?}"
    );

    // 2. Same-execution_id renewal keeps hard_deadline fixed, caps deadline, refuses disarm/downgrade.
    let base2 = ctx_at("risk_check", 1021, 1_000, 1_000);
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepAccepted {
                    context: base2.next_step_unchecked("risk_check"),
                    participant_id: "p1".into(),
                    execution_id: StepExecutionId::new("exec-1"),
                    deadline_at_millis: 2_000,
                    hard_deadline_at_millis: 4_000,
                    timeouts_enabled: true,
                    timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                    compensation_available: false,
                },
                1_001,
            )
            .is_empty()
    );
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: base2.next_step_unchecked("risk_check"),
            participant_id: "p1".into(),
            execution_id: StepExecutionId::new("exec-1"),
            deadline_at_millis: 9_000,
            hard_deadline_at_millis: 20_000,
            timeouts_enabled: false,
            timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: false,
            },
            compensation_available: false,
        },
        1_002,
    );
    let acc = &resolver.states[&SagaId::new(1021)].accepted_steps["risk_check"];
    assert_eq!(acc.hard_deadline_at_millis, 4_000);
    assert_eq!(acc.deadline_at_millis, 4_000);
    assert!(acc.timeouts_enabled);
    assert_eq!(
        acc.timeout_outcome,
        AcceptedStepTimeoutOutcome::QuarantineSaga
    );

    // 3. Recovery re-arming false -> true IS permitted.
    let base3 = ctx_at("risk_check", 1022, 1_000, 1_000);
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: base3.next_step_unchecked("risk_check"),
            participant_id: "p1".into(),
            execution_id: StepExecutionId::new("exec-1"),
            deadline_at_millis: 2_000,
            hard_deadline_at_millis: 4_000,
            timeouts_enabled: false,
            timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: false,
            },
            compensation_available: false,
        },
        1_001,
    );
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: base3.next_step_unchecked("risk_check"),
            participant_id: "p1".into(),
            execution_id: StepExecutionId::new("exec-1"),
            deadline_at_millis: 3_000,
            hard_deadline_at_millis: 8_000,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: false,
        },
        1_002,
    );
    let acc3 = &resolver.states[&SagaId::new(1022)].accepted_steps["risk_check"];
    assert!(acc3.timeouts_enabled);
    assert_eq!(
        acc3.timeout_outcome,
        AcceptedStepTimeoutOutcome::QuarantineSaga
    );
    assert_eq!(acc3.hard_deadline_at_millis, 4_000);
    assert_eq!(acc3.deadline_at_millis, 3_000);

    // 4. Conflicting CompensationAccepted execution_id quarantines & hard_deadline stays fixed.
    let base4 = ctx_at("a", 1023, 1_000, 1_000);
    let _ = resolver.ingest_at(&completed_effect(&base4, "a"), 1_001);
    let rb = resolver.ingest_at(&safe_rejection(&base4, "create_order"), 1_002);
    assert!(singleton_request("a")(&rb));
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::CompensationAccepted {
                    context: base4.next_step_unchecked("a"),
                    participant_id: "pa".into(),
                    execution_id: StepExecutionId::new("undo-1"),
                    deadline_at_millis: 2_000,
                    hard_deadline_at_millis: 4_000,
                },
                1_003,
            )
            .is_empty()
    );
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationAccepted {
            context: base4.next_step_unchecked("a"),
            participant_id: "pa".into(),
            execution_id: StepExecutionId::new("undo-1"),
            deadline_at_millis: 9_000,
            hard_deadline_at_millis: 15_000,
        },
        1_004,
    );
    let comp_acc = &resolver.states[&SagaId::new(1023)].accepted_compensations["a"];
    assert_eq!(comp_acc.hard_deadline_at_millis, 4_000);
    assert_eq!(comp_acc.deadline_at_millis, 4_000);

    let comp_conflict = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationAccepted {
            context: base4.next_step_unchecked("a"),
            participant_id: "pa".into(),
            execution_id: StepExecutionId::new("undo-2"),
            deadline_at_millis: 5_000,
            hard_deadline_at_millis: 6_000,
        },
        1_005,
    );
    assert!(
        matches!(
            comp_conflict.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { reason, step, .. }]
                if step.as_ref() == "a"
                    && reason.contains("conflicting concurrent accepted execution_id")
        ),
        "conflicting CompensationAccepted execution_id must quarantine: {comp_conflict:?}"
    );

    // 5. During RollingBack, StepAccepted with a new unseen execution_id on completed/compensated step quarantines.
    let base5 = ctx_at("a", 1024, 1_000, 1_000);
    let _ = resolver.ingest_at(&completed_effect(&base5, "a"), 1_001);
    let _ = resolver.ingest_at(&completed_effect(&base5, "b"), 1_002);
    let _ = resolver.ingest_at(&safe_rejection(&base5, "create_order"), 1_003);
    let _ = resolver.ingest_at(&undone(&base5, "b"), 1_004); // `b` compensated, `a` still rolling back
    let unseen_rb = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: base5.next_step_unchecked("b"),
            participant_id: "pb".into(),
            execution_id: StepExecutionId::new("exec-new-after-undo"),
            deadline_at_millis: 5_000,
            hard_deadline_at_millis: 6_000,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: true,
        },
        1_005,
    );
    assert!(
        matches!(
            unseen_rb.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, .. }] if step.as_ref() == "b"
        ),
        "new unseen StepAccepted during rollback on compensated step must quarantine: {unseen_rb:?}"
    );

    // 6. After Terminal::Failed, unseen StepAccepted on previously completed step quarantines,
    //    while replay of seen execution_id is ignored, and newly irreversible StepCompleted quarantines.
    let base6 = ctx_at("a", 1025, 1_000, 1_000);
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: base6.next_step_unchecked("a"),
            participant_id: "pa".into(),
            execution_id: StepExecutionId::new("exec-seen"),
            deadline_at_millis: 5_000,
            hard_deadline_at_millis: 6_000,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: true,
        },
        1_001,
    );
    let _ = resolver.ingest_at(&completed_effect(&base6, "a"), 1_002);
    let _ = resolver.ingest_at(&safe_rejection(&base6, "create_order"), 1_003);
    let failed6 = resolver.ingest_at(&undone(&base6, "a"), 1_004);
    assert!(matches!(
        failed6.as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));
    // Replay of already-seen execution_id is ignored.
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepAccepted {
                    context: base6.next_step_unchecked("a"),
                    participant_id: "pa".into(),
                    execution_id: StepExecutionId::new("exec-seen"),
                    deadline_at_millis: 5_000,
                    hard_deadline_at_millis: 6_000,
                    timeouts_enabled: true,
                    timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                    compensation_available: true,
                },
                1_005,
            )
            .is_empty()
    );
    // New unseen execution_id on previously completed/compensated step quarantines.
    let unseen_post = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: base6.next_step_unchecked("a"),
            participant_id: "pa".into(),
            execution_id: StepExecutionId::new("exec-unseen-2"),
            deadline_at_millis: 5_000,
            hard_deadline_at_millis: 6_000,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: true,
        },
        1_006,
    );
    assert!(
        matches!(
            unseen_post.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, .. }] if step.as_ref() == "a"
        ),
        "new unseen StepAccepted after Failed must quarantine: {unseen_post:?}"
    );

    // 7. After Terminal::Failed, irreversible StepCompleted for a step previously in completed_steps quarantines.
    let base7 = ctx_at("a", 1026, 1_000, 1_000);
    let _ = resolver.ingest_at(&completed_effect(&base7, "a"), 1_001);
    let _ = resolver.ingest_at(&safe_rejection(&base7, "create_order"), 1_002);
    let _ = resolver.ingest_at(&undone(&base7, "a"), 1_003);
    let irrev_post = resolver.ingest_at(&completed_irreversible_effect(&base7, "a"), 1_004);
    assert!(
        matches!(
            irrev_post.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { step, .. }] if step.as_ref() == "a"
        ),
        "post-Failed irreversible StepCompleted on previously compensable step must quarantine: {irrev_post:?}"
    );

    // 8. Duplicate StepCompleted newly claiming compensation_available or has_declared_effect is recorded.
    let mut resolver8 = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let base8 = ctx_at("risk_check", 1027, 1_000, 1_000);
    assert!(
        resolver8
            .ingest_at(
                &SagaChoreographyEvent::StepCompleted {
                    context: base8.next_step_unchecked("risk_check"),
                    output: vec![],
                    saga_input: vec![],
                    compensation_available: false,
                    has_declared_effect: false,
                },
                1_001,
            )
            .is_empty()
    );
    assert!(
        resolver8
            .ingest_at(&completed_effect(&base8, "risk_check"), 1_002)
            .is_empty()
    );
    let rb8 = resolver8.ingest_at(&safe_rejection(&base8, "create_order"), 1_003);
    assert!(
        singleton_request("risk_check")(&rb8),
        "duplicate StepCompleted upgrading to compensation_available=true must be rolled back: {rb8:?}"
    );
}

#[test]
fn pb04_3_directional_cross_run_quarantine() {
    let mut resolver = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());

    // Case 1: Older run quarantine fences a newer Completed run (existing behavior preserved).
    let newer_done = ctx_at("create_order", 1030, 2_000, 2_000);
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepCompleted {
            context: newer_done.clone(),
            output: vec![],
            saga_input: vec![],
            compensation_available: false,
            has_declared_effect: false,
        },
        2_001,
    );
    let old_q = resolver.ingest_at(
        &SagaChoreographyEvent::SagaQuarantined {
            context: ctx_at("create_order", 1030, 1_000, 1_001),
            reason: "old run ambiguity".into(),
            step: "create_order".into(),
            participant_id: "p".into(),
        },
        2_002,
    );
    assert!(matches!(
        old_q.as_slice(),
        [SagaChoreographyEvent::SagaQuarantined { context, reason, .. }]
            if context.saga_started_at_millis == 2_000 && reason.contains("unresolved quarantine in run 1000")
    ));
    assert_eq!(
        resolver.states[&SagaId::new(1030)].run_started_at_millis,
        2_000
    );
    assert_eq!(
        resolver.states[&SagaId::new(1030)].terminal_kind(),
        Some(ParticipantTerminalKind::Quarantined)
    );

    // Case 2: Newer run quarantine over an older Completed run replaces state for NEW run (2_000),
    //         without retroactively corrupting the older Completed run's run_started_at_millis.
    let older_done = ctx_at("create_order", 1031, 1_000, 1_000);
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepCompleted {
            context: older_done,
            output: vec![],
            saga_input: vec![],
            compensation_available: false,
            has_declared_effect: false,
        },
        1_001,
    );
    let new_q = resolver.ingest_at(
        &SagaChoreographyEvent::SagaQuarantined {
            context: ctx_at("create_order", 1031, 2_000, 2_001),
            reason: "new run ambiguity".into(),
            step: "create_order".into(),
            participant_id: "p".into(),
        },
        2_001,
    );
    assert!(
        matches!(
            new_q.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { context, reason, .. }]
                if context.saga_started_at_millis == 2_000 && reason.as_ref() == "new run ambiguity"
        ),
        "newer run quarantine over Completed run must emit for new run context: {new_q:?}"
    );
    assert_eq!(
        resolver.states[&SagaId::new(1031)].run_started_at_millis,
        2_000
    );
    assert_eq!(
        resolver.states[&SagaId::new(1031)].terminal_kind(),
        Some(ParticipantTerminalKind::Quarantined)
    );

    // Case 3: Newer run quarantine over an older Active run still quarantines the older active run.
    let older_active = ctx_at("risk_check", 1032, 1_000, 1_000);
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::SagaStarted {
            context: older_active,
            payload: vec![],
        },
        1_000,
    );
    let active_q = resolver.ingest_at(
        &SagaChoreographyEvent::SagaQuarantined {
            context: ctx_at("risk_check", 1032, 2_000, 2_001),
            reason: "concurrent ambiguity".into(),
            step: "risk_check".into(),
            participant_id: "p".into(),
        },
        2_001,
    );
    assert!(matches!(
        active_q.as_slice(),
        [SagaChoreographyEvent::SagaQuarantined { context, reason, .. }]
            if context.saga_started_at_millis == 1_000 && reason.contains("unresolved quarantine in run 2000")
    ));
    assert_eq!(
        resolver.states[&SagaId::new(1032)].run_started_at_millis,
        1_000
    );
    assert_eq!(
        resolver.states[&SagaId::new(1032)].terminal_kind(),
        Some(ParticipantTerminalKind::Quarantined)
    );
}

#[test]
fn pb06_5_try_new_and_clamp_anchors_to_now() {
    let mut invalid = TerminalPolicy::order_lifecycle_default();
    invalid.overall_timeout = Duration::ZERO;
    assert_eq!(
        TerminalResolver::try_new(invalid).unwrap_err(),
        crate::resolver::TerminalPolicyError::ZeroOverallTimeout
    );

    let mut policy = open_position_policy(Duration::from_millis(100));
    policy.overall_timeout = Duration::from_millis(500);
    let mut resolver = TerminalResolver::try_new(policy).expect("valid policy");
    let base = ctx_at("risk_check", 1040, 1_000, 1_000);
    // Seed with a future-skewed event timestamp simulating NTP backward jump.
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::SagaStarted {
            context: base,
            payload: vec![],
        },
        100_000,
    );
    assert!(resolver.poll_timeouts_at(2_000).is_empty());
    resolver.clamp_anchors_to_now(2_000);
    assert_eq!(
        resolver.states[&SagaId::new(1040)].overall_anchor_millis,
        2_000
    );
    assert_eq!(
        resolver.states[&SagaId::new(1040)].last_progress_at_millis,
        2_000
    );
    let expired = resolver.poll_timeouts_at(2_101);
    assert!(
        matches!(
            expired.as_slice(),
            [SagaChoreographyEvent::SagaFailed { reason, .. }] if reason.contains("stalled_timeout")
        ),
        "clamped anchors must restore stalled timeout firing: {expired:?}"
    );
}

#[test]
fn perf03a_terminal_frees_step_tracking_and_evict_reconciled_quarantine() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    // Completed without rollback frees all tracking collections.
    complete_open_position_run(&mut resolver, 1050, 1_000);
    let s_ok = &resolver.states[&SagaId::new(1050)];
    assert_eq!(s_ok.step_flags.capacity(), 0);
    assert_eq!(s_ok.compensable_steps.capacity(), 0);
    assert_eq!(s_ok.accepted_participants.capacity(), 0);
    assert_eq!(s_ok.accepted_steps.capacity(), 0);
    assert_eq!(s_ok.accepted_compensations.capacity(), 0);
    assert_eq!(s_ok.seen_accepted_executions.capacity(), 0);
    assert_eq!(s_ok.seen_accepted_comp_executions.capacity(), 0);
    assert!(!resolver.evict_reconciled_quarantine(SagaId::new(1050)));

    // Quarantined frees all tracking collections and can be evicted explicitly.
    let base_q = ctx_at("risk_check", 1051, 1_000, 1_000);
    let _ = resolver.ingest_at(&completed_effect(&base_q, "risk_check"), 1_001);
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::SagaQuarantined {
            context: base_q.next_step_unchecked("participant"),
            reason: "needs reconciliation".into(),
            step: "risk_check".into(),
            participant_id: "account-balance".into(),
        },
        1_002,
    );
    let s_q = &resolver.states[&SagaId::new(1051)];
    assert_eq!(s_q.step_flags.capacity(), 0);
    assert_eq!(s_q.compensable_steps.capacity(), 0);
    assert_eq!(s_q.accepted_participants.capacity(), 0);
    assert_eq!(s_q.seen_accepted_executions.capacity(), 0);
    assert!(resolver.evict_reconciled_quarantine(SagaId::new(1051)));
    assert!(!resolver.states.contains_key(&SagaId::new(1051)));
    assert!(!resolver.evict_reconciled_quarantine(SagaId::new(1051)));

    // Active runs cannot be evicted via evict_reconciled_quarantine.
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::SagaStarted {
            context: ctx_at("risk_check", 1052, 1_000, 1_000),
            payload: vec![],
        },
        1_000,
    );
    assert!(!resolver.evict_reconciled_quarantine(SagaId::new(1052)));
    assert!(resolver.states.contains_key(&SagaId::new(1052)));
}

#[test]
fn perf04b_deadline_index_polls_only_due_runs_and_unlatch_skips_stale_generations() {
    let mut policy = open_position_policy(Duration::from_millis(100));
    policy.overall_timeout = Duration::from_secs(10);
    let mut resolver = TerminalResolver::with_latch_retention(policy, 2);

    // Seed three active runs with staggered deadlines.
    for (id, start) in [(1062, 1_000), (1060, 1_000), (1061, 2_000)] {
        let _ = resolver.ingest_at(
            &SagaChoreographyEvent::SagaStarted {
                context: ctx_at("risk_check", id, start, start),
                payload: vec![],
            },
            start,
        );
    }
    assert_eq!(resolver.deadline_index.len(), 3);
    assert!(resolver.poll_timeouts_at(1_100).is_empty());

    // Only 1060 and 1062 are due at 1_101; emitted in deterministic SagaId order.
    let expired = resolver.poll_timeouts_at(1_101);
    let ids: Vec<u64> = expired.iter().map(|e| e.context().saga_id.get()).collect();
    assert_eq!(ids, vec![1060, 1062]);
    assert_eq!(resolver.deadline_index.len(), 1);
    assert!(
        resolver
            .deadline_index
            .contains(&(2_100, SagaId::new(1061)))
    );

    // Upgrade 1060 to Quarantined (stale entry left in terminal_latched_order), then latch 1063 and 1064.
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::SagaQuarantined {
            context: ctx_at("risk_check", 1060, 1_000, 1_102),
            reason: "late fence".into(),
            step: "risk_check".into(),
            participant_id: "p".into(),
        },
        1_102,
    );
    assert_eq!(resolver.states[&SagaId::new(1060)].latch_gen, 0);
    complete_open_position_run(&mut resolver, 1063, 1_500);
    complete_open_position_run(&mut resolver, 1064, 1_600);
    // Retention is 2: 1062 evicted, 1063 and 1064 retained, quarantined 1060 pinned.
    assert!(resolver.states.contains_key(&SagaId::new(1060)));
    assert!(!resolver.states.contains_key(&SagaId::new(1062)));
    assert!(resolver.states.contains_key(&SagaId::new(1063)));
    assert!(resolver.states.contains_key(&SagaId::new(1064)));
    assert_eq!(resolver.terminal_latched_set.len(), 2);

    // Expire remaining active run 1061 -> deadline_index becomes empty.
    let expired_final = resolver.poll_timeouts_at(2_101);
    assert_eq!(expired_final.len(), 1);
    assert_eq!(expired_final[0].context().saga_id, SagaId::new(1061));
    assert!(resolver.deadline_index.is_empty());
}

#[test]
fn simp03_post_failure_event_escalates_helper_matrix() {
    use super::post_failure_event_escalates;

    let base = ctx_at("a", 1070, 1_000, 1_000);
    let comp_failed = SagaChoreographyEvent::CompensationFailed {
        context: base.clone(),
        participant_id: "pa".into(),
        error: "boom".into(),
        is_ambiguous: false,
    };
    let step_failed_comp = compensating_failure(&base, "a");
    let step_failed_safe = safe_rejection(&base, "a");
    let step_comp_ok = completed_effect(&base, "a");
    let step_irrev_ok = completed_irreversible_effect(&base, "a");
    let step_acc = accepted_potential(&base, "a");

    // Quarantined never escalates.
    assert!(!post_failure_event_escalates(
        ParticipantTerminalKind::Quarantined,
        false,
        &comp_failed,
        |_| false,
        |_| false,
        |_, _| false,
        |_| false,
    ));
    // Completed (no rollback) escalates on CompensationFailed and uncompensated StepFailed(req_comp=true).
    assert!(post_failure_event_escalates(
        ParticipantTerminalKind::Completed,
        false,
        &comp_failed,
        |_| true,
        |_| true,
        |_, _| true,
        |_| true,
    ));
    assert!(post_failure_event_escalates(
        ParticipantTerminalKind::Completed,
        false,
        &step_failed_comp,
        |_| true,
        |_| true,
        |_, _| true,
        |_| false,
    ));
    assert!(!post_failure_event_escalates(
        ParticipantTerminalKind::Completed,
        false,
        &step_failed_safe,
        |_| false,
        |_| false,
        |_, _| false,
        |_| false,
    ));
    assert!(!post_failure_event_escalates(
        ParticipantTerminalKind::Completed,
        false,
        &step_comp_ok,
        |_| false,
        |_| false,
        |_, _| false,
        |_| false,
    ));
    // Failed escalates on unseen compensable, unseen irreversible, unseen execution_id,
    // uncompensated StepFailed(req_comp=true), and CompensationFailed.
    assert!(post_failure_event_escalates(
        ParticipantTerminalKind::Failed,
        true,
        &step_comp_ok,
        |_| false,
        |_| true,
        |_, _| true,
        |_| true,
    ));
    assert!(!post_failure_event_escalates(
        ParticipantTerminalKind::Failed,
        true,
        &step_comp_ok,
        |_| true,
        |_| false,
        |_, _| false,
        |_| false,
    ));
    assert!(post_failure_event_escalates(
        ParticipantTerminalKind::Failed,
        false,
        &step_irrev_ok,
        |_| true,
        |_| false,
        |_, _| true,
        |_| true,
    ));
    assert!(post_failure_event_escalates(
        ParticipantTerminalKind::Failed,
        false,
        &step_acc,
        |_| true,
        |_| true,
        |_, _| false,
        |_| true,
    ));
    assert!(!post_failure_event_escalates(
        ParticipantTerminalKind::Failed,
        false,
        &step_acc,
        |_| false,
        |_| false,
        |_, _| true,
        |_| false,
    ));
    assert!(!post_failure_event_escalates(
        ParticipantTerminalKind::Failed,
        true,
        &step_failed_comp,
        |_| false,
        |_| false,
        |_, _| false,
        |_| true,
    ));
}

#[test]
fn pb04a_primary_failure_upgrade_during_rolling_back_compensates_step_idempotently() {
    let mut policy =
        open_position_policy(Duration::from_secs(60)).with_workflow_steps_unchecked(&[]);
    policy.failure_authority = FailureAuthority::AnyParticipant;
    let mut resolver = TerminalResolver::new(policy);
    let base = ctx_at("a", 1200, 1_000, 1_000);

    // Step `a` completes with a compensable effect.
    assert!(
        resolver
            .ingest_at(&completed_effect(&base, "a"), 1_001)
            .is_empty()
    );
    // Step `b` is accepted with FailStep { requires_compensation: false }.
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepAccepted {
                    context: base.next_step_unchecked("b"),
                    participant_id: "pb".into(),
                    execution_id: StepExecutionId::new("exec-b-1"),
                    deadline_at_millis: 1_050,
                    hard_deadline_at_millis: 1_100,
                    timeouts_enabled: true,
                    timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                        requires_compensation: false,
                    },
                    compensation_available: true,
                },
                1_002,
            )
            .is_empty()
    );
    // Timeout emits StepFailed(b, false) and enters RollingBack requesting `a`.
    let timed_out = resolver.poll_timeouts_at(1_051);
    assert!(matches!(
        timed_out.as_slice(),
        [
            SagaChoreographyEvent::StepFailed {
                requires_compensation: false,
                ..
            },
            SagaChoreographyEvent::CompensationRequested {
                steps_to_compensate,
                ..
            }
        ] if steps_to_compensate.as_slice() == [Box::<str>::from("a")]
    ));

    // Late StepFailed(b, requires_compensation: true) upgrades the primary failure during RollingBack.
    assert!(
        resolver
            .ingest_at(&compensating_failure(&base, "b"), 1_052)
            .is_empty()
    );
    let state = &resolver.states[&SagaId::new(1200)];
    assert!(state.has_compensable_step("b"));
    assert!(matches!(
        &state.phase,
        ResolutionPhase::RollingBack {
            primary_requires_compensation: true,
            plan,
            ..
        } if plan.queue.iter().any(|s| s.as_ref() == "b")
    ));

    // Duplicate StepFailed(b, true) is strictly idempotent.
    assert!(
        resolver
            .ingest_at(&compensating_failure(&base, "b"), 1_053)
            .is_empty()
    );
    let state = &resolver.states[&SagaId::new(1200)];
    assert_eq!(
        state
            .compensable_steps
            .iter()
            .filter(|s| s.as_ref() == "b")
            .count(),
        1
    );

    // Completing compensation for `a` must request compensation for `b` instead of finishing.
    let after_a = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationCompleted {
            context: base.next_step_unchecked("a"),
        },
        1_054,
    );
    assert!(
        singleton_request("b")(&after_a),
        "expected compensation request for upgraded primary failure b: {after_a:?}"
    );

    // Completing compensation for `b` finishes the saga cleanly as Failed.
    let after_b = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationCompleted {
            context: base.next_step_unchecked("b"),
        },
        1_055,
    );
    assert!(matches!(
        after_b.as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));
}

#[test]
fn pb04b_unseen_step_accepted_execution_quarantines_rollback_owned_and_settled_steps() {
    // 1) Rollback-owned step with unseen execution_id quarantines.
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let base = ctx_at("risk_check", 1210, 1_000, 1_000);
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepAccepted {
                    context: base.next_step_unchecked("risk_check"),
                    participant_id: "risk".into(),
                    execution_id: StepExecutionId::new("risk-1"),
                    deadline_at_millis: 2_000,
                    hard_deadline_at_millis: 3_000,
                    timeouts_enabled: true,
                    timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                    compensation_available: true,
                },
                1_001,
            )
            .is_empty()
    );
    let rb = resolver.ingest_at(&safe_rejection(&base, "create_order"), 1_002);
    assert!(singleton_request("risk_check")(&rb));
    // Conflicting unseen execution_id on rollback-owned step must quarantine.
    let q = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: base.next_step_unchecked("risk_check"),
            participant_id: "risk".into(),
            execution_id: StepExecutionId::new("risk-2-split-brain"),
            deadline_at_millis: 2_000,
            hard_deadline_at_millis: 3_000,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: true,
        },
        1_003,
    );
    assert!(matches!(
        q.as_slice(),
        [SagaChoreographyEvent::SagaQuarantined { .. }]
    ));

    // 2) Forward completed_steps with unseen execution_id quarantines.
    let mut policy =
        open_position_policy(Duration::from_secs(60)).with_workflow_steps_unchecked(&[]);
    policy.failure_authority = FailureAuthority::OnlySteps(HashSet::from(["create_order".into()]));
    let mut resolver = TerminalResolver::new(policy.clone());
    let base = ctx_at("risk_check", 1211, 1_000, 1_000);
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepCompleted {
            context: base.next_step_unchecked("risk_check"),
            output: vec![],
            saga_input: vec![],
            compensation_available: false,
            has_declared_effect: false,
        },
        1_001,
    );
    let q = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: base.next_step_unchecked("risk_check"),
            participant_id: "risk".into(),
            execution_id: StepExecutionId::new("unseen-after-complete"),
            deadline_at_millis: 2_000,
            hard_deadline_at_millis: 3_000,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: false,
        },
        1_002,
    );
    assert!(matches!(
        q.as_slice(),
        [SagaChoreographyEvent::SagaQuarantined { .. }]
    ));

    // 3) Forward failed_steps with unseen execution_id quarantines.
    let mut resolver = TerminalResolver::new(policy);
    let base = ctx_at("risk_check", 1212, 1_000, 1_000);
    let _ = resolver.ingest_at(&safe_rejection(&base, "positions_check"), 1_001);
    let q = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: base.next_step_unchecked("positions_check"),
            participant_id: "positions".into(),
            execution_id: StepExecutionId::new("unseen-after-fail"),
            deadline_at_millis: 2_000,
            hard_deadline_at_millis: 3_000,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: false,
        },
        1_002,
    );
    assert!(matches!(
        q.as_slice(),
        [SagaChoreographyEvent::SagaQuarantined { .. }]
    ));
}

#[test]
fn late_non_authoritative_failure_does_not_latch_failure_or_prove_the_missing_root() {
    static CHAIN: &[SagaWorkflowStepContract] = &[
        SagaWorkflowStepContract {
            step_name: "a",
            participant_id: "pa",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "mid",
            participant_id: "pm",
            depends_on: DependencySpec::After("a"),
        },
        SagaWorkflowStepContract {
            step_name: "create_order",
            participant_id: "po",
            depends_on: DependencySpec::After("mid"),
        },
    ];
    let policy = TerminalPolicy::order_lifecycle_default()
        .with_workflow_steps_unchecked(CHAIN)
        .with_failure_authority_unchecked(FailureAuthority::OnlySteps(HashSet::from([
            "create_order".into(),
        ])));
    let mut resolver = TerminalResolver::try_new(policy).expect("valid policy");
    let base = ctx_at("a", 1220, 1_000, 1_000);
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::SagaStarted {
                    context: base.clone(),
                    payload: vec![],
                },
                1_000,
            )
            .is_empty()
    );

    assert!(
        resolver
            .ingest_at(&completed_effect(&base, "mid"), 1_001)
            .is_empty()
    );
    // Late non-authoritative failure of upstream `a` must not declare the saga unwinnable.
    assert!(
        resolver
            .ingest_at(&safe_rejection(&base, "a"), 1_002)
            .is_empty()
    );
    // The early completion does not establish a successful path through `a`.
    let out = resolver.ingest_at(&completed_effect(&base, "create_order"), 1_003);
    assert!(out.is_empty());
    assert!(matches!(
        resolver.states[&base.saga_id].phase,
        ResolutionPhase::Forward {
            held_failure: None,
            ..
        }
    ));
}

#[test]
fn pb04d_poll_timeouts_at_clamps_anchors_on_backward_clock_jump() {
    let policy = TerminalPolicy::order_lifecycle_default()
        .try_with_overall_timeout(Duration::from_millis(100))
        .unwrap()
        .try_with_stalled_timeout(Duration::from_millis(100))
        .unwrap();
    let mut resolver = TerminalResolver::try_new(policy).expect("valid policy");
    let base = ctx_at("start", 1230, 2_000, 2_000);

    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::SagaStarted {
                    context: base,
                    payload: vec![],
                },
                2_000,
            )
            .is_empty()
    );
    assert!(resolver.poll_timeouts_at(2_000).is_empty());

    // Simulate a backward NTP wall-clock jump from 2_000 to 500.
    assert!(resolver.poll_timeouts_at(500).is_empty());
    let state = &resolver.states[&SagaId::new(1230)];
    assert_eq!(state.overall_anchor_millis, 500);
    assert_eq!(state.last_progress_at_millis, 500);

    // Timeout fires promptly at 500 + 100 + 1 instead of waiting for 2_101.
    let expired = resolver.poll_timeouts_at(601);
    assert!(matches!(
        expired.as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));
}

#[test]
fn pb04e_policy_validate_and_try_new_reject_malformed_and_cyclic_workflow_steps() {
    use super::TerminalPolicyError;

    let base = TerminalPolicy::order_lifecycle_default();

    let cyclic = vec![
        SagaWorkflowStepContract {
            step_name: "create_order",
            participant_id: "p1",
            depends_on: DependencySpec::After("b"),
        },
        SagaWorkflowStepContract {
            step_name: "b",
            participant_id: "p2",
            depends_on: DependencySpec::After("create_order"),
        },
    ];
    assert!(matches!(
        TerminalResolver::try_new(base.clone().with_owned_workflow_steps_unchecked(cyclic)),
        Err(TerminalPolicyError::InvalidWorkflowGraph(_))
    ));

    let dup = vec![
        SagaWorkflowStepContract {
            step_name: "create_order",
            participant_id: "p1",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "create_order",
            participant_id: "p2",
            depends_on: DependencySpec::OnSagaStart,
        },
    ];
    assert!(matches!(
        base.clone()
            .with_owned_workflow_steps_unchecked(dup)
            .validate(),
        Err(TerminalPolicyError::InvalidWorkflowGraph(_))
    ));

    let empty_name = vec![SagaWorkflowStepContract {
        step_name: "",
        participant_id: "p1",
        depends_on: DependencySpec::OnSagaStart,
    }];
    assert!(matches!(
        base.clone()
            .with_owned_workflow_steps_unchecked(empty_name)
            .validate(),
        Err(TerminalPolicyError::InvalidWorkflowGraph(_))
    ));

    let reserved = vec![SagaWorkflowStepContract {
        step_name: TERMINAL_RESOLVER_STEP,
        participant_id: "p1",
        depends_on: DependencySpec::OnSagaStart,
    }];
    assert!(matches!(
        base.clone()
            .with_owned_workflow_steps_unchecked(reserved)
            .validate(),
        Err(TerminalPolicyError::InvalidWorkflowGraph(_))
    ));

    let empty_dep_group = vec![
        SagaWorkflowStepContract {
            step_name: "create_order",
            participant_id: "p1",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "b",
            participant_id: "p2",
            depends_on: DependencySpec::AnyOf(&[]),
        },
    ];
    assert!(matches!(
        base.clone()
            .with_owned_workflow_steps_unchecked(empty_dep_group)
            .validate(),
        Err(TerminalPolicyError::InvalidWorkflowGraph(_))
    ));

    let undeclared_dep = vec![SagaWorkflowStepContract {
        step_name: "create_order",
        participant_id: "p1",
        depends_on: DependencySpec::After("missing"),
    }];
    assert!(matches!(
        base.clone()
            .with_owned_workflow_steps_unchecked(undeclared_dep)
            .validate(),
        Err(TerminalPolicyError::InvalidWorkflowGraph(_))
    ));

    let missing_criteria = vec![SagaWorkflowStepContract {
        step_name: "other",
        participant_id: "p1",
        depends_on: DependencySpec::OnSagaStart,
    }];
    assert!(matches!(
        base.clone()
            .with_owned_workflow_steps_unchecked(missing_criteria)
            .validate(),
        Err(TerminalPolicyError::InvalidWorkflowGraph(_))
    ));

    let valid = vec![SagaWorkflowStepContract {
        step_name: "create_order",
        participant_id: "p1",
        depends_on: DependencySpec::OnSagaStart,
    }];
    let missing_auth = base
        .with_owned_workflow_steps_unchecked(valid)
        .with_failure_authority_unchecked(FailureAuthority::OnlySteps(HashSet::from([
            "ghost".into()
        ])));
    assert!(matches!(
        missing_auth.validate(),
        Err(TerminalPolicyError::InvalidWorkflowGraph(_))
    ));
}

#[test]
fn simp04b_unseen_compensation_accepted_after_completed_quarantines_while_replay_ignored() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let base = ctx_at("risk_check", 1240, 1_000, 1_000);
    assert!(
        resolver
            .ingest_at(&completed_effect(&base, "risk_check"), 1_001)
            .is_empty()
    );
    assert!(
        resolver
            .ingest_at(&completed_effect(&base, "positions_check"), 1_002)
            .is_empty()
    );
    // Reverse order rollback: positions_check first, then risk_check.
    let rb = resolver.ingest_at(&safe_rejection(&base, "create_order"), 1_003);
    assert!(singleton_request("positions_check")(&rb));

    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::CompensationAccepted {
                    context: base.next_step_unchecked("positions_check"),
                    participant_id: "positions".into(),
                    execution_id: StepExecutionId::new("comp-pos-1"),
                    deadline_at_millis: 2_000,
                    hard_deadline_at_millis: 3_000,
                },
                1_004,
            )
            .is_empty()
    );
    let after_pos = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationCompleted {
            context: base.next_step_unchecked("positions_check"),
        },
        1_005,
    );
    assert!(singleton_request("risk_check")(&after_pos));

    // Replay of already-seen comp execution_id after completion is ignored.
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::CompensationAccepted {
                    context: base.next_step_unchecked("positions_check"),
                    participant_id: "positions".into(),
                    execution_id: StepExecutionId::new("comp-pos-1"),
                    deadline_at_millis: 2_000,
                    hard_deadline_at_millis: 3_000,
                },
                1_006,
            )
            .is_empty()
    );

    // Unseen conflicting comp execution_id after completion must quarantine.
    let q = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationAccepted {
            context: base.next_step_unchecked("positions_check"),
            participant_id: "positions".into(),
            execution_id: StepExecutionId::new("comp-pos-2-split-brain"),
            deadline_at_millis: 2_000,
            hard_deadline_at_millis: 3_000,
        },
        1_007,
    );
    assert!(matches!(
        q.as_slice(),
        [SagaChoreographyEvent::SagaQuarantined { .. }]
    ));
}

#[test]
fn perf04_accepted_compensation_timeout_selects_earliest_expired_entry() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let base = ctx_at("risk_check", 1250, 1_000, 1_000);
    let _ = resolver.ingest_at(&completed_effect(&base, "risk_check"), 1_001);
    let _ = resolver.ingest_at(&completed_effect(&base, "positions_check"), 1_002);
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationRequested {
            context: base.next_step_unchecked("orchestrator"),
            failed_step: "create_order".into(),
            reason: "external rollback".into(),
            failure: crate::SagaFailureDetails {
                step_name: "create_order".into(),
                participant_id: "order-manager".into(),
                error_code: None,
                error_message: "boom".into(),
                at_millis: 1_003,
            },
            steps_to_compensate: vec!["risk_check".into(), "positions_check".into()],
        },
        1_003,
    );
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationAccepted {
            context: base.next_step_unchecked("risk_check"),
            participant_id: "risk".into(),
            execution_id: StepExecutionId::new("comp-risk"),
            deadline_at_millis: 1_200,
            hard_deadline_at_millis: 1_500,
        },
        1_004,
    );
    // Exercise deadline ordering with two acceptances in restored state.
    let state = resolver.states.get_mut(&base.saga_id()).unwrap();
    state.accepted_compensations.insert(
        "positions_check".into(),
        super::AcceptedCompensationResolverState {
            participant_id: "positions".into(),
            execution_id: StepExecutionId::new("comp-pos"),
            deadline_at_millis: 1_100,
            hard_deadline_at_millis: 1_400,
        },
    );
    resolver.sync_deadline_index(base.saga_id());

    // At 1_300 both idle deadlines have expired; positions_check (1_100) must win.
    let expired = resolver.poll_timeouts_at(1_300);
    assert!(matches!(
        expired.as_slice(),
        [SagaChoreographyEvent::SagaQuarantined { step, .. }] if step.as_ref() == "positions_check"
    ));
}

#[test]
fn wave2_pb08_compensation_requested_ignores_reserved_empty_and_serializes_queue() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let base = ctx_at("risk_check", 2001, 1_000, 1_000);
    let _ = resolver.ingest_at(&completed_effect(&base, "risk_check"), 1_001);
    let _ = resolver.ingest_at(&completed_effect(&base, "positions_check"), 1_002);

    let out = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationRequested {
            context: base.next_step_unchecked("order_flow"),
            failed_step: "create_order".into(),
            reason: "rollback".into(),
            failure: crate::SagaFailureDetails {
                step_name: "create_order".into(),
                participant_id: "order-manager".into(),
                error_code: None,
                error_message: "boom".into(),
                at_millis: 1_003,
            },
            steps_to_compensate: vec![
                "".into(),
                TERMINAL_RESOLVER_STEP.into(),
                "positions_check".into(),
                "risk_check".into(),
            ],
        },
        1_003,
    );
    assert!(out.is_empty(), "must not emit duplicate request: {out:?}");
    let state = &resolver.states[&SagaId::new(2001)];
    match &state.phase {
        super::ResolutionPhase::RollingBack { plan, .. } => {
            assert!(plan.is_requested("positions_check"));
            assert_eq!(
                plan.queue.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
                vec!["risk_check"]
            );
        }
        other => panic!("expected RollingBack, got {other:?}"),
    }

    let after_first = resolver.ingest_at(&undone(&base, "positions_check"), 1_004);
    assert!(matches!(
        after_first.as_slice(),
        [SagaChoreographyEvent::CompensationRequested {
            steps_to_compensate,
            ..
        }] if steps_to_compensate.as_slice() == [Box::<str>::from("risk_check")]
    ));
}

#[test]
fn wave2_pb12_step_accepted_newly_compensable_releases_held_failure_immediately() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let base = ctx_at("risk_check", 2002, 1_000, 1_000);
    // StepAccepted initially non-compensable (holds failure back because unsettled).
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: base.next_step_unchecked("positions_check"),
            participant_id: "positions".into(),
            execution_id: StepExecutionId::new("exec-1"),
            deadline_at_millis: 10_000,
            hard_deadline_at_millis: 20_000,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: false,
        },
        1_001,
    );
    // Authorized failure is held while positions_check is unsettled non-compensable.
    assert!(
        resolver
            .ingest_at(&safe_rejection(&base, "risk_check"), 1_002)
            .is_empty()
    );
    // Renewing the SAME deadline while flipping compensation_available=true must
    // immediately continue and release the held failure into rollback!
    let out = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: base.next_step_unchecked("positions_check"),
            participant_id: "positions".into(),
            execution_id: StepExecutionId::new("exec-1"),
            deadline_at_millis: 10_000,
            hard_deadline_at_millis: 20_000,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: true,
        },
        1_003,
    );
    assert!(
        matches!(
            out.as_slice(),
            [SagaChoreographyEvent::CompensationRequested {
                steps_to_compensate,
                ..
            }] if steps_to_compensate.as_slice() == [Box::<str>::from("positions_check")]
        ),
        "expected immediate rollback request, got {out:?}"
    );
}

#[test]
fn wave2_pb12_clamp_anchors_shifts_future_skewed_accepted_deadlines() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let base = ctx_at("risk_check", 2003, 1_000, 11_000);
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: base.clone(),
            participant_id: "risk".into(),
            execution_id: StepExecutionId::new("exec-skew"),
            deadline_at_millis: 16_000,
            hard_deadline_at_millis: 21_000,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: false,
        },
        11_000,
    );
    resolver.clamp_anchors_to_now(1_000);
    let state = &resolver.states[&SagaId::new(2003)];
    assert_eq!(state.overall_anchor_millis, 1_000);
    assert_eq!(state.last_progress_at_millis, 1_000);
    let accepted = &state.accepted_steps["risk_check"];
    assert_eq!(accepted.deadline_at_millis, 6_000);
    assert_eq!(accepted.hard_deadline_at_millis, 11_000);
    assert!(
        resolver
            .poll_timeouts_at(6_001)
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
        "clamped accepted deadline must fire after NTP rewind"
    );
}

#[test]
fn duplicate_primary_step_failed_requiring_compensation_after_failed_does_not_quarantine() {
    // Path 1: resolve_without_undo (no pending compensations).
    {
        let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
        let base = ctx_at("risk_check", 3101, 1_000, 1_000);
        let primary_fail = SagaChoreographyEvent::StepFailed {
            context: base.clone(),
            participant_id: "account-balance".into(),
            error_code: None,
            error: "boom".into(),
            requires_compensation: true,
        };
        let out = resolver.ingest_at(&primary_fail, 1_001);
        assert!(
            matches!(out.as_slice(), [SagaChoreographyEvent::SagaFailed { .. }]),
            "expected SagaFailed, got {out:?}"
        );
        // Exact duplicate redelivery must NOT escalate to quarantine.
        assert!(resolver.ingest_at(&primary_fail, 1_002).is_empty());
        // Late StepCompleted for the same step MUST still quarantine.
        let late_complete = completed_effect(&base, "risk_check");
        let escalated = resolver.ingest_at(&late_complete, 1_003);
        assert!(
            matches!(
                escalated.as_slice(),
                [SagaChoreographyEvent::SagaQuarantined { .. }]
            ),
            "late StepCompleted must still quarantine, got {escalated:?}"
        );
    }

    // Path 2: rollback completed after primary failure with requires_compensation=true.
    {
        let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
        let base = ctx_at("risk_check", 3102, 1_000, 1_000);
        assert!(
            resolver
                .ingest_at(&completed_effect(&base, "positions_check"), 1_001)
                .is_empty()
        );
        let primary_fail = SagaChoreographyEvent::StepFailed {
            context: base.next_step_unchecked("risk_check"),
            participant_id: "account-balance".into(),
            error_code: None,
            error: "boom".into(),
            requires_compensation: true,
        };
        let comp_req = resolver.ingest_at(&primary_fail, 1_002);
        assert!(matches!(
            comp_req.as_slice(),
            [SagaChoreographyEvent::CompensationRequested { .. }]
        ));
        let failed = resolver.ingest_at(
            &SagaChoreographyEvent::CompensationCompleted {
                context: base.next_step_unchecked("positions_check"),
            },
            1_003,
        );
        assert!(matches!(
            failed.as_slice(),
            [SagaChoreographyEvent::SagaFailed { .. }]
        ));
        assert!(resolver.ingest_at(&primary_fail, 1_004).is_empty());
    }

    // Path 3: contradictory upgrade from requires_compensation=false to true MUST quarantine.
    {
        let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
        let base = ctx_at("risk_check", 3103, 1_000, 1_000);
        let out = resolver.ingest_at(
            &SagaChoreographyEvent::StepFailed {
                context: base.clone(),
                participant_id: "account-balance".into(),
                error_code: None,
                error: "boom".into(),
                requires_compensation: false,
            },
            1_001,
        );
        assert!(matches!(
            out.as_slice(),
            [SagaChoreographyEvent::SagaFailed { .. }]
        ));
        let escalated = resolver.ingest_at(
            &SagaChoreographyEvent::StepFailed {
                context: base.clone(),
                participant_id: "account-balance".into(),
                error_code: None,
                error: "boom".into(),
                requires_compensation: true,
            },
            1_002,
        );
        assert!(
            matches!(
                escalated.as_slice(),
                [SagaChoreographyEvent::SagaQuarantined { .. }]
            ),
            "upgrade from requires_compensation=false to true must quarantine, got {escalated:?}"
        );
    }
}

#[test]
fn restore_for_recovery_preserves_timeout_reason_on_replayed_compensation_requested() {
    let policy = open_position_policy(Duration::from_secs(5));
    let base = ctx_at("risk_check", 3104, 1_000, 1_000);
    let timeout_reason = "saga stalled timeout";
    let events = vec![
        SagaChoreographyEvent::SagaStarted {
            context: base.clone(),
            payload: Vec::new(),
        },
        completed_effect(&base, "positions_check"),
        SagaChoreographyEvent::CompensationRequested {
            context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            failed_step: TERMINAL_RESOLVER_STEP.into(),
            reason: timeout_reason.into(),
            failure: crate::SagaFailureDetails::new(
                TERMINAL_RESOLVER_STEP,
                TERMINAL_RESOLVER_STEP,
                Some("stalled_timeout".into()),
                timeout_reason,
                6_500,
            ),
            steps_to_compensate: vec!["positions_check".into()],
        },
    ];
    let mut resolver = TerminalResolver::new(policy);
    let _ = resolver.restore_for_recovery(&events);
    let out = resolver.ingest_at(
        &SagaChoreographyEvent::CompensationCompleted {
            context: base.next_step_unchecked("positions_check"),
        },
        6_600,
    );
    match out.as_slice() {
        [
            SagaChoreographyEvent::SagaFailed {
                reason, failure, ..
            },
        ] => {
            assert_eq!(reason.as_ref(), timeout_reason);
            assert!(
                failure.is_none(),
                "timeout-initiated rollback should resolve with failure=None, got {failure:?}"
            );
        }
        other => panic!("expected timeout SagaFailed, got {other:?}"),
    }
}

#[test]
fn step_completed_with_uncompensated_failed_step_waits_for_unsettled_sibling() {
    static STEPS: &[SagaWorkflowStepContract] = &[
        SagaWorkflowStepContract {
            step_name: "a",
            participant_id: "pa",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "b",
            participant_id: "pb",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "c",
            participant_id: "pc",
            depends_on: DependencySpec::OnSagaStart,
        },
    ];
    let policy = TerminalPolicy {
        saga_type: "order_lifecycle".into(),
        policy_id: "any_of_hold/default".into(),
        failure_authority: FailureAuthority::OnlySteps(HashSet::from(["c".into()])),
        success_criteria: SuccessCriteria::AnyOf(HashSet::from(["b".into()])),
        overall_timeout: Duration::from_secs(30),
        stalled_timeout: Duration::from_secs(30),
        workflow_steps: std::borrow::Cow::Borrowed(STEPS),
    };
    let mut resolver = TerminalResolver::new(policy);
    let base = ctx_at("a", 3105, 1_000, 1_000);
    // Sibling `c` is started and unsettled.
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepStarted {
                    context: base.next_step_unchecked("c"),
                },
                1_001,
            )
            .is_empty()
    );
    // Non-authoritative step `a` fails with requires_compensation=true (not authorized, so held in pending_failed_compensation).
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::StepFailed {
                    context: base.next_step_unchecked("a"),
                    participant_id: "pa".into(),
                    error_code: None,
                    error: "a failed with effect".into(),
                    requires_compensation: true,
                },
                1_002,
            )
            .is_empty()
    );
    // Completing `b` satisfies success_criteria while `c` is still unsettled:
    // rollback MUST wait for `c` to settle rather than starting immediately!
    let out = resolver.ingest_at(&completed_effect(&base, "b"), 1_003);
    assert!(
        out.is_empty(),
        "rollback must wait for unsettled sibling `c`, got {out:?}"
    );
    // Once `c` completes, rollback starts and compensates `c`, `b`, `a`.
    let out = resolver.ingest_at(&completed_effect(&base, "c"), 1_004);
    assert!(
        matches!(
            out.as_slice(),
            [SagaChoreographyEvent::CompensationRequested { failed_step, .. }]
                if failed_step.as_ref() == "a"
        ),
        "expected rollback for primary failed step `a` after `c` settled, got {out:?}"
    );
}

#[test]
fn non_resolver_ordinary_terminal_for_newer_run_does_not_evict_existing_terminal() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let run1 = ctx_at("risk_check", 3106, 1_000, 1_000);
    let out = resolver.ingest_at(&safe_rejection(&run1, "risk_check"), 1_001);
    assert!(matches!(
        out.as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));

    // A non-resolver-authored SagaCompleted for a newer run must be rejected
    // without evicting run1's terminal state.
    let run2 = ctx_at("not_resolver", 3106, 2_000, 2_000);
    assert!(
        resolver
            .ingest_at(
                &SagaChoreographyEvent::SagaCompleted { context: run2 },
                2_001
            )
            .is_empty()
    );
    let state = resolver
        .states
        .get(&SagaId::new(3106))
        .expect("run1 terminal state must not be evicted");
    assert_eq!(state.run_started_at_millis, 1_000);
    assert_eq!(state.terminal_kind(), Some(ParticipantTerminalKind::Failed));
}

#[test]
fn restore_for_recovery_clears_stale_pre_terminal_unpublished_outputs_on_terminal_replay() {
    static TWO_STEPS: &[SagaWorkflowStepContract] = &[
        SagaWorkflowStepContract {
            step_name: "a",
            participant_id: "pa",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "b",
            participant_id: "pb",
            depends_on: DependencySpec::After("a"),
        },
    ];
    let make_policy = || TerminalPolicy {
        saga_type: "order_lifecycle".into(),
        policy_id: "two_step/default".into(),
        failure_authority: FailureAuthority::AnyParticipant,
        success_criteria: SuccessCriteria::AllOf(HashSet::from(["b".into()])),
        overall_timeout: Duration::from_secs(60),
        stalled_timeout: Duration::from_secs(60),
        workflow_steps: std::borrow::Cow::Borrowed(TWO_STEPS),
    };
    let base = ctx_at("a", 3107, 1_000, 1_000);
    // Case 1: unpersisted CompensationRequested followed by persisted SagaQuarantined.
    {
        let events = vec![
            SagaChoreographyEvent::SagaStarted {
                context: base.clone(),
                payload: Vec::new(),
            },
            completed_effect(&base, "a"),
            SagaChoreographyEvent::StepFailed {
                context: base.next_step_unchecked("b"),
                participant_id: "pb".into(),
                error_code: None,
                error: "boom".into(),
                requires_compensation: false,
            },
            // Terminal quarantine supersedes the unpublished CompensationRequested.
            SagaChoreographyEvent::SagaQuarantined {
                context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                reason: "manual quarantine".into(),
                step: "b".into(),
                participant_id: "pb".into(),
            },
        ];
        let mut resolver = TerminalResolver::new(make_policy());
        let unpublished = resolver.restore_for_recovery(&events);
        assert!(
            unpublished.is_empty(),
            "stale pre-terminal unpublished outputs must be cleared on SagaQuarantined, got {unpublished:?}"
        );
    }

    // Case 2: unpersisted CompensationRequested followed by authoritative SagaFailed.
    {
        let events = vec![
            SagaChoreographyEvent::SagaStarted {
                context: base.clone(),
                payload: Vec::new(),
            },
            completed_effect(&base, "a"),
            SagaChoreographyEvent::StepFailed {
                context: base.next_step_unchecked("b"),
                participant_id: "pb".into(),
                error_code: None,
                error: "boom".into(),
                requires_compensation: false,
            },
            SagaChoreographyEvent::SagaFailed {
                context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                reason: "reconciled failure".into(),
                failure: None,
            },
        ];
        let mut resolver = TerminalResolver::new(make_policy());
        let unpublished = resolver.restore_for_recovery(&events);
        assert!(
            unpublished.is_empty(),
            "stale pre-terminal unpublished outputs must be cleared on SagaFailed, got {unpublished:?}"
        );
    }

    // Case 3: ordinary SagaCompleted MUST NOT erase an earlier unpublished SagaQuarantined.
    {
        let base_q = ctx_at("a", 3108, 1_000, 1_000);
        let events = vec![
            SagaChoreographyEvent::SagaStarted {
                context: base_q.clone(),
                payload: Vec::new(),
            },
            completed_effect(&base_q, "a"),
            SagaChoreographyEvent::StepFailed {
                context: base_q.next_step_unchecked("b"),
                participant_id: "pb".into(),
                error_code: None,
                error: "boom".into(),
                requires_compensation: false,
            },
            SagaChoreographyEvent::CompensationFailed {
                context: base_q.next_step_unchecked("a"),
                participant_id: "pa".into(),
                is_ambiguous: false,
                error: "undo failed".into(),
            },
            SagaChoreographyEvent::SagaCompleted {
                context: base_q.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            },
        ];
        let mut resolver = TerminalResolver::new(make_policy());
        let unpublished = resolver.restore_for_recovery(&events);
        assert!(
            unpublished
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
            "ordinary terminal must not clear unpublished SagaQuarantined, got {unpublished:?}"
        );
    }
}

#[test]
fn round2_restore_for_recovery_drains_stale_preterminal_and_skips_matching_echo() {
    let policy = TerminalPolicy::try_new(
        "order_lifecycle".into(),
        "order/round2-restore".into(),
        FailureAuthority::AnyParticipant,
        SuccessCriteria::AllOf(HashSet::from(["b".into()])),
        Duration::from_secs(30),
        Duration::from_secs(30),
        &[],
    )
    .unwrap();

    // Case 1: non-terminal event resolves run into terminal -> drains stale unpublished CompensationRequested.
    let base = ctx_at("a", 9801, 1_000, 1_000);
    let events = vec![
        SagaChoreographyEvent::SagaStarted {
            context: base.clone(),
            payload: Vec::new(),
        },
        completed_effect(&base, "a"),
        SagaChoreographyEvent::StepFailed {
            context: base.next_step_unchecked("b"),
            participant_id: "pb".into(),
            error_code: None,
            error: "boom".into(),
            requires_compensation: false,
        },
        // CompensationFailed resolves the run to SagaQuarantined without a prior SagaQuarantined row.
        SagaChoreographyEvent::CompensationFailed {
            context: base.next_step_unchecked("a"),
            participant_id: "pa".into(),
            is_ambiguous: false,
            error: "undo failed".into(),
        },
    ];
    let mut resolver = TerminalResolver::new(policy.clone());
    let unpublished = resolver.restore_for_recovery(&events);
    assert!(
        !unpublished
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::CompensationRequested { .. })),
        "stale pre-terminal CompensationRequested must be drained when replayed event resolves run, got {unpublished:?}"
    );
    assert!(
        unpublished
            .iter()
            .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
        "resolved SagaQuarantined must still be emitted, got {unpublished:?}"
    );

    // Case 2: replayed SagaQuarantined on a newer run after a cleanly completed older run
    // echoes a matching SagaQuarantined from ingest_event_internal — must NOT appear in unpublished.
    let base_q1 = ctx_at("a", 9802, 2_000, 2_000);
    let base_q2 = ctx_at("a", 9802, 2_500, 2_500);
    let q_event = SagaChoreographyEvent::SagaQuarantined {
        context: base_q2.next_step_unchecked(TERMINAL_RESOLVER_STEP),
        reason: "external quarantine".into(),
        step: "a".into(),
        participant_id: "pa".into(),
    };
    let mut resolver_q = TerminalResolver::new(policy);
    let unpublished_q = resolver_q.restore_for_recovery(&[
        SagaChoreographyEvent::SagaStarted {
            context: base_q1.clone(),
            payload: Vec::new(),
        },
        SagaChoreographyEvent::StepCompleted {
            context: base_q1.next_step_unchecked("b"),
            compensation_available: false,
            has_declared_effect: false,
            output: Vec::new(),
            saga_input: Vec::new(),
        },
        SagaChoreographyEvent::SagaCompleted {
            context: base_q1.next_step_unchecked(TERMINAL_RESOLVER_STEP),
        },
        q_event,
    ]);
    assert!(
        unpublished_q.is_empty(),
        "replayed SagaQuarantined must not echo itself into unpublished, got {unpublished_q:?}"
    );
}

#[test]
fn round2_accepted_step_timeout_updates_last_context_and_progress() {
    let policy = TerminalPolicy::try_new(
        "order_lifecycle".into(),
        "order/round2-timeout-progress".into(),
        FailureAuthority::OnlySteps(HashSet::from(["create_order".into()])),
        SuccessCriteria::AllOf(HashSet::from(["create_order".into()])),
        Duration::from_secs(60),
        Duration::from_millis(500),
        &[],
    )
    .unwrap();
    let mut resolver = TerminalResolver::new(policy);
    let start = ctx_at("risk_check", 9803, 1_000, 1_000);
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::SagaStarted {
            context: start.clone(),
            payload: Vec::new(),
        },
        1_000,
    );
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepAccepted {
            context: start.next_step_unchecked("risk_check"),
            participant_id: "risk-svc".into(),
            execution_id: StepExecutionId::new("exec-1"),
            deadline_at_millis: 1_200,
            hard_deadline_at_millis: 1_400,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: false,
            },
            compensation_available: false,
        },
        1_000,
    );
    let _ = resolver.ingest_at(
        &SagaChoreographyEvent::StepStarted {
            context: start.next_step_unchecked("create_order"),
        },
        1_000,
    );

    // At t=1_250, risk_check times out with a non-authoritative non-terminal StepFailed.
    // This must update last_progress_at_millis to 1_250 and last_context.step_name to "risk_check".
    let emitted = resolver.poll_timeouts_at(1_250);
    assert!(
        emitted.iter().any(|e| matches!(
            e,
            SagaChoreographyEvent::StepFailed { context, .. } if context.step_name.as_ref() == "risk_check"
        )),
        "expected non-authoritative StepFailed for timed-out risk_check, got {emitted:?}"
    );
    let state = resolver
        .states
        .get(&start.saga_id)
        .expect("run still active");
    assert_eq!(state.last_progress_at_millis, 1_250);
    assert_eq!(state.last_context.step_name.as_ref(), "risk_check");
}

#[test]
fn round3_ingest_delivered_without_timeouts_defers_overall_and_accepted_deadlines() {
    static TWO_STEPS: &[SagaWorkflowStepContract] = &[
        SagaWorkflowStepContract {
            step_name: "step_a",
            participant_id: "pa",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "step_b",
            participant_id: "pb",
            depends_on: DependencySpec::OnSagaStart,
        },
    ];
    let policy = TerminalPolicy::try_new(
        "order_lifecycle".into(),
        "order/round3-pre-activation".into(),
        FailureAuthority::AnyParticipant,
        SuccessCriteria::AllOf(HashSet::from(["step_a".into(), "step_b".into()])),
        Duration::from_millis(50),
        Duration::from_millis(50),
        TWO_STEPS,
    )
    .unwrap();
    let delivered: HashSet<Box<str>> = ["step_a", "step_b"].into_iter().map(Box::from).collect();

    for comp_avail in [false, true] {
        // Case 1: Both participants recover pre-activation after overall_timeout and accepted deadlines elapsed.
        let mut resolver = TerminalResolver::new(policy.clone());
        let base = ctx_at("step_a", 9901 + u64::from(comp_avail), 1_000, 1_000);
        let _ = resolver.restore_for_recovery(&[
            SagaChoreographyEvent::SagaStarted {
                context: base.clone(),
                payload: Vec::new(),
            },
            SagaChoreographyEvent::StepAccepted {
                context: base.next_step_unchecked("step_a"),
                participant_id: "pa".into(),
                execution_id: StepExecutionId::new("exec-a"),
                deadline_at_millis: 1_010,
                hard_deadline_at_millis: 1_020,
                timeouts_enabled: true,
                timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                compensation_available: comp_avail,
            },
            SagaChoreographyEvent::StepAccepted {
                context: base.next_step_unchecked("step_b"),
                participant_id: "pb".into(),
                execution_id: StepExecutionId::new("exec-b"),
                deadline_at_millis: 1_010,
                hard_deadline_at_millis: 1_020,
                timeouts_enabled: true,
                timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                compensation_available: comp_avail,
            },
        ]);

        let out_a = resolver.ingest_delivered_with_timeouts(
            &SagaChoreographyEvent::StepCompleted {
                context: base.next_step_unchecked("step_a"),
                compensation_available: comp_avail,
                has_declared_effect: comp_avail,
                output: Vec::new(),
                saga_input: Vec::new(),
            },
            &delivered,
            false,
        );
        assert!(
            out_a.is_empty(),
            "comp_avail={comp_avail}: pre-activation step_a recovery must not prematurely time out, got {out_a:?}"
        );

        let out_b = resolver.ingest_delivered_with_timeouts(
            &SagaChoreographyEvent::StepCompleted {
                context: base.next_step_unchecked("step_b"),
                compensation_available: comp_avail,
                has_declared_effect: comp_avail,
                output: Vec::new(),
                saga_input: Vec::new(),
            },
            &delivered,
            false,
        );
        assert!(
            matches!(
                out_b.as_slice(),
                [SagaChoreographyEvent::SagaCompleted { .. }]
            ),
            "comp_avail={comp_avail}: pre-activation step_b recovery must complete saga, got {out_b:?}"
        );
        assert!(resolver.poll_timeouts().is_empty());

        // Case 2: Only step_a recovers pre-activation -> deadline remains armed and fires on poll_timeouts().
        let mut resolver2 = TerminalResolver::new(policy.clone());
        let base2 = ctx_at("step_a", 9911 + u64::from(comp_avail), 1_000, 1_000);
        let _ = resolver2.restore_for_recovery(&[
            SagaChoreographyEvent::SagaStarted {
                context: base2.clone(),
                payload: Vec::new(),
            },
            SagaChoreographyEvent::StepAccepted {
                context: base2.next_step_unchecked("step_a"),
                participant_id: "pa".into(),
                execution_id: StepExecutionId::new("exec-a"),
                deadline_at_millis: 1_010,
                hard_deadline_at_millis: 1_020,
                timeouts_enabled: true,
                timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                compensation_available: comp_avail,
            },
            SagaChoreographyEvent::StepAccepted {
                context: base2.next_step_unchecked("step_b"),
                participant_id: "pb".into(),
                execution_id: StepExecutionId::new("exec-b"),
                deadline_at_millis: 1_010,
                hard_deadline_at_millis: 1_020,
                timeouts_enabled: true,
                timeout_outcome: AcceptedStepTimeoutOutcome::QuarantineSaga,
                compensation_available: comp_avail,
            },
        ]);
        let out_only_a = resolver2.ingest_delivered_with_timeouts(
            &SagaChoreographyEvent::StepCompleted {
                context: base2.next_step_unchecked("step_a"),
                compensation_available: comp_avail,
                has_declared_effect: comp_avail,
                output: Vec::new(),
                saga_input: Vec::new(),
            },
            &delivered,
            false,
        );
        assert!(out_only_a.is_empty());
        let timed_out = resolver2.poll_timeouts();
        assert!(
            matches!(
                timed_out.as_slice(),
                [SagaChoreographyEvent::SagaQuarantined { .. }]
            ),
            "comp_avail={comp_avail}: poll_timeouts must still fire when only step_a recovered, got {timed_out:?}"
        );
    }
}

#[test]
fn recovery_releases_next_legacy_rollback_owner_only_after_head_proof() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let base = ctx_at("risk_check", 9921, 1_000, 1_000);
    let stored_request = SagaChoreographyEvent::CompensationRequested {
        context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
        failed_step: "create_order".into(),
        reason: "order failed".into(),
        failure: crate::SagaFailureDetails::new(
            "create_order",
            "order-manager",
            None,
            "order failed",
            1_003,
        ),
        steps_to_compensate: vec!["positions_check".into(), "risk_check".into()],
    };
    let _ = resolver.restore_for_recovery(&[
        SagaChoreographyEvent::SagaStarted {
            context: base.clone(),
            payload: Vec::new(),
        },
        completed_effect(&base, "risk_check"),
        completed_effect(&base, "positions_check"),
        stored_request.clone(),
    ]);
    let (new, durable) = resolver.recovery_compensation_requests();
    assert!(new.is_empty());
    assert_eq!(durable, vec![stored_request]);

    let _ = resolver.ingest_delivered_with_timeouts(
        &SagaChoreographyEvent::CompensationStarted {
            context: base.next_step_unchecked("positions_check"),
        },
        &HashSet::new(),
        false,
    );
    assert_eq!(
        resolver.recovery_compensation_requests(),
        (Vec::new(), Vec::new())
    );

    let _ = resolver.ingest_delivered_with_timeouts(
        &undone(&base, "positions_check"),
        &HashSet::new(),
        false,
    );
    let (new, durable) = resolver.recovery_compensation_requests();
    assert!(durable.is_empty());
    assert!(matches!(
        new.as_slice(),
        [SagaChoreographyEvent::CompensationRequested { steps_to_compensate, .. }]
            if steps_to_compensate.as_slice() == [Box::<str>::from("risk_check")]
    ));
}

#[test]
fn round3_restore_for_recovery_drains_stale_comp_requests_on_completion() {
    let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let base = ctx_at("risk_check", 9920, 1_000, 1_000);
    // Multi-step rollback: risk_check then positions_check completed, create_order failed.
    // Resolver emits CompensationRequested(["positions_check"]).
    // Then CompensationCompleted("positions_check") arrives -> emits CompensationRequested(["risk_check"]).
    // Stale CompensationRequested(["positions_check"]) must be drained!
    let unpublished = resolver.restore_for_recovery(&[
        SagaChoreographyEvent::SagaStarted {
            context: base.clone(),
            payload: Vec::new(),
        },
        completed_effect(&base, "risk_check"),
        completed_effect(&base, "positions_check"),
        safe_rejection(&base, "universe_filter_hold"),
        safe_rejection(&base, "create_order"),
        SagaChoreographyEvent::CompensationCompleted {
            context: base.next_step_unchecked("positions_check"),
        },
    ]);
    assert!(
        !unpublished.iter().any(|e| matches!(
            e,
            SagaChoreographyEvent::CompensationRequested { steps_to_compensate, .. }
                if steps_to_compensate.iter().any(|s| s.as_ref() == "positions_check")
        )),
        "stale CompensationRequested([positions_check]) must be drained after CompensationCompleted, got {unpublished:?}"
    );
    assert!(
        unpublished.iter().any(|e| matches!(
            e,
            SagaChoreographyEvent::CompensationRequested { steps_to_compensate, .. }
                if steps_to_compensate.as_slice() == [Box::<str>::from("risk_check")]
        )),
        "remaining CompensationRequested([risk_check]) must survive, got {unpublished:?}"
    );

    // Completing both steps must leave only SagaFailed (no stale CompensationRequested).
    let mut resolver2 = TerminalResolver::new(open_position_policy(Duration::from_secs(60)));
    let unpublished2 = resolver2.restore_for_recovery(&[
        SagaChoreographyEvent::SagaStarted {
            context: base.clone(),
            payload: Vec::new(),
        },
        completed_effect(&base, "risk_check"),
        completed_effect(&base, "positions_check"),
        safe_rejection(&base, "universe_filter_hold"),
        safe_rejection(&base, "create_order"),
        SagaChoreographyEvent::CompensationCompleted {
            context: base.next_step_unchecked("positions_check"),
        },
        SagaChoreographyEvent::CompensationCompleted {
            context: base.next_step_unchecked("risk_check"),
        },
    ]);
    assert!(
        matches!(
            unpublished2.as_slice(),
            [SagaChoreographyEvent::SagaFailed { .. }]
        ),
        "expected only SagaFailed after both compensations completed, got {unpublished2:?}"
    );
}

#[test]
fn round6_stray_compensation_completed_does_not_evict_or_allocate_state() {
    let policy = TerminalPolicy::new_unchecked(
        "order_lifecycle".into(),
        "r6-stray-comp".into(),
        FailureAuthority::AnyParticipant,
        SuccessCriteria::AllOf(HashSet::from(["a".into()])),
        Duration::from_secs(30),
        Duration::from_secs(30),
        &[],
    );
    // Unseen saga_id: stray CompensationCompleted must not allocate a phantom Active state.
    let mut resolver = TerminalResolver::new(policy.clone());
    let stray = ctx_at("a", 42, 200, 200);
    let out = resolver.ingest(&SagaChoreographyEvent::CompensationCompleted { context: stray });
    assert!(out.is_empty());
    assert!(
        !resolver.states.contains_key(&SagaId::new(42)),
        "stray CompensationCompleted for unseen saga_id must not allocate state"
    );

    // After completed (42, 100): stray CompensationCompleted(42, 200) must not evict (42, 100).
    let mut resolver2 = TerminalResolver::new(policy);
    let r100 = ctx_at("a", 42, 100, 100);
    let _ = resolver2.ingest(&SagaChoreographyEvent::SagaStarted {
        context: r100.clone(),
        payload: Vec::new(),
    });
    let completed = resolver2.ingest(&completed_effect(&r100, "a"));
    assert!(matches!(
        completed.as_slice(),
        [SagaChoreographyEvent::SagaCompleted { .. }]
    ));
    let out = resolver2.ingest(&SagaChoreographyEvent::CompensationCompleted {
        context: ctx_at("a", 42, 200, 200),
    });
    assert!(out.is_empty());
    let state = resolver2
        .states
        .get(&SagaId::new(42))
        .expect("(42, 100) must not be evicted by stray CompensationCompleted(42, 200)");
    assert_eq!(state.run_started_at_millis, 100);
    assert_eq!(
        state.terminal_kind(),
        Some(ParticipantTerminalKind::Completed)
    );
}

#[test]
fn round6_duplicate_non_compensating_failure_preserves_accepted_rollback_obligation() {
    // RollingBack variant:
    // StepAccepted("a", comp=true) -> StepCompleted("b", comp=true) ->
    // StepFailed("a", true) -> StepFailed("a", false) ->
    // CompensationCompleted("b") must emit CompensationRequested(["a"]),
    // then CompensationCompleted("a") -> SagaFailed.
    {
        let policy = TerminalPolicy::new_unchecked(
            "order_lifecycle".into(),
            "r6-dup-fail-rb".into(),
            FailureAuthority::AnyParticipant,
            SuccessCriteria::AllOf(HashSet::from(["a".into(), "b".into()])),
            Duration::from_secs(30),
            Duration::from_secs(30),
            &[],
        );
        let mut resolver = TerminalResolver::new(policy);
        let base = ctx_at("a", 6101, 1_000, 1_000);
        assert!(
            resolver
                .ingest(&SagaChoreographyEvent::SagaStarted {
                    context: base.clone(),
                    payload: Vec::new(),
                })
                .is_empty()
        );
        assert!(resolver.ingest(&accepted_potential(&base, "a")).is_empty());
        assert!(resolver.ingest(&completed_effect(&base, "b")).is_empty());
        let fail_true = resolver.ingest(&compensating_failure(&base, "a"));
        assert!(
            singleton_request("b")(&fail_true),
            "expected CompensationRequested([b]), got {fail_true:?}"
        );
        let fail_false = resolver.ingest(&safe_rejection(&base, "a"));
        assert!(
            fail_false.is_empty(),
            "duplicate StepFailed(a, false) must not terminate or re-plan, got {fail_false:?}"
        );
        let after_b = resolver.ingest(&SagaChoreographyEvent::CompensationCompleted {
            context: base.next_step_unchecked("b"),
        });
        assert!(
            singleton_request("a")(&after_b),
            "CompensationCompleted(b) must emit CompensationRequested([a]), got {after_b:?}"
        );
        let after_a = resolver.ingest(&SagaChoreographyEvent::CompensationCompleted {
            context: base.next_step_unchecked("a"),
        });
        assert!(
            matches!(
                after_a.as_slice(),
                [SagaChoreographyEvent::SagaFailed { .. }]
            ),
            "CompensationCompleted(a) must emit SagaFailed, got {after_a:?}"
        );
    }

    // Forward variant:
    // StepAccepted("a", comp=true) -> StepStarted("b") ->
    // StepFailed("a", true) -> StepFailed("a", false) ->
    // StepCompleted("b", false, false) must emit CompensationRequested(["a"]), not SagaFailed.
    {
        let policy = TerminalPolicy::new_unchecked(
            "order_lifecycle".into(),
            "r6-dup-fail-fwd".into(),
            FailureAuthority::OnlySteps(HashSet::from(["b".into()])),
            SuccessCriteria::AllOf(HashSet::from(["b".into()])),
            Duration::from_secs(30),
            Duration::from_secs(30),
            &[],
        );
        let mut resolver = TerminalResolver::new(policy);
        let base = ctx_at("a", 6102, 1_000, 1_000);
        assert!(
            resolver
                .ingest(&SagaChoreographyEvent::SagaStarted {
                    context: base.clone(),
                    payload: Vec::new(),
                })
                .is_empty()
        );
        assert!(resolver.ingest(&accepted_potential(&base, "a")).is_empty());
        assert!(
            resolver
                .ingest(&SagaChoreographyEvent::StepStarted {
                    context: base.next_step_unchecked("b"),
                })
                .is_empty()
        );
        assert!(
            resolver
                .ingest(&compensating_failure(&base, "a"))
                .is_empty()
        );
        assert!(resolver.ingest(&safe_rejection(&base, "a")).is_empty());
        let after_b = resolver.ingest(&SagaChoreographyEvent::StepCompleted {
            context: base.next_step_unchecked("b"),
            output: Vec::new(),
            saga_input: Vec::new(),
            compensation_available: false,
            has_declared_effect: false,
        });
        assert!(
            singleton_request("a")(&after_b),
            "StepCompleted(b, false, false) must emit CompensationRequested([a]), not {after_b:?}"
        );
    }
}

#[test]
fn round7_stray_compensation_started_and_accepted_do_not_allocate_or_evict() {
    let policy = TerminalPolicy::new_unchecked(
        "order_lifecycle".into(),
        "r7-stray-comp".into(),
        FailureAuthority::AnyParticipant,
        SuccessCriteria::AllOf(HashSet::from(["a".into()])),
        Duration::from_secs(30),
        Duration::from_secs(30),
        &[],
    );

    let make_stray = |is_accepted: bool, started_at: u64| {
        let context = ctx_at("a", 42, started_at, started_at);
        if is_accepted {
            SagaChoreographyEvent::CompensationAccepted {
                context,
                participant_id: "pa".into(),
                execution_id: StepExecutionId::new("stray-comp-exec"),
                deadline_at_millis: started_at + 10_000,
                hard_deadline_at_millis: started_at + 20_000,
            }
        } else {
            SagaChoreographyEvent::CompensationStarted { context }
        }
    };

    for is_accepted in [false, true] {
        // 1. Unseen saga_id: must not allocate a phantom Active state.
        let mut resolver = TerminalResolver::new(policy.clone());
        let out = resolver.ingest(&make_stray(is_accepted, 200));
        assert!(out.is_empty());
        assert!(
            !resolver.states.contains_key(&SagaId::new(42)),
            "is_accepted={is_accepted}: stray compensation event for unseen saga_id must not allocate state"
        );

        // 2. After completed (42, 100): stray (42, 200) must not evict (42, 100).
        let mut resolver_completed = TerminalResolver::new(policy.clone());
        let r100 = ctx_at("a", 42, 100, 100);
        let _ = resolver_completed.ingest(&SagaChoreographyEvent::SagaStarted {
            context: r100.clone(),
            payload: Vec::new(),
        });
        let completed = resolver_completed.ingest(&completed_effect(&r100, "a"));
        assert!(matches!(
            completed.as_slice(),
            [SagaChoreographyEvent::SagaCompleted { .. }]
        ));
        let out = resolver_completed.ingest(&make_stray(is_accepted, 200));
        assert!(out.is_empty());
        let state = resolver_completed
            .states
            .get(&SagaId::new(42))
            .unwrap_or_else(|| {
                panic!("is_accepted={is_accepted}: completed (42, 100) must not be evicted")
            });
        assert_eq!(state.run_started_at_millis, 100);
        assert_eq!(
            state.terminal_kind(),
            Some(ParticipantTerminalKind::Completed)
        );

        // 3. After failed (42, 100): stray (42, 200) must not evict (42, 100).
        let mut resolver_failed = TerminalResolver::new(policy.clone());
        let r100 = ctx_at("a", 42, 100, 100);
        let _ = resolver_failed.ingest(&SagaChoreographyEvent::SagaStarted {
            context: r100.clone(),
            payload: Vec::new(),
        });
        let failed = resolver_failed.ingest(&safe_rejection(&r100, "a"));
        assert!(matches!(
            failed.as_slice(),
            [SagaChoreographyEvent::SagaFailed { .. }]
        ));
        let out = resolver_failed.ingest(&make_stray(is_accepted, 200));
        assert!(out.is_empty());
        let state = resolver_failed
            .states
            .get(&SagaId::new(42))
            .unwrap_or_else(|| {
                panic!("is_accepted={is_accepted}: failed (42, 100) must not be evicted")
            });
        assert_eq!(state.run_started_at_millis, 100);
        assert_eq!(state.terminal_kind(), Some(ParticipantTerminalKind::Failed));
    }
}

#[test]
fn round8_stray_compensation_failed_does_not_allocate_or_evict() {
    let policy = TerminalPolicy::new_unchecked(
        "order_lifecycle".into(),
        "r8-stray-comp-failed".into(),
        FailureAuthority::AnyParticipant,
        SuccessCriteria::AllOf(HashSet::from(["a".into()])),
        Duration::from_secs(30),
        Duration::from_secs(30),
        &[],
    );

    let comp_failed = |started_at: u64, error: &str| SagaChoreographyEvent::CompensationFailed {
        context: ctx_at("a", 42, started_at, started_at),
        participant_id: "pa".into(),
        error: error.into(),
        is_ambiguous: false,
    };

    // 1. Unseen saga_id: must not allocate state or emit SagaQuarantined.
    let mut resolver = TerminalResolver::new(policy.clone());
    let out = resolver.ingest(&comp_failed(200, "stray boom"));
    assert!(
        out.is_empty(),
        "stray CompensationFailed for unseen saga_id must be ignored, got {out:?}"
    );
    assert!(
        !resolver.states.contains_key(&SagaId::new(42)),
        "stray CompensationFailed for unseen saga_id must not allocate state"
    );

    // 2. After completed (42, 100): stray (42, 200) must not evict (42, 100) or quarantine.
    let mut resolver_completed = TerminalResolver::new(policy.clone());
    let r100 = ctx_at("a", 42, 100, 100);
    let _ = resolver_completed.ingest(&SagaChoreographyEvent::SagaStarted {
        context: r100.clone(),
        payload: Vec::new(),
    });
    let completed = resolver_completed.ingest(&completed_effect(&r100, "a"));
    assert!(matches!(
        completed.as_slice(),
        [SagaChoreographyEvent::SagaCompleted { .. }]
    ));
    let out = resolver_completed.ingest(&comp_failed(200, "stray boom"));
    assert!(
        out.is_empty(),
        "stray CompensationFailed for unadmitted run after Completed must be ignored, got {out:?}"
    );
    let state = resolver_completed
        .states
        .get(&SagaId::new(42))
        .expect("completed (42, 100) must not be evicted");
    assert_eq!(state.run_started_at_millis, 100);
    assert_eq!(
        state.terminal_kind(),
        Some(ParticipantTerminalKind::Completed)
    );

    // 3. After failed (42, 100): stray (42, 200) must not evict (42, 100) or quarantine.
    let mut resolver_failed = TerminalResolver::new(policy.clone());
    let r100 = ctx_at("a", 42, 100, 100);
    let _ = resolver_failed.ingest(&SagaChoreographyEvent::SagaStarted {
        context: r100.clone(),
        payload: Vec::new(),
    });
    let failed = resolver_failed.ingest(&safe_rejection(&r100, "a"));
    assert!(matches!(
        failed.as_slice(),
        [SagaChoreographyEvent::SagaFailed { .. }]
    ));
    let out = resolver_failed.ingest(&comp_failed(200, "stray boom"));
    assert!(
        out.is_empty(),
        "stray CompensationFailed for unadmitted run after Failed must be ignored, got {out:?}"
    );
    let state = resolver_failed
        .states
        .get(&SagaId::new(42))
        .expect("failed (42, 100) must not be evicted");
    assert_eq!(state.run_started_at_millis, 100);
    assert_eq!(state.terminal_kind(), Some(ParticipantTerminalKind::Failed));

    // 4. Legitimate CompensationFailed on a known active run still quarantines.
    let mut resolver_active = TerminalResolver::new(policy.clone());
    let r100 = ctx_at("a", 42, 100, 100);
    let _ = resolver_active.ingest(&SagaChoreographyEvent::SagaStarted {
        context: r100.clone(),
        payload: Vec::new(),
    });
    let out = resolver_active.ingest(&comp_failed(100, "real active comp boom"));
    assert!(
        matches!(
            out.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { .. }]
        ),
        "legitimate CompensationFailed on active run must quarantine, got {out:?}"
    );
    assert_eq!(
        resolver_active
            .states
            .get(&SagaId::new(42))
            .and_then(|s| s.terminal_kind()),
        Some(ParticipantTerminalKind::Quarantined)
    );

    // 5. Legitimate CompensationFailed on a known completed run still escalates to Quarantined.
    let out = resolver_completed.ingest(&comp_failed(100, "real late comp boom"));
    assert!(
        matches!(
            out.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { .. }]
        ),
        "legitimate CompensationFailed on completed run must quarantine, got {out:?}"
    );
    assert_eq!(
        resolver_completed
            .states
            .get(&SagaId::new(42))
            .and_then(|s| s.terminal_kind()),
        Some(ParticipantTerminalKind::Quarantined)
    );

    // 6. Legitimate CompensationFailed on a known failed run still escalates to Quarantined.
    let out = resolver_failed.ingest(&comp_failed(100, "real post-fail comp boom"));
    assert!(
        matches!(
            out.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { .. }]
        ),
        "legitimate CompensationFailed on failed run must quarantine, got {out:?}"
    );
    assert_eq!(
        resolver_failed
            .states
            .get(&SagaId::new(42))
            .and_then(|s| s.terminal_kind()),
        Some(ParticipantTerminalKind::Quarantined)
    );
}

#[derive(Clone, Debug)]
enum FuzzOp {
    Event {
        saga_id: u64,
        started_at: u64,
        ts: u64,
        step_idx: usize,
        kind: u8,
        flag_a: bool,
        flag_b: bool,
        exec_idx: u8,
        deadline_offset: u64,
    },
    Poll {
        ts: u64,
    },
    Clamp {
        ts: u64,
    },
    SettleRestored,
    LatchQuarantined {
        saga_id: u64,
        started_at: u64,
    },
    EvictQuarantine {
        saga_id: u64,
    },
    EvictQuarantineForRun {
        saga_id: u64,
        started_at: u64,
    },
    EvictRun {
        saga_id: u64,
        started_at: u64,
    },
}

#[allow(clippy::too_many_arguments)]
fn build_fuzz_event(
    saga_id: u64,
    started_at: u64,
    ts: u64,
    step_idx: usize,
    kind: u8,
    flag_a: bool,
    flag_b: bool,
    exec_idx: u8,
    deadline_offset: u64,
) -> SagaChoreographyEvent {
    const STEPS: &[&str] = &[
        "risk_check",
        "positions_check",
        "universe_filter_hold",
        "book_snapshot_check",
        "create_order",
    ];
    let step = STEPS[step_idx % STEPS.len()];
    let context = ctx_at(step, saga_id, started_at, ts);
    let exec_id = StepExecutionId::new(format!("exec-{exec_idx}"));
    let deadline = ts.saturating_add(deadline_offset);
    let hard_deadline = deadline.saturating_add(50);
    match kind % 13 {
        0 => SagaChoreographyEvent::SagaStarted {
            context,
            payload: Vec::new(),
        },
        1 => SagaChoreographyEvent::StepStarted { context },
        2 => SagaChoreographyEvent::StepAccepted {
            context,
            participant_id: "p".into(),
            execution_id: exec_id,
            deadline_at_millis: deadline,
            hard_deadline_at_millis: hard_deadline,
            timeouts_enabled: flag_a,
            timeout_outcome: if flag_b {
                AcceptedStepTimeoutOutcome::QuarantineSaga
            } else {
                AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: flag_a,
                }
            },
            compensation_available: flag_a ^ flag_b,
        },
        3 => SagaChoreographyEvent::StepCompleted {
            context,
            output: Vec::new(),
            saga_input: Vec::new(),
            compensation_available: flag_a,
            has_declared_effect: flag_b,
        },
        4 => SagaChoreographyEvent::StepFailed {
            context,
            participant_id: "p".into(),
            error_code: None,
            error: "boom".into(),
            requires_compensation: flag_a,
        },
        5 => SagaChoreographyEvent::CompensationRequested {
            context: context.clone(),
            failed_step: step.into(),
            reason: "boom".into(),
            failure: crate::SagaFailureDetails {
                step_name: step.into(),
                participant_id: "p".into(),
                error_code: None,
                error_message: "boom".into(),
                at_millis: ts,
            },
            steps_to_compensate: vec![step.into()],
        },
        6 => SagaChoreographyEvent::CompensationStarted { context },
        7 => SagaChoreographyEvent::CompensationAccepted {
            context,
            participant_id: "p".into(),
            execution_id: exec_id,
            deadline_at_millis: deadline,
            hard_deadline_at_millis: hard_deadline,
        },
        8 => SagaChoreographyEvent::CompensationCompleted { context },
        9 => SagaChoreographyEvent::CompensationFailed {
            context,
            participant_id: "p".into(),
            error: "comp boom".into(),
            is_ambiguous: flag_a,
        },
        10 => SagaChoreographyEvent::SagaCompleted {
            context: if flag_a {
                ctx_at(TERMINAL_RESOLVER_STEP, saga_id, started_at, ts)
            } else {
                context
            },
        },
        11 => SagaChoreographyEvent::SagaFailed {
            context: if flag_a {
                ctx_at(TERMINAL_RESOLVER_STEP, saga_id, started_at, ts)
            } else {
                context
            },
            reason: "failed".into(),
            failure: None,
        },
        _ => SagaChoreographyEvent::SagaQuarantined {
            context,
            reason: "quarantined".into(),
            step: step.into(),
            participant_id: "p".into(),
        },
    }
}

fn assert_deadline_index_invariant(resolver: &TerminalResolver) {
    let mut indexed_ids: HashSet<SagaId> = HashSet::new();
    for &(ts, id) in &resolver.deadline_index {
        assert!(
            indexed_ids.insert(id),
            "duplicate deadline_index entry for {id:?}"
        );
        let state = resolver
            .states
            .get(&id)
            .expect("deadline_index entry must correspond to a tracked run");
        assert!(
            !state.is_terminal(),
            "deadline_index entry {id:?} must not be terminal"
        );
        assert_eq!(state.indexed_deadline, Some(ts));
    }
    for (&id, state) in &resolver.states {
        if state.is_terminal() {
            assert!(
                !indexed_ids.contains(&id),
                "terminal run {id:?} must not have a deadline_index entry"
            );
            assert_eq!(state.indexed_deadline, None);
        } else {
            assert!(
                indexed_ids.contains(&id),
                "non-terminal run {id:?} must have exactly one deadline_index entry"
            );
            let ts = state
                .indexed_deadline
                .expect("non-terminal run must track indexed_deadline");
            assert!(resolver.deadline_index.contains(&(ts, id)));
        }
    }
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig::with_cases(128))]
    #[test]
    fn deadline_index_holds_exactly_the_non_terminal_runs(
        ops in {
            use proptest::prelude::*;
            proptest::collection::vec(
                prop_oneof![
                    (
                        1u64..=4,
                        prop_oneof![Just(1_000u64), Just(2_000u64), Just(3_000u64)],
                        1_000u64..=3_200,
                        0usize..5,
                        0u8..13,
                        any::<bool>(),
                        any::<bool>(),
                        0u8..3,
                        0u64..150,
                    ).prop_map(|(saga_id, started_at, ts, step_idx, kind, flag_a, flag_b, exec_idx, deadline_offset)| {
                        FuzzOp::Event { saga_id, started_at, ts, step_idx, kind, flag_a, flag_b, exec_idx, deadline_offset }
                    }),
                    (900u64..=3_500).prop_map(|ts| FuzzOp::Poll { ts }),
                    (900u64..=3_500).prop_map(|ts| FuzzOp::Clamp { ts }),
                    Just(FuzzOp::SettleRestored),
                    (1u64..=4, prop_oneof![Just(1_000u64), Just(2_000u64), Just(3_000u64)])
                        .prop_map(|(saga_id, started_at)| FuzzOp::LatchQuarantined { saga_id, started_at }),
                    (1u64..=4).prop_map(|saga_id| FuzzOp::EvictQuarantine { saga_id }),
                    (1u64..=4, prop_oneof![Just(1_000u64), Just(2_000u64), Just(3_000u64)])
                        .prop_map(|(saga_id, started_at)| FuzzOp::EvictQuarantineForRun { saga_id, started_at }),
                    (1u64..=4, prop_oneof![Just(1_000u64), Just(2_000u64), Just(3_000u64)])
                        .prop_map(|(saga_id, started_at)| FuzzOp::EvictRun { saga_id, started_at }),
                ],
                1..40,
            )
        }
    ) {
        let mut policy = open_position_policy(Duration::from_millis(80));
        policy.overall_timeout = Duration::from_millis(200);
        let mut resolver = TerminalResolver::with_latch_retention(policy.clone(), 2);
        let mut journal = Vec::new();
        assert_deadline_index_invariant(&resolver);

        for op in ops {
            match op {
                FuzzOp::Event {
                    saga_id,
                    started_at,
                    ts,
                    step_idx,
                    kind,
                    flag_a,
                    flag_b,
                    exec_idx,
                    deadline_offset,
                } => {
                    let event = build_fuzz_event(
                        saga_id,
                        started_at,
                        ts,
                        step_idx,
                        kind,
                        flag_a,
                        flag_b,
                        exec_idx,
                        deadline_offset,
                    );
                    let _ = resolver.ingest_at(&event, ts);
                    journal.push(event);
                }
                FuzzOp::Poll { ts } => {
                    let _ = resolver.poll_timeouts_at(ts);
                }
                FuzzOp::Clamp { ts } => {
                    resolver.clamp_anchors_to_now(ts);
                }
                FuzzOp::SettleRestored => {
                    let _ = resolver.settle_restored_unstarted_steps();
                }
                FuzzOp::LatchQuarantined { saga_id, started_at } => {
                    let _ = resolver.latch_quarantined_for_run(SagaId::new(saga_id), started_at);
                }
                FuzzOp::EvictQuarantine { saga_id } => {
                    let _ = resolver.evict_reconciled_quarantine(SagaId::new(saga_id));
                }
                FuzzOp::EvictQuarantineForRun { saga_id, started_at } => {
                    let _ = resolver.evict_reconciled_quarantine_for_run(SagaId::new(saga_id), started_at);
                }
                FuzzOp::EvictRun { saga_id, started_at } => {
                    let _ = resolver.evict_reconciled_run(SagaId::new(saga_id), started_at);
                }
            }
            assert_deadline_index_invariant(&resolver);
        }

        let mut restored = TerminalResolver::with_latch_retention(policy, 2);
        let _ = restored.restore_for_recovery(&journal);
        assert_deadline_index_invariant(&restored);
        let _ = restored.settle_restored_unstarted_steps();
        assert_deadline_index_invariant(&restored);
    }
}

#[test]
fn rollback_edge_cases_transitive_dependencies_and_shared_ancestors() {
    let mut policy = open_position_policy(Duration::from_secs(5));
    policy.success_criteria = SuccessCriteria::AllOf(HashSet::from(["finish".into()]));
    let mut steps = OPEN_POSITION_STEPS.to_vec();
    steps.push(SagaWorkflowStepContract {
        step_name: "finish",
        participant_id: "p",
        depends_on: DependencySpec::After("create_order"),
    });
    let mut resolver = TerminalResolver::new(policy.try_with_owned_workflow_steps(steps).unwrap());
    let c = ctx("risk_check");
    // The intermediate snapshot has no undo, but its ancestors still have to wait.
    for step in ["create_order", "risk_check", "positions_check"] {
        assert!(resolver.ingest(&completed_effect(&c, step)).is_empty());
    }
    let first = resolver.ingest(&safe_rejection(&c, "finish"));
    assert!(singleton_request("create_order")(&first), "{first:?}");
    assert!(singleton_request("positions_check")(
        &resolver.ingest(&undone(&c, "create_order"))
    ));
    assert!(resolver.ingest(&undone(&c, "create_order")).is_empty());
    assert!(singleton_request("risk_check")(
        &resolver.ingest(&undone(&c, "positions_check"))
    ));
}

#[test]
fn rollback_edge_cases_late_dependent_cannot_follow_issued_parent_undo() {
    let c = ctx("risk_check");
    for after_ack in [false, true] {
        let mut resolver = TerminalResolver::new(open_position_policy(Duration::from_secs(5)));
        let _ = resolver.ingest(&completed_effect(&c, "unrelated"));
        let _ = resolver.ingest(&completed_effect(&c, "risk_check"));
        assert!(singleton_request("risk_check")(
            &resolver.ingest(&safe_rejection(&c, "create_order"))
        ));
        if after_ack {
            assert!(singleton_request("unrelated")(
                &resolver.ingest(&undone(&c, "risk_check"))
            ));
        }
        let out = resolver.ingest(&completed_effect(&c, "book_snapshot_check"));
        assert!(
            matches!(
                out.as_slice(),
                [SagaChoreographyEvent::SagaQuarantined { .. }]
            ),
            "{out:?}"
        );
    }
}

#[test]
fn rollback_edge_cases_queued_acceptance_cannot_run_ahead_of_head() {
    let c = ctx("a");
    let mut resolver = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());
    let _ = resolver.ingest(&completed_effect(&c, "a"));
    let _ = resolver.ingest(&completed_effect(&c, "b"));
    assert!(singleton_request("b")(
        &resolver.ingest(&safe_rejection(&c, "create_order"))
    ));
    let out = resolver.ingest(&SagaChoreographyEvent::CompensationAccepted {
        context: c.next_step_unchecked("a"),
        participant_id: "a".into(),
        execution_id: StepExecutionId::new("early"),
        deadline_at_millis: u64::MAX / 2,
        hard_deadline_at_millis: u64::MAX / 2,
    });
    assert!(
        matches!(
            out.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { .. }]
        ),
        "{out:?}"
    );
}

#[test]
fn rollback_edge_cases_replay_must_not_replace_an_issued_request() {
    let mut resolver = TerminalResolver::new(TerminalPolicy::order_lifecycle_default());
    let c = ctx("a");
    let events = [
        completed_effect(&c, "a"),
        completed_effect(&c, "b"),
        safe_rejection(&c, "create_order"),
        SagaChoreographyEvent::CompensationRequested {
            context: c.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            failed_step: "create_order".into(),
            reason: "failed".into(),
            failure: crate::SagaFailureDetails::new("create_order", "order", None, "failed", 1),
            steps_to_compensate: vec!["a".into()],
        },
    ];
    let pending = resolver.restore_for_recovery(&events);
    assert!(
        matches!(
            pending.as_slice(),
            [SagaChoreographyEvent::SagaQuarantined { .. }]
        ),
        "{pending:?}"
    );
    assert_eq!(resolver.recovery_compensation_requests(), (vec![], vec![]));
}
