//! Review remediation (P1-1): forward work that is started, accepted or still
//! outstanding is an uncertain obligation. The resolver never resolves such a
//! saga as an ordinary failure and escalates any late compensable effect.
//! Public API only.

use std::collections::HashSet;
use std::time::Duration;

use icanact_saga_choreography::resolver::{TERMINAL_RESOLVER_STEP, TerminalResolver};
use icanact_saga_choreography::*;

fn policy(stalled_ms: u64) -> TerminalPolicy {
    let mut required = HashSet::new();
    required.insert(Box::<str>::from("z"));
    TerminalPolicy::try_new(
        "qa".into(),
        "qa-policy".into(),
        FailureAuthority::AnyParticipant,
        SuccessCriteria::AllOf(required),
        Duration::from_secs(60),
        Duration::from_millis(stalled_ms),
        &[],
    )
    .expect("valid policy")
}

fn context(id: u64, step: &str, started_at: u64) -> SagaContext {
    SagaContext::try_from_parts(
        SagaId(id),
        "qa",
        step,
        id,
        0,
        id,
        0,
        0,
        [0; 32],
        started_at,
        SagaContext::now_millis(),
    )
    .expect("valid test context")
}

fn resolver_step(ctx: &SagaContext) -> SagaContext {
    SagaContext::try_from_parts(
        ctx.saga_id(),
        ctx.saga_type(),
        TERMINAL_RESOLVER_STEP,
        ctx.correlation_id(),
        ctx.trace_id(),
        SagaContext::next_trace_id(),
        ctx.step_index().saturating_add(1),
        0,
        ctx.initiator_peer_id(),
        ctx.saga_started_at_millis(),
        SagaContext::now_millis(),
    )
    .expect("valid resolver context")
}

fn started(ctx: &SagaContext) -> SagaChoreographyEvent {
    SagaChoreographyEvent::SagaStarted {
        context: ctx.clone(),
        payload: vec![9],
    }
}

fn step_started(ctx: &SagaContext, step: &str) -> SagaChoreographyEvent {
    SagaChoreographyEvent::StepStarted {
        context: ctx.try_next_step(step).expect("valid step"),
    }
}

fn completed(ctx: &SagaContext, step: &str, compensable: bool) -> SagaChoreographyEvent {
    SagaChoreographyEvent::StepCompleted {
        context: ctx.try_next_step(step).expect("valid step"),
        output: vec![1],
        saga_input: vec![9],
        compensation_available: compensable,
        has_declared_effect: false,
    }
}

fn failed(ctx: &SagaContext, step: &str, requires_compensation: bool) -> SagaChoreographyEvent {
    SagaChoreographyEvent::StepFailed {
        context: ctx.try_next_step(step).expect("valid step"),
        participant_id: step.into(),
        error_code: Some("E".into()),
        error: format!("{step} failed").into(),
        requires_compensation,
    }
}

fn comp_done(ctx: &SagaContext, step: &str) -> SagaChoreographyEvent {
    SagaChoreographyEvent::CompensationCompleted {
        context: ctx.try_next_step(step).expect("valid step"),
    }
}

fn requested(out: &[SagaChoreographyEvent]) -> Vec<String> {
    out.iter()
        .filter_map(|e| match e {
            SagaChoreographyEvent::CompensationRequested {
                steps_to_compensate,
                ..
            } => Some(
                steps_to_compensate
                    .iter()
                    .map(|s| s.to_string())
                    .collect::<Vec<_>>(),
            ),
            _ => None,
        })
        .flatten()
        .collect()
}

fn has(out: &[SagaChoreographyEvent], kind: &str) -> bool {
    out.iter().any(|e| e.event_type() == kind)
}

fn quarantined_step(out: &[SagaChoreographyEvent]) -> Option<String> {
    out.iter().find_map(|e| match e {
        SagaChoreographyEvent::SagaQuarantined { step, .. } => Some(step.to_string()),
        _ => None,
    })
}

fn expire() {
    std::thread::sleep(Duration::from_millis(120));
}

#[test]
fn long_running_sync_step_is_quarantined_not_failed_at_stalled_expiry() {
    let mut resolver = TerminalResolver::new(policy(50));
    let ctx = context(1, "a", SagaContext::now_millis());
    resolver.ingest(&started(&ctx));
    resolver.ingest(&step_started(&ctx, "charge"));
    expire();
    let out = resolver.poll_timeouts();
    assert!(!has(&out, "saga_failed"), "{out:?}");
    assert_eq!(quarantined_step(&out).as_deref(), Some("charge"), "{out:?}");
    // The effect that materialises afterwards cannot be resolved ordinarily.
    let late = resolver.ingest(&completed(&ctx, "charge", true));
    assert!(
        !has(&late, "saga_failed") && !has(&late, "saga_completed"),
        "{late:?}"
    );
}

#[test]
fn idle_saga_with_no_started_work_still_fails_plainly() {
    let mut resolver = TerminalResolver::new(policy(50));
    let ctx = context(3, "a", SagaContext::now_millis());
    resolver.ingest(&started(&ctx));
    expire();
    let out = resolver.poll_timeouts();
    assert!(
        has(&out, "saga_failed") && !has(&out, "saga_quarantined"),
        "{out:?}"
    );
}

#[test]
fn known_effects_roll_back_in_order_then_unknown_work_quarantines() {
    let mut resolver = TerminalResolver::new(policy(80));
    let ctx = context(4, "a", SagaContext::now_millis());
    resolver.ingest(&started(&ctx));
    resolver.ingest(&completed(&ctx, "a", true));
    resolver.ingest(&completed(&ctx, "b", true));
    resolver.ingest(&step_started(&ctx, "c"));
    std::thread::sleep(Duration::from_millis(150));
    let out = resolver.poll_timeouts();
    assert_eq!(requested(&out), ["b"], "{out:?}");
    // The undo phase has renewed budgets: it is not quarantined immediately.
    assert!(resolver.poll_timeouts().is_empty());
    let out = resolver.ingest(&comp_done(&ctx, "b"));
    assert_eq!(requested(&out), ["a"], "{out:?}");
    let out = resolver.ingest(&comp_done(&ctx, "a"));
    assert!(!has(&out, "saga_failed"), "{out:?}");
    assert_eq!(quarantined_step(&out).as_deref(), Some("c"), "{out:?}");
}

#[test]
fn unknown_work_that_resolves_during_rollback_allows_ordinary_failure() {
    let mut resolver = TerminalResolver::new(policy(80));
    let ctx = context(5, "a", SagaContext::now_millis());
    resolver.ingest(&started(&ctx));
    resolver.ingest(&completed(&ctx, "a", true));
    resolver.ingest(&step_started(&ctx, "c"));
    std::thread::sleep(Duration::from_millis(150));
    assert_eq!(requested(&resolver.poll_timeouts()), ["a"]);
    resolver.ingest(&completed(&ctx, "c", false));
    let out = resolver.ingest(&comp_done(&ctx, "a"));
    assert!(
        has(&out, "saga_failed") && !has(&out, "saga_quarantined"),
        "{out:?}"
    );
}

#[test]
fn late_compensable_effect_of_unknown_work_joins_the_rollback() {
    let mut resolver = TerminalResolver::new(policy(80));
    let ctx = context(6, "a", SagaContext::now_millis());
    resolver.ingest(&started(&ctx));
    resolver.ingest(&completed(&ctx, "a", true));
    resolver.ingest(&step_started(&ctx, "c"));
    std::thread::sleep(Duration::from_millis(150));
    assert_eq!(requested(&resolver.poll_timeouts()), ["a"]);
    resolver.ingest(&completed(&ctx, "c", true));
    let out = resolver.ingest(&comp_done(&ctx, "a"));
    assert_eq!(requested(&out), ["c"], "{out:?}");
    let out = resolver.ingest(&comp_done(&ctx, "c"));
    assert!(
        has(&out, "saga_failed") && !has(&out, "saga_quarantined"),
        "{out:?}"
    );
}

#[test]
fn non_compensating_failure_does_not_hide_a_known_effect() {
    let mut resolver = TerminalResolver::new(policy(60_000));
    let ctx = context(7, "a", SagaContext::now_millis());
    resolver.ingest(&started(&ctx));
    resolver.ingest(&completed(&ctx, "a", true));
    let out = resolver.ingest(&failed(&ctx, "b", false));
    assert!(!has(&out, "saga_failed"), "{out:?}");
    assert_eq!(requested(&out), ["a"], "{out:?}");
    let out = resolver.ingest(&comp_done(&ctx, "a"));
    assert!(
        matches!(
            out.as_slice(),
            [SagaChoreographyEvent::SagaFailed { failure: Some(f), .. }] if f.step_name.as_ref() == "b"
        ),
        "{out:?}"
    );
}

#[test]
fn non_compensating_failure_does_not_hide_a_running_sibling() {
    let mut resolver = TerminalResolver::new(policy(60_000));
    let ctx = context(8, "a", SagaContext::now_millis());
    resolver.ingest(&started(&ctx));
    resolver.ingest(&step_started(&ctx, "sibling"));
    resolver.ingest(&step_started(&ctx, "b"));
    // The failure waits for the sibling instead of deciding the saga.
    let out = resolver.ingest(&failed(&ctx, "b", false));
    assert!(out.is_empty(), "{out:?}");
    let out = resolver.ingest(&completed(&ctx, "sibling", true));
    assert_eq!(requested(&out), ["sibling"], "{out:?}");
    let out = resolver.ingest(&comp_done(&ctx, "sibling"));
    assert!(
        matches!(
            out.as_slice(),
            [SagaChoreographyEvent::SagaFailed { failure: Some(f), .. }] if f.step_name.as_ref() == "b"
        ),
        "{out:?}"
    );
}

#[test]
fn held_failure_absorbs_success_and_keeps_the_first_failure() {
    let mut resolver = TerminalResolver::new(policy(60_000));
    let ctx = context(12, "a", SagaContext::now_millis());
    resolver.ingest(&started(&ctx));
    resolver.ingest(&step_started(&ctx, "z"));
    resolver.ingest(&step_started(&ctx, "c"));
    assert!(resolver.ingest(&failed(&ctx, "b", true)).is_empty());
    assert!(resolver.ingest(&failed(&ctx, "c", true)).is_empty());
    // z alone satisfies the success criteria, but the saga already failed.
    // Secondary failure `c` had requires_compensation=true, so rollback
    // compensates `c` under first failure `b` before emitting SagaFailed(b).
    let out = resolver.ingest(&completed(&ctx, "z", false));
    assert!(
        matches!(
            out.as_slice(),
            [SagaChoreographyEvent::CompensationRequested {
                failed_step,
                failure: f,
                steps_to_compensate,
                ..
            }] if failed_step.as_ref() == "b"
                && f.step_name.as_ref() == "b"
                && steps_to_compensate.len() == 1
                && steps_to_compensate[0].as_ref() == "c"
        ),
        "{out:?}"
    );
    let final_out = resolver.ingest(&SagaChoreographyEvent::CompensationCompleted {
        context: ctx.try_next_step("c").expect("valid step"),
    });
    assert!(
        matches!(
            final_out.as_slice(),
            [SagaChoreographyEvent::SagaFailed { failure: Some(f), .. }] if f.step_name.as_ref() == "b"
        ),
        "{final_out:?}"
    );
}

#[test]
fn sibling_that_never_settles_quarantines_at_the_timeout() {
    let mut resolver = TerminalResolver::new(policy(20));
    let ctx = context(13, "a", SagaContext::now_millis());
    resolver.ingest(&started(&ctx));
    resolver.ingest(&step_started(&ctx, "sibling"));
    assert!(resolver.ingest(&failed(&ctx, "b", false)).is_empty());
    std::thread::sleep(Duration::from_millis(40));
    let out = resolver.poll_timeouts();
    assert!(!has(&out, "saga_failed"), "{out:?}");
    assert_eq!(
        quarantined_step(&out).as_deref(),
        Some("sibling"),
        "{out:?}"
    );
}

#[test]
fn non_compensating_failure_with_only_its_own_step_fails_plainly() {
    for requires_compensation in [false, true] {
        let mut resolver = TerminalResolver::new(policy(60_000));
        let ctx = context(9, "a", SagaContext::now_millis());
        resolver.ingest(&started(&ctx));
        resolver.ingest(&step_started(&ctx, "b"));
        let out = resolver.ingest(&failed(&ctx, "b", requires_compensation));
        assert!(
            has(&out, "saga_failed") && !has(&out, "saga_quarantined"),
            "{out:?}"
        );
    }
}

#[test]
fn late_compensable_effect_after_ordinary_failure_without_rollback_escalates() {
    let mut resolver = TerminalResolver::new(policy(60_000));
    let ctx = context(10, "a", SagaContext::now_millis());
    resolver.ingest(&started(&ctx));
    let out = resolver.ingest(&failed(&ctx, "b", false));
    assert!(has(&out, "saga_failed"), "{out:?}");
    // Non-compensable late completion is harmless.
    assert!(resolver.ingest(&completed(&ctx, "d", false)).is_empty());
    let late = resolver.ingest(&completed(&ctx, "c", true));
    assert_eq!(quarantined_step(&late).as_deref(), Some("c"), "{late:?}");
    // Escalation happens once.
    assert!(resolver.ingest(&completed(&ctx, "c", true)).is_empty());
}

#[test]
fn compacted_terminal_only_history_escalates_like_full_history() {
    let started_at = SagaContext::now_millis();
    let ctx = context(11, "a", started_at);
    let terminal = SagaChoreographyEvent::SagaFailed {
        context: resolver_step(&ctx),
        reason: "boom".into(),
        failure: None,
    };
    // Compaction keeps only the start and the first terminal fence.
    let mut compacted = TerminalResolver::new(policy(60_000));
    compacted.ingest(&started(&ctx));
    compacted.ingest(&terminal);
    let late = compacted.ingest(&completed(&ctx, "c", true));
    assert_eq!(quarantined_step(&late).as_deref(), Some("c"), "{late:?}");

    let mut full = TerminalResolver::new(policy(60_000));
    full.ingest(&started(&ctx));
    full.ingest(&failed(&ctx, "b", false));
    let late = full.ingest(&completed(&ctx, "c", true));
    assert_eq!(quarantined_step(&late).as_deref(), Some("c"), "{late:?}");
}
