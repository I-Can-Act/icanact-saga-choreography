use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Duration;

use crate::{
    AcceptedStepTimeoutOutcome, DependencySpec, ParticipantTerminalKind, SagaChoreographyEvent,
    SagaContext, SagaFailureDetails, SagaId, SagaWorkflowStepContract, StepExecutionId,
};

pub const TERMINAL_RESOLVER_STEP: &str = "terminal_resolver";
const DEFAULT_TERMINAL_LATCH_RETENTION: usize = 4096;

#[derive(Clone, Debug)]
pub enum FailureAuthority {
    AnyParticipant,
    OnlySteps(HashSet<Box<str>>),
    DenySteps(HashSet<Box<str>>),
}

impl FailureAuthority {
    pub(crate) fn is_authorized(&self, step_name: &str) -> bool {
        match self {
            Self::AnyParticipant => true,
            Self::OnlySteps(steps) => steps.contains(step_name),
            Self::DenySteps(steps) => !steps.contains(step_name),
        }
    }
}

#[derive(Clone, Debug)]
pub enum SuccessCriteria {
    AllOf(HashSet<Box<str>>),
    AnyOf(HashSet<Box<str>>),
    Quorum {
        group_steps: HashSet<Box<str>>,
        required_count: usize,
    },
}

impl SuccessCriteria {
    fn is_satisfied(&self, completed: &HashSet<Box<str>>) -> bool {
        match self {
            Self::AllOf(steps) => steps.iter().all(|step| completed.contains(step)),
            Self::AnyOf(steps) => steps.iter().any(|step| completed.contains(step)),
            Self::Quorum {
                group_steps,
                required_count,
            } => {
                let count = group_steps
                    .iter()
                    .filter(|step| completed.contains(*step))
                    .count();
                count >= *required_count
            }
        }
    }

    fn missing_required_steps(&self, completed: &HashSet<Box<str>>) -> Vec<Box<str>> {
        match self {
            Self::AllOf(steps) => steps
                .iter()
                .filter(|step| !completed.contains(*step))
                .cloned()
                .collect(),
            Self::AnyOf(steps) => {
                if steps.iter().any(|step| completed.contains(step)) {
                    Vec::new()
                } else {
                    steps.iter().cloned().collect()
                }
            }
            Self::Quorum {
                group_steps,
                required_count,
            } => {
                let count = group_steps
                    .iter()
                    .filter(|step| completed.contains(*step))
                    .count();
                if count >= *required_count {
                    Vec::new()
                } else {
                    group_steps
                        .iter()
                        .filter(|step| !completed.contains(*step))
                        .cloned()
                        .collect()
                }
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct TerminalPolicy {
    pub(crate) saga_type: Box<str>,
    pub(crate) policy_id: Box<str>,
    pub(crate) failure_authority: FailureAuthority,
    pub(crate) success_criteria: SuccessCriteria,
    /// Hard wall-clock budget measured from saga start (or rollback start).
    pub(crate) overall_timeout: Duration,
    /// Progress watchdog budget measured since last observed progress event.
    /// This window resets on each non-terminal participant progress event.
    pub(crate) stalled_timeout: Duration,
    /// Declared workflow graph used to diagnose stalled required paths and
    /// detect unwinnable DAG states on step failure.
    pub(crate) workflow_steps: Cow<'static, [SagaWorkflowStepContract]>,
}

impl TerminalPolicy {
    pub fn new(
        saga_type: Box<str>,
        policy_id: Box<str>,
        failure_authority: FailureAuthority,
        success_criteria: SuccessCriteria,
        overall_timeout: Duration,
        stalled_timeout: Duration,
        workflow_steps: &'static [SagaWorkflowStepContract],
    ) -> Self {
        Self {
            saga_type,
            policy_id,
            failure_authority,
            success_criteria,
            overall_timeout,
            stalled_timeout,
            workflow_steps: Cow::Borrowed(workflow_steps),
        }
    }

    pub fn try_new(
        saga_type: Box<str>,
        policy_id: Box<str>,
        failure_authority: FailureAuthority,
        success_criteria: SuccessCriteria,
        overall_timeout: Duration,
        stalled_timeout: Duration,
        workflow_steps: &'static [SagaWorkflowStepContract],
    ) -> Result<Self, TerminalPolicyError> {
        let policy = Self::new(
            saga_type,
            policy_id,
            failure_authority,
            success_criteria,
            overall_timeout,
            stalled_timeout,
            workflow_steps,
        );
        policy.validate()?;
        Ok(policy)
    }

    pub fn saga_type(&self) -> &str {
        &self.saga_type
    }

    pub fn policy_id(&self) -> &str {
        &self.policy_id
    }

    pub fn failure_authority(&self) -> &FailureAuthority {
        &self.failure_authority
    }

    pub fn success_criteria(&self) -> &SuccessCriteria {
        &self.success_criteria
    }

    pub fn overall_timeout(&self) -> Duration {
        self.overall_timeout
    }

    pub fn stalled_timeout(&self) -> Duration {
        self.stalled_timeout
    }

    pub fn with_overall_timeout(mut self, overall_timeout: Duration) -> Self {
        self.overall_timeout = overall_timeout;
        self
    }

    pub fn with_stalled_timeout(mut self, stalled_timeout: Duration) -> Self {
        self.stalled_timeout = stalled_timeout;
        self
    }

    pub fn with_failure_authority(mut self, failure_authority: FailureAuthority) -> Self {
        self.failure_authority = failure_authority;
        self
    }

    pub fn with_workflow_steps(
        mut self,
        workflow_steps: &'static [SagaWorkflowStepContract],
    ) -> Self {
        self.workflow_steps = Cow::Borrowed(workflow_steps);
        self
    }

    pub fn with_owned_workflow_steps(
        mut self,
        workflow_steps: Vec<SagaWorkflowStepContract>,
    ) -> Self {
        self.workflow_steps = Cow::Owned(workflow_steps);
        self
    }

    pub fn workflow_steps(&self) -> &[SagaWorkflowStepContract] {
        &self.workflow_steps
    }
}

/// Reasons a [`TerminalPolicy`] can never resolve (or resolves vacuously).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TerminalPolicyError {
    #[error("AllOf success criteria has no steps")]
    EmptyAllOf,
    #[error("AnyOf success criteria has no steps")]
    EmptyAnyOf,
    #[error("Quorum success criteria has an empty group")]
    EmptyQuorumGroup,
    #[error("Quorum success criteria requires zero steps")]
    ZeroQuorum,
    #[error("Quorum required_count exceeds group size")]
    QuorumExceedsGroup,
    #[error("overall_timeout is zero")]
    ZeroOverallTimeout,
    #[error("stalled_timeout is zero")]
    ZeroStalledTimeout,
    #[error("invalid saga_type: {0}")]
    InvalidSagaType(&'static str),
}

impl TerminalPolicy {
    /// Rejects policies that are vacuous or can never be satisfied.
    pub fn validate(&self) -> Result<(), TerminalPolicyError> {
        crate::workflow_contract::validate_saga_topic(&self.saga_type)
            .map_err(TerminalPolicyError::InvalidSagaType)?;
        match &self.success_criteria {
            SuccessCriteria::AllOf(steps) if steps.is_empty() => {
                return Err(TerminalPolicyError::EmptyAllOf);
            }
            SuccessCriteria::AnyOf(steps) if steps.is_empty() => {
                return Err(TerminalPolicyError::EmptyAnyOf);
            }
            SuccessCriteria::Quorum { group_steps, .. } if group_steps.is_empty() => {
                return Err(TerminalPolicyError::EmptyQuorumGroup);
            }
            SuccessCriteria::Quorum {
                required_count: 0, ..
            } => {
                return Err(TerminalPolicyError::ZeroQuorum);
            }
            SuccessCriteria::Quorum {
                group_steps,
                required_count,
            } if *required_count > group_steps.len() => {
                return Err(TerminalPolicyError::QuorumExceedsGroup);
            }
            _ => {}
        }
        if self.overall_timeout < Duration::from_millis(1) {
            return Err(TerminalPolicyError::ZeroOverallTimeout);
        }
        if self.stalled_timeout < Duration::from_millis(1) {
            return Err(TerminalPolicyError::ZeroStalledTimeout);
        }
        Ok(())
    }
}

fn duration_millis_sat(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
impl TerminalPolicy {
    pub fn order_lifecycle_default() -> Self {
        let mut required_steps: HashSet<Box<str>> = HashSet::new();
        required_steps.insert("create_order".into());
        Self::new(
            "order_lifecycle".into(),
            "order_lifecycle/default".into(),
            FailureAuthority::AnyParticipant,
            SuccessCriteria::AllOf(required_steps),
            Duration::from_secs(30),
            Duration::from_secs(30),
            &[],
        )
    }
}

/// Mutually exclusive lifecycle phase for a single saga run.
#[derive(Clone, Debug)]
enum ResolutionPhase {
    Forward {
        /// An authorized (or DAG-fatal) failure waiting for in-flight forward work to settle.
        held_failure: Option<HeldFailure>,
    },
    RollingBack {
        /// First failure of record; later failures never replace it.
        failure: SagaFailureDetails,
        /// Ordered rollback obligations with at most one active undo wave.
        plan: RollbackPlan,
    },
    Terminal {
        /// Terminal outcome latched for this run.
        kind: ParticipantTerminalKind,
        /// True when the run reached terminal after entering rollback.
        had_rollback: bool,
    },
}

#[derive(Clone, Debug)]
struct SagaResolutionState {
    saga_started_seen: bool,
    started_steps: HashSet<Box<str>>,
    completed_steps: HashSet<Box<str>>,
    failed_steps: HashSet<Box<str>>,
    compensable_steps: Vec<Box<str>>,
    /// Steps that completed with a declared effect and no compensation handler.
    irreversible_effect_steps: HashSet<Box<str>>,
    started_compensation_steps: HashSet<Box<str>>,
    completed_compensation_steps: HashSet<Box<str>>,
    /// Steps whose trigger was delivered with every dependency satisfied. They
    /// will run even if their `StepStarted` has not arrived yet.
    expected_steps: HashSet<Box<str>>,
    /// Participants that reported acceptance, kept as quarantine evidence.
    accepted_participants: HashMap<Box<str>, Box<str>>,
    accepted_steps: HashMap<Box<str>, AcceptedStepResolverState>,
    accepted_compensations: HashMap<Box<str>, AcceptedCompensationResolverState>,
    /// Run identity: `saga_started_at_millis` of the run this state belongs to.
    run_started_at_millis: u64,
    /// Anchor of the hard overall budget; moves forward when a failure or
    /// timeout starts rollback so the undo phase gets its own budget.
    overall_anchor_millis: u64,
    last_progress_at_millis: u64,
    last_context: SagaContext,
    phase: ResolutionPhase,
    /// `Some(live_expected)` for active runs restored from journal replay until
    /// recovery activation settles speculative unstarted expectations; `None` once live.
    restored_live_expected: Option<HashSet<Box<str>>>,
}

/// A failure that decides the saga once in-flight forward work has settled.
#[derive(Clone, Debug)]
struct HeldFailure {
    failure: SagaFailureDetails,
    context: SagaContext,
    requires_compensation: bool,
}

/// Rollback phase: reverse-ordered queue with a single outstanding undo.
#[derive(Clone, Debug)]
struct RollbackPlan {
    /// Undo obligations not yet requested, next-to-request first.
    queue: VecDeque<Box<str>>,
    /// Undo requests issued and awaiting authoritative resolution.
    requested: Vec<Box<str>>,
    reason: Box<str>,
    /// Set when a forward timeout started the rollback.
    timeout_reason: Option<Box<str>>,
}

impl RollbackPlan {
    fn owns(&self, step: &str) -> bool {
        self.queue.iter().any(|s| s.as_ref() == step)
            || self.requested.iter().any(|s| s.as_ref() == step)
    }

    fn is_requested(&self, step: &str) -> bool {
        self.requested.iter().any(|s| s.as_ref() == step)
    }
}

#[derive(Clone, Debug)]
struct AcceptedStepResolverState {
    participant_id: Box<str>,
    execution_id: StepExecutionId,
    deadline_at_millis: u64,
    hard_deadline_at_millis: u64,
    timeouts_enabled: bool,
    timeout_outcome: AcceptedStepTimeoutOutcome,
}

#[derive(Clone, Debug)]
struct AcceptedCompensationResolverState {
    participant_id: Box<str>,
    execution_id: StepExecutionId,
    deadline_at_millis: u64,
    hard_deadline_at_millis: u64,
}

impl SagaResolutionState {
    fn new(seed_context: &SagaContext, now_millis: u64) -> Self {
        Self {
            saga_started_seen: false,
            started_steps: HashSet::new(),
            completed_steps: HashSet::new(),
            failed_steps: HashSet::new(),
            compensable_steps: Vec::new(),
            irreversible_effect_steps: HashSet::new(),
            started_compensation_steps: HashSet::new(),
            completed_compensation_steps: HashSet::new(),
            expected_steps: HashSet::new(),
            accepted_participants: HashMap::new(),
            accepted_steps: HashMap::new(),
            accepted_compensations: HashMap::new(),
            run_started_at_millis: seed_context.saga_started_at_millis,
            overall_anchor_millis: now_millis,
            last_progress_at_millis: now_millis,
            last_context: seed_context.clone(),
            phase: ResolutionPhase::Forward { held_failure: None },
            restored_live_expected: None,
        }
    }

    fn terminal_kind(&self) -> Option<ParticipantTerminalKind> {
        match self.phase {
            ResolutionPhase::Terminal { kind, .. } => Some(kind),
            ResolutionPhase::Forward { .. } | ResolutionPhase::RollingBack { .. } => None,
        }
    }

    fn is_terminal(&self) -> bool {
        matches!(self.phase, ResolutionPhase::Terminal { .. })
    }

    fn is_rolling_back(&self) -> bool {
        matches!(self.phase, ResolutionPhase::RollingBack { .. })
    }

    fn rollback_owns(&self, step: &str) -> bool {
        matches!(&self.phase, ResolutionPhase::RollingBack { plan, .. } if plan.owns(step))
    }

    fn primary_failure(&self) -> Option<&SagaFailureDetails> {
        match &self.phase {
            ResolutionPhase::Forward { held_failure } => held_failure.as_ref().map(|h| &h.failure),
            ResolutionPhase::RollingBack { failure, .. } => Some(failure),
            ResolutionPhase::Terminal { .. } => None,
        }
    }

    fn enter_terminal(&mut self, kind: ParticipantTerminalKind) {
        let had_rollback = match self.phase {
            ResolutionPhase::RollingBack { .. } => true,
            ResolutionPhase::Terminal { had_rollback, .. } => had_rollback,
            ResolutionPhase::Forward { .. } => false,
        };
        self.phase = ResolutionPhase::Terminal { kind, had_rollback };
        self.restored_live_expected = None;
    }
}

#[derive(Debug)]
pub struct TerminalResolver {
    policy: TerminalPolicy,
    states: HashMap<SagaId, SagaResolutionState>,
    active_ids: HashSet<SagaId>,
    terminal_latched_order: VecDeque<SagaId>,
    terminal_latched_set: HashSet<SagaId>,
    terminal_latch_retention: usize,
}

impl TerminalResolver {
    pub fn new(policy: TerminalPolicy) -> Self {
        Self::with_latch_retention(policy, read_terminal_latch_retention_env())
    }

    /// Creates a resolver with an explicit bounded cache size for non-quarantined
    /// terminal runs. Clamped to at least 1 so a newly latched run is not
    /// immediately evicted.
    pub fn with_latch_retention(policy: TerminalPolicy, latch_retention: usize) -> Self {
        Self {
            policy,
            states: HashMap::new(),
            active_ids: HashSet::new(),
            terminal_latched_order: VecDeque::new(),
            terminal_latched_set: HashSet::new(),
            terminal_latch_retention: latch_retention.max(1),
        }
    }

    pub fn policy(&self) -> &TerminalPolicy {
        &self.policy
    }

    pub fn ingest(&mut self, event: &SagaChoreographyEvent) -> Vec<SagaChoreographyEvent> {
        self.ingest_at(event, SagaContext::now_millis())
    }

    /// Ingests `event` knowing which workflow steps received it. A delivered
    /// trigger makes a ready step expected work, so a sibling's failure waits
    /// for it even when it has not reported `StepStarted` yet.
    pub(crate) fn ingest_delivered(
        &mut self,
        event: &SagaChoreographyEvent,
        delivered_steps: &HashSet<Box<str>>,
    ) -> Vec<SagaChoreographyEvent> {
        self.ingest_event_internal(event, SagaContext::now_millis(), true, delivered_steps)
    }

    pub fn poll_timeouts(&mut self) -> Vec<SagaChoreographyEvent> {
        self.poll_timeouts_at(SagaContext::now_millis())
    }

    /// Replays journal `events` into this resolver and marks unresolved runs as
    /// restored without firing timeouts prematurely. Callers that want elapsed
    /// deadlines evaluated immediately after replay should invoke `poll_timeouts`.
    pub fn restore_for_recovery(
        &mut self,
        events: &[SagaChoreographyEvent],
    ) -> Vec<SagaChoreographyEvent> {
        // The journal does not say who received an event. Assume every ready step
        // did, so a replayed failure still waits for it.
        let delivered_steps: HashSet<Box<str>> = self
            .policy
            .workflow_steps
            .iter()
            .map(|step| step.step_name.into())
            .collect();
        let mut unpublished: Vec<Option<SagaChoreographyEvent>> = Vec::new();
        let mut unpublished_by_key: HashMap<(SagaId, u64, &'static str), VecDeque<usize>> =
            HashMap::new();

        for event in events {
            let ctx = event.context();
            SagaContext::observe_run_start_millis(ctx.saga_started_at_millis);
            if ctx.saga_type.as_ref() != self.policy.saga_type.as_ref() {
                continue;
            }
            let key = (ctx.saga_id, ctx.saga_started_at_millis, event.event_type());
            if let Some(bucket) = unpublished_by_key.get_mut(&key)
                && let Some(pos) = bucket.iter().position(|&idx| {
                    unpublished[idx]
                        .as_ref()
                        .is_some_and(|candidate| resolver_output_matches(candidate, event))
                })
            {
                if let Some(idx) = bucket.remove(pos) {
                    unpublished[idx] = None;
                }
                if bucket.is_empty() {
                    unpublished_by_key.remove(&key);
                }
            }
            // Replay facts first: elapsed deadlines cannot override a later
            // recorded completion or terminal outcome in this same history.
            for emitted in self.ingest_event_internal(
                event,
                ctx.event_timestamp_millis,
                false,
                &delivered_steps,
            ) {
                let emitted_ctx = emitted.context();
                let emitted_key = (
                    emitted_ctx.saga_id,
                    emitted_ctx.saga_started_at_millis,
                    emitted.event_type(),
                );
                let idx = unpublished.len();
                unpublished.push(Some(emitted));
                unpublished_by_key
                    .entry(emitted_key)
                    .or_default()
                    .push_back(idx);
            }
        }
        for &saga_id in &self.active_ids {
            if let Some(state) = self.states.get_mut(&saga_id) {
                state
                    .restored_live_expected
                    .get_or_insert_with(HashSet::new);
            }
        }
        unpublished.into_iter().flatten().collect()
    }

    #[cfg(test)]
    pub(crate) fn restore_from_events(
        policy: TerminalPolicy,
        events: &[SagaChoreographyEvent],
    ) -> (Self, Vec<SagaChoreographyEvent>) {
        let mut resolver = Self::new(policy);
        let mut unpublished = resolver.restore_for_recovery(events);
        unpublished.extend(resolver.poll_timeouts());
        (resolver, unpublished)
    }

    /// Drops unstarted speculative expectations inherited from journal replay
    /// once local participant startup hydration has finished, and releases any
    /// held failure that is now settled.
    pub(crate) fn settle_restored_unstarted_steps(&mut self) -> Vec<SagaChoreographyEvent> {
        let mut saga_ids: Vec<SagaId> = self
            .active_ids
            .iter()
            .copied()
            .filter(|saga_id| {
                self.states
                    .get(saga_id)
                    .is_some_and(|state| state.restored_live_expected.is_some())
            })
            .collect();
        saga_ids.sort_unstable();

        let now_millis = SagaContext::now_millis();
        let mut out = Vec::new();
        for saga_id in saga_ids {
            let mut newly_terminal = false;
            if let Some(state) = self.states.get_mut(&saga_id)
                && let Some(live_expected) = state.restored_live_expected.take()
            {
                let started_steps = &state.started_steps;
                let accepted_steps = &state.accepted_steps;
                state.expected_steps.retain(|step| {
                    started_steps.contains(step)
                        || accepted_steps.contains_key(step)
                        || live_expected.contains(step)
                });
                if matches!(
                    state.phase,
                    ResolutionPhase::Forward {
                        held_failure: Some(_)
                    }
                ) {
                    release_settled_failure(state, now_millis, &mut out);
                    newly_terminal = state.is_terminal();
                }
            }
            if newly_terminal {
                self.latch_terminal(saga_id);
            }
        }
        out
    }

    fn ingest_at(
        &mut self,
        event: &SagaChoreographyEvent,
        now_millis: u64,
    ) -> Vec<SagaChoreographyEvent> {
        self.ingest_event_internal(event, now_millis, true, &HashSet::new())
    }

    fn ingest_event_internal(
        &mut self,
        event: &SagaChoreographyEvent,
        now_millis: u64,
        evaluate_timeouts: bool,
        delivered_steps: &HashSet<Box<str>>,
    ) -> Vec<SagaChoreographyEvent> {
        if event.context().saga_type.as_ref() != self.policy.saga_type.as_ref() {
            return Vec::new();
        }

        let saga_id = event.context().saga_id;
        let run_started_at = event.context().saga_started_at_millis;
        if let Some(existing) = self.states.get(&saga_id) {
            if run_started_at != existing.run_started_at_millis
                && let SagaChoreographyEvent::SagaQuarantined {
                    reason,
                    step,
                    participant_id,
                    ..
                } = event
            {
                // Uncertainty in any retained run fences the whole saga id. It
                // cannot be treated as a stale ordinary acknowledgement while
                // a successor is active (or during legacy reconciliation).
                if existing.terminal_kind() == Some(ParticipantTerminalKind::Quarantined) {
                    return Vec::new();
                }
                let context = terminal_context(&existing.last_context);
                let state = self.states.get_mut(&saga_id).expect("existing saga state");
                state.enter_terminal(ParticipantTerminalKind::Quarantined);
                self.latch_terminal(saga_id);
                return vec![SagaChoreographyEvent::SagaQuarantined {
                    context,
                    reason: format!("unresolved quarantine in run {run_started_at}: {reason}")
                        .into(),
                    step: step.clone(),
                    participant_id: participant_id.clone(),
                }];
            }
            if run_started_at < existing.run_started_at_millis {
                tracing::warn!(
                    event = "saga_stale_run_event_ignored",
                    saga_id = %saga_id,
                    event_type = event.event_type(),
                    "ignoring event from an older run of this saga id"
                );
                return Vec::new();
            }
            if run_started_at > existing.run_started_at_millis {
                let existing_terminal = existing.terminal_kind();
                if existing_terminal.is_none()
                    || existing_terminal == Some(ParticipantTerminalKind::Quarantined)
                {
                    // Active or quarantined ownership cannot be reset by a newer
                    // timestamp. Durable fences cover terminal cache eviction.
                    tracing::warn!(
                        event = "saga_newer_run_event_ignored_unresolved",
                        saga_id = %saga_id,
                        event_type = event.event_type(),
                        "ignoring newer-run event while the earlier run is unresolved"
                    );
                    if existing_terminal == Some(ParticipantTerminalKind::Quarantined)
                        && matches!(event, SagaChoreographyEvent::SagaStarted { .. })
                    {
                        // The older quarantined owner stays unresolved; its newer,
                        // already-admitted successor is quarantined visibly rather
                        // than silently ignored (restart or admission race).
                        return vec![SagaChoreographyEvent::SagaQuarantined {
                            context: terminal_context(event.context()),
                            reason: format!(
                                "a newer run started behind unresolved quarantined run {}; reconciliation required",
                                existing.run_started_at_millis
                            )
                            .into(),
                            step: event.context().step_name.clone(),
                            participant_id: TERMINAL_RESOLVER_STEP.into(),
                        }];
                    }
                    return Vec::new();
                }
                self.states.remove(&saga_id);
                self.active_ids.remove(&saga_id);
                self.unlatch_terminal(saga_id);
            }
        }

        // Ignore non-resolver-authored ordinary terminals before allocating state
        // or mutating an active/terminal run.
        if matches!(
            event,
            SagaChoreographyEvent::SagaCompleted { .. } | SagaChoreographyEvent::SagaFailed { .. }
        ) && event.context().step_name.as_ref() != TERMINAL_RESOLVER_STEP
        {
            tracing::warn!(
                event = "saga_non_resolver_terminal_ignored",
                saga_id = %saga_id,
                step_name = event.context().step_name.as_ref(),
                event_type = event.event_type(),
                "ignoring ordinary terminal event not authored by terminal_resolver"
            );
            return Vec::new();
        }

        let is_new_state = !self.states.contains_key(&saga_id);
        let state = self
            .states
            .entry(saga_id)
            .or_insert_with(|| SagaResolutionState::new(event.context(), now_millis));
        if is_new_state {
            self.active_ids.insert(saga_id);
        }

        if let ResolutionPhase::Terminal { kind, had_rollback } = state.phase {
            if matches!(event, SagaChoreographyEvent::SagaQuarantined { .. }) {
                if kind != ParticipantTerminalKind::Quarantined {
                    state.enter_terminal(ParticipantTerminalKind::Quarantined);
                    self.active_ids.remove(&saga_id);
                    self.unlatch_terminal(saga_id);
                }
                return Vec::new();
            }
            // An accepted or irreversible effect can materialise after undo or
            // ordinary failure. Terminal absorption must not hide this obligation.
            if (had_rollback || kind == ParticipantTerminalKind::Failed)
                && kind != ParticipantTerminalKind::Quarantined
            {
                match event {
                    SagaChoreographyEvent::StepCompleted {
                        context,
                        compensation_available: true,
                        ..
                    } if !state.completed_steps.contains(&context.step_name)
                        || (!state.compensable_steps.contains(&context.step_name)
                            && !state
                                .completed_compensation_steps
                                .contains(&context.step_name)) =>
                    {
                        let step = context.step_name.clone();
                        let participant_id = participant_for(state, &step);
                        state.completed_steps.insert(step.clone());
                        state.enter_terminal(ParticipantTerminalKind::Quarantined);
                        self.active_ids.remove(&saga_id);
                        self.unlatch_terminal(saga_id);
                        return vec![SagaChoreographyEvent::SagaQuarantined {
                            context: terminal_context(context),
                            reason: "a compensable effect materialised after rollback resolved"
                                .into(),
                            step,
                            participant_id,
                        }];
                    }
                    SagaChoreographyEvent::StepCompleted {
                        context,
                        compensation_available: false,
                        has_declared_effect: true,
                        ..
                    } if !state.completed_steps.contains(&context.step_name) => {
                        let step = context.step_name.clone();
                        let participant_id = participant_for(state, &step);
                        state.completed_steps.insert(step.clone());
                        state.irreversible_effect_steps.insert(step.clone());
                        state.enter_terminal(ParticipantTerminalKind::Quarantined);
                        self.active_ids.remove(&saga_id);
                        self.unlatch_terminal(saga_id);
                        return vec![SagaChoreographyEvent::SagaQuarantined {
                            context: terminal_context(context),
                            reason: format!(
                                "step={step} completed with an irreversible declared effect after failure/rollback resolved"
                            )
                            .into(),
                            step,
                            participant_id,
                        }];
                    }
                    SagaChoreographyEvent::StepAccepted {
                        context,
                        participant_id,
                        execution_id,
                        compensation_available,
                        ..
                    } if !state.completed_steps.contains(&context.step_name)
                        && !state.failed_steps.contains(&context.step_name)
                        && !state
                            .completed_compensation_steps
                            .contains(&context.step_name)
                        && !state.compensable_steps.contains(&context.step_name)
                        && state
                            .accepted_steps
                            .get(&context.step_name)
                            .is_none_or(|accepted| accepted.execution_id != *execution_id) =>
                    {
                        let step = context.step_name.clone();
                        let participant_id = participant_id.clone();
                        state
                            .accepted_participants
                            .insert(step.clone(), participant_id.clone());
                        state.enter_terminal(ParticipantTerminalKind::Quarantined);
                        self.active_ids.remove(&saga_id);
                        self.unlatch_terminal(saga_id);
                        let reason = if *compensation_available {
                            "an accepted compensable effect arrived after rollback resolved"
                        } else {
                            "an accepted step arrived after rollback resolved"
                        };
                        return vec![SagaChoreographyEvent::SagaQuarantined {
                            context: terminal_context(context),
                            reason: reason.into(),
                            step,
                            participant_id,
                        }];
                    }
                    _ => {}
                }
            }
            warn_if_contradictory_terminal(Some(state), event);
            return Vec::new();
        }

        let mut out = Vec::new();
        let mut made_progress = false;

        match event {
            SagaChoreographyEvent::SagaStarted { .. } => {
                if state.saga_started_seen {
                    return out;
                }
                made_progress = state.started_steps.is_empty()
                    && state.completed_steps.is_empty()
                    && state.failed_steps.is_empty()
                    && state.accepted_steps.is_empty();
                state.saga_started_seen = true;
            }
            SagaChoreographyEvent::StepStarted { context } => {
                let step = &context.step_name;
                let is_new = !state.started_steps.contains(step)
                    && !state.completed_steps.contains(step)
                    && !state.failed_steps.contains(step);
                if !is_new {
                    return out;
                }
                state.started_steps.insert(step.clone());
                made_progress = true;
            }
            SagaChoreographyEvent::StepAccepted {
                context,
                participant_id,
                execution_id,
                deadline_at_millis,
                hard_deadline_at_millis,
                timeouts_enabled,
                timeout_outcome,
                compensation_available,
            } => {
                let step_name = context.step_name.clone();
                state
                    .accepted_participants
                    .entry(step_name.clone())
                    .or_insert_with(|| participant_id.clone());
                if state.rollback_owns(&step_name)
                    || (state.is_rolling_back()
                        && state.completed_compensation_steps.contains(&step_name))
                    || state.completed_steps.contains(&step_name)
                    || state.failed_steps.contains(&step_name)
                {
                    return out;
                }
                state.started_steps.insert(step_name.clone());
                if *compensation_available
                    && !state
                        .compensable_steps
                        .iter()
                        .any(|candidate| candidate == &step_name)
                {
                    state.compensable_steps.push(step_name.clone());
                    if state.is_rolling_back() {
                        // Late owned effect: it joins the remaining rollback.
                        state.last_context = context.clone();
                        state.last_progress_at_millis =
                            state.last_progress_at_millis.max(now_millis);
                        adopt_late_effect(state, &step_name, context, &mut out);
                        return out;
                    }
                }
                match state.accepted_steps.get_mut(&step_name) {
                    Some(prev) if prev.execution_id == *execution_id => {
                        let strictly_extended = *deadline_at_millis > prev.deadline_at_millis;
                        if *deadline_at_millis >= prev.deadline_at_millis {
                            prev.participant_id = participant_id.clone();
                            prev.timeouts_enabled = *timeouts_enabled;
                            prev.timeout_outcome = timeout_outcome.clone();
                        }
                        prev.deadline_at_millis = prev.deadline_at_millis.max(*deadline_at_millis);
                        prev.hard_deadline_at_millis =
                            prev.hard_deadline_at_millis.max(*hard_deadline_at_millis);
                        if !strictly_extended {
                            return out;
                        }
                        made_progress = true;
                    }
                    _ => {
                        state.accepted_steps.insert(
                            step_name,
                            AcceptedStepResolverState {
                                participant_id: participant_id.clone(),
                                execution_id: execution_id.clone(),
                                deadline_at_millis: *deadline_at_millis,
                                hard_deadline_at_millis: *hard_deadline_at_millis,
                                timeouts_enabled: *timeouts_enabled,
                                timeout_outcome: timeout_outcome.clone(),
                            },
                        );
                        made_progress = true;
                    }
                }
            }
            SagaChoreographyEvent::StepCompleted {
                context,
                compensation_available,
                has_declared_effect,
                ..
            } => {
                let step_name = context.step_name.clone();
                if state.rollback_owns(&step_name) {
                    if !*compensation_available && *has_declared_effect {
                        state.accepted_steps.remove(step_name.as_ref());
                        state.completed_steps.insert(step_name.clone());
                        state.irreversible_effect_steps.insert(step_name.clone());
                        state
                            .compensable_steps
                            .retain(|candidate| candidate != &step_name);
                        out.push(SagaChoreographyEvent::SagaQuarantined {
                            context: terminal_context(context),
                            reason: format!(
                                "step={step_name} completed with an irreversible declared effect during rollback"
                            )
                            .into(),
                            step: step_name.clone(),
                            participant_id: participant_for(state, &step_name),
                        });
                        state.enter_terminal(ParticipantTerminalKind::Quarantined);
                    } else if state.completed_steps.insert(step_name) {
                        state.last_context = context.clone();
                        state.last_progress_at_millis =
                            state.last_progress_at_millis.max(now_millis);
                        return out;
                    } else {
                        return out;
                    }
                } else if state.failed_steps.contains(&step_name) {
                    if !*compensation_available && !*has_declared_effect {
                        return out;
                    }
                    let first_completion = !state.completed_steps.contains(&step_name);
                    if !first_completion && !state.is_rolling_back() {
                        return out;
                    }
                    state.accepted_steps.remove(step_name.as_ref());
                    state.started_steps.insert(step_name.clone());
                    state.completed_steps.insert(step_name.clone());
                    made_progress = first_completion;
                    match &state.phase {
                        ResolutionPhase::Forward { .. } => {
                            if *compensation_available
                                && !state.compensable_steps.contains(&step_name)
                            {
                                state.compensable_steps.push(step_name.clone());
                            } else if *has_declared_effect {
                                state.irreversible_effect_steps.insert(step_name.clone());
                            }
                            out.push(SagaChoreographyEvent::SagaQuarantined {
                                context: terminal_context(context),
                                reason: format!(
                                    "step={step_name} completed with effect after reporting failure"
                                )
                                .into(),
                                step: step_name.clone(),
                                participant_id: participant_for(state, &step_name),
                            });
                            state.enter_terminal(ParticipantTerminalKind::Quarantined);
                        }
                        ResolutionPhase::RollingBack { .. } => {
                            if !*compensation_available && *has_declared_effect {
                                if first_completion {
                                    state
                                        .compensable_steps
                                        .retain(|candidate| candidate != &step_name);
                                    state.irreversible_effect_steps.insert(step_name.clone());
                                    out.push(SagaChoreographyEvent::SagaQuarantined {
                                        context: terminal_context(context),
                                        reason: format!(
                                            "step={step_name} completed with an irreversible declared effect after reporting failure during rollback"
                                        )
                                        .into(),
                                        step: step_name.clone(),
                                        participant_id: participant_for(state, &step_name),
                                    });
                                    state.enter_terminal(ParticipantTerminalKind::Quarantined);
                                } else {
                                    return out;
                                }
                            } else if state.completed_compensation_steps.contains(&step_name) {
                                if first_completion {
                                    out.push(SagaChoreographyEvent::SagaQuarantined {
                                        context: terminal_context(context),
                                        reason: format!(
                                            "step={step_name} completed with a compensable effect after its compensation already finished"
                                        )
                                        .into(),
                                        step: step_name.clone(),
                                        participant_id: participant_for(state, &step_name),
                                    });
                                    state.enter_terminal(ParticipantTerminalKind::Quarantined);
                                } else {
                                    return out;
                                }
                            } else if !state.compensable_steps.contains(&step_name) {
                                state.compensable_steps.push(step_name.clone());
                                adopt_late_effect(state, &step_name, context, &mut out);
                            } else if !first_completion {
                                return out;
                            }
                        }
                        ResolutionPhase::Terminal { .. } => return out,
                    }
                } else {
                    let first_completion = !state.completed_steps.contains(&step_name);
                    if !first_completion {
                        return out;
                    }
                    made_progress = true;
                    state.accepted_steps.remove(step_name.as_ref());
                    state.started_steps.insert(step_name.clone());
                    state.completed_steps.insert(step_name.clone());

                    match &state.phase {
                        ResolutionPhase::RollingBack { .. } => {
                            // Rollback is absorbing for forward success.
                            if !*compensation_available {
                                state
                                    .compensable_steps
                                    .retain(|candidate| candidate != &step_name);
                                if *has_declared_effect {
                                    state.irreversible_effect_steps.insert(step_name.clone());
                                    out.push(SagaChoreographyEvent::SagaQuarantined {
                                        context: terminal_context(context),
                                        reason: format!(
                                            "step={step_name} completed with an irreversible declared effect during rollback"
                                        )
                                        .into(),
                                        step: step_name.clone(),
                                        participant_id: participant_for(state, &step_name),
                                    });
                                    state.enter_terminal(ParticipantTerminalKind::Quarantined);
                                }
                            } else if state.completed_compensation_steps.contains(&step_name) {
                                // The effect materialised after its undo already ran.
                                out.push(SagaChoreographyEvent::SagaQuarantined {
                                    context: terminal_context(context),
                                    reason: format!(
                                        "step={step_name} completed with a compensable effect after its compensation already finished"
                                    )
                                    .into(),
                                    step: step_name.clone(),
                                    participant_id: participant_for(state, &step_name),
                                });
                                state.enter_terminal(ParticipantTerminalKind::Quarantined);
                            } else if !state.compensable_steps.contains(&step_name) {
                                state.compensable_steps.push(step_name.clone());
                                adopt_late_effect(state, &step_name, context, &mut out);
                            }
                        }
                        ResolutionPhase::Forward { held_failure } => {
                            if *compensation_available
                                && !state
                                    .compensable_steps
                                    .iter()
                                    .any(|step| step == &step_name)
                            {
                                state.compensable_steps.push(step_name);
                            } else if !*compensation_available {
                                state
                                    .compensable_steps
                                    .retain(|candidate| candidate != &step_name);
                                if *has_declared_effect {
                                    state.irreversible_effect_steps.insert(step_name);
                                }
                            }
                            // A failure of record absorbs later forward success.
                            if held_failure.is_none()
                                && self
                                    .policy
                                    .success_criteria
                                    .is_satisfied(&state.completed_steps)
                            {
                                out.push(SagaChoreographyEvent::SagaCompleted {
                                    context: terminal_context(context),
                                });
                                state.enter_terminal(ParticipantTerminalKind::Completed);
                            }
                        }
                        ResolutionPhase::Terminal { .. } => return out,
                    }
                }
            }
            SagaChoreographyEvent::StepFailed {
                context,
                participant_id,
                error_code,
                error,
                requires_compensation,
            } => {
                made_progress = apply_step_failure(
                    &self.policy,
                    state,
                    StepFailureInput {
                        context,
                        participant_id: participant_id.clone(),
                        error_code: error_code.clone(),
                        error: error.clone(),
                        requires_compensation: *requires_compensation,
                        check_unwinnable_dag: true,
                    },
                    &mut out,
                );
                if !made_progress {
                    return out;
                }
            }
            SagaChoreographyEvent::CompensationStarted { context } => {
                let is_active_owner = matches!(
                    &state.phase,
                    ResolutionPhase::RollingBack { plan, .. } if plan.owns(&context.step_name)
                );
                if !is_active_owner
                    || state
                        .completed_compensation_steps
                        .contains(&context.step_name)
                    || !state
                        .started_compensation_steps
                        .insert(context.step_name.clone())
                {
                    return out;
                }
                made_progress = true;
            }
            SagaChoreographyEvent::CompensationAccepted {
                context,
                participant_id,
                execution_id,
                deadline_at_millis,
                hard_deadline_at_millis,
            } => {
                let is_active_owner = matches!(
                    &state.phase,
                    ResolutionPhase::RollingBack { plan, .. } if plan.is_requested(&context.step_name)
                );
                if !is_active_owner
                    || state
                        .completed_compensation_steps
                        .contains(&context.step_name)
                {
                    return out;
                }
                match state.accepted_compensations.get_mut(&context.step_name) {
                    Some(prev) if prev.execution_id == *execution_id => {
                        let strictly_extended = *deadline_at_millis > prev.deadline_at_millis;
                        if *deadline_at_millis >= prev.deadline_at_millis {
                            prev.participant_id = participant_id.clone();
                        }
                        prev.deadline_at_millis = prev.deadline_at_millis.max(*deadline_at_millis);
                        prev.hard_deadline_at_millis =
                            prev.hard_deadline_at_millis.max(*hard_deadline_at_millis);
                        if !strictly_extended {
                            return out;
                        }
                        made_progress = true;
                    }
                    _ => {
                        state.accepted_compensations.insert(
                            context.step_name.clone(),
                            AcceptedCompensationResolverState {
                                participant_id: participant_id.clone(),
                                execution_id: execution_id.clone(),
                                deadline_at_millis: *deadline_at_millis,
                                hard_deadline_at_millis: *hard_deadline_at_millis,
                            },
                        );
                        made_progress = true;
                    }
                }
            }
            SagaChoreographyEvent::CompensationCompleted { context } => {
                state
                    .accepted_compensations
                    .remove(context.step_name.as_ref());
                let newly_completed = state
                    .completed_compensation_steps
                    .insert(context.step_name.clone());
                if !newly_completed {
                    return out;
                }
                made_progress = true;
                if let ResolutionPhase::RollingBack { plan, .. } = &mut state.phase {
                    plan.requested
                        .retain(|step| step.as_ref() != context.step_name.as_ref());
                    plan.queue
                        .retain(|step| step.as_ref() != context.step_name.as_ref());
                    advance_rollback(state, context, None, None, &mut out);
                }
            }
            SagaChoreographyEvent::CompensationFailed {
                context,
                participant_id,
                error,
                ..
            } => {
                // Even a definitive failed final undo leaves an unreversed effect;
                // it is not authoritative successful resolution of that obligation.
                out.push(SagaChoreographyEvent::SagaQuarantined {
                    context: terminal_context(context),
                    reason: error.clone(),
                    step: context.step_name.clone(),
                    participant_id: participant_id.clone(),
                });
                state.enter_terminal(ParticipantTerminalKind::Quarantined);
            }
            SagaChoreographyEvent::CompensationRequested {
                context,
                failure,
                reason,
                steps_to_compensate,
                ..
            } => {
                let mut changed = false;
                if !state.is_rolling_back() {
                    // Adopt an externally issued request; resolver-known effects
                    // that it does not list stay queued behind it.
                    let primary_failure = state
                        .primary_failure()
                        .cloned()
                        .unwrap_or_else(|| failure.clone());
                    let queue: VecDeque<Box<str>> = state
                        .compensable_steps
                        .iter()
                        .rev()
                        .filter(|step| {
                            !steps_to_compensate.contains(*step)
                                && !state.completed_compensation_steps.contains(*step)
                        })
                        .cloned()
                        .collect();
                    state.phase = ResolutionPhase::RollingBack {
                        failure: primary_failure,
                        plan: RollbackPlan {
                            queue,
                            requested: Vec::new(),
                            reason: reason.clone(),
                            timeout_reason: None,
                        },
                    };
                    changed = true;
                }
                for step in steps_to_compensate {
                    if state.accepted_steps.remove(step.as_ref()).is_some() {
                        changed = true;
                    }
                    if state.completed_compensation_steps.contains(step) {
                        continue;
                    }
                    if let ResolutionPhase::RollingBack { plan, .. } = &mut state.phase {
                        let before_len = plan.queue.len();
                        plan.queue.retain(|queued| queued != step);
                        if plan.queue.len() != before_len {
                            changed = true;
                        }
                        if !plan.requested.contains(step) {
                            plan.requested.push(step.clone());
                            changed = true;
                        }
                    }
                }
                if !changed {
                    return out;
                }
                made_progress = true;
                advance_rollback(state, context, None, None, &mut out);
            }
            SagaChoreographyEvent::SagaCompleted { .. }
            | SagaChoreographyEvent::SagaFailed { .. }
            | SagaChoreographyEvent::SagaQuarantined { .. } => {
                // An authoritative terminal event is absorbing: latch before
                // any timeout evaluation can emit a competing outcome.
                if let Some(kind) = event.terminal_kind() {
                    state.enter_terminal(kind);
                }
            }
        }

        state.last_context = event.context().clone();
        if made_progress {
            state.last_progress_at_millis = state.last_progress_at_millis.max(now_millis);
        }

        if !state.is_terminal() {
            expect_ready_steps(
                &self.policy,
                state,
                event,
                delivered_steps,
                evaluate_timeouts,
            );
            release_settled_failure(state, now_millis, &mut out);

            if evaluate_timeouts && !state.is_terminal() {
                out.extend(timeout_events(&self.policy, state, now_millis));
            }
        }

        if state.is_terminal() {
            self.latch_terminal(saga_id);
        }

        out
    }

    fn poll_timeouts_at(&mut self, now_millis: u64) -> Vec<SagaChoreographyEvent> {
        if self.active_ids.is_empty() {
            return Vec::new();
        }
        let mut active_ids: Vec<SagaId> = self.active_ids.iter().copied().collect();
        active_ids.sort_unstable();

        let mut out = Vec::new();
        let mut newly_latched = Vec::new();
        for saga_id in active_ids {
            let Some(state) = self.states.get_mut(&saga_id) else {
                self.active_ids.remove(&saga_id);
                continue;
            };
            if state.is_terminal() {
                self.active_ids.remove(&saga_id);
                continue;
            }
            out.extend(timeout_events(&self.policy, state, now_millis));
            if state.is_terminal() {
                newly_latched.push(saga_id);
            }
        }
        for saga_id in newly_latched {
            self.latch_terminal(saga_id);
        }
        out
    }

    /// Records a terminal saga in the bounded cache.
    ///
    /// Eviction only bounds resolver memory; it is not a durable replay fence.
    /// Durable terminal fencing is the bus/participant responsibility.
    /// Quarantined runs are never placed in the eviction queue so they remain
    /// live fences until reconciled.
    fn latch_terminal(&mut self, saga_id: SagaId) {
        self.active_ids.remove(&saga_id);
        if self.states.get(&saga_id).is_some_and(|state| {
            state.terminal_kind() == Some(ParticipantTerminalKind::Quarantined)
        }) {
            self.unlatch_terminal(saga_id);
            return;
        }
        if !self.terminal_latched_set.insert(saga_id) {
            return;
        }

        self.terminal_latched_order.push_back(saga_id);
        while self.terminal_latched_order.len() > self.terminal_latch_retention {
            let Some(evicted) = self.terminal_latched_order.pop_front() else {
                break;
            };
            self.terminal_latched_set.remove(&evicted);
            if self.states.get(&evicted).is_some_and(|state| {
                state.terminal_kind() == Some(ParticipantTerminalKind::Quarantined)
            }) {
                continue;
            }
            self.active_ids.remove(&evicted);
            self.states.remove(&evicted);
        }
    }

    fn unlatch_terminal(&mut self, saga_id: SagaId) {
        if self.terminal_latched_set.remove(&saga_id) {
            self.terminal_latched_order.retain(|id| *id != saga_id);
        }
    }
}

struct StepFailureInput<'a> {
    context: &'a SagaContext,
    participant_id: Box<str>,
    error_code: Option<Box<str>>,
    error: Box<str>,
    requires_compensation: bool,
    check_unwinnable_dag: bool,
}

fn apply_step_failure(
    policy: &TerminalPolicy,
    state: &mut SagaResolutionState,
    input: StepFailureInput<'_>,
    out: &mut Vec<SagaChoreographyEvent>,
) -> bool {
    let step_name = &input.context.step_name;
    if state.completed_steps.contains(step_name.as_ref()) {
        let has_prior_effect = state.compensable_steps.contains(step_name)
            || state.irreversible_effect_steps.contains(step_name)
            || state.completed_compensation_steps.contains(step_name);
        if !has_prior_effect && !input.requires_compensation {
            return false;
        }
        let added_compensable = if input.requires_compensation
            && !state.compensable_steps.contains(step_name)
            && !state.completed_compensation_steps.contains(step_name)
            && !state.irreversible_effect_steps.contains(step_name)
        {
            state.compensable_steps.push(step_name.clone());
            true
        } else {
            false
        };
        if state.is_rolling_back()
            && !state.irreversible_effect_steps.contains(step_name)
            && !state.completed_compensation_steps.contains(step_name)
        {
            if added_compensable {
                adopt_late_effect(state, step_name, input.context, out);
            }
            return added_compensable;
        }
        if !state.is_terminal() {
            out.push(SagaChoreographyEvent::SagaQuarantined {
                context: terminal_context(input.context),
                reason: format!(
                    "step={step_name} reported failure after already completing with effect"
                )
                .into(),
                step: step_name.clone(),
                participant_id: input.participant_id,
            });
            state.enter_terminal(ParticipantTerminalKind::Quarantined);
        }
        return true;
    }
    let was_accepted = state.accepted_steps.remove(step_name.as_ref()).is_some();
    state.started_steps.insert(step_name.clone());
    let newly_failed = state.failed_steps.insert(step_name.clone());
    close_definitive_accepted_potential(state, input.context, input.requires_compensation);
    let authorized = policy.failure_authority.is_authorized(step_name.as_ref());
    let upgrades_pending_failure = match &mut state.phase {
        ResolutionPhase::Forward {
            held_failure: Some(held),
        } if held.failure.step_name == *step_name
            && !held.requires_compensation
            && input.requires_compensation =>
        {
            held.requires_compensation = true;
            true
        }
        _ => false,
    };
    let is_secondary_failure = state
        .primary_failure()
        .is_some_and(|failure| failure.step_name != *step_name);
    let mut newly_compensable = false;
    if input.requires_compensation
        && (!authorized || is_secondary_failure || was_accepted || upgrades_pending_failure)
        && !state.compensable_steps.contains(step_name)
        && !state.completed_compensation_steps.contains(step_name)
    {
        state.compensable_steps.push(step_name.clone());
        newly_compensable = true;
        if state.is_rolling_back() {
            adopt_late_effect(state, step_name, input.context, out);
        }
    }
    let should_hold = authorized
        || (input.check_unwinnable_dag
            && is_workflow_unwinnable(policy, &state.failed_steps, &state.completed_steps));
    if should_hold {
        hold_step_failure(
            state,
            input.context,
            input.participant_id,
            input.error_code,
            input.error,
            input.requires_compensation,
        );
    }
    newly_failed || newly_compensable || upgrades_pending_failure
}

fn is_workflow_unwinnable(
    policy: &TerminalPolicy,
    failed_steps: &HashSet<Box<str>>,
    completed_steps: &HashSet<Box<str>>,
) -> bool {
    if policy.workflow_steps.is_empty() {
        return false;
    }
    let live: HashSet<Box<str>> = policy
        .workflow_steps
        .iter()
        .filter(|step| {
            !failed_steps.contains(step.step_name) || completed_steps.contains(step.step_name)
        })
        .map(|step| Box::from(step.step_name))
        .collect();
    !crate::workflow_contract::workflow_satisfiable(
        &policy.workflow_steps,
        &policy.success_criteria,
        &live,
    )
}

fn participant_for(state: &SagaResolutionState, step: &str) -> Box<str> {
    state
        .accepted_participants
        .get(step)
        .cloned()
        .unwrap_or_else(|| "unknown".into())
}

/// Queues a late owned effect at the front of the remaining rollback (it
/// completed last, so it is undone first) and issues it if nothing is in flight.
fn adopt_late_effect(
    state: &mut SagaResolutionState,
    step: &str,
    context: &SagaContext,
    out: &mut Vec<SagaChoreographyEvent>,
) {
    state.accepted_steps.remove(step);
    if let ResolutionPhase::RollingBack { plan, .. } = &mut state.phase
        && !plan.owns(step)
    {
        plan.queue.push_front(step.into());
    }
    advance_rollback(state, context, None, None, out);
}

/// Issues the next singleton undo request, or resolves the saga when the plan
/// is exhausted. Never issues a request while one is still outstanding.
fn advance_rollback(
    state: &mut SagaResolutionState,
    context: &SagaContext,
    timestamp_override: Option<u64>,
    quarantine_prefix: Option<&str>,
    out: &mut Vec<SagaChoreographyEvent>,
) {
    let ResolutionPhase::RollingBack { failure, plan } = &mut state.phase else {
        return;
    };
    if !plan.requested.is_empty() {
        return;
    }
    if let Some(step) = plan.queue.pop_front() {
        plan.requested.push(step.clone());
        out.push(SagaChoreographyEvent::CompensationRequested {
            context: make_terminal_context(context, timestamp_override),
            failed_step: failure.step_name.clone(),
            reason: plan.reason.clone(),
            failure: failure.clone(),
            steps_to_compensate: vec![step],
        });
        return;
    }
    let reason = plan.reason.clone();
    let timeout_reason = plan.timeout_reason.clone();
    let failure = failure.clone();
    let uncertain = uncertain_steps(state);
    let q_prefix = match quarantine_prefix {
        Some(tp) => format!("{tp}; {reason}"),
        None => reason.to_string(),
    };
    if !state.irreversible_effect_steps.is_empty() {
        quarantine_irreversible(
            state,
            make_terminal_context(context, timestamp_override),
            &q_prefix,
            &uncertain,
            out,
        );
        return;
    }
    if !uncertain.is_empty() {
        // Known effects are undone, but unresolved forward work may still
        // hold an effect: never resolve this as an ordinary failure.
        quarantine_uncertain(
            state,
            make_terminal_context(context, timestamp_override),
            &uncertain,
            &q_prefix,
            out,
        );
        return;
    }
    let (final_reason, final_failure) = match timeout_reason {
        Some(tr) => (tr, None),
        None => (
            format!(
                "compensation finished after failure at step={}",
                failure.step_name
            )
            .into(),
            Some(failure),
        ),
    };
    out.push(SagaChoreographyEvent::SagaFailed {
        context: make_terminal_context(context, timestamp_override),
        reason: final_reason,
        failure: final_failure,
    });
    state.enter_terminal(ParticipantTerminalKind::Failed);
}

/// Starts the rollback phase for `failure` over every known compensable effect,
/// renewing timeout anchors so rollback receives its own budget.
fn begin_rollback(
    state: &mut SagaResolutionState,
    failure: SagaFailureDetails,
    reason: Box<str>,
    timeout_reason: Option<Box<str>>,
    now_millis: u64,
) {
    let queue: VecDeque<Box<str>> = state
        .compensable_steps
        .iter()
        .rev()
        .filter(|step| !state.completed_compensation_steps.contains(*step))
        .cloned()
        .collect();
    for step in &queue {
        state.accepted_steps.remove(step.as_ref());
    }
    state.overall_anchor_millis = now_millis;
    state.last_progress_at_millis = state.last_progress_at_millis.max(now_millis);
    state.phase = ResolutionPhase::RollingBack {
        failure,
        plan: RollbackPlan {
            queue,
            requested: Vec::new(),
            reason,
            timeout_reason,
        },
    };
}

fn warn_if_contradictory_terminal(
    state: Option<&SagaResolutionState>,
    event: &SagaChoreographyEvent,
) {
    if !event.is_terminal() {
        return;
    }
    let Some(latched) = state.and_then(SagaResolutionState::terminal_kind) else {
        return;
    };
    if Some(latched) != event.terminal_kind() {
        tracing::warn!(
            event = "saga_contradictory_terminal_ignored",
            saga_id = %event.context().saga_id,
            latched = ?latched,
            incoming = event.event_type(),
            "ignoring contradictory terminal event after terminal latch"
        );
    }
}

fn same_run_identity(left: &SagaContext, right: &SagaContext) -> bool {
    left.saga_id == right.saga_id
        && left.saga_type == right.saga_type
        && left.saga_started_at_millis == right.saga_started_at_millis
}

fn resolver_output_matches(
    expected: &SagaChoreographyEvent,
    observed: &SagaChoreographyEvent,
) -> bool {
    if expected == observed {
        return true;
    }
    match (expected, observed) {
        (
            SagaChoreographyEvent::SagaCompleted { context: left },
            SagaChoreographyEvent::SagaCompleted { context: right },
        ) => same_run_identity(left, right),
        (
            SagaChoreographyEvent::SagaFailed {
                context: left_context,
                reason: left_reason,
                failure: left_failure,
            },
            SagaChoreographyEvent::SagaFailed {
                context: right_context,
                reason: right_reason,
                failure: right_failure,
            },
        ) => {
            same_run_identity(left_context, right_context)
                && left_reason == right_reason
                && left_failure == right_failure
        }
        (
            SagaChoreographyEvent::SagaQuarantined {
                context: left_context,
                reason: left_reason,
                step: left_step,
                participant_id: left_participant,
            },
            SagaChoreographyEvent::SagaQuarantined {
                context: right_context,
                reason: right_reason,
                step: right_step,
                participant_id: right_participant,
            },
        ) => {
            same_run_identity(left_context, right_context)
                && left_reason == right_reason
                && left_step == right_step
                && left_participant == right_participant
        }
        (
            SagaChoreographyEvent::CompensationRequested {
                context: left_context,
                failed_step: left_failed_step,
                reason: left_reason,
                failure: left_failure,
                steps_to_compensate: left_steps,
            },
            SagaChoreographyEvent::CompensationRequested {
                context: right_context,
                failed_step: right_failed_step,
                reason: right_reason,
                failure: right_failure,
                steps_to_compensate: right_steps,
            },
        ) => {
            same_run_identity(left_context, right_context)
                && left_failed_step == right_failed_step
                && left_reason == right_reason
                && left_failure == right_failure
                && left_steps == right_steps
        }
        (
            SagaChoreographyEvent::StepFailed {
                context: left_context,
                participant_id: left_participant,
                error_code: left_code,
                error: left_error,
                requires_compensation: left_requires,
            },
            SagaChoreographyEvent::StepFailed {
                context: right_context,
                participant_id: right_participant,
                error_code: right_code,
                error: right_error,
                requires_compensation: right_requires,
            },
        ) => {
            same_run_identity(left_context, right_context)
                && left_context.step_name == right_context.step_name
                && left_participant == right_participant
                && left_code == right_code
                && left_error == right_error
                && left_requires == right_requires
        }
        _ => false,
    }
}

fn read_terminal_latch_retention_env() -> usize {
    match std::env::var("SAGA_TERMINAL_LATCH_RETENTION") {
        Ok(raw) => match raw.parse::<usize>() {
            Ok(parsed) if parsed > 0 => parsed,
            _ => DEFAULT_TERMINAL_LATCH_RETENTION,
        },
        Err(_) => DEFAULT_TERMINAL_LATCH_RETENTION,
    }
}

fn terminal_context(context: &SagaContext) -> SagaContext {
    context.next_step(TERMINAL_RESOLVER_STEP.into())
}

fn make_terminal_context(context: &SagaContext, timestamp_override: Option<u64>) -> SagaContext {
    let mut next = terminal_context(context);
    if let Some(ts) = timestamp_override {
        next.event_timestamp_millis = ts;
    }
    next
}

fn terminal_context_at(context: &SagaContext, now_millis: u64) -> SagaContext {
    make_terminal_context(context, Some(now_millis))
}

fn collect_expired_accepted<T: Clone>(
    entries: &HashMap<Box<str>, T>,
    now_millis: u64,
    deadlines: impl Fn(&T) -> Option<(u64, u64)>,
) -> Vec<(u64, Box<str>, T, bool)> {
    let mut expired: Vec<_> = entries
        .iter()
        .filter_map(|(step_name, accepted)| {
            let (deadline_at_millis, hard_deadline_at_millis) = deadlines(accepted)?;
            if now_millis > hard_deadline_at_millis {
                Some((
                    hard_deadline_at_millis,
                    step_name.clone(),
                    accepted.clone(),
                    true,
                ))
            } else if now_millis > deadline_at_millis {
                Some((
                    deadline_at_millis,
                    step_name.clone(),
                    accepted.clone(),
                    false,
                ))
            } else {
                None
            }
        })
        .collect();
    expired.sort_unstable_by(|(ld, ls, _, _), (rd, rs, _, _)| ld.cmp(rd).then_with(|| ls.cmp(rs)));
    expired
}

fn timeout_kind_label(hard_timeout: bool) -> &'static str {
    if hard_timeout { "hard" } else { "idle" }
}

fn timeout_events(
    policy: &TerminalPolicy,
    state: &mut SagaResolutionState,
    now_millis: u64,
) -> Vec<SagaChoreographyEvent> {
    if let Some(event) = accepted_compensation_timeout_event(state, now_millis) {
        state.enter_terminal(ParticipantTerminalKind::Quarantined);
        return vec![event];
    }
    if let Some(events) = accepted_step_timeout_events(policy, state, now_millis) {
        return events;
    }
    if !state.accepted_compensations.is_empty() {
        if let Some(event) = accepted_compensation_overall_timeout_event(policy, state, now_millis)
        {
            state.enter_terminal(ParticipantTerminalKind::Quarantined);
            return vec![event];
        }
        return Vec::new();
    }
    resolve_generic_timeout(policy, state, now_millis)
}

fn accepted_compensation_overall_timeout_event(
    policy: &TerminalPolicy,
    state: &SagaResolutionState,
    now_millis: u64,
) -> Option<SagaChoreographyEvent> {
    let overall_timeout_ms = duration_millis_sat(policy.overall_timeout);
    if now_millis.saturating_sub(state.overall_anchor_millis) <= overall_timeout_ms {
        return None;
    }
    let (step_name, accepted) = state
        .accepted_compensations
        .iter()
        .min_by(|(left, _), (right, _)| left.cmp(right))?;
    Some(SagaChoreographyEvent::SagaQuarantined {
        context: terminal_context_at(&state.last_context, now_millis),
        reason: format!(
            "overall_timeout after {overall_timeout_ms}ms with unresolved accepted compensation: step={} execution_id={} policy={}",
            step_name, accepted.execution_id, policy.policy_id
        )
        .into(),
        step: step_name.clone(),
        participant_id: accepted.participant_id.clone(),
    })
}

fn accepted_compensation_timeout_event(
    state: &mut SagaResolutionState,
    now_millis: u64,
) -> Option<SagaChoreographyEvent> {
    let (_, step_name, accepted, hard_timeout) =
        collect_expired_accepted(&state.accepted_compensations, now_millis, |accepted| {
            Some((
                accepted.deadline_at_millis,
                accepted.hard_deadline_at_millis,
            ))
        })
        .into_iter()
        .next()?;
    let timeout_kind = timeout_kind_label(hard_timeout);
    state.accepted_compensations.remove(step_name.as_ref());
    Some(SagaChoreographyEvent::SagaQuarantined {
        context: terminal_context_at(&state.last_context, now_millis),
        reason: format!(
            "accepted compensation {timeout_kind} timeout: step={} execution_id={} deadline_at_millis={} hard_deadline_at_millis={}",
            step_name,
            accepted.execution_id,
            accepted.deadline_at_millis,
            accepted.hard_deadline_at_millis
        )
        .into(),
        step: step_name,
        participant_id: accepted.participant_id,
    })
}

fn accepted_step_timeout_events(
    policy: &TerminalPolicy,
    state: &mut SagaResolutionState,
    now_millis: u64,
) -> Option<Vec<SagaChoreographyEvent>> {
    let expired = collect_expired_accepted(&state.accepted_steps, now_millis, |accepted| {
        accepted.timeouts_enabled.then_some((
            accepted.deadline_at_millis,
            accepted.hard_deadline_at_millis,
        ))
    });
    if expired.is_empty() {
        return None;
    }

    let mut timeout_events = Vec::new();
    for (_, step_name, accepted, hard_timeout) in expired {
        let timeout_kind = timeout_kind_label(hard_timeout);
        let mut context = state.last_context.next_step(step_name.clone());
        context.event_timestamp_millis = now_millis;
        let reason: Box<str> = format!(
            "accepted step {timeout_kind} timeout: step={} execution_id={} deadline_at_millis={} hard_deadline_at_millis={}",
            step_name,
            accepted.execution_id,
            accepted.deadline_at_millis,
            accepted.hard_deadline_at_millis
        )
        .into();

        match accepted.timeout_outcome {
            AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation,
            } => {
                // Publish the authoritative per-step disposition first. Participants
                // must durably close matching accepted work before a later ordinary
                // failure reaches their terminal handling; SagaFailed alone cannot
                // prove a remote execution ended safely.
                timeout_events.push(SagaChoreographyEvent::StepFailed {
                    context: context.clone(),
                    participant_id: accepted.participant_id.clone(),
                    error_code: Some(timeout_kind.into()),
                    error: reason.clone(),
                    requires_compensation,
                });
                // Leave `accepted_steps` intact until `apply_step_failure` removes it
                // so `was_accepted` is observed accurately.
                apply_step_failure(
                    policy,
                    state,
                    StepFailureInput {
                        context: &context,
                        participant_id: accepted.participant_id,
                        error_code: Some(timeout_kind.into()),
                        error: reason,
                        requires_compensation,
                        check_unwinnable_dag: false,
                    },
                    &mut timeout_events,
                );
            }
            AcceptedStepTimeoutOutcome::QuarantineSaga => {
                state.accepted_steps.remove(step_name.as_ref());
                state.enter_terminal(ParticipantTerminalKind::Quarantined);
                timeout_events.push(SagaChoreographyEvent::SagaQuarantined {
                    context: terminal_context_at(&state.last_context, now_millis),
                    reason,
                    step: step_name,
                    participant_id: accepted.participant_id,
                });
                return Some(timeout_events);
            }
        }
    }
    release_settled_failure(state, now_millis, &mut timeout_events);
    Some(timeout_events)
}

/// A step's authoritative safe disposition is independent of whether that step
/// is authorized to fail the entire saga. It closes only potential accepted work.
fn close_definitive_accepted_potential(
    state: &mut SagaResolutionState,
    context: &SagaContext,
    requires_compensation: bool,
) {
    if requires_compensation
        || !state.accepted_participants.contains_key(&context.step_name)
        || state.completed_steps.contains(&context.step_name)
    {
        return;
    }
    let step = context.step_name.as_ref();
    if let ResolutionPhase::RollingBack { plan, .. } = &mut state.phase {
        // Requested (or accepted) undo stays owned until acknowledged.
        if plan.is_requested(step) {
            return;
        }
        // Queued but never requested: only a potential obligation, drop it.
        plan.queue.retain(|s| s.as_ref() != step);
    }
    state
        .compensable_steps
        .retain(|candidate| candidate.as_ref() != step);
}

/// Records the first authorized (or DAG-fatal) failure. It does not decide the
/// saga yet: see [`release_settled_failure`]. A later failure never replaces it,
/// and a failure during rollback cannot re-plan or bypass the undo obligations.
fn hold_step_failure(
    state: &mut SagaResolutionState,
    context: &SagaContext,
    participant_id: Box<str>,
    error_code: Option<Box<str>>,
    error: Box<str>,
    requires_compensation: bool,
) {
    let ResolutionPhase::Forward { held_failure } = &mut state.phase else {
        return;
    };
    if held_failure.is_some() {
        return;
    }
    let failure = SagaFailureDetails {
        step_name: context.step_name.clone(),
        participant_id,
        error_code,
        error_message: error,
        at_millis: context.event_timestamp_millis,
    };
    *held_failure = Some(HeldFailure {
        failure,
        context: context.clone(),
        requires_compensation,
    });
}

/// Marks steps that received `event` as their last missing trigger.
fn expect_ready_steps(
    policy: &TerminalPolicy,
    state: &mut SagaResolutionState,
    event: &SagaChoreographyEvent,
    delivered_steps: &HashSet<Box<str>>,
    record_live_expected: bool,
) {
    let trigger = match event {
        SagaChoreographyEvent::SagaStarted { .. } => None,
        SagaChoreographyEvent::StepCompleted { context, .. } => Some(context.step_name.as_ref()),
        _ => return,
    };
    for step in policy.workflow_steps.iter() {
        let triggered = match trigger {
            None => step.depends_on.is_on_saga_start(),
            Some(completed) => step.depends_on.is_satisfied_by(completed),
        };
        if triggered
            && delivered_steps.contains(step.step_name)
            && missing_dependencies(step.depends_on, &state.completed_steps).is_empty()
        {
            let step_name: Box<str> = step.step_name.into();
            if record_live_expected
                && let Some(live_expected) = state.restored_live_expected.as_mut()
            {
                live_expected.insert(step_name.clone());
            }
            state.expected_steps.insert(step_name);
        }
    }
}

/// Forward work that can still settle by itself: steps about to run, and steps
/// started or accepted without a result. Accepted work that can already be undone
/// is excluded: rollback resolves it without waiting for the remote result.
fn has_unsettled_work(state: &SagaResolutionState) -> bool {
    state.expected_steps.iter().any(|step| {
        !state.started_steps.contains(step)
            && !state.completed_steps.contains(step)
            && !state.failed_steps.contains(step)
    }) || uncertain_steps(state).iter().any(|step| {
        !(state.accepted_steps.contains_key(step) && state.compensable_steps.contains(step))
    })
}

/// Lets a held failure decide the saga once no forward work is in flight, so a
/// running sibling's effect is undone rather than stranded, and dependents are
/// undone before what they depend on.
fn release_settled_failure(
    state: &mut SagaResolutionState,
    now_millis: u64,
    out: &mut Vec<SagaChoreographyEvent>,
) {
    if matches!(
        state.phase,
        ResolutionPhase::Forward {
            held_failure: Some(_)
        }
    ) && !has_unsettled_work(state)
    {
        release_held_failure(state, now_millis, None, None, out);
    }
}

fn release_held_failure(
    state: &mut SagaResolutionState,
    rollback_anchor_millis: u64,
    timestamp_override: Option<u64>,
    quarantine_prefix: Option<&str>,
    out: &mut Vec<SagaChoreographyEvent>,
) {
    let ResolutionPhase::Forward { held_failure } = &mut state.phase else {
        return;
    };
    let Some(HeldFailure {
        failure,
        context,
        requires_compensation,
    }) = held_failure.take()
    else {
        return;
    };
    let error = failure.error_message.clone();
    // A non-compensating failure still cannot hide effects the resolver knows
    // about, so any known reversible effect starts the ordinary rollback first
    // (any irreversible effects will quarantine once reversible undos drain).
    if has_pending_effects(state) {
        begin_rollback(state, failure, error, None, rollback_anchor_millis);
        advance_rollback(state, &context, timestamp_override, quarantine_prefix, out);
    } else {
        let reason = if requires_compensation {
            "step failed and no compensations were pending".into()
        } else {
            error
        };
        resolve_without_undo(
            state,
            &context,
            timestamp_override,
            quarantine_prefix,
            reason,
            failure,
            out,
        );
    }
}

fn has_pending_effects(state: &SagaResolutionState) -> bool {
    state
        .compensable_steps
        .iter()
        .any(|step| !state.completed_compensation_steps.contains(step))
}

/// Forward work whose outcome is unknown: started, accepted or acked but
/// neither completed, failed nor undone. It may still materialise an effect, so no
/// ordinary terminal may be issued while any remains. Sorted for determinism.
fn uncertain_steps(state: &SagaResolutionState) -> Vec<Box<str>> {
    let resolved_failure = state
        .primary_failure()
        .map(|failure| failure.step_name.as_ref());
    let mut steps: Vec<Box<str>> = state
        .started_steps
        .iter()
        .chain(state.accepted_steps.keys())
        .filter(|step| {
            !state.completed_steps.contains(*step)
                && !state.failed_steps.contains(*step)
                // An undone accepted effect is resolved; a later completion
                // is escalated by the terminal-absorption path.
                && !state.completed_compensation_steps.contains(*step)
                && Some(step.as_ref()) != resolved_failure
                && step.as_ref() != TERMINAL_RESOLVER_STEP
        })
        .cloned()
        .collect();
    steps.sort_unstable();
    steps.dedup();
    steps
}

/// Quarantine for irreversible declared effects, keeping sorted evidence.
fn quarantine_irreversible(
    state: &mut SagaResolutionState,
    context: SagaContext,
    prefix: &str,
    uncertain: &[Box<str>],
    out: &mut Vec<SagaChoreographyEvent>,
) {
    let mut irreversible: Vec<Box<str>> = state.irreversible_effect_steps.iter().cloned().collect();
    irreversible.sort_unstable();
    let step = irreversible
        .first()
        .cloned()
        .unwrap_or_else(|| TERMINAL_RESOLVER_STEP.into());
    let participant_id = participant_for(state, &step);
    let reason = if uncertain.is_empty() {
        format!(
            "{prefix}: irreversible declared effect cannot be compensated after failure: steps={}",
            irreversible.join(",")
        )
    } else {
        format!(
            "{prefix}: irreversible declared effect cannot be compensated after failure: steps={}; unresolved forward work: steps={}",
            irreversible.join(","),
            uncertain.join(",")
        )
    };
    out.push(SagaChoreographyEvent::SagaQuarantined {
        context,
        reason: reason.into(),
        step,
        participant_id,
    });
    state.enter_terminal(ParticipantTerminalKind::Quarantined);
}

/// Quarantine for unresolved forward work, keeping the evidence in the event.
fn quarantine_uncertain(
    state: &mut SagaResolutionState,
    context: SagaContext,
    uncertain: &[Box<str>],
    prefix: &str,
    out: &mut Vec<SagaChoreographyEvent>,
) {
    let step = uncertain
        .first()
        .cloned()
        .unwrap_or_else(|| TERMINAL_RESOLVER_STEP.into());
    let participant_id = participant_for(state, &step);
    out.push(SagaChoreographyEvent::SagaQuarantined {
        context,
        reason: format!(
            "{prefix} with unresolved forward work: steps={}",
            uncertain.join(",")
        )
        .into(),
        step,
        participant_id,
    });
    state.enter_terminal(ParticipantTerminalKind::Quarantined);
}

/// Ordinary failure when no reversible undo is owed, unless irreversible effects
/// exist or forward work is unresolved.
fn resolve_without_undo(
    state: &mut SagaResolutionState,
    context: &SagaContext,
    timestamp_override: Option<u64>,
    quarantine_prefix: Option<&str>,
    reason: Box<str>,
    failure: SagaFailureDetails,
    out: &mut Vec<SagaChoreographyEvent>,
) {
    let uncertain = uncertain_steps(state);
    let term_ctx = make_terminal_context(context, timestamp_override);
    let q_prefix = match quarantine_prefix {
        Some(tp) => format!("{tp}; {reason}"),
        None => reason.to_string(),
    };
    if !state.irreversible_effect_steps.is_empty() {
        quarantine_irreversible(state, term_ctx, &q_prefix, &uncertain, out);
    } else if !uncertain.is_empty() {
        quarantine_uncertain(state, term_ctx, &uncertain, &q_prefix, out);
    } else {
        out.push(SagaChoreographyEvent::SagaFailed {
            context: term_ctx,
            reason,
            failure: Some(failure),
        });
        state.enter_terminal(ParticipantTerminalKind::Failed);
    }
}

#[derive(Debug)]
struct TimeoutDiagnostics {
    missing_steps: String,
    ready_not_started: String,
    started_not_completed: String,
    blocked_steps: String,
    completed_steps: String,
    started_steps: String,
    failed_steps: String,
}

impl TimeoutDiagnostics {
    fn reason(&self, timeout_prefix: String, policy_id: &str) -> String {
        let mut parts = vec![timeout_prefix];
        push_non_empty(&mut parts, "missing_steps", &self.missing_steps);
        push_non_empty(&mut parts, "ready_not_started", &self.ready_not_started);
        push_non_empty(
            &mut parts,
            "started_not_completed",
            &self.started_not_completed,
        );
        push_non_empty(&mut parts, "blocked_steps", &self.blocked_steps);
        push_non_empty(&mut parts, "completed_steps", &self.completed_steps);
        push_non_empty(&mut parts, "started_steps", &self.started_steps);
        push_non_empty(&mut parts, "failed_steps", &self.failed_steps);
        parts.push(format!("policy={policy_id}"));
        parts.join(" ")
    }
}

fn push_non_empty(parts: &mut Vec<String>, key: &str, value: &str) {
    if !value.is_empty() {
        parts.push(format!("{key}={value}"));
    }
}

fn sorted_set_values(values: &HashSet<Box<str>>) -> String {
    let mut sorted = values
        .iter()
        .map(|value| value.as_ref())
        .collect::<Vec<_>>();
    sorted.sort_unstable();
    sorted.join(",")
}

fn step_label(step: &SagaWorkflowStepContract) -> String {
    format!("{}({})", step.step_name, step.participant_id)
}

fn missing_dependencies(
    depends_on: DependencySpec,
    completed_steps: &HashSet<Box<str>>,
) -> Vec<&'static str> {
    match depends_on {
        DependencySpec::OnSagaStart => Vec::new(),
        DependencySpec::After(step) => {
            if completed_steps.contains(step) {
                Vec::new()
            } else {
                vec![step]
            }
        }
        DependencySpec::AnyOf(steps) => {
            if steps.iter().any(|step| completed_steps.contains(*step)) {
                Vec::new()
            } else {
                steps.to_vec()
            }
        }
        DependencySpec::AllOf(steps) => steps
            .iter()
            .filter(|step| !completed_steps.contains(**step))
            .copied()
            .collect(),
    }
}

fn collect_step_blockers(
    step_name: &str,
    by_step: &HashMap<&'static str, &SagaWorkflowStepContract>,
    state: &SagaResolutionState,
    ready_not_started: &mut Vec<String>,
    started_not_completed: &mut Vec<String>,
    blocked_steps: &mut Vec<String>,
    visited: &mut HashSet<Box<str>>,
) {
    if state.completed_steps.contains(step_name) || state.failed_steps.contains(step_name) {
        return;
    }
    if !visited.insert(step_name.into()) {
        return;
    }

    let Some(step) = by_step.get(step_name) else {
        ready_not_started.push(step_name.to_string());
        return;
    };

    if state.started_steps.contains(step_name) {
        started_not_completed.push(step_label(step));
        return;
    }

    let missing_deps = missing_dependencies(step.depends_on, &state.completed_steps);
    if missing_deps.is_empty() {
        ready_not_started.push(step_label(step));
        return;
    }

    blocked_steps.push(format!("{}<-{}", step_label(step), missing_deps.join("+")));
    for dependency in crate::workflow_contract::dependency_steps(step.depends_on) {
        collect_step_blockers(
            dependency,
            by_step,
            state,
            ready_not_started,
            started_not_completed,
            blocked_steps,
            visited,
        );
    }
}

fn timeout_diagnostics(policy: &TerminalPolicy, state: &SagaResolutionState) -> TimeoutDiagnostics {
    let mut missing = policy
        .success_criteria
        .missing_required_steps(&state.completed_steps)
        .iter()
        .map(|step| step.to_string())
        .collect::<Vec<_>>();
    missing.sort_unstable();

    let mut by_step: HashMap<&'static str, &SagaWorkflowStepContract> = HashMap::new();
    for step in policy.workflow_steps.iter() {
        by_step.insert(step.step_name, step);
    }

    let mut ready_not_started = Vec::new();
    let mut started_not_completed = Vec::new();
    let mut blocked_steps = Vec::new();
    let mut visited = HashSet::new();
    for step in &missing {
        collect_step_blockers(
            step,
            &by_step,
            state,
            &mut ready_not_started,
            &mut started_not_completed,
            &mut blocked_steps,
            &mut visited,
        );
    }

    ready_not_started.sort_unstable();
    ready_not_started.dedup();
    started_not_completed.sort_unstable();
    started_not_completed.dedup();
    blocked_steps.sort_unstable();
    blocked_steps.dedup();

    TimeoutDiagnostics {
        missing_steps: missing.join(","),
        ready_not_started: ready_not_started.join(","),
        started_not_completed: started_not_completed.join(","),
        blocked_steps: blocked_steps.join(","),
        completed_steps: sorted_set_values(&state.completed_steps),
        started_steps: sorted_set_values(&state.started_steps),
        failed_steps: sorted_set_values(&state.failed_steps),
    }
}

fn emit_timeout_diagnostic(
    policy: &TerminalPolicy,
    state: &SagaResolutionState,
    timeout_kind: &str,
    diagnostic: &TimeoutDiagnostics,
) {
    tracing::error!(
        target: "core::saga",
        event = "saga_terminal_timeout_diagnostic",
        saga_type = policy.saga_type.as_ref(),
        saga_id = state.last_context.saga_id.get(),
        policy = policy.policy_id.as_ref(),
        timeout_kind,
        missing_steps = diagnostic.missing_steps.as_str(),
        ready_not_started = diagnostic.ready_not_started.as_str(),
        started_not_completed = diagnostic.started_not_completed.as_str(),
        blocked_steps = diagnostic.blocked_steps.as_str(),
        completed_steps = diagnostic.completed_steps.as_str(),
        started_steps = diagnostic.started_steps.as_str(),
        failed_steps = diagnostic.failed_steps.as_str(),
        last_step = state.last_context.step_name.as_ref()
    );
}

/// Forward overall/stalled expiry: `(kind, reason prefix)` when a budget is spent.
fn expired_budget(
    policy: &TerminalPolicy,
    state: &SagaResolutionState,
    now_millis: u64,
) -> Option<(&'static str, String)> {
    let elapsed_ms = now_millis.saturating_sub(state.overall_anchor_millis);
    let overall_timeout_ms = duration_millis_sat(policy.overall_timeout);
    if elapsed_ms > overall_timeout_ms {
        return Some((
            "overall_timeout",
            format!("overall_timeout after {overall_timeout_ms}ms"),
        ));
    }

    let stalled_ms = now_millis.saturating_sub(state.last_progress_at_millis);
    let stalled_timeout_ms = duration_millis_sat(policy.stalled_timeout);
    if stalled_ms > stalled_timeout_ms {
        return Some((
            "stalled_timeout",
            format!("stalled_timeout after {stalled_timeout_ms}ms without progress"),
        ));
    }
    None
}

/// Generic overall/stalled timeout handling:
/// - unresolved rollback: quarantine (evidence kept, no ordinary failure);
/// - failure still waiting for in-flight work: decide it now;
/// - known compensable effects: start rollback (undo phase gets its own budgets);
/// - irreversible effects or uncertain forward work: quarantine;
/// - otherwise: plain failure.
fn resolve_generic_timeout(
    policy: &TerminalPolicy,
    state: &mut SagaResolutionState,
    now_millis: u64,
) -> Vec<SagaChoreographyEvent> {
    let Some((kind, prefix)) = expired_budget(policy, state, now_millis) else {
        return Vec::new();
    };
    let diagnostic = timeout_diagnostics(policy, state);
    emit_timeout_diagnostic(policy, state, kind, &diagnostic);
    let reason: Box<str> = diagnostic.reason(prefix, &policy.policy_id).into();
    let context = terminal_context_at(&state.last_context, now_millis);

    if let ResolutionPhase::RollingBack { plan, .. } = &state.phase {
        let step = plan
            .requested
            .first()
            .or_else(|| plan.queue.front())
            .cloned()
            .unwrap_or_else(|| TERMINAL_RESOLVER_STEP.into());
        let participant_id = state
            .accepted_compensations
            .get(&step)
            .map(|accepted| accepted.participant_id.clone())
            .or_else(|| state.accepted_participants.get(&step).cloned())
            .unwrap_or_else(|| TERMINAL_RESOLVER_STEP.into());
        state.enter_terminal(ParticipantTerminalKind::Quarantined);
        return vec![SagaChoreographyEvent::SagaQuarantined {
            context,
            reason: format!("{reason} with unresolved rollback").into(),
            step,
            participant_id,
        }];
    }

    if matches!(
        state.phase,
        ResolutionPhase::Forward {
            held_failure: Some(_)
        }
    ) {
        // In-flight work never settled. Undo the known effects now; whatever is
        // still irreversible or unresolved afterwards quarantines. Undo gets its own budgets.
        state.overall_anchor_millis = now_millis;
        state.last_progress_at_millis = state.last_progress_at_millis.max(now_millis);
        let mut out = Vec::new();
        release_held_failure(
            state,
            now_millis,
            Some(now_millis),
            Some(reason.as_ref()),
            &mut out,
        );
        return out;
    }

    if has_pending_effects(state) {
        let failure = SagaFailureDetails {
            step_name: TERMINAL_RESOLVER_STEP.into(),
            participant_id: TERMINAL_RESOLVER_STEP.into(),
            error_code: Some(kind.into()),
            error_message: reason.clone(),
            at_millis: now_millis,
        };
        begin_rollback(state, failure, reason.clone(), Some(reason), now_millis);
        let mut out = Vec::new();
        let last = state.last_context.clone();
        advance_rollback(state, &last, Some(now_millis), None, &mut out);
        return out;
    }

    let uncertain = uncertain_steps(state);
    let mut out = Vec::new();
    if !state.irreversible_effect_steps.is_empty() {
        quarantine_irreversible(state, context, &reason, &uncertain, &mut out);
    } else if !uncertain.is_empty() {
        quarantine_uncertain(state, context, &uncertain, &reason, &mut out);
    } else {
        state.enter_terminal(ParticipantTerminalKind::Failed);
        out.push(SagaChoreographyEvent::SagaFailed {
            context,
            reason,
            failure: None,
        });
    }
    out
}

#[cfg(test)]
mod tests;
