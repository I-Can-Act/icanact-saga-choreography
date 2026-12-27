use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::time::Duration;

use crate::{
    AcceptedStepTimeoutOutcome, DependencySpec, ParticipantTerminalKind, SagaChoreographyEvent,
    SagaContext, SagaFailureDetails, SagaId, SagaWorkflowStepContract, StepExecutionId,
};

#[cfg(feature = "lmdb")]
pub use crate::resolver_journal::lmdb::LmdbTerminalResolverJournal;
pub use crate::resolver_journal::{
    InMemoryTerminalResolverJournal, TerminalResolverJournal, TerminalResolverJournalEntry,
    TerminalResolverJournalError,
};

/// Reserved step name used for events emitted by the terminal resolver.
pub const TERMINAL_RESOLVER_STEP: &str = "terminal_resolver";
const DEFAULT_TERMINAL_LATCH_RETENTION: usize = 4096;

/// Controls which workflow steps may authorize saga rollback on failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FailureAuthority {
    /// Any participant step may authorize failure.
    AnyParticipant,
    /// Only the listed step names may authorize failure.
    OnlySteps(HashSet<Box<str>>),
    /// All steps except the listed step names may authorize failure.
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

/// Condition determining when a saga's forward work has succeeded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SuccessCriteria {
    /// Every listed step must complete.
    AllOf(HashSet<Box<str>>),
    /// At least one listed step must complete.
    AnyOf(HashSet<Box<str>>),
    /// At least `required_count` steps in `group_steps` must complete.
    Quorum {
        /// Candidate step names counted toward the quorum.
        group_steps: HashSet<Box<str>>,
        /// Minimum number of distinct steps in `group_steps` that must complete.
        required_count: usize,
    },
}

impl SuccessCriteria {
    fn is_satisfied_with(&self, is_completed: impl Fn(&str) -> bool) -> bool {
        match self {
            Self::AllOf(steps) => steps.iter().all(|step| is_completed(step.as_ref())),
            Self::AnyOf(steps) => steps.iter().any(|step| is_completed(step.as_ref())),
            Self::Quorum {
                group_steps,
                required_count,
            } => {
                let count = group_steps
                    .iter()
                    .filter(|step| is_completed(step.as_ref()))
                    .count();
                count >= *required_count
            }
        }
    }

    fn missing_required_steps_with(&self, is_completed: impl Fn(&str) -> bool) -> Vec<Box<str>> {
        match self {
            Self::AllOf(steps) => steps
                .iter()
                .filter(|step| !is_completed(step.as_ref()))
                .cloned()
                .collect(),
            Self::AnyOf(steps) => {
                if steps.iter().any(|step| is_completed(step.as_ref())) {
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
                    .filter(|step| is_completed(step.as_ref()))
                    .count();
                if count >= *required_count {
                    Vec::new()
                } else {
                    group_steps
                        .iter()
                        .filter(|step| !is_completed(step.as_ref()))
                        .cloned()
                        .collect()
                }
            }
        }
    }
}

/// Policy governing success, failure authority, and timeouts for a saga type.
#[derive(Clone, Debug, PartialEq, Eq)]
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
    /// Declared workflow graph used to verify success, diagnose stalled paths,
    /// and detect unwinnable DAG states on step failure.
    pub(crate) workflow_steps: Cow<'static, [SagaWorkflowStepContract]>,
}

impl TerminalPolicy {
    /// Walk upstream from outstanding effects, including through steps without
    /// undo data. AnyOf does not record which input won, so protect every
    /// potential prerequisite. Each shared ancestor is expanded at most once.
    fn rollback_prerequisites<'a>(
        &self,
        effects: impl Iterator<Item = &'a str>,
    ) -> HashSet<&'static str> {
        let mut blocked = HashSet::new();
        if self.workflow_steps.is_empty() {
            return blocked;
        }
        let by_name: HashMap<_, _> = self
            .workflow_steps
            .iter()
            .map(|step| (step.step_name, step))
            .collect();
        let mut pending: Vec<_> = effects
            .filter_map(|step| by_name.get(step).copied())
            .collect();
        while let Some(step) = pending.pop() {
            for &parent in crate::workflow_contract::dependency_steps(&step.depends_on) {
                if blocked.insert(parent)
                    && let Some(&ancestor) = by_name.get(parent)
                {
                    pending.push(ancestor);
                }
            }
        }
        blocked
    }

    fn is_success_satisfied_with(&self, is_completed: impl Fn(&str) -> bool) -> bool {
        if self.workflow_steps.is_empty() {
            self.success_criteria.is_satisfied_with(is_completed)
        } else {
            // Each completion proves its own step. Ancestors need their own evidence.
            crate::workflow_contract::workflow_satisfiable_with(
                &self.workflow_steps,
                &self.success_criteria,
                is_completed,
            )
        }
    }

    fn new_raw(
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

    /// Creates an unvalidated [`TerminalPolicy`] strictly for negative policy-validation tests.
    ///
    /// Production callers must use [`Self::try_new`].
    #[cfg(any(test, feature = "test-harness"))]
    #[must_use]
    pub fn new_unchecked(
        saga_type: Box<str>,
        policy_id: Box<str>,
        failure_authority: FailureAuthority,
        success_criteria: SuccessCriteria,
        overall_timeout: Duration,
        stalled_timeout: Duration,
        workflow_steps: &'static [SagaWorkflowStepContract],
    ) -> Self {
        Self::new_raw(
            saga_type,
            policy_id,
            failure_authority,
            success_criteria,
            overall_timeout,
            stalled_timeout,
            workflow_steps,
        )
    }

    #[cfg(not(any(test, feature = "test-harness")))]
    #[allow(dead_code)]
    pub(crate) fn new_unchecked(
        saga_type: Box<str>,
        policy_id: Box<str>,
        failure_authority: FailureAuthority,
        success_criteria: SuccessCriteria,
        overall_timeout: Duration,
        stalled_timeout: Duration,
        workflow_steps: &'static [SagaWorkflowStepContract],
    ) -> Self {
        Self::new_raw(
            saga_type,
            policy_id,
            failure_authority,
            success_criteria,
            overall_timeout,
            stalled_timeout,
            workflow_steps,
        )
    }

    /// Creates an unvalidated [`TerminalPolicy`] for macro expansion; callers
    /// must validate via `SagaWorkflowContract::validate` or bus registration.
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn __new_unvalidated(
        saga_type: Box<str>,
        policy_id: Box<str>,
        failure_authority: FailureAuthority,
        success_criteria: SuccessCriteria,
        overall_timeout: Duration,
        stalled_timeout: Duration,
        workflow_steps: &'static [SagaWorkflowStepContract],
    ) -> Self {
        Self::new_raw(
            saga_type,
            policy_id,
            failure_authority,
            success_criteria,
            overall_timeout,
            stalled_timeout,
            workflow_steps,
        )
    }

    /// Creates and validates a terminal policy, returning `TerminalPolicyError` if invalid.
    pub fn try_new(
        saga_type: Box<str>,
        policy_id: Box<str>,
        failure_authority: FailureAuthority,
        success_criteria: SuccessCriteria,
        overall_timeout: Duration,
        stalled_timeout: Duration,
        workflow_steps: &'static [SagaWorkflowStepContract],
    ) -> Result<Self, TerminalPolicyError> {
        let policy = Self::new_raw(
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

    /// Returns the `saga_type` topic this policy applies to.
    pub fn saga_type(&self) -> &str {
        &self.saga_type
    }

    /// Returns the identifier of this policy.
    pub fn policy_id(&self) -> &str {
        &self.policy_id
    }

    /// Returns the configured failure authority rule.
    pub fn failure_authority(&self) -> &FailureAuthority {
        &self.failure_authority
    }

    /// Returns the configured success criteria.
    pub fn success_criteria(&self) -> &SuccessCriteria {
        &self.success_criteria
    }

    /// Returns the hard wall-clock budget for forward execution or rollback.
    pub fn overall_timeout(&self) -> Duration {
        self.overall_timeout
    }

    /// Returns the progress watchdog timeout measured since the last progress event.
    pub fn stalled_timeout(&self) -> Duration {
        self.stalled_timeout
    }

    /// Returns a validated copy of this policy with an updated overall timeout.
    pub fn try_with_overall_timeout(
        mut self,
        overall_timeout: Duration,
    ) -> Result<Self, TerminalPolicyError> {
        self.overall_timeout = overall_timeout;
        self.validate()?;
        Ok(self)
    }

    /// Returns a validated copy of this policy with an updated stalled timeout.
    pub fn try_with_stalled_timeout(
        mut self,
        stalled_timeout: Duration,
    ) -> Result<Self, TerminalPolicyError> {
        self.stalled_timeout = stalled_timeout;
        self.validate()?;
        Ok(self)
    }

    /// Returns a validated copy of this policy with an updated failure authority rule.
    pub fn try_with_failure_authority(
        mut self,
        failure_authority: FailureAuthority,
    ) -> Result<Self, TerminalPolicyError> {
        self.failure_authority = failure_authority;
        self.validate()?;
        Ok(self)
    }

    /// Returns a validated copy of this policy borrowing static workflow step descriptors.
    pub fn try_with_workflow_steps(
        mut self,
        workflow_steps: &'static [SagaWorkflowStepContract],
    ) -> Result<Self, TerminalPolicyError> {
        self.workflow_steps = Cow::Borrowed(workflow_steps);
        self.validate()?;
        Ok(self)
    }

    /// Returns a validated copy of this policy owning workflow step descriptors.
    pub fn try_with_owned_workflow_steps(
        mut self,
        workflow_steps: Vec<SagaWorkflowStepContract>,
    ) -> Result<Self, TerminalPolicyError> {
        self.workflow_steps = Cow::Owned(workflow_steps);
        self.validate()?;
        Ok(self)
    }

    #[cfg(test)]
    pub(crate) fn with_workflow_steps_unchecked(
        mut self,
        workflow_steps: &'static [SagaWorkflowStepContract],
    ) -> Self {
        self.workflow_steps = Cow::Borrowed(workflow_steps);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_owned_workflow_steps_unchecked(
        mut self,
        workflow_steps: Vec<SagaWorkflowStepContract>,
    ) -> Self {
        self.workflow_steps = Cow::Owned(workflow_steps);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_failure_authority_unchecked(
        mut self,
        failure_authority: FailureAuthority,
    ) -> Self {
        self.failure_authority = failure_authority;
        self
    }

    /// Returns the workflow step descriptors attached to this policy.
    pub fn workflow_steps(&self) -> &[SagaWorkflowStepContract] {
        &self.workflow_steps
    }
}

/// Reasons a [`TerminalPolicy`] can never resolve (or resolves vacuously).
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TerminalPolicyError {
    /// `SuccessCriteria::AllOf` contains no steps.
    #[error("AllOf success criteria has no steps")]
    EmptyAllOf,
    /// `SuccessCriteria::AnyOf` contains no steps.
    #[error("AnyOf success criteria has no steps")]
    EmptyAnyOf,
    /// `SuccessCriteria::Quorum` has an empty `group_steps` set.
    #[error("Quorum success criteria has an empty group")]
    EmptyQuorumGroup,
    /// `SuccessCriteria::Quorum` has a `required_count` of zero.
    #[error("Quorum success criteria requires zero steps")]
    ZeroQuorum,
    /// `SuccessCriteria::Quorum` requires more steps than `group_steps` contains.
    #[error("Quorum required_count exceeds group size")]
    QuorumExceedsGroup,
    /// `overall_timeout` is less than 1 millisecond.
    #[error("overall_timeout is zero")]
    ZeroOverallTimeout,
    /// `stalled_timeout` is less than 1 millisecond.
    #[error("stalled_timeout is zero")]
    ZeroStalledTimeout,
    /// `saga_type` failed topic validation with the given reason.
    #[error("invalid saga_type: {0}")]
    InvalidSagaType(&'static str),
    /// Attached `workflow_steps` graph failed structural validation.
    #[error("invalid workflow graph: {0}")]
    InvalidWorkflowGraph(&'static str),
}

impl TerminalPolicy {
    pub(crate) fn validate_core(&self) -> Result<(), TerminalPolicyError> {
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

    /// Rejects policies that are vacuous, have malformed/cyclic workflow graphs,
    /// or can never be satisfied.
    pub fn validate(&self) -> Result<(), TerminalPolicyError> {
        self.validate_core()?;
        if !self.workflow_steps.is_empty() {
            crate::workflow_contract::validate_step_graph(
                &self.workflow_steps,
                &self.success_criteria,
                &self.failure_authority,
            )
            .map_err(|err| TerminalPolicyError::InvalidWorkflowGraph(err.reason()))?;
        }
        Ok(())
    }
}

fn duration_millis_sat(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
impl TerminalPolicy {
    /// Returns a default `order_lifecycle` terminal policy fixture for unit tests.
    pub fn order_lifecycle_default() -> Self {
        let mut required_steps: HashSet<Box<str>> = HashSet::new();
        required_steps.insert("create_order".into());
        Self::new_unchecked(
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
        /// First non-authoritative failure that demanded compensation, preserved in case
        /// an AnyOf/Quorum sibling later satisfies `success_criteria` before rollback.
        pending_failed_compensation: Option<SagaFailureDetails>,
    },
    RollingBack {
        /// First failure of record; later failures never replace it.
        failure: SagaFailureDetails,
        /// Whether the primary failure itself declared `requires_compensation = true`.
        primary_requires_compensation: bool,
        /// Ordered rollback obligations with at most one active undo wave.
        plan: RollbackPlan,
    },
    Terminal {
        /// Terminal outcome latched for this run.
        kind: ParticipantTerminalKind,
        /// True when the run reached terminal after entering rollback.
        had_rollback: bool,
        /// Primary failure step settled with `requires_compensation: true` when entering `Failed`.
        settled_primary_failure: Option<Box<str>>,
    },
}

/// Compact per-step lifecycle bitflags replacing 8 separate `HashSet<Box<str>>`s.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct StepFlags(u8);

impl StepFlags {
    const STARTED: Self = Self(1 << 0);
    const COMPLETED: Self = Self(1 << 1);
    const FAILED: Self = Self(1 << 2);
    const COMPENSABLE: Self = Self(1 << 3);
    const IRREVERSIBLE_EFFECT: Self = Self(1 << 4);
    const COMP_STARTED: Self = Self(1 << 5);
    const COMP_COMPLETED: Self = Self(1 << 6);
    const EXPECTED: Self = Self(1 << 7);

    const POST_FAILURE_MASK: u8 = Self::COMPLETED.0
        | Self::COMPENSABLE.0
        | Self::IRREVERSIBLE_EFFECT.0
        | Self::COMP_COMPLETED.0;

    #[inline]
    const fn contains(self, flag: Self) -> bool {
        (self.0 & flag.0) != 0
    }

    #[inline]
    fn insert(&mut self, flag: Self) -> bool {
        let was_set = self.contains(flag);
        self.0 |= flag.0;
        !was_set
    }

    #[inline]
    fn remove(&mut self, flag: Self) -> bool {
        let was_set = self.contains(flag);
        self.0 &= !flag.0;
        was_set
    }

    #[inline]
    const fn is_empty(self) -> bool {
        self.0 == 0
    }
}

#[derive(Clone, Debug)]
struct SagaResolutionState {
    saga_started_seen: bool,
    step_flags: HashMap<Box<str>, StepFlags>,
    /// At most one undelivered payload per declared step whose result arrived
    /// before its prerequisites. Hand it off once the full path is proved.
    waiting_triggers: Vec<SagaChoreographyEvent>,
    compensable_steps: Vec<Box<str>>,
    /// Participants that reported acceptance, kept as quarantine evidence.
    accepted_participants: HashMap<Box<str>, Box<str>>,
    accepted_steps: HashMap<Box<str>, AcceptedStepResolverState>,
    accepted_compensations: HashMap<Box<str>, AcceptedCompensationResolverState>,
    /// All `(step_name, execution_id)` pairs observed for accepted forward work.
    seen_accepted_executions: HashMap<Box<str>, Vec<StepExecutionId>>,
    /// All `(step_name, execution_id)` pairs observed for accepted compensations.
    seen_accepted_comp_executions: HashMap<Box<str>, Vec<StepExecutionId>>,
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
    /// Earliest armed timeout deadline currently indexed in `TerminalResolver::deadline_index`.
    indexed_deadline: Option<u64>,
    /// Generation tag of this run's live entry in `TerminalResolver::terminal_latched_order` (`0` if unlatched).
    latch_gen: u64,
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
    /// Unrequested obligations in reverse completion order. Dependencies can
    /// block an earlier entry until its dependents are undone.
    queue: VecDeque<Box<str>>,
    /// The issued undo awaiting authoritative resolution.
    requested: Option<OutstandingCompensation>,
    reason: Box<str>,
    /// Set when a forward timeout started the rollback.
    timeout_reason: Option<Box<str>>,
}

impl RollbackPlan {
    fn owns(&self, step: &str) -> bool {
        self.is_requested(step) || self.queue.iter().any(|s| s.as_ref() == step)
    }

    fn is_requested(&self, step: &str) -> bool {
        self.requested
            .as_ref()
            .is_some_and(|request| request.owner() == step)
    }
}

#[derive(Clone, Debug)]
struct OutstandingCompensation {
    event: Box<SagaChoreographyEvent>,
    durable: bool,
}

impl OutstandingCompensation {
    fn owner(&self) -> &str {
        compensation_request_owner(&self.event).expect("outstanding request has an owner")
    }
}

fn compensation_request_owner(event: &SagaChoreographyEvent) -> Option<&str> {
    match event {
        SagaChoreographyEvent::CompensationRequested {
            steps_to_compensate,
            ..
        } => steps_to_compensate.first().map(Box::as_ref),
        _ => None,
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
            step_flags: HashMap::new(),
            waiting_triggers: Vec::new(),
            compensable_steps: Vec::new(),
            accepted_participants: HashMap::new(),
            accepted_steps: HashMap::new(),
            accepted_compensations: HashMap::new(),
            seen_accepted_executions: HashMap::new(),
            seen_accepted_comp_executions: HashMap::new(),
            run_started_at_millis: seed_context.saga_started_at_millis,
            overall_anchor_millis: now_millis,
            last_progress_at_millis: now_millis,
            last_context: seed_context.clone(),
            phase: ResolutionPhase::Forward {
                held_failure: None,
                pending_failed_compensation: None,
            },
            restored_live_expected: None,
            indexed_deadline: None,
            latch_gen: 0,
        }
    }

    #[inline]
    fn flags(&self, step: &str) -> StepFlags {
        self.step_flags.get(step).copied().unwrap_or_default()
    }

    #[inline]
    fn has_flag(&self, step: &str, flag: StepFlags) -> bool {
        self.flags(step).contains(flag)
    }

    #[inline]
    fn set_flag(&mut self, step: &str, flag: StepFlags) -> bool {
        if let Some(flags) = self.step_flags.get_mut(step) {
            flags.insert(flag)
        } else {
            let mut flags = StepFlags::default();
            flags.insert(flag);
            self.step_flags.insert(Box::from(step), flags);
            true
        }
    }

    #[inline]
    fn clear_flag(&mut self, step: &str, flag: StepFlags) -> bool {
        let Some(flags) = self.step_flags.get_mut(step) else {
            return false;
        };
        let removed = flags.remove(flag);
        if flags.is_empty() {
            self.step_flags.remove(step);
        }
        removed
    }

    #[inline]
    fn has_any_flag(&self, flag: StepFlags) -> bool {
        self.step_flags.values().any(|f| f.contains(flag))
    }

    fn sorted_steps_with(&self, flag: StepFlags) -> String {
        let mut sorted: Vec<&str> = self
            .step_flags
            .iter()
            .filter_map(|(step, flags)| flags.contains(flag).then_some(step.as_ref()))
            .collect();
        sorted.sort_unstable();
        sorted.join(",")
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
            ResolutionPhase::Forward { held_failure, .. } => {
                held_failure.as_ref().map(|h| &h.failure)
            }
            ResolutionPhase::RollingBack { failure, .. } => Some(failure),
            ResolutionPhase::Terminal { .. } => None,
        }
    }

    fn has_compensable_step(&self, step: &str) -> bool {
        self.has_flag(step, StepFlags::COMPENSABLE)
    }

    fn add_compensable_step(&mut self, step: Box<str>) -> bool {
        if self.set_flag(step.as_ref(), StepFlags::COMPENSABLE) {
            self.compensable_steps.push(step);
            true
        } else {
            false
        }
    }

    fn remove_compensable_step(&mut self, step: &str) -> bool {
        if self.clear_flag(step, StepFlags::COMPENSABLE) {
            self.compensable_steps
                .retain(|candidate| candidate.as_ref() != step);
            true
        } else {
            false
        }
    }

    fn has_seen_execution(&self, step: &str, execution_id: &StepExecutionId) -> bool {
        self.seen_accepted_executions
            .get(step)
            .is_some_and(|ids| ids.contains(execution_id))
    }

    fn record_seen_execution(&mut self, step: &str, execution_id: &StepExecutionId) {
        if let Some(entry) = self.seen_accepted_executions.get_mut(step) {
            if !entry.contains(execution_id) {
                entry.push(execution_id.clone());
            }
            return;
        }
        self.seen_accepted_executions
            .insert(Box::from(step), vec![execution_id.clone()]);
    }

    fn has_seen_comp_execution(&self, step: &str, execution_id: &StepExecutionId) -> bool {
        self.seen_accepted_comp_executions
            .get(step)
            .is_some_and(|ids| ids.contains(execution_id))
    }

    fn record_seen_comp_execution(&mut self, step: &str, execution_id: &StepExecutionId) {
        if let Some(entry) = self.seen_accepted_comp_executions.get_mut(step) {
            if !entry.contains(execution_id) {
                entry.push(execution_id.clone());
            }
            return;
        }
        self.seen_accepted_comp_executions
            .insert(Box::from(step), vec![execution_id.clone()]);
    }

    fn can_trigger(&self) -> bool {
        matches!(
            self.phase,
            ResolutionPhase::Forward {
                held_failure: None,
                ..
            }
        )
    }

    fn release_step_tracking(&mut self, keep_post_failure_evidence: bool) {
        self.accepted_steps = HashMap::new();
        self.accepted_compensations = HashMap::new();
        self.seen_accepted_comp_executions = HashMap::new();
        self.restored_live_expected = None;
        self.waiting_triggers = Vec::new();
        if keep_post_failure_evidence {
            self.step_flags.retain(|_, flags| {
                flags.0 &= StepFlags::POST_FAILURE_MASK;
                !flags.is_empty()
            });
        } else {
            self.step_flags = HashMap::new();
            self.compensable_steps = Vec::new();
            self.accepted_participants = HashMap::new();
            self.seen_accepted_executions = HashMap::new();
        }
    }

    fn enter_terminal(&mut self, kind: ParticipantTerminalKind) {
        let (had_rollback, settled_primary_failure) = match &self.phase {
            ResolutionPhase::RollingBack {
                failure,
                primary_requires_compensation,
                ..
            } => (
                true,
                (kind == ParticipantTerminalKind::Failed && *primary_requires_compensation)
                    .then(|| failure.step_name.clone()),
            ),
            ResolutionPhase::Forward {
                held_failure: Some(held),
                ..
            } => (
                false,
                (kind == ParticipantTerminalKind::Failed && held.requires_compensation)
                    .then(|| held.failure.step_name.clone()),
            ),
            ResolutionPhase::Terminal {
                had_rollback,
                settled_primary_failure,
                ..
            } => (*had_rollback, settled_primary_failure.clone()),
            ResolutionPhase::Forward {
                held_failure: None, ..
            } => (false, None),
        };
        self.phase = ResolutionPhase::Terminal {
            kind,
            had_rollback,
            settled_primary_failure,
        };
        let keep_post_failure_evidence = kind == ParticipantTerminalKind::Failed
            || (kind == ParticipantTerminalKind::Completed && had_rollback);
        self.release_step_tracking(keep_post_failure_evidence);
    }
}

/// Returns `true` when `event` arriving after an ordinary terminal (`Completed`
/// or `Failed`) carries a newly observed effect, execution, uncompensated
/// failure obligation, or compensation failure that must escalate the run to
/// `Quarantined`.
pub(crate) fn post_failure_event_escalates(
    terminal_kind: ParticipantTerminalKind,
    had_rollback: bool,
    event: &SagaChoreographyEvent,
    is_compensable_step_seen: impl Fn(&str) -> bool,
    is_irreversible_step_seen: impl Fn(&str) -> bool,
    is_execution_seen: impl Fn(&str, &StepExecutionId) -> bool,
    is_compensation_settled: impl Fn(&str) -> bool,
) -> bool {
    if terminal_kind == ParticipantTerminalKind::Quarantined {
        return false;
    }
    match event {
        SagaChoreographyEvent::CompensationFailed { .. } => true,
        SagaChoreographyEvent::StepFailed {
            context,
            requires_compensation: true,
            ..
        } => !is_compensation_settled(context.step_name.as_ref()),
        _ if had_rollback || terminal_kind == ParticipantTerminalKind::Failed => match event {
            SagaChoreographyEvent::StepCompleted {
                context,
                compensation_available: true,
                ..
            } => !is_compensable_step_seen(context.step_name.as_ref()),
            SagaChoreographyEvent::StepCompleted {
                context,
                compensation_available: false,
                has_declared_effect: true,
                ..
            } => !is_irreversible_step_seen(context.step_name.as_ref()),
            SagaChoreographyEvent::StepAccepted {
                context,
                execution_id,
                ..
            } => !is_execution_seen(context.step_name.as_ref(), execution_id),
            _ => false,
        },
        _ => false,
    }
}

/// Stateful engine that resolves saga runs to terminal outcomes under a `TerminalPolicy`.
#[derive(Debug)]
pub struct TerminalResolver {
    policy: TerminalPolicy,
    step_indices: HashMap<Box<str>, usize>,
    states: HashMap<SagaId, SagaResolutionState>,
    deadline_index: BTreeSet<(u64, SagaId)>,
    terminal_latched_order: VecDeque<(SagaId, u64)>,
    terminal_latched_set: HashSet<SagaId>,
    next_latch_gen: u64,
    terminal_latch_retention: usize,
    last_poll_millis: Option<u64>,
}

impl TerminalResolver {
    /// Creates a resolver using the default or environment-configured latch retention.
    pub fn new(policy: TerminalPolicy) -> Self {
        Self::with_latch_retention(policy, read_terminal_latch_retention_env())
    }

    /// Validates `policy` and creates a resolver if valid.
    pub fn try_new(policy: TerminalPolicy) -> Result<Self, TerminalPolicyError> {
        policy.validate()?;
        Ok(Self::new(policy))
    }

    /// Creates a resolver with an explicit bounded cache size for non-quarantined
    /// terminal runs. Clamped to at least 1 so a newly latched run is not
    /// immediately evicted.
    pub fn with_latch_retention(policy: TerminalPolicy, latch_retention: usize) -> Self {
        let step_indices = policy
            .workflow_steps
            .iter()
            .enumerate()
            .map(|(idx, step)| (Box::from(step.step_name), idx))
            .collect();
        Self {
            policy,
            step_indices,
            states: HashMap::new(),
            deadline_index: BTreeSet::new(),
            terminal_latched_order: VecDeque::new(),
            terminal_latched_set: HashSet::new(),
            next_latch_gen: 0,
            terminal_latch_retention: latch_retention.max(1),
            last_poll_millis: None,
        }
    }

    /// Explicitly removes a quarantined saga run after out-of-band operator
    /// reconciliation. Active and ordinary-terminal runs are left untouched.
    pub fn evict_reconciled_quarantine(&mut self, saga_id: SagaId) -> bool {
        let is_quarantined = self.states.get(&saga_id).is_some_and(|state| {
            state.terminal_kind() == Some(ParticipantTerminalKind::Quarantined)
        });
        if !is_quarantined {
            return false;
        }
        self.remove_deadline_entry(saga_id);
        self.unlatch_terminal(saga_id);
        self.states.remove(&saga_id).is_some()
    }

    /// Explicitly removes a quarantined saga run matching `started_at_millis`
    /// after out-of-band operator reconciliation.
    pub(crate) fn evict_reconciled_quarantine_for_run(
        &mut self,
        saga_id: SagaId,
        started_at_millis: u64,
    ) -> bool {
        let matches_quarantined = self.states.get(&saga_id).is_some_and(|state| {
            state.run_started_at_millis == started_at_millis
                && state.terminal_kind() == Some(ParticipantTerminalKind::Quarantined)
        });
        if !matches_quarantined {
            return false;
        }
        self.remove_deadline_entry(saga_id);
        self.unlatch_terminal(saga_id);
        self.states.remove(&saga_id).is_some()
    }

    /// Explicitly removes any tracked run matching `started_at_millis` after
    /// operator reconciliation of an admission-level quarantine.
    pub(crate) fn evict_reconciled_run(&mut self, saga_id: SagaId, started_at_millis: u64) -> bool {
        let matches = self
            .states
            .get(&saga_id)
            .is_some_and(|state| state.run_started_at_millis == started_at_millis);
        if !matches {
            return false;
        }
        self.remove_deadline_entry(saga_id);
        self.unlatch_terminal(saga_id);
        self.states.remove(&saga_id).is_some()
    }

    /// Returns `true` when the exact run matching `(saga_id, started_at)` is
    /// currently tracked in resolver state.
    pub(crate) fn has_run(&self, saga_id: SagaId, started_at: u64) -> bool {
        self.states
            .get(&saga_id)
            .is_some_and(|state| state.run_started_at_millis == started_at)
    }

    /// Returns `true` when the exact run matching `(saga_id, started_at)` is
    /// currently tracked and rolling back in resolver state.
    pub(crate) fn is_rolling_back_for_run(&self, saga_id: SagaId, started_at: u64) -> bool {
        self.states.get(&saga_id).is_some_and(|state| {
            state.run_started_at_millis == started_at && state.is_rolling_back()
        })
    }

    /// A decisive failure limits new claims to work triggered before the failure.
    /// Replay-only expectations keep hydration open for evidence without granting
    /// permission to run the step.
    pub(crate) fn held_forward_steps_for_run(
        &self,
        saga_id: SagaId,
        started_at: u64,
    ) -> Option<impl Iterator<Item = &str>> {
        let state = self.states.get(&saga_id)?;
        if state.run_started_at_millis != started_at
            || !matches!(
                state.phase,
                ResolutionPhase::Forward {
                    held_failure: Some(_),
                    ..
                }
            )
        {
            return None;
        }
        Some(state.step_flags.iter().filter_map(|(step, flags)| {
            (flags.contains(StepFlags::EXPECTED)
                && !flags.contains(StepFlags::COMPLETED)
                && !flags.contains(StepFlags::FAILED)
                && state
                    .restored_live_expected
                    .as_ref()
                    .is_none_or(|expected| expected.contains(step)))
            .then_some(step.as_ref())
        }))
    }

    /// Ignore unrelated undo traffic before allocating state or journaling.
    /// Progress for a queued obligation is contradictory evidence, not stray
    /// traffic. A new acceptance after completion also needs reconciliation.
    pub(crate) fn ignores_undo_progress(&self, event: &SagaChoreographyEvent) -> bool {
        let ctx = event.context();
        match event {
            SagaChoreographyEvent::CompensationFailed { .. } => {
                return !self.has_run(ctx.saga_id, ctx.saga_started_at_millis);
            }
            SagaChoreographyEvent::CompensationStarted { .. }
            | SagaChoreographyEvent::CompensationAccepted { .. }
            | SagaChoreographyEvent::CompensationCompleted { .. } => {}
            _ => return false,
        }
        let Some(state) = self.states.get(&ctx.saga_id).filter(|s| {
            s.run_started_at_millis == ctx.saga_started_at_millis && s.is_rolling_back()
        }) else {
            return true;
        };
        let step = ctx.step_name();
        if state.has_flag(step, StepFlags::COMP_COMPLETED) {
            return !matches!(event, SagaChoreographyEvent::CompensationAccepted { execution_id, .. }
                if !state.has_seen_comp_execution(step, execution_id));
        }
        !state.rollback_owns(step)
    }

    /// Latches a tracked run matching `(saga_id, started_at_millis)` as
    /// quarantined so suppressed/retained delivery-side quarantines stop
    /// churning `PollTimeouts`.
    pub(crate) fn latch_quarantined_for_run(
        &mut self,
        saga_id: SagaId,
        started_at_millis: u64,
    ) -> bool {
        let needs_latch = self.states.get(&saga_id).is_some_and(|state| {
            state.run_started_at_millis == started_at_millis
                && state.terminal_kind() != Some(ParticipantTerminalKind::Quarantined)
        });
        if !needs_latch {
            return false;
        }
        if let Some(state) = self.states.get_mut(&saga_id) {
            state.enter_terminal(ParticipantTerminalKind::Quarantined);
        }
        self.latch_terminal(saga_id);
        true
    }

    /// Clamps future-skewed timeout anchors and accepted deadlines on active
    /// runs down to `now_millis` so NTP backward jumps or ahead-of-wall-clock
    /// peer timestamps cannot disable timeouts indefinitely.
    pub(crate) fn clamp_anchors_to_now(&mut self, now_millis: u64) {
        let ids: Vec<SagaId> = self.deadline_index.iter().map(|&(_, id)| id).collect();
        for saga_id in ids {
            let mut changed = false;
            if let Some(state) = self.states.get_mut(&saga_id) {
                let skew = state
                    .overall_anchor_millis
                    .max(state.last_progress_at_millis)
                    .saturating_sub(now_millis);
                if state.overall_anchor_millis > now_millis {
                    state.overall_anchor_millis = now_millis;
                    changed = true;
                }
                if state.last_progress_at_millis > now_millis {
                    state.last_progress_at_millis = now_millis;
                    changed = true;
                }
                if skew > 0 {
                    for step in state.accepted_steps.values_mut() {
                        let new_deadline = step.deadline_at_millis.saturating_sub(skew);
                        let new_hard = step.hard_deadline_at_millis.saturating_sub(skew);
                        if new_deadline != step.deadline_at_millis
                            || new_hard != step.hard_deadline_at_millis
                        {
                            step.deadline_at_millis = new_deadline;
                            step.hard_deadline_at_millis = new_hard;
                            changed = true;
                        }
                    }
                    for comp in state.accepted_compensations.values_mut() {
                        let new_deadline = comp.deadline_at_millis.saturating_sub(skew);
                        let new_hard = comp.hard_deadline_at_millis.saturating_sub(skew);
                        if new_deadline != comp.deadline_at_millis
                            || new_hard != comp.hard_deadline_at_millis
                        {
                            comp.deadline_at_millis = new_deadline;
                            comp.hard_deadline_at_millis = new_hard;
                            changed = true;
                        }
                    }
                }
            }
            if changed {
                self.sync_deadline_index(saga_id);
            }
        }
    }

    /// Returns the `TerminalPolicy` enforced by this resolver.
    pub fn policy(&self) -> &TerminalPolicy {
        &self.policy
    }

    /// Processes a choreography event at the current wall-clock time and returns any emitted events.
    pub fn ingest(&mut self, event: &SagaChoreographyEvent) -> Vec<SagaChoreographyEvent> {
        self.ingest_at(event, SagaContext::now_millis())
    }

    /// Ingests `event` knowing which workflow steps received it. A delivered
    /// trigger makes a ready step expected work, so a sibling's failure waits
    /// for it even when it has not reported `StepStarted` yet.
    ///
    /// When `evaluate_timeouts` is `false` (pre-activation recovery), ready
    /// steps are still recorded as live-expected and deadlines remain armed in
    /// `deadline_index` for `ActivateRecovery`'s `poll_timeouts()`.
    pub(crate) fn ingest_delivered_with_timeouts(
        &mut self,
        event: &SagaChoreographyEvent,
        delivered_steps: &HashSet<Box<str>>,
        evaluate_timeouts: bool,
    ) -> Vec<SagaChoreographyEvent> {
        self.ingest_event_internal(
            event,
            SagaContext::now_millis(),
            true,
            evaluate_timeouts,
            delivered_steps,
        )
    }

    /// Participant replay and the resolver journal can supply the same result.
    /// Keep one trigger per run and step until activation and path proof.
    pub(crate) fn defer_trigger(&mut self, event: SagaChoreographyEvent) {
        let ctx = event.context();
        if let Some(state) = self.states.get_mut(&ctx.saga_id)
            && state.run_started_at_millis == ctx.saga_started_at_millis
            && state.can_trigger()
            && state.has_flag(ctx.step_name(), StepFlags::COMPLETED)
            && !state
                .waiting_triggers
                .iter()
                .any(|e| e.context().step_name == ctx.step_name)
        {
            state.waiting_triggers.push(event);
        }
    }

    /// Take only proved payloads. An unrelated completion may supply the
    /// missing ancestor of a result that arrived earlier.
    pub(crate) fn ready_triggers(&mut self, id: SagaId) -> Vec<SagaChoreographyEvent> {
        let Some(state) = self.states.get_mut(&id).filter(|s| s.can_trigger()) else {
            return Vec::new();
        };
        let steps = &self.policy.workflow_steps;
        let flags = &state.step_flags;
        state
            .waiting_triggers
            .extract_if(.., |e| {
                steps.is_empty()
                    || crate::workflow_contract::workflow_step_reachable_with(
                        steps,
                        e.context().step_name(),
                        |step| {
                            flags
                                .get(step)
                                .is_some_and(|f| f.contains(StepFlags::COMPLETED))
                        },
                    )
            })
            .collect()
    }

    pub(crate) fn recovered_triggers(&mut self) -> Vec<SagaChoreographyEvent> {
        let mut ids: Vec<_> = self
            .states
            .iter()
            .filter_map(|(id, state)| (!state.waiting_triggers.is_empty()).then_some(*id))
            .collect();
        ids.sort_unstable();
        ids.into_iter()
            .flat_map(|id| self.ready_triggers(id))
            .collect()
    }

    /// The evidence was already ingested. Only the actual delivery at activation
    /// can make a newly ready dependent count as in-flight work.
    pub(crate) fn record_recovered_delivery(
        &mut self,
        event: &SagaChoreographyEvent,
        steps: &HashSet<std::sync::Arc<str>>,
    ) {
        let ctx = event.context();
        if let Some(state) = self.states.get_mut(&ctx.saga_id)
            && state.run_started_at_millis == ctx.saga_started_at_millis
        {
            let delivered = steps.iter().map(|step| Box::from(step.as_ref())).collect();
            expect_ready_steps(&self.policy, state, event, &delivered, true);
        }
    }

    /// Evaluates elapsed deadlines at the current wall-clock time and returns any emitted events.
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
            let is_quarantine = matches!(event, SagaChoreographyEvent::SagaQuarantined { .. });
            let is_auth_ordinary_terminal = matches!(
                event,
                SagaChoreographyEvent::SagaCompleted { .. }
                    | SagaChoreographyEvent::SagaFailed { .. }
            ) && ctx.step_name.as_ref() == TERMINAL_RESOLVER_STEP;
            if is_quarantine || is_auth_ordinary_terminal {
                let run_id = ctx.saga_id;
                let run_started = ctx.saga_started_at_millis;
                let existing_terminal = self
                    .states
                    .get(&run_id)
                    .filter(|s| s.run_started_at_millis == run_started)
                    .and_then(SagaResolutionState::terminal_kind);
                let clears_prior = is_quarantine
                    || existing_terminal.is_none()
                    || existing_terminal == event.terminal_kind();
                if clears_prior {
                    for (entry_key, bucket) in &mut unpublished_by_key {
                        if entry_key.0 == run_id && entry_key.1 == run_started {
                            for idx in bucket.drain(..) {
                                unpublished[idx] = None;
                            }
                        }
                    }
                    unpublished_by_key.retain(|_, bucket| !bucket.is_empty());
                }
            }
            // Replay facts first: elapsed deadlines cannot override a later
            // recorded completion or terminal outcome in this same history.
            let emitted_events = self.ingest_event_internal(
                event,
                ctx.event_timestamp_millis,
                false,
                false,
                &delivered_steps,
            );
            // The resolver can be the only durable copy of an out-of-order
            // result. Restore its payload only if its path was blocked.
            if matches!(event, SagaChoreographyEvent::StepCompleted { .. })
                && let Some(state) = self.states.get(&ctx.saga_id)
                && self
                    .policy
                    .workflow_steps
                    .iter()
                    .any(|s| s.depends_on.is_satisfied_by(ctx.step_name()))
                && !crate::workflow_contract::workflow_step_reachable_with(
                    &self.policy.workflow_steps,
                    ctx.step_name(),
                    |step| state.has_flag(step, StepFlags::COMPLETED),
                )
            {
                self.defer_trigger(event.clone());
            }
            self.record_durable_compensation_request(event);
            if let SagaChoreographyEvent::CompensationCompleted { context } = event {
                let comp_key = (
                    context.saga_id,
                    context.saga_started_at_millis,
                    "compensation_requested",
                );
                if let Some(bucket) = unpublished_by_key.get_mut(&comp_key) {
                    let state_ref = self
                        .states
                        .get(&context.saga_id)
                        .filter(|s| s.run_started_at_millis == context.saga_started_at_millis);
                    bucket.retain(|&idx| {
                        let drop_entry = unpublished[idx].as_ref().is_some_and(|candidate| {
                            matches!(
                                candidate,
                                SagaChoreographyEvent::CompensationRequested {
                                    steps_to_compensate,
                                    ..
                                } if !steps_to_compensate.is_empty()
                                    && steps_to_compensate.iter().all(|step| {
                                        step.as_ref() == context.step_name.as_ref()
                                            || state_ref.is_some_and(|s| {
                                                s.has_flag(step.as_ref(), StepFlags::COMP_COMPLETED)
                                            })
                                    })
                            )
                        });
                        if drop_entry {
                            unpublished[idx] = None;
                        }
                        !drop_entry
                    });
                    if bucket.is_empty() {
                        unpublished_by_key.remove(&comp_key);
                    }
                }
            }
            for emitted in emitted_events {
                if resolver_output_matches(&emitted, event) {
                    continue;
                }
                let emitted_ctx = emitted.context();
                if emitted.is_terminal() {
                    let run_id = emitted_ctx.saga_id;
                    let run_started = emitted_ctx.saga_started_at_millis;
                    for (entry_key, bucket) in &mut unpublished_by_key {
                        if entry_key.0 == run_id && entry_key.1 == run_started {
                            for idx in bucket.drain(..) {
                                unpublished[idx] = None;
                            }
                        }
                    }
                    unpublished_by_key.retain(|_, bucket| !bucket.is_empty());
                }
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
        for &(_, saga_id) in &self.deadline_index {
            if let Some(state) = self.states.get_mut(&saga_id) {
                // Never infer new work from history after all direct owners
                // have already reported execution.
                state.waiting_triggers.retain(|event| {
                    self.policy.workflow_steps.iter().any(|step| {
                        step.depends_on.is_satisfied_by(event.context().step_name())
                            && !state
                                .step_flags
                                .get(step.step_name)
                                .is_some_and(|flags| flags.contains(StepFlags::STARTED))
                    })
                });
                state
                    .restored_live_expected
                    .get_or_insert_with(HashSet::new);
            }
        }
        self.clamp_anchors_to_now(SagaContext::now_millis());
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
            .deadline_index
            .iter()
            .map(|&(_, saga_id)| saga_id)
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
            if let Some(state) = self.states.get_mut(&saga_id)
                && let Some(live_expected) = state.restored_live_expected.take()
            {
                state.step_flags.retain(|step, flags| {
                    if flags.contains(StepFlags::EXPECTED)
                        && !flags.contains(StepFlags::STARTED)
                        && !live_expected.contains(step)
                    {
                        flags.remove(StepFlags::EXPECTED);
                    }
                    !flags.is_empty()
                });
                if matches!(
                    state.phase,
                    ResolutionPhase::Forward {
                        held_failure: Some(_),
                        ..
                    }
                ) {
                    release_settled_failure(&self.policy, state, now_millis, &mut out);
                }
            }
            self.finalize_state_index(saga_id);
        }
        out
    }

    /// Selects each rollback's outstanding unstarted head after replay and deadline
    /// evaluation. Already recorded requests can be delivered without another row.
    pub(crate) fn recovery_compensation_requests(
        &self,
    ) -> (Vec<SagaChoreographyEvent>, Vec<SagaChoreographyEvent>) {
        let mut requests: Vec<_> = self
            .states
            .iter()
            .filter_map(|(id, state)| {
                let ResolutionPhase::RollingBack { plan, .. } = &state.phase else {
                    return None;
                };
                let request = plan.requested.as_ref()?;
                let owner = request.owner();
                (!state.has_flag(owner, StepFlags::COMP_STARTED)
                    && !state.has_flag(owner, StepFlags::COMP_COMPLETED)
                    && !state.accepted_compensations.contains_key(owner))
                .then_some((*id, request))
            })
            .collect();
        requests.sort_unstable_by_key(|(id, _)| *id);
        let mut new = Vec::new();
        let mut durable = Vec::new();
        for (_, request) in requests {
            if request.durable {
                durable.push(request.event.as_ref().clone());
            } else {
                new.push(request.event.as_ref().clone());
            }
        }
        (new, durable)
    }

    pub(crate) fn is_redundant_recovered_compensation_request(
        &self,
        event: &SagaChoreographyEvent,
    ) -> bool {
        let Some(owner) = compensation_request_owner(event) else {
            return false;
        };
        let context = event.context();
        self.states.get(&context.saga_id).is_some_and(|state| {
            state.run_started_at_millis == context.saga_started_at_millis
                && (state.has_flag(owner, StepFlags::COMP_COMPLETED)
                    || matches!(
                        &state.phase,
                        ResolutionPhase::RollingBack { plan, .. }
                            if plan.requested.as_ref().is_some_and(|request| {
                                request.durable && resolver_output_matches(&request.event, event)
                            })
                    ))
        })
    }

    pub(crate) fn record_durable_compensation_request(&mut self, event: &SagaChoreographyEvent) {
        let Some(owner) = compensation_request_owner(event) else {
            return;
        };
        let context = event.context();
        if let Some(state) = self.states.get_mut(&context.saga_id)
            && state.run_started_at_millis == context.saga_started_at_millis
            && let ResolutionPhase::RollingBack { plan, .. } = &mut state.phase
            && let Some(request) = &mut plan.requested
            && !request.durable
            && request.owner() == owner
        {
            *request.event = event.clone();
            request.durable = true;
        }
    }

    fn ingest_at(
        &mut self,
        event: &SagaChoreographyEvent,
        now_millis: u64,
    ) -> Vec<SagaChoreographyEvent> {
        self.ingest_event_internal(event, now_millis, true, true, &HashSet::new())
    }

    fn ingest_event_internal(
        &mut self,
        event: &SagaChoreographyEvent,
        now_millis: u64,
        record_live_expected: bool,
        evaluate_timeouts: bool,
        delivered_steps: &HashSet<Box<str>>,
    ) -> Vec<SagaChoreographyEvent> {
        if event.context().saga_type.as_ref() != self.policy.saga_type.as_ref() {
            return Vec::new();
        }

        let saga_id = event.context().saga_id;
        let run_started_at = event.context().saga_started_at_millis;

        // Ignore non-resolver-authored ordinary terminals before allocating state
        // or mutating/evicting an active or terminal run.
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

        if self.ignores_undo_progress(event) {
            return Vec::new();
        }

        if let Some(existing) = self.states.get(&saga_id) {
            if run_started_at != existing.run_started_at_millis
                && let SagaChoreographyEvent::SagaQuarantined {
                    reason,
                    step,
                    participant_id,
                    ..
                } = event
            {
                let existing_terminal = existing.terminal_kind();
                if existing_terminal == Some(ParticipantTerminalKind::Quarantined) {
                    return Vec::new();
                }
                if run_started_at > existing.run_started_at_millis && existing_terminal.is_some() {
                    // Existing older run already resolved cleanly; record the
                    // quarantine against the new run without corrupting the old run id.
                    self.remove_deadline_entry(saga_id);
                    self.unlatch_terminal(saga_id);
                    let mut state = SagaResolutionState::new(event.context(), now_millis);
                    state.enter_terminal(ParticipantTerminalKind::Quarantined);
                    self.states.insert(saga_id, state);
                    self.latch_terminal(saga_id);
                    return vec![SagaChoreographyEvent::SagaQuarantined {
                        context: terminal_context(event.context()),
                        reason: reason.clone(),
                        step: step.clone(),
                        participant_id: participant_id.clone(),
                    }];
                }
                // Older uncertainty always fences the existing run (even if
                // already completed/failed); newer uncertainty fences an active run.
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
                self.remove_deadline_entry(saga_id);
                self.states.remove(&saga_id);
                self.unlatch_terminal(saga_id);
            }
        }

        let state = self
            .states
            .entry(saga_id)
            .or_insert_with(|| SagaResolutionState::new(event.context(), now_millis));

        if let ResolutionPhase::Terminal {
            kind,
            had_rollback,
            ref settled_primary_failure,
        } = state.phase
        {
            if matches!(event, SagaChoreographyEvent::SagaQuarantined { .. }) {
                if kind != ParticipantTerminalKind::Quarantined {
                    state.enter_terminal(ParticipantTerminalKind::Quarantined);
                    self.latch_terminal(saga_id);
                }
                return Vec::new();
            }
            let escalates = post_failure_event_escalates(
                kind,
                had_rollback,
                event,
                |step| {
                    let f = state.flags(step);
                    f.contains(StepFlags::COMPLETED)
                        && (f.contains(StepFlags::COMPENSABLE)
                            || f.contains(StepFlags::COMP_COMPLETED))
                },
                |step| state.has_flag(step, StepFlags::IRREVERSIBLE_EFFECT),
                |step, execution_id| state.has_seen_execution(step, execution_id),
                |step| {
                    state.has_flag(step, StepFlags::COMP_COMPLETED)
                        || settled_primary_failure.as_deref() == Some(step)
                },
            );
            if escalates {
                let (step, participant_id, reason) = match event {
                    SagaChoreographyEvent::StepCompleted {
                        context,
                        compensation_available: true,
                        ..
                    } => {
                        let step = context.step_name.clone();
                        let participant_id = participant_for(state, &step);
                        (
                            step,
                            participant_id,
                            Box::from("a compensable effect materialised after rollback resolved"),
                        )
                    }
                    SagaChoreographyEvent::StepCompleted {
                        context,
                        compensation_available: false,
                        has_declared_effect: true,
                        ..
                    } => {
                        let step = context.step_name.clone();
                        let participant_id = participant_for(state, &step);
                        (
                            step.clone(),
                            participant_id,
                            format!(
                                "step={step} completed with an irreversible declared effect after failure/rollback resolved"
                            )
                            .into(),
                        )
                    }
                    SagaChoreographyEvent::StepAccepted {
                        context,
                        participant_id,
                        compensation_available,
                        ..
                    } => {
                        let reason = if *compensation_available {
                            "an accepted compensable effect arrived after rollback resolved"
                        } else {
                            "an accepted step arrived after rollback resolved"
                        };
                        (
                            context.step_name.clone(),
                            participant_id.clone(),
                            Box::from(reason),
                        )
                    }
                    SagaChoreographyEvent::StepFailed {
                        context,
                        participant_id,
                        error,
                        ..
                    } => (
                        context.step_name.clone(),
                        participant_id.clone(),
                        format!(
                            "uncompensated step failure arrived after terminal {kind:?}: {error}"
                        )
                        .into(),
                    ),
                    SagaChoreographyEvent::CompensationFailed {
                        context,
                        participant_id,
                        error,
                        ..
                    } => (
                        context.step_name.clone(),
                        participant_id.clone(),
                        format!("compensation failed after terminal {kind:?}: {error}").into(),
                    ),
                    _ => unreachable!(
                        "post_failure_event_escalates returned true for unexpected event"
                    ),
                };
                state.enter_terminal(ParticipantTerminalKind::Quarantined);
                self.latch_terminal(saga_id);
                return vec![SagaChoreographyEvent::SagaQuarantined {
                    context: terminal_context(event.context()),
                    reason,
                    step,
                    participant_id,
                }];
            }
            warn_if_contradictory_terminal(Some(state), event);
            return Vec::new();
        }

        let out = self.ingest_active_event(
            saga_id,
            event,
            now_millis,
            record_live_expected,
            evaluate_timeouts,
            delivered_steps,
        );
        self.finalize_state_index(saga_id);
        out
    }

    fn ingest_active_event(
        &mut self,
        saga_id: SagaId,
        event: &SagaChoreographyEvent,
        now_millis: u64,
        record_live_expected: bool,
        evaluate_timeouts: bool,
        delivered_steps: &HashSet<Box<str>>,
    ) -> Vec<SagaChoreographyEvent> {
        let state = self.states.get_mut(&saga_id).expect("active saga state");
        let mut out = Vec::new();

        let flow = match event {
            SagaChoreographyEvent::SagaStarted { .. } => {
                if state.saga_started_seen {
                    ActiveEventFlow::EarlyReturn
                } else {
                    let progress = !state.step_flags.values().any(|f| {
                        f.contains(StepFlags::STARTED)
                            || f.contains(StepFlags::COMPLETED)
                            || f.contains(StepFlags::FAILED)
                    });
                    state.saga_started_seen = true;
                    ActiveEventFlow::Continue {
                        made_progress: progress,
                    }
                }
            }
            SagaChoreographyEvent::StepStarted { context } => {
                let step = &context.step_name;
                let f = state.flags(step);
                let is_new = !f.contains(StepFlags::STARTED)
                    && !f.contains(StepFlags::COMPLETED)
                    && !f.contains(StepFlags::FAILED);
                if !is_new {
                    ActiveEventFlow::EarlyReturn
                } else {
                    state.set_flag(step, StepFlags::STARTED);
                    ActiveEventFlow::Continue {
                        made_progress: true,
                    }
                }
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
            } => handle_step_accepted(
                &self.policy,
                state,
                StepAcceptedInput {
                    context,
                    participant_id,
                    execution_id,
                    deadline_at_millis: *deadline_at_millis,
                    hard_deadline_at_millis: *hard_deadline_at_millis,
                    timeouts_enabled: *timeouts_enabled,
                    timeout_outcome,
                    compensation_available: *compensation_available,
                },
                now_millis,
                &mut out,
            ),
            SagaChoreographyEvent::StepCompleted {
                context,
                compensation_available,
                has_declared_effect,
                ..
            } => handle_step_completed(
                &self.policy,
                state,
                context,
                *compensation_available,
                *has_declared_effect,
                now_millis,
                &mut out,
            ),
            SagaChoreographyEvent::StepFailed {
                context,
                participant_id,
                error_code,
                error,
                requires_compensation,
            } => {
                let progress = apply_step_failure(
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
                if !progress {
                    ActiveEventFlow::EarlyReturn
                } else {
                    ActiveEventFlow::Continue {
                        made_progress: true,
                    }
                }
            }
            SagaChoreographyEvent::CompensationStarted { context }
            | SagaChoreographyEvent::CompensationAccepted { context, .. }
            | SagaChoreographyEvent::CompensationCompleted { context }
                if matches!(&state.phase, ResolutionPhase::RollingBack { plan, .. }
                    if !plan.is_requested(context.step_name()))
                    && !state.has_flag(context.step_name(), StepFlags::COMP_COMPLETED) =>
            {
                // A queued owner claims physical work before its turn. Neither
                // crediting the undo nor sending another request is safe.
                return vec![quarantine_undo_conflict(
                    state,
                    context,
                    context.step_name(),
                    "compensation reported before the step's request",
                )];
            }
            SagaChoreographyEvent::CompensationStarted { context } => {
                if !state.set_flag(&context.step_name, StepFlags::COMP_STARTED) {
                    ActiveEventFlow::EarlyReturn
                } else {
                    ActiveEventFlow::Continue {
                        made_progress: true,
                    }
                }
            }
            SagaChoreographyEvent::CompensationAccepted {
                context,
                participant_id,
                execution_id,
                deadline_at_millis,
                hard_deadline_at_millis,
            } => handle_compensation_accepted(
                state,
                context,
                participant_id,
                execution_id,
                *deadline_at_millis,
                *hard_deadline_at_millis,
                &mut out,
            ),
            SagaChoreographyEvent::CompensationCompleted { context } => {
                state.accepted_compensations.remove(context.step_name());
                state.set_flag(context.step_name(), StepFlags::COMP_COMPLETED);
                if let ResolutionPhase::RollingBack { plan, .. } = &mut state.phase {
                    plan.requested = None;
                }
                advance_rollback(&self.policy, state, context, None, None, &mut out);
                ActiveEventFlow::Continue {
                    made_progress: true,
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
                ActiveEventFlow::Continue {
                    made_progress: false,
                }
            }
            SagaChoreographyEvent::CompensationRequested { .. } => {
                handle_compensation_requested(&self.policy, state, event, now_millis, &mut out)
            }
            SagaChoreographyEvent::SagaCompleted { .. }
            | SagaChoreographyEvent::SagaFailed { .. }
            | SagaChoreographyEvent::SagaQuarantined { .. } => {
                // An authoritative terminal event is absorbing: latch before
                // any timeout evaluation can emit a competing outcome.
                if let Some(kind) = event.terminal_kind() {
                    state.enter_terminal(kind);
                }
                ActiveEventFlow::Continue {
                    made_progress: false,
                }
            }
        };
        let ActiveEventFlow::Continue { made_progress } = flow else {
            return out;
        };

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
                record_live_expected,
            );
            release_settled_failure(&self.policy, state, now_millis, &mut out);

            if evaluate_timeouts && !state.is_terminal() {
                out.extend(timeout_events(
                    &self.policy,
                    &self.step_indices,
                    state,
                    now_millis,
                ));
            }
        }

        out
    }

    fn poll_timeouts_at(&mut self, now_millis: u64) -> Vec<SagaChoreographyEvent> {
        if self.last_poll_millis.is_some_and(|prev| now_millis < prev) {
            self.clamp_anchors_to_now(now_millis);
        }
        self.last_poll_millis = Some(now_millis);
        if self.deadline_index.is_empty() || now_millis == 0 {
            return Vec::new();
        }
        let mut due: Vec<(u64, SagaId)> = self
            .deadline_index
            .range(..(now_millis, SagaId::new(0)))
            .copied()
            .collect();
        if due.is_empty() {
            return Vec::new();
        }
        due.sort_unstable_by_key(|&(_, saga_id)| saga_id);

        let mut out = Vec::new();
        for (indexed_at, saga_id) in due {
            self.deadline_index.remove(&(indexed_at, saga_id));
            let Some(state) = self.states.get_mut(&saga_id) else {
                continue;
            };
            state.indexed_deadline = None;
            if state.is_terminal() {
                self.latch_terminal(saga_id);
                continue;
            }
            out.extend(timeout_events(
                &self.policy,
                &self.step_indices,
                state,
                now_millis,
            ));
            self.finalize_state_index(saga_id);
        }
        out
    }

    fn finalize_state_index(&mut self, saga_id: SagaId) {
        if self
            .states
            .get(&saga_id)
            .is_some_and(SagaResolutionState::is_terminal)
        {
            self.latch_terminal(saga_id);
        } else {
            self.sync_deadline_index(saga_id);
        }
    }

    fn remove_deadline_entry(&mut self, saga_id: SagaId) {
        if let Some(state) = self.states.get_mut(&saga_id)
            && let Some(old) = state.indexed_deadline.take()
        {
            self.deadline_index.remove(&(old, saga_id));
        }
    }

    fn sync_deadline_index(&mut self, saga_id: SagaId) {
        let Some(state) = self.states.get_mut(&saga_id) else {
            return;
        };
        if state.is_terminal() {
            if let Some(old) = state.indexed_deadline.take() {
                self.deadline_index.remove(&(old, saga_id));
            }
            return;
        }
        let next = earliest_armed_deadline(&self.policy, state);
        if state.indexed_deadline != next {
            if let Some(old) = state.indexed_deadline.take() {
                self.deadline_index.remove(&(old, saga_id));
            }
            if let Some(ts) = next {
                self.deadline_index.insert((ts, saga_id));
                state.indexed_deadline = Some(ts);
            }
        }
    }

    /// Records a terminal saga in the bounded cache.
    ///
    /// Eviction only bounds resolver memory; it is not a durable replay fence.
    /// Durable terminal fencing is the bus/participant responsibility.
    /// Quarantined runs are never placed in the eviction queue so they remain
    /// live fences until reconciled.
    fn latch_terminal(&mut self, saga_id: SagaId) {
        self.remove_deadline_entry(saga_id);
        if self.states.get(&saga_id).is_some_and(|state| {
            state.terminal_kind() == Some(ParticipantTerminalKind::Quarantined)
        }) {
            self.unlatch_terminal(saga_id);
            return;
        }
        if !self.terminal_latched_set.insert(saga_id) {
            return;
        }

        self.next_latch_gen = self.next_latch_gen.wrapping_add(1).max(1);
        let latch_gen = self.next_latch_gen;
        if let Some(state) = self.states.get_mut(&saga_id) {
            state.latch_gen = latch_gen;
        }
        self.terminal_latched_order.push_back((saga_id, latch_gen));
        while self.terminal_latched_set.len() > self.terminal_latch_retention {
            let Some((evicted, evicted_gen)) = self.terminal_latched_order.pop_front() else {
                break;
            };
            let is_live = self.terminal_latched_set.contains(&evicted)
                && self.states.get(&evicted).is_some_and(|state| {
                    state.latch_gen == evicted_gen
                        && state.terminal_kind() != Some(ParticipantTerminalKind::Quarantined)
                });
            if !is_live {
                continue;
            }
            self.terminal_latched_set.remove(&evicted);
            self.remove_deadline_entry(evicted);
            self.states.remove(&evicted);
        }
        if self.terminal_latched_order.len() > self.terminal_latch_retention.saturating_mul(4)
            && self.terminal_latched_order.len() > self.terminal_latched_set.len().saturating_mul(2)
        {
            let states = &self.states;
            let latched = &self.terminal_latched_set;
            self.terminal_latched_order.retain(|&(id, latch_gen)| {
                latched.contains(&id)
                    && states
                        .get(&id)
                        .is_some_and(|state| state.latch_gen == latch_gen)
            });
        }
    }

    fn unlatch_terminal(&mut self, saga_id: SagaId) {
        if self.terminal_latched_set.remove(&saga_id)
            && let Some(state) = self.states.get_mut(&saga_id)
        {
            state.latch_gen = 0;
        }
    }
}

fn earliest_armed_deadline(policy: &TerminalPolicy, state: &SagaResolutionState) -> Option<u64> {
    if state.is_terminal() {
        return None;
    }
    let mut earliest = state
        .overall_anchor_millis
        .saturating_add(duration_millis_sat(policy.overall_timeout));
    if state.accepted_compensations.is_empty() {
        earliest = earliest.min(
            state
                .last_progress_at_millis
                .saturating_add(duration_millis_sat(policy.stalled_timeout)),
        );
    }
    for comp in state.accepted_compensations.values() {
        earliest = earliest.min(comp.deadline_at_millis.min(comp.hard_deadline_at_millis));
    }
    for step in state.accepted_steps.values() {
        if step.timeouts_enabled {
            earliest = earliest.min(step.deadline_at_millis.min(step.hard_deadline_at_millis));
        }
    }
    Some(earliest)
}

enum ActiveEventFlow {
    EarlyReturn,
    Continue { made_progress: bool },
}

struct StepAcceptedInput<'a> {
    context: &'a SagaContext,
    participant_id: &'a str,
    execution_id: &'a StepExecutionId,
    deadline_at_millis: u64,
    hard_deadline_at_millis: u64,
    timeouts_enabled: bool,
    timeout_outcome: &'a AcceptedStepTimeoutOutcome,
    compensation_available: bool,
}

/// Applies a renewal to an accepted deadline, clamping against `hard_deadline`.
/// Returns `(accepted_or_extended, strictly_extended)`.
fn apply_accepted_deadline_renewal(
    current_deadline: &mut u64,
    hard_deadline: u64,
    incoming_deadline: u64,
) -> (bool, bool) {
    let capped_deadline = incoming_deadline.min(hard_deadline);
    let accepted_or_extended = capped_deadline >= *current_deadline;
    let strictly_extended = capped_deadline > *current_deadline;
    *current_deadline = (*current_deadline).max(capped_deadline);
    (accepted_or_extended, strictly_extended)
}

fn handle_step_accepted(
    policy: &TerminalPolicy,
    state: &mut SagaResolutionState,
    input: StepAcceptedInput<'_>,
    now_millis: u64,
    out: &mut Vec<SagaChoreographyEvent>,
) -> ActiveEventFlow {
    let step_name = input.context.step_name.clone();
    let rollback_owned = state.rollback_owns(&step_name);
    let flags = state.flags(&step_name);
    let settled_during_rollback =
        state.is_rolling_back() && flags.contains(StepFlags::COMP_COMPLETED);
    let settled_forward = flags.contains(StepFlags::COMPLETED) || flags.contains(StepFlags::FAILED);
    if rollback_owned || settled_during_rollback || settled_forward {
        if state.has_seen_execution(&step_name, input.execution_id) {
            return ActiveEventFlow::EarlyReturn;
        }
        state
            .accepted_participants
            .entry(step_name.clone())
            .or_insert_with(|| input.participant_id.into());
        let reason = if rollback_owned {
            format!(
                "new accepted execution_id arrived for rollback-owned step={step_name}: execution_id={}",
                input.execution_id
            )
        } else if state.is_rolling_back() {
            format!(
                "new accepted execution_id arrived during rollback for settled step={step_name}: execution_id={}",
                input.execution_id
            )
        } else {
            format!(
                "new accepted execution_id arrived for settled step={step_name}: execution_id={}",
                input.execution_id
            )
        };
        out.push(SagaChoreographyEvent::SagaQuarantined {
            context: terminal_context(input.context),
            reason: reason.into(),
            step: step_name,
            participant_id: input.participant_id.into(),
        });
        state.enter_terminal(ParticipantTerminalKind::Quarantined);
        return ActiveEventFlow::EarlyReturn;
    }
    if let Some(prev) = state.accepted_steps.get(&step_name)
        && prev.execution_id != *input.execution_id
    {
        let existing_exec = prev.execution_id.clone();
        out.push(SagaChoreographyEvent::SagaQuarantined {
            context: terminal_context(input.context),
            reason: format!(
                "conflicting concurrent accepted execution_id for step={step_name}: existing={existing_exec} incoming={}",
                input.execution_id
            )
            .into(),
            step: step_name,
            participant_id: input.participant_id.into(),
        });
        state.enter_terminal(ParticipantTerminalKind::Quarantined);
        return ActiveEventFlow::EarlyReturn;
    }
    state
        .accepted_participants
        .entry(step_name.clone())
        .or_insert_with(|| input.participant_id.into());
    state.record_seen_execution(&step_name, input.execution_id);
    state.set_flag(&step_name, StepFlags::STARTED);
    let newly_compensable =
        input.compensation_available && state.add_compensable_step(step_name.clone());
    if newly_compensable && state.is_rolling_back() {
        // Late owned effect: it joins the remaining rollback.
        state.last_context = input.context.clone();
        state.last_progress_at_millis = state.last_progress_at_millis.max(now_millis);
        adopt_late_effect(policy, state, &step_name, input.context, out);
        return ActiveEventFlow::EarlyReturn;
    }
    match state.accepted_steps.get_mut(&step_name) {
        Some(prev) => {
            let rearmed = !prev.timeouts_enabled && input.timeouts_enabled;
            let (accepted_or_extended, strictly_extended) = apply_accepted_deadline_renewal(
                &mut prev.deadline_at_millis,
                prev.hard_deadline_at_millis,
                input.deadline_at_millis,
            );
            if accepted_or_extended {
                prev.participant_id = input.participant_id.into();
                if !matches!(
                    prev.timeout_outcome,
                    AcceptedStepTimeoutOutcome::QuarantineSaga
                ) {
                    prev.timeout_outcome = input.timeout_outcome.clone();
                }
            }
            prev.timeouts_enabled |= input.timeouts_enabled;
            if !strictly_extended && !rearmed && !newly_compensable {
                ActiveEventFlow::EarlyReturn
            } else {
                ActiveEventFlow::Continue {
                    made_progress: true,
                }
            }
        }
        None => {
            state.accepted_steps.insert(
                step_name,
                AcceptedStepResolverState {
                    participant_id: input.participant_id.into(),
                    execution_id: input.execution_id.clone(),
                    deadline_at_millis: input.deadline_at_millis,
                    hard_deadline_at_millis: input.hard_deadline_at_millis,
                    timeouts_enabled: input.timeouts_enabled,
                    timeout_outcome: input.timeout_outcome.clone(),
                },
            );
            ActiveEventFlow::Continue {
                made_progress: true,
            }
        }
    }
}

fn handle_step_completed(
    policy: &TerminalPolicy,
    state: &mut SagaResolutionState,
    context: &SagaContext,
    compensation_available: bool,
    has_declared_effect: bool,
    now_millis: u64,
    out: &mut Vec<SagaChoreographyEvent>,
) -> ActiveEventFlow {
    let step_name = context.step_name.clone();
    if state.rollback_owns(&step_name) {
        if !compensation_available && has_declared_effect {
            state.accepted_steps.remove(step_name.as_ref());
            state.set_flag(&step_name, StepFlags::COMPLETED);
            state.set_flag(&step_name, StepFlags::IRREVERSIBLE_EFFECT);
            state.remove_compensable_step(&step_name);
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
            ActiveEventFlow::Continue {
                made_progress: false,
            }
        } else if state.set_flag(&step_name, StepFlags::COMPLETED) {
            // Confirmation changes the order of pending work only. An issued
            // request stays in flight, and duplicates never move a step.
            if compensation_available
                && let ResolutionPhase::RollingBack { plan, .. } = &mut state.phase
                && !plan.is_requested(&step_name)
            {
                plan.queue.retain(|step| step != &step_name);
                plan.queue.push_front(step_name);
            }
            state.last_context = context.clone();
            state.last_progress_at_millis = state.last_progress_at_millis.max(now_millis);
            ActiveEventFlow::EarlyReturn
        } else {
            ActiveEventFlow::EarlyReturn
        }
    } else if state.has_flag(&step_name, StepFlags::FAILED) {
        if !compensation_available && !has_declared_effect {
            return ActiveEventFlow::EarlyReturn;
        }
        let first_completion = !state.has_flag(&step_name, StepFlags::COMPLETED);
        if !first_completion && !state.is_rolling_back() {
            return ActiveEventFlow::EarlyReturn;
        }
        state.accepted_steps.remove(step_name.as_ref());
        state.set_flag(&step_name, StepFlags::STARTED);
        state.set_flag(&step_name, StepFlags::COMPLETED);
        match &state.phase {
            ResolutionPhase::Forward { .. } => {
                if compensation_available {
                    state.add_compensable_step(step_name.clone());
                } else if has_declared_effect {
                    state.set_flag(&step_name, StepFlags::IRREVERSIBLE_EFFECT);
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
                ActiveEventFlow::Continue {
                    made_progress: first_completion,
                }
            }
            ResolutionPhase::RollingBack { .. } => {
                if !handle_step_completed_during_rollback(
                    policy,
                    state,
                    context,
                    compensation_available,
                    has_declared_effect,
                    first_completion,
                    out,
                ) {
                    ActiveEventFlow::EarlyReturn
                } else {
                    ActiveEventFlow::Continue {
                        made_progress: first_completion,
                    }
                }
            }
            ResolutionPhase::Terminal { .. } => ActiveEventFlow::EarlyReturn,
        }
    } else {
        let f = state.flags(&step_name);
        let first_completion = !f.contains(StepFlags::COMPLETED);
        if !first_completion {
            let newly_compensable = compensation_available
                && !f.contains(StepFlags::COMPENSABLE)
                && !f.contains(StepFlags::COMP_COMPLETED);
            let newly_irreversible = !compensation_available
                && has_declared_effect
                && !f.contains(StepFlags::IRREVERSIBLE_EFFECT);
            if !newly_compensable && !newly_irreversible {
                return ActiveEventFlow::EarlyReturn;
            }
        }
        state.accepted_steps.remove(step_name.as_ref());
        state.set_flag(&step_name, StepFlags::STARTED);
        state.set_flag(&step_name, StepFlags::COMPLETED);

        match &state.phase {
            ResolutionPhase::RollingBack { .. } => {
                if !handle_step_completed_during_rollback(
                    policy,
                    state,
                    context,
                    compensation_available,
                    has_declared_effect,
                    first_completion,
                    out,
                ) {
                    ActiveEventFlow::EarlyReturn
                } else {
                    ActiveEventFlow::Continue {
                        made_progress: true,
                    }
                }
            }
            ResolutionPhase::Forward { held_failure, .. } => {
                let held_is_none = held_failure.is_none();
                if compensation_available {
                    if !state.has_flag(&step_name, StepFlags::COMP_COMPLETED) {
                        // Acceptance reserved a possible undo. Rank the actual
                        // effect by its first confirmation, not its acceptance.
                        if first_completion && state.has_compensable_step(&step_name) {
                            state.remove_compensable_step(&step_name);
                        }
                        state.add_compensable_step(step_name);
                    }
                } else {
                    state.remove_compensable_step(&step_name);
                    if has_declared_effect {
                        state.set_flag(&step_name, StepFlags::IRREVERSIBLE_EFFECT);
                    }
                }
                // A failure of record absorbs later forward success.
                if held_is_none
                    && policy.is_success_satisfied_with(|s| state.has_flag(s, StepFlags::COMPLETED))
                {
                    if let Some(failed_step) = uncompensated_failed_step(state).map(Box::from) {
                        let failure = match &mut state.phase {
                            ResolutionPhase::Forward {
                                pending_failed_compensation,
                                ..
                            } => pending_failed_compensation
                                .take()
                                .filter(|f| f.step_name == failed_step),
                            _ => None,
                        }
                        .unwrap_or_else(|| SagaFailureDetails {
                            step_name: failed_step.clone(),
                            participant_id: participant_for(state, &failed_step),
                            error_code: None,
                            error_message: format!(
                                "uncompensated failed step={failed_step} prevented saga completion"
                            )
                            .into(),
                            at_millis: context.event_timestamp_millis,
                        });
                        hold_step_failure(
                            state,
                            context,
                            failure.participant_id,
                            failure.error_code,
                            failure.error_message,
                            true,
                        );
                        if let ResolutionPhase::Forward {
                            held_failure: Some(held),
                            ..
                        } = &mut state.phase
                        {
                            held.failure.step_name = failure.step_name;
                            held.failure.at_millis = failure.at_millis;
                        }
                    } else {
                        out.push(SagaChoreographyEvent::SagaCompleted {
                            context: terminal_context(context),
                        });
                        state.enter_terminal(ParticipantTerminalKind::Completed);
                    }
                }
                ActiveEventFlow::Continue {
                    made_progress: true,
                }
            }
            ResolutionPhase::Terminal { .. } => ActiveEventFlow::EarlyReturn,
        }
    }
}

fn handle_compensation_accepted(
    state: &mut SagaResolutionState,
    context: &SagaContext,
    participant_id: &str,
    execution_id: &StepExecutionId,
    deadline_at_millis: u64,
    hard_deadline_at_millis: u64,
    out: &mut Vec<SagaChoreographyEvent>,
) -> ActiveEventFlow {
    if state.has_flag(&context.step_name, StepFlags::COMP_COMPLETED) {
        if state.has_seen_comp_execution(&context.step_name, execution_id) {
            return ActiveEventFlow::EarlyReturn;
        }
        let step = context.step_name.clone();
        out.push(SagaChoreographyEvent::SagaQuarantined {
            context: terminal_context(context),
            reason: format!(
                "new accepted execution_id arrived for already-completed compensation step={step}: execution_id={execution_id}"
            )
            .into(),
            step,
            participant_id: participant_id.into(),
        });
        state.enter_terminal(ParticipantTerminalKind::Quarantined);
        return ActiveEventFlow::EarlyReturn;
    }
    let is_active_owner = matches!(
        &state.phase,
        ResolutionPhase::RollingBack { plan, .. } if plan.is_requested(&context.step_name)
    );
    if !is_active_owner {
        return ActiveEventFlow::EarlyReturn;
    }
    if let Some(prev) = state.accepted_compensations.get(&context.step_name)
        && prev.execution_id != *execution_id
    {
        let existing_exec = prev.execution_id.clone();
        let step = context.step_name.clone();
        out.push(SagaChoreographyEvent::SagaQuarantined {
            context: terminal_context(context),
            reason: format!(
                "conflicting concurrent accepted execution_id for compensation step={step}: existing={existing_exec} incoming={execution_id}"
            )
            .into(),
            step,
            participant_id: participant_id.into(),
        });
        state.enter_terminal(ParticipantTerminalKind::Quarantined);
        return ActiveEventFlow::EarlyReturn;
    }
    state.record_seen_comp_execution(&context.step_name, execution_id);
    match state.accepted_compensations.get_mut(&context.step_name) {
        Some(prev) => {
            let (accepted_or_extended, strictly_extended) = apply_accepted_deadline_renewal(
                &mut prev.deadline_at_millis,
                prev.hard_deadline_at_millis,
                deadline_at_millis,
            );
            if accepted_or_extended {
                prev.participant_id = participant_id.into();
            }
            if !strictly_extended {
                ActiveEventFlow::EarlyReturn
            } else {
                ActiveEventFlow::Continue {
                    made_progress: true,
                }
            }
        }
        None => {
            state.accepted_compensations.insert(
                context.step_name.clone(),
                AcceptedCompensationResolverState {
                    participant_id: participant_id.into(),
                    execution_id: execution_id.clone(),
                    deadline_at_millis,
                    hard_deadline_at_millis,
                },
            );
            ActiveEventFlow::Continue {
                made_progress: true,
            }
        }
    }
}

fn handle_compensation_requested(
    policy: &TerminalPolicy,
    state: &mut SagaResolutionState,
    event: &SagaChoreographyEvent,
    now_millis: u64,
    out: &mut Vec<SagaChoreographyEvent>,
) -> ActiveEventFlow {
    let SagaChoreographyEvent::CompensationRequested {
        context,
        failure,
        reason,
        steps_to_compensate,
        ..
    } = event
    else {
        unreachable!("expected a compensation request")
    };
    // An older journal may have issued a different head. Replaying a newly
    // computed head over that request could run two undos concurrently.
    if let Some(owner) = compensation_request_owner(event)
        && !state.has_flag(owner, StepFlags::COMP_COMPLETED)
        && let ResolutionPhase::RollingBack { plan, .. } = &state.phase
        && plan.requested.is_some()
        && !plan.is_requested(owner)
    {
        out.push(quarantine_undo_conflict(
            state,
            context,
            owner,
            "recorded compensation request conflicts with outstanding owner",
        ));
        return ActiveEventFlow::EarlyReturn;
    }
    let mut changed = false;
    if !state.is_rolling_back() {
        // Adopt an externally issued request via begin_rollback so
        // queued steps drop forward accepted timeouts and rollback
        // receives its own budget (without pulling anchors backward).
        let primary_failure = state
            .primary_failure()
            .cloned()
            .unwrap_or_else(|| failure.clone());
        let primary_requires_compensation = match &state.phase {
            ResolutionPhase::Forward {
                held_failure: Some(held),
                ..
            } => held.requires_compensation,
            _ => state.has_compensable_step(&primary_failure.step_name),
        };
        let timeout_reason =
            (primary_failure.step_name.as_ref() == TERMINAL_RESOLVER_STEP).then(|| reason.clone());
        let anchor = state.overall_anchor_millis.max(now_millis);
        begin_rollback(
            state,
            primary_failure,
            primary_requires_compensation,
            reason.clone(),
            timeout_reason,
            anchor,
        );
        changed = true;
    }
    for step in steps_to_compensate {
        if step.is_empty() || step.as_ref() == TERMINAL_RESOLVER_STEP {
            continue;
        }
        if state.accepted_steps.remove(step.as_ref()).is_some() {
            changed = true;
        }
        if state.has_flag(step.as_ref(), StepFlags::COMP_COMPLETED) {
            continue;
        }
        if let ResolutionPhase::RollingBack { plan, .. } = &mut state.phase {
            if plan.requested.is_none() {
                plan.queue.retain(|queued| queued != step);
                let mut request = event.clone();
                if let SagaChoreographyEvent::CompensationRequested {
                    steps_to_compensate,
                    ..
                } = &mut request
                    && steps_to_compensate.first() != Some(step)
                {
                    // Only the first recipient of a legacy multi-step request
                    // can act on it. A later owner needs its own request.
                    *steps_to_compensate = vec![step.clone()];
                }
                plan.requested = Some(OutstandingCompensation {
                    event: Box::new(request),
                    durable: false,
                });
                changed = true;
            } else if !plan.is_requested(step) && !plan.queue.contains(step) {
                plan.queue.push_back(step.clone());
                changed = true;
            }
        }
    }
    if !changed {
        return ActiveEventFlow::EarlyReturn;
    }
    advance_rollback(policy, state, context, None, None, out);
    ActiveEventFlow::Continue {
        made_progress: true,
    }
}

fn handle_step_completed_during_rollback(
    policy: &TerminalPolicy,
    state: &mut SagaResolutionState,
    context: &SagaContext,
    compensation_available: bool,
    has_declared_effect: bool,
    first_completion: bool,
    out: &mut Vec<SagaChoreographyEvent>,
) -> bool {
    let step_name = context.step_name();
    if !compensation_available && has_declared_effect {
        if !first_completion && state.has_flag(step_name, StepFlags::IRREVERSIBLE_EFFECT) {
            return false;
        }
        state.remove_compensable_step(step_name);
        state.set_flag(step_name, StepFlags::IRREVERSIBLE_EFFECT);
        let suffix = if state.has_flag(step_name, StepFlags::FAILED) {
            "after reporting failure during rollback"
        } else {
            "during rollback"
        };
        out.push(SagaChoreographyEvent::SagaQuarantined {
            context: terminal_context(context),
            reason: format!(
                "step={step_name} completed with an irreversible declared effect {suffix}"
            )
            .into(),
            step: Box::from(step_name),
            participant_id: participant_for(state, step_name),
        });
        state.enter_terminal(ParticipantTerminalKind::Quarantined);
        return true;
    }
    if !compensation_available {
        if !first_completion {
            return false;
        }
        state.remove_compensable_step(step_name);
        return true;
    }
    if state.has_flag(step_name, StepFlags::COMP_COMPLETED) {
        if !first_completion {
            return false;
        }
        out.push(SagaChoreographyEvent::SagaQuarantined {
            context: terminal_context(context),
            reason: format!(
                "step={step_name} completed with a compensable effect after its compensation already finished"
            )
            .into(),
            step: Box::from(step_name),
            participant_id: participant_for(state, step_name),
        });
        state.enter_terminal(ParticipantTerminalKind::Quarantined);
        return true;
    }
    if state.add_compensable_step(Box::from(step_name)) {
        adopt_late_effect(policy, state, step_name, context, out);
        return true;
    }
    first_completion
}

fn uncompensated_failed_step(state: &SagaResolutionState) -> Option<&str> {
    state
        .compensable_steps
        .iter()
        .find(|step| {
            let f = state.flags(step.as_ref());
            f.contains(StepFlags::FAILED) && !f.contains(StepFlags::COMP_COMPLETED)
        })
        .map(AsRef::as_ref)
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
    let f = state.flags(step_name.as_ref());
    if f.contains(StepFlags::COMPLETED) {
        let has_prior_effect = f.contains(StepFlags::COMPENSABLE)
            || f.contains(StepFlags::IRREVERSIBLE_EFFECT)
            || f.contains(StepFlags::COMP_COMPLETED);
        if !has_prior_effect && !input.requires_compensation {
            return false;
        }
        let added_compensable = if input.requires_compensation
            && !f.contains(StepFlags::COMP_COMPLETED)
            && !f.contains(StepFlags::IRREVERSIBLE_EFFECT)
        {
            state.add_compensable_step(step_name.clone())
        } else {
            false
        };
        if state.is_rolling_back()
            && !f.contains(StepFlags::IRREVERSIBLE_EFFECT)
            && !f.contains(StepFlags::COMP_COMPLETED)
        {
            if added_compensable {
                adopt_late_effect(policy, state, step_name, input.context, out);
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
    state.set_flag(step_name.as_ref(), StepFlags::STARTED);
    let newly_failed = state.set_flag(step_name.as_ref(), StepFlags::FAILED);
    if newly_failed {
        close_definitive_accepted_potential(state, input.context, input.requires_compensation);
    }
    let authorized = policy.failure_authority.is_authorized(step_name.as_ref());
    let upgrades_pending_failure = match &mut state.phase {
        ResolutionPhase::Forward {
            held_failure: Some(held),
            ..
        } if held.failure.step_name == *step_name
            && !held.requires_compensation
            && input.requires_compensation =>
        {
            held.requires_compensation = true;
            true
        }
        ResolutionPhase::RollingBack {
            failure,
            primary_requires_compensation,
            ..
        } if failure.step_name == *step_name
            && !*primary_requires_compensation
            && input.requires_compensation =>
        {
            *primary_requires_compensation = true;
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
        && !state.has_flag(step_name.as_ref(), StepFlags::COMP_COMPLETED)
        && state.add_compensable_step(step_name.clone())
    {
        newly_compensable = true;
        if let ResolutionPhase::Forward {
            pending_failed_compensation,
            ..
        } = &mut state.phase
            && pending_failed_compensation.is_none()
        {
            *pending_failed_compensation = Some(SagaFailureDetails {
                step_name: step_name.clone(),
                participant_id: input.participant_id.clone(),
                error_code: input.error_code.clone(),
                error_message: input.error.clone(),
                at_millis: input.context.event_timestamp_millis,
            });
        }
        if state.is_rolling_back() {
            adopt_late_effect(policy, state, step_name, input.context, out);
        }
    }
    let should_hold = authorized
        || (input.check_unwinnable_dag && is_workflow_unwinnable(policy, &state.step_flags));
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
    step_flags: &HashMap<Box<str>, StepFlags>,
) -> bool {
    if policy.workflow_steps.is_empty() {
        return false;
    }
    !crate::workflow_contract::workflow_satisfiable_with_completed(
        &policy.workflow_steps,
        &policy.success_criteria,
        |step_name| {
            let f = step_flags.get(step_name).copied().unwrap_or_default();
            !f.contains(StepFlags::FAILED) || f.contains(StepFlags::COMPLETED)
        },
        |step_name| {
            step_flags
                .get(step_name)
                .is_some_and(|f| f.contains(StepFlags::COMPLETED))
        },
    )
}

fn participant_for(state: &SagaResolutionState, step: &str) -> Box<str> {
    state
        .accepted_participants
        .get(step)
        .cloned()
        .unwrap_or_else(|| "unknown".into())
}

fn quarantine_undo_conflict(
    state: &mut SagaResolutionState,
    context: &SagaContext,
    step: &str,
    reason: &str,
) -> SagaChoreographyEvent {
    let event = SagaChoreographyEvent::SagaQuarantined {
        context: terminal_context(context),
        reason: format!("{reason}: step={step}; reconciliation required").into(),
        step: step.into(),
        participant_id: participant_for(state, step),
    };
    state.enter_terminal(ParticipantTerminalKind::Quarantined);
    event
}

fn adopt_late_effect(
    policy: &TerminalPolicy,
    state: &mut SagaResolutionState,
    step: &str,
    context: &SagaContext,
    out: &mut Vec<SagaChoreographyEvent>,
) {
    // Only new evidence can invalidate a previously issued undo. Preserve
    // already-recorded requests and acknowledgements in legacy histories.
    let ancestors = policy.rollback_prerequisites(std::iter::once(step));
    let issued = |parent: &&str| {
        state.has_flag(parent, StepFlags::COMP_COMPLETED)
            || matches!(&state.phase, ResolutionPhase::RollingBack { plan, .. } if plan.is_requested(parent))
    };
    if let Some(parent) = ancestors.into_iter().filter(issued).min() {
        out.push(quarantine_undo_conflict(
            state,
            context,
            parent,
            "prerequisite undo already issued before dependent effect",
        ));
        return;
    }
    state.accepted_steps.remove(step);
    if let ResolutionPhase::RollingBack { plan, .. } = &mut state.phase
        && !plan.owns(step)
    {
        plan.queue.push_front(step.into());
    }
    advance_rollback(policy, state, context, None, None, out);
}

/// Issues the next singleton undo request, or resolves the saga when the plan
/// is exhausted. Never issues a request while one is still outstanding.
fn advance_rollback(
    policy: &TerminalPolicy,
    state: &mut SagaResolutionState,
    context: &SagaContext,
    timestamp_override: Option<u64>,
    quarantine_prefix: Option<&str>,
    out: &mut Vec<SagaChoreographyEvent>,
) {
    let ResolutionPhase::RollingBack { failure, plan, .. } = &mut state.phase else {
        return;
    };
    if plan.requested.is_some() {
        return;
    }
    if !plan.queue.is_empty() {
        let blocked = if plan.queue.len() == 1 {
            HashSet::new()
        } else {
            policy.rollback_prerequisites(plan.queue.iter().map(Box::as_ref))
        };
        let Some(index) = plan
            .queue
            .iter()
            .position(|step| !blocked.contains(step.as_ref()))
        else {
            out.push(quarantine_undo_conflict(
                state,
                context,
                context.step_name(),
                "no eligible rollback owner",
            ));
            return;
        };
        let step = plan.queue.remove(index).expect("selected queue entry");
        let event = SagaChoreographyEvent::CompensationRequested {
            context: make_terminal_context(context, timestamp_override),
            failed_step: failure.step_name.clone(),
            reason: plan.reason.clone(),
            failure: failure.clone(),
            steps_to_compensate: vec![step],
        };
        plan.requested = Some(OutstandingCompensation {
            event: Box::new(event.clone()),
            durable: false,
        });
        out.push(event);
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
    if state.has_any_flag(StepFlags::IRREVERSIBLE_EFFECT) {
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
    primary_requires_compensation: bool,
    reason: Box<str>,
    timeout_reason: Option<Box<str>>,
    now_millis: u64,
) {
    let queue: VecDeque<Box<str>> = state
        .compensable_steps
        .iter()
        .rev()
        .filter(|step| !state.has_flag(step.as_ref(), StepFlags::COMP_COMPLETED))
        .cloned()
        .collect();
    for step in &queue {
        state.accepted_steps.remove(step.as_ref());
    }
    state.overall_anchor_millis = state.overall_anchor_millis.max(now_millis);
    state.last_progress_at_millis = state.last_progress_at_millis.max(now_millis);
    state.phase = ResolutionPhase::RollingBack {
        failure,
        primary_requires_compensation,
        plan: RollbackPlan {
            queue,
            requested: None,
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
    context.next_step_unchecked(TERMINAL_RESOLVER_STEP)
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
    step_indices: &HashMap<Box<str>, usize>,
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
    resolve_generic_timeout(policy, step_indices, state, now_millis)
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
    let (step_name, hard_timeout) = state
        .accepted_compensations
        .iter()
        .filter_map(|(step_name, accepted)| {
            if now_millis > accepted.hard_deadline_at_millis {
                Some((accepted.hard_deadline_at_millis, step_name, true))
            } else if now_millis > accepted.deadline_at_millis {
                Some((accepted.deadline_at_millis, step_name, false))
            } else {
                None
            }
        })
        .min_by(|(ld, ls, _), (rd, rs, _)| ld.cmp(rd).then_with(|| ls.cmp(rs)))
        .map(|(_, step_name, hard_timeout)| (step_name.clone(), hard_timeout))?;
    let accepted = state.accepted_compensations.remove(step_name.as_ref())?;
    let timeout_kind = timeout_kind_label(hard_timeout);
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
    let mut last_failed_context = None;
    for (_, step_name, accepted, hard_timeout) in expired {
        let timeout_kind = timeout_kind_label(hard_timeout);
        let mut context = state.last_context.next_step_unchecked(step_name.clone());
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
                if apply_step_failure(
                    policy,
                    state,
                    StepFailureInput {
                        context: &context,
                        participant_id: accepted.participant_id,
                        error_code: Some(timeout_kind.into()),
                        error: reason,
                        requires_compensation,
                        check_unwinnable_dag: true,
                    },
                    &mut timeout_events,
                ) {
                    last_failed_context = Some(context);
                    state.last_progress_at_millis = state.last_progress_at_millis.max(now_millis);
                }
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
    if let Some(context) = last_failed_context {
        state.last_context = context;
    }
    release_settled_failure(policy, state, now_millis, &mut timeout_events);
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
        || state.has_flag(&context.step_name, StepFlags::COMPLETED)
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
    state.remove_compensable_step(step);
}

/// Records the first authorized (or DAG-fatal) failure. It does not decide the
/// saga yet: see [`release_settled_failure`]. A later failure never replaces it,
/// and a failure during rollback cannot re-plan or skip the undo obligations.
fn hold_step_failure(
    state: &mut SagaResolutionState,
    context: &SagaContext,
    participant_id: Box<str>,
    error_code: Option<Box<str>>,
    error: Box<str>,
    requires_compensation: bool,
) {
    let ResolutionPhase::Forward { held_failure, .. } = &mut state.phase else {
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
    if delivered_steps.is_empty() {
        return;
    }
    // Older histories can include work triggered during a held failure. Replay
    // can wait for its recorded disposition, but speculative expectations are
    // cleared at activation and never authorize a fresh claim.
    match state.phase {
        ResolutionPhase::Forward {
            held_failure: None, ..
        } => {}
        ResolutionPhase::Forward { .. } if !record_live_expected => {}
        _ => return,
    }
    let trigger = match event {
        SagaChoreographyEvent::SagaStarted { .. } => None,
        SagaChoreographyEvent::StepCompleted { context, .. } => {
            let completed = context.step_name.as_ref();
            if !crate::workflow_contract::workflow_step_reachable_with(
                &policy.workflow_steps,
                completed,
                |step| state.has_flag(step, StepFlags::COMPLETED),
            ) {
                return;
            }
            Some(completed)
        }
        _ => return,
    };
    for step in policy.workflow_steps.iter() {
        let triggered = match trigger {
            None => step.depends_on.is_on_saga_start(),
            Some(completed) => step.depends_on.is_satisfied_by(completed),
        };
        if triggered
            && delivered_steps.contains(step.step_name)
            && (trigger.is_none()
                || crate::workflow_contract::workflow_step_reachable_with(
                    &policy.workflow_steps,
                    step.step_name,
                    |name| name == step.step_name || state.has_flag(name, StepFlags::COMPLETED),
                ))
        {
            let step_name: Box<str> = step.step_name.into();
            if record_live_expected
                && let Some(live_expected) = state.restored_live_expected.as_mut()
            {
                live_expected.insert(step_name.clone());
            }
            state.set_flag(step_name.as_ref(), StepFlags::EXPECTED);
        }
    }
}

/// Forward work that can still settle by itself: steps about to run, and steps
/// started or accepted without a result. Accepted work that can already be undone
/// is excluded: rollback resolves it without waiting for the remote result.
fn has_unsettled_work(state: &SagaResolutionState) -> bool {
    let resolved_failure = state
        .primary_failure()
        .map(|failure| failure.step_name.as_ref());
    state.step_flags.iter().any(|(step, f)| {
        let expected_unstarted = f.contains(StepFlags::EXPECTED)
            && !f.contains(StepFlags::STARTED)
            && !f.contains(StepFlags::COMPLETED)
            && !f.contains(StepFlags::FAILED);
        let started_unsettled = f.contains(StepFlags::STARTED)
            && !f.contains(StepFlags::COMPLETED)
            && !f.contains(StepFlags::FAILED)
            && !f.contains(StepFlags::COMP_COMPLETED)
            && Some(step.as_ref()) != resolved_failure
            && step.as_ref() != TERMINAL_RESOLVER_STEP
            && !(state.accepted_steps.contains_key(step) && f.contains(StepFlags::COMPENSABLE));
        expected_unstarted || started_unsettled
    })
}

/// Lets a held failure decide the saga once no forward work is in flight, so a
/// running sibling's effect is undone rather than stranded, and dependents are
/// undone before what they depend on.
fn release_settled_failure(
    policy: &TerminalPolicy,
    state: &mut SagaResolutionState,
    now_millis: u64,
    out: &mut Vec<SagaChoreographyEvent>,
) {
    if matches!(
        state.phase,
        ResolutionPhase::Forward {
            held_failure: Some(_),
            ..
        }
    ) && !has_unsettled_work(state)
    {
        release_held_failure(policy, state, now_millis, None, None, out);
    }
}

fn release_held_failure(
    policy: &TerminalPolicy,
    state: &mut SagaResolutionState,
    rollback_anchor_millis: u64,
    timestamp_override: Option<u64>,
    quarantine_prefix: Option<&str>,
    out: &mut Vec<SagaChoreographyEvent>,
) {
    let ResolutionPhase::Forward { held_failure, .. } = &mut state.phase else {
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
        begin_rollback(
            state,
            failure,
            requires_compensation,
            error,
            None,
            rollback_anchor_millis,
        );
        advance_rollback(
            policy,
            state,
            &context,
            timestamp_override,
            quarantine_prefix,
            out,
        );
    } else {
        let reason = if requires_compensation {
            "step failed and no compensations were pending".into()
        } else {
            error
        };
        let settled_step = requires_compensation.then(|| failure.step_name.clone());
        resolve_without_undo(
            state,
            &context,
            timestamp_override,
            quarantine_prefix,
            reason,
            failure,
            out,
        );
        if let ResolutionPhase::Terminal {
            kind: ParticipantTerminalKind::Failed,
            settled_primary_failure,
            ..
        } = &mut state.phase
        {
            *settled_primary_failure = settled_step;
        }
    }
}

fn has_pending_effects(state: &SagaResolutionState) -> bool {
    state
        .compensable_steps
        .iter()
        .any(|step| !state.has_flag(step.as_ref(), StepFlags::COMP_COMPLETED))
}

/// Forward work whose outcome is unknown: started, accepted or acked but
/// neither completed, failed nor undone. It may still materialise an effect, so no
/// ordinary terminal may be issued while any remains. Sorted for determinism.
fn uncertain_steps(state: &SagaResolutionState) -> Vec<Box<str>> {
    let resolved_failure = state
        .primary_failure()
        .map(|failure| failure.step_name.as_ref());
    let mut steps: Vec<Box<str>> = state
        .step_flags
        .iter()
        .filter(|&(step, f)| {
            f.contains(StepFlags::STARTED)
                && !f.contains(StepFlags::COMPLETED)
                && !f.contains(StepFlags::FAILED)
                && !f.contains(StepFlags::COMP_COMPLETED)
                && Some(step.as_ref()) != resolved_failure
                && step.as_ref() != TERMINAL_RESOLVER_STEP
        })
        .map(|(step, _)| step.clone())
        .collect();
    steps.sort_unstable();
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
    let mut irreversible: Vec<Box<str>> = state
        .step_flags
        .iter()
        .filter(|&(_, f)| f.contains(StepFlags::IRREVERSIBLE_EFFECT))
        .map(|(step, _)| step.clone())
        .collect();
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
    if state.has_any_flag(StepFlags::IRREVERSIBLE_EFFECT) {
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

fn step_label(step: &SagaWorkflowStepContract) -> String {
    format!("{}({})", step.step_name, step.participant_id)
}

fn missing_dependencies(
    depends_on: DependencySpec,
    state: &SagaResolutionState,
) -> Vec<&'static str> {
    match depends_on {
        DependencySpec::OnSagaStart => Vec::new(),
        DependencySpec::After(step) => {
            if state.has_flag(step, StepFlags::COMPLETED) {
                Vec::new()
            } else {
                vec![step]
            }
        }
        DependencySpec::AnyOf(steps) => {
            if steps
                .iter()
                .any(|step| state.has_flag(step, StepFlags::COMPLETED))
            {
                Vec::new()
            } else {
                steps.to_vec()
            }
        }
        DependencySpec::AllOf(steps) => steps
            .iter()
            .filter(|step| !state.has_flag(step, StepFlags::COMPLETED))
            .copied()
            .collect(),
    }
}

struct BlockerScan {
    ready_not_started: Vec<String>,
    started_not_completed: Vec<String>,
    blocked_steps: Vec<String>,
    visited: HashSet<Box<str>>,
}

fn collect_step_blockers(
    step_name: &str,
    workflow_steps: &[SagaWorkflowStepContract],
    step_indices: &HashMap<Box<str>, usize>,
    state: &SagaResolutionState,
    scan: &mut BlockerScan,
) {
    let f = state.flags(step_name);
    if f.contains(StepFlags::COMPLETED) || f.contains(StepFlags::FAILED) {
        return;
    }
    if !scan.visited.insert(step_name.into()) {
        return;
    }

    let Some(&idx) = step_indices.get(step_name) else {
        scan.ready_not_started.push(step_name.to_string());
        return;
    };
    let step = &workflow_steps[idx];

    if f.contains(StepFlags::STARTED) {
        scan.started_not_completed.push(step_label(step));
        return;
    }

    let missing_deps = missing_dependencies(step.depends_on, state);
    if missing_deps.is_empty() {
        scan.ready_not_started.push(step_label(step));
        return;
    }

    scan.blocked_steps
        .push(format!("{}<-{}", step_label(step), missing_deps.join("+")));
    for &dependency in crate::workflow_contract::dependency_steps(&step.depends_on) {
        collect_step_blockers(dependency, workflow_steps, step_indices, state, scan);
    }
}

fn timeout_diagnostics(
    policy: &TerminalPolicy,
    step_indices: &HashMap<Box<str>, usize>,
    state: &SagaResolutionState,
) -> TimeoutDiagnostics {
    let mut missing = policy
        .success_criteria
        .missing_required_steps_with(|s| state.has_flag(s, StepFlags::COMPLETED))
        .iter()
        .map(|step| step.to_string())
        .collect::<Vec<_>>();
    missing.sort_unstable();

    let mut scan = BlockerScan {
        ready_not_started: Vec::new(),
        started_not_completed: Vec::new(),
        blocked_steps: Vec::new(),
        visited: HashSet::new(),
    };
    for step in &missing {
        collect_step_blockers(step, &policy.workflow_steps, step_indices, state, &mut scan);
    }

    scan.ready_not_started.sort_unstable();
    scan.ready_not_started.dedup();
    scan.started_not_completed.sort_unstable();
    scan.started_not_completed.dedup();
    scan.blocked_steps.sort_unstable();
    scan.blocked_steps.dedup();

    TimeoutDiagnostics {
        missing_steps: missing.join(","),
        ready_not_started: scan.ready_not_started.join(","),
        started_not_completed: scan.started_not_completed.join(","),
        blocked_steps: scan.blocked_steps.join(","),
        completed_steps: state.sorted_steps_with(StepFlags::COMPLETED),
        started_steps: state.sorted_steps_with(StepFlags::STARTED),
        failed_steps: state.sorted_steps_with(StepFlags::FAILED),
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
    step_indices: &HashMap<Box<str>, usize>,
    state: &mut SagaResolutionState,
    now_millis: u64,
) -> Vec<SagaChoreographyEvent> {
    let Some((kind, prefix)) = expired_budget(policy, state, now_millis) else {
        return Vec::new();
    };
    let diagnostic = timeout_diagnostics(policy, step_indices, state);
    emit_timeout_diagnostic(policy, state, kind, &diagnostic);
    let reason: Box<str> = diagnostic.reason(prefix, &policy.policy_id).into();
    let context = terminal_context_at(&state.last_context, now_millis);

    if let ResolutionPhase::RollingBack { plan, .. } = &state.phase {
        let step = plan
            .requested
            .as_ref()
            .map(|request| Box::from(request.owner()))
            .or_else(|| plan.queue.front().cloned())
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
            held_failure: Some(_),
            ..
        }
    ) {
        // In-flight work never settled. Undo the known effects now; whatever is
        // still irreversible or unresolved afterwards quarantines. Undo gets its own budgets.
        state.overall_anchor_millis = state.overall_anchor_millis.max(now_millis);
        state.last_progress_at_millis = state.last_progress_at_millis.max(now_millis);
        let mut out = Vec::new();
        release_held_failure(
            policy,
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
        begin_rollback(
            state,
            failure,
            false,
            reason.clone(),
            Some(reason),
            now_millis,
        );
        let mut out = Vec::new();
        let last = state.last_context.clone();
        advance_rollback(policy, state, &last, Some(now_millis), None, &mut out);
        return out;
    }

    let uncertain = uncertain_steps(state);
    let mut out = Vec::new();
    if state.has_any_flag(StepFlags::IRREVERSIBLE_EFFECT) {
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
