use std::collections::{HashMap, HashSet};

use crate::{DependencySpec, SuccessCriteria, TerminalPolicy};

/// Maximum permitted byte length for a `saga_type` topic string.
pub const MAX_SAGA_TYPE_BYTES: usize = 100;

/// Validates a `saga_type` topic string for safe bus and journal addressing.
pub(crate) fn validate_saga_topic(topic: &str) -> Result<(), &'static str> {
    if topic.is_empty() {
        return Err("saga_type cannot be empty");
    }
    if topic.len() > MAX_SAGA_TYPE_BYTES {
        return Err("saga_type exceeds maximum length (100 bytes)");
    }
    if !topic.is_ascii() {
        return Err("saga_type must be ASCII");
    }
    if topic
        .bytes()
        .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
    {
        return Err("saga_type cannot contain whitespace or control characters");
    }
    Ok(())
}

/// Static descriptor for a single step in a saga workflow contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SagaWorkflowStepContract {
    /// Unique name identifying this step within the workflow.
    pub step_name: &'static str,
    /// Identifier of the participant responsible for executing this step.
    pub participant_id: &'static str,
    /// Dependency condition that triggers this step.
    pub depends_on: DependencySpec,
}

/// Validation error returned when a saga workflow contract or policy is malformed.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SagaContractError {
    /// The workflow contract or its terminal policy failed validation.
    #[error("{0}")]
    Validation(Box<str>),
}

impl SagaContractError {
    /// Returns the human-readable validation error message.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Validation(msg) => msg.as_ref(),
        }
    }

    fn validation(msg: String) -> Self {
        Self::Validation(msg.into_boxed_str())
    }
}

/// Compile-time declaration of a saga workflow's steps, entry point, and terminal policy.
pub trait SagaWorkflowContract {
    /// Returns the workflow's `saga_type` topic identifier.
    fn saga_type() -> &'static str;
    /// Returns the name of the entry step triggered on saga start.
    fn first_step() -> &'static str;
    /// Returns all step descriptors declared by this workflow.
    fn steps() -> &'static [SagaWorkflowStepContract];
    /// Returns the workflow's configured `TerminalPolicy`.
    fn terminal_policy() -> TerminalPolicy;

    /// Returns `Self::terminal_policy()`, attaching `Self::steps()` when none are set.
    fn effective_terminal_policy() -> TerminalPolicy {
        let mut policy = Self::terminal_policy();
        if policy.workflow_steps().is_empty() {
            policy.workflow_steps = std::borrow::Cow::Borrowed(Self::steps());
        }
        policy
    }

    /// Validates this workflow contract and its effective terminal policy.
    #[must_use = "contract validation errors must be checked"]
    fn validate() -> Result<(), SagaContractError> {
        let policy = Self::effective_terminal_policy();
        validate_workflow_contract(
            Self::saga_type(),
            Self::first_step(),
            Self::steps(),
            &policy,
        )
    }
}

/// Returns the steps that must all complete for `criteria` to be satisfied.
#[must_use]
pub fn required_steps_from_success_criteria(criteria: &SuccessCriteria) -> HashSet<Box<str>> {
    match criteria {
        SuccessCriteria::AllOf(steps) => steps.clone(),
        SuccessCriteria::AnyOf(steps) if steps.len() == 1 => steps.clone(),
        SuccessCriteria::Quorum {
            group_steps,
            required_count,
        } if *required_count >= group_steps.len() => group_steps.clone(),
        SuccessCriteria::AnyOf(_) | SuccessCriteria::Quorum { .. } => HashSet::new(),
    }
}

fn first_undeclared_in_set<'a>(
    set: &'a HashSet<Box<str>>,
    by_step: &HashMap<&'static str, &SagaWorkflowStepContract>,
) -> Option<&'a str> {
    set.iter()
        .map(AsRef::as_ref)
        .filter(|step| !by_step.contains_key(step))
        .min()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StepGraphError<'a> {
    EmptyStepName,
    InvalidStepName(&'static str),
    ReservedStepName(&'static str),
    EmptyParticipantId(&'static str),
    InvalidParticipantId(&'static str),
    ReservedParticipantId(&'static str),
    DuplicateStepName(&'static str),
    EmptyDependencyGroup(&'static str),
    UndeclaredDependency {
        step: &'static str,
        dependency: &'static str,
    },
    UndeclaredSuccessCriteriaStep(&'a str),
    UndeclaredFailureAuthorityStep(&'a str),
    DependencyCycle(&'static str),
}

impl StepGraphError<'_> {
    pub(crate) fn reason(self) -> &'static str {
        match self {
            Self::EmptyStepName => "step_name cannot be empty",
            Self::InvalidStepName(_) => {
                "step_name must be ASCII without whitespace or control characters and at most 100 bytes"
            }
            Self::ReservedStepName(_) => "step_name is reserved for terminal resolver",
            Self::EmptyParticipantId(_) => "participant_id cannot be empty",
            Self::InvalidParticipantId(_) => {
                "participant_id must be ASCII without whitespace or control characters and at most 100 bytes"
            }
            Self::ReservedParticipantId(_) => "participant_id is reserved for terminal resolver",
            Self::DuplicateStepName(_) => "duplicate step_name",
            Self::EmptyDependencyGroup(_) => "step has empty dependency group",
            Self::UndeclaredDependency { .. } => "dependency references undeclared step",
            Self::UndeclaredSuccessCriteriaStep(_) => "terminal required step is not declared",
            Self::UndeclaredFailureAuthorityStep(_) => {
                "failure_authority references undeclared step"
            }
            Self::DependencyCycle(_) => "dependency cycle detected",
        }
    }
}

fn validate_identifier(value: &str) -> Result<(), &'static str> {
    if value.len() > MAX_SAGA_TYPE_BYTES {
        return Err("exceeds maximum length (100 bytes)");
    }
    if !value.is_ascii() {
        return Err("must be ASCII");
    }
    if value
        .bytes()
        .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
    {
        return Err("cannot contain whitespace or control characters");
    }
    Ok(())
}

fn validate_step_descriptors(
    steps: &[SagaWorkflowStepContract],
) -> Result<HashMap<&'static str, &SagaWorkflowStepContract>, StepGraphError<'static>> {
    let mut by_step: HashMap<&'static str, &SagaWorkflowStepContract> =
        HashMap::with_capacity(steps.len());
    for step in steps {
        if step.step_name.is_empty() {
            return Err(StepGraphError::EmptyStepName);
        }
        if validate_identifier(step.step_name).is_err() {
            return Err(StepGraphError::InvalidStepName(step.step_name));
        }
        if step.step_name == crate::TERMINAL_RESOLVER_STEP {
            return Err(StepGraphError::ReservedStepName(step.step_name));
        }
        if step.participant_id.is_empty() {
            return Err(StepGraphError::EmptyParticipantId(step.step_name));
        }
        if validate_identifier(step.participant_id).is_err() {
            return Err(StepGraphError::InvalidParticipantId(step.step_name));
        }
        if step.participant_id == crate::TERMINAL_RESOLVER_STEP {
            return Err(StepGraphError::ReservedParticipantId(step.step_name));
        }
        if by_step.insert(step.step_name, step).is_some() {
            return Err(StepGraphError::DuplicateStepName(step.step_name));
        }
    }
    Ok(by_step)
}

fn validate_step_graph_edges<'a>(
    steps: &[SagaWorkflowStepContract],
    by_step: &HashMap<&'static str, &SagaWorkflowStepContract>,
    criteria: &'a SuccessCriteria,
    failure_authority: &'a crate::FailureAuthority,
) -> Result<(), StepGraphError<'a>> {
    for step in steps {
        if matches!(
            step.depends_on,
            DependencySpec::AnyOf([]) | DependencySpec::AllOf([])
        ) {
            return Err(StepGraphError::EmptyDependencyGroup(step.step_name));
        }
        for &dependency in dependency_steps(&step.depends_on) {
            if !by_step.contains_key(dependency) {
                return Err(StepGraphError::UndeclaredDependency {
                    step: step.step_name,
                    dependency,
                });
            }
        }
    }

    let undeclared_criteria = match criteria {
        SuccessCriteria::AllOf(steps) | SuccessCriteria::AnyOf(steps) => {
            first_undeclared_in_set(steps, by_step)
        }
        SuccessCriteria::Quorum { group_steps, .. } => {
            first_undeclared_in_set(group_steps, by_step)
        }
    };
    if let Some(step) = undeclared_criteria {
        return Err(StepGraphError::UndeclaredSuccessCriteriaStep(step));
    }

    if let crate::FailureAuthority::OnlySteps(auth_steps)
    | crate::FailureAuthority::DenySteps(auth_steps) = failure_authority
        && let Some(step) = first_undeclared_in_set(auth_steps, by_step)
    {
        return Err(StepGraphError::UndeclaredFailureAuthorityStep(step));
    }

    detect_dependency_cycle(by_step).map_err(StepGraphError::DependencyCycle)?;
    Ok(())
}

/// Validates a policy's step graph, dependencies, acyclicity, success criteria,
/// and failure authority references.
pub(crate) fn validate_step_graph<'a>(
    steps: &[SagaWorkflowStepContract],
    criteria: &'a SuccessCriteria,
    failure_authority: &'a crate::FailureAuthority,
) -> Result<(), StepGraphError<'a>> {
    let by_step = validate_step_descriptors(steps)?;
    validate_step_graph_edges(steps, &by_step, criteria, failure_authority)
}

fn format_step_graph_error(saga_type: &str, err: StepGraphError<'_>) -> SagaContractError {
    match err {
        StepGraphError::EmptyStepName => SagaContractError::validation(format!(
            "workflow contract contains empty step_name: saga_type={saga_type}"
        )),
        StepGraphError::InvalidStepName(step) => SagaContractError::validation(format!(
            "workflow contract step_name is invalid (must be ASCII without whitespace/control chars and <= {MAX_SAGA_TYPE_BYTES} bytes): saga_type={saga_type} step={step}"
        )),
        StepGraphError::ReservedStepName(step) => SagaContractError::validation(format!(
            "workflow contract step_name is reserved for terminal resolver: saga_type={saga_type} step={step}"
        )),
        StepGraphError::EmptyParticipantId(step) => SagaContractError::validation(format!(
            "workflow contract contains empty participant_id: saga_type={saga_type} step={step}"
        )),
        StepGraphError::InvalidParticipantId(step) => SagaContractError::validation(format!(
            "workflow contract participant_id is invalid (must be ASCII without whitespace/control chars and <= {MAX_SAGA_TYPE_BYTES} bytes): saga_type={saga_type} step={step}"
        )),
        StepGraphError::ReservedParticipantId(step) => SagaContractError::validation(format!(
            "workflow contract participant_id is reserved for terminal resolver: saga_type={saga_type} step={step}"
        )),
        StepGraphError::DuplicateStepName(step) => SagaContractError::validation(format!(
            "workflow contract duplicate step_name: saga_type={saga_type} step={step}"
        )),
        StepGraphError::EmptyDependencyGroup(step) => SagaContractError::validation(format!(
            "workflow contract step has empty dependency group: saga_type={saga_type} step={step}"
        )),
        StepGraphError::UndeclaredDependency { step, dependency } => {
            SagaContractError::validation(format!(
                "workflow contract dependency references undeclared step: saga_type={saga_type} step={step} missing_dependency={dependency}"
            ))
        }
        StepGraphError::UndeclaredSuccessCriteriaStep(step) => {
            SagaContractError::validation(format!(
                "workflow contract terminal required step is not declared: saga_type={saga_type} required_step={step}"
            ))
        }
        StepGraphError::UndeclaredFailureAuthorityStep(step) => {
            SagaContractError::validation(format!(
                "workflow contract failure_authority references undeclared step: saga_type={saga_type} step={step}"
            ))
        }
        StepGraphError::DependencyCycle(step) => SagaContractError::validation(format!(
            "workflow contract dependency cycle detected: saga_type={saga_type} step={step}"
        )),
    }
}

/// Validates a workflow contract's topology, topics, failure authority, and terminal policy.
#[must_use = "contract validation errors must be checked"]
pub fn validate_workflow_contract(
    saga_type: &str,
    first_step: &str,
    steps: &[SagaWorkflowStepContract],
    policy: &TerminalPolicy,
) -> Result<(), SagaContractError> {
    validate_saga_topic(saga_type).map_err(|reason| {
        SagaContractError::validation(format!(
            "workflow contract invalid saga_type: saga_type={saga_type} error={reason}"
        ))
    })?;
    if policy.saga_type.as_ref() != saga_type {
        return Err(SagaContractError::validation(format!(
            "workflow contract saga_type mismatch: contract={} policy={}",
            saga_type, policy.saga_type
        )));
    }
    if first_step.is_empty() {
        return Err(SagaContractError::validation(format!(
            "workflow contract first_step cannot be empty: saga_type={saga_type}"
        )));
    }
    if steps.is_empty() {
        return Err(SagaContractError::validation(format!(
            "workflow contract must declare at least one step: saga_type={saga_type}"
        )));
    }

    let by_step =
        validate_step_descriptors(steps).map_err(|err| format_step_graph_error(saga_type, err))?;

    if !by_step.contains_key(first_step) {
        return Err(SagaContractError::validation(format!(
            "workflow contract first_step is not declared: saga_type={} first_step={}",
            saga_type, first_step
        )));
    }

    if !policy.workflow_steps.is_empty() && policy.workflow_steps.as_ref() != steps {
        return Err(SagaContractError::validation(format!(
            "workflow contract policy.workflow_steps does not match declared steps: saga_type={saga_type}"
        )));
    }

    policy.validate_core().map_err(|err| {
        SagaContractError::validation(format!(
            "workflow contract invalid terminal policy: saga_type={saga_type} error={err}"
        ))
    })?;

    validate_step_graph_edges(
        steps,
        &by_step,
        &policy.success_criteria,
        &policy.failure_authority,
    )
    .map_err(|err| format_step_graph_error(saga_type, err))?;

    for required_step in required_steps_from_success_criteria(&policy.success_criteria) {
        if !policy
            .failure_authority
            .is_authorized(required_step.as_ref())
        {
            return Err(SagaContractError::validation(format!(
                "workflow contract terminal required step lacks failure authority: saga_type={} required_step={}",
                saga_type, required_step
            )));
        }
    }

    // For multi-branch AnyOf / partial Quorum criteria, ensure enough terminal branches
    // carry failure authority (e.g. AnyOf([A, B]) allows DenySteps([A]), not DenySteps([A, B])).
    match &policy.success_criteria {
        SuccessCriteria::AnyOf(candidates)
            if !candidates
                .iter()
                .any(|step| policy.failure_authority.is_authorized(step.as_ref())) =>
        {
            let sample = candidates
                .iter()
                .map(AsRef::as_ref)
                .min()
                .unwrap_or_default();
            return Err(SagaContractError::validation(format!(
                "workflow contract terminal required step lacks failure authority: saga_type={saga_type} required_step={sample}"
            )));
        }
        SuccessCriteria::Quorum {
            group_steps,
            required_count,
        } if group_steps
            .iter()
            .filter(|step| policy.failure_authority.is_authorized(step.as_ref()))
            .count()
            < *required_count =>
        {
            let sample = group_steps
                .iter()
                .map(AsRef::as_ref)
                .filter(|step| !policy.failure_authority.is_authorized(step))
                .min()
                .unwrap_or_default();
            return Err(SagaContractError::validation(format!(
                "workflow contract terminal required step lacks failure authority: saga_type={saga_type} required_step={sample}"
            )));
        }
        _ => {}
    }

    if by_step[first_step].depends_on != DependencySpec::OnSagaStart {
        return Err(SagaContractError::validation(format!(
            "workflow contract first_step must depend on saga start: saga_type={saga_type} first_step={first_step}"
        )));
    }

    Ok(())
}

pub(crate) fn dependency_steps(depends_on: &DependencySpec) -> &[&'static str] {
    match depends_on {
        DependencySpec::OnSagaStart => &[],
        DependencySpec::After(step) => std::slice::from_ref(step),
        DependencySpec::AnyOf(steps) | DependencySpec::AllOf(steps) => steps,
    }
}

pub(crate) fn required_path_steps_from_success_criteria(
    steps: &[SagaWorkflowStepContract],
    criteria: &SuccessCriteria,
) -> HashSet<Box<str>> {
    let by_step: HashMap<&'static str, &SagaWorkflowStepContract> =
        steps.iter().map(|step| (step.step_name, step)).collect();
    let mut required_path = HashSet::new();
    for step in required_steps_from_success_criteria(criteria) {
        collect_required_path_step(step.as_ref(), &by_step, &mut required_path);
    }
    required_path
}

pub(crate) fn workflow_satisfiable_with(
    steps: &[SagaWorkflowStepContract],
    criteria: &SuccessCriteria,
    is_live: impl Fn(&str) -> bool,
) -> bool {
    workflow_satisfiable_with_completed(steps, criteria, is_live, |_| false)
}

pub(crate) fn workflow_satisfiable_with_completed(
    steps: &[SagaWorkflowStepContract],
    criteria: &SuccessCriteria,
    is_live: impl Fn(&str) -> bool,
    is_completed: impl Fn(&str) -> bool,
) -> bool {
    with_workflow_reachability(
        steps,
        is_live,
        is_completed,
        |name_reachable| match criteria {
            SuccessCriteria::AllOf(required) => {
                !required.is_empty() && required.iter().all(|name| name_reachable(name.as_ref()))
            }
            SuccessCriteria::AnyOf(required) => {
                required.iter().any(|name| name_reachable(name.as_ref()))
            }
            SuccessCriteria::Quorum {
                group_steps,
                required_count,
            } => {
                *required_count > 0
                    && group_steps
                        .iter()
                        .filter(|name| name_reachable(name.as_ref()))
                        .count()
                        >= *required_count
            }
        },
    )
}

/// Checks whether the step and a dependency path to a start step satisfy `is_live`.
pub(crate) fn workflow_step_reachable_with(
    steps: &[SagaWorkflowStepContract],
    step_name: &str,
    is_live: impl Fn(&str) -> bool,
) -> bool {
    with_workflow_reachability(steps, is_live, |_| false, |reachable| reachable(step_name))
}

fn with_workflow_reachability(
    steps: &[SagaWorkflowStepContract],
    is_live: impl Fn(&str) -> bool,
    is_completed: impl Fn(&str) -> bool,
    evaluate: impl FnOnce(&mut dyn FnMut(&str) -> bool) -> bool,
) -> bool {
    const STACK_MEMO_CAP: usize = 64;
    const LINEAR_SCAN_THRESHOLD: usize = 8;

    enum StepIndex<'a> {
        Linear(&'a [SagaWorkflowStepContract]),
        Map(HashMap<&'static str, usize>),
    }

    impl StepIndex<'_> {
        fn position(&self, name: &str) -> Option<usize> {
            match self {
                Self::Linear(steps) => steps.iter().position(|step| step.step_name == name),
                Self::Map(map) => map.get(name).copied(),
            }
        }
    }

    fn reachable(
        idx: usize,
        steps: &[SagaWorkflowStepContract],
        step_index: &StepIndex<'_>,
        is_live: &impl Fn(&str) -> bool,
        is_completed: &impl Fn(&str) -> bool,
        memo: &mut [Option<bool>],
    ) -> bool {
        if let Some(result) = memo[idx] {
            return result;
        }
        let step = &steps[idx];
        if is_completed(step.step_name) {
            memo[idx] = Some(true);
            return true;
        }
        memo[idx] = Some(false);
        let dep_reachable = |dep: &str, memo: &mut [Option<bool>]| {
            step_index.position(dep).is_some_and(|dep_idx| {
                reachable(dep_idx, steps, step_index, is_live, is_completed, memo)
            })
        };
        let result = is_live(step.step_name)
            && match step.depends_on {
                DependencySpec::OnSagaStart => true,
                DependencySpec::After(dep) => dep_reachable(dep, memo),
                DependencySpec::AllOf(deps) => {
                    !deps.is_empty() && deps.iter().all(|dep| dep_reachable(dep, memo))
                }
                DependencySpec::AnyOf(deps) => deps.iter().any(|dep| dep_reachable(dep, memo)),
            };
        memo[idx] = Some(result);
        result
    }

    let step_index = if steps.len() <= LINEAR_SCAN_THRESHOLD {
        StepIndex::Linear(steps)
    } else {
        let mut map = HashMap::with_capacity(steps.len());
        for (idx, step) in steps.iter().enumerate() {
            map.insert(step.step_name, idx);
        }
        StepIndex::Map(map)
    };

    let mut stack_memo = [None; STACK_MEMO_CAP];
    let mut heap_memo;
    let memo: &mut [Option<bool>] = if steps.len() <= STACK_MEMO_CAP {
        &mut stack_memo[..steps.len()]
    } else {
        heap_memo = vec![None; steps.len()];
        &mut heap_memo[..]
    };

    evaluate(&mut |name| {
        step_index
            .position(name)
            .is_some_and(|idx| reachable(idx, steps, &step_index, &is_live, &is_completed, memo))
    })
}

#[cfg(test)]
pub(crate) fn workflow_satisfiable(
    steps: &[SagaWorkflowStepContract],
    criteria: &SuccessCriteria,
    live: &HashSet<Box<str>>,
) -> bool {
    workflow_satisfiable_with(steps, criteria, |name| live.contains(name))
}

fn collect_required_path_step(
    step_name: &str,
    by_step: &HashMap<&'static str, &SagaWorkflowStepContract>,
    required_path: &mut HashSet<Box<str>>,
) {
    if required_path.contains(step_name) {
        return;
    }
    required_path.insert(step_name.into());
    let Some(step) = by_step.get(step_name) else {
        return;
    };
    match step.depends_on {
        DependencySpec::OnSagaStart => {}
        DependencySpec::After(dep) => collect_required_path_step(dep, by_step, required_path),
        DependencySpec::AllOf(deps) => {
            for dep in deps {
                collect_required_path_step(dep, by_step, required_path);
            }
        }
        DependencySpec::AnyOf([only]) => collect_required_path_step(only, by_step, required_path),
        DependencySpec::AnyOf(_) => {}
    }
}

fn detect_dependency_cycle(
    by_step: &HashMap<&'static str, &SagaWorkflowStepContract>,
) -> Result<(), &'static str> {
    #[derive(Clone, Copy, Eq, PartialEq)]
    enum Color {
        Visiting,
        Visited,
    }

    fn visit(
        step_name: &'static str,
        by_step: &HashMap<&'static str, &SagaWorkflowStepContract>,
        colors: &mut HashMap<&'static str, Color>,
    ) -> Result<(), &'static str> {
        if let Some(color) = colors.get(step_name).copied() {
            if color == Color::Visiting {
                return Err(step_name);
            }
            return Ok(());
        }

        colors.insert(step_name, Color::Visiting);
        let Some(step) = by_step.get(step_name).copied() else {
            return Err(step_name);
        };
        for &dependency in dependency_steps(&step.depends_on) {
            visit(dependency, by_step, colors)?;
        }
        colors.insert(step_name, Color::Visited);
        Ok(())
    }

    let mut colors: HashMap<&'static str, Color> = HashMap::with_capacity(by_step.len());
    let mut step_names: Vec<&'static str> = by_step.keys().copied().collect();
    step_names.sort_unstable();
    for step_name in step_names {
        visit(step_name, by_step, &mut colors)?;
    }
    Ok(())
}

/// Declares a unit struct implementing `SagaWorkflowContract` with compile-time step checks.
#[macro_export]
macro_rules! define_saga_workflow_contract {
    // Internal helper arms (no root-namespace __saga_contract_* pollution)
    (@check_dep $enum_name:ident, on_start) => {};
    (@check_dep $enum_name:ident, after [$dep:ident $(,)?]) => {
        let _ = $enum_name::$dep;
    };
    (@check_dep $enum_name:ident, any_of [$($dep:ident),+ $(,)?]) => {
        $(let _ = $enum_name::$dep;)+
    };
    (@check_dep $enum_name:ident, all_of [$($dep:ident),+ $(,)?]) => {
        $(let _ = $enum_name::$dep;)+
    };

    (@dep_spec on_start) => {
        $crate::DependencySpec::OnSagaStart
    };
    (@dep_spec after [$dep:ident $(,)?]) => {
        $crate::DependencySpec::After(::core::stringify!($dep))
    };
    (@dep_spec any_of [$($dep:ident),+ $(,)?]) => {
        $crate::DependencySpec::AnyOf(&[$(::core::stringify!($dep)),+])
    };
    (@dep_spec all_of [$($dep:ident),+ $(,)?]) => {
        $crate::DependencySpec::AllOf(&[$(::core::stringify!($dep)),+])
    };

    (@check_auth $enum_name:ident, any) => {};
    (@check_auth $enum_name:ident, only_steps [$($step:ident),+ $(,)?]) => {
        $(let _ = $enum_name::$step;)+
    };
    (@check_auth $enum_name:ident, deny_steps [$($step:ident),+ $(,)?]) => {
        $(let _ = $enum_name::$step;)+
    };

    (@auth any) => {
        $crate::FailureAuthority::AnyParticipant
    };
    (@auth only_steps [$($step:ident),+ $(,)?]) => {{
        let mut steps = ::std::collections::HashSet::new();
        $(steps.insert(::core::stringify!($step).into());)+
        $crate::FailureAuthority::OnlySteps(steps)
    }};
    (@auth deny_steps [$($step:ident),+ $(,)?]) => {{
        let mut steps = ::std::collections::HashSet::new();
        $(steps.insert(::core::stringify!($step).into());)+
        $crate::FailureAuthority::DenySteps(steps)
    }};

    (@check_criteria $enum_name:ident, all_of [$($step:ident),+ $(,)?]) => {
        $(let _ = $enum_name::$step;)+
    };
    (@check_criteria $enum_name:ident, any_of [$($step:ident),+ $(,)?]) => {
        $(let _ = $enum_name::$step;)+
    };
    (@check_criteria $enum_name:ident, quorum ($required_count:expr, [$($step:ident),+ $(,)?])) => {
        $(let _ = $enum_name::$step;)+
    };

    (@criteria all_of [$($step:ident),+ $(,)?]) => {{
        let mut steps = ::std::collections::HashSet::new();
        $(steps.insert(::core::stringify!($step).into());)+
        $crate::SuccessCriteria::AllOf(steps)
    }};
    (@criteria any_of [$($step:ident),+ $(,)?]) => {{
        let mut steps = ::std::collections::HashSet::new();
        $(steps.insert(::core::stringify!($step).into());)+
        $crate::SuccessCriteria::AnyOf(steps)
    }};
    (@criteria quorum ($required_count:expr, [$($step:ident),+ $(,)?])) => {{
        let mut group_steps = ::std::collections::HashSet::new();
        $(group_steps.insert(::core::stringify!($step).into());)+
        $crate::SuccessCriteria::Quorum {
            group_steps,
            required_count: $required_count,
        }
    }};

    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident {
            saga_type: $saga_type:literal,
            first_step: $first_step:ident,
            failure_authority: $failure_authority:ident $( [ $($fa_brackets:tt)* ] )?,
            success_criteria: $criteria_kind:ident $criteria_arg:tt,
            overall_timeout_ms: $overall_timeout_ms:expr,
            stalled_timeout_ms: $stalled_timeout_ms:expr,
            steps: {
                $(
                    $step:ident => {
                        participant: $participant_id:expr,
                        depends_on: $depends_on:ident $( [ $($dep_brackets:tt)* ] )? $(,)?
                    }
                ),+ $(,)?
            } $(,)?
        }
    ) => {
        $(#[$meta])*
        $vis struct $name;

        const _: () = {
            #[allow(non_camel_case_types)]
            enum __ContractStep {
                $($step),+
            }
            let _ = __ContractStep::$first_step;
            $crate::define_saga_workflow_contract!(@check_criteria __ContractStep, $criteria_kind $criteria_arg);
            $crate::define_saga_workflow_contract!(@check_auth __ContractStep, $failure_authority $( [ $($fa_brackets)* ] )?);
            $(
                $crate::define_saga_workflow_contract!(@check_dep __ContractStep, $depends_on $( [ $($dep_brackets)* ] )?);
            )+
        };

        impl $crate::SagaWorkflowContract for $name {
            fn saga_type() -> &'static str {
                $saga_type
            }

            fn first_step() -> &'static str {
                ::core::stringify!($first_step)
            }

            fn steps() -> &'static [$crate::SagaWorkflowStepContract] {
                &[
                    $(
                        $crate::SagaWorkflowStepContract {
                            step_name: ::core::stringify!($step),
                            participant_id: $participant_id,
                            depends_on: $crate::define_saga_workflow_contract!(@dep_spec $depends_on $( [ $($dep_brackets)* ] )?),
                        },
                    )+
                ]
            }

            fn terminal_policy() -> $crate::TerminalPolicy {
                $crate::TerminalPolicy::__new_unvalidated(
                    Self::saga_type().into(),
                    ::std::format!("{}/default", Self::saga_type()).into(),
                    $crate::define_saga_workflow_contract!(@auth $failure_authority $( [ $($fa_brackets)* ] )?),
                    $crate::define_saga_workflow_contract!(@criteria $criteria_kind $criteria_arg),
                    {
                        let ms: u64 = $overall_timeout_ms;
                        ::std::time::Duration::from_millis(ms)
                    },
                    {
                        let ms: u64 = $stalled_timeout_ms;
                        ::std::time::Duration::from_millis(ms)
                    },
                    Self::steps(),
                )
            }
        }
    };
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::time::Duration;

    use crate::{DependencySpec, FailureAuthority, SuccessCriteria};

    use super::{
        SagaWorkflowStepContract, required_steps_from_success_criteria, validate_workflow_contract,
    };

    fn policy_all_of(saga_type: &str, required_steps: &[&str]) -> crate::TerminalPolicy {
        let mut required: HashSet<Box<str>> = HashSet::new();
        for step in required_steps {
            required.insert((*step).into());
        }
        crate::TerminalPolicy {
            saga_type: saga_type.into(),
            policy_id: format!("{saga_type}/default").into(),
            failure_authority: FailureAuthority::AnyParticipant,
            success_criteria: SuccessCriteria::AllOf(required),
            overall_timeout: Duration::from_secs(30),
            stalled_timeout: Duration::from_secs(10),
            workflow_steps: std::borrow::Cow::Borrowed(&[]),
        }
    }

    #[test]
    fn boolean_anyof_requires_one_live_branch_and_allof_requires_all() {
        let steps = [
            SagaWorkflowStepContract {
                step_name: "a",
                participant_id: "a",
                depends_on: DependencySpec::OnSagaStart,
            },
            SagaWorkflowStepContract {
                step_name: "b",
                participant_id: "b",
                depends_on: DependencySpec::OnSagaStart,
            },
            SagaWorkflowStepContract {
                step_name: "end",
                participant_id: "end",
                depends_on: DependencySpec::AnyOf(&["a", "b"]),
            },
        ];
        let criteria = SuccessCriteria::AllOf(["end".into()].into_iter().collect());
        let live = ["a".into(), "end".into()].into_iter().collect();
        assert!(super::workflow_satisfiable(&steps, &criteria, &live));
        assert!(!super::workflow_satisfiable(
            &steps,
            &criteria,
            &["end".into()].into_iter().collect()
        ));
        let mut all = steps;
        all[2].depends_on = DependencySpec::AllOf(&["a", "b"]);
        assert!(!super::workflow_satisfiable(&all, &criteria, &live));
        let quorum = SuccessCriteria::Quorum {
            group_steps: ["a".into(), "b".into()].into_iter().collect(),
            required_count: 2,
        };
        assert!(!super::workflow_satisfiable(&steps, &quorum, &live));
    }

    #[test]
    fn validate_accepts_well_formed_contract() {
        let policy = policy_all_of("open_position", &["create_order"]);
        let steps = [
            SagaWorkflowStepContract {
                step_name: "risk_check",
                participant_id: "risk",
                depends_on: DependencySpec::OnSagaStart,
            },
            SagaWorkflowStepContract {
                step_name: "positions_check",
                participant_id: "positions",
                depends_on: DependencySpec::After("risk_check"),
            },
            SagaWorkflowStepContract {
                step_name: "create_order",
                participant_id: "order-manager",
                depends_on: DependencySpec::AllOf(&["positions_check"]),
            },
        ];

        let result = validate_workflow_contract("open_position", "risk_check", &steps, &policy);
        assert!(result.is_ok(), "unexpected validation error: {result:?}");
    }

    #[test]
    fn validate_allows_deny_steps_on_optional_anyof_branch_but_rejects_denying_all_branches() {
        let steps = [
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
        ];
        let mut policy = policy_all_of("wf", &["a"]);
        policy.success_criteria =
            SuccessCriteria::AnyOf(["a".into(), "b".into()].into_iter().collect());
        policy.failure_authority = FailureAuthority::DenySteps(["a".into()].into_iter().collect());
        assert!(validate_workflow_contract("wf", "a", &steps, &policy).is_ok());

        policy.failure_authority =
            FailureAuthority::DenySteps(["a".into(), "b".into()].into_iter().collect());
        assert!(validate_workflow_contract("wf", "a", &steps, &policy).is_err());
    }

    #[test]
    fn validate_rejects_policy_saga_type_mismatch() {
        let policy = policy_all_of("close_position", &["create_order"]);
        let steps = [SagaWorkflowStepContract {
            step_name: "create_order",
            participant_id: "order-manager",
            depends_on: DependencySpec::OnSagaStart,
        }];

        let result = validate_workflow_contract("open_position", "create_order", &steps, &policy);
        let err = result.expect_err("expected saga_type mismatch validation error");
        assert!(
            err.as_str()
                .contains("workflow contract saga_type mismatch"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn validate_rejects_empty_first_step() {
        let policy = policy_all_of("open_position", &["create_order"]);
        let steps = [SagaWorkflowStepContract {
            step_name: "create_order",
            participant_id: "order-manager",
            depends_on: DependencySpec::OnSagaStart,
        }];

        let result = validate_workflow_contract("open_position", "", &steps, &policy);
        let err = result.expect_err("expected empty first_step validation error");
        assert!(
            err.as_str()
                .contains("workflow contract first_step cannot be empty"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn validate_rejects_empty_step_set() {
        let policy = policy_all_of("open_position", &["create_order"]);
        let result = validate_workflow_contract("open_position", "risk_check", &[], &policy);
        let err = result.expect_err("expected empty step set validation error");
        assert!(
            err.as_str()
                .contains("workflow contract must declare at least one step"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn validate_rejects_duplicate_step_names() {
        let policy = policy_all_of("open_position", &["create_order"]);
        let steps = [
            SagaWorkflowStepContract {
                step_name: "create_order",
                participant_id: "order-manager-a",
                depends_on: DependencySpec::OnSagaStart,
            },
            SagaWorkflowStepContract {
                step_name: "create_order",
                participant_id: "order-manager-b",
                depends_on: DependencySpec::OnSagaStart,
            },
        ];

        let result = validate_workflow_contract("open_position", "create_order", &steps, &policy);
        let err = result.expect_err("expected duplicate step validation error");
        assert!(
            err.as_str()
                .contains("workflow contract duplicate step_name"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn validate_rejects_first_step_not_declared() {
        let policy = policy_all_of("open_position", &["create_order"]);
        let steps = [SagaWorkflowStepContract {
            step_name: "create_order",
            participant_id: "order-manager",
            depends_on: DependencySpec::OnSagaStart,
        }];

        let result = validate_workflow_contract("open_position", "risk_check", &steps, &policy);
        let err = result.expect_err("expected first_step undeclared validation error");
        assert!(
            err.as_str()
                .contains("workflow contract first_step is not declared"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn validate_rejects_dependency_on_undeclared_step() {
        let policy = policy_all_of("open_position", &["create_order"]);
        let steps = [
            SagaWorkflowStepContract {
                step_name: "risk_check",
                participant_id: "risk",
                depends_on: DependencySpec::OnSagaStart,
            },
            SagaWorkflowStepContract {
                step_name: "create_order",
                participant_id: "order-manager",
                depends_on: DependencySpec::After("book_snapshot_check"),
            },
        ];

        let result = validate_workflow_contract("open_position", "risk_check", &steps, &policy);
        let err = result.expect_err("expected missing dependency validation error");
        assert!(
            err.as_str()
                .contains("workflow contract dependency references undeclared step"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn validate_rejects_required_terminal_step_not_declared() {
        let policy = policy_all_of("open_position", &["create_order"]);
        let steps = [SagaWorkflowStepContract {
            step_name: "risk_check",
            participant_id: "risk",
            depends_on: DependencySpec::OnSagaStart,
        }];

        let result = validate_workflow_contract("open_position", "risk_check", &steps, &policy);
        let err = result.expect_err("expected missing terminal step validation error");
        assert!(
            err.as_str()
                .contains("workflow contract terminal required step is not declared"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn validate_rejects_dependency_cycle() {
        let policy = policy_all_of("open_position", &["create_order"]);
        let steps = [
            SagaWorkflowStepContract {
                step_name: "risk_check",
                participant_id: "risk",
                depends_on: DependencySpec::After("create_order"),
            },
            SagaWorkflowStepContract {
                step_name: "create_order",
                participant_id: "order-manager",
                depends_on: DependencySpec::After("risk_check"),
            },
        ];

        let result = validate_workflow_contract("open_position", "risk_check", &steps, &policy);
        let err = result.expect_err("expected dependency cycle validation error");
        assert!(
            err.as_str()
                .contains("workflow contract dependency cycle detected"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn required_steps_from_success_criteria_handles_all_variants() {
        let mut all_of = HashSet::new();
        all_of.insert("a".into());
        all_of.insert("b".into());
        let all_required = required_steps_from_success_criteria(&SuccessCriteria::AllOf(all_of));
        assert!(all_required.contains("a"));
        assert!(all_required.contains("b"));

        let mut any_of = HashSet::new();
        any_of.insert("x".into());
        any_of.insert("y".into());
        let any_required = required_steps_from_success_criteria(&SuccessCriteria::AnyOf(any_of));
        assert!(
            any_required.is_empty(),
            "multi-branch AnyOf has no single required participant"
        );

        let mut singleton_any = HashSet::new();
        singleton_any.insert("only".into());
        let singleton_required =
            required_steps_from_success_criteria(&SuccessCriteria::AnyOf(singleton_any));
        assert!(singleton_required.contains("only"));

        let mut quorum_steps = HashSet::new();
        quorum_steps.insert("q1".into());
        quorum_steps.insert("q2".into());
        let quorum_required = required_steps_from_success_criteria(&SuccessCriteria::Quorum {
            group_steps: quorum_steps.clone(),
            required_count: 1,
        });
        assert!(
            quorum_required.is_empty(),
            "partial quorum has no single required participant"
        );

        let full_quorum_required = required_steps_from_success_criteria(&SuccessCriteria::Quorum {
            group_steps: quorum_steps,
            required_count: 2,
        });
        assert!(full_quorum_required.contains("q1"));
        assert!(full_quorum_required.contains("q2"));
    }

    #[test]
    fn workflow_validation_rejects_empty_groups_and_impossible_quorum() {
        use crate::resolver::TerminalPolicyError as E;

        fn set(items: &[&str]) -> HashSet<Box<str>> {
            items.iter().map(|s| (*s).into()).collect()
        }
        let with = |criteria: SuccessCriteria, overall: u64, stalled: u64| {
            let mut p = policy_all_of("wf", &["a"]);
            p.success_criteria = criteria;
            p.overall_timeout = Duration::from_secs(overall);
            p.stalled_timeout = Duration::from_secs(stalled);
            p
        };
        let quorum = |items: &[&str], required_count: usize| SuccessCriteria::Quorum {
            group_steps: set(items),
            required_count,
        };

        let invalid = [
            (
                with(SuccessCriteria::AllOf(set(&[])), 30, 10),
                E::EmptyAllOf,
            ),
            (
                with(SuccessCriteria::AnyOf(set(&[])), 30, 10),
                E::EmptyAnyOf,
            ),
            (with(quorum(&[], 1), 30, 10), E::EmptyQuorumGroup),
            (with(quorum(&["a"], 0), 30, 10), E::ZeroQuorum),
            (with(quorum(&["a", "b"], 3), 30, 10), E::QuorumExceedsGroup),
            (
                with(SuccessCriteria::AllOf(set(&["a"])), 0, 10),
                E::ZeroOverallTimeout,
            ),
            (
                with(SuccessCriteria::AllOf(set(&["a"])), 30, 0),
                E::ZeroStalledTimeout,
            ),
        ];
        for (policy, expected) in &invalid {
            assert_eq!(policy.validate(), Err(*expected));
        }

        let valid = [
            with(SuccessCriteria::AllOf(set(&["a"])), 30, 10),
            with(SuccessCriteria::AnyOf(set(&["a", "b"])), 30, 10),
            with(quorum(&["a", "b"], 2), 30, 10),
            with(quorum(&["a", "b", "c"], 1), 30, 10),
        ];
        for policy in &valid {
            assert_eq!(policy.validate(), Ok(()));
        }

        let step = |name: &'static str, depends_on| SagaWorkflowStepContract {
            step_name: name,
            participant_id: "p",
            depends_on,
        };
        let good_steps = [step("a", DependencySpec::OnSagaStart)];
        for (policy, _) in &invalid {
            let mut policy = policy.clone();
            policy.saga_type = "wf".into();
            assert!(
                validate_workflow_contract("wf", "a", &good_steps, &policy).is_err(),
                "invalid policy accepted: {policy:?}"
            );
        }
        let ok_policy = policy_all_of("wf", &["a"]);
        for depends_on in [DependencySpec::AnyOf(&[]), DependencySpec::AllOf(&[])] {
            let steps = [
                step("a", DependencySpec::OnSagaStart),
                step("b", depends_on),
            ];
            assert!(
                validate_workflow_contract("wf", "a", &steps, &ok_policy).is_err(),
                "empty dependency group accepted: {depends_on:?}"
            );
        }
        assert!(validate_workflow_contract("wf", "a", &good_steps, &ok_policy).is_ok());
    }

    #[test]
    fn validate_rejects_invalid_saga_type_topics() {
        let steps = [SagaWorkflowStepContract {
            step_name: "a",
            participant_id: "p",
            depends_on: DependencySpec::OnSagaStart,
        }];
        let overlong = "a".repeat(super::MAX_SAGA_TYPE_BYTES + 1);
        for topic in ["", "bad topic", "tab\ttopic", "café", overlong.as_str()] {
            let policy = policy_all_of(topic, &["a"]);
            let err = validate_workflow_contract(topic, "a", &steps, &policy)
                .expect_err("expected invalid saga_type error");
            assert!(
                err.as_str().contains("workflow contract invalid saga_type"),
                "unexpected error for {topic:?}: {err}"
            );
        }
    }

    #[test]
    fn validate_rejects_first_step_with_dependencies() {
        let policy = policy_all_of("open_position", &["create_order"]);
        let steps = [
            SagaWorkflowStepContract {
                step_name: "risk_check",
                participant_id: "risk",
                depends_on: DependencySpec::OnSagaStart,
            },
            SagaWorkflowStepContract {
                step_name: "create_order",
                participant_id: "order-manager",
                depends_on: DependencySpec::After("risk_check"),
            },
        ];

        let err = validate_workflow_contract("open_position", "create_order", &steps, &policy)
            .expect_err("expected first_step dependency error");
        assert!(
            err.as_str()
                .contains("workflow contract first_step must depend on saga start"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn validate_rejects_undeclared_failure_authority_steps() {
        let steps = [SagaWorkflowStepContract {
            step_name: "create_order",
            participant_id: "order-manager",
            depends_on: DependencySpec::OnSagaStart,
        }];

        let mut only_policy = policy_all_of("open_position", &["create_order"]);
        only_policy.failure_authority = FailureAuthority::OnlySteps(
            ["create_order".into(), "ghost".into()]
                .into_iter()
                .collect(),
        );
        let err = validate_workflow_contract("open_position", "create_order", &steps, &only_policy)
            .expect_err("expected undeclared OnlySteps error");
        assert!(
            err.as_str()
                .contains("workflow contract failure_authority references undeclared step")
                && err.as_str().contains("step=ghost"),
            "unexpected error: {err}"
        );

        let mut deny_policy = policy_all_of("open_position", &["create_order"]);
        deny_policy.failure_authority =
            FailureAuthority::DenySteps(["phantom".into()].into_iter().collect());
        let err = validate_workflow_contract("open_position", "create_order", &steps, &deny_policy)
            .expect_err("expected undeclared DenySteps error");
        assert!(
            err.as_str()
                .contains("workflow contract failure_authority references undeclared step")
                && err.as_str().contains("step=phantom"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn validate_rejects_mismatched_non_empty_policy_workflow_steps() {
        static OTHER_STEPS: &[SagaWorkflowStepContract] = &[SagaWorkflowStepContract {
            step_name: "different_step",
            participant_id: "order-manager",
            depends_on: DependencySpec::OnSagaStart,
        }];
        let steps = [SagaWorkflowStepContract {
            step_name: "create_order",
            participant_id: "order-manager",
            depends_on: DependencySpec::OnSagaStart,
        }];
        let mut policy = policy_all_of("open_position", &["create_order"]);
        policy.workflow_steps = std::borrow::Cow::Borrowed(OTHER_STEPS);

        let err = validate_workflow_contract("open_position", "create_order", &steps, &policy)
            .expect_err("expected mismatched workflow_steps error");
        assert!(
            err.as_str()
                .contains("workflow contract policy.workflow_steps does not match declared steps"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn macro_supports_all_of_any_of_quorum_and_bare_on_start_any() {
        use super::SagaWorkflowContract;

        crate::define_saga_workflow_contract! {
            struct AllOfContract {
                saga_type: "wf_all_of",
                first_step: a,
                failure_authority: any,
                success_criteria: all_of [a, b],
                overall_timeout_ms: 10_000,
                stalled_timeout_ms: 5_000,
                steps: {
                    a => { participant: "pa", depends_on: on_start, },
                    b => { participant: "pb", depends_on: on_start, },
                },
            }
        }
        crate::define_saga_workflow_contract! {
            struct AnyOfContract {
                saga_type: "wf_any_of",
                first_step: a,
                failure_authority: any,
                success_criteria: any_of [a, b],
                overall_timeout_ms: 10_000,
                stalled_timeout_ms: 5_000,
                steps: {
                    a => { participant: "pa", depends_on: on_start },
                    b => { participant: "pb", depends_on: on_start }
                }
            }
        }
        crate::define_saga_workflow_contract! {
            struct QuorumContract {
                saga_type: "wf_quorum",
                first_step: a,
                failure_authority: any,
                success_criteria: quorum (2, [a, b, c]),
                overall_timeout_ms: 10_000,
                stalled_timeout_ms: 5_000,
                steps: {
                    a => { participant: "pa", depends_on: on_start },
                    b => { participant: "pb", depends_on: on_start },
                    c => { participant: "pc", depends_on: on_start }
                }
            }
        }

        assert!(AllOfContract::validate().is_ok());
        assert!(matches!(
            AllOfContract::terminal_policy().success_criteria(),
            SuccessCriteria::AllOf(steps) if steps.len() == 2
        ));
        assert!(AnyOfContract::validate().is_ok());
        assert!(matches!(
            AnyOfContract::terminal_policy().success_criteria(),
            SuccessCriteria::AnyOf(steps) if steps.len() == 2
        ));
        assert!(QuorumContract::validate().is_ok());
        assert!(matches!(
            QuorumContract::terminal_policy().success_criteria(),
            SuccessCriteria::Quorum { group_steps, required_count: 2 } if group_steps.len() == 3
        ));
    }

    #[test]
    fn effective_terminal_policy_populates_empty_workflow_steps() {
        use super::SagaWorkflowContract;

        struct EmptyStepsPolicyContract;
        impl SagaWorkflowContract for EmptyStepsPolicyContract {
            fn saga_type() -> &'static str {
                "empty_steps_wf"
            }

            fn first_step() -> &'static str {
                "a"
            }

            fn steps() -> &'static [SagaWorkflowStepContract] {
                &[SagaWorkflowStepContract {
                    step_name: "a",
                    participant_id: "pa",
                    depends_on: DependencySpec::OnSagaStart,
                }]
            }

            fn terminal_policy() -> crate::TerminalPolicy {
                policy_all_of("empty_steps_wf", &["a"])
            }
        }

        assert!(
            EmptyStepsPolicyContract::terminal_policy()
                .workflow_steps()
                .is_empty()
        );
        let effective = EmptyStepsPolicyContract::effective_terminal_policy();
        assert_eq!(
            effective.workflow_steps(),
            EmptyStepsPolicyContract::steps()
        );
        assert!(EmptyStepsPolicyContract::validate().is_ok());
    }

    #[test]
    fn workflow_satisfiable_with_handles_more_than_64_steps_heap_memo() {
        let mut names: Vec<&'static str> = Vec::with_capacity(70);
        for i in 0..70 {
            names.push(Box::leak(format!("s{i}").into_boxed_str()));
        }
        let steps: Vec<SagaWorkflowStepContract> = (0..70)
            .map(|i| SagaWorkflowStepContract {
                step_name: names[i],
                participant_id: "p",
                depends_on: if i == 0 {
                    DependencySpec::OnSagaStart
                } else {
                    DependencySpec::After(names[i - 1])
                },
            })
            .collect();
        let criteria = SuccessCriteria::AllOf(HashSet::from([names[69].into()]));
        assert!(super::workflow_satisfiable_with(&steps, &criteria, |_| {
            true
        }));
        assert!(!super::workflow_satisfiable_with(
            &steps,
            &criteria,
            |name| name != names[35]
        ));
        assert!(super::workflow_satisfiable_with_completed(
            &steps,
            &criteria,
            |name| name != names[35],
            |name| name == names[36],
        ));
    }

    #[test]
    fn dependency_steps_returns_borrowed_slices() {
        let on_start = DependencySpec::OnSagaStart;
        let after = DependencySpec::After("a");
        let any_of = DependencySpec::AnyOf(&["a", "b"]);
        let all_of = DependencySpec::AllOf(&["c", "d"]);
        assert!(super::dependency_steps(&on_start).is_empty());
        assert_eq!(super::dependency_steps(&after), &["a"]);
        assert_eq!(super::dependency_steps(&any_of), &["a", "b"]);
        assert_eq!(super::dependency_steps(&all_of), &["c", "d"]);
    }

    #[test]
    fn workflow_satisfiable_with_completed_short_circuits_upstream_failure() {
        let steps = [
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
                step_name: "end",
                participant_id: "pe",
                depends_on: DependencySpec::After("mid"),
            },
        ];
        let criteria = SuccessCriteria::AllOf(HashSet::from(["end".into()]));
        // Without marking `mid` completed, dead `a` makes `end` unreachable.
        assert!(!super::workflow_satisfiable_with(&steps, &criteria, |n| {
            n != "a"
        }));
        // Once `mid` is completed, dead upstream `a` cannot make `end` unreachable.
        assert!(super::workflow_satisfiable_with_completed(
            &steps,
            &criteria,
            |n| n != "a",
            |n| n == "mid",
        ));
        // Dead `end` itself (not completed) is still unreachable.
        assert!(!super::workflow_satisfiable_with_completed(
            &steps,
            &criteria,
            |n| n != "end",
            |n| n == "mid",
        ));
    }

    #[test]
    fn rejects_reserved_terminal_resolver_participant_id() {
        static STEPS: &[SagaWorkflowStepContract] = &[SagaWorkflowStepContract {
            step_name: "a",
            participant_id: crate::TERMINAL_RESOLVER_STEP,
            depends_on: DependencySpec::OnSagaStart,
        }];
        let policy = crate::TerminalPolicy::try_new(
            "reserved_pid_test".into(),
            "reserved_pid_test/default".into(),
            FailureAuthority::AnyParticipant,
            SuccessCriteria::AllOf(HashSet::from(["a".into()])),
            Duration::from_secs(10),
            Duration::from_secs(10),
            STEPS,
        );
        assert!(
            matches!(
                policy,
                Err(crate::TerminalPolicyError::InvalidWorkflowGraph(msg))
                    if msg.contains("participant_id") && msg.contains("reserved")
            ),
            "expected reserved participant_id error, got {policy:?}"
        );
        let contract_policy = crate::TerminalPolicy::new_unchecked(
            "reserved_pid_test".into(),
            "reserved_pid_test/default".into(),
            FailureAuthority::AnyParticipant,
            SuccessCriteria::AllOf(HashSet::from(["a".into()])),
            Duration::from_secs(10),
            Duration::from_secs(10),
            &[],
        );
        let err = validate_workflow_contract("reserved_pid_test", "a", STEPS, &contract_policy)
            .expect_err("contract validation must reject reserved participant_id");
        assert!(
            err.as_str().contains("participant_id") && err.as_str().contains("reserved"),
            "unexpected error message: {err}"
        );
    }

    #[test]
    fn invalid_macro_contracts_return_err_instead_of_panicking() {
        use super::SagaWorkflowContract;

        crate::define_saga_workflow_contract! {
            struct CyclicContract {
                saga_type: "wf_cyclic",
                first_step: entry,
                failure_authority: any,
                success_criteria: all_of [entry, a, b],
                overall_timeout_ms: 10_000,
                stalled_timeout_ms: 5_000,
                steps: {
                    entry => { participant: "pe", depends_on: on_start },
                    a => { participant: "pa", depends_on: after [b] },
                    b => { participant: "pb", depends_on: after [a] },
                }
            }
        }
        crate::define_saga_workflow_contract! {
            struct ZeroOverallTimeoutContract {
                saga_type: "wf_zero_overall",
                first_step: a,
                failure_authority: any,
                success_criteria: all_of [a],
                overall_timeout_ms: 0,
                stalled_timeout_ms: 5_000,
                steps: {
                    a => { participant: "pa", depends_on: on_start },
                }
            }
        }
        crate::define_saga_workflow_contract! {
            struct ZeroStalledTimeoutContract {
                saga_type: "wf_zero_stalled",
                first_step: a,
                failure_authority: any,
                success_criteria: all_of [a],
                overall_timeout_ms: 10_000,
                stalled_timeout_ms: 0,
                steps: {
                    a => { participant: "pa", depends_on: on_start },
                }
            }
        }
        crate::define_saga_workflow_contract! {
            struct ZeroQuorumContract {
                saga_type: "wf_zero_quorum",
                first_step: a,
                failure_authority: any,
                success_criteria: quorum (0, [a, b]),
                overall_timeout_ms: 10_000,
                stalled_timeout_ms: 5_000,
                steps: {
                    a => { participant: "pa", depends_on: on_start },
                    b => { participant: "pb", depends_on: on_start },
                }
            }
        }
        crate::define_saga_workflow_contract! {
            struct OversizedQuorumContract {
                saga_type: "wf_oversized_quorum",
                first_step: a,
                failure_authority: any,
                success_criteria: quorum (3, [a, b]),
                overall_timeout_ms: 10_000,
                stalled_timeout_ms: 5_000,
                steps: {
                    a => { participant: "pa", depends_on: on_start },
                    b => { participant: "pb", depends_on: on_start },
                }
            }
        }

        let bus = crate::SagaChoreographyBus::new();

        assert!(CyclicContract::validate().is_err());
        assert!(bus.workflow::<CyclicContract>().is_err());

        assert!(ZeroOverallTimeoutContract::validate().is_err());
        assert!(bus.workflow::<ZeroOverallTimeoutContract>().is_err());

        assert!(ZeroStalledTimeoutContract::validate().is_err());
        assert!(bus.workflow::<ZeroStalledTimeoutContract>().is_err());

        assert!(ZeroQuorumContract::validate().is_err());
        assert!(bus.workflow::<ZeroQuorumContract>().is_err());

        assert!(OversizedQuorumContract::validate().is_err());
        assert!(bus.workflow::<OversizedQuorumContract>().is_err());
    }
}
