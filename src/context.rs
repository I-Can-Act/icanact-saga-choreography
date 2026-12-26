//! Saga context and identity types

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

static LAST_RUN_START: AtomicU64 = AtomicU64::new(0);

/// Inclusive upper bound for run-start tokens. Both validation and allocation
/// fail closed above this ceiling, leaving a `2^32` headroom guard band below `u64::MAX`.
pub(crate) const MAX_OBSERVABLE_RUN_START_MILLIS: u64 = u64::MAX - (1u64 << 32);

fn observe_high_water(counter: &AtomicU64, retained: u64) -> Result<(), &'static str> {
    if retained > MAX_OBSERVABLE_RUN_START_MILLIS {
        return Err("durable run start token high-water mark exceeds safe allocation ceiling");
    }
    counter.fetch_max(retained, Ordering::AcqRel);
    Ok(())
}

/// Upper bound for `step_index` matching `rkyv`'s 32-bit `ArchivedUsize` wire format.
pub(crate) const MAX_STEP_INDEX: usize = u32::MAX as usize;

/// Validation errors returned when constructing a [`SagaContext`].
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SagaContextError {
    /// The `saga_type` failed topic validation.
    #[error("invalid saga_type: {reason}")]
    InvalidSagaType {
        /// Validation failure reason.
        reason: Box<str>,
    },
    /// The `step_name` was empty.
    #[error("step_name cannot be empty")]
    EmptyStepName,
    /// The `step_name` matched the reserved terminal resolver step name.
    #[error("step_name `{step_name}` is reserved")]
    ReservedStepName {
        /// Reserved step name that was rejected.
        step_name: Box<str>,
    },
    /// The `step_index` exceeded `u32::MAX`, which truncates in `rkyv`'s default 32-bit `ArchivedUsize`.
    #[error("step_index {step_index} exceeds maximum representable value {max}", max = u32::MAX)]
    StepIndexOutOfRange {
        /// Out-of-range step index that was rejected.
        step_index: usize,
    },
    /// The `saga_started_at_millis` run-start token was zero.
    #[error("saga_started_at_millis must be greater than zero")]
    ZeroRunStart,
    /// The `saga_started_at_millis` run-start token exceeded the safe allocation ceiling.
    #[error("saga_started_at_millis exceeds safe allocation ceiling")]
    ExhaustedRunStart,
}

fn allocate_run_start(counter: &AtomicU64, now_millis: u64) -> u64 {
    try_allocate_run_start(counter, now_millis).expect("run start token exhausted")
}

fn try_allocate_run_start(counter: &AtomicU64, now_millis: u64) -> Result<u64, SagaContextError> {
    let mut previous = counter.load(Ordering::Relaxed);
    loop {
        if previous >= MAX_OBSERVABLE_RUN_START_MILLIS {
            return Err(SagaContextError::ExhaustedRunStart);
        }
        let next = now_millis.max(previous.saturating_add(1));
        if next > MAX_OBSERVABLE_RUN_START_MILLIS {
            return Err(SagaContextError::ExhaustedRunStart);
        }
        match counter.compare_exchange_weak(previous, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return Ok(next),
            Err(observed) => previous = observed,
        }
    }
}

/// Validates invariants on a `SagaContext` admitted to or decoded from storage.
pub(crate) fn validate_saga_context(ctx: &SagaContext) -> Result<(), String> {
    if ctx.saga_started_at_millis == 0
        || ctx.saga_started_at_millis > MAX_OBSERVABLE_RUN_START_MILLIS
    {
        return Err(format!(
            "corrupt SagaContext: invalid saga_started_at_millis={}",
            ctx.saga_started_at_millis
        ));
    }
    if ctx.step_name.is_empty() {
        return Err("corrupt SagaContext: empty step_name".into());
    }
    crate::workflow_contract::validate_saga_topic(&ctx.saga_type)
        .map_err(|reason| format!("corrupt SagaContext: invalid saga_type: {reason}"))
}

fn validate_non_reserved_step_name(step_name: Box<str>) -> Result<Box<str>, SagaContextError> {
    if step_name.is_empty() {
        return Err(SagaContextError::EmptyStepName);
    }
    if step_name.as_ref() == crate::TERMINAL_RESOLVER_STEP {
        return Err(SagaContextError::ReservedStepName { step_name });
    }
    Ok(step_name)
}

/// Unique identifier for a saga execution
#[derive(
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub struct SagaId(pub u64);

impl SagaId {
    /// Create a new saga ID
    pub fn new(id: u64) -> Self {
        Self(id)
    }

    /// Get the raw ID value
    pub fn get(&self) -> u64 {
        self.0
    }
}

impl std::fmt::Debug for SagaId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SagaId({})", self.0)
    }
}

impl std::fmt::Display for SagaId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Peer ID type (matches icanact-core)
pub type PeerId = [u8; 32];

/// Correlation context passed with every saga event.
///
/// Fields are encapsulated so run-identity fencing (`saga_id`, `saga_type`,
/// `saga_started_at_millis`) and trace lineage cannot be mutated out from under
/// replay protection after construction.
#[derive(Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct SagaContext {
    /// Unique saga execution identifier
    pub(crate) saga_id: SagaId,
    /// Type of saga (e.g., "order_workflow")
    pub(crate) saga_type: Box<str>,
    /// Name of the current step
    pub(crate) step_name: Box<str>,
    /// Correlation ID linking all events in this saga
    pub(crate) correlation_id: u64,
    /// ID of the event that caused this one
    pub(crate) causation_id: u64,
    /// Per-event trace/span ID. `correlation_id` is stable for the saga.
    pub(crate) trace_id: u64,
    /// Index of this step in the workflow
    pub(crate) step_index: usize,
    /// Retry attempt number (0 = first attempt)
    pub(crate) attempt: u32,
    /// Peer ID of the saga initiator
    pub(crate) initiator_peer_id: PeerId,
    /// Logical run identity allocated by `next_run_start_millis`, not a timeout anchor.
    pub(crate) saga_started_at_millis: u64,
    /// Timestamp of this event (millis since UNIX epoch)
    pub(crate) event_timestamp_millis: u64,
}

impl SagaContext {
    /// Epoch milliseconds advanced only by monotonic elapsed time after initialization.
    pub fn now_millis() -> u64 {
        static ANCHOR: OnceLock<(u64, Instant)> = OnceLock::new();
        if let Some((epoch_millis, instant)) = ANCHOR.get() {
            return epoch_millis
                .saturating_add(instant.elapsed().as_millis().min(u64::MAX as u128) as u64);
        }
        let instant = Instant::now();
        let epoch_millis = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(duration) => duration.as_millis().min(u64::MAX as u128) as u64,
            Err(err) => {
                tracing::error!(
                    target: "core::saga",
                    event = "saga_now_millis_failed",
                    error = %err
                );
                return 0;
            }
        };
        let (epoch_millis, instant) = ANCHOR.get_or_init(|| (epoch_millis, instant));
        epoch_millis.saturating_add(instant.elapsed().as_millis().min(u64::MAX as u128) as u64)
    }

    /// Allocate a process-unique, increasing run identity. Not an elapsed-time clock.
    ///
    /// Panics on exhaustion rather than wrapping or reusing an identity.
    /// Production callers should prefer [`Self::try_next_run_start_millis`].
    pub fn next_run_start_millis() -> u64 {
        allocate_run_start(&LAST_RUN_START, Self::now_millis())
    }

    /// Allocate a process-unique, increasing run identity without panicking on exhaustion.
    pub fn try_next_run_start_millis() -> Result<u64, SagaContextError> {
        try_allocate_run_start(&LAST_RUN_START, Self::now_millis())
    }

    /// Read the latest observed/allocated run-start token without advancing it.
    #[must_use]
    pub fn current_run_start_millis() -> u64 {
        LAST_RUN_START.load(Ordering::Acquire)
    }

    /// Advance the process-global run-start floor from a durable store high-water mark.
    ///
    /// Fails closed if `retained` exceeds [`MAX_OBSERVABLE_RUN_START_MILLIS`].
    pub(crate) fn observe_durable_high_water_millis(retained: u64) -> Result<(), &'static str> {
        observe_high_water(&LAST_RUN_START, retained)
    }

    /// Retained identities must precede all subsequently allocated run tokens.
    ///
    /// Values exceeding [`MAX_OBSERVABLE_RUN_START_MILLIS`] are ignored rather than
    /// poisoning the process-global allocator.
    pub(crate) fn observe_run_start_millis(retained: u64) {
        if let Err(error) = Self::observe_durable_high_water_millis(retained) {
            tracing::error!(
                target: "core::saga",
                event = "run_start_high_water_rejected",
                retained,
                error
            );
        }
    }

    /// Construct a validated root context for a new saga run without panicking.
    pub fn try_new_root(
        saga_id: SagaId,
        saga_type: impl Into<Box<str>>,
        first_step: impl Into<Box<str>>,
    ) -> Result<Self, SagaContextError> {
        let saga_type = saga_type.into();
        let first_step = validate_non_reserved_step_name(first_step.into())?;
        crate::workflow_contract::validate_saga_topic(&saga_type).map_err(|reason| {
            SagaContextError::InvalidSagaType {
                reason: reason.into(),
            }
        })?;
        let started_at = Self::try_next_run_start_millis()?;
        let now = Self::now_millis();
        let trace_id = Self::next_trace_id();
        Ok(Self {
            saga_id,
            saga_type,
            step_name: first_step,
            correlation_id: saga_id.get(),
            causation_id: trace_id,
            trace_id,
            step_index: 0,
            attempt: 0,
            initiator_peer_id: [0; 32],
            saga_started_at_millis: started_at,
            event_timestamp_millis: now,
        })
    }

    /// Construct a validated explicit saga context without mutating the global run-token counter.
    ///
    /// Permits `step_name == TERMINAL_RESOLVER_STEP` so durable resolver replay fixtures remain valid.
    #[allow(clippy::too_many_arguments)]
    pub fn try_from_parts(
        saga_id: SagaId,
        saga_type: impl Into<Box<str>>,
        step_name: impl Into<Box<str>>,
        correlation_id: u64,
        causation_id: u64,
        trace_id: u64,
        step_index: usize,
        attempt: u32,
        initiator_peer_id: PeerId,
        saga_started_at_millis: u64,
        event_timestamp_millis: u64,
    ) -> Result<Self, SagaContextError> {
        let saga_type = saga_type.into();
        let step_name = step_name.into();
        crate::workflow_contract::validate_saga_topic(&saga_type).map_err(|reason| {
            SagaContextError::InvalidSagaType {
                reason: reason.into(),
            }
        })?;
        if step_name.is_empty() {
            return Err(SagaContextError::EmptyStepName);
        }
        if u32::try_from(step_index).is_err() {
            return Err(SagaContextError::StepIndexOutOfRange { step_index });
        }
        if saga_started_at_millis == 0 {
            return Err(SagaContextError::ZeroRunStart);
        }
        if saga_started_at_millis > MAX_OBSERVABLE_RUN_START_MILLIS {
            return Err(SagaContextError::ExhaustedRunStart);
        }
        Ok(Self::from_parts_raw(
            saga_id,
            saga_type,
            step_name,
            correlation_id,
            causation_id,
            trace_id,
            step_index,
            attempt,
            initiator_peer_id,
            saga_started_at_millis,
            event_timestamp_millis,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn from_parts_raw(
        saga_id: SagaId,
        saga_type: impl Into<Box<str>>,
        step_name: impl Into<Box<str>>,
        correlation_id: u64,
        causation_id: u64,
        trace_id: u64,
        step_index: usize,
        attempt: u32,
        initiator_peer_id: PeerId,
        saga_started_at_millis: u64,
        event_timestamp_millis: u64,
    ) -> Self {
        Self {
            saga_id,
            saga_type: saga_type.into(),
            step_name: step_name.into(),
            correlation_id,
            causation_id,
            trace_id,
            step_index,
            attempt,
            initiator_peer_id,
            saga_started_at_millis,
            event_timestamp_millis,
        }
    }

    /// Construct an unvalidated `SagaContext` strictly for adversarial malformed-context testing.
    ///
    /// Production callers must use [`Self::try_new_root`] or [`Self::try_from_parts`].
    #[cfg(any(test, feature = "test-harness"))]
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn from_parts_unchecked(
        saga_id: SagaId,
        saga_type: impl Into<Box<str>>,
        step_name: impl Into<Box<str>>,
        correlation_id: u64,
        causation_id: u64,
        trace_id: u64,
        step_index: usize,
        attempt: u32,
        initiator_peer_id: PeerId,
        saga_started_at_millis: u64,
        event_timestamp_millis: u64,
    ) -> Self {
        Self::from_parts_raw(
            saga_id,
            saga_type,
            step_name,
            correlation_id,
            causation_id,
            trace_id,
            step_index,
            attempt,
            initiator_peer_id,
            saga_started_at_millis,
            event_timestamp_millis,
        )
    }

    #[cfg(not(any(test, feature = "test-harness")))]
    #[allow(dead_code, clippy::too_many_arguments)]
    pub(crate) fn from_parts_unchecked(
        saga_id: SagaId,
        saga_type: impl Into<Box<str>>,
        step_name: impl Into<Box<str>>,
        correlation_id: u64,
        causation_id: u64,
        trace_id: u64,
        step_index: usize,
        attempt: u32,
        initiator_peer_id: PeerId,
        saga_started_at_millis: u64,
        event_timestamp_millis: u64,
    ) -> Self {
        Self::from_parts_raw(
            saga_id,
            saga_type,
            step_name,
            correlation_id,
            causation_id,
            trace_id,
            step_index,
            attempt,
            initiator_peer_id,
            saga_started_at_millis,
            event_timestamp_millis,
        )
    }

    /// Returns the saga execution identifier.
    #[must_use]
    pub fn saga_id(&self) -> SagaId {
        self.saga_id
    }

    /// Returns the saga type name.
    #[must_use]
    pub fn saga_type(&self) -> &str {
        &self.saga_type
    }

    /// Returns the current step name.
    #[must_use]
    pub fn step_name(&self) -> &str {
        &self.step_name
    }

    /// Returns the correlation ID shared across events in this saga.
    #[must_use]
    pub fn correlation_id(&self) -> u64 {
        self.correlation_id
    }

    /// Returns the ID of the event that caused this event.
    #[must_use]
    pub fn causation_id(&self) -> u64 {
        self.causation_id
    }

    /// Returns the per-event trace ID.
    #[must_use]
    pub fn trace_id(&self) -> u64 {
        self.trace_id
    }

    /// Returns the zero-based step index in the workflow.
    #[must_use]
    pub fn step_index(&self) -> usize {
        self.step_index
    }

    /// Returns the retry attempt number (`0` for the first attempt).
    #[must_use]
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Returns the peer ID of the saga initiator.
    #[must_use]
    pub fn initiator_peer_id(&self) -> PeerId {
        self.initiator_peer_id
    }

    /// Returns the logical run-start identity token for this execution.
    #[must_use]
    pub fn saga_started_at_millis(&self) -> u64 {
        self.saga_started_at_millis
    }

    /// Returns the event timestamp in milliseconds since the UNIX epoch.
    #[must_use]
    pub fn event_timestamp_millis(&self) -> u64 {
        self.event_timestamp_millis
    }

    /// Returns a copy of this context with a validated `step_name`.
    ///
    /// Rejects empty step names and the reserved terminal resolver step name.
    pub fn try_with_step_name(
        mut self,
        step_name: impl Into<Box<str>>,
    ) -> Result<Self, SagaContextError> {
        self.step_name = validate_non_reserved_step_name(step_name.into())?;
        Ok(self)
    }

    /// Returns a copy of this context with an updated `correlation_id`.
    #[must_use]
    pub fn with_correlation_id(mut self, correlation_id: u64) -> Self {
        self.correlation_id = correlation_id;
        self
    }

    /// Returns a copy of this context with an updated `causation_id`.
    #[must_use]
    pub fn with_causation_id(mut self, causation_id: u64) -> Self {
        self.causation_id = causation_id;
        self
    }

    /// Returns a copy of this context with an updated `trace_id`.
    #[must_use]
    pub fn with_trace_id(mut self, trace_id: u64) -> Self {
        self.trace_id = trace_id;
        self
    }

    /// Returns a copy of this context with an updated `step_index`, clamped to `u32::MAX`
    /// to preserve lossless `rkyv` serialization.
    #[must_use]
    pub fn with_step_index(mut self, step_index: usize) -> Self {
        self.step_index = step_index.min(MAX_STEP_INDEX);
        self
    }

    /// Returns a copy of this context with an updated retry `attempt`.
    #[must_use]
    pub fn with_attempt(mut self, attempt: u32) -> Self {
        self.attempt = attempt;
        self
    }

    /// Returns a copy of this context with an updated `initiator_peer_id`.
    #[must_use]
    pub fn with_initiator_peer_id(mut self, initiator_peer_id: PeerId) -> Self {
        self.initiator_peer_id = initiator_peer_id;
        self
    }

    /// Returns a copy of this context with an updated `event_timestamp_millis`.
    #[must_use]
    pub fn with_event_timestamp_millis(mut self, event_timestamp_millis: u64) -> Self {
        self.event_timestamp_millis = event_timestamp_millis;
        self
    }

    /// Creates a validated context for the next step in sequence.
    ///
    /// Rejects empty step names and the reserved terminal resolver step name.
    pub fn try_next_step(&self, step_name: impl Into<Box<str>>) -> Result<Self, SagaContextError> {
        let step_name = validate_non_reserved_step_name(step_name.into())?;
        Ok(self.next_step_raw(step_name))
    }

    fn next_step_raw(&self, step_name: impl Into<Box<str>>) -> Self {
        Self {
            step_name: step_name.into(),
            causation_id: self.trace_id,
            trace_id: Self::next_trace_id(),
            step_index: self.step_index.saturating_add(1).min(MAX_STEP_INDEX),
            attempt: 0,
            event_timestamp_millis: Self::now_millis(),
            ..self.clone()
        }
    }

    /// Creates an unvalidated next-step context strictly for internal resolver authority
    /// and adversarial malformed-context testing.
    ///
    /// Production callers must use [`Self::try_next_step`].
    #[cfg(any(test, feature = "test-harness"))]
    #[must_use]
    pub fn next_step_unchecked(&self, step_name: impl Into<Box<str>>) -> Self {
        self.next_step_raw(step_name)
    }

    #[cfg(not(any(test, feature = "test-harness")))]
    pub(crate) fn next_step_unchecked(&self, step_name: impl Into<Box<str>>) -> Self {
        self.next_step_raw(step_name)
    }

    /// Allocates the next process-local trace ID.
    pub fn next_trace_id() -> u64 {
        static COUNTER: AtomicU64 = AtomicU64::new(1);
        COUNTER.fetch_add(1, Ordering::Relaxed)
    }
}

impl std::fmt::Debug for SagaContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SagaContext")
            .field("saga_id", &self.saga_id)
            .field("saga_type", &self.saga_type)
            .field("step_name", &self.step_name)
            .field("saga_started_at_millis", &self.saga_started_at_millis)
            .field("correlation_id", &self.correlation_id)
            .field("causation_id", &self.causation_id)
            .field("trace_id", &self.trace_id)
            .field("step_index", &self.step_index)
            .field("attempt", &self.attempt)
            .field("event_timestamp_millis", &self.event_timestamp_millis)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64;
    use std::time::Instant;

    #[test]
    fn clock_does_not_regress_or_inflate_during_run_token_burst() {
        let elapsed = Instant::now();
        let before = SagaContext::now_millis();
        let mut previous_clock = before;
        let mut previous_token = SagaContext::next_run_start_millis();
        for _ in 0..50_000 {
            let token = SagaContext::next_run_start_millis();
            let clock = SagaContext::now_millis();
            assert!(token > previous_token, "run tokens must strictly increase");
            assert!(clock >= previous_clock, "elapsed clock must not regress");
            assert!(
                clock <= before + elapsed.elapsed().as_millis() as u64 + 1,
                "run identity allocation must not fabricate elapsed time"
            );
            previous_token = token;
            previous_clock = clock;
        }
    }

    #[test]
    fn run_tokens_increase_at_identical_and_regressing_clock_samples() {
        let counter = AtomicU64::new(0);
        assert_eq!(allocate_run_start(&counter, 1_000), 1_000);
        assert_eq!(allocate_run_start(&counter, 1_000), 1_001);
        assert_eq!(allocate_run_start(&counter, 900), 1_002);
        assert_eq!(allocate_run_start(&counter, 2_000), 2_000);
    }

    #[test]
    fn concurrent_run_tokens_are_unique() {
        let counter = AtomicU64::new(0);
        let mut tokens = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        (0..1_000)
                            .map(|_| allocate_run_start(&counter, 1_000))
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            handles
                .into_iter()
                .flat_map(|handle| handle.join().unwrap())
                .collect::<Vec<_>>()
        });
        tokens.sort_unstable();
        assert_eq!(tokens.len(), 8_000);
        assert_eq!(tokens.first(), Some(&1_000));
        assert_eq!(tokens.last(), Some(&8_999));
        assert!(tokens.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[test]
    #[should_panic(expected = "run start token exhausted")]
    fn exhausted_run_tokens_fail_closed_instead_of_reusing_identity() {
        let counter = AtomicU64::new(MAX_OBSERVABLE_RUN_START_MILLIS - 1);
        assert_eq!(
            allocate_run_start(&counter, 0),
            MAX_OBSERVABLE_RUN_START_MILLIS
        );
        allocate_run_start(&counter, 0);
    }

    #[test]
    fn new_root_allocates_monotonic_run_tokens_and_next_step_saturates_index() {
        let first = SagaContext::try_new_root(SagaId::new(42), "order_flow", "reserve").unwrap();
        let second = SagaContext::try_new_root(SagaId::new(42), "order_flow", "reserve").unwrap();
        assert!(second.saga_started_at_millis > first.saga_started_at_millis);
        assert!(second.trace_id > first.trace_id);
        assert_eq!(first.correlation_id, 42);
        assert_eq!(first.causation_id, first.trace_id);
        assert_eq!(first.step_index, 0);
        assert_eq!(first.attempt, 0);

        let mut maxed = first;
        maxed.step_index = usize::MAX;
        let next = maxed.next_step_unchecked("capture");
        assert_eq!(next.step_index, MAX_STEP_INDEX);
        assert_eq!(next.causation_id, maxed.trace_id);
        assert_eq!(next.step_name.as_ref(), "capture");
        assert_eq!(next.attempt, 0);

        let from_string = maxed.next_step_unchecked(String::from("settle"));
        assert_eq!(from_string.step_name(), "settle");
        let from_boxed = maxed.next_step_unchecked(Box::<str>::from("archive"));
        assert_eq!(from_boxed.step_name(), "archive");
    }

    #[test]
    fn from_parts_and_high_water_rejection_never_poison_run_tokens() {
        let before = SagaContext::current_run_start_millis();
        let ctx_near_max = SagaContext::from_parts_unchecked(
            SagaId::new(1),
            "wf",
            "step",
            1,
            1,
            1,
            0,
            0,
            [0; 32],
            u64::MAX - 1,
            10,
        );
        let ctx_max = SagaContext::from_parts_unchecked(
            SagaId::new(2),
            "wf",
            "step",
            2,
            2,
            2,
            0,
            0,
            [0; 32],
            u64::MAX,
            10,
        );
        assert_eq!(ctx_near_max.saga_started_at_millis(), u64::MAX - 1);
        assert_eq!(ctx_max.saga_started_at_millis(), u64::MAX);
        // Other unit tests run in parallel and may legitimately advance LAST_RUN_START by small amounts;
        // verify it was never jumped up to or past the ceiling.
        assert!(SagaContext::current_run_start_millis() < MAX_OBSERVABLE_RUN_START_MILLIS);

        assert!(
            SagaContext::observe_durable_high_water_millis(MAX_OBSERVABLE_RUN_START_MILLIS + 1)
                .is_err()
        );
        assert!(SagaContext::observe_durable_high_water_millis(u64::MAX).is_err());
        SagaContext::observe_run_start_millis(u64::MAX - 1);
        assert!(SagaContext::current_run_start_millis() < MAX_OBSERVABLE_RUN_START_MILLIS);

        let next = SagaContext::next_run_start_millis();
        assert!(next > before);
        assert!(next < MAX_OBSERVABLE_RUN_START_MILLIS);

        let local = AtomicU64::new(0);
        assert!(observe_high_water(&local, MAX_OBSERVABLE_RUN_START_MILLIS).is_ok());
        assert_eq!(
            local.load(Ordering::Acquire),
            MAX_OBSERVABLE_RUN_START_MILLIS
        );
        assert!(observe_high_water(&local, MAX_OBSERVABLE_RUN_START_MILLIS + 1).is_err());
        assert_eq!(
            local.load(Ordering::Acquire),
            MAX_OBSERVABLE_RUN_START_MILLIS
        );
    }

    #[test]
    fn try_new_root_and_try_from_parts_validate_fields() {
        let overlong = "a".repeat(crate::workflow_contract::MAX_SAGA_TYPE_BYTES + 1);
        for bad_type in ["", "bad topic", "tab\t", "café", overlong.as_str()] {
            assert!(matches!(
                SagaContext::try_new_root(SagaId::new(1), bad_type, "step"),
                Err(SagaContextError::InvalidSagaType { .. })
            ));
            assert!(matches!(
                SagaContext::try_from_parts(
                    SagaId::new(1),
                    bad_type,
                    "step",
                    1,
                    1,
                    1,
                    0,
                    0,
                    [0; 32],
                    100,
                    100
                ),
                Err(SagaContextError::InvalidSagaType { .. })
            ));
        }

        assert_eq!(
            SagaContext::try_new_root(SagaId::new(1), "wf", ""),
            Err(SagaContextError::EmptyStepName)
        );
        assert_eq!(
            SagaContext::try_new_root(SagaId::new(1), "wf", crate::TERMINAL_RESOLVER_STEP),
            Err(SagaContextError::ReservedStepName {
                step_name: crate::TERMINAL_RESOLVER_STEP.into(),
            })
        );
        let root = SagaContext::try_new_root(SagaId::new(7), "wf", "reserve").unwrap();
        assert_eq!(root.saga_id(), SagaId::new(7));
        assert_eq!(root.saga_type(), "wf");
        assert_eq!(root.step_name(), "reserve");
        assert_eq!(root.step_index(), 0);
        assert_eq!(root.attempt(), 0);
        assert!(root.saga_started_at_millis() > 0);

        assert_eq!(
            SagaContext::try_from_parts(SagaId::new(1), "wf", "", 1, 1, 1, 0, 0, [0; 32], 100, 100),
            Err(SagaContextError::EmptyStepName)
        );
        assert_eq!(
            SagaContext::try_from_parts(SagaId::new(1), "wf", "s", 1, 1, 1, 0, 0, [0; 32], 0, 100),
            Err(SagaContextError::ZeroRunStart)
        );
        assert_eq!(
            SagaContext::try_from_parts(
                SagaId::new(1),
                "wf",
                "s",
                1,
                1,
                1,
                0,
                0,
                [0; 32],
                MAX_OBSERVABLE_RUN_START_MILLIS + 1,
                100
            ),
            Err(SagaContextError::ExhaustedRunStart)
        );
        assert_eq!(
            SagaContext::try_from_parts(
                SagaId::new(1),
                "wf",
                "s",
                1,
                1,
                1,
                0,
                0,
                [0; 32],
                u64::MAX,
                100
            ),
            Err(SagaContextError::ExhaustedRunStart)
        );

        let replay = SagaContext::try_from_parts(
            SagaId::new(9),
            "wf",
            crate::TERMINAL_RESOLVER_STEP,
            9,
            8,
            7,
            2,
            1,
            [3; 32],
            MAX_OBSERVABLE_RUN_START_MILLIS,
            500,
        )
        .unwrap();
        assert_eq!(replay.step_name(), crate::TERMINAL_RESOLVER_STEP);
        assert_eq!(
            replay.saga_started_at_millis(),
            MAX_OBSERVABLE_RUN_START_MILLIS
        );
        // Parallel tests may advance LAST_RUN_START slightly; verify try_from_parts never jumped it to the ceiling.
        assert!(SagaContext::current_run_start_millis() < MAX_OBSERVABLE_RUN_START_MILLIS);
    }

    #[test]
    fn try_allocate_run_start_fails_closed_at_ceiling_without_panicking() {
        let counter = AtomicU64::new(MAX_OBSERVABLE_RUN_START_MILLIS - 1);
        assert_eq!(
            try_allocate_run_start(&counter, 0),
            Ok(MAX_OBSERVABLE_RUN_START_MILLIS)
        );
        assert_eq!(
            try_allocate_run_start(&counter, 0),
            Err(SagaContextError::ExhaustedRunStart)
        );
        assert_eq!(
            counter.load(Ordering::Acquire),
            MAX_OBSERVABLE_RUN_START_MILLIS
        );

        let maxed = AtomicU64::new(u64::MAX);
        assert_eq!(
            try_allocate_run_start(&maxed, 0),
            Err(SagaContextError::ExhaustedRunStart)
        );

        let low = AtomicU64::new(10);
        assert_eq!(
            try_allocate_run_start(&low, MAX_OBSERVABLE_RUN_START_MILLIS + 1),
            Err(SagaContextError::ExhaustedRunStart)
        );
        assert_eq!(low.load(Ordering::Acquire), 10);
    }

    #[test]
    fn try_with_step_name_and_try_next_step_reject_empty_and_reserved_names() {
        let root = SagaContext::try_new_root(SagaId::new(11), "wf", "reserve").unwrap();

        assert_eq!(
            root.clone().try_with_step_name(""),
            Err(SagaContextError::EmptyStepName)
        );
        assert_eq!(
            root.clone()
                .try_with_step_name(crate::TERMINAL_RESOLVER_STEP),
            Err(SagaContextError::ReservedStepName {
                step_name: crate::TERMINAL_RESOLVER_STEP.into(),
            })
        );
        let renamed = root.clone().try_with_step_name("charge").unwrap();
        assert_eq!(renamed.step_name(), "charge");

        assert_eq!(root.try_next_step(""), Err(SagaContextError::EmptyStepName));
        assert_eq!(
            root.try_next_step(crate::TERMINAL_RESOLVER_STEP),
            Err(SagaContextError::ReservedStepName {
                step_name: crate::TERMINAL_RESOLVER_STEP.into(),
            })
        );
        let next = root.try_next_step("capture").unwrap();
        assert_eq!(next.step_name(), "capture");
        assert_eq!(next.step_index(), 1);
        assert_eq!(next.causation_id(), root.trace_id());
        assert_eq!(next.attempt(), 0);
    }

    #[test]
    fn step_index_rejects_above_u32_max_and_clamps_mutators_for_rkyv_roundtrip() {
        let max_idx = u32::MAX as usize;
        let ok = SagaContext::try_from_parts(
            SagaId::new(1),
            "wf",
            "step",
            1,
            1,
            1,
            max_idx,
            0,
            [0; 32],
            100,
            100,
        )
        .expect("u32::MAX must be accepted");
        assert_eq!(ok.step_index(), max_idx);

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&ok).expect("serialize");
        let decoded =
            rkyv::from_bytes::<SagaContext, rkyv::rancor::Error>(&bytes).expect("deserialize");
        assert_eq!(decoded, ok);

        #[cfg(target_pointer_width = "64")]
        {
            let overflow = max_idx + 1;
            assert_eq!(
                SagaContext::try_from_parts(
                    SagaId::new(1),
                    "wf",
                    "step",
                    1,
                    1,
                    1,
                    overflow,
                    0,
                    [0; 32],
                    100,
                    100
                ),
                Err(SagaContextError::StepIndexOutOfRange {
                    step_index: overflow,
                })
            );
            let clamped = ok.clone().with_step_index(usize::MAX);
            assert_eq!(clamped.step_index(), max_idx);
            let clamped_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&clamped).expect("serialize");
            let clamped_decoded =
                rkyv::from_bytes::<SagaContext, rkyv::rancor::Error>(&clamped_bytes)
                    .expect("deserialize");
            assert_eq!(clamped_decoded, clamped);
        }

        let next = ok.next_step_unchecked("next");
        assert_eq!(next.step_index(), max_idx);
    }
}
