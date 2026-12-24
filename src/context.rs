//! Saga context and identity types

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

static LAST_RUN_START: AtomicU64 = AtomicU64::new(0);

fn allocate_run_start(counter: &AtomicU64, now_millis: u64) -> u64 {
    let mut previous = counter.load(Ordering::Relaxed);
    loop {
        assert_ne!(previous, u64::MAX, "run start token exhausted");
        let next = now_millis.max(previous.saturating_add(1));
        match counter.compare_exchange_weak(previous, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return next,
            Err(observed) => previous = observed,
        }
    }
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
        let (epoch_millis, instant) = ANCHOR.get_or_init(|| {
            let instant = Instant::now();
            let epoch_millis = match SystemTime::now().duration_since(UNIX_EPOCH) {
                Ok(duration) => duration.as_millis().min(u64::MAX as u128) as u64,
                Err(err) => {
                    tracing::error!(
                        target: "core::saga",
                        event = "saga_now_millis_failed",
                        error = %err
                    );
                    0
                }
            };
            (epoch_millis, instant)
        });
        epoch_millis.saturating_add(instant.elapsed().as_millis().min(u64::MAX as u128) as u64)
    }

    /// Allocate a process-unique, increasing run identity. Not an elapsed-time clock.
    ///
    /// Panics on exhaustion rather than wrapping or reusing an identity.
    pub fn next_run_start_millis() -> u64 {
        allocate_run_start(&LAST_RUN_START, Self::now_millis())
    }

    /// Read the latest observed/allocated run-start token without advancing it.
    #[must_use]
    pub fn current_run_start_millis() -> u64 {
        LAST_RUN_START.load(Ordering::Acquire)
    }

    /// Retained identities must precede all subsequently allocated run tokens.
    pub(crate) fn observe_run_start_millis(retained: u64) {
        if retained < u64::MAX {
            LAST_RUN_START.fetch_max(retained, Ordering::AcqRel);
        }
    }

    /// Construct a root context for a new saga run with a fresh run identity and trace ID.
    #[must_use]
    pub fn new_root(
        saga_id: SagaId,
        saga_type: impl Into<Box<str>>,
        first_step: impl Into<Box<str>>,
    ) -> Self {
        let started_at = Self::next_run_start_millis();
        let now = Self::now_millis();
        let trace_id = Self::next_trace_id();
        Self {
            saga_id,
            saga_type: saga_type.into(),
            step_name: first_step.into(),
            correlation_id: saga_id.get(),
            causation_id: trace_id,
            trace_id,
            step_index: 0,
            attempt: 0,
            initiator_peer_id: [0; 32],
            saga_started_at_millis: started_at,
            event_timestamp_millis: now,
        }
    }

    /// Construct an explicit saga context with caller-specified fields (for deterministic replay/recovery).
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn from_parts(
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
        Self::observe_run_start_millis(saga_started_at_millis);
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

    #[must_use]
    pub fn saga_id(&self) -> SagaId {
        self.saga_id
    }

    #[must_use]
    pub fn saga_type(&self) -> &str {
        &self.saga_type
    }

    #[must_use]
    pub fn step_name(&self) -> &str {
        &self.step_name
    }

    #[must_use]
    pub fn correlation_id(&self) -> u64 {
        self.correlation_id
    }

    #[must_use]
    pub fn causation_id(&self) -> u64 {
        self.causation_id
    }

    #[must_use]
    pub fn trace_id(&self) -> u64 {
        self.trace_id
    }

    #[must_use]
    pub fn step_index(&self) -> usize {
        self.step_index
    }

    #[must_use]
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    #[must_use]
    pub fn initiator_peer_id(&self) -> PeerId {
        self.initiator_peer_id
    }

    #[must_use]
    pub fn saga_started_at_millis(&self) -> u64 {
        self.saga_started_at_millis
    }

    #[must_use]
    pub fn event_timestamp_millis(&self) -> u64 {
        self.event_timestamp_millis
    }

    #[must_use]
    pub fn with_step_name(mut self, step_name: impl Into<Box<str>>) -> Self {
        self.step_name = step_name.into();
        self
    }

    #[must_use]
    pub fn with_correlation_id(mut self, correlation_id: u64) -> Self {
        self.correlation_id = correlation_id;
        self
    }

    #[must_use]
    pub fn with_causation_id(mut self, causation_id: u64) -> Self {
        self.causation_id = causation_id;
        self
    }

    #[must_use]
    pub fn with_trace_id(mut self, trace_id: u64) -> Self {
        self.trace_id = trace_id;
        self
    }

    #[must_use]
    pub fn with_step_index(mut self, step_index: usize) -> Self {
        self.step_index = step_index;
        self
    }

    #[must_use]
    pub fn with_attempt(mut self, attempt: u32) -> Self {
        self.attempt = attempt;
        self
    }

    #[must_use]
    pub fn with_initiator_peer_id(mut self, initiator_peer_id: PeerId) -> Self {
        self.initiator_peer_id = initiator_peer_id;
        self
    }

    #[must_use]
    pub fn with_event_timestamp_millis(mut self, event_timestamp_millis: u64) -> Self {
        self.event_timestamp_millis = event_timestamp_millis;
        self
    }

    /// Create a context for the next step in sequence
    #[must_use]
    pub fn next_step(&self, step_name: Box<str>) -> Self {
        Self {
            step_name,
            causation_id: self.trace_id,
            trace_id: Self::next_trace_id(),
            step_index: self.step_index.saturating_add(1),
            attempt: 0,
            event_timestamp_millis: Self::now_millis(),
            ..self.clone()
        }
    }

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
        let counter = AtomicU64::new(u64::MAX - 1);
        assert_eq!(allocate_run_start(&counter, 0), u64::MAX);
        allocate_run_start(&counter, 0);
    }

    #[test]
    fn new_root_allocates_monotonic_run_tokens_and_next_step_saturates_index() {
        let first = SagaContext::new_root(SagaId::new(42), "order_flow", "reserve");
        let second = SagaContext::new_root(SagaId::new(42), "order_flow", "reserve");
        assert!(second.saga_started_at_millis > first.saga_started_at_millis);
        assert!(second.trace_id > first.trace_id);
        assert_eq!(first.correlation_id, 42);
        assert_eq!(first.causation_id, first.trace_id);
        assert_eq!(first.step_index, 0);
        assert_eq!(first.attempt, 0);

        let mut maxed = first;
        maxed.step_index = usize::MAX;
        let next = maxed.next_step("capture".into());
        assert_eq!(next.step_index, usize::MAX);
        assert_eq!(next.causation_id, maxed.trace_id);
        assert_eq!(next.step_name.as_ref(), "capture");
        assert_eq!(next.attempt, 0);
    }
}
