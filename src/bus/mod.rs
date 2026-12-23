mod admission;
mod ingress;
mod resolver_actor;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock};
use std::thread;
use std::time::Duration;

use icanact_core::CorrelationRegistry;
use icanact_core::local::{FirehosePubSub, FirehoseSubscription, PublishStats};
use icanact_core::local_sync;

use self::admission::{AdmissionIndex, AdmissionLimits, Refusal, ResolverGate, RunPhase};
use self::ingress::{IngressOrder, ResolverIngress};
use self::resolver_actor::{
    ActivationAck, ActivationSignal, TerminalResolverActor, TerminalResolverRuntime,
    TerminalResolverTell, shutdown_resolver_handle,
};
use crate::events::{SagaReplyToHandle, SagaReplyToResult};
use crate::workflow_contract::required_path_steps_from_success_criteria;
use crate::{
    SagaChoreographyEvent, SagaContext, SagaId, SagaReplyTo, SagaTerminalOutcome,
    SagaWorkflowContract, SagaWorkflowStepContract, TERMINAL_RESOLVER_STEP, TerminalPolicy,
    TerminalResolver, TerminalResolverJournal, required_steps_from_success_criteria,
    validate_workflow_contract,
};

#[derive(Clone, Debug)]
struct WorkflowContractState {
    first_step: Box<str>,
    declared_steps: HashSet<Box<str>>,
    required_path_steps: HashSet<Box<str>>,
    required_path_description: Box<str>,
    steps: &'static [SagaWorkflowStepContract],
    criteria: crate::SuccessCriteria,
}

/// An id-scoped waiter: bound to the first run admitted after it registered;
/// until then only a run that began after registration may resolve it.
#[derive(Clone, Debug)]
struct LegacyWaiter {
    registered_at_millis: u64,
    bound_run: Option<RunKey>,
}

impl LegacyWaiter {
    fn accepts(&self, context: &SagaContext) -> bool {
        match &self.bound_run {
            Some(bound) => *bound == RunKey::of(context),
            None => context.saga_started_at_millis >= self.registered_at_millis,
        }
    }
}

/// Identity of one saga run. Waiters and outcomes are scoped by it so an
/// earlier run's terminal can never satisfy a later run that reuses the id.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RunKey {
    saga_type: Box<str>,
    saga_id: SagaId,
    started_at_millis: u64,
}

impl RunKey {
    fn of(context: &SagaContext) -> Self {
        Self {
            saga_type: context.saga_type.clone(),
            saga_id: context.saga_id,
            started_at_millis: context.saga_started_at_millis,
        }
    }
}

/// Completion coordination for bus-owned resources. Counts live
/// [`ReleaseGuard`]s; it owns nothing else, so holding it (via a
/// [`SagaBusReleaseWaiter`]) can neither keep the journal alive nor form a cycle.
#[derive(Default)]
struct ReleaseLatch {
    outstanding: Mutex<usize>,
    released: Condvar,
}

impl ReleaseLatch {
    fn guard(self: &Arc<Self>) -> ReleaseGuard {
        *self
            .outstanding
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) += 1;
        ReleaseGuard(Arc::clone(self))
    }
}

/// Dropped together with the resource it is stored beside; the last drop wakes
/// release waiters. Drop-based, so it fires when actor *state* is destroyed,
/// not merely when a shutdown request returns.
struct ReleaseGuard(Arc<ReleaseLatch>);

impl Drop for ReleaseGuard {
    fn drop(&mut self) {
        let mut outstanding = self
            .0
            .outstanding
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *outstanding = outstanding.saturating_sub(1);
        if *outstanding == 0 {
            self.0.released.notify_all();
        }
    }
}

/// Observes actual release of a bus's actors and resources.
///
/// Obtained from [`SagaChoreographyBus::release_waiter`]. It holds only
/// completion coordination: it is not a lifecycle owner and never keeps the
/// bus, a resolver, an actor handle or a journal alive. It neither initiates
/// nor cancels shutdown and resolves no sagas.
#[derive(Clone)]
pub struct SagaBusReleaseWaiter {
    latch: Arc<ReleaseLatch>,
}

impl SagaBusReleaseWaiter {
    /// Waits up to `timeout` for the last public bus owner to be dropped *and*
    /// every bus-owned actor state (including resolver gates and the journal
    /// references they hold) to be destroyed. Returns `false` on timeout, so
    /// also while any public clone or bus-owned actor/resource remains.
    ///
    /// Blocks the calling thread: never call it from a runtime actor callback
    /// (the actors it waits for may need that worker). Journal handles cloned
    /// by the application remain the application's responsibility.
    pub fn wait_timeout(&self, timeout: Duration) -> bool {
        let guard = self
            .latch
            .outstanding
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (guard, _) = self
            .latch
            .released
            .wait_timeout_while(guard, timeout, |outstanding| *outstanding != 0)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard == 0
    }
}

#[derive(Default)]
struct TerminalRecord {
    outcome: Option<SagaTerminalOutcome>,
    reply: Option<SagaReplyTo>,
    quarantined: bool,
}

#[derive(Default)]
struct BusState {
    /// Unified per-run terminal cache and tombstones. Quarantined entries are
    /// never placed in `terminal_order` and are never evicted.
    terminals: HashMap<RunKey, TerminalRecord>,
    terminal_order: VecDeque<RunKey>,
    /// Newest admitted/stored run per saga id, for the saga-id compatibility API.
    latest_run_by_id: HashMap<SagaId, RunKey>,
    terminal_policies_by_saga_type: HashMap<Box<str>, Box<str>>,
    workflow_contracts_by_saga_type: HashMap<Box<str>, WorkflowContractState>,
    step_subscriptions: HashMap<FirehoseSubscription, (Box<str>, Box<str>)>,
    runtimes: HashMap<Box<str>, TerminalResolverRuntime>,
    detached: HashSet<Box<str>>,
    pending_replies: CorrelationRegistry<SagaId, SagaReplyToResult>,
    pending_run_replies: CorrelationRegistry<RunKey, SagaReplyToResult>,
    legacy_waiter_floors: HashMap<SagaId, LegacyWaiter>,
}

impl BusState {
    /// Records the newest run per id; an older run never displaces a newer one.
    fn note_latest(&mut self, run: &RunKey) {
        match self.latest_run_by_id.get(&run.saga_id) {
            Some(current)
                if current.started_at_millis > run.started_at_millis
                    || (current.started_at_millis == run.started_at_millis && current != run) => {}
            _ => {
                self.latest_run_by_id.insert(run.saga_id, run.clone());
            }
        }
    }

    fn insert_terminal_outcome(
        &mut self,
        run: RunKey,
        outcome: SagaTerminalOutcome,
        retention_limit: usize,
    ) -> Option<SagaTerminalOutcome> {
        let quarantine = matches!(outcome, SagaTerminalOutcome::Quarantined { .. });
        if let Some(record) = self.terminals.get(&run)
            && (record.quarantined || !quarantine)
        {
            return record.outcome.clone();
        }
        self.note_latest(&run);
        if let Some(record) = self.terminals.get_mut(&run) {
            record.quarantined = true;
            record.outcome = Some(outcome.clone());
            self.terminal_order.retain(|candidate| candidate != &run);
        } else {
            self.terminals.insert(
                run.clone(),
                TerminalRecord {
                    outcome: Some(outcome.clone()),
                    reply: None,
                    quarantined: quarantine,
                },
            );
            if !quarantine {
                self.terminal_order.push_back(run.clone());
            }
        }
        while self.terminal_order.len() > retention_limit {
            let Some(candidate) = self.terminal_order.pop_front() else {
                break;
            };
            if candidate != run
                && !self
                    .terminals
                    .get(&candidate)
                    .is_some_and(|record| record.quarantined)
            {
                self.terminals.remove(&candidate);
                if self.latest_run_by_id.get(&candidate.saga_id) == Some(&candidate) {
                    self.latest_run_by_id.remove(&candidate.saga_id);
                }
                break;
            }
        }
        Some(outcome)
    }

    fn take_reply(&mut self, run: &RunKey) -> Option<SagaReplyTo> {
        let record = self.terminals.get_mut(run)?;
        let reply = record.reply.take();
        if reply.is_some() {
            record.outcome = None;
        }
        reply
    }

    fn take_outcome(&mut self, run: &RunKey) -> Option<SagaTerminalOutcome> {
        let record = self.terminals.get_mut(run)?;
        let reply = record.reply.take().map(|reply| reply.outcome);
        let direct = record.outcome.take();
        reply.or(direct)
    }
}

#[derive(Clone)]
pub struct SagaChoreographyBus {
    inner: Arc<BusInner>,
}

struct Publication {
    event: SagaChoreographyEvent,
    delivered_steps: Mutex<DeliveryReceipt>,
}

#[derive(Default)]
struct DeliveryReceipt {
    steps: HashSet<Box<str>>,
    attempted: u32,
    delivered: u32,
    overflowed: bool,
    resolver_selected: bool,
}
impl DeliveryReceipt {
    fn record(&mut self, step: &str, delivered: bool) {
        match self.attempted.checked_add(1) {
            Some(count) => self.attempted = count,
            None => self.overflowed = true,
        }
        if delivered {
            match self.delivered.checked_add(1) {
                Some(count) => self.delivered = count,
                None => self.overflowed = true,
            }
            self.steps.insert(step.into());
        }
    }
}

#[derive(Default)]
struct WatchdogControl {
    stopped: bool,
    generation: u64,
}

struct BusInner {
    bus: FirehosePubSub<Publication>,
    state: Arc<RwLock<BusState>>,
    release: Arc<ReleaseLatch>,
    watchdog: Arc<(Mutex<WatchdogControl>, Condvar)>,
    watchdog_started: AtomicBool,
    // Last: signal only after transport callbacks have been destroyed.
    _release: ReleaseGuard,
}

impl Drop for BusInner {
    fn drop(&mut self) {
        let (stop, wake) = &*self.watchdog;
        stop.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .stopped = true;
        wake.notify_all();
        let (runtimes, replies, run_replies) = {
            let mut state = self
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (
                std::mem::take(&mut state.runtimes),
                state.pending_replies.drain(),
                state.pending_run_replies.drain(),
            )
        };
        for (_, runtime) in runtimes {
            self.bus.unsubscribe(runtime.subscription);
            shutdown_resolver_handle(&runtime.handle);
        }
        for (_, reply) in replies {
            let _ = reply.reply(Err("saga bus dropped".into()));
        }
        for (_, reply) in run_replies {
            let _ = reply.reply(Err("saga bus dropped".into()));
        }
    }
}

const DEFAULT_TERMINAL_RETENTION_LIMIT: usize = 1024;
const DEFAULT_TERMINAL_WATCHDOG_TICK_MS: u64 = 100;
const RESOLVER_MAILBOX_CAPACITY: usize = 1 << 14;
const RESOLVER_START_BACKLOG_LIMIT: usize = 1024;
const DURABLE_RESOLVER_START_BACKLOG_LIMIT: usize = 256;
const MAX_RUN_INGRESS_INFLIGHT: usize = 256;
const DEFAULT_WAITER_CAPACITY: usize = 1 << 18;
const DEFAULT_WAITER_TTL: Duration = Duration::from_secs(300);

fn same_policy(a: &TerminalPolicy, b: &TerminalPolicy) -> bool {
    use crate::{FailureAuthority as F, SuccessCriteria as S};
    let authority = match (&a.failure_authority, &b.failure_authority) {
        (F::AnyParticipant, F::AnyParticipant) => true,
        (F::OnlySteps(a), F::OnlySteps(b)) | (F::DenySteps(a), F::DenySteps(b)) => a == b,
        _ => false,
    };
    let criteria = match (&a.success_criteria, &b.success_criteria) {
        (S::AllOf(a), S::AllOf(b)) | (S::AnyOf(a), S::AnyOf(b)) => a == b,
        (
            S::Quorum {
                group_steps: a,
                required_count: ac,
            },
            S::Quorum {
                group_steps: b,
                required_count: bc,
            },
        ) => a == b && ac == bc,
        _ => false,
    };
    a.saga_type == b.saga_type
        && a.policy_id == b.policy_id
        && authority
        && criteria
        && a.overall_timeout == b.overall_timeout
        && a.stalled_timeout == b.stalled_timeout
        && a.workflow_steps == b.workflow_steps
}

fn required_path_description(
    steps: &[SagaWorkflowStepContract],
    required_path_steps: &HashSet<Box<str>>,
) -> String {
    let mut labels = Vec::new();
    for step in steps {
        if required_path_steps.contains(step.step_name) {
            labels.push(format!("{}({})", step.step_name, step.participant_id));
        }
    }
    labels.sort_unstable();
    labels.join(",")
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SagaBusPublishError {
    #[error("terminal waiter registry full")]
    WaiterRegistryFull,
    #[error("terminal reply waiter already registered")]
    DuplicateWaiter,
    #[error(
        "saga start admission rejected: saga_type={saga_type} saga_id={saga_id} reason={reason}"
    )]
    AdmissionRejected {
        saga_id: SagaId,
        saga_type: Box<str>,
        reason: Box<str>,
    },
    #[error(
        "partial delivery: saga_type={saga_type} saga_id={saga_id} step={step_name} attempted={attempted} delivered={delivered}"
    )]
    PartialDelivery {
        saga_id: SagaId,
        saga_type: Box<str>,
        step_name: Box<str>,
        attempted: u32,
        delivered: u32,
    },
    #[error(
        "required_path_delivery_shortfall: saga_type={saga_type} saga_id={saga_id} step={step_name} event_type={event_type} attempted={attempted} delivered={delivered} required_min_delivered={required_min_delivered} required_path={required_path}"
    )]
    RequiredPathDeliveryShortfall {
        saga_id: SagaId,
        saga_type: Box<str>,
        step_name: Box<str>,
        event_type: &'static str,
        attempted: u32,
        delivered: u32,
        required_min_delivered: u32,
        required_path: Box<str>,
    },
}

/// Typed error returned by [`SagaChoreographyBus`] setup, registration,
/// subscription, and terminal resolver lifecycle operations.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SagaBusSetupError {
    #[error("{0}")]
    InvalidContract(#[from] crate::workflow_contract::SagaContractError),
    #[error("invalid terminal policy: {0}")]
    InvalidPolicy(#[from] crate::resolver::TerminalPolicyError),
    #[error("{0}")]
    InvalidTopic(Box<str>),
    #[error("{0}")]
    InvalidSubscription(Box<str>),
    #[error(
        "bound workflow step is not declared by contract: saga_type={saga_type} step={step_name}"
    )]
    UndeclaredWorkflowStep {
        saga_type: Box<str>,
        step_name: Box<str>,
    },
    #[error(
        "bound step set contains steps not declared by workflow contract: saga_type={saga_type} unknown_steps={unknown_steps}"
    )]
    UnknownBoundSteps {
        saga_type: Box<str>,
        unknown_steps: Box<str>,
    },
    #[error(
        "workflow contract required terminal step not declared: saga_type={saga_type} step={step}"
    )]
    MissingRequiredStep { saga_type: Box<str>, step: Box<str> },
    #[error("{detail}")]
    ConflictingPolicy {
        saga_type: Box<str>,
        detail: Box<str>,
    },
    #[error("{0}")]
    JournalError(Box<str>),
    #[error("{0}")]
    OversizedHistory(Box<str>),
    #[error("terminal resolver not attached: {saga_type}")]
    ResolverNotAttached { saga_type: Box<str> },
    #[error("terminal resolver recovery {action} saga_type={saga_type}")]
    ActivationFailed {
        saga_type: Box<str>,
        action: &'static str,
    },
    #[error("terminal watchdog spawn failed: {0}")]
    WatchdogUnavailable(Box<str>),
}

impl SagaBusSetupError {
    pub fn contains(&self, pat: &str) -> bool {
        self.to_string().contains(pat)
    }
}

impl SagaChoreographyBus {
    pub fn new() -> Self {
        Self::with_waiter_ttl(DEFAULT_WAITER_TTL)
    }

    /// Creates a bus with a nonzero terminal-waiter TTL (default: 300 seconds).
    /// Expired handles are lazily swept and canceled, not replied to as failures.
    pub fn with_waiter_ttl(ttl: Duration) -> Self {
        assert!(!ttl.is_zero(), "waiter TTL must be nonzero");
        let release = Arc::new(ReleaseLatch::default());
        Self {
            inner: Arc::new(BusInner {
                bus: FirehosePubSub::new(),
                state: Arc::new(RwLock::new(BusState {
                    pending_replies: CorrelationRegistry::with_ttl(DEFAULT_WAITER_CAPACITY, ttl),
                    pending_run_replies: CorrelationRegistry::with_ttl(
                        DEFAULT_WAITER_CAPACITY,
                        ttl,
                    ),
                    ..BusState::default()
                })),
                watchdog: Arc::new((Mutex::new(WatchdogControl::default()), Condvar::new())),
                watchdog_started: AtomicBool::new(false),
                _release: release.guard(),
                release,
            }),
        }
    }

    fn read_state(&self) -> std::sync::RwLockReadGuard<'_, BusState> {
        self.inner
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    fn write_state(&self) -> std::sync::RwLockWriteGuard<'_, BusState> {
        self.inner
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn notify_watchdog(&self) {
        let (control, wake) = &*self.inner.watchdog;
        let mut control = control
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        control.generation = control.generation.wrapping_add(1);
        wake.notify_all();
    }
    fn start_watchdog(&self) -> Result<(), SagaBusSetupError> {
        self.notify_watchdog();
        if self.inner.watchdog_started.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let weak = Arc::downgrade(&self.inner);
        let control = Arc::clone(&self.inner.watchdog);
        if let Err(error) = thread::Builder::new()
            .name("saga-terminal-watchdog".into())
            .spawn(move || {
                let (signal, wake) = &*control;
                loop {
                    let generation = {
                        let signal = signal
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if signal.stopped {
                            break;
                        }
                        signal.generation
                    };
                    let Some(inner) = weak.upgrade() else {
                        break;
                    };
                    let bus = SagaChoreographyBus { inner };
                    bus.sweep_waiters();
                    let (refs, has_waiters) = {
                        let state = bus.read_state();
                        let refs: Vec<_> = state
                            .runtimes
                            .values()
                            .filter(|r| r.gate.has_watchdog_work.load(Ordering::Acquire))
                            .map(|r| r.resolver_ref.clone())
                            .collect();
                        (
                            refs,
                            !state.pending_replies.is_empty()
                                || !state.pending_run_replies.is_empty(),
                        )
                    };
                    let has_work = has_waiters || !refs.is_empty();
                    for resolver in refs {
                        let _ = resolver.tell(TerminalResolverTell::PollTimeouts);
                    }
                    // No strong bus owner, resolver or journal survives a wait.
                    drop(bus);
                    let guard = signal
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if guard.stopped {
                        break;
                    }
                    if guard.generation != generation {
                        continue;
                    }
                    if has_work {
                        drop(
                            wake.wait_timeout_while(
                                guard,
                                terminal_watchdog_tick_interval(),
                                |signal| !signal.stopped && signal.generation == generation,
                            )
                            .unwrap_or_else(std::sync::PoisonError::into_inner),
                        );
                    } else {
                        drop(
                            wake.wait_while(guard, |signal| {
                                !signal.stopped && signal.generation == generation
                            })
                            .unwrap_or_else(std::sync::PoisonError::into_inner),
                        );
                    }
                }
            })
        {
            self.inner.watchdog_started.store(false, Ordering::Release);
            return Err(SagaBusSetupError::WatchdogUnavailable(
                error.to_string().into_boxed_str(),
            ));
        }
        Ok(())
    }

    /// Returns a waiter that observes actual release of this bus's actors and
    /// resources after its last public owner is dropped. See
    /// [`SagaBusReleaseWaiter::wait_timeout`]. The global bus never releases.
    pub fn release_waiter(&self) -> SagaBusReleaseWaiter {
        SagaBusReleaseWaiter {
            latch: Arc::clone(&self.inner.release),
        }
    }

    pub fn subscribe_fn<F>(&self, topic: &str, f: F) -> FirehoseSubscription
    where
        F: Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static,
    {
        self.inner
            .bus
            .subscribe_checked_fn(topic, move |publication| f(&publication.event))
            .unwrap_or_else(|err| panic!("invalid saga topic '{topic}': {err}"))
    }

    pub fn subscribe_checked_fn<F>(
        &self,
        saga_type: &str,
        f: F,
    ) -> Result<FirehoseSubscription, SagaBusSetupError>
    where
        F: Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static,
    {
        crate::workflow_contract::validate_saga_topic(saga_type)
            .map_err(|reason| SagaBusSetupError::InvalidTopic(reason.into()))?;
        self.inner
            .bus
            .subscribe_checked_fn(saga_type, move |publication| f(&publication.event))
            .map_err(|err| SagaBusSetupError::InvalidSubscription(err.to_string().into_boxed_str()))
    }

    pub fn unsubscribe(&self, sub: FirehoseSubscription) -> bool {
        let detached_runtime = {
            let mut state = self.write_state();
            state.step_subscriptions.remove(&sub);
            let runtime_key = state.runtimes.iter().find_map(|(saga_type, runtime)| {
                (runtime.subscription == sub).then(|| saga_type.clone())
            });
            if let Some(saga_type) = runtime_key {
                let runtime = state.runtimes.remove(saga_type.as_ref());
                state
                    .terminal_policies_by_saga_type
                    .remove(saga_type.as_ref());
                state.detached.insert(saga_type);
                runtime
            } else {
                None
            }
        };
        let unsubscribed = self.inner.bus.unsubscribe(sub);
        if let Some(runtime) = detached_runtime {
            shutdown_resolver_handle(&runtime.handle);
        }
        unsubscribed
    }

    fn publish_event(&self, event: SagaChoreographyEvent) -> PublishStats {
        let saga_type = event.context().saga_type.clone();
        self.publish_to_saga_type(saga_type.as_ref(), event)
    }

    pub fn publish(&self, event: SagaChoreographyEvent) -> PublishStats {
        self.publish_with_admission(event).0
    }

    /// Publishes `event`; the second value is the rejection reason when a
    /// `SagaStarted` was refused and replaced by a diagnostic `SagaFailed`.
    fn publish_with_admission(
        &self,
        event: SagaChoreographyEvent,
    ) -> (PublishStats, Option<SagaBusPublishError>) {
        if let SagaChoreographyEvent::SagaStarted { context, .. } = &event {
            let (gate, detached, violation) = self.start_configuration(context);
            let admission = match &gate {
                Some(gate) => {
                    if violation.is_some() {
                        gate.check_start_admissible(context)
                    } else {
                        gate.admit_start(&event, context)
                    }
                }
                None if detached => Err(Refusal {
                    reason: format!(
                        "terminal resolver is detached; saga_type={}",
                        context.saga_type
                    )
                    .into(),
                    reject_run_waiter: true,
                    reject_id_waiter: true,
                }),
                None => Ok(()),
            };
            if let Err(refusal) = admission {
                if refusal.reject_run_waiter {
                    self.reject_terminal_reply_for_run(context, refusal.reason.to_string());
                }
                if refusal.reject_id_waiter {
                    self.resolve_id_waiter(context, Err(refusal.reason.to_string()));
                }
                return (
                    PublishStats::default(),
                    Some(SagaBusPublishError::AdmissionRejected {
                        saga_id: context.saga_id,
                        saga_type: context.saga_type.clone(),
                        reason: refusal.reason,
                    }),
                );
            }
            self.notify_watchdog();
            self.bind_id_waiter(context);
            self.write_state().note_latest(&RunKey::of(context));
            if let Some(reason) = violation {
                let terminal = SagaChoreographyEvent::SagaFailed {
                    context: context.next_step(TERMINAL_RESOLVER_STEP.into()),
                    reason: reason.clone().into(),
                    failure: None,
                };
                self.store_terminal_outcome(context, terminal.terminal_outcome().unwrap());
                self.resolve_run_waiters(context, Err(reason.clone()));
                // Deliver diagnostic failure to subscribers without feeding an
                // unadmitted start into the resolver or journal.
                let stats = self.publish_without_resolver_ingress(terminal);
                return (
                    stats,
                    Some(SagaBusPublishError::AdmissionRejected {
                        saga_id: context.saga_id,
                        saga_type: context.saga_type.clone(),
                        reason: reason.into(),
                    }),
                );
            }
        }
        let topic = event.context().saga_type.clone();
        self.fanout(topic.as_ref(), event)
    }

    pub fn publish_strict(
        &self,
        event: SagaChoreographyEvent,
    ) -> Result<PublishStats, SagaBusPublishError> {
        let (stats, error) = self.publish_with_admission(event);
        match error {
            Some(error) => Err(error),
            None => Ok(stats),
        }
    }

    fn gate(&self, saga_type: &str) -> Option<Arc<ResolverGate>> {
        self.read_state()
            .runtimes
            .get(saga_type)
            .map(|r| Arc::clone(&r.gate))
    }

    fn publish_without_resolver_ingress(&self, event: SagaChoreographyEvent) -> PublishStats {
        self.notify_watchdog();
        let context = event.context().clone();
        if let Some(outcome) = event.terminal_outcome() {
            if !matches!(outcome, SagaTerminalOutcome::Quarantined { .. })
                && self
                    .gate(context.saga_type.as_ref())
                    .is_some_and(|gate| gate.phase(&context) == Some(RunPhase::Quarantined))
            {
                return PublishStats::default();
            }
            self.store_terminal_outcome(&context, outcome);
        }
        let publication = Publication {
            event,
            delivered_steps: Mutex::default(),
        };
        match self
            .inner
            .bus
            .publish_checked(context.saga_type.as_ref(), &publication)
        {
            Ok(stats) => stats,
            Err(error) => {
                tracing::error!(
                    target: "core::saga",
                    event = "terminal_resolver_topic_publish_failed",
                    saga_type = context.saga_type.as_ref(),
                    error = %error
                );
                PublishStats::default()
            }
        }
    }

    fn fanout(
        &self,
        topic: &str,
        event: SagaChoreographyEvent,
    ) -> (PublishStats, Option<SagaBusPublishError>) {
        self.fanout_with_resolver(topic, event, true)
    }

    fn fanout_with_resolver(
        &self,
        topic: &str,
        event: SagaChoreographyEvent,
        include_resolver: bool,
    ) -> (PublishStats, Option<SagaBusPublishError>) {
        self.notify_watchdog();
        let context = event.context().clone();
        let (contract, resolver) = {
            let state = self.read_state();
            (
                state
                    .workflow_contracts_by_saga_type
                    .get(context.saga_type.as_ref())
                    .cloned(),
                if include_resolver {
                    state
                        .runtimes
                        .get(context.saga_type.as_ref())
                        .map(|r| (r.resolver_ref.clone(), Arc::clone(&r.gate)))
                } else {
                    None
                },
            )
        };
        if let Some(outcome) = event.terminal_outcome() {
            if !matches!(outcome, SagaTerminalOutcome::Quarantined { .. })
                && self
                    .gate(context.saga_type.as_ref())
                    .is_some_and(|gate| gate.phase(&context) == Some(RunPhase::Quarantined))
            {
                return (PublishStats::default(), None);
            }
            self.store_terminal_outcome(&context, outcome);
        }
        let ticket = match resolver.as_ref() {
            Some((resolver, gate)) => {
                match gate.open_ingress(Arc::downgrade(&self.inner), resolver, &context) {
                    Ok(ticket) => Some(ticket),
                    Err(()) => {
                        let reason = "terminal resolver ingress inflight limit reached; reconciliation required";
                        let quarantine = self.fence_delivery(&context, reason.into());
                        let diagnostic = Publication {
                            event: quarantine,
                            delivered_steps: Mutex::default(),
                        };
                        let _ = self
                            .inner
                            .bus
                            .publish_checked(context.saga_type.as_ref(), &diagnostic);
                        return (
                            PublishStats::default(),
                            Some(SagaBusPublishError::AdmissionRejected {
                                saga_id: context.saga_id,
                                saga_type: context.saga_type,
                                reason: reason.into(),
                            }),
                        );
                    }
                }
            }
            None => None,
        };
        let publication = Publication {
            event,
            delivered_steps: Mutex::default(),
        };
        let mut stats = match self.inner.bus.publish_checked(topic, &publication) {
            Ok(stats) => stats,
            Err(error) => {
                drop(ticket);
                return (
                    PublishStats::default(),
                    Some(SagaBusPublishError::AdmissionRejected {
                        saga_id: context.saga_id,
                        saga_type: context.saga_type,
                        reason: format!("invalid saga topic `{topic}`: {error}").into(),
                    }),
                );
            }
        };
        let receipt = publication
            .delivered_steps
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut error = None;
        if let Some(contract) = contract {
            let shortfall = match &publication.event {
                SagaChoreographyEvent::SagaStarted { .. }
                | SagaChoreographyEvent::StepCompleted { .. } => {
                    receipt.overflowed
                        || !crate::workflow_contract::workflow_satisfiable(
                            contract.steps,
                            &contract.criteria,
                            &receipt.steps,
                        )
                }
                SagaChoreographyEvent::CompensationRequested {
                    steps_to_compensate,
                    ..
                } => {
                    receipt.overflowed
                        || steps_to_compensate
                            .first()
                            .is_some_and(|owner_step| !receipt.steps.contains(owner_step.as_ref()))
                }
                SagaChoreographyEvent::StepStarted { .. }
                | SagaChoreographyEvent::StepAccepted { .. }
                | SagaChoreographyEvent::StepFailed { .. }
                | SagaChoreographyEvent::CompensationStarted { .. }
                | SagaChoreographyEvent::CompensationAccepted { .. }
                | SagaChoreographyEvent::CompensationCompleted { .. }
                | SagaChoreographyEvent::CompensationFailed { .. } => {
                    receipt.overflowed
                        || (resolver.is_none()
                            && !crate::workflow_contract::workflow_satisfiable(
                                contract.steps,
                                &contract.criteria,
                                &receipt.steps,
                            ))
                }
                SagaChoreographyEvent::SagaCompleted { .. }
                | SagaChoreographyEvent::SagaFailed { .. }
                | SagaChoreographyEvent::SagaQuarantined { .. } => false,
            };
            if shortfall {
                let required_min_delivered = u32::try_from(contract.required_path_steps.len())
                    .ok()
                    .and_then(|n| n.checked_add(1));
                let required_min_delivered = required_min_delivered.unwrap_or(u32::MAX);
                let reason = format!(
                    "required_path_delivery_shortfall: saga_type={} event_type={} step={} delivered={} attempted={} required_min_delivered={} required_path={}",
                    context.saga_type,
                    publication.event.event_type(),
                    context.step_name,
                    stats.delivered,
                    stats.attempted,
                    required_min_delivered,
                    contract.required_path_description
                );
                self.publish_delivery_quarantine(&context, reason);
                error = Some(SagaBusPublishError::RequiredPathDeliveryShortfall {
                    saga_id: context.saga_id,
                    saga_type: context.saga_type.clone(),
                    step_name: context.step_name.clone(),
                    event_type: publication.event.event_type(),
                    attempted: stats.attempted,
                    delivered: stats.delivered,
                    required_min_delivered,
                    required_path: contract.required_path_description,
                });
            }
        }
        if let Some(ticket) = ticket {
            let delivered = if receipt.resolver_selected {
                ticket.deliver(ResolverIngress {
                    event: publication.event,
                    delivered_steps: receipt.steps,
                })
            } else {
                drop(ticket);
                false
            };
            if delivered && let Some(count) = stats.delivered.checked_add(1) {
                stats.delivered = count;
            } else {
                // Settle before attempting diagnostic fanout. A full mailbox
                // cannot block safety fencing or the gate-owned durable retry.
                let quarantine = self.fence_delivery(
                    &context,
                    "terminal resolver ingress unavailable or delivery count overflow".into(),
                );
                let diagnostic = Publication {
                    event: quarantine,
                    delivered_steps: Mutex::default(),
                };
                let _ = self
                    .inner
                    .bus
                    .publish_checked(context.saga_type.as_ref(), &diagnostic);
                if error.is_none() {
                    error = Some(SagaBusPublishError::PartialDelivery {
                        saga_id: context.saga_id,
                        saga_type: context.saga_type,
                        step_name: context.step_name,
                        attempted: stats.attempted,
                        delivered: stats.delivered,
                    });
                }
            }
        }
        if let Some(SagaBusPublishError::RequiredPathDeliveryShortfall { delivered, .. }) =
            &mut error
        {
            *delivered = stats.delivered;
        }
        (stats, error)
    }

    pub fn register_workflow_contract_provider<C: SagaWorkflowContract>(
        &self,
    ) -> Result<(), SagaBusSetupError> {
        let policy = C::terminal_policy();
        validate_workflow_contract(C::saga_type(), C::first_step(), C::steps(), &policy)?;

        let mut declared_steps: HashSet<Box<str>> = HashSet::new();
        for step in C::steps() {
            declared_steps.insert(step.step_name.into());
        }
        let required_path_steps =
            required_path_steps_from_success_criteria(C::steps(), &policy.success_criteria);
        let required_path_description = required_path_description(C::steps(), &required_path_steps);
        let contract_state = WorkflowContractState {
            first_step: C::first_step().into(),
            declared_steps: declared_steps.clone(),
            required_path_steps,
            required_path_description: required_path_description.into(),
            steps: C::steps(),
            criteria: policy.success_criteria.clone(),
        };

        let mut state = self.write_state();
        let mut unknown: Vec<_> = state
            .step_subscriptions
            .values()
            .filter(|(ty, step)| ty.as_ref() == C::saga_type() && !declared_steps.contains(step))
            .map(|(_, step)| step.as_ref())
            .collect();
        unknown.sort_unstable();
        unknown.dedup();
        if !unknown.is_empty() {
            return Err(SagaBusSetupError::UnknownBoundSteps {
                saga_type: C::saga_type().into(),
                unknown_steps: unknown.join(",").into_boxed_str(),
            });
        }
        let required = required_steps_from_success_criteria(&policy.success_criteria);
        for step in required {
            if !declared_steps.contains(step.as_ref()) {
                return Err(SagaBusSetupError::MissingRequiredStep {
                    saga_type: C::saga_type().into(),
                    step,
                });
            }
        }

        state
            .workflow_contracts_by_saga_type
            .insert(C::saga_type().into(), contract_state);

        Ok(())
    }

    /// Subscribes a live workflow-step role. Only successful role receipts
    /// satisfy the workflow DAG; ordinary observers never supply coverage.
    pub fn subscribe_workflow_step_fn<F>(
        &self,
        saga_type: &str,
        step_name: &str,
        f: F,
    ) -> Result<FirehoseSubscription, SagaBusSetupError>
    where
        F: Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static,
    {
        if saga_type.is_empty() || step_name.is_empty() {
            return Err(SagaBusSetupError::InvalidTopic(
                "saga_type and step_name must be non-empty".into(),
            ));
        }
        crate::workflow_contract::validate_saga_topic(saga_type)
            .map_err(|reason| SagaBusSetupError::InvalidTopic(reason.into()))?;
        let mut state = self.write_state();
        if state
            .workflow_contracts_by_saga_type
            .get(saga_type)
            .is_some_and(|c| !c.declared_steps.contains(step_name))
        {
            return Err(SagaBusSetupError::UndeclaredWorkflowStep {
                saga_type: saga_type.into(),
                step_name: step_name.into(),
            });
        }
        let role_name: Box<str> = step_name.into();
        let sub = self
            .inner
            .bus
            .subscribe_checked_fn(saga_type, move |publication| {
                let delivered = f(&publication.event);
                publication
                    .delivered_steps
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .record(role_name.as_ref(), delivered);
                delivered
            })
            .map_err(|e| SagaBusSetupError::InvalidSubscription(e.to_string().into_boxed_str()))?;
        state
            .step_subscriptions
            .insert(sub.clone(), (saga_type.into(), step_name.into()));
        Ok(sub)
    }

    pub(crate) fn publish_to_saga_type(
        &self,
        saga_type: &str,
        event: SagaChoreographyEvent,
    ) -> PublishStats {
        self.fanout(saga_type, event).0
    }

    pub fn subscribe_saga_type_fn<F>(&self, saga_type: &str, f: F) -> FirehoseSubscription
    where
        F: Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static,
    {
        self.subscribe_fn(saga_type, f)
    }

    /// Registers an id-scoped terminal waiter (compatibility API).
    ///
    /// It binds to the run admitted after it registered, or to the unique open
    /// run (one saga type, id and start) already admitted when it registers;
    /// with several open owners it waits for a run that starts afterwards. Stale
    /// terminal history never resolves it. Prefer
    /// [`Self::register_terminal_reply_for_run`].
    pub fn register_terminal_reply(
        &self,
        saga_id: SagaId,
        reply: SagaReplyToHandle,
    ) -> Result<(), SagaBusPublishError> {
        let register_once = |reply: SagaReplyToHandle| {
            let mut state = self.write_state();
            let run = Self::unique_active_run(&state, saga_id);
            let result = state.pending_replies.register(saga_id, reply);
            if result.is_ok() {
                state.legacy_waiter_floors.insert(
                    saga_id,
                    LegacyWaiter {
                        registered_at_millis: SagaContext::now_millis(),
                        bound_run: run,
                    },
                );
            }
            result
        };
        let result = match register_once(reply) {
            Err(icanact_core::RegisterWaiterError::AtCapacity(reply)) => {
                self.sweep_waiters();
                register_once(reply)
            }
            other => other,
        };
        self.registration_result(result, "saga id")
    }
    pub fn register_terminal_reply_for_run(
        &self,
        context: &SagaContext,
        reply: SagaReplyToHandle,
    ) -> Result<(), SagaBusPublishError> {
        let key = RunKey::of(context);
        let result = {
            let state = self.read_state();
            state.pending_run_replies.register(key.clone(), reply)
        };
        let result = match result {
            Err(icanact_core::RegisterWaiterError::AtCapacity(reply)) => {
                self.sweep_waiters();
                let state = self.read_state();
                state.pending_run_replies.register(key, reply)
            }
            other => other,
        };
        self.registration_result(result, "saga run")
    }
    fn registration_result(
        &self,
        result: Result<(), icanact_core::RegisterWaiterError<SagaReplyToResult>>,
        scope: &str,
    ) -> Result<(), SagaBusPublishError> {
        match result {
            Ok(()) => {
                if let Err(error) = self.start_watchdog() {
                    tracing::error!(target: "core::saga", event = "waiter_watchdog_unavailable", %error);
                }
                Ok(())
            }
            Err(error) => {
                let reason: Box<str> = match &error {
                    icanact_core::RegisterWaiterError::DuplicateKey(_) => {
                        format!("terminal reply already registered for {scope}").into()
                    }
                    icanact_core::RegisterWaiterError::AtCapacity(_) => {
                        "terminal waiter registry full".into()
                    }
                };
                let rejected = if matches!(error, icanact_core::RegisterWaiterError::AtCapacity(_))
                {
                    SagaBusPublishError::WaiterRegistryFull
                } else {
                    SagaBusPublishError::DuplicateWaiter
                };
                let _ = error.into_reply().reply(Err(reason.to_string()));
                Err(rejected)
            }
        }
    }
    fn sweep_waiters(&self) {
        let mut state = self.write_state();
        state.pending_replies.sweep_expired();
        state.pending_run_replies.sweep_expired();
        let registry = state.pending_replies.clone();
        state
            .legacy_waiter_floors
            .retain(|id, _| registry.contains_key(id));
    }
    /// Cancels an id-scoped waiter and removes its legacy run binding.
    pub fn cancel_terminal_reply(&self, saga_id: SagaId) -> bool {
        let reply = {
            let mut state = self.write_state();
            state.legacy_waiter_floors.remove(&saga_id);
            state.pending_replies.take(&saga_id)
        };
        reply.is_some()
    }
    /// Cancels only the waiter for this exact saga run.
    pub fn cancel_terminal_reply_for_run(&self, context: &SagaContext) -> bool {
        self.write_state()
            .pending_run_replies
            .take(&RunKey::of(context))
            .is_some()
    }

    #[cfg(test)]
    pub(crate) fn complete_terminal_reply_for_run(
        &self,
        context: &SagaContext,
        reply: SagaReplyTo,
    ) -> bool {
        let Some(reply) = self.store_terminal_reply(RunKey::of(context), reply) else {
            return false;
        };
        self.resolve_run_waiters(context, Ok(reply))
    }

    pub(crate) fn reject_terminal_reply_for_run(
        &self,
        context: &SagaContext,
        reason: impl Into<String>,
    ) -> bool {
        let reply = self
            .write_state()
            .pending_run_replies
            .take(&RunKey::of(context));
        reply.is_some_and(|reply| reply.reply(Err(reason.into())).is_ok())
    }

    /// Binds a not-yet-bound id-scoped waiter to the run just admitted.
    fn bind_id_waiter(&self, context: &SagaContext) {
        self.bind_id_waiter_to(context.saga_id, RunKey::of(context));
    }

    fn bind_id_waiter_to(&self, saga_id: SagaId, run: RunKey) {
        if let Some(waiter) = self.write_state().legacy_waiter_floors.get_mut(&saga_id)
            && waiter.bound_run.is_none()
        {
            waiter.bound_run = Some(run);
        }
    }

    /// The single open run (type, id, start) of `saga_id` across every attached
    /// resolver, or `None` when there is none or ownership is ambiguous.
    /// Reads the gates directly, never asking an actor, so it is safe to call
    /// from inside a sync actor.
    fn unique_active_run(state: &BusState, saga_id: SagaId) -> Option<RunKey> {
        let mut found: Option<RunKey> = None;
        for (saga_type, runtime) in &state.runtimes {
            let gate = &runtime.gate;
            for started_at_millis in gate.active_starts(saga_id) {
                if found.is_some() {
                    return None;
                }
                found = Some(RunKey {
                    saga_type: saga_type.clone(),
                    saga_id,
                    started_at_millis,
                });
            }
        }
        found
    }

    /// Resolves the id-scoped waiter. With `run_started_at`, only the run the
    /// waiter belongs to is allowed to satisfy it.
    fn resolve_id_waiter(&self, context: &SagaContext, result: SagaReplyToResult) -> bool {
        let saga_id = context.saga_id;
        let reply = {
            let mut state = self.write_state();
            if let Some(waiter) = state.legacy_waiter_floors.get(&saga_id)
                && !waiter.accepts(context)
            {
                return false;
            }
            state.legacy_waiter_floors.remove(&saga_id);
            state.pending_replies.take(&saga_id)
        };
        reply.is_some_and(|reply| reply.reply(result).is_ok())
    }
    fn resolve_run_waiters(&self, context: &SagaContext, result: SagaReplyToResult) -> bool {
        let reply = self
            .write_state()
            .pending_run_replies
            .take(&RunKey::of(context));
        let run = reply.is_some_and(|reply| reply.reply(result.clone()).is_ok());
        let id = self.resolve_id_waiter(context, result);
        run || id
    }

    /// Use `detach_terminal_resolver` as the supported removal path.
    pub fn attach_terminal_resolver(
        &self,
        policy: TerminalPolicy,
        responder: &'static str,
    ) -> Result<FirehoseSubscription, SagaBusSetupError> {
        self.attach_terminal_resolver_inner(policy, responder, None, AdmissionLimits::from_env())
    }

    /// Detaches the terminal resolver for `saga_type`: unsubscribes it and stops
    /// its actor (the shared watchdog idles). Returns `false` if none was attached. In-flight
    /// sagas of this type lose terminal resolution; their waiters are not
    /// resolved by detach. A later attach for the same type starts fresh.
    /// New saga starts for this type fail closed until a replacement resolver
    /// is attached and, for durable resolvers, recovery is activated.
    pub fn detach_terminal_resolver(&self, saga_type: &str) -> bool {
        let runtime = {
            let mut state = self.write_state();
            let runtime = state.runtimes.remove(saga_type);
            if runtime.is_some() {
                state.detached.insert(saga_type.into());
                state.terminal_policies_by_saga_type.remove(saga_type);
            }
            runtime
        };
        if let Some(runtime) = runtime {
            self.unsubscribe(runtime.subscription);
            shutdown_resolver_handle(&runtime.handle);
            true
        } else {
            false
        }
    }

    pub fn attach_durable_terminal_resolver<J: TerminalResolverJournal>(
        &self,
        policy: TerminalPolicy,
        responder: &'static str,
        journal: Arc<J>,
    ) -> Result<FirehoseSubscription, SagaBusSetupError> {
        self.attach_terminal_resolver_inner(
            policy,
            responder,
            Some(journal),
            AdmissionLimits::from_env(),
        )
    }

    fn attach_terminal_resolver_inner(
        &self,
        policy: TerminalPolicy,
        responder: &'static str,
        journal: Option<Arc<dyn TerminalResolverJournal>>,
        limits: AdmissionLimits,
    ) -> Result<FirehoseSubscription, SagaBusSetupError> {
        policy.validate()?;
        let saga_type_topic = policy.saga_type.clone();
        {
            let state = self.read_state();
            if let Some(runtime) = state.runtimes.get(saga_type_topic.as_ref()) {
                if runtime.responder == responder
                    && same_policy(&runtime.policy, &policy)
                    && match (&runtime.gate.journal, &journal) {
                        (None, None) => true,
                        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                        _ => false,
                    }
                {
                    return Ok(runtime.subscription.clone());
                }
                return Err(SagaBusSetupError::ConflictingPolicy {
                    saga_type: saga_type_topic.clone(),
                    detail: "conflicting terminal resolver attachment".into(),
                });
            }
            Self::check_journal_unshared(&state, &saga_type_topic, &journal)?;
        }
        let responder: Arc<str> = Arc::from(responder);
        let (resolver, recovery_events, admission, recovery_history) = match &journal {
            Some(journal) => {
                let high_water = journal.max_run_start_millis().map_err(|error| {
                    SagaBusSetupError::JournalError(
                        format!("terminal resolver high-water read failed: {error}")
                            .into_boxed_str(),
                    )
                })?;
                SagaContext::observe_run_start_millis(high_water);
                let row_budget = limits.max_saga_lookup_rows();
                let mut entries = Vec::new();
                let mut ids = std::collections::BTreeSet::new();
                let mut per_id_rows = std::collections::HashMap::<SagaId, usize>::new();
                let mut streamed_seqs = std::collections::HashSet::new();
                let mut stream_id_overflow = false;
                let stream_res = journal.visit_unresolved_runs_for_saga_type(
                    policy.saga_type.as_ref(),
                    &mut |entry| {
                        let id = entry.event.context().saga_id;
                        if !ids.contains(&id) && ids.len() >= limits.max_ids {
                            stream_id_overflow = true;
                            return Err(crate::TerminalResolverJournalError::Storage(
                                "unresolved saga id count exceeds admission capacity".into(),
                            ));
                        }
                        let count = per_id_rows.entry(id).or_insert(0);
                        if *count >= row_budget {
                            return Err(crate::TerminalResolverJournalError::Storage(
                                "per-saga lookup capacity exceeded".into(),
                            ));
                        }
                        *count += 1;
                        ids.insert(id);
                        if streamed_seqs.insert(entry.sequence) {
                            entries.push(entry.clone());
                        }
                        Ok(())
                    },
                );
                if let Err(error) = stream_res {
                    if stream_id_overflow {
                        return Err(SagaBusSetupError::OversizedHistory(
                            "terminal resolver recovery exceeds admission capacity; increase SAGA_ADMISSION_CAPACITY or maintain resolved journal detail without deleting fences".into(),
                        ));
                    }
                    return Err(SagaBusSetupError::JournalError(
                        format!(
                            "terminal resolver recovery stream failed saga_type={}: {error}",
                            policy.saga_type
                        )
                        .into_boxed_str(),
                    ));
                }
                // Load closed siblings only for IDs with unresolved evidence, so
                // old quarantines can fence successors without scanning cleanly
                // resolved IDs at attach.
                for saga_id in ids {
                    for row in journal
                        .read_saga_for_type_bounded(policy.saga_type.as_ref(), saga_id, row_budget)
                        .map_err(|error| {
                            SagaBusSetupError::JournalError(
                                format!(
                                    "terminal resolver recovery lookup failed saga_type={} saga_id={saga_id}: {error}",
                                    policy.saga_type
                                )
                                .into_boxed_str(),
                            )
                        })?
                    {
                        if streamed_seqs.insert(row.sequence) {
                            entries.push(row);
                        }
                    }
                }
                // Stores may stream in run-index order; cross-run quarantine
                // reconstruction requires the original durable sequence order.
                entries.sort_by_key(|entry| entry.sequence);
                let mut events = Vec::with_capacity(entries.len());
                for entry in entries {
                    SagaContext::observe_run_start_millis(
                        entry.event.context().saga_started_at_millis,
                    );
                    if entry.event.context().saga_type.as_ref() != policy.saga_type.as_ref() {
                        return Err(SagaBusSetupError::JournalError(
                            format!(
                                "terminal resolver journal saga_type mismatch: expected={} actual={} sequence={}",
                                policy.saga_type,
                                entry.event.context().saga_type,
                                entry.sequence
                            )
                            .into_boxed_str(),
                        ));
                    }
                    events.push(entry.event);
                }
                // Streaming stores retain unresolved/quarantined IDs and their
                // bounded sibling history. Unrelated closed IDs stay unloaded.
                let admission = AdmissionIndex::from_events(limits, events.iter());
                if admission.exceeds_capacity() {
                    return Err(SagaBusSetupError::OversizedHistory(
                        "terminal resolver recovery exceeds admission capacity; increase SAGA_ADMISSION_CAPACITY or maintain resolved journal detail without deleting fences".into(),
                    ));
                }
                // Admission used the complete history. Closed detail can already
                // be gapped even if an ordinary failure later became quarantine.
                // Never re-derive work or success from it. Keep actual quarantine
                // rows in order: they seed the original fence and must still
                // quarantine an already-active successor during reconstruction.
                let phases = closed_run_phases(&events);
                events.retain(|event| {
                    let context = event.context();
                    match phases.get(&(context.saga_id, context.saga_started_at_millis)) {
                        Some(RunPhase::Completed | RunPhase::Failed) => false,
                        Some(RunPhase::Quarantined) => {
                            matches!(event, SagaChoreographyEvent::SagaQuarantined { .. })
                        }
                        _ => true,
                    }
                });
                let (resolver, recovery_events) =
                    TerminalResolver::restore_from_events(policy.clone(), &events);
                (resolver, recovery_events, admission, events)
            }
            None => (
                TerminalResolver::new(policy.clone()),
                Vec::new(),
                AdmissionIndex::ephemeral(limits),
                Vec::new(),
            ),
        };
        let durable = journal.is_some();
        let has_watchdog_work = admission.has_watchdog_work();
        let gate = Arc::new(ResolverGate {
            saga_type: saga_type_topic.clone(),
            journal,
            _release: self.inner.release.guard(),
            activated: AtomicBool::new(!durable),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(has_watchdog_work),
            admission: Mutex::new(admission),
            ingress: IngressOrder::default(),
        });
        let mut resolver_actor = TerminalResolverActor {
            resolver,
            _release: self.inner.release.guard(),
            recovery_events,
            held_events: Vec::new(),
            held_quarantine_replies: HashMap::new(),
            activated: !durable,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&self.inner),
            responder: Arc::clone(&responder),
            saga_type: saga_type_topic.clone(),
        };
        resolver_actor.recover_successor_fences(&recovery_history);
        // Finish fallible setup before spawning an actor that needs explicit shutdown.
        self.start_watchdog()?;
        // Resolver ingress is phase two, never an ordinary observer callback.
        let subscription = self
            .inner
            .bus
            .subscribe_checked_fn(saga_type_topic.as_ref(), |publication| {
                publication
                    .delivered_steps
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .resolver_selected = true;
                // Phase one only selects ingress; delivery is counted after enqueue.
                false
            })
            .map_err(|error| {
                SagaBusSetupError::InvalidSubscription(error.to_string().into_boxed_str())
            })?;
        let (resolver_ref, resolver_handle) = local_sync::spawn_with_opts(
            resolver_actor,
            local_sync::SpawnOpts {
                mailbox_capacity: RESOLVER_MAILBOX_CAPACITY,
                ..Default::default()
            },
        );
        let resolver_handle = Arc::new(Mutex::new(Some(resolver_handle)));
        let runtime = TerminalResolverRuntime {
            gate,
            subscription: subscription.clone(),
            resolver_ref,
            handle: resolver_handle,
            policy: policy.clone(),
            responder: responder.to_string(),
        };
        let loser = {
            let mut state = self.write_state();
            let unshared =
                Self::check_journal_unshared(&state, &saga_type_topic, &runtime.gate.journal);
            if state.runtimes.contains_key(saga_type_topic.as_ref()) || unshared.is_err() {
                Some((runtime, unshared))
            } else {
                state
                    .terminal_policies_by_saga_type
                    .insert(saga_type_topic.clone(), policy.policy_id.clone());
                state.detached.remove(saga_type_topic.as_ref());
                state.runtimes.insert(saga_type_topic.clone(), runtime);
                self.notify_watchdog();
                None
            }
        };
        if let Some((loser, unshared)) = loser {
            self.unsubscribe(loser.subscription);
            shutdown_resolver_handle(&loser.handle);
            unshared?;
            let state = self.read_state();
            let winner = state
                .runtimes
                .get(saga_type_topic.as_ref())
                .ok_or_else(|| SagaBusSetupError::ConflictingPolicy {
                    saga_type: saga_type_topic.clone(),
                    detail: "terminal resolver detached during attachment".into(),
                })?;
            if winner.responder == loser.responder
                && same_policy(&winner.policy, &loser.policy)
                && match (&winner.gate.journal, &loser.gate.journal) {
                    (None, None) => true,
                    (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                    _ => false,
                }
            {
                return Ok(winner.subscription.clone());
            }
            return Err(SagaBusSetupError::ConflictingPolicy {
                saga_type: saga_type_topic,
                detail: "conflicting terminal resolver attachment".into(),
            });
        }
        Ok(subscription)
    }

    /// Refuses a journal instance another saga type on this bus already uses.
    fn check_journal_unshared(
        state: &BusState,
        saga_type: &str,
        journal: &Option<Arc<dyn TerminalResolverJournal>>,
    ) -> Result<(), SagaBusSetupError> {
        let Some(journal) = journal else {
            return Ok(());
        };
        let target_ns = journal.storage_namespace_id();
        let owner = state.runtimes.iter().find(|(owner, runtime)| {
            owner.as_ref() != saga_type
                && runtime.gate.journal.as_ref().is_some_and(|used| {
                    Arc::ptr_eq(used, journal)
                        || (target_ns.is_some() && used.storage_namespace_id() == target_ns)
                })
        });
        match owner {
            Some((owner, _)) => Err(SagaBusSetupError::ConflictingPolicy {
                saga_type: saga_type.into(),
                detail: format!(
                    "terminal resolver journal is already used by saga_type={owner}; use a separate journal for saga_type={saga_type}"
                )
                .into_boxed_str(),
            }),
            None => Ok(()),
        }
    }

    pub fn attach_terminal_resolver_for_contract<C: SagaWorkflowContract>(
        &self,
        responder: &'static str,
    ) -> Result<FirehoseSubscription, SagaBusSetupError> {
        self.attach_terminal_resolver(C::terminal_policy(), responder)
    }

    pub fn attach_durable_terminal_resolver_for_contract<
        C: SagaWorkflowContract,
        J: TerminalResolverJournal,
    >(
        &self,
        responder: &'static str,
        journal: Arc<J>,
    ) -> Result<FirehoseSubscription, SagaBusSetupError> {
        self.attach_durable_terminal_resolver(C::terminal_policy(), responder, journal)
    }

    pub fn activate_terminal_resolver_recovery(
        &self,
        saga_type: &str,
    ) -> Result<(), SagaBusSetupError> {
        let (resolver_ref, gate) = {
            let state = self.read_state();
            let runtime = state.runtimes.get(saga_type).ok_or_else(|| {
                SagaBusSetupError::ResolverNotAttached {
                    saga_type: saga_type.into(),
                }
            })?;
            (runtime.resolver_ref.clone(), Arc::clone(&runtime.gate))
        };
        if gate.activated.load(Ordering::Acquire) {
            return Ok(());
        }
        let signal = ActivationSignal::new();
        let ack = Arc::new(ActivationAck(Arc::clone(&signal)));
        if !resolver_ref.tell(TerminalResolverTell::ActivateRecovery(ack)) {
            return Err(SagaBusSetupError::ActivationFailed {
                saga_type: saga_type.into(),
                action: "activation failed",
            });
        }
        if !signal.wait() {
            return Err(SagaBusSetupError::ActivationFailed {
                saga_type: saga_type.into(),
                action: "activation interrupted",
            });
        }
        self.notify_watchdog();
        Ok(())
    }

    pub fn activate_terminal_resolver_recovery_for_contract<C: SagaWorkflowContract>(
        &self,
    ) -> Result<(), SagaBusSetupError> {
        self.activate_terminal_resolver_recovery(C::saga_type())
    }

    pub fn take_terminal_outcome(&self, saga_id: SagaId) -> Option<SagaTerminalOutcome> {
        let mut state = self.write_state();
        let run = state.latest_run_by_id.get(&saga_id)?.clone();
        state.take_outcome(&run)
    }
    pub fn take_terminal_reply_for_run(&self, context: &SagaContext) -> Option<SagaReplyTo> {
        self.write_state().take_reply(&RunKey::of(context))
    }
    pub fn take_terminal_outcome_for_run(
        &self,
        context: &SagaContext,
    ) -> Option<SagaTerminalOutcome> {
        self.write_state().take_outcome(&RunKey::of(context))
    }

    fn complete_terminal_reply_from_event(
        &self,
        event: &SagaChoreographyEvent,
        responder: impl Into<Box<str>>,
    ) -> bool {
        let is_resolver_terminal = match event {
            SagaChoreographyEvent::SagaCompleted { context }
            | SagaChoreographyEvent::SagaFailed { context, .. }
            | SagaChoreographyEvent::SagaQuarantined { context, .. } => {
                context.step_name.as_ref() == TERMINAL_RESOLVER_STEP
            }
            _ => false,
        };
        if !is_resolver_terminal {
            return false;
        }
        self.resolve_terminal_reply(event, responder)
    }

    /// Quarantine of a run the resolver already owns, raised by anyone (a
    /// participant, the delivery-shortfall path, ...). Only quarantine is
    /// accepted here: an ordinary terminal still needs resolver authority.
    /// Quarantine dominates, and waiters resolve by exact run binding.
    fn complete_quarantine_reply_from_event(
        &self,
        event: &SagaChoreographyEvent,
        responder: impl Into<Box<str>>,
    ) -> bool {
        if !matches!(event, SagaChoreographyEvent::SagaQuarantined { .. }) {
            return false;
        }
        self.resolve_terminal_reply(event, responder)
    }

    fn resolve_terminal_reply(
        &self,
        event: &SagaChoreographyEvent,
        responder: impl Into<Box<str>>,
    ) -> bool {
        let Some(outcome) = event.terminal_outcome() else {
            return false;
        };
        let reply = SagaReplyTo {
            responder: responder.into(),
            outcome,
        };
        // Commit the effective (quarantine-dominant) result before waking anyone.
        // All callbacks run after the state guard has been released.
        let Some(reply) = self.store_terminal_reply(RunKey::of(event.context()), reply) else {
            return false;
        };
        self.resolve_run_waiters(event.context(), Ok(reply))
    }

    fn fence_delivery(&self, context: &SagaContext, reason: String) -> SagaChoreographyEvent {
        if let Some(gate) = self.gate(context.saga_type.as_ref()) {
            gate.raise(context, RunPhase::Quarantined);
        }
        let quarantine = SagaChoreographyEvent::SagaQuarantined {
            context: context.next_step(TERMINAL_RESOLVER_STEP.into()),
            reason: reason.into(),
            step: context.step_name.clone(),
            participant_id: TERMINAL_RESOLVER_STEP.into(),
        };
        self.notify_watchdog();
        self.complete_quarantine_reply_from_event(&quarantine, TERMINAL_RESOLVER_STEP);
        quarantine
    }
    fn publish_delivery_quarantine(&self, context: &SagaContext, reason: String) -> PublishStats {
        let quarantine = self.fence_delivery(context, reason);
        self.publish_event(quarantine)
    }

    fn terminal_retention_limit(&self) -> usize {
        static LIMIT: OnceLock<usize> = OnceLock::new();
        *LIMIT.get_or_init(|| match std::env::var("SAGA_TERMINAL_RETENTION_LIMIT") {
            Ok(raw) => match raw.parse::<usize>() {
                Ok(value) if value > 0 => value,
                Ok(_value) => DEFAULT_TERMINAL_RETENTION_LIMIT,
                Err(err) => {
                    tracing::error!(
                        target: "core::saga",
                        event = "saga_terminal_retention_limit_parse_failed",
                        env = "SAGA_TERMINAL_RETENTION_LIMIT",
                        value = %raw,
                        error = %err
                    );
                    DEFAULT_TERMINAL_RETENTION_LIMIT
                }
            },
            Err(_) => DEFAULT_TERMINAL_RETENTION_LIMIT,
        })
    }

    fn start_configuration(
        &self,
        context: &SagaContext,
    ) -> (Option<Arc<ResolverGate>>, bool, Option<String>) {
        let state = self.read_state();
        let saga_type = context.saga_type.as_ref();
        let gate = state
            .runtimes
            .get(saga_type)
            .map(|runtime| Arc::clone(&runtime.gate));
        let detached = state.detached.contains(saga_type);
        let violation = if !state.terminal_policies_by_saga_type.contains_key(saga_type) {
            Some(format!(
                "terminal policy is required before saga start; saga_type={} saga_id={}",
                context.saga_type,
                context.saga_id.get()
            ))
        } else {
            Self::contract_violation_reason(&state, context)
        };
        (gate, detached, violation)
    }
    fn contract_violation_reason(state: &BusState, context: &SagaContext) -> Option<String> {
        let saga_type = context.saga_type.as_ref();
        let Some(contract) = state.workflow_contracts_by_saga_type.get(saga_type) else {
            return Some(format!(
                "workflow contract is required before saga start; saga_type={saga_type} saga_id={}",
                context.saga_id.get()
            ));
        };
        if context.step_name.as_ref() != contract.first_step.as_ref() {
            return Some(format!(
                "workflow contract first_step mismatch at saga start; saga_type={saga_type} expected_first_step={} received_first_step={}",
                contract.first_step, context.step_name
            ));
        }
        let live = state
            .step_subscriptions
            .values()
            .filter(|(ty, _)| ty.as_ref() == saga_type)
            .map(|(_, step)| step.clone())
            .collect();
        if !crate::workflow_contract::workflow_satisfiable(
            contract.steps,
            &contract.criteria,
            &live,
        ) {
            let mut missing: Vec<_> = contract
                .declared_steps
                .iter()
                .filter(|s| !live.contains(*s))
                .map(|s| s.as_ref())
                .collect();
            missing.sort_unstable();
            return Some(format!(
                "workflow contract violation: unbound participant steps; saga_type={saga_type} missing_steps={}",
                missing.join(",")
            ));
        }
        None
    }
    fn store_terminal_reply(&self, run: RunKey, mut reply: SagaReplyTo) -> Option<SagaReplyTo> {
        let mut state = self.write_state();
        reply.outcome = state.insert_terminal_outcome(
            run.clone(),
            reply.outcome,
            self.terminal_retention_limit(),
        )?;
        let is_quarantined = matches!(reply.outcome, SagaTerminalOutcome::Quarantined { .. });
        let record = state
            .terminals
            .entry(run)
            .or_insert_with(|| TerminalRecord {
                outcome: Some(reply.outcome.clone()),
                reply: None,
                quarantined: is_quarantined,
            });
        if is_quarantined || record.reply.is_none() {
            record.reply = Some(reply.clone());
        }
        Some(reply)
    }
    fn store_terminal_outcome(&self, context: &SagaContext, outcome: SagaTerminalOutcome) {
        self.write_state().insert_terminal_outcome(
            RunKey::of(context),
            outcome,
            self.terminal_retention_limit(),
        );
    }
}

/// Final durable phases of runs in this one saga type's already-filtered history.
/// Quarantine dominates and the first ordinary terminal is never replaced.
fn closed_run_phases(events: &[SagaChoreographyEvent]) -> HashMap<(SagaId, u64), RunPhase> {
    let mut phases: HashMap<(SagaId, u64), RunPhase> = HashMap::new();
    for event in events {
        let phase = match event {
            SagaChoreographyEvent::SagaCompleted { .. } => RunPhase::Completed,
            SagaChoreographyEvent::SagaFailed { .. } => RunPhase::Failed,
            SagaChoreographyEvent::SagaQuarantined { .. } => RunPhase::Quarantined,
            _ => RunPhase::Active,
        };
        let context = event.context();
        let slot = phases
            .entry((context.saga_id, context.saga_started_at_millis))
            .or_insert(RunPhase::Active);
        *slot = slot.merge(phase);
    }
    phases
}

fn terminal_watchdog_tick_interval() -> Duration {
    static INTERVAL: OnceLock<Duration> = OnceLock::new();
    *INTERVAL.get_or_init(|| match std::env::var("SAGA_TERMINAL_WATCHDOG_TICK_MS") {
        Ok(raw) => match raw.parse::<u64>() {
            Ok(value) if value > 0 => Duration::from_millis(value),
            Ok(_value) => Duration::from_millis(DEFAULT_TERMINAL_WATCHDOG_TICK_MS),
            Err(err) => {
                tracing::error!(
                    target: "core::saga",
                    event = "saga_terminal_watchdog_tick_parse_failed",
                    env = "SAGA_TERMINAL_WATCHDOG_TICK_MS",
                    value = %raw,
                    error = %err
                );
                Duration::from_millis(DEFAULT_TERMINAL_WATCHDOG_TICK_MS)
            }
        },
        Err(_) => Duration::from_millis(DEFAULT_TERMINAL_WATCHDOG_TICK_MS),
    })
}

pub fn global_saga_choreography_bus() -> SagaChoreographyBus {
    static BUS: OnceLock<SagaChoreographyBus> = OnceLock::new();
    BUS.get_or_init(SagaChoreographyBus::new).clone()
}

impl Default for SagaChoreographyBus {
    fn default() -> Self {
        Self::new()
    }
}
