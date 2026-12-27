mod admission;
mod ingress;
mod quarantine;
mod resolver_actor;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock};
use std::thread;
use std::time::{Duration, Instant};

use icanact_core::local::{FirehosePubSub, FirehoseSubscription, PublishStats};
use icanact_core::local_sync;

#[cfg(test)]
use self::admission::KnownRun;
use self::admission::{
    AdmissionIndex, AdmissionLimits, PublicationAdmission, Refusal, ResolverGate, RunPhase,
};
use self::ingress::{
    IngressDelivery, IngressKind, IngressOrder, IngressTicket, ResolverIngress, UnwindSafePublish,
    publish_checked_result_unwind_safe, publish_checked_unwind_safe,
};
use self::resolver_actor::{
    ActivationAck, ActivationSignal, EvictionAck, EvictionSignal, TerminalResolverActor,
    TerminalResolverRuntime, TerminalResolverTell, in_resolver_execution, shutdown_resolver_handle,
};
use crate::events::{SagaReplyError, SagaReplyToHandle};
use crate::workflow_contract::required_path_steps_from_success_criteria;
use crate::{
    DependencySpec, SagaChoreographyEvent, SagaContext, SagaId, SagaTerminalOutcome,
    SagaTerminalReply, SagaWorkflowContract, SagaWorkflowStepContract, TERMINAL_RESOLVER_STEP,
    TerminalPolicy, TerminalResolver, TerminalResolverJournal, TerminalResolverJournalEntry,
    required_steps_from_success_criteria, validate_workflow_contract,
};

#[derive(Clone, Debug)]
struct WorkflowContractState {
    first_step: Box<str>,
    declared_steps: HashSet<Box<str>>,
    steps: &'static [SagaWorkflowStepContract],
    policy: TerminalPolicy,
}

#[derive(Clone, Debug)]
struct BoundStepSpec {
    saga_type: Box<str>,
    step_name: Box<str>,
    participant_id: Option<Box<str>>,
    depends_on: Option<DependencySpec>,
}

/// Identity of one saga run. Waiters and outcomes are scoped by it so an
/// earlier run's terminal can never satisfy a later run that reuses the id.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RunKey {
    saga_type: Arc<str>,
    saga_id: SagaId,
    started_at_millis: u64,
}

impl RunKey {
    fn of(context: &SagaContext) -> Self {
        Self {
            saga_type: Arc::from(context.saga_type.as_ref()),
            saga_id: context.saga_id,
            started_at_millis: context.saga_started_at_millis,
        }
    }

    fn new(saga_type: &str, saga_id: SagaId, started_at_millis: u64) -> Self {
        Self {
            saga_type: Arc::from(saga_type),
            saga_id,
            started_at_millis,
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

/// Internal origin marker of a bus publication.
///
/// Public publish entrypoints always pass [`Self::External`]; crate-owned
/// participant startup recovery passes [`Self::ParticipantRecovery`]; only the
/// attached terminal resolver actor and internal bus diagnostics pass
/// [`Self::Resolver`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PublishOrigin {
    External,
    ParticipantRecovery,
    Resolver,
}

#[derive(Clone, Copy)]
pub(crate) enum ForwardCheck {
    Claim,
    Confirm,
}

pub(crate) enum ForwardStatus {
    Allowed,
    Stopped,
    Settled(crate::ParticipantTerminalKind),
}

impl PublishOrigin {
    fn is_external_like(self) -> bool {
        matches!(self, Self::External | Self::ParticipantRecovery)
    }
}

/// Typed per-bus configuration replacing process-global `OnceLock` env reads.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SagaBusConfig {
    admission_capacity: usize,
    terminal_retention_limit: usize,
    watchdog_tick_interval: Duration,
    terminal_latch_retention: usize,
    waiter_ttl: Duration,
    resolver_mailbox_capacity: usize,
    waiter_capacity: usize,
}

impl Default for SagaBusConfig {
    fn default() -> Self {
        Self {
            admission_capacity: admission::DEFAULT_ADMISSION_CAPACITY,
            terminal_retention_limit: DEFAULT_TERMINAL_RETENTION_LIMIT,
            watchdog_tick_interval: Duration::from_millis(DEFAULT_TERMINAL_WATCHDOG_TICK_MS),
            terminal_latch_retention: DEFAULT_TERMINAL_LATCH_RETENTION,
            waiter_ttl: DEFAULT_WAITER_TTL,
            resolver_mailbox_capacity: DEFAULT_RESOLVER_MAILBOX_CAPACITY,
            waiter_capacity: DEFAULT_WAITER_CAPACITY,
        }
    }
}

fn parse_env_nonzero_usize(env_name: &str, event: &'static str, default: usize) -> usize {
    match std::env::var(env_name) {
        Ok(raw) => match raw.parse::<usize>() {
            Ok(value) if value > 0 => value,
            Ok(_) => default,
            Err(error) => {
                tracing::error!(
                    target: "core::saga",
                    event = event,
                    env = env_name,
                    value = %raw,
                    error = %error
                );
                default
            }
        },
        Err(_) => default,
    }
}

fn parse_env_nonzero_millis(env_name: &str, event: &'static str, default: Duration) -> Duration {
    match std::env::var(env_name) {
        Ok(raw) => match raw.parse::<u64>() {
            Ok(value) if value > 0 => Duration::from_millis(value),
            Ok(_) => default,
            Err(error) => {
                tracing::error!(
                    target: "core::saga",
                    event = event,
                    env = env_name,
                    value = %raw,
                    error = %error
                );
                default
            }
        },
        Err(_) => default,
    }
}

impl SagaBusConfig {
    /// Reads per-bus settings from environment variables, falling back to
    /// [`Self::default`] on missing, zero, or unparseable values.
    #[must_use]
    pub fn from_env() -> Self {
        let defaults = Self::default();
        Self {
            admission_capacity: parse_env_nonzero_usize(
                "SAGA_ADMISSION_CAPACITY",
                "saga_admission_capacity_parse_failed",
                defaults.admission_capacity,
            ),
            terminal_retention_limit: parse_env_nonzero_usize(
                "SAGA_TERMINAL_RETENTION_LIMIT",
                "saga_terminal_retention_limit_parse_failed",
                defaults.terminal_retention_limit,
            ),
            watchdog_tick_interval: parse_env_nonzero_millis(
                "SAGA_TERMINAL_WATCHDOG_TICK_MS",
                "saga_terminal_watchdog_tick_parse_failed",
                defaults.watchdog_tick_interval,
            ),
            terminal_latch_retention: parse_env_nonzero_usize(
                "SAGA_TERMINAL_LATCH_RETENTION",
                "saga_terminal_latch_retention_parse_failed",
                defaults.terminal_latch_retention,
            ),
            waiter_ttl: parse_env_nonzero_millis(
                "SAGA_WAITER_TTL_MS",
                "saga_waiter_ttl_parse_failed",
                defaults.waiter_ttl,
            ),
            resolver_mailbox_capacity: parse_env_nonzero_usize(
                "SAGA_RESOLVER_MAILBOX_CAPACITY",
                "saga_resolver_mailbox_capacity_parse_failed",
                defaults.resolver_mailbox_capacity,
            ),
            waiter_capacity: parse_env_nonzero_usize(
                "SAGA_WAITER_CAPACITY",
                "saga_waiter_capacity_parse_failed",
                defaults.waiter_capacity,
            ),
        }
    }

    /// Returns the configured saga admission capacity.
    #[must_use]
    pub fn admission_capacity(&self) -> usize {
        self.admission_capacity
    }

    /// Returns the maximum number of ordinary terminal outcomes retained per bus.
    #[must_use]
    pub fn terminal_retention_limit(&self) -> usize {
        self.terminal_retention_limit
    }

    /// Returns the terminal timeout watchdog tick interval.
    #[must_use]
    pub fn watchdog_tick_interval(&self) -> Duration {
        self.watchdog_tick_interval
    }

    /// Returns the maximum number of quarantined terminal latches retained per bus or resolver.
    #[must_use]
    pub fn terminal_latch_retention(&self) -> usize {
        self.terminal_latch_retention
    }

    /// Returns how long a pending terminal reply waiter remains valid before expiring.
    #[must_use]
    pub fn waiter_ttl(&self) -> Duration {
        self.waiter_ttl
    }

    /// Returns the mailbox capacity for each terminal resolver actor.
    #[must_use]
    pub fn resolver_mailbox_capacity(&self) -> usize {
        self.resolver_mailbox_capacity
    }

    /// Returns the maximum number of concurrent pending terminal reply waiters.
    #[must_use]
    pub fn waiter_capacity(&self) -> usize {
        self.waiter_capacity
    }

    /// Sets the saga admission capacity. Panics if zero.
    #[must_use]
    pub fn with_admission_capacity(mut self, admission_capacity: usize) -> Self {
        assert!(admission_capacity > 0, "admission capacity must be nonzero");
        self.admission_capacity = admission_capacity;
        self
    }

    /// Sets the ordinary terminal retention limit. Panics if zero.
    #[must_use]
    pub fn with_terminal_retention_limit(mut self, terminal_retention_limit: usize) -> Self {
        assert!(
            terminal_retention_limit > 0,
            "terminal retention limit must be nonzero"
        );
        self.terminal_retention_limit = terminal_retention_limit;
        self
    }

    /// Sets the watchdog tick interval. Panics if zero.
    #[must_use]
    pub fn with_watchdog_tick_interval(mut self, watchdog_tick_interval: Duration) -> Self {
        assert!(
            !watchdog_tick_interval.is_zero(),
            "watchdog tick interval must be nonzero"
        );
        self.watchdog_tick_interval = watchdog_tick_interval;
        self
    }

    /// Sets the quarantined terminal latch retention limit. Panics if zero.
    #[must_use]
    pub fn with_terminal_latch_retention(mut self, terminal_latch_retention: usize) -> Self {
        assert!(
            terminal_latch_retention > 0,
            "terminal latch retention must be nonzero"
        );
        self.terminal_latch_retention = terminal_latch_retention;
        self
    }

    /// Sets the pending terminal reply waiter TTL. Panics if zero.
    #[must_use]
    pub fn with_waiter_ttl(mut self, waiter_ttl: Duration) -> Self {
        assert!(!waiter_ttl.is_zero(), "waiter TTL must be nonzero");
        self.waiter_ttl = waiter_ttl;
        self
    }

    /// Sets the terminal resolver actor mailbox capacity. Panics if zero.
    #[must_use]
    pub fn with_resolver_mailbox_capacity(mut self, resolver_mailbox_capacity: usize) -> Self {
        assert!(
            resolver_mailbox_capacity > 0,
            "resolver mailbox capacity must be nonzero"
        );
        self.resolver_mailbox_capacity = resolver_mailbox_capacity;
        self
    }

    /// Sets the maximum number of concurrent pending terminal reply waiters. Panics if zero.
    #[must_use]
    pub fn with_waiter_capacity(mut self, waiter_capacity: usize) -> Self {
        assert!(waiter_capacity > 0, "waiter capacity must be nonzero");
        self.waiter_capacity = waiter_capacity;
        self
    }
}

/// Observes actual release of a bus's actors and resources.
///
/// Obtained from [`SagaChoreographyBus::release_waiter`]. It holds only
/// completion coordination: it is not a lifecycle owner and never keeps the
/// bus, a resolver, an actor handle or a journal alive. It neither initiates
/// nor cancels shutdown and resolves no sagas.
#[derive(Clone)]
#[must_use]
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
    #[must_use]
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

struct PendingRunWaiter {
    reply: SagaReplyToHandle,
    generation: u64,
}

enum RegisterRunWaiterError {
    Duplicate(SagaReplyToHandle, Vec<SagaReplyToHandle>),
    AtCapacity(SagaReplyToHandle, Vec<SagaReplyToHandle>),
}

struct PendingRunWaiters {
    capacity: usize,
    ttl: Duration,
    next_gen: u64,
    entries: HashMap<RunKey, PendingRunWaiter>,
    order: VecDeque<(Instant, RunKey, u64)>,
}

impl PendingRunWaiters {
    fn new(capacity: usize, ttl: Duration) -> Self {
        Self {
            capacity,
            ttl,
            next_gen: 0,
            entries: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn sweep_expired(&mut self) -> Vec<SagaReplyToHandle> {
        let now = Instant::now();
        let mut expired = Vec::new();
        while let Some((expires_at, _, _)) = self.order.front() {
            if *expires_at > now {
                break;
            }
            let Some((_, key, generation)) = self.order.pop_front() else {
                break;
            };
            if self
                .entries
                .get(&key)
                .is_some_and(|waiter| waiter.generation == generation)
                && let Some(waiter) = self.entries.remove(&key)
            {
                expired.push(waiter.reply);
            }
        }
        expired
    }

    fn prune_stale_order(&mut self) {
        while let Some((_, key, generation)) = self.order.front() {
            let stale = self
                .entries
                .get(key)
                .is_none_or(|waiter| waiter.generation != *generation);
            if stale {
                self.order.pop_front();
            } else {
                break;
            }
        }
        if self.order.len() > self.entries.len().saturating_mul(4).saturating_add(1024) {
            self.order.retain(|(_, key, generation)| {
                self.entries
                    .get(key)
                    .is_some_and(|waiter| waiter.generation == *generation)
            });
        }
    }

    /// Inserts a waiter for `key`. Sweeps expired waiters before duplicate/capacity checks.
    /// Returns `Ok((was_empty, expired_replies))`.
    fn register(
        &mut self,
        key: RunKey,
        reply: SagaReplyToHandle,
    ) -> Result<(bool, Vec<SagaReplyToHandle>), RegisterRunWaiterError> {
        let expired = self.sweep_expired();
        if self.entries.contains_key(&key) {
            return Err(RegisterRunWaiterError::Duplicate(reply, expired));
        }
        if self.entries.len() >= self.capacity {
            return Err(RegisterRunWaiterError::AtCapacity(reply, expired));
        }
        let was_empty = self.entries.is_empty();
        let expires_at = checked_deadline(Instant::now(), self.ttl);
        let generation = self.next_gen;
        self.next_gen = self.next_gen.wrapping_add(1);
        self.entries
            .insert(key.clone(), PendingRunWaiter { reply, generation });
        self.order.push_back((expires_at, key, generation));
        self.prune_stale_order();
        Ok((was_empty, expired))
    }

    fn drain_for_saga_type(&mut self, saga_type: &str) -> Vec<SagaReplyToHandle> {
        let keys: Vec<RunKey> = self
            .entries
            .keys()
            .filter(|k| k.saga_type.as_ref() == saga_type)
            .cloned()
            .collect();
        let mut drained = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(waiter) = self.entries.remove(&key) {
                drained.push(waiter.reply);
            }
        }
        if !drained.is_empty() {
            self.prune_stale_order();
        }
        drained
    }

    fn remove(&mut self, key: &RunKey) -> Option<SagaReplyToHandle> {
        let reply = self.entries.remove(key).map(|waiter| waiter.reply);
        if reply.is_some() {
            self.prune_stale_order();
        }
        reply
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn drain(&mut self) -> Vec<SagaReplyToHandle> {
        self.order.clear();
        self.entries
            .drain()
            .map(|(_, waiter)| waiter.reply)
            .collect()
    }
}

struct TerminalRecord {
    reply: Option<SagaTerminalReply>,
    quarantined: bool,
    generation: u64,
}

#[derive(Default)]
struct BusState {
    /// Unified per-run terminal cache and tombstones. Both ordinary and
    /// quarantined entries are bounded (`AdmissionIndex`/journal owns permanent
    /// replay fencing).
    terminals: HashMap<RunKey, TerminalRecord>,
    ordinary_terminals: usize,
    quarantined_terminals: usize,
    next_terminal_gen: u64,
    terminal_order: VecDeque<(RunKey, u64)>,
    quarantined_order: VecDeque<(RunKey, u64)>,
    workflow_contracts_by_saga_type: HashMap<Box<str>, Arc<WorkflowContractState>>,
    step_subscriptions: HashMap<FirehoseSubscription, BoundStepSpec>,
    step_owners: HashMap<Box<str>, HashMap<Box<str>, FirehoseSubscription>>,
    runtimes: HashMap<Box<str>, TerminalResolverRuntime>,
    detached: HashSet<Box<str>>,
    detaching_types: HashSet<Box<str>>,
}

impl BusState {
    fn next_generation(&mut self) -> u64 {
        let generation = self.next_terminal_gen;
        self.next_terminal_gen = self.next_terminal_gen.wrapping_add(1);
        generation
    }

    fn prune_terminal_order(&mut self, retention_limit: usize) {
        while let Some((candidate, generation)) = self.terminal_order.front() {
            let stale = self
                .terminals
                .get(candidate)
                .is_none_or(|record| record.quarantined || record.generation != *generation);
            if stale {
                self.terminal_order.pop_front();
            } else {
                break;
            }
        }
        if self.terminal_order.len() > retention_limit.saturating_mul(4) {
            self.terminal_order.retain(|(candidate, generation)| {
                self.terminals
                    .get(candidate)
                    .is_some_and(|record| !record.quarantined && record.generation == *generation)
            });
        }
    }

    fn prune_quarantined_order(&mut self, latch_retention: usize) {
        while let Some((candidate, generation)) = self.quarantined_order.front() {
            let stale = self
                .terminals
                .get(candidate)
                .is_none_or(|record| !record.quarantined || record.generation != *generation);
            if stale {
                self.quarantined_order.pop_front();
            } else {
                break;
            }
        }
        if self.quarantined_order.len() > latch_retention.saturating_mul(4) {
            self.quarantined_order.retain(|(candidate, generation)| {
                self.terminals
                    .get(candidate)
                    .is_some_and(|record| record.quarantined && record.generation == *generation)
            });
        }
    }

    fn insert_terminal_reply(
        &mut self,
        run: RunKey,
        reply: SagaTerminalReply,
        retention_limit: usize,
        latch_retention: usize,
    ) -> Option<SagaTerminalReply> {
        let quarantine = matches!(reply.outcome, SagaTerminalOutcome::Quarantined { .. });
        if let Some(record) = self.terminals.get(&run)
            && (record.quarantined || !quarantine)
        {
            return record.reply.clone();
        }
        let generation = self.next_generation();
        if let Some(record) = self.terminals.get_mut(&run) {
            record.quarantined = true;
            record.reply = Some(reply.clone());
            record.generation = generation;
            self.ordinary_terminals = self.ordinary_terminals.saturating_sub(1);
            self.quarantined_terminals += 1;
            self.quarantined_order.push_back((run.clone(), generation));
        } else {
            self.terminals.insert(
                run.clone(),
                TerminalRecord {
                    reply: Some(reply.clone()),
                    quarantined: quarantine,
                    generation,
                },
            );
            if quarantine {
                self.quarantined_terminals += 1;
                self.quarantined_order.push_back((run.clone(), generation));
            } else {
                self.ordinary_terminals += 1;
                self.terminal_order.push_back((run.clone(), generation));
            }
        }
        while self.ordinary_terminals > retention_limit {
            let Some((candidate, candidate_gen)) = self.terminal_order.pop_front() else {
                break;
            };
            if candidate != run
                && self
                    .terminals
                    .get(&candidate)
                    .is_some_and(|record| !record.quarantined && record.generation == candidate_gen)
            {
                self.terminals.remove(&candidate);
                self.ordinary_terminals = self.ordinary_terminals.saturating_sub(1);
            }
        }
        while self.quarantined_terminals > latch_retention {
            let Some((candidate, candidate_gen)) = self.quarantined_order.pop_front() else {
                break;
            };
            if candidate != run
                && self
                    .terminals
                    .get(&candidate)
                    .is_some_and(|record| record.quarantined && record.generation == candidate_gen)
            {
                self.terminals.remove(&candidate);
                self.quarantined_terminals = self.quarantined_terminals.saturating_sub(1);
            }
        }
        self.prune_terminal_order(retention_limit);
        self.prune_quarantined_order(latch_retention);
        Some(reply)
    }

    fn insert_terminal_outcome(
        &mut self,
        run: RunKey,
        outcome: SagaTerminalOutcome,
        retention_limit: usize,
        latch_retention: usize,
    ) -> Option<SagaTerminalOutcome> {
        self.insert_terminal_reply(
            run,
            SagaTerminalReply {
                responder: TERMINAL_RESOLVER_STEP.into(),
                outcome,
            },
            retention_limit,
            latch_retention,
        )
        .map(|reply| reply.outcome)
    }

    fn take_reply(&mut self, run: &RunKey) -> Option<SagaTerminalReply> {
        let record = self.terminals.get_mut(run)?;
        let reply = record.reply.take();
        if reply.is_some() && !record.quarantined {
            self.terminals.remove(run);
            self.ordinary_terminals = self.ordinary_terminals.saturating_sub(1);
        }
        reply
    }

    fn take_outcome(&mut self, run: &RunKey) -> Option<SagaTerminalOutcome> {
        self.take_reply(run).map(|reply| reply.outcome)
    }

    fn record_reply(&self, run: &RunKey) -> Option<SagaTerminalReply> {
        self.terminals.get(run)?.reply.clone()
    }

    fn is_consumed_quarantine(&self, run: &RunKey) -> bool {
        self.terminals
            .get(run)
            .is_some_and(|record| record.quarantined && record.reply.is_none())
    }

    fn evict_reconciled_quarantine(&mut self, run: &RunKey) -> bool {
        let is_quarantined = self
            .terminals
            .get(run)
            .is_some_and(|record| record.quarantined);
        if !is_quarantined {
            return false;
        }
        self.terminals.remove(run);
        self.quarantined_terminals = self.quarantined_terminals.saturating_sub(1);
        true
    }
}

struct DetachGuard {
    state: Arc<RwLock<BusState>>,
    saga_type: Box<str>,
}

impl Drop for DetachGuard {
    fn drop(&mut self) {
        let mut state = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.detaching_types.remove(self.saga_type.as_ref());
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum JournalIdentity {
    Namespace(Box<str>, Box<str>),
    Instance(usize),
}

struct JournalLeaseOwner {
    saga_type: Box<str>,
    detaching: bool,
}

fn journal_leases() -> &'static Mutex<HashMap<JournalIdentity, JournalLeaseOwner>> {
    static LEASES: OnceLock<Mutex<HashMap<JournalIdentity, JournalLeaseOwner>>> = OnceLock::new();
    LEASES.get_or_init(Mutex::default)
}

struct JournalLease {
    identity: JournalIdentity,
}

impl JournalLease {
    fn claim(
        journal: &dyn TerminalResolverJournal,
        saga_type: &str,
    ) -> Result<Self, SagaBusSetupError> {
        let identity = match journal.storage_namespace_id() {
            Some((environment, namespace)) => JournalIdentity::Namespace(environment, namespace),
            None => JournalIdentity::Instance(journal.instance_identity()),
        };
        let mut leases = journal_leases()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(owner) = leases.get(&identity) {
            let detail = if owner.detaching {
                "terminal resolver journal is currently detaching; retry after detach completes"
                    .into()
            } else {
                format!(
                    "terminal resolver journal is already used by saga_type={}",
                    owner.saga_type
                )
                .into_boxed_str()
            };
            return Err(SagaBusSetupError::ConflictingPolicy {
                saga_type: saga_type.into(),
                detail,
            });
        }
        leases.insert(
            identity.clone(),
            JournalLeaseOwner {
                saga_type: saga_type.into(),
                detaching: false,
            },
        );
        Ok(Self { identity })
    }

    fn mark_detaching(&self) {
        let mut leases = journal_leases()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(owner) = leases.get_mut(&self.identity) {
            owner.detaching = true;
        }
    }
}

impl Drop for JournalLease {
    fn drop(&mut self) {
        journal_leases()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.identity);
    }
}

fn resolver_attachment_matches(
    runtime: &TerminalResolverRuntime,
    policy: &TerminalPolicy,
    responder: &str,
    journal: &Option<Arc<dyn TerminalResolverJournal>>,
) -> bool {
    runtime.responder == responder
        && &runtime.policy == policy
        && match (&runtime.gate.journal, journal) {
            (None, None) => true,
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
}

struct StartConfiguration {
    resolver: Option<(
        local_sync::SyncActorRef<TerminalResolverActor>,
        Arc<ResolverGate>,
    )>,
    contract: Option<Arc<WorkflowContractState>>,
    detached: bool,
    violation: Option<String>,
    step_count: usize,
}

/// In-process pub/sub bus coordinating saga workflow contracts, step subscriptions,
/// terminal resolvers, and run-scoped reply waiters.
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
    steps: HashSet<Arc<str>>,
    attempted: u32,
    delivered: u32,
    overflowed: bool,
    resolver_selected: bool,
}
impl DeliveryReceipt {
    fn record(&mut self, step: &Arc<str>, delivered: bool) {
        match self.attempted.checked_add(1) {
            Some(count) => self.attempted = count,
            None => self.overflowed = true,
        }
        if delivered {
            match self.delivered.checked_add(1) {
                Some(count) => self.delivered = count,
                None => self.overflowed = true,
            }
            self.steps.insert(Arc::clone(step));
        }
    }
}

#[derive(Default)]
pub(super) struct WatchdogControl {
    stopped: bool,
    active: bool,
    work_epoch: u64,
}

/// Adds `duration` to `now` without panicking on platform `Instant` overflow.
fn checked_deadline(now: Instant, duration: Duration) -> Instant {
    if let Some(deadline) = now.checked_add(duration) {
        return deadline;
    }
    let mut step = duration / 2;
    while !step.is_zero() {
        if let Some(deadline) = now.checked_add(step) {
            return deadline;
        }
        step /= 2;
    }
    now
}

pub(super) fn wake_watchdog_control(watchdog: &(Mutex<WatchdogControl>, Condvar)) {
    let (control, wake) = watchdog;
    let mut control = control
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    control.work_epoch = control.work_epoch.wrapping_add(1);
    if !control.active && !control.stopped {
        control.active = true;
        wake.notify_all();
    }
}

struct BusInner {
    config: SagaBusConfig,
    bus: FirehosePubSub<Publication>,
    state: Arc<RwLock<BusState>>,
    /// Held outside `BusState` so waiter sweeps never acquire `BusState.write()`.
    /// Lock order: `state` -> `pending_run_replies` (leaf lock).
    pending_run_replies: Mutex<PendingRunWaiters>,
    release: Arc<ReleaseLatch>,
    watchdog: Arc<(Mutex<WatchdogControl>, Condvar)>,
    watchdog_started: AtomicBool,
    watchdog_handle: Mutex<Option<thread::JoinHandle<()>>>,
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
        let (runtimes, run_replies) = {
            let mut state = self
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let run_replies = self
                .pending_run_replies
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .drain();
            (std::mem::take(&mut state.runtimes), run_replies)
        };
        for (_, runtime) in runtimes {
            runtime.gate.mark_detached();
            self.bus.unsubscribe(runtime.subscription);
            shutdown_resolver_handle(&runtime.handle);
        }
        for reply in run_replies {
            let _ = reply.reply(Err(SagaReplyError::BusShutdown));
        }
        let handle = self
            .watchdog_handle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(handle) = handle
            && thread::current().id() != handle.thread().id()
        {
            let _ = handle.join();
        }
    }
}

const DEFAULT_TERMINAL_RETENTION_LIMIT: usize = 1024;
const DEFAULT_TERMINAL_LATCH_RETENTION: usize = 16_384;
const DEFAULT_TERMINAL_WATCHDOG_TICK_MS: u64 = 100;
pub(super) const DEFAULT_RESOLVER_MAILBOX_CAPACITY: usize = 1 << 14;
const RESOLVER_START_BACKLOG_LIMIT: usize = 1024;
const DURABLE_RESOLVER_START_BACKLOG_LIMIT: usize = 256;
const MAX_RUN_INGRESS_INFLIGHT: usize = 256;
const DEFAULT_WAITER_CAPACITY: usize = 1 << 18;
const DEFAULT_WAITER_TTL: Duration = Duration::from_secs(300);
/// Dedicated execution group isolating terminal resolver actors from participant
/// worker saturation.
const TERMINAL_RESOLVER_EXECUTION_GROUP: u64 = 0x5341_4741_5245_534F;

impl WorkflowContractState {
    /// Only materialize labels on failure. Delivery is determined by the DAG,
    /// not by aggregate counts (which also include observers).
    fn delivery_shortfall(
        &self,
        event: &SagaChoreographyEvent,
        receipt: &DeliveryReceipt,
    ) -> SagaBusPublishError {
        use crate::SuccessCriteria;
        let context = event.context();
        let (minimum, path) = if let SagaChoreographyEvent::CompensationRequested {
            steps_to_compensate,
            ..
        } = event
        {
            (1, steps_to_compensate.first().cloned().unwrap_or_default())
        } else {
            let criteria = self.policy.success_criteria();
            let mandatory = required_path_steps_from_success_criteria(self.steps, criteria);
            let (candidates, threshold) = match criteria {
                SuccessCriteria::AllOf(steps) => (steps, steps.len()),
                SuccessCriteria::AnyOf(steps) => (steps, 1),
                SuccessCriteria::Quorum {
                    group_steps,
                    required_count,
                } => (group_steps, *required_count),
            };
            let mut labels = Vec::new();
            let mut missing = Vec::new();
            for step in self.steps {
                if mandatory.contains(step.step_name) || candidates.contains(step.step_name) {
                    labels.push(format!("{}({})", step.step_name, step.participant_id));
                }
                if !receipt.steps.contains(step.step_name) {
                    missing.push(step.step_name);
                }
            }
            labels.sort_unstable();
            missing.sort_unstable();
            let mut path = labels.join(",");
            if threshold < candidates.len() {
                path = format!("{threshold} of [{path}]");
            }
            if !missing.is_empty() {
                path.push_str(" missing=");
                path.push_str(&missing.join(","));
            }
            (mandatory.len().max(threshold), path.into_boxed_str())
        };
        SagaBusPublishError::RequiredPathDeliveryShortfall {
            saga_id: context.saga_id,
            saga_type: context.saga_type.clone(),
            step_name: context.step_name.clone(),
            event_type: event.event_type(),
            attempted: receipt.attempted,
            delivered: receipt.delivered,
            required_min_delivered: u32::try_from(minimum).unwrap_or(u32::MAX),
            required_path: path,
        }
    }
}

/// Typed error returned by [`SagaChoreographyBus`] publish and waiter registration operations.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SagaBusPublishError {
    /// The pending terminal reply waiter registry has reached capacity.
    #[error("terminal waiter registry full")]
    WaiterRegistryFull,
    /// A terminal reply waiter is already registered for the same saga run.
    #[error("terminal reply waiter already registered")]
    DuplicateWaiter,
    /// Spawning the shared terminal timeout watchdog thread failed.
    #[error("terminal watchdog spawn failed: {0}")]
    WatchdogUnavailable(Box<str>),
    /// Publication or saga start was rejected by admission, contract, or authority checks.
    #[error(
        "saga start admission rejected: saga_type={saga_type} saga_id={saga_id} reason={reason}"
    )]
    AdmissionRejected {
        /// Identifier of the rejected saga run.
        saga_id: SagaId,
        /// Saga type topic.
        saga_type: Box<str>,
        /// Human-readable rejection reason.
        reason: Box<str>,
    },
    /// Delivery to the attached terminal resolver failed or overflowed after fanout.
    #[error(
        "partial delivery: saga_type={saga_type} saga_id={saga_id} step={step_name} attempted={attempted} delivered={delivered}"
    )]
    PartialDelivery {
        /// Identifier of the affected saga run.
        saga_id: SagaId,
        /// Saga type topic.
        saga_type: Box<str>,
        /// Step name from the published event context.
        step_name: Box<str>,
        /// Number of subscriber deliveries attempted.
        attempted: u32,
        /// Number of subscriber deliveries that succeeded.
        delivered: u32,
    },
    /// Fanout did not deliver to enough required workflow-step roles to satisfy the contract.
    #[error(
        "required_path_delivery_shortfall: saga_type={saga_type} saga_id={saga_id} step={step_name} event_type={event_type} scope=workflow_owners attempted={attempted} delivered={delivered} required_min_delivered={required_min_delivered} required_path={required_path}"
    )]
    RequiredPathDeliveryShortfall {
        /// Identifier of the affected saga run.
        saga_id: SagaId,
        /// Saga type topic.
        saga_type: Box<str>,
        /// Step name from the published event context.
        step_name: Box<str>,
        /// Event variant name.
        event_type: &'static str,
        /// Workflow owner attempts before resolver ingress, excluding observers.
        attempted: u32,
        /// Successful workflow owner deliveries before resolver ingress.
        delivered: u32,
        /// Lower bound on required roles. Dependencies can require additional owners.
        required_min_delivered: u32,
        /// Required bindings or alternatives, followed by missing owner receipts.
        required_path: Box<str>,
    },
}

/// Typed error returned by [`SagaChoreographyBus`] setup, registration,
/// subscription, and terminal resolver lifecycle operations.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SagaBusSetupError {
    /// Workflow contract validation failed.
    #[error("{0}")]
    InvalidContract(#[from] crate::workflow_contract::SagaContractError),
    /// Terminal policy validation failed.
    #[error("invalid terminal policy: {0}")]
    InvalidPolicy(#[from] crate::resolver::TerminalPolicyError),
    /// A saga topic or step name was invalid.
    #[error("{0}")]
    InvalidTopic(Box<str>),
    /// Underlying pub/sub subscription registration failed.
    #[error("{0}")]
    InvalidSubscription(Box<str>),
    /// A workflow-step binding referenced a step not declared by the registered contract.
    #[error(
        "bound workflow step is not declared by contract: saga_type={saga_type} step={step_name}"
    )]
    UndeclaredWorkflowStep {
        /// Saga type topic.
        saga_type: Box<str>,
        /// Undeclared step name.
        step_name: Box<str>,
    },
    /// A workflow step already has a live owner on this bus.
    #[error("workflow step already has an owner: saga_type={saga_type} step={step_name}")]
    WorkflowStepAlreadyBound {
        /// Saga type topic.
        saga_type: Box<str>,
        /// Step name whose owner is already registered.
        step_name: Box<str>,
    },
    /// A participant's dependency specification did not match the workflow contract.
    #[error(
        "workflow step dependency mismatch: saga_type={saga_type} step={step_name} participant={participant_id} expected={expected:?} actual={actual:?}"
    )]
    StepDependencyMismatch {
        /// Saga type topic.
        saga_type: Box<str>,
        /// Step name whose dependency mismatched.
        step_name: Box<str>,
        /// Participant identifier associated with the binding.
        participant_id: Box<str>,
        /// Dependency declared by the workflow contract.
        expected: DependencySpec,
        /// Dependency declared by the binding.
        actual: DependencySpec,
    },
    /// Previously bound steps are absent from the contract being registered.
    #[error(
        "bound step set contains steps not declared by workflow contract: saga_type={saga_type} unknown_steps={unknown_steps}"
    )]
    UnknownBoundSteps {
        /// Saga type topic.
        saga_type: Box<str>,
        /// Comma-separated list of unknown step names.
        unknown_steps: Box<str>,
    },
    /// A step required by the contract's success criteria was not declared.
    #[error(
        "workflow contract required terminal step not declared: saga_type={saga_type} step={step}"
    )]
    MissingRequiredStep {
        /// Saga type topic.
        saga_type: Box<str>,
        /// Missing required step name.
        step: Box<str>,
    },
    /// A workflow contract, resolver policy, or journal conflicts with existing setup.
    #[error("{detail}")]
    ConflictingPolicy {
        /// Saga type topic.
        saga_type: Box<str>,
        /// Human-readable conflict description.
        detail: Box<str>,
    },
    /// A durable terminal resolver journal operation failed.
    #[error("terminal resolver journal error: {0}")]
    JournalError(#[from] crate::TerminalResolverJournalError),
    /// Recovery history exceeded the configured admission capacity.
    #[error("{0}")]
    OversizedHistory(Box<str>),
    /// No terminal resolver is currently attached for `saga_type`.
    #[error("terminal resolver not attached: {saga_type}")]
    ResolverNotAttached {
        /// Saga type topic.
        saga_type: Box<str>,
    },
    /// A blocking administration call was made during terminal resolver execution.
    #[error(
        "terminal resolver cannot perform {operation} during resolver execution: saga_type={saga_type}"
    )]
    BlockingResolverOperation {
        /// Saga type topic targeted by the call.
        saga_type: Box<str>,
        /// Name of the blocking administration operation.
        operation: &'static str,
    },
    /// Activating recovery on the attached terminal resolver failed or was interrupted.
    #[error("terminal resolver recovery {action} saga_type={saga_type}")]
    ActivationFailed {
        /// Saga type topic.
        saga_type: Box<str>,
        /// Failure phase description.
        action: &'static str,
    },
    /// Spawning the shared terminal timeout watchdog thread failed.
    #[error("terminal watchdog spawn failed: {0}")]
    WatchdogUnavailable(Box<str>),
}

/// Typed error returned by read-only durable queries on [`SagaChoreographyBus`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SagaBusQueryError {
    /// The supplied [`SagaContext`] failed validation for a run-scoped query.
    #[error("invalid saga context for query: {reason}")]
    InvalidContext {
        /// Human-readable validation failure reason.
        reason: Box<str>,
    },
    /// No terminal resolver is attached for `saga_type`.
    #[error("terminal resolver not attached for saga_type={saga_type}")]
    ResolverNotAttached {
        /// Saga type topic.
        saga_type: Box<str>,
    },
    /// The terminal resolver for `saga_type` has been detached.
    #[error("terminal resolver is detached for saga_type={saga_type}")]
    ResolverDetached {
        /// Saga type topic.
        saga_type: Box<str>,
    },
    /// The attached terminal resolver is in-memory and has no durable journal.
    #[error("terminal resolver is not durable for saga_type={saga_type}")]
    NotDurable {
        /// Saga type topic.
        saga_type: Box<str>,
    },
    /// The run's retained journal entries exceeded the resolver's lookup budget.
    #[error(
        "durable lookup budget exceeded: saga_type={saga_type} saga_id={saga_id} max_rows={max_rows}"
    )]
    LookupBudgetExceeded {
        /// Saga type topic.
        saga_type: Box<str>,
        /// Saga execution identifier.
        saga_id: SagaId,
        /// Configured maximum row budget.
        max_rows: usize,
    },
    /// Underlying terminal resolver journal error.
    #[error("terminal resolver journal query error: {0}")]
    Storage(#[source] crate::TerminalResolverJournalError),
}

/// Typestate marker: workflow contract registered, awaiting terminal resolver attachment.
pub struct WorkflowContractRegistered;

/// Typestate marker: terminal resolver attached, ready to spawn participants and activate.
pub struct WorkflowResolverAttached;

/// Startup coordinator that makes participant setup available after contract registration
/// and resolver attachment. Complete participant binding and recovery before activation.
#[must_use = "workflow setup is incomplete until .activate() is called"]
pub struct WorkflowSetup<'a, C, S> {
    bus: &'a SagaChoreographyBus,
    _contract: std::marker::PhantomData<C>,
    _state: std::marker::PhantomData<S>,
}

impl<'a, C> WorkflowSetup<'a, C, WorkflowContractRegistered>
where
    C: SagaWorkflowContract,
{
    /// Attaches a durable terminal resolver for contract `C` backed by `journal`.
    pub fn attach_durable_resolver<J: TerminalResolverJournal>(
        self,
        responder: &'static str,
        journal: Arc<J>,
    ) -> Result<WorkflowSetup<'a, C, WorkflowResolverAttached>, SagaBusSetupError> {
        self.bus
            .attach_durable_terminal_resolver_for_contract::<C, J>(responder, journal)?;
        Ok(WorkflowSetup {
            bus: self.bus,
            _contract: std::marker::PhantomData,
            _state: std::marker::PhantomData,
        })
    }

    /// Attaches an in-memory terminal resolver for contract `C`.
    pub fn attach_in_memory_resolver(
        self,
        responder: &'static str,
    ) -> Result<WorkflowSetup<'a, C, WorkflowResolverAttached>, SagaBusSetupError> {
        self.bus
            .attach_terminal_resolver_for_contract::<C>(responder)?;
        Ok(WorkflowSetup {
            bus: self.bus,
            _contract: std::marker::PhantomData,
            _state: std::marker::PhantomData,
        })
    }
}

impl<'a, C> WorkflowSetup<'a, C, WorkflowResolverAttached>
where
    C: SagaWorkflowContract,
{
    /// Returns a reference to the underlying choreography bus.
    #[must_use]
    pub fn bus(&self) -> &SagaChoreographyBus {
        self.bus
    }

    /// Starts a fluent builder to attach the bus, spawn a sync actor, and bind its routes.
    pub fn spawn_sync<A>(&self, actor: A) -> crate::binding::SyncSpawnBuilder<'_, A>
    where
        A: icanact_core::local_sync::SyncActor + crate::HasSagaParticipantSupport + Send + 'static,
    {
        self.bus.spawn_sync(actor)
    }

    /// Starts a fluent builder to attach the bus, spawn an async actor, and bind its routes.
    pub fn spawn_async<A>(&self, actor: A) -> crate::binding::AsyncSpawnBuilder<'_, A>
    where
        A: icanact_core::local_async::AsyncActor
            + crate::HasSagaParticipantSupport
            + Send
            + 'static,
    {
        self.bus.spawn_async(actor)
    }

    /// Recovers one declared step of contract `C` and publishes its pending events.
    ///
    /// Attach `support` to this setup's bus and bind the participants before calling.
    /// Check the result before activating the resolver.
    pub fn recover_and_publish_step<S>(
        &self,
        support: &mut crate::SagaParticipantSupport<S>,
        step_name: &str,
    ) -> Result<usize, crate::durability::RecoveryCollectionError>
    where
        S: crate::ParticipantStore,
    {
        self.recover_and_publish_participant(support, &[(step_name, C::saga_type())])
    }

    /// Recovers a participant shared by several workflows and publishes its pending events.
    ///
    /// Each registration is `(step_name, saga_type)` and must name a step in a
    /// contract registered on this bus. For a single registration of contract `C`,
    /// prefer [`Self::recover_and_publish_step`]. Attach `support` to this setup's bus
    /// and bind the participants before calling. Check the result before activating
    /// the resolvers.
    pub fn recover_and_publish_participant<S>(
        &self,
        support: &mut crate::SagaParticipantSupport<S>,
        registrations: &[(&str, &str)],
    ) -> Result<usize, crate::durability::RecoveryCollectionError>
    where
        S: crate::ParticipantStore,
    {
        use crate::durability::RecoveryCollectionError;

        let bus = support
            .bus
            .as_ref()
            .ok_or(RecoveryCollectionError::BusNotAttached)?;
        if !self.bus.same_bus(bus) {
            return Err(RecoveryCollectionError::BusMismatch);
        }
        {
            let state = self.bus.read_state();
            for &(step_name, saga_type) in registrations {
                if !state
                    .workflow_contracts_by_saga_type
                    .get(saga_type)
                    .is_some_and(|contract| contract.declared_steps.contains(step_name))
                {
                    return Err(RecoveryCollectionError::InvalidRegistration {
                        step_name: step_name.into(),
                        saga_type: saga_type.into(),
                    });
                }
            }
        }
        crate::durability::recover_and_publish_participant_startup(support, registrations)
    }

    /// Completes recovery activation for contract `C`'s attached terminal resolver.
    pub fn activate(self) -> Result<(), SagaBusSetupError> {
        self.bus
            .activate_terminal_resolver_recovery_for_contract::<C>()
    }
}

impl SagaChoreographyBus {
    /// Creates a bus configured from environment variables via [`SagaBusConfig::from_env`].
    pub fn new() -> Self {
        Self::with_config(SagaBusConfig::from_env())
    }

    /// Returns `true` when `self` and `other` share the exact same underlying bus instance.
    pub(crate) fn same_bus(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    /// Registers `C`'s workflow contract and begins the typestate startup coordinator.
    pub fn workflow<C: SagaWorkflowContract>(
        &self,
    ) -> Result<WorkflowSetup<'_, C, WorkflowContractRegistered>, SagaBusSetupError> {
        self.register_workflow_contract_provider::<C>()?;
        Ok(WorkflowSetup {
            bus: self,
            _contract: std::marker::PhantomData,
            _state: std::marker::PhantomData,
        })
    }

    /// Creates a bus configured by `config`.
    pub fn with_config(config: SagaBusConfig) -> Self {
        assert!(
            config.admission_capacity > 0,
            "admission capacity must be nonzero"
        );
        assert!(
            config.terminal_retention_limit > 0,
            "terminal retention limit must be nonzero"
        );
        assert!(
            !config.watchdog_tick_interval.is_zero(),
            "watchdog tick interval must be nonzero"
        );
        assert!(
            config.terminal_latch_retention > 0,
            "terminal latch retention must be nonzero"
        );
        assert!(!config.waiter_ttl.is_zero(), "waiter TTL must be nonzero");
        assert!(
            config.resolver_mailbox_capacity > 0,
            "resolver mailbox capacity must be nonzero"
        );
        assert!(
            config.waiter_capacity > 0,
            "waiter capacity must be nonzero"
        );
        let release = Arc::new(ReleaseLatch::default());
        let waiter_ttl = config.waiter_ttl;
        let waiter_capacity = config.waiter_capacity;
        Self {
            inner: Arc::new(BusInner {
                config,
                bus: FirehosePubSub::new(),
                state: Arc::new(RwLock::new(BusState::default())),
                pending_run_replies: Mutex::new(PendingRunWaiters::new(
                    waiter_capacity,
                    waiter_ttl,
                )),
                watchdog: Arc::new((Mutex::new(WatchdogControl::default()), Condvar::new())),
                watchdog_started: AtomicBool::new(false),
                watchdog_handle: Mutex::new(None),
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
    fn lock_run_waiters(&self) -> std::sync::MutexGuard<'_, PendingRunWaiters> {
        self.inner
            .pending_run_replies
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn wake_watchdog(&self) {
        wake_watchdog_control(&self.inner.watchdog);
    }

    fn start_watchdog(&self) -> Result<(), SagaBusSetupError> {
        if self.inner.watchdog_started.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut handle_slot = self
            .inner
            .watchdog_handle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if handle_slot.is_some() {
            return Ok(());
        }
        let weak = Arc::downgrade(&self.inner);
        let control = Arc::clone(&self.inner.watchdog);
        let tick_interval = self.inner.config.watchdog_tick_interval;
        match thread::Builder::new()
            .name("saga-terminal-watchdog".into())
            .spawn(move || {
                let (signal, wake) = &*control;
                let mut next_tick_at = checked_deadline(Instant::now(), tick_interval);
                loop {
                    let observed_epoch = {
                        let mut guard = signal
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        while !guard.stopped && !guard.active {
                            guard = wake
                                .wait(guard)
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            next_tick_at = checked_deadline(Instant::now(), tick_interval);
                        }
                        if guard.stopped {
                            break;
                        }
                        let now = Instant::now();
                        if now < next_tick_at {
                            let remaining = next_tick_at - now;
                            let (next_guard, _) = wake
                                .wait_timeout_while(guard, remaining, |s| !s.stopped)
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            guard = next_guard;
                            if guard.stopped {
                                break;
                            }
                            if Instant::now() < next_tick_at {
                                continue;
                            }
                        }
                        guard.work_epoch
                    };
                    let Some(inner) = weak.upgrade() else {
                        break;
                    };
                    let bus = SagaChoreographyBus { inner };
                    bus.sweep_waiters();
                    let has_waiters = !bus.lock_run_waiters().is_empty();
                    let refs: Vec<_> = {
                        let state = bus.read_state();
                        state
                            .runtimes
                            .values()
                            .filter(|r| {
                                r.gate.activated.load(Ordering::Acquire)
                                    && r.gate.is_alive()
                                    && !r.gate.is_detached()
                                    && r.gate.has_watchdog_work.load(Ordering::Acquire)
                            })
                            .map(|r| (r.resolver_ref.clone(), Arc::clone(&r.gate)))
                            .collect()
                    };
                    let has_work = has_waiters || !refs.is_empty();
                    for (resolver, gate) in refs {
                        if !gate.poll_pending.swap(true, Ordering::AcqRel)
                            && !resolver.tell(TerminalResolverTell::PollTimeouts)
                        {
                            gate.poll_pending.store(false, Ordering::Release);
                        }
                    }
                    // No strong bus owner, resolver or journal survives a wait.
                    drop(bus);
                    let mut guard = signal
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if guard.stopped {
                        break;
                    }
                    if !has_work && guard.work_epoch == observed_epoch {
                        guard.active = false;
                    }
                    next_tick_at = checked_deadline(Instant::now(), tick_interval);
                }
            }) {
            Ok(handle) => {
                *handle_slot = Some(handle);
                self.inner.watchdog_started.store(true, Ordering::Release);
                Ok(())
            }
            Err(error) => Err(SagaBusSetupError::WatchdogUnavailable(
                error.to_string().into_boxed_str(),
            )),
        }
    }

    /// Returns a waiter that observes actual release of this bus's actors and
    /// resources after its last public owner is dropped. See
    /// [`SagaBusReleaseWaiter::wait_timeout`].
    #[must_use = "call wait_timeout on the returned waiter to observe bus release"]
    pub fn release_waiter(&self) -> SagaBusReleaseWaiter {
        SagaBusReleaseWaiter {
            latch: Arc::clone(&self.inner.release),
        }
    }

    /// Validates `saga_type` and subscribes `f` to events published on that topic.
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

    /// Removes `sub`, releasing step ownership or detaching its resolver if applicable.
    pub fn unsubscribe(&self, sub: FirehoseSubscription) -> bool {
        let detached = {
            let mut state = self.write_state();
            if state.step_subscriptions.contains_key(&sub) {
                drop(state);
                return self.unsubscribe_workflow_step(sub);
            }
            let runtime_key = state.runtimes.iter().find_map(|(saga_type, runtime)| {
                (runtime.subscription == sub).then(|| saga_type.clone())
            });
            runtime_key
                .and_then(|saga_type| self.detach_runtime_locked(&mut state, saga_type.as_ref()))
        };
        if let Some((runtime, detach_guard)) = detached {
            return self.finish_detach(runtime, detach_guard);
        }
        self.inner.bus.unsubscribe(sub)
    }

    fn unsubscribe_workflow_step(&self, sub: FirehoseSubscription) -> bool {
        // Keep the route claimed until transport removal. Removing the callback
        // outside the state lock lets its captures safely reenter the bus on drop.
        let removed = self.inner.bus.unsubscribe(sub.clone());
        let mut state = self.write_state();
        if let Some(spec) = state.step_subscriptions.remove(&sub)
            && let Some(owners) = state.step_owners.get_mut(spec.saga_type.as_ref())
        {
            let owner = owners.remove(spec.step_name.as_ref());
            debug_assert_eq!(owner.as_ref(), Some(&sub));
            if owners.is_empty() {
                state.step_owners.remove(spec.saga_type.as_ref());
            }
        }
        removed
    }

    /// Best-effort publication that returns delivery stats without surfacing
    /// admission or shortfall errors. Prefer [`Self::publish_strict`].
    #[must_use]
    pub fn publish_best_effort(&self, event: SagaChoreographyEvent) -> PublishStats {
        self.publish_with_admission(event, PublishOrigin::External)
            .0
    }

    /// Publishes an authoritative event originating from the attached terminal
    /// resolver without re-enqueuing it into resolver ingress.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn publish_from_resolver(&self, event: SagaChoreographyEvent) -> PublishStats {
        let topic = event.context().saga_type.clone();
        self.fanout_with_resolver(topic.as_ref(), event, false, PublishOrigin::Resolver)
            .0
    }

    /// Publishes `event`; the second value is the rejection reason when
    /// admission, context validation, or wiring checks refuse publication.
    fn publish_with_admission(
        &self,
        event: SagaChoreographyEvent,
        origin: PublishOrigin,
    ) -> (PublishStats, Option<SagaBusPublishError>) {
        if origin.is_external_like()
            && let Err(reason) = validate_external_event_context(&event, origin)
        {
            return rejected_publication(event.context(), reason);
        }
        let mut start_snapshot = None;
        if let SagaChoreographyEvent::SagaStarted { context, .. } = &event {
            let snapshot = self.start_configuration(context);
            let gate = snapshot.resolver.as_ref().map(|(_, gate)| gate);
            let admission = match gate {
                Some(gate) => {
                    if snapshot.violation.is_some() {
                        gate.check_start_admissible(context, snapshot.step_count)
                            .map(|()| false)
                    } else {
                        gate.admit_start(&event, context, snapshot.step_count)
                    }
                }
                None if snapshot.detached => Err(Refusal {
                    reason: format!(
                        "terminal resolver is detached; saga_type={}",
                        context.saga_type
                    )
                    .into(),
                    reject_run_waiter: true,
                }),
                None => Ok(false),
            };
            let became_active = match admission {
                Ok(became_active) => became_active,
                Err(refusal) => {
                    if refusal.reject_run_waiter {
                        self.reject_terminal_reply_for_run(
                            context,
                            SagaReplyError::StartRejected {
                                reason: refusal.reason.clone(),
                            },
                        );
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
            };
            if became_active {
                self.wake_watchdog();
            }
            if let Some(reason) = snapshot.violation {
                self.reject_terminal_reply_for_run(
                    context,
                    SagaReplyError::StartRejected {
                        reason: reason.clone().into(),
                    },
                );
                return (
                    PublishStats::default(),
                    Some(SagaBusPublishError::AdmissionRejected {
                        saga_id: context.saga_id,
                        saga_type: context.saga_type.clone(),
                        reason: reason.into(),
                    }),
                );
            }
            start_snapshot = Some(snapshot);
        }
        let topic = event.context().saga_type.clone();
        self.fanout_with_snapshot(topic.as_ref(), event, true, origin, start_snapshot)
    }

    /// Publishes `event` with admission enforcement and returns delivery statistics or an error
    /// on rejection or delivery shortfall.
    #[must_use = "handle admission rejection and delivery shortfall errors from strict publish"]
    pub fn publish_strict(
        &self,
        event: SagaChoreographyEvent,
    ) -> Result<PublishStats, SagaBusPublishError> {
        let (stats, error) = self.publish_with_admission(event, PublishOrigin::External);
        match error {
            Some(error) => Err(error),
            None => Ok(stats),
        }
    }

    /// Crate-internal publication path for participant startup
    /// recovery events, allowing pre-activation replay of persisted
    /// resolver-authored `CompensationRequested` events without relaxing
    /// external `publish_strict` authority checks.
    pub(crate) fn publish_participant_recovery(
        &self,
        event: SagaChoreographyEvent,
    ) -> Result<PublishStats, SagaBusPublishError> {
        let (stats, error) = self.publish_with_admission(event, PublishOrigin::ParticipantRecovery);
        match error {
            Some(error) => Err(error),
            None => Ok(stats),
        }
    }

    pub(crate) fn has_resolver_authority(&self, saga_type: &str) -> bool {
        let state = self.read_state();
        state.runtimes.contains_key(saga_type)
            || state.detached.contains(saga_type)
            || state
                .workflow_contracts_by_saga_type
                .contains_key(saga_type)
            || state.step_owners.contains_key(saga_type)
    }

    fn gate(&self, saga_type: &str) -> Option<Arc<ResolverGate>> {
        self.read_state()
            .runtimes
            .get(saga_type)
            .map(|r| Arc::clone(&r.gate))
    }

    pub(crate) fn recovery_in_progress(&self, saga_type: &str) -> bool {
        self.gate(saga_type)
            .is_some_and(|gate| !gate.activated.load(Ordering::Acquire))
    }

    pub(crate) fn check_forward_step(
        &self,
        context: &SagaContext,
        check: ForwardCheck,
    ) -> Result<ForwardStatus, Box<str>> {
        self.execution_gate(context)?
            .map_or(Ok(ForwardStatus::Allowed), |gate| {
                gate.check_forward(context, check)
            })
    }

    pub(crate) fn check_compensation_step(&self, context: &SagaContext) -> Result<(), Box<str>> {
        self.execution_gate(context)?
            .map_or(Ok(()), |gate| gate.check_compensation(context))
    }

    fn execution_gate(&self, context: &SagaContext) -> Result<Option<Arc<ResolverGate>>, Box<str>> {
        let state = self.read_state();
        let saga_type = context.saga_type();
        if let Some(runtime) = state.runtimes.get(saga_type) {
            return Ok(Some(Arc::clone(&runtime.gate)));
        }
        if state.detached.contains(saga_type) {
            return Err("terminal resolver detached before execution".into());
        }
        if state
            .workflow_contracts_by_saga_type
            .contains_key(saga_type)
            || state.step_owners.contains_key(saga_type)
        {
            return Err("workflow requires an attached terminal resolver".into());
        }
        Ok(None)
    }

    fn broadcast_without_resolver_ingress(&self, event: SagaChoreographyEvent) -> PublishStats {
        let saga_type = event.context().saga_type.clone();
        let publication = Publication {
            event,
            delivered_steps: Mutex::default(),
        };
        publish_checked_unwind_safe(&self.inner.bus, saga_type.as_ref(), &publication)
    }

    fn fanout_with_resolver(
        &self,
        topic: &str,
        event: SagaChoreographyEvent,
        include_resolver: bool,
        origin: PublishOrigin,
    ) -> (PublishStats, Option<SagaBusPublishError>) {
        self.fanout_with_snapshot(topic, event, include_resolver, origin, None)
    }

    fn fanout_with_snapshot(
        &self,
        topic: &str,
        event: SagaChoreographyEvent,
        include_resolver: bool,
        origin: PublishOrigin,
        start_snapshot: Option<StartConfiguration>,
    ) -> (PublishStats, Option<SagaBusPublishError>) {
        let context = event.context().clone();
        let is_start = matches!(&event, SagaChoreographyEvent::SagaStarted { .. });
        let (contract, resolver) = match start_snapshot {
            Some(snapshot) => (snapshot.contract, snapshot.resolver),
            None => {
                let state = self.read_state();
                let saga_type = context.saga_type.as_ref();
                let runtime = state.runtimes.get(saga_type);
                let contract = state.workflow_contracts_by_saga_type.get(saga_type);
                if origin.is_external_like() && runtime.is_none() {
                    if state.detached.contains(saga_type) {
                        return rejected_publication(
                            &context,
                            "terminal resolver is detached".into(),
                        );
                    }
                    if contract.is_some() || state.step_owners.contains_key(saga_type) {
                        return rejected_publication(
                            &context,
                            "workflow requires an attached terminal resolver".into(),
                        );
                    }
                }
                let resolver = runtime
                    .filter(|_| include_resolver)
                    .map(|r| (r.resolver_ref.clone(), Arc::clone(&r.gate)));
                (contract.cloned(), resolver)
            }
        };
        if origin.is_external_like()
            && matches!(
                event,
                SagaChoreographyEvent::SagaCompleted { .. }
                    | SagaChoreographyEvent::SagaFailed { .. }
            )
        {
            return rejected_publication(
                &context,
                "ordinary terminal event requires terminal resolver authority".into(),
            );
        }
        let undeclared_effect = if origin.is_external_like()
            && let Some(contract) = &contract
            && !contract.declared_steps.contains(context.step_name.as_ref())
        {
            match classify_step_progress(&event) {
                Some(StepProgress::Clean) => {
                    return rejected_publication(
                        &context,
                        format!(
                            "step `{}` is undeclared in the workflow contract",
                            context.step_name
                        )
                        .into(),
                    );
                }
                Some(StepProgress::Effect) => true,
                None => false,
            }
        } else {
            false
        };
        let mut admission = if origin.is_external_like()
            && !is_start
            && let Some((_, gate)) = &resolver
        {
            let recovered_request =
                matches!(&event, SagaChoreographyEvent::CompensationRequested { .. });
            if recovered_request
                && (origin != PublishOrigin::ParticipantRecovery
                    || gate.activated.load(Ordering::Acquire))
            {
                return rejected_publication(
                    &context,
                    "compensation request requires terminal resolver authority".into(),
                );
            }
            match gate.admit_non_start(&event, undeclared_effect) {
                Ok(PublicationAdmission::Fanout) if recovered_request => {
                    PublicationAdmission::ResolverOnly(IngressKind::Progress)
                }
                Ok(admission) => admission,
                Err(reason) => return rejected_publication(&context, reason),
            }
        } else {
            PublicationAdmission::Fanout
        };
        if matches!(admission, PublicationAdmission::Ignore) {
            return (PublishStats::default(), None);
        }
        if origin == PublishOrigin::Resolver
            && let SagaChoreographyEvent::CompensationRequested {
                steps_to_compensate,
                ..
            } = &event
            && let Some(head) = steps_to_compensate.first()
            && let Some(gate) = self.gate(context.saga_type())
        {
            gate.release_rollback_head(&context, head);
        }
        // A managed quarantine is confirmed by resolver ingress. Whoever raised
        // it may notify participants, but only the resolver can settle its waiter.
        if origin == PublishOrigin::Resolver
            && let Some(outcome) = event.terminal_outcome()
            && !self.store_terminal_outcome(&context, outcome)
        {
            return (PublishStats::default(), None);
        }
        let ticket = match resolver.as_ref() {
            Some((resolver, gate)) => {
                match gate.reserve_ingress(
                    Arc::downgrade(&self.inner),
                    resolver,
                    &context,
                    !undeclared_effect && matches!(event, SagaChoreographyEvent::StepFailed { .. }),
                ) {
                    Ok(ticket) => {
                        if is_start {
                            gate.mark_start_fanout(&context);
                        }
                        // Decide in ticket order, including a failure whose fanout
                        // has started but whose resolver message is still buffered.
                        if matches!(admission, PublicationAdmission::Fanout)
                            && matches!(event, SagaChoreographyEvent::StepCompleted { .. })
                            && let Some(contract) = &contract
                        {
                            admission = gate.route_completion(
                                &context,
                                contract.steps,
                                ticket.follows_failure,
                            );
                        }
                        Some(ticket)
                    }
                    Err(()) => {
                        let reason = "terminal resolver ingress inflight limit reached; reconciliation required";
                        self.fence_and_broadcast_delivery(&context, reason.into(), false);
                        gate.fence_ingress(&context);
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
        // The ordered ticket carries the evidence once. Eligibility for participant
        // delivery is rechecked by the actor after activation, including when
        // activation overtakes a buffered ticket.
        if let PublicationAdmission::ResolverOnly(kind) = admission {
            let ticket = ticket.expect("evidence-only admission requires resolver ingress");
            let delivered = match ticket.deliver(ResolverIngress {
                event,
                delivered_steps: HashSet::new(),
                kind,
            }) {
                IngressDelivery::Enqueued | IngressDelivery::Buffered => 1,
                IngressDelivery::DroppedAndFenced => 0,
            };
            let error = (delivered == 0).then_some(SagaBusPublishError::PartialDelivery {
                saga_id: context.saga_id,
                saga_type: context.saga_type,
                step_name: context.step_name,
                attempted: 1,
                delivered,
            });
            return (
                PublishStats {
                    attempted: 1,
                    delivered,
                },
                error,
            );
        }
        self.deliver_admitted(
            topic,
            event,
            contract,
            ticket,
            origin.is_external_like(),
            None,
        )
    }

    /// Participant delivery uses the same receipts and shortfall handling for
    /// live events and for triggers released by the resolver at activation.
    fn deliver_admitted(
        &self,
        topic: &str,
        event: SagaChoreographyEvent,
        contract: Option<Arc<WorkflowContractState>>,
        ticket: Option<IngressTicket<'_>>,
        external: bool,
        recovering: Option<&mut TerminalResolver>,
    ) -> (PublishStats, Option<SagaBusPublishError>) {
        let context = event.context().clone();
        let publication = Publication {
            event,
            delivered_steps: Mutex::default(),
        };
        let mut stats =
            match publish_checked_result_unwind_safe(&self.inner.bus, topic, &publication) {
                UnwindSafePublish::Ok(stats) => stats,
                UnwindSafePublish::InvalidTopic(error) => {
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
                UnwindSafePublish::Panicked(_message) => {
                    if let Some(ticket) = ticket {
                        ticket
                            .abandon("subscriber panicked during fanout; reconciliation required");
                    } else {
                        self.fence_and_broadcast_delivery(
                            &context,
                            "subscriber panicked during fanout; reconciliation required".into(),
                            false,
                        );
                    }
                    let receipt = publication
                        .delivered_steps
                        .into_inner()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    return (
                        PublishStats {
                            attempted: receipt.attempted,
                            delivered: receipt.delivered,
                        },
                        Some(SagaBusPublishError::PartialDelivery {
                            saga_id: context.saga_id,
                            saga_type: context.saga_type,
                            step_name: context.step_name,
                            attempted: receipt.attempted,
                            delivered: receipt.delivered,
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
            let event = &publication.event;
            let satisfies_workflow = || {
                crate::workflow_contract::workflow_satisfiable_with(
                    contract.steps,
                    contract.policy.success_criteria(),
                    |step| receipt.steps.contains(step),
                )
            };
            let shortfall = receipt.overflowed
                || match event {
                    SagaChoreographyEvent::SagaStarted { .. }
                    | SagaChoreographyEvent::StepCompleted { .. } => !satisfies_workflow(),
                    SagaChoreographyEvent::CompensationRequested {
                        steps_to_compensate,
                        ..
                    } => steps_to_compensate
                        .first()
                        .is_some_and(|owner| !receipt.steps.contains(owner.as_ref())),
                    _ if event.is_terminal() => false,
                    _ => external && ticket.is_none() && !satisfies_workflow(),
                };
            if shortfall {
                // Snapshot owner delivery before resolver ingress. Both the terminal
                // reason and the strict error must describe that same instant.
                let failure = contract.delivery_shortfall(event, &receipt);
                if event.is_terminal() {
                    tracing::error!(
                        target: "core::saga",
                        event = "terminal_event_delivery_overflow",
                        error = %failure,
                    );
                } else {
                    self.publish_delivery_quarantine(&context, failure.to_string());
                }
                error = Some(failure);
            }
        }
        if let Some(resolver) = recovering {
            resolver.record_recovered_delivery(&publication.event, &receipt.steps);
        }
        if let Some(ticket) = ticket {
            let delivery = if receipt.resolver_selected {
                ticket.deliver(ResolverIngress {
                    event: publication.event,
                    delivered_steps: receipt.steps,
                    kind: IngressKind::Progress,
                })
            } else {
                ticket.abandon("terminal resolver was not selected during fanout")
            };
            match delivery {
                IngressDelivery::Enqueued | IngressDelivery::Buffered => {
                    if let Some(count) = stats.delivered.checked_add(1) {
                        stats.delivered = count;
                    } else {
                        self.fence_and_broadcast_delivery(
                            &context,
                            "terminal resolver delivery count overflow".into(),
                            false,
                        );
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
                IngressDelivery::DroppedAndFenced => {
                    // Already fenced and broadcast exactly once by IngressTicket.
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
        }
        (stats, error)
    }

    /// Validates and registers the workflow contract provided by `C`.
    /// Re-registration requires the same first step and effective terminal policy.
    /// The policy must also match any resolver already attached to this saga type.
    pub fn register_workflow_contract_provider<C: SagaWorkflowContract>(
        &self,
    ) -> Result<(), SagaBusSetupError> {
        let policy = C::effective_terminal_policy();
        validate_workflow_contract(C::saga_type(), C::first_step(), C::steps(), &policy)?;

        let mut declared_steps: HashSet<Box<str>> = HashSet::new();
        let mut contract_steps_by_name: HashMap<&'static str, &SagaWorkflowStepContract> =
            HashMap::with_capacity(C::steps().len());
        for step in C::steps() {
            declared_steps.insert(step.step_name.into());
            contract_steps_by_name.insert(step.step_name, step);
        }
        let mut state = self.write_state();
        if let Some(registered) = state.workflow_contracts_by_saga_type.get(C::saga_type()) {
            if registered.first_step.as_ref() == C::first_step() && registered.policy == policy {
                return Ok(());
            }
            return Err(SagaBusSetupError::ConflictingPolicy {
                saga_type: C::saga_type().into(),
                detail:
                    "workflow contract conflicts with the registered first step or terminal policy"
                        .into(),
            });
        }
        if let Some(runtime) = state.runtimes.get(C::saga_type())
            && runtime.policy != policy
        {
            return Err(SagaBusSetupError::ConflictingPolicy {
                saga_type: C::saga_type().into(),
                detail: "workflow contract terminal policy does not match attached terminal resolver policy"
                    .into(),
            });
        }
        let mut unknown: Vec<_> = state
            .step_subscriptions
            .values()
            .filter(|spec| {
                spec.saga_type.as_ref() == C::saga_type()
                    && !declared_steps.contains(spec.step_name.as_ref())
            })
            .map(|spec| spec.step_name.as_ref())
            .collect();
        unknown.sort_unstable();
        unknown.dedup();
        if !unknown.is_empty() {
            return Err(SagaBusSetupError::UnknownBoundSteps {
                saga_type: C::saga_type().into(),
                unknown_steps: unknown.join(",").into_boxed_str(),
            });
        }
        for spec in state.step_subscriptions.values() {
            if spec.saga_type.as_ref() != C::saga_type() {
                continue;
            }
            if let Some(actual) = spec.depends_on
                && let Some(contract_step) = contract_steps_by_name.get(spec.step_name.as_ref())
                && actual != contract_step.depends_on
            {
                return Err(SagaBusSetupError::StepDependencyMismatch {
                    saga_type: C::saga_type().into(),
                    step_name: spec.step_name.clone(),
                    participant_id: spec
                        .participant_id
                        .clone()
                        .unwrap_or_else(|| contract_step.participant_id.into()),
                    expected: contract_step.depends_on,
                    actual,
                });
            }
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

        state.workflow_contracts_by_saga_type.insert(
            C::saga_type().into(),
            Arc::new(WorkflowContractState {
                first_step: C::first_step().into(),
                declared_steps,
                steps: C::steps(),
                policy,
            }),
        );

        Ok(())
    }

    /// Subscribes the exclusive owner of a workflow step for this saga type.
    /// Only successful receipts from workflow-step owners satisfy the workflow DAG.
    pub fn subscribe_workflow_step_fn<F>(
        &self,
        saga_type: &str,
        step_name: &str,
        f: F,
    ) -> Result<FirehoseSubscription, SagaBusSetupError>
    where
        F: Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static,
    {
        self.subscribe_workflow_step_with_contract_fn(saga_type, step_name, None, None, f)
    }

    fn validate_workflow_route_locked(
        state: &BusState,
        saga_type: &str,
        step_name: &str,
        participant_id: Option<&str>,
        depends_on: Option<DependencySpec>,
    ) -> Result<(), SagaBusSetupError> {
        if saga_type.is_empty() || step_name.is_empty() {
            return Err(SagaBusSetupError::InvalidTopic(
                "saga_type and step_name must be non-empty".into(),
            ));
        }
        crate::workflow_contract::validate_saga_topic(saga_type)
            .map_err(|reason| SagaBusSetupError::InvalidTopic(reason.into()))?;
        if let Some(contract) = state.workflow_contracts_by_saga_type.get(saga_type) {
            let Some(contract_step) = contract.steps.iter().find(|s| s.step_name == step_name)
            else {
                return Err(SagaBusSetupError::UndeclaredWorkflowStep {
                    saga_type: saga_type.into(),
                    step_name: step_name.into(),
                });
            };
            if let Some(actual) = depends_on
                && actual != contract_step.depends_on
            {
                return Err(SagaBusSetupError::StepDependencyMismatch {
                    saga_type: saga_type.into(),
                    step_name: step_name.into(),
                    participant_id: participant_id
                        .unwrap_or(contract_step.participant_id)
                        .into(),
                    expected: contract_step.depends_on,
                    actual,
                });
            }
        }
        Ok(())
    }

    pub(crate) fn validate_workflow_route(
        &self,
        saga_type: &str,
        step_name: &str,
        participant_id: Option<&str>,
        depends_on: Option<DependencySpec>,
    ) -> Result<(), SagaBusSetupError> {
        let state = self.read_state();
        Self::validate_workflow_route_locked(
            &state,
            saga_type,
            step_name,
            participant_id,
            depends_on,
        )
    }

    /// Starts a fluent builder to attach this bus, spawn a sync actor, and bind its routes.
    pub fn spawn_sync<A>(&self, actor: A) -> crate::binding::SyncSpawnBuilder<'_, A>
    where
        A: icanact_core::local_sync::SyncActor + crate::HasSagaParticipantSupport + Send + 'static,
    {
        crate::binding::SyncSpawnBuilder::new(self, actor)
    }

    /// Starts a fluent builder to attach this bus, spawn an async actor, and bind its routes.
    pub fn spawn_async<A>(&self, actor: A) -> crate::binding::AsyncSpawnBuilder<'_, A>
    where
        A: icanact_core::local_async::AsyncActor
            + crate::HasSagaParticipantSupport
            + Send
            + 'static,
    {
        crate::binding::AsyncSpawnBuilder::new(self, actor)
    }

    /// Starts a fluent builder to bind routes for a pre-spawned sync actor ref.
    pub fn bind_sync<'a, A>(
        &'a self,
        actor_ref: &'a icanact_core::local_sync::SyncActorRef<A>,
    ) -> crate::binding::SyncBindBuilder<'a, A>
    where
        A: icanact_core::local_sync::SyncActor + Send + 'static,
    {
        crate::binding::SyncBindBuilder::new(self, actor_ref)
    }

    /// Starts a fluent builder to bind routes for a pre-spawned async actor ref.
    pub fn bind_async<'a, A>(
        &'a self,
        actor_ref: &'a icanact_core::local_async::AsyncActorRef<A>,
    ) -> crate::binding::AsyncBindBuilder<'a, A>
    where
        A: icanact_core::local_async::AsyncActor + Send + 'static,
    {
        crate::binding::AsyncBindBuilder::new(self, actor_ref)
    }

    /// Subscribes the exclusive owner of a workflow step with optional participant metadata
    /// and dependency declaration validated against the registered contract.
    pub fn subscribe_workflow_step_with_contract_fn<F>(
        &self,
        saga_type: &str,
        step_name: &str,
        participant_id: Option<&str>,
        depends_on: Option<DependencySpec>,
        f: F,
    ) -> Result<FirehoseSubscription, SagaBusSetupError>
    where
        F: Fn(&SagaChoreographyEvent) -> bool + Send + Sync + 'static,
    {
        let mut state = self.write_state();
        Self::validate_workflow_route_locked(
            &state,
            saga_type,
            step_name,
            participant_id,
            depends_on,
        )?;
        if state
            .step_owners
            .get(saga_type)
            .is_some_and(|owners| owners.contains_key(step_name))
        {
            return Err(SagaBusSetupError::WorkflowStepAlreadyBound {
                saga_type: saga_type.into(),
                step_name: step_name.into(),
            });
        }
        let role_name: Arc<str> = Arc::from(step_name);
        let sub = self
            .inner
            .bus
            .subscribe_checked_fn(saga_type, move |publication| {
                let delivered = f(&publication.event);
                publication
                    .delivered_steps
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .record(&role_name, delivered);
                delivered
            })
            .map_err(|e| SagaBusSetupError::InvalidSubscription(e.to_string().into_boxed_str()))?;
        let saga_type_key: Box<str> = saga_type.into();
        let step_name_key: Box<str> = step_name.into();
        state
            .step_owners
            .entry(saga_type_key.clone())
            .or_default()
            .insert(step_name_key.clone(), sub.clone());
        state.step_subscriptions.insert(
            sub.clone(),
            BoundStepSpec {
                saga_type: saga_type_key,
                step_name: step_name_key,
                participant_id: participant_id.map(Box::from),
                depends_on,
            },
        );
        Ok(sub)
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn publish_to_saga_type(
        &self,
        saga_type: &str,
        event: SagaChoreographyEvent,
    ) -> PublishStats {
        if saga_type == event.context().saga_type.as_ref() {
            self.publish_best_effort(event)
        } else {
            PublishStats::default()
        }
    }

    /// Registers a run-scoped terminal reply waiter. If the run already has a
    /// recorded terminal outcome, `reply` is completed immediately.
    #[must_use = "handle waiter registration failures such as duplicate waiter, full registry, or unavailable watchdog"]
    pub fn register_terminal_reply_for_run(
        &self,
        context: &SagaContext,
        reply: SagaReplyToHandle,
    ) -> Result<(), SagaBusPublishError> {
        let key = RunKey::of(context);
        // Fast path: reply immediately if already completed or consumed quarantine without starting watchdog.
        {
            let state = self.read_state();
            if let Some(resolved) = state.record_reply(&key) {
                drop(state);
                let _ = reply.reply(Ok(resolved));
                return Ok(());
            }
            if state.is_consumed_quarantine(&key) {
                drop(state);
                let reason = "terminal reply already consumed for quarantined saga run";
                let _ = reply.reply(Err(SagaReplyError::Closed(reason.into())));
                return Err(SagaBusPublishError::AdmissionRejected {
                    saga_id: context.saga_id,
                    saga_type: context.saga_type.clone(),
                    reason: reason.into(),
                });
            }
        }
        if let Err(error) = self.start_watchdog() {
            let message = error.to_string();
            let _ = reply.reply(Err(SagaReplyError::Closed(message.clone().into())));
            return Err(SagaBusPublishError::WatchdogUnavailable(
                message.into_boxed_str(),
            ));
        }
        let outcome = {
            let state = self.read_state();
            if let Some(resolved) = state.record_reply(&key) {
                drop(state);
                let _ = reply.reply(Ok(resolved));
                return Ok(());
            }
            if state.is_consumed_quarantine(&key) {
                drop(state);
                let reason = "terminal reply already consumed for quarantined saga run";
                let _ = reply.reply(Err(SagaReplyError::Closed(reason.into())));
                return Err(SagaBusPublishError::AdmissionRejected {
                    saga_id: context.saga_id,
                    saga_type: context.saga_type.clone(),
                    reason: reason.into(),
                });
            }
            self.lock_run_waiters().register(key, reply)
        };
        match outcome {
            Ok((was_empty, expired)) => {
                for waiter in expired {
                    let _ = waiter.reply(Err(SagaReplyError::Expired));
                }
                if was_empty {
                    self.wake_watchdog();
                }
                Ok(())
            }
            Err(RegisterRunWaiterError::Duplicate(reply, expired)) => {
                for waiter in expired {
                    let _ = waiter.reply(Err(SagaReplyError::Expired));
                }
                let _ = reply.reply(Err(SagaReplyError::Closed(
                    "terminal reply already registered for saga run".into(),
                )));
                Err(SagaBusPublishError::DuplicateWaiter)
            }
            Err(RegisterRunWaiterError::AtCapacity(reply, expired)) => {
                for waiter in expired {
                    let _ = waiter.reply(Err(SagaReplyError::Expired));
                }
                let _ = reply.reply(Err(SagaReplyError::Closed(
                    "terminal waiter registry full".into(),
                )));
                Err(SagaBusPublishError::WaiterRegistryFull)
            }
        }
    }
    fn sweep_waiters(&self) {
        let expired = self.lock_run_waiters().sweep_expired();
        for reply in expired {
            let _ = reply.reply(Err(SagaReplyError::Expired));
        }
    }
    /// Cancels only the waiter for this exact saga run.
    pub fn cancel_terminal_reply_for_run(&self, context: &SagaContext) -> bool {
        self.lock_run_waiters()
            .remove(&RunKey::of(context))
            .is_some()
    }

    #[cfg(test)]
    pub(crate) fn complete_terminal_reply_for_run(
        &self,
        context: &SagaContext,
        reply: SagaTerminalReply,
    ) -> bool {
        let (reply, waiter) = {
            let mut state = self.write_state();
            let Some(reply) =
                self.store_terminal_reply_locked(&mut state, RunKey::of(context), reply)
            else {
                return false;
            };
            let waiter = self.lock_run_waiters().remove(&RunKey::of(context));
            (reply, waiter)
        };
        waiter.is_some_and(|waiter| waiter.reply(Ok(reply)).is_ok())
    }

    pub(crate) fn reject_terminal_reply_for_run(
        &self,
        context: &SagaContext,
        error: SagaReplyError,
    ) -> bool {
        let reply = self.lock_run_waiters().remove(&RunKey::of(context));
        reply.is_some_and(|reply| reply.reply(Err(error)).is_ok())
    }

    pub(super) fn reject_pending_waiters_for_saga_type(&self, saga_type: &str, reason: &str) {
        let waiters = self.lock_run_waiters().drain_for_saga_type(saga_type);
        for waiter in waiters {
            let _ = waiter.reply(Err(SagaReplyError::Closed(reason.into())));
        }
    }

    /// Attaches an in-memory terminal resolver actor for `policy` with the given `responder` name.
    /// If a workflow contract is registered, its effective terminal policy must match.
    pub fn attach_terminal_resolver(
        &self,
        policy: TerminalPolicy,
        responder: &'static str,
    ) -> Result<(), SagaBusSetupError> {
        let limits = AdmissionLimits::with_capacity(self.inner.config.admission_capacity);
        self.attach_terminal_resolver_inner(policy, responder, None, limits)
    }

    fn detach_runtime_locked(
        &self,
        state: &mut BusState,
        saga_type: &str,
    ) -> Option<(TerminalResolverRuntime, DetachGuard)> {
        let runtime = state.runtimes.remove(saga_type)?;
        runtime.gate.mark_detached();
        runtime
            .gate
            .has_watchdog_work
            .store(false, Ordering::Release);
        let saga_type_owned: Box<str> = saga_type.into();
        state.detached.insert(saga_type_owned.clone());
        state.detaching_types.insert(saga_type_owned.clone());
        let guard = DetachGuard {
            state: Arc::clone(&self.inner.state),
            saga_type: saga_type_owned,
        };
        Some((runtime, guard))
    }

    fn finish_detach(&self, runtime: TerminalResolverRuntime, detach_guard: DetachGuard) -> bool {
        let TerminalResolverRuntime {
            gate,
            subscription,
            resolver_ref,
            handle,
            policy: _,
            responder: _,
        } = runtime;
        // Wait for any in-flight `admit_start` that acquired `admission` before
        // observing `detached == true` to finish before releasing `detach_guard`
        // (which unblocks reattachment on the same journal).
        let _barrier = gate
            .admission
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        drop(_barrier);
        let unsubscribed = self.inner.bus.unsubscribe(subscription);
        *gate
            .detach_guard
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(detach_guard);
        shutdown_resolver_handle(&handle);
        // Called from the resolver's own thread, shutdown returns while the actor
        // is still running; the actor then releases the guard when it drops.
        let detach_guard = if gate.is_alive() {
            None
        } else {
            gate.take_detach_guard()
        };
        drop(resolver_ref);
        drop(handle);
        drop(gate);
        drop(detach_guard);
        unsubscribed
    }

    /// Detaches the terminal resolver for `saga_type`: unsubscribes it and stops
    /// its actor (the shared watchdog idles). Returns `false` if none was attached. In-flight
    /// sagas of this type lose terminal resolution; their waiters are not
    /// resolved by detach. Concurrent attachments for the same `saga_type` or
    /// journal are refused until teardown finishes. New saga starts for this
    /// type fail closed until a replacement resolver is attached and, for
    /// durable resolvers, recovery is activated.
    pub fn detach_terminal_resolver(&self, saga_type: &str) -> bool {
        let detached = {
            let mut state = self.write_state();
            self.detach_runtime_locked(&mut state, saga_type)
        };
        let Some((runtime, detach_guard)) = detached else {
            return false;
        };
        let _ = self.finish_detach(runtime, detach_guard);
        true
    }

    /// Attaches a durable, journal-backed terminal resolver actor for `policy` and `journal`.
    /// If a workflow contract is registered, its effective terminal policy must match.
    pub fn attach_durable_terminal_resolver<J: TerminalResolverJournal>(
        &self,
        policy: TerminalPolicy,
        responder: &'static str,
        journal: Arc<J>,
    ) -> Result<(), SagaBusSetupError> {
        let limits = AdmissionLimits::with_capacity(self.inner.config.admission_capacity);
        self.attach_terminal_resolver_inner(policy, responder, Some(journal), limits)
    }

    fn attach_terminal_resolver_inner(
        &self,
        mut policy: TerminalPolicy,
        responder: &'static str,
        journal: Option<Arc<dyn TerminalResolverJournal>>,
        limits: AdmissionLimits,
    ) -> Result<(), SagaBusSetupError> {
        policy.validate_core()?;
        let saga_type_topic = policy.saga_type.clone();
        {
            let state = self.read_state();
            if state.detaching_types.contains(saga_type_topic.as_ref()) {
                return Err(SagaBusSetupError::ConflictingPolicy {
                    saga_type: saga_type_topic,
                    detail:
                        "terminal resolver is currently detaching; retry after detach completes"
                            .into(),
                });
            }
            if let Some(contract) = state
                .workflow_contracts_by_saga_type
                .get(saga_type_topic.as_ref())
            {
                if policy.workflow_steps().is_empty() {
                    policy = policy.try_with_workflow_steps(contract.steps)?;
                }
                if policy != contract.policy {
                    return Err(SagaBusSetupError::ConflictingPolicy {
                        saga_type: saga_type_topic,
                        detail:
                            "terminal policy does not match registered workflow contract policy"
                                .into(),
                    });
                }
            }
            policy.validate()?;
            if let Some(runtime) = state.runtimes.get(saga_type_topic.as_ref()) {
                if resolver_attachment_matches(runtime, &policy, responder, &journal) {
                    return Ok(());
                }
                return Err(SagaBusSetupError::ConflictingPolicy {
                    saga_type: saga_type_topic.clone(),
                    detail: "conflicting terminal resolver attachment".into(),
                });
            }
        }
        // Reserve the journal before any recovery I/O. The journal supplies
        // its identity outside both the bus state and lease registry locks.
        let journal_lease = match journal
            .as_deref()
            .map(|journal| JournalLease::claim(journal, &saga_type_topic))
            .transpose()
        {
            Ok(lease) => lease,
            Err(error) => {
                if self
                    .read_state()
                    .runtimes
                    .get(saga_type_topic.as_ref())
                    .is_some_and(|runtime| {
                        resolver_attachment_matches(runtime, &policy, responder, &journal)
                    })
                {
                    return Ok(());
                }
                return Err(error);
            }
        };
        let responder: Arc<str> = Arc::from(responder);
        let (resolver, recovery_events, admission, recovery_history) = match &journal {
            Some(journal) => {
                let high_water = journal.max_run_start_millis()?;
                SagaContext::observe_durable_high_water_millis(high_water).map_err(|error| {
                    SagaBusSetupError::JournalError(crate::TerminalResolverJournalError::Storage(
                        error.into(),
                    ))
                })?;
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
                            return Err(
                                crate::TerminalResolverJournalError::LookupCapacityExceeded {
                                    max_entries: row_budget,
                                },
                            );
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
                    return Err(SagaBusSetupError::JournalError(error));
                }
                // Load closed siblings only for IDs with unresolved evidence, so
                // old quarantines can fence successors without scanning cleanly
                // resolved IDs at attach.
                for saga_id in ids {
                    for row in journal.read_saga_for_type_bounded(
                        policy.saga_type.as_ref(),
                        saga_id,
                        row_budget,
                    )? {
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
                    SagaContext::observe_durable_high_water_millis(
                        entry.event.context().saga_started_at_millis,
                    )
                    .map_err(|error| {
                        SagaBusSetupError::JournalError(
                            crate::TerminalResolverJournalError::Storage(error.into()),
                        )
                    })?;
                    if entry.event.context().saga_type.as_ref() != policy.saga_type.as_ref() {
                        return Err(SagaBusSetupError::JournalError(
                            crate::TerminalResolverJournalError::Storage(
                                format!(
                                    "terminal resolver journal saga_type mismatch: expected={} actual={} sequence={}",
                                    policy.saga_type,
                                    entry.event.context().saga_type,
                                    entry.sequence
                                )
                                .into_boxed_str(),
                            ),
                        ));
                    }
                    events.push(entry.event);
                }
                // Streaming stores retain unresolved/quarantined IDs and their
                // bounded sibling history. Unrelated closed IDs stay unloaded.
                let mut admission = AdmissionIndex::from_events(limits, events.iter());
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
                let mut recovery_events = Vec::new();
                events.retain(|event| {
                    let context = event.context();
                    match admission.phase(context) {
                        Some(RunPhase::Completed | RunPhase::Failed) | None => false,
                        Some(RunPhase::Quarantined) => {
                            matches!(event, SagaChoreographyEvent::SagaQuarantined { .. })
                        }
                        Some(RunPhase::Active) if admission.has_admitted_start(context) => true,
                        Some(RunPhase::Active) => {
                            // Unresolved detail is never compacted. Missing admission
                            // requires one held fence, never replay as executable work.
                            admission.raise(
                                context.saga_id,
                                context.saga_started_at_millis,
                                RunPhase::Quarantined,
                            );
                            recovery_events.push(SagaChoreographyEvent::SagaQuarantined {
                                context: context.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                                reason:
                                    "unresolved history has no saga start; reconciliation required"
                                        .into(),
                                step: context.step_name.clone(),
                                participant_id: TERMINAL_RESOLVER_STEP.into(),
                            });
                            false
                        }
                    }
                });
                let mut resolver = TerminalResolver::with_latch_retention(
                    policy.clone(),
                    self.inner.config.terminal_latch_retention,
                );
                recovery_events.extend(resolver.restore_for_recovery(&events));
                for event in &events {
                    if let SagaChoreographyEvent::SagaStarted { context, .. } = event
                        && let Some(steps) = resolver.held_forward_steps_for_run(
                            context.saga_id,
                            context.saga_started_at_millis,
                        )
                    {
                        admission.hold_forward(context, steps);
                    }
                }
                recovery_events.retain(|output| {
                    if matches!(output, SagaChoreographyEvent::CompensationRequested { .. }) {
                        admission.stop_forward(output.context());
                        false
                    } else {
                        true
                    }
                });
                (resolver, recovery_events, admission, events)
            }
            None => (
                TerminalResolver::with_latch_retention(
                    policy.clone(),
                    self.inner.config.terminal_latch_retention,
                ),
                Vec::new(),
                AdmissionIndex::ephemeral(limits),
                Vec::new(),
            ),
        };
        let durable = journal.is_some();
        let has_watchdog_work = !durable && admission.has_watchdog_work();
        let quarantine_ledger = Arc::clone(&admission.quarantine_ledger);
        let gate = Arc::new(ResolverGate {
            saga_type: saga_type_topic.clone(),
            journal,
            mailbox_capacity: self.inner.config.resolver_mailbox_capacity,
            limits,
            journal_lease,
            _release: self.inner.release.guard(),
            activated: AtomicBool::new(!durable),
            recovery_finished: AtomicBool::new(!durable),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(has_watchdog_work),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&self.inner.watchdog),
            quarantine_ledger,
            admission: Mutex::new(admission),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
        });
        let mut resolver_actor = TerminalResolverActor {
            resolver,
            _release: self.inner.release.guard(),
            held_events: recovery_events,
            held_quarantine_replies: HashMap::new(),
            activated: !durable,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&self.inner),
            responder: Arc::clone(&responder),
            saga_type: saga_type_topic.clone(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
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
                mailbox_capacity: self.inner.config.resolver_mailbox_capacity,
                execution_group: Some(local_sync::ExecutionGroup {
                    group_id: TERMINAL_RESOLVER_EXECUTION_GROUP,
                    worker_hint: None,
                }),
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
            let detaching = state.detaching_types.contains(saga_type_topic.as_ref());
            let contract_mismatch = state
                .workflow_contracts_by_saga_type
                .get(saga_type_topic.as_ref())
                .is_some_and(|contract| runtime.policy != contract.policy);
            if detaching
                || contract_mismatch
                || state.runtimes.contains_key(saga_type_topic.as_ref())
            {
                Some((runtime, detaching, contract_mismatch))
            } else {
                state.detached.remove(saga_type_topic.as_ref());
                let wake = runtime.gate.has_watchdog_work.load(Ordering::Acquire);
                state.runtimes.insert(saga_type_topic.clone(), runtime);
                if wake {
                    self.wake_watchdog();
                }
                None
            }
        };
        if let Some((loser, detaching, contract_mismatch)) = loser {
            loser.gate.mark_detached();
            self.inner.bus.unsubscribe(loser.subscription);
            shutdown_resolver_handle(&loser.handle);
            if contract_mismatch {
                return Err(SagaBusSetupError::ConflictingPolicy {
                    saga_type: saga_type_topic,
                    detail: "terminal policy does not match registered workflow contract policy"
                        .into(),
                });
            }
            if detaching {
                return Err(SagaBusSetupError::ConflictingPolicy {
                    saga_type: saga_type_topic,
                    detail:
                        "terminal resolver is currently detaching; retry after detach completes"
                            .into(),
                });
            }
            let state = self.read_state();
            let winner = state
                .runtimes
                .get(saga_type_topic.as_ref())
                .ok_or_else(|| SagaBusSetupError::ConflictingPolicy {
                    saga_type: saga_type_topic.clone(),
                    detail: "terminal resolver detached during attachment".into(),
                })?;
            if resolver_attachment_matches(
                winner,
                &loser.policy,
                &loser.responder,
                &loser.gate.journal,
            ) {
                return Ok(());
            }
            return Err(SagaBusSetupError::ConflictingPolicy {
                saga_type: saga_type_topic,
                detail: "conflicting terminal resolver attachment".into(),
            });
        }
        Ok(())
    }

    /// Attaches an in-memory terminal resolver using `C::effective_terminal_policy`.
    pub fn attach_terminal_resolver_for_contract<C: SagaWorkflowContract>(
        &self,
        responder: &'static str,
    ) -> Result<(), SagaBusSetupError> {
        C::validate()?;
        self.attach_terminal_resolver(C::effective_terminal_policy(), responder)
    }

    /// Attaches a durable terminal resolver using `C::effective_terminal_policy` and `journal`.
    pub fn attach_durable_terminal_resolver_for_contract<
        C: SagaWorkflowContract,
        J: TerminalResolverJournal,
    >(
        &self,
        responder: &'static str,
        journal: Arc<J>,
    ) -> Result<(), SagaBusSetupError> {
        C::validate()?;
        self.attach_durable_terminal_resolver(C::effective_terminal_policy(), responder, journal)
    }

    /// Explicitly evicts a reconciled quarantine for the exact run identified by `context`
    /// from the attached `TerminalResolver`, `AdmissionIndex`, `QuarantineLedger`, and
    /// `BusState.terminals` so operator-reconciled runs do not permanently consume `max_ids`.
    ///
    /// On a durable resolver the quarantine is persisted first if it is not yet in the
    /// journal; if that append fails, nothing is evicted and an error is returned.
    /// Calls from a resolver callback return [`SagaBusSetupError::BlockingResolverOperation`].
    pub fn evict_reconciled_quarantine(
        &self,
        context: &SagaContext,
    ) -> Result<bool, SagaBusSetupError> {
        let saga_type = context.saga_type();
        let saga_id = context.saga_id();
        let saga_started_at_millis = context.saga_started_at_millis();
        let (resolver_ref, gate) = {
            let state = self.read_state();
            let runtime = state.runtimes.get(saga_type).ok_or_else(|| {
                SagaBusSetupError::ResolverNotAttached {
                    saga_type: saga_type.into(),
                }
            })?;
            (runtime.resolver_ref.clone(), Arc::clone(&runtime.gate))
        };
        if gate.is_detached() || !gate.is_alive() {
            return Err(SagaBusSetupError::ActivationFailed {
                saga_type: saga_type.into(),
                action: "eviction failed: resolver unavailable",
            });
        }
        if in_resolver_execution() {
            return Err(SagaBusSetupError::BlockingResolverOperation {
                saga_type: saga_type.into(),
                operation: "quarantine eviction",
            });
        }
        let signal = EvictionSignal::new();
        let ack = Arc::new(EvictionAck::new(Arc::clone(&signal)));
        if !resolver_ref.tell(TerminalResolverTell::EvictReconciledQuarantine {
            context: context.clone(),
            ack,
        }) {
            return Err(SagaBusSetupError::ActivationFailed {
                saga_type: saga_type.into(),
                action: "eviction failed",
            });
        }
        let evicted_actor = signal
            .wait()
            .ok_or_else(|| SagaBusSetupError::ActivationFailed {
                saga_type: saga_type.into(),
                action: "eviction refused (quarantine could not be persisted) or interrupted",
            })?;
        let key = RunKey::new(saga_type, saga_id, saga_started_at_millis);
        let evicted_bus = self.write_state().evict_reconciled_quarantine(&key);
        Ok(evicted_actor || evicted_bus)
    }

    /// Completes recovery activation for the terminal resolver attached to `saga_type`.
    /// A resolver callback can only use this method once recovery has finished.
    /// Otherwise it returns [`SagaBusSetupError::BlockingResolverOperation`].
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
        if gate.recovery_finished.load(Ordering::Acquire) {
            return Ok(());
        }
        if in_resolver_execution() {
            return Err(SagaBusSetupError::BlockingResolverOperation {
                saga_type: saga_type.into(),
                operation: "recovery activation",
            });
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
        if gate.has_watchdog_work.load(Ordering::Acquire) {
            self.wake_watchdog();
        }
        Ok(())
    }

    /// Completes recovery activation for the terminal resolver attached to `C::saga_type`.
    pub fn activate_terminal_resolver_recovery_for_contract<C: SagaWorkflowContract>(
        &self,
    ) -> Result<(), SagaBusSetupError> {
        self.activate_terminal_resolver_recovery(C::saga_type())
    }

    /// Removes and returns the recorded terminal reply for the run identified by `context`.
    pub fn take_terminal_reply_for_run(&self, context: &SagaContext) -> Option<SagaTerminalReply> {
        self.write_state().take_reply(&RunKey::of(context))
    }

    /// Removes and returns the recorded terminal outcome for the run identified by `context`.
    pub fn take_terminal_outcome_for_run(
        &self,
        context: &SagaContext,
    ) -> Option<SagaTerminalOutcome> {
        self.write_state().take_outcome(&RunKey::of(context))
    }

    /// Reads retained sequenced journal entries for the exact run identified by `context`
    /// from the attached durable terminal resolver journal, bounded by the resolver's
    /// configured per-saga lookup row budget.
    pub fn read_durable_run_events(
        &self,
        context: &SagaContext,
    ) -> Result<Vec<TerminalResolverJournalEntry>, SagaBusQueryError> {
        let saga_type = context.saga_type();
        if saga_type.is_empty() {
            return Err(SagaBusQueryError::InvalidContext {
                reason: "saga_type cannot be empty".into(),
            });
        }
        if context.saga_started_at_millis == 0 {
            return Err(SagaBusQueryError::InvalidContext {
                reason: "saga_started_at_millis must be greater than zero".into(),
            });
        }
        if context.saga_started_at_millis > crate::context::MAX_OBSERVABLE_RUN_START_MILLIS {
            return Err(SagaBusQueryError::InvalidContext {
                reason: "saga_started_at_millis exceeds safe allocation ceiling".into(),
            });
        }
        let gate = {
            let state = self.read_state();
            if let Some(runtime) = state.runtimes.get(saga_type) {
                if runtime.gate.is_detached() {
                    return Err(SagaBusQueryError::ResolverDetached {
                        saga_type: saga_type.into(),
                    });
                }
                Arc::clone(&runtime.gate)
            } else if state.detached.contains(saga_type) {
                return Err(SagaBusQueryError::ResolverDetached {
                    saga_type: saga_type.into(),
                });
            } else {
                return Err(SagaBusQueryError::ResolverNotAttached {
                    saga_type: saga_type.into(),
                });
            }
        };
        let Some(journal) = gate.journal.as_ref() else {
            return Err(SagaBusQueryError::NotDurable {
                saga_type: saga_type.into(),
            });
        };
        let row_budget = gate.limits.max_saga_lookup_rows();
        journal
            .read_run_for_type_bounded(
                saga_type,
                context.saga_id(),
                context.saga_started_at_millis(),
                row_budget,
            )
            .map_err(|err| match err {
                crate::TerminalResolverJournalError::LookupCapacityExceeded { max_entries } => {
                    SagaBusQueryError::LookupBudgetExceeded {
                        saga_type: saga_type.into(),
                        saga_id: context.saga_id(),
                        max_rows: max_entries,
                    }
                }
                other => SagaBusQueryError::Storage(other),
            })
    }

    fn complete_terminal_reply_from_event(
        &self,
        event: &SagaChoreographyEvent,
        responder: impl Into<Box<str>>,
        origin: PublishOrigin,
    ) -> bool {
        if origin != PublishOrigin::Resolver {
            return false;
        }
        if !matches!(
            event,
            SagaChoreographyEvent::SagaCompleted { .. }
                | SagaChoreographyEvent::SagaFailed { .. }
                | SagaChoreographyEvent::SagaQuarantined { .. }
        ) {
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
        let context = event.context();
        let is_quarantined = matches!(outcome, SagaTerminalOutcome::Quarantined { .. });
        let reply = SagaTerminalReply {
            responder: responder.into(),
            outcome,
        };
        let run = RunKey::of(context);
        // Re-verify `gate.phase != Some(RunPhase::Quarantined)` under `state.write()`
        // before committing an ordinary terminal reply, closing the TOCTOU window
        // with `fence_delivery`.
        let (reply, waiter) = {
            let mut state = self.write_state();
            if !is_quarantined
                && state
                    .runtimes
                    .get(context.saga_type.as_ref())
                    .is_some_and(|runtime| runtime.gate.is_quarantined(context))
            {
                return false;
            }
            let Some(reply) = self.store_terminal_reply_locked(&mut state, run.clone(), reply)
            else {
                return false;
            };
            let waiter = self.lock_run_waiters().remove(&run);
            (reply, waiter)
        };
        waiter.is_some_and(|waiter| waiter.reply(Ok(reply)).is_ok())
    }

    fn fence_delivery(&self, context: &SagaContext, reason: String) -> SagaChoreographyEvent {
        let gate = self.gate(context.saga_type.as_ref());
        let successor_starts = if let Some(gate) = &gate {
            gate.raise_with_successors_quarantined(context)
        } else {
            Vec::new()
        };
        let quarantine = SagaChoreographyEvent::SagaQuarantined {
            context: context.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: reason.clone().into(),
            step: context.step_name.clone(),
            participant_id: TERMINAL_RESOLVER_STEP.into(),
        };
        self.complete_quarantine_reply_from_event(&quarantine, TERMINAL_RESOLVER_STEP);
        for start in successor_starts {
            let mut successor_ctx = context.next_step_unchecked(TERMINAL_RESOLVER_STEP);
            successor_ctx.saga_started_at_millis = start;
            let successor_quarantine = SagaChoreographyEvent::SagaQuarantined {
                context: successor_ctx,
                reason: format!(
                    "unresolved quarantine in run {}: {reason}",
                    context.saga_started_at_millis
                )
                .into(),
                step: context.step_name.clone(),
                participant_id: TERMINAL_RESOLVER_STEP.into(),
            };
            self.complete_quarantine_reply_from_event(
                &successor_quarantine,
                TERMINAL_RESOLVER_STEP,
            );
            let diagnostic = Publication {
                event: successor_quarantine,
                delivered_steps: Mutex::default(),
            };
            publish_checked_unwind_safe(&self.inner.bus, context.saga_type.as_ref(), &diagnostic);
        }
        quarantine
    }
    pub(super) fn fence_and_broadcast_delivery(
        &self,
        context: &SagaContext,
        reason: String,
        should_wake: bool,
    ) {
        let quarantine = self.fence_delivery(context, reason);
        if should_wake {
            self.wake_watchdog();
        }
        let diagnostic = Publication {
            event: quarantine,
            delivered_steps: Mutex::default(),
        };
        publish_checked_unwind_safe(&self.inner.bus, context.saga_type.as_ref(), &diagnostic);
    }

    fn publish_delivery_quarantine(&self, context: &SagaContext, reason: String) -> PublishStats {
        let quarantine = self.fence_delivery(context, reason);
        let topic = quarantine.context().saga_type.clone();
        let resolver = self
            .read_state()
            .runtimes
            .get(topic.as_ref())
            .map(|r| (r.resolver_ref.clone(), Arc::clone(&r.gate)));
        let publication = Publication {
            event: quarantine.clone(),
            delivered_steps: Mutex::default(),
        };
        let Some((resolver_ref, gate)) = resolver else {
            return publish_checked_unwind_safe(&self.inner.bus, topic.as_ref(), &publication);
        };
        let ticket = gate.open_ingress(
            Arc::downgrade(&self.inner),
            &resolver_ref,
            quarantine.context(),
        );
        // Always broadcast the quarantine diagnostic to participants via
        // unwind-safe publish even if `open_ingress` is at MAX_RUN_INGRESS_INFLIGHT.
        let stats = publish_checked_unwind_safe(&self.inner.bus, topic.as_ref(), &publication);
        if let Ok(ticket) = ticket {
            let receipt = publication
                .delivered_steps
                .into_inner()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if receipt.resolver_selected {
                let _ = ticket.deliver(ResolverIngress {
                    event: quarantine,
                    delivered_steps: receipt.steps,
                    kind: IngressKind::Progress,
                });
            } else {
                let _ = ticket.abandon(
                    "terminal resolver was not selected during delivery quarantine fanout",
                );
            }
        }
        stats
    }

    fn start_configuration(&self, context: &SagaContext) -> StartConfiguration {
        let state = self.read_state();
        let saga_type = context.saga_type.as_ref();
        let resolver = state
            .runtimes
            .get(saga_type)
            .map(|runtime| (runtime.resolver_ref.clone(), Arc::clone(&runtime.gate)));
        let contract = state
            .workflow_contracts_by_saga_type
            .get(saga_type)
            .cloned();
        let detached = state.detached.contains(saga_type);
        let step_count = contract.as_ref().map_or(1, |contract| contract.steps.len());
        let violation = if resolver.is_none() {
            Some(format!(
                "terminal policy is required before saga start; saga_type={} saga_id={}",
                context.saga_type,
                context.saga_id.get()
            ))
        } else {
            Self::contract_violation_reason(&state, context)
        };
        StartConfiguration {
            resolver,
            contract,
            detached,
            violation,
            step_count,
        }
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
        let owners = state.step_owners.get(saga_type);
        let is_live = |step: &str| owners.is_some_and(|map| map.contains_key(step));
        if !crate::workflow_contract::workflow_satisfiable_with(
            contract.steps,
            contract.policy.success_criteria(),
            is_live,
        ) {
            let mut missing: Vec<_> = contract
                .declared_steps
                .iter()
                .filter(|s| !is_live(s.as_ref()))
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
    fn store_terminal_reply_locked(
        &self,
        state: &mut BusState,
        run: RunKey,
        reply: SagaTerminalReply,
    ) -> Option<SagaTerminalReply> {
        state.insert_terminal_reply(
            run,
            reply,
            self.inner.config.terminal_retention_limit,
            self.inner.config.terminal_latch_retention,
        )
    }
    fn store_terminal_outcome(&self, context: &SagaContext, outcome: SagaTerminalOutcome) -> bool {
        let is_quarantined = matches!(outcome, SagaTerminalOutcome::Quarantined { .. });
        let mut state = self.write_state();
        if !is_quarantined
            && state
                .runtimes
                .get(context.saga_type.as_ref())
                .is_some_and(|runtime| runtime.gate.is_quarantined(context))
        {
            return false;
        }
        state.insert_terminal_outcome(
            RunKey::of(context),
            outcome,
            self.inner.config.terminal_retention_limit,
            self.inner.config.terminal_latch_retention,
        );
        true
    }
}

fn rejected_publication(
    context: &SagaContext,
    reason: Box<str>,
) -> (PublishStats, Option<SagaBusPublishError>) {
    (
        PublishStats::default(),
        Some(SagaBusPublishError::AdmissionRejected {
            saga_id: context.saga_id,
            saga_type: context.saga_type.clone(),
            reason,
        }),
    )
}

enum StepProgress {
    Clean,
    Effect,
}

fn classify_step_progress(event: &SagaChoreographyEvent) -> Option<StepProgress> {
    match event {
        SagaChoreographyEvent::StepAccepted { .. }
        | SagaChoreographyEvent::StepCompleted {
            compensation_available: true,
            ..
        }
        | SagaChoreographyEvent::StepCompleted {
            has_declared_effect: true,
            ..
        }
        | SagaChoreographyEvent::StepFailed {
            requires_compensation: true,
            ..
        }
        | SagaChoreographyEvent::CompensationStarted { .. }
        | SagaChoreographyEvent::CompensationAccepted { .. }
        | SagaChoreographyEvent::CompensationCompleted { .. }
        | SagaChoreographyEvent::CompensationFailed { .. } => Some(StepProgress::Effect),
        SagaChoreographyEvent::StepStarted { .. }
        | SagaChoreographyEvent::StepCompleted { .. }
        | SagaChoreographyEvent::StepFailed { .. } => Some(StepProgress::Clean),
        _ => None,
    }
}

fn validate_external_event_context(
    event: &SagaChoreographyEvent,
    origin: PublishOrigin,
) -> Result<(), Box<str>> {
    let context = event.context();
    if context.saga_started_at_millis == 0 {
        return Err("saga_started_at_millis must be greater than zero".into());
    }
    if context.saga_started_at_millis > crate::context::MAX_OBSERVABLE_RUN_START_MILLIS {
        return Err("saga_started_at_millis exceeds safe allocation ceiling".into());
    }
    if context.step_name.is_empty() {
        return Err("step_name cannot be empty".into());
    }
    let allow_recovered_comp_request = origin == PublishOrigin::ParticipantRecovery
        && matches!(event, SagaChoreographyEvent::CompensationRequested { .. });
    if context.step_name.as_ref() == TERMINAL_RESOLVER_STEP && !allow_recovered_comp_request {
        return Err(format!(
            "step_name `{TERMINAL_RESOLVER_STEP}` is reserved for terminal resolver authority"
        )
        .into());
    }
    let participant_id = match event {
        SagaChoreographyEvent::SagaQuarantined { participant_id, .. }
        | SagaChoreographyEvent::StepAccepted { participant_id, .. }
        | SagaChoreographyEvent::StepFailed { participant_id, .. }
        | SagaChoreographyEvent::CompensationAccepted { participant_id, .. }
        | SagaChoreographyEvent::CompensationFailed { participant_id, .. } => {
            Some(participant_id.as_ref())
        }
        _ => None,
    };
    if participant_id == Some(TERMINAL_RESOLVER_STEP) {
        return Err(format!(
            "participant_id `{TERMINAL_RESOLVER_STEP}` is reserved for terminal resolver authority"
        )
        .into());
    }
    Ok(())
}

impl Default for SagaChoreographyBus {
    fn default() -> Self {
        Self::new()
    }
}
