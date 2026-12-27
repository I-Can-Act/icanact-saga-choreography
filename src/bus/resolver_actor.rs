use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};

use icanact_core::local::FirehoseSubscription;
use icanact_core::local_sync::{self, SyncActor};

use super::admission::{Fence, KnownRun, ObserveCapacity, ResolverGate, RunPhase};
use super::ingress::{IngressKind, ResolverIngress};
use super::{BusInner, PublishOrigin, ReleaseGuard, SagaChoreographyBus};
use crate::{
    SagaChoreographyEvent, SagaContext, SagaId, TERMINAL_RESOLVER_STEP, TerminalPolicy,
    TerminalResolver,
};

std::thread_local! {
    static RESOLVER_EXECUTING: Cell<bool> = const { Cell::new(false) };
}

pub(super) fn in_resolver_execution() -> bool {
    RESOLVER_EXECUTING.get()
}

struct ResolverExecutionGuard(bool);

impl ResolverExecutionGuard {
    fn enter() -> Self {
        Self(RESOLVER_EXECUTING.replace(true))
    }
}

impl Drop for ResolverExecutionGuard {
    fn drop(&mut self) {
        RESOLVER_EXECUTING.set(self.0);
    }
}

pub(super) struct TerminalResolverRuntime {
    pub(super) gate: Arc<ResolverGate>,
    pub(super) subscription: FirehoseSubscription,
    pub(super) resolver_ref: local_sync::SyncActorRef<TerminalResolverActor>,
    pub(super) handle: Arc<Mutex<Option<local_sync::ActorHandle>>>,
    pub(super) policy: TerminalPolicy,
    pub(super) responder: String,
}

pub(super) fn shutdown_resolver_handle(handle: &Mutex<Option<local_sync::ActorHandle>>) {
    let handle = handle
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();
    if let Some(handle) = handle {
        handle.shutdown();
    }
}

#[derive(Debug)]
pub(super) struct ActivationSignal {
    completed: AtomicBool,
    done: Mutex<bool>,
    wake: Condvar,
}

impl ActivationSignal {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            completed: AtomicBool::new(false),
            done: Mutex::new(false),
            wake: Condvar::new(),
        })
    }

    fn finish(&self, ok: bool) {
        if ok {
            self.completed.store(true, Ordering::Release);
        }
        *self
            .done
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
        self.wake.notify_all();
    }

    pub(super) fn wait(&self) -> bool {
        let guard = self
            .done
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        drop(
            self.wake
                .wait_while(guard, |done| !*done)
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        self.completed.load(Ordering::Acquire)
    }
}

#[derive(Debug)]
pub(super) struct ActivationAck(pub(super) Arc<ActivationSignal>);

impl Drop for ActivationAck {
    fn drop(&mut self) {
        self.0.finish(false);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EvictionState {
    Pending,
    Completed(bool),
    Interrupted,
}

#[derive(Debug)]
pub(super) struct EvictionSignal {
    state: Mutex<EvictionState>,
    wake: Condvar,
}

impl EvictionSignal {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(EvictionState::Pending),
            wake: Condvar::new(),
        })
    }

    fn finish(&self, evicted: bool) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *state == EvictionState::Pending {
            *state = EvictionState::Completed(evicted);
            self.wake.notify_all();
        }
    }

    fn interrupt(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *state == EvictionState::Pending {
            *state = EvictionState::Interrupted;
            self.wake.notify_all();
        }
    }

    pub(super) fn wait(&self) -> Option<bool> {
        let guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let guard = self
            .wake
            .wait_while(guard, |state| *state == EvictionState::Pending)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match *guard {
            EvictionState::Completed(evicted) => Some(evicted),
            EvictionState::Interrupted | EvictionState::Pending => None,
        }
    }
}

#[derive(Debug)]
pub(super) struct EvictionAck {
    signal: Arc<EvictionSignal>,
    finished: AtomicBool,
}

impl EvictionAck {
    pub(super) fn new(signal: Arc<EvictionSignal>) -> Self {
        Self {
            signal,
            finished: AtomicBool::new(false),
        }
    }

    fn finish(&self, evicted: bool) {
        if !self.finished.swap(true, Ordering::AcqRel) {
            self.signal.finish(evicted);
        }
    }
}

impl Drop for EvictionAck {
    fn drop(&mut self) {
        if !self.finished.swap(true, Ordering::AcqRel) {
            self.signal.interrupt();
        }
    }
}

#[derive(Clone, Debug)]
pub(super) enum TerminalResolverTell {
    Ingest(Box<ResolverIngress>),
    ActivateRecovery(Arc<ActivationAck>),
    PollTimeouts,
    EvictReconciledQuarantine {
        context: SagaContext,
        ack: Arc<EvictionAck>,
    },
}

impl icanact_core::TellAskTell for TerminalResolverTell {}

pub(super) struct TerminalResolverActor {
    pub(super) resolver: TerminalResolver,
    /// Resolver outputs and unbroadcast forward completions from recovery.
    /// Activation settles outputs first, then releases eligible triggers.
    pub(super) held_events: Vec<SagaChoreographyEvent>,
    /// Incoming known-run quarantine replies held until activation. One per
    /// represented quarantined run: bounded by admission capacity, no replay of
    /// the input event or duplicate journal append merely to notify a waiter.
    pub(super) held_quarantine_replies: HashMap<(SagaId, u64), SagaChoreographyEvent>,
    pub(super) activated: bool,
    pub(super) gate: Arc<ResolverGate>,
    pub(super) bus: Weak<BusInner>,
    pub(super) responder: Arc<str>,
    pub(super) saga_type: Box<str>,
    pub(super) last_fence_error_log: Option<Instant>,
    pub(super) suppressed_fence_errors: u64,
    // Last, including the internal bus's subscriber resources, not just its gate.
    pub(super) _release: ReleaseGuard,
}

/// Pending quarantine fences retried per watchdog tick (bounded, no spinning).
const PENDING_FENCE_RETRIES_PER_TICK: usize = 8;
/// Minimum interval between repeated fence-retry error logs.
const FENCE_ERROR_LOG_INTERVAL: Duration = Duration::from_secs(5);

#[cfg(test)]
std::thread_local! {
    static POST_RESOLVER_INGEST_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static POST_RELEASE_OBSERVE_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(super) fn with_post_resolver_ingest_hook<R>(
    hook: impl FnOnce() + 'static,
    f: impl FnOnce() -> R,
) -> R {
    struct ClearHook;
    impl Drop for ClearHook {
        fn drop(&mut self) {
            POST_RESOLVER_INGEST_HOOK.with(|slot| {
                let _ = slot.borrow_mut().take();
            });
        }
    }
    POST_RESOLVER_INGEST_HOOK.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(hook));
    });
    let _clear = ClearHook;
    f()
}

#[cfg(test)]
pub(super) fn with_post_release_observe_hook<R>(
    hook: impl FnOnce() + 'static,
    f: impl FnOnce() -> R,
) -> R {
    struct ClearHook;
    impl Drop for ClearHook {
        fn drop(&mut self) {
            POST_RELEASE_OBSERVE_HOOK.with(|slot| {
                let _ = slot.borrow_mut().take();
            });
        }
    }
    POST_RELEASE_OBSERVE_HOOK.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(hook));
    });
    let _clear = ClearHook;
    f()
}

impl TerminalResolverActor {
    fn observe_persisted(&self, event: &SagaChoreographyEvent) -> bool {
        let observed = self.gate.observe(event);
        if matches!(event, SagaChoreographyEvent::SagaQuarantined { .. }) {
            if observed {
                self.gate.mark_quarantine_durable(event.context());
            } else {
                self.gate.raise_durable_quarantine(event.context());
            }
        }
        observed
    }

    fn drop_same_run_quarantine_echo(
        outputs: Vec<SagaChoreographyEvent>,
        source: &SagaContext,
    ) -> Vec<SagaChoreographyEvent> {
        outputs
            .into_iter()
            .filter(|output| {
                !(matches!(output, SagaChoreographyEvent::SagaQuarantined { .. })
                    && output.context().saga_id == source.saga_id
                    && output.context().saga_started_at_millis == source.saga_started_at_millis)
            })
            .collect()
    }

    fn prune_pre_activation_compensation_requests(
        &mut self,
        event: &SagaChoreographyEvent,
        outputs: &[SagaChoreographyEvent],
    ) {
        if self.activated {
            return;
        }
        if let SagaChoreographyEvent::CompensationCompleted { context } = event {
            let is_stale_request = |candidate: &SagaChoreographyEvent| {
                let c = candidate.context();
                c.saga_id == context.saga_id
                    && c.saga_started_at_millis == context.saga_started_at_millis
                    && matches!(
                        candidate,
                        SagaChoreographyEvent::CompensationRequested {
                            steps_to_compensate,
                            ..
                        } if steps_to_compensate.len() == 1
                            && steps_to_compensate[0].as_ref() == context.step_name.as_ref()
                    )
            };
            self.held_events.retain(|e| !is_stale_request(e));
        }
        let is_ordinary_terminal = |e: &SagaChoreographyEvent| {
            matches!(
                e,
                SagaChoreographyEvent::SagaCompleted { .. }
                    | SagaChoreographyEvent::SagaFailed { .. }
            ) && e.context().step_name.as_ref() == TERMINAL_RESOLVER_STEP
        };
        let mut resolved_runs: Vec<(SagaId, u64)> = Vec::new();
        if is_ordinary_terminal(event) {
            let c = event.context();
            resolved_runs.push((c.saga_id, c.saga_started_at_millis));
        }
        for output in outputs {
            if is_ordinary_terminal(output) {
                let c = output.context();
                resolved_runs.push((c.saga_id, c.saga_started_at_millis));
            }
        }
        if !resolved_runs.is_empty() {
            let is_resolved_comp_req = |candidate: &SagaChoreographyEvent| {
                matches!(
                    candidate,
                    SagaChoreographyEvent::CompensationRequested { .. }
                ) && {
                    let c = candidate.context();
                    resolved_runs.contains(&(c.saga_id, c.saga_started_at_millis))
                }
            };
            self.held_events.retain(|e| !is_resolved_comp_req(e));
        }
    }

    fn is_authoritative_resolver_output(event: &SagaChoreographyEvent) -> bool {
        matches!(
            event,
            SagaChoreographyEvent::SagaCompleted { .. }
                | SagaChoreographyEvent::SagaFailed { .. }
                | SagaChoreographyEvent::SagaQuarantined { .. }
                | SagaChoreographyEvent::CompensationRequested { .. }
                | SagaChoreographyEvent::StepFailed { .. }
        )
    }

    fn quarantine_append_failure(
        &mut self,
        event: &SagaChoreographyEvent,
        error: &crate::TerminalResolverJournalError,
        log_event: &'static str,
        reason_prefix: &'static str,
    ) -> (SagaChoreographyEvent, bool) {
        let incoming_quarantine = matches!(event, SagaChoreographyEvent::SagaQuarantined { .. });
        tracing::error!(
            target: "core::saga",
            event = log_event,
            saga_type = self.saga_type.as_ref(),
            saga_id = %event.context().saga_id,
            error = ?error
        );
        let quarantine = if incoming_quarantine {
            event.clone()
        } else {
            SagaChoreographyEvent::SagaQuarantined {
                context: event.context().next_step_unchecked(TERMINAL_RESOLVER_STEP),
                reason: format!("{reason_prefix}: {error}").into(),
                step: TERMINAL_RESOLVER_STEP.into(),
                participant_id: self.responder.as_ref().into(),
            }
        };
        // Fence live FIRST so a transient append error on a representable
        // unseen run does not permanently latch `overflowed = true`.
        self.fence_live(quarantine.context());
        if self.gate.phase(quarantine.context()) != Some(RunPhase::Quarantined)
            && !self.gate.is_fence_pending(quarantine.context())
            && !self.gate.quarantine_durable(quarantine.context())
        {
            self.gate.mark_unpersisted(quarantine.context());
        }
        (quarantine, incoming_quarantine)
    }

    fn mark_exited_unexpectedly_if_attached(&self) {
        let was_alive = self.gate.alive.swap(false, Ordering::AcqRel);
        self.gate.has_watchdog_work.store(false, Ordering::Release);
        if was_alive && !self.gate.is_detached() {
            tracing::error!(
                target: "core::saga",
                event = "terminal_resolver_actor_exited_unexpectedly",
                saga_type = self.saga_type.as_ref()
            );
            if let Some(inner) = self.bus.upgrade() {
                let bus = SagaChoreographyBus { inner };
                bus.reject_pending_waiters_for_saga_type(
                    self.saga_type.as_ref(),
                    "terminal resolver actor exited unexpectedly",
                );
            }
        }
        drop(self.gate.take_detach_guard());
    }

    pub(super) fn publish_terminal_events(&mut self, terminal_events: Vec<SagaChoreographyEvent>) {
        self.publish_terminal_events_inner(terminal_events, false, false);
    }

    pub(super) fn publish_terminal_events_inner(
        &mut self,
        terminal_events: Vec<SagaChoreographyEvent>,
        already_persisted: bool,
        activate_before_broadcast: bool,
    ) {
        // First pass: fence any quarantine in this batch live before filtering,
        // persisting, or broadcasting so earlier ordinary outputs for the same
        // run are always suppressed.
        if !already_persisted {
            for event in &terminal_events {
                if matches!(event, SagaChoreographyEvent::SagaQuarantined { .. }) {
                    self.fence_pre_persist(event.context());
                } else if matches!(event, SagaChoreographyEvent::CompensationRequested { .. }) {
                    self.gate.index().stop_forward(event.context());
                } else if matches!(event, SagaChoreographyEvent::StepFailed { .. }) {
                    self.sync_forward_restriction(event.context());
                }
            }
        }
        if !self.activated {
            self.held_events.extend(terminal_events);
            return;
        }
        let mut filtered: Vec<SagaChoreographyEvent> = Vec::with_capacity(terminal_events.len());
        let mut to_persist_indices: Vec<usize> = Vec::new();
        let mut suppressed_for_fence: Vec<SagaContext> = Vec::new();
        let mut suppressed_fence_keys: HashSet<(SagaId, u64)> = HashSet::new();
        let mut persisted_quarantine_keys: HashSet<(SagaId, u64)> = HashSet::new();
        for event in terminal_events {
            let is_quarantine = matches!(event, SagaChoreographyEvent::SagaQuarantined { .. });
            if !is_quarantine && self.gate.is_quarantined(event.context()) {
                let ctx = event.context();
                self.resolver
                    .latch_quarantined_for_run(ctx.saga_id, ctx.saga_started_at_millis);
                if suppressed_fence_keys.insert((ctx.saga_id, ctx.saga_started_at_millis)) {
                    suppressed_for_fence.push(ctx.clone());
                }
                continue;
            }
            if !already_persisted {
                let authoritative = Self::is_authoritative_resolver_output(&event);
                if authoritative {
                    let skip_duplicate_quarantine =
                        is_quarantine && self.gate.quarantine_durable(event.context());
                    if skip_duplicate_quarantine {
                        let ctx = event.context();
                        persisted_quarantine_keys.insert((ctx.saga_id, ctx.saga_started_at_millis));
                    } else {
                        to_persist_indices.push(filtered.len());
                    }
                }
            } else if is_quarantine {
                let ctx = event.context();
                persisted_quarantine_keys.insert((ctx.saga_id, ctx.saga_started_at_millis));
            }
            filtered.push(event);
        }

        let mut append_failure_quarantines: Vec<SagaChoreographyEvent> = Vec::new();
        let mut failed_runs: HashSet<(SagaId, u64)> = HashSet::new();
        if !already_persisted && !to_persist_indices.is_empty() {
            if let Some(journal) = self.gate.journal.as_ref().cloned() {
                let batch: Vec<SagaChoreographyEvent> = to_persist_indices
                    .iter()
                    .map(|&idx| filtered[idx].clone())
                    .collect();
                match journal.append_batch(&batch) {
                    Ok(_) => {
                        for &idx in &to_persist_indices {
                            let event = &filtered[idx];
                            let is_quarantine =
                                matches!(event, SagaChoreographyEvent::SagaQuarantined { .. });
                            if is_quarantine {
                                let ctx = event.context();
                                persisted_quarantine_keys
                                    .insert((ctx.saga_id, ctx.saga_started_at_millis));
                            }
                            let _ = self.observe_persisted(event);
                        }
                    }
                    Err(error) => {
                        for &idx in &to_persist_indices {
                            let event = &filtered[idx];
                            let key = (
                                event.context().saga_id,
                                event.context().saga_started_at_millis,
                            );
                            if failed_runs.insert(key) {
                                let (quarantine, _) = self.quarantine_append_failure(
                                    event,
                                    &error,
                                    "terminal_resolver_output_append_failed",
                                    "terminal resolver output durability failed",
                                );
                                let cross_run = self.resolver.ingest(&quarantine);
                                append_failure_quarantines.push(quarantine);
                                append_failure_quarantines.extend(self.fence_outputs(cross_run));
                            }
                        }
                    }
                }
            } else {
                for &idx in &to_persist_indices {
                    let event = &filtered[idx];
                    if matches!(event, SagaChoreographyEvent::SagaQuarantined { .. }) {
                        let ctx = event.context();
                        persisted_quarantine_keys.insert((ctx.saga_id, ctx.saga_started_at_millis));
                    }
                    let _ = self.gate.observe(event);
                }
            }
        }

        let mut synthesized_fences: Vec<SagaChoreographyEvent> = Vec::new();
        for ctx in suppressed_for_fence {
            let key = (ctx.saga_id, ctx.saga_started_at_millis);
            if !failed_runs.contains(&key)
                && !persisted_quarantine_keys.contains(&key)
                && let Some(fence) = self.flush_quarantine_fence_if_pending(&ctx)
            {
                synthesized_fences.push(fence);
            }
        }

        if activate_before_broadcast {
            self.gate.activated.store(true, Ordering::Release);
            let woke = {
                let index = self.gate.index();
                self.gate.sync_watchdog_work(&index)
            };
            self.gate.notify_watchdog_if_needed(woke);
        }

        let Some(inner) = self.bus.upgrade() else {
            return;
        };
        let bus = SagaChoreographyBus { inner };

        for quarantine in append_failure_quarantines
            .into_iter()
            .chain(synthesized_fences)
        {
            let _ = bus.complete_terminal_reply_from_event(
                &quarantine,
                self.responder.as_ref(),
                PublishOrigin::Resolver,
            );
            bus.broadcast_without_resolver_ingress(quarantine.clone());
            if self.gate.has_successor(quarantine.context()) {
                self.fence_successors(&quarantine);
            }
        }

        for terminal_event in filtered {
            let key = (
                terminal_event.context().saga_id,
                terminal_event.context().saga_started_at_millis,
            );
            if failed_runs.contains(&key) {
                continue;
            }
            let is_quarantine = matches!(
                terminal_event,
                SagaChoreographyEvent::SagaQuarantined { .. }
            );
            if !is_quarantine && self.gate.is_quarantined(terminal_event.context()) {
                if let Some(fence) =
                    self.flush_quarantine_fence_if_pending(terminal_event.context())
                {
                    let _ = bus.complete_terminal_reply_from_event(
                        &fence,
                        self.responder.as_ref(),
                        PublishOrigin::Resolver,
                    );
                    bus.broadcast_without_resolver_ingress(fence.clone());
                    if self.gate.has_successor(fence.context()) {
                        self.fence_successors(&fence);
                    }
                }
                continue;
            }
            let is_terminal = terminal_event.is_terminal();
            if is_terminal {
                let _ = bus.complete_terminal_reply_from_event(
                    &terminal_event,
                    self.responder.as_ref(),
                    PublishOrigin::Resolver,
                );
            }
            if is_quarantine && self.gate.has_successor(terminal_event.context()) {
                self.fence_successors(&terminal_event);
            }
            if is_terminal {
                bus.broadcast_without_resolver_ingress(terminal_event);
            } else {
                // Never re-enqueue resolver outputs (durable or ephemeral) back into the resolver.
                let topic = terminal_event.context().saga_type.clone();
                if let Some(err) = bus
                    .fanout_with_resolver(
                        topic.as_ref(),
                        terminal_event,
                        false,
                        PublishOrigin::Resolver,
                    )
                    .1
                {
                    tracing::error!(
                        target: "core::saga",
                        event = "terminal_resolver_publish_failed",
                        saga_type = self.saga_type.as_ref(),
                        error = ?err
                    );
                }
            }
        }
    }
}

impl Drop for TerminalResolverActor {
    fn drop(&mut self) {
        self.mark_exited_unexpectedly_if_attached();
    }
}

impl TerminalResolverActor {
    pub(super) fn fence_event(&self, context: &SagaContext) -> SagaChoreographyEvent {
        SagaChoreographyEvent::SagaQuarantined {
            context: context.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "terminal resolver retained quarantined ownership; reconciliation required"
                .into(),
            step: context.step_name.clone(),
            participant_id: self.responder.as_ref().into(),
        }
    }

    fn log_fence_append_failure(
        &mut self,
        context: &SagaContext,
        error: &crate::TerminalResolverJournalError,
    ) {
        let now = Instant::now();
        let should_log = self
            .last_fence_error_log
            .is_none_or(|last| now.duration_since(last) >= FENCE_ERROR_LOG_INTERVAL);
        if should_log {
            let suppressed = std::mem::take(&mut self.suppressed_fence_errors);
            self.last_fence_error_log = Some(now);
            tracing::error!(
                target: "core::saga",
                event = "terminal_resolver_quarantine_fence_append_failed",
                saga_type = self.saga_type.as_ref(),
                saga_id = %context.saga_id,
                suppressed_count = suppressed,
                error = ?error
            );
        } else {
            self.suppressed_fence_errors = self.suppressed_fence_errors.saturating_add(1);
        }
    }

    /// Strictly appends the quarantine fence of a run; only success proves it durable.
    fn append_fence(&mut self, context: &SagaContext) -> bool {
        let Some(journal) = &self.gate.journal else {
            return true;
        };
        let fence = self.fence_event(context);
        if let Err(error) = journal.append(fence) {
            self.log_fence_append_failure(context, &error);
            self.track_pending_fence(context);
            return false;
        }
        self.gate.mark_quarantine_durable(context);
        true
    }

    /// Remembers a live quarantine whose durable row is not yet proven.
    pub(super) fn track_pending_fence(&mut self, context: &SagaContext) {
        let _ = self.gate.track_pending_fence(context);
    }

    /// Fences a run live (admission and resolver view) and tracks its durable copy.
    pub(super) fn fence_live(&mut self, context: &SagaContext) {
        let _ = self.gate.raise(context, RunPhase::Quarantined);
        self.track_pending_fence(context);
    }

    /// Fences a run before durable persistence is attempted: on durable
    /// resolvers, raises/mirrors the fence without queuing a pending retry or
    /// latching `overflowed = true`; on ephemeral resolvers, delegates to
    /// [`Self::fence_live`].
    fn fence_pre_persist(&mut self, context: &SagaContext) {
        if self.gate.journal.is_some() {
            self.gate.raise_quarantine_for_pending_persist(context);
        } else {
            self.fence_live(context);
        }
    }

    /// Raises and keeps resolver outputs; a quarantine for a run that is already
    /// fenced is a duplicate and is dropped.
    pub(super) fn fence_outputs(
        &mut self,
        outputs: Vec<SagaChoreographyEvent>,
    ) -> Vec<SagaChoreographyEvent> {
        self.fence_outputs_with_mode(outputs, false)
    }

    pub(super) fn fence_outputs_pre_persist(
        &mut self,
        outputs: Vec<SagaChoreographyEvent>,
    ) -> Vec<SagaChoreographyEvent> {
        self.fence_outputs_with_mode(outputs, true)
    }

    fn fence_outputs_with_mode(
        &mut self,
        outputs: Vec<SagaChoreographyEvent>,
        pre_persist: bool,
    ) -> Vec<SagaChoreographyEvent> {
        let mut kept = Vec::with_capacity(outputs.len());
        for output in outputs {
            if matches!(output, SagaChoreographyEvent::SagaQuarantined { .. }) {
                if self.gate.is_run_quarantined(output.context()) {
                    continue;
                }
                if pre_persist {
                    self.fence_pre_persist(output.context());
                } else {
                    self.fence_live(output.context());
                }
            }
            kept.push(output);
        }
        kept
    }

    /// Bounded retry of pending quarantine fences from the watchdog tick, so a
    /// recovered journal receives them without any later evidence event.
    /// Rotates past failing entries up to `PENDING_FENCE_RETRIES_PER_TICK` so
    /// one failing entry cannot block healthy entries behind it.
    pub(super) fn retry_pending_fences(&mut self) {
        if !self.activated {
            return;
        }
        let max_attempts = self
            .gate
            .ledger()
            .pending_len()
            .min(PENDING_FENCE_RETRIES_PER_TICK);
        for _ in 0..max_attempts {
            let Some(context) = self.gate.ledger().next_pending() else {
                break;
            };
            let _ = self.append_fence(&context);
        }
        let woke = {
            let index = self.gate.index();
            self.gate.sync_watchdog_work(&index)
        };
        self.gate.notify_watchdog_if_needed(woke);
    }

    /// Reconstruct successor fences from actual retained quarantine rows, never
    /// from gapped ordinary detail. The earliest quarantine per ID subsumes the
    /// others, so history is scanned once rather than once per duplicate row.
    /// Outputs remain held until activation; already-derived recovery outputs
    /// are latched first so they are not synthesized twice.
    pub(super) fn recover_successor_fences(&mut self, history: &[SagaChoreographyEvent]) {
        let derived: Vec<_> = self
            .held_events
            .iter()
            .filter(|event| matches!(event, SagaChoreographyEvent::SagaQuarantined { .. }))
            .cloned()
            .collect();
        for event in &derived {
            self.fence_live(event.context());
        }
        let mut oldest: HashMap<SagaId, &SagaChoreographyEvent> = HashMap::new();
        for event in history.iter().chain(&derived) {
            if !matches!(event, SagaChoreographyEvent::SagaQuarantined { .. })
                || self.gate.phase(event.context()) != Some(RunPhase::Quarantined)
            {
                continue;
            }
            oldest
                .entry(event.context().saga_id)
                .and_modify(|prior| {
                    if event.context().saga_started_at_millis
                        < prior.context().saga_started_at_millis
                    {
                        *prior = event;
                    }
                })
                .or_insert(event);
        }
        for event in oldest.into_values() {
            self.fence_successors(event);
        }
    }

    /// A quarantine row for the run was retained: older-run uncertainty also
    /// fences every admitted successor. Evaluated AFTER the retained quarantine
    /// raised the older run, so admission (which serializes on the index) either
    /// refused the successor or is seen here.
    fn fence_successors(&mut self, event: &SagaChoreographyEvent) {
        if self.gate.has_successor(event.context()) {
            self.propagate_quarantine(event);
        }
    }

    fn propagate_quarantine(&mut self, event: &SagaChoreographyEvent) {
        let SagaChoreographyEvent::SagaQuarantined {
            context,
            reason,
            step,
            participant_id,
        } = event
        else {
            return;
        };
        let outputs = self.resolver.ingest(event);
        let mut out = self.fence_outputs(outputs);
        for start in self.gate.successor_starts(context) {
            let mut successor = context.next_step_unchecked(TERMINAL_RESOLVER_STEP);
            successor.saga_started_at_millis = start;
            let quarantine = SagaChoreographyEvent::SagaQuarantined {
                context: successor,
                reason: format!(
                    "unresolved quarantine in run {}: {reason}",
                    context.saga_started_at_millis
                )
                .into(),
                step: step.clone(),
                participant_id: participant_id.clone(),
            };
            self.fence_live(quarantine.context());
            // Latch the resolver's own view; its cross-run echo is a duplicate.
            let _ = self.resolver.ingest(&quarantine);
            out.push(quarantine);
        }
        self.publish_terminal_events(out);
    }

    /// Journals evidence for a fenced run without involving the resolver.
    fn retain_evidence(&mut self, event: &SagaChoreographyEvent) {
        // A quarantine may have been latched while the journal was unwritable.
        // Until its durable row is proven, the fence must precede new retained
        // evidence; otherwise a restart could reconstruct an ordinary success
        // from that evidence and forget the already-published quarantine. Once
        // durable it is never re-appended per late event.
        let context = event.context();
        let incoming_quarantine = matches!(event, SagaChoreographyEvent::SagaQuarantined { .. });
        if !incoming_quarantine
            && self.gate.journal.is_some()
            && self.gate.needs_fence(context)
            && !self.append_fence(context)
        {
            return;
        }
        let already_journaled = matches!(event, SagaChoreographyEvent::SagaStarted { .. })
            && self.gate.journal.is_some()
            && self.gate.take_prejournaled(context);
        let mut persisted = true;
        if !already_journaled
            && let Some(journal) = &self.gate.journal
            && let Err(error) = journal.append(event.clone())
        {
            persisted = false;
            tracing::error!(target: "core::saga", event = "terminal_resolver_evidence_append_failed",
                saga_type = self.saga_type.as_ref(), saga_id = %event.context().saga_id, error = ?error);
        }
        // Storage failure cannot weaken the live fence; restart reconciliation
        // still requires a writable journal/application-owned durable evidence.
        if incoming_quarantine {
            if !self.gate.observe(event) {
                if persisted {
                    self.gate.raise_durable_quarantine(context);
                } else {
                    let _ = self.gate.raise(context, RunPhase::Quarantined);
                }
            }
            if self.gate.journal.is_some() {
                if persisted {
                    self.gate.mark_quarantine_durable(context);
                } else {
                    self.track_pending_fence(context);
                    if self.gate.phase(context) != Some(RunPhase::Quarantined)
                        && !self.gate.is_fence_pending(context)
                        && !self.gate.quarantine_durable(context)
                    {
                        self.gate.mark_unpersisted(context);
                    }
                }
            }
        } else if !self.gate.observe(event) && !persisted && !self.gate.quarantine_durable(context)
        {
            // Neither resident nor persisted: never recoverable from the journal.
            self.gate.mark_unpersisted(event.context());
        }
    }

    fn flush_quarantine_fence_if_pending(
        &mut self,
        ctx: &SagaContext,
    ) -> Option<SagaChoreographyEvent> {
        self.resolver
            .latch_quarantined_for_run(ctx.saga_id, ctx.saga_started_at_millis);
        let newly_raised = self.gate.raise_quarantined_if_unquarantined(ctx);
        if self.gate.journal.is_some() && !self.gate.quarantine_durable(ctx) {
            let _ = self.append_fence(ctx);
        }
        newly_raised.then(|| self.fence_event(ctx))
    }

    /// A compensable effect materialised after an ordinary terminal, or an
    /// active/unknown successor ran behind a quarantined older run. Retain the
    /// evidence, raise the live fence, latch the resolver, and escalate to
    /// quarantine.
    fn escalate_late_effect(&mut self, event: &SagaChoreographyEvent) {
        let already_journaled = matches!(event, SagaChoreographyEvent::SagaStarted { .. })
            && self.gate.journal.is_some()
            && self.gate.take_prejournaled(event.context());
        self.quarantine_with_evidence(
            event,
            already_journaled,
            "a compensable effect materialised after the saga resolved",
        );
    }

    fn quarantine_with_evidence(
        &mut self,
        event: &SagaChoreographyEvent,
        already_journaled: bool,
        reason: &'static str,
    ) {
        let context = event.context();
        let quarantine = SagaChoreographyEvent::SagaQuarantined {
            context: context.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: reason.into(),
            step: context.step_name.clone(),
            participant_id: "unknown".into(),
        };
        let cross_run = Self::drop_same_run_quarantine_echo(
            self.resolver.ingest(&quarantine),
            quarantine.context(),
        );
        let cross_run = self.fence_outputs_pre_persist(cross_run);
        let mut outputs = Vec::with_capacity(1 + cross_run.len());
        outputs.push(quarantine);
        outputs.extend(cross_run);
        if let Some(journal) = self.gate.journal.as_ref().cloned() {
            let mut batch = Vec::with_capacity(usize::from(!already_journaled) + outputs.len());
            if !already_journaled {
                batch.push(event.clone());
            }
            batch.extend(outputs.iter().cloned());
            match journal.append_batch(&batch) {
                Ok(_) => {
                    let _ = self.gate.observe(event);
                    for output in &outputs {
                        let _ = self.observe_persisted(output);
                    }
                    if self.activated {
                        self.publish_terminal_events_inner(outputs, true, false);
                    } else {
                        self.held_events.extend(outputs);
                    }
                }
                Err(error) => {
                    tracing::error!(
                        target: "core::saga",
                        event = "terminal_resolver_escalation_append_failed",
                        saga_type = self.saga_type.as_ref(),
                        saga_id = %context.saga_id,
                        error = ?error
                    );
                    for output in &outputs {
                        if matches!(output, SagaChoreographyEvent::SagaQuarantined { .. }) {
                            self.fence_live(output.context());
                            if self.gate.phase(output.context()) != Some(RunPhase::Quarantined)
                                && !self.gate.is_fence_pending(output.context())
                                && !self.gate.quarantine_durable(output.context())
                            {
                                self.gate.mark_unpersisted(output.context());
                            }
                        }
                    }
                    self.publish_terminal_events(outputs);
                }
            }
        } else {
            let _ = self.gate.observe(event);
            self.fence_live(context);
            self.publish_terminal_events(outputs);
        }
    }

    fn handle_capacity_quarantine(&mut self, context: &SagaContext) {
        self.handle_capacity_quarantine_with_extra(context, Vec::new());
    }

    fn handle_capacity_quarantine_with_extra(
        &mut self,
        context: &SagaContext,
        extra_quarantines: Vec<SagaChoreographyEvent>,
    ) {
        let quarantine = SagaChoreographyEvent::SagaQuarantined {
            context: context.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason:
                "terminal resolver admission evidence capacity unavailable; reconciliation required"
                    .into(),
            step: context.step_name.clone(),
            participant_id: "terminal_resolver".into(),
        };
        // Latch the resolver itself and retain the strong fence before
        // replying. Cross-run outputs (an active older run fenced by this
        // unrepresentable newer run) are raised, retained and published too,
        // so a later watchdog cannot emit an ordinary outcome.
        let extra_quarantines =
            Self::drop_same_run_quarantine_echo(extra_quarantines, quarantine.context());
        let cross_run = Self::drop_same_run_quarantine_echo(
            self.resolver.ingest(&quarantine),
            quarantine.context(),
        );
        let mut outputs = vec![quarantine.clone()];
        outputs.extend(self.fence_outputs_pre_persist(extra_quarantines));
        outputs.extend(self.fence_outputs_pre_persist(cross_run));
        if !self.activated {
            self.retain_evidence(&quarantine);
        } else {
            self.fence_pre_persist(quarantine.context());
        }
        self.publish_terminal_events(outputs);
    }
}

impl SyncActor for TerminalResolverActor {
    type Contract = local_sync::contract::TellOnly;
    type Tell = TerminalResolverTell;
    type Ask = ();
    type Reply = ();
    type Channel = ();
    type PubSub = ();
    type Broadcast = ();

    fn on_exit(
        &mut self,
        _event: &icanact_core::lifecycle::ActorExitEvent,
        _ctx: &mut local_sync::SyncContext<'_, Self>,
    ) {
        self.mark_exited_unexpectedly_if_attached();
    }

    fn handle_tell(&mut self, msg: Self::Tell) {
        // Subscriber callbacks execute inline, and resolvers can share this worker.
        let _execution = ResolverExecutionGuard::enter();
        let terminal_events = match msg {
            TerminalResolverTell::Ingest(ingress) => {
                self.gate.backlog.fetch_sub(1, Ordering::AcqRel);
                let ResolverIngress {
                    event,
                    delivered_steps,
                    kind,
                } = *ingress;
                if kind == IngressKind::UndeclaredEffect {
                    // The event proves possible effects, but the current workflow
                    // has no owner to execute, resolve, or compensate this step.
                    self.quarantine_with_evidence(
                        &event,
                        false,
                        "effect evidence for an undeclared workflow step; reconciliation required",
                    );
                    return;
                }
                // A quarantine of a run this resolver already owns resolves its
                // waiters whoever raised it (participant, delivery shortfall, ...).
                let known_quarantine =
                    matches!(event, SagaChoreographyEvent::SagaQuarantined { .. })
                        && self.gate.known_run(event.context()) == KnownRun::Known;
                self.ingest_event(&event, &delivered_steps);
                if kind == IngressKind::DeferredCompletion {
                    if self.activated {
                        self.release_completion(event);
                    } else {
                        self.held_events.push(event);
                    }
                    return;
                }
                if known_quarantine {
                    if self.activated {
                        if let Some(inner) = self.bus.upgrade() {
                            let _ = SagaChoreographyBus { inner }
                                .complete_quarantine_reply_from_event(
                                    &event,
                                    self.responder.as_ref(),
                                );
                        }
                    } else {
                        let context = event.context();
                        self.held_quarantine_replies
                            .entry((context.saga_id, context.saga_started_at_millis))
                            .or_insert_with(|| event.clone());
                    }
                }
                return;
            }
            TerminalResolverTell::ActivateRecovery(ack) => {
                if self.activated {
                    self.gate.recovery_finished.store(true, Ordering::Release);
                    ack.0.finish(true);
                    return;
                }
                self.activated = true;
                self.resolver
                    .clamp_anchors_to_now(SagaContext::now_millis());
                let settled = self.resolver.settle_restored_unstarted_steps();
                self.held_events.extend(settled);
                let expired = self.resolver.poll_timeouts();
                self.held_events.extend(expired);
                let (triggers, pending): (Vec<_>, Vec<_>) = std::mem::take(&mut self.held_events)
                    .into_iter()
                    .partition(|event| {
                        matches!(event, SagaChoreographyEvent::StepCompleted { .. })
                    });
                // Fence all quarantined runs in `pending` FIRST before persisting
                // or broadcasting so earlier ordinary outputs for a quarantined run
                // are suppressed and overflowed pending fences stay tracked until
                // `publish_terminal_events_inner` actually persists them.
                self.publish_terminal_events_inner(pending, false, true);
                for event in triggers {
                    self.release_completion(event);
                }
                for event in std::mem::take(&mut self.held_quarantine_replies).into_values() {
                    if let Some(inner) = self.bus.upgrade() {
                        let _ = SagaChoreographyBus { inner }
                            .complete_quarantine_reply_from_event(&event, self.responder.as_ref());
                    }
                }
                self.gate.recovery_finished.store(true, Ordering::Release);
                ack.0.finish(true);
                return;
            }
            TerminalResolverTell::PollTimeouts => {
                self.gate.poll_pending.store(false, Ordering::Release);
                if !self.activated || !self.gate.activated.load(Ordering::Acquire) {
                    return;
                }
                self.retry_pending_fences();
                self.resolver.poll_timeouts()
            }
            TerminalResolverTell::EvictReconciledQuarantine { context, ack } => {
                // Forgetting a run whose quarantine is not in the journal would let
                // a reload resurrect it as active.
                if self.gate.journal.is_some()
                    && self.gate.quarantine_pending(&context)
                    && !self.append_fence(&context)
                {
                    drop(ack);
                    return;
                }
                let saga_id = context.saga_id;
                let started_at_millis = context.saga_started_at_millis;
                let evicted_admission = self
                    .gate
                    .evict_reconciled_quarantine(saga_id, started_at_millis);
                let evicted_resolver = if evicted_admission {
                    self.resolver
                        .evict_reconciled_run(saga_id, started_at_millis)
                } else {
                    self.resolver
                        .evict_reconciled_quarantine_for_run(saga_id, started_at_millis)
                };
                if evicted_admission || evicted_resolver {
                    let is_evicted = |event: &SagaChoreographyEvent| {
                        let c = event.context();
                        c.saga_id == saga_id && c.saga_started_at_millis == started_at_millis
                    };
                    self.held_events.retain(|e| !is_evicted(e));
                    self.held_quarantine_replies
                        .remove(&(saga_id, started_at_millis));
                }
                ack.finish(evicted_resolver || evicted_admission);
                return;
            }
        };
        self.publish_terminal_events(terminal_events);
    }
}

impl TerminalResolverActor {
    fn sync_forward_restriction(&self, context: &SagaContext) {
        let saga_id = context.saga_id;
        let started_at = context.saga_started_at_millis;
        if let Some(steps) = self
            .resolver
            .held_forward_steps_for_run(saga_id, started_at)
        {
            self.gate.index().hold_forward(context, steps);
        } else if self.resolver.is_rolling_back_for_run(saga_id, started_at) {
            self.gate.index().stop_forward(context);
        }
    }

    fn release_completion(&mut self, event: SagaChoreographyEvent) {
        // An intervening terminal, rollback or held failure cancels this trigger.
        // Never issue a second ticket or append this same evidence again.
        let Some(inner) = self.bus.upgrade() else {
            return;
        };
        let bus = SagaChoreographyBus { inner };
        match self.gate.admit_non_start(&event, false) {
            Ok(super::PublicationAdmission::Fanout) => {}
            Ok(_) => return,
            Err(reason) => {
                if !self.gate.is_detached() {
                    bus.fence_and_broadcast_delivery(event.context(), reason.into(), false);
                }
                return;
            }
        }
        let contract = bus
            .read_state()
            .workflow_contracts_by_saga_type
            .get(self.saga_type.as_ref())
            .cloned();
        let _ = bus.deliver_admitted(
            &self.saga_type,
            event,
            contract,
            None,
            false,
            Some(&mut self.resolver),
        );
    }

    pub(super) fn ingest_event(
        &mut self,
        event: &SagaChoreographyEvent,
        delivered_steps: &HashSet<Arc<str>>,
    ) {
        match self.gate.fence(event) {
            Fence::Pass => {}
            Fence::Drop => {
                tracing::warn!(
                    target: "core::saga",
                    event = "terminal_resolver_fenced_stale_event",
                    saga_type = self.saga_type.as_ref(),
                    saga_id = %event.context().saga_id,
                    event_type = event.event_type()
                );
                return;
            }
            Fence::RetainOnly => {
                // Retain (and raise the index) first; only then is the successor
                // check ordered against concurrent start admission.
                self.retain_evidence(event);
                // A quarantine fenced at admission still has to reach the resolver
                // so it latches this run and propagates to other tracked runs.
                self.propagate_quarantine(event);
                return;
            }
            Fence::Escalate => {
                self.escalate_late_effect(event);
                return;
            }
        }
        let delivered: HashSet<Box<str>> = if matches!(
            event,
            SagaChoreographyEvent::SagaStarted { .. } | SagaChoreographyEvent::StepCompleted { .. }
        ) {
            delivered_steps
                .iter()
                .map(|step| Box::<str>::from(step.as_ref()))
                .collect()
        } else {
            HashSet::new()
        };
        let event_ctx = event.context();
        let unowned_comp_event = match event {
            SagaChoreographyEvent::CompensationStarted { .. }
                if !self.resolver.is_rolling_back_for_run(
                    event_ctx.saga_id,
                    event_ctx.saga_started_at_millis,
                ) =>
            {
                Some("terminal_resolver_ignored_unowned_compensation_started")
            }
            SagaChoreographyEvent::CompensationAccepted { .. }
                if !self.resolver.is_rolling_back_for_run(
                    event_ctx.saga_id,
                    event_ctx.saga_started_at_millis,
                ) =>
            {
                Some("terminal_resolver_ignored_unowned_compensation_accepted")
            }
            SagaChoreographyEvent::CompensationCompleted { .. }
                if !self.resolver.is_rolling_back_for_run(
                    event_ctx.saga_id,
                    event_ctx.saga_started_at_millis,
                ) =>
            {
                Some("terminal_resolver_ignored_unowned_compensation_completed")
            }
            SagaChoreographyEvent::CompensationFailed { .. }
                if !self
                    .resolver
                    .has_run(event_ctx.saga_id, event_ctx.saga_started_at_millis) =>
            {
                Some("terminal_resolver_ignored_unowned_compensation_failed")
            }
            _ => None,
        };
        if let Some(ignored_event) = unowned_comp_event {
            tracing::warn!(
                target: "core::saga",
                event = ignored_event,
                saga_type = self.saga_type.as_ref(),
                saga_id = %event_ctx.saga_id,
                step = event_ctx.step_name.as_ref()
            );
            return;
        }
        let already_journaled = matches!(event, SagaChoreographyEvent::SagaStarted { .. })
            && self.gate.journal.is_some()
            && self.gate.take_prejournaled(event.context());
        let capacity = if already_journaled {
            ObserveCapacity::Fits
        } else {
            self.gate.can_observe_event(event)
        };
        if capacity == ObserveCapacity::CannotRepresent
            || (capacity == ObserveCapacity::FingerprintFull
                && (!self.activated || self.gate.journal.is_none()))
        {
            self.handle_capacity_quarantine(event.context());
            return;
        }
        let outputs =
            self.resolver
                .ingest_delivered_with_timeouts(event, &delivered, self.activated);
        self.sync_forward_restriction(event_ctx);
        #[cfg(test)]
        if let Some(hook) = POST_RESOLVER_INGEST_HOOK.with(|slot| slot.borrow_mut().take()) {
            hook();
        }
        let persist_outputs = self.activated && !already_journaled && self.gate.journal.is_some();
        let incoming_quarantine = matches!(event, SagaChoreographyEvent::SagaQuarantined { .. });
        let event_ctx = event.context();
        let outputs = if incoming_quarantine {
            Self::drop_same_run_quarantine_echo(outputs, event_ctx)
        } else {
            outputs
        };
        let resolver_had_outputs = !outputs.is_empty();
        let mut filtered_outputs = Vec::with_capacity(outputs.len());
        let mut batch_outputs = Vec::new();
        for output in outputs {
            let is_quarantine = matches!(output, SagaChoreographyEvent::SagaQuarantined { .. });
            if persist_outputs && !is_quarantine && self.gate.is_quarantined(output.context()) {
                let ctx = output.context();
                self.resolver
                    .latch_quarantined_for_run(ctx.saga_id, ctx.saga_started_at_millis);
                continue;
            }
            if persist_outputs {
                let authoritative = Self::is_authoritative_resolver_output(&output);
                let persist = authoritative
                    && !(is_quarantine && self.gate.quarantine_durable(output.context()));
                if persist {
                    batch_outputs.push(filtered_outputs.len());
                }
            }
            filtered_outputs.push(output);
        }
        let ignored_comp_event = if !resolver_had_outputs && filtered_outputs.is_empty() {
            match event {
                SagaChoreographyEvent::CompensationStarted { .. }
                    if !self.resolver.is_comp_started_for_run(
                        event_ctx.saga_id,
                        event_ctx.saga_started_at_millis,
                        event_ctx.step_name.as_ref(),
                    ) =>
                {
                    Some("terminal_resolver_ignored_unowned_compensation_started")
                }
                SagaChoreographyEvent::CompensationAccepted { execution_id, .. }
                    if !self.resolver.has_seen_comp_execution_for_run(
                        event_ctx.saga_id,
                        event_ctx.saga_started_at_millis,
                        event_ctx.step_name.as_ref(),
                        execution_id,
                    ) =>
                {
                    Some("terminal_resolver_ignored_unowned_compensation_accepted")
                }
                SagaChoreographyEvent::CompensationCompleted { .. }
                    if !self.resolver.is_comp_completed_for_run(
                        event_ctx.saga_id,
                        event_ctx.saga_started_at_millis,
                        event_ctx.step_name.as_ref(),
                    ) =>
                {
                    Some("terminal_resolver_ignored_unowned_compensation_completed")
                }
                SagaChoreographyEvent::CompensationFailed { .. }
                    if !self
                        .resolver
                        .has_run(event_ctx.saga_id, event_ctx.saga_started_at_millis) =>
                {
                    Some("terminal_resolver_ignored_unowned_compensation_failed")
                }
                _ => None,
            }
        } else {
            None
        };
        if let Some(ignored_event) = ignored_comp_event {
            tracing::warn!(
                target: "core::saga",
                event = ignored_event,
                saga_type = self.saga_type.as_ref(),
                saga_id = %event_ctx.saga_id,
                step = event_ctx.step_name.as_ref()
            );
            return;
        }
        if !incoming_quarantine && self.gate.is_quarantined(event_ctx) {
            if self.gate.is_run_quarantined(event_ctx) {
                self.resolver
                    .latch_quarantined_for_run(event_ctx.saga_id, event_ctx.saga_started_at_millis);
                if already_journaled {
                    if self.gate.journal.is_some() && self.gate.needs_fence(event_ctx) {
                        let _ = self.append_fence(event_ctx);
                    }
                } else {
                    self.retain_evidence(event);
                }
                let extra_quarantines = Self::drop_same_run_quarantine_echo(
                    filtered_outputs
                        .into_iter()
                        .filter(|output| {
                            matches!(output, SagaChoreographyEvent::SagaQuarantined { .. })
                        })
                        .collect(),
                    event_ctx,
                );
                if !extra_quarantines.is_empty() {
                    self.publish_terminal_events(extra_quarantines);
                }
            } else {
                self.quarantine_with_evidence(
                    event,
                    already_journaled,
                    "a compensable effect materialised after the saga resolved",
                );
            }
            return;
        }
        let releasing_idx = if persist_outputs {
            filtered_outputs.iter().position(|output| {
                matches!(
                    output,
                    SagaChoreographyEvent::SagaCompleted { .. }
                        | SagaChoreographyEvent::SagaQuarantined { .. }
                ) && output.context().saga_id == event_ctx.saga_id
                    && output.context().saga_started_at_millis == event_ctx.saga_started_at_millis
            })
        } else {
            None
        };
        if capacity == ObserveCapacity::FingerprintFull && releasing_idx.is_none() {
            let extra_quarantines = filtered_outputs
                .into_iter()
                .filter(|o| matches!(o, SagaChoreographyEvent::SagaQuarantined { .. }))
                .collect();
            self.handle_capacity_quarantine_with_extra(event_ctx, extra_quarantines);
            return;
        }
        if !already_journaled && let Some(journal) = self.gate.journal.as_ref().cloned() {
            let append_res = if !persist_outputs || batch_outputs.is_empty() {
                journal.append(event.clone()).map(|_| ())
            } else {
                let mut batch = Vec::with_capacity(1 + batch_outputs.len());
                batch.push(event.clone());
                for &idx in &batch_outputs {
                    batch.push(filtered_outputs[idx].clone());
                }
                journal.append_batch(&batch).map(|_| ())
            };
            if let Err(error) = append_res {
                let (quarantine, incoming_quarantine) = self.quarantine_append_failure(
                    event,
                    &error,
                    "terminal_resolver_journal_append_failed",
                    "terminal resolver durability failed",
                );
                let output_quarantines: Vec<_> = Self::drop_same_run_quarantine_echo(
                    filtered_outputs
                        .into_iter()
                        .filter(|o| matches!(o, SagaChoreographyEvent::SagaQuarantined { .. }))
                        .collect(),
                    quarantine.context(),
                );
                // Publication/loopback is not the live authority, especially
                // when its own append also fails. Fence both admission and
                // resolver state before any later queued completion/watchdog.
                let raw_outputs = Self::drop_same_run_quarantine_echo(
                    self.resolver.ingest(&quarantine),
                    quarantine.context(),
                );
                let mut out = Vec::with_capacity(
                    raw_outputs.len()
                        + output_quarantines.len()
                        + usize::from(!incoming_quarantine),
                );
                if !incoming_quarantine {
                    out.push(quarantine.clone());
                }
                out.extend(self.fence_outputs(output_quarantines));
                out.extend(self.fence_outputs(raw_outputs));
                self.publish_terminal_events(out);
                if incoming_quarantine && self.gate.has_successor(quarantine.context()) {
                    self.fence_successors(&quarantine);
                }
                return;
            }
            let mut same_run_released = false;
            if let Some(rel_idx) = releasing_idx {
                let rel_output = &filtered_outputs[rel_idx];
                let observed = self.observe_persisted(rel_output);
                same_run_released =
                    observed || matches!(rel_output, SagaChoreographyEvent::SagaQuarantined { .. });
            }
            #[cfg(test)]
            if let Some(hook) = POST_RELEASE_OBSERVE_HOOK.with(|slot| slot.borrow_mut().take()) {
                hook();
            }
            if (!same_run_released || incoming_quarantine)
                && !self.observe_persisted(event)
                && !incoming_quarantine
            {
                let mut persisted_quarantines = Vec::new();
                for &idx in &batch_outputs {
                    if Some(idx) == releasing_idx {
                        continue;
                    }
                    let output = &filtered_outputs[idx];
                    if matches!(output, SagaChoreographyEvent::SagaQuarantined { .. }) {
                        let _ = self.observe_persisted(output);
                        persisted_quarantines.push(output.clone());
                    }
                }
                if !persisted_quarantines.is_empty() {
                    self.publish_terminal_events_inner(persisted_quarantines, true, false);
                }
                self.handle_capacity_quarantine(event_ctx);
                return;
            }
            for &idx in &batch_outputs {
                if Some(idx) == releasing_idx {
                    continue;
                }
                let _ = self.observe_persisted(&filtered_outputs[idx]);
            }
            self.prune_pre_activation_compensation_requests(event, &filtered_outputs);
            self.publish_terminal_events_inner(filtered_outputs, persist_outputs, false);
            return;
        }
        if !already_journaled && !self.gate.observe(event) {
            let extra_quarantines = filtered_outputs
                .into_iter()
                .filter(|o| matches!(o, SagaChoreographyEvent::SagaQuarantined { .. }))
                .collect();
            self.handle_capacity_quarantine_with_extra(event_ctx, extra_quarantines);
            return;
        }
        self.prune_pre_activation_compensation_requests(event, &filtered_outputs);
        self.publish_terminal_events(filtered_outputs);
    }
}
