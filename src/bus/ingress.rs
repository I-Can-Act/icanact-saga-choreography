use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, Weak};

use icanact_core::local::{FirehosePubSub, PublishStats};
use icanact_core::local_sync;

use super::admission::{ResolverGate, RunPhase};
use super::resolver_actor::TerminalResolverActor;
use super::{
    BusInner, MAX_RUN_INGRESS_INFLIGHT, Publication, SagaChoreographyBus, TERMINAL_RESOLVER_STEP,
};
use crate::{SagaChoreographyEvent, SagaContext, SagaId};

/// Deferred completions reach the resolver before they may trigger work.
/// Unknown effects are never workflow progress.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum IngressKind {
    #[default]
    Progress,
    DeferredCompletion,
    UndeclaredEffect,
}

/// An event and the workflow steps its fanout reached.
#[derive(Clone, Debug)]
pub(super) struct ResolverIngress {
    pub(super) event: SagaChoreographyEvent,
    pub(super) delivered_steps: HashSet<Arc<str>>,
    pub(super) kind: IngressKind,
}

/// Hands each run's events to the resolver in publication order.
///
/// Fanout reaches participants before the resolver, so a fast participant can
/// publish its reaction before the publisher of the cause reaches the resolver.
/// Each publication takes a ticket before its fanout. A finished publication
/// waits here (its publisher does not) until all earlier ones of its run finish.
#[derive(Default)]
pub(super) struct IngressOrder {
    runs: Mutex<HashMap<(SagaId, u64), RunIngress>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum IngressDelivery {
    Enqueued,
    Buffered,
    DroppedAndFenced,
}

#[derive(Default)]
struct RunIngress {
    /// Ticket of the front slot.
    first: u64,
    slots: VecDeque<IngressSlot>,
    // A failure remains pending through ordered enqueue until the actor has
    // installed its decision. A nonfatal failure may still permit dependencies.
    pending_failures: usize,
    /// Once any ticket of this run drops or fails enqueue, no later buffered
    /// event may sneak into the resolver.
    fenced: bool,
}

enum IngressSlot {
    FanningOut,
    Ready(Box<ResolverIngress>),
    Abandoned,
}

/// Place of one publication in its run. Dropping it unfilled (for example,
/// subscriber panic during `SagaStarted` or step fanout) immediately fences the
/// run and discards buffered slots so `active_runs` and `SagaId` never wedge.
pub(super) struct IngressTicket<'a> {
    gate: &'a ResolverGate,
    bus: Weak<BusInner>,
    resolver: &'a local_sync::SyncActorRef<TerminalResolverActor>,
    run: (SagaId, u64),
    context: SagaContext,
    ticket: u64,
    filled: bool,
    pub(super) follows_failure: bool,
}

impl ResolverGate {
    pub(super) fn open_ingress<'a>(
        &'a self,
        bus: Weak<BusInner>,
        resolver: &'a local_sync::SyncActorRef<TerminalResolverActor>,
        context: &SagaContext,
    ) -> Result<IngressTicket<'a>, ()> {
        self.reserve_ingress(bus, resolver, context, false)
    }

    pub(super) fn reserve_ingress<'a>(
        &'a self,
        bus: Weak<BusInner>,
        resolver: &'a local_sync::SyncActorRef<TerminalResolverActor>,
        context: &SagaContext,
        is_failure: bool,
    ) -> Result<IngressTicket<'a>, ()> {
        let run = (context.saga_id, context.saga_started_at_millis);
        let mut runs = self.ingress.lock();
        let queue = runs.entry(run).or_default();
        if queue.slots.len() >= MAX_RUN_INGRESS_INFLIGHT {
            if queue.slots.is_empty() {
                runs.remove(&run);
            }
            return Err(());
        }
        let follows_failure = queue.pending_failures != 0;
        queue.pending_failures += usize::from(is_failure);
        let ticket = queue.first + queue.slots.len() as u64;
        queue.slots.push_back(IngressSlot::FanningOut);
        Ok(IngressTicket {
            gate: self,
            bus,
            resolver,
            run,
            context: context.clone(),
            ticket,
            filled: false,
            follows_failure,
        })
    }

    /// Fences the ingress queue for `context`'s run and abandons all buffered
    /// `Ready` slots so no later buffered event can enter the resolver after an
    /// admission/inflight overflow.
    pub(super) fn fence_ingress(&self, context: &SagaContext) {
        let run = (context.saga_id, context.saga_started_at_millis);
        let mut runs = self.ingress.lock();
        let queue = runs.entry(run).or_default();
        discard_buffered_and_drain(queue);
        if queue.slots.is_empty() {
            runs.remove(&run);
        }
    }
}

impl IngressOrder {
    pub(super) fn finish_failure(&self, context: &SagaContext) {
        let mut runs = self.lock();
        let key = (context.saga_id, context.saga_started_at_millis);
        if let Some(queue) = runs.get_mut(&key) {
            queue.pending_failures = queue.pending_failures.saturating_sub(1);
            if queue.pending_failures == 0 && queue.slots.is_empty() {
                runs.remove(&key);
            }
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<(SagaId, u64), RunIngress>> {
        // Slots are written whole, so a poisoned guard is still consistent.
        self.runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

fn discard_buffered_and_drain(queue: &mut RunIngress) {
    queue.fenced = true;
    for slot in &mut queue.slots {
        if matches!(slot, IngressSlot::Ready(_)) {
            *slot = IngressSlot::Abandoned;
        }
    }
    while !matches!(queue.slots.front(), None | Some(IngressSlot::FanningOut)) {
        queue.first += 1;
        let _ = queue.slots.pop_front();
    }
}

/// Outcome of an unwind-safe `FirehosePubSub::publish_checked` call.
pub(super) enum UnwindSafePublish {
    Ok(PublishStats),
    InvalidTopic(String),
    Panicked(String),
}

/// Broadcasts a publication without letting a panicking subscriber abort the
/// process or kill the calling actor (such as `TerminalResolverActor`).
pub(super) fn publish_checked_unwind_safe(
    bus: &FirehosePubSub<Publication>,
    saga_type: &str,
    publication: &Publication,
) -> PublishStats {
    match publish_checked_result_unwind_safe(bus, saga_type, publication) {
        UnwindSafePublish::Ok(stats) => stats,
        UnwindSafePublish::InvalidTopic(_) | UnwindSafePublish::Panicked(_) => {
            PublishStats::default()
        }
    }
}

/// Broadcasts a publication, catching subscriber panics while distinguishing
/// topic validation errors from subscriber panics.
pub(super) fn publish_checked_result_unwind_safe(
    bus: &FirehosePubSub<Publication>,
    saga_type: &str,
    publication: &Publication,
) -> UnwindSafePublish {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        bus.publish_checked(saga_type, publication)
    }));
    match result {
        Ok(Ok(stats)) => UnwindSafePublish::Ok(stats),
        Ok(Err(error)) => {
            tracing::error!(
                target: "core::saga",
                event = "terminal_resolver_quarantine_broadcast_failed",
                saga_type,
                error = %error
            );
            UnwindSafePublish::InvalidTopic(error.to_string())
        }
        Err(payload) => {
            let message = payload
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                .unwrap_or("non-string panic payload")
                .to_string();
            tracing::error!(
                target: "core::saga",
                event = "terminal_resolver_quarantine_broadcast_panicked",
                saga_type,
                panic = message.as_str()
            );
            UnwindSafePublish::Panicked(message)
        }
    }
}

fn fence_and_broadcast(
    bus: &Weak<BusInner>,
    gate: &ResolverGate,
    context: &SagaContext,
    reason: &'static str,
    should_wake: bool,
) {
    if let Some(inner) = bus.upgrade() {
        let bus = SagaChoreographyBus {
            inner: Arc::clone(&inner),
        };
        bus.fence_and_broadcast_delivery(context, reason.into(), should_wake);
    } else {
        let _ = gate.raise(context, RunPhase::Quarantined);
        for start in gate.successor_starts(context) {
            let mut successor = context.next_step_unchecked(TERMINAL_RESOLVER_STEP);
            successor.saga_started_at_millis = start;
            let _ = gate.raise(&successor, RunPhase::Quarantined);
        }
    }
}

impl IngressTicket<'_> {
    /// Queues the event in publication order. On first enqueue failure, fences
    /// the run immediately while holding the ingress queue, discards all
    /// remaining buffered `Ready` slots, and broadcasts `SagaQuarantined` once.
    pub(super) fn deliver(mut self, ingress: ResolverIngress) -> IngressDelivery {
        self.filled = true;
        self.fill_ready(Box::new(ingress))
    }

    /// Abandons the ticket explicitly (for example, resolver was not selected)
    /// and fences the run exactly once.
    pub(super) fn abandon(mut self, reason: &'static str) -> IngressDelivery {
        self.filled = true;
        self.fill_abandoned(reason)
    }

    fn fill_ready(&self, ingress: Box<ResolverIngress>) -> IngressDelivery {
        let (delivery, failed) = {
            let mut runs = self.gate.ingress.lock();
            let Some(queue) = runs.get_mut(&self.run) else {
                return IngressDelivery::DroppedAndFenced;
            };
            let idx = (self.ticket - queue.first) as usize;
            if queue.fenced {
                queue.slots[idx] = IngressSlot::Abandoned;
                discard_buffered_and_drain(queue);
                if queue.slots.is_empty() {
                    runs.remove(&self.run);
                }
                return IngressDelivery::DroppedAndFenced;
            }
            queue.slots[idx] = IngressSlot::Ready(ingress);
            let mut enqueued = false;
            let mut failed_context = None;
            while !matches!(queue.slots.front(), None | Some(IngressSlot::FanningOut)) {
                let popped_ticket = queue.first;
                queue.first += 1;
                // The enqueue never blocks; holding the lock keeps the order.
                if let Some(IngressSlot::Ready(next)) = queue.slots.pop_front() {
                    match self.gate.enqueue_ingest(self.resolver, next) {
                        Ok(()) => {
                            if popped_ticket == self.ticket {
                                enqueued = true;
                            }
                        }
                        Err(context) => {
                            let should_wake = self.gate.raise(&context, RunPhase::Quarantined);
                            discard_buffered_and_drain(queue);
                            failed_context = Some((context, should_wake));
                            break;
                        }
                    }
                }
            }
            if queue.slots.is_empty() && (queue.fenced || queue.pending_failures == 0) {
                runs.remove(&self.run);
            }
            let delivery = if enqueued {
                IngressDelivery::Enqueued
            } else {
                IngressDelivery::Buffered
            };
            (delivery, failed_context)
        };
        if let Some((failed_context, should_wake)) = failed {
            fence_and_broadcast(
                &self.bus,
                self.gate,
                &failed_context,
                "terminal resolver ingress unavailable during ordered drain; reconciliation required",
                should_wake,
            );
            // If this ticket's own event was already enqueued before a
            // subsequent buffered slot failed, report `Enqueued` to `self`.
            if delivery == IngressDelivery::Enqueued {
                return IngressDelivery::Enqueued;
            }
            return IngressDelivery::DroppedAndFenced;
        }
        delivery
    }

    fn fill_abandoned(&self, reason: &'static str) -> IngressDelivery {
        let (should_fence, should_wake) = {
            let mut runs = self.gate.ingress.lock();
            let Some(queue) = runs.get_mut(&self.run) else {
                return IngressDelivery::DroppedAndFenced;
            };
            queue.slots[(self.ticket - queue.first) as usize] = IngressSlot::Abandoned;
            let should_fence = !queue.fenced;
            let should_wake = if should_fence {
                self.gate.raise(&self.context, RunPhase::Quarantined)
            } else {
                false
            };
            discard_buffered_and_drain(queue);
            if queue.slots.is_empty() {
                runs.remove(&self.run);
            }
            (should_fence, should_wake)
        };
        if should_fence {
            fence_and_broadcast(&self.bus, self.gate, &self.context, reason, should_wake);
        }
        IngressDelivery::DroppedAndFenced
    }
}

impl Drop for IngressTicket<'_> {
    fn drop(&mut self) {
        if !self.filled {
            self.filled = true;
            let _ = self.fill_abandoned(
                "terminal resolver ingress ticket dropped before delivery; reconciliation required",
            );
        }
    }
}
