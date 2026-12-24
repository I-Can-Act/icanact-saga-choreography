use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, Weak};

use icanact_core::local_sync;

use super::admission::{ResolverGate, RunPhase};
use super::resolver_actor::TerminalResolverActor;
use super::{BusInner, MAX_RUN_INGRESS_INFLIGHT, Publication, SagaChoreographyBus};
use crate::{SagaChoreographyEvent, SagaContext, SagaId};

/// An event and the workflow steps its fanout reached.
#[derive(Clone, Debug)]
pub(super) struct ResolverIngress {
    pub(super) event: SagaChoreographyEvent,
    pub(super) delivered_steps: HashSet<Box<str>>,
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

#[derive(Default)]
struct RunIngress {
    /// Ticket of the front slot.
    first: u64,
    slots: VecDeque<IngressSlot>,
}

enum IngressSlot {
    FanningOut,
    Ready(Box<ResolverIngress>),
    Abandoned,
}

/// Place of one publication in its run. Dropping it unfilled (fanout panicked or
/// the resolver was not selected) lets later events pass and fences any buffered
/// event whose resolver enqueue fails.
pub(super) struct IngressTicket<'a> {
    gate: &'a ResolverGate,
    bus: Weak<BusInner>,
    resolver: &'a local_sync::SyncActorRef<TerminalResolverActor>,
    run: (SagaId, u64),
    ticket: u64,
    filled: bool,
}

impl ResolverGate {
    pub(super) fn open_ingress<'a>(
        &'a self,
        bus: Weak<BusInner>,
        resolver: &'a local_sync::SyncActorRef<TerminalResolverActor>,
        context: &SagaContext,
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
        let ticket = queue.first + queue.slots.len() as u64;
        queue.slots.push_back(IngressSlot::FanningOut);
        Ok(IngressTicket {
            gate: self,
            bus,
            resolver,
            run,
            ticket,
            filled: false,
        })
    }
}

impl IngressOrder {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<(SagaId, u64), RunIngress>> {
        // Slots are written whole, so a poisoned guard is still consistent.
        self.runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl IngressTicket<'_> {
    /// Queues the event in publication order. `false` means the resolver refused
    /// an event of this run, which the caller must fence.
    pub(super) fn deliver(mut self, ingress: ResolverIngress) -> bool {
        self.filled = true;
        self.fill(IngressSlot::Ready(Box::new(ingress)))
    }

    fn fill(&self, slot: IngressSlot) -> bool {
        let mut failed_contexts = Vec::new();
        {
            let mut runs = self.gate.ingress.lock();
            let Some(queue) = runs.get_mut(&self.run) else {
                return false;
            };
            queue.slots[(self.ticket - queue.first) as usize] = slot;
            while !matches!(queue.slots.front(), None | Some(IngressSlot::FanningOut)) {
                queue.first += 1;
                // The enqueue never blocks; holding the lock keeps the order.
                if let Some(IngressSlot::Ready(ingress)) = queue.slots.pop_front()
                    && let Err(failed_context) = self.gate.enqueue_ingest(self.resolver, ingress)
                {
                    failed_contexts.push(failed_context);
                }
            }
            if queue.slots.is_empty() {
                runs.remove(&self.run);
            }
        }
        if failed_contexts.is_empty() {
            return true;
        }
        let inner = self.bus.upgrade();
        for failed_context in failed_contexts {
            let reason = "terminal resolver ingress unavailable during ordered drain; reconciliation required";
            if let Some(inner) = &inner {
                let bus = SagaChoreographyBus {
                    inner: Arc::clone(inner),
                };
                let quarantine = bus.fence_delivery(&failed_context, reason.into());
                let diagnostic = Publication {
                    event: quarantine,
                    delivered_steps: Mutex::default(),
                };
                let _ = bus
                    .inner
                    .bus
                    .publish_checked(failed_context.saga_type.as_ref(), &diagnostic);
            } else {
                self.gate.raise(&failed_context, RunPhase::Quarantined);
            }
        }
        false
    }
}

impl Drop for IngressTicket<'_> {
    fn drop(&mut self) {
        if !self.filled {
            self.fill(IngressSlot::Abandoned);
        }
    }
}
