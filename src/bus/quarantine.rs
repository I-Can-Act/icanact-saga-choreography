use std::collections::BTreeMap;
use std::ops::Bound;

use crate::{SagaContext, SagaId};

type QuarantineKey = (SagaId, u64);

/// Single source of truth for quarantined runs, their journal durability, and
/// pending retry entries.
///
/// Accessed as a leaf lock shared between `ResolverGate` and `AdmissionIndex`:
/// never perform journal I/O or acquire `admission` or `BusState` while held.
/// Invariant: every key in `pending` exists in `runs` with value `false`.
#[derive(Default)]
pub(super) struct QuarantineLedger {
    /// Every quarantined run -> whether its `SagaQuarantined` row is proven in the journal.
    runs: BTreeMap<QuarantineKey, bool>,
    /// Unproven runs awaiting a journal retry, with the context the fence row needs.
    pending: BTreeMap<QuarantineKey, SagaContext>,
    /// Last retried key: retries rotate so one poison entry cannot starve others.
    cursor: Option<QuarantineKey>,
}

impl QuarantineLedger {
    /// Records a run as quarantined without downgrading an already-durable entry.
    pub(super) fn record(&mut self, saga_id: SagaId, started_at_millis: u64) {
        self.runs
            .entry((saga_id, started_at_millis))
            .or_insert(false);
    }

    /// Marks a run's quarantine row as proven durable and drops any pending retry.
    pub(super) fn mark_durable(&mut self, saga_id: SagaId, started_at_millis: u64) {
        let key = (saga_id, started_at_millis);
        self.runs.insert(key, true);
        self.pending.remove(&key);
    }

    /// Records a run and queues a retry context unless its quarantine is already durable.
    pub(super) fn track_pending(&mut self, context: &SagaContext) {
        let key = (context.saga_id, context.saga_started_at_millis);
        let durable = self.runs.entry(key).or_insert(false);
        if !*durable {
            self.pending.entry(key).or_insert_with(|| context.clone());
        }
    }

    /// Removes a run from both `runs` and `pending`.
    pub(super) fn remove(&mut self, saga_id: SagaId, started_at_millis: u64) -> bool {
        let key = (saga_id, started_at_millis);
        self.pending.remove(&key);
        self.runs.remove(&key).is_some()
    }

    pub(super) fn contains(&self, saga_id: SagaId, started_at_millis: u64) -> bool {
        self.runs.contains_key(&(saga_id, started_at_millis))
    }

    pub(super) fn is_durable(&self, saga_id: SagaId, started_at_millis: u64) -> bool {
        self.runs
            .get(&(saga_id, started_at_millis))
            .copied()
            .unwrap_or(false)
    }

    pub(super) fn is_pending(&self, saga_id: SagaId, started_at_millis: u64) -> bool {
        self.pending.contains_key(&(saga_id, started_at_millis))
    }

    pub(super) fn pending_len(&self) -> usize {
        self.pending.len()
    }

    pub(super) fn has_older(&self, saga_id: SagaId, started_at_millis: u64) -> bool {
        self.runs
            .range((saga_id, 0)..(saga_id, started_at_millis))
            .next()
            .is_some()
    }

    pub(super) fn has_newer(&self, saga_id: SagaId, started_at_millis: u64) -> bool {
        self.runs
            .range((
                Bound::Excluded((saga_id, started_at_millis)),
                Bound::Included((saga_id, u64::MAX)),
            ))
            .next()
            .is_some()
    }

    pub(super) fn has_any(&self, saga_id: SagaId) -> bool {
        self.runs
            .range((saga_id, 0)..=(saga_id, u64::MAX))
            .next()
            .is_some()
    }

    pub(super) fn has_at_or_before(&self, saga_id: SagaId, started_at_millis: u64) -> bool {
        self.runs
            .range((saga_id, 0)..=(saga_id, started_at_millis))
            .next()
            .is_some()
    }

    /// Returns the next pending context in rotating key order and advances the cursor.
    pub(super) fn next_pending(&mut self) -> Option<SagaContext> {
        let (key, context) = self
            .cursor
            .and_then(|cursor| {
                self.pending
                    .range((Bound::Excluded(cursor), Bound::Unbounded))
                    .next()
            })
            .or_else(|| self.pending.first_key_value())?;
        self.cursor = Some(*key);
        Some(context.clone())
    }

    /// Iterates over quarantined run start timestamps recorded for `saga_id`.
    pub(super) fn starts(&self, saga_id: SagaId) -> impl Iterator<Item = u64> + '_ {
        self.runs
            .range((saga_id, 0)..=(saga_id, u64::MAX))
            .map(|(&(_, started), _)| started)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx(id: u64, started: u64) -> SagaContext {
        SagaContext::from_parts_unchecked(
            SagaId::new(id),
            "ledger_test",
            "step",
            0,
            0,
            0,
            0,
            0,
            [0; 32],
            started,
            started,
        )
    }

    #[test]
    fn durable_never_downgrades() {
        let mut ledger = QuarantineLedger::default();
        let c = ctx(1, 100);
        ledger.mark_durable(c.saga_id, c.saga_started_at_millis);
        ledger.record(c.saga_id, c.saga_started_at_millis);
        ledger.track_pending(&c);
        assert!(ledger.contains(c.saga_id, c.saga_started_at_millis));
        assert!(ledger.is_durable(c.saga_id, c.saga_started_at_millis));
        assert!(!ledger.is_pending(c.saga_id, c.saga_started_at_millis));
        assert_eq!(ledger.pending_len(), 0);
    }

    #[test]
    fn mark_durable_clears_pending() {
        let mut ledger = QuarantineLedger::default();
        let c = ctx(2, 200);
        ledger.track_pending(&c);
        assert!(ledger.is_pending(c.saga_id, c.saga_started_at_millis));
        assert!(!ledger.is_durable(c.saga_id, c.saga_started_at_millis));
        assert_eq!(ledger.pending_len(), 1);

        ledger.mark_durable(c.saga_id, c.saga_started_at_millis);
        assert!(ledger.contains(c.saga_id, c.saga_started_at_millis));
        assert!(ledger.is_durable(c.saga_id, c.saga_started_at_millis));
        assert!(!ledger.is_pending(c.saga_id, c.saga_started_at_millis));
        assert_eq!(ledger.pending_len(), 0);
        assert!(ledger.next_pending().is_none());
    }

    #[test]
    fn rotation_visits_all_entries_past_failing_one() {
        let mut ledger = QuarantineLedger::default();
        let a = ctx(1, 100);
        let b = ctx(1, 200);
        let c = ctx(2, 100);
        ledger.track_pending(&a);
        ledger.track_pending(&b);
        ledger.track_pending(&c);

        let keys: Vec<_> = (0..6)
            .map(|_| {
                let next = ledger.next_pending().unwrap();
                (next.saga_id.get(), next.saga_started_at_millis)
            })
            .collect();
        assert_eq!(
            keys,
            vec![(1, 100), (1, 200), (2, 100), (1, 100), (1, 200), (2, 100)]
        );

        // Removing the current entry does not reset rotation past the remaining ones.
        ledger.mark_durable(c.saga_id, c.saga_started_at_millis);
        let wrapped = ledger.next_pending().unwrap();
        assert_eq!(
            (wrapped.saga_id.get(), wrapped.saga_started_at_millis),
            (1, 100)
        );
        let second = ledger.next_pending().unwrap();
        assert_eq!(
            (second.saga_id.get(), second.saga_started_at_millis),
            (1, 200)
        );
    }

    #[test]
    fn remove_clears_both_maps() {
        let mut ledger = QuarantineLedger::default();
        let c = ctx(3, 300);
        ledger.track_pending(&c);
        assert!(ledger.remove(c.saga_id, c.saga_started_at_millis));
        assert!(!ledger.contains(c.saga_id, c.saga_started_at_millis));
        assert!(!ledger.is_durable(c.saga_id, c.saga_started_at_millis));
        assert!(!ledger.is_pending(c.saga_id, c.saga_started_at_millis));
        assert_eq!(ledger.pending_len(), 0);
        assert!(!ledger.remove(c.saga_id, c.saga_started_at_millis));
    }

    #[test]
    fn older_and_newer_are_exact_at_boundary() {
        let mut ledger = QuarantineLedger::default();
        let id = SagaId::new(10);
        ledger.record(SagaId::new(9), u64::MAX);
        ledger.record(id, 100);
        ledger.record(SagaId::new(11), 0);

        assert!(!ledger.has_older(id, 0));
        assert!(!ledger.has_older(id, 100));
        assert!(ledger.has_older(id, 101));

        assert!(ledger.has_newer(id, 99));
        assert!(!ledger.has_newer(id, 100));
        assert!(!ledger.has_newer(id, u64::MAX));

        assert!(!ledger.has_at_or_before(id, 99));
        assert!(ledger.has_at_or_before(id, 100));
        assert!(ledger.has_at_or_before(id, 101));

        assert!(!ledger.has_any(SagaId::new(8)));
        assert!(ledger.has_any(id));
        assert_eq!(ledger.starts(id).collect::<Vec<_>>(), vec![100]);
    }
}
