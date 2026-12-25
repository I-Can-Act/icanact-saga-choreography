//! One durable resolver journal belongs to one saga type.

use std::sync::Arc;

use icanact_saga_choreography::*;

define_saga_workflow_contract! {
    struct Orders { saga_type: "orders", first_step: a, failure_authority: any, success_criteria: all_of [a],
        overall_timeout_ms: 60_000, stalled_timeout_ms: 60_000,
        steps: { a => { participant: "a", depends_on: on_start } } }
}
define_saga_workflow_contract! {
    struct Refunds { saga_type: "refunds", first_step: a, failure_authority: any, success_criteria: all_of [a],
        overall_timeout_ms: 60_000, stalled_timeout_ms: 60_000,
        steps: { a => { participant: "a", depends_on: on_start } } }
}

/// Sharing used to be accepted while the journal was empty, and then blocked both
/// resolvers from attaching after a restart with unresolved sagas.
#[test]
fn a_journal_in_use_by_another_saga_type_is_refused_at_attach() {
    let bus = SagaChoreographyBus::new();
    let shared = Arc::new(InMemoryTerminalResolverJournal::default());
    bus.attach_durable_terminal_resolver_for_contract::<Orders, _>("r", Arc::clone(&shared))
        .unwrap();
    // Attaching the same resolver again stays idempotent.
    bus.attach_durable_terminal_resolver_for_contract::<Orders, _>("r", Arc::clone(&shared))
        .unwrap();

    let error = bus
        .attach_durable_terminal_resolver_for_contract::<Refunds, _>("r", shared)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("already used by saga_type=orders"),
        "{error}"
    );

    // The refusal leaves the type free to attach with its own journal.
    bus.attach_durable_terminal_resolver_for_contract::<Refunds, _>(
        "r",
        Arc::new(InMemoryTerminalResolverJournal::default()),
    )
    .unwrap();
}

#[test]
fn concurrent_attaches_of_one_journal_have_one_winner() {
    for _ in 0..50 {
        let bus = SagaChoreographyBus::new();
        let shared = Arc::new(InMemoryTerminalResolverJournal::default());
        let gate = std::sync::Barrier::new(2);
        let (orders, refunds) = std::thread::scope(|scope| {
            let orders = scope.spawn(|| {
                gate.wait();
                bus.attach_durable_terminal_resolver_for_contract::<Orders, _>(
                    "r",
                    Arc::clone(&shared),
                )
            });
            let refunds = scope.spawn(|| {
                gate.wait();
                bus.attach_durable_terminal_resolver_for_contract::<Refunds, _>(
                    "r",
                    Arc::clone(&shared),
                )
            });
            (orders.join().unwrap(), refunds.join().unwrap())
        });
        assert!(
            orders.is_ok() != refunds.is_ok(),
            "orders={orders:?} refunds={refunds:?}"
        );
        let error = orders.err().or(refunds.err()).unwrap();
        assert!(
            error.to_string().contains("already used by saga_type="),
            "{error}"
        );
    }
}
