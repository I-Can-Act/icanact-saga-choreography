//! Consolidated `bus_resolver` integration test suite.

#[path = "bus_resolver_suites/bus_drop_deadlock.rs"]
mod bus_drop_deadlock;

#[path = "bus_resolver_suites/contract_ownership.rs"]
mod contract_ownership;

#[path = "bus_resolver_suites/start_backpressure.rs"]
mod start_backpressure;

#[path = "bus_resolver_suites/resolver_journal_ownership.rs"]
mod resolver_journal_ownership;

#[cfg(feature = "lmdb")]
#[path = "bus_resolver_suites/r29_journal_sequence.rs"]
mod r29_journal_sequence;

#[path = "bus_resolver_suites/qa_review_bus.rs"]
mod qa_review_bus;

#[path = "bus_resolver_suites/qa_remediation_bus.rs"]
mod qa_remediation_bus;

#[path = "bus_resolver_suites/qa_rechallenge_bus.rs"]
mod qa_rechallenge_bus;

#[path = "bus_resolver_suites/qa_review4_bus.rs"]
mod qa_review4_bus;

#[path = "bus_resolver_suites/qa_review5_bus.rs"]
mod qa_review5_bus;

#[path = "bus_resolver_suites/qa_review_resolver.rs"]
mod qa_review_resolver;

#[path = "bus_resolver_suites/qa_remediation_resolver.rs"]
mod qa_remediation_resolver;

#[path = "bus_resolver_suites/qa_remediation_resolver_journal.rs"]
mod qa_remediation_resolver_journal;
