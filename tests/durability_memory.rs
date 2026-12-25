//! Consolidated `durability_memory` integration test suite.
// Each test crate uses only a subset of the re-exports in `tests/support/mod.rs`.
#[allow(unused_imports)]
mod support;

#[path = "durability_memory_suites/durability_in_memory.rs"]
mod durability_in_memory;

#[path = "durability_memory_suites/durability_integration.rs"]
mod durability_integration;

#[path = "durability_memory_suites/qa_review_durability.rs"]
mod qa_review_durability;

#[path = "durability_memory_suites/qa_rechallenge_durability.rs"]
mod qa_rechallenge_durability;

#[path = "durability_memory_suites/qa_review_state.rs"]
mod qa_review_state;

#[path = "durability_memory_suites/qa_remediation_state.rs"]
mod qa_remediation_state;

#[path = "durability_memory_suites/qa_rechallenge_state.rs"]
mod qa_rechallenge_state;

#[path = "durability_memory_suites/qa_review4_state.rs"]
mod qa_review4_state;

#[path = "durability_memory_suites/qa_review_helpers.rs"]
mod qa_review_helpers;

#[path = "durability_memory_suites/qa_remediation_helpers.rs"]
mod qa_remediation_helpers;

#[path = "durability_memory_suites/qa_rechallenge_helpers.rs"]
mod qa_rechallenge_helpers;

#[path = "durability_memory_suites/qa_review5_helpers.rs"]
mod qa_review5_helpers;

#[path = "durability_memory_suites/qa_review4_participants.rs"]
mod qa_review4_participants;

#[path = "durability_memory_suites/qa_remediation_workflows.rs"]
mod qa_remediation_workflows;

#[path = "durability_memory_suites/qa_remediation_integration.rs"]
mod qa_remediation_integration;

