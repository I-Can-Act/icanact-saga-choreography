//! Consolidated `lifecycle_e2e` integration test suite.
mod support;

#[path = "lifecycle_e2e_suites/async_participant_integration.rs"]
mod async_participant_integration;

#[cfg(feature = "test-harness")]
#[path = "lifecycle_e2e_suites/async_workflow_lifecycle_e2e.rs"]
mod async_workflow_lifecycle_e2e;

#[path = "lifecycle_e2e_suites/fixtures_selftest.rs"]
mod fixtures_selftest;

#[path = "lifecycle_e2e_suites/order_lifecycle_e2e.rs"]
mod order_lifecycle_e2e;

#[path = "lifecycle_e2e_suites/parallel_failure.rs"]
mod parallel_failure;

#[cfg(feature = "test-harness")]
#[path = "lifecycle_e2e_suites/saga_testkit_smoke.rs"]
mod saga_testkit_smoke;

