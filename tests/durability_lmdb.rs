//! Consolidated `durability_lmdb` integration test suite.

#[path = "durability_lmdb_suites/durability_lmdb_integration.rs"]
mod durability_lmdb_integration;

#[path = "durability_lmdb_suites/qa_shared_lmdb_edge_cases.rs"]
mod qa_shared_lmdb_edge_cases;

#[path = "durability_lmdb_suites/forward_admission.rs"]
mod forward_admission;
