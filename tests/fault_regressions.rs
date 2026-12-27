//! Consolidated `fault_regressions` integration test suite.

#[path = "fault_regressions_suites/qa_fault_remediation.rs"]
mod qa_fault_remediation;

#[cfg(all(feature = "lmdb", feature = "test-harness"))]
#[path = "fault_regressions_suites/qa_v2_fault_regressions.rs"]
mod qa_v2_fault_regressions;

#[cfg(all(feature = "lmdb", feature = "test-harness"))]
#[path = "fault_regressions_suites/qa_v3_fault_regressions.rs"]
mod qa_v3_fault_regressions;

#[cfg(all(feature = "lmdb", feature = "test-harness"))]
#[path = "fault_regressions_suites/qa_v4_fault_regressions.rs"]
mod qa_v4_fault_regressions;

#[cfg(all(feature = "lmdb", feature = "test-harness"))]
#[path = "fault_regressions_suites/qa_v5_fault_regressions.rs"]
mod qa_v5_fault_regressions;
