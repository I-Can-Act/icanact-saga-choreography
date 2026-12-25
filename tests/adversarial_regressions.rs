//! Consolidated `adversarial_regressions` integration test suite.
mod support;

#[path = "adversarial_regressions_suites/qa_adversarial_remediation.rs"]
mod qa_adversarial_remediation;

#[cfg(all(feature = "lmdb", feature = "test-harness"))]
#[path = "adversarial_regressions_suites/qa_v2_adversarial_regressions.rs"]
mod qa_v2_adversarial_regressions;

#[cfg(all(feature = "lmdb", feature = "test-harness"))]
#[path = "adversarial_regressions_suites/qa_v3_adversarial_regressions.rs"]
mod qa_v3_adversarial_regressions;

#[cfg(all(feature = "lmdb", feature = "test-harness"))]
#[path = "adversarial_regressions_suites/qa_v4_adversarial_regressions.rs"]
mod qa_v4_adversarial_regressions;

#[cfg(all(feature = "lmdb", feature = "test-harness"))]
#[path = "adversarial_regressions_suites/qa_v5_adversarial_regressions.rs"]
mod qa_v5_adversarial_regressions;

