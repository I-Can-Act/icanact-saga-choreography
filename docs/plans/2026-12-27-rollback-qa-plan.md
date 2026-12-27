# Rollback and admission QA

The six findings below describe `1fe48ce` on 27 December 2026. The fixes are in the working tree. Public types, archive tags and store formats are unchanged. See [operating rules](../operations.md#ordered-rollback-and-timeouts) and [upgrade precautions](../migration.md#rollback-and-step-admission-changes-after-1fe48ce).

## Findings and remediation

| Priority | Reproduction on the original revision | Implemented behavior |
| --- | --- | --- |
| P0 · A | [Balance failed](../../tests/durability_lmdb_suites/forward_admission/rollback_edge_cases.rs#L173) while position remained a viable alternative. A late balance completion triggered order once, including after reopen or an accepted-step timeout. | [Admission](../../src/bus/admission.rs#L861) retains the first step disposition. Contradictory results reach the resolver without starting order. An effect can still require quarantine. A healthy alternative can still win. |
| P0 · B | [Balance owned rollback](../../tests/durability_lmdb_suites/forward_admission/rollback_edge_cases.rs#L74). Position acknowledged before its request, then balance acknowledged. One request and two acknowledgements produced ordinary failure, including across restart. | [The resolver](../../src/resolver/mod.rs#L2005) quarantines undo progress from a queued owner. Only the outstanding owner can advance the queue. |
| P1 · C | [An early position undo start](../../tests/durability_lmdb_suites/forward_admission/rollback_edge_cases.rs#L352) suppressed recovery of its later request after inbox loss. | The conflict quarantines immediately and stays fenced on reopen. The control delivers one lost request. |
| P1 · D | [Balance depended on position](../../tests/durability_lmdb_suites/forward_admission/rollback_edge_cases.rs#L111). When evidence arrived in reverse order, rollback requested position first. | [Undo selection](../../src/resolver/mod.rs#L3126) protects transitive prerequisites. Both arrival orders request balance first, then position. A newly discovered effect that conflicts with an issued prerequisite undo requires reconciliation. |
| P1 · E | [Position accepted, balance finished, then position finished](../../tests/durability_lmdb_suites/forward_admission/rollback_edge_cases.rs#L288). Rollback incorrectly requested balance first. | [First confirmed completion](../../src/resolver/mod.rs#L2446) moves the potential obligation to its completion position. Duplicate results preserve that order. |
| P2 | [Undeclared progress](../../tests/durability_lmdb_suites/forward_admission/rollback_edge_cases.rs#L404) after an admitted start reported a rejected start. | [AdmissionRejected](../../src/bus/mod.rs#L1083) reports event rejection and preserves the specific reason. |

## Execution and architecture

1. T1 moved the reproductions into the [maintained LMDB suite](../../tests/durability_lmdb_suites/forward_admission/rollback_edge_cases.rs). The initial run reproduced all nine failing assertions and passed all five controls.
2. T2 and T5 changed failed-step admission and diagnostics. The failed-branch, timeout, reopen and diagnostic cases passed before the rollback changes.
3. T3 replaced two sets of potential undo owners in admission with [one recorded request and its release state](../../src/bus/admission.rs#L186). The actor uses the [resolver's progress check](../../src/resolver/mod.rs#L1109). The participant still owns durable execution evidence. Tests that previously acknowledged a queued step now either expect escalation or wait for its actual request.
4. T4 uses the [declared dependencies](../../src/resolver/mod.rs#L133) to select the next eligible owner. The first implementation incorrectly applied the late-effect check to a recorded legacy queue. The [legacy recovery regression](../../src/bus/tests.rs#L8010) caught this. Only new evidence triggers that check. A different recorded and computed head still requires reconciliation.
5. T6 added [resolver edge cases](../../src/resolver/tests.rs#L6412) and expanded the managed tests to include reentrant failure delivery, compensable contradictions, duplicate evidence, and full rollback across reopen.

## Verification

On macOS arm64 with Rust 1.99.0, the default suite passed 983 tests and the all-feature suite passed 1,303. The counts overlap and include doctests. Neither suite had failures or ignored tests. All 16 LMDB and four resolver edge cases passed. Strict Clippy, formatting and whitespace checks passed.

Run from the repository root with locked dependencies cached.

```sh
cargo test --locked --offline --all-features --lib --test durability_lmdb rollback_edge_cases -- --test-threads=1
cargo test --locked --offline --no-fail-fast
cargo test --locked --offline --all-features --no-fail-fast
cargo clippy --locked --offline --all-targets --all-features -- -D warnings
cargo fmt --all -- --check
git diff --check
```

The tests use temporary stores and controlled inboxes. They inject contradictory reports through the public low-level API. They count requests and calls to managed business code. They do not certify external transactions, provider idempotency, multiple writers, power loss or sustained load. Review existing receipts before deployment. Closed histories are not automatically rewritten.
