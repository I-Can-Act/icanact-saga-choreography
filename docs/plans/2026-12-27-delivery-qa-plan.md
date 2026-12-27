# Delivery and undo QA

The release review of `ad80802` on 2026-12-27 found six reproducible correctness issues. In two baseline runs, the six reproductions failed and six controls passed. The [maintained LMDB suite](../../tests/durability_lmdb_suites/forward_admission/delivery_edge_cases.rs) now covers all twelve cases, async handoff, storage recovery and further delivery orderings.

## Remediation and acceptance criteria

| Priority | Baseline event sequence and result | Corrected behavior |
| --- | --- | --- |
| P0 | A resolver request waited in the owner’s inbox. The resolver persisted quarantine. Processing the earlier request still ran undo once. | [Undo entry](../../src/helpers/mod.rs#L2773) requires the current released owner before intent and rechecks after persistence. A stale request produces no physical call or false acknowledgement. |
| P0 | A step returned a prepared effect after a sibling quarantined the run. The framework dispatched it once. | [Shared dispatch preparation](../../src/helpers/mod.rs#L2320) verifies the forward claim again and retains evidence on refusal. Both synchronous and suspended async tests expect zero dispatches. |
| P0 | A blocked resolver delayed a decisive balance failure. Position finished and a new order ran before the resolver caught up. | [Ordered ingress](../../src/bus/ingress.rs#L93) defers dependent triggers behind earlier failures. Previously triggered siblings can finish. Nonfatal failures still permit valid work. |
| P1 | After restart an owner replayed an unstarted undo before another participant published its stored quarantine. Reversing those publications prevented undo. | [Activation](../../src/bus/resolver_actor.rs#L1110) settles evidence, quarantine and deadlines before release. Both publication orders must result in zero undos. |
| P1 | The resolver persisted a request and the process lost its inbox before the participant recorded receipt. No undo was delivered on activation. | [Rollback recovery](../../src/resolver/mod.rs#L1540) reuses the outstanding request. Confirmed work with no undo intent runs undo once. Open intent requires reconciliation, acceptance waits, and completion resends proof if needed. |
| P1 | Low-level publication supplied balance and order completions without the position prerequisite. The run recorded success. | [Success evaluation](../../src/resolver/mod.rs#L130) requires completed paths. An early result can still count once its ancestor arrives. Test duplicate, reverse, AnyOf and quorum delivery. |
| P2 | Recovery inferred whether to execute undo from adjacent events in a vector. | The rollback plan selects one owner. Participant replay supplies evidence. Existing quarantine bundle deduplication remains separate. |
| P2 | Sync and async paths built separate handoffs without a common permission check. | Both adapters use the same prepared effect and undo decisions. Each adapter retains its own invocation and cancellation handling. |

## Follow-up QA

Testing the first fixes exposed delivery shortfalls hidden by unnecessary deferral, an early result lost on reopen and duplicate triggers when participant and resolver replay supplied the same result. The [additional checks](../../tests/durability_lmdb_suites/forward_admission/delivery_edge_cases.rs#L811) verify immediate strict errors for ready paths and one eligible trigger across restart. The store conflict regression also checks quarantine during a conditional write. Tests inspect hook counts, participant records and resolver history.

The full suite also exposed a race between an already journaled successor start and the original run’s pending quarantine. The [controlled fanout test](../../src/bus/tests.rs#L15149) now forces this ordering. The successor stops immediately and its waiter remains open until the original event can propagate the fence. The check for queued ancestors applies only to an already journaled start. Actual late effect evidence keeps its existing escalation path.

Run from the repository root with the locked dependencies cached.

```sh
cargo test --locked --offline --all-features --test durability_lmdb delivery_edge_cases -- --test-threads=1
cargo test --locked --offline --no-fail-fast
cargo test --locked --offline --all-features --no-fail-fast
cargo clippy --locked --offline --all-targets --all-features -- -D warnings
cargo fmt --all -- --check
git diff --check
```

The new restart tests drop volatile inboxes, reopen temporary LMDB stores and seed records at selected interruption points. They count business calls without invoking external services. Power loss, multiple writer processes and sustained load require separate deployment tests. See the [operations guide](../operations.md#startup-order) for startup and reconciliation requirements.
