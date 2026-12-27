# Production QA and remediation plan for restart and admission

## Implementation and follow-up QA

**A–H are implemented in the working tree.** The original release blockers below no longer reproduce in the maintained tests. The release decision and original counts in the historical section describe the earlier snapshot. See the [migration notes](../migration.md#unreleased-changes-after-0c9b3f8) for changes to recovery, error handling and delivery counts.

The Linux x86-64 worker passed **973 default tests** and **1,252 all-feature tests**, including doctests. The suites overlap. Both runs had zero failures and zero ignored tests. Formatting, whitespace, the all-feature library check and strict all-target Clippy also passed. The 17 [restart tests](../../tests/durability_lmdb_suites/forward_admission/restart.rs) ran both independently of the full suite and within it.

| Change | Verified behavior |
| --- | --- |
| A, G · [Recovery publication](../../src/durability/recovery.rs#L1386) | Old delivery markers cannot mask a missing durable quarantine. Child processes exit before publication, behind an earlier ticket, after enqueue and after commit. Each case reopens twice. Recovery retains one quarantine, never records success, and counts positive deliveries only. [A read error](../../src/bus/tests.rs#L2961) is surfaced and retry succeeds. |
| B · [Activation](../../src/bus/resolver_actor.rs#L1242) | Both publication orders suppress work on a quarantined run. A healthy trigger retains its payload and runs once across reopen. [Queued async delivery](../../tests/durability_lmdb_suites/forward_admission/restart.rs#L687) cannot consume the dependency latch before activation. |
| C, D · [Admission](../../src/bus/admission.rs#L1819) | Pending quarantine blocks later starts and previously queued successor work. An earlier triggered sibling can settle after decisive failure. Its result cannot start an additional dependent. Tests cover held failure before and after reopen, journal outage, retry and capacity pressure. |
| E, F · [Step membership](../../tests/bus_resolver_suites/contract_ownership.rs#L280) and [owner evidence](../../tests/durability_lmdb_suites/durability_lmdb_integration.rs#L2015) | Undeclared clean failures lose authority. Possible effects cause immediate quarantine admission and are retained by the resolver. Recovery rejects contradictory execution owners while ignoring dependency receipt names. |
| H · [Evidence interpretation](../../src/durability/recovery.rs#L779) | The existing evidence fold supplies forward and undo intent, quarantine and confirmation. Recovery retains attempt-local and ordering details. [Rejection and undo](../../tests/durability_lmdb_suites/durability_lmdb_integration.rs#L1254), late proof, renewal, compaction and reopen cases passed. |

The initial red run reproduced A–G and premature delivery of a healthy trigger. Follow-up QA caught [repeated compensation metadata](../../tests/fault_regressions_suites/qa_v5_fault_regressions.rs#L1686) and [queued work after an undeclared effect](../../tests/durability_lmdb_suites/forward_admission/restart.rs#L738). Both failed before their fixes and passed afterward. A queued quarantine is now distinct from an append that needs retry, so earlier tickets do not manufacture a second fence.

**Deployment scope.** The tests use controlled inboxes, actors, temporary stores and process exits. They do not establish external provider idempotency, power-loss durability, multi-process writer coordination or sustained-load behavior. Rehearse the upgrade with the deployment's actual effect adapter, retained journals and single-writer configuration. No storage format change is required.

## Original QA decision before implementation

**Hold release.** A process exit can turn a durable participant quarantine into a successful saga. Two other sequences let managed business code run despite unresolved uncertainty. Fix these three P0s before deploying the reviewed working tree.

Reviewed on 2026-12-27 against `0c9b3f8` **plus the uncommitted changes** including [forward admission](../../tests/durability_lmdb_suites/forward_admission.rs). The source line numbers below refer to the original review snapshot. The [earlier review](2026-12-27-post-remediation-qa.md) describes different failure sequences. Its eleven regression tests still pass.

| Priority | Findings | Release decision |
| --- | --- | --- |
| P0 | A · Lost quarantine on restart, B · Forward execution during recovery, C · Newer run starts despite quarantine | Block release. Each reproduced with the built-in LMDB stores. |
| P1 | D · New work after decisive failure, E · Undeclared step can force rollback, F · Valid but wrong recovery registration | Resolve before using the affected paths or demonstrate that the deployment excludes them. |
| P2 | G · Misleading replay count, H · Duplicate interpretation of participant evidence | Fix G alongside replay changes. Keep H separate from behavior fixes. |

Severity reflects consequence and preconditions. A–G have executable reproductions. H is a maintenance risk from source review. Execution counts measure calls to `execute_step`. No external transaction was issued.

## Release blockers

### A · P0 · The replay marker outlives the message

[Restart reproduction and control](2026-12-27-restart-qa-repros.rs#L236) · A restored AnyOf run had a quarantined position participant and a confirmed balance result. During balance replay, a callback published the position quarantine behind the earlier ticket. The child exited before that ticket finished. Both stores were then reopened.

| Exit point | Participant marked published | Resolver at exit | Next startup |
| --- | --- | --- | --- |
| Immediately before nested replay | No | Start only | Quarantine recovered, no success |
| Immediately after nested replay returned 1 | Yes | Start only | Zero quarantine events replayed. Journal ended with `SagaStarted → StepCompleted → SagaCompleted` |

[Buffered ingress counts as delivery](../../src/bus/mod.rs#L2129). [The publisher persists a dedupe key](../../src/durability/recovery.rs#L1415) on that count. [Collection suppresses quarantine](../../src/durability/recovery.rs#L1513) using only the key, even when the resolver has no durable fence. [Live participant publication](../../src/support.rs#L1817) uses the same rule.

**Fix first.** For durable workflows, treat an existing publication marker as a hint. Always surface unresolved local quarantine to recovery. Suppress it only with positive proof of the exact run's durable resolver quarantine. If proof is unavailable, replay idempotently or fail activation on a read error. Apply the rule at both collection and publication, including old markers. Preserve explicitly reconciled history. Avoid a synchronous wait inside a subscriber, which can block the ticket needed for progress.

**Exit check.** Exercise process exits before publish, after buffering, after enqueue and after resolver commit. Include preexisting markers, failed appends, panic and async cancellation. Reopen twice. Require a durable fence, no ordinary success or success waiter, and no repeated business execution. A proven fence must avoid duplicate notifications.

### B · P0 · Participant recovery order determines whether an order executes

[Ordering reproduction and reverse-order control](2026-12-27-restart-qa-repros.rs#L72) · Both participant histories were collected before publication. Replaying a confirmed position result first triggered one order while the balance quarantine was still waiting to be published. The resolver recorded `SagaStarted → StepCompleted → StepStarted → StepCompleted → SagaQuarantined`. Publishing quarantine first and draining the resolver produced zero calls.

[Admission](../../src/bus/mod.rs#L1938) gives special recovery routing to compensation requests. Recovered completions still reach subscribers. [Forward permission](../../src/bus/admission.rs#L1746) accepts a restored ready start without checking activation. [Activation](../../src/bus/resolver_actor.rs#L1118) holds resolver outputs, leaving participant triggers outside that boundary.

**Fix.** Ingest recovered forward results as evidence first. Use the existing activation boundary to release eligible dependency triggers only after all recovery evidence, fences and timeouts have been applied. Preserve the original payload and identity. Recheck permission at managed entry. Simply discarding pre-activation triggers would strand healthy workflows. Keep necessary compensation and quarantine delivery available.

**Exit check.** Permute publication and inbox order for success, pending rollback, quarantine and timeout. Before activation require zero new business calls. After activation require zero for fenced runs and exactly one for a healthy ready dependent, including after another restart. Cover sync and async ingress.

### C · P0 · An accepted quarantine fails to block a newer run of the same ID

[Successor reproduction and control](2026-12-27-restart-qa-repros.rs#L174) · An unrelated terminal callback paused the resolver. Quarantine for a completed run returned 4/4 deliveries. A new start with the same ID and a later token also returned 4/4. Its participant executed once. The successor journal ended with `SagaStarted → SagaQuarantined → StepStarted → StepCompleted`. Waiting for the old quarantine to persist prevented admission.

[Quarantine admission](../../src/bus/admission.rs#L1819) stops only the old run entry. [Start refusal](../../src/bus/admission.rs#L1054) and [forward permission](../../src/bus/admission.rs#L1715) consult the shared ledger for cross-run uncertainty. The ledger has yet to learn about this quarantine.

**Fix.** Record the pending stop in the existing [quarantine ledger](../../src/bus/quarantine.rs#L15) under admission synchronization before fanout. Use the same fact for later starts and for already-admitted successors at claim and confirmation. Preserve ordered persistence, successor propagation and waiter handling. Verify the resolver's [retain-only path](../../src/bus/resolver_actor.rs#L1211) still persists and notifies when it observes an early fence. Keep locks out of callbacks.

**Exit check.** Block both a subsequent start and a queued successor trigger while the old quarantine is pending. Exercise enqueue failure, failed append, retry, eviction pressure and reopen. Other IDs and types must progress. Never report durable confirmation from the pending flag.

## Conditional risks and cleanup

| ID | Evidence and consequence | Smallest change and acceptance test |
| --- | --- | --- |
| **D · P1** | [Held failure](2026-12-27-restart-qa-repros.rs#L126). Required balance failed and was journaled. Position completed later, making order ready for the first time. Order executed once and the resolver requested compensation. [Held failure](../../src/resolver/mod.rs#L3299) still permits [new expectations](../../src/resolver/mod.rs#L3328) until [rollback begins](../../src/bus/resolver_actor.rs#L1302). This is a policy gap before rollback. The reproduction observed an undo request, not a lost undo. | Once success is impossible, stop issuing new dependent triggers. Continue settling started and accepted work. Clear expectations for suppressed work so rollback cannot wait on it. Check zero new order calls, timely undo of the position effect, first-failure preservation and continued progress for a nonfatal branch failure. |
| **E · P1** | [Undeclared failure](2026-12-27-restart-qa-repros.rs#L382). A known publisher sent a failure for `retired_step` on a known run. It reached 3/3 destinations. Both declared AnyOf branches then completed, yet the journal recorded a compensation request. [Context checks](../../src/bus/mod.rs#L3541) omit membership and [AnyParticipant](../../src/resolver/mod.rs#L33) accepts the name. Requires stale or misrouted input. | Check live step progress against the existing registered step set before fanout. Reject an unknown clean failure with a typed error and no rollback. Preserve unknown effect evidence for reconciliation. Keep resolver-authored events and quarantine separate. Test strict and best-effort publication, renamed steps and historical replay. |
| **F · P1** | [Wrong declared step](2026-12-27-restart-qa-repros.rs#L346). The position store contained one confirmed result. Passing the valid balance name returned `Ok(0)`. Position returned `Ok(1)` on the same support. [Setup](../../src/bus/mod.rs#L1411) checks declaration, while [collection](../../src/durability/recovery.rs#L1948) silently skips the mismatched result. A wiring error can hide completed work. | When owner-bearing evidence contradicts the requested step, fail recovery before hydration or publication. Exclude dependency receipts and resolver contexts from owner inference. Test a wrong valid name, an empty store, matching evidence, accepted work and multi-workflow stores. |
| **G · P2** | [Replay count](2026-12-27-restart-qa-repros.rs#L406). On reopen, replaying a completion for a successful run returned 1 with an empty inbox and unchanged journal. [Ignored publication](../../src/bus/mod.rs#L1963) returns zero stats, yet [non-quarantine replay](../../src/durability/recovery.rs#L1432) increments unconditionally. | Count events with positive delivery consistently and document that this measures delivery only. Test ignored, buffered, rejected and mixed batches. Preserve the first error and continue attempting subsequent events. |
| **H · P2** | [RunSnapshot](../../src/durability/recovery.rs#L344) maintains intent, confirmation and undo facts while [also applying EvidenceFold](../../src/durability/recovery.rs#L794). [BorrowedRunEvidence](../../src/state_ext.rs#L194) already holds many of them. Changing one transition currently requires comparing two interpretations. | Derive shared facts from the existing fold where semantics agree. Keep deadlines, replay payloads and request ordering in recovery. Remove one duplicate field at a time with live/reopen parity tests for rejection, late proof, compaction and pending undo. Performance was not benchmarked. |

## Implementation sequence

1. **Contain now.** Pause affected workflows after an interrupted recovery. Compare unresolved participant quarantines against exact-run resolver rows, even when the publication key exists. Preserve both journals and reconcile external receipts before retrying. Avoid ID reuse while earlier uncertainty remains. Keep business dispatch disabled through recovery. If the application cannot safely defer and redeliver work, keep starts paused.
2. **Repair quarantine handling in two small changes, A then C.** Make restart safe for existing data first. Then close the live successor window. Use the existing ledger's pending and durable states. Verify its retry behavior under journal failure.
3. **Unify forward permission, B then D.** Let the resolver decide when success is impossible. Let the gate enforce that decision and activation at the existing claim and confirmation points. Keep evidence intake separate from execution. Do not add another state machine, dispatcher service or storage format.
4. **Tighten contract checks, E and F, then correct G.** Reuse the registered contract and actual stored owner evidence. Document stricter errors and changed count semantics in the migration guide. Keep standalone resolver behavior scoped separately.
5. **Reduce duplication, H.** Preserve characterization tests before removing flags. In [bus publication](../../src/bus/mod.rs#L1888), isolate the existing admission decision from ticket delivery and receipt accounting. Keep one ticket per event and the existing lock order. Avoid a broad module rewrite during the safety fixes.

**Release gate.** Move the cases into the maintained LMDB suite as each fix lands. Adapt callback-based fault simulation if the new routing defers fanout. Require all safety assertions and controls to pass, both standard suites and strict lint to stay green, and an upgrade test with markers written by the affected version. Verify pending compensation survives restart and a healthy run still completes. Before rollout, rehearse recovery with the deployment's actual effect adapter and single-writer configuration.

## Verification and reproduction

The configured Linux x86-64 worker passed 964 default tests and 1,224 all-feature tests, including doctests, with zero failures or ignored tests. These suites overlap. The all-feature library check and strict all-target Clippy passed. Formatting and whitespace checks passed locally. The final independent run and repeat produced **seven failing safety assertions and three passing controls** each. The repeat also ran all eleven existing fixture tests successfully.

The reproductions use temporary LMDB stores, seeded durable events, controlled callbacks and synchronous managed ingress. The child exits without unwinding at a known publication boundary. This covers process exit and reopen. Power loss, simultaneous writers, sustained load, external providers and equivalent async interleavings remain unverified.

The [original reproductions](2026-12-27-restart-qa-repros.rs) document the failing snapshot. The maintained suite uses a non-triggering earlier ticket for the process-exit test because dependency fanout now waits for activation. It explicitly seeds the legacy marker to verify upgrades. Run these checks from the repository root.

```sh
cargo test --locked --offline --all-features --test durability_lmdb forward_admission::restart -- --test-threads=1
cargo fmt --all -- --check
git diff --check
cargo check --locked --offline --all-features --lib
cargo clippy --locked --offline --all-targets --all-features -- -D warnings
cargo test --locked --offline --no-fail-fast
cargo test --locked --offline --all-features --no-fail-fast
```
