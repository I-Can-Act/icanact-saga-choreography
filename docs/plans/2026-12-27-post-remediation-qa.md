# QA of the production saga fixes

**2026-12-27 · Working tree based on `0c9b3f8`**

## Remediation update

The five findings below describe the pre-fix working tree. Their reproductions now run as
[maintained LMDB regression tests](../../tests/durability_lmdb_suites/forward_admission.rs).
The original release hold and verification numbers apply to that earlier snapshot.

**Follow-up verification passed on Linux x86-64.** The default suite passed 964 tests and the all-feature suite passed 1,224, including all 11 forward-admission regressions. Neither suite had failures or ignored tests. Strict Clippy, the all-feature library build, formatting and whitespace checks passed. The checks cover controlled delivery and LMDB reopen. Deployment testing of external effects, multiple writer processes, power loss and sustained load remains separate.

- Rollback and queued quarantine stop forward admission independently of journal and waiter processing. Reopening mid-rollback preserves the late compensation obligation.
- Managed execution checks permission before intent and after callbacks. An already settled branch can be skipped without turning success into quarantine.
- Step claims survive participant replacement and are reconstructed from journal evidence. Missing local proof requires reconciliation. Preserve the original participant key.
- Both shortfall reports use workflow-owner delivery counts captured before resolver ingress. See [migration notes](../migration.md#unreleased-changes-after-0c9b3f8).

## Original QA decision · Hold release

The following observations describe the failure modes before the follow-up changes. Source links point to the corresponding code in the updated tree.

The original regression suites passed. Independent tests found **two P0 blockers, two P1 risks and one P2 diagnostic defect**. The blockers allowed new business execution after rollback had begun or quarantine had been delivered. The first remediation also introduced a false quarantine after successful AnyOf completion.

## Original verification

| Check | Working tree |
| --- | --- |
| Locked offline default suite | 964 passed |
| Locked offline all-feature suite | 1,213 passed |
| Strict Clippy, all targets and features | Passed |
| All-feature library build, formatting and whitespace | Passed |
| [Independent LMDB reproductions](../../tests/durability_lmdb_suites/forward_admission.rs) | Six failures and one passing control in each of four runs |

The regular suites overlap and include doctests. Both had zero failures and zero ignored tests. Cargo ran on Linux x86-64. The same seven reproductions ran separately on an unmodified checkout of `0c9b3f8` for comparison. They use temporary LMDB participant and resolver stores, controlled delivery and managed synchronous `SagaIngress`. Counts measure calls to `execute_step`, not external transactions. No production store or service was exercised.

The maintained tests confirm rejection of missing starts, conflicting policies and simultaneous duplicate owners. Resolver namespace conflicts, recovery registration, late proof after undo, blocking administration in callbacks and atomic batch rollback all passed their targeted checks in the full suite. The findings below concern cases outside those checks.

## P0 · Rollback still permits new downstream execution

[Reproduction](../../tests/durability_lmdb_suites/forward_admission.rs#L227) · Reproduced on the baseline and after the first remediation.

Position completed with compensation data. Balance failed. After observing the persisted compensation request, the reproduction published a late compensable balance completion and waited for resolver processing. A participant waiting for both approvals then executed `create_order` once. The resolver journal ended with `CompensationRequested → StepCompleted → StepStarted → StepCompleted`.

[Admission records rollback](../../src/bus/admission.rs#L896), but [the active phase passed the event](../../src/bus/admission.rs#L1171) and [publication used to fan it out](../../src/bus/admission.rs#L1834). The resolver needs late evidence to decide what to undo. Treating that evidence as a fresh dependency trigger creates additional work during compensation.

**Exit check.** Once rollback starts, route late forward results to the resolver alone and prevent queued forward triggers from starting business work. Keep compensation requests and acknowledgements deliverable. Assert zero order executions, retained late evidence and correct handling of the new undo obligation, including after reopen.

## P0 · Accepted quarantine leaves a window for new execution

[Reproduction](../../tests/durability_lmdb_suites/forward_admission.rs#L154) · Reproduced on the baseline and after the first remediation.

A slow subscriber held an earlier balance ticket. A later quarantine returned success with five of five deliveries and was visible in the position inbox. Processing the older queued start then invoked position once. After releasing the subscriber, the journal ended with `SagaQuarantined → StepStarted → StepCompleted`.

[Quarantine admission](../../src/bus/admission.rs#L1790) checks ownership and allows fanout. [Ordered delivery](../../src/bus/ingress.rs#L273) can buffer the event, which [counts as delivery](../../src/bus/mod.rs#L2129) before the resolver installs the fence. The original delayed-start test waited for a terminal reply first. The new reproduction exercises the interval before that reply. It does not assume that strict delivery proves persistence.

**Exit check.** Block new forward entry for the exact run as soon as quarantine is accepted, before callbacks. Keep durable confirmation and waiter notification separate. Test a blocked earlier ticket, failure to enqueue, journal failure and retry, plus unaffected unrelated runs. Do not hold the admission lock through subscriber calls.

## P1 · A delayed AnyOf branch changes success into quarantine

[Two ordering reproductions](../../tests/durability_lmdb_suites/forward_admission.rs#L280) · Introduced by the first remediation.

The winning branch completed and the bus returned success. On the baseline the late branch still executed once. After the first remediation it executed zero times, but both delivery orders appended `SagaQuarantined` after `SagaCompleted`. The new reply explicitly said the effect had not run. Delivering the terminal to the idle participant before its delayed start produced the same result.

[Idle participants skip ordinary terminal tombstones](../../src/helpers/mod.rs#L584). A delayed trigger [recorded intent](../../src/helpers/mod.rs#L1765) before [the closed-run refusal](../../src/bus/admission.rs#L1746). [The start error handler](../../src/helpers/mod.rs#L1817) treated that refusal like an uncertain publication failure.

**Exit check.** Distinguish a proven closed run from an ambiguous send or storage failure. Skip stale work without leaving an open intent or manufacturing quarantine. Check both orders, AnyOf and partial quorum, then reopen and verify one ordinary result, no new execution and no recovery quarantine. Preserve quarantine for genuinely uncertain effects.

## P1 · Rebinding with a fresh participant key repeats completed work

[Reproduction and control](../../tests/durability_lmdb_suites/forward_admission.rs#L440) · Conditional deployment risk present on both revisions.

With another required branch pending, the first order owner completed and unsubscribed. Replaying its dependency after replacement produced **two executions and two recorded order completions** with a fresh LMDB participant key. Reopening the same key produced one execution and one completion. The owners never overlapped.

[Registration](../../src/bus/mod.rs#L2376) correctly excludes simultaneous owners. [Unsubscription](../../src/bus/mod.rs#L1678) releases that claim while [execution deduplication](../../src/helpers/mod.rs#L1765) depends on the participant store. The [migration guide](../migration.md#unreleased-changes-after-0c9b3f8) now requires durable state continuity during handoff.

**Exit check.** Preserve the logical owner's durable namespace during replacement and drain the old owner before takeover. Refuse or explicitly reconcile state-free replacement while runs remain open. Keep the same-key case as a positive control and verify one execution through redelivery.

## P2 · Shortfall counts disagree across interfaces

[Reproduction](../../tests/durability_lmdb_suites/forward_admission.rs#L516) · Reproduced on the baseline and after the first remediation.

With two successful owners, one failed owner and the resolver, strict publication reported three of four delivered. The terminal quarantine reason reported two of four. [The reason was formatted](../../src/bus/mod.rs#L2106) before [the resolver incremented the returned count](../../src/bus/mod.rs#L2129). Excluding observer traffic corrected one problem but left this discrepancy.

**Exit check.** Clearly label the owner count and resolver status separately, or use one consistent snapshot for both reports. Preserve immediate fencing. Test successful, buffered and failed resolver delivery with successful observers.

## Verification after remediation

Run the integrated regressions and both standard suites with locked dependencies cached.

```sh
cargo test --locked --offline --all-features --test durability_lmdb forward_admission
cargo test --locked --offline --all-features --no-fail-fast
cargo test --locked --offline --no-fail-fast
```

The [operations guide](../operations.md#admission-and-delivery) describes the handoff
requirements and the distinction between stopping new work and confirming durability.
