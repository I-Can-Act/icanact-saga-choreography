# Production QA and remediation plan

**2026-12-27 · icanact-saga-choreography 0.2.0 · `0c9b3f8`**

## Implementation update

T1–T8 are implemented in the working tree. The findings and original reproduction instructions below describe the reviewed revision. Their line numbers refer to `0c9b3f8`. Use the maintained tests below for the corrected behavior. [Migration notes](../migration.md#unreleased-changes-after-0c9b3f8) cover the source and behavior changes.

| Work | Failure reproduced before the change | Regression coverage after the change |
| --- | --- | --- |
| T1 · A, E | Missing starts triggered execution, ordinary replies could enter the cache before attachment, and a delayed start ran after quarantine. | [Order lifecycle](../../tests/lifecycle_e2e_suites/order_lifecycle_e2e.rs) checks no execution, exact-run waiters, late evidence and reentrant progress. [Bus tests](../../src/bus/tests.rs) cover pre-registration publication, failed lookups and isolated recovery of incomplete history alongside healthy and compacted runs. |
| T2, T3 · B, C | Different policies could install together. Two independent actors could own one step. | [Contract and ownership tests](../../tests/bus_resolver_suites/contract_ownership.rs) cover both registration orders, concurrent installation, competing LMDB-backed actors, rollback and rebinding. |
| T4 · D | A second bus could restore an already-owned journal. | [Journal ownership tests](../../tests/bus_resolver_suites/resolver_journal_ownership.rs) cover instance identity, LMDB aliases, blocked restoration, failed setup and release. The gate owns the claim through teardown. |
| T5, T8 · F, I | Swapped arguments recovered zero events. Restart missed forward evidence after undo. | [LMDB recovery tests](../../tests/durability_lmdb_suites/durability_lmdb_integration.rs) cover confirmed output, pending undo and late evidence after compaction and reopen. Recovery and live execution share evidence predicates. |
| T6 · G | Eviction and recursive activation timed out in callbacks. | [Isolated subprocess tests](../../tests/bus_resolver_suites/bus_drop_deadlock.rs) verify typed refusal before enqueue and continued resolver progress. |
| T7 · H | Rejecting a later batch row left a committed prefix with the old trait default. | [Adapter tests](../../src/bus/tests.rs) and [LMDB transaction tests](../../src/resolver_journal.rs) cover first, middle and last row faults, reopen and sequence continuity. |
| T8 · J | Four observer callbacks inflated three workflow and resolver attempts to seven. | [Delivery tests](../../src/bus/tests.rs) cover AllOf, AnyOf and quorum, reporting owner receipts and missing steps separately from observer traffic. |

**Final verification on Linux x86-64** passed 964 default and 1,213 all-feature tests including doctests, with zero failures and zero ignored tests. The suites overlap. Strict Clippy, the all-feature library check, formatting and whitespace checks passed.

The gate enforces exclusive resolver ownership within one process. Deployments must separately coordinate writers across processes. Fault simulation and journal reopen exercise recovery without certifying power-loss behavior, long-running load or external services.

## Original QA decision

**Hold the release at the reviewed revision.** The durable resolver recorded success without a start and, in a separate run, after just one of three required steps. The first case also invoked a real participant's business method. Fix admission and policy agreement before relying on a successful reply.

**2 P0 · 6 P1 · 2 P2.** The seven reproductions cover A–G. H–J are source findings.

The review assumes a production workflow uses a registered contract, a durable resolver and managed participants. P0 means invalid execution or durable success that blocks release. P1 means a serious failure conditional on wiring, restart, callbacks or a backend choice. Block affected deployments until fixed or the exposure is demonstrably excluded. P2 covers maintainability and diagnostics. These priorities reflect impact and preconditions, not incident frequency.

## Baseline verification

The checkout advanced from `f46309a` to `0c9b3f8` during setup. The only changes were build routing and three test pinning expressions. The completed builds and reproductions used the latter revision.

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed locally |
| `cargo check --locked --offline --lib --all-features` | Passed |
| `cargo clippy --locked --offline --all-targets --all-features -- -D warnings` | Passed |
| `cargo test --locked --offline --no-fail-fast` | 950 passed, including two doctests |
| Same tests with `--all-features` | 1,188 passed, including three doctests |
| [Additional reproductions](2026-12-27-production-qa-repros.rs) | Seven safety assertions failed, reproduced twice |

The configured build worker ran Linux x86-64. Suite counts overlap. Reproductions used temporary LMDB resolver journals, the existing order lifecycle fixture, controlled inboxes and, where indicated, synchronous actors with separate in-memory participant stores. The recovery reproduction used an LMDB participant store. No external business service was called. Execution counts measure business method calls. External losses, multiple OS processes, power failure, sustained load and other platforms were not tested.

## P0 findings

### A · A completion can start work without admission

**Reproduced by `no_start`.** Activate and bind the workflow. For a fresh context, publish only the position and balance completions through `publish_strict`. The order actor executed once. The entire resolver history was `StepCompleted → StepCompleted → StepStarted → StepCompleted → SagaCompleted`. There was no `SagaStarted`.

[Bus publication](../../src/bus/mod.rs#L1542) reserves starts, but [fanout](../../src/bus/mod.rs#L1705) reaches subscribers before the [resolver checks the event](../../src/bus/resolver_actor.rs#L1167). The [unknown-run branch](../../src/bus/admission.rs#L1066) can return `Pass` and [ingestion](../../src/resolver/mod.rs#L1503) creates state. A delayed or misrouted completion can therefore skip startup. A resolver-only fix would still leave downstream business execution exposed.

### B · The contract and resolver can disagree on success

**Reproduced by `incompatible_policy`.** Register the order contract requiring position, balance and order. Attach a durable policy with the same topic, policy ID and graph requiring only position. Start, then complete position. The journal contained `SagaStarted → StepCompleted → SagaCompleted`.

[Registration](../../src/bus/mod.rs#L2157), [attachment](../../src/bus/mod.rs#L2662) and the [final installation check](../../src/bus/mod.rs#L2902) compare step descriptors. [Admission](../../src/bus/mod.rs#L3411) uses the contract's criteria while the resolver uses its own policy. This was reproduced with the supported low-level setup API. The normal single-contract builder supplies matching policies.

## P1 findings

| ID | Failure and evidence | Production consequence |
| --- | --- | --- |
| C | **Duplicate step owners** · `duplicate_owner` bound two independent position actors. Both executed once on one start. [Registration](../../src/bus/mod.rs#L2335) increments a count and [delivery](../../src/bus/mod.rs#L801) collapses the two receipts to one step. | Overlapping replacements or accidental duplicate bindings can issue two effects. A participant namespace lease only protects actors sharing that namespace. |
| D | **Two live resolver owners** · `two_buses` opened one LMDB path and type on two buses. A completed an old run. B's rejected replay warmed its cache. Both then admitted the identical successor, leaving two `SagaStarted` rows. [Ownership checks](../../src/bus/mod.rs#L2973) are bus-local and [resident histories](../../src/bus/admission.rs#L1400) skip rereads. | Two independent gates can fan out the same work even with sequential calls. This required two buses in one process. |
| E | **Terminal cache contradicts LMDB** · `pre_attach_terminal` published an external failure after contract registration but before first attachment. After normal attachment and completion, LMDB held success while `take_terminal_outcome_for_run` returned the early failure. [Authority checks](../../src/bus/mod.rs#L1840) depend on resolver ownership and [the cache](../../src/bus/mod.rs#L610) keeps the first ordinary reply. | Startup traffic can determine an incorrect result for a later admitted run. |
| F | **Recovery silently skipped** · `documented_registration` seeded one confirmed forward result. [README](../../README.md#L79) and [builder rustdoc](../../src/bus/mod.rs#L1246) specify type first. [Recovery](../../src/durability/recovery.rs#L1261) reads step first. The documented call returned `Ok(0)` and the same store returned `Ok(1)` with reversed arguments. | Startup appears successful while evidence remains unpublished. Separately, [operations](../operations.md#L55) and [integration](../integration_guide.md#L221) recommend raw strict replay even though [an existing test](../../src/bus/tests.rs#L6599) proves it rejects recovered resolver compensation requests. |
| G | **Resolver waits on itself** · `callback_eviction` called eviction inside a synchronous completion subscriber. The callback entered and missed its one-second return deadline. [Broadcast](../../src/bus/resolver_actor.rs#L606) runs inline. [Eviction](../../src/bus/mod.rs#L3042) queues to that actor and [waits indefinitely](../../src/bus/resolver_actor.rs#L129) for its next turn, even for a no-op. | Resolution can stall across unrelated runs. The first combined reproduction process had to be stopped. The isolated test exited after reporting the failure. |
| H | **Partial custom journal batch** · Source review only. The [trait default](../../src/resolver_journal.rs#L43) loops over fallible single appends. Failure on row two can leave row one committed despite the [atomicity contract](../operations.md#L332). [Resolver ingestion](../../src/bus/resolver_actor.rs#L1409) submits evidence and derived output together. | A custom adapter inheriting this default can expose a partial history on restart. The built-in memory and LMDB implementations override it. No failure was observed in those backends. |

## P2 findings

- **I · Recovery interprets evidence in several places.** [Startup](../../src/durability/recovery.rs#L1282) invokes [analysis](../../src/state_ext.rs#L1223), [run selection](../../src/durability/recovery.rs#L90) and [snapshot scanning](../../src/durability/recovery.rs#L396), then repeats the sequence after recovery writes. [Live execution](../../src/helpers/mod.rs#L1739) has its own clean rejection predicate. One unresolved-ID scan still involves several passes over each history. This is a maintenance risk. No performance regression was measured.
- **J · Delivery errors can mislead operators.** [Delivery decisions](../../src/bus/mod.rs#L1980) evaluate the graph but [error construction](../../src/bus/mod.rs#L2052) counts a static required set plus one. For multi-branch AnyOf or partial quorum, [the set is empty](../../src/workflow_contract.rs#L97). A shortfall can report an empty path and a minimum of one even when the resolver alone received the event. Observer deliveries also contribute to aggregate counts.

## Interim precautions for the reviewed revision

Until patched, use one bus per resolver namespace and one active effect owner per workflow step. Use the contract builder and keep external publishers disconnected through setup. Accept live progress only from known sources correlated to admitted runs. Preserve existing external idempotency keys. Move administrative calls out of callbacks.

For this revision pass `(step_name, saga_type)` to recovery. Publish collected events in their original order via `durability::publish_recovered_participant_events` before activation. Check expected pending work against the replay result. For suspected duplicate or missing work, stop affected starts, preserve both journals and reconcile external receipts before retrying. Do not prune evidence.

## Architecture decisions

The design separates actor business logic, run admission, terminal resolution and journal storage. Keep those boundaries. Most failures above occur where two parts accept different answers to the same question.

| Decision | Owner | Simplification |
| --- | --- | --- |
| Which outcomes satisfy this workflow? | Registered effective policy | Remove the separate criteria copy and manual equality logic. |
| May this event cause work? | Resolver gate before participant delivery | Validate external context once at the common entry. Keep ordered resolver processing for evidence and terminal decisions. |
| Which live participant can execute this step? | Bus binding registry | Replace the subscription count with an exclusive owner. Preserve unrestricted observers. |
| What happened during this run? | Durable evidence interpreted by shared predicates | Keep caches disposable. Never turn a replay, an absent row or a lookup error into permission to execute. |

## Original remediation sequence

Keep the existing actors, ticket ordering, quarantine ledger and storage format. Give each decision one owner. No new coordinator, background service or general-purpose abstraction is needed. The task descriptions below record the original acceptance criteria.

| Task | Depends on | Minimal change | Acceptance check |
| --- | --- | --- | --- |
| T1 · A, E | None | In `bus/mod.rs` and `bus/admission.rs`, decide once before fanout whether an event may trigger work, may only supply evidence, or must be refused. Use the existing exact-run lookup and phase, requiring evidence of admission for live triggers. Reject external ordinary terminals before caching, including the first-attach gap. Preserve late-effect escalation and internal recovery. | Unknown, stale, detached and lookup-failure cases cause zero business calls or ordinary success. Check strict and best-effort paths, same ID with another start, pre-attach cache and waiters, and a valid reentrant completion. Recovery of an admitted run must still work. |
| T2 · B | None | Retain the effective policy in `WorkflowContractState`. Compare it consistently in both registration orders, re-registration and final install. Derive equality on policy and its enums to retire the hand-written `same_policy`. Reject conflicting first steps and policies without replacing live state. | Vary criteria, quorum, authority and timeouts separately. Match succeeds idempotently. Mismatch fails before fanout. Race registration against attach. |
| T3 · C | T2 | Replace step counts with a single owner per type and step. Check and insert under the same bus write lock. Keep observer subscriptions separate and retain multi-route rollback in `binding/mod.rs`. | Concurrent binding produces one winner and one execution. Verify distinct LMDB participant keys, observer coexistence, unsubscribe and rebind, failed partial binds and supervised reconnect. |
| T4 · D | None | Reuse the process-local weak lease pattern from [participant support](../../src/support.rs#L1963) for resolver journal identity. Claim before restoration and hold through actual runtime teardown. Use the physical namespace when available and instance identity otherwise. Document single-writer deployment across processes. | Competing handles, aliases and the warmed-cache case refuse the second owner. Different types can share a directory. Failed attach releases the claim. Detach and last-owner release permit safe reattach. |
| T5 · F | None | Correct all startup examples and rustdoc together. Keep existing step-first semantics. Prefer the single-registration helper or a contract-scoped method taking only a step. Use the internal recovery publisher in both guides. | Execute the example with a seeded LMDB result and a pending undo. Verify correct hydration, one replay of each expected event, no duplicate physical work and visible errors before activation. |
| T6 · G | None | Reject blocking administration from resolver execution before enqueue with a typed error. Apply the same check to activation during recovery callbacks. Avoid adding a timeout that leaves a queued mutation behind. | Isolate the callback test in a child process with a deadline. Assert immediate refusal, no later eviction, a second successful run and normal off-callback administration. |
| T7 · H | None | Require atomic `append_batch` on custom resolver journals. Remove the sequential default, update adapters and document the source-breaking change. | Fail each row position, reopen and assert zero partial rows. Verify sequence continuity, empty batches and both provided stores. |
| T8 · I, J | T1, T3, T5 | Share exact-run evidence predicates between recovery and live execution, retaining separate decisions for replay and new work. Build shortfall detail from the same graph and owner receipts used for delivery. | Compare live and cold decisions for rejection, pending undo, late completion, compacted and interleaved runs. Exercise AllOf, AnyOf and quorum with failed branches and successful observers. |

**T1 compatibility check.** [Known run](../../src/bus/admission.rs#L465) includes quarantines. Gate new work on an admitted active run. On restore, isolate unresolved histories without a start for reconciliation. Honor compacted closed fences even when their start detail is gone. Route late evidence to the existing resolver logic without retriggering participants. Retain the internal recovery path for legitimate pending work before activation. Test the case where a start is reserved but its fanout is still running. Do not hold an admission lock across user callbacks.

Implement T1 and T2 first. Move each reproduction into the relevant existing suite as a regression that expects the corrected boundary behavior. Keep P2 cleanup separate from safety changes. Before release, rerun the verification matrix, test restart after each persistence boundary and confirm journal, waiter and participant outcomes agree. Document behavior changes for low-level publishers, overlapping bindings and custom journals. A rollback must retain durable fences and use compatible readers.

## Reproducing the baseline

Use a disposable checkout of the reviewed revision with the appendix present and the locked dependencies cached. Run from the repository root. The appendix reuses the existing fixture. The temporary target stays out of the normal suite. The two commands intentionally exit with test failures on this revision. Run the callback separately because it blocks the resolver worker.

```sh
cat tests/lifecycle_e2e_suites/order_lifecycle_e2e.rs \
  docs/plans/2026-12-27-production-qa-repros.rs > tests/qa_release_repro.rs
cargo test --locked --offline --all-features --test qa_release_repro release_qa:: \
  -- --test-threads=1 --nocapture
cargo test --locked --offline --all-features --test qa_release_repro \
  -- --ignored --exact release_qa::callback_eviction --nocapture
```
