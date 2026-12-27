# Production safety remediation: coverage ledger

Audit baseline: `583cd830fda8b4518a7aa7a6a6d7e8f654079a1f`.
Plan: [Production Saga Safety](plans/2026-10-02-1558-fix-production-saga-safety-plan.md).
Status: this remediation is merged on `main` as `394a5e2` (PR #54), with the
actor-resource-lifecycle follow-up `5af675f` (PR #55) mapped at the end of this
ledger. This file is the coverage record for those changes; it is not a release or
production certification.
The original thirteen QA probes asserted defects. They were preserved in a separate
QA worktree (not in this repository) and are **not** green acceptance tests here. The
tests below, which are in this repository, assert safe behavior instead.

## All thirteen observations mapped to safety assertions

1. `qa_confirms_failed_wal_writes_still_execute_and_publish_success`:
   `tests/qa_remediation_helpers.rs::failed_intent_write_runs_no_effect_and_publishes_no_success`
   runs sync and async paths; `tests/qa_remediation_workflows.rs::failed_intent_write_prevents_workflow_effect_and_quarantines_visibly`
   covers workflow ingress.
2. `qa_confirms_failed_completion_append_loses_compensation_data_but_reports_success`:
   helpers `failed_result_write_publishes_no_success_and_keeps_compensation_evidence` and
   workflows `failed_result_write_cannot_publish_workflow_success`. Typed
   `ParticipantReconciliationEvidence` keeps compensation bytes without exposing them
   in public reasons; neither path publishes completion.
3. `qa_confirms_quarantine_prunes_evidence_and_restart_allows_same_effect_again`:
   helpers `quarantine_retains_journal_and_dedupe_and_blocks_restart_reexecution`;
   `tests/durability_lmdb_integration.rs::workflow_reopen::quarantined_run_keeps_evidence_and_blocks_reuse_after_lmdb_reopen`.
4. `qa_confirms_completed_saga_replay_duplicates_effect_after_participant_restart`:
   helpers `terminal_run_replay_after_restart_does_not_repeat_effect` and
   `failed_run_fence_survives_cache_eviction`; workflows
   `completed_run_does_not_repeat_effect_after_restart_and_later_run_is_admitted`.
5. `qa_confirms_lmdb_restart_reexecutes_completed_and_quarantined_sagas`:
   `tests/durability_lmdb_integration.rs::workflow_reopen::completed_run_does_not_repeat_effect_after_lmdb_reopen`
   and `workflow_reopen::quarantined_run_keeps_evidence_and_blocks_reuse_after_lmdb_reopen`.
6. `qa_confirms_retained_resolver_history_does_not_prevent_lmdb_participant_replay_effect`:
   `workflow_reopen::resolver_and_participant_lmdb_reopen_fence_replay_before_fanout`
   reopens both real LMDB stores, tests bus admission before fanout and independently
   exercises participant workflow ingress. Actual actor backpressure is covered separately.
7. `qa_confirms_lmdb_resolver_cannot_decode_its_own_persisted_rows`:
   `tests/qa_remediation_resolver_journal.rs::varied_payload_lengths_survive_live_read_and_reopen`;
   corruption stays an error. Participant varied-length and malformed-row tests cover
   the other aligned archive boundary.
8. `qa_confirms_overall_and_stalled_timeouts_skip_known_and_pending_compensation`:
   `tests/qa_remediation_resolver.rs::forward_overall_and_stalled_timeouts_compensate_or_quarantine`.
   Forward expiry with effects requests undo; unresolved rollback expiry quarantines.
9. `qa_confirms_recovered_timeout_escapes_before_binding_and_recovery_activation`:
   `tests/qa_remediation_bus.rs::recovered_deadline_is_held_until_activation_then_delivered_once`
   plus `ingress_driven_recovery_output_is_held_until_activation_too` and
   `new_start_is_not_admitted_before_recovery_activation`.
10. `qa_confirms_late_allof_sibling_effect_is_not_added_to_pending_rollback`:
    resolver `late_allof_effect_is_undone_before_failure_is_terminal`; integration
    `completion_after_accepted_effect_was_undone_escalates_terminal_failure_to_quarantine`
    also closes the late-after-terminal boundary.
11. `qa_confirms_anyof_sibling_completion_succeeds_during_pending_rollback`:
    resolver `anyof_success_cannot_complete_while_rollback_is_pending` and
    `non_compensating_failure_during_rollback_does_not_bypass_obligations`.
12. `qa_confirms_compensation_list_order_is_not_enforced_by_participants`:
    resolver `undo_is_singleton_reverse_order_and_ignores_duplicates` and the accepted-undo
    successor barrier; helpers' legacy-head tests run both sync and async; workflow
    `a_non_owned_undo_request_does_not_consume_the_owned_successor_dedupe_key` covers legacy
    non-head rejection and a later owned singleton. Actor e2e tests exercise integration.
13. `qa_confirms_partial_delivery_emits_terminal_failure_without_compensation`:
    bus `actor_forward_failure_after_effect_quarantines_instead_of_failing` and
    `partially_delivered_compensation_retains_reconciliation_evidence` use a real saturated
    capacity-one actor channel. The bus unit
    `saga_started_with_live_delivery_shortfall_quarantines_possible_effects` proves that
    partial start fanout can already have reached an effect owner.

## Conditional/P2 and integration boundaries

- Strict run dedupe distinguishes `Duplicate` from storage failure; helper and workflow
  tests require visible quarantine, not suppressed transition validation.
- Sync, async and workflow declared-effect tests verify dispatch, fail-closed defaults and
  failed dispatch. Compensation data is durable before dispatch. Application receipts
  and stable external keys remain necessary across crash windows.
- `tests/qa_remediation_state.rs` pins previous archive tags and appended tags 12–14,
  terminal/stale replay, later valid reuse, active ownership and ambiguous legacy history.
- `tests/qa_remediation_integration.rs` covers quarantine dominance, late-after-undo
  effects, definitive final undo failure, active durable bus ownership and admission
  precedence over stale contract diagnostics.
- Resolver cache bounding and safe journal maintenance have focused tests. Compaction
  preserves **all** quarantine/unresolved detail and permanent terminal fences; small-map
  exhaustion and unsupported maintenance fail visibly.
- The parent reproduced and repaired the bus/resolver lifecycle ownership cycle:
  `dropping_the_last_public_bus_releases_resolver_journal_ownership` proves shutdown
  releases journal ownership so stores can genuinely close/reopen.
- Extra parent RED/GREEN tests reject changed-trace forward reexecution, persist local
  workflow quarantine without self-delivery, preserve a new accepted owner on stale
  timeouts and fence an active successor when older-run uncertainty arrives. Stale
  generic execution/undo recovers as quarantine with its original identity; unidentified
  stale history blocks recovery instead of fabricating an ordinary terminal result.
- Existing tests that expected automatic terminal pruning or ordinary failure after
  unsuccessful undo now assert retained evidence/quarantine. Recovery fixtures share a
  single run identity and assert singleton, dependency-ordered compensation.

## Independent review follow-up coverage

The first independent review of `ece1cb4` returned **BLOCK** (two P1, nine P2).
The following assertions address its concrete findings; a passing suite is not a review
verdict. (At the time, the same reviewer was re-challenged only after parent
verification/commit; the subsequent re-challenge rounds are recorded below.)

- **P1-1, unresolved forward effects:** `tests/qa_review_resolver.rs` exercises long-running
  and accepted work, known undo plus unknown obligations, and late effects after ordinary
  failure/full or compacted history. `tests/qa_review_state.rs` fences unsafe failure and
  pins confirmed outcome tag 15. Helper/workflow follow-up suites require visible
  quarantine, strict proof before success and retained result-write/late-callback evidence.
- **P1-2, healthy restart:** `tests/qa_review_durability.rs` covers ancient idle admission,
  healthy accepted deadlines, immediate open-intent/unconfirmed-result quarantine, and
  original-context confirmed replay. `tests/durability_lmdb_integration.rs` mirrors real
  close/reopen, hydration and cold undo.
- **P2-1/2, cold undo and AnyOf:** `tests/qa_review_helpers.rs` and
  `tests/qa_review_durability.rs` verify retained compensation, acknowledgement-only undo
  replay, and already-confirmed dependency firing without effects or false quarantine.
  Receipted declared dispatch is already confirmed too, not a reason to re-dispatch.
- **P2-3/4, identity and admission races:** `tests/qa_review_bus.rs` covers concurrent
  starts, strict append failure, one history read, reentrant fanout, refused-owner waiter
  protection, full type/ID/start binding, successor outcome isolation, one-time outcome
  consumption and quarantine dominance. Ephemeral resolvers serialize live admission too.
- **P2-5/6/7, low-level and callback APIs:** `tests/qa_review_durability.rs` verifies durable
  acceptance/resolution fences, failed-write evidence, recorded panic identity, explicit
  unidentified-history errors and duplicate/stale callback suppression. Late cold results
  remain context-bearing evidence and cannot become a successor's generic result.
- **P2-8, evicted terminal ingress:** `tests/qa_review_bus.rs` retains new effect uncertainty
  and fences a successor while ignoring known completion replay. Resolver cache loss never
  authorizes an older run to mutate fresh resolution state.
- **P2-9, compatibility:** [migration.md](migration.md) describes enum/tag, hook, recovery,
  accepted-API and publication prerequisites. There is no invented administrative repair API.

Parent integration reproduced further bus and durability edge failures before fixing them;
logs include `review-bus-parent-red.log`, `review-durability-parent-red.log`,
`review-shared-state-red.log` and `review-foreign-owner-parent-red.log`. Historical worker
and iteration logs are not substituted for final SHA-bound verification.

## Re-challenge of `0f2a242`: remediation assertions

The same reviewer's first re-challenge returned **BLOCK** (P1-A/P1-B, P2-a..g,
and AllOf restart liveness). The following assertions address that report; they are
not a replacement for the subsequent independent verdict or production validation.

- **P1-A:** `tests/qa_rechallenge_bus.rs` and `bus::admission_tests` distinguish successful
  AnyOf/Quorum/trailing siblings from new uncertainty after failed resolution. Real LMDB
  compaction/reopen preserves success and known failed replay without erasing quarantine.
- **P1-B:** `tests/qa_rechallenge_state.rs` closes definitive accepted failure, preserving
  actual results, prior compensating failure and already-requested undo bytes. The
  durability suite includes real-resolver rejection **with** potential compensation
  bytes and a real accepted watchdog; `resolver::tests` covers a definitively rejected
  sibling without saga-failure authority. The step disposition precedes terminal output.
- **P2-a:** both helper modes and managed workflow ingress verify `StepStarted` is on a
  real bus after durable intent and before slow business work. Failed publication prevents
  execution; wrappers preserve hooks without duplicate start publication.
- **P2-b:** startup resends only a proven `CompensationCompleted`, without a fresh request
  or physical undo. Unknown/terminally resolved history is not acknowledged; real LMDB
  close/reopen mirrors the lost-acknowledgement path.
- **P2-c:** a compatibility waiter registered after admission binds only to the unique
  active full run; ambiguous multi-type ownership and stale history remain unbound.
- **P2-d:** admission tests cover ID **and run** limits, active fingerprint overflow,
  oversized unresolved restore, protected current-ID eviction, failure-on-lookup, and
  durable reload with one unresolved-history stream at attach. Journal tests verify bounded
  per-ID reads, schema-1 transactional backfill and row/index consistency on map exhaustion.
- **P2-e:** plain and accepted completion use one full tag-15 proof append. Declared
  dispatch keeps its pre-handoff raw result and post-handoff proof. Faults preserve typed
  bytes and never infer proof from an old raw row; cold undo works from proof-only history.
- **P2-f/g:** [operations.md](operations.md) and [migration.md](migration.md) document
  irreversible effects, explicit safe/no-undo timeout contracts, baseline draining,
  schema/API changes and application-owned reconciliation; no repair API is invented.
- **AllOf:** both helpers and workflows journal relevant tag-16 input before dedupe/seen
  updates and hydrate exact type/ID/start observations. Restart between branches, real
  LMDB reopen, other-run input and append/read failures are covered.

Parent inspection found and reproduced remaining integration gaps before fixing them.
Behavioral RED evidence includes `review3-cache-parent-red.log` (three failures),
`review3-accepted-resolver-parent-red2.log`, `review3-accepted-watchdog-parent-red.log`,
`review3-accepted-authority-parent-red.log` and `review3-dependency-order-parent-red.log`.
The earlier accepted-resolver compile error is **not** behavioral RED. Changed old row and
output-sequence assertions retain the same compensation/quarantine requirements while
checking the new single-proof path and per-step timeout disposition. The lifecycle test
still asserts immediate disappearance of public ownership and bounded release of the
journal: pinned pooled shutdown from a scheduler callback does not promise an immediate
join. Native callback-drop coverage is characterization, not behavioral RED.

## Re-challenge of `d35b58e`: compaction, rollback and release assertions

The re-challenge of `d35b58e` returned **BLOCK** (P1-C and P2-1..3; no P0).
Report delivery and the five returned review4 writers were not safety acceptance.
The shared rejection foundation is `ccd4f83`; these integrated assertions were subsequently
reviewed at `8ffa003` as **OK with notes** (no P0/P1, six P2 notes). That verdict did not
complete the all-findings plan; the remaining notes are mapped below.

- **P1-C, closed reconstruction:** `tests/qa_review4_bus.rs` uses real LMDB failed
  parallel rollback, compact/close/reopen and a second restart. Activation invents no
  terminal/undo output or waiter result, exact known fingerprints remain replay-safe,
  and a permitted successor still runs. Parent tests add failure compacted **before** a
  later quarantine, plus a WAL quarantine crash boundary fencing an already-admitted
  active successor. Actual quarantine rows propagate fences without re-deriving success
  or rollback from gapped detail; admission still reads full retained history.
- **P2-1, rollback rejection:** `resolver::tests` removes only an unrequested rejected
  potential step, preserving a real sibling's undo and already-requested ownership.
  `tests/qa_review4_state.rs` derives default-false exact-run rejection, preserves request
  bytes/true-failure obligations, and rejects real result, undo, quarantine and ambiguous
  evidence. `tests/qa_review4_participants.rs` covers sync/async generic and workflow
  no-effect completion with strict proof before ack and no business undo, write-error
  quarantine/hooks, cold resend, startup request/proof recovery, and negative evidence.
  Parent guards cover a stale accepted cache and conflicting startup histories. Physical
  undo that is actually proved complete remains a valid acknowledgement; absence is not.
- **P2-2, pressure:** `bus::admission_tests` reclaims reloadable failed fingerprints,
  protects the current ID's complete history and recovers temporary durable pressure
  only after real room. Parent direct merge tests preserve old/new phases, quarantine
  and prejournaled flags with one bounded lookup/no global scan. Ephemeral and
  unrepresented/unpersisted overflow remain conservative. A parent storage-fault test
  proves published quarantine cannot downgrade after storage returns; a known quarantine
  fence is persisted before later retained evidence.
- **P2-3, release and limits:** `SagaBusReleaseWaiter` owns coordination only. Tests
  cover live-owner timeout, multiple clones/contracts, native callback drop and real
  LMDB reopen after completion. A parent blocked subscriber-destructor regression proves
  true is delayed until bus-owned resources finish destruction. Documentation describes
  off-actor use, application-owned references/work and irreducible capacity/retention costs.

Genuine parent assertion REDs are `review4-bus-parent-red.log` (false replayed success
and premature release) and `review4-bus-storage-parent-red.log` (quarantine downgrade).
Worker state/resolver/no-effect first-ack and write-error/startup failures were behavioral
RED. The worker duplicate-ack expectation, its wrong-trace bus baseline attempt, new API
release tests, passing parent guards and compiler-only fixture corrections are **not**
acceptance RED. Corrected duplicate tests require no repeated work; cold resend uses a
fresh ingress dedupe and durable proof. Failed logs/reports remain preserved; only fresh
SHA-bound parent final gates establish implementation verification, not release readiness.

## Re-challenge of `8ffa003`: six P2 notes

The same reviewer's **OK with notes** was a local recommendation, not all-findings or
production acceptance. Two isolated native writers supplied disjoint helper and coupled
bus/resolver handoffs. The parent preserved their actual diffs, native receipts and logs,
then integrated and strengthened them. That round's follow-up verdict is recorded in
the next section; none of these local verdicts is production acceptance.

- **N1, non-resolver quarantine waiters:** `tests/qa_review5_bus.rs` requires owned-run
  participant and delivery-shortfall quarantines to resolve exact-run and correctly bound
  legacy waiters, leaving foreign/other-run waiters untouched. Parent
  `parent_review5_recovery_quarantine_resolves_held_waiters_at_activation_only` proves
  ingestion before activation holds replies, then resolves them without republishing the
  input or duplicating its durable row. Ordinary reply authority is unchanged.
- **N2, managed cache/journal lag:** `tests/qa_review5_helpers.rs` starts real managed
  sync/async accepted work, persists definitive rejection, then faults its cleanup read
  while retaining the matching run marker/cache. Owned undo performs zero business work,
  writes strict proof before ack and supports duplicate/cold resend. Proof-write failure
  emits and retains exact-run quarantine. Parent
  `managed_owned_request_post_append_read_error_never_uses_stale_cache` faults the strict
  read **after owned-request persistence**, not admission, and requires quarantine/hook,
  retained ownership and no undo/ack. True failure still owns real undo.
- **N3, old uncertainty versus successor:** the parked-append barrier tests serialized
  admission versus quarantine retention; the successor is refused or visibly/durably
  quarantined. Both restart journal orders are tested, with a quiet second restart.
  Parent LMDB compact/close/reopen tests additionally fence an ordinarily completed
  successor whose resolver state/detail is gone, including a persisted-old-quarantine/
  missing-propagation crash boundary with **no new ingress**. Propagation uses actual
  quarantine rows and admitted newer-run markers, never gapped business detail; startup
  output remains held until activation and ordinary closed history invents no success.
- **N4, discarded cross-run outputs:**
  `bus::admission_tests::capacity_failure_of_unknown_newer_run_publishes_and_persists_the_active_run_quarantine`
  bounds the waiter assertion and verifies the original active owner is notified, visibly
  quarantined, persisted and fenced against reuse despite newer-run capacity failure.
- **N5, storage recovery without more evidence:** pending resident exact-run fences retry
  on the active watchdog, independently of deadline expiry. The memory and real LMDB
  close/reopen tests require durable quarantine after recovery without another event.
  `bus::admission_tests::pending_fence_retry_is_activation_gated_bounded_and_stops_after_durability`
  checks no pre-activation retry, one failure/no spin, eight-per-tick progress, deduplicated
  bounded tracking and cessation after successful persistence.
- **N6, redundant durable fences:** live, pending-then-recovered and validated restored
  quarantine tests retain late evidence in order without a synthetic fence per event/tick.
  Restarts do not add duplicate successor output/rows. Actual input evidence is still
  retained; this is not destructive compaction or a safe-clear API.

Genuine parent assertion REDs are `review5-helpers-parent-post-request-red.log`
(physical undo despite unreadable post-request evidence),
`review5-bus-parent-activation-successor-red.log` (lost activation reply and closed
successor fencing), and `review5-bus-parent-closed-successor-recovery-red.log`
(restored crash-boundary propagation). Worker RED logs establish the other defects;
passing guards/characterization and compiler/style diagnostics are not RED. The originally
hung bus regression was terminated only after process identity verification; forced
termination is not RED. Its subsequent bounded assertion failure is preserved separately,
along with native transcript/events and the disclosed overwritten attempt log.

Pending retry does not certify a crash-safe fence before its append succeeds, nor flush
on release. Unrepresented/sticky uncertainty remains conservative and may not fit retry
tracking. Application-held evidence, audited reconciliation, external idempotency and
irreducible retention/capacity costs remain explicit operational limits. At the time,
fresh SHA-bound parent gates and the retained reviewer's committed-tree
recommendation—not writer self-checks or this ledger—determined local remediation
acceptance.

## Re-challenge of `5bd6816`: final observations

The completed same-lineage reviewer marked N1–N6 resolved and recommended **OK with
notes**. Its O1 was explicitly labelled P2 despite the introductory no-P2 statement;
the parent treated that reachable waiter gap as an implementation finding. The aggregate
runner failed after the child delivered: its failure and missing receipt remain preserved,
not relabelled as successful workflow settlement or repaired by rerunning completed review.

- **O1, evicted known-run waiters:** `bus::admission_tests` actually resolves and evicts an
  ordinary ID, registers a later full-run waiter, and quarantines the retained run. The
  bounded actor regression first failed on unchanged production. Known-run classification
  now consults complete bounded per-ID durable history **before** ingesting the incoming
  quarantine; that input cannot vouch for itself. Exact-run isolation and failed-lookup
  guards remain, with parent checks for one successful point reload/no global scan,
  resident authority during outage, absent/different-run evidence and oversized history.
  Waiter registration is observed through a bounded channel, not assumed after a sleep.
  Existing activation-held/duplicate activation, legacy binding, delivery and successor
  regressions still govern. A missing or unreadable owner is not guessed by this path;
  resolver-generated capacity/refusal quarantine remains a separate conservative authority.
- **O2, successor policy:** the README now explicitly states that older uncertainty can
  supersede an admitted successor's already-returned `SagaCompleted`, even after ordinary
  detail/cache loss. It does not imply cancellation, automatic undo or safe-clear.
- **O3, hot duplicate acknowledgement:** the existing managed sync/async regression pins
  one first ack, **zero** hot-duplicate acks, and one cold durable-proof resend, with no
  repeated business undo or proof append. This is passing characterization of unchanged
  ingress dedupe, not a behavioral repair RED; startup proof resend remains separately tested.

Parent `review6-bus-parent-red.log` has two compiled bounded waiter assertion failures
and two passing guards before production edits. The writer's earlier different-input
quarantine draft also reached the existing capacity-generated reply path; that draft
failure is preserved but is not accepted O1 RED. Native `checked` authoring evidence,
parent verification, the new committed-tree recommendation and production certification
remain separate boundaries. No failed aggregate or historical count substitutes for
fresh SHA-bound gates or a further independent challenge.

## Follow-up `5af675f` (PR #55): resource lifecycle coverage

A later merged fix remediated actor resource leaks in bus drop, LMDB environments,
subscriptions and resolver lifecycle. It is outside the thirteen-observation audit;
its regressions are:

- Bus drop from inside an actor releases bus resources without deadlock:
  `tests/bus_drop_deadlock.rs::dropping_last_bus_clone_from_actor_releases_bus_resources`.
- Resolver detach/reattach and fail-closed starts while detached:
  `bus::tests::detach_then_reattach_restores_resolver_processing` and
  `bus::tests::detached_durable_resolver_rejects_starts_until_recovery_is_reactivated`
  (unit tests in `src/bus.rs`).
- Resolver ingest saturation is not miscounted as delivery:
  `bus::tests::ingest_burst_never_counts_dropped_events_as_delivered`.
- LMDB environments close only on last same-path drop, with rows preserved across
  reopen: the `lmdb_envs_close_on_drop_*` / `lmdb_journal_and_dedupe_*drop*` tests in
  `tests/durability_lmdb_integration.rs` and the `resolver_journal_*` unit tests in
  `src/resolver_journal.rs`.
- Testkit participant shutdown unsubscribes from the bus:
  `tests/saga_testkit_smoke.rs::participant_shutdown_unsubscribes_from_bus`.

## Evidence and limits

Behavior-bearing writers supplied pre-change RED/characterization logs. Parent inspection
added separate RED logs for compaction quarantine retention, partial starts, late terminal
boundaries, typed result evidence, storage-error visibility, active bus ownership,
ingress-driven activation, workflow legacy ordering and lifecycle release.

For the integrated change set, the parent ran authoritative default/all-feature debug,
all-feature release, both Clippy configurations with `-D warnings`, formatting, rustdoc
with `-D warnings` and diff hygiene. Those runs happened outside this repository:
the artifacts/logs were kept under `/tmp/saga-remediation-20261002/` and the log names
cited above are not files in this repository, so they cannot be re-verified from the
repo alone; the tests cited by path are the in-repository evidence. One serial native
independent reviewer owned the review rounds recorded above against verified commits,
not worker assertions. The change set has since been pushed and merged to `main` via
PR #54 (with PR #55 as a follow-up), which supersedes the original task's no-push/
no-merge boundary. The plan's unavailable document-review mechanism did not run and
is not represented as an independent code review.

Breaking changes and the release prerequisite (no version bump here) are in
[migration.md](migration.md). Review follow-ups are not claimed fixed by documentation;
this ledger is not completed verification, review or production certification.

See [operations.md](operations.md) for startup, capacity, archives, destructive admin
primitives and external idempotency. This change does not establish Linux/Windows runtime,
production load, real external-service or current dependency-advisory certification;
`README.md` examples are compiled as `ReadmeDoctests` under `--features lmdb`.

## Adversarial QA & 0.2.0 Remediation Coverage

The `0.2.0` remediation addresses findings `PB-01`..`PB-08` across storage, bus safety,
async workflows, encapsulation, and error ergonomics. Primary regression coverage lives
in `tests/qa_adversarial_remediation.rs` alongside the unit suites in `src/bus.rs`,
`src/binding.rs`, `src/durability.rs`, `src/journal.rs`, `src/lmdb_owner.rs`,
`src/resolver.rs`, `src/resolver_journal.rs`, and `src/support.rs`:

- **PB-01 (LMDB schema v4 & multi-workflow sharing):** `(saga_id, saga_type, start)`
  participant keys, `LmdbTerminalResolverJournal::open_for_saga_type` prefix isolation,
  fail-closed rejection of unversioned/v1/v2/v3/split directories, canonical-path env
  reuse on `open()`, and rejection of `map_size == 0` or conflicting explicit map sizes.
- **PB-02 (declared-effect reconciliation evidence):** appended tag-17
  `ParticipantEvent::ParticipantEffectReconciliationEvidence` and
  `ParticipantRunEvidence::{reconciliation_effect, reconciliation_receipt}` preserving
  `effect` and `receipt` when tag-15 proof persistence fails post-dispatch.
- **PB-03 (resolver overload backpressure & durable terminal ordering):** `16,384`-event
  resolver mailbox, `SagaStarted` overload backpressure (`1,024` ephemeral / `256` durable
  pending backlog) rejecting starts before journaling/fanout, and durable persistence of
  authoritative terminal outputs before waking waiters.
- **PB-04 (resolver subscription detach hygiene):** `bus.unsubscribe(resolver_sub)` routes
  through `detach_terminal_resolver` so unsubscribing never leaves an orphaned resolver
  actor or dangling gate.
- **PB-05 (run/type volatile scoping):** `SagaParticipantSupport<S>` volatile maps keyed
  by `(saga_type, SagaId)` (`SagaScopeKey`), preventing cross-type state/latch collisions
  on shared IDs.
- **PB-06 (encapsulation & narrowed protocol surface):** encapsulated fields on
  `SagaParticipantSupport`, `SagaParticipantState` / typestate structs (`TimestampedEvent`
  removed), and `TerminalPolicy`; `complete_terminal_reply_for_run`,
  `reject_terminal_reply_for_run`, `publish_to_saga_type`, and
  `handle_*_saga_event_with_emit` narrowed to `pub(crate)`.
- **PB-07 (typed errors & non-panicking topic validation):** `thiserror` enums
  (`SagaContractError`, `SagaBusSetupError`, `SagaBindError`, `SagaSupportPublishError`),
  `Display`/`Error` on remaining error types, dead
  `TerminalEscalationPartialDelivery` removed, and `1..=100` ASCII `saga_type` validation
  returning typed `Err(...)`.
- **PB-08 (async workflows & ergonomics):** `AsyncSagaWorkflowParticipant`,
  `HasAsyncSagaWorkflowParticipants`, `bind_async_workflow_participant_*_strict`,
  `apply_async_workflow_participant_saga_ingress*`, `spawn_and_bind_*`,
  `SagaParticipantSupport::try_new`, and `SagaContext::new_root`.

## Adversarial QA v2 remediation coverage

The follow-up QA v2 pass addresses `PB-01`..`PB-09`, `PERF-01`..`PERF-02`,
`SIMP-01`..`SIMP-03`, and `API-01`..`API-02`. Dedicated cross-subsystem regressions are
tracked in `tests/qa_v2_adversarial_regressions.rs` alongside the subsystem unit suites in
`src/lmdb_owner.rs`, `src/journal.rs`, `src/resolver_journal.rs`, `src/resolver/tests.rs`,
`src/bus/tests.rs`, `src/binding.rs`, `src/durability/tests.rs`, `src/support.rs`,
`src/context.rs`, and `src/workflow_contract.rs`:

- **PB-01 (LMDB v4 open safety & split-brain protection):** `LmdbOpenOptions` with OS
  page-size map validation, `max_readers >= 8`, `env.clear_stale_readers()` on open,
  and `"r:"` vs `"rt:"` split-brain refusal (`src/lmdb_owner.rs`,
  `src/resolver_journal.rs`, `tests/qa_v2_adversarial_regressions.rs`).
- **PB-02 (dedupe key bounds & compaction safety):** hex encoding for short markers and
  disjoint `"h:"` + SHA-256 base64url hashing up to `MAX_DEDUPE_KEY_BYTES` (4 KiB),
  atomic map-full rollback, and sequence-exhaustion checks (`src/lmdb_owner.rs`,
  `src/journal.rs`, `tests/qa_v2_adversarial_regressions.rs`).
- **PB-03 (bus concurrency, ingress ordering & fail-closed unattached ingress):** per-run
  ticketed ingress order, `SagaBusConfig`, watchdog/detach hygiene, and fail-closed
  4-argument managed ingress when no bus is attached (`src/bus/tests.rs`,
  `src/durability/tests.rs`, `tests/qa_v2_adversarial_regressions.rs`).
- **PB-04 (irreversible declared effects):** `StepCompleted.has_declared_effect: bool`,
  resolver tracking of irreversible declared effects, undoing compensable peers first,
  and emitting `SagaQuarantined` instead of `SagaFailed` (`src/resolver/tests.rs`,
  `tests/qa_v2_adversarial_regressions.rs`).
- **PB-05 (atomic startup recovery & accepted-step/compensation lifecycle):** single-pass
  `recover_participant_startup_for_saga_type` / `recover_participants_startup` /
  `recover_and_publish_participant_startup` writing expired rejections before hydration,
  plus `poll_accepted_compensation_timeouts` (`src/durability/tests.rs`,
  `tests/qa_v2_adversarial_regressions.rs`).
- **PB-06 (DAG soundness, `workflow_satisfiable` & `depends_on` verification):** start
  gating via `workflow_satisfiable`, bidirectional participant `depends_on()` verification
  against `SagaWorkflowContract`, and recovery separation (`src/resolver/tests.rs`,
  `src/workflow_contract.rs`, `src/binding.rs`, `tests/qa_v2_adversarial_regressions.rs`).
- **PB-07 (waiter isolation & non-poisoning admission):** run-scoped waiters only (ID-only
  waiter APIs removed), non-poisoning duplicate-start refusal, and typed error matching
  (`src/bus/tests.rs`, `tests/qa_v2_adversarial_regressions.rs`).
- **PB-08 (async workflow safety & compensation completion):**
  `complete_accepted_async_workflow_compensation[_and_publish]`, `*_and_publish` variants,
  cancellation reconciliation, and `AsyncSagaWorkflowParticipant::dispatch_effect`
  (`src/durability/tests.rs`, `src/support.rs`, `tests/qa_v2_adversarial_regressions.rs`).
- **PB-09 (`SagaContext` encapsulation & `#[non_exhaustive]` events):** `pub(crate)`
  fields behind getters + `new_root`/`from_parts`/`with_*`, `#[non_exhaustive]` on
  `SagaChoreographyEvent` / `StepAccepted` / `CompensationAccepted`, and removal of
  `global_saga_choreography_bus` (`src/context.rs`, `src/bus/tests.rs`,
  `tests/qa_v2_adversarial_regressions.rs`).
- **PERF-01 (O(active) resolver polling & bounded LMDB maintenance):** O(active) watchdog
  timeout polling in `src/resolver/mod.rs` and `LmdbMaintenanceConfig` background
  compaction batches (`src/resolver/tests.rs`, `src/lmdb_owner.rs`,
  `tests/qa_v2_adversarial_regressions.rs`).
- **PERF-02 (single-pass `StateExt` & startup recovery):** single-pass run evidence
  scanning in `src/state_ext.rs` and single unresolved-index scan across multiple
  registrations in `recover_participants_startup` (`src/durability/tests.rs`,
  `src/journal.rs`, `tests/qa_v2_adversarial_regressions.rs`).
- **SIMP-01 (modularized bus, durability, and resolver):** split `src/bus/`,
  `src/durability/`, and `src/resolver/` into focused submodules and deduplicated helper
  protocol core (`src/bus/tests.rs`, `src/durability/tests.rs`, `src/resolver/tests.rs`).
- **SIMP-02 (removed legacy/duplicate/unscoped APIs):** dropped ID-only waiters,
  `global_saga_choreography_bus`, panicking `subscribe_fn`/`subscribe_saga_type_fn`,
  `WorkflowDependencySpec`, unchecked `workflow_saga_types`, legacy LMDB aliases, and
  split startup recovery (`src/binding.rs`, `src/durability/tests.rs`,
  `tests/qa_v2_adversarial_regressions.rs`).
- **SIMP-03 (clean workflow contract macro):** bare `on_start` and bare `any` syntax in
  `define_saga_workflow_contract!` (`src/workflow_contract.rs`, `ReadmeDoctests`).
- **API-01 (typed configs & `ChannelMode` binding ergonomics):** `SagaBusConfig`,
  `LmdbOpenOptions`, `LmdbMaintenanceConfig`, `ChannelMode`, and `spawn_and_bind_*`
  helpers (`src/bus/tests.rs`, `src/binding.rs`, `src/lmdb_owner.rs`).
- **API-02 (async workflow parity & scoped `*_and_publish` ergonomics):**
  `checked_*_workflow_saga_types`, `complete_accepted_*_and_publish`, and
  `recover_and_publish_participant_startup` (`src/binding.rs`, `src/durability/tests.rs`,
  `tests/qa_v2_adversarial_regressions.rs`).

## Adversarial QA v3 remediation coverage

The QA v3 remediation and zero-legacy consolidation pass addresses `PB-01`..`PB-12`,
`PERF-01`..`PERF-04`, `SIMP-01`..`SIMP-04`, and `API-01`..`API-04`. Dedicated
cross-subsystem regressions live in `tests/qa_v3_adversarial_regressions.rs` alongside
the subsystem unit suites in `src/bus/tests.rs`, `src/binding.rs`,
`src/durability/tests.rs`, `src/helpers.rs`, `src/journal.rs`, `src/lmdb_owner.rs`,
`src/resolver/tests.rs`, `src/resolver_journal.rs`, `src/context.rs`, `src/events.rs`,
and `src/workflow_contract.rs`:

- **PB-01 (authenticated resolver origin):** internal `PublishOrigin::Resolver` prevents
  external callers from forging `TERMINAL_RESOLVER_STEP` to emit ordinary terminals or
  bypass pre-activation/known-run quarantine checks
  (`src/bus/tests.rs::pb01_spoofed_terminal_resolver_step_external_publish_is_rejected`,
  `tests/qa_v3_adversarial_regressions.rs`).
- **PB-02 (run-token ceiling & typed reply errors):** `SagaContext::{try_new_root, try_from_parts}`
  with `MAX_OBSERVABLE_RUN_START_MILLIS` ceiling and `SagaContextError`, plus typed
  `SagaReplyError` (`SagaReplyToResult = Result<SagaReplyTo, SagaReplyError>`)
  (`src/context.rs`, `src/events.rs`, `tests/qa_v3_adversarial_regressions.rs`).
- **PB-03 (recovery panic replay & expired quarantine persistence):** tombstoned
  quarantine replay preserving `participant_id`, duplicate recovery registration refusal,
  and durable quarantine writes for expired `QuarantineSaga` accepted steps and
  compensations (`src/durability/tests.rs::pb03_*`,
  `tests/qa_v3_adversarial_regressions.rs`).
- **PB-04 (cross-run quarantine fencing & escalation parity):** older-run quarantine
  fencing, post-failure escalation parity, directional cross-run quarantine, coherent
  volatile fencing, and dropping untouched admission markers
  (`src/bus/tests.rs::pb04_*`, `src/resolver/tests.rs::pb04_3_*`,
  `src/helpers.rs::pb04_2_and_pb08_2_*`, `src/durability/accepted.rs`, `src/support.rs`).
- **PB-05 (detach guard & attach high-water check):** `DetachGuard` blocks concurrent
  reattachment/policy wiring during teardown and validates durable high-water marks on
  attach (`src/bus/tests.rs::pb05_detach_guard_blocks_reattach_and_policy_wiring_and_high_water`).
- **PB-06 (DAG, rollback, renewal & timeout soundness):** accepted unauthorized timeout
  unwinnable-DAG detection, external `CompensationRequested` queue cleanup and anchor
  renewal, post-terminal `StepFailed`/`CompensationFailed` and premature
  `CompensationCompleted`, `AnyOf`/`Quorum` guard against uncompensated failed siblings,
  conflicting execution IDs/immutable renewals, `TerminalPolicy::try_new`, and
  `clamp_anchors_to_now` (`src/resolver/tests.rs::pb06_1_*`..`pb06_5_*`).
- **PB-07 (waiter preservation & `r:`/`rt:` reopen safety):** duplicate/replay
  `SagaStarted` preserves live waiters, and scoped-only `LmdbTerminalResolverJournal::open(path, saga_type)`
  refuses legacy unscoped `"r:"` history (`src/bus/tests.rs`, `src/resolver_journal.rs`).
- **PB-08 (async cancellation & drop-panic containment):** dropped async phase marks
  active slot cancelled, and quarantine subscriber drop panics never abort the process
  (`src/durability/tests.rs::pb08_1_*`, `src/bus/tests.rs::pb08_*`,
  `src/helpers.rs::pb04_2_and_pb08_2_*`).
- **PB-09 (watchdog, pending-fence & ingress slot hygiene):** watchdog wake outside
  admission lock, resident fences kept pending beyond `max_ids`, transactional `complete_resident`,
  coalesced `poll_pending` tells, ingress slot abandonment at inflight limit, and
  `fill_ready` returning `Enqueued` when a subsequent buffered slot fails
  (`src/bus/tests.rs::pb09_*`).
- **PB-10 (accepted lifecycle `PublishFailed` & detached guard):**
  `AcceptedStepError::PublishFailed { saga_id, execution_id, event, source }` returns
  durably committed events on publish failure, plus detached-bus and
  `mark_matching_accepted_step_failed` guards (`src/durability/tests.rs::pb10_*`).
- **PB-11 (scoped `ParticipantStore` identity validation):** event-key run-identity
  matching, empty `saga_type` rejection, and scoped-only store traits
  (`src/journal.rs::wave1c_tests::exercise_pb11_1_event_key_and_empty_saga_type_validation`).
- **PB-12 (LMDB maintenance & poison-pill isolation):** `LmdbMaintenanceConfig`
  background compaction with `PoisonRunTracker` skip-set isolation (logging once at
  `warn`, retrying after 16 idle ticks at `debug`), fail-closed foreground compaction and
  pruning, run-header holdback across multi-batch compaction, and aligned rkyv scratch
  helpers (`src/lmdb_owner.rs`, `src/journal.rs`, `src/resolver_journal.rs`).
- **PERF-01 (atomic live-compensation fast path):** single-path fast check with
  concurrent rejection fallback (`src/helpers.rs::perf01_*`).
- **PERF-02 (resolver `append_batch`):** commits event and derived terminal atomically
  in one transaction (`src/bus/tests.rs::perf02b_*`, `src/resolver_journal.rs`).
- **PERF-03 (terminal step-tracking release & explicit eviction):** frees step-tracking
  sets at terminal and adds `TerminalResolver::evict_reconciled_quarantine`
  (`src/resolver/tests.rs::perf03a_*`).
- **PERF-04 (leaf-locked `QuarantineLedger` & `BTreeSet` deadline index):** the quarantine
  ledger avoids blocking on admission lock, and deadline index polls only due runs while
  skipping stale latch generations (`src/bus/tests.rs::perf04_*`,
  `src/resolver/tests.rs::perf04b_*`).
- **SIMP-01..SIMP-04 (unified primitives & modular layout):** unified run analyzer and
  quarantine helpers, single fluent `SagaIngress` builder, post-failure escalation matrix
  helper (`src/resolver/tests.rs::simp03_*`), and public submodule organization (`binding`,
  `contracts`, `durability`, `resolver`, `storage`, `state`, `testkit`, `prelude`).
- **API-01..API-04 (zero-legacy fluent APIs & doc alignment):** fluent `bus.spawn_*` /
  `bus.bind_*` builders (replacing 18 deleted free functions; `checked_saga_types()` on
  `Has[Async]SagaWorkflowParticipants`), scoped `SagaStateExt` accepted handles,
  canonical `define_saga_workflow_contract!` (`on_start`, `any`, `success_criteria`),
  scoped-only `LmdbTerminalResolverJournal::open(path, saga_type)`, private
  `SagaBusConfig` fields with `resolver_mailbox_capacity` / `waiter_capacity`, and
  resolution of the five verified documentation contradictions across `README.md`,
  `docs/architecture.md`, `docs/integration_guide.md`, and `docs/operations.md`
  (`ReadmeDoctests`, `tests/qa_v3_adversarial_regressions.rs`).

## Adversarial QA v4 remediation coverage

The QA v4 remediation pass covers `PB-01`..`PB-10`, `PERF-01`..`PERF-04`,
`SIMP-01`..`SIMP-04`, and `API-01`..`API-04`. Dedicated cross-subsystem regressions are
tracked in `tests/qa_v4_adversarial_regressions.rs` alongside the subsystem unit suites in
`src/bus/tests.rs`, `src/resolver/tests.rs`, `src/lmdb_owner.rs`, `src/journal.rs`,
`src/durability/tests.rs`, `src/helpers.rs`, `src/support.rs`, `src/binding.rs`,
`src/context.rs`, and `src/errors.rs`:

- **PB-01 (external quarantine auth):** external `SagaQuarantined` for unknown or detached
  runs is rejected with `Err(SagaBusPublishError::AdmissionRejected)` before fanout,
  resolver ingress, or durable journaling
  (`src/bus/tests.rs::pb01_external_quarantine_unknown_detached_lookup_failed_and_context_invariants`,
  `tests/qa_v4_adversarial_regressions.rs`).
- **PB-02 (pre-fanout startup refusal without split-brain):** incomplete startup wiring
  (`missing_steps`, missing policy, missing contract, `first_step` mismatch) rejects waiters
  with `Err(SagaReplyError::StartRejected)` and returns `Err(SagaBusPublishError::AdmissionRejected)`
  without latching `BusState.terminals` or broadcasting a synthetic `SagaFailed`, keeping
  retries with the same `SagaContext` clean
  (`src/bus/tests.rs::pb02_rejected_start_for_missing_step_does_not_poison_retry_with_same_context`,
  `tests/qa_v4_adversarial_regressions.rs`).
- **PB-03 (resolver capacity & quarantine append failure fencing):** capacity lets completing
  steps proceed while blocking intermediate work before journaling, and append failure on
  incoming quarantine still fences successors (`src/bus/tests.rs::pb03_*`,
  `tests/qa_v4_adversarial_regressions.rs`).
- **PB-04 (resolver/DAG/clock soundness):** idempotent primary failure upgrade during
  rollback, unseen `StepAccepted` quarantine handling, late unauthorized upstream failure
  handling, backward clock-jump anchor clamping, and malformed/cyclic policy validation
  (`src/resolver/tests.rs::pb04a_*`..`pb04e_*`, `tests/qa_v4_adversarial_regressions.rs`).
- **PB-05 (accepted lifecycle & timeout polling):** ordinary terminal latch clears accepted
  work/`active_accepted`, structured timeout matching dequeues compensation-required polling,
  and accepted-compensation guards (`src/support.rs`,
  `src/durability/tests.rs::wave2a_pb05_*`, `tests/qa_v4_adversarial_regressions.rs`).
- **PB-06 (unconfirmed result quarantine persistence):** persists quarantine and publishes
  without aborting (`src/durability/tests.rs::wave2a_pb06_*`).
- **PB-07 (nested async drop guards):** independent cancellation flags preserve healthy
  accepted steps across nested guard drops (`src/support.rs`).
- **PB-08 (hook panic containment & ambiguous compensation):** ingress hook panics are
  contained, panic quarantine skips completed runs, and ambiguous compensation returns
  quarantined (`src/durability/tests.rs::wave2a_pb08b_*`,
  `src/durability/tests.rs::wave2a_pb05_accepted_compensation_guards_and_pb08c_ambiguous_returns_quarantined`).
- **PB-09 (guarded resolver unsubscribe & admission mailbox reservation):**
  `bus.unsubscribe` routes resolver subscriptions through guarded detach, and mailbox
  reservation counts runs being admitted (`src/bus/tests.rs::pb09_unsubscribe_resolver_subscription_detaches_with_guard`,
  `src/bus/tests.rs::pb09_mailbox_reservation_counts_run_being_admitted`).
- **PB-10 (participant quarantine eviction & LMDB maintenance fencing):** FIFO-bounded
  completed volatile cache, `SagaParticipantSupport::evict_reconciled_quarantine(saga_type, saga_id)` /
  `SagaStateExt::evict_reconciled_quarantine` (leaving durable replay fences intact;
  `TerminalResolver::evict_reconciled_quarantine(saga_id)` qualified as standalone-resolver
  eviction), orphan tracking on `unlatch_terminal_scope`, and fail-closed compaction on
  corrupted terminal fences (`src/support.rs`,
  `src/lmdb_owner.rs::corrupted_terminal_fence_fails_closed_in_compaction`,
  `tests/qa_v4_adversarial_regressions.rs`).
- **PERF-01 (per-job LMDB maintenance & cursor-based `PoisonRunTracker`):** independent
  `next_due` scheduling, owner config restoration, stale poison-entry cleanup, cursor-based
  skip-set avoiding FIFO starvation, and `bytecheck` terminal-fence validation
  (`src/lmdb_owner.rs::maintenance_per_job_deadlines_and_owner_config_restoration`,
  `src/lmdb_owner.rs::poison_tracker_cleans_stale_entries_and_cursor_avoids_fifo_starvation`).
- **PERF-02 (reverse-lookup & zero-copy compaction):** LMDB
  `append_batch_for_run_if_unchanged` reverse lookup and zero-copy compaction
  (`src/journal.rs::lmdb_append_if_unchanged_rev_lookup_and_zero_copy_compaction`).
- **PERF-03 (pending-fence rotation):** `QuarantineLedger` retries pending fences in rotating
  key order without scanning all IDs
  (`src/bus/quarantine.rs::rotation_visits_all_entries_past_failing_one`).
- **PERF-04 (earliest-expired compensation timeout):** selects earliest expired accepted
  compensation entry (`src/resolver/tests.rs::perf04_accepted_compensation_timeout_selects_earliest_expired_entry`).
- **SIMP-01..SIMP-04 (collapsed builders & modularity):** collapsed binding builders and
  testkit modernization (`src/binding.rs`, `src/testkit.rs`), unified engine/durability/recovery
  helpers (`src/helpers.rs`, `src/durability/`), and modular resolver/bus paths with
  post-completed unseen `CompensationAccepted` handling
  (`src/resolver/tests.rs::simp04b_unseen_compensation_accepted_after_completed_quarantines_while_replay_ignored`).
- **API-01 (contract-validated participant bindings & observer mode):**
  `.bind_participant(step_name, depends_on, saga_types)` / `.bind_participant_with_id(...)`
  validate against the contract and register live step coverage, `.bind_observer(saga_types)`
  subscribes topic-only observers, and channel capacity `0` returns
  `Err(SagaBindError::InvalidChannelCapacity)` (`src/binding.rs`).
- **API-02 (validated policy/context constructors & re-exports):**
  `AcceptedStepPolicy::try_new` with encapsulated fields + getters, panic-free
  `SagaContext::{try_new_root, try_next_run_start_millis, try_with_step_name, try_next_step}`,
  and crate-root + `prelude` re-exports of `AcceptedStepPolicyError` and
  `SagaSupportPublishError` (`src/errors.rs`, `src/context.rs`, `src/binding.rs`).
- **API-03 (storage namespace identity & `JournalError` source chain):**
  `ParticipantStore::storage_namespace_id` parity, unique `participant_key` contract with
  `duplicate_participant_store_namespace_attached` warning, and
  `AcceptedStepError::Durability` preserving `#[source] Option<JournalError>`
  (`src/journal.rs`, `src/support.rs`, `src/errors.rs`).
- **API-04 (documentation alignment & doctests):** corrected 4-step startup recovery recipe
  (`bus.publish_strict`, never `SagaIngress`), shared LMDB v4 `participant_key` uniqueness,
  `PB-01`/`PB-02`/`PB-10`/`API-01..03` prose alignment, and `ReadmeDoctests` + rustdoc
  `-D warnings` verification across `README.md`, `docs/*.md`, and `spec/PLAN.md`.

## Adversarial QA v5 remediation coverage

The QA v5 pass hardens `shared-lmdb` storage, bus/resolver/detach/activation invariants,
participant/binding safety, zero-legacy `0.2.0` APIs, and consolidates the 39 integration
test binaries into 5 domain suites:

### Safety regressions (`PB-01`..`PB-12`)

- **PB-01..PB-03 (auth, pre-fanout refusal, resolver overload):** verified alongside QA v4
  regressions (`src/bus/tests.rs::pb01_*`, `pb02_*`, `pb03_*`).
- **PB-04 (panicking subscribers, unactivated watchdog, stale pending fences):**
  panicking subscribers do not kill the resolver actor or fanout, unactivated durable
  resolvers do not tick the watchdog, and `retry_pending_fences` skips proven entries
  without consuming the per-tick budget
  (`src/bus/tests.rs::wave2_pb04_panicking_subscriber_does_not_kill_resolver_actor_or_fanout`,
  `wave2_pb04_unactivated_durable_resolver_does_not_tick_watchdog`,
  `wave2_pb04_retry_pending_fences_skips_stale_without_consuming_budget`).
- **PB-05 (detached gate enforcement):** detached gates reject start admission and
  `read_durable_run_events` (`src/bus/tests.rs::wave2_pb05_detached_gate_rejects_admit_start_and_read_durable`).
- **PB-06 (recovery activation ordering & batched writes):** `activate_recovery` fences
  quarantines before ordinary outcomes and batches writes
  (`src/bus/tests.rs::wave2_pb06_activate_recovery_fences_quarantine_before_ordinary_and_batches_writes`).
- **PB-07 (admission fence escalation parity):** admission fence matches resolver
  escalation for duplicate and completed runs
  (`src/bus/tests.rs::wave2_pb07_admission_fence_matches_resolver_escalation_for_duplicates_and_completed`).
- **PB-08 (external step/compensation gating & lookup-failed quarantine):** external
  reserved-step participant/`CompensationRequested` events are gated, `CompensationRequested`
  ignores reserved empty entries and serializes the queue, and external quarantine lookup
  failures fail closed while deferring reply
  (`src/bus/tests.rs::wave2_pb08_external_reserved_step_participant_and_compensation_requested_gated`,
  `wave2_pb08_external_quarantine_lookup_failed_fails_closed_and_defers_reply`,
  `src/resolver/tests.rs::wave2_pb08_compensation_requested_ignores_reserved_empty_and_serializes_queue`).
- **PB-09 (recovery publish key, restart loop prevention, legacy isolation):** failed
  publish leaves `PANIC_QUARANTINE_PUBLISH_KEY` unmarked, accepted-compensation timeout
  restart2 replays quarantine without looping, and `recover_participants_startup` isolates
  legacy saga errors (`src/durability/tests.rs::pb09a_failed_publish_leaves_quarantine_publish_key_unmarked`,
  `pb09b_accepted_comp_timeout_restart2_replays_quarantine_without_loop`,
  `pb09c_recover_participants_startup_isolates_legacy_saga_errors`).
- **PB-10 (unpersisted volatile quarantine & post-commit panic safety):** unpersisted
  volatile quarantine survives a newer run after recovery, and a post-commit panic during
  a read error does not quarantine a completed run
  (`src/durability/tests.rs::pb10a_unpersisted_volatile_quarantine_survives_newer_run_after_recovery`,
  `pb10b_post_commit_panic_during_read_error_does_not_quarantine_completed_run`).
- **PB-11 (accepted step iterator filtering & fail-closed duplicate namespace):**
  `accepted_workflow_steps()` filters resolved steps and ignores unrelated cancelled
  phases; `try_attach_bus` / `attach_bus` / `attach_saga_bus` reject duplicate live
  durable namespaces with `Err(SagaBindError::DuplicateParticipantNamespace { .. })`
  (`src/support.rs::pb11_accepted_workflow_steps_filters_resolved_and_ignores_unrelated_cancelled_phase`,
  `src/support.rs::pb11_try_attach_bus_rejects_duplicate_durable_namespace`).
- **PB-12 (bus quarantine eviction, waiter sweep, contract check, deadline clamp):**
  `bus.evict_reconciled_quarantine(&ctx)` clears bus, gate, and resolver; duplicate
  waiter sweeps expired entries and consumed quarantine fails fast; invalid contracts are
  rejected on attach; newly compensable `StepAccepted` releases held failures immediately;
  `clamp_anchors` shifts future-skewed accepted deadlines
  (`src/bus/tests.rs::wave2_pb12_evict_reconciled_quarantine_clears_bus_gate_and_resolver`,
  `wave2_pb12_duplicate_waiter_sweeps_expired_and_consumed_quarantine_fails_fast`,
  `wave2_pb12_invalid_contract_rejected_on_attach_for_contract`,
  `src/resolver/tests.rs::wave2_pb12_step_accepted_newly_compensable_releases_held_failure_immediately`,
  `wave2_pb12_clamp_anchors_shifts_future_skewed_accepted_deadlines`).

### Storage, API & maintenance hardening

- **`shared-lmdb` (`heed 0.22 WithoutTls`, `LmdbMultiDbStore` co-location):** dynamic
  `MDB_MAP_FULL` auto-growth (1 GiB -> 16 GiB default cap; pinned with
  `LmdbOpenOptions::new(cap)`), `MDB_MAP_RESIZED` remap, `.with_durability(DurabilityMode)`,
  typed `LmdbConfigError` from `LmdbOpenOptions::from_env()`, BLAKE3 long dedupe hashing
  (`src/lmdb_owner/tests.rs::blake3_dedupe_key_stays_within_lmdb_limit_and_matches_known_vector`),
  zero-write-txn idle maintenance probe (`src/lmdb_owner/tests.rs::idle_maintenance_tick_performs_zero_write_txns`),
  and corrupt `~detail:` index isolation
  (`src/lmdb_owner/tests.rs::corrupt_detail_index_entry_skipped_by_poison_tracker_without_halting_healthy_compaction`).
- **Run-scoped queries & `PERF-03`:** `bus.read_durable_run_events(&ctx)` returns typed
  `SagaBusQueryError` variants (`src/bus/tests.rs::wave4a_read_durable_run_events_returns_typed_query_errors`),
  and `make_room_for_fps` skips zero-fingerprint completed runs
  (`src/bus/tests.rs::wave2_perf03_make_room_for_fps_skips_zero_fingerprint_completed_runs`).
- **Zero-legacy APIs, capability tell ingress, reconnect & typestate setup:**
  `WorkflowSetup`, `#[must_use] SagaBoundParticipant`, `SagaTellEnvelope` +
  `IntoSagaIngressEvent`, supervised channel auto-reconnect on `Closed`, `try_*`
  constructors on `SagaContext` / `TerminalPolicy`, required
  `ParticipantStore::{append_batch_for_run_if_unchanged, is_processed_for_run}`,
  `SagaTerminalReply` (`SagaReplyTo` alias), and `#[non_exhaustive]` outcome/output types.

### Adversarial QA round 19

- **Settled runs leave active tracking:** `retain_terminal_saga_strict` /
  `retain_terminal_event_strict` drop the active state of ordinary runs but keep
  resolved steps for dedup; quarantined runs keep their state
  (`src/state_ext.rs::retain_terminal_saga_strict_clears_ordinary_run_tracking_and_keeps_quarantined`).
- **Evicting one run keeps the rest honest:** `evict_reconciled_quarantine` on an ID with other
  resident runs marks it incomplete, so late evidence and new starts are judged from the journal
  (`src/bus/tests.rs::round19_b1_evict_reconciled_quarantine_multi_run_marks_incomplete`).
- **No reattach beside a running resolver:** a detach made on the resolver's own thread keeps the
  type and journal reserved until the old actor exits
  (`src/bus/tests.rs::round19_b2_reentrant_detach_blocks_reattach_until_actor_drops`).
- **Invalid macro contracts return `Err`:** `define_saga_workflow_contract!` no longer panics on a
  cyclic graph, zero timeout or bad quorum
  (`src/workflow_contract.rs::invalid_macro_contracts_return_err_instead_of_panicking`).
- **One eviction queue per participant run:** a completed run no longer also counts in the orphan
  queue (`src/support.rs::track_completed_candidate_clears_orphan_queue_membership`).

### Adversarial QA round 20

- **Eviction persists the quarantine first:** on a durable resolver `evict_reconciled_quarantine`
  journals a quarantine that is not durable yet before forgetting the run, and returns an error
  without evicting if that append fails. Quarantines derived before activation are fenced in
  admission immediately
  (`src/bus/tests.rs::round20_1a_evict_pre_activation_derived_quarantine_from_journal_does_not_complete`,
  `round20_1b_evict_pre_activation_live_quarantine_fences_and_does_not_complete`,
  `round20_1c_evict_pending_quarantine_fails_while_appends_fail_then_persists_on_recovery`).
- **Settled participant runs stay bounded:** failed and compensated runs re-enter an eviction queue
  even when their terminal broadcast is lost
  (`src/helpers/tests.rs::round20_2a_compensated_runs_without_terminal_broadcast_are_bounded`,
  `round20_2b_executing_runs_above_limit_then_failed_are_bounded`).
- **Headerless rows stay with their run:** implicit rows closed by one run's terminal are not
  evidence for its successor
  (`src/state_ext.rs::round20_3_identified_pre_run_implicit_does_not_leak_into_successor_run`).

### Consolidated 5-suite integration test mapping

All 39 legacy integration test binaries are consolidated into 5 domain binaries (earlier
citations to `tests/<name>.rs` now live under `tests/<suite>_suites/<name>.rs`):

| Binary | Suite directory | Modules |
|---|---|---|
| `lifecycle_e2e` | `tests/lifecycle_e2e_suites/` | `async_participant_integration`, `async_workflow_lifecycle_e2e` (`test-harness`), `fixtures_selftest`, `order_lifecycle_e2e`, `parallel_failure`, `saga_testkit_smoke` (`test-harness`) |
| `bus_resolver` | `tests/bus_resolver_suites/` | `bus_drop_deadlock`, `start_backpressure`, `resolver_journal_ownership`, `r29_journal_sequence` (`lmdb`), `qa_review_bus`, `qa_remediation_bus`, `qa_rechallenge_bus`, `qa_review4_bus`, `qa_review5_bus`, `qa_review_resolver`, `qa_remediation_resolver`, `qa_remediation_resolver_journal` |
| `durability_memory` | `tests/durability_memory_suites/` | `durability_in_memory`, `durability_integration`, `qa_review_durability`, `qa_rechallenge_durability`, `qa_review_state`, `qa_remediation_state`, `qa_rechallenge_state`, `qa_review4_state`, `qa_review_helpers`, `qa_remediation_helpers`, `qa_rechallenge_helpers`, `qa_review5_helpers`, `qa_review4_participants`, `qa_remediation_workflows`, `qa_remediation_integration` |
| `durability_lmdb` | `tests/durability_lmdb_suites/` | `durability_lmdb_integration`, `qa_shared_lmdb_adversarial` |
| `adversarial_regressions` | `tests/adversarial_regressions_suites/` | `qa_adversarial_remediation`, `qa_v2_adversarial_regressions` (`lmdb,test-harness`), `qa_v3_adversarial_regressions` (`lmdb,test-harness`), `qa_v4_adversarial_regressions` (`lmdb,test-harness`) |
