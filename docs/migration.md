# Migration: production saga safety remediation

Baseline: `583cd830fda8b4518a7aa7a6a6d7e8f654079a1f`. This change set is merged on
`main` as `394a5e2` (PR #54), with the actor-resource-lifecycle follow-up `5af675f`
(PR #55) covered in item 15 below. The crate version in `Cargo.toml` is now bumped to
`0.2.0` to reflect the remediated API and storage schema (see the 0.2.0 section below).
The repository contains no automated publication step; complete release validation
before publishing. Nothing in these notes authorizes publication or certifies production
operation.

## Rollback and step admission changes after 1fe48ce

The API and archive formats are unchanged. Custom publishers must wait for
the exact run and step's undo request before reporting undo progress. A failed
step's late completion reaches the resolver without triggering new work.
Match the `AdmissionRejected` variant when handling refusals. Its message now
covers all saga events.

Review in-flight rollbacks and external receipts before upgrading. Recovery
quarantines a conflict between a recorded request and the newly selected
owner. Already closed histories are not repaired automatically. If older
records show an unmatched undo acknowledgement or a dependent execution after
failure, follow the [reconciliation procedure](operations.md#administrative-reconciliation).
Missing compacted detail alone cannot establish whether an effect ran.

## Delivery and restart changes after b4b711f

The public API and persisted event formats are unchanged.

- **Replay the whole dependency path.** Custom publishers must supply prerequisite completions for the same run. A leaf completion alone no longer proves a successful chain. A result waiting for a prerequisite or failure decision can report only resolver delivery. Keep observers nonblocking and follow terminal outcomes.
- **Finish recovery before relying on undo delivery.** Publish every participant’s recovery evidence before activation. An unstarted request can be delivered at activation even if only the resolver recorded it. Preserve the original participant store and execution keys. A durable acceptance or completion prevents a new physical undo. A started undo with an uncertain outcome needs reconciliation.
- **Review late effects.** A participant can return a prepared effect after a sibling stops the run. Managed ingress checks again before dispatch, preserves evidence on refusal and checks current rollback ownership before executing queued undo. Reconcile uncertain external receipts before retrying.

## Unreleased changes after 0c9b3f8

- **Custom resolver journals must implement `append_batch`.** Commit all events in one transaction, return consecutive sequence numbers in input order and treat an empty batch as a no-op. On error roll back rows, sequence allocation and the run high water. Wrappers should delegate to the underlying atomic implementation. Wrappers around shared storage should also forward `storage_namespace_id`, or `instance_identity` for a shared in-memory instance.
- **Publish progress only for admitted runs.** Keep the exact context, including the original start time. A registered workflow or step requires an attached resolver. Unknown runs and unavailable lookups fail before participant delivery. A delayed `StepStarted` on a fenced run returns an admission error. Late outcome evidence can still reach the resolver without starting another step. Public `SagaCompleted` and `SagaFailed` publications are refused even before setup. Tests should drive completion through the resolver.
- **Use one effective policy and one owner.** Registration and attachment must agree on the graph, policy ID, success criteria, failure authority and deadlines. Re-registering a contract also checks its first step. Drain and unsubscribe the old owner before binding a replacement. Recover the same participant namespace and key. An existing forward claim with missing participant proof requires reconciliation. Use observers for extra listeners. One live resolver may own a journal instance or physical namespace within a process. Enforce a single writer across processes in deployment.
- **Recover before activation.** Prefer `setup.recover_and_publish_step(&mut support, step_name)?`. The batch helper accepts `(step_name, saga_type)` pairs for registered steps on the same bus. Handle `RecoveryCollectionError::InvalidRegistration` and `BusMismatch`. For split recovery, call `durability::publish_recovered_participant_events` with the collected events in order. Unresolved histories missing their start and late forward proof after undo now require reconciliation.
- **Check the step name against stored history.** `RecoveryCollectionError::RegistrationOwnerMismatch` means the stored execution names a different owner. Check the registration and participant key before retrying. Receipt-only dependencies and resolver request contexts do not establish ownership.
- **Handle recovery delivery and persistence separately.** Publication counts only events with positive delivery, including buffered ingress. A previous `PANIC_QUARANTINE_PUBLISH_KEY` can survive a lost message. Managed recovery checks the exact resolver journal before suppressing quarantine. If `ReadResolverQuarantine` occurs, restore journal access and repeat recovery before activation. Existing participant markers need no migration.
- **Expect deferred dependencies.** Recovery sends completions to the resolver first. Activation delivers eligible triggers with the original payload after applying failures, quarantines and deadlines. A decisive failure permits previously triggered siblings to settle and stops new dependent work. An accepted quarantine blocks reuse of the ID while its write is pending.
- **Check publishers during step renames.** Clean progress for an undeclared step returns `AdmissionRejected`. Evidence of possible effects goes to the resolver for quarantine and reconciliation. Historical rows remain readable.
- **Run blocking administration outside resolver callbacks.** Eviction and unfinished activation return `SagaBusSetupError::BlockingResolverOperation` before queuing the operation. Duplicate workflow owners return `SagaBusSetupError::WorkflowStepAlreadyBound`.
- **Review delivery alerts.** `RequiredPathDeliveryShortfall` now counts workflow owners alone, before resolver delivery. Remove the resolver from any thresholds based on these fields. Successful `PublishStats` are unchanged. The minimum is a lower bound. Inspect the listed alternatives and missing receipts to diagnose an unsatisfied dependency.

These changes preserve the LMDB schema and archive tags. Retain existing journals and external receipts during rollout. On rollback use a compatible reader and keep quarantined identities blocked until reconciled.

## Breaking changes

1. **Exhaustive enums grew.** `ParticipantEvent` and `TerminalResolverJournalError` gained
   variants. Update exhaustive downstream matches; recovery evidence is not success.
   `ParticipantRunEvidence` also gained `undo_required` and
   `forward_definitively_rejected` (default false, derived exact-run evidence); update
   explicit struct literals or construct with `Default`. Rejection is not physical
   cancellation and no archive field/tag was added for this derived marker.
2. **Archive tags are appended.** Original tags 0–11 are not renumbered; appended tags
   12–14 retain run, terminal and reconciliation records. Tag 15 is
   `ParticipantForwardOutcomeRecorded { outcome: ParticipantForwardOutcome }`. The proof
   contains original completion context, output, input, compensation, optional declared
   effect/receipt and recording time. `record_forward_outcome_strict` persists it before
   publication; `participant_run_evidence_strict` distinguishes proof from a raw result.
   Recovery resends `completion_event()` without executing the effect. Missing proof is
   uncertainty. Tags are pinned by `tests/qa_remediation_state.rs` and
   `tests/qa_review_state.rs`. Tag 16 is
   `ParticipantDependencyCompletedRecorded { context, recorded_at_millis }`: run-scoped
   AllOf dependency observations written strictly before being marked seen and read back
   by exact type/ID/start (`record_dependency_completion_strict`,
   `completed_dependency_steps_strict`; covered in `tests/qa_rechallenge_state.rs`). Plain
   `Completed`/accepted completion uses a single tag-15 append; declared effects keep
   result-then-proof. Old readers cannot decode new tags. Upgrade every reader
   before enabling writers; do not roll an old binary onto new records.
3. **Declared effects fail closed.** `CompletedWithEffect` invokes `dispatch_effect` on
   the participant/workflow trait. The default is `Unsupported` and quarantines. Return
   `EffectDispatchOutcome::Durable { receipt }` only after durable application handoff.
   The confirmation retains the receipt, but is not an external outbox. Plain `Completed`
   needs no hook. All external effects and hooks still require stable idempotency keys.
4. **Legacy execution needs identity.** Unidentified execution/panic history blocks
   recovery and participant store open until application reconciliation. The SDK never
   invents a timestamp. Registration-only legacy history may admit its first identified
   run. Confirmed results recover; unconfirmed legacy results require reconciliation.
5. **Failure no longer resolves uncertainty.** Partial delivery, failed undo, unresolved
   forward/undo expiry or an unconfirmed result quarantine with retained evidence.
   Recovery does not quarantine idle admission or healthy accepted work merely by age.
6. **Low-level accepted APIs are fenced.** Admission checks durable identity and execution
   history; clearing volatile maps cannot reopen execution. Completion may return
   `SagaQuarantined` for late identified evidence; publish every returned event and do not
   assume all successful returns are `StepCompleted`. Result-write failure is an error
   with retained reconciliation evidence where storage permits. Reconciliation is not
   permission to repeat a remote effect. Keep execution IDs stable within, and distinct
   across, runs; ambiguous callback identity requires application reconciliation.
7. **Admission and replies are run-scoped.** Starts are reserved before fanout; durable
   starts are journaled strictly. A refused start must not affect the existing owner.
   Use `register_terminal_reply_for_run`, `cancel_terminal_reply_for_run`,
   `take_terminal_reply_for_run`, and `take_terminal_outcome_for_run` with the full
   `SagaContext` (preserving type, ID, and start). Internal reply completion/rejection
   (`complete_terminal_reply_for_run` / `reject_terminal_reply_for_run`) is `pub(crate)`
   and driven only by the resolver and bus admission paths. Legacy ID-only waiter APIs
   were removed in v0.2 (see the QA v2 section below).
8. **Pruning is destructive.** Permanent fences and unresolved evidence are not routine
   cleanup targets. Resolver compaction preserves fences and all quarantined/unresolved
   history. `prune_saga_strict` and backend pruning remove replay protection.

9. **The shared LMDB schema is 4 and there is no automatic upgrade.** Participant and
   resolver stores share one environment. Opening a schema 1, 2, or 3 store, an unversioned
   store, or the old split `journal`/`dedupe` layout fails without modifying it. Drain
   in-flight sagas and start with a new path; keep the old store for reconciliation.
10. **Admission lookups and capacity are explicit.** A custom
    `TerminalResolverJournal` must implement every method without a default:
    `max_run_start_millis`, `append`, `append_batch`, `read_all`, `read_saga_for_type_bounded`,
    `visit_unresolved_runs_for_saga_type`, `compact_terminal_detail`, and
    `prune_resolved_before`. Defaulted methods include
    `read_run_for_type_bounded` (filters `read_saga_for_type_bounded` by exact
    `saga_started_at_millis` before counting against `max_entries` so sibling runs
    never cause false capacity errors) and the hidden identity hooks.
    Append/read-only journals no longer compile; the lookup-capability flag and the
    journal error's `Unsupported` variant were removed. `read_saga_for_type_bounded`
    and `read_run_for_type_bounded` must return the complete matching history or
    `Err(TerminalResolverJournalError::LookupCapacityExceeded { max_entries })`, never
    a truncated one. `SAGA_ADMISSION_CAPACITY` bounds resident IDs **and runs**,
    including multiple runs reusing an ID; oversized unresolved recovery or a per-ID
    miss fails visibly rather than forgetting fences.
11. **Accepted timeout output includes the step disposition.** `FailStep` publishes
    `StepFailed` before ordinary terminal failure or undo requests so the owner can
    durably record its resolution. A step's safe disposition is independent of its
    authority to fail the whole saga. `requires_compensation=true` still retains
    owned undo; `false` never erases a real result or already-requested undo.
12. **Managed start hook timing changed.** Workflow `on_emitted_transition` sees
    `StepStarted` before business execution. With an attached bus, helper emit sinks
    observe an already-published start; do not forward that event to the bus again.
    Managed sync/async wrappers suppress the duplicate bus send, not the observer hook.
13. **Owned no-effect rollback is durably acknowledged.** Definitive accepted rejection
    can remove only an unrequested potential queue entry. Requested undo remains owned;
    exact-run rejection without conflicting effect/undo evidence allows strict
    `CompensationCompleted` before acknowledgement without business undo. Completion
    hooks include this logical no-op. Failed completion persistence quarantines and sends
    no acknowledgement. Duplicate/cold/startup resend needs proof, not missing rows.
14. **Release completion is observable.** `SagaBusReleaseWaiter`, returned by
    `SagaChoreographyBus::release_waiter()`, exposes `wait_timeout(Duration) -> bool`.
    Obtain it before dropping public owners and wait only off-actor/off-callback. True
    observes actual bus-owned resource destruction; it does not shut down work, resolve
    sagas, close application-held journal clones or physically cancel external work.
15. **Resource lifecycle follow-up (`5af675f`, additive).**
    `SagaChoreographyBus::detach_terminal_resolver(saga_type) -> bool` is the supported
    resolver removal path: it unsubscribes the resolver and stops its actor and
    watchdog, does not resolve in-flight waiters, and new starts for the type fail
    closed while detached until a replacement is attached (and, for durable
    resolvers, recovery is activated). Simply releasing the attachment subscription
    is not a full detach. Dropping the last public bus now runs lifecycle shutdown on
    a dedicated cleanup thread instead of on scheduler workers. Crate LMDB handles
    close their (path-keyed, process-shared) environment only when the last same-path
    handle drops; dropping one of several openers leaves the others usable. In
    `SagaTestWorld`, participant-handle `shutdown()` now unsubscribes the participant
    from the bus before stopping its actor, where subscriptions previously leaked for
    the life of the bus.

16. **Unused and duplicate APIs were removed.** Replace each as follows:
    - `record_event`, `check_dedupe`, `prune_saga`: use the `_strict` versions, which
      return storage errors instead of only logging them.
    - `complete_terminal_reply`, `reject_terminal_reply`, `take_terminal_reply`: replaced
      by internal `pub(crate)` `*_for_run` completion/rejection and public
      `take_terminal_reply_for_run` / `take_terminal_outcome_for_run`.
    - `bind_sync_workflow_participant_{channel,channel_lazy,tell}`: use the same name with
      `_strict`; the behavior is identical.
    - `SagaChoreographyEvent::step_failed_for_actor_id`: use `step_failed_for_participant`.
    - `SagaContext::for_compensation`, `SagaContext::elapsed_millis`: no replacement.
17. **A step failure waits for running siblings.** Previously a failure with no completed
    effect quarantined the saga at once if a parallel step was still running. The saga now
    waits for that step, undoes it and ends as an ordinary `SagaFailed`. It quarantines
    only if the step has no result by the timeout. Failure replies can arrive later.
18. **An overloaded resolver refuses new starts.** Previously a burst filled the resolver
    mailbox and quarantined sagas that were already running. Handle `AdmissionRejected`
    from `publish_strict` and retry later; see the limits in
    [operations.md](operations.md).

## 0.2.0 remediation (PB-01..PB-08)

1. **Crate version bump:** `Cargo.toml` bumped from `0.1.0` to `0.2.0`.
2. **Shared LMDB schema 4 (no automatic upgrade):** bumped from schema `3` to `4`.
   Participant keys are now `{namespace}{saga_id:020}:{hex(saga_type)}:{start:020}:` and
   multiple workflows can share one LMDB directory via
   `LmdbTerminalResolverJournal::open_for_saga_type(path, saga_type)`
   (`rt:{hex(saga_type)}:` prefix-disjoint from `"r:"`). `open()` defaults to
   `SAGA_LMDB_MAP_SIZE_BYTES` (`1 GiB`) and reuses an already-open environment on the
   same canonical path; conflicting explicit `open_with_map_size` calls or `map_size == 0`
   fail closed. Drain in-flight sagas and open a fresh schema-4 directory; unversioned,
   v1, v2, v3, and split layouts are refused without modification.
3. **Appended archive tag 17 & reconciliation evidence:** appended
   `ParticipantEvent::ParticipantEffectReconciliationEvidence` (tag `17`; tags `0..=16`
   unchanged) and `ParticipantRunEvidence::{reconciliation_effect, reconciliation_receipt}`
   to retain declared `effect` and `receipt` when tag-15
   `ParticipantForwardOutcomeRecorded` persistence fails after `dispatch_effect` succeeded.
4. **Encapsulation & narrowed visibility:** encapsulated fields on
   `SagaParticipantSupport`, `SagaParticipantState` / typestate structs (dead
   `TimestampedEvent` removed), and `TerminalPolicy` (construct with
   `TerminalPolicy::new` / `try_new` and read via getters). Narrowed
   `complete_terminal_reply_for_run`, `reject_terminal_reply_for_run`,
   `publish_to_saga_type`, and `handle_*_saga_event_with_emit` to `pub(crate)`.
5. **Typed `thiserror` errors:** added `SagaContractError`, `SagaBusSetupError`,
   `SagaBindError`, and `SagaSupportPublishError`; implemented `Display` /
   `std::error::Error` on `SagaBusPublishError`, `AcceptedStepError`,
   `AcceptedStepPolicyError`, `StepError`, `CompensationError`, and
   `RecoveryCollectionError`; removed dead
   `SagaBusPublishError::TerminalEscalationPartialDelivery`. Invalid `saga_type` topics
   (must be `1..=100` ASCII bytes, no whitespace/control chars) return typed `Err(...)`
   instead of panicking.
6. **Additive async workflow & ergonomics APIs:** added `AsyncSagaWorkflowParticipant`,
   `HasAsyncSagaWorkflowParticipants`, `bind_async_workflow_participant_*_strict`,
   `apply_async_workflow_participant_saga_ingress*`, `spawn_and_bind_*`,
   `SagaParticipantSupport::try_new`, and `SagaContext::new_root`.

## 0.2.0 QA v2 cleanup

The follow-up QA v2 pass tightens encapsulation, removes legacy/unscoped/panicking APIs,
and aligns storage, resolver, and ingress semantics:

1. **Removed legacy APIs:**
   - ID-only waiter APIs: `register_terminal_reply`, `cancel_terminal_reply`,
     `take_terminal_outcome` (use `*_for_run` with full `SagaContext`).
   - Process-global bus: `global_saga_choreography_bus` (pass an explicit
     `SagaChoreographyBus`).
   - Panicking topic subscriptions: `subscribe_fn`, `subscribe_saga_type_fn` (use
     `subscribe_checked_fn`, `subscribe_workflow_step_fn`, or
     `subscribe_workflow_step_with_contract_fn`).
   - Legacy workflow/contract helpers: `WorkflowDependencySpec`, unchecked
     `workflow_saga_types` / `async_workflow_saga_types` (use `checked_workflow_saga_types` /
     `checked_async_workflow_saga_types`).
   - Ad-hoc `.contains(&str)` matching on typed errors (match enum variants directly).
   - Unscoped `SagaParticipantSupport` / `SagaStateExt` / `durability` accepted-step and
     accepted-compensation helpers (superseded in QA v3 by `actor.accept_step(...)`,
     `actor.accepted_step(saga_type, saga_id, exec_id)`, and
     `actor.accepted_compensation(saga_type, saga_id, exec_id)` handles).
   - Legacy LMDB helper aliases: `default_runtime_dir`, `SagaLmdbBackedActor`,
     `open_saga_lmdb_actor`.
   - Split startup recovery: `collect_startup_recovery_events*` and
     `recover_accepted_workflow_steps_for_saga_type` (replaced by atomic single-pass
     `recover_participant_startup_for_saga_type`, `recover_participants_startup`, and
     `recover_and_publish_participant_startup`).
2. **Primary vs best-effort publishing:** `SagaChoreographyBus::publish` was renamed to
   `publish_best_effort`; use `publish_strict` for production paths.
3. **`SagaContext` encapsulation:** struct fields are now `pub(crate)`; read via getters
   and construct/derive via `SagaContext::new_root`, `SagaContext::from_parts`,
   `next_step`, and `with_*` builders.
4. **Irreversible declared effects & `#[non_exhaustive]` events:**
   `SagaChoreographyEvent` is now `#[non_exhaustive]` (also `StepAccepted` and
   `CompensationAccepted`), and `StepCompleted` gained `has_declared_effect: bool`
   (construct with `SagaChoreographyEvent::step_completed` or
   `step_completed_with_effect`). The resolver tracks irreversible effects directly,
   undoes compensable peers first, and emits `SagaQuarantined` instead of `SagaFailed`.
5. **Typed configuration & open options:**
   - `SagaBusConfig` (`SagaBusConfig::from_env()`, `SagaChoreographyBus::with_config`)
     replaces process-global `OnceLock` bus env reads.
   - `LmdbOpenOptions` and `LmdbMaintenanceConfig` configure `open_with_options` /
     `open_for_saga_type_with_options`, validating map size against OS page size,
     enforcing `max_readers >= 8`, running `clear_stale_readers()` on open, and
     refusing `"r:"` vs `"rt:"` split-brain opens.
   - `dedupe_key` keeps short markers hex-encoded and hashes longer markers (up to
     `MAX_DEDUPE_KEY_BYTES` = 4 KiB) with `"h:"` + SHA-256 base64url.
6. **Binding & ingress hardening:**
   - Added `ChannelMode::{Eager, Lazy}`, `spawn_and_bind_sync_participant_channel`,
     `spawn_and_bind_async_participant_channel`, and
     `spawn_and_bind_*_workflow_channel_with_opts`.
   - Binding validates participant `depends_on()` strictly against
     `SagaWorkflowContract` in either registration order (contract-first or bind-first).
   - Start gating uses `workflow_satisfiable` rather than requiring every unused
     branch step when `AnyOf`/`Quorum` criteria are satisfied.
   - The 4-argument managed ingress helpers fail closed when no bus is attached
     (quarantining non-terminal ingress locally without executing business logic).
7. **Contract macro cleanup:** `define_saga_workflow_contract!` now uses bare
   `on_start`, bare `any`, and `success_criteria: all_of [...]` (QA v3 removed the
   legacy `on_start ()`, `any ()`, and `required_steps: [...]` syntax).
8. **Async workflow compensation & timeout polling:** added
   `complete_accepted_async_workflow_compensation[_and_publish]`,
   `complete_accepted_async_participant_compensation_and_publish`,
   `complete_accepted_participant_compensation_and_publish`,
   `complete_accepted_workflow_compensation_and_publish`, and
   `poll_accepted_compensation_timeouts`.

   (See the QA v3 section below for the current zero-legacy API surface that supersedes
   earlier v0.2 / QA v2 helper names listed here for historical traceability.)

## QA v3 Remediation & Zero-Legacy API Consolidation

The QA v3 pass resolves `PB-01`..`PB-12`, `PERF-01`..`PERF-04`, `SIMP-01`..`SIMP-04`,
and `API-01`..`API-04`, and removes every remaining legacy alias so the crate exposes
a single canonical API surface:

1. **Zero-legacy API removals and replacements:**
   - **`define_saga_workflow_contract!`:** canonical bare `on_start`, bare `any`, and
     `success_criteria: all_of [...]` (or `any_of` / `quorum`). Deleted `on_start ()`,
     `any ()`, and `required_steps: [...]`.
   - **`LmdbTerminalResolverJournal`:** scoped-only `open(path, saga_type)` and
     `open_with_options(path, saga_type, options)` using `"rt:{hex(saga_type)}:"`
     exclusively. Deleted unscoped `open(path)` and `open_for_saga_type*`. Existing
     unscoped `"r:"` history is refused fail-closed on open.
   - **`ParticipantStore` & `TerminalResolverJournal`:** `ParticipantStore` is
     scoped-only (`append_for_run`, `append_batch_for_run`,
     `append_batch_for_run_if_unchanged`, `read_for_saga_type`, `prune_for_saga_type`,
     `check_and_mark_for_run`, `is_processed_for_run`, `mark_processed_for_run`,
     `remove_processed_for_run`, `compact_terminal_detail(batch_limit)`,
     `prune_resolved_before`). `TerminalResolverJournal` replaces `read_saga_bounded`
     with `read_saga_for_type_bounded`, adds `append_batch`, and takes `batch_limit` on
     `compact_terminal_detail(batch_limit)`. `SagaStateExt::prune_saga_strict` is now
     `prune_saga_for_type_strict`.
   - **Fluent spawning and binding (`src/binding.rs`):** replaced the 18 deleted
     `bind_*` / `spawn_and_bind_*` and `checked_*_workflow_saga_types` free functions
     with `bus.spawn_sync(actor)`, `bus.spawn_async(actor)`, `bus.bind_sync(&actor_ref)`,
     and `bus.bind_async(&actor_ref)` fluent builders (`.channel::<C>(name, cap)`,
     `.lazy()`, `.mode(ChannelMode::...)`, `.tell(map_fn)`, `.spawn_opts(opts)`,
     `.bind_workflow()`, `.bind_participant(...)`) and trait method
     `Has[Async]SagaWorkflowParticipants::checked_saga_types()`. `spawn_*` attaches
     the bus automatically and validates steps/`depends_on()`; `bind_*` requires prior
     `attach_saga_bus` (and validates steps/`depends_on()` on `.bind_workflow()`).
   - **Fluent `SagaIngress` & unified panic quarantine (`src/durability/ingress.rs`):**
     replaced free-function `apply_*_saga_ingress*` helpers with
     `SagaIngress::{sync_participant, sync_workflow, async_participant, async_workflow}(actor, event)`
     (`.detached()`, `.on_terminal`, `.on_emitted`, `.on_invalid`, `.apply()`) and
     `durability::run_phase_quarantined` / `durability::run_async_phase_quarantined`.
   - **Scoped accepted handles (`SagaStateExt`):** replaced free-function
     accepted-step/compensation helpers with `actor.accept_step(...)`,
     `actor.accepted_step(saga_type, saga_id, exec_id).{complete, complete_and_publish, fail, fail_and_publish, progress, progress_and_publish}`,
     `actor.accepted_compensation(saga_type, saga_id, exec_id).{complete_participant, complete_async_participant, complete_workflow, complete_async_workflow, fail, progress}[_and_publish]`,
     `actor.poll_accepted_step_timeouts(now)`, and
     `actor.poll_accepted_compensation_timeouts(now)`.
   - **Public submodules & `prelude`:** organized curated exports under `binding`,
     `contracts`, `durability`, `resolver`, `storage`, `state`, `testkit`, and
     `prelude` with a slim crate root.
2. **Hardened bus, context, event, and resolver semantics:**
   - **`PB-01`:** internal `PublishOrigin::Resolver` identifies ordinary terminal
     events; external callers cannot use `TERMINAL_RESOLVER_STEP` or skip
     pre-activation/known-run quarantine checks.
   - **`PB-02` / `API-02`:** typed `SagaReplyError`
     (`SagaReplyToResult = Result<SagaReplyTo, SagaReplyError>`), validated
     `SagaContext::{try_new_root, try_from_parts}` with `MAX_OBSERVABLE_RUN_START_MILLIS`
     ceiling, and `SagaContextError`.
   - **`PB-03`..`PB-12`:** tombstoned panic-quarantine replay preserving `participant_id`
     and durable expiry persistence (`PB-03`); older-run quarantine fencing and
     directional cross-run escalation parity (`PB-04`); `DetachGuard` blocking concurrent
     reattachment/policy wiring during detach plus high-water validation (`PB-05`);
     DAG/rollback/renewal soundness, `TerminalPolicy::try_new`, and `clamp_anchors_to_now`
     (`PB-06`); waiter preservation on replay/duplicate start and `r:`/`rt:` reopen
     lockout closure (`PB-07`); dropped async phase cancellation marking and drop-panic
     containment (`PB-08`); watchdog wake outside admission lock, unqueued pending-fence
     tracking, transactional `complete_resident`, coalesced `poll_pending`, and ingress
     overflow abandonment (`PB-09`); `AcceptedStepError::PublishFailed { saga_id, execution_id, event, source }`
     carrying the committed event (`PB-10`); `ParticipantStore` event-key and empty
     `saga_type` validation (`PB-11`); background LMDB unreadable-run isolation via
     `UnreadableRunTracker` and fail-closed foreground maintenance (`PB-12`).
   - **`PERF-01`..`PERF-04`:** atomic live-compensation fast path (`PERF-01`), resolver
     `append_batch` committing derived terminals in one transaction (`PERF-02`), terminal
     step-tracking release + `TerminalResolver::evict_reconciled_quarantine` (`PERF-03`),
     lock-free quarantine mirror + `BTreeSet` O(expired) deadline index (`PERF-04`), and
     private `SagaBusConfig` fields with `resolver_mailbox_capacity` / `waiter_capacity`.
   - **`SIMP-01`..`SIMP-04`:** unified run analyzer and quarantine primitives, single
     `SagaIngress` builder, post-failure escalation matrix cleanup, and modularized
     public submodules.
   - **`API-01`..`API-04`:** fluent spawn/bind builders, scoped accepted handles,
     zero-legacy API removals, and documentation contradiction fixes across `README.md`,
     `docs/architecture.md`, `docs/integration_guide.md`, and `docs/operations.md`.
   Cross-subsystem regressions are tracked in `tests/qa_v3_fault_regressions.rs`.

## QA v4 Remediation Coverage

The QA v4 remediation pass closes `PB-01`..`PB-10`, `PERF-01`..`PERF-04`, `SIMP-01`..`SIMP-04`,
and `API-01`..`API-04` across bus admission, resolver soundness, LMDB maintenance,
participant durability, bindings, and public API ergonomics. Primary cross-subsystem
regressions live in `tests/qa_v4_fault_regressions.rs` alongside the subsystem unit
suites in `src/bus/tests.rs`, `src/resolver/tests.rs`, `src/lmdb_owner.rs`, `src/journal.rs`,
`src/durability/tests.rs`, `src/helpers.rs`, `src/support.rs`, `src/binding.rs`,
`src/context.rs`, and `src/errors.rs`:

1. **External quarantine auth & pre-fanout refusal (`PB-01`, `PB-02`):** external
   `SagaQuarantined` for unknown or detached runs is rejected with
   `Err(SagaBusPublishError::AdmissionRejected)` before fanout, resolver ingress, or durable
   journaling (`PB-01`). Pre-fanout startup wiring violations (`missing_steps`, missing
   policy, missing contract, `first_step` mismatch) reject registered waiters with
   `Err(SagaReplyError::StartRejected)` and return `Err(SagaBusPublishError::AdmissionRejected)`
   **without** latching `BusState.terminals` or broadcasting a synthetic `SagaFailed`, so
   retries with the same `SagaContext` after wiring completes never split-brain (`PB-02`).
2. **Capacity, resolver soundness & participant lifecycle (`PB-03`..`PB-10`):**
   - `PB-03`: resolver capacity lets completing steps proceed while blocking intermediate
     work before journaling, and append failures on incoming quarantines still fence
     successors.
   - `PB-04`: idempotent primary failure upgrade during rollback, unseen `StepAccepted`
     quarantine handling, late non-authoritative upstream failure ignoring, backward clock-jump
     anchor clamping, and malformed/cyclic workflow-step rejection in `TerminalPolicy::try_new`.
   - `PB-05`: ordinary terminal latch clears accepted work/`active_accepted`, structured
     timeout matching and compensation-required poll dequeue, and accepted-compensation guards.
   - `PB-06`: unconfirmed result quarantines persisted with non-aborting publish.
   - `PB-07`: nested async drop guards keep independent flags so healthy accepted steps
     survive drop.
   - `PB-08`: ingress hook panics contained, panic quarantine skips completed runs, and
     ambiguous compensation returns quarantined.
   - `PB-09`: `bus.unsubscribe` routes resolver subscriptions through guarded detach, and
     mailbox reservation counts runs being admitted.
   - `PB-10`: FIFO-bounded completed volatile cache, `SagaParticipantSupport::evict_reconciled_quarantine(saga_type, saga_id)` /
     `SagaStateExt::evict_reconciled_quarantine` (keeping durable replay fences intact;
     `TerminalResolver::evict_reconciled_quarantine(saga_id)` qualified as standalone-resolver
     volatile eviction), and orphan-candidate tracking on `unlatch_terminal_scope`.
3. **Performance & maintenance (`PERF-01`..`PERF-04`):** per-job `next_due` scheduling,
   cursor-based `UnreadableRunTracker` (avoiding FIFO starvation), and terminal fence
   `bytecheck` validation in `LmdbMaintenanceConfig` (`PERF-01`); zero-copy compaction and
   reverse-lookup `append_batch_for_run_if_unchanged` (`PERF-02`); unqueued pending-fence
   refill without scanning IDs (`PERF-03`); earliest-expired accepted-compensation timeout
   selection (`PERF-04`).
4. **Simplification & modularization (`SIMP-01`..`SIMP-04`):** collapsed binding builders
   and testkit modernization (`SIMP-01`..`SIMP-02`), engine/durability/recovery helper
   consolidation (`SIMP-03`), and resolver/bus modularity plus post-completed unseen
   `CompensationAccepted` parity (`SIMP-04`).
5. **Breaking/API hardening & docs (`API-01`..`API-04`):**
   - **`API-01`:** `bus.bind_sync(&actor_ref)` / `bus.bind_async(&actor_ref)` now require
     `.bind_participant(step_name, depends_on, saga_types)` (or `.bind_participant_with_id(...)`)
     with contract validation and live step coverage; `.bind_observer(saga_types)` provides
     topic-only subscription; channel capacity `0` returns
     `Err(SagaBindError::InvalidChannelCapacity)`.
   - **`API-02`:** `AcceptedStepPolicy::try_new(idle_timeout, hard_timeout, timeout_outcome)`
     (encapsulated fields + getters), panic-free `SagaContext::{try_new_root, try_next_run_start_millis, try_with_step_name, try_next_step}`,
     and crate-root + `prelude` re-exports of `AcceptedStepPolicyError` and
     `SagaSupportPublishError`.
   - **`API-03`:** `ParticipantStore::storage_namespace_id`, `LmdbParticipantStore` unique
     `participant_key` contract with `duplicate_participant_store_namespace_attached` warning,
     and `AcceptedStepError::Durability` preserving `#[source] Option<JournalError>`.
   - **`API-04`:** fixed 4-step startup recovery recipe (now use
     `durability::publish_recovered_participant_events`), shared LMDB v4 `participant_key` uniqueness docs, pre-fanout
     `SagaStarted` refusal / external `SagaQuarantined` auth alignment, standalone vs
     participant `evict_reconciled_quarantine` docs, and `ReadmeDoctests` / rustdoc
     `-D warnings` verification.

## QA v5 (`0.2.0`) — Finalized Zero-Legacy Cleanups

The QA v5 pass finalizes the `0.2.0` API surface with zero legacy shims, hardens
`shared-lmdb` storage and supervised restarts, and consolidates the integration test
matrix:

1. **Removed unvalidated constructors in favor of `try_*`:**
   - Removed `SagaContext::{new_root, from_parts, with_step_name, next_step}`; use
     `SagaContext::{try_new_root, try_from_parts, try_with_step_name, try_next_step}`
     (returning `Result<SagaContext, SagaContextError>`). `from_parts_unchecked` and
     `next_step_unchecked` are restricted to `#[cfg(any(test, feature = "test-harness"))]`.
   - Removed `TerminalPolicy::{new, with_overall_timeout, with_stalled_timeout, with_failure_authority, with_workflow_steps, with_owned_workflow_steps}`;
     use `TerminalPolicy::{try_new, try_with_overall_timeout, try_with_stalled_timeout, try_with_failure_authority, try_with_workflow_steps, try_with_owned_workflow_steps}`
     (returning `Result<TerminalPolicy, TerminalPolicyError>`).
2. **Encapsulated participant storage & volatile state:**
   - Removed `SagaParticipantSupport::store_mut()` (use read-only `store()` and scoped
     strict protocol helpers).
   - Removed public volatile-only `SagaStateExt` mutators; durable state is mutated only
     through validated protocol entrypoints.
3. **Required `ParticipantStore` methods:**
   - `append_batch_for_run_if_unchanged` and `is_processed_for_run` are now required
     trait methods (no default implementations) so custom stores cannot omit atomic
     compare-and-append or run-scoped dedupe checks.
4. **Fail-closed bus attachment & duplicate namespace lease:**
   - `SagaParticipantSupport::attach_bus` / `try_attach_bus` and
     `SagaParticipantSupportExt::attach_saga_bus` now return `Result<(), SagaBindError>`.
   - Attaching two live `SagaParticipantSupport` instances backed by the same durable
     `(env_id, namespace)` fails closed with
     `Err(SagaBindError::DuplicateParticipantNamespace { env_id, namespace })` instead
     of emitting the previous `duplicate_participant_store_namespace_attached` warning.
5. **Capability-checked tell ingress & RAII binding guards:**
   - `.tell(...)` bindings now pass `SagaTellEnvelope` (unforgeable in production
     builds; `SagaTellEnvelope::for_testing` is gated on `test-harness`). `SagaIngress`
     accepts `impl IntoSagaIngressEvent` (sealed to `SagaChoreographyEvent` and
     `SagaTellEnvelope`).
   - `SpawnBuilder::{bind_workflow, bind_participant, bind_participant_with_id}` now
     return `#[must_use] SagaBoundParticipant<H>`, whose `Drop` unsubscribes all owned
     subscriptions (call `.into_parts()` to detach ownership or `.unsubscribe()` to
     unsubscribe and retrieve `H`).
   - Channel bindings automatically detect `Closed` senders on supervised actor restarts
     and re-register once.
6. **Canonical reply/failure types & `#[non_exhaustive]` hardening:**
   - Canonicalized `SagaTerminalReply` (with `pub type SagaReplyTo = SagaTerminalReply;`
     and `pub type SagaReplyToResult = SagaTerminalReplyResult;` aliases).
   - Marked `StepOutput`, `CompensationOutput`, `AcceptedStepTimeoutOutcome`,
     `EffectDispatchOutcome`, `SagaTerminalOutcome`, and `SagaFailureDetails`
     `#[non_exhaustive]` (construct `SagaFailureDetails` via `SagaFailureDetails::new`).
7. **Typestate workflow setup, run-scoped queries & eviction:**
   - Added `bus.workflow::<C>()?` returning `WorkflowSetup<'_, C, WorkflowContractRegistered>`
     -> `.attach_durable_resolver("resolver", journal)?` / `.attach_in_memory_resolver(...)`
     -> `.spawn_sync` / `.spawn_async` / `.recover_and_publish_participant` -> `.activate()?`.
   - Added `bus.read_durable_run_events(&ctx) -> Result<Vec<TerminalResolverJournalEntry>, SagaBusQueryError>`
     (backed by `TerminalResolverJournal::read_run_for_type_bounded`),
     `bus.evict_reconciled_quarantine(&ctx) -> Result<bool, SagaBusSetupError>`, and
     `SagaParticipantSupport::{accepted_workflow_steps, accepted_workflow_compensations}`.
8. **`shared-lmdb` backend, dynamic map growth, typed config errors & BLAKE3 dedupe:**
   - Replaced direct `heed` dependency with `shared-lmdb` (`heed 0.22 WithoutTls` and
     `LmdbMultiDbStore` co-location; 4 internal reserved DBs, leaving 12 user DB slots
     within 16 total).
   - `LmdbOpenOptions::default()` enables dynamic `MDB_MAP_FULL` auto-growth from
     `1 GiB` up to `16 GiB` (override via `.with_max_map_size_bytes(...)`);
     `LmdbOpenOptions::new(cap)` pins a fixed map size unless
     `.with_max_map_size_bytes(...)` is called. Added `.with_durability(DurabilityMode)`.
   - `LmdbOpenOptions::from_env()` now returns `Result<Self, LmdbConfigError>` instead of
     silently falling back on invalid env vars.
   - Long dedupe markers (`run.len() + marker.len() * 2 > 511`, ~200B+ markers up to
     `MAX_DEDUPE_KEY_BYTES` = 4 KiB) now hash with `"h:"` + **BLAKE3** base64url instead
     of SHA-256 (superseding the SHA-256 note in the QA v2 section above).
   - Background LMDB maintenance performs a fast read-only idle probe before acquiring
     any `write_txn` (zero write transactions on idle ticks) and isolates corrupt
     `~detail:` index entries via `UnreadableRunTracker`. The skipped-run warning event is
     now `lmdb_background_maintenance_skipped_unreadable_run`; update any log filter that
     matches the previous event name.
9. **Consolidated 5-binary integration test architecture:**
   - Consolidated 39 integration test binaries into 5 domain suites:
     `tests/lifecycle_e2e.rs`, `tests/bus_resolver.rs`, `tests/durability_memory.rs`,
     `tests/durability_lmdb.rs`, and `tests/fault_regressions.rs`.

## Drain before upgrading from baseline

Baseline writers produced archives without run identity. Before replacing a baseline
binary: stop new starts, **explicitly drain every in-flight saga**, and verify each reached
ordinary completion or compensated failure in resolver/application records, with no
unresolved participant execution/undo history. Baseline participants may already have
pruned terminal detail, so an empty store alone is not proof of ordinary resolution.
Only then upgrade. Stores that already contain unidentified execution or unconfirmed
results remain blocked; keep them intact. Do not prune, invent identity or hand-edit them, and do not
expect a built-in safe-clear.

## Behavioral policies

- A declared effect without compensation is irreversible: later failure needs
  reconciliation/quarantine, not ordinary resolution.
- `FailStep` with `requires_compensation=false` is an explicit safe/no-undo remote
  contract, not physical cancellation; genuinely unknown work still quarantines.
- Success keeps its effects: late compensable/accepted evidence after `SagaCompleted`
  does not itself quarantine; after failure it does. A `SagaFailed` reply may be
  superseded by quarantine on later evidence.
- Managed attached-bus `StepStarted` is published strictly before business execution;
  hooks stay application-idempotent.
- ID-scoped compatibility waiters bind to the unique known active run after admission.
- Closed full-run history is classified before reconstruction. Compacted ordinary
  terminals cannot invent success/failure/undo/timeouts; even a later quarantine uses
  actual quarantine rows rather than gapped detail, preserving older-run successor fencing.
- Ephemeral resolvers refuse new admission at capacity; durable caches reclaim reloadable
  ordinary terminals/failed fingerprints while protecting the whole current ID. Temporary
  durable shortage recovers only after real room and a complete bounded history merge.
  Active/quarantined ownership, oversize IDs, ephemeral lifetime fences and
  unrepresented/unpersisted uncertainty still fail closed; permanent storage is not bounded.
- A resolver write failure latches live quarantine before loopback. Once writable,
  a known quarantine fence precedes retained new evidence. Unwritable storage cannot
  produce durable proof: application/external evidence and reconciliation remain necessary.

## Blocked legacy history and quarantine

There is **no built-in safe-clear, replacement-fence or legacy repair API**. Stop starts
for the affected identity. Retain/export its journal, dedupe, receipts and external state;
reconcile every possibly-run forward/undo operation and record an audited application
resolution. Keep unresolved quarantine intact. A deliberately new business operation
should use a **new saga ID**, with application-owned fencing against the old operation.
A later timestamp on the old ID does not clear quarantine.

If unidentified history blocks opening a store, preserve that store and resolve it out of
band. Do not prune, hand-edit rows or fabricate identity to make startup pass. Any
application migration/archival requires replacement replay protection and independent
operational validation; these notes are not an implementation of such tooling.

## Upgrade coordination

- Upgrade archive readers, export/audit tooling and SDK/API callers before new writers.
- Update exhaustive matches, effect hooks, quarantine handling and strict-publication
  error handling. Keep the original run context on redelivery.
- Follow attach -> restore/bind -> activate -> new starts; see [operations.md](operations.md).
- Treat callbacks as idempotent. Managed ingress fences stale/duplicate ordinary
  terminals, but is not a transaction with arbitrary application/external hooks.
- Alert on quarantine growth, storage errors, held recovery output and permanent-fence
  capacity. Accepted deadlines do not physically cancel remote work.

## Limits

No exactly-once guarantee, durable message transport, production-load certification,
current dependency-advisory certification or Linux/Windows runtime verification is
established by this change set. External handoff/local-confirmation crash windows and
operator reconciliation remain application-owned. Versioning and publication are separate
and are not covered by this change set.
