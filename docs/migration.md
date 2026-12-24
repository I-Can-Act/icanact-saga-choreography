# Migration: production saga safety remediation

Baseline: `583cd830fda8b4518a7aa7a6a6d7e8f654079a1f`. This change set is merged on
`main` as `394a5e2` (PR #54), with the actor-resource-lifecycle follow-up `5af675f`
(PR #55) covered in item 15 below. The crate version in `Cargo.toml` is now bumped to
`0.2.0` to reflect the remediated API and storage schema (see the 0.2.0 section below).
The repository contains no automated publication step; complete release validation
before publishing. Nothing in these notes authorizes publication or certifies production
operation.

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
   starts are journaled strictly. A refused start must not poison the existing owner.
   Prefer `register_terminal_reply_for_run`, `complete_terminal_reply_for_run`,
   `reject_terminal_reply_for_run`, `take_terminal_reply_for_run` and
   `take_terminal_outcome_for_run`. Preserve type/ID/start in the context. Saga-ID-only
   compatibility lookups follow the newest admitted run, not arbitrary old outcomes.
8. **Pruning is destructive.** Permanent fences and unresolved evidence are not routine
   cleanup targets. Resolver compaction preserves fences and all quarantined/unresolved
   history. `prune_saga_strict` and backend pruning remove replay protection.

9. **The shared LMDB schema is 3 and there is no automatic upgrade.** Participant and
   resolver stores share one environment. Opening a schema 1 or 2 store, an unversioned
   store, or the old split `journal`/`dedupe` layout fails without modifying it. Drain
   in-flight sagas and start with a new path; keep the old store for reconciliation.
10. **Admission lookups and capacity are explicit.** A custom
    `TerminalResolverJournal` must implement every method except `read_saga` and
    `compact_terminal_detail`, which have defaults. Append/read-only journals no longer
    compile; the lookup-capability flag and the journal error's `Unsupported` variant
    were removed. `read_saga_bounded` must return the complete history or an error,
    never a truncated one. `SAGA_ADMISSION_CAPACITY` bounds
    resident IDs **and runs**, including multiple runs reusing an ID; oversized
    unresolved recovery or a per-ID miss fails visibly rather than forgetting fences.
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
    - `complete_terminal_reply`, `reject_terminal_reply`, `take_terminal_reply`: use the
      `_for_run` versions.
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

## Drain before upgrading from baseline

Baseline writers produced archives without run identity. Before replacing a baseline
binary: stop new starts, **explicitly drain every in-flight saga**, and verify each reached
ordinary completion or compensated failure in resolver/application records, with no
unresolved participant execution/undo history. Baseline participants may already have
pruned terminal detail, so an empty store alone is not proof of ordinary resolution.
Only then upgrade. Stores that already contain unidentified execution or unconfirmed
results remain blocked; keep them intact. Do not prune, forge identity or hand-edit them, and do not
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
operator reconciliation remain application-owned. Versioning and publication are separate,
unauthorized work.
