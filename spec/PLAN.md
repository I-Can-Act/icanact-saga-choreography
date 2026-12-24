# Choreography-Based SAGA: Design Specification

This specification describes the `icanact-saga-choreography` crate as implemented on
`main`. It replaces the pre-implementation design draft previously held
in this file (preserved in git history); that draft's module layout, per-actor
`state_ext.rs` boilerplate, `RetryPolicy`, `handle_saga_event`, and Deribit example
structure do not exist in the crate and must not be used. Operational procedures live
in [`docs/operations.md`](../docs/operations.md), integration steps in
[`docs/integration_guide.md`](../docs/integration_guide.md), and breaking-change notes
in [`docs/migration.md`](../docs/migration.md). This file holds design only: no
execution status or verification claims.

## Purpose

Choreography-based saga coordination native to `icanact-core` actors: actors are the
service boundaries, and saga participation is actor behavior over a pub/sub event bus
rather than a central orchestrator process. A saga progresses by choreography events;
failure is handled by serialized reverse compensation, with quarantine whenever an
outcome is ambiguous. The crate fails closed on uncertain effects and never promises
exactly-once external execution.

## Module Map (as implemented)

```
src/
├── lib.rs                 # crate docs and public re-exports
├── context.rs             # SagaId, SagaContext (encapsulated), PeerId
├── events.rs              # SagaChoreographyEvent (#[non_exhaustive]), ParticipantEvent (archived)
├── errors.rs              # StepOutput, StepError, Compensation*, effect dispatch
├── state.rs               # typestate participant states and transitions
├── support.rs             # SagaParticipantSupport<S>, HasSagaParticipantSupport
├── state_ext.rs           # SagaStateExt blanket protocol (single-pass admission/replay)
├── traits.rs              # SagaParticipant, AsyncSagaParticipant,
│                          # SagaWorkflowParticipant, AsyncSagaWorkflowParticipant,
│                          # HasSagaWorkflowParticipants, HasAsyncSagaWorkflowParticipants,
│                          # DependencySpec
├── helpers.rs             # sync/async step execution & compensation protocol
├── durability/
│   ├── mod.rs             # durability re-exports and RecoveryCollectionError
│   ├── ingress.rs         # managed ingress (apply_*) and panic quarantine
│   ├── accepted.rs        # (saga_type, saga_id)-scoped accepted step/compensation helpers
│   └── recovery.rs        # atomic single-pass startup recovery & hydration
├── journal.rs             # ParticipantStore: InMemoryParticipantStore and
│                          # LmdbParticipantStore (feature `lmdb`, LmdbOpenOptions,
│                          # LmdbMaintenanceConfig)
├── lmdb_owner.rs          # path-keyed LMDB env ownership, shared schema 4,
│                          # page-size validation, clear_stale_readers, dedupe hashing
├── bus/
│   ├── mod.rs             # SagaChoreographyBus, SagaBusConfig, terminal replies,
│   │                      # release waiter
│   ├── admission.rs       # AdmissionIndex, ResolverGate, run-phase fencing
│   ├── ingress.rs         # ticketed per-run ingress ordering
│   └── resolver_actor.rs  # hosted resolver actor, activation, watchdog ticks
├── binding.rs             # ChannelMode, strict/checked bindings, spawn_and_bind_*
├── workflow_contract.rs   # SagaWorkflowContract, workflow_satisfiable,
│                          # define_saga_workflow_contract!
├── resolver/
│   └── mod.rs             # TerminalResolver state machine, O(active) polling,
│                          # irreversible declared-effect tracking, TerminalPolicy
├── resolver_journal.rs    # TerminalResolverJournal (in-memory and LMDB, "r:"/"rt:")
└── testkit.rs             # SagaTestWorld and deterministic helpers
                           # (feature `test-harness`, or crate tests)
```

## Core Model

- A **run** is identified by `(saga_type, saga_id, saga_started_at_millis)`. Redelivery
  keeps the original context; a later run reusing an ID needs a strictly later start
  and ordinary resolution of every previous identified run.
- Participants exchange `SagaChoreographyEvent` values on the bus topic named by
  `saga_type`: `SagaStarted`, `StepStarted`, `StepAccepted`, `StepCompleted`,
  `StepFailed`, `CompensationRequested`, `CompensationStarted`,
  `CompensationAccepted`, `CompensationCompleted`, `CompensationFailed`,
  `SagaCompleted`, `SagaFailed`, `SagaQuarantined`.
- Each participant actor embeds one `SagaParticipantSupport<S>` owning its volatile
  per-run state (keyed by `(saga_type, SagaId)` / `SagaScopeKey`), store `S`, accepted-step
  metadata, and an optional attached `SagaChoreographyBus`.
- Participant-local state uses the typestate machine in `state.rs`
  (`Idle → Triggered → Executing → Completed | Failed | Compensating | Quarantined`,
  `Completed → Compensating → Compensated | Failed | Quarantined`).

## Actor Integration Contract

For each saga participant the application provides:

1. A `saga: SagaParticipantSupport<S>` field on the actor.
2. `HasSagaParticipantSupport` exposing that field. `SagaStateExt` is then
   blanket-implemented; it is never implemented directly and there are no per-actor
   state/store fields to wire.
3. Business behavior via `SagaParticipant` (sync), `AsyncSagaParticipant` (async),
   `SagaWorkflowParticipant` (sync workflow) registered through
   `HasSagaWorkflowParticipants`, or `AsyncSagaWorkflowParticipant` (async workflow)
   registered through `HasAsyncSagaWorkflowParticipants` (one actor, several workflow
   contracts). Required
   surface: step name, saga types, `execute_step`, `compensate_step`; optional:
   `depends_on` (`DependencySpec`), terminal hooks, identity overrides, and
   `dispatch_effect` for `StepOutput::CompletedWithEffect`.
4. A saga-event route into the actor (a command/tell variant, or preferably a
   dedicated `SagaParticipantChannel`), forwarded to the managed ingress helpers
   `apply_sync_participant_saga_ingress`, `apply_async_participant_saga_ingress`, or
   the workflow variants. The `pub(crate)` `handle_*_saga_event_with_emit` functions
   are the internal protocol core beneath those helpers, not the runtime entry point.
5. Bus attachment (`SagaParticipantSupport::attach_bus`) before ingress, so the
   managed helpers can validate and republish emitted events. Subscription/binding
   helpers in `binding.rs` (`bind_*_strict` for workflow actors) subscribe the actor
   and register bound steps; they do not attach the bus.

The crate imposes no actor folder layout. Application code owns actor construction,
business state, and message enums.

## Workflow Contracts and the Startup Gate

Each saga type declares a `SagaWorkflowContract` (usually via
`define_saga_workflow_contract!`): `saga_type`, `first_step`, the step graph with
dependencies (`on_start`, `after`, `any_of`, `all_of`), failure authority, required
(terminal) steps, and overall/stalled timeouts. `validate_workflow_contract` rejects
invalid contracts at registration (duplicate steps, undeclared dependencies, cycles,
missing required terminal steps, invalid policy).

A `SagaStarted` is only fanned out when all of the following hold; admission
(durable run reservation) happens before contract diagnostics, and a refused start
never fabricates failure for an existing owner:

1. the run is admitted (durable starts are journaled and reserved before fanout);
2. a terminal policy/resolver is attached (`attach_terminal_resolver*`, durable in
   production);
3. a workflow contract is registered, the start step equals `first_step`, the bound
   steps satisfy `workflow_satisfiable` (every required path or satisfiable `AnyOf`/`Quorum`
   branch is bound and reachable from `on_start`), and every bound participant's
   `depends_on()` matches its contract step definition (in either registration order) —
   violations publish a diagnostic `SagaFailed` (for start-time failures) and make
   `publish_strict` return an admission error;
4. for durable resolvers, recovery has been activated
   (`activate_terminal_resolver_recovery_for_contract`). Non-durable attachment starts
   activated.

Live fanout that fails `workflow_satisfiable` (or overflows the delivery receipt)
quarantines the run, because an effect owner may already have received the event.

## Terminal Resolution

The `TerminalResolver` owns per-run completion: success criteria, failure authority,
`overall_timeout` (wall clock) and `stalled_timeout` (reset by progress), plus
per-step accepted deadlines (`AcceptedStepPolicy`: idle/hard timeouts and
`FailStep`/`QuarantineSaga` outcome). Invariants:

- Rollback is serialized: one compensation owner at a time, in reverse
  effect-completion order; accepted compensation must reach authoritative completion
  before the queue advances or terminal failure publishes.
- Forward timeout with known effects starts rollback (with renewed budgets); expiry
  or failure with unresolved rollback quarantines with evidence retained.
- Success and failure differ: late effects after `SagaCompleted` keep the successful
  effect, while after failure they escalate to quarantine, potentially superseding an
  already-returned `SagaFailed` or a successor run's ordinary outcome.
- Replay fences are durable: terminal and quarantine outcomes are journaled, and
  managed ingress rejects stale or replayed runs after restart; volatile caches are
  never authority.

## Execution Rules

- Managed ingress records durable intent before business execution and publishes
  `StepStarted` (attached bus) strictly before the step runs; a failed intent write
  prevents the effect, and a failed result write never publishes success.
- Plain `Completed` is committed by one strict journal proof append
  (`ParticipantForwardOutcomeRecorded`) before publication. Declared effects
  (`CompletedWithEffect`) persist result/compensation first, then call
  `dispatch_effect`, which fails closed (`Unsupported`) by default; only a returned
  `EffectDispatchOutcome::Durable { receipt }` allows success publication.
  `StepCompleted` carries `has_declared_effect: bool`; the resolver tracks irreversible
  declared effects (`has_declared_effect && !compensation_available`) directly, undoes
  compensable peers first on failure/rollback, and emits `SagaQuarantined` instead of
  `SagaFailed`.
- Accepted steps (`StepOutput::Accepted`) persist metadata, input, and compensation
  data before `StepAccepted` publishes; they resolve later through the accepted-step
  completion/failure/progress helpers, never hand-built lifecycle events.
  `FailStep(requires_compensation = false)` is an explicit safe/no-undo remote
  contract, not cancellation.
- AllOf dependency observations are journaled before they are marked seen, so a
  restart restores join progress for the exact run.

## Storage

- `ParticipantStore` holds both `ParticipantEvent` history and dedupe markers, so
  admission and its intent commit atomically. Built in: `InMemoryParticipantStore`
  and `LmdbParticipantStore` (feature `lmdb`). Applications may implement the trait
  for other durable stores.
- `ParticipantEvent` is an rkyv archive; variants are only appended, never
  renumbered (current appended range includes run identity, terminal tombstones,
  reconciliation evidence, forward-outcome proof, and dependency observations).
  Readers must be upgraded before writers emit newer records.
- Dedupe markers are plain logical keys (such as `"forward"` and panic-quarantine replay
  markers, up to `MAX_DEDUPE_KEY_BYTES` = 4 KiB) stored inside run-scoped
  `ParticipantStore` namespaces (`{namespace}{saga_id:020}:{hex(saga_type)}:{start:020}:`
  in LMDB v4, `(saga_id, saga_type, saga_started_at_millis)` in memory) and retained as
  replay fences. In LMDB v4, short markers stay hex-encoded within LMDB's 511-byte key
  limit, while longer markers use a disjoint `"h:"` + SHA-256 base64url suffix.
  `prune_saga_strict` is a destructive administrative primitive, never routine cleanup.
- The resolver journal (`TerminalResolverJournal`) retains saga-wide history;
  participant and resolver LMDB stores share schema 4 (with OS page-size map validation,
  `max_readers >= 8`, `clear_stale_readers()` on open, and `"r:"` vs `"rt:"` split-brain
  refusal). Older schemas are refused on open, and safe compaction
  (`compact_terminal_detail`) preserves unresolved runs and every fence.

## Failure Philosophy

Any uncertainty — failed durable write, dedupe outage, partial delivery, unconfirmed
result, ambiguous undo, lost acknowledgement without proof — quarantines with
evidence retained instead of reporting success or ordinary failure. There is no
repair or safe-clear API: blocked legacy history and quarantines are reconciled by
the application out of band, and a genuinely new business operation uses a new saga
ID. External effects and application hooks must be idempotent under stable
application-owned keys.

## Testing

`SagaTestWorld` (feature `test-harness`) runs real actors against a real
`SagaChoreographyBus` with transcript capture and terminal waits
(`DeterministicContextBuilder`, `spawn_*_participant`, accepted-step helpers).
Deterministic `drive_scenario`/`drive_workflow_scenario` helpers support narrower
unit tests. `tests/saga_testkit_smoke.rs` is the compiling reference for the testkit
surface.

## Non-Goals

- No exactly-once guarantee, durable message transport, or external-effect atomicity.
- No library-managed external outbox; declared-effect hooks are application handoffs.
- No administrative repair, safe-clear, or automatic quarantine pruning.
- No prescribed application module structure, serialization format for payloads, or
  deployment/load certification.
