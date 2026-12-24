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
├── lib.rs                 # crate docs, public submodules (binding, contracts, durability,
│                          # resolver, storage, state, testkit, prelude), curated re-exports
├── context.rs             # SagaId, SagaContext (try_new_root, try_from_parts,
│                          # try_next_run_start_millis, try_with_step_name, try_next_step,
│                          # MAX_OBSERVABLE_RUN_START_MILLIS ceiling), SagaContextError, PeerId
├── events.rs              # SagaChoreographyEvent (#[non_exhaustive]), SagaReplyError,
│                          # SagaReplyToResult, EventRunScope, ParticipantEvent (archived)
├── errors.rs              # StepOutput, StepError, AcceptedStepPolicy::try_new,
│                          # AcceptedStepPolicyError, AcceptedStepError::{Durability, PublishFailed},
│                          # Compensation*, effect dispatch
├── state.rs               # typestate participant states and transitions
├── support.rs             # SagaParticipantSupport<S>, HasSagaParticipantSupport
├── state_ext.rs           # SagaStateExt blanket protocol (single-pass analyzer,
│                          # scoped accept_step/accepted_step/accepted_compensation handles,
│                          # poll_accepted_*_timeouts, prune_saga_for_type_strict)
├── traits.rs              # SagaParticipant, AsyncSagaParticipant,
│                          # SagaWorkflowParticipant, AsyncSagaWorkflowParticipant,
│                          # HasSagaWorkflowParticipants::checked_saga_types,
│                          # HasAsyncSagaWorkflowParticipants::checked_saga_types,
│                          # DependencySpec
├── helpers.rs             # sync/async step execution & compensation protocol
├── durability/
│   ├── mod.rs             # durability re-exports and RecoveryCollectionError
│   ├── ingress.rs         # fluent SagaIngress builder and unified run_phase_quarantined /
│   │                      # run_async_phase_quarantined panic quarantine
│   ├── accepted.rs        # AcceptedStepHandle / AcceptedCompensationHandle lifecycle
│   └── recovery.rs        # atomic single-pass startup recovery & hydration
├── journal.rs             # scoped-only ParticipantStore: InMemoryParticipantStore and
│                          # LmdbParticipantStore (feature `lmdb`, LmdbOpenOptions,
│                          # LmdbMaintenanceConfig)
├── lmdb_owner.rs          # path-keyed LMDB env ownership, shared schema 4, page-size
│                          # validation, clear_stale_readers, dedupe hashing,
│                          # PoisonRunTracker background maintenance coordinator
├── bus/
│   ├── mod.rs             # SagaChoreographyBus, SagaBusConfig (private fields,
│   │                      # resolver_mailbox_capacity, waiter_capacity),
│   │                      # PublishOrigin::Resolver auth, DetachGuard, terminal replies,
│   │                      # release waiter
│   ├── admission.rs       # AdmissionIndex, ResolverGate, lock-free quarantine mirror
│   ├── ingress.rs         # ticketed per-run ingress ordering
│   └── resolver_actor.rs  # hosted resolver actor, activation, watchdog ticks
├── binding.rs             # ChannelMode, fluent Sync/Async Spawn & Bind builders
├── workflow_contract.rs   # SagaWorkflowContract, workflow_satisfiable,
│                          # define_saga_workflow_contract! (on_start, any, success_criteria)
├── resolver/
│   └── mod.rs             # TerminalResolver state machine, BTreeSet deadline index,
│                          # evict_reconciled_quarantine, TerminalPolicy::try_new
├── resolver_journal.rs    # TerminalResolverJournal (append_batch,
│                          # read_saga_for_type_bounded, compact_terminal_detail(batch_limit));
│                          # in-memory and LMDB ("rt:{hex(saga_type)}:" exclusively)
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
4. A saga-event route into the actor (preferably a dedicated `SagaParticipantChannel`,
   or a command/tell variant with `impl AllowsSagaTellIngress`), forwarded to the fluent
   `SagaIngress::{sync_participant, sync_workflow, async_participant, async_workflow}(self, event)`
   builder (`.detached()`, `.on_terminal`, `.on_emitted`, `.on_invalid`, `.apply()`).
   Custom phases outside `SagaIngress` use `durability::run_phase_quarantined` /
   `durability::run_async_phase_quarantined`.
5. Bus attachment (`SagaParticipantSupport::attach_bus`) before ingress, so
   `SagaIngress` can validate and republish emitted events. `bus.spawn_sync` /
   `bus.spawn_async` attach the bus automatically and pre-validate contract
   steps/`depends_on()` before `on_start`; `bus.bind_sync` / `bus.bind_async` bind
   pre-spawned actors that must already have attached the bus (`.bind_workflow()`,
   `.bind_participant(step_name, depends_on, saga_types)`, and
   `.bind_participant_with_id(...)` validate against the contract and register live step
   coverage; `.bind_observer(saga_types)` subscribes topic-only observers; channel capacity
   `0` is rejected with `SagaBindError::InvalidChannelCapacity`).

The crate imposes no actor folder layout. Application code owns actor construction,
business state, and message enums.

## Workflow Contracts and the Startup Gate

Each saga type declares a `SagaWorkflowContract` (usually via
`define_saga_workflow_contract!`): `saga_type`, `first_step`, the step graph with
dependencies (`on_start`, `after [...]`, `any_of [...]`, `all_of [...]`),
`failure_authority` (`any`, `only_steps [...]`, `deny_steps [...]`),
`success_criteria` (`all_of [...]`, `any_of [...]`, `quorum (n, [...])`), and
overall/stalled timeouts. `validate_workflow_contract` rejects
invalid contracts at registration (duplicate steps, undeclared dependencies, empty
dependency groups, cycles, missing required terminal steps, invalid policy).

A `SagaStarted` is only fanned out when all of the following hold; admission
(durable run reservation) happens before contract diagnostics, and a refused start
never fabricates failure for an existing owner:

1. the run is admitted (durable starts are journaled and reserved before fanout);
2. a terminal policy/resolver is attached (`attach_terminal_resolver*`, returning
   `Result<(), SagaBusSetupError>`; durable in production);
3. a workflow contract is registered, the start step equals `first_step`, the bound
   steps satisfy `workflow_satisfiable` (every required path or satisfiable `AnyOf`/`Quorum`
   branch is bound and reachable from `on_start`), and every metadata-bearing binding
   (`bus.spawn_*`, `bus.bind_*().bind_workflow()`, `bus.bind_*().bind_participant(...)`,
   `bus.bind_*().bind_participant_with_id(...)`, or
   `subscribe_workflow_step_with_contract_fn` with `Some(depends_on)`) matches its contract
   step definition (in either registration order) — pre-fanout startup wiring violations
   reject any registered waiter with `Err(SagaReplyError::StartRejected)` and make
   `publish_strict` return `Err(SagaBusPublishError::AdmissionRejected)` **without**
   latching `BusState.terminals` or broadcasting a synthetic `SagaFailed` to half-wired
   participants (so retries with the same `SagaContext` after wiring completes never
   split-brain);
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
  data before `StepAccepted` publishes; they resolve later through the scoped
  `SagaStateExt` handles (`actor.accept_step(...)`,
  `actor.accepted_step(saga_type, saga_id, exec_id).{complete, fail, progress}[_and_publish]`,
  `actor.accepted_compensation(saga_type, saga_id, exec_id).{complete_*, fail, progress}[_and_publish]`,
  `actor.poll_accepted_step_timeouts(now)`, `actor.poll_accepted_compensation_timeouts(now)`),
  never hand-built lifecycle events. Publish failures after durable commit return
  `AcceptedStepError::PublishFailed { saga_id, execution_id, event, source }`.
  `FailStep(requires_compensation = false)` is an explicit safe/no-undo remote
  contract, not cancellation.
- AllOf dependency observations are journaled before they are marked seen, so a
  restart restores join progress for the exact run.

## Storage

- `ParticipantStore` is scoped-only (`append_for_run`, `append_batch_for_run`,
  `append_batch_for_run_if_unchanged`, `read_for_saga_type`, `prune_for_saga_type`,
  `check_and_mark_for_run`, `is_processed_for_run`, `mark_processed_for_run`,
  `remove_processed_for_run`, `compact_terminal_detail(batch_limit)`,
  `prune_resolved_before`) and holds both `ParticipantEvent` history and dedupe markers,
  so admission and its intent commit atomically. In LMDB schema 4, every distinct
  participant actor sharing an LMDB directory **must** pass its own unique
  `participant_key` to `LmdbParticipantStore::open(path, participant_key)` (or
  `open_with_options`), namespaced by `"{hex(participant_key)}:{saga_id:020}:{hex(saga_type)}:{start:020}:"`
  (attaching two live `SagaParticipantSupport` instances with the same durable namespace
  emits a `duplicate_participant_store_namespace_attached` warning).
  Built in: `InMemoryParticipantStore` and `LmdbParticipantStore` (feature `lmdb`,
  supporting background compaction via `LmdbMaintenanceConfig` with per-job `next_due`
  scheduling, cursor-based `PoisonRunTracker` isolation, and terminal fence `bytecheck`
  validation). Applications may implement the trait for other durable stores.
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
  `prune_saga_for_type_strict` is a destructive administrative primitive, never routine cleanup.
- The resolver journal (`TerminalResolverJournal`: `append_batch`,
  `read_saga_for_type_bounded`, `compact_terminal_detail(batch_limit)`) retains
  saga-wide history; participant and resolver LMDB stores share schema 4 (with OS
  page-size map validation, `max_readers >= 8`, `clear_stale_readers()` on open, and
  scoped-only `LmdbTerminalResolverJournal::open(path, saga_type)` under
  `"rt:{hex(saga_type)}:"`, refusing legacy unscoped `"r:"` history). Older schemas are
  refused on open, and safe compaction (`compact_terminal_detail(batch_limit)`) preserves
  unresolved runs and every fence. Ordinary terminals are authenticated by internal
  `PublishOrigin::Resolver`; external `SagaQuarantined` for unknown or detached runs is
  rejected with `Err(SagaBusPublishError::AdmissionRejected)` before fanout, resolver
  ingress, or durable journaling.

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
