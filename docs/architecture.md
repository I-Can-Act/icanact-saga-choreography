# icanact-saga-choreography Architecture

## What This Is

`icanact-saga-choreography` is a Rust crate for running choreography-based sagas inside `icanact-core` actors.

The key idea is simple: actors already represent service boundaries, so saga participation is implemented as actor behavior, not as a separate central orchestrator.

## Core Model

- Each saga participant is a normal actor that handles business messages plus saga events.
- Participants communicate through saga event bus events (`SagaChoreographyEvent`).
- Each participant should embed one `SagaParticipantSupport<S>` field that owns local choreography state keyed by `(saga_type, SagaId)` (`SagaScopeKey`).
- Each participant persists participant-local events to a journal and deduplicates incoming events.
- Failure handling is compensation-driven, with quarantine for ambiguous compensation outcomes.
- Startup is contract-gated: the bus requires workflow contract + terminal policy + bound participant steps before accepting `SagaStarted`.

## Startup Hardening Invariants

The bus checks ownership before delivering workflow events.

- Contract registration and resolver attachment must agree on the effective terminal policy. Each workflow step has one owner per topic. Observers never provide workflow coverage.
- The resolver gate reserves the start before fanout and opens the first ordered ingress ticket before allowing reentrant progress. Closed-run evidence goes to the resolver alone when it can affect reconciliation. The same admission index filters restored history so unresolved rows without a start cannot drive work.
- Forward execution is separate from delivery of evidence. A rollback or a quarantine awaiting ordered processing blocks new forward starts. The resolver still receives late outcomes and compensation acknowledgements. Active runs retain step claims across subscription changes and rebuild them from retained forward evidence. Managed ingress checks the claim before writing intent and again after start callbacks.
- The resolver checks completed paths for terminal success and dependent work. The bus keeps synchronous delivery for ready paths and orders triggers behind pending failures. The resolver holds one blocked payload per run and step, including across journal replay. It records owner receipts on release without journaling another completion.
- The resolver owns the rollback queue. It chooses dependents before prerequisites, then uses reverse completion order among eligible steps. The bus tracks the current request and whether the resolver released it. A managed participant checks the owner before and after recording intent.
- Recovery treats participant undo requests as evidence. After settlement and timeout evaluation, the rollback plan releases its current unstarted owner. A matching stored request is reused. Declared effects also require confirmation after preparation and before dispatch.
- A pending quarantine enters the shared ledger before subscriber callbacks. This closes later starts and claims for that ID. Only the exact durable resolver row suppresses managed quarantine replay after restart.
- A process-local claim protects each resolver journal instance or physical namespace from concurrent restoration through another bus. Applications coordinate writers across processes.

- Missing terminal policy, missing workflow contract, `SagaStarted.context.step_name` not matching contract `first_step`, or unsatisfiable workflow binding (`workflow_satisfiable` / `missing_steps=...`): pre-fanout startup wiring violations fail fast before fanout by rejecting any registered waiter with `Err(SagaReplyError::StartRejected)` and returning `Err(SagaBusPublishError::AdmissionRejected)` from `publish_strict`, **without** latching `BusState.terminals` or broadcasting a synthetic `SagaFailed` to half-wired participants (matching pre-activation, detached, and overload refusals so retries with the same `SagaContext` after wiring completes never split-brain).
- Binding must leave the workflow satisfiable (`workflow_satisfiable`: every required path or satisfiable `AnyOf`/`Quorum` branch is bound and reachable from `on_start`). Contract step-name and `depends_on()` verification runs in either registration order (contract-first or bind-first) on the paths that carry participant metadata:
  - `bus.spawn_sync(actor)...bind_workflow()` and `bus.spawn_sync(actor)...bind_participant()` (plus `spawn_async` equivalents)
  - `bus.bind_sync(&actor_ref)...bind_workflow()` / `.bind_participant(step_name, depends_on, saga_types)` / `.bind_participant_with_id(...)` (plus `bind_async` equivalents)
  - `bus.subscribe_workflow_step_with_contract_fn` whenever `depends_on` is `Some(...)`
  By contrast, `bus.bind_sync(&actor_ref)...bind_observer(saga_types)` / `bus.bind_async(&actor_ref)...bind_observer(saga_types)` subscribe topic-only observers without registering workflow step coverage; `bus.subscribe_workflow_step_fn` passes `depends_on: None`. Channel capacity `0` is rejected with `SagaBindError::InvalidChannelCapacity`.
- Live start-event fanout that fails `workflow_satisfiable` (or overflows the delivery receipt) quarantines the run with `SagaQuarantined`, because an effect owner may already have received the start. A pre-fanout ownership refusal does not fabricate a foreign failure/quarantine; `publish_strict` instead returns `Err(SagaBusPublishError::AdmissionRejected)` and `publish_best_effort` returns empty stats.
- Invalid workflow contracts are rejected at registration (duplicate steps, undeclared dependencies, empty dependency groups, cycles, required terminal steps missing, or undeclared `failure_authority` steps).
- Ordinary terminal events (`SagaCompleted`, `SagaFailed`) are identified by internal `PublishOrigin::Resolver`: public publish entrypoints always pass `PublishOrigin::External`, so external callers cannot use `TERMINAL_RESOLVER_STEP` to emit ordinary terminals or skip pre-activation (`activated`) and `known_run` quarantine checks. External `SagaQuarantined` for unknown or detached runs is also rejected with `Err(SagaBusPublishError::AdmissionRejected)` before fanout, resolver ingress, or durable journaling.

This prevents runtime “partial wiring” where a saga starts and then stalls waiting for steps that can never run.

## Architecture At A Glance

```mermaid
flowchart LR
    Initiator["Initiator Actor"] -->|"SagaStarted"| Topic[("EventBus Key: saga_type")]
    Topic --> P1["Participant A"]
    Topic --> P2["Participant B"]
    Topic --> P3["Participant C"]

    P1 -->|"StepCompleted / StepFailed"| Topic
    P2 -->|"StepCompleted / StepFailed"| Topic
    P3 -->|"StepCompleted / StepFailed"| Topic

    Topic -->|"CompensationRequested"| P1
    Topic -->|"CompensationRequested"| P2
    Topic -->|"CompensationRequested"| P3

    Topic -->|"SagaCompleted / SagaFailed"| P1
    Topic -->|"SagaCompleted / SagaFailed"| P2
    Topic -->|"SagaCompleted / SagaFailed"| P3
```

## Framework vs Actor Responsibilities

| Area | Framework (`icanact-saga-choreography`) | Actor Implementation |
|---|---|---|
| Identity and context | `SagaId`, `SagaContext` (`try_new_root`, `try_from_parts`, `try_next_run_start_millis`, `try_with_step_name`, `try_next_step`, `MAX_OBSERVABLE_RUN_START_MILLIS` ceiling, `SagaContextError`) | Populate validated context at saga start and across steps |
| State model | Typestate containers and transitions (`state` module: `Idle`, `Triggered`, `Executing`, `Completed`, etc.) plus `SagaParticipantSupport<S>` | Embed one `saga` field on the actor |
| Events | `SagaChoreographyEvent`, `ParticipantEvent`, `SagaTerminalReply` (`SagaReplyTo` alias), `SagaFailureDetails::new`, typed `SagaReplyError` (`SagaTerminalReplyResult` / `SagaReplyToResult = Result<SagaTerminalReply, SagaReplyError>`) | Publish/consume events for the saga type |
| Execution contract | `SagaParticipant`, `AsyncSagaParticipant`, `SagaWorkflowParticipant`, `AsyncSagaWorkflowParticipant`, `Has[Async]SagaWorkflowParticipants::checked_saga_types()` | Implement `execute_step`, `compensate_step`, and dependencies |
| Workflow contract | `contracts` module: `SagaWorkflowContract`, `validate_workflow_contract`, `define_saga_workflow_contract!` (`on_start`, `any`, `success_criteria`) | Declare stable saga graph (`first_step`, step dependencies, terminal criteria) |
| Start gating | Saga bus enforces registered contract + terminal policy + `workflow_satisfiable` bound steps + matching `depends_on()` (on metadata-bearing bind/spawn paths) before accepting `SagaStarted`; `attach_*_terminal_resolver*` returns `Result<(), SagaBusSetupError>` | Ensure startup registers all required contracts/bindings and activates recovery |
| State access contract | `HasSagaParticipantSupport` + blanket `SagaStateExt` (including scoped `accept_step`, `accepted_step`, `accepted_compensation`, `poll_accepted_*_timeouts`, `evict_reconciled_quarantine`; `AcceptedStepPolicy::try_new`; `AcceptedStepError::Durability` preserving `#[source] Option<JournalError>`; `SagaParticipantSupport::{accepted_workflow_steps, accepted_workflow_compensations}`) | Expose the embedded `saga` field |
| Persistence contract | `storage` module: scoped-only `ParticipantStore` (`append_for_run`, `append_batch_for_run`, `append_batch_for_run_if_unchanged`, `read_for_saga_type`, `prune_for_saga_type`, `check_and_mark_for_run`, `is_processed_for_run`, `compact_terminal_detail`, `prune_resolved_before`), `InMemoryParticipantStore`, `LmdbParticipantStore` (feature `lmdb`, `shared-lmdb` `LmdbOpenOptions`, `DurabilityMode`, `LmdbConfigError`, `LmdbMaintenanceConfig`) | Choose a provided backend or implement the trait for a custom store |
| Runtime helpers | `durability::SagaIngress` (`sync_participant`, `sync_workflow`, `async_participant`, `async_workflow`, accepting `impl IntoSagaIngressEvent`, `.detached()`, `.on_terminal`, `.on_emitted`, `.on_invalid`, `.apply()`), unified panic quarantine (`durability::run_phase_quarantined` / `run_async_phase_quarantined`), typestate `bus.workflow::<C>()?` (`WorkflowSetup`), fluent `bus.spawn_sync` / `bus.spawn_async` (returning `#[must_use] SagaBoundParticipant`) / `bus.bind_sync` / `bus.bind_async` builders with `SagaTellEnvelope` tell ingress and supervised channel auto-reconnect, `prelude` bundle | Wire `SagaIngress` into actor message handling and spawn/bind participants via fluent builders |
| Terminal resolution | `resolver` module: `TerminalResolver` (including standalone volatile `evict_reconciled_quarantine`), `TerminalPolicy::try_new` / `try_with_*`, `TerminalResolverJournal` (`append_batch`, `read_saga_for_type_bounded`, `read_run_for_type_bounded`, `visit_unresolved_runs_for_saga_type`, `compact_terminal_detail(batch_limit)`, `prune_resolved_before`), `LmdbTerminalResolverJournal::open(path, saga_type)`; `bus.read_durable_run_events(&ctx)` (`SagaBusQueryError`) and `bus.evict_reconciled_quarantine(&ctx)` | Attach one journal per saga type; reconcile quarantines explicitly |
| Observability | `tracing` events, participant/terminal hooks | Collect traces and export metrics from the hooks |
| E2E test harness | `testkit` module (feature `test-harness`): `SagaTestWorld`, transcript capture, terminal waits | Spawn real actors and assert through actor refs, transcript, and shared stores |

## Participant State Machine

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> Triggered: dependency satisfied
    Triggered --> Executing: execute step
    Executing --> Completed: step success
    Executing --> Failed: step failure
    Executing --> Compensating: compensation requested
    Executing --> Quarantined: ambiguous outcome
    Completed --> Compensating: compensation requested
    Compensating --> Compensated: compensation success
    Compensating --> Failed: compensation failure
    Compensating --> Quarantined: ambiguous/terminal compensation failure
    Failed --> [*]
    Compensated --> [*]
    Quarantined --> [*]
```

## Event Lifecycle

```mermaid
sequenceDiagram
    participant I as Initiator
    participant T as EventBus Key
    participant A as Upstream Step
    participant B as Dependent Step

    I->>T: SagaStarted
    T->>A: SagaStarted
    A->>T: StepCompleted
    T->>B: StepCompleted (dependency satisfied)
    B->>T: StepCompleted or StepFailed

    alt Success
        T->>I: SagaCompleted
        T->>A: SagaCompleted
        T->>B: SagaCompleted
    else Failure requiring compensation
        T->>A: CompensationRequested
        A->>T: CompensationCompleted or CompensationFailed
        T->>I: SagaFailed or SagaQuarantined
    end
```

## How We Use It

1. Define a `SagaWorkflowContract` for the workflow (`saga_type`, `first_step`, step graph, terminal policy).
2. Add `saga: SagaParticipantSupport<Store>` to each participant actor.
3. Implement `HasSagaParticipantSupport` for the actor. `SagaStateExt` is then derived automatically.
4. Implement `SagaParticipant` for business behavior:
   step identity, forward execution, compensation, and dependencies.
5. Add a saga event channel (or command variant) and route it through `SagaIngress::sync_participant(self, event).apply()` / `SagaIngress::async_participant(self, event).apply()` (or `sync_workflow` / `async_workflow`).
6. On startup, use the typestate coordinator `let setup = bus.workflow::<Contract>()?.attach_durable_resolver("resolver", journal)?;` (or the low-level `register_workflow_contract_provider` + `attach_durable_terminal_resolver_for_contract`, returning `Result<_, SagaBusSetupError>`).
7. Spawn or bind participants so the workflow is satisfiable (`workflow_satisfiable`):
   use `setup.spawn_sync(actor)` / `setup.spawn_async(actor)` (which attach the bus automatically, return `#[must_use] SagaBoundParticipant`, and enforce contract step/`depends_on()` checks for both `.bind_workflow()` and `.bind_participant()`), or `bus.bind_sync(&actor_ref)` / `bus.bind_async(&actor_ref)` for pre-spawned actors that already called `actor.attach_saga_bus(bus.clone())?` (`.bind_workflow()`, `.bind_participant(step_name, depends_on, saga_types)`, and `.bind_participant_with_id(...)` validate against the contract and register live step coverage; `.bind_observer(saga_types)` subscribes topic-only observers; `.tell(...)` delivers capability-checked `SagaTellEnvelope` values accepted by `SagaIngress` via `IntoSagaIngressEvent`; channel forwarders automatically detect `Closed` senders and re-register once across supervised actor restarts; channel capacity `0` returns `Err(SagaBindError::InvalidChannelCapacity)`), or `subscribe_workflow_step_fn` / `subscribe_workflow_step_with_contract_fn`.
8. Recover and publish via `setup.recover_and_publish_step(&mut support, step_name)` or `durability::recover_and_publish_participant_startup(&mut support, registrations)` with `(step_name, saga_type)` registrations. To separate collection and publication, call `durability::recover_participant_startup_for_saga_type(&mut support, step_name, saga_type)` or `durability::recover_participants_startup(&mut support, registrations)` followed by `durability::publish_recovered_participant_events(&mut support, &bus, events)`. Check the result before activating.
9. Call `setup.activate()?` (low-level `activate_terminal_resolver_recovery_for_contract`) after all participant bindings are live (the unactivated resolver holds derived outputs and known-run quarantine waiter replies until activation).
10. Start sagas by publishing `SagaStarted` with context step name exactly equal to contract `first_step`, and expose stats/admin commands.

## Testing Model

- The deterministic replay helpers remain useful for narrow unit tests.
- The intended end-to-end path is `SagaTestWorld` with real actor refs and a real `SagaChoreographyBus`.
- `SagaTestWorld` owns the bus wiring, transcript capture, and terminal waiting so tests can execute the same workflow code production actors use.
- Assertions should prefer:
  terminal outcomes, transcript inspection, actor `ask` snapshots, and shared journal/dedupe stores when the test supplies them.
- The harness should not require a test-only alternate workflow implementation.

## Storage and Idempotency

- Journal records participant-local events in append order (`ParticipantEvent`).
- Dedupe store prevents duplicate processing for the same saga event.
- Dedupe markers are plain logical keys (such as `"forward"` and panic-quarantine replay
  markers, up to `MAX_DEDUPE_KEY_BYTES` = 4 KiB) stored inside run-scoped
  `ParticipantStore` namespaces (`{namespace}{saga_id:020}:{hex(saga_type)}:{start:020}:`
  in LMDB v4, `(saga_id, saga_type, saga_started_at_millis)` in memory), so a later run of
  the same saga ID never collides with an earlier run's markers. In LMDB v4, short markers
  are stored hex-encoded within LMDB's 511-byte key limit, while longer markers use a
  disjoint `"h:"` + BLAKE3 base64url suffix.
- Shared LMDB schema **4** (backed by `shared-lmdb` / `heed 0.22 WithoutTls` and `LmdbMultiDbStore`
  co-location, with 4 reserved internal DBs leaving `12` user DB slots within `16` total) uses
  `{hex(participant_key)}:{saga_id:020}:{hex(saga_type)}:{start:020}:` participant keys — every
  distinct participant actor sharing an LMDB directory **must** pass its own unique
  `participant_key` to `LmdbParticipantStore::open(path, participant_key)` (or `open_with_options`);
  attaching two live `SagaParticipantSupport` instances with the same durable namespace fails
  closed with `Err(SagaBindError::DuplicateParticipantNamespace { .. })`.
  It also supports multiple per-workflow `LmdbTerminalResolverJournal::open(path, saga_type)`
  (and `open_with_options(path, saga_type, options)`) handles (`rt:{hex(saga_type)}:`
  exclusively) in one LMDB directory; older schemas and legacy unscoped `"r:"` resolver
  history are refused fail-closed on open to prevent split-brain. By default,
  `LmdbOpenOptions::default()` enables dynamic `MDB_MAP_FULL` auto-growth from `1 GiB` up to
  `16 GiB`, while `LmdbOpenOptions::new(cap)` pins a fixed map size unless
  `.with_max_map_size_bytes(...)` is set; `.with_durability(DurabilityMode)` selects commit
  durability, and `LmdbOpenOptions::from_env()` returns `Result<Self, LmdbConfigError>`. Map
  sizes are validated against OS page size (`>= max(8192, page_size)` and a multiple of page
  size), and `env.clear_stale_readers()` runs on environment open. `LmdbMaintenanceConfig`
  background maintenance uses per-job `next_due` scheduling, a zero-write-txn idle maintenance
  probe (`read_txn` before acquiring `write_txn`), cursor-based `UnreadableRunTracker` index
  isolation, and terminal fence `bytecheck` validation.
- In this repository, in-memory implementations are available for tests/examples.
- For production, use the provided `shared-lmdb` backend (`LmdbParticipantStore`, feature
  `lmdb`) or implement `ParticipantStore` for another durable store.
- Accepted-step metadata, original saga input, and compensation data are journaled before `StepAccepted` is published so restart recovery can rehydrate pending external executions.
- The durable terminal resolver journals saga-wide history and classifies final full-run phases before replay. It rebuilds open compensation ownership, not fresh outputs from gapped closed detail; actual quarantine rows retain fencing and propagation to admitted successors, including ordinary closed successors after resolver cache/detail loss. Admission still uses full retained history. Participant-local journals cannot infer effects owned by other actors.
- An accepted step with potential compensation data contributes an obligation until authoritative disposition. Definitive no-effect rejection can remove only an unrequested queue entry. An owned request instead needs strict exact-run completion proof without physical undo; stale accepted/local caches cannot override durable rejection, and evidence-read errors quarantine before cache-based undo. Actual effects/open undo/reconciliation must not be guessed safe.
- Accepted compensation is journaled independently and must reach authoritative completion before terminal failure. Its timeout quarantines the saga.

## Recovery, Cleanup, and Operations

- Recovery enumerates known saga IDs from the journal and rebuilds coarse state from event history.
- Non-terminal sagas are returned for resume/reconciliation.
- Ordinary terminal events clear only volatile run tracking; durable terminal tombstones, journal history and dedupe markers remain. Quarantine also retains in-memory state and accepted metadata.
- Quarantined sagas are intentionally preserved for manual investigation and are never pruned automatically; operators resolve them administratively.
- Terminal and quarantine outcomes are durably fenced and rehydrated at startup so replayed events are rejected at managed ingress and stale or replayed terminal side-effect hooks are fenced; arbitrary application hooks must still be idempotent. Startup order: attach -> bind/hydrate -> activate -> new starts.
- Success and failure are distinct phases: late compensable evidence after `SagaCompleted` keeps the successful effect; after failure it quarantines. A `SagaFailed` reply can be superseded by `SagaQuarantined` on genuinely later evidence. `StepCompleted` carries `has_declared_effect: bool` so the resolver directly tracks irreversible declared effects (those with `compensation_available == false`); on failure or rollback, compensable peers are undone first and the resolver emits `SagaQuarantined` instead of `SagaFailed`. `FailStep(requires_compensation=false)` is an explicit safe/no-undo remote contract, not cancellation.
- Managed attached-bus ingress publishes `StepStarted` strictly after durable intent and before business execution. AllOf dependency completions are journaled (tag 16) before being marked seen, so restart restores them.
- Reverse compensation is serialized with a single owner; terminal failure is published only after all owed compensation completes, otherwise the saga is quarantined.
- Effect dispatch is explicit and fails closed by default. Retained terminal records need capacity/compaction maintenance. Durable cache reclamation can release reloadable failed fingerprints without forgetting full-run authority; complete per-ID reloads preserve protected history. Active/quarantined and ephemeral ownership remain irreducible costs.
- Last-public-bus drop moves lifecycle shutdown onto a dedicated cleanup thread (falling back to inline cleanup if the thread cannot be spawned), which unsubscribes resolver subscriptions, shuts down resolver/state actors and answers pending terminal waiters with an error. `release_waiter().wait_timeout(Duration)` observes actual bus-owned resource destruction; wait only off-actor/off-callback. It holds no journal/lifecycle ownership and does not resolve sagas, cancel external work or close application-owned journal clones.
- `detach_terminal_resolver(saga_type)` is the supported resolver removal path: it unsubscribes the resolver and stops its actor and watchdog (returning `false` if none was attached), holds a detach guard refusing concurrent reattachment for the same `saga_type` or journal/namespace until teardown finishes, does not resolve in-flight waiters, and new starts for the type fail closed until a replacement resolver is attached and, for durable resolvers, recovery is activated.
- `SagaBusConfig` keeps its fields private and exposes getters/`with_*` builders including `resolver_mailbox_capacity` (`SAGA_RESOLVER_MAILBOX_CAPACITY`) and `waiter_capacity` (`SAGA_WAITER_CAPACITY`). Waiters receive typed `SagaTerminalReplyResult` (`SagaReplyToResult` alias) = `Result<SagaTerminalReply, SagaReplyError>` outcomes.
- Run-scoped durable inspection uses `bus.read_durable_run_events(&ctx)` (`Result<Vec<TerminalResolverJournalEntry>, SagaBusQueryError>`), backed by `TerminalResolverJournal::read_run_for_type_bounded`.
- After out-of-band operator reconciliation, `bus.evict_reconciled_quarantine(&ctx)` evicts a reconciled quarantine from the attached `TerminalResolver`, `AdmissionIndex`, `QuarantineLedger`, and `BusState.terminals`; on a **standalone** `TerminalResolver`, `TerminalResolver::evict_reconciled_quarantine(saga_id)` removes only the volatile quarantined entry while leaving active and ordinary-terminal runs untouched. On participants, `SagaParticipantSupport::evict_reconciled_quarantine(saga_type, saga_id)` / `SagaStateExt::evict_reconciled_quarantine` evict reconciled volatile quarantine entries while keeping durable replay fences intact.
- Resolver write failure fences live resolver/admission state before quarantine loopback. After activation, the exact-run `QuarantineLedger` (every resident unproven fence, plus non-resident ones up to `max_ids`) retries at most eight pending fences per watchdog tick, without further evidence or deadline expiry. A pending fence precedes later retained evidence; successfully appended/validated restored fences need no redundant synthetic row. Until append succeeds, retry is not crash durability or a shutdown flush; failed/unrepresented storage still requires application-owned evidence/reconciliation.
- Known-run participant/delivery quarantine resolves full-run and correctly bound legacy waiters. Pre-activation replies are held then resolved without replaying ingress; ordinary terminal replies still require resolver authority.
- Bus delivery may be lost or duplicated; handle strict publication errors. There is no exactly-once external-effect guarantee. Use stable idempotency keys and reconciliation; see [operations.md](operations.md).
- Terminal policies support two timeout dimensions:
  - `overall_timeout` (overall wall clock)
  - `stalled_timeout` (watchdog reset by each progress event)
- Accepted steps add participant-declared `idle_timeout`, `hard_timeout`, and `timeout_outcome`; the terminal resolver watchdog enforces these from `StepAccepted`, and startup recovery emits expired accepted-step outcomes from journaled metadata. Accepted compensation uses its own per-execution deadlines and fails closed to quarantine.

## Observability

- Lifecycle telemetry is emitted through `tracing` events from the bus, helpers and
  durability layers, and through the participant/terminal hooks on the participant
  traits (`on_saga_completed`, `on_quarantined`, emitted-transition hooks).
