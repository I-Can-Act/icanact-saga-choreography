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

At saga start, framework enforcement is fail-fast:

- Missing terminal policy for the saga type: immediate `SagaFailed`.
- Missing workflow contract for the saga type: immediate `SagaFailed`.
- `SagaStarted.context.step_name` does not match contract `first_step`: immediate `SagaFailed`.
- Binding must leave the workflow satisfiable (`workflow_satisfiable`: every required path or satisfiable `AnyOf`/`Quorum` branch is bound and reachable from `on_start`), and each participant's declared `depends_on()` must match its `SagaWorkflowContract` step definition in either registration order (contract-first or bind-first). Unsatisfiable starts fail with `missing_steps=...`.
- Live start-event fanout that fails `workflow_satisfiable` (or overflows the delivery receipt) quarantines the run with `SagaQuarantined`, because an effect owner may already have received the start. A pre-fanout ownership refusal does not fabricate a foreign failure/quarantine; `publish_strict` instead returns `Err(SagaBusPublishError::AdmissionRejected)` and `publish_best_effort` returns empty stats.
- Invalid workflow contracts are rejected at registration (duplicate steps, undeclared dependencies, cycles, required terminal steps missing, or undeclared `failure_authority` steps).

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
| Identity and context | `SagaId`, `SagaContext` | Populate context at saga start and across steps |
| State model | Typestate containers and transitions (`Idle`, `Executing`, `Completed`, etc.) plus `SagaParticipantSupport<S>` | Embed one `saga` field on the actor |
| Events | `SagaChoreographyEvent`, `ParticipantEvent` | Publish/consume events for the saga type |
| Execution contract | `SagaParticipant`, `AsyncSagaParticipant`, `SagaWorkflowParticipant`, `AsyncSagaWorkflowParticipant` traits | Implement `execute_step`, `compensate_step`, and dependencies |
| Workflow contract | `SagaWorkflowContract`, `validate_workflow_contract`, `define_saga_workflow_contract!` | Declare stable saga graph (`first_step`, step dependencies, terminal criteria) |
| Start gating | Saga bus enforces registered contract + terminal policy + `workflow_satisfiable` bound steps + matching `depends_on()` before accepting `SagaStarted` | Ensure startup registers all required contracts/bindings |
| State access contract | `HasSagaParticipantSupport` + blanket `SagaStateExt` | Expose the embedded `saga` field |
| Persistence contract | `ParticipantStore` trait (events and dedupe markers), plus provided `InMemoryParticipantStore` and `LmdbParticipantStore` (feature `lmdb`) | Choose a provided backend or implement the trait for a custom store |
| Runtime helpers | `apply_sync_participant_saga_ingress`, `apply_async_participant_saga_ingress`, `apply_sync_workflow_participant_saga_ingress`, `apply_async_workflow_participant_saga_ingress` (and `*_with_hooks`), strict workflow binding helpers (`bind_*_workflow_participant_*_strict`), `spawn_and_bind_*` (`handle_*_saga_event_with_emit` are `pub(crate)` internal protocol core) | Wire ingress helpers into actor message handling and bind workflow participants strictly |
| Observability | `tracing` events, participant/terminal hooks | Collect traces and export metrics from the hooks |
| E2E test harness | `SagaTestWorld`, transcript capture, terminal waits | Spawn real actors and assert through actor refs, transcript, and shared stores |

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
5. Add a saga event variant to the actor command enum and route it through `apply_sync_participant_saga_ingress(...)` or `apply_async_participant_saga_ingress(...)`.
6. On startup, register the workflow contract and attach one durable terminal resolver journal per saga type.
7. Bind participants so the workflow is satisfiable (`workflow_satisfiable`):
   use strict workflow bind helpers for `HasSagaWorkflowParticipants` / `HasAsyncSagaWorkflowParticipants` (which also verify `depends_on()` against the contract), otherwise `subscribe_workflow_step_fn` / `subscribe_workflow_step_with_contract_fn`.
8. Activate terminal-resolver recovery for each contract after all participant bindings are live.
9. Start sagas by publishing `SagaStarted` with context step name exactly equal to contract `first_step`.
10. Run atomic startup recovery/hydration via `durability::recover_participant_startup_for_saga_type`, `durability::recover_participants_startup`, or `durability::recover_and_publish_participant_startup`, and expose stats/admin commands.

## Testing Model

- The deterministic replay helpers remain useful for narrow unit tests.
- The intended end-to-end path is `SagaTestWorld` with real actor refs and a real `SagaChoreographyBus`.
- `SagaTestWorld` owns the bus wiring, transcript capture, and terminal waiting so tests can execute the same workflow code production actors use.
- Assertions should prefer:
  terminal outcomes, transcript inspection, actor `ask` snapshots, and shared journal/dedupe stores when the test injects them.
- The harness should not require a test-only alternate workflow implementation.

## Storage and Idempotency

- Journal records participant-local events in append order (`ParticipantEvent`).
- Dedupe store prevents duplicate processing for the same saga event.
- For incoming events the framework builds an event key of
  `trace_id:saga_started_at_millis:event_type:step_name`, with `failed_step` appended
  for compensation requests, and stores it in run-scoped `ParticipantStore` dedupe keys
  (`run\u{1f}<saga_started_at_millis>\u{1f}<saga_type>\u{1f}<event key>`), so a later run
  of the same saga ID never collides with an earlier run's markers. In LMDB v4, short
  markers are stored hex-encoded within LMDB's 511-byte key limit, while longer markers
  (up to `MAX_DEDUPE_KEY_BYTES` = 4 KiB) use a disjoint `"h:"` + SHA-256 base64url suffix.
- Shared LMDB schema **4** uses `{namespace}{saga_id:020}:{hex(saga_type)}:{start:020}:`
  participant keys and supports multiple per-workflow
  `LmdbTerminalResolverJournal::open_for_saga_type` handles (`rt:{hex(saga_type)}:`) in
  one LMDB directory; older schemas are refused fail-closed on open. Opening an unscoped
  `"r:"` handle when `"rt:"` history exists (or opening `"rt:"` for a `saga_type` with
  existing unscoped `"r:"` history) is refused to prevent split-brain. Map sizes are
  validated against OS page size (`>= max(8192, page_size)` and a multiple of page size),
  and `env.clear_stale_readers()` runs on environment open.
- In this repository, in-memory implementations are available for tests/examples.
- For production, use the provided LMDB/Heed backend (`LmdbParticipantStore`, feature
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
- `detach_terminal_resolver(saga_type)` is the supported resolver removal path: it unsubscribes the resolver and stops its actor and watchdog (returning `false` if none was attached), does not resolve in-flight waiters, and new starts for the type fail closed until a replacement resolver is attached and, for durable resolvers, recovery is activated.
- Resolver write failure fences live resolver/admission state before quarantine loopback. After activation, a capacity-bounded exact-run queue retries at most eight pending fences per watchdog tick, without further evidence or deadline expiry. A pending fence precedes later retained evidence; successfully appended/validated restored fences need no redundant synthetic row. Until append succeeds, retry is not crash durability or a shutdown flush; failed/unrepresented storage still requires application-owned evidence/reconciliation.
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
