# LLM Integration Guide

Use this guide when you want to add a saga workflow to an `icanact-core` application with `icanact-saga-choreography`.

This crate does not require any specific actor folder layout or project structure. It only provides:

- the saga event model
- participant traits
- embedded saga support state
- helper functions for execution, compensation, and recovery
- workflow contract + startup gate enforcement APIs

Your application decides how actors, modules, and messages are organized.

## Minimal Model

To make an actor saga-capable:

1. embed `SagaParticipantSupport<Store>` in the actor
2. implement `HasSagaParticipantSupport`
3. implement `SagaParticipant`
4. route incoming `SagaChoreographyEvent` messages through `apply_sync_participant_saga_ingress(...)` or `apply_async_participant_saga_ingress(...)` (or the `*_workflow_participant_saga_ingress` variants)
5. attach the bus to the embedded support (`saga.attach_bus(bus.clone())`, or
   `SagaParticipantSupportExt::attach_saga_bus`) before the actor can receive saga
   events. The 4-argument managed ingress helpers **fail closed** (quarantining non-terminal
   ingress locally without executing business logic) when no bus is attached; the
   5-argument `*_with_hooks` variants support detached observer/hook mode.
   `SagaTestWorld::spawn_*` and `spawn_and_bind_*` attach the bus automatically; the
   `bind_*` subscription helpers cannot do it for a running actor.

To make a workflow startup-safe (required for non-test runtime):

1. declare a `SagaWorkflowContract` for each `saga_type`
2. register the contract on startup (`register_workflow_contract_provider`)
3. attach terminal resolver/policy for that contract
4. register bound participant steps before any `SagaStarted`
5. activate resolver recovery after participant hydration/binding is live

Missing wiring rejects `SagaStarted` before business fanout. A refused start must not
poison an existing owner; a live delivery shortfall quarantines possible delivered work.
`register_workflow_contract_provider` does not implicitly attach a resolver; resolver attachment must succeed explicitly.

## Generic Example Workflow

Imagine a workflow with three generic steps:

- `step_a`
- `step_b`
- `step_c`

`step_a` runs when the saga starts.  
`step_b` runs after `step_a` completes.  
`step_c` runs after `step_b` completes.  
If `step_c` fails, earlier steps may compensate.

## Example Participant

```rust
use icanact_saga_choreography::{
    CompensationError, CompensationOutput, DependencySpec, HasSagaParticipantSupport,
    InMemoryParticipantStore, SagaContext, SagaParticipant, SagaParticipantSupport, StepError,
    StepOutput,
};

pub struct StepAActor {
    pub saga: SagaParticipantSupport<InMemoryParticipantStore>,
}

impl Default for StepAActor {
    fn default() -> Self {
        Self {
            saga: SagaParticipantSupport::new(InMemoryParticipantStore::new()),
        }
    }
}

impl HasSagaParticipantSupport for StepAActor {
    type Store = InMemoryParticipantStore;

    fn saga_support(&self) -> &SagaParticipantSupport<Self::Store> {
        &self.saga
    }

    fn saga_support_mut(&mut self) -> &mut SagaParticipantSupport<Self::Store> {
        &mut self.saga
    }
}

impl SagaParticipant for StepAActor {
    fn step_name(&self) -> &str {
        "step_a"
    }

    fn saga_types(&self) -> &[&'static str] {
        &["example_workflow"]
    }

    fn depends_on(&self) -> DependencySpec {
        DependencySpec::OnSagaStart
    }

    fn execute_step(
        &mut self,
        _context: &SagaContext,
        input: &[u8],
    ) -> Result<StepOutput, StepError> {
        let output = input.to_vec();
        Ok(StepOutput::Completed {
            output,
            compensation_data: b"undo_step_a".to_vec(),
        })
    }

    fn compensate_step(
        &mut self,
        _context: &SagaContext,
        _compensation_data: &[u8],
    ) -> Result<CompensationOutput, CompensationError> {
        Ok(CompensationOutput::Completed)
    }
}
```

`step_b` and `step_c` look the same, except:

- they use different `step_name()` values
- they return `DependencySpec::After("step_a")` or `DependencySpec::After("step_b")`
- they implement their own forward and compensation behavior

## Startup Registration Pattern

Use startup wiring like this (the LMDB resolver journal requires the crate's
`lmdb` Cargo feature):

```rust,ignore
use std::path::Path;
use std::sync::Arc;
use icanact_saga_choreography::{
    define_saga_workflow_contract, LmdbTerminalResolverJournal, SagaChoreographyBus,
};

define_saga_workflow_contract! {
    pub struct ExampleWorkflowContract {
        saga_type: "example_workflow",
        first_step: step_a,
        failure_authority: any (),
        required_steps: [step_c],
        overall_timeout_ms: 30_000,
        stalled_timeout_ms: 10_000,
        steps: {
            step_a => { participant: "step-a", depends_on: on_start () },
            step_b => { participant: "step-b", depends_on: after [step_a] },
            step_c => { participant: "step-c", depends_on: after [step_b] }
        }
    }
}

let bus = SagaChoreographyBus::new();
bus.register_workflow_contract_provider::<ExampleWorkflowContract>()?;
let resolver_journal = Arc::new(LmdbTerminalResolverJournal::open(Path::new(
    "./runtime/example-workflow-resolver",
))?);
let _resolver =
    bus.attach_durable_terminal_resolver_for_contract::<ExampleWorkflowContract, _>(
        "terminal-resolver",
        resolver_journal,
    )?;

// Low-level step route registration; prefer `bind_*_workflow_participant_*_strict`
// or `spawn_and_bind_*` to bind real actors and register step routes together:
bus.subscribe_workflow_step_fn("example_workflow", "step_a", |_event| true)?;
bus.subscribe_workflow_step_fn("example_workflow", "step_b", |_event| true)?;
bus.subscribe_workflow_step_fn("example_workflow", "step_c", |_event| true)?;
bus.activate_terminal_resolver_recovery_for_contract::<ExampleWorkflowContract>()?;
```

For actors implementing `HasSagaWorkflowParticipants` (sync) or
`HasAsyncSagaWorkflowParticipants` (async, with `AsyncSagaWorkflowParticipant`), prefer:

- `bind_sync_workflow_participant_channel_strict(...)`
- `bind_sync_workflow_participant_channel_lazy_strict(...)`
- `bind_sync_workflow_participant_tell_strict(...)` (requires `impl AllowsSagaTellIngress for MyActor {}`)
- `bind_async_workflow_participant_channel_strict(...)`
- `bind_async_workflow_participant_channel_lazy_strict(...)`
- `bind_async_workflow_participant_tell_strict(...)` (requires `impl AllowsSagaTellIngress for MyActor {}`)

These bind the subscriber path and count as live coverage of their workflow steps. The
plain `bind_*_participant_*` helpers only observe events and never cover a step. The strict helpers do
not attach the bus to the actor's embedded support; the actor must do that itself
(step 5 above) or ingress output cannot be republished. Alternatively, prefer the
`spawn_and_bind_*` helpers, which attach the bus to `actor.saga_support_mut()` before
spawning and binding the actor in one step.
Do not subscribe a step unless a real participant is wired for that step; otherwise the saga can still stall after start.
Production restart recovery requires the durable resolver attachment above. The
non-durable attachment used by `SagaTestWorld` is intentionally scoped to isolated tests.
Activate recovery only after strict participant binding is complete; attachment retains
unpublished recovery output until that explicit boundary.

Required order: attach resolver -> bind/hydrate participants -> activate recovery -> only then
publish new `SagaStarted`. `CompletedWithEffect` participants must implement `dispatch_effect`
on `SagaParticipant`, `AsyncSagaParticipant`, `SagaWorkflowParticipant`, or
`AsyncSagaWorkflowParticipant` (the default
returns `Unsupported` and quarantines). Plain `Completed` needs no hook. Use a stable external
idempotency key per step (reused across retries and restarts) and reconcile in-flight steps on
recovery; no exactly-once guarantee is provided. Application hooks must be idempotent (managed ingress fences stale/replayed terminal side-effect hooks). Upgrading from the baseline is breaking: see [migration.md](migration.md). Schedule capacity/compaction maintenance and
resolve quarantines administratively (never auto-pruned). See [operations.md](operations.md).

## Event Flow

Typical flow:

1. publish `SagaStarted` for saga type `example_workflow`
2. `step_a` receives it and emits `StepCompleted`
3. `step_b` reacts to `StepCompleted` from `step_a` and emits its own `StepCompleted`
4. `step_c` reacts to `StepCompleted` from `step_b`
5. if a step fails with compensation required, `CompensationRequested` is published and earlier participants compensate

At step 1, the bus validates startup invariants:

- terminal policy present
- workflow contract present
- started step equals contract `first_step`
- all contract steps are bound

For runtime publishing paths, prefer `publish_strict(...)` so partial delivery is surfaced immediately as an error instead of being silently ignored.

## Safety policies for step authors

- `StepOutput::Completed` is proven by one strict journal append; `CompletedWithEffect`
  persists result/compensation, calls `dispatch_effect`, then records proof after durable handoff.
  A declared effect with no undo is irreversible: later failure needs reconciliation.
- `fail_accepted_step(..., requires_compensation=false)` (or `fail_accepted_step_and_publish`) and `FailStep(false)` assert a
  safe/no-undo remote contract, not physical cancellation. Use compensation or
  `QuarantineSaga` when late remote effects are possible. During rollback, only an
  unrequested potential queue obligation is removed. An already-owned request for exact-run
  proven rejection is completed durably before acknowledgement without calling business
  undo; real results, prior compensation-requiring failure or unresolved undo remain owed.
  Completion hooks include this logical no-op. Strict evidence wins over stale
  accepted/local caches; evidence-read failure after request persistence also quarantines
  without undo or acknowledgement. Never hand-build a no-effect completion from absent
  rows; persistence errors quarantine and send no acknowledgement.
- `SagaFailed` waiter replies can be superseded by quarantine on later evidence. Owned-run
  participant/delivery quarantine resolves exact-run and correctly bound legacy waiters;
  pre-activation replies wait for activation. Old uncertainty also fences an already-closed
  successor after compaction/reopen. Managed ingress publishes `StepStarted` before running
  your step; keep hooks idempotent.
- Upgrading from baseline: drain all in-flight sagas first ([migration.md](migration.md)).

## Async Accepted-Step Model

Saga choreography is async by nature. A sync actor or async actor can participate in the same workflow because the bus carries choreography events, not runtime-specific calls.

Participants whose `execute_step(...)` dispatches external work should return `StepOutput::Accepted { execution_id, policy, compensation_data }`. The normal ingress helper durably records acceptance and publishes `StepAccepted`; the participant then resolves later with the `(saga_type, saga_id)`-scoped `complete_accepted_step(...)` / `complete_accepted_step_and_publish(...)` or `fail_accepted_step(...)` / `fail_accepted_step_and_publish(...)`. Sync actors usually resolve from a later tell/ask handler. Async actors usually resolve after awaited I/O in their native async handler. Originators can also be sync or async; they only need a bus handle and must publish `SagaStarted` through the normal choreography path.

Accepted steps carry an `AcceptedStepPolicy`: resettable `idle_timeout`, non-resettable `hard_timeout`, and `timeout_outcome`. Participant support persists the original saga input and compensation data before publishing `StepAccepted`; application code must not hand-build lifecycle events. Publish the event returned by `record_accepted_step_progress(...)` (or use `record_accepted_step_progress_and_publish(...)`) on each progress heartbeat; participant-local idle deadline refresh alone does not refresh resolver state. Terminal resolver enforces the per-step deadline. Poll local expiries with `poll_accepted_step_timeouts(...)` and `poll_accepted_compensation_timeouts(...)`. On restart, persisted accepted-step metadata is recovered atomically by `recover_participant_startup_for_saga_type` / `recover_participants_startup` / `recover_and_publish_participant_startup`, and an expired deadline emits the configured outcome instead of generic stale-saga recovery.

When compensation dispatch is also asynchronous, return `CompensationOutput::Accepted { execution_id, policy }` from `compensate_step(...)`. Resolve actors with the `(saga_type, saga_id)`-scoped helpers (each also has an `*_and_publish` variant): `complete_accepted_workflow_compensation(...)`, `complete_accepted_async_workflow_compensation(...)`, `complete_accepted_participant_compensation(...)`, or `complete_accepted_async_participant_compensation(...)`; use `record_accepted_compensation_progress[_and_publish](...)` for heartbeats and `fail_accepted_compensation[_and_publish](...)` for failure. The completion helpers invoke the matching participant completion hook after durable resolution. Accepted compensation is durable across participant restart. Its idle or hard timeout quarantines the saga because an unresolved external release is ambiguous; the resolver never reports rollback complete before authoritative confirmation.

In tests, use `SagaTestWorld::accept_step(...)` with the original saga input and compensation data, `record_accepted_step_progress(...)`, `wait_for_step_accepted(saga_id, step_name, ...)`, `complete_accepted_step(...)`, `fail_accepted_step(...)`, and the accepted-compensation completion/failure helpers instead of hand-building lifecycle events.

## Routing Saga Events

When your actor receives a saga event inside its normal actor command handling, pass it through the ingress helper rather than calling low-level event handlers (for example `handle_saga_event_with_emit(...)`) directly. The ingress helper is the runtime-facing path because it validates emitted transitions and republishes emitted choreography events through the attached bus.

```rust
use icanact_saga_choreography::{
    SagaChoreographyEvent, SagaParticipant, SagaStateExt,
    apply_sync_participant_saga_ingress,
};

fn on_saga_event(
    actor: &mut (impl SagaParticipant + SagaStateExt),
    event: SagaChoreographyEvent,
) {
    apply_sync_participant_saga_ingress(actor, event, |_actor, _incoming| {}, |_invalid| {});
}
```

For async participants, use `apply_async_participant_saga_ingress(...)` (or `apply_async_workflow_participant_saga_ingress(...)` for `AsyncSagaWorkflowParticipant` actors) with the same hook shape. All 4-argument ingress helpers fail closed when no bus is attached; use `*_with_hooks` only when intentionally running detached with custom emit/invalid hooks. For `CompletedWithEffect`, implement `dispatch_effect` on `SagaParticipant`, `AsyncSagaParticipant`, `SagaWorkflowParticipant`, or `AsyncSagaWorkflowParticipant`.

## E2E Test Example

When you want to test the real saga workflow code without rewriting the actor for tests, use `SagaTestWorld` behind the `test-harness` feature. The snippet below is schematic (`MyActor` is a participant actor shaped like `StepAActor` above, with a `snapshot()` reply); `tests/saga_testkit_smoke.rs` in this repository is the compiling reference for the current `SyncActor`/`SagaTestWorld` surface.

```rust,ignore
use std::time::Duration;

use icanact_core::local_sync::{self, SyncActor};
use icanact_saga_choreography::{
    apply_sync_participant_saga_ingress, DeterministicContextBuilder, SagaChoreographyEvent,
    SagaTestWorld,
};

enum MyCmd {
    SagaEvent(SagaChoreographyEvent),
    Snapshot,
}

impl SyncActor for MyActor {
    type Contract = local_sync::contract::TellAsk;
    type Tell = MyCmd;
    type Ask = ();
    type Reply = MySnapshot;
    type Channel = icanact_saga_choreography::SagaParticipantChannel<()>;
    type PubSub = ();
    type Broadcast = ();

    fn handle_tell(&mut self, msg: Self::Tell) {
        match msg {
            MyCmd::SagaEvent(event) => {
                apply_sync_participant_saga_ingress(self, event, |_actor, _incoming| {}, |_invalid| {});
            }
            MyCmd::Snapshot => {}
        }
    }

    fn handle_ask(&mut self, _msg: Self::Ask) -> Self::Reply {
        self.snapshot()
    }
}

let world = SagaTestWorld::new();
let bus = world.bus();
bus.register_workflow_contract_provider::<ExampleWorkflowContract>()?;
let _resolver =
    bus.attach_terminal_resolver_for_contract::<ExampleWorkflowContract>("testkit")?;
// Low-level step route registration; use `bind_*_workflow_participant_*_strict(...)`
// (plus `impl AllowsSagaTellIngress for MyActor {}` if using `Tell` ingress) or
// `world.spawn_sync_participant(...)` for real participant wiring.
bus.subscribe_workflow_step_fn("example_workflow", "step_a", |_event| true)?;
bus.subscribe_workflow_step_fn("example_workflow", "step_b", |_event| true)?;
bus.subscribe_workflow_step_fn("example_workflow", "step_c", |_event| true)?;
let actor = world.spawn_sync_participant(MyActor::default(), MyCmd::SagaEvent);

let ctx = DeterministicContextBuilder::default()
    .with_saga_id(7)
    .with_saga_type("example_workflow")
    .with_step_name("step_a")
    .build();

world.start_saga(ctx.clone(), b"payload".to_vec());
let _first_step = world.wait_for_event(
    |event| {
        matches!(
            event,
            SagaChoreographyEvent::StepCompleted { context, .. }
                if context.saga_id == ctx.saga_id && context.step_name.as_ref() == "step_a"
        )
    },
    Duration::from_secs(1),
);
let transcript = world.transcript_for_saga(ctx.saga_id);

// Assert on:
// - expected step progression
// - transcript sequence
// - normal actor ask/snapshot replies
// - shared journal/dedupe stores if provided to the actor
// If your test wires all participants from the contract, also assert terminal outcome.

actor.shutdown();
```

## Recovery

On startup or restart, enumerate participant journal state through your durability layer and decide how your application should resume or reconcile non-terminal workflows. Terminal and quarantine fences are durable, so managed ingress rejects replayed events for finished sagas (application hooks must still be idempotent); rollback runs serialized in reverse order. Follow [operations.md](operations.md).

## Observing resource release

Keep `let released = bus.release_waiter();` before dropping public bus owners. After
stopping application-owned actors and dropping every public clone, call
`released.wait_timeout(std::time::Duration::from_secs(5))` from an **off-actor,
off-callback** context. True means actual bus-owned actor/gate/subscriber resources and
backend references have been destroyed, not merely shutdown requested. False is not
permission to reopen a store. The waiter owns only completion coordination; it does not
shut down work, resolve a saga, cancel external execution or flush pending live-only
quarantine fences. The active watchdog retries pending resident fences within a bounded
per-tick budget, but storage recovery alone is not a durable receipt. Drop every application-owned
journal clone before store close/reopen. See [operations.md](operations.md).

## Timeout Model

- `overall_timeout`: hard maximum elapsed wall-clock from saga start.
- `stalled_timeout`: resettable stall watchdog that resets on each participant progress event.
- accepted-step `idle_timeout`: resettable per-step deadline; publish progress heartbeat to refresh resolver deadline.
- accepted-step `hard_timeout`: non-resettable per-step deadline from accept time.
- accepted-step `timeout_outcome`: per-step deadline result, either `FailStep` or `QuarantineSaga`.

## Notes

- `SagaParticipantSupport` is the canonical integration path.
- `saga_type` values are used as bus topics: they must be `1..=100` ASCII bytes
  with no whitespace or control characters (matching the LMDB v4 key budget).
  Publishing, subscribing, or registering with an invalid saga type returns a typed
  `Err(...)` result rather than panicking.
- The crate stays storage-generic; your app can choose in-memory, LMDB, or another backend.
- Keep your actor business logic generic to your domain; this crate does not impose any actor module structure.
- For e2e tests, prefer `SagaTestWorld` over manually looping on low-level handlers in unit-style tests.
