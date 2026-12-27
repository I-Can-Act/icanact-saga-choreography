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
4. route incoming `SagaChoreographyEvent` messages through `SagaIngress::sync_participant(self, event).apply()` or `SagaIngress::async_participant(self, event).apply()` (or `SagaIngress::sync_workflow` / `SagaIngress::async_workflow`)
5. attach the bus to the embedded support (`saga.attach_bus(bus.clone())?`, or
   `SagaParticipantSupportExt::attach_saga_bus(bus.clone())?` — both return
   `Result<(), SagaBindError>` and fail closed with
   `SagaBindError::DuplicateParticipantNamespace` if another live support instance already holds
   the same durable namespace lease) before the actor can receive saga events. By default,
   `SagaIngress` **fails closed** (quarantining non-terminal ingress locally without executing
   business logic) when no bus is attached; chain `.detached()` for detached observer/hook mode.
   `bus.spawn_sync` / `bus.spawn_async` and `SagaTestWorld::spawn_*` attach the bus
   automatically before `on_start` and return `#[must_use] SagaBoundParticipant`; `bus.bind_sync` /
   `bus.bind_async` bind pre-spawned actors and require that `actor.attach_saga_bus(bus.clone())?`
   was already called.

To make a workflow startup-safe (required for non-test runtime), drive the typestate
`WorkflowSetup` coordinator returned by `bus.workflow::<Contract>()?` (or use the low-level
registration methods):

1. declare a `SagaWorkflowContract` for each `saga_type`
2. register the contract (`bus.workflow::<C>()?`, or low-level `register_workflow_contract_provider`)
3. attach terminal resolver/policy for that contract (`setup.attach_durable_resolver("resolver", journal)?`, or low-level `attach_durable_terminal_resolver_for_contract`, returning `Result<_, SagaBusSetupError>`)
4. register bound participant steps before any `SagaStarted` (`setup.spawn_*` / `bus.bind_*`)
5. activate resolver recovery after participant hydration/binding is live (`setup.activate()?`)

The attached resolver must use the contract's effective terminal policy, including its
workflow graph, success criteria, failure authority, and timeouts. Re-registering a
contract requires the same policy and first step.

Pre-fanout startup wiring violations (`missing_steps`, missing policy, missing contract,
`first_step` mismatch) fail fast before fanout by rejecting any registered waiter with
`Err(SagaReplyError::StartRejected)` and returning `Err(SagaBusPublishError::AdmissionRejected)`
from `publish_strict`, **without** latching `BusState.terminals` or broadcasting a synthetic
`SagaFailed` to half-wired participants (matching pre-activation, detached, and overload
refusals so retries with the same `SagaContext` after wiring completes never split-brain).
A refused start must not poison an existing owner; a live delivery shortfall quarantines possible
delivered work. `register_workflow_contract_provider` does not implicitly attach a resolver;
resolver attachment must succeed explicitly. Common actor imports are bundled in
`icanact_saga_choreography::prelude::*` (including `AcceptedStepPolicyError` and
`SagaSupportPublishError`, also re-exported at the crate root), alongside focused submodules
(`binding`, `contracts`, `durability`, `resolver`, `storage`, `state`, `testkit`).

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
        failure_authority: any,
        success_criteria: all_of [step_c],
        overall_timeout_ms: 30_000,
        stalled_timeout_ms: 10_000,
        steps: {
            step_a => { participant: "step-a", depends_on: on_start },
            step_b => { participant: "step-b", depends_on: after [step_a] },
            step_c => { participant: "step-c", depends_on: after [step_b] }
        }
    }
}

let bus = SagaChoreographyBus::new();
let resolver_journal = Arc::new(LmdbTerminalResolverJournal::open(
    Path::new("./runtime/example-workflow-resolver"),
    "example_workflow",
)?);
let setup = bus
    .workflow::<ExampleWorkflowContract>()?
    .attach_durable_resolver("terminal-resolver", resolver_journal)?;

// Preferred: spawn participants via `setup.spawn_*` (returning `#[must_use] SagaBoundParticipant`),
// run `setup.recover_and_publish_step(&mut support, "step_a")?` with support attached to
// this bus, then activate.
// Low-level step route registration remains available:
setup.bus().subscribe_workflow_step_fn("example_workflow", "step_a", |_event| true)?;
setup.bus().subscribe_workflow_step_fn("example_workflow", "step_b", |_event| true)?;
setup.bus().subscribe_workflow_step_fn("example_workflow", "step_c", |_event| true)?;
setup.activate()?;
```

For actors implementing `HasSagaWorkflowParticipants` (sync) or
`HasAsyncSagaWorkflowParticipants` (async, with `AsyncSagaWorkflowParticipant`), prefer the
fluent spawning and binding builders on `WorkflowSetup` / `SagaChoreographyBus`:

- Spawn + auto-attach bus + pre-validate contract steps/`depends_on` + subscribe (returns `#[must_use] SagaBoundParticipant<H>` — dropping it unsubscribes all owned subscriptions; call `.into_parts()` to detach):
  - `let bound = setup.spawn_sync(actor).channel::<C>("saga", 32).bind_workflow()?;` (add `.lazy()` or `.mode(ChannelMode::Lazy)` for lazy channel registration, `.spawn_opts(opts)` for spawn options)
  - `let bound = setup.spawn_sync(actor).tell(MyCmd::SagaEvent).bind_workflow()?;` (requires `impl AllowsSagaTellIngress for MyActor {}`; `MyCmd::SagaEvent` receives a capability-authenticated `SagaTellEnvelope` accepted directly by `SagaIngress` via `IntoSagaIngressEvent`)
  - `let bound = setup.spawn_async(actor).channel::<C>("saga", 32).bind_workflow().await?;`
  - `let bound = setup.spawn_async(actor).tell(MyCmd::SagaEvent).bind_workflow().await?;`
  - (Each `spawn_*` builder also exposes `.bind_participant()` / `.bind_participant_with_id(...)` for single-participant actors, with full contract step/`depends_on` verification.)
- Bind a pre-spawned actor ref (must ALREADY have called `actor.attach_saga_bus(bus.clone())?`):
  - `bus.bind_sync(&actor_ref).channel::<C>("saga", 32).bind_workflow()?` (or `.lazy()`, `.tell(...)`)
  - `bus.bind_async(&actor_ref).channel::<C>("saga", 32).bind_workflow()?` (or `.lazy()`, `.tell(...)`)
  - `.bind_workflow()` calls `Has[Async]SagaWorkflowParticipants::checked_saga_types()` and validates steps/`depends_on()`.
  - `.bind_participant(step_name, depends_on, saga_types)` (and `.bind_participant_with_id(...)`) validate against the contract and register live workflow-step coverage.
  - `.bind_observer(saga_types)` subscribes a topic-only observer without registering workflow step coverage.
  - Channel bindings auto-reconnect once on `Closed` across supervised actor restarts.
  - Channel capacity `0` is rejected with `Err(SagaBindError::InvalidChannelCapacity)`.

One participant subscription owns each `(saga_type, step_name)` on a bus. A duplicate
owner receives `SagaBusSetupError::WorkflowStepAlreadyBound`, even when the participants
use different store keys. Drain and unsubscribe the current owner, release its store
and recover the same durable participant key before resuming work on the replacement.
Changing the key loses local evidence and can quarantine a replayed step. See the
[handoff procedure](operations.md#admission-and-delivery).
Topic-only observers can subscribe alongside the owner. Subscribe a step only when a
participant is ready to execute it.
Production restart recovery requires the durable resolver attachment above. The
non-durable attachment used by `SagaTestWorld` is intentionally scoped to isolated tests.
Activate recovery only after participant binding is complete; attachment retains
unpublished recovery output until that explicit boundary.

With `WorkflowSetup`, (1) attach the durable resolver (holds recovery output) -> (2) open participant
stores (every distinct participant actor sharing a `shared-lmdb` v4 directory **must** pass a unique
`participant_key` to `LmdbParticipantStore::open(path, participant_key)` / `open_with_options`;
duplicate live namespaces fail closed with `Err(SagaBindError::DuplicateParticipantNamespace { .. })`) and run
`durability::recover_participant_startup_for_saga_type(&mut support, step_name, saga_type)`
or `durability::recover_participants_startup(&mut support, registrations)` with
`(step_name, saga_type)` registrations -> (3) bind participants and publish collected startup events
via `durability::publish_recovered_participant_events(&mut support, &bus, events)`. After binding,
you can combine collection and authenticated publication with
`setup.recover_and_publish_step(&mut support, step_name)` or, for a shared store,
`durability::recover_and_publish_participant_startup(&mut support, registrations)`.
Publication attempts all events and counts those with positive delivery. Managed recovery
checks the exact run in the resolver journal before skipping a quarantine. Forward
dependency triggers wait for activation. (4) Check the recovery result and activate recovery (`setup.activate()?`)
before publishing new `SagaStarted` events. Run-scoped inspection and
reconciliation helpers include `bus.read_durable_run_events(&ctx)` (`Result<Vec<TerminalResolverJournalEntry>, SagaBusQueryError>`),
`bus.evict_reconciled_quarantine(&ctx)`, `support.evict_reconciled_quarantine(saga_type, saga_id)`,
and `SagaParticipantSupport::{accepted_workflow_steps, accepted_workflow_compensations}`. `CompletedWithEffect` participants must implement `dispatch_effect`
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
- `actor.accepted_step(saga_type, saga_id, exec_id).fail(AcceptedStepFailure { requires_compensation: false, .. })` (or `.fail_and_publish(...)`) and `FailStep(false)` assert a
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

Participants whose `execute_step(...)` dispatches external work should return `StepOutput::Accepted { execution_id, policy, compensation_data }`. `SagaIngress` durably records acceptance and publishes `StepAccepted`; the participant then resolves later through the scoped handle on `SagaStateExt`:

- `actor.accepted_step(saga_type, saga_id, exec_id).complete(completion)` / `.complete_and_publish(completion)`
- `actor.accepted_step(saga_type, saga_id, exec_id).fail(failure)` / `.fail_and_publish(failure)`
- `actor.accepted_step(saga_type, saga_id, exec_id).progress(now_millis)` / `.progress_and_publish(now_millis)`

For low-level direct acceptance outside `execute_step`, use `actor.accept_step(context, participant_id, execution_id, policy, saga_input, compensation_data, now_millis)`. If an `*_and_publish` call committed durably but bus publication fails, it returns `Err(AcceptedStepError::PublishFailed { saga_id, execution_id, event, source })` carrying the exact event to retry publishing (`source: SagaSupportPublishError`), while storage failures return `AcceptedStepError::Durability` preserving `#[source] Option<JournalError>`. Sync actors usually resolve from a later tell/ask handler. Async actors usually resolve after awaited I/O in their native async handler. Originators can also be sync or async; they only need a bus handle and must publish `SagaStarted` through the normal choreography path (constructing validated contexts via panic-free `SagaContext::{try_new_root, try_from_parts, try_next_run_start_millis, try_with_step_name, try_next_step}`, enforcing `MAX_OBSERVABLE_RUN_START_MILLIS`).

Accepted steps carry an `AcceptedStepPolicy`, constructed and validated via `AcceptedStepPolicy::try_new(idle_timeout, hard_timeout, timeout_outcome)` (encapsulated fields with getters; errors return `AcceptedStepPolicyError`): resettable `idle_timeout`, non-resettable `hard_timeout`, and `timeout_outcome`. Participant support persists the original saga input and compensation data before publishing `StepAccepted`; application code must not hand-build lifecycle events. Publish the event returned by `.progress(now_millis)` (or use `.progress_and_publish(now_millis)`) on each progress heartbeat; participant-local idle deadline refresh alone does not refresh resolver state. Terminal resolver enforces the per-step deadline. Poll local expiries with `actor.poll_accepted_step_timeouts(now_millis)` and `actor.poll_accepted_compensation_timeouts(now_millis)`. On restart, persisted accepted-step metadata is recovered atomically by `durability::recover_participant_startup_for_saga_type` / `durability::recover_participants_startup` / `durability::recover_and_publish_participant_startup`, and an expired deadline emits the configured outcome instead of generic stale-saga recovery.

When compensation dispatch is also asynchronous, return `CompensationOutput::Accepted { execution_id, policy }` from `compensate_step(...)`. Resolve actors through `actor.accepted_compensation(saga_type, saga_id, exec_id)` (each completion method also has an `*_and_publish` variant): `.complete_workflow(...)`, `.complete_async_workflow(...)`, `.complete_participant(...)`, or `.complete_async_participant(...)`; use `.progress(now_millis)` / `.progress_and_publish(now_millis)` for heartbeats and `.fail(failure)` / `.fail_and_publish(failure)` for failure. The completion methods invoke the matching participant completion hook after durable resolution. Accepted compensation is durable across participant restart. Its idle or hard timeout quarantines the saga because an unresolved external release is ambiguous; the resolver never reports rollback complete before authoritative confirmation.

In tests, use `SagaTestWorld::accept_step(...)` with the original saga input and compensation data, `record_accepted_step_progress(...)`, `wait_for_step_accepted(saga_id, step_name, ...)`, `complete_accepted_step(...)`, `fail_accepted_step(...)`, and the accepted-compensation completion/failure helpers instead of hand-building lifecycle events.

## Routing Saga Events

When your actor receives a saga event inside its normal actor command or channel handling, pass it through `SagaIngress`. It validates emitted transitions, enforces bus attachment by default, publishes `StepStarted` strictly before business execution, and republishes emitted choreography events through the attached bus.

```rust
use icanact_saga_choreography::{
    IntoSagaIngressEvent, SagaIngress, SagaParticipant, SagaStateExt,
};

fn on_saga_event(
    actor: &mut (impl SagaParticipant + SagaStateExt),
    event: impl IntoSagaIngressEvent,
) {
    SagaIngress::sync_participant(actor, event).apply();
}
```

For async participants, use `SagaIngress::async_participant(actor, event).apply().await` (or `SagaIngress::sync_workflow` / `SagaIngress::async_workflow` for workflow-scoped actors). Chain `.on_terminal(...)`, `.on_emitted(...)`, or `.on_invalid(...)` to attach hooks, and `.detached()` only when intentionally running without an attached bus (for unit tests or hook-driven routing). For custom execution outside `SagaIngress`, wrap phases with `durability::run_phase_quarantined` / `durability::run_async_phase_quarantined`. For `CompletedWithEffect`, implement `dispatch_effect` on `SagaParticipant`, `AsyncSagaParticipant`, `SagaWorkflowParticipant`, or `AsyncSagaWorkflowParticipant`.

## E2E Test Example

When you want to test the real saga workflow code without rewriting the actor for tests, use `SagaTestWorld` behind the `test-harness` feature. The snippet below is schematic (`MyActor` is a participant actor shaped like `StepAActor` above, with a `snapshot()` reply); `tests/lifecycle_e2e_suites/saga_testkit_smoke.rs` (in the `lifecycle_e2e` binary) is the compiling reference for the current `SyncActor`/`SagaTestWorld` surface.

```rust,ignore
use std::time::Duration;

use icanact_core::local_sync::{self, SyncActor};
use icanact_saga_choreography::{
    AllowsSagaTellIngress, DeterministicContextBuilder, SagaChoreographyEvent, SagaIngress,
    SagaParticipantChannel, SagaTellEnvelope, SagaTestWorld,
};

enum MyCmd {
    SagaEvent(SagaTellEnvelope),
    Snapshot,
}

// Required only when routing saga events through `Tell` (`world.spawn_sync_participant` /
// `.tell(...)`). Prefer channel ingress (`world.spawn_sync_channel_participant`) when saga
// events should stay off the actor's public command surface.
impl AllowsSagaTellIngress for MyActor {}

impl SyncActor for MyActor {
    type Contract = local_sync::contract::TellAsk;
    type Tell = MyCmd;
    type Ask = ();
    type Reply = MySnapshot;
    type Channel = SagaParticipantChannel<()>;
    type PubSub = ();
    type Broadcast = ();

    fn handle_tell(&mut self, msg: Self::Tell) {
        match msg {
            MyCmd::SagaEvent(event) => {
                SagaIngress::sync_participant(self, event).apply();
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
bus.attach_terminal_resolver_for_contract::<ExampleWorkflowContract>("testkit")?;
// `world.spawn_sync_participant` attaches the bus, validates `step_a`'s contract
// step/`depends_on`, spawns `MyActor`, and registers the live `step_a` route.
let actor = world.spawn_sync_participant(MyActor::default(), MyCmd::SagaEvent);
// Only unwired peer steps in this single-actor schematic need stub routes; in real
// E2E tests, spawn the actual participant actors for `step_b` and `step_c` instead.
bus.subscribe_workflow_step_fn("example_workflow", "step_b", |_event| true)?;
bus.subscribe_workflow_step_fn("example_workflow", "step_c", |_event| true)?;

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
