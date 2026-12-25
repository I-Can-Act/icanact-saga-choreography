# I.Can.Act: Choreography

Choreography-based saga coordination for `icanact-core` actors.

## What It Provides

- Saga event model (`SagaChoreographyEvent`, `SagaReplyError`, `SagaContext::{try_new_root, try_from_parts, try_next_run_start_millis, try_with_step_name, try_next_step}`)
- Participant traits (`SagaParticipant`, `AsyncSagaParticipant`, `SagaWorkflowParticipant`, `AsyncSagaWorkflowParticipant`)
- Embedded participant-local saga state (`SagaParticipantSupport<S>`) and scoped accepted handles (`SagaStateExt`, `AcceptedStepPolicy::try_new`, `AcceptedStepError::Durability` preserving `#[source] Option<JournalError>`)
- Fluent managed ingress (`SagaIngress`), fluent spawning/binding builders (`bus.spawn_*` / `bus.bind_*` with contract-validated `bind_participant`, `bind_participant_with_id`, and topic-only `bind_observer`), and authenticated terminal resolver (`PublishOrigin::Resolver`)
- Public submodules (`binding`, `contracts`, `durability`, `resolver`, `storage`, `state`, `testkit`, `prelude`) and curated crate-root exports (including `AcceptedStepPolicyError` and `SagaSupportPublishError`)
- Contract-driven startup hardening for workflow safety

## Startup Contract Gate (Required)

Before publishing `SagaStarted`, register all of the following on the saga bus:

1. workflow contract (`register_workflow_contract_provider`)
2. durable terminal resolver/policy (`attach_durable_terminal_resolver_for_contract` in production; returns `Result<(), SagaBusSetupError>`)
3. participant step bindings (`bus.spawn_sync` / `bus.spawn_async` / `bus.bind_sync` / `bus.bind_async`, or `subscribe_workflow_step_fn`)
4. resolver recovery activation (`activate_terminal_resolver_recovery_for_contract`)

Registering a workflow contract alone is not enough; `attach_terminal_resolver*` must succeed.
Pre-fanout startup wiring violations (`missing_steps`, missing policy, missing contract,
`first_step` mismatch) fail fast before fanout by rejecting any registered waiter with
`Err(SagaReplyError::StartRejected)` and returning `Err(SagaBusPublishError::AdmissionRejected)`
from `publish_strict`, **without** latching `BusState.terminals` or broadcasting a synthetic
`SagaFailed` to half-wired participants (matching pre-activation, detached, and overload
refusals so retries with the same `SagaContext` after wiring completes never split-brain).
A live delivery shortfall quarantines because some owners may already have received the start.

## Minimal Startup Example

This example uses `LmdbTerminalResolverJournal`, which requires the crate's
`lmdb` Cargo feature (`features = ["lmdb"]` on the dependency).

```rust,no_run
use std::path::Path;
use std::sync::Arc;
use icanact_saga_choreography::{
    LmdbTerminalResolverJournal, SagaChoreographyBus, define_saga_workflow_contract,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
define_saga_workflow_contract! {
    pub struct OpenPositionContract {
        saga_type: "open_position",
        first_step: risk_check,
        // `failure_authority: any` is also supported alongside `on_start`.
        failure_authority: deny_steps [risk_check],
        success_criteria: all_of [create_order],
        overall_timeout_ms: 30_000,
        stalled_timeout_ms: 10_000,
        steps: {
            risk_check => { participant: "risk", depends_on: on_start },
            create_order => { participant: "order-manager", depends_on: after [risk_check] }
        }
    }
}

let bus = SagaChoreographyBus::new();
bus.register_workflow_contract_provider::<OpenPositionContract>()?;
let journal = Arc::new(LmdbTerminalResolverJournal::open(
    Path::new("./runtime/open-position-resolver"),
    "open_position",
)?);
bus.attach_durable_terminal_resolver_for_contract::<OpenPositionContract, _>(
    "resolver",
    journal,
)?;

// Low-level step route registration; in real applications prefer the fluent builders:
// - `bus.spawn_sync(actor).channel::<C>("saga", 32).bind_workflow()` (or `spawn_async`):
//   pre-validates contract steps/`depends_on`, attaches the bus automatically before `on_start`,
//   spawns the actor, and registers the live step routes.
// - `bus.bind_sync(&actor_ref).channel::<C>("saga", 32).bind_workflow()` (or `bind_async`):
//   subscribes a pre-spawned actor that has ALREADY called `actor.attach_saga_bus(bus.clone())`
//   (`.bind_participant(step_name, depends_on, saga_types)` / `.bind_participant_with_id(...)`
//   also validate against the contract; `.bind_observer(saga_types)` is topic-only; capacity `0`
//   returns `Err(SagaBindError::InvalidChannelCapacity)`).
bus.subscribe_workflow_step_fn("open_position", "risk_check", |_event| true)?;
bus.subscribe_workflow_step_fn("open_position", "create_order", |_event| true)?;
bus.activate_terminal_resolver_recovery_for_contract::<OpenPositionContract>()?;
Ok(())
}
```

The non-durable `attach_terminal_resolver*` methods are for isolated tests only. A
process-restart-capable deployment must use a durable resolver journal so recovery can
reconstruct compensation ownership across all participants.
Activation is deliberately separate from attachment for durable resolvers: call it only
after every participant binding is live, so recovered compensation requests cannot be
lost during startup. Non-durable attachment starts out activated (there is no durable
history to hold). Use `detach_terminal_resolver` as the supported resolver removal
path: it stops the resolver and its watchdog, guards concurrent reattachment during
teardown, does not resolve waiters, and new starts for the saga type fail closed until
a replacement is attached (and, for durable resolvers, recovery is activated).

Startup order is: (1) attach durable resolver (`attach_durable_terminal_resolver_for_contract`,
holding recovery output) -> (2) open participant stores (each distinct participant actor sharing
an LMDB v4 directory **must** pass a unique `participant_key` to
`LmdbParticipantStore::open(path, participant_key)` / `open_with_options`, namespaced under
`"{hex(participant_key)}:"`; attaching two live `SagaParticipantSupport` instances with the same
durable namespace logs `duplicate_participant_store_namespace_attached`) and run
`durability::recover_participant_startup_for_saga_type` / `durability::recover_participants_startup`
to atomically persist expired rejections/recovery quarantines, hydrate volatile state, and collect
emitted choreography events -> (3) bind all required participants (`bus.spawn_*` / `bus.bind_*`)
and publish collected startup events via `bus.publish_strict(event)` (or, after binding, call
`durability::recover_and_publish_participant_startup`, which continues past individual publish
errors and marks `PANIC_QUARANTINE_PUBLISH_KEY` only on delivered quarantines) -> (4) call
`activate_terminal_resolver_recovery_for_contract`, then admit new `SagaStarted` events.
Shared LMDB schema v4 supports multiple participants (unique `participant_key` each) and multiple
per-workflow `LmdbTerminalResolverJournal::open(path, saga_type)` (and
`open_with_options(path, saga_type, options)`) handles (`"rt:{hex(saga_type)}:"` exclusively) in
one LMDB directory; legacy unscoped `"r:"` history is refused on open. Under resolver overload,
`SagaStarted` backpressure refuses new starts before journaling or fanout; `SagaBusConfig` exposes
per-bus `resolver_mailbox_capacity` and `waiter_capacity` alongside admission and retention
settings. Terminal authority is authenticated by internal `PublishOrigin::Resolver` (external
callers cannot forge `TERMINAL_RESOLVER_STEP` to emit ordinary terminals or bypass
pre-activation/known-run quarantine checks, and external `SagaQuarantined` for unknown or detached
runs is rejected with `Err(SagaBusPublishError::AdmissionRejected)` before fanout, resolver
ingress, or durable journaling). Route incoming events through
`SagaIngress::sync_participant(self, event).apply()` (or `sync_workflow` / `async_participant` /
`async_workflow`). Terminal and quarantine state is durably fenced so restarts do not repeat
managed terminal ingress side effects (managed ingress fences stale or replayed terminal
side-effect hooks; arbitrary application hooks must still be idempotent); rollback is serialized in
reverse order; effect dispatch is explicit and fails closed by default; terminal retention needs
capacity/compaction maintenance (`LmdbMaintenanceConfig` background compaction with per-job
`next_due` scheduling, cursor-based `PoisonRunTracker` isolation, and terminal fence `bytecheck`
validation, or fail-closed foreground `compact_terminal_detail(batch_limit)`; quarantines are never
auto-pruned). The library does not promise exactly-once effects: use stable external idempotency
keys and reconciliation. See [docs/operations.md](docs/operations.md).

## Safety Policies (summary)

- Success keeps business effects; late evidence after failure quarantines, and a `SagaFailed`
  reply may be superseded by quarantine. Older-run uncertainty can also supersede an admitted
  successor's `SagaCompleted`, even after its ordinary detail/cache is gone. Declared effects
  without undo are irreversible.
- `FailStep(requires_compensation=false)` is a safe/no-undo remote contract, not cancellation.
  Definitive rejection during rollback removes only unrequested potential work; an owned
  request needs durable no-effect completion before acknowledgement, without business undo.
- Closed/compacted ordinary history cannot invent fresh terminal or undo output on restart;
  actual quarantine still fences admitted newer successors, including ordinarily resolved ones. Durable capacity recovery never forgets
  current-ID authority, and active/quarantined/ephemeral retention has irreducible cost.
- Obtain `bus.release_waiter()` before dropping public bus owners. Its
  `wait_timeout(Duration)` observes actual bus-owned resource destruction; wait only
  off-actor/off-callback. It neither cancels work nor closes application-owned journal clones.
- Drain all in-flight sagas before upgrading from the pre-remediation baseline; see
  [docs/migration.md](docs/migration.md). No repair/safe-clear API exists.

## Timeout Semantics

- `overall_timeout`: forward wall-clock budget; forward expiry with known effects starts
  rollback with renewed budgets instead of bypassing undo.
- `stalled_timeout`: resettable watchdog budget; resets on participant progress events.
- Expiry or failed undo while rollback is unresolved quarantines and retains evidence.

## Testing

- Unit/integration: `cargo test`
- Harness-enabled e2e: `cargo test --features test-harness`
- LMDB durability integration: `cargo test --features lmdb`
- Everything: `cargo test --features lmdb,test-harness`

`README.md` Rust examples (including the one above) are compiled as `ReadmeDoctests` by
`cargo test --doc --features lmdb` (blocks marked `no_run` are type-checked without
executing). Rustdoc examples in `src/` also run as doctests.

## Docs

- [docs/integration_guide.md](docs/integration_guide.md)
- [docs/architecture.md](docs/architecture.md)
- [docs/operations.md](docs/operations.md)
- [docs/migration.md](docs/migration.md) (breaking changes and release prerequisites)
