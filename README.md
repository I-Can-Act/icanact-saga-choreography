# I.Can.Act: Choreography

Choreography-based saga coordination for `icanact-core` actors.

## What It Provides

- Saga event model (`SagaChoreographyEvent`, `SagaTerminalReply` / `SagaReplyTo` alias, `SagaFailureDetails::new`, `SagaReplyError`, `SagaContext::{try_new_root, try_from_parts, try_next_run_start_millis, try_with_step_name, try_next_step}`)
- Participant traits (`SagaParticipant`, `AsyncSagaParticipant`, `SagaWorkflowParticipant`, `AsyncSagaWorkflowParticipant`)
- Embedded participant-local saga state (`SagaParticipantSupport<S>` including `accepted_workflow_steps`, `accepted_workflow_compensations`, and `evict_reconciled_quarantine`) and scoped accepted handles (`SagaStateExt`, `AcceptedStepPolicy::try_new`, `AcceptedStepError::Durability` preserving `#[source] Option<JournalError>`)
- Typestate startup coordinator (`bus.workflow::<C>()?.attach_durable_resolver(...)` -> `spawn_sync` / `spawn_async` / `recover_and_publish_step` -> `.activate()?`), fluent managed ingress (`SagaIngress` with `IntoSagaIngressEvent`), fluent spawning/binding builders (`bus.spawn_*` returning `#[must_use] SagaBoundParticipant`, `bus.bind_*` with contract-validated `bind_participant`, `bind_participant_with_id`, and topic-only `bind_observer`), capability-authenticated tell ingress (`SagaTellEnvelope`), supervised channel auto-reconnect across restarts (`Closed` detection and re-registration), and authenticated terminal resolver (`PublishOrigin::Resolver`)
- Run-scoped durable queries and quarantine eviction (`bus.read_durable_run_events(&ctx) -> Result<Vec<TerminalResolverJournalEntry>, SagaBusQueryError>`, `bus.evict_reconciled_quarantine(&ctx)`)
- `shared-lmdb` (`heed 0.22 WithoutTls`) backing via `LmdbMultiDbStore` co-location with dynamic `MDB_MAP_FULL` auto-growth (16 GiB default cap; `.with_max_map_size_bytes(...)`, `.with_durability(DurabilityMode)`, and typed `LmdbConfigError` from `LmdbOpenOptions::from_env()`), BLAKE3 long dedupe hashing, zero-write-txn idle maintenance probe, and fail-closed duplicate `participant_key` enforcement (`SagaBindError::DuplicateParticipantNamespace`)
- Public submodules (`binding`, `contracts`, `durability`, `resolver`, `storage`, `state`, `testkit`, `prelude`) and curated crate-root exports (including `AcceptedStepPolicyError`, `LmdbConfigError`, and `SagaSupportPublishError`)
- Contract-driven startup hardening for workflow safety

## Startup Contract Gate (Required)

Before publishing `SagaStarted`, complete these steps with `bus.workflow::<C>()?`
and `WorkflowSetup` or the low-level methods.

1. workflow contract (`bus.workflow::<C>()?`, or low-level `register_workflow_contract_provider`)
2. durable terminal resolver/policy (`setup.attach_durable_resolver(...)`, or low-level `attach_durable_terminal_resolver_for_contract` in production; returns `Result<_, SagaBusSetupError>`)
3. participant step bindings (`setup.spawn_sync` / `setup.spawn_async` returning `#[must_use] SagaBoundParticipant`, or `bus.bind_sync` / `bus.bind_async`, or `subscribe_workflow_step_fn`)
4. participant startup recovery and publication
5. resolver recovery activation (`setup.activate()?`, or low-level `activate_terminal_resolver_recovery_for_contract`)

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
let journal = Arc::new(LmdbTerminalResolverJournal::open(
    Path::new("./runtime/open-position-resolver"),
    "open_position",
)?);
let setup = bus
    .workflow::<OpenPositionContract>()?
    .attach_durable_resolver("resolver", journal)?;

// In real applications, spawn and recover participants through `setup` before activating:
// - `let risk = setup.spawn_sync(risk_actor).channel::<OpenPositionContract>("saga", 32).bind_workflow()?;`
//   (returns `#[must_use] SagaBoundParticipant`; dropping it unsubscribes the participant,
//   or call `.into_parts()` to detach ownership. `.tell(MyCmd::SagaEvent)` receives a
//   capability-authenticated `SagaTellEnvelope` accepted by `SagaIngress` via `IntoSagaIngressEvent`.)
// - With the bound participant's `support` attached to this bus, run
//   `setup.recover_and_publish_step(&mut support, "risk_check")?;`
// - For pre-spawned actors that ALREADY called `actor.attach_saga_bus(bus.clone())?`,
//   use `setup.bus().bind_sync(&actor_ref).channel::<C>("saga", 32).bind_workflow()?`
//   (`.bind_participant(...)` / `.bind_participant_with_id(...)` validate against the contract;
//   `.bind_observer(saga_types)` is topic-only; capacity `0` returns `Err(SagaBindError::InvalidChannelCapacity)`).
//
// Low-level registration equivalents remain available (`register_workflow_contract_provider`,
// `attach_durable_terminal_resolver_for_contract`, `subscribe_workflow_step_fn`, and
// `activate_terminal_resolver_recovery_for_contract`):
setup.bus().subscribe_workflow_step_fn("open_position", "risk_check", |_event| true)?;
setup.bus().subscribe_workflow_step_fn("open_position", "create_order", |_event| true)?;
setup.activate()?;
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

With `bus.workflow::<C>()?` (`WorkflowSetup`), (1) attach the durable
resolver (`setup.attach_durable_resolver("resolver", journal)?`, holding recovery output) ->
(2) open participant stores (each distinct participant actor sharing a `shared-lmdb` v4
directory **must** pass a unique `participant_key` to
`LmdbParticipantStore::open(path, participant_key)` / `open_with_options`, namespaced under
`"{hex(participant_key)}:"`; attaching two live `SagaParticipantSupport` instances with the same
durable namespace fails closed with `Err(SagaBindError::DuplicateParticipantNamespace { .. })` on
`attach_bus` / `attach_saga_bus` / `spawn_*`) and run
`durability::recover_participant_startup_for_saga_type(&mut support, step_name, saga_type)`
or `durability::recover_participants_startup(&mut support, registrations)` with
`(step_name, saga_type)` registrations
to atomically persist expired rejections/recovery quarantines, hydrate volatile state, and collect
emitted choreography events -> (3) bind all required participants (`setup.spawn_*` returning
`SagaBoundParticipant`, or `bus.bind_*`) and publish collected startup events via
`durability::publish_recovered_participant_events(&mut support, &bus, events)`. To combine
collection and authenticated publication after binding, call
`setup.recover_and_publish_step(&mut support, step_name)` for this contract or
`durability::recover_and_publish_participant_startup(&mut support, registrations)` for a shared store.
Publication attempts all events and counts those with positive delivery. Managed recovery
checks the exact run in the resolver journal before skipping a quarantine. Forward
dependency triggers wait for activation. (4) Check the recovery result and call `setup.activate()?` (low-level
`activate_terminal_resolver_recovery_for_contract`) before admitting new `SagaStarted` events.
Shared LMDB schema v4 (backed by `shared-lmdb` / `heed 0.22 WithoutTls` and `LmdbMultiDbStore`
co-location, with dynamic `MDB_MAP_FULL` auto-growth up to 16 GiB by default, opt-in pinned sizing
via `LmdbOpenOptions::new(cap)`, `.with_max_map_size_bytes(...)`, `.with_durability(DurabilityMode)`,
and typed `LmdbConfigError` from `LmdbOpenOptions::from_env()`) supports multiple participants
(unique `participant_key` each) and multiple per-workflow
`LmdbTerminalResolverJournal::open(path, saga_type)` (and `open_with_options(path, saga_type, options)`)
handles (`"rt:{hex(saga_type)}:"` exclusively) in one LMDB directory; legacy unscoped `"r:"`
history is refused on open. Under resolver overload,
`SagaStarted` backpressure refuses new starts before journaling or fanout; `SagaBusConfig` exposes
per-bus `resolver_mailbox_capacity` and `waiter_capacity` alongside admission and retention
settings. Channel bindings automatically detect `Closed` senders and re-register once across
supervised actor restarts. Terminal authority is authenticated by internal `PublishOrigin::Resolver`
(external callers cannot forge `TERMINAL_RESOLVER_STEP` to emit ordinary terminals or bypass
pre-activation/known-run quarantine checks, and external `SagaQuarantined` for unknown or detached
runs is rejected with `Err(SagaBusPublishError::AdmissionRejected)` before fanout, resolver
ingress, or durable journaling). Route incoming events (or capability-authenticated
`SagaTellEnvelope` values) through
`SagaIngress::sync_participant(self, event).apply()` (or `sync_workflow` / `async_participant` /
`async_workflow`). Run-scoped inspection and operator reconciliation helpers include
`bus.read_durable_run_events(&ctx)` (returning `Result<Vec<TerminalResolverJournalEntry>, SagaBusQueryError>`),
`bus.evict_reconciled_quarantine(&ctx)`, `support.evict_reconciled_quarantine(saga_type, saga_id)`,
and `SagaParticipantSupport::{accepted_workflow_steps, accepted_workflow_compensations}`.
Terminal and quarantine state is durably fenced so restarts do not repeat
managed terminal ingress side effects (managed ingress fences stale or replayed terminal
side-effect hooks; arbitrary application hooks must still be idempotent); rollback is serialized in
reverse order; effect dispatch is explicit and fails closed by default; terminal retention needs
capacity/compaction maintenance (`LmdbMaintenanceConfig` background compaction with per-job
`next_due` scheduling, zero-write-txn idle maintenance probe, cursor-based `PoisonRunTracker`
index isolation, BLAKE3 long dedupe hashing, and terminal fence `bytecheck` validation, or
fail-closed foreground `compact_terminal_detail(batch_limit)`; quarantines are never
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

Integration tests are consolidated into 5 domain binaries (eliminating 34 redundant link steps):

- `lifecycle_e2e` (`tests/lifecycle_e2e.rs`): sync/async workflow E2E, parallel failure, fixtures, testkit smoke
- `bus_resolver` (`tests/bus_resolver.rs`): bus admission, backpressure, drop deadlock, resolver ownership & sequencing
- `durability_memory` (`tests/durability_memory.rs`): in-memory participant store, state, helpers, recovery
- `durability_lmdb` (`tests/durability_lmdb.rs`): `shared-lmdb` persistence, co-location, compaction & adversarial LMDB checks
- `adversarial_regressions` (`tests/adversarial_regressions.rs`): cross-subsystem QA adversarial regression suites

Commands:

- Unit + integration: `cargo test`
- Harness-enabled e2e: `cargo test --features test-harness`
- LMDB durability integration: `cargo test --features lmdb`
- Everything: `cargo test --all-features`
- Individual domain binary: `cargo test --test bus_resolver` (or `lifecycle_e2e`, `durability_memory`, `durability_lmdb`, `adversarial_regressions`)

`README.md` Rust examples (including the one above) are compiled as `ReadmeDoctests` by
`cargo test --doc --all-features` (or `cargo test --doc --features lmdb`; blocks marked `no_run`
are type-checked without executing). Library rustdoc examples are also checked by
`cargo test --doc --no-default-features`.

## Docs

- [docs/integration_guide.md](docs/integration_guide.md)
- [docs/architecture.md](docs/architecture.md)
- [docs/operations.md](docs/operations.md)
- [docs/migration.md](docs/migration.md) (breaking changes and release prerequisites)
