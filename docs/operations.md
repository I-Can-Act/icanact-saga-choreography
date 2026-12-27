# Operations: Saga Safety Contract

This library fails closed on uncertain effects; it does **not** provide exactly-once
external execution or a durable message transport. Applications must handle delivery
errors, stable idempotency keys and reconciliation. These checks are not deployment,
load, Linux/Windows or external-service certification.

## Startup order

1. Drive the typestate coordinator `let setup = bus.workflow::<Contract>()?.attach_durable_resolver("resolver", journal)?;`
   (or low-level `register_workflow_contract_provider` +
   `attach_durable_terminal_resolver_for_contract`) with a persistent
   `TerminalResolverJournal` per saga type. The resolver claims the journal before reading history
   and holds it until teardown. Other buses in this process cannot attach the same
   journal instance or physical namespace concurrently. Coordinate a single writer
   across processes at deployment. When sharing one `shared-lmdb` v4 directory across multiple workflows, open a per-type handle with
   `LmdbTerminalResolverJournal::open(path, saga_type)` (or
   `open_with_options(path, saga_type, options)`), which isolates every workflow under
   `"rt:{hex(saga_type)}:"` exclusively.
   Attachment holds recovery output.
2. Open participant stores and restore projections atomically before binding ingress.
   When sharing one `shared-lmdb` v4 directory across multiple participant actors, every distinct
   participant actor **must** pass its own unique `participant_key` to
   `LmdbParticipantStore::open(path, participant_key)` (or
   `open_with_options(path, participant_key, options)`), which namespaces participant data
   by `"{hex(participant_key)}:"` (unlike `LmdbTerminalResolverJournal::open(path, saga_type)`,
   which isolates workflows under `"rt:{hex(saga_type)}:"`). Attaching two live
   `SagaParticipantSupport` instances with the same durable namespace fails closed with
   `Err(SagaBindError::DuplicateParticipantNamespace { env_id, namespace })` on
   `attach_bus` / `attach_saga_bus` / `spawn_*`.
   With `LmdbParticipantStore` (feature `lmdb`) or a custom store, call the single-pass
   `durability::recover_participant_startup_for_saga_type(&mut support, step_name, saga_type)`
   (or `durability::recover_participants_startup(&mut support, registrations)` with
   `(step_name, saga_type)` registrations for participants sharing a store)
   to atomically persist expired `StepExecutionFailed(false)` rejections and recovery
   quarantines, hydrate accepted work, confirmed completed projections, recorded unstarted
   undo requests and current-run fences, and collect the recovered choreography events
   (`StepCompleted`, `StepFailed`, `StepAccepted`, `CompensationAccepted`,
   `CompensationCompleted`, `CompensationFailed`, `SagaQuarantined`, `CompensationRequested`)
   to publish to the bus in step 3.
   One run with missing undo state never blocks the rest of the store: recovery reports
   that run as `SagaQuarantined` and continues visiting every run. A `FailStep` deadline
   with `requires_compensation=false` that passed during downtime is recorded before its
   `StepFailed` is returned and before volatile hydration runs; if it cannot be recorded,
   recovery returns `PersistRecovery` and nothing is reported.
   Applications remain responsible for their business projections and reconciliation;
   opening stores is not permission to replay unresolved business effects.
3. Bind every required participant through the fluent `setup.spawn_sync` / `setup.spawn_async`
   (returning `#[must_use] SagaBoundParticipant`) or `bus.bind_sync` / `bus.bind_async`
   builders (`bind_workflow`, or
   `bind_participant(step_name, depends_on, saga_types)` / `bind_participant_with_id(...)`,
   or `subscribe_workflow_step_with_contract_fn`; `.tell(...)` delivers capability-checked
   `SagaTellEnvelope` values accepted by `SagaIngress` via `IntoSagaIngressEvent`; channel
   forwarders auto-reconnect once on `Closed` across supervised actor restarts; channel capacity
   `0` is rejected with `SagaBindError::InvalidChannelCapacity`, and `bind_observer(saga_types)`
   subscribes topic-only observers).
   Publish collected startup events through the internal recovery path using
   `durability::publish_recovered_participant_events(&mut support, &bus, events)`.
   With support attached to this bus and participants bound, you can combine collection
   and publication with `setup.recover_and_publish_step(&mut support, step_name)` or,
   for a shared store, `durability::recover_and_publish_participant_startup(&mut support, registrations)`.
   Publication attempts every event and returns the first error. The count includes
   events accepted into an ordered buffer and excludes ignored events. Managed recovery
   skips an unresolved quarantine only when the exact resolver journal proves it
   durable. The participant delivery marker alone can survive an interrupted send.
   If reading that proof fails, keep the workflow inactive and rerun recovery after
   restoring journal access. Standalone subscribers retain delivery-marker deduplication.
   The unactivated resolver journals published startup events and holds derived outputs
   (produced by ingestion **and** the watchdog) and known-run quarantine waiter replies
   until step 4, resolving them at activation without republishing the ingress event or
   appending it again just to notify a waiter.
4. Check the recovery result. Call `setup.activate()?` (low-level
   `activate_terminal_resolver_recovery_for_contract`) only after binding is live
   and recovery has succeeded.
   Activation evaluates held outcomes and deadlines before releasing eligible
   dependency triggers and outstanding undo requests. A recovered request
   supplies evidence to the managed resolver. Only the current, unstarted
   rollback owner receives a request at activation. The resolver reuses a
   journaled request even if the owner lost its inbox before recording receipt.
   An open undo intent without a confirmed result or live acceptance requires
   reconciliation. An accepted undo waits for its existing execution. A proven
   completion can resend its acknowledgement without repeating business undo.
   A delivery count during recovery does not guarantee that
   any business work will be triggered. Keep all required subscribers bound
   through activation and monitor shortfalls and quarantine outcomes. Only then admit new `SagaStarted` events.

Unreadable durable history blocks resolver attachment; starts before recovery activation
are rejected before fanout. Admission indexes retained history once, then strictly records
and reserves each durable start before fanout. Ephemeral resolvers serialize live starts
but cannot retain fences across process restart. Required-delivery shortfalls, including partial start fanout, quarantine because
an effect owner may already have received the event. Always handle `publish_strict`
and participant-support publication errors; do not treat best-effort publish statistics
as a delivery guarantee. Shut down application actor handles before releasing stores.
Dropping the last public bus initiates shutdown of its resolver runtimes. Observe actual
bus-owned resource release with the completion waiter described below before closing stores.

### Admission and delivery

A bound step has one owner per saga type. Extra listeners should use observer
subscriptions. For a managed workflow, publish progress with the exact admitted
run context. Strict publication reports an admission error for an unknown run
or a failed lookup. A stale replay can return zero deliveries. A delayed `StepStarted` for a fenced
run returns an admission error so managed ingress stops before execution. Evidence that
changes the assessment of a closed run goes to the resolver without triggering
participant work. Missing start detail is expected for compacted closed runs.
An unresolved run with no retained start is isolated and quarantined at activation.

For a workflow with a declared graph, success requires completed paths from
the start steps to the winning steps. An early result can still supply rollback
evidence. If it would trigger more work, the resolver holds its payload until
its prerequisites arrive. The resolver also decides whether to release new
triggers queued behind a step failure. In both cases, strict publication can
report a single resolver delivery. Check the eventual terminal outcome for
delivery shortfalls. A ready live path still reports owner shortfalls inline.
Keep subscriber callbacks nonblocking since a deferred trigger may be released
on the resolver worker.

Once a step fails, including through an accepted-step deadline, a later
completion for that step cannot trigger a dependent. This also applies after
reopen. A viable alternative branch can still finish the workflow. The resolver
receives contradictory results so it can account for possible effects.

Rollback and accepted quarantine stop new forward work immediately. A queued
quarantine blocks both the affected run and later runs of the same ID before
the journal confirms it or a waiter receives a reply. Late forward results still reach the resolver so it can track any
additional compensation. Already executing external operations still require
idempotency and reconciliation.

Managed ingress claims a step for its exact run before writing intent and
checks its permission again after `StepStarted` callbacks. When another
branch has already settled an AnyOf or quorum run, a delayed branch skips
execution. If settlement races the local intent, the participant records
non-execution and the terminal together. Ambiguous storage or delivery
failures still require quarantine.

Managed participants check the run again between preparing a declared effect
and calling `dispatch_effect`. If the handoff is refused, the prepared data is
retained for reconciliation. A queued undo also needs permission from the
resolver for that exact run and step, including after local intent persistence.
These checks cannot cancel calls that have already begun.

For a replacement, stop new traffic and drain the old actor, then unsubscribe
and release its store. Reopen the same environment and `participant_key`,
recover participant state, bind the replacement and publish recovery events
before resuming traffic. A fresh store cannot prove the old owner's work.
A repeated managed trigger with a resolver claim but no matching participant
proof quarantines the run for reconciliation. Keep the same external
idempotency keys across the handoff.

`RequiredPathDeliveryShortfall` counts only workflow owners at the end of
participant fanout. The terminal reason and strict error share this snapshot.
Neither observers nor subsequent resolver delivery change it. Successful
`PublishStats` still include other deliveries. Read the criteria, missing
receipts and workflow dependencies together.

Run eviction and activation from outside resolver callbacks. A call that would
wait on a resolver returns `BlockingResolverOperation` before enqueue. Finished
activation remains idempotent.

## Detaching a resolver

`SagaChoreographyBus::detach_terminal_resolver(saga_type)` is the supported removal
path for an attached resolver: it unsubscribes the resolver and stops its actor and
watchdog, returning `false` when none was attached. `bus.unsubscribe(resolver_sub)`
also routes through `detach_terminal_resolver` so unsubscribing a resolver subscription
never leaves an orphaned resolver actor or dangling gate. In-flight sagas of
that type lose terminal resolution and their waiters are not resolved by the detach.
A later attach for the same type starts fresh. New saga starts for the type fail
closed while detached, until a replacement resolver is attached and, for durable
resolvers, recovery is activated.

## Run identity and retained evidence

- A run is `(saga_type, saga_id, saga_started_at_millis)`. Keep this identity unchanged
  on redelivery. Reusing an ID for a genuinely new run requires a strictly later start
  and ordinary resolution of all previous identified work. An active owner cannot be
  replaced; an unresolved quarantine cannot be automatically reused.
- The participant journal, not a bounded in-memory latch, is authoritative. Terminal
  tombstones, dedupe markers and quarantine/accepted metadata are not automatically
  pruned. Reconstructed participants reject terminal and stale replays.
- The first ordinary terminal outcome is retained. Quarantine never downgrades and all
  quarantine history remains available. `SagaCompleted` and `SagaFailed` are different
  phases: after **success** (for example AnyOf/Quorum siblings or trailing steps) a later
  compensable or accepted effect keeps the successful business effect and does **not**
  by itself manufacture quarantine, even from compacted/reopened success history. After
  rollback or `SagaFailed`, a late effect escalates to quarantine, and unresolved
  older-run uncertainty still fences a successor, including one already ordinarily
  resolved whose volatile resolver state or compacted detail is gone. Recovery uses
  actual retained quarantine rows to propagate this fence, not gapped business detail;
  propagation output remains held until activation.
- Managed intent is durable before execution/undo. A changed delivery trace cannot
  reopen a durably started step, even with cleared volatile caches; uncertain replay
  quarantines for reconciliation. Keep the entire original context on redelivery.
  A failed result write cannot publish success.
  `ParticipantReconciliationEvidence` retains typed output and compensation bytes when
  the normal result append fails. Those bytes do not enter public quarantine reasons.
  If the store rejects this evidence too, reconciliation must use application/external
  records; logs are not a transactional substitute. Do not automatically replay it.
- Execution-bearing legacy journals without run identity require reconciliation, not
  guessed identity or automatic resume. Registration-only legacy history may admit
  its first identified run. Previous archive tags are preserved; appended run,
  terminal and reconciliation variants require upgraded readers. Coordinate readers
  and writers; do not roll an old binary back onto new records without a compatibility plan.

## Ordered rollback and timeouts

The resolver requests one undo at a time. Dependents go before prerequisites,
even across intermediate steps without undo data. For an AnyOf dependency the
journal does not identify the winning input, so the resolver protects all
possible prerequisites. Among eligible steps the latest confirmed effect goes
first. An acceptance with undo data reserves an obligation. Its first completion
updates its position. Duplicate results leave the order unchanged.

Only the outstanding owner can start, accept or complete undo. Its completion
releases the next owner. A queued step reporting undo progress early causes
`SagaQuarantined`. Reconcile the reported work before taking further action.
The same applies if a newly discovered dependent effect requires a prerequisite
whose undo was already issued, or a recorded request conflicts with the owner
computed during replay. For legacy multi-step requests only the first recipient
can act. Each remaining recipient needs a separate request.

A step failure does not decide the saga while other forward work can still settle. The
resolver waits for steps that started, were accepted without undo data, or received their
last missing trigger before the decisive failure. Their later completions provide
evidence for rollback and cannot trigger new dependent steps. The resolver then
undoes every effect and publishes `SagaFailed` with the
**first** authorized failure. No later success can complete the saga. The wait is bounded
by the existing step, stalled and overall timeouts: at expiry, known effects are undone
first and a step that still has no result quarantines. An accepted step that already has
undo data is undone without waiting. A failure can therefore take as long to report as the
slowest running sibling.

The transport gives no order between publishers, so the bus takes a ticket for each event
before its fanout and hands every run's events to the resolver in ticket order. A slow
observer delays that run's resolver events but cannot change the undo order.

Rollback absorbs forward success. Late compensable effects join its queue or quarantine;
an effect materialising after its undo/ordinary failure escalates to quarantine. Failed
undo, including definitive final undo failure, keeps the unreversed effect quarantined.
Forward overall/stalled expiry starts rollback when effects exist, with renewed rollback
budgets. Started-unresolved or accepted forward work remains uncertain: known effects are
undone first, then remaining uncertainty quarantines. Expiry with unresolved undo likewise
quarantines. Participant recovery distinguishes idle admission and healthy accepted deadlines
from open execution/undo intent or an unconfirmed result. Uncertainty quarantines at any age,
using its original run identity; idle/confirmed work is not quarantined merely by elapsed
age.
Unidentified execution blocks recovery rather than inventing an outcome.

An accepted deadline does not physically cancel remote work. `FailStep` with
`requires_compensation=false` (and `actor.accepted_step(saga_type, saga_id, exec_id).fail(...)`) is an
**explicit safe/no-undo remote contract**: the application asserts that the remote side
rejected the work or that any late effect is harmless. It is not physical cancellation.
An authoritative durable `StepExecutionFailed(false)` then closes the accepted forward
work. `ParticipantRunEvidence.forward_definitively_rejected` is default-false, derived
from exact-run accepted metadata and that disposition—not missing rows or cancellation.
Potential compensation bytes carried by acceptance are metadata, not a materialized effect.
During rollback, an unrequested potential queue entry can be removed; a real completed
effect or already-requested/accepted undo cannot. An owned request for proven no-effect
rejection still needs one strict exact-run `CompensationCompleted` append before its
acknowledgement, but invokes no business undo. Failed persistence quarantines, calls the
quarantine hook and sends no acknowledgement. Duplicate/cold requests and startup may
resend only a proved completion, never repeat physical undo. Completion hooks describe
logical obligation completion, including this proved no-op, not necessarily physical work.
Real results/proofs, any compensation-requiring failure, open/real undo, new forward
intent/acceptance, reconciliation or quarantine invalidate rejection. An owned request
alone does not: it remains owed until completion. A stale local `Completed` or accepted
`Executing` cache cannot authorize undo over exact-run durable rejection. The managed
helper reads strict evidence after recording the owned request, before using that cache;
an evidence-read error quarantines with no business undo or acknowledgement.
Any `StepExecutionFailed(true)` retains
undo and invalidates earlier undo completion even without pending accepted metadata. An unrelated
`SagaFailed` never closes unresolved accepted work, and a genuinely late result after an
authoritative failure becomes original-run reconciliation evidence (quarantine). Genuinely
unknown remote work, or a policy that cannot make late effects safe, must use compensation
or `QuarantineSaga` and reconciliation.

A published `SagaFailed` reply is a statement of the resolver's current evidence, not a
promise that no work is running: it may be **superseded** by `SagaQuarantined` when
genuinely later evidence arrives (late effect, uncertain result). Waiters keep the first
ordinary outcome until quarantine dominates it. Managed attached-bus ingress records
durable intent and then publishes `StepStarted` strictly **before** business execution; a
publication failure prevents execution. Observer/hook callback timing may still follow
actor borrowing, and hooks stay application-idempotent. With an attached bus, an
explicit helper emit sink observes an already-published `StepStarted`; it must not
forward that buffered start to the bus again. Managed wrappers skip the duplicate
publication while preserving observer hooks. Raw/custom participants that
publish `StepStarted` only after running do not provide this visibility.

**Irreversible declared effects.** `StepCompleted` carries `has_declared_effect: bool`.
A `CompletedWithEffect` step with `compensation_available == false` is irreversible once
dispatch is declared. The resolver tracks these steps directly; on any later failure or
rollback, compensable peers are undone first and the resolver emits `SagaQuarantined`
instead of `SagaFailed`. The library never invents compensation.

## Declared effect hooks

`CompletedWithEffect` uses `dispatch_effect` on `SagaParticipant`, `AsyncSagaParticipant`,
`SagaWorkflowParticipant`, or `AsyncSagaWorkflowParticipant`. It receives an
`EffectDispatchRequest`; success requires `EffectDispatchOutcome::Durable { receipt }`.
The async participant and async workflow hooks return futures.
The default returns `EffectDispatchError::Unsupported`; unsupported or failed dispatch
quarantines and never publishes step success. Compensation metadata is persisted before
dispatch. Plain `Completed` does not require a hook; arbitrary effects inside
`execute_step` are still application-owned. Plain `Completed` (and accepted completion)
persists the full business result with a **single strict proof append** (tag 15) before
publication. A declared effect keeps two stages: result/compensation before dispatch, then
the proof only after durable handoff; a crash in that window is genuinely uncertain
and quarantines rather than becoming automatically confirmed. Old raw results are not
silently promoted to confirmed proof.

Implement durable outbox/idempotency semantics in the hook. After successful dispatch,
`ParticipantForwardOutcomeRecorded` (tag 15) retains the returned receipt along with the original
completion context, input, output and compensation data, strictly before publication. If
tag-15 persistence fails after `dispatch_effect` succeeded, tag 17
`ParticipantEffectReconciliationEvidence` preserves the declared `effect` and `receipt`
(in addition to the typed reconciliation evidence) for out-of-band reconciliation. It is
a local confirmation record, **not** a library-managed external outbox. Persist application
receipts at handoff and reconcile the crash window before local confirmation. Accepted
execution IDs must remain stable within a run and distinguish different runs; a callback ID
that names multiple retained runs requires explicit application reconciliation. Panic
quarantine does not establish whether an external effect happened.

## Observing bus-owned resource release

Last-owner drop moves bus lifecycle shutdown off scheduler workers onto a dedicated
`saga-bus-cleanup` thread (falling back to inline cleanup when the thread cannot be
spawned): resolver subscriptions are unsubscribed, resolver/state actors are shut
down, and pending terminal waiters are answered with an error. That drain is
asynchronous, so obtain `SagaBusReleaseWaiter` with
`SagaChoreographyBus::release_waiter()` before dropping the last public owner; call
`wait_timeout(Duration) -> bool` **off-actor and off-callback**:

```rust,ignore
let released = bus.release_waiter();
// Stop/shut down application-owned actors and drop every public bus clone first.
drop(bus);
if !released.wait_timeout(std::time::Duration::from_secs(5)) {
    return Err("bus resources are not yet released".into());
}
// Drop all application-owned journal clones before actually closing/reopening stores.
```

True means the last public owner and actual bus-owned actor/gate/subscriber resources
have been destroyed and bus-held backend references released—not merely that shutdown
was requested. Drop guards notify after their owning fields are destroyed. The waiter
retains only completion coordination, not public lifecycle, actors or journals. Timeout
is not permission to reopen. It neither shuts down work nor resolves a saga or physically
cancels external execution or flushes pending live-only quarantine fences. Waiting
inside a runtime callback can deadlock the drain;
application-owned actors, journal clones, callback jobs and remote work remain the
application's responsibility.

## Capacity and maintenance

- Shared LMDB schema is **v4** (backed by `shared-lmdb` / `heed 0.22 WithoutTls` and
  `LmdbMultiDbStore` co-location; 4 internal reserved DBs leave 12 user DB slots within
  16 total); opening an unversioned, v1, v2, v3, or split `journal`/`dedupe` layout fails
  closed without modifying it.
- Both `LmdbParticipantStore::open` and `LmdbTerminalResolverJournal::open` accept explicit
  `LmdbOpenOptions` via `open_with_options` with `map_size_bytes`, optional
  `max_map_size_bytes`, optional `max_readers` (`>= 8`), `durability: DurabilityMode`, and
  optional `LmdbMaintenanceConfig { compact_interval, runs_per_batch }`.
  `LmdbOpenOptions::default()` opens at `1 GiB` with dynamic `MDB_MAP_FULL` auto-growth up
  to `16 GiB` (doubling on `MDB_MAP_FULL`, remapping on `MDB_MAP_RESIZED`);
  `LmdbOpenOptions::new(cap)` pins a fixed map size unless `.with_max_map_size_bytes(...)`
  is called. `LmdbOpenOptions::from_env()` returns `Result<Self, LmdbConfigError>` and
  reads `SAGA_LMDB_MAP_SIZE_BYTES` (pinning the map size when explicitly set; defaulting
  to `1 GiB` initial / `16 GiB` max auto-growth when unset) and optional
  `SAGA_LMDB_MAX_READERS`. Map sizes are validated to be `>= max(8192, OS page size)` and a
  multiple of OS page size; `env.clear_stale_readers()` runs when opening an environment.
  `open()` reuses an already-open environment on the same canonical path regardless of the
  initial opener's map size, while conflicting explicit `open_with_options` calls fail
  with a clear error (and `map_size == 0` is rejected). Monitor retained disk usage and
  auto-resize events (`lmdb_map_auto_resized`).
- `SagaBusConfig` (`SagaChoreographyBus::with_config`) keeps its fields private behind
  getters and `with_*` builders, providing typed per-bus settings instead of process-global
  `OnceLock` reads. `SagaBusConfig::from_env()` reads:
  - `SAGA_ADMISSION_CAPACITY` (default `262,144` resident IDs and full runs per resolver)
  - `SAGA_TERMINAL_RETENTION_LIMIT` (default `1,024`)
  - `SAGA_TERMINAL_WATCHDOG_TICK_MS` (default `100` ms)
  - `SAGA_TERMINAL_LATCH_RETENTION` (default `16,384` on `SagaBusConfig` vs `4,096` on standalone `TerminalResolver`)
  - `SAGA_WAITER_TTL_MS` (default `300,000` ms)
  - `SAGA_RESOLVER_MAILBOX_CAPACITY` (default `16,384`, `resolver_mailbox_capacity`)
  - `SAGA_WAITER_CAPACITY` (default `262,144`, `waiter_capacity`)
  Waiters receive typed `SagaTerminalReplyResult` (`SagaReplyToResult` alias) =
  `Result<SagaTerminalReply, SagaReplyError>` values.
  Participant volatile latch retention defaults to `4,096` and reads
  `SAGA_PARTICIPANT_TERMINAL_LATCH_RETENTION`.
- Multiple workflows and participants can share one `shared-lmdb` directory: every distinct
  participant actor **must** pass its own unique `participant_key` to
  `LmdbParticipantStore::open(path, participant_key)` (or `open_with_options`), which
  namespaces rows by `"{hex(participant_key)}:{saga_id:020}:{hex(saga_type)}:{start:020}:"`
  (attaching two live `SagaParticipantSupport` instances with the same durable namespace
  fails closed with `Err(SagaBindError::DuplicateParticipantNamespace { env_id, namespace })`),
  while `LmdbTerminalResolverJournal::open(path, saga_type)` isolates each workflow under
  `"rt:{hex(saga_type)}:"` exclusively. Opening a directory containing legacy unscoped
  `"r:"` resolver history is refused fail-closed to prevent split-brain.
- LMDB dedupe keys keep short markers hex-encoded within LMDB's 511-byte key limit and
  hash longer markers (`run.len() + marker.len() * 2 > 511`, ~200B+ markers up to
  `MAX_DEDUPE_KEY_BYTES` = 4 KiB) with `"h:"` + **BLAKE3** base64url.
- LMDB environments are path-keyed within the process via `shared-lmdb`. Crate-owned
  participant journal/dedupe and resolver-journal handles for the same path share one
  environment registration: the environment is prepared for closing only when the **last**
  same-path crate handle drops, and dropping one of several openers preserves the
  others. Before reopening a path, drop every same-path handle (and observe bus-owned
  release as above). Environments opened outside `shared-lmdb` on the same path are not
  counted by the crate's registry.
- Each attached terminal resolver ingests through a bounded mailbox configured by
  `SagaBusConfig::resolver_mailbox_capacity` (`SAGA_RESOLVER_MAILBOX_CAPACITY`, default
  `16,384` events).
  `SagaStarted` overload backpressure (`1,024` ephemeral / `256` durable pending resolver
  backlog) refuses new starts before journaling or fanout, and authoritative resolver
  terminal outputs are persisted before waking terminal waiters. Ordinary terminal events
  are identified by internal `PublishOrigin::Resolver`; external callers cannot use
  `TERMINAL_RESOLVER_STEP` to emit ordinary terminals or skip pre-activation/known-run
  quarantine checks, and external `SagaQuarantined` for unknown or detached runs is
  rejected with `Err(SagaBusPublishError::AdmissionRejected)` before fanout, resolver
  ingress, or durable journaling. An event the saturated resolver cannot accept is
  reported as **not delivered**, so required-path shortfall handling and `publish_strict`
  errors surface it instead of counting phantom delivery.
- `TerminalResolverJournal::compact_terminal_detail(batch_limit)` caps at 256 runs and
  256 detail deletions per write transaction and returns the number of runs changed.
  `TerminalResolverJournal::append_batch(&[SagaChoreographyEvent])` commits an event
  and its derived terminal row atomically in one transaction.
  LMDB removes obsolete detail of ordinarily resolved runs but keeps their terminal
  fences and monotonic sequence. Every unresolved **or quarantined** run keeps all
  still-retained evidence, even with contradictory ordinary terminals. Detail may already
  have been compacted before a failed run later quarantines. Restoration first computes
  final full-run phase: ordinary closed detail never drives live work/success; closed
  quarantine retains actual quarantine rows for fencing and admitted-successor propagation,
  not fresh outputs from gapped detail. Failed runs keep known compensable-completion/
  acceptance fingerprints, distinguishing harmless replay from new uncertainty after
  compaction/reopen. Foreground compaction fails closed on corrupt rows; custom journals
  must implement atomic `append_batch`, compaction and pruning. A failed batch must
  leave rows, sequence allocation and the run high water unchanged.
- In-process admission caches (runs, completions, accepted fingerprints) are bounded and
  miss to bounded durable point/range lookups instead of scanning all history. An
  ephemeral resolver cannot forget replay fences, so at capacity it **refuses new
  admission** explicitly rather than silently evicting; size it or use a durable
  journal. `SAGA_ADMISSION_CAPACITY` defaults to 262,144 resident IDs **and full runs**
  per resolver, with a fingerprint budget of four times that value. Reusing one ID
  does not skip the run budget. Active fingerprint overflow quarantines visibly;
  unresolved recovery above capacity refuses attach. A bounded per-ID miss that cannot
  fit refuses admission rather than retaining a partial history. Custom journals
  must implement `read_saga_for_type_bounded`; no global-read fallback is used. Attach streams
  only unresolved/quarantined runs, then reads the full history of those IDs.
  Durable starts still fsync under per-type admission serialization; that cost protects
  admission authority and is not removable without replacing the fence.
  Reloadable ordinary terminals, including failed-run fingerprints, can be reclaimed
  before live fingerprint admission while every run of the current ID stays protected.
  A small bounded fingerprint reserve (`min(budget / 4, 64)`) reduces avoidable pressure;
  genuinely active/quarantined ownership is not evictable. Temporary durable capacity
  refusal can recover only after real room returns and a complete bounded per-ID reload
  merges all history in place, preserving prejournaled flags. Remaining oversize/read
  errors still refuse; ephemeral overflow and unrepresented/unpersisted uncertainty may
  remain conservatively sticky. Free space, a fresh timestamp or restart is not reconciliation.
- Compaction does not bound permanent fence count. Storage has irreducible per-run
  replay-fence cost; capacity exhaustion is an error, never permission to forget IDs.
  `LmdbParticipantStore` (and `LmdbTerminalResolverJournal`) support **background detail
  compaction** configured via `LmdbOpenOptions::with_maintenance(LmdbMaintenanceConfig::new(compact_interval, runs_per_batch))`:
  a shared per-environment maintenance coordinator thread schedules jobs using per-job
  `next_due` deadlines, runs a zero-write-txn idle maintenance probe (opening a cheap
  `read_txn` before acquiring LMDB's exclusive `write_txn`), compacts resolved detail in
  bounded batches, validates terminal fences with rkyv `bytecheck`, and isolates
  corrupt or **unreadable runs** and corrupt `~detail:` index entries in a
  bounded cursor-based `UnreadableRunTracker` (1,024-run skip set; logging once at `warn`,
  leaving the unreadable row untouched, continuing to compact healthy runs behind it without
  FIFO starvation, and retrying after 16 idle ticks at `debug`). By
  contrast, foreground `ParticipantStore::compact_terminal_detail(batch_limit)` and
  `TerminalResolverJournal::compact_terminal_detail(batch_limit)` are **fail-closed**
  and return `Err(...)` immediately on a corrupt run. Compaction holds back the
  `ParticipantRunRecorded` header until the final batch so multi-batch compaction never
  orphans execution rows. Alert on storage errors,
  quarantine growth and held recovery output before capacity is exhausted. Active and
  quarantined resident ownership, ephemeral lifetime fences, per-ID histories,
  and retained failed fingerprints all have irreducible costs; no hard limit guarantees
  every workload fits. Cache recovery is not a safe-clear API.
- A resolver write failure latches live quarantine before publication/loopback; restored
  storage cannot downgrade it to success. Exact-run fences are tracked as pending versus
  proven durable (successful append or validated journal row). After activation, each
  watchdog tick retries up to eight pending fences, rotating past append errors,
  independently of ordinary/accepted deadline expiry and without another evidence event.
  The ledger holds each run once: every resident unproven fence stays pending, non-resident
  ones only up to `max_ids`, beyond which admission latches overflow;
  unrepresented/sticky uncertainty is not invented into a retryable owner. Before later
  evidence, a pending fence is persisted first. A proven durable fence, including one
  restored from history, is not synthetically re-appended per late event or tick.
  Retry is not an instantaneous durability guarantee or shutdown flush: until append
  actually succeeds, crash/release/reopen may lose live-only uncertainty. Confirm retained
  journal evidence and preserve application/external records; reconcile before restart/
  admission when persistence is unproved. An emitted quarantine or log is not a receipt.
- `prune_saga_for_type_strict` and `ParticipantStore::prune_for_saga_type` are destructive
  administrative primitives: they remove replay protection and are **not** routine terminal
  cleanup. Do not use them to unblock a saga or replace safe compaction.

## Application hooks and restart

The library does not promise that arbitrary application hooks run exactly once across a
restart. Terminal side-effect hooks and effect hooks **must be idempotent**. Managed
ingress fences duplicate/stale ordinary terminal callbacks for its supported saga types;
quarantine notifications and arbitrary non-terminal/foreign application callbacks still
require idempotence. A confirmed forward outcome (`ParticipantForwardOutcomeRecorded`,
tag 15) is persisted by `SagaStateExt::record_forward_outcome_strict` before success.
`participant_run_evidence_strict` separates it from an unconfirmed raw result; the stored
`ParticipantForwardOutcome::completion_event()` is resent without re-execution.
A confirmed AnyOf branch (including a receipted dispatch) is already fired, not uncertain.
For AllOf, tag 16 `ParticipantDependencyCompletedRecorded { context, recorded_at_millis }`
retains run-scoped dependency observations; a relevant dependency completion is
recorded strictly (`record_dependency_completion_strict`) before it is marked seen, and
`completed_dependency_steps_strict` restores them on restart for the exact type/ID/start.
A storage failure is a visible quarantine, never effect execution. Dependency-only history
is idle, not unknown executed work.
A cold undo request hydrates retained compensation; a proved completed undo whose
acknowledgement was lost resends only `CompensationCompleted` at startup (no new request or
physical undo; ambiguous or terminally resolved history is not resent). Missing confirmation is not automatic success.

`actor.accepted_step(saga_type, saga_id, exec_id).complete(...)` (and `.complete_and_publish(...)`) may return `SagaQuarantined` for late identified
completion, including after cold restart. Construct accepted-step policies via
`AcceptedStepPolicy::try_new(idle_timeout, hard_timeout, timeout_outcome)` (encapsulated
fields with getters; validation errors use `AcceptedStepPolicyError`, re-exported at the
crate root and `prelude`). If `.complete_and_publish(...)` commits durably
but bus publication fails, it returns `Err(AcceptedStepError::PublishFailed { saga_id, execution_id, event, source })`
carrying the event to retry (`source: SagaSupportPublishError`, also re-exported at the
crate root and `prelude`); storage failures return `AcceptedStepError::Durability`
preserving `#[source] Option<JournalError>`. Publish the returned event, not only
`StepCompleted`; typed reconciliation evidence retains the late output/compensation under
its original run without contaminating a successor. Result-write errors retain evidence
and quarantine where storage permits; they do not authorize another external execution.
Use `register_terminal_reply_for_run` and `take_terminal_outcome_for_run` with the full
context. A quarantine for an owned run resolves its exact-run waiter. Only
the resolver can issue ordinary completion or failure. Waiters for another
type or start time remain independent, even when the saga ID matches.

## Upgrading from the baseline

Baseline archive writers record no run identity. **Drain every in-flight saga** (started,
accepted, compensating or unresolved) and verify ordinary resolution before upgrading;
unconfirmed or unidentified legacy history blocks store open, and there is no repair API.
Never prune or fabricate identity to unblock an old store; preserve it (see below).

## Release and migration

The production-safety change set contains breaking changes (exhaustive enums, appended
archive tags, fail-closed default effect hook, legacy-identity reconciliation). The
crate version in `Cargo.toml` is bumped to `0.2.0` for the remediated contract (see
[migration.md](migration.md)).

## Administrative reconciliation

There is no built-in “clear quarantine and safely retry” API. Stop starts for the affected
identity; retain/export journal, dedupe and external receipts (using run-scoped
`bus.read_durable_run_events(&ctx)` to inspect retained resolver journal entries for an
exact run, returning `Result<Vec<TerminalResolverJournalEntry>, SagaBusQueryError>`); query
every possibly-run operation; reconcile forward/undo outcomes out of band and record an
audited application resolution. After out-of-band reconciliation:
- On a live bus, `bus.evict_reconciled_quarantine(&ctx)` evicts the reconciled quarantine
  for that exact run from the attached `TerminalResolver`, `AdmissionIndex`,
  `QuarantineLedger`, and `BusState.terminals` so operator-reconciled runs do not permanently consume
  `max_ids`. On a durable resolver a quarantine that is not yet journaled is persisted first;
  if that append fails, the call returns an error and evicts nothing, so retry it once the
  journal is healthy.
- On a **standalone** `TerminalResolver`, `evict_reconciled_quarantine(saga_id)` removes
  only the volatile reconciled quarantined entry while leaving active and ordinary-terminal
  runs untouched.
- On participants, `SagaParticipantSupport::evict_reconciled_quarantine(saga_type, saga_id)` /
  `SagaStateExt::evict_reconciled_quarantine` evict the reconciled volatile quarantine entry
  while keeping durable replay fences intact.
Preserve a durable replacement replay fence before any deliberate archival
or deletion. An operator cannot turn uncertain work into safe replay merely by changing
a timestamp or pruning a journal. Prefer a separately identified, reconciled new business
operation with a **new saga ID** rather than erasing the old quarantine. There is no
built-in replacement-fence or legacy-row repair API: replacement fencing/reconciliation
is application-owned and audited (see [migration.md](migration.md)). Keep blocked legacy
stores/evidence intact; do not hand-edit or prune them to force a participant open.

External idempotency keys should include saga type, **saga ID**, original start time,
participant/step, forward-versus-undo direction, and a stable effect/execution identifier.
Never use delivery timestamp, attempt number or a fresh random value. Compensation must
itself be idempotent and safe when the forward effect never happened. Reconcile an unknown
in-flight result before retrying or compensating.

## Checklist

- [ ] Persistent stores and capacity alerts; upgraded archive readers
- [ ] Attach -> restore/bind -> activate -> new starts
- [ ] Strict publication errors observed; no automatic evidence pruning
- [ ] Declared effect hooks, stable external keys and application receipt storage
- [ ] Quarantine/reconciliation procedure; safe resolver maintenance
