/// Delegates the listed `TerminalResolverJournal` methods to a wrapped journal,
/// so test journals spell out only the behavior they change.
#[cfg(test)]
macro_rules! delegate_journal {
    ($field:tt: $($method:ident),+ $(,)?) => {
        $(delegate_journal!(@method $field $method);)+
    };
    (@method $field:tt append) => {
        fn append(&self, event: SagaChoreographyEvent) -> Result<u64, crate::TerminalResolverJournalError> {
            self.$field.append(event)
        }
    };
    (@method $field:tt append_batch) => {
        fn append_batch(
            &self,
            events: &[SagaChoreographyEvent],
        ) -> Result<Vec<u64>, crate::TerminalResolverJournalError> {
            self.$field.append_batch(events)
        }
    };
    (@method $field:tt read_all) => {
        fn read_all(&self) -> Result<Vec<crate::TerminalResolverJournalEntry>, crate::TerminalResolverJournalError> {
            self.$field.read_all()
        }
    };
    (@method $field:tt max_run_start_millis) => {
        fn max_run_start_millis(&self) -> Result<u64, crate::TerminalResolverJournalError> {
            self.$field.max_run_start_millis()
        }
    };
    (@method $field:tt read_saga_for_type_bounded) => {
        fn read_saga_for_type_bounded(
            &self,
            saga_type: &str,
            saga_id: SagaId,
            max_entries: usize,
        ) -> Result<Vec<crate::TerminalResolverJournalEntry>, crate::TerminalResolverJournalError> {
            self.$field
                .read_saga_for_type_bounded(saga_type, saga_id, max_entries)
        }
    };
    (@method $field:tt visit_unresolved_runs_for_saga_type) => {
        fn visit_unresolved_runs_for_saga_type(
            &self,
            saga_type: &str,
            visitor: &mut dyn FnMut(
                &crate::TerminalResolverJournalEntry,
            ) -> Result<(), crate::TerminalResolverJournalError>,
        ) -> Result<(), crate::TerminalResolverJournalError> {
            self.$field
                .visit_unresolved_runs_for_saga_type(saga_type, visitor)
        }
    };
    (@method $field:tt maintenance) => {
        fn compact_terminal_detail(
            &self,
            batch_limit: usize,
        ) -> Result<usize, crate::TerminalResolverJournalError> {
            self.$field.compact_terminal_detail(batch_limit)
        }
        fn prune_resolved_before(
            &self,
            cutoff_millis: u64,
            batch_limit: usize,
        ) -> Result<usize, crate::TerminalResolverJournalError> {
            self.$field.prune_resolved_before(cutoff_millis, batch_limit)
        }
        fn storage_namespace_id(&self) -> Option<(Box<str>, Box<str>)> {
            self.$field.storage_namespace_id()
        }
    };
}

#[cfg(test)]
#[allow(clippy::module_inception)]
mod tests {
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, mpsc};
    use std::thread;
    use std::time::{Duration, Instant};

    use icanact_core::local_sync;

    use crate::{
        AcceptedStepTimeoutOutcome, DependencySpec, FailureAuthority,
        InMemoryTerminalResolverJournal, SagaChoreographyEvent, SagaContext, SagaId,
        SagaReplyToResult, SagaTerminalOutcome, SagaWorkflowContract, SagaWorkflowStepContract,
        StepExecutionId, SuccessCriteria, TERMINAL_RESOLVER_STEP, TerminalPolicy,
        TerminalResolverJournal, TerminalResolverJournalError,
    };

    use super::super::{
        DEFAULT_TERMINAL_RETENTION_LIMIT, PublishOrigin, SagaBusConfig, SagaBusPublishError,
        SagaChoreographyBus,
    };
    use crate::events::SagaReplyError;

    fn register_run_waiter(
        bus: &SagaChoreographyBus,
        context: &SagaContext,
    ) -> mpsc::Receiver<Result<SagaReplyToResult, String>> {
        let (registered_tx, registered_rx) = mpsc::channel();
        let (probe, handle) = local_sync::mpsc::spawn(
            8,
            move |(bus, context, reply): (
                SagaChoreographyBus,
                SagaContext,
                crate::events::SagaReplyToHandle,
            )| {
                let _ = registered_tx.send(bus.register_terminal_reply_for_run(&context, reply));
            },
        );
        let pending = probe
            .ask_delegated(|reply| (bus.clone(), context.clone(), reply))
            .expect("run waiter enqueued");
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let _keep = handle;
            let _ = tx.send(pending.wait().map_err(|error| format!("{error:?}")));
        });
        registered_rx
            .recv_timeout(Duration::from_secs(3))
            .expect("run waiter registration observed")
            .expect("run waiter registered");
        rx
    }

    fn context_for(saga_type: &str, step_name: &str, saga_id: u64) -> SagaContext {
        let now = SagaContext::now_millis();
        SagaContext {
            saga_id: SagaId::new(saga_id),
            saga_type: saga_type.into(),
            step_name: step_name.into(),
            correlation_id: saga_id,
            causation_id: saga_id,
            trace_id: saga_id,
            step_index: 0,
            attempt: 0,
            initiator_peer_id: [0; 32],
            saga_started_at_millis: now,
            event_timestamp_millis: now,
        }
    }

    fn context(step_name: &str, saga_id: u64) -> SagaContext {
        context_for("order_lifecycle", step_name, saga_id)
    }

    fn wait_until(deadline: Instant, mut pred: impl FnMut() -> bool) {
        while Instant::now() < deadline {
            if pred() {
                return;
            }
            std::hint::spin_loop();
            thread::yield_now();
        }
        assert!(pred(), "condition not met before deadline");
    }

    enum ProbeMsg {
        Register {
            bus: SagaChoreographyBus,
            context: SagaContext,
            reply: crate::events::SagaReplyToHandle,
        },
    }

    fn register_pending_reply(
        bus: SagaChoreographyBus,
        context: SagaContext,
    ) -> (
        local_sync::PendingAsk<SagaReplyToResult>,
        local_sync::mpsc::ActorHandle,
    ) {
        let (registered_tx, registered_rx) = std::sync::mpsc::channel();
        let (probe_addr, probe_handle) =
            local_sync::mpsc::spawn(8, move |msg: ProbeMsg| match msg {
                ProbeMsg::Register {
                    bus,
                    context,
                    reply,
                } => {
                    let _ = bus.register_terminal_reply_for_run(&context, reply);
                    registered_tx.send(()).unwrap();
                }
            });
        let pending = probe_addr
            .ask_delegated(|reply| ProbeMsg::Register {
                bus,
                context,
                reply,
            })
            .expect("pending reply should be registered");
        registered_rx
            .recv_timeout(Duration::from_secs(3))
            .expect("registration barrier");
        (pending, probe_handle)
    }

    #[test]
    fn invalid_start_settles_waiters_without_diagnostic_delivery() {
        let bus = SagaChoreographyBus::new();
        let ctx = context("create_order", 991001);
        let (pending, handle) = register_pending_reply(bus.clone(), ctx.clone());
        let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
            context: ctx,
            payload: Vec::new(),
        });
        assert!(matches!(
            pending.wait_timeout(Duration::from_millis(200)),
            Ok(Err(_))
        ));
        handle.shutdown();
    }

    #[derive(Default)]
    struct SlowTerminalResolverJournal(InMemoryTerminalResolverJournal);

    impl TerminalResolverJournal for SlowTerminalResolverJournal {
        fn append(
            &self,
            event: SagaChoreographyEvent,
        ) -> Result<u64, TerminalResolverJournalError> {
            thread::sleep(Duration::from_millis(2));
            self.0.append(event)
        }
        fn append_batch(
            &self,
            events: &[SagaChoreographyEvent],
        ) -> Result<Vec<u64>, TerminalResolverJournalError> {
            for _ in events {
                thread::sleep(Duration::from_millis(2));
            }
            self.0.append_batch(events)
        }
        delegate_journal!(0: max_run_start_millis, read_all, read_saga_for_type_bounded, visit_unresolved_runs_for_saga_type, maintenance);
    }

    fn order_bus() -> SagaChoreographyBus {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<OrderLifecycleContract>()
            .unwrap();
        bus.subscribe_workflow_step_fn("order_lifecycle", "create_order", |_| true)
            .unwrap();
        bus
    }

    fn start_order(bus: &SagaChoreographyBus, ctx: &SagaContext) {
        bus.publish_strict(SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: Vec::new(),
        })
        .unwrap();
    }

    #[test]
    fn ingest_burst_never_counts_dropped_events_as_delivered() {
        let bus = order_bus();
        // Pre-admit the burst so start backpressure cannot mask ingress delivery.
        let journal = SlowTerminalResolverJournal::default();
        let contexts: Vec<_> = (10000..10300)
            .map(|id| context("create_order", id))
            .collect();
        for ctx in &contexts {
            journal
                .0
                .append(SagaChoreographyEvent::SagaStarted {
                    context: ctx.clone(),
                    payload: Vec::new(),
                })
                .unwrap();
        }
        bus.attach_durable_terminal_resolver(
            TerminalPolicy::order_lifecycle_default(),
            "burst-test",
            Arc::new(journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery("order_lifecycle")
            .unwrap();
        let mut publishes = Vec::new();
        for ctx in contexts {
            let stats = bus.publish_best_effort(SagaChoreographyEvent::StepCompleted {
                context: ctx.clone(),
                output: Vec::new(),
                saga_input: Vec::new(),
                compensation_available: false,
                has_declared_effect: false,
            });
            publishes.push((ctx, stats));
        }
        let mut fully_delivered: Vec<_> = publishes
            .into_iter()
            .filter_map(|(ctx, stats)| (stats.delivered == stats.attempted).then_some(ctx))
            .collect();
        assert!(!fully_delivered.is_empty());
        let expected = fully_delivered.len();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !fully_delivered.is_empty() && Instant::now() < deadline {
            fully_delivered.retain(|ctx| {
                !matches!(
                    bus.take_terminal_outcome_for_run(ctx),
                    Some(SagaTerminalOutcome::Completed { .. })
                )
            });
            thread::sleep(Duration::from_millis(5));
        }
        assert!(
            fully_delivered.is_empty(),
            "{} of {expected} fully delivered sagas never completed",
            fully_delivered.len()
        );
    }

    #[test]
    fn detach_then_reattach_restores_resolver_processing() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<OrderLifecycleContract>()
            .unwrap();
        let _step = bus
            .subscribe_workflow_step_fn("order_lifecycle", "create_order", |_| true)
            .unwrap();
        bus.attach_terminal_resolver(TerminalPolicy::order_lifecycle_default(), "detach-test")
            .unwrap();
        assert!(bus.detach_terminal_resolver("order_lifecycle"));
        assert!(!bus.detach_terminal_resolver("order_lifecycle"));
        let ctx1 = context("create_order", 9001);
        let ctx2 = context("create_order", 9002);
        let publish_step = |ctx: SagaContext| {
            bus.publish_best_effort(SagaChoreographyEvent::StepCompleted {
                context: ctx,
                output: Vec::new(),
                saga_input: Vec::new(),
                compensation_available: false,
                has_declared_effect: false,
            })
        };
        let _ = publish_step(ctx1.clone());
        thread::sleep(Duration::from_millis(100));
        assert!(bus.take_terminal_outcome_for_run(&ctx1).is_none());
        bus.attach_terminal_resolver(TerminalPolicy::order_lifecycle_default(), "reattach-test")
            .unwrap();
        bus.publish_strict(SagaChoreographyEvent::SagaStarted {
            context: ctx2.clone(),
            payload: Vec::new(),
        })
        .unwrap();
        let _ = publish_step(ctx2.clone());
        wait_until(Instant::now() + Duration::from_secs(3), || {
            matches!(
                bus.take_terminal_outcome_for_run(&ctx2),
                Some(SagaTerminalOutcome::Completed { .. })
            )
        });
    }

    #[test]
    fn detached_durable_resolver_rejects_starts_until_recovery_is_reactivated() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<OrderLifecycleContract>()
            .unwrap();
        bus.subscribe_workflow_step_fn("order_lifecycle", "create_order", |_| true)
            .unwrap();
        let effects = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&effects);
        let _participant = bus
            .subscribe_checked_fn("order_lifecycle", move |event| {
                if matches!(event, SagaChoreographyEvent::SagaStarted { .. }) {
                    counter.fetch_add(1, Ordering::SeqCst);
                }
                true
            })
            .unwrap();
        // Keep enough live routes that delivery checks cannot mask admission.
        let _other_route = bus
            .subscribe_checked_fn("order_lifecycle", |_| true)
            .unwrap();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let attach = || {
            bus.attach_durable_terminal_resolver_for_contract::<OrderLifecycleContract, _>(
                "detach-test",
                Arc::clone(&journal),
            )
            .unwrap();
        };
        let start = |id| {
            bus.publish_strict(SagaChoreographyEvent::SagaStarted {
                context: context("create_order", id),
                payload: Vec::new(),
            })
        };
        attach();
        bus.activate_terminal_resolver_recovery("order_lifecycle")
            .unwrap();
        assert!(bus.detach_terminal_resolver("order_lifecycle"));
        assert!(!bus.detach_terminal_resolver("order_lifecycle"));

        let result = start(9011);
        assert!(
            matches!(
                &result,
                Err(super::super::SagaBusPublishError::AdmissionRejected { reason, .. })
                    if reason.contains("terminal resolver is detached")
                        && reason.contains("order_lifecycle")
            ),
            "detached resolver must reject before fanout: {result:?}, effects={}",
            effects.load(Ordering::SeqCst)
        );
        assert_eq!(effects.load(Ordering::SeqCst), 0);
        assert!(journal.read_all().unwrap().is_empty());

        attach();
        let result = start(9012);
        assert!(
            matches!(
                &result,
                Err(super::super::SagaBusPublishError::AdmissionRejected { reason, .. })
                    if reason.contains("recovery is not activated")
            ),
            "replacement must remain closed before recovery activation: {result:?}"
        );
        assert_eq!(effects.load(Ordering::SeqCst), 0);
        assert!(journal.read_all().unwrap().is_empty());

        bus.activate_terminal_resolver_recovery("order_lifecycle")
            .unwrap();
        start(9013).expect("replacement must admit starts after recovery activation");
        assert_eq!(effects.load(Ordering::SeqCst), 1);
        assert!(journal.read_all().unwrap().iter().any(|entry| matches!(
            &entry.event,
            SagaChoreographyEvent::SagaStarted { context, .. }
                if context.saga_id == SagaId::new(9013)
        )));
    }

    #[derive(Default)]
    struct RejectingTerminalResolverJournal(InMemoryTerminalResolverJournal);

    impl TerminalResolverJournal for RejectingTerminalResolverJournal {
        fn append(
            &self,
            _event: SagaChoreographyEvent,
        ) -> Result<u64, TerminalResolverJournalError> {
            Err(TerminalResolverJournalError::Storage(
                "simulated resolver journal failure".into(),
            ))
        }
        fn append_batch(
            &self,
            events: &[SagaChoreographyEvent],
        ) -> Result<Vec<u64>, TerminalResolverJournalError> {
            if events.is_empty() {
                return Ok(Vec::new());
            }
            Err(TerminalResolverJournalError::Storage(
                "simulated resolver journal failure".into(),
            ))
        }
        delegate_journal!(0: max_run_start_millis, read_all, read_saga_for_type_bounded, visit_unresolved_runs_for_saga_type, maintenance);
    }

    #[test]
    fn dropping_the_last_public_bus_releases_resolver_journal_ownership() {
        let bus = SagaChoreographyBus::new();
        let lifecycle = Arc::downgrade(&bus.inner);
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        bus.attach_durable_terminal_resolver(
            TerminalPolicy::order_lifecycle_default(),
            "lifetime-test",
            Arc::clone(&journal),
        )
        .unwrap();
        drop(bus);
        // The watchdog may hold the bus for the rest of its current pass.
        wait_until(Instant::now() + Duration::from_secs(3), || {
            lifecycle.upgrade().is_none()
        });
        // The registry calls pooled shutdown from a scheduler callback; pinned
        // core intentionally initiates stop without waiting there. Keep the
        // no-cycle check above, and require bounded actual release
        // rather than assuming the resolver has already drained at reply time.
        wait_until(Instant::now() + Duration::from_secs(3), || {
            Arc::strong_count(&journal) == 1
        });
        assert_eq!(
            Arc::strong_count(&journal),
            1,
            "resolver and gate must release LMDB ownership at shutdown"
        );
    }

    #[test]
    fn last_public_bus_dropped_in_a_sync_callback_also_releases_the_journal() {
        enum DropMessage {
            Bus(SagaChoreographyBus),
        }
        impl icanact_core::TellAskTell for DropMessage {}
        let bus = SagaChoreographyBus::new();
        let lifecycle = Arc::downgrade(&bus.inner);
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        bus.attach_durable_terminal_resolver(
            TerminalPolicy::order_lifecycle_default(),
            "callback-drop",
            Arc::clone(&journal),
        )
        .unwrap();
        struct DropActor;
        impl local_sync::SyncActor for DropActor {
            type Contract = local_sync::contract::TellOnly;
            type Tell = DropMessage;
            type Ask = ();
            type Reply = ();
            type Channel = ();
            type PubSub = ();
            type Broadcast = ();
            fn handle_tell(&mut self, message: DropMessage) {
                let DropMessage::Bus(bus) = message;
                drop(bus);
            }
        }
        let (actor, handle) = local_sync::spawn(DropActor);
        assert!(actor.tell(DropMessage::Bus(bus)));
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline
            && (lifecycle.upgrade().is_some() || Arc::strong_count(&journal) != 1)
        {
            thread::yield_now();
        }
        let released = lifecycle.upgrade().is_none() && Arc::strong_count(&journal) == 1;
        handle.shutdown();
        assert!(
            released,
            "scheduler callback shutdown must release the resolver journal, count={}",
            Arc::strong_count(&journal)
        );
    }

    #[test]
    fn attached_resolver_emits_single_terminal_completion() {
        let bus = order_bus();
        bus.attach_terminal_resolver(
            TerminalPolicy::order_lifecycle_default(),
            "terminal-resolver",
        )
        .expect("terminal resolver should attach");

        let delivered = Arc::new(AtomicUsize::new(0));
        let _capture_sub = bus
            .subscribe_checked_fn("order_lifecycle", {
                let delivered = Arc::clone(&delivered);
                move |event: &SagaChoreographyEvent| {
                    if matches!(
                        event,
                        SagaChoreographyEvent::SagaCompleted { .. }
                            | SagaChoreographyEvent::SagaFailed { .. }
                            | SagaChoreographyEvent::SagaQuarantined { .. }
                    ) {
                        delivered.fetch_add(1, Ordering::Relaxed);
                    }
                    true
                }
            })
            .unwrap();

        let ctx = context("create_order", 42);
        start_order(&bus, &ctx);
        let step = SagaChoreographyEvent::StepCompleted {
            context: ctx,
            output: Vec::new(),
            saga_input: Vec::new(),
            compensation_available: false,
            has_declared_effect: false,
        };
        let _ = bus.publish_best_effort(step.clone());
        let _ = bus.publish_best_effort(step);

        wait_until(Instant::now() + Duration::from_secs(5), || {
            delivered.load(Ordering::Relaxed) == 1
        });
    }

    #[test]
    fn durable_journal_failure_resolves_pending_reply_as_quarantined() {
        let bus = SagaChoreographyBus::new();
        let ctx = context("create_order", 811);
        let journal = RejectingTerminalResolverJournal::default();
        journal
            .0
            .append(SagaChoreographyEvent::SagaStarted {
                context: ctx.clone(),
                payload: Vec::new(),
            })
            .unwrap();
        bus.attach_durable_terminal_resolver(
            TerminalPolicy::order_lifecycle_default(),
            "terminal-resolver",
            Arc::new(journal),
        )
        .expect("durable resolver should attach");
        bus.activate_terminal_resolver_recovery("order_lifecycle")
            .unwrap();
        let (pending, probe) = register_pending_reply(bus.clone(), ctx.clone());
        thread::sleep(Duration::from_millis(20));

        bus.publish_strict(SagaChoreographyEvent::StepStarted { context: ctx })
            .expect("step start should reach the resolver");

        let reply = pending
            .wait()
            .expect("journal failure should resolve the pending reply")
            .expect("quarantine is a terminal saga reply");
        assert!(matches!(
            reply.outcome,
            SagaTerminalOutcome::Quarantined { .. }
        ));
        probe.shutdown();
    }

    #[test]
    fn durable_resolver_restart_preserves_complete_compensation_scope() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let policy = DurableMultiStepContract::terminal_policy();
        let start = context_for("durable_multi_step", "first_effect", 812);

        {
            let bus = SagaChoreographyBus::new();
            bus.register_workflow_contract_provider::<DurableMultiStepContract>()
                .expect("workflow contract registration should succeed");
            for step in ["first_effect", "second_effect", "finalize"] {
                bus.subscribe_workflow_step_fn("durable_multi_step", step, |_| true)
                    .expect("step binding should succeed");
            }
            // Live participant lanes so the strict start meets its required delivery.
            let _participants: Vec<_> = (0..3)
                .map(|_| {
                    bus.subscribe_checked_fn("durable_multi_step", |_event| true)
                        .unwrap()
                })
                .collect();
            bus.attach_durable_terminal_resolver(
                policy.clone(),
                "terminal-resolver",
                Arc::clone(&journal),
            )
            .expect("durable resolver should attach");
            bus.activate_terminal_resolver_recovery("durable_multi_step")
                .expect("new starts require explicit recovery activation");
            bus.publish_strict(SagaChoreographyEvent::SagaStarted {
                context: start.clone(),
                payload: Vec::new(),
            })
            .expect("saga start should be admitted");
            bus.publish_strict(SagaChoreographyEvent::StepCompleted {
                context: start.next_step_unchecked("first_effect"),
                output: Vec::new(),
                saga_input: Vec::new(),
                compensation_available: true,
                has_declared_effect: false,
            })
            .expect("first effect completion should publish");
            bus.publish_strict(SagaChoreographyEvent::StepAccepted {
                context: start.next_step_unchecked("second_effect"),
                participant_id: "second-participant".into(),
                execution_id: StepExecutionId::new("external-812"),
                deadline_at_millis: SagaContext::now_millis().saturating_add(30_000),
                hard_deadline_at_millis: SagaContext::now_millis().saturating_add(60_000),
                timeouts_enabled: true,
                timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: true,
                },
                compensation_available: true,
            })
            .expect("second effect acceptance should publish");
            wait_until(Instant::now() + Duration::from_secs(5), || {
                journal.read_all().is_ok_and(|entries| entries.len() == 3)
            });
        }

        let bus = SagaChoreographyBus::new();
        bus.attach_durable_terminal_resolver(policy, "terminal-resolver", Arc::clone(&journal))
            .expect("durable resolver should restore");
        let compensation_scope = Arc::new(std::sync::Mutex::new(None));
        let _capture = bus
            .subscribe_checked_fn("durable_multi_step", {
                let compensation_scope = Arc::clone(&compensation_scope);
                move |event| {
                    if let SagaChoreographyEvent::CompensationRequested {
                        steps_to_compensate,
                        ..
                    } = event
                    {
                        let mut guard = compensation_scope
                            .lock()
                            .expect("capture lock should remain available");
                        *guard = Some(steps_to_compensate.clone());
                    }
                    true
                }
            })
            .unwrap();
        bus.activate_terminal_resolver_recovery("durable_multi_step")
            .unwrap();
        bus.publish_strict(SagaChoreographyEvent::StepFailed {
            context: start.next_step_unchecked("second_effect"),
            participant_id: "second-participant".into(),
            error_code: Some("exchange_reject".into()),
            error: "authoritative exchange failure".into(),
            requires_compensation: true,
        })
        .expect("recovered failure should publish");

        wait_until(Instant::now() + Duration::from_secs(5), || {
            compensation_scope
                .lock()
                .expect("capture lock should remain available")
                .is_some()
        });
        assert_eq!(
            compensation_scope
                .lock()
                .expect("capture lock should remain available")
                .as_deref(),
            Some([Box::<str>::from("second_effect")].as_slice())
        );
        bus.publish_strict(SagaChoreographyEvent::CompensationCompleted {
            context: start.next_step_unchecked("second_effect"),
        })
        .unwrap();
        wait_until(Instant::now() + Duration::from_secs(5), || {
            compensation_scope.lock().unwrap().as_deref()
                == Some([Box::<str>::from("first_effect")].as_slice())
        });
        assert!(
            bus.take_terminal_outcome_for_run(&start).is_none(),
            "first undo is still pending"
        );
    }

    #[test]
    fn durable_recovery_output_waits_for_explicit_post_binding_activation() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let saga_id = SagaId::new(813);
        let start = context("create_order", saga_id.get());
        journal
            .append(SagaChoreographyEvent::SagaStarted {
                context: start.clone(),
                payload: Vec::new(),
            })
            .expect("saga start should be journaled");
        journal
            .append(SagaChoreographyEvent::StepCompleted {
                context: start.next_step_unchecked("create_order"),
                output: Vec::new(),
                saga_input: Vec::new(),
                compensation_available: false,
                has_declared_effect: false,
            })
            .expect("terminal step should be journaled without its resolver output");

        let bus = SagaChoreographyBus::new();
        bus.attach_durable_terminal_resolver(
            TerminalPolicy::order_lifecycle_default(),
            "terminal-resolver",
            journal,
        )
        .expect("durable resolver should restore pending output");
        let delivered = Arc::new(AtomicUsize::new(0));
        let _participant_binding = bus
            .subscribe_checked_fn("order_lifecycle", {
                let delivered = Arc::clone(&delivered);
                move |event| {
                    if matches!(event, SagaChoreographyEvent::SagaCompleted { .. }) {
                        delivered.fetch_add(1, Ordering::Relaxed);
                    }
                    true
                }
            })
            .unwrap();
        thread::sleep(Duration::from_millis(20));
        assert_eq!(delivered.load(Ordering::Relaxed), 0);

        bus.activate_terminal_resolver_recovery("order_lifecycle")
            .expect("post-binding activation should succeed");
        wait_until(Instant::now() + Duration::from_secs(5), || {
            delivered.load(Ordering::Relaxed) == 1
        });
    }

    #[test]
    fn terminal_reply_state_is_bus_scoped() {
        let bus_a = SagaChoreographyBus::new();
        let bus_b = SagaChoreographyBus::new();
        let ctx = context("create_order", 7);
        let (pending_a, probe_a) = register_pending_reply(bus_a.clone(), ctx.clone());
        let (pending_b, probe_b) = register_pending_reply(bus_b.clone(), ctx.clone());
        thread::sleep(Duration::from_millis(20));

        let completed_a = SagaChoreographyEvent::SagaCompleted {
            context: SagaContext {
                step_name: TERMINAL_RESOLVER_STEP.into(),
                ..ctx
            },
        };
        assert!(bus_a.complete_terminal_reply_from_event(
            &completed_a,
            "resolver-a",
            PublishOrigin::Resolver,
        ));
        assert!(bus_b.complete_terminal_reply_from_event(
            &completed_a,
            "resolver-b",
            PublishOrigin::Resolver,
        ));

        let got_a = pending_a.wait().expect("bus A reply should arrive");
        let got_b = pending_b.wait().expect("bus B reply should arrive");
        assert!(got_a.is_ok());
        assert!(got_b.is_ok());
        probe_a.shutdown();
        probe_b.shutdown();
    }

    #[test]
    fn take_terminal_outcome_returns_and_consumes_resolved_reply() {
        let bus = SagaChoreographyBus::new();
        let ctx = context("create_order", 77);
        let (pending, probe) = register_pending_reply(bus.clone(), ctx.clone());
        thread::sleep(Duration::from_millis(20));

        let completed = SagaChoreographyEvent::SagaCompleted {
            context: SagaContext {
                step_name: TERMINAL_RESOLVER_STEP.into(),
                ..ctx.clone()
            },
        };
        assert!(bus.complete_terminal_reply_from_event(
            &completed,
            "resolver",
            PublishOrigin::Resolver,
        ));

        let reply = pending
            .wait()
            .expect("terminal reply should resolve")
            .expect("terminal reply should be successful");
        assert!(matches!(
            reply.outcome,
            SagaTerminalOutcome::Completed { .. }
        ));
        assert!(matches!(
            bus.take_terminal_outcome_for_run(&ctx),
            Some(SagaTerminalOutcome::Completed { .. })
        ));
        assert!(
            bus.take_terminal_outcome_for_run(&ctx).is_none(),
            "terminal outcome should be consumed after the first read"
        );
        probe.shutdown();
    }

    #[test]
    fn attaching_terminal_resolver_twice_is_idempotent_for_saga_type() {
        let bus = order_bus();
        bus.attach_terminal_resolver(
            TerminalPolicy::order_lifecycle_default(),
            "terminal-resolver",
        )
        .expect("terminal resolver should attach");
        bus.attach_terminal_resolver(
            TerminalPolicy::order_lifecycle_default(),
            "terminal-resolver",
        )
        .expect("terminal resolver should return existing attachment");

        let delivered = Arc::new(AtomicUsize::new(0));
        let _capture_sub = bus
            .subscribe_checked_fn("order_lifecycle", {
                let delivered = Arc::clone(&delivered);
                move |event: &SagaChoreographyEvent| {
                    if matches!(event, SagaChoreographyEvent::SagaCompleted { .. }) {
                        delivered.fetch_add(1, Ordering::Relaxed);
                    }
                    true
                }
            })
            .unwrap();

        let ctx = context_for("order_lifecycle", "create_order", 77);
        start_order(&bus, &ctx);
        let step = SagaChoreographyEvent::StepCompleted {
            context: ctx,
            output: Vec::new(),
            saga_input: Vec::new(),
            compensation_available: false,
            has_declared_effect: false,
        };
        let stats = bus
            .publish_strict(step)
            .expect("single completed step should publish");
        assert_eq!(stats.delivered, stats.attempted);
        wait_until(Instant::now() + Duration::from_millis(200), || {
            delivered.load(Ordering::Relaxed) == 1
        });
        assert_eq!(delivered.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn terminal_outcome_retention_is_bounded() {
        let bus = SagaChoreographyBus::new();
        let total = DEFAULT_TERMINAL_RETENTION_LIMIT + 8;
        let mut first_ctx = None;
        let mut last_ctx = None;

        for raw_id in 1..=total as u64 {
            let ctx = SagaContext {
                step_name: TERMINAL_RESOLVER_STEP.into(),
                ..context("create_order", raw_id)
            };
            if raw_id == 1 {
                first_ctx = Some(ctx.clone());
            }
            if raw_id == total as u64 {
                last_ctx = Some(ctx.clone());
            }
            let _ =
                bus.publish_from_resolver(SagaChoreographyEvent::SagaCompleted { context: ctx });
        }

        assert!(
            bus.take_terminal_outcome_for_run(&first_ctx.unwrap())
                .is_none(),
            "oldest terminal outcome should be evicted once retention limit is exceeded"
        );
        assert!(matches!(
            bus.take_terminal_outcome_for_run(&last_ctx.unwrap()),
            Some(SagaTerminalOutcome::Completed { .. })
        ));
    }

    #[test]
    fn unsubscribe_stops_future_resolver_processing() {
        let bus = SagaChoreographyBus::new();
        bus.attach_terminal_resolver(
            TerminalPolicy::order_lifecycle_default(),
            "terminal-resolver",
        )
        .expect("terminal resolver should attach");
        let delivered = Arc::new(AtomicUsize::new(0));
        let _capture_sub = bus
            .subscribe_checked_fn("order_lifecycle", {
                let delivered = Arc::clone(&delivered);
                move |event: &SagaChoreographyEvent| {
                    if matches!(event, SagaChoreographyEvent::SagaCompleted { .. }) {
                        delivered.fetch_add(1, Ordering::Relaxed);
                    }
                    true
                }
            })
            .unwrap();

        assert!(bus.detach_terminal_resolver("order_lifecycle"));

        let step = SagaChoreographyEvent::StepCompleted {
            context: context("create_order", 99),
            output: Vec::new(),
            saga_input: Vec::new(),
            compensation_available: false,
            has_declared_effect: false,
        };
        let _ = bus.publish_best_effort(step);

        assert_eq!(delivered.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn duplicate_terminal_reply_registration_is_rejected_on_same_bus() {
        let bus = SagaChoreographyBus::new();
        let ctx = context("create_order", 123);
        let (_pending, probe_a) = register_pending_reply(bus.clone(), ctx.clone());
        let (pending_dup, probe_b) = register_pending_reply(bus, ctx);

        let dup_result = pending_dup
            .wait()
            .expect("duplicate registration reply should arrive");
        assert!(dup_result.is_err());
        probe_a.shutdown();
        probe_b.shutdown();
    }

    #[test]
    fn repeated_unsubscribe_is_safe() {
        let bus = SagaChoreographyBus::new();
        bus.attach_terminal_resolver(
            TerminalPolicy::order_lifecycle_default(),
            "terminal-resolver",
        )
        .expect("terminal resolver should attach");

        assert!(bus.detach_terminal_resolver("order_lifecycle"));
        assert!(!bus.detach_terminal_resolver("order_lifecycle"));
    }

    #[test]
    fn dropping_owner_bus_rejects_pending_terminal_replies() {
        let bus = SagaChoreographyBus::new();
        let ctx = context("create_order", 456);
        let (pending, probe) = register_pending_reply(bus.clone(), ctx);
        thread::sleep(Duration::from_millis(20));

        drop(bus);

        let result = pending
            .wait()
            .expect("pending terminal reply should resolve on bus drop");
        assert!(result.is_err());
        probe.shutdown();
    }

    #[test]
    fn saga_started_without_terminal_policy_is_rejected_without_affecting_terminals() {
        let bus = SagaChoreographyBus::new();
        let ctx = context("create_order", 9001);
        let waiter = register_run_waiter(&bus, &ctx);
        let started = SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: Vec::new(),
        };

        let Err(SagaBusPublishError::AdmissionRejected { reason, .. }) =
            bus.publish_strict(started)
        else {
            panic!("expected AdmissionRejected for unregistered terminal policy");
        };
        assert!(
            reason.contains("terminal policy is required before saga start"),
            "unexpected reason: {reason}"
        );
        assert!(bus.take_terminal_outcome_for_run(&ctx).is_none());
        let reply = waiter
            .recv_timeout(Duration::from_millis(500))
            .expect("waiter should receive rejection")
            .expect("ask should succeed");
        assert!(matches!(reply, Err(SagaReplyError::StartRejected { .. })));
    }

    #[test]
    fn terminal_policy_without_contract_rejects_saga_started() {
        let bus = SagaChoreographyBus::new();
        bus.attach_terminal_resolver(TerminalPolicy::order_lifecycle_default(), "test")
            .unwrap();
        let ctx = context("create_order", 9002);
        let waiter = register_run_waiter(&bus, &ctx);
        let started = SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: Vec::new(),
        };

        let Err(SagaBusPublishError::AdmissionRejected { reason, .. }) =
            bus.publish_strict(started)
        else {
            panic!("expected AdmissionRejected for missing workflow contract");
        };
        assert!(
            reason.contains("workflow contract is required before saga start"),
            "unexpected reason: {reason}"
        );
        assert!(bus.take_terminal_outcome_for_run(&ctx).is_none());
        let reply = waiter
            .recv_timeout(Duration::from_millis(500))
            .expect("waiter should receive rejection")
            .expect("ask should succeed");
        assert!(matches!(reply, Err(SagaReplyError::StartRejected { .. })));
    }

    struct OrderLifecycleContract;

    impl SagaWorkflowContract for OrderLifecycleContract {
        fn saga_type() -> &'static str {
            "order_lifecycle"
        }

        fn first_step() -> &'static str {
            "create_order"
        }

        fn steps() -> &'static [SagaWorkflowStepContract] {
            &[SagaWorkflowStepContract {
                step_name: "create_order",
                participant_id: "order-manager",
                depends_on: DependencySpec::OnSagaStart,
            }]
        }

        fn terminal_policy() -> TerminalPolicy {
            TerminalPolicy::order_lifecycle_default()
        }
    }

    struct DurableMultiStepContract;

    impl SagaWorkflowContract for DurableMultiStepContract {
        fn saga_type() -> &'static str {
            "durable_multi_step"
        }

        fn first_step() -> &'static str {
            "first_effect"
        }

        fn steps() -> &'static [SagaWorkflowStepContract] {
            &[
                SagaWorkflowStepContract {
                    step_name: "first_effect",
                    participant_id: "first-participant",
                    depends_on: DependencySpec::OnSagaStart,
                },
                SagaWorkflowStepContract {
                    step_name: "second_effect",
                    participant_id: "second-participant",
                    depends_on: DependencySpec::After("first_effect"),
                },
                SagaWorkflowStepContract {
                    step_name: "finalize",
                    participant_id: "finalizer",
                    depends_on: DependencySpec::After("second_effect"),
                },
            ]
        }

        fn terminal_policy() -> TerminalPolicy {
            let mut required = HashSet::new();
            required.insert(Box::<str>::from("finalize"));
            TerminalPolicy::new_unchecked(
                "durable_multi_step".into(),
                "durable_multi_step/test".into(),
                FailureAuthority::AnyParticipant,
                SuccessCriteria::AllOf(required),
                Duration::from_secs(60),
                Duration::from_secs(60),
                &[],
            )
        }
    }

    struct MultiStepOrderLifecycleContract;

    impl SagaWorkflowContract for MultiStepOrderLifecycleContract {
        fn saga_type() -> &'static str {
            "order_lifecycle"
        }

        fn first_step() -> &'static str {
            "risk_check"
        }

        fn steps() -> &'static [SagaWorkflowStepContract] {
            &[
                SagaWorkflowStepContract {
                    step_name: "risk_check",
                    participant_id: "risk-engine",
                    depends_on: DependencySpec::OnSagaStart,
                },
                SagaWorkflowStepContract {
                    step_name: "create_order",
                    participant_id: "order-manager",
                    depends_on: DependencySpec::After("risk_check"),
                },
            ]
        }

        fn terminal_policy() -> TerminalPolicy {
            TerminalPolicy::order_lifecycle_default()
        }
    }

    struct AnyOfOrderLifecycleContract;

    impl SagaWorkflowContract for AnyOfOrderLifecycleContract {
        fn saga_type() -> &'static str {
            "order_lifecycle"
        }

        fn first_step() -> &'static str {
            "risk_check"
        }

        fn steps() -> &'static [SagaWorkflowStepContract] {
            &[
                SagaWorkflowStepContract {
                    step_name: "risk_check",
                    participant_id: "risk-engine",
                    depends_on: DependencySpec::OnSagaStart,
                },
                SagaWorkflowStepContract {
                    step_name: "manual_review",
                    participant_id: "risk-human",
                    depends_on: DependencySpec::OnSagaStart,
                },
            ]
        }

        fn terminal_policy() -> TerminalPolicy {
            let mut possible_success_steps = HashSet::new();
            possible_success_steps.insert("risk_check".into());
            possible_success_steps.insert("manual_review".into());
            TerminalPolicy {
                saga_type: "order_lifecycle".into(),
                policy_id: "order_lifecycle/any-of".into(),
                failure_authority: FailureAuthority::AnyParticipant,
                success_criteria: SuccessCriteria::AnyOf(possible_success_steps),
                overall_timeout: Duration::from_secs(30),
                stalled_timeout: Duration::from_secs(5),
                workflow_steps: std::borrow::Cow::Borrowed(Self::steps()),
            }
        }
    }

    struct MismatchedPolicySagaTypeContract;

    impl SagaWorkflowContract for MismatchedPolicySagaTypeContract {
        fn saga_type() -> &'static str {
            "order_lifecycle"
        }

        fn first_step() -> &'static str {
            "create_order"
        }

        fn steps() -> &'static [SagaWorkflowStepContract] {
            &[SagaWorkflowStepContract {
                step_name: "create_order",
                participant_id: "order-manager",
                depends_on: DependencySpec::OnSagaStart,
            }]
        }

        fn terminal_policy() -> TerminalPolicy {
            let mut required_steps = HashSet::new();
            required_steps.insert("create_order".into());
            TerminalPolicy {
                saga_type: "different_saga_type".into(),
                policy_id: "different_saga_type/default".into(),
                failure_authority: FailureAuthority::AnyParticipant,
                success_criteria: SuccessCriteria::AllOf(required_steps),
                overall_timeout: Duration::from_secs(30),
                stalled_timeout: Duration::from_secs(30),
                workflow_steps: std::borrow::Cow::Borrowed(Self::steps()),
            }
        }
    }

    #[test]
    fn workflow_contract_without_resolver_rejects_saga_started() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<OrderLifecycleContract>()
            .expect("workflow contract registration should succeed");
        bus.subscribe_workflow_step_fn("order_lifecycle", "create_order", |_| true)
            .expect("bound workflow step registration should succeed");
        let ctx = context("create_order", 9003);
        let waiter = register_run_waiter(&bus, &ctx);
        let started = SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: Vec::new(),
        };

        let Err(SagaBusPublishError::AdmissionRejected { reason, .. }) =
            bus.publish_strict(started)
        else {
            panic!("expected AdmissionRejected for missing resolver attachment");
        };
        assert!(
            reason.contains("terminal policy is required before saga start"),
            "unexpected reason: {reason}"
        );
        assert!(bus.take_terminal_outcome_for_run(&ctx).is_none());
        let reply = waiter
            .recv_timeout(Duration::from_millis(500))
            .expect("waiter should receive rejection")
            .expect("ask should succeed");
        assert!(matches!(reply, Err(SagaReplyError::StartRejected { .. })));
    }

    #[test]
    fn workflow_contract_with_resolver_allows_saga_started() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<OrderLifecycleContract>()
            .expect("workflow contract registration should succeed");
        bus.subscribe_workflow_step_fn("order_lifecycle", "create_order", |_| true)
            .expect("bound workflow step registration should succeed");
        bus.attach_terminal_resolver_for_contract::<OrderLifecycleContract>("test-resolver")
            .expect("terminal resolver should attach");
        let _participant_sub = bus
            .subscribe_checked_fn("order_lifecycle", |_event| true)
            .unwrap();
        let ctx = context("create_order", 90031);
        let started = SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: Vec::new(),
        };

        let _ = bus.publish_best_effort(started);

        assert!(
            bus.take_terminal_outcome_for_run(&ctx).is_none(),
            "contract + resolver + bound step should allow saga start"
        );
    }

    #[test]
    fn cloned_bus_keeps_shared_actors_alive_after_original_drop() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<OrderLifecycleContract>()
            .expect("workflow contract registration should succeed");
        bus.subscribe_workflow_step_fn("order_lifecycle", "create_order", |_| true)
            .expect("bound workflow step registration should succeed");
        bus.attach_terminal_resolver_for_contract::<OrderLifecycleContract>("test-resolver")
            .expect("terminal resolver should attach");
        let _participant_sub = bus
            .subscribe_checked_fn("order_lifecycle", |_event| true)
            .unwrap();
        let cloned = bus.clone();
        drop(bus);

        let ctx = context("create_order", 90032);
        let stats = cloned.publish_best_effort(SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: Vec::new(),
        });

        assert!(stats.delivered >= 1, "clone should still deliver events");
        assert!(
            cloned.take_terminal_outcome_for_run(&ctx).is_none(),
            "clone should retain workflow contract, bound steps, and resolver actors"
        );
    }

    #[test]
    fn concurrent_terminal_resolver_attach_is_idempotent() {
        let bus = Arc::new(SagaChoreographyBus::new());
        bus.register_workflow_contract_provider::<OrderLifecycleContract>()
            .expect("workflow contract registration should succeed");
        let mut workers = Vec::new();
        for _ in 0..8 {
            let bus = Arc::clone(&bus);
            workers.push(thread::spawn(move || {
                bus.attach_terminal_resolver_for_contract::<OrderLifecycleContract>("test-resolver")
                    .expect("resolver attach should succeed")
            }));
        }
        for worker in workers {
            worker.join().expect("attach worker should not panic");
        }
        assert_eq!(bus.read_state().runtimes.len(), 1);
    }

    #[test]
    fn saga_started_with_first_step_mismatch_is_rejected() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<OrderLifecycleContract>()
            .expect("workflow contract registration should succeed");
        bus.subscribe_workflow_step_fn("order_lifecycle", "create_order", |_| true)
            .expect("bound workflow step registration should succeed");
        bus.attach_terminal_resolver_for_contract::<OrderLifecycleContract>("test-resolver")
            .expect("terminal resolver should attach");
        let ctx = context("risk_check", 9004);
        let waiter = register_run_waiter(&bus, &ctx);
        let started = SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: Vec::new(),
        };

        let Err(SagaBusPublishError::AdmissionRejected { reason, .. }) =
            bus.publish_strict(started)
        else {
            panic!("expected AdmissionRejected for first_step mismatch");
        };
        assert!(
            reason.contains("workflow contract first_step mismatch at saga start"),
            "unexpected reason: {reason}"
        );
        assert!(bus.take_terminal_outcome_for_run(&ctx).is_none());
        let reply = waiter
            .recv_timeout(Duration::from_millis(500))
            .expect("waiter should receive rejection")
            .expect("ask should succeed");
        assert!(matches!(reply, Err(SagaReplyError::StartRejected { .. })));
    }

    #[test]
    fn saga_started_with_missing_bound_step_is_rejected() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<MultiStepOrderLifecycleContract>()
            .expect("workflow contract registration should succeed");
        bus.subscribe_workflow_step_fn("order_lifecycle", "risk_check", |_| true)
            .expect("risk_check binding should succeed");
        bus.attach_terminal_resolver_for_contract::<MultiStepOrderLifecycleContract>(
            "test-resolver",
        )
        .expect("terminal resolver should attach");
        let ctx = context("risk_check", 9005);
        let waiter = register_run_waiter(&bus, &ctx);
        let started = SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: Vec::new(),
        };

        let Err(SagaBusPublishError::AdmissionRejected { reason, .. }) =
            bus.publish_strict(started)
        else {
            panic!("expected AdmissionRejected for missing bound steps");
        };
        assert!(
            reason.contains("workflow contract violation: unbound participant steps"),
            "unexpected reason: {reason}"
        );
        assert!(
            reason.contains("missing_steps=create_order"),
            "expected missing create_order step, got: {reason}"
        );
        assert!(bus.take_terminal_outcome_for_run(&ctx).is_none());
        let reply = waiter
            .recv_timeout(Duration::from_millis(500))
            .expect("waiter should receive rejection")
            .expect("ask should succeed");
        assert!(matches!(reply, Err(SagaReplyError::StartRejected { .. })));
    }

    #[test]
    fn saga_started_with_live_delivery_shortfall_quarantines_possible_effects() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<MultiStepOrderLifecycleContract>()
            .expect("workflow contract registration should succeed");
        bus.subscribe_workflow_step_fn("order_lifecycle", "risk_check", |_| true)
            .expect("risk_check binding should succeed");
        bus.subscribe_workflow_step_fn("order_lifecycle", "create_order", |_| false)
            .expect("create_order binding should succeed");
        bus.attach_terminal_resolver_for_contract::<MultiStepOrderLifecycleContract>(
            "test-resolver",
        )
        .expect("terminal resolver should attach");

        // One subscriber can already execute an effect during partial start fanout.
        let effects = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&effects);
        let _single_participant = bus
            .subscribe_checked_fn("order_lifecycle", move |event| {
                if matches!(event, SagaChoreographyEvent::SagaStarted { .. }) {
                    counter.fetch_add(1, Ordering::SeqCst);
                }
                true
            })
            .unwrap();

        let ctx = context("risk_check", 90051);
        let started = SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: Vec::new(),
        };

        let _ = bus.publish_best_effort(started);

        assert_eq!(
            effects.load(Ordering::SeqCst),
            1,
            "start already reached an effect owner"
        );
        let Some(SagaTerminalOutcome::Quarantined { reason, .. }) =
            bus.take_terminal_outcome_for_run(&ctx)
        else {
            panic!(
                "partial start fanout must quarantine possible effects, not manufacture SagaFailed"
            );
        };
        assert!(
            reason.contains("required_path_delivery_shortfall"),
            "unexpected reason: {reason}"
        );
        assert!(
            reason.contains("required_min_delivered=2"),
            "expected minimum delivery requirement in reason, got: {reason}"
        );
        assert!(
            reason.contains("required_path=create_order(order-manager),risk_check(risk-engine)"),
            "expected required path participants in reason, got: {reason}"
        );
    }

    #[test]
    fn any_of_success_does_not_require_every_branch_delivery() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<AnyOfOrderLifecycleContract>()
            .expect("workflow contract registration should succeed");
        bus.subscribe_workflow_step_fn("order_lifecycle", "risk_check", |_| true)
            .expect("risk_check binding should succeed");
        bus.subscribe_workflow_step_fn("order_lifecycle", "manual_review", |_| false)
            .expect("manual_review binding should succeed");
        bus.attach_terminal_resolver_for_contract::<AnyOfOrderLifecycleContract>("test-resolver")
            .expect("terminal resolver should attach");
        let _risk_sub = bus
            .subscribe_checked_fn("order_lifecycle", |_event| true)
            .unwrap();

        let ctx = context("risk_check", 900_511);
        let publish = bus.publish_strict(SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: Vec::new(),
        });

        assert!(
            publish.is_ok(),
            "AnyOf success should not require every alternate branch delivery: {publish:?}"
        );
        assert!(
            bus.take_terminal_outcome_for_run(&ctx).is_none(),
            "AnyOf success should not terminally fail when one alternate branch is undelivered"
        );
    }

    #[test]
    fn required_path_dependency_delivery_shortfall_quarantines_immediately() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<MultiStepOrderLifecycleContract>()
            .expect("workflow contract registration should succeed");
        bus.subscribe_workflow_step_fn("order_lifecycle", "risk_check", |_| true)
            .expect("risk_check binding should succeed");
        let order_sub = bus
            .subscribe_workflow_step_fn("order_lifecycle", "create_order", |_| true)
            .expect("create_order binding should succeed");
        bus.attach_terminal_resolver_for_contract::<MultiStepOrderLifecycleContract>(
            "test-resolver",
        )
        .expect("terminal resolver should attach");
        let _risk_sub = bus
            .subscribe_checked_fn("order_lifecycle", |_event| true)
            .unwrap();

        let ctx = context("risk_check", 90052);
        let started = SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: Vec::new(),
        };
        let _ = bus.publish_best_effort(started);
        assert!(
            bus.take_terminal_outcome_for_run(&ctx).is_none(),
            "initial start should be accepted with resolver and participant route live"
        );

        assert!(bus.unsubscribe(order_sub));
        let _ = bus.publish_best_effort(SagaChoreographyEvent::StepCompleted {
            context: ctx.clone(),
            output: Vec::new(),
            saga_input: Vec::new(),
            compensation_available: false,
            has_declared_effect: false,
        });

        // Earlier steps may already have effects, so route loss quarantines
        // (evidence-preserving) instead of manufacturing an ordinary failure.
        let Some(SagaTerminalOutcome::Quarantined { reason, .. }) =
            bus.take_terminal_outcome_for_run(&ctx)
        else {
            panic!("expected immediate quarantine for required dependency route loss");
        };
        assert!(
            reason.contains("required_path_delivery_shortfall"),
            "unexpected reason: {reason}"
        );
        assert!(
            reason.contains("event_type=step_completed"),
            "expected event type in reason, got: {reason}"
        );
        assert!(
            reason.contains("step=risk_check"),
            "expected source step in reason, got: {reason}"
        );
        assert!(
            reason.contains("required_path=create_order(order-manager),risk_check(risk-engine)"),
            "expected required path participants in reason, got: {reason}"
        );
    }

    #[test]
    fn strict_start_rejection_is_err_even_when_failure_notification_delivers() {
        // (1) no terminal policy registered for the saga type
        let bus = SagaChoreographyBus::new();
        let sub = bus
            .subscribe_checked_fn("order_lifecycle", |_event| true)
            .unwrap();
        let ctx1 = context("risk_check", 90061);
        let res = bus.publish_strict(SagaChoreographyEvent::SagaStarted {
            context: ctx1.clone(),
            payload: Vec::new(),
        });
        assert!(
            matches!(
                res,
                Err(super::super::SagaBusPublishError::AdmissionRejected { .. })
            ),
            "start without terminal policy must be Err, got {res:?}"
        );
        assert!(bus.take_terminal_outcome_for_run(&ctx1).is_none());
        assert!(bus.unsubscribe(sub));

        // (2) start contract invalid (wrong first step)
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<OrderLifecycleContract>()
            .expect("workflow contract registration should succeed");
        let _sub = bus
            .subscribe_checked_fn("order_lifecycle", |_event| true)
            .unwrap();
        let ctx2 = context("not_the_first_step", 90062);
        let res = bus.publish_strict(SagaChoreographyEvent::SagaStarted {
            context: ctx2.clone(),
            payload: Vec::new(),
        });
        assert!(
            matches!(
                res,
                Err(super::super::SagaBusPublishError::AdmissionRejected { .. })
            ),
            "start violating contract must be Err, got {res:?}"
        );
        assert!(bus.take_terminal_outcome_for_run(&ctx2).is_none());
    }

    #[test]
    fn bound_step_cannot_receive_progress_before_workflow_registration() {
        let bus = SagaChoreographyBus::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        bus.subscribe_workflow_step_fn("order_lifecycle", "create_order", move |_| {
            observed.fetch_add(1, Ordering::Relaxed);
            true
        })
        .unwrap();
        let completion = SagaChoreographyEvent::step_completed(
            context("risk_check", 90124),
            vec![],
            vec![],
            false,
        );
        let result = bus.publish_strict(completion);
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert!(matches!(
            result,
            Err(SagaBusPublishError::AdmissionRejected { .. })
        ));
    }

    #[test]
    fn external_terminal_before_workflow_registration_cannot_affect_cache() {
        let bus = SagaChoreographyBus::new();
        let ctx = context("create_order", 90123);
        let failure = SagaChoreographyEvent::saga_failed_default(ctx.clone(), "early".into());
        assert!(matches!(
            bus.publish_strict(failure),
            Err(SagaBusPublishError::AdmissionRejected { .. })
        ));
        assert!(bus.take_terminal_outcome_for_run(&ctx).is_none());
    }

    #[test]
    fn delivery_shortfall_counts_workflow_roles_without_observers() {
        crate::define_saga_workflow_contract! {
            struct Quorum {
                saga_type: "order_lifecycle",
                first_step: risk_check,
                failure_authority: any,
                success_criteria: quorum (2, [risk_check, manual_review, backup]),
                overall_timeout_ms: 10_000,
                stalled_timeout_ms: 5_000,
                steps: {
                    risk_check => { participant: "risk-engine", depends_on: on_start },
                    manual_review => { participant: "risk-human", depends_on: on_start },
                    backup => { participant: "backup-engine", depends_on: on_start }
                }
            }
        }
        fn check<C: SagaWorkflowContract>(required: u32) {
            let bus = SagaChoreographyBus::new();
            bus.register_workflow_contract_provider::<C>().unwrap();
            for step in C::steps() {
                bus.subscribe_workflow_step_fn(C::saga_type(), step.step_name, move |_| {
                    required == 2 && step.step_name == "risk_check"
                })
                .unwrap();
            }
            for _ in 0..4 {
                bus.subscribe_checked_fn(C::saga_type(), |_| true).unwrap();
            }
            bus.attach_terminal_resolver_for_contract::<C>("diagnostic")
                .unwrap();
            let err = bus
                .publish_strict(SagaChoreographyEvent::SagaStarted {
                    context: context(C::first_step(), 90054),
                    payload: Vec::new(),
                })
                .unwrap_err();
            let SagaBusPublishError::RequiredPathDeliveryShortfall {
                attempted,
                delivered,
                required_min_delivered,
                required_path,
                ..
            } = err
            else {
                panic!("unexpected error: {err:?}")
            };
            assert_eq!(attempted, C::steps().len() as u32);
            assert_eq!(delivered, required - 1);
            assert_eq!(required_min_delivered, required);
            assert!(required_path.contains("manual_review(risk-human)"));
            assert!(required_path.contains("missing="));
        }
        check::<AnyOfOrderLifecycleContract>(1);
        check::<Quorum>(2);
    }

    #[test]
    fn publish_strict_reports_required_path_delivery_shortfall() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<MultiStepOrderLifecycleContract>()
            .expect("workflow contract registration should succeed");
        bus.subscribe_workflow_step_fn("order_lifecycle", "risk_check", |_| true)
            .expect("risk_check binding should succeed");
        bus.subscribe_workflow_step_fn("order_lifecycle", "create_order", |event| {
            !matches!(event, SagaChoreographyEvent::StepCompleted { .. })
        })
        .expect("create_order binding should succeed");
        bus.attach_terminal_resolver_for_contract::<MultiStepOrderLifecycleContract>(
            "test-resolver",
        )
        .expect("terminal resolver should attach");

        let ctx = context("risk_check", 90053);
        bus.publish_strict(SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: Vec::new(),
        })
        .unwrap();
        let err = bus
            .publish_strict(SagaChoreographyEvent::StepCompleted {
                context: ctx,
                output: Vec::new(),
                saga_input: Vec::new(),
                compensation_available: false,
                has_declared_effect: false,
            })
            .expect_err("strict publish should report required path shortfall");
        let super::super::SagaBusPublishError::RequiredPathDeliveryShortfall {
            step_name,
            event_type: "step_completed",
            required_min_delivered: 2,
            required_path,
            ..
        } = err
        else {
            panic!("unexpected publish error: {err:?}");
        };
        assert_eq!(step_name.as_ref(), "risk_check");
        assert_eq!(
            required_path.as_ref(),
            "create_order(order-manager),risk_check(risk-engine) missing=create_order"
        );
    }

    struct DeniedRequiredStepContract;

    impl SagaWorkflowContract for DeniedRequiredStepContract {
        fn saga_type() -> &'static str {
            "order_lifecycle"
        }

        fn first_step() -> &'static str {
            "create_order"
        }

        fn steps() -> &'static [SagaWorkflowStepContract] {
            &[SagaWorkflowStepContract {
                step_name: "create_order",
                participant_id: "order-manager",
                depends_on: DependencySpec::OnSagaStart,
            }]
        }

        fn terminal_policy() -> TerminalPolicy {
            let mut denied = HashSet::new();
            denied.insert("create_order".into());
            let mut required_steps = HashSet::new();
            required_steps.insert("create_order".into());
            TerminalPolicy {
                saga_type: "order_lifecycle".into(),
                policy_id: "order_lifecycle/denied-required".into(),
                failure_authority: FailureAuthority::DenySteps(denied),
                success_criteria: SuccessCriteria::AllOf(required_steps),
                overall_timeout: Duration::from_secs(30),
                stalled_timeout: Duration::from_secs(30),
                workflow_steps: std::borrow::Cow::Borrowed(Self::steps()),
            }
        }
    }

    #[test]
    fn workflow_contract_rejects_terminal_required_step_without_failure_authority() {
        let bus = SagaChoreographyBus::new();
        let err = bus
            .register_workflow_contract_provider::<DeniedRequiredStepContract>()
            .expect_err("required terminal step denied failure authority must be rejected");
        assert!(
            err.to_string()
                .contains("terminal required step lacks failure authority"),
            "unexpected error: {err}"
        );
        assert!(
            err.to_string().contains("required_step=create_order"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn subscribe_workflow_step_rejects_undeclared_step_with_contract() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<OrderLifecycleContract>()
            .expect("workflow contract registration should succeed");

        let err = bus
            .subscribe_workflow_step_fn("order_lifecycle", "risk_check", |_| true)
            .expect_err("undeclared step should be rejected");
        assert!(
            err.to_string()
                .contains("bound workflow step is not declared by contract"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn register_workflow_contract_rejects_prebound_unknown_steps_without_partial_registration() {
        let bus = SagaChoreographyBus::new();
        bus.subscribe_workflow_step_fn("order_lifecycle", "undeclared_step", |_| true)
            .expect("prebinding without contract should succeed");

        let err = bus
            .register_workflow_contract_provider::<OrderLifecycleContract>()
            .expect_err("contract registration should fail on unknown prebound steps");
        assert!(
            err.to_string()
                .contains("bound step set contains steps not declared by workflow contract"),
            "unexpected error: {err}"
        );
        assert!(
            err.to_string().contains("unknown_steps=undeclared_step"),
            "unexpected error payload: {err}"
        );

        let ctx = context("create_order", 9006);
        let waiter = register_run_waiter(&bus, &ctx);
        let Err(SagaBusPublishError::AdmissionRejected { reason, .. }) =
            bus.publish_strict(SagaChoreographyEvent::SagaStarted {
                context: ctx.clone(),
                payload: Vec::new(),
            })
        else {
            panic!("expected AdmissionRejected after failed contract registration");
        };
        assert!(
            reason.contains("terminal policy is required before saga start"),
            "failed registration must not partially register policy/contract, got: {reason}"
        );
        assert!(bus.take_terminal_outcome_for_run(&ctx).is_none());
        let reply = waiter
            .recv_timeout(Duration::from_millis(500))
            .expect("waiter should receive rejection")
            .expect("ask should succeed");
        assert!(matches!(reply, Err(SagaReplyError::StartRejected { .. })));
    }

    #[test]
    fn register_workflow_contract_rejects_policy_saga_type_mismatch() {
        let bus = SagaChoreographyBus::new();
        let err = bus
            .register_workflow_contract_provider::<MismatchedPolicySagaTypeContract>()
            .expect_err("registration should fail for policy saga type mismatch");
        assert!(
            err.to_string()
                .contains("workflow contract saga_type mismatch"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn subscribe_workflow_step_rejects_empty_values() {
        let bus = SagaChoreographyBus::new();
        let err = bus
            .subscribe_workflow_step_fn("", "create_order", |_| true)
            .expect_err("empty saga_type must be rejected");
        assert!(
            err.to_string()
                .contains("saga_type and step_name must be non-empty"),
            "unexpected error: {err}"
        );

        let err = bus
            .subscribe_workflow_step_fn("order_lifecycle", "", |_| true)
            .expect_err("empty step_name must be rejected");
        assert!(
            err.to_string()
                .contains("saga_type and step_name must be non-empty"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn watchdog_times_out_stalled_saga_without_new_events() {
        crate::define_saga_workflow_contract! {
            struct WatchdogOrder {
                saga_type: "order_lifecycle",
                first_step: risk_check,
                failure_authority: any,
                success_criteria: all_of [create_order],
                overall_timeout_ms: 5_000,
                stalled_timeout_ms: 120,
                steps: {
                    risk_check => { participant: "risk-engine", depends_on: on_start },
                    create_order => { participant: "order-manager", depends_on: after [risk_check] }
                }
            }
        }
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<WatchdogOrder>()
            .unwrap();
        for step in WatchdogOrder::steps() {
            bus.subscribe_workflow_step_fn("order_lifecycle", step.step_name, |_| true)
                .unwrap();
        }
        bus.attach_terminal_resolver_for_contract::<WatchdogOrder>("terminal-resolver")
            .unwrap();
        let _risk_sub = bus
            .subscribe_checked_fn("order_lifecycle", |_event| true)
            .unwrap();
        let _order_sub = bus
            .subscribe_checked_fn("order_lifecycle", |_event| true)
            .unwrap();
        let ctx = context("risk_check", 8_001);
        let _ = bus.publish_best_effort(SagaChoreographyEvent::SagaStarted {
            context: ctx.clone(),
            payload: Vec::new(),
        });

        let deadline = Instant::now() + Duration::from_secs(2);
        let mut outcome = None;
        while Instant::now() < deadline {
            if let Some(found) = bus.take_terminal_outcome_for_run(&ctx) {
                outcome = Some(found);
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }

        let Some(SagaTerminalOutcome::Failed { reason, .. }) = outcome else {
            panic!("expected stalled terminal failure, got: {outcome:?}");
        };
        assert!(
            reason.as_ref().contains("stalled_timeout"),
            "expected stalled_timeout reason, got: {reason}"
        );
    }

    #[test]
    fn rollback_succeeds_when_downstream_forward_step_is_dead() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<DurableMultiStepContract>()
            .unwrap();
        let (comp_tx, comp_rx) = mpsc::channel();
        bus.subscribe_workflow_step_fn("durable_multi_step", "first_effect", move |event| {
            if matches!(event, SagaChoreographyEvent::CompensationRequested { .. }) {
                let _ = comp_tx.send(());
            }
            true
        })
        .unwrap();
        bus.subscribe_workflow_step_fn("durable_multi_step", "second_effect", |_| true)
            .unwrap();
        let finalize_sub = bus
            .subscribe_workflow_step_fn("durable_multi_step", "finalize", |_| true)
            .unwrap();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        bus.attach_durable_terminal_resolver_for_contract::<DurableMultiStepContract, _>(
            "rollback-test",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery("durable_multi_step")
            .unwrap();

        let now = SagaContext::now_millis();
        let start_ctx = SagaContext {
            saga_id: SagaId::new(981_001),
            saga_type: "durable_multi_step".into(),
            step_name: "first_effect".into(),
            correlation_id: 981_001,
            causation_id: 981_001,
            trace_id: 981_001,
            step_index: 0,
            attempt: 0,
            initiator_peer_id: [0; 32],
            saga_started_at_millis: now,
            event_timestamp_millis: now,
        };
        bus.publish_strict(SagaChoreographyEvent::SagaStarted {
            context: start_ctx.clone(),
            payload: Vec::new(),
        })
        .unwrap();
        bus.publish_strict(SagaChoreographyEvent::StepCompleted {
            context: start_ctx.clone(),
            output: Vec::new(),
            saga_input: Vec::new(),
            compensation_available: true,
            has_declared_effect: false,
        })
        .unwrap();

        assert!(bus.unsubscribe(finalize_sub));

        bus.publish_strict(SagaChoreographyEvent::StepFailed {
            context: start_ctx.next_step_unchecked("second_effect"),
            participant_id: "second-participant".into(),
            error_code: None,
            error: "downstream boom".into(),
            requires_compensation: true,
        })
        .expect("StepFailed must not quarantine when downstream forward step is dead");

        comp_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("compensation owner must receive CompensationRequested");

        bus.publish_strict(SagaChoreographyEvent::CompensationCompleted {
            context: start_ctx.next_step_unchecked("first_effect"),
        })
        .expect("CompensationCompleted must not quarantine when downstream forward step is dead");

        let deadline = Instant::now() + Duration::from_secs(2);
        let mut outcome = None;
        while Instant::now() < deadline {
            if let Some(found) = bus.take_terminal_outcome_for_run(&start_ctx) {
                outcome = Some(found);
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        assert!(
            matches!(outcome, Some(SagaTerminalOutcome::Failed { .. })),
            "expected SagaFailed after rollback, got {outcome:?}"
        );
    }

    #[test]
    fn invalid_start_with_missing_binding_leaves_no_unresolved_durable_run() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<MultiStepOrderLifecycleContract>()
            .unwrap();
        bus.subscribe_workflow_step_fn("order_lifecycle", "risk_check", |_| true)
            .unwrap();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        bus.attach_durable_terminal_resolver_for_contract::<MultiStepOrderLifecycleContract, _>(
            "invalid-start-test",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery("order_lifecycle")
            .unwrap();

        let ctx = context("risk_check", 981_002);
        let err = bus
            .publish_strict(SagaChoreographyEvent::SagaStarted {
                context: ctx.clone(),
                payload: Vec::new(),
            })
            .unwrap_err();
        assert!(matches!(
            err,
            super::super::SagaBusPublishError::AdmissionRejected { .. }
        ));
        assert!(bus.take_terminal_outcome_for_run(&ctx).is_none());
        let mut unresolved = Vec::new();
        journal
            .visit_unresolved_runs_for_saga_type(ctx.saga_type.as_ref(), &mut |entry| {
                unresolved.push(entry.clone());
                Ok(())
            })
            .unwrap();
        assert!(
            unresolved.is_empty(),
            "rejected invalid start must leave zero unresolved runs, found {}",
            unresolved.len()
        );
        assert!(
            journal.read_all().unwrap().is_empty(),
            "rejected invalid start must not journal an orphaned SagaStarted"
        );
    }

    #[test]
    fn shared_durable_journal_isolates_multiple_saga_types() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let order_bus = SagaChoreographyBus::new();
        order_bus
            .register_workflow_contract_provider::<OrderLifecycleContract>()
            .unwrap();
        order_bus
            .subscribe_workflow_step_fn("order_lifecycle", "create_order", |_| true)
            .unwrap();
        order_bus
            .attach_durable_terminal_resolver_for_contract::<OrderLifecycleContract, _>(
                "shared-order",
                Arc::clone(&journal),
            )
            .unwrap();
        let same_bus_err = order_bus
            .attach_durable_terminal_resolver_for_contract::<DurableMultiStepContract, _>(
                "shared-multi",
                Arc::clone(&journal),
            )
            .unwrap_err();
        assert!(
            same_bus_err
                .to_string()
                .contains("already used by saga_type=order_lifecycle"),
            "{same_bus_err}"
        );
        order_bus
            .activate_terminal_resolver_recovery("order_lifecycle")
            .unwrap();

        let multi_bus = SagaChoreographyBus::new();
        multi_bus
            .register_workflow_contract_provider::<DurableMultiStepContract>()
            .unwrap();
        for step in ["first_effect", "second_effect", "finalize"] {
            multi_bus
                .subscribe_workflow_step_fn("durable_multi_step", step, |_| true)
                .unwrap();
        }
        assert!(
            multi_bus
                .attach_durable_terminal_resolver_for_contract::<DurableMultiStepContract, _>(
                    "shared-multi",
                    Arc::clone(&journal),
                )
                .is_err()
        );

        let now = SagaContext::now_millis();
        let shared_id = SagaId::new(981_003);
        let order_ctx = SagaContext {
            saga_id: shared_id,
            saga_type: "order_lifecycle".into(),
            step_name: "create_order".into(),
            correlation_id: shared_id.get(),
            causation_id: shared_id.get(),
            trace_id: shared_id.get(),
            step_index: 0,
            attempt: 0,
            initiator_peer_id: [0; 32],
            saga_started_at_millis: now,
            event_timestamp_millis: now,
        };
        let multi_ctx = SagaContext {
            saga_type: "durable_multi_step".into(),
            step_name: "first_effect".into(),
            ..order_ctx.clone()
        };
        order_bus
            .publish_strict(SagaChoreographyEvent::SagaStarted {
                context: order_ctx.clone(),
                payload: Vec::new(),
            })
            .unwrap();
        assert!(order_bus.detach_terminal_resolver("order_lifecycle"));
        multi_bus
            .attach_durable_terminal_resolver_for_contract::<DurableMultiStepContract, _>(
                "shared-multi",
                Arc::clone(&journal),
            )
            .unwrap();
        multi_bus
            .activate_terminal_resolver_recovery("durable_multi_step")
            .unwrap();

        multi_bus
            .publish_strict(SagaChoreographyEvent::SagaStarted {
                context: multi_ctx.clone(),
                payload: Vec::new(),
            })
            .unwrap();

        assert!(multi_bus.detach_terminal_resolver("durable_multi_step"));
        let reattach_order_bus = SagaChoreographyBus::new();
        reattach_order_bus
            .attach_durable_terminal_resolver_for_contract::<OrderLifecycleContract, _>(
                "shared-order",
                Arc::clone(&journal),
            )
            .expect("order_lifecycle resolver must attach from shared journal");
        assert!(reattach_order_bus.detach_terminal_resolver("order_lifecycle"));
        let reattach_multi_bus = SagaChoreographyBus::new();
        reattach_multi_bus
            .attach_durable_terminal_resolver_for_contract::<DurableMultiStepContract, _>(
                "shared-multi",
                Arc::clone(&journal),
            )
            .expect("durable_multi_step resolver must attach from shared journal");
    }

    #[test]
    fn start_overload_refuses_before_journaling_or_fanout() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<OrderLifecycleContract>()
            .unwrap();
        let fanned_out = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&fanned_out);
        bus.subscribe_workflow_step_fn("order_lifecycle", "create_order", move |event| {
            if matches!(event, SagaChoreographyEvent::SagaStarted { .. }) {
                counter.fetch_add(1, Ordering::SeqCst);
            }
            true
        })
        .unwrap();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        bus.attach_durable_terminal_resolver_for_contract::<OrderLifecycleContract, _>(
            "overload-test",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery("order_lifecycle")
            .unwrap();

        let gate = bus.gate("order_lifecycle").unwrap();
        gate.backlog.store(
            super::super::DURABLE_RESOLVER_START_BACKLOG_LIMIT,
            Ordering::Release,
        );

        let err = bus
            .publish_strict(SagaChoreographyEvent::SagaStarted {
                context: context("create_order", 981_004),
                payload: Vec::new(),
            })
            .unwrap_err();
        let super::super::SagaBusPublishError::AdmissionRejected { reason, .. } = err else {
            panic!("expected AdmissionRejected on overload, got {err:?}");
        };
        assert!(
            reason.contains("terminal resolver is overloaded; retry later"),
            "unexpected reason: {reason}"
        );
        assert_eq!(fanned_out.load(Ordering::SeqCst), 0);
        assert!(journal.read_all().unwrap().is_empty());
    }

    #[test]
    fn saga_bus_config_builders_and_with_config_apply_settings() {
        let config = SagaBusConfig::default()
            .with_admission_capacity(16)
            .with_terminal_retention_limit(4)
            .with_watchdog_tick_interval(Duration::from_millis(25))
            .with_terminal_latch_retention(2)
            .with_waiter_ttl(Duration::from_secs(10));
        let bus = SagaChoreographyBus::with_config(config.clone());
        assert_eq!(bus.inner.config, config);

        // Ordinary retention cap of 4 evicts oldest.
        let mut ctxs = Vec::new();
        for id in 1..=6u64 {
            let ctx = SagaContext {
                step_name: TERMINAL_RESOLVER_STEP.into(),
                ..context("create_order", id)
            };
            let _ = bus.publish_from_resolver(SagaChoreographyEvent::SagaCompleted {
                context: ctx.clone(),
            });
            ctxs.push(ctx);
        }
        assert!(bus.take_terminal_outcome_for_run(&ctxs[0]).is_none());
        assert!(matches!(
            bus.take_terminal_outcome_for_run(&ctxs[5]),
            Some(SagaTerminalOutcome::Completed { .. })
        ));

        // Quarantine latch retention cap of 2 bounds tombstones too.
        let mut qctxs = Vec::new();
        for id in 10..=13u64 {
            let ctx = SagaContext {
                step_name: TERMINAL_RESOLVER_STEP.into(),
                ..context("create_order", id)
            };
            let _ = bus.publish_from_resolver(SagaChoreographyEvent::SagaQuarantined {
                context: ctx.clone(),
                reason: "bounded".into(),
                step: "create_order".into(),
                participant_id: "p".into(),
            });
            qctxs.push(ctx);
        }
        assert!(bus.take_terminal_outcome_for_run(&qctxs[0]).is_none());
        assert!(matches!(
            bus.take_terminal_outcome_for_run(&qctxs[3]),
            Some(SagaTerminalOutcome::Quarantined { .. })
        ));
    }
}

#[cfg(test)]
mod admission_tests {
    //! Bounded admission index, journal-authoritative reload and successful
    //! versus failed terminal-phase fencing, all through a real bus.

    use std::collections::HashSet;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    use crate::{
        AcceptedStepTimeoutOutcome, DependencySpec, FailureAuthority,
        InMemoryTerminalResolverJournal, SagaChoreographyEvent, SagaContext, SagaId,
        SagaTerminalOutcome, SagaWorkflowContract, SagaWorkflowStepContract, StepExecutionId,
        SuccessCriteria, TERMINAL_RESOLVER_STEP, TerminalPolicy, TerminalResolverJournal,
        TerminalResolverJournalEntry, TerminalResolverJournalError,
    };

    use super::super::admission::{
        AdmissionIndex, AdmissionLimits, KnownRun, ResolverGate, RunPhase,
    };
    use super::super::ingress::{IngressOrder, ResolverIngress};
    use super::super::resolver_actor::{TerminalResolverActor, TerminalResolverTell};
    use super::super::{SagaBusConfig, SagaBusPublishError, SagaChoreographyBus};
    use crate::events::{SagaReplyToHandle, SagaReplyToResult};
    use icanact_core::local_sync;

    /// Registers a run-scoped waiter from an off-actor probe.
    fn register_pending_reply(
        bus: SagaChoreographyBus,
        context: &SagaContext,
    ) -> (
        local_sync::PendingAsk<SagaReplyToResult>,
        local_sync::mpsc::ActorHandle,
    ) {
        let context = context.clone();
        let (probe_addr, probe_handle) = local_sync::mpsc::spawn(
            8,
            |(bus, context, reply): (SagaChoreographyBus, SagaContext, SagaReplyToHandle)| {
                let _ = bus.register_terminal_reply_for_run(&context, reply);
            },
        );
        let pending = probe_addr
            .ask_delegated(|reply| (bus, context, reply))
            .expect("pending reply should be registered");
        (pending, probe_handle)
    }

    struct Chain;
    impl SagaWorkflowContract for Chain {
        fn saga_type() -> &'static str {
            "adm_chain"
        }
        fn first_step() -> &'static str {
            "a"
        }
        fn steps() -> &'static [SagaWorkflowStepContract] {
            &[
                SagaWorkflowStepContract {
                    step_name: "a",
                    participant_id: "a",
                    depends_on: DependencySpec::OnSagaStart,
                },
                SagaWorkflowStepContract {
                    step_name: "b",
                    participant_id: "b",
                    depends_on: DependencySpec::After("a"),
                },
            ]
        }
        fn terminal_policy() -> TerminalPolicy {
            let mut required: HashSet<Box<str>> = HashSet::new();
            required.insert("b".into());
            TerminalPolicy::new_unchecked(
                "adm_chain".into(),
                "adm_chain/policy".into(),
                FailureAuthority::AnyParticipant,
                SuccessCriteria::AllOf(required),
                Duration::from_secs(60),
                Duration::from_secs(60),
                Self::steps(),
            )
        }
    }

    struct AnyOf;
    impl SagaWorkflowContract for AnyOf {
        fn saga_type() -> &'static str {
            "adm_any"
        }
        fn first_step() -> &'static str {
            "a"
        }
        fn steps() -> &'static [SagaWorkflowStepContract] {
            &[
                SagaWorkflowStepContract {
                    step_name: "a",
                    participant_id: "a",
                    depends_on: DependencySpec::OnSagaStart,
                },
                SagaWorkflowStepContract {
                    step_name: "b",
                    participant_id: "b",
                    depends_on: DependencySpec::OnSagaStart,
                },
            ]
        }
        fn terminal_policy() -> TerminalPolicy {
            let mut any: HashSet<Box<str>> = HashSet::new();
            any.insert("a".into());
            any.insert("b".into());
            TerminalPolicy::new_unchecked(
                "adm_any".into(),
                "adm_any/policy".into(),
                FailureAuthority::AnyParticipant,
                SuccessCriteria::AnyOf(any),
                Duration::from_secs(60),
                Duration::from_secs(60),
                Self::steps(),
            )
        }
    }

    /// Journal that counts history scans and per-saga lookups, and can fail them.
    #[derive(Default)]
    pub(super) struct LookupJournal {
        inner: InMemoryTerminalResolverJournal,
        history_scans: AtomicUsize,
        lookups: AtomicUsize,
        fail_lookup: AtomicBool,
        pub(super) fail_append: AtomicBool,
        pub(super) append_failures: AtomicUsize,
    }

    impl TerminalResolverJournal for LookupJournal {
        fn append(
            &self,
            event: SagaChoreographyEvent,
        ) -> Result<u64, TerminalResolverJournalError> {
            if self.fail_append.load(Ordering::SeqCst) {
                self.append_failures.fetch_add(1, Ordering::SeqCst);
                return Err(TerminalResolverJournalError::Storage("append down".into()));
            }
            self.inner.append(event)
        }
        fn append_batch(
            &self,
            events: &[SagaChoreographyEvent],
        ) -> Result<Vec<u64>, TerminalResolverJournalError> {
            if !events.is_empty() && self.fail_append.load(Ordering::SeqCst) {
                self.append_failures.fetch_add(1, Ordering::SeqCst);
                return Err(TerminalResolverJournalError::Storage("append down".into()));
            }
            self.inner.append_batch(events)
        }
        fn read_all(
            &self,
        ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
            self.history_scans.fetch_add(1, Ordering::SeqCst);
            self.inner.read_all()
        }
        fn read_saga_for_type_bounded(
            &self,
            saga_type: &str,
            saga_id: SagaId,
            max_entries: usize,
        ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
            self.lookups.fetch_add(1, Ordering::SeqCst);
            if self.fail_lookup.load(Ordering::SeqCst) {
                return Err(TerminalResolverJournalError::Storage("lookup down".into()));
            }
            self.inner
                .read_saga_for_type_bounded(saga_type, saga_id, max_entries)
        }
        fn visit_unresolved_runs_for_saga_type(
            &self,
            saga_type: &str,
            visitor: &mut dyn FnMut(
                &TerminalResolverJournalEntry,
            ) -> Result<(), TerminalResolverJournalError>,
        ) -> Result<(), TerminalResolverJournalError> {
            self.history_scans.fetch_add(1, Ordering::SeqCst);
            self.inner
                .visit_unresolved_runs_for_saga_type(saga_type, visitor)
        }
        delegate_journal!(inner: max_run_start_millis, maintenance);
    }

    type Seen = Arc<Mutex<Vec<SagaChoreographyEvent>>>;

    fn count(seen: &Seen, pred: impl Fn(&SagaChoreographyEvent) -> bool) -> usize {
        seen.lock().unwrap().iter().filter(|e| pred(e)).count()
    }

    fn is_start(e: &SagaChoreographyEvent) -> bool {
        matches!(e, SagaChoreographyEvent::SagaStarted { .. })
    }
    fn is_completed(e: &SagaChoreographyEvent) -> bool {
        matches!(e, SagaChoreographyEvent::SagaCompleted { .. })
    }
    fn is_quarantined(e: &SagaChoreographyEvent) -> bool {
        matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })
    }

    fn ctx(saga_type: &str, id: u64, step: &str, started_at: u64) -> SagaContext {
        SagaContext {
            saga_id: SagaId::new(id),
            saga_type: saga_type.into(),
            step_name: step.into(),
            correlation_id: id,
            causation_id: 0,
            trace_id: id,
            step_index: 0,
            attempt: 0,
            initiator_peer_id: [0; 32],
            saga_started_at_millis: started_at,
            event_timestamp_millis: started_at,
        }
    }

    fn started(c: &SagaContext) -> SagaChoreographyEvent {
        SagaChoreographyEvent::SagaStarted {
            context: c.clone(),
            payload: vec![1],
        }
    }

    fn completed(
        c: &SagaContext,
        step: &str,
        trace: u64,
        compensable: bool,
    ) -> SagaChoreographyEvent {
        let mut context = c.next_step_unchecked(step);
        context.trace_id = trace;
        SagaChoreographyEvent::StepCompleted {
            context,
            output: vec![1],
            saga_input: vec![1],
            compensation_available: compensable,
            has_declared_effect: false,
        }
    }

    fn accepted(c: &SagaContext, step: &str, execution: &str) -> SagaChoreographyEvent {
        SagaChoreographyEvent::StepAccepted {
            context: c.next_step_unchecked(step),
            participant_id: step.into(),
            execution_id: StepExecutionId::new(execution),
            deadline_at_millis: u64::MAX / 2,
            hard_deadline_at_millis: u64::MAX / 2,
            timeouts_enabled: true,
            timeout_outcome: AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: true,
            },
            compensation_available: true,
        }
    }

    fn saga_failed(c: &SagaContext) -> SagaChoreographyEvent {
        SagaChoreographyEvent::SagaFailed {
            context: c.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "ordinary".into(),
            failure: None,
        }
    }

    fn wait_until(limit: Duration, mut pred: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + limit;
        while Instant::now() < deadline {
            if pred() {
                return true;
            }
            thread::sleep(Duration::from_millis(5));
        }
        pred()
    }

    fn bus_with<C: SagaWorkflowContract>(
        journal: Option<Arc<dyn TerminalResolverJournal>>,
        limits: AdmissionLimits,
    ) -> (SagaChoreographyBus, Seen) {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<C>().unwrap();
        for step in C::steps() {
            bus.subscribe_workflow_step_fn(C::saga_type(), step.step_name, |_| true)
                .unwrap();
        }
        let seen: Seen = Arc::default();
        let sink = Arc::clone(&seen);
        bus.subscribe_checked_fn(C::saga_type(), move |event| {
            sink.lock().unwrap().push(event.clone());
            true
        })
        .unwrap();
        for _ in 0..3 {
            bus.subscribe_checked_fn(C::saga_type(), |_| true).unwrap();
        }
        let durable = journal.is_some();
        bus.attach_terminal_resolver_inner(C::terminal_policy(), "qa", journal, limits)
            .unwrap();
        if durable {
            bus.activate_terminal_resolver_recovery(C::saga_type())
                .unwrap();
        }
        (bus, seen)
    }

    fn limits(max_ids: usize, max_fingerprints: usize) -> AdmissionLimits {
        AdmissionLimits {
            max_ids,
            max_fingerprints,
        }
    }

    fn resident(bus: &SagaChoreographyBus, saga_type: &str) -> (usize, usize) {
        let gate = bus
            .read_state()
            .runtimes
            .get(saga_type)
            .map(|r| Arc::clone(&r.gate))
            .unwrap();
        let index = gate.index();
        (index.resident_ids(), index.fingerprint_count())
    }

    #[test]
    fn recovery_isolates_progress_without_a_start_and_preserves_closed_fences() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let now = SagaContext::now_millis();
        let closed = ctx(Chain::saga_type(), 818, "a", now - 1);
        let orphan = ctx(Chain::saga_type(), 818, "a", now);
        let healthy = ctx(Chain::saga_type(), 819, "a", now);
        journal
            .append_batch(&[
                SagaChoreographyEvent::SagaCompleted {
                    context: closed.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                },
                completed(&orphan, "a", 1, true),
                started(&healthy),
                completed(&orphan, "b", 2, true),
                completed(&healthy, "a", 3, false),
                completed(&healthy, "b", 4, false),
            ])
            .unwrap();

        let (bus, seen) = bus_with::<Chain>(Some(journal.clone()), limits(8, 32));
        assert!(matches!(
            bus.take_terminal_outcome_for_run(&orphan),
            Some(SagaTerminalOutcome::Quarantined { .. })
        ));
        assert!(matches!(
            bus.take_terminal_outcome_for_run(&healthy),
            Some(SagaTerminalOutcome::Completed { .. })
        ));
        assert_eq!(count(&seen, is_quarantined), 1);
        assert_eq!(count(&seen, is_completed), 1);
        assert_eq!(bus.read_durable_run_events(&closed).unwrap().len(), 1);
        let before = journal.read_all().unwrap().len();
        let released = bus.release_waiter();
        drop(bus);
        assert!(released.wait_timeout(Duration::from_secs(5)));
        let (_bus, seen) = bus_with::<Chain>(Some(journal.clone()), limits(8, 32));
        assert!(seen.lock().unwrap().is_empty());
        assert_eq!(journal.read_all().unwrap().len(), before);
    }

    fn complete_chain(bus: &SagaChoreographyBus, c: &SagaContext, seen: &Seen, want: usize) {
        bus.publish_strict(started(c)).unwrap();
        bus.publish_strict(completed(c, "a", 1, true)).unwrap();
        bus.publish_strict(completed(c, "b", 2, true)).unwrap();
        assert!(
            wait_until(Duration::from_secs(5), || count(seen, is_completed) == want),
            "run {} completes",
            c.saga_id.get()
        );
    }

    fn rejected_reason(
        result: Result<icanact_core::local::PublishStats, SagaBusPublishError>,
    ) -> String {
        match result {
            Err(SagaBusPublishError::AdmissionRejected { reason, .. }) => reason.to_string(),
            other => panic!("expected admission rejection, got {other:?}"),
        }
    }

    fn enqueue_unadmitted_progress(bus: &SagaChoreographyBus, event: SagaChoreographyEvent) {
        let reason = rejected_reason(bus.publish_strict(event.clone()));
        assert!(reason.contains("unknown saga run"), "{reason}");

        // Exercise fallback fencing when unadmitted evidence reaches resolver ingress.
        let (resolver, gate) = {
            let state = bus.read_state();
            let runtime = &state.runtimes[event.context().saga_type()];
            (runtime.resolver_ref.clone(), Arc::clone(&runtime.gate))
        };
        gate.enqueue_ingest(
            &resolver,
            Box::new(ResolverIngress {
                kind: Default::default(),
                event,
                delivered_steps: HashSet::new(),
            }),
        )
        .unwrap();
    }

    #[test]
    fn progress_heavy_recovery_uses_row_budget_not_index_capacity() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let old = ctx("adm_chain", 77, "a", SagaContext::now_millis());
        let mut active = old.clone();
        active.saga_started_at_millis += 1;
        journal.append(started(&old)).unwrap();
        journal.append(saga_failed(&old)).unwrap();
        journal.append(started(&active)).unwrap();
        for _ in 0..14 {
            journal
                .append(accepted(&active, "a", "one-execution"))
                .unwrap();
        }
        let (bus, _) = bus_with::<Chain>(Some(journal), AdmissionLimits::with_capacity(2));
        assert_eq!(resident(&bus, "adm_chain"), (1, 1));
        let gate = bus.read_state().runtimes["adm_chain"].gate.clone();
        assert_eq!(gate.index().phase(&active), Some(RunPhase::Active));
    }

    #[test]
    fn progress_heavy_failed_run_reloads_after_eviction_and_completes_resident() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let failed = ctx("adm_chain", 78, "a", SagaContext::now_millis());
        journal.append(started(&failed)).unwrap();
        for _ in 0..15 {
            journal
                .append(accepted(&failed, "a", "one-execution"))
                .unwrap();
        }
        journal.append(saga_failed(&failed)).unwrap();
        let (bus, _) = bus_with::<Chain>(Some(journal.clone()), AdmissionLimits::with_capacity(2));
        let gate = bus.read_state().runtimes["adm_chain"].gate.clone();
        let mut index = gate.index();
        let mut woke = false;
        gate.ensure_resident(&mut index, failed.saga_id, &mut woke)
            .unwrap();
        // Force FIFO eviction by admitting two other ordinary closed runs.
        for id in [79, 80] {
            let other = ctx("adm_chain", id, "a", failed.saga_started_at_millis);
            assert!(index.observe_row(&started(&other)));
            assert!(index.observe_row(&saga_failed(&other)));
            index.make_room_for(None);
        }
        assert!(!index.contains(failed.saga_id));
        gate.ensure_resident(&mut index, failed.saga_id, &mut woke)
            .unwrap();
        assert_eq!(index.phase(&failed), Some(RunPhase::Failed));
        ResolverGate::complete_resident(
            journal.as_ref(),
            failed.saga_type.as_ref(),
            &mut index,
            failed.saga_id,
        )
        .unwrap();
        assert_eq!(index.fingerprint_count(), 1);
        assert!(!index.exceeds_capacity());
    }

    // ------------------------------------------------ successful siblings

    #[test]
    fn accepted_and_compensable_siblings_after_anyof_success_never_quarantine() {
        for durable in [false, true] {
            let journal: Option<Arc<dyn TerminalResolverJournal>> =
                durable.then(|| Arc::new(InMemoryTerminalResolverJournal::default()) as Arc<_>);
            let (bus, seen) = bus_with::<AnyOf>(journal, AdmissionLimits::default());
            let c = ctx("adm_any", 10, "a", SagaContext::now_millis());
            bus.publish_strict(started(&c)).unwrap();
            bus.publish_strict(completed(&c, "a", 1, true)).unwrap();
            assert!(wait_until(Duration::from_secs(3), || count(
                &seen,
                is_completed
            ) == 1));
            bus.publish_strict(accepted(&c, "b", "late-exec")).unwrap();
            bus.publish_strict(completed(&c, "b", 99, true)).unwrap();
            thread::sleep(Duration::from_millis(200));
            assert_eq!(count(&seen, is_quarantined), 0, "durable={durable}");
        }
    }

    #[test]
    fn new_accepted_effect_after_failure_still_escalates_once() {
        let journal = Arc::new(LookupJournal::default());
        let c = ctx("adm_chain", 11, "a", 1_000_000);
        journal.inner.append(started(&c)).unwrap();
        journal.inner.append(accepted(&c, "a", "known")).unwrap();
        journal.inner.append(saga_failed(&c)).unwrap();
        let (bus, seen) = bus_with::<Chain>(Some(journal), AdmissionLimits::default());
        bus.publish_strict(accepted(&c, "a", "known")).unwrap();
        thread::sleep(Duration::from_millis(150));
        assert_eq!(count(&seen, is_quarantined), 0, "known replay is quiet");
        bus.publish_strict(accepted(&c, "b", "new")).unwrap();
        assert!(wait_until(Duration::from_secs(3), || count(
            &seen,
            is_quarantined
        ) == 1));
    }

    // ------------------------------------------------------ bounded index

    #[test]
    fn ephemeral_ordinary_runs_evict_fifo() {
        let (bus, seen) = bus_with::<Chain>(None, limits(2, 1_000));
        let base = SagaContext::now_millis();
        for offset in 0..200 {
            complete_chain(
                &bus,
                &ctx("adm_chain", 21 + offset, "a", base),
                &seen,
                offset as usize + 1,
            );
            assert!(resident(&bus, "adm_chain").0 <= 2);
        }
    }

    #[test]
    fn fingerprint_budget_refuses_admission_and_is_released_by_success() {
        let (bus, seen) = bus_with::<Chain>(None, limits(100, 2));
        let base = SagaContext::now_millis();
        let first = ctx("adm_chain", 31, "a", base);
        bus.publish_strict(started(&first)).unwrap();
        // Acceptance and completion of a declared step each retain a fingerprint.
        bus.publish_strict(accepted(&first, "a", "attempt-a"))
            .unwrap();
        bus.publish_strict(completed(&first, "a", 1, true)).unwrap();
        assert!(wait_until(Duration::from_secs(3), || resident(
            &bus,
            "adm_chain"
        )
        .1 == 2));
        let reason = rejected_reason(bus.publish_strict(started(&ctx("adm_chain", 32, "a", base))));
        assert!(reason.contains("capacity"), "{reason}");
        // Non-compensable success adds no fingerprint at the exact hard budget.
        bus.publish_strict(completed(&first, "b", 3, false))
            .unwrap();
        assert!(wait_until(Duration::from_secs(3), || count(
            &seen,
            is_completed
        ) == 1));
        assert!(
            wait_until(Duration::from_secs(3), || resident(&bus, "adm_chain").1
                == 0),
            "a successful run retains no effect fingerprints"
        );
        bus.publish_strict(started(&ctx("adm_chain", 32, "a", base)))
            .expect("budget released");
    }

    #[test]
    fn lookup_journal_bounds_cache_and_reloads_fences_without_global_reads() {
        let journal = Arc::new(LookupJournal::default());
        let (bus, seen) = bus_with::<Chain>(
            Some(Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>),
            limits(3, 1_000),
        );
        let base = SagaContext::now_millis();
        for id in 100..112u64 {
            complete_chain(
                &bus,
                &ctx("adm_chain", id, "a", base),
                &seen,
                (id - 99) as usize,
            );
            thread::sleep(Duration::from_millis(30));
        }
        assert!(
            resident(&bus, "adm_chain").0 <= 4,
            "terminal fences are evicted, got {}",
            resident(&bus, "adm_chain").0
        );
        // Evicted run: replayed start is refused from the durable fence.
        let replay =
            rejected_reason(bus.publish_strict(started(&ctx("adm_chain", 100, "a", base))));
        assert!(replay.contains("replay"), "{replay}");
        // Reloading the evicted successful run fences stale progress before fanout.
        let late = ctx("adm_chain", 101, "a", base);
        let gate = Arc::clone(&bus.read_state().runtimes["adm_chain"].gate);
        assert!(!gate.index().contains(late.saga_id));
        let rows = journal.inner.read_all().unwrap().len();
        let outputs = count(&seen, |_| true);
        let lookups = journal.lookups.load(Ordering::SeqCst);
        let stats = bus
            .publish_strict(SagaChoreographyEvent::StepFailed {
                context: late.next_step_unchecked("a"),
                participant_id: "a".into(),
                error: "late".into(),
                error_code: None,
                requires_compensation: false,
            })
            .unwrap();
        assert_eq!((stats.attempted, stats.delivered), (0, 0));
        assert!(journal.lookups.load(Ordering::SeqCst) > lookups);
        assert!(!bus.evict_reconciled_quarantine(&late).unwrap());
        assert_eq!(journal.inner.read_all().unwrap().len(), rows);
        assert_eq!(
            count(&seen, |_| true),
            outputs,
            "stale progress stays out of subscriber callbacks"
        );
        assert_eq!(
            journal.history_scans.load(Ordering::SeqCst),
            1,
            "history streamed once at attach"
        );
    }

    #[test]
    fn evicted_success_replay_stays_successful_and_evicted_failure_still_escalates() {
        let journal = Arc::new(LookupJournal::default());
        let base = SagaContext::now_millis();
        let ok = ctx("adm_any", 201, "a", base);
        let (bus, seen) = bus_with::<AnyOf>(
            Some(Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>),
            limits(2, 1_000),
        );
        bus.publish_strict(started(&ok)).unwrap();
        bus.publish_strict(completed(&ok, "a", 1, true)).unwrap();
        assert!(wait_until(Duration::from_secs(3), || count(
            &seen,
            is_completed
        ) == 1));
        for id in 202..208u64 {
            let c = ctx("adm_any", id, "a", base);
            bus.publish_strict(started(&c)).unwrap();
            bus.publish_strict(completed(&c, "a", 1, true)).unwrap();
            assert!(wait_until(Duration::from_secs(3), || {
                count(&seen, is_completed) == (id - 200) as usize
            }));
            thread::sleep(Duration::from_millis(30));
        }
        bus.publish_strict(accepted(&ok, "b", "late")).unwrap();
        bus.publish_strict(completed(&ok, "b", 77, true)).unwrap();
        thread::sleep(Duration::from_millis(200));
        assert_eq!(count(&seen, is_quarantined), 0);
    }

    #[test]
    fn quarantine_replay_requires_a_readable_resolver_journal() {
        use crate::durability::{RecoveryCollectionError, publish_recovered_participant_events};
        let journal = Arc::new(LookupJournal::default());
        let (bus, seen) = bus_with::<Chain>(Some(journal.clone()), AdmissionLimits::default());
        let c = ctx("adm_chain", 302, "a", SagaContext::now_millis());
        bus.publish_strict(started(&c)).unwrap();
        let stop = SagaChoreographyEvent::SagaQuarantined {
            context: c.clone(),
            reason: "pending".into(),
            step: "a".into(),
            participant_id: "a".into(),
        };
        let mut support =
            crate::SagaParticipantSupport::new(crate::InMemoryParticipantStore::new());
        journal.fail_lookup.store(true, Ordering::SeqCst);
        let result = publish_recovered_participant_events(&mut support, &bus, vec![stop.clone()]);
        assert!(
            matches!(result,Err(RecoveryCollectionError::ReadResolverQuarantine { saga_id,.. }) if saga_id == c.saga_id)
        );
        assert_eq!(count(&seen, is_quarantined), 0);
        journal.fail_lookup.store(false, Ordering::SeqCst);
        assert_eq!(
            publish_recovered_participant_events(&mut support, &bus, vec![stop.clone()]).unwrap(),
            1
        );
        assert!(wait_until(Duration::from_secs(2), || bus
            .gate("adm_chain")
            .unwrap()
            .quarantine_durable(&c)));
        assert_eq!(
            publish_recovered_participant_events(&mut support, &bus, vec![stop]).unwrap(),
            0
        );
        assert_eq!(count(&seen, is_quarantined), 1);
    }

    #[test]
    fn journal_lookup_failure_refuses_admission_visibly_then_recovers() {
        let journal = Arc::new(LookupJournal::default());
        let (bus, seen) = bus_with::<Chain>(
            Some(Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>),
            AdmissionLimits::default(),
        );
        let c = ctx("adm_chain", 301, "a", SagaContext::now_millis());
        journal.fail_lookup.store(true, Ordering::SeqCst);
        let reason = rejected_reason(bus.publish_strict(started(&c)));
        assert!(reason.contains("lookup"), "{reason}");
        thread::sleep(Duration::from_millis(100));
        assert_eq!(
            count(&seen, is_start),
            0,
            "no fanout without proven history"
        );
        journal.fail_lookup.store(false, Ordering::SeqCst);
        bus.publish_strict(started(&c)).unwrap();
        assert!(wait_until(Duration::from_secs(2), || count(
            &seen, is_start
        ) == 1));
    }

    #[test]
    fn ephemeral_same_id_runs_remain_bounded() {
        let (bus, seen) = bus_with::<Chain>(None, limits(2, 1_000));
        let base = SagaContext::now_millis();
        for offset in 0..200 {
            complete_chain(
                &bus,
                &ctx("adm_chain", 450, "a", base + offset),
                &seen,
                offset as usize + 1,
            );
            assert!(resident(&bus, "adm_chain").0 <= 2);
        }
    }

    #[test]
    fn active_effect_fingerprints_cannot_grow_past_the_budget() {
        let (bus, seen) = bus_with::<Chain>(None, limits(10, 2));
        let c = ctx("adm_chain", 451, "a", SagaContext::now_millis());
        bus.publish_strict(started(&c)).unwrap();
        bus.publish_strict(accepted(&c, "a", "attempt-a")).unwrap();
        bus.publish_strict(completed(&c, "a", 1, true)).unwrap();
        bus.publish_strict(accepted(&c, "b", "attempt-b")).unwrap();
        assert!(
            wait_until(Duration::from_secs(3), || count(&seen, is_quarantined) == 1),
            "overflow of effect evidence must quarantine rather than silently grow"
        );
        assert!(resident(&bus, "adm_chain").1 <= 2);
        let later = ctx("adm_chain", 451, "a", c.saga_started_at_millis + 1);
        assert!(rejected_reason(bus.publish_strict(started(&later))).contains("quarantined"));
    }

    #[test]
    fn reloadable_eviction_never_discards_the_current_ids_old_run_fences() {
        let journal = Arc::new(LookupJournal::default());
        let (bus, seen) = bus_with::<Chain>(Some(journal), limits(2, 1_000));
        let base = SagaContext::now_millis();
        let old = ctx("adm_chain", 455, "a", base);
        complete_chain(&bus, &old, &seen, 1);
        complete_chain(&bus, &ctx("adm_chain", 456, "a", base), &seen, 2);
        let new = ctx("adm_chain", 455, "a", base + 1);
        bus.publish_strict(started(&new)).unwrap();
        let replay = rejected_reason(bus.publish_strict(started(&old)));
        assert!(
            replay.contains("replay"),
            "current id must keep its complete history: {replay}"
        );
        bus.publish_strict(completed(&old, "a", 99, true)).unwrap();
        thread::sleep(Duration::from_millis(100));
        assert_eq!(count(&seen, is_quarantined), 0);
        bus.publish_strict(completed(&new, "a", 1, true)).unwrap();
        bus.publish_strict(completed(&new, "b", 2, true)).unwrap();
        assert!(wait_until(Duration::from_secs(3), || count(
            &seen,
            is_completed
        ) == 3));
    }

    #[test]
    fn oversized_unresolved_restore_refuses_instead_of_exceeding_capacity() {
        let journal = Arc::new(LookupJournal::default());
        let base = SagaContext::now_millis();
        for id in 460..463 {
            journal
                .append(started(&ctx("adm_chain", id, "a", base)))
                .unwrap();
        }
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<Chain>().unwrap();
        for step in Chain::steps() {
            bus.subscribe_workflow_step_fn(Chain::saga_type(), step.step_name, |_| true)
                .unwrap();
        }
        let result = bus.attach_terminal_resolver_inner(
            Chain::terminal_policy(),
            "qa",
            Some(journal),
            limits(2, 2),
        );
        assert!(
            matches!(result, Err(ref reason) if reason.to_string().contains("capacity")),
            "cannot restore unresolved fences over the configured budget: {result:?}"
        );
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_bounded_cache_survives_eviction_compaction_and_reopen() {
        use crate::LmdbTerminalResolverJournal;
        let dir = tempfile::tempdir().unwrap();
        let base = SagaContext::now_millis();
        {
            let journal =
                Arc::new(LmdbTerminalResolverJournal::open(dir.path(), "adm_chain").unwrap());
            let (bus, seen) = bus_with::<Chain>(
                Some(Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>),
                limits(2, 1_000),
            );
            for id in 500..506u64 {
                complete_chain(
                    &bus,
                    &ctx("adm_chain", id, "a", base),
                    &seen,
                    (id - 499) as usize,
                );
                thread::sleep(Duration::from_millis(30));
            }
            assert!(journal.compact_terminal_detail(256).unwrap() > 0);
        }
        let journal = Arc::new(LmdbTerminalResolverJournal::open(dir.path(), "adm_chain").unwrap());
        let (bus, seen) = bus_with::<Chain>(
            Some(Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>),
            limits(2, 1_000),
        );
        for id in 500..506u64 {
            let reason =
                rejected_reason(bus.publish_strict(started(&ctx("adm_chain", id, "a", base))));
            assert!(reason.contains("replay"), "id {id}: {reason}");
        }
        bus.publish_strict(started(&ctx("adm_chain", 900, "a", base)))
            .expect("new ids are still admitted under a bounded cache");
        assert!(wait_until(Duration::from_secs(2), || count(
            &seen, is_start
        ) == 1));
    }
    // ------------------------------------------------- P2-2 reclamation

    fn index_with_failed_run(
        fingerprint_budget: usize,
        failed_id: u64,
    ) -> (AdmissionIndex, SagaContext) {
        let mut index = AdmissionIndex::durable(limits(100, fingerprint_budget));
        let failed = ctx("adm_chain", failed_id, "a", 1_000);
        assert!(index.observe(&started(&failed)));
        assert!(index.observe(&completed(&failed, "a", 1, true)));
        assert!(index.observe(&completed(&failed, "b", 2, true)));
        assert!(index.observe(&saga_failed(&failed)));
        (index, failed)
    }

    #[test]
    fn steady_state_failed_fingerprints_are_reclaimed_for_an_active_run() {
        let (mut index, _failed) = index_with_failed_run(3, 1);
        let active = ctx("adm_chain", 2, "a", 1_000);
        assert!(index.observe(&started(&active)));
        assert!(index.observe(&completed(&active, "a", 1, true)));
        assert_eq!(
            index.fingerprint_count(),
            3,
            "steady state sits at the budget"
        );
        assert!(
            index.observe(&completed(&active, "b", 2, true)),
            "a reloadable failed id must be reclaimed instead of quarantining a healthy run"
        );
        assert!(
            !index.contains(SagaId::new(1)),
            "failed id was evicted whole"
        );
        assert!(index.contains(SagaId::new(2)));
        assert_eq!(index.fingerprint_count(), 2);
    }

    #[test]
    fn reclamation_never_evicts_the_current_ids_complete_history() {
        let (mut index, failed) = index_with_failed_run(3, 1);
        // A newer run of the same id needs room; its own older failed run is protected.
        let newer = ctx("adm_chain", 1, "a", 2_000);
        assert!(index.observe(&started(&newer)));
        assert!(index.observe(&completed(&newer, "a", 1, true)));
        assert!(
            !index.observe(&completed(&newer, "b", 2, true)),
            "no safe room: visible failure, not a partial run vector"
        );
        assert!(
            index.run(&failed).is_some(),
            "older failed fence is still resident"
        );
        assert!(index.run(&newer).is_some());
    }

    #[test]
    fn transient_durable_overflow_recovers_when_capacity_returns() {
        let journal = Arc::new(LookupJournal::default());
        let (bus, seen) = bus_with::<Chain>(
            Some(Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>),
            limits(2, 1_000),
        );
        let base = SagaContext::now_millis();
        let first = ctx("adm_chain", 701, "a", base);
        bus.publish_strict(started(&first)).unwrap();
        bus.publish_strict(started(&ctx("adm_chain", 702, "a", base)))
            .unwrap();
        // Internal evidence of a run that cannot be represented is quarantined.
        enqueue_unadmitted_progress(
            &bus,
            completed(&ctx("adm_chain", 703, "a", base), "a", 1, false),
        );
        assert!(wait_until(Duration::from_secs(3), || count(
            &seen,
            is_quarantined
        ) >= 1));
        // Capacity genuinely returns when the first run resolves.
        bus.publish_strict(completed(&first, "a", 1, true)).unwrap();
        bus.publish_strict(completed(&first, "b", 2, true)).unwrap();
        assert!(wait_until(Duration::from_secs(3), || count(
            &seen,
            is_completed
        ) == 1));
        bus.publish_strict(started(&ctx("adm_chain", 704, "a", base)))
            .expect("durable overflow must not wedge admission once capacity returns");
    }

    #[test]
    fn delivery_fence_is_retried_even_when_resolver_ingress_is_full() {
        struct ParkJournal {
            inner: InMemoryTerminalResolverJournal,
            armed: AtomicBool,
            parked: std::sync::mpsc::Sender<()>,
            release: (Mutex<bool>, std::sync::Condvar),
        }
        impl ParkJournal {
            fn park_if_armed(&self) {
                if self.armed.swap(false, Ordering::SeqCst) {
                    self.parked.send(()).unwrap();
                    let (lock, wake) = &self.release;
                    let guard = lock.lock().unwrap();
                    drop(wake.wait_while(guard, |released| !*released).unwrap());
                }
            }
        }
        impl TerminalResolverJournal for ParkJournal {
            fn append(
                &self,
                event: SagaChoreographyEvent,
            ) -> Result<u64, TerminalResolverJournalError> {
                self.park_if_armed();
                self.inner.append(event)
            }
            fn append_batch(
                &self,
                events: &[SagaChoreographyEvent],
            ) -> Result<Vec<u64>, TerminalResolverJournalError> {
                if !events.is_empty() {
                    self.park_if_armed();
                }
                self.inner.append_batch(events)
            }
            delegate_journal!(inner: max_run_start_millis, read_all, read_saga_for_type_bounded, visit_unresolved_runs_for_saga_type, maintenance);
        }
        struct Unpark(Arc<ParkJournal>);
        impl Drop for Unpark {
            fn drop(&mut self) {
                *self.0.release.0.lock().unwrap() = true;
                self.0.release.1.notify_all();
            }
        }
        let (tx, rx) = std::sync::mpsc::channel();
        let journal = Arc::new(ParkJournal {
            inner: Default::default(),
            armed: AtomicBool::new(false),
            parked: tx,
            release: (Mutex::new(false), std::sync::Condvar::new()),
        });
        let (bus, seen) = bus_with::<Chain>(Some(journal.clone()), limits(8, 128));
        let c = ctx("adm_chain", 7701, "a", SagaContext::now_millis());
        bus.publish_strict(started(&c)).unwrap();
        let waiter = register_run_waiter(&bus, &c);
        journal.armed.store(true, Ordering::SeqCst);
        bus.publish_strict(completed(&c, "a", 1, true)).unwrap();
        let unpark = Unpark(journal.clone());
        rx.recv_timeout(Duration::from_secs(3))
            .expect("resolver parked in journal");
        let (resolver, gate) = {
            let state = bus.read_state();
            let runtime = state.runtimes.get("adm_chain").unwrap();
            (runtime.resolver_ref.clone(), runtime.gate.clone())
        };
        while resolver.tell(TerminalResolverTell::PollTimeouts) {}
        assert!(bus.publish_strict(completed(&c, "b", 2, true)).is_err());
        assert_eq!(gate.phase(&c), Some(RunPhase::Quarantined));
        assert!(
            quarantine_reply(&waiter),
            "waiter settles while resolver remains parked"
        );
        let next = ctx(
            "adm_chain",
            c.saga_id.get(),
            "a",
            c.saga_started_at_millis + 1,
        );
        assert!(rejected_reason(bus.publish_strict(started(&next))).contains("quarantined"));
        drop(unpark);
        assert!(
            wait_until(Duration::from_secs(3), || gate
                .index()
                .quarantine_durable(&c)),
            "watchdog retries the durable fence without any new evidence"
        );
        assert_eq!(
            count(&seen, is_completed),
            0,
            "queued completion must not be published while quarantined"
        );
    }

    #[test]
    fn pending_fence_retry_is_activation_gated_bounded_and_stops_after_durability() {
        let journal = Arc::new(LookupJournal::default());
        let bus = SagaChoreographyBus::new();
        let adm = AdmissionIndex::durable(limits(32, 128));
        let gate = Arc::new(ResolverGate {
            saga_type: "adm_chain".into(),
            journal: Some(journal.clone()),
            mailbox_capacity: super::super::DEFAULT_RESOLVER_MAILBOX_CAPACITY,
            limits: adm.limits(),
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(false),
            recovery_finished: AtomicBool::new(false),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger: Arc::clone(&adm.quarantine_ledger),
            admission: Mutex::new(adm),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(Chain::terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: false,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("qa"),
            saga_type: "adm_chain".into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };
        let base = SagaContext::now_millis();
        for id in 0..20 {
            let context = ctx("adm_chain", 800 + id, "a", base);
            actor.ingest_event(&started(&context), &HashSet::new());
            actor.fence_live(&context);
            let quarantine = actor.fence_event(&context);
            actor.resolver.ingest(&quarantine);
            actor.track_pending_fence(&context);
        }
        assert_eq!(
            gate.index().ledger().pending_len(),
            20,
            "one key per resident run"
        );
        let quarantine_count = || {
            journal
                .inner
                .read_all()
                .unwrap()
                .iter()
                .filter(|row| is_quarantined(&row.event))
                .count()
        };
        actor.retry_pending_fences();
        assert_eq!(quarantine_count(), 0, "no retry before recovery activation");
        actor.activated = true;
        journal.fail_append.store(true, Ordering::SeqCst);
        actor.retry_pending_fences();
        assert_eq!(
            journal.append_failures.load(Ordering::SeqCst),
            8,
            "failed tick rotates up to bounded budget of 8 entries"
        );
        assert_eq!(gate.index().ledger().pending_len(), 20);
        journal.fail_append.store(false, Ordering::SeqCst);
        for (durable, pending) in [(8, 12), (16, 4), (20, 0)] {
            actor.retry_pending_fences();
            assert_eq!(quarantine_count(), durable, "at most eight fences per tick");
            assert_eq!(gate.index().ledger().pending_len(), pending);
        }
        actor.retry_pending_fences();
        for id in 0..20 {
            let context = ctx("adm_chain", 800 + id, "a", base);
            actor.track_pending_fence(&context);
            assert!(!gate.quarantine_pending(&context));
        }
        assert_eq!(gate.index().ledger().pending_len(), 0);
        assert_eq!(quarantine_count(), 20, "durable rows are never retried");
        assert!(!gate.index().exceeds_capacity());
    }

    #[test]
    fn capacity_failure_of_unknown_newer_run_publishes_and_persists_the_active_run_quarantine() {
        let journal = Arc::new(LookupJournal::default());
        let (bus, seen) = bus_with::<Chain>(
            Some(Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>),
            limits(1, 100),
        );
        let base = SagaContext::now_millis();
        let active = ctx("adm_chain", 741, "a", base);
        let unknown_newer = ctx("adm_chain", 741, "a", base + 1);
        bus.publish_strict(started(&active)).unwrap();
        let (pending, probe) = register_pending_reply(bus.clone(), &active);
        thread::sleep(Duration::from_millis(50));

        // The newer run cannot be represented (capacity 1 run), so its quarantine
        // evidence triggers capacity quarantine; the resolver's cross-run rule
        // fences the active run.
        let (resolver_ref, gate) = {
            let state = bus.read_state();
            let runtime = state.runtimes.get("adm_chain").unwrap();
            (runtime.resolver_ref.clone(), Arc::clone(&runtime.gate))
        };
        gate.enqueue_ingest(
            &resolver_ref,
            Box::new(super::super::ingress::ResolverIngress {
                kind: Default::default(),
                event: SagaChoreographyEvent::SagaQuarantined {
                    context: unknown_newer.clone(),
                    reason: "external quarantine on newer run".into(),
                    step: "a".into(),
                    participant_id: "pa".into(),
                },
                delivered_steps: HashSet::new(),
            }),
        )
        .unwrap();

        let (tx, rx) = std::sync::mpsc::channel();
        thread::spawn(move || {
            let _ = tx.send(pending.wait());
        });
        let reply = rx
            .recv_timeout(Duration::from_secs(3))
            .expect("the active run's waiter must resolve")
            .expect("waiter reply")
            .expect("quarantine is a terminal saga reply");
        assert!(matches!(
            reply.outcome,
            SagaTerminalOutcome::Quarantined { .. }
        ));
        probe.shutdown();
        let active_quarantined = |event: &SagaChoreographyEvent| {
            is_quarantined(event)
                && event.context().saga_started_at_millis == active.saga_started_at_millis
        };
        assert!(wait_until(Duration::from_secs(3), || count(
            &seen,
            active_quarantined
        ) >= 1));
        assert!(
            wait_until(Duration::from_secs(3), || journal
                .inner
                .read_saga_for_type_bounded(&active.saga_type, active.saga_id, usize::MAX)
                .unwrap()
                .iter()
                .any(|entry| active_quarantined(&entry.event))),
            "the active run's quarantine is persisted"
        );
        let gate = bus
            .read_state()
            .runtimes
            .get("adm_chain")
            .map(|r| Arc::clone(&r.gate))
            .unwrap();
        assert_eq!(gate.index().phase(&active), Some(RunPhase::Quarantined));
        assert!(
            bus.publish_strict(started(&ctx("adm_chain", 741, "a", base + 2)))
                .is_err(),
            "the id stays refused behind the quarantined active run"
        );
    }

    #[test]
    fn known_run_durability_quarantine_cannot_later_publish_success() {
        let journal = Arc::new(LookupJournal::default());
        let (bus, seen) = bus_with::<Chain>(
            Some(Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>),
            limits(8, 32),
        );
        let base = SagaContext::now_millis();
        let affected = ctx("adm_chain", 721, "a", base);
        bus.publish_strict(started(&affected)).unwrap();
        journal.fail_append.store(true, Ordering::SeqCst);
        bus.publish_strict(completed(&affected, "a", 1, true))
            .unwrap();
        assert!(
            wait_until(Duration::from_secs(3), || {
                journal.append_failures.load(Ordering::SeqCst) >= 2
                    && count(&seen, is_quarantined) == 1
            }),
            "both the failed result and its quarantine echo were processed"
        );
        journal.fail_append.store(false, Ordering::SeqCst);
        bus.publish_strict(completed(&affected, "a", 2, true))
            .unwrap();
        bus.publish_strict(completed(&affected, "b", 3, true))
            .unwrap();
        // A later run's completion is an inbox barrier, not a sleep-based absence check.
        let barrier = ctx("adm_chain", 722, "a", base);
        bus.publish_strict(started(&barrier)).unwrap();
        bus.publish_strict(completed(&barrier, "a", 1, true))
            .unwrap();
        bus.publish_strict(completed(&barrier, "b", 2, true))
            .unwrap();
        assert!(wait_until(Duration::from_secs(3), || {
            seen.lock()
                .unwrap()
                .iter()
                .any(|event| is_completed(event) && event.context().saga_id == barrier.saga_id)
        }));
        let succeeded = seen
            .lock()
            .unwrap()
            .iter()
            .any(|event| is_completed(event) && event.context().saga_id == affected.saga_id);
        assert!(
            !succeeded,
            "storage recovery cannot downgrade a published quarantine"
        );
        assert!(
            journal
                .inner
                .read_saga_for_type_bounded(&affected.saga_type, affected.saga_id, usize::MAX)
                .unwrap()
                .iter()
                .any(|entry| { is_quarantined(&entry.event) }),
            "recovered storage must retain the live quarantine before new evidence"
        );
    }

    #[test]
    fn complete_resident_merges_protected_history_and_preserves_prejournaled_start() {
        let journal = LookupJournal::default();
        let base = SagaContext::now_millis();
        let old = ctx("adm_chain", 731, "a", base);
        let new = ctx("adm_chain", 731, "a", base + 1);
        let other = ctx("adm_chain", 732, "a", base);
        let mut index = AdmissionIndex::durable(limits(2, 100));
        assert!(index.observe(&started(&old)));
        index.mark_prejournaled(&old);
        assert!(index.observe(&saga_failed(&old)));
        assert!(index.observe(&started(&other)));
        assert!(!index.raise(new.saga_id, new.saga_started_at_millis, RunPhase::Active));
        assert!(index.ids.get(&old.saga_id).unwrap().incomplete);
        journal.inner.append(started(&old)).unwrap();
        journal.inner.append(saga_failed(&old)).unwrap();
        journal.inner.append(started(&new)).unwrap();
        journal
            .inner
            .append(SagaChoreographyEvent::SagaQuarantined {
                context: new.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                reason: "original durable quarantine".into(),
                step: "a".into(),
                participant_id: "a".into(),
            })
            .unwrap();
        assert!(index.observe(&saga_failed(&other)));
        ResolverGate::complete_resident(&journal, old.saga_type.as_ref(), &mut index, old.saga_id)
            .unwrap();
        assert!(!index.ids.get(&old.saga_id).unwrap().incomplete);
        assert_eq!(index.phase(&old), Some(RunPhase::Failed));
        assert_eq!(index.phase(&new), Some(RunPhase::Quarantined));
        assert_eq!(index.runs, 2);
        assert!(!index.ids.contains_key(&other.saga_id));
        assert!(index.take_prejournaled(&old));
        assert_eq!(journal.lookups.load(Ordering::SeqCst), 1);
        assert_eq!(journal.history_scans.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn unrepresented_durability_uncertainty_stays_fail_closed_when_room_returns() {
        let journal = Arc::new(LookupJournal::default());
        let (bus, seen) = bus_with::<Chain>(
            Some(Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>),
            limits(1, 100),
        );
        let base = SagaContext::now_millis();
        let owner = ctx("adm_chain", 741, "a", base);
        let unknown = ctx("adm_chain", 742, "a", base);
        let unrepresented = ctx("adm_chain", 744, "a", base);
        bus.publish_strict(started(&owner)).unwrap();
        journal.fail_append.store(true, Ordering::SeqCst);
        // First unseen failure fills `ledger pending set` (capacity 1);
        // the second cannot fit in `ids`, the pending queue, or the journal and
        // is genuinely unrepresented.
        enqueue_unadmitted_progress(&bus, completed(&unknown, "a", 1, true));
        enqueue_unadmitted_progress(&bus, completed(&unrepresented, "a", 1, true));
        assert!(wait_until(Duration::from_secs(3), || {
            journal.append_failures.load(Ordering::SeqCst) >= 4 && count(&seen, is_quarantined) >= 2
        }));
        journal.fail_append.store(false, Ordering::SeqCst);
        bus.publish_strict(completed(&owner, "a", 1, true)).unwrap();
        bus.publish_strict(completed(&owner, "b", 2, true)).unwrap();
        assert!(wait_until(Duration::from_secs(3), || count(
            &seen,
            is_completed
        ) == 1));
        assert!(
            rejected_reason(bus.publish_strict(started(&ctx("adm_chain", 743, "a", base))))
                .contains("capacity")
        );
    }

    #[test]
    fn ephemeral_overflow_stays_conservative_after_capacity_returns() {
        let (bus, seen) = bus_with::<Chain>(None, limits(2, 1_000));
        let base = SagaContext::now_millis();
        let first = ctx("adm_chain", 711, "a", base);
        bus.publish_strict(started(&first)).unwrap();
        bus.publish_strict(started(&ctx("adm_chain", 712, "a", base)))
            .unwrap();
        enqueue_unadmitted_progress(
            &bus,
            completed(&ctx("adm_chain", 713, "a", base), "a", 1, false),
        );
        assert!(wait_until(Duration::from_secs(3), || count(
            &seen,
            is_quarantined
        ) >= 1));
        bus.publish_strict(completed(&first, "a", 1, true)).unwrap();
        bus.publish_strict(completed(&first, "b", 2, true)).unwrap();
        assert!(wait_until(Duration::from_secs(3), || count(
            &seen,
            is_completed
        ) == 1));
        let reason =
            rejected_reason(bus.publish_strict(started(&ctx("adm_chain", 714, "a", base))));
        assert!(reason.contains("capacity"), "{reason}");
    }

    // ------------------------------------------- evicted known-run quarantine

    /// Registers a full-run waiter from an off-actor probe and waits for it on a
    /// helper thread, so the test thread only ever uses bounded receives.
    fn register_run_waiter(
        bus: &SagaChoreographyBus,
        context: &SagaContext,
    ) -> std::sync::mpsc::Receiver<Result<SagaReplyToResult, String>> {
        let (registered_tx, registered_rx) = std::sync::mpsc::channel();
        let (probe, handle) = local_sync::mpsc::spawn(
            8,
            move |(bus, context, reply): (SagaChoreographyBus, SagaContext, SagaReplyToHandle)| {
                let _ = registered_tx.send(bus.register_terminal_reply_for_run(&context, reply));
            },
        );
        let pending = probe
            .ask_delegated(|reply| (bus.clone(), context.clone(), reply))
            .expect("run waiter enqueued");
        let (tx, rx) = std::sync::mpsc::channel();
        thread::spawn(move || {
            let _keep = handle;
            let _ = tx.send(pending.wait().map_err(|error| format!("{error:?}")));
        });
        registered_rx
            .recv_timeout(Duration::from_secs(3))
            .expect("run waiter registration observed")
            .expect("run waiter registered");
        rx
    }

    fn participant_quarantine(c: &SagaContext, reason: &str) -> SagaChoreographyEvent {
        SagaChoreographyEvent::SagaQuarantined {
            context: c.next_step_unchecked("a"),
            reason: reason.into(),
            step: "a".into(),
            participant_id: "a".into(),
        }
    }

    /// Resolves run `first_id` ordinarily, then resolves enough newer ids that
    /// `first_id` is evicted from the bounded resident index.
    fn evicted_resolved_run(
        journal: &Arc<LookupJournal>,
        first_id: u64,
        base: u64,
    ) -> (SagaChoreographyBus, SagaContext) {
        let (bus, seen) = bus_with::<Chain>(
            Some(Arc::clone(journal) as Arc<dyn TerminalResolverJournal>),
            limits(2, 1_000),
        );
        let run = ctx("adm_chain", first_id, "a", base);
        for (n, id) in (first_id..first_id + 4).enumerate() {
            complete_chain(&bus, &ctx("adm_chain", id, "a", base), &seen, n + 1);
            thread::sleep(Duration::from_millis(30));
        }
        // Simulate an already-consumed/evicted terminal cache entry so a later
        // waiter tests late quarantine of an evicted resolved run.
        let _ = bus.take_terminal_outcome_for_run(&run);
        let gate = bus
            .read_state()
            .runtimes
            .get("adm_chain")
            .map(|r| Arc::clone(&r.gate))
            .unwrap();
        assert!(
            !gate.index().contains(run.saga_id),
            "the ordinarily resolved run must be genuinely evicted"
        );
        (bus, run)
    }

    fn quarantine_reply(rx: &std::sync::mpsc::Receiver<Result<SagaReplyToResult, String>>) -> bool {
        match rx.recv_timeout(Duration::from_secs(3)) {
            Ok(Ok(Ok(reply))) => matches!(reply.outcome, SagaTerminalOutcome::Quarantined { .. }),
            _ => false,
        }
    }

    fn unresolved(rx: &std::sync::mpsc::Receiver<Result<SagaReplyToResult, String>>) -> bool {
        matches!(
            rx.recv_timeout(Duration::from_millis(400)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        )
    }

    #[test]
    fn participant_quarantine_of_evicted_resolved_run_resolves_later_run_waiter() {
        let journal = Arc::new(LookupJournal::default());
        let base = SagaContext::now_millis();
        let (bus, run) = evicted_resolved_run(&journal, 1_100, base);
        let waiter = register_run_waiter(&bus, &run);
        let global_reads = journal.history_scans.load(Ordering::SeqCst);
        let point_reads = journal.lookups.load(Ordering::SeqCst);

        bus.publish_strict(participant_quarantine(&run, "late participant uncertainty"))
            .unwrap();

        assert!(
            quarantine_reply(&waiter),
            "durable history proves the run, so its later waiter must be quarantined"
        );
        assert_eq!(
            journal.history_scans.load(Ordering::SeqCst),
            global_reads,
            "classification is a bounded point read, never a global scan"
        );
        assert_eq!(
            journal.lookups.load(Ordering::SeqCst),
            point_reads + 1,
            "the complete resident-miss reload serves classification and ingestion"
        );
    }

    #[test]
    fn evicted_run_quarantine_resolves_only_the_proven_full_run() {
        let journal = Arc::new(LookupJournal::default());
        let base = SagaContext::now_millis();
        let (bus, run) = evicted_resolved_run(&journal, 1_200, base);
        let unknown = ctx("adm_chain", 1_299, "a", base);
        let successor = ctx("adm_chain", run.saga_id.get(), "a", base + 9);
        let run_rx = register_run_waiter(&bus, &run);
        let unknown_rx = register_run_waiter(&bus, &unknown);
        let successor_rx = register_run_waiter(&bus, &successor);

        bus.publish_strict(participant_quarantine(&run, "proven run uncertainty"))
            .unwrap();

        assert!(quarantine_reply(&run_rx), "the proven full run resolves");
        assert!(
            unresolved(&unknown_rx),
            "an unknown id is not guessed owned"
        );
        assert!(
            unresolved(&successor_rx),
            "a different full run of the same id is not the proven run"
        );
    }

    #[test]
    fn known_run_lookup_preserves_resident_authority_and_refuses_unproved_history() {
        let journal = Arc::new(LookupJournal::default());
        let (bus, _) = bus_with::<Chain>(
            Some(Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>),
            limits(2, 8),
        );
        let gate = bus
            .read_state()
            .runtimes
            .get("adm_chain")
            .map(|r| Arc::clone(&r.gate))
            .unwrap();
        let base = SagaContext::now_millis();
        let run = ctx("adm_chain", 1_400, "a", base);
        journal.inner.append(started(&run)).unwrap();
        journal
            .inner
            .append(SagaChoreographyEvent::SagaCompleted {
                context: run.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            })
            .unwrap();
        let global_reads = journal.history_scans.load(Ordering::SeqCst);
        let point_reads = journal.lookups.load(Ordering::SeqCst);
        assert!(!gate.index().contains(run.saga_id));
        assert_eq!(gate.known_run(&run), KnownRun::Known);
        assert_eq!(gate.phase(&run), Some(RunPhase::Completed));
        assert_eq!(journal.lookups.load(Ordering::SeqCst), point_reads + 1);

        // An outage cannot erase an already represented exact-run owner.
        journal.fail_lookup.store(true, Ordering::SeqCst);
        assert_eq!(gate.known_run(&run), KnownRun::Known);
        let different_run = ctx("adm_chain", 1_400, "a", base + 9);
        assert_eq!(gate.known_run(&different_run), KnownRun::Unknown);
        assert_eq!(journal.lookups.load(Ordering::SeqCst), point_reads + 1);
        let absent = ctx("adm_chain", 1_499, "a", base);
        assert_eq!(gate.known_run(&absent), KnownRun::LookupFailed);
        assert!(!gate.index().contains(absent.saga_id));
        journal.fail_lookup.store(false, Ordering::SeqCst);
        assert_eq!(gate.known_run(&absent), KnownRun::Unknown);

        // The row budget is max_ids + max_fingerprints = 10. An oversized
        // history must fail before any partial run can become authority.
        let oversized = ctx("adm_chain", 1_500, "a", base + 100);
        for n in 0..11 {
            journal
                .inner
                .append(started(&ctx("adm_chain", 1_500, "a", base + 100 + n)))
                .unwrap();
        }
        assert_eq!(gate.known_run(&oversized), KnownRun::LookupFailed);
        assert!(!gate.index().contains(oversized.saga_id));
        assert_eq!(gate.known_run(&run), KnownRun::Known);
        assert_eq!(journal.history_scans.load(Ordering::SeqCst), global_reads);
    }

    #[test]
    fn evicted_run_quarantine_with_failed_lookup_stays_fail_closed() {
        let journal = Arc::new(LookupJournal::default());
        let base = SagaContext::now_millis();
        let (bus, run) = evicted_resolved_run(&journal, 1_300, base);
        let waiter = register_run_waiter(&bus, &run);
        journal.fail_lookup.store(true, Ordering::SeqCst);
        let err = bus
            .publish_strict(participant_quarantine(&run, "lookup is down"))
            .expect_err("lookup failure must fail closed");
        assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
        assert!(
            unresolved(&waiter),
            "unreadable durable history never proves ownership"
        );
    }
    #[test]
    fn active_run_inflight_budget_refuses_start_when_mailbox_headroom_exhausted() {
        let reserve_per_run = Chain::steps()
            .len()
            .saturating_mul(3)
            .saturating_add(1)
            .max(4);
        let limit = super::super::DEFAULT_RESOLVER_MAILBOX_CAPACITY / reserve_per_run;
        let (bus, _seen) = bus_with::<Chain>(None, AdmissionLimits::with_capacity(limit + 8));

        let gate = bus.read_state().runtimes["adm_chain"].gate.clone();
        let base = SagaContext::now_millis();

        // Fill active_runs up to the mailbox reservation threshold with backlog == 0.
        {
            let mut index = gate.index();
            for id in 1..=limit as u64 {
                assert!(index.observe(&started(&ctx("adm_chain", id, "a", base))));
            }
            assert_eq!(index.active_runs(), limit);
        }
        assert_eq!(gate.backlog.load(Ordering::Acquire), 0);

        let extra = ctx("adm_chain", limit as u64 + 1, "a", base);
        let reason = rejected_reason(bus.publish_strict(started(&extra)));
        assert!(
            reason.starts_with("terminal resolver is overloaded; retry later;"),
            "unexpected reason: {reason}"
        );
        assert!(
            reason.contains(&format!("active_runs={limit}")),
            "expected active_runs in reason: {reason}"
        );
        assert!(
            reason.contains("backlog=0"),
            "expected backlog=0 in reason: {reason}"
        );

        // Closing one active run restores headroom so a new start is admitted.
        {
            let mut index = gate.index();
            assert!(index.observe(&SagaChoreographyEvent::SagaCompleted {
                context: ctx("adm_chain", 1, "terminal_resolver", base),
            }));
            assert_eq!(index.active_runs(), limit - 1);
        }
        bus.publish_strict(started(&extra)).unwrap();
    }

    #[test]
    fn transient_unseen_run_append_error_heals_without_bricking_saga_type() {
        let journal = Arc::new(LookupJournal::default());
        let (bus, seen) = bus_with::<Chain>(
            Some(Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>),
            limits(8, 64),
        );
        let base = SagaContext::now_millis();
        let bad = ctx("adm_chain", 9101, "a", base);
        journal.fail_append.store(true, Ordering::SeqCst);
        enqueue_unadmitted_progress(&bus, completed(&bad, "a", 1, true));
        assert!(wait_until(Duration::from_secs(3), || count(
            &seen,
            is_quarantined
        ) >= 1));
        // Heal storage: pending fence persists, and unrelated runs on the same
        // saga_type keep being admitted and completing.
        journal.fail_append.store(false, Ordering::SeqCst);
        let gate = bus.read_state().runtimes["adm_chain"].gate.clone();
        assert!(wait_until(Duration::from_secs(3), || gate
            .index()
            .quarantine_durable(&bad)));
        complete_chain(&bus, &ctx("adm_chain", 9102, "a", base), &seen, 1);
    }

    #[test]
    fn unpersisted_delivery_fence_at_run_capacity_survives_complete_resident() {
        let journal = Arc::new(LookupJournal::default());
        let (bus, _seen) = bus_with::<Chain>(
            Some(Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>),
            limits(1, 64),
        );
        let base = SagaContext::now_millis();
        let existing = ctx("adm_chain", 9201, "a", base);
        let incoming = ctx("adm_chain", 9201, "a", base + 1);
        bus.publish_strict(started(&existing)).unwrap();
        let gate = bus.read_state().runtimes["adm_chain"].gate.clone();
        // Force an unpersisted quarantine on the same saga_id at run capacity.
        let _ = gate.raise(&incoming, RunPhase::Quarantined);
        assert!(gate.is_fence_pending(&incoming));
        {
            let mut index = gate.index();
            assert!(index.ids.get(&existing.saga_id).unwrap().incomplete);
            ResolverGate::complete_resident(
                journal.as_ref(),
                existing.saga_type.as_ref(),
                &mut index,
                existing.saga_id,
            )
            .unwrap();
            assert!(
                index.ids.get(&existing.saga_id).unwrap().incomplete,
                "complete_resident must not clear incomplete while an unpersisted fence is pending"
            );
        }
        assert!(
            rejected_reason(bus.publish_strict(started(&ctx("adm_chain", 9201, "a", base + 2))))
                .contains("quarantined")
        );
    }

    #[test]
    fn ephemeral_make_room_protects_same_id_failed_fingerprints() {
        let mut index = AdmissionIndex::ephemeral(limits(2, 10));
        let failed = ctx("adm_chain", 9301, "a", 1_000);
        assert!(index.observe(&started(&failed)));
        assert!(index.observe(&completed(&failed, "a", 1, true)));
        assert!(index.raise(
            failed.saga_id,
            failed.saga_started_at_millis,
            RunPhase::Failed
        ));
        let other = ctx("adm_chain", 9302, "a", 1_000);
        assert!(index.observe(&started(&other)));
        assert!(index.raise(
            other.saga_id,
            other.saga_started_at_millis,
            RunPhase::Failed
        ));
        index.make_room_for(Some(failed.saga_id));
        assert!(
            index.run(&failed).is_some(),
            "protected saga_id failed run and fingerprints must not be evicted"
        );
        assert_eq!(index.fingerprint_count(), 1);
        assert!(index.run(&other).is_none());
    }

    #[test]
    fn failing_pending_fence_does_not_block_healthy_entries() {
        struct SelectiveJournal {
            inner: InMemoryTerminalResolverJournal,
            failing_id: SagaId,
        }
        impl TerminalResolverJournal for SelectiveJournal {
            fn append(
                &self,
                event: SagaChoreographyEvent,
            ) -> Result<u64, TerminalResolverJournalError> {
                if event.context().saga_id == self.failing_id {
                    return Err(TerminalResolverJournalError::Storage("failing row".into()));
                }
                self.inner.append(event)
            }
            fn append_batch(
                &self,
                events: &[SagaChoreographyEvent],
            ) -> Result<Vec<u64>, TerminalResolverJournalError> {
                if events
                    .iter()
                    .any(|event| event.context().saga_id == self.failing_id)
                {
                    return Err(TerminalResolverJournalError::Storage("failing row".into()));
                }
                self.inner.append_batch(events)
            }
            delegate_journal!(inner: max_run_start_millis, read_all, read_saga_for_type_bounded, visit_unresolved_runs_for_saga_type, maintenance);
        }
        let journal = Arc::new(SelectiveJournal {
            inner: InMemoryTerminalResolverJournal::default(),
            failing_id: SagaId::new(9400),
        });
        let bus = SagaChoreographyBus::new();
        let adm = AdmissionIndex::durable(limits(16, 64));
        let gate = Arc::new(ResolverGate {
            saga_type: "adm_chain".into(),
            journal: Some(journal.clone()),
            mailbox_capacity: super::super::DEFAULT_RESOLVER_MAILBOX_CAPACITY,
            limits: adm.limits(),
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger: Arc::clone(&adm.quarantine_ledger),
            admission: Mutex::new(adm),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(Chain::terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("qa"),
            saga_type: "adm_chain".into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };
        let base = SagaContext::now_millis();
        let failing = ctx("adm_chain", 9400, "a", base);
        let healthy = ctx("adm_chain", 9401, "a", base);
        actor.fence_live(&failing);
        actor.fence_live(&healthy);
        actor.retry_pending_fences();
        assert!(gate.is_fence_pending(&failing));
        assert!(!gate.is_fence_pending(&healthy));
        assert!(gate.index().quarantine_durable(&healthy));
    }

    #[test]
    fn non_resolver_terminal_event_is_rejected() {
        let (bus, _seen) = bus_with::<Chain>(None, AdmissionLimits::default());
        let c = ctx("adm_chain", 9501, "a", SagaContext::now_millis());
        bus.publish_strict(started(&c)).unwrap();
        let external = SagaChoreographyEvent::SagaCompleted {
            context: c.next_step_unchecked("a"),
        };
        let err = bus
            .publish_strict(external)
            .expect_err("non-resolver SagaCompleted must be rejected");
        assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
        assert!(bus.take_terminal_outcome_for_run(&c).is_none());

        assert!(bus.detach_terminal_resolver("adm_chain"));
        let external_after_detach = SagaChoreographyEvent::SagaCompleted {
            context: c.next_step_unchecked("a"),
        };
        let err = bus
            .publish_strict(external_after_detach)
            .expect_err("non-resolver SagaCompleted must stay rejected while detached");
        assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
        assert!(bus.take_terminal_outcome_for_run(&c).is_none());
    }

    #[test]
    fn ephemeral_resolver_does_not_reenqueue_compensation_output_to_itself() {
        let (bus, seen) = bus_with::<Chain>(None, AdmissionLimits::default());
        let c = ctx("adm_chain", 9601, "a", SagaContext::now_millis());
        bus.publish_strict(started(&c)).unwrap();
        bus.publish_strict(completed(&c, "a", 1, true)).unwrap();
        bus.publish_strict(SagaChoreographyEvent::StepFailed {
            context: c.next_step_unchecked("b"),
            participant_id: "b".into(),
            error_code: None,
            error: "boom".into(),
            requires_compensation: true,
        })
        .unwrap();
        let is_comp_req = |e: &SagaChoreographyEvent| {
            matches!(e, SagaChoreographyEvent::CompensationRequested { .. })
        };
        assert!(wait_until(Duration::from_secs(3), || count(
            &seen,
            is_comp_req
        ) == 1));
        thread::sleep(Duration::from_millis(100));
        assert_eq!(count(&seen, is_comp_req), 1);
    }

    #[test]
    fn panicked_start_subscriber_fences_run_via_ingress_drop() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<Chain>().unwrap();
        for step in Chain::steps() {
            bus.subscribe_workflow_step_fn(Chain::saga_type(), step.step_name, |_| true)
                .unwrap();
        }
        let panic_once = Arc::new(AtomicBool::new(true));
        let flag = Arc::clone(&panic_once);
        bus.subscribe_checked_fn(Chain::saga_type(), move |event| {
            if matches!(event, SagaChoreographyEvent::SagaStarted { .. })
                && flag.swap(false, Ordering::SeqCst)
            {
                panic!("simulated subscriber panic during start fanout");
            }
            true
        })
        .unwrap();
        bus.attach_terminal_resolver_for_contract::<Chain>("qa")
            .unwrap();
        let c = ctx("adm_chain", 9701, "a", SagaContext::now_millis());
        let publish_res = bus.publish_strict(started(&c));
        assert!(matches!(
            publish_res,
            Err(SagaBusPublishError::PartialDelivery { .. })
        ));
        let gate = bus.read_state().runtimes["adm_chain"].gate.clone();
        assert_eq!(gate.phase(&c), Some(RunPhase::Quarantined));
        assert!(matches!(
            bus.take_terminal_outcome_for_run(&c),
            Some(SagaTerminalOutcome::Quarantined { .. })
        ));
    }

    #[test]
    fn ordered_ingress_halts_on_first_drop_and_discards_buffered_ready_slots() {
        let bus = SagaChoreographyBus::new();
        let adm = AdmissionIndex::ephemeral(limits(8, 64));
        let gate = Arc::new(ResolverGate {
            saga_type: "adm_chain".into(),
            journal: None,
            mailbox_capacity: super::super::DEFAULT_RESOLVER_MAILBOX_CAPACITY,
            limits: adm.limits(),
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger: Arc::clone(&adm.quarantine_ledger),
            admission: Mutex::new(adm),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let (resolver_ref, handle) = local_sync::spawn(TerminalResolverActor {
            resolver: crate::TerminalResolver::new(Chain::terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("qa"),
            saga_type: "adm_chain".into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        });
        handle.shutdown();
        let c = ctx("adm_chain", 9750, "a", SagaContext::now_millis());
        let first = gate
            .open_ingress(Arc::downgrade(&bus.inner), &resolver_ref, &c)
            .unwrap();
        let second = gate
            .open_ingress(Arc::downgrade(&bus.inner), &resolver_ref, &c)
            .unwrap();
        assert_eq!(
            second.deliver(super::super::ingress::ResolverIngress {
                kind: Default::default(),
                event: completed(&c, "b", 2, true),
                delivered_steps: HashSet::new(),
            }),
            super::super::ingress::IngressDelivery::Buffered
        );
        assert_eq!(
            first.deliver(super::super::ingress::ResolverIngress {
                kind: Default::default(),
                event: completed(&c, "a", 1, true),
                delivered_steps: HashSet::new(),
            }),
            super::super::ingress::IngressDelivery::DroppedAndFenced
        );
        assert_eq!(gate.phase(&c), Some(RunPhase::Quarantined));
        assert_eq!(gate.backlog.load(Ordering::Acquire), 0);
    }

    #[test]
    fn activation_marks_gate_activated_before_publishing_pending_outputs() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let base = SagaContext::now_millis();
        let old = ctx("adm_chain", 9801, "a", base);
        let successor = ctx("adm_chain", 9802, "a", base);
        journal.append(started(&old)).unwrap();
        journal.append(completed(&old, "a", 1, false)).unwrap();
        journal.append(completed(&old, "b", 2, false)).unwrap();

        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<Chain>().unwrap();
        for step in Chain::steps() {
            bus.subscribe_workflow_step_fn(Chain::saga_type(), step.step_name, |_| true)
                .unwrap();
        }
        let started_successor = Arc::new(Mutex::new(None));
        let slot = Arc::clone(&started_successor);
        let callback_bus = bus.clone();
        let succ_ctx = successor.clone();
        bus.subscribe_checked_fn(Chain::saga_type(), move |event| {
            if is_completed(event) && event.context().saga_id == old.saga_id {
                let res = callback_bus.publish_strict(started(&succ_ctx));
                *slot.lock().unwrap() = Some(res.is_ok());
            }
            true
        })
        .unwrap();
        bus.attach_durable_terminal_resolver_for_contract::<Chain, _>("qa", journal)
            .unwrap();
        bus.activate_terminal_resolver_recovery("adm_chain")
            .unwrap();
        assert_eq!(
            *started_successor.lock().unwrap(),
            Some(true),
            "subscriber fired during ActivateRecovery must be able to start a successor run"
        );
    }

    #[test]
    fn register_terminal_reply_for_run_after_fast_completion_resolves_immediately() {
        let (bus, seen) = bus_with::<Chain>(None, AdmissionLimits::default());
        let c = ctx("adm_chain", 9850, "a", SagaContext::now_millis());
        complete_chain(&bus, &c, &seen, 1);
        let rx = register_run_waiter(&bus, &c);
        let reply = rx
            .recv_timeout(Duration::from_millis(500))
            .expect("late waiter should resolve immediately")
            .expect("ask should succeed")
            .expect("completed reply should be Ok");
        assert!(matches!(
            reply.outcome,
            SagaTerminalOutcome::Completed { .. }
        ));
    }

    #[test]
    fn watchdog_does_not_spin_per_event_under_burst_publishes() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default().with_watchdog_tick_interval(Duration::from_millis(100)),
        );
        bus.register_workflow_contract_provider::<Chain>().unwrap();
        for step in Chain::steps() {
            bus.subscribe_workflow_step_fn(Chain::saga_type(), step.step_name, |_| true)
                .unwrap();
        }
        bus.attach_terminal_resolver_for_contract::<Chain>("qa")
            .unwrap();
        let c = ctx("adm_chain", 9901, "a", SagaContext::now_millis());
        bus.publish_strict(started(&c)).unwrap();
        let initial_epoch = bus.inner.watchdog.0.lock().unwrap().work_epoch;
        for trace in 1..=200 {
            bus.publish_strict(completed(&c, "a", trace, false))
                .unwrap();
        }
        let after_epoch = bus.inner.watchdog.0.lock().unwrap().work_epoch;
        assert_eq!(
            after_epoch, initial_epoch,
            "normal step events must not wake the watchdog"
        );
    }

    #[test]
    fn ingress_abandon_and_enqueue_failure_wake_idle_watchdog_for_durable_fence() {
        for (test_abandon, accepted_quarantine) in [(true, false), (false, false), (false, true)] {
            let journal = Arc::new(LookupJournal::default());
            let bus = SagaChoreographyBus::with_config(
                SagaBusConfig::default().with_watchdog_tick_interval(Duration::from_secs(60)),
            );
            let adm = AdmissionIndex::durable(limits(8, 64));
            let gate = Arc::new(ResolverGate {
                saga_type: "adm_chain".into(),
                journal: Some(journal),
                mailbox_capacity: super::super::DEFAULT_RESOLVER_MAILBOX_CAPACITY,
                limits: adm.limits(),
                _release: bus.inner.release.guard(),
                activated: AtomicBool::new(true),
                recovery_finished: AtomicBool::new(true),
                detached: AtomicBool::new(false),
                alive: AtomicBool::new(true),
                backlog: AtomicUsize::new(0),
                has_watchdog_work: AtomicBool::new(false),
                poll_pending: AtomicBool::new(false),
                watchdog: Arc::clone(&bus.inner.watchdog),
                quarantine_ledger: Arc::clone(&adm.quarantine_ledger),
                admission: Mutex::new(adm),
                ingress: IngressOrder::default(),
                detach_guard: Mutex::new(None),
                journal_lease: None,
            });
            let (resolver_ref, handle) = local_sync::spawn(TerminalResolverActor {
                resolver: crate::TerminalResolver::new(Chain::terminal_policy()),
                held_events: Vec::new(),
                held_quarantine_replies: Default::default(),
                activated: true,
                gate: Arc::clone(&gate),
                bus: Arc::downgrade(&bus.inner),
                responder: Arc::from("qa"),
                saga_type: "adm_chain".into(),
                last_fence_error_log: None,
                suppressed_fence_errors: 0,
                _release: bus.inner.release.guard(),
            });
            let mut handle = Some(handle);
            let c = ctx(
                "adm_chain",
                if test_abandon { 9910 } else { 9911 },
                "a",
                SagaContext::now_millis(),
            );
            let event = if accepted_quarantine {
                assert!(gate.observe(&started(&c)));
                let event = SagaChoreographyEvent::SagaQuarantined {
                    context: c.clone(),
                    reason: "accepted before enqueue failure".into(),
                    step: "a".into(),
                    participant_id: "pa".into(),
                };
                assert!(gate.admit_non_start(&event, false).is_ok());
                assert!(gate.quarantine_pending(&c));
                assert!(!gate.is_fence_pending(&c));
                event
            } else {
                completed(&c, "a", 1, true)
            };
            if !test_abandon && let Some(h) = handle.take() {
                h.shutdown();
            }

            let initial_epoch = bus.inner.watchdog.0.lock().unwrap().work_epoch;
            let ticket = gate
                .open_ingress(Arc::downgrade(&bus.inner), &resolver_ref, &c)
                .unwrap();
            let delivery = if test_abandon {
                ticket.abandon("explicit abandon for watchdog wakeup test")
            } else {
                ticket.deliver(super::super::ingress::ResolverIngress {
                    kind: Default::default(),
                    event,
                    delivered_steps: HashSet::new(),
                })
            };
            assert_eq!(
                delivery,
                super::super::ingress::IngressDelivery::DroppedAndFenced
            );
            assert!(gate.is_quarantined(&c));
            assert!(gate.is_fence_pending(&c));
            assert!(!gate.quarantine_durable(&c));
            if test_abandon {
                let after_epoch = bus.inner.watchdog.0.lock().unwrap().work_epoch;
                assert!(
                    after_epoch > initial_epoch,
                    "expected idle watchdog wakeup when test_abandon={test_abandon}, got initial={initial_epoch} after={after_epoch}"
                );
                assert!(gate.has_watchdog_work.load(Ordering::Acquire));
                if let Some(h) = handle.take() {
                    h.shutdown();
                }
            } else {
                assert!(!gate.is_alive());
                assert!(!gate.has_watchdog_work.load(Ordering::Acquire));
            }
        }
    }

    #[test]
    fn external_quarantine_respects_activation_and_known_run_before_storing_terminal() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let base = SagaContext::now_millis();
        let active = ctx("adm_chain", 9920, "a", base);
        let external = ctx("adm_chain", 9921, "a", base);
        journal.append(started(&active)).unwrap();

        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<Chain>().unwrap();
        for step in Chain::steps() {
            bus.subscribe_workflow_step_fn(Chain::saga_type(), step.step_name, |_| true)
                .unwrap();
        }
        bus.attach_durable_terminal_resolver_for_contract::<Chain, _>("qa", journal)
            .unwrap();

        let pre_activation_quarantine = SagaChoreographyEvent::SagaQuarantined {
            context: active.next_step_unchecked("a"),
            reason: "pre-activation participant quarantine".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        };
        bus.publish_strict(pre_activation_quarantine).unwrap();
        let active_waiter = register_run_waiter(&bus, &active);
        assert!(
            active_waiter
                .recv_timeout(Duration::from_millis(100))
                .is_err(),
            "pre-activation external quarantine must stay held until ActivateRecovery"
        );
        assert!(bus.take_terminal_outcome_for_run(&active).is_none());

        bus.activate_terminal_resolver_recovery("adm_chain")
            .unwrap();
        let reply = active_waiter
            .recv_timeout(Duration::from_millis(500))
            .expect("held quarantine reply should resolve on ActivateRecovery")
            .expect("ask should succeed")
            .expect("quarantine reply should be Ok");
        assert!(matches!(
            reply.outcome,
            SagaTerminalOutcome::Quarantined { .. }
        ));

        let external_quarantine = SagaChoreographyEvent::SagaQuarantined {
            context: external.next_step_unchecked("a"),
            reason: "external unknown run quarantine".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        };
        let err = bus
            .publish_strict(external_quarantine)
            .expect_err("external quarantine for unknown run must be rejected");
        assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
        let external_waiter = register_run_waiter(&bus, &external);
        assert!(
            external_waiter
                .recv_timeout(Duration::from_millis(100))
                .is_err(),
            "external quarantine for unknown run must not satisfy waiter"
        );
        assert!(bus.take_terminal_outcome_for_run(&external).is_none());
    }
}

#[cfg(test)]
mod wave1b_tests {
    use super::super::admission::{AdmissionIndex, AdmissionLimits, RunPhase};
    use super::super::*;
    use crate::events::{SagaReplyToHandle, SagaReplyToResult};
    use std::sync::{Weak, mpsc};
    fn context(id: u64) -> SagaContext {
        SagaContext {
            saga_id: SagaId::new(id),
            saga_type: "wave1b".into(),
            step_name: "a".into(),
            correlation_id: id,
            causation_id: id,
            trace_id: id,
            step_index: 0,
            attempt: 0,
            initiator_peer_id: [0; 32],
            saga_started_at_millis: SagaContext::now_millis(),
            event_timestamp_millis: SagaContext::now_millis(),
        }
    }

    fn waiter(
        bus: &SagaChoreographyBus,
        context: &SagaContext,
    ) -> (
        local_sync::PendingAsk<SagaReplyToResult>,
        Result<(), SagaBusPublishError>,
        local_sync::mpsc::ActorHandle,
    ) {
        let (tx, rx) = mpsc::channel();
        let (probe, handle) = local_sync::mpsc::spawn(
            8,
            move |(bus, context, reply): (SagaChoreographyBus, SagaContext, SagaReplyToHandle)| {
                let result = bus.register_terminal_reply_for_run(&context, reply);
                tx.send(result).unwrap();
            },
        );
        let pending = probe
            .ask_delegated(|reply| (bus.clone(), context.clone(), reply))
            .unwrap();
        let result = rx.recv_timeout(Duration::from_secs(3)).unwrap();
        (pending, result, handle)
    }

    crate::define_saga_workflow_contract! {
        struct Workflow {
            saga_type: "wave1b",
            first_step: a,
            failure_authority: any,
            success_criteria: all_of [a],
            overall_timeout_ms: 30_000,
            stalled_timeout_ms: 10_000,
            steps: { a => { participant: "a", depends_on: on_start } }
        }
    }

    #[test]
    fn role_subscription_owns_dynamic_registration_names() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<Workflow>()
            .unwrap();
        bus.attach_terminal_resolver_for_contract::<Workflow>("qa")
            .unwrap();
        {
            let saga_type = String::from("wave1b");
            let step_name = String::from("a");
            bus.subscribe_workflow_step_fn(&saga_type, &step_name, |_| true)
                .unwrap();
        }
        assert!(
            bus.publish_strict(SagaChoreographyEvent::SagaStarted {
                context: context(94),
                payload: Vec::new()
            })
            .is_ok()
        );
    }

    #[test]
    fn observers_cannot_mask_missing_roles_and_failed_observers_are_diagnostic_only() {
        for participant_live in [false, true] {
            let bus = SagaChoreographyBus::new();
            bus.register_workflow_contract_provider::<Workflow>()
                .unwrap();
            bus.attach_terminal_resolver_for_contract::<Workflow>("qa")
                .unwrap();
            bus.subscribe_workflow_step_fn("wave1b", "a", move |_| participant_live)
                .unwrap();
            for _ in 0..4 {
                bus.subscribe_checked_fn("wave1b", |_| true).unwrap();
            }
            bus.subscribe_checked_fn("wave1b", |_| false).unwrap();
            let c = context(95);
            let result = bus.publish_strict(SagaChoreographyEvent::SagaStarted {
                context: c.clone(),
                payload: Vec::new(),
            });
            if participant_live {
                assert!(result.is_ok());
                assert!(bus.take_terminal_outcome_for_run(&c).is_none());
            } else {
                assert!(matches!(
                    result,
                    Err(SagaBusPublishError::RequiredPathDeliveryShortfall { .. })
                ));
                assert!(matches!(
                    bus.take_terminal_outcome_for_run(&c),
                    Some(SagaTerminalOutcome::Quarantined { .. })
                ));
            }
        }
    }

    #[test]
    fn every_rejected_start_settles_run_waiters() {
        #[derive(Default)]
        struct RefuseJournal(crate::InMemoryTerminalResolverJournal);
        impl TerminalResolverJournal for RefuseJournal {
            fn append(
                &self,
                _: SagaChoreographyEvent,
            ) -> Result<u64, crate::TerminalResolverJournalError> {
                Err(crate::TerminalResolverJournalError::Storage(
                    "simulated".into(),
                ))
            }
            fn append_batch(
                &self,
                events: &[SagaChoreographyEvent],
            ) -> Result<Vec<u64>, crate::TerminalResolverJournalError> {
                if events.is_empty() {
                    return Ok(Vec::new());
                }
                Err(crate::TerminalResolverJournalError::Storage(
                    "simulated".into(),
                ))
            }
            delegate_journal!(0: max_run_start_millis, read_all, read_saga_for_type_bounded, visit_unresolved_runs_for_saga_type, maintenance);
        }
        for case in 0..6 {
            let bus = SagaChoreographyBus::new();
            if case != 0 {
                if case == 5 {
                    bus.attach_durable_terminal_resolver_for_contract::<Workflow, _>(
                        "qa",
                        Arc::new(RefuseJournal::default()),
                    )
                    .unwrap();
                    bus.activate_terminal_resolver_recovery("wave1b").unwrap();
                } else {
                    bus.attach_terminal_resolver_for_contract::<Workflow>("qa")
                        .unwrap();
                }
            }
            if case != 1 {
                bus.register_workflow_contract_provider::<Workflow>()
                    .unwrap();
            }
            if case != 3 {
                bus.subscribe_workflow_step_fn("wave1b", "a", |_| true)
                    .unwrap();
            }
            let mut c = context(96);
            c.saga_started_at_millis += 1_000;
            if case == 2 {
                c.step_name = "wrong".into();
            }
            if case == 4 {
                let _ = bus.gate("wave1b").unwrap().raise(&c, RunPhase::Completed);
            }
            let (run, result, h2) = waiter(&bus, &c);
            assert!(result.is_ok());
            assert!(
                bus.publish_strict(SagaChoreographyEvent::SagaStarted {
                    context: c,
                    payload: Vec::new()
                })
                .is_err(),
                "case={case}"
            );
            if case == 4 {
                // PB-07: a replay start for an already-known run must not cancel its waiter.
                assert!(
                    !bus.lock_run_waiters().is_empty(),
                    "case=4 must preserve existing waiter for already-known run"
                );
            } else {
                assert!(
                    matches!(run.wait_timeout(Duration::from_secs(1)), Ok(Err(_))),
                    "run case={case}"
                );
            }
            h2.shutdown();
        }
    }

    #[test]
    fn failed_topic_attachment_never_leaks_actor_or_commits_policy() {
        let bus = SagaChoreographyBus::new();
        let release = bus.release_waiter();
        let journal = Arc::new(crate::InMemoryTerminalResolverJournal::default());
        let mut policy = Workflow::terminal_policy();
        policy.saga_type = "".into();
        assert!(
            bus.attach_durable_terminal_resolver(policy, "qa", journal.clone())
                .is_err()
        );
        assert!(bus.read_state().runtimes.is_empty());
        drop(bus);
        assert!(
            release.wait_timeout(Duration::from_millis(200)),
            "failed attachment leaked an unowned resolver"
        );
        assert_eq!(Arc::strong_count(&journal), 1);
    }

    #[test]
    fn conflicting_attachment_is_rejected_and_detach_removes_policy() {
        let bus = SagaChoreographyBus::new();
        let policy = Workflow::terminal_policy();
        bus.attach_terminal_resolver(policy.clone(), "qa").unwrap();
        bus.attach_terminal_resolver(Workflow::terminal_policy(), "qa")
            .unwrap();
        let mut conflicting = policy.clone();
        conflicting.stalled_timeout += Duration::from_secs(1);
        assert!(bus.attach_terminal_resolver(conflicting, "qa").is_err());
        assert!(bus.attach_terminal_resolver(policy, "other").is_err());
        assert!(bus.detach_terminal_resolver("wave1b"));
        assert!(!bus.read_state().runtimes.contains_key("wave1b"));
    }

    #[test]
    fn delivery_receipt_fails_closed_on_checked_counter_overflow() {
        let mut receipt = DeliveryReceipt {
            attempted: u32::MAX,
            delivered: u32::MAX,
            ..Default::default()
        };
        let step_a: Arc<str> = Arc::from("a");
        receipt.record(&step_a, true);
        assert!(
            receipt.overflowed,
            "overflow must never masquerade as successful coverage"
        );
    }

    #[test]
    fn quarantine_escalation_replaces_cached_reply_before_notifying() {
        let bus = SagaChoreographyBus::new();
        let c = context(99);
        let ordinary = SagaTerminalReply {
            responder: "ordinary".into(),
            outcome: SagaTerminalOutcome::Completed { context: c.clone() },
        };
        bus.complete_terminal_reply_for_run(&c, ordinary);
        bus.fence_delivery(&c, "delivery uncertainty".into());
        assert!(matches!(
            bus.take_terminal_reply_for_run(&c).unwrap().outcome,
            SagaTerminalOutcome::Quarantined { .. }
        ));
    }

    #[test]
    fn resolver_shutdown_and_journal_drop_run_outside_state_lock() {
        struct Journal {
            inner: crate::InMemoryTerminalResolverJournal,
            state: Weak<RwLock<BusState>>,
            dropped: mpsc::Sender<bool>,
        }
        impl Drop for Journal {
            fn drop(&mut self) {
                let unlocked = self
                    .state
                    .upgrade()
                    .is_some_and(|state| state.try_write().is_ok());
                self.dropped.send(unlocked).unwrap();
            }
        }
        impl TerminalResolverJournal for Journal {
            delegate_journal!(inner: append_batch, append, max_run_start_millis, read_all, read_saga_for_type_bounded, visit_unresolved_runs_for_saga_type, maintenance);
        }
        let bus = SagaChoreographyBus::new();
        let (tx, rx) = mpsc::channel();
        let journal = Arc::new(Journal {
            inner: Default::default(),
            state: Arc::downgrade(&bus.inner.state),
            dropped: tx,
        });
        bus.attach_durable_terminal_resolver(
            TerminalPolicy::order_lifecycle_default(),
            "qa",
            journal,
        )
        .unwrap();
        assert!(bus.detach_terminal_resolver("order_lifecycle"));
        assert!(rx.recv_timeout(Duration::from_secs(3)).unwrap());
    }

    #[test]
    fn ephemeral_fifo_evicts_failed_fingerprints_but_pins_active_and_quarantined() {
        let mut index = AdmissionIndex::ephemeral(AdmissionLimits::with_capacity(3));
        let active = context(1);
        let quarantine = context(2);
        let failed = context(3);
        index.raise(
            active.saga_id,
            active.saga_started_at_millis,
            RunPhase::Active,
        );
        index.raise(
            quarantine.saga_id,
            quarantine.saga_started_at_millis,
            RunPhase::Quarantined,
        );
        index.raise(
            failed.saga_id,
            failed.saga_started_at_millis,
            RunPhase::Active,
        );
        let event = SagaChoreographyEvent::StepCompleted {
            context: failed.clone(),
            output: Vec::new(),
            saga_input: Vec::new(),
            compensation_available: true,
            has_declared_effect: false,
        };
        assert!(index.observe(&event));
        index.raise(
            failed.saga_id,
            failed.saga_started_at_millis,
            RunPhase::Failed,
        );
        assert_eq!(index.fingerprints, 1);
        assert!(index.has_capacity_for(&context(4)));
        assert_eq!(index.phase(&active), Some(RunPhase::Active));
        assert_eq!(index.phase(&quarantine), Some(RunPhase::Quarantined));
        assert_eq!(index.phase(&failed), None);
        assert_eq!(index.fingerprints, 0);
        assert!(index.ordinary_runs.is_empty());
    }

    #[test]
    fn waiter_capacity_is_distinct_from_duplicate_and_cancel_releases_slot() {
        let bus = SagaChoreographyBus::new();
        bus.lock_run_waiters().capacity = 1;
        let first = context(1);
        let (pending, result, h1) = waiter(&bus, &first);
        assert!(result.is_ok());
        let (duplicate, result, h2) = waiter(&bus, &first);
        assert!(matches!(result, Err(SagaBusPublishError::DuplicateWaiter)));
        assert!(
            duplicate
                .wait()
                .unwrap()
                .unwrap_err()
                .as_str()
                .contains("already registered")
        );
        let (full, result, h3) = waiter(&bus, &context(2));
        assert!(matches!(
            result,
            Err(SagaBusPublishError::WaiterRegistryFull)
        ));
        assert!(full.wait().unwrap().unwrap_err().as_str().contains("full"));
        assert!(bus.cancel_terminal_reply_for_run(&first));
        assert!(pending.wait().is_err());
        let (_pending, result, h4) = waiter(&bus, &context(2));
        assert!(result.is_ok());
        for handle in [h1, h2, h3, h4] {
            handle.shutdown();
        }
    }

    #[test]
    fn ttl_lazy_sweep_reclaims_expired_run_waiters_without_bus_state_write() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default().with_waiter_ttl(Duration::from_millis(2)),
        );
        let (run, result, h1) = waiter(&bus, &context(11));
        assert!(result.is_ok());
        thread::sleep(Duration::from_millis(5));
        let state_read = bus.read_state();
        bus.sweep_waiters();
        drop(state_read);
        assert!(bus.lock_run_waiters().is_empty());
        assert!(matches!(
            run.wait().expect("expired waiter should receive reply"),
            Err(crate::SagaReplyError::Expired)
        ));
        h1.shutdown();
    }

    #[test]
    fn duplicate_active_start_preserves_live_waiter_and_capacity_rejection_settles_exact_waiter() {
        for duplicate in [true, false] {
            let bus = SagaChoreographyBus::new();
            let first = context(21);
            bus.attach_terminal_resolver_inner(
                TerminalPolicy {
                    saga_type: "wave1b".into(),
                    ..TerminalPolicy::order_lifecycle_default()
                },
                "qa",
                None,
                AdmissionLimits::with_capacity(1),
            )
            .unwrap();
            let start = SagaChoreographyEvent::SagaStarted {
                context: first.clone(),
                payload: Vec::new(),
            };
            let _ = bus
                .gate("wave1b")
                .unwrap()
                .admit_start(&start, &first, 1)
                .unwrap_or_else(|_| panic!("first admitted"));
            let target = if duplicate {
                first.clone()
            } else {
                context(22)
            };
            let (pending, result, handle) = waiter(&bus, &target);
            assert!(result.is_ok());
            assert!(
                bus.publish_strict(SagaChoreographyEvent::SagaStarted {
                    context: target,
                    payload: Vec::new()
                })
                .is_err()
            );
            if duplicate {
                // PB-07: refusing a duplicate SagaStarted must NOT cancel the live waiter.
                assert!(
                    !bus.lock_run_waiters().is_empty(),
                    "duplicate SagaStarted must leave the live waiter registered"
                );
                assert!(bus.complete_terminal_reply_for_run(
                    &first,
                    SagaTerminalReply {
                        responder: "qa".into(),
                        outcome: SagaTerminalOutcome::Completed {
                            context: first.clone(),
                        },
                    },
                ));
                assert!(matches!(
                    pending.wait_timeout(Duration::from_secs(1)),
                    Ok(Ok(_))
                ));
            } else {
                assert!(matches!(
                    pending.wait_timeout(Duration::from_millis(200)),
                    Ok(Err(_))
                ));
            }
            handle.shutdown();
        }
    }

    #[test]
    fn repeated_create_drop_is_synchronous_and_starts_no_background_worker() {
        for _ in 0..500 {
            let bus = SagaChoreographyBus::new();
            assert!(!bus.inner.watchdog_started.load(Ordering::Acquire));
            let released = bus.release_waiter();
            drop(bus);
            assert!(released.wait_timeout(Duration::ZERO));
        }
    }

    #[test]
    fn terminal_cache_is_committed_before_waiter_wakes_from_actor_callback() {
        let bus = SagaChoreographyBus::new();
        let c = context(31);
        let (pending, result, waiter_handle) = waiter(&bus, &c);
        assert!(result.is_ok());
        let (tx, rx) = mpsc::channel();
        let reader = bus.clone();
        let read_context = c.clone();
        let join = thread::spawn(move || {
            pending
                .wait_timeout(Duration::from_secs(3))
                .unwrap()
                .unwrap();
            tx.send(reader.take_terminal_outcome_for_run(&read_context))
                .unwrap();
        });
        let (probe, handle) = local_sync::mpsc::spawn(8, move |(): ()| {
            bus.complete_terminal_reply_for_run(
                &c,
                SagaTerminalReply {
                    responder: "qa".into(),
                    outcome: SagaTerminalOutcome::Completed { context: c.clone() },
                },
            );
        });
        probe.tell(());
        assert!(matches!(
            rx.recv_timeout(Duration::from_secs(3)).unwrap(),
            Some(SagaTerminalOutcome::Completed { .. })
        ));
        join.join().unwrap();
        handle.shutdown();
        waiter_handle.shutdown();
    }
}

#[cfg(test)]
mod streaming_attach_tests {
    use super::super::*;
    use crate::{
        InMemoryTerminalResolverJournal, TerminalResolverJournalEntry, TerminalResolverJournalError,
    };
    use std::sync::atomic::AtomicUsize;
    use std::time::Instant;

    struct DelegatingJournal<J>(J);

    impl<J: TerminalResolverJournal> TerminalResolverJournal for DelegatingJournal<J> {
        delegate_journal!(0: append_batch, max_run_start_millis, append, read_all, read_saga_for_type_bounded, visit_unresolved_runs_for_saga_type, maintenance);
    }

    fn assert_custom_journal_rejects_every_batch_position<J: TerminalResolverJournal>(
        open: impl Fn() -> DelegatingJournal<J>,
    ) {
        let valid = [1, 2, 3].map(|id| crate::saga_started(context(id), Vec::new()));
        for position in 0..valid.len() {
            let mut batch = valid.clone();
            let mut invalid_context = context(100);
            invalid_context.saga_type = "wrong_topic".into();
            batch[position] = crate::saga_started(invalid_context, Vec::new());
            let journal = open();
            assert!(journal.append_batch(&batch).is_err());
            drop(journal);

            let reopened = open();
            assert!(
                reopened.read_all().unwrap().is_empty(),
                "failed row {position} left a partial batch"
            );
            assert_eq!(reopened.max_run_start_millis().unwrap(), 0);
        }
        let journal = open();
        assert!(journal.append_batch(&[]).unwrap().is_empty());
        assert_eq!(journal.append_batch(&valid).unwrap(), vec![1, 2, 3]);
        drop(journal);
        let rows = open().read_all().unwrap();
        assert_eq!(rows.len(), valid.len());
        for (row, event) in rows.iter().zip(valid) {
            assert_eq!(row.sequence, event.context().saga_id.get());
            assert_eq!(row.event.context(), event.context());
        }
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_custom_journal_rejects_every_batch_position() {
        let dir = tempfile::tempdir().unwrap();
        assert_custom_journal_rejects_every_batch_position(|| {
            DelegatingJournal(
                crate::LmdbTerminalResolverJournal::open(dir.path(), "order_lifecycle").unwrap(),
            )
        });
    }

    #[test]
    fn memory_custom_journal_rejects_every_batch_position() {
        let journal =
            Arc::new(InMemoryTerminalResolverJournal::for_saga_type("order_lifecycle").unwrap());
        assert_custom_journal_rejects_every_batch_position(|| DelegatingJournal(journal.clone()));
    }

    struct StreamingOnly<J> {
        inner: J,
        visits: AtomicUsize,
    }

    impl<J: TerminalResolverJournal> TerminalResolverJournal for StreamingOnly<J> {
        fn read_all(
            &self,
        ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError> {
            panic!("resolver attach must stream, never read_all")
        }
        fn visit_unresolved_runs_for_saga_type(
            &self,
            saga_type: &str,
            visitor: &mut dyn FnMut(
                &TerminalResolverJournalEntry,
            ) -> Result<(), TerminalResolverJournalError>,
        ) -> Result<(), TerminalResolverJournalError> {
            self.inner
                .visit_unresolved_runs_for_saga_type(saga_type, &mut |entry| {
                    self.visits.fetch_add(1, Ordering::SeqCst);
                    visitor(entry)
                })
        }
        delegate_journal!(inner: append_batch, max_run_start_millis, append, read_saga_for_type_bounded, maintenance);
    }

    fn context(id: u64) -> SagaContext {
        let now = SagaContext::now_millis();
        SagaContext {
            saga_id: SagaId::new(id),
            saga_type: "order_lifecycle".into(),
            step_name: "create_order".into(),
            correlation_id: id,
            causation_id: id,
            trace_id: id,
            step_index: 0,
            attempt: 0,
            initiator_peer_id: [0; 32],
            saga_started_at_millis: now,
            event_timestamp_millis: now,
        }
    }

    fn exercise<J: TerminalResolverJournal>(inner: J, ordinary: u64) {
        if ordinary > 0 {
            let mut seeded = Vec::with_capacity((ordinary as usize) * 2);
            for id in 1..=ordinary {
                let context = context(id);
                seeded.push(SagaChoreographyEvent::SagaStarted {
                    context: context.clone(),
                    payload: vec![],
                });
                seeded.push(SagaChoreographyEvent::SagaCompleted { context });
            }
            inner.append_batch(&seeded).unwrap();
        }
        let active = context(ordinary + 1);
        let quarantined = context(ordinary + 2);
        for context in [&active, &quarantined] {
            inner
                .append(SagaChoreographyEvent::SagaStarted {
                    context: context.clone(),
                    payload: vec![],
                })
                .unwrap();
        }
        inner
            .append(SagaChoreographyEvent::SagaQuarantined {
                context: quarantined.clone(),
                reason: "uncertain".into(),
                step: quarantined.step_name.clone(),
                participant_id: "test".into(),
            })
            .unwrap();
        let journal = Arc::new(StreamingOnly {
            inner,
            visits: AtomicUsize::new(0),
        });
        let bus = SagaChoreographyBus::new();
        bus.attach_durable_terminal_resolver(
            TerminalPolicy::order_lifecycle_default(),
            "stream-test",
            journal.clone(),
        )
        .unwrap();
        assert_eq!(journal.visits.load(Ordering::SeqCst), 3);
        let gate = bus.read_state().runtimes["order_lifecycle"].gate.clone();
        assert_eq!(gate.index().resident_ids(), 2);
        assert_eq!(gate.phase(&active), Some(RunPhase::Active));
        assert_eq!(gate.phase(&quarantined), Some(RunPhase::Quarantined));
        bus.activate_terminal_resolver_recovery("order_lifecycle")
            .unwrap();
        let mut successor = quarantined;
        successor.saga_started_at_millis += 1;
        assert!(
            bus.publish_strict(SagaChoreographyEvent::SagaStarted {
                context: successor,
                payload: vec![]
            })
            .is_err()
        );
        bus.publish_strict(SagaChoreographyEvent::StepCompleted {
            context: active.clone(),
            output: vec![],
            saga_input: vec![],
            compensation_available: false,
            has_declared_effect: false,
        })
        .unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if let Some(outcome) = bus.take_terminal_outcome_for_run(&active) {
                assert!(matches!(outcome, SagaTerminalOutcome::Completed { .. }));
                break;
            }
            assert!(
                Instant::now() < deadline,
                "restored active run did not complete"
            );
            std::thread::yield_now();
        }
    }

    #[test]
    fn resolver_attach_never_calls_read_all() {
        exercise(InMemoryTerminalResolverJournal::default(), 0);
    }

    #[test]
    fn memory_resolver_attach_skips_5000_resolved_runs() {
        exercise(InMemoryTerminalResolverJournal::default(), 5_000);
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_resolver_attach_skips_5000_resolved_runs() {
        let dir = tempfile::tempdir().unwrap();
        exercise(
            crate::LmdbTerminalResolverJournal::open(dir.path(), "order_lifecycle").unwrap(),
            5_000,
        );
    }
    #[test]
    fn streaming_storage_error_does_not_fall_back_to_read_all() {
        #[derive(Default)]
        struct Broken(InMemoryTerminalResolverJournal);
        impl TerminalResolverJournal for Broken {
            fn read_all(
                &self,
            ) -> Result<Vec<TerminalResolverJournalEntry>, TerminalResolverJournalError>
            {
                panic!("must not mask streaming storage errors")
            }
            fn visit_unresolved_runs_for_saga_type(
                &self,
                _: &str,
                _: &mut dyn FnMut(
                    &TerminalResolverJournalEntry,
                ) -> Result<(), TerminalResolverJournalError>,
            ) -> Result<(), TerminalResolverJournalError> {
                Err(TerminalResolverJournalError::Storage(
                    "simulated streaming failure".into(),
                ))
            }
            delegate_journal!(0: append_batch, max_run_start_millis, append, read_saga_for_type_bounded, maintenance);
        }
        let bus = SagaChoreographyBus::new();
        let err = bus
            .attach_durable_terminal_resolver(
                TerminalPolicy::order_lifecycle_default(),
                "error-test",
                Arc::new(Broken::default()),
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("simulated streaming failure"),
            "{err}"
        );
        assert!(bus.read_state().runtimes.is_empty());
    }
}

#[cfg(test)]
mod wave3_tests {
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    use icanact_core::local_sync;

    use super::super::admission::{AdmissionIndex, AdmissionLimits, Fence, ResolverGate, RunPhase};
    use super::super::ingress::{IngressDelivery, IngressOrder, ResolverIngress};
    use super::super::resolver_actor::{TerminalResolverActor, TerminalResolverTell};
    use super::super::{
        DEFAULT_RESOLVER_MAILBOX_CAPACITY, SagaBusConfig, SagaBusPublishError, SagaBusSetupError,
        SagaChoreographyBus,
    };
    use crate::{
        DependencySpec, FailureAuthority, InMemoryTerminalResolverJournal, SagaChoreographyEvent,
        SagaContext, SagaId, SagaTerminalOutcome, SagaWorkflowContract, SagaWorkflowStepContract,
        SuccessCriteria, TERMINAL_RESOLVER_STEP, TerminalPolicy, TerminalResolverJournal,
        TerminalResolverJournalError,
    };

    struct W3Chain;
    const W3_STEPS: &[SagaWorkflowStepContract] = &[
        SagaWorkflowStepContract {
            step_name: "a",
            participant_id: "pa",
            depends_on: DependencySpec::OnSagaStart,
        },
        SagaWorkflowStepContract {
            step_name: "b",
            participant_id: "pb",
            depends_on: DependencySpec::After("a"),
        },
    ];

    impl SagaWorkflowContract for W3Chain {
        fn saga_type() -> &'static str {
            "wave3_chain"
        }
        fn first_step() -> &'static str {
            "a"
        }
        fn steps() -> &'static [SagaWorkflowStepContract] {
            W3_STEPS
        }
        fn terminal_policy() -> TerminalPolicy {
            let mut criteria = HashSet::new();
            criteria.insert("b".into());
            TerminalPolicy::new_unchecked(
                Self::saga_type().into(),
                "w3-policy".into(),
                FailureAuthority::AnyParticipant,
                SuccessCriteria::AllOf(criteria),
                Duration::from_secs(30),
                Duration::from_secs(30),
                &[],
            )
        }
    }

    fn ctx(id: u64, step: &str, started_at: u64) -> SagaContext {
        SagaContext::from_parts_unchecked(
            SagaId::new(id),
            W3Chain::saga_type(),
            step,
            id,
            id,
            id,
            0,
            0,
            [0; 32],
            started_at,
            started_at,
        )
    }

    fn started(c: &SagaContext) -> SagaChoreographyEvent {
        SagaChoreographyEvent::SagaStarted {
            context: c.clone(),
            payload: Vec::new(),
        }
    }

    fn completed(c: &SagaContext, step: &str, trace: u64, comp: bool) -> SagaChoreographyEvent {
        let mut next = c.next_step_unchecked(step);
        next.trace_id = trace;
        SagaChoreographyEvent::StepCompleted {
            context: next,
            output: Vec::new(),
            saga_input: Vec::new(),
            compensation_available: comp,
            has_declared_effect: false,
        }
    }

    fn assert_unknown_run(bus: &SagaChoreographyBus, event: SagaChoreographyEvent) {
        let error = bus
            .publish_strict(event)
            .expect_err("publication for an unknown run must fail admission");
        assert!(
            matches!(&error, SagaBusPublishError::AdmissionRejected { reason, .. } if reason.contains("unknown saga run")),
            "unexpected publish error: {error:?}"
        );
    }

    fn enqueue_resolver_event(bus: &SagaChoreographyBus, event: SagaChoreographyEvent) {
        let (resolver_ref, gate) = {
            let state = bus.read_state();
            let runtime = &state.runtimes[event.context().saga_type()];
            (runtime.resolver_ref.clone(), Arc::clone(&runtime.gate))
        };
        gate.enqueue_ingest(
            &resolver_ref,
            Box::new(ResolverIngress {
                kind: Default::default(),
                event,
                delivered_steps: HashSet::new(),
            }),
        )
        .unwrap();
    }

    fn setup_bus<J: TerminalResolverJournal>(
        journal: Option<Arc<J>>,
    ) -> (SagaChoreographyBus, Arc<Mutex<Vec<SagaChoreographyEvent>>>) {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<W3Chain>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&seen);
        bus.subscribe_checked_fn(W3Chain::saga_type(), move |e| {
            sink.lock().unwrap().push(e.clone());
            true
        })
        .unwrap();
        for step in W3_STEPS {
            bus.subscribe_workflow_step_fn(W3Chain::saga_type(), step.step_name, |_| true)
                .unwrap();
        }
        if let Some(j) = journal {
            bus.attach_durable_terminal_resolver_for_contract::<W3Chain, J>("w3-res", j)
                .unwrap();
            bus.activate_terminal_resolver_recovery_for_contract::<W3Chain>()
                .unwrap();
        } else {
            bus.attach_terminal_resolver_for_contract::<W3Chain>("w3-res")
                .unwrap();
        }
        (bus, seen)
    }

    fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if pred() {
                return true;
            }
            thread::sleep(Duration::from_millis(5));
        }
        pred()
    }

    #[test]
    fn pb01_external_publish_of_terminal_resolver_step_is_rejected() {
        let (bus, _seen) = setup_bus::<InMemoryTerminalResolverJournal>(None);
        let c = ctx(101, "a", SagaContext::now_millis());
        bus.publish_strict(started(&c)).unwrap();

        let external_completed = SagaChoreographyEvent::SagaCompleted {
            context: c.next_step_unchecked(TERMINAL_RESOLVER_STEP),
        };
        let err = bus
            .publish_strict(external_completed)
            .expect_err("external SagaCompleted with TERMINAL_RESOLVER_STEP must be rejected");
        assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
        assert!(bus.take_terminal_outcome_for_run(&c).is_none());

        let external_failed = SagaChoreographyEvent::SagaFailed {
            context: c.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "not from resolver".into(),
            failure: None,
        };
        let err = bus
            .publish_strict(external_failed)
            .expect_err("external SagaFailed with TERMINAL_RESOLVER_STEP must be rejected");
        assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
        assert!(bus.take_terminal_outcome_for_run(&c).is_none());

        // Unknown run quarantine with caller-supplied TERMINAL_RESOLVER_STEP must not store outcome.
        let unknown = ctx(102, TERMINAL_RESOLVER_STEP, SagaContext::now_millis());
        let _ = bus.publish_strict(SagaChoreographyEvent::SagaQuarantined {
            context: unknown.clone(),
            reason: "not from resolver".into(),
            step: TERMINAL_RESOLVER_STEP.into(),
            participant_id: TERMINAL_RESOLVER_STEP.into(),
        });
        assert!(bus.take_terminal_outcome_for_run(&unknown).is_none());

        // publish_to_saga_type always passes PublishOrigin::External.
        let _ = bus.publish_to_saga_type(
            W3Chain::saga_type(),
            SagaChoreographyEvent::SagaCompleted {
                context: c.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            },
        );
        assert!(bus.take_terminal_outcome_for_run(&c).is_none());

        // publish_from_resolver carries PublishOrigin::Resolver and commits terminal outcome.
        let _ = bus.publish_from_resolver(SagaChoreographyEvent::SagaCompleted {
            context: c.next_step_unchecked(TERMINAL_RESOLVER_STEP),
        });
        assert!(matches!(
            bus.take_terminal_outcome_for_run(&c),
            Some(SagaTerminalOutcome::Completed { .. })
        ));
    }

    #[test]
    fn pb04_has_older_quarantine_and_post_failure_escalation_parity() {
        let mut index = AdmissionIndex::durable(AdmissionLimits::with_capacity(16));
        let r1 = ctx(201, "a", 1_000);
        let r2 = ctx(201, "a", 2_000);
        assert!(index.observe(&started(&r1)));
        assert!(index.observe(&started(&r2)));
        assert!(index.raise(r1.saga_id, r1.saga_started_at_millis, RunPhase::Quarantined));
        assert!(index.has_older_quarantine(&r2));
        assert_eq!(index.fence(&completed(&r2, "b", 1, false)), Fence::Escalate);
        assert_eq!(
            index.fence(&SagaChoreographyEvent::SagaQuarantined {
                context: r2.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                reason: "q".into(),
                step: "a".into(),
                participant_id: "pa".into(),
            }),
            Fence::RetainOnly
        );

        // Pending fence on older run also triggers has_older_quarantine.
        let r3 = ctx(202, "a", 1_000);
        let r4 = ctx(202, "a", 2_000);
        index.queue_pending_fence_or_overflow(&r3);
        assert!(index.has_older_quarantine(&r4));
        assert_eq!(index.fence(&completed(&r4, "b", 1, false)), Fence::Escalate);

        // Post-failure escalation parity on Failed run.
        let rf = ctx(203, "a", 1_000);
        assert!(index.observe(&started(&rf)));
        assert!(index.raise(rf.saga_id, rf.saga_started_at_millis, RunPhase::Failed));
        assert_eq!(
            index.fence(&SagaChoreographyEvent::StepFailed {
                context: rf.next_step_unchecked("a"),
                participant_id: "pa".into(),
                error_code: None,
                error: "late".into(),
                requires_compensation: true,
            }),
            Fence::Escalate
        );
        assert_eq!(
            index.fence(&SagaChoreographyEvent::CompensationFailed {
                context: rf.next_step_unchecked("a"),
                participant_id: "pa".into(),
                error: "comp boom".into(),
                is_ambiguous: false,
            }),
            Fence::Escalate
        );

        // Live fence_delivery on r1 raises and broadcasts quarantine for active successor r2.
        let (bus, seen) = setup_bus::<InMemoryTerminalResolverJournal>(None);
        let base = SagaContext::now_millis();
        let old = ctx(204, "a", base);
        let succ = ctx(204, "a", base + 5);
        let gate = bus.read_state().runtimes[W3Chain::saga_type()].gate.clone();
        assert!(gate.index().observe(&started(&old)));
        assert!(gate.index().observe(&started(&succ)));
        let _ = bus.fence_delivery(&old, "older failure".into());
        assert_eq!(gate.phase(&old), Some(RunPhase::Quarantined));
        assert_eq!(gate.phase(&succ), Some(RunPhase::Quarantined));
        assert!(matches!(
            bus.take_terminal_outcome_for_run(&succ),
            Some(SagaTerminalOutcome::Quarantined { .. })
        ));
        assert!(seen.lock().unwrap().iter().any(|e| matches!(
            e,
            SagaChoreographyEvent::SagaQuarantined { context, .. }
                if context.saga_id == succ.saga_id
                    && context.saga_started_at_millis == succ.saga_started_at_millis
        )));
    }

    #[test]
    fn pb05_detach_guard_blocks_reattach_and_policy_wiring_and_high_water() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<W3Chain>()
            .unwrap();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        {
            let mut state = bus.write_state();
            state.detaching_types.insert(W3Chain::saga_type().into());
        }
        let err = bus
            .attach_durable_terminal_resolver(W3Chain::terminal_policy(), "w3", journal.clone())
            .expect_err("attach must fail while detaching");
        assert!(
            matches!(err, SagaBusSetupError::ConflictingPolicy { ref detail, .. } if detail.contains("detaching")),
            "unexpected error: {err:?}"
        );
        {
            let mut state = bus.write_state();
            state.detaching_types.remove(W3Chain::saga_type());
        }
        // Empty workflow_steps auto-populates from registered contract.
        bus.attach_terminal_resolver(W3Chain::terminal_policy(), "w3")
            .unwrap();
        assert_eq!(
            bus.read_state().runtimes[W3Chain::saga_type()]
                .policy
                .workflow_steps(),
            W3_STEPS
        );
        assert!(bus.detach_terminal_resolver(W3Chain::saga_type()));

        // Mismatched non-empty workflow_steps rejected.
        let wrong_policy =
            W3Chain::terminal_policy().with_owned_workflow_steps_unchecked(vec![W3_STEPS[0]]);
        assert!(matches!(
            bus.attach_terminal_resolver(wrong_policy, "w3"),
            Err(SagaBusSetupError::ConflictingPolicy { .. })
        ));

        // High-water mark exceeding ceiling returns typed JournalError.
        #[derive(Default)]
        struct BadHighWater(InMemoryTerminalResolverJournal);
        impl TerminalResolverJournal for BadHighWater {
            fn max_run_start_millis(&self) -> Result<u64, TerminalResolverJournalError> {
                Ok(u64::MAX)
            }
            delegate_journal!(0: append_batch, append, read_all, read_saga_for_type_bounded, visit_unresolved_runs_for_saga_type, maintenance);
        }
        let err = bus
            .attach_durable_terminal_resolver_for_contract::<W3Chain, _>(
                "w3",
                Arc::new(BadHighWater::default()),
            )
            .expect_err("high-water overflow must fail closed");
        assert!(matches!(err, SagaBusSetupError::JournalError(_)), "{err:?}");
    }

    #[test]
    fn pb08_ingress_drop_panic_in_quarantine_subscriber_does_not_abort() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<W3Chain>()
            .unwrap();
        for step in W3_STEPS {
            bus.subscribe_workflow_step_fn(W3Chain::saga_type(), step.step_name, |_| true)
                .unwrap();
        }
        bus.subscribe_checked_fn(W3Chain::saga_type(), |event| match event {
            SagaChoreographyEvent::SagaStarted { .. } => panic!("start panic"),
            SagaChoreographyEvent::SagaQuarantined { .. } => {
                panic!("quarantine subscriber panic during unwind")
            }
            _ => true,
        })
        .unwrap();
        bus.attach_terminal_resolver_for_contract::<W3Chain>("w3")
            .unwrap();
        let c = ctx(301, "a", SagaContext::now_millis());
        let res = bus.publish_strict(started(&c));
        assert!(matches!(
            res,
            Err(SagaBusPublishError::PartialDelivery { .. })
        ));
        let gate = bus.read_state().runtimes[W3Chain::saga_type()].gate.clone();
        assert_eq!(gate.phase(&c), Some(RunPhase::Quarantined));
    }

    #[test]
    fn pb09_watchdog_wake_pending_refill_transactional_complete_and_ingress_drain() {
        // PB-09.1: raise / observe / track_pending_fence wake watchdog outside admission lock.
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default().with_watchdog_tick_interval(Duration::from_secs(60)),
        );
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let adm = AdmissionIndex::durable(AdmissionLimits::with_capacity(2));
        let gate = Arc::new(ResolverGate {
            saga_type: W3Chain::saga_type().into(),
            journal: Some(journal.clone()),
            mailbox_capacity: DEFAULT_RESOLVER_MAILBOX_CAPACITY,
            limits: adm.limits(),
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger: Arc::clone(&adm.quarantine_ledger),
            admission: Mutex::new(adm),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let epoch0 = bus.inner.watchdog.0.lock().unwrap().work_epoch;
        let c1 = ctx(401, "a", SagaContext::now_millis());
        assert!(gate.observe(&started(&c1)));
        assert!(bus.inner.watchdog.0.lock().unwrap().work_epoch > epoch0);

        // PB-09.2: resident unpersisted quarantine beyond max_ids stays pending
        // and is retried by retry_pending_fences.
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(W3Chain::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("w3"),
            saga_type: W3Chain::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };
        let mut idx = gate.index();
        // Reset resident active run so max_ids = 2 fits both q1 and q2, then fill
        // pending (cap = 2) with q1 and c1 while q2 is resident.
        idx.ids.remove(&c1.saga_id);
        idx.runs = 0;
        let q1 = ctx(402, "a", 1_000);
        let q2 = ctx(402, "a", 2_000);
        assert!(idx.raise(q1.saga_id, q1.saga_started_at_millis, RunPhase::Quarantined));
        assert!(idx.raise(q2.saga_id, q2.saga_started_at_millis, RunPhase::Quarantined));
        idx.queue_pending_fence_or_overflow(&q1);
        idx.ledger().track_pending(&c1);
        idx.queue_pending_fence_or_overflow(&q2);
        assert!(
            idx.ledger()
                .is_pending(q2.saga_id, q2.saga_started_at_millis)
        );
        assert!(idx.has_watchdog_work());
        drop(idx);
        actor.retry_pending_fences();
        assert!(gate.quarantine_durable(&q2) || gate.is_fence_pending(&q2));

        // PB-09.3: transactional complete_resident leaves resident id intact when oversized.
        let mut tx_idx = AdmissionIndex::durable(AdmissionLimits::with_capacity(2));
        let tx_journal = InMemoryTerminalResolverJournal::default();
        let base = SagaContext::now_millis();
        let id1 = ctx(410, "a", base);
        let id2 = ctx(410, "a", base + 1);
        let id3 = ctx(410, "a", base + 2);
        tx_journal.append(started(&id1)).unwrap();
        tx_journal.append(started(&id2)).unwrap();
        tx_journal.append(started(&id3)).unwrap();
        assert!(tx_idx.observe(&started(&id1)));
        tx_idx.ids.get_mut(&id1.saga_id).unwrap().incomplete = true;
        let err = ResolverGate::complete_resident(
            &tx_journal,
            W3Chain::saga_type(),
            &mut tx_idx,
            id1.saga_id,
        );
        assert!(err.is_err());
        assert_eq!(tx_idx.runs, 1);
        assert!(tx_idx.phase(&id2).is_none());
        assert!(tx_idx.ids.get(&id1.saga_id).unwrap().incomplete);

        // PB-09.4: poll_pending coalesces watchdog PollTimeouts tells until handled.
        let gate_poll = Arc::clone(&gate);
        assert!(!gate_poll.poll_pending.swap(true, Ordering::AcqRel));
        assert!(gate_poll.poll_pending.swap(true, Ordering::AcqRel));
        use icanact_core::local_sync::SyncActor;
        actor.handle_tell(TerminalResolverTell::PollTimeouts);
        assert!(!gate_poll.poll_pending.load(Ordering::Acquire));

        // PB-09.5: fence_ingress abandons buffered slots when inflight limit triggers.
        let inf = ctx(420, "a", base);
        let dead_ref = gate_ref_helper(&bus, &gate);
        let t1 = gate
            .open_ingress(Arc::downgrade(&bus.inner), &dead_ref, &inf)
            .unwrap();
        let t2 = gate
            .open_ingress(Arc::downgrade(&bus.inner), &dead_ref, &inf)
            .unwrap();
        assert_eq!(
            t2.deliver(ResolverIngress {
                kind: Default::default(),
                event: completed(&inf, "b", 1, false),
                delivered_steps: HashSet::new(),
            }),
            IngressDelivery::Buffered
        );
        gate.fence_ingress(&inf);
        assert_eq!(
            t1.deliver(ResolverIngress {
                kind: Default::default(),
                event: completed(&inf, "a", 1, false),
                delivered_steps: HashSet::new(),
            }),
            IngressDelivery::DroppedAndFenced
        );
    }

    #[test]
    fn pb09_fill_ready_reports_enqueued_when_subsequent_buffered_slot_fails() {
        struct BlockingJournal {
            inner: InMemoryTerminalResolverJournal,
            block_first: AtomicBool,
            entered: std::sync::mpsc::Sender<()>,
            release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
        }
        impl BlockingJournal {
            fn block_if_armed(&self) {
                if self.block_first.swap(false, Ordering::SeqCst) {
                    let _ = self.entered.send(());
                    if let Some(rx) = self.release.lock().unwrap().take() {
                        let _ = rx.recv_timeout(Duration::from_secs(5));
                    }
                }
            }
        }
        impl TerminalResolverJournal for BlockingJournal {
            fn append(
                &self,
                event: SagaChoreographyEvent,
            ) -> Result<u64, TerminalResolverJournalError> {
                self.block_if_armed();
                self.inner.append(event)
            }
            fn append_batch(
                &self,
                events: &[SagaChoreographyEvent],
            ) -> Result<Vec<u64>, TerminalResolverJournalError> {
                if !events.is_empty() {
                    self.block_if_armed();
                }
                self.inner.append_batch(events)
            }
            delegate_journal!(inner: max_run_start_millis, read_all, read_saga_for_type_bounded, visit_unresolved_runs_for_saga_type, maintenance);
        }

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let journal = Arc::new(BlockingJournal {
            inner: InMemoryTerminalResolverJournal::default(),
            block_first: AtomicBool::new(true),
            entered: entered_tx,
            release: Mutex::new(Some(release_rx)),
        });
        let bus = SagaChoreographyBus::new();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&seen);
        bus.subscribe_checked_fn(W3Chain::saga_type(), move |e| {
            sink.lock().unwrap().push(e.clone());
            true
        })
        .unwrap();
        let adm = AdmissionIndex::durable(AdmissionLimits::with_capacity(8));
        let gate = Arc::new(ResolverGate {
            saga_type: W3Chain::saga_type().into(),
            journal: Some(journal),
            mailbox_capacity: 1,
            limits: adm.limits(),
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger: Arc::clone(&adm.quarantine_ledger),
            admission: Mutex::new(adm),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let (resolver_ref, handle) = local_sync::spawn_with_opts(
            TerminalResolverActor {
                resolver: crate::TerminalResolver::new(W3Chain::effective_terminal_policy()),
                held_events: Vec::new(),
                held_quarantine_replies: Default::default(),
                activated: true,
                gate: Arc::clone(&gate),
                bus: Arc::downgrade(&bus.inner),
                responder: Arc::from("w3"),
                saga_type: W3Chain::saga_type().into(),
                last_fence_error_log: None,
                suppressed_fence_errors: 0,
                _release: bus.inner.release.guard(),
            },
            local_sync::SpawnOpts {
                mailbox_capacity: 1,
                ..Default::default()
            },
        );

        let base = SagaContext::now_millis();
        let blocker = ctx(430, "a", base);
        gate.enqueue_ingest(
            &resolver_ref,
            Box::new(ResolverIngress {
                kind: Default::default(),
                event: started(&blocker),
                delivered_steps: HashSet::new(),
            }),
        )
        .unwrap();
        entered_rx
            .recv_timeout(Duration::from_secs(3))
            .expect("actor should enter blocking journal append");

        let c = ctx(431, "a", base);
        let t1 = gate
            .open_ingress(Arc::downgrade(&bus.inner), &resolver_ref, &c)
            .unwrap();
        let mut buffered = Vec::new();
        for seq in 2..=200u64 {
            let ticket = gate
                .open_ingress(Arc::downgrade(&bus.inner), &resolver_ref, &c)
                .unwrap();
            buffered.push((ticket, seq));
        }
        for (ticket, seq) in buffered {
            assert_eq!(
                ticket.deliver(ResolverIngress {
                    kind: Default::default(),
                    event: completed(&c, "b", seq, true),
                    delivered_steps: HashSet::new(),
                }),
                IngressDelivery::Buffered
            );
        }
        // t1 enqueues into the bounded mailbox while a subsequent buffered slot
        // overflows it and triggers fence_and_broadcast; t1 still reports Enqueued.
        assert_eq!(
            t1.deliver(ResolverIngress {
                kind: Default::default(),
                event: completed(&c, "a", 1, true),
                delivered_steps: HashSet::new(),
            }),
            IngressDelivery::Enqueued
        );
        assert_eq!(gate.phase(&c), Some(RunPhase::Quarantined));
        assert!(seen.lock().unwrap().iter().any(|e| matches!(
            e,
            SagaChoreographyEvent::SagaQuarantined { context, .. }
                if context.saga_id == c.saga_id
        )));
        let _ = release_tx.send(());
        handle.shutdown();

        let cfg = SagaBusConfig::default()
            .with_admission_capacity(32)
            .with_terminal_retention_limit(12)
            .with_watchdog_tick_interval(Duration::from_millis(50))
            .with_terminal_latch_retention(24)
            .with_waiter_ttl(Duration::from_secs(15))
            .with_resolver_mailbox_capacity(2048)
            .with_waiter_capacity(512);
        assert_eq!(cfg.admission_capacity(), 32);
        assert_eq!(cfg.terminal_retention_limit(), 12);
        assert_eq!(cfg.watchdog_tick_interval(), Duration::from_millis(50));
        assert_eq!(cfg.terminal_latch_retention(), 24);
        assert_eq!(cfg.waiter_ttl(), Duration::from_secs(15));
        assert_eq!(cfg.resolver_mailbox_capacity(), 2048);
        assert_eq!(cfg.waiter_capacity(), 512);
    }

    fn gate_ref_helper(
        bus: &SagaChoreographyBus,
        gate: &Arc<ResolverGate>,
    ) -> local_sync::SyncActorRef<TerminalResolverActor> {
        let (r, h) = local_sync::spawn(TerminalResolverActor {
            resolver: crate::TerminalResolver::new(W3Chain::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("w3"),
            saga_type: W3Chain::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        });
        h.shutdown();
        r
    }

    #[test]
    fn perf02b_append_batch_commits_event_and_derived_terminal_together() {
        #[derive(Default)]
        struct BatchCountingJournal {
            inner: InMemoryTerminalResolverJournal,
            batch_calls: AtomicUsize,
            max_batch_len: AtomicUsize,
        }
        impl TerminalResolverJournal for BatchCountingJournal {
            fn append(
                &self,
                event: SagaChoreographyEvent,
            ) -> Result<u64, TerminalResolverJournalError> {
                self.inner.append(event)
            }
            fn append_batch(
                &self,
                events: &[SagaChoreographyEvent],
            ) -> Result<Vec<u64>, TerminalResolverJournalError> {
                self.batch_calls.fetch_add(1, Ordering::SeqCst);
                self.max_batch_len.fetch_max(events.len(), Ordering::SeqCst);
                self.inner.append_batch(events)
            }
            delegate_journal!(inner: max_run_start_millis, read_all, read_saga_for_type_bounded, visit_unresolved_runs_for_saga_type, maintenance);
        }

        let journal = Arc::new(BatchCountingJournal::default());
        let (bus, seen) = setup_bus(Some(Arc::clone(&journal)));
        let c = ctx(501, "a", SagaContext::now_millis());
        bus.publish_strict(started(&c)).unwrap();
        bus.publish_strict(completed(&c, "a", 1, false)).unwrap();
        bus.publish_strict(completed(&c, "b", 2, false)).unwrap();
        assert!(wait_until(Duration::from_secs(3), || {
            seen.lock()
                .unwrap()
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaCompleted { .. }))
        }));
        assert!(
            journal.batch_calls.load(Ordering::SeqCst) >= 1,
            "completing a saga must persist input + derived terminal in one append_batch call"
        );
        assert!(journal.max_batch_len.load(Ordering::SeqCst) >= 2);
    }

    #[test]
    fn perf04_quarantine_ledger_never_blocks_on_admission_lock() {
        let (bus, _seen) = setup_bus::<InMemoryTerminalResolverJournal>(None);
        let c = ctx(601, "a", SagaContext::now_millis());
        let gate = bus.read_state().runtimes[W3Chain::saga_type()].gate.clone();
        let _ = gate.raise(&c, RunPhase::Quarantined);
        let held = gate.admission.lock().unwrap();
        let successor = ctx(601, "a", c.saga_started_at_millis + 1);
        assert!(gate.is_quarantined(&c));
        assert!(gate.is_quarantined(&successor));
        drop(held);
    }

    #[test]
    fn pb01_external_quarantine_unknown_detached_lookup_failed_and_context_invariants() {
        #[derive(Default)]
        struct FailLookupJournal {
            inner: InMemoryTerminalResolverJournal,
            fail_lookup: std::sync::atomic::AtomicBool,
        }
        impl TerminalResolverJournal for FailLookupJournal {
            fn append(
                &self,
                event: SagaChoreographyEvent,
            ) -> Result<u64, TerminalResolverJournalError> {
                self.inner.append(event)
            }
            fn read_saga_for_type_bounded(
                &self,
                saga_type: &str,
                saga_id: SagaId,
                max_entries: usize,
            ) -> Result<Vec<crate::TerminalResolverJournalEntry>, TerminalResolverJournalError>
            {
                if self.fail_lookup.load(Ordering::SeqCst) {
                    return Err(TerminalResolverJournalError::Storage(
                        "transient lookup outage".into(),
                    ));
                }
                self.inner
                    .read_saga_for_type_bounded(saga_type, saga_id, max_entries)
            }
            delegate_journal!(inner: append_batch, max_run_start_millis, read_all, visit_unresolved_runs_for_saga_type, maintenance);
        }

        let journal = Arc::new(FailLookupJournal::default());
        let (bus, seen) = setup_bus(Some(Arc::clone(&journal)));
        let base = SagaContext::now_millis();

        // Unknown external quarantine is rejected before fanout, terminals, ingress, and journal.
        let unknown = ctx(701, "a", base);
        let err = bus
            .publish_strict(SagaChoreographyEvent::SagaQuarantined {
                context: unknown.next_step_unchecked("a"),
                reason: "external".into(),
                step: "a".into(),
                participant_id: "pa".into(),
            })
            .expect_err("unknown external quarantine must be rejected");
        assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
        assert!(bus.take_terminal_outcome_for_run(&unknown).is_none());
        assert!(seen.lock().unwrap().is_empty());
        assert!(journal.inner.read_all().unwrap().is_empty());

        // Lookup failure fails closed without storing terminal outcome or fanning out.
        let outage_run = ctx(702, "a", base + 1);
        journal.fail_lookup.store(true, Ordering::SeqCst);
        let res = bus.publish_strict(SagaChoreographyEvent::SagaQuarantined {
            context: outage_run.next_step_unchecked("a"),
            reason: "real outage quarantine".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        });
        assert!(
            matches!(res, Err(SagaBusPublishError::AdmissionRejected { .. })),
            "lookup failure must fail closed: {res:?}"
        );
        assert!(bus.take_terminal_outcome_for_run(&outage_run).is_none());
        journal.fail_lookup.store(false, Ordering::SeqCst);

        // Context invariant rejections at external publish entry.
        let mut zero_start = ctx(703, "a", base + 2);
        zero_start.saga_started_at_millis = 0;
        assert!(matches!(
            bus.publish_strict(started(&zero_start)),
            Err(SagaBusPublishError::AdmissionRejected { .. })
        ));

        let mut too_high = ctx(704, "a", base + 3);
        too_high.saga_started_at_millis = crate::context::MAX_OBSERVABLE_RUN_START_MILLIS + 1;
        assert!(matches!(
            bus.publish_strict(started(&too_high)),
            Err(SagaBusPublishError::AdmissionRejected { .. })
        ));

        let mut empty_step = ctx(705, "a", base + 4);
        empty_step.step_name = "".into();
        assert!(matches!(
            bus.publish_strict(started(&empty_step)),
            Err(SagaBusPublishError::AdmissionRejected { .. })
        ));

        let mut reserved_step = ctx(706, "a", base + 5);
        reserved_step.step_name = TERMINAL_RESOLVER_STEP.into();
        assert!(matches!(
            bus.publish_strict(started(&reserved_step)),
            Err(SagaBusPublishError::AdmissionRejected { .. })
        ));

        // Detached external quarantine is rejected before fanout/terminals.
        assert!(bus.detach_terminal_resolver(W3Chain::saga_type()));
        let detached_q = ctx(707, "a", base + 6);
        let seen_before = seen.lock().unwrap().len();
        let err = bus
            .publish_strict(SagaChoreographyEvent::SagaQuarantined {
                context: detached_q.next_step_unchecked("a"),
                reason: "after detach".into(),
                step: "a".into(),
                participant_id: "pa".into(),
            })
            .expect_err("detached external quarantine must be rejected");
        assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
        assert!(bus.take_terminal_outcome_for_run(&detached_q).is_none());
        assert_eq!(seen.lock().unwrap().len(), seen_before);
    }

    #[test]
    fn pb02_rejected_start_for_missing_step_does_not_affect_retry_with_same_context() {
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<W3Chain>()
            .unwrap();
        let step_a_failed = Arc::new(AtomicUsize::new(0));
        let failed_counter = Arc::clone(&step_a_failed);
        bus.subscribe_workflow_step_fn(W3Chain::saga_type(), "a", move |event| {
            if matches!(event, SagaChoreographyEvent::SagaFailed { .. }) {
                failed_counter.fetch_add(1, Ordering::SeqCst);
            }
            true
        })
        .unwrap();
        bus.attach_terminal_resolver_for_contract::<W3Chain>("qa-pb02")
            .unwrap();

        let c = ctx(710, "a", SagaContext::now_millis());
        let (waiter_rx, _keep_actor) = {
            let (reg_tx, reg_rx) = std::sync::mpsc::channel();
            let (probe, handle) = local_sync::mpsc::spawn(
                4,
                move |(bus, ctx, reply): (
                    SagaChoreographyBus,
                    SagaContext,
                    crate::events::SagaReplyToHandle,
                )| {
                    let _ = reg_tx.send(bus.register_terminal_reply_for_run(&ctx, reply));
                },
            );
            let pending = probe
                .ask_delegated(|reply| (bus.clone(), c.clone(), reply))
                .unwrap();
            let (tx, rx) = std::sync::mpsc::channel();
            thread::spawn(move || {
                let _keep = handle;
                let _ = tx.send(pending.wait());
            });
            reg_rx
                .recv_timeout(Duration::from_secs(2))
                .unwrap()
                .unwrap();
            (rx, probe)
        };

        let err = bus
            .publish_strict(started(&c))
            .expect_err("missing step b must reject start");
        assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
        assert!(bus.take_terminal_outcome_for_run(&c).is_none());
        assert_eq!(step_a_failed.load(Ordering::SeqCst), 0);
        let rejected = waiter_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        assert!(matches!(
            rejected,
            Err(crate::events::SagaReplyError::StartRejected { .. })
        ));

        // Bind missing step b and retry with the EXACT same context.
        bus.subscribe_workflow_step_fn(W3Chain::saga_type(), "b", |_| true)
            .unwrap();
        let (retry_rx, _keep_actor2) = {
            let (reg_tx, reg_rx) = std::sync::mpsc::channel();
            let (probe, handle) = local_sync::mpsc::spawn(
                4,
                move |(bus, ctx, reply): (
                    SagaChoreographyBus,
                    SagaContext,
                    crate::events::SagaReplyToHandle,
                )| {
                    let _ = reg_tx.send(bus.register_terminal_reply_for_run(&ctx, reply));
                },
            );
            let pending = probe
                .ask_delegated(|reply| (bus.clone(), c.clone(), reply))
                .unwrap();
            let (tx, rx) = std::sync::mpsc::channel();
            thread::spawn(move || {
                let _keep = handle;
                let _ = tx.send(pending.wait());
            });
            reg_rx
                .recv_timeout(Duration::from_secs(2))
                .unwrap()
                .unwrap();
            (rx, probe)
        };
        bus.publish_strict(started(&c)).unwrap();
        bus.publish_strict(completed(&c, "a", 1, false)).unwrap();
        bus.publish_strict(completed(&c, "b", 2, false)).unwrap();
        let reply = retry_rx
            .recv_timeout(Duration::from_secs(3))
            .unwrap()
            .unwrap()
            .expect("retried run should complete");
        assert!(matches!(
            reply.outcome,
            SagaTerminalOutcome::Completed { .. }
        ));
    }

    #[test]
    fn pb03_capacity_allows_completing_step_and_blocks_intermediate_before_journal() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let bus = SagaChoreographyBus::with_config(SagaBusConfig {
            admission_capacity: 1, // max_ids=1, max_fingerprints=4
            ..SagaBusConfig::default()
        });
        bus.register_workflow_contract_provider::<W3Chain>()
            .unwrap();
        for step in W3Chain::steps() {
            bus.subscribe_workflow_step_fn(W3Chain::saga_type(), step.step_name, |_| true)
                .unwrap();
        }
        bus.attach_durable_terminal_resolver_for_contract::<W3Chain, _>(
            "qa-pb03",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery(W3Chain::saga_type())
            .unwrap();
        let gate = bus.read_state().runtimes[W3Chain::saga_type()].gate.clone();
        let base = SagaContext::now_millis();

        // Fill all 4 fingerprint slots on the active run.
        let c = ctx(720, "a", base);
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(W3Chain::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("qa-pb03"),
            saga_type: W3Chain::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };
        let delivered: HashSet<Arc<str>> = ["a", "b"].into_iter().map(Arc::from).collect();
        actor.ingest_event(&started(&c), &delivered);
        for (trace, step_name) in [(1, "a"), (2, "x1"), (3, "x2"), (4, "x3")] {
            actor.ingest_event(&completed(&c, step_name, trace, true), &delivered);
        }
        assert_eq!(gate.index().fingerprint_count(), 4);

        // Final step `b` completes the run and releases its fingerprints -> allowed to commit!
        actor.ingest_event(&completed(&c, "b", 5, true), &delivered);
        assert_eq!(gate.phase(&c), Some(RunPhase::Completed));
        assert_eq!(gate.index().fingerprint_count(), 0);
        assert!(
            journal
                .read_all()
                .unwrap()
                .iter()
                .any(|e| matches!(e.event, SagaChoreographyEvent::SagaCompleted { .. }))
        );

        // Now verify an intermediate step at full fingerprint budget quarantines BEFORE committing ordinary outputs.
        let c2 = ctx(721, "a", base + 10);
        let journal2 = Arc::new(InMemoryTerminalResolverJournal::default());
        let bus2 = SagaChoreographyBus::with_config(SagaBusConfig {
            admission_capacity: 1,
            ..SagaBusConfig::default()
        });
        bus2.register_workflow_contract_provider::<W3Chain>()
            .unwrap();
        for step in W3Chain::steps() {
            bus2.subscribe_workflow_step_fn(W3Chain::saga_type(), step.step_name, |_| true)
                .unwrap();
        }
        bus2.attach_durable_terminal_resolver_for_contract::<W3Chain, _>(
            "qa-pb03-2",
            Arc::clone(&journal2),
        )
        .unwrap();
        bus2.activate_terminal_resolver_recovery(W3Chain::saga_type())
            .unwrap();
        let gate2 = bus2.read_state().runtimes[W3Chain::saga_type()]
            .gate
            .clone();
        let mut actor2 = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(W3Chain::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate2),
            bus: Arc::downgrade(&bus2.inner),
            responder: Arc::from("qa-pb03-2"),
            saga_type: W3Chain::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus2.inner.release.guard(),
        };
        actor2.ingest_event(&started(&c2), &delivered);
        for (trace, step_name) in [(1, "a"), (2, "x1"), (3, "x2"), (4, "x3")] {
            actor2.ingest_event(&completed(&c2, step_name, trace, true), &delivered);
        }
        // 5th compensable effect on `x4` cannot complete the run and must trigger capacity quarantine.
        actor2.ingest_event(&completed(&c2, "x4", 5, true), &delivered);
        assert_eq!(gate2.phase(&c2), Some(RunPhase::Quarantined));
        assert!(
            !journal2
                .read_all()
                .unwrap()
                .iter()
                .any(|e| matches!(e.event, SagaChoreographyEvent::SagaCompleted { .. }))
        );
    }

    #[test]
    fn pb03_append_failure_on_incoming_quarantine_still_fences_successors() {
        #[derive(Default)]
        struct ToggleFailJournal {
            inner: InMemoryTerminalResolverJournal,
            fail_append: std::sync::atomic::AtomicBool,
        }
        impl TerminalResolverJournal for ToggleFailJournal {
            fn append(
                &self,
                event: SagaChoreographyEvent,
            ) -> Result<u64, TerminalResolverJournalError> {
                if self.fail_append.load(Ordering::SeqCst) {
                    return Err(TerminalResolverJournalError::Storage("disk full".into()));
                }
                self.inner.append(event)
            }
            fn append_batch(
                &self,
                events: &[SagaChoreographyEvent],
            ) -> Result<Vec<u64>, TerminalResolverJournalError> {
                if !events.is_empty() && self.fail_append.load(Ordering::SeqCst) {
                    return Err(TerminalResolverJournalError::Storage("disk full".into()));
                }
                self.inner.append_batch(events)
            }
            delegate_journal!(inner: max_run_start_millis, read_all, read_saga_for_type_bounded, visit_unresolved_runs_for_saga_type, maintenance);
        }

        let journal = Arc::new(ToggleFailJournal::default());
        let (bus, _seen) = setup_bus(Some(Arc::clone(&journal)));
        let gate = bus.read_state().runtimes[W3Chain::saga_type()].gate.clone();
        let base = SagaContext::now_millis();
        let old_run = ctx(730, "a", base);
        let succ_run = ctx(730, "a", base + 1);
        let _ = gate.raise(&old_run, RunPhase::Active);
        let _ = gate.raise(&succ_run, RunPhase::Active);

        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(W3Chain::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("qa-pb03-succ"),
            saga_type: W3Chain::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };
        let delivered: HashSet<Arc<str>> = ["a", "b"].into_iter().map(Arc::from).collect();
        journal.fail_append.store(true, Ordering::SeqCst);
        let incoming_q = SagaChoreographyEvent::SagaQuarantined {
            context: old_run.next_step_unchecked("a"),
            reason: "older run failed".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        };
        actor.ingest_event(&incoming_q, &delivered);
        assert_eq!(gate.phase(&old_run), Some(RunPhase::Quarantined));
        assert_eq!(
            gate.phase(&succ_run),
            Some(RunPhase::Quarantined),
            "append failure on incoming quarantine must still fence active successor"
        );
    }

    #[test]
    fn pb09_unsubscribe_resolver_subscription_detaches_with_guard() {
        let (bus, _seen) = setup_bus::<InMemoryTerminalResolverJournal>(None);
        let sub = bus.read_state().runtimes[W3Chain::saga_type()]
            .subscription
            .clone();
        assert!(bus.unsubscribe(sub));
        assert!(!bus.read_state().runtimes.contains_key(W3Chain::saga_type()));
        assert!(bus.read_state().detached.contains(W3Chain::saga_type()));
        let c = ctx(740, "a", SagaContext::now_millis());
        let err = bus
            .publish_strict(started(&c))
            .expect_err("detached resolver must reject new start");
        assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
    }

    #[test]
    fn pb09_mailbox_reservation_counts_run_being_admitted() {
        // W3Chain has 2 steps -> reserve_per_run = 2*3 + 1 = 7.
        // With mailbox_capacity = 10: 1st run fits ((0+1)*7 = 7 <= 10),
        // 2nd run is rejected ((1+1)*7 = 14 > 10).
        let bus = SagaChoreographyBus::with_config(SagaBusConfig {
            resolver_mailbox_capacity: 10,
            ..SagaBusConfig::default()
        });
        bus.register_workflow_contract_provider::<W3Chain>()
            .unwrap();
        for step in W3Chain::steps() {
            bus.subscribe_workflow_step_fn(W3Chain::saga_type(), step.step_name, |_| true)
                .unwrap();
        }
        bus.attach_terminal_resolver_for_contract::<W3Chain>("qa-pb09")
            .unwrap();
        let base = SagaContext::now_millis();
        let r1 = ctx(741, "a", base);
        let r2 = ctx(742, "a", base + 1);
        assert!(bus.publish_strict(started(&r1)).is_ok());
        let err = bus
            .publish_strict(started(&r2))
            .expect_err("second run must be rejected when (active_runs + 1) * reserve > mailbox");
        assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
    }

    #[test]
    fn wave2_pb05_detached_gate_rejects_admit_start_and_read_durable() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let (bus, _) = setup_bus(Some(Arc::clone(&journal)));
        let gate = Arc::clone(&bus.read_state().runtimes[W3Chain::saga_type()].gate);
        assert!(bus.detach_terminal_resolver(W3Chain::saga_type()));
        assert!(gate.is_detached());

        let c = ctx(801, "a", SagaContext::now_millis());
        let err = gate.admit_start(&started(&c), &c, 2).unwrap_err();
        assert!(err.reason.contains("detached"), "{}", err.reason);
        assert!(gate.check_start_admissible(&c, 2).is_err());
        assert!(journal.read_all().unwrap().is_empty());
        assert!(bus.read_durable_run_events(&c).is_err());
    }

    #[test]
    fn wave2_pb06_activate_recovery_fences_quarantine_before_ordinary_and_batches_writes() {
        struct CountingJournal {
            inner: InMemoryTerminalResolverJournal,
            batch_calls: AtomicUsize,
            append_calls: AtomicUsize,
        }
        impl TerminalResolverJournal for CountingJournal {
            fn append(
                &self,
                event: SagaChoreographyEvent,
            ) -> Result<u64, crate::TerminalResolverJournalError> {
                self.append_calls.fetch_add(1, Ordering::AcqRel);
                self.inner.append(event)
            }
            fn append_batch(
                &self,
                events: &[SagaChoreographyEvent],
            ) -> Result<Vec<u64>, crate::TerminalResolverJournalError> {
                self.batch_calls.fetch_add(1, Ordering::AcqRel);
                self.inner.append_batch(events)
            }
            delegate_journal!(inner: max_run_start_millis, read_all, read_saga_for_type_bounded, visit_unresolved_runs_for_saga_type, maintenance);
        }

        let journal = Arc::new(CountingJournal {
            inner: Default::default(),
            batch_calls: AtomicUsize::new(0),
            append_calls: AtomicUsize::new(0),
        });
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<W3Chain>()
            .unwrap();
        let seen: Arc<Mutex<Vec<SagaChoreographyEvent>>> = Arc::default();
        for step in W3Chain::steps() {
            let sink = Arc::clone(&seen);
            bus.subscribe_workflow_step_fn(W3Chain::saga_type(), step.step_name, move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        }
        bus.attach_durable_terminal_resolver_for_contract::<W3Chain, _>(
            "qa-pb06",
            Arc::clone(&journal),
        )
        .unwrap();
        let gate = Arc::clone(&bus.read_state().runtimes[W3Chain::saga_type()].gate);
        let base = SagaContext::now_millis();
        let r1 = ctx(810, "a", base);
        let r2 = ctx(811, "a", base + 1);
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(W3Chain::effective_terminal_policy()),
            held_events: vec![
                SagaChoreographyEvent::SagaCompleted {
                    context: r1.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                },
                SagaChoreographyEvent::SagaQuarantined {
                    context: r1.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                    reason: "late uncertainty".into(),
                    step: "a".into(),
                    participant_id: "pa".into(),
                },
                SagaChoreographyEvent::SagaCompleted {
                    context: r2.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                },
            ],
            held_quarantine_replies: Default::default(),
            activated: false,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("qa-pb06"),
            saga_type: W3Chain::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };
        use icanact_core::local_sync::SyncActor;
        let signal = super::super::resolver_actor::ActivationSignal::new();
        let ack = Arc::new(super::super::resolver_actor::ActivationAck(Arc::clone(
            &signal,
        )));
        actor.handle_tell(TerminalResolverTell::ActivateRecovery(ack));
        assert!(signal.wait());
        assert_eq!(journal.append_calls.load(Ordering::Acquire), 0);
        assert_eq!(
            journal.batch_calls.load(Ordering::Acquire),
            1,
            "pending outputs must persist in a single append_batch"
        );
        let persisted = journal.inner.read_all().unwrap();
        assert!(
            !persisted.iter().any(|e| {
                e.event.context().saga_id == r1.saga_id
                    && matches!(e.event, SagaChoreographyEvent::SagaCompleted { .. })
            }),
            "SagaCompleted for r1 must be suppressed by SagaQuarantined later in pending"
        );
        assert!(persisted.iter().any(|e| {
            e.event.context().saga_id == r1.saga_id
                && matches!(e.event, SagaChoreographyEvent::SagaQuarantined { .. })
        }));
        assert!(persisted.iter().any(|e| {
            e.event.context().saga_id == r2.saga_id
                && matches!(e.event, SagaChoreographyEvent::SagaCompleted { .. })
        }));
        assert_eq!(gate.phase(&r1), Some(RunPhase::Quarantined));
        assert_eq!(gate.phase(&r2), Some(RunPhase::Completed));
    }

    #[test]
    fn wave2_pb07_admission_fence_matches_resolver_escalation_for_duplicates_and_completed() {
        let mut index = AdmissionIndex::durable(AdmissionLimits::with_capacity(16));
        let rf = ctx(820, "a", 1_000);
        assert!(index.observe(&started(&rf)));
        assert!(index.observe(&completed(&rf, "a", 10, true)));
        assert!(
            index.observe(&SagaChoreographyEvent::CompensationRequested {
                context: rf.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                failed_step: "b".into(),
                reason: "rollback".into(),
                failure: crate::SagaFailureDetails::new("b", "pb", None, "rollback", 1_001),
                steps_to_compensate: vec!["a".into()],
            })
        );
        assert!(
            index.observe(&SagaChoreographyEvent::CompensationCompleted {
                context: rf.next_step_unchecked("a"),
            })
        );
        assert!(index.raise(rf.saga_id, rf.saga_started_at_millis, RunPhase::Failed));

        // Duplicate StepFailed(requires_compensation=true) for an already-compensated step drops.
        assert_eq!(
            index.fence(&SagaChoreographyEvent::StepFailed {
                context: rf.next_step_unchecked("a"),
                participant_id: "pa".into(),
                error_code: None,
                error: "dup".into(),
                requires_compensation: true,
            }),
            Fence::Drop
        );
        // Duplicate StepCompleted for an already-seen step with a different trace_id drops.
        assert_eq!(index.fence(&completed(&rf, "a", 999, true)), Fence::Drop);
        // Unseen compensable step after Failed escalates.
        assert_eq!(index.fence(&completed(&rf, "b", 11, true)), Fence::Escalate);

        // Completed run still escalates on CompensationFailed and uncompensated StepFailed(req_comp=true).
        let rc = ctx(821, "a", 1_000);
        assert!(index.observe(&started(&rc)));
        assert!(index.raise(rc.saga_id, rc.saga_started_at_millis, RunPhase::Completed));
        assert_eq!(
            index.fence(&SagaChoreographyEvent::CompensationFailed {
                context: rc.next_step_unchecked("a"),
                participant_id: "pa".into(),
                error: "late comp fail".into(),
                is_ambiguous: false,
            }),
            Fence::Escalate
        );
        assert_eq!(
            index.fence(&SagaChoreographyEvent::StepFailed {
                context: rc.next_step_unchecked("a"),
                participant_id: "pa".into(),
                error_code: None,
                error: "late uncompensated fail".into(),
                requires_compensation: true,
            }),
            Fence::Escalate
        );
    }

    #[test]
    fn wave2_pb04_panicking_subscriber_does_not_kill_resolver_actor_or_fanout() {
        let (bus, _) = setup_bus::<InMemoryTerminalResolverJournal>(None);
        let delivered_after_panic = Arc::new(AtomicUsize::new(0));
        let flag = Arc::clone(&delivered_after_panic);
        bus.subscribe_checked_fn(W3Chain::saga_type(), |e| {
            if matches!(e, SagaChoreographyEvent::SagaCompleted { .. }) {
                panic!("test subscriber panic on SagaCompleted");
            }
            true
        })
        .unwrap();
        bus.subscribe_checked_fn(W3Chain::saga_type(), move |e| {
            if matches!(e, SagaChoreographyEvent::SagaCompleted { .. }) {
                flag.fetch_add(1, Ordering::AcqRel);
            }
            true
        })
        .unwrap();
        let c1 = ctx(830, "a", SagaContext::now_millis());
        bus.publish_strict(started(&c1)).unwrap();
        bus.publish_strict(completed(&c1, "a", 1, false)).unwrap();
        bus.publish_strict(completed(&c1, "b", 2, false)).unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if bus.take_terminal_outcome_for_run(&c1).is_some() {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        // Actor must still be alive and accept a second saga run!
        let gate = Arc::clone(&bus.read_state().runtimes[W3Chain::saga_type()].gate);
        assert!(gate.is_alive());
        let c2 = ctx(831, "a", SagaContext::now_millis());
        bus.publish_strict(started(&c2)).unwrap();
        bus.publish_strict(completed(&c2, "a", 3, false)).unwrap();
        bus.publish_strict(completed(&c2, "b", 4, false)).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut completed_c2 = false;
        while Instant::now() < deadline {
            if matches!(
                bus.take_terminal_outcome_for_run(&c2),
                Some(SagaTerminalOutcome::Completed { .. })
            ) {
                completed_c2 = true;
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        assert!(completed_c2, "resolver actor must survive subscriber panic");
        // Verify unwind-safe fanout did not abort the caller thread either.
        let _ = delivered_after_panic.load(Ordering::Acquire);
    }

    #[test]
    fn wave2_pb04_unactivated_durable_resolver_does_not_tick_watchdog() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let c = ctx(840, "a", SagaContext::now_millis());
        journal.append(started(&c)).unwrap();
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<W3Chain>()
            .unwrap();
        for step in W3Chain::steps() {
            bus.subscribe_workflow_step_fn(W3Chain::saga_type(), step.step_name, |_| true)
                .unwrap();
        }
        bus.attach_durable_terminal_resolver_for_contract::<W3Chain, _>(
            "qa-unact",
            Arc::clone(&journal),
        )
        .unwrap();
        let gate = Arc::clone(&bus.read_state().runtimes[W3Chain::saga_type()].gate);
        assert!(!gate.activated.load(Ordering::Acquire));
        assert!(
            !gate.has_watchdog_work.load(Ordering::Acquire),
            "unactivated durable resolver must not wake watchdog before activation"
        );
        bus.activate_terminal_resolver_recovery(W3Chain::saga_type())
            .unwrap();
        assert!(gate.has_watchdog_work.load(Ordering::Acquire));
    }

    #[test]
    fn wave2_pb04_retry_pending_fences_skips_stale_without_consuming_budget() {
        let journal: Arc<dyn TerminalResolverJournal> =
            Arc::new(InMemoryTerminalResolverJournal::default());
        let bus = SagaChoreographyBus::new();
        let adm = AdmissionIndex::durable(AdmissionLimits::with_capacity(64));
        let gate = Arc::new(ResolverGate {
            saga_type: W3Chain::saga_type().into(),
            journal: Some(Arc::clone(&journal)),
            mailbox_capacity: DEFAULT_RESOLVER_MAILBOX_CAPACITY,
            limits: adm.limits(),
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger: Arc::clone(&adm.quarantine_ledger),
            admission: Mutex::new(adm),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        // Track 16 entries and mark them durable ahead of 1 real pending fence entry.
        for id in 1..=16 {
            let stale = ctx(850 + id, "a", 1_000);
            let mut ledger = gate.ledger();
            ledger.track_pending(&stale);
            ledger.mark_durable(stale.saga_id, stale.saga_started_at_millis);
        }
        let real = ctx(899, "a", 1_000);
        assert!(gate.raise(&real, RunPhase::Quarantined));
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(W3Chain::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("qa-retry"),
            saga_type: W3Chain::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };
        actor.retry_pending_fences();
        assert!(
            gate.quarantine_durable(&real),
            "stale entries must not starve real pending fences past retry budget"
        );
    }

    #[test]
    fn wave2_pb08_external_reserved_step_participant_and_compensation_requested_gated() {
        let (bus, _) = setup_bus::<InMemoryTerminalResolverJournal>(None);
        let c = ctx(860, "a", SagaContext::now_millis());
        bus.publish_strict(started(&c)).unwrap();

        // Any external event with reserved step_name is rejected.
        let err = bus
            .publish_strict(SagaChoreographyEvent::StepFailed {
                context: c.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                participant_id: "pa".into(),
                error_code: None,
                error: "not from resolver".into(),
                requires_compensation: false,
            })
            .unwrap_err();
        assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));

        // Any external event with reserved participant_id is rejected.
        let err = bus
            .publish_strict(SagaChoreographyEvent::StepFailed {
                context: c.next_step_unchecked("a"),
                participant_id: TERMINAL_RESOLVER_STEP.into(),
                error_code: None,
                error: "not from resolver".into(),
                requires_compensation: false,
            })
            .unwrap_err();
        assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));

        // External CompensationRequested is rejected while resolver is activated.
        let err = bus
            .publish_strict(SagaChoreographyEvent::CompensationRequested {
                context: c.next_step_unchecked("a"),
                failed_step: "a".into(),
                reason: "not from resolver".into(),
                failure: crate::SagaFailureDetails {
                    step_name: "a".into(),
                    participant_id: "pa".into(),
                    error_code: None,
                    error_message: "not from resolver".into(),
                    at_millis: 1,
                },
                steps_to_compensate: vec!["a".into()],
            })
            .unwrap_err();
        assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
    }

    #[test]
    fn wave2_pb08_external_quarantine_lookup_failed_fails_closed_and_defers_reply() {
        struct FailLookupJournal(InMemoryTerminalResolverJournal);
        impl TerminalResolverJournal for FailLookupJournal {
            fn read_saga_for_type_bounded(
                &self,
                _saga_type: &str,
                saga_id: SagaId,
                _limit: usize,
            ) -> Result<Vec<crate::TerminalResolverJournalEntry>, crate::TerminalResolverJournalError>
            {
                if saga_id == SagaId::new(870) {
                    return Err(crate::TerminalResolverJournalError::Storage(
                        "simulated lookup failure".into(),
                    ));
                }
                Ok(Vec::new())
            }
            delegate_journal!(0: append_batch, append, max_run_start_millis, read_all, visit_unresolved_runs_for_saga_type, maintenance);
        }
        let journal = Arc::new(FailLookupJournal(Default::default()));
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<W3Chain>()
            .unwrap();
        for step in W3Chain::steps() {
            bus.subscribe_workflow_step_fn(W3Chain::saga_type(), step.step_name, |_| true)
                .unwrap();
        }
        bus.attach_durable_terminal_resolver_for_contract::<W3Chain, _>(
            "qa-lookup",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery(W3Chain::saga_type())
            .unwrap();

        let c = ctx(870, "a", SagaContext::now_millis());
        bus.subscribe_checked_fn(W3Chain::saga_type(), |_| {
            panic!("lookup failure reached fanout")
        })
        .unwrap();
        assert!(matches!(
            bus.publish_strict(completed(&c, "a", 1, false)),
            Err(SagaBusPublishError::AdmissionRejected { .. })
        ));
        let stats = bus.publish_best_effort(completed(&c, "a", 2, false));
        assert_eq!((stats.attempted, stats.delivered), (0, 0));
        assert!(journal.read_all().unwrap().is_empty());
        let err = bus
            .publish_strict(SagaChoreographyEvent::SagaQuarantined {
                context: c.clone(),
                reason: "not from resolver".into(),
                step: "a".into(),
                participant_id: "pa".into(),
            })
            .unwrap_err();
        assert!(matches!(err, SagaBusPublishError::AdmissionRejected { .. }));
        assert!(bus.take_terminal_outcome_for_run(&c).is_none());
    }

    #[test]
    fn wave2_pb12_evict_reconciled_quarantine_clears_bus_gate_and_resolver() {
        let (bus, _) = setup_bus::<InMemoryTerminalResolverJournal>(None);
        let c = ctx(880, "a", SagaContext::now_millis());
        bus.publish_strict(started(&c)).unwrap();
        bus.fence_delivery(&c, "reconcile me".into());
        let gate = Arc::clone(&bus.read_state().runtimes[W3Chain::saga_type()].gate);
        assert!(gate.is_quarantined(&c));

        assert!(bus.evict_reconciled_quarantine(&c).unwrap());
        assert!(!gate.is_quarantined(&c));
        assert!(bus.take_terminal_outcome_for_run(&c).is_none());
        assert!(!bus.evict_reconciled_quarantine(&c).unwrap());
    }

    #[test]
    fn wave2_pb12_duplicate_waiter_sweeps_expired_and_consumed_quarantine_fails_fast() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default().with_waiter_ttl(Duration::from_millis(5)),
        );
        let spawn_waiter = |bus: &SagaChoreographyBus, context: &SagaContext| {
            let (tx, rx) = std::sync::mpsc::channel();
            let (probe, handle) = local_sync::mpsc::spawn(
                8,
                move |(bus, context, reply): (
                    SagaChoreographyBus,
                    SagaContext,
                    crate::events::SagaReplyToHandle,
                )| {
                    let result = bus.register_terminal_reply_for_run(&context, reply);
                    tx.send(result).unwrap();
                },
            );
            let pending = probe
                .ask_delegated(|reply| (bus.clone(), context.clone(), reply))
                .unwrap();
            let reg = rx.recv_timeout(Duration::from_secs(3)).unwrap();
            (pending, reg, handle)
        };
        let c = ctx(890, "a", SagaContext::now_millis());
        let (w1, r1, h1) = spawn_waiter(&bus, &c);
        assert!(r1.is_ok());
        thread::sleep(Duration::from_millis(10));
        // Expired waiter must be swept before duplicate check so re-register succeeds.
        let (_w2, r2, h2) = spawn_waiter(&bus, &c);
        assert!(r2.is_ok(), "expired waiter must not cause DuplicateWaiter");
        assert!(matches!(
            w1.wait().unwrap(),
            Err(crate::SagaReplyError::Expired)
        ));

        // Consumed quarantine tombstone must reject a new waiter immediately instead of hanging.
        let q = ctx(891, "a", SagaContext::now_millis());
        bus.fence_delivery(&q, "quarantined".into());
        assert!(matches!(
            bus.take_terminal_outcome_for_run(&q),
            Some(SagaTerminalOutcome::Quarantined { .. })
        ));
        let (wq, rq, h3) = spawn_waiter(&bus, &q);
        assert!(matches!(
            rq,
            Err(SagaBusPublishError::AdmissionRejected { .. })
        ));
        assert!(matches!(
            wq.wait().unwrap(),
            Err(crate::SagaReplyError::Closed(_))
        ));
        for h in [h1, h2, h3] {
            h.shutdown();
        }
    }

    #[test]
    fn wave2_pb12_invalid_contract_rejected_on_attach_for_contract() {
        struct BadContract;
        impl SagaWorkflowContract for BadContract {
            fn saga_type() -> &'static str {
                "bad_attach_wf"
            }
            fn first_step() -> &'static str {
                "step bad"
            }
            fn steps() -> &'static [SagaWorkflowStepContract] {
                const STEPS: &[SagaWorkflowStepContract] = &[SagaWorkflowStepContract {
                    step_name: "step bad",
                    participant_id: "p",
                    depends_on: DependencySpec::OnSagaStart,
                }];
                STEPS
            }
            fn terminal_policy() -> TerminalPolicy {
                TerminalPolicy::new_unchecked(
                    "bad_attach_wf".into(),
                    "bad_attach_wf/default".into(),
                    FailureAuthority::AnyParticipant,
                    SuccessCriteria::AllOf(HashSet::from(["step bad".into()])),
                    Duration::from_secs(5),
                    Duration::from_secs(5),
                    Self::steps(),
                )
            }
        }
        let bus = SagaChoreographyBus::new();
        assert!(matches!(
            bus.attach_terminal_resolver_for_contract::<BadContract>("qa"),
            Err(SagaBusSetupError::InvalidContract(_))
        ));
    }

    #[test]
    fn wave2_perf03_make_room_for_fps_skips_zero_fingerprint_completed_runs() {
        let mut index = AdmissionIndex::durable(AdmissionLimits {
            max_ids: 4,
            max_fingerprints: 2,
        });
        let c1 = ctx(901, "a", 1_000);
        let c2 = ctx(902, "a", 1_000);
        let c3 = ctx(903, "a", 1_000);
        assert!(index.observe(&started(&c1)));
        assert!(index.raise(c1.saga_id, c1.saga_started_at_millis, RunPhase::Completed));
        assert!(index.observe(&started(&c2)));
        assert!(index.observe(&completed(&c2, "a", 1, true)));
        assert!(index.raise(c2.saga_id, c2.saga_started_at_millis, RunPhase::Failed));
        assert!(index.observe(&started(&c3)));
        assert!(index.observe(&completed(&c3, "a", 2, true)));
        assert_eq!(index.fingerprints, 2);

        // Request only fingerprint room: c1 (0 fps) must be preserved, c2 (1 fp) evicted!
        index.make_room_for_needed_for_test(Some(c3.saga_id), 0, 0, 1);
        assert_eq!(
            index.phase(&c1),
            Some(RunPhase::Completed),
            "zero-fingerprint Completed replay cache must not be evicted when only fingerprints are needed"
        );
        assert_eq!(index.phase(&c2), None);
        assert_eq!(index.fingerprints, 1);
    }

    #[test]
    fn wave4a_read_durable_run_events_returns_typed_query_errors() {
        let bus = SagaChoreographyBus::new();

        let empty_type = SagaContext::from_parts_unchecked(
            SagaId::new(1),
            "",
            "a",
            1,
            1,
            1,
            0,
            0,
            [0; 32],
            100,
            100,
        );
        assert!(matches!(
            bus.read_durable_run_events(&empty_type),
            Err(super::super::SagaBusQueryError::InvalidContext { .. })
        ));

        let zero_start = SagaContext::from_parts_unchecked(
            SagaId::new(1),
            W3Chain::saga_type(),
            "a",
            1,
            1,
            1,
            0,
            0,
            [0; 32],
            0,
            100,
        );
        assert!(matches!(
            bus.read_durable_run_events(&zero_start),
            Err(super::super::SagaBusQueryError::InvalidContext { .. })
        ));

        let valid = ctx(42, "a", 1_000);
        assert!(matches!(
            bus.read_durable_run_events(&valid),
            Err(super::super::SagaBusQueryError::ResolverNotAttached { .. })
        ));

        let setup = bus
            .workflow::<W3Chain>()
            .unwrap()
            .attach_in_memory_resolver("w3")
            .unwrap();
        setup.activate().unwrap();
        assert!(matches!(
            bus.read_durable_run_events(&valid),
            Err(super::super::SagaBusQueryError::NotDurable { .. })
        ));

        assert!(bus.detach_terminal_resolver(W3Chain::saga_type()));
        assert!(matches!(
            bus.read_durable_run_events(&valid),
            Err(super::super::SagaBusQueryError::ResolverDetached { .. })
        ));
    }

    #[test]
    fn eviction_signal_unblocks_with_none_when_ack_dropped_before_completion() {
        use super::super::resolver_actor::{EvictionAck, EvictionSignal};

        let signal = EvictionSignal::new();
        let ack = EvictionAck::new(Arc::clone(&signal));
        let waiter = std::thread::spawn(move || signal.wait());
        std::thread::sleep(Duration::from_millis(10));
        drop(ack);

        let result = waiter
            .join()
            .expect("eviction waiter thread should not panic");
        assert_eq!(
            result, None,
            "dropping EvictionAck before finish must unblock wait() with None"
        );
    }

    #[test]
    fn participant_recovery_allows_pre_activation_resolver_authored_compensation_requested_only() {
        let bus = SagaChoreographyBus::new();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let start = ctx(9501, "a", 1_000);
        journal.append(started(&start)).unwrap();
        journal.append(completed(&start, "a", 1, true)).unwrap();

        let setup = bus
            .workflow::<W3Chain>()
            .unwrap()
            .attach_durable_resolver("w3", Arc::clone(&journal))
            .unwrap();
        let _sa = bus
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "a", |_| true)
            .unwrap();
        let _sb = bus
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "b", |_| true)
            .unwrap();

        let resolver_comp_req = SagaChoreographyEvent::CompensationRequested {
            context: start.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            failed_step: "b".into(),
            reason: "rollback".into(),
            failure: crate::SagaFailureDetails::new("b", "b", None, "rollback", 1_001),
            steps_to_compensate: vec!["a".into()],
        };

        // External publish_strict must ALWAYS reject resolver-authored CompensationRequested,
        // even before activation.
        assert!(matches!(
            bus.publish_strict(resolver_comp_req.clone()),
            Err(SagaBusPublishError::AdmissionRejected { .. })
        ));

        // Internal participant recovery path accepts pre-activation resolver-authored
        // CompensationRequested so startup recovery completes cleanly.
        let stats = bus
            .publish_participant_recovery(resolver_comp_req.clone())
            .expect("pre-activation participant recovery must accept resolver-authored CompensationRequested");
        assert_eq!(stats.delivered, 1);

        // Once activated, even the recovery path rejects CompensationRequested.
        setup.activate().unwrap();
        assert!(matches!(
            bus.publish_participant_recovery(resolver_comp_req),
            Err(SagaBusPublishError::AdmissionRejected { .. })
        ));
    }

    #[test]
    fn only_released_rollback_head_can_begin_compensation() {
        let (bus, _) = setup_bus::<InMemoryTerminalResolverJournal>(None);
        let a = ctx(9502, "a", SagaContext::now_millis());
        let b = a.next_step_unchecked("b");
        bus.publish_strict(started(&a)).unwrap();
        let gate = bus.gate(a.saga_type()).unwrap();
        let request = |owner: &str| SagaChoreographyEvent::CompensationRequested {
            context: a.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            failed_step: "b".into(),
            reason: "rollback".into(),
            failure: crate::SagaFailureDetails::new(
                "b",
                "pb",
                None,
                "rollback",
                a.event_timestamp_millis,
            ),
            steps_to_compensate: vec![owner.into()],
        };

        let first = request("a");
        assert!(gate.observe(&first));
        assert!(bus.check_compensation_step(&a).is_err());
        let _ = bus.publish_from_resolver(first.clone());
        bus.check_compensation_step(&a).unwrap();
        assert!(bus.check_compensation_step(&b).is_err());

        assert!(gate.observe(&SagaChoreographyEvent::CompensationCompleted { context: a.clone() }));
        assert!(bus.check_compensation_step(&a).is_err());
        let next = request("b");
        assert!(gate.observe(&next));
        assert!(bus.check_compensation_step(&b).is_err());
        let _ = bus.publish_from_resolver(next);
        let _ = bus.publish_from_resolver(first);
        bus.check_compensation_step(&b).unwrap();
        assert!(bus.check_compensation_step(&a).is_err());
        let other_run = ctx(a.saga_id.get(), "b", a.saga_started_at_millis + 1);
        assert!(bus.check_compensation_step(&other_run).is_err());
    }

    fn register_run_waiter(
        bus: &SagaChoreographyBus,
        context: &SagaContext,
    ) -> std::sync::mpsc::Receiver<Result<crate::SagaReplyToResult, String>> {
        let (registered_tx, registered_rx) = std::sync::mpsc::channel();
        let (probe, handle) = local_sync::mpsc::spawn(
            8,
            move |(bus, context, reply): (
                SagaChoreographyBus,
                SagaContext,
                crate::events::SagaReplyToHandle,
            )| {
                let _ = registered_tx.send(bus.register_terminal_reply_for_run(&context, reply));
            },
        );
        let pending = probe
            .ask_delegated(|reply| (bus.clone(), context.clone(), reply))
            .expect("run waiter enqueued");
        let (tx, rx) = std::sync::mpsc::channel();
        thread::spawn(move || {
            let _keep = handle;
            let _ = tx.send(pending.wait().map_err(|error| format!("{error:?}")));
        });
        registered_rx
            .recv_timeout(Duration::from_secs(3))
            .expect("run waiter registration observed")
            .expect("run waiter registered");
        rx
    }

    #[test]
    fn evict_reconciled_quarantine_after_delivery_shortfall_allows_successor_run() {
        let bus = SagaChoreographyBus::new();
        let _ = bus.workflow::<W3Chain>().unwrap();
        bus.attach_terminal_resolver(W3Chain::effective_terminal_policy(), "w3")
            .unwrap();
        let _sa = bus
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "a", |_| true)
            .unwrap();
        let sub_b = bus
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "b", |_| true)
            .unwrap();

        let r1 = ctx(9601, "a", 1_000);
        let r1_waiter = register_run_waiter(&bus, &r1);
        bus.publish_strict(started(&r1)).unwrap();

        // Drop step `b` subscriber so `StepCompleted(a)` triggers a delivery-side
        // shortfall quarantine without latching TerminalResolver directly.
        assert!(bus.unsubscribe(sub_b));
        let err = bus
            .publish_strict(completed(&r1, "a", 1, true))
            .expect_err("missing step b must trigger delivery shortfall");
        assert!(matches!(
            err,
            SagaBusPublishError::RequiredPathDeliveryShortfall { .. }
        ));
        let r1_outcome = r1_waiter
            .recv_timeout(Duration::from_secs(3))
            .expect("R1 quarantine must be observed before eviction")
            .expect("R1 waiter reply ok");
        assert!(matches!(
            r1_outcome.unwrap().outcome,
            SagaTerminalOutcome::Quarantined { .. }
        ));

        // Reconcile and evict R1.
        assert!(bus.evict_reconciled_quarantine(&r1).unwrap());

        // Re-bind step `b` and run successor R2 for the same saga_id.
        let _sb2 = bus
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "b", |_| true)
            .unwrap();
        let r2 = ctx(9601, "a", 2_000);
        let waiter = register_run_waiter(&bus, &r2);
        bus.publish_strict(started(&r2)).unwrap();
        bus.publish_strict(completed(&r2, "a", 1, true)).unwrap();
        bus.publish_strict(completed(&r2, "b", 2, false)).unwrap();

        let outcome = waiter
            .recv_timeout(Duration::from_secs(3))
            .expect("R2 must complete instead of hanging behind stale R1 in TerminalResolver")
            .expect("R2 waiter reply ok");
        assert!(
            matches!(
                outcome.unwrap().outcome,
                SagaTerminalOutcome::Completed { .. }
            ),
            "expected R2 Completed"
        );
    }

    #[test]
    fn resolver_emitted_step_failed_does_not_trigger_delivery_shortfall() {
        let bus = SagaChoreographyBus::new();
        let _ = bus.workflow::<W3Chain>().unwrap();
        bus.attach_terminal_resolver(W3Chain::effective_terminal_policy(), "w3")
            .unwrap();
        // Neither step `a` nor step `b` is subscribed when resolver emits StepFailed
        // (e.g. AcceptedStepTimeoutOutcome::FailStep); only external publishes enforce
        // workflow_satisfiable_with shortfall.
        let c = ctx(9602, TERMINAL_RESOLVER_STEP, 1_000);
        let resolver_step_failed = SagaChoreographyEvent::StepFailed {
            context: c,
            participant_id: "pa".into(),
            error_code: Some("timeout".into()),
            error: "accepted step timed out".into(),
            requires_compensation: false,
        };
        let (stats, err) = bus.fanout_with_resolver(
            W3Chain::saga_type(),
            resolver_step_failed,
            false,
            super::super::PublishOrigin::Resolver,
        );
        assert!(
            err.is_none(),
            "resolver-emitted StepFailed must not trigger RequiredPathDeliveryShortfall, got {err:?} (stats={stats:?})"
        );
    }

    #[test]
    fn admission_fence_escalates_post_rollback_step_completed_for_accepted_then_compensated_step() {
        let mut index = AdmissionIndex::durable(AdmissionLimits::with_capacity(16));
        let base = ctx(9603, "a", 1_000);
        assert!(index.observe(&started(&base)));
        assert!(index.observe(&SagaChoreographyEvent::StepAccepted {
            context: base.next_step_unchecked("a"),
            participant_id: "pa".into(),
            execution_id: crate::StepExecutionId::new("exec-1"),
            deadline_at_millis: 10_000,
            hard_deadline_at_millis: 20_000,
            timeouts_enabled: true,
            timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
            compensation_available: true,
        }));
        assert!(index.observe(&SagaChoreographyEvent::StepFailed {
            context: base.next_step_unchecked("b"),
            participant_id: "pb".into(),
            error_code: None,
            error: "sibling failed".into(),
            requires_compensation: false,
        }));
        assert!(
            index.observe(&SagaChoreographyEvent::CompensationRequested {
                context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                failed_step: "b".into(),
                reason: "rollback".into(),
                failure: crate::SagaFailureDetails::new("b", "pb", None, "sibling failed", 1_001),
                steps_to_compensate: vec!["a".into()],
            })
        );
        assert!(
            index.observe(&SagaChoreographyEvent::CompensationCompleted {
                context: base.next_step_unchecked("a"),
            })
        );
        assert!(index.observe(&SagaChoreographyEvent::SagaFailed {
            context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "rollback finished".into(),
            failure: None,
        }));

        // Step `a` was accepted and compensated, NEVER completed before rollback.
        // A late StepCompleted(a, compensation_available: true) must escalate!
        assert_eq!(
            index.fence(&completed(&base, "a", 1, true)),
            Fence::Escalate,
            "late StepCompleted for accepted-then-compensated step must escalate"
        );
    }

    #[test]
    fn admission_fence_drops_duplicate_primary_step_failed_after_saga_failed_and_escalates_upgrade()
    {
        // Case 1: primary failure had requires_compensation=true before SagaFailed.
        {
            let mut index = AdmissionIndex::durable(AdmissionLimits::with_capacity(16));
            let base = ctx(9604, "a", 1_000);
            let fail = SagaChoreographyEvent::StepFailed {
                context: base.next_step_unchecked("a"),
                participant_id: "pa".into(),
                error_code: None,
                error: "boom".into(),
                requires_compensation: true,
            };
            assert!(index.observe(&started(&base)));
            assert!(index.observe(&fail));
            assert!(index.observe(&SagaChoreographyEvent::SagaFailed {
                context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                reason: "failed".into(),
                failure: Some(crate::SagaFailureDetails::new(
                    "a", "pa", None, "boom", 1_001
                )),
            }));
            assert_eq!(index.fence(&fail), Fence::Drop);
            assert_eq!(
                index.fence(&completed(&base, "a", 1, true)),
                Fence::Escalate,
                "late StepCompleted must still escalate"
            );
        }

        // Case 2: primary failure had requires_compensation=false before SagaFailed;
        // late upgrade to requires_compensation=true must escalate.
        {
            let mut index = AdmissionIndex::durable(AdmissionLimits::with_capacity(16));
            let base = ctx(9605, "a", 1_000);
            assert!(index.observe(&started(&base)));
            assert!(index.observe(&SagaChoreographyEvent::StepFailed {
                context: base.next_step_unchecked("a"),
                participant_id: "pa".into(),
                error_code: None,
                error: "boom".into(),
                requires_compensation: false,
            }));
            assert!(index.observe(&SagaChoreographyEvent::SagaFailed {
                context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                reason: "failed".into(),
                failure: Some(crate::SagaFailureDetails::new(
                    "a", "pa", None, "boom", 1_001
                )),
            }));
            assert_eq!(
                index.fence(&SagaChoreographyEvent::StepFailed {
                    context: base.next_step_unchecked("a"),
                    participant_id: "pa".into(),
                    error_code: None,
                    error: "boom".into(),
                    requires_compensation: true,
                }),
                Fence::Escalate,
                "upgrade from requires_compensation=false to true must escalate"
            );
        }
    }

    #[test]
    fn duplicate_saga_started_during_backlog_overload_does_not_kill_active_waiter() {
        let bus = SagaChoreographyBus::new();
        let _ = bus.workflow::<W3Chain>().unwrap();
        bus.attach_terminal_resolver(W3Chain::effective_terminal_policy(), "w3")
            .unwrap();
        let _sa = bus
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "a", |_| true)
            .unwrap();
        let _sb = bus
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "b", |_| true)
            .unwrap();

        let r1 = ctx(9606, "a", 1_000);
        let waiter = register_run_waiter(&bus, &r1);
        bus.publish_strict(started(&r1)).unwrap();

        // Simulate resolver backlog overload.
        let gate = bus.gate(W3Chain::saga_type()).expect("attached gate");
        let saved = gate
            .backlog
            .swap(gate.start_backlog_limit(), Ordering::AcqRel);
        let dup_err = bus
            .publish_strict(started(&r1))
            .expect_err("duplicate start during overload must be refused");
        assert!(matches!(
            dup_err,
            SagaBusPublishError::AdmissionRejected { .. }
        ));
        gate.backlog.store(saved, Ordering::Release);

        // Waiter must still be alive and receive Completed.
        bus.publish_strict(completed(&r1, "a", 1, true)).unwrap();
        bus.publish_strict(completed(&r1, "b", 2, false)).unwrap();
        let outcome = waiter
            .recv_timeout(Duration::from_secs(3))
            .expect("active waiter must not be killed by duplicate start under overload")
            .expect("waiter reply ok");
        assert!(matches!(
            outcome.unwrap().outcome,
            SagaTerminalOutcome::Completed { .. }
        ));
    }

    #[test]
    fn losing_concurrent_attach_does_not_reject_healthy_pending_waiters() {
        // Test concurrent attach races with a pre-registered healthy waiter on
        // the same saga_type: losing actors must mark their gate detached before
        // shutdown so they never reject healthy waiters belonging to the winner.
        for run_idx in 0..8u64 {
            let bus = SagaChoreographyBus::new();
            let _ = bus.workflow::<W3Chain>().unwrap();
            let _sa = bus
                .subscribe_workflow_step_fn(W3Chain::saga_type(), "a", |_| true)
                .unwrap();
            let _sb = bus
                .subscribe_workflow_step_fn(W3Chain::saga_type(), "b", |_| true)
                .unwrap();

            let r = ctx(9610 + run_idx, "a", 1_000 + run_idx);
            let waiter = register_run_waiter(&bus, &r);

            let barrier = Arc::new(std::sync::Barrier::new(4));
            let mut handles = Vec::new();
            for _ in 0..4 {
                let b = bus.clone();
                let bar = Arc::clone(&barrier);
                handles.push(thread::spawn(move || {
                    bar.wait();
                    b.attach_terminal_resolver(W3Chain::effective_terminal_policy(), "w3")
                }));
            }
            for h in handles {
                h.join().unwrap().unwrap();
            }

            bus.publish_strict(started(&r)).unwrap();
            bus.publish_strict(completed(&r, "a", 1, true)).unwrap();
            bus.publish_strict(completed(&r, "b", 2, false)).unwrap();
            let outcome = waiter
                .recv_timeout(Duration::from_secs(3))
                .expect("healthy waiter must not be rejected by losing concurrent attach")
                .expect("waiter must complete cleanly");
            assert!(matches!(
                outcome.unwrap().outcome,
                SagaTerminalOutcome::Completed { .. }
            ));
        }

        // Also confirm BusInner::drop marks runtime gates detached before actor shutdown.
        let gate = {
            let bus = SagaChoreographyBus::new();
            let _ = bus.workflow::<W3Chain>().unwrap();
            bus.attach_terminal_resolver(W3Chain::effective_terminal_policy(), "w3")
                .unwrap();
            bus.gate(W3Chain::saga_type()).unwrap()
        };
        assert!(
            gate.is_detached(),
            "BusInner::drop must mark runtime gate detached before shutting down actor"
        );
    }

    #[test]
    fn unbounded_bus_config_durations_do_not_panic() {
        let cfg = SagaBusConfig {
            waiter_ttl: Duration::MAX,
            watchdog_tick_interval: Duration::MAX,
            ..SagaBusConfig::default()
        };
        let bus = SagaChoreographyBus::with_config(cfg);
        let _ = bus.workflow::<W3Chain>().unwrap();
        bus.attach_terminal_resolver(W3Chain::effective_terminal_policy(), "w3")
            .unwrap();
        let _sa = bus
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "a", |_| true)
            .unwrap();
        let _sb = bus
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "b", |_| true)
            .unwrap();

        let r1 = ctx(9608, "a", 1_000);
        let waiter = register_run_waiter(&bus, &r1);
        bus.publish_strict(started(&r1)).unwrap();
        bus.publish_strict(completed(&r1, "a", 1, true)).unwrap();
        bus.publish_strict(completed(&r1, "b", 2, false)).unwrap();
        let outcome = waiter
            .recv_timeout(Duration::from_secs(3))
            .expect("waiter must complete without Duration::MAX Instant overflow panic")
            .expect("waiter ok");
        assert!(matches!(
            outcome.unwrap().outcome,
            SagaTerminalOutcome::Completed { .. }
        ));
    }

    #[test]
    fn register_workflow_contract_provider_rejects_mismatched_attached_resolver_steps() {
        let bus = SagaChoreographyBus::new();
        // Attach a resolver with different workflow_steps (empty steps slice) first.
        let policy = TerminalPolicy::try_new(
            W3Chain::saga_type().into(),
            "w3/mismatch".into(),
            FailureAuthority::AnyParticipant,
            SuccessCriteria::AllOf(HashSet::from(["b".into()])),
            Duration::from_secs(10),
            Duration::from_secs(10),
            &[],
        )
        .unwrap();
        bus.attach_terminal_resolver(policy, "w3").unwrap();
        let err = bus
            .register_workflow_contract_provider::<W3Chain>()
            .expect_err(
                "registering contract with different steps than attached resolver must fail",
            );
        assert!(
            matches!(err, SagaBusSetupError::ConflictingPolicy { .. }),
            "expected ConflictingPolicy, got {err:?}"
        );
    }

    #[test]
    fn round2_escalate_late_effect_persists_event_and_quarantine_atomically_pre_and_post_activation()
     {
        #[derive(Default)]
        struct BatchRecordingJournal {
            inner: InMemoryTerminalResolverJournal,
            batches: Mutex<Vec<Vec<SagaChoreographyEvent>>>,
            singles: Mutex<Vec<SagaChoreographyEvent>>,
        }
        impl TerminalResolverJournal for BatchRecordingJournal {
            fn append(
                &self,
                event: SagaChoreographyEvent,
            ) -> Result<u64, TerminalResolverJournalError> {
                self.singles.lock().unwrap().push(event.clone());
                self.inner.append(event)
            }
            fn append_batch(
                &self,
                events: &[SagaChoreographyEvent],
            ) -> Result<Vec<u64>, TerminalResolverJournalError> {
                self.batches.lock().unwrap().push(events.to_vec());
                self.inner.append_batch(events)
            }
            delegate_journal!(inner: max_run_start_millis, read_all, read_saga_for_type_bounded, visit_unresolved_runs_for_saga_type, maintenance);
        }

        // Case A: pre-activation escalation persists [late_event, SagaQuarantined] atomically BEFORE activate().
        {
            let journal = Arc::new(BatchRecordingJournal::default());
            let r = ctx(9701, "a", 1_000);
            journal.inner.append(started(&r)).unwrap();
            journal
                .inner
                .append(SagaChoreographyEvent::StepFailed {
                    context: r.next_step_unchecked("a"),
                    participant_id: "pa".into(),
                    error_code: None,
                    error: "boom".into(),
                    requires_compensation: false,
                })
                .unwrap();
            journal
                .inner
                .append(SagaChoreographyEvent::SagaFailed {
                    context: r.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                    reason: "boom".into(),
                    failure: None,
                })
                .unwrap();

            let bus = SagaChoreographyBus::new();
            let _setup = bus
                .workflow::<W3Chain>()
                .unwrap()
                .attach_durable_resolver("w3", Arc::clone(&journal))
                .unwrap();
            let _sa = bus
                .subscribe_workflow_step_fn(W3Chain::saga_type(), "a", |_| true)
                .unwrap();
            let _sb = bus
                .subscribe_workflow_step_fn(W3Chain::saga_type(), "b", |_| true)
                .unwrap();

            bus.publish_strict(completed(&r, "a", 1, true)).unwrap();

            assert!(
                wait_until(Duration::from_secs(3), || {
                    journal.inner.read_all().unwrap().iter().any(|entry| {
                        entry.event.context().saga_id == r.saga_id
                            && matches!(entry.event, SagaChoreographyEvent::SagaQuarantined { .. })
                    })
                }),
                "pre-activation escalate_late_effect must durably persist SagaQuarantined before activate()"
            );
            let batches = journal.batches.lock().unwrap().clone();
            assert!(
                batches.iter().any(|batch| {
                    batch.len() == 2
                        && matches!(batch[0], SagaChoreographyEvent::StepCompleted { .. })
                        && matches!(batch[1], SagaChoreographyEvent::SagaQuarantined { .. })
                }),
                "expected atomic [StepCompleted, SagaQuarantined] batch pre-activation, got batches={batches:?}, singles={:?}",
                journal.singles.lock().unwrap()
            );
        }

        // Case B: post-activation escalation persists [late_event, SagaQuarantined] in one atomic batch.
        {
            let journal = Arc::new(BatchRecordingJournal::default());
            let (bus, seen) = setup_bus(Some(Arc::clone(&journal)));
            let r = ctx(9702, "a", SagaContext::now_millis());
            bus.publish_strict(started(&r)).unwrap();
            bus.publish_strict(SagaChoreographyEvent::StepFailed {
                context: r.next_step_unchecked("a"),
                participant_id: "pa".into(),
                error_code: None,
                error: "boom".into(),
                requires_compensation: false,
            })
            .unwrap();
            assert!(wait_until(Duration::from_secs(3), || {
                seen.lock().unwrap().iter().any(|e| {
                    e.context().saga_id == r.saga_id
                        && matches!(e, SagaChoreographyEvent::SagaFailed { .. })
                })
            }));

            journal.batches.lock().unwrap().clear();
            journal.singles.lock().unwrap().clear();

            bus.publish_strict(completed(&r, "a", 1, true)).unwrap();
            assert!(wait_until(Duration::from_secs(3), || {
                seen.lock().unwrap().iter().any(|e| {
                    e.context().saga_id == r.saga_id
                        && matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })
                })
            }));
            let batches = journal.batches.lock().unwrap().clone();
            let singles = journal.singles.lock().unwrap().clone();
            assert!(
                singles.is_empty(),
                "post-activation escalate_late_effect must not append event separately, got singles={singles:?}"
            );
            assert!(
                batches.iter().any(|batch| {
                    batch.len() == 2
                        && matches!(batch[0], SagaChoreographyEvent::StepCompleted { .. })
                        && matches!(batch[1], SagaChoreographyEvent::SagaQuarantined { .. })
                }),
                "expected atomic [StepCompleted, SagaQuarantined] batch post-activation, got batches={batches:?}"
            );
        }
    }

    #[test]
    fn round2_ingest_event_does_not_echo_same_run_quarantine() {
        let bus = SagaChoreographyBus::new();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let seen_clone = Arc::clone(&seen);
        let _sub = bus
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "a", move |e| {
                seen_clone.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        let admission = AdmissionIndex::durable(AdmissionLimits::with_capacity(16));
        let quarantine_ledger = Arc::clone(&admission.quarantine_ledger);
        let gate = Arc::new(ResolverGate {
            saga_type: W3Chain::saga_type().into(),
            journal: Some(journal.clone()),
            mailbox_capacity: 64,
            limits: AdmissionLimits::with_capacity(16),
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger,
            admission: Mutex::new(admission),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(W3Chain::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("w3"),
            saga_type: W3Chain::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };

        // Run 1 resolves cleanly in both resolver and admission.
        let r1 = ctx(9703, "a", 1_000);
        let empty = HashSet::new();
        actor.ingest_event(&started(&r1), &empty);
        actor.ingest_event(&completed(&r1, "a", 1, false), &empty);
        actor.ingest_event(&completed(&r1, "b", 2, false), &empty);

        // Run 2's SagaQuarantined arrives directly while resolver.states still holds completed r1.
        // resolver.ingest_delivered echoes a SagaQuarantined for r2; ingest_event must NOT
        // persist or broadcast that duplicate same-run echo.
        let r2 = ctx(9703, "a", 2_000);
        let ext_q = SagaChoreographyEvent::SagaQuarantined {
            context: r2.next_step_unchecked("a"),
            reason: "external quarantine".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        };
        actor.ingest_event(&ext_q, &empty);

        let rows = journal
            .read_saga_for_type_bounded(W3Chain::saga_type(), r2.saga_id, 64)
            .unwrap();
        let q_count = rows
            .iter()
            .filter(|e| {
                e.event.context().saga_started_at_millis == r2.saga_started_at_millis
                    && matches!(e.event, SagaChoreographyEvent::SagaQuarantined { .. })
            })
            .count();
        assert_eq!(
            q_count, 1,
            "resolver must not persist a duplicate same-run SagaQuarantined echo: {rows:?}"
        );
        let seen_q = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|e| {
                e.context().saga_id == r2.saga_id
                    && e.context().saga_started_at_millis == r2.saga_started_at_millis
                    && matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })
            })
            .count();
        assert_eq!(
            seen_q, 0,
            "resolver must not broadcast a duplicate same-run SagaQuarantined echo"
        );
    }

    #[test]
    fn round2_admission_index_rollback_and_stray_compensation_parity() {
        // (a) StepFailed(s2, req=false) during rollback followed by StepFailed(s2, req=true)
        // after SagaFailed must Fence::Escalate both live and after compaction+reload.
        let r = ctx(9704, "a", 1_000);
        let comp_req = SagaChoreographyEvent::CompensationRequested {
            context: r.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            failed_step: "a".into(),
            reason: "rollback".into(),
            failure: crate::SagaFailureDetails::new("a", "pa", None, "rollback", 1_001),
            steps_to_compensate: vec!["a".into()],
        };
        let s2_fail_no_comp = SagaChoreographyEvent::StepFailed {
            context: r.next_step_unchecked("b"),
            participant_id: "pb".into(),
            error_code: None,
            error: "b failed".into(),
            requires_compensation: false,
        };
        let s1_comp_done = SagaChoreographyEvent::CompensationCompleted {
            context: r.next_step_unchecked("a"),
        };
        let failed = SagaChoreographyEvent::SagaFailed {
            context: r.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "rolled back".into(),
            failure: None,
        };
        let s2_fail_comp = SagaChoreographyEvent::StepFailed {
            context: r.next_step_unchecked("b"),
            participant_id: "pb".into(),
            error_code: None,
            error: "late b comp".into(),
            requires_compensation: true,
        };

        let mut live = AdmissionIndex::durable(AdmissionLimits::with_capacity(16));
        assert!(live.observe(&started(&r)));
        assert!(live.observe(&completed(&r, "a", 1, true)));
        assert!(live.observe(&comp_req));
        assert!(live.observe(&s2_fail_no_comp));
        assert!(live.observe(&s1_comp_done));
        assert!(live.observe(&failed));
        assert_eq!(
            live.fence(&s2_fail_comp),
            Fence::Escalate,
            "StepFailed(s2, req=false) during rollback must not settle s2 against later req=true"
        );

        let compacted = [
            comp_req.clone(),
            s2_fail_no_comp.clone(),
            s1_comp_done.clone(),
            failed.clone(),
        ];
        let reloaded =
            AdmissionIndex::from_events(AdmissionLimits::with_capacity(16), compacted.iter());
        assert_eq!(
            reloaded.fence(&s2_fail_comp),
            Fence::Escalate,
            "compacted reload must also escalate StepFailed(s2, req=true)"
        );
        // Meanwhile compacted CompensationCompleted(a) MUST still settle a.
        assert_eq!(
            reloaded.fence(&SagaChoreographyEvent::StepFailed {
                context: r.next_step_unchecked("a"),
                participant_id: "pa".into(),
                error_code: None,
                error: "a retry".into(),
                requires_compensation: true,
            }),
            Fence::Drop
        );

        // (b) Stray forward CompensationStarted/CompensationCompleted must not affect Completed or Failed runs.
        let rc = ctx(9705, "a", 2_000);
        let mut idx_completed = AdmissionIndex::durable(AdmissionLimits::with_capacity(16));
        assert!(idx_completed.observe(&started(&rc)));
        assert!(
            idx_completed.observe(&SagaChoreographyEvent::CompensationStarted {
                context: rc.next_step_unchecked("a"),
            })
        );
        assert!(
            idx_completed.observe(&SagaChoreographyEvent::CompensationCompleted {
                context: rc.next_step_unchecked("b"),
            })
        );
        assert!(
            idx_completed.observe(&SagaChoreographyEvent::SagaCompleted {
                context: rc.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            })
        );
        assert_eq!(
            idx_completed.fence(&completed(&rc, "c", 3, true)),
            Fence::Drop,
            "stray forward Compensation* must not set had_rollback on Completed run"
        );
        assert_eq!(
            idx_completed.fence(&SagaChoreographyEvent::StepFailed {
                context: rc.next_step_unchecked("b"),
                participant_id: "pb".into(),
                error_code: None,
                error: "b comp".into(),
                requires_compensation: true,
            }),
            Fence::Escalate,
            "stray live CompensationCompleted must not settle b on Completed run"
        );

        let rf = ctx(9706, "a", 3_000);
        let mut idx_failed = AdmissionIndex::durable(AdmissionLimits::with_capacity(16));
        assert!(idx_failed.observe(&started(&rf)));
        assert!(
            idx_failed.observe(&SagaChoreographyEvent::CompensationStarted {
                context: rf.next_step_unchecked("a"),
            })
        );
        assert!(
            idx_failed.observe(&SagaChoreographyEvent::CompensationCompleted {
                context: rf.next_step_unchecked("b"),
            })
        );
        assert!(idx_failed.observe(&SagaChoreographyEvent::SagaFailed {
            context: rf.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "failed without rollback".into(),
            failure: None,
        }));
        assert_eq!(
            idx_failed.fence(&SagaChoreographyEvent::StepFailed {
                context: rf.next_step_unchecked("b"),
                participant_id: "pb".into(),
                error_code: None,
                error: "b comp".into(),
                requires_compensation: true,
            }),
            Fence::Escalate,
            "stray live CompensationCompleted without CompensationRequested must not settle b on Failed run"
        );
    }

    #[test]
    fn participant_compensation_request_recovery_delivers_only_on_activation() {
        let bus = SagaChoreographyBus::new();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let start = ctx(9707, "a", SagaContext::now_millis());
        journal.append(started(&start)).unwrap();
        journal.append(completed(&start, "a", 1, true)).unwrap();

        let setup = bus
            .workflow::<W3Chain>()
            .unwrap()
            .attach_durable_resolver("w3", Arc::clone(&journal))
            .unwrap();
        let received_a = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let received_a_clone = Arc::clone(&received_a);
        let _sa = bus
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "a", move |e| {
                received_a_clone.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        let _sb = bus
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "b", |_| true)
            .unwrap();

        let comp_req = SagaChoreographyEvent::CompensationRequested {
            context: start.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            failed_step: "b".into(),
            reason: "rollback".into(),
            failure: crate::SagaFailureDetails::new("b", "b", None, "rollback", 1_001),
            steps_to_compensate: vec!["a".into()],
        };

        let stats = bus.publish_participant_recovery(comp_req.clone()).unwrap();
        assert_eq!(stats.delivered, 1);
        assert!(received_a.lock().unwrap().is_empty());

        setup.activate().unwrap();
        bus.activate_terminal_resolver_recovery(W3Chain::saga_type())
            .unwrap();
        assert_eq!(*received_a.lock().unwrap(), vec![comp_req.clone()]);
        assert_eq!(
            journal
                .read_all()
                .unwrap()
                .iter()
                .filter(|row| row.event == comp_req)
                .count(),
            1
        );
    }

    #[test]
    fn recovery_of_a_completed_undo_keeps_one_proof_while_the_next_owner_is_pending() {
        let bus = SagaChoreographyBus::new();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let now = SagaContext::now_millis();
        let start = ctx(9709, "a", now);
        let proof = SagaChoreographyEvent::CompensationCompleted {
            context: start.next_step_unchecked("a"),
        };
        let request = |steps_to_compensate| SagaChoreographyEvent::CompensationRequested {
            context: start.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            failed_step: "b".into(),
            reason: "rollback".into(),
            failure: crate::SagaFailureDetails::new("b", "b", None, "rollback", now),
            steps_to_compensate,
        };
        let next = request(vec!["b".into()]);
        journal
            .append_batch(&[
                started(&start),
                completed(&start, "a", 1, true),
                request(vec!["a".into(), "b".into()]),
                proof.clone(),
                next.clone(),
            ])
            .unwrap();

        let setup = bus
            .workflow::<W3Chain>()
            .unwrap()
            .attach_durable_resolver("w3", Arc::clone(&journal))
            .unwrap();
        let _sa = bus
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "a", |_| true)
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let inbox = Arc::clone(&seen);
        let _sb = bus
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "b", move |event| {
                if matches!(event, SagaChoreographyEvent::CompensationRequested { .. }) {
                    inbox.lock().unwrap().push(event.clone());
                }
                true
            })
            .unwrap();
        bus.publish_participant_recovery(proof.clone()).unwrap();
        setup.activate().unwrap();

        assert_eq!(*seen.lock().unwrap(), vec![next]);
        let rows = journal.read_all().unwrap();
        assert_eq!(rows.iter().filter(|row| row.event == proof).count(), 1);
        assert_eq!(rows.len(), 5);
    }

    #[test]
    fn round2_evict_reconciled_quarantine_clears_orphan_quarantine_ledger_entry() {
        let mut index = AdmissionIndex::durable(AdmissionLimits::with_capacity(4));
        let id = SagaId::new(9708);
        let started_at = 4_000;
        index.ledger().record(id, started_at);

        let removed = index.evict_reconciled_quarantine(id, started_at);
        assert!(
            removed,
            "evict_reconciled_quarantine must report removal when clearing an orphan ledger entry"
        );
        assert!(
            !index.ledger().contains(id, started_at),
            "quarantine_ledger must not retain evicted non-resident quarantine entry"
        );
    }

    #[test]
    fn round2_attach_resolver_and_register_contract_never_both_succeed_on_mismatch() {
        static MISMATCHED_W3_STEPS: &[crate::SagaWorkflowStepContract] =
            &[crate::SagaWorkflowStepContract {
                step_name: "b",
                participant_id: "pb-other",
                depends_on: DependencySpec::OnSagaStart,
            }];
        for _ in 0..32 {
            let bus = SagaChoreographyBus::new();
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let mismatched_policy = TerminalPolicy::try_new(
                W3Chain::saga_type().into(),
                "w3/race-mismatch".into(),
                FailureAuthority::AnyParticipant,
                SuccessCriteria::AllOf(HashSet::from(["b".into()])),
                Duration::from_secs(10),
                Duration::from_secs(10),
                MISMATCHED_W3_STEPS,
            )
            .unwrap();

            let b1 = bus.clone();
            let bar1 = Arc::clone(&barrier);
            let h1 = thread::spawn(move || {
                bar1.wait();
                b1.register_workflow_contract_provider::<W3Chain>()
            });
            let b2 = bus.clone();
            let bar2 = Arc::clone(&barrier);
            let h2 = thread::spawn(move || {
                bar2.wait();
                b2.attach_terminal_resolver(mismatched_policy, "w3")
            });

            let r1 = h1.join().unwrap();
            let r2 = h2.join().unwrap();
            assert!(
                !(r1.is_ok() && r2.is_ok()),
                "contract registration and mismatched resolver attach must never both succeed: r1={r1:?}, r2={r2:?}"
            );
        }
    }

    #[test]
    fn round3_pre_activation_recovery_defers_timeouts_until_activate() {
        let now = SagaContext::now_millis();
        let past = now.saturating_sub(10_000);
        for comp_avail in [false, true] {
            let journal = Arc::new(InMemoryTerminalResolverJournal::default());
            let start = ctx(9901 + u64::from(comp_avail), "a", past);
            journal.append(started(&start)).unwrap();
            journal
                .append(SagaChoreographyEvent::StepAccepted {
                    context: start.next_step_unchecked("a"),
                    participant_id: "pa".into(),
                    execution_id: crate::StepExecutionId::new("exec-a"),
                    deadline_at_millis: past + 10,
                    hard_deadline_at_millis: past + 20,
                    timeouts_enabled: true,
                    timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                    compensation_available: comp_avail,
                })
                .unwrap();
            journal
                .append(SagaChoreographyEvent::StepAccepted {
                    context: start.next_step_unchecked("b"),
                    participant_id: "pb".into(),
                    execution_id: crate::StepExecutionId::new("exec-b"),
                    deadline_at_millis: past + 10,
                    hard_deadline_at_millis: past + 20,
                    timeouts_enabled: true,
                    timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                    compensation_available: comp_avail,
                })
                .unwrap();

            let bus = SagaChoreographyBus::new();
            let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
            let seen_clone = Arc::clone(&seen);
            let _setup = bus
                .workflow::<W3Chain>()
                .unwrap()
                .attach_durable_resolver("w3", Arc::clone(&journal))
                .unwrap();
            let _sa = bus
                .subscribe_workflow_step_fn(W3Chain::saga_type(), "a", move |e| {
                    seen_clone.lock().unwrap().push(e.clone());
                    true
                })
                .unwrap();
            let _sb = bus
                .subscribe_workflow_step_fn(W3Chain::saga_type(), "b", |_| true)
                .unwrap();

            bus.publish_participant_recovery(completed(&start, "a", 1, comp_avail))
                .unwrap();
            bus.publish_participant_recovery(completed(&start, "b", 2, comp_avail))
                .unwrap();
            bus.activate_terminal_resolver_recovery(W3Chain::saga_type())
                .unwrap();
            assert!(
                wait_until(Duration::from_secs(3), || {
                    seen.lock()
                        .unwrap()
                        .iter()
                        .any(|e| matches!(e, SagaChoreographyEvent::SagaCompleted { .. }))
                }),
                "comp_avail={comp_avail}: both participants recovering pre-activation must emit SagaCompleted, saw {:?}",
                seen.lock().unwrap()
            );
            assert!(
                !seen.lock().unwrap().iter().any(|e| matches!(
                    e,
                    SagaChoreographyEvent::SagaQuarantined { .. }
                        | SagaChoreographyEvent::SagaFailed { .. }
                )),
                "must not emit quarantine or failure when both recovered pre-activation"
            );
        }

        // Only participant A recovers -> ActivateRecovery must time out.
        let journal2 = Arc::new(InMemoryTerminalResolverJournal::default());
        let start2 = ctx(9905, "a", past);
        journal2.append(started(&start2)).unwrap();
        journal2
            .append(SagaChoreographyEvent::StepAccepted {
                context: start2.next_step_unchecked("a"),
                participant_id: "pa".into(),
                execution_id: crate::StepExecutionId::new("exec-a"),
                deadline_at_millis: past + 10,
                hard_deadline_at_millis: past + 20,
                timeouts_enabled: true,
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                compensation_available: false,
            })
            .unwrap();
        journal2
            .append(SagaChoreographyEvent::StepAccepted {
                context: start2.next_step_unchecked("b"),
                participant_id: "pb".into(),
                execution_id: crate::StepExecutionId::new("exec-b"),
                deadline_at_millis: past + 10,
                hard_deadline_at_millis: past + 20,
                timeouts_enabled: true,
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::QuarantineSaga,
                compensation_available: false,
            })
            .unwrap();
        let bus2 = SagaChoreographyBus::new();
        let seen2 = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let seen2_clone = Arc::clone(&seen2);
        let _setup2 = bus2
            .workflow::<W3Chain>()
            .unwrap()
            .attach_durable_resolver("w3", Arc::clone(&journal2))
            .unwrap();
        let _sa2 = bus2
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "a", move |e| {
                seen2_clone.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        let _sb2 = bus2
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "b", |_| true)
            .unwrap();
        bus2.publish_participant_recovery(completed(&start2, "a", 1, false))
            .unwrap();
        bus2.activate_terminal_resolver_recovery(W3Chain::saga_type())
            .unwrap();
        assert!(
            wait_until(Duration::from_secs(3), || {
                seen2
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. }))
            }),
            "when only step a recovers, ActivateRecovery must emit timeout quarantine"
        );
    }

    #[test]
    fn round3_stray_comp_completed_during_rollback_does_not_suppress_escalation() {
        let mut index = AdmissionIndex::durable(AdmissionLimits::with_capacity(8));
        let base = ctx(9920, "a", 1_000);
        assert!(index.observe(&started(&base)));
        assert!(index.observe(&completed(&base, "a", 1, true)));
        assert!(
            index.observe(&SagaChoreographyEvent::CompensationRequested {
                context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                failed_step: "b".into(),
                reason: "rollback".into(),
                failure: crate::SagaFailureDetails::new("b", "pb", None, "boom", 1_001),
                steps_to_compensate: vec!["a".into()],
            })
        );
        // Stray CompensationCompleted for unrequested/unowned step "b" during rollback of "a".
        assert!(
            index.observe(&SagaChoreographyEvent::CompensationCompleted {
                context: base.next_step_unchecked("b"),
            })
        );
        // Valid CompensationCompleted for requested step "a".
        assert!(
            index.observe(&SagaChoreographyEvent::CompensationCompleted {
                context: base.next_step_unchecked("a"),
            })
        );
        assert!(index.observe(&SagaChoreographyEvent::SagaFailed {
            context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "failed".into(),
            failure: None,
        }));

        let late_b = SagaChoreographyEvent::StepFailed {
            context: base.next_step_unchecked("b"),
            participant_id: "pb".into(),
            error_code: None,
            error: "late compensating failure on b".into(),
            requires_compensation: true,
        };
        assert_eq!(
            index.fence(&late_b),
            Fence::Escalate,
            "stray CompensationCompleted(b) must not suppress post-SagaFailed escalation"
        );

        let late_a = SagaChoreographyEvent::StepFailed {
            context: base.next_step_unchecked("a"),
            participant_id: "pa".into(),
            error_code: None,
            error: "already compensated a".into(),
            requires_compensation: true,
        };
        assert_eq!(
            index.fence(&late_a),
            Fence::Drop,
            "valid CompensationCompleted(a) must still drop duplicate StepFailed(a)"
        );
    }

    fn verify_pre_rollback_stray_comp_completed_with_reload(
        journal: &impl TerminalResolverJournal,
        compact: bool,
    ) {
        let base = ctx(9921, "a", 1_000);
        // Pre-rollback stray CompensationCompleted("b") persisted before rollback begins.
        journal
            .append_batch(&[
                started(&base),
                SagaChoreographyEvent::CompensationCompleted {
                    context: base.next_step_unchecked("b"),
                },
                completed(&base, "a", 1, true),
                SagaChoreographyEvent::CompensationRequested {
                    context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                    failed_step: "c".into(),
                    reason: "rollback".into(),
                    failure: crate::SagaFailureDetails::new("c", "pc", None, "boom", 1_001),
                    steps_to_compensate: vec!["a".into()],
                },
                SagaChoreographyEvent::CompensationCompleted {
                    context: base.next_step_unchecked("a"),
                },
                SagaChoreographyEvent::SagaFailed {
                    context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                    reason: "failed".into(),
                    failure: None,
                },
            ])
            .unwrap();
        if compact {
            let _ = journal.compact_terminal_detail(64).unwrap();
        }
        let rows = journal
            .read_saga_for_type_bounded(W3Chain::saga_type(), base.saga_id, 64)
            .unwrap();
        let index = AdmissionIndex::from_events(
            AdmissionLimits::with_capacity(8),
            rows.iter().map(|r| &r.event),
        );
        let late_b = SagaChoreographyEvent::StepFailed {
            context: base.next_step_unchecked("b"),
            participant_id: "pb".into(),
            error_code: None,
            error: "late compensating failure on b".into(),
            requires_compensation: true,
        };
        assert_eq!(
            index.fence(&late_b),
            Fence::Escalate,
            "compact={compact}: pre-rollback stray CompensationCompleted(b) must escalate"
        );
        let late_a = SagaChoreographyEvent::StepFailed {
            context: base.next_step_unchecked("a"),
            participant_id: "pa".into(),
            error_code: None,
            error: "already compensated a".into(),
            requires_compensation: true,
        };
        assert_eq!(
            index.fence(&late_a),
            Fence::Drop,
            "compact={compact}: valid compensated a must still return Fence::Drop"
        );
    }

    #[test]
    fn round3_pre_rollback_stray_comp_completed_memory_with_and_without_compaction() {
        verify_pre_rollback_stray_comp_completed_with_reload(
            &InMemoryTerminalResolverJournal::default(),
            false,
        );
        verify_pre_rollback_stray_comp_completed_with_reload(
            &InMemoryTerminalResolverJournal::default(),
            true,
        );
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn round3_pre_rollback_stray_comp_completed_lmdb_with_and_without_compaction() {
        let d1 = tempfile::tempdir().unwrap();
        verify_pre_rollback_stray_comp_completed_with_reload(
            &crate::LmdbTerminalResolverJournal::open(d1.path(), W3Chain::saga_type()).unwrap(),
            false,
        );
        let d2 = tempfile::tempdir().unwrap();
        verify_pre_rollback_stray_comp_completed_with_reload(
            &crate::LmdbTerminalResolverJournal::open(d2.path(), W3Chain::saga_type()).unwrap(),
            true,
        );
    }

    #[test]
    fn recovery_replaces_the_outstanding_request_when_undo_proof_arrives() {
        let (bus, _) = setup_bus::<InMemoryTerminalResolverJournal>(None);
        let gate = Arc::clone(&bus.read_state().runtimes[W3Chain::saga_type()].gate);
        let delivered: HashSet<Arc<str>> = ["a", "b"].into_iter().map(Arc::from).collect();

        // Completing the only outstanding undo settles the run.
        let base1 = ctx(9930, "a", 1_000);
        let mut actor1 = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(W3Chain::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: false,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("qa-round3"),
            saga_type: W3Chain::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };
        let step_failed_x = SagaChoreographyEvent::StepFailed {
            context: base1.next_step_unchecked("x"),
            participant_id: "px".into(),
            error_code: None,
            error: "keep me".into(),
            requires_compensation: false,
        };
        let _ = actor1.resolver.restore_for_recovery(&[
            started(&base1),
            completed(&base1, "a", 1, true),
            SagaChoreographyEvent::StepFailed {
                context: base1.next_step_unchecked("b"),
                participant_id: "pb".into(),
                error_code: None,
                error: "step b failed".into(),
                requires_compensation: false,
            },
        ]);
        actor1.held_events.push(step_failed_x.clone());
        let (new, durable) = actor1.resolver.recovery_compensation_requests();
        assert!(durable.is_empty());
        assert!(matches!(
            new.as_slice(),
            [SagaChoreographyEvent::CompensationRequested { steps_to_compensate, .. }]
                if steps_to_compensate.as_slice() == [Box::<str>::from("a")]
        ));
        actor1.ingest_event(
            &SagaChoreographyEvent::CompensationCompleted {
                context: base1.next_step_unchecked("a"),
            },
            &delivered,
        );
        assert_eq!(
            actor1.resolver.recovery_compensation_requests(),
            (Vec::new(), Vec::new())
        );
        assert!(
            actor1
                .held_events
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::StepFailed { context, .. } if context.step_name.as_ref() == "x")),
            "StepFailed must NOT be pruned when ordinary terminal resolves run pre-activation"
        );
        assert!(
            actor1
                .held_events
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaFailed { .. })),
            "SagaFailed must be present in held_events"
        );

        // Completing the first undo of two leaves only the second owner.
        let base2 = ctx(9931, "a", 1_000);
        let mut actor2 = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(W3Chain::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: false,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("qa-round3-2"),
            saga_type: W3Chain::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };
        let _ = actor2.resolver.restore_for_recovery(&[
            started(&base2),
            completed(&base2, "a", 1, true),
            completed(&base2, "x1", 2, true),
            SagaChoreographyEvent::StepFailed {
                context: base2.next_step_unchecked("b"),
                participant_id: "pb".into(),
                error_code: None,
                error: "step b failed".into(),
                requires_compensation: false,
            },
        ]);
        actor2.ingest_event(
            &SagaChoreographyEvent::CompensationCompleted {
                context: base2.next_step_unchecked("x1"),
            },
            &delivered,
        );
        let (new, durable) = actor2.resolver.recovery_compensation_requests();
        assert!(durable.is_empty());
        assert!(matches!(
            new.as_slice(),
            [SagaChoreographyEvent::CompensationRequested { steps_to_compensate, .. }]
                if steps_to_compensate.as_slice() == [Box::<str>::from("a")]
        ));
    }

    #[test]
    fn round3_capacity_quarantine_drops_same_run_echo() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let bus = SagaChoreographyBus::with_config(SagaBusConfig {
            admission_capacity: 2,
            ..SagaBusConfig::default()
        });
        bus.register_workflow_contract_provider::<W3Chain>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let seen_clone = Arc::clone(&seen);
        for step in W3Chain::steps() {
            let s = Arc::clone(&seen_clone);
            let record = step.step_name == "a";
            bus.subscribe_workflow_step_fn(W3Chain::saga_type(), step.step_name, move |e| {
                if record {
                    s.lock().unwrap().push(e.clone());
                }
                true
            })
            .unwrap();
        }
        bus.attach_durable_terminal_resolver_for_contract::<W3Chain, _>(
            "qa-round3-cap",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery(W3Chain::saga_type())
            .unwrap();
        let gate = Arc::clone(&bus.read_state().runtimes[W3Chain::saga_type()].gate);
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(W3Chain::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("qa-round3-cap"),
            saga_type: W3Chain::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };
        let delivered: HashSet<Arc<str>> = ["a", "b"].into_iter().map(Arc::from).collect();
        let r1_old = ctx(1, "a", 1_000);
        let r2_active = ctx(2, "a", 1_000);
        let r1_new = ctx(1, "a", 2_000);

        // (1, 1000) Completed in both resolver & gate.
        actor.ingest_event(&started(&r1_old), &delivered);
        actor.ingest_event(&completed(&r1_old, "a", 1, false), &delivered);
        actor.ingest_event(&completed(&r1_old, "b", 2, false), &delivered);
        // (2, 1000) Active in both resolver & gate, filling max_ids = 2.
        // Because (1, 1000) is protected during make_room_for(Some(1)) and (2, 1000)
        // is active, (1, 2000) cannot fit and enters handle_capacity_quarantine.
        actor.ingest_event(&started(&r2_active), &delivered);
        seen.lock().unwrap().clear();
        let journal_before = journal.read_all().unwrap().len();

        // (1, 2000) StepCompleted triggers capacity quarantine; resolver.ingest(&quarantine)
        // echoes (1, 2000) because (1, 1000) was Completed inside resolver.
        actor.ingest_event(&completed(&r1_new, "a", 3, true), &delivered);

        let broadcast_q: Vec<_> = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|e| {
                matches!(e, SagaChoreographyEvent::SagaQuarantined { context, .. }
                    if context.saga_id == r1_new.saga_id && context.saga_started_at_millis == r1_new.saga_started_at_millis)
            })
            .cloned()
            .collect();
        let persisted_q: Vec<_> = journal
            .read_all()
            .unwrap()
            .into_iter()
            .skip(journal_before)
            .filter(|e| {
                matches!(&e.event, SagaChoreographyEvent::SagaQuarantined { context, .. }
                    if context.saga_id == r1_new.saga_id && context.saga_started_at_millis == r1_new.saga_started_at_millis)
            })
            .collect();
        assert_eq!(
            broadcast_q.len(),
            1,
            "capacity quarantine must broadcast exactly 1 SagaQuarantined for (1, 2000), got {broadcast_q:?}"
        );
        assert_eq!(
            persisted_q.len(),
            1,
            "capacity quarantine must persist exactly 1 SagaQuarantined for (1, 2000), got {persisted_q:?}"
        );
    }

    #[test]
    fn round3_escalation_drops_same_run_echo() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let (bus, seen) = setup_bus(Some(Arc::clone(&journal)));
        let gate = Arc::clone(&bus.read_state().runtimes[W3Chain::saga_type()].gate);
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(W3Chain::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("qa-round3-esc"),
            saga_type: W3Chain::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };
        let delivered: HashSet<Arc<str>> = ["a", "b"].into_iter().map(Arc::from).collect();
        let r1_old = ctx(1, "a", 1_000);
        let r1_new = ctx(1, "a", 2_000);

        // (1, 1000) Completed in resolver, then raised Quarantined in gate only.
        actor.ingest_event(&started(&r1_old), &delivered);
        actor.ingest_event(&completed(&r1_old, "a", 1, false), &delivered);
        actor.ingest_event(&completed(&r1_old, "b", 2, false), &delivered);
        let _ = gate.raise(&r1_old, RunPhase::Quarantined);
        seen.lock().unwrap().clear();
        let journal_before = journal.read_all().unwrap().len();

        // (1, 2000) StepCompleted triggers Fence::Escalate -> escalate_late_effect.
        actor.ingest_event(&completed(&r1_new, "a", 3, true), &delivered);

        let broadcast_q: Vec<_> = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|e| {
                matches!(e, SagaChoreographyEvent::SagaQuarantined { context, .. }
                    if context.saga_id == r1_new.saga_id && context.saga_started_at_millis == r1_new.saga_started_at_millis)
            })
            .cloned()
            .collect();
        let persisted_q: Vec<_> = journal
            .read_all()
            .unwrap()
            .into_iter()
            .skip(journal_before)
            .filter(|e| {
                matches!(&e.event, SagaChoreographyEvent::SagaQuarantined { context, .. }
                    if context.saga_id == r1_new.saga_id && context.saga_started_at_millis == r1_new.saga_started_at_millis)
            })
            .collect();
        assert_eq!(
            broadcast_q.len(),
            1,
            "escalation must broadcast exactly 1 SagaQuarantined for (1, 2000), got {broadcast_q:?}"
        );
        assert_eq!(
            persisted_q.len(),
            1,
            "escalation must persist exactly 1 SagaQuarantined for (1, 2000), got {persisted_q:?}"
        );
    }

    #[test]
    fn round4_stale_pruned_older_run_behind_newer_run_does_not_create_zombie() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let bus = SagaChoreographyBus::with_config(SagaBusConfig {
            admission_capacity: 2,
            ..SagaBusConfig::default()
        });
        bus.register_workflow_contract_provider::<W3Chain>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let seen_clone = Arc::clone(&seen);
        for step in W3Chain::steps() {
            let s = Arc::clone(&seen_clone);
            let record = step.step_name == "a";
            bus.subscribe_workflow_step_fn(W3Chain::saga_type(), step.step_name, move |e| {
                if record {
                    s.lock().unwrap().push(e.clone());
                }
                true
            })
            .unwrap();
        }
        bus.attach_durable_terminal_resolver_for_contract::<W3Chain, _>(
            "qa-round4-1a",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery(W3Chain::saga_type())
            .unwrap();

        let t0 = SagaContext::now_millis().saturating_sub(10_000);
        let t1 = t0 + 100;
        let t2 = t1 + 100;
        let r_old = ctx(1, "a", t0);
        let r_new = ctx(1, "a", t1);
        let r_next = ctx(1, "a", t2);
        let other2 = ctx(2, "a", t0);
        let other3 = ctx(3, "a", t0);

        // Complete (1, t0), then evict id 1 by completing ids 2 and 3.
        bus.publish_strict(started(&r_old)).unwrap();
        bus.publish_strict(completed(&r_old, "a", 1, false))
            .unwrap();
        bus.publish_strict(completed(&r_old, "b", 2, false))
            .unwrap();
        assert!(wait_until(Duration::from_secs(3), || {
            seen.lock().unwrap().iter().any(|e| {
                e.context().saga_id == r_old.saga_id
                    && e.context().saga_started_at_millis == t0
                    && matches!(e, SagaChoreographyEvent::SagaCompleted { .. })
            })
        }));

        for other in [&other2, &other3] {
            bus.publish_strict(started(other)).unwrap();
            bus.publish_strict(completed(other, "a", 1, false)).unwrap();
            bus.publish_strict(completed(other, "b", 2, false)).unwrap();
            assert!(wait_until(Duration::from_secs(3), || {
                seen.lock().unwrap().iter().any(|e| {
                    e.context().saga_id == other.saga_id
                        && matches!(e, SagaChoreographyEvent::SagaCompleted { .. })
                })
            }));
        }

        // Prune (1, t0) from the journal so it is completely absent.
        let _ = journal
            .prune_resolved_before(SagaContext::now_millis().saturating_add(1), 64)
            .unwrap();
        assert!(
            journal
                .read_saga_for_type_bounded(W3Chain::saga_type(), r_old.saga_id, 64)
                .unwrap()
                .is_empty(),
            "precondition: (1, t0) must be pruned from journal"
        );

        // Start and complete (1, t1).
        bus.publish_strict(started(&r_new)).unwrap();
        bus.publish_strict(completed(&r_new, "a", 1, false))
            .unwrap();
        bus.publish_strict(completed(&r_new, "b", 2, false))
            .unwrap();
        assert!(wait_until(Duration::from_secs(3), || {
            seen.lock().unwrap().iter().any(|e| {
                e.context().saga_id == r_new.saga_id
                    && e.context().saga_started_at_millis == t1
                    && matches!(e, SagaChoreographyEvent::SagaCompleted { .. })
            })
        }));

        let gate = Arc::clone(&bus.read_state().runtimes[W3Chain::saga_type()].gate);
        assert_eq!(gate.fence(&completed(&r_old, "a", 9, false)), Fence::Drop);

        let before_count = journal.read_all().unwrap().len();
        // Delayed non-start, non-quarantine event for pruned (1, t0).
        assert_unknown_run(&bus, completed(&r_old, "a", 9, false));

        assert_eq!(
            journal.read_all().unwrap().len(),
            before_count,
            "stale pruned older-run event must not be appended to journal"
        );
        assert_eq!(
            gate.index().active_runs(),
            0,
            "stale pruned older-run event must not leave a zombie active run"
        );
        assert_eq!(gate.phase(&r_old), None);

        // (1, t2) must start cleanly.
        bus.publish_strict(started(&r_next))
            .expect("(1, t2) must start cleanly after stale (1, t0) event");

        // Fresh resolver attach + activate must not quarantine (1, t1).
        drop(gate);
        assert!(bus.detach_terminal_resolver(W3Chain::saga_type()));
        let bus2 = SagaChoreographyBus::new();
        let seen2 = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let seen2_clone = Arc::clone(&seen2);
        let _setup2 = bus2
            .workflow::<W3Chain>()
            .unwrap()
            .attach_durable_resolver("qa-round4-1a-reload", Arc::clone(&journal))
            .unwrap();
        let _sa2 = bus2
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "a", move |e| {
                seen2_clone.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        let _sb2 = bus2
            .subscribe_workflow_step_fn(W3Chain::saga_type(), "b", |_| true)
            .unwrap();
        bus2.activate_terminal_resolver_recovery(W3Chain::saga_type())
            .unwrap();
        thread::sleep(Duration::from_millis(50));
        assert!(
            !seen2.lock().unwrap().iter().any(|e| {
                e.context().saga_id == r_new.saga_id
                    && e.context().saga_started_at_millis == t1
                    && matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })
            }),
            "fresh resolver attach+activate must not quarantine (1, t1), saw {:?}",
            seen2.lock().unwrap()
        );
    }

    #[test]
    fn round4_unadmitted_newer_run_event_while_active_does_not_create_zombie() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let bus = SagaChoreographyBus::with_config(SagaBusConfig {
            admission_capacity: 4,
            ..SagaBusConfig::default()
        });
        bus.register_workflow_contract_provider::<W3Chain>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let seen_clone = Arc::clone(&seen);
        for step in W3Chain::steps() {
            let s = Arc::clone(&seen_clone);
            let record = step.step_name == "a";
            bus.subscribe_workflow_step_fn(W3Chain::saga_type(), step.step_name, move |e| {
                if record {
                    s.lock().unwrap().push(e.clone());
                }
                true
            })
            .unwrap();
        }
        bus.attach_durable_terminal_resolver_for_contract::<W3Chain, _>(
            "qa-round4-1b",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery(W3Chain::saga_type())
            .unwrap();

        let t0 = SagaContext::now_millis();
        let r_active = ctx(1, "a", t0);
        let r_unadmitted = ctx(1, "a", t0 + 100);
        let r_next = ctx(1, "a", t0 + 200);

        bus.publish_strict(started(&r_active)).unwrap();
        // Unadmitted non-start, non-quarantine event for (1, t0 + 100) while (1, t0) is active.
        assert_unknown_run(&bus, completed(&r_unadmitted, "a", 1, false));
        // The original run can still complete.
        bus.publish_strict(completed(&r_active, "a", 2, false))
            .unwrap();
        bus.publish_strict(completed(&r_active, "b", 3, false))
            .unwrap();
        assert!(wait_until(Duration::from_secs(3), || {
            seen.lock().unwrap().iter().any(|e| {
                e.context().saga_id == r_active.saga_id
                    && e.context().saga_started_at_millis == t0
                    && matches!(e, SagaChoreographyEvent::SagaCompleted { .. })
            })
        }));

        let gate = Arc::clone(&bus.read_state().runtimes[W3Chain::saga_type()].gate);
        assert!(
            !journal.read_all().unwrap().iter().any(|entry| {
                entry.event.context().saga_id == r_unadmitted.saga_id
                    && entry.event.context().saga_started_at_millis == t0 + 100
            }),
            "unadmitted newer-run event must not be appended to journal"
        );
        assert_eq!(
            gate.index().active_runs(),
            0,
            "unadmitted newer-run event must not leave a zombie active run"
        );
        assert_eq!(gate.phase(&r_unadmitted), None);

        bus.publish_strict(started(&r_next))
            .expect("(1, t0 + 200) must start cleanly after (1, t0) completes");
    }

    #[test]
    fn round4_retain_evidence_preserves_confirmed_quarantine_on_incomplete_id_during_outage() {
        struct ToggleOutageJournal {
            inner: InMemoryTerminalResolverJournal,
            offline: AtomicBool,
        }
        impl TerminalResolverJournal for ToggleOutageJournal {
            fn append(
                &self,
                event: SagaChoreographyEvent,
            ) -> Result<u64, TerminalResolverJournalError> {
                if self.offline.load(Ordering::SeqCst) {
                    return Err(TerminalResolverJournalError::Storage(
                        "simulated outage".into(),
                    ));
                }
                self.inner.append(event)
            }
            fn append_batch(
                &self,
                events: &[SagaChoreographyEvent],
            ) -> Result<Vec<u64>, TerminalResolverJournalError> {
                if self.offline.load(Ordering::SeqCst) {
                    return Err(TerminalResolverJournalError::Storage(
                        "simulated outage".into(),
                    ));
                }
                self.inner.append_batch(events)
            }
            fn read_all(
                &self,
            ) -> Result<Vec<crate::TerminalResolverJournalEntry>, TerminalResolverJournalError>
            {
                if self.offline.load(Ordering::SeqCst) {
                    return Err(TerminalResolverJournalError::Storage(
                        "simulated outage".into(),
                    ));
                }
                self.inner.read_all()
            }
            fn read_saga_for_type_bounded(
                &self,
                saga_type: &str,
                saga_id: SagaId,
                max_entries: usize,
            ) -> Result<Vec<crate::TerminalResolverJournalEntry>, TerminalResolverJournalError>
            {
                if self.offline.load(Ordering::SeqCst) {
                    return Err(TerminalResolverJournalError::Storage(
                        "simulated outage".into(),
                    ));
                }
                self.inner
                    .read_saga_for_type_bounded(saga_type, saga_id, max_entries)
            }
            fn visit_unresolved_runs_for_saga_type(
                &self,
                saga_type: &str,
                visitor: &mut dyn FnMut(
                    &crate::TerminalResolverJournalEntry,
                )
                    -> Result<(), TerminalResolverJournalError>,
            ) -> Result<(), TerminalResolverJournalError> {
                if self.offline.load(Ordering::SeqCst) {
                    return Err(TerminalResolverJournalError::Storage(
                        "simulated outage".into(),
                    ));
                }
                self.inner
                    .visit_unresolved_runs_for_saga_type(saga_type, visitor)
            }
            delegate_journal!(inner: max_run_start_millis, maintenance);
        }

        let journal = Arc::new(ToggleOutageJournal {
            inner: InMemoryTerminalResolverJournal::default(),
            offline: AtomicBool::new(false),
        });
        let bus = SagaChoreographyBus::with_config(SagaBusConfig {
            admission_capacity: 2,
            ..SagaBusConfig::default()
        });
        bus.register_workflow_contract_provider::<W3Chain>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let seen_clone = Arc::clone(&seen);
        for step in W3Chain::steps() {
            let s = Arc::clone(&seen_clone);
            let record = step.step_name == "a";
            bus.subscribe_workflow_step_fn(W3Chain::saga_type(), step.step_name, move |e| {
                if record {
                    s.lock().unwrap().push(e.clone());
                }
                true
            })
            .unwrap();
        }
        bus.attach_durable_terminal_resolver_for_contract::<W3Chain, _>(
            "qa-round4-2",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery(W3Chain::saga_type())
            .unwrap();

        let t0 = SagaContext::now_millis();
        let r1_old = ctx(1, "a", t0);
        let r1_overflow = ctx(1, "a", t0 + 100);
        let r1_next = ctx(1, "a", t0 + 200);
        let r2 = ctx(2, "a", t0);

        // Complete (1, t0) and start (2, t0) to fill max_ids = 2.
        bus.publish_strict(started(&r1_old)).unwrap();
        bus.publish_strict(completed(&r1_old, "a", 1, false))
            .unwrap();
        bus.publish_strict(completed(&r1_old, "b", 2, false))
            .unwrap();
        assert!(wait_until(Duration::from_secs(3), || {
            seen.lock().unwrap().iter().any(|e| {
                e.context().saga_id == r1_old.saga_id
                    && e.context().saga_started_at_millis == t0
                    && matches!(e, SagaChoreographyEvent::SagaCompleted { .. })
            })
        }));
        bus.publish_strict(started(&r2)).unwrap();

        // Publish evidence at resolver ingress to make id 1 incomplete at
        // capacity, then evict the reconciled quarantine for (1, t0 + 100).
        let overflow = completed(&r1_overflow, "a", 3, true);
        assert_unknown_run(&bus, overflow.clone());
        enqueue_resolver_event(&bus, overflow);
        assert!(wait_until(Duration::from_secs(3), || {
            seen.lock().unwrap().iter().any(|e| {
                e.context().saga_id == r1_overflow.saga_id
                    && e.context().saga_started_at_millis == t0 + 100
                    && matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })
            })
        }));
        let gate = Arc::clone(&bus.read_state().runtimes[W3Chain::saga_type()].gate);
        let _ = bus.evict_reconciled_quarantine(&r1_overflow);
        assert!(
            gate.index()
                .ids
                .get(&r1_old.saga_id)
                .is_some_and(|entry| entry.incomplete),
            "precondition: id 1 must be resident and incomplete"
        );

        // Consume the cached Completed outcome so the waiter blocks for the
        // resolver-confirmed Quarantine reply during outage.
        let _ = bus.take_terminal_outcome_for_run(&r1_old);
        // Register waiter for (1, t0) and simulate read+write outage.
        let waiter_rx = register_run_waiter(&bus, &r1_old);
        journal.offline.store(true, Ordering::SeqCst);

        bus.publish_strict(SagaChoreographyEvent::SagaQuarantined {
            context: r1_old.next_step_unchecked("a"),
            reason: "external quarantine during outage".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        })
        .unwrap();
        let reply = waiter_rx
            .recv_timeout(Duration::from_secs(3))
            .expect("waiter must receive confirmed quarantine reply")
            .expect("quarantine reply channel should succeed")
            .expect("quarantine reply should be Ok");
        assert!(
            matches!(reply.outcome, SagaTerminalOutcome::Quarantined { .. }),
            "expected Quarantined reply, got {:?}",
            reply.outcome
        );

        // Outage clears; complete (2, t0) and wait for watchdog retry to persist fence.
        journal.offline.store(false, Ordering::SeqCst);
        bus.publish_strict(completed(&r2, "a", 4, false)).unwrap();
        bus.publish_strict(completed(&r2, "b", 5, false)).unwrap();
        assert!(wait_until(Duration::from_secs(5), || {
            gate.phase(&r1_old) == Some(RunPhase::Quarantined)
                && journal
                    .inner
                    .read_saga_for_type_bounded(W3Chain::saga_type(), r1_old.saga_id, 64)
                    .unwrap()
                    .iter()
                    .any(|entry| {
                        entry.event.context().saga_started_at_millis == t0
                            && matches!(entry.event, SagaChoreographyEvent::SagaQuarantined { .. })
                    })
        }));

        assert!(
            bus.publish_strict(started(&r1_next)).is_err(),
            "SagaStarted(1, t0 + 200) must be rejected behind quarantined (1, t0)"
        );
    }

    #[test]
    fn round4_rollback_owned_steps_cleared_when_accepted_step_settles_without_compensation() {
        let now = SagaContext::now_millis();
        for use_step_failed in [false, true] {
            let mut index = AdmissionIndex::durable(AdmissionLimits::with_capacity(8));
            let base = ctx(9940 + u64::from(use_step_failed), "a", now);
            assert!(index.observe(&started(&base)));
            assert!(index.observe(&SagaChoreographyEvent::StepAccepted {
                context: base.next_step_unchecked("a"),
                participant_id: "pa".into(),
                execution_id: crate::StepExecutionId::new("exec-a"),
                deadline_at_millis: now.saturating_add(30_000),
                hard_deadline_at_millis: now.saturating_add(60_000),
                timeouts_enabled: true,
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: true,
                },
                compensation_available: true,
            }));
            if use_step_failed {
                assert!(index.observe(&SagaChoreographyEvent::StepFailed {
                    context: base.next_step_unchecked("a"),
                    participant_id: "pa".into(),
                    error_code: None,
                    error: "no effect failure".into(),
                    requires_compensation: false,
                }));
            } else {
                assert!(index.observe(&completed(&base, "a", 1, false)));
            }
            assert!(index.observe(&completed(&base, "b", 2, true)));
            assert!(
                index.observe(&SagaChoreographyEvent::CompensationRequested {
                    context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                    failed_step: "c".into(),
                    reason: "rollback".into(),
                    failure: crate::SagaFailureDetails::new("c", "pc", None, "boom", now + 1),
                    steps_to_compensate: vec!["b".into()],
                })
            );
            // Spurious CompensationCompleted for "a" (already settled without compensation).
            assert!(
                index.observe(&SagaChoreographyEvent::CompensationCompleted {
                    context: base.next_step_unchecked("a"),
                })
            );
            assert!(
                index.observe(&SagaChoreographyEvent::CompensationCompleted {
                    context: base.next_step_unchecked("b"),
                })
            );
            assert!(index.observe(&SagaChoreographyEvent::SagaFailed {
                context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                reason: "failed".into(),
                failure: None,
            }));
            let late_a = SagaChoreographyEvent::StepFailed {
                context: base.next_step_unchecked("a"),
                participant_id: "pa".into(),
                error_code: None,
                error: "late compensating failure on a".into(),
                requires_compensation: true,
            };
            assert_eq!(
                index.fence(&late_a),
                Fence::Escalate,
                "use_step_failed={use_step_failed}: spurious CompensationCompleted(a) must not suppress escalation"
            );
        }

        // End-to-end bus check for StepCompleted(comp=false) variant using a 3-step workflow.
        struct W4CompChain;
        const W4_STEPS: &[SagaWorkflowStepContract] = &[
            SagaWorkflowStepContract {
                step_name: "a",
                participant_id: "pa",
                depends_on: DependencySpec::OnSagaStart,
            },
            SagaWorkflowStepContract {
                step_name: "b",
                participant_id: "pb",
                depends_on: DependencySpec::After("a"),
            },
            SagaWorkflowStepContract {
                step_name: "c",
                participant_id: "pc",
                depends_on: DependencySpec::After("b"),
            },
        ];
        impl SagaWorkflowContract for W4CompChain {
            fn saga_type() -> &'static str {
                "wave4_comp_chain"
            }
            fn first_step() -> &'static str {
                "a"
            }
            fn steps() -> &'static [SagaWorkflowStepContract] {
                W4_STEPS
            }
            fn terminal_policy() -> TerminalPolicy {
                TerminalPolicy::new_unchecked(
                    Self::saga_type().into(),
                    "w4-comp-policy".into(),
                    FailureAuthority::AnyParticipant,
                    SuccessCriteria::AllOf(HashSet::from(["c".into()])),
                    Duration::from_secs(30),
                    Duration::from_secs(30),
                    &[],
                )
            }
        }
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<W4CompChain>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        let _sink_sub = bus
            .subscribe_checked_fn(W4CompChain::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        let _sa = bus
            .subscribe_workflow_step_fn(W4CompChain::saga_type(), "a", |_| true)
            .unwrap();
        let _sb = bus
            .subscribe_workflow_step_fn(W4CompChain::saga_type(), "b", |_| true)
            .unwrap();
        let _sc = bus
            .subscribe_workflow_step_fn(W4CompChain::saga_type(), "c", |_| true)
            .unwrap();
        bus.attach_durable_terminal_resolver_for_contract::<W4CompChain, _>(
            "w4-comp-res",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery_for_contract::<W4CompChain>()
            .unwrap();
        let base = SagaContext::from_parts_unchecked(
            SagaId::new(9945),
            W4CompChain::saga_type(),
            "a",
            9945,
            9945,
            9945,
            0,
            0,
            [0; 32],
            now,
            now,
        );
        bus.publish_strict(started(&base)).unwrap();
        bus.publish_strict(SagaChoreographyEvent::StepAccepted {
            context: base.next_step_unchecked("a"),
            participant_id: "pa".into(),
            execution_id: crate::StepExecutionId::new("exec-a"),
            deadline_at_millis: now.saturating_add(30_000),
            hard_deadline_at_millis: now.saturating_add(60_000),
            timeouts_enabled: true,
            timeout_outcome: crate::AcceptedStepTimeoutOutcome::FailStep {
                requires_compensation: true,
            },
            compensation_available: true,
        })
        .unwrap();
        bus.publish_strict(completed(&base, "a", 1, false)).unwrap();
        bus.publish_strict(completed(&base, "b", 2, true)).unwrap();
        bus.publish_strict(SagaChoreographyEvent::StepFailed {
            context: base.next_step_unchecked("c"),
            participant_id: "pc".into(),
            error_code: None,
            error: "boom".into(),
            requires_compensation: false,
        })
        .unwrap();
        assert!(wait_until(Duration::from_secs(3), || {
            seen.lock().unwrap().iter().any(|e| {
                e.context().saga_id == base.saga_id
                    && matches!(
                        e,
                        SagaChoreographyEvent::CompensationRequested {
                            steps_to_compensate,
                            ..
                        } if steps_to_compensate.as_slice() == [Box::<str>::from("b")]
                    )
            })
        }));
        bus.publish_strict(SagaChoreographyEvent::CompensationCompleted {
            context: base.next_step_unchecked("a"),
        })
        .unwrap();
        bus.publish_strict(SagaChoreographyEvent::CompensationCompleted {
            context: base.next_step_unchecked("b"),
        })
        .unwrap();
        assert!(
            wait_until(Duration::from_secs(3), || {
                seen.lock().unwrap().iter().any(|e| {
                    e.context().saga_id == base.saga_id
                        && matches!(e, SagaChoreographyEvent::SagaFailed { .. })
                })
            }),
            "expected SagaFailed, saw {:?}",
            seen.lock().unwrap()
        );
        bus.publish_strict(SagaChoreographyEvent::StepFailed {
            context: base.next_step_unchecked("a"),
            participant_id: "pa".into(),
            error_code: None,
            error: "late compensating failure on a".into(),
            requires_compensation: true,
        })
        .unwrap();
        assert!(
            wait_until(Duration::from_secs(3), || {
                seen.lock().unwrap().iter().any(|e| {
                    e.context().saga_id == base.saga_id
                        && matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })
                })
            }),
            "bus must escalate late StepFailed(a, req_comp=true) to SagaQuarantined"
        );
    }

    struct R5SingleStep;
    const R5_SINGLE_STEPS: &[SagaWorkflowStepContract] = &[SagaWorkflowStepContract {
        step_name: "a",
        participant_id: "pa",
        depends_on: DependencySpec::OnSagaStart,
    }];
    impl SagaWorkflowContract for R5SingleStep {
        fn saga_type() -> &'static str {
            "round5_single_step"
        }
        fn first_step() -> &'static str {
            "a"
        }
        fn steps() -> &'static [SagaWorkflowStepContract] {
            R5_SINGLE_STEPS
        }
        fn terminal_policy() -> TerminalPolicy {
            TerminalPolicy::new_unchecked(
                Self::saga_type().into(),
                "r5-single-policy".into(),
                FailureAuthority::AnyParticipant,
                SuccessCriteria::AllOf(HashSet::from(["a".into()])),
                Duration::from_secs(30),
                Duration::from_secs(30),
                &[],
            )
        }
    }

    fn r5_ctx(saga_type: &'static str, saga_id: u64, step: &str, started_at: u64) -> SagaContext {
        SagaContext::from_parts_unchecked(
            SagaId::new(saga_id),
            saga_type,
            step,
            saga_id,
            saga_id,
            saga_id,
            0,
            0,
            [0; 32],
            started_at,
            started_at,
        )
    }

    #[test]
    fn round5_fanout_race_untracked_newer_non_quarantine_cannot_produce_completion() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        let _sink_sub = bus
            .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        let simulated = Arc::new(AtomicBool::new(false));
        let simulated_flag = Arc::clone(&simulated);
        let newer_run_bus = bus.clone();
        let _racer = bus
            .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", move |e| {
                if let SagaChoreographyEvent::SagaStarted { context, .. } = e
                    && !simulated_flag.swap(true, Ordering::SeqCst)
                {
                    let newer = r5_ctx(
                        R5SingleStep::saga_type(),
                        context.saga_id.get(),
                        "a",
                        context.saga_started_at_millis + 100,
                    );
                    if context.saga_id.get() == 1 {
                        assert_unknown_run(&newer_run_bus, completed(&newer, "a", 1, true));
                    } else {
                        assert_unknown_run(
                            &newer_run_bus,
                            SagaChoreographyEvent::StepStarted { context: newer },
                        );
                    }
                }
                true
            })
            .unwrap();
        bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
            "r5-fanout-res",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
            .unwrap();
        let gate = bus
            .read_state()
            .runtimes
            .get(R5SingleStep::saga_type())
            .map(|r| Arc::clone(&r.gate))
            .unwrap();

        let now = SagaContext::now_millis();
        // Variant 1: StepCompleted(1, t0 + 100, "a") during SagaStarted(1, t0) fanout.
        let run1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", now);
        bus.publish_strict(started(&run1)).unwrap();
        assert!(simulated.load(Ordering::SeqCst));
        let newer1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", now + 100);
        assert_eq!(
            gate.index().fence(&completed(&newer1, "a", 1, true)),
            Fence::Drop
        );

        // Variant 2: StepStarted(2, t0 + 100, "a") during SagaStarted(2, t0) fanout.
        simulated.store(false, Ordering::SeqCst);
        let run2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", now);
        bus.publish_strict(started(&run2)).unwrap();
        assert!(simulated.load(Ordering::SeqCst));
        let newer2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", now + 100);
        assert_eq!(
            gate.index()
                .fence(&SagaChoreographyEvent::StepStarted { context: newer2 }),
            Fence::Drop
        );

        // Both legitimate runs complete cleanly with active_runs == 0 and no false completion.
        bus.publish_strict(completed(&run1, "a", 10, true)).unwrap();
        bus.publish_strict(completed(&run2, "a", 20, true)).unwrap();
        assert!(wait_until(Duration::from_secs(3), || {
            let guard = seen.lock().unwrap();
            let c1 = guard.iter().any(|e| {
                matches!(e, SagaChoreographyEvent::SagaCompleted { .. })
                    && e.context().saga_id == SagaId::new(1)
                    && e.context().saga_started_at_millis == now
            });
            let c2 = guard.iter().any(|e| {
                matches!(e, SagaChoreographyEvent::SagaCompleted { .. })
                    && e.context().saga_id == SagaId::new(2)
                    && e.context().saga_started_at_millis == now
            });
            c1 && c2
        }));
        let guard = seen.lock().unwrap();
        assert!(
            !guard.iter().any(|e| {
                matches!(e, SagaChoreographyEvent::SagaCompleted { .. })
                    && e.context().saga_started_at_millis == now + 100
            }),
            "untracked newer non-quarantine event must never produce SagaCompleted: {:?}",
            *guard
        );
        assert_eq!(gate.index().active_runs(), 0);
    }

    #[test]
    fn round5_capacity_one_untracked_newer_non_quarantine_does_not_quarantine_or_overflow() {
        for durable in [false, true] {
            let bus = SagaChoreographyBus::with_config(
                SagaBusConfig::default()
                    .with_watchdog_tick_interval(Duration::from_millis(25))
                    .with_resolver_mailbox_capacity(1024)
                    .with_admission_capacity(1)
                    .with_waiter_capacity(64),
            );
            bus.register_workflow_contract_provider::<R5SingleStep>()
                .unwrap();
            let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
            let sink = Arc::clone(&seen);
            let _sink_sub = bus
                .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                    sink.lock().unwrap().push(e.clone());
                    true
                })
                .unwrap();
            let _sa = bus
                .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
                .unwrap();
            if durable {
                let journal = Arc::new(InMemoryTerminalResolverJournal::default());
                bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
                    "r5-cap1-durable",
                    journal,
                )
                .unwrap();
                bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
                    .unwrap();
            } else {
                bus.attach_terminal_resolver_for_contract::<R5SingleStep>("r5-cap1-ephemeral")
                    .unwrap();
            }
            let gate = bus
                .read_state()
                .runtimes
                .get(R5SingleStep::saga_type())
                .map(|r| Arc::clone(&r.gate))
                .unwrap();

            let now = SagaContext::now_millis();
            let active = r5_ctx(R5SingleStep::saga_type(), 10, "a", now);
            let newer = r5_ctx(R5SingleStep::saga_type(), 10, "a", now + 100);
            bus.publish_strict(started(&active)).unwrap();
            assert_eq!(
                gate.index().fence(&completed(&newer, "a", 1, true)),
                Fence::Drop,
                "durable={durable}: untracked newer non-quarantine behind active must be dropped"
            );
            assert_unknown_run(&bus, completed(&newer, "a", 1, true));
            bus.publish_strict(completed(&active, "a", 2, true))
                .unwrap();

            assert!(
                wait_until(Duration::from_secs(3), || {
                    seen.lock().unwrap().iter().any(|e| {
                        matches!(e, SagaChoreographyEvent::SagaCompleted { .. })
                            && e.context().saga_id == SagaId::new(10)
                            && e.context().saga_started_at_millis == now
                    })
                }),
                "durable={durable}: healthy active run must complete cleanly"
            );
            assert!(
                !seen
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })),
                "durable={durable}: untracked newer StepCompleted must not quarantine healthy active run"
            );
            assert_eq!(gate.index().active_runs(), 0);
            assert!(
                !gate.index().is_overflowed(),
                "durable={durable}: admission index must not latch overflowed"
            );
        }
    }

    fn run_round5_w4_comp_chain_case<J: TerminalResolverJournal>(
        journal: Arc<J>,
        use_step_failed_false: bool,
        saga_id: u64,
        label: &str,
    ) {
        struct W4R5Chain;
        const W4_R5_STEPS: &[SagaWorkflowStepContract] = &[
            SagaWorkflowStepContract {
                step_name: "a",
                participant_id: "pa",
                depends_on: DependencySpec::OnSagaStart,
            },
            SagaWorkflowStepContract {
                step_name: "b",
                participant_id: "pb",
                depends_on: DependencySpec::OnSagaStart,
            },
            SagaWorkflowStepContract {
                step_name: "c",
                participant_id: "pc",
                depends_on: DependencySpec::OnSagaStart,
            },
        ];
        impl SagaWorkflowContract for W4R5Chain {
            fn saga_type() -> &'static str {
                "round5_w4_comp_chain"
            }
            fn first_step() -> &'static str {
                "a"
            }
            fn steps() -> &'static [SagaWorkflowStepContract] {
                W4_R5_STEPS
            }
            fn terminal_policy() -> TerminalPolicy {
                TerminalPolicy::new_unchecked(
                    Self::saga_type().into(),
                    "r5-w4-comp-policy".into(),
                    FailureAuthority::OnlySteps(HashSet::from(["c".into()])),
                    SuccessCriteria::AllOf(HashSet::from(["c".into()])),
                    Duration::from_secs(30),
                    Duration::from_secs(30),
                    &[],
                )
            }
        }
        let now = SagaContext::now_millis();
        let make_bus = || {
            let bus = SagaChoreographyBus::with_config(
                SagaBusConfig::default()
                    .with_watchdog_tick_interval(Duration::from_millis(25))
                    .with_resolver_mailbox_capacity(1024)
                    .with_waiter_capacity(64),
            );
            bus.register_workflow_contract_provider::<W4R5Chain>()
                .unwrap();
            let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
            let sink = Arc::clone(&seen);
            let sink_sub = bus
                .subscribe_checked_fn(W4R5Chain::saga_type(), move |e| {
                    sink.lock().unwrap().push(e.clone());
                    true
                })
                .unwrap();
            let sa = bus
                .subscribe_workflow_step_fn(W4R5Chain::saga_type(), "a", |_| true)
                .unwrap();
            let sb = bus
                .subscribe_workflow_step_fn(W4R5Chain::saga_type(), "b", |_| true)
                .unwrap();
            let sc = bus
                .subscribe_workflow_step_fn(W4R5Chain::saga_type(), "c", |_| true)
                .unwrap();
            bus.attach_durable_terminal_resolver_for_contract::<W4R5Chain, _>(
                "r5-w4-comp-res",
                Arc::clone(&journal),
            )
            .unwrap();
            bus.activate_terminal_resolver_recovery_for_contract::<W4R5Chain>()
                .unwrap();
            (bus, seen, (sink_sub, sa, sb, sc))
        };

        let base = r5_ctx(W4R5Chain::saga_type(), saga_id, "a", now);
        {
            let (bus, seen, _subs) = make_bus();
            bus.publish_strict(started(&base)).unwrap();
            bus.publish_strict(SagaChoreographyEvent::StepAccepted {
                context: base.next_step_unchecked("a"),
                participant_id: "pa".into(),
                execution_id: crate::StepExecutionId::new("exec-a"),
                deadline_at_millis: now.saturating_add(30_000),
                hard_deadline_at_millis: now.saturating_add(60_000),
                timeouts_enabled: true,
                timeout_outcome: crate::AcceptedStepTimeoutOutcome::FailStep {
                    requires_compensation: true,
                },
                compensation_available: true,
            })
            .unwrap();
            if use_step_failed_false {
                bus.publish_strict(SagaChoreographyEvent::StepFailed {
                    context: base.next_step_unchecked("a"),
                    participant_id: "pa".into(),
                    error_code: None,
                    error: "no effect".into(),
                    requires_compensation: false,
                })
                .unwrap();
            } else {
                bus.publish_strict(completed(&base, "a", 1, false)).unwrap();
            }
            bus.publish_strict(completed(&base, "b", 2, true)).unwrap();
            bus.publish_strict(SagaChoreographyEvent::StepFailed {
                context: base.next_step_unchecked("c"),
                participant_id: "pc".into(),
                error_code: None,
                error: "boom".into(),
                requires_compensation: false,
            })
            .unwrap();
            assert!(wait_until(Duration::from_secs(3), || {
                seen.lock().unwrap().iter().any(|e| {
                    e.context().saga_id == base.saga_id
                        && matches!(
                            e,
                            SagaChoreographyEvent::CompensationRequested {
                                steps_to_compensate,
                                ..
                            } if steps_to_compensate.as_slice() == [Box::<str>::from("b")]
                        )
                })
            }));
            // Stray CompensationCompleted(a) while only "b" is rollback-owned.
            bus.publish_strict(SagaChoreographyEvent::CompensationCompleted {
                context: base.next_step_unchecked("a"),
            })
            .unwrap();
            bus.publish_strict(SagaChoreographyEvent::CompensationCompleted {
                context: base.next_step_unchecked("b"),
            })
            .unwrap();
            assert!(wait_until(Duration::from_secs(3), || {
                seen.lock().unwrap().iter().any(|e| {
                    e.context().saga_id == base.saga_id
                        && matches!(e, SagaChoreographyEvent::SagaFailed { .. })
                })
            }));
        }

        let _ = journal.compact_terminal_detail(64).unwrap();

        let (bus, seen, _subs) = make_bus();
        let late_a = SagaChoreographyEvent::StepFailed {
            context: base.next_step_unchecked("a"),
            participant_id: "pa".into(),
            error_code: None,
            error: "late compensating failure on a".into(),
            requires_compensation: true,
        };
        let gate = bus
            .read_state()
            .runtimes
            .get(W4R5Chain::saga_type())
            .map(|r| Arc::clone(&r.gate))
            .unwrap();
        assert_eq!(
            gate.fence(&late_a),
            Fence::Escalate,
            "{label}: compacted reload must escalate late StepFailed(a, req_comp=true)"
        );
        bus.publish_strict(late_a).unwrap();
        assert!(
            wait_until(Duration::from_secs(3), || {
                seen.lock().unwrap().iter().any(|e| {
                    e.context().saga_id == base.saga_id
                        && matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })
                })
            }),
            "{label}: bus must emit SagaQuarantined on late StepFailed(a, req_comp=true) after compaction+reload"
        );
    }

    #[test]
    fn round5_w4_comp_chain_compacted_reload_escalates_memory() {
        for (idx, use_step_failed_false) in [false, true].into_iter().enumerate() {
            let journal = Arc::new(InMemoryTerminalResolverJournal::default());
            run_round5_w4_comp_chain_case(
                journal,
                use_step_failed_false,
                9960 + idx as u64,
                &format!("memory use_step_failed_false={use_step_failed_false}"),
            );
        }
    }

    #[cfg(feature = "lmdb")]
    #[test]
    fn round5_w4_comp_chain_compacted_reload_escalates_lmdb() {
        for (idx, use_step_failed_false) in [false, true].into_iter().enumerate() {
            let dir = tempfile::tempdir().unwrap();
            let journal = Arc::new(
                crate::LmdbTerminalResolverJournal::open(dir.path(), "round5_w4_comp_chain")
                    .unwrap(),
            );
            run_round5_w4_comp_chain_case(
                journal,
                use_step_failed_false,
                9970 + idx as u64,
                &format!("lmdb use_step_failed_false={use_step_failed_false}"),
            );
        }
    }

    #[test]
    fn unrequested_ack_does_not_settle_an_earlier_effect_or_failure() {
        let now = SagaContext::now_millis();
        // Case 1: StepCompleted(a, true) followed by StepCompleted(a, false, false).
        {
            let base = r5_ctx("round5_parity", 101, "a", now);
            let events = [
                started(&base),
                completed(&base, "a", 1, true),
                completed(&base, "a", 2, false),
                completed(&base, "b", 3, true),
                SagaChoreographyEvent::CompensationRequested {
                    context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                    failed_step: "c".into(),
                    reason: "boom".into(),
                    failure: crate::SagaFailureDetails::new("c", "pc", None, "boom", now + 1),
                    steps_to_compensate: vec!["b".into()],
                },
                SagaChoreographyEvent::CompensationCompleted {
                    context: base.next_step_unchecked("a"),
                },
                SagaChoreographyEvent::SagaFailed {
                    context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                    reason: "boom".into(),
                    failure: None,
                },
            ];
            let index =
                AdmissionIndex::from_events(AdmissionLimits::with_capacity(8), events.iter());
            let late_a = SagaChoreographyEvent::StepFailed {
                context: base.next_step_unchecked("a"),
                participant_id: "pa".into(),
                error_code: None,
                error: "late".into(),
                requires_compensation: true,
            };
            assert_eq!(
                index.fence(&late_a),
                Fence::Escalate,
                "only b was requested, so a is still unsettled"
            );
        }

        // Case 2: StepFailed(a, true) without StepAccepted followed by StepFailed(a, false).
        {
            let base = r5_ctx("round5_parity", 102, "a", now);
            let events = [
                started(&base),
                SagaChoreographyEvent::StepFailed {
                    context: base.next_step_unchecked("a"),
                    participant_id: "pa".into(),
                    error_code: None,
                    error: "first".into(),
                    requires_compensation: true,
                },
                SagaChoreographyEvent::StepFailed {
                    context: base.next_step_unchecked("a"),
                    participant_id: "pa".into(),
                    error_code: None,
                    error: "second".into(),
                    requires_compensation: false,
                },
                completed(&base, "b", 3, true),
                SagaChoreographyEvent::CompensationRequested {
                    context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                    failed_step: "c".into(),
                    reason: "boom".into(),
                    failure: crate::SagaFailureDetails::new("c", "pc", None, "boom", now + 1),
                    steps_to_compensate: vec!["b".into()],
                },
                SagaChoreographyEvent::CompensationCompleted {
                    context: base.next_step_unchecked("a"),
                },
                SagaChoreographyEvent::SagaFailed {
                    context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                    reason: "boom".into(),
                    failure: None,
                },
            ];
            let index =
                AdmissionIndex::from_events(AdmissionLimits::with_capacity(8), events.iter());
            let late_a = SagaChoreographyEvent::StepFailed {
                context: base.next_step_unchecked("a"),
                participant_id: "pa".into(),
                error_code: None,
                error: "late".into(),
                requires_compensation: true,
            };
            assert_eq!(
                index.fence(&late_a),
                Fence::Escalate,
                "only b was requested, so a is still unsettled"
            );
        }
    }

    #[test]
    fn round5_escalate_and_append_failure_at_max_ids_do_not_latch_overflow() {
        struct R5FailableJournal {
            inner: InMemoryTerminalResolverJournal,
            fail_append: AtomicBool,
        }
        impl R5FailableJournal {
            fn new() -> Self {
                Self {
                    inner: InMemoryTerminalResolverJournal::default(),
                    fail_append: AtomicBool::new(false),
                }
            }
        }
        impl TerminalResolverJournal for R5FailableJournal {
            fn max_run_start_millis(&self) -> Result<u64, TerminalResolverJournalError> {
                self.inner.max_run_start_millis()
            }
            fn append(
                &self,
                event: SagaChoreographyEvent,
            ) -> Result<u64, TerminalResolverJournalError> {
                if self.fail_append.load(Ordering::SeqCst) {
                    return Err(TerminalResolverJournalError::Storage(
                        "simulated append failure".into(),
                    ));
                }
                self.inner.append(event)
            }
            fn append_batch(
                &self,
                events: &[SagaChoreographyEvent],
            ) -> Result<Vec<u64>, TerminalResolverJournalError> {
                if self.fail_append.load(Ordering::SeqCst) {
                    return Err(TerminalResolverJournalError::Storage(
                        "simulated append_batch failure".into(),
                    ));
                }
                self.inner.append_batch(events)
            }
            fn read_all(
                &self,
            ) -> Result<Vec<crate::TerminalResolverJournalEntry>, TerminalResolverJournalError>
            {
                self.inner.read_all()
            }
            fn read_saga_for_type_bounded(
                &self,
                saga_type: &str,
                saga_id: SagaId,
                max_entries: usize,
            ) -> Result<Vec<crate::TerminalResolverJournalEntry>, TerminalResolverJournalError>
            {
                self.inner
                    .read_saga_for_type_bounded(saga_type, saga_id, max_entries)
            }
            fn visit_unresolved_runs_for_saga_type(
                &self,
                saga_type: &str,
                visitor: &mut dyn FnMut(
                    &crate::TerminalResolverJournalEntry,
                )
                    -> Result<(), TerminalResolverJournalError>,
            ) -> Result<(), TerminalResolverJournalError> {
                self.inner
                    .visit_unresolved_runs_for_saga_type(saga_type, visitor)
            }
            fn compact_terminal_detail(
                &self,
                batch_limit: usize,
            ) -> Result<usize, TerminalResolverJournalError> {
                self.inner.compact_terminal_detail(batch_limit)
            }
            fn prune_resolved_before(
                &self,
                cutoff_millis: u64,
                batch_limit: usize,
            ) -> Result<usize, TerminalResolverJournalError> {
                self.inner.prune_resolved_before(cutoff_millis, batch_limit)
            }
        }

        let now = SagaContext::now_millis();
        // Case A: escalate_late_effect append failure when ids is at max_ids == 1 and pending queue has room.
        {
            let journal = Arc::new(R5FailableJournal::new());
            let bus = SagaChoreographyBus::with_config(
                SagaBusConfig::default()
                    .with_watchdog_tick_interval(Duration::from_secs(60))
                    .with_resolver_mailbox_capacity(1024)
                    .with_admission_capacity(1)
                    .with_waiter_capacity(64),
            );
            bus.register_workflow_contract_provider::<R5SingleStep>()
                .unwrap();
            let _sa = bus
                .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
                .unwrap();
            bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
                "r5-esc-overflow",
                Arc::clone(&journal),
            )
            .unwrap();
            bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
                .unwrap();
            let gate = bus
                .read_state()
                .runtimes
                .get(R5SingleStep::saga_type())
                .map(|r| Arc::clone(&r.gate))
                .unwrap();
            let older = r5_ctx(R5SingleStep::saga_type(), 1, "a", now);
            let newer = r5_ctx(R5SingleStep::saga_type(), 1, "a", now + 10);
            gate.index().raise(
                older.saga_id,
                older.saga_started_at_millis,
                RunPhase::Quarantined,
            );
            gate.mark_quarantine_durable(&older);
            journal.fail_append.store(true, Ordering::SeqCst);
            let evidence = completed(&newer, "a", 1, true);
            assert_eq!(gate.fence(&evidence), Fence::Escalate);
            assert_unknown_run(&bus, evidence.clone());
            // Exercise append failure during internal escalation at capacity.
            enqueue_resolver_event(&bus, evidence);
            assert!(wait_until(Duration::from_secs(3), || {
                gate.is_fence_pending(&newer)
            }));
            assert!(
                !gate.index().is_overflowed(),
                "escalate_late_effect with pending fence queued must not latch overflowed"
            );
        }

        // Case B: quarantine_append_failure when ids is at max_ids == 1 and pending queue has room.
        {
            let journal = Arc::new(R5FailableJournal::new());
            let bus = SagaChoreographyBus::with_config(
                SagaBusConfig::default()
                    .with_watchdog_tick_interval(Duration::from_secs(60))
                    .with_resolver_mailbox_capacity(1024)
                    .with_admission_capacity(1)
                    .with_waiter_capacity(64),
            );
            bus.register_workflow_contract_provider::<R5SingleStep>()
                .unwrap();
            let _sa = bus
                .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
                .unwrap();
            bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
                "r5-qaf-overflow",
                Arc::clone(&journal),
            )
            .unwrap();
            bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
                .unwrap();
            let (resolver_ref, gate) = {
                let state = bus.read_state();
                let runtime = state.runtimes.get(R5SingleStep::saga_type()).unwrap();
                (runtime.resolver_ref.clone(), Arc::clone(&runtime.gate))
            };
            let active = r5_ctx(R5SingleStep::saga_type(), 1, "a", now);
            let other = r5_ctx(R5SingleStep::saga_type(), 2, "a", now + 10);
            bus.publish_strict(started(&active)).unwrap();
            journal.fail_append.store(true, Ordering::SeqCst);
            gate.enqueue_ingest(
                &resolver_ref,
                Box::new(ResolverIngress {
                    kind: Default::default(),
                    event: SagaChoreographyEvent::SagaQuarantined {
                        context: other.clone(),
                        reason: "q".into(),
                        step: "a".into(),
                        participant_id: "pa".into(),
                    },
                    delivered_steps: HashSet::new(),
                }),
            )
            .unwrap();
            assert!(wait_until(Duration::from_secs(3), || {
                gate.is_fence_pending(&other)
            }));
            assert!(
                !gate.index().is_overflowed(),
                "quarantine_append_failure with pending fence queued must not latch overflowed"
            );
        }

        // Case C: retain_evidence with persisted == true while ledger pending set is full.
        {
            let journal = Arc::new(R5FailableJournal::new());
            let bus = SagaChoreographyBus::with_config(
                SagaBusConfig::default()
                    .with_watchdog_tick_interval(Duration::from_secs(60))
                    .with_resolver_mailbox_capacity(1024)
                    .with_admission_capacity(1)
                    .with_waiter_capacity(64),
            );
            bus.register_workflow_contract_provider::<R5SingleStep>()
                .unwrap();
            let _sa = bus
                .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
                .unwrap();
            bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
                "r5-re-overflow",
                Arc::clone(&journal),
            )
            .unwrap();
            bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
                .unwrap();
            let (resolver_ref, gate) = {
                let state = bus.read_state();
                let runtime = state.runtimes.get(R5SingleStep::saga_type()).unwrap();
                (runtime.resolver_ref.clone(), Arc::clone(&runtime.gate))
            };
            let resident = r5_ctx(R5SingleStep::saga_type(), 1, "a", now);
            let queued = r5_ctx(R5SingleStep::saga_type(), 99, "a", now);
            let incoming_same_id = r5_ctx(R5SingleStep::saga_type(), 1, "a", now + 10);
            gate.index().raise(
                resident.saga_id,
                resident.saga_started_at_millis,
                RunPhase::Quarantined,
            );
            gate.mark_quarantine_durable(&resident);
            // Fill ledger pending set to max_ids == 1.
            gate.index().queue_pending_fence_or_overflow(&queued);
            assert!(gate.is_fence_pending(&queued));
            let incoming_event = SagaChoreographyEvent::SagaQuarantined {
                context: incoming_same_id.clone(),
                reason: "persisted q".into(),
                step: "a".into(),
                participant_id: "pa".into(),
            };
            assert_eq!(gate.fence(&incoming_event), Fence::RetainOnly);
            gate.enqueue_ingest(
                &resolver_ref,
                Box::new(ResolverIngress {
                    kind: Default::default(),
                    event: incoming_event,
                    delivered_steps: HashSet::new(),
                }),
            )
            .unwrap();
            let barrier = r5_ctx(R5SingleStep::saga_type(), 1, "a", now + 20);
            gate.enqueue_ingest(
                &resolver_ref,
                Box::new(ResolverIngress {
                    kind: Default::default(),
                    event: SagaChoreographyEvent::SagaQuarantined {
                        context: barrier.clone(),
                        reason: "barrier".into(),
                        step: "a".into(),
                        participant_id: "pa".into(),
                    },
                    delivered_steps: HashSet::new(),
                }),
            )
            .unwrap();
            assert!(wait_until(Duration::from_secs(3), || {
                journal
                    .inner
                    .read_run_for_type_bounded(
                        R5SingleStep::saga_type(),
                        barrier.saga_id,
                        barrier.saga_started_at_millis,
                        16,
                    )
                    .unwrap()
                    .iter()
                    .any(|e| matches!(e.event, SagaChoreographyEvent::SagaQuarantined { .. }))
            }));
            assert!(
                !gate.index().is_overflowed(),
                "retain_evidence with persisted==true must not latch overflowed when pending queue is full"
            );
            assert!(
                gate.is_quarantined(&incoming_same_id),
                "persisted quarantine must be mirrored"
            );
            assert!(bus.evict_reconciled_quarantine(&resident).unwrap());
            let fresh = r5_ctx(R5SingleStep::saga_type(), 50, "a", now + 100);
            assert!(
                bus.publish_strict(started(&fresh)).is_ok(),
                "subsequent saga start must succeed once capacity frees"
            );
        }
    }

    #[test]
    fn round6_stray_compensation_completed_does_not_wedge_next_run() {
        for after_completed in [false, true] {
            let journal = Arc::new(InMemoryTerminalResolverJournal::default());
            let bus = SagaChoreographyBus::with_config(
                SagaBusConfig::default()
                    .with_watchdog_tick_interval(Duration::from_millis(25))
                    .with_resolver_mailbox_capacity(1024)
                    .with_waiter_capacity(64),
            );
            bus.register_workflow_contract_provider::<R5SingleStep>()
                .unwrap();
            let _sa = bus
                .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
                .unwrap();
            bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
                "r6-stray-comp",
                Arc::clone(&journal),
            )
            .unwrap();
            bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
                .unwrap();

            if after_completed {
                let r100 = r5_ctx(R5SingleStep::saga_type(), 42, "a", 100);
                let w100 = register_run_waiter(&bus, &r100);
                bus.publish_strict(started(&r100)).unwrap();
                bus.publish_strict(completed(&r100, "a", 1, true)).unwrap();
                let res100 = w100
                    .recv_timeout(Duration::from_secs(3))
                    .expect("waiter 100 reply")
                    .expect("waiter 100 ask");
                assert!(
                    matches!(
                        res100,
                        Ok(crate::SagaTerminalReply {
                            outcome: SagaTerminalOutcome::Completed { .. },
                            ..
                        })
                    ),
                    "expected (42, 100) to complete cleanly, got {res100:?}"
                );
            }

            let r200 = r5_ctx(R5SingleStep::saga_type(), 42, "a", 200);
            assert_unknown_run(
                &bus,
                SagaChoreographyEvent::CompensationCompleted {
                    context: r200.next_step_unchecked("a"),
                },
            );

            let r300 = r5_ctx(R5SingleStep::saga_type(), 42, "a", 300);
            let w300 = register_run_waiter(&bus, &r300);
            bus.publish_strict(started(&r300)).unwrap();
            bus.publish_strict(completed(&r300, "a", 2, true)).unwrap();
            let res300 = w300
                .recv_timeout(Duration::from_secs(3))
                .unwrap_or_else(|_| {
                    panic!(
                        "after_completed={after_completed}: (42, 300) wedged after stray CompensationCompleted(42, 200)"
                    )
                })
                .expect("waiter 300 ask");
            assert!(
                matches!(
                    res300,
                    Ok(crate::SagaTerminalReply {
                        outcome: SagaTerminalOutcome::Completed { .. },
                        ..
                    })
                ),
                "after_completed={after_completed}: expected (42, 300) Completed, got {res300:?}"
            );

            let rows_200 = journal
                .read_run_for_type_bounded(R5SingleStep::saga_type(), SagaId::new(42), 200, 16)
                .unwrap();
            assert!(
                rows_200.is_empty(),
                "after_completed={after_completed}: expected zero journal rows for (42, 200), got {rows_200:?}"
            );
            if after_completed {
                let rows_100 = journal
                    .read_run_for_type_bounded(R5SingleStep::saga_type(), SagaId::new(42), 100, 16)
                    .unwrap();
                assert!(
                    rows_100
                        .iter()
                        .any(|e| matches!(e.event, SagaChoreographyEvent::SagaCompleted { .. })),
                    "expected (42, 100) SagaCompleted journal record intact"
                );
            }
        }
    }

    #[test]
    fn round6_admission_pending_compensating_failures_survive_false_completion_and_failure() {
        struct R6CompChain;
        const R6_COMP_STEPS: &[SagaWorkflowStepContract] = &[
            SagaWorkflowStepContract {
                step_name: "a",
                participant_id: "pa",
                depends_on: DependencySpec::OnSagaStart,
            },
            SagaWorkflowStepContract {
                step_name: "b",
                participant_id: "pb",
                depends_on: DependencySpec::OnSagaStart,
            },
            SagaWorkflowStepContract {
                step_name: "c",
                participant_id: "pc",
                depends_on: DependencySpec::OnSagaStart,
            },
        ];
        impl SagaWorkflowContract for R6CompChain {
            fn saga_type() -> &'static str {
                "round6_pending_comp_chain"
            }
            fn first_step() -> &'static str {
                "a"
            }
            fn steps() -> &'static [SagaWorkflowStepContract] {
                R6_COMP_STEPS
            }
            fn terminal_policy() -> TerminalPolicy {
                TerminalPolicy::new_unchecked(
                    Self::saga_type().into(),
                    "r6-comp-policy".into(),
                    FailureAuthority::OnlySteps(HashSet::from(["b".into()])),
                    SuccessCriteria::AllOf(HashSet::from(["b".into()])),
                    Duration::from_secs(30),
                    Duration::from_secs(30),
                    &[],
                )
            }
        }

        // Test both variants:
        // variant 1 (accepted_false_fail = false): StepFailed(a, true) -> StepCompleted(a, false, false)
        // variant 2 (accepted_false_fail = true):  StepAccepted(a, true) -> StepFailed(a, true) -> StepFailed(a, false)
        for accepted_false_fail in [false, true] {
            let now = SagaContext::now_millis();
            let base = r5_ctx(
                R6CompChain::saga_type(),
                if accepted_false_fail { 6202 } else { 6201 },
                "a",
                now,
            );

            // (A) Live AdmissionIndex check:
            let mut events = vec![started(&base)];
            if accepted_false_fail {
                events.push(SagaChoreographyEvent::StepAccepted {
                    context: base.next_step_unchecked("a"),
                    participant_id: "pa".into(),
                    execution_id: crate::StepExecutionId::new("exec-a"),
                    deadline_at_millis: now.saturating_add(30_000),
                    hard_deadline_at_millis: now.saturating_add(60_000),
                    timeouts_enabled: true,
                    timeout_outcome: crate::AcceptedStepTimeoutOutcome::FailStep {
                        requires_compensation: true,
                    },
                    compensation_available: true,
                });
                events.push(SagaChoreographyEvent::StepFailed {
                    context: base.next_step_unchecked("a"),
                    participant_id: "pa".into(),
                    error_code: None,
                    error: "comp fail".into(),
                    requires_compensation: true,
                });
                events.push(SagaChoreographyEvent::StepFailed {
                    context: base.next_step_unchecked("a"),
                    participant_id: "pa".into(),
                    error_code: None,
                    error: "late false".into(),
                    requires_compensation: false,
                });
            } else {
                events.push(SagaChoreographyEvent::StepFailed {
                    context: base.next_step_unchecked("a"),
                    participant_id: "pa".into(),
                    error_code: None,
                    error: "comp fail".into(),
                    requires_compensation: true,
                });
                events.push(completed(&base, "a", 1, false));
            }
            events.push(completed(&base, "c", 2, true));
            events.push(SagaChoreographyEvent::StepFailed {
                context: base.next_step_unchecked("b"),
                participant_id: "pb".into(),
                error_code: None,
                error: "b failed".into(),
                requires_compensation: false,
            });
            events.push(SagaChoreographyEvent::CompensationRequested {
                context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                failed_step: "b".into(),
                reason: "b failed".into(),
                failure: crate::SagaFailureDetails::new("b", "pb", None, "b failed", now + 1),
                steps_to_compensate: vec!["c".into()],
            });
            events.push(SagaChoreographyEvent::CompensationCompleted {
                context: base.next_step_unchecked("c"),
            });
            events.push(SagaChoreographyEvent::CompensationRequested {
                context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                failed_step: "b".into(),
                reason: "b failed".into(),
                failure: crate::SagaFailureDetails::new("b", "pb", None, "b failed", now + 1),
                steps_to_compensate: vec!["a".into()],
            });
            events.push(SagaChoreographyEvent::CompensationCompleted {
                context: base.next_step_unchecked("a"),
            });
            events.push(SagaChoreographyEvent::SagaFailed {
                context: base.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                reason: "b failed".into(),
                failure: Some(crate::SagaFailureDetails::new(
                    "b",
                    "pb",
                    None,
                    "b failed",
                    now + 1,
                )),
            });

            let live_index =
                AdmissionIndex::from_events(AdmissionLimits::with_capacity(8), events.iter());
            let dup_a = SagaChoreographyEvent::StepFailed {
                context: base.next_step_unchecked("a"),
                participant_id: "pa".into(),
                error_code: None,
                error: "duplicate comp fail".into(),
                requires_compensation: true,
            };
            assert_eq!(
                live_index.fence(&dup_a),
                Fence::Drop,
                "live accepted_false_fail={accepted_false_fail}: duplicate StepFailed(a, true) must Drop"
            );

            // (B) Durable bus + compaction + reload check:
            let journal = Arc::new(InMemoryTerminalResolverJournal::default());
            let make_bus = || {
                let bus = SagaChoreographyBus::with_config(
                    SagaBusConfig::default()
                        .with_watchdog_tick_interval(Duration::from_millis(25))
                        .with_resolver_mailbox_capacity(1024)
                        .with_waiter_capacity(64),
                );
                bus.register_workflow_contract_provider::<R6CompChain>()
                    .unwrap();
                let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
                let sink = Arc::clone(&seen);
                let sink_sub = bus
                    .subscribe_checked_fn(R6CompChain::saga_type(), move |e| {
                        sink.lock().unwrap().push(e.clone());
                        true
                    })
                    .unwrap();
                let sa = bus
                    .subscribe_workflow_step_fn(R6CompChain::saga_type(), "a", |_| true)
                    .unwrap();
                let sb = bus
                    .subscribe_workflow_step_fn(R6CompChain::saga_type(), "b", |_| true)
                    .unwrap();
                let sc = bus
                    .subscribe_workflow_step_fn(R6CompChain::saga_type(), "c", |_| true)
                    .unwrap();
                bus.attach_durable_terminal_resolver_for_contract::<R6CompChain, _>(
                    "r6-comp-res",
                    Arc::clone(&journal),
                )
                .unwrap();
                bus.activate_terminal_resolver_recovery_for_contract::<R6CompChain>()
                    .unwrap();
                (bus, seen, (sink_sub, sa, sb, sc))
            };

            {
                let (bus, seen, _subs) = make_bus();
                bus.publish_strict(started(&base)).unwrap();
                if accepted_false_fail {
                    bus.publish_strict(SagaChoreographyEvent::StepAccepted {
                        context: base.next_step_unchecked("a"),
                        participant_id: "pa".into(),
                        execution_id: crate::StepExecutionId::new("exec-a"),
                        deadline_at_millis: now.saturating_add(30_000),
                        hard_deadline_at_millis: now.saturating_add(60_000),
                        timeouts_enabled: true,
                        timeout_outcome: crate::AcceptedStepTimeoutOutcome::FailStep {
                            requires_compensation: true,
                        },
                        compensation_available: true,
                    })
                    .unwrap();
                    bus.publish_strict(SagaChoreographyEvent::StepFailed {
                        context: base.next_step_unchecked("a"),
                        participant_id: "pa".into(),
                        error_code: None,
                        error: "comp fail".into(),
                        requires_compensation: true,
                    })
                    .unwrap();
                    bus.publish_strict(SagaChoreographyEvent::StepFailed {
                        context: base.next_step_unchecked("a"),
                        participant_id: "pa".into(),
                        error_code: None,
                        error: "late false".into(),
                        requires_compensation: false,
                    })
                    .unwrap();
                } else {
                    bus.publish_strict(SagaChoreographyEvent::StepFailed {
                        context: base.next_step_unchecked("a"),
                        participant_id: "pa".into(),
                        error_code: None,
                        error: "comp fail".into(),
                        requires_compensation: true,
                    })
                    .unwrap();
                    bus.publish_strict(completed(&base, "a", 1, false)).unwrap();
                }
                bus.publish_strict(completed(&base, "c", 2, true)).unwrap();
                bus.publish_strict(SagaChoreographyEvent::StepFailed {
                    context: base.next_step_unchecked("b"),
                    participant_id: "pb".into(),
                    error_code: None,
                    error: "b failed".into(),
                    requires_compensation: false,
                })
                .unwrap();
                assert!(wait_until(Duration::from_secs(3), || {
                    seen.lock().unwrap().iter().any(|e| {
                        e.context().saga_id == base.saga_id
                            && matches!(
                                e,
                                SagaChoreographyEvent::CompensationRequested {
                                    steps_to_compensate,
                                    ..
                                } if steps_to_compensate.as_slice() == [Box::<str>::from("c")]
                            )
                    })
                }));
                bus.publish_strict(SagaChoreographyEvent::CompensationCompleted {
                    context: base.next_step_unchecked("c"),
                })
                .unwrap();
                assert!(wait_until(Duration::from_secs(3), || {
                    seen.lock().unwrap().iter().any(|e| matches!(
                        e, SagaChoreographyEvent::CompensationRequested { steps_to_compensate, .. }
                            if steps_to_compensate.first().is_some_and(|s| s.as_ref() == "a")
                    ))
                }));
                bus.publish_strict(SagaChoreographyEvent::CompensationCompleted {
                    context: base.next_step_unchecked("a"),
                })
                .unwrap();
                assert!(wait_until(Duration::from_secs(3), || {
                    seen.lock().unwrap().iter().any(|e| {
                        e.context().saga_id == base.saga_id
                            && matches!(e, SagaChoreographyEvent::SagaFailed { .. })
                    })
                }));
                // Check live bus gate fence before compaction as well.
                let gate = bus
                    .read_state()
                    .runtimes
                    .get(R6CompChain::saga_type())
                    .map(|r| Arc::clone(&r.gate))
                    .unwrap();
                assert_eq!(
                    gate.fence(&dup_a),
                    Fence::Drop,
                    "live bus accepted_false_fail={accepted_false_fail}: duplicate StepFailed(a, true) must Drop"
                );
            }

            let _ = journal.compact_terminal_detail(64).unwrap();

            let (bus, seen, _subs) = make_bus();
            let gate = bus
                .read_state()
                .runtimes
                .get(R6CompChain::saga_type())
                .map(|r| Arc::clone(&r.gate))
                .unwrap();
            assert_eq!(
                gate.fence(&dup_a),
                Fence::Drop,
                "compacted reload accepted_false_fail={accepted_false_fail}: duplicate StepFailed(a, true) must Drop"
            );
            bus.publish_strict(dup_a).unwrap();
            // Ensure no SagaQuarantined is emitted for the dropped duplicate.
            let quarantined = wait_until(Duration::from_millis(150), || {
                seen.lock().unwrap().iter().any(|e| {
                    e.context().saga_id == base.saga_id
                        && matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })
                })
            });
            assert!(
                !quarantined,
                "accepted_false_fail={accepted_false_fail}: duplicate StepFailed(a, true) must not quarantine"
            );
        }
    }

    #[test]
    fn round7_stray_compensation_started_and_accepted_do_not_wedge_next_run() {
        for after_completed in [false, true] {
            for is_accepted in [false, true] {
                let journal = Arc::new(InMemoryTerminalResolverJournal::default());
                let bus = SagaChoreographyBus::with_config(
                    SagaBusConfig::default()
                        .with_watchdog_tick_interval(Duration::from_millis(25))
                        .with_resolver_mailbox_capacity(1024)
                        .with_waiter_capacity(64),
                );
                bus.register_workflow_contract_provider::<R5SingleStep>()
                    .unwrap();
                let _sa = bus
                    .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
                    .unwrap();
                bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
                    "r7-stray-comp",
                    Arc::clone(&journal),
                )
                .unwrap();
                bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
                    .unwrap();

                if after_completed {
                    let r100 = r5_ctx(R5SingleStep::saga_type(), 42, "a", 100);
                    let w100 = register_run_waiter(&bus, &r100);
                    bus.publish_strict(started(&r100)).unwrap();
                    bus.publish_strict(completed(&r100, "a", 1, true)).unwrap();
                    let res100 = w100
                        .recv_timeout(Duration::from_secs(3))
                        .expect("waiter 100 reply")
                        .expect("waiter 100 ask");
                    assert!(
                        matches!(
                            res100,
                            Ok(crate::SagaTerminalReply {
                                outcome: SagaTerminalOutcome::Completed { .. },
                                ..
                            })
                        ),
                        "expected (42, 100) to complete cleanly, got {res100:?}"
                    );
                }

                let r200 = r5_ctx(R5SingleStep::saga_type(), 42, "a", 200);
                let stray = if is_accepted {
                    SagaChoreographyEvent::CompensationAccepted {
                        context: r200.next_step_unchecked("a"),
                        participant_id: "pa".into(),
                        execution_id: crate::StepExecutionId::new("stray-exec"),
                        deadline_at_millis: 10_200,
                        hard_deadline_at_millis: 20_200,
                    }
                } else {
                    SagaChoreographyEvent::CompensationStarted {
                        context: r200.next_step_unchecked("a"),
                    }
                };
                assert_unknown_run(&bus, stray);

                let r300 = r5_ctx(R5SingleStep::saga_type(), 42, "a", 300);
                let w300 = register_run_waiter(&bus, &r300);
                bus.publish_strict(started(&r300)).unwrap();
                bus.publish_strict(completed(&r300, "a", 2, true)).unwrap();
                let res300 = w300
                    .recv_timeout(Duration::from_secs(3))
                    .unwrap_or_else(|_| {
                        panic!(
                            "after_completed={after_completed} is_accepted={is_accepted}: (42, 300) wedged after stray compensation event (42, 200)"
                        )
                    })
                    .expect("waiter 300 ask");
                assert!(
                    matches!(
                        res300,
                        Ok(crate::SagaTerminalReply {
                            outcome: SagaTerminalOutcome::Completed { .. },
                            ..
                        })
                    ),
                    "after_completed={after_completed} is_accepted={is_accepted}: expected (42, 300) Completed, got {res300:?}"
                );

                let rows_200 = journal
                    .read_run_for_type_bounded(R5SingleStep::saga_type(), SagaId::new(42), 200, 16)
                    .unwrap();
                assert!(
                    rows_200.is_empty(),
                    "after_completed={after_completed} is_accepted={is_accepted}: expected zero journal rows for (42, 200), got {rows_200:?}"
                );
                if after_completed {
                    let rows_100 = journal
                        .read_run_for_type_bounded(
                            R5SingleStep::saga_type(),
                            SagaId::new(42),
                            100,
                            16,
                        )
                        .unwrap();
                    assert!(
                        rows_100.iter().any(|e| matches!(
                            e.event,
                            SagaChoreographyEvent::SagaCompleted { .. }
                        )),
                        "after_completed={after_completed} is_accepted={is_accepted}: expected (42, 100) SagaCompleted journal record intact"
                    );
                }
            }
        }

        // Legitimate CompensationStarted / CompensationAccepted during active rollback
        // must still be persisted, and conflicting CompensationAccepted must still quarantine.
        {
            struct R7Rollback;
            const R7_STEPS: &[SagaWorkflowStepContract] = &[
                SagaWorkflowStepContract {
                    step_name: "a",
                    participant_id: "pa",
                    depends_on: DependencySpec::OnSagaStart,
                },
                SagaWorkflowStepContract {
                    step_name: "b",
                    participant_id: "pb",
                    depends_on: DependencySpec::OnSagaStart,
                },
            ];
            impl SagaWorkflowContract for R7Rollback {
                fn saga_type() -> &'static str {
                    "round7_legit_comp"
                }
                fn first_step() -> &'static str {
                    "a"
                }
                fn steps() -> &'static [SagaWorkflowStepContract] {
                    R7_STEPS
                }
                fn terminal_policy() -> TerminalPolicy {
                    TerminalPolicy::new_unchecked(
                        Self::saga_type().into(),
                        "r7-legit-policy".into(),
                        FailureAuthority::AnyParticipant,
                        SuccessCriteria::AllOf(HashSet::from(["a".into(), "b".into()])),
                        Duration::from_secs(30),
                        Duration::from_secs(30),
                        &[],
                    )
                }
            }

            let journal = Arc::new(InMemoryTerminalResolverJournal::default());
            let bus = SagaChoreographyBus::with_config(
                SagaBusConfig::default()
                    .with_watchdog_tick_interval(Duration::from_millis(25))
                    .with_resolver_mailbox_capacity(1024)
                    .with_waiter_capacity(64),
            );
            bus.register_workflow_contract_provider::<R7Rollback>()
                .unwrap();
            let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
            let sink = Arc::clone(&seen);
            let _sink_sub = bus
                .subscribe_checked_fn(R7Rollback::saga_type(), move |e| {
                    sink.lock().unwrap().push(e.clone());
                    true
                })
                .unwrap();
            let _sa = bus
                .subscribe_workflow_step_fn(R7Rollback::saga_type(), "a", |_| true)
                .unwrap();
            let _sb = bus
                .subscribe_workflow_step_fn(R7Rollback::saga_type(), "b", |_| true)
                .unwrap();
            bus.attach_durable_terminal_resolver_for_contract::<R7Rollback, _>(
                "r7-legit-res",
                Arc::clone(&journal),
            )
            .unwrap();
            bus.activate_terminal_resolver_recovery_for_contract::<R7Rollback>()
                .unwrap();

            let now = SagaContext::now_millis();
            let base = r5_ctx(R7Rollback::saga_type(), 700, "a", now);
            bus.publish_strict(started(&base)).unwrap();
            bus.publish_strict(completed(&base, "a", 1, true)).unwrap();
            bus.publish_strict(SagaChoreographyEvent::StepFailed {
                context: base.next_step_unchecked("b"),
                participant_id: "pb".into(),
                error_code: None,
                error: "b failed".into(),
                requires_compensation: false,
            })
            .unwrap();
            assert!(wait_until(Duration::from_secs(3), || {
                seen.lock().unwrap().iter().any(|e| {
                    e.context().saga_id == base.saga_id
                        && matches!(
                            e,
                            SagaChoreographyEvent::CompensationRequested {
                                steps_to_compensate,
                                ..
                            } if steps_to_compensate.as_slice() == [Box::<str>::from("a")]
                        )
                })
            }));

            bus.publish_strict(SagaChoreographyEvent::CompensationStarted {
                context: base.next_step_unchecked("a"),
            })
            .unwrap();
            bus.publish_strict(SagaChoreographyEvent::CompensationAccepted {
                context: base.next_step_unchecked("a"),
                participant_id: "pa".into(),
                execution_id: crate::StepExecutionId::new("comp-exec-1"),
                deadline_at_millis: now.saturating_add(10_000),
                hard_deadline_at_millis: now.saturating_add(20_000),
            })
            .unwrap();

            assert!(wait_until(Duration::from_secs(3), || {
                let rows = journal
                    .read_run_for_type_bounded(R7Rollback::saga_type(), base.saga_id, now, 64)
                    .unwrap();
                let saw_started = rows
                    .iter()
                    .any(|r| matches!(r.event, SagaChoreographyEvent::CompensationStarted { .. }));
                let saw_accepted = rows.iter().any(|r| {
                    matches!(
                        &r.event,
                        SagaChoreographyEvent::CompensationAccepted { execution_id, .. }
                            if execution_id.as_ref() == "comp-exec-1"
                    )
                });
                saw_started && saw_accepted
            }));

            bus.publish_strict(SagaChoreographyEvent::CompensationAccepted {
                context: base.next_step_unchecked("a"),
                participant_id: "pa".into(),
                execution_id: crate::StepExecutionId::new("comp-exec-conflict"),
                deadline_at_millis: now.saturating_add(10_000),
                hard_deadline_at_millis: now.saturating_add(20_000),
            })
            .unwrap();

            assert!(wait_until(Duration::from_secs(3), || {
                seen.lock().unwrap().iter().any(|e| {
                    e.context().saga_id == base.saga_id
                        && matches!(e, SagaChoreographyEvent::SagaQuarantined { .. })
                })
            }));
        }
    }

    #[test]
    fn round8_stray_compensation_failed_does_not_wedge_next_run() {
        for after_completed in [false, true] {
            let journal = Arc::new(InMemoryTerminalResolverJournal::default());
            let bus = SagaChoreographyBus::with_config(
                SagaBusConfig::default()
                    .with_watchdog_tick_interval(Duration::from_millis(25))
                    .with_resolver_mailbox_capacity(1024)
                    .with_waiter_capacity(64),
            );
            bus.register_workflow_contract_provider::<R5SingleStep>()
                .unwrap();
            let _sa = bus
                .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
                .unwrap();
            bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
                "r8-stray-comp-failed",
                Arc::clone(&journal),
            )
            .unwrap();
            bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
                .unwrap();

            if after_completed {
                let r100 = r5_ctx(R5SingleStep::saga_type(), 42, "a", 100);
                let w100 = register_run_waiter(&bus, &r100);
                bus.publish_strict(started(&r100)).unwrap();
                bus.publish_strict(completed(&r100, "a", 1, true)).unwrap();
                let res100 = w100
                    .recv_timeout(Duration::from_secs(3))
                    .expect("waiter 100 reply")
                    .expect("waiter 100 ask");
                assert!(matches!(
                    res100,
                    Ok(crate::SagaTerminalReply {
                        outcome: SagaTerminalOutcome::Completed { .. },
                        ..
                    })
                ));
            }

            let r200 = r5_ctx(R5SingleStep::saga_type(), 42, "a", 200);
            assert_unknown_run(
                &bus,
                SagaChoreographyEvent::CompensationFailed {
                    context: r200.next_step_unchecked("a"),
                    participant_id: "pa".into(),
                    error: "stray comp failure".into(),
                    is_ambiguous: false,
                },
            );

            let r300 = r5_ctx(R5SingleStep::saga_type(), 42, "a", 300);
            let w300 = register_run_waiter(&bus, &r300);
            bus.publish_strict(started(&r300)).unwrap();
            bus.publish_strict(completed(&r300, "a", 2, true)).unwrap();
            let res300 = w300
                .recv_timeout(Duration::from_secs(3))
                .unwrap_or_else(|_| {
                    panic!(
                        "after_completed={after_completed}: (42, 300) wedged after stray CompensationFailed (42, 200)"
                    )
                })
                .expect("waiter 300 ask");
            assert!(
                matches!(
                    res300,
                    Ok(crate::SagaTerminalReply {
                        outcome: SagaTerminalOutcome::Completed { .. },
                        ..
                    })
                ),
                "after_completed={after_completed}: expected (42, 300) Completed, got {res300:?}"
            );

            let rows_200 = journal
                .read_run_for_type_bounded(R5SingleStep::saga_type(), SagaId::new(42), 200, 16)
                .unwrap();
            assert!(
                rows_200.is_empty(),
                "after_completed={after_completed}: expected zero journal rows for (42, 200), got {rows_200:?}"
            );
            if after_completed {
                let rows_100 = journal
                    .read_run_for_type_bounded(R5SingleStep::saga_type(), SagaId::new(42), 100, 16)
                    .unwrap();
                assert!(
                    rows_100
                        .iter()
                        .any(|e| matches!(e.event, SagaChoreographyEvent::SagaCompleted { .. }))
                );
            }
        }
    }

    #[test]
    fn round8_concurrent_delivery_quarantine_during_step_completed_persists_fence_before_event() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        let _sink_sub = bus
            .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let admission = AdmissionIndex::durable(AdmissionLimits::with_capacity(16));
        let quarantine_ledger = Arc::clone(&admission.quarantine_ledger);
        let gate = Arc::new(ResolverGate {
            saga_type: R5SingleStep::saga_type().into(),
            journal: Some(journal.clone()),
            mailbox_capacity: 64,
            limits: AdmissionLimits::with_capacity(16),
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger,
            admission: Mutex::new(admission),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(R5SingleStep::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("r8-race"),
            saga_type: R5SingleStep::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };

        let r1 = r5_ctx(R5SingleStep::saga_type(), 8801, "a", 1_000);
        let empty = HashSet::new();
        actor.ingest_event(&started(&r1), &empty);

        let gate_for_hook = Arc::clone(&gate);
        let r1_for_hook = r1.clone();
        super::super::resolver_actor::with_post_resolver_ingest_hook(
            move || {
                // Simulate concurrent fence_delivery quarantining the run in memory
                // (quarantine_durable == false) between gate.fence and filtered_outputs.
                let _ = gate_for_hook.raise(&r1_for_hook, RunPhase::Quarantined);
            },
            || {
                actor.ingest_event(&completed(&r1, "a", 1, false), &empty);
            },
        );

        assert!(
            !seen
                .lock()
                .unwrap()
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaCompleted { .. })),
            "must not publish SagaCompleted after concurrent delivery quarantine"
        );

        let rows = journal
            .read_run_for_type_bounded(R5SingleStep::saga_type(), r1.saga_id, 1_000, 16)
            .unwrap();
        let q_pos = rows
            .iter()
            .position(|r| matches!(r.event, SagaChoreographyEvent::SagaQuarantined { .. }))
            .expect("journal must persist SagaQuarantined fence before StepCompleted");
        let step_pos = rows
            .iter()
            .position(|r| matches!(r.event, SagaChoreographyEvent::StepCompleted { .. }))
            .expect("journal must retain StepCompleted after quarantine fence");
        assert!(
            q_pos < step_pos,
            "SagaQuarantined ({q_pos}) must precede StepCompleted ({step_pos}) in journal"
        );

        // Replay the journal into a fresh resolver and confirm Quarantined (not Completed).
        let mut replay = crate::TerminalResolver::new(R5SingleStep::effective_terminal_policy());
        let mut saw_completed = false;
        let mut saw_quarantined = false;
        for row in &rows {
            for out in replay.ingest(&row.event) {
                saw_completed |= matches!(out, SagaChoreographyEvent::SagaCompleted { .. });
                saw_quarantined |= matches!(out, SagaChoreographyEvent::SagaQuarantined { .. });
            }
            saw_quarantined |= matches!(row.event, SagaChoreographyEvent::SagaQuarantined { .. });
        }
        assert!(
            !saw_completed && saw_quarantined,
            "recovery replay must reconstruct Quarantined (not Completed): rows={rows:?}"
        );
    }

    #[test]
    fn round8_concurrent_delivery_quarantine_during_compensation_completed_retains_evidence() {
        struct R8Rollback;
        const R8_STEPS: &[SagaWorkflowStepContract] = &[
            SagaWorkflowStepContract {
                step_name: "a",
                participant_id: "pa",
                depends_on: DependencySpec::OnSagaStart,
            },
            SagaWorkflowStepContract {
                step_name: "b",
                participant_id: "pb",
                depends_on: DependencySpec::OnSagaStart,
            },
        ];
        impl SagaWorkflowContract for R8Rollback {
            fn saga_type() -> &'static str {
                "round8_comp_race"
            }
            fn first_step() -> &'static str {
                "a"
            }
            fn steps() -> &'static [SagaWorkflowStepContract] {
                R8_STEPS
            }
            fn terminal_policy() -> TerminalPolicy {
                TerminalPolicy::new_unchecked(
                    Self::saga_type().into(),
                    "r8-comp-race-policy".into(),
                    FailureAuthority::AnyParticipant,
                    SuccessCriteria::AllOf(HashSet::from(["a".into(), "b".into()])),
                    Duration::from_secs(30),
                    Duration::from_secs(30),
                    &[],
                )
            }
        }

        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R8Rollback>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        let _sink_sub = bus
            .subscribe_checked_fn(R8Rollback::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let admission = AdmissionIndex::durable(AdmissionLimits::with_capacity(16));
        let quarantine_ledger = Arc::clone(&admission.quarantine_ledger);
        let gate = Arc::new(ResolverGate {
            saga_type: R8Rollback::saga_type().into(),
            journal: Some(journal.clone()),
            mailbox_capacity: 64,
            limits: AdmissionLimits::with_capacity(16),
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger,
            admission: Mutex::new(admission),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(R8Rollback::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("r8-comp-race"),
            saga_type: R8Rollback::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };

        let r1 = r5_ctx(R8Rollback::saga_type(), 8802, "a", 1_000);
        let empty = HashSet::new();
        actor.ingest_event(&started(&r1), &empty);
        actor.ingest_event(&completed(&r1, "a", 1, true), &empty);
        actor.ingest_event(
            &SagaChoreographyEvent::StepFailed {
                context: r1.next_step_unchecked("b"),
                participant_id: "pb".into(),
                error_code: None,
                error: "b failed".into(),
                requires_compensation: false,
            },
            &empty,
        );

        let gate_for_hook = Arc::clone(&gate);
        let r1_for_hook = r1.clone();
        super::super::resolver_actor::with_post_resolver_ingest_hook(
            move || {
                // Simulate concurrent fence_delivery quarantining the run right before
                // filtered_outputs strips SagaFailed and calls latch_quarantined_for_run.
                let _ = gate_for_hook.raise(&r1_for_hook, RunPhase::Quarantined);
            },
            || {
                actor.ingest_event(
                    &SagaChoreographyEvent::CompensationCompleted {
                        context: r1.next_step_unchecked("a"),
                    },
                    &empty,
                );
            },
        );

        assert!(
            !seen
                .lock()
                .unwrap()
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaFailed { .. })),
            "must not publish SagaFailed after concurrent delivery quarantine"
        );

        let rows = journal
            .read_run_for_type_bounded(R8Rollback::saga_type(), r1.saga_id, 1_000, 32)
            .unwrap();
        let q_pos = rows
            .iter()
            .position(|r| matches!(r.event, SagaChoreographyEvent::SagaQuarantined { .. }))
            .expect("journal must persist SagaQuarantined fence before CompensationCompleted");
        let comp_pos = rows
            .iter()
            .position(|r| {
                matches!(
                    r.event,
                    SagaChoreographyEvent::CompensationCompleted { .. }
                )
            })
            .expect(
                "legitimate CompensationCompleted must be retained as evidence instead of dropped as unowned",
            );
        assert!(
            q_pos < comp_pos,
            "SagaQuarantined ({q_pos}) must precede CompensationCompleted ({comp_pos}) in journal"
        );
    }

    #[test]
    fn round9_p1_6a_ephemeral_stray_comp_events_at_capacity_do_not_overflow() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_admission_capacity(2)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let _sa = bus
            .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
            .unwrap();
        bus.attach_terminal_resolver(R5SingleStep::effective_terminal_policy(), "r9-p1-6a")
            .unwrap();

        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 100);
        let w1 = register_run_waiter(&bus, &r1);
        let w2 = register_run_waiter(&bus, &r2);
        bus.publish_strict(started(&r1)).unwrap();
        bus.publish_strict(started(&r2)).unwrap();

        // Stray compensation events for unseen saga_id = 3 while at admission_capacity = 2.
        let r3 = r5_ctx(R5SingleStep::saga_type(), 3, "a", 100);
        for stray in [
            SagaChoreographyEvent::CompensationStarted {
                context: r3.next_step_unchecked("a"),
            },
            SagaChoreographyEvent::CompensationCompleted {
                context: r3.next_step_unchecked("a"),
            },
            SagaChoreographyEvent::CompensationFailed {
                context: r3.next_step_unchecked("a"),
                participant_id: "pa".into(),
                error: "stray".into(),
                is_ambiguous: false,
            },
        ] {
            assert_unknown_run(&bus, stray.clone());
            enqueue_resolver_event(&bus, stray);
        }

        // Finish sagas 1 and 2 so capacity frees up.
        bus.publish_strict(completed(&r1, "a", 1, false)).unwrap();
        bus.publish_strict(completed(&r2, "a", 2, false)).unwrap();
        assert!(matches!(
            w1.recv_timeout(Duration::from_secs(3)).unwrap().unwrap(),
            Ok(crate::SagaTerminalReply {
                outcome: SagaTerminalOutcome::Completed { .. },
                ..
            })
        ));
        assert!(matches!(
            w2.recv_timeout(Duration::from_secs(3)).unwrap().unwrap(),
            Ok(crate::SagaTerminalReply {
                outcome: SagaTerminalOutcome::Completed { .. },
                ..
            })
        ));

        let gate = bus.gate(R5SingleStep::saga_type()).unwrap();
        assert!(
            !gate.index().is_overflowed(),
            "stray compensation events for unseen saga_id=3 must not latch overflowed"
        );

        let r4 = r5_ctx(R5SingleStep::saga_type(), 4, "a", 200);
        let w4 = register_run_waiter(&bus, &r4);
        bus.publish_strict(started(&r4))
            .expect("new saga must start cleanly after sagas 1 and 2 finish");
        bus.publish_strict(completed(&r4, "a", 4, false)).unwrap();
        assert!(matches!(
            w4.recv_timeout(Duration::from_secs(3)).unwrap().unwrap(),
            Ok(crate::SagaTerminalReply {
                outcome: SagaTerminalOutcome::Completed { .. },
                ..
            })
        ));
    }

    #[test]
    fn round9_p1_6b_durable_stray_comp_failed_at_capacity_does_not_quarantine() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_admission_capacity(2)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let _sa = bus
            .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
            .unwrap();
        bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
            "r9-p1-6b",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
            .unwrap();

        let r42_100 = r5_ctx(R5SingleStep::saga_type(), 42, "a", 100);
        let w42_100 = register_run_waiter(&bus, &r42_100);
        bus.publish_strict(started(&r42_100)).unwrap();
        bus.publish_strict(completed(&r42_100, "a", 1, true))
            .unwrap();
        assert!(matches!(
            w42_100
                .recv_timeout(Duration::from_secs(3))
                .unwrap()
                .unwrap(),
            Ok(crate::SagaTerminalReply {
                outcome: SagaTerminalOutcome::Completed { .. },
                ..
            })
        ));

        let r99_100 = r5_ctx(R5SingleStep::saga_type(), 99, "a", 100);
        let w99_100 = register_run_waiter(&bus, &r99_100);
        bus.publish_strict(started(&r99_100)).unwrap();

        // At max_ids = 2 (runs: (42, 100) Completed, (99, 100) Active).
        // Refuse the external publication and check that resolver ingress also drops it.
        let r42_200 = r5_ctx(R5SingleStep::saga_type(), 42, "a", 200);
        let stray = SagaChoreographyEvent::CompensationFailed {
            context: r42_200.next_step_unchecked("a"),
            participant_id: "pa".into(),
            error: "stray comp failure".into(),
            is_ambiguous: false,
        };
        assert_unknown_run(&bus, stray.clone());
        enqueue_resolver_event(&bus, stray);

        bus.publish_strict(completed(&r99_100, "a", 2, true))
            .unwrap();
        assert!(matches!(
            w99_100
                .recv_timeout(Duration::from_secs(3))
                .unwrap()
                .unwrap(),
            Ok(crate::SagaTerminalReply {
                outcome: SagaTerminalOutcome::Completed { .. },
                ..
            })
        ));

        let rows_200 = journal
            .read_run_for_type_bounded(R5SingleStep::saga_type(), SagaId::new(42), 200, 16)
            .unwrap();
        assert!(
            rows_200.is_empty(),
            "stray CompensationFailed(42, 200) must not be journaled or quarantined: {rows_200:?}"
        );

        let r42_300 = r5_ctx(R5SingleStep::saga_type(), 42, "a", 300);
        let w42_300 = register_run_waiter(&bus, &r42_300);
        bus.publish_strict(started(&r42_300))
            .expect("(42, 300) must start cleanly after 99 finishes");
        bus.publish_strict(completed(&r42_300, "a", 3, true))
            .unwrap();
        assert!(matches!(
            w42_300
                .recv_timeout(Duration::from_secs(3))
                .unwrap()
                .unwrap(),
            Ok(crate::SagaTerminalReply {
                outcome: SagaTerminalOutcome::Completed { .. },
                ..
            })
        ));
    }

    #[test]
    fn round9_p1_7a_unadmitted_non_start_successor_racing_older_fence_escalates_cleanly() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        let _sink_sub = bus
            .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let admission = AdmissionIndex::durable(AdmissionLimits::with_capacity(16));
        let quarantine_ledger = Arc::clone(&admission.quarantine_ledger);
        let gate = Arc::new(ResolverGate {
            saga_type: R5SingleStep::saga_type().into(),
            journal: Some(journal.clone()),
            mailbox_capacity: 64,
            limits: AdmissionLimits::with_capacity(16),
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger,
            admission: Mutex::new(admission),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(R5SingleStep::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("r9-p1-7a"),
            saga_type: R5SingleStep::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };

        let r100 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r200 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 200);
        let empty = HashSet::new();
        // (1, 100) completes cleanly. (1, 200) is NOT admitted.
        actor.ingest_event(&started(&r100), &empty);
        actor.ingest_event(&completed(&r100, "a", 1, false), &empty);
        seen.lock().unwrap().clear();

        let gate_for_hook = Arc::clone(&gate);
        let r100_for_hook = r100.clone();
        super::super::resolver_actor::with_post_resolver_ingest_hook(
            move || {
                // Concurrent fence_delivery quarantines older run (1, 100).
                let _ = gate_for_hook.raise(&r100_for_hook, RunPhase::Quarantined);
            },
            || {
                actor.ingest_event(&completed(&r200, "a", 2, false), &empty);
            },
        );

        assert_eq!(
            gate.phase(&r200),
            Some(RunPhase::Quarantined),
            "unadmitted non-start successor (1, 200) must be escalated to RunPhase::Quarantined, not leaked as Active"
        );
        let rows_200 = journal
            .read_run_for_type_bounded(R5SingleStep::saga_type(), r200.saga_id, 200, 16)
            .unwrap();
        assert!(
            rows_200
                .iter()
                .any(|r| matches!(r.event, SagaChoreographyEvent::SagaQuarantined { .. })),
            "journal must persist SagaQuarantined for escalated (1, 200): rows={rows_200:?}"
        );
        assert!(
            seen.lock().unwrap().iter().any(|e| matches!(
                e,
                SagaChoreographyEvent::SagaQuarantined { context, .. }
                    if context.saga_id == r200.saga_id && context.saga_started_at_millis == 200
            )),
            "SagaQuarantined for (1, 200) must be published"
        );
    }

    #[test]
    fn round9_p1_7b_admitted_successor_racing_older_fence_persists_quarantine_fence() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        let _sink_sub = bus
            .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let admission = AdmissionIndex::durable(AdmissionLimits::with_capacity(16));
        let quarantine_ledger = Arc::clone(&admission.quarantine_ledger);
        let gate = Arc::new(ResolverGate {
            saga_type: R5SingleStep::saga_type().into(),
            journal: Some(journal.clone()),
            mailbox_capacity: 64,
            limits: AdmissionLimits::with_capacity(16),
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger,
            admission: Mutex::new(admission),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(R5SingleStep::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("r9-p1-7b"),
            saga_type: R5SingleStep::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };

        let r100 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r200 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 200);
        let empty = HashSet::new();
        // (1, 100) completed, (1, 200) is admitted and Active.
        actor.ingest_event(&started(&r100), &empty);
        actor.ingest_event(&completed(&r100, "a", 1, false), &empty);
        actor.ingest_event(&started(&r200), &empty);
        assert_eq!(gate.phase(&r200), Some(RunPhase::Active));

        // Simulate the mid-fence_delivery window where (1, 100) was raised before (1, 200).
        let gate_for_hook = Arc::clone(&gate);
        let r100_for_hook = r100.clone();
        super::super::resolver_actor::with_post_resolver_ingest_hook(
            move || {
                let _ = gate_for_hook.raise(&r100_for_hook, RunPhase::Quarantined);
            },
            || {
                actor.ingest_event(&completed(&r200, "a", 2, false), &empty);
            },
        );

        assert_eq!(
            gate.phase(&r200),
            Some(RunPhase::Quarantined),
            "admitted successor (1, 200) must be Quarantined"
        );
        let rows_200 = journal
            .read_run_for_type_bounded(R5SingleStep::saga_type(), r200.saga_id, 200, 16)
            .unwrap();
        assert!(
            rows_200
                .iter()
                .any(|r| matches!(r.event, SagaChoreographyEvent::SagaQuarantined { .. })),
            "journal must persist SagaQuarantined for (1, 200): rows={rows_200:?}"
        );
    }

    #[test]
    fn round9_p1_7b_raise_with_successors_quarantined_is_atomic() {
        let bus = SagaChoreographyBus::with_config(SagaBusConfig::default());
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let admission = AdmissionIndex::durable(AdmissionLimits::with_capacity(16));
        let quarantine_ledger = Arc::clone(&admission.quarantine_ledger);
        let gate = Arc::new(ResolverGate {
            saga_type: R5SingleStep::saga_type().into(),
            journal: Some(journal),
            mailbox_capacity: 64,
            limits: AdmissionLimits::with_capacity(16),
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger,
            admission: Mutex::new(admission),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let r100 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r200 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 200);
        let _ = gate.raise(&r100, RunPhase::Completed);
        let _ = gate.raise(&r200, RunPhase::Active);

        let raised = gate.raise_with_successors_quarantined(&r100);
        assert_eq!(raised, vec![200]);
        assert_eq!(gate.phase(&r100), Some(RunPhase::Quarantined));
        assert_eq!(gate.phase(&r200), Some(RunPhase::Quarantined));
        assert!(gate.is_run_quarantined(&r100));
        assert!(gate.is_run_quarantined(&r200));
        assert!(gate.quarantine_pending(&r100));
        assert!(gate.quarantine_pending(&r200));
    }

    #[test]
    fn round9_p2_3_publish_terminal_events_flushes_pending_quarantine_fence() {
        struct RacingFenceJournal {
            inner: Arc<InMemoryTerminalResolverJournal>,
            gate: Mutex<Option<(Arc<ResolverGate>, SagaContext)>>,
        }
        impl TerminalResolverJournal for RacingFenceJournal {
            fn max_run_start_millis(&self) -> Result<u64, TerminalResolverJournalError> {
                self.inner.max_run_start_millis()
            }
            fn append(
                &self,
                event: SagaChoreographyEvent,
            ) -> Result<u64, TerminalResolverJournalError> {
                self.inner.append(event)
            }
            fn append_batch(
                &self,
                events: &[SagaChoreographyEvent],
            ) -> Result<Vec<u64>, TerminalResolverJournalError> {
                let seqs = self.inner.append_batch(events)?;
                if events
                    .iter()
                    .any(|e| matches!(e, SagaChoreographyEvent::SagaCompleted { .. }))
                    && let Some((gate, ctx)) = self.gate.lock().unwrap().take()
                {
                    // Simulate concurrent fence_delivery quarantining the run
                    // (quarantine_durable == false) after SagaCompleted persisted
                    // and before publish_terminal_events_inner broadcasts.
                    let _ = gate.raise(&ctx, RunPhase::Quarantined);
                }
                Ok(seqs)
            }
            fn read_all(
                &self,
            ) -> Result<Vec<crate::TerminalResolverJournalEntry>, TerminalResolverJournalError>
            {
                self.inner.read_all()
            }
            fn read_saga_for_type_bounded(
                &self,
                saga_type: &str,
                saga_id: SagaId,
                max_entries: usize,
            ) -> Result<Vec<crate::TerminalResolverJournalEntry>, TerminalResolverJournalError>
            {
                self.inner
                    .read_saga_for_type_bounded(saga_type, saga_id, max_entries)
            }
            fn visit_unresolved_runs_for_saga_type(
                &self,
                saga_type: &str,
                visitor: &mut dyn FnMut(
                    &crate::TerminalResolverJournalEntry,
                )
                    -> Result<(), TerminalResolverJournalError>,
            ) -> Result<(), TerminalResolverJournalError> {
                self.inner
                    .visit_unresolved_runs_for_saga_type(saga_type, visitor)
            }
            fn compact_terminal_detail(
                &self,
                batch_limit: usize,
            ) -> Result<usize, TerminalResolverJournalError> {
                self.inner.compact_terminal_detail(batch_limit)
            }
            fn prune_resolved_before(
                &self,
                cutoff_millis: u64,
                batch_limit: usize,
            ) -> Result<usize, TerminalResolverJournalError> {
                self.inner.prune_resolved_before(cutoff_millis, batch_limit)
            }
        }

        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        let _sink_sub = bus
            .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        let inner_journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let racing_journal = Arc::new(RacingFenceJournal {
            inner: Arc::clone(&inner_journal),
            gate: Mutex::new(None),
        });
        let admission = AdmissionIndex::durable(AdmissionLimits::with_capacity(16));
        let quarantine_ledger = Arc::clone(&admission.quarantine_ledger);
        let gate = Arc::new(ResolverGate {
            saga_type: R5SingleStep::saga_type().into(),
            journal: Some(racing_journal.clone()),
            mailbox_capacity: 64,
            limits: AdmissionLimits::with_capacity(16),
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger,
            admission: Mutex::new(admission),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(R5SingleStep::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("r9-p2-3"),
            saga_type: R5SingleStep::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };

        let r1 = r5_ctx(R5SingleStep::saga_type(), 9301, "a", 1_000);
        let empty = HashSet::new();
        actor.ingest_event(&started(&r1), &empty);
        *racing_journal.gate.lock().unwrap() = Some((Arc::clone(&gate), r1.clone()));
        actor.ingest_event(&completed(&r1, "a", 1, false), &empty);

        assert!(
            !seen
                .lock()
                .unwrap()
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaCompleted { .. })),
            "must suppress SagaCompleted broadcast after concurrent quarantine"
        );
        assert!(
            gate.quarantine_durable(&r1),
            "pending quarantine fence must be flushed durably when suppressing ordinary terminal"
        );

        let rows = inner_journal
            .read_run_for_type_bounded(R5SingleStep::saga_type(), r1.saga_id, 1_000, 16)
            .unwrap();
        let mut replay = crate::TerminalResolver::new(R5SingleStep::effective_terminal_policy());
        let mut saw_quarantined = false;
        for row in &rows {
            for out in replay.ingest(&row.event) {
                saw_quarantined |= matches!(out, SagaChoreographyEvent::SagaQuarantined { .. });
            }
            saw_quarantined |= matches!(row.event, SagaChoreographyEvent::SagaQuarantined { .. });
        }
        assert!(
            saw_quarantined,
            "recovery replay must reconstruct Quarantined: rows={rows:?}"
        );
    }

    #[test]
    fn round10_p1_1_activate_recovery_suppressed_successor_completes_waiter_and_broadcasts_quarantine()
     {
        use icanact_core::local_sync::SyncActor;

        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_terminal_latch_retention(1)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        let _sink_sub = bus
            .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let admission = AdmissionIndex::durable(AdmissionLimits::with_capacity(16));
        let quarantine_ledger = Arc::clone(&admission.quarantine_ledger);
        let gate = Arc::new(ResolverGate {
            saga_type: R5SingleStep::saga_type().into(),
            journal: Some(journal),
            mailbox_capacity: 64,
            limits: AdmissionLimits::with_capacity(16),
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(false),
            recovery_finished: AtomicBool::new(false),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger,
            admission: Mutex::new(admission),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::with_latch_retention(
                R5SingleStep::effective_terminal_policy(),
                1,
            ),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: false,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("r10-p1-1"),
            saga_type: R5SingleStep::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };

        let empty = HashSet::new();
        let r100 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r200 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 200);
        let s2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 300);

        // Run 1 (t=100) fails (its terminal SagaFailed is already observed in AdmissionIndex,
        // as on recovery replay from a persisted row).
        actor.ingest_event(&started(&r100), &empty);
        actor.ingest_event(
            &SagaChoreographyEvent::StepFailed {
                context: r100.next_step_unchecked("a"),
                participant_id: "pa".into(),
                error_code: None,
                error: "step failed".into(),
                requires_compensation: false,
            },
            &empty,
        );
        let _ = gate.raise(&r100, RunPhase::Failed);
        // Run 2 (t=200) is Active in AdmissionIndex; StepCompleted(200) produces SagaCompleted held pre-activation.
        actor.ingest_event(&started(&r200), &empty);
        actor.ingest_event(&completed(&r200, "a", 2, false), &empty);
        assert_eq!(gate.phase(&r200), Some(RunPhase::Active));
        // saga_id = 2 completes and evicts saga_id = 1 from resolver states (retention = 1).
        actor.ingest_event(&started(&s2), &empty);
        actor.ingest_event(&completed(&s2, "a", 3, false), &empty);
        // Late compensable StepCompleted for Run 1 escalates Run 1 to Quarantined
        // while Run 2 is still non-quarantined in AdmissionIndex.
        actor.ingest_event(&completed(&r100, "a", 4, true), &empty);
        assert_eq!(gate.phase(&r100), Some(RunPhase::Quarantined));
        assert_ne!(gate.phase(&r200), Some(RunPhase::Quarantined));

        // Register waiter for Run 2, then activate recovery.
        let w2 = register_run_waiter(&bus, &r200);
        let sig = super::super::resolver_actor::ActivationSignal::new();
        let ack = Arc::new(super::super::resolver_actor::ActivationAck(Arc::clone(
            &sig,
        )));
        actor
            .handle_tell(super::super::resolver_actor::TerminalResolverTell::ActivateRecovery(ack));
        assert!(sig.wait());

        let reply = w2
            .recv_timeout(Duration::from_secs(1))
            .expect("Run 2 waiter must resolve with Quarantined instead of starving")
            .unwrap();
        assert!(
            matches!(
                reply,
                Ok(crate::SagaTerminalReply {
                    outcome: SagaTerminalOutcome::Quarantined { .. },
                    ..
                })
            ),
            "expected Run 2 waiter to receive Quarantined, got {reply:?}"
        );
        let events = seen.lock().unwrap();
        assert!(
            events.iter().any(|e| matches!(
                e,
                SagaChoreographyEvent::SagaQuarantined { context, .. }
                    if context.saga_id == r200.saga_id && context.saga_started_at_millis == 200
            )),
            "must broadcast SagaQuarantined(1, 200), saw: {events:?}"
        );
        assert!(
            !events.iter().any(|e| matches!(
                e,
                SagaChoreographyEvent::SagaCompleted { context, .. }
                    if context.saga_id == r200.saga_id && context.saga_started_at_millis == 200
            )),
            "must not broadcast SagaCompleted(1, 200), saw: {events:?}"
        );
    }

    #[test]
    fn round10_p1_2a_evicted_saga_delivery_quarantine_reloads_and_quarantines_successor() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_admission_capacity(2)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let _sa = bus
            .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        let _sink_sub = bus
            .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
            "r10-p1-2a",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
            .unwrap();

        let r100 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let w100 = register_run_waiter(&bus, &r100);
        bus.publish_strict(started(&r100)).unwrap();
        bus.publish_strict(completed(&r100, "a", 1, false)).unwrap();
        assert!(w100.recv_timeout(Duration::from_secs(3)).unwrap().is_ok());

        let r200 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 200);
        let w200 = register_run_waiter(&bus, &r200);
        bus.publish_strict(started(&r200)).unwrap();
        bus.publish_strict(completed(&r200, "a", 2, false)).unwrap();
        assert!(w200.recv_timeout(Duration::from_secs(3)).unwrap().is_ok());

        // Evict saga_id = 1 using saga_id = 2 and saga_id = 3.
        for (id, ts) in [(2u64, 300u64), (3u64, 400u64)] {
            let ctx = r5_ctx(R5SingleStep::saga_type(), id, "a", ts);
            let w = register_run_waiter(&bus, &ctx);
            bus.publish_strict(started(&ctx)).unwrap();
            bus.publish_strict(completed(&ctx, "a", id + 10, false))
                .unwrap();
            assert!(w.recv_timeout(Duration::from_secs(3)).unwrap().is_ok());
        }

        let gate = bus.gate(R5SingleStep::saga_type()).unwrap();
        assert!(
            !gate.index().contains(r100.saga_id),
            "saga_id = 1 must be evicted before fence_delivery"
        );
        seen.lock().unwrap().clear();

        let _ = bus.fence_delivery(&r100, "delivery uncertainty on evicted run".into());

        assert_eq!(
            gate.phase(&r200),
            Some(RunPhase::Quarantined),
            "fence_delivery on evicted Run 1 must reload and quarantine successor Run 2"
        );
        assert!(
            seen.lock().unwrap().iter().any(|e| matches!(
                e,
                SagaChoreographyEvent::SagaQuarantined { context, .. }
                    if context.saga_id == r200.saga_id && context.saga_started_at_millis == 200
            )),
            "must broadcast SagaQuarantined for evicted successor Run 2"
        );
    }

    #[test]
    fn round10_p1_2b_evicted_saga_raise_marks_incomplete_so_older_failed_late_effect_escalates() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_admission_capacity(2)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let _sa = bus
            .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
            .unwrap();
        bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
            "r10-p1-2b",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
            .unwrap();

        let r100 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let w100 = register_run_waiter(&bus, &r100);
        bus.publish_strict(started(&r100)).unwrap();
        bus.publish_strict(SagaChoreographyEvent::StepFailed {
            context: r100.next_step_unchecked("a"),
            participant_id: "pa".into(),
            error_code: None,
            error: "failed".into(),
            requires_compensation: false,
        })
        .unwrap();
        assert!(matches!(
            w100.recv_timeout(Duration::from_secs(3)).unwrap().unwrap(),
            Ok(crate::SagaTerminalReply {
                outcome: SagaTerminalOutcome::Failed { .. },
                ..
            })
        ));

        let r200 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 200);
        let w200 = register_run_waiter(&bus, &r200);
        bus.publish_strict(started(&r200)).unwrap();
        bus.publish_strict(completed(&r200, "a", 2, false)).unwrap();
        assert!(matches!(
            w200.recv_timeout(Duration::from_secs(3)).unwrap().unwrap(),
            Ok(crate::SagaTerminalReply {
                outcome: SagaTerminalOutcome::Completed { .. },
                ..
            })
        ));

        // Evict saga_id = 1 using saga_id = 2 and saga_id = 3.
        for (id, ts) in [(2u64, 300u64), (3u64, 400u64)] {
            let ctx = r5_ctx(R5SingleStep::saga_type(), id, "a", ts);
            let w = register_run_waiter(&bus, &ctx);
            bus.publish_strict(started(&ctx)).unwrap();
            bus.publish_strict(completed(&ctx, "a", id + 10, false))
                .unwrap();
            assert!(w.recv_timeout(Duration::from_secs(3)).unwrap().is_ok());
        }

        let gate = bus.gate(R5SingleStep::saga_type()).unwrap();
        assert!(
            !gate.index().contains(r100.saga_id),
            "saga_id = 1 must be evicted before gate.raise"
        );

        let _ = gate.raise(&r200, RunPhase::Quarantined);
        let late = completed(&r100, "a", 99, true);
        assert_eq!(
            gate.fence(&late),
            Fence::Escalate,
            "raising an evicted saga_id must mark it incomplete so late compensable effects on older failed runs escalate"
        );
    }

    #[test]
    fn round10_p2_1_escalate_late_effect_observe_failure_falls_back_to_raise_durable_quarantine() {
        struct FailReadAfterEscalationJournal {
            inner: Arc<InMemoryTerminalResolverJournal>,
            fail_reads: AtomicBool,
            gate: Mutex<Option<(Arc<ResolverGate>, SagaId)>>,
        }
        impl TerminalResolverJournal for FailReadAfterEscalationJournal {
            fn max_run_start_millis(&self) -> Result<u64, TerminalResolverJournalError> {
                self.inner.max_run_start_millis()
            }
            fn append(
                &self,
                event: SagaChoreographyEvent,
            ) -> Result<u64, TerminalResolverJournalError> {
                self.inner.append(event)
            }
            fn append_batch(
                &self,
                events: &[SagaChoreographyEvent],
            ) -> Result<Vec<u64>, TerminalResolverJournalError> {
                let seqs = self.inner.append_batch(events)?;
                if events
                    .iter()
                    .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. }))
                    && let Some((gate, saga_id)) = self.gate.lock().unwrap().take()
                {
                    if let Some(entry) = gate.index().ids.get_mut(&saga_id) {
                        entry.incomplete = true;
                    }
                    self.fail_reads.store(true, Ordering::Release);
                }
                Ok(seqs)
            }
            fn read_all(
                &self,
            ) -> Result<Vec<crate::TerminalResolverJournalEntry>, TerminalResolverJournalError>
            {
                self.inner.read_all()
            }
            fn read_saga_for_type_bounded(
                &self,
                saga_type: &str,
                saga_id: SagaId,
                max_entries: usize,
            ) -> Result<Vec<crate::TerminalResolverJournalEntry>, TerminalResolverJournalError>
            {
                if self.fail_reads.load(Ordering::Acquire) {
                    return Err(TerminalResolverJournalError::Storage(
                        "simulated read failure".into(),
                    ));
                }
                self.inner
                    .read_saga_for_type_bounded(saga_type, saga_id, max_entries)
            }
            fn visit_unresolved_runs_for_saga_type(
                &self,
                saga_type: &str,
                visitor: &mut dyn FnMut(
                    &crate::TerminalResolverJournalEntry,
                )
                    -> Result<(), TerminalResolverJournalError>,
            ) -> Result<(), TerminalResolverJournalError> {
                self.inner
                    .visit_unresolved_runs_for_saga_type(saga_type, visitor)
            }
            fn compact_terminal_detail(
                &self,
                batch_limit: usize,
            ) -> Result<usize, TerminalResolverJournalError> {
                self.inner.compact_terminal_detail(batch_limit)
            }
            fn prune_resolved_before(
                &self,
                cutoff_millis: u64,
                batch_limit: usize,
            ) -> Result<usize, TerminalResolverJournalError> {
                self.inner.prune_resolved_before(cutoff_millis, batch_limit)
            }
        }

        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let inner_journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let journal = Arc::new(FailReadAfterEscalationJournal {
            inner: Arc::clone(&inner_journal),
            fail_reads: AtomicBool::new(false),
            gate: Mutex::new(None),
        });
        let admission = AdmissionIndex::durable(AdmissionLimits::with_capacity(16));
        let quarantine_ledger = Arc::clone(&admission.quarantine_ledger);
        let gate = Arc::new(ResolverGate {
            saga_type: R5SingleStep::saga_type().into(),
            journal: Some(journal.clone()),
            mailbox_capacity: 64,
            limits: AdmissionLimits::with_capacity(16),
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger,
            admission: Mutex::new(admission),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(R5SingleStep::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("r10-p2-1"),
            saga_type: R5SingleStep::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };

        let r1 = r5_ctx(R5SingleStep::saga_type(), 9401, "a", 1_000);
        let empty = HashSet::new();
        actor.ingest_event(&started(&r1), &empty);
        actor.ingest_event(
            &SagaChoreographyEvent::StepFailed {
                context: r1.next_step_unchecked("a"),
                participant_id: "pa".into(),
                error_code: None,
                error: "failed".into(),
                requires_compensation: false,
            },
            &empty,
        );
        assert_eq!(gate.phase(&r1), Some(RunPhase::Failed));

        *journal.gate.lock().unwrap() = Some((Arc::clone(&gate), r1.saga_id));
        actor.ingest_event(&completed(&r1, "a", 2, true), &empty);

        assert!(
            gate.is_quarantined(&r1),
            "gate.is_quarantined must be true after append_batch persisted SagaQuarantined even when observe reload failed"
        );
        assert!(
            gate.quarantine_durable(&r1),
            "gate.quarantine_durable must be true after append_batch persisted SagaQuarantined even when observe reload failed"
        );
    }

    struct Round11FailReadAfterBatchJournal {
        inner: Arc<InMemoryTerminalResolverJournal>,
        fail_reads: AtomicBool,
        trigger_once: Mutex<Option<(Arc<ResolverGate>, SagaId)>>,
    }

    impl TerminalResolverJournal for Round11FailReadAfterBatchJournal {
        fn max_run_start_millis(&self) -> Result<u64, TerminalResolverJournalError> {
            self.inner.max_run_start_millis()
        }
        fn append(
            &self,
            event: SagaChoreographyEvent,
        ) -> Result<u64, TerminalResolverJournalError> {
            self.inner.append(event)
        }
        fn append_batch(
            &self,
            events: &[SagaChoreographyEvent],
        ) -> Result<Vec<u64>, TerminalResolverJournalError> {
            let seqs = self.inner.append_batch(events)?;
            if events
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. }))
                && let Some((gate, saga_id)) = self.trigger_once.lock().unwrap().take()
            {
                if let Some(entry) = gate.index().ids.get_mut(&saga_id) {
                    entry.incomplete = true;
                }
                self.fail_reads.store(true, Ordering::Release);
            }
            Ok(seqs)
        }
        fn read_all(
            &self,
        ) -> Result<Vec<crate::TerminalResolverJournalEntry>, TerminalResolverJournalError>
        {
            self.inner.read_all()
        }
        fn read_saga_for_type_bounded(
            &self,
            saga_type: &str,
            saga_id: SagaId,
            max_entries: usize,
        ) -> Result<Vec<crate::TerminalResolverJournalEntry>, TerminalResolverJournalError>
        {
            if self.fail_reads.load(Ordering::Acquire) {
                return Err(TerminalResolverJournalError::Storage(
                    "simulated read failure after append_batch".into(),
                ));
            }
            self.inner
                .read_saga_for_type_bounded(saga_type, saga_id, max_entries)
        }
        fn visit_unresolved_runs_for_saga_type(
            &self,
            saga_type: &str,
            visitor: &mut dyn FnMut(
                &crate::TerminalResolverJournalEntry,
            ) -> Result<(), TerminalResolverJournalError>,
        ) -> Result<(), TerminalResolverJournalError> {
            self.inner
                .visit_unresolved_runs_for_saga_type(saga_type, visitor)
        }
        fn compact_terminal_detail(
            &self,
            batch_limit: usize,
        ) -> Result<usize, TerminalResolverJournalError> {
            self.inner.compact_terminal_detail(batch_limit)
        }
        fn prune_resolved_before(
            &self,
            cutoff_millis: u64,
            batch_limit: usize,
        ) -> Result<usize, TerminalResolverJournalError> {
            self.inner.prune_resolved_before(cutoff_millis, batch_limit)
        }
    }

    fn round11_actor_with_journal_and_policy(
        bus: &SagaChoreographyBus,
        journal: Arc<dyn TerminalResolverJournal>,
        limits: AdmissionLimits,
        saga_type: &'static str,
        policy: TerminalPolicy,
        responder: &str,
    ) -> (Arc<ResolverGate>, TerminalResolverActor) {
        let admission = AdmissionIndex::durable(limits);
        let quarantine_ledger = Arc::clone(&admission.quarantine_ledger);
        let gate = Arc::new(ResolverGate {
            saga_type: saga_type.into(),
            journal: Some(journal),
            mailbox_capacity: 64,
            limits,
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger,
            admission: Mutex::new(admission),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(policy),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from(responder),
            saga_type: saga_type.into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };
        (gate, actor)
    }

    fn round11_actor_with_journal(
        bus: &SagaChoreographyBus,
        journal: Arc<dyn TerminalResolverJournal>,
        limits: AdmissionLimits,
        responder: &str,
    ) -> (Arc<ResolverGate>, TerminalResolverActor) {
        round11_actor_with_journal_and_policy(
            bus,
            journal,
            limits,
            R5SingleStep::saga_type(),
            R5SingleStep::effective_terminal_policy(),
            responder,
        )
    }

    #[test]
    fn round11_p1_ingest_event_persisted_same_run_quarantine_survives_observe_failure() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<W3Chain>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        let _sink_sub = bus
            .subscribe_checked_fn(W3Chain::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        let inner_journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let journal = Arc::new(Round11FailReadAfterBatchJournal {
            inner: Arc::clone(&inner_journal),
            fail_reads: AtomicBool::new(false),
            trigger_once: Mutex::new(None),
        });
        let (gate, mut actor) = round11_actor_with_journal_and_policy(
            &bus,
            journal.clone(),
            AdmissionLimits::with_capacity(16),
            W3Chain::saga_type(),
            W3Chain::effective_terminal_policy(),
            "r11-p1-same-run",
        );

        let r1 = ctx(9501, "a", 1_000);
        let empty = HashSet::new();
        actor.ingest_event(&started(&r1), &empty);
        actor.ingest_event(&completed(&r1, "a", 1, true), &empty);
        actor.ingest_event(
            &SagaChoreographyEvent::StepFailed {
                context: r1.next_step_unchecked("b"),
                participant_id: "pb".into(),
                error_code: None,
                error: "step b failed".into(),
                requires_compensation: false,
            },
            &empty,
        );
        assert_eq!(gate.phase(&r1), Some(RunPhase::Active));
        seen.lock().unwrap().clear();

        *journal.trigger_once.lock().unwrap() = Some((Arc::clone(&gate), r1.saga_id));
        actor.ingest_event(
            &SagaChoreographyEvent::CompensationFailed {
                context: r1.next_step_unchecked("a"),
                participant_id: "pa".into(),
                error: "comp boom".into(),
                is_ambiguous: false,
            },
            &empty,
        );

        let journal_quarantines: Vec<_> = inner_journal
            .read_all()
            .unwrap()
            .into_iter()
            .filter_map(|e| match e.event {
                SagaChoreographyEvent::SagaQuarantined { reason, .. } => Some(reason),
                _ => None,
            })
            .collect();
        assert_eq!(
            journal_quarantines.len(),
            1,
            "must not append a spurious capacity-quarantine duplicate: {journal_quarantines:?}"
        );
        assert!(
            journal.trigger_once.lock().unwrap().is_none(),
            "append_batch hook must have fired on CompensationFailed"
        );
        assert!(
            journal_quarantines[0].contains("comp boom"),
            "journal quarantine must keep the real reason, got: {}",
            journal_quarantines[0]
        );
        let broadcast_quarantines: Vec<_> = seen
            .lock()
            .unwrap()
            .iter()
            .filter_map(|e| match e {
                SagaChoreographyEvent::SagaQuarantined { reason, .. } => Some(reason.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(
            broadcast_quarantines.len(),
            1,
            "must broadcast the real SagaQuarantined exactly once: {broadcast_quarantines:?}"
        );
        assert!(
            gate.is_quarantined(&r1),
            "same-run quarantine must be raised in gate"
        );
        assert!(
            gate.quarantine_durable(&r1),
            "same-run quarantine must be marked durable in gate"
        );
    }

    #[test]
    fn round11_p1_incoming_quarantine_observe_failure_still_publishes_cross_run_quarantine() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let inner_journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let journal = Arc::new(Round11FailReadAfterBatchJournal {
            inner: Arc::clone(&inner_journal),
            fail_reads: AtomicBool::new(false),
            trigger_once: Mutex::new(None),
        });
        let (gate, mut actor) = round11_actor_with_journal(
            &bus,
            journal.clone(),
            AdmissionLimits::with_capacity(16),
            "r11-p1-cross-run",
        );

        let r100 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r200 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 200);
        let w100 = register_run_waiter(&bus, &r100);
        let empty = HashSet::new();
        actor.ingest_event(&started(&r100), &empty);

        *journal.trigger_once.lock().unwrap() = Some((Arc::clone(&gate), r100.saga_id));
        actor.ingest_event(
            &SagaChoreographyEvent::SagaQuarantined {
                context: r200.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                reason: "external quarantine on newer run".into(),
                step: "a".into(),
                participant_id: "pa".into(),
            },
            &empty,
        );

        assert!(
            gate.is_quarantined(&r200),
            "incoming SagaQuarantined(1, 200) must be raised in gate"
        );
        assert!(
            gate.quarantine_durable(&r200),
            "incoming SagaQuarantined(1, 200) must be durable in gate"
        );
        assert!(
            gate.is_quarantined(&r100),
            "cross-run fenced SagaQuarantined(1, 100) must be raised in gate"
        );
        assert!(
            gate.quarantine_durable(&r100),
            "cross-run fenced SagaQuarantined(1, 100) must be durable in gate"
        );
        let reply = w100
            .recv_timeout(Duration::from_secs(3))
            .expect("(1, 100) waiter must resolve and not hang")
            .unwrap();
        assert!(
            matches!(
                reply,
                Ok(crate::SagaTerminalReply {
                    outcome: SagaTerminalOutcome::Quarantined { .. },
                    ..
                })
            ),
            "expected Quarantined reply for (1, 100), got {reply:?}"
        );
        let capacity_quarantines: Vec<_> = inner_journal
            .read_all()
            .unwrap()
            .into_iter()
            .filter_map(|e| match e.event {
                SagaChoreographyEvent::SagaQuarantined { reason, .. }
                    if reason.contains("admission evidence capacity unavailable") =>
                {
                    Some(reason)
                }
                _ => None,
            })
            .collect();
        assert!(
            capacity_quarantines.is_empty(),
            "must not append a spurious capacity-quarantine: {capacity_quarantines:?}"
        );
    }

    #[test]
    fn round11_p1_completing_step_releases_fingerprints_before_observe_event() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let inner_journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let (gate, mut actor) = round11_actor_with_journal(
            &bus,
            inner_journal.clone(),
            AdmissionLimits {
                max_ids: 16,
                max_fingerprints: 1,
            },
            "r11-p1-release-fp",
        );

        let r1 = r5_ctx(R5SingleStep::saga_type(), 9502, "a", 1_000);
        let r2 = r5_ctx(R5SingleStep::saga_type(), 9503, "a", 1_000);
        let empty = HashSet::new();
        actor.ingest_event(&started(&r1), &empty);

        let gate_hook = Arc::clone(&gate);
        let r2_hook = r2.clone();
        crate::bus::resolver_actor::with_post_resolver_ingest_hook(
            move || {
                // Fill the sole fingerprint slot on another active run after
                // `can_observe_event(r1)` returned `Fits` but before `observe(r1)`.
                assert!(gate_hook.observe(&started(&r2_hook)));
                assert!(gate_hook.observe(&completed(&r2_hook, "a", 2, true)));
            },
            || {
                actor.ingest_event(&completed(&r1, "a", 1, true), &empty);
            },
        );

        assert_eq!(
            gate.phase(&r1),
            Some(RunPhase::Completed),
            "completing step must observe SagaCompleted before StepCompleted so r1 completes cleanly"
        );
        assert!(
            !gate.is_quarantined(&r1),
            "healthy completion must not be spuriously quarantined"
        );
        let journal_events = inner_journal.read_all().unwrap();
        assert!(
            journal_events.iter().any(|e| matches!(
                &e.event,
                SagaChoreographyEvent::SagaCompleted { context, .. }
                    if context.saga_id == r1.saga_id
            )),
            "journal must contain SagaCompleted for r1"
        );
        assert!(
            !journal_events.iter().any(|e| matches!(
                &e.event,
                SagaChoreographyEvent::SagaQuarantined { context, .. }
                    if context.saga_id == r1.saga_id
            )),
            "journal must not contain a spurious SagaQuarantined for r1"
        );
    }

    #[test]
    fn round11_p2_publish_terminal_events_observe_failure_falls_back_to_raise_durable_quarantine() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let inner_journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let (gate, mut actor) = round11_actor_with_journal(
            &bus,
            inner_journal.clone(),
            AdmissionLimits::with_capacity(2),
            "r11-p2-publish-fallback",
        );

        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 1_000);
        let r2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 1_000);
        let r3 = r5_ctx(R5SingleStep::saga_type(), 3, "a", 1_000);
        assert!(gate.raise_quarantined_if_unquarantined(&r1));
        assert!(gate.raise_quarantined_if_unquarantined(&r2));

        let empty = HashSet::new();
        actor.ingest_event(&completed(&r3, "a", 3, false), &empty);

        assert!(
            inner_journal.read_all().unwrap().iter().any(|e| matches!(
                &e.event,
                SagaChoreographyEvent::SagaQuarantined { context, .. }
                    if context.saga_id == r3.saga_id
            )),
            "capacity quarantine for id=3 must be persisted to the journal"
        );
        assert!(
            gate.is_quarantined(&r3),
            "publish_terminal_events_inner must fall back to raise_durable_quarantine when gate.observe fails after append_batch"
        );
    }

    struct Round12ToggleFailJournal {
        inner: InMemoryTerminalResolverJournal,
        fail_appends: AtomicBool,
    }

    impl TerminalResolverJournal for Round12ToggleFailJournal {
        fn max_run_start_millis(&self) -> Result<u64, TerminalResolverJournalError> {
            self.inner.max_run_start_millis()
        }

        fn append(
            &self,
            event: SagaChoreographyEvent,
        ) -> Result<u64, TerminalResolverJournalError> {
            if self.fail_appends.load(Ordering::SeqCst) {
                return Err(TerminalResolverJournalError::Storage(
                    "simulated append failure".into(),
                ));
            }
            self.inner.append(event)
        }

        fn append_batch(
            &self,
            events: &[SagaChoreographyEvent],
        ) -> Result<Vec<u64>, TerminalResolverJournalError> {
            if self.fail_appends.load(Ordering::SeqCst) {
                return Err(TerminalResolverJournalError::Storage(
                    "simulated append_batch failure".into(),
                ));
            }
            self.inner.append_batch(events)
        }

        fn read_all(
            &self,
        ) -> Result<Vec<crate::TerminalResolverJournalEntry>, TerminalResolverJournalError>
        {
            self.inner.read_all()
        }

        fn read_saga_for_type_bounded(
            &self,
            saga_type: &str,
            saga_id: SagaId,
            max_entries: usize,
        ) -> Result<Vec<crate::TerminalResolverJournalEntry>, TerminalResolverJournalError>
        {
            self.inner
                .read_saga_for_type_bounded(saga_type, saga_id, max_entries)
        }

        fn visit_unresolved_runs_for_saga_type(
            &self,
            saga_type: &str,
            visitor: &mut dyn FnMut(
                &crate::TerminalResolverJournalEntry,
            ) -> Result<(), TerminalResolverJournalError>,
        ) -> Result<(), TerminalResolverJournalError> {
            self.inner
                .visit_unresolved_runs_for_saga_type(saga_type, visitor)
        }

        fn compact_terminal_detail(
            &self,
            batch_limit: usize,
        ) -> Result<usize, TerminalResolverJournalError> {
            self.inner.compact_terminal_detail(batch_limit)
        }

        fn prune_resolved_before(
            &self,
            cutoff_millis: u64,
            batch_limit: usize,
        ) -> Result<usize, TerminalResolverJournalError> {
            self.inner.prune_resolved_before(cutoff_millis, batch_limit)
        }
    }

    #[test]
    fn round12_p1_4_eviction_between_observe_completed_and_observe_event_does_not_quarantine() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        let _sink_sub = bus
            .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        let inner_journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let (gate, mut actor) = round11_actor_with_journal(
            &bus,
            inner_journal.clone(),
            AdmissionLimits::with_capacity(1),
            "r12-p1-4-evict",
        );

        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 1_000);
        let r2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 2_000);
        let empty = HashSet::new();
        actor.ingest_event(&started(&r1), &empty);
        assert_eq!(gate.phase(&r1), Some(RunPhase::Active));
        seen.lock().unwrap().clear();

        let gate_hook = Arc::clone(&gate);
        let r1_hook = r1.clone();
        let r2_hook = r2.clone();
        crate::bus::resolver_actor::with_post_release_observe_hook(
            move || {
                // Concurrent admit_start at max_ids=1 evicts newly-completed r1
                // and fills the sole resident slot with active r2.
                assert!(gate_hook.observe(&started(&r2_hook)));
                assert_eq!(gate_hook.phase(&r1_hook), None);
                assert_eq!(gate_hook.phase(&r2_hook), Some(RunPhase::Active));
            },
            || {
                actor.ingest_event(&completed(&r1, "a", 1, true), &empty);
            },
        );

        assert!(
            !gate.is_quarantined(&r1),
            "healthy completed saga r1 must not be spuriously quarantined after eviction"
        );
        let journal_events = inner_journal.read_all().unwrap();
        assert!(
            journal_events.iter().any(|e| matches!(
                &e.event,
                SagaChoreographyEvent::SagaCompleted { context, .. }
                    if context.saga_id == r1.saga_id
            )),
            "journal must contain SagaCompleted for r1"
        );
        assert!(
            !journal_events.iter().any(|e| matches!(
                &e.event,
                SagaChoreographyEvent::SagaQuarantined { context, .. }
                    if context.saga_id == r1.saga_id
            )),
            "journal must not contain spurious SagaQuarantined for r1"
        );
        assert!(
            seen.lock().unwrap().iter().any(|e| matches!(
                e,
                SagaChoreographyEvent::SagaCompleted { context, .. }
                    if context.saga_id == r1.saga_id
            )),
            "SagaCompleted for r1 must be broadcast"
        );
        assert!(
            !seen.lock().unwrap().iter().any(|e| matches!(
                e,
                SagaChoreographyEvent::SagaQuarantined { context, .. }
                    if context.saga_id == r1.saga_id
            )),
            "must not broadcast spurious SagaQuarantined for r1"
        );
    }

    #[test]
    fn round12_p1_5_durable_capacity_quarantine_persisted_does_not_latch_overflowed() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let journal = Arc::new(Round12ToggleFailJournal {
            inner: InMemoryTerminalResolverJournal::default(),
            fail_appends: AtomicBool::new(false),
        });
        let (gate, mut actor) = round11_actor_with_journal(
            &bus,
            journal.clone(),
            AdmissionLimits::with_capacity(2),
            "r12-p1-5-no-overflow",
        );

        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 1_000);
        let r2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 1_000);
        let r3 = r5_ctx(R5SingleStep::saga_type(), 3, "a", 1_000);
        let r4 = r5_ctx(R5SingleStep::saga_type(), 4, "a", 1_000);
        assert!(gate.raise_quarantined_if_unquarantined(&r1));
        assert!(gate.raise_quarantined_if_unquarantined(&r2));

        let empty = HashSet::new();
        actor.ingest_event(&completed(&r3, "a", 3, false), &empty);

        assert!(
            journal.inner.read_all().unwrap().iter().any(|e| matches!(
                &e.event,
                SagaChoreographyEvent::SagaQuarantined { context, .. }
                    if context.saga_id == r3.saga_id
            )),
            "capacity quarantine for r3 must be persisted to the journal"
        );
        assert!(
            gate.is_quarantined(&r3),
            "r3 must remain quarantined in mirror"
        );
        assert!(
            !gate.index().is_overflowed(),
            "persisting durable capacity quarantine must not latch overflowed=true"
        );

        // Flush r1/r2 pending fences, evict all three reconciled quarantines,
        // and confirm a brand new saga r4 is admitted cleanly.
        actor.retry_pending_fences();
        assert!(gate.evict_reconciled_quarantine(r1.saga_id, r1.saga_started_at_millis));
        assert!(gate.evict_reconciled_quarantine(r2.saga_id, r2.saga_started_at_millis));
        assert!(gate.evict_reconciled_quarantine(r3.saga_id, r3.saga_started_at_millis));
        assert!(
            gate.admit_start(&started(&r4), &r4, 1).is_ok(),
            "new saga r4 must admit cleanly after pending fences flush and quarantines evict"
        );
    }

    #[test]
    fn round12_p1_5_durable_capacity_quarantine_append_failure_still_latches_overflowed() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let journal = Arc::new(Round12ToggleFailJournal {
            inner: InMemoryTerminalResolverJournal::default(),
            fail_appends: AtomicBool::new(false),
        });
        let (gate, mut actor) = round11_actor_with_journal(
            &bus,
            journal.clone(),
            AdmissionLimits::with_capacity(2),
            "r12-p1-5-overflow-on-err",
        );

        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 1_000);
        let r2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 1_000);
        let r3 = r5_ctx(R5SingleStep::saga_type(), 3, "a", 1_000);
        assert!(gate.raise_quarantined_if_unquarantined(&r1));
        assert!(gate.raise_quarantined_if_unquarantined(&r2));

        journal.fail_appends.store(true, Ordering::SeqCst);
        let empty = HashSet::new();
        actor.ingest_event(&completed(&r3, "a", 3, false), &empty);

        assert!(
            gate.index().is_overflowed(),
            "genuine journal append_batch failure while ledger pending set is full must still latch overflowed=true"
        );
    }

    #[test]
    fn round12_p1_5_publish_batch_with_completed_and_quarantined_does_not_overflow_or_duplicate() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let journal = Arc::new(Round12ToggleFailJournal {
            inner: InMemoryTerminalResolverJournal::default(),
            fail_appends: AtomicBool::new(false),
        });
        let (gate, mut actor) = round11_actor_with_journal(
            &bus,
            journal.clone(),
            AdmissionLimits::with_capacity(2),
            "r12-p1-5-suppressed-batch",
        );

        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 1_000);
        let r2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 1_000);
        let r3 = r5_ctx(R5SingleStep::saga_type(), 3, "a", 1_000);
        assert!(gate.raise_quarantined_if_unquarantined(&r1));
        assert!(gate.raise_quarantined_if_unquarantined(&r2));

        actor.publish_terminal_events(vec![
            SagaChoreographyEvent::SagaCompleted {
                context: r3.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            },
            SagaChoreographyEvent::SagaQuarantined {
                context: r3.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                reason: "r3 quarantined".into(),
                step: "a".into(),
                participant_id: "pa".into(),
            },
        ]);

        assert!(
            !gate.index().is_overflowed(),
            "persisted quarantine in same batch as suppressed SagaCompleted must not latch overflowed=true"
        );
        let r3_quarantines = journal
            .inner
            .read_all()
            .unwrap()
            .into_iter()
            .filter(|e| {
                matches!(
                    &e.event,
                    SagaChoreographyEvent::SagaQuarantined { context, .. }
                        if context.saga_id == r3.saga_id
                )
            })
            .count();
        assert_eq!(
            r3_quarantines, 1,
            "must not append a duplicate fence for r3 when append_batch already persisted SagaQuarantined(r3)"
        );
    }

    struct Round13ToggleFailReadJournal {
        inner: InMemoryTerminalResolverJournal,
        fail_reads: AtomicBool,
    }

    impl TerminalResolverJournal for Round13ToggleFailReadJournal {
        delegate_journal!(inner: max_run_start_millis, append, read_all, visit_unresolved_runs_for_saga_type, maintenance);

        fn append_batch(
            &self,
            events: &[SagaChoreographyEvent],
        ) -> Result<Vec<u64>, TerminalResolverJournalError> {
            self.inner.append_batch(events)
        }

        fn read_saga_for_type_bounded(
            &self,
            saga_type: &str,
            saga_id: SagaId,
            max_entries: usize,
        ) -> Result<Vec<crate::TerminalResolverJournalEntry>, TerminalResolverJournalError>
        {
            if self.fail_reads.load(Ordering::SeqCst) {
                return Err(TerminalResolverJournalError::Storage(
                    "simulated read_saga_for_type_bounded failure".into(),
                ));
            }
            self.inner
                .read_saga_for_type_bounded(saga_type, saga_id, max_entries)
        }
    }

    #[test]
    fn round13_p1_ephemeral_overflow_quarantine_mirrors_and_suppresses_completed_without_duplicate_fence()
     {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        let _sink_sub = bus
            .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();

        let limits = AdmissionLimits::with_capacity(1);
        let admission = AdmissionIndex::ephemeral(limits);
        let quarantine_ledger = Arc::clone(&admission.quarantine_ledger);
        let gate = Arc::new(ResolverGate {
            saga_type: R5SingleStep::saga_type().into(),
            journal: None,
            mailbox_capacity: 64,
            limits,
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger,
            admission: Mutex::new(admission),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(R5SingleStep::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("r13-p1-ephemeral-overflow"),
            saga_type: R5SingleStep::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };

        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 200);
        assert!(gate.observe(&started(&r1)));
        assert_eq!(gate.phase(&r1), Some(RunPhase::Active));

        let w2 = register_run_waiter(&bus, &r2);
        actor.publish_terminal_events(vec![
            SagaChoreographyEvent::SagaCompleted {
                context: r2.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            },
            SagaChoreographyEvent::SagaQuarantined {
                context: r2.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                reason: "real quarantine reason".into(),
                step: "a".into(),
                participant_id: "pa".into(),
            },
        ]);

        assert!(
            gate.is_quarantined(&r2),
            "overflowed ephemeral quarantine for (2, 200) must be mirrored"
        );
        let reply = w2
            .recv_timeout(Duration::from_secs(1))
            .expect("waiter for (2, 200) must resolve")
            .unwrap();
        assert!(
            matches!(
                &reply,
                Ok(crate::SagaTerminalReply {
                    outcome: SagaTerminalOutcome::Quarantined { reason, .. },
                    ..
                }) if reason.as_ref() == "real quarantine reason"
            ),
            "expected waiter for (2, 200) to resolve with real quarantine reason, got {reply:?}"
        );
        let events = seen.lock().unwrap();
        assert!(
            !events.iter().any(|e| matches!(
                e,
                SagaChoreographyEvent::SagaCompleted { context, .. }
                    if context.saga_id == r2.saga_id
                        && context.saga_started_at_millis == r2.saga_started_at_millis
            )),
            "SagaCompleted(2, 200) must be suppressed, saw: {events:?}"
        );
        let r2_quarantines: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                SagaChoreographyEvent::SagaQuarantined {
                    context, reason, ..
                } if context.saga_id == r2.saga_id
                    && context.saga_started_at_millis == r2.saga_started_at_millis =>
                {
                    Some(reason.as_ref())
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            r2_quarantines,
            vec!["real quarantine reason"],
            "must broadcast only the real SagaQuarantined(2, 200) without a duplicate generic fence"
        );
    }

    #[test]
    fn round13_p1_durable_pending_fence_saturation_still_mirrors_quarantine() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let (gate, _actor) = round11_actor_with_journal(
            &bus,
            journal,
            AdmissionLimits::with_capacity(2),
            "r13-p1-durable-sat",
        );

        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 100);
        let r3 = r5_ctx(R5SingleStep::saga_type(), 3, "a", 100);
        let r3_newer = r5_ctx(R5SingleStep::saga_type(), 3, "a", 200);
        let r4 = r5_ctx(R5SingleStep::saga_type(), 4, "a", 100);
        let r5 = r5_ctx(R5SingleStep::saga_type(), 5, "a", 100);

        assert!(gate.raise_quarantined_if_unquarantined(&r1));
        assert!(gate.raise_quarantined_if_unquarantined(&r2));

        let _ = gate.raise(&r3, RunPhase::Quarantined);
        assert!(
            gate.index().is_overflowed(),
            "raising r3 while ledger pending set is saturated must latch overflowed=true"
        );
        assert!(
            gate.is_quarantined(&r3),
            "overflowed durable quarantine via raise must still be mirrored"
        );
        assert!(
            gate.is_quarantined(&r3_newer),
            "newer run of overflowed quarantined saga r3 must also see quarantine mirror"
        );

        assert!(gate.raise_quarantined_if_unquarantined(&r4));
        assert!(
            gate.is_quarantined(&r4),
            "overflowed durable quarantine via raise_quarantined_if_unquarantined must still be mirrored"
        );

        let _ = gate.raise_with_successors_quarantined(&r5);
        assert!(
            gate.is_quarantined(&r5),
            "overflowed durable quarantine via raise_with_successors_quarantined must still be mirrored"
        );
    }

    #[test]
    fn round13_p2_duplicate_start_ensure_resident_error_preserves_live_active_waiter() {
        let journal = Arc::new(Round13ToggleFailReadJournal {
            inner: InMemoryTerminalResolverJournal::default(),
            fail_reads: AtomicBool::new(false),
        });
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_admission_capacity(2)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let _sa = bus
            .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
            .unwrap();
        bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
            "r13-p2-dup-start",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
            .unwrap();

        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r1_newer = r5_ctx(R5SingleStep::saga_type(), 1, "a", 200);
        let r2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 100);
        let w1 = register_run_waiter(&bus, &r1);
        let w2 = register_run_waiter(&bus, &r2);
        bus.publish_strict(started(&r1)).unwrap();
        bus.publish_strict(started(&r2)).unwrap();

        let gate = Arc::clone(&bus.read_state().runtimes[R5SingleStep::saga_type()].gate);
        assert_eq!(gate.phase(&r1), Some(RunPhase::Active));
        assert_eq!(gate.phase(&r2), Some(RunPhase::Active));

        // Mark id = 1 incomplete via an unrelated newer-timestamp pending fence
        // while (1, 100) remains resident and Active.
        assert!(gate.raise_quarantined_if_unquarantined(&r1_newer));
        assert_eq!(gate.phase(&r1), Some(RunPhase::Active));
        assert!(
            gate.index()
                .ids
                .get(&r1.saga_id)
                .is_some_and(|entry| entry.incomplete),
            "precondition: id 1 must be resident and incomplete"
        );

        journal.fail_reads.store(true, Ordering::SeqCst);
        let err = bus
            .publish_strict(started(&r1))
            .expect_err("duplicate start must fail closed when ensure_resident fails");
        assert!(
            matches!(err, SagaBusPublishError::AdmissionRejected { .. }),
            "expected AdmissionRejected, got {err:?}"
        );
        assert!(
            matches!(
                w1.recv_timeout(Duration::from_millis(200)),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            ),
            "live waiter for already-admitted active run (1, 100) must not be failed by duplicate start read error"
        );

        // Restore reads and complete r2 so capacity is available for id 1's
        // reload (r1 + r1_newer = 2 <= admission_capacity 2), then complete r1.
        journal.fail_reads.store(false, Ordering::SeqCst);
        bus.publish_strict(completed(&r2, "a", 2, false)).unwrap();
        assert!(
            w2.recv_timeout(Duration::from_secs(3))
                .expect("r2 waiter must complete")
                .is_ok()
        );
        bus.publish_strict(completed(&r1, "a", 1, false)).unwrap();
        let reply = w1
            .recv_timeout(Duration::from_secs(3))
            .expect("live waiter for (1, 100) must still complete normally")
            .unwrap();
        assert!(
            matches!(
                reply,
                Ok(crate::SagaTerminalReply {
                    outcome: SagaTerminalOutcome::Completed { .. },
                    ..
                })
            ),
            "expected Completed for (1, 100), got {reply:?}"
        );
    }

    #[test]
    fn round14_p1_already_persisted_unresident_quarantine_does_not_overflow_or_duplicate() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        let _sink_sub = bus
            .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();

        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let (gate, mut actor) = round11_actor_with_journal(
            &bus,
            Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>,
            AdmissionLimits::with_capacity(2),
            "r14-p1-already-persisted",
        );

        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 100);
        let r3 = r5_ctx(R5SingleStep::saga_type(), 3, "a", 100);
        assert!(gate.raise_quarantined_if_unquarantined(&r1));
        assert!(gate.raise_quarantined_if_unquarantined(&r2));
        // Simulate an already-persisted durable quarantine for r3 that could not
        // fit in resident ids or ledger pending set (mirror-only).
        gate.raise_durable_quarantine(&r3);
        assert!(
            !gate.index().is_overflowed(),
            "precondition: raise_durable_quarantine must not latch overflowed"
        );
        assert!(
            !gate.index().contains(r3.saga_id),
            "precondition: r3 must be unresident"
        );
        assert!(
            gate.is_quarantined(&r3),
            "precondition: r3 must be in quarantine_ledger"
        );

        let w3 = register_run_waiter(&bus, &r3);
        actor.publish_terminal_events_inner(
            vec![
                SagaChoreographyEvent::SagaCompleted {
                    context: r3.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                },
                SagaChoreographyEvent::SagaQuarantined {
                    context: r3.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                    reason: "real timeout reason".into(),
                    step: "a".into(),
                    participant_id: "pa".into(),
                },
            ],
            true,
            false,
        );

        assert!(
            !gate.index().is_overflowed(),
            "already-persisted unresident quarantine must not latch overflowed"
        );
        let journal_entries = journal.read_all().unwrap();
        let r3_journal_quarantines = journal_entries
            .iter()
            .filter(|entry| {
                matches!(
                    &entry.event,
                    SagaChoreographyEvent::SagaQuarantined { context, .. }
                        if context.saga_id == r3.saga_id
                            && context.saga_started_at_millis == r3.saga_started_at_millis
                )
            })
            .count();
        assert_eq!(
            r3_journal_quarantines, 0,
            "must not append duplicate generic SagaQuarantined row for already-persisted r3: {journal_entries:?}"
        );
        let reply = w3
            .recv_timeout(Duration::from_secs(1))
            .expect("waiter for r3 must resolve")
            .unwrap();
        assert!(
            matches!(
                &reply,
                Ok(crate::SagaTerminalReply {
                    outcome: SagaTerminalOutcome::Quarantined { reason, .. },
                    ..
                }) if reason.as_ref() == "real timeout reason"
            ),
            "expected waiter for r3 to resolve with real timeout reason, got {reply:?}"
        );
        let events = seen.lock().unwrap();
        let r3_quarantines: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                SagaChoreographyEvent::SagaQuarantined {
                    context, reason, ..
                } if context.saga_id == r3.saga_id
                    && context.saga_started_at_millis == r3.saga_started_at_millis =>
                {
                    Some(reason.as_ref())
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            r3_quarantines,
            vec!["real timeout reason"],
            "must broadcast only the real timeout reason without a duplicate generic fence"
        );
    }

    #[test]
    fn round14_p1_mirror_only_quarantine_does_not_re_synthesize_generic_fence() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        let _sink_sub = bus
            .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();

        let limits = AdmissionLimits::with_capacity(1);
        let admission = AdmissionIndex::ephemeral(limits);
        let quarantine_ledger = Arc::clone(&admission.quarantine_ledger);
        let gate = Arc::new(ResolverGate {
            saga_type: R5SingleStep::saga_type().into(),
            journal: None,
            mailbox_capacity: 64,
            limits,
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger,
            admission: Mutex::new(admission),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(R5SingleStep::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("r14-p1-mirror-only"),
            saga_type: R5SingleStep::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };

        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 200);
        assert!(gate.observe(&started(&r1)));
        assert!(gate.raise_quarantined_if_unquarantined(&r2));
        assert!(
            !gate.index().contains(r2.saga_id),
            "precondition: r2 must be mirror-only"
        );
        assert!(
            !gate.raise_quarantined_if_unquarantined(&r2),
            "mirror-only quarantined r2 must not be re-raised"
        );

        seen.lock().unwrap().clear();
        actor.publish_terminal_events(vec![SagaChoreographyEvent::SagaCompleted {
            context: r2.next_step_unchecked(TERMINAL_RESOLVER_STEP),
        }]);
        assert!(
            seen.lock().unwrap().is_empty(),
            "SagaCompleted(r2) must be suppressed without synthesizing a duplicate generic SagaQuarantined: {:?}",
            *seen.lock().unwrap()
        );
    }

    #[test]
    fn round14_p2_mirror_only_quarantine_classified_by_is_run_quarantined_and_has_older_quarantine()
    {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();

        let limits = AdmissionLimits::with_capacity(2);
        let admission = AdmissionIndex::ephemeral(limits);
        let quarantine_ledger = Arc::clone(&admission.quarantine_ledger);
        let gate = Arc::new(ResolverGate {
            saga_type: R5SingleStep::saga_type().into(),
            journal: None,
            mailbox_capacity: 64,
            limits,
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger,
            admission: Mutex::new(admission),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });

        let s100 = r5_ctx(R5SingleStep::saga_type(), 10, "a", 100);
        let s200 = r5_ctx(R5SingleStep::saga_type(), 10, "a", 200);
        let a100 = r5_ctx(R5SingleStep::saga_type(), 20, "a", 100);

        // (S, 200) Completed and (A, 100) Active fill the 2-slot ephemeral index.
        assert!(gate.observe(&started(&s200)));
        assert!(gate.observe(&SagaChoreographyEvent::SagaCompleted {
            context: s200.next_step_unchecked(TERMINAL_RESOLVER_STEP),
        }));
        assert!(gate.observe(&started(&a100)));
        assert_eq!(gate.phase(&s200), Some(RunPhase::Completed));
        assert_eq!(gate.phase(&a100), Some(RunPhase::Active));
        assert_eq!(
            gate.fence(&SagaChoreographyEvent::StepStarted {
                context: s200.clone(),
            }),
            Fence::Drop,
            "precondition: without older quarantine, StepStarted(S, 200) drops"
        );

        // Quarantining (S, 100) cannot evict (S, 200) (sole completed run of protected id S)
        // or (A, 100) (Active), so (S, 100) lands in quarantine_ledger only.
        assert!(gate.raise_quarantined_if_unquarantined(&s100));
        assert_eq!(
            gate.phase(&s100),
            None,
            "precondition: (S, 100) must be mirror-only"
        );
        assert!(
            gate.is_run_quarantined(&s100),
            "mirror-only quarantined run (S, 100) must be reported by is_run_quarantined"
        );
        assert!(
            !gate.is_run_quarantined(&s200),
            "is_run_quarantined must stay exact and not report (S, 200) as directly quarantined"
        );
        assert!(
            gate.index().has_older_quarantine(&s200),
            "has_older_quarantine must see mirror-only older quarantine (S, 100) for (S, 200)"
        );
        assert_eq!(
            gate.fence(&SagaChoreographyEvent::StepStarted { context: s200 }),
            Fence::Escalate,
            "StepStarted(S, 200) must escalate behind mirror-only older quarantine (S, 100)"
        );
    }

    #[test]
    fn round15_p1_mirror_only_unpersisted_quarantine_persists_fence_before_retained_step_completed()
    {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let journal = Arc::new(Round12ToggleFailJournal {
            inner: InMemoryTerminalResolverJournal::default(),
            fail_appends: AtomicBool::new(false),
        });
        let (gate, mut actor) = round11_actor_with_journal(
            &bus,
            Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>,
            AdmissionLimits::with_capacity(1),
            "r15-p1-mirror-only-fence",
        );

        let r99 = r5_ctx(R5SingleStep::saga_type(), 99, "a", 100);
        let r88 = r5_ctx(R5SingleStep::saga_type(), 88, "a", 100);
        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);

        // 1. Durably quarantine (99, 100) to fill ids (max_ids = 1).
        let q99 = SagaChoreographyEvent::SagaQuarantined {
            context: r99.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "seed durable quarantine".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        };
        actor.ingest_event(&q99, &HashSet::new());
        assert_eq!(gate.phase(&r99), Some(RunPhase::Quarantined));
        assert!(gate.quarantine_durable(&r99));
        assert_eq!(gate.index().ledger().pending_len(), 0);

        // 2. Enable write failures.
        journal.fail_appends.store(true, Ordering::SeqCst);

        // 3. Quarantine (88, 100) to fill pending (len == max_ids == 1).
        assert!(gate.raise_quarantined_if_unquarantined(&r88));
        assert_eq!(gate.index().ledger().pending_len(), 1);
        assert!(!gate.index().is_overflowed());

        // 4. Quarantine (1, 100) via capacity quarantine on StepStarted(1, 100) ->
        //    overflows into quarantine_ledger only (overflowed == true, no journal row for 1).
        actor.ingest_event(
            &SagaChoreographyEvent::StepStarted {
                context: r1.clone(),
            },
            &HashSet::new(),
        );
        assert!(gate.index().is_overflowed());
        assert_eq!(gate.phase(&r1), None);
        assert!(!gate.is_fence_pending(&r1));
        assert!(gate.is_run_quarantined(&r1));
        assert!(!gate.quarantine_durable(&r1));
        let entries_before_recovery = journal.read_all().unwrap();
        assert!(
            entries_before_recovery
                .iter()
                .all(|e| e.event.context().saga_id != r1.saga_id),
            "precondition: journal must have no rows for saga 1 before write recovery"
        );

        // 5. Recover journal writes.
        journal.fail_appends.store(false, Ordering::SeqCst);

        // 6. Deliver StepCompleted(1, 100, step="a").
        actor.ingest_event(&completed(&r1, "a", 1, false), &HashSet::new());

        let r1_events: Vec<SagaChoreographyEvent> = journal
            .read_all()
            .unwrap()
            .into_iter()
            .map(|e| e.event)
            .filter(|e| {
                e.context().saga_id == r1.saga_id
                    && e.context().saga_started_at_millis == r1.saga_started_at_millis
            })
            .collect();
        let quarantine_pos = r1_events
            .iter()
            .position(|e| matches!(e, SagaChoreographyEvent::SagaQuarantined { .. }));
        let step_completed_pos = r1_events
            .iter()
            .position(|e| matches!(e, SagaChoreographyEvent::StepCompleted { .. }));
        assert!(
            quarantine_pos.is_some()
                && step_completed_pos.is_some()
                && quarantine_pos < step_completed_pos,
            "SagaQuarantined(1, 100) must be persisted BEFORE StepCompleted(1, 100); got: {r1_events:?}"
        );

        // Verify restart recovery reconstructs Quarantined, NOT SagaCompleted.
        let mut recovered = crate::TerminalResolver::new(R5SingleStep::effective_terminal_policy());
        let mut recovered_outputs = Vec::new();
        for event in &r1_events {
            recovered_outputs.extend(recovered.ingest(event));
        }
        assert!(
            !recovered_outputs
                .iter()
                .any(|e| matches!(e, SagaChoreographyEvent::SagaCompleted { .. })),
            "restart recovery must not resurrect quarantined saga (1, 100) as SagaCompleted: {recovered_outputs:?}"
        );
    }

    #[test]
    fn round15_p2_1_admission_fence_returns_retain_only_for_mirror_only_quarantine() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();

        // (a) Ephemeral resolver max_ids = 1: (S, 100) Quarantined in ids,
        //     (S, 200) quarantined into quarantine_ledger only -> Fence::RetainOnly (not Escalate).
        {
            let limits = AdmissionLimits::with_capacity(1);
            let admission = AdmissionIndex::ephemeral(limits);
            let quarantine_ledger = Arc::clone(&admission.quarantine_ledger);
            let gate = Arc::new(ResolverGate {
                saga_type: R5SingleStep::saga_type().into(),
                journal: None,
                mailbox_capacity: 64,
                limits,
                _release: bus.inner.release.guard(),
                activated: AtomicBool::new(true),
                recovery_finished: AtomicBool::new(true),
                detached: AtomicBool::new(false),
                alive: AtomicBool::new(true),
                backlog: AtomicUsize::new(0),
                has_watchdog_work: AtomicBool::new(false),
                poll_pending: AtomicBool::new(false),
                watchdog: Arc::clone(&bus.inner.watchdog),
                quarantine_ledger,
                admission: Mutex::new(admission),
                ingress: IngressOrder::default(),
                detach_guard: Mutex::new(None),
                journal_lease: None,
            });

            let s100 = r5_ctx(R5SingleStep::saga_type(), 10, "a", 100);
            let s200 = r5_ctx(R5SingleStep::saga_type(), 10, "a", 200);
            let _ = gate.raise(&s100, RunPhase::Quarantined);
            assert!(gate.raise_quarantined_if_unquarantined(&s200));
            assert_eq!(gate.phase(&s100), Some(RunPhase::Quarantined));
            assert_eq!(gate.phase(&s200), None);
            assert!(!gate.is_fence_pending(&s200));
            assert!(gate.is_run_quarantined(&s200));

            assert_eq!(
                gate.fence(&SagaChoreographyEvent::StepStarted { context: s200 }),
                Fence::RetainOnly,
                "ephemeral mirror-only quarantined successor must return Fence::RetainOnly, not Fence::Escalate"
            );
        }

        // (b) Durable resolver max_ids = 1: (99, 100) Quarantined in ids,
        //     (S, 200) fenced via raise_quarantine_for_pending_persist (mirror-only,
        //     overflowed == false, no journal rows for S) -> Fence::RetainOnly (not Pass).
        {
            let journal = Arc::new(InMemoryTerminalResolverJournal::default());
            let (gate, mut actor) = round11_actor_with_journal(
                &bus,
                Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>,
                AdmissionLimits::with_capacity(1),
                "r15-p2-1-durable",
            );

            let r99 = r5_ctx(R5SingleStep::saga_type(), 99, "a", 100);
            let s200 = r5_ctx(R5SingleStep::saga_type(), 10, "a", 200);
            let q99 = SagaChoreographyEvent::SagaQuarantined {
                context: r99.next_step_unchecked(TERMINAL_RESOLVER_STEP),
                reason: "seed durable quarantine".into(),
                step: "a".into(),
                participant_id: "pa".into(),
            };
            actor.ingest_event(&q99, &HashSet::new());
            assert_eq!(gate.phase(&r99), Some(RunPhase::Quarantined));
            assert!(gate.quarantine_durable(&r99));

            gate.raise_quarantine_for_pending_persist(&s200);
            assert_eq!(gate.phase(&s200), None);
            assert!(!gate.index().is_overflowed());
            assert!(!gate.is_fence_pending(&s200));
            assert!(gate.is_run_quarantined(&s200));
            assert!(
                journal
                    .read_all()
                    .unwrap()
                    .iter()
                    .all(|e| e.event.context().saga_id != s200.saga_id),
                "precondition: journal must have no rows for saga S"
            );

            assert_eq!(
                gate.fence(&SagaChoreographyEvent::StepStarted { context: s200 }),
                Fence::RetainOnly,
                "durable pre-persist mirror-only quarantined run must return Fence::RetainOnly, not Fence::Pass"
            );
        }
    }

    #[test]
    fn round15_p2_2_fence_outputs_deduplicates_unresident_mirror_only_quarantine() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let (gate, mut actor) = round11_actor_with_journal(
            &bus,
            Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>,
            AdmissionLimits::with_capacity(1),
            "r15-p2-2-dedup",
        );

        let r99 = r5_ctx(R5SingleStep::saga_type(), 99, "a", 100);
        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 100);

        let q99 = SagaChoreographyEvent::SagaQuarantined {
            context: r99.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "seed durable quarantine".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        };
        actor.ingest_event(&q99, &HashSet::new());
        assert_eq!(gate.phase(&r99), Some(RunPhase::Quarantined));

        // r1: unresident mirror-only quarantine.
        gate.raise_quarantine_for_pending_persist(&r1);
        assert_eq!(gate.phase(&r1), None);
        assert!(!gate.is_fence_pending(&r1));
        assert!(gate.is_run_quarantined(&r1));

        // r2: unresident ledger pending set quarantine.
        assert!(gate.raise_quarantined_if_unquarantined(&r2));
        assert_eq!(gate.phase(&r2), None);
        assert!(gate.is_fence_pending(&r2));
        assert!(gate.is_run_quarantined(&r2));

        let q1 = SagaChoreographyEvent::SagaQuarantined {
            context: r1.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "duplicate r1".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        };
        let q2 = SagaChoreographyEvent::SagaQuarantined {
            context: r2.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "duplicate r2".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        };

        assert!(
            actor.fence_outputs(vec![q1.clone()]).is_empty(),
            "fence_outputs must drop duplicate quarantine for mirror-only run (1, 100)"
        );
        assert!(
            actor.fence_outputs_pre_persist(vec![q1]).is_empty(),
            "fence_outputs_pre_persist must drop duplicate quarantine for mirror-only run (1, 100)"
        );
        assert!(
            actor.fence_outputs(vec![q2.clone()]).is_empty(),
            "fence_outputs must drop duplicate quarantine for pending-fence run (2, 100)"
        );
        assert!(
            actor.fence_outputs_pre_persist(vec![q2]).is_empty(),
            "fence_outputs_pre_persist must drop duplicate quarantine for pending-fence run (2, 100)"
        );
    }

    #[test]
    fn round16_p1_1_durable_mirror_only_quarantine_is_not_reappended_per_late_event() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let (gate, mut actor) = round11_actor_with_journal(
            &bus,
            Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>,
            AdmissionLimits::with_capacity(1),
            "r16-p1-1-durable-mirror",
        );

        let r99 = r5_ctx(R5SingleStep::saga_type(), 99, "a", 100);
        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);

        // Fill max_ids = 1 with durably quarantined (99, 100).
        let q99 = SagaChoreographyEvent::SagaQuarantined {
            context: r99.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "seed durable quarantine".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        };
        actor.ingest_event(&q99, &HashSet::new());
        assert_eq!(gate.phase(&r99), Some(RunPhase::Quarantined));
        assert!(gate.quarantine_durable(&r99));

        // Durably quarantine unresident (1, 100) into quarantine_ledger only.
        let q1 = SagaChoreographyEvent::SagaQuarantined {
            context: r1.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "durable mirror-only quarantine".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        };
        journal.append(q1).unwrap();
        gate.raise_durable_quarantine(&r1);
        assert_eq!(
            gate.phase(&r1),
            None,
            "precondition: r1 must be mirror-only"
        );
        assert!(
            gate.quarantine_durable(&r1),
            "durable mirror-only quarantine must report quarantine_durable() == true"
        );
        assert!(
            !gate.quarantine_pending(&r1),
            "durable mirror-only quarantine must report quarantine_pending() == false"
        );

        let count_r1_quarantines = || {
            journal
                .read_all()
                .unwrap()
                .into_iter()
                .filter(|e| {
                    matches!(e.event, SagaChoreographyEvent::SagaQuarantined { .. })
                        && e.event.context().saga_id == r1.saga_id
                        && e.event.context().saga_started_at_millis == r1.saga_started_at_millis
                })
                .count()
        };
        assert_eq!(count_r1_quarantines(), 1);

        // Deliver 3 late non-quarantine events for (1, 100).
        actor.ingest_event(
            &SagaChoreographyEvent::StepStarted {
                context: r1.clone(),
            },
            &HashSet::new(),
        );
        actor.ingest_event(&completed(&r1, "a", 1, false), &HashSet::new());
        actor.ingest_event(
            &SagaChoreographyEvent::SagaCompleted {
                context: r1.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            },
            &HashSet::new(),
        );

        assert!(gate.quarantine_durable(&r1));
        assert!(!gate.quarantine_pending(&r1));
        assert_eq!(
            count_r1_quarantines(),
            1,
            "durable mirror-only quarantine must not append duplicate SagaQuarantined rows per late event"
        );

        // Raising Quarantine again must not downgrade durability, enqueue pending retry, or latch overflowed.
        let _ = gate.raise(&r1, RunPhase::Quarantined);
        assert!(
            gate.quarantine_durable(&r1),
            "gate.raise must never downgrade durable mirror-only quarantine"
        );
        assert!(!gate.quarantine_pending(&r1));
        assert!(!gate.is_fence_pending(&r1));
        assert_eq!(
            gate.index().ledger().pending_len(),
            0,
            "gate.raise must not re-queue already-durable mirror-only quarantine"
        );
        assert!(
            !gate.index().is_overflowed(),
            "gate.raise must not latch overflowed for already-durable mirror-only quarantine"
        );
    }

    #[test]
    fn round16_p1_2_track_pending_fence_enqueues_mirror_only_unpersisted_quarantine() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let journal = Arc::new(Round12ToggleFailJournal {
            inner: InMemoryTerminalResolverJournal::default(),
            fail_appends: AtomicBool::new(false),
        });
        let (gate, mut actor) = round11_actor_with_journal(
            &bus,
            Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>,
            AdmissionLimits::with_capacity(1),
            "r16-p1-2-track-pending",
        );

        let r99 = r5_ctx(R5SingleStep::saga_type(), 99, "a", 100);
        let r88 = r5_ctx(R5SingleStep::saga_type(), 88, "a", 100);
        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);

        // 1. Durably quarantine (99, 100) to fill ids (max_ids = 1).
        let q99 = SagaChoreographyEvent::SagaQuarantined {
            context: r99.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "seed durable quarantine".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        };
        actor.ingest_event(&q99, &HashSet::new());
        assert_eq!(gate.phase(&r99), Some(RunPhase::Quarantined));
        assert!(gate.quarantine_durable(&r99));

        // 2. Enable write failures and fill pending with (88, 100).
        journal.fail_appends.store(true, Ordering::SeqCst);
        assert!(gate.raise_quarantined_if_unquarantined(&r88));
        assert_eq!(gate.index().ledger().pending_len(), 1);
        assert!(!gate.index().is_overflowed());

        // 3. Mirror-only unpersisted quarantine for (1, 100).
        gate.raise_quarantine_for_pending_persist(&r1);
        assert_eq!(gate.phase(&r1), None);
        assert!(!gate.is_fence_pending(&r1));
        assert!(gate.is_run_quarantined(&r1));
        assert!(!gate.quarantine_durable(&r1));

        // 4. Flush (88, 100) so the pending queue slot frees up.
        gate.mark_quarantine_durable(&r88);
        assert!(!gate.is_fence_pending(&r88));
        assert!(!gate.has_watchdog_work.load(Ordering::Acquire));

        // 5. append_fence fails for (1, 100) via ingest_event and invokes track_pending_fence.
        actor.ingest_event(&completed(&r1, "a", 1, false), &HashSet::new());
        assert!(
            gate.is_fence_pending(&r1),
            "track_pending_fence must enqueue mirror-only unpersisted quarantine into ledger pending set"
        );
        assert!(
            gate.has_watchdog_work.load(Ordering::Acquire),
            "track_pending_fence must mark watchdog work active so retry fires"
        );

        // 6. Recover journal writes and verify retry persists (1, 100).
        journal.fail_appends.store(false, Ordering::SeqCst);
        actor.retry_pending_fences();
        assert!(!gate.is_fence_pending(&r1));
        assert!(
            gate.quarantine_durable(&r1),
            "retried mirror-only quarantine must become durable"
        );
        assert!(!gate.quarantine_pending(&r1));
        let persisted_r1 = journal.read_all().unwrap().into_iter().any(|e| {
            matches!(e.event, SagaChoreographyEvent::SagaQuarantined { .. })
                && e.event.context().saga_id == r1.saga_id
                && e.event.context().saga_started_at_millis == r1.saga_started_at_millis
        });
        assert!(
            persisted_r1,
            "SagaQuarantined(1, 100) must be persisted to the journal after retry"
        );
    }

    #[test]
    fn round16_p2_1_known_run_accepts_unresident_pending_and_mirrored_quarantine() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_admission_capacity(1)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let _sa = bus
            .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
            .unwrap();
        bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
            "r16-p2-1-known-run",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
            .unwrap();
        let gate = bus
            .read_state()
            .runtimes
            .get(R5SingleStep::saga_type())
            .map(|r| Arc::clone(&r.gate))
            .unwrap();

        let r99 = r5_ctx(R5SingleStep::saga_type(), 99, "a", 100);
        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 100);

        // Fill max_ids = 1 with durably quarantined (99, 100).
        gate.raise_durable_quarantine(&r99);
        assert_eq!(gate.phase(&r99), Some(RunPhase::Quarantined));

        // r1: unresident ledger pending set quarantine.
        assert!(gate.raise_quarantined_if_unquarantined(&r1));
        assert_eq!(gate.phase(&r1), None);
        assert!(gate.is_fence_pending(&r1));

        // r2: unresident mirror-only quarantine.
        gate.raise_quarantine_for_pending_persist(&r2);
        assert_eq!(gate.phase(&r2), None);
        assert!(!gate.is_fence_pending(&r2));
        assert!(gate.is_run_quarantined(&r2));

        assert_eq!(
            gate.known_run(&r1),
            crate::bus::KnownRun::Known,
            "known_run must return Known for unresident ledger pending set quarantine"
        );
        assert_eq!(
            gate.known_run(&r2),
            crate::bus::KnownRun::Known,
            "known_run must return Known for unresident mirror-only quarantine"
        );

        let w1 = register_run_waiter(&bus, &r1);
        let w2 = register_run_waiter(&bus, &r2);

        let ext_q1 = SagaChoreographyEvent::SagaQuarantined {
            context: r1.next_step_unchecked("a"),
            reason: "external quarantine r1".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        };
        let ext_q2 = SagaChoreographyEvent::SagaQuarantined {
            context: r2.next_step_unchecked("a"),
            reason: "external quarantine r2".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        };

        bus.publish_strict(ext_q1)
            .expect("external quarantine for pending-fence run r1 must be accepted");
        bus.publish_strict(ext_q2)
            .expect("external quarantine for mirror-only run r2 must be accepted");

        let reply1 = w1
            .recv_timeout(Duration::from_secs(2))
            .expect("waiter for r1 must resolve")
            .expect("ask for r1 must succeed")
            .expect("reply for r1 must be Ok");
        assert!(matches!(
            reply1.outcome,
            SagaTerminalOutcome::Quarantined { .. }
        ));
        let reply2 = w2
            .recv_timeout(Duration::from_secs(2))
            .expect("waiter for r2 must resolve")
            .expect("ask for r2 must succeed")
            .expect("reply for r2 must be Ok");
        assert!(matches!(
            reply2.outcome,
            SagaTerminalOutcome::Quarantined { .. }
        ));
    }

    #[test]
    fn round16_p2_2_duplicate_start_for_unresident_quarantined_run_preserves_waiter_and_refuses_as_quarantined()
     {
        // Part (a): duplicate SagaStarted refuses as quarantined and preserves waiters.
        {
            let journal = Arc::new(InMemoryTerminalResolverJournal::default());
            let bus = SagaChoreographyBus::with_config(
                SagaBusConfig::default()
                    .with_watchdog_tick_interval(Duration::from_millis(25))
                    .with_resolver_mailbox_capacity(1024)
                    .with_admission_capacity(1)
                    .with_waiter_capacity(64),
            );
            bus.register_workflow_contract_provider::<R5SingleStep>()
                .unwrap();
            let _sa = bus
                .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
                .unwrap();
            bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
                "r16-p2-2-dup-start",
                Arc::clone(&journal),
            )
            .unwrap();
            bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
                .unwrap();
            let gate = bus
                .read_state()
                .runtimes
                .get(R5SingleStep::saga_type())
                .map(|r| Arc::clone(&r.gate))
                .unwrap();

            let r99 = r5_ctx(R5SingleStep::saga_type(), 99, "a", 100);
            let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
            let r2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 100);

            gate.raise_durable_quarantine(&r99);
            assert!(gate.raise_quarantined_if_unquarantined(&r1));
            gate.raise_quarantine_for_pending_persist(&r2);
            assert_eq!(gate.phase(&r1), None);
            assert!(gate.is_fence_pending(&r1));
            assert_eq!(gate.phase(&r2), None);
            assert!(!gate.is_fence_pending(&r2));
            assert!(gate.is_run_quarantined(&r2));

            let ref1 = gate.check_start_admissible(&r1, 1).err().unwrap();
            assert!(
                ref1.reason.contains("quarantined"),
                "pending-fence duplicate start must refuse as quarantined, got: {}",
                ref1.reason
            );
            assert!(
                !ref1.reject_run_waiter,
                "pending-fence duplicate start must preserve waiter (reject_run_waiter == false)"
            );

            let ref2 = gate.check_start_admissible(&r2, 1).err().unwrap();
            assert!(
                ref2.reason.contains("quarantined"),
                "mirror-only duplicate start must refuse as quarantined, got: {}",
                ref2.reason
            );
            assert!(
                !ref2.reject_run_waiter,
                "mirror-only duplicate start must preserve waiter (reject_run_waiter == false)"
            );

            let w1 = register_run_waiter(&bus, &r1);
            let w2 = register_run_waiter(&bus, &r2);
            let err1 = bus.publish_strict(started(&r1)).unwrap_err();
            assert!(
                matches!(&err1, SagaBusPublishError::AdmissionRejected { reason, .. } if reason.contains("quarantined")),
                "expected quarantined AdmissionRejected for r1, got: {err1:?}"
            );
            let err2 = bus.publish_strict(started(&r2)).unwrap_err();
            assert!(
                matches!(&err2, SagaBusPublishError::AdmissionRejected { reason, .. } if reason.contains("quarantined")),
                "expected quarantined AdmissionRejected for r2, got: {err2:?}"
            );
            assert!(
                w1.recv_timeout(Duration::from_millis(80)).is_err(),
                "waiter for pending-fence quarantined run r1 must not be rejected with StartRejected"
            );
            assert!(
                w2.recv_timeout(Duration::from_millis(80)).is_err(),
                "waiter for mirror-only quarantined run r2 must not be rejected with StartRejected"
            );
        }

        // Part (b): merge_entries_transactional keeps incomplete = true when an unresident mirrored quarantine exists.
        {
            let bus = SagaChoreographyBus::with_config(
                SagaBusConfig::default()
                    .with_watchdog_tick_interval(Duration::from_millis(25))
                    .with_resolver_mailbox_capacity(1024)
                    .with_waiter_capacity(64),
            );
            bus.register_workflow_contract_provider::<R5SingleStep>()
                .unwrap();
            let journal = Arc::new(InMemoryTerminalResolverJournal::default());
            let (gate, _actor) = round11_actor_with_journal(
                &bus,
                Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>,
                AdmissionLimits::with_capacity(2),
                "r16-p2-2-incomplete",
            );

            let r99 = r5_ctx(R5SingleStep::saga_type(), 99, "a", 100);
            let s100 = r5_ctx(R5SingleStep::saga_type(), 10, "a", 100);
            let s200 = r5_ctx(R5SingleStep::saga_type(), 10, "a", 200);
            journal.append(started(&s100)).unwrap();

            // Fill both resident slots with r99 (quarantined) and s100 (active).
            gate.raise_durable_quarantine(&r99);
            assert!(gate.observe(&started(&s100)));
            // s200 lands in quarantine_ledger only (unresident, no ledger pending set entry).
            gate.raise_quarantine_for_pending_persist(&s200);
            assert_eq!(gate.phase(&s200), None);
            assert!(!gate.is_fence_pending(&s200));
            assert!(gate.is_run_quarantined(&s200));

            let mut index = gate.index();
            index.ids.get_mut(&s100.saga_id).unwrap().incomplete = true;
            ResolverGate::complete_resident(
                journal.as_ref(),
                R5SingleStep::saga_type(),
                &mut index,
                s100.saga_id,
            )
            .unwrap();
            assert!(
                index.ids.get(&s100.saga_id).unwrap().incomplete,
                "merge_entries_transactional must keep incomplete = true while an unresident mirrored quarantine exists"
            );
        }
    }

    #[test]
    fn round17_p1_1_merge_reloaded_run_promotes_pending_quarantine_and_evicts_cleanly() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let journal = Arc::new(Round12ToggleFailJournal {
            inner: InMemoryTerminalResolverJournal::default(),
            fail_appends: AtomicBool::new(false),
        });
        let (gate, mut actor) = round11_actor_with_journal(
            &bus,
            Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>,
            AdmissionLimits::with_capacity(2),
            "r17-p1-1-merge-promote",
        );

        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 200);
        let r3 = r5_ctx(R5SingleStep::saga_type(), 3, "a", 300);

        let r1_start = started(&r1);
        let r1_step = completed(&r1, "a", 1, true);
        let r1_fail = SagaChoreographyEvent::SagaFailed {
            context: r1.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "failed with compensable step".into(),
            failure: None,
        };
        journal.append(r1_start.clone()).unwrap();
        journal.append(r1_step.clone()).unwrap();
        journal.append(r1_fail.clone()).unwrap();
        assert!(gate.observe(&r1_start));
        assert!(gate.observe(&r1_step));
        assert!(gate.observe(&r1_fail));
        assert_eq!(gate.phase(&r1), Some(RunPhase::Failed));
        assert_eq!(gate.index().fingerprint_count(), 1);

        // Evict (1, 100) by filling both active slots with (2, 200) and (3, 300).
        assert!(gate.observe(&started(&r2)));
        assert!(gate.observe(&started(&r3)));
        assert_eq!(gate.phase(&r1), None);

        // During a write outage, quarantine (1, 100) unresidently (ledger pending set + quarantine_ledger).
        journal.fail_appends.store(true, Ordering::SeqCst);
        assert!(gate.raise_quarantined_if_unquarantined(&r1));
        assert_eq!(gate.phase(&r1), None);
        assert!(gate.is_fence_pending(&r1));
        assert!(gate.is_run_quarantined(&r1));

        // Complete (2, 200) so it becomes evictable, then reload saga 1 from journal.
        assert!(gate.observe(&SagaChoreographyEvent::SagaCompleted {
            context: r2.next_step_unchecked(TERMINAL_RESOLVER_STEP),
        }));
        {
            let mut woke = false;
            let mut index = gate.index();
            gate.ensure_resident(&mut index, r1.saga_id, &mut woke)
                .expect("ensure_resident(1) must succeed once slot is evictable");
        }
        assert_eq!(
            gate.phase(&r1),
            Some(RunPhase::Quarantined),
            "reloaded run with pending/mirrored quarantine must be promoted to Quarantined"
        );
        assert_eq!(
            gate.index().fingerprint_count(),
            0,
            "promoted quarantined run must clear its fingerprints"
        );

        // Writes recover: retry_pending_fences persists and marks (1, 100) durable.
        journal.fail_appends.store(false, Ordering::SeqCst);
        actor.retry_pending_fences();
        assert!(gate.quarantine_durable(&r1));
        assert!(!gate.is_fence_pending(&r1));
        assert_eq!(gate.phase(&r1), Some(RunPhase::Quarantined));

        // Reconciled eviction must remove the resident RunEntry and clear quarantine_durable.
        assert!(gate.evict_reconciled_quarantine(r1.saga_id, r1.saga_started_at_millis));
        assert_eq!(
            gate.phase(&r1),
            None,
            "evict_reconciled_quarantine must remove the resident RunEntry"
        );
        assert!(
            !gate.quarantine_durable(&r1),
            "evict_reconciled_quarantine must clear quarantine_durable"
        );

        // Also verify mark_quarantine_durable maintains quarantine_durable => Quarantined invariant.
        let r4 = r5_ctx(R5SingleStep::saga_type(), 4, "a", 400);
        let r4_step = completed(&r4, "a", 4, true);
        let r4_fail = SagaChoreographyEvent::SagaFailed {
            context: r4.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "failed before mark_quarantine_durable".into(),
            failure: None,
        };
        assert!(gate.observe(&started(&r4)));
        assert!(gate.observe(&r4_step));
        assert!(gate.observe(&r4_fail));
        assert_eq!(gate.phase(&r4), Some(RunPhase::Failed));
        gate.mark_quarantine_durable(&r4);
        assert_eq!(
            gate.phase(&r4),
            Some(RunPhase::Quarantined),
            "mark_quarantine_durable must promote a resident non-Quarantined run to Quarantined"
        );
        assert!(gate.quarantine_durable(&r4));
    }

    #[test]
    fn round17_p1_2_retain_evidence_append_error_for_durable_mirror_only_quarantine_does_not_overflow()
     {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let journal = Arc::new(Round12ToggleFailJournal {
            inner: InMemoryTerminalResolverJournal::default(),
            fail_appends: AtomicBool::new(false),
        });
        let (gate, mut actor) = round11_actor_with_journal(
            &bus,
            Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>,
            AdmissionLimits::with_capacity(1),
            "r17-p1-2-retain-durable-mirror",
        );

        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r2 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 200);
        let r3 = r5_ctx(R5SingleStep::saga_type(), 3, "a", 300);

        // Fill max_ids = 1 with active (2, 200).
        assert!(gate.observe(&started(&r2)));
        // Record (1, 100) as a durable mirror-only quarantine.
        gate.raise_durable_quarantine(&r1);
        assert_eq!(gate.phase(&r1), None);
        assert!(gate.quarantine_durable(&r1));
        assert!(!gate.is_fence_pending(&r1));

        // Transient journal append error arrives with duplicate SagaQuarantined(1, 100)
        // and late StepCompleted(1, 100).
        journal.fail_appends.store(true, Ordering::SeqCst);
        let dup_q = SagaChoreographyEvent::SagaQuarantined {
            context: r1.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "duplicate quarantine during append outage".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        };
        let late_step = completed(&r1, "a", 1, true);
        let empty = HashSet::new();
        assert_eq!(gate.fence(&dup_q), Fence::RetainOnly);
        assert_eq!(gate.fence(&late_step), Fence::RetainOnly);
        actor.ingest_event(&dup_q, &empty);
        actor.ingest_event(&late_step, &empty);
        assert!(
            !gate.index().is_overflowed(),
            "transient append failure for already-durable mirror-only quarantine must not latch overflowed"
        );

        // Complete (2, 200) and recover writes: (3, 300) must start cleanly.
        assert!(gate.observe(&SagaChoreographyEvent::SagaCompleted {
            context: r2.next_step_unchecked(TERMINAL_RESOLVER_STEP),
        }));
        journal.fail_appends.store(false, Ordering::SeqCst);
        assert!(
            gate.check_start_admissible(&r3, 1).is_ok(),
            "(3, 300) must be admissible after (2, 200) completes and writes recover"
        );
        assert!(gate.observe(&started(&r3)));
        assert_eq!(gate.phase(&r3), Some(RunPhase::Active));
    }

    #[test]
    fn round17_p1_3_stale_older_run_dropped_when_newer_run_has_unresident_quarantine() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        let _sink_sub = bus
            .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let (gate, mut actor) = round11_actor_with_journal(
            &bus,
            Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>,
            AdmissionLimits::with_capacity(1),
            "r17-p1-3-stale-older-run",
        );

        let r2_50 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 50);
        let r1_200 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 200);
        let r1_100 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);

        // Fill max_ids = 1 with active (2, 50).
        assert!(gate.observe(&started(&r2_50)));
        // Quarantine (1, 200) unresidently (ledger pending set + quarantine_ledger, no journal rows for 1).
        assert!(gate.raise_quarantined_if_unquarantined(&r1_200));
        assert_eq!(gate.phase(&r1_200), None);
        assert!(gate.is_fence_pending(&r1_200));
        assert!(gate.is_run_quarantined(&r1_200));

        // Complete (2, 50).
        assert!(gate.observe(&SagaChoreographyEvent::SagaCompleted {
            context: r2_50.next_step_unchecked(TERMINAL_RESOLVER_STEP),
        }));

        // Stale StepCompleted(1, 100) (100 < 200) must be dropped, never passed or completed.
        let stale_step = completed(&r1_100, "a", 1, false);
        assert_eq!(
            gate.fence(&stale_step),
            Fence::Drop,
            "stale older run must be dropped when newer run has an unresident quarantine"
        );
        let empty = HashSet::new();
        actor.ingest_event(&stale_step, &empty);
        let emitted_completed = seen.lock().unwrap().iter().any(|e| {
            matches!(
                e,
                SagaChoreographyEvent::SagaCompleted { context }
                    if context.saga_id == r1_100.saga_id
                        && context.saga_started_at_millis == r1_100.saga_started_at_millis
            )
        });
        assert!(
            !emitted_completed,
            "ingest_event must not emit SagaCompleted(1, 100) for stale older run behind unresident quarantine"
        );
    }

    #[test]
    fn round17_p2_1_ephemeral_observe_failure_preserves_cross_run_quarantine_output() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        let _sink_sub = bus
            .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();

        let limits = AdmissionLimits::with_capacity(2);
        let admission = AdmissionIndex::ephemeral(limits);
        let quarantine_ledger = Arc::clone(&admission.quarantine_ledger);
        let gate = Arc::new(ResolverGate {
            saga_type: R5SingleStep::saga_type().into(),
            journal: None,
            mailbox_capacity: 64,
            limits,
            _release: bus.inner.release.guard(),
            activated: AtomicBool::new(true),
            recovery_finished: AtomicBool::new(true),
            detached: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            backlog: AtomicUsize::new(0),
            has_watchdog_work: AtomicBool::new(false),
            poll_pending: AtomicBool::new(false),
            watchdog: Arc::clone(&bus.inner.watchdog),
            quarantine_ledger,
            admission: Mutex::new(admission),
            ingress: IngressOrder::default(),
            detach_guard: Mutex::new(None),
            journal_lease: None,
        });
        let mut actor = TerminalResolverActor {
            resolver: crate::TerminalResolver::new(R5SingleStep::effective_terminal_policy()),
            held_events: Vec::new(),
            held_quarantine_replies: Default::default(),
            activated: true,
            gate: Arc::clone(&gate),
            bus: Arc::downgrade(&bus.inner),
            responder: Arc::from("r17-p2-1-ephemeral-cross-run"),
            saga_type: R5SingleStep::saga_type().into(),
            last_fence_error_log: None,
            suppressed_fence_errors: 0,
            _release: bus.inner.release.guard(),
        };

        let r1_100 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r1_200 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 200);
        let r2_300 = r5_ctx(R5SingleStep::saga_type(), 2, "a", 300);
        let w100 = register_run_waiter(&bus, &r1_100);
        let empty = HashSet::new();
        actor.ingest_event(&started(&r1_100), &empty);
        assert_eq!(gate.phase(&r1_100), Some(RunPhase::Active));

        let gate_hook = Arc::clone(&gate);
        let r2_hook = r2_300.clone();
        let incoming_q = SagaChoreographyEvent::SagaQuarantined {
            context: r1_200.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            reason: "external quarantine on newer run".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        };
        crate::bus::resolver_actor::with_post_resolver_ingest_hook(
            move || {
                // Fill the remaining capacity slot with (2, 300) so gate.observe(incoming_q) fails.
                assert!(gate_hook.observe(&started(&r2_hook)));
            },
            || {
                actor.ingest_event(&incoming_q, &empty);
            },
        );

        assert_eq!(
            gate.phase(&r1_100),
            Some(RunPhase::Quarantined),
            "cross-run fenced (1, 100) must be raised to Quarantined, not left Active"
        );
        let broadcast_q100 = seen.lock().unwrap().iter().any(|e| {
            matches!(
                e,
                SagaChoreographyEvent::SagaQuarantined { context, .. }
                    if context.saga_id == r1_100.saga_id
                        && context.saga_started_at_millis == r1_100.saga_started_at_millis
            )
        });
        assert!(
            broadcast_q100,
            "cross-run SagaQuarantined(1, 100) must be broadcast"
        );
        let reply = w100
            .recv_timeout(Duration::from_secs(2))
            .expect("waiter for (1, 100) must resolve")
            .expect("ask for (1, 100) must succeed")
            .expect("reply for (1, 100) must be Ok");
        assert!(
            matches!(reply.outcome, SagaTerminalOutcome::Quarantined { .. }),
            "waiter for (1, 100) must resolve with Quarantined, got {reply:?}"
        );
    }

    #[test]
    fn round18_p1_1_resident_pending_fence_clears_incomplete_and_journal_synced_fence_drops_stale_older_run()
     {
        for max_ids in [1usize, 2] {
            let bus = SagaChoreographyBus::with_config(
                SagaBusConfig::default()
                    .with_watchdog_tick_interval(Duration::from_millis(25))
                    .with_resolver_mailbox_capacity(1024)
                    .with_waiter_capacity(64),
            );
            bus.register_workflow_contract_provider::<R5SingleStep>()
                .unwrap();
            let journal = Arc::new(Round12ToggleFailJournal {
                inner: InMemoryTerminalResolverJournal::default(),
                fail_appends: AtomicBool::new(false),
            });
            let (gate, mut actor) = round11_actor_with_journal(
                &bus,
                Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>,
                AdmissionLimits::with_capacity(max_ids),
                "r18-p1-1a-resident-pending",
            );

            let r1_100 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
            let r1_50 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 50);
            let r1_start = started(&r1_100);
            let r1_done = SagaChoreographyEvent::SagaCompleted {
                context: r1_100.next_step_unchecked(TERMINAL_RESOLVER_STEP),
            };
            journal.append(r1_start.clone()).unwrap();
            journal.append(r1_done.clone()).unwrap();
            assert!(gate.observe(&r1_start));
            assert!(gate.observe(&r1_done));

            // Evict (1, 100) by filling all capacity slots with active runs.
            let fillers: Vec<_> = (0..max_ids)
                .map(|i| r5_ctx(R5SingleStep::saga_type(), 2 + i as u64, "a", 200))
                .collect();
            for filler in &fillers {
                assert!(gate.observe(&started(filler)));
            }
            assert_eq!(gate.phase(&r1_100), None);

            // Quarantine (1, 100) unresidently during a journal write outage.
            journal.fail_appends.store(true, Ordering::SeqCst);
            assert!(gate.raise_quarantined_if_unquarantined(&r1_100));
            assert!(gate.is_fence_pending(&r1_100));
            assert_eq!(gate.phase(&r1_100), None);

            // Complete one filler so reloading saga 1 fits, then reload saga 1.
            assert!(gate.observe(&SagaChoreographyEvent::SagaCompleted {
                context: fillers[0].next_step_unchecked(TERMINAL_RESOLVER_STEP),
            }));
            {
                let mut woke = false;
                let mut index = gate.index();
                gate.ensure_resident(&mut index, r1_100.saga_id, &mut woke)
                    .expect("ensure_resident(1) must succeed");
                assert_eq!(
                    index.phase(&r1_100),
                    Some(RunPhase::Quarantined),
                    "max_ids={max_ids}: reloaded (1, 100) must be promoted to Quarantined"
                );
                assert!(
                    !index.ids.get(&r1_100.saga_id).unwrap().incomplete,
                    "max_ids={max_ids}: resident pending fence must not leave incomplete = true"
                );
            }

            // Stale older event (1, 50) must Drop, never RetainOnly/overflow/insert phantom Active run.
            let stale_step = completed(&r1_50, "a", 1, false);
            assert_eq!(
                gate.fence(&stale_step),
                Fence::Drop,
                "max_ids={max_ids}: stale StepCompleted(1, 50) must return Fence::Drop"
            );
            let empty = HashSet::new();
            actor.ingest_event(&stale_step, &empty);
            assert!(
                !gate.index().is_overflowed(),
                "max_ids={max_ids}: stale StepCompleted(1, 50) must not latch overflowed"
            );
            assert_eq!(
                gate.phase(&r1_50),
                None,
                "max_ids={max_ids}: stale StepCompleted(1, 50) must not insert phantom Active run"
            );
        }

        // Part (b): resident Active (1, 100) + unresident durable mirrored quarantine (1, 200)
        // keeps incomplete = true, yet after ensure_resident(1) succeeds, gate.fence(1, 50)
        // must still return Fence::Drop (not Fence::RetainOnly).
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let (gate, _actor) = round11_actor_with_journal(
            &bus,
            Arc::clone(&journal) as Arc<dyn TerminalResolverJournal>,
            AdmissionLimits::with_capacity(1),
            "r18-p1-1b-journal-synced-fence",
        );
        let r1_50 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 50);
        let r1_100 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r1_200 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 200);
        let start_100 = started(&r1_100);
        journal.append(start_100.clone()).unwrap();
        assert!(gate.observe(&start_100));
        gate.raise_durable_quarantine(&r1_200);
        {
            let mut index = gate.index();
            index.ids.get_mut(&r1_100.saga_id).unwrap().incomplete = true;
            assert!(!index.is_overflowed());
        }
        assert_eq!(gate.phase(&r1_100), Some(RunPhase::Active));
        assert_eq!(gate.phase(&r1_200), None);
        assert!(gate.quarantine_durable(&r1_200));

        let stale_step = completed(&r1_50, "a", 1, false);
        assert_eq!(
            gate.index().fence(&stale_step),
            Fence::RetainOnly,
            "unsynced AdmissionIndex::fence must remain fail-closed when incomplete = true"
        );
        assert_eq!(
            gate.fence(&stale_step),
            Fence::Drop,
            "ResolverGate::fence must drop stale older run after ensure_resident succeeds even while incomplete = true"
        );
        assert!(
            gate.index().ids.get(&r1_100.saga_id).unwrap().incomplete,
            "unresident mirrored quarantine (1, 200) must keep incomplete = true"
        );
    }

    #[test]
    fn round19_b1_evict_reconciled_quarantine_multi_run_marks_incomplete() {
        fn wait_until<F: Fn() -> bool>(timeout: Duration, pred: F, what: &str) {
            let deadline = Instant::now() + timeout;
            while Instant::now() < deadline {
                if pred() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            panic!("timed out waiting for {what}");
        }

        let make_bus = || {
            let bus = SagaChoreographyBus::with_config(
                SagaBusConfig::default()
                    .with_watchdog_tick_interval(Duration::from_millis(25))
                    .with_resolver_mailbox_capacity(1024)
                    .with_waiter_capacity(64),
            );
            let journal = Arc::new(InMemoryTerminalResolverJournal::default());
            let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
            let sink = Arc::clone(&seen);
            bus.register_workflow_contract_provider::<R5SingleStep>()
                .unwrap();
            let _step_sub = bus
                .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
                .unwrap();
            let _sink_sub = bus
                .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                    sink.lock().unwrap().push(e.clone());
                    true
                })
                .unwrap();
            bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
                "r19-b1",
                Arc::clone(&journal),
            )
            .unwrap();
            bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
                .unwrap();
            (bus, journal, seen, _step_sub, _sink_sub)
        };

        let comp_failed = |c: &SagaContext| SagaChoreographyEvent::CompensationFailed {
            context: c.next_step_unchecked("a"),
            participant_id: "pa".into(),
            error: "comp failed".into(),
            is_ambiguous: false,
        };
        let is_completed_for = |e: &SagaChoreographyEvent, c: &SagaContext| {
            matches!(
                e,
                SagaChoreographyEvent::SagaCompleted { context }
                    if context.saga_id == c.saga_id
                        && context.saga_started_at_millis == c.saga_started_at_millis
            )
        };
        let is_quarantined_for = |e: &SagaChoreographyEvent, c: &SagaContext| {
            matches!(
                e,
                SagaChoreographyEvent::SagaQuarantined { context, .. }
                    if context.saga_id == c.saga_id
                        && context.saga_started_at_millis == c.saga_started_at_millis
            )
        };

        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let r2 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 200);
        let r3 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 300);
        let marker = r5_ctx(R5SingleStep::saga_type(), 999, "a", 100);

        // Case (a): multi-run id (R1 completed, R2 durably quarantined), evict R2,
        // deliver late StepCompleted for R2 -> must NOT journal or publish SagaCompleted(R2).
        {
            let (bus, journal, seen, _s1, _s2) = make_bus();
            bus.publish_strict(started(&r1)).unwrap();
            bus.publish_strict(completed(&r1, "a", 1, false)).unwrap();
            wait_until(
                Duration::from_secs(3),
                || {
                    seen.lock()
                        .unwrap()
                        .iter()
                        .any(|e| is_completed_for(e, &r1))
                },
                "R1 SagaCompleted",
            );

            bus.publish_strict(started(&r2)).unwrap();
            bus.publish_strict(comp_failed(&r2)).unwrap();
            wait_until(
                Duration::from_secs(3),
                || {
                    seen.lock()
                        .unwrap()
                        .iter()
                        .any(|e| is_quarantined_for(e, &r2))
                        && journal
                            .read_all()
                            .unwrap()
                            .iter()
                            .any(|row| is_quarantined_for(&row.event, &r2))
                },
                "R2 durable SagaQuarantined",
            );

            assert!(bus.evict_reconciled_quarantine(&r2).unwrap());

            let _ = bus.publish_strict(completed(&r2, "a", 1, false));
            bus.publish_strict(started(&marker)).unwrap();
            bus.publish_strict(completed(&marker, "a", 1, false))
                .unwrap();
            wait_until(
                Duration::from_secs(3),
                || {
                    seen.lock()
                        .unwrap()
                        .iter()
                        .any(|e| is_completed_for(e, &marker))
                },
                "marker SagaCompleted",
            );

            let published_r2_completed = seen
                .lock()
                .unwrap()
                .iter()
                .any(|e| is_completed_for(e, &r2));
            let journaled_r2_completed = journal
                .read_all()
                .unwrap()
                .iter()
                .any(|row| is_completed_for(&row.event, &r2));
            assert!(
                !published_r2_completed,
                "late StepCompleted for evicted durably quarantined R2 must not publish SagaCompleted"
            );
            assert!(
                !journaled_r2_completed,
                "late StepCompleted for evicted durably quarantined R2 must not journal SagaCompleted"
            );
        }

        // Case (b) vs Case (c): new start R3 after evicting R2 must be judged from the
        // journal identically whether R2 was the id's only resident run or had R1 alongside it.
        let single_res = {
            let (bus, journal, seen, _s1, _s2) = make_bus();
            bus.publish_strict(started(&r2)).unwrap();
            bus.publish_strict(comp_failed(&r2)).unwrap();
            wait_until(
                Duration::from_secs(3),
                || {
                    seen.lock()
                        .unwrap()
                        .iter()
                        .any(|e| is_quarantined_for(e, &r2))
                        && journal
                            .read_all()
                            .unwrap()
                            .iter()
                            .any(|row| is_quarantined_for(&row.event, &r2))
                },
                "single-run R2 durable SagaQuarantined",
            );
            assert!(bus.evict_reconciled_quarantine(&r2).unwrap());
            bus.publish_strict(started(&r3))
        };
        let multi_res = {
            let (bus, journal, seen, _s1, _s2) = make_bus();
            bus.publish_strict(started(&r1)).unwrap();
            bus.publish_strict(completed(&r1, "a", 1, false)).unwrap();
            wait_until(
                Duration::from_secs(3),
                || {
                    seen.lock()
                        .unwrap()
                        .iter()
                        .any(|e| is_completed_for(e, &r1))
                },
                "multi-run R1 SagaCompleted",
            );
            bus.publish_strict(started(&r2)).unwrap();
            bus.publish_strict(comp_failed(&r2)).unwrap();
            wait_until(
                Duration::from_secs(3),
                || {
                    seen.lock()
                        .unwrap()
                        .iter()
                        .any(|e| is_quarantined_for(e, &r2))
                        && journal
                            .read_all()
                            .unwrap()
                            .iter()
                            .any(|row| is_quarantined_for(&row.event, &r2))
                },
                "multi-run R2 durable SagaQuarantined",
            );
            assert!(bus.evict_reconciled_quarantine(&r2).unwrap());
            bus.publish_strict(started(&r3))
        };
        assert!(
            single_res.is_err(),
            "single-run eviction must still reject R3 from durable journal: {single_res:?}"
        );
        assert_eq!(
            format!("{:?}", multi_res.as_ref().err()),
            format!("{:?}", single_res.as_ref().err()),
            "multi-run eviction must judge R3 from durable journal identically to single-run eviction (multi={multi_res:?}, single={single_res:?})"
        );
    }

    #[test]
    fn round19_b2_reentrant_detach_blocks_reattach_until_actor_drops() {
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let _step_sub = bus
            .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
            .unwrap();

        let fired = Arc::new(AtomicBool::new(false));
        let done = Arc::new((Mutex::new(None), std::sync::Condvar::new()));
        let bus_cb = bus.clone();
        let other_bus = SagaChoreographyBus::new();
        let other_bus_cb = other_bus.clone();
        let journal_cb = Arc::clone(&journal);
        let fired_cb = Arc::clone(&fired);
        let done_cb = Arc::clone(&done);
        let cb_sub = bus
            .subscribe_checked_fn(R5SingleStep::saga_type(), move |event| {
                if matches!(event, SagaChoreographyEvent::SagaCompleted { .. })
                    && fired_cb
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                {
                    let detached = bus_cb.detach_terminal_resolver(R5SingleStep::saga_type());
                    let reattach = bus_cb
                        .attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
                            "r19-b2-during-callback",
                            Arc::clone(&journal_cb),
                        );
                    let handoff = other_bus_cb
                        .attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
                            "r19-b2-other-bus",
                            Arc::clone(&journal_cb),
                        );
                    let (lock, cvar) = &*done_cb;
                    *lock.lock().unwrap() = Some((detached, reattach, handoff));
                    cvar.notify_all();
                }
                true
            })
            .unwrap();

        bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
            "r19-b2-old",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
            .unwrap();

        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        bus.publish_strict(started(&r1)).unwrap();
        bus.publish_strict(completed(&r1, "a", 1, false)).unwrap();

        let (lock, cvar) = &*done;
        let guard = lock.lock().unwrap();
        let (mut guard, timeout_res) = cvar
            .wait_timeout_while(guard, Duration::from_secs(5), |slot| slot.is_none())
            .unwrap();
        assert!(
            !timeout_res.timed_out(),
            "timed out waiting for subscriber callback on resolver thread"
        );
        let (detached, reattach_during_cb, handoff_during_cb) = guard.take().unwrap();
        drop(guard);

        assert!(
            detached,
            "detach_terminal_resolver inside callback must return true"
        );
        let err = reattach_during_cb.expect_err(
            "reattach inside resolver callback must fail while old actor is still alive",
        );
        assert!(
            matches!(err, SagaBusSetupError::ConflictingPolicy { ref detail, .. } if detail.contains("detaching")),
            "expected 'currently detaching' error, got: {err:?}"
        );
        assert!(matches!(
            handoff_during_cb,
            Err(SagaBusSetupError::ConflictingPolicy { ref detail, .. }) if detail.contains("detaching")
        ));

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
                "r19-b2-after",
                Arc::clone(&journal),
            ) {
                Ok(()) => break,
                Err(SagaBusSetupError::ConflictingPolicy { ref detail, .. })
                    if detail.contains("detaching") && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(other) => {
                    panic!("expected reattach to succeed after old actor drops, got: {other:?}");
                }
            }
        }
        assert!(bus.unsubscribe(cb_sub));
    }

    fn r20_wait_until<F: Fn() -> bool>(timeout: Duration, pred: F, what: &str) {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if pred() {
                return;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        panic!("timed out waiting for {what}");
    }

    fn r20_comp_failed(c: &SagaContext) -> SagaChoreographyEvent {
        SagaChoreographyEvent::CompensationFailed {
            context: c.next_step_unchecked("a"),
            participant_id: "pa".into(),
            error: "comp failed".into(),
            is_ambiguous: false,
        }
    }

    fn r20_is_completed_for(e: &SagaChoreographyEvent, c: &SagaContext) -> bool {
        matches!(
            e,
            SagaChoreographyEvent::SagaCompleted { context }
                if context.saga_id == c.saga_id
                    && context.saga_started_at_millis == c.saga_started_at_millis
        )
    }

    fn r20_is_quarantined_for(e: &SagaChoreographyEvent, c: &SagaContext) -> bool {
        matches!(
            e,
            SagaChoreographyEvent::SagaQuarantined { context, .. }
                if context.saga_id == c.saga_id
                    && context.saga_started_at_millis == c.saga_started_at_millis
        )
    }

    #[test]
    fn accepted_quarantine_stops_an_admitted_successor_during_fanout() {
        use super::super::{ForwardCheck, ForwardStatus};
        use std::sync::mpsc;

        let saga_type = R5SingleStep::saga_type();
        let old = r5_ctx(saga_type, 1, "a", 100);
        let successor = r5_ctx(saga_type, 1, "a", 200);
        let later = r5_ctx(saga_type, 1, "a", 300);
        let other = r5_ctx(saga_type, 2, "a", 100);
        let other_type = ctx(1, "a", 200);
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let bus = SagaChoreographyBus::new();
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let _step_sub = bus
            .subscribe_workflow_step_fn(saga_type, "a", |_| true)
            .unwrap();
        bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
            "pending-quarantine",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
            .unwrap();
        bus.register_workflow_contract_provider::<W3Chain>()
            .unwrap();
        let _other_steps: Vec<_> = W3Chain::steps()
            .iter()
            .map(|step| {
                bus.subscribe_workflow_step_fn(W3Chain::saga_type(), step.step_name, |_| true)
                    .unwrap()
            })
            .collect();
        bus.attach_terminal_resolver_for_contract::<W3Chain>("other-workflow")
            .unwrap();
        bus.publish_strict(started(&old)).unwrap();
        bus.publish_strict(completed(&old, "a", 1, false)).unwrap();
        assert!(wait_until(Duration::from_secs(2), || {
            bus.gate(saga_type).unwrap().phase(&old) == Some(RunPhase::Completed)
        }));
        // Hold the already journaled successor start in fanout until the
        // original run's quarantine has been accepted. The start must not
        // manufacture an earlier quarantine from a queued ancestor.
        let (start_entered, start_paused) = mpsc::channel();
        let (resume_start, start_resumed) = mpsc::channel();
        let start_resumed = Mutex::new(start_resumed);
        let target = successor.clone();
        let _start_sub = bus
            .subscribe_checked_fn(saga_type, move |event| {
                if let SagaChoreographyEvent::SagaStarted { context, .. } = event
                    && context.saga_id == target.saga_id
                    && context.saga_started_at_millis == target.saga_started_at_millis
                {
                    start_entered.send(()).unwrap();
                    start_resumed
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(5))
                        .unwrap();
                }
                true
            })
            .unwrap();
        let starter = bus.clone();
        let start = started(&successor);
        let published_start = thread::spawn(move || starter.publish_strict(start));
        start_paused.recv_timeout(Duration::from_secs(2)).unwrap();
        let waiter = register_run_waiter(&bus, &successor);
        let gate = bus.gate(saga_type).unwrap();
        assert!(matches!(
            gate.check_forward(&successor, ForwardCheck::Claim),
            Ok(ForwardStatus::Allowed)
        ));

        let (paused, pause) = mpsc::channel();
        let (resume, resumed) = mpsc::channel();
        let resumed = Mutex::new(resumed);
        let paused_old = old.clone();
        let _pause_sub = bus
            .subscribe_checked_fn(saga_type, move |event| {
                if r20_is_quarantined_for(event, &paused_old) {
                    paused.send(()).unwrap();
                    let _ = resumed.lock().unwrap().recv_timeout(Duration::from_secs(5));
                }
                true
            })
            .unwrap();
        let publisher = bus.clone();
        let quarantine = SagaChoreographyEvent::SagaQuarantined {
            context: old.clone(),
            reason: "uncertain original effect".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        };
        let publish = thread::spawn(move || publisher.publish_strict(quarantine));
        pause.recv_timeout(Duration::from_secs(2)).unwrap();

        resume_start.send(()).unwrap();
        published_start.join().unwrap().unwrap();
        // Drain the start without releasing the original quarantine.
        assert!(!bus.evict_reconciled_quarantine(&other).unwrap());
        let pending = gate.quarantine_pending(&old);
        let durable_during_fanout = gate.quarantine_durable(&old);
        let confirm = gate.check_forward(&successor, ForwardCheck::Confirm);
        let claim = gate.check_forward(&successor.next_step_unchecked("b"), ForwardCheck::Claim);
        let late_start = bus.publish_strict(started(&later));
        let untouched_waiter = waiter.try_recv();
        let other_start = bus.publish_strict(started(&other));
        let other_type_start = bus.publish_strict(started(&other_type));
        resume.send(()).unwrap();
        publish.join().unwrap().unwrap();

        assert!(matches!(confirm, Ok(ForwardStatus::Stopped)));
        assert!(matches!(claim, Ok(ForwardStatus::Stopped)));
        assert!(
            matches!(late_start, Err(SagaBusPublishError::AdmissionRejected { reason, .. }) if reason.contains("quarantined"))
        );
        assert!(pending);
        assert!(!durable_during_fanout);
        assert!(matches!(untouched_waiter, Err(mpsc::TryRecvError::Empty)));
        other_start.unwrap();
        other_type_start.unwrap();
        assert!(matches!(
            gate.check_forward(&other, ForwardCheck::Claim),
            Ok(ForwardStatus::Allowed)
        ));

        let reply = waiter
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(
            reply.outcome,
            SagaTerminalOutcome::Quarantined { .. }
        ));
        let rows = journal.read_all().unwrap();
        let original_fence = rows.iter().position(|row| {
            r20_is_quarantined_for(&row.event, &old)
                && matches!(&row.event, SagaChoreographyEvent::SagaQuarantined { reason, .. } if reason.as_ref() == "uncertain original effect")
        });
        let successor_fence = rows
            .iter()
            .position(|row| r20_is_quarantined_for(&row.event, &successor));
        assert!(original_fence.unwrap() < successor_fence.unwrap());
        assert!(gate.quarantine_durable(&old));
        assert!(gate.quarantine_durable(&successor));
        assert!(
            !rows
                .iter()
                .any(|row| r20_is_completed_for(&row.event, &successor))
        );
    }

    #[test]
    fn accepted_quarantine_survives_eviction_pressure_and_retries_after_append_failure() {
        let saga_type = R5SingleStep::saga_type();
        let old = r5_ctx(saga_type, 1, "a", 100);
        let later = r5_ctx(saga_type, 1, "a", 200);
        let journal = Arc::new(super::admission_tests::LookupJournal::default());
        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_admission_capacity(2)
                .with_watchdog_tick_interval(Duration::from_secs(60)),
        );
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let _step_sub = bus
            .subscribe_workflow_step_fn(saga_type, "a", |_| true)
            .unwrap();
        bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
            "retry-accepted-quarantine",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
            .unwrap();
        let gate = bus.gate(saga_type).unwrap();
        bus.publish_strict(started(&old)).unwrap();
        bus.publish_strict(completed(&old, "a", 1, false)).unwrap();
        assert!(wait_until(Duration::from_secs(2), || gate.phase(&old)
            == Some(RunPhase::Completed)));

        let old_gate = Arc::clone(&gate);
        let pause_bus = Arc::downgrade(&bus.inner);
        let pause_journal = Arc::clone(&journal);
        let paused_old = old.clone();
        let _pressure_sub = bus
            .subscribe_checked_fn(saga_type, move |event| {
                if r20_is_quarantined_for(event, &paused_old) {
                    let pause_bus = SagaChoreographyBus {
                        inner: pause_bus.upgrade().unwrap(),
                    };
                    for id in [2, 3] {
                        let other = r5_ctx(saga_type, id, "a", 100);
                        pause_bus.publish_strict(started(&other)).unwrap();
                    }
                    assert!(old_gate.phase(&paused_old).is_none());
                    assert!(old_gate.quarantine_pending(&paused_old));
                    pause_journal.fail_append.store(true, Ordering::SeqCst);
                }
                true
            })
            .unwrap();
        bus.publish_strict(SagaChoreographyEvent::SagaQuarantined {
            context: old.clone(),
            reason: "uncertain evicted run".into(),
            step: "a".into(),
            participant_id: "pa".into(),
        })
        .unwrap();

        assert!(wait_until(Duration::from_secs(2), || gate.is_fence_pending(&old)));
        assert!(journal.append_failures.load(Ordering::SeqCst) > 0);
        assert!(bus.publish_strict(started(&later)).is_err());
        assert!(bus.evict_reconciled_quarantine(&old).is_err());
        assert!(gate.quarantine_pending(&old));
        assert!(!gate.quarantine_durable(&old));

        journal.fail_append.store(false, Ordering::SeqCst);
        let resolver = bus.read_state().runtimes[saga_type].resolver_ref.clone();
        assert!(resolver.tell(TerminalResolverTell::PollTimeouts));
        assert!(wait_until(Duration::from_secs(2), || gate.quarantine_durable(&old)));
        assert!(!gate.is_fence_pending(&old));
        assert!(
            journal
                .read_all()
                .unwrap()
                .iter()
                .any(|row| r20_is_quarantined_for(&row.event, &old))
        );
        assert!(bus.publish_strict(started(&later)).is_err());
        assert!(bus.evict_reconciled_quarantine(&old).unwrap());
    }

    #[test]
    fn round20_1a_evict_pre_activation_derived_quarantine_from_journal_does_not_complete() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let marker = r5_ctx(R5SingleStep::saga_type(), 999, "a", 100);
        journal.append(started(&r1)).unwrap();
        journal.append(r20_comp_failed(&r1)).unwrap();

        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let _step_sub = bus
            .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
            .unwrap();
        let _sink_sub = bus
            .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
            "r20-1a",
            Arc::clone(&journal),
        )
        .unwrap();

        assert!(
            bus.evict_reconciled_quarantine(&r1).unwrap(),
            "evicting pending quarantine with healthy journal should flush fence and evict"
        );
        bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
            .unwrap();

        let _ = bus.publish_strict(completed(&r1, "a", 1, false));
        bus.publish_strict(started(&marker)).unwrap();
        bus.publish_strict(completed(&marker, "a", 1, false))
            .unwrap();
        r20_wait_until(
            Duration::from_secs(3),
            || {
                seen.lock()
                    .unwrap()
                    .iter()
                    .any(|e| r20_is_completed_for(e, &marker))
            },
            "marker SagaCompleted",
        );

        assert!(
            !seen
                .lock()
                .unwrap()
                .iter()
                .any(|e| r20_is_completed_for(e, &r1)),
            "late StepCompleted for R1 must not publish SagaCompleted"
        );
        assert!(
            !journal
                .read_all()
                .unwrap()
                .iter()
                .any(|row| r20_is_completed_for(&row.event, &r1)),
            "late StepCompleted for R1 must not journal SagaCompleted"
        );
    }

    #[test]
    fn round20_1b_evict_pre_activation_live_quarantine_fences_and_does_not_complete() {
        let journal = Arc::new(InMemoryTerminalResolverJournal::default());
        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);
        let marker = r5_ctx(R5SingleStep::saga_type(), 999, "a", 100);
        journal.append(started(&r1)).unwrap();

        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_millis(25))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let _step_sub = bus
            .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
            .unwrap();
        let _sink_sub = bus
            .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
            "r20-1b",
            Arc::clone(&journal),
        )
        .unwrap();
        let gate = Arc::clone(&bus.read_state().runtimes[R5SingleStep::saga_type()].gate);

        bus.publish_strict(r20_comp_failed(&r1)).unwrap();
        r20_wait_until(
            Duration::from_secs(3),
            || {
                journal.read_all().unwrap().iter().any(|row| {
                    matches!(row.event, SagaChoreographyEvent::CompensationFailed { .. })
                })
            },
            "CompensationFailed(R1) journaled",
        );

        assert!(bus.evict_reconciled_quarantine(&r1).unwrap());
        bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
            .unwrap();
        assert_ne!(
            gate.phase(&r1),
            Some(RunPhase::Active),
            "R1 must not be left Active in admission after pre-activation quarantine eviction"
        );

        let _ = bus.publish_strict(completed(&r1, "a", 1, false));
        bus.publish_strict(started(&marker)).unwrap();
        bus.publish_strict(completed(&marker, "a", 1, false))
            .unwrap();
        r20_wait_until(
            Duration::from_secs(3),
            || {
                seen.lock()
                    .unwrap()
                    .iter()
                    .any(|e| r20_is_completed_for(e, &marker))
            },
            "marker SagaCompleted",
        );

        assert!(
            !seen
                .lock()
                .unwrap()
                .iter()
                .any(|e| r20_is_completed_for(e, &r1)),
            "late StepCompleted for R1 must not publish SagaCompleted"
        );
        assert!(
            !journal
                .read_all()
                .unwrap()
                .iter()
                .any(|row| r20_is_completed_for(&row.event, &r1)),
            "late StepCompleted for R1 must not journal SagaCompleted"
        );
    }

    #[test]
    fn round20_1c_evict_pending_quarantine_fails_while_appends_fail_then_persists_on_recovery() {
        let journal = Arc::new(super::admission_tests::LookupJournal::default());
        let r1 = r5_ctx(R5SingleStep::saga_type(), 1, "a", 100);

        let bus = SagaChoreographyBus::with_config(
            SagaBusConfig::default()
                .with_watchdog_tick_interval(Duration::from_secs(60))
                .with_resolver_mailbox_capacity(1024)
                .with_waiter_capacity(64),
        );
        let seen = Arc::new(Mutex::new(Vec::<SagaChoreographyEvent>::new()));
        let sink = Arc::clone(&seen);
        bus.register_workflow_contract_provider::<R5SingleStep>()
            .unwrap();
        let _step_sub = bus
            .subscribe_workflow_step_fn(R5SingleStep::saga_type(), "a", |_| true)
            .unwrap();
        let _sink_sub = bus
            .subscribe_checked_fn(R5SingleStep::saga_type(), move |e| {
                sink.lock().unwrap().push(e.clone());
                true
            })
            .unwrap();
        bus.attach_durable_terminal_resolver_for_contract::<R5SingleStep, _>(
            "r20-1c",
            Arc::clone(&journal),
        )
        .unwrap();
        bus.activate_terminal_resolver_recovery_for_contract::<R5SingleStep>()
            .unwrap();
        let gate = Arc::clone(&bus.read_state().runtimes[R5SingleStep::saga_type()].gate);

        bus.publish_strict(started(&r1)).unwrap();
        r20_wait_until(
            Duration::from_secs(3),
            || {
                journal
                    .read_all()
                    .unwrap()
                    .iter()
                    .any(|row| matches!(row.event, SagaChoreographyEvent::SagaStarted { .. }))
            },
            "SagaStarted(R1) journaled",
        );

        journal.fail_append.store(true, Ordering::SeqCst);
        bus.publish_strict(r20_comp_failed(&r1)).unwrap();
        r20_wait_until(
            Duration::from_secs(3),
            || {
                seen.lock()
                    .unwrap()
                    .iter()
                    .any(|e| r20_is_quarantined_for(e, &r1))
                    && journal.append_failures.load(Ordering::SeqCst) > 0
            },
            "in-memory SagaQuarantined(R1) during append outage",
        );

        assert!(
            bus.evict_reconciled_quarantine(&r1).is_err(),
            "evicting a pending quarantine while appends fail must return Err"
        );
        assert!(
            gate.is_run_quarantined(&r1),
            "R1 must stay quarantined after failed eviction"
        );
        assert!(
            !journal
                .read_all()
                .unwrap()
                .iter()
                .any(|row| r20_is_quarantined_for(&row.event, &r1)),
            "journal must not have SagaQuarantined(R1) while appends are failing"
        );

        journal.fail_append.store(false, Ordering::SeqCst);
        assert!(
            bus.evict_reconciled_quarantine(&r1).unwrap(),
            "evicting after appends recover should flush fence and return Ok(true)"
        );
        assert!(
            journal
                .read_all()
                .unwrap()
                .iter()
                .any(|row| r20_is_quarantined_for(&row.event, &r1)),
            "journal must hold durable SagaQuarantined(R1) after eviction succeeds"
        );
    }
}
