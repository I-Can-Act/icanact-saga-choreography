// Diagnostic appendix for 0c9b3f8. Append to a disposable copy of the order
// lifecycle fixture as described in the QA plan. Each probe demonstrates the
// observed failure before asserting the safety property. After a fix, replace
// the reproduction setup with the expected rejection at its actual boundary.
#[cfg(feature = "lmdb")]
mod release_qa {
    use super::*;
    use icanact_saga_choreography::{LmdbTerminalResolverJournal, SagaTerminalOutcome};
    use std::sync::Arc;

    fn durable(path: &std::path::Path) -> SagaChoreographyBus {
        let bus = new_e2e_bus();
        let j = LmdbTerminalResolverJournal::open(path, SAGA_TYPE).unwrap();
        bus.attach_durable_terminal_resolver(test_policy(), "qa", Arc::new(j))
            .unwrap();
        bus
    }

    fn wire(bus: &SagaChoreographyBus) {
        for step in [STEP_POSITION, STEP_BALANCE, STEP_ORDER] {
            manual_step_inbox(bus, step);
        }
    }

    fn start(c: &SagaContext) -> SagaChoreographyEvent {
        SagaChoreographyEvent::SagaStarted {
            context: c.clone(),
            payload: vec![42],
        }
    }

    fn complete(bus: &SagaChoreographyBus, c: &SagaContext, steps: &[&str]) {
        for step in steps {
            bus.publish_strict(SagaChoreographyEvent::step_completed(
                c.try_next_step(*step).unwrap(),
                vec![],
                vec![42],
                false,
            ))
            .unwrap();
        }
    }

    fn history(bus: &SagaChoreographyBus, c: &SagaContext) -> Vec<&'static str> {
        bus.read_durable_run_events(c)
            .unwrap()
            .iter()
            .map(|r| r.event.event_type())
            .collect()
    }

    #[test]
    fn no_start() {
        let dir = tempfile::tempdir().unwrap();
        let world = TestWorld::new();
        let bus = durable(dir.path());
        manual_step_inbox(&bus, STEP_POSITION);
        manual_step_inbox(&bus, STEP_BALANCE);
        let (order, _handle) = spawn_and_subscribe(
            &world,
            &bus,
            ConfigurableParticipant::new(
                STEP_ORDER,
                DependencySpec::AllOf(&[STEP_POSITION, STEP_BALANCE]),
            ),
        );
        bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
        let c = context_for(9201);
        complete(&bus, &c, &[STEP_POSITION, STEP_BALANCE]);
        wait_until(Duration::from_secs(3), || {
            history(&bus, &c).contains(&"saga_completed")
        });
        eprintln!(
            "executions={} journal={:?}",
            query_state(&order).executed_count,
            history(&bus, &c)
        );
        assert_eq!(query_state(&order).executed_count, 0);
    }

    #[test]
    fn duplicate_owner() {
        let dir = tempfile::tempdir().unwrap();
        let world = TestWorld::new();
        let bus = durable(dir.path());
        manual_step_inbox(&bus, STEP_BALANCE);
        manual_step_inbox(&bus, STEP_ORDER);
        let actor = || ConfigurableParticipant::new(STEP_POSITION, DependencySpec::OnSagaStart);
        let (a, _ha) = spawn_and_subscribe(&world, &bus, actor());
        let (b, _hb) = spawn_and_subscribe(&world, &bus, actor());
        bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
        let c = context_for(9202);
        bus.publish_strict(start(&c)).unwrap();
        wait_until(Duration::from_secs(3), || {
            query_state(&a).executed_count + query_state(&b).executed_count == 2
        });
        eprintln!("first={:?} second={:?}", query_state(&a), query_state(&b));
        assert_eq!(
            query_state(&a).executed_count + query_state(&b).executed_count,
            1
        );
    }

    #[test]
    fn two_buses() {
        let dir = tempfile::tempdir().unwrap();
        let a = durable(dir.path());
        let b = durable(dir.path());
        wire(&a);
        wire(&b);
        a.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
        b.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
        let old = context_for(9203);
        a.publish_strict(start(&old)).unwrap();
        complete(&a, &old, &[STEP_POSITION, STEP_BALANCE, STEP_ORDER]);
        wait_until(Duration::from_secs(3), || {
            a.take_terminal_outcome_for_run(&old).is_some()
        });
        assert!(b.publish_strict(start(&old)).is_err());
        let c = context_for(9203);
        a.publish_strict(start(&c)).unwrap();
        let second = b.publish_strict(start(&c));
        eprintln!("second={second:?} journal={:?}", history(&a, &c));
        assert!(second.is_err());
    }

    #[test]
    fn pre_attach_terminal() {
        let dir = tempfile::tempdir().unwrap();
        let bus = new_e2e_bus();
        let c = context_for(9204);
        bus.publish_strict(SagaChoreographyEvent::saga_failed_default(
            c.clone(),
            "early".into(),
        ))
        .unwrap();
        let j = LmdbTerminalResolverJournal::open(dir.path(), SAGA_TYPE).unwrap();
        bus.attach_durable_terminal_resolver(test_policy(), "qa", Arc::new(j))
            .unwrap();
        wire(&bus);
        bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
        bus.publish_strict(start(&c)).unwrap();
        complete(&bus, &c, &[STEP_POSITION, STEP_BALANCE, STEP_ORDER]);
        wait_until(Duration::from_secs(3), || {
            history(&bus, &c).contains(&"saga_completed")
        });
        let reply = bus.take_terminal_outcome_for_run(&c);
        eprintln!("reply={reply:?} journal={:?}", history(&bus, &c));
        assert!(matches!(reply, Some(SagaTerminalOutcome::Completed { .. })));
    }

    // Run in its own test process. The baseline blocks a resolver worker.
    #[test]
    #[ignore]
    fn callback_eviction() {
        let dir = tempfile::tempdir().unwrap();
        let bus = durable(dir.path());
        wire(&bus);
        bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
        let c = context_for(9205);
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = bus.clone();
        bus.subscribe_checked_fn(SAGA_TYPE, move |event| {
            if matches!(event, SagaChoreographyEvent::SagaCompleted { .. }) {
                tx.send("entered").unwrap();
                let _ = handle.evict_reconciled_quarantine(event.context());
                tx.send("returned").unwrap();
            }
            true
        })
        .unwrap();
        bus.publish_strict(start(&c)).unwrap();
        complete(&bus, &c, &[STEP_POSITION, STEP_BALANCE, STEP_ORDER]);
        assert_eq!(rx.recv_timeout(Duration::from_secs(3)), Ok("entered"));
        assert_eq!(rx.recv_timeout(Duration::from_secs(1)), Ok("returned"));
    }

    #[test]
    fn incompatible_policy() {
        let dir = tempfile::tempdir().unwrap();
        let bus = new_e2e_bus();
        let j = LmdbTerminalResolverJournal::open(dir.path(), SAGA_TYPE).unwrap();
        let p = TerminalPolicy::try_new(
            SAGA_TYPE.into(),
            "order_lifecycle/e2e_test".into(),
            FailureAuthority::AnyParticipant,
            SuccessCriteria::AllOf(HashSet::from([STEP_POSITION.into()])),
            Duration::from_secs(60),
            Duration::from_secs(60),
            OrderLifecycleE2eContract::steps(),
        )
        .unwrap();
        bus.attach_durable_terminal_resolver(p, "qa", Arc::new(j))
            .unwrap();
        wire(&bus);
        bus.activate_terminal_resolver_recovery(SAGA_TYPE).unwrap();
        let c = context_for(9206);
        bus.publish_strict(start(&c)).unwrap();
        complete(&bus, &c, &[STEP_POSITION]);
        wait_until(Duration::from_secs(3), || {
            history(&bus, &c).contains(&"saga_completed")
        });
        eprintln!("journal={:?}", history(&bus, &c));
        assert!(!history(&bus, &c).contains(&"saga_completed"));
    }

    #[test]
    fn documented_registration() {
        use icanact_saga_choreography::storage::{ParticipantEvent, ParticipantForwardOutcome};
        use icanact_saga_choreography::{
            LmdbParticipantStore, ParticipantStore, TerminalResolverJournal,
        };
        let dir = tempfile::tempdir().unwrap();
        let bus = SagaChoreographyBus::new();
        let c = context_for(9207);
        let j = LmdbTerminalResolverJournal::open(dir.path(), SAGA_TYPE).unwrap();
        j.append(start(&c)).unwrap();
        let setup = bus
            .workflow::<OrderLifecycleE2eContract>()
            .unwrap()
            .attach_durable_resolver("qa", Arc::new(j))
            .unwrap();
        wire(&bus);
        let store = LmdbParticipantStore::open(dir.path(), "position").unwrap();
        let ctx = c.try_next_step(STEP_POSITION).unwrap();
        store
            .admit_and_record_intent(&ctx, "forward", "saga_started")
            .unwrap();
        store
            .append_for_run(
                &ctx,
                ParticipantEvent::ParticipantForwardOutcomeRecorded {
                    outcome: ParticipantForwardOutcome {
                        context: ctx.clone(),
                        saga_input: vec![42],
                        output: vec![],
                        compensation_data: vec![1],
                        effect: None,
                        receipt: None,
                        recorded_at_millis: ctx.saga_started_at_millis() + 1,
                    },
                },
            )
            .unwrap();
        let mut support = SagaParticipantSupport::new(store);
        support.attach_bus(bus.clone()).unwrap();
        let documented = setup
            .recover_and_publish_participant(&mut support, &[(SAGA_TYPE, STEP_POSITION)])
            .unwrap();
        let actual = setup
            .recover_and_publish_participant(&mut support, &[(STEP_POSITION, SAGA_TYPE)])
            .unwrap();
        eprintln!("documented={documented} step_first={actual}");
        assert_eq!(actual, 1);
        assert_eq!(documented, 1);
    }
}
