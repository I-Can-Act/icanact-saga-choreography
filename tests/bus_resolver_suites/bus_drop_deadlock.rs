use std::time::Duration;

use icanact_core::local_sync::{self, PoolConfig, SyncActor};
use icanact_saga_choreography::SagaChoreographyBus;

struct BusOwner {
    _bus: SagaChoreographyBus,
}

impl SyncActor for BusOwner {
    type Contract = local_sync::contract::TellOnly;
    type Tell = ();
    type Ask = ();
    type Reply = ();
    type Channel = ();
    type PubSub = ();
    type Broadcast = ();
}

#[test]
fn dropping_last_bus_clone_from_actor_releases_bus_resources() {
    const CHILD: &str = "BUS_DROP_DEADLOCK_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // Isolate global `local_sync` pool size = 1 from other tests in this consolidated binary.
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "bus_drop_deadlock::dropping_last_bus_clone_from_actor_releases_bus_resources",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let _ = icanact_core::local_sync::set_default_pool_config(PoolConfig::new(1));
    let bus = SagaChoreographyBus::new();
    let waiter = bus.release_waiter();
    let (_actor_ref, handle) = local_sync::spawn(BusOwner { _bus: bus.clone() });
    drop(bus);

    std::thread::spawn(move || handle.shutdown());
    let released = waiter.wait_timeout(Duration::from_secs(10));
    assert!(
        released,
        "last-owner actor shutdown must release bus resources"
    );
}
