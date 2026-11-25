use agentio::{Agent, ClientOptions, IdentitySource};
use datapod::datapod;
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

#[datapod(name = "agentio.fleet_pose.v1")]
struct Pose {
    robot: u64,
}

#[datapod(name = "agentio.fleet_battery.v1")]
struct Battery {
    percent: u64,
}

fn agent(name: &str, seed: Option<&Agent>) -> Agent {
    let mut builder = Agent::builder()
        .identity(IdentitySource::Random)
        .name(name)
        .allow_any_peer()
        .lease_duration(Duration::from_millis(600));
    if let Some(seed) = seed {
        builder = builder.bootstrap([seed.endpoint_id()]);
    }
    builder.build().unwrap()
}

#[test]
fn prefix_subscriber_merges_publishers_as_they_come_and_go() {
    let hub = agent("fleet-hub", None);
    let robot_a = agent("fleet-a", Some(&hub));
    let robot_b = agent("fleet-b", Some(&hub));
    let watcher = agent("fleet-watcher", Some(&hub));

    let mut pose_a = robot_a.publish::<Pose>("/fleet/a/pose").unwrap();
    let mut pose_b = robot_b.publish::<Pose>("/fleet/b/pose").unwrap();
    let _battery = robot_a.publish::<Battery>("/fleet/a/battery").unwrap();
    let _outside = robot_b.publish::<Pose>("/elsewhere/pose").unwrap();

    let mut merged = watcher
        .subscribe_prefix::<Pose>("/fleet", ClientOptions::new())
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while merged.topics().len() < 2 {
        assert!(Instant::now() < deadline, "members: {:?}", merged.topics());
        let _ = merged.recv_timeout(Duration::from_millis(50));
    }
    assert_eq!(merged.topics(), ["/fleet/a/pose", "/fleet/b/pose"]);

    let mut seen = BTreeSet::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while seen.len() < 2 {
        assert!(Instant::now() < deadline, "seen only {seen:?}");
        pose_a.send(&Pose { robot: 1 }).unwrap();
        pose_b.send(&Pose { robot: 2 }).unwrap();
        if let Some((topic, sample)) = merged.recv_timeout(Duration::from_millis(50)).unwrap() {
            seen.insert((topic, sample.header().robot));
        }
    }
    assert!(seen.contains(&("/fleet/a/pose".to_string(), 1)));
    assert!(seen.contains(&("/fleet/b/pose".to_string(), 2)));

    let robot_c = agent("fleet-c", Some(&hub));
    let mut pose_c = robot_c.publish::<Pose>("/fleet/c/pose").unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let joined = loop {
        pose_c.send(&Pose { robot: 3 }).unwrap();
        if let Some((topic, sample)) = merged.recv_timeout(Duration::from_millis(50)).unwrap()
            && sample.header().robot == 3
        {
            break topic;
        }
        assert!(Instant::now() < deadline, "late member never joined");
    };
    assert_eq!(joined, "/fleet/c/pose");

    drop(pose_b);
    drop(robot_b);
    let deadline = Instant::now() + Duration::from_secs(10);
    while merged.topics().contains(&"/fleet/b/pose".to_string()) {
        assert!(Instant::now() < deadline, "withdrawn member stayed");
        let _ = merged.recv_timeout(Duration::from_millis(50));
    }
}
