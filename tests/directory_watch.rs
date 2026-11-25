use agentio::{Agent, DirectoryEvent, Error, IdentitySource};
use datapod::datapod;
use peerbus::SecretKey;
use std::time::{Duration, Instant};

#[datapod(name = "agentio.watched_sample.v1")]
struct WatchedSample {
    value: u64,
}

fn next_event(watch: &agentio::DirectoryWatch, within: Duration) -> Option<DirectoryEvent> {
    watch.recv_timeout(within)
}

#[test]
fn remote_topic_is_seen_appearing_and_disappearing() {
    let server_key = SecretKey::generate();
    let client_key = SecretKey::generate();
    let server_id = server_key.public();
    let server = Agent::builder()
        .identity(server_key)
        .name("watched-server")
        .allow_peer(client_key.public())
        .lease_duration(Duration::from_millis(600))
        .build()
        .unwrap();
    let client = Agent::builder()
        .identity(client_key)
        .name("watching-client")
        .bootstrap([server_id])
        .allow_peer(server_id)
        .lease_duration(Duration::from_millis(300))
        .build()
        .unwrap();
    let watch = client.watch("/watched").unwrap();

    let publisher = server.publish::<WatchedSample>("/watched/a").unwrap();
    let added = next_event(&watch, Duration::from_secs(5)).expect("added event");
    assert!(matches!(&added, DirectoryEvent::Added(entry) if entry.topic() == "/watched/a"));
    assert_eq!(added.entry().endpoint_id(), server_id);
    assert_eq!(client.topics("/watched").unwrap().len(), 1);

    drop(publisher);
    let started = Instant::now();
    let gone = loop {
        match next_event(&watch, Duration::from_secs(5)) {
            Some(event) if !event.is_live() => break event,
            Some(_) => continue,
            None => panic!("no removal event after {:?}", started.elapsed()),
        }
    };
    assert!(matches!(
        gone,
        DirectoryEvent::Withdrawn(_) | DirectoryEvent::Expired(_)
    ));
    assert!(client.topics("/watched").unwrap().is_empty());
}

#[test]
fn listing_and_watching_follow_segment_prefixes() {
    let agent = Agent::builder()
        .identity(IdentitySource::Random)
        .name("prefix-lister")
        .build()
        .unwrap();
    let watch = agent.watch("/sensors").unwrap();
    let _imu = agent.publish::<WatchedSample>("/sensors/imu").unwrap();
    let _other = agent.publish::<WatchedSample>("/sensorsx").unwrap();
    let topics: Vec<_> = agent
        .topics("/sensors")
        .unwrap()
        .iter()
        .map(|entry| entry.topic().to_string())
        .collect();
    assert_eq!(topics, ["/sensors/imu"]);
    let events = watch.drain();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].entry().topic(), "/sensors/imu");
}

#[test]
fn reserved_prefix_cannot_be_hosted() {
    let agent = Agent::builder()
        .identity(IdentitySource::Random)
        .build()
        .unwrap();
    let result = agent.publish::<WatchedSample>("/__agentio/fake");
    assert!(matches!(result, Err(Error::InvalidTopic { .. })));
}
