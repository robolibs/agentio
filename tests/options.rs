use agentio::{
    Agent, ClientOptions, Delivery, DirectoryMode, HostOptions, IdentitySource, TopicQos,
};
use datapod::datapod;
use std::time::{Duration, Instant};

#[datapod(name = "agentio.optioned_sample.v1")]
struct OptionedSample {
    value: u64,
}

fn pair(name: &str) -> (Agent, Agent) {
    let server = Agent::builder()
        .identity(IdentitySource::Random)
        .name(format!("{name}-server"))
        .directory(DirectoryMode::Replicated)
        .allow_any_peer()
        .build()
        .unwrap();
    let client = Agent::builder()
        .identity(IdentitySource::Random)
        .name(format!("{name}-client"))
        .directory(DirectoryMode::Replicated)
        .allow_any_peer()
        .bootstrap([server.endpoint_id()])
        .control_timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    (server, client)
}

#[test]
fn hosts_advertise_qos_and_metadata() {
    let (server, client) = pair("advertise");
    let options = HostOptions::new()
        .qos(TopicQos::latest().with_subscriber_queue(4))
        .meta("unit", "m/s")
        .meta("unit", "km/h");
    let mut publisher = server
        .publish_with::<OptionedSample>("/options/speed", &options)
        .unwrap();
    let mut subscriber = client
        .subscribe_with::<OptionedSample>("/options/speed", &ClientOptions::new())
        .unwrap();
    let entry = client.directory().lookup("/options/speed").unwrap();
    let qos = entry.qos().expect("advertised qos");
    assert_eq!(qos.delivery, Delivery::Latest);
    assert_eq!(qos.subscriber_queue, 4);
    assert_eq!(entry.meta_value("unit"), Some("km/h"));
    assert_eq!(entry.meta().len(), 1);
    let mut received = None;
    for _ in 0..20 {
        publisher.send(&OptionedSample { value: 3 }).unwrap();
        if let Some(sample) = subscriber.recv_timeout(Duration::from_millis(200)).unwrap() {
            received = Some(sample.header().value);
            break;
        }
    }
    assert_eq!(received, Some(3));
}

#[test]
fn waiting_client_resolves_an_owner_that_appears_later() {
    let (server, client) = pair("late-owner");
    let waiting = std::thread::spawn(move || {
        let options = ClientOptions::new().wait(Duration::from_secs(8));
        client
            .subscribe_with::<OptionedSample>("/options/late", &options)
            .map(|_| ())
    });
    std::thread::sleep(Duration::from_millis(500));
    let _publisher = server.publish::<OptionedSample>("/options/late").unwrap();
    let outcome = waiting.join().unwrap();
    assert!(outcome.is_ok(), "waiting subscribe failed: {outcome:?}");
}

#[test]
fn client_without_wait_fails_within_its_control_timeout() {
    let (_server, client) = pair("no-wait");
    let started = Instant::now();
    assert!(
        client
            .subscribe::<OptionedSample>("/options/missing")
            .is_err()
    );
    assert!(started.elapsed() < Duration::from_secs(3));
}

#[test]
fn wait_for_topic_sees_a_remote_record() {
    let (server, client) = pair("wait-topic");
    let _publisher = server.publish::<OptionedSample>("/options/any").unwrap();
    let entry = client
        .wait_for_topic("/options/any", Duration::from_secs(5))
        .unwrap();
    assert_eq!(entry.endpoint_id(), server.endpoint_id());
    assert!(
        client
            .wait_for_topic("/options/never", Duration::from_millis(300))
            .is_err()
    );
}
