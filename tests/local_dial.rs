use agentio::{Agent, Error, IdentitySource, find_local};
use datapod::datapod;
use std::time::Duration;

#[datapod(name = "agentio.dialed_sample.v1")]
struct DialedSample {
    value: u64,
}

fn unique(name: &str) -> String {
    format!(
        "{name}-{}-{}",
        std::process::id(),
        agentio::directory::unix_time_ms()
    )
}

#[test]
fn local_seed_is_found_by_name_with_its_address() {
    let name = unique("dial-seed");
    let server = Agent::builder()
        .identity(IdentitySource::Random)
        .name(&name)
        .allow_any_peer()
        .build()
        .unwrap();
    let client = Agent::builder()
        .identity(IdentitySource::Random)
        .name(unique("dial-client"))
        .bootstrap_local(&name)
        .allow_local(&name)
        .build()
        .unwrap();
    assert_eq!(client.bootstrap_peers(), [server.endpoint_id()]);
    assert_eq!(client.allowed_peers(), vec![server.endpoint_id()]);
    assert!(client.peer_addr(&server.endpoint_id()).is_some());
}

#[test]
fn missing_local_agent_fails_the_build() {
    let result = Agent::builder()
        .identity(IdentitySource::Random)
        .bootstrap_local(&unique("nobody-here"))
        .build();
    assert!(matches!(result, Err(Error::Configuration(_))));
}

#[test]
fn metadata_reaches_the_rendezvous_record() {
    let name = unique("dial-meta");
    let agent = Agent::builder()
        .identity(IdentitySource::Random)
        .name(&name)
        .metadata("version", "1.2.3")
        .build()
        .unwrap();
    let record = find_local(&name).expect("rendezvous record");
    assert_eq!(
        record.metadata.get("version").map(String::as_str),
        Some("1.2.3")
    );
    agent.set_metadata("role", "planner");
    let record = find_local(&name).expect("rendezvous record");
    assert_eq!(
        record.metadata.get("role").map(String::as_str),
        Some("planner")
    );
    assert_eq!(agent.metadata().len(), 2);
}

/// No relay, no rendezvous, no shared memory: the only way to reach the
/// server is the address its seed entry and its signed records carry.
#[test]
fn signed_and_seed_addresses_reach_a_peer_without_discovery() {
    let server = Agent::builder()
        .identity(IdentitySource::Random)
        .name("addr-server")
        .allow_any_peer()
        .no_relay()
        .skip_shm()
        .no_rendezvous()
        .build()
        .unwrap();
    server
        .wait_for_direct_addresses(Duration::from_secs(5))
        .unwrap();
    let client = Agent::builder()
        .identity(IdentitySource::Random)
        .name("addr-client")
        .allow_any_peer()
        .no_relay()
        .skip_shm()
        .no_rendezvous()
        .bootstrap([server.endpoint_addr()])
        .build()
        .unwrap();
    let mut publisher = server.publish::<DialedSample>("/dialed/sample").unwrap();
    let mut subscriber = client.subscribe::<DialedSample>("/dialed/sample").unwrap();
    let entry = client.directory().lookup("/dialed/sample").unwrap();
    assert!(entry.addr().is_some_and(|addr| !addr.is_empty()));
    let mut received = None;
    for _ in 0..40 {
        publisher.send(&DialedSample { value: 9 }).unwrap();
        if let Some(sample) = subscriber.recv_timeout(Duration::from_millis(250)).unwrap() {
            received = Some(sample.header().value);
            break;
        }
    }
    assert_eq!(received, Some(9));
}

/// More co-located agents than peerbus's default producer cap all reach one seed's resolver.
#[test]
fn many_local_agents_share_one_seed() {
    let hub = Agent::builder()
        .identity(IdentitySource::Random)
        .name(unique("crowded-hub"))
        .allow_any_peer()
        .build()
        .unwrap();
    let clients: Vec<_> = (0..6)
        .map(|index| {
            Agent::builder()
                .identity(IdentitySource::Random)
                .name(unique(&format!("crowd-{index}")))
                .allow_any_peer()
                .bootstrap([hub.endpoint_id()])
                .build()
                .unwrap()
        })
        .collect();
    for client in &clients {
        client.reconcile_now().unwrap();
        assert!(
            client
                .peers()
                .iter()
                .any(|peer| peer.endpoint_id == hub.endpoint_id())
        );
    }
}
