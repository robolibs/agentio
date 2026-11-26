use agentio::{Agent, DirectoryEvent, IdentitySource, PeerInfo};
use peerbus::SecretKey;
use std::time::{Duration, Instant};

fn wait_for(mut done: impl FnMut() -> bool, within: Duration) -> bool {
    let deadline = Instant::now() + within;
    while Instant::now() < deadline {
        if done() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    done()
}

#[test]
fn every_agent_lists_itself() {
    let agent = Agent::builder()
        .identity(IdentitySource::Random)
        .name("presence-self")
        .metadata("role", "solo")
        .build()
        .unwrap();
    let peers = agent.peers();
    assert_eq!(peers.len(), 1);
    assert_eq!(peers[0].endpoint_id, agent.endpoint_id());
    assert_eq!(peers[0].name.as_deref(), Some("presence-self"));
    assert_eq!(
        peers[0].metadata.get("role").map(String::as_str),
        Some("solo")
    );
    assert!(agent.topics("/").unwrap().is_empty());
}

#[test]
fn peers_join_update_and_leave() {
    let server_key = SecretKey::generate();
    let client_key = SecretKey::generate();
    let server_id = server_key.public();
    let server = Agent::builder()
        .identity(server_key)
        .name("presence-server")
        .allow_peer(client_key.public())
        .lease_duration(Duration::from_millis(400))
        .build()
        .unwrap();
    let client = Agent::builder()
        .identity(client_key)
        .name("presence-client")
        .bootstrap([server_id])
        .allow_peer(server_id)
        .lease_duration(Duration::from_millis(300))
        .build()
        .unwrap();
    let watch = client.watch_peers().unwrap();
    let client_id = client.endpoint_id();
    assert!(wait_for(
        || server
            .peers()
            .iter()
            .any(|peer| peer.endpoint_id == client_id),
        Duration::from_secs(5)
    ));
    assert!(wait_for(
        || client
            .peers()
            .iter()
            .any(|peer| peer.endpoint_id == server_id),
        Duration::from_secs(5)
    ));

    server.set_metadata("state", "busy");
    let updated = wait_for(
        || {
            client
                .peers()
                .iter()
                .any(|peer| peer.metadata.get("state").map(String::as_str) == Some("busy"))
        },
        Duration::from_secs(5),
    );
    assert!(updated, "metadata change did not reach the client");

    drop(server);
    let deadline = Instant::now() + Duration::from_secs(5);
    let left = loop {
        let event = watch
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .expect("server never left");
        if event.entry().endpoint_id() == server_id && !event.is_live() {
            break event;
        }
    };
    assert!(matches!(
        left,
        DirectoryEvent::Withdrawn(_) | DirectoryEvent::Expired(_)
    ));
    assert!(PeerInfo::from_entry(left.entry()).is_some());
    assert!(
        !client
            .peers()
            .iter()
            .any(|peer| peer.endpoint_id == server_id)
    );
}

#[test]
fn no_presence_keeps_an_agent_unlisted() {
    let agent = Agent::builder()
        .identity(IdentitySource::Random)
        .no_presence()
        .build()
        .unwrap();
    assert!(agent.peers().is_empty());
}

#[datapod::datapod(name = "agentio.named_ping.v1")]
struct NamedPing {
    value: u64,
}

#[test]
fn peers_are_found_and_dialled_by_name() {
    let seed = Agent::builder()
        .identity(IdentitySource::Random)
        .name("names-seed")
        .allow_any_peer()
        .no_rendezvous()
        .build()
        .unwrap();
    let machine = Agent::builder()
        .identity(IdentitySource::Random)
        .name("names/eve")
        .allow_any_peer()
        .no_rendezvous()
        .bootstrap([seed.endpoint_addr()])
        .build()
        .unwrap();
    let _ping = machine
        .serve("/names/eve/ping", |ping: NamedPing| NamedPing {
            value: ping.value + 1,
        })
        .unwrap();
    let client = Agent::builder()
        .identity(IdentitySource::Random)
        .name("names-client")
        .allow_any_peer()
        .no_rendezvous()
        .bootstrap([seed.endpoint_addr()])
        .build()
        .unwrap();

    let eve = client
        .wait_for_peer("names/eve", Duration::from_secs(10))
        .unwrap();
    assert_eq!(eve.endpoint_id, machine.endpoint_id());
    assert_eq!(client.peers_named("names/eve").len(), 1);
    assert_eq!(
        client
            .peer_named("names-client")
            .map(|peer| peer.endpoint_id),
        Some(client.endpoint_id())
    );

    let mut ping = client
        .by_name("names/eve")
        .unwrap()
        .req_client::<NamedPing, NamedPing>("/names/eve/ping")
        .unwrap();
    assert_eq!(
        ping.call(&NamedPing { value: 1 }).unwrap().header().value,
        2
    );

    assert!(client.peer_named("names/nobody").is_none());
    assert!(client.by_name("names/nobody").is_err());
    let started = Instant::now();
    assert!(
        client
            .wait_for_peer("names/nobody", Duration::from_millis(300))
            .is_err()
    );
    assert!(started.elapsed() < Duration::from_secs(2));
}
