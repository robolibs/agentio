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
