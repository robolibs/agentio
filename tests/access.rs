use agentio::{Agent, ClientOptions, HostOptions};
use datapod::datapod;
use peerbus::SecretKey;
use std::time::{Duration, Instant};

#[datapod(name = "agentio.guarded_sample.v1")]
struct Guarded {
    value: u64,
}

fn quic(key: SecretKey, name: &str) -> agentio::AgentBuilder {
    Agent::builder()
        .identity(key)
        .name(name)
        .skip_shm()
        .control_timeout(Duration::from_secs(3))
}

fn received(
    publisher: &mut agentio::Registered<peerbus::Publisher<Guarded>>,
    subscriber: &mut peerbus::Subscriber<Guarded>,
    within: Duration,
) -> bool {
    let deadline = Instant::now() + within;
    while Instant::now() < deadline {
        publisher.send(&Guarded { value: 1 }).unwrap();
        if let Ok(Some(_)) = subscriber.recv_timeout(Duration::from_millis(100)) {
            return true;
        }
    }
    false
}

#[test]
fn revoked_peer_loses_its_subscription_and_cannot_return() {
    let server_key = SecretKey::generate();
    let client_key = SecretKey::generate();
    let client_id = client_key.public();
    let server = quic(server_key.clone(), "guard-server")
        .allow_peer(client_id)
        .build()
        .unwrap();
    let client = quic(client_key, "guard-client")
        .bootstrap([server.endpoint_addr()])
        .allow_peer(server_key.public())
        .build()
        .unwrap();
    let mut publisher = server.publish::<Guarded>("/guard/stream").unwrap();
    let mut subscriber = client.subscribe::<Guarded>("/guard/stream").unwrap();
    assert!(received(
        &mut publisher,
        &mut subscriber,
        Duration::from_secs(5)
    ));

    assert!(server.revoke_peer(client_id).unwrap());
    assert!(!server.allows_peer(&client_id));
    assert!(server.allowed_peers().is_empty());
    let mut drained = 0;
    while let Ok(Some(_)) = subscriber.recv_timeout(Duration::from_millis(200)) {
        drained += 1;
        assert!(drained < 100, "revoked subscription kept delivering");
    }
    assert!(!received(
        &mut publisher,
        &mut subscriber,
        Duration::from_secs(1)
    ));
    assert!(!server.revoke_peer(client_id).unwrap());
}

#[test]
fn restricted_topic_admits_only_listed_peers() {
    let server_key = SecretKey::generate();
    let friend_key = SecretKey::generate();
    let stranger_key = SecretKey::generate();
    let friend_id = friend_key.public();
    let server = quic(server_key.clone(), "gate-server")
        .allow_any_peer()
        .build()
        .unwrap();
    let options = HostOptions::new().allow_only([friend_id]);
    let _service = server
        .req_server_with::<Guarded, Guarded>("/gate/secret", &options)
        .unwrap();
    let service = std::thread::spawn({
        let server = server.clone();
        move || {
            let doubled = server
                .serve("/gate/open", |request: Guarded| Guarded {
                    value: request.value * 2,
                })
                .unwrap();
            std::thread::sleep(Duration::from_secs(8));
            drop(doubled);
        }
    });
    assert!(server.topic_allows("/gate/secret", &friend_id));
    assert!(!server.topic_allows("/gate/secret", &stranger_key.public()));

    let stranger = quic(stranger_key, "gate-stranger")
        .bootstrap([server.endpoint_addr()])
        .allow_peer(server_key.public())
        .build()
        .unwrap();
    let wait = ClientOptions::new().wait(Duration::from_secs(5));
    let mut refused = stranger
        .req_client_with::<Guarded, Guarded>("/gate/secret", &wait)
        .unwrap();
    let outcome = refused.call(&Guarded { value: 1 });
    assert!(outcome.is_err(), "stranger reached a restricted topic");
    let open: Guarded = stranger
        .call("/gate/open", &Guarded { value: 4 }, Duration::from_secs(5))
        .unwrap();
    assert_eq!(open.value, 8);

    server.unrestrict_topic("/gate/secret").unwrap();
    assert!(server.topic_allows("/gate/secret", &friend_id));
    let _ = service.join();
}
