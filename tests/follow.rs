use agentio::{Agent, ClientOptions, IdentitySource};
use datapod::datapod;
use peerbus::SecretKey;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

#[datapod(name = "agentio.followed_sample.v1")]
struct FollowedSample {
    generation: u64,
}

#[datapod(name = "agentio.followed_request.v1")]
struct FollowedRequest {
    value: u64,
}

fn host(key: &SecretKey, client: &SecretKey) -> Agent {
    Agent::builder()
        .identity(key.clone())
        .name("follow-host")
        .allow_peer(client.public())
        .build()
        .unwrap()
}

fn client(key: &SecretKey, host: &SecretKey) -> Agent {
    Agent::builder()
        .identity(key.clone())
        .name("follow-client")
        .bootstrap([host.public()])
        .allow_peer(host.public())
        .lease_duration(Duration::from_millis(300))
        .control_timeout(Duration::from_secs(2))
        .build()
        .unwrap()
}

/// Publish `generation` until the follower reports it or `within` passes.
fn delivered(
    publisher: &mut agentio::Registered<peerbus::Publisher<FollowedSample>>,
    follower: &mut agentio::Follow<peerbus::Subscriber<FollowedSample>>,
    generation: u64,
    within: Duration,
) -> bool {
    let deadline = Instant::now() + within;
    while Instant::now() < deadline {
        publisher.send(&FollowedSample { generation }).unwrap();
        if let Ok(Some(sample)) = follower.recv_timeout(Duration::from_millis(100))
            && sample.header().generation == generation
        {
            return true;
        }
    }
    false
}

#[test]
fn subscriber_follows_an_owner_that_restarts() {
    let host_key = SecretKey::generate();
    let client_key = SecretKey::generate();
    let first = host(&host_key, &client_key);
    let mut publisher = first.publish::<FollowedSample>("/follow/stream").unwrap();
    let client = client(&client_key, &host_key);
    let options = ClientOptions::new().wait(Duration::from_secs(5));
    let mut follower = client
        .subscribe_follow::<FollowedSample>("/follow/stream", options)
        .unwrap();
    assert!(delivered(
        &mut publisher,
        &mut follower,
        1,
        Duration::from_secs(5)
    ));
    let first_instance = follower.entry().unwrap().instance();

    drop(publisher);
    drop(first);
    let second = host(&host_key, &client_key);
    let mut publisher = second.publish::<FollowedSample>("/follow/stream").unwrap();
    assert!(
        delivered(&mut publisher, &mut follower, 2, Duration::from_secs(10)),
        "follower did not reopen: {:?}",
        follower.last_error()
    );
    assert_ne!(follower.entry().unwrap().instance(), first_instance);
    assert!(follower.opened() >= 2);
}

#[test]
fn req_client_follows_a_restarted_service() {
    let host_key = SecretKey::generate();
    let client_key = SecretKey::generate();
    let serve = |agent: &Agent, offset: u64, stop: Arc<AtomicBool>| {
        let mut server = agent
            .req_server::<FollowedRequest, FollowedRequest>("/follow/double")
            .unwrap();
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                match server.recv_timeout(Duration::from_millis(20)) {
                    Ok(Some((request, reply))) => {
                        let value = request.header().value * 2 + offset;
                        let _ = reply.respond(&FollowedRequest { value });
                    }
                    Ok(None) => {}
                    Err(_) => return,
                }
            }
        })
    };
    let first_stop = Arc::new(AtomicBool::new(false));
    let first = host(&host_key, &client_key);
    let first_thread = serve(&first, 0, first_stop.clone());
    let client = client(&client_key, &host_key);
    let mut caller = client
        .req_client_follow::<FollowedRequest, FollowedRequest>(
            "/follow/double",
            ClientOptions::new().wait(Duration::from_secs(5)),
        )
        .unwrap();
    let answer = caller
        .call(&FollowedRequest { value: 21 }, Duration::from_secs(5))
        .unwrap();
    assert_eq!(answer.header().value, 42);

    first_stop.store(true, Ordering::Relaxed);
    let _ = first_thread.join();
    drop(first);
    let second = host(&host_key, &client_key);
    let second_stop = Arc::new(AtomicBool::new(false));
    let second_thread = serve(&second, 1, second_stop.clone());
    let deadline = Instant::now() + Duration::from_secs(10);
    let value = loop {
        if let Ok(answer) = caller.call(&FollowedRequest { value: 21 }, Duration::from_secs(2))
            && answer.header().value == 43
        {
            break answer.header().value;
        }
        assert!(
            Instant::now() < deadline,
            "caller never reached the restart"
        );
    };
    assert_eq!(value, 43);
    second_stop.store(true, Ordering::Relaxed);
    let _ = second_thread.join();
}

#[test]
fn follower_without_an_owner_does_not_block() {
    let agent = Agent::builder()
        .identity(IdentitySource::Random)
        .build()
        .unwrap();
    let started = Instant::now();
    let mut follower = agent
        .subscribe_follow::<FollowedSample>("/follow/nobody", ClientOptions::new())
        .unwrap();
    assert!(follower.take().unwrap().is_none());
    assert!(follower.handle().is_none());
    assert!(started.elapsed() < Duration::from_millis(500));
}
