use agentio::{Agent, ClientOptions, Error, HostOptions, IdentitySource};
use datapod::datapod;
use std::time::{Duration, Instant};

#[datapod(name = "agentio.standby_answer.v1")]
struct Answer {
    from: u64,
}

fn member(name: &str, hub: Option<&Agent>) -> Agent {
    let mut builder = Agent::builder()
        .identity(IdentitySource::Random)
        .name(name)
        .allow_any_peer()
        .lease_duration(Duration::from_millis(600))
        .control_timeout(Duration::from_secs(2));
    if let Some(hub) = hub {
        builder = builder.bootstrap([hub.endpoint_id()]);
    }
    builder.build().unwrap()
}

#[test]
fn standby_takes_over_when_the_primary_goes_away() {
    let hub = member("standby-hub", None);
    let primary = member("standby-primary", Some(&hub));
    let backup = member("standby-backup", Some(&hub));
    let client = member("standby-client", Some(&hub));

    let primary_service = primary
        .serve("/standby/answer", |_: Answer| Answer { from: 1 })
        .unwrap();
    let seen = backup
        .wait_for_topic("/standby/answer", Duration::from_secs(5))
        .unwrap();
    assert_eq!(seen.endpoint_id(), primary.endpoint_id());
    assert!(matches!(
        backup.req_server::<Answer, Answer>("/standby/answer"),
        Err(Error::OwnershipConflict { .. })
    ));
    let standby = backup
        .serve_with(
            "/standby/answer",
            &HostOptions::new().standby(),
            |_: Answer| Answer { from: 2 },
        )
        .unwrap();

    let mut caller = client
        .req_client_follow::<Answer, Answer>(
            "/standby/answer",
            ClientOptions::new().wait(Duration::from_secs(5)),
        )
        .unwrap();
    let first = caller
        .call(&Answer { from: 0 }, Duration::from_secs(5))
        .unwrap();
    assert_eq!(first.header().from, 1);

    drop(primary_service);
    drop(primary);
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(answer) = caller.call(&Answer { from: 0 }, Duration::from_secs(2))
            && answer.header().from == 2
        {
            break;
        }
        assert!(Instant::now() < deadline, "standby never took over");
    }
    assert_eq!(
        client
            .directory()
            .lookup("/standby/answer")
            .unwrap()
            .endpoint_id(),
        backup.endpoint_id()
    );
    drop(standby);
}

#[test]
fn standby_without_a_rival_hosts_at_once() {
    let agent = member("standby-alone", None);
    let handle = agent
        .req_server_with::<Answer, Answer>("/standby/alone", &HostOptions::new().standby())
        .unwrap();
    assert!(handle.is_active());
}
