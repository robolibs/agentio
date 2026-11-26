use agentio::{Agent, ClientOptions, IdentitySource, LocalConfig, TopicQos};
use datapod::datapod;
use std::time::Duration;

#[datapod(name = "agentio.lag_tick.v1")]
struct LagTick {
    seq: u64,
}

fn one_slot_agent(name: &str) -> Agent {
    Agent::builder()
        .identity(IdentitySource::Random)
        .name(name)
        .local_config(LocalConfig {
            max_subscribers: 1,
            subscriber_buffer: 1,
            history_depth: 1,
            ..LocalConfig::default()
        })
        .no_rendezvous()
        .build()
        .unwrap()
}

fn reliable() -> ClientOptions {
    ClientOptions::new().qos(TopicQos::reliable())
}

#[test]
fn follow_skips_overwritten_samples_and_keeps_its_handle() {
    let agent = one_slot_agent("lag-follow");
    let mut publisher = agent.publish::<LagTick>("/lag/follow").unwrap();
    let mut follow = agent
        .subscribe_follow::<LagTick>("/lag/follow", reliable())
        .unwrap();
    assert!(follow.handle().is_some());

    for seq in 1..=3 {
        publisher.send(&LagTick { seq }).unwrap();
    }
    let seq = follow.take().unwrap().expect("newest sample").header().seq;
    assert_eq!(seq, 3);
    assert_eq!(follow.dropped(), 2);
    assert_eq!(follow.opened(), 1);

    publisher.send(&LagTick { seq: 4 }).unwrap();
    let sample = follow
        .recv_timeout(Duration::from_secs(1))
        .unwrap()
        .expect("next sample");
    assert_eq!(sample.header().seq, 4);
    assert_eq!(follow.opened(), 1);
}

#[test]
fn prefix_member_survives_a_lag() {
    let agent = one_slot_agent("lag-prefix");
    let mut publisher = agent.publish::<LagTick>("/lagp/a").unwrap();
    let mut merged = agent
        .subscribe_prefix::<LagTick>("/lagp", reliable())
        .unwrap();
    assert_eq!(merged.topics(), vec!["/lagp/a".to_string()]);

    for seq in 1..=3 {
        publisher.send(&LagTick { seq }).unwrap();
    }
    let (topic, seq) = merged
        .recv_timeout(Duration::from_secs(1))
        .unwrap()
        .map(|(topic, sample)| (topic, sample.header().seq))
        .expect("newest sample");
    assert_eq!(topic, "/lagp/a");
    assert_eq!(seq, 3);
    assert_eq!(merged.dropped(), 2);

    publisher.send(&LagTick { seq: 4 }).unwrap();
    let (_, sample) = merged
        .recv_timeout(Duration::from_secs(1))
        .unwrap()
        .expect("member still open");
    assert_eq!(sample.header().seq, 4);
}
