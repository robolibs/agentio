use agentio::{Agent, IdentitySource, Trust};
use datapod::datapod;
use std::time::Duration;

#[datapod(name = "agentio.trusted_ping.v1")]
struct TrustedPing {
    value: u64,
}

fn member(name: &str, trust: &Trust) -> Agent {
    Agent::builder()
        .identity(IdentitySource::Random)
        .name(name)
        .skip_shm()
        .no_rendezvous()
        .trust(trust)
        .build()
        .unwrap()
}

#[test]
fn trust_reaches_every_member_and_late_joiners() {
    let outsider = Agent::builder()
        .identity(IdentitySource::Random)
        .name("trust-outsider")
        .skip_shm()
        .no_rendezvous()
        .allow_any_peer()
        .build()
        .unwrap();
    let outsider_id = outsider.endpoint_id();
    let trust = Trust::new();
    let host = member("trust-host", &trust);
    let machine = member("trust-machine", &trust);
    assert_eq!(trust.members(), 2);
    assert!(!host.allows_peer(&outsider_id));
    assert!(!machine.allows_peer(&outsider_id));

    assert_eq!(
        trust.allow(outsider.did_key().unwrap()).unwrap(),
        outsider_id
    );
    assert!(trust.contains(&outsider_id));
    assert!(host.allows_peer(&outsider_id));
    assert!(machine.allows_peer(&outsider_id));
    assert!(machine.allowed_peers().contains(&outsider_id));

    let late = member("trust-late", &trust);
    assert!(late.allows_peer(&outsider_id));
    assert_eq!(trust.members(), 3);

    let _ping = late
        .serve("/trust/ping", |ping: TrustedPing| TrustedPing {
            value: ping.value * 10,
        })
        .unwrap();
    late.wait_for_direct_addresses(Duration::from_secs(5)).ok();
    outsider.add_peer_addr(late.endpoint_addr());
    let mut client = outsider
        .by_id(late.endpoint_id())
        .unwrap()
        .req_client::<TrustedPing, TrustedPing>("/trust/ping")
        .unwrap();
    assert_eq!(
        client
            .call(&TrustedPing { value: 4 })
            .unwrap()
            .header()
            .value,
        40
    );

    assert!(trust.revoke(outsider_id).unwrap());
    assert!(!trust.revoke(outsider_id).unwrap());
    assert!(!host.allows_peer(&outsider_id));
    assert!(!late.allows_peer(&outsider_id));

    trust.leave(&host);
    trust.allow(outsider_id).unwrap();
    assert!(!host.allows_peer(&outsider_id));
    assert!(machine.allows_peer(&outsider_id));

    drop(machine);
    assert_eq!(trust.members(), 1);
    assert_eq!(trust.peers(), vec![outsider_id]);
    assert!(format!("{trust:?}").ends_with("members: 1 }"));
}
