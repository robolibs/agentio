use agentio::{AgentBuilder, DirectoryMode, Error};
use peerbus::SecretKey;
use std::collections::HashMap;

fn vars(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let map: HashMap<String, String> = pairs
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
    move |key| map.get(key).cloned()
}

#[test]
fn variables_configure_the_agent() {
    let trusted = SecretKey::generate().public();
    let trusted_did = agentio::did_key::endpoint_to_did_key(&trusted).unwrap();
    let door = SecretKey::generate().public();
    let agent = AgentBuilder::new()
        .env_with(
            "ROBOT_",
            vars(&[
                ("ROBOT_NAME", "env-agent"),
                ("ROBOT_PARTICIPANT", "arm"),
                ("ROBOT_IDENTITY", "random"),
                ("ROBOT_ALLOW", &format!("{trusted_did}, ")),
                ("ROBOT_FRONT_DOOR", &door.to_string()),
                ("ROBOT_RELAY", "0"),
                ("ROBOT_SHM", "off"),
                ("ROBOT_RENDEZVOUS", "no"),
                ("ROBOT_PRESENCE", "false"),
                ("ROBOT_LEASE_MS", "800"),
                ("ROBOT_METADATA", "role = camera; site=lab one"),
                ("ROBOT_BOOTSTRAP", "  "),
            ]),
        )
        .build()
        .unwrap();
    assert_eq!(agent.name(), "env-agent");
    assert_eq!(agent.participant(), Some("arm"));
    assert!(agent.allowed_peers().contains(&trusted));
    assert!(matches!(agent.directory_mode(), DirectoryMode::FrontDoor(id) if *id == door));
    assert!(agent.relay_disabled());
    assert!(agent.shared_memory_disabled());
    assert!(agent.rendezvous_path().is_none());
    assert!(agent.peers().is_empty());
    assert!(agent.bootstrap_peers().is_empty());
    let metadata = agent.metadata();
    assert_eq!(metadata.get("role").map(String::as_str), Some("camera"));
    assert_eq!(metadata.get("site").map(String::as_str), Some("lab one"));
}

#[test]
fn unset_variables_keep_the_builder() {
    let agent = AgentBuilder::new()
        .identity(agentio::IdentitySource::Random)
        .name("env-defaults")
        .no_relay()
        .no_rendezvous()
        .env_with("UNSET", vars(&[("OTHER_NAME", "ignored")]))
        .build()
        .unwrap();
    assert_eq!(agent.name(), "env-defaults");
    assert!(agent.relay_disabled());
    assert!(!agent.shared_memory_disabled());
    assert_eq!(agent.peers().len(), 1);
}

#[test]
fn malformed_variables_fail_the_build_by_name() {
    let result = AgentBuilder::new()
        .env_with(
            "BAD",
            vars(&[
                ("BAD_IDENTITY", "random"),
                ("BAD_RELAY", "maybe"),
                ("BAD_LEASE_MS", "soon"),
                ("BAD_METADATA", "novalue"),
                ("BAD_FRONT_DOOR", "nobody"),
                ("BAD_ALLOW", "not-a-peer"),
            ]),
        )
        .build();
    let Err(Error::Configuration(message)) = result else {
        panic!("malformed variables must fail the build");
    };
    for key in [
        "BAD_RELAY",
        "BAD_LEASE_MS",
        "BAD_METADATA",
        "BAD_FRONT_DOOR",
    ] {
        assert!(message.contains(key), "{key} missing from: {message}");
    }
    assert!(
        AgentBuilder::new()
            .env_with("ID", vars(&[("ID_IDENTITY", "vault:x")]))
            .build()
            .is_err()
    );
}
