use agentio::{Agent, DatapodMsg, IdentitySource};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

const IDENTITY: &str = "agentio-cli-test";

fn cli(args: &[&str]) -> (bool, String, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_agentio"))
        .args(args)
        .output()
        .expect("agentio binary runs");
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[test]
fn cli_reads_and_drives_a_live_composition() {
    let keys = tempfile::tempdir().unwrap();
    let rendezvous = tempfile::tempdir().unwrap();
    // SAFETY: set before any agent or child process starts; no other thread reads them yet.
    unsafe {
        std::env::set_var("AGENTIO_KEYS_DIR", keys.path());
        std::env::set_var("AGENTIO_RENDEZVOUS_DIR", rendezvous.path());
    }

    let (ok, did, _) = cli(&["did", "--identity", IDENTITY]);
    assert!(ok);
    let did = did.trim().to_string();
    assert!(did.starts_with("did:key:"));

    let seed = Agent::builder()
        .identity(IdentitySource::Random)
        .name("cli-seed")
        .allow_peer(did.as_str())
        .metadata("role", "seed")
        .build()
        .unwrap();
    let mut publisher = seed.publish::<DatapodMsg>("/cli/stream").unwrap();
    let _echo = seed
        .serve("/cli/echo", |request: DatapodMsg| request)
        .unwrap();
    let running = Arc::new(AtomicBool::new(true));
    let feeding = {
        let running = running.clone();
        std::thread::spawn(move || {
            let mut seq = 0u8;
            while running.load(Ordering::Relaxed) {
                let _ = publisher.send(&DatapodMsg::new(0x10, vec![seq; 4]));
                seq = seq.wrapping_add(1);
                std::thread::sleep(Duration::from_millis(10));
            }
        })
    };
    let common = ["--seed", "cli-seed", "--identity", IDENTITY];
    let run = |command: &[&str]| {
        let mut args = command.to_vec();
        args.extend_from_slice(&common);
        let (ok, out, err) = cli(&args);
        assert!(ok, "agentio {command:?} failed: {err}");
        out
    };

    let (ok, agents, _) = cli(&["agents"]);
    assert!(ok);
    assert!(agents.contains("cli-seed") && agents.contains("role=seed"));
    assert!(run(&["topics"]).contains("/cli/stream"));
    assert!(run(&["topics", "/cli"]).contains("/cli/echo"));
    assert!(run(&["peers"]).contains("cli-seed"));
    let echoed = run(&["echo", "/cli/stream", "--count", "2"]);
    assert_eq!(echoed.lines().count(), 2, "echo printed: {echoed}");
    assert!(echoed.contains("type=0x0000000000000010"));
    let called = run(&["call", "/cli/echo", "--type-hash", "0x22", "--hex", "0a0b"]);
    assert!(
        called.contains("type=0x0000000000000022"),
        "call printed: {called}"
    );
    let bag = keys.path().join("cli.bag");
    let bag = bag.to_str().unwrap();
    let recorded = run(&["record", "/cli", "--out", bag, "--for", "1"]);
    assert!(
        recorded.starts_with("recorded "),
        "record printed: {recorded}"
    );
    assert!(!recorded.starts_with("recorded 0 "));
    assert!(run(&["health"]).contains("stale seeds            0"));

    let (ok, _, err) = cli(&["nonsense"]);
    assert!(!ok && err.contains("unknown command"));

    running.store(false, Ordering::Relaxed);
    let _ = feeding.join();
}
