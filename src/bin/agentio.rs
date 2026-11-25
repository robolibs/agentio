//! `agentio`: look at and drive a live agentio composition from a shell.

use agentio::bag::{BagReader, Player, Recorder};
use agentio::{
    Agent, ClientOptions, DatapodMsg, DirectoryEvent, ExchangeKind, IdentitySource, LocalAgent,
    PeerInfo, TopicEntry, did_key, find_local, find_local_did, local_agents, resolve_identity,
};
use peerbus::{RawMsg, wire_type_hash};
use std::collections::{BTreeMap, HashSet};
use std::process::ExitCode;
use std::time::{Duration, Instant};

const DEFAULT_IDENTITY: &str = "agentio-cli";

const USAGE: &str = "\
agentio <command> [arguments] [options]

commands:
  agents                         live agents on this host
  did                            this CLI's did:key (allow it on your seeds)
  peers                          agents of the composition
  topics [PREFIX]                topics of the composition
  watch [PREFIX]                 stream directory changes
  echo TOPIC                     print samples of a DatapodMsg or RawMsg topic
  hz TOPIC                       measure a topic's rate
  call TOPIC --hex BYTES         one req/res call; --type-hash H (DatapodMsg) or --kind K (RawMsg)
  record PREFIX --out FILE       record DatapodMsg and RawMsg topics under PREFIX
  play FILE                      replay a bag's DatapodMsg and RawMsg topics
  health                         directory control-plane counters

options:
  --seed NAME|DID      directory seed, repeatable; default: every live local agent
  --front-door NAME|DID  use one seed as the directory authority
  --identity NAME      persisted identity of this CLI (default agentio-cli)
  --quic               skip shared memory
  --for SECS           stop after SECS (watch, echo, hz, record)
  --count N            stop after N items (watch, echo)
  --speed X            replay speed factor, 0 for as fast as possible (play)
  --allow NAME|DID     peer allowed to subscribe to replayed topics, repeatable (play)
  --allow-any          let any peer subscribe to replayed topics (play)
  --wait SECS          pause before replaying so subscribers can connect (play)
";

struct Args {
    positional: Vec<String>,
    options: BTreeMap<String, Vec<String>>,
    switches: HashSet<String>,
}

impl Args {
    fn parse(raw: impl Iterator<Item = String>) -> Result<Self, String> {
        const SWITCHES: [&str; 3] = ["--quic", "--allow-any", "--help"];
        let mut args = Self {
            positional: Vec::new(),
            options: BTreeMap::new(),
            switches: HashSet::new(),
        };
        let mut raw = raw.peekable();
        while let Some(arg) = raw.next() {
            if SWITCHES.contains(&arg.as_str()) {
                args.switches.insert(arg);
            } else if arg.starts_with("--") {
                let value = raw.next().ok_or_else(|| format!("{arg} needs a value"))?;
                args.options.entry(arg).or_default().push(value);
            } else {
                args.positional.push(arg);
            }
        }
        Ok(args)
    }

    fn one(&self, name: &str) -> Option<&str> {
        self.options
            .get(name)
            .and_then(|values| values.last())
            .map(String::as_str)
    }

    fn all(&self, name: &str) -> &[String] {
        self.options.get(name).map(Vec::as_slice).unwrap_or(&[])
    }

    fn number<T: std::str::FromStr>(&self, name: &str) -> Result<Option<T>, String> {
        self.one(name)
            .map(|text| {
                text.parse()
                    .map_err(|_| format!("{name} {text} is not a number"))
            })
            .transpose()
    }

    fn duration(&self, name: &str) -> Result<Option<Duration>, String> {
        Ok(self.number::<f64>(name)?.map(Duration::from_secs_f64))
    }

    fn positional(&self, index: usize, what: &str) -> Result<&str, String> {
        self.positional
            .get(index)
            .map(String::as_str)
            .ok_or_else(|| format!("missing {what}"))
    }
}

type Outcome = Result<(), String>;

fn fail(error: impl std::fmt::Display) -> String {
    error.to_string()
}

/// A local agent named or identified by `text`; a bare `did:key` of a remote agent has no address.
fn local_or_did(text: &str) -> Result<(String, Option<LocalAgent>), String> {
    if let Some(agent) = find_local(text) {
        return Ok((agent.did.clone(), Some(agent)));
    }
    let id = did_key::did_key_to_endpoint(text)
        .map_err(|_| format!("no local agent and no did:key: {text}"))?;
    let did = did_key::endpoint_to_did_key(&id).map_err(fail)?;
    Ok((did.clone(), find_local_did(&did)))
}

fn join(args: &Args) -> Result<Agent, String> {
    let identity = args.one("--identity").unwrap_or(DEFAULT_IDENTITY);
    let mut builder = Agent::builder()
        .identity(IdentitySource::Name(identity.to_string()))
        .name(identity)
        .no_rendezvous()
        .no_presence();
    if args.switches.contains("--quic") {
        builder = builder.skip_shm();
    }
    let mut seeds = Vec::new();
    if let Some(front) = args.one("--front-door") {
        seeds.push(local_or_did(front)?);
    }
    for seed in args.all("--seed") {
        seeds.push(local_or_did(seed)?);
    }
    if seeds.is_empty() {
        seeds = local_agents()
            .into_iter()
            .map(|agent| (agent.did.clone(), Some(agent)))
            .collect();
    }
    if seeds.is_empty() {
        return Err("no seed: pass --seed, or start an agent on this host".to_string());
    }
    for (did, local) in &seeds {
        let id = did_key::did_key_to_endpoint(did).map_err(fail)?;
        builder = match local {
            Some(local) => builder.bootstrap([local.clone()]),
            None => builder.bootstrap([id]),
        };
        builder = builder.allow_peer(id);
    }
    if let Some(front) = args.one("--front-door") {
        let (did, _) = local_or_did(front)?;
        let id = did_key::did_key_to_endpoint(&did).map_err(fail)?;
        builder = builder.directory(agentio::DirectoryMode::FrontDoor(id));
    }
    let agent = builder.build().map_err(fail)?;
    if let Err(error) = agent.reconcile_now() {
        let did = agent.did_key().unwrap_or_default();
        return Err(format!(
            "no seed answered ({error}); allow this CLI on them: {did}"
        ));
    }
    Ok(agent)
}

fn short(did: &str) -> &str {
    let start = did.len().saturating_sub(10);
    &did[start..]
}

fn describe(entry: &TopicEntry) -> String {
    let owner = did_key::endpoint_to_did_key(&entry.endpoint_id()).unwrap_or_default();
    let types = match entry.response_type_hash() {
        Some(response) => format!("{:#018x} -> {response:#018x}", entry.request_type_hash()),
        None => format!("{:#018x}", entry.request_type_hash()),
    };
    format!(
        "{:<40} {:<8} {:<16} …{} {}",
        entry.topic(),
        entry.exchange().as_str(),
        entry.machine_name().unwrap_or("-"),
        short(&owner),
        types
    )
}

fn preview(bytes: &[u8]) -> String {
    const LIMIT: usize = 48;
    let shown = &bytes[..bytes.len().min(LIMIT)];
    let more = if bytes.len() > LIMIT { "…" } else { "" };
    match std::str::from_utf8(shown) {
        Ok(text) if text.chars().all(|c| !c.is_control() || c == '\n') => {
            format!("{text:?}{more}")
        }
        _ => {
            let hex: String = shown.iter().map(|byte| format!("{byte:02x}")).collect();
            format!("0x{hex}{more}")
        }
    }
}

fn print_datapod(topic: &str, message: &DatapodMsg) {
    match message.dynamic() {
        Ok(view) => {
            let fields: Vec<String> = view
                .schema()
                .fields
                .iter()
                .filter_map(|field| {
                    view.field(field.name)
                        .ok()
                        .map(|value| format!("{}={value:?}", field.name))
                })
                .collect();
            println!(
                "{topic} {} {{{}}}",
                view.schema().canonical_name,
                fields.join(", ")
            );
        }
        Err(_) => println!(
            "{topic} type={:#018x} {} bytes {}",
            message.type_hash(),
            message.wire().len(),
            preview(message.wire())
        ),
    }
}

/// Which envelope a topic's record carries, or why the CLI cannot read it.
enum Envelope {
    Datapod,
    Raw,
}

fn envelope(entry: &TopicEntry) -> Result<Envelope, String> {
    match entry.request_type_hash() {
        hash if hash == wire_type_hash::<DatapodMsg>() => Ok(Envelope::Datapod),
        hash if hash == wire_type_hash::<RawMsg>() => Ok(Envelope::Raw),
        hash => Err(format!(
            "{} carries type {hash:#018x}; the CLI reads only DatapodMsg and RawMsg topics",
            entry.topic()
        )),
    }
}

fn find_topic(agent: &Agent, topic: &str, exchange: ExchangeKind) -> Result<TopicEntry, String> {
    agent
        .wait_for_topic(topic, Duration::from_secs(5))
        .map_err(fail)?;
    agent
        .topics(topic)
        .map_err(fail)?
        .into_iter()
        .find(|entry| entry.topic() == topic && entry.exchange() == exchange)
        .ok_or_else(|| format!("{topic} has no {} record", exchange.as_str()))
}

fn agents() -> Outcome {
    for agent in local_agents() {
        let meta: Vec<String> = agent
            .metadata
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect();
        println!(
            "{:<24} {:<8} {} {}",
            agent.name.as_deref().unwrap_or("-"),
            agent.pid,
            agent.did,
            meta.join(" ")
        );
    }
    Ok(())
}

fn did(args: &Args) -> Outcome {
    let identity = args.one("--identity").unwrap_or(DEFAULT_IDENTITY);
    let key = resolve_identity(&IdentitySource::Name(identity.to_string())).map_err(fail)?;
    println!(
        "{}",
        did_key::endpoint_to_did_key(&key.public()).map_err(fail)?
    );
    Ok(())
}

fn peers(args: &Args) -> Outcome {
    let agent = join(args)?;
    for peer in agent.peers() {
        let meta: Vec<String> = peer
            .metadata
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect();
        println!(
            "{:<24} {} {}",
            peer.name.as_deref().unwrap_or("-"),
            peer.did_key().unwrap_or_default(),
            meta.join(" ")
        );
    }
    Ok(())
}

fn topics(args: &Args) -> Outcome {
    let agent = join(args)?;
    let prefix = args.positional.get(1).map_or("/", String::as_str);
    for entry in agent.topics(prefix).map_err(fail)? {
        println!("{}", describe(&entry));
    }
    Ok(())
}

fn watch(args: &Args) -> Outcome {
    let agent = join(args)?;
    let prefix = args.positional.get(1).map_or("/", String::as_str);
    let count = args.number::<u64>("--count")?.unwrap_or(u64::MAX);
    let deadline = args.duration("--for")?.map(|limit| Instant::now() + limit);
    let watch = agent.watch(prefix).map_err(fail)?;
    let mut seen = 0;
    while seen < count && deadline.is_none_or(|deadline| Instant::now() < deadline) {
        let Some(event) = watch.recv_timeout(Duration::from_millis(200)) else {
            continue;
        };
        let label = match &event {
            DirectoryEvent::Added(_) => "added",
            DirectoryEvent::Updated(_) => "updated",
            DirectoryEvent::Withdrawn(_) => "withdrawn",
            DirectoryEvent::Expired(_) => "expired",
        };
        match PeerInfo::from_entry(event.entry()) {
            Some(peer) => println!("{label:<9} peer {}", peer.name.unwrap_or_default()),
            None => println!("{label:<9} {}", describe(event.entry())),
        }
        seen += 1;
    }
    Ok(())
}

fn echo(args: &Args, rate_only: bool) -> Outcome {
    let agent = join(args)?;
    let topic = args.positional(1, "TOPIC")?;
    let entry = find_topic(&agent, topic, ExchangeKind::PubSub)?;
    let count = args.number::<u64>("--count")?.unwrap_or(u64::MAX);
    let deadline = args.duration("--for")?.map(|limit| Instant::now() + limit);
    let options = ClientOptions::new().wait(Duration::from_secs(5));
    let mut window = (Instant::now(), 0u64);
    let mut seen = 0;
    let mut tick = |seen: &mut u64| {
        *seen += 1;
        window.1 += 1;
        let elapsed = window.0.elapsed();
        if rate_only && elapsed >= Duration::from_secs(1) {
            println!("{topic} {:.1} Hz", window.1 as f64 / elapsed.as_secs_f64());
            window = (Instant::now(), 0);
        }
    };
    let running =
        |seen: u64| seen < count && deadline.is_none_or(|deadline| Instant::now() < deadline);
    match envelope(&entry)? {
        Envelope::Datapod => {
            let mut follow = agent
                .subscribe_follow::<DatapodMsg>(topic, options)
                .map_err(fail)?;
            while running(seen) {
                if let Some(sample) = follow
                    .recv_timeout(Duration::from_millis(200))
                    .map_err(fail)?
                {
                    if !rate_only {
                        let message = DatapodMsg::new(sample.header().type_hash, sample.payload());
                        print_datapod(topic, &message);
                    }
                    tick(&mut seen);
                }
            }
        }
        Envelope::Raw => {
            let mut follow = agent
                .subscribe_follow::<RawMsg>(topic, options)
                .map_err(fail)?;
            while running(seen) {
                if let Some(sample) = follow
                    .recv_timeout(Duration::from_millis(200))
                    .map_err(fail)?
                {
                    if !rate_only {
                        println!(
                            "{topic} kind={} {} bytes {}",
                            sample.header().kind,
                            sample.payload().len(),
                            preview(sample.payload())
                        );
                    }
                    tick(&mut seen);
                }
            }
        }
    }
    Ok(())
}

fn parse_hex(text: &str) -> Result<Vec<u8>, String> {
    let text = text.trim_start_matches("0x");
    if !text.len().is_multiple_of(2) {
        return Err("--hex needs an even number of digits".to_string());
    }
    (0..text.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&text[index..index + 2], 16).map_err(fail))
        .collect()
}

fn parse_u64(text: &str) -> Result<u64, String> {
    match text.strip_prefix("0x") {
        Some(hex) => u64::from_str_radix(hex, 16).map_err(fail),
        None => text.parse().map_err(fail),
    }
}

fn call(args: &Args) -> Outcome {
    let agent = join(args)?;
    let topic = args.positional(1, "TOPIC")?;
    let entry = find_topic(&agent, topic, ExchangeKind::ReqRes)?;
    let bytes = parse_hex(args.one("--hex").unwrap_or(""))?;
    let options = ClientOptions::new().wait(Duration::from_secs(5));
    match envelope(&entry)? {
        Envelope::Datapod => {
            let type_hash = parse_u64(args.one("--type-hash").ok_or("--type-hash is required")?)?;
            let mut client = agent
                .req_client_with::<DatapodMsg, DatapodMsg>(topic, &options)
                .map_err(fail)?;
            let response = client
                .call(&DatapodMsg::new(type_hash, bytes))
                .map_err(fail)?;
            print_datapod(
                topic,
                &DatapodMsg::new(response.header().type_hash, response.payload()),
            );
        }
        Envelope::Raw => {
            let kind = parse_u64(args.one("--kind").unwrap_or("0"))?;
            let mut client = agent
                .req_client_with::<RawMsg, RawMsg>(topic, &options)
                .map_err(fail)?;
            let response = client.call(&RawMsg::new(kind, &bytes)).map_err(fail)?;
            println!(
                "{topic} kind={} {} bytes {}",
                response.header().kind,
                response.payload().len(),
                preview(response.payload())
            );
        }
    }
    Ok(())
}

fn record(args: &Args) -> Outcome {
    let agent = join(args)?;
    let prefix = args.positional(1, "PREFIX")?;
    let out = args.one("--out").ok_or("--out FILE is required")?;
    let duration = args.duration("--for")?.unwrap_or(Duration::from_secs(10));
    let mut recorder = Recorder::create(&agent, out).map_err(fail)?;
    recorder.record_prefix::<DatapodMsg>(prefix).map_err(fail)?;
    recorder.record_prefix::<RawMsg>(prefix).map_err(fail)?;
    recorder.run_for(duration).map_err(fail)?;
    let frames = recorder.finish().map_err(fail)?;
    println!("recorded {frames} frames to {out}");
    Ok(())
}

fn play(args: &Args) -> Outcome {
    let path = args.positional(1, "FILE")?;
    let name = args.one("--identity").unwrap_or("agentio-player");
    let mut builder = Agent::builder()
        .identity(IdentitySource::Name(name.to_string()))
        .name(name);
    if args.switches.contains("--quic") {
        builder = builder.skip_shm();
    }
    if args.switches.contains("--allow-any") {
        builder = builder.allow_any_peer();
    }
    for peer in args.all("--allow") {
        let (did, _) = local_or_did(peer)?;
        builder = builder.allow_peer(did);
    }
    for seed in args.all("--seed") {
        builder = match local_or_did(seed)? {
            (_, Some(local)) => builder.bootstrap([local]),
            (did, None) => builder.bootstrap([did]),
        };
    }
    let agent = builder.build().map_err(fail)?;
    let mut player = Player::new(&agent);
    let hosted = player.publish_all::<DatapodMsg>(path).map_err(fail)?
        + player.publish_all::<RawMsg>(path).map_err(fail)?;
    println!(
        "hosting {hosted} topics as {}",
        agent.did_key().unwrap_or_default()
    );
    std::thread::sleep(args.duration("--wait")?.unwrap_or(Duration::from_secs(1)));
    let speed = args.number::<f64>("--speed")?.unwrap_or(1.0);
    let reader = BagReader::open(path).map_err(fail)?;
    let published = player.play(reader, speed).map_err(fail)?;
    println!("replayed {published} frames, skipped {}", player.skipped());
    Ok(())
}

fn health(args: &Args) -> Outcome {
    let agent = join(args)?;
    let health = agent.directory_health();
    println!("seeds                  {}", agent.bootstrap_peers().len());
    println!("stale seeds            {}", health.stale_seeds);
    println!(
        "announcements ok/fail  {}/{}",
        health.successful_announcements, health.announcement_failures
    );
    println!("rejected records       {}", health.rejected_records);
    println!("conflicts              {}", health.conflicts);
    println!("resolver errors        {}", health.resolver_errors);
    println!(
        "last reconciliation    {} ms",
        health.last_successful_reconciliation_ms
    );
    println!(
        "records                {}",
        agent.directory().all_entries().len()
    );
    Ok(())
}

fn main() -> ExitCode {
    let args = match Args::parse(std::env::args().skip(1)) {
        Ok(args) => args,
        Err(error) => {
            eprintln!("agentio: {error}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    if args.switches.contains("--help") || args.positional.is_empty() {
        print!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    let outcome = match args.positional[0].as_str() {
        "agents" => agents(),
        "did" => did(&args),
        "peers" => peers(&args),
        "topics" => topics(&args),
        "watch" => watch(&args),
        "echo" => echo(&args, false),
        "hz" => echo(&args, true),
        "call" => call(&args),
        "record" => record(&args),
        "play" => play(&args),
        "health" => health(&args),
        other => Err(format!("unknown command {other}\n\n{USAGE}")),
    };
    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("agentio: {error}");
            ExitCode::FAILURE
        }
    }
}
