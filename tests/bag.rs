use agentio::bag::{BagReader, Player, Recorder};
use agentio::{Agent, ClientOptions, IdentitySource};
use datapod::datapod;
use peerbus::wire_type_hash;
use std::time::{Duration, Instant};

#[datapod(name = "agentio.bagged_pose.v1")]
struct Pose {
    seq: u64,
    #[dp(bytes)]
    note: Vec<u8>,
}

fn agent(name: &str, seed: Option<&Agent>) -> Agent {
    let mut builder = Agent::builder()
        .identity(IdentitySource::Random)
        .name(name)
        .allow_any_peer();
    if let Some(seed) = seed {
        builder = builder.bootstrap([seed.endpoint_id()]);
    }
    builder.build().unwrap()
}

#[test]
fn recorded_topic_replays_through_another_agent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("poses.bag");
    let source = agent("bag-source", None);
    let recorder_agent = agent("bag-recorder", Some(&source));
    let mut publisher = source.publish::<Pose>("/bag/pose").unwrap();
    recorder_agent
        .wait_for_topic("/bag/pose", Duration::from_secs(5))
        .unwrap();

    let mut recorder = Recorder::create(&recorder_agent, &path).unwrap();
    recorder.record::<Pose>("/bag/pose").unwrap();
    let mut seq = 0;
    let deadline = Instant::now() + Duration::from_secs(10);
    while recorder.frames() < 5 {
        assert!(Instant::now() < deadline, "recorded {}", recorder.frames());
        publisher
            .send(&Pose {
                seq,
                note: format!("pose {seq}").into_bytes(),
            })
            .unwrap();
        seq += 1;
        std::thread::sleep(Duration::from_millis(10));
        recorder.poll().unwrap();
    }
    let frames = recorder.finish().unwrap();
    assert!(frames >= 5);

    let recorded: Vec<_> = BagReader::open(&path)
        .unwrap()
        .collect::<agentio::Result<_>>()
        .unwrap();
    assert_eq!(recorded.len() as u64, frames);
    assert!(recorded.windows(2).all(|pair| pair[0].at <= pair[1].at));
    assert!(recorded.iter().all(|frame| frame.topic == "/bag/pose"));
    assert!(
        recorded
            .iter()
            .all(|frame| frame.type_hash == wire_type_hash::<Pose>())
    );
    assert_eq!(
        BagReader::topics(&path).unwrap(),
        [("/bag/pose".to_string(), wire_type_hash::<Pose>())]
    );

    let replayer = agent("bag-replayer", None);
    let listener = agent("bag-listener", Some(&replayer));
    let mut player = Player::new(&replayer);
    assert_eq!(player.publish_all::<Pose>(&path).unwrap(), 1);
    let options = ClientOptions::new().wait(Duration::from_secs(5));
    let mut subscriber = listener
        .subscribe_with::<Pose>("/bag/pose", &options)
        .unwrap();
    let published = player.play(BagReader::open(&path).unwrap(), 4.0).unwrap();
    assert_eq!(published, frames);
    assert_eq!(player.skipped(), 0);

    let mut replayed = Vec::new();
    while let Some(sample) = subscriber.recv_timeout(Duration::from_millis(300)).unwrap() {
        replayed.push((sample.header().seq, sample.payload().to_vec()));
    }
    assert!(!replayed.is_empty());
    for (seq, note) in &replayed {
        assert_eq!(note, &format!("pose {seq}").into_bytes());
    }
}
