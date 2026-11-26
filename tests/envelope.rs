use agentio::{
    Agent, CallPacked, ClientOptions, DatapodMsg, Error, HostOptions, IdentitySource, QueryPacked,
    RecvPacked, SendPacked, ServePacked, Unpack, pack, unpack,
};
use datapod::datapod;
use std::time::{Duration, Instant};

#[datapod(name = "agentio.packed_note.v1")]
struct Note {
    value: u64,
    #[dp(bytes)]
    label: Vec<u8>,
}

#[datapod(name = "agentio.packed_count.v1")]
struct Count {
    value: u64,
}

fn note(value: u64, label: &str) -> Note {
    Note {
        value,
        label: label.as_bytes().to_vec(),
    }
}

fn pair(name: &str, skip_shm: bool) -> (Agent, Agent) {
    let mut server = Agent::builder()
        .identity(IdentitySource::Random)
        .name(format!("{name}-server"))
        .allow_any_peer()
        .no_rendezvous();
    if skip_shm {
        server = server.skip_shm();
    }
    let server = server.build().unwrap();
    let mut client = Agent::builder()
        .identity(IdentitySource::Random)
        .name(format!("{name}-client"))
        .allow_any_peer()
        .no_rendezvous()
        .bootstrap([server.endpoint_addr()]);
    if skip_shm {
        client = client.skip_shm();
    }
    (server, client.build().unwrap())
}

#[test]
fn pack_round_trips_and_checks_the_type() {
    let message = pack(&note(7, "seven")).unwrap();
    let back: Note = message.unpack().unwrap();
    assert_eq!(back.value, 7);
    assert_eq!(back.label, b"seven");
    let again: Note = unpack(message.type_hash(), message.wire()).unwrap();
    assert_eq!(again.value, 7);
    assert!(matches!(message.unpack::<Count>(), Err(Error::Wire(_))));
}

#[test]
fn packed_services_answer_over_quic() {
    let (server, client) = pair("packed-quic", true);
    let _service = server
        .serve_packed("/packed/echo", &HostOptions::new(), |request: Note| Note {
            value: request.value + 1,
            label: [request.label.as_slice(), b"!"].concat(),
        })
        .unwrap();
    let reply: Note = client
        .call_packed("/packed/echo", &note(41, "hi"), Duration::from_secs(10))
        .unwrap();
    assert_eq!(reply.value, 42);
    assert_eq!(reply.label, b"hi!");
}

#[test]
fn registered_servers_serve_and_answer_packed_values() {
    let (server, client) = pair("packed-local", false);
    let mut counter = server
        .req_server::<DatapodMsg, DatapodMsg>("/packed/count")
        .unwrap();
    let _lister = server
        .answer_packed("/packed/list", &HostOptions::new(), |count: Count| {
            (0..count.value).map(|value| note(value, "item"))
        })
        .unwrap();

    let mut caller = client
        .req_client_with::<DatapodMsg, DatapodMsg>(
            "/packed/count",
            &ClientOptions::new().wait(Duration::from_secs(5)),
        )
        .unwrap();
    let call = std::thread::spawn(move || {
        let count: Count = caller.call_packed(&note(3, "abc")).unwrap();
        count.value
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut served = 0;
    while served == 0 && Instant::now() < deadline {
        served = counter
            .serve_packed(|request: Note| Count {
                value: request.label.len() as u64 + request.value,
            })
            .unwrap();
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(served, 1);
    assert_eq!(call.join().unwrap(), 6);

    let mut caller = client
        .req_client_with::<DatapodMsg, DatapodMsg>(
            "/packed/count",
            &ClientOptions::new().wait(Duration::from_secs(5)),
        )
        .unwrap();
    let call = std::thread::spawn(move || {
        let count: Count = caller.call_packed(&note(4, "later")).unwrap();
        count.value
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    let pending = loop {
        if let Some(pending) = counter.take_message().unwrap() {
            break pending;
        }
        assert!(Instant::now() < deadline, "deferred request never arrived");
        std::thread::sleep(Duration::from_millis(5));
    };
    let (request, token) = pending.into_parts();
    let request: Note = request.unpack().unwrap();
    counter
        .respond_packed(
            token,
            &Count {
                value: request.value * 10,
            },
        )
        .unwrap();
    assert_eq!(call.join().unwrap(), 40);

    let mut querier = client
        .que_client_with::<DatapodMsg, DatapodMsg>(
            "/packed/list",
            &ClientOptions::new().wait(Duration::from_secs(5)),
        )
        .unwrap();
    let items: Vec<Note> = querier.query_packed(&Count { value: 3 }).unwrap();
    assert_eq!(
        items.iter().map(|item| item.value).collect::<Vec<_>>(),
        [0, 1, 2]
    );
    let direct: Vec<Note> = client
        .query_packed("/packed/list", &Count { value: 1 }, Duration::from_secs(5))
        .unwrap();
    assert_eq!(direct.len(), 1);
}

#[test]
fn packed_streams_publish_and_follow() {
    let (server, client) = pair("packed-stream", false);
    let mut publisher = server.publish::<DatapodMsg>("/packed/notes").unwrap();
    let mut follow = client
        .subscribe_follow::<DatapodMsg>(
            "/packed/notes",
            ClientOptions::new().wait(Duration::from_secs(5)),
        )
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut received = None;
    while received.is_none() && Instant::now() < deadline {
        publisher.send_packed(&note(9, "nine")).unwrap();
        received = follow
            .recv_packed::<Note>(Duration::from_millis(100))
            .unwrap();
    }
    let received = received.expect("a packed note");
    assert_eq!(received.value, 9);
    assert_eq!(received.label, b"nine");

    publisher.send_packed(&Count { value: 1 }).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut mismatch = None;
    while mismatch.is_none() && Instant::now() < deadline {
        match follow.recv_packed::<Note>(Duration::from_millis(100)) {
            Ok(Some(_)) | Ok(None) => {}
            Err(error) => mismatch = Some(error),
        }
    }
    assert!(matches!(mismatch, Some(Error::Wire(_))));
}
