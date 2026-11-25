use agentio::{Agent, ExchangeKind, IdentitySource, ServeRequests};
use datapod::datapod;
use std::time::Duration;

#[datapod(name = "agentio.served_number.v1")]
struct Number {
    value: u64,
}

#[datapod(name = "agentio.served_range.v1")]
struct Range {
    start: u64,
    count: u64,
}

fn pair(name: &str) -> (Agent, Agent) {
    let server = Agent::builder()
        .identity(IdentitySource::Random)
        .name(format!("{name}-server"))
        .allow_any_peer()
        .build()
        .unwrap();
    let client = Agent::builder()
        .identity(IdentitySource::Random)
        .name(format!("{name}-client"))
        .allow_any_peer()
        .bootstrap([server.endpoint_id()])
        .build()
        .unwrap();
    (server, client)
}

#[test]
fn service_threads_answer_calls_queries_and_uploads() {
    let (server, client) = pair("services");
    let doubler = server
        .serve("/serve/double", |request: Number| Number {
            value: request.value * 2,
        })
        .unwrap();
    let ranger = server
        .serve_queries("/serve/range", |range: Range| {
            (range.start..range.start + range.count).map(|value| Number { value })
        })
        .unwrap();
    let summer = server
        .serve_uploads("/serve/sum", |items: Vec<Number>| Number {
            value: items.iter().map(|item| item.value).sum(),
        })
        .unwrap();
    let timeout = Duration::from_secs(5);

    let doubled: Number = client
        .call("/serve/double", &Number { value: 21 }, timeout)
        .unwrap();
    assert_eq!(doubled.value, 42);
    let hits: Vec<Number> = client
        .query("/serve/range", &Range { start: 5, count: 3 }, timeout)
        .unwrap();
    assert_eq!(
        hits.iter().map(|hit| hit.value).collect::<Vec<_>>(),
        [5, 6, 7]
    );
    let items: Vec<_> = (1..=4).map(|value| Number { value }).collect();
    let sum: Number = client.upload("/serve/sum", &items, timeout).unwrap();
    assert_eq!(sum.value, 10);

    assert_eq!(doubler.served(), 1);
    assert_eq!(ranger.served(), 1);
    assert_eq!(summer.served(), 1);
    assert!(doubler.is_running());
    assert_eq!(doubler.topic(), "/serve/double");
}

#[test]
fn registered_server_serves_queued_requests() {
    let (server, client) = pair("serve-pending");
    let mut handle = server
        .req_server::<Number, Number>("/serve/increment")
        .unwrap();
    let caller = std::thread::spawn(move || {
        let response: Number = client
            .call(
                "/serve/increment",
                &Number { value: 1 },
                Duration::from_secs(5),
            )
            .unwrap();
        response.value
    });
    let mut served = 0;
    for _ in 0..50 {
        served += handle
            .serve_timeout(Duration::from_millis(100), |request| Number {
                value: request.header().value + 1,
            })
            .unwrap();
        if served > 0 {
            break;
        }
    }
    assert_eq!(served, 1);
    assert_eq!(caller.join().unwrap(), 2);
}

#[test]
fn dropping_a_service_withdraws_its_record() {
    let agent = Agent::builder()
        .identity(IdentitySource::Random)
        .build()
        .unwrap();
    let service = agent
        .serve("/serve/gone", |request: Number| request)
        .unwrap();
    assert!(
        agent
            .directory()
            .lookup_exchange("/serve/gone", ExchangeKind::ReqRes)
            .is_some()
    );
    drop(service);
    assert!(
        agent
            .directory()
            .lookup_exchange("/serve/gone", ExchangeKind::ReqRes)
            .is_none()
    );
}
