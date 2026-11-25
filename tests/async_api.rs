use agentio::{Agent, ClientOptions, DirectoryEvent, IdentitySource, aio::Async};
use datapod::datapod;
use std::time::Duration;

#[datapod(name = "agentio.async_number.v1")]
struct Number {
    value: u64,
}

async fn pair() -> (Agent, Agent) {
    let server = Agent::builder()
        .identity(IdentitySource::Random)
        .name("async-server")
        .allow_any_peer()
        .build_async()
        .await
        .unwrap();
    let client = Agent::builder()
        .identity(IdentitySource::Random)
        .name("async-client")
        .allow_any_peer()
        .bootstrap([server.endpoint_id()])
        .build_async()
        .await
        .unwrap();
    (server, client)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn async_publish_subscribe_and_call() {
    let (server, client) = pair().await;
    let _service = server
        .blocking(|agent| {
            agent.serve("/async/double", |request: Number| Number {
                value: request.value * 2,
            })
        })
        .await
        .unwrap()
        .unwrap();
    let publisher = server
        .blocking(|agent| agent.publish::<Number>("/async/stream"))
        .await
        .unwrap()
        .unwrap();
    let mut publisher = Async::new(publisher);
    let options = ClientOptions::new().wait(Duration::from_secs(5));
    let mut subscriber = client
        .subscribe_async::<Number>("/async/stream", options.clone())
        .await
        .unwrap();
    let mut received = None;
    for value in 0..50 {
        publisher.send(Number { value }).await.unwrap();
        if let Some(sample) = subscriber.recv(Duration::from_millis(100)).await.unwrap() {
            received = Some(sample.value);
            break;
        }
    }
    assert!(received.is_some());

    let doubled: Number = client
        .call_async("/async/double", Number { value: 4 }, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(doubled.value, 8);

    let mut caller = client
        .req_client_async::<Number, Number>("/async/double", options)
        .await
        .unwrap();
    assert_eq!(caller.call(Number { value: 5 }).await.unwrap().value, 10);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn async_watch_and_wait_for_topic() {
    let (server, client) = pair().await;
    let mut watch = client.watch_async("/async/later").unwrap();
    let _publisher = server
        .blocking(|agent| agent.publish::<Number>("/async/later"))
        .await
        .unwrap()
        .unwrap();
    let entry = client
        .wait_for_topic_async("/async/later", Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(entry.endpoint_id(), server.endpoint_id());
    let event = watch.next(Duration::from_secs(5)).await.unwrap();
    assert!(matches!(event, Some(DirectoryEvent::Added(_))));
    let peers = client.blocking(|agent| agent.peers().len()).await.unwrap();
    assert!(peers >= 2);
}
