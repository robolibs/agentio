use peerbus::{DatapodMsg, EndpointId, ReqClient};
use std::collections::HashMap;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use crate::directory::{
    ExchangeKind, MAX_DIRECTORY_BATCH, RESOLUTION_TOPIC, RESOLUTION_TYPE_HASH, ResolveRequest,
    ResolveResponse, TopicEntry, TopicWithdrawal,
};
use crate::error::{Error, Result};
use crate::naming::normalize_topic;

use super::core::{AgentInner, HostedRecord, Shared};
use super::mode::DirectoryMode;

const CONTROL_QUEUE_CAPACITY: usize = 64;
const PRUNE_INTERVAL: Duration = Duration::from_millis(250);
const SHUTDOWN_BUDGET: Duration = Duration::from_millis(500);

pub(crate) enum ControlCommand {
    Query {
        target_ids: Vec<EndpointId>,
        request: ResolveRequest,
        deadline: Instant,
        reply: mpsc::Sender<Result<TopicEntry>>,
    },
    Reconcile {
        reply: mpsc::Sender<Result<usize>>,
    },
    Announce(Vec<TopicEntry>),
    Withdraw(Vec<TopicWithdrawal>),
    Renew {
        reply: mpsc::Sender<usize>,
    },
}

pub(crate) fn control_channel() -> (
    mpsc::SyncSender<ControlCommand>,
    mpsc::Receiver<ControlCommand>,
) {
    mpsc::sync_channel(CONTROL_QUEUE_CAPACITY)
}

pub(crate) struct ControlWorker {
    pub(crate) shutdown_tx: mpsc::Sender<()>,
    pub(crate) join_handle: std::thread::JoinHandle<()>,
}

pub(crate) fn internal_control_timeout(timeout: Duration) -> Duration {
    timeout.saturating_sub((timeout / 2).min(Duration::from_millis(100)))
}

pub(crate) fn resolution_targets(mode: &DirectoryMode, seeds: &[EndpointId]) -> Vec<EndpointId> {
    match mode {
        DirectoryMode::FrontDoor(id) => vec![*id],
        DirectoryMode::Replicated => seeds.to_vec(),
    }
}

pub(crate) fn queue_control_command(inner: &AgentInner, command: ControlCommand) {
    if let Err(error) = inner.control_tx.try_send(command) {
        inner.shared.health.announcement_failed();
        tracing::warn!(%error, "agentio control queue rejected an operation");
    }
}

fn send_control_request(
    client: &mut ReqClient<DatapodMsg, DatapodMsg>,
    request: &ResolveRequest,
) -> Result<ResolveResponse> {
    let request_bytes = request.to_bytes()?;
    let message = DatapodMsg::new(RESOLUTION_TYPE_HASH, request_bytes);
    let sample = client.call(&message)?;
    ResolveResponse::from_bytes(sample.payload())
}

struct RemoteCall {
    request: ResolveRequest,
    reply: mpsc::Sender<Result<ResolveResponse>>,
}

struct RemoteWorker {
    tx: mpsc::SyncSender<RemoteCall>,
    join: std::thread::JoinHandle<()>,
}

/// One bounded worker and one persistent control client per directory target.
struct ControlNetwork {
    workers: HashMap<EndpointId, RemoteWorker>,
}

impl ControlNetwork {
    fn new(shared: &Arc<Shared>) -> Self {
        let mut workers = HashMap::new();
        for target_id in shared.targets() {
            if target_id == shared.endpoint_id || workers.contains_key(&target_id) {
                continue;
            }
            let (tx, rx) = mpsc::sync_channel::<RemoteCall>(1);
            let shared = shared.clone();
            let join = std::thread::Builder::new()
                .name(format!("agentio-seed-{target_id}"))
                .spawn(move || {
                    let open = || {
                        shared.node.req_client::<DatapodMsg, DatapodMsg>(
                            shared.dial(target_id),
                            RESOLUTION_TOPIC,
                        )
                    };
                    let mut client = open();
                    while let Ok(call) = rx.recv() {
                        let mut response = match &mut client {
                            Ok(client) => send_control_request(client, &call.request),
                            Err(error) => Err(Error::ControlPlane(error.to_string())),
                        };
                        if response.is_err() {
                            client = open();
                            response = match &mut client {
                                Ok(client) => send_control_request(client, &call.request),
                                Err(error) => Err(Error::ControlPlane(error.to_string())),
                            };
                        }
                        let _ = call.reply.send(response);
                    }
                });
            match join {
                Ok(join) => {
                    workers.insert(target_id, RemoteWorker { tx, join });
                }
                Err(error) => {
                    tracing::error!(%target_id, %error, "directory-target worker creation failed");
                }
            }
        }
        Self { workers }
    }

    fn request(
        &self,
        target_id: EndpointId,
        request: ResolveRequest,
    ) -> Result<mpsc::Receiver<Result<ResolveResponse>>> {
        let worker = self.workers.get(&target_id).ok_or_else(|| {
            Error::ControlPlane(format!(
                "no control worker for directory target {target_id}"
            ))
        })?;
        let (reply, response) = mpsc::channel();
        worker
            .tx
            .try_send(RemoteCall { request, reply })
            .map_err(|error| Error::ControlPlane(error.to_string()))?;
        Ok(response)
    }

    fn shutdown(self) {
        for worker in self.workers.into_values() {
            drop(worker.tx);
            if worker.join.join().is_err() {
                tracing::error!("agentio directory-target worker panicked");
            }
        }
    }
}

fn announce_records(shared: &Shared, network: &ControlNetwork, entries: &[TopicEntry]) {
    let health = &shared.health;
    let request = ResolveRequest::Announce {
        entries: entries.to_vec(),
    };
    let mut pending = Vec::new();
    for target_id in shared.targets() {
        if target_id == shared.endpoint_id {
            continue;
        }
        match network.request(target_id, request.clone()) {
            Ok(response) => pending.push((target_id, response)),
            Err(_) => health.announcement_failed(),
        }
    }
    health.set_pending_announcements(pending.len().try_into().unwrap_or(u64::MAX));
    let deadline = Instant::now() + internal_control_timeout(shared.control_timeout);
    while !pending.is_empty() && Instant::now() < deadline {
        let mut progressed = false;
        for index in (0..pending.len()).rev() {
            match pending[index].1.try_recv() {
                Ok(Ok(ResolveResponse::Announced { .. })) => {
                    health.announcement_succeeded();
                    pending.swap_remove(index);
                    progressed = true;
                }
                Ok(Ok(ResolveResponse::Rejected { ref message })) => {
                    health.announcement_failed();
                    tracing::warn!(target_id = %pending[index].0, %message, "directory announcement rejected");
                    pending.swap_remove(index);
                    progressed = true;
                }
                Ok(_) | Err(mpsc::TryRecvError::Disconnected) => {
                    health.announcement_failed();
                    pending.swap_remove(index);
                    progressed = true;
                }
                Err(mpsc::TryRecvError::Empty) => {}
            }
        }
        health.set_pending_announcements(pending.len().try_into().unwrap_or(u64::MAX));
        if !progressed {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    for _ in pending {
        health.announcement_failed();
    }
    health.set_pending_announcements(0);
}

fn send_withdrawals(
    shared: &Shared,
    network: &ControlNetwork,
    entries: Vec<TopicWithdrawal>,
    budget: Duration,
) {
    let request = ResolveRequest::Withdraw { entries };
    let mut pending = Vec::new();
    for target_id in shared.targets() {
        if target_id == shared.endpoint_id {
            continue;
        }
        match network.request(target_id, request.clone()) {
            Ok(response) => pending.push(response),
            Err(_) => shared.health.announcement_failed(),
        }
    }
    let deadline = Instant::now() + budget;
    for response in pending {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match response.recv_timeout(remaining) {
            Ok(Ok(ResolveResponse::Withdrawn { .. })) => shared.health.announcement_succeeded(),
            _ => shared.health.announcement_failed(),
        }
    }
}

pub(crate) fn withdraw_owned_entry(inner: &AgentInner, entry: &TopicEntry) {
    let shared = &inner.shared;
    let _hosting = shared.hosting.lock().unwrap();
    let key = (entry.topic().to_string(), entry.exchange());
    let hosted = shared.hosted.lock().unwrap().remove(&key);
    let standby = shared.standby.lock().unwrap().remove(&key);
    if hosted
        .as_ref()
        .or(standby.as_ref())
        .is_some_and(|record| record.restricted)
    {
        shared.node.unrestrict_topic(entry.topic());
    }
    shared.withdrawn.lock().unwrap().insert(key);
    if hosted.is_none() && standby.is_some() {
        return;
    }
    // A withdrawal binds to one exact revision; renewals may have replaced the handle's copy.
    let current = shared
        .directory
        .lookup_exchange(entry.topic(), entry.exchange())
        .filter(|live| live.endpoint_id() == shared.endpoint_id)
        .unwrap_or_else(|| entry.clone());
    let Ok(withdrawal) = TopicWithdrawal::signed(&current, shared.revision(), &shared.secret)
    else {
        shared.health.announcement_failed();
        return;
    };
    if shared.directory.withdraw(&withdrawal).is_err() {
        shared.health.announcement_failed();
    }
    shared.sync_names();
    queue_control_command(inner, ControlCommand::Withdraw(vec![withdrawal]));
}

/// Withdraw every record the agent hosts, as one queued batch.
pub(crate) fn withdraw_all(inner: &AgentInner) {
    let shared = &inner.shared;
    let _hosting = shared.hosting.lock().unwrap();
    shared.standby.lock().unwrap().clear();
    let keys: Vec<_> = shared
        .hosted
        .lock()
        .unwrap()
        .drain()
        .map(|(key, _)| key)
        .collect();
    let mut withdrawals = Vec::with_capacity(keys.len());
    for (topic, exchange) in keys {
        let Some(current) = shared
            .directory
            .lookup_exchange(&topic, exchange)
            .filter(|live| live.endpoint_id() == shared.endpoint_id)
        else {
            continue;
        };
        if let Ok(withdrawal) = TopicWithdrawal::signed(&current, shared.revision(), &shared.secret)
        {
            let _ = shared.directory.withdraw(&withdrawal);
            withdrawals.push(withdrawal);
        }
        shared.withdrawn.lock().unwrap().insert((topic, exchange));
    }
    if !withdrawals.is_empty() {
        queue_control_command(inner, ControlCommand::Withdraw(withdrawals));
    }
}

/// Claim every standby record whose topic has no live owner record left.
fn claim_standby(shared: &Shared, network: &ControlNetwork) {
    let free: Vec<HostedRecord> = shared
        .standby
        .lock()
        .unwrap()
        .values()
        .filter(|record| {
            shared
                .directory
                .lookup_exchange(&record.topic, record.exchange)
                .is_none()
        })
        .cloned()
        .collect();
    if free.is_empty() {
        return;
    }
    let _hosting = shared.hosting.lock().unwrap();
    let mut claimed = Vec::new();
    for record in free {
        let Ok(entry) = shared.sign(&record) else {
            continue;
        };
        if shared.directory.register(entry.clone()).is_ok() {
            shared.standby.lock().unwrap().remove(&record.key());
            shared.hosted.lock().unwrap().insert(record.key(), record);
            claimed.push(entry);
        }
    }
    if !claimed.is_empty() {
        shared.sync_names();
        for batch in claimed.chunks(MAX_DIRECTORY_BATCH) {
            announce_records(shared, network, batch);
        }
    }
}

fn reconcile_directory(shared: &Shared, network: &ControlNetwork) -> Result<usize> {
    struct PageState {
        target_id: EndpointId,
        generation: Option<u64>,
        offset: usize,
        retries: usize,
        response: mpsc::Receiver<Result<ResolveResponse>>,
    }
    let health = &shared.health;
    let targets: Vec<_> = shared
        .targets()
        .into_iter()
        .filter(|id| *id != shared.endpoint_id)
        .collect();
    let attempted = targets.len();
    health.set_stale_seeds(attempted.try_into().unwrap_or(u64::MAX));
    let first_page = || ResolveRequest::List {
        generation: None,
        offset: 0,
        limit: MAX_DIRECTORY_BATCH,
    };
    let mut pages = Vec::new();
    for target_id in targets {
        if let Ok(response) = network.request(target_id, first_page()) {
            pages.push(PageState {
                target_id,
                generation: None,
                offset: 0,
                retries: 0,
                response,
            });
        }
    }
    let mut learned = 0;
    let mut healthy = 0;
    let deadline = Instant::now() + internal_control_timeout(shared.control_timeout);
    while !pages.is_empty() && Instant::now() < deadline {
        let mut progressed = false;
        for index in (0..pages.len()).rev() {
            match pages[index].response.try_recv() {
                Ok(Ok(ResolveResponse::ListResult {
                    generation,
                    entries,
                    next_offset,
                })) => {
                    progressed = true;
                    pages[index].generation = Some(generation);
                    for entry in entries {
                        match shared.directory.register(entry) {
                            Ok(inserted) => learned += usize::from(inserted),
                            Err(
                                Error::OwnershipConflict { .. } | Error::RevisionConflict { .. },
                            ) => health.conflict(),
                            Err(_) => health.reject_record(),
                        }
                    }
                    if let Some(next) = next_offset.filter(|next| *next > pages[index].offset) {
                        pages[index].offset = next;
                        let request = ResolveRequest::List {
                            generation: pages[index].generation,
                            offset: next,
                            limit: MAX_DIRECTORY_BATCH,
                        };
                        match network.request(pages[index].target_id, request) {
                            Ok(response) => pages[index].response = response,
                            Err(_) => {
                                pages.swap_remove(index);
                            }
                        }
                    } else {
                        healthy += 1;
                        pages.swap_remove(index);
                    }
                }
                Ok(Ok(ResolveResponse::Rejected { .. })) if pages[index].retries < 2 => {
                    progressed = true;
                    pages[index].retries += 1;
                    pages[index].generation = None;
                    pages[index].offset = 0;
                    match network.request(pages[index].target_id, first_page()) {
                        Ok(response) => pages[index].response = response,
                        Err(_) => {
                            pages.swap_remove(index);
                        }
                    }
                }
                Ok(_) | Err(mpsc::TryRecvError::Disconnected) => {
                    progressed = true;
                    pages.swap_remove(index);
                }
                Err(mpsc::TryRecvError::Empty) => {}
            }
        }
        if !progressed {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let timed_out = !pages.is_empty();
    let stale = attempted.saturating_sub(healthy);
    health.set_stale_seeds(stale.try_into().unwrap_or(u64::MAX));
    shared.sync_names();
    if healthy > 0 || attempted == 0 {
        health.reconciled(
            crate::directory::unix_time_ms(),
            stale.try_into().unwrap_or(u64::MAX),
        );
        Ok(learned)
    } else if timed_out {
        Err(Error::ControlTimeout(shared.control_timeout))
    } else {
        Err(Error::ResolutionFailed(
            "directory reconciliation failed for every configured seed".to_string(),
        ))
    }
}

pub(crate) fn run_control_loop(
    shared: Arc<Shared>,
    command_rx: mpsc::Receiver<ControlCommand>,
    shutdown_rx: mpsc::Receiver<()>,
) {
    let network = ControlNetwork::new(&shared);
    let control_interval = (shared.lease_duration / 3)
        .max(Duration::from_millis(10))
        .min(Duration::from_secs(5));
    let mut next_maintenance = Instant::now();
    let mut next_prune = Instant::now();
    loop {
        match shutdown_rx.try_recv() {
            Ok(()) | Err(mpsc::TryRecvError::Disconnected) => break,
            Err(mpsc::TryRecvError::Empty) => {}
        }
        if Instant::now() >= next_prune {
            shared.directory.prune();
            shared.refresh_rendezvous();
            claim_standby(&shared, &network);
            next_prune = Instant::now() + PRUNE_INTERVAL;
        }
        let wait = next_maintenance
            .saturating_duration_since(Instant::now())
            .min(Duration::from_millis(50));
        match command_rx.recv_timeout(wait) {
            Ok(command) => {
                let ran_maintenance = matches!(
                    &command,
                    ControlCommand::Reconcile { .. } | ControlCommand::Renew { .. }
                );
                handle_control_command(&shared, &network, command);
                if ran_maintenance {
                    next_maintenance = Instant::now() + control_interval;
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
        if Instant::now() >= next_maintenance {
            let _ = reconcile_directory(&shared, &network);
            adopt_node_topics(&shared);
            renew_hosted_records(&shared, &network);
            next_maintenance = Instant::now() + control_interval;
        }
    }
    flush_withdrawals(&shared, &network, &command_rx);
    network.shutdown();
}

/// Send the withdrawals still queued at shutdown, within a short budget.
fn flush_withdrawals(
    shared: &Shared,
    network: &ControlNetwork,
    command_rx: &mpsc::Receiver<ControlCommand>,
) {
    let entries: Vec<_> = command_rx
        .try_iter()
        .filter_map(|command| match command {
            ControlCommand::Withdraw(entries) => Some(entries),
            _ => None,
        })
        .flatten()
        .collect();
    for batch in entries.chunks(MAX_DIRECTORY_BATCH) {
        send_withdrawals(shared, network, batch.to_vec(), SHUTDOWN_BUDGET);
    }
}

fn handle_control_command(shared: &Shared, network: &ControlNetwork, command: ControlCommand) {
    match command {
        ControlCommand::Query {
            target_ids,
            request,
            deadline,
            reply,
        } => {
            let answer = query_directory(shared, network, &target_ids, &request, deadline);
            let _ = reply.send(answer);
        }
        ControlCommand::Reconcile { reply } => {
            let _ = reply.send(reconcile_directory(shared, network));
        }
        ControlCommand::Announce(entries) => announce_records(shared, network, &entries),
        ControlCommand::Withdraw(entries) => {
            let budget = internal_control_timeout(shared.control_timeout);
            send_withdrawals(shared, network, entries, budget);
        }
        ControlCommand::Renew { reply } => {
            let _ = reply.send(renew_hosted_records(shared, network));
        }
    }
}

fn query_directory(
    shared: &Shared,
    network: &ControlNetwork,
    target_ids: &[EndpointId],
    request: &ResolveRequest,
    deadline: Instant,
) -> Result<TopicEntry> {
    let ResolveRequest::Query {
        topic,
        exchange,
        request_type_hash,
        response_type_hash,
    } = request
    else {
        return Err(Error::ControlPlane(
            "query command carried a non-query request".to_string(),
        ));
    };
    let mut pending = Vec::new();
    for target_id in target_ids {
        if let Ok(response) = network.request(*target_id, request.clone()) {
            pending.push((*target_id, response));
        }
    }
    let mut rejected: Option<Error> = None;
    while Instant::now() < deadline && !pending.is_empty() {
        let mut progressed = false;
        for index in (0..pending.len()).rev() {
            match pending[index].1.try_recv() {
                Ok(Ok(ResolveResponse::QueryResult {
                    found: true,
                    entry: Some(boxed),
                })) => {
                    let entry = *boxed;
                    if entry.topic() != topic {
                        shared.health.reject_record();
                        pending.swap_remove(index);
                        progressed = true;
                        continue;
                    }
                    // An unusable answer from one candidate must not end the query.
                    let accepted = entry
                        .validate_exchange(*exchange, *request_type_hash, *response_type_hash)
                        .and_then(|()| match shared.directory.register(entry.clone()) {
                            Err(Error::OwnershipConflict { .. })
                                if local_record_unusable(shared, request) =>
                            {
                                shared.health.conflict();
                                entry
                                    .verify(crate::directory::unix_time_ms())
                                    .map(|()| true)
                            }
                            other => other,
                        });
                    if let Err(error) = accepted {
                        tracing::debug!(
                            target_id = %pending[index].0,
                            %error,
                            "directory candidate answer rejected"
                        );
                        shared.health.reject_record();
                        rejected = Some(error);
                        pending.swap_remove(index);
                        progressed = true;
                        continue;
                    }
                    shared.sync_names();
                    return Ok(entry);
                }
                Ok(_) | Err(mpsc::TryRecvError::Disconnected) => {
                    let target_id = pending[index].0;
                    match network.request(target_id, request.clone()) {
                        Ok(response) => pending[index].1 = response,
                        Err(_) => {
                            pending.swap_remove(index);
                        }
                    }
                    progressed = true;
                }
                Err(mpsc::TryRecvError::Empty) => {}
            }
        }
        if !progressed {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    if let Some(error) = rejected {
        return Err(error);
    }
    Err(Error::ResolutionFailed(format!(
        "topic '{topic}' could not be resolved within the agent composition"
    )))
}

/// Whether the local live record for a query's topic fails the query's wire types.
fn local_record_unusable(shared: &Shared, request: &ResolveRequest) -> bool {
    let ResolveRequest::Query {
        topic,
        exchange,
        request_type_hash,
        response_type_hash,
    } = request
    else {
        return false;
    };
    shared
        .directory
        .lookup_exchange(topic, *exchange)
        .is_some_and(|local| {
            local
                .validate_exchange(*exchange, *request_type_hash, *response_type_hash)
                .is_err()
        })
}

fn renew_hosted_records(shared: &Shared, network: &ControlNetwork) -> usize {
    let _hosting = shared.hosting.lock().unwrap();
    let hosted: Vec<_> = shared.hosted.lock().unwrap().values().cloned().collect();
    let mut renewed = Vec::with_capacity(hosted.len());
    for record in hosted {
        match shared.sign(&record) {
            Ok(entry) => {
                if shared.directory.register(entry.clone()).is_ok() {
                    renewed.push(entry);
                }
            }
            Err(_) => shared.health.announcement_failed(),
        }
    }
    for batch in renewed.chunks(MAX_DIRECTORY_BATCH) {
        announce_records(shared, network, batch);
    }
    shared.sync_names();
    renewed.len()
}

/// Sign a directory record for every topic the peerbus node hosts that the
/// directory does not know: topics opened through `Agent::node()` instead of
/// the agent. The response type of two-type exchanges is not known here, so
/// those records carry none. Returns the records added.
pub(crate) fn adopt_node_topics(shared: &Shared) -> Vec<TopicEntry> {
    let _hosting = shared.hosting.lock().unwrap();
    let mut adopted = Vec::new();
    for hosted in shared.node.hosted_topics() {
        let exchange = match hosted.mode {
            peerbus::TopicMode::PubSub => ExchangeKind::PubSub,
            peerbus::TopicMode::ReqRes => ExchangeKind::ReqRes,
            peerbus::TopicMode::QueAns => ExchangeKind::QueAns,
            peerbus::TopicMode::PutAck => ExchangeKind::PutAck,
            peerbus::TopicMode::Pip => ExchangeKind::Pip,
        };
        if hosted.topic == RESOLUTION_TOPIC {
            continue;
        }
        let Ok(topic) = normalize_topic(&hosted.topic) else {
            continue;
        };
        let record = HostedRecord {
            topic,
            exchange,
            request_type_hash: hosted.type_hash,
            response_type_hash: None,
            qos: None,
            meta: Vec::new(),
            restricted: false,
        };
        let key = record.key();
        if shared.hosted.lock().unwrap().contains_key(&key)
            || shared.withdrawn.lock().unwrap().contains(&key)
        {
            continue;
        }
        let Ok(entry) = shared.sign(&record) else {
            continue;
        };
        if shared.directory.register(entry.clone()).is_err() {
            continue;
        }
        shared.hosted.lock().unwrap().insert(key, record);
        adopted.push(entry);
    }
    if !adopted.is_empty() {
        shared.sync_names();
    }
    adopted
}
