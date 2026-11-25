use peerbus::{DatapodMsg, ReqServer};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use crate::directory::{
    Directory, MAX_CONTROL_MESSAGE_BYTES, MAX_DIRECTORY_BATCH, RESOLUTION_TYPE_HASH,
    ResolveRequest, ResolveResponse,
};
use crate::error::Error;

use super::core::Shared;

/// Bytes a directory reply may use: the local payload slot, less the message envelope.
pub(crate) fn directory_reply_limit(local: Option<&peerbus::LocalConfig>) -> usize {
    const ENVELOPE: usize = 1024;
    local
        .map_or(MAX_CONTROL_MESSAGE_BYTES, |config| {
            config.max_payload_bytes.saturating_sub(ENVELOPE)
        })
        .min(MAX_CONTROL_MESSAGE_BYTES)
}

/// One directory page that fits in `max_bytes`; the page halves until it does.
fn bounded_list_page(
    directory: &Directory,
    generation: Option<u64>,
    offset: usize,
    mut limit: usize,
    max_bytes: usize,
) -> ResolveResponse {
    loop {
        let response = match directory.snapshot_page(generation, offset, limit) {
            Ok((generation, entries, next_offset)) => ResolveResponse::ListResult {
                generation,
                entries,
                next_offset,
            },
            Err(error) => {
                return ResolveResponse::Rejected {
                    message: error.to_string(),
                };
            }
        };
        if limit <= 1
            || response
                .to_bytes()
                .is_ok_and(|bytes| bytes.len() <= max_bytes)
        {
            return response;
        }
        limit /= 2;
    }
}

/// The resolver's answer to one decoded control request.
fn answer(shared: &Shared, request: ResolveRequest, reply_limit: usize) -> ResolveResponse {
    let directory = &shared.directory;
    let health = &shared.health;
    match request {
        ResolveRequest::Query {
            topic,
            exchange,
            request_type_hash,
            response_type_hash,
        } => {
            let entry = directory.lookup_exchange(&topic, exchange).filter(|entry| {
                entry
                    .validate_exchange(exchange, request_type_hash, response_type_hash)
                    .is_ok()
            });
            ResolveResponse::QueryResult {
                found: entry.is_some(),
                entry: entry.map(Box::new),
            }
        }
        ResolveRequest::List {
            generation,
            offset,
            limit,
        } => bounded_list_page(directory, generation, offset, limit, reply_limit),
        ResolveRequest::Announce { entries } => match directory.register_many(entries) {
            Ok(count) => ResolveResponse::Announced { count },
            Err(error) => {
                if matches!(
                    error,
                    Error::OwnershipConflict { .. } | Error::RevisionConflict { .. }
                ) {
                    health.conflict();
                } else {
                    health.reject_record();
                }
                ResolveResponse::Rejected {
                    message: error.to_string(),
                }
            }
        },
        ResolveRequest::Withdraw { entries } => {
            let mut count = 0;
            for withdrawal in entries.into_iter().take(MAX_DIRECTORY_BATCH) {
                match directory.withdraw(&withdrawal) {
                    Ok(removed) => count += usize::from(removed),
                    Err(error) => {
                        health.reject_record();
                        return ResolveResponse::Rejected {
                            message: error.to_string(),
                        };
                    }
                }
            }
            ResolveResponse::Withdrawn { count }
        }
    }
}

pub(crate) fn run_resolution_loop(
    mut server: ReqServer<DatapodMsg, DatapodMsg>,
    shared: Arc<Shared>,
    reply_limit: usize,
    shutdown_rx: mpsc::Receiver<()>,
) {
    let health = &shared.health;
    loop {
        match shutdown_rx.try_recv() {
            Ok(()) | Err(mpsc::TryRecvError::Disconnected) => break,
            Err(mpsc::TryRecvError::Empty) => {}
        }
        match server.recv_timeout(Duration::from_millis(50)) {
            Ok(Some((sample, reply))) => {
                let response = match ResolveRequest::from_bytes(sample.payload()) {
                    Ok(request) => answer(&shared, request, reply_limit),
                    Err(error) => {
                        health.reject_record();
                        ResolveResponse::Rejected {
                            message: error.to_string(),
                        }
                    }
                };
                shared.sync_names();
                match response.to_bytes() {
                    Ok(bytes) => {
                        let message = DatapodMsg::new(RESOLUTION_TYPE_HASH, bytes);
                        if let Err(error) = reply.respond(&message) {
                            health.resolver_error();
                            tracing::warn!(%error, "directory response failed");
                        }
                    }
                    Err(_) => health.resolver_error(),
                }
            }
            Ok(None) => {}
            Err(error) => {
                health.resolver_error();
                tracing::warn!(%error, "directory resolver receive failed");
            }
        }
    }
}
