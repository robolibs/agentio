//! C ABI, behind the `ffi` feature; declared in `include/agentio.h`.
//! Messages are peerbus `RawMsg` values (a `u64` kind tag plus bytes), so
//! C programs interoperate with peerbus's C and Python bindings and with
//! Rust agents that use `RawMsg`. Every function records a failure in a
//! thread-local message read by [`agentio_last_error`](crate::ffi::agentio_last_error).

use peerbus::{Publisher, RawMsg, Subscriber};
use std::cell::RefCell;
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::time::Duration;

use crate::agent::{Agent, ClientOptions, Follow, Registered, Service};
use crate::identity::IdentitySource;

thread_local! {
    static LAST_ERROR: RefCell<CString> = RefCell::new(CString::default());
}

fn set_error(message: impl std::fmt::Display) {
    let text = CString::new(message.to_string().replace('\0', " ")).unwrap_or_default();
    LAST_ERROR.with(|slot| *slot.borrow_mut() = text);
}

/// Run `body`, turning an error or a panic into `fallback` and a last-error message.
fn guard<T>(fallback: T, body: impl FnOnce() -> Result<T, String>) -> T {
    match catch_unwind(AssertUnwindSafe(body)) {
        Ok(Ok(value)) => value,
        Ok(Err(message)) => {
            set_error(message);
            fallback
        }
        Err(_) => {
            set_error("agentio panicked inside a C call");
            fallback
        }
    }
}

unsafe fn text<'a>(pointer: *const c_char, what: &str) -> Result<&'a str, String> {
    if pointer.is_null() {
        return Err(format!("{what} is NULL"));
    }
    // SAFETY: the caller passes a NUL-terminated string.
    unsafe { CStr::from_ptr(pointer) }
        .to_str()
        .map_err(|_| format!("{what} is not UTF-8"))
}

unsafe fn bytes<'a>(data: *const u8, len: usize) -> Result<&'a [u8], String> {
    match (data.is_null(), len) {
        (_, 0) => Ok(&[]),
        (true, _) => Err("byte buffer is NULL with a non-zero length".to_string()),
        // SAFETY: the caller passes `len` readable bytes at `data`.
        (false, _) => Ok(unsafe { std::slice::from_raw_parts(data, len) }),
    }
}

unsafe fn strings(items: *const *const c_char, len: usize) -> Result<Vec<String>, String> {
    if len == 0 {
        return Ok(Vec::new());
    }
    if items.is_null() {
        return Err("string array is NULL with a non-zero length".to_string());
    }
    // SAFETY: the caller passes `len` string pointers at `items`.
    let items = unsafe { std::slice::from_raw_parts(items, len) };
    items
        .iter()
        // SAFETY: each pointer is a NUL-terminated string.
        .map(|item| unsafe { text(*item, "array item") }.map(str::to_string))
        .collect()
}

/// Copy `payload` out to a caller buffer, reporting its size through `len`.
unsafe fn copy_out(payload: &[u8], out: *mut u8, cap: usize, len: *mut usize) -> c_int {
    if !len.is_null() {
        // SAFETY: `len` is NULL or writable.
        unsafe { *len = payload.len() };
    }
    if payload.len() > cap {
        set_error(format!(
            "buffer holds {cap} bytes; message has {}",
            payload.len()
        ));
        return -2;
    }
    if !payload.is_empty() {
        // SAFETY: `out` has room for `cap >= payload.len()` bytes.
        unsafe { ptr::copy_nonoverlapping(payload.as_ptr(), out, payload.len()) };
    }
    1
}

/// Options for [`agentio_agent_new`]; zero-initialize and set what you need.
#[repr(C)]
pub struct AgentioOptions {
    /// Builder name; also selects the persisted identity unless `random_identity` is set.
    pub name: *const c_char,
    /// Directory seeds as `did:key` strings.
    pub bootstrap: *const *const c_char,
    /// Number of entries in `bootstrap`.
    pub bootstrap_len: usize,
    /// Peers allowed to connect, as `did:key` strings.
    pub allow: *const *const c_char,
    /// Number of entries in `allow`.
    pub allow_len: usize,
    /// Accept connections from any peer.
    pub allow_any: bool,
    /// Use an in-memory random identity.
    pub random_identity: bool,
    /// Force QUIC between co-located agents.
    pub skip_shm: bool,
    /// Disable relay fallback.
    pub no_relay: bool,
}

/// An agent handle.
pub struct AgentioAgent {
    agent: Agent,
}

/// A hosted `RawMsg` publisher.
pub struct AgentioPublisher {
    publisher: Registered<Publisher<RawMsg>>,
}

/// A `RawMsg` subscriber that follows its topic's owner.
pub struct AgentioSubscriber {
    follow: Follow<Subscriber<RawMsg>>,
}

/// A `RawMsg` req/res service answered by a C callback on its own thread.
pub struct AgentioService {
    _service: Service,
}

/// The response a service callback fills with [`agentio_reply_set`].
pub struct AgentioReply {
    kind: u64,
    data: Vec<u8>,
}

/// A service callback: read the request, fill `reply`, return 0; any other
/// return leaves the request unanswered.
pub type AgentioHandler = extern "C" fn(
    user: *mut c_void,
    kind: u64,
    data: *const u8,
    len: usize,
    reply: *mut AgentioReply,
) -> c_int;

/// A topic listing callback.
pub type AgentioTopicFn = extern "C" fn(
    user: *mut c_void,
    topic: *const c_char,
    exchange: *const c_char,
    owner_did: *const c_char,
);

/// The calling thread's last error message, empty when none. Valid until
/// the thread's next agentio call.
#[unsafe(no_mangle)]
pub extern "C" fn agentio_last_error() -> *const c_char {
    LAST_ERROR.with(|slot| slot.borrow().as_ptr())
}

/// Build an agent; NULL on failure.
///
/// # Safety
/// `options` is NULL or points to a valid [`AgentioOptions`] whose strings and arrays are valid.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn agentio_agent_new(options: *const AgentioOptions) -> *mut AgentioAgent {
    guard(ptr::null_mut(), || {
        let mut builder = Agent::builder();
        if !options.is_null() {
            // SAFETY: checked non-NULL; the caller passes a valid struct.
            let options = unsafe { &*options };
            if !options.name.is_null() {
                // SAFETY: a NUL-terminated name.
                builder = builder.name(unsafe { text(options.name, "name") }?);
            }
            if options.random_identity {
                builder = builder.identity(IdentitySource::Random);
            }
            // SAFETY: `bootstrap_len` strings at `bootstrap`.
            builder =
                builder.bootstrap(unsafe { strings(options.bootstrap, options.bootstrap_len) }?);
            // SAFETY: `allow_len` strings at `allow`.
            builder = builder.allow_peers(unsafe { strings(options.allow, options.allow_len) }?);
            if options.allow_any {
                builder = builder.allow_any_peer();
            }
            if options.skip_shm {
                builder = builder.skip_shm();
            }
            if options.no_relay {
                builder = builder.no_relay();
            }
        }
        let agent = builder.build().map_err(|error| error.to_string())?;
        Ok(Box::into_raw(Box::new(AgentioAgent { agent })))
    })
}

/// Free an agent. NULL is ignored.
///
/// # Safety
/// `agent` is NULL or came from [`agentio_agent_new`] and is not used afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn agentio_agent_free(agent: *mut AgentioAgent) {
    if !agent.is_null() {
        // SAFETY: ownership returns from the caller.
        drop(unsafe { Box::from_raw(agent) });
    }
}

/// Write the agent's `did:key` into `out`; returns its length, or -1 on
/// failure, or -2 when `cap` is too small (the length is still reported).
///
/// # Safety
/// `agent` is valid; `out` has `cap` writable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn agentio_agent_did(
    agent: *const AgentioAgent,
    out: *mut c_char,
    cap: usize,
) -> c_int {
    guard(-1, || {
        // SAFETY: a valid agent handle.
        let agent = unsafe { agent.as_ref() }.ok_or("agent is NULL")?;
        let did = agent.agent.did_key().map_err(|error| error.to_string())?;
        let length = c_int::try_from(did.len()).unwrap_or(c_int::MAX);
        if did.len() + 1 > cap {
            set_error(format!(
                "buffer holds {cap} bytes; did needs {}",
                did.len() + 1
            ));
            return Ok(-2);
        }
        // SAFETY: `out` has room for the did and its NUL.
        unsafe {
            ptr::copy_nonoverlapping(did.as_ptr(), out.cast::<u8>(), did.len());
            *out.add(did.len()) = 0;
        }
        Ok(length)
    })
}

/// Fetch the seeds' directories now; returns records learned or -1.
///
/// # Safety
/// `agent` is valid.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn agentio_agent_reconcile(agent: *mut AgentioAgent) -> c_int {
    guard(-1, || {
        // SAFETY: a valid agent handle.
        let agent = unsafe { agent.as_ref() }.ok_or("agent is NULL")?;
        let learned = agent
            .agent
            .reconcile_now()
            .map_err(|error| error.to_string())?;
        Ok(c_int::try_from(learned).unwrap_or(c_int::MAX))
    })
}

/// Call `callback` for every live topic under `prefix`; returns the count or -1.
///
/// # Safety
/// `agent` is valid; `prefix` is a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn agentio_topics(
    agent: *const AgentioAgent,
    prefix: *const c_char,
    callback: AgentioTopicFn,
    user: *mut c_void,
) -> c_int {
    guard(-1, || {
        // SAFETY: a valid agent handle and prefix string.
        let agent = unsafe { agent.as_ref() }.ok_or("agent is NULL")?;
        let prefix = unsafe { text(prefix, "prefix") }?;
        let entries = agent
            .agent
            .topics(prefix)
            .map_err(|error| error.to_string())?;
        for entry in &entries {
            let topic = CString::new(entry.topic()).map_err(|error| error.to_string())?;
            let exchange = CString::new(entry.exchange().as_str()).unwrap_or_default();
            let owner = crate::identity::did_key::endpoint_to_did_key(&entry.endpoint_id())
                .map_err(|error| error.to_string())?;
            let owner = CString::new(owner).unwrap_or_default();
            callback(user, topic.as_ptr(), exchange.as_ptr(), owner.as_ptr());
        }
        Ok(c_int::try_from(entries.len()).unwrap_or(c_int::MAX))
    })
}

/// Host a `RawMsg` publisher; NULL on failure.
///
/// # Safety
/// `agent` is valid; `topic` is a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn agentio_publish(
    agent: *mut AgentioAgent,
    topic: *const c_char,
) -> *mut AgentioPublisher {
    guard(ptr::null_mut(), || {
        // SAFETY: a valid agent handle and topic string.
        let agent = unsafe { agent.as_ref() }.ok_or("agent is NULL")?;
        let topic = unsafe { text(topic, "topic") }?;
        let publisher = agent
            .agent
            .publish::<RawMsg>(topic)
            .map_err(|error| error.to_string())?;
        Ok(Box::into_raw(Box::new(AgentioPublisher { publisher })))
    })
}

/// Publish one message; 0 on success, -1 on failure.
///
/// # Safety
/// `publisher` is valid; `data` has `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn agentio_publisher_send(
    publisher: *mut AgentioPublisher,
    kind: u64,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(-1, || {
        // SAFETY: a valid publisher handle and byte buffer.
        let publisher = unsafe { publisher.as_mut() }.ok_or("publisher is NULL")?;
        let data = unsafe { bytes(data, len) }?;
        publisher
            .publisher
            .send(&RawMsg::new(kind, data))
            .map_err(|error| error.to_string())?;
        Ok(0)
    })
}

/// Free a publisher and withdraw its record. NULL is ignored.
///
/// # Safety
/// `publisher` is NULL or came from [`agentio_publish`] and is not used afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn agentio_publisher_free(publisher: *mut AgentioPublisher) {
    if !publisher.is_null() {
        // SAFETY: ownership returns from the caller.
        drop(unsafe { Box::from_raw(publisher) });
    }
}

/// Subscribe to a `RawMsg` topic, following its owner; waits up to
/// `wait_ms` for an owner. NULL on failure.
///
/// # Safety
/// `agent` is valid; `topic` is a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn agentio_subscribe(
    agent: *mut AgentioAgent,
    topic: *const c_char,
    wait_ms: u32,
) -> *mut AgentioSubscriber {
    guard(ptr::null_mut(), || {
        // SAFETY: a valid agent handle and topic string.
        let agent = unsafe { agent.as_ref() }.ok_or("agent is NULL")?;
        let topic = unsafe { text(topic, "topic") }?;
        let mut options = ClientOptions::new();
        if wait_ms > 0 {
            options = options.wait(Duration::from_millis(u64::from(wait_ms)));
        }
        let follow = agent
            .agent
            .subscribe_follow::<RawMsg>(topic, options)
            .map_err(|error| error.to_string())?;
        Ok(Box::into_raw(Box::new(AgentioSubscriber { follow })))
    })
}

/// Wait up to `timeout_ms` for a message: 1 with one copied out, 0 on
/// timeout, -1 on failure, -2 when `cap` is too small (`len` holds the size;
/// the message is dropped).
///
/// # Safety
/// `subscriber` is valid; `kind` and `len` are NULL or writable; `out` has `cap` writable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn agentio_subscriber_recv(
    subscriber: *mut AgentioSubscriber,
    timeout_ms: u32,
    kind: *mut u64,
    out: *mut u8,
    cap: usize,
    len: *mut usize,
) -> c_int {
    guard(-1, || {
        // SAFETY: a valid subscriber handle.
        let subscriber = unsafe { subscriber.as_mut() }.ok_or("subscriber is NULL")?;
        let timeout = Duration::from_millis(u64::from(timeout_ms));
        let Some(sample) = subscriber
            .follow
            .recv_timeout(timeout)
            .map_err(|error| error.to_string())?
        else {
            return Ok(0);
        };
        if !kind.is_null() {
            // SAFETY: `kind` is writable.
            unsafe { *kind = sample.header().kind };
        }
        // SAFETY: `out` has `cap` bytes; `len` is NULL or writable.
        Ok(unsafe { copy_out(sample.payload(), out, cap, len) })
    })
}

/// Free a subscriber. NULL is ignored.
///
/// # Safety
/// `subscriber` is NULL or came from [`agentio_subscribe`] and is not used afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn agentio_subscriber_free(subscriber: *mut AgentioSubscriber) {
    if !subscriber.is_null() {
        // SAFETY: ownership returns from the caller.
        drop(unsafe { Box::from_raw(subscriber) });
    }
}

/// Fill a service reply.
///
/// # Safety
/// `reply` came from a service callback; `data` has `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn agentio_reply_set(
    reply: *mut AgentioReply,
    kind: u64,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(-1, || {
        // SAFETY: a reply handed to the callback, and a readable buffer.
        let reply = unsafe { reply.as_mut() }.ok_or("reply is NULL")?;
        reply.kind = kind;
        reply.data = unsafe { bytes(data, len) }?.to_vec();
        Ok(0)
    })
}

/// The user pointer a service thread hands back to its callback.
struct UserData(*mut c_void);

// SAFETY: the C caller owns `user` and promises the callback may use it from the service thread.
unsafe impl Send for UserData {}

/// Serve a `RawMsg` req/res topic with `handler` on its own thread; NULL on failure.
///
/// # Safety
/// `agent` is valid; `topic` is a NUL-terminated string; `user` stays valid
/// and usable from another thread until the service is freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn agentio_serve(
    agent: *mut AgentioAgent,
    topic: *const c_char,
    handler: AgentioHandler,
    user: *mut c_void,
) -> *mut AgentioService {
    guard(ptr::null_mut(), || {
        // SAFETY: a valid agent handle and topic string.
        let agent = unsafe { agent.as_ref() }.ok_or("agent is NULL")?;
        let topic = unsafe { text(topic, "topic") }?;
        let user = UserData(user);
        let service = agent
            .agent
            .serve(topic, move |request: RawMsg| {
                let user = &user;
                let mut reply = AgentioReply {
                    kind: 0,
                    data: Vec::new(),
                };
                let status = handler(
                    user.0,
                    request.kind,
                    request.data.as_ptr(),
                    request.data.len(),
                    &mut reply,
                );
                if status != 0 {
                    tracing::debug!(status, "agentio C handler declined a request");
                }
                RawMsg::new(reply.kind, &reply.data)
            })
            .map_err(|error| error.to_string())?;
        Ok(Box::into_raw(Box::new(AgentioService {
            _service: service,
        })))
    })
}

/// Stop a service and withdraw its record. NULL is ignored.
///
/// # Safety
/// `service` is NULL or came from [`agentio_serve`] and is not used afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn agentio_service_free(service: *mut AgentioService) {
    if !service.is_null() {
        // SAFETY: ownership returns from the caller.
        drop(unsafe { Box::from_raw(service) });
    }
}

/// One `RawMsg` req/res call, waiting up to `timeout_ms` for the owner:
/// 1 with the response copied out, -1 on failure, -2 when `cap` is too small.
///
/// # Safety
/// `agent` is valid; `topic` is a NUL-terminated string; `data` has `len`
/// readable bytes; `out_kind` and `out_len` are NULL or writable; `out` has `cap` writable bytes.
#[unsafe(no_mangle)]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn agentio_call(
    agent: *mut AgentioAgent,
    topic: *const c_char,
    kind: u64,
    data: *const u8,
    len: usize,
    timeout_ms: u32,
    out_kind: *mut u64,
    out: *mut u8,
    cap: usize,
    out_len: *mut usize,
) -> c_int {
    guard(-1, || {
        // SAFETY: a valid agent handle, topic string and request buffer.
        let agent = unsafe { agent.as_ref() }.ok_or("agent is NULL")?;
        let topic = unsafe { text(topic, "topic") }?;
        let data = unsafe { bytes(data, len) }?;
        let timeout = Duration::from_millis(u64::from(timeout_ms));
        let response: RawMsg = agent
            .agent
            .call(topic, &RawMsg::new(kind, data), timeout)
            .map_err(|error| error.to_string())?;
        if !out_kind.is_null() {
            // SAFETY: `out_kind` is writable.
            unsafe { *out_kind = response.kind };
        }
        // SAFETY: `out` has `cap` bytes; `out_len` is NULL or writable.
        Ok(unsafe { copy_out(&response.data, out, cap, out_len) })
    })
}
