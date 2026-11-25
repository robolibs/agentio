use agentio::ffi::*;
use std::ffi::{CStr, CString, c_char};
use std::ptr;

fn last_error() -> String {
    // SAFETY: agentio_last_error returns a NUL-terminated thread-local string.
    unsafe { CStr::from_ptr(agentio_last_error()) }
        .to_string_lossy()
        .into_owned()
}

fn options(name: &CString) -> AgentioOptions {
    AgentioOptions {
        name: name.as_ptr(),
        bootstrap: ptr::null(),
        bootstrap_len: 0,
        allow: ptr::null(),
        allow_len: 0,
        allow_any: true,
        random_identity: true,
        skip_shm: false,
        no_relay: false,
    }
}

#[test]
fn ffi_round_trips_and_reports_errors() {
    let name = CString::new("ffi-test").unwrap();
    let topic = CString::new("/ffi/data").unwrap();
    // SAFETY: valid options, handles and buffers throughout.
    unsafe {
        let agent = agentio_agent_new(&options(&name));
        assert!(!agent.is_null(), "{}", last_error());

        let mut did = [0 as c_char; 8];
        assert_eq!(agentio_agent_did(agent, did.as_mut_ptr(), did.len()), -2);
        let mut did = [0 as c_char; 128];
        assert!(agentio_agent_did(agent, did.as_mut_ptr(), did.len()) > 0);
        assert!(
            CStr::from_ptr(did.as_ptr())
                .to_str()
                .unwrap()
                .starts_with("did:key:")
        );

        assert!(agentio_publish(agent, ptr::null()).is_null());
        assert!(last_error().contains("topic is NULL"));

        let publisher = agentio_publish(agent, topic.as_ptr());
        assert!(!publisher.is_null(), "{}", last_error());
        let subscriber = agentio_subscribe(agent, topic.as_ptr(), 2000);
        assert!(!subscriber.is_null(), "{}", last_error());

        let payload = b"0123456789";
        let mut small = [0u8; 4];
        let (mut kind, mut len) = (0u64, 0usize);
        let mut status = 0;
        for _ in 0..50 {
            assert_eq!(
                agentio_publisher_send(publisher, 3, payload.as_ptr(), payload.len()),
                0
            );
            status = agentio_subscriber_recv(
                subscriber,
                100,
                &mut kind,
                small.as_mut_ptr(),
                small.len(),
                &mut len,
            );
            if status != 0 {
                break;
            }
        }
        assert_eq!(status, -2);
        assert_eq!(len, payload.len());
        assert_eq!(kind, 3);

        agentio_subscriber_free(subscriber);
        agentio_publisher_free(publisher);
        agentio_agent_free(agent);
        agentio_agent_free(ptr::null_mut());
    }
}
