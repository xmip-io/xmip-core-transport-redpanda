//! The transport against a real Redpanda and its Admin API: left out of
//! every run that names none. What it speaks as Kafka is the kafka
//! technology's to test, by its own `brokers` program on the same cluster.
//!
//! `XMIP_REDPANDA=host:port` names a broker that creates a topic on first
//! use, and `XMIP_REDPANDA_ADMIN=node@host:port` its number and its Admin
//! API, in the clear and asking for no login; the cluster has another node,
//! or it goes into no maintenance.
//!
//! `XMIP_REDPANDA_SECURED=user@host:port` names an Admin API in TLS that asks
//! for a login (`admin_api_require_auth`), `XMIP_REDPANDA_BASIC` holds the
//! login, `user:password` in base64, and `XMIP_REDPANDA_CA`
//! the file of the certificate to trust.
//!
//! `cargo test -p xmip-core-transport-redpanda --all-features --test brokers -- --ignored`

use std::time::Duration;

use transport::{Configured, Transport, TransportError};
use xcore::settings::{Applies, Given, given};
use xcore::{Clock, SystemClock};
use xmip_core_transport_redpanda::{Admin, Maintenance, RedpandaTransport};

const TIMEOUT: Duration = Duration::from_secs(30);

/// What `ask` answers, asked again while it says that may mend, as the
/// runtime does: a leader is moving, or a node's state is.
#[cfg(test)]
fn mended<T>(ask: impl Fn() -> Result<T, TransportError>) -> T {
    loop {
        match ask() {
            Ok(answered) => return answered,
            Err(failed) => assert!(failed.retryable, "{failed}"),
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// What `near` receives next, each record taken, asked for until something
/// comes.
#[cfg(test)]
fn received(near: &RedpandaTransport) -> Vec<Vec<u8>> {
    loop {
        let arrived = mended(|| near.receive());
        if !arrived.is_empty() {
            let taken = arrived.into_iter().map(|one| one.taken().expect("taken"));
            return taken.map(|one| one.bytes).collect();
        }
    }
}

#[test]
#[ignore = "needs a real Redpanda: XMIP_REDPANDA=host:port, XMIP_REDPANDA_ADMIN=node@host:port"]
fn a_node_in_maintenance_takes_no_work_until_it_is_out() {
    let broker = std::env::var("XMIP_REDPANDA").expect("XMIP_REDPANDA=host:port");
    let named = std::env::var("XMIP_REDPANDA_ADMIN").expect("XMIP_REDPANDA_ADMIN=node@host:port");
    let (node, address) = named.split_once('@').expect("node@host:port");
    let node: i64 = node.parse().expect("a node's number");
    let topic = format!("xmip-maintenance-{}", SystemClock.unix_timestamp_nanos());
    let sending = RedpandaTransport::new(&broker, &topic).timing_out_after(TIMEOUT);
    mended(|| sending.send(&topic, b"one"));
    let settings = [
        given("topic", &topic),
        given("admin", address),
        ("node".to_string(), Given::Integer(node)),
        given("timeout", "30s"),
    ];
    let near = RedpandaTransport::open(&broker, Applies::Receive, &settings).expect("built");
    assert_eq!(received(&near), [b"one"]);
    let plain = kafka::Security::plain("test");
    let admin = Admin::new(address, Some(TIMEOUT), plain).expect("an address");
    let brokers = admin.brokers().expect("asked");
    let alive = |status: &str| status == "active";
    assert!(
        brokers
            .iter()
            .any(|one| one.node_id == node && one.is_alive && alive(&one.membership_status)),
        "{brokers:?}"
    );
    mended(|| admin.maintenance(node, Maintenance::Enter));
    // Redpanda lists the node as draining a moment after it said yes.
    let refused = loop {
        if let Err(refused) = near.receive() {
            break refused;
        }
    };
    mended(|| admin.maintenance(node, Maintenance::Leave));
    assert!(refused.retryable, "{refused}");
    assert!(refused.message.contains("in maintenance"), "{refused}");
    mended(|| sending.send(&topic, b"two"));
    assert_eq!(received(&near), [b"two"]);
    let unknown = [
        given("topic", &topic),
        given("admin", address),
        ("node".to_string(), Given::Integer(999)),
    ];
    let unknown = RedpandaTransport::open(&broker, Applies::Receive, &unknown).expect("built");
    let refused = unknown.receive().expect_err("no node 999");
    assert!(!refused.retryable, "{refused}");
}

#[cfg(feature = "tls")]
#[test]
#[ignore = "needs a real Redpanda: XMIP_REDPANDA_SECURED=user@host:port, XMIP_REDPANDA_BASIC, XMIP_REDPANDA_CA"]
fn the_admin_api_is_asked_in_tls_and_logged_in_to() {
    use std::sync::Arc;
    use transport::secured::Kept;
    use transport::{Form, Frame};
    use xcore::SecretKind;

    const BASIC: &[Form] = &[Form::new(Frame::Authorization, "Basic")];
    let named = std::env::var("XMIP_REDPANDA_SECURED").expect("user@host:port");
    let (user, address) = named.rsplit_once('@').expect("user@host:port");
    let login = std::env::var("XMIP_REDPANDA_BASIC").expect("user:password in base64");
    let trusted = std::env::var("XMIP_REDPANDA_CA").expect("XMIP_REDPANDA_CA=file");
    let trusted = std::fs::read(trusted).expect("the certificate");
    let trust = tls::ClientSettings::anchored(&trusted).expect("anchored");
    let kept = Arc::new(Kept::default());
    // The stand-in presenter says the secret as it is held (ADR-0068).
    let asked = |held: String| {
        kept.set("admin-secret", SecretKind::Password, &held);
        let security = kafka::Security::plain("test").trusting(trust.clone());
        Admin::new(address, Some(TIMEOUT), security)
            .expect("an address")
            .logging_in(user)
            .presenting(&kept.presenting_in("admin-secret", BASIC))
            .expect("presented")
            .brokers()
    };
    let brokers = asked(login).expect("logged in");
    assert_ne!(brokers.len(), 0);
    // operator:wrong
    let refused = asked("b3BlcmF0b3I6d3Jvbmc=".to_string()).expect_err("a wrong password");
    assert!(refused.message.contains("401"), "{refused}");
}
