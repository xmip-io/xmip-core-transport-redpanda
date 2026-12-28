//! A Receive Location before a Redpanda whose Admin API is secured: asked in
//! TLS, by its own certificate where the API asks for one, and logged in to
//! with the Location's own secret; and what cannot be is refused as the
//! node starts.
#![cfg(feature = "tls")]

use std::sync::Arc;
use std::thread;
use std::time::Duration;

use kafka::Security;
use transport::secured::Kept;
use transport::{Configured, Form, Frame};
use xcore::SecretKind;
use xcore::settings::{Applies, Given, given};
use xmip_core_transport_redpanda::{Admin, AdminSession, RedpandaTransport};

const TIMEOUT: Option<Duration> = Some(Duration::from_secs(5));
const PACKAGE: &str = "xmip-core-transport-redpanda";

/// The Admin API's form, presented by the capability's stand-in: `Basic`
/// and the secret as it is held (ADR-0068).
const BASIC: &[Form] = &[Form::new(Frame::Authorization, "Basic")];

/// A form Kafka alone carries.
const SCRAM: &[Form] = &[Form::new(Frame::Sasl, "SCRAM-SHA-256")];

fn flag(name: &str) -> (String, Given) {
    (name.to_string(), Given::Boolean(true))
}

/// Why a Receive Location with `settings` beside its topic, handed the
/// secret `admin-secret`, is refused.
#[cfg(test)]
fn refused(settings: &[(String, Given)], forms: &'static [Form]) -> String {
    let mut given = vec![given("topic", "orders")];
    given.extend_from_slice(settings);
    let kept = Arc::new(Kept::default());
    RedpandaTransport::open("broker:9092", Applies::Receive, &given)
        .and_then(|built| built.presenting(kept.presenting_in("admin-secret", forms)))
        .expect_err("refused")
        .message
}

#[test]
fn the_admin_api_is_asked_in_tls_and_logged_in_to_with_the_locations_secret() {
    let (server, key) = tls::fixture::signed("localhost");
    let config = tls::server_config(server.as_bytes(), key.as_bytes()).expect("a server");
    let trust = tls::ClientSettings::anchored(server.as_bytes()).expect("anchored");
    let security = Security::plain(PACKAGE).trusting(trust.named("localhost"));
    let kept = Arc::new(Kept::default());
    let (right, wrong) = (Kept::drawn(), Kept::drawn());
    let (listener, address) = AdminSession::bind("127.0.0.1:0").expect("bound");
    let mut session = AdminSession::new(TIMEOUT)
        .guarded(transport::Guard::new(Arc::new(config)))
        .requiring(format!("Basic {right}"));
    let admin = Admin::new(&address, TIMEOUT, security)
        .expect("an address")
        .logging_in("operator")
        .presenting(&kept.presenting_in("admin-secret", BASIC))
        .expect("presented");
    for (password, admitted) in [(&wrong, false), (&right, true)] {
        // Read at each request: a secret changed is the next one's.
        kept.set("admin-secret", SecretKind::Password, password);
        thread::scope(|scope| {
            let asked = scope.spawn(|| admin.brokers());
            let request = session.serve_one(&listener).expect("served in TLS");
            assert_eq!(request.authorization, Some(format!("Basic {password}")));
            let answered = asked.join().expect("the client");
            assert_eq!(answered.is_ok(), admitted, "{answered:?}");
            if let Err(refused) = answered {
                assert!(refused.message.contains("401"), "{refused}");
                assert!(!refused.message.contains(password.as_str()), "{refused}");
            }
        });
    }
}

#[test]
fn the_admin_api_is_presented_the_certificate_it_asks_for() {
    let (server, key) = tls::fixture::signed("localhost");
    let (client, certificate) = tls::fixture::signed("xmip.example");
    let config = tls::Identity::from_pem(server.as_bytes(), key.as_bytes(), client.as_bytes())
        .and_then(|identity| identity.server())
        .expect("a server");
    let trust = tls::ClientSettings::anchored(server.as_bytes()).expect("anchored");
    let security = Security::plain(PACKAGE).trusting(trust.named("localhost"));
    let kept = Arc::new(Kept::default());
    kept.set("own", SecretKind::Certificate, &certificate);
    let (listener, address) = AdminSession::bind("127.0.0.1:0").expect("bound");
    let mut session = AdminSession::new(TIMEOUT).guarded(transport::Guard::new(Arc::new(config)));
    let admin = Admin::new(&address, TIMEOUT, security)
        .expect("an address")
        .presenting(&kept.xmip("node", "own"))
        .expect("presented");
    thread::scope(|scope| {
        let asked = scope.spawn(|| admin.brokers());
        let request = session.serve_one(&listener).expect("served in TLS");
        assert!(!request.observed.is_empty(), "the certificate, proven");
        assert_eq!(
            asked.join().expect("the client").expect("answered").len(),
            1
        );
    });
}

#[test]
fn a_location_that_cannot_reach_the_admin_api_as_it_says_is_refused_as_the_node_starts() {
    let unnamed = refused(&[flag("admin_login")], BASIC);
    assert!(unnamed.contains("no \"admin\" address"), "{unnamed}");
    let login = [
        given("admin", "broker:9644"),
        flag("admin_login"),
        given("user", "operator"),
    ];
    let clear = refused(&login, BASIC);
    assert!(clear.contains("set admin_tls = true"), "{clear}");
    let admin = || {
        vec![
            given("admin", "broker:9644"),
            flag("admin_tls"),
            flag("admin_login"),
        ]
    };
    let nobody = refused(&admin(), BASIC);
    assert!(nobody.contains("user"), "{nobody}");
    let mut named = admin();
    named.push(given("user", "operator"));
    let formless = refused(&named, SCRAM);
    assert!(formless.contains("HTTP Basic"), "{formless}");
}

#[test]
fn a_secret_for_the_admin_api_alone_leaves_kafka_logged_in_by_nothing() {
    let given = [
        given("topic", "orders"),
        given("admin", "127.0.0.1:9644"),
        flag("admin_login"),
        given("user", "operator"),
    ];
    let built = RedpandaTransport::open("broker:9092", Applies::Receive, &given).expect("built");
    assert_eq!(built.own(), BASIC);
    let kept = Arc::new(Kept::default());
    built
        .presenting(kept.presenting_in("admin-secret", BASIC))
        .expect("Kafka is not asked to present it");
}
