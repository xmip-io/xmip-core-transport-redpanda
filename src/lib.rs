#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    warn(
        clippy::arithmetic_side_effects,
        clippy::indexing_slicing,
        reason = "a Party's bytes are read checked; a test indexes what it built"
    )
)]

//! Streams that arrive as Redpanda records, a record a Stream as in the
//! kafka technology.
//!
//! Redpanda is a Kafka broker written to run on one binary without a
//! coordinator, and on the wire it is Kafka: Metadata, Produce and Fetch on
//! port 9092, exactly as the kafka technology speaks them. So the transport
//! here is that crate's, speaking as Redpanda (`kafka::Technology`): the
//! client, the far end, the cursor and the connections are kafka's, written
//! once. What Redpanda adds is the Admin API on port 9644 — which brokers
//! there are and whether each is alive or in maintenance, the state of the
//! cluster configuration — and a Receive Location that knows the address
//! consults it before taking work: a broker being drained hands its
//! leadership away, and a fetch made then is a fetch made twice.
//!
//! Neither crate creates topics; a topic that is not there is the broker's
//! to create on first use, or the operator's. A connection is secured as
//! the kafka technology secures it, by the same settings and the same code
//! (`kafka::Security`): TLS, Xmip's own, presenting a Party's or Xmip's own
//! certificate, and a SASL login by PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512.
//! The Admin API is secured apart, as a broker secures it ([`admin`]).
//!
//! The origin URI carries what the fetch knew:
//! `redpanda://broker/orders/0?offset=41`. A send target is
//! `redpanda://host:9092/orders`, `host:9092/orders`, or a topic alone on
//! the configured broker.
//!
//! **Built with its `declaration` feature alone** the crate is
//! [`declaration`]. The code is behind the default feature, the kafka
//! technology with it.

#[cfg(feature = "default")]
pub mod admin;
#[cfg(feature = "declaration")]
pub mod declaration;

#[cfg(feature = "default")]
use std::sync::Arc;

#[cfg(feature = "default")]
pub use admin::{Admin, AdminRequest, AdminSession, Broker, ConfigStatus, Maintenance};
#[cfg(feature = "default")]
use transport::error::{Result, TransportError};
#[cfg(feature = "default")]
use transport::loopback::{FarEnd, Loopback};
#[cfg(feature = "default")]
use transport::{ArrivalIdentity, Arrived, Configured, Directions, Transport};
#[cfg(feature = "default")]
use xcore::settings::{Read, Settings};

/// Redpanda, as kafka's transport speaks for it: its name and scheme, its
/// refusals in its words, and a send's target that names its broker bare,
/// `host:9092/orders`, beside `redpanda://host:9092/orders`.
#[cfg(feature = "default")]
static REDPANDA: kafka::Technology = kafka::Technology {
    name: "redpanda",
    package: env!("CARGO_PKG_NAME"),
    schemes: declaration::SCHEMES,
    naming: kafka::Naming::SchemeOrBare,
};

/// Kafka's transport speaking as Redpanda, and the Admin API it consults
/// before a receive.
#[cfg(feature = "default")]
#[derive(Debug)]
pub struct RedpandaTransport {
    /// Kafka's transport, speaking as Redpanda: the protocol, the security,
    /// the cursor and the connections.
    kafka: kafka::KafkaTransport,
    /// The Admin API consulted before a receive, where the `admin` setting
    /// names one.
    admin: Option<Admin>,
    /// The node the broker is, as the Admin API numbers it.
    node: i64,
}

#[cfg(feature = "default")]
impl RedpandaTransport {
    /// Speak to the broker at `broker` about `topic`, partition 0, reading
    /// from the oldest record it keeps, in the clear, consulting no Admin API.
    #[must_use]
    pub fn new(broker: impl Into<String>, topic: impl Into<String>) -> Self {
        Self::over(kafka::KafkaTransport::speaking_as(&REDPANDA, broker, topic))
    }

    /// Both ends on this machine, as kafka's loopback sets them up. The
    /// Admin API is not consulted; a send never does.
    #[must_use]
    pub fn loopback() -> Self {
        Self::over(kafka::KafkaTransport::loopback_as(&REDPANDA))
    }

    /// Over `kafka`, speaking as Redpanda, consulting no Admin API: node 0
    /// until said.
    fn over(kafka: kafka::KafkaTransport) -> Self {
        Self {
            kafka,
            admin: None,
            node: 0,
        }
    }

    /// The kafka transport this one speaks through: where a far end binds
    /// and accepts, and where the cursor stands.
    #[must_use]
    pub const fn kafka(&self) -> &kafka::KafkaTransport {
        &self.kafka
    }

    /// Consult `admin` before receiving.
    fn with_admin(mut self, admin: Admin) -> Self {
        self.admin = Some(admin);
        self
    }

    /// The node the broker is, as the Admin API numbers it; 0 until said.
    #[must_use]
    const fn on_node(mut self, node: i64) -> Self {
        self.node = node;
        self
    }

    /// Ask the Admin API, where one is configured, whether this node is fit
    /// to take work.
    ///
    /// # Errors
    /// Retryable where the node is draining or not alive — it will be back;
    /// permanent where the API knows no such node.
    fn check_ready(&self) -> Result<()> {
        let Some(admin) = &self.admin else {
            return Ok(());
        };
        let brokers = admin.brokers()?;
        let broker = brokers
            .iter()
            .find(|b| b.node_id == self.node)
            .ok_or_else(|| {
                TransportError::permanent(format!("the Admin API knows no node {}", self.node))
            })?;
        if broker.draining {
            return Err(TransportError::retryable(format!(
                "node {} is in maintenance",
                self.node
            )));
        }
        if !broker.is_alive {
            return Err(TransportError::retryable(format!(
                "node {} is not alive",
                self.node
            )));
        }
        Ok(())
    }
}

/// Kafka's answers, speaking as Redpanda; a receive asks the Admin API
/// first.
#[cfg(feature = "default")]
impl Transport for RedpandaTransport {
    fn name(&self) -> &'static str {
        self.kafka.name()
    }

    fn directions(&self) -> Directions {
        self.kafka.directions()
    }

    fn checkpoint_scope(&self) -> Option<Vec<String>> {
        self.kafka.checkpoint_scope()
    }
    fn restore_position(&self, position: &str) -> Result<()> {
        self.kafka.restore_position(position)
    }
    fn arrivals(&self) -> transport::Arrivals {
        self.kafka.arrivals()
    }

    fn waiting(&self) -> transport::Waiting {
        self.kafka.waiting()
    }

    /// Kafka's receive, once the Admin API, where consulted, says the node
    /// is taking work.
    fn receive_up_to(&self, most: usize) -> Result<Vec<Arrived>> {
        self.check_ready()?;
        self.kafka.receive_up_to(most)
    }

    fn stop_waiting(&self) {
        self.kafka.stop_waiting();
    }

    fn sending(&self) -> transport::Sending {
        self.kafka.sending()
    }

    fn taking(&self) -> transport::Taking {
        self.kafka.taking()
    }

    fn send_from(&self, target: &str, outgoing: transport::Outgoing<'_>) -> Result<()> {
        self.kafka.send_from(target, outgoing)
    }
}

/// Kafka's, speaking as Redpanda, with the Admin API's four settings.
#[cfg(feature = "default")]
impl Configured for RedpandaTransport {
    const SETTINGS: &'static Settings = declaration::SETTINGS;
    const SCHEMES: &'static [&'static str] = declaration::SCHEMES;

    fn own_target(address: &str) -> &str {
        kafka::KafkaTransport::own_target(address)
    }

    fn timeout_kept(&mut self) -> Option<&mut dyn transport::configured::TimeoutKept> {
        self.kafka.timeout_kept()
    }

    fn configured(address: &str, settings: &Read) -> Result<Self> {
        let kafka = kafka::KafkaTransport::configured_as(&REDPANDA, address, settings)?;
        let mut transport = Self::over(kafka);
        if let Some(node) = settings.optional_integer("node") {
            transport = transport.on_node(node);
        }
        let asked = |name| settings.optional_boolean(name).unwrap_or(false);
        let (tls, login) = (asked("admin_tls"), asked("admin_login"));
        let Some(admin) = settings.optional_text("admin") else {
            if tls || login {
                return Err(TransportError::permanent(format!(
                    "{}: the Location says how to reach the Admin API (admin_tls or \
                     admin_login) and names no \"admin\" address",
                    env!("CARGO_PKG_NAME")
                )));
            }
            return Ok(transport);
        };
        // The Admin API is asked within the Location's timeout, which `open`
        // hands the transport itself once it is built.
        let timeout = settings.optional_duration(transport::configured::TIMEOUT);
        let security = transport.kafka.security().beside(tls, None)?;
        let mut admin = Admin::new(admin, timeout, security)?;
        if login {
            if !admin.keeps_a_secret() {
                return Err(TransportError::permanent(format!(
                    "{}: the Location logs in to the Admin API at {} (admin_login = true) in the \
                     clear, where anyone on the way reads the password: set admin_tls = true",
                    env!("CARGO_PKG_NAME"),
                    admin.address()
                )));
            }
            admin = admin.logging_in(settings.optional_text("user").unwrap_or_default());
        }
        Ok(transport.with_admin(admin))
    }

    /// What kafka presents, presented the same way (`kafka::Security`).
    const FRAMES: &'static [transport::Frame] = kafka::KafkaTransport::FRAMES;

    /// Kafka's, and HTTP Basic where the Location logs in to the Admin API.
    fn own(&self) -> Vec<transport::Form> {
        let mut forms = self.kafka.own();
        if self.admin.as_ref().is_some_and(Admin::logs_in) {
            forms.push(admin::BASIC);
        }
        forms
    }

    /// Handed to both: to Kafka unless it is a secret for the Admin API
    /// alone.
    fn presenting(mut self, presenting: transport::Presenting) -> Result<Self> {
        if let Some(admin) = self.admin {
            self.admin = Some(admin.presenting(&presenting)?);
        }
        if presenting.first().forms() != [admin::BASIC] {
            self.kafka = self.kafka.presenting(presenting)?;
        }
        Ok(self)
    }

    /// Kafka's session renewal and its group's heartbeat.
    fn timed_by(mut self, clock: &Arc<dyn xcore::Clock>) -> Self {
        self.kafka = self.kafka.timed_by(clock);
        self
    }
}

/// Kafka's: on the wire it is Kafka, so the far end is that crate's, one
/// producer and one record.
#[cfg(feature = "default")]
impl Loopback for RedpandaTransport {
    fn arrival_identity(&self) -> ArrivalIdentity {
        self.kafka.arrival_identity()
    }

    fn far_end(&self) -> Result<Box<dyn FarEnd>> {
        self.kafka.far_end()
    }

    fn send_to(&self, address: &str, payload: &[u8]) -> Result<()> {
        self.kafka.send_to(address, payload)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka::{Event, KafkaTransport, Session};
    use std::assert_matches;
    use std::time::Duration;
    use transport::Refusal;
    use transport::arrived::next_arrival;
    use transport::payload::{edge_payloads, sized_payloads};
    use xcore::settings::Applies;

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[test]
    fn redpanda_declares_its_settings_and_reads_through_them() {
        use xcore::settings::{Given, given};
        RedpandaTransport::SETTINGS.assert_sound();
        let given = [
            given("topic", "orders"),
            ("partition".to_string(), Given::Integer(3)),
            ("offset".to_string(), Given::Integer(41)),
            given("admin", "broker:9644"),
            ("node".to_string(), Given::Integer(2)),
            given("timeout", "2s"),
        ];
        let built =
            RedpandaTransport::open("broker:9092", Applies::Receive, &given).expect("configured");
        let expected = KafkaTransport::speaking_as(&REDPANDA, "broker:9092", "orders")
            .on_partition(3)
            .reading_from(41)
            .timing_out_after(secs(2));
        assert_eq!(
            format!("{:?}", built.kafka),
            format!("{expected:?}"),
            "the topic, partition, offset and timeout, read as kafka reads them"
        );
        assert_eq!(built.kafka.cursor(), 41);
        assert_eq!(
            built.admin.as_ref().map(Admin::address),
            Some("broker:9644")
        );
        assert_eq!(built.node, 2);
        let Err(refused) = RedpandaTransport::open("broker:9092", Applies::Send, &[]) else {
            panic!("the topic is required");
        };
        assert!(refused.message.contains("\"topic\""), "{refused}");
    }

    #[test]
    fn a_connection_is_secured_by_the_settings_kafka_declares_and_read_as_kafka_reads_them() {
        use xcore::settings::given;
        let declared = |name: &str| {
            RedpandaTransport::SETTINGS
                .settings
                .iter()
                .any(|setting| setting.name == name)
        };
        for security in kafka::declaration::SECURITY {
            assert!(declared(security.name), "{}", security.name);
        }
        assert_eq!(RedpandaTransport::FRAMES, KafkaTransport::FRAMES);
        let logging_in = |sasl: &str| {
            [
                given("topic", "orders"),
                given("sasl", sasl),
                given("user", "orders"),
            ]
        };
        let built =
            RedpandaTransport::open("broker:9092", Applies::Send, &logging_in("SCRAM-SHA-512"))
                .expect("configured");
        let secured = format!("{:?}", built.kafka);
        assert!(
            secured.contains("protocol: \"SASL_PLAINTEXT\""),
            "{secured}"
        );
        assert_eq!(
            built.own(),
            [transport::Form::new(
                transport::Frame::Sasl,
                "SCRAM-SHA-512"
            )]
        );
        let Err(refused) =
            RedpandaTransport::open("broker:9092", Applies::Send, &logging_in("GSSAPI"))
        else {
            panic!("a mechanism kafka does not list is refused");
        };
        assert!(refused.message.contains("GSSAPI"), "{refused}");
    }

    #[test]
    fn a_send_location_produces_to_its_topic_and_a_target_naming_another_wins() {
        use xcore::settings::given;
        let far_end = RedpandaTransport::new("127.0.0.1:0", "orders").timing_out_after(secs(2));
        let (listener, address) = far_end.kafka().bind().expect("binding");
        let location = format!("redpanda://{address}");
        let near = std::thread::spawn(move || {
            let given = [given("topic", "orders"), given("timeout", "2s")];
            let near = RedpandaTransport::open(&location, Applies::Send, &given)?;
            near.send(RedpandaTransport::own_target(&location), b"own")?;
            near.send("invoices", b"other")
        });
        let mut session = far_end.kafka().accept_one(&listener).expect("accepting");
        let own = session.next_produce().expect("own").expect("a record");
        assert!(own.origin_uri.contains("/orders/0?"), "{}", own.origin_uri);
        let other = session.next_produce().expect("other").expect("a record");
        assert!(
            other.origin_uri.contains("/invoices/0?"),
            "{}",
            other.origin_uri
        );
        near.join().expect("thread").expect("producing");
    }

    #[test]
    fn the_transport_sends_and_receives_over_kafka_with_its_own_origin() {
        let far_end = RedpandaTransport::new("127.0.0.1:0", "orders").timing_out_after(secs(2));
        let (listener, address) = far_end.kafka().bind().expect("binding");
        let near = std::thread::spawn(move || {
            let near = RedpandaTransport::over(
                KafkaTransport::speaking_as(&REDPANDA, address.clone(), "orders").reading_from(1),
            )
            .timing_out_after(secs(2));
            near.send(&format!("redpanda://{address}/orders"), b"produced")?;
            near.send(&format!("{address}/orders"), b"again")?;
            let mut arrived = near.receive()?.into_iter();
            let one = arrived.next().expect("offset 1").taken()?;
            arrived
                .next()
                .expect("offset 2")
                .refused(Refusal::Forbidden)?;
            let refused = near.kafka().cursor();
            arrived.next().expect("offset 3").failed()?;
            let failed = near.kafka().cursor();
            let again = next_arrival(near.receive()?, "offset 3 again")?.taken()?;
            Ok::<_, TransportError>((one, [refused, failed, near.kafka().cursor()], again))
        });
        // One broker, so one connection for both sends; the receive opens
        // its own.
        let mut session = far_end.kafka().accept_one(&listener).expect("accepting");
        for expected in [&b"produced"[..], b"again"] {
            let one = session.next_produce().expect("produce").expect("one");
            assert_eq!(one.bytes, expected);
        }
        drop(session);
        let mut session = far_end
            .kafka()
            .accept_one(&listener)
            .expect("third")
            .with_records("orders", &[b"zero", b"one", b"two", b"three"]);
        let mut fetched_from = Vec::new();
        while let Some(event) = session.next_event().expect("serving") {
            if let Event::Fetched { offset, .. } = event {
                fetched_from.push(offset);
            }
        }
        let (one, cursors, again) = near.join().expect("thread").expect("round trip");
        assert_eq!(one.bytes, b"one");
        assert!(one.origin_uri.starts_with("redpanda://127.0.0.1:"));
        assert_eq!(
            cursors,
            [3, 3, 4],
            "a refused offset 2 moves the cursor past it, a failed offset 3 leaves it"
        );
        assert_eq!(again.bytes, b"three");
        assert!(again.origin_uri.ends_with("/orders/0?offset=3"));
        assert_eq!(
            fetched_from,
            [1, 3],
            "only the failed record is fetched again"
        );
        assert!(far_end.claims().is_none());
        assert_eq!(far_end.name(), "redpanda");
    }

    /// The Admin API at `address`, in the clear.
    fn asked(address: &str) -> Result<Admin> {
        let plain = kafka::Security::plain(REDPANDA.package);
        Admin::new(address, Some(secs(2)), plain)
    }

    #[test]
    fn a_node_in_maintenance_takes_no_work_until_it_is_out() {
        let (admin_listener, admin_address) = AdminSession::bind("127.0.0.1:0").expect("bind");
        let far_end = RedpandaTransport::new("127.0.0.1:0", "orders").timing_out_after(secs(2));
        let (listener, address) = far_end.kafka().bind().expect("binding");
        let near = std::thread::spawn(move || {
            let near = RedpandaTransport::new(address, "orders")
                .timing_out_after(secs(2))
                .with_admin(asked(&admin_address)?);
            let refused = near.receive().expect_err("draining");
            let arrived = near
                .receive()?
                .into_iter()
                .map(Arrived::taken)
                .collect::<Result<Vec<_>>>()?;
            assert_eq!(arrived[0].bytes, b"one");
            // Its kept connection closes with it, which ends the serving.
            drop(near);
            let unknown = RedpandaTransport::new("127.0.0.1:1", "orders")
                .on_node(7)
                .timing_out_after(secs(2))
                .with_admin(asked(&admin_address)?)
                .check_ready()
                .expect_err("no node 7");
            Ok::<_, TransportError>((refused, arrived, unknown))
        });
        let mut admin = AdminSession::new(Some(secs(2))).with_brokers(vec![Broker {
            node_id: 0,
            is_alive: true,
            membership_status: "active".to_string(),
            draining: true,
        }]);
        admin.serve_one(&admin_listener).expect("first look");
        admin
            .with_brokers(vec![Broker {
                node_id: 0,
                is_alive: true,
                membership_status: "active".to_string(),
                draining: false,
            }])
            .serve_one(&admin_listener)
            .expect("second look");
        let mut session = far_end
            .kafka()
            .accept_one(&listener)
            .expect("accepting")
            .with_records("orders", &[b"one"]);
        while session.next_event().expect("serving").is_some() {}
        AdminSession::new(Some(secs(2)))
            .serve_one(&admin_listener)
            .expect("third look");
        let (refused, arrived, unknown) = near.join().expect("thread").expect("round trip");
        assert!(refused.retryable);
        assert!(refused.message.contains("in maintenance"));
        assert_eq!(arrived.len(), 1);
        assert!(!unknown.retryable);
    }

    #[test]
    fn a_thousand_receives_connect_once_and_a_connection_the_broker_closed_is_replaced() {
        const RECEIVES: usize = 1000;
        let far_end = RedpandaTransport::new("127.0.0.1:0", "orders").timing_out_after(secs(5));
        let (listener, address) = far_end.kafka().bind().expect("binding");
        let near = RedpandaTransport::new(address, "orders").timing_out_after(secs(5));
        let fetched = |session: &mut Session, from: i64| {
            let event = session.next_event().expect("fetch");
            assert_matches!(
                event,
                Some(Event::Fetched { offset, .. }) if offset == from,
                "{event:?}"
            );
        };
        std::thread::scope(|scope| {
            let receiver = scope.spawn(|| {
                let mut arrived = 0;
                for _ in 0..RECEIVES {
                    for record in near.receive()? {
                        record.taken()?;
                        arrived += 1;
                    }
                }
                for record in near.receive()? {
                    record.taken()?;
                    arrived += 1;
                }
                Ok::<_, TransportError>(arrived)
            });
            // One connection for every fetch: one session accepted.
            let mut session = far_end
                .kafka()
                .accept_one(&listener)
                .expect("accepting")
                .with_records("orders", &[b"zero"]);
            fetched(&mut session, 0);
            for _ in 1..RECEIVES {
                fetched(&mut session, 1);
            }
            drop(session);
            let mut again = far_end
                .kafka()
                .accept_one(&listener)
                .expect("a new connection")
                .with_records("orders", &[b"zero", b"one"]);
            fetched(&mut again, 1);
            assert_eq!(receiver.join().expect("thread").expect("fetched"), 2);
        });
        assert_eq!(near.kafka().cursor(), 2);
        let kept = format!("{:?}", near.kafka());
        assert!(
            kept.contains("fetchers: Pool { opened: 2,"),
            "two fetch connections opened: {kept}"
        );
    }

    #[test]
    fn the_loopback_round_returns_the_payload_and_its_origin() {
        let loopback = RedpandaTransport::loopback();
        let arrived = loopback.round(b"record").expect("round");
        assert_eq!(arrived.bytes, b"record");
        assert!(arrived.origin_uri.ends_with("/probe/0?offset=0"));
        assert_matches!(loopback.ceiling(), None);
        assert_matches!(loopback.refuses(b"anything"), None);
    }

    #[test]
    fn the_loopback_returns_the_edge_payloads_whole() {
        let loopback = RedpandaTransport::loopback();
        for (name, payload) in [edge_payloads(), sized_payloads()].concat() {
            let arrived = loopback.round(&payload).expect(name);
            assert!(arrived.bytes == payload, "{name} came back changed");
        }
    }
}
