//! The Redpanda Admin API, on port 9644: what a Redpanda broker says about
//! itself that a Kafka broker does not. JSON over HTTP/1.1, by the
//! estate's one codec, `net::http`, either side, and judged by the http
//! technology's status rule (`http::status`).
//!
//! **Secured as the Location says**, apart from its Kafka connections, since
//! a broker secures the two listeners apart: in Xmip's TLS under
//! `admin_tls`, by the kafka technology's code for a connection
//! (`kafka::Security`), a client certificate presented where the API asks
//! for one; and logged in by HTTP Basic under `admin_login`, the
//! Location's own secret read as each request is made and said by the
//! mechanism's module (ADR-0068).
//!
//! Three calls, the ones a Location consults before taking work: the
//! brokers and whether each is alive or draining, the cluster
//! configuration's status, and putting a broker into or out of maintenance.
//! The far end, [`AdminSession`], answers those three from memory so a test
//! and the System Tests can stand in for a broker.

use std::io::BufReader;
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

use kafka::Security;
use kafka::security::Duplex;
use net::http::{Request, Response, Streamed};
use serde_json::{Value, json};
use transport::error::{Result, TransportError, classify, protocol_error};
use transport::pool::{Pooled, quiet};
use transport::presenting::{said_in, without_user};
use transport::{Form, Frame, Pool, Presenting, socket};

/// The form the Location's own secret logs in to the API in: HTTP Basic.
pub(crate) const BASIC: Form = Form::new(Frame::Authorization, "Basic");

const TECHNOLOGY: &str = env!("CARGO_PKG_NAME");

/// One broker as `GET /v1/brokers` describes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Broker {
    pub node_id: i64,
    pub is_alive: bool,
    /// `active`, or `draining` while leaving.
    pub membership_status: String,
    /// In maintenance: leadership moved away, no work taken.
    pub draining: bool,
}

/// One node's view of the cluster configuration, from
/// `GET /v1/cluster_config/status`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigStatus {
    pub node_id: i64,
    /// Whether a change is waiting for a restart to take.
    pub restart: bool,
    pub config_version: i64,
    /// Properties the node could not read.
    pub invalid: Vec<String>,
}

/// Whether a broker goes into maintenance or comes out of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Maintenance {
    /// Drained: its leadership handed away, no work taken (`PUT`).
    Enter,
    /// Back to taking work (`DELETE`).
    Leave,
}

/// The client's side: the API's address, how it is connected to and logged
/// in to, and the connections kept to it between calls.
#[derive(Debug)]
pub struct Admin {
    address: String,
    timeout: Option<Duration>,
    security: Security,
    /// The user logged in as, and the secret presented for it, where the
    /// Location logs in.
    login: Option<Login>,
    connections: Pool<Kept>,
}

#[derive(Debug)]
struct Login {
    user: String,
    presenting: Option<Presenting>,
}

/// A connection kept open between calls, TLS or not.
struct Kept {
    connection: BufReader<Box<dyn Duplex>>,
    /// The socket beneath, which says whether the API closed it.
    socket: TcpStream,
    /// Whether its last answer left it open for the next call.
    open: bool,
}

impl Pooled for Kept {
    fn usable(&mut self) -> bool {
        self.open && self.connection.buffer().is_empty() && quiet(&self.socket)
    }
}

impl Kept {
    fn exchange(&mut self, request: &Request) -> Result<Response> {
        let body = Streamed::held(&request.body);
        let (answer, open) = net::http::exchange_kept(&mut self.connection, request, body)?;
        self.open = open;
        Ok(answer)
    }
}

impl Admin {
    /// Speak to the Admin API at `address`, `host:9644`, connecting as
    /// `security` says.
    ///
    /// # Errors
    /// Where `address` is not a host and port.
    pub fn new(address: &str, timeout: Option<Duration>, security: Security) -> Result<Self> {
        // Read as an address once, so that a wrong one is refused here.
        let address = net::Endpoint::parse(&format!("http://{address}"))?.address();
        Ok(Self {
            address,
            timeout,
            security,
            login: None,
            connections: Pool::new(),
        })
    }

    /// The same, logging in to every request as `user`, by the secret the
    /// Location is handed ([`Admin::presenting`]).
    #[must_use]
    pub fn logging_in(mut self, user: impl Into<String>) -> Self {
        self.login = Some(Login {
            user: user.into(),
            presenting: None,
        });
        self
    }

    /// The same, handed `presenting`: its certificate in TLS, and the
    /// Location's own secret where it logs in.
    ///
    /// # Errors
    /// Where it logs in and what is handed goes out in no HTTP
    /// `Authorization`, or no user is named to present it for.
    pub fn presenting(mut self, presenting: &Presenting) -> Result<Self> {
        if let Some(login) = &mut self.login {
            let Some((held, _)) = presenting.framed(Frame::Authorization) else {
                return Err(TransportError::permanent(format!(
                    "{TECHNOLOGY}: the Location logs in to the Admin API by HTTP Basic \
                     (admin_login = true), which its own secret does, and {} does not",
                    presenting.whose()
                )));
            };
            if held.user(&login.user).is_empty() {
                return Err(without_user(held, "user"));
            }
            login.presenting = Some(presenting.clone());
        }
        let tls = self.security.channel(&self.address).is_protected();
        self.security = self.security.beside(tls, Some(presenting.clone()))?;
        Ok(self)
    }

    /// Whether what it logs in with stays with the two ends: in TLS, or on
    /// this machine.
    pub(crate) fn keeps_a_secret(&self) -> bool {
        self.security.channel(&self.address).keeps_a_secret()
    }

    /// Whether it logs in.
    pub(crate) const fn logs_in(&self) -> bool {
        self.login.is_some()
    }

    /// The API's address, `host:9644`.
    #[must_use]
    pub fn address(&self) -> &str {
        &self.address
    }

    /// What this request logs in with, its secret read now.
    fn authorization(&self) -> Result<Option<String>> {
        let Some(login) = &self.login else {
            return Ok(None);
        };
        let channel = self.security.channel(&self.address);
        let presenting = login.presenting.as_ref();
        said_in(
            presenting,
            Frame::Authorization,
            &login.user,
            &channel,
            TECHNOLOGY,
        )?
        .map(Some)
        .ok_or_else(|| {
            TransportError::permanent(format!(
                "{TECHNOLOGY}: the Location logs in to the Admin API (admin_login = true) \
                     and names no secret to present"
            ))
        })
    }

    fn connected(&self) -> Result<Kept> {
        let tcp = socket::connect_tcp(&self.address, self.timeout)?;
        let socket = tcp
            .try_clone()
            .map_err(|e| classify("keeping the socket", &e))?;
        let host = net::authority::host_of(&self.address);
        Ok(Kept {
            connection: BufReader::new(self.security.wrap(host, tcp)?),
            socket,
            open: true,
        })
    }

    /// Every broker in the cluster.
    ///
    /// # Errors
    /// Where the API could not be reached or answered something else.
    pub fn brokers(&self) -> Result<Vec<Broker>> {
        let answer = self.call("GET", "/v1/brokers")?;
        let brokers = answer
            .as_array()
            .ok_or_else(|| protocol_error("brokers that are not a list"))?;
        Ok(brokers
            .iter()
            .map(|b| Broker {
                node_id: b["node_id"].as_i64().unwrap_or(-1),
                is_alive: b["is_alive"].as_bool().unwrap_or(false),
                membership_status: b["membership_status"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
                draining: b
                    .pointer("/maintenance_status/draining")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            })
            .collect())
    }

    /// The configuration status of every node.
    ///
    /// # Errors
    /// Where the API could not be reached or answered something else.
    #[cfg(test)]
    fn cluster_config_status(&self) -> Result<Vec<ConfigStatus>> {
        let answer = self.call("GET", "/v1/cluster_config/status")?;
        let nodes = answer
            .as_array()
            .ok_or_else(|| protocol_error("a status that is not a list"))?;
        Ok(nodes
            .iter()
            .map(|n| ConfigStatus {
                node_id: n["node_id"].as_i64().unwrap_or(-1),
                restart: n["restart"].as_bool().unwrap_or(false),
                config_version: n["config_version"].as_i64().unwrap_or(0),
                invalid: n["invalid"].as_array().map_or_default(|i| {
                    i.iter()
                        .filter_map(Value::as_str)
                        .map(String::from)
                        .collect()
                }),
            })
            .collect())
    }

    /// Put `node_id` into maintenance, or take it out.
    ///
    /// # Errors
    /// Where the API could not be reached or refused.
    pub fn maintenance(&self, node_id: i64, maintenance: Maintenance) -> Result<()> {
        let method = match maintenance {
            Maintenance::Enter => "PUT",
            Maintenance::Leave => "DELETE",
        };
        self.call(method, &format!("/v1/brokers/{node_id}/maintenance"))
            .map(|_| ())
    }

    fn call(&self, method: &str, path: &str) -> Result<Value> {
        let mut request = Request::new(method, path)
            .header(codec::header::HOST, &self.address)
            .header(codec::header::ACCEPT, codec::mime::JSON);
        if let Some(authorization) = self.authorization()? {
            request = request.header(codec::header::AUTHORIZATION, &authorization);
        }
        let answer = self.connections.exchange(
            self.address.as_str(),
            || self.connected(),
            |kept| kept.exchange(&request),
        )?;
        let answer = http::status::judge(
            "the Admin API",
            answer,
            |_| format!("to {method} {path}"),
            |_| false,
        )?;
        if answer.body.is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_slice(&answer.body)
            .map_err(|e| protocol_error(format!("an answer that is not JSON: {e}")))
    }
}

/// What a request to [`AdminSession`] asked, as it reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminRequest {
    pub method: String,
    pub path: String,
    /// What it logged in with, as it came.
    pub authorization: Option<String>,
    /// What a TLS handshake proved of the client.
    pub observed: Vec<(String, String)>,
}

/// A client's connection, and what its TLS handshake proved of it.
type Answering = (Box<dyn Duplex>, Vec<(String, String)>);

/// The API's side, from memory: one cluster of brokers, each in or out of
/// maintenance as the requests leave it.
#[derive(Debug)]
pub struct AdminSession {
    brokers: Vec<Broker>,
    config_version: i64,
    timeout: Option<Duration>,
    /// The `Authorization` every request must hold, where one is asked for.
    requires: Option<String>,
    /// What answers in TLS, where the API does.
    #[cfg(feature = "tls")]
    guard: Option<transport::Guard>,
}

impl AdminSession {
    /// One broker, node 0, alive and active.
    #[must_use]
    pub fn new(timeout: Option<Duration>) -> Self {
        Self {
            brokers: vec![Broker {
                node_id: 0,
                is_alive: true,
                membership_status: "active".to_string(),
                draining: false,
            }],
            config_version: 1,
            timeout,
            requires: None,
            #[cfg(feature = "tls")]
            guard: None,
        }
    }

    /// Refuse with 401 every request without this `Authorization`, as a
    /// broker does under `admin_api_require_auth`.
    #[must_use]
    pub fn requiring(mut self, authorization: impl Into<String>) -> Self {
        self.requires = Some(authorization.into());
        self
    }

    /// Answer in TLS, through `guard`, the node's.
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn guarded(mut self, guard: transport::Guard) -> Self {
        self.guard = Some(guard);
        self
    }

    /// These brokers rather than the one.
    #[must_use]
    pub fn with_brokers(mut self, brokers: Vec<Broker>) -> Self {
        self.brokers = brokers;
        self
    }

    /// The brokers as the requests so far have left them.
    #[must_use]
    pub fn brokers(&self) -> &[Broker] {
        &self.brokers
    }

    /// Bind the listener and report the address actually assigned.
    ///
    /// # Errors
    /// Where the address is taken, malformed, or not permitted.
    pub fn bind(bind: &str) -> Result<(TcpListener, String)> {
        socket::bind_tcp(bind)
    }

    /// Accept one connection, answer its one request, and report what it
    /// asked.
    ///
    /// # Errors
    /// Where the connection could not be accepted or the request was not
    /// HTTP.
    pub fn serve_one(&mut self, listener: &TcpListener) -> Result<AdminRequest> {
        let (stream, _) = socket::accept_tcp(listener, self.timeout)?;
        #[cfg(feature = "tls")]
        let (connection, observed) = self.answered(stream)?;
        #[cfg(not(feature = "tls"))]
        let (connection, observed): Answering = (Box::new(stream), Vec::new());
        let mut connection = BufReader::new(connection);
        let asked = net::http::read_request(&mut connection)?
            .ok_or_else(|| protocol_error("a connection that sent no request"))?;
        let authorization = asked
            .header_value(codec::header::AUTHORIZATION)
            .map(str::to_owned);
        let request = AdminRequest {
            authorization,
            observed,
            method: asked.method,
            path: asked.path,
        };
        let (code, body) = self.answer(&request);
        // One request a connection, and the client told so.
        let answer = Response::new(code)
            .header(codec::header::CONTENT_TYPE, codec::mime::JSON)
            .header(codec::header::CONNECTION, "close")
            .body(body.to_string().as_bytes());
        net::http::write_response(connection.get_mut(), &answer)?;
        Ok(request)
    }

    /// `stream` in TLS where the session answers in it, and what its
    /// handshake proved of the client.
    #[cfg(feature = "tls")]
    fn answered(&self, stream: TcpStream) -> Result<Answering> {
        if let Some(guard) = &self.guard {
            let (guarded, observed) = guard.answer(stream)?;
            return Ok((Box::new(guarded), observed));
        }
        Ok((Box::new(stream), Vec::new()))
    }

    fn answer(&mut self, request: &AdminRequest) -> (u16, Value) {
        if self.requires.is_some() && self.requires != request.authorization {
            return (401, json!({ "message": "Unauthorized" }));
        }
        let segments: Vec<&str> = request.path.trim_matches('/').split('/').collect();
        match (request.method.as_str(), segments.as_slice()) {
            ("GET", ["v1", "brokers"]) => (200, self.brokers_json()),
            ("GET", ["v1", "cluster_config", "status"]) => {
                let nodes: Vec<Value> = self
                    .brokers
                    .iter()
                    .map(|b| {
                        json!({
                            "node_id": b.node_id,
                            "restart": false,
                            "config_version": self.config_version,
                            "invalid": [],
                            "unknown": [],
                        })
                    })
                    .collect();
                (200, Value::Array(nodes))
            }
            ("PUT" | "DELETE", ["v1", "brokers", id, "maintenance"]) => {
                let id: i64 = id.parse().unwrap_or(-1);
                match self.brokers.iter_mut().find(|b| b.node_id == id) {
                    Some(broker) => {
                        broker.draining = request.method == "PUT";
                        (200, json!({}))
                    }
                    None => (404, json!({ "message": "node not found" })),
                }
            }
            _ => (404, json!({ "message": "not served here" })),
        }
    }

    fn brokers_json(&self) -> Value {
        let brokers: Vec<Value> = self
            .brokers
            .iter()
            .map(|b| {
                json!({
                    "node_id": b.node_id,
                    "num_cores": 1,
                    "membership_status": b.membership_status,
                    "is_alive": b.is_alive,
                    "maintenance_status": { "draining": b.draining, "finished": b.draining },
                })
            })
            .collect();
        Value::Array(brokers)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    /// The API at `address`, in the clear and logged in to by nothing.
    fn admin(address: &str) -> Result<Admin> {
        Admin::new(address, Some(secs(2)), Security::plain(TECHNOLOGY))
    }

    #[test]
    fn the_three_calls_are_answered_and_maintenance_sticks() {
        let (listener, address) = AdminSession::bind("127.0.0.1:0").expect("bind");
        let client = std::thread::spawn(move || {
            let admin = admin(&address)?;
            let before = admin.brokers()?;
            admin.maintenance(0, Maintenance::Enter)?;
            let during = admin.brokers()?;
            admin.maintenance(0, Maintenance::Leave)?;
            let status = admin.cluster_config_status()?;
            let missing = admin.maintenance(9, Maintenance::Enter);
            Ok::<_, TransportError>((before, during, status, missing))
        });
        let mut session = AdminSession::new(Some(secs(2)));
        let mut asked = Vec::new();
        for _ in 0..6 {
            asked.push(session.serve_one(&listener).expect("serving"));
        }
        assert_eq!(asked[1].method, "PUT");
        assert_eq!(asked[1].path, "/v1/brokers/0/maintenance");
        assert_eq!(asked[3].method, "DELETE");
        assert!(!session.brokers()[0].draining);
        let (before, during, status, missing) = client.join().expect("thread").expect("calls");
        assert_eq!(before.len(), 1);
        assert!(before[0].is_alive && !before[0].draining);
        assert_eq!(before[0].membership_status, "active");
        assert!(during[0].draining);
        assert_eq!(status[0].config_version, 1);
        assert_eq!(status[0].invalid, [] as [String; 0]);
        assert!(!missing.expect_err("node 9").retryable);
    }

    #[test]
    fn what_is_not_the_admin_api_is_refused() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address").to_string();
        std::thread::spawn(move || {
            for answer in [
                &b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nnot"[..],
                &b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n"[..],
                &b"220 mail.example ESMTP\r\n\r\n"[..],
            ] {
                let (mut stream, _) = listener.accept().expect("accept");
                let mut sink = [0u8; 1024];
                let asked = stream.read(&mut sink).expect("the request");
                assert!(asked > 0, "the client asks before it is answered");
                stream.write_all(answer).expect("write");
            }
        });
        let admin = admin(&address).expect("an address");
        assert!(!admin.brokers().expect_err("not json").retryable);
        assert!(admin.brokers().expect_err("503").retryable);
        assert!(!admin.brokers().expect_err("not http").retryable);
        let (listener, address) = AdminSession::bind("127.0.0.1:0").expect("bind");
        std::thread::spawn(move || {
            let mut stream = TcpStream::connect(address).expect("connect");
            stream.write_all(b"\r\n").expect("write");
        });
        let mut session = AdminSession::new(Some(secs(2)));
        assert!(
            !session
                .serve_one(&listener)
                .expect_err("no request line")
                .retryable
        );
    }
}
