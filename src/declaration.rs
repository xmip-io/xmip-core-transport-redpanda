//! This technology's declaration: the transport guide's "The declaration",
//! `module/core/capability/transport/doc/adding-a-transport.md`. What
//! kafka's transport reads, which is this technology's too — the topic, the
//! partition, the offset, the timeout and what secures a connection to a
//! broker — is the kafka technology's declaration, said once for both;
//! Redpanda's own are the Admin API's two.

use xcore::settings::{Applies, Kind, Presence, Setting, Settings};

/// Every setting a Location takes beyond its address, the broker,
/// `host:9092`: where a Location connects and asks for the partition's
/// leader.
pub const SETTINGS: &Settings = &Settings {
    technology: env!("CARGO_PKG_NAME"),
    settings: &[
        kafka::declaration::TOPIC,
        kafka::declaration::PARTITION,
        kafka::declaration::OFFSET,
        Setting {
            name: "admin",
            kind: Kind::Address,
            presence: Presence::Optional,
            meaning: "The Admin API, `host:9644`, consulted before a receive takes work; \
                      not consulted when left out.",
            applies: Applies::Receive,
        },
        Setting {
            name: "node",
            kind: Kind::Integer {
                minimum: 0,
                maximum: i64::MAX,
            },
            presence: Presence::Optional,
            meaning: "The node the broker is, as the Admin API numbers it; node 0 when left \
                      out.",
            applies: Applies::Receive,
        },
        kafka::declaration::TIMEOUT,
        kafka::declaration::TLS,
        kafka::declaration::TLS_NAME,
        kafka::declaration::SASL,
        kafka::declaration::USER,
        kafka::declaration::SCRAM_ITERATIONS,
    ],
};

/// This technology's schemes, as `transport::Configured::SCHEMES` defines
/// them.
pub const SCHEMES: &[&str] = &["redpanda"];
