# xmip-core-transport-redpanda

Redpanda transport: the Kafka wire protocol to a Redpanda broker, secured as
the kafka technology secures it (TLS, SASL PLAIN and SCRAM), with the Admin
API — brokers, cluster configuration, maintenance — consulted before a
Location takes work. A technology of
[xmip-core-transport](https://github.com/IlleNilsson/xmip-core-transport).

A connection to a broker is secured by the kafka technology's settings and
code, the same for both (`kafka::Security`; since 2026-12-04): `tls` connects
in Xmip's TLS and presents a Party's or Xmip's own certificate where the
broker asks, and `sasl` logs in by PLAIN (over TLS alone), SCRAM-SHA-256 or
SCRAM-SHA-512, presenting the Location's secret or its Party's password, and
again before the session's lifetime ends. Its `tls` feature is kafka's,
turned on through it. The Admin API's own security is not yet spoken.

A Send Location produces on a connection kept per broker (`transport::Pool`). The Admin API is asked on the http technology's kept connections (`endpoint::Connections`) and its status judged by that technology's one rule (`status::judge`); until 2026-09-27 it opened a connection a call and carried a 5xx rule of its own.

A Receive Location fetches on a connection to the partition's leader, found and connected on its first receive and kept; the Admin API is still asked before each receive, since whether a node is in maintenance is what it says now. Until 2026-09-28 every receive asked for metadata and connected. The leader is found by the kafka technology's `Client::to_leader`; until 2026-09-28 this crate carried a copy of it.

A fetched record is handed up once and acknowledged after the runtime's whole receive cycle, by the kafka technology's `Reading` (a Fetch's records below the offset asked for skipped, the next fetch reading past what was handed up; until 2026-11-09 this crate fetched from the cursor and handed those up again): `Accepted` moves the cursor past the record where the cursor stands at it, `Refused` moves it the same way, since a log has no place to reject a record into and a refused record is not read again, `Failed` leaves it, and the failed record and those after it are fetched again — at least once, never a skip. No consumer group is kept, so the acknowledgement is an in-memory step with no broker round trip. Until 2026-10-02 a fetch moved the cursor past what it fetched.

A send target is read by `net::Target` in [xmip-core-library-net](https://github.com/IlleNilsson/xmip-core-library-net), the one reading of a URI every technology calls: scheme, authority, path and decoded query. Until 2026-09-28 it was read through the transport capability's `socket::target`, which split it on its first slash and left the query in the path.

A Send Location produces to the topic its `topic` setting names, on the broker its address names: it sends to the empty target (`Configured::own_target`, `transport::destination::OWN`), which `transport::destination::on_server` reads as that topic. A target naming another still wins — `invoices`, or `redpanda://host:9092/invoices` (ADR-0064, amendment 2026-11-10).

## The deduplication key

A keyed send (the key `Transport::send_from` is handed, `Outgoing::key`; built 2026-10-04) carries the Journey's identifier as the record's key, as the kafka technology does, the same on every attempt on one Journey: what a consumer recognizes a repeat by and what a compacted topic keeps one record of, Redpanda appending a repeated record as Kafka does. An unkeyed `send` writes a null key.

## The declaration

What a Location of this technology is configured with is two `const`s in its `declaration` module, `src/declaration.rs`, beside the code, which `Configured` reads (ADR-0064, amendment 2026-11-26): `declaration::SETTINGS`, `topic`, `partition`, `offset`, `admin`, `node`, `timeout`, and the four that secure a connection, `tls`, `tls_name`, `sasl` and `user`, which are the kafka technology's declaration (`kafka::declaration::SECURITY`), said once for both; and `SCHEMES`, `redpanda`. Built with its `declaration` feature alone (`--no-default-features --features declaration`), the crate is those and nothing more, the kafka technology's declaration with them: its code and every crate the code is built on — the kafka technology's code it speaks Kafka through, the http technology the Admin API is asked on, and `serde_json` — are behind the default feature. So the library the surfaces load carries it without the code, through the gathering crate xmip-core-declaration (open problem 48), and the language server and the desktop suggest and check a Redpanda Location's settings though no node in their process loaded the technology. `test/Declaration.Test.ps1` in the estate holds that the declaration builds nothing the transport capability does not.

## Verification

The included workflow is manual-only and calls the versioned shared workflow at
`IlleNilsson/.github@v1`.
