# xmip-core-transport-redpanda

Redpanda transport: the Kafka wire protocol to a Redpanda broker, one record one Stream as in the kafka technology. A Receive Location fetches on from its cursor, from the leader of the topic's partition 0 whatever its partition (open problem 305); a Send Location produces to a topic. Its transport is the kafka technology's, speaking as Redpanda (`kafka::Technology`): the client, the far end, the security, the cursor and the connections, so the protocol is written once. What is Redpanda's own is its name, its scheme, and its Admin API, consulted before a Receive Location takes work. A technology of [xmip-core-transport](https://github.com/xmip-io/xmip-core-transport).

## The Admin API

Redpanda's Admin API, on port 9644, says which brokers there are, whether each is alive or in maintenance, and the cluster configuration's status. A Receive Location whose `admin` setting names it asks before each receive whether its `node` is taking work, since a broker being drained hands its leadership away and a fetch made then is a fetch made twice: a node draining or not alive fails the receive as retryable, and a node the API does not know as permanent. It is asked as JSON (JavaScript Object Notation) over the Hypertext Transfer Protocol (HTTP/1.1) on the http technology's kept connections (`endpoint::Connections`), its status judged by that technology's rule (`status::judge`), in the clear and presenting nothing (open problem 310). `AdminSession` answers the three calls from memory, so a test and the System Tests can stand in for a broker.

Neither this crate nor the kafka technology creates topics: a topic that is not there is the broker's to create on first use, or the operator's.

## Sending and receiving

A Send Location produces on a connection kept per broker (`transport::Pool`), to the topic its `topic` setting names, on the broker its address names: it sends to the empty target (`Configured::own_target`, `transport::destination::OWN`), which `transport::destination::on_server` reads as that topic. A target naming another still wins — `invoices`, `redpanda://host:9092/invoices` or `host:9092/invoices`, read by `net::Target` in [xmip-core-library-net](https://github.com/xmip-io/xmip-core-library-net) (ADR-0064, amendment 2026-11-10).

A Receive Location fetches on a connection to the partition's leader, found by the kafka technology's `Client::to_leader` on its first receive and kept; a connection the broker closed is replaced, and the leader asked again.

## Acknowledgement

A fetched record is handed up once and acknowledged after the runtime's whole receive cycle by the kafka technology's `Reading`, as [its README](https://github.com/xmip-io/xmip-core-transport-kafka) says: `Accepted` and `Refused` move the cursor past the record where the cursor stands at it, and `Failed` leaves it, so the failed record and those after it are fetched again, at least once and never skipped. No consumer group is kept, so the acknowledgement is an in-memory step with no broker round trip.

## The deduplication key

A keyed send (the key `Transport::send_from` is handed, `Outgoing::key`) carries the Journey's identifier as the record's key, as the kafka technology does, the same on every attempt on one Journey: what a consumer recognizes a repeat by and what a compacted topic keeps one record of, Redpanda appending a repeated record as Kafka does. An unkeyed `send` writes a null key.

## Security

- **The wire.** Xmip's TLS (Transport Layer Security, `xmip-core-library-tls`) on receive and on send where `tls` is on, by the kafka technology's settings and code (`kafka::Security`); its `tls` feature is turned on through this crate's, which `xmip-service` links. In the clear where `tls` is off. The Admin API is asked in the clear, over `http://`.
- **What it presents.** What the kafka technology presents, the same way (`Configured::FRAMES` is kafka's): a Party's or Xmip's own certificate where the broker asks for one, and a Simple Authentication and Security Layer (SASL) login by PLAIN, over TLS alone, or by the Salted Challenge Response Authentication Mechanism (SCRAM), SCRAM-SHA-256 or SCRAM-SHA-512. The login presents the Location's own `secret`, in the form `sasl` names (`Configured::own`), or its Party's `password` identity (ADR-0019 clause 3), and logs in again before a session lifetime the broker answers runs out. To the Admin API it presents nothing.
- **Not spoken yet.** SASL OAUTHBEARER, waiting for the owner, and GSSAPI (Kerberos), both of which Redpanda offers; and the Admin API's TLS and its basic or OpenID Connect authentication (open problem 278).

## The declaration

`src/declaration.rs` declares the settings and the scheme `redpanda`, which `Configured` reads; the crate builds with its `declaration` feature alone, as the capability's guide says: [The declaration](https://github.com/xmip-io/xmip-core-transport/blob/main/doc/adding-a-transport.md#the-declaration). All but the Admin API's two, `admin` and `node`, are what the kafka technology's transport reads, from its declaration (`kafka::declaration::TOPIC`, `PARTITION`, `OFFSET` and `TIMEOUT`, and the four that secure a connection, `SECURITY`), said once for both and taken through kafka's own `declaration` feature.

| setting | side | default | what it sets |
| --- | --- | --- | --- |
| `topic` | both | required | the topic fetched, and produced to where a target names none |
| `partition` | both | optional | the partition read and written; 0 when left out |
| `offset` | receive | optional | the offset fetching starts from; the beginning when left out |
| `admin` | receive | optional | the Admin API's address, `host:9644`; not consulted when left out |
| `node` | receive | optional | this broker's node number in the Admin API; 0 when left out |
| `timeout` | both | optional | how long a broker stopping mid-message is waited on |
| `tls` | both | `false` | whether every connection is in Xmip's TLS |
| `tls_name` | both | optional | the name the broker's certificate must carry |
| `sasl` | both | optional | the SASL mechanism a connection logs in by |
| `user` | both | optional | the user PLAIN and SCRAM log in as |
| `scram_iterations` | both | 1000000 | the most iterations a broker may ask a SCRAM password to be hashed with |

## Verification

The included workflow is manual-only and calls the versioned shared workflow at
`xmip-io/.github@v1`.
