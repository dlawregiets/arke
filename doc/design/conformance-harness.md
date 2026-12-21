# Arke Conformance Harness — Design

**Date:** 2026-12-20
**Status:** implemented
**Location:** `doc/design/conformance-harness.md`

## Purpose

Arke promises one gRPC interface over pluggable message brokers. Today that
promise is checked by:

- unit tests per connector (`internal/provider/connectors/amqp091/*_test.go`)
  against mocked broker clients, and
- `tests/integration/`, a RabbitMQ-only suite tied to Docker Compose and
  RabbitMQ specifics (Streams offsets, failover, management port).

Neither proves that a new backend (for example an MQTT connector) behaves like
the existing one as seen by a client. This document specifies a black-box
conformance harness: a Go test suite that talks only to Arke's gRPC API and
runs against any configured provider. A backend passes when the required cases
pass; the optional cases it declares form its support matrix.

## Goals

- One suite that exercises the client-visible contract through the `Producer`,
  `Consumer` and `Healthz` gRPC services, with no knowledge of the broker
  protocol behind Arke.
- A clear split between **required** behavior (every backend must pass) and
  **capability-gated** behavior (optional broker features, reported as
  skipped when not declared).
- Runs with one command against a locally running Arke, and in CI against the
  existing RabbitMQ stack; a second profile can target MQTT later.
- Small and dependency-free beyond what Arke already uses (gRPC client +
  generated `api` package).

## Non-goals

- Broker control: failover, broker restart, network partitions, connection
  watcher timing, HPA/GOAWAY, rate limiting, TLS certificate rotation. Those
  stay in `tests/integration/` or are front-end concerns.
- Replacing unit tests or the RabbitMQ integration suite.
- Load, latency or soak testing.
- Exercising broker admin APIs directly. Everything goes through Arke; the
  optional `AdminPort` behavior is noted but not tested in v1.
- Certifying that a broker itself is correct. Only Arke's behavior is judged.

## Approaches considered

1. **Extend `tests/integration/` with per-backend switches.** Rejected: those
   tests use RabbitMQ Compose services, RabbitMQ Streams semantics and
   failover helpers. Splitting them into "generic" and "RabbitMQ" halves would
   leave a generic core still compiled against that module and its fixtures.
2. **Test the `provider.Provider` Go interface in-process with a fake broker.**
   Rejected: it checks the internal interface, not what a gRPC client sees. It
   misses server-side validation, ack/nack routing, stream plumbing, and it
   needs a different driver for each broker client library.
3. **Black-box gRPC conformance suite (chosen).** One client, one set of
   cases, any provider. A profile file declares broker connection defaults and
   capabilities. The cost is a hand-maintained capability list per backend,
   addressed under Risks.

## Design

### Location and shape

A separate Go module mirroring `tests/integration`:

```text
tests/conformance/
  go.mod                 module <arke-module>/tests/conformance
  config.go              env + profile loading and validation
  client.go              gRPC helpers, session setup, unique names, cleanup
  cases_core_test.go     required contract cases
  cases_queue_test.go    queue capability cases
  cases_stream_test.go   stream capability cases
  profiles/amqp091.json  first profile; mqtt.json later
  docker-compose.yml     rabbitmq + arke for CI
  README.md              how to run, profile schema, how to add a case
```

- The module imports only the generated API package
  (`github.com/sassoftware/arke/api`) with a `replace` to `../../api`. No
  server internals. Module paths stay unchanged in the fork.
- Cases are ordinary Go tests. One `TestConformance` dispatches each case with
  `t.Run`; capability-gated cases call `t.Skip("capability <key> not declared
  in profile <name>")`. `go test -v` then prints the pass/fail/skip matrix, and
  `-run`/`-json` work as usual.
- No production code changes to Arke in v1.

### Configuration

Environment variables, with profile defaults and env overrides:

| Variable | Default | Meaning |
| --- | --- | --- |
| `ARKE_CONFORMANCE_PROFILE` | `profiles/amqp091.json` | profile file |
| `ARKE_ADDR` | `localhost:50051` | Arke gRPC address |
| `ARKE_TLS` | `0` | use TLS to Arke |
| `ARKE_CA_CERT` | empty | CA file for Arke TLS; empty uses system roots |
| `ARKE_BROKER_HOST` | profile | broker host in `ConnectionConfiguration` |
| `ARKE_BROKER_PORT` | profile | broker port |
| `ARKE_BROKER_USER` / `ARKE_BROKER_PASSWORD` | profile | broker credentials |
| `ARKE_BROKER_TLS` | profile | broker TLS flag |
| `ARKE_BROKER_ADMIN_PORT` | profile | `AdminPort`, when the profile needs it |
| `ARKE_TIMEOUT_SCALE` | `1` | multiplier for all waits; CI can raise it |

Profile example (`profiles/amqp091.json`):

```json
{
  "name": "amqp091",
  "provider": "amqp091",
  "broker": {
    "host": "localhost",
    "port": 5672,
    "username": "guest",
    "password": "guest"
  },
  "capabilities": [
    "queue.dead-letter",
    "queue.ttl",
    "queue.filters",
    "queue.declare-only",
    "queue.topic-exchange",
    "stream.core",
    "stream.dedup",
    "stream.offset-first",
    "stream.offset-continue",
    "stream.offset-next",
    "stream.offset-integer",
    "stream.consumer-group",
    "stream.source-stats",
    "stats.message-count",
    "stats.consumer-count",
    "auth.reject-bad-credentials"
  ]
}
```

An unknown capability name in a case or a profile fails the run, so typos do
not silently skip cases.

### Capability model

Required cases carry no capability key: they cover the API contract that every
provider must honor regardless of broker features. Optional cases declare one
capability key; the profile lists the keys its backend supports.

| Capability | Covers |
| --- | --- |
| `queue.dead-letter` | `DeadLetterAddress` / `DeadLetterSubject` routing |
| `queue.ttl` | `MessageTTL` option |
| `queue.expires` | `Expires` option |
| `queue.exclusive` | exclusive source |
| `queue.single-active-consumer` | single active consumer on a queue |
| `queue.prefetch` | `prefetch_count` limits in-flight deliveries |
| `queue.filters` | `Filter`/`Match` header filters (ALL/ANY) |
| `queue.declare-only` | `DeclareOnly` provisioning without delivery |
| `queue.topic-exchange` | publish to `TOPIC`, bind a queue with `parent_address` |
| `stream.core` | publish/consume/ack on `STREAM` addresses and sources |
| `stream.dedup` | `publisher_name` + `publish_id` deduplication |
| `stream.offset-*` | `Offset` option: `first`, `continue`, `next`, integer |
| `stream.consumer-group` | `ConsumerGroup` option |
| `stream.source-stats` | `last_offset` / `current_offset` in `SourceStats` |
| `stats.message-count` | `SourceStats.message_count` reflects queue depth |
| `stats.consumer-count` | `SourceStats.consumer_count` reflects consumers |
| `auth.reject-bad-credentials` | wrong broker credentials make `Connect` fail |

### Case catalog

Phase 1 (v1) is the required list plus the queue and stream cases marked P1.
Phase 2 (P2) adds the rest once the RabbitMQ profile proves them.

Required — no capability key:

| ID | Case | Assertion |
| --- | --- | --- |
| R01 | Connect and disconnect | `Producer.Connect` and `Consumer.Connect` return `success=true` with no error; `Disconnect` succeeds |
| R02 | Publish one, consume, ack | `PublishOne` returns `success=true`; the consumer receives the same body and headers; `Ack` returns `success=true`; no redelivery within a short wait |
| R03 | Publish stream | `Publish` over a bidirectional stream accepts N=5 messages, one `MessageResponse` per message, all successful, in order |
| R04 | Body and headers round-trip | a binary body containing `0x00` and `0xff` and a multi-key header map come back unchanged |
| R05 | Ack/Nack validation | ack/nack with an empty or unknown UUID returns an error response and does not crash the session |
| R06 | Nack discards | `Nack=true, RequeueDelay=0` on a source without dead-letter options succeeds and the message is not redelivered within 2 s |
| R07 | Retry delay | `Nack=true, RequeueDelay=2` does not redeliver within 1 s and does redeliver within 6 s; `ARKE_TIMEOUT_SCALE` stretches both bounds |
| R08 | Consumer disconnect redelivery | a message left unacked when the consumer stream is cancelled is delivered again to a new consumer (at-least-once) — confirm against AMQP before making this required |
| R09 | SourceStats shape | `SourceStats` and `SourceStatsGroup` return a non-nil response with the source name and no error |
| R10 | Healthz check | `Healthz.Check` responds to a `HealthCheck{Uuid}` with a `HealthStatus` carrying the same UUID and a status code |
| R11 | Publish address validation | publishing with zero or more than one subject fails with a client-visible error |
| R12 | Missing connect fails | publish/consume without a prior `Connect` fails cleanly |
| R13 | Publish/consume under one producer + consumer | both sessions on one gRPC connection work together |

P1 capability cases:

| ID | Capability | Case | Assertion |
| --- | --- | --- | --- |
| Q01 | `queue.declare-only` | declare-only source | `Consume` with `DeclareOnly=true` returns a `DeclareOnlyResponse` and delivers no messages |
| Q02 | `queue.filters` | header filters | `Filter` with `ALL` and `ANY` exact header matches delivers only matching messages |
| Q03 | `queue.topic-exchange` | topic routing | publish to `TOPIC` with one subject reaches the bound queue and not an unbound one |
| Q04 | `queue.dead-letter` | dead-lettering | nacking a message from a source with `DeadLetterAddress`/`DeadLetterSubject` moves it to the dead-letter queue |
| Q05 | `queue.ttl` | message TTL | a message not consumed within its TTL is gone when consumed later |
| Q06 | `stats.message-count` | queue depth | after publishing N messages with no consumer, `SourceStats.message_count` reports N |
| Q07 | `stats.consumer-count` | consumer count | an active consumer shows `consumer_count >= 1` |
| Q08 | `queue.exclusive` | exclusive source | a second consumer on the same exclusive source fails or receives nothing |
| Q09 | `queue.single-active-consumer` | single active consumer | with two consumers, only one receives until it disconnects |
| Q10 | `stream.core` | stream publish/consume/ack | `Address_STREAM` publish and `Source_STREAM` consume round-trip and ack |
| Q11 | `stream.offset-first` / `stream.offset-next` / `stream.offset-continue` / `stream.offset-integer` | stream offsets | each offset value starts at the expected position on a stream with N messages |
| Q12 | `stream.consumer-group` | consumer group | two consumers in one group split messages; `single_active_consumer` with a group has one active |
| Q13 | `stream.dedup` | stream dedup | publishing the same `publisher_name` + `publish_id` twice delivers once; a new `publish_id` delivers again |
| Q14 | `stream.source-stats` | stream stats | `last_offset` reflects the newest published message; `current_offset` tracks the consumer |
| Q15 | `auth.reject-bad-credentials` | bad credentials | `Connect` with a wrong password returns `success=false` with an error |

P2 (not in v1): `queue.expires`, `queue.prefetch` (needs careful timing
bounds), `AdminPort` behavior, publish-with-confirm guarantees beyond
`success=true`, persistent-message behavior across broker restart.

### Isolation and cleanup

- Every case generates unique names:
  `arke-conf-<runID>-<caseID>-<short-rand>`, where `runID` is PID plus Unix
  seconds. Repeat and concurrent runs do not collide.
- Each case opens its own producer/consumer sessions and registers cleanup
  with `t.Cleanup`: cancel streams, call `Disconnect`, close gRPC connections.
- Sources are declared with `auto_delete=true` where the provider supports it;
  unique names keep litter harmless when it does not. No broker admin calls.
- Cases are independent and order-free; the suite runs sequentially by
  default so timing cases do not fight for the broker.

### Reporting

- `go test -v ./...` is the report: `--- PASS`, `--- FAIL`, and
  `--- SKIP: <case> (capability <key> not declared in profile <name>)`.
- A case that needs a capability the profile omits skips; a case that needs a
  declared capability and fails fails the run.
- Exit code is non-zero on any required or declared-capability failure.
- `go test -json` gives machine-readable output for CI if needed later.

### CI and local runs

- `make conformance` in `tests/conformance` runs `go test ./...` against an
  already-running Arke (`ARKE_ADDR` etc.).
- `tests/conformance/docker-compose.yml` starts only what the suite needs:
  RabbitMQ and Arke (reuse `tests/integration/Dockerfile.arke` and
  `rabbitmq.conf`). A Makefile target brings it up, waits for health, runs the
  suite, and tears it down.
- An MQTT backend later adds `profiles/mqtt.json` and an MQTT service to the
  compose file; the cases do not change.

### Adding a backend

1. Add `profiles/<provider>.json` with broker defaults and the capability keys
   the connector implements.
2. Run the suite. Required failures are connector defects. Skipped optional
   cases are the documented feature gap.
3. When a new feature appears, add its capability key and case together. A new
   case must be shown to fail against a backend without the feature before it
   is trusted.

## Risks and open questions

- **Capability lists drift.** Profiles are hand-maintained and can claim a
  feature the connector does not have (the suite catches that as a failure) or
  omit one it does have (silently skipped). Future option: have Arke advertise
  provider capabilities over the API, leaving profiles with broker connection
  defaults only. Not in v1.
- **Timing cases.** R07 (retry delay) and Q05 (TTL) depend on wall-clock
  windows. Use generous bounds and `ARKE_TIMEOUT_SCALE`; never assert exact
  latencies.
- **R08 (redelivery after consumer disconnect) and R11/R12** are written from
  the proto and design docs; confirm each against the current AMQP provider
  before declaring it required, and gate it as a capability if brokers
  legitimately differ.
- **One shared Arke process.** A case that crashes Arke fails the remaining
  cases with connection errors. Acceptable; the first failure names the cause.
- **Fork lifespan.** If the work later moves upstream to `sassoftware/arke`,
  keeping the harness as its own module with no server imports makes the move
  a path change only.
