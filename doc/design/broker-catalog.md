# Broker Entity Catalog — Design

**Status:** draft, for approval

## Purpose

Arke's integration suite exercises the amqp091 provider against RabbitMQ. Soon
a second provider (AMQP 1.0) will also talk to RabbitMQ, and later other
brokers (for example NATS) may be added.

We need a committed record of the RabbitMQ entities each integration test
causes the provider to create. That record becomes the reference for building
the AMQP 1.0 provider: the same tests must create equivalent exchanges,
queues, streams, bindings and arguments, so messages keep flowing and nothing
is lost in the upgrade.

## Goals

- Capture, per top-level integration test, the RabbitMQ entities present:
  queues (classic, quorum, stream), exchanges and bindings, with their declared
  properties and arguments.
- Two snapshots per test: `open` (before the test disconnects its clients) and
  `closed` (after all broker connections are gone).
- Store results by broker first, then provider:
  `tests/integration/catalog/rabbitmq/<provider>/<TestName>.json`.
- Merge across repeated runs so names that contain random parts converge into
  one catalog entry per real entity.
- Reset the broker before every test in catalog runs: remove all queues,
  streams, exchanges and policies in vhost `/`, and close lingering connections.
- Explicit opt-in: only runs through new make targets. Normal test runs do not
  reset the broker, snapshot anything, or write files.
- Comparison runs detect drift against the committed catalog. A read-only diff
  tool compares any two catalog trees (provider vs provider on one broker, or
  broker vs broker for information).

## Non-goals

- The failover suite (`-tags failover`) is not captured and not run by the
  catalog runner.
- Other brokers or providers are not implemented now; only the directory layout
  and the diff tool account for them.
- No message-loss test or payload inspection. This catalog is about broker
  topology and declared properties.
- No CI gate is wired now; `catalog_check` exists for later use.
- No automatic commit. Capture updates working-tree files for human review.

## Approaches considered

**A. Hook inside each test.** Add a `catalog.Begin(t)` line to every top-level
test; the test binary resets and snapshots per test.
Rejected: touches ~60 tests, and a new test that forgets the line is silently
uncatalogued.

**B. One-test-per-process runner (chosen).** A runner resets RabbitMQ through
the admin API, then runs the precompiled test binary once per top-level test
(`-test.run ^Name$`) with env vars. The test binary installs gRPC interceptors
in `connect()` to snapshot `open` before any `Disconnect` RPC, and a `TestMain`
writes the `closed` snapshot after `m.Run()`. No test body changes; new tests
are picked up automatically; reset is guaranteed between tests.

**C. External snapshots only, no test-binary changes.** Rejected: tests defer
`Producer.Disconnect` / `Consumer.Disconnect`, and Arke closes its RabbitMQ
connection immediately (`internal/provider/connectors/amqp091/amqp091.go`,
`disconnectClientByIdentifier`). Exclusive and auto-delete entities are already
gone before any post-test step outside the test binary can run.

## Design

### Files and commands

```text
tests/integration/
  catalog/                 shared package: admin client, model, normalize, merge, diff
    rabbitmq.go            management API client, reset, snapshot
    model.go               JSON types
    normalize.go           random-name masking
    merge.go               merge observations into committed catalogs
    diff.go                compare two catalogs (used by check and diff)
  cmd/catalog/main.go      runner CLI: capture | check | diff
  catalog_test.go          TestMain + catalog hooks (build tag integration || queue || stream)
  catalog/
    rabbitmq/<provider>/<TestName>.json   committed catalog
```

Provider label comes from `ARKE_CATALOG_PROVIDER` (default `amqp091`).
Broker label is `rabbitmq`, matching the admin API implementation.

Make targets (all run in `tests/integration`):

| Target | Behavior |
| --- | --- |
| `make catalog` | Run every top-level integration test once, merge observations into `catalog/rabbitmq/<provider>/`, print summary. |
| `make catalog_check` | Run the same way, compare against committed files, print drift, exit non-zero on any drift or missing file. |
| `make catalog_diff A=<dir> B=<dir>` | Read-only comparison of two catalog trees, print report, exit 0. |

`ARKE_CATALOG_PROVIDER` can be overridden on the make command line.

### Reset (before each test)

The runner calls the RabbitMQ management API on vhost `/` (URL-encoded
`%2F`), using the same env vars already used by the failover tests
(`ARKE_BROKER_HOSTNAME`, `ARKE_BROKER_ADMIN_PORT`, `ARKE_BROKER_USERNAME`,
`ARKE_BROKER_PASSWORD`, defaults `localhost:15672`, `guest`/`guest`):

1. Delete all connections in `/` (lets Arke drop leftover clients).
2. Delete all policies in `/`.
3. Delete all queues in `/` (RabbitMQ streams are queues with `type: "stream"`).
4. Delete all exchanges in `/` except `""` and names starting with `amq.`
   (built-ins cannot be deleted).
5. Re-read and confirm no queues, policies, or non-built-in exchanges remain.
   Bindings disappear with their endpoints.

Any unexpected API error fails the run. Resetting only happens in the catalog
runner, never in normal test runs.

### Snapshots

Snapshots read `GET /api/queues/%2F`, `GET /api/exchanges/%2F` and
`GET /api/bindings/%2F` and keep only declared shape:

- Queue or stream: `kind: "queue"`, name, `type` (classic/quorum/stream),
  `durable`, `auto_delete`, `exclusive`, `arguments`.
- Exchange: `kind: "exchange"`, name, `type` (direct/topic/fanout/headers),
  `durable`, `auto_delete`, `internal`, `arguments`.
- Bindings (attached to the destination entity): `source`,
  `destination_type` (queue/exchange), `routing_key`, `arguments`.

Dropped: message counts, consumers, state, node, memory, rates, timestamps and
other runtime data. Also dropped: built-in `""` and `amq.*` exchange entities
and implicit bindings whose source is `""`. Bindings on built-in exchanges
(for example `amq.topic`) stay, attached to their destination entity, because
Arke creates those bindings.

`open` snapshot: the `connect()` helper installs a unary interceptor when
catalog mode is on. Before forwarding an RPC whose full method is
`/arke.Producer/Disconnect` or `/arke.Consumer/Disconnect`, it takes a snapshot
and unions it into the test's `open` set. A test usually disconnects several
clients; unioning means the `open` set reflects everything that existed at any
point during teardown, before entities started to vanish.

`closed` snapshot: `TestMain` runs `m.Run()`, then, if no `open` snapshot was
taken (tests that never reach `Disconnect`), takes one before touching
connections. Then it closes every RabbitMQ connection in `/` through the admin
API, waits briefly until exclusive and auto-delete entities are gone, takes the
`closed` snapshot, and writes the observed JSON to the path given by
`ARKE_CATALOG_OUT`.

A test failure still writes the observed file, but the runner does not merge
failed tests into the committed catalog and exits non-zero.

A skipped test (`--- SKIP:` in the test binary's verbose output) is not
catalogued: the runner ignores its observed file, capture does not create or
merge a file for it, and check prints it as skipped without comparing. This
covers permanently skipped tests and tests that skip based on environment.

### Runner

`cmd/catalog capture|check|diff`:

- Builds the test binary once: `go test -c -tags=integration -o <tmp>/integration.test .`
  in `tests/integration`. This compiles the queue and stream integration files
  and excludes `failover_test.go` (tagged `failover`). The runner refuses tags
  that include `failover`.
- Lists top-level tests with `integration.test -test.list '^Test'`, sorted.
- For each test: reset broker, run `integration.test -test.run '^<name>$'`
  with `ARKE_CATALOG_OUT`, `ARKE_CATALOG_TEST`, `ARKE_CATALOG_PROVIDER` set
  (and `ARKE_CATALOG_MODE=capture|check`), and a per-test timeout.
- Capture: merges each passed test's observed file into the committed catalog.
- Check: compares each passed test's observed file against the committed file
  and reports drift. Observations counts and example names are ignored in
  comparison.
- Diff: reads two catalog directories and reports, per test, entities added,
  removed or changed. No broker needed.

### Catalog JSON

One file per top-level test, deterministic (sorted entities and bindings,
indented):

```json
{
  "schema_version": 1,
  "broker": "rabbitmq",
  "provider": "amqp091",
  "test": "TestProduceSingleConsumeSingle",
  "entities": [
    {
      "kind": "queue",
      "name": "sas.test.proxy.TPSCS.Consumer.<uuid>",
      "type": "classic",
      "durable": false,
      "auto_delete": false,
      "exclusive": true,
      "arguments": {},
      "bindings": [
        {
          "source": "amq.topic",
          "destination_type": "queue",
          "routing_key": "sas.test.proxy.TPSCS",
          "arguments": {}
        }
      ],
      "phases": ["open"],
      "observations": 3,
      "example_name": "sas.test.proxy.TPSCS.Consumer.4f1c2e7a-..."
    }
  ]
}
```

### Normalization and merging

Masked before storing: UUIDs (`xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx` →
`<uuid>`), RabbitMQ server-generated names (`amq.gen-<random>` →
`amq.gen-<random>`), and 10-digit Unix-second timestamps (`1xxxxxxxxx` →
`<timestamp>`), in entity names, binding source/destination/routing keys, and
string values inside arguments. The real name is kept once in `example_name`
and is never overwritten after the first observation.

Capture merge rules for an existing catalog file (union-only):

- Entities are keyed by `kind` + normalized `name`.
- New entities are added; bindings are unioned; `phases` is unioned;
  `observations` increases by one per capture run.
- Capture never removes an entity or binding from a committed file. Removing an
  entry is a manual, reviewed edit.
- If an existing entity's scalar properties or a binding's arguments differ
  from the new observation, the committed value is kept, the conflict is
  printed with the test name, and the run exits non-zero so a person reviews it.
- Catalog files for tests that are no longer in the test list are left alone by
  capture (a warning is printed); check reports them as drift.

### Tests for the new code

Unit tests in `tests/integration/catalog` cover normalization, merge
(idempotence, conflict, observations), diff output, and admin client
reset/snapshot against an `httptest` fake management API.

## Constraints and risks

- Tests must be independent between processes. The suite already runs shuffled
  with no `t.Parallel`, so this is expected; the first full catalog run
  confirms it.
- Closing a connection through the admin API can trigger Arke's connection
  watcher to reconnect for a client that never disconnected (failed test). The
  next reset closes connections again. Only failed tests can hit this.
- Management API visibility is expected to be immediate for declarations;
  stats lag does not matter because stats are dropped. The closed-snapshot
  wait exists to tolerate queue deletion timing.
- `open` is the union of states before each `Disconnect` RPC, not a continuous
  watch. An entity created and deleted entirely inside a test before teardown
  would not appear. No existing test is known to do that.
