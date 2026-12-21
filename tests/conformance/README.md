# Arke Conformance Harness

This module is a black-box test suite for Arke's client-visible gRPC contract.
It talks only to the `Producer`, `Consumer`, and `Healthz` services. It does not
import Arke server code, so it can run against any provider behind Arke.

The design is in [`doc/design/conformance-harness.md`](../../doc/design/conformance-harness.md).

## Run Against a Local Arke

Start Arke and its broker, then run the suite from this directory:

```bash
cd tests/conformance
make conformance
```

`make conformance` runs `go test -v -count=1 ./...` with the default profile
`profiles/amqp091.json` against Arke at `localhost:50051` and RabbitMQ at
`localhost:5672`.

Use `go test -run TestConformance/R02` to run one case. Use `go test -json`
for machine-readable output. The test exits non-zero when a required case or a
declared capability case fails.

### Environment Variables

Profile values are defaults. Environment variables override them.

| Variable | Default | Meaning |
| --- | --- | --- |
| `ARKE_CONFORMANCE_PROFILE` | `profiles/amqp091.json` | Profile file path |
| `ARKE_ADDR` | `localhost:50051` | Arke gRPC address |
| `ARKE_TLS` | `0` | Use TLS to Arke |
| `ARKE_CA_CERT` | empty | CA file for Arke TLS; empty uses system roots |
| `ARKE_BROKER_HOST` | profile | Broker host in `ConnectionConfiguration` |
| `ARKE_BROKER_PORT` | profile | Broker port |
| `ARKE_BROKER_USER` | profile | Broker username |
| `ARKE_BROKER_PASSWORD` | profile | Broker password |
| `ARKE_BROKER_TLS` | profile | Broker TLS flag |
| `ARKE_BROKER_ADMIN_PORT` | profile | Broker admin port, when needed |
| `ARKE_TIMEOUT_SCALE` | `1` | Multiplier for all waits; CI can raise it |

Set `ARKE_TLS=1` and `ARKE_CA_CERT=/path/to/ca.pem` when Arke serves TLS.

### Docker Compose

`make conformance-compose` builds Arke and RabbitMQ, generates the test
certificates, waits for both services, runs the suite, and tears the stack
down. The stack reuses `tests/integration/Dockerfile.arke`,
`tests/integration/Dockerfile.rabbitmq`, and
`tests/integration/rabbitmq.conf`. The target sets `ARKE_BROKER_HOST=rabbitmq`
because Arke runs inside the Compose network.

## Profile Schema

A profile describes one backend and the capabilities it declares:

```json
{
  "name": "amqp091",
  "provider": "amqp091",
  "broker": {
    "host": "localhost",
    "port": 5672,
    "username": "guest",
    "password": "guest",
    "tls": false,
    "admin_port": 0
  },
  "capabilities": [
    "queue.dead-letter",
    "stream.core"
  ]
}
```

- `name` is shown in skip messages and must be unique per backend.
- `provider` is passed as `ConnectionConfiguration.provider`.
- `broker` holds the default broker connection fields. `tls` and
  `admin_port` are optional.
- `capabilities` lists the optional behavior this backend implements. A case
  with a capability key runs when the key is listed and skips when it is
  missing.

An unknown capability in a profile fails the run, so a typo cannot silently
skip cases. Unknown profile fields also fail the run.

Required cases have no capability key. Optional cases declare one capability
key. `go test -v` prints `PASS`, `FAIL`, and `SKIP` for each case. A skip
message names the missing capability and profile.

## Add a Case

1. Add a test function to `cases_core_test.go`, `cases_queue_test.go`, or
   `cases_stream_test.go`. Use the `suite` helpers in `client.go` so each
   case gets unique names, its own connections and sessions, and registered
   cleanup.
2. Add a `conformanceCase` entry with an ID, a unique name, the capability
   key, and the function. Required cases leave the capability empty.
3. If the case introduces a new capability key, add it to
   `knownCapabilities` in `config.go` and to the profile of each backend that
   implements the feature.
4. Prove the case fails against a backend that does not implement the feature
   before trusting it.

The suite never calls broker admin APIs. Everything goes through Arke. Every
case uses names of the form
`arke-conf-<runID>-<caseID>-<short-rand>`; queue sources set `auto_delete`
and stream and other sources use unique names so cleanup does not depend on
broker admin access.

## Add a Backend

1. Copy `profiles/amqp091.json` to `profiles/<provider>.json` and change the
   provider, broker defaults, and capability list.
2. Run `ARKE_CONFORMANCE_PROFILE=profiles/<provider>.json make conformance`.
3. Required failures are connector defects. Skipped optional cases are the
   documented feature gap.
