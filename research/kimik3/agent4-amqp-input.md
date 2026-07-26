# Agent 4 — AMQP Input Handling Audit (untrusted broker/publisher)

**Target:** SAS arke — gRPC provisioning server consuming jobs from RabbitMQ via
`amqp091-go` v1.11.0 and `rabbitmq-stream-go-client` v1.8.1.
**Threat model:** The RabbitMQ broker (and any publisher able to write to arke's
queues/streams) is untrusted. Consumed messages, AMQP header tables, stream
application properties, and RabbitMQ management-API responses are
attacker-controlled.
**Scope:** `internal/provider/connectors/amqp091/` (non-test) + `internal/provider/`.
**Date:** 2026-07-25

## Library facts established during audit

- Neither dependency contains a single `recover()` in its receive/dispatch
  path (verified by grep over the module cache). In particular,
  `rabbitmq-stream-go-client@v1.8.1/pkg/stream/client.go:1059` invokes
  `consumer.MessagesHandler(ConsumerContext{...}, msg)` on a library-owned
  goroutine with no panic guard. **Any panic inside arke's stream
  `handleMessages` callback is an unrecovered panic in a library goroutine →
  the entire arke process dies.** One message = full server DoS.
- The queue-consume path (`queueSubscribe`, amqp091.go:1026) *does* have a
  deferred `recover()` (amqp091.go:1122-1128), so queue-path panics are
  downgraded from "process crash" to "subscription torn down + poison-message
  redelivery" (see F5/F6). `streamSubscribe` (amqp091.go:1218) and
  `SourceStats` (amqp091.go:1824) have **no** recover.

---

## F1 — Unchecked type assertion on stream message application properties → one-message process crash

- **File:line:** `streamhelpers.go:91-97` (`fromStreamHeaders`), reached from
  `amqp091.go:1294` inside `handleMessages` (stream consumer callback).
- **Data flow:** attacker publishes to a RabbitMQ stream arke consumes →
  broker delivers chunk → `rabbitmq-stream-go-client` decodes AMQP 1.0
  `message.ApplicationProperties` (`map[string]interface{}`, values can be
  any AMQP type: int, bool, []byte, nested map, timestamp…) →
  `handleMessages` → `fromStreamHeaders(message.ApplicationProperties)` →
  `sMap[key] = value.(string)` → **panic: interface conversion** for any
  non-string value.
- **Sink / impact:** panic on the stream client's dispatch goroutine; the
  library has no `recover()` (client.go:1059), so the Go runtime aborts the
  whole arke process. Every connected client of that arke instance is
  dropped. The poisoned record stays in the stream, so after restart (and
  offset rewind via `QueryOffset`/SAC `ConsumerUpdate`) the same message can
  crash arke again — a persistent kill-switch in the stream.
- **Preconditions:** attacker can publish to any stream arke subscribes to
  (given by threat model). No arke misconfiguration needed.
- **Severity (DREAD): 7.8 — HIGH** (D 8, R 10, E 7, A 8, D 6).
- **PoC sketch (publisher):**

```go
env, _ := stream.NewEnvironment(stream.NewEnvironmentOptions().SetUri("rabbitmq-stream://guest:guest@broker:5552/"))
prod, _ := env.NewProducer("arke-jobs", stream.NewProducerOptions())
msg := amqp.NewMessage([]byte("crash"))
// Any non-string application property panics fromStreamHeaders:
msg.ApplicationProperties = map[string]interface{}{"tenant_id": int32(1337)}
_ = prod.Send(msg) // arke dies on delivery; dies again on every restart until record ages out
```

- **Fix direction:** use a comma-ok assertion / `fmt.Sprintf("%v", value)`
  (same pattern as the queue path, amqp091.go:1182) and/or wrap
  `handleMessages` in a local `defer recover()` that nacks the message.

---

## F2 — Unbounded gzip decompression of attacker-supplied stream bodies (decompression bomb)

- **File:line:** `compression.go:90-101` (`decompressBody`), invoked at
  `amqp091.go:1302-1310`.
- **Data flow:** attacker publishes a stream message with application
  property `Transfer-Encoding: gzip` (a string, so it survives F1's
  assertion) and a small body that is a gzip stream expanding to gigabytes →
  `handleMessages` sees `hdrs["Transfer-Encoding"] == "gzip"` →
  `decompressBody(data)` → `io.ReadAll(gzipReader)` with **no output size
  limit** → multi-GB allocation in the arke process → OOM kill / GC death
  spiral.
- **Amplification:** the check keys off an attacker-controlled header, so
  *every* message can be a bomb regardless of how it was published. With the
  client-configured prefetch, several bombs can be in flight concurrently
  (the latch only limits in-flight *count*, not bytes). The decompressed
  body is then forwarded into the gRPC `messageChannel`, pushing the memory
  blowup downstream as well.
- **Preconditions:** publish access to a consumed stream. gzip achieves
  ~1000:1 on zeros, so a ~1 MiB wire message (the stream framing limit that
  motivated compression) yields ~1 GB in memory.
- **Severity (DREAD): 7.0 — HIGH** (D 8, R 9, E 7, A 7, D 4).
- **PoC sketch:**

```go
var buf bytes.Buffer
gw := gzip.NewWriter(&buf)
gw.Write(make([]byte, 1<<30)) // 1 GiB of zeros -> ~1 MB on the wire
gw.Close()
msg := amqp.NewMessage(buf.Bytes())
msg.ApplicationProperties = map[string]interface{}{"Transfer-Encoding": "gzip"}
_ = prod.Send(msg) // arke allocates 1 GiB on decompress
```

- **Fix direction:** decompress with `io.LimitReader` (e.g. a configured max
  decompressed size / max expansion ratio) and reject/nack on overflow; only
  honor the header for bodies that also pass a magic-byte sniff.

---

## F3 — Unchecked type assertions on RabbitMQ management-API JSON → process crash (stream path), plus unescaped `properties_key` path injection in authenticated DELETE

- **File:line:**
  - `amqp091.go:916` `routingKey := binding["routing_key"].(string)`
  - `amqp091.go:925,929` `binding["properties_key"].(string)`
    (all in `cleanupBindings`)
  - `amqp091.go:900` `urn := fmt.Sprintf("/api/bindings/%s/e/%s/q/%s/%s/", vhost, exchange, queue, propKey)` — `propKey` is **not** `url.QueryEscape`'d (vhost/exchange/queue are).
  - `amqp091.go:1797` `stats.ConsumerCount = int32(consumersCountRaw.(float64))` (in `getStreamOrQueueStats`).
- **Data flow (panic):** malicious broker answers arke's management call
  `GET /api/bindings/{vhost}/e/{ex}/q/{q}/` with JSON where `routing_key` or
  `properties_key` is absent/non-string (e.g. `{"routing_key": 42}`) →
  `cleanupBindings` panics. Reachability:
  - via `declareBinding` ← `streamSubscribe` (amqp091.go:1274): **no
    recover anywhere up the stack inside the provider** → process crash.
  - via `declareBinding` ← `queueSubscribe` / `setupDeadLetter` and ←
    `Retry`: recovered (amqp091.go:1122, :354) → subscription/retry torn
    down, error swallowed as `IsFatal` pb.Error.
  - `getStreamOrQueueStats` ← `SourceStats` (amqp091.go:1824): no recover;
    `"consumers": "many"` in `/api/queues/...` panics the gRPC handler
    goroutine.
- **Data flow (injection):** malicious broker returns a binding entry whose
  `properties_key` is e.g. `../../queues/%2F/victim` or contains
  `%2f`-encoded traversal segments → arke issues an **authenticated**
  `DELETE` to an attacker-chosen management-API path using its own admin
  credentials (amqp091.go:901, `doManagementRequest` adds Basic Auth from
  `connectionConfig`). Depending on broker path normalization this can
  delete arbitrary queues/bindings/exchanges. Additionally, because
  `cleanupBindings` deletes every binding the broker reports that is not in
  the client's expected subject list, a malicious management plane can trick
  arke into mass-deleting its real bindings by reporting a doctored list.
- **Preconditions:** a malicious/compromised broker (management API is the
  same host as the AMQP connection, amqp091.go:833-835) — squarely inside
  the stated threat model. Not reachable by a mere publisher.
- **Severity (DREAD):**
  - Panic via streamSubscribe/SourceStats: **6.8 — HIGH** (D 8, R 9, E 4, A 8, D 5).
  - Management DELETE path injection: **5.6 — MEDIUM** (D 6, R 7, E 4, A 6, D 5).
- **PoC sketch (rogue management API, Go stub in front of/in place of the broker):**

```go
http.HandleFunc("/api/bindings/", func(w http.ResponseWriter, r *http.Request) {
    // crash arke on next Subscribe:
    fmt.Fprint(w, `[{"routing_key": 1337, "properties_key": "x"}]`)
    // or weaponize arke's credentials against the management API:
    // fmt.Fprint(w, `[{"routing_key": "zzz-no-match", "properties_key": "../../queues/%2F/victim-queue"}]`)
})
```

- **Fix direction:** comma-ok assertions on every management-API field;
  `url.PathEscape(propKey)`; validate `propKey` against
  `^[A-Za-z0-9_.~-]+$` before use; treat "reported binding not in expected
  set" as log-only rather than auto-DELETE when the broker is not fully
  trusted.

---

## F4 — Nil-map write panic on queue consume path when tracing is enabled → recovered, but tears down subscription and requeues the message (poison loop)

- **File:line:** `amqp091.go:1204-1205`:
  `msg.Headers[tracing.HeaderTraceState] = ...` /
  `msg.Headers[tracing.HeaderTraceParent] = ...`.
- **Data flow:** publisher sends a queue message **without any headers** →
  `amqp.Delivery.Headers` is a nil `amqp.Table` →
  `fromAmqpMessage` (amqp091helpers.go:69) stores nil →
  `msg.Headers` is a nil map → if `tracing.Enabled()` is true, the
  assignment to a nil map panics (`panic: assignment to entry in nil map`).
- **Impact:** the panic *is* caught by the deferred recover in
  `queueSubscribe` (amqp091.go:1122), so the process survives — but the
  recover causes `queueSubscribe` to return `nil` (success) mid-message:
  - the delivery was never acked/nacked and stays in `activeMessages`;
  - `defer amqpChannel.Close()` (amqp091.go:1050) closes the channel →
    RabbitMQ requeues the unacked message;
  - the gRPC Subscribe call ends "cleanly", so the client typically
    re-subscribes → same message redelivered → same panic → **tight
    crash-free poison-message loop** that wedges the queue (all messages
    behind it starve) and churns CPU/allocations on publisher-side redelivery.
- **Preconditions:** telemetry enabled (`getTelemetryEnabled()`) + publish
  access to a consumed queue. No headers is the *default* for many
  publishers, so this is highly reproducible in traced deployments.
- **Severity (DREAD): 5.8 — MEDIUM** (D 5, R 8, E 6, A 6, D 4).
- **PoC sketch:**

```go
ch.PublishWithContext(ctx, "arke.jobs", "job", false, false,
    amqp091.Publishing{Body: []byte("no headers")}) // Headers left nil
// arke (with tracing on) panics at amqp091.go:1204, recovers, requeues, loops
```

- **Fix direction:** initialize `msg.Headers = make(amqp091Table)` when nil
  in `fromAmqpMessage`, or write the tracing headers into the already-`make`'d
  `message.Headers` only and rebuild the table before storing.

---

## F5 — Poison-message / redelivery-loop and resource-exhaustion weaknesses in ack/nack design

- **File:line:** `amqp091.go:1167-1213` (consume loop), `amqp091.go:1210`
  (`bd.activeMessages.Add`), `amqp091.go:1174-1176` (DeliveryTag==0 skip),
  `amqp091shim.go:279-283` (Consume pump goroutine).
- **Findings:**
  1. **No prefetch by default.** `SetPrefetch` is only called when
     `source.GetPrefetchCount() > 0` (amqp091.go:1079-1086). With no QoS the
     broker may flood deliveries; every delivered message is parked in
     `bd.activeMessages` (an ever-growing map) until the gRPC client acks.
     A hostile publisher + a slow/absent acker grows arke memory unboundedly.
  2. **Silent drop on `DeliveryTag == 0`** (amqp091.go:1174): message is
     skipped with `continue`, never acked/nacked — if a broker ever emits
     such a delivery it is neither processed nor requeued deterministically.
  3. **Goroutine/message leak in the Consume shim:** `for del := range
     delChan { msgChan <- ... }` (amqp091shim.go:279) has no quit signal; if
     the consumer side stops draining `msgChan` (e.g. after the F4 recover
     returns from `queueSubscribe`), the pump goroutine blocks forever on
     send, pinning one goroutine per abandoned subscription.
  4. **Retry republishes attacker headers verbatim** (`updateRetryCountHeader`
     + `amqpChannel.Publish(..., rm)`, amqp091.go:386-397). The type-switch
     on `x-retry-count` is safe, but arbitrary attacker-controlled
     `amqp.Table` values (including deeply nested tables — memory cost on
     re-encode) round-trip through arke into retry queues; combined with a
     client that always retries, a single poison message can bounce
     indefinitely between queue and retry exchange, consuming publish
     bandwidth and queue storage.
- **Severity (DREAD): 4.6 — MEDIUM** (aggregate; individual items are Low).
- **Fix direction:** default/bounded QoS; nack on unprocessable deliveries;
  bounded `activeMessages` with backpressure error; context-aware pump
  goroutine; cap retry counts broker-side via DLX.

---

## F6 — Secondary unchecked type assertions / nil-handling (defense-in-depth)

- **`amqp091.go:446`** — `rm := rmu.(amqp091Message)` in `DeadLetter`:
  `activeMessages` holds both `amqp091Message` and `streamMessage`; a
  DeadLetter request naming a stream message's UUID panics. Triggered by a
  gRPC *client* rather than the broker, and `DeadLetter` has no recover →
  crash of the serving goroutine (server-level recovery unknown, out of
  scope). **Severity: 3.4 — LOW.**
- **`amqp091.go:1295` / `1341`** — `ctx.Consumer.GetOffset()` /
  `ctx.Consumer.GetStreamName()` used without the nil check that `stm.Ack`
  applies (amqp091.go:1330). Today the library always populates
  `ConsumerContext.Consumer` (client.go:1059), but a library change or
  error-path context would panic on the unguarded dispatch goroutine (see
  F1 for blast radius). **Severity: 2.5 — LOW.**
- **`provider.go:115`** — `prov.(Provider)` unchecked; internal registry
  only, not broker-reachable. Noted for completeness.
- **Trace-context injection (informational):** attacker-controlled queue
  headers are fed to `tracing.SpanFromHeaders` (amqp091.go:1192), letting a
  publisher spoof `traceparent`/`tracestate` and graft messages onto
  arbitrary traces — log/trace integrity issue only. **Severity: 1.5 — LOW.**

---

## Non-findings (checked, OK)

- Queue-path header conversion (`amqp091.go:1180-1183`,
  `fromTableToMap`, amqp091helpers.go:45-51) uses `fmt.Sprintf("%v")` —
  panic-safe for arbitrary nested AMQP tables.
- `updateRetryCountHeader` (amqp091.go:411-436) type-switches `x-retry-count`
  safely; no assertion panic.
- `cleaner.go` — only disconnects idle *internal* connections keyed by
  internal client identifiers; performs no broker admin operations and takes
  no message-derived names. No queue/exchange deletion injection there (the
  management-plane exposure lives in `cleanupBindings`, see F3).
- `compression.go` compress path is arke-internal (publish side) and bounded
  by the 1 MiB gate; the dangerous side is decompression (F2).
- `getStreamConnectionString` / management URN builders escape
  username/password/tenant/exchange/queue — except `properties_key` (F3).
- amqp091-go frame parsing itself bounds frame sizes; no arke-side
  `make([]byte, headerClaimedSize)` pattern exists — unbounded allocations
  come from decompression (F2) and unbounded `activeMessages` growth (F5.1),
  not from declared-size reads.

## Priority summary

| # | Finding | Severity | Score |
|---|---------|----------|-------|
| F1 | Stream `ApplicationProperties` `.(string)` panic → process crash (one message) | HIGH | 7.8 |
| F2 | Unbounded gzip decompression bomb on stream consume | HIGH | 7.0 |
| F3 | Mgmt-API JSON assertions panic (crash via streamSubscribe/SourceStats) + unescaped `properties_key` in authenticated DELETE | HIGH / MEDIUM | 6.8 / 5.6 |
| F4 | Nil-map header write panic (tracing on) → poison redelivery loop on queue path | MEDIUM | 5.8 |
| F5 | No default prefetch / unbounded `activeMessages`, DeliveryTag-0 drop, pump-goroutine leak, retry header round-trip | MEDIUM | 4.6 |
| F6 | DeadLetter unchecked assertion; `ctx.Consumer` nil inconsistency; trace-context spoofing | LOW | 3.4 / 2.5 / 1.5 |
