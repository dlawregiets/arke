# arke — Injection / Deserialization Audit (Agent 1)

**Date:** 2026-07-25
**Scope:** `internal/provider/connectors/amqp091/{compression.go,amqp091.go,amqp091helpers.go,streamhelpers.go,streamshim.go}`, `internal/util/{util.go,k8s.go,file_logger.go,zerolog.go}`, `i18n/message_loader.go`, `pkg/arke/arke.go`, `internal/server/server.go`, `cmd/serve.go`. Excluded per scope rules: `opencode/`, `test/`, `tests/`, `tools/`, `*_test.go`.
**Authorization:** Authorized audit by the project maintainer. Research-only; no production code modified. PoCs live under `/tmp/opencode/poc/`.
**Severity model:** DREAD 1–10 (average of Damage, Reproducibility, Exploitability, Affected users, Discoverability).

---

## F-01 — Gzip decompression bomb on stream-consume path (no decompressed-size cap)

- **File:line:** `internal/provider/connectors/amqp091/compression.go:90-101` (`decompressBody`); sink invocation at `internal/provider/connectors/amqp091/amqp091.go:1302-1310` (`streamSubscribe` → `handleMessages`).
- **Severity (DREAD):** **7.8 — High** (D=9, R=9, E=6, A=8, D=7)

### Data flow

1. Any publisher (compromised publisher, malicious third-party client, or malicious/compromised RabbitMQ broker) publishes a message to a RabbitMQ **stream** with:
   - `ApplicationProperties["Transfer-Encoding"] = "gzip"` (attacker-controlled header — the only trigger condition), and
   - a body that is a small gzip stream expanding to an enormous plaintext.
2. `amqp091.go:1292` `handleMessages` receives it: `hdrs := fromStreamHeaders(message.ApplicationProperties)` (line 1294).
3. Line 1302: `if hdrs[transferEncodingHeaderName] == "gzip"` → line 1303: `decompressBody(data)`.
4. `compression.go:96`: `out, err := io.ReadAll(r)` — **unbounded**. The entire decompressed payload is materialized in a single `[]byte` on the arke heap.
5. The expanded body is then placed into `pb.Message{Body: data}` (line 1312), retained in `bd.activeMessages` until ack, and streamed to the gRPC consumer — compounding retention.

Only `gzip` is supported (magic-byte/`Transfer-Encoding` detection); the comment at line 87 claims magic-byte detection but the code only attempts `gzip.NewReader` and errors out otherwise — the only attack knob needed is the header.

### Exploit preconditions

- Attacker can publish to a stream that some arke client subscribes to, **or** the broker itself is malicious/SSRF-redirected (arke accepts arbitrary broker host from `Connect`, and `--tls-skip-verify` exists).
- The compressed payload must fit one stream frame. A 512 MiB expansion compresses to ~510 KiB of zeros — well within limits.

### Impact

Single message → ~0.5 GiB heap allocation; a handful of messages → OOM kill (GOMEMLIMIT is set to 0.9×cgroup in `pkg/arke/arke.go:232-242`, which only causes GC thrash before the kernel OOM-killer fires on the hard container limit). Process death disconnects **all** tenants of that arke instance. Note the publish-side `compressMessage` (`compression.go:30-50`) is safe — it only *compresses*; the vulnerability is strictly the consume side.

### PoC (compile-checked, run-verified)

`/tmp/opencode/poc/gzipbomb/main.go` contains a byte-for-byte copy of `decompressBody`. Verified output:

```
compressed size on the wire: 521833 bytes (509.60 KiB)
decompressed in arke heap:   536870912 bytes (512.00 MiB)
amplification factor:        1029x — no size limit enforced
```

In situ, an attacker delivers this via any RabbitMQ stream publisher:

```go
msg := amqp.NewMessage(gzipBomb) // ~510 KiB on the wire
msg.ApplicationProperties = map[string]interface{}{"Transfer-Encoding": "gzip"}
producer.Send(msg) // next arke stream consumer to receive it inflates 512 MiB
```

### Recommended fix

Cap decompression in `decompressBody`:

```go
const maxDecompressedSize = 64 * 1024 * 1024 // or reuse a configured limit
lr := &io.LimitedReader{R: r, N: maxDecompressedSize + 1}
out, err := io.ReadAll(lr)
if err == nil && lr.N < 0 { return nil, fmt.Errorf("decompressed body exceeds %d bytes", maxDecompressedSize) }
```

Also consider requiring both the header *and* gzip magic bytes, and rejecting messages whose decompressed size exceeds the gRPC send cap.

---

## F-02 — Unchecked type assertion in `fromStreamHeaders` → remote process crash

- **File:line:** `internal/provider/connectors/amqp091/streamhelpers.go:91-97` (`sMap[key] = value.(string)`); reachable from `amqp091.go:1294` (`handleMessages`).
- **Severity (DREAD):** **7.8 — High** (D=9, R=9, E=6, A=8, D=7)

### Data flow

1. Attacker publishes a stream message with any **non-string** AMQP 1.0 application property (a `long`, `bool`, `double`, `timestamp`, `UUID`, `binary`, … — all legal per the AMQP 1.0 type system; no malformed data required).
2. `rabbitmq-stream-go-client` decodes it into the corresponding Go type (`int64`, `bool`, …) in `message.ApplicationProperties`.
3. `amqp091.go:1294`: `hdrs := fromStreamHeaders(message.ApplicationProperties)`.
4. `streamhelpers.go:94`: `sMap[key] = value.(string)` → `panic: interface conversion: interface {} is int64, not string`.

### Why it kills the whole process

`handleMessages` executes in a **library-owned goroutine**, not in any arke goroutine covered by `util.RecoverPanic`:

- Verified: `rabbitmq-stream-go-client@v1.8.1/pkg/stream/client.go:1059` calls `consumer.MessagesHandler(...)` directly inside the chunk-dispatch goroutine.
- Verified: `grep recover` across the entire `pkg/` tree of `rabbitmq-stream-go-client@v1.8.1` → **zero** `recover()` calls.
- Therefore the panic propagates out of the library goroutine → Go runtime → **arke process abort**. Every connected client, publisher, and consumer on that arke instance is dropped.

Note the irony: a publisher need not even be malicious — any existing publisher that sets a numeric application property (a common AMQP idiom) will crash arke the moment a client consumes via a stream subscription.

### Exploit preconditions

Same as F-01: publish access to a consumed stream, or a malicious/redirected broker.

### PoC (compile-checked, run-verified)

`/tmp/opencode/poc/headerpanic/main.go` contains an exact copy of `fromStreamHeaders`. Verified output:

```
process-level panic reached: interface conversion: interface {} is int64, not string
```

### Recommended fix

```go
func fromStreamHeaders(orig map[string]interface{}) map[string]string {
	sMap := make(map[string]string, len(orig))
	for key, value := range orig {
		if s, ok := value.(string); ok {
			sMap[key] = s
		} else {
			sMap[key] = fmt.Sprintf("%v", value)
		}
	}
	return sMap
}
```

And as defense-in-depth, wrap the body of `handleMessages` in `defer util.RecoverPanic()` since it runs in a third-party goroutine.

---

## F-03 — Deserialization of RabbitMQ management-API responses: unbounded read + type-assertion panics

- **File:line:**
  - `internal/provider/connectors/amqp091/amqp091.go:845` — `body, bodyErr = io.ReadAll(resp.Body)` (no size cap).
  - `amqp091.go:1789` — `json.Unmarshal(body, &results)` into `map[string]interface{}` (queue stats).
  - `amqp091.go:1797` — `stats.ConsumerCount = int32(consumersCountRaw.(float64))` — unchecked assertion.
  - `amqp091.go:916,925,929` — `binding["routing_key"].(string)`, `binding["properties_key"].(string)` — unchecked assertions in `cleanupBindings`.
  - `amqp091.go:814,2012` — further `json.Unmarshal` of management bodies (bindings list, exchanges list).
- **Severity (DREAD):** **6.8 — Medium-High** (D=8, R=7, E=5, A=8, D=6)

### Data flow

1. gRPC client calls `Connect` with a fully client-controlled `ConnectionConfiguration{Host, Port, AdminPort, Credentials, Tenant}` (`server.go:655-713` has no auth/allowlist — see prior audit C-01/C-03). The management HTTP base URL is `fmt.Sprintf("%s://%s:%d%s", proto, host, adminPort, urn)` (`amqp091.go:835`) with client credentials attached via `SetBasicAuth` (line 837).
2. A malicious endpoint (attacker host, or a compromised real broker) answers the management GETs with:
   - an unbounded body → `io.ReadAll` (line 845) exhausts memory; then
   - arbitrary JSON shapes → `json.Unmarshal` into `map[string]interface{}` followed by **unchecked type assertions**.
3. Two distinct panic outcomes:
   - **`SourceStats` path (process crash):** client calls `SourceStats` (`server.go:590`) → `getStreamOrQueueStats` → response `{"consumers": "lots"}` → `consumersCountRaw.(float64)` panics at line 1797. This runs in the **unary gRPC handler goroutine**; arke registers only prometheus + ratelimit interceptors (`pkg/arke/arke.go:62-67`) — grpc-go does **not** recover handler panics by default → **process crash**.
   - **`cleanupBindings` path (subscription silently dies):** response to `/api/bindings/...` containing `[{"routing_key": 123}]` panics at line 916. `declareBinding` is invoked from `queueSubscribe` at `amqp091.go:1063` — *before* the `recover` defer registered at line 1122 — so the panic escapes to the server goroutine at `server.go:300-301` where `util.RecoverPanic()` swallows it. Result: subscribe goroutine dies silently, client hangs (log-only, no stack — `util.go:82-87`).

### Exploit preconditions

- For the crash: one `Connect` pointing at an attacker-controlled HTTP endpoint (no authentication on arke's gRPC surface) plus one `SourceStats` call; or a compromised broker/management plugin.
- For memory exhaustion: same `Connect`; the background `loadExchanges` (`amqp091.go:1992`) fires automatically right after connect — no further RPC needed.

### PoC sketch

```go
// Malicious "management" endpoint:
http.HandleFunc("/api/queues/", func(w http.ResponseWriter, r *http.Request) {
	w.Write([]byte(`{"consumers": "not-a-number"}`)) // crashes arke on SourceStats
})
http.HandleFunc("/api/exchanges/", func(w http.ResponseWriter, r *http.Request) {
	w.Write(bytes.Repeat([]byte("A"), 8<<30)) // 8 GiB -> io.ReadAll OOM after Connect
})
// Then: arke.Producer/Connect {host: attacker, admin_port: 8080, ...}
// Then: arke.Consumer/SourceStats {source: {...}} -> panic at amqp091.go:1797
```

### Recommended fix

- Bound the read: `io.ReadAll(io.LimitReader(resp.Body, 4<<20))` and treat overflow as an error.
- Replace `.(float64)` / `.(string)` assertions with the two-value form and skip/log mismatches.
- Add a gRPC recovery interceptor as the outermost server interceptor (defense-in-depth for *all* handlers).

---

## F-04 — Unchecked type assertion on Kubernetes watch events (`k8s.go`)

- **File:line:** `internal/util/k8s.go:88` — `hpa := event.Object.(*v1.HorizontalPodAutoscaler)`.
- **Severity (DREAD):** **3.8 — Low** (D=3, R=6, E=3, A=2, D=5)

### Data flow

The K8s watch API delivers `*metav1.Status` objects on the event channel for error events (a well-known client-go behavior). Any API-server hiccup, RBAC denial, or a malicious/compromised API endpoint returning an error event hits the unchecked assertion → panic. The deferred recover at lines 70-76 logs and returns — so `MonitorHPA` **exits permanently and silently**; HPA scale-up GOAWAY signaling is dead until process restart.

### Exploit preconditions

Control of (or errors from) the cluster API server watched by arke. Not network-reachable from arke's gRPC surface.

### Recommended fix

```go
hpa, ok := event.Object.(*v1.HorizontalPodAutoscaler)
if !ok { Logger.Debugf("unexpected HPA watch event type %T", event.Object); continue }
```

---

## Non-findings (checked, ruled out)

| Category | Verdict | Evidence |
|---|---|---|
| **Command injection** | None found | Only `os/exec` use in scope is `i18n/oslocale_windows.go:18` — `exec.Command("powershell", "Get-Culture | select -exp Name")` with constant arguments, no attacker input. No `exec`/`syscall.Exec` in `internal/util/*.go`, `k8s.go`, or `cmd/serve.go`. |
| **Path traversal** | None attacker-reachable | `i18n/message_loader.go:71-90` builds embed paths from `language.Parse`-normalized BCP-47 tags (lang/script/region are alphanumeric, length-bounded); reads go through `embed.FS` which rejects `..`/non-`fs.ValidPath` paths; the locale source is operator env/CLI, not the network. `amqp091.go:151` (CA bundle) and `cmd/serve.go:35,48` (profile files) are operator-controlled env/flags. `internal/util/file_logger.go` logs to `os.Stderr` — no file path involved. |
| **Template injection** | None | No `text/template` or `html/template` usage anywhere in scope. Log messages use `i18n.T` (`message_loader.go:140-150`), which is fixed `{n}` placeholder substitution on server-side property files — the template text is never attacker-controlled. |
| **gob/YAML/proto.Unmarshal on broker data** | None | No `gob`, no `yaml.Unmarshal` on untrusted input. Protobuf decoding happens inside grpc-go framing (bounded by message framing, though note `MaxRecvMsgSize` is unset — cross-ref prior audit C-06). |
| **`amqp091helpers.go`** | Clean | Pure type conversions; `fromTableToMap` uses `fmt.Sprintf("%v")` (no assertion panics); `toAmqpMessage`'s `uint8(msg.DeliveryMode)` truncation is `//nolint:gosec`'d and only affects delivery semantics. |
| **`internal/util/util.go`** | Clean for this scope | `SetClientIdentifier` SHA-1 truncation is an identity/auth issue (prior audit C-04), not injection. `GetConfig` type-switches safely on env values. |
| **Compression publish path** | Not a bomb | `compressMessage`/`compressBody` (`compression.go:30-72`) only compress outbound client bodies; pooled buffers are detached before pooling (`gw.Reset(nil)`); unbounded *client* body size is a missing-`MaxRecvMsgSize` issue (C-06), not decompression. |

---

## Cross-cutting note

F-01 and F-02 share one trigger surface — the stream `handleMessages` callback (`amqp091.go:1292-1350`) — which runs in a **third-party library goroutine with no recover**. A single crafted message can either exhaust memory (F-01) or abort the process (F-02). Both are fully mitigated by: (1) capping decompression, (2) safe header conversion, and (3) `defer util.RecoverPanic()` at the top of `handleMessages`. Given arke's unauthenticated gRPC surface and client-supplied broker hosts (prior audit C-01/C-03), the "malicious broker" precondition is reachable today without compromising any real RabbitMQ.
