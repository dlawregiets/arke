# Security Audit — SAS arke gRPC Server (Agent 3: AuthN/AuthZ, Rate Limiting, Panics, Exposed Endpoints)

**Date:** 2026-07-25
**Scope:** `internal/server/server.go`, `internal/server/health.go`, `internal/server/prometheus/interceptors.go`, `internal/server/ratelimiter/ratelimiter.go`, `cmd/serve.go`, `api/protobuf-spec/arke.proto`, `internal/util/tracing/tracing.go` (+ supporting reads of `pkg/arke/arke.go`, `internal/util/util.go`, `internal/metrics/prometheus/metrics.go`, `internal/provider/connectors/amqp091/amqp091.go`).
**Method:** Manual code review, data-flow tracing. All RPCs enumerated from `api/protobuf-spec/arke.proto`.

## RPC Inventory & Auth Check Matrix

| RPC | Type | Handler | Auth check |
|---|---|---|---|
| `arke.Producer/Connect` | unary | server.go:117 | **NONE** |
| `arke.Producer/Publish` | bidi stream | server.go:410 | **NONE** |
| `arke.Producer/PublishOne` | unary | server.go:380 | **NONE** |
| `arke.Producer/Disconnect` | unary | server.go:584 | **NONE** |
| `arke.Consumer/Connect` | unary | server.go:123 | **NONE** |
| `arke.Consumer/Consume` | bidi stream | server.go:146 | **NONE** |
| `arke.Consumer/Disconnect` | unary | server.go:578 | **NONE** |
| `arke.Consumer/SourceStats` | unary | server.go:590 | **NONE** |
| `arke.Consumer/SourceStatsGroup` | unary | server.go:603 | **NONE** |
| `arke.Healthz/Check` | bidi stream | server.go:792 | **NONE** |
| `grpc.health.v1.Health/Check` | unary | health.go:13 | **NONE** |
| `grpc.channelz.v1.Channelz/*` | unary | arke.go:65 | **NONE** |
| `grpc.reflection.*` | stream | arke.go:325 | **NONE** |

The interceptor chain (`pkg/arke/arke.go:61-67`, `WithPrometheus` :69, `WithRateLimit` :75) contains **only** metrics and rate-limit interceptors. A repo-wide grep for `auth`/`TransportCredentials`/metadata-based auth interceptors finds nothing server-side. TLS is optional and **off by default** (`arke.go:246-279`: plain TCP listener unless `ARKE_CERT_FILE`/`ARKE_CERT_KEY` are set), and even when TLS is enabled there is **no mTLS** (`tls.Config` at arke.go:269-275 has no `ClientAuth`). The listener binds `:%d` — all interfaces (arke.go:247).

---

## F1 — No authentication or authorization on ANY RPC (including admin-grade operations)

- **Severity: 9.0 / 10 (Critical)** — D:9 R:10 E:10 A:8 D:8
- **Location:** `pkg/arke/arke.go:61-67, 246-279, 313-318`; all handlers in `internal/server/server.go`.
- **Data flow:** `cmd/serve.go:73-81` builds the server with prometheus + rate-limit interceptors only → `grpc.NewServer` with no auth interceptor → every RPC reachable by any TCP client.
- **Impact:** Any network-reachable unauthenticated client can:
  - `Producer.Connect` / `Consumer.Connect` — make arke dial **arbitrary host:port** with attacker-supplied credentials (see F7, SSRF).
  - `Publish` / `PublishOne` / `Consume` — inject or drain arbitrary broker messages; `Consume` with `Source{declare_only: true}` declares/deletes queues, exchanges and bindings (broker admin operations).
  - `Disconnect` — tear down any co-located tenant's broker connection sharing the same peer address (clientMap is keyed by `ip:port`, util.go:22-38).
  - `SourceStats`/`SourceStatsGroup` — enumerate queue names, depths, consumer counts, rates (recon).
- **Preconditions:** Network reachability to `:50051` (default). None other.
- **PoC:**
  ```bash
  grpcurl -plaintext -d '{"host":"rabbit.internal","port":5672,"provider":"amqp091",
    "credentials":{"username":"guest","password":"guest"}}' \
    arke-host:50051 arke.Consumer/Connect
  grpcurl -plaintext -d '{"name":"secret.queue"}' arke-host:50051 arke.Consumer/SourceStats
  grpcurl -plaintext arke-host:50051 list   # reflection is on (F6)
  ```

## F2 — Remote server crash: nil-pointer dereference via `Consume` ack-before-subscribe

- **Severity: 8.0 / 10 (High/Critical)** — D:9 (full process crash, all tenants) R:10 E:8 A:9 D:4
- **Location:** `internal/server/server.go:186` (`var source *pb.Source` — nil until a `src` message arrives), `server.go:336-358` (ack path), dereference at `internal/provider/connectors/amqp091/amqp091.go:314` (`origSource.Name = sourceName(origSource)` — field assignment on nil pointer).
- **Data flow:** Client opens `Consumer.Consume` stream → sends `Consume{ack: {uuid: "x", nack: true, requeue_delay: 5}}` **before** any `src` message → `prov.Retry(ctx, source=nil, ...)` → amqp091 `Retry` line 314 writes `origSource.Name` on a nil `*pb.Source` → panic.
- **Why it crashes the process:** the ack handler goroutine spawned at `server.go:337` is the **only** long-running goroutine in `Consume` without `defer util.RecoverPanic()` (contrast :266, :301). grpc-go does not recover handler panics → panic unwinds → whole server dies. The `recover()` inside `Retry` (amqp091.go:354) is registered *after* the line that panics.
- **Preconditions:** Authenticated-to-broker Connect first (connectionMap entry needed for `findProvider`, server.go:159). Any single legitimate tenant (or `guest:guest` on a default RabbitMQ) can kill the shared proxy for everyone.
- **PoC sketch (Go):**
  ```go
  conn, _ := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
  c := pb.NewConsumerClient(conn)
  c.Connect(ctx, &pb.ConnectionConfiguration{Host: h, Port: 5672, Provider: "amqp091",
      Credentials: &pb.Credentials{Username: "guest", Password: "guest"}})
  st, _ := c.Consume(ctx)
  // NO Source message — go straight to a delayed nack:
  st.Send(&pb.Consume{Msg: &pb.Consume_Ack{Ack: &pb.MessageConsumed{
      Uuid: "anything", Nack: true, RequeueDelay: 5}}})
  // → panic: runtime error: invalid memory address or nil pointer dereference (amqp091.go:314)
  ```

## F3 — `Healthz.Check`: channel double-close panic + infinite busy loop

- **Severity: 7.5 / 10 (High)** — D:9 R:7 E:8 A:9 D:4
- **Location:** `internal/server/server.go:770-778` (`notifyHealth` closes the previous client's channel), `:802-805` (stream defer closes it again), `:851-869` (select on closed channel spins), `:781-790` (`MonitorHealthChan` send-on-closed race).
- **Data flow:** `healthNotifiers` is keyed by **peer address**, not by stream. Two `Check` streams from the same TCP connection (same `grpc.ClientConn`):
  1. Stream2's `notifyHealth` `close(rec)` on Stream1's channel (:774).
  2. Stream1's select `:855` receives from a **closed** channel → returns zero value instantly, forever → tight loop calling `stream.Send` → CPU burn + response flood until disconnect.
  3. Stream1 ends → its defer `close(notifyHealthChan)` (:804) closes the **already-closed** channel → `panic: close of closed channel` → **process crash** (no recovery interceptor anywhere in the chain).
  4. Bonus race: `MonitorHealthChan` (:786) can `notifier <- code` concurrently with `notifyHealth`'s `close(rec)` → `panic: send on closed channel`.
- **Preconditions:** None beyond network access (no auth, F1).
- **PoC sketch:** open two `arke.Healthz/Check` streams on one connection, then cancel the first:
  ```go
  s1, _ := h.Check(ctx); s2, _ := h.Check(ctx) // same conn
  _ = s1; _ = s2
  s1.CloseSend() // triggers defer → panic: close of closed channel
  ```

## F4 — Rate limiter: off by default, fail-open, keyed by attacker-controlled value, per-RPC not per-message

- **Severity: 6.0 / 10 (Medium/High)** — D:6 R:9 E:7 A:6 D:5
- **Location:** `internal/server/ratelimiter/ratelimiter.go`; wiring `cmd/serve.go:63-71`, `pkg/arke/arke.go:75-107, 145-179`; key derivation `internal/util/util.go:24-34`.
- **Findings:**
  1. **Disabled by default.** If any of `ARKE_RATE_LIMIT_BUCKET_SIZE` / `ARKE_RATE_LIMIT_REFILL_SECONDS` / `ARKE_RATE_LIMIT_MAX_AGE_STALE_CLIENTS` is unset or unparsable, `GetRateLimitParameters` returns an error → `WithRateLimit(nil)` just warns and installs **no limiter** (arke.go:75-83).
  2. **Fail-open on missing identifier.** `Limit` returns `nil` (allow) when `GetClientIdentifier` fails, even when `enforced=true` (ratelimiter.go:125-130). Since the identifier only exists **after** `Connect`, the `Connect` RPC — itself in `LimitMethods` (:56-57) — is **never actually limited**.
  3. **Bucket key is client-controlled.** `clientIdentifier = client_name + "-" + sha1(peerAddr)[:8]` (util.go:30-31); `client_name` comes from the request (server.go:672). An attacker rotates `client_name` per reconnect → unlimited fresh buckets → complete bypass.
  4. **Per-RPC, not per-message.** The stream interceptor (arke.go:99-104) fires once per stream open; messages inside an open `Publish`/`Consume` stream are unlimited → message-flood DoS unaffected.
  5. **Coverage gaps.** `SourceStats`, `SourceStatsGroup`, `Disconnect`, `Healthz.Check`, health, channelz, reflection are never limited.
  6. **Data race:** `c.lastConnectionTime = time.Now()` (:142) written concurrently by parallel RPCs of one client (no lock; `-race` would flag).
  7. X-Forwarded-For is **not** trusted (peer addr from `peer.FromContext`, util.go:72-80) — that part is fine; no header-forgery vector, but the client_name flaw supersedes it. No integer overflow path (`strconv.Atoi` rejects huge values → limiter simply disabled, see #1).
- **PoC:** loop `Producer.Connect` with incrementing `client_name`, then one `Publish` stream → unbounded message rate.

## F5 — Prometheus metrics and pprof served unauthenticated on the public port

- **Severity: 7.0 / 10 (High)** — D:6 R:9 E:9 A:7 D:6
- **Location:** `pkg/arke/arke.go:329-337` (cmux split: HTTP/1 → metrics, everything else → gRPC), `internal/metrics/prometheus/metrics.go:80-110`.
- **Data flow:** The **same** listener/port (`:50051`, all interfaces) serves `GET /metrics` to any HTTP/1.1 client — no auth, no allowlist. Exposed: Go build info (`NewBuildInfoCollector`, metrics.go:43), full runtime metrics, and **per-client gauges labelled with `ClientIdentifier`** (metrics.go:128-148) — leaks internal service/pod names of every connected tenant.
- **pprof:** if `ARKE_PPROF_ENABLED=true`, `/debug/pprof/{cmdline,symbol,profile,trace,...}` is publicly exposed (metrics.go:86-92): `cmdline` leaks process args, `symbol` leaks binary layout (ASLR aid), `profile`/`trace` enable unauthenticated CPU/heap profiling (resource-exhaustion DoS).
- **Timeouts:** only `ReadHeaderTimeout` is set (metrics.go:96); no `Read/Write/IdleTimeout` → slow-read connection-holding possible (minor).
- **PoC:**
  ```bash
  curl -s http://arke-host:50051/metrics | grep -E 'go_build_info|ClientIdentifier'
  curl -s http://arke-host:50051/debug/pprof/cmdline   # if ARKE_PPROF_ENABLED=true
  ```

## F6 — Channelz and gRPC reflection exposed without auth

- **Severity: 5.5 / 10 (Medium)** — D:5 R:9 E:9 A:5 D:6
- **Location:** `pkg/arke/arke.go:65` (`channelzservice.RegisterChannelzServiceToServer`), `arke.go:325` (`reflection.Register`).
- **Impact:** `grpc.channelz.v1.Channelz/GetServers|GetSockets|GetSubchannels` reveals **every connected client's remote IP:port**, connection states, stream counts and per-socket activity — live tenant reconnaissance. Reflection (`grpcurl list/describe`) hands attackers the full service schema.
- **PoC:** `grpcurl -plaintext arke-host:50051 grpc.channelz.v1.Channelz/GetServers`; `grpcurl -plaintext arke-host:50051 list`.

## F7 — SSRF / internal network oracle via `Connect` and the provider management API

- **Severity: 6.0 / 10 (Medium)** — D:6 R:8 E:7 A:6 D:5
- **Location:** `internal/server/server.go:117-126, 655-713` (client-controlled `host`/`port`/`admin_port`/`credentials`), `internal/provider/connectors/amqp091/amqp091.go:822-837` (HTTP mgmt request with attacker-set Basic-Auth header to `host:admin_port`).
- **Data flow:** Unauthenticated caller → `Connect{host, port, credentials}` → arke initiates an outbound AMQP handshake to **any internal host:port**; success/failure/timing distinguishes open/closed/filtered ports and valid/invalid credentials (error text returned to caller). After a successful AMQP connect to a chosen host, subscription flows trigger `doManagementRequest` (GET/DELETE `/api/bindings/...`) → arke issues authenticated HTTP requests to `http(s)://<host>:<admin_port>/...` — a limited HTTP relay with an attacker-chosen `Authorization` header into the internal network.
- **PoC:**
  ```bash
  for p in 22 443 3306 6379 8080; do
    grpcurl -plaintext -d "{\"host\":\"10.0.0.5\",\"port\":$p,\"provider\":\"amqp091\"}" \
      arke-host:50051 arke.Producer/Connect; done   # port-scan oracle via error deltas
  ```

## F8 — Broker credentials traverse the wire in cleartext by default; no mTLS

- **Severity: 7.0 / 10 (High)** — D:8 R:8 E:6 A:8 D:6
- **Location:** `pkg/arke/arke.go:246-279`; `api/protobuf-spec/arke.proto:22-42` (`ConnectionConfiguration.credentials` = broker username/password).
- **Impact:** Default deployment = plaintext gRPC → passive sniffer harvests **every tenant's broker credentials** from `Connect` calls. Enabling TLS hides traffic but still authenticates nobody (no `ClientAuth` on `tls.Config`). Additionally, `-tls-skip-verify` (cmd/serve.go:29) propagates to **outbound broker TLS** (`TLSSkipVerify` on ProducerServer/ConsumerServer, server.go:100-109) enabling MITM of broker connections.
- **Preconditions:** Network position (passive), or just connectivity (active).

## F9 — Telemetry: plaintext OTLP on by default, stdout spill option, client-influenced spans

- **Severity: 4.0 / 10 (Medium/Low)** — D:4 R:7 E:4 A:6 D:5
- **Location:** `internal/util/tracing/tracing.go:51-62, 86-118, 120-127`; use sites `server.go:280, 470`.
- **Findings:** (1) Tracing is **enabled by default** (`getTelemetryEnabled` true unless `OTEL_SDK_DISABLED=true`) and exports via `otlptracegrpc.WithInsecure()` (:98) — spans (client identifiers, queue/address names, message-derived span names) leave the host unencrypted; spoofed collector at `OTEL_EXPORTER_OTLP_ENDPOINT`/localhost:4317 harvests topology. (2) `ARKE_TELEMETRY_EXPORTER=stdout` dumps full span payloads into logs (:92-94) — log-store data spill. (3) `SpanFromHeaders` (:120-127) extracts remote trace context from **attacker-controlled message headers** (`traceparent`/`tracestate`) — trace-context injection/pollution (no sanitization, though impact is integrity of telemetry only).

## F10 — Health endpoint leaks runtime resource posture

- **Severity: 3.0 / 10 (Low)** — D:3 R:9 E:9 A:3 D:5
- **Location:** `internal/server/server.go:792-906` (`Healthz.Check` streams `CpuAvailability`/`MemoryAvailability`), `internal/server/health.go`.
- **Impact:** Any unauthenticated client gets a live feed of server CPU/memory pressure — useful for timing DoS for maximum effect (fire when `UNHEALTHY` approaches). `grpc.health.v1` status is standard, but the custom stream exposes more than needed.

## F11 — Latent nil-pointer panic: `findProvider` swallows `GetProvider` error

- **Severity: 3.0 / 10 (Low — defense in depth)** — D:8 R:2 E:2 A:8 D:3
- **Location:** `internal/server/server.go:754-756` (`prov, _ := provider.GetProvider(...)` — error discarded, `nil, nil` possible) → callers dereference `findErr.Message` directly (not the nil-safe getter) at `:161`, `:422`, `:594` → panic if `prov==nil && findErr==nil`.
- **Reachability:** Practically unreachable today (entry only enters `connectionMap` after a successful `GetProvider` in `brokerConnect`, and providers are registered at init and never removed). Should still use `findErr.GetMessage()` and check the error. Same class: unchecked type assertions `cf.(*pb.ConnectionConfiguration)` at `:79`, `:722`, `:754` (internal-only storage — safe today, fragile to future changes).

---

## Summary Table

| # | Finding | Severity (DREAD) |
|---|---|---|
| F1 | No authentication/authorization on any RPC; plaintext by default | **9.0 Critical** |
| F2 | Consume ack-before-subscribe nil deref → full server crash | **8.0 High/Critical** |
| F3 | Healthz.Check double-close panic + busy loop → crash/CPU DoS | **7.5 High** |
| F5 | Metrics + pprof unauthenticated on public port | **7.0 High** |
| F8 | Broker credentials in cleartext by default; no mTLS | **7.0 High** |
| F4 | Rate limiter: off by default, fail-open, client-controlled key, per-RPC only | **6.0 Medium** |
| F7 | SSRF / internal port-scan oracle via Connect & mgmt API | **6.0 Medium** |
| F6 | Channelz + reflection exposed | **5.5 Medium** |
| F9 | Plaintext OTLP default, stdout spill, trace-context injection | **4.0 Med/Low** |
| F10 | Health stream leaks CPU/memory posture | **3.0 Low** |
| F11 | Latent nil-deref in findProvider error path | **3.0 Low** |

## Top Remediations (priority order)

1. Add an auth interceptor (token/mTLS) to the chain in `pkg/arke/arke.go:61-67`; require TLS by default; bind metrics/admin to a separate loopback-only listener.
2. Add `defer util.RecoverPanic()` to the ack goroutine (`server.go:337`) and nil-check `source` before `prov.Retry`/`prov.DeadLetter` (or reject acks before a `src` message).
3. Fix `notifyHealth` lifecycle (`server.go:770-805`): never close a channel you don't own; key notifiers per-stream; guard `MonitorHealthChan` sends with recover or restructure to per-stream fan-out.
4. Fix the rate limiter: enable sane defaults, fail **closed** when enforced, key on peer identity only, add message-level limits inside streams.
5. Remove channelz/reflection (or gate behind auth + build tag) in production builds; gate `/metrics` behind auth or a dedicated port.
