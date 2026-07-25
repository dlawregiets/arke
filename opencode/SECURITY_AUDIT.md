# arke Security Audit Report

**Date:** July 2026
**Scope:** Full source tree at `/home/ds/code/arke` (commit at HEAD).
**Authorization:** Authorized testing by maintainer. Read-only analysis; no code was modified in the source tree. Fuzzers and instrumentation live only under `opencode/`.
**Method:** Four parallel exploration agents covered: (1) gRPC server / auth / rate limiter, (2) provider / broker connectors, (3) public API / util / metrics, (4) entry point / config / dependency CVEs / CI. Output aggregated, deduplicated, and cross-referenced below. `govulncheck ./...` was run on root and `api/` modules.

## Executive summary

arke's current threat model is **"the network path to `:50051` is fully trusted and isolated."** When that assumption fails, a number of 0day-class issues become simultaneously reachable over a single unauthenticated TCP connection:

1. **No authentication on any RPC.** No auth interceptor, no mTLS, identity is SHA-1[:8] of the TCP peer address (`internal/util/util.go:30`). Anyone who can reach the port can `Connect` to any broker with any credentials, publish, consume, disconnect other clients.
2. **Server-side TLS is opt-in and mTLS is impossible** (`pkg/arke/arke.go:262-279`). The README documents "plain TCP, no TLS" as the minimal startup.
3. **`--tls-skip-verify` is a global flag** that disables broker TLS verification process-wide (`internal/provider/connectors/amqp091/amqp091.go:1965`), and is reusing a shared `*tls.Config` mutated concurrently across per-client connections (data race).
4. **SSRF with unbounded response read.** Client-supplied `ConnectionConfiguration.host`/`port`/`admin_port` drive the AMQP dial and an HTTP management call that does `io.ReadAll(resp.Body)` with no cap (`amqp091.go:822-845`). Cloud-metadata theft and memory-exhaustion are both reachable from one `Connect` RPC.
5. **AMQP connection URI is `fmt.Sprintf`'d with unescaped user/pass/host/tenant** (`amqp091.go:1970-1971`) — URI injection / dial redirection. The stream path correctly URL-encodes; the AMQP path does not (inconsistency confirms bug).
6. **gRPC reflection and channelz are unconditionally registered** (`pkg/arke/arke.go:65,325`). Anonymous schema + connection-state disclosure.
7. **pprof is exposed on the same public port when `ARKE_PPROF_ENABLED=true`** (`internal/metrics/prometheus/metrics.go:71-100`), leaking goroutine stacks (containing the AMQP URI with the cleartext password) and heap dumps.
8. **No `MaxRecvMsgSize` / `MaxConcurrentStreams`.** Unbounded goroutine/memory growth on slow or stalled streams. `Consume` spawns a goroutine per Ack with no semaphore.
9. **Cross-tenant queue / routing-key / consumer-offset namespacing is absent** — the client controls these strings and they pass through to the broker with no validation, no length cap, no charset rejection, no `amq.` prefix guard (the guard at `amqp091.go:657` is a *substring* test, not `HasPrefix`).
10. **Rate limiter is disabled by default, fails open before `Connect`, and is keyed on the spoofable per-IP identity** (`internal/server/ratelimiter/ratelimiter.go:122-141`).
11. **Data races in `Consume`** via shared `*chan bool` pointer + `*returnError` slot (`internal/server/server.go:175-179,285-335`); `send on closed channel` panic surface, swallowed by `RecoverPanic`.
12. **Type-assertion panic** `value.(string)` in `fromStreamHeaders` (`streamhelpers.go:94`) reachable from a malicious broker / SSRF'd peer; can crash arke.
13. **Prometheus cardinality bomb**: `ClientIdentifier` metric label is derived from the client-controlled `client_name` field (`internal/metrics/prometheus/metrics.go:138-145`).
14. **SIGTERM is not caught** (`pkg/arke/arke.go:290` listens only for `os.Interrupt`) — K8s pod termination does not trigger graceful shutdown; in-flight messages are dropped.
15. **Stdlib CVEs reachable**: building with `go1.26.0` (CI declares `1.26.5`) leaves **19 reachable root-module advisories** open (notably `GO-2026-4866` `excludedSubtrees` auth bypass in x509, `GO-2026-4870` TLS KeyUpdate DoS, `GO-2026-5970` x/text infinite loop on the management-response path).

## Consolidated findings

Findings from the four sub-audits are merged and deduplicated. IDs are: `S-*` (server/auth/ratelimiter), `P-*` (provider/connectors), `A-*` (public API/util/metrics), `D-*` (entry/config/deps/CI). The `C-NN` IDs below are canonical consolidated numbers used in the fuzz targets.

### C-01 — No authentication or authorization on the gRPC surface [S-01, A-05, D-01]
- **Severity:** Critical
- **Locations:** `pkg/arke/arke.go:62-67,199-230,246-279,325`; `internal/util/util.go:24-80`; `internal/server/server.go:117-126,655-757`
- **Description:** `Arke.Build` constructs `grpc.NewServer(a.serverOptions...)` with only keepalive params + Prometheus + (optional, warn-only, bypassable) rate-limit interceptors. No authn interceptor. No `credentials.RequireTransportSafety`. Listener binds `:%d`. Identity = `peer.FromContext(ctx).Addr.String()` hashed with SHA-1 truncated to 8 hex chars. `Connect`, `Publish`, `PublishOne`, `Consume`, `SourceStats`, `SourceStatsGroup`, `Healthz.Check`, `Disconnect`, `grpc.health.v1.Health/Check`, `grpc.reflection.v1.ServerReflection`, `grpc.channelz.v1.Channelz` are all callable by anyone reaching the port.
- **Impact:** Anonymous broker-credentials-injection / confused-deputy. Anonymous SSRF. Anonymous disconnect of other tenants (via S-03 / C-04 collision). Anonymous schema + connection-state disclosure via reflection/channelz.
- **Repro:** `grpcurl -plaintext <arke>:50051 list` → full service enumeration. Then `grpcurl -plaintext <arke>:50051 arke.Producer/Connect -d '{"host":"169.254.169.254","port":80,"provider":"amqp091","credentials":{"username":"x","password":"y"},"tenant":"latest"}'` succeeds.
- **Recommended fix:** Add mTLS or a bearer-token unary/stream interceptor registered **before** metrics & rate-limit. Reject `Connect` whose `host` is not on an operator-configured allowlist. Default-listen on `127.0.0.1`; require explicit `ARKE_HOST=0.0.0.0`. Gate reflection/channelz behind `--debug`.

### C-02 — TLS off by default; mTLS impossible; `--tls-skip-verify` is global [S-02, D-02, P-02]
- **Severity:** Critical
- **Locations:** `pkg/arke/arke.go:262-279`; `cmd/serve.go:29`; `internal/provider/connectors/amqp091/amqp091.go:148,478,795,1578,1963-1965`
- **Description:** Listener TLS only when **both** `ARKE_CERT_FILE` and `ARKE_CERT_KEY` set; otherwise plain TCP, no fatal log. Listener `tls.Config` never sets `ClientAuth` / `ClientCAs` (mTLS impossible), no `MinVersion`, no `CipherSuites`. `--tls-skip-verify` flag mutates a **shared** `*tls.Config` (`prov.tlsConfig`) — once any client connects with skip-verify, **every** concurrent and subsequent TLS dial / management HTTP call runs with `InsecureSkipVerify=true`. ServerName is never set from `cf.Host`, so broker cert CN mismatch is not detected even without the flag.
- **Impact:** Cleartext broker credentials on the wire by default. Global broker-cert-verification disable shared across tenants. Data race on `tls.Config.InsecureSkipVerify` (race-detectable).
- **Repro:** Start with no envs; `tcpdump -A port 50051` shows plaintext gRPC. With `--tls-skip-verify`, MITM the broker TLS endpoint.
- **Recommended fix:** Refuse to start without explicit `ARKE_ALLOW_INSECURE=true` when certs absent. Set `MinVersion: tls.VersionTLS12`. Per-connection `tls.Config.Clone()` — never mutate the shared template. Split `--tls-skip-verify` from any public flag and refuse when broker TLS is mandated.

### C-03 — SSRF with unbounded response read [S-07, P-12, D-12]
- **Severity:** Critical
- **Locations:** `internal/server/server.go:655-713`; `internal/provider/connectors/amqp091/amqp091.go:822-845,829-837,1949-1973`; `api/protobuf-spec/arke.proto:22-34`
- **Description:** `Connect` accepts the full `ConnectionConfiguration` from the client and passes it to `provider.GetProvider(cf.GetProvider()).Connect(ctx, cf, tlsSkipVerify)`. The amqp091 provider:
  - builds `connStr = fmt.Sprintf("%s://%s:%s@%s:%d/%s", scheme, username, password, cf.Host, cf.Port, tenant)` and dials it.
  - for management calls builds `rurl = fmt.Sprintf("%s://%s:%d%s", proto, host, adminPort, urn)` where `adminPort` defaults to `Port + 10000` if unset.
  - issues `req.SetBasicAuth(Username, Password)` against `host:adminPort` and reads the response with `io.ReadAll(resp.Body)` — no size limit.
  No allowlist. No `IsLoopback`/`IsPrivate`/`IsLinkLocalUnicast` check. No DNS-rebinding defense (no `Transport.DialContext` `Control` hook). No IP pinning across dial+management calls.
- **Impact:** (a) Cloud-metadata theft: `Connect{host:"169.254.169.254", port:80, admin_port:80}` followed by any RPC that triggers a management GET (e.g. `loadExchanges` runs in the background immediately after connect) returns IMDS data into arke's memory. (b) Internal port scan + latency oracle. (c) Gigabyte response → memory exhaustion via `io.ReadAll`. (d) Authenticated HTTP bounce into internal services that check Basic auth. (e) DNS rebinding.
- **Repro:** `grpcurl -plaintext <arke>:50051 arke.Producer/Connect -d '{"host":"169.254.169.254","port":80,"admin_port":80,"provider":"amqp091","credentials":{"username":"a","password":"b"},"tenant":"latest"}'` — then `Subscribe`/`SourceStats` triggers a `GET http://169.254.169.254:80/...` issued from arke.
- **Recommended fix:** Operator-side broker allowlist (reject client-supplied `host`). Block loopback / link-local / RFC1918 unless explicitly allowed. Pin resolved IPs across dial+management calls. Cap `io.ReadAll` via `io.LimitReader` (≤1 MiB).

### C-04 — Client identity is TCP source IP + 8-hex SHA-1 [S-03, A-08]
- **Severity:** High
- **Locations:** `internal/util/util.go:24-54,72-80`; `internal/server/server.go:655-713`
- **Description:** `SetClientIdentifier` hashes `peer.Addr.String()` with SHA-1 and truncates to 8 hex chars (32 bits). 32-bit birthday collision at ~65k distinct peer addresses. The full identifier is `<client_name>-<8hex>` where `client_name` is **client-supplied and unrestricted**. All server-side state — `connectionMap`, provider `BrokerDetails`, rate-limit buckets — is keyed on this identifier. Two NAT-aliased clients share it exactly; two unrelated clients can collide with $2^{32}$ work (≈ seconds on a GPU).
- **Impact:** Identity confusion: an attacker behind the same NAT (or who can guess/collide the 32-bit tail) inherits a victim's already-connected broker session and credentials via `findProvider`, reading the victim's messages or publishing under the victim's identity.
- **Repro:** From host X, victim A `Connect`s with creds for tenant `/a`. From host Y behind the same NAT, attacker B `Connect`s → same identifier as A → server's `connectionMap` shortcut returns A's `BrokerDetails`. B's `Consume` resolves to A's broker connection.
- **Recommended fix:** Issue a server-side cryptographically random session ID at `Connect`, return it, and require it on subsequent RPCs. Strongly prefer mTLS SPIFFE/SAN identity over the peer-address scheme.

### C-05 — gRPC reflection & channelz unconditionally registered [S-04]
- **Severity:** High
- **Locations:** `pkg/arke/arke.go:65` (`channelzservice.RegisterChannelzServiceToServer`), `pkg/arke/arke.go:325` (`reflection.Register(a.server)`)
- **Description:** Always on; no debug/config gate; no auth gate. Anonymous enumeration of full service schemas and live per-connection state (peer addresses, RPC counts, sent/received bytes). Older grpc-go channelz handling has had its own bugs.
- **Impact:** Complete attack-surface map + reconnaissance for C-01/C-04. Trivializes exploit development.
- **Recommended fix:** Register only when `--debug` set; require auth; channelz ideally on a loopback-only listener.

### C-06 — No message-size / concurrent-stream / connection limits [S-05, A-02]
- **Severity:** High
- **Locations:** `pkg/arke/arke.go:62-67,181-227`; `internal/server/server.go:183 (buffer 10),203,265,300,337,445`
- **Description:** No `grpc.MaxRecvMsgSize`, `grpc.MaxSendMsgSize`, `grpc.MaxConcurrentStreams`, `InTapHandle`, `StatsHandler`, or per-peer connection limit. `Message.Body` is `bytes` with no validation before forwarding to the broker. `Consume` spawns two goroutines per source plus one goroutine per Ack with no semaphore. `Publish` allocates an unbuffered `messageChannel` and `errChan` per iteration.
- **Impact:** A single malicious (or just slow) client connection holds unbounded goroutines + per-stream buffers + an unacked message ledger on the broker, driving the pod toward OOM/GOMEMLIMIT (set to 0.9× cgroup).
- **Repro:** Open N parallel `Consume` streams, never `Recv`. Observe goroutine count + RSS.
- **Recommended fix:** Set `grpc.MaxRecvMsgSize` and `MaxConcurrentStreams` explicitly in `serverOptions`. Add a per-peer `InTapHandle` or a stream interceptor enforcing max-open-streams-per-peer (via `peer.FromContext`). Bound `Consume` ack goroutines with a worker pool.

### C-07 — SSRF amplification via `SourceStatsGroup` with no list-length cap [S-13]
- **Severity:** Medium
- **Locations:** `internal/server/server.go:603-621`; `api/protobuf-spec/arke.proto:223`
- **Description:** `SourceStatsGroup` iterates `sources.GetSources()` calling `prov.SourceStats` (which dispatches a management HTTP round-trip — see C-03) per entry. No bound on slice length; limited only by the (currently unset, C-06) `MaxRecvMsgSize`.
- **Impact:** One client RPC → thousands of outbound management requests (amplified SSRF + CPU/heap DoS).
- **Recommended fix:** Cap `len(sources)` (e.g. 50), reject with `codes.InvalidArgument`.

### C-08 — Rate limiter: disabled by default, fails open pre-`Connect`, per-IP keyed [S-12]
- **Severity:** High
- **Locations:** `internal/server/ratelimiter/ratelimiter.go:122-171`; `pkg/arke/arke.go:75-107,145-179`; `cmd/serve.go:63-79`
- **Description:** (1) `Enforced = (enforced == "true")` — disabled unless literal `"true"`. (2) Integer-parse failure for any `ARKE_RATE_LIMIT_*_SIZE` env returns `(nil, error)` and `run` only `Logger.Warn`s and continues → `WithRateLimit(nil)` → no limiter. (3) `Limit` returns `nil` when `GetClientIdentifier` errors (i.e. before `Connect`), so unauthenticated pre-`Connect` RPCs have no rate limit at all (the `NoLimit` test explicitly verifies this). (4) Keys map keyed on `clientIdentifier` derived from source IP/C-04 → shared bucket behind NAT; one attacker subnet/IP-key per source IP. (5) `clm.clients.Add(...)` is unbounded — attacker can grow the map faster than the cull timer shrinks it. (6) Streaming RPCs are limited only at stream-open, never on `RecvMsg` — long-lived streams have unlimited message rate.
- **Impact:** Default deployment has no enforcement; NAT'd attacker exhausts victim's bucket; DDoS via IPv6 source-IP diversity grows the buckets map unbounded; long-lived streams bypass entirely.
- **Recommended fix:** Default `Enforced=true`. Replace "fail open when no identity" with a **global** fallback limiter. Cap tracked clients (LRU). Rate-limit per authenticated principal, not per IP. Re-check the limiter on each `RecvMsg` for streams.

### C-09 — Data races in `Consume` (shared `*chan bool`, `*returnError`) [S-06]
- **Severity:** High
- **Locations:** `internal/server/server.go:175-179 (defer close + nil write),203-212 (recv),265-298,300-335,371-373`
- **Description:** `stopForLoop := make(chan bool)` passed by `&stopForLoop` to two goroutines that read `if *stop != nil { *stop <- true }`. The defer does `close(stopForLoop); stopForLoop = nil`. A goroutine racing past the nil check will `send on closed channel` → panic. The `*returnError` slot is written without synchronization. RecoverPanic swallows the panic → main loop blocks on `<-stopForLoop` forever → stream + goroutine leak.
- **Impact:** Reachable panic-then-leak given attacker-controlled stream-teardown timing. Race detector flags this immediately.
- **Repro:** `go test -race ./internal/server/...` exercising rapid `Consume`-then-cancel after an error.
- **Recommended fix:** Use `context.WithCancel` in the goroutines; remove the shared `*chan bool` and `*returnError` pointer slots; use `atomic.Pointer[error]` or `sync.Once`.

### C-10 — `fromStreamHeaders` unchecked type-assertion panic [S-14]
- **Severity:** Medium
- **Locations:** `internal/provider/connectors/amqp091/streamhelpers.go:91-97`
- **Description:** `sMap[key] = value.(string)` — AMQP 1.0 application properties may be `int`/`long`/`bool`/`double`/`UUID`/`binary`/`timestamp`/`symbol`. A broker (or a malicious broker reached via C-03 SSRF) emitting a non-string property causes a runtime panic. Recover coverage is per-goroutine; some provider paths have no recover and panic → process death.
- **Impact:** Crash or silent goroutine death from a malicious broker reachable via SSRF.
- **Recommended fix:** `v, ok := value.(string); if !ok { sMap[key] = fmt.Sprintf("%v", value) } else { sMap[key] = v }`. Fuzz target below.

### C-11 — AMQP connection URI built without escaping [P-01, A-06, D-07]
- **Severity:** High
- **Locations:** `internal/provider/connectors/amqp091/amqp091.go:1970-1971` (unescaped) vs `streamhelpers.go:60-62` (escaped — inconsistency confirms the bug)
- **Description:** `connStr = fmt.Sprintf("%s://%s:%s@%s:%d/%s", scheme, username, password, host, port, tenant)` — no percent-encoding. A username/password/host containing `@` `:` `/` `#` re-anchors the URI authority, redirecting the dial to an attacker-controlled host (credential-confusion SSRF). Errors from `amqp.DialConfig` are surfaced back to the gRPC client and logged via `util.Logger.Warn` with `err.Error()` — frequently embedding the URI + password.
- **Impact:** Outbound dial redirection; password-in-error-message leak to client and logs; `connStr` retained on the connection struct → heap-dump disclosure (compounds C-13).
- **Recommended fix:** Build via `url.URL{Scheme, Host, User: url.UserPassword(u,p), Path: "/"+tenant}` (or percent-encode each field). Never return the dialer error verbatim — redact before surfacing.

### C-12 — Client-controlled names forwarded to broker without validation [P-03, P-04, P-05, P-09, A-04]
- **Severity:** High (multi-tenant) / Medium (single-tenant)
- **Locations:** `internal/provider/connectors/amqp091/amqp091.go:655-708 (declareExchange),724-787 (declareQueue),936-1006 (declareBinding),873-881 (URN),1268 (DeclareStream),1761-1774 (getConsumerName),1603-1619 (header forwarding)`; `internal/server/server.go:388` (only "exactly one subject" check); `amqp091.go:657` (`strings.Contains(name, "amq.")` — substring, not prefix)
- **Description:** All of `Address.Name`, `Address.Subjects[0]`, `Source.Name`, `ConsumerGroup`, `DeadLetterAddress/Subject`, `Match.Name/Value`, and every entry of `Message.headers` are taken verbatim from the client and sent to the broker with no length cap, no charset check, no reserved-name guard, no null/CR-LF rejection, no `x-*` header stripping. Per-tenant namespace is absent — queue/exchange/stream/consumer-offset names are global within the vhost (and the vhost itself is client-supplied, default `/`).
- **Impact:** (a) Cross-tenant read/write on shared vhost (subscribe to another tenant's queue, bind wildcards, replay/skip another tenant's stream offset via shared `arkeSourceStatsConsumer` name at `amqp091.go:1726`). (b) Reserved `amq.*` exchange declaration abuses via the substring-check edge cases. (c) Header/routing-key injection forging `x-retry-count`, `x-death`, `Content-Type` etc. (d) URN-path / log visual forging via control characters.
- **Recommended fix:** Validate all names at the server boundary: 1-255 bytes, no NUL / no bytes < 0x20, reject `amq.` via `strings.HasPrefix`. Strip `x-*` / `Content-*` headers on ingress in `Publish`. Namespace all broker resources by tenant/identity.

### C-13 — Unbounded message body / headers / gzip-bomb decompression [P-10, A-04]
- **Severity:** Medium
- **Locations:** `internal/provider/connectors/amqp091/amqp091.go:1603-1619` (queue publish, copies `msg.GetBody()` + all headers), `1645-1655` (stream publish), `1302-1310` (`decompressBody` decompresses in-memory based on `Content-Encoding: gzip` header — client-controlled, no decompressed-size cap)
- **Impact:** arke + broker OOM via large bodies / many headers; gzip-bomb amplification on the consume path.
- **Recommended fix:** Enforce max body size + max header count/value length at ingress. Cap `decompressBody` output via `io.LimitReader` + a counting reader. Reject/rewrite arke-reserved headers.

### C-14 — Shared `*tls.Config` mutated concurrently; global `InsecureSkipVerify` leak [A-07, P-02]
- **Severity:** Medium
- **Locations:** `internal/provider/connectors/amqp091/amqp091.go:148 (single shared config),478 (shared per BrokerDetails),795 (mgmt HTTP transport reuses it),1578,1963-1965 (mutates InsecureSkipVerify on shared)`
- **Description:** Every `BrokerDetails` holds the same `*tls.Config` pointer. `bd.tlsConfig.InsecureSkipVerify = true` under `bd.Lock()` races with concurrent reads from the HTTP transport and other dial goroutines. One operator flag degrades verification for every tenant.
- **Recommended fix:** `tls.Config.Clone()` per connection.

### C-15 — Unauthenticated `/metrics` + pprof on the public port [S-10, D-08, A-03]
- **Severity:** High (pprof) / Medium (metrics)
- **Locations:** `internal/metrics/prometheus/metrics.go:71-100 (pprof register),84-92 (/metrics no auth),103-110 (cmux http1 listener),128-148 (gatherClientStats reports per-ClientIdentifier gauges)`, `pkg/arke/arke.go:329-333`
- **Description:** HTTP mux on cmux HTTP1 listener — same port as gRPC. `/metrics` returns per-`ClientIdentifier` gauges (ActiveMessages, Streams, Consumed, Produced). With `ARKE_PPROF_ENABLED=true`, the **entire** `net/http/pprof` surface (`/debug/pprof/{,cmdline,profile,symbol,trace}`) is also registered, unauthenticated. Heap dump contains the AMQP connection URI holding the cleartext broker password (C-11); goroutine dump leaks broker hostnames, client IPs, internal call stacks.
- **Impact:** Anonymous reconnaissance; C-04 victim-target identification; credential extraction via pprof heap strings; CPU-amplified DoS via `/debug/pprof/profile`.
- **Repro:** `curl http://<arke>:50051/metrics | grep arke_client`. With pprof: `go tool pprof http://<arke>:50051/debug/pprof/heap` → `strings` reveals `amqp://user:password@...`.
- **Recommended fix:** Bind metrics/pprof to a loopback-only port, require mTLS or a bearer token. Make pprof require an explicit `--debug` flag (not just env). Hard-confirm `ARKE_PPROF_ENABLED` defaults to `false` (it does).

### C-16 — Reconnect storm + goroutine leak on stalled consumer [P-06, P-07]
- **Severity:** Medium
- **Locations:** `internal/provider/connectors/amqp091/amqp091.go:1844-1890 (connectionWatcher 100-500ms constant backoff, no exponential cap, no max retry)`, `1211,1348 (messageChannel <- message with no ctx.Done() select)`, `1285 (BlockingLatch ceiling = attacker-controlled PrefetchCount)`, `internal/server/server.go:138-143 (streamSender.Send under mutex)`, `183 (messageChannel buffer 10)`
- **Description:** (a) Reconnect loop has no exponential backoff / no max attempts; on broker outage every disconnected client runs a tight 100-500ms loop hammering dial + `loadExchanges`. (b) Provider blocks on `messageChannel <- message` with no `ctx.Done()` select — when the gRPC client stops reading, the server-side `streamSender.Send` blocks under its mutex, the channel fills, and the subscribe goroutine is pinned forever; the stream BlockingLatch saturates from the in-flight unacked messages. `PrefetchCount` is attacker-controlled with no upper bound.
- **Impact:** Connect storms; goroutine/memory leaks from slow/stopped consumers; cross-tenant connection overload.
- **Recommended fix:** Exponential backoff with jitter, configurable max delay, max retries. Make sender send `select { case messageChannel <- m: case <-ctx.Done(): return; case <-time.After(...): return err }`. Cap prefetch server-side (e.g. ≤1000).

### C-17 — SIGTERM not caught; no graceful broker drain [D-09]
- **Severity:** Medium
- **Locations:** `pkg/arke/arke.go:290-295` (`signal.Notify(c, os.Interrupt)` — Linux `os.Interrupt` is **SIGINT only**); `cmd/serve.go:31-104` (`context.Background()` — no signal handler); `a.server.Stop()` (hard stop, no `GracefulStop`)
- **Description:** K8s sends SIGTERM on Pod termination; arke only handles SIGINT. No `GracefulStop` is called; in-flight `PublishOne` confirmations and pending `Consume` Acks are dropped. Broker connections are not driven down by shutdown.
- **Impact:** In-flight message loss on every Pod rolling restart.
- **Recommended fix:** `signal.Notify(c, os.Interrupt, syscall.SIGTERM)`. Use `GracefulStop` with a bounded deadline followed by hard `Stop`. Drive `brokerDisconnect` for every entry in `connectionMap`.

### C-18 — Stdlib / dependency CVEs reachable [D-03, D-04, D-05, D-06]
- **Severity:** High
- **Locations:** `go.mod:3` (`go 1.25.0`), CI `GO_VERSION: 1.26.5` but local toolchain building is `go1.26.0`; `go.mod:22` (`golang.org/x/text v0.38.0`); `go.mod:92-94` (`replace github.com/gogo/protobuf v1.1.1 => v1.3.2`)
- **govulncheck (root):** **19 reachable advisories** (1 module + 18 stdlib). Highlights:
  - `GO-2026-5970` x/text infinite loop on invalid input — reached via `doManagementRequestWithoutMarshal` → `http.Client.Do` → `norm.Form.Bytes/IsNormalString/QuickSpan/String`. Fixed in x/text v0.39.0.
  - `GO-2026-4866` x509 case-sensitive `excludedSubtrees` → auth bypass. Fixed in go1.26.2.
  - `GO-2026-4870` TLS 1.3 KeyUpdate unauthenticated DoS. Fixed in go1.26.2.
  - `GO-2026-4918` HTTP/2 transport infinite loop on bad SETTINGS — affects management HTTP client. Fixed in go1.26.3.
  - `GO-2026-5856` crypto/tls ECH privacy leak. Fixed in go1.26.5.
  - 14 more stdlib advisories (x509 panic on malformed certs, html/template XSS, net/url IPv6 parsing, os FileInfo root-escape, mime quadratic DecodeHeader, textproto unescaped errors).
- **govulncheck (api/):** 13 reachable stdlib advisories (overlapping set; reached via `arke.pb.go` `file_arke_proto_rawDescGZIP` `sync.Once.Do`).
- **gogo/protobuf:** the `replace` directive correctly pins v1.3.2 (defuses CVE-2021-3121). Confirmed via `go mod why github.com/gogo/protobuf` → "main module does not need package" and repo-wide grep **no `.go` file imports `github.com/gogo/protobuf`**. The replace is a *defensive* hygiene measure, not a live vulnerability.
- **Recommended fix:** Bump the build/distro toolchain to `go1.26.5` (matching CI). Bump `golang.org/x/text` to `v0.39.0` in `go.mod` and `tests/integration/go.mod`. Add a periodic `govulncheck -show verbose` CI gate (the existing `ci.yaml:155-159` runs it but `if: always()` so it is not the gating step).

### C-19 — CI: `@latest` Go installs and an unpinned `betterleaks` binary [D-11]
- **Severity:** Low
- **Locations:** `.github/workflows/ci.yaml:86-89 (betterleaks curl+tar with no SHA check),158 (govulncheck@latest),186 (go-test-coverage@latest)`, `33-34,95-96,128-129` (`id-token: write` + `contents: write` per job)
- **Description:** No `pull_request_target` (good). All `actions/*` pinned to SHAs (good). But: `govulncheck` and `go-test-coverage` are installed with `go install ...@latest` — a future malicious x/vuln release executes with repo write + OIDC scope. `betterleaks` is downloaded from a GitHub release URL by version env var — no SHA verification; a compromise of that org gives RCE on the runner with `contents: write` + `id-token: write`.
- **Recommended fix:** Pin `@vX.Y.Z` for the `go install`s. Add `sha256sum -c` of the `betterleaks` tarball (hash committed after maintainer verification). Narrow per-job `permissions` — drop `id-token: write` from jobs that don't use OIDC, drop `contents: write` from jobs that don't push.

### C-20 — Misc lower-severity items

| ID | Severity | One-liner | Location |
|----|----------|-----------|----------|
| S-11 / S-19 | Medium / Low | `Healthz.Check` broadcasts CPU/memory availability unauthenticated; broadcast channel close race on NAT-collision. `grpc.health.v1.Health/Check` always returns SERVING even when broker is unreachable. | `internal/server/server.go:792-871`; `internal/server/health.go:13-17` |
| S-15 | Medium | Nil-checks on `Source.Address` missing at server boundary; provider paths dereference unchecked `source.GetAddress()...` | `internal/server/server.go:276-280,630` |
| S-16 | Medium | `Disconnect` resolves identity by IP; a NAT-alias can disconnect another client's broker session | `internal/server/server.go:578-587,715-731` |
| S-17 | Low | `RecoverPanic` swallows panic + logs only value (no stack); silent goroutine death | `internal/util/util.go:82-87` |
| S-18 | Low | Package-level globals (`connectionMap`, `healthNotifiers`) share state across `Arke` instances; `ResetConnectionMap` panics if binary doesn't end in `.test` | `internal/server/server.go:42-53,69-74` |
| P-08 | Medium | Subscribe teardown does not delete bindings owned by this consumer; `cleanupBindings` deletes any binding whose routing key is no longer in the *current* `subjects` list — a second subscriber with a different subject set silently deletes the first's bindings | `internal/provider/connectors/amqp091/amqp091.go:1001` |
| P-13 | Low | Header-binding `Match.Name` flows verbatim into AMQP binding arguments including potentially `x-match` (currently overwritten only because arke sets `x-match` *after*) | `amqp091.go:947-971` |
| P-14 | Low | `Stats()` reads `conn.produced`/`conn.consumed` as plain `int` while writers use `atomic.AddInt64` — race detector flags | `amqp091.go:2039-2040` |
| A-11 | Low | OTLP exporter uses `WithInsecure()`; `SpanFromHeaders` extracts client-supplied `traceparent` → trace-store poisoning | `internal/util/tracing/tracing.go:98,120-126` |
| D-10 | Low | `cmd/serve_test.go` uses `os.Setenv` (not `t.Setenv`) and mutates package flags → race under `-parallel` | `cmd/serve_test.go:42-43,58-63,72-73` |
| D-13 | Low | `/metrics` unauthenticated; OTLP exporter insecure by default to `localhost:4317` (safe in single-pod deploys) | `internal/metrics/prometheus/metrics.go:103-110` |

## Recommended fix priority

1. C-01 (auth interceptor + allowlist) → C-03 (SSRF) → C-02 (TLS hardening) → C-04 (identity overhaul) — these close the critical unauthenticated-remote-attacker class.
2. C-05/C-06/C-08/C-15 (DoS surface: reflection, message-size, rate limiter, pprof) — collapse the unbounded-resource attackers reachable today even from a friendlier network.
3. C-11/C-12/C-13 (URI escaping + name validation + body/header caps) — defense-in-depth at the gRPC boundary.
4. C-09/C-10/C-14 (race + panic + shared tls.Config) — correctness races; some will show up under `go test -race`.
5. C-17 (SIGTERM/GracefulStop) — operational correctness.
6. C-18 (toolchain bump to go1.26.5 + x/text to v0.39.0) — closes 18 of 19 reachable govulncheck advisories with one PR.
7. C-19 (CI pinning) — supply-chain hygiene.

## Files added under `opencode/`

- `opencode/SECURITY_AUDIT.md` — this report.
- `opencode/fuzz/` — Go native fuzz targets (run via `go test -fuzz`):
  - `streamheaders_fuzz_test.go` — `fromStreamHeaders` (C-10) — unchecked type-assertion panic surface.
  - `connstr_fuzz_test.go` — AMQP vs stream connection-string construction + URL parse (C-11) — drives the escaping inconsistency between `amqp091.connect` and `getStreamConnectionString`.
  - `namevalidation_fuzz_test.go` — exchange/queue/routing-key/stream/consumer name validation (C-12) — the missing server-side validator (the fuzz target reproduces the lack of one and provides a reference validator).
  - `offetspec_fuzz_test.go` — `toStreamOffset` integer parsing (C-12 offset manipulation) — already partially unit-tested; fuzz covers arbitrary strings and out-of-range ints.
  - `metricslabel_fuzz_test.go` — `ClientIdentifier` construction + label sanitization (C-15) — reproduces the dot-only-replace sanitization that lets the client inject arbitrary cardinals.
- `opencode/instrumentation/` — race-detection + goroutine-leak helpers as a Go module (`go.mod` separate so it does not pollute the arke module):
  - `race.go` — `RunUnderRace(t, fn)` invokes a subprocess with `-race` and surfaces a data-race as a test failure. Targets C-09, C-14, P-14.
  - `leak.go` — `defer goleak.VerifyNone(t)` wrapper for goroutine leak assertions (use against C-06, C-16).
- `opencode/build.sh` — convenience: runs `go vet`, `go build` of the fuzz package, and executes fuzz corpus seeds (shrink time).

## Verification

No source files outside `opencode/` were modified. The fuzzers build against the existing arke packages by import path (no `replace` in the fuzz module's `go.mod` — it depends on `github.com/sassoftware/arke` and `github.com/sassoftware/arke/api` at their current versions).
