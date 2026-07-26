# Arke Security Audit — Final Report

**Date:** 2026-07-25
**Target:** github.com/sassoftware/arke @ working tree (Go 1.25/1.26 toolchain)
**Scope:** full codebase excluding `opencode/`, `test/`, `tests/`, `tools/`
**Method:** 6 parallel audit agents (injection, crypto/secrets, gRPC auth, AMQP input, concurrency/DoS, dependency/SAST) + static review + live exploitation against a local Docker instance (arke `:50051`, RabbitMQ `192.168.1.25:5672`, guest/guest) + offline fuzz/repro harnesses.

**Threat model:** arke is a multi-tenant gRPC proxy to RabbitMQ. Two untrusted input planes: (a) any network client reaching the gRPC port, (b) the RabbitMQ broker / any publisher writing to queues or streams arke consumes.

---

## Verified live (proof-of-concept executed against running instance)

| ID | Finding | Severity | Evidence |
|----|---------|----------|----------|
| V1 | **No authentication on any RPC** — Connect accepted and processed with zero client auth; all 10 RPCs callable by any network client | **9.0 Critical** | `poc noauth-leak` / `poc crash-ack` |
| V2 | **Credential disclosure**: broker password embedded unencoded in AMQP URI; `url.Parse` errors echo the full credential-bearing URI into the ConnectResponse error returned to the (unauthenticated) gRPC caller AND into Warn-level server logs | **6.0 High** | `poc noauth-leak` output; server log `amqp091.go:1977` |
| V3 | **Single-request remote crash**: `Consume` stream, send `Ack{Nack, RequeueDelay>0}` before any `Source` → nil `*pb.Source` deref at `amqp091.go:314` in goroutine spawned at `server.go:337` (only goroutine missing `RecoverPanic`) → full process crash, container exit(2) | **8.0 High/Critical** | `evidence-crash-ack.log` — exact predicted stack |
| V4 | **Unauthenticated crash via Healthz**: two `Healthz.Check` streams on one connection; notifier keyed by peer address → second stream closes first stream's channel; first stream's defer closes again → `panic: close of closed channel` → process crash | **7.5 High** | `evidence-crash-healthz.log` |

## Confirmed by code review + offline reproduction

| ID | Finding | Location | Severity |
|----|---------|----------|----------|
| C1 | **Gzip decompression bomb**: `io.ReadAll` with no size cap, triggered by publisher-controlled `Transfer-Encoding: gzip` property on stream messages; verified 1029× amplification (510 KiB → 512 MiB); a few messages OOM-kill arke | `compression.go:90-101` ← `amqp091.go:1302` | **7.8 High** |
| C2 | **One-message process crash (stream path)**: `value.(string)` unchecked assertion on AMQP 1.0 application properties; `rabbitmq-stream-go-client@v1.8.1` dispatch goroutine has zero `recover()` → any publisher (even benign, using numeric properties) crashes arke; stream records persist → re-crash after restart | `streamhelpers.go:94` ← `amqp091.go:1294` | **7.8 High** |
| C3 | **Blocking-pool phantom-slot DoS**: slot CAS-incremented before constructor; failed `NewChannel` (broker outage) leaves permanent phantom slots; after ≤10 failures every `PublishOne` hangs forever | `blocking_pool.go:49-58` | **7.0 High** |
| C4 | **No default prefetch / unbounded buffering**: slow gRPC consumer backs up into amqp091-go's unbounded delivery queue → memory exhaustion at attacker-controlled publish rate | `server.go:634`, `amqp091.go:1211` | **6.0 High** |
| C5 | **Management API (rogue broker/malicious Connect host)**: unbounded `io.ReadAll` on mgmt responses; unchecked `.(float64)`/`.(string)` assertions panic in unrecovered gRPC handlers; `properties_key` inserted unescaped into authenticated mgmt-API DELETE → path injection / mass binding deletion | `amqp091.go:845,900,916,925,929,1797` | **6.8 High / 5.6 Med** |
| C6 | **TLS off by default; no mTLS option** — broker credentials sent by clients in `Connect` cross the wire in cleartext | `pkg/arke/arke.go:246-279` | **6.5 High** |
| C7 | **`--tls-skip-verify` sets `InsecureSkipVerify` on a shared `*tls.Config`** — disables verification for ALL tenants' broker connections and the mgmt HTTP client | `amqp091.go:148,478,1965` | **6.0 High** |
| C8 | **Management API Basic Auth over plaintext HTTP** when `Tls=false` (default) | `amqp091.go:824-837` | **6.0 High** |
| C9 | **SSRF**: unauthenticated `Connect` dials arbitrary host:port (AMQP handshake = internal port-scan oracle); mgmt API relays HTTP with attacker-set Basic-Auth to internal hosts | `server.go:159`, `amqp091.go:824` | **6.0 Medium** |
| C10 | **Rate limiter**: disabled by default, fail-open when identifier missing, bucket key includes client-controlled `client_name` (rotate → bypass), per-RPC not per-message (streams unlimited) | `ratelimiter.go` | **6.0 Medium** |
| C11 | **`/metrics` + optional `/debug/pprof` unauthenticated on the public port** (cmux HTTP/1 split); build info + per-tenant client identifiers exposed; pprof heap profiles expose retained plaintext `ConnectionConfiguration` incl. passwords | `arke.go:330` | **7.0 High** |
| C12 | **Poison-message loop**: queue message with nil `Headers` map → write panic at `amqp091.go:1204` when tracing enabled; recovered but tears down subscription → redelivery loop | `amqp091.go:1204` | **5.8 Medium** |
| C13 | **Concurrency cluster**: data race on `bd.lastPubSubEvent`; `connect()` reassigns shared maps under lock while Ack/Nack read them unlocked; BlockingLatch `uint` underflow via duplicate concurrent Acks wedges subscribe; unbounded goroutine per client Ack (`server.go:337`); concurrent Retry mutating shared `rm.Headers` map → unrecoverable `fatal error: concurrent map writes`; `streamMessage.Nack` nil `ctx.Consumer` deref | various | **4–5.8 Medium** |
| C14 | **Channelz + gRPC reflection always on, unauthenticated** — full recon (client IPs, sockets, service schema) | `arke.go:65,325` | **5.5 Medium** |
| C15 | **OTLP tracing on by default, always `WithInsecure()`**; spans carry client IDs, queue names, broker error strings (which per V2 may contain password URIs) | `tracing.go:51-98` | **4.0 Med/Low** |
| C16 | `x-retry-count` int64→int32 header truncation; negative `PrefetchCount` wraps to huge uint disabling backpressure | `amqp091.go:424,1285` | **Low** |
| C17 | K8s watch: unchecked `.( *v1.HorizontalPodAutoscaler)` on `*metav1.Status` error events kills HPA monitoring silently | `k8s.go:88` | **3.8 Low** |

## Dependency scan (govulncheck + gosec, full results in `agent6-deps-sast.md`)

- **GO-2026-5970 (Medium)**: `golang.org/x/text@v0.38.0` infinite loop — reachable via mgmt HTTP path. **Fix: bump to ≥ v0.39.0.**
- 18 stdlib advisories reachable against installed **go1.26.0** toolchain (TLS 1.3 KeyUpdate DoS, HTTP/2 SETTINGS loop, x509 classes). **Fix: build with Go ≥ 1.26.5.** No code change.
- grpc v1.82.0, protobuf v1.36.11, amqp091-go v1.11.0, rabbitmq-stream-go-client v1.8.1, client_golang v1.23.2, client-go v0.35.4 — no known advisories. cmux v0.1.5 unmaintained but clean. gogo/protobuf replace (CVE-2021-3121 mitigation) — keep.
- gosec: 29 hits triaged → 2 real lows (C16), rest false positives with justification.

## No RCE found — but remote crash + auth bypass is critical

No direct remote-code-execution primitive was identified (Go memory safety, no `unsafe` on untrusted data, no command/template/path injection reachable from attacker input). The critical exposure is: **unauthenticated remote process crash (V3/V4), unauthenticated credential disclosure (V2), and full unauthenticated control of every RPC (V1)** — on an internet-reachable or shared-network arke, any tenant or network neighbor can kill the proxy for all tenants or pivot to the broker (SSRF, C9).

## Remediation priorities

1. **Auth**: add an auth interceptor (token or mTLS) to the chain (`pkg/arke/arke.go:61-67`); TLS on by default; remove/gate reflection, channelz, `/metrics`, pprof (separate loopback listener).
2. **Crash fixes**: `RecoverPanic` in the ack goroutine (`server.go:337`) + reject acks before first `src`; fix `notifyHealth` lifecycle (`server.go:770-805`); comma-ok assertions in `fromStreamHeaders` + `defer recover()` in stream `handleMessages`; nil-init `msg.Headers`.
3. **Resource caps**: `io.LimitReader` in `decompressBody`; default + max prefetch; cap mgmt-API reads; reclaim blocking-pool slots on constructor failure.
4. **Secrets**: build AMQP URI via `url.URL`/`url.UserPassword`; never log/return raw dial errors; per-connection TLS config instead of global skip-verify; require TLS before mgmt Basic Auth.
5. **Deps**: x/text ≥ v0.39.0; build toolchain ≥ go1.26.5.
6. **Rate limiter**: enable by default, fail closed, key on peer identity only, add in-stream message limits.

## Artifacts

- `agent1-injection.md` … `agent6-deps-sast.md` — per-domain detailed findings with data flows
- `poc/main.go` + `poc/poc` — live exploit client (`noauth-leak`, `crash-ack`, `crash-healthz`)
- `poc/gzipbomb/`, `poc/headerpanic/` — offline repros for C1/C2
- `evidence-crash-ack.log`, `evidence-crash-healthz.log` — server-side panic stacks from live runs
