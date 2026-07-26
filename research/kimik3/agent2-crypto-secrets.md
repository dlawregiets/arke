# Security Audit — SAS arke gRPC Server (Agent 2: Crypto, TLS, Secrets & Credential Handling)

**Date:** 2026-07-25
**Scope:** `cmd/serve.go`, `pkg/arke/arke.go` (server construction/TLS), `internal/server/server.go`, `internal/provider/connectors/amqp091/{amqp091.go,amqp091shim.go,streamshim.go,streamhelpers.go,amqp091helpers.go,cleaner.go}`, `internal/util/*.go`, `internal/util/tracing/tracing.go`, `internal/metrics/prometheus/metrics.go`, `internal/server/prometheus/interceptors.go`, `build/`, `examples/all_in_one/main.go`. Excluded per rules: `opencode/`, `test/`, `tests/`, `tools/`, `*_test.go`.
**Method:** Manual code review, data-flow tracing of credentials from gRPC `Connect` → broker dial → management API → logs/metrics/traces.
**Note:** `build/` in this checkout contains only compiled binaries (`build/linux/arke`); there are no Dockerfiles/k8s/helm manifests in the repo (they live in `tests/integration/`, out of scope). AuthN/AuthZ gaps are covered by `agent3-grpc-auth.md`; this file covers only the crypto/secrets angle and cross-references where overlapping.

## Credential data flow (summary)

```
gRPC client --(1: ConnectionConfiguration{Credentials{Username,Password}})--> arke :50051
    server.go:655 brokerConnect()
      -> server.go:709 connectionMap.Add(clientIdentifier, cf)        [plaintext cf retained in memory]
      -> amqp091.go:459 Connect() -> bd.connectionConfig = cf         [second copy retained]
      -> amqp091.go:1970 connStr = "amqp(s)://user:password@host:port/tenant"   [UNENCODED]
      -> amqp091shim.go:92 amqp.DialConfig(connStr, cfg)              [connStr stored in struct]
      -> streamhelpers.go:65 stream URI (encoded) -> streamshim.go:95 SetUri(connStr)
      -> amqp091.go:837 management API req.SetBasicAuth(user, pass)   [http unless Tls=true]
```

---

## F1 — gRPC listener is plaintext by default; broker credentials cross the wire unencrypted; no mTLS option

- **Severity: 6.5 / 10 (High)** — D:8 R:7 E:6 A:5 D:7
- **Location:** `pkg/arke/arke.go:246-259` (`listener()`), `arke.go:262-279` (`tlsConfig()`), `cmd/serve.go:22-25,60-61`.
- **Data flow:** `ARKE_CERT_FILE`/`ARKE_CERT_KEY` unset (the default) → `tlsConfig()` returns `nil, nil` → `listener()` serves plain TCP on `:50051` (all interfaces, `arke.go:247`). README line 147 documents `# Minimal – plain TCP, no TLS` as the first quickstart.
- **Impact:** Clients send the RabbitMQ username/password inside `ConnectionConfiguration` on every `Connect` RPC (see flow above). With the default plaintext listener those credentials are recoverable by any passive network observer between client and arke. When TLS *is* enabled, the server `tls.Config` (`arke.go:269-275`) has **no `ClientAuth`** — there is no mTLS/client-certificate option at all, and TLS is terminated at the listener so gRPC sees `insecure` peer credentials (relevant to agent3's no-auth finding: TLS provides no client identity either). `MinVersion`/`CipherSuites` unset — acceptable with Go 1.25 defaults (min TLS 1.2), but not pinned.
- **Preconditions:** Passive network position (or compromised hop) between any arke client and arke; default deployment.
- **PoC sketch:**
  ```bash
  # terminal 1: default server (no ARKE_CERT_FILE/KEY)
  ./arke &
  # terminal 2: sniff a Connect RPC from any client
  sudo tcpdump -i any -A 'tcp port 50051' | grep -a -i -E 'password|guest'
  # or confirm plaintext is accepted at all:
  grpcurl -plaintext localhost:50051 list arke.Producer
  ```

## F2 — `--tls-skip-verify` globally disables broker certificate verification (shared `tls.Config` mutation)

- **Severity: 6.0 / 10 (High)** — D:7 R:6 E:6 A:5 D:6
- **Location:** `cmd/serve.go:29` (flag), `amqp091.go:148` (single `prov.tlsConfig` created per provider), `amqp091.go:478` (shared pointer copied into every `BrokerDetails`), `amqp091.go:1963-1965`:
  ```go
  if bd.tlsEnabled && bd.tlsSkipVerify {
      ...
      bd.tlsConfig.InsecureSkipVerify = true // deepcode ignore TooPermissiveTrustManager: PSGO-2002
  }
  ```
- **Data flow:** one process-wide CLI flag → every client→broker AMQP/AMQPS connection **and** the RabbitMQ management HTTP client (`amqp091.go:795`: `&http.Transport{TLSClientConfig: bd.tlsConfig}`) skip hostname/chain verification. Because `prov.tlsConfig` is a single shared `*tls.Config` mutated per-connection, the flag is also a latent cross-client data race/contamination issue (a second provider instance or concurrent connect toggles shared state).
- **Impact:** An active MITM between arke and RabbitMQ can present any self-signed cert and harvest broker credentials (SASL PLAIN over the "TLS" connection) and Basic-Auth credentials on the management port. The flag's name suggests a client-side convenience but it silently applies to *all* tenants of a shared arke server.
- **Preconditions:** Operator started arke with `--tls-skip-verify` (README line 189 advertises it); active network MITM.
- **PoC sketch:**
  ```bash
  arke --tls-skip-verify &     # ARKE_CERT_FILE/KEY set, clients use Tls=true
  # MITM: present self-signed cert on 5671 — arke connects anyway;
  # capture AMQP SASL PLAIN (base64 user/pass) and management Basic Auth header.
  ```

## F3 — RabbitMQ password embedded unencoded in AMQP URI; parse errors leak the full credential-bearing URI into logs **and back to gRPC clients**

- **Severity: 6.0 / 10 (High)** — D:8 R:5 E:5 A:6 D:6
- **Location:** `amqp091.go:1970-1971`:
  ```go
  connStr = fmt.Sprintf("%s://%s:%s@%s:%d/%s", scheme, cf.GetCredentials().GetUsername(),
      cf.GetCredentials().GetPassword(), cf.GetHost(), cf.GetPort(), tenant)
  ```
  Contrast with `streamhelpers.go:60-68`, which *does* `url.QueryEscape` user/pass — proving the intent and the inconsistency.
- **Data flow:** `connStr` (with plaintext password) → stored in `amqp091Connection.connStr` (`amqp091shim.go:50`) for process lifetime → `amqp.DialConfig(connStr)` (`amqp091shim.go:92`). amqp091-go v1.11 `DialConfig` calls `url.Parse` and returns the raw `*url.Error` on failure; `url.Error.Error()` formats `parse "<full URL>": <err>` — **including the userinfo password**. That error is:
  1. logged at Warn: `amqp091.go:1977` `util.Logger.Warn(i18n.ClientBrokerConnectError, err.Error(), ...)` → stderr/container logs;
  2. returned to the *calling gRPC client*: `amqp091.go:527` `&pb.Error{Message: bdErr.Error()}` → `ConnectResponse.Error.Message` (`server.go:706-712`).
- **Exploit preconditions:** any client (no auth — agent3 F1) calls `Connect` with a password containing URL-breaking characters (e.g. `%zz`, a space, or `@`/`/` which also corrupt parsing). No real broker needed — the parse fails before dialing. Impact (a): secret leak into persistent logs; (b) reflected to the caller (self-leak, minor); (c) passwords with `@`/`:`/`/` silently mis-parse (userinfo/host boundary shifts) causing wrong-host dials or auth failures — integrity/availability side effect.
- **PoC sketch:**
  ```go
  cfg := &pb.ConnectionConfiguration{
      Host: "rabbitmq", Port: 5672, Provider: "amqp091",
      Credentials: &pb.Credentials{Username: "svc", Password: "pa%zzword"},
  }
  resp, _ := producer.Connect(ctx, cfg)
  // resp.Error.Message == `parse "amqp://svc:pa%zzword@rabbitmq:5672//": invalid URL escape "%zz"`
  // same string appears in arke's Warn logs (password in cleartext).
  ```

## F4 — RabbitMQ management API credentials sent as Basic Auth over plaintext HTTP by default

- **Severity: 6.0 / 10 (High)** — D:7 R:6 E:6 A:5 D:6
- **Location:** `amqp091.go:822-837`:
  ```go
  proto := "http"
  if bd.tlsEnabled { proto = "https" }
  ...
  rurl := fmt.Sprintf("%s://%s:%d%s", proto, host, adminPort, urn)
  req, _ := http.NewRequestWithContext(context.Background(), method, rurl, nil)
  req.SetBasicAuth(...GetUsername(), ...GetPassword())
  ```
- **Data flow:** `bd.tlsEnabled` is true only when the *client* sets `ConnectionConfiguration.Tls=true` (`amqp091.go:1955`). Otherwise every management call (`loadExchanges` on each (re)connect `amqp091.go:2007`, `getBindingKeysForSource` on every queue subscribe via `cleanupBindings` `amqp091.go:1001`, `getStreamOrQueueStats` on `SourceStats` `amqp091.go:1788`) sends the broker password as base64 cleartext to `host:port+10000`.
- **Preconditions:** default client config (`Tls` unset); passive network position between arke and broker management port.
- **PoC:** `tcpdump -A 'tcp port 15672'` on the broker host while any arke client subscribes → observe `Authorization: Basic <base64(user:pass)>`.

## F5 — Plaintext broker credentials retained in process memory for connection lifetime (multiple copies)

- **Severity: 3.5 / 10 (Low)** — D:4 R:3 E:4 A:3 D:4
- **Location:** `server.go:709` (`connectionMap.Add(clientIdentifier, cf)` — full `ConnectionConfiguration` incl. password), `amqp091.go:472-473` (`bd.connectionConfig = cf`), plus `connStr` copies noted in F3 (`amqp091shim.go:50`, `streamshim.go:37`).
- **Impact:** Required for reconnect logic, but never zeroed; exposed via heap dumps (`-memprofile` flag in `cmd/serve.go:28` writes an unprotected heap profile to an operator-chosen path), `ARKE_PPROF_ENABLED` exposing `/debug/pprof/heap` on the metrics port (`metrics.go:86-91`), core dumps, or future log statements that `%v` the config. No code path currently logs the password directly at default level.
- **PoC:** `curl localhost:50051/debug/pprof/heap > h.pb.gz` (with pprof enabled) → `strings`-grep heap for known broker password.

## F6 — Hardcoded credentials / insecure TLS in example code

- **Severity: 2.5 / 10 (Low)** — D:3 R:2 E:3 A:2 D:3
- **Location:** `examples/all_in_one/main.go:22` (`credentials.NewTLS(&tls.Config{InsecureSkipVerify: true})`), `:44-47` (`guest`/`guest`). Guarded by `//go:build example`, clearly demo code; risk is copy-paste propagation into production clients. No other hardcoded secrets found in production code or `build/` (binaries only). CI (`ci.yaml`) references secrets via GitHub Secrets indirection only.

## F7 — OpenTelemetry tracing is ON by default and exports over insecure gRPC

- **Severity: 3.5 / 10 (Low)** — D:4 R:4 E:4 A:3 D:3
- **Location:** `tracing.go:51-62` (enabled unless `OTEL_SDK_DISABLED=true`), `tracing.go:96-98` (`otlptracegrpc.WithEndpoint(...), otlptracegrpc.WithInsecure()` — always insecure, no TLS option), default endpoint `localhost:4317` (`:46`).
- **Impact:** Spans carry `messaging.client_id` (= client-supplied `ClientName` + IP hash), source/address (queue/exchange) names, subject names (`amqp091.go:1591`, `server.go:487-491`), and recorded broker error strings (`span.RecordError`, which per F3 may embed the credential-bearing URI). If `OTEL_EXPORTER_OTLP_ENDPOINT` points at a remote collector, all of this transits plaintext. Passwords are not added as span attributes anywhere found.

## F8 — gRPC reflection and channelz always enabled (info disclosure)

- **Severity: 3.0 / 10 (Low)** — D:3 R:3 E:3 A:3 D:3
- **Location:** `pkg/arke/arke.go:65` (`channelzservice.RegisterChannelzServiceToServer`), `arke.go:325` (`reflection.Register`). Unauthenticated (agent3 F1) remote callers can enumerate the full service/method surface (`grpcurl list`) and query channelz for live socket addresses, connection/stream counts and call statistics — useful recon, no secrets directly.

## F9 — Management-API request ignores `http.NewRequest` error → nil deref panic (availability)

- **Severity: 3.0 / 10 (Low)** — D:2 R:4 E:4 A:2 D:4
- **Location:** `amqp091.go:836-837`: `req, _ := http.NewRequestWithContext(...)` then `req.SetBasicAuth(...)`. If the client-supplied `Host` (via `ConnectionConfiguration`) yields an unparseable management URL, `req` is nil and the process panics in the `SourceStats`/subscribe path (no recover there; gRPC does not recover handler panics) → full server crash. Precondition: broker `Connect` must first succeed, narrowing reachable bad-host values, hence Low. Included here because the same unchecked-URL pattern is what makes F3 exploitable.

---

## Checked and NOT found (negative results)

- **Timing-unsafe secret comparison:** none — arke performs **no** password/token comparisons anywhere (it has no client auth; see agent3). No `==` on secrets exists.
- **`math/rand` misuse:** only `util.go:99-108` `SleepRandom` (reconnect jitter) and `ratelimiter` — non-security contexts. `GenUUID` (`util.go:90`) uses `google/uuid` v4 (crypto/rand). OK.
- **SHA1:** `util.go:30` hashes client `ip:port` for a non-auth correlation identifier (documented `deepcode ignore InsecureHash`); it is never used in an auth decision. Informational only.
- **Metrics labels:** `interceptors.go`/`metrics.go` label only method/status/ClientIdentifier — no credentials, queue names, or payloads in labels.
- **Zerolog / file_logger:** no password arguments found at any log site; `file_logger.go` is a test-only capture helper.
- **Server-side TLS ciphers:** Go 1.25 defaults apply (min TLS 1.2, secure default suites); no explicit weak ciphers configured.
- **`build/`:** contains only compiled binaries in this checkout — no embedded secrets, Dockerfiles, or manifests to audit.

## Top fixes (priority order)

1. Build the AMQP URI with `url.URL{Scheme, User: url.UserPassword(u,p), Host, Path}` (F3) — fixes both the leak and the encoding bug.
2. Default-enable or fail-closed TLS on the gRPC listener, or at minimum refuse to relay credentials when the listener is plaintext; add an mTLS option (`ClientAuth: RequireAndVerifyClientCert`) (F1).
3. Replace the global `--tls-skip-verify` with per-connection config and never share a mutable `*tls.Config` across connections/clients (F2).
4. Require `Tls=true` (or a separate management-TLS flag) before sending Basic Auth to the management API (F4).
5. Disable tracing by default or support TLS for OTLP export (F7); gate reflection/channelz behind an env flag (F8).
