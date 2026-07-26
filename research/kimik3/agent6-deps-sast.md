# Agent 6 — Dependency Vulnerability Scanning & SAST (arke)

- **Date:** 2026-07-25
- **Scope:** /home/ds/code/arke (module `github.com/sassoftware/arke`, `go 1.25.0`) and /home/ds/code/arke/api (module `github.com/sassoftware/arke/api`, own go.mod)
- **Tools:** govulncheck (installed at `/home/ds/go/bin/govulncheck`), gosec (dev build at `/home/ds/go/bin/gosec`), local Go toolchain `go1.26.0 linux/amd64`
- **Scan completeness:** COMPLETE — both tools ran successfully over both modules; no network fallback needed.

---

## 1. Executive summary

| Finding | Severity | Reachable | Fix |
|---|---|---|---|
| GO-2026-5970 — infinite loop on invalid input in `golang.org/x/text` v0.38.0 | Medium (DoS) | YES (symbol-level, via AMQP091 management HTTP calls) | Bump `golang.org/x/text` to ≥ v0.39.0 |
| 18 stdlib vulnerabilities (crypto/tls, crypto/x509, html/template, net, net/url, mime, net/textproto, os) against toolchain go1.26.0 | Low–High (mostly DoS; two x509 auth-bypass class) | YES (symbol-level traces) but only because the *installed toolchain* is go1.26.0 | Build with Go ≥ 1.26.5; go.mod `go 1.25.0` directive does not pin the toolchain |
| gosec G115 integer-conversion hits in amqp091 connector | Low (logic/backpressure weakening) | Partially (see triage) | Optional bounds checks |
| All other gosec hits (G404, G401/G505, G304, G402, G104) | — | False positives / noise | None (mostly already `//nolint`-annotated) |

**No confirmed reachable CVEs in third-party modules other than `golang.org/x/text` GO-2026-5970.** All direct dependencies (grpc, protobuf, amqp091-go, rabbitmq-stream-go-client, cmux, client_golang, k8s.io/*) are at current versions with no known advisories in the Go vulnerability database at scan time.

---

## 2. govulncheck results

### 2.1 Root module (`github.com/sassoftware/arke`)

**19 vulnerabilities reachable at symbol level: 1 in a required module + 18 in the Go standard library.**

#### Third-party module finding (the only one)

- **GO-2026-5970** — "Infinite loop on invalid input in golang.org/x/text"
  - Found: `golang.org/x/text@v0.38.0` — Fixed: `v0.39.0`
  - Reachable traces: `internal/provider/connectors/amqp091/amqp091.go:839` — `BrokerDetails.doManagementRequestWithoutMarshal` → `http.Client.Do` → (x/net IDNA path) → `norm.Form.Bytes` / `IsNormalString` / `QuickSpan` / `String`.
  - **Assessment:** Real and reachable. The vulnerable normalization code is invoked on the HTTP path used to call the RabbitMQ management API. The URL/host is operator-configured (broker address), so attacker control is limited to deployments where the management endpoint or DNS is attacker-influenced; impact is a hang (DoS) of the management-request goroutine. **Severity: Medium.** Fix is a one-line dependency bump to `golang.org/x/text v0.39.0`.

#### Standard library findings (toolchain go1.26.0)

All 18 are fixed in Go patch releases 1.26.1–1.26.5 and disappear when arke is built with a patched toolchain (go.mod's `go 1.25.0` does not force an old toolchain; the local `go` binary is 1.26.0):

| ID | Package | Fixed in | Nature | Reachable via |
|---|---|---|---|---|
| GO-2026-5856 | crypto/tls | go1.26.5 | ECH privacy leak | AMQP TLS dial, metrics HTTP server |
| GO-2026-5039 | net/textproto | go1.26.4 | Unescaped input in errors | metrics HTTP server |
| GO-2026-5038 | mime | go1.26.4 | Quadratic DecodeHeader (DoS) | k8s Watch (HPA monitor) |
| GO-2026-5037 | crypto/x509 | go1.26.4 | Inefficient hostname parsing (DoS) | metrics server, AMQP TLS |
| GO-2026-4982 | html/template | go1.26.3 | Meta-content URL-escaping bypass (XSS) | metrics server (transitively) |
| GO-2026-4980 | html/template | go1.26.3 | Escaper bypass (XSS) | metrics server (transitively) |
| GO-2026-4971 | net | go1.26.3 | Panic on NUL byte — **Windows only** | AMQP dial, listener (N/A on Linux prod) |
| GO-2026-4947 | crypto/x509 | go1.26.2 | Excess work in chain building (DoS) | metrics server TLS verify |
| GO-2026-4946 | crypto/x509 | go1.26.2 | Inefficient policy validation (DoS) | metrics server TLS verify |
| GO-2026-4918 | net/http (http2) | go1.26.3 | HTTP/2 SETTINGS_MAX_FRAME_SIZE infinite loop (DoS) | AMQP management HTTP client |
| GO-2026-4870 | crypto/tls | go1.26.2 | Unauthenticated TLS 1.3 KeyUpdate DoS | AMQP TLS, metrics server |
| GO-2026-4866 | crypto/x509 | go1.26.2 | Case-sensitive excludedSubtrees → constraint bypass | metrics server TLS verify |
| GO-2026-4865 | html/template | go1.26.2 | JsBraceDepth context bugs (XSS) | transitive (see note) |
| GO-2026-4603 | html/template | go1.26.1 | Meta-content URLs not escaped (XSS) | metrics server (transitively) |
| GO-2026-4602 | os | go1.26.1 | FileInfo escape from os.Root | transitive via os.ReadDir |
| GO-2026-4601 | net/url | go1.26.1 | Incorrect IPv6 host literal parsing | stream env URL parse, k8s config, HTTP client |
| GO-2026-4600 | crypto/x509 | go1.26.1 | Panic on malformed name constraints | metrics server TLS verify |
| GO-2026-4599 | crypto/x509 | go1.26.1 | Incorrect email-constraint enforcement | metrics server TLS verify |

**Context on severity:** govulncheck traces are symbol-level; many traces are transitive through `http.Server.Serve` on the Prometheus metrics endpoint or through error-string formatting and do not imply arke renders attacker-controlled HTML templates (arke does not use `html/template` directly — the html/template hits come from package-level references inside imported code). The x509/tls findings matter only where arke verifies peer certificates (AMQP TLS dial, optional TLS on metrics/gRPC listeners) and are all resolved by shipping a binary built with Go ≥ 1.26.5. **Recommendation: treat "rebuild with latest Go patch release" as the standard remediation; no code change required.**

Additionally, govulncheck reported (root module) 4 package-level and 4 module-level vulnerabilities **imported/required but not called** (GO-2026-4981 net CNAME crash, GO-2026-4976 httputil ReverseProxy, GO-2026-4970 / GO-2026-4864 os.Root escapes, GO-2026-5942 x/net dnsmessage SVCB panic, GO-2026-4986/4977 net/mail quadratic concat, GO-2026-4869 archive/tar sparse alloc). Not reachable in arke's call graph; listed for completeness in the appendix.

### 2.2 api module (`github.com/sassoftware/arke/api`)

- **13 reachable findings, all standard library** (subset of the above: GO-2026-5856, -5039, -5037, -4971, -4947, -4946, -4870, -4866, -4865, -4602, -4601, -4600, -4599). Traces run through generated `arke.pb.go` (protobuf reflection → `sync.Once.Do` → transitive stdlib symbols). These are the classic "generated protobuf code touches everything" traces; real-world exploitability in the api module alone is nil, and all are fixed by toolchain ≥ go1.26.5.
- No third-party module advisories: `google.golang.org/grpc v1.82.0`, `google.golang.org/protobuf v1.36.11`, `golang.org/x/text v0.37.0` (indirect) — no reachable findings.

---

## 3. gosec SAST results (triaged)

Raw run: 29 issues over 39 files / 7,211 LOC. Scope exclusions applied per task: `opencode/`, `test/`, `tests/`, `tools/` findings are discarded where located there.

### 3.1 Kept as real (low severity) findings

1. **G115 — `internal/provider/connectors/amqp091/amqp091.go:424,426`** — `int64→int32` / `int→int32` truncation of the `x-retry-count` AMQP header in `updateRetryCountHeader`. The header value originates from message publishers (broker message metadata can be set by any client that can publish to the broker). A crafted `x-retry-count` > math.MaxInt32 wraps negative, which can defeat the retry/dead-letter counting logic (message retried instead of dead-lettered, or vice versa). Go memory safety is unaffected; impact is logic/integrity only. Already annotated `//nolint:gosec`. **Severity: Low.** Suggest clamping (`if v < 0 || v > math.MaxInt32 { reset to 0 }`).

2. **G115 — `internal/provider/connectors/amqp091/amqp091.go:1285`** — `uint(source.GetPrefetchCount())` where `PrefetchCount` is an `int32` from the gRPC `Source` proto supplied by arke clients. A negative value wraps to ~4 billion, making `BlockingLatch.max` effectively unbounded and disabling the intended consumer backpressure. Requires an authenticated gRPC client sending a malformed Source. **Severity: Low.** Suggest rejecting negative prefetch counts at request validation.

### 3.2 Discarded false positives / noise (with justification)

| Finding | Location | Verdict |
|---|---|---|
| G115 int→uint8 `DeliveryMode` | amqp091helpers.go:56 | FP — value is arke-internal (`pb` message field, expected 0–2); truncation harmless. |
| G115 int→int32 `limit` | internal/util/blocking_pool.go:30 | FP — internal constructor parameter, caller-controlled constants. |
| G404 math/rand | internal/util/util.go:104 (`SleepRandom`) | FP — used only for retry/splay jitter timing; no security decision depends on it. |
| G401/G505 SHA-1 | internal/util/util.go:8,30 (`SetClientIdentifier`) | FP — SHA-1 used as a non-cryptographic shortening hash of the client address to build a log/identifier string (truncated to 8 hex chars); not used for integrity, auth, or secrets. Comment in code already documents this. |
| G304 file inclusion | internal/util/cgroups.go:56,82 | FP — paths are package-level constants (`/sys/fs/cgroup/...` v1/v2 files) selected by detected cgroup version; no user input. |
| G402 InsecureSkipVerify | test/util/util.go:41 | Out of scope — test-only helper in excluded `test/` tree; never shipped. |
| G104 unhandled errors (13 hits) | server.go, amqp091.go, streamshim.go, file_logger.go, metrics.go, test/messagefunctions | Noise — all are `Close()`/`Send()`/`Shutdown()` in cleanup or best-effort paths; most already carry `//nolint:errcheck` with an explanatory comment. |

**Net SAST result: 2 low-severity hardening items, no exploitable vulnerabilities found by gosec.**

---

## 4. Targeted dependency pattern review

Manual review against the Go vulnerability database (via govulncheck, which is authoritative and current as of scan date) plus known-CVE knowledge:

| Dependency | Version in go.mod | Status |
|---|---|---|
| `github.com/soheilhy/cmux` | v0.1.5 | Latest upstream release; project is effectively unmaintained (last release 2021) but has **no known CVEs**. Known non-security issues: unmatched-connection handling quirks and the well-documented limitation that a cmux matcher misconfiguration can stall listeners. govulncheck: no findings. Consider the maintained fork `github.com/coder/cmux` or `github.com/ory/x/...` only as a hygiene note, not a security action. |
| `golang.org/x/text` | v0.38.0 | **Vulnerable: GO-2026-5970** (see §2.1). Fix: v0.39.0. Note the `api` submodule pins v0.37.0 indirectly (not reachable there). |
| `google.golang.org/grpc` | v1.82.0 | Current; all historical gRPC-Go advisories (CVE-2023-32731, CVE-2023-1428, CVE-2024-7246, GHSA-m425-mq94-257g) are fixed in far older versions than this. govulncheck: clean. |
| `google.golang.org/protobuf` | v1.36.11 | Current; no advisories. govulncheck: clean. |
| `github.com/rabbitmq/amqp091-go` | v1.11.0 | Current; no known CVEs. govulncheck: clean. |
| `github.com/rabbitmq/rabbitmq-stream-go-client` | v1.8.1 | Current; no known CVEs. govulncheck: clean. |
| `github.com/prometheus/client_golang` | v1.23.2 | Current; no advisories (older promhttp issues fixed long ago). govulncheck: clean. |
| `k8s.io/client-go` (+ api, apimachinery) | v0.35.4 | Current release line; no advisories in the Go vuln DB. govulncheck: clean. |
| `golang.org/x/net` | v0.55.0 (indirect) | One module-level advisory (GO-2026-5942, dnsmessage SVCB panic) present but **not called** by arke. Would be pulled up by any routine `go get -u`. |

*Knowledge-cutoff caveat: dependency-version opinions above are backed primarily by the live govulncheck run (authoritative, scan-date 2026-07-25). Version-recency characterizations beyond the vuln DB reflect training knowledge and should be re-verified at release time.*

## 5. Toolchain & go.mod observations

- **Installed toolchain:** `go1.26.0` — this is why govulncheck reports 18 stdlib findings; they are toolchain findings, not code findings. Build/release pipelines should use the latest 1.26.x patch (≥ 1.26.5 clears all current stdlib advisories).
- **go directive:** both go.mod files declare `go 1.25.0`; no `toolchain` directive — the build toolchain is unconstrained, which is fine as long as CI/release builders are kept patched.
- **replace directives (root go.mod):**
  - `github.com/gogo/protobuf v1.1.1 => github.com/gogo/protobuf v1.3.2` — deliberate and **good**: pins the transitive gogo/protobuf (pulled via k8s.io deps) to the version fixing CVE-2021-3121 (skippy PB overflow). Keep this replace until k8s.io fully drops gogo.
  - `github.com/sassoftware/arke/api => ./api` — local submodule replace; expected for the two-module layout. Not a risk, but means the api module is always the in-tree copy (intended).
- No unusual/exotic pins, no retracted versions, no `+incompatible` pins except `github.com/pierrec/lz4 v2.6.1+incompatible` (indirect via rabbitmq-stream-go-client; no known advisories).

## 6. Recommendations (prioritized)

1. **Bump `golang.org/x/text` to v0.39.0** in the root go.mod — clears the only reachable third-party advisory (GO-2026-5970).
2. **Ensure release binaries are built with Go ≥ 1.26.5** — clears all 18 stdlib advisories without code changes.
3. Optional hardening (Low): clamp `x-retry-count` header conversion (amqp091.go:424-426) and validate `PrefetchCount >= 0` on Source ingestion (amqp091.go:1285).
4. Hygiene: retain the gogo/protobuf replace; schedule a routine `go get -u` to lift indirect `golang.org/x/net` past v0.55.0 (clears the non-reachable GO-2026-5942).

---

## Appendix A — Raw govulncheck output, root module

Command: `/home/ds/go/bin/govulncheck ./...` (cwd /home/ds/code/arke), exit 0.

```text
=== Symbol Results ===

Vulnerability #1: GO-2026-5970
    Infinite loop on invalid input in golang.org/x/text
  More info: https://pkg.go.dev/vuln/GO-2026-5970
  Module: golang.org/x/text
    Found in: golang.org/x/text@v0.38.0
    Fixed in: golang.org/x/text@v0.39.0
    Example traces found:
      #1: internal/provider/connectors/amqp091/amqp091.go:839:28: amqp091.BrokerDetails.doManagementRequestWithoutMarshal calls http.Client.Do, which eventually calls norm.Form.Bytes
      #2: ... norm.Form.IsNormalString
      #3: ... norm.Form.QuickSpan
      #4: ... norm.Form.String

Vulnerability #2: GO-2026-5856   crypto/tls ECH privacy leak        found go1.26, fixed go1.26.5
Vulnerability #3: GO-2026-5039   net/textproto unescaped errors    found go1.26, fixed go1.26.4
Vulnerability #4: GO-2026-5038   mime WordDecoder quadratic        found go1.26, fixed go1.26.4
Vulnerability #5: GO-2026-5037   crypto/x509 hostname parsing      found go1.26, fixed go1.26.4
Vulnerability #6: GO-2026-4982   html/template meta URL XSS        found go1.26, fixed go1.26.3
Vulnerability #7: GO-2026-4980   html/template escaper bypass XSS  found go1.26, fixed go1.26.3
Vulnerability #8: GO-2026-4971   net NUL-byte panic (Windows)      found go1.26, fixed go1.26.3
Vulnerability #9: GO-2026-4947   crypto/x509 chain building work   found go1.26, fixed go1.26.2
Vulnerability #10: GO-2026-4946  crypto/x509 policy validation     found go1.26, fixed go1.26.2
Vulnerability #11: GO-2026-4918  net/http http2 SETTINGS loop      found go1.26, fixed go1.26.3
Vulnerability #12: GO-2026-4870  crypto/tls KeyUpdate DoS          found go1.26, fixed go1.26.2
Vulnerability #13: GO-2026-4866  crypto/x509 excludedSubtrees      found go1.26, fixed go1.26.2
Vulnerability #14: GO-2026-4865  html/template JsBraceDepth XSS    found go1.26, fixed go1.26.2
Vulnerability #15: GO-2026-4603  html/template meta URLs XSS       found go1.26, fixed go1.26.1
Vulnerability #16: GO-2026-4602  os FileInfo Root escape           found go1.26, fixed go1.26.1
Vulnerability #17: GO-2026-4601  net/url IPv6 literal parsing      found go1.26, fixed go1.26.1
Vulnerability #18: GO-2026-4600  crypto/x509 name-constraint panic found go1.26, fixed go1.26.1
Vulnerability #19: GO-2026-4599  crypto/x509 email constraints     found go1.26, fixed go1.26.1

Your code is affected by 19 vulnerabilities from 1 module and the Go standard library.
This scan also found 4 vulnerabilities in packages you import and 4
vulnerabilities in modules you require, but your code doesn't appear to call
these vulnerabilities.
```

Full unabridged trace output preserved at `/tmp/opencode/govuln-root.txt`.

Not-called findings (from `-show verbose`):
- Package-level: GO-2026-4981 (net CNAME crash), GO-2026-4976 (httputil ReverseProxy query params), GO-2026-4970 (os root escape via symlink), GO-2026-4864 (Root.Chmod TOCTOU, Linux).
- Module-level: GO-2026-5942 (golang.org/x/net/dns/dnsmessage SVCB panic), GO-2026-4986 / GO-2026-4977 (net/mail quadratic concat), GO-2026-4869 (archive/tar GNU sparse alloc).

## Appendix B — Raw govulncheck output, api module

Command: `/home/ds/go/bin/govulncheck ./...` (cwd /home/ds/code/arke/api), exit 0.

```text
=== Symbol Results ===
13 vulnerabilities, all standard library (traces via generated arke.pb.go):
  GO-2026-5856 crypto/tls    fixed go1.26.5
  GO-2026-5039 net/textproto fixed go1.26.4
  GO-2026-5037 crypto/x509   fixed go1.26.4
  GO-2026-4971 net (Windows) fixed go1.26.3
  GO-2026-4947 crypto/x509   fixed go1.26.2
  GO-2026-4946 crypto/x509   fixed go1.26.2
  GO-2026-4870 crypto/tls    fixed go1.26.2
  GO-2026-4866 crypto/x509   fixed go1.26.2
  GO-2026-4865 html/template fixed go1.26.2
  GO-2026-4602 os            fixed go1.26.1
  GO-2026-4601 net/url       fixed go1.26.1
  GO-2026-4600 crypto/x509   fixed go1.26.1
  GO-2026-4599 crypto/x509   fixed go1.26.1

Your code is affected by 13 vulnerabilities from the Go standard library.
This scan also found 10 vulnerabilities in packages you import and 4
vulnerabilities in modules you require, but your code doesn't appear to call
these vulnerabilities.
```

Full unabridged output preserved at `/tmp/opencode/govuln-api.txt`.

## Appendix C — Raw gosec output (root module, ANSI stripped, findings only)

Command: `/home/ds/go/bin/gosec -fmt=text ./...` (cwd /home/ds/code/arke), exit 0, 29 issues / 39 files / 7,211 LOC.

```text
G115 HIGH   internal/provider/connectors/amqp091/amqp091.go:424   integer overflow conversion int64 -> int32   [retryCount, //nolint:gosec]
G115 HIGH   internal/provider/connectors/amqp091/amqp091.go:426   integer overflow conversion int -> int32     [retryCount, //nolint:gosec]
G115 HIGH   internal/provider/connectors/amqp091/amqp091.go:1285  integer overflow conversion int32 -> uint    [PrefetchCount, //nolint:gosec]
G115 HIGH   internal/provider/connectors/amqp091/amqp091helpers.go:56  integer overflow conversion int -> uint8 [DeliveryMode, //nolint:gosec]
G115 HIGH   internal/util/blocking_pool.go:30                     integer overflow conversion int -> int32     [//nolint:gosec]
G404 HIGH   internal/util/util.go:104        weak RNG (math/rand) in SleepRandom                                [//nolint:gosec]
G402 HIGH   test/util/util.go:41             TLS InsecureSkipVerify=true  [test-only, excluded dir, //nolint:gosec]
G401 MEDIUM internal/util/util.go:30         weak crypto (sha1) client identifier hash                            [//nolint:gosec]
G505 MEDIUM internal/util/util.go:8          blocklisted import crypto/sha1                                       [//nolint:gosec]
G304 MEDIUM internal/util/cgroups.go:56      potential file inclusion via variable (cgroup mem limit path)
G304 MEDIUM internal/util/cgroups.go:82      potential file inclusion via variable (cgroup cpu quota path)
G104 LOW    test/messagefunctions/messagefunctions.go:156  errors unhandled (stream.CloseSend) [excluded dir]
G104 LOW    internal/util/file_logger.go:20,34,35            errors unhandled (Close in test logger cleanup)
G104 LOW    internal/server/server.go:416,424,571,841,861  errors unhandled (best-effort stream.Send) [//nolint:errcheck]
G104 LOW    internal/provider/connectors/amqp091/streamshim.go:129   pub.Close()
G104 LOW    internal/provider/connectors/amqp091/amqp091.go:1356,1396,1400,1535,1542,1885  Close()/connect() in cleanup/reconnect paths
G104 LOW    internal/metrics/prometheus/metrics.go:68,109  NewGlobal / Shutdown best-effort [//nolint:errcheck]

Summary: Gosec: dev, Files: 39, Lines: 7211, Nosec: 0, Issues: 29
```

Full unabridged output preserved at `/tmp/opencode/gosec-root.txt`.
