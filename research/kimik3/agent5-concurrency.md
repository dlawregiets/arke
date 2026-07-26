# Agent 5 — Concurrency, DoS & Memory-Safety Audit (arke)

**Scope:** `internal/util/{blocking_pool,blocking_latch,concurrentMap,safe_buffer}.go`,
`internal/provider/connectors/amqp091/*.go` (non-test), `internal/server/server.go`,
`internal/provider/provider.go`. Research-only; no production code modified.

**Dynamic checks performed:**
- `go vet ./internal/util/... ./internal/provider/... ./internal/server/...` — clean.
- `go test -race ./internal/util/` — pass (4.6s).
- `go test -race ./internal/provider/...` (incl. amqp091, 23.7s) — pass.
  Note: tests are mock-based; the races below involve broker-driven goroutines
  (connectionWatcher, connectionCleaner, stream-client callbacks) that mocks
  do not exercise concurrently, so `-race` green does not clear them.
- gRPC server (`pkg/arke/arke.go:62-100`): only prometheus + ratelimit
  interceptors are chained — **no panic-recovery interceptor**. Any panic in a
  handler goroutine (or any goroutine) terminates the process.

Severity scale: DREAD-inspired 1–10 (10 = trivial remote unauthenticated crash).

---

## HIGH

### H1 — BlockingPool: constructor failure permanently leaks pool capacity → all publishers hang
- **Location:** `internal/util/blocking_pool.go:49-58`; constructors at
  `internal/provider/connectors/amqp091/amqp091.go:488-495, 509-516`.
- **Bug:** `Get()` increments `p.count` via CAS *before* calling `p.New()`.
  `newPubChannel`/`newPubPCChannel` return `nil` when `bd.Connection.NewChannel`
  fails (broker down / connection mid-reconnect). The `nil` is returned to the
  caller, `count` is never rolled back, and `Put(nil)` is rejected
  (blocking_pool.go:79-82), so the phantom slot is never reclaimed. After at
  most `maxPubChannels` (10) failed publishes the pool believes it is full while
  holding **zero** live channels.
- **Trigger:** client calls `PublishOne` during a broker outage/reconnect
  window ≥ 10 times (per pool). Every subsequent `PublishOne` blocks forever in
  `Get()`'s `select { <-ctx.Done(); <-p.pool }` — the ctx is only cancelled on
  full `Disconnect`. Each hung call pins a gRPC handler goroutine + its memory.
- **Impact:** permanent publish-path DoS for the client connection until
  disconnect; goroutine/memory accumulation under repeated publish attempts.
- **Severity:** 7
- **PoC sketch:**
  ```go
  // kill broker (or block amqp port), keep client connected
  for i := 0; i < 12; i++ { client.PublishOne(ctx, msg) }   // 10 leak slots
  // restart broker
  client.PublishOne(ctx, msg) // hangs forever: pool "full" of phantoms
  ```

### H2 — Panic in stream consumer callback via attacker-controlled headers (no recover)
- **Location:** `internal/provider/connectors/amqp091/streamhelpers.go:91-97`
  (`fromStreamHeaders`: `sMap[key] = value.(string)` — unchecked type
  assertion); called from `handleMessages` at `amqp091.go:1294`, which runs
  inside the rabbitmq-stream-go-client's consumer goroutine. No `recover`
  anywhere on that path.
- **Trigger:** any publisher (compromised/3rd-party producer writing to a
  stream an arke client subscribes to) sends a message whose AMQP 1.0
  application-properties contain a non-string value (int, bool, timestamp…).
  First such message panics the handler goroutine.
- **Impact:** if the library does not recover handler panics (ha.ReliableConsumer
  invokes the handler directly), the whole arke process crashes — remote,
  unauthenticated-by-arke, single-message kill. Even if the library recovers,
  the consumer dies silently → message-loss / stalled subscription.
- **Severity:** 7
- **PoC sketch:**
  ```go
  m := amqp.NewMessage([]byte("x"))
  m.ApplicationProperties = map[string]interface{}{"tenant-id": 42} // non-string
  producer.Send(m) // arke consumer -> panic: interface conversion
  ```

### H3 — Gzip decompression bomb: unbounded `io.ReadAll` on broker-supplied data
- **Location:** `internal/provider/connectors/amqp091/compression.go:90-101`
  (`decompressBody` → `io.ReadAll(r)`, no limit); invoked from
  `amqp091.go:1302-1310` whenever a consumed stream message carries header
  `Transfer-Encoding: gzip` — headers are publisher-controlled.
- **Trigger:** a publisher sends a small (~KBs) gzip stream message that
  inflates to GBs, with the gzip header set. arke allocates the full
  decompressed body per message (`data = decompressedData`) before handing it
  to the client.
- **Impact:** memory exhaustion / OOM-kill of the arke pod with a handful of
  tiny messages. (`compressBody` on the publish side is fine — input already
  resident; the danger is asymmetric on consume.)
- **Severity:** 7
- **PoC sketch:**
  ```go
  var b bytes.Buffer; w := gzip.NewWriter(&b)
  w.Write(make([]byte, 4<<30)); w.Close()        // ~4GB zeros -> ~4MB gz
  m := amqp.NewMessage(b.Bytes())
  m.ApplicationProperties = map[string]interface{}{"Transfer-Encoding": "gzip"}
  producer.Send(m) // consumer pod RSS spikes ~4GB per message
  ```

### H4 — Unbounded in-flight buffering for queue subscriptions (slow-consumer memory DoS)
- **Location:** `amqp091.go:1210-1211` (`bd.activeMessages.Add(...)` then
  blocking `messageChannel <- message`), server-side channel
  `server.go:183` (`make(chan *pb.Message, 10)`), shim relay
  `amqp091shim.go:277-284` (`msgChan` cap 10 fed from `delChan`).
- **Bug:** `SetSourceDefaults` only enforces `PrefetchCount >= 1`
  (`server.go:634-639`); there is **no default upper bound**. If the client
  omits prefetch, `SetPrefetch` is never called → broker pushes at line rate.
  If the gRPC client stalls (TCP backpressure via `sender.Send`), the
  `messageChannel <- message` send blocks, `msgChan` (10) fills, and
  amqp091-go's internal delivery channel — which is **unbounded** — accumulates
  `amqp.Delivery` bodies in the arke process indefinitely. `activeMessages`
  also grows without bound for messages handed to the client but never acked.
- **Trigger:** high-rate publisher + consumer that stops reading/acking.
- **Impact:** heap growth proportional to attacker-controlled publish rate →
  OOM. Prefetch is the only brake and it's opt-in client config.
- **Severity:** 6
- **PoC sketch:** publish 1 MB messages at 5k/s to queue Q; arke client
  subscribes to Q without `PrefetchCount` and sleeps instead of reading its
  gRPC stream. Watch arke RSS climb ~5 GB in 20 min.

---

## MEDIUM

### M1 — Data race on `bd.lastPubSubEvent`
- **Location:** write `amqp091.go:631-633` (`updateLastPubSubEvent` — no
  lock/atomic; called from Publish/Subscribe/increment/decrementStreamCount on
  many goroutines); read `cleaner.go:36` (`time.Since(bd.lastPubSubEvent)`)
  from the `connectionCleaner` goroutine.
- **Impact:** genuine data race (torn `time.Time` read is possible — it's a
  3-word struct); wrong idle-disconnect decisions; `-race` failure in
  production. **Severity:** 5
- **PoC:** run server with `-race`, one client publishing in a loop while the
  30 s cleaner ticks → race report.

### M2 — Atomic counters read non-atomically
- **Location:** `cleaner.go:35-37` (`bd.ActiveStreams < 1`),
  `amqp091.go:2038-2040` (`int(conn.ActiveStreams)`, `int(conn.produced)`,
  `int(conn.consumed)`) — all are written only via `atomic.AddInt64`
  (`amqp091.go:635-643, 1212, 1349, 1639, 1687`) but read plainly.
- **Impact:** mixed atomic/plain access = data race; torn reads on 32-bit;
  Stats/cleaner decisions on garbage values. **Severity:** 4
- **Fix sketch:** `atomic.LoadInt64(&bd.ActiveStreams)` (or convert fields to
  `atomic.Int64`).

### M3 — `getStreamConnection` broken double-checked locking + unsynchronized connection fields
- **Location:** `amqp091.go:1573-1586` — `if bd.StreamConnection == nil`
  checked **outside** `bd.Lock()`, assigned inside without re-check; readers
  at `:1246, :1556, :1400` access `bd.StreamConnection` without any lock while
  this writes it. Same pattern for `bd.Connection`/`bd.ErrorChannel`, written
  in `connect()` under `bd.Lock()` (`:1982-1985`) but read lock-free in
  `queueSubscribe` (`:1027, :1046, :1103`), `Publish` (`:1418, :1422, :1429`),
  `declareExchange/Queue/Binding` (`StandbyChannel`), `connectionWatcher`
  (`:1882`), and `disconnectClientByIdentifier` (`:1395`).
- **Trigger:** two concurrent first-time stream subscribes/publishes → two
  `streamConnection`s created, one leaked (env goroutines/sockets inside the
  stream client); and every broker reconnect swaps `bd.Connection` under racing
  readers.
- **Impact:** data race (UB), leaked stream environments, use of torn/stale
  shim interface values. **Severity:** 5

### M4 — `connect()` swaps `activeMessages`/`known*` maps under lock; readers unlocked
- **Location:** `amqp091.go:1937-1940` (reassigns `bd.knownExchanges`,
  `bd.knownQueues`, `bd.knownBindings`, `bd.activeMessages` while holding
  `bd.Lock()`) vs lock-free readers in `Ack` (`:211`), `Nack` (`:263`),
  `Retry` (`:319`), `DeadLetter` (`:445`), `queueSubscribe` (`:1210`),
  stream `handleMessages` (`:1347`).
- **Impact:** data race on the map pointer; acks issued against the old map
  silently no-op ("No message with uuid") or, worse, a message re-delivered
  after reconnect is acked into a map the ack path no longer reads.
- **Severity:** 5

### M5 — BlockingLatch `uint` underflow on duplicate Decrement → backpressure defeat
- **Location:** `internal/util/blocking_latch.go:71-76` (`bl.count--` on
  `uint`, no zero guard). Decrement is reached via `stm.Ack`/`stm.Nack`
  closures (`amqp091.go:1328-1343`).
- **Trigger:** client sends two Ack RPCs for the same UUID. `server.go:337`
  spawns a goroutine per ack; both can pass `bd.activeMessages.Get(msgid)`
  before either `Delete` lands (TOCTOU at `amqp091.go:211→245`), so
  `latch.Decrement()` runs twice for one Increment. `count` wraps to
  `2^64-1`; subsequent `Increment()`s never block (`count < max` false... wait
  — wrapped count is *huge*, so `Increment` blocks forever instead;
  `WaitForEmpty` never returns). Either way the latch is permanently wedged:
  stream subscribe stalls, goroutine leaks.
- **Severity:** 5
- **PoC sketch:** subscribe to a stream (prefetch 10); on first message send
  two `Ack{Uuid}` frames back-to-back; all further deliveries stop.

### M6 — Unbounded goroutine spawn per client Ack/Nack
- **Location:** `server.go:336-369` — `go func() { ... prov.Ack/Nack/Retry/
  DeadLetter ... sender.Send(...) }()` for every ack frame, no semaphore, no
  rate limit.
- **Trigger:** malicious client streams ack frames at line rate. Each goroutine
  hits the broker (and `sender.Send` serializes on the stream mutex, so a slow
  gRPC client makes them pile up behind the lock).
- **Impact:** goroutine + memory exhaustion DoS; amplifies M5's race window.
- **Severity:** 5

### M7 — `PrefetchCount` has no upper bound (streams)
- **Location:** `amqp091.go:1285` (`util.NewBlockingLatch(ctx,
  uint(source.GetPrefetchCount()))`); `server.go:634-639` clamps only the lower
  bound.
- **Trigger:** client sets `PrefetchCount = 2^31-1` on a stream source → latch
  ceiling meaningless → unbounded in-flight `streamMessage` copies in
  `activeMessages` + client stream → memory exhaustion (variant of H4 with
  client-supplied multiplier).
- **Severity:** 5

### M8 — `provider.NewProvider`: per-call `providerOnce` defeats the singleton
- **Location:** `internal/provider/provider.go:83-96` — `var provOnce
  providerOnce` is a **local** variable, fresh on every call, so
  `provOnce.Do(...)` always executes the factory. Two concurrent
  `GetProvider("amqp091")` calls both construct providers; both
  `registeredProviders.Add(...)` (last wins), and `providerVault` is
  overwritten each time.
- **Impact:** transient duplicate provider instances → connections registered
  on instance A, lookups served by instance B → spurious "could not retrieve
  broker details" failures and orphaned connectionWatcher goroutines.
  `GetProvider` also ends with `prov.(Provider)` which panics if the map entry
  was never stored (nil prov + nil err path) → process crash (no recovery
  interceptor).
- **Severity:** 4
- **Fix sketch:** store `*providerOnce` per providerType and reuse it, or use a
  package-level `sync.Map` + `sync.Once`.

### M9 — Double-disconnect can block forever on `shutdownChan`
- **Location:** `amqp091.go:1390-1393` — `bd.clientDisconnect.Store(true)`
  then `bd.shutdownChan <- true` (cap 1). The watcher exits via
  `for !bd.clientDisconnect.Load()` **without** draining `shutdownChan`.
- **Trigger:** client `Disconnect` racing `connectionCleaner`'s idle reaper
  (`cleaner.go:39`) — both call `disconnectClientByIdentifier` (map Get
  precedes Delete in both). First send fills the buffer; the watcher never
  reads it; the second caller blocks on send indefinitely → goroutine pinned
  (its `recover` doesn't help; it's not a panic).
- **Severity:** 4
- **Fix sketch:** `select { case bd.shutdownChan <- true: default: }`.

### M10 — `streamSubscribe` ignores `NewConsumer` error → nil-interface panic
- **Location:** `amqp091.go:1352-1356` — `consumer, _ :=
  bd.StreamConnection.NewConsumer(...)`; on error `consumer` is nil and
  `<-ctx.Done(); consumer.Close()` panics (nil interface method call). Only
  saved from killing the process by `util.RecoverPanic()` in the server
  goroutine (`server.go:301`) — the subscription then dies silently without
  setting `*returnErr`, so the client sees a hang, not an error.
- **Severity:** 3

### M11 — `server.Publish`: data races on `msg`/`err`/`returnError`/`stopPublish`
- **Location:** `server.go:428-558` — the recv goroutine writes outer-scope
  `msg, err` (`:454`), `returnError`, `stopPublish` (`:457-463, 521-533`) with
  no synchronization; the outer loop reads `stopPublish` (`:558`) and
  `returnError` (`:565`). On the reconnect path (`continue`, `:550`) a **new**
  goroutine is spawned while the old one may still be inside its 30 s timer
  select — both write the same variables concurrently.
- **Impact:** data race; lost/spurious error propagation; premature or missed
  publish-loop exit. **Severity:** 4

### M12 — `updateRetryCountHeader` mutates a shared map; concurrent Retry → fatal map write
- **Location:** `amqp091.go:411-436` mutates `rm.Headers` where `rm` came from
  `bd.activeMessages` (shared across goroutines). Two concurrent `Retry` calls
  for the same msgid (M6's per-ack goroutines make this reachable) write the
  same map concurrently → `fatal error: concurrent map writes` — **fatal, not
  recoverable** by the `recover()` at `:354` (runtime fatal errors bypass
  recover). Process dies.
- **Trigger:** duplicate concurrent `Ack{Nack:true, RequeueDelay>0}` for one
  UUID. **Severity:** 5 (crash, but requires precise timing)

### M13 — Unchecked type assertions on management-API JSON → panics in handlers without recovery
- **Location:** `amqp091.go:916` (`binding["routing_key"].(string)`),
  `:925/:929` (`binding["properties_key"].(string)`), `:1797`
  (`consumersCountRaw.(float64)`). `SourceStats` (gRPC unary) has no recover
  and there is no recovery interceptor → panic = process crash. Reachability
  requires a hostile/compromised broker or management-API proxy returning
  malformed JSON shapes, hence medium-low.
- **Severity:** 4

### M14 — `streamMessage.Nack` closure dereferences `ctx.Consumer` without nil check
- **Location:** `amqp091.go:1340-1343` (`ctx.Consumer.GetStreamName()`,
  `ctx.Consumer.GetOffset()`) — the `Ack` closure checks `ctx.Consumer != nil`
  (`:1330`); `Nack` does not. Nack arriving after the consumer was closed
  (broker-side revoke / reconnect) → nil-pointer panic inside an ack goroutine
  (`server.go:337`) with no recover → process crash.
- **Severity:** 4

---

## LOW

- **L1 — int64→int truncation in Stats:** `amqp091.go:2038-2040`
  (`int(conn.ActiveStreams/produced/consumed)`), and int64→int32 in
  `updateRetryCountHeader` (`:424-426`, attacker-influenced header value) —
  wraps on 32-bit or values >2^31; mostly cosmetic (stats/telemetry skew, retry
  counter reset). Severity 2.
- **L2 — `time.After` in `connectionWatcher` loop** (`amqp091.go:1878`):
  allocates a 30 s timer per iteration forever; minor churn. Severity 1.
- **L3 — `BlockingPool.Put` "pool is full" path doesn't decrement `count`**
  (`blocking_pool.go:94-97`): only reachable via double-`Put` of one item;
  would leak capacity like H1. Latent API hazard. Severity 2.
- **L4 — Retry TTL arithmetic:** `amqp091.go:329`
  (`strconv.Itoa(int(delay) * 1000)`) — client-controlled `int32` delay; on
  32-bit builds the multiply overflows to a negative/huge `x-message-ttl`.
  64-bit builds are safe; declareQueue's `strconv.Atoi` of client
  `MessageTTL`/`Expires` options (`:746-756`) is likewise platform-dependent.
  Severity 2.
- **L5 — `connectionCleaner` is an uncancellable singleton**
  (`amqp091.go:133-135`, `context.Background()`): by design, but it also means
  one global reaper iterates all tenants' connections holding no locks while
  calling into `disconnectClientByIdentifier` (see M1/M9). Severity 2.
- **L6 — `Healthz.Check` concurrent `stream.Send`** (`server.go:841` inside
  recv goroutine vs `:861` main loop): gRPC permits one Send + one Recv
  concurrently, not two Sends → `SendMsg` errors under health-check+notify
  races. The `notifyHealth`/`MonitorHealthChan` close-vs-send panic was
  already documented by agent 3 — not duplicated here. Severity 2.

---

## Notes on things checked and found OK

- `concurrentMap.go` — the map itself is correctly RWMutex-guarded. The risk is
  only in the *values* (mutable `*BrokerDetails`, shared `amqp091Message`
  headers) — covered in M3/M4/M12.
- `safe_buffer.go` — mutex-guarded ring; fixed size; used only by metrics with
  constant size. Fine.
- `blocking_latch.go` `WaitForEmpty`/`Increment` ctx handling — `AfterFunc` +
  `Broadcast` pattern is sound (cond re-checks `ctx.Err()` under lock).
  `WaitForEmpty` is currently unused in production code.
- `amqp091Connection.NotifyClose` / `channelNotifyCloseLoop` relay goroutines
  (`amqp091shim.go:123-151, 325-392`) — bounded lifetime, have recover, and
  exit via sentinel sends from Subscribe/Publish defers. OK.
- `Consume` relay goroutine (`amqp091shim.go:279-283`) — exits when `delChan`
  closes; contributes to H4 backpressure but does not itself leak.
- `server.Consume` defer order — `loopCancel()` runs before
  `close(messageChannel)`, and the provider goroutines carry
  `util.RecoverPanic()`, so the theoretical send-on-closed race at
  `amqp091.go:1211/1348` degrades to a recovered panic + lost error rather
  than a crash. Still worth restructuring (select send on `ctx.Done()`).
- Lock ordering in the shim (`standbyLock` → `channelLock` → `ac.channelLock`)
  is consistent; no inversion found.

## Top remediation priorities

1. Roll back `count` (or retry-create) when `BlockingPool.New()` returns nil
   (H1); add a `Get` timeout/context.
2. Make `fromStreamHeaders` type-safe (`fmt.Sprintf("%v", v)` like the queue
   path at `amqp091.go:1180-1183`) (H2); add `recover` in `handleMessages`.
3. Cap decompressed size (`io.LimitReader`) in `decompressBody` (H3).
4. Enforce a default + max `PrefetchCount` server-side (H4/M7).
5. Use `atomic.Int64` for `ActiveStreams/consumed/produced`, mutex/atomic for
   `lastPubSubEvent` (M1/M2); guard `Connection`/`StreamConnection` access or
   read once into a local under lock (M3/M4).
6. Bound ack goroutines (errgroup with limit) and make Ack idempotent under
   concurrency (single-flight per UUID) (M5/M6/M12).
