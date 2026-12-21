# Broker Entity Catalog Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Capture per-test RabbitMQ entity catalogs for the amqp091 provider, merge them into committed JSON, and check for drift.

**Architecture:** A new shared package `tests/integration/catalog` holds the RabbitMQ management API client, JSON model, name normalization, merge and diff. A runner CLI (`tests/integration/cmd/catalog`) resets RabbitMQ, runs the precompiled integration test binary one top-level test per process, and merges or compares the observed files. Inside the test binary, `connect()` gains a gRPC unary interceptor that snapshots the broker before `Disconnect`, and a `TestMain` takes the post-close snapshot when `ARKE_CATALOG_OUT` is set.

**Tech Stack:** Go 1.26 (stdlib only), RabbitMQ management HTTP API, existing `google.golang.org/grpc` client in the integration test module.

**Spec:** `doc/design/broker-catalog.md`

## Global Constraints

- No new Go dependencies. Use the standard library.
- Do not modify existing test bodies or the failover suite; only `connection_helpers_test.go` changes, to install the interceptor.
- Catalog behavior is opt-in through `ARKE_CATALOG_OUT`; normal test runs are unchanged (no reset, no snapshots, no files).
- Catalog path: `tests/integration/catalog/rabbitmq/<provider>/<TestName>.json`. Provider from `ARKE_CATALOG_PROVIDER`, default `amqp091`.
- Vhost is always `/` (encoded `%2F`). Admin credentials come from `ARKE_BROKER_HOSTNAME`, `ARKE_BROKER_ADMIN_PORT`, `ARKE_BROKER_USERNAME`, `ARKE_BROKER_PASSWORD` with defaults `localhost`, `15672`, `guest`, `guest`.
- Built-in exchanges (`""` and `amq.*`) are never deleted and never stored as entities; bindings attached to them are stored on the destination entity; implicit bindings with `source == ""` are dropped.
- All new files live under `tests/integration/` except the Makefile targets.
- Go gates for the tests module run from `tests/integration`: `gofmt -l`, `go vet`, `go test -race`, `go build`/`go test -c`.

## Review Focus

- Reset with a broker that has leftover policies, queues, streams and connections: all go, built-in exchanges stay, second reset is a no-op.
- Bindings on built-in exchanges stay on the destination entity while default-exchange bindings are dropped.
- Management API returns null/missing arguments: output must use `{}` and be byte-stable across writes.
- A skipped or failed test must not create or merge a catalog file; check fails on missing file, drift, or orphan file.
- Two capture runs with different random suffixes merge into one entity without churn, and a field conflict keeps the committed value and refuses to write.

---

### Task 1: Catalog model, JSON IO, normalization

**Files:**
- Create: `tests/integration/catalog/model.go`
- Create: `tests/integration/catalog/normalize.go`
- Test: `tests/integration/catalog/model_test.go`
- Test: `tests/integration/catalog/normalize_test.go`

**Interfaces:**
- Consumes: nothing.
- Produces:
  - `const SchemaVersion = 1`
  - `type Catalog struct { SchemaVersion int `json:"schema_version"`; Broker string `json:"broker"`; Provider string `json:"provider"`; Test string `json:"test"`; Entities []Entity `json:"entities"` }`
  - `type Entity struct { Kind string `json:"kind"`; Name string `json:"name"`; Type string `json:"type"`; Durable bool `json:"durable"`; AutoDelete bool `json:"auto_delete"`; Exclusive *bool `json:"exclusive,omitempty"`; Internal *bool `json:"internal,omitempty"`; Arguments map[string]any `json:"arguments"`; Bindings []Binding `json:"bindings"`; Phases []string `json:"phases"`; Observations int `json:"observations"`; ExampleName string `json:"example_name"` }`
  - `type Binding struct { Source string `json:"source"`; DestinationType string `json:"destination_type"`; RoutingKey string `json:"routing_key"`; Arguments map[string]any `json:"arguments"` }`
  - `func ReadFile(path string) (*Catalog, error)`
  - `func WriteFile(path string, c *Catalog) error` (sorts entities and bindings, replaces nil Arguments with `{}` and nil Bindings/Entities with `[]`, writes 2-space indented JSON plus trailing newline, mode 0644)
  - `func Normalize(s string) string`
  - `func NormalizeValue(v any) any` (recursive over `string`, `map[string]any`, `[]any`)

- [ ] **Step 1: Write failing normalization tests** in `tests/integration/catalog/normalize_test.go`

```go
func TestNormalize(t *testing.T) {
    tests := []struct{ in, want string }{
        {"sas.test.proxy.TPSCR.4f1c2e7a-1b2c-4d5e-8f90-0123456789ab", "sas.test.proxy.TPSCR.<uuid>"},
        {"amq.gen-JzTY20BRgKO-HjmUJj0wLg", "amq.gen-<random>"},
        {"sas.test.proxy.TPMCME.Consumer.1767225600", "sas.test.proxy.TPMCME.Consumer.<timestamp>"},
        {"plain.queue.name", "plain.queue.name"},
    }
    for _, tt := range tests { t.Run(tt.in, func(t *testing.T) { if got := Normalize(tt.in); got != tt.want { t.Fatalf("got %q want %q", got, tt.want) } }) }
}

func TestNormalizeValue(t *testing.T) {
    in := map[string]any{"x-dead-letter-routing-key": "sas.test.4f1c2e7a-1b2c-4d5e-8f90-0123456789ab", "n": float64(3), "list": []any{"amq.gen-abcdefghijklmnopqrstuv"}}
    got := NormalizeValue(in).(map[string]any)
    if got["x-dead-letter-routing-key"] != "sas.test.<uuid>" || got["n"] != float64(3) { t.Fatalf("bad map: %#v", got) }
    if got["list"].([]any)[0] != "amq.gen-<random>" { t.Fatalf("bad list: %#v", got) }
}
```

- [ ] **Step 2: Run tests and see them fail** — `cd tests/integration && go test ./catalog/ -run TestNormalize -v` fails to compile (no `Normalize`).

- [ ] **Step 3: Implement model.go and normalize.go**

Rules, applied in this order:
1. `amq\.gen-[A-Za-z0-9_-]+` → `amq.gen-<random>`
2. `[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}` → `<uuid>`
3. `\b1[0-9]{9}\b` → `<timestamp>`

`NormalizeValue` recurses into `map[string]any` values, `[]any`, and strings; returns other values unchanged. `WriteFile` sorts entities by `Kind` then `Name`, sort bindings by `Source`, `DestinationType`, `RoutingKey`, then canonical JSON of `Arguments` (json.Marshal gives sorted keys), sorts `Phases` with `open` before `closed`, fills nil maps/slices, and writes `json.MarshalIndent(..., "", "  ")` + `"\n"`.

- [ ] **Step 4: Write failing IO test** in `tests/integration/catalog/model_test.go`

```go
func TestWriteReadFileDeterministic(t *testing.T) {
    c := &Catalog{SchemaVersion: SchemaVersion, Broker: "rabbitmq", Provider: "amqp091", Test: "T",
        Entities: []Entity{
            {Kind: "queue", Name: "b", Type: "classic", Bindings: []Binding{{Source: "amq.topic", DestinationType: "queue", RoutingKey: "r"}, {Source: "amq.topic", DestinationType: "queue", RoutingKey: "a"}}},
            {Kind: "exchange", Name: "a", Type: "topic"},
        }}
    p := filepath.Join(t.TempDir(), "T.json")
    if err := WriteFile(p, c); err != nil { t.Fatal(err) }
    first, _ := os.ReadFile(p)
    got, err := ReadFile(p)
    if err != nil { t.Fatal(err) }
    if got.Entities[0].Kind != "exchange" || got.Entities[1].Kind != "queue" { t.Fatalf("not sorted: %#v", got.Entities) }
    if got.Entities[1].Bindings[0].RoutingKey != "a" { t.Fatalf("bindings not sorted") }
    if !strings.Contains(string(first), `"arguments": {}`) { t.Fatalf("nil arguments not normalized: %s", first) }
    if err := WriteFile(p, got); err != nil { t.Fatal(err) }
    second, _ := os.ReadFile(p)
    if string(first) != string(second) { t.Fatalf("write not stable") }
}
```

- [ ] **Step 5: Run tests, fix, then commit**

Run: `cd tests/integration && go test -race ./catalog/ -v`
Expected: PASS.

```bash
git add tests/integration/catalog/model.go tests/integration/catalog/normalize.go tests/integration/catalog/model_test.go tests/integration/catalog/normalize_test.go
git commit -m "feat(catalog): add catalog model, JSON IO and name normalization"
```

---

### Task 2: RabbitMQ admin client — reset and connections

**Files:**
- Create: `tests/integration/catalog/rabbitmq.go`
- Test: `tests/integration/catalog/rabbitmq_test.go`

**Interfaces:**
- Consumes: Task 1 types not needed here.
- Produces:
  - `type RabbitClient struct` (unexported fields: `baseURL, username, password string; hc *http.Client`)
  - `func NewRabbitClient(baseURL, username, password string) *RabbitClient` (5s timeout `http.Client`)
  - `func NewRabbitClientFromEnv() *RabbitClient`
  - `func (c *RabbitClient) Reset(ctx context.Context) error`
  - `func (c *RabbitClient) CloseConnections(ctx context.Context) error`

- [ ] **Step 1: Write failing fake-API tests** in `tests/integration/catalog/rabbitmq_test.go`

Use an `httptest.Server` fake that stores `queues`, `streams`, `policies`, `exchanges` (including `amq.topic`, `amq.direct`) and `connections` maps, serves the GET list endpoints and handles DELETEs on `/api/queues/%2F/<name>`, `/api/exchanges/%2F/<name>`, `/api/policies/%2F/<name>`, `/api/connections/<name>`. Check BasicAuth is `guest:guest` when built via `NewRabbitClient(server.URL, "guest", "guest")`.

```go
func TestResetDeletesEverythingExceptBuiltinExchanges(t *testing.T) {
    fake := newFakeRabbit(t)
    fake.addQueue("q1"); fake.addQueue("s1.stream"); fake.addExchange("ex1"); fake.addPolicy("p1"); fake.addConnection("conn1")
    c := NewRabbitClient(fake.server.URL, "guest", "guest")
    if err := c.Reset(context.Background()); err != nil { t.Fatal(err) }
    if len(fake.queues) != 0 || len(fake.policies) != 0 || len(fake.connections) != 0 { t.Fatalf("reset left state: %#v", fake) }
    if _, ok := fake.exchanges["ex1"]; ok { t.Fatalf("user exchange not deleted") }
    for _, builtin := range []string{"", "amq.topic", "amq.direct"} { if _, ok := fake.exchanges[builtin]; !ok { t.Fatalf("builtin %q deleted", builtin) } }
    if err := c.Reset(context.Background()); err != nil { t.Fatalf("second reset: %v", err) }
}
```

Also test `Reset` fails when the fake keeps returning a queue after DELETE (fake flag `stickyQueue` → error contains queue name).

- [ ] **Step 2: Run tests and see them fail** — `cd tests/integration && go test ./catalog/ -run TestReset -v`.

- [ ] **Step 3: Implement `rabbitmq.go`**

- `request(ctx, method, path string, out any) error`: `http.NewRequestWithContext`, `SetBasicAuth`, JSON decode `out` when non-nil, status < 300 succeeds, error text includes method, path, status and response body.
- `delete(ctx, path string) error`: calls `request`, treats 404 as success.
- Vhost prefix constant `vhost = "%2F"`.
- `CloseConnections`: GET `/api/connections` → `[]struct{ Name string }`; DELETE `/api/connections/<url.PathEscape(name)>` for each.
- `Reset`: CloseConnections; GET+DELETE all policies `/api/policies/%2F`; all queues `/api/queues/%2F`; all exchanges `/api/exchanges/%2F` except name `""` or prefix `amq.`; then GET policies, queues, exchanges again and return an error naming leftovers (queues, policies, non-builtin exchanges).
- `NewRabbitClientFromEnv`: env defaults `ARKE_BROKER_HOSTNAME=localhost`, `ARKE_BROKER_ADMIN_PORT=15672`, `ARKE_BROKER_USERNAME=guest`, `ARKE_BROKER_PASSWORD=guest`; base URL `http://<host>:<port>`.

- [ ] **Step 4: Run tests verify pass**

Run: `cd tests/integration && go test -race ./catalog/ -run 'TestReset|TestCloseConnections' -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add tests/integration/catalog/rabbitmq.go tests/integration/catalog/rabbitmq_test.go
git commit -m "feat(catalog): add RabbitMQ admin client reset and connection cleanup"
```

---

### Task 3: RabbitMQ snapshot

**Files:**
- Modify: `tests/integration/catalog/rabbitmq.go` (add `Snapshot`)
- Modify: `tests/integration/catalog/rabbitmq_test.go` (extend fake with queue/exchange/binding fixtures)

**Interfaces:**
- Consumes: Task 1 `Entity`, `Binding`, `Normalize`, `NormalizeValue`; Task 2 `RabbitClient.request`.
- Produces: `func (c *RabbitClient) Snapshot(ctx context.Context) ([]Entity, error)` returning normalized, sorted entities with `ExampleName` set to the raw name, `Arguments` non-nil, `Bindings` non-nil, `Phases` nil, `Observations` 0.

- [ ] **Step 1: Write failing snapshot test**

Fake serves:
- `/api/queues/%2F`: two queues `q.<uuid>` (type `classic`, durable false, exclusive true, arguments `{"x-queue-type":"classic"}`), `sas.stream` (type `stream`, arguments `{"x-max-age":"1h"}`), plus volatile fields (`messages`, `node`, `state`) that must be ignored.
- `/api/exchanges/%2F`: built-in `amq.topic`, built-in `""`, user exchange `sastest.topic.<uuid>` (type topic, durable true, internal false).
- `/api/bindings/%2F`: binding `amq.topic` → queue `q.<uuid>` routing key `sas.test.<uuid>` args `{}`; implicit binding `""` → queue `q.<uuid>` routing key `q.<uuid>`; binding to missing destination (dropped).

```go
func TestSnapshotNormalizesAndFilters(t *testing.T) {
    fake := newFakeRabbit(t)
    fake.queues = map[string]map[string]any{
        "q.4f1c2e7a-1b2c-4d5e-8f90-0123456789ab": {"type": "classic", "durable": false, "auto_delete": false, "exclusive": true, "arguments": map[string]any{"x-queue-type": "classic"}, "messages": 7, "node": "rabbit@x", "state": "running"},
        "sas.stream": {"type": "stream", "durable": true, "auto_delete": false, "exclusive": false, "arguments": map[string]any{"x-max-age": "1h"}},
    }
    fake.exchanges = map[string]map[string]any{
        "amq.topic": {"type": "topic", "durable": true}, "": {"type": "direct", "durable": true},
        "sastest.topic.4f1c2e7a-1b2c-4d5e-8f90-0123456789ab": {"type": "topic", "durable": true, "internal": false, "arguments": map[string]any{}},
    }
    fake.bindings = []map[string]any{
        {"source": "amq.topic", "destination": "q.4f1c2e7a-1b2c-4d5e-8f90-0123456789ab", "destination_type": "queue", "routing_key": "sas.test.4f1c2e7a-1b2c-4d5e-8f90-0123456789ab", "arguments": map[string]any{}},
        {"source": "", "destination": "q.4f1c2e7a-1b2c-4d5e-8f90-0123456789ab", "destination_type": "queue", "routing_key": "q.4f1c2e7a-1b2c-4d5e-8f90-0123456789ab"},
        {"source": "amq.topic", "destination": "missing", "destination_type": "queue", "routing_key": "x"},
    }
    c := NewRabbitClient(fake.server.URL, "guest", "guest")
    got, err := c.Snapshot(context.Background())
    if err != nil { t.Fatal(err) }
    if len(got) != 3 { t.Fatalf("want 3 entities, got %#v", got) }
    if got[0].Kind != "exchange" || got[0].Name != "sastest.topic.<uuid>" || got[0].Internal == nil || *got[0].Internal { t.Fatalf("bad exchange: %#v", got[0]) }
    if got[1].Name != "q.<uuid>" || got[1].Exclusive == nil || !*got[1].Exclusive || len(got[1].Bindings) != 1 { t.Fatalf("bad queue: %#v", got[1]) }
    if got[1].Bindings[0].Source != "amq.topic" || got[1].Bindings[0].RoutingKey != "sas.test.<uuid>" || got[1].Bindings[0].Arguments == nil { t.Fatalf("bad binding: %#v", got[1].Bindings[0]) }
    if got[2].Name != "sas.stream" || got[2].Type != "stream" || got[2].Arguments["x-max-age"] != "1h" || got[2].ExampleName != "sas.stream" { t.Fatalf("bad stream: %#v", got[2]) }
    again, err := c.Snapshot(context.Background())
    if err != nil { t.Fatal(err) }
    if !reflect.DeepEqual(got, again) { t.Fatalf("snapshot not stable") }
}
```

- [ ] **Step 2: Run test and see it fail** (no `Snapshot`).

- [ ] **Step 3: Implement `Snapshot`**

GET `/api/queues/%2F`, `/api/exchanges/%2F`, `/api/bindings/%2F` into raw structs:
- queue: `Name, Type string; Durable, AutoDelete, Exclusive bool; Arguments map[string]any` (`type` empty defaults to `classic`).
- exchange: `Name, Type string; Durable, AutoDelete, Internal bool; Arguments map[string]any`.
- binding: `Source, Destination, DestinationType, RoutingKey string; Arguments map[string]any`.

Mapping:
- Queue entity: `Kind: "queue"`, `Name: Normalize(raw.Name)`, `Type`, booleans, `Exclusive: ptr(raw.Exclusive)`, `Arguments: NormalizeValue(args)` (nil → `map[string]any{}`), `ExampleName: raw.Name`, `Bindings: []Binding{}`.
- Exchange entity: skip `raw.Name == ""` or `strings.HasPrefix(raw.Name, "amq.")`; `Kind: "exchange"`, `Internal: ptr(raw.Internal)`.
- Bindings: skip `Source == ""`; look up destination entity by raw `Destination` and `DestinationType` (`queue`/`exchange`); if not found skip; append `Binding{Source: Normalize(b.Source), DestinationType: b.DestinationType, RoutingKey: Normalize(b.RoutingKey), Arguments: NormalizeValue(b.Arguments)}` (nil → `{}`).
- Sort entities by `Kind` then `Name`; sort each entity's bindings by `Source`, `DestinationType`, `RoutingKey`, canonical JSON of `Arguments`.

- [ ] **Step 4: Run snapshot + earlier tests, then commit**

Run: `cd tests/integration && go test -race ./catalog/ -v`
Expected: PASS.

```bash
git add tests/integration/catalog/rabbitmq.go tests/integration/catalog/rabbitmq_test.go
git commit -m "feat(catalog): snapshot queues, streams, exchanges and bindings"
```

---

### Task 4: Union, observed assembly, merge, merge-to-file

**Files:**
- Create: `tests/integration/catalog/merge.go`
- Test: `tests/integration/catalog/merge_test.go`

**Interfaces:**
- Consumes: Task 1 types and `ReadFile`/`WriteFile`; `Phases` order `open` then `closed`.
- Produces:
  - `func Union(a, b []Entity) []Entity` — union by `Kind` + `Name`; keeps scalar fields and `ExampleName` from `a` when present; unions bindings; drops nil duplicates; sorted output.
  - `func Observed(test, broker, provider string, open, closed []Entity) *Catalog` — entities are the union of open and closed; `Phases` is `["open"]`, `["closed"]`, or `["open","closed"]`; `Observations: 1`; `SchemaVersion: SchemaVersion`; fields from the open copy when in both.
  - `func Merge(committed, observed *Catalog) (*Catalog, []string)` — union-only. `nil` committed returns a copy of observed. Existing entity keeps its scalar fields and `ExampleName`; bindings unioned; phases unioned; `Observations += observed.Observations`. Scalar mismatch (everything except `Phases`, `Observations`, `ExampleName`, `Bindings`) keeps the committed value and appends a message like `entity queue/q1: durable differs (committed false, observed true)`. Missing entities never removed. Result sorted.
  - `func MergeFile(path string, observed *Catalog) (action string, conflicts []string, err error)` — reads existing file if present (`os.IsNotExist` → nil), calls `Merge`; on conflicts returns `action == ""` without writing; on success creates parent dir, writes, returns `"created"` or `"updated"`.

- [ ] **Step 1: Write failing tests** in `merge_test.go`

```go
func TestObservedPhases(t *testing.T) {
    ex := &Entity{Kind: "exchange", Name: "ex", Type: "topic"}
    q1 := Entity{Kind: "queue", Name: "q1", Type: "classic"}
    q2 := Entity{Kind: "queue", Name: "q2", Type: "classic"}
    got := Observed("T", "rabbitmq", "amqp091", []Entity{q1, *ex}, []Entity{q1, q2})
    // q1 phases open,closed; q2 closed; ex open; Observations all 1; sorted kind+name
}

func TestMergeIsUnionAndCounts(t *testing.T) {
    committed := &Catalog{SchemaVersion: 1, Broker: "rabbitmq", Provider: "amqp091", Test: "T", Entities: []Entity{
        {Kind: "queue", Name: "q1", Type: "classic", Arguments: map[string]any{}, Bindings: []Binding{{Source: "amq.topic", DestinationType: "queue", RoutingKey: "r"}}, Phases: []string{"open"}, Observations: 2, ExampleName: "q1.old"},
        {Kind: "queue", Name: "gone", Type: "classic", Arguments: map[string]any{}, Bindings: []Binding{}, Phases: []string{"open"}, Observations: 1},
    }}
    observed := &Catalog{SchemaVersion: 1, Broker: "rabbitmq", Provider: "amqp091", Test: "T", Entities: []Entity{
        {Kind: "queue", Name: "q1", Type: "classic", Arguments: map[string]any{}, Bindings: []Binding{{Source: "amq.topic", DestinationType: "queue", RoutingKey: "r2"}}, Phases: []string{"open", "closed"}, Observations: 1, ExampleName: "q1.new"},
    }}
    merged, conflicts := Merge(committed, observed)
    // no conflicts; q1 observations 3, example_name q1.old, phases open,closed, 2 bindings; "gone" retained
}

func TestMergeConflictKeepsCommitted(t *testing.T) {
    // same entity but durable false committed vs true observed -> 1 conflict mentioning "queue/q1" and "durable"; merged keeps false
}

func TestMergeFileConflictDoesNotWrite(t *testing.T) {
    // write base file with q1 durable false; MergeFile with durable true -> conflicts non-empty, action "", file unchanged on disk
    // then non-conflicting observation -> action "updated", observations incremented
}
```

- [ ] **Step 2: Run tests, see fail** — `cd tests/integration && go test ./catalog/ -run 'TestObserved|TestMerge' -v`.

- [ ] **Step 3: Implement `merge.go`**

Entity key helper `kind + "\x00" + name`. Binding key `Source + "\x00" + DestinationType + "\x00" + RoutingKey + "\x00" + canonicalJSON(Arguments)`. Scalar comparison via `canonicalJSON` of a struct containing `Type, Durable, AutoDelete, Exclusive, Internal, Arguments` (name/kind known equal). Conflict messages name the field(s) that differ; produce one message per differing field or one combined message — tests only assert it contains entity kind/name and field name.

- [ ] **Step 4: Run all catalog tests, then commit**

Run: `cd tests/integration && go test -race ./catalog/ -v`
Expected: PASS.

```bash
git add tests/integration/catalog/merge.go tests/integration/catalog/merge_test.go
git commit -m "feat(catalog): merge and assemble per-test catalog observations"
```

---

### Task 5: Catalog diff

**Files:**
- Create: `tests/integration/catalog/diff.go`
- Test: `tests/integration/catalog/diff_test.go`

**Interfaces:**
- Consumes: Task 1 types.
- Produces: `func Diff(base, other *Catalog) []string` — returns sorted human-readable differences; ignores `Observations`, `ExampleName`, and top-level metadata (`Broker`, `Provider`, `Test`). Output lines used by both check and diff:
  - `entity <kind>/<name>: added`
  - `entity <kind>/<name>: removed`
  - `entity <kind>/<name>: <field> changed: <base> -> <other>` (fields: `type`, `durable`, `auto_delete`, `exclusive`, `internal`, `arguments`)
  - `entity <kind>/<name>: phases changed: [<base>] -> [<other>]`
  - `entity <kind>/<name>: binding added: <source> <routing_key>`
  - `entity <kind>/<name>: binding removed: <source> <routing_key>`

- [ ] **Step 1: Write failing tests** in `diff_test.go`

```go
func TestDiff(t *testing.T) {
    q := func(name string, durable bool, obs int, example string, rks ...string) Entity {
        e := Entity{Kind: "queue", Name: name, Type: "classic", Durable: durable, Arguments: map[string]any{}, Phases: []string{"open"}, Observations: obs, ExampleName: example}
        for _, rk := range rks { e.Bindings = append(e.Bindings, Binding{Source: "amq.topic", DestinationType: "queue", RoutingKey: rk, Arguments: map[string]any{}}) }
        return e
    }
    base := &Catalog{Test: "T", Entities: []Entity{q("a", false, 2, "a.raw", "r1"), q("b", false, 1, "b")}}
    if d := Diff(base, base); len(d) != 0 { t.Fatalf("identical: %v", d) }
    sameShape := &Catalog{Test: "T", Entities: []Entity{q("a", false, 9, "a.other", "r1"), q("b", false, 1, "b")}}
    if d := Diff(base, sameShape); len(d) != 0 { t.Fatalf("volatile fields compared: %v", d) }
    changed := &Catalog{Test: "T", Entities: []Entity{q("a", true, 2, "a.raw", "r2"), q("c", false, 1, "c")}}
    got := Diff(base, changed)
    // want 4 lines: a durable changed, a binding removed r1, a binding added r2, b removed, c added (5 lines actually); assert exact sorted slice
}
```

- [ ] **Step 2: Run tests see fail** — `cd tests/integration && go test ./catalog/ -run TestDiff -v`.

- [ ] **Step 3: Implement `Diff`**

For each key in union of entities: missing side emits added/removed. For common entities compare fields and bindings by key. Sort result lines (`slices.Sort`).

- [ ] **Step 4: Run tests, commit**

Run: `cd tests/integration && go test -race ./catalog/ -v`
Expected: PASS.

```bash
git add tests/integration/catalog/diff.go tests/integration/catalog/diff_test.go
git commit -m "feat(catalog): add catalog diff"
```

---

### Task 6: Test binary hooks (TestMain and Disconnect interceptor)

**Files:**
- Create: `tests/integration/catalog/hooks.go`
- Create: `tests/integration/catalog_test.go` (build tag `integration || queue || stream`)
- Modify: `tests/integration/connection_helpers_test.go`
- Test: `tests/integration/catalog/hooks_test.go`

**Interfaces:**
- Consumes: Tasks 1–4; `pb.Producer_Disconnect_FullMethodName`, `pb.Consumer_Disconnect_FullMethodName` from `github.com/sassoftware/arke/api`.
- Produces:
  - `func IsDisconnectMethod(method string) bool` in package `catalog` (true for the two full method names).
  - Test-binary env contract: `ARKE_CATALOG_OUT` (file path), `ARKE_CATALOG_TEST`, `ARKE_CATALOG_PROVIDER`, `ARKE_CATALOG_MODE` (`capture` or `check`, used only
    by the runner).

- [ ] **Step 1: Write failing test** for `IsDisconnectMethod` in `hooks_test.go`:

```go
func TestIsDisconnectMethod(t *testing.T) {
    if !IsDisconnectMethod("/arke.Producer/Disconnect") || !IsDisconnectMethod("/arke.Consumer/Disconnect") { t.Fatal("expected disconnect methods") }
    if IsDisconnectMethod("/arke.Producer/PublishOne") || IsDisconnectMethod("") { t.Fatal("unexpected match") }
}
```

- [ ] **Step 2: Run it, see fail; implement `hooks.go`; rerun pass.**

- [ ] **Step 3: Add `tests/integration/catalog_test.go`**

Build tag: `//go:build integration || queue || stream`. Behavior:

- `func TestMain(m *testing.M)`: if `os.Getenv("ARKE_CATALOG_OUT") == ""` call `os.Exit(m.Run())`. Otherwise:
  - create `client := catalog.NewRabbitClientFromEnv()`, store globally, set `catalogEnabled = true`;
  - `code := m.Run()`;
  - call `finishCatalog(client)`; on error print to stderr and set `code = 1`;
  - `os.Exit(code)`.
- `finishCatalog(client *catalog.RabbitClient) error` with a 30s timeout context:
  - if no open snapshot was captured during the test, take one now (`client.Snapshot`);
  - `client.CloseConnections(ctx)`;
  - `closed := stableSnapshot(ctx, client)`: poll `Snapshot` every 200ms until two consecutive snapshots are `reflect.DeepEqual` or 5s pass; return the last one (no error on timeout);
  - build `catalog.Observed(os.Getenv("ARKE_CATALOG_TEST"), "rabbitmq", os.Getenv("ARKE_CATALOG_PROVIDER"), open, closed)`;
  - `catalog.WriteFile(os.Getenv("ARKE_CATALOG_OUT"), observed)`.
- `func catalogUnaryInterceptor(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error`: when `catalogEnabled && catalog.IsDisconnectMethod(method)`, take a 5s-timeout snapshot and union it into the global open set (`catalog.Union`), recording any error in the global error state; then call `invoker`. Errors during snapshot are not returned to the test; `finishCatalog` returns the stored error so the runner sees a non-zero exit.
- Guard all globals with a mutex (interceptor runs on test goroutines).

- [ ] **Step 4: Modify `connect()` in `connection_helpers_test.go`**

Add `grpc.WithUnaryInterceptor(catalogUnaryInterceptor)` to the dial options of both `grpc.NewClient` calls (plain and TLS), so the interceptor is always installed but does nothing unless `catalogEnabled`.

- [ ] **Step 5: Verify compile + tests**

Run: `cd tests/integration && go test -race ./catalog/ && go vet -tags=integration . && go test -c -tags=integration -o /tmp/integration.test .`
Expected: pass, no vet output, binary built.

- [ ] **Step 6: Commit**

```bash
git add tests/integration/catalog/hooks.go tests/integration/catalog/hooks_test.go tests/integration/catalog_test.go tests/integration/connection_helpers_test.go
git commit -m "feat(catalog): capture broker snapshots around test teardown"
```

---

### Task 7: Runner CLI (capture, check, diff)

**Files:**
- Create: `tests/integration/cmd/catalog/main.go`
- Test: `tests/integration/cmd/catalog/main_test.go`

**Interfaces:**
- Consumes: `catalog.RabbitClient`, `catalog.NewRabbitClientFromEnv`, `catalog.Reset`, `catalog.ReadFile`, `catalog.WriteFile`, `catalog.MergeFile`, `catalog.Diff`.
- Produces CLI:
  - `catalog capture [-provider amqp091] [-tags integration] [-catalog-dir catalog/rabbitmq/<provider>] [-test-timeout 5m]`
  - `catalog check` (same flags)
  - `catalog diff -a <dirA> -b <dirB>`
  - Exit codes: 0 success; 1 drift, test failure, or conflict; 2 usage/runner error.

- [ ] **Step 1: Write failing unit tests** in `main_test.go` for the pure helpers:

```go
func TestParseTestList(t *testing.T) {
    out := "TestOne\nTestTwo\nExample_not_a_test\nok  github.com/x 0.1s\n"
    got := parseTestList(out)
    if !slices.Equal(got, []string{"TestOne", "TestTwo"}) { t.Fatalf("got %v", got) }
}

func TestIsSkipped(t *testing.T) {
    out := "=== RUN   TestX\n    x_test.go:1: skipped\n--- SKIP: TestX (0.00s)\nPASS\n"
    if !isSkipped(out, "TestX") { t.Fatal("expected skip") }
    if isSkipped(out, "TestY") { t.Fatal("wrong test") }
    if isSkipped("--- PASS: TestX (0.10s)\n", "TestX") { t.Fatal("pass is not skip") }
}

func TestOrphanFiles(t *testing.T) {
    dir := t.TempDir()
    os.WriteFile(filepath.Join(dir, "TestOld.json"), []byte("{}"), 0644)
    os.WriteFile(filepath.Join(dir, "TestKept.json"), []byte("{}"), 0644)
    got, err := orphanFiles(dir, []string{"TestKept", "TestNew"})
    if err != nil { t.Fatal(err) }
    if !slices.Equal(got, []string{"TestOld"}) { t.Fatalf("got %v", got) }
}
```

- [ ] **Step 2: Run tests see fail**, then implement `main.go` with these helpers and flow:

Shared for capture/check:
Helper `func orphanFiles(dir string, tests []string) ([]string, error)`: returns sorted `.json` basenames (without `.json`) in `dir` that are not in `tests`; a missing dir returns nil, nil.

1. Reject `-tags` containing `failover` (error exit 2).
2. Build test binary once in a temp dir: `go test -c -tags <tags> -o <tmp>/integration.test .` with cwd `.`; error if `go.mod` missing ("run from tests/integration") or build fails.
3. `tests := parseTestList(run(binary, "-test.list", "^Test"))`, sorted.
4. For each test in order:
   - `client.Reset(ctx)` (30s timeout); error aborts.
   - temp observed path `filepath.Join(tmp, name+".json")`.
   - run `binary -test.run ^<name>$ -test.v -test.timeout <timeout>` with env `ARKE_CATALOG_OUT`, `ARKE_CATALOG_TEST`, `ARKE_CATALOG_PROVIDER`, `ARKE_CATALOG_MODE`, captured combined output.
   - skipped (`isSkipped(output, name)`): print `SKIP <name>`, ignore file.
   - non-zero exit: print output, mark `failed = true`, ignore file.
   - passed: read observed file; missing file → error.
5. Capture mode per passed test: `action, conflicts, err := catalog.MergeFile(filepath.Join(catalogDir, name+".json"), observed)`; conflicts printed prefixed with test name and mark `failed = true`; else print `CREATED|UPDATED <name>`.
6. Check mode per passed test: read committed file (missing → drift `no committed catalog`); `catalog.Diff(committed, observed)` lines printed as `<name>: <line>`, mark `failed = true` if any.
7. Orphan check: list `*.json` in catalogDir; any test name not in `tests` → capture prints `WARN orphan catalog file <name>.json`; check adds drift and marks failed.
8. Exit 1 if failed else 0.

`diff` subcommand: read all `*.json` from dirs A and B into maps by `Test`; union keys sorted; missing on one side prints `only in A: <Test>` / `only in B: <Test>`; common prints `<Test>:` then each `catalog.Diff` line indented; always exit 0 unless a directory/file cannot be read (exit 2).

Use `flag.NewFlagSet` with `ContinueOnError`, `-provider` default from `ARKE_CATALOG_PROVIDER` or `amqp091`, `-catalog-dir` default `catalog/rabbitmq/<provider>`, `-tags` default `integration`, `-test-timeout` default `5m`.

- [ ] **Step 3: Run unit tests and compile**

Run: `cd tests/integration && go test -race ./cmd/catalog/ -v && go vet ./cmd/catalog/`
Expected: PASS, no vet output.

- [ ] **Step 4: Commit**

```bash
git add tests/integration/cmd/catalog/main.go tests/integration/cmd/catalog/main_test.go
git commit -m "feat(catalog): add catalog runner for capture, check and diff"
```

---

### Task 8: Makefile targets and final verification

**Files:**
- Modify: `Makefile`

**Interfaces:**
- Consumes: Task 7 CLI.

- [ ] **Step 1: Add targets after `failover_test` in `Makefile`**

```make
catalog: ## Captures RabbitMQ entities per integration test and merges them into tests/integration/catalog
	cd tests/integration ; go run ./cmd/catalog capture

catalog_check: ## Runs integration tests and fails on drift from the committed RabbitMQ catalog
	cd tests/integration ; go run ./cmd/catalog check

catalog_diff: ## Compares two catalog directories (A=<dir> B=<dir>), informational
	cd tests/integration ; go run ./cmd/catalog diff -a "$(A)" -b "$(B)"
```

Provider override works through the inherited environment (`ARKE_CATALOG_PROVIDER=amqp10 make catalog`).

- [ ] **Step 2: Verify make wiring**

Run: `make -n catalog catalog_check catalog_diff A=x B=y`
Expected: prints the three recipe commands, no errors.

- [ ] **Step 3: Run Go gates in tests/integration**

Run:
```bash
cd tests/integration
gofmt -l catalog cmd catalog_test.go connection_helpers_test.go
go vet ./catalog/... ./cmd/...
go vet -tags=integration .
go test -race ./catalog/... ./cmd/...
go test -c -tags=integration -o /tmp/integration.test .
```
Expected: gofmt prints nothing; vet prints nothing; tests pass; binary builds.

- [ ] **Step 4: Commit**

```bash
git add Makefile
git commit -m "build: add broker catalog make targets"
```
