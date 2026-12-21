// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package catalog

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
)

type fakeRabbit struct {
	t           *testing.T
	server      *httptest.Server
	mu          sync.Mutex
	queues      map[string]map[string]any
	exchanges   map[string]map[string]any
	policies    map[string]map[string]any
	bindings    []map[string]any
	connections map[string]map[string]any
	stickyQueue string
	username    string
	password    string
}

func newFakeRabbit(t *testing.T) *fakeRabbit {
	t.Helper()
	f := &fakeRabbit{
		t:           t,
		queues:      map[string]map[string]any{},
		exchanges:   map[string]map[string]any{},
		policies:    map[string]map[string]any{},
		connections: map[string]map[string]any{},
		username:    "guest",
		password:    "guest",
	}
	f.exchanges[""] = map[string]any{"type": "direct", "durable": true}
	f.exchanges["amq.topic"] = map[string]any{"type": "topic", "durable": true}
	f.exchanges["amq.direct"] = map[string]any{"type": "direct", "durable": true}
	f.server = httptest.NewServer(f)
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeRabbit) addQueue(name string) { f.queues[name] = map[string]any{"type": "classic"} }
func (f *fakeRabbit) addExchange(name string) {
	f.exchanges[name] = map[string]any{"type": "topic", "durable": false}
}
func (f *fakeRabbit) addPolicy(name string)     { f.policies[name] = map[string]any{} }
func (f *fakeRabbit) addConnection(name string) { f.connections[name] = map[string]any{} }

func (f *fakeRabbit) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	user, pass, ok := r.BasicAuth()
	if !ok || user != f.username || pass != f.password {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	esc := r.URL.EscapedPath()
	switch r.Method {
	case http.MethodGet:
		switch esc {
		case "/api/connections":
			writeNamed(w, f.connections)
			return
		case "/api/queues/%2F":
			writeNamed(w, f.queues)
			return
		case "/api/exchanges/%2F":
			writeNamed(w, f.exchanges)
			return
		case "/api/policies/%2F":
			writeNamed(w, f.policies)
			return
		case "/api/bindings/%2F":
			out := f.bindings
			if out == nil {
				out = []map[string]any{}
			}
			_ = json.NewEncoder(w).Encode(out)
			return
		}
	case http.MethodDelete:
		if name, ok := tailName(esc, "/api/connections/"); ok {
			deleteIfPresent(w, f.connections, name, "")
			return
		}
		if name, ok := tailName(esc, "/api/queues/%2F/"); ok {
			deleteIfPresent(w, f.queues, name, f.stickyQueue)
			return
		}
		if name, ok := tailName(esc, "/api/exchanges/%2F/"); ok {
			deleteIfPresent(w, f.exchanges, name, "")
			return
		}
		if name, ok := tailName(esc, "/api/policies/%2F/"); ok {
			deleteIfPresent(w, f.policies, name, "")
			return
		}
	}
	http.NotFound(w, r)
}

func tailName(esc, prefix string) (string, bool) {
	if !strings.HasPrefix(esc, prefix) {
		return "", false
	}
	name, err := url.PathUnescape(strings.TrimPrefix(esc, prefix))
	if err != nil {
		return "", false
	}
	return name, true
}

func deleteIfPresent(w http.ResponseWriter, m map[string]map[string]any, name, sticky string) {
	if name == sticky {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if _, ok := m[name]; !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	delete(m, name)
	w.WriteHeader(http.StatusNoContent)
}

func writeNamed(w http.ResponseWriter, m map[string]map[string]any) {
	out := make([]map[string]any, 0, len(m))
	for name, v := range m {
		item := map[string]any{"name": name}
		for k, val := range v {
			item[k] = val
		}
		out = append(out, item)
	}
	_ = json.NewEncoder(w).Encode(out)
}

func TestResetDeletesEverythingExceptBuiltinExchanges(t *testing.T) {
	fake := newFakeRabbit(t)
	fake.addQueue("q1")
	fake.queues["s1.stream"] = map[string]any{"type": "stream"}
	fake.addExchange("ex1")
	fake.addPolicy("p1")
	fake.addConnection("conn1")
	c := NewRabbitClient(fake.server.URL, "guest", "guest")
	if err := c.Reset(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(fake.queues) != 0 || len(fake.policies) != 0 || len(fake.connections) != 0 {
		t.Fatalf("reset left state: queues=%v policies=%v connections=%v", fake.queues, fake.policies, fake.connections)
	}
	if _, ok := fake.exchanges["ex1"]; ok {
		t.Fatalf("user exchange not deleted")
	}
	for _, builtin := range []string{"", "amq.topic", "amq.direct"} {
		if _, ok := fake.exchanges[builtin]; !ok {
			t.Fatalf("builtin %q deleted", builtin)
		}
	}
	if err := c.Reset(context.Background()); err != nil {
		t.Fatalf("second reset: %v", err)
	}
}

func TestResetFailsWhenQueuesRemain(t *testing.T) {
	fake := newFakeRabbit(t)
	fake.addQueue("stuck")
	fake.stickyQueue = "stuck"
	c := NewRabbitClient(fake.server.URL, "guest", "guest")
	err := c.Reset(context.Background())
	if err == nil || !strings.Contains(err.Error(), "stuck") {
		t.Fatalf("want error naming stuck queue, got %v", err)
	}
}

func TestCloseConnectionsDeletesAll(t *testing.T) {
	fake := newFakeRabbit(t)
	fake.addConnection("a")
	fake.addConnection("b")
	c := NewRabbitClient(fake.server.URL, "guest", "guest")
	if err := c.CloseConnections(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(fake.connections) != 0 {
		t.Fatalf("connections left: %v", fake.connections)
	}
}
