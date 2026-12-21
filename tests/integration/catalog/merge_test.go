// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package catalog

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestObservedPhases(t *testing.T) {
	ex := Entity{Kind: "exchange", Name: "ex", Type: "topic"}
	q1 := Entity{Kind: "queue", Name: "q1", Type: "classic"}
	q2 := Entity{Kind: "queue", Name: "q2", Type: "classic"}
	got := Observed("T", "rabbitmq", "amqp091", []Entity{q1, ex}, []Entity{q1, q2})
	if got.SchemaVersion != SchemaVersion || got.Broker != "rabbitmq" || got.Provider != "amqp091" || got.Test != "T" {
		t.Fatalf("bad metadata: %#v", got)
	}
	if len(got.Entities) != 3 {
		t.Fatalf("want 3 entities: %#v", got.Entities)
	}
	if got.Entities[0].Kind != "exchange" || got.Entities[0].Name != "ex" || !slices.Equal(got.Entities[0].Phases, []string{"open"}) {
		t.Fatalf("bad exchange: %#v", got.Entities[0])
	}
	if got.Entities[1].Name != "q1" || !slices.Equal(got.Entities[1].Phases, []string{"open", "closed"}) {
		t.Fatalf("bad q1: %#v", got.Entities[1])
	}
	if got.Entities[2].Name != "q2" || !slices.Equal(got.Entities[2].Phases, []string{"closed"}) {
		t.Fatalf("bad q2: %#v", got.Entities[2])
	}
	for _, e := range got.Entities {
		if e.Observations != 1 {
			t.Fatalf("observations: %#v", e)
		}
	}
}

func TestUnion(t *testing.T) {
	a := []Entity{{Kind: "queue", Name: "q1", Type: "classic", Bindings: []Binding{{Source: "amq.topic", DestinationType: "queue", RoutingKey: "r"}}, Phases: []string{"open"}}}
	b := []Entity{
		{Kind: "queue", Name: "q1", Type: "classic", Bindings: []Binding{{Source: "amq.topic", DestinationType: "queue", RoutingKey: "r2"}}, Phases: []string{"open"}},
		{Kind: "queue", Name: "q2", Type: "classic"},
	}
	got := Union(a, b)
	if len(got) != 2 {
		t.Fatalf("want 2: %#v", got)
	}
	if len(got[0].Bindings) != 2 || got[0].Bindings[0].RoutingKey != "r" || got[0].Bindings[1].RoutingKey != "r2" {
		t.Fatalf("bindings not unioned: %#v", got[0].Bindings)
	}
	if got[1].Name != "q2" {
		t.Fatalf("q2 missing: %#v", got)
	}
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
	if len(conflicts) != 0 {
		t.Fatalf("unexpected conflicts: %v", conflicts)
	}
	if len(merged.Entities) != 2 {
		t.Fatalf("want 2 entities: %#v", merged.Entities)
	}
	q1 := merged.Entities[1]
	if q1.Name != "q1" || q1.Observations != 3 || q1.ExampleName != "q1.old" {
		t.Fatalf("bad merged q1: %#v", q1)
	}
	if !slices.Equal(q1.Phases, []string{"open", "closed"}) || len(q1.Bindings) != 2 {
		t.Fatalf("bad q1 merge: %#v", q1)
	}
	if merged.Entities[0].Name != "gone" {
		t.Fatalf("missing entity not retained: %#v", merged.Entities)
	}
}

func TestMergeConflictKeepsCommitted(t *testing.T) {
	committed := &Catalog{SchemaVersion: 1, Broker: "rabbitmq", Provider: "amqp091", Test: "T", Entities: []Entity{
		{Kind: "queue", Name: "q1", Type: "classic", Durable: false, Arguments: map[string]any{}, Bindings: []Binding{}, Phases: []string{"open"}, Observations: 1},
	}}
	observed := &Catalog{SchemaVersion: 1, Broker: "rabbitmq", Provider: "amqp091", Test: "T", Entities: []Entity{
		{Kind: "queue", Name: "q1", Type: "classic", Durable: true, Arguments: map[string]any{}, Bindings: []Binding{}, Phases: []string{"open"}, Observations: 1},
	}}
	merged, conflicts := Merge(committed, observed)
	if len(conflicts) != 1 || !strings.Contains(conflicts[0], "queue/q1") || !strings.Contains(conflicts[0], "durable") {
		t.Fatalf("want durable conflict, got %v", conflicts)
	}
	if merged.Entities[0].Durable {
		t.Fatalf("committed value not kept: %#v", merged.Entities[0])
	}
}

func TestMergeFileConflictDoesNotWrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nested", "T.json")
	base := &Catalog{SchemaVersion: 1, Broker: "rabbitmq", Provider: "amqp091", Test: "T", Entities: []Entity{
		{Kind: "queue", Name: "q1", Type: "classic", Durable: false, Arguments: map[string]any{}, Bindings: []Binding{}, Phases: []string{"open"}, Observations: 1},
	}}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := WriteFile(path, base); err != nil {
		t.Fatal(err)
	}
	conflict := &Catalog{SchemaVersion: 1, Broker: "rabbitmq", Provider: "amqp091", Test: "T", Entities: []Entity{
		{Kind: "queue", Name: "q1", Type: "classic", Durable: true, Arguments: map[string]any{}, Bindings: []Binding{}, Phases: []string{"open"}, Observations: 1},
	}}
	action, conflicts, err := MergeFile(path, conflict)
	if err != nil {
		t.Fatal(err)
	}
	if action != "" || len(conflicts) != 1 {
		t.Fatalf("want no action + 1 conflict, got action=%q conflicts=%v", action, conflicts)
	}
	onDisk, err := ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if onDisk.Entities[0].Durable || onDisk.Entities[0].Observations != 1 {
		t.Fatalf("conflict file was modified: %#v", onDisk.Entities[0])
	}
	ok := &Catalog{SchemaVersion: 1, Broker: "rabbitmq", Provider: "amqp091", Test: "T", Entities: []Entity{
		{Kind: "queue", Name: "q1", Type: "classic", Durable: false, Arguments: map[string]any{}, Bindings: []Binding{}, Phases: []string{"closed"}, Observations: 1},
	}}
	action, conflicts, err = MergeFile(path, ok)
	if err != nil {
		t.Fatal(err)
	}
	if action != "updated" || len(conflicts) != 0 {
		t.Fatalf("want updated, got action=%q conflicts=%v", action, conflicts)
	}
	onDisk, err = ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if onDisk.Entities[0].Observations != 2 || !slices.Equal(onDisk.Entities[0].Phases, []string{"open", "closed"}) {
		t.Fatalf("bad update: %#v", onDisk.Entities[0])
	}
}

func TestMergeFileCreatesNew(t *testing.T) {
	path := filepath.Join(t.TempDir(), "T.json")
	obs := &Catalog{SchemaVersion: 1, Broker: "rabbitmq", Provider: "amqp091", Test: "T", Entities: []Entity{
		{Kind: "queue", Name: "q1", Type: "classic", Arguments: map[string]any{}, Bindings: []Binding{}, Phases: []string{"open"}, Observations: 1},
	}}
	action, conflicts, err := MergeFile(path, obs)
	if err != nil || action != "created" || len(conflicts) != 0 {
		t.Fatalf("action=%q conflicts=%v err=%v", action, conflicts, err)
	}
	if _, err := ReadFile(path); err != nil {
		t.Fatal(err)
	}
}

func TestObservedUnionsBindings(t *testing.T) {
	q1 := Entity{Kind: "queue", Name: "q1", Type: "classic"}
	open := []Entity{q1}
	open[0].Bindings = []Binding{{Source: "amq.topic", DestinationType: "queue", RoutingKey: "r1", Arguments: map[string]any{}}}
	closed := []Entity{q1}
	closed[0].Bindings = []Binding{{Source: "amq.topic", DestinationType: "queue", RoutingKey: "r2", Arguments: map[string]any{}}}
	got := Observed("T", "rabbitmq", "amqp091", open, closed)
	if len(got.Entities[0].Bindings) != 2 {
		t.Fatalf("bindings lost: %#v", got.Entities[0].Bindings)
	}
}

func TestUnionDeduplicatesNilAndEmptyArgs(t *testing.T) {
	a := []Entity{{Kind: "queue", Name: "q1", Bindings: []Binding{{Source: "amq.topic", DestinationType: "queue", RoutingKey: "r"}}}}
	b := []Entity{{Kind: "queue", Name: "q1", Bindings: []Binding{{Source: "amq.topic", DestinationType: "queue", RoutingKey: "r", Arguments: map[string]any{}}}}}
	got := Union(a, b)
	if len(got[0].Bindings) != 1 {
		t.Fatalf("duplicate binding: %#v", got[0].Bindings)
	}
	if got[0].Bindings[0].Arguments == nil {
		t.Fatalf("arguments not normalized: %#v", got[0].Bindings[0])
	}
}

func TestMergeBindingArgumentConflictKeepsCommitted(t *testing.T) {
	committed := &Catalog{SchemaVersion: 1, Broker: "rabbitmq", Provider: "amqp091", Test: "T", Entities: []Entity{
		{Kind: "queue", Name: "q1", Type: "classic", Arguments: map[string]any{}, Bindings: []Binding{{Source: "amq.topic", DestinationType: "queue", RoutingKey: "r", Arguments: map[string]any{"x-match": "all"}}}, Phases: []string{"open"}, Observations: 1},
	}}
	observed := &Catalog{SchemaVersion: 1, Broker: "rabbitmq", Provider: "amqp091", Test: "T", Entities: []Entity{
		{Kind: "queue", Name: "q1", Type: "classic", Arguments: map[string]any{}, Bindings: []Binding{{Source: "amq.topic", DestinationType: "queue", RoutingKey: "r", Arguments: map[string]any{"x-match": "any"}}}, Phases: []string{"open"}, Observations: 1},
	}}
	merged, conflicts := Merge(committed, observed)
	if len(conflicts) != 1 || !strings.Contains(conflicts[0], "binding") || !strings.Contains(conflicts[0], "arguments") {
		t.Fatalf("want binding arguments conflict, got %v", conflicts)
	}
	if len(merged.Entities[0].Bindings) != 1 || merged.Entities[0].Bindings[0].Arguments["x-match"] != "all" {
		t.Fatalf("committed binding not kept: %#v", merged.Entities[0].Bindings)
	}
}
