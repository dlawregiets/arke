// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package catalog

import (
	"slices"
	"testing"
)

func diffQueue(name string, durable bool, obs int, example string, phases []string, bindings ...Binding) Entity {
	e := Entity{Kind: "queue", Name: name, Type: "classic", Durable: durable, Arguments: map[string]any{}, Bindings: bindings, Phases: phases, Observations: obs, ExampleName: example}
	if e.Bindings == nil {
		e.Bindings = []Binding{}
	}
	return e
}

func TestDiff(t *testing.T) {
	r1 := Binding{Source: "amq.topic", DestinationType: "queue", RoutingKey: "r1", Arguments: map[string]any{}}
	base := &Catalog{Test: "T", Entities: []Entity{
		diffQueue("a", false, 2, "a.raw", []string{"open"}, r1),
		diffQueue("b", false, 1, "b", []string{"open"}),
	}}
	if d := Diff(base, base); len(d) != 0 {
		t.Fatalf("identical: %v", d)
	}
	sameShape := &Catalog{Test: "T", Entities: []Entity{
		diffQueue("a", false, 9, "a.other", []string{"open"}, r1),
		diffQueue("b", false, 1, "b", []string{"open"}),
	}}
	if d := Diff(base, sameShape); len(d) != 0 {
		t.Fatalf("volatile fields compared: %v", d)
	}

	r2 := Binding{Source: "amq.topic", DestinationType: "queue", RoutingKey: "r2", Arguments: map[string]any{}}
	changed := &Catalog{Test: "T", Entities: []Entity{
		diffQueue("a", true, 2, "a.raw", []string{"open", "closed"}, r2),
		diffQueue("c", false, 1, "c", []string{"open"}),
	}}
	got := Diff(base, changed)
	want := []string{
		"entity queue/a: binding added: amq.topic r2",
		"entity queue/a: binding removed: amq.topic r1",
		"entity queue/a: durable changed: false -> true",
		"entity queue/a: phases changed: [open] -> [open, closed]",
		"entity queue/b: removed",
		"entity queue/c: added",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestDiffBindingArgumentsChanged(t *testing.T) {
	base := &Catalog{Entities: []Entity{
		diffQueue("a", false, 1, "a", []string{"open"}, Binding{Source: "ex", DestinationType: "queue", RoutingKey: "r", Arguments: map[string]any{"x-match": "all"}}),
	}}
	other := &Catalog{Entities: []Entity{
		diffQueue("a", false, 1, "a", []string{"open"}, Binding{Source: "ex", DestinationType: "queue", RoutingKey: "r", Arguments: map[string]any{"x-match": "any"}}),
	}}
	got := Diff(base, other)
	want := []string{`entity queue/a: binding ex r arguments changed: {"x-match":"all"} -> {"x-match":"any"}`}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestDiffEntityFieldChanges(t *testing.T) {
	base := &Catalog{Entities: []Entity{{Kind: "exchange", Name: "ex", Type: "topic", Durable: false, AutoDelete: false, Internal: boolPtr(false), Arguments: map[string]any{}, Bindings: []Binding{}, Phases: []string{"open"}}}}
	other := &Catalog{Entities: []Entity{{Kind: "exchange", Name: "ex", Type: "direct", Durable: true, AutoDelete: true, Internal: boolPtr(true), Arguments: map[string]any{"alternate": "x"}, Bindings: []Binding{}, Phases: []string{"open"}}}}
	got := Diff(base, other)
	want := []string{
		`entity exchange/ex: arguments changed: {} -> {"alternate":"x"}`,
		"entity exchange/ex: auto_delete changed: false -> true",
		"entity exchange/ex: durable changed: false -> true",
		"entity exchange/ex: internal changed: false -> true",
		"entity exchange/ex: type changed: topic -> direct",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}
