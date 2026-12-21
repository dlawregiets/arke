// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package catalog

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWriteReadFileDeterministic(t *testing.T) {
	c := &Catalog{
		SchemaVersion: SchemaVersion,
		Broker:        "rabbitmq",
		Provider:      "amqp091",
		Test:          "T",
		Entities: []Entity{
			{Kind: "queue", Name: "b", Type: "classic", Bindings: []Binding{
				{Source: "amq.topic", DestinationType: "queue", RoutingKey: "r"},
				{Source: "amq.topic", DestinationType: "queue", RoutingKey: "a"},
			}},
			{Kind: "exchange", Name: "a", Type: "topic"},
		},
	}
	p := filepath.Join(t.TempDir(), "T.json")
	if err := WriteFile(p, c); err != nil {
		t.Fatal(err)
	}
	first, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	got, err := ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if got.Entities[0].Kind != "exchange" || got.Entities[1].Kind != "queue" {
		t.Fatalf("not sorted: %#v", got.Entities)
	}
	if got.Entities[1].Bindings[0].RoutingKey != "a" {
		t.Fatalf("bindings not sorted")
	}
	if !strings.Contains(string(first), `"arguments": {}`) {
		t.Fatalf("nil arguments not normalized: %s", first)
	}
	if err := WriteFile(p, got); err != nil {
		t.Fatal(err)
	}
	second, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if string(first) != string(second) {
		t.Fatalf("write not stable")
	}
}
