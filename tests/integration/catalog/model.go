// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

// Package catalog captures and compares the broker entities that Arke's
// integration tests create.
package catalog

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
)

const SchemaVersion = 1

type Catalog struct {
	SchemaVersion int      `json:"schema_version"`
	Broker        string   `json:"broker"`
	Provider      string   `json:"provider"`
	Test          string   `json:"test"`
	Entities      []Entity `json:"entities"`
}

type Entity struct {
	Kind         string         `json:"kind"`
	Name         string         `json:"name"`
	Type         string         `json:"type"`
	Durable      bool           `json:"durable"`
	AutoDelete   bool           `json:"auto_delete"`
	Exclusive    *bool          `json:"exclusive,omitempty"`
	Internal     *bool          `json:"internal,omitempty"`
	Arguments    map[string]any `json:"arguments"`
	Bindings     []Binding      `json:"bindings"`
	Phases       []string       `json:"phases"`
	Observations int            `json:"observations"`
	ExampleName  string         `json:"example_name"`
}

type Binding struct {
	Source          string         `json:"source"`
	DestinationType string         `json:"destination_type"`
	RoutingKey      string         `json:"routing_key"`
	Arguments       map[string]any `json:"arguments"`
}

func ReadFile(path string) (*Catalog, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading catalog %s: %w", path, err)
	}
	var c Catalog
	if err := json.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("parsing catalog %s: %w", path, err)
	}
	normalizeCatalog(&c)
	return &c, nil
}

func WriteFile(path string, c *Catalog) error {
	normalizeCatalog(c)
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return fmt.Errorf("encoding catalog %s: %w", path, err)
	}
	data = append(data, '\n')
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("writing catalog %s: %w", path, err)
	}
	return nil
}

func normalizeCatalog(c *Catalog) {
	if c.Entities == nil {
		c.Entities = []Entity{}
	}
	for i := range c.Entities {
		e := &c.Entities[i]
		if e.Arguments == nil {
			e.Arguments = map[string]any{}
		}
		if e.Bindings == nil {
			e.Bindings = []Binding{}
		}
		for j := range e.Bindings {
			if e.Bindings[j].Arguments == nil {
				e.Bindings[j].Arguments = map[string]any{}
			}
		}
		sortBindings(e.Bindings)
		e.Phases = normalizePhases(e.Phases)
	}
	sortEntities(c.Entities)
}

func sortEntities(entities []Entity) {
	slices.SortFunc(entities, func(a, b Entity) int {
		if a.Kind != b.Kind {
			if a.Kind < b.Kind {
				return -1
			}
			return 1
		}
		return cmpString(a.Name, b.Name)
	})
}

func sortBindings(bindings []Binding) {
	slices.SortFunc(bindings, func(a, b Binding) int {
		if n := cmpString(a.Source, b.Source); n != 0 {
			return n
		}
		if n := cmpString(a.DestinationType, b.DestinationType); n != 0 {
			return n
		}
		if n := cmpString(a.RoutingKey, b.RoutingKey); n != 0 {
			return n
		}
		return cmpString(canonicalJSON(a.Arguments), canonicalJSON(b.Arguments))
	})
}

func normalizePhases(phases []string) []string {
	slices.SortFunc(phases, func(a, b string) int {
		if phaseRank(a) != phaseRank(b) {
			if phaseRank(a) < phaseRank(b) {
				return -1
			}
			return 1
		}
		return cmpString(a, b)
	})
	return slices.Compact(phases)
}

func phaseRank(p string) int {
	switch p {
	case "open":
		return 0
	case "closed":
		return 1
	default:
		return 2
	}
}

func cmpString(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func canonicalJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%#v", v)
	}
	return string(b)
}
