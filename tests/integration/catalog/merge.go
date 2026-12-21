// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package catalog

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
)

func entityKey(kind, name string) string { return kind + "\x00" + name }

func bindingKey(b Binding) string {
	return b.Source + "\x00" + b.DestinationType + "\x00" + b.RoutingKey
}

func cloneCatalog(c *Catalog) *Catalog {
	if c == nil {
		return nil
	}
	data, _ := json.Marshal(c)
	var out Catalog
	_ = json.Unmarshal(data, &out)
	normalizeCatalog(&out)
	return &out
}

func cloneEntity(e Entity) Entity {
	var out Entity
	_ = json.Unmarshal([]byte(canonicalJSON(e)), &out)
	return out
}

// Union combines two entity snapshots by kind and name, unioning bindings and
// phases. Scalar fields come from the first entity that has them.
func Union(a, b []Entity) []Entity {
	result := make([]Entity, 0, len(a)+len(b))
	index := map[string]int{}
	add := func(entities []Entity) {
		for _, e := range entities {
			key := entityKey(e.Kind, e.Name)
			idx, ok := index[key]
			if !ok {
				index[key] = len(result)
				result = append(result, cloneEntity(e))
				continue
			}
			existing := &result[idx]
			existing.Bindings = unionBindings(existing.Bindings, e.Bindings)
			existing.Phases = unionPhases(existing.Phases, e.Phases)
		}
	}
	add(a)
	add(b)
	holder := &Catalog{Entities: result}
	normalizeCatalog(holder)
	return holder.Entities
}

// Observed builds the catalog observed during one test run from the open and
// closed snapshots.
func Observed(test, broker, provider string, open, closed []Entity) *Catalog {
	c := &Catalog{
		SchemaVersion: SchemaVersion,
		Broker:        broker,
		Provider:      provider,
		Test:          test,
		Entities:      []Entity{},
	}
	index := map[string]int{}
	add := func(entities []Entity, phase string) {
		for _, e := range entities {
			key := entityKey(e.Kind, e.Name)
			idx, ok := index[key]
			if !ok {
				idx = len(c.Entities)
				index[key] = idx
				cloned := cloneEntity(e)
				cloned.Phases = []string{phase}
				cloned.Observations = 1
				c.Entities = append(c.Entities, cloned)
				continue
			}
			c.Entities[idx].Phases = unionPhases(c.Entities[idx].Phases, []string{phase})
			c.Entities[idx].Bindings = unionBindings(c.Entities[idx].Bindings, e.Bindings)
		}
	}
	add(open, "open")
	add(closed, "closed")
	normalizeCatalog(c)
	return c
}

// Merge merges an observed run into a committed catalog. It is union-only:
// existing entities and bindings are never removed. Scalar conflicts keep the
// committed value and are reported.
func Merge(committed, observed *Catalog) (*Catalog, []string) {
	if committed == nil {
		return cloneCatalog(observed), nil
	}
	result := cloneCatalog(committed)
	obs := cloneCatalog(observed)
	index := map[string]int{}
	for i := range result.Entities {
		index[entityKey(result.Entities[i].Kind, result.Entities[i].Name)] = i
	}
	var conflicts []string
	for _, oe := range obs.Entities {
		key := entityKey(oe.Kind, oe.Name)
		idx, ok := index[key]
		if !ok {
			index[key] = len(result.Entities)
			result.Entities = append(result.Entities, cloneEntity(oe))
			continue
		}
		existing := &result.Entities[idx]
		conflicts = append(conflicts, mergeEntity(existing, oe)...)
	}
	normalizeCatalog(result)
	slices.Sort(conflicts)
	return result, conflicts
}

func mergeEntity(existing *Entity, obs Entity) []string {
	var conflicts []string
	if existing.Type != obs.Type {
		conflicts = append(conflicts, fieldDiff(existing, "type", existing.Type, obs.Type))
	}
	if existing.Durable != obs.Durable {
		conflicts = append(conflicts, fieldDiff(existing, "durable", existing.Durable, obs.Durable))
	}
	if existing.AutoDelete != obs.AutoDelete {
		conflicts = append(conflicts, fieldDiff(existing, "auto_delete", existing.AutoDelete, obs.AutoDelete))
	}
	if !boolPtrEqual(existing.Exclusive, obs.Exclusive) {
		conflicts = append(conflicts, fieldDiff(existing, "exclusive", boolPtrValue(existing.Exclusive), boolPtrValue(obs.Exclusive)))
	}
	if !boolPtrEqual(existing.Internal, obs.Internal) {
		conflicts = append(conflicts, fieldDiff(existing, "internal", boolPtrValue(existing.Internal), boolPtrValue(obs.Internal)))
	}
	if canonicalJSON(existing.Arguments) != canonicalJSON(obs.Arguments) {
		conflicts = append(conflicts, fieldDiff(existing, "arguments", canonicalJSON(existing.Arguments), canonicalJSON(obs.Arguments)))
	}
	mergedBindings, bindingConflicts := mergeBindings(existing, obs.Bindings)
	existing.Bindings = mergedBindings
	conflicts = append(conflicts, bindingConflicts...)
	existing.Phases = unionPhases(existing.Phases, obs.Phases)
	existing.Observations += obs.Observations
	if existing.ExampleName == "" {
		existing.ExampleName = obs.ExampleName
	}
	return conflicts
}

func fieldDiff(e *Entity, field string, committed, observed any) string {
	return fmt.Sprintf("entity %s/%s: %s differs (committed %v, observed %v)", e.Kind, e.Name, field, committed, observed)
}

func boolPtrEqual(a, b *bool) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func boolPtrValue(b *bool) any {
	if b == nil {
		return "<nil>"
	}
	return *b
}

func normalizedBinding(b Binding) Binding {
	if b.Arguments == nil {
		b.Arguments = map[string]any{}
	}
	return b
}

func unionBindings(a, b []Binding) []Binding {
	result := make([]Binding, 0, len(a)+len(b))
	seen := map[string]bool{}
	for _, list := range [][]Binding{a, b} {
		for _, binding := range list {
			binding = normalizedBinding(binding)
			key := bindingKey(binding)
			if seen[key] {
				continue
			}
			seen[key] = true
			result = append(result, binding)
		}
	}
	return result
}

func mergeBindings(existing *Entity, add []Binding) ([]Binding, []string) {
	result := make([]Binding, 0, len(existing.Bindings)+len(add))
	index := map[string]int{}
	for _, b := range existing.Bindings {
		b = normalizedBinding(b)
		key := bindingKey(b)
		if _, ok := index[key]; ok {
			continue
		}
		index[key] = len(result)
		result = append(result, b)
	}
	var conflicts []string
	for _, b := range add {
		b = normalizedBinding(b)
		key := bindingKey(b)
		idx, ok := index[key]
		if !ok {
			index[key] = len(result)
			result = append(result, b)
			continue
		}
		if canonicalJSON(result[idx].Arguments) != canonicalJSON(b.Arguments) {
			conflicts = append(conflicts, fmt.Sprintf("entity %s/%s: binding %s %s arguments differ (committed %s, observed %s)", existing.Kind, existing.Name, b.Source, b.RoutingKey, canonicalJSON(result[idx].Arguments), canonicalJSON(b.Arguments)))
		}
	}
	return result, conflicts
}

func unionPhases(a, b []string) []string {
	combined := append(slices.Clone(a), b...)
	return normalizePhases(combined)
}

// MergeFile merges an observed catalog into the file at path. On conflicts it
// does not write the file and returns no action.
func MergeFile(path string, observed *Catalog) (string, []string, error) {
	committed, err := ReadFile(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return "", nil, err
		}
		committed = nil
	}
	merged, conflicts := Merge(committed, observed)
	if len(conflicts) > 0 {
		return "", conflicts, nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return "", nil, fmt.Errorf("creating catalog dir: %w", err)
	}
	if err := WriteFile(path, merged); err != nil {
		return "", nil, err
	}
	if committed == nil {
		return "created", nil, nil
	}
	return "updated", nil, nil
}
