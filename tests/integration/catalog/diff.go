// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package catalog

import (
	"fmt"
	"slices"
	"strings"
)

// Diff compares two catalogs and returns sorted human-readable differences.
// Observations, ExampleName and top-level metadata are ignored.
func Diff(base, other *Catalog) []string {
	baseMap := entityMap(base)
	otherMap := entityMap(other)
	var diffs []string
	for key, be := range baseMap {
		oe, ok := otherMap[key]
		if !ok {
			diffs = append(diffs, fmt.Sprintf("entity %s/%s: removed", be.Kind, be.Name))
			continue
		}
		diffs = append(diffs, diffEntity(be, oe)...)
	}
	for key, oe := range otherMap {
		if _, ok := baseMap[key]; !ok {
			diffs = append(diffs, fmt.Sprintf("entity %s/%s: added", oe.Kind, oe.Name))
		}
	}
	slices.Sort(diffs)
	return diffs
}

func entityMap(c *Catalog) map[string]Entity {
	if c == nil {
		return map[string]Entity{}
	}
	result := make(map[string]Entity, len(c.Entities))
	for _, e := range c.Entities {
		e = normalizeForDiff(e)
		result[entityKey(e.Kind, e.Name)] = e
	}
	return result
}

func normalizeForDiff(e Entity) Entity {
	if e.Arguments == nil {
		e.Arguments = map[string]any{}
	}
	phases := normalizePhases(slices.Clone(e.Phases))
	if phases == nil {
		phases = []string{}
	}
	e.Phases = phases
	bindings := make([]Binding, 0, len(e.Bindings))
	for _, b := range e.Bindings {
		bindings = append(bindings, normalizedBinding(b))
	}
	e.Bindings = bindings
	return e
}

func diffEntity(be, oe Entity) []string {
	prefix := fmt.Sprintf("entity %s/%s: ", be.Kind, be.Name)
	var diffs []string
	if be.Type != oe.Type {
		diffs = append(diffs, prefix+fmt.Sprintf("type changed: %v -> %v", be.Type, oe.Type))
	}
	if be.Durable != oe.Durable {
		diffs = append(diffs, prefix+fmt.Sprintf("durable changed: %v -> %v", be.Durable, oe.Durable))
	}
	if be.AutoDelete != oe.AutoDelete {
		diffs = append(diffs, prefix+fmt.Sprintf("auto_delete changed: %v -> %v", be.AutoDelete, oe.AutoDelete))
	}
	if !boolPtrEqual(be.Exclusive, oe.Exclusive) {
		diffs = append(diffs, prefix+fmt.Sprintf("exclusive changed: %v -> %v", boolPtrValue(be.Exclusive), boolPtrValue(oe.Exclusive)))
	}
	if !boolPtrEqual(be.Internal, oe.Internal) {
		diffs = append(diffs, prefix+fmt.Sprintf("internal changed: %v -> %v", boolPtrValue(be.Internal), boolPtrValue(oe.Internal)))
	}
	if canonicalJSON(be.Arguments) != canonicalJSON(oe.Arguments) {
		diffs = append(diffs, prefix+fmt.Sprintf("arguments changed: %s -> %s", canonicalJSON(be.Arguments), canonicalJSON(oe.Arguments)))
	}
	if !slices.Equal(be.Phases, oe.Phases) {
		diffs = append(diffs, prefix+fmt.Sprintf("phases changed: %s -> %s", formatPhases(be.Phases), formatPhases(oe.Phases)))
	}
	baseBindings := map[string]Binding{}
	for _, b := range be.Bindings {
		baseBindings[bindingKey(b)] = b
	}
	otherBindings := map[string]Binding{}
	for _, b := range oe.Bindings {
		otherBindings[bindingKey(b)] = b
	}
	for key, bb := range baseBindings {
		ob, ok := otherBindings[key]
		if !ok {
			diffs = append(diffs, prefix+fmt.Sprintf("binding removed: %s %s", bb.Source, bb.RoutingKey))
			continue
		}
		if canonicalJSON(bb.Arguments) != canonicalJSON(ob.Arguments) {
			diffs = append(diffs, prefix+fmt.Sprintf("binding %s %s arguments changed: %s -> %s", bb.Source, bb.RoutingKey, canonicalJSON(bb.Arguments), canonicalJSON(ob.Arguments)))
		}
	}
	for key, ob := range otherBindings {
		if _, ok := baseBindings[key]; !ok {
			diffs = append(diffs, prefix+fmt.Sprintf("binding added: %s %s", ob.Source, ob.RoutingKey))
		}
	}
	return diffs
}

func formatPhases(phases []string) string {
	return "[" + strings.Join(phases, ", ") + "]"
}
