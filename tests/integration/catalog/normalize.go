// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package catalog

import "regexp"

var (
	serverGeneratedRe = regexp.MustCompile(`amq\.gen-[A-Za-z0-9_-]+`)
	uuidRe            = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)
	unixSecondsRe     = regexp.MustCompile(`\b1[0-9]{9}\b`)
)

// Normalize masks random name parts in entity names, routing keys and
// binding arguments so repeated test runs converge on one catalog entry.
func Normalize(s string) string {
	s = serverGeneratedRe.ReplaceAllString(s, "amq.gen-<random>")
	s = uuidRe.ReplaceAllString(s, "<uuid>")
	s = unixSecondsRe.ReplaceAllString(s, "<timestamp>")
	return s
}

// NormalizeValue applies Normalize to strings inside maps and slices.
func NormalizeValue(v any) any {
	switch t := v.(type) {
	case string:
		return Normalize(t)
	case map[string]any:
		for k, val := range t {
			t[k] = NormalizeValue(val)
		}
		return t
	case []any:
		for i, val := range t {
			t[i] = NormalizeValue(val)
		}
		return t
	default:
		return v
	}
}
