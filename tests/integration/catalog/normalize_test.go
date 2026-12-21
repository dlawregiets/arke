// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package catalog

import "testing"

func TestNormalize(t *testing.T) {
	tests := []struct{ in, want string }{
		{"sas.test.proxy.TPSCR.4f1c2e7a-1b2c-4d5e-8f90-0123456789ab", "sas.test.proxy.TPSCR.<uuid>"},
		{"amq.gen-JzTY20BRgKO-HjmUJj0wLg", "amq.gen-<random>"},
		{"sas.test.proxy.TPMCME.Consumer.1767225600", "sas.test.proxy.TPMCME.Consumer.<timestamp>"},
		{"plain.queue.name", "plain.queue.name"},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			if got := Normalize(tt.in); got != tt.want {
				t.Fatalf("got %q want %q", got, tt.want)
			}
		})
	}
}

func TestNormalizeValue(t *testing.T) {
	in := map[string]any{
		"x-dead-letter-routing-key": "sas.test.4f1c2e7a-1b2c-4d5e-8f90-0123456789ab",
		"n":                         float64(3),
		"list":                      []any{"amq.gen-abcdefghijklmnopqrstuv"},
	}
	got := NormalizeValue(in).(map[string]any)
	if got["x-dead-letter-routing-key"] != "sas.test.<uuid>" || got["n"] != float64(3) {
		t.Fatalf("bad map: %#v", got)
	}
	if got["list"].([]any)[0] != "amq.gen-<random>" {
		t.Fatalf("bad list: %#v", got)
	}
}
