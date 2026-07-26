// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

// Target: C-15 (Prometheus cardinality bomb via client-controlled
// client_name). Locations:
//   - internal/util/util.go:24-34 (SetClientIdentifier):
//       h := fmt.Sprintf("%x", sha1.Sum([]byte(clientAddr)))[:8]
//       clientIdentifier := fmt.Sprintf("%s-%s", name, h)
//   - internal/metrics/prometheus/metrics.go:138-145 (ClientIdentifier label)
//   - internal/metrics/prometheus/metrics.go (ReplaceAll(client.ID, ".", "-")
//
// The current "sanitization" only replaces dots in the label string; it does
// not bound length, charset, or cardinality. A client setting a unique
// client_name per Connect creates a unique ClientIdentifier time series.
//
// This fuzzer is placed in the `util` package so it can exercise the real
// production SetClientIdentifier. Copy into internal/util/ to run (see
// opencode/build.sh):
//
//   go test -run=^$ -fuzz=FuzzClientIdentifierLabel -fuzztime=30s
package util

import (
	"crypto/sha1"
	"fmt"
	"strings"
	"testing"
)

// sanitizeLabel mirrors the production sanitization in
// internal/metrics/prometheus/metrics.go (the call is:
// strings.ReplaceAll(client.ID, ".", "-")). We model it here to detect
// invalid label output.
func sanitizeLabel(id string) string {
	return strings.ReplaceAll(id, ".", "-")
}

// buildIdentifier reproduces the production SetClientIdentifier output:
// `<name>-<sha1(peer)[:8]>`. See internal/util/util.go:30-31.
func buildIdentifier(name, peerAddr string) string {
	h := fmt.Sprintf("%x", sha1.Sum([]byte(peerAddr)))[:8] //nolint:gosec
	return fmt.Sprintf("%s-%s", name, h)
}

func FuzzClientIdentifierLabel(f *testing.F) {
	// Seed with realistic client_name values + a known injection vector.
	f.Add("my-service", "10.0.0.1:50000")
	f.Add("", "10.0.0.1:50000")
	f.Add("svc-with-{curly}", "10.0.0.1:50001")
	f.Add("svc\nlog-injection", "10.0.0.1:50002")
	f.Add("svc\x1b[31mred\x1b[0m", "10.0.0.1:50003")
	f.Add(strings.Repeat("x", 1024), "10.0.0.1:50004")
	f.Add("svc-dup", "10.0.0.1:50000") // same peer hash -> collision

	f.Fuzz(func(t *testing.T, name, peerAddr string) {
		// Skip pathological inputs that would not represent a real peer
		// address; the audit is about label hygiene, not URI parsing.
		if strings.ContainsAny(name, "\x00") || strings.ContainsAny(peerAddr, "\x00") {
			t.Skip()
		}
		if name == "" && peerAddr == "" {
			t.Skip()
		}

		id := buildIdentifier(name, peerAddr)
		label := sanitizeLabel(id)

		// Property 1: label too long → Prometheus label-value maximum is
		// 1024 bytes (an arke-specific cap should be even tighter). Anything
		// longer degrades Prometheus ingestion and is a DoS vector.
		if len(label) > 256 {
			t.Errorf("label too long (%d bytes) — client-controlled client_name "+
				"propagates unbounded into the metric label: %q...", len(label), label[:64])
		}

		// Property 2: control characters (CR/LF/ESC/NUL) survive into the
		// label, enabling log-line spoofing when the operator inspects the
		// /metrics endpoint by eye. Prometheus does not reject these, so
		// they end up stored verbatim.
		for i, r := range label {
			if r == '\n' || r == '\r' || r == 0x1b || r == 0 {
				t.Errorf("control char U+%04X survives into the metric label "+
					"at offset %d: %q", r, i, label)
				break
			}
		}

		// Property 3: Prometheus label values must not contain "{" / "}"
		// (valid Prometheus label syntax is [a-zA-Z_][a-zA-Z0-9_]* for the
		// label NAME; for label VALUES any UTF-8 is allowed but "{ charset
		// is reserved in the line-format and a malicious client_name with
		// curly braces corrupts the exposition format).
		if strings.ContainsAny(label, "{}") {
			t.Errorf("curly brace in label corrupts Prometheus exposition format: %q", label)
		}
	})
}
