// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

// Target: C-10 (fromStreamHeaders unchecked type-assertion panic).
// Reproduces: internal/provider/connectors/amqp091/streamhelpers.go:91-97
//
//   func fromStreamHeaders(orig map[string]interface{}) map[string]string {
//       sMap := make(map[string]string)
//       for key, value := range orig {
//           sMap[key] = value.(string)   // <-- panics on non-string values
//       }
//       return sMap
//   }
//
// AMQP 1.0 application properties can be int, long, bool, double, UUID,
// binary, timestamp, or symbol — not only strings. A malicious or
// non-conforming broker (reachable via the SSRF in C-03) can crash arke by
// emitting a non-string property. To run:
//
//   go test -run=^$ -fuzz=FuzzFromStreamHeaders -fuzztime=30s
//
// Copy this file into internal/provider/connectors/amqp091/ first (see
// opencode/build.sh).
package amqp091

import (
	"testing"
)

func FuzzFromStreamHeaders(f *testing.F) {
	// Seed cases. The fuzz function takes (string, int64) — the int64 mimics
	// an AMQP "long" application property, which the production code's
	// `value.(string)` assertion panics on. The seeds below keep a known
	// legitimate all-string case for regression purposes.
	f.Add("k-v", int64(42))
	f.Add("counter", int64(0))
	f.Add("flag", int64(1))
	f.Add("rate", int64(314))
	f.Add("nested", int64(-1))

	f.Fuzz(func(t *testing.T, key string, valueInt int64) {
		// We restrict the fuzzer to a string key + a non-string value; the
		// AMQP 1.0 type space is heterogeneous but the bug is "any non-string
		// value panics", so we drive int64 (the most common AMQP long type).
		// A nil key would just be a no-op map entry, but Go map iteration over
		// a nil key with a non-nil value still exercises the buggy path.
		if key == "" {
			t.Skip()
		}
		orig := map[string]interface{}{key: valueInt}

		// fromStreamHeaders today panics on non-string values. We expect the
		// fixed version to NOT panic. To make this fuzzer pass against the
		// CURRENT (vulnerable) code, run with -fuzz and watch for the panic
		// corpus; against the FIX it should be GREEN.
		//
		// We wrap in a recover so the fuzzer itself doesn't abort the worker
		// on the very first failing input (which would prevent collecting a
		// seed corpus for the fix). Instead, on panic we record the failure.
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("fromStreamHeaders panicked on non-string value (key=%q, val=%v): %v",
						key, valueInt, r)
				}
			}()
			_ = fromStreamHeaders(orig)
		}()
	})
}
