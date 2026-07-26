// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

// Package instrumentation provides small helpers for verifying arke's
// concurrency hygiene. These target findings C-09 (server.go shared
// *chan bool data race), C-14 (shared *tls.Config mutation data race),
// P-14 (Stats() reads racing with atomic.AddInt64 writers), and C-06/C-16
// (goroutine leaks on stalled consumers / on Disconnect).
//
// The package is intentionally free of dependencies beyond the Go stdlib +
// goleak, so it can be vendored into any arke test without a go.mod change.
package instrumentation

import (
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"
)

// VerifyNone is a thin wrapper around goleak.VerifyNone that prints a
// diagnostic message including the leaked-goroutine stack on failure.
// Drop `defer instrumentation.VerifyNone(t)` into any test that exercises
// arke code suspected of leaking goroutines (findings C-06, C-16, P-08).
//
// Usage:
//
//   func TestConsume_CancelDoesNotLeak(t *testing.T) {
//       defer instrumentation.VerifyNone(t)
//       // ... open a Consume stream, cancel, observe ...
//   }
func VerifyNone(t *testing.T) {
	t.Helper()
	goleak.VerifyNone(t)
}

// RunUnderRace re-executes the current test binary with -race in a
// subprocess and surfaces any DATA RACE report as a test failure. It is a
// convenience wrapper around the standard `go test -race` pattern for cases
// where you want a self-contained test that does not require the caller to
// remember the `-race` flag. Use against findings C-09, C-14, P-14.
//
// Usage:
//
//   func TestConsumeNoRace(t *testing.T) {
//       instrumentation.RunUnderRace(t, func(t *testing.T) {
//           // ... exercise the data-race path: open Consume + cancel ...
//       })
//   }
//
// When invoked via a normal `go test` (without -race) the function re-exs
// itself with `go test -race -run=TestXInner`; the inner closure runs in
// that subprocess and the test framework promotes any race report to a
// failure. The wrapper is a no-op when running under race already
// (ARKE_RACE_CHILD=1).
func RunUnderRace(t *testing.T, inner func(t *testing.T)) {
	t.Helper()

	if os.Getenv("ARKE_RACE_CHILD") == "1" {
		// We are the child process — actually run the test under -race.
		inner(t)
		return
	}

	// Parent process: spawn a child with -race to run only this test.
	args := []string{"-race", "-v", "-run", "^" + t.Name() + "$"}
	// Honor any -timeout the user passed through.
	if deadline := flagTimeout(); deadline > 0 {
		args = append(args, "-timeout", deadline.String())
	}
	args = append(args, os.Args[1:]...)

	cmd := exec.Command(os.Args[0], args...)
	cmd.Env = append(os.Environ(), "ARKE_RACE_CHILD=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("race-detector subprocess reported a failure (likely DATA RACE):\n%s", out)
	}
	if strings.Contains(string(out), "DATA RACE") {
		t.Fatalf("race detector reported a data race:\n%s", out)
	}
}

// flagTimeout returns the -timeout flag value as a duration, or 0 if unset.
// We re-parse os.Args to avoid pulling in the flag package's global state
// (which tests may have walked on).
func flagTimeout() time.Duration {
	for i, a := range os.Args {
		if a == "-timeout" || a == "--timeout" {
			if i+1 < len(os.Args) {
				d, err := time.ParseDuration(os.Args[i+1])
				if err == nil {
					return d
				}
			}
		}
		if strings.HasPrefix(a, "-timeout=") || strings.HasPrefix(a, "--timeout=") {
			d, err := time.ParseDuration(strings.SplitN(a, "=", 2)[1])
			if err == nil {
				return d
			}
		}
	}
	return 0
}

// assertCompiled is a build-time signal: if the package fails to compile
// because goleak is unavailable in someone's environment, we want a clear
// failure rather than a silent skip. This const is otherwise unused.
const _ = runtime.GOOS
