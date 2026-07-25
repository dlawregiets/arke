// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

// Target: C-12 (no validation on client-supplied broker resource names).
// Locations:
//   - internal/provider/connectors/amqp091/amqp091.go:655-708 (declareExchange)
//   - internal/provider/connectors/amqp091/amqp091.go:657 (substring check
//     strings.Contains(name, "amq.") — NOT HasPrefix, so " x amq. " passes)
//   - api/protobuf-spec/arke.proto:80-93 (Address.Name / Subjects)
//
// arke forwards `Address.Name` (exchange), `Address.Subjects[0]` (routing
// key), and `Source.Name` (queue/consumer) to the broker without validating
// length, charset, reserved prefixes, or null/control bytes. The only guard
// on the exchange path is a *substring* `strings.Contains(name, "amq.")`,
// which fails to reject names that merely have "amq." somewhere in the
// middle (and would also falsely reject a legitimate "myamq.foo").
//
// This fuzzer reproduces two observable defects and tracks them as
// regressions, by implementing the AMQP-spec validation that is currently
// MISSING. Run:
//
//   go test -run=^$ -fuzz=FuzzNameValidation -fuzztime=30s
package amqp091

import (
	"strings"
	"testing"
)

// amqpValidName is what the production code SHOULD enforce but currently does
// not. It mirrors the RabbitMQ spec: 1-255 bytes, no NUL, no control chars,
// reject reserved `amq.` prefix and the empty `""` reserved name.
func amqpValidName(name string) bool {
	if name == "" || len(name) > 255 {
		return false
	}
	if strings.HasPrefix(name, "amq.") {
		return false
	}
	for _, b := range []byte(name) {
		if b == 0 || b < 0x20 || b > 0x7f {
			return false
		}
	}
	return true
}

// currentSubstringGuard reproduces the production guard at amqp091.go:657 — a
// *substring* `strings.Contains(name, "amq.")` test, not a prefix test. This
// is the unsafe reference behavior the fuzzer diverges from.
func currentSubstringGuard(name string) bool {
	return !strings.Contains(name, "amq.")
}

func FuzzNameValidation(f *testing.F) {
	// Seeds: the legitimate case, an `amq.` prefix (should be rejected but
	// currently is rejected — by luck substring matches prefix too), a name
	// with NUL, with CR/LF, far too long, and "myamq.foo" (which the substring
	// guard *incorrectly* rejects, demonstrating the false-positive side).
	f.Add("my-exchange")
	f.Add("amq.rabbitmq.trace")
	f.Add("ok\x00evil")
	f.Add("line1\r\nline2")
	overlong := strings.Repeat("a", 256)
	f.Add(overlong)
	f.Add("myamq.foo")
	f.Add("with space")

	f.Fuzz(func(t *testing.T, name string) {
		// Skip inputs thatGrow the corpus with non-UTF-8 garbage; that's a
		// separate concern. We want to focus on the cases where the substring
		// guard diverges from the spec.
		if strings.ContainsRune(name, '\x00') && len(name) > 1024 {
			t.Skip()
		}

		shouldAccept := amqpValidName(name)
		currentAccepts := currentSubstringGuard(name)

		// Property 1: if the strict spec validator rejects (reserved prefix,
		// too long, contains control bytes), the production guard must also
		// reject — otherwise arke forwards a defect-triggering name to the
		// broker. We flag any divergence where production accepts but spec
		// rejects.
		if !shouldAccept && currentAccepts {
			t.Errorf("PRODUCTION ACCEPTS BUT SPEC REJECTS: name=%q "+
				"(len=%d, hasNUL=%v, hasCtrl=%v, amqPrefix=%v)",
				name, len(name),
				strings.ContainsRune(name, '\x00'),
				strings.IndexFunc(name, func(r rune) bool { return r < 0x20 || r > 0x7e }) >= 0,
				strings.HasPrefix(name, "amq."))
		}

		// Property 2: false positive — the substring guard rejects a
		// legitimate name like "myamq.foo". This is a correctness regression
		// (a valid tenant cannot declare an exchange named "myamq.foo"). Note
		// this as a softer issue so the maintainer sees both defect sides.
		if shouldAccept && !currentAccepts {
			t.Logf("FALSE-POSITIVE: substring guard rejects valid name %q", name)
		}
	})
}
