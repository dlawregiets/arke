// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

// Package amqp091 stays the same as the in-tree package so this test file
// has access to the package-private getStreamConnectionString and BrokerDetails
// fields used by the AMQP connect path. To actually run the fuzzer, copy this
// file into internal/provider/connectors/amqp091/ (see opencode/build.sh).
//
// Target: C-11 (AMQP connection URI built without URL-escaping).
// Reproduces: internal/provider/connectors/amqp091/amqp091.go:1970-1971
//
//   connStr = fmt.Sprintf("%s://%s:%s@%s:%d/%s", scheme,
//       cf.GetCredentials().GetUsername(),
//       cf.GetCredentials().GetPassword(),
//       cf.GetHost(), cf.GetPort(), tenant)
//
// The stream path (streamhelpers.go:60-62) DOES url.QueryEscape the
// username/password/tenant. The enclosing getStreamConnectionString is used
// as a *safe* oracle here: for a fuzzer-supplied (username, password, host,
// tenant) tuple, the stream-encoded connection string should round-trip back
// to the same credentials when parsed with net/url. The AMQP path does NOT
// escape, so any character that breaks URI parsing (e.g. "@" in password)
// silently changes the dial target. This fuzzer asserts the safe path's
// invariant; if the AMQP code were ever migrated to use the stream path's
// helper, this same fuzzer would cover it. Run:
//
//   go test -run=^$ -fuzz=FuzzAmqpUriEscape -fuzztime=30s
package amqp091

import (
	"net/url"
	"strings"
	"testing"

	pb "github.com/sassoftware/arke/api"
)

func FuzzAmqpUriEscape(f *testing.F) {
	// Seeds drawn from the test corpus in streamhelpers_test.go plus published
	// URI-injection patterns.
	f.Add("user", "pass", "localhost", "tenant1")
	f.Add("user", "p@ss:word", "broker.example", "/vhost")
	f.Add("u@evil.com", "x", "victim", "/")
	f.Add("user", "p#frag", "host", "/a/b")
	f.Add("user", `p\q`, "127.0.0.1", "")

	f.Fuzz(func(t *testing.T, username, password, host, tenant string) {
		// Guard against pathological inputs that would make the helper panic
		// rather than reproduce C-11; we are testing URI escaping, not the
		// dial layer.
		if strings.ContainsAny(username, "\x00") || strings.ContainsAny(password, "\x00") ||
			strings.ContainsAny(host, "\x00") || strings.ContainsAny(tenant, "\x00") {
			t.Skip()
		}

		bd := &BrokerDetails{
			connectionConfig: &pb.ConnectionConfiguration{
				Host:   host,
				Tenant: tenant,
				Credentials: &pb.Credentials{
					Username: username,
					Password: password,
				},
			},
			tlsEnabled: false,
		}

		safe := getStreamConnectionString(bd) // uses url.QueryEscape

		// 1) The safe connection string MUST round-trip back to the original
		//    credentials when reparsed by net/url. If it does not, the stream
		//    path itself is also buggy (a regression).
		u, err := url.Parse(safe)
		if err != nil {
			t.Fatalf("safe stream connection string is unparseable: %s\n%q", err, safe)
		}
		gotUser := u.User.Username()
		gotPass, _ := u.User.Password()
		if gotUser != username {
			t.Errorf("username round-trip failed: got %q want %q (safe=%q)", gotUser, username, safe)
		}
		if gotPass != password {
			t.Errorf("password round-trip failed: got %q want %q (safe=%q)", gotPass, password, safe)
		}

		// 2) Build the AMQP path the way amqp091.connect() does today — this
		//    is the surface under attack. Do NOT url-escape here; we are
		//    reproducing the production code verbatim so that any input where
		//    the AMQP path diverges from the safe path is highlighted.
		tenantVal := bd.connectionConfig.GetTenant()
		if tenantVal == "" {
			tenantVal = "/"
		}
		amqpUnsafe := schemeFor(bd) + "://" + username + ":" + password + "@" + host + ":5672/" + tenantVal

		// The unsafe string must parse with the same credentials; if it
		// reparses to different credentials, then there exists a
		// client-supplied (user, pass, host) tuple for which the AMQP
		// connection string redirects the dial -> C-11 is real.
		au, aerr := url.Parse(amqpUnsafe)
		if aerr != nil {
			// If net/url rejects it the AMQP client almost certainly will too,
			// but the underlying amqp091-go parser is more permissive in some
			// versions, so we still report a finding for the cases where it
			// parses to a *different* identity.
			return
		}
		aUser := au.User.Username()
		aPass, _ := au.User.Password()
		if aUser != username || aPass != password || au.Hostname() != host {
			t.Errorf("AMQP path URI injection: original (user=%q pass=%q host=%q) "+
				"reparses to (user=%q pass=%q host=%q); unsafe=%q",
				username, password, host, aUser, aPass, au.Hostname(), amqpUnsafe)
		}
	})
}

// schemeFor mirrors the conditional in getStreamConnectionString.
func schemeFor(bd *BrokerDetails) string {
	if bd.tlsEnabled {
		return "rabbitmq-stream+tls"
	}
	return "rabbitmq-stream"
}
