// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeProfile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "profile.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("writing test profile: %v", err)
	}
	return path
}

func envMap(m map[string]string) envLookup {
	return func(key string) (string, bool) {
		v, ok := m[key]
		return v, ok
	}
}

const testCAPath = "/tmp/ca.pem"

const testProfile = `{
  "name": "test-profile",
  "provider": "testprovider",
  "broker": {
    "host": "broker.example",
    "port": 5672,
    "username": "user",
    "password": "secret",
    "tls": false,
    "admin_port": 15672
  },
  "capabilities": ["queue.ttl", "stream.core"]
}`

func TestLoadConfigDefaults(t *testing.T) {
	path := writeProfile(t, testProfile)
	cfg, err := loadConfigFrom(envMap(map[string]string{
		envProfile: path,
	}))
	if err != nil {
		t.Fatalf("loadConfigFrom: %v", err)
	}
	if cfg.Addr != "localhost:50051" {
		t.Fatalf("Addr = %q, want localhost:50051", cfg.Addr)
	}
	if cfg.TLS {
		t.Fatal("TLS = true, want false")
	}
	if cfg.TimeoutScale != 1 {
		t.Fatalf("TimeoutScale = %v, want 1", cfg.TimeoutScale)
	}
	if cfg.ProfileName != "test-profile" || cfg.Provider != "testprovider" {
		t.Fatalf("profile identity = %q/%q", cfg.ProfileName, cfg.Provider)
	}
	if cfg.Broker.Host != "broker.example" || cfg.Broker.Port != 5672 {
		t.Fatalf("broker = %+v", cfg.Broker)
	}
	if cfg.Broker.Username != "user" || cfg.Broker.Password != "secret" {
		t.Fatalf("credentials = %+v", cfg.Broker)
	}
	if cfg.Broker.AdminPort != 15672 || cfg.Broker.TLS {
		t.Fatalf("broker options = %+v", cfg.Broker)
	}
	if !cfg.Capabilities["queue.ttl"] || !cfg.Capabilities["stream.core"] {
		t.Fatalf("capabilities = %v", cfg.Capabilities)
	}
}

func TestLoadConfigEnvOverrides(t *testing.T) {
	path := writeProfile(t, testProfile)
	cfg, err := loadConfigFrom(envMap(map[string]string{
		envProfile:         path,
		envAddr:            "arke.example:6000",
		envTLS:             "1",
		envCACert:          testCAPath,
		envBrokerHost:      "broker.internal",
		envBrokerPort:      "5671",
		envBrokerUser:      "override-user",
		envBrokerPassword:  "override-pass",
		envBrokerTLS:       "true",
		envBrokerAdminPort: "15671",
		envTimeoutScale:    "2.5",
	}))
	if err != nil {
		t.Fatalf("loadConfigFrom: %v", err)
	}
	if cfg.Addr != "arke.example:6000" || !cfg.TLS || cfg.CACert != testCAPath {
		t.Fatalf("Arke overrides = %+v", cfg)
	}
	if cfg.TimeoutScale != 2.5 {
		t.Fatalf("TimeoutScale = %v, want 2.5", cfg.TimeoutScale)
	}
	if cfg.Broker.Host != "broker.internal" || cfg.Broker.Port != 5671 {
		t.Fatalf("broker address = %+v", cfg.Broker)
	}
	if cfg.Broker.Username != "override-user" || cfg.Broker.Password != "override-pass" {
		t.Fatalf("broker credentials = %+v", cfg.Broker)
	}
	if !cfg.Broker.TLS || cfg.Broker.AdminPort != 15671 {
		t.Fatalf("broker options = %+v", cfg.Broker)
	}
}

func TestLoadConfigRejectsInvalidInput(t *testing.T) {
	tests := []struct {
		name    string
		profile string
		env     map[string]string
		want    string
	}{
		{
			name:    "unknown capability",
			profile: strings.Replace(testProfile, `"queue.ttl"`, `"queue.typo"`, 1),
			want:    "unknown capability",
		},
		{
			name:    "missing name",
			profile: strings.Replace(testProfile, `"test-profile"`, `""`, 1),
			want:    "name is required",
		},
		{
			name:    "missing provider",
			profile: strings.Replace(testProfile, `"testprovider"`, `""`, 1),
			want:    "provider is required",
		},
		{
			name:    "bad port",
			profile: strings.Replace(testProfile, `"port": 5672`, `"port": 70000`, 1),
			want:    "out of range",
		},
		{
			name:    "unknown field",
			profile: strings.Replace(testProfile, `"provider": "testprovider",`, `"provider": "testprovider", "extra": true,`, 1),
			want:    "parsing profile",
		},
		{
			name:    "malformed JSON",
			profile: testProfile + "}",
			want:    "parsing profile",
		},
		{
			name:    "bad ARKE_TLS",
			profile: testProfile,
			env:     map[string]string{envTLS: "maybe"},
			want:    "parsing ARKE_TLS",
		},
		{
			name:    "bad port env",
			profile: testProfile,
			env:     map[string]string{envBrokerPort: "abc"},
			want:    "parsing ARKE_BROKER_PORT",
		},
		{
			name:    "zero timeout scale",
			profile: testProfile,
			env:     map[string]string{envTimeoutScale: "0"},
			want:    envTimeoutScale,
		},
		{
			name:    "negative timeout scale",
			profile: testProfile,
			env:     map[string]string{envTimeoutScale: "-1"},
			want:    envTimeoutScale,
		},
		{
			name:    "CA cert without TLS",
			profile: testProfile,
			env:     map[string]string{envCACert: testCAPath},
			want:    "requires ARKE_TLS=1",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := writeProfile(t, tc.profile)
			env := map[string]string{envProfile: path}
			maps.Copy(env, tc.env)
			_, err := loadConfigFrom(envMap(env))
			if err == nil {
				t.Fatal("loadConfigFrom succeeded, want error")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.want)
			}
		})
	}
}

func TestArkeProfileLoads(t *testing.T) {
	cfg, err := loadConfigFrom(envMap(map[string]string{}))
	if err != nil {
		t.Fatalf("loading default profile: %v", err)
	}
	if cfg.ProfileName != "amqp091" || cfg.Provider != "amqp091" {
		t.Fatalf("default profile = %q/%q", cfg.ProfileName, cfg.Provider)
	}
}

func TestCaseCatalogIsValid(t *testing.T) {
	seen := make(map[string]bool)
	for _, tc := range allCases() {
		if tc.id == "" || tc.name == "" || tc.run == nil {
			t.Fatalf("invalid case entry: %+v", tc)
		}
		testName := tc.testName()
		if seen[testName] {
			t.Fatalf("duplicate case test name %q", testName)
		}
		seen[testName] = true
		if tc.capability != "" && !isKnownCapability(tc.capability) {
			t.Fatalf("case %s declares unknown capability %q", testName, tc.capability)
		}
	}
}
