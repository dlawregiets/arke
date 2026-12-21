// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
)

const (
	defaultProfilePath = "profiles/amqp091.json"
	envProfile         = "ARKE_CONFORMANCE_PROFILE"
	envAddr            = "ARKE_ADDR"
	envTLS             = "ARKE_TLS"
	envCACert          = "ARKE_CA_CERT"
	envBrokerHost      = "ARKE_BROKER_HOST"
	envBrokerPort      = "ARKE_BROKER_PORT"
	envBrokerUser      = "ARKE_BROKER_USER"
	envBrokerPassword  = "ARKE_BROKER_PASSWORD" //nolint:gosec // environment variable name, not a credential
	envBrokerTLS       = "ARKE_BROKER_TLS"
	envBrokerAdminPort = "ARKE_BROKER_ADMIN_PORT"
	envTimeoutScale    = "ARKE_TIMEOUT_SCALE"
)

// BrokerConfig holds the broker defaults from a profile and the matching
// environment overrides.
type BrokerConfig struct {
	Host      string `json:"host"`
	Port      int    `json:"port"`
	Username  string `json:"username"`
	Password  string `json:"password"`
	TLS       bool   `json:"tls"`
	AdminPort int    `json:"admin_port"`
}

// Profile is the on-disk backend description.
type Profile struct {
	Name         string       `json:"name"`
	Provider     string       `json:"provider"`
	Broker       BrokerConfig `json:"broker"`
	Capabilities []string     `json:"capabilities"`
}

// Config is the resolved harness configuration.
type Config struct {
	Addr         string
	TLS          bool
	CACert       string
	TimeoutScale float64
	ProfileName  string
	Provider     string
	Broker       BrokerConfig
	Capabilities map[string]bool
}

var knownCapabilities = map[string]struct{}{
	"queue.dead-letter":            {},
	"queue.ttl":                    {},
	"queue.expires":                {},
	"queue.exclusive":              {},
	"queue.single-active-consumer": {},
	"queue.prefetch":               {},
	"queue.filters":                {},
	"queue.declare-only":           {},
	"queue.topic-exchange":         {},
	"stream.core":                  {},
	"stream.dedup":                 {},
	"stream.offset-first":          {},
	"stream.offset-continue":       {},
	"stream.offset-next":           {},
	"stream.offset-integer":        {},
	"stream.consumer-group":        {},
	"stream.source-stats":          {},
	"stats.message-count":          {},
	"stats.consumer-count":         {},
	"auth.reject-bad-credentials":  {},
}

func isKnownCapability(name string) bool {
	_, ok := knownCapabilities[name]
	return ok
}

type envLookup func(string) (string, bool)

func loadConfig() (Config, error) {
	return loadConfigFrom(os.LookupEnv)
}

func loadConfigFrom(lookup envLookup) (Config, error) {
	profilePath := defaultProfilePath
	if v, ok := lookup(envProfile); ok {
		profilePath = v
	}

	data, err := os.ReadFile(profilePath)
	if err != nil {
		return Config{}, fmt.Errorf("reading profile %s: %w", profilePath, err)
	}

	var profile Profile
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&profile); err != nil {
		return Config{}, fmt.Errorf("parsing profile %s: %w", profilePath, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return Config{}, fmt.Errorf("parsing profile %s: trailing content", profilePath)
	}

	if profile.Name == "" {
		return Config{}, fmt.Errorf("profile %s: name is required", profilePath)
	}
	if profile.Provider == "" {
		return Config{}, fmt.Errorf("profile %s: provider is required", profilePath)
	}

	capabilities := make(map[string]bool, len(profile.Capabilities))
	for _, capability := range profile.Capabilities {
		if !isKnownCapability(capability) {
			return Config{}, fmt.Errorf("profile %s: unknown capability %q", profilePath, capability)
		}
		capabilities[capability] = true
	}

	cfg := Config{
		Addr:         "localhost:50051",
		TimeoutScale: 1,
		ProfileName:  profile.Name,
		Provider:     profile.Provider,
		Broker:       profile.Broker,
		Capabilities: capabilities,
	}

	if err := applyEnvOverrides(&cfg, lookup); err != nil {
		return Config{}, err
	}

	if err := validateConfig(cfg); err != nil {
		return Config{}, fmt.Errorf("profile %s: %w", profilePath, err)
	}

	return cfg, nil
}

func applyEnvOverrides(cfg *Config, lookup envLookup) error {
	if v, ok := lookup(envAddr); ok {
		cfg.Addr = v
	}
	if v, ok := lookup(envTLS); ok {
		if err := parseBoolEnv(envTLS, v, &cfg.TLS); err != nil {
			return err
		}
	}
	if v, ok := lookup(envCACert); ok {
		cfg.CACert = v
	}
	if v, ok := lookup(envBrokerHost); ok {
		cfg.Broker.Host = v
	}
	if v, ok := lookup(envBrokerPort); ok {
		if err := parseIntEnv(envBrokerPort, v, &cfg.Broker.Port); err != nil {
			return err
		}
	}
	if v, ok := lookup(envBrokerUser); ok {
		cfg.Broker.Username = v
	}
	if v, ok := lookup(envBrokerPassword); ok {
		cfg.Broker.Password = v
	}
	if v, ok := lookup(envBrokerTLS); ok {
		if err := parseBoolEnv(envBrokerTLS, v, &cfg.Broker.TLS); err != nil {
			return err
		}
	}
	if v, ok := lookup(envBrokerAdminPort); ok {
		if err := parseIntEnv(envBrokerAdminPort, v, &cfg.Broker.AdminPort); err != nil {
			return err
		}
	}
	if v, ok := lookup(envTimeoutScale); ok {
		scale, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return fmt.Errorf("parsing %s: %w", envTimeoutScale, err)
		}
		if math.IsNaN(scale) || math.IsInf(scale, 0) || scale <= 0 {
			return fmt.Errorf("%s must be a finite number greater than 0", envTimeoutScale)
		}
		cfg.TimeoutScale = scale
	}
	return nil
}

func parseBoolEnv(name, value string, dst *bool) error {
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return fmt.Errorf("parsing %s: %w", name, err)
	}
	*dst = parsed
	return nil
}

func parseIntEnv(name, value string, dst *int) error {
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fmt.Errorf("parsing %s: %w", name, err)
	}
	*dst = parsed
	return nil
}

func validateConfig(cfg Config) error {
	if cfg.Addr == "" {
		return errors.New("address is required")
	}
	if !cfg.TLS && cfg.CACert != "" {
		// A CA certificate without TLS is harmless but almost always a mistake.
		return errors.New("ARKE_CA_CERT requires ARKE_TLS=1")
	}
	if cfg.Broker.Host == "" {
		return errors.New("broker host is required")
	}
	if cfg.Broker.Port < 1 || cfg.Broker.Port > 65535 {
		return fmt.Errorf("broker port %d is out of range", cfg.Broker.Port)
	}
	if cfg.Broker.AdminPort < 0 || cfg.Broker.AdminPort > 65535 {
		return fmt.Errorf("broker admin port %d is out of range", cfg.Broker.AdminPort)
	}
	return nil
}
