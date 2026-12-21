// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const vhostPath = "%2F"

type RabbitClient struct {
	baseURL  string
	username string
	password string
	hc       *http.Client
}

type named struct {
	Name string `json:"name"`
}

type statusError struct {
	method string
	path   string
	status int
	body   string
}

func (e *statusError) Error() string {
	return fmt.Sprintf("%s %s: status %d: %s", e.method, e.path, e.status, e.body)
}

func NewRabbitClient(baseURL, username, password string) *RabbitClient {
	return &RabbitClient{
		baseURL:  strings.TrimRight(baseURL, "/"),
		username: username,
		password: password,
		hc:       &http.Client{Timeout: 5 * time.Second},
	}
}

func NewRabbitClientFromEnv() *RabbitClient {
	host := envOr("ARKE_BROKER_HOSTNAME", "localhost")
	port := envOr("ARKE_BROKER_ADMIN_PORT", "15672")
	return NewRabbitClient(
		"http://"+host+":"+port,
		envOr("ARKE_BROKER_USERNAME", "guest"),
		envOr("ARKE_BROKER_PASSWORD", "guest"),
	)
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func (c *RabbitClient) request(ctx context.Context, method, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, nil)
	if err != nil {
		return fmt.Errorf("%s %s: %w", method, path, err)
	}
	req.SetBasicAuth(c.username, c.password)
	resp, err := c.hc.Do(req)
	if err != nil {
		return fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("%s %s: reading body: %w", method, path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &statusError{method: method, path: path, status: resp.StatusCode, body: strings.TrimSpace(string(body))}
	}
	if out != nil && len(body) > 0 {
		if err := json.Unmarshal(body, out); err != nil {
			return fmt.Errorf("decoding %s %s: %w", method, path, err)
		}
	}
	return nil
}

func (c *RabbitClient) delete(ctx context.Context, path string) error {
	err := c.request(ctx, http.MethodDelete, path, nil)
	var se *statusError
	if errors.As(err, &se) && se.status == http.StatusNotFound {
		return nil
	}
	return err
}

func (c *RabbitClient) getNames(ctx context.Context, path string) ([]string, error) {
	var items []named
	if err := c.request(ctx, http.MethodGet, path, &items); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(items))
	for _, item := range items {
		names = append(names, item.Name)
	}
	return names, nil
}

func (c *RabbitClient) CloseConnections(ctx context.Context) error {
	names, err := c.getNames(ctx, "/api/connections")
	if err != nil {
		return err
	}
	for _, name := range names {
		if err := c.delete(ctx, "/api/connections/"+url.PathEscape(name)); err != nil {
			return err
		}
	}
	return nil
}

func (c *RabbitClient) Reset(ctx context.Context) error {
	if err := c.CloseConnections(ctx); err != nil {
		return err
	}
	if err := c.deleteAll(ctx, "/api/policies/"+vhostPath, nil); err != nil {
		return err
	}
	if err := c.deleteAll(ctx, "/api/queues/"+vhostPath, nil); err != nil {
		return err
	}
	if err := c.deleteAll(ctx, "/api/exchanges/"+vhostPath, isBuiltinExchange); err != nil {
		return err
	}
	var leftovers []string
	for _, list := range []struct {
		path string
		skip func(string) bool
	}{
		{"/api/policies/" + vhostPath, nil},
		{"/api/queues/" + vhostPath, nil},
		{"/api/exchanges/" + vhostPath, isBuiltinExchange},
	} {
		names, err := c.getNames(ctx, list.path)
		if err != nil {
			return err
		}
		for _, name := range names {
			if list.skip != nil && list.skip(name) {
				continue
			}
			leftovers = append(leftovers, name)
		}
	}
	if len(leftovers) > 0 {
		return fmt.Errorf("reset left broker entities: %s", strings.Join(leftovers, ", "))
	}
	return nil
}

func (c *RabbitClient) deleteAll(ctx context.Context, listPath string, skip func(string) bool) error {
	names, err := c.getNames(ctx, listPath)
	if err != nil {
		return err
	}
	for _, name := range names {
		if skip != nil && skip(name) {
			continue
		}
		if err := c.delete(ctx, listPath+"/"+url.PathEscape(name)); err != nil {
			return err
		}
	}
	return nil
}

func isBuiltinExchange(name string) bool {
	return name == "" || strings.HasPrefix(name, "amq.")
}
