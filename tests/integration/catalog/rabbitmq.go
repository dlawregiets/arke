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
	var connections []struct {
		Name  string `json:"name"`
		Vhost string `json:"vhost"`
	}
	if err := c.request(ctx, http.MethodGet, "/api/connections", &connections); err != nil {
		return err
	}
	for _, conn := range connections {
		if conn.Vhost != "/" {
			continue
		}
		if err := c.delete(ctx, "/api/connections/"+url.PathEscape(conn.Name)); err != nil {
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

type rawQueue struct {
	Name       string         `json:"name"`
	Type       string         `json:"type"`
	Durable    bool           `json:"durable"`
	AutoDelete bool           `json:"auto_delete"`
	Exclusive  bool           `json:"exclusive"`
	Arguments  map[string]any `json:"arguments"`
}

type rawExchange struct {
	Name       string         `json:"name"`
	Type       string         `json:"type"`
	Durable    bool           `json:"durable"`
	AutoDelete bool           `json:"auto_delete"`
	Internal   bool           `json:"internal"`
	Arguments  map[string]any `json:"arguments"`
}

type rawBinding struct {
	Source          string         `json:"source"`
	Destination     string         `json:"destination"`
	DestinationType string         `json:"destination_type"`
	RoutingKey      string         `json:"routing_key"`
	Arguments       map[string]any `json:"arguments"`
}

// Snapshot reads the declared queues, streams, exchanges and bindings in vhost
// "/" and returns them normalized and sorted.
func (c *RabbitClient) Snapshot(ctx context.Context) ([]Entity, error) {
	var queues []rawQueue
	if err := c.request(ctx, http.MethodGet, "/api/queues/"+vhostPath, &queues); err != nil {
		return nil, err
	}
	var exchanges []rawExchange
	if err := c.request(ctx, http.MethodGet, "/api/exchanges/"+vhostPath, &exchanges); err != nil {
		return nil, err
	}
	var bindings []rawBinding
	if err := c.request(ctx, http.MethodGet, "/api/bindings/"+vhostPath, &bindings); err != nil {
		return nil, err
	}

	entities := make([]Entity, 0, len(queues)+len(exchanges))
	byRaw := map[string]int{}
	for _, q := range queues {
		typ := q.Type
		if typ == "" {
			typ = "classic"
		}
		byRaw["queue\x00"+q.Name] = len(entities)
		entities = append(entities, Entity{
			Kind:        "queue",
			Name:        Normalize(q.Name),
			Type:        typ,
			Durable:     q.Durable,
			AutoDelete:  q.AutoDelete,
			Exclusive:   boolPtr(q.Exclusive),
			Arguments:   normalizedArgs(q.Arguments),
			Bindings:    []Binding{},
			ExampleName: q.Name,
		})
	}
	for _, e := range exchanges {
		if isBuiltinExchange(e.Name) {
			continue
		}
		byRaw["exchange\x00"+e.Name] = len(entities)
		entities = append(entities, Entity{
			Kind:        "exchange",
			Name:        Normalize(e.Name),
			Type:        e.Type,
			Durable:     e.Durable,
			AutoDelete:  e.AutoDelete,
			Internal:    boolPtr(e.Internal),
			Arguments:   normalizedArgs(e.Arguments),
			Bindings:    []Binding{},
			ExampleName: e.Name,
		})
	}
	for _, b := range bindings {
		if b.Source == "" {
			continue
		}
		idx, ok := byRaw[b.DestinationType+"\x00"+b.Destination]
		if !ok {
			continue
		}
		entities[idx].Bindings = append(entities[idx].Bindings, Binding{
			Source:          Normalize(b.Source),
			DestinationType: b.DestinationType,
			RoutingKey:      Normalize(b.RoutingKey),
			Arguments:       normalizedArgs(b.Arguments),
		})
	}
	for i := range entities {
		sortBindings(entities[i].Bindings)
	}
	sortEntities(entities)
	return entities, nil
}

func boolPtr(v bool) *bool { return &v }

func normalizedArgs(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	if out, ok := NormalizeValue(m).(map[string]any); ok {
		return out
	}
	return map[string]any{}
}
