// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

//go:build integration || failover || queue || stream

package integration

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/sassoftware/arke/tests/integration/catalog"
	"google.golang.org/grpc"
)

var (
	catalogEnabled   bool
	catalogClient    *catalog.RabbitClient
	catalogMu        sync.Mutex
	catalogOpen      []catalog.Entity
	catalogOpenTaken bool
	catalogErr       error
)

func TestMain(m *testing.M) {
	out := os.Getenv("ARKE_CATALOG_OUT")
	if out == "" {
		os.Exit(m.Run())
	}
	catalogEnabled = true
	catalogClient = catalog.NewRabbitClientFromEnv()
	code := m.Run()
	if err := finishCatalog(out); err != nil {
		fmt.Fprintln(os.Stderr, "catalog:", err)
		code = 1
	}
	os.Exit(code)
}

func finishCatalog(out string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	catalogMu.Lock()
	err := catalogErr
	open := slices.Clone(catalogOpen)
	taken := catalogOpenTaken
	catalogMu.Unlock()
	if err != nil {
		return err
	}
	if !taken {
		snap, err := catalogClient.Snapshot(ctx)
		if err != nil {
			return fmt.Errorf("open snapshot: %w", err)
		}
		open = snap
	}
	if err := catalogClient.CloseConnections(ctx); err != nil {
		return fmt.Errorf("closing connections: %w", err)
	}
	closed, err := stableSnapshot(ctx, catalogClient)
	if err != nil {
		return fmt.Errorf("closed snapshot: %w", err)
	}
	observed := catalog.Observed(
		os.Getenv("ARKE_CATALOG_TEST"),
		"rabbitmq",
		os.Getenv("ARKE_CATALOG_PROVIDER"),
		open,
		closed,
	)
	return catalog.WriteFile(out, observed)
}

func stableSnapshot(ctx context.Context, client *catalog.RabbitClient) ([]catalog.Entity, error) {
	deadline := time.Now().Add(5 * time.Second)
	var prev []catalog.Entity
	for {
		snap, err := client.Snapshot(ctx)
		if err != nil {
			return nil, err
		}
		if prev != nil && reflect.DeepEqual(prev, snap) {
			return snap, nil
		}
		if time.Now().After(deadline) {
			return snap, nil
		}
		prev = snap
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func captureOpen(ctx context.Context) {
	snapCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	snap, err := catalogClient.Snapshot(snapCtx)
	catalogMu.Lock()
	defer catalogMu.Unlock()
	if err != nil {
		if catalogErr == nil {
			catalogErr = fmt.Errorf("open snapshot: %w", err)
		}
		return
	}
	catalogOpenTaken = true
	catalogOpen = catalog.Union(catalogOpen, snap)
}

func catalogUnaryInterceptor(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	if catalogEnabled && catalog.IsDisconnectMethod(method) {
		captureOpen(ctx)
	}
	return invoker(ctx, method, req, reply, cc, opts...)
}
