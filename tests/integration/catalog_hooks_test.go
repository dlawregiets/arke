// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

//go:build integration && catalogtest

package integration

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sassoftware/arke/tests/integration/catalog"
)

func TestCaptureOpenSurvivesCanceledRPCContext(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.EscapedPath() {
		case "/api/queues/%2F", "/api/exchanges/%2F", "/api/bindings/%2F":
			_, _ = w.Write([]byte("[]"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	prevClient, prevEnabled := catalogClient, catalogEnabled
	defer func() {
		catalogClient, catalogEnabled = prevClient, prevEnabled
	}()
	catalogClient = catalog.NewRabbitClient(srv.URL, "guest", "guest")
	catalogEnabled = true
	catalogMu.Lock()
	catalogErr = nil
	catalogOpenTaken = false
	catalogOpen = nil
	catalogMu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	captureOpen(ctx)

	catalogMu.Lock()
	defer catalogMu.Unlock()
	if !catalogOpenTaken {
		t.Fatal("no open snapshot taken")
	}
	if catalogErr != nil {
		t.Fatalf("snapshot failed: %v", catalogErr)
	}
}
