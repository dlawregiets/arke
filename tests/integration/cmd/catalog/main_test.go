// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestParseTestList(t *testing.T) {
	out := "TestOne\nTestTwo\nExample_not_a_test\nok  github.com/x 0.1s\n"
	got := parseTestList(out)
	if !slices.Equal(got, []string{"TestOne", "TestTwo"}) {
		t.Fatalf("got %v", got)
	}
}

func TestIsSkipped(t *testing.T) {
	out := "=== RUN   TestX\n    x_test.go:1: skipped\n--- SKIP: TestX (0.00s)\nPASS\n"
	if !isSkipped(out, "TestX") {
		t.Fatal("expected skip")
	}
	if isSkipped(out, "TestY") {
		t.Fatal("wrong test")
	}
	if isSkipped("--- PASS: TestX (0.10s)\n", "TestX") {
		t.Fatal("pass is not skip")
	}
}

func TestOrphanFiles(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "TestOld.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "TestKept.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := orphanFiles(dir, []string{"TestKept", "TestNew"})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{"TestOld"}) {
		t.Fatalf("got %v", got)
	}
	got, err = orphanFiles(filepath.Join(dir, "missing"), []string{"TestKept"})
	if err != nil || len(got) != 0 {
		t.Fatalf("missing dir: got %v err %v", got, err)
	}
}
