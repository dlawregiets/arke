// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

// Command catalog captures, checks and diffs broker entity catalogs for the
// integration test suite.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/sassoftware/arke/tests/integration/catalog"
)

const defaultTestTimeout = "5m"

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) == 0 {
		usage()
		return 2
	}
	switch args[0] {
	case "capture":
		return runCatalog("capture", args[1:])
	case "check":
		return runCatalog("check", args[1:])
	case "diff":
		return runDiff(args[1:])
	default:
		usage()
		return 2
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: catalog capture|check [flags] | catalog diff -a <dir> -b <dir>")
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func runCatalog(mode string, args []string) int {
	fs := flag.NewFlagSet(mode, flag.ContinueOnError)
	provider := fs.String("provider", envOr("ARKE_CATALOG_PROVIDER", "amqp091"), "provider label")
	tags := fs.String("tags", "integration", "go build tags for the test binary")
	catalogDir := fs.String("catalog-dir", "", "catalog directory (default catalog/rabbitmq/<provider>)")
	testTimeout := fs.String("test-timeout", defaultTestTimeout, "per-test timeout")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if strings.Contains(*tags, "failover") {
		fmt.Fprintln(os.Stderr, "catalog: failover tests are not supported")
		return 2
	}
	timeout, err := time.ParseDuration(*testTimeout)
	if err != nil || timeout <= 0 {
		fmt.Fprintf(os.Stderr, "catalog: invalid -test-timeout %q\n", *testTimeout)
		return 2
	}
	if *catalogDir == "" {
		*catalogDir = filepath.Join("catalog", "rabbitmq", *provider)
	}
	if _, err := os.Stat("go.mod"); err != nil {
		fmt.Fprintln(os.Stderr, "catalog: run from tests/integration")
		return 2
	}

	tmp, err := os.MkdirTemp("", "arke-catalog-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "catalog: %v\n", err)
		return 2
	}
	defer os.RemoveAll(tmp)

	binary := filepath.Join(tmp, "integration.test")
	build := exec.Command("go", "test", "-c", "-tags", *tags, "-o", binary, ".")
	if out, err := build.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "catalog: building test binary: %v\n%s\n", err, out)
		return 2
	}
	listOut, err := exec.Command(binary, "-test.list", "^Test").CombinedOutput()
	if err != nil {
		fmt.Fprintf(os.Stderr, "catalog: listing tests: %v\n%s\n", err, listOut)
		return 2
	}
	tests := parseTestList(string(listOut))
	if len(tests) == 0 {
		fmt.Fprintln(os.Stderr, "catalog: no tests found")
		return 2
	}

	client := catalog.NewRabbitClientFromEnv()
	failed := false
	for _, name := range tests {
		resetCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := client.Reset(resetCtx)
		cancel()
		if err != nil {
			fmt.Fprintf(os.Stderr, "catalog: reset before %s: %v\n", name, err)
			return 2
		}
		observedPath := filepath.Join(tmp, name+".json")
		runCtx, cancel := context.WithTimeout(context.Background(), timeout+30*time.Second)
		testCmd := exec.CommandContext(runCtx, binary, "-test.run", "^"+name+"$", "-test.v", "-test.timeout", *testTimeout)
		testCmd.Env = append(os.Environ(),
			"ARKE_CATALOG_OUT="+observedPath,
			"ARKE_CATALOG_TEST="+name,
			"ARKE_CATALOG_PROVIDER="+*provider,
			"ARKE_CATALOG_MODE="+mode,
		)
		out, err := testCmd.CombinedOutput()
		cancel()
		output := string(out)
		if isSkipped(output, name) {
			fmt.Printf("SKIP %s\n", name)
			continue
		}
		if err != nil {
			fmt.Printf("FAIL %s\n%s\n", name, output)
			failed = true
			continue
		}
		observed, err := catalog.ReadFile(observedPath)
		if err != nil {
			fmt.Printf("FAIL %s: reading observation: %v\n", name, err)
			failed = true
			continue
		}
		targetPath := filepath.Join(*catalogDir, name+".json")
		if mode == "capture" {
			action, conflicts, err := catalog.MergeFile(targetPath, observed)
			if err != nil {
				fmt.Printf("FAIL %s: %v\n", name, err)
				failed = true
				continue
			}
			if len(conflicts) > 0 {
				for _, c := range conflicts {
					fmt.Printf("CONFLICT %s: %s\n", name, c)
				}
				failed = true
				continue
			}
			fmt.Printf("%s %s\n", strings.ToUpper(action), name)
			continue
		}
		committed, err := catalog.ReadFile(targetPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				fmt.Printf("DRIFT %s: no committed catalog\n", name)
			} else {
				fmt.Printf("DRIFT %s: %v\n", name, err)
			}
			failed = true
			continue
		}
		diffs := catalog.Diff(committed, observed)
		if len(diffs) == 0 {
			fmt.Printf("OK %s\n", name)
			continue
		}
		failed = true
		for _, d := range diffs {
			fmt.Printf("DRIFT %s: %s\n", name, d)
		}
	}

	orphans, err := orphanFiles(*catalogDir, tests)
	if err != nil {
		fmt.Fprintf(os.Stderr, "catalog: listing catalog dir: %v\n", err)
		return 2
	}
	for _, orphan := range orphans {
		if mode == "capture" {
			fmt.Printf("WARN orphan catalog file %s.json\n", orphan)
			continue
		}
		fmt.Printf("DRIFT %s: orphan catalog file\n", orphan)
		failed = true
	}
	if failed {
		return 1
	}
	return 0
}

var testNameRe = regexp.MustCompile(`^Test[A-Za-z0-9_]*$`)

func parseTestList(out string) []string {
	var tests []string
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if testNameRe.MatchString(line) {
			tests = append(tests, line)
		}
	}
	slices.Sort(tests)
	return tests
}

func isSkipped(output, name string) bool {
	re := regexp.MustCompile(`(?m)^--- SKIP: ` + regexp.QuoteMeta(name) + `\b`)
	return re.MatchString(output)
}

func orphanFiles(dir string, tests []string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	known := make(map[string]bool, len(tests))
	for _, t := range tests {
		known[t] = true
	}
	var orphans []string
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		name := strings.TrimSuffix(entry.Name(), ".json")
		if !known[name] {
			orphans = append(orphans, name)
		}
	}
	slices.Sort(orphans)
	return orphans, nil
}

func runDiff(args []string) int {
	fs := flag.NewFlagSet("diff", flag.ContinueOnError)
	dirA := fs.String("a", "", "first catalog directory")
	dirB := fs.String("b", "", "second catalog directory")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *dirA == "" || *dirB == "" {
		usage()
		return 2
	}
	a, err := loadCatalogDir(*dirA)
	if err != nil {
		fmt.Fprintf(os.Stderr, "catalog: %v\n", err)
		return 2
	}
	b, err := loadCatalogDir(*dirB)
	if err != nil {
		fmt.Fprintf(os.Stderr, "catalog: %v\n", err)
		return 2
	}
	var names []string
	seen := map[string]bool{}
	for _, m := range []map[string]*catalog.Catalog{a, b} {
		for name := range m {
			if !seen[name] {
				seen[name] = true
				names = append(names, name)
			}
		}
	}
	slices.Sort(names)
	for _, name := range names {
		ca, okA := a[name]
		cb, okB := b[name]
		switch {
		case okA && !okB:
			fmt.Printf("only in A: %s\n", name)
		case !okA && okB:
			fmt.Printf("only in B: %s\n", name)
		default:
			diffs := catalog.Diff(ca, cb)
			if len(diffs) == 0 {
				fmt.Printf("%s: identical\n", name)
				continue
			}
			fmt.Printf("%s:\n", name)
			for _, d := range diffs {
				fmt.Printf("  %s\n", d)
			}
		}
	}
	return 0
}

func loadCatalogDir(dir string) (map[string]*catalog.Catalog, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("reading catalog dir %s: %w", dir, err)
	}
	result := map[string]*catalog.Catalog{}
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		c, err := catalog.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, err
		}
		name := c.Test
		if name == "" {
			name = strings.TrimSuffix(entry.Name(), ".json")
		}
		result[name] = c
	}
	return result, nil
}
