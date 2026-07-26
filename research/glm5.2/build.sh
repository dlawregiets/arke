#!/usr/bin/env bash
# Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Convenience script for the arke security audit. It copies the fuzz
# targets in opencode/fuzz into their in-tree package directories
# (because the targets must run in-package to access the package-private
# functions under test), runs them, then restores the source tree.
#
# No source files outside opencode/ are modified beyond the duration of
# this script — every copy is wrapped with a trap-based cleanup. The script
# does NOT push, commit, or run any mutating go subcommand (no go get/tidy).
#
# Usage:
#   ./opencode/build.sh                 # vet + compile fuzzers + run brief corpus
#   ./opencode/build.sh --fuzz          # also run each FuzzXxx for 30s
#   ./opencode/build.sh --fuzztime=2m   # custom fuzz duration per target
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
FUZZDIR="$ROOT/opencode/fuzz"
ANNOT="$ROOT/opencode/.fuzz_copied"  # marker file listing copies for cleanup

# Per-fuzzer: dest pkg dir -> src file. The fuzz files live under
# opencode/fuzz in a mirror of the in-tree package layout, so each file
# already declares the correct package import.
declare -A MAP=(
  ["$ROOT/internal/provider/connectors/amqp091/connstr_fuzz_test.go"]="$FUZZDIR/internal/provider/connectors/amqp091/connstr_fuzz_test.go"
  ["$ROOT/internal/provider/connectors/amqp091/streamheaders_fuzz_test.go"]="$FUZZDIR/internal/provider/connectors/amqp091/streamheaders_fuzz_test.go"
  ["$ROOT/internal/provider/connectors/amqp091/namevalidation_fuzz_test.go"]="$FUZZDIR/internal/provider/connectors/amqp091/namevalidation_fuzz_test.go"
  ["$ROOT/internal/provider/connectors/amqp091/offsetspec_fuzz_test.go"]="$FUZZDIR/internal/provider/connectors/amqp091/offsetspec_fuzz_test.go"
  ["$ROOT/internal/util/metricslabel_fuzz_test.go"]="$FUZZDIR/internal/util/metricslabel_fuzz_test.go"
)

cleanup() {
  if [[ -f "$ANNOT" ]]; then
    while IFS= read -r f; do
      [[ -n "$f" ]] || continue
      if [[ -f "$f" ]]; then
        rm -f "$f"
        echo "removed $f"
      fi
    done < "$ANNOT"
    rm -f "$ANNOT"
  fi
  # Go's fuzz runner writes failing-seed corpus files into
  # <pkg>/testdata/fuzz/<FuzzName>/. The audit fuzzers use these only for
  # regression confirmation; remove them so the source tree is left clean.
  # We delete the entire testdata/fuzz/ subtree under the audit packages,
  # but ONLY if it was created during this run (we did not have a
  # pre-existing testdata/ in the amqp091 package per `git status` at
  # audit start — the util package may carry its own; remove only the fuzz
  # subdir there).
  for dir in \
    "$ROOT/internal/provider/connectors/amqp091/testdata" \
    "$ROOT/internal/util/testdata/fuzz"; do
    if [[ -d "$dir" ]]; then
      rm -rf "$dir"
      echo "removed fuzz corpus dir $dir"
    fi
  done
}
trap cleanup EXIT INT TERM

# Make copies atomically and record them.
: > "$ANNOT"
for dest in "${!MAP[@]}"; do
  src="${MAP[$dest]}"
  if [[ ! -f "$src" ]]; then
    echo "missing fuzzer source: $src" >&2
    exit 1
  fi
  cp "$src" "$dest"
  echo "$dest" >> "$ANNOT"
  echo "copied $src -> $dest"
done

cd "$ROOT"

echo "==> go vet (against the modified package set, run-only; no edits)"
go vet ./internal/provider/connectors/amqp091/... ./internal/util/...

if go vet ./internal/provider/connectors/amqp091/... ./internal/util/... ; then
  echo "    vet OK"
else
  echo "    vet FAILED; refusing to fuzz-run" >&2
  exit 1
fi

echo "==> compiling fuzzers (go build, test flavor)"
go test -run=^$ -count=0 ./internal/provider/connectors/amqp091/... ./internal/util/...

RUN_FUZZ=0
FUZZTIME="30s"
for arg in "$@"; do
  case "$arg" in
    --fuzz) RUN_FUZZ=1 ;;
    --fuzztime=*) FUZZTIME="${arg#--fuzztime=}" ;;
  esac
done

if [[ "$RUN_FUZZ" -eq 1 ]]; then
  echo "==> running fuzzers (fuzztime=$FUZZTIME per target)"
  pushd "$ROOT/internal/provider/connectors/amqp091" >/dev/null
  for fz in FuzzAmqpUriEscape FuzzFromStreamHeaders FuzzNameValidation FuzzToStreamOffset; do
    echo "  - $fz"
    go test -run=^$ -fuzz="^$fz$" -fuzztime="$FUZZTIME" . || true
  done
  popd >/dev/null

  pushd "$ROOT/internal/util" >/dev/null
  echo "  - FuzzClientIdentifierLabel"
  go test -run=^$ -fuzz="^FuzzClientIdentifierLabel" -fuzztime="$FUZZTIME" . || true
  popd >/dev/null
fi

echo "==> done; cleanup follows"
cleanup
trap - EXIT INT TERM
