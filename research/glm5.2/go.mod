module github.com/sassoftware/arke/opencode

go 1.25

// Side module hosting audit-only fuzz targets and instrumentation.
// This module is NOT part of the arke binary; it exists purely to keep the
// arke source tree free of generated audit code while still allowing `go
// vet` / `go test -fuzz` to be run against the in-tree package mirror.
//
// The fuzz targets in opencode/fuzz/... are intended to be COPIED into the
// arke in-tree package directories (see opencode/build.sh) before running.
// The copies declare the destination package (e.g. `package amqp091` or
// `package util`) and therefore gain access to the in-tree package-private
// functions under test. The on-disk copies under opencode/fuzz/... are
// kept only as reference / corpus seeds; they do not compile against the
// arke module because the `internal/` import rule blocks them.
