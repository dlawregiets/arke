module github.com/sassoftware/arke/opencode/instrumentation

go 1.25

// This is a side module that does NOT modify the arke module graph. It is
// intended to be imported from in-tree test files as needed (or copied in)
// when running race/leak instrumentation against arke packages.
require github.com/uber-go/goleak v1.3.0
