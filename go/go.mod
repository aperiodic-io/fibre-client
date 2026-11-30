module github.com/aperiodic-io/precog-client/go

go 1.24.7

// (the toolchain CI builds and checks with: GO-2026-4971, a Windows dial advisory, is fixed
// in it; build with go1.26.11 or later)
toolchain go1.26.11

require (
	github.com/pierrec/lz4/v4 v4.1.33
	github.com/zeebo/xxh3 v1.1.0
)

require (
	github.com/klauspost/cpuid/v2 v2.2.10 // indirect
	golang.org/x/sys v0.30.0 // indirect
)
