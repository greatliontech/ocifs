# Store GC and export tests await first windows and darwin CI pass

`internal/store/gc_test.go`, `gc_transition_test.go`, and the portable
tests in `export_test.go` have been ungated (Unix-only stat/uid/chmod
export tests now live in `export_unix_test.go` under `//go:build unix`)
and all retired lock-file assertions in `gc_test.go` now go through
`requireRetired`. Cross-compilation passes for linux, darwin, freebsd,
and windows, while live execution on the macOS and Windows CI rows
awaits publication of `pando` and `oslock`.

Lands: when the ungated store GC and export tests execute green on the
windows and darwin CI rows after `docs/issues/public-pando-oslock-release.md`.
