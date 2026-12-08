# Publish `oslock`, `xaes`, and `pando` before pushing `ocifs`

`greatliontech/ocifs` is public on GitHub (`origin/main` at `v0.14.0`,
`mount/v0.13.1`), while local `main` carries local `replace` directives
in `go.mod`, `mount/go.mod`, and `go.work` pointing to sibling checkouts
of `greatliontech/oslock` (not yet published) and `greatliontech/pando`
(private repository, depending on private `greatliontech/xaes`).

Do not push local `ocifs` commits to `origin/main` until the dependency
chain is publicly fetchable from the Go module proxy and CI's
no-`replace` guard can pass.

## Pre-push checklist

1. Publish `greatliontech/oslock` on GitHub and let its release workflow
   mint a public `v0.x.y` tag.
2. Publish `greatliontech/xaes` on GitHub and let its release workflow
   mint a public `v0.x.y` tag.
3. Update `greatliontech/pando` to require the public `xaes` tag if
   needed, publish `greatliontech/pando` on GitHub, and let its release
   workflow mint a public `v0.x.y` tag.
4. In `ocifs`:
   - Remove the `replace` blocks from `go.mod`, `mount/go.mod`, and
     `go.work` (keeping `go.work` with `use (. ./mount)` only, or
     pinning `mount/go.mod` to the released root `ocifs` version).
   - Update `require` versions for `github.com/greatliontech/oslock` and
     `github.com/greatliontech/pando` (and indirect `xaes`/`hamt`) in
     `go.mod` and `mount/go.mod`, then run `GOWORK=off go mod tidy` and
     `GOWORK=off go -C mount mod tidy` (after root tag publication for
     standalone `mount`).
   - Run full `GOWORK=off go vet ./...`, `go -C mount vet ./...`,
     `go test -race ./...`, `go -C mount test -race ./...`, and
     `stipulator verify --no-test`.
   - Delete this issue file and its index entry in `docs/issues/README.md`.
5. Push `main` to `origin/main`, verify the `CI` workflow succeeds on
   Linux, macOS, and Windows (including the ungated store/layer tests),
   and let the automated release workflow mint the next tags.

Lands: user trigger when `oslock`, `xaes`, and `pando` are ready to be
published on GitHub.
