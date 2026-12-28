# Contributing to `ocifs`

Thank you for considering contributing to `ocifs`.

## Prerequisites

- Go `1.27.4` or newer (`github.com/greatliontech/ocifs` is pure Go and builds with `CGO_ENABLED=0`, while running `go test -race` requires `CGO_ENABLED=1` and a C compiler)
- Supported platforms: `linux`, `darwin`, `freebsd`, and `windows` for the root `ocifs` and `cmd/ocifs` CLI modules, plus platform-native mount backends in `mount/` (`FUSE` on Linux, `FSKit` on macOS, `ProjFS` on Windows `amd64`)
- On Linux with AppArmor unprivileged user-namespace restrictions (such as Ubuntu 24.04), acceptance tests that enter a user namespace need `kernel.apparmor_restrict_unprivileged_userns=0`

## Running Checks Locally

All standard tests run with stock Go across all three modules:

```sh
# Format check
gofmt -l .

# Vet root module standalone and across supported OS targets
for os in linux darwin freebsd windows; do
  GOWORK=off GOOS=$os go vet ./...
done

# Vet mount module across supported mount targets
for os in linux darwin windows; do
  GOOS=$os go -C mount vet ./...
done

# Vet standalone CLI module across supported OS targets
for os in linux darwin freebsd windows; do
  GOOS=$os go -C cmd/ocifs vet ./...
done

# Run tests with the race detector
RAPID_NOFAILFILE=1 GOWORK=off go test -race -p 2 -timeout 25m -count=1 ./...
RAPID_NOFAILFILE=1 go -C mount test -race -p 2 -timeout 25m -count=1 ./...
RAPID_NOFAILFILE=1 go -C cmd/ocifs test -race -p 2 -timeout 25m -count=1 ./...

# Run fuzz targets (short smoke example)
go test -run=^$ -fuzz=^FuzzUnify$ -fuzztime=10s ./internal/layer
go test -run=^$ -fuzz=^FuzzDecodeLayer$ -fuzztime=10s ./internal/store
go test -run=^$ -fuzz=^FuzzDockerConfigAndAuthKey$ -fuzztime=10s .
go -C mount test -run=^$ -fuzz=^FuzzParseConfig$ -fuzztime=10s ./internal/fskitfs
go -C mount test -run=^$ -fuzz=^FuzzValidName$ -fuzztime=10s ./internal/projfsfs
```

## Module Boundaries

CI enforces strict separation across the three Go modules:

- Root `go.mod` and `go.sum` must never depend on mount or CLI packages (`go-fuse`, `fskit-go`, `projfs-go`, `purego`, `cobra`, `pflag`, `go-winio`).
- `mount/go.mod` and `mount/go.sum` must never depend on CLI packages (`cobra`, `pflag`, `mousetrap`).
- Non-test files in `cmd/ocifs/` must consume only `ocifs` and `ocifs/mount` domain surfaces without importing `go-containerregistry` directly.
- Published `go.mod`, `mount/go.mod`, `cmd/ocifs/go.mod`, and `go.work` files must not contain `replace` directives, and all four must agree on the Go toolchain version.

## Architecture, Specifications, and Contract Verification

Architectural rationale lives in [`docs/architecture.md`](docs/architecture.md), and normative contracts live under [`docs/specs/`](docs/specs/api.md) (including [`docs/specs/cli.md`](docs/specs/cli.md) for the standalone CLI).

In addition to stock Go checks, CI runs `stipulator` to verify `.stipulator/` requirement bindings against the codebase. Contributors do not need `stipulator` installed locally, and CI validates bindings on pull requests.

## Pull Requests

- Keep changes focused and well-tested. Bug fixes should include a regression test that fails before the fix.
- Follow [Conventional Commits](https://www.conventionalcommits.org/) (`feat:`, `fix:`, `perf:`, `docs:`, `refactor:`, `test:`, `chore:`) so automated releases stay accurate.
- Keep `go.mod` and `go.sum` tidy (`go mod tidy`) and avoid introducing third-party dependencies without prior discussion.
- Keep all package-level sentinel errors (exported and unexported, including in tests) as immutable string-backed `const` error types rather than mutable package-level `var`s.
- Keep `benchmarks/` and `.gomutant/` out of version control (both are listed in `.gitignore`).
