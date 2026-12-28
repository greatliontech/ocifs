# `ocifs`

[![Go Reference](https://pkg.go.dev/badge/github.com/greatliontech/ocifs.svg)](https://pkg.go.dev/github.com/greatliontech/ocifs)

Pure Go OCI image acquisition, verification seam, stateless registry client, crash-safe local caching, verified filesystem export, daemon archiving, containerless deterministic multi-platform image building, OCI layout reading/writing, symmetric local ingest, and cross-platform live filesystem mounting.

`ocifs` is split into two Go modules so consumers of the OCI store, registry client, builder, layout, verifier seam, export, and archive APIs carry zero filesystem-mount or CLI dependencies:

| Module | Purpose | Platform support |
| :--- | :--- | :--- |
| `github.com/greatliontech/ocifs` | OCI store, stateless `Registry` client, pull/resolve, verification seam, lazy signature carrier discovery, verified export, daemon archive, deterministic `BuildIndex`, `DetectSource` / `ReadSource` / `ReadLayout` / `WriteLayout` / `WriteArchive`, `Load` / `LoadIndex` / `Index`, store inspection (`Refs`, `LocalImages`, `Uppers`, `Mounts`, `MountStatus`), ambient keychain, GC, holds, and upper commit | `linux`, `darwin`, `freebsd`, `windows` (pure Go) |
| `github.com/greatliontech/ocifs/mount` | Live read-only and writable filesystem projections (`FUSE`, `FSKit`, `ProjFS`) and the `ocifs` CLI (`mount/cmd/ocifs`) | Linux (`FUSE` read-only & writable), macOS (`FSKit` read-only appex), Windows (`amd64`, `ProjFS` read-only) |

## Features

- **Crash-safe local OCI store:** Content-addressed blobs and OCI layout files paired with transactional [`pando`](https://github.com/greatliontech/pando) bookkeeping and [`oslock`](https://github.com/greatliontech/oslock) held-lock liveness. Interrupted writes, exports, or dead mounts recover automatically on store open or collection.
- **Stateless registry client and sanitized diagnostics:** `NewRegistry` and `OCIFS.Registry` provide `Resolve` (`HEAD`), paginated `ListTags`, `DiscoverCarriers`, and `Push` (with `PushWithForce` / `ErrTagTaken` protection) without requiring a store on disk. Remote failures report structured `*RegistryError` values (`ErrRegistry`, `ErrNotFound`) stripping raw HTTP bodies, headers, and URL passwords.
- **Consumer-owned verification seam:** [`WithVerifier`](https://pkg.go.dev/github.com/greatliontech/ocifs#WithVerifier) and monotonic per-call verifiers (`ResolveWithVerifier`, `PullWithVerifier`, `ExportWithVerifier`, `CommitWithVerifier`, `mount.WithVerifier`) run before any layer or export is materialized for a request (including cached references), receiving parsed top-level media type, index vs manifest classification, sorted platform child descriptors, and raw bytes. [`Registry.DiscoverCarriers`](https://pkg.go.dev/github.com/greatliontech/ocifs#Registry.DiscoverCarriers) yields Sigstore bundle referrers, cosign referrers, and legacy `.sig` tags lazily in deterministic order without pulling signature tooling into `ocifs`.
- **Confined, verified filesystem export:** Materializes unified OCI layer views through `*os.Root` so no path or symlink can escape the target directory. Files are copied out of the CAS rather than hardlinked, preserving CAS immutability. Verified exports check every entry and SHA-256 content digest, atomically healing tampered cache directories or failing closed with `ErrIntegrity` on corrupt CAS blobs.
- **Daemonless deterministic building, OCI layouts/archives, and symmetric local ingest:** `BuildIndex` assembles reproducible multi-platform `*Index` artifacts (`CompressionGzip`, `CompressionZstd`, `CompressionNone`, full `ImageConfig`, confined symlinks, and `EntryOverride` metadata) over scratch, remote digest-pinned bases, or local `*Index` bases. `DetectSource`, `ReadSource`, `ReadLayout`, `Index.WriteLayout`, and `Index.WriteArchive` inspect, read, and deterministically write OCI Image Layout directories and `.tar` / `.tar.gz` / `.tar.zst` or `docker save` archives offline without opening a store, while `OCIFS.Load`, `OCIFS.LoadIndex`, `OCIFS.Index`, and `Image.Index` move images symmetrically between archives/layouts, the local store (`LocalRef`), and remote registries.
- **Ambient Docker and Podman credentials:** `WithEnableDefaultKeychain`, `WithAuthSource`, `WithGetenv`, and standalone `NewKeychain` resolve `DOCKER_AUTH_CONFIG`, `DOCKER_CONFIG`, `REGISTRY_AUTH_FILE`, credential helpers with bounded output, and longest-segment-prefix matching.
- **Live mounts and copy-up commit (`ocifs/mount`):** Serve images as kernel-mounted filesystems with an explicit `mount.Report` recording every platform omission or alteration. On Linux, writable mounts (`WithUpperDir`, `WithNamedUpper`) support copy-up, whiteouts, opaque directories, and unprivileged ownership, xattr, and special-bit preservation, committable back to local OCI images via `OCIFS.Commit`.

## Installation

Requires Go `1.27.4` or newer.

```sh
# Core store, export, archive, build/publish, and verification seam
go get github.com/greatliontech/ocifs

# Optional: live filesystem mounting library
go get github.com/greatliontech/ocifs/mount

# Optional: CLI binary
go install github.com/greatliontech/ocifs/mount/cmd/ocifs@latest
```

## Quick Start

### Pull, verify, and export an image

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/greatliontech/ocifs"
)

func main() {
	ctx := context.Background()

	ofs, err := ocifs.New(
		ocifs.WithWorkDir("/var/lib/ocifs"),
		ocifs.WithEnableDefaultKeychain(),
		ocifs.WithVerifyCachedExports(),
		ocifs.WithVerifier(func(ctx context.Context, id ocifs.ResolvedIdentity) error {
			// Enforce your signature or digest allowlist policy here.
			return nil
		}),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer ofs.Close()

	img, err := ofs.Pull(ctx, "ghcr.io/example/tool:v1")
	if err != nil {
		log.Fatal(err)
	}

	hold, err := ofs.Hold(ctx, img)
	if err != nil {
		log.Fatal(err)
	}
	defer hold.Release(ctx)

	root, err := img.ExportVerified(ctx)
	if err != nil {
		log.Fatal(err)
	}

	data, err := os.ReadFile(filepath.Join(root, "etc", "os-release"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(data))
}
```

### Mount an image as a live filesystem (`ocifs/mount`)

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/greatliontech/ocifs"
	"github.com/greatliontech/ocifs/mount"
)

func main() {
	ofs, err := ocifs.New(
		ocifs.WithWorkDir("/var/lib/ocifs"),
		ocifs.WithEnableDefaultKeychain(),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer ofs.Close()

	im, err := mount.Mount(ofs, "ghcr.io/example/tool:v1",
		mount.WithContext(context.Background()),
		mount.WithTargetPath("/mnt/tool"),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer im.Unmount()

	fmt.Println("mounted", im.Digest(), "at", im.MountPoint())
	im.Wait()
}
```

### Build, write, and push a deterministic multi-platform OCI index

```go
idx, err := ocifs.BuildIndex(ctx, ocifs.BuildSpec{
	Config: ocifs.ImageConfig{
		Entrypoint:                []string{"/bin/app"},
		RequireEntrypointInLayers: true,
		Env:                       []string{"APP_ENV=prod"},
	},
	Compression: ocifs.CompressionGzip,
	Platforms: map[ocifs.Platform]ocifs.PlatformSpec{
		{OS: "linux", Architecture: "amd64"}: {
			Layers: []ocifs.LayerSource{{
				Dir:                "./dist/linux-amd64",
				Executables:        []string{"/bin/helper"},
				RequireExecutables: true,
			}},
		},
		{OS: "linux", Architecture: "arm64"}: {
			Layers: []ocifs.LayerSource{{
				Dir:                "./dist/linux-arm64",
				Executables:        []string{"/bin/helper"},
				RequireExecutables: true,
			}},
		},
	},
})
if err != nil {
	log.Fatal(err)
}
if err := idx.WriteLayout("./dist/oci-layout"); err != nil {
	log.Fatal(err)
}
reg := ocifs.NewRegistry(ocifs.WithEnableDefaultKeychain())
pushed, err := reg.Push(ctx, "ghcr.io/example/tool:v1.0.0", idx)
```

### CLI usage

```sh
# Mount an image until interrupted (SIGINT or SIGTERM unmounts cleanly)
ocifs -i ghcr.io/example/tool:v1 -m /mnt/tool -w /var/lib/ocifs -e anchor

# Collect unreachable blobs, cached exports, and dead mount state
ocifs gc -w /var/lib/ocifs --ignore-grace
```

## Documentation

- [Architecture guide](docs/architecture.md) — module boundaries, package DAG, on-disk store layout, held-lock liveness, export confinement, writable copy-up, and platform mount backends
- [API specification](docs/specs/api.md) — normative public API contract
- [Store specification](docs/specs/store.md) — layout, pull policies, bookkeeping keyspaces, locking, and garbage collection
- [Layer semantics](docs/specs/layer-semantics.md) — whiteouts, opaques, hardlinks, and path normalization
- [Export specification](docs/specs/export.md) — confinement, immutability, verification, and caching
- [Projection specification](docs/specs/projection.md) — read-only kernel projection and fidelity reports
- [Writable specification](docs/specs/writable.md) — upper dialect, copy-up, unprivileged overrides, and commit
- [Verification seam](docs/specs/verification-seam.md) — consumer-supplied trust enforcement boundary
- [Contributing](CONTRIBUTING.md) and [Security policy](SECURITY.md)

## License

Apache 2.0 — see [LICENSE](LICENSE).
