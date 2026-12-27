package ocifs

import (
	v1 "github.com/google/go-containerregistry/pkg/v1"

	"github.com/greatliontech/ocifs/internal/store"
)

// ErrCommitUnsupported refuses Commit on platforms without the POSIX upper
// dialect reader (docs/specs/writable.md non-goals).
// ErrInvalidUpperName refuses a store-managed upper name that is not a single
// printable path element (docs/specs/api.md REQ-api-mount-id).
const (
	ErrCommitUnsupported Error = "commit is not available on this platform: the POSIX upper dialect reader is linux/darwin; the windows arm lands with the ProjFS dialect"
	ErrInvalidUpperName  Error = store.ErrInvalidUpperName
)

// UpperBaseError reports that a store-managed named upper is already bound to
// a different base image digest (docs/specs/writable.md REQ-writable-base-binding).
type UpperBaseError = store.UpperBaseError

// LocalRef renders a committed image's digest as its acquirable
// reference under the store's local namespace (docs/specs/store.md
// REQ-store-local-images) — usable with Pull, mount.Mount, and Export
// like any reference, never touching the network.
func LocalRef(h v1.Hash) string {
	return store.LocalRef(h)
}

type CommitOption func(*commitReq)

type commitReq struct {
	upperDir  string
	upperName string
	platform  *v1.Platform
}

// CommitWithUpperDir commits the caller-supplied upper directory.
// The caller owns the base pairing (docs/specs/writable.md
// REQ-writable-base-binding).
func CommitWithUpperDir(dir string) CommitOption {
	return func(r *commitReq) {
		r.upperDir = dir
	}
}

// CommitWithNamedUpper commits a store-managed upper. Its base
// binding is validated against the resolved base image.
func CommitWithNamedUpper(name string) CommitOption {
	return func(r *commitReq) {
		r.upperName = name
	}
}

// CommitWithPlatform resolves the base with an explicit platform.
// Selection semantics match PullWithPlatform.
func CommitWithPlatform(p v1.Platform) CommitOption {
	return func(r *commitReq) {
		r.platform = &p
	}
}
