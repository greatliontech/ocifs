package ocifs

import "github.com/greatliontech/ocifs/internal/oci"

// LocalRef renders a committed image's digest as its acquirable
// reference under the store's local namespace (docs/specs/store.md
// REQ-store-local-images) — usable with Pull, mount.Mount, and Export
// like any reference, never touching the network.
func LocalRef(h Digest) string {
	return oci.LocalRef(h)
}

type CommitOption func(*commitReq)

type commitReq struct {
	upperDir  string
	upperName string
	platform  *Platform
	policy    *PullPolicy
	verifier  Verifier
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
func CommitWithPlatform(p Platform) CommitOption {
	return func(r *commitReq) {
		r.platform = &p
	}
}

// CommitWithPolicy overrides the store's pull policy when acquiring the
// base image for this commit call alone (api.md REQ-api-commit,
// store.md REQ-store-pull-policy). A store configured with PullNever
// refuses any stronger per-call policy with
// *PolicyError{Kind: PolicyHeldAtNever}.
func CommitWithPolicy(p PullPolicy) CommitOption {
	return func(r *commitReq) {
		r.policy = &p
	}
}

// CommitWithVerifier supplies an additional per-call Verifier executed
// monotonically after any store-configured Verifier when acquiring the
// base image for this commit call alone (api.md REQ-api-commit,
// verification-seam.md REQ-seam-optional). Post-commit re-acquisition
// of the newly committed local image runs only any store-configured
// Verifier.
func CommitWithVerifier(v Verifier) CommitOption {
	return func(r *commitReq) {
		r.verifier = v
	}
}
