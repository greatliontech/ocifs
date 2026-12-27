package ocifs

import (
	"context"

	"github.com/greatliontech/ocifs/internal/projection"
	"github.com/greatliontech/ocifs/internal/store"
)

// Report, ReportEntry, Disposition, and Reason expose the projection
// report surface so consumers can switch exhaustively on dispositions
// and symbolic reasons (projection.md REQ-proj-report).
type (
	Report      = projection.Report
	ReportEntry = projection.ReportEntry
	Disposition = projection.Disposition
	Reason      = projection.Reason
)

const (
	DispositionOmitted  = projection.DispositionOmitted
	DispositionAltered  = projection.DispositionAltered
	DispositionResidual = projection.DispositionResidual
)

const (
	ReasonSymlinkUnsupported  = projection.ReasonSymlinkUnsupported
	ReasonFIFOUnsupported     = projection.ReasonFIFOUnsupported
	ReasonDeviceUnsupported   = projection.ReasonDeviceUnsupported
	ReasonCaseCollision       = projection.ReasonCaseCollision
	ReasonKindUnknown         = projection.ReasonKindUnknown
	ReasonNameUnrepresentable = projection.ReasonNameUnrepresentable
	ReasonResidualForeignFile = projection.ReasonResidualForeignFile
)

// ErrNilStore refuses operations on a nil or uninitialized OCIFS handle.
// ErrInvalidMountID refuses a mount id that is not a single printable path
// element (api.md REQ-api-mount-id). ErrMountNotFound reports an absent
// mount record. ErrCorruptBookkeeping reports a malformed on-disk
// bookkeeping key or current-version record (api.md REQ-api-inspect).
const (
	ErrNilStore           Error = store.ErrNilStore
	ErrInvalidMountID     Error = store.ErrInvalidMountID
	ErrMountNotFound      Error = store.ErrMountNotFound
	ErrCorruptBookkeeping Error = store.ErrCorruptBookkeeping
)

// RefRecord describes a cached reference resolution in the store's refs
// keyspace: Reference (canonical `<registry>/<repository>:<tag>` or
// `<registry>/<repository>@<digest>`), Registry, Repository, Identifier,
// and resolved top-level Digest (api.md REQ-api-inspect).
type RefRecord = store.RefRecord

// LocalImageRecord describes a committed or locally loaded image root in
// the store's localimages keyspace: Digest, LocalRef Reference, UTC
// Created timestamp, and sorted retained Platforms (api.md REQ-api-inspect).
type LocalImageRecord = store.LocalImageRecord

// UpperRecord describes a store-managed named upper: Name, bound Base
// digest, upper dialect-tree Path, and held-lock Active state (api.md
// REQ-api-inspect).
type UpperRecord = store.UpperRecord

// MountStatus describes a registered mount record: ID, held-lock Live
// verdict, ForeignVersion flag, diagnostic owner PID, served Image digest,
// UpperName, MountPoint, report Published flag, and projection Report
// (api.md REQ-api-inspect).
type MountStatus = store.MountStatus

// Refs enumerates every cached reference resolution in deterministic
// (Registry, Repository, Identifier) order without mutating store state
// (api.md REQ-api-inspect).
func (o *OCIFS) Refs(ctx context.Context) ([]RefRecord, error) {
	if o == nil || o.store == nil {
		return nil, ErrNilStore
	}
	return o.store.Refs(ctx)
}

// LocalImages enumerates every current-version local image root in
// deterministic Digest order, skipping foreign-version rows as absent and
// inspecting retained OCI platform metadata outside the database read
// transaction (api.md REQ-api-inspect).
func (o *OCIFS) LocalImages(ctx context.Context) ([]LocalImageRecord, error) {
	if o == nil || o.store == nil {
		return nil, ErrNilStore
	}
	return o.store.LocalImages(ctx)
}

// Uppers enumerates every store-managed named upper in deterministic Name
// order, probing held-lock active state outside the database read
// transaction without creating or unlinking lock files under locks/ (api.md
// REQ-api-inspect).
func (o *OCIFS) Uppers(ctx context.Context) ([]UpperRecord, error) {
	if o == nil || o.store == nil {
		return nil, ErrNilStore
	}
	return o.store.Uppers(ctx)
}

// Mounts enumerates every registered mount record in deterministic ID
// order, probing held-lock liveness outside the database read transaction
// while preserving dead-mount reclamation deferral (api.md
// REQ-api-inspect).
func (o *OCIFS) Mounts(ctx context.Context) ([]MountStatus, error) {
	if o == nil || o.store == nil {
		return nil, ErrNilStore
	}
	return o.store.Mounts(ctx)
}

// MountStatus returns the status and held-lock liveness verdict for a
// single validated mount id without creating or unlinking dead mount claim
// locks (api.md REQ-api-inspect).
func (o *OCIFS) MountStatus(ctx context.Context, id string) (MountStatus, error) {
	if o == nil || o.store == nil {
		return MountStatus{}, ErrNilStore
	}
	return o.store.MountStatus(ctx, id)
}
