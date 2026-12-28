package store

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/greatliontech/pando"

	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/projection"
)

// PlatformImage records a single platform's built or verified manifest
// digest inside an Index or LocalImageRecord.
type PlatformImage struct {
	Platform oci.Platform
	Digest   oci.Digest
}

// RefRecord describes a cached reference-to-digest resolution row in the
// store's refs keyspace (api.md REQ-api-inspect, store.md REQ-store-bookkeeping).
type RefRecord struct {
	Reference  string
	Registry   string
	Repository string
	Identifier string
	Digest     oci.Digest
}

// LocalImageRecord describes a committed or locally loaded image root in
// the store's localimages keyspace (api.md REQ-api-inspect, store.md
// REQ-store-bookkeeping).
type LocalImageRecord struct {
	Digest    oci.Digest
	Reference string
	Created   time.Time
	Platforms []PlatformImage
}

// UpperRecord describes a store-managed writable upper and its current
// held-lock active state (api.md REQ-api-inspect, store.md REQ-store-bookkeeping).
type UpperRecord struct {
	Name   string
	Base   oci.Digest
	Path   string
	Active bool
}

// MountStatus describes a registered mount row and its held-lock liveness
// verdict (api.md REQ-api-inspect, store.md REQ-store-bookkeeping).
type MountStatus struct {
	ID             string
	Live           bool
	ForeignVersion bool
	PID            int64
	Image          oci.Digest
	UpperName      string
	MountPoint     string
	Published      bool
	Report         projection.Report
}

func (s *Store) prepareRead(ctx context.Context) (context.Context, error) {
	if s == nil || s.bk == nil || s.bk.db == nil {
		return nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return ctx, nil
}

func (s *Store) walkKeyspace(ctx context.Context, keyspace string, fn func(k, v []byte) error) error {
	return s.bk.view(ctx, func(rtx *pando.Tx) error {
		ks, err := rtx.Tree(keyspace)
		if err != nil {
			return err
		}
		return walkTree(ks, fn)
	})
}

func parseRefRow(k, v []byte) (RefRecord, error) {
	reg, rest, ok1 := strings.Cut(string(k), "\x00")
	repo, ident, ok2 := strings.Cut(rest, "\x00")
	if !ok1 || !ok2 || reg == "" || repo == "" || ident == "" || strings.ContainsRune(ident, '\x00') {
		return RefRecord{}, ErrCorruptBookkeeping
	}
	sep := ":"
	if strings.Contains(ident, ":") {
		sep = "@"
	}
	refStr := reg + "/" + repo + sep + ident
	parsedRef, rerr := name.ParseReference(refStr, name.StrictValidation)
	if rerr != nil || !bytes.Equal(refKey(parsedRef), k) {
		return RefRecord{}, ErrCorruptBookkeeping
	}
	h, err := oci.ParseDigest(string(v))
	if err != nil {
		return RefRecord{}, ErrCorruptBookkeeping
	}
	return RefRecord{
		Reference:  refStr,
		Registry:   reg,
		Repository: repo,
		Identifier: ident,
		Digest:     h,
	}, nil
}

func compareRefRecord(a, b RefRecord) int {
	return cmp.Or(
		cmp.Compare(a.Registry, b.Registry),
		cmp.Compare(a.Repository, b.Repository),
		cmp.Compare(a.Identifier, b.Identifier),
	)
}

// Refs enumerates every cached reference resolution in deterministic
// (Registry, Repository, Identifier) order without mutating store state.
func (s *Store) Refs(ctx context.Context) ([]RefRecord, error) {
	ctx, err := s.prepareRead(ctx)
	if err != nil {
		return nil, err
	}
	out := []RefRecord{}
	err = s.walkKeyspace(ctx, ksRefs, func(k, v []byte) error {
		rec, rerr := parseRefRow(k, v)
		if rerr != nil {
			return rerr
		}
		out = append(out, rec)
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(out, compareRefRecord)
	return out, nil
}

func comparePlatformImage(a, b PlatformImage) int {
	return cmp.Or(
		cmp.Compare(
			oci.FormatPlatform(a.Platform.OS, a.Platform.Architecture, a.Platform.Variant),
			oci.FormatPlatform(b.Platform.OS, b.Platform.Architecture, b.Platform.Variant),
		),
		cmp.Compare(a.Platform.OS, b.Platform.OS),
		cmp.Compare(a.Platform.Architecture, b.Platform.Architecture),
		cmp.Compare(a.Platform.Variant, b.Platform.Variant),
		cmp.Compare(a.Platform.OSVersion, b.Platform.OSVersion),
		cmp.Compare(a.Digest.String(), b.Digest.String()),
	)
}

// LocalImages enumerates every current-version local image root in
// deterministic Digest order, skipping foreign-version rows as absent and
// inspecting retained OCI blobs outside the database read transaction.
func (s *Store) LocalImages(ctx context.Context) ([]LocalImageRecord, error) {
	ctx, err := s.prepareRead(ctx)
	if err != nil {
		return nil, err
	}
	out := []LocalImageRecord{}
	err = s.walkKeyspace(ctx, ksLocalImages, func(k, v []byte) error {
		h, ok := digestFromKey(k)
		if !ok || !h.Valid() {
			return ErrCorruptBookkeeping
		}
		if len(v) == 0 {
			return ErrCorruptBookkeeping
		}
		if v[0] != localImageVersion {
			return nil
		}
		r := binReader{buf: v[1:]}
		createdUnix, rerr := r.i64()
		if rerr != nil {
			return ErrCorruptBookkeeping
		}
		if derr := r.done(); derr != nil {
			return ErrCorruptBookkeeping
		}
		out = append(out, LocalImageRecord{
			Digest:    h,
			Reference: oci.LocalRef(h),
			Created:   time.Unix(createdUnix, 0).UTC(),
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(out, func(a, b LocalImageRecord) int {
		return cmp.Compare(a.Digest.String(), b.Digest.String())
	})
	for i := range out {
		plats, perr := s.inspectLocalImagePlatforms(ctx, out[i].Digest)
		if perr != nil {
			return nil, perr
		}
		out[i].Platforms = plats
	}
	return out, nil
}

func (s *Store) readInspectedBlob(ctx context.Context, want oci.Digest) ([]byte, bool, error) {
	raw, err := s.readRetainedVerifiedBlob(ctx, want, -1, maxLayoutMetadataBytes)
	if cerr := ctx.Err(); cerr != nil {
		return nil, false, cerr
	}
	if err != nil {
		return nil, false, nil
	}
	return raw, true, nil
}

func (s *Store) inspectLocalImagePlatforms(ctx context.Context, topDigest oci.Digest) ([]PlatformImage, error) {
	topRaw, found, err := s.readInspectedBlob(ctx, topDigest)
	if err != nil {
		return nil, err
	}
	if !found {
		return []PlatformImage{}, nil
	}
	kind, _, kerr := manifestKind(topRaw)
	if kerr != nil {
		return []PlatformImage{}, nil
	}
	if kind == kindManifest {
		pl, ok, cerr := s.parseManifestConfigPlatform(ctx, topRaw)
		if cerr != nil {
			return nil, cerr
		}
		if !ok {
			return []PlatformImage{}, nil
		}
		return []PlatformImage{{
			Platform: pl,
			Digest:   topDigest,
		}}, nil
	}
	im, perr := v1.ParseIndexManifest(bytes.NewReader(topRaw))
	if perr != nil {
		return []PlatformImage{}, nil
	}
	platforms := make([]PlatformImage, 0, len(im.Manifests))
	for _, desc := range im.Manifests {
		if cerr := ctx.Err(); cerr != nil {
			return nil, cerr
		}
		if isUnknownAttestationPlatform(desc.Platform) {
			continue
		}
		childDigest := oci.FromV1Hash(desc.Digest)
		var pl oci.Platform
		if hasRunnablePlatform(desc.Platform) {
			pl = oci.FromV1Platform(*desc.Platform)
			if pl.Variant == "" || pl.OSVersion == "" {
				cfgPl, ok, cerr := s.readChildConfigPlatform(ctx, childDigest)
				if cerr != nil {
					return nil, cerr
				}
				if ok && cfgPl.OS == pl.OS && cfgPl.Architecture == pl.Architecture {
					if pl.Variant == "" {
						pl.Variant = cfgPl.Variant
					}
					if pl.OSVersion == "" {
						pl.OSVersion = cfgPl.OSVersion
					}
				}
			}
		} else {
			var ok bool
			var cerr error
			pl, ok, cerr = s.readChildConfigPlatform(ctx, childDigest)
			if cerr != nil {
				return nil, cerr
			}
			if !ok {
				continue
			}
		}
		platforms = append(platforms, PlatformImage{
			Platform: pl,
			Digest:   childDigest,
		})
	}
	slices.SortFunc(platforms, comparePlatformImage)
	return platforms, nil
}

func (s *Store) readChildConfigPlatform(ctx context.Context, digest oci.Digest) (oci.Platform, bool, error) {
	raw, found, err := s.readInspectedBlob(ctx, digest)
	if err != nil || !found {
		return oci.Platform{}, false, err
	}
	kind, _, kerr := manifestKind(raw)
	if kerr != nil || kind != kindManifest {
		return oci.Platform{}, false, nil
	}
	return s.parseManifestConfigPlatform(ctx, raw)
}

func (s *Store) parseManifestConfigPlatform(ctx context.Context, manRaw []byte) (oci.Platform, bool, error) {
	m, perr := v1.ParseManifest(bytes.NewReader(manRaw))
	if perr != nil {
		return oci.Platform{}, false, nil
	}
	cfgRaw, found, err := s.readInspectedBlob(ctx, oci.FromV1Hash(m.Config.Digest))
	if err != nil || !found {
		return oci.Platform{}, false, err
	}
	cfg, cerr := v1.ParseConfigFile(bytes.NewReader(cfgRaw))
	if cerr != nil || !hasRunnablePlatform(&v1.Platform{OS: cfg.OS, Architecture: cfg.Architecture}) {
		return oci.Platform{}, false, nil
	}
	return oci.Platform{
		OS:           cfg.OS,
		Architecture: cfg.Architecture,
		Variant:      cfg.Variant,
		OSVersion:    cfg.OSVersion,
	}, true, nil
}

// Uppers enumerates every store-managed named upper in deterministic Name
// order, probing held-lock active state outside the database read
// transaction without creating or unlinking lock files under locks/.
func (s *Store) Uppers(ctx context.Context) ([]UpperRecord, error) {
	ctx, err := s.prepareRead(ctx)
	if err != nil {
		return nil, err
	}
	out := []UpperRecord{}
	err = s.walkKeyspace(ctx, ksUppers, func(k, v []byte) error {
		name := string(k)
		if !validMountID(name) {
			return ErrCorruptBookkeeping
		}
		base, herr := oci.ParseDigest(string(v))
		if herr != nil {
			return ErrCorruptBookkeeping
		}
		out = append(out, UpperRecord{
			Name: name,
			Base: base,
			Path: s.UpperDir(name),
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(out, func(a, b UpperRecord) int {
		return cmp.Compare(a.Name, b.Name)
	})
	for i := range out {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		out[i].Active = s.upperClaimHeld(out[i].Name)
	}
	return out, nil
}

func inspectMountStatusFromRow(id string, v []byte) (MountStatus, error) {
	rec, err := decodeValidatedMountRecord(v)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return MountStatus{
				ID:             id,
				ForeignVersion: true,
				Report:         projection.Report{Entries: []projection.ReportEntry{}},
			}, nil
		}
		return MountStatus{}, err
	}
	entries := make([]projection.ReportEntry, len(rec.Report.Entries))
	copy(entries, rec.Report.Entries)
	return MountStatus{
		ID:         id,
		PID:        rec.Owner.Pid,
		Image:      rec.Image,
		UpperName:  rec.UpperName,
		MountPoint: rec.Mountpoint,
		Published:  rec.Published,
		Report:     projection.Report{Entries: entries},
	}, nil
}

// Mounts enumerates every registered mount record in deterministic ID
// order, decoding rows inside a short read transaction and probing
// held-lock liveness outside it without creating or unlinking dead mount
// locks.
func (s *Store) Mounts(ctx context.Context) ([]MountStatus, error) {
	ctx, err := s.prepareRead(ctx)
	if err != nil {
		return nil, err
	}
	out := []MountStatus{}
	err = s.walkKeyspace(ctx, ksMounts, func(k, v []byte) error {
		id := string(k)
		if !validMountID(id) {
			return ErrCorruptBookkeeping
		}
		st, serr := inspectMountStatusFromRow(id, v)
		if serr != nil {
			return serr
		}
		out = append(out, st)
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(out, func(a, b MountStatus) int {
		return cmp.Compare(a.ID, b.ID)
	})
	for i := range out {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		out[i].Live = s.mountClaimHeld(out[i].ID)
	}
	return out, nil
}

// MountStatus returns the status and held-lock liveness verdict for a
// single mount id without creating or unlinking dead mount claim locks.
func (s *Store) MountStatus(ctx context.Context, id string) (MountStatus, error) {
	ctx, err := s.prepareRead(ctx)
	if err != nil {
		return MountStatus{}, err
	}
	if !validMountID(id) {
		return MountStatus{}, ErrInvalidMountID
	}
	var (
		st    MountStatus
		found bool
	)
	err = s.bk.view(ctx, func(rtx *pando.Tx) error {
		ks, err := rtx.Tree(ksMounts)
		if err != nil {
			return err
		}
		v, ok, err := ks.Get([]byte(id))
		if err != nil || !ok {
			return err
		}
		st, err = inspectMountStatusFromRow(id, v)
		if err != nil {
			return err
		}
		found = true
		return nil
	})
	if err != nil {
		return MountStatus{}, err
	}
	if !found {
		return MountStatus{}, ErrMountNotFound
	}
	st.Live = s.mountClaimHeld(id)
	return st, nil
}
