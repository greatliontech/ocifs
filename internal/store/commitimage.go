//go:build linux || darwin

package store

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"time"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/types"

	"github.com/greatliontech/ocifs/internal/commit"
	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/upper"
)

// CommitUpper serializes the canonical diff of img and the upper at
// upperRoot, assembles the committed image — base layers plus the
// new uncompressed layer, config and manifest extended — under the
// store's ingest ordering, and returns the new image's digest,
// acquirable under the local namespace (REQ-writable-commit-image).
// No live mount is involved: the upper is read from disk as-is.
func (s *Store) CommitUpper(ctx context.Context, img *Image, upperRoot string) (oci.Digest, error) {
	if s == nil || s.bk == nil {
		return oci.Digest{}, ErrNilStore
	}
	if img == nil {
		return oci.Digest{}, ErrNilImage
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// A commit is an ingest under the lease, row-last
	// (REQ-store-single-writer): content blobs, descriptor, then the
	// localimages root row, all inside the leased span.
	tok, err := s.AcquireIngestLease(ctx)
	if err != nil {
		return oci.Digest{}, err
	}
	defer func() { _ = s.ReleaseIngestLease(context.WithoutCancel(ctx), tok) }()
	view, err := img.Unify()
	if err != nil {
		return oci.Digest{}, err
	}
	st, err := upper.Walk(upperRoot)
	if err != nil {
		return oci.Digest{}, err
	}
	layerBytes, layerDigest, err := commit.LayerBytes(view, st)
	if err != nil {
		return oci.Digest{}, err
	}

	baseManifest, _, err := s.retainedManifest(img.Hash())
	if err != nil {
		return oci.Digest{}, err
	}

	// Config: diff IDs and history extended. The uncompressed
	// layer's blob digest is its diff ID. No commit-time values —
	// a committed image is as deterministic as its layer.
	conf := oci.ToV1ConfigFile(img.ConfigFile())
	conf.RootFS.DiffIDs = append(conf.RootFS.DiffIDs, oci.ToV1Hash(layerDigest))
	conf.History = append(conf.History, v1.History{CreatedBy: "ocifs commit"})
	confBytes, err := json.Marshal(conf)
	if err != nil {
		return oci.Digest{}, err
	}
	confDigest := oci.SHA256Bytes(confBytes)

	manifest := v1.Manifest{
		SchemaVersion: 2,
		MediaType:     types.OCIManifestSchema1,
		Config: v1.Descriptor{
			MediaType: types.OCIConfigJSON,
			Size:      int64(len(confBytes)),
			Digest:    oci.ToV1Hash(confDigest),
		},
		Layers: append(append([]v1.Descriptor{}, baseManifest.Layers...), v1.Descriptor{
			MediaType: types.OCIUncompressedLayer,
			Size:      int64(len(layerBytes)),
			Digest:    oci.ToV1Hash(layerDigest),
		}),
		Annotations: baseManifest.Annotations,
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return oci.Digest{}, err
	}
	manifestDigest := oci.SHA256Bytes(manifestBytes)

	// Ingest order (REQ-store-ingest-order): every blob durable
	// before the descriptor names the manifest.
	s.ingestMu.Lock()
	defer s.ingestMu.Unlock()
	for _, blob := range []struct {
		h oci.Digest
		b []byte
	}{
		{layerDigest, layerBytes},
		{confDigest, confBytes},
		{manifestDigest, manifestBytes},
	} {
		if err := s.writeOCIBlob(blob.h, func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(blob.b)), nil
		}); err != nil {
			return oci.Digest{}, err
		}
	}
	if err := s.appendDescriptor(v1.Descriptor{
		MediaType: types.OCIManifestSchema1,
		Size:      int64(len(manifestBytes)),
		Digest:    oci.ToV1Hash(manifestDigest),
	}); err != nil {
		return oci.Digest{}, err
	}
	// The localimages row is the committed image's root
	// (REQ-store-gc-roots), written last like any root
	// (REQ-store-single-writer's row-last ordering).
	if err := s.bk.LocalImagePut(ctx, manifestDigest, time.Now().Unix()); err != nil {
		return oci.Digest{}, err
	}
	return manifestDigest, nil
}

// CommitNamedUpper is CommitUpper against a store-managed upper,
// validating its base binding first (REQ-writable-base-binding).
func (s *Store) CommitNamedUpper(ctx context.Context, img *Image, name string) (oci.Digest, error) {
	if s == nil || s.bk == nil {
		return oci.Digest{}, ErrNilStore
	}
	if img == nil {
		return oci.Digest{}, ErrNilImage
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !validMountID(name) {
		return oci.Digest{}, ErrInvalidUpperName
	}
	recorded, err := s.bk.UpperBinding(ctx, name)
	if err != nil {
		return oci.Digest{}, err
	}
	if recorded != img.Hash() {
		return oci.Digest{}, &UpperBaseError{Name: name, Recorded: recorded, Base: img.Hash()}
	}
	return s.CommitUpper(ctx, img, s.UpperDir(name))
}
