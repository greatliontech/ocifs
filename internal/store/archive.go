package store

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/types"

	"github.com/greatliontech/ocifs/internal/oci"
)

// ArchiveForm is the form of an archive a daemon's image store loads.
type ArchiveForm int

const (
	// DockerArchive is the form the daemon's classic image store
	// loads: a `manifest.json` naming the image's configuration at
	// `<hex>.json` and each layer at `<hex>/layer.tar`, no tag. The
	// image's identity there is its configuration's digest.
	DockerArchive ArchiveForm = iota
	// OCILayout is the form the daemon's containerd image store
	// loads: an OCI image layout, `oci-layout` and an `index.json`
	// naming the image's manifest, the manifest, configuration and
	// layers under `blobs/`. The image's identity there is the
	// manifest's digest, the acquisition's own.
	OCILayout
)

// Archive writes img as a daemon's image store loads it, in the form
// (REQ-api-archive): the configuration's and each layer's bytes as
// retained under oci/ — a pulled image's as the registry served
// them, compressed, which the daemon reads by the bytes' framing as
// the store's own unpack does, while a committed image's is its plain
// tar — and the identity the daemon reports for the form returned. The
// op row pins the image for the archive's span, a collection root
// while live (REQ-store-gc-collect), so every blob found before the
// first byte is written is read whole. An image a collection took
// before the pin, or condemned by a live sweep, fails the archive
// as gone (ErrGone), nothing written. The tar is the same bytes for
// the same image: entries in manifest order, root-owned, at the
// epoch. A failure after the first byte — the context's end, the
// writer's refusal — leaves the writer holding a partial archive,
// as any stream does.
func (s *Store) Archive(ctx context.Context, img *Image, w io.Writer, form ArchiveForm) (oci.Digest, error) {
	if s == nil || s.bk == nil {
		return oci.Digest{}, ErrNilStore
	}
	if img == nil {
		return oci.Digest{}, ErrNilImage
	}
	if w == nil {
		return oci.Digest{}, ErrNilWriter
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if form != DockerArchive && form != OCILayout {
		return oci.Digest{}, ErrInvalidArchiveForm
	}
	opClaim, err := s.BeginOp(ctx, opKindArchive, []oci.Digest{img.h}, nil)
	if err != nil {
		if errors.Is(err, ErrCondemned) {
			return oci.Digest{}, &GoneError{Kind: GoneCollected, Digest: img.h}
		}
		return oci.Digest{}, err
	}
	defer func() { _ = s.EndOp(context.WithoutCancel(ctx), opClaim) }()
	m, raw, err := s.retainedManifest(img.h)
	if err != nil {
		return oci.Digest{}, err
	}
	cfgDigest := oci.FromV1Hash(m.Config.Digest)
	blobs := []oci.Digest{cfgDigest}
	for _, l := range m.Layers {
		blobs = append(blobs, oci.FromV1Hash(l.Digest))
	}
	for _, h := range blobs {
		if _, err := os.Stat(s.ociBlobPath(h)); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return oci.Digest{}, &GoneError{Kind: GoneCollected, Digest: img.h, Blob: h}
			}
			return oci.Digest{}, err
		}
	}
	tw := tar.NewWriter(&ctxWriter{ctx: ctx, w: w})
	var id oci.Digest
	switch form {
	case DockerArchive:
		entry := struct {
			Config   string   `json:"Config"`
			RepoTags []string `json:"RepoTags"`
			Layers   []string `json:"Layers"`
		}{Config: cfgDigest.Hex + ".json"}
		for _, l := range m.Layers {
			entry.Layers = append(entry.Layers, l.Digest.Hex+"/layer.tar")
		}
		manifest, err := json.Marshal([]any{entry})
		if err != nil {
			return oci.Digest{}, err
		}
		if err := writeBytes(tw, "manifest.json", manifest); err != nil {
			return oci.Digest{}, err
		}
		if err := s.writeBlob(tw, entry.Config, img.h, cfgDigest); err != nil {
			return oci.Digest{}, err
		}
		writtenLayers := make(map[oci.Digest]struct{}, len(m.Layers))
		for i, l := range m.Layers {
			ld := oci.FromV1Hash(l.Digest)
			if _, seen := writtenLayers[ld]; seen {
				continue
			}
			writtenLayers[ld] = struct{}{}
			if err := s.writeBlob(tw, entry.Layers[i], img.h, ld); err != nil {
				return oci.Digest{}, err
			}
		}
		id = cfgDigest
	case OCILayout:
		mediaType := string(m.MediaType)
		if mediaType == "" {
			mediaType = string(types.OCIManifestSchema1)
		}
		// The descriptor names the image's platform from its
		// configuration, which a store filtering by platform reads.
		platform := map[string]any{"os": img.conf.OS, "architecture": img.conf.Architecture}
		if img.conf.Variant != "" {
			platform["variant"] = img.conf.Variant
		}
		if img.conf.OSVersion != "" {
			platform["os.version"] = img.conf.OSVersion
		}
		index, err := json.Marshal(map[string]any{
			"schemaVersion": 2,
			"manifests":     []map[string]any{{"mediaType": mediaType, "digest": img.h.String(), "size": len(raw), "platform": platform}},
		})
		if err != nil {
			return oci.Digest{}, err
		}
		if err := writeBytes(tw, "oci-layout", []byte(`{"imageLayoutVersion":"1.0.0"}`)); err != nil {
			return oci.Digest{}, err
		}
		if err := writeBytes(tw, "index.json", index); err != nil {
			return oci.Digest{}, err
		}
		if err := writeBytes(tw, "blobs/"+img.h.Algorithm+"/"+img.h.Hex, raw); err != nil {
			return oci.Digest{}, err
		}
		writtenBlobs := map[oci.Digest]struct{}{img.h: {}}
		for _, h := range blobs {
			if _, seen := writtenBlobs[h]; seen {
				continue
			}
			writtenBlobs[h] = struct{}{}
			if err := s.writeBlob(tw, "blobs/"+h.Algorithm+"/"+h.Hex, img.h, h); err != nil {
				return oci.Digest{}, err
			}
		}
		id = img.h
	}
	if err := tw.Close(); err != nil {
		return oci.Digest{}, err
	}
	return id, nil
}

// retainedManifest reads the manifest retained under oci/ at h, the
// bytes and their parse.
func (s *Store) retainedManifest(h oci.Digest) (*v1.Manifest, []byte, error) {
	raw, err := os.ReadFile(s.ociBlobPath(h))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, &GoneError{Kind: GoneCollected, Digest: h, Blob: h}
		}
		return nil, nil, err
	}
	m, err := v1.ParseManifest(bytes.NewReader(raw))
	if err != nil {
		return nil, nil, &ArtifactError{Kind: ArtifactInvalidManifest, Digest: h, detail: err.Error()}
	}
	return m, raw, nil
}

// writeBlob writes the retained blob at h as the archive entry name.
func (s *Store) writeBlob(tw *tar.Writer, name string, imgDigest, h oci.Digest) error {
	f, err := os.Open(s.ociBlobPath(h))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &GoneError{Kind: GoneCollected, Digest: imgDigest, Blob: h}
		}
		return err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	return writeEntry(tw, name, fi.Size(), func(w io.Writer) error {
		_, err := io.Copy(w, f)
		return err
	})
}

// writeBytes writes b as the archive entry name.
func writeBytes(tw *tar.Writer, name string, b []byte) error {
	return writeEntry(tw, name, int64(len(b)), func(w io.Writer) error {
		_, err := w.Write(b)
		return err
	})
}

// writeEntry writes one regular file of the archive, its directory
// implied: a mode of 0644, root-owned, no timestamp.
func writeEntry(tw *tar.Writer, name string, size int64, body func(io.Writer) error) error {
	if err := tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o644, Size: size, Format: tar.FormatPAX}); err != nil {
		return err
	}
	return body(tw)
}

// ctxWriter is a writer that refuses once the context ends, before
// the first byte and between a blob's writes alike.
type ctxWriter struct {
	ctx context.Context
	w   io.Writer
}

func (c *ctxWriter) Write(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.w.Write(p)
}
