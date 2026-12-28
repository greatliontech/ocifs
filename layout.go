package ocifs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	v1 "github.com/google/go-containerregistry/pkg/v1"

	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/store"
)

// ReadLayout reads and cryptographically verifies an existing on-disk
// OCI Image Layout directory offline, refusing symbolic links anywhere
// in the layout tree, unwrapping a single-entry top-level wrapper index
// when present, and verifying index, child manifest, configuration,
// `<os>/<arch>[/<variant>]` platform consistency and uniqueness, and
// layer blob SHA-256 digests (api.md REQ-api-layout).
func ReadLayout(ctx context.Context, dir string) (*Index, error) {
	vIdx, err := store.ReadVerifiedLayoutDir(ctx, dir, false)
	if err != nil {
		return nil, err
	}
	return indexFromVerified(vIdx), nil
}

// WriteLayout atomically stages and writes this verified image index to
// a new OCI Image Layout directory at dir with 0755 directories and
// 0644 files, refusing pre-existing target paths and cleaning up
// staging directories on any failure (api.md REQ-api-layout).
func (i *Index) WriteLayout(dir string) error {
	if i == nil || i.idx == nil {
		return ErrNilIndex
	}
	if strings.TrimSpace(dir) == "" {
		return ErrEmptyPath
	}
	cleanDir := filepath.Clean(dir)
	if _, err := os.Lstat(cleanDir); err == nil {
		return &os.PathError{Op: "layout", Path: dir, Err: fs.ErrExist}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}

	parent := filepath.Dir(cleanDir)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return err
	}
	stageDir, err := os.MkdirTemp(parent, ".ocifs-layout-*")
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.RemoveAll(stageDir)
		}
	}()
	if err := os.Chmod(stageDir, 0o755); err != nil {
		return err
	}

	blobsDir := filepath.Join(stageDir, "blobs")
	if err := mkdirMode(blobsDir, 0o755); err != nil {
		return err
	}
	ociLayoutBytes := []byte(`{"imageLayoutVersion":"1.0.0"}`)
	if err := writeLayoutFile(filepath.Join(stageDir, "oci-layout"), bytes.NewReader(ociLayoutBytes), nil, int64(len(ociLayoutBytes))); err != nil {
		return err
	}

	rawIdx, err := i.idx.RawManifest()
	if err != nil {
		return store.WrapArtifactCause(ArtifactInvalidIndex, "", i.digest, err)
	}
	if got := oci.SHA256Bytes(rawIdx); got != i.digest {
		return store.NewArtifactError(ArtifactDigestMismatch, "index.json", i.digest, got, 0, nil, "")
	}
	im, err := v1.ParseIndexManifest(bytes.NewReader(rawIdx))
	if err != nil {
		return store.NewArtifactError(ArtifactInvalidIndex, "index.json", i.digest, Digest{}, 0, nil, err.Error())
	}
	if len(im.Manifests) == 0 {
		return store.NewArtifactError(ArtifactInvalidIndex, "index.json", i.digest, Digest{}, 0, nil, "index contains no manifests")
	}

	writtenBlobs := make(map[Digest]int64)
	writeBlob := func(wantHash v1.Hash, wantSize int64, open func() (io.ReadCloser, error)) error {
		want := oci.FromV1Hash(wantHash)
		if !want.Valid() {
			return store.NewArtifactError(ArtifactMissingDigest, "", want, Digest{}, 0, nil, "")
		}
		if wantSize < 0 {
			return store.NewArtifactError(ArtifactSizeMismatch, "", want, Digest{}, wantSize, nil, "negative descriptor size")
		}
		if prevSize, ok := writtenBlobs[want]; ok {
			if prevSize != wantSize {
				return store.NewArtifactError(ArtifactSizeMismatch, "", want, Digest{}, wantSize, nil, "conflicting descriptor size")
			}
			return nil
		}
		algoDir := filepath.Join(blobsDir, want.Algorithm)
		if err := mkdirMode(algoDir, 0o755); err != nil {
			return err
		}
		rc, err := open()
		if err != nil {
			return store.WrapArtifactCause(ArtifactInvalidLayer, "", want, err)
		}
		defer rc.Close()
		if err := writeLayoutFile(filepath.Join(algoDir, want.Hex), rc, &want, wantSize); err != nil {
			return err
		}
		writtenBlobs[want] = wantSize
		return nil
	}

	for _, md := range im.Manifests {
		mdDigest := oci.FromV1Hash(md.Digest)
		if md.MediaType.IsIndex() {
			return store.NewArtifactError(ArtifactNestedIndex, "", mdDigest, Digest{}, 0, nil, "")
		}
		img, err := i.idx.Image(md.Digest)
		if err != nil {
			return store.WrapArtifactCause(ArtifactInvalidManifest, "", mdDigest, err)
		}
		rawMan, err := img.RawManifest()
		if err != nil {
			return store.WrapArtifactCause(ArtifactInvalidManifest, "", mdDigest, err)
		}
		m, err := v1.ParseManifest(bytes.NewReader(rawMan))
		if err != nil {
			return store.NewArtifactError(ArtifactInvalidManifest, "", mdDigest, Digest{}, 0, nil, err.Error())
		}
		rawCfg, err := img.RawConfigFile()
		if err != nil {
			return store.WrapArtifactCause(ArtifactInvalidConfig, "", oci.FromV1Hash(m.Config.Digest), err)
		}
		layers, err := img.Layers()
		if err != nil {
			return store.WrapArtifactCause(ArtifactInvalidLayer, "", mdDigest, err)
		}
		if len(layers) != len(m.Layers) {
			return store.NewArtifactError(
				ArtifactInvalidManifest,
				"",
				mdDigest,
				Digest{},
				0,
				nil,
				"returned "+strconv.Itoa(len(layers))+" layers for "+strconv.Itoa(len(m.Layers))+" descriptors",
			)
		}
		for k, ld := range m.Layers {
			ldDigest := oci.FromV1Hash(ld.Digest)
			if ld.MediaType.IsIndex() {
				return store.NewArtifactError(ArtifactNestedIndex, "", ldDigest, Digest{}, 0, nil, "")
			}
			lyr := layers[k]
			if err := writeBlob(ld.Digest, ld.Size, func() (io.ReadCloser, error) {
				return lyr.Compressed()
			}); err != nil {
				return store.WrapArtifactCause(ArtifactInvalidLayer, "", ldDigest, err)
			}
		}
		if err := writeBlob(m.Config.Digest, m.Config.Size, func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(rawCfg)), nil
		}); err != nil {
			return store.WrapArtifactCause(ArtifactInvalidConfig, "", oci.FromV1Hash(m.Config.Digest), err)
		}
		if err := writeBlob(md.Digest, md.Size, func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(rawMan)), nil
		}); err != nil {
			return store.WrapArtifactCause(ArtifactInvalidManifest, "", mdDigest, err)
		}
	}

	if err := writeLayoutFile(filepath.Join(stageDir, "index.json"), bytes.NewReader(rawIdx), &i.digest, int64(len(rawIdx))); err != nil {
		return err
	}

	if _, err := os.Lstat(cleanDir); err == nil {
		return &os.PathError{Op: "layout", Path: dir, Err: fs.ErrExist}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := os.Rename(stageDir, cleanDir); err != nil {
		return err
	}
	committed = true
	return nil
}

func mkdirMode(dir string, perm fs.FileMode) error {
	if err := os.Mkdir(dir, perm); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	return os.Chmod(dir, perm)
}

func writeLayoutFile(dst string, r io.Reader, wantHash *Digest, wantSize int64) error {
	if wantSize < 0 {
		var d Digest
		if wantHash != nil {
			d = *wantHash
		}
		return store.NewArtifactError(ArtifactSizeMismatch, dst, d, Digest{}, wantSize, nil, "negative size")
	}
	f, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	h := sha256.New()
	var dstWriter io.Writer = f
	if wantHash != nil {
		dstWriter = io.MultiWriter(f, h)
	}
	written, copyErr := io.Copy(dstWriter, r)
	if copyErr != nil {
		_ = f.Close()
		var d Digest
		if wantHash != nil {
			d = *wantHash
		}
		return store.WrapArtifactCause(ArtifactInvalidLayer, "", d, copyErr)
	}
	if written != wantSize {
		_ = f.Close()
		var d Digest
		if wantHash != nil {
			d = *wantHash
		}
		return store.NewArtifactError(ArtifactSizeMismatch, dst, d, Digest{}, wantSize, nil, "wrote "+strconv.FormatInt(written, 10)+" bytes")
	}
	if wantHash != nil {
		got := Digest{Algorithm: "sha256", Hex: hex.EncodeToString(h.Sum(nil))}
		if got != *wantHash {
			_ = f.Close()
			return store.NewArtifactError(ArtifactDigestMismatch, dst, *wantHash, got, 0, nil, "")
		}
	}
	if err := f.Chmod(0o644); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
