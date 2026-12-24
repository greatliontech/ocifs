package ocifs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	v1 "github.com/google/go-containerregistry/pkg/v1"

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
		return errors.New("layout: nil Index")
	}
	if strings.TrimSpace(dir) == "" {
		return errors.New("layout: empty target directory")
	}
	cleanDir := filepath.Clean(dir)
	if _, err := os.Lstat(cleanDir); err == nil {
		return fmt.Errorf("layout: target %s already exists: %w", dir, fs.ErrExist)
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
		return err
	}
	if got := sha256OfBytes(rawIdx); got != i.digest {
		return fmt.Errorf("layout: index digest mismatch: got %s, want %s", got, i.digest)
	}
	im, err := v1.ParseIndexManifest(bytes.NewReader(rawIdx))
	if err != nil {
		return fmt.Errorf("layout: parsing index manifest: %w", err)
	}
	if len(im.Manifests) == 0 {
		return errors.New("layout: index contains no manifests")
	}

	writtenBlobs := make(map[v1.Hash]int64)
	writeBlob := func(want v1.Hash, wantSize int64, open func() (io.ReadCloser, error)) error {
		if !store.ValidSHA256Hash(want) {
			return fmt.Errorf("layout: invalid blob digest %q", want)
		}
		if wantSize < 0 {
			return fmt.Errorf("layout: blob %s carries negative descriptor size %d", want, wantSize)
		}
		if prevSize, ok := writtenBlobs[want]; ok {
			if prevSize != wantSize {
				return fmt.Errorf("layout: blob %s size %d conflicts with previously written %d bytes", want, wantSize, prevSize)
			}
			return nil
		}
		algoDir := filepath.Join(blobsDir, want.Algorithm)
		if err := mkdirMode(algoDir, 0o755); err != nil {
			return err
		}
		rc, err := open()
		if err != nil {
			return err
		}
		defer rc.Close()
		if err := writeLayoutFile(filepath.Join(algoDir, want.Hex), rc, &want, wantSize); err != nil {
			return err
		}
		writtenBlobs[want] = wantSize
		return nil
	}

	for _, md := range im.Manifests {
		if md.MediaType.IsIndex() {
			return fmt.Errorf("layout: child %s is a nested index", md.Digest)
		}
		img, err := i.idx.Image(md.Digest)
		if err != nil {
			return fmt.Errorf("layout: child %s: %w", md.Digest, err)
		}
		rawMan, err := img.RawManifest()
		if err != nil {
			return fmt.Errorf("layout: child %s: %w", md.Digest, err)
		}
		m, err := v1.ParseManifest(bytes.NewReader(rawMan))
		if err != nil {
			return fmt.Errorf("layout: child %s: %w", md.Digest, err)
		}
		rawCfg, err := img.RawConfigFile()
		if err != nil {
			return fmt.Errorf("layout: child %s config: %w", md.Digest, err)
		}
		layers, err := img.Layers()
		if err != nil {
			return fmt.Errorf("layout: child %s layers: %w", md.Digest, err)
		}
		if len(layers) != len(m.Layers) {
			return fmt.Errorf("layout: child %s returned %d layers for %d descriptors", md.Digest, len(layers), len(m.Layers))
		}
		for k, ld := range m.Layers {
			if ld.MediaType.IsIndex() {
				return fmt.Errorf("layout: child %s layer %d carries index mediaType %q", md.Digest, k, ld.MediaType)
			}
			lyr := layers[k]
			if err := writeBlob(ld.Digest, ld.Size, func() (io.ReadCloser, error) {
				return lyr.Compressed()
			}); err != nil {
				return fmt.Errorf("layout: child %s layer %s: %w", md.Digest, ld.Digest, err)
			}
		}
		if err := writeBlob(m.Config.Digest, m.Config.Size, func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(rawCfg)), nil
		}); err != nil {
			return fmt.Errorf("layout: child %s config %s: %w", md.Digest, m.Config.Digest, err)
		}
		if err := writeBlob(md.Digest, md.Size, func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(rawMan)), nil
		}); err != nil {
			return fmt.Errorf("layout: child %s: %w", md.Digest, err)
		}
	}

	if err := writeLayoutFile(filepath.Join(stageDir, "index.json"), bytes.NewReader(rawIdx), &i.digest, int64(len(rawIdx))); err != nil {
		return err
	}

	if _, err := os.Lstat(cleanDir); err == nil {
		return fmt.Errorf("layout: target %s already exists: %w", dir, fs.ErrExist)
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

func writeLayoutFile(dst string, r io.Reader, wantHash *v1.Hash, wantSize int64) error {
	if wantSize < 0 {
		return fmt.Errorf("layout: invalid negative size %d", wantSize)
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
		return copyErr
	}
	if written != wantSize {
		_ = f.Close()
		return fmt.Errorf("wrote %d bytes, want %d", written, wantSize)
	}
	if wantHash != nil {
		got := v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(h.Sum(nil))}
		if got != *wantHash {
			_ = f.Close()
			return fmt.Errorf("digest mismatch: got %s, want %s", got, *wantHash)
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

func sha256OfBytes(b []byte) v1.Hash {
	sum := sha256.Sum256(b)
	return v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(sum[:])}
}
