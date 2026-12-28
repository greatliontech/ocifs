package ocifs

import (
	"archive/tar"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	v1 "github.com/google/go-containerregistry/pkg/v1"

	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/store"
)

const ociLayoutMarkerJSON = `{"imageLayoutVersion":"1.0.0"}`

// SourceKind classifies a local filesystem path probed by DetectSource
// without extracting archive streams or opening a store on disk.
type SourceKind uint8

const (
	// SourceNone reports a path that exists as neither an OCI Image
	// Layout directory nor a tar, gzip, or zstd archive file.
	SourceNone SourceKind = iota
	// SourceLayout reports a directory containing a regular oci-layout
	// file.
	SourceLayout
	// SourceArchive reports a regular file whose header matches a tar,
	// gzip, or zstd archive stream.
	SourceArchive
)

// String returns a stable symbolic name for k.
func (k SourceKind) String() string {
	switch k {
	case SourceNone:
		return "none"
	case SourceLayout:
		return "layout"
	case SourceArchive:
		return "archive"
	default:
		return "source_kind(" + strconv.FormatUint(uint64(k), 10) + ")"
	}
}

// DetectSource classifies path into SourceLayout, SourceArchive, or
// SourceNone without opening a store on disk or decompressing archive
// payloads, refusing empty paths with ErrEmptyPath and symbolic links
// at path or path/oci-layout with *ArtifactError{Kind: ArtifactSymlink}
// (api.md REQ-api-layout).
func DetectSource(path string) (SourceKind, error) {
	if strings.TrimSpace(path) == "" {
		return SourceNone, ErrEmptyPath
	}
	cleanPath := filepath.Clean(path)
	lfi, err := os.Lstat(cleanPath)
	if err != nil {
		return SourceNone, err
	}
	if lfi.Mode()&fs.ModeSymlink != 0 {
		return SourceNone, store.NewArtifactError(ArtifactSymlink, path, Digest{}, Digest{}, 0, nil, "")
	}
	if lfi.IsDir() {
		mfi, merr := os.Lstat(filepath.Join(cleanPath, "oci-layout"))
		if errors.Is(merr, fs.ErrNotExist) {
			return SourceNone, nil
		}
		if merr != nil {
			return SourceNone, merr
		}
		if mfi.Mode()&fs.ModeSymlink != 0 {
			return SourceNone, store.NewArtifactError(ArtifactSymlink, filepath.Join(path, "oci-layout"), Digest{}, Digest{}, 0, nil, "")
		}
		if mfi.Mode().IsRegular() {
			return SourceLayout, nil
		}
		return SourceNone, nil
	}
	if !lfi.Mode().IsRegular() {
		return SourceNone, nil
	}
	return detectRegularArchiveSource(cleanPath, path, lfi)
}

func detectRegularArchiveSource(cleanPath, displayPath string, wantLFI fs.FileInfo) (SourceKind, error) {
	f, err := os.Open(cleanPath)
	if err != nil {
		return SourceNone, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return SourceNone, err
	}
	if !st.Mode().IsRegular() || !os.SameFile(wantLFI, st) {
		return SourceNone, store.NewArtifactError(ArtifactSymlink, displayPath, Digest{}, Digest{}, 0, nil, "")
	}
	return detectArchiveHeader(f)
}

func detectArchiveHeader(r io.Reader) (SourceKind, error) {
	var hdr [512]byte
	n, err := io.ReadFull(r, hdr[:])
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return SourceNone, err
	}
	probe := hdr[:n]
	if oci.IsGzipMagic(probe) || oci.IsZstdMagic(probe) || oci.IsTarHeaderBlock(probe) {
		return SourceArchive, nil
	}
	return SourceNone, nil
}

// ReadLayout reads and cryptographically verifies an existing on-disk
// OCI Image Layout directory offline, refusing symbolic links anywhere
// in the layout tree and archive files, unwrapping a single-entry
// top-level wrapper index when present, and verifying index, child
// manifest, configuration, `<os>/<arch>[/<variant>]` platform
// consistency and uniqueness, and layer blob SHA-256 digests (api.md
// REQ-api-layout).
func ReadLayout(ctx context.Context, dir string) (*Index, error) {
	vIdx, err := store.ReadVerifiedLayoutDir(ctx, dir, false)
	if err != nil {
		return nil, err
	}
	return indexFromVerified(vIdx), nil
}

// ReadSource reads and cryptographically verifies a local OCI Image
// Layout directory, an OCI Image Layout tar, tar.gz, or tar.zst
// archive, or a docker save archive into an in-memory *Index without
// opening a store on disk, normalizing missing index descriptor
// platforms from child image configurations and skipping
// unknown/unknown attestation descriptors (api.md REQ-api-layout).
func ReadSource(ctx context.Context, path string) (*Index, error) {
	vIdx, err := store.ReadVerifiedSource(ctx, path)
	if err != nil {
		return nil, err
	}
	return indexFromVerified(vIdx), nil
}

type layoutBlobSpec struct {
	digest  Digest
	relPath string
	size    int64
	kind    ArtifactErrorKind
	open    func() (io.ReadCloser, error)
}

type preparedIndexLayout struct {
	rawIdx []byte
	algos  []string
	blobs  []layoutBlobSpec
}

func (i *Index) prepareIndexLayout() (*preparedIndexLayout, error) {
	rawIdx, err := i.idx.RawManifest()
	if err != nil {
		return nil, store.WrapArtifactCause(ArtifactInvalidIndex, "", i.digest, err)
	}
	if got := oci.SHA256Bytes(rawIdx); got != i.digest {
		return nil, store.NewArtifactError(ArtifactDigestMismatch, "index.json", i.digest, got, 0, nil, "")
	}
	im, err := v1.ParseIndexManifest(bytes.NewReader(rawIdx))
	if err != nil {
		return nil, store.NewArtifactError(ArtifactInvalidIndex, "index.json", i.digest, Digest{}, 0, nil, err.Error())
	}
	if len(im.Manifests) == 0 {
		return nil, store.NewArtifactError(ArtifactInvalidIndex, "index.json", i.digest, Digest{}, 0, nil, "index contains no manifests")
	}

	seenBlobs := make(map[Digest]int64)
	seenAlgos := make(map[string]bool)
	var algos []string
	var blobs []layoutBlobSpec

	addBlob := func(wantHash v1.Hash, wantSize int64, errKind ArtifactErrorKind, open func() (io.ReadCloser, error)) error {
		want := oci.FromV1Hash(wantHash)
		if !want.Valid() {
			return store.NewArtifactError(ArtifactMissingDigest, "", want, Digest{}, 0, nil, "")
		}
		relPath := want.Algorithm + "/" + want.Hex
		pathLabel := "blobs/" + relPath
		if wantSize < 0 {
			return store.NewArtifactError(ArtifactSizeMismatch, pathLabel, want, Digest{}, wantSize, nil, "negative descriptor size")
		}
		if prevSize, ok := seenBlobs[want]; ok {
			if prevSize != wantSize {
				return store.NewArtifactError(ArtifactSizeMismatch, pathLabel, want, Digest{}, wantSize, nil, "conflicting descriptor size")
			}
			return nil
		}
		seenBlobs[want] = wantSize
		if !seenAlgos[want.Algorithm] {
			seenAlgos[want.Algorithm] = true
			algos = append(algos, want.Algorithm)
		}
		blobs = append(blobs, layoutBlobSpec{
			digest:  want,
			relPath: relPath,
			size:    wantSize,
			kind:    errKind,
			open:    open,
		})
		return nil
	}

	for _, md := range im.Manifests {
		mdDigest := oci.FromV1Hash(md.Digest)
		if md.MediaType.IsIndex() {
			return nil, store.NewArtifactError(ArtifactNestedIndex, "", mdDigest, Digest{}, 0, nil, "")
		}
		if !mdDigest.Valid() {
			return nil, store.NewArtifactError(ArtifactMissingDigest, "", mdDigest, Digest{}, 0, nil, "")
		}
		img, err := i.idx.Image(md.Digest)
		if err != nil {
			return nil, store.WrapArtifactCause(ArtifactInvalidManifest, "", mdDigest, err)
		}
		rawMan, err := img.RawManifest()
		if err != nil {
			return nil, store.WrapArtifactCause(ArtifactInvalidManifest, "", mdDigest, err)
		}
		mdPath := "blobs/" + mdDigest.Algorithm + "/" + mdDigest.Hex
		if int64(len(rawMan)) != md.Size {
			return nil, store.NewArtifactError(ArtifactSizeMismatch, mdPath, mdDigest, Digest{}, md.Size, nil, "manifest byte length mismatch")
		}
		if gotMan := oci.SHA256Bytes(rawMan); gotMan != mdDigest {
			return nil, store.NewArtifactError(ArtifactDigestMismatch, mdPath, mdDigest, gotMan, 0, nil, "")
		}
		m, err := v1.ParseManifest(bytes.NewReader(rawMan))
		if err != nil {
			return nil, store.NewArtifactError(ArtifactInvalidManifest, mdPath, mdDigest, Digest{}, 0, nil, err.Error())
		}
		cfgDigest := oci.FromV1Hash(m.Config.Digest)
		if !cfgDigest.Valid() {
			return nil, store.NewArtifactError(ArtifactMissingDigest, "", cfgDigest, Digest{}, 0, nil, "")
		}
		rawCfg, err := img.RawConfigFile()
		if err != nil {
			return nil, store.WrapArtifactCause(ArtifactInvalidConfig, "", cfgDigest, err)
		}
		cfgPath := "blobs/" + cfgDigest.Algorithm + "/" + cfgDigest.Hex
		if int64(len(rawCfg)) != m.Config.Size {
			return nil, store.NewArtifactError(ArtifactSizeMismatch, cfgPath, cfgDigest, Digest{}, m.Config.Size, nil, "config byte length mismatch")
		}
		if gotCfg := oci.SHA256Bytes(rawCfg); gotCfg != cfgDigest {
			return nil, store.NewArtifactError(ArtifactDigestMismatch, cfgPath, cfgDigest, gotCfg, 0, nil, "")
		}
		layers, err := img.Layers()
		if err != nil {
			return nil, store.WrapArtifactCause(ArtifactInvalidLayer, "", mdDigest, err)
		}
		if len(layers) != len(m.Layers) {
			return nil, store.NewArtifactError(
				ArtifactInvalidManifest,
				mdPath,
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
				return nil, store.NewArtifactError(ArtifactNestedIndex, "", ldDigest, Digest{}, 0, nil, "")
			}
			lyr := layers[k]
			if err := addBlob(ld.Digest, ld.Size, ArtifactInvalidLayer, func() (io.ReadCloser, error) {
				return lyr.Compressed()
			}); err != nil {
				return nil, store.WrapArtifactCause(ArtifactInvalidLayer, "", ldDigest, err)
			}
		}
		if err := addBlob(m.Config.Digest, m.Config.Size, ArtifactInvalidConfig, func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(rawCfg)), nil
		}); err != nil {
			return nil, store.WrapArtifactCause(ArtifactInvalidConfig, cfgPath, cfgDigest, err)
		}
		if err := addBlob(md.Digest, md.Size, ArtifactInvalidManifest, func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(rawMan)), nil
		}); err != nil {
			return nil, store.WrapArtifactCause(ArtifactInvalidManifest, mdPath, mdDigest, err)
		}
	}

	slices.Sort(algos)
	slices.SortFunc(blobs, func(a, b layoutBlobSpec) int {
		return cmp.Compare(a.relPath, b.relPath)
	})
	return &preparedIndexLayout{
		rawIdx: rawIdx,
		algos:  algos,
		blobs:  blobs,
	}, nil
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

	prepared, err := i.prepareIndexLayout()
	if err != nil {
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
	for _, algo := range prepared.algos {
		if err := mkdirMode(filepath.Join(blobsDir, algo), 0o755); err != nil {
			return err
		}
	}

	ociLayoutBytes := []byte(ociLayoutMarkerJSON)
	if err := writeLayoutFile(filepath.Join(stageDir, "oci-layout"), "oci-layout", bytes.NewReader(ociLayoutBytes), ArtifactInvalidIndex, nil, int64(len(ociLayoutBytes))); err != nil {
		return err
	}

	for _, b := range prepared.blobs {
		pathLabel := "blobs/" + b.relPath
		rc, err := b.open()
		if err != nil {
			return store.WrapArtifactCause(b.kind, pathLabel, b.digest, err)
		}
		werr := writeLayoutFile(filepath.Join(blobsDir, filepath.FromSlash(b.relPath)), pathLabel, rc, b.kind, &b.digest, b.size)
		_ = rc.Close()
		if werr != nil {
			return store.WrapArtifactCause(b.kind, pathLabel, b.digest, werr)
		}
	}

	if err := writeLayoutFile(filepath.Join(stageDir, "index.json"), "index.json", bytes.NewReader(prepared.rawIdx), ArtifactInvalidIndex, nil, int64(len(prepared.rawIdx))); err != nil {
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

// WriteArchive streams this verified image index deterministically to w
// as an OCI Image Layout PAX tar archive framed with comp
// (CompressionNone, CompressionGzip, or CompressionZstd), validating
// preconditions and index structure before writing any byte and
// verifying every streamed blob's declared byte size and SHA-256 digest
// (api.md REQ-api-layout).
func (i *Index) WriteArchive(w io.Writer, comp Compression) error {
	if i == nil || i.idx == nil {
		return ErrNilIndex
	}
	if w == nil {
		return ErrNilWriter
	}
	switch comp {
	case CompressionNone, CompressionGzip, CompressionZstd:
	default:
		return ErrInvalidCompression
	}

	prepared, err := i.prepareIndexLayout()
	if err != nil {
		return err
	}

	return writeCompressedStream(w, comp, func(cw io.Writer) error {
		tw := tar.NewWriter(cw)
		epoch := time.Unix(0, 0).UTC()
		writeStaticReg := func(name string, body []byte) error {
			if err := tw.WriteHeader(&tar.Header{
				Name:     name,
				Typeflag: tar.TypeReg,
				Mode:     0o644,
				Size:     int64(len(body)),
				ModTime:  epoch,
				Format:   tar.FormatPAX,
			}); err != nil {
				return err
			}
			nw, err := tw.Write(body)
			if err != nil {
				return err
			}
			if nw != len(body) {
				return io.ErrShortWrite
			}
			return nil
		}
		writeDir := func(name string) error {
			return tw.WriteHeader(&tar.Header{
				Name:     name,
				Typeflag: tar.TypeDir,
				Mode:     0o755,
				ModTime:  epoch,
				Format:   tar.FormatPAX,
			})
		}

		if err := writeStaticReg("oci-layout", []byte(ociLayoutMarkerJSON)); err != nil {
			return err
		}
		if err := writeDir("blobs/"); err != nil {
			return err
		}
		for _, algo := range prepared.algos {
			if err := writeDir("blobs/" + algo + "/"); err != nil {
				return err
			}
		}
		for _, b := range prepared.blobs {
			entryName := "blobs/" + b.relPath
			rc, err := b.open()
			if err != nil {
				return store.WrapArtifactCause(b.kind, entryName, b.digest, err)
			}
			herr := tw.WriteHeader(&tar.Header{
				Name:     entryName,
				Typeflag: tar.TypeReg,
				Mode:     0o644,
				Size:     b.size,
				ModTime:  epoch,
				Format:   tar.FormatPAX,
			})
			if herr != nil {
				_ = rc.Close()
				return herr
			}
			cerr := copyVerifiedStream(tw, entryName, rc, b.kind, &b.digest, b.size)
			_ = rc.Close()
			if cerr != nil {
				return cerr
			}
		}
		if err := writeStaticReg("index.json", prepared.rawIdx); err != nil {
			return err
		}
		return tw.Close()
	})
}

func mkdirMode(dir string, perm fs.FileMode) error {
	if err := os.Mkdir(dir, perm); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	return os.Chmod(dir, perm)
}

func copyVerifiedStream(dst io.Writer, pathLabel string, r io.Reader, errKind ArtifactErrorKind, wantHash *Digest, wantSize int64) error {
	var wantDigest Digest
	if wantHash != nil {
		wantDigest = *wantHash
	}
	h := sha256.New()
	buf := make([]byte, 32<<10)
	var written int64
	for {
		nr, rerr := r.Read(buf)
		if nr > 0 {
			written += int64(nr)
			if written > wantSize {
				return store.NewArtifactError(ArtifactSizeMismatch, pathLabel, wantDigest, Digest{}, wantSize, nil, "exceeded declared size")
			}
			if wantHash != nil {
				_, _ = h.Write(buf[:nr])
			}
			nw, werr := dst.Write(buf[:nr])
			if werr != nil {
				return werr
			}
			if nw != nr {
				return io.ErrShortWrite
			}
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return store.WrapArtifactCause(errKind, pathLabel, wantDigest, rerr)
		}
	}
	if written != wantSize {
		return store.NewArtifactError(ArtifactSizeMismatch, pathLabel, wantDigest, Digest{}, wantSize, nil, "wrote "+strconv.FormatInt(written, 10)+" bytes")
	}
	if wantHash != nil {
		got := Digest{Algorithm: "sha256", Hex: hex.EncodeToString(h.Sum(nil))}
		if got != wantDigest {
			return store.NewArtifactError(ArtifactDigestMismatch, pathLabel, wantDigest, got, 0, nil, "")
		}
	}
	return nil
}

func writeLayoutFile(dst, pathLabel string, r io.Reader, errKind ArtifactErrorKind, wantHash *Digest, wantSize int64) error {
	if wantSize < 0 {
		var d Digest
		if wantHash != nil {
			d = *wantHash
		}
		return store.NewArtifactError(ArtifactSizeMismatch, pathLabel, d, Digest{}, wantSize, nil, "negative size")
	}
	f, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	if err := copyVerifiedStream(f, pathLabel, r, errKind, wantHash, wantSize); err != nil {
		_ = f.Close()
		return err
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
