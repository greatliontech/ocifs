package store

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/google/uuid"
	"github.com/klauspost/compress/zstd"

	"github.com/greatliontech/ocifs/internal/atomicfile"
	"github.com/greatliontech/ocifs/internal/oci"
)

const (
	maxLayoutMetadataBytes    int64 = 16 << 20
	maxLoadArchiveEntries     int   = 16384
	maxLoadEntryBytes         int64 = 4 << 30
	maxLoadTotalBytes         int64 = 8 << 30
	maxLoadHeaderBytes        int64 = 64 << 20
	maxUncompressedLayerBytes int64 = 4 << 30
)

// ValidateContainerSymlinkTarget checks that target (for a symlink at
// clean relative slash path entrySlash inside container `/`) contains
// no NUL or backslash bytes and never traverses above `/` via `..`.
// It returns path.Clean(target).
func ValidateContainerSymlinkTarget(entrySlash, target string) (string, error) {
	if target == "" {
		return "", &ArtifactError{Kind: ArtifactSymlink, Path: entrySlash, detail: "empty symlink target"}
	}
	if strings.ContainsAny(target, "\\\x00") {
		return "", &ArtifactError{Kind: ArtifactSymlink, Path: entrySlash, detail: "symlink target contains invalid character"}
	}
	var depth int
	var rest string
	if strings.HasPrefix(target, "/") {
		depth = 0
		rest = strings.TrimPrefix(target, "/")
	} else {
		parent := path.Dir(entrySlash)
		if parent != "." && parent != "" {
			depth = strings.Count(parent, "/") + 1
		}
		rest = target
	}
	for seg := range strings.SplitSeq(rest, "/") {
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." {
			if depth == 0 {
				return "", &ArtifactError{Kind: ArtifactPathTraversal, Path: entrySlash, detail: "symlink escapes container root"}
			}
			depth--
			continue
		}
		depth++
	}
	return path.Clean(target), nil
}

// VerifiedLayer is an immutable, digest- and DiffID-verified in-memory
// OCI layer implementing v1.Layer.
type VerifiedLayer struct {
	comp      []byte
	digest    v1.Hash
	diffID    v1.Hash
	mediaType types.MediaType
}

// NewVerifiedLayer constructs an immutable VerifiedLayer from
// pre-verified compressed bytes, compressed digest, uncompressed
// DiffID, and media type.
func NewVerifiedLayer(comp []byte, digest, diffID oci.Digest, mt types.MediaType) *VerifiedLayer {
	return &VerifiedLayer{
		comp:      comp,
		digest:    oci.ToV1Hash(digest),
		diffID:    oci.ToV1Hash(diffID),
		mediaType: mt,
	}
}

func (l *VerifiedLayer) Digest() (v1.Hash, error) { return l.digest, nil }
func (l *VerifiedLayer) DiffID() (v1.Hash, error) { return l.diffID, nil }
func (l *VerifiedLayer) Compressed() (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(l.comp)), nil
}
func (l *VerifiedLayer) Size() (int64, error) { return int64(len(l.comp)), nil }
func (l *VerifiedLayer) MediaType() (types.MediaType, error) {
	return l.mediaType, nil
}

func (l *VerifiedLayer) Uncompressed() (io.ReadCloser, error) {
	rc, _, err := openDecompressedBytes(l.comp)
	return rc, err
}

// VerifiedImage is an immutable, digest-verified in-memory OCI image
// implementing v1.Image.
type VerifiedImage struct {
	rawManifest []byte
	manifest    *v1.Manifest
	digest      v1.Hash
	mediaType   types.MediaType
	rawConfig   []byte
	config      *v1.ConfigFile
	layers      []v1.Layer
	byDigest    map[v1.Hash]v1.Layer
	byDiffID    map[v1.Hash]v1.Layer
}

func (img *VerifiedImage) Layers() ([]v1.Layer, error)         { return slices.Clone(img.layers), nil }
func (img *VerifiedImage) MediaType() (types.MediaType, error) { return img.mediaType, nil }
func (img *VerifiedImage) Size() (int64, error)                { return int64(len(img.rawManifest)), nil }
func (img *VerifiedImage) ConfigName() (v1.Hash, error)        { return img.manifest.Config.Digest, nil }
func (img *VerifiedImage) ConfigFile() (*v1.ConfigFile, error) { return img.config.DeepCopy(), nil }
func (img *VerifiedImage) RawConfigFile() ([]byte, error)      { return bytes.Clone(img.rawConfig), nil }
func (img *VerifiedImage) Digest() (v1.Hash, error)            { return img.digest, nil }
func (img *VerifiedImage) Manifest() (*v1.Manifest, error)     { return img.manifest.DeepCopy(), nil }
func (img *VerifiedImage) RawManifest() ([]byte, error)        { return bytes.Clone(img.rawManifest), nil }

func (img *VerifiedImage) LayerByDigest(h v1.Hash) (v1.Layer, error) {
	if l, ok := img.byDigest[h]; ok {
		return l, nil
	}
	return nil, &ArtifactError{Kind: ArtifactInvalidLayer, Digest: oci.FromV1Hash(h), detail: "layer not found in image"}
}

func (img *VerifiedImage) LayerByDiffID(h v1.Hash) (v1.Layer, error) {
	if l, ok := img.byDiffID[h]; ok {
		return l, nil
	}
	return nil, &ArtifactError{Kind: ArtifactDiffIDMismatch, Digest: oci.FromV1Hash(h), detail: "layer diff_id not found in image"}
}

// PlatformEntry pairs a resolved platform with its child manifest
// digest inside a VerifiedIndex.
type PlatformEntry struct {
	Platform oci.Platform
	Digest   oci.Digest
}

// VerifiedIndex is an immutable, cryptographically verified in-memory
// OCI image index implementing v1.ImageIndex.
type VerifiedIndex struct {
	rawIndex  []byte
	index     *v1.IndexManifest
	digest    v1.Hash
	mediaType types.MediaType
	images    map[v1.Hash]v1.Image
	entries   []PlatformEntry
	manifests []PlatformEntry
}

func (idx *VerifiedIndex) MediaType() (types.MediaType, error) { return idx.mediaType, nil }
func (idx *VerifiedIndex) Digest() (v1.Hash, error)            { return idx.digest, nil }
func (idx *VerifiedIndex) Hash() oci.Digest                    { return oci.FromV1Hash(idx.digest) }
func (idx *VerifiedIndex) Size() (int64, error)                { return int64(len(idx.rawIndex)), nil }
func (idx *VerifiedIndex) IndexManifest() (*v1.IndexManifest, error) {
	return idx.index.DeepCopy(), nil
}
func (idx *VerifiedIndex) RawManifest() ([]byte, error) { return bytes.Clone(idx.rawIndex), nil }

func (idx *VerifiedIndex) Image(h v1.Hash) (v1.Image, error) {
	if img, ok := idx.images[h]; ok {
		return img, nil
	}
	return nil, &ArtifactError{Kind: ArtifactInvalidManifest, Digest: oci.FromV1Hash(h), detail: "manifest not found in index"}
}

func (idx *VerifiedIndex) ImageIndex(h v1.Hash) (v1.ImageIndex, error) {
	return nil, &ArtifactError{Kind: ArtifactNestedIndex, Digest: oci.FromV1Hash(h)}
}

// Entries returns the index's platform entries sorted in canonical
// `<os>/<arch>[/<variant>]` order.
func (idx *VerifiedIndex) Entries() []PlatformEntry {
	return slices.Clone(idx.entries)
}

// Manifests returns the index's platform entries in wire index-manifest
// declaration order.
func (idx *VerifiedIndex) Manifests() []PlatformEntry {
	return slices.Clone(idx.manifests)
}

// Platforms returns the index's platforms in canonical sorted order.
func (idx *VerifiedIndex) Platforms() []oci.Platform {
	out := make([]oci.Platform, len(idx.entries))
	for i, e := range idx.entries {
		out[i] = e.Platform
	}
	return out
}

func openDecompressedBytes(comp []byte) (io.ReadCloser, types.MediaType, error) {
	if oci.IsGzipMagic(comp) {
		gr, err := gzip.NewReader(bytes.NewReader(comp))
		if err != nil {
			return nil, "", &ArtifactError{Kind: ArtifactInvalidLayer, detail: "invalid gzip layer stream: " + err.Error()}
		}
		return gr, types.OCILayer, nil
	}
	if oci.IsZstdMagic(comp) {
		zr, err := zstd.NewReader(bytes.NewReader(comp), zstd.WithDecoderConcurrency(1))
		if err != nil {
			return nil, "", &ArtifactError{Kind: ArtifactInvalidLayer, detail: "invalid zstd layer stream: " + err.Error()}
		}
		return zr.IOReadCloser(), types.OCILayerZStd, nil
	}
	return io.NopCloser(bytes.NewReader(comp)), types.OCIUncompressedLayer, nil
}

func computeUncompressedDiffID(ctx context.Context, comp []byte) (v1.Hash, types.MediaType, error) {
	rc, detectedMT, err := openDecompressedBytes(comp)
	if err != nil {
		return v1.Hash{}, "", err
	}
	defer rc.Close()

	h := sha256.New()
	buf := make([]byte, 32<<10)
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return v1.Hash{}, "", err
		}
		n, rerr := rc.Read(buf)
		if n > 0 {
			total += int64(n)
			if total > maxUncompressedLayerBytes {
				return v1.Hash{}, "", &ArtifactError{Kind: ArtifactSizeLimit, Limit: maxUncompressedLayerBytes, detail: "uncompressed layer exceeds size limit"}
			}
			_, _ = h.Write(buf[:n])
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return v1.Hash{}, "", &ArtifactError{Kind: ArtifactInvalidLayer, detail: rerr.Error()}
		}
	}
	if cerr := rc.Close(); cerr != nil {
		return v1.Hash{}, "", &ArtifactError{Kind: ArtifactInvalidLayer, detail: cerr.Error()}
	}
	return v1.Hash{
		Algorithm: "sha256",
		Hex:       hex.EncodeToString(h.Sum(nil)),
	}, detectedMT, nil
}

func checkNoSymlinksInRoot(ctx context.Context, root *os.Root, relSlash string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dirOS := "."
	if relSlash != "" {
		dirOS = filepath.FromSlash(relSlash)
	}
	lfi, err := root.Lstat(dirOS)
	if err != nil {
		return WrapArtifactCauseContext(ctx, ArtifactInvalidLayout, relSlash, oci.Digest{}, err)
	}
	if lfi.Mode()&fs.ModeSymlink != 0 {
		return &ArtifactError{Kind: ArtifactSymlink, Path: relSlash}
	}
	if !lfi.IsDir() {
		return &ArtifactError{Kind: ArtifactInvalidLayout, Path: relSlash, detail: "not a directory"}
	}
	f, err := root.Open(dirOS)
	if err != nil {
		return WrapArtifactCauseContext(ctx, ArtifactInvalidLayout, relSlash, oci.Digest{}, err)
	}
	sfi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return WrapArtifactCauseContext(ctx, ArtifactInvalidLayout, relSlash, oci.Digest{}, err)
	}
	if !os.SameFile(lfi, sfi) {
		_ = f.Close()
		return &ArtifactError{Kind: ArtifactInvalidLayout, Path: relSlash, detail: "layout directory changed concurrently"}
	}
	entries, err := f.ReadDir(-1)
	_ = f.Close()
	if err != nil {
		return WrapArtifactCauseContext(ctx, ArtifactInvalidLayout, relSlash, oci.Digest{}, err)
	}
	for _, d := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		childSlash := d.Name()
		if relSlash != "" {
			childSlash = relSlash + "/" + d.Name()
		}
		clfi, err := root.Lstat(filepath.FromSlash(childSlash))
		if err != nil {
			return WrapArtifactCauseContext(ctx, ArtifactInvalidLayout, childSlash, oci.Digest{}, err)
		}
		if clfi.Mode()&fs.ModeSymlink != 0 {
			return &ArtifactError{Kind: ArtifactSymlink, Path: childSlash}
		}
		if clfi.IsDir() {
			if err := checkNoSymlinksInRoot(ctx, root, childSlash); err != nil {
				return err
			}
			continue
		}
		if !clfi.Mode().IsRegular() {
			return &ArtifactError{Kind: ArtifactInvalidLayout, Path: childSlash, detail: "non-regular file in layout"}
		}
	}
	return nil
}

func readBoundedRegularFromRoot(ctx context.Context, root *os.Root, relSlash string, wantExact, maxBytes int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	osPath := filepath.FromSlash(relSlash)
	lfi, err := root.Lstat(osPath)
	if err != nil {
		return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidLayout, relSlash, oci.Digest{}, err)
	}
	if lfi.Mode()&fs.ModeSymlink != 0 {
		return nil, &ArtifactError{Kind: ArtifactSymlink, Path: relSlash}
	}
	if !lfi.Mode().IsRegular() {
		return nil, &ArtifactError{Kind: ArtifactInvalidLayout, Path: relSlash, detail: "not a regular file"}
	}
	if lfi.Size() < 0 {
		return nil, &ArtifactError{Kind: ArtifactSizeMismatch, Path: relSlash, Limit: lfi.Size(), detail: "negative file size"}
	}
	if lfi.Size() > maxBytes {
		return nil, &ArtifactError{Kind: ArtifactSizeLimit, Path: relSlash, Limit: maxBytes}
	}
	if wantExact >= 0 && lfi.Size() != wantExact {
		return nil, &ArtifactError{Kind: ArtifactSizeMismatch, Path: relSlash, Limit: wantExact}
	}
	f, err := root.Open(osPath)
	if err != nil {
		return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidLayout, relSlash, oci.Digest{}, err)
	}
	defer f.Close()
	sfi, err := f.Stat()
	if err != nil {
		return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidLayout, relSlash, oci.Digest{}, err)
	}
	if !sfi.Mode().IsRegular() || !os.SameFile(lfi, sfi) {
		return nil, &ArtifactError{Kind: ArtifactInvalidLayout, Path: relSlash, detail: "file changed during read"}
	}
	limit := maxBytes
	if wantExact >= 0 {
		limit = wantExact
	}
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidLayout, relSlash, oci.Digest{}, err)
	}
	if int64(len(raw)) > limit {
		if wantExact >= 0 {
			return nil, &ArtifactError{Kind: ArtifactSizeMismatch, Path: relSlash, Limit: wantExact, detail: "file grew during read"}
		}
		return nil, &ArtifactError{Kind: ArtifactSizeLimit, Path: relSlash, Limit: limit}
	}
	if wantExact >= 0 && int64(len(raw)) != wantExact {
		return nil, &ArtifactError{Kind: ArtifactSizeMismatch, Path: relSlash, Limit: wantExact}
	}
	return raw, nil
}

func readVerifiedBlobFromRoot(ctx context.Context, root *os.Root, want oci.Digest, wantSize, maxBytes int64) ([]byte, error) {
	if !want.Valid() {
		return nil, &ArtifactError{Kind: ArtifactMissingDigest, Digest: want}
	}
	if wantSize < 0 {
		return nil, &ArtifactError{Kind: ArtifactSizeMismatch, Digest: want, Limit: wantSize, detail: "negative declared size"}
	}
	if wantSize > maxBytes {
		return nil, &ArtifactError{Kind: ArtifactSizeLimit, Digest: want, Limit: maxBytes}
	}
	relSlash := "blobs/" + want.Algorithm + "/" + want.Hex
	raw, err := readBoundedRegularFromRoot(ctx, root, relSlash, wantSize, maxBytes)
	if err != nil {
		return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidLayout, relSlash, want, err)
	}
	if got := oci.SHA256Bytes(raw); got != want {
		return nil, &ArtifactError{Kind: ArtifactDigestMismatch, Path: relSlash, Digest: want, Actual: got}
	}
	return raw, nil
}

// ReadVerifiedLayoutDir reads and cryptographically verifies an on-disk
// OCI Image Layout directory offline, refusing symlinks anywhere in the
// layout tree and unwrapping a single-entry top-level wrapper index
// when present. When normalize is true, unknown/unknown attestation
// descriptors are skipped and missing descriptor platforms are filled
// from child ConfigFile metadata.
func ReadVerifiedLayoutDir(ctx context.Context, dir string, normalize bool) (*VerifiedIndex, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(dir) == "" {
		return nil, ErrEmptyPath
	}
	cleanDir := filepath.Clean(dir)
	lfi, err := os.Lstat(cleanDir)
	if err != nil {
		return nil, err
	}
	if lfi.Mode()&fs.ModeSymlink != 0 {
		return nil, &ArtifactError{Kind: ArtifactSymlink, Path: dir}
	}
	if !lfi.IsDir() {
		return nil, &ArtifactError{Kind: ArtifactInvalidLayout, Path: dir, detail: "not a directory"}
	}
	root, err := os.OpenRoot(cleanDir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return readVerifiedLayoutRoot(ctx, root, normalize)
}

func readVerifiedLayoutRoot(ctx context.Context, root *os.Root, normalize bool) (*VerifiedIndex, error) {
	if err := checkNoSymlinksInRoot(ctx, root, ""); err != nil {
		return nil, err
	}
	markerRaw, err := readBoundedRegularFromRoot(ctx, root, "oci-layout", -1, maxLayoutMetadataBytes)
	if err != nil {
		return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidLayout, "oci-layout", oci.Digest{}, err)
	}
	var marker struct {
		ImageLayoutVersion string `json:"imageLayoutVersion"`
	}
	if err := json.Unmarshal(markerRaw, &marker); err != nil {
		return nil, &ArtifactError{Kind: ArtifactInvalidLayout, Path: "oci-layout", detail: err.Error()}
	}
	if marker.ImageLayoutVersion != "1.0.0" {
		return nil, &ArtifactError{
			Kind:   ArtifactInvalidLayout,
			Path:   "oci-layout",
			detail: "imageLayoutVersion " + strconv.Quote(marker.ImageLayoutVersion) + `, want "1.0.0"`,
		}
	}

	rawIdx, err := readBoundedRegularFromRoot(ctx, root, "index.json", -1, maxLayoutMetadataBytes)
	if err != nil {
		return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidIndex, "index.json", oci.Digest{}, err)
	}
	im, err := v1.ParseIndexManifest(bytes.NewReader(rawIdx))
	if err != nil {
		return nil, &ArtifactError{Kind: ArtifactInvalidIndex, Path: "index.json", detail: err.Error()}
	}
	if im.SchemaVersion != 2 {
		return nil, &ArtifactError{
			Kind:   ArtifactInvalidIndex,
			Path:   "index.json",
			detail: "schemaVersion " + strconv.FormatInt(im.SchemaVersion, 10) + ", want 2",
		}
	}
	if im.MediaType != "" && !im.MediaType.IsIndex() {
		return nil, &ArtifactError{Kind: ArtifactUnsupportedMediaType, Path: "index.json", detail: string(im.MediaType)}
	}

	// Unwrap a single-entry top-level wrapper index when present.
	if len(im.Manifests) == 1 && im.Manifests[0].MediaType.IsIndex() {
		wd := im.Manifests[0]
		wdDigest := oci.FromV1Hash(wd.Digest)
		innerRaw, err := readVerifiedBlobFromRoot(ctx, root, wdDigest, wd.Size, maxLayoutMetadataBytes)
		if err != nil {
			return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidIndex, "", wdDigest, err)
		}
		innerIM, err := v1.ParseIndexManifest(bytes.NewReader(innerRaw))
		if err != nil {
			return nil, &ArtifactError{Kind: ArtifactInvalidIndex, Digest: wdDigest, detail: err.Error()}
		}
		if innerIM.SchemaVersion != 2 {
			return nil, &ArtifactError{
				Kind:   ArtifactInvalidIndex,
				Digest: wdDigest,
				detail: "schemaVersion " + strconv.FormatInt(innerIM.SchemaVersion, 10) + ", want 2",
			}
		}
		if innerIM.MediaType != "" && !innerIM.MediaType.IsIndex() {
			return nil, &ArtifactError{Kind: ArtifactUnsupportedMediaType, Digest: wdDigest, detail: string(innerIM.MediaType)}
		}
		rawIdx = innerRaw
		im = innerIM
	}

	return verifyIndexManifest(ctx, rawIdx, im, im.MediaType, normalize, func(ctx context.Context, want oci.Digest, wantSize, maxBytes int64) ([]byte, error) {
		return readVerifiedBlobFromRoot(ctx, root, want, wantSize, maxBytes)
	})
}

type verifiedBlobReader func(ctx context.Context, want oci.Digest, wantSize, maxBytes int64) ([]byte, error)

func verifyChildImage(
	ctx context.Context,
	readBlob verifiedBlobReader,
	manDigest oci.Digest,
	rawMan []byte,
	descMT types.MediaType,
	allowUnknownConfig bool,
	verifiedLayers map[oci.Digest]*VerifiedLayer,
) (*VerifiedImage, bool, error) {
	kind, manMT, err := manifestKind(rawMan)
	if err != nil {
		return nil, false, withArtifactDigest(err, manDigest)
	}
	if kind != kindManifest {
		return nil, false, &ArtifactError{Kind: ArtifactNestedIndex, Digest: manDigest}
	}
	if descMT != "" && !descMT.IsImage() {
		return nil, false, &ArtifactError{Kind: ArtifactUnsupportedMediaType, Digest: manDigest, detail: string(descMT)}
	}
	m, err := v1.ParseManifest(bytes.NewReader(rawMan))
	if err != nil {
		return nil, false, &ArtifactError{Kind: ArtifactInvalidManifest, Digest: manDigest, detail: err.Error()}
	}
	if m.MediaType != "" && descMT != "" && m.MediaType != descMT {
		return nil, false, &ArtifactError{
			Kind:   ArtifactUnsupportedMediaType,
			Digest: manDigest,
			detail: string(m.MediaType) + " mismatches descriptor " + string(descMT),
		}
	}
	cfgDigest := oci.FromV1Hash(m.Config.Digest)
	if m.Config.Size < 0 {
		return nil, false, &ArtifactError{Kind: ArtifactSizeMismatch, Digest: cfgDigest, Limit: m.Config.Size, detail: "negative config size"}
	}
	rawCfg, err := readBlob(ctx, cfgDigest, m.Config.Size, maxLayoutMetadataBytes)
	if err != nil {
		return nil, false, WrapArtifactCauseContext(ctx, ArtifactInvalidConfig, "", cfgDigest, err)
	}
	cfg, err := v1.ParseConfigFile(bytes.NewReader(rawCfg))
	if err != nil {
		return nil, false, &ArtifactError{Kind: ArtifactInvalidConfig, Digest: cfgDigest, detail: err.Error()}
	}
	if allowUnknownConfig && isUnknownAttestationPlatform(&v1.Platform{OS: cfg.OS, Architecture: cfg.Architecture}) {
		return nil, true, nil
	}
	if !oci.ValidPlatformToken(cfg.OS) || !oci.ValidPlatformToken(cfg.Architecture) || (cfg.Variant != "" && !oci.ValidPlatformToken(cfg.Variant)) {
		return nil, false, &ArtifactError{
			Kind:   ArtifactInvalidConfig,
			Digest: cfgDigest,
			detail: "invalid config platform " + strconv.Quote(cfg.OS+"/"+cfg.Architecture+"/"+cfg.Variant),
		}
	}
	if len(cfg.RootFS.DiffIDs) != len(m.Layers) {
		return nil, false, &ArtifactError{
			Kind:   ArtifactInvalidManifest,
			Digest: manDigest,
			detail: strconv.Itoa(len(m.Layers)) + " layers and " + strconv.Itoa(len(cfg.RootFS.DiffIDs)) + " rootfs diff_ids",
		}
	}

	imgLayers := make([]v1.Layer, len(m.Layers))
	byDigest := make(map[v1.Hash]v1.Layer, len(m.Layers))
	byDiffID := make(map[v1.Hash]v1.Layer, len(m.Layers))
	for k, ld := range m.Layers {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		layerDig := oci.FromV1Hash(ld.Digest)
		if ld.Size < 0 {
			return nil, false, &ArtifactError{Kind: ArtifactSizeMismatch, Digest: layerDig, Limit: ld.Size, detail: "negative layer size"}
		}
		wantDiff := oci.FromV1Hash(cfg.RootFS.DiffIDs[k])
		if !wantDiff.Valid() {
			return nil, false, &ArtifactError{Kind: ArtifactDiffIDMismatch, Digest: wantDiff, detail: "invalid layer diff_id"}
		}
		vl, ok := verifiedLayers[layerDig]
		if !ok {
			compBytes, err := readBlob(ctx, layerDig, ld.Size, maxLoadEntryBytes)
			if err != nil {
				return nil, false, WrapArtifactCauseContext(ctx, ArtifactInvalidLayer, "", layerDig, err)
			}
			gotDiffID, detectedMT, err := computeUncompressedDiffID(ctx, compBytes)
			if err != nil {
				return nil, false, WrapArtifactCauseContext(ctx, ArtifactInvalidLayer, "", layerDig, err)
			}
			if gotDiffID != cfg.RootFS.DiffIDs[k] {
				return nil, false, &ArtifactError{
					Kind:   ArtifactDiffIDMismatch,
					Digest: wantDiff,
					Actual: oci.FromV1Hash(gotDiffID),
				}
			}
			mt := ld.MediaType
			if mt == "" {
				mt = detectedMT
			}
			vl = &VerifiedLayer{
				comp:      compBytes,
				digest:    ld.Digest,
				diffID:    gotDiffID,
				mediaType: mt,
			}
			verifiedLayers[layerDig] = vl
		} else {
			if int64(len(vl.comp)) != ld.Size {
				return nil, false, &ArtifactError{Kind: ArtifactSizeMismatch, Digest: layerDig, Limit: ld.Size}
			}
			if vl.diffID != cfg.RootFS.DiffIDs[k] {
				return nil, false, &ArtifactError{
					Kind:   ArtifactDiffIDMismatch,
					Digest: wantDiff,
					Actual: oci.FromV1Hash(vl.diffID),
				}
			}
		}
		imgLayers[k] = vl
		byDigest[vl.digest] = vl
		byDiffID[vl.diffID] = vl
	}

	if manMT == "" {
		manMT = types.OCIManifestSchema1
	}
	return &VerifiedImage{
		rawManifest: rawMan,
		manifest:    m,
		digest:      oci.ToV1Hash(manDigest),
		mediaType:   manMT,
		rawConfig:   rawCfg,
		config:      cfg,
		layers:      imgLayers,
		byDigest:    byDigest,
		byDiffID:    byDiffID,
	}, false, nil
}

func verifyIndexManifest(
	ctx context.Context,
	rawIdx []byte,
	im *v1.IndexManifest,
	topMT types.MediaType,
	normalize bool,
	readBlob verifiedBlobReader,
) (*VerifiedIndex, error) {
	if len(im.Manifests) == 0 {
		return nil, &ArtifactError{Kind: ArtifactInvalidIndex, detail: "index lists no manifests"}
	}

	verifiedLayers := make(map[oci.Digest]*VerifiedLayer)
	images := make(map[v1.Hash]v1.Image, len(im.Manifests))
	seenPlatforms := make(map[string]bool, len(im.Manifests))
	var keptManifests []v1.Descriptor
	var entries []PlatformEntry
	needsRewrite := false

	for _, md := range im.Manifests {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if normalize && isUnknownAttestationPlatform(md.Platform) {
			needsRewrite = true
			continue
		}
		mdDigest := oci.FromV1Hash(md.Digest)
		if md.MediaType.IsIndex() {
			return nil, &ArtifactError{Kind: ArtifactNestedIndex, Digest: mdDigest}
		}
		if md.Size < 0 {
			return nil, &ArtifactError{Kind: ArtifactSizeMismatch, Digest: mdDigest, Limit: md.Size, detail: "negative child descriptor size"}
		}
		rawMan, err := readBlob(ctx, mdDigest, md.Size, maxLayoutMetadataBytes)
		if err != nil {
			return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidManifest, "", mdDigest, err)
		}
		vImg, skipUnknown, err := verifyChildImage(ctx, readBlob, mdDigest, rawMan, md.MediaType, normalize && isEmptyPlatform(md.Platform), verifiedLayers)
		if err != nil {
			return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidManifest, "", mdDigest, err)
		}
		if skipUnknown {
			needsRewrite = true
			continue
		}

		resolvedPl, rewrotePl, err := verifyOrNormalizePlatform(md.Platform, vImg.config, normalize)
		if err != nil {
			return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidConfig, "", mdDigest, err)
		}
		if rewrotePl {
			pCopy := resolvedPl
			md.Platform = &pCopy
			if md.MediaType == "" {
				md.MediaType = vImg.mediaType
			}
			needsRewrite = true
		}

		platKey := oci.FormatPlatform(resolvedPl.OS, resolvedPl.Architecture, resolvedPl.Variant)
		if seenPlatforms[platKey] {
			return nil, &ArtifactError{Kind: ArtifactDuplicatePlatform, Digest: mdDigest, detail: platKey}
		}
		seenPlatforms[platKey] = true

		images[md.Digest] = vImg
		keptManifests = append(keptManifests, md)
		entries = append(entries, PlatformEntry{
			Platform: oci.FromV1Platform(resolvedPl),
			Digest:   mdDigest,
		})
	}

	if len(keptManifests) == 0 {
		return nil, &ArtifactError{Kind: ArtifactInvalidIndex, detail: "index contains no platform image manifests"}
	}

	if topMT == "" {
		topMT = im.MediaType
	}
	if topMT == "" {
		topMT = types.OCIImageIndex
	}
	if needsRewrite {
		normIM := v1.IndexManifest{
			SchemaVersion: 2,
			MediaType:     types.OCIImageIndex,
			Manifests:     keptManifests,
			Annotations:   im.Annotations,
		}
		marshaled, err := json.Marshal(normIM)
		if err != nil {
			return nil, err
		}
		rawIdx = marshaled
		im = &normIM
		topMT = types.OCIImageIndex
	}

	manifests := slices.Clone(entries)
	sort.Slice(entries, func(i, j int) bool {
		pi := oci.FormatPlatform(entries[i].Platform.OS, entries[i].Platform.Architecture, entries[i].Platform.Variant)
		pj := oci.FormatPlatform(entries[j].Platform.OS, entries[j].Platform.Architecture, entries[j].Platform.Variant)
		return pi < pj
	})

	return &VerifiedIndex{
		rawIndex:  rawIdx,
		index:     im,
		digest:    oci.ToV1Hash(oci.SHA256Bytes(rawIdx)),
		mediaType: topMT,
		images:    images,
		entries:   entries,
		manifests: manifests,
	}, nil
}

func isEmptyPlatform(p *v1.Platform) bool {
	return p == nil || (p.OS == "" && p.Architecture == "" && p.Variant == "" && p.OSVersion == "" && len(p.OSFeatures) == 0 && len(p.Features) == 0)
}

func verifyOrNormalizePlatform(descPl *v1.Platform, cfg *v1.ConfigFile, normalize bool) (v1.Platform, bool, error) {
	if isEmptyPlatform(descPl) {
		if !normalize {
			return v1.Platform{}, false, &ArtifactError{Kind: ArtifactInvalidConfig, detail: "index descriptor is missing platform"}
		}
		return v1.Platform{
			OS:           cfg.OS,
			Architecture: cfg.Architecture,
			Variant:      cfg.Variant,
			OSVersion:    cfg.OSVersion,
		}, true, nil
	}
	if !oci.ValidPlatformToken(descPl.OS) || !oci.ValidPlatformToken(descPl.Architecture) || (descPl.Variant != "" && !oci.ValidPlatformToken(descPl.Variant)) {
		return v1.Platform{}, false, &ArtifactError{
			Kind:   ArtifactInvalidConfig,
			detail: "descriptor carries invalid platform " + strconv.Quote(descPl.OS+"/"+descPl.Architecture+"/"+descPl.Variant),
		}
	}
	if descPl.OS != cfg.OS || descPl.Architecture != cfg.Architecture {
		return v1.Platform{}, false, &ArtifactError{
			Kind:   ArtifactInvalidConfig,
			detail: "descriptor platform " + descPl.OS + "/" + descPl.Architecture + " mismatches config " + cfg.OS + "/" + cfg.Architecture,
		}
	}
	out := *descPl
	rewrote := false
	if out.Variant == "" && cfg.Variant != "" {
		if !normalize {
			return v1.Platform{}, false, &ArtifactError{
				Kind:   ArtifactInvalidConfig,
				detail: "descriptor variant " + strconv.Quote(out.Variant) + " mismatches config variant " + strconv.Quote(cfg.Variant),
			}
		}
		out.Variant = cfg.Variant
		rewrote = true
	} else if out.Variant != cfg.Variant {
		return v1.Platform{}, false, &ArtifactError{
			Kind:   ArtifactInvalidConfig,
			detail: "descriptor variant " + strconv.Quote(out.Variant) + " mismatches config variant " + strconv.Quote(cfg.Variant),
		}
	}
	if out.OSVersion != "" && cfg.OSVersion != "" && out.OSVersion != cfg.OSVersion {
		return v1.Platform{}, false, &ArtifactError{
			Kind:   ArtifactInvalidConfig,
			detail: "descriptor os.version " + strconv.Quote(out.OSVersion) + " mismatches config os.version " + strconv.Quote(cfg.OSVersion),
		}
	}
	if out.OSVersion == "" && cfg.OSVersion != "" && normalize {
		out.OSVersion = cfg.OSVersion
		rewrote = true
	}
	return out, rewrote, nil
}

type dockerSaveManifestEntry struct {
	Config   string   `json:"Config"`
	RepoTags []string `json:"RepoTags"`
	Layers   []string `json:"Layers"`
}

func cleanArchiveRelPath(raw string) (string, error) {
	if raw == "" {
		return "", &ArtifactError{Kind: ArtifactInvalidArchive, detail: "empty archive entry path"}
	}
	if strings.ContainsAny(raw, "\\\x00") {
		return "", &ArtifactError{Kind: ArtifactInvalidArchive, Path: raw, detail: "archive entry contains invalid character"}
	}
	if strings.HasPrefix(raw, "/") {
		return "", &ArtifactError{Kind: ArtifactPathTraversal, Path: raw, detail: "archive entry must be relative"}
	}
	trimmed := strings.TrimSuffix(raw, "/")
	if trimmed == "" || trimmed == "." {
		return ".", nil
	}
	var cleanSegs []string
	for seg := range strings.SplitSeq(trimmed, "/") {
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." {
			return "", &ArtifactError{Kind: ArtifactPathTraversal, Path: raw, detail: "archive entry contains '..' traversal"}
		}
		cleanSegs = append(cleanSegs, seg)
	}
	if len(cleanSegs) == 0 {
		return ".", nil
	}
	return strings.Join(cleanSegs, "/"), nil
}

type ctxLimitedReader struct {
	ctx       context.Context
	r         io.Reader
	remaining int64
	limit     int64
}

func newCtxLimitedReader(ctx context.Context, r io.Reader, limit int64) *ctxLimitedReader {
	return &ctxLimitedReader{
		ctx:       ctx,
		r:         r,
		remaining: limit,
		limit:     limit,
	}
}

func (c *ctxLimitedReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	maxRead := c.remaining + 1
	if maxRead <= 0 {
		return 0, &ArtifactError{Kind: ArtifactSizeLimit, Limit: c.limit, detail: "archive stream exceeds size limit"}
	}
	if int64(len(p)) > maxRead {
		p = p[:maxRead]
	}
	n, err := c.r.Read(p)
	c.remaining -= int64(n)
	if c.remaining < 0 {
		return 0, &ArtifactError{Kind: ArtifactSizeLimit, Limit: c.limit, detail: "archive stream exceeds size limit"}
	}
	if ctxErr := c.ctx.Err(); ctxErr != nil && !errors.Is(err, io.EOF) {
		return n, ctxErr
	}
	return n, err
}

func extractBoundedArchive(ctx context.Context, archivePath string, wantLFI fs.FileInfo, dstRoot *os.Root) error {
	f, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() || (wantLFI != nil && !os.SameFile(wantLFI, st)) {
		return &ArtifactError{Kind: ArtifactSymlink, Path: archivePath}
	}
	return ExtractBoundedArchiveStream(ctx, f, dstRoot, maxLoadTotalBytes, maxLoadHeaderBytes)
}

// ExtractBoundedArchiveStream decompresses (plain, gzip, or zstd) and
// extracts a bounded tar stream into dstRoot, checking ctx cancellation
// and enforcing both total decompressed tar stream byte budget
// (maxTotalBytes + headerBudget) and regular-file payload bounds.
func ExtractBoundedArchiveStream(ctx context.Context, r io.Reader, dstRoot *os.Root, maxTotalBytes, headerBudget int64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	br := bufio.NewReader(r)
	var stream io.Reader = br
	if hdr, err := br.Peek(4); err == nil && oci.IsZstdMagic(hdr) {
		zr, zerr := zstd.NewReader(br, zstd.WithDecoderConcurrency(1))
		if zerr != nil {
			return &ArtifactError{Kind: ArtifactInvalidArchive, detail: "archive zstd stream: " + zerr.Error()}
		}
		defer zr.Close()
		stream = zr
	} else if hdr2, err2 := br.Peek(2); err2 == nil && oci.IsGzipMagic(hdr2) {
		gr, gerr := gzip.NewReader(br)
		if gerr != nil {
			return &ArtifactError{Kind: ArtifactInvalidArchive, detail: "archive gzip stream: " + gerr.Error()}
		}
		defer gr.Close()
		stream = gr
	}

	boundedStream := newCtxLimitedReader(ctx, stream, maxTotalBytes+headerBudget)
	tr := tar.NewReader(boundedStream)
	var totalBytes int64
	seenFiles := make(map[string]bool)
	entries := 0

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return WrapArtifactCauseContext(ctx, ArtifactInvalidArchive, "", oci.Digest{}, err)
		}
		entries++
		if entries > maxLoadArchiveEntries {
			return &ArtifactError{Kind: ArtifactSizeLimit, Limit: int64(maxLoadArchiveEntries), detail: "archive exceeds entry limit"}
		}
		switch hdr.Typeflag {
		case tar.TypeXHeader, tar.TypeXGlobalHeader:
			continue
		}
		cleanRel, err := cleanArchiveRelPath(hdr.Name)
		if err != nil {
			return err
		}
		if cleanRel == "." {
			if hdr.Typeflag == tar.TypeDir {
				continue
			}
			return &ArtifactError{Kind: ArtifactInvalidArchive, Path: hdr.Name, detail: "archive entry targets archive root"}
		}

		osRel := filepath.FromSlash(cleanRel)
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := dstRoot.MkdirAll(osRel, 0o755); err != nil {
				return err
			}
		case tar.TypeReg, tar.TypeRegA:
			if seenFiles[cleanRel] {
				return &ArtifactError{Kind: ArtifactDuplicateEntry, Path: cleanRel}
			}
			if hdr.Size < 0 {
				return &ArtifactError{Kind: ArtifactSizeMismatch, Path: cleanRel, Limit: hdr.Size, detail: "negative archive entry size"}
			}
			if hdr.Size > maxLoadEntryBytes {
				return &ArtifactError{Kind: ArtifactSizeLimit, Path: cleanRel, Limit: maxLoadEntryBytes}
			}
			if totalBytes+hdr.Size > maxTotalBytes {
				return &ArtifactError{Kind: ArtifactSizeLimit, Path: cleanRel, Limit: maxTotalBytes, detail: "archive total size exceeds limit"}
			}
			if parent := path.Dir(cleanRel); parent != "." {
				if err := dstRoot.MkdirAll(filepath.FromSlash(parent), 0o755); err != nil {
					return err
				}
			}
			out, err := dstRoot.OpenFile(osRel, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
			if err != nil {
				return err
			}
			copied, cerr := io.Copy(out, io.LimitReader(tr, hdr.Size+1))
			closeErr := out.Close()
			if cerr != nil {
				return WrapArtifactCauseContext(ctx, ArtifactInvalidArchive, cleanRel, oci.Digest{}, cerr)
			}
			if closeErr != nil {
				return closeErr
			}
			if copied != hdr.Size {
				return &ArtifactError{Kind: ArtifactSizeMismatch, Path: cleanRel, Limit: hdr.Size}
			}
			totalBytes += copied
			seenFiles[cleanRel] = true
		case tar.TypeLink:
			if seenFiles[cleanRel] {
				return &ArtifactError{Kind: ArtifactDuplicateEntry, Path: cleanRel}
			}
			targetRel, err := cleanArchiveRelPath(hdr.Linkname)
			if err != nil {
				return WrapArtifactCauseContext(ctx, ArtifactInvalidArchive, cleanRel, oci.Digest{}, err)
			}
			if targetRel == "." {
				return &ArtifactError{Kind: ArtifactInvalidArchive, Path: cleanRel, detail: "hardlink target names archive root"}
			}
			if parent := path.Dir(cleanRel); parent != "." {
				if err := dstRoot.MkdirAll(filepath.FromSlash(parent), 0o755); err != nil {
					return err
				}
			}
			if err := dstRoot.Link(filepath.FromSlash(targetRel), osRel); err != nil {
				return WrapArtifactCauseContext(ctx, ArtifactInvalidArchive, cleanRel, oci.Digest{}, err)
			}
			seenFiles[cleanRel] = true
		case tar.TypeSymlink:
			if seenFiles[cleanRel] {
				return &ArtifactError{Kind: ArtifactDuplicateEntry, Path: cleanRel}
			}
			if strings.HasPrefix(hdr.Linkname, "/") {
				return &ArtifactError{Kind: ArtifactSymlink, Path: cleanRel, detail: "archive symlink must be relative"}
			}
			cleanTarget, err := ValidateContainerSymlinkTarget(cleanRel, hdr.Linkname)
			if err != nil {
				return err
			}
			if parent := path.Dir(cleanRel); parent != "." {
				if err := dstRoot.MkdirAll(filepath.FromSlash(parent), 0o755); err != nil {
					return err
				}
			}
			if err := dstRoot.Symlink(filepath.FromSlash(cleanTarget), osRel); err != nil {
				return err
			}
			seenFiles[cleanRel] = true
		default:
			return &ArtifactError{
				Kind:   ArtifactInvalidArchive,
				Path:   cleanRel,
				detail: "unsupported archive entry type " + strconv.QuoteRune(rune(hdr.Typeflag)),
			}
		}
	}
	return nil
}

func readDockerSaveRegular(ctx context.Context, root *os.Root, relSlash string, maxBytes int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := root.Open(filepath.FromSlash(relSlash))
	if err != nil {
		return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidArchive, relSlash, oci.Digest{}, err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidArchive, relSlash, oci.Digest{}, err)
	}
	if !st.Mode().IsRegular() {
		return nil, &ArtifactError{Kind: ArtifactInvalidArchive, Path: relSlash, detail: "not a regular file"}
	}
	if st.Size() < 0 {
		return nil, &ArtifactError{Kind: ArtifactSizeMismatch, Path: relSlash, Limit: st.Size(), detail: "negative file size"}
	}
	if st.Size() > maxBytes {
		return nil, &ArtifactError{Kind: ArtifactSizeLimit, Path: relSlash, Limit: maxBytes}
	}
	raw, err := io.ReadAll(io.LimitReader(f, st.Size()+1))
	if err != nil {
		return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidArchive, relSlash, oci.Digest{}, err)
	}
	if int64(len(raw)) != st.Size() {
		return nil, &ArtifactError{Kind: ArtifactSizeMismatch, Path: relSlash, Limit: st.Size(), detail: "size changed during read"}
	}
	return raw, nil
}

func readVerifiedDockerSaveRoot(ctx context.Context, root *os.Root) (*VerifiedIndex, error) {
	manRaw, err := readDockerSaveRegular(ctx, root, "manifest.json", maxLayoutMetadataBytes)
	if err != nil {
		return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidArchive, "manifest.json", oci.Digest{}, err)
	}
	var entries []dockerSaveManifestEntry
	if err := json.Unmarshal(manRaw, &entries); err != nil {
		return nil, &ArtifactError{Kind: ArtifactInvalidArchive, Path: "manifest.json", detail: err.Error()}
	}
	if len(entries) == 0 {
		return nil, &ArtifactError{Kind: ArtifactInvalidArchive, Path: "manifest.json", detail: "docker archive manifest.json lists no images"}
	}

	type builtChild struct {
		platKey string
		pl      v1.Platform
		desc    v1.Descriptor
		img     *VerifiedImage
	}

	verifiedLayers := make(map[v1.Hash]*VerifiedLayer)
	seenPlatforms := make(map[string]bool, len(entries))
	children := make([]builtChild, 0, len(entries))

	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cfgRel, err := cleanArchiveRelPath(entry.Config)
		if err != nil {
			return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidConfig, entry.Config, oci.Digest{}, err)
		}
		if cfgRel == "." {
			return nil, &ArtifactError{Kind: ArtifactInvalidConfig, Path: entry.Config, detail: "invalid config path"}
		}
		rawCfg, err := readDockerSaveRegular(ctx, root, cfgRel, maxLayoutMetadataBytes)
		if err != nil {
			return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidConfig, cfgRel, oci.Digest{}, err)
		}
		cfg, err := v1.ParseConfigFile(bytes.NewReader(rawCfg))
		if err != nil {
			return nil, &ArtifactError{Kind: ArtifactInvalidConfig, Path: cfgRel, detail: err.Error()}
		}
		if !oci.ValidPlatformToken(cfg.OS) || !oci.ValidPlatformToken(cfg.Architecture) || (cfg.Variant != "" && !oci.ValidPlatformToken(cfg.Variant)) {
			return nil, &ArtifactError{
				Kind:   ArtifactInvalidConfig,
				Path:   cfgRel,
				detail: "invalid config platform " + strconv.Quote(cfg.OS+"/"+cfg.Architecture+"/"+cfg.Variant),
			}
		}
		platKey := oci.FormatPlatform(cfg.OS, cfg.Architecture, cfg.Variant)
		if seenPlatforms[platKey] {
			return nil, &ArtifactError{Kind: ArtifactDuplicatePlatform, Path: cfgRel, detail: platKey}
		}
		seenPlatforms[platKey] = true

		if len(entry.Layers) != len(cfg.RootFS.DiffIDs) {
			return nil, &ArtifactError{
				Kind:   ArtifactInvalidManifest,
				Path:   cfgRel,
				detail: strconv.Itoa(len(entry.Layers)) + " layers and " + strconv.Itoa(len(cfg.RootFS.DiffIDs)) + " rootfs diff_ids",
			}
		}

		layerDescs := make([]v1.Descriptor, len(entry.Layers))
		imgLayers := make([]v1.Layer, len(entry.Layers))
		byDigest := make(map[v1.Hash]v1.Layer, len(entry.Layers))
		byDiffID := make(map[v1.Hash]v1.Layer, len(entry.Layers))

		for k, rawLayerRel := range entry.Layers {
			wantDiff := oci.FromV1Hash(cfg.RootFS.DiffIDs[k])
			if !wantDiff.Valid() {
				return nil, &ArtifactError{Kind: ArtifactDiffIDMismatch, Path: rawLayerRel, Digest: wantDiff, detail: "invalid layer diff_id"}
			}
			layerRel, err := cleanArchiveRelPath(rawLayerRel)
			if err != nil {
				return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidLayer, rawLayerRel, oci.Digest{}, err)
			}
			if layerRel == "." {
				return nil, &ArtifactError{Kind: ArtifactInvalidLayer, Path: rawLayerRel, detail: "invalid layer path"}
			}
			compBytes, err := readDockerSaveRegular(ctx, root, layerRel, maxLoadEntryBytes)
			if err != nil {
				return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidLayer, layerRel, oci.Digest{}, err)
			}
			compDigest := oci.ToV1Hash(oci.SHA256Bytes(compBytes))
			vl, ok := verifiedLayers[compDigest]
			if !ok {
				gotDiffID, detectedMT, err := computeUncompressedDiffID(ctx, compBytes)
				if err != nil {
					return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidLayer, layerRel, oci.FromV1Hash(compDigest), err)
				}
				if gotDiffID != cfg.RootFS.DiffIDs[k] {
					return nil, &ArtifactError{
						Kind:   ArtifactDiffIDMismatch,
						Path:   layerRel,
						Digest: wantDiff,
						Actual: oci.FromV1Hash(gotDiffID),
					}
				}
				vl = &VerifiedLayer{
					comp:      compBytes,
					digest:    compDigest,
					diffID:    gotDiffID,
					mediaType: detectedMT,
				}
				verifiedLayers[compDigest] = vl
			} else if vl.diffID != cfg.RootFS.DiffIDs[k] {
				return nil, &ArtifactError{
					Kind:   ArtifactDiffIDMismatch,
					Path:   layerRel,
					Digest: wantDiff,
					Actual: oci.FromV1Hash(vl.diffID),
				}
			}

			layerDescs[k] = v1.Descriptor{
				MediaType: vl.mediaType,
				Size:      int64(len(vl.comp)),
				Digest:    vl.digest,
			}
			imgLayers[k] = vl
			byDigest[vl.digest] = vl
			byDiffID[vl.diffID] = vl
		}

		cfgDigest := oci.ToV1Hash(oci.SHA256Bytes(rawCfg))
		man := &v1.Manifest{
			SchemaVersion: 2,
			MediaType:     types.OCIManifestSchema1,
			Config: v1.Descriptor{
				MediaType: types.OCIConfigJSON,
				Size:      int64(len(rawCfg)),
				Digest:    cfgDigest,
			},
			Layers: layerDescs,
		}
		rawMan, err := json.Marshal(man)
		if err != nil {
			return nil, err
		}
		manDigest := oci.ToV1Hash(oci.SHA256Bytes(rawMan))
		pl := v1.Platform{
			OS:           cfg.OS,
			Architecture: cfg.Architecture,
			Variant:      cfg.Variant,
			OSVersion:    cfg.OSVersion,
		}
		pCopy := pl
		children = append(children, builtChild{
			platKey: platKey,
			pl:      pl,
			desc: v1.Descriptor{
				MediaType: types.OCIManifestSchema1,
				Size:      int64(len(rawMan)),
				Digest:    manDigest,
				Platform:  &pCopy,
			},
			img: &VerifiedImage{
				rawManifest: rawMan,
				manifest:    man,
				digest:      manDigest,
				mediaType:   types.OCIManifestSchema1,
				rawConfig:   rawCfg,
				config:      cfg,
				layers:      imgLayers,
				byDigest:    byDigest,
				byDiffID:    byDiffID,
			},
		})
	}

	sort.Slice(children, func(i, j int) bool {
		return children[i].platKey < children[j].platKey
	})

	manifests := make([]v1.Descriptor, len(children))
	images := make(map[v1.Hash]v1.Image, len(children))
	platEntries := make([]PlatformEntry, len(children))
	for i, c := range children {
		manifests[i] = c.desc
		images[c.desc.Digest] = c.img
		platEntries[i] = PlatformEntry{
			Platform: oci.FromV1Platform(c.pl),
			Digest:   oci.FromV1Hash(c.desc.Digest),
		}
	}
	im := &v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests:     manifests,
	}
	rawIdx, err := json.Marshal(im)
	if err != nil {
		return nil, err
	}
	return &VerifiedIndex{
		rawIndex:  rawIdx,
		index:     im,
		digest:    oci.ToV1Hash(oci.SHA256Bytes(rawIdx)),
		mediaType: types.OCIImageIndex,
		images:    images,
		entries:   platEntries,
		manifests: slices.Clone(platEntries),
	}, nil
}

func (s *Store) writeVerifiedOCIBlob(ctx context.Context, want oci.Digest, wantSize int64, open func() (io.ReadCloser, error)) error {
	if !want.Valid() {
		return &ArtifactError{Kind: ArtifactMissingDigest, Digest: want}
	}
	if wantSize < 0 {
		return &ArtifactError{Kind: ArtifactSizeMismatch, Digest: want, Limit: wantSize, detail: "negative declared size"}
	}
	dstPath := s.ociBlobPath(want)
	if st, err := os.Stat(dstPath); err == nil {
		if st.Size() != wantSize {
			return &ArtifactError{Kind: ArtifactSizeMismatch, Path: dstPath, Digest: want, Limit: wantSize, detail: "retained blob size mismatch"}
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	rc, err := open()
	if err != nil {
		return WrapArtifactCauseContext(ctx, ArtifactInvalidLayer, "", want, err)
	}
	defer rc.Close()

	dir := filepath.Dir(dstPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	w, err := atomicfile.NewWriter(dir)
	if err != nil {
		return err
	}
	h := sha256.New()
	buf := make([]byte, 32<<10)
	var written int64
	for {
		if err := ctx.Err(); err != nil {
			w.Abort()
			return err
		}
		n, rerr := rc.Read(buf)
		if n > 0 {
			written += int64(n)
			if written > wantSize {
				w.Abort()
				return &ArtifactError{Kind: ArtifactSizeMismatch, Digest: want, Limit: wantSize, detail: "blob stream exceeded declared size"}
			}
			_, _ = h.Write(buf[:n])
			if _, werr := w.Write(buf[:n]); werr != nil {
				w.Abort()
				return werr
			}
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			w.Abort()
			return WrapArtifactCauseContext(ctx, ArtifactInvalidLayer, "", want, rerr)
		}
	}
	if written != wantSize {
		w.Abort()
		return &ArtifactError{Kind: ArtifactSizeMismatch, Digest: want, Limit: wantSize}
	}
	got := oci.Digest{Algorithm: "sha256", Hex: hex.EncodeToString(h.Sum(nil))}
	if got != want {
		w.Abort()
		return &ArtifactError{Kind: ArtifactDigestMismatch, Digest: want, Actual: got}
	}
	if err := w.CommitNew(dstPath, 0o644); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	return nil
}

// LoadIndex ingests a verified v1.ImageIndex into the store's
// localimages namespace under the ingest lease, verifying all child
// manifest, config, and layer digests before publishing the root row.
func (s *Store) LoadIndex(ctx context.Context, ii v1.ImageIndex) (oci.Digest, error) {
	if s == nil || s.bk == nil {
		return oci.Digest{}, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return oci.Digest{}, err
	}
	if ii == nil {
		return oci.Digest{}, ErrNilIndex
	}

	rawIdx, err := ii.RawManifest()
	if err != nil {
		return oci.Digest{}, WrapArtifactCauseContext(ctx, ArtifactInvalidIndex, "", oci.Digest{}, err)
	}
	topDigest := oci.SHA256Bytes(rawIdx)
	if claimed, err := ii.Digest(); err != nil {
		return oci.Digest{}, WrapArtifactCauseContext(ctx, ArtifactInvalidIndex, "", topDigest, err)
	} else if claimedDig := oci.FromV1Hash(claimed); claimedDig != topDigest {
		return oci.Digest{}, &ArtifactError{Kind: ArtifactDigestMismatch, Digest: claimedDig, Actual: topDigest}
	}
	im, err := v1.ParseIndexManifest(bytes.NewReader(rawIdx))
	if err != nil {
		return oci.Digest{}, &ArtifactError{Kind: ArtifactInvalidIndex, Digest: topDigest, detail: err.Error()}
	}
	if len(im.Manifests) == 0 {
		return oci.Digest{}, &ArtifactError{Kind: ArtifactInvalidIndex, Digest: topDigest, detail: "index lists no manifests"}
	}
	topMT, err := ii.MediaType()
	if err != nil || topMT == "" {
		topMT = im.MediaType
	}
	if topMT == "" {
		topMT = types.OCIImageIndex
	}

	type verifiedChild struct {
		desc   v1.Descriptor
		rawMan []byte
		man    *v1.Manifest
		rawCfg []byte
		cfg    *v1.ConfigFile
		layers []v1.Layer
	}

	seenPlatforms := make(map[string]bool, len(im.Manifests))
	children := make([]verifiedChild, 0, len(im.Manifests))
	for _, md := range im.Manifests {
		if err := ctx.Err(); err != nil {
			return oci.Digest{}, err
		}
		mdDigest := oci.FromV1Hash(md.Digest)
		if md.MediaType.IsIndex() {
			return oci.Digest{}, &ArtifactError{Kind: ArtifactNestedIndex, Digest: mdDigest}
		}
		if !mdDigest.Valid() {
			return oci.Digest{}, &ArtifactError{Kind: ArtifactMissingDigest, Digest: mdDigest}
		}
		if md.Size < 0 {
			return oci.Digest{}, &ArtifactError{Kind: ArtifactSizeMismatch, Digest: mdDigest, Limit: md.Size, detail: "negative child descriptor size"}
		}
		img, err := ii.Image(md.Digest)
		if err != nil {
			return oci.Digest{}, WrapArtifactCauseContext(ctx, ArtifactInvalidManifest, "", mdDigest, err)
		}
		rawMan, err := img.RawManifest()
		if err != nil {
			return oci.Digest{}, WrapArtifactCauseContext(ctx, ArtifactInvalidManifest, "", mdDigest, err)
		}
		if got := oci.SHA256Bytes(rawMan); got != mdDigest {
			return oci.Digest{}, &ArtifactError{Kind: ArtifactDigestMismatch, Digest: mdDigest, Actual: got}
		}
		if int64(len(rawMan)) != md.Size {
			return oci.Digest{}, &ArtifactError{Kind: ArtifactSizeMismatch, Digest: mdDigest, Limit: md.Size}
		}
		kind, _, err := manifestKind(rawMan)
		if err != nil {
			return oci.Digest{}, withArtifactDigest(err, mdDigest)
		}
		if kind != kindManifest {
			return oci.Digest{}, &ArtifactError{Kind: ArtifactNestedIndex, Digest: mdDigest}
		}
		m, err := v1.ParseManifest(bytes.NewReader(rawMan))
		if err != nil {
			return oci.Digest{}, &ArtifactError{Kind: ArtifactInvalidManifest, Digest: mdDigest, detail: err.Error()}
		}
		cfgDigest := oci.FromV1Hash(m.Config.Digest)
		if !cfgDigest.Valid() {
			return oci.Digest{}, &ArtifactError{Kind: ArtifactMissingDigest, Digest: cfgDigest, detail: "invalid config digest"}
		}
		if m.Config.Size < 0 {
			return oci.Digest{}, &ArtifactError{Kind: ArtifactSizeMismatch, Digest: cfgDigest, Limit: m.Config.Size, detail: "negative config size"}
		}
		rawCfg, err := img.RawConfigFile()
		if err != nil {
			return oci.Digest{}, WrapArtifactCauseContext(ctx, ArtifactInvalidConfig, "", cfgDigest, err)
		}
		if got := oci.SHA256Bytes(rawCfg); got != cfgDigest {
			return oci.Digest{}, &ArtifactError{Kind: ArtifactDigestMismatch, Digest: cfgDigest, Actual: got}
		}
		if int64(len(rawCfg)) != m.Config.Size {
			return oci.Digest{}, &ArtifactError{Kind: ArtifactSizeMismatch, Digest: cfgDigest, Limit: m.Config.Size}
		}
		cfg, err := v1.ParseConfigFile(bytes.NewReader(rawCfg))
		if err != nil {
			return oci.Digest{}, &ArtifactError{Kind: ArtifactInvalidConfig, Digest: cfgDigest, detail: err.Error()}
		}
		resolvedPl, _, err := verifyOrNormalizePlatform(md.Platform, cfg, false)
		if err != nil {
			return oci.Digest{}, WrapArtifactCauseContext(ctx, ArtifactInvalidConfig, "", mdDigest, err)
		}
		platKey := oci.FormatPlatform(resolvedPl.OS, resolvedPl.Architecture, resolvedPl.Variant)
		if seenPlatforms[platKey] {
			return oci.Digest{}, &ArtifactError{Kind: ArtifactDuplicatePlatform, Digest: mdDigest, detail: platKey}
		}
		seenPlatforms[platKey] = true
		if len(cfg.RootFS.DiffIDs) != len(m.Layers) {
			return oci.Digest{}, &ArtifactError{
				Kind:   ArtifactInvalidManifest,
				Digest: mdDigest,
				detail: strconv.Itoa(len(m.Layers)) + " layers and " + strconv.Itoa(len(cfg.RootFS.DiffIDs)) + " rootfs diff_ids",
			}
		}
		layers, err := img.Layers()
		if err != nil {
			return oci.Digest{}, WrapArtifactCauseContext(ctx, ArtifactInvalidLayer, "", mdDigest, err)
		}
		if len(layers) != len(m.Layers) {
			return oci.Digest{}, &ArtifactError{
				Kind:   ArtifactInvalidManifest,
				Digest: mdDigest,
				detail: "returned " + strconv.Itoa(len(layers)) + " layers for " + strconv.Itoa(len(m.Layers)) + " descriptors",
			}
		}
		for k, ld := range m.Layers {
			layerDig := oci.FromV1Hash(ld.Digest)
			if ld.MediaType.IsIndex() {
				return oci.Digest{}, &ArtifactError{Kind: ArtifactNestedIndex, Digest: layerDig}
			}
			if !layerDig.Valid() {
				return oci.Digest{}, &ArtifactError{Kind: ArtifactMissingDigest, Digest: layerDig}
			}
			if ld.Size < 0 {
				return oci.Digest{}, &ArtifactError{Kind: ArtifactSizeMismatch, Digest: layerDig, Limit: ld.Size, detail: "negative layer size"}
			}
			wantDiff := oci.FromV1Hash(cfg.RootFS.DiffIDs[k])
			if !wantDiff.Valid() {
				return oci.Digest{}, &ArtifactError{Kind: ArtifactDiffIDMismatch, Digest: wantDiff, detail: "invalid layer diff_id"}
			}
			gotDiffID, err := layers[k].DiffID()
			if err != nil {
				return oci.Digest{}, WrapArtifactCauseContext(ctx, ArtifactInvalidLayer, "", layerDig, err)
			}
			if gotDiffID != cfg.RootFS.DiffIDs[k] {
				return oci.Digest{}, &ArtifactError{
					Kind:   ArtifactDiffIDMismatch,
					Digest: wantDiff,
					Actual: oci.FromV1Hash(gotDiffID),
				}
			}
		}
		children = append(children, verifiedChild{
			desc:   md,
			rawMan: rawMan,
			man:    m,
			rawCfg: rawCfg,
			cfg:    cfg,
			layers: layers,
		})
	}

	tok, err := s.AcquireIngestLease(ctx)
	if err != nil {
		return oci.Digest{}, err
	}
	defer func() { _ = s.ReleaseIngestLease(context.WithoutCancel(ctx), tok) }()
	s.ingestMu.Lock()
	defer s.ingestMu.Unlock()

	for _, c := range children {
		if err := ctx.Err(); err != nil {
			return oci.Digest{}, err
		}
		for k, ld := range c.man.Layers {
			lyr := c.layers[k]
			layerDig := oci.FromV1Hash(ld.Digest)
			if err := s.writeVerifiedOCIBlob(ctx, layerDig, ld.Size, func() (io.ReadCloser, error) {
				return lyr.Compressed()
			}); err != nil {
				return oci.Digest{}, WrapArtifactCauseContext(ctx, ArtifactInvalidLayer, "", layerDig, err)
			}
		}
		if err := s.writeVerifiedOCIBlob(ctx, oci.FromV1Hash(c.man.Config.Digest), c.man.Config.Size, func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(c.rawCfg)), nil
		}); err != nil {
			return oci.Digest{}, err
		}
		if err := s.writeVerifiedOCIBlob(ctx, oci.FromV1Hash(c.desc.Digest), c.desc.Size, func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(c.rawMan)), nil
		}); err != nil {
			return oci.Digest{}, err
		}
	}

	if err := s.writeVerifiedOCIBlob(ctx, topDigest, int64(len(rawIdx)), func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(rawIdx)), nil
	}); err != nil {
		return oci.Digest{}, err
	}
	if err := s.appendDescriptor(v1.Descriptor{
		MediaType: topMT,
		Size:      int64(len(rawIdx)),
		Digest:    oci.ToV1Hash(topDigest),
	}); err != nil {
		return oci.Digest{}, err
	}
	if err := s.bk.LocalImagePut(ctx, topDigest, time.Now().Unix()); err != nil {
		return oci.Digest{}, err
	}
	return topDigest, nil
}

// ReadVerifiedSource reads and cryptographically verifies an on-disk
// OCI Image Layout directory, an OCI Image Layout tar, tar.gz, or
// tar.zst archive, or a docker save archive into a self-contained
// in-memory VerifiedIndex without opening a store on disk.
func ReadVerifiedSource(ctx context.Context, srcPath string) (*VerifiedIndex, error) {
	return readVerifiedSourceWithArchiveFn(ctx, srcPath, func(ctx context.Context, cleanPath, displayPath string, wantLFI fs.FileInfo) (*VerifiedIndex, error) {
		tmpDir, err := os.MkdirTemp("", "ocifs-source-*")
		if err != nil {
			return nil, err
		}
		defer func() { _ = os.RemoveAll(tmpDir) }()
		return extractAndVerifyArchiveDir(ctx, cleanPath, displayPath, wantLFI, tmpDir)
	})
}

// Load ingests an on-disk OCI Image Layout directory, an OCI Image
// Layout tar/tar.gz/tar.zst archive, or a docker save archive into
// localimages and returns the local top-level digest and available
// platforms.
func (s *Store) Load(ctx context.Context, srcPath string) (oci.Digest, []oci.Platform, error) {
	if s == nil || s.bk == nil {
		return oci.Digest{}, nil, ErrNilStore
	}
	vIdx, err := readVerifiedSourceWithArchiveFn(ctx, srcPath, s.readVerifiedArchive)
	if err != nil {
		return oci.Digest{}, nil, err
	}
	topDigest, err := s.LoadIndex(ctx, vIdx)
	if err != nil {
		return oci.Digest{}, nil, err
	}
	return topDigest, vIdx.Platforms(), nil
}

func readVerifiedSourceWithArchiveFn(
	ctx context.Context,
	srcPath string,
	readArchive func(ctx context.Context, cleanPath, displayPath string, wantLFI fs.FileInfo) (*VerifiedIndex, error),
) (*VerifiedIndex, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(srcPath) == "" {
		return nil, ErrEmptyPath
	}
	cleanPath := filepath.Clean(srcPath)
	lfi, err := os.Lstat(cleanPath)
	if err != nil {
		return nil, err
	}
	if lfi.Mode()&fs.ModeSymlink != 0 {
		return nil, &ArtifactError{Kind: ArtifactSymlink, Path: srcPath}
	}
	if lfi.IsDir() {
		return ReadVerifiedLayoutDir(ctx, cleanPath, true)
	}
	if lfi.Mode().IsRegular() {
		return readArchive(ctx, cleanPath, srcPath, lfi)
	}
	return nil, &ArtifactError{Kind: ArtifactInvalidLayout, Path: srcPath, detail: "neither a directory nor a regular file"}
}

func (s *Store) readVerifiedArchive(ctx context.Context, cleanPath, displayPath string, wantLFI fs.FileInfo) (*VerifiedIndex, error) {
	uid, err := uuid.NewRandom()
	if err != nil {
		return nil, err
	}
	tmpDir := filepath.Join(s.ociDir, ".load-"+uid.String())
	opClaim, err := s.BeginOp(ctx, opKindLoad, nil, []string{tmpDir})
	if err != nil {
		return nil, err
	}
	defer func() { _ = s.EndOpWithTemps(context.WithoutCancel(ctx), opClaim, tmpDir) }()
	if err := os.Mkdir(tmpDir, 0o755); err != nil {
		return nil, err
	}
	return extractAndVerifyArchiveDir(ctx, cleanPath, displayPath, wantLFI, tmpDir)
}

func extractAndVerifyArchiveDir(ctx context.Context, cleanPath, displayPath string, wantLFI fs.FileInfo, tmpDir string) (*VerifiedIndex, error) {
	tmpRoot, err := os.OpenRoot(tmpDir)
	if err != nil {
		return nil, err
	}
	defer tmpRoot.Close()

	if err := extractBoundedArchive(ctx, cleanPath, wantLFI, tmpRoot); err != nil {
		return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidArchive, displayPath, oci.Digest{}, err)
	}
	var vIdx *VerifiedIndex
	var errVerify error
	if _, statErr := tmpRoot.Lstat("oci-layout"); statErr == nil {
		vIdx, errVerify = readVerifiedLayoutRoot(ctx, tmpRoot, true)
	} else if errors.Is(statErr, fs.ErrNotExist) {
		vIdx, errVerify = readVerifiedDockerSaveRoot(ctx, tmpRoot)
	} else {
		errVerify = statErr
	}
	if errVerify != nil {
		return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidArchive, displayPath, oci.Digest{}, errVerify)
	}
	return vIdx, nil
}

func wrapSingleChildVerifiedIndex(digest oci.Digest, rawMan []byte, vImg *VerifiedImage, pl oci.Platform) (*VerifiedIndex, error) {
	childMT := vImg.mediaType
	if childMT == "" {
		childMT = types.OCIManifestSchema1
	}
	vpl := oci.ToV1Platform(pl)
	vDigest := oci.ToV1Hash(digest)
	im := &v1.IndexManifest{
		SchemaVersion: 2,
		MediaType:     types.OCIImageIndex,
		Manifests: []v1.Descriptor{{
			MediaType: childMT,
			Size:      int64(len(rawMan)),
			Digest:    vDigest,
			Platform:  &vpl,
		}},
	}
	rawIdx, err := json.Marshal(im)
	if err != nil {
		return nil, err
	}
	return &VerifiedIndex{
		rawIndex:  rawIdx,
		index:     im,
		digest:    oci.ToV1Hash(oci.SHA256Bytes(rawIdx)),
		mediaType: types.OCIImageIndex,
		images:    map[v1.Hash]v1.Image{vDigest: vImg},
		entries: []PlatformEntry{{
			Platform: pl,
			Digest:   digest,
		}},
		manifests: []PlatformEntry{{
			Platform: pl,
			Digest:   digest,
		}},
	}, nil
}

// ReadIndex pins digest for the call's span (failing with ErrGone if
// collected or condemned) and reconstructs a cryptographically verified
// in-memory VerifiedIndex from the store's retained OCI blobs, wrapping
// a single manifest in a single-entry OCI Image Index carrying its
// configuration platform.
func (s *Store) ReadIndex(ctx context.Context, digest oci.Digest) (*VerifiedIndex, error) {
	return s.ReadIndexForPlatform(ctx, digest, nil)
}

// ReadIndexForPlatform pins digest for the call's span (failing with
// ErrGone if collected or condemned) and reconstructs a
// cryptographically verified in-memory VerifiedIndex from the store's
// retained OCI blobs without mutating reference-cache or content-CAS
// state. When plat is non-nil, a standalone manifest's configuration
// platform must match *plat and an index selects and verifies only its
// single matching platform child manifest without requiring unpulled
// sibling platform blobs.
func (s *Store) ReadIndexForPlatform(ctx context.Context, digest oci.Digest, plat *oci.Platform) (*VerifiedIndex, error) {
	if s == nil || s.bk == nil {
		return nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !digest.Valid() {
		return nil, oci.NewReferenceError(oci.RefInvalidDigest, digest.String(), "")
	}

	opClaim, err := s.BeginOp(ctx, opKindIndex, []oci.Digest{digest}, nil)
	if err != nil {
		if errors.Is(err, ErrCondemned) {
			return nil, &GoneError{Kind: GoneCollected, Digest: digest}
		}
		return nil, err
	}
	defer func() { _ = s.EndOp(context.WithoutCancel(ctx), opClaim) }()

	readStoreBlob := func(ctx context.Context, want oci.Digest, wantSize, maxBytes int64) ([]byte, error) {
		raw, rerr := s.readRetainedVerifiedBlob(ctx, want, wantSize, maxBytes)
		if rerr != nil {
			var ge *GoneError
			if errors.As(rerr, &ge) {
				cp := *ge
				cp.Digest = digest
				return nil, &cp
			}
			return nil, rerr
		}
		return raw, nil
	}

	topRaw, err := readStoreBlob(ctx, digest, -1, maxLayoutMetadataBytes)
	if err != nil {
		return nil, err
	}
	topKind, topMT, err := manifestKind(topRaw)
	if err != nil {
		return nil, withArtifactDigest(err, digest)
	}

	if topKind == kindManifest {
		vImg, _, err := verifyChildImage(ctx, readStoreBlob, digest, topRaw, topMT, false, make(map[oci.Digest]*VerifiedLayer))
		if err != nil {
			return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidManifest, "", digest, err)
		}
		cfgPlat := oci.Platform{
			OS:           vImg.config.OS,
			Architecture: vImg.config.Architecture,
			Variant:      vImg.config.Variant,
			OSVersion:    vImg.config.OSVersion,
		}
		if plat != nil && !configMatchesPlatform(*plat, vImg.config) {
			have := cfgPlat.String()
			var avail []string
			if have != "" {
				avail = []string{have}
			}
			return nil, &oci.PlatformError{
				Kind:      oci.PlatformMismatch,
				Digest:    digest,
				Requested: plat.String(),
				Available: avail,
			}
		}
		return wrapSingleChildVerifiedIndex(digest, topRaw, vImg, cfgPlat)
	}

	im, err := v1.ParseIndexManifest(bytes.NewReader(topRaw))
	if err != nil {
		return nil, &ArtifactError{Kind: ArtifactInvalidIndex, Digest: digest, detail: err.Error()}
	}
	if plat == nil {
		return verifyIndexManifest(ctx, topRaw, im, topMT, true, readStoreBlob)
	}

	desc, err := selectChild(digest, im, *plat)
	if err != nil {
		return nil, err
	}
	child := oci.FromV1Hash(desc.Digest)
	if !child.Valid() {
		return nil, &ArtifactError{Kind: ArtifactMissingDigest, Digest: child}
	}
	if desc.MediaType.IsIndex() {
		return nil, &ArtifactError{Kind: ArtifactNestedIndex, Digest: child}
	}
	if desc.Size < 0 {
		return nil, &ArtifactError{Kind: ArtifactSizeMismatch, Digest: child, Limit: desc.Size, detail: "negative child descriptor size"}
	}
	childRaw, err := readStoreBlob(ctx, child, desc.Size, maxLayoutMetadataBytes)
	if err != nil {
		return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidManifest, "", child, err)
	}
	vImg, _, err := verifyChildImage(ctx, readStoreBlob, child, childRaw, desc.MediaType, false, make(map[oci.Digest]*VerifiedLayer))
	if err != nil {
		return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidManifest, "", child, err)
	}
	resolvedPl, _, err := verifyOrNormalizePlatform(desc.Platform, vImg.config, true)
	if err != nil {
		return nil, WrapArtifactCauseContext(ctx, ArtifactInvalidConfig, "", child, err)
	}
	return wrapSingleChildVerifiedIndex(child, childRaw, vImg, oci.FromV1Platform(resolvedPl))
}

func (s *Store) readRetainedVerifiedBlob(ctx context.Context, want oci.Digest, wantSize, maxBytes int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !want.Valid() {
		return nil, &ArtifactError{Kind: ArtifactMissingDigest, Digest: want}
	}
	if wantSize > maxBytes {
		return nil, &ArtifactError{Kind: ArtifactSizeLimit, Digest: want, Limit: maxBytes}
	}
	f, err := os.Open(s.ociBlobPath(want))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, &GoneError{Kind: GoneCollected, Digest: want, Blob: want}
		}
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, &ArtifactError{Kind: ArtifactInvalidLayout, Digest: want, detail: "retained blob is not a regular file"}
	}
	if st.Size() < 0 {
		return nil, &ArtifactError{Kind: ArtifactSizeMismatch, Digest: want, Limit: st.Size(), detail: "negative blob size"}
	}
	if st.Size() > maxBytes {
		return nil, &ArtifactError{Kind: ArtifactSizeLimit, Digest: want, Limit: maxBytes}
	}
	if wantSize >= 0 && st.Size() != wantSize {
		return nil, &ArtifactError{Kind: ArtifactSizeMismatch, Digest: want, Limit: wantSize}
	}
	limit := maxBytes
	if wantSize >= 0 {
		limit = wantSize
	}
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > limit {
		if wantSize >= 0 {
			return nil, &ArtifactError{Kind: ArtifactSizeMismatch, Digest: want, Limit: wantSize, detail: "blob grew during read"}
		}
		return nil, &ArtifactError{Kind: ArtifactSizeLimit, Digest: want, Limit: limit}
	}
	if wantSize >= 0 && int64(len(raw)) != wantSize {
		return nil, &ArtifactError{Kind: ArtifactSizeMismatch, Digest: want, Limit: wantSize}
	}
	if got := oci.SHA256Bytes(raw); got != want {
		return nil, &ArtifactError{Kind: ArtifactDigestMismatch, Digest: want, Actual: got}
	}
	return raw, nil
}
