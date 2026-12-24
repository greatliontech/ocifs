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
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/google/uuid"
	"github.com/klauspost/compress/zstd"

	"github.com/greatliontech/ocifs/internal/atomicfile"
)

const (
	maxLayoutMetadataBytes    int64 = 16 << 20
	maxLoadArchiveEntries     int   = 16384
	maxLoadEntryBytes         int64 = 4 << 30
	maxLoadTotalBytes         int64 = 8 << 30
	maxLoadHeaderBytes        int64 = 64 << 20
	maxUncompressedLayerBytes int64 = 4 << 30
)

// FormatPlatform renders `<os>/<arch>` or `<os>/<arch>/<variant>`.
func FormatPlatform(osName, arch, variant string) string {
	if variant != "" {
		return osName + "/" + arch + "/" + variant
	}
	return osName + "/" + arch
}

// ValidPlatformToken reports whether s is a non-empty canonical OCI
// platform segment (`[a-z0-9_-]+`).
func ValidPlatformToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		if !isLower && !isDigit && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// ValidateContainerSymlinkTarget checks that target (for a symlink at
// clean relative slash path entrySlash inside container `/`) contains
// no NUL or backslash bytes and never traverses above `/` via `..`.
// It returns path.Clean(target).
func ValidateContainerSymlinkTarget(entrySlash, target string) (string, error) {
	if target == "" {
		return "", fmt.Errorf("symlink %s has empty target", entrySlash)
	}
	if strings.ContainsAny(target, "\\\x00") {
		return "", fmt.Errorf("symlink %s target %q contains invalid character", entrySlash, target)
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
				return "", fmt.Errorf("symlink %s -> %q escapes container root", entrySlash, target)
			}
			depth--
			continue
		}
		depth++
	}
	return path.Clean(target), nil
}

func sha256Bytes(b []byte) v1.Hash {
	sum := sha256.Sum256(b)
	return v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(sum[:])}
}

// ValidSHA256Hash reports whether h is a canonical lowercase 64-nybble
// SHA-256 digest.
func ValidSHA256Hash(h v1.Hash) bool {
	if h.Algorithm != "sha256" || len(h.Hex) != 64 {
		return false
	}
	for i := 0; i < len(h.Hex); i++ {
		c := h.Hex[i]
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')
		if !isHex {
			return false
		}
	}
	return true
}

func validSHA256Hash(h v1.Hash) bool {
	return ValidSHA256Hash(h)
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
func NewVerifiedLayer(comp []byte, digest, diffID v1.Hash, mt types.MediaType) *VerifiedLayer {
	return &VerifiedLayer{
		comp:      comp,
		digest:    digest,
		diffID:    diffID,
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
	return nil, fmt.Errorf("layer %s not found in image %s", h, img.digest)
}

func (img *VerifiedImage) LayerByDiffID(h v1.Hash) (v1.Layer, error) {
	if l, ok := img.byDiffID[h]; ok {
		return l, nil
	}
	return nil, fmt.Errorf("layer diffID %s not found in image %s", h, img.digest)
}

// PlatformEntry pairs a resolved platform with its child manifest
// digest inside a VerifiedIndex.
type PlatformEntry struct {
	Platform v1.Platform
	Digest   v1.Hash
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
}

func (idx *VerifiedIndex) MediaType() (types.MediaType, error) { return idx.mediaType, nil }
func (idx *VerifiedIndex) Digest() (v1.Hash, error)            { return idx.digest, nil }
func (idx *VerifiedIndex) Hash() v1.Hash                       { return idx.digest }
func (idx *VerifiedIndex) Size() (int64, error)                { return int64(len(idx.rawIndex)), nil }
func (idx *VerifiedIndex) IndexManifest() (*v1.IndexManifest, error) {
	return idx.index.DeepCopy(), nil
}
func (idx *VerifiedIndex) RawManifest() ([]byte, error) { return bytes.Clone(idx.rawIndex), nil }

func (idx *VerifiedIndex) Image(h v1.Hash) (v1.Image, error) {
	if img, ok := idx.images[h]; ok {
		return img, nil
	}
	return nil, fmt.Errorf("image %s not found in index %s", h, idx.digest)
}

func (idx *VerifiedIndex) ImageIndex(h v1.Hash) (v1.ImageIndex, error) {
	return nil, fmt.Errorf("nested image index %s not supported", h)
}

// Entries returns the index's platform entries sorted in canonical
// `<os>/<arch>[/<variant>]` order.
func (idx *VerifiedIndex) Entries() []PlatformEntry {
	return slices.Clone(idx.entries)
}

// Platforms returns the index's platforms in canonical sorted order.
func (idx *VerifiedIndex) Platforms() []v1.Platform {
	out := make([]v1.Platform, len(idx.entries))
	for i, e := range idx.entries {
		out[i] = e.Platform
	}
	return out
}

func openDecompressedBytes(comp []byte) (io.ReadCloser, types.MediaType, error) {
	if len(comp) >= 2 && comp[0] == 0x1f && comp[1] == 0x8b {
		gr, err := gzip.NewReader(bytes.NewReader(comp))
		if err != nil {
			return nil, "", fmt.Errorf("invalid gzip layer stream: %w", err)
		}
		return gr, types.OCILayer, nil
	}
	if len(comp) >= 4 && comp[0] == 0x28 && comp[1] == 0xb5 && comp[2] == 0x2f && comp[3] == 0xfd {
		zr, err := zstd.NewReader(bytes.NewReader(comp), zstd.WithDecoderConcurrency(1))
		if err != nil {
			return nil, "", fmt.Errorf("invalid zstd layer stream: %w", err)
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
				return v1.Hash{}, "", fmt.Errorf("uncompressed layer exceeds %d bytes", maxUncompressedLayerBytes)
			}
			_, _ = h.Write(buf[:n])
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return v1.Hash{}, "", rerr
		}
	}
	if cerr := rc.Close(); cerr != nil {
		return v1.Hash{}, "", cerr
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
		return err
	}
	if lfi.Mode()&fs.ModeSymlink != 0 {
		return fmt.Errorf("layout contains symbolic link %q", relSlash)
	}
	if !lfi.IsDir() {
		return fmt.Errorf("layout path %q is not a directory", relSlash)
	}
	f, err := root.Open(dirOS)
	if err != nil {
		return err
	}
	sfi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	if !os.SameFile(lfi, sfi) {
		_ = f.Close()
		return fmt.Errorf("layout directory %q changed concurrently", relSlash)
	}
	entries, err := f.ReadDir(-1)
	_ = f.Close()
	if err != nil {
		return err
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
			return err
		}
		if clfi.Mode()&fs.ModeSymlink != 0 {
			return fmt.Errorf("layout contains symbolic link %q", childSlash)
		}
		if clfi.IsDir() {
			if err := checkNoSymlinksInRoot(ctx, root, childSlash); err != nil {
				return err
			}
			continue
		}
		if !clfi.Mode().IsRegular() {
			return fmt.Errorf("layout contains non-regular file %q", childSlash)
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
		return nil, err
	}
	if lfi.Mode()&fs.ModeSymlink != 0 {
		return nil, fmt.Errorf("%s is a symbolic link", relSlash)
	}
	if !lfi.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", relSlash)
	}
	if lfi.Size() < 0 || lfi.Size() > maxBytes {
		return nil, fmt.Errorf("%s size %d exceeds limit %d", relSlash, lfi.Size(), maxBytes)
	}
	if wantExact >= 0 && lfi.Size() != wantExact {
		return nil, fmt.Errorf("%s size %d, want %d", relSlash, lfi.Size(), wantExact)
	}
	f, err := root.Open(osPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	sfi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !sfi.Mode().IsRegular() || !os.SameFile(lfi, sfi) {
		return nil, fmt.Errorf("%s changed during read", relSlash)
	}
	limit := maxBytes
	if wantExact >= 0 {
		limit = wantExact
	}
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > limit {
		return nil, fmt.Errorf("%s grew beyond %d bytes", relSlash, limit)
	}
	if wantExact >= 0 && int64(len(raw)) != wantExact {
		return nil, fmt.Errorf("%s read %d bytes, want %d", relSlash, len(raw), wantExact)
	}
	return raw, nil
}

func readVerifiedBlobFromRoot(ctx context.Context, root *os.Root, want v1.Hash, wantSize, maxBytes int64) ([]byte, error) {
	if !validSHA256Hash(want) {
		return nil, fmt.Errorf("unsupported or invalid sha256 digest %q", want)
	}
	if wantSize < 0 || wantSize > maxBytes {
		return nil, fmt.Errorf("blob %s declared size %d out of bounds [0, %d]", want, wantSize, maxBytes)
	}
	relSlash := "blobs/" + want.Algorithm + "/" + want.Hex
	raw, err := readBoundedRegularFromRoot(ctx, root, relSlash, wantSize, maxBytes)
	if err != nil {
		return nil, fmt.Errorf("blob %s: %w", want, err)
	}
	if got := sha256Bytes(raw); got != want {
		return nil, fmt.Errorf("blob %s digest mismatch: got %s", want, got)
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
		return nil, errors.New("layout: empty directory path")
	}
	cleanDir := filepath.Clean(dir)
	lfi, err := os.Lstat(cleanDir)
	if err != nil {
		return nil, err
	}
	if lfi.Mode()&fs.ModeSymlink != 0 {
		return nil, fmt.Errorf("layout: %s is a symbolic link", dir)
	}
	if !lfi.IsDir() {
		return nil, fmt.Errorf("layout: %s is not a directory", dir)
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
		return nil, fmt.Errorf("layout oci-layout: %w", err)
	}
	var marker struct {
		ImageLayoutVersion string `json:"imageLayoutVersion"`
	}
	if err := json.Unmarshal(markerRaw, &marker); err != nil {
		return nil, fmt.Errorf("layout oci-layout: %w", err)
	}
	if marker.ImageLayoutVersion != "1.0.0" {
		return nil, fmt.Errorf("layout imageLayoutVersion %q, want \"1.0.0\"", marker.ImageLayoutVersion)
	}

	rawIdx, err := readBoundedRegularFromRoot(ctx, root, "index.json", -1, maxLayoutMetadataBytes)
	if err != nil {
		return nil, fmt.Errorf("layout index.json: %w", err)
	}
	im, err := v1.ParseIndexManifest(bytes.NewReader(rawIdx))
	if err != nil {
		return nil, fmt.Errorf("layout index.json: %w", err)
	}
	if im.SchemaVersion != 2 {
		return nil, fmt.Errorf("layout index.json schemaVersion %d, want 2", im.SchemaVersion)
	}
	if im.MediaType != "" && !im.MediaType.IsIndex() {
		return nil, fmt.Errorf("layout index.json mediaType %q is not an index", im.MediaType)
	}

	// Unwrap a single-entry top-level wrapper index when present.
	if len(im.Manifests) == 1 && im.Manifests[0].MediaType.IsIndex() {
		wd := im.Manifests[0]
		innerRaw, err := readVerifiedBlobFromRoot(ctx, root, wd.Digest, wd.Size, maxLayoutMetadataBytes)
		if err != nil {
			return nil, fmt.Errorf("layout wrapper index: %w", err)
		}
		innerIM, err := v1.ParseIndexManifest(bytes.NewReader(innerRaw))
		if err != nil {
			return nil, fmt.Errorf("layout wrapper index %s: %w", wd.Digest, err)
		}
		if innerIM.SchemaVersion != 2 {
			return nil, fmt.Errorf("layout inner index %s schemaVersion %d, want 2", wd.Digest, innerIM.SchemaVersion)
		}
		if innerIM.MediaType != "" && !innerIM.MediaType.IsIndex() {
			return nil, fmt.Errorf("layout inner index %s mediaType %q is not an index", wd.Digest, innerIM.MediaType)
		}
		rawIdx = innerRaw
		im = innerIM
	}

	return verifyIndexManifest(ctx, "layout index", rawIdx, im, im.MediaType, normalize, func(ctx context.Context, want v1.Hash, wantSize, maxBytes int64) ([]byte, error) {
		return readVerifiedBlobFromRoot(ctx, root, want, wantSize, maxBytes)
	})
}

type verifiedBlobReader func(ctx context.Context, want v1.Hash, wantSize, maxBytes int64) ([]byte, error)

func verifyChildImage(
	ctx context.Context,
	readBlob verifiedBlobReader,
	manDigest v1.Hash,
	rawMan []byte,
	descMT types.MediaType,
	allowUnknownConfig bool,
	verifiedLayers map[v1.Hash]*VerifiedLayer,
) (*VerifiedImage, bool, error) {
	kind, manMT, err := manifestKind(rawMan)
	if err != nil {
		return nil, false, err
	}
	if kind != kindManifest {
		return nil, false, errors.New("is not an image manifest")
	}
	if descMT != "" && !descMT.IsImage() {
		return nil, false, fmt.Errorf("unsupported descriptor mediaType %q", descMT)
	}
	m, err := v1.ParseManifest(bytes.NewReader(rawMan))
	if err != nil {
		return nil, false, err
	}
	if m.MediaType != "" && descMT != "" && m.MediaType != descMT {
		return nil, false, fmt.Errorf("mediaType %q mismatches descriptor %q", m.MediaType, descMT)
	}
	if m.Config.Size < 0 {
		return nil, false, fmt.Errorf("config %s has negative size %d", m.Config.Digest, m.Config.Size)
	}
	rawCfg, err := readBlob(ctx, m.Config.Digest, m.Config.Size, maxLayoutMetadataBytes)
	if err != nil {
		return nil, false, fmt.Errorf("config %s: %w", m.Config.Digest, err)
	}
	cfg, err := v1.ParseConfigFile(bytes.NewReader(rawCfg))
	if err != nil {
		return nil, false, fmt.Errorf("config %s: %w", m.Config.Digest, err)
	}
	if allowUnknownConfig && isUnknownAttestationPlatform(&v1.Platform{OS: cfg.OS, Architecture: cfg.Architecture}) {
		return nil, true, nil
	}
	if !ValidPlatformToken(cfg.OS) || !ValidPlatformToken(cfg.Architecture) || (cfg.Variant != "" && !ValidPlatformToken(cfg.Variant)) {
		return nil, false, fmt.Errorf("config %s carries invalid platform %q/%q/%q", m.Config.Digest, cfg.OS, cfg.Architecture, cfg.Variant)
	}
	if len(cfg.RootFS.DiffIDs) != len(m.Layers) {
		return nil, false, fmt.Errorf("manifest %s has %d layers and %d rootfs diff_ids", manDigest, len(m.Layers), len(cfg.RootFS.DiffIDs))
	}

	imgLayers := make([]v1.Layer, len(m.Layers))
	byDigest := make(map[v1.Hash]v1.Layer, len(m.Layers))
	byDiffID := make(map[v1.Hash]v1.Layer, len(m.Layers))
	for k, ld := range m.Layers {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if ld.Size < 0 {
			return nil, false, fmt.Errorf("layer %d (%s) has negative size %d", k, ld.Digest, ld.Size)
		}
		if !validSHA256Hash(cfg.RootFS.DiffIDs[k]) {
			return nil, false, fmt.Errorf("layer %d has invalid diff_id %q", k, cfg.RootFS.DiffIDs[k])
		}
		vl, ok := verifiedLayers[ld.Digest]
		if !ok {
			compBytes, err := readBlob(ctx, ld.Digest, ld.Size, maxLoadEntryBytes)
			if err != nil {
				return nil, false, fmt.Errorf("layer %d (%s): %w", k, ld.Digest, err)
			}
			gotDiffID, detectedMT, err := computeUncompressedDiffID(ctx, compBytes)
			if err != nil {
				return nil, false, fmt.Errorf("layer %d (%s): %w", k, ld.Digest, err)
			}
			if gotDiffID != cfg.RootFS.DiffIDs[k] {
				return nil, false, fmt.Errorf("layer %d (%s) uncompressed diff_id %s, want %s", k, ld.Digest, gotDiffID, cfg.RootFS.DiffIDs[k])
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
			verifiedLayers[ld.Digest] = vl
		} else {
			if int64(len(vl.comp)) != ld.Size {
				return nil, false, fmt.Errorf("layer %d (%s) size %d, want %d", k, ld.Digest, len(vl.comp), ld.Size)
			}
			if vl.diffID != cfg.RootFS.DiffIDs[k] {
				return nil, false, fmt.Errorf("layer %d (%s) diff_id %s, want %s", k, ld.Digest, vl.diffID, cfg.RootFS.DiffIDs[k])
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
		digest:      manDigest,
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
	scope string,
	rawIdx []byte,
	im *v1.IndexManifest,
	topMT types.MediaType,
	normalize bool,
	readBlob verifiedBlobReader,
) (*VerifiedIndex, error) {
	if len(im.Manifests) == 0 {
		return nil, fmt.Errorf("%s lists no manifests", scope)
	}

	verifiedLayers := make(map[v1.Hash]*VerifiedLayer)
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
		if md.MediaType.IsIndex() {
			return nil, fmt.Errorf("%s child %s is a nested index", scope, md.Digest)
		}
		if md.Size < 0 {
			return nil, fmt.Errorf("%s child %s has negative size %d", scope, md.Digest, md.Size)
		}
		rawMan, err := readBlob(ctx, md.Digest, md.Size, maxLayoutMetadataBytes)
		if err != nil {
			return nil, fmt.Errorf("%s child %s: %w", scope, md.Digest, err)
		}
		vImg, skipUnknown, err := verifyChildImage(ctx, readBlob, md.Digest, rawMan, md.MediaType, normalize && isEmptyPlatform(md.Platform), verifiedLayers)
		if err != nil {
			return nil, fmt.Errorf("%s child %s: %w", scope, md.Digest, err)
		}
		if skipUnknown {
			needsRewrite = true
			continue
		}

		resolvedPl, rewrotePl, err := verifyOrNormalizePlatform(md.Platform, vImg.config, normalize)
		if err != nil {
			return nil, fmt.Errorf("%s child %s: %w", scope, md.Digest, err)
		}
		if rewrotePl {
			pCopy := resolvedPl
			md.Platform = &pCopy
			if md.MediaType == "" {
				md.MediaType = vImg.mediaType
			}
			needsRewrite = true
		}

		platKey := FormatPlatform(resolvedPl.OS, resolvedPl.Architecture, resolvedPl.Variant)
		if seenPlatforms[platKey] {
			return nil, fmt.Errorf("%s carries duplicate platform %s", scope, platKey)
		}
		seenPlatforms[platKey] = true

		images[md.Digest] = vImg
		keptManifests = append(keptManifests, md)
		entries = append(entries, PlatformEntry{
			Platform: resolvedPl,
			Digest:   md.Digest,
		})
	}

	if len(keptManifests) == 0 {
		return nil, fmt.Errorf("%s contains no platform image manifests", scope)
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

	sort.Slice(entries, func(i, j int) bool {
		pi := FormatPlatform(entries[i].Platform.OS, entries[i].Platform.Architecture, entries[i].Platform.Variant)
		pj := FormatPlatform(entries[j].Platform.OS, entries[j].Platform.Architecture, entries[j].Platform.Variant)
		return pi < pj
	})

	return &VerifiedIndex{
		rawIndex:  rawIdx,
		index:     im,
		digest:    sha256Bytes(rawIdx),
		mediaType: topMT,
		images:    images,
		entries:   entries,
	}, nil
}

func isEmptyPlatform(p *v1.Platform) bool {
	return p == nil || (p.OS == "" && p.Architecture == "" && p.Variant == "" && p.OSVersion == "" && len(p.OSFeatures) == 0 && len(p.Features) == 0)
}

func isUnknownAttestationPlatform(p *v1.Platform) bool {
	return p != nil && p.OS == "unknown" && p.Architecture == "unknown"
}

func verifyOrNormalizePlatform(descPl *v1.Platform, cfg *v1.ConfigFile, normalize bool) (v1.Platform, bool, error) {
	if isEmptyPlatform(descPl) {
		if !normalize {
			return v1.Platform{}, false, errors.New("index descriptor is missing platform")
		}
		return v1.Platform{
			OS:           cfg.OS,
			Architecture: cfg.Architecture,
			Variant:      cfg.Variant,
			OSVersion:    cfg.OSVersion,
		}, true, nil
	}
	if !ValidPlatformToken(descPl.OS) || !ValidPlatformToken(descPl.Architecture) || (descPl.Variant != "" && !ValidPlatformToken(descPl.Variant)) {
		return v1.Platform{}, false, fmt.Errorf("descriptor carries invalid platform %q/%q/%q", descPl.OS, descPl.Architecture, descPl.Variant)
	}
	if descPl.OS != cfg.OS || descPl.Architecture != cfg.Architecture {
		return v1.Platform{}, false, fmt.Errorf("descriptor platform %s/%s mismatches config %s/%s", descPl.OS, descPl.Architecture, cfg.OS, cfg.Architecture)
	}
	out := *descPl
	rewrote := false
	if out.Variant == "" && cfg.Variant != "" {
		if !normalize {
			return v1.Platform{}, false, fmt.Errorf("descriptor variant %q mismatches config variant %q", out.Variant, cfg.Variant)
		}
		out.Variant = cfg.Variant
		rewrote = true
	} else if out.Variant != cfg.Variant {
		return v1.Platform{}, false, fmt.Errorf("descriptor variant %q mismatches config variant %q", out.Variant, cfg.Variant)
	}
	if out.OSVersion != "" && cfg.OSVersion != "" && out.OSVersion != cfg.OSVersion {
		return v1.Platform{}, false, fmt.Errorf("descriptor os.version %q mismatches config os.version %q", out.OSVersion, cfg.OSVersion)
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
		return "", errors.New("empty archive entry path")
	}
	if strings.ContainsAny(raw, "\\\x00") {
		return "", fmt.Errorf("archive entry %q contains invalid character", raw)
	}
	if strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("archive entry %q must be relative", raw)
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
			return "", fmt.Errorf("archive entry %q contains '..' traversal", raw)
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
		return 0, fmt.Errorf("archive stream exceeds %d bytes", c.limit)
	}
	if int64(len(p)) > maxRead {
		p = p[:maxRead]
	}
	n, err := c.r.Read(p)
	c.remaining -= int64(n)
	if c.remaining < 0 {
		return 0, fmt.Errorf("archive stream exceeds %d bytes", c.limit)
	}
	if ctxErr := c.ctx.Err(); ctxErr != nil && !errors.Is(err, io.EOF) {
		return n, ctxErr
	}
	return n, err
}

func extractBoundedArchive(ctx context.Context, archivePath string, dstRoot *os.Root) error {
	f, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer f.Close()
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
	if hdr, err := br.Peek(4); err == nil && hdr[0] == 0x28 && hdr[1] == 0xb5 && hdr[2] == 0x2f && hdr[3] == 0xfd {
		zr, zerr := zstd.NewReader(br, zstd.WithDecoderConcurrency(1))
		if zerr != nil {
			return fmt.Errorf("archive zstd stream: %w", zerr)
		}
		defer zr.Close()
		stream = zr
	} else if hdr2, err2 := br.Peek(2); err2 == nil && hdr2[0] == 0x1f && hdr2[1] == 0x8b {
		gr, gerr := gzip.NewReader(br)
		if gerr != nil {
			return fmt.Errorf("archive gzip stream: %w", gerr)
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
			return fmt.Errorf("reading archive tar: %w", err)
		}
		entries++
		if entries > maxLoadArchiveEntries {
			return fmt.Errorf("archive exceeds %d entries", maxLoadArchiveEntries)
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
			return fmt.Errorf("archive entry %q targets archive root", hdr.Name)
		}

		osRel := filepath.FromSlash(cleanRel)
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := dstRoot.MkdirAll(osRel, 0o755); err != nil {
				return err
			}
		case tar.TypeReg, tar.TypeRegA:
			if seenFiles[cleanRel] {
				return fmt.Errorf("duplicate archive entry %q", cleanRel)
			}
			if hdr.Size < 0 || hdr.Size > maxLoadEntryBytes {
				return fmt.Errorf("archive entry %q size %d out of bounds [0, %d]", cleanRel, hdr.Size, maxLoadEntryBytes)
			}
			if totalBytes+hdr.Size > maxTotalBytes {
				return fmt.Errorf("archive total size exceeds %d bytes", maxTotalBytes)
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
				return cerr
			}
			if closeErr != nil {
				return closeErr
			}
			if copied != hdr.Size {
				return fmt.Errorf("archive entry %q read %d bytes, want %d", cleanRel, copied, hdr.Size)
			}
			totalBytes += copied
			seenFiles[cleanRel] = true
		case tar.TypeLink:
			if seenFiles[cleanRel] {
				return fmt.Errorf("duplicate archive entry %q", cleanRel)
			}
			targetRel, err := cleanArchiveRelPath(hdr.Linkname)
			if err != nil || targetRel == "." {
				return fmt.Errorf("invalid hardlink target %q in archive", hdr.Linkname)
			}
			if parent := path.Dir(cleanRel); parent != "." {
				if err := dstRoot.MkdirAll(filepath.FromSlash(parent), 0o755); err != nil {
					return err
				}
			}
			if err := dstRoot.Link(filepath.FromSlash(targetRel), osRel); err != nil {
				return err
			}
			seenFiles[cleanRel] = true
		case tar.TypeSymlink:
			if seenFiles[cleanRel] {
				return fmt.Errorf("duplicate archive entry %q", cleanRel)
			}
			if strings.HasPrefix(hdr.Linkname, "/") {
				return fmt.Errorf("archive symlink %s -> %q must be relative", cleanRel, hdr.Linkname)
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
			return fmt.Errorf("unsupported archive entry %q type %q", cleanRel, hdr.Typeflag)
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
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", relSlash)
	}
	if st.Size() < 0 || st.Size() > maxBytes {
		return nil, fmt.Errorf("%s size %d exceeds %d bytes", relSlash, st.Size(), maxBytes)
	}
	raw, err := io.ReadAll(io.LimitReader(f, st.Size()+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) != st.Size() {
		return nil, fmt.Errorf("%s size changed during read", relSlash)
	}
	return raw, nil
}

func readVerifiedDockerSaveRoot(ctx context.Context, root *os.Root) (*VerifiedIndex, error) {
	manRaw, err := readDockerSaveRegular(ctx, root, "manifest.json", maxLayoutMetadataBytes)
	if err != nil {
		return nil, fmt.Errorf("docker archive manifest.json: %w", err)
	}
	var entries []dockerSaveManifestEntry
	if err := json.Unmarshal(manRaw, &entries); err != nil {
		return nil, fmt.Errorf("docker archive manifest.json: %w", err)
	}
	if len(entries) == 0 {
		return nil, errors.New("docker archive manifest.json lists no images")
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

	for idx, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cfgRel, err := cleanArchiveRelPath(entry.Config)
		if err != nil || cfgRel == "." {
			return nil, fmt.Errorf("docker archive entry %d invalid config path %q", idx, entry.Config)
		}
		rawCfg, err := readDockerSaveRegular(ctx, root, cfgRel, maxLayoutMetadataBytes)
		if err != nil {
			return nil, fmt.Errorf("docker archive entry %d config %q: %w", idx, cfgRel, err)
		}
		cfg, err := v1.ParseConfigFile(bytes.NewReader(rawCfg))
		if err != nil {
			return nil, fmt.Errorf("docker archive entry %d config %q: %w", idx, cfgRel, err)
		}
		if !ValidPlatformToken(cfg.OS) || !ValidPlatformToken(cfg.Architecture) || (cfg.Variant != "" && !ValidPlatformToken(cfg.Variant)) {
			return nil, fmt.Errorf("docker archive entry %d config carries invalid platform %q/%q/%q", idx, cfg.OS, cfg.Architecture, cfg.Variant)
		}
		platKey := FormatPlatform(cfg.OS, cfg.Architecture, cfg.Variant)
		if seenPlatforms[platKey] {
			return nil, fmt.Errorf("docker archive carries duplicate platform %s", platKey)
		}
		seenPlatforms[platKey] = true

		if len(entry.Layers) != len(cfg.RootFS.DiffIDs) {
			return nil, fmt.Errorf("docker archive entry %d has %d layers and %d rootfs diff_ids", idx, len(entry.Layers), len(cfg.RootFS.DiffIDs))
		}

		layerDescs := make([]v1.Descriptor, len(entry.Layers))
		imgLayers := make([]v1.Layer, len(entry.Layers))
		byDigest := make(map[v1.Hash]v1.Layer, len(entry.Layers))
		byDiffID := make(map[v1.Hash]v1.Layer, len(entry.Layers))

		for k, rawLayerRel := range entry.Layers {
			if !validSHA256Hash(cfg.RootFS.DiffIDs[k]) {
				return nil, fmt.Errorf("docker archive entry %d layer %d invalid diff_id %q", idx, k, cfg.RootFS.DiffIDs[k])
			}
			layerRel, err := cleanArchiveRelPath(rawLayerRel)
			if err != nil || layerRel == "." {
				return nil, fmt.Errorf("docker archive entry %d layer %d invalid path %q", idx, k, rawLayerRel)
			}
			compBytes, err := readDockerSaveRegular(ctx, root, layerRel, maxLoadEntryBytes)
			if err != nil {
				return nil, fmt.Errorf("docker archive entry %d layer %q: %w", idx, layerRel, err)
			}
			compDigest := sha256Bytes(compBytes)
			vl, ok := verifiedLayers[compDigest]
			if !ok {
				gotDiffID, detectedMT, err := computeUncompressedDiffID(ctx, compBytes)
				if err != nil {
					return nil, fmt.Errorf("docker archive entry %d layer %q: %w", idx, layerRel, err)
				}
				if gotDiffID != cfg.RootFS.DiffIDs[k] {
					return nil, fmt.Errorf("docker archive entry %d layer %q diff_id %s, want %s", idx, layerRel, gotDiffID, cfg.RootFS.DiffIDs[k])
				}
				vl = &VerifiedLayer{
					comp:      compBytes,
					digest:    compDigest,
					diffID:    gotDiffID,
					mediaType: detectedMT,
				}
				verifiedLayers[compDigest] = vl
			} else if vl.diffID != cfg.RootFS.DiffIDs[k] {
				return nil, fmt.Errorf("docker archive entry %d layer %q diff_id %s, want %s", idx, layerRel, vl.diffID, cfg.RootFS.DiffIDs[k])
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

		cfgDigest := sha256Bytes(rawCfg)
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
		manDigest := sha256Bytes(rawMan)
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
			Platform: c.pl,
			Digest:   c.desc.Digest,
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
		digest:    sha256Bytes(rawIdx),
		mediaType: types.OCIImageIndex,
		images:    images,
		entries:   platEntries,
	}, nil
}

func (s *Store) writeVerifiedOCIBlob(ctx context.Context, want v1.Hash, wantSize int64, open func() (io.ReadCloser, error)) error {
	if !validSHA256Hash(want) {
		return fmt.Errorf("invalid sha256 digest %q", want)
	}
	if wantSize < 0 {
		return fmt.Errorf("blob %s has negative declared size %d", want, wantSize)
	}
	dstPath := s.ociBlobPath(want)
	if st, err := os.Stat(dstPath); err == nil {
		if st.Size() != wantSize {
			return fmt.Errorf("retained blob %s has size %d, want %d", want, st.Size(), wantSize)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	rc, err := open()
	if err != nil {
		return err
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
				return fmt.Errorf("blob %s stream exceeded declared %d bytes", want, wantSize)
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
			return rerr
		}
	}
	if written != wantSize {
		w.Abort()
		return fmt.Errorf("blob %s stream length %d, want %d", want, written, wantSize)
	}
	got := v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(h.Sum(nil))}
	if got != want {
		w.Abort()
		return fmt.Errorf("blob %s digest mismatch: got %s", want, got)
	}
	if err := w.CommitNew(dstPath, 0o644); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	return nil
}

// LoadIndex ingests a verified v1.ImageIndex into the store's
// localimages namespace under the ingest lease, verifying all child
// manifest, config, and layer digests before publishing the root row.
func (s *Store) LoadIndex(ctx context.Context, ii v1.ImageIndex) (v1.Hash, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return v1.Hash{}, err
	}
	if ii == nil {
		return v1.Hash{}, errors.New("load: nil image index")
	}

	rawIdx, err := ii.RawManifest()
	if err != nil {
		return v1.Hash{}, err
	}
	topDigest := sha256Bytes(rawIdx)
	if claimed, err := ii.Digest(); err != nil {
		return v1.Hash{}, err
	} else if claimed != topDigest {
		return v1.Hash{}, fmt.Errorf("load: index digest %s mismatches raw bytes %s", claimed, topDigest)
	}
	im, err := v1.ParseIndexManifest(bytes.NewReader(rawIdx))
	if err != nil {
		return v1.Hash{}, fmt.Errorf("load: index %s: %w", topDigest, err)
	}
	if len(im.Manifests) == 0 {
		return v1.Hash{}, errors.New("load: index lists no manifests")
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
			return v1.Hash{}, err
		}
		if md.MediaType.IsIndex() {
			return v1.Hash{}, fmt.Errorf("load: child %s is a nested index", md.Digest)
		}
		if !validSHA256Hash(md.Digest) {
			return v1.Hash{}, fmt.Errorf("load: child descriptor has invalid digest %q", md.Digest)
		}
		if md.Size < 0 {
			return v1.Hash{}, fmt.Errorf("load: child %s has negative size %d", md.Digest, md.Size)
		}
		img, err := ii.Image(md.Digest)
		if err != nil {
			return v1.Hash{}, fmt.Errorf("load: child %s: %w", md.Digest, err)
		}
		rawMan, err := img.RawManifest()
		if err != nil {
			return v1.Hash{}, fmt.Errorf("load: child %s: %w", md.Digest, err)
		}
		if got := sha256Bytes(rawMan); got != md.Digest || int64(len(rawMan)) != md.Size {
			return v1.Hash{}, fmt.Errorf("load: child %s hash/size %s/%d, want %s/%d", md.Digest, got, len(rawMan), md.Digest, md.Size)
		}
		kind, _, err := manifestKind(rawMan)
		if err != nil {
			return v1.Hash{}, fmt.Errorf("load: child %s: %w", md.Digest, err)
		}
		if kind != kindManifest {
			return v1.Hash{}, fmt.Errorf("load: child %s is not an image manifest", md.Digest)
		}
		m, err := v1.ParseManifest(bytes.NewReader(rawMan))
		if err != nil {
			return v1.Hash{}, fmt.Errorf("load: child %s: %w", md.Digest, err)
		}
		if !validSHA256Hash(m.Config.Digest) {
			return v1.Hash{}, fmt.Errorf("load: child %s config has invalid digest %q", md.Digest, m.Config.Digest)
		}
		if m.Config.Size < 0 {
			return v1.Hash{}, fmt.Errorf("load: child %s config %s has negative size %d", md.Digest, m.Config.Digest, m.Config.Size)
		}
		rawCfg, err := img.RawConfigFile()
		if err != nil {
			return v1.Hash{}, fmt.Errorf("load: child %s config: %w", md.Digest, err)
		}
		if got := sha256Bytes(rawCfg); got != m.Config.Digest || int64(len(rawCfg)) != m.Config.Size {
			return v1.Hash{}, fmt.Errorf("load: child %s config hash/size %s/%d, want %s/%d", md.Digest, got, len(rawCfg), m.Config.Digest, m.Config.Size)
		}
		cfg, err := v1.ParseConfigFile(bytes.NewReader(rawCfg))
		if err != nil {
			return v1.Hash{}, fmt.Errorf("load: child %s config: %w", md.Digest, err)
		}
		resolvedPl, _, err := verifyOrNormalizePlatform(md.Platform, cfg, false)
		if err != nil {
			return v1.Hash{}, fmt.Errorf("load: child %s: %w", md.Digest, err)
		}
		platKey := FormatPlatform(resolvedPl.OS, resolvedPl.Architecture, resolvedPl.Variant)
		if seenPlatforms[platKey] {
			return v1.Hash{}, fmt.Errorf("load: index carries duplicate platform %s", platKey)
		}
		seenPlatforms[platKey] = true
		if len(cfg.RootFS.DiffIDs) != len(m.Layers) {
			return v1.Hash{}, fmt.Errorf("load: child %s has %d layers and %d diff_ids", md.Digest, len(m.Layers), len(cfg.RootFS.DiffIDs))
		}
		layers, err := img.Layers()
		if err != nil {
			return v1.Hash{}, fmt.Errorf("load: child %s layers: %w", md.Digest, err)
		}
		if len(layers) != len(m.Layers) {
			return v1.Hash{}, fmt.Errorf("load: child %s returned %d layers for %d descriptors", md.Digest, len(layers), len(m.Layers))
		}
		for k, ld := range m.Layers {
			if ld.MediaType.IsIndex() {
				return v1.Hash{}, fmt.Errorf("load: child %s layer %d carries index mediaType %q", md.Digest, k, ld.MediaType)
			}
			if !validSHA256Hash(ld.Digest) {
				return v1.Hash{}, fmt.Errorf("load: child %s layer %d has invalid digest %q", md.Digest, k, ld.Digest)
			}
			if ld.Size < 0 {
				return v1.Hash{}, fmt.Errorf("load: child %s layer %d (%s) has negative size %d", md.Digest, k, ld.Digest, ld.Size)
			}
			if !validSHA256Hash(cfg.RootFS.DiffIDs[k]) {
				return v1.Hash{}, fmt.Errorf("load: child %s layer %d has invalid diff_id %q", md.Digest, k, cfg.RootFS.DiffIDs[k])
			}
			gotDiffID, err := layers[k].DiffID()
			if err != nil {
				return v1.Hash{}, fmt.Errorf("load: child %s layer %d diffID: %w", md.Digest, k, err)
			}
			if gotDiffID != cfg.RootFS.DiffIDs[k] {
				return v1.Hash{}, fmt.Errorf("load: child %s layer %d diffID %s, want %s", md.Digest, k, gotDiffID, cfg.RootFS.DiffIDs[k])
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
		return v1.Hash{}, err
	}
	defer func() { _ = s.ReleaseIngestLease(context.WithoutCancel(ctx), tok) }()
	s.ingestMu.Lock()
	defer s.ingestMu.Unlock()

	for _, c := range children {
		if err := ctx.Err(); err != nil {
			return v1.Hash{}, err
		}
		for k, ld := range c.man.Layers {
			lyr := c.layers[k]
			if err := s.writeVerifiedOCIBlob(ctx, ld.Digest, ld.Size, func() (io.ReadCloser, error) {
				return lyr.Compressed()
			}); err != nil {
				return v1.Hash{}, fmt.Errorf("load: child %s layer %s: %w", c.desc.Digest, ld.Digest, err)
			}
		}
		if err := s.writeVerifiedOCIBlob(ctx, c.man.Config.Digest, c.man.Config.Size, func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(c.rawCfg)), nil
		}); err != nil {
			return v1.Hash{}, err
		}
		if err := s.writeVerifiedOCIBlob(ctx, c.desc.Digest, c.desc.Size, func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(c.rawMan)), nil
		}); err != nil {
			return v1.Hash{}, err
		}
	}

	if err := s.writeVerifiedOCIBlob(ctx, topDigest, int64(len(rawIdx)), func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(rawIdx)), nil
	}); err != nil {
		return v1.Hash{}, err
	}
	if err := s.appendDescriptor(v1.Descriptor{
		MediaType: topMT,
		Size:      int64(len(rawIdx)),
		Digest:    topDigest,
	}); err != nil {
		return v1.Hash{}, err
	}
	if err := s.bk.LocalImagePut(ctx, topDigest, time.Now().Unix()); err != nil {
		return v1.Hash{}, err
	}
	return topDigest, nil
}

// Load ingests an on-disk OCI Image Layout directory, an OCI Image
// Layout tar/tar.gz/tar.zst archive, or a docker save archive into
// localimages and returns the local top-level digest and available
// platforms.
func (s *Store) Load(ctx context.Context, srcPath string) (v1.Hash, []v1.Platform, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return v1.Hash{}, nil, err
	}
	if strings.TrimSpace(srcPath) == "" {
		return v1.Hash{}, nil, errors.New("load: empty path")
	}
	cleanPath := filepath.Clean(srcPath)
	lfi, err := os.Lstat(cleanPath)
	if err != nil {
		return v1.Hash{}, nil, err
	}
	if lfi.Mode()&fs.ModeSymlink != 0 {
		return v1.Hash{}, nil, fmt.Errorf("load: %s is a symbolic link", srcPath)
	}

	var vIdx *VerifiedIndex
	if lfi.IsDir() {
		vIdx, err = ReadVerifiedLayoutDir(ctx, cleanPath, true)
		if err != nil {
			return v1.Hash{}, nil, err
		}
	} else if lfi.Mode().IsRegular() {
		vIdx, err = s.readVerifiedArchive(ctx, cleanPath, srcPath)
		if err != nil {
			return v1.Hash{}, nil, err
		}
	} else {
		return v1.Hash{}, nil, fmt.Errorf("load: %s is neither a directory nor a regular file", srcPath)
	}

	topDigest, err := s.LoadIndex(ctx, vIdx)
	if err != nil {
		return v1.Hash{}, nil, err
	}
	return topDigest, vIdx.Platforms(), nil
}

func (s *Store) readVerifiedArchive(ctx context.Context, cleanPath, displayPath string) (*VerifiedIndex, error) {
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
	tmpRoot, err := os.OpenRoot(tmpDir)
	if err != nil {
		return nil, err
	}
	defer tmpRoot.Close()

	if err := extractBoundedArchive(ctx, cleanPath, tmpRoot); err != nil {
		return nil, fmt.Errorf("load %s: %w", displayPath, err)
	}
	var vIdx *VerifiedIndex
	if _, statErr := tmpRoot.Lstat("oci-layout"); statErr == nil {
		vIdx, err = readVerifiedLayoutRoot(ctx, tmpRoot, true)
	} else if errors.Is(statErr, fs.ErrNotExist) {
		vIdx, err = readVerifiedDockerSaveRoot(ctx, tmpRoot)
	} else {
		err = statErr
	}
	if err != nil {
		return nil, fmt.Errorf("load %s: %w", displayPath, err)
	}
	return vIdx, nil
}

// ReadIndex pins digest for the call's span (failing with ErrGone if
// collected or condemned) and reconstructs a cryptographically verified
// in-memory VerifiedIndex from the store's retained OCI blobs, wrapping
// a single manifest in a single-entry OCI Image Index carrying its
// configuration platform.
func (s *Store) ReadIndex(ctx context.Context, digest v1.Hash) (*VerifiedIndex, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !validSHA256Hash(digest) {
		return nil, fmt.Errorf("index: invalid sha256 digest %q", digest)
	}

	opClaim, err := s.BeginOp(ctx, opKindIndex, []v1.Hash{digest}, nil)
	if err != nil {
		if errors.Is(err, ErrCondemned) {
			return nil, fmt.Errorf("index %s: %w", digest, ErrGone)
		}
		return nil, err
	}
	defer func() { _ = s.EndOp(context.WithoutCancel(ctx), opClaim) }()

	readStoreBlob := func(ctx context.Context, want v1.Hash, wantSize, maxBytes int64) ([]byte, error) {
		return s.readRetainedVerifiedBlob(ctx, want, wantSize, maxBytes)
	}

	topRaw, err := readStoreBlob(ctx, digest, -1, maxLayoutMetadataBytes)
	if err != nil {
		return nil, fmt.Errorf("index %s: %w", digest, err)
	}
	topKind, topMT, err := manifestKind(topRaw)
	if err != nil {
		return nil, fmt.Errorf("index %s: %w", digest, err)
	}

	if topKind == kindManifest {
		vImg, _, err := verifyChildImage(ctx, readStoreBlob, digest, topRaw, topMT, false, make(map[v1.Hash]*VerifiedLayer))
		if err != nil {
			return nil, fmt.Errorf("index %s: %w", digest, err)
		}
		childMT := vImg.mediaType
		if childMT == "" {
			childMT = types.OCIManifestSchema1
		}
		pl := v1.Platform{
			OS:           vImg.config.OS,
			Architecture: vImg.config.Architecture,
			Variant:      vImg.config.Variant,
			OSVersion:    vImg.config.OSVersion,
		}
		pCopy := pl
		im := &v1.IndexManifest{
			SchemaVersion: 2,
			MediaType:     types.OCIImageIndex,
			Manifests: []v1.Descriptor{{
				MediaType: childMT,
				Size:      int64(len(topRaw)),
				Digest:    digest,
				Platform:  &pCopy,
			}},
		}
		rawIdx, err := json.Marshal(im)
		if err != nil {
			return nil, err
		}
		return &VerifiedIndex{
			rawIndex:  rawIdx,
			index:     im,
			digest:    sha256Bytes(rawIdx),
			mediaType: types.OCIImageIndex,
			images:    map[v1.Hash]v1.Image{digest: vImg},
			entries: []PlatformEntry{{
				Platform: pl,
				Digest:   digest,
			}},
		}, nil
	}

	im, err := v1.ParseIndexManifest(bytes.NewReader(topRaw))
	if err != nil {
		return nil, fmt.Errorf("index %s: %w", digest, err)
	}
	return verifyIndexManifest(ctx, "index "+digest.String(), topRaw, im, topMT, true, readStoreBlob)
}

func (s *Store) readRetainedVerifiedBlob(ctx context.Context, want v1.Hash, wantSize, maxBytes int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !validSHA256Hash(want) {
		return nil, fmt.Errorf("invalid sha256 digest %q", want)
	}
	if wantSize > maxBytes {
		return nil, fmt.Errorf("blob %s declared size %d exceeds limit %d", want, wantSize, maxBytes)
	}
	f, err := os.Open(s.ociBlobPath(want))
	if err != nil {
		return nil, blobErr(err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, fmt.Errorf("blob %s is not a regular file", want)
	}
	if st.Size() < 0 || st.Size() > maxBytes {
		return nil, fmt.Errorf("blob %s size %d exceeds limit %d", want, st.Size(), maxBytes)
	}
	if wantSize >= 0 && st.Size() != wantSize {
		return nil, fmt.Errorf("blob %s size %d, want %d", want, st.Size(), wantSize)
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
		return nil, fmt.Errorf("blob %s grew beyond %d bytes", want, limit)
	}
	if wantSize >= 0 && int64(len(raw)) != wantSize {
		return nil, fmt.Errorf("blob %s size %d, want %d", want, len(raw), wantSize)
	}
	if got := sha256Bytes(raw); got != want {
		return nil, fmt.Errorf("blob %s digest mismatch: got %s", want, got)
	}
	return raw, nil
}
