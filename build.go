package ocifs

import (
	"archive/tar"
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/klauspost/compress/zstd"

	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/store"
)

// Compression selects the deterministic framing applied to directory
// layers assembled by BuildIndex.
type Compression uint8

const (
	// CompressionGzip compresses layers with deterministic gzip
	// (zeroed modification time and unknown OS byte 255) using the
	// standard OCI gzipped tar layer media type.
	CompressionGzip Compression = iota
	// CompressionZstd compresses layers with deterministic
	// single-threaded zstd using the standard OCI zstd-compressed tar
	// layer media type.
	CompressionZstd
	// CompressionNone emits uncompressed PAX tar layers using the
	// standard OCI uncompressed tar layer media type.
	CompressionNone
)

// EntryOverride overrides the permission bits and numeric ownership of
// a single path inside a LayerSource directory.
type EntryOverride struct {
	Mode *fs.FileMode
	UID  *int
	GID  *int
}

// LayerSource configures one directory tree packaged as a deterministic
// OCI layer.
type LayerSource struct {
	Dir                 string
	Executables         []string
	RequireExecutables  bool
	ForbidSymlinks      bool
	AllowCaseCollisions bool
	UID                 int
	GID                 int
	Overrides           map[string]EntryOverride
}

// ImageConfig specifies runtime execution parameters, environment
// variables, labels, and per-manifest annotations for a built OCI
// image.
type ImageConfig struct {
	Entrypoint                []string
	ClearEntrypoint           bool
	RequireEntrypointInLayers bool
	Cmd                       []string
	ClearCmd                  bool
	Env                       []string
	ClearBaseEnv              bool
	User                      string
	WorkingDir                string
	ExposedPorts              []string
	Volumes                   []string
	StopSignal                string
	Labels                    map[string]string
	Annotations               map[string]string
}

// BaseSource selects an optional base image or index for a platform
// build, either by explicit remote digest reference (`Ref`) or from an
// already-verified local `*Index` (`Index`). At most one field may be
// set.
type BaseSource struct {
	Ref   string
	Index *Index
}

// PlatformSpec configures one target platform (`<os>/<arch>[/<variant>]`)
// inside a BuildSpec.
type PlatformSpec struct {
	Base   BaseSource
	Layers []LayerSource
	Config *ImageConfig
}

// BuildSpec specifies a containerless, deterministic multi-platform OCI
// image index build (api.md REQ-api-build).
type BuildSpec struct {
	Config      ImageConfig
	Compression Compression
	Annotations map[string]string
	Platforms   map[Platform]PlatformSpec
}

// BuildOption configures a single BuildIndex call.
type BuildOption func(*buildCfg)

type buildCfg struct {
	registry *Registry
}

// BuildWithRegistry supplies the Registry client used to fetch remote
// digest-pinned base images referenced by BaseSource.Ref.
func BuildWithRegistry(reg *Registry) BuildOption {
	return func(c *buildCfg) {
		c.registry = reg
	}
}

// PlatformImage records a single platform's built or verified manifest
// digest inside an Index or LocalImageRecord.
type PlatformImage = store.PlatformImage

// Index is a verified, immutable multi-platform OCI image index ready
// for WriteLayout, Registry.Push, OCIFS.LoadIndex, or BaseSource.Index.
type Index struct {
	idx       v1.ImageIndex
	digest    Digest
	platforms []PlatformImage
}

// Digest returns the SHA-256 digest of the top-level OCI image index
// manifest.
func (i *Index) Digest() Digest {
	if i == nil {
		return Digest{}
	}
	return i.digest
}

// Platforms returns the index's platform child descriptors in canonical
// sorted `<os>/<arch>[/<variant>]` order.
func (i *Index) Platforms() []PlatformImage {
	if i == nil {
		return nil
	}
	return slices.Clone(i.platforms)
}

// ConfigFile returns a deep copy of the OCI image configuration for the
// platform child manifest matching digest in this index (api.md
// REQ-api-build, REQ-api-layout).
func (i *Index) ConfigFile(digest Digest) (*ConfigFile, error) {
	if i == nil || i.idx == nil {
		return nil, errors.New("ocifs: nil Index")
	}
	if !digest.Valid() {
		return nil, oci.NewReferenceError(RefInvalidDigest, digest.String(), "")
	}
	found := false
	for _, p := range i.platforms {
		if p.Digest == digest {
			found = true
			break
		}
	}
	if !found {
		return nil, fmt.Errorf("ocifs: manifest %s not found in index %s", digest, i.digest)
	}
	img, err := i.idx.Image(oci.ToV1Hash(digest))
	if err != nil {
		return nil, err
	}
	vcfg, err := img.ConfigFile()
	if err != nil {
		return nil, err
	}
	return oci.FromV1ConfigFile(vcfg), nil
}

func (i *Index) imageIndex() v1.ImageIndex {
	if i == nil {
		return nil
	}
	return i.idx
}

func indexFromVerified(vIdx *store.VerifiedIndex) *Index {
	entries := vIdx.Entries()
	platforms := make([]PlatformImage, len(entries))
	for k, e := range entries {
		platforms[k] = PlatformImage{
			Platform: Platform{
				OS:           e.Platform.OS,
				Architecture: e.Platform.Architecture,
				Variant:      e.Platform.Variant,
			},
			Digest: e.Digest,
		}
	}
	return &Index{
		idx:       vIdx,
		digest:    vIdx.Hash(),
		platforms: platforms,
	}
}

// BuildIndex assembles a deterministic multi-platform OCI image index
// using the store's configured registry client by default unless
// overridden via BuildWithRegistry (api.md REQ-api-build).
func (o *OCIFS) BuildIndex(ctx context.Context, spec BuildSpec, opts ...BuildOption) (*Index, error) {
	if o == nil || o.store == nil {
		return nil, ErrNilStore
	}
	allOpts := make([]BuildOption, 0, len(opts)+1)
	allOpts = append(allOpts, BuildWithRegistry(o.Registry()))
	allOpts = append(allOpts, opts...)
	return BuildIndex(ctx, spec, allOpts...)
}

// BuildIndex validates spec and assembles a deterministic multi-platform
// OCI image index in memory without requiring a container daemon
// (api.md REQ-api-build).
func BuildIndex(ctx context.Context, spec BuildSpec, opts ...BuildOption) (*Index, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var cfg buildCfg
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	reg := cfg.registry
	if reg == nil {
		reg = NewRegistry()
	}

	if err := validateCompression(spec.Compression); err != nil {
		return nil, fmt.Errorf("build: %w", err)
	}
	if err := validateStringMap("index annotation", spec.Annotations); err != nil {
		return nil, fmt.Errorf("build: %w", err)
	}
	if err := validateImageConfig(&spec.Config); err != nil {
		return nil, fmt.Errorf("build: config: %w", err)
	}
	if len(spec.Platforms) == 0 {
		return nil, errors.New("build: at least one platform is required")
	}

	rawKeys := make([]Platform, 0, len(spec.Platforms))
	for p := range spec.Platforms {
		rawKeys = append(rawKeys, p)
	}
	slices.SortFunc(rawKeys, comparePlatform)

	parsedPlatforms := make(map[Platform]v1.Platform, len(rawKeys))
	for _, p := range rawKeys {
		pl, err := validateBuildPlatformKey(p)
		if err != nil {
			return nil, fmt.Errorf("build: platform %q: %w", p.String(), err)
		}
		parsedPlatforms[p] = pl
	}

	remoteOpts := reg.remoteOpts(ctx)
	layerCache := make(map[string]cachedLayerResult)

	type assembledPlatform struct {
		canonicalKey string
		platform     v1.Platform
		img          v1.Image
		digest       Digest
	}
	assembled := make([]assembledPlatform, 0, len(rawKeys))
	seenResolved := make(map[string]bool, len(rawKeys))

	for _, rawKey := range rawKeys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		keyStr := rawKey.String()
		ps := spec.Platforms[rawKey]
		pl := parsedPlatforms[rawKey]
		if err := validateImageConfig(ps.Config); err != nil {
			return nil, fmt.Errorf("build: platform %s config: %w", keyStr, err)
		}
		if ps.Base.Ref != "" && ps.Base.Index != nil {
			return nil, fmt.Errorf("build: platform %s: Base.Ref and Base.Index are mutually exclusive", keyStr)
		}

		baseImg, baseCfg, descPl, hasBase, err := resolveBaseImage(&pl, ps.Base, remoteOpts)
		if err != nil {
			return nil, fmt.Errorf("build: platform %s: %w", keyStr, err)
		}

		effCfg, err := resolveEffectiveConfig(baseCfg, hasBase, spec.Config, ps.Config)
		if err != nil {
			return nil, fmt.Errorf("build: platform %s: %w", keyStr, err)
		}

		builtLayers := make([]v1.Layer, 0, len(ps.Layers))
		foundEntrypointInAdded := false
		for li, layerSrc := range ps.Layers {
			res, err := packageCanonicalLayer(ctx, layerSrc, effCfg.autoExecEntrypoint, spec.Compression, layerCache)
			if err != nil {
				return nil, fmt.Errorf("build: platform %s layer %d: %w", keyStr, li, err)
			}
			if res.foundAutoEntrypoint {
				foundEntrypointInAdded = true
			}
			builtLayers = append(builtLayers, res.layer)
		}
		if effCfg.requireEntrypointInLayers && !foundEntrypointInAdded {
			return nil, fmt.Errorf("build: platform %s: entrypoint /%s names no regular file in added layers", keyStr, effCfg.autoExecEntrypoint)
		}

		img, err := finalizePlatformImage(baseImg, hasBase, descPl, &pl, builtLayers, effCfg)
		if err != nil {
			return nil, fmt.Errorf("build: platform %s: %w", keyStr, err)
		}
		d, err := img.Digest()
		if err != nil {
			return nil, err
		}
		canonKey := oci.FormatPlatform(pl.OS, pl.Architecture, pl.Variant)
		if seenResolved[canonKey] {
			return nil, fmt.Errorf("build: duplicate resolved platform %s", canonKey)
		}
		seenResolved[canonKey] = true
		assembled = append(assembled, assembledPlatform{
			canonicalKey: canonKey,
			platform:     pl,
			img:          img,
			digest:       oci.FromV1Hash(d),
		})
	}

	sort.Slice(assembled, func(i, j int) bool {
		return assembled[i].canonicalKey < assembled[j].canonicalKey
	})

	idx := mutate.IndexMediaType(v1.ImageIndex(empty.Index), types.OCIImageIndex)
	platforms := make([]PlatformImage, 0, len(assembled))
	for _, item := range assembled {
		pCopy := item.platform
		idx = mutate.AppendManifests(idx, mutate.IndexAddendum{
			Add:        item.img,
			Descriptor: v1.Descriptor{Platform: &pCopy},
		})
		platforms = append(platforms, PlatformImage{
			Platform: Platform{
				OS:           item.platform.OS,
				Architecture: item.platform.Architecture,
				Variant:      item.platform.Variant,
			},
			Digest: item.digest,
		})
	}
	if len(spec.Annotations) > 0 {
		idx = mutate.Annotations(idx, maps.Clone(spec.Annotations)).(v1.ImageIndex)
	}
	topDigest, err := idx.Digest()
	if err != nil {
		return nil, err
	}
	return &Index{
		idx:       idx,
		digest:    oci.FromV1Hash(topDigest),
		platforms: platforms,
	}, nil
}

func validateCompression(c Compression) error {
	switch c {
	case CompressionGzip, CompressionZstd, CompressionNone:
		return nil
	default:
		return fmt.Errorf("unsupported compression %d", c)
	}
}

func comparePlatform(a, b Platform) int {
	return cmp.Or(
		cmp.Compare(
			oci.FormatPlatform(a.OS, a.Architecture, a.Variant),
			oci.FormatPlatform(b.OS, b.Architecture, b.Variant),
		),
		cmp.Compare(a.OS, b.OS),
		cmp.Compare(a.Architecture, b.Architecture),
		cmp.Compare(a.Variant, b.Variant),
		cmp.Compare(a.OSVersion, b.OSVersion),
	)
}

func validateBuildPlatformKey(p Platform) (v1.Platform, error) {
	if p.OSVersion != "" || !oci.ValidPlatformToken(p.OS) || !oci.ValidPlatformToken(p.Architecture) || (p.Variant != "" && !oci.ValidPlatformToken(p.Variant)) {
		return v1.Platform{}, &PlatformError{Kind: PlatformInvalid, Requested: p.String()}
	}
	return v1.Platform{OS: p.OS, Architecture: p.Architecture, Variant: p.Variant}, nil
}

func cleanContainerAbsPath(raw string) (string, error) {
	if raw == "" || !strings.HasPrefix(raw, "/") {
		return "", errors.New("must be an absolute slash path")
	}
	if strings.HasSuffix(raw, "/") {
		return "", errors.New("must name a file, not a directory")
	}
	if strings.ContainsAny(raw, "\\\x00") {
		return "", errors.New("contains invalid path character")
	}
	trimmed := strings.TrimPrefix(raw, "/")
	if trimmed == "" {
		return "", errors.New("must name a path inside the root")
	}
	for seg := range strings.SplitSeq(trimmed, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", errors.New("must be clean without empty, '.', or '..' segments")
		}
	}
	return path.Clean(trimmed), nil
}

func cleanOverridePath(raw string) (string, error) {
	if raw == "" || raw == "/" {
		return "", errors.New("must name a non-root path")
	}
	if strings.HasSuffix(raw, "/") {
		return "", errors.New("must not end with '/'")
	}
	if strings.ContainsAny(raw, "\\\x00") {
		return "", errors.New("contains invalid path character")
	}
	trimmed := strings.TrimPrefix(raw, "/")
	if trimmed == "" {
		return "", errors.New("must name a non-root path")
	}
	for seg := range strings.SplitSeq(trimmed, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", errors.New("must be clean without empty, '.', or '..' segments")
		}
	}
	return path.Clean(trimmed), nil
}

func validateStringMap(kind string, m map[string]string) error {
	for k, v := range m {
		if k == "" {
			return fmt.Errorf("empty %s key", kind)
		}
		if strings.ContainsRune(k, '\x00') || strings.ContainsRune(v, '\x00') {
			return fmt.Errorf("%s %q contains NUL byte", kind, k)
		}
	}
	return nil
}

func validateExposedPort(ep string) error {
	if ep == "" || strings.ContainsAny(ep, "\x00\r\n \t") {
		return fmt.Errorf("invalid exposed port %q", ep)
	}
	portStr, proto, hasProto := strings.Cut(ep, "/")
	portNum, err := strconv.Atoi(portStr)
	if err != nil || portNum < 1 || portNum > 65535 || strconv.Itoa(portNum) != portStr {
		return fmt.Errorf("invalid exposed port number in %q", ep)
	}
	if hasProto && !oci.ValidPlatformToken(proto) {
		return fmt.Errorf("invalid exposed port protocol in %q", ep)
	}
	return nil
}

func validateImageConfig(ic *ImageConfig) error {
	if ic == nil {
		return nil
	}
	if ic.ClearEntrypoint && len(ic.Entrypoint) > 0 {
		return errors.New("ClearEntrypoint cannot be combined with Entrypoint")
	}
	for i, arg := range ic.Entrypoint {
		if strings.ContainsRune(arg, '\x00') {
			return fmt.Errorf("entrypoint[%d] contains NUL byte", i)
		}
	}
	if len(ic.Entrypoint) > 0 {
		if ic.Entrypoint[0] == "" {
			return errors.New("entrypoint[0] cannot be empty")
		}
		if strings.HasPrefix(ic.Entrypoint[0], "/") {
			if _, err := cleanContainerAbsPath(ic.Entrypoint[0]); err != nil {
				return fmt.Errorf("entrypoint %q: %w", ic.Entrypoint[0], err)
			}
		}
	}
	if ic.ClearCmd && len(ic.Cmd) > 0 {
		return errors.New("ClearCmd cannot be combined with Cmd")
	}
	for i, arg := range ic.Cmd {
		if strings.ContainsRune(arg, '\x00') {
			return fmt.Errorf("cmd[%d] contains NUL byte", i)
		}
	}
	for _, e := range ic.Env {
		if strings.ContainsAny(e, "\x00\r\n") {
			return fmt.Errorf("env %q contains NUL or newline", e)
		}
		k, _, ok := strings.Cut(e, "=")
		if !ok || k == "" {
			return fmt.Errorf("env %q must have non-empty KEY=VALUE form", e)
		}
	}
	if strings.ContainsAny(ic.User, "\x00\r\n") {
		return errors.New("user contains NUL or newline")
	}
	if strings.ContainsAny(ic.WorkingDir, "\x00\r\n") {
		return errors.New("workingDir contains NUL or newline")
	}
	for _, ep := range ic.ExposedPorts {
		if err := validateExposedPort(ep); err != nil {
			return err
		}
	}
	for _, vol := range ic.Volumes {
		if vol == "" || strings.ContainsAny(vol, "\x00\r\n") {
			return fmt.Errorf("invalid volume %q", vol)
		}
	}
	if strings.ContainsAny(ic.StopSignal, "\x00\r\n \t") {
		return fmt.Errorf("invalid stopSignal %q", ic.StopSignal)
	}
	if err := validateStringMap("label", ic.Labels); err != nil {
		return err
	}
	if err := validateStringMap("annotation", ic.Annotations); err != nil {
		return err
	}
	return nil
}

type effectivePlatformConfig struct {
	entrypoint                []string
	autoExecEntrypoint        string
	requireEntrypointInLayers bool
	cmd                       []string
	env                       []string
	user                      string
	workingDir                string
	exposedPorts              map[string]struct{}
	volumes                   map[string]struct{}
	stopSignal                string
	labels                    map[string]string
	annotations               map[string]string
}

func mergeEnv(base, additions []string) []string {
	out := slices.Clone(base)
	for _, entry := range additions {
		key, _, _ := strings.Cut(entry, "=")
		replaced := false
		w := 0
		for _, cur := range out {
			curKey, _, ok := strings.Cut(cur, "=")
			if ok && curKey == key {
				if !replaced {
					out[w] = entry
					w++
					replaced = true
				}
				continue
			}
			out[w] = cur
			w++
		}
		out = out[:w]
		if !replaced {
			out = append(out, entry)
		}
	}
	return out
}

func resolveEffectiveConfig(baseCfg *v1.ConfigFile, hasBase bool, globalCfg ImageConfig, platCfg *ImageConfig) (effectivePlatformConfig, error) {
	mutatesEntrypoint := func(ic *ImageConfig) bool {
		return ic != nil && (ic.ClearEntrypoint || len(ic.Entrypoint) > 0)
	}
	var out effectivePlatformConfig
	if hasBase && baseCfg != nil {
		out.entrypoint = slices.Clone(baseCfg.Config.Entrypoint)
		if !mutatesEntrypoint(&globalCfg) && !mutatesEntrypoint(platCfg) {
			out.cmd = slices.Clone(baseCfg.Config.Cmd)
		}
		out.user = baseCfg.Config.User
		out.workingDir = baseCfg.Config.WorkingDir
		out.stopSignal = baseCfg.Config.StopSignal
		if len(baseCfg.Config.ExposedPorts) > 0 {
			out.exposedPorts = maps.Clone(baseCfg.Config.ExposedPorts)
		}
		if len(baseCfg.Config.Volumes) > 0 {
			out.volumes = maps.Clone(baseCfg.Config.Volumes)
		}
	} else {
		out.user = "65534:65534"
		out.workingDir = "/"
	}

	clearBaseEnv := globalCfg.ClearBaseEnv || (platCfg != nil && platCfg.ClearBaseEnv)
	if hasBase && baseCfg != nil && !clearBaseEnv && len(baseCfg.Config.Env) > 0 {
		out.env = mergeEnv(nil, baseCfg.Config.Env)
	}
	out.env = mergeEnv(out.env, globalCfg.Env)
	if platCfg != nil {
		out.env = mergeEnv(out.env, platCfg.Env)
	}

	applyStep := func(ic *ImageConfig) {
		if ic == nil {
			return
		}
		if ic.ClearEntrypoint {
			out.entrypoint = nil
		} else if len(ic.Entrypoint) > 0 {
			out.entrypoint = slices.Clone(ic.Entrypoint)
		}
		if ic.ClearCmd {
			out.cmd = nil
		} else if len(ic.Cmd) > 0 {
			out.cmd = slices.Clone(ic.Cmd)
		}
		if ic.User != "" {
			out.user = ic.User
		}
		if ic.WorkingDir != "" {
			out.workingDir = ic.WorkingDir
		}
		if ic.StopSignal != "" {
			out.stopSignal = ic.StopSignal
		}
		for _, ep := range ic.ExposedPorts {
			if out.exposedPorts == nil {
				out.exposedPorts = make(map[string]struct{})
			}
			out.exposedPorts[ep] = struct{}{}
		}
		for _, vol := range ic.Volumes {
			if out.volumes == nil {
				out.volumes = make(map[string]struct{})
			}
			out.volumes[vol] = struct{}{}
		}
		for k, v := range ic.Labels {
			if out.labels == nil {
				out.labels = make(map[string]string)
			}
			out.labels[k] = v
		}
		for k, v := range ic.Annotations {
			if out.annotations == nil {
				out.annotations = make(map[string]string)
			}
			out.annotations[k] = v
		}
	}

	applyStep(&globalCfg)
	applyStep(platCfg)

	out.requireEntrypointInLayers = globalCfg.RequireEntrypointInLayers || (platCfg != nil && platCfg.RequireEntrypointInLayers)
	if len(out.entrypoint) > 0 && strings.HasPrefix(out.entrypoint[0], "/") {
		cleaned, err := cleanContainerAbsPath(out.entrypoint[0])
		if err != nil {
			return effectivePlatformConfig{}, fmt.Errorf("entrypoint %q: %w", out.entrypoint[0], err)
		}
		out.autoExecEntrypoint = cleaned
	} else if out.requireEntrypointInLayers {
		return effectivePlatformConfig{}, errors.New("RequireEntrypointInLayers requires an absolute slash Entrypoint[0]")
	}
	return out, nil
}

func resolveBaseImage(pl *v1.Platform, base BaseSource, remoteOpts []remote.Option) (v1.Image, *v1.ConfigFile, *v1.Platform, bool, error) {
	if base.Ref == "" && base.Index == nil {
		return empty.Image, nil, nil, false, nil
	}
	if base.Index != nil {
		if base.Index.idx == nil {
			return nil, nil, nil, false, errors.New("nil base Index")
		}
		fetched, dp, err := selectFromImageIndex(base.Index.idx, pl)
		if err != nil {
			return nil, nil, nil, false, fmt.Errorf("local base index %s: %w", base.Index.Digest(), err)
		}
		baseCfg, err := resolveValidatedBaseConfig(fetched, dp, pl)
		if err != nil {
			return nil, nil, nil, false, fmt.Errorf("local base index %s: %w", base.Index.Digest(), err)
		}
		return fetched, baseCfg, dp, true, nil
	}

	parsedRef, err := oci.ParseRemoteDigestReference(base.Ref)
	if err != nil {
		return nil, nil, nil, false, fmt.Errorf("base %q must be an explicit digest reference: %w", base.Ref, err)
	}
	ref, err := name.NewDigest(parsedRef.String(), name.StrictValidation)
	if err != nil {
		return nil, nil, nil, false, fmt.Errorf("base %q must be an explicit digest reference: %w", base.Ref, err)
	}
	fetched, dp, err := fetchRemoteBaseImage(ref, pl, remoteOpts)
	if err != nil {
		return nil, nil, nil, false, fmt.Errorf("base %s: %w", base.Ref, err)
	}
	baseCfg, err := resolveValidatedBaseConfig(fetched, dp, pl)
	if err != nil {
		return nil, nil, nil, false, fmt.Errorf("base %s: %w", base.Ref, err)
	}
	return fetched, baseCfg, dp, true, nil
}

func resolveValidatedBaseConfig(img v1.Image, descPlatform *v1.Platform, pl *v1.Platform) (*v1.ConfigFile, error) {
	rawMan, err := img.RawManifest()
	if err != nil {
		return nil, err
	}
	if err := store.IsImageManifestBytes(rawMan); err != nil {
		return nil, fmt.Errorf("base manifest: %w", err)
	}
	baseCfg, err := img.ConfigFile()
	if err != nil {
		return nil, err
	}
	if err := validateBaseImageManifest(img, baseCfg); err != nil {
		return nil, err
	}
	if err := checkBaseConfigMatchesPlatform(baseCfg, descPlatform, pl); err != nil {
		return nil, err
	}
	return baseCfg, nil
}

func validateBaseImageManifest(img v1.Image, baseCfg *v1.ConfigFile) error {
	if baseCfg == nil {
		return errors.New("nil base config")
	}
	baseMan, err := img.Manifest()
	if err != nil {
		return err
	}
	if baseMan == nil {
		return errors.New("nil base manifest")
	}
	if !oci.FromV1Hash(baseMan.Config.Digest).Valid() {
		return fmt.Errorf("base manifest config carries invalid digest %q", baseMan.Config.Digest)
	}
	if baseMan.Config.Size < 0 {
		return fmt.Errorf("base manifest config %s carries negative size %d", baseMan.Config.Digest, baseMan.Config.Size)
	}
	if len(baseMan.Layers) != len(baseCfg.RootFS.DiffIDs) {
		return fmt.Errorf("base manifest has %d layers and %d rootfs diff_ids", len(baseMan.Layers), len(baseCfg.RootFS.DiffIDs))
	}
	for i, ld := range baseMan.Layers {
		if ld.MediaType.IsIndex() {
			return fmt.Errorf("base manifest layer %d carries index mediaType %q", i, ld.MediaType)
		}
		if !oci.FromV1Hash(ld.Digest).Valid() {
			return fmt.Errorf("base manifest layer %d carries invalid digest %q", i, ld.Digest)
		}
		if ld.Size < 0 {
			return fmt.Errorf("base manifest layer %d (%s) carries negative size %d", i, ld.Digest, ld.Size)
		}
		if !oci.FromV1Hash(baseCfg.RootFS.DiffIDs[i]).Valid() {
			return fmt.Errorf("base config layer %d carries invalid diff_id %q", i, baseCfg.RootFS.DiffIDs[i])
		}
	}
	return nil
}

func checkBaseConfigMatchesPlatform(baseCfg *v1.ConfigFile, descPlatform *v1.Platform, pl *v1.Platform) error {
	if baseCfg.OS != pl.OS || baseCfg.Architecture != pl.Architecture {
		return fmt.Errorf("base is %s/%s, want %s/%s", baseCfg.OS, baseCfg.Architecture, pl.OS, pl.Architecture)
	}
	if baseCfg.Variant != "" && !oci.ValidPlatformToken(baseCfg.Variant) {
		return fmt.Errorf("base config carries invalid variant %q", baseCfg.Variant)
	}
	if descPlatform != nil && descPlatform.Variant != "" && !oci.ValidPlatformToken(descPlatform.Variant) {
		return fmt.Errorf("base descriptor carries invalid variant %q", descPlatform.Variant)
	}
	if pl.Variant != "" && baseCfg.Variant != "" && baseCfg.Variant != pl.Variant {
		return fmt.Errorf("base variant is %s, want %s", baseCfg.Variant, pl.Variant)
	}
	if pl.Variant != "" && descPlatform != nil && descPlatform.Variant != "" && descPlatform.Variant != pl.Variant {
		return fmt.Errorf("base descriptor variant is %s, want %s", descPlatform.Variant, pl.Variant)
	}
	return nil
}

func selectFromImageIndex(idx v1.ImageIndex, pl *v1.Platform) (v1.Image, *v1.Platform, error) {
	man, err := idx.IndexManifest()
	if err != nil {
		return nil, nil, err
	}
	type matched struct {
		digest    v1.Hash
		mediaType types.MediaType
		size      int64
		platform  *v1.Platform
	}
	var matches []matched
	for _, m := range man.Manifests {
		if m.Platform == nil {
			continue
		}
		if m.Platform.OS == pl.OS && m.Platform.Architecture == pl.Architecture && (pl.Variant == "" || m.Platform.Variant == pl.Variant) {
			pCopy := *m.Platform
			matches = append(matches, matched{
				digest:    m.Digest,
				mediaType: m.MediaType,
				size:      m.Size,
				platform:  &pCopy,
			})
		}
	}
	targetPlat := oci.FormatPlatform(pl.OS, pl.Architecture, pl.Variant)
	if len(matches) != 1 {
		return nil, nil, fmt.Errorf("index carries %d entries for %s, want 1", len(matches), targetPlat)
	}
	if matches[0].mediaType.IsIndex() {
		return nil, nil, fmt.Errorf("index entry %s for %s is a nested index", matches[0].digest, targetPlat)
	}
	if !oci.FromV1Hash(matches[0].digest).Valid() {
		return nil, nil, fmt.Errorf("index entry for %s has invalid digest %q", targetPlat, matches[0].digest)
	}
	if matches[0].size < 0 {
		return nil, nil, fmt.Errorf("index entry %s for %s carries negative size %d", matches[0].digest, targetPlat, matches[0].size)
	}
	img, err := idx.Image(matches[0].digest)
	if err != nil {
		return nil, nil, err
	}
	return img, matches[0].platform, nil
}

func fetchRemoteBaseImage(ref name.Digest, pl *v1.Platform, opts []remote.Option) (v1.Image, *v1.Platform, error) {
	desc, err := remote.Get(ref, opts...)
	if err != nil {
		return nil, nil, store.WrapRegistryError(err)
	}
	if !desc.MediaType.IsIndex() {
		img, err := desc.Image()
		if err != nil {
			return nil, nil, store.WrapRegistryError(err)
		}
		return sanitizedRemoteImage{img}, desc.Platform, nil
	}
	idx, err := desc.ImageIndex()
	if err != nil {
		return nil, nil, store.WrapRegistryError(err)
	}
	return selectFromImageIndex(sanitizedRemoteIndex{idx: idx}, pl)
}

// sanitizedRemoteIndex wraps a remote v1.ImageIndex so lazy
// child-manifest fetches report failures as sanitized *RegistryError
// values while local platform-count mismatches remain non-registry
// errors.
type sanitizedRemoteIndex struct {
	idx v1.ImageIndex
}

func (s sanitizedRemoteIndex) MediaType() (types.MediaType, error) {
	mt, err := s.idx.MediaType()
	if err != nil {
		return "", store.WrapRegistryError(err)
	}
	return mt, nil
}

func (s sanitizedRemoteIndex) Digest() (v1.Hash, error) {
	h, err := s.idx.Digest()
	if err != nil {
		return v1.Hash{}, store.WrapRegistryError(err)
	}
	return h, nil
}

func (s sanitizedRemoteIndex) Size() (int64, error) {
	n, err := s.idx.Size()
	if err != nil {
		return 0, store.WrapRegistryError(err)
	}
	return n, nil
}

func (s sanitizedRemoteIndex) IndexManifest() (*v1.IndexManifest, error) {
	im, err := s.idx.IndexManifest()
	if err != nil {
		return nil, store.WrapRegistryError(err)
	}
	return im, nil
}

func (s sanitizedRemoteIndex) RawManifest() ([]byte, error) {
	b, err := s.idx.RawManifest()
	if err != nil {
		return nil, store.WrapRegistryError(err)
	}
	return b, nil
}

func (s sanitizedRemoteIndex) Image(h v1.Hash) (v1.Image, error) {
	img, err := s.idx.Image(h)
	if err != nil {
		return nil, store.WrapRegistryError(err)
	}
	return sanitizedRemoteImage{img}, nil
}

func (s sanitizedRemoteIndex) ImageIndex(h v1.Hash) (v1.ImageIndex, error) {
	idx, err := s.idx.ImageIndex(h)
	if err != nil {
		return nil, store.WrapRegistryError(err)
	}
	return sanitizedRemoteIndex{idx: idx}, nil
}

// sanitizedRemoteImage wraps a remote v1.Image so lazy layer/manifest
// fetches report failures as sanitized *RegistryError values while
// preserving *remote.MountableLayer blob mounting on Registry.Push.
type sanitizedRemoteImage struct {
	v1.Image
}

func (s sanitizedRemoteImage) MediaType() (types.MediaType, error) {
	mt, err := s.Image.MediaType()
	if err != nil {
		return "", store.WrapRegistryError(err)
	}
	return mt, nil
}

func (s sanitizedRemoteImage) Digest() (v1.Hash, error) {
	h, err := s.Image.Digest()
	if err != nil {
		return v1.Hash{}, store.WrapRegistryError(err)
	}
	return h, nil
}

func (s sanitizedRemoteImage) Size() (int64, error) {
	n, err := s.Image.Size()
	if err != nil {
		return 0, store.WrapRegistryError(err)
	}
	return n, nil
}

func (s sanitizedRemoteImage) ConfigName() (v1.Hash, error) {
	h, err := s.Image.ConfigName()
	if err != nil {
		return v1.Hash{}, store.WrapRegistryError(err)
	}
	return h, nil
}

func (s sanitizedRemoteImage) Manifest() (*v1.Manifest, error) {
	m, err := s.Image.Manifest()
	if err != nil {
		return nil, store.WrapRegistryError(err)
	}
	return m, nil
}

func (s sanitizedRemoteImage) RawManifest() ([]byte, error) {
	b, err := s.Image.RawManifest()
	if err != nil {
		return nil, store.WrapRegistryError(err)
	}
	return b, nil
}

func (s sanitizedRemoteImage) RawConfigFile() ([]byte, error) {
	b, err := s.Image.RawConfigFile()
	if err != nil {
		return nil, store.WrapRegistryError(err)
	}
	return b, nil
}

func (s sanitizedRemoteImage) ConfigFile() (*v1.ConfigFile, error) {
	cf, err := s.Image.ConfigFile()
	if err != nil {
		return nil, store.WrapRegistryError(err)
	}
	return cf, nil
}

func (s sanitizedRemoteImage) Layers() ([]v1.Layer, error) {
	ls, err := s.Image.Layers()
	if err != nil {
		return nil, store.WrapRegistryError(err)
	}
	out := make([]v1.Layer, len(ls))
	for i, l := range ls {
		out[i] = wrapRemoteLayer(l)
	}
	return out, nil
}

func (s sanitizedRemoteImage) LayerByDigest(h v1.Hash) (v1.Layer, error) {
	l, err := s.Image.LayerByDigest(h)
	if err != nil {
		return nil, store.WrapRegistryError(err)
	}
	return wrapRemoteLayer(l), nil
}

func (s sanitizedRemoteImage) LayerByDiffID(h v1.Hash) (v1.Layer, error) {
	l, err := s.Image.LayerByDiffID(h)
	if err != nil {
		return nil, store.WrapRegistryError(err)
	}
	return wrapRemoteLayer(l), nil
}

func wrapRemoteLayer(l v1.Layer) v1.Layer {
	if ml, ok := l.(*remote.MountableLayer); ok {
		return &remote.MountableLayer{
			Layer:     sanitizedRemoteLayer{ml.Layer},
			Reference: ml.Reference,
		}
	}
	return sanitizedRemoteLayer{l}
}

type sanitizedRemoteLayer struct {
	v1.Layer
}

func (l sanitizedRemoteLayer) Digest() (v1.Hash, error) {
	h, err := l.Layer.Digest()
	return h, store.WrapRegistryError(err)
}

func (l sanitizedRemoteLayer) DiffID() (v1.Hash, error) {
	h, err := l.Layer.DiffID()
	return h, store.WrapRegistryError(err)
}

func (l sanitizedRemoteLayer) Size() (int64, error) {
	n, err := l.Layer.Size()
	return n, store.WrapRegistryError(err)
}

func (l sanitizedRemoteLayer) Compressed() (io.ReadCloser, error) {
	rc, err := l.Layer.Compressed()
	if err != nil {
		return nil, store.WrapRegistryError(err)
	}
	return store.WrapRegistryReadCloser(rc), nil
}

func (l sanitizedRemoteLayer) Uncompressed() (io.ReadCloser, error) {
	rc, err := l.Layer.Uncompressed()
	if err != nil {
		return nil, store.WrapRegistryError(err)
	}
	return store.WrapRegistryReadCloser(rc), nil
}

func finalizePlatformImage(
	baseImg v1.Image,
	hasBase bool,
	descPlatform *v1.Platform,
	pl *v1.Platform,
	layers []v1.Layer,
	eff effectivePlatformConfig,
) (v1.Image, error) {
	img := baseImg
	var err error
	if len(layers) > 0 {
		img, err = mutate.AppendLayers(img, layers...)
		if err != nil {
			return nil, err
		}
	}
	cfg, err := img.ConfigFile()
	if err != nil {
		return nil, err
	}
	cfg = cfg.DeepCopy()
	if cfg.RootFS.Type == "" {
		cfg.RootFS.Type = "layers"
	}
	if cfg.RootFS.DiffIDs == nil {
		cfg.RootFS.DiffIDs = []v1.Hash{}
	}

	cfg.OS = pl.OS
	cfg.Architecture = pl.Architecture
	if hasBase {
		osVer := cfg.OSVersion
		if osVer == "" && descPlatform != nil {
			osVer = descPlatform.OSVersion
		}
		variant := pl.Variant
		if variant == "" {
			variant = cfg.Variant
		}
		if variant == "" && descPlatform != nil {
			variant = descPlatform.Variant
		}
		cfg.OSVersion = osVer
		cfg.Variant = variant
		pl.OSVersion = osVer
		pl.Variant = variant
	} else {
		cfg.OSVersion = ""
		cfg.Variant = pl.Variant
	}

	cfg.Config.User = eff.user
	cfg.Config.WorkingDir = eff.workingDir
	cfg.Config.Entrypoint = eff.entrypoint
	cfg.Config.Cmd = eff.cmd
	cfg.Config.Env = eff.env
	cfg.Config.ExposedPorts = eff.exposedPorts
	cfg.Config.Volumes = eff.volumes
	cfg.Config.StopSignal = eff.stopSignal
	cfg.Config.Labels = eff.labels

	// Always strip inherited base history, creation timestamps, author,
	// and legacy build-origin fields.
	cfg.Config.Hostname = ""
	cfg.Config.Domainname = ""
	cfg.Config.Image = ""
	cfg.Author = ""
	cfg.Container = ""
	cfg.DockerVersion = ""
	cfg.Created = v1.Time{}
	cfg.History = nil

	img, err = mutate.ConfigFile(img, cfg)
	if err != nil {
		return nil, err
	}
	img = mutate.MediaType(mutate.ConfigMediaType(img, types.OCIConfigJSON), types.OCIManifestSchema1)
	return cleanManifestImage{
		Image:       img,
		annotations: eff.annotations,
	}, nil
}

// cleanManifestImage strips inherited base manifest metadata
// (annotations, subject, artifactType, and non-identity config
// descriptor fields) from a derived platform image and applies only
// caller-declared per-platform manifest annotations.
type cleanManifestImage struct {
	v1.Image
	annotations map[string]string
}

func (c cleanManifestImage) Manifest() (*v1.Manifest, error) {
	m, err := c.Image.Manifest()
	if err != nil {
		return nil, err
	}
	cp := m.DeepCopy()
	cp.Config = v1.Descriptor{
		MediaType: cp.Config.MediaType,
		Size:      cp.Config.Size,
		Digest:    cp.Config.Digest,
	}
	if cp.Layers == nil {
		cp.Layers = []v1.Descriptor{}
	}
	if len(c.annotations) > 0 {
		cp.Annotations = maps.Clone(c.annotations)
	} else {
		cp.Annotations = nil
	}
	cp.Subject = nil
	cp.ArtifactType = ""
	return cp, nil
}

func (c cleanManifestImage) RawManifest() ([]byte, error) {
	m, err := c.Manifest()
	if err != nil {
		return nil, err
	}
	return json.Marshal(m)
}

func (c cleanManifestImage) Digest() (v1.Hash, error) {
	raw, err := c.RawManifest()
	if err != nil {
		return v1.Hash{}, err
	}
	h, _, err := v1.SHA256(bytes.NewReader(raw))
	return h, err
}

func (c cleanManifestImage) Size() (int64, error) {
	raw, err := c.RawManifest()
	if err != nil {
		return 0, err
	}
	return int64(len(raw)), nil
}

type resolvedOverride struct {
	mode *int64
	uid  *int
	gid  *int
}

type cachedLayerResult struct {
	layer               v1.Layer
	foundAutoEntrypoint bool
}

func fileModeToTarMode(m fs.FileMode) (int64, error) {
	const allowed = fs.ModePerm | fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky | 0o7000
	if m&^allowed != 0 {
		return 0, fmt.Errorf("file mode %v contains unsupported type bits", m)
	}
	out := int64(m & 0o7777)
	if m&fs.ModeSetuid != 0 {
		out |= 0o4000
	}
	if m&fs.ModeSetgid != 0 {
		out |= 0o2000
	}
	if m&fs.ModeSticky != 0 {
		out |= 0o1000
	}
	return out, nil
}

func buildLayerCacheKey(
	evalDir string,
	sortedExecs []string,
	src LayerSource,
	overrides map[string]resolvedOverride,
	autoExecEntrypoint string,
	compression Compression,
) string {
	var b strings.Builder
	fmt.Fprintf(&b, "dir=%s\x00reqExec=%t\x00noSym=%t\x00allowCase=%t\x00uid=%d\x00gid=%d\x00auto=%s\x00comp=%d\x00",
		evalDir, src.RequireExecutables, src.ForbidSymlinks, src.AllowCaseCollisions, src.UID, src.GID, autoExecEntrypoint, compression)
	for _, e := range sortedExecs {
		b.WriteString("E:")
		b.WriteString(e)
		b.WriteByte(0)
	}
	ovKeys := make([]string, 0, len(overrides))
	for k := range overrides {
		ovKeys = append(ovKeys, k)
	}
	sort.Strings(ovKeys)
	for _, k := range ovKeys {
		ov := overrides[k]
		b.WriteString("O:")
		b.WriteString(k)
		b.WriteByte('=')
		if ov.mode != nil {
			fmt.Fprintf(&b, "m%o", *ov.mode)
		}
		b.WriteByte(',')
		if ov.uid != nil {
			fmt.Fprintf(&b, "u%d", *ov.uid)
		}
		b.WriteByte(',')
		if ov.gid != nil {
			fmt.Fprintf(&b, "g%d", *ov.gid)
		}
		b.WriteByte(0)
	}
	return b.String()
}

type layerEntryKind uint8

const (
	layerEntryReg layerEntryKind = iota + 1
	layerEntryDir
	layerEntrySymlink
)

type layerTreeEntry struct {
	rel        string
	cleanKey   string
	kind       layerEntryKind
	size       int64
	linkTarget string
	lfi        fs.FileInfo
}

func walkLayerRoot(
	ctx context.Context,
	treeRoot *os.Root,
	relSlash string,
	forbidSymlinks bool,
	out *[]layerTreeEntry,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dirOS := "."
	if relSlash != "" {
		dirOS = filepath.FromSlash(relSlash)
	}
	dirLFI, err := treeRoot.Lstat(dirOS)
	if err != nil {
		return err
	}
	if dirLFI.Mode()&fs.ModeSymlink != 0 || !dirLFI.IsDir() {
		return fmt.Errorf("%s is not a directory", relSlash)
	}
	df, err := treeRoot.Open(dirOS)
	if err != nil {
		return err
	}
	dirSFI, err := df.Stat()
	if err != nil {
		_ = df.Close()
		return err
	}
	if !os.SameFile(dirLFI, dirSFI) {
		_ = df.Close()
		return fmt.Errorf("directory %s changed concurrently during packaging", relSlash)
	}
	dirEntries, err := df.ReadDir(-1)
	_ = df.Close()
	if err != nil {
		return err
	}
	sort.Slice(dirEntries, func(i, j int) bool {
		return dirEntries[i].Name() < dirEntries[j].Name()
	})

	for _, d := range dirEntries {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := d.Name()
		if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\\\x00") {
			return fmt.Errorf("invalid directory entry name %q", name)
		}
		childSlash := name
		if relSlash != "" {
			childSlash = relSlash + "/" + name
		}
		childOS := filepath.FromSlash(childSlash)
		lfi, err := treeRoot.Lstat(childOS)
		if err != nil {
			return err
		}
		mode := lfi.Mode()
		switch {
		case mode&fs.ModeSymlink != 0:
			if forbidSymlinks {
				return fmt.Errorf("%s is a symbolic link (ForbidSymlinks is set)", childSlash)
			}
			rawTarget, err := treeRoot.Readlink(childOS)
			if err != nil {
				return err
			}
			cleanTarget, err := store.ValidateContainerSymlinkTarget(childSlash, rawTarget)
			if err != nil {
				return err
			}
			*out = append(*out, layerTreeEntry{
				rel:        childSlash,
				cleanKey:   childSlash,
				kind:       layerEntrySymlink,
				linkTarget: cleanTarget,
				lfi:        lfi,
			})
		case mode.IsDir():
			*out = append(*out, layerTreeEntry{
				rel:      childSlash + "/",
				cleanKey: childSlash,
				kind:     layerEntryDir,
				lfi:      lfi,
			})
			if err := walkLayerRoot(ctx, treeRoot, childSlash, forbidSymlinks, out); err != nil {
				return err
			}
		case mode.IsRegular():
			*out = append(*out, layerTreeEntry{
				rel:      childSlash,
				cleanKey: childSlash,
				kind:     layerEntryReg,
				size:     lfi.Size(),
				lfi:      lfi,
			})
		default:
			return fmt.Errorf("%s is a special file (%s); layers admit only directories, regular files, and in-root symlinks", childSlash, mode)
		}
	}
	return nil
}

func packageCanonicalLayer(
	ctx context.Context,
	src LayerSource,
	autoExecEntrypoint string,
	compression Compression,
	cache map[string]cachedLayerResult,
) (cachedLayerResult, error) {
	if strings.TrimSpace(src.Dir) == "" {
		return cachedLayerResult{}, errors.New("empty layer directory")
	}
	if src.UID < 0 || src.GID < 0 {
		return cachedLayerResult{}, fmt.Errorf("negative default UID/GID (%d:%d)", src.UID, src.GID)
	}

	execSet := make(map[string]bool, len(src.Executables))
	for _, rawExec := range src.Executables {
		cleaned, err := cleanContainerAbsPath(rawExec)
		if err != nil {
			return cachedLayerResult{}, fmt.Errorf("executable %q: %w", rawExec, err)
		}
		execSet[cleaned] = true
	}
	sortedExecs := make([]string, 0, len(execSet))
	for k := range execSet {
		sortedExecs = append(sortedExecs, k)
	}
	sort.Strings(sortedExecs)

	normOverrides := make(map[string]resolvedOverride, len(src.Overrides))
	for rawPath, ov := range src.Overrides {
		cleaned, err := cleanOverridePath(rawPath)
		if err != nil {
			return cachedLayerResult{}, fmt.Errorf("override %q: %w", rawPath, err)
		}
		if _, dup := normOverrides[cleaned]; dup {
			return cachedLayerResult{}, fmt.Errorf("duplicate override path %q", rawPath)
		}
		var ro resolvedOverride
		if ov.UID != nil {
			if *ov.UID < 0 {
				return cachedLayerResult{}, fmt.Errorf("override %q has negative UID %d", rawPath, *ov.UID)
			}
			u := *ov.UID
			ro.uid = &u
		}
		if ov.GID != nil {
			if *ov.GID < 0 {
				return cachedLayerResult{}, fmt.Errorf("override %q has negative GID %d", rawPath, *ov.GID)
			}
			g := *ov.GID
			ro.gid = &g
		}
		if ov.Mode != nil {
			tm, err := fileModeToTarMode(*ov.Mode)
			if err != nil {
				return cachedLayerResult{}, fmt.Errorf("override %q: %w", rawPath, err)
			}
			ro.mode = &tm
		}
		normOverrides[cleaned] = ro
	}

	dir, err := filepath.EvalSymlinks(src.Dir)
	if err != nil {
		return cachedLayerResult{}, err
	}
	info, err := os.Stat(dir)
	if err != nil {
		return cachedLayerResult{}, err
	}
	if !info.IsDir() {
		return cachedLayerResult{}, fmt.Errorf("%s is not a directory", src.Dir)
	}

	cacheKey := buildLayerCacheKey(dir, sortedExecs, src, normOverrides, autoExecEntrypoint, compression)
	if hit, ok := cache[cacheKey]; ok {
		return hit, nil
	}

	treeRoot, err := os.OpenRoot(dir)
	if err != nil {
		return cachedLayerResult{}, err
	}
	defer treeRoot.Close()

	var entries []layerTreeEntry
	if err := walkLayerRoot(ctx, treeRoot, "", src.ForbidSymlinks, &entries); err != nil {
		return cachedLayerResult{}, err
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].rel < entries[j].rel
	})

	if !src.AllowCaseCollisions {
		folded := make(map[string]string, len(entries))
		for _, e := range entries {
			key := strings.ToLower(e.cleanKey)
			if prev, dup := folded[key]; dup && prev != e.cleanKey {
				return cachedLayerResult{}, fmt.Errorf("case-colliding paths %q and %q in layer directory", prev, e.cleanKey)
			}
			folded[key] = e.cleanKey
		}
	}

	epoch := time.Unix(0, 0).UTC()
	foundAutoEntrypoint := false
	matchedExecs := make(map[string]bool, len(execSet))
	matchedOverrides := make(map[string]bool, len(normOverrides))
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)

	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return cachedLayerResult{}, err
		}
		uid := src.UID
		gid := src.GID
		ov, hasOv := normOverrides[e.cleanKey]
		if hasOv {
			matchedOverrides[e.cleanKey] = true
			if ov.uid != nil {
				uid = *ov.uid
			}
			if ov.gid != nil {
				gid = *ov.gid
			}
		}

		h := &tar.Header{
			Name:    e.rel,
			Uid:     uid,
			Gid:     gid,
			ModTime: epoch,
			Format:  tar.FormatPAX,
		}
		switch e.kind {
		case layerEntryDir:
			h.Typeflag = tar.TypeDir
			h.Mode = 0o755
			if hasOv && ov.mode != nil {
				h.Mode = *ov.mode
			}
		case layerEntrySymlink:
			if hasOv && ov.mode != nil {
				return cachedLayerResult{}, fmt.Errorf("cannot override permission mode on symbolic link /%s", e.cleanKey)
			}
			h.Typeflag = tar.TypeSymlink
			h.Linkname = e.linkTarget
			h.Mode = 0o777
		case layerEntryReg:
			h.Typeflag = tar.TypeReg
			h.Size = e.size
			h.Mode = 0o644
			if execSet[e.cleanKey] {
				h.Mode = 0o755
				matchedExecs[e.cleanKey] = true
			}
			if autoExecEntrypoint != "" && e.cleanKey == autoExecEntrypoint {
				h.Mode = 0o755
				foundAutoEntrypoint = true
			}
			if hasOv && ov.mode != nil {
				h.Mode = *ov.mode
			}
		}
		if err := tw.WriteHeader(h); err != nil {
			return cachedLayerResult{}, err
		}
		if e.kind == layerEntryReg {
			if err := copyExactFile(ctx, tw, treeRoot, e.cleanKey, e.lfi, e.size); err != nil {
				return cachedLayerResult{}, fmt.Errorf("copying %s: %w", e.cleanKey, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		return cachedLayerResult{}, err
	}

	if len(matchedOverrides) != len(normOverrides) {
		ovKeys := make([]string, 0, len(normOverrides))
		for k := range normOverrides {
			ovKeys = append(ovKeys, k)
		}
		sort.Strings(ovKeys)
		for _, k := range ovKeys {
			if !matchedOverrides[k] {
				return cachedLayerResult{}, fmt.Errorf("override /%s names no entry in layer directory", k)
			}
		}
	}
	if src.RequireExecutables {
		for _, k := range sortedExecs {
			if !matchedExecs[k] {
				return cachedLayerResult{}, fmt.Errorf("executable /%s names no regular file in layer directory", k)
			}
		}
	}

	lyr, err := compressDeterministicLayer(buf.Bytes(), compression)
	if err != nil {
		return cachedLayerResult{}, err
	}
	res := cachedLayerResult{
		layer:               lyr,
		foundAutoEntrypoint: foundAutoEntrypoint,
	}
	cache[cacheKey] = res
	return res, nil
}

func compressDeterministicLayer(uncomp []byte, compression Compression) (v1.Layer, error) {
	diffID := oci.SHA256Bytes(uncomp)

	switch compression {
	case CompressionNone:
		return store.NewVerifiedLayer(uncomp, diffID, diffID, types.OCIUncompressedLayer), nil
	case CompressionGzip:
		var cbuf bytes.Buffer
		gw, err := gzip.NewWriterLevel(&cbuf, gzip.DefaultCompression)
		if err != nil {
			return nil, err
		}
		gw.Name = ""
		gw.Comment = ""
		gw.Extra = nil
		gw.ModTime = time.Time{}
		gw.OS = 255
		if _, err := gw.Write(uncomp); err != nil {
			_ = gw.Close()
			return nil, err
		}
		if err := gw.Close(); err != nil {
			return nil, err
		}
		comp := cbuf.Bytes()
		compDigest := oci.SHA256Bytes(comp)
		return store.NewVerifiedLayer(comp, compDigest, diffID, types.OCILayer), nil
	case CompressionZstd:
		var cbuf bytes.Buffer
		zw, err := zstd.NewWriter(&cbuf,
			zstd.WithEncoderConcurrency(1),
			zstd.WithEncoderLevel(zstd.SpeedDefault),
			zstd.WithEncoderCRC(true),
			zstd.WithWindowSize(4<<20),
			zstd.WithZeroFrames(true),
		)
		if err != nil {
			return nil, err
		}
		if _, err := zw.Write(uncomp); err != nil {
			_ = zw.Close()
			return nil, err
		}
		if err := zw.Close(); err != nil {
			return nil, err
		}
		comp := cbuf.Bytes()
		compDigest := oci.SHA256Bytes(comp)
		return store.NewVerifiedLayer(comp, compDigest, diffID, types.OCILayerZStd), nil
	default:
		return nil, fmt.Errorf("unsupported compression %d", compression)
	}
}

func copyExactFile(ctx context.Context, dst io.Writer, treeRoot *os.Root, relSlash string, wantLFI fs.FileInfo, wantSize int64) error {
	osPath := filepath.FromSlash(relSlash)
	curLFI, err := treeRoot.Lstat(osPath)
	if err != nil {
		return err
	}
	if curLFI.Mode()&fs.ModeSymlink != 0 || !curLFI.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file", relSlash)
	}
	f, err := treeRoot.Open(osPath)
	if err != nil {
		return err
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() || !os.SameFile(wantLFI, st) {
		return fmt.Errorf("%s changed concurrently during packaging", relSlash)
	}

	const chunk = 4 << 20
	var copied int64
	for copied < wantSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		step := min(int64(chunk), wantSize-copied)
		n, err := io.CopyN(dst, f, step)
		copied += n
		if err != nil {
			return err
		}
	}
	// Detect concurrent file growth after Lstat and surface any
	// non-EOF read error so mismatched reads never succeed silently.
	var extra [1]byte
	n, rerr := f.Read(extra[:])
	if n > 0 {
		return fmt.Errorf("file grew beyond expected %d bytes during packaging", wantSize)
	}
	if rerr != nil && !errors.Is(rerr, io.EOF) {
		return rerr
	}
	return nil
}
