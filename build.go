package ocifs

import (
	"archive/tar"
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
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
// layers assembled by BuildIndex and OCI Image Layout archives written
// by Index.WriteArchive.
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
	manifests []PlatformImage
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

// Manifests returns the index's platform child descriptors in wire
// index-manifest declaration order (matching Platforms for indexes
// built by BuildIndex, and preserving on-disk or archive index.json
// descriptor order for indexes read by ReadLayout, ReadSource, or
// OCIFS.Index).
func (i *Index) Manifests() []PlatformImage {
	if i == nil {
		return nil
	}
	return slices.Clone(i.manifests)
}

// ConfigFile returns a deep copy of the OCI image configuration for the
// platform child manifest matching digest in this index (api.md
// REQ-api-build, REQ-api-layout).
func (i *Index) ConfigFile(digest Digest) (*ConfigFile, error) {
	if i == nil || i.idx == nil {
		return nil, ErrNilIndex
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
		return nil, store.NewArtifactError(ArtifactInvalidManifest, "", digest, Digest{}, 0, nil, "manifest not found in index")
	}
	img, err := i.idx.Image(oci.ToV1Hash(digest))
	if err != nil {
		return nil, store.WrapArtifactCause(ArtifactInvalidManifest, "", digest, err)
	}
	vcfg, err := img.ConfigFile()
	if err != nil {
		return nil, store.WrapArtifactCause(ArtifactInvalidConfig, "", digest, err)
	}
	return oci.FromV1ConfigFile(vcfg), nil
}

func (i *Index) imageIndex() v1.ImageIndex {
	if i == nil {
		return nil
	}
	return i.idx
}

func platformImagesFromEntries(entries []store.PlatformEntry) []PlatformImage {
	out := make([]PlatformImage, len(entries))
	for k, e := range entries {
		out[k] = PlatformImage{
			Platform: e.Platform,
			Digest:   e.Digest,
		}
	}
	return out
}

func indexFromVerified(vIdx *store.VerifiedIndex) *Index {
	return &Index{
		idx:       vIdx,
		digest:    vIdx.Hash(),
		platforms: platformImagesFromEntries(vIdx.Entries()),
		manifests: platformImagesFromEntries(vIdx.Manifests()),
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

// ValidateConfig validates s.Compression, top-level s.Annotations,
// global s.Config, and every platform key, per-platform ImageConfig,
// BaseSource schema and remote digest reference syntax, static
// scratch/entrypoint configuration, and LayerSource schema and
// overrides in s.Platforms in deterministic sorted order without
// requiring non-empty s.Platforms or performing filesystem or network
// I/O (api.md REQ-api-build).
func (s BuildSpec) ValidateConfig() error {
	_, _, err := s.validateConfigAndPlatforms()
	return err
}

type validatedLayerSpec struct {
	sortedExecs   []string
	normOverrides map[string]resolvedOverride
}

type validatedPlatformSpec struct {
	platform v1.Platform
	baseRef  name.Digest
	layers   []validatedLayerSpec
}

func (s BuildSpec) validateConfigAndPlatforms() ([]Platform, map[Platform]validatedPlatformSpec, error) {
	if err := validateCompression(s.Compression); err != nil {
		return nil, nil, err
	}
	if detail, ok := validateStringMap("index annotation", s.Annotations); !ok {
		return nil, nil, &BuildError{Kind: BuildInvalidConfig, LayerIndex: -1, detail: detail}
	}
	if err := validateImageConfig(&s.Config, Platform{}); err != nil {
		return nil, nil, err
	}
	if len(s.Platforms) == 0 {
		return nil, nil, nil
	}

	rawKeys := make([]Platform, 0, len(s.Platforms))
	for p := range s.Platforms {
		rawKeys = append(rawKeys, p)
	}
	slices.SortFunc(rawKeys, comparePlatform)

	parsedPlatforms := make(map[Platform]v1.Platform, len(rawKeys))
	for _, p := range rawKeys {
		pl, err := validateBuildPlatformKey(p)
		if err != nil {
			return nil, nil, err
		}
		parsedPlatforms[p] = pl
	}
	for _, p := range rawKeys {
		if err := validateImageConfig(s.Platforms[p].Config, p); err != nil {
			return nil, nil, err
		}
	}

	validated := make(map[Platform]validatedPlatformSpec, len(rawKeys))
	for _, p := range rawKeys {
		ps := s.Platforms[p]
		baseRef, err := validateBaseSourceSpec(p, ps.Base)
		if err != nil {
			return nil, nil, err
		}
		if (ps.Base.Ref == "" && ps.Base.Index == nil) || mutatesImageEntrypoint(&s.Config) || mutatesImageEntrypoint(ps.Config) {
			if _, err := resolveEffectiveConfig(p, nil, false, s.Config, ps.Config); err != nil {
				return nil, nil, err
			}
		}
		layers := make([]validatedLayerSpec, len(ps.Layers))
		for li, ls := range ps.Layers {
			sortedExecs, normOverrides, err := validateLayerSourceSpec(p, li, ls)
			if err != nil {
				return nil, nil, err
			}
			layers[li] = validatedLayerSpec{
				sortedExecs:   sortedExecs,
				normOverrides: normOverrides,
			}
		}
		validated[p] = validatedPlatformSpec{
			platform: parsedPlatforms[p],
			baseRef:  baseRef,
			layers:   layers,
		}
	}
	return rawKeys, validated, nil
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

	rawKeys, validatedPlatforms, err := spec.validateConfigAndPlatforms()
	if err != nil {
		return nil, err
	}
	if len(spec.Platforms) == 0 {
		return nil, &BuildError{Kind: BuildEmptyPlatforms, LayerIndex: -1}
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
		ps := spec.Platforms[rawKey]
		vp := validatedPlatforms[rawKey]
		pl := vp.platform

		baseImg, baseCfg, descPl, hasBase, err := resolveBaseImage(ctx, rawKey, &pl, ps.Base, vp.baseRef, remoteOpts)
		if err != nil {
			return nil, err
		}

		effCfg, err := resolveEffectiveConfig(rawKey, baseCfg, hasBase, spec.Config, ps.Config)
		if err != nil {
			return nil, err
		}

		builtLayers := make([]v1.Layer, 0, len(ps.Layers))
		foundEntrypointInAdded := false
		for li, layerSrc := range ps.Layers {
			vl := vp.layers[li]
			res, err := packageCanonicalLayer(ctx, rawKey, li, layerSrc, vl.sortedExecs, vl.normOverrides, effCfg.autoExecEntrypoint, spec.Compression, layerCache)
			if err != nil {
				return nil, err
			}
			if res.foundAutoEntrypoint {
				foundEntrypointInAdded = true
			}
			builtLayers = append(builtLayers, res.layer)
		}
		if effCfg.requireEntrypointInLayers && !foundEntrypointInAdded {
			return nil, &BuildError{
				Kind:       BuildMissingRequiredPath,
				Platform:   rawKey,
				LayerIndex: -1,
				Path:       "/" + effCfg.autoExecEntrypoint,
				detail:     "entrypoint names no regular file in added layers",
			}
		}

		img, err := finalizePlatformImage(ctx, rawKey, baseImg, hasBase, descPl, &pl, builtLayers, effCfg)
		if err != nil {
			return nil, err
		}
		d, err := img.Digest()
		if err != nil {
			return nil, wrapBuildOperationalErr(ctx, BuildBaseArtifactInvalid, rawKey, -1, "", err)
		}
		canonKey := oci.FormatPlatform(pl.OS, pl.Architecture, pl.Variant)
		if seenResolved[canonKey] {
			return nil, &BuildError{
				Kind:       BuildBasePlatformMismatch,
				Platform:   rawKey,
				LayerIndex: -1,
				detail:     "duplicate resolved platform " + canonKey,
			}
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
	addenda := make([]mutate.IndexAddendum, 0, len(assembled))
	platforms := make([]PlatformImage, 0, len(assembled))
	for _, item := range assembled {
		pCopy := item.platform
		addenda = append(addenda, mutate.IndexAddendum{
			Add:        item.img,
			Descriptor: v1.Descriptor{Platform: &pCopy},
		})
		platforms = append(platforms, PlatformImage{
			Platform: oci.FromV1Platform(item.platform),
			Digest:   item.digest,
		})
	}
	idx = mutate.AppendManifests(idx, addenda...)
	if len(spec.Annotations) > 0 {
		idx = mutate.Annotations(idx, maps.Clone(spec.Annotations)).(v1.ImageIndex)
	}
	topDigest, err := idx.Digest()
	if err != nil {
		return nil, wrapBuildOperationalErr(ctx, BuildBaseArtifactInvalid, Platform{}, -1, "", err)
	}
	return &Index{
		idx:       idx,
		digest:    oci.FromV1Hash(topDigest),
		platforms: platforms,
		manifests: slices.Clone(platforms),
	}, nil
}

func wrapBuildOperationalErr(ctx context.Context, kind BuildErrorKind, plat Platform, layerIdx int, p string, err error) error {
	if err == nil {
		return nil
	}
	if ctxErr := store.ContextErr(ctx, err); ctxErr != nil {
		return ctxErr
	}
	if authErr, ok := store.ExtractAuthError(err); ok {
		return authErr
	}
	var be *BuildError
	if errors.As(err, &be) {
		return be
	}
	var re *RegistryError
	if errors.As(err, &re) {
		return &BuildError{Kind: BuildBaseFetch, Platform: plat, LayerIndex: layerIdx, Path: p, Err: store.WrapRegistryErrorContext(ctx, err)}
	}
	var pe *PlatformError
	if errors.As(err, &pe) {
		return &BuildError{Kind: BuildBasePlatformMismatch, Platform: plat, LayerIndex: layerIdx, Path: p, Err: pe}
	}
	var ae *ArtifactError
	if errors.As(err, &ae) {
		return &BuildError{Kind: kind, Platform: plat, LayerIndex: layerIdx, Path: p, Err: ae}
	}
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		return &BuildError{Kind: kind, Platform: plat, LayerIndex: layerIdx, Path: p, Err: pathErr}
	}
	var linkErr *os.LinkError
	if errors.As(err, &linkErr) {
		return &BuildError{Kind: kind, Platform: plat, LayerIndex: layerIdx, Path: p, Err: linkErr}
	}
	return &BuildError{Kind: kind, Platform: plat, LayerIndex: layerIdx, Path: p, detail: err.Error()}
}

func validateCompression(c Compression) error {
	switch c {
	case CompressionGzip, CompressionZstd, CompressionNone:
		return nil
	default:
		return &BuildError{
			Kind:       BuildInvalidCompression,
			LayerIndex: -1,
			detail:     "compression " + strconv.FormatUint(uint64(c), 10),
		}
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
		return v1.Platform{}, &BuildError{
			Kind:       BuildInvalidPlatform,
			Platform:   p,
			LayerIndex: -1,
			Err:        &PlatformError{Kind: PlatformInvalid, Requested: p.String()},
		}
	}
	return v1.Platform{OS: p.OS, Architecture: p.Architecture, Variant: p.Variant}, nil
}

func cleanContainerAbsPath(raw string) (string, string, bool) {
	if raw == "" || !strings.HasPrefix(raw, "/") {
		return "", "must be an absolute slash path", false
	}
	if strings.HasSuffix(raw, "/") {
		return "", "must name a file, not a directory", false
	}
	if strings.ContainsAny(raw, "\\\x00") {
		return "", "contains invalid path character", false
	}
	trimmed := strings.TrimPrefix(raw, "/")
	if trimmed == "" {
		return "", "must name a path inside the root", false
	}
	for seg := range strings.SplitSeq(trimmed, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", "must be clean without empty, '.', or '..' segments", false
		}
	}
	return path.Clean(trimmed), "", true
}

func cleanOverridePath(raw string) (string, string, bool) {
	if raw == "" || raw == "/" {
		return "", "must name a non-root path", false
	}
	if strings.HasSuffix(raw, "/") {
		return "", "must not end with '/'", false
	}
	if strings.ContainsAny(raw, "\\\x00") {
		return "", "contains invalid path character", false
	}
	trimmed := strings.TrimPrefix(raw, "/")
	if trimmed == "" {
		return "", "must name a non-root path", false
	}
	for seg := range strings.SplitSeq(trimmed, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", "must be clean without empty, '.', or '..' segments", false
		}
	}
	return path.Clean(trimmed), "", true
}

func validateStringMap(kind string, m map[string]string) (string, bool) {
	for k, v := range m {
		if k == "" {
			return "empty " + kind + " key", false
		}
		if strings.ContainsRune(k, '\x00') || strings.ContainsRune(v, '\x00') {
			return kind + " " + strconv.Quote(k) + " contains NUL byte", false
		}
	}
	return "", true
}

func validateExposedPort(ep string) (string, bool) {
	if ep == "" || strings.ContainsAny(ep, "\x00\r\n \t") {
		return "invalid exposed port " + strconv.Quote(ep), false
	}
	portStr, proto, hasProto := strings.Cut(ep, "/")
	portNum, err := strconv.Atoi(portStr)
	if err != nil || portNum < 1 || portNum > 65535 || strconv.Itoa(portNum) != portStr {
		return "invalid exposed port number in " + strconv.Quote(ep), false
	}
	if hasProto && !oci.ValidPlatformToken(proto) {
		return "invalid exposed port protocol in " + strconv.Quote(ep), false
	}
	return "", true
}

func validateImageConfig(ic *ImageConfig, plat Platform) error {
	if ic == nil {
		return nil
	}
	cfgErr := func(p, detail string) error {
		return &BuildError{
			Kind:       BuildInvalidConfig,
			Platform:   plat,
			LayerIndex: -1,
			Path:       p,
			detail:     detail,
		}
	}
	if ic.ClearEntrypoint && len(ic.Entrypoint) > 0 {
		return cfgErr("", "ClearEntrypoint cannot be combined with Entrypoint")
	}
	for i, arg := range ic.Entrypoint {
		if strings.ContainsRune(arg, '\x00') {
			return cfgErr("", "entrypoint["+strconv.Itoa(i)+"] contains NUL byte")
		}
	}
	if len(ic.Entrypoint) > 0 {
		if ic.Entrypoint[0] == "" {
			return cfgErr("", "entrypoint[0] cannot be empty")
		}
		if strings.HasPrefix(ic.Entrypoint[0], "/") {
			if _, detail, ok := cleanContainerAbsPath(ic.Entrypoint[0]); !ok {
				return cfgErr(ic.Entrypoint[0], detail)
			}
		}
	}
	if ic.ClearCmd && len(ic.Cmd) > 0 {
		return cfgErr("", "ClearCmd cannot be combined with Cmd")
	}
	for i, arg := range ic.Cmd {
		if strings.ContainsRune(arg, '\x00') {
			return cfgErr("", "cmd["+strconv.Itoa(i)+"] contains NUL byte")
		}
	}
	for i, e := range ic.Env {
		if strings.ContainsAny(e, "\x00\r\n") {
			return cfgErr("", "env["+strconv.Itoa(i)+"] contains NUL or newline")
		}
		k, _, ok := strings.Cut(e, "=")
		if !ok || k == "" {
			return cfgErr("", "env["+strconv.Itoa(i)+"] must have non-empty KEY=VALUE form")
		}
	}
	if strings.ContainsAny(ic.User, "\x00\r\n") {
		return cfgErr("", "user contains NUL or newline")
	}
	if strings.ContainsAny(ic.WorkingDir, "\x00\r\n") {
		return cfgErr("", "workingDir contains NUL or newline")
	}
	for _, ep := range ic.ExposedPorts {
		if detail, ok := validateExposedPort(ep); !ok {
			return cfgErr(ep, detail)
		}
	}
	for _, vol := range ic.Volumes {
		if vol == "" || strings.ContainsAny(vol, "\x00\r\n") {
			return cfgErr(vol, "invalid volume")
		}
	}
	if strings.ContainsAny(ic.StopSignal, "\x00\r\n \t") {
		return cfgErr("", "invalid stopSignal "+strconv.Quote(ic.StopSignal))
	}
	if detail, ok := validateStringMap("label", ic.Labels); !ok {
		return cfgErr("", detail)
	}
	if detail, ok := validateStringMap("annotation", ic.Annotations); !ok {
		return cfgErr("", detail)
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

func mutatesImageEntrypoint(ic *ImageConfig) bool {
	return ic != nil && (ic.ClearEntrypoint || len(ic.Entrypoint) > 0)
}

func resolveEffectiveConfig(plat Platform, baseCfg *v1.ConfigFile, hasBase bool, globalCfg ImageConfig, platCfg *ImageConfig) (effectivePlatformConfig, error) {
	var out effectivePlatformConfig
	inheritedEntrypoint := false
	if hasBase && baseCfg != nil {
		out.entrypoint = slices.Clone(baseCfg.Config.Entrypoint)
		inheritedEntrypoint = !mutatesImageEntrypoint(&globalCfg) && !mutatesImageEntrypoint(platCfg)
		if inheritedEntrypoint {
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
		cleaned, detail, ok := cleanContainerAbsPath(out.entrypoint[0])
		if !ok {
			kind := BuildInvalidConfig
			if inheritedEntrypoint {
				kind = BuildBaseArtifactInvalid
			}
			return effectivePlatformConfig{}, &BuildError{
				Kind:       kind,
				Platform:   plat,
				LayerIndex: -1,
				Path:       out.entrypoint[0],
				detail:     detail,
			}
		}
		out.autoExecEntrypoint = cleaned
	} else if out.requireEntrypointInLayers {
		return effectivePlatformConfig{}, &BuildError{
			Kind:       BuildInvalidConfig,
			Platform:   plat,
			LayerIndex: -1,
			detail:     "RequireEntrypointInLayers requires an absolute slash Entrypoint[0]",
		}
	}
	return out, nil
}

func validateBaseSourceSpec(plat Platform, base BaseSource) (name.Digest, error) {
	if base.Ref != "" && base.Index != nil {
		return name.Digest{}, &BuildError{
			Kind:       BuildInvalidBaseSpec,
			Platform:   plat,
			LayerIndex: -1,
			detail:     "Base.Ref and Base.Index are mutually exclusive",
		}
	}
	if base.Index != nil && base.Index.idx == nil {
		return name.Digest{}, &BuildError{
			Kind:       BuildInvalidBaseSpec,
			Platform:   plat,
			LayerIndex: -1,
			Err:        ErrNilIndex,
		}
	}
	if base.Ref != "" {
		ref, err := oci.ParseRemoteGGCRDigest(base.Ref)
		if err != nil {
			return name.Digest{}, &BuildError{
				Kind:       BuildInvalidBaseSpec,
				Platform:   plat,
				LayerIndex: -1,
				Path:       base.Ref,
				Err:        err,
			}
		}
		return ref, nil
	}
	return name.Digest{}, nil
}

func resolveBaseImage(ctx context.Context, plat Platform, pl *v1.Platform, base BaseSource, baseRef name.Digest, remoteOpts []remote.Option) (v1.Image, *v1.ConfigFile, *v1.Platform, bool, error) {
	if base.Ref == "" && base.Index == nil {
		return empty.Image, nil, nil, false, nil
	}
	if base.Index != nil {
		basePath := base.Index.Digest().String()
		fetched, dp, err := selectFromImageIndex(ctx, plat, basePath, base.Index.Digest(), base.Index.idx, pl)
		if err != nil {
			return nil, nil, nil, false, err
		}
		baseCfg, err := resolveValidatedBaseConfig(ctx, plat, basePath, fetched, dp, pl)
		if err != nil {
			return nil, nil, nil, false, err
		}
		return fetched, baseCfg, dp, true, nil
	}

	algo, hex, _ := strings.Cut(baseRef.DigestStr(), ":")
	fetched, dp, err := fetchRemoteBaseImage(ctx, plat, base.Ref, Digest{Algorithm: algo, Hex: hex}, baseRef, pl, remoteOpts)
	if err != nil {
		return nil, nil, nil, false, err
	}
	baseCfg, err := resolveValidatedBaseConfig(ctx, plat, base.Ref, fetched, dp, pl)
	if err != nil {
		return nil, nil, nil, false, err
	}
	return fetched, baseCfg, dp, true, nil
}

func resolveValidatedBaseConfig(ctx context.Context, plat Platform, basePath string, img v1.Image, descPlatform *v1.Platform, pl *v1.Platform) (*v1.ConfigFile, error) {
	rawMan, err := img.RawManifest()
	if err != nil {
		return nil, wrapBuildOperationalErr(ctx, BuildBaseArtifactInvalid, plat, -1, basePath, err)
	}
	if err := store.IsImageManifestBytes(rawMan); err != nil {
		return nil, wrapBuildOperationalErr(ctx, BuildBaseArtifactInvalid, plat, -1, basePath, err)
	}
	baseCfg, err := img.ConfigFile()
	if err != nil {
		return nil, wrapBuildOperationalErr(ctx, BuildBaseArtifactInvalid, plat, -1, basePath, err)
	}
	if err := validateBaseImageManifest(ctx, plat, basePath, img, baseCfg); err != nil {
		return nil, err
	}
	if err := checkBaseConfigMatchesPlatform(plat, basePath, baseCfg, descPlatform, pl); err != nil {
		return nil, err
	}
	return baseCfg, nil
}

func validateBaseImageManifest(ctx context.Context, plat Platform, basePath string, img v1.Image, baseCfg *v1.ConfigFile) error {
	invalid := func(detail string) error {
		return &BuildError{
			Kind:       BuildBaseArtifactInvalid,
			Platform:   plat,
			LayerIndex: -1,
			Path:       basePath,
			detail:     detail,
		}
	}
	if baseCfg == nil {
		return invalid("nil base config")
	}
	baseMan, err := img.Manifest()
	if err != nil {
		return wrapBuildOperationalErr(ctx, BuildBaseArtifactInvalid, plat, -1, basePath, err)
	}
	if baseMan == nil {
		return invalid("nil base manifest")
	}
	if !oci.FromV1Hash(baseMan.Config.Digest).Valid() {
		return invalid("base manifest config carries invalid digest " + strconv.Quote(baseMan.Config.Digest.String()))
	}
	if baseMan.Config.Size < 0 {
		return invalid("base manifest config carries negative size " + strconv.FormatInt(baseMan.Config.Size, 10))
	}
	if len(baseMan.Layers) != len(baseCfg.RootFS.DiffIDs) {
		return invalid("base manifest has " + strconv.Itoa(len(baseMan.Layers)) + " layers and " + strconv.Itoa(len(baseCfg.RootFS.DiffIDs)) + " rootfs diff_ids")
	}
	for i, ld := range baseMan.Layers {
		if ld.MediaType.IsIndex() {
			return invalid("base manifest layer " + strconv.Itoa(i) + " carries index mediaType " + strconv.Quote(string(ld.MediaType)))
		}
		if !oci.FromV1Hash(ld.Digest).Valid() {
			return invalid("base manifest layer " + strconv.Itoa(i) + " carries invalid digest " + strconv.Quote(ld.Digest.String()))
		}
		if ld.Size < 0 {
			return invalid("base manifest layer " + strconv.Itoa(i) + " carries negative size " + strconv.FormatInt(ld.Size, 10))
		}
		if !oci.FromV1Hash(baseCfg.RootFS.DiffIDs[i]).Valid() {
			return invalid("base config layer " + strconv.Itoa(i) + " carries invalid diff_id " + strconv.Quote(baseCfg.RootFS.DiffIDs[i].String()))
		}
	}
	return nil
}

func checkBaseConfigMatchesPlatform(plat Platform, basePath string, baseCfg *v1.ConfigFile, descPlatform *v1.Platform, pl *v1.Platform) error {
	wantStr := oci.FormatPlatform(pl.OS, pl.Architecture, pl.Variant)
	if baseCfg.OS != pl.OS || baseCfg.Architecture != pl.Architecture {
		have := oci.FormatPlatform(baseCfg.OS, baseCfg.Architecture, baseCfg.Variant)
		var avail []string
		if have != "" {
			avail = []string{have}
		}
		return &BuildError{
			Kind:       BuildBasePlatformMismatch,
			Platform:   plat,
			LayerIndex: -1,
			Path:       basePath,
			Err:        &PlatformError{Kind: PlatformMismatch, Requested: wantStr, Available: avail},
		}
	}
	if baseCfg.Variant != "" && !oci.ValidPlatformToken(baseCfg.Variant) {
		return &BuildError{
			Kind:       BuildBaseArtifactInvalid,
			Platform:   plat,
			LayerIndex: -1,
			Path:       basePath,
			detail:     "base config carries invalid variant " + strconv.Quote(baseCfg.Variant),
		}
	}
	if descPlatform != nil && descPlatform.Variant != "" && !oci.ValidPlatformToken(descPlatform.Variant) {
		return &BuildError{
			Kind:       BuildBaseArtifactInvalid,
			Platform:   plat,
			LayerIndex: -1,
			Path:       basePath,
			detail:     "base descriptor carries invalid variant " + strconv.Quote(descPlatform.Variant),
		}
	}
	if pl.Variant != "" && baseCfg.Variant != "" && baseCfg.Variant != pl.Variant {
		have := oci.FormatPlatform(baseCfg.OS, baseCfg.Architecture, baseCfg.Variant)
		return &BuildError{
			Kind:       BuildBasePlatformMismatch,
			Platform:   plat,
			LayerIndex: -1,
			Path:       basePath,
			Err:        &PlatformError{Kind: PlatformMismatch, Requested: wantStr, Available: []string{have}},
		}
	}
	if pl.Variant != "" && descPlatform != nil && descPlatform.Variant != "" && descPlatform.Variant != pl.Variant {
		have := oci.FormatPlatform(descPlatform.OS, descPlatform.Architecture, descPlatform.Variant)
		return &BuildError{
			Kind:       BuildBasePlatformMismatch,
			Platform:   plat,
			LayerIndex: -1,
			Path:       basePath,
			Err:        &PlatformError{Kind: PlatformMismatch, Requested: wantStr, Available: []string{have}},
		}
	}
	return nil
}

func selectFromImageIndex(ctx context.Context, plat Platform, basePath string, idxDigest Digest, idx v1.ImageIndex, pl *v1.Platform) (v1.Image, *v1.Platform, error) {
	man, err := idx.IndexManifest()
	if err != nil {
		return nil, nil, wrapBuildOperationalErr(ctx, BuildBaseArtifactInvalid, plat, -1, basePath, err)
	}
	type matched struct {
		digest    v1.Hash
		mediaType types.MediaType
		size      int64
		platform  *v1.Platform
	}
	var matches []matched
	var allAvail []string
	for _, m := range man.Manifests {
		if m.Platform == nil {
			continue
		}
		allAvail = append(allAvail, m.Platform.String())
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
	if len(matches) == 0 {
		return nil, nil, &BuildError{
			Kind:       BuildBasePlatformMismatch,
			Platform:   plat,
			LayerIndex: -1,
			Path:       basePath,
			Err:        &PlatformError{Kind: PlatformNotFound, Digest: idxDigest, Requested: targetPlat, Available: allAvail},
		}
	}
	if len(matches) > 1 {
		alts := make([]string, 0, len(matches))
		for _, m := range matches {
			alts = append(alts, m.platform.String())
		}
		return nil, nil, &BuildError{
			Kind:       BuildBasePlatformMismatch,
			Platform:   plat,
			LayerIndex: -1,
			Path:       basePath,
			Err:        &PlatformError{Kind: PlatformAmbiguous, Digest: idxDigest, Requested: targetPlat, Available: alts},
		}
	}
	if matches[0].mediaType.IsIndex() {
		return nil, nil, &BuildError{
			Kind:       BuildBaseArtifactInvalid,
			Platform:   plat,
			LayerIndex: -1,
			Path:       basePath,
			Err:        store.NewArtifactError(ArtifactNestedIndex, "", oci.FromV1Hash(matches[0].digest), Digest{}, 0, nil, ""),
		}
	}
	if !oci.FromV1Hash(matches[0].digest).Valid() {
		return nil, nil, &BuildError{
			Kind:       BuildBaseArtifactInvalid,
			Platform:   plat,
			LayerIndex: -1,
			Path:       basePath,
			detail:     "index entry for " + targetPlat + " has invalid digest " + strconv.Quote(matches[0].digest.String()),
		}
	}
	if matches[0].size < 0 {
		return nil, nil, &BuildError{
			Kind:       BuildBaseArtifactInvalid,
			Platform:   plat,
			LayerIndex: -1,
			Path:       basePath,
			detail:     "index entry for " + targetPlat + " carries negative size " + strconv.FormatInt(matches[0].size, 10),
		}
	}
	img, err := idx.Image(matches[0].digest)
	if err != nil {
		return nil, nil, wrapBuildOperationalErr(ctx, BuildBaseArtifactInvalid, plat, -1, basePath, err)
	}
	return img, matches[0].platform, nil
}

func fetchRemoteBaseImage(ctx context.Context, plat Platform, baseRef string, baseDigest Digest, ref name.Digest, pl *v1.Platform, opts []remote.Option) (v1.Image, *v1.Platform, error) {
	desc, err := remote.Get(ref, opts...)
	if err != nil {
		return nil, nil, wrapBuildOperationalErr(ctx, BuildBaseFetch, plat, -1, baseRef, store.WrapRegistryErrorContext(ctx, err))
	}
	if !desc.MediaType.IsIndex() {
		img, err := desc.Image()
		if err != nil {
			return nil, nil, wrapBuildOperationalErr(ctx, BuildBaseFetch, plat, -1, baseRef, store.WrapRegistryErrorContext(ctx, err))
		}
		return sanitizedRemoteImage{ctx: ctx, Image: img}, desc.Platform, nil
	}
	idx, err := desc.ImageIndex()
	if err != nil {
		return nil, nil, wrapBuildOperationalErr(ctx, BuildBaseFetch, plat, -1, baseRef, store.WrapRegistryErrorContext(ctx, err))
	}
	return selectFromImageIndex(ctx, plat, baseRef, baseDigest, sanitizedRemoteIndex{ctx: ctx, idx: idx}, pl)
}

// sanitizedRemoteIndex wraps a remote v1.ImageIndex so lazy
// child-manifest fetches report failures as sanitized *RegistryError
// values while local platform-count mismatches remain non-registry
// errors.
type sanitizedRemoteIndex struct {
	ctx context.Context
	idx v1.ImageIndex
}

func (s sanitizedRemoteIndex) MediaType() (types.MediaType, error) {
	mt, err := s.idx.MediaType()
	if err != nil {
		return "", store.WrapRegistryErrorContext(s.ctx, err)
	}
	return mt, nil
}

func (s sanitizedRemoteIndex) Digest() (v1.Hash, error) {
	h, err := s.idx.Digest()
	if err != nil {
		return v1.Hash{}, store.WrapRegistryErrorContext(s.ctx, err)
	}
	return h, nil
}

func (s sanitizedRemoteIndex) Size() (int64, error) {
	n, err := s.idx.Size()
	if err != nil {
		return 0, store.WrapRegistryErrorContext(s.ctx, err)
	}
	return n, nil
}

func (s sanitizedRemoteIndex) IndexManifest() (*v1.IndexManifest, error) {
	im, err := s.idx.IndexManifest()
	if err != nil {
		return nil, store.WrapRegistryErrorContext(s.ctx, err)
	}
	return im, nil
}

func (s sanitizedRemoteIndex) RawManifest() ([]byte, error) {
	b, err := s.idx.RawManifest()
	if err != nil {
		return nil, store.WrapRegistryErrorContext(s.ctx, err)
	}
	return b, nil
}

func (s sanitizedRemoteIndex) Image(h v1.Hash) (v1.Image, error) {
	img, err := s.idx.Image(h)
	if err != nil {
		return nil, store.WrapRegistryErrorContext(s.ctx, err)
	}
	return sanitizedRemoteImage{ctx: s.ctx, Image: img}, nil
}

func (s sanitizedRemoteIndex) ImageIndex(h v1.Hash) (v1.ImageIndex, error) {
	idx, err := s.idx.ImageIndex(h)
	if err != nil {
		return nil, store.WrapRegistryErrorContext(s.ctx, err)
	}
	return sanitizedRemoteIndex{ctx: s.ctx, idx: idx}, nil
}

// sanitizedRemoteImage wraps a remote v1.Image so lazy layer/manifest
// fetches report failures as sanitized *RegistryError values while
// preserving *remote.MountableLayer blob mounting on Registry.Push.
type sanitizedRemoteImage struct {
	ctx context.Context
	v1.Image
}

func (s sanitizedRemoteImage) MediaType() (types.MediaType, error) {
	mt, err := s.Image.MediaType()
	if err != nil {
		return "", store.WrapRegistryErrorContext(s.ctx, err)
	}
	return mt, nil
}

func (s sanitizedRemoteImage) Digest() (v1.Hash, error) {
	h, err := s.Image.Digest()
	if err != nil {
		return v1.Hash{}, store.WrapRegistryErrorContext(s.ctx, err)
	}
	return h, nil
}

func (s sanitizedRemoteImage) Size() (int64, error) {
	n, err := s.Image.Size()
	if err != nil {
		return 0, store.WrapRegistryErrorContext(s.ctx, err)
	}
	return n, nil
}

func (s sanitizedRemoteImage) ConfigName() (v1.Hash, error) {
	h, err := s.Image.ConfigName()
	if err != nil {
		return v1.Hash{}, store.WrapRegistryErrorContext(s.ctx, err)
	}
	return h, nil
}

func (s sanitizedRemoteImage) Manifest() (*v1.Manifest, error) {
	m, err := s.Image.Manifest()
	if err != nil {
		return nil, store.WrapRegistryErrorContext(s.ctx, err)
	}
	return m, nil
}

func (s sanitizedRemoteImage) RawManifest() ([]byte, error) {
	b, err := s.Image.RawManifest()
	if err != nil {
		return nil, store.WrapRegistryErrorContext(s.ctx, err)
	}
	return b, nil
}

func (s sanitizedRemoteImage) RawConfigFile() ([]byte, error) {
	b, err := s.Image.RawConfigFile()
	if err != nil {
		return nil, store.WrapRegistryErrorContext(s.ctx, err)
	}
	return b, nil
}

func (s sanitizedRemoteImage) ConfigFile() (*v1.ConfigFile, error) {
	cf, err := s.Image.ConfigFile()
	if err != nil {
		return nil, store.WrapRegistryErrorContext(s.ctx, err)
	}
	return cf, nil
}

func (s sanitizedRemoteImage) Layers() ([]v1.Layer, error) {
	ls, err := s.Image.Layers()
	if err != nil {
		return nil, store.WrapRegistryErrorContext(s.ctx, err)
	}
	out := make([]v1.Layer, len(ls))
	for i, l := range ls {
		out[i] = wrapRemoteLayer(s.ctx, l)
	}
	return out, nil
}

func (s sanitizedRemoteImage) LayerByDigest(h v1.Hash) (v1.Layer, error) {
	l, err := s.Image.LayerByDigest(h)
	if err != nil {
		return nil, store.WrapRegistryErrorContext(s.ctx, err)
	}
	return wrapRemoteLayer(s.ctx, l), nil
}

func (s sanitizedRemoteImage) LayerByDiffID(h v1.Hash) (v1.Layer, error) {
	l, err := s.Image.LayerByDiffID(h)
	if err != nil {
		return nil, store.WrapRegistryErrorContext(s.ctx, err)
	}
	return wrapRemoteLayer(s.ctx, l), nil
}

func wrapRemoteLayer(ctx context.Context, l v1.Layer) v1.Layer {
	if ml, ok := l.(*remote.MountableLayer); ok {
		return &remote.MountableLayer{
			Layer:     sanitizedRemoteLayer{ctx: ctx, Layer: ml.Layer},
			Reference: ml.Reference,
		}
	}
	return sanitizedRemoteLayer{ctx: ctx, Layer: l}
}

type sanitizedRemoteLayer struct {
	ctx context.Context
	v1.Layer
}

func (l sanitizedRemoteLayer) Digest() (v1.Hash, error) {
	h, err := l.Layer.Digest()
	return h, store.WrapRegistryErrorContext(l.ctx, err)
}

func (l sanitizedRemoteLayer) DiffID() (v1.Hash, error) {
	h, err := l.Layer.DiffID()
	return h, store.WrapRegistryErrorContext(l.ctx, err)
}

func (l sanitizedRemoteLayer) Size() (int64, error) {
	n, err := l.Layer.Size()
	return n, store.WrapRegistryErrorContext(l.ctx, err)
}

func (l sanitizedRemoteLayer) Compressed() (io.ReadCloser, error) {
	rc, err := l.Layer.Compressed()
	if err != nil {
		return nil, store.WrapRegistryErrorContext(l.ctx, err)
	}
	return store.WrapRegistryReadCloserContext(l.ctx, rc), nil
}

func (l sanitizedRemoteLayer) Uncompressed() (io.ReadCloser, error) {
	rc, err := l.Layer.Uncompressed()
	if err != nil {
		return nil, store.WrapRegistryErrorContext(l.ctx, err)
	}
	return store.WrapRegistryReadCloserContext(l.ctx, rc), nil
}

func finalizePlatformImage(
	ctx context.Context,
	plat Platform,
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
			return nil, wrapBuildOperationalErr(ctx, BuildBaseArtifactInvalid, plat, -1, "", err)
		}
	}
	cfg, err := img.ConfigFile()
	if err != nil {
		return nil, wrapBuildOperationalErr(ctx, BuildBaseArtifactInvalid, plat, -1, "", err)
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
		return nil, wrapBuildOperationalErr(ctx, BuildBaseArtifactInvalid, plat, -1, "", err)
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

func fileModeToTarMode(m fs.FileMode) (int64, bool) {
	const allowed = fs.ModePerm | fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky | 0o7000
	if m&^allowed != 0 {
		return 0, false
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
	return out, true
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
	b.WriteString("dir=")
	b.WriteString(evalDir)
	b.WriteString("\x00reqExec=")
	b.WriteString(strconv.FormatBool(src.RequireExecutables))
	b.WriteString("\x00noSym=")
	b.WriteString(strconv.FormatBool(src.ForbidSymlinks))
	b.WriteString("\x00allowCase=")
	b.WriteString(strconv.FormatBool(src.AllowCaseCollisions))
	b.WriteString("\x00uid=")
	b.WriteString(strconv.Itoa(src.UID))
	b.WriteString("\x00gid=")
	b.WriteString(strconv.Itoa(src.GID))
	b.WriteString("\x00auto=")
	b.WriteString(autoExecEntrypoint)
	b.WriteString("\x00comp=")
	b.WriteString(strconv.FormatUint(uint64(compression), 10))
	b.WriteByte(0)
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
			b.WriteByte('m')
			b.WriteString(strconv.FormatInt(*ov.mode, 8))
		}
		b.WriteByte(',')
		if ov.uid != nil {
			b.WriteByte('u')
			b.WriteString(strconv.Itoa(*ov.uid))
		}
		b.WriteByte(',')
		if ov.gid != nil {
			b.WriteByte('g')
			b.WriteString(strconv.Itoa(*ov.gid))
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
	plat Platform,
	layerIdx int,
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
		return wrapBuildOperationalErr(ctx, BuildLayerWalk, plat, layerIdx, relSlash, err)
	}
	if dirLFI.Mode()&fs.ModeSymlink != 0 || !dirLFI.IsDir() {
		return &BuildError{Kind: BuildLayerWalk, Platform: plat, LayerIndex: layerIdx, Path: relSlash, detail: "not a directory"}
	}
	df, err := treeRoot.Open(dirOS)
	if err != nil {
		return wrapBuildOperationalErr(ctx, BuildLayerWalk, plat, layerIdx, relSlash, err)
	}
	dirSFI, err := df.Stat()
	if err != nil {
		_ = df.Close()
		return wrapBuildOperationalErr(ctx, BuildLayerWalk, plat, layerIdx, relSlash, err)
	}
	if !os.SameFile(dirLFI, dirSFI) {
		_ = df.Close()
		return &BuildError{Kind: BuildLayerWalk, Platform: plat, LayerIndex: layerIdx, Path: relSlash, detail: "directory changed concurrently during packaging"}
	}
	dirEntries, err := df.ReadDir(-1)
	_ = df.Close()
	if err != nil {
		return wrapBuildOperationalErr(ctx, BuildLayerWalk, plat, layerIdx, relSlash, err)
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
			return &BuildError{Kind: BuildLayerWalk, Platform: plat, LayerIndex: layerIdx, Path: name, detail: "invalid directory entry name"}
		}
		childSlash := name
		if relSlash != "" {
			childSlash = relSlash + "/" + name
		}
		childOS := filepath.FromSlash(childSlash)
		lfi, err := treeRoot.Lstat(childOS)
		if err != nil {
			return wrapBuildOperationalErr(ctx, BuildLayerWalk, plat, layerIdx, childSlash, err)
		}
		mode := lfi.Mode()
		switch {
		case mode&fs.ModeSymlink != 0:
			if forbidSymlinks {
				return &BuildError{Kind: BuildSymlink, Platform: plat, LayerIndex: layerIdx, Path: childSlash, detail: "ForbidSymlinks is set"}
			}
			rawTarget, err := treeRoot.Readlink(childOS)
			if err != nil {
				return wrapBuildOperationalErr(ctx, BuildLayerWalk, plat, layerIdx, childSlash, err)
			}
			cleanTarget, err := store.ValidateContainerSymlinkTarget(childSlash, rawTarget)
			if err != nil {
				return &BuildError{Kind: BuildSymlink, Platform: plat, LayerIndex: layerIdx, Path: childSlash, Err: err}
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
			if err := walkLayerRoot(ctx, plat, layerIdx, treeRoot, childSlash, forbidSymlinks, out); err != nil {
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
			return &BuildError{
				Kind:       BuildLayerWalk,
				Platform:   plat,
				LayerIndex: layerIdx,
				Path:       childSlash,
				detail:     "special file (" + mode.String() + ") is not permitted in image layers",
			}
		}
	}
	return nil
}

func validateLayerSourceSpec(plat Platform, layerIdx int, src LayerSource) ([]string, map[string]resolvedOverride, error) {
	specErr := func(p, detail string) error {
		return &BuildError{
			Kind:       BuildInvalidLayerSpec,
			Platform:   plat,
			LayerIndex: layerIdx,
			Path:       p,
			detail:     detail,
		}
	}
	if strings.TrimSpace(src.Dir) == "" {
		return nil, nil, specErr("", "empty layer directory")
	}
	if src.UID < 0 || src.GID < 0 {
		return nil, nil, specErr("", "negative default UID/GID ("+strconv.Itoa(src.UID)+":"+strconv.Itoa(src.GID)+")")
	}

	execSet := make(map[string]bool, len(src.Executables))
	for _, rawExec := range src.Executables {
		cleaned, detail, ok := cleanContainerAbsPath(rawExec)
		if !ok {
			return nil, nil, specErr(rawExec, detail)
		}
		execSet[cleaned] = true
	}
	sortedExecs := slices.Sorted(maps.Keys(execSet))

	normOverrides := make(map[string]resolvedOverride, len(src.Overrides))
	for _, rawPath := range slices.Sorted(maps.Keys(src.Overrides)) {
		ov := src.Overrides[rawPath]
		cleaned, detail, ok := cleanOverridePath(rawPath)
		if !ok {
			return nil, nil, specErr(rawPath, detail)
		}
		if _, dup := normOverrides[cleaned]; dup {
			return nil, nil, specErr(rawPath, "duplicate override path")
		}
		var ro resolvedOverride
		if ov.UID != nil {
			if *ov.UID < 0 {
				return nil, nil, specErr(rawPath, "negative override UID "+strconv.Itoa(*ov.UID))
			}
			u := *ov.UID
			ro.uid = &u
		}
		if ov.GID != nil {
			if *ov.GID < 0 {
				return nil, nil, specErr(rawPath, "negative override GID "+strconv.Itoa(*ov.GID))
			}
			g := *ov.GID
			ro.gid = &g
		}
		if ov.Mode != nil {
			tm, ok := fileModeToTarMode(*ov.Mode)
			if !ok {
				return nil, nil, specErr(rawPath, "file mode "+ov.Mode.String()+" contains unsupported type bits")
			}
			ro.mode = &tm
		}
		normOverrides[cleaned] = ro
	}
	return sortedExecs, normOverrides, nil
}

func packageCanonicalLayer(
	ctx context.Context,
	plat Platform,
	layerIdx int,
	src LayerSource,
	sortedExecs []string,
	normOverrides map[string]resolvedOverride,
	autoExecEntrypoint string,
	compression Compression,
	cache map[string]cachedLayerResult,
) (cachedLayerResult, error) {
	dir, err := filepath.EvalSymlinks(src.Dir)
	if err != nil {
		return cachedLayerResult{}, wrapBuildOperationalErr(ctx, BuildLayerWalk, plat, layerIdx, src.Dir, err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		return cachedLayerResult{}, wrapBuildOperationalErr(ctx, BuildLayerWalk, plat, layerIdx, src.Dir, err)
	}
	if !info.IsDir() {
		return cachedLayerResult{}, &BuildError{
			Kind:       BuildLayerWalk,
			Platform:   plat,
			LayerIndex: layerIdx,
			Path:       src.Dir,
			detail:     "not a directory",
		}
	}

	cacheKey := buildLayerCacheKey(dir, sortedExecs, src, normOverrides, autoExecEntrypoint, compression)
	if hit, ok := cache[cacheKey]; ok {
		return hit, nil
	}

	treeRoot, err := os.OpenRoot(dir)
	if err != nil {
		return cachedLayerResult{}, wrapBuildOperationalErr(ctx, BuildLayerWalk, plat, layerIdx, src.Dir, err)
	}
	defer treeRoot.Close()

	var entries []layerTreeEntry
	if err := walkLayerRoot(ctx, plat, layerIdx, treeRoot, "", src.ForbidSymlinks, &entries); err != nil {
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
				return cachedLayerResult{}, &BuildError{
					Kind:       BuildCaseCollision,
					Platform:   plat,
					LayerIndex: layerIdx,
					Path:       e.cleanKey,
					detail:     "collides with " + strconv.Quote(prev),
				}
			}
			folded[key] = e.cleanKey
		}
	}

	epoch := time.Unix(0, 0).UTC()
	foundAutoEntrypoint := false
	matchedExecs := make(map[string]bool, len(sortedExecs))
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
				return cachedLayerResult{}, &BuildError{
					Kind:       BuildSymlink,
					Platform:   plat,
					LayerIndex: layerIdx,
					Path:       "/" + e.cleanKey,
					detail:     "cannot override permission mode on symbolic link",
				}
			}
			h.Typeflag = tar.TypeSymlink
			h.Linkname = e.linkTarget
			h.Mode = 0o777
		case layerEntryReg:
			h.Typeflag = tar.TypeReg
			h.Size = e.size
			h.Mode = 0o644
			if _, ok := slices.BinarySearch(sortedExecs, e.cleanKey); ok {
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
			return cachedLayerResult{}, wrapBuildOperationalErr(ctx, BuildLayerWalk, plat, layerIdx, e.cleanKey, err)
		}
		if e.kind == layerEntryReg {
			if err := copyExactFile(ctx, plat, layerIdx, tw, treeRoot, e.cleanKey, e.lfi, e.size); err != nil {
				return cachedLayerResult{}, err
			}
		}
	}
	if err := tw.Close(); err != nil {
		return cachedLayerResult{}, wrapBuildOperationalErr(ctx, BuildLayerWalk, plat, layerIdx, src.Dir, err)
	}

	if len(matchedOverrides) != len(normOverrides) {
		ovKeys := make([]string, 0, len(normOverrides))
		for k := range normOverrides {
			ovKeys = append(ovKeys, k)
		}
		sort.Strings(ovKeys)
		for _, k := range ovKeys {
			if !matchedOverrides[k] {
				return cachedLayerResult{}, &BuildError{
					Kind:       BuildMissingRequiredPath,
					Platform:   plat,
					LayerIndex: layerIdx,
					Path:       "/" + k,
					detail:     "override names no entry in layer directory",
				}
			}
		}
	}
	if src.RequireExecutables {
		for _, k := range sortedExecs {
			if !matchedExecs[k] {
				return cachedLayerResult{}, &BuildError{
					Kind:       BuildMissingRequiredPath,
					Platform:   plat,
					LayerIndex: layerIdx,
					Path:       "/" + k,
					detail:     "executable names no regular file in layer directory",
				}
			}
		}
	}

	lyr, err := compressDeterministicLayer(ctx, plat, layerIdx, buf.Bytes(), compression)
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

type nopWriteCloser struct {
	io.Writer
}

func (nopWriteCloser) Close() error { return nil }

func newDeterministicCompressedWriter(w io.Writer, comp Compression) (io.WriteCloser, error) {
	switch comp {
	case CompressionNone:
		return nopWriteCloser{Writer: w}, nil
	case CompressionGzip:
		gw := gzip.NewWriter(w)
		gw.Name = ""
		gw.Comment = ""
		gw.Extra = nil
		gw.ModTime = time.Time{}
		gw.OS = 255
		return gw, nil
	case CompressionZstd:
		return zstd.NewWriter(w,
			zstd.WithEncoderConcurrency(1),
			zstd.WithEncoderLevel(zstd.SpeedDefault),
			zstd.WithEncoderCRC(true),
			zstd.WithWindowSize(4<<20),
			zstd.WithZeroFrames(true),
		)
	default:
		return nil, ErrInvalidCompression
	}
}

func writeCompressedStream(w io.Writer, comp Compression, fn func(io.Writer) error) error {
	cw, err := newDeterministicCompressedWriter(w, comp)
	if err != nil {
		return err
	}
	if err := fn(cw); err != nil {
		_ = cw.Close()
		return err
	}
	return cw.Close()
}

func compressDeterministicLayer(ctx context.Context, plat Platform, layerIdx int, uncomp []byte, compression Compression) (v1.Layer, error) {
	diffID := oci.SHA256Bytes(uncomp)
	if compression == CompressionNone {
		return store.NewVerifiedLayer(uncomp, diffID, diffID, types.OCIUncompressedLayer), nil
	}
	mt := types.OCILayer
	if compression == CompressionZstd {
		mt = types.OCILayerZStd
	}
	var cbuf bytes.Buffer
	err := writeCompressedStream(&cbuf, compression, func(cw io.Writer) error {
		_, werr := cw.Write(uncomp)
		return werr
	})
	if err != nil {
		return nil, wrapBuildOperationalErr(ctx, BuildLayerWalk, plat, layerIdx, "", err)
	}
	comp := cbuf.Bytes()
	compDigest := oci.SHA256Bytes(comp)
	return store.NewVerifiedLayer(comp, compDigest, diffID, mt), nil
}

func copyExactFile(ctx context.Context, plat Platform, layerIdx int, dst io.Writer, treeRoot *os.Root, relSlash string, wantLFI fs.FileInfo, wantSize int64) error {
	osPath := filepath.FromSlash(relSlash)
	curLFI, err := treeRoot.Lstat(osPath)
	if err != nil {
		return wrapBuildOperationalErr(ctx, BuildLayerWalk, plat, layerIdx, relSlash, err)
	}
	if curLFI.Mode()&fs.ModeSymlink != 0 || !curLFI.Mode().IsRegular() {
		return &BuildError{Kind: BuildLayerWalk, Platform: plat, LayerIndex: layerIdx, Path: relSlash, detail: "not a regular file"}
	}
	f, err := treeRoot.Open(osPath)
	if err != nil {
		return wrapBuildOperationalErr(ctx, BuildLayerWalk, plat, layerIdx, relSlash, err)
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return wrapBuildOperationalErr(ctx, BuildLayerWalk, plat, layerIdx, relSlash, err)
	}
	if !st.Mode().IsRegular() || !os.SameFile(wantLFI, st) {
		return &BuildError{Kind: BuildLayerWalk, Platform: plat, LayerIndex: layerIdx, Path: relSlash, detail: "changed concurrently during packaging"}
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
			return wrapBuildOperationalErr(ctx, BuildLayerWalk, plat, layerIdx, relSlash, err)
		}
	}
	// Detect concurrent file growth after Lstat and surface any
	// non-EOF read error so mismatched reads never succeed silently.
	var extra [1]byte
	n, rerr := f.Read(extra[:])
	if n > 0 {
		return &BuildError{
			Kind:       BuildLayerWalk,
			Platform:   plat,
			LayerIndex: layerIdx,
			Path:       relSlash,
			detail:     "file grew beyond expected " + strconv.FormatInt(wantSize, 10) + " bytes during packaging",
		}
	}
	if rerr != nil && !errors.Is(rerr, io.EOF) {
		return wrapBuildOperationalErr(ctx, BuildLayerWalk, plat, layerIdx, relSlash, rerr)
	}
	return nil
}
