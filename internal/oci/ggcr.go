package oci

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
)

// ToV1Hash converts d into a go-containerregistry v1.Hash.
func ToV1Hash(d Digest) v1.Hash {
	return v1.Hash{
		Algorithm: d.Algorithm,
		Hex:       d.Hex,
	}
}

// FromV1Hash converts h into a Digest.
func FromV1Hash(h v1.Hash) Digest {
	return Digest{
		Algorithm: h.Algorithm,
		Hex:       h.Hex,
	}
}

// ToV1Platform converts p into a go-containerregistry v1.Platform.
func ToV1Platform(p Platform) v1.Platform {
	return v1.Platform{
		OS:           p.OS,
		Architecture: p.Architecture,
		Variant:      p.Variant,
		OSVersion:    p.OSVersion,
	}
}

// FromV1Platform converts vp into a Platform.
func FromV1Platform(vp v1.Platform) Platform {
	return Platform{
		OS:           vp.OS,
		Architecture: vp.Architecture,
		Variant:      vp.Variant,
		OSVersion:    vp.OSVersion,
	}
}

// ToV1ConfigFile deep-copies cfg into a go-containerregistry *v1.ConfigFile,
// returning nil when cfg is nil.
func ToV1ConfigFile(cfg *ConfigFile) *v1.ConfigFile {
	if cfg == nil {
		return nil
	}
	out := &v1.ConfigFile{
		Author:       cfg.Author,
		Architecture: cfg.Architecture,
		OS:           cfg.OS,
		OSVersion:    cfg.OSVersion,
		OSFeatures:   slices.Clone(cfg.OSFeatures),
		Variant:      cfg.Variant,
		Config: v1.Config{
			User:         cfg.Config.User,
			ExposedPorts: maps.Clone(cfg.Config.ExposedPorts),
			Env:          slices.Clone(cfg.Config.Env),
			Entrypoint:   slices.Clone(cfg.Config.Entrypoint),
			Cmd:          slices.Clone(cfg.Config.Cmd),
			Volumes:      maps.Clone(cfg.Config.Volumes),
			WorkingDir:   cfg.Config.WorkingDir,
			Labels:       maps.Clone(cfg.Config.Labels),
			StopSignal:   cfg.Config.StopSignal,
			ArgsEscaped:  cfg.Config.ArgsEscaped,
		},
		RootFS: v1.RootFS{
			Type: cfg.RootFS.Type,
		},
	}
	if cfg.Created != nil {
		out.Created = v1.Time{Time: *cfg.Created}
	}
	if cfg.RootFS.DiffIDs != nil {
		out.RootFS.DiffIDs = make([]v1.Hash, len(cfg.RootFS.DiffIDs))
		for i, d := range cfg.RootFS.DiffIDs {
			out.RootFS.DiffIDs[i] = ToV1Hash(d)
		}
	}
	if cfg.History != nil {
		out.History = make([]v1.History, len(cfg.History))
		for i, h := range cfg.History {
			vh := v1.History{
				CreatedBy:  h.CreatedBy,
				Author:     h.Author,
				Comment:    h.Comment,
				EmptyLayer: h.EmptyLayer,
			}
			if h.Created != nil {
				vh.Created = v1.Time{Time: *h.Created}
			}
			out.History[i] = vh
		}
	}
	return out
}

// FromV1ConfigFile deep-copies vcfg into a *ConfigFile, returning nil
// when vcfg is nil.
func FromV1ConfigFile(vcfg *v1.ConfigFile) *ConfigFile {
	if vcfg == nil {
		return nil
	}
	out := &ConfigFile{
		Author:       vcfg.Author,
		Architecture: vcfg.Architecture,
		OS:           vcfg.OS,
		OSVersion:    vcfg.OSVersion,
		OSFeatures:   slices.Clone(vcfg.OSFeatures),
		Variant:      vcfg.Variant,
		Config: RuntimeConfig{
			User:         vcfg.Config.User,
			ExposedPorts: maps.Clone(vcfg.Config.ExposedPorts),
			Env:          slices.Clone(vcfg.Config.Env),
			Entrypoint:   slices.Clone(vcfg.Config.Entrypoint),
			Cmd:          slices.Clone(vcfg.Config.Cmd),
			Volumes:      maps.Clone(vcfg.Config.Volumes),
			WorkingDir:   vcfg.Config.WorkingDir,
			Labels:       maps.Clone(vcfg.Config.Labels),
			StopSignal:   vcfg.Config.StopSignal,
			ArgsEscaped:  vcfg.Config.ArgsEscaped,
		},
		RootFS: RootFS{
			Type: vcfg.RootFS.Type,
		},
	}
	if !vcfg.Created.Time.IsZero() {
		t := vcfg.Created.Time
		out.Created = &t
	}
	if vcfg.RootFS.DiffIDs != nil {
		out.RootFS.DiffIDs = make([]Digest, len(vcfg.RootFS.DiffIDs))
		for i, h := range vcfg.RootFS.DiffIDs {
			out.RootFS.DiffIDs[i] = FromV1Hash(h)
		}
	}
	if vcfg.History != nil {
		out.History = make([]HistoryEntry, len(vcfg.History))
		for i, vh := range vcfg.History {
			h := HistoryEntry{
				CreatedBy:  vh.CreatedBy,
				Author:     vh.Author,
				Comment:    vh.Comment,
				EmptyLayer: vh.EmptyLayer,
			}
			if !vh.Created.Time.IsZero() {
				t := vh.Created.Time
				h.Created = &t
			}
			out.History[i] = h
		}
	}
	return out
}

// ToGGCRReference converts a tag or digest Reference into a
// go-containerregistry name.Reference, refusing zero or repository-only
// references with *ReferenceError.
func ToGGCRReference(r Reference) (name.Reference, error) {
	ref, err := name.ParseReference(r.String(), name.StrictValidation)
	if err != nil {
		return nil, NewReferenceError(RefInvalidSyntax, r.String(), "")
	}
	return ref, nil
}

// ParseRemoteGGCRReference parses a strict explicit OCI tag or digest
// reference into a go-containerregistry name.Reference, normalizing
// mixed-case Docker Hub authorities and refusing the reserved
// ocifs.local namespace.
func ParseRemoteGGCRReference(raw string) (name.Reference, error) {
	ref, err := name.ParseReference(normalizeDockerHubAuthority(raw), name.StrictValidation)
	if err != nil {
		return nil, classifyReferenceError(raw, RefInvalidSyntax)
	}
	if IsLocalRegistry(ref.Context().RegistryStr()) {
		return nil, NewReferenceError(RefLocalReserved, raw, "")
	}
	return ref, nil
}

// ParseGGCRRepository parses a strict explicit `<registry>/<repository>`
// reference without a tag or digest into a go-containerregistry
// name.Repository, normalizing mixed-case Docker Hub authorities and
// refusing the reserved ocifs.local namespace.
func ParseGGCRRepository(raw string) (name.Repository, error) {
	repo, err := name.NewRepository(normalizeDockerHubAuthority(raw), name.StrictValidation)
	if err != nil {
		return name.Repository{}, NewReferenceError(RefInvalidRepository, raw, "")
	}
	if IsLocalRegistry(repo.RegistryStr()) {
		return name.Repository{}, NewReferenceError(RefLocalReserved, raw, "")
	}
	return repo, nil
}

// ParseGGCRTag parses a strict explicit `<registry>/<repository>:<tag>`
// reference into a go-containerregistry name.Tag, normalizing mixed-case
// Docker Hub authorities and refusing digest references and the reserved
// ocifs.local namespace.
func ParseGGCRTag(raw string) (name.Tag, error) {
	t, err := name.NewTag(normalizeDockerHubAuthority(raw), name.StrictValidation)
	if err != nil {
		return name.Tag{}, NewReferenceError(RefInvalidTag, raw, "")
	}
	if IsLocalRegistry(t.Context().RegistryStr()) {
		return name.Tag{}, NewReferenceError(RefLocalReserved, raw, "")
	}
	return t, nil
}

// ParseRemoteGGCRDigest parses a strict explicit
// `<registry>/<repository>@<digest>` reference into a
// go-containerregistry name.Digest, normalizing mixed-case Docker Hub
// authorities and refusing the reserved ocifs.local namespace.
func ParseRemoteGGCRDigest(raw string) (name.Digest, error) {
	nd, err := name.NewDigest(normalizeDockerHubAuthority(raw), name.StrictValidation)
	if err != nil {
		return name.Digest{}, classifyReferenceError(raw, RefInvalidSyntax)
	}
	if IsLocalRegistry(nd.Context().RegistryStr()) {
		return name.Digest{}, NewReferenceError(RefLocalReserved, raw, "")
	}
	return nd, nil
}

// CarrierSubjectDigest constructs a go-containerregistry name.Digest
// inside repo for a validated canonical SHA-256 subject Digest, refusing
// zero or malformed digests with *ReferenceError{Kind: RefInvalidDigest}.
func CarrierSubjectDigest(repo name.Repository, d Digest) (name.Digest, error) {
	if !d.Valid() {
		return name.Digest{}, NewReferenceError(RefInvalidDigest, d.String(), "")
	}
	return repo.Digest(d.String()), nil
}

// ParseCarrierGGCRRepository parses a signature-carrier image reference
// or repository string into a go-containerregistry name.Repository,
// normalizing mixed-case Docker Hub authorities and refusing the
// reserved ocifs.local namespace.
func ParseCarrierGGCRRepository(raw string) (name.Repository, error) {
	if strings.TrimSpace(raw) == "" {
		return name.Repository{}, NewReferenceError(RefInvalidRepository, raw, "empty repository or image reference")
	}
	ref, err := name.ParseReference(normalizeDockerHubAuthority(raw))
	if err != nil {
		return name.Repository{}, NewReferenceError(RefInvalidRepository, raw, "")
	}
	repo := ref.Context()
	if IsLocalRegistry(repo.RegistryStr()) {
		return name.Repository{}, NewReferenceError(RefLocalReserved, raw, "")
	}
	return repo, nil
}

type ggcrKeychainAdapter struct {
	kc Keychain
}

var (
	_ authn.Keychain        = (*ggcrKeychainAdapter)(nil)
	_ authn.ContextKeychain = (*ggcrKeychainAdapter)(nil)
)

// GGCRKeychain adapts kc into a go-containerregistry authn.Keychain
// (also implementing authn.ContextKeychain) that returns authn.Anonymous
// by exact pointer identity when kc is nil or resolves to a zero AuthConfig.
func GGCRKeychain(kc Keychain) authn.Keychain {
	return &ggcrKeychainAdapter{kc: kc}
}

func (g *ggcrKeychainAdapter) Resolve(res authn.Resource) (authn.Authenticator, error) {
	return g.ResolveContext(context.Background(), res)
}

func (g *ggcrKeychainAdapter) ResolveContext(ctx context.Context, res authn.Resource) (authn.Authenticator, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if g.kc == nil {
		return authn.Anonymous, nil
	}
	var target string
	if res != nil {
		if ref, ok := res.(name.Reference); ok {
			target = ref.Context().String()
		} else {
			target = cmp.Or(res.String(), res.RegistryStr())
		}
	}
	ac, err := g.kc.ResolveAuth(ctx, target)
	if err != nil {
		return nil, err
	}
	if ac.IsZero() {
		return authn.Anonymous, nil
	}
	return authn.FromConfig(authn.AuthConfig{
		Username:      ac.Username,
		Password:      ac.Password,
		Auth:          ac.Auth,
		IdentityToken: ac.IdentityToken,
		RegistryToken: ac.RegistryToken,
	}), nil
}
