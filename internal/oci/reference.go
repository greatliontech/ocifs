package oci

import (
	"net"
	"strings"

	"github.com/google/go-containerregistry/pkg/name"
)

// LocalRegistry is the reserved local repository namespace: ocifs never
// consults the network for any reference under it.
const LocalRegistry = "ocifs.local"

// LocalRef renders d as an acquirable digest reference under LocalRegistry.
func LocalRef(d Digest) string {
	return LocalRegistry + "/commits@" + d.String()
}

// IsLocalRegistry reports whether reg names the reserved ocifs.local
// namespace across case variants, optional ports, bracketed hosts,
// surrounding whitespace, and trailing DNS dots.
func IsLocalRegistry(reg string) bool {
	host := strings.TrimSpace(reg)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	} else if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	host = strings.TrimRight(host, ".")
	return strings.EqualFold(host, LocalRegistry)
}

// Reference is an immutable, comparable parsed OCI image or repository
// reference.
type Reference struct {
	registry   string
	repository string
	tag        string
	digest     Digest
}

// IsZero reports whether r is the zero Reference.
func (r Reference) IsZero() bool {
	return r == (Reference{})
}

// Registry returns the registry authority component.
func (r Reference) Registry() string {
	return r.registry
}

// Repository returns the repository path within Registry.
func (r Reference) Repository() string {
	return r.repository
}

// RepositoryName returns `<registry>/<repository>`, or `""` for the zero Reference.
func (r Reference) RepositoryName() string {
	if r.IsZero() {
		return ""
	}
	return r.registry + "/" + r.repository
}

// Tag returns the tag identifier for a tag reference, or `""` otherwise.
func (r Reference) Tag() string {
	return r.tag
}

// Digest returns the content digest for a digest reference, or the zero
// Digest otherwise.
func (r Reference) Digest() Digest {
	return r.digest
}

// Identifier returns the digest string for a digest reference, the tag
// for a tag reference, or `""` for a repository-only or zero reference.
func (r Reference) Identifier() string {
	if !r.digest.IsZero() {
		return r.digest.String()
	}
	return r.tag
}

// IsTag reports whether r carries a tag identifier.
func (r Reference) IsTag() bool {
	return r.tag != ""
}

// IsDigest reports whether r carries a content digest identifier.
func (r Reference) IsDigest() bool {
	return !r.digest.IsZero()
}

// IsLocal reports whether r targets the reserved ocifs.local namespace.
func (r Reference) IsLocal() bool {
	return strings.EqualFold(r.registry, LocalRegistry)
}

// String renders `<registry>/<repository>@<digest>`,
// `<registry>/<repository>:<tag>`, `<registry>/<repository>`, or `""`
// for the zero Reference.
func (r Reference) String() string {
	if r.IsZero() {
		return ""
	}
	base := r.registry + "/" + r.repository
	if !r.digest.IsZero() {
		return base + "@" + r.digest.String()
	}
	if r.tag != "" {
		return base + ":" + r.tag
	}
	return base
}

func referenceFromGGCR(ref name.Reference) Reference {
	out := Reference{
		registry:   ref.Context().RegistryStr(),
		repository: ref.Context().RepositoryStr(),
	}
	switch v := ref.(type) {
	case name.Digest:
		algo, hex, _ := strings.Cut(v.DigestStr(), ":")
		out.digest = Digest{Algorithm: algo, Hex: hex}
	case name.Tag:
		out.tag = v.TagStr()
	}
	return out
}

func normalizeLocalReference(raw string, r Reference) (Reference, error) {
	if !IsLocalRegistry(r.registry) {
		return r, nil
	}
	if !strings.EqualFold(r.registry, LocalRegistry) {
		return Reference{}, NewReferenceError(RefLocalInvalidAuthority, raw, "")
	}
	if !r.IsDigest() {
		return Reference{}, NewReferenceError(RefLocalTagUnsupported, raw, "")
	}
	r.registry = LocalRegistry
	return r, nil
}

func normalizeDockerHubAuthority(raw string) string {
	first, rest, ok := strings.Cut(raw, "/")
	if !ok {
		return raw
	}
	if first != "docker.io" && strings.EqualFold(first, "docker.io") {
		return "docker.io/" + rest
	}
	if first != name.DefaultRegistry && strings.EqualFold(first, name.DefaultRegistry) {
		return name.DefaultRegistry + "/" + rest
	}
	return raw
}

func classifyReferenceError(raw string, defaultKind ReferenceErrorKind) *ReferenceError {
	if base, dig, ok := strings.Cut(raw, "@"); ok && base != "" && !strings.Contains(dig, "@") {
		if _, derr := ParseDigest(dig); derr != nil {
			return NewReferenceError(RefInvalidDigest, raw, "")
		}
	}
	return NewReferenceError(defaultKind, raw, "")
}

// ParseReference parses a strict explicit OCI tag or digest reference,
// normalizing mixed-case Docker Hub authorities and canonical digest-form
// ocifs.local references.
func ParseReference(raw string) (Reference, error) {
	ref, err := name.ParseReference(normalizeDockerHubAuthority(raw), name.StrictValidation)
	if err != nil {
		return Reference{}, classifyReferenceError(raw, RefInvalidSyntax)
	}
	return normalizeLocalReference(raw, referenceFromGGCR(ref))
}

// ParseRemoteReference parses a strict explicit OCI tag or digest
// reference, normalizing mixed-case Docker Hub authorities and refusing
// the reserved ocifs.local namespace.
func ParseRemoteReference(raw string) (Reference, error) {
	ref, err := name.ParseReference(normalizeDockerHubAuthority(raw), name.StrictValidation)
	if err != nil {
		return Reference{}, classifyReferenceError(raw, RefInvalidSyntax)
	}
	r := referenceFromGGCR(ref)
	if IsLocalRegistry(r.registry) {
		return Reference{}, NewReferenceError(RefLocalReserved, raw, "")
	}
	return r, nil
}

// ParseStoreReference parses a store image reference with Docker Hub and
// `:latest` defaulting (pre-lowercasing mixed-case Docker.IO and
// INDEX.DOCKER.IO authorities), permitting canonical digest-form
// ocifs.local references while refusing local ports, trailing dots, and
// local tags.
func ParseStoreReference(raw string) (Reference, error) {
	ref, err := name.ParseReference(normalizeDockerHubAuthority(raw))
	if err != nil {
		return Reference{}, classifyReferenceError(raw, RefInvalidSyntax)
	}
	return normalizeLocalReference(raw, referenceFromGGCR(ref))
}

// ParseTag parses a strict explicit `<registry>/<repository>:<tag>`
// reference, normalizing mixed-case Docker Hub authorities and refusing
// digest references and the reserved ocifs.local namespace.
func ParseTag(raw string) (Reference, error) {
	t, err := name.NewTag(normalizeDockerHubAuthority(raw), name.StrictValidation)
	if err != nil {
		return Reference{}, NewReferenceError(RefInvalidTag, raw, "")
	}
	if IsLocalRegistry(t.Context().RegistryStr()) {
		return Reference{}, NewReferenceError(RefLocalReserved, raw, "")
	}
	return Reference{
		registry:   t.Context().RegistryStr(),
		repository: t.Context().RepositoryStr(),
		tag:        t.TagStr(),
	}, nil
}

func parseRawDigestReference(raw string) (Reference, error) {
	normalized := normalizeDockerHubAuthority(raw)
	nd, err := name.NewDigest(normalized, name.StrictValidation)
	if err != nil {
		return Reference{}, classifyReferenceError(raw, RefInvalidSyntax)
	}
	return referenceFromGGCR(nd), nil
}

// ParseDigestReference parses a strict explicit
// `<registry>/<repository>@<digest>` reference, normalizing mixed-case
// Docker Hub authorities and permitting canonical ocifs.local digest
// references while refusing ports or trailing dots on ocifs.local.
func ParseDigestReference(raw string) (Reference, error) {
	r, err := parseRawDigestReference(raw)
	if err != nil {
		return Reference{}, err
	}
	return normalizeLocalReference(raw, r)
}

// ParseRemoteDigestReference parses a strict explicit digest reference
// and refuses the reserved ocifs.local namespace.
func ParseRemoteDigestReference(raw string) (Reference, error) {
	r, err := parseRawDigestReference(raw)
	if err != nil {
		return Reference{}, err
	}
	if IsLocalRegistry(r.registry) {
		return Reference{}, NewReferenceError(RefLocalReserved, raw, "")
	}
	return r, nil
}

// ParseRepository parses a strict explicit `<registry>/<repository>`
// reference without a tag or digest, normalizing mixed-case Docker Hub
// authorities and refusing the reserved ocifs.local namespace.
func ParseRepository(raw string) (Reference, error) {
	repo, err := name.NewRepository(normalizeDockerHubAuthority(raw), name.StrictValidation)
	if err != nil {
		return Reference{}, NewReferenceError(RefInvalidRepository, raw, "")
	}
	if IsLocalRegistry(repo.RegistryStr()) {
		return Reference{}, NewReferenceError(RefLocalReserved, raw, "")
	}
	return Reference{
		registry:   repo.RegistryStr(),
		repository: repo.RepositoryStr(),
	}, nil
}
