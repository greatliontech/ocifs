package oci

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/klauspost/compress/zstd"
	"pgregory.net/rapid"
)

func genSHA256Hex() *rapid.Generator[string] {
	return rapid.Map(
		rapid.SliceOfN(rapid.SampledFrom([]byte("0123456789abcdef")), 64, 64),
		func(b []byte) string { return string(b) },
	)
}

func genValidDigest() *rapid.Generator[Digest] {
	return rapid.Map(genSHA256Hex(), func(h string) Digest {
		return Digest{Algorithm: "sha256", Hex: h}
	})
}

func genPlatformToken() *rapid.Generator[string] {
	return rapid.Map(
		rapid.SliceOfN(rapid.SampledFrom([]byte("abcdefghijklmnopqrstuvwxyz0123456789_-")), 1, 12),
		func(b []byte) string { return string(b) },
	)
}

func genOptString(nonEmpty *rapid.Generator[string]) *rapid.Generator[string] {
	return rapid.OneOf(rapid.Just(""), nonEmpty)
}

func genOptTime() *rapid.Generator[*time.Time] {
	return rapid.OneOf(
		rapid.Just[*time.Time](nil),
		rapid.Map(rapid.Int64Range(1, 2_200_000_000_000_000_000), func(ns int64) *time.Time {
			t := time.Unix(0, ns).UTC()
			return &t
		}),
	)
}

func TestPropertyDigestModelAndBridge(t *testing.T) {
	payloadGen := rapid.OneOf(
		rapid.SliceOfN(rapid.Byte(), 0, 64),
		rapid.SliceOfN(rapid.Byte(), 4096, 8192),
	)
	rapid.Check(t, func(rt *rapid.T) {
		payload := payloadGen.Draw(rt, "payload")
		d := SHA256Bytes(payload)

		sum := sha256.Sum256(payload)
		wantHex := hex.EncodeToString(sum[:])
		if d.Algorithm != "sha256" || d.Hex != wantHex {
			rt.Fatalf("SHA256Bytes = %+v, want sha256:%s", d, wantHex)
		}
		if d.IsZero() || !d.Valid() {
			rt.Fatalf("SHA256Bytes flags invalid: %+v", d)
		}
		wantStr := "sha256:" + wantHex
		if d.String() != wantStr {
			rt.Fatalf("String() = %q, want %q", d.String(), wantStr)
		}

		p1, err := ParseDigest(wantStr)
		if err != nil || p1 != d {
			rt.Fatalf("ParseDigest(%q) = (%+v, %v)", wantStr, p1, err)
		}

		// Map-key & JSON round-trip.
		m := map[Digest]int{d: len(payload)}
		rawJSON, err := json.Marshal(m)
		if err != nil {
			rt.Fatalf("json.Marshal(map[Digest]int): %v", err)
		}
		var decoded map[Digest]int
		if err := json.Unmarshal(rawJSON, &decoded); err != nil || !maps.Equal(decoded, m) {
			rt.Fatalf("json.Unmarshal(map[Digest]int) = (%v, %v), want %v", decoded, err, m)
		}

		vh := ToV1Hash(d)
		if vh.Algorithm != d.Algorithm || vh.Hex != d.Hex || FromV1Hash(vh) != d {
			rt.Fatalf("V1Hash bridge mismatch: %+v <-> %+v", d, vh)
		}
	})
}

func TestPropertyPlatformModelAndBridge(t *testing.T) {
	platGen := rapid.Custom(func(rt *rapid.T) Platform {
		return Platform{
			OS:           genPlatformToken().Draw(rt, "os"),
			Architecture: genPlatformToken().Draw(rt, "arch"),
			Variant:      genOptString(genPlatformToken()).Draw(rt, "variant"),
			OSVersion:    genOptString(rapid.SampledFrom([]string{"10.0.20348.1", "22.04", "14.4"})).Draw(rt, "osver"),
		}
	})
	rapid.Check(t, func(rt *rapid.T) {
		p := platGen.Draw(rt, "plat")
		if p.IsZero() {
			rt.Fatalf("populated Platform reported IsZero: %+v", p)
		}
		if !p.Equals(p) {
			rt.Fatalf("Platform.Equals not reflexive: %+v", p)
		}
		wantBase := p.OS + "/" + p.Architecture
		if p.Variant != "" {
			wantBase += "/" + p.Variant
		}
		if got := FormatPlatform(p.OS, p.Architecture, p.Variant); got != wantBase {
			rt.Fatalf("FormatPlatform = %q, want %q", got, wantBase)
		}
		wantStr := wantBase
		if p.OSVersion != "" {
			wantStr += ":" + p.OSVersion
		}
		if p.String() != wantStr || (p.String() == "") != p.IsZero() {
			rt.Fatalf("Platform.String() = %q, want %q", p.String(), wantStr)
		}

		parsed, err := ParsePlatform(wantBase)
		if err != nil {
			rt.Fatalf("ParsePlatform(%q) failed: %v", wantBase, err)
		}
		wantNoVer := Platform{OS: p.OS, Architecture: p.Architecture, Variant: p.Variant}
		if !parsed.Equals(wantNoVer) {
			rt.Fatalf("ParsePlatform(%q) = %+v, want %+v", wantBase, parsed, wantNoVer)
		}
		if p.OSVersion != "" {
			if parsed.Equals(p) {
				rt.Fatalf("Equals ignored OSVersion difference: %+v vs %+v", parsed, p)
			}
			if _, err := p.MarshalText(); !errors.Is(err, ErrInvalidPlatform) {
				rt.Fatalf("MarshalText accepted lossy OSVersion platform %+v: %v", p, err)
			}
			if _, err := json.Marshal(map[Platform]string{p: "v1"}); !errors.Is(err, ErrInvalidPlatform) {
				rt.Fatalf("json.Marshal accepted lossy OSVersion platform key %+v: %v", p, err)
			}
		}

		// Go map key comparability (including distinct OSVersion) + JSON map-key round-trip.
		byPlat := map[Platform]string{wantNoVer: "v1"}
		rawJSON, err := json.Marshal(byPlat)
		if err != nil {
			rt.Fatalf("json.Marshal(map[Platform]string): %v", err)
		}
		var decoded map[Platform]string
		if err := json.Unmarshal(rawJSON, &decoded); err != nil || !maps.Equal(decoded, byPlat) {
			rt.Fatalf("json.Unmarshal(map[Platform]string) = (%v, %v), want %v", decoded, err, byPlat)
		}

		vp := ToV1Platform(p)
		if vp.OS != p.OS || vp.Architecture != p.Architecture || vp.Variant != p.Variant || vp.OSVersion != p.OSVersion {
			rt.Fatalf("ToV1Platform(%+v) = %+v", p, vp)
		}
		if got := FromV1Platform(vp); !got.Equals(p) {
			rt.Fatalf("FromV1Platform(%+v) = %+v, want %+v", vp, got, p)
		}
	})
}

func TestPropertyReferenceModelAndLocalIsolation(t *testing.T) {
	regGen := rapid.SampledFrom([]string{
		"ghcr.io",
		"gcr.io",
		"index.docker.io",
		"localhost",
		"localhost:5000",
		"127.0.0.1:5000",
		"[::1]:5000",
	})
	repoSegGen := rapid.SampledFrom([]string{"library", "org", "app", "sub-repo", "v1_test", "a.b"})
	repoPathGen := rapid.Map(rapid.SliceOfN(repoSegGen, 2, 4), func(segs []string) string {
		return strings.Join(segs, "/")
	})
	tagGen := rapid.SampledFrom([]string{"latest", "v1.0.0", "2026-12-27_rc1", "UPPER_TAG"})
	localCaseGen := rapid.SampledFrom([]string{"ocifs.local", "OCIFS.LOCAL", "Ocifs.Local", "oCiFs.LoCaL"})
	localSuffixGen := rapid.SampledFrom([]string{"", ".", "..", ":5000", ".:5000"})

	rapid.Check(t, func(rt *rapid.T) {
		reg := regGen.Draw(rt, "reg")
		repo := repoPathGen.Draw(rt, "repo")
		tag := tagGen.Draw(rt, "tag")
		dig := genValidDigest().Draw(rt, "dig")

		// 1. Remote tag reference.
		rawTag := reg + "/" + repo + ":" + tag
		rtRef, err := ParseTag(rawTag)
		if err != nil {
			rt.Fatalf("ParseTag(%q): %v", rawTag, err)
		}
		if rtRef.Registry() != reg || rtRef.Repository() != repo || rtRef.RepositoryName() != reg+"/"+repo ||
			rtRef.Tag() != tag || !rtRef.Digest().IsZero() || rtRef.Identifier() != tag ||
			!rtRef.IsTag() || rtRef.IsDigest() || rtRef.IsLocal() || rtRef.String() != rawTag {
			rt.Fatalf("tag Reference ground-truth mismatch: %+v", rtRef)
		}
		for _, parser := range []func(string) (Reference, error){ParseReference, ParseRemoteReference, ParseStoreReference} {
			got, perr := parser(rawTag)
			if perr != nil || got != rtRef {
				rt.Fatalf("parser(%q) = (%+v, %v), want %+v", rawTag, got, perr, rtRef)
			}
		}

		// 2. Remote digest reference.
		rawDig := reg + "/" + repo + "@" + dig.String()
		rdRef, err := ParseRemoteDigestReference(rawDig)
		if err != nil {
			rt.Fatalf("ParseRemoteDigestReference(%q): %v", rawDig, err)
		}
		if rdRef.Registry() != reg || rdRef.Repository() != repo || rdRef.Tag() != "" ||
			rdRef.Digest() != dig || rdRef.Identifier() != dig.String() ||
			rdRef.IsTag() || !rdRef.IsDigest() || rdRef.IsLocal() || rdRef.String() != rawDig {
			rt.Fatalf("digest Reference ground-truth mismatch: %+v", rdRef)
		}

		// 3. Explicit repository + carrier repository bridge.
		rawRepo := reg + "/" + repo
		rpRef, err := ParseRepository(rawRepo)
		if err != nil {
			rt.Fatalf("ParseRepository(%q): %v", rawRepo, err)
		}
		if rpRef.Registry() != reg || rpRef.Repository() != repo || rpRef.String() != rawRepo ||
			rpRef.IsTag() || rpRef.IsDigest() || rpRef.Identifier() != "" {
			rt.Fatalf("repo Reference ground-truth mismatch: %+v", rpRef)
		}
		cRepo, err := ParseCarrierGGCRRepository(rawTag)
		if err != nil || cRepo.RegistryStr() != reg || cRepo.RepositoryStr() != repo {
			rt.Fatalf("ParseCarrierGGCRRepository(%q) = (%v, %v)", rawTag, cRepo, err)
		}

		// 4. Local namespace detection, LocalRef, and mixed-case normalization.
		localSpelling := localCaseGen.Draw(rt, "localCase")
		localSuffix := localSuffixGen.Draw(rt, "localSuffix")
		localHost := localSpelling + localSuffix
		if !IsLocalRegistry(localHost) || !IsLocalRegistry("["+localSpelling+"]:5000") || !IsLocalRegistry(" "+localHost+" ") {
			rt.Fatalf("IsLocalRegistry missed variant %q", localHost)
		}
		canonLocal := LocalRef(dig)
		if canonLocal != LocalRegistry+"/commits@"+dig.String() {
			rt.Fatalf("LocalRef(%s) = %q", dig, canonLocal)
		}
		mixedLocalDig := localSpelling + "/commits@" + dig.String()
		for _, parser := range []func(string) (Reference, error){ParseReference, ParseStoreReference, ParseDigestReference} {
			got, perr := parser(mixedLocalDig)
			if perr != nil {
				rt.Fatalf("local digest parser(%q) failed: %v", mixedLocalDig, perr)
			}
			if !got.IsLocal() || got.Registry() != LocalRegistry || got.Repository() != "commits" ||
				got.Digest() != dig || got.String() != canonLocal {
				rt.Fatalf("local Reference normalization mismatch: %+v", got)
			}
		}
	})
}

func equalTimePtr(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Equal(*b)
}

func equalConfigFile(a, b *ConfigFile) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	if !equalTimePtr(a.Created, b.Created) ||
		a.Author != b.Author ||
		a.Architecture != b.Architecture ||
		a.OS != b.OS ||
		a.OSVersion != b.OSVersion ||
		!slices.Equal(a.OSFeatures, b.OSFeatures) ||
		(a.OSFeatures == nil) != (b.OSFeatures == nil) ||
		a.Variant != b.Variant {
		return false
	}
	ac, bc := a.Config, b.Config
	if ac.User != bc.User ||
		!maps.Equal(ac.ExposedPorts, bc.ExposedPorts) ||
		(ac.ExposedPorts == nil) != (bc.ExposedPorts == nil) ||
		!slices.Equal(ac.Env, bc.Env) ||
		(ac.Env == nil) != (bc.Env == nil) ||
		!slices.Equal(ac.Entrypoint, bc.Entrypoint) ||
		(ac.Entrypoint == nil) != (bc.Entrypoint == nil) ||
		!slices.Equal(ac.Cmd, bc.Cmd) ||
		(ac.Cmd == nil) != (bc.Cmd == nil) ||
		!maps.Equal(ac.Volumes, bc.Volumes) ||
		(ac.Volumes == nil) != (bc.Volumes == nil) ||
		ac.WorkingDir != bc.WorkingDir ||
		!maps.Equal(ac.Labels, bc.Labels) ||
		(ac.Labels == nil) != (bc.Labels == nil) ||
		ac.StopSignal != bc.StopSignal ||
		ac.ArgsEscaped != bc.ArgsEscaped {
		return false
	}
	if a.RootFS.Type != b.RootFS.Type ||
		!slices.Equal(a.RootFS.DiffIDs, b.RootFS.DiffIDs) ||
		(a.RootFS.DiffIDs == nil) != (b.RootFS.DiffIDs == nil) {
		return false
	}
	if (a.History == nil) != (b.History == nil) || len(a.History) != len(b.History) {
		return false
	}
	for i := range a.History {
		ah, bh := a.History[i], b.History[i]
		if !equalTimePtr(ah.Created, bh.Created) ||
			ah.CreatedBy != bh.CreatedBy ||
			ah.Author != bh.Author ||
			ah.Comment != bh.Comment ||
			ah.EmptyLayer != bh.EmptyLayer {
			return false
		}
	}
	return true
}

func TestPropertyConfigFileJSONCloneAndV1Bridge(t *testing.T) {
	strGen := rapid.SampledFrom([]string{"", "linux", "amd64", "arm64", "v8", "1000:1000", "/app", "SIGTERM", "PATH=/bin", "builder"})
	optSliceGen := rapid.OneOf(
		rapid.Just[[]string](nil),
		rapid.SliceOfN(rapid.SampledFrom([]string{"a", "b=1", "/bin/sh", "-c"}), 0, 4),
	)
	optSetGen := rapid.OneOf(
		rapid.Just[map[string]struct{}](nil),
		rapid.MapOfN(rapid.SampledFrom([]string{"8080/tcp", "443/tcp", "/data", "/cache"}), rapid.Just(struct{}{}), 0, 3),
	)
	optMapGen := rapid.OneOf(
		rapid.Just[map[string]string](nil),
		rapid.MapOfN(rapid.SampledFrom([]string{"org.opencontainers.image.title", "tier"}), rapid.SampledFrom([]string{"ocifs", "core", ""}), 0, 3),
	)
	optDiffsGen := rapid.OneOf(
		rapid.Just[[]Digest](nil),
		rapid.SliceOfN(genValidDigest(), 0, 3),
	)
	histEntryGen := rapid.Custom(func(rt *rapid.T) HistoryEntry {
		return HistoryEntry{
			Created:    genOptTime().Draw(rt, "hCreated"),
			CreatedBy:  strGen.Draw(rt, "hCreatedBy"),
			Author:     strGen.Draw(rt, "hAuthor"),
			Comment:    strGen.Draw(rt, "hComment"),
			EmptyLayer: rapid.Bool().Draw(rt, "hEmpty"),
		}
	})
	optHistGen := rapid.OneOf(
		rapid.Just[[]HistoryEntry](nil),
		rapid.SliceOfN(histEntryGen, 0, 3),
	)
	cfgGen := rapid.Custom(func(rt *rapid.T) *ConfigFile {
		return &ConfigFile{
			Created:      genOptTime().Draw(rt, "created"),
			Author:       strGen.Draw(rt, "author"),
			Architecture: genPlatformToken().Draw(rt, "arch"),
			OS:           genPlatformToken().Draw(rt, "os"),
			OSVersion:    strGen.Draw(rt, "osVer"),
			OSFeatures:   optSliceGen.Draw(rt, "osFeat"),
			Variant:      genOptString(genPlatformToken()).Draw(rt, "variant"),
			Config: RuntimeConfig{
				User:         strGen.Draw(rt, "user"),
				ExposedPorts: optSetGen.Draw(rt, "ports"),
				Env:          optSliceGen.Draw(rt, "env"),
				Entrypoint:   optSliceGen.Draw(rt, "ep"),
				Cmd:          optSliceGen.Draw(rt, "cmd"),
				Volumes:      optSetGen.Draw(rt, "vols"),
				WorkingDir:   strGen.Draw(rt, "wd"),
				Labels:       optMapGen.Draw(rt, "labels"),
				StopSignal:   strGen.Draw(rt, "sig"),
				ArgsEscaped:  rapid.Bool().Draw(rt, "escaped"),
			},
			RootFS: RootFS{
				Type:    "layers",
				DiffIDs: optDiffsGen.Draw(rt, "diffs"),
			},
			History: optHistGen.Draw(rt, "history"),
		}
	})

	rapid.Check(t, func(rt *rapid.T) {
		orig := cfgGen.Draw(rt, "cfg")
		snapshot := orig.Clone()
		if !equalConfigFile(orig, snapshot) {
			rt.Fatalf("Clone() disagreed with original")
		}

		// Mutate every pointer, slice, and map in a second clone to prove deep isolation.
		mut := orig.Clone()
		if mut.Created != nil {
			*mut.Created = time.Unix(999, 0).UTC()
		}
		if len(mut.OSFeatures) > 0 {
			mut.OSFeatures[0] = "mutated"
		}
		if mut.Config.ExposedPorts != nil {
			mut.Config.ExposedPorts["9999/udp"] = struct{}{}
		}
		if len(mut.Config.Env) > 0 {
			mut.Config.Env[0] = "MUT=1"
		}
		if len(mut.Config.Entrypoint) > 0 {
			mut.Config.Entrypoint[0] = "/mut"
		}
		if len(mut.Config.Cmd) > 0 {
			mut.Config.Cmd[0] = "--mut"
		}
		if mut.Config.Volumes != nil {
			mut.Config.Volumes["/mut"] = struct{}{}
		}
		if mut.Config.Labels != nil {
			mut.Config.Labels["mut"] = "1"
		}
		if len(mut.RootFS.DiffIDs) > 0 {
			mut.RootFS.DiffIDs[0] = Digest{Algorithm: "sha256", Hex: strings.Repeat("f", 64)}
		}
		if len(mut.History) > 0 {
			if mut.History[0].Created != nil {
				*mut.History[0].Created = time.Unix(777, 0).UTC()
			}
			mut.History[0].CreatedBy = "mutated"
		}
		if !equalConfigFile(orig, snapshot) {
			rt.Fatalf("mutating Clone() aliased original ConfigFile")
		}

		// ToV1ConfigFile deep-copy isolation: mutating v1Cfg must not affect orig.
		v1Cfg := ToV1ConfigFile(orig)
		v1Cfg.Created = v1.Time{Time: time.Unix(888, 0).UTC()}
		if len(v1Cfg.OSFeatures) > 0 {
			v1Cfg.OSFeatures[0] = "mutated"
		}
		if v1Cfg.Config.ExposedPorts != nil {
			v1Cfg.Config.ExposedPorts["9999/udp"] = struct{}{}
		}
		if len(v1Cfg.Config.Env) > 0 {
			v1Cfg.Config.Env[0] = "MUT=1"
		}
		if len(v1Cfg.Config.Entrypoint) > 0 {
			v1Cfg.Config.Entrypoint[0] = "/mut"
		}
		if len(v1Cfg.Config.Cmd) > 0 {
			v1Cfg.Config.Cmd[0] = "--mut"
		}
		if v1Cfg.Config.Volumes != nil {
			v1Cfg.Config.Volumes["/mut"] = struct{}{}
		}
		if v1Cfg.Config.Labels != nil {
			v1Cfg.Config.Labels["mut"] = "1"
		}
		if len(v1Cfg.RootFS.DiffIDs) > 0 {
			v1Cfg.RootFS.DiffIDs[0] = v1.Hash{Algorithm: "sha256", Hex: strings.Repeat("f", 64)}
		}
		for i := range v1Cfg.History {
			v1Cfg.History[i].Created = v1.Time{Time: time.Unix(555, 0).UTC()}
			v1Cfg.History[i].CreatedBy = "mutated"
		}
		if !equalConfigFile(orig, snapshot) {
			rt.Fatalf("mutating ToV1ConfigFile output aliased original ConfigFile")
		}

		// FromV1ConfigFile round-trip + deep-copy isolation.
		v1Clean := ToV1ConfigFile(snapshot)
		round := FromV1ConfigFile(v1Clean)
		if !equalConfigFile(round, snapshot) {
			rt.Fatalf("FromV1ConfigFile(ToV1ConfigFile(snapshot)) != snapshot:\n got %+v\nwant %+v", round, snapshot)
		}
		if round.Created != nil {
			*round.Created = time.Unix(444, 0).UTC()
		}
		if len(round.OSFeatures) > 0 {
			round.OSFeatures[0] = "mutated"
		}
		if round.Config.ExposedPorts != nil {
			round.Config.ExposedPorts["9999/udp"] = struct{}{}
		}
		if len(round.Config.Env) > 0 {
			round.Config.Env[0] = "MUT=1"
		}
		if len(round.Config.Entrypoint) > 0 {
			round.Config.Entrypoint[0] = "/mut"
		}
		if len(round.Config.Cmd) > 0 {
			round.Config.Cmd[0] = "--mut"
		}
		if round.Config.Volumes != nil {
			round.Config.Volumes["/mut"] = struct{}{}
		}
		if round.Config.Labels != nil {
			round.Config.Labels["mut"] = "1"
		}
		if len(round.RootFS.DiffIDs) > 0 {
			round.RootFS.DiffIDs[0] = Digest{Algorithm: "sha256", Hex: strings.Repeat("e", 64)}
		}
		for i := range round.History {
			if round.History[i].Created != nil {
				*round.History[i].Created = time.Unix(333, 0).UTC()
			}
			round.History[i].CreatedBy = "mutated"
		}
		if !equalConfigFile(FromV1ConfigFile(v1Clean), snapshot) {
			rt.Fatalf("mutating FromV1ConfigFile output aliased v1.ConfigFile")
		}

		// JSON wire compatibility with OCI Image Spec v1 and v1.ParseConfigFile.
		rawJSON, err := json.Marshal(orig)
		if err != nil {
			rt.Fatalf("json.Marshal(ConfigFile): %v", err)
		}
		if _, err := v1.ParseConfigFile(bytes.NewReader(rawJSON)); err != nil {
			rt.Fatalf("v1.ParseConfigFile rejected ConfigFile JSON %s: %v", rawJSON, err)
		}
		var fromJSON ConfigFile
		if err := json.Unmarshal(rawJSON, &fromJSON); err != nil {
			rt.Fatalf("json.Unmarshal(ConfigFile): %v", err)
		}
		if !equalTimePtr(fromJSON.Created, orig.Created) ||
			fromJSON.OS != orig.OS ||
			fromJSON.Architecture != orig.Architecture ||
			fromJSON.Variant != orig.Variant ||
			!slices.Equal(fromJSON.RootFS.DiffIDs, orig.RootFS.DiffIDs) {
			rt.Fatalf("JSON round-trip lost fields: %+v vs %+v", fromJSON, orig)
		}
	})
}

type staticKeychain struct {
	ac     AuthConfig
	err    error
	last   string
	sawCtx context.Context
}

func (s *staticKeychain) ResolveAuth(ctx context.Context, target string) (AuthConfig, error) {
	s.sawCtx = ctx
	s.last = target
	return s.ac, s.err
}

type testResource string

func (r testResource) String() string { return string(r) }
func (r testResource) RegistryStr() string {
	host, _, _ := strings.Cut(string(r), "/")
	return host
}

type emptyStringResource string

func (emptyStringResource) String() string        { return "" }
func (r emptyStringResource) RegistryStr() string { return string(r) }

func TestPropertyAuthConfigAndGGCRKeychain(t *testing.T) {
	credStr := genOptString(rapid.SampledFrom([]string{"alice", "s3cr3t", "YWxpY2U6czNjcjN0", "id-tok", "reg-tok"}))
	authGen := rapid.Custom(func(rt *rapid.T) AuthConfig {
		return AuthConfig{
			Username:      credStr.Draw(rt, "user"),
			Password:      credStr.Draw(rt, "pass"),
			Auth:          credStr.Draw(rt, "auth"),
			IdentityToken: credStr.Draw(rt, "idTok"),
			RegistryToken: credStr.Draw(rt, "regTok"),
		}
	})
	rapid.Check(t, func(rt *rapid.T) {
		ac := authGen.Draw(rt, "ac")
		wantZero := ac.Username == "" && ac.Password == "" && ac.Auth == "" && ac.IdentityToken == "" && ac.RegistryToken == ""
		if ac.IsZero() != wantZero {
			rt.Fatalf("IsZero() = %v, want %v for %+v", ac.IsZero(), wantZero, ac)
		}

		rawJSON, err := json.Marshal(ac)
		if err != nil {
			rt.Fatalf("json.Marshal(AuthConfig): %v", err)
		}
		if wantZero && string(rawJSON) != "{}" {
			rt.Fatalf("zero AuthConfig marshaled to %s, want {}", rawJSON)
		}
		var round AuthConfig
		if err := json.Unmarshal(rawJSON, &round); err != nil || round != ac {
			rt.Fatalf("json.Unmarshal(AuthConfig) = (%+v, %v), want %+v", round, err, ac)
		}

		target := rapid.SampledFrom([]string{"ghcr.io", "ghcr.io/org/app", "index.docker.io/library/alpine"}).Draw(rt, "target")
		skc := &staticKeychain{ac: ac}
		gkc := GGCRKeychain(skc)
		ckc, ok := gkc.(authn.ContextKeychain)
		if !ok {
			rt.Fatalf("GGCRKeychain does not implement authn.ContextKeychain")
		}

		type ctxKey struct{}
		ctx := context.WithValue(context.Background(), ctxKey{}, "marker")
		gotCtxAuth, err := ckc.ResolveContext(ctx, testResource(target))
		if err != nil {
			rt.Fatalf("ResolveContext failed: %v", err)
		}
		if skc.last != target || skc.sawCtx.Value(ctxKey{}) != "marker" {
			rt.Fatalf("ResolveContext forwarded (%v, %q)", skc.sawCtx, skc.last)
		}
		// Concrete name.Tag / name.Digest values satisfy both authn.Resource and
		// name.Reference; ResolveContext extracts `<registry>/<repository>` via
		// ref.Context().String().
		parsedTag, err := ParseReference("ghcr.io/org/app:v1.2.3")
		if err != nil {
			rt.Fatal(err)
		}
		ggcrRef, err := ToGGCRReference(parsedTag)
		if err != nil {
			rt.Fatal(err)
		}
		if _, err := ckc.ResolveContext(ctx, ggcrRef.(authn.Resource)); err != nil || skc.last != "ghcr.io/org/app" {
			rt.Fatalf("ResolveContext(name.Reference) target = %q (err=%v), want %q", skc.last, err, "ghcr.io/org/app")
		}
		// Resources with empty String() fall back to RegistryStr().
		if _, err := ckc.ResolveContext(ctx, emptyStringResource("registry.example.io")); err != nil || skc.last != "registry.example.io" {
			rt.Fatalf("ResolveContext(emptyStringResource) target = %q (err=%v), want %q", skc.last, err, "registry.example.io")
		}
		gotAuth, err := gkc.Resolve(testResource(target))
		if err != nil {
			rt.Fatalf("Resolve failed: %v", err)
		}

		if wantZero {
			if gotCtxAuth != authn.Anonymous || gotAuth != authn.Anonymous {
				rt.Fatalf("zero AuthConfig did not return exact authn.Anonymous pointer: %v / %v", gotCtxAuth, gotAuth)
			}
			return
		}
		if gotCtxAuth == authn.Anonymous || gotAuth == authn.Anonymous {
			rt.Fatalf("non-zero AuthConfig returned authn.Anonymous: %+v", ac)
		}
		cfg, err := gotCtxAuth.Authorization()
		if err != nil {
			rt.Fatalf("Authorization(): %v", err)
		}
		if cfg.Username != ac.Username ||
			cfg.Password != ac.Password ||
			cfg.Auth != ac.Auth ||
			cfg.IdentityToken != ac.IdentityToken ||
			cfg.RegistryToken != ac.RegistryToken {
			rt.Fatalf("Authorization() = %+v, want %+v", cfg, ac)
		}
	})
}

func buildTarHeaderBytes(t testing.TB, format tar.Format, name string, size int64) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	hdr := &tar.Header{
		Name:     name,
		Mode:     0o644,
		Size:     size,
		Typeflag: tar.TypeReg,
		ModTime:  time.Unix(1700000000, 0),
		Format:   format,
	}
	if err := tw.WriteHeader(hdr); err != nil {
		t.Fatalf("WriteHeader: %v", err)
	}
	if size > 0 {
		if _, err := tw.Write(bytes.Repeat([]byte("x"), int(size))); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return buf.Bytes()
}

func TestPropertyArchiveMagicDetectors(t *testing.T) {
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()

	payloadGen := rapid.OneOf(
		rapid.SliceOfN(rapid.Byte(), 0, 64),
		rapid.SliceOfN(rapid.Byte(), 512, 2048),
	)
	formatGen := rapid.SampledFrom([]tar.Format{tar.FormatUSTAR, tar.FormatPAX, tar.FormatGNU})
	skipLowNybbleGen := rapid.IntRange(0, 15)

	rapid.Check(t, func(rt *rapid.T) {
		payload := payloadGen.Draw(rt, "payload")

		// 1. Gzip stream detection.
		var gzBuf bytes.Buffer
		gw := gzip.NewWriter(&gzBuf)
		if _, err := gw.Write(payload); err != nil {
			rt.Fatal(err)
		}
		if err := gw.Close(); err != nil {
			rt.Fatal(err)
		}
		gzBytes := gzBuf.Bytes()
		if !IsGzipMagic(gzBytes) || IsZstdMagic(gzBytes) || IsTarHeaderBlock(gzBytes) {
			rt.Fatalf("gzip stream misclassified: gz=%v zst=%v tar=%v", IsGzipMagic(gzBytes), IsZstdMagic(gzBytes), IsTarHeaderBlock(gzBytes))
		}

		// 2. Zstd standard and skippable frame detection.
		zstBytes := enc.EncodeAll(payload, nil)
		if !IsZstdMagic(zstBytes) || IsGzipMagic(zstBytes) || IsTarHeaderBlock(zstBytes) {
			rt.Fatalf("zstd stream misclassified: gz=%v zst=%v tar=%v", IsGzipMagic(zstBytes), IsZstdMagic(zstBytes), IsTarHeaderBlock(zstBytes))
		}
		low := byte(skipLowNybbleGen.Draw(rt, "skipNybble"))
		skippable := append([]byte{0x50 | low, 0x2a, 0x4d, 0x18, 0, 0, 0, 0}, payload...)
		if !IsZstdMagic(skippable) || IsGzipMagic(skippable) {
			rt.Fatalf("zstd skippable frame 0x%02x misclassified", 0x50|low)
		}

		// 3. Tar header block detection + checksum perturbation negative control.
		fmtKind := formatGen.Draw(rt, "tarFmt")
		name := genPlatformToken().Draw(rt, "entryName") + ".txt"
		tarBytes := buildTarHeaderBytes(t, fmtKind, name, int64(len(payload)%64))
		if !IsTarHeaderBlock(tarBytes) || IsGzipMagic(tarBytes) || IsZstdMagic(tarBytes) {
			rt.Fatalf("valid tar stream (%v) misclassified", fmtKind)
		}

		// Perturbing a non-checksum byte invalidates the tar checksum.
		corrupt := slices.Clone(tarBytes[:512])
		corrupt[0] ^= 0x01
		if IsTarHeaderBlock(corrupt) {
			rt.Fatalf("corrupted tar header block falsely accepted")
		}

		// Signed Sun tar checksum block containing high-bit bytes >= 0x80.
		signedBlk := slices.Clone(tarBytes[:512])
		signedBlk[0] = 0xc3
		signedBlk[1] = 0xa9
		var signedSum int64
		for i := 0; i < 512; i++ {
			c := signedBlk[i]
			if i >= 148 && i < 156 {
				c = ' '
			}
			signedSum += int64(int8(c))
		}
		oct := strconv.FormatInt(signedSum, 8)
		padded := strings.Repeat("0", 6-len(oct)) + oct
		copy(signedBlk[148:154], padded)
		signedBlk[154] = 0
		signedBlk[155] = ' '
		if !IsTarHeaderBlock(signedBlk) {
			rt.Fatalf("valid signed-checksum tar header rejected (sum=%d oct=%q)", signedSum, padded)
		}
	})
}
