package oci

import (
	"errors"
	"strings"
	"testing"
)

func assertDigestLaws(t testing.TB, raw string) {
	t.Helper()
	d, err := ParseDigest(raw)

	if err != nil {
		if !errors.Is(err, ErrInvalidDigest) || !errors.Is(err, ErrInvalidReference) {
			t.Fatalf("ParseDigest(%q) err = %v, want ErrInvalidDigest and ErrInvalidReference", raw, err)
		}
		return
	}

	if d.IsZero() || !d.Valid() || d.Algorithm != "sha256" || len(d.Hex) != 64 {
		t.Fatalf("accepted digest %q is zero or invalid: %+v", raw, d)
	}
	if d.String() != raw {
		t.Fatalf("Digest.String() = %q, want %q", d.String(), raw)
	}
	round, rerr := ParseDigest(d.String())
	if rerr != nil || round != d {
		t.Fatalf("ParseDigest(d.String()) = (%+v, %v), want %+v", round, rerr, d)
	}
	txt, merr := d.MarshalText()
	if merr != nil {
		t.Fatalf("MarshalText(%+v) failed: %v", d, merr)
	}
	var unmarshaled Digest
	if uerr := unmarshaled.UnmarshalText(txt); uerr != nil || unmarshaled != d {
		t.Fatalf("UnmarshalText(%q) = (%+v, %v), want %+v", txt, unmarshaled, uerr, d)
	}
	if FromV1Hash(ToV1Hash(d)) != d {
		t.Fatalf("V1Hash bridge altered digest %+v", d)
	}
}

func assertPlatformLaws(t testing.TB, raw string) {
	t.Helper()
	p, err := ParsePlatform(raw)
	if err != nil {
		if !errors.Is(err, ErrInvalidPlatform) {
			t.Fatalf("ParsePlatform(%q) err = %v, want ErrInvalidPlatform", raw, err)
		}
		return
	}
	if p.IsZero() || !p.Equals(p) {
		t.Fatalf("accepted platform %q invalid identity: %+v", raw, p)
	}
	if p.String() != raw {
		t.Fatalf("Platform.String() = %q, want %q", p.String(), raw)
	}
	round, rerr := ParsePlatform(p.String())
	if rerr != nil || !round.Equals(p) {
		t.Fatalf("ParsePlatform(p.String()) = (%+v, %v), want %+v", round, rerr, p)
	}
	txt, merr := p.MarshalText()
	if merr != nil {
		t.Fatalf("MarshalText(%+v) failed: %v", p, merr)
	}
	var unmarshaled Platform
	if uerr := unmarshaled.UnmarshalText(txt); uerr != nil || !unmarshaled.Equals(p) {
		t.Fatalf("UnmarshalText(%q) = (%+v, %v), want %+v", txt, unmarshaled, uerr, p)
	}
	if FromV1Platform(ToV1Platform(p)) != p {
		t.Fatalf("V1Platform bridge altered platform %+v", p)
	}
}

func assertReferenceValueLaws(t testing.TB, r Reference, repoOnly bool) {
	t.Helper()
	if r.IsZero() {
		t.Fatalf("accepted Reference must not be zero")
	}
	if r.Registry() == "" || r.Repository() == "" {
		t.Fatalf("accepted Reference missing registry or repository: %+v", r)
	}
	if r.RepositoryName() != r.Registry()+"/"+r.Repository() {
		t.Fatalf("RepositoryName() = %q, want %q", r.RepositoryName(), r.Registry()+"/"+r.Repository())
	}
	if r.IsTag() && r.IsDigest() {
		t.Fatalf("Reference is simultaneously tag and digest: %+v", r)
	}
	if repoOnly {
		if r.IsTag() || r.IsDigest() || r.Identifier() != "" {
			t.Fatalf("repository Reference carries tag/digest: %+v", r)
		}
		if r.String() != r.RepositoryName() {
			t.Fatalf("repository String() = %q, want %q", r.String(), r.RepositoryName())
		}
		if _, err := ToGGCRReference(r); !errors.Is(err, ErrInvalidReference) {
			t.Fatalf("ToGGCRReference(repoOnly %q) = %v, want ErrInvalidReference", r, err)
		}
		return
	}
	if r.IsTag() == r.IsDigest() {
		t.Fatalf("Reference must be either tag or digest: %+v", r)
	}
	if r.IsTag() {
		if r.Identifier() != r.Tag() || !r.Digest().IsZero() {
			t.Fatalf("tag Reference inconsistent fields: %+v", r)
		}
		if r.String() != r.RepositoryName()+":"+r.Tag() {
			t.Fatalf("tag String() = %q", r.String())
		}
	}
	if r.IsDigest() {
		if r.Tag() != "" || !r.Digest().Valid() || r.Identifier() != r.Digest().String() {
			t.Fatalf("digest Reference inconsistent fields: %+v", r)
		}
		if r.String() != r.RepositoryName()+"@"+r.Digest().String() {
			t.Fatalf("digest String() = %q", r.String())
		}
	}
	if r.IsLocal() {
		if r.Registry() != LocalRegistry || !r.IsDigest() {
			t.Fatalf("local Reference violated canonical digest-only law: %+v", r)
		}
	}
	gref, err := ToGGCRReference(r)
	if err != nil {
		t.Fatalf("ToGGCRReference(%q) failed: %v", r, err)
	}
	if gref.Context().RegistryStr() != r.Registry() ||
		gref.Context().RepositoryStr() != r.Repository() ||
		gref.Identifier() != r.Identifier() ||
		gref.Name() != r.String() {
		t.Fatalf("ToGGCRReference(%q) = (%q, %q, %q, %q)", r, gref.Context().RegistryStr(), gref.Context().RepositoryStr(), gref.Identifier(), gref.Name())
	}
}

func assertReferenceCrossAPILaws(t testing.TB, raw string) {
	t.Helper()
	rStrict, errStrict := ParseReference(raw)
	rRemote, errRemote := ParseRemoteReference(raw)
	rStore, errStore := ParseStoreReference(raw)
	rTag, errTag := ParseTag(raw)
	rDig, errDig := ParseDigestReference(raw)
	rRemoteDig, errRemoteDig := ParseRemoteDigestReference(raw)
	rRepo, errRepo := ParseRepository(raw)
	cRepo, errCarrier := ParseCarrierGGCRRepository(raw)

	for _, err := range []error{errStrict, errRemote, errStore, errTag, errDig, errRemoteDig, errRepo, errCarrier} {
		if err != nil && !errors.Is(err, ErrInvalidReference) {
			t.Fatalf("parser error %T (%v) for %q does not match ErrInvalidReference", err, err, raw)
		}
	}
	if base, dig, ok := strings.Cut(raw, "@"); ok && base != "" && !strings.Contains(dig, "@") {
		if _, derr := ParseDigest(dig); derr != nil {
			for _, err := range []error{errStrict, errRemote, errStore, errDig, errRemoteDig} {
				if !errors.Is(err, ErrInvalidDigest) {
					t.Fatalf("digest-bearing parser error %v for %q did not match ErrInvalidDigest", err, raw)
				}
			}
		}
	}

	if errStrict == nil {
		assertReferenceValueLaws(t, rStrict, false)
		again, aerr := ParseReference(rStrict.String())
		if aerr != nil || again != rStrict {
			t.Fatalf("ParseReference not idempotent on %q -> %q (%+v, %v)", raw, rStrict.String(), again, aerr)
		}
		// Every strict Reference is accepted identically by ParseStoreReference.
		if errStore != nil || rStore != rStrict {
			t.Fatalf("ParseStoreReference(%q) = (%+v, %v), want (%+v, nil)", raw, rStore, errStore, rStrict)
		}
		if rStrict.IsLocal() {
			for name, rerr := range map[string]error{
				"ParseRemoteReference":       errRemote,
				"ParseRemoteDigestReference": errRemoteDig,
				"ParseCarrierGGCRRepository": errCarrier,
			} {
				if !errors.Is(rerr, ErrLocalNamespace) {
					t.Fatalf("%s(%q) = %v, want ErrLocalNamespace", name, raw, rerr)
				}
			}
			if errTag == nil || errRepo == nil {
				t.Fatalf("ParseTag/ParseRepository accepted local digest reference %q", raw)
			}
		} else if errRemote != nil || rRemote != rStrict {
			t.Fatalf("ParseRemoteReference(%q) = (%+v, %v), want %+v", raw, rRemote, errRemote, rStrict)
		}
	}

	if errRemote == nil {
		assertReferenceValueLaws(t, rRemote, false)
		if rRemote.IsLocal() {
			t.Fatalf("ParseRemoteReference(%q) accepted local reference %+v", raw, rRemote)
		}
		if errStrict != nil || rStrict != rRemote {
			t.Fatalf("ParseRemoteReference(%q) accepted %+v rejected by ParseReference (%v)", raw, rRemote, errStrict)
		}
	}

	if errStore == nil {
		assertReferenceValueLaws(t, rStore, false)
		again, aerr := ParseStoreReference(rStore.String())
		if aerr != nil || again != rStore {
			t.Fatalf("ParseStoreReference not idempotent on %q -> %q (%+v, %v)", raw, rStore.String(), again, aerr)
		}
	}

	if errTag == nil {
		assertReferenceValueLaws(t, rTag, false)
		if !rTag.IsTag() || rTag.IsLocal() {
			t.Fatalf("ParseTag(%q) returned non-tag or local %+v", raw, rTag)
		}
		if errRemote != nil || rRemote != rTag {
			t.Fatalf("ParseRemoteReference(%q) = (%+v, %v), want tag %+v", raw, rRemote, errRemote, rTag)
		}
	}

	if errDig == nil {
		assertReferenceValueLaws(t, rDig, false)
		if !rDig.IsDigest() {
			t.Fatalf("ParseDigestReference(%q) returned non-digest %+v", raw, rDig)
		}
		if !rDig.IsLocal() && (errRemoteDig != nil || rRemoteDig != rDig) {
			t.Fatalf("ParseRemoteDigestReference(%q) = (%+v, %v), want %+v", raw, rRemoteDig, errRemoteDig, rDig)
		}
	}
	if (errDig == nil && rDig.IsLocal()) || errors.Is(errDig, ErrLocalNamespace) {
		for parserName, rerr := range map[string]error{
			"ParseRemoteReference":       errRemote,
			"ParseRemoteDigestReference": errRemoteDig,
			"ParseCarrierGGCRRepository": errCarrier,
		} {
			var re *ReferenceError
			if !errors.As(rerr, &re) || re.Kind != RefLocalReserved {
				t.Fatalf("%s(%q) = %v, want RefLocalReserved", parserName, raw, rerr)
			}
		}
	}

	if errRemoteDig == nil {
		assertReferenceValueLaws(t, rRemoteDig, false)
		if !rRemoteDig.IsDigest() || rRemoteDig.IsLocal() {
			t.Fatalf("ParseRemoteDigestReference(%q) returned %+v", raw, rRemoteDig)
		}
	}

	if errRepo == nil {
		assertReferenceValueLaws(t, rRepo, true)
		if rRepo.IsLocal() {
			t.Fatalf("ParseRepository(%q) accepted local repository %+v", raw, rRepo)
		}
		again, aerr := ParseRepository(rRepo.String())
		if aerr != nil || again != rRepo {
			t.Fatalf("ParseRepository not idempotent on %q -> %q (%+v, %v)", raw, rRepo.String(), again, aerr)
		}
	}

	if errCarrier == nil {
		if IsLocalRegistry(cRepo.RegistryStr()) {
			t.Fatalf("ParseCarrierGGCRRepository(%q) accepted local registry %q", raw, cRepo.RegistryStr())
		}
	}
}

func FuzzParseReferenceAndDigest(f *testing.F) {
	validHex := strings.Repeat("a", 64)
	seeds := []string{
		"",
		" ",
		"sha256:" + validHex,
		"sha256:short",
		"sha512:" + strings.Repeat("b", 128),
		"linux/amd64",
		"linux/arm/v7",
		"linux/arm/",
		"alpine",
		"alpine:3.20",
		"Docker.IO/alpine",
		"Docker.IO/alpine:v1",
		"INDEX.DOCKER.IO/alpine:v1",
		"Docker.IO/team/app:v1",
		"INDEX.DOCKER.IO/library/alpine:3.20",
		"DOCKER.IO/0:0",
		"docker.io/library/alpine:3.20",
		"ghcr.io/greatliontech/ocifs:v0.17.1",
		"ghcr.io/greatliontech/ocifs@sha256:" + validHex,
		"ghcr.io/greatliontech/ocifs:v1@sha256:" + validHex,
		"ghcr.io/greatliontech/ocifs@sha256:bad",
		"@sha256:bad",
		"ghcr.io/a@b@c",
		"ghcr.io/BAD$$REPO@sha256:" + validHex,
		"ghcr.io/greatliontech/ocifs",
		"localhost:5000/team/app:v1",
		"[::1]:5000/team/app:v1",
		"ocifs.local/commits@sha256:" + validHex,
		"OCIFS.LOCAL/commits@sha256:" + validHex,
		"ocifs.local/commits:v1",
		"ocifs.local:5000/commits@sha256:" + validHex,
		"ocifs.local./commits@sha256:" + validHex,
		"[ocifs.local]:5000/commits:v1",
		"ocifs.local/commits",
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		assertDigestLaws(t, raw)
		assertPlatformLaws(t, raw)
		assertReferenceCrossAPILaws(t, raw)
		_ = IsLocalRegistry(raw)
		b := []byte(raw)
		if IsGzipMagic(b) && IsZstdMagic(b) {
			t.Fatalf("gzip and zstd magic cannot overlap on %x", b)
		}
		_ = IsTarHeaderBlock(b)
	})
}

func TestReferenceAndDigestCrossAPILaws(t *testing.T) {
	validHex := strings.Repeat("e", 64)
	corpus := []string{
		"",
		"sha256:" + validHex,
		"sha256:" + strings.Repeat("F", 64),
		"linux/amd64",
		"linux/arm64/v8",
		"windows/amd64",
		"bad//platform",
		"alpine",
		"Docker.IO/alpine",
		"Docker.IO/alpine:v1",
		"INDEX.DOCKER.IO/alpine:v1",
		"Docker.IO/team/app:v1",
		"INDEX.DOCKER.IO/library/alpine:v1",
		"INDEX.DOCKER.IO/org/app:v1",
		"index.docker.io/library/alpine:latest",
		"ghcr.io/org/repo:v1.2.3",
		"ghcr.io/org/repo@sha256:" + validHex,
		"ghcr.io/org/repo:v1@sha256:" + validHex,
		"ghcr.io/org/repo@sha256:bad",
		"@sha256:bad",
		"ghcr.io/a@b@c",
		"ghcr.io/BAD$$REPO@sha256:" + validHex,
		"ghcr.io/org/repo",
		"localhost:5000/org/repo",
		"localhost:5000/org/repo:tag",
		"ocifs.local/commits@sha256:" + validHex,
		"OCIFS.LOCAL/commits@sha256:" + validHex,
		"ocifs.local/commits:latest",
		"OCIFS.LOCAL:5000/commits@sha256:" + validHex,
		"ocifs.local./commits@sha256:" + validHex,
		"ocifs.local/commits",
	}
	for _, s := range corpus {
		assertDigestLaws(t, s)
		assertPlatformLaws(t, s)
		assertReferenceCrossAPILaws(t, s)
	}
}
