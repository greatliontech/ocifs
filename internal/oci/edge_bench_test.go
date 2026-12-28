package oci

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	v1 "github.com/google/go-containerregistry/pkg/v1"
)

const errKeychainFailure Error = "test keychain backend unavailable"

func TestZeroNilAndBoundaryContracts(t *testing.T) {
	// 1. Digest zero and partial boundaries.
	var zd Digest
	if !zd.IsZero() || zd.Valid() || zd.String() != "" {
		t.Fatalf("zero Digest invariants broken: %+v", zd)
	}
	if _, err := zd.MarshalText(); !errors.Is(err, ErrInvalidDigest) {
		t.Fatalf("zero Digest MarshalText = %v, want ErrInvalidDigest", err)
	}
	populated := SHA256Bytes([]byte("hello"))
	if err := populated.UnmarshalText(nil); !errors.Is(err, ErrInvalidDigest) {
		t.Fatalf("UnmarshalText(nil) = %v, want ErrInvalidDigest", err)
	}
	if err := populated.UnmarshalText([]byte("")); !errors.Is(err, ErrInvalidDigest) {
		t.Fatalf("UnmarshalText(\"\") = %v, want ErrInvalidDigest", err)
	}
	var badRootFS RootFS
	if err := json.Unmarshal([]byte(`{"type":"layers","diff_ids":[""]}`), &badRootFS); !errors.Is(err, ErrInvalidDigest) {
		t.Fatalf("json.Unmarshal empty diff_id = %v, want ErrInvalidDigest", err)
	}
	var badDigMap map[Digest]int
	if err := json.Unmarshal([]byte(`{"":1}`), &badDigMap); !errors.Is(err, ErrInvalidDigest) {
		t.Fatalf("json.Unmarshal empty Digest map key = %v, want ErrInvalidDigest", err)
	}
	for _, bad := range []Digest{
		{Algorithm: "sha256", Hex: ""},
		{Algorithm: "", Hex: strings.Repeat("a", 64)},
		{Algorithm: "sha256:" + strings.Repeat("a", 64), Hex: ""},
		{Algorithm: "sha512", Hex: strings.Repeat("a", 128)},
		{Algorithm: "sha256", Hex: strings.Repeat("a", 63) + "g"},
		{Algorithm: "sha256", Hex: strings.Repeat("a", 63) + "/"},
		{Algorithm: "sha256", Hex: strings.Repeat("a", 63) + ":"},
		{Algorithm: "sha256", Hex: strings.Repeat("a", 63) + "`"},
	} {
		if bad.Valid() {
			t.Fatalf("bad Digest accepted: %+v", bad)
		}
	}

	// 2. Platform zero, partial, OSVersion losslessness, and token char boundaries.
	var zp Platform
	if !zp.IsZero() || !zp.Equals(Platform{}) || zp.String() != "" || FormatPlatform("", "", "") != "" {
		t.Fatalf("zero Platform invariants broken: %+v", zp)
	}
	for _, tc := range []struct {
		plat     Platform
		wantFmt  string
		wantStr  string
		wantZero bool
	}{
		{plat: Platform{}, wantFmt: "", wantStr: "", wantZero: true},
		{plat: Platform{OSVersion: "10.0.20348"}, wantFmt: "", wantStr: ":10.0.20348", wantZero: false},
		{plat: Platform{OS: "windows", Architecture: "amd64", OSVersion: "10.0.20348"}, wantFmt: "windows/amd64", wantStr: "windows/amd64:10.0.20348", wantZero: false},
		{plat: Platform{OS: "linux", Architecture: "arm", Variant: "v7", OSVersion: "6.1"}, wantFmt: "linux/arm/v7", wantStr: "linux/arm/v7:6.1", wantZero: false},
		{plat: Platform{OS: "linux", Architecture: "amd64"}, wantFmt: "linux/amd64", wantStr: "linux/amd64", wantZero: false},
		{plat: Platform{OS: "linux"}, wantFmt: "linux/", wantStr: "linux/", wantZero: false},
	} {
		if gotFmt := FormatPlatform(tc.plat.OS, tc.plat.Architecture, tc.plat.Variant); gotFmt != tc.wantFmt {
			t.Fatalf("FormatPlatform(%+v) = %q, want %q", tc.plat, gotFmt, tc.wantFmt)
		}
		if gotStr := tc.plat.String(); gotStr != tc.wantStr {
			t.Fatalf("Platform(%+v).String() = %q, want %q", tc.plat, gotStr, tc.wantStr)
		}
		if gotZero := tc.plat.IsZero(); gotZero != tc.wantZero || (tc.plat.String() == "") != tc.wantZero {
			t.Fatalf("Platform(%+v) IsZero=%v String=%q, wantZero=%v", tc.plat, gotZero, tc.plat.String(), tc.wantZero)
		}
	}
	if _, err := zp.MarshalText(); !errors.Is(err, ErrInvalidPlatform) {
		t.Fatalf("zero Platform MarshalText = %v, want ErrInvalidPlatform", err)
	}
	if err := (&Platform{}).UnmarshalText(nil); !errors.Is(err, ErrInvalidPlatform) {
		t.Fatalf("Platform.UnmarshalText(nil) = %v, want ErrInvalidPlatform", err)
	}
	var badPlatMap map[Platform]int
	if err := json.Unmarshal([]byte(`{"":1}`), &badPlatMap); !errors.Is(err, ErrInvalidPlatform) {
		t.Fatalf("json.Unmarshal empty Platform map key = %v, want ErrInvalidPlatform", err)
	}
	for _, lossyPlat := range []Platform{
		{OSVersion: "10.0"},
		{OS: "linux", Architecture: "amd64", OSVersion: "22.04"},
		{OS: "BAD", Architecture: "amd64"},
		{OS: "linux", Architecture: "arm", Variant: "BAD"},
	} {
		if _, err := lossyPlat.MarshalText(); !errors.Is(err, ErrInvalidPlatform) {
			t.Fatalf("Platform(%+v).MarshalText = %v, want ErrInvalidPlatform", lossyPlat, err)
		}
	}
	for _, validTok := range []string{"a", "z", "0", "9", "_", "-", "x86_64-v2"} {
		if !ValidPlatformToken(validTok) {
			t.Fatalf("ValidPlatformToken(%q) = false", validTok)
		}
	}
	for _, badTok := range []string{"", "`", "{", "/", ":", "A", "linux "} {
		if ValidPlatformToken(badTok) {
			t.Fatalf("ValidPlatformToken(%q) = true", badTok)
		}
	}

	// 3. Reference zero, map-key comparability, and Docker Hub mixed-case defaulting.
	var zr Reference
	if !zr.IsZero() || zr.Registry() != "" || zr.Repository() != "" || zr.RepositoryName() != "" ||
		zr.Tag() != "" || !zr.Digest().IsZero() || zr.Identifier() != "" ||
		zr.IsTag() || zr.IsDigest() || zr.IsLocal() || zr.String() != "" {
		t.Fatalf("zero Reference invariants broken: %+v", zr)
	}
	r1, err := ParseStoreReference("Docker.IO/alpine")
	if err != nil {
		t.Fatal(err)
	}
	r2, err := ParseStoreReference("INDEX.DOCKER.IO/library/alpine:latest")
	if err != nil {
		t.Fatal(err)
	}
	if r1 != r2 || r1.String() != "index.docker.io/library/alpine:latest" {
		t.Fatalf("Docker Hub mixed-case normalization mismatch: %q vs %q", r1, r2)
	}
	// Mixed-case Docker Hub single-segment references lacking library/ must be rejected by strict parsers.
	for _, missingLib := range []string{"Docker.IO/alpine:v1", "INDEX.DOCKER.IO/alpine:v1"} {
		for _, strictParser := range []func(string) (Reference, error){ParseReference, ParseRemoteReference, ParseTag} {
			if got, err := strictParser(missingLib); !errors.Is(err, ErrInvalidReference) {
				t.Fatalf("strict parser accepted %q as %+v (err=%v)", missingLib, got, err)
			}
		}
	}
	if got, err := ParseRepository("Docker.IO/alpine"); !errors.Is(err, ErrInvalidReference) {
		t.Fatalf("ParseRepository(\"Docker.IO/alpine\") = (%+v, %v), want ErrInvalidReference", got, err)
	}
	// Mixed-case two-segment Docker Hub references canonicalize identically across all parsers.
	for _, rawHub := range []string{"Docker.IO/team/app:v1", "INDEX.DOCKER.IO/library/alpine:v1"} {
		rStrict, err := ParseReference(rawHub)
		if err != nil {
			t.Fatalf("ParseReference(%q): %v", rawHub, err)
		}
		rRemote, err := ParseRemoteReference(rawHub)
		if err != nil {
			t.Fatalf("ParseRemoteReference(%q): %v", rawHub, err)
		}
		rStore, err := ParseStoreReference(rawHub)
		if err != nil {
			t.Fatalf("ParseStoreReference(%q): %v", rawHub, err)
		}
		rTag, err := ParseTag(rawHub)
		if err != nil {
			t.Fatalf("ParseTag(%q): %v", rawHub, err)
		}
		cRepo, err := ParseCarrierGGCRRepository(rawHub)
		if err != nil {
			t.Fatalf("ParseCarrierGGCRRepository(%q): %v", rawHub, err)
		}
		if rStrict.Registry() != "index.docker.io" || rStrict != rRemote || rStrict != rStore || rStrict != rTag ||
			cRepo.RegistryStr() != "index.docker.io" || cRepo.RepositoryStr() != rStrict.Repository() {
			t.Fatalf("mixed-case Docker Hub canonicalization mismatch on %q: strict=%+v remote=%+v store=%+v tag=%+v carrier=%v",
				rawHub, rStrict, rRemote, rStore, rTag, cRepo)
		}
	}
	hubDig := "Docker.IO/team/app@sha256:" + strings.Repeat("b", 64)
	if rd, err := ParseRemoteDigestReference(hubDig); err != nil || rd.Registry() != "index.docker.io" || rd.Repository() != "team/app" {
		t.Fatalf("ParseRemoteDigestReference(%q) = (%+v, %v)", hubDig, rd, err)
	}
	if rp, err := ParseRepository("INDEX.DOCKER.IO/team/app"); err != nil || rp.Registry() != "index.docker.io" || rp.Repository() != "team/app" {
		t.Fatalf("ParseRepository(\"INDEX.DOCKER.IO/team/app\") = (%+v, %v)", rp, err)
	}
	refSet := map[Reference]bool{zr: true, r1: true}
	if len(refSet) != 2 || !refSet[r2] {
		t.Fatalf("Reference map-key lookup failed: %v", refSet)
	}

	// 4. ConfigFile nil safety across Clone and v1 bridges.
	var nilCfg *ConfigFile
	if nilCfg.Clone() != nil || ToV1ConfigFile(nil) != nil || FromV1ConfigFile(nil) != nil {
		t.Fatal("nil ConfigFile bridge/Clone did not return nil")
	}
	emptyV1 := &v1.ConfigFile{OS: "linux", Architecture: "amd64"}
	converted := FromV1ConfigFile(emptyV1)
	if converted.Created != nil || converted.OS != "linux" || converted.Architecture != "amd64" {
		t.Fatalf("FromV1ConfigFile(zero time) = %+v", converted)
	}
	emptyHistV1 := &v1.ConfigFile{History: []v1.History{{CreatedBy: "step"}}}
	if got := FromV1ConfigFile(emptyHistV1); len(got.History) != 1 || got.History[0].Created != nil {
		t.Fatalf("FromV1ConfigFile(zero history time) = %+v", got.History)
	}

	// 5. GGCRKeychain nil kc, nil ctx, nil resource, and error pass-through.
	nilAdapter := GGCRKeychain(nil)
	ckc := nilAdapter.(authn.ContextKeychain)
	//nolint:staticcheck // Deliberate nil-context totality check.
	gotAnon, err := ckc.ResolveContext(nil, nil)
	if err != nil || gotAnon != authn.Anonymous {
		t.Fatalf("GGCRKeychain(nil).ResolveContext(nil, nil) = (%v, %v), want authn.Anonymous", gotAnon, err)
	}
	errAdapter := GGCRKeychain(&staticKeychain{err: errKeychainFailure}).(authn.ContextKeychain)
	//nolint:staticcheck // Deliberate nil-context and nil-resource check.
	if _, err := errAdapter.ResolveContext(nil, nil); !errors.Is(err, errKeychainFailure) {
		t.Fatalf("GGCRKeychain error pass-through = %v, want %v", err, errKeychainFailure)
	}
	okAdapter := GGCRKeychain(&staticKeychain{ac: AuthConfig{Username: "u", Password: "p"}}).(authn.ContextKeychain)
	if auth, err := okAdapter.ResolveContext(context.Background(), nil); err != nil || auth == authn.Anonymous {
		t.Fatalf("GGCRKeychain(non-nil, nil resource) = (%v, %v)", auth, err)
	}

	// 6. IsLocalRegistry bracketed without port, single-colon non-numeric port, boundary rejections, and zero-alloc fast path.
	for _, localReg := range []string{"ocifs.local", " ocifs.local. ", "[ocifs.local]", "[OCIFS.LOCAL.]", "ocifs.local:http", "[ocifs.local]:5000", "OCIFS.LOCAL.:5000"} {
		if !IsLocalRegistry(localReg) {
			t.Fatalf("IsLocalRegistry(%q) = false, want true", localReg)
		}
	}
	for _, nonLocal := range []string{"", "   ", "[", "]", "[]", "[:]", "[::1]", ":5000", ".ocifs.local", "[ocifs.local", "ocifs.local]", "[ocifs.localx", "xocifs.local]", "ocifs.local:1:2", "ghcr.io", "index.docker.io"} {
		if IsLocalRegistry(nonLocal) {
			t.Fatalf("IsLocalRegistry(%q) = true, want false", nonLocal)
		}
	}
	for _, tc := range []struct {
		reg  string
		want bool
	}{
		{reg: "ghcr.io", want: false},
		{reg: "index.docker.io", want: false},
		{reg: "ocifs.local", want: true},
		{reg: "[ocifs.local]", want: true},
		{reg: "OCIFS.LOCAL.:5000", want: true},
	} {
		var got bool
		allocs := testing.AllocsPerRun(100, func() {
			got = IsLocalRegistry(tc.reg)
		})
		if got != tc.want {
			t.Fatalf("IsLocalRegistry(%q) = %v, want %v", tc.reg, got, tc.want)
		}
		if allocs != 0 {
			t.Fatalf("IsLocalRegistry(%q) allocs = %v, want 0", tc.reg, allocs)
		}
	}

	// 7. Archive magic length and tar checksum edge boundaries.
	if IsGzipMagic(nil) || IsGzipMagic([]byte{0x1f}) || IsGzipMagic([]byte{0x1f, 0x00}) || !IsGzipMagic([]byte{0x1f, 0x8b}) {
		t.Fatal("IsGzipMagic boundary check failed")
	}
	if !IsZstdMagic([]byte{0x28, 0xb5, 0x2f, 0xfd}) || !IsZstdMagic([]byte{0x50, 0x2a, 0x4d, 0x18}) || !IsZstdMagic([]byte{0x5f, 0x2a, 0x4d, 0x18}) {
		t.Fatal("IsZstdMagic rejected valid frame magic")
	}
	for _, badZstd := range [][]byte{
		nil,
		{0x28, 0xb5, 0x2f},
		{0x29, 0xb5, 0x2f, 0xfd},
		{0x28, 0xb4, 0x2f, 0xfd},
		{0x28, 0xb5, 0x2e, 0xfd},
		{0x28, 0xb5, 0x2f, 0xfc},
		{0x4f, 0x2a, 0x4d, 0x18},
		{0x60, 0x2a, 0x4d, 0x18},
		{0x50, 0x2b, 0x4d, 0x18},
		{0x50, 0x2a, 0x4e, 0x18},
		{0x50, 0x2a, 0x4d, 0x19},
	} {
		if IsZstdMagic(badZstd) {
			t.Fatalf("IsZstdMagic(%x) = true, want false", badZstd)
		}
	}
	if IsTarHeaderBlock(nil) || IsTarHeaderBlock(make([]byte, 511)) || IsTarHeaderBlock(make([]byte, 512)) {
		t.Fatal("IsTarHeaderBlock accepted short or all-zero block")
	}

	validTar := buildTarHeaderBytes(t, tar.FormatPAX, "file.txt", 0)
	// Checksum field containing only zero octal digits ("000000\x00 ").
	zeroSum := append([]byte(nil), validTar[:512]...)
	copy(zeroSum[148:156], "000000\x00 ")
	if IsTarHeaderBlock(zeroSum) {
		t.Fatal("IsTarHeaderBlock accepted zero checksum")
	}
	// Balanced signed==0 block with zero octal checksum ("000000\x00 "):
	// 256 non-checksum 0xff bytes contribute -256 to signed while the 8
	// space-substituted checksum bytes contribute +256 (signed == 0 == want,
	// unsigned == 65536 > 0). A valid tar header checksum must be strictly positive.
	zeroSignedBlock := make([]byte, 512)
	for i := 0; i < 148; i++ {
		zeroSignedBlock[i] = 0xff
	}
	copy(zeroSignedBlock[148:156], "000000\x00 ")
	for i := 156; i < 264; i++ {
		zeroSignedBlock[i] = 0xff
	}
	if IsTarHeaderBlock(zeroSignedBlock) {
		t.Fatal("IsTarHeaderBlock accepted zero checksum with balanced signed==0 sum")
	}
	// Checksum field containing non-octal digit '8'.
	nonOctal := append([]byte(nil), validTar[:512]...)
	nonOctal[153] = '8'
	if IsTarHeaderBlock(nonOctal) {
		t.Fatal("IsTarHeaderBlock accepted non-octal checksum digit")
	}
	// Interior-NUL checksum parity with stdlib archive/tar:
	// "0XXXX\x00\x00Z" (leading zero, no space before NUL) is accepted;
	// "XXXX \x00\x00Z" (space before interior NUL) is rejected.
	var minimalTarBuf bytes.Buffer
	minTW := tar.NewWriter(&minimalTarBuf)
	if err := minTW.WriteHeader(&tar.Header{
		Name:     "a",
		Mode:     0o644,
		Size:     0,
		Typeflag: tar.TypeReg,
		ModTime:  time.Unix(0, 0),
		Format:   tar.FormatUSTAR,
	}); err != nil {
		t.Fatal(err)
	}
	if err := minTW.Close(); err != nil {
		t.Fatal(err)
	}
	minBlk := minimalTarBuf.Bytes()[:512]
	var sum int64
	for i := 0; i < 512; i++ {
		c := minBlk[i]
		if i >= 148 && i < 156 {
			c = ' '
		}
		sum += int64(c)
	}
	octDigits := strconv.FormatInt(sum, 8)
	if len(octDigits) != 4 {
		t.Fatalf("expected 4-digit octal checksum, got %q (sum=%d)", octDigits, sum)
	}
	goodField := "0" + octDigits + "\x00\x00Z"
	badField := octDigits + " \x00\x00Z"

	for _, tc := range []struct {
		field string
		want  bool
	}{
		{field: goodField, want: true},
		{field: badField, want: false},
	} {
		stream := make([]byte, 1536)
		copy(stream[:512], minBlk)
		copy(stream[148:156], tc.field)
		got := IsTarHeaderBlock(stream[:512])
		_, tarErr := tar.NewReader(bytes.NewReader(stream)).Next()
		tarOK := tarErr == nil
		if got != tc.want || tarOK != tc.want {
			t.Fatalf("checksum field %q: IsTarHeaderBlock=%v, tar.NewReader ok=%v (err=%v), want %v",
				tc.field, got, tarOK, tarErr, tc.want)
		}
	}

	// Real PAX 'x', PAX 'g', and GNU 'L' extended tar header blocks.
	var paxXBuf bytes.Buffer
	twX := tar.NewWriter(&paxXBuf)
	if err := twX.WriteHeader(&tar.Header{
		Name:       "pax-entry.txt",
		Mode:       0o644,
		Size:       0,
		Typeflag:   tar.TypeReg,
		ModTime:    time.Unix(1700000000, 123456789),
		PAXRecords: map[string]string{"OCIFS.attr": "val"},
		Format:     tar.FormatPAX,
	}); err != nil {
		t.Fatal(err)
	}
	if err := twX.Close(); err != nil {
		t.Fatal(err)
	}
	paxXBytes := paxXBuf.Bytes()
	if paxXBytes[156] != tar.TypeXHeader || !IsTarHeaderBlock(paxXBytes) || IsGzipMagic(paxXBytes) || IsZstdMagic(paxXBytes) {
		t.Fatalf("PAX 'x' header misclassified: typeflag=%q tar=%v", paxXBytes[156], IsTarHeaderBlock(paxXBytes))
	}
	if hdr, err := tar.NewReader(bytes.NewReader(paxXBytes)).Next(); err != nil || hdr.Name != "pax-entry.txt" {
		t.Fatalf("tar.NewReader(PAX 'x') = (%+v, %v)", hdr, err)
	}

	var paxGBuf bytes.Buffer
	twG := tar.NewWriter(&paxGBuf)
	if err := twG.WriteHeader(&tar.Header{
		Name:       "pax_global_header",
		Typeflag:   tar.TypeXGlobalHeader,
		PAXRecords: map[string]string{"comment": "global"},
		Format:     tar.FormatPAX,
	}); err != nil {
		t.Fatal(err)
	}
	if err := twG.Close(); err != nil {
		t.Fatal(err)
	}
	paxGBytes := paxGBuf.Bytes()
	if paxGBytes[156] != tar.TypeXGlobalHeader || !IsTarHeaderBlock(paxGBytes) || IsGzipMagic(paxGBytes) || IsZstdMagic(paxGBytes) {
		t.Fatalf("PAX 'g' header misclassified: typeflag=%q tar=%v", paxGBytes[156], IsTarHeaderBlock(paxGBytes))
	}

	longGNUName := strings.Repeat("nested-dir/", 12) + "gnu-long-link-target.txt"
	gnuLBytes := buildTarHeaderBytes(t, tar.FormatGNU, longGNUName, 0)
	if gnuLBytes[156] != tar.TypeGNULongName || !IsTarHeaderBlock(gnuLBytes) || IsGzipMagic(gnuLBytes) || IsZstdMagic(gnuLBytes) {
		t.Fatalf("GNU 'L' header misclassified: typeflag=%q tar=%v", gnuLBytes[156], IsTarHeaderBlock(gnuLBytes))
	}
	if hdr, err := tar.NewReader(bytes.NewReader(gnuLBytes)).Next(); err != nil || hdr.Name != longGNUName {
		t.Fatalf("tar.NewReader(GNU 'L') = (%+v, %v)", hdr, err)
	}
}

func BenchmarkParseReference(b *testing.B) {
	raw := "ghcr.io/greatliontech/ocifs:v0.17.1"
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ParseReference(raw); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParseStoreReference(b *testing.B) {
	raw := "Docker.IO/alpine"
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ParseStoreReference(raw); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParseDigest(b *testing.B) {
	raw := "sha256:" + strings.Repeat("a", 64)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ParseDigest(raw); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParsePlatform(b *testing.B) {
	raw := "linux/arm/v7"
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ParsePlatform(raw); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkIsLocalRegistry(b *testing.B) {
	cases := []struct {
		name string
		raw  string
		want bool
	}{
		{name: "portless_remote", raw: "ghcr.io", want: false},
		{name: "portless_local", raw: "ocifs.local", want: true},
		{name: "bracketed_portless", raw: "[ocifs.local]", want: true},
		{name: "port_bearing", raw: "OCIFS.LOCAL.:5000", want: true},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if got := IsLocalRegistry(tc.raw); got != tc.want {
					b.Fatalf("IsLocalRegistry(%q) = %v, want %v", tc.raw, got, tc.want)
				}
			}
		})
	}
}

func BenchmarkIsTarHeaderBlock(b *testing.B) {
	blk := buildTarHeaderBytes(b, tar.FormatPAX, "etc/hosts", 16)[:512]
	b.SetBytes(512)
	b.ReportAllocs()
	for b.Loop() {
		if !IsTarHeaderBlock(blk) {
			b.Fatal("expected true")
		}
	}
}
