package oci

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestReferenceErrorEmitterMatrix(t *testing.T) {
	validHex := strings.Repeat("c", 64)
	validRemoteTag := "ghcr.io/org/app:v1"
	validRemoteDig := "ghcr.io/org/app@sha256:" + validHex
	validLocalDig := "ocifs.local/commits@sha256:" + validHex
	validRepo := "ghcr.io/org/app"

	cases := []struct {
		name      string
		valid     func() error
		fault     func() error
		wantKind  ReferenceErrorKind
		wantValue string
		wantDig   bool
		wantLocal bool
	}{
		{
			name: "ParseDigest_invalid",
			valid: func() error {
				_, err := ParseDigest("sha256:" + validHex)
				return err
			},
			fault: func() error {
				_, err := ParseDigest("sha256:not-64-hex")
				return err
			},
			wantKind:  RefInvalidDigest,
			wantValue: "sha256:not-64-hex",
			wantDig:   true,
		},
		{
			name: "ParseDigest_non_sha256",
			valid: func() error {
				_, err := ParseDigest("sha256:" + validHex)
				return err
			},
			fault: func() error {
				_, err := ParseDigest("sha512:" + strings.Repeat("a", 128))
				return err
			},
			wantKind:  RefInvalidDigest,
			wantValue: "sha512:" + strings.Repeat("a", 128),
			wantDig:   true,
		},
		{
			name: "Digest_MarshalText_zero",
			valid: func() error {
				_, err := (Digest{Algorithm: "sha256", Hex: validHex}).MarshalText()
				return err
			},
			fault: func() error {
				_, err := (Digest{}).MarshalText()
				return err
			},
			wantKind:  RefInvalidDigest,
			wantValue: "",
			wantDig:   true,
		},
		{
			name: "Digest_MarshalText_invalid",
			valid: func() error {
				_, err := (Digest{Algorithm: "sha256", Hex: validHex}).MarshalText()
				return err
			},
			fault: func() error {
				_, err := (Digest{Algorithm: "sha256", Hex: "UPPER"}).MarshalText()
				return err
			},
			wantKind:  RefInvalidDigest,
			wantValue: "sha256:UPPER",
			wantDig:   true,
		},
		{
			name: "Digest_UnmarshalText_nil_receiver",
			valid: func() error {
				var d Digest
				return d.UnmarshalText([]byte("sha256:" + validHex))
			},
			fault: func() error {
				var d *Digest
				return d.UnmarshalText([]byte("sha256:" + validHex))
			},
			wantKind:  RefInvalidDigest,
			wantValue: "sha256:" + validHex,
			wantDig:   true,
		},
		{
			name: "Digest_UnmarshalText_empty",
			valid: func() error {
				var d Digest
				return d.UnmarshalText([]byte("sha256:" + validHex))
			},
			fault: func() error {
				var d Digest
				return d.UnmarshalText(nil)
			},
			wantKind:  RefInvalidDigest,
			wantValue: "",
			wantDig:   true,
		},
		{
			name: "Digest_UnmarshalText_invalid_payload",
			valid: func() error {
				var d Digest
				return d.UnmarshalText([]byte("sha256:" + validHex))
			},
			fault: func() error {
				var d Digest
				return d.UnmarshalText([]byte("bad-digest"))
			},
			wantKind:  RefInvalidDigest,
			wantValue: "bad-digest",
			wantDig:   true,
		},
		{
			name: "ParseReference_syntax",
			valid: func() error {
				_, err := ParseReference(validRemoteTag)
				return err
			},
			fault: func() error {
				_, err := ParseReference("alpine")
				return err
			},
			wantKind:  RefInvalidSyntax,
			wantValue: "alpine",
		},
		{
			name: "ParseReference_dockerhub_missing_library",
			valid: func() error {
				_, err := ParseReference("Docker.IO/team/app:v1")
				return err
			},
			fault: func() error {
				_, err := ParseReference("Docker.IO/alpine:v1")
				return err
			},
			wantKind:  RefInvalidSyntax,
			wantValue: "Docker.IO/alpine:v1",
		},
		{
			name: "ParseReference_invalid_digest_part",
			valid: func() error {
				_, err := ParseReference(validRemoteDig)
				return err
			},
			fault: func() error {
				_, err := ParseReference("ghcr.io/org/app@sha256:bad")
				return err
			},
			wantKind:  RefInvalidDigest,
			wantValue: "ghcr.io/org/app@sha256:bad",
			wantDig:   true,
		},
		{
			name: "ParseReference_empty_base_before_at",
			valid: func() error {
				_, err := ParseReference(validRemoteDig)
				return err
			},
			fault: func() error {
				_, err := ParseReference("@sha256:bad")
				return err
			},
			wantKind:  RefInvalidSyntax,
			wantValue: "@sha256:bad",
		},
		{
			name: "ParseReference_multiple_at_separators",
			valid: func() error {
				_, err := ParseReference(validRemoteDig)
				return err
			},
			fault: func() error {
				_, err := ParseReference("ghcr.io/org/app@sha256:bad@extra")
				return err
			},
			wantKind:  RefInvalidSyntax,
			wantValue: "ghcr.io/org/app@sha256:bad@extra",
		},
		{
			name: "ParseReference_bad_repo_with_valid_digest",
			valid: func() error {
				_, err := ParseReference(validRemoteDig)
				return err
			},
			fault: func() error {
				_, err := ParseReference("ghcr.io/BAD$$REPO@sha256:" + validHex)
				return err
			},
			wantKind:  RefInvalidSyntax,
			wantValue: "ghcr.io/BAD$$REPO@sha256:" + validHex,
		},
		{
			name: "ParseReference_local_invalid_authority",
			valid: func() error {
				_, err := ParseReference(validLocalDig)
				return err
			},
			fault: func() error {
				_, err := ParseReference("ocifs.local:5000/commits@sha256:" + validHex)
				return err
			},
			wantKind:  RefLocalInvalidAuthority,
			wantValue: "ocifs.local:5000/commits@sha256:" + validHex,
			wantLocal: true,
		},
		{
			name: "ParseReference_local_tag_unsupported",
			valid: func() error {
				_, err := ParseReference("OCIFS.LOCAL/commits@sha256:" + validHex)
				return err
			},
			fault: func() error {
				_, err := ParseReference("ocifs.local/commits:v1")
				return err
			},
			wantKind:  RefLocalTagUnsupported,
			wantValue: "ocifs.local/commits:v1",
			wantLocal: true,
		},
		{
			name: "ParseRemoteReference_syntax",
			valid: func() error {
				_, err := ParseRemoteReference(validRemoteDig)
				return err
			},
			fault: func() error {
				_, err := ParseRemoteReference("ghcr.io/org/app")
				return err
			},
			wantKind:  RefInvalidSyntax,
			wantValue: "ghcr.io/org/app",
		},
		{
			name: "ParseRemoteReference_invalid_digest_part",
			valid: func() error {
				_, err := ParseRemoteReference(validRemoteDig)
				return err
			},
			fault: func() error {
				_, err := ParseRemoteReference("INDEX.DOCKER.IO/library/alpine@sha256:bad")
				return err
			},
			wantKind:  RefInvalidDigest,
			wantValue: "INDEX.DOCKER.IO/library/alpine@sha256:bad",
			wantDig:   true,
		},
		{
			name: "ParseRemoteReference_local_reserved",
			valid: func() error {
				_, err := ParseRemoteReference(validRemoteDig)
				return err
			},
			fault: func() error {
				_, err := ParseRemoteReference(validLocalDig)
				return err
			},
			wantKind:  RefLocalReserved,
			wantValue: validLocalDig,
			wantLocal: true,
		},
		{
			name: "ParseStoreReference_syntax",
			valid: func() error {
				_, err := ParseStoreReference("Docker.IO/alpine")
				return err
			},
			fault: func() error {
				_, err := ParseStoreReference("Docker.IO/BAD$$REPO")
				return err
			},
			wantKind:  RefInvalidSyntax,
			wantValue: "Docker.IO/BAD$$REPO",
		},
		{
			name: "ParseStoreReference_invalid_digest_part",
			valid: func() error {
				_, err := ParseStoreReference("alpine@sha256:" + validHex)
				return err
			},
			fault: func() error {
				_, err := ParseStoreReference("alpine@sha256:bad")
				return err
			},
			wantKind:  RefInvalidDigest,
			wantValue: "alpine@sha256:bad",
			wantDig:   true,
		},
		{
			name: "ParseStoreReference_local_trailing_dot",
			valid: func() error {
				_, err := ParseStoreReference(validLocalDig)
				return err
			},
			fault: func() error {
				_, err := ParseStoreReference("ocifs.local./commits@sha256:" + validHex)
				return err
			},
			wantKind:  RefLocalInvalidAuthority,
			wantValue: "ocifs.local./commits@sha256:" + validHex,
			wantLocal: true,
		},
		{
			name: "ParseStoreReference_local_default_tag",
			valid: func() error {
				_, err := ParseStoreReference(validLocalDig)
				return err
			},
			fault: func() error {
				_, err := ParseStoreReference("OCIFS.LOCAL/commits")
				return err
			},
			wantKind:  RefLocalTagUnsupported,
			wantValue: "OCIFS.LOCAL/commits",
			wantLocal: true,
		},
		{
			name: "ParseTag_invalid_tag",
			valid: func() error {
				_, err := ParseTag(validRemoteTag)
				return err
			},
			fault: func() error {
				_, err := ParseTag(validRemoteDig)
				return err
			},
			wantKind:  RefInvalidTag,
			wantValue: validRemoteDig,
		},
		{
			name: "ParseTag_local_reserved",
			valid: func() error {
				_, err := ParseTag(validRemoteTag)
				return err
			},
			fault: func() error {
				_, err := ParseTag("ocifs.local/commits:v1")
				return err
			},
			wantKind:  RefLocalReserved,
			wantValue: "ocifs.local/commits:v1",
			wantLocal: true,
		},
		{
			name: "ParseDigestReference_missing_at",
			valid: func() error {
				_, err := ParseDigestReference(validRemoteDig)
				return err
			},
			fault: func() error {
				_, err := ParseDigestReference(validRemoteTag)
				return err
			},
			wantKind:  RefInvalidSyntax,
			wantValue: validRemoteTag,
		},
		{
			name: "ParseDigestReference_invalid_digest_part",
			valid: func() error {
				_, err := ParseDigestReference(validRemoteDig)
				return err
			},
			fault: func() error {
				_, err := ParseDigestReference("ghcr.io/org/app@sha256:bad")
				return err
			},
			wantKind:  RefInvalidDigest,
			wantValue: "ghcr.io/org/app@sha256:bad",
			wantDig:   true,
		},
		{
			name: "ParseDigestReference_local_invalid_authority",
			valid: func() error {
				_, err := ParseDigestReference(validLocalDig)
				return err
			},
			fault: func() error {
				_, err := ParseDigestReference("ocifs.local:5000/commits@sha256:" + validHex)
				return err
			},
			wantKind:  RefLocalInvalidAuthority,
			wantValue: "ocifs.local:5000/commits@sha256:" + validHex,
			wantLocal: true,
		},
		{
			name: "ParseRemoteDigestReference_missing_at",
			valid: func() error {
				_, err := ParseRemoteDigestReference(validRemoteDig)
				return err
			},
			fault: func() error {
				_, err := ParseRemoteDigestReference(validRemoteTag)
				return err
			},
			wantKind:  RefInvalidSyntax,
			wantValue: validRemoteTag,
		},
		{
			name: "ParseRemoteDigestReference_invalid_digest_part",
			valid: func() error {
				_, err := ParseRemoteDigestReference(validRemoteDig)
				return err
			},
			fault: func() error {
				_, err := ParseRemoteDigestReference("ghcr.io/org/app@sha256:bad")
				return err
			},
			wantKind:  RefInvalidDigest,
			wantValue: "ghcr.io/org/app@sha256:bad",
			wantDig:   true,
		},
		{
			name: "ParseRemoteDigestReference_local_reserved",
			valid: func() error {
				_, err := ParseRemoteDigestReference(validRemoteDig)
				return err
			},
			fault: func() error {
				_, err := ParseRemoteDigestReference(validLocalDig)
				return err
			},
			wantKind:  RefLocalReserved,
			wantValue: validLocalDig,
			wantLocal: true,
		},
		{
			name: "ParseRemoteDigestReference_local_port_reserved",
			valid: func() error {
				_, err := ParseRemoteDigestReference(validRemoteDig)
				return err
			},
			fault: func() error {
				_, err := ParseRemoteDigestReference("ocifs.local:5000/commits@sha256:" + validHex)
				return err
			},
			wantKind:  RefLocalReserved,
			wantValue: "ocifs.local:5000/commits@sha256:" + validHex,
			wantLocal: true,
		},
		{
			name: "ParseRemoteDigestReference_local_trailing_dot_reserved",
			valid: func() error {
				_, err := ParseRemoteDigestReference(validRemoteDig)
				return err
			},
			fault: func() error {
				_, err := ParseRemoteDigestReference("ocifs.local./commits@sha256:" + validHex)
				return err
			},
			wantKind:  RefLocalReserved,
			wantValue: "ocifs.local./commits@sha256:" + validHex,
			wantLocal: true,
		},
		{
			name: "ParseRepository_invalid_with_tag",
			valid: func() error {
				_, err := ParseRepository(validRepo)
				return err
			},
			fault: func() error {
				_, err := ParseRepository(validRemoteTag)
				return err
			},
			wantKind:  RefInvalidRepository,
			wantValue: validRemoteTag,
		},
		{
			name: "ParseRepository_local_reserved",
			valid: func() error {
				_, err := ParseRepository(validRepo)
				return err
			},
			fault: func() error {
				_, err := ParseRepository("ocifs.local/commits")
				return err
			},
			wantKind:  RefLocalReserved,
			wantValue: "ocifs.local/commits",
			wantLocal: true,
		},
		{
			name: "ToGGCRReference_zero_or_repo",
			valid: func() error {
				r, err := ParseReference(validRemoteTag)
				if err != nil {
					return err
				}
				_, err = ToGGCRReference(r)
				return err
			},
			fault: func() error {
				_, err := ToGGCRReference(Reference{})
				return err
			},
			wantKind:  RefInvalidSyntax,
			wantValue: "",
		},
		{
			name: "ParseCarrierGGCRRepository_empty",
			valid: func() error {
				_, err := ParseCarrierGGCRRepository("INDEX.DOCKER.IO/alpine")
				return err
			},
			fault: func() error {
				_, err := ParseCarrierGGCRRepository("   ")
				return err
			},
			wantKind:  RefInvalidRepository,
			wantValue: "   ",
		},
		{
			name: "ParseCarrierGGCRRepository_syntax",
			valid: func() error {
				_, err := ParseCarrierGGCRRepository(validRepo)
				return err
			},
			fault: func() error {
				_, err := ParseCarrierGGCRRepository("ghcr.io/BAD$$REPO:v1")
				return err
			},
			wantKind:  RefInvalidRepository,
			wantValue: "ghcr.io/BAD$$REPO:v1",
		},
		{
			name: "ParseCarrierGGCRRepository_local_reserved",
			valid: func() error {
				_, err := ParseCarrierGGCRRepository(validRemoteDig)
				return err
			},
			fault: func() error {
				_, err := ParseCarrierGGCRRepository("OCIFS.LOCAL/commits:v1")
				return err
			},
			wantKind:  RefLocalReserved,
			wantValue: "OCIFS.LOCAL/commits:v1",
			wantLocal: true,
		},
		{
			name: "CarrierSubjectDigest_invalid_digest",
			valid: func() error {
				if _, err := ParseRemoteGGCRReference(validRemoteTag); err != nil {
					return err
				}
				if _, err := ParseGGCRTag(validRemoteTag); err != nil {
					return err
				}
				if _, err := ParseRemoteGGCRDigest(validRemoteDig); err != nil {
					return err
				}
				repo, err := ParseGGCRRepository(validRepo)
				if err != nil {
					return err
				}
				wantDig := Digest{Algorithm: "sha256", Hex: validHex}
				got, err := CarrierSubjectDigest(repo, wantDig)
				if err != nil {
					return err
				}
				if got.DigestStr() != wantDig.String() || got.Context().String() != validRepo {
					return ErrInvalidReference
				}
				return nil
			},
			fault: func() error {
				repo, err := ParseGGCRRepository(validRepo)
				if err != nil {
					return err
				}
				_, err = CarrierSubjectDigest(repo, Digest{Algorithm: "sha256", Hex: "bad"})
				return err
			},
			wantKind:  RefInvalidDigest,
			wantValue: "sha256:bad",
			wantDig:   true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.valid(); err != nil {
				t.Fatalf("valid control failed: %v", err)
			}
			err := tc.fault()
			if err == nil {
				t.Fatal("fault control succeeded unexpectedly")
			}
			if !errors.Is(err, ErrInvalidReference) {
				t.Fatalf("errors.Is(ErrInvalidReference) = false for %v", err)
			}
			if errors.Is(err, ErrInvalidDigest) != tc.wantDig {
				t.Fatalf("errors.Is(ErrInvalidDigest) = %v, want %v", errors.Is(err, ErrInvalidDigest), tc.wantDig)
			}
			if errors.Is(err, ErrLocalNamespace) != tc.wantLocal {
				t.Fatalf("errors.Is(ErrLocalNamespace) = %v, want %v", errors.Is(err, ErrLocalNamespace), tc.wantLocal)
			}
			if errors.Is(err, ErrInvalidPlatform) || errors.Is(err, ErrPlatformMismatch) || errors.Is(err, ErrAuth) {
				t.Fatalf("ReferenceError matched unrelated sentinel: %v", err)
			}
			var re *ReferenceError
			if !errors.As(err, &re) {
				t.Fatalf("errors.As(*ReferenceError) = false for %T", err)
			}
			if re.Kind != tc.wantKind || re.Value != tc.wantValue {
				t.Fatalf("ReferenceError = {Kind:%v, Value:%q}, want {Kind:%v, Value:%q}", re.Kind, re.Value, tc.wantKind, tc.wantValue)
			}
			if errors.Unwrap(re) != nil {
				t.Fatalf("ReferenceError leaked third-party Unwrap cause: %v", errors.Unwrap(re))
			}
		})
	}
}

func TestPlatformErrorEmitterMatrix(t *testing.T) {
	sampleDig := Digest{Algorithm: "sha256", Hex: strings.Repeat("d", 64)}

	cases := []struct {
		name         string
		valid        func() error
		fault        func() error
		wantKind     PlatformErrorKind
		wantDigest   Digest
		wantReq      string
		wantAvail    []string
		wantInvalid  bool
		wantMismatch bool
	}{
		{
			name: "ParsePlatform_segment_count",
			valid: func() error {
				_, err := ParsePlatform("linux/amd64")
				return err
			},
			fault: func() error {
				_, err := ParsePlatform("linux")
				return err
			},
			wantKind:    PlatformInvalid,
			wantReq:     "linux",
			wantInvalid: true,
		},
		{
			name: "ParsePlatform_empty_variant",
			valid: func() error {
				_, err := ParsePlatform("linux/arm/v7")
				return err
			},
			fault: func() error {
				_, err := ParsePlatform("linux/arm/")
				return err
			},
			wantKind:    PlatformInvalid,
			wantReq:     "linux/arm/",
			wantInvalid: true,
		},
		{
			name: "ParsePlatform_invalid_token_chars",
			valid: func() error {
				_, err := ParsePlatform("linux/x86_64-v2")
				return err
			},
			fault: func() error {
				_, err := ParsePlatform("Linux/amd64")
				return err
			},
			wantKind:    PlatformInvalid,
			wantReq:     "Linux/amd64",
			wantInvalid: true,
		},
		{
			name: "Platform_MarshalText_zero",
			valid: func() error {
				_, err := (Platform{OS: "linux", Architecture: "amd64"}).MarshalText()
				return err
			},
			fault: func() error {
				_, err := (Platform{}).MarshalText()
				return err
			},
			wantKind:    PlatformInvalid,
			wantReq:     "",
			wantInvalid: true,
		},
		{
			name: "Platform_MarshalText_os_version",
			valid: func() error {
				_, err := (Platform{OS: "linux", Architecture: "amd64"}).MarshalText()
				return err
			},
			fault: func() error {
				_, err := (Platform{OS: "linux", Architecture: "amd64", OSVersion: "22.04"}).MarshalText()
				return err
			},
			wantKind:    PlatformInvalid,
			wantReq:     "linux/amd64:22.04",
			wantInvalid: true,
		},
		{
			name: "Platform_MarshalText_os_version_only",
			valid: func() error {
				_, err := (Platform{OS: "linux", Architecture: "arm", Variant: "v7"}).MarshalText()
				return err
			},
			fault: func() error {
				_, err := (Platform{OSVersion: "10.0"}).MarshalText()
				return err
			},
			wantKind:    PlatformInvalid,
			wantReq:     ":10.0",
			wantInvalid: true,
		},
		{
			name: "Platform_MarshalText_invalid",
			valid: func() error {
				_, err := (Platform{OS: "linux", Architecture: "amd64"}).MarshalText()
				return err
			},
			fault: func() error {
				_, err := (Platform{OS: "linux", Architecture: "BAD"}).MarshalText()
				return err
			},
			wantKind:    PlatformInvalid,
			wantReq:     "linux/BAD",
			wantInvalid: true,
		},
		{
			name: "Platform_UnmarshalText_nil_receiver",
			valid: func() error {
				var p Platform
				return p.UnmarshalText([]byte("linux/amd64"))
			},
			fault: func() error {
				var p *Platform
				return p.UnmarshalText([]byte("linux/amd64"))
			},
			wantKind:    PlatformInvalid,
			wantReq:     "linux/amd64",
			wantInvalid: true,
		},
		{
			name: "Platform_UnmarshalText_empty",
			valid: func() error {
				var p Platform
				return p.UnmarshalText([]byte("linux/amd64"))
			},
			fault: func() error {
				var p Platform
				return p.UnmarshalText(nil)
			},
			wantKind:    PlatformInvalid,
			wantReq:     "",
			wantInvalid: true,
		},
		{
			name: "Platform_UnmarshalText_invalid_payload",
			valid: func() error {
				var p Platform
				return p.UnmarshalText([]byte("linux/arm/v7"))
			},
			fault: func() error {
				var p Platform
				return p.UnmarshalText([]byte("a/b/c/d"))
			},
			wantKind:    PlatformInvalid,
			wantReq:     "a/b/c/d",
			wantInvalid: true,
		},
		{
			name:  "PlatformError_not_found",
			valid: func() error { return nil },
			fault: func() error {
				return &PlatformError{
					Kind:      PlatformNotFound,
					Digest:    sampleDig,
					Requested: "linux/riscv64",
					Available: []string{"linux/amd64", "linux/arm64"},
				}
			},
			wantKind:     PlatformNotFound,
			wantDigest:   sampleDig,
			wantReq:      "linux/riscv64",
			wantAvail:    []string{"linux/amd64", "linux/arm64"},
			wantMismatch: true,
		},
		{
			name:  "PlatformError_ambiguous",
			valid: func() error { return nil },
			fault: func() error {
				return &PlatformError{
					Kind:      PlatformAmbiguous,
					Digest:    sampleDig,
					Requested: "linux/arm",
					Available: []string{"linux/arm/v6", "linux/arm/v7"},
				}
			},
			wantKind:     PlatformAmbiguous,
			wantDigest:   sampleDig,
			wantReq:      "linux/arm",
			wantAvail:    []string{"linux/arm/v6", "linux/arm/v7"},
			wantMismatch: true,
		},
		{
			name:  "PlatformError_mismatch",
			valid: func() error { return nil },
			fault: func() error {
				return &PlatformError{
					Kind:      PlatformMismatch,
					Digest:    sampleDig,
					Requested: "linux/arm64",
					Available: []string{"linux/amd64"},
				}
			},
			wantKind:     PlatformMismatch,
			wantDigest:   sampleDig,
			wantReq:      "linux/arm64",
			wantAvail:    []string{"linux/amd64"},
			wantMismatch: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.valid(); err != nil {
				t.Fatalf("valid control failed: %v", err)
			}
			err := tc.fault()
			if err == nil {
				t.Fatal("fault control succeeded unexpectedly")
			}
			if errors.Is(err, ErrInvalidPlatform) != tc.wantInvalid {
				t.Fatalf("errors.Is(ErrInvalidPlatform) = %v, want %v", errors.Is(err, ErrInvalidPlatform), tc.wantInvalid)
			}
			if errors.Is(err, ErrPlatformMismatch) != tc.wantMismatch {
				t.Fatalf("errors.Is(ErrPlatformMismatch) = %v, want %v", errors.Is(err, ErrPlatformMismatch), tc.wantMismatch)
			}
			if errors.Is(err, ErrInvalidReference) || errors.Is(err, ErrInvalidDigest) || errors.Is(err, ErrLocalNamespace) || errors.Is(err, ErrAuth) {
				t.Fatalf("PlatformError matched unrelated sentinel: %v", err)
			}
			var pe *PlatformError
			if !errors.As(err, &pe) {
				t.Fatalf("errors.As(*PlatformError) = false for %T", err)
			}
			if pe.Kind != tc.wantKind || pe.Digest != tc.wantDigest || pe.Requested != tc.wantReq || !slices.Equal(pe.Available, tc.wantAvail) {
				t.Fatalf("PlatformError = %+v, want Kind=%v Digest=%v Req=%q Avail=%v", pe, tc.wantKind, tc.wantDigest, tc.wantReq, tc.wantAvail)
			}
		})
	}
}

func TestErrorFormatting(t *testing.T) {
	if got := ErrAuth.Error(); got != "ocifs: authentication configuration failure" {
		t.Fatalf("ErrAuth.Error() = %q", got)
	}

	var nilRefErr *ReferenceError
	if nilRefErr.Error() != string(ErrInvalidReference) || nilRefErr.Is(ErrInvalidReference) {
		t.Fatalf("nil ReferenceError behavior wrong: %q / %v", nilRefErr.Error(), nilRefErr.Is(ErrInvalidReference))
	}

	refFormatting := []struct {
		err  *ReferenceError
		kind string
		want string
	}{
		{
			err:  NewReferenceError(RefInvalidSyntax, "bad ref", "missing tag"),
			kind: "invalid_syntax",
			want: `ocifs: invalid reference "bad ref": missing tag`,
		},
		{
			err:  NewReferenceError(RefInvalidDigest, "sha256:zz", ""),
			kind: "invalid_digest",
			want: `ocifs: invalid digest "sha256:zz"`,
		},
		{
			err:  NewReferenceError(RefInvalidTag, "r.io/a:", ""),
			kind: "invalid_tag",
			want: `ocifs: invalid tag reference "r.io/a:"`,
		},
		{
			err:  NewReferenceError(RefInvalidRepository, "", "empty"),
			kind: "invalid_repository",
			want: `ocifs: invalid repository "": empty`,
		},
		{
			err:  NewReferenceError(RefLocalReserved, "ocifs.local/a:v1", ""),
			kind: "local_reserved",
			want: `ocifs: reference "ocifs.local/a:v1" uses reserved local namespace ocifs.local`,
		},
		{
			err:  NewReferenceError(RefLocalInvalidAuthority, "ocifs.local:5000/a@sha256:00", ""),
			kind: "local_invalid_authority",
			want: `ocifs: reference "ocifs.local:5000/a@sha256:00" uses invalid ocifs.local authority`,
		},
		{
			err:  NewReferenceError(RefLocalTagUnsupported, "ocifs.local/a:latest", ""),
			kind: "local_tag_unsupported",
			want: `ocifs: reference "ocifs.local/a:latest" uses tag form in digest-only ocifs.local namespace`,
		},
		{
			err:  NewReferenceError(ReferenceErrorKind(99), "x", ""),
			kind: "reference_error_kind(99)",
			want: `ocifs: invalid reference (reference_error_kind(99)) "x"`,
		},
	}
	for _, tc := range refFormatting {
		if got := tc.err.Kind.String(); got != tc.kind {
			t.Fatalf("Kind.String() = %q, want %q", got, tc.kind)
		}
		if got := tc.err.Error(); got != tc.want {
			t.Fatalf("ReferenceError.Error() = %q, want %q", got, tc.want)
		}
	}

	var nilPlatErr *PlatformError
	if nilPlatErr.Error() != string(ErrInvalidPlatform) || nilPlatErr.Is(ErrInvalidPlatform) {
		t.Fatalf("nil PlatformError behavior wrong: %q / %v", nilPlatErr.Error(), nilPlatErr.Is(ErrInvalidPlatform))
	}

	dig := Digest{Algorithm: "sha256", Hex: strings.Repeat("1", 64)}
	platFormatting := []struct {
		err  *PlatformError
		kind string
		want string
	}{
		{
			err:  &PlatformError{Kind: PlatformInvalid, Digest: dig, Requested: "BAD", Available: []string{"linux/amd64"}},
			kind: "invalid",
			want: `ocifs: invalid platform "BAD" for ` + dig.String() + ` (available: linux/amd64)`,
		},
		{
			err:  &PlatformError{Kind: PlatformNotFound, Requested: "plan9/amd64"},
			kind: "not_found",
			want: `ocifs: no manifest for platform "plan9/amd64" (available: none)`,
		},
		{
			err:  &PlatformError{Kind: PlatformNotFound, Digest: dig, Requested: "plan9/amd64", Available: []string{"linux/amd64", "linux/arm64"}},
			kind: "not_found",
			want: `ocifs: no manifest for platform "plan9/amd64" in ` + dig.String() + ` (available: linux/amd64, linux/arm64)`,
		},
		{
			err:  &PlatformError{Kind: PlatformAmbiguous, Digest: dig, Requested: "linux/arm", Available: []string{"linux/arm/v6", "linux/arm/v7"}},
			kind: "ambiguous",
			want: `ocifs: ambiguous platform "linux/arm" in ` + dig.String() + `: matches linux/arm/v6, linux/arm/v7`,
		},
		{
			err:  &PlatformError{Kind: PlatformMismatch, Digest: dig, Requested: "linux/arm64", Available: []string{"linux/amd64"}},
			kind: "mismatch",
			want: `ocifs: platform mismatch for "linux/arm64" on ` + dig.String() + ` (have linux/amd64)`,
		},
		{
			err:  &PlatformError{Kind: PlatformErrorKind(88), Digest: dig, Requested: "x/y", Available: []string{"a/b"}},
			kind: "platform_error_kind(88)",
			want: `ocifs: platform error (platform_error_kind(88)) for "x/y" on ` + dig.String() + ` (a/b)`,
		},
	}
	for _, tc := range platFormatting {
		if got := tc.err.Kind.String(); got != tc.kind {
			t.Fatalf("Kind.String() = %q, want %q", got, tc.kind)
		}
		if got := tc.err.Error(); got != tc.want {
			t.Fatalf("PlatformError.Error() = %q, want %q", got, tc.want)
		}
	}
}
