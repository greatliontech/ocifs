package export

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	v1 "github.com/google/go-containerregistry/pkg/v1"

	"github.com/greatliontech/ocifs/internal/layer"
)

func TestVerifyPortableDetectsAllTamperingClasses(t *testing.T) {
	tmp := t.TempDir()
	casDir := filepath.Join(tmp, "cas")
	if err := os.MkdirAll(casDir, 0o755); err != nil {
		t.Fatal(err)
	}
	payload := []byte("verified-payload")
	sum := sha256.Sum256(payload)
	dig := v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(sum[:])}
	if err := os.WriteFile(filepath.Join(casDir, dig.Hex), payload, 0o644); err != nil {
		t.Fatal(err)
	}
	blobs := func(h v1.Hash) string { return filepath.Join(casDir, h.Hex) }

	entries := layer.Layer{
		{Header: tar.Header{Name: "bin", Typeflag: tar.TypeDir, Mode: 0o755}},
		{Header: tar.Header{Name: "bin/tool", Typeflag: tar.TypeReg, Mode: 0o755, Size: int64(len(payload))}, Digest: dig},
	}
	if runtime.GOOS != "windows" {
		entries = append(entries, layer.Entry{
			Header: tar.Header{Name: "bin/current", Typeflag: tar.TypeSymlink, Linkname: "tool", Mode: 0o777},
		})
	}
	view, err := layer.Unify([]layer.Layer{entries})
	if err != nil {
		t.Fatal(err)
	}

	outDir := filepath.Join(tmp, "export")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(outDir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	if err := Materialize(context.Background(), root, view, blobs); err != nil {
		t.Fatal(err)
	}
	if err := Verify(context.Background(), root, view); err != nil {
		t.Fatalf("clean export failed Verify: %v", err)
	}

	// 1. Same-size content corruption.
	toolPath := filepath.Join(outDir, "bin", "tool")
	corrupt := append([]byte(nil), payload...)
	corrupt[0] ^= 0x01
	if err := os.WriteFile(toolPath, corrupt, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := Verify(context.Background(), root, view); !errors.Is(err, ErrDirtyExport) {
		t.Fatalf("same-size byte flip = %v, want ErrDirtyExport", err)
	}
	if err := os.WriteFile(toolPath, payload, 0o755); err != nil {
		t.Fatal(err)
	}

	// 2. Permission tampering on Unix.
	if runtime.GOOS != "windows" {
		if err := os.Chmod(toolPath, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := Verify(context.Background(), root, view); !errors.Is(err, ErrDirtyExport) {
			t.Fatalf("chmod drift = %v, want ErrDirtyExport", err)
		}
		if err := os.Chmod(toolPath, 0o755); err != nil {
			t.Fatal(err)
		}

		// 3. Symlink target and (on Darwin) symlink mode tampering on Unix.
		symPath := filepath.Join(outDir, "bin", "current")
		if err := os.Remove(symPath); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("wrong", symPath); err != nil {
			t.Fatal(err)
		}
		if err := lchmod(root, "bin/current", 0o777); err != nil {
			t.Fatal(err)
		}
		if err := Verify(context.Background(), root, view); !errors.Is(err, ErrDirtyExport) || !strings.Contains(err.Error(), "target") {
			t.Fatalf("symlink target drift = %v, want ErrDirtyExport on target", err)
		}
		_ = os.Remove(symPath)
		if err := os.Symlink("tool", symPath); err != nil {
			t.Fatal(err)
		}
		if runtime.GOOS == "darwin" {
			if err := lchmod(root, "bin/current", 0o700); err != nil {
				t.Fatal(err)
			}
			if err := Verify(context.Background(), root, view); !errors.Is(err, ErrDirtyExport) || !strings.Contains(err.Error(), "mode") {
				t.Fatalf("darwin symlink mode drift = %v, want ErrDirtyExport on mode", err)
			}
		}
		if err := lchmod(root, "bin/current", 0o777); err != nil {
			t.Fatal(err)
		}
		if err := Verify(context.Background(), root, view); err != nil {
			t.Fatalf("restored tree failed Verify: %v", err)
		}
	}

	// 4. Missing entry.
	if err := os.Remove(toolPath); err != nil {
		t.Fatal(err)
	}
	if err := Verify(context.Background(), root, view); !errors.Is(err, ErrDirtyExport) || !strings.Contains(err.Error(), "missing entry") {
		t.Fatalf("missing entry = %v, want ErrDirtyExport on missing entry", err)
	}
	if err := os.WriteFile(toolPath, payload, 0o755); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(toolPath, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := Verify(context.Background(), root, view); err != nil {
		t.Fatalf("restored tree after missing-entry check failed Verify: %v", err)
	}

	// 5. Missing/zero or non-sha256 digest in view must fail closed on the digest guard itself.
	for _, badDigest := range []v1.Hash{
		{},
		{Algorithm: "blake2b", Hex: dig.Hex},
	} {
		badEntries := layer.Layer{
			{Header: tar.Header{Name: "bin", Typeflag: tar.TypeDir, Mode: 0o755}},
			{Header: tar.Header{Name: "bin/tool", Typeflag: tar.TypeReg, Mode: 0o755, Size: int64(len(payload))}, Digest: badDigest},
		}
		if runtime.GOOS != "windows" {
			badEntries = append(badEntries, layer.Entry{
				Header: tar.Header{Name: "bin/current", Typeflag: tar.TypeSymlink, Linkname: "tool", Mode: 0o777},
			})
		}
		badView, err := layer.Unify([]layer.Layer{badEntries})
		if err != nil {
			t.Fatal(err)
		}
		err = Verify(context.Background(), root, badView)
		if !errors.Is(err, ErrDirtyExport) || !strings.Contains(err.Error(), "missing or unsupported sha256 digest") {
			t.Fatalf("bad digest %q Verify = %v, want ErrDirtyExport with unsupported-digest message", badDigest, err)
		}
	}
}

func TestVerifyHandlesRestrictiveModesAndSinglePassIntegrity(t *testing.T) {
	scratch := t.TempDir()
	t.Cleanup(func() {
		// Restore traversable modes so t.TempDir cleanup succeeds unprivileged.
		_ = os.Chmod(filepath.Join(scratch, "out"), 0o700)
		_ = os.Chmod(filepath.Join(scratch, "out", "!dir"), 0o700)
		_ = os.Chmod(filepath.Join(scratch, "out", "rodir"), 0o700)
		_ = os.Chmod(filepath.Join(scratch, "out", "vault"), 0o700)
		_ = os.Chmod(filepath.Join(scratch, "out", "vault", "secret"), 0o600)
		_ = os.Chmod(filepath.Join(scratch, "out", "etc", "shadow"), 0o600)
		_ = os.Chmod(filepath.Join(scratch, "zero-root"), 0o700)
		_ = os.Chmod(filepath.Join(scratch, "zero-root", "!dir"), 0o700)
	})
	shadow := []byte("root:*:0:0:99999:7:::\n")
	sum := sha256.Sum256(shadow)
	dig := v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(sum[:])}

	blobs := filepath.Join(scratch, "blobs")
	if err := os.MkdirAll(blobs, 0o755); err != nil {
		t.Fatal(err)
	}
	blobFile := filepath.Join(blobs, dig.Hex)
	if err := os.WriteFile(blobFile, shadow, 0o644); err != nil {
		t.Fatal(err)
	}
	blobPath := func(h v1.Hash) string { return filepath.Join(blobs, h.Hex) }

	view, err := layer.Unify([]layer.Layer{{
		{Header: tar.Header{Name: "etc", Typeflag: tar.TypeDir, Mode: 0o755}},
		{Header: tar.Header{Name: "etc/shadow", Typeflag: tar.TypeReg, Mode: 0o000, Size: int64(len(shadow))}, Digest: dig},
		{Header: tar.Header{Name: "rodir", Typeflag: tar.TypeDir, Mode: 0o400}},
		{Header: tar.Header{Name: "rodir/inside", Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(shadow))}, Digest: dig},
		{Header: tar.Header{Name: "vault", Typeflag: tar.TypeDir, Mode: 0o111}},
		{Header: tar.Header{Name: "vault/secret", Typeflag: tar.TypeReg, Mode: 0o000, Size: int64(len(shadow))}, Digest: dig},
	}})
	if err != nil {
		t.Fatal(err)
	}

	outDir := filepath.Join(scratch, "out")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(outDir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	if err := MaterializeVerified(context.Background(), root, view, blobPath); err != nil {
		t.Fatalf("MaterializeVerified: %v", err)
	}
	if err := Verify(context.Background(), root, view); err != nil {
		t.Fatalf("Verify on 0000/0111/0400 tree failed: %v", err)
	}
	if runtime.GOOS != "windows" {
		// Exact restrictive modes must be restored after Verify.
		if fi, err := root.Lstat("etc/shadow"); err != nil || fi.Mode().Perm() != 0o000 {
			t.Fatalf("etc/shadow mode after Verify = %v, %v, want 0000", fi, err)
		}
		if fi, err := root.Lstat("rodir"); err != nil || fi.Mode().Perm() != 0o400 {
			t.Fatalf("rodir mode after Verify = %v, %v, want 0400", fi, err)
		}
		if fi, err := root.Lstat("vault"); err != nil || fi.Mode().Perm() != 0o111 {
			t.Fatalf("vault mode after Verify = %v, %v, want 0111", fi, err)
		}
		if os.Geteuid() != 0 {
			if err := VerifyReadOnly(context.Background(), root, view); !errors.Is(err, ErrDirtyExport) {
				t.Fatalf("VerifyReadOnly on 0000/0111/0400 tree = %v, want ErrDirtyExport", err)
			}
		}

		// Restrictive root "." (0000) with a directory "!dir" sorting before "."
		// must materialize cleanly (applying "." strictly last) and pass
		// VerifyWithRootMode after temporary root lift.
		zeroView, err := layer.Unify([]layer.Layer{{
			{Header: tar.Header{Name: ".", Typeflag: tar.TypeDir, Mode: 0o000}},
			{Header: tar.Header{Name: "!dir", Typeflag: tar.TypeDir, Mode: 0o750}},
			{Header: tar.Header{Name: "!dir/f", Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(shadow))}, Digest: dig},
		}})
		if err != nil {
			t.Fatal(err)
		}
		zeroDir := filepath.Join(scratch, "zero-root")
		if err := os.MkdirAll(zeroDir, 0o755); err != nil {
			t.Fatal(err)
		}
		zRoot, err := os.OpenRoot(zeroDir)
		if err != nil {
			t.Fatal(err)
		}
		if err := MaterializeVerified(context.Background(), zRoot, zeroView, blobPath); err != nil {
			zRoot.Close()
			t.Fatalf("MaterializeVerified(0000 root + !dir): %v", err)
		}
		zRoot.Close()
		fi, err := os.Lstat(zeroDir)
		if err != nil || fi.Mode().Perm() != 0o000 {
			t.Fatalf("zero-root mode = %v (%v), want 0000", fi, err)
		}
		if err := os.Chmod(zeroDir, 0o500); err != nil {
			t.Fatal(err)
		}
		zRoot2, err := os.OpenRoot(zeroDir)
		if err != nil {
			t.Fatal(err)
		}
		if err := VerifyWithRootMode(context.Background(), zRoot2, zeroView, 0o000); err != nil {
			zRoot2.Close()
			t.Fatalf("VerifyWithRootMode(0000 root): %v", err)
		}
		zRoot2.Close()
		if err := os.Chmod(zeroDir, 0o000); err != nil {
			t.Fatal(err)
		}
	}

	// Single-pass MaterializeVerified must detect corrupted CAS bytes.
	if err := os.WriteFile(blobFile, []byte("corrupted-shadow-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	badOut := filepath.Join(scratch, "bad-out")
	if err := os.MkdirAll(badOut, 0o755); err != nil {
		t.Fatal(err)
	}
	badRoot, err := os.OpenRoot(badOut)
	if err != nil {
		t.Fatal(err)
	}
	defer badRoot.Close()
	err = MaterializeVerified(context.Background(), badRoot, view, blobPath)
	var ie *IntegrityError
	if !errors.Is(err, ErrIntegrity) || !errors.As(err, &ie) || ie.Digest != dig {
		t.Fatalf("MaterializeVerified(corrupt CAS) = %v, want *IntegrityError for %s", err, dig)
	}
}
