package export

import (
	"archive/tar"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/greatliontech/ocifs/internal/layer"
	"github.com/greatliontech/ocifs/internal/oci"
)

func TestVerifyPortableDetectsAllTamperingClasses(t *testing.T) {
	tmp := t.TempDir()
	casDir := filepath.Join(tmp, "cas")
	if err := os.MkdirAll(casDir, 0o755); err != nil {
		t.Fatal(err)
	}
	payload := []byte("verified-payload")
	dig := oci.SHA256Bytes(payload)
	if err := os.WriteFile(filepath.Join(casDir, dig.Hex), payload, 0o644); err != nil {
		t.Fatal(err)
	}
	blobs := func(h oci.Digest) string { return filepath.Join(casDir, h.Hex) }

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
		var de *DirtyExportError
		if err := Verify(context.Background(), root, view); !errors.Is(err, ErrDirtyExport) || !errors.As(err, &de) || de.Kind != DirtySymlinkTarget || de.Path != "bin/current" {
			t.Fatalf("symlink target drift = %v, want DirtySymlinkTarget on bin/current", err)
		}
		_ = os.Remove(symPath)
		if err := os.Symlink("tool", symPath); err != nil {
			t.Fatal(err)
		}
		if runtime.GOOS == "darwin" {
			if err := lchmod(root, "bin/current", 0o700); err != nil {
				t.Fatal(err)
			}
			de = nil
			if err := Verify(context.Background(), root, view); !errors.Is(err, ErrDirtyExport) || !errors.As(err, &de) || de.Kind != DirtyModeMismatch || de.Path != "bin/current" {
				t.Fatalf("darwin symlink mode drift = %v, want DirtyModeMismatch on bin/current", err)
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
	var missingDE *DirtyExportError
	if err := Verify(context.Background(), root, view); !errors.Is(err, ErrDirtyExport) || !errors.As(err, &missingDE) || missingDE.Kind != DirtyMissingEntry || missingDE.Path != "bin/tool" {
		t.Fatalf("missing entry = %v, want DirtyMissingEntry on bin/tool", err)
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
	for _, badDigest := range []oci.Digest{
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
		var badDE *DirtyExportError
		if !errors.Is(err, ErrDirtyExport) || !errors.As(err, &badDE) || badDE.Kind != DirtyInvalidDigest || badDE.Path != "bin/tool" {
			t.Fatalf("bad digest %q Verify = %v, want DirtyInvalidDigest on bin/tool", badDigest, err)
		}
	}

	// 6. Unexpected extra file on disk -> DirtyUnexpectedEntry.
	roguePath := filepath.Join(outDir, "bin", "rogue")
	if err := os.WriteFile(roguePath, []byte("extra"), 0o644); err != nil {
		t.Fatal(err)
	}
	var extraDE *DirtyExportError
	if err := Verify(context.Background(), root, view); !errors.Is(err, ErrDirtyExport) || !errors.As(err, &extraDE) || extraDE.Kind != DirtyUnexpectedEntry || extraDE.Path != "bin/rogue" {
		t.Fatalf("unexpected file Verify = %v, want DirtyUnexpectedEntry on bin/rogue", err)
	}
	if err := os.Remove(roguePath); err != nil {
		t.Fatal(err)
	}

	// 7. Regular-file size mismatch -> DirtySizeMismatch, and same-size content flip -> DirtyDigestMismatch.
	if err := os.WriteFile(toolPath, []byte("short"), 0o755); err != nil {
		t.Fatal(err)
	}
	var sizeDE *DirtyExportError
	if err := Verify(context.Background(), root, view); !errors.Is(err, ErrDirtyExport) || !errors.As(err, &sizeDE) || sizeDE.Kind != DirtySizeMismatch || sizeDE.Path != "bin/tool" {
		t.Fatalf("size drift Verify = %v, want DirtySizeMismatch on bin/tool", err)
	}
	if err := os.WriteFile(toolPath, corrupt, 0o755); err != nil {
		t.Fatal(err)
	}
	var digDE *DirtyExportError
	if err := Verify(context.Background(), root, view); !errors.Is(err, ErrDirtyExport) || !errors.As(err, &digDE) || digDE.Kind != DirtyDigestMismatch || digDE.Path != "bin/tool" {
		t.Fatalf("digest drift Verify = %v, want DirtyDigestMismatch on bin/tool", err)
	}
	if err := os.WriteFile(toolPath, payload, 0o755); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(toolPath, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	// 8. Kind mismatches and root/directory/FIFO mode mismatches.
	// Regular file replaced by directory -> DirtyKindMismatch.
	if err := os.Remove(toolPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(toolPath, 0o755); err != nil {
		t.Fatal(err)
	}
	var kindDE *DirtyExportError
	if err := Verify(context.Background(), root, view); !errors.Is(err, ErrDirtyExport) || !errors.As(err, &kindDE) || kindDE.Kind != DirtyKindMismatch || kindDE.Path != "bin/tool" {
		t.Fatalf("file->dir Verify = %v, want DirtyKindMismatch on bin/tool", err)
	}
	if err := os.Remove(toolPath); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(toolPath, payload, 0o755); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(toolPath, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	if runtime.GOOS != "windows" {
		// Root "." mode mismatch via VerifyWithRootMode -> DirtyModeMismatch(Path == ".").
		rootModeView, err := layer.Unify([]layer.Layer{append(layer.Layer{
			{Header: tar.Header{Name: ".", Typeflag: tar.TypeDir, Mode: 0o700}},
		}, entries...)})
		if err != nil {
			t.Fatal(err)
		}
		var rootModeDE *DirtyExportError
		if err := VerifyWithRootMode(context.Background(), root, rootModeView, 0o755); !errors.Is(err, ErrDirtyExport) || !errors.As(err, &rootModeDE) || rootModeDE.Kind != DirtyModeMismatch || rootModeDE.Path != "." {
			t.Fatalf("root mode drift VerifyWithRootMode = %v, want DirtyModeMismatch on .", err)
		}

		// Directory mode mismatch -> DirtyModeMismatch(Path == "bin").
		binDir := filepath.Join(outDir, "bin")
		if err := os.Chmod(binDir, 0o700); err != nil {
			t.Fatal(err)
		}
		var dirModeDE *DirtyExportError
		if err := Verify(context.Background(), root, view); !errors.Is(err, ErrDirtyExport) || !errors.As(err, &dirModeDE) || dirModeDE.Kind != DirtyModeMismatch || dirModeDE.Path != "bin" {
			t.Fatalf("dir mode drift Verify = %v, want DirtyModeMismatch on bin", err)
		}
		if err := os.Chmod(binDir, 0o755); err != nil {
			t.Fatal(err)
		}

		// Symlink replaced by regular file -> DirtyKindMismatch(Path == "bin/current").
		symPath := filepath.Join(outDir, "bin", "current")
		if err := os.Remove(symPath); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(symPath, []byte("not-a-symlink"), 0o644); err != nil {
			t.Fatal(err)
		}
		kindDE = nil
		if err := Verify(context.Background(), root, view); !errors.Is(err, ErrDirtyExport) || !errors.As(err, &kindDE) || kindDE.Kind != DirtyKindMismatch || kindDE.Path != "bin/current" {
			t.Fatalf("symlink->file Verify = %v, want DirtyKindMismatch on bin/current", err)
		}
		if err := os.Remove(symPath); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("tool", symPath); err != nil {
			t.Fatal(err)
		}
		if err := lchmod(root, "bin/current", 0o777); err != nil {
			t.Fatal(err)
		}

		// FIFO replaced by regular file -> DirtyKindMismatch, and FIFO mode mismatch -> DirtyModeMismatch.
		fifoOutDir := filepath.Join(tmp, "fifo-export")
		if err := os.MkdirAll(fifoOutDir, 0o755); err != nil {
			t.Fatal(err)
		}
		fifoRoot, err := os.OpenRoot(fifoOutDir)
		if err != nil {
			t.Fatal(err)
		}
		defer fifoRoot.Close()
		fifoView, err := layer.Unify([]layer.Layer{{
			{Header: tar.Header{Name: "run", Typeflag: tar.TypeDir, Mode: 0o755}},
			{Header: tar.Header{Name: "run/pipe", Typeflag: tar.TypeFifo, Mode: 0o640}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		if err := Materialize(context.Background(), fifoRoot, fifoView, blobs); err != nil {
			t.Fatal(err)
		}
		if err := Verify(context.Background(), fifoRoot, fifoView); err != nil {
			t.Fatalf("clean FIFO Verify: %v", err)
		}
		pipePath := filepath.Join(fifoOutDir, "run", "pipe")
		if err := os.Chmod(pipePath, 0o600); err != nil {
			t.Fatal(err)
		}
		var fifoModeDE *DirtyExportError
		if err := Verify(context.Background(), fifoRoot, fifoView); !errors.Is(err, ErrDirtyExport) || !errors.As(err, &fifoModeDE) || fifoModeDE.Kind != DirtyModeMismatch || fifoModeDE.Path != "run/pipe" {
			t.Fatalf("FIFO mode drift Verify = %v, want DirtyModeMismatch on run/pipe", err)
		}
		if err := os.Remove(pipePath); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(pipePath, []byte("not-a-fifo"), 0o640); err != nil {
			t.Fatal(err)
		}
		var fifoKindDE *DirtyExportError
		if err := Verify(context.Background(), fifoRoot, fifoView); !errors.Is(err, ErrDirtyExport) || !errors.As(err, &fifoKindDE) || fifoKindDE.Kind != DirtyKindMismatch || fifoKindDE.Path != "run/pipe" {
			t.Fatalf("FIFO->file Verify = %v, want DirtyKindMismatch on run/pipe", err)
		}
	}

	// Directory replaced by regular file -> DirtyKindMismatch(Path == "bin").
	dirOnlyOut := filepath.Join(tmp, "dir-kind-export")
	if err := os.MkdirAll(dirOnlyOut, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dirOnlyOut, "bin"), []byte("not-a-dir"), 0o644); err != nil {
		t.Fatal(err)
	}
	dirOnlyRoot, err := os.OpenRoot(dirOnlyOut)
	if err != nil {
		t.Fatal(err)
	}
	defer dirOnlyRoot.Close()
	dirOnlyView, err := layer.Unify([]layer.Layer{{
		{Header: tar.Header{Name: "bin", Typeflag: tar.TypeDir, Mode: 0o755}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	kindDE = nil
	if err := Verify(context.Background(), dirOnlyRoot, dirOnlyView); !errors.Is(err, ErrDirtyExport) || !errors.As(err, &kindDE) || kindDE.Kind != DirtyKindMismatch || kindDE.Path != "bin" {
		t.Fatalf("dir->file Verify = %v, want DirtyKindMismatch on bin", err)
	}

	// 9. Unsupported tar Typeflag in view passed to Verify -> DirtyUnsupportedType.
	unsupportedTypeView, err := layer.Unify([]layer.Layer{{
		{Header: tar.Header{Name: "bin", Typeflag: 'S', Mode: 0o644}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	var unsupDE *DirtyExportError
	if err := Verify(context.Background(), dirOnlyRoot, unsupportedTypeView); !errors.Is(err, ErrDirtyExport) || !errors.As(err, &unsupDE) || unsupDE.Kind != DirtyUnsupportedType || unsupDE.Path != "bin" {
		t.Fatalf("unsupported type Verify = %v, want DirtyUnsupportedType on bin", err)
	}

	// 10. Closed *os.Root passed to Verify -> DirtyIO on Path == ".".
	closedDir := filepath.Join(tmp, "closed-root")
	if err := os.MkdirAll(closedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	closedRoot, err := os.OpenRoot(closedDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := closedRoot.Close(); err != nil {
		t.Fatal(err)
	}
	var ioDE *DirtyExportError
	if err := Verify(context.Background(), closedRoot, dirOnlyView); !errors.Is(err, ErrDirtyExport) || !errors.As(err, &ioDE) || ioDE.Kind != DirtyIO || ioDE.Path != "." {
		t.Fatalf("closed root Verify = %v, want DirtyIO on .", err)
	}

	// 11. Pre-canceled context passed to Verify -> context.Canceled.
	preCtx, preCancel := context.WithCancel(context.Background())
	preCancel()
	if err := Verify(preCtx, root, view); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled Verify = %v, want context.Canceled", err)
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
	dig := oci.SHA256Bytes(shadow)

	blobs := filepath.Join(scratch, "blobs")
	if err := os.MkdirAll(blobs, 0o755); err != nil {
		t.Fatal(err)
	}
	blobFile := filepath.Join(blobs, dig.Hex)
	if err := os.WriteFile(blobFile, shadow, 0o644); err != nil {
		t.Fatal(err)
	}
	blobPath := func(h oci.Digest) string { return filepath.Join(blobs, h.Hex) }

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
			// Exercise each isolated VerifyReadOnly permission refusal directly:
			// 1. 0400 directory lets Open succeed, then fails ReadDir or child Lstat with DirtyIO.
			roDirView, err := layer.Unify([]layer.Layer{{
				{Header: tar.Header{Name: "rodir", Typeflag: tar.TypeDir, Mode: 0o400}},
				{Header: tar.Header{Name: "rodir/inside", Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(shadow))}, Digest: dig},
			}})
			if err != nil {
				t.Fatal(err)
			}
			roOut := filepath.Join(scratch, "ro-only")
			if err := os.MkdirAll(roOut, 0o755); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(filepath.Join(roOut, "rodir"), 0o700) })
			roRoot, err := os.OpenRoot(roOut)
			if err != nil {
				t.Fatal(err)
			}
			defer roRoot.Close()
			if err := Materialize(context.Background(), roRoot, roDirView, blobPath); err != nil {
				t.Fatal(err)
			}
			var roDE *DirtyExportError
			if err := VerifyReadOnly(context.Background(), roRoot, roDirView); !errors.Is(err, ErrDirtyExport) || !errors.As(err, &roDE) || roDE.Kind != DirtyIO || (roDE.Path != "rodir" && roDE.Path != "rodir/inside") {
				t.Fatalf("VerifyReadOnly(0400 dir) = %v, want DirtyIO on rodir or rodir/inside", err)
			}

			// 2. 0000 regular file inside 0755 directory passes Lstat, then fails Open with DirtyIO.
			noReadView, err := layer.Unify([]layer.Layer{{
				{Header: tar.Header{Name: "etc", Typeflag: tar.TypeDir, Mode: 0o755}},
				{Header: tar.Header{Name: "etc/shadow", Typeflag: tar.TypeReg, Mode: 0o000, Size: int64(len(shadow))}, Digest: dig},
			}})
			if err != nil {
				t.Fatal(err)
			}
			nrOut := filepath.Join(scratch, "nr-only")
			if err := os.MkdirAll(nrOut, 0o755); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(filepath.Join(nrOut, "etc", "shadow"), 0o600) })
			nrRoot, err := os.OpenRoot(nrOut)
			if err != nil {
				t.Fatal(err)
			}
			defer nrRoot.Close()
			if err := Materialize(context.Background(), nrRoot, noReadView, blobPath); err != nil {
				t.Fatal(err)
			}
			var nrDE *DirtyExportError
			if err := VerifyReadOnly(context.Background(), nrRoot, noReadView); !errors.Is(err, ErrDirtyExport) || !errors.As(err, &nrDE) || nrDE.Kind != DirtyIO || nrDE.Path != "etc/shadow" {
				t.Fatalf("VerifyReadOnly(0000 file) = %v, want DirtyIO on etc/shadow", err)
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
	wantActual := oci.SHA256Bytes([]byte("corrupted-shadow-bytes"))
	if !errors.Is(err, ErrIntegrity) || !errors.As(err, &ie) || ie.Digest != dig || ie.Actual != wantActual {
		t.Fatalf("MaterializeVerified(corrupt CAS) = %v, want *IntegrityError for %s (actual %s)", err, dig, wantActual)
	}
}
