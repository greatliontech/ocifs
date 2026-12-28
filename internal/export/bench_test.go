package export

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/greatliontech/ocifs/internal/layer"
	"github.com/greatliontech/ocifs/internal/oci"
)

func setupExportBench(b *testing.B, nFiles, fileSize int) (*layer.View, func(oci.Digest) string) {
	b.Helper()
	casDir := b.TempDir()
	ts := time.Unix(1_700_000_000, 0).UTC()
	l := make(layer.Layer, 0, 1+10+nFiles)
	l = append(l, layer.Entry{
		Header: tar.Header{Name: ".", Typeflag: tar.TypeDir, Mode: 0o755, ModTime: ts},
	})
	for d := 0; d < 10; d++ {
		l = append(l, layer.Entry{
			Header: tar.Header{Name: fmt.Sprintf("dir-%02d", d), Typeflag: tar.TypeDir, Mode: 0o755, ModTime: ts},
		})
	}
	paths := make(map[string]string, nFiles)
	for i := 0; i < nFiles; i++ {
		content := bytes.Repeat([]byte{byte('a' + i%26)}, fileSize)
		sum := sha256.Sum256(content)
		hexSum := hex.EncodeToString(sum[:])
		if _, ok := paths[hexSum]; !ok {
			p := filepath.Join(casDir, hexSum)
			if err := os.WriteFile(p, content, 0o444); err != nil {
				b.Fatalf("write cas: %v", err)
			}
			paths[hexSum] = p
		}
		l = append(l, layer.Entry{
			Header: tar.Header{
				Name:     fmt.Sprintf("dir-%02d/file-%03d.bin", i%10, i),
				Typeflag: tar.TypeReg,
				Mode:     0o644,
				Size:     int64(fileSize),
				ModTime:  ts,
			},
			Digest: oci.Digest{Algorithm: "sha256", Hex: hexSum},
		})
	}
	v, err := layer.Unify([]layer.Layer{l})
	if err != nil {
		b.Fatalf("Unify: %v", err)
	}
	return v, func(h oci.Digest) string { return paths[h.Hex] }
}

func BenchmarkMaterializeVerified(b *testing.B) {
	const (
		nFiles   = 200
		fileSize = 4096
	)
	v, blobPath := setupExportBench(b, nFiles, fileSize)
	ctx := context.Background()
	base := b.TempDir()
	b.SetBytes(int64(nFiles * fileSize))
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		b.StopTimer()
		dir := filepath.Join(base, fmt.Sprintf("run-%d", i))
		if err := os.Mkdir(dir, 0o755); err != nil {
			b.Fatalf("mkdir: %v", err)
		}
		root, err := os.OpenRoot(dir)
		if err != nil {
			b.Fatalf("openroot: %v", err)
		}
		b.StartTimer()
		if err := MaterializeVerified(ctx, root, v, blobPath); err != nil {
			b.Fatalf("MaterializeVerified: %v", err)
		}
		b.StopTimer()
		_ = root.Close()
		_ = os.RemoveAll(dir)
		b.StartTimer()
	}
}

func BenchmarkVerifyReadOnly(b *testing.B) {
	const (
		nFiles   = 200
		fileSize = 4096
	)
	v, blobPath := setupExportBench(b, nFiles, fileSize)
	ctx := context.Background()
	dir := b.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		b.Fatalf("openroot: %v", err)
	}
	b.Cleanup(func() { _ = root.Close() })
	if err := MaterializeVerified(ctx, root, v, blobPath); err != nil {
		b.Fatalf("MaterializeVerified: %v", err)
	}
	b.SetBytes(int64(nFiles * fileSize))
	b.ReportAllocs()
	for b.Loop() {
		if err := VerifyReadOnly(ctx, root, v); err != nil {
			b.Fatalf("VerifyReadOnly: %v", err)
		}
	}
}
