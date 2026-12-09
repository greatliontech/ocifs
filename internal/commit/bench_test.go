//go:build linux || darwin

package commit

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	v1 "github.com/google/go-containerregistry/pkg/v1"

	"github.com/greatliontech/ocifs/internal/layer"
	"github.com/greatliontech/ocifs/internal/upper"
)

func BenchmarkCommitLayer(b *testing.B) {
	const (
		baseFiles = 500
		modFiles  = 100
		fileSize  = 2048
	)
	ts := time.Unix(1_700_000_000, 0).UTC()
	uid, gid := os.Getuid(), os.Getgid()
	baseContent := bytes.Repeat([]byte("b"), fileSize)
	baseSum := sha256.Sum256(baseContent)
	baseDigest := v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(baseSum[:])}

	l := make(layer.Layer, 0, 1+5+baseFiles)
	l = append(l, layer.Entry{Header: tar.Header{Name: ".", Typeflag: tar.TypeDir, Mode: 0o755, Uid: uid, Gid: gid, ModTime: ts}})
	for d := 0; d < 5; d++ {
		l = append(l, layer.Entry{Header: tar.Header{Name: fmt.Sprintf("d%02d", d), Typeflag: tar.TypeDir, Mode: 0o755, Uid: uid, Gid: gid, ModTime: ts}})
	}
	for i := 0; i < baseFiles; i++ {
		l = append(l, layer.Entry{
			Header: tar.Header{
				Name:     fmt.Sprintf("d%02d/f-%04d.txt", i%5, i),
				Typeflag: tar.TypeReg,
				Mode:     0o644,
				Uid:      uid,
				Gid:      gid,
				Size:     int64(fileSize),
				ModTime:  ts,
			},
			Digest: baseDigest,
		})
	}
	base, err := layer.Unify([]layer.Layer{l})
	if err != nil {
		b.Fatalf("Unify: %v", err)
	}

	upperDir := b.TempDir()
	modContent := bytes.Repeat([]byte("m"), fileSize)
	for d := 0; d < 5; d++ {
		dp := filepath.Join(upperDir, fmt.Sprintf("d%02d", d))
		if err := os.MkdirAll(dp, 0o755); err != nil {
			b.Fatalf("mkdir: %v", err)
		}
	}
	for i := 0; i < modFiles; i++ {
		p := filepath.Join(upperDir, fmt.Sprintf("d%02d/f-%04d.txt", i%5, i))
		// Half modified (same size, different bytes), half identical to base,
		// so every upper file exercises content hashing in entryDiffers.
		data := modContent
		if i%2 == 0 {
			data = baseContent
		}
		if err := os.WriteFile(p, data, 0o644); err != nil {
			b.Fatalf("write: %v", err)
		}
		if err := os.Chmod(p, 0o644); err != nil {
			b.Fatalf("chmod: %v", err)
		}
		if err := os.Chtimes(p, ts, ts); err != nil {
			b.Fatalf("chtimes: %v", err)
		}
	}
	// Whiteout 20 base files.
	for i := 200; i < 220; i++ {
		p := filepath.Join(upperDir, fmt.Sprintf("d%02d/.wh.f-%04d.txt", i%5, i))
		if err := os.WriteFile(p, nil, 0o644); err != nil {
			b.Fatalf("whiteout: %v", err)
		}
	}
	for d := 0; d < 5; d++ {
		dp := filepath.Join(upperDir, fmt.Sprintf("d%02d", d))
		if err := os.Chmod(dp, 0o755); err != nil {
			b.Fatalf("chmod dir: %v", err)
		}
		if err := os.Chtimes(dp, ts, ts); err != nil {
			b.Fatalf("chtimes dir: %v", err)
		}
	}
	up, err := upper.Walk(upperDir)
	if err != nil {
		b.Fatalf("Walk: %v", err)
	}

	b.SetBytes(int64(modFiles * fileSize))
	b.ReportAllocs()
	for b.Loop() {
		if err := Layer(base, up, io.Discard); err != nil {
			b.Fatalf("Layer: %v", err)
		}
	}
}
