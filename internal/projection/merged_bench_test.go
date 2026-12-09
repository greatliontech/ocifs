//go:build linux || darwin

package projection

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func setupMergedBench(b *testing.B, withUpper bool) (*Merged, *Node, []string) {
	b.Helper()
	v := makeBenchView(2, 500)
	caps := Capabilities{Symlinks: true, FIFOs: true, Devices: true}
	inner, err := New(v, nil, caps)
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	upperDir := b.TempDir()
	if withUpper {
		sub := filepath.Join(upperDir, "dir-00")
		if err := os.MkdirAll(sub, 0o755); err != nil {
			b.Fatalf("mkdir: %v", err)
		}
		for i := 0; i < 100; i++ {
			name := fmt.Sprintf("upper-%03d.txt", i)
			if err := os.WriteFile(filepath.Join(sub, name), []byte("upper"), 0o644); err != nil {
				b.Fatalf("write: %v", err)
			}
		}
		// Shadow 20 base files and whiteout 20 base files.
		for i := 0; i < 20; i++ {
			prefix := "file"
			if i%3 == 0 {
				prefix = "File"
			}
			baseName := fmt.Sprintf("%s-%03d.txt", prefix, i)
			if err := os.WriteFile(filepath.Join(sub, baseName), []byte("shadow"), 0o644); err != nil {
				b.Fatalf("shadow: %v", err)
			}
			wPrefix := "file"
			if (i+100)%3 == 0 {
				wPrefix = "File"
			}
			whName := fmt.Sprintf(".wh.%s-%03d.txt", wPrefix, i+100)
			if err := os.WriteFile(filepath.Join(sub, whName), nil, 0o644); err != nil {
				b.Fatalf("whiteout: %v", err)
			}
		}
	}
	m, err := NewMerged(inner, upperDir)
	if err != nil {
		b.Fatalf("NewMerged: %v", err)
	}
	dir, ok, err := m.Lookup(m.Root(), "dir-00")
	if err != nil || !ok {
		b.Fatalf("Lookup dir-00 = (%v, %v)", ok, err)
	}
	b.Cleanup(func() { _ = dir.Close() })
	var baseNames []string
	for _, k := range dir.view.Children() {
		baseNames = append(baseNames, k.Name())
	}
	return m, dir, baseNames
}

func BenchmarkMergedOpenDir(b *testing.B) {
	for _, tc := range []struct {
		name      string
		withUpper bool
	}{
		{"clean-base-500", false},
		{"mixed-upper-base-500", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			m, dir, _ := setupMergedBench(b, tc.withUpper)
			b.ReportAllocs()
			for b.Loop() {
				snap, err := m.OpenDir(dir)
				if err != nil || snap.Len() == 0 {
					b.Fatalf("OpenDir = (%v, %v)", snap, err)
				}
			}
		})
	}
}

func BenchmarkMergedLookup(b *testing.B) {
	b.Run("clean-base-hit", func(b *testing.B) {
		m, dir, names := setupMergedBench(b, false)
		b.ReportAllocs()
		for i := 0; b.Loop(); i++ {
			n, ok, err := m.Lookup(dir, names[i%len(names)])
			if err != nil || !ok {
				b.Fatalf("Lookup = (%v, %v)", ok, err)
			}
			_ = n.Close()
		}
	})
	b.Run("mixed-base-hit", func(b *testing.B) {
		m, dir, names := setupMergedBench(b, true)
		// Pick unshadowed, non-whiteouted tail entries.
		tail := names[250:]
		b.ReportAllocs()
		for i := 0; b.Loop(); i++ {
			n, ok, err := m.Lookup(dir, tail[i%len(tail)])
			if err != nil || !ok {
				b.Fatalf("Lookup = (%v, %v)", ok, err)
			}
			_ = n.Close()
		}
	})
	b.Run("mixed-miss", func(b *testing.B) {
		m, dir, _ := setupMergedBench(b, true)
		b.ReportAllocs()
		for b.Loop() {
			_, ok, err := m.Lookup(dir, "zzz-missing.txt")
			if err != nil || ok {
				b.Fatalf("Lookup = (%v, %v)", ok, err)
			}
		}
	})
}
