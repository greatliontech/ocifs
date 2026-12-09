//go:build linux || darwin

package upper

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func setupUpperBench(b *testing.B, nFiles int) (string, []string) {
	b.Helper()
	root := b.TempDir()
	rels := make([]string, 0, nFiles)
	for d := 0; d < 10; d++ {
		if err := os.MkdirAll(filepath.Join(root, fmt.Sprintf("dir-%02d", d)), 0o755); err != nil {
			b.Fatalf("mkdir: %v", err)
		}
	}
	for i := 0; i < nFiles; i++ {
		rel := fmt.Sprintf("dir-%02d/file-%03d.txt", i%10, i)
		p := filepath.Join(root, rel)
		if err := os.WriteFile(p, []byte("hello"), 0o644); err != nil {
			b.Fatalf("write: %v", err)
		}
		rels = append(rels, rel)
	}
	return root, rels
}

func BenchmarkUpperWalk(b *testing.B) {
	root, _ := setupUpperBench(b, 200)
	b.ReportAllocs()
	for b.Loop() {
		st, err := Walk(root)
		if err != nil || len(st.Entries) == 0 {
			b.Fatalf("Walk = (%v, %v)", st, err)
		}
	}
}

func BenchmarkUpperStat(b *testing.B) {
	root, rels := setupUpperBench(b, 200)
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		if _, ok, err := Stat(root, rels[i%len(rels)]); err != nil || !ok {
			b.Fatalf("Stat = (%v, %v)", ok, err)
		}
	}
}
