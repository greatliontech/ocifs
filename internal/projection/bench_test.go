package projection

import (
	"archive/tar"
	"fmt"
	"strings"
	"testing"
	"time"

	v1 "github.com/google/go-containerregistry/pkg/v1"

	"github.com/greatliontech/ocifs/internal/layer"
)

func makeBenchView(dirs, filesPerDir int) *layer.View {
	ts := time.Unix(1_700_000_000, 0).UTC()
	l := make(layer.Layer, 0, 1+dirs*(1+filesPerDir))
	l = append(l, layer.Entry{
		Header: tar.Header{Name: ".", Typeflag: tar.TypeDir, Mode: 0o755, ModTime: ts},
	})
	seq := 0
	for d := 0; d < dirs; d++ {
		dirName := fmt.Sprintf("dir-%02d", d)
		l = append(l, layer.Entry{
			Header: tar.Header{Name: dirName, Typeflag: tar.TypeDir, Mode: 0o755, ModTime: ts},
		})
		for f := 0; f < filesPerDir; f++ {
			seq++
			// Mix upper/lowercase so case-insensitive comparator exercises real re-ordering.
			prefix := "file"
			if f%3 == 0 {
				prefix = "File"
			}
			l = append(l, layer.Entry{
				Header: tar.Header{
					Name:     fmt.Sprintf("%s/%s-%03d.txt", dirName, prefix, f),
					Typeflag: tar.TypeReg,
					Mode:     0o644,
					Size:     1024,
					ModTime:  ts,
				},
				Digest: v1.Hash{Algorithm: "sha256", Hex: fmt.Sprintf("%064x", seq)},
			})
		}
	}
	v, err := layer.Unify([]layer.Layer{l})
	if err != nil {
		panic(err)
	}
	return v
}

func benchFoldCompare(a, b string) int {
	return strings.Compare(strings.ToLower(a), strings.ToLower(b))
}

func BenchmarkProjectionNew(b *testing.B) {
	v := makeBenchView(10, 200)
	fullCaps := Capabilities{Symlinks: true, FIFOs: true, Devices: true}
	foldCaps := Capabilities{Compare: benchFoldCompare, Symlinks: true, FIFOs: true, Devices: true}
	extras := []string{"etc/extra", "var/run/app", "tmp/work"}

	for _, tc := range []struct {
		name   string
		caps   Capabilities
		extras []string
	}{
		{"byte-order-2000", fullCaps, nil},
		{"byte-order-extras-2000", fullCaps, extras},
		{"case-insensitive-2000", foldCaps, nil},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				p, err := New(v, tc.extras, tc.caps)
				if err != nil || p.Root().Len() == 0 {
					b.Fatalf("New = (%v, %v)", p, err)
				}
			}
		})
	}
}

func BenchmarkProjectionLookup(b *testing.B) {
	v := makeBenchView(4, 500)
	fullCaps := Capabilities{Symlinks: true, FIFOs: true, Devices: true}
	p, err := New(v, nil, fullCaps)
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	dir, ok := p.Lookup(p.Root(), "dir-00")
	if !ok {
		b.Fatal("missing dir-00")
	}
	kids := dir.Children()
	names := make([]string, len(kids))
	for i, k := range kids {
		names[i] = k.Name()
	}

	b.Run("hit", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; b.Loop(); i++ {
			if _, ok := p.Lookup(dir, names[i%len(names)]); !ok {
				b.Fatal("expected hit")
			}
		}
	})
	b.Run("miss", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := p.Lookup(dir, "zzz-missing.txt"); ok {
				b.Fatal("expected miss")
			}
		}
	})
	b.Run("seek", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; b.Loop(); i++ {
			_ = p.Seek(dir, names[i%len(names)])
		}
	})
}
