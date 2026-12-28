package layer

import (
	"archive/tar"
	"fmt"
	"testing"
	"time"

	"github.com/greatliontech/ocifs/internal/oci"
)

func benchDigest(i int) oci.Digest {
	return oci.Digest{
		Algorithm: "sha256",
		Hex:       fmt.Sprintf("%064x", i+1),
	}
}

func makeBenchLayers(multi bool) []Layer {
	ts := time.Unix(1_700_000_000, 0).UTC()
	const (
		dirs        = 20
		filesPerDir = 100
	)
	base := make(Layer, 0, 1+dirs*(1+filesPerDir))
	base = append(base, Entry{
		Header: tar.Header{
			Name:     "./",
			Typeflag: tar.TypeDir,
			Mode:     0o755,
			ModTime:  ts,
		},
	})
	seq := 0
	for d := 0; d < dirs; d++ {
		dirName := fmt.Sprintf("usr/share/pkg-%02d", d)
		base = append(base, Entry{
			Header: tar.Header{
				Name:     dirName + "/",
				Typeflag: tar.TypeDir,
				Mode:     0o755,
				Uname:    "root",
				Gname:    "root",
				ModTime:  ts,
			},
		})
		for f := 0; f < filesPerDir; f++ {
			seq++
			base = append(base, Entry{
				Header: tar.Header{
					Name:     fmt.Sprintf("%s/file-%03d.dat", dirName, f),
					Typeflag: tar.TypeReg,
					Mode:     0o644,
					Size:     4096,
					Uname:    "root",
					Gname:    "root",
					ModTime:  ts,
				},
				Digest: benchDigest(seq),
			})
		}
	}
	if !multi {
		return []Layer{base}
	}

	// Layer 2: whiteouts, an opaque directory replacement, symlinks, and hardlinks.
	top := make(Layer, 0, 260)
	top = append(top, Entry{
		Header: tar.Header{
			Name:     "usr/share/pkg-00/.wh..wh..opq",
			Typeflag: tar.TypeReg,
			Mode:     0o644,
		},
	})
	for f := 0; f < 50; f++ {
		seq++
		top = append(top, Entry{
			Header: tar.Header{
				Name:     fmt.Sprintf("usr/share/pkg-00/new-%03d.dat", f),
				Typeflag: tar.TypeReg,
				Mode:     0o644,
				Size:     2048,
				Uname:    "root",
				Gname:    "root",
				ModTime:  ts,
			},
			Digest: benchDigest(seq),
		})
	}
	for d := 1; d < dirs; d++ {
		for f := 0; f < 5; f++ {
			top = append(top, Entry{
				Header: tar.Header{
					Name:     fmt.Sprintf("usr/share/pkg-%02d/.wh.file-%03d.dat", d, f),
					Typeflag: tar.TypeReg,
				},
			})
		}
		top = append(top, Entry{
			Header: tar.Header{
				Name:     fmt.Sprintf("usr/share/pkg-%02d/link.dat", d),
				Typeflag: tar.TypeLink,
				Linkname: fmt.Sprintf("usr/share/pkg-%02d/file-010.dat", d),
			},
		})
		top = append(top, Entry{
			Header: tar.Header{
				Name:     fmt.Sprintf("usr/share/pkg-%02d/sym", d),
				Typeflag: tar.TypeSymlink,
				Linkname: "file-010.dat",
				Mode:     0o777,
			},
		})
	}
	return []Layer{base, top}
}

func BenchmarkUnify(b *testing.B) {
	for _, tc := range []struct {
		name  string
		multi bool
	}{
		{"single-layer-2000", false},
		{"multi-layer-whiteouts-hardlinks-2000", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			layers := makeBenchLayers(tc.multi)
			b.ReportAllocs()
			for b.Loop() {
				v, err := Unify(layers)
				if err != nil || v.Len() == 0 {
					b.Fatalf("Unify = (%v, %v)", v, err)
				}
			}
		})
	}
}

func BenchmarkViewLookup(b *testing.B) {
	v, err := Unify(makeBenchLayers(true))
	if err != nil {
		b.Fatalf("Unify: %v", err)
	}
	entries := v.Entries()
	hitKeys := make([]string, len(entries))
	for i := range entries {
		hitKeys[i] = entries[i].Header.Name
	}
	b.Run("hit", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; b.Loop(); i++ {
			if _, ok := v.Lookup(hitKeys[i%len(hitKeys)]); !ok {
				b.Fatal("expected hit")
			}
		}
	})
	b.Run("miss", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := v.Lookup("usr/share/pkg-99/nonexistent.dat"); ok {
				b.Fatal("expected miss")
			}
		}
	})
}
