package layer

import (
	"archive/tar"
	"errors"
	"testing"

	v1 "github.com/google/go-containerregistry/pkg/v1"
)

func FuzzUnify(f *testing.F) {
	// Empty input.
	f.Add([]byte{})
	// Single layer, single regular file "a/b".
	f.Add([]byte{0, 1, 0, 3, 'a', '/', 'b', 0})
	// Two layers: layer 0 has "d/f", layer 1 has opaque marker "d/.wh..wh..opq".
	f.Add([]byte{
		1,
		1, 0, 3, 'd', '/', 'f', 0,
		1, 0, 14, 'd', '/', '.', 'w', 'h', '.', '.', 'w', 'h', '.', '.', 'o', 'p', 'q', 0,
	})
	// Escaping path "../x".
	f.Add([]byte{0, 1, 0, 4, '.', '.', '/', 'x', 0})
	// Hardlink (tb=4 -> tar.TypeLink): "a" regular file, "b" hardlink to "a".
	f.Add([]byte{0, 2, 0, 1, 'a', 0, 4, 1, 'b', 1, 'a'})
	// Non-directory at root ("." as regular file).
	f.Add([]byte{0, 1, 0, 1, '.', 0})

	typeflags := []byte{
		tar.TypeReg,
		tar.TypeRegA,
		tar.TypeDir,
		tar.TypeSymlink,
		tar.TypeLink,
		tar.TypeFifo,
		tar.TypeChar,
		tar.TypeBlock,
		tar.TypeXHeader,
		tar.TypeXGlobalHeader,
		tar.TypeGNULongName,
		tar.TypeGNULongLink,
		'Z', // unknown typeflag
	}

	f.Fuzz(func(t *testing.T, raw []byte) {
		pos := 0
		nextByte := func() (byte, bool) {
			if pos >= len(raw) {
				return 0, false
			}
			b := raw[pos]
			pos++
			return b, true
		}
		nextStr := func(maxLen int) string {
			n, ok := nextByte()
			if !ok {
				return ""
			}
			l := int(n) % (maxLen + 1)
			if pos+l > len(raw) {
				l = len(raw) - pos
			}
			s := string(raw[pos : pos+l])
			pos += l
			return s
		}

		nb, ok := nextByte()
		if !ok {
			v, err := Unify(nil)
			if err != nil {
				t.Fatalf("Unify(nil): %v", err)
			}
			checkInvariants(t, v)
			return
		}
		nLayers := int(nb)%4 + 1
		layers := make([]Layer, nLayers)
		for li := range layers {
			eb, ok := nextByte()
			if !ok {
				break
			}
			nEntries := int(eb) % 12
			l := make(Layer, 0, nEntries)
			for range nEntries {
				tb, ok := nextByte()
				if !ok {
					break
				}
				tf := typeflags[int(tb)%len(typeflags)]
				name := nextStr(64)
				link := nextStr(64)
				e := Entry{
					Header: tar.Header{
						Typeflag: tf,
						Name:     name,
						Linkname: link,
						Mode:     0o644,
					},
				}
				if tf == tar.TypeDir {
					e.Header.Mode = 0o755
				}
				if tf == tar.TypeReg || tf == tar.TypeRegA {
					e.Digest = v1.Hash{Algorithm: "sha256", Hex: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"}
				}
				l = append(l, e)
			}
			layers[li] = l
		}

		v, err := Unify(layers)
		if err != nil {
			if !errors.Is(err, ErrPathEscape) {
				t.Fatalf("unexpected Unify error: %v", err)
			}
			return
		}
		checkInvariants(t, v)
		for _, e := range v.Entries() {
			got, ok := v.Lookup(e.Header.Name)
			if !ok {
				t.Fatalf("Lookup(%q) missed entry in View", e.Header.Name)
			}
			if got.Header.Name != e.Header.Name || got.Header.Typeflag != e.Header.Typeflag {
				t.Fatalf("Lookup(%q) = %+v, want %+v", e.Header.Name, got, e)
			}
		}
	})
}
