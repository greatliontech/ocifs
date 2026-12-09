package store

import (
	"archive/tar"
	"fmt"
	"testing"
	"time"

	v1 "github.com/google/go-containerregistry/pkg/v1"

	"github.com/greatliontech/ocifs/internal/layer"
)

func makeBenchLayerIdx(n int, withPAX bool) layer.Layer {
	ts := time.Unix(1_700_000_000, 123456).UTC()
	out := make(layer.Layer, 0, n)
	for i := 0; i < n; i++ {
		var pax map[string]string
		if withPAX && i%4 == 0 {
			pax = map[string]string{
				"SCHILY.xattr.user.label": "bench-value",
			}
		}
		out = append(out, layer.Entry{
			Header: tar.Header{
				Name:       fmt.Sprintf("usr/lib/pkg-%02d/file-%04d.so", i%25, i),
				Typeflag:   tar.TypeReg,
				Mode:       0o644,
				Uid:        0,
				Gid:        0,
				Uname:      "root",
				Gname:      "root",
				Size:       int64(4096 + i),
				ModTime:    ts,
				PAXRecords: pax,
			},
			Digest: v1.Hash{
				Algorithm: "sha256",
				Hex:       fmt.Sprintf("%064x", i+1),
			},
		})
	}
	return out
}

func BenchmarkLayerIdxCodec(b *testing.B) {
	for _, tc := range []struct {
		name    string
		withPAX bool
	}{
		{"1000-plain", false},
		{"1000-pax", true},
	} {
		l := makeBenchLayerIdx(1000, tc.withPAX)
		enc := encodeLayer(l)
		b.Run("encode/"+tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(enc)))
			b.ReportAllocs()
			for b.Loop() {
				raw := encodeLayer(l)
				if len(raw) != len(enc) {
					b.Fatalf("len = %d, want %d", len(raw), len(enc))
				}
			}
		})
		b.Run("decode/"+tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(enc)))
			b.ReportAllocs()
			for b.Loop() {
				got, err := decodeLayer(enc)
				if err != nil || len(got) != len(l) {
					b.Fatalf("decodeLayer = (%d, %v)", len(got), err)
				}
			}
		})
	}
}
