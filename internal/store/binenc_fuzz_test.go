package store

import (
	"archive/tar"
	"bytes"
	"encoding/binary"
	"errors"
	"maps"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/greatliontech/ocifs/internal/layer"
	"github.com/greatliontech/ocifs/internal/oci"
	"github.com/greatliontech/ocifs/internal/projection"
)

func FuzzDecodeLayer(f *testing.F) {
	f.Add([]byte(nil))
	f.Add([]byte{0})
	f.Add([]byte{layerIdxVersion})
	f.Add([]byte{layerIdxVersion + 1, 0})
	f.Add(encodeLayer(nil))
	f.Add(encodeLayer(layer.Layer{
		{
			Header: tar.Header{
				Typeflag:   tar.TypeReg,
				Name:       "bin/app",
				Mode:       0o4755,
				Uid:        1000,
				Gid:        1000,
				Uname:      "user",
				Gname:      "group",
				Size:       42,
				ModTime:    time.Unix(1700000000, 123456789).UTC(),
				PAXRecords: map[string]string{"SCHILY.xattr.user.k": "v"},
				Xattrs:     map[string]string{"user.old": "val"}, //nolint:staticcheck // legacy round-trip seed
			},
			Digest: oci.Digest{Algorithm: "sha256", Hex: "deadbeef"},
		},
		{
			Header: tar.Header{
				Typeflag: tar.TypeSymlink,
				Name:     "bin/cur",
				Linkname: "app",
				Mode:     0o777,
			},
		},
		{
			Header: tar.Header{
				Typeflag: tar.TypeChar,
				Name:     "dev/null",
				Mode:     0o666,
				Devmajor: 1,
				Devminor: 3,
			},
		},
	}))

	f.Fuzz(func(t *testing.T, data []byte) {
		l1, err := decodeLayer(data)
		if err != nil {
			return
		}
		enc := encodeLayer(l1)
		l2, err := decodeLayer(enc)
		if err != nil {
			t.Fatalf("re-decode of valid layer failed: %v", err)
		}
		if len(l1) != len(l2) {
			t.Fatalf("entry count mismatch: %d vs %d", len(l1), len(l2))
		}
		for i := range l1 {
			a, b := l1[i], l2[i]
			if a.Digest != b.Digest ||
				a.Header.Typeflag != b.Header.Typeflag ||
				a.Header.Name != b.Header.Name ||
				a.Header.Linkname != b.Header.Linkname ||
				a.Header.Mode != b.Header.Mode ||
				a.Header.Uid != b.Header.Uid ||
				a.Header.Gid != b.Header.Gid ||
				a.Header.Uname != b.Header.Uname ||
				a.Header.Gname != b.Header.Gname ||
				a.Header.Size != b.Header.Size ||
				a.Header.Devmajor != b.Header.Devmajor ||
				a.Header.Devminor != b.Header.Devminor ||
				!a.Header.ModTime.Equal(b.Header.ModTime) ||
				!a.Header.AccessTime.Equal(b.Header.AccessTime) ||
				!a.Header.ChangeTime.Equal(b.Header.ChangeTime) ||
				!maps.Equal(a.Header.PAXRecords, b.Header.PAXRecords) ||
				!maps.Equal(a.Header.Xattrs, b.Header.Xattrs) { //nolint:staticcheck // legacy round-trip verification
				t.Fatalf("entry %d round-trip mismatch:\n%+v\nvs\n%+v", i, a, b)
			}
		}
	})
}

func FuzzDecodeMountRecord(f *testing.F) {
	f.Add([]byte(nil))
	f.Add([]byte{0})
	f.Add([]byte{mountRecVersion})
	f.Add([]byte{mountRecVersion + 1, 0})
	f.Add(encodeMountRecord(MountRecord{}))
	f.Add(encodeMountRecord(MountRecord{
		Owner:      LivenessIdentity{Pid: 42, StartTime: 999, PidNS: "ns1", BootID: "boot1"},
		Image:      oci.Digest{Algorithm: "sha256", Hex: "abcd"},
		UpperName:  "up-1",
		Mountpoint: "/mnt/img",
		Published:  true,
		Report: projection.Report{
			Entries: []projection.ReportEntry{
				{Path: "dev/null", Disposition: projection.DispositionOmitted, Reason: projection.ReasonDeviceUnsupported, Detail: "char 1:3"},
			},
		},
	}))

	f.Fuzz(func(t *testing.T, data []byte) {
		rec1, err := decodeMountRecord(data)
		rowRec, foreign := decodeMountRow(data)
		if foreign != (err != nil) {
			t.Fatalf("decodeMountRow foreign=%v disagrees with decodeMountRecord err=%v", foreign, err)
		}
		if err != nil {
			return
		}
		if !reflect.DeepEqual(rec1, rowRec) {
			t.Fatalf("decodeMountRow mismatch: %+v vs %+v", rowRec, rec1)
		}
		rec2, err := decodeMountRecord(encodeMountRecord(rec1))
		if err != nil {
			t.Fatalf("re-decode failed: %v", err)
		}
		if !reflect.DeepEqual(rec1, rec2) {
			t.Fatalf("round-trip mismatch:\n%+v\nvs\n%+v", rec1, rec2)
		}
	})
}

func FuzzDecodeOpRecord(f *testing.F) {
	f.Add([]byte(nil))
	f.Add([]byte{0})
	f.Add([]byte{opRecVersion})
	f.Add([]byte{opRecVersion + 1, 0})
	f.Add(encodeOpRecord(OpRecord{}))
	f.Add(encodeOpRecord(OpRecord{
		Kind:  opKindExport,
		Owner: LivenessIdentity{Pid: 123, StartTime: 456, PidNS: "p", BootID: "b"},
		Pins:  []oci.Digest{{Algorithm: "sha256", Hex: "0123"}},
		Temps: []string{"exports/sha256/.export-1"},
	}))

	f.Fuzz(func(t *testing.T, data []byte) {
		rec1, err := decodeOpRecord(data)
		rowRec, foreign := decodeOpRow(data)
		if foreign != (err != nil) {
			t.Fatalf("decodeOpRow foreign=%v disagrees with decodeOpRecord err=%v", foreign, err)
		}
		if err != nil {
			return
		}
		if !reflect.DeepEqual(rec1, rowRec) {
			t.Fatalf("decodeOpRow mismatch: %+v vs %+v", rowRec, rec1)
		}
		rec2, err := decodeOpRecord(encodeOpRecord(rec1))
		if err != nil {
			t.Fatalf("re-decode failed: %v", err)
		}
		if !reflect.DeepEqual(rec1, rec2) {
			t.Fatalf("round-trip mismatch:\n%+v\nvs\n%+v", rec1, rec2)
		}
	})
}

func TestBinEncVarintBoundariesAndInterning(t *testing.T) {
	uvals := []uint64{0, 1, 63, 64, 126, 127, 128, 129, 16383, 16384, 1<<32 - 1, math.MaxUint64}
	for _, v := range uvals {
		var w binWriter
		w.u64(v)
		want := binary.AppendUvarint(nil, v)
		if !bytes.Equal(w.buf, want) {
			t.Fatalf("u64(%d) encoded %x, want %x", v, w.buf, want)
		}
		r := binReader{buf: w.buf}
		got, err := r.u64()
		if err != nil || got != v || r.done() != nil {
			t.Fatalf("u64(%d) decoded (%d, %v, rem=%d)", v, got, err, len(r.buf))
		}
	}

	ivals := []int64{math.MinInt64, -16384, -65, -64, -63, -2, -1, 0, 1, 2, 62, 63, 64, 65, 16384, math.MaxInt64}
	for _, v := range ivals {
		var w binWriter
		w.i64(v)
		want := binary.AppendVarint(nil, v)
		if !bytes.Equal(w.buf, want) {
			t.Fatalf("i64(%d) encoded %x, want %x", v, w.buf, want)
		}
		r := binReader{buf: w.buf}
		got, err := r.i64()
		if err != nil || got != v || r.done() != nil {
			t.Fatalf("i64(%d) decoded (%d, %v, rem=%d)", v, got, err, len(r.buf))
		}
	}

	// Empty and truncated varint buffers must return errBinTruncated.
	for _, bad := range [][]byte{nil, {0x80}, bytes.Repeat([]byte{0x80}, 11)} {
		r1 := binReader{buf: bad}
		if _, err := r1.u64(); !errors.Is(err, errBinTruncated) {
			t.Fatalf("u64(%x) err = %v, want errBinTruncated", bad, err)
		}
		r2 := binReader{buf: bad}
		if _, err := r2.i64(); !errors.Is(err, errBinTruncated) {
			t.Fatalf("i64(%x) err = %v, want errBinTruncated", bad, err)
		}
	}

	// Long string (>127 bytes) exercises multi-byte length prefix in binWriter.str and binReader.str.
	longStr := strings.Repeat("x", 200)
	var sw binWriter
	sw.str("")
	sw.str(longStr)
	sr := binReader{buf: sw.buf}
	sr.internBacking()
	if s0, err := sr.str(); err != nil || s0 != "" {
		t.Fatalf("empty str = (%q, %v)", s0, err)
	}
	if s1, err := sr.str(); err != nil || s1 != longStr {
		t.Fatalf("long str len=%d err=%v", len(s1), err)
	}

	// Empty layer decodes to non-nil empty slice.
	emptyEnc := encodeLayer(nil)
	emptyDec, err := decodeLayer(emptyEnc)
	if err != nil || emptyDec == nil || len(emptyDec) != 0 {
		t.Fatalf("decodeLayer(empty) = (%#v, %v)", emptyDec, err)
	}

	// Decoded strings must be detached from the caller's backing slice
	// (pando transaction values are borrowed and invalidated after View).
	in := layer.Layer{
		{
			Header: tar.Header{
				Typeflag:   tar.TypeReg,
				Name:       "usr/bin/app",
				Linkname:   "target",
				Mode:       0o755,
				Uid:        1000,
				Gid:        1000,
				Uname:      "alice",
				Gname:      "staff",
				Size:       4096,
				ModTime:    time.Unix(1700000000, 999).UTC(),
				PAXRecords: map[string]string{"SCHILY.xattr.user.a": "val-a"},
				Xattrs:     map[string]string{"user.legacy": "val-b"}, //nolint:staticcheck // legacy round-trip
			},
			Digest: oci.Digest{Algorithm: "sha256", Hex: strings.Repeat("a", 64)},
		},
	}
	raw := encodeLayer(in)
	dec, err := decodeLayer(raw)
	if err != nil {
		t.Fatalf("decodeLayer: %v", err)
	}
	for i := range raw {
		raw[i] = 0xFF
	}
	got := dec[0]
	if got.Header.Name != "usr/bin/app" || got.Header.Linkname != "target" ||
		got.Header.Uname != "alice" || got.Header.Gname != "staff" ||
		got.Digest.Algorithm != "sha256" || got.Digest.Hex != strings.Repeat("a", 64) ||
		got.Header.PAXRecords["SCHILY.xattr.user.a"] != "val-a" ||
		got.Header.Xattrs["user.legacy"] != "val-b" { //nolint:staticcheck // legacy round-trip
		t.Fatalf("decoded layer aliased mutated input slice: %+v", got)
	}
}
