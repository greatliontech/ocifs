package store

import (
	"archive/tar"
	"maps"
	"reflect"
	"testing"
	"time"

	v1 "github.com/google/go-containerregistry/pkg/v1"

	"github.com/greatliontech/ocifs/internal/layer"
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
			Digest: v1.Hash{Algorithm: "sha256", Hex: "deadbeef"},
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
		Image:      v1.Hash{Algorithm: "sha256", Hex: "abcd"},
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
		Pins:  []v1.Hash{{Algorithm: "sha256", Hex: "0123"}},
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
