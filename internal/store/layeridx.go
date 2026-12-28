package store

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"time"

	"github.com/greatliontech/pando"

	"github.com/greatliontech/ocifs/internal/layer"
	"github.com/greatliontech/ocifs/internal/oci"
)

// The layeridx keyspace (docs/specs/store.md REQ-store-bookkeeping)
// holds one record per unpacked layer, keyed by
// <algorithm> 0x00 <hex> of the layer digest the manifest lists:
// the layer's entries in tar order — the tar header's metadata
// fields plus, for regular files, the content-CAS key. Every header
// string persists as raw bytes. The record is a regenerable cache:
// a missing or foreign-versioned row heals by re-unpacking the
// retained blob (REQ-store-self-heal).

const layerIdxVersion = 1

func layerKey(d oci.Digest) []byte {
	k := make([]byte, 0, len(d.Algorithm)+1+len(d.Hex))
	k = append(k, d.Algorithm...)
	k = append(k, 0x00)
	k = append(k, d.Hex...)
	return k
}

func encodedLayerCap(l layer.Layer) int {
	size := 1 + binary.MaxVarintLen64
	for i := range l {
		h := &l[i].Header
		size += 48 + len(h.Name) + len(h.Linkname) + len(h.Uname) + len(h.Gname) +
			len(l[i].Digest.Algorithm) + len(l[i].Digest.Hex)
		if len(h.PAXRecords) > 0 {
			size += len(h.PAXRecords) * 64
		}
		if len(h.Xattrs) > 0 { //nolint:staticcheck // legacy producers round-trip
			size += len(h.Xattrs) * 64 //nolint:staticcheck // legacy producers round-trip
		}
	}
	return size
}

func encodeLayer(l layer.Layer) []byte {
	w := &binWriter{buf: make([]byte, 0, encodedLayerCap(l))}
	w.byteVal(layerIdxVersion)
	w.u64(uint64(len(l)))
	for i := range l {
		h := &l[i].Header
		w.byteVal(h.Typeflag)
		w.str(h.Name)
		w.str(h.Linkname)
		w.i64(h.Mode)
		w.i64(int64(h.Uid))
		w.i64(int64(h.Gid))
		w.str(h.Uname)
		w.str(h.Gname)
		w.i64(h.Size)
		w.i64(h.ModTime.Unix())
		w.i64(int64(h.ModTime.Nanosecond()))
		w.i64(h.AccessTime.Unix())
		w.i64(int64(h.AccessTime.Nanosecond()))
		w.i64(h.ChangeTime.Unix())
		w.i64(int64(h.ChangeTime.Nanosecond()))
		w.i64(h.Devmajor)
		w.i64(h.Devminor)
		writeStringMap(w, h.PAXRecords)
		writeStringMap(w, h.Xattrs) //nolint:staticcheck // legacy producers round-trip
		w.str(l[i].Digest.Algorithm)
		w.str(l[i].Digest.Hex)
	}
	return w.buf
}

func decodeLayer(data []byte) (layer.Layer, error) {
	r := &binReader{buf: data}
	ver, err := r.byteVal()
	if err != nil {
		return nil, err
	}
	if ver != layerIdxVersion {
		// Foreign version: unparseable state healing as an absent
		// index (REQ-store-self-heal).
		return nil, fmt.Errorf("layer index version %d (want %d): %w", ver, layerIdxVersion, os.ErrNotExist)
	}
	n, err := r.u64()
	if err != nil {
		return nil, err
	}
	// A corrupt count must error, never allocate: each encoded entry
	// costs at least 21 bytes (one typeflag byte, twelve varints,
	// six string length prefixes, two map counts), so a count the
	// remaining bytes cannot hold is truncation
	// (REQ-store-self-heal turns it into a re-unpack).
	if n > uint64(len(r.buf))/21 {
		return nil, errBinTruncated
	}
	l := make(layer.Layer, n)
	if n > 0 {
		// Copy the remaining payload into one immutable backing string
		// so every decoded string field slices from it with zero
		// per-string allocations while remaining detached from pando's
		// borrowed transaction slice.
		r.internBacking()
	}
	for i := range l {
		e := &l[i]
		h := &e.Header
		if h.Typeflag, err = r.byteVal(); err != nil {
			return nil, err
		}
		if h.Name, err = r.str(); err != nil {
			return nil, err
		}
		if h.Linkname, err = r.str(); err != nil {
			return nil, err
		}
		if h.Mode, err = r.i64(); err != nil {
			return nil, err
		}
		var uid, gid int64
		if uid, err = r.i64(); err != nil {
			return nil, err
		}
		if gid, err = r.i64(); err != nil {
			return nil, err
		}
		h.Uid, h.Gid = int(uid), int(gid)
		if h.Uname, err = r.str(); err != nil {
			return nil, err
		}
		if h.Gname, err = r.str(); err != nil {
			return nil, err
		}
		if h.Size, err = r.i64(); err != nil {
			return nil, err
		}
		if h.ModTime, err = readTime(r); err != nil {
			return nil, err
		}
		if h.AccessTime, err = readTime(r); err != nil {
			return nil, err
		}
		if h.ChangeTime, err = readTime(r); err != nil {
			return nil, err
		}
		if h.Devmajor, err = r.i64(); err != nil {
			return nil, err
		}
		if h.Devminor, err = r.i64(); err != nil {
			return nil, err
		}
		if h.PAXRecords, err = readStringMap(r); err != nil {
			return nil, err
		}
		xattrs, err := readStringMap(r)
		if err != nil {
			return nil, err
		}
		h.Xattrs = xattrs //nolint:staticcheck // legacy producers round-trip
		algo, err := r.str()
		if err != nil {
			return nil, err
		}
		hex, err := r.str()
		if err != nil {
			return nil, err
		}
		e.Digest = oci.Digest{Algorithm: algo, Hex: hex}
	}
	if err := r.done(); err != nil {
		return nil, err
	}
	return l, nil
}

func writeStringMap(w *binWriter, m map[string]string) {
	w.u64(uint64(len(m)))
	// Deterministic order is not needed for round-trip correctness,
	// but map iteration is fine either way: the decoder rebuilds the
	// map, and equality is by content.
	for k, v := range m {
		w.str(k)
		w.str(v)
	}
}

func readStringMap(r *binReader) (map[string]string, error) {
	n, err := r.u64()
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, nil
	}
	// Each map entry encodes two varint length prefixes (at least 2 bytes), so
	// reject impossibly large counts before allocating to prevent OOM panics on
	// corrupt layeridx rows and trigger self-heal re-unpack.
	if n > uint64(len(r.buf))/2 {
		return nil, errBinTruncated
	}
	m := make(map[string]string, n)
	for i := uint64(0); i < n; i++ {
		k, err := r.str()
		if err != nil {
			return nil, err
		}
		v, err := r.str()
		if err != nil {
			return nil, err
		}
		m[k] = v
	}
	return m, nil
}

func readTime(r *binReader) (time.Time, error) {
	sec, err := r.i64()
	if err != nil {
		return time.Time{}, err
	}
	nsec, err := r.i64()
	if err != nil {
		return time.Time{}, err
	}
	if sec == zeroTimeSec && nsec == 0 {
		return time.Time{}, nil
	}
	return time.Unix(sec, nsec), nil
}

// zeroTimeSec is time.Time{}.Unix() — the sentinel a zero ModTime
// round-trips through (tar headers legitimately carry zero times).
var zeroTimeSec = time.Time{}.Unix()

func layerIdxGetTx(tx *pando.Tx, layerDigest oci.Digest) (layer.Layer, error) {
	ks, err := tx.Tree(ksLayerIdx)
	if err != nil {
		return nil, err
	}
	v, ok, err := ks.Get(layerKey(layerDigest))
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("layer index %s: %w", layerDigest, os.ErrNotExist)
	}
	// Decode inside the transaction: the value is borrowed.
	l, err := decodeLayer(v)
	if err != nil {
		return nil, fmt.Errorf("layer index %s: %w", layerDigest, err)
	}
	return l, nil
}

// LayerIdxGet loads the index for layerDigest. A missing row is
// os.ErrNotExist for the caller's heal path, exactly as a foreign
// version.
func (b *bookkeeping) LayerIdxGet(ctx context.Context, layerDigest oci.Digest) (layer.Layer, error) {
	var l layer.Layer
	err := viewContext(ctx, b.db, func(rtx *pando.Tx) error {
		var err error
		l, err = layerIdxGetTx(rtx, layerDigest)
		return err
	})
	return l, err
}

// LayerIdxGetBatch loads the indexes for all digests in one read
// transaction so cached multi-layer assembly acquires a single
// cross-process reader slot rather than one per layer.
func (b *bookkeeping) LayerIdxGetBatch(ctx context.Context, digests []oci.Digest) ([]layer.Layer, error) {
	if len(digests) == 0 {
		return nil, nil
	}
	out := make([]layer.Layer, len(digests))
	err := viewContext(ctx, b.db, func(rtx *pando.Tx) error {
		for i, d := range digests {
			l, err := layerIdxGetTx(rtx, d)
			if err != nil {
				return err
			}
			out[i] = l
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// LayerIdxPut publishes the index for layerDigest.
func (b *bookkeeping) LayerIdxPut(ctx context.Context, layerDigest oci.Digest, l layer.Layer) error {
	return b.db.Update(ctx, func(tx *pando.Tx) error {
		ks, err := tx.Tree(ksLayerIdx)
		if err != nil {
			return err
		}
		return ks.Put(layerKey(layerDigest), encodeLayer(l))
	})
}
