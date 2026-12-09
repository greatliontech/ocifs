package store

import (
	"encoding/binary"
	"fmt"
)

// Bookkeeping values are versioned binary records
// (docs/specs/store.md REQ-store-bookkeeping): every string field is
// length-prefixed raw bytes — names, link targets, xattr keys and
// values round-trip byte-exactly with no escaping layer — and
// integers are varints. A record's first byte is its format
// version. A foreign version is handled as the keyspace's
// absent-row case.

type binWriter struct{ buf []byte }

func (w *binWriter) u64(v uint64) {
	if v < 0x80 {
		w.buf = append(w.buf, byte(v))
		return
	}
	w.buf = binary.AppendUvarint(w.buf, v)
}

func (w *binWriter) i64(v int64) {
	ux := uint64(v) << 1
	if v < 0 {
		ux = ^ux
	}
	if ux < 0x80 {
		w.buf = append(w.buf, byte(ux))
		return
	}
	w.buf = binary.AppendUvarint(w.buf, ux)
}

func (w *binWriter) byteVal(b byte) { w.buf = append(w.buf, b) }
func (w *binWriter) str(s string) {
	n := uint64(len(s))
	if n < 0x80 {
		w.buf = append(w.buf, byte(n))
	} else {
		w.buf = binary.AppendUvarint(w.buf, n)
	}
	w.buf = append(w.buf, s...)
}

const (
	errBinTruncated Error = "truncated bookkeeping record"
	errBinTrailing  Error = "trailing bytes in bookkeeping record"
)

type binReader struct {
	buf []byte
	// raw optionally holds a single immutable copy of buf captured via
	// internBacking. While non-empty, len(raw) >= len(buf) and
	// raw[len(raw)-len(buf):] matches buf byte-for-byte, allowing str
	// to slice decoded strings without per-field heap allocations while
	// staying detached from borrowed transaction slices.
	raw string
}

func (r *binReader) internBacking() {
	if len(r.buf) > 0 {
		r.raw = string(r.buf)
	}
}

func (r *binReader) u64() (uint64, error) {
	if len(r.buf) == 0 {
		return 0, errBinTruncated
	}
	if b := r.buf[0]; b < 0x80 {
		r.buf = r.buf[1:]
		return uint64(b), nil
	}
	v, n := binary.Uvarint(r.buf)
	if n <= 0 {
		return 0, errBinTruncated
	}
	r.buf = r.buf[n:]
	return v, nil
}

func (r *binReader) i64() (int64, error) {
	if len(r.buf) == 0 {
		return 0, errBinTruncated
	}
	if b := r.buf[0]; b < 0x80 {
		r.buf = r.buf[1:]
		x := int64(b >> 1)
		if b&1 != 0 {
			x = ^x
		}
		return x, nil
	}
	v, n := binary.Varint(r.buf)
	if n <= 0 {
		return 0, errBinTruncated
	}
	r.buf = r.buf[n:]
	return v, nil
}

func (r *binReader) byteVal() (byte, error) {
	if len(r.buf) < 1 {
		return 0, errBinTruncated
	}
	b := r.buf[0]
	r.buf = r.buf[1:]
	return b, nil
}

func (r *binReader) str() (string, error) {
	n, err := r.u64()
	if err != nil {
		return "", err
	}
	if n == 0 {
		return "", nil
	}
	if uint64(len(r.buf)) < n {
		return "", errBinTruncated
	}
	var s string
	if r.raw != "" {
		start := len(r.raw) - len(r.buf)
		s = r.raw[start : start+int(n)]
	} else {
		s = string(r.buf[:n])
	}
	r.buf = r.buf[n:]
	return s, nil
}

func (r *binReader) done() error {
	if len(r.buf) != 0 {
		return fmt.Errorf("%w (%d bytes)", errBinTrailing, len(r.buf))
	}
	return nil
}
