// Package cas is the store's content CAS (docs/specs/store.md): a
// directory of immutable blobs at <root>/<algorithm>/<hex>, each
// keyed by the digest of its own bytes. The key is derived from the
// bytes as they stream through Put — there is no other write path —
// so a published entry hashing to its key (REQ-store-cas-content)
// holds by construction, and reads are trusted without
// re-verification (the store's integrity boundary is the local
// filesystem). Publication is atomic and durable
// (internal/atomicfile), and an existing entry is never rewritten by
// a Put that observes it, nor by one that races it: publication
// never replaces, so two Puts of one content leave the first's
// bytes, identical to the second's, and the second reports the key
// as published (a replace a platform may refuse while the target is
// held never runs).
package cas

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/greatliontech/ocifs/internal/atomicfile"
	"github.com/greatliontech/ocifs/internal/oci"
)

// CAS is a content-addressed blob store rooted at one directory.
type CAS struct {
	root string
}

// New opens (creating if needed) a CAS rooted at root.
func New(root string) (*CAS, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	return &CAS{root: root}, nil
}

// Put streams r into the CAS and returns the key its bytes hash to,
// along with the byte count. If the key already exists the existing
// entry is kept untouched and the temporary is discarded.
func (c *CAS) Put(r io.Reader) (oci.Digest, int64, error) {
	w, err := atomicfile.NewWriter(c.root)
	if err != nil {
		return oci.Digest{}, 0, err
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(w, h), r)
	if err != nil {
		w.Abort()
		return oci.Digest{}, 0, err
	}
	key := oci.Digest{Algorithm: "sha256", Hex: hex.EncodeToString(h.Sum(nil))}
	// Published without replacing: a blob already at its path is the
	// same bytes by construction, a concurrent put's included, so an
	// existing target is the publication, never a replace a platform
	// may refuse.
	if err := w.CommitNew(c.Path(key), 0o644); err != nil && !errors.Is(err, fs.ErrExist) {
		return oci.Digest{}, 0, err
	}
	return key, n, nil
}

// Open opens the blob at key for reading.
func (c *CAS) Open(key oci.Digest) (*os.File, error) {
	return os.Open(c.Path(key))
}

// Path returns the on-disk path of the blob at key. The blob may or
// may not exist.
func (c *CAS) Path(key oci.Digest) string {
	return filepath.Join(c.root, key.Algorithm, key.Hex)
}
