package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/greatliontech/pando"

	"github.com/greatliontech/ocifs/internal/oci"
)

// bookkeeping is the store's pando database (docs/specs/store.md
// REQ-store-bookkeeping): every record only ocifs interprets, keys
// and values byte-exact, transactional and cross-process. The
// database lives under bookkeeping/ and is owned entirely by pando.
// ocifs never touches the files directly.
type bookkeeping struct {
	db   *pando.DB
	root string
	dir  string // the bookkeeping/ tier, for concurrent test handles
	s    *Store
}

// Keyspace names are wire contract (REQ-store-bookkeeping).
const (
	ksRefs        = "refs"
	ksLayerIdx    = "layeridx"
	ksMounts      = "mounts"
	ksUppers      = "uppers"
	ksLocalImages = "localimages"
	ksOps         = "ops"
	ksGC          = "gc"
)

func bookkeepingKeyspaces() [7]string {
	return [7]string{ksRefs, ksLayerIdx, ksMounts, ksUppers, ksLocalImages, ksOps, ksGC}
}

// refSep joins reference components in a refs key: a byte no
// registry, repository, or identifier can carry, so the layout is
// injective without any escaping.
const refSep = 0x00

const (
	pandoSlotMagic     = "pando\x00db"
	pandoLockMagic     = "pnd\x00lock"
	pandoFormatVersion = 3
)

// bkMaxSize bounds one open handle's virtual-address-space mapping
// reservation (per-open in pando, never persisted). Bookkeeping holds
// metadata rows only (extracted and OCI payloads live in filesystem
// tiers), so 16 GiB comfortably covers tens of millions of layer
// entries while keeping multi-store processes well within address-
// space limits.
const bkMaxSize int64 = 16 << 30

func bkOptions() pando.Options {
	return pando.Options{
		MaxSize:      bkMaxSize,
		CrossProcess: &pando.CrossProcessOptions{},
	}
}

func bkTreeConfig() pando.TreeConfig {
	return pando.TreeConfig{
		Leaf:   pando.LeafSegregated,
		Branch: pando.BranchSegregated,
	}
}

func initBookkeepingTrees(tx *pando.Tx) error {
	cfg := bkTreeConfig()
	for _, name := range bookkeepingKeyspaces() {
		if _, err := tx.CreateTree(name, cfg); err != nil {
			return err
		}
	}
	return nil
}

func classifyPandoSlot(hdr []byte, n int) (hasMagic bool, version uint32) {
	if n < len(pandoSlotMagic) || string(hdr[:len(pandoSlotMagic)]) != pandoSlotMagic {
		return false, 0
	}
	if n >= 12 {
		return true, binary.LittleEndian.Uint32(hdr[8:12])
	}
	return true, 0
}

func probeDBFile(root, dbPath string) (bool, error) {
	st, err := os.Stat(dbPath)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if st.IsDir() {
		return false, &StoreError{Kind: StorePrePando, Path: root}
	}
	f, err := openProbeReadOnly(dbPath)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var hdr0, hdr1 [12]byte
	n0, err0 := f.ReadAt(hdr0[:], 0)
	if err0 != nil && !errors.Is(err0, io.EOF) {
		_ = f.Close()
		return false, err0
	}
	n1, err1 := f.ReadAt(hdr1[:], 4096)
	if err1 != nil && !errors.Is(err1, io.EOF) {
		_ = f.Close()
		return false, err1
	}
	_ = f.Close()
	magic0, ver0 := classifyPandoSlot(hdr0[:], n0)
	magic1, ver1 := classifyPandoSlot(hdr1[:], n1)
	if !magic0 && !magic1 {
		return false, &StoreError{Kind: StorePrePando, Path: root}
	}
	if (magic0 && ver0 == pandoFormatVersion) || (magic1 && ver1 == pandoFormatVersion) {
		return true, nil
	}
	var incompatibleVer uint32
	if magic0 && ver0 != 0 {
		incompatibleVer = ver0
	} else if magic1 && ver1 != 0 {
		incompatibleVer = ver1
	}
	if incompatibleVer != 0 {
		return false, &StoreError{
			Kind:        StoreIncompatibleBookkeeping,
			Path:        root,
			GotVersion:  incompatibleVer,
			WantVersion: pandoFormatVersion,
		}
	}
	return true, nil
}

// checkPrePandoBookkeeping refuses a bookkeeping/ tier holding
// pre-pando or unrecognized database artifacts without modifying or
// deleting them (REQ-store-adopt).
//
// In pando, Create installs bookkeeping/db (with valid slot magic)
// before initializing bookkeeping/db.lock (which holds zeroed magic
// bytes until its header sync completes). Re-probing db whenever
// db.lock is observed without db preserves Dekker ordering against a
// concurrent opener and leaves mid-init or crash-torn sidecars of a
// verified pando db to OpenCoordinator's self-heal.
func checkPrePandoBookkeeping(root, bkDir string) error {
	bkStat, err := os.Stat(bkDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !bkStat.IsDir() {
		return &StoreError{Kind: StorePrePando, Path: root}
	}
	for _, legacy := range []string{"db.wal", "db-wal", "db-shm"} {
		if _, err := os.Stat(filepath.Join(bkDir, legacy)); err == nil {
			return &StoreError{Kind: StorePrePando, Path: root}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	dbPath := filepath.Join(bkDir, "db")
	dbPresent, err := probeDBFile(root, dbPath)
	if err != nil {
		return err
	}
	lockPath := filepath.Join(bkDir, "db.lock")
	lst, err := os.Stat(lockPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if lst.IsDir() {
		return &StoreError{Kind: StorePrePando, Path: root}
	}
	if dbPresent {
		return nil
	}
	dbPresent, err = probeDBFile(root, dbPath)
	if err != nil {
		return err
	}
	if dbPresent {
		return nil
	}
	lf, err := openProbeReadOnly(lockPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var lhdr [8]byte
	ln, lerr := lf.ReadAt(lhdr[:], 0)
	_ = lf.Close()
	if lerr != nil && !errors.Is(lerr, io.EOF) {
		return lerr
	}
	if ln != 8 || string(lhdr[:]) != pandoLockMagic {
		return &StoreError{Kind: StorePrePando, Path: root}
	}
	return nil
}

func wrapBookkeepingErr(root string, err error) error {
	return wrapBookkeepingErrContext(nil, root, err)
}

func wrapBookkeepingErrContext(ctx context.Context, root string, err error) error {
	if err == nil {
		return nil
	}
	if ctxErr := ContextErr(ctx, err); ctxErr != nil {
		return ctxErr
	}
	if errors.Is(err, pando.ErrClosed) || errors.Is(err, pando.ErrSnapshotClosed) {
		return fs.ErrClosed
	}
	if errors.Is(err, pando.ErrCorrupt) || errors.Is(err, pando.ErrTreeNotFound) {
		return &StoreError{Kind: StoreCorruptBookkeeping, Path: root, detail: err.Error()}
	}
	switch err {
	case os.ErrNotExist, fs.ErrPermission, fs.ErrExist, fs.ErrClosed, fs.ErrInvalid:
		return err
	}
	if _, ok := err.(oci.Error); ok {
		return err
	}
	var se *StoreError
	if errors.As(err, &se) {
		return se
	}
	var iue *InUseError
	if errors.As(err, &iue) {
		return iue
	}
	var ge *GoneError
	if errors.As(err, &ge) {
		return ge
	}
	var ae *ArtifactError
	if errors.As(err, &ae) {
		return ae
	}
	var pole *PolicyError
	if errors.As(err, &pole) {
		return pole
	}
	var ple *oci.PlatformError
	if errors.As(err, &ple) {
		return ple
	}
	var refe *oci.ReferenceError
	if errors.As(err, &refe) {
		return refe
	}
	var ube *UpperBaseError
	if errors.As(err, &ube) {
		return ube
	}
	var re *RegistryError
	if errors.As(err, &re) {
		return re
	}
	var ve *VerificationError
	if errors.As(err, &ve) {
		return ve
	}
	var oe oci.Error
	if errors.As(err, &oe) {
		return oe
	}
	var pe *os.PathError
	if errors.As(err, &pe) {
		return pe
	}
	var le *os.LinkError
	if errors.As(err, &le) {
		return le
	}
	var sysErr *os.SyscallError
	if errors.As(err, &sysErr) {
		return sysErr
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return errno
	}
	return &StoreError{Kind: StoreBookkeepingIO, Path: root, detail: err.Error()}
}

func openBookkeeping(root string) (*bookkeeping, error) {
	if err := checkPrePandoBookkeeping(root, filepath.Join(root, "bookkeeping")); err != nil {
		return nil, err
	}
	dir := filepath.Join(root, "bookkeeping")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	dbPath := filepath.Join(dir, "db")
	db, err := pando.OpenOrCreate(dbPath, bkOptions(), initBookkeepingTrees)
	if err != nil {
		return nil, wrapBookkeepingErr(root, err)
	}
	var missing []string
	if err := db.View(func(tx *pando.Tx) error {
		for _, name := range bookkeepingKeyspaces() {
			if _, err := tx.Tree(name); errors.Is(err, pando.ErrTreeNotFound) {
				missing = append(missing, name)
			} else if err != nil {
				return err
			}
		}
		return nil
	}); errors.Is(err, pando.ErrReadersFull) {
		all := bookkeepingKeyspaces()
		missing = all[:]
	} else if err != nil {
		_ = db.Close()
		return nil, wrapBookkeepingErr(root, err)
	}
	if len(missing) > 0 {
		if err := db.Update(context.Background(), func(tx *pando.Tx) error {
			cfg := bkTreeConfig()
			for _, name := range missing {
				if _, err := tx.CreateTree(name, cfg); err != nil && !errors.Is(err, pando.ErrTreeExists) {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = db.Close()
			return nil, wrapBookkeepingErr(root, err)
		}
	}
	return &bookkeeping{db: db, root: root, dir: dir}, nil
}

func (b *bookkeeping) Close() error {
	if b == nil || b.db == nil {
		return nil
	}
	if err := b.db.Close(); err != nil && !errors.Is(err, pando.ErrClosed) {
		return wrapBookkeepingErr(b.root, err)
	}
	return nil
}

func (b *bookkeeping) view(ctx context.Context, fn func(*pando.Tx) error) error {
	if b == nil || b.db == nil {
		return ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return wrapBookkeepingErrContext(ctx, b.root, b.db.View(fn))
}

func (b *bookkeeping) update(ctx context.Context, fn func(*pando.Tx) error) error {
	if b == nil || b.db == nil {
		return ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return wrapBookkeepingErrContext(ctx, b.root, b.db.Update(ctx, fn))
}

func walkTree(tr *pando.Tree, fn func(k, v []byte) error) error {
	c := tr.Cursor()
	for ok := c.First(); ok; ok = c.Next() {
		v, err := c.Value()
		if err != nil {
			return err
		}
		if err := fn(c.Key(), v); err != nil {
			return err
		}
	}
	return c.Err()
}

// refKey lays a reference out as
// registry 0x00 repository 0x00 identifier — the registry
// lowercased and canonicalized across Docker Hub aliases (DNS names
// are case-insensitive), everything else byte-exact
// (REQ-store-bookkeeping).
func refKey(ref name.Reference) []byte {
	reg := strings.ToLower(ref.Context().RegistryStr())
	repo := ref.Context().RepositoryStr()
	if reg == "docker.io" {
		reg = name.DefaultRegistry
	}
	if reg == name.DefaultRegistry && !strings.Contains(repo, "/") {
		repo = "library/" + repo
	}
	var k bytes.Buffer
	k.WriteString(reg)
	k.WriteByte(refSep)
	k.WriteString(repo)
	k.WriteByte(refSep)
	k.WriteString(ref.Identifier())
	return k.Bytes()
}

// RefGet returns (digest, true, nil) if present, or (zero, false, nil)
// if missing. It runs a per-operation read transaction, per
// REQ-store-single-writer's long-lived-reader rule.
func (b *bookkeeping) RefGet(ctx context.Context, ref name.Reference) (oci.Digest, bool, error) {
	var h oci.Digest
	found := false
	err := b.view(ctx, func(rtx *pando.Tx) error {
		ks, err := rtx.Tree(ksRefs)
		if err != nil {
			return err
		}
		v, ok, err := ks.Get(refKey(ref))
		if err != nil || !ok {
			return err
		}
		// The value is borrowed until transaction close. Parse
		// inside the transaction.
		parsed, err := oci.ParseDigest(string(v))
		if err != nil {
			return ErrCorruptBookkeeping
		}
		h, found = parsed, true
		return nil
	})
	return h, found, err
}

// RefPut publishes the ref → digest row, written last in ingest
// (REQ-store-ingest-order): the transactional commit is never
// observable half-written. Durability ORDER against the content
// renames before it is not guaranteed — a power cut can persist
// the row while an un-journaled rename is lost — and does not need
// to be: a row over a missing blob is the absence self-heal
// re-derives or re-fetches (REQ-store-self-heal).
func (b *bookkeeping) RefPut(ctx context.Context, ref name.Reference, hash oci.Digest) error {
	return b.update(ctx, func(tx *pando.Tx) error {
		// A root over a digest a live sweep is deleting must back
		// out to acquisition (REQ-store-gc-safe): this write may
		// run unleased (cached-content publication), so the
		// condemned set is its fence.
		if cond, err := b.s.condemnedByLiveSweep(ctx, tx, hash); err != nil {
			return err
		} else if cond {
			return ErrCondemned
		}
		ks, err := tx.Tree(ksRefs)
		if err != nil {
			return err
		}
		return ks.Put(refKey(ref), []byte(hash.String()))
	})
}

// UpperBind records the named upper's base binding transactionally
// without replacement (writable.md REQ-writable-base-binding): the
// first binder wins, and every caller gets the recorded base back
// for validation.
func (b *bookkeeping) UpperBind(ctx context.Context, name string, base oci.Digest) (oci.Digest, error) {
	var recorded oci.Digest
	err := b.update(ctx, func(tx *pando.Tx) error {
		ks, err := tx.Tree(ksUppers)
		if err != nil {
			return err
		}
		v, ok, err := ks.Get([]byte(name))
		if err != nil {
			return err
		}
		if ok {
			parsed, perr := oci.ParseDigest(string(v))
			if perr != nil {
				return ErrCorruptBookkeeping
			}
			recorded = parsed
			return nil
		}
		// The binding is a root: consult the condemned set — this
		// write runs unleased (REQ-store-gc-safe).
		if cond, cerr := b.s.condemnedByLiveSweep(ctx, tx, base); cerr != nil {
			return cerr
		} else if cond {
			return ErrCondemned
		}
		recorded = base
		return ks.Put([]byte(name), []byte(base.String()))
	})
	return recorded, err
}

// UpperBinding reads the named upper's base binding. A missing row
// is os.ErrNotExist.
func (b *bookkeeping) UpperBinding(ctx context.Context, name string) (oci.Digest, error) {
	var recorded oci.Digest
	err := b.view(ctx, func(rtx *pando.Tx) error {
		ks, err := rtx.Tree(ksUppers)
		if err != nil {
			return err
		}
		v, ok, err := ks.Get([]byte(name))
		if err != nil {
			return err
		}
		if !ok {
			return os.ErrNotExist
		}
		parsed, perr := oci.ParseDigest(string(v))
		if perr != nil {
			return ErrCorruptBookkeeping
		}
		recorded = parsed
		return nil
	})
	return recorded, err
}

const localImageVersion = 1

// LocalImagePut records a committed image — the root that keeps it
// reachable (REQ-store-gc-roots) until explicitly removed.
func (b *bookkeeping) LocalImagePut(ctx context.Context, manifest oci.Digest, createdUnix int64) error {
	return b.update(ctx, func(tx *pando.Tx) error {
		// The row is a root: consult the condemned set like every
		// root-publishing write (REQ-store-gc-safe). Commit holds
		// the ingest lease here, which already excludes the sweep —
		// the consult keeps the fence uniform rather than making
		// localimages the one lease-argued exception.
		if cond, cerr := b.s.condemnedByLiveSweep(ctx, tx, manifest); cerr != nil {
			return cerr
		} else if cond {
			return ErrCondemned
		}
		ks, err := tx.Tree(ksLocalImages)
		if err != nil {
			return err
		}
		w := &binWriter{}
		w.byteVal(localImageVersion)
		w.i64(createdUnix)
		return ks.Put(layerKey(manifest), w.buf)
	})
}

// LocalImagePresent reports whether a committed image's root row
// exists.
func (b *bookkeeping) LocalImagePresent(ctx context.Context, manifest oci.Digest) (bool, error) {
	present := false
	err := b.view(ctx, func(rtx *pando.Tx) error {
		ks, err := rtx.Tree(ksLocalImages)
		if err != nil {
			return err
		}
		v, ok, err := ks.Get(layerKey(manifest))
		if err != nil || !ok {
			return err
		}
		// Version discipline: a foreign version is the absent-row
		// case (REQ-store-bookkeeping).
		present = len(v) > 0 && v[0] == localImageVersion
		return nil
	})
	return present, err
}
