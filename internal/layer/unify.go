package layer

import (
	"archive/tar"
	"cmp"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/greatliontech/ocifs/internal/oci"
)

// Error is an immutable sentinel error returned by package layer.
type Error = oci.Error

const (
	whiteoutPrefix = ".wh."
	opaqueMarker   = ".wh..wh..opq"
)

// ErrPathEscape reports a layer entry whose cleaned path cannot
// exist in a real root filesystem — it escapes the image root, or
// exceeds the length bound below. Unification fails on it
// (REQ-unify-contained).
const ErrPathEscape Error = "layer entry escapes the image root"

// LayerErrorKind classifies a layer unification containment failure.
type LayerErrorKind uint8

const (
	// LayerPathEscape reports a layer entry whose cleaned path escapes
	// the image root or exceeds the maximum entry name length.
	LayerPathEscape LayerErrorKind = iota
	// LayerRootNotDir reports a non-directory entry targeting the image root.
	LayerRootNotDir
)

// String returns a stable symbolic name for k.
func (k LayerErrorKind) String() string {
	switch k {
	case LayerPathEscape:
		return "path_escape"
	case LayerRootNotDir:
		return "root_not_dir"
	default:
		return "layer_error_kind(" + strconv.FormatUint(uint64(k), 10) + ")"
	}
}

// LayerError reports a structured layer unification containment refusal.
type LayerError struct {
	Kind  LayerErrorKind
	Layer int
	Path  string
}

// Error formats the layer unification failure deterministically from
// Kind, Layer, and Path.
func (e *LayerError) Error() string {
	if e == nil {
		return string(ErrPathEscape)
	}
	prefix := "layer " + strconv.Itoa(e.Layer) + " entry " + strconv.Quote(e.Path) + ": "
	switch e.Kind {
	case LayerPathEscape:
		return prefix + string(ErrPathEscape)
	case LayerRootNotDir:
		return prefix + "non-directory at the image root"
	default:
		return prefix + e.Kind.String()
	}
}

// Is matches ErrPathEscape for every non-nil LayerError.
func (e *LayerError) Is(target error) bool {
	if e == nil {
		return false
	}
	return target == ErrPathEscape
}

// maxNameLen bounds a cleaned entry name (REQ-unify-contained): no
// materializable root filesystem holds longer paths, and unbounded
// names make full-path construction quadratic in depth.
const maxNameLen = 4096

// reservedComponent reports whether any component of a cleaned name
// lies in the whiteout namespace: such a path is unrepresentable in
// the layer dialect (re-serializing it would read back as markers), so
// entries under it are inert.
func reservedComponent(name string) bool {
	if !strings.Contains(name, whiteoutPrefix) {
		return false
	}
	for {
		i := strings.IndexByte(name, '/')
		var c string
		if i < 0 {
			c = name
		} else {
			c = name[:i]
		}
		if strings.HasPrefix(c, whiteoutPrefix) {
			return true
		}
		if i < 0 {
			return false
		}
		name = name[i+1:]
	}
}

const (
	layerNone   = -1
	layerStaged = -2
)

// node is one tree position during unification. layerIdx is layerNone
// for an implied directory (children exist, no layer spoke about the
// path itself), layerStaged for a modified entry stored in staged, or
// a non-negative index into layers. children is non-nil exactly for
// directories, implied or explicit.
type node struct {
	layerIdx int
	entryIdx int
	children map[string]int
}

func (n *node) isDir() bool { return n.children != nil }

// isCleanRelPath reports whether s is already in cleaned relative path
// form: non-empty, no leading or trailing slash, no empty components,
// and no "." or ".." components.
func isCleanRelPath(s string) bool {
	n := len(s)
	if n == 0 || s[0] == '/' || s[n-1] == '/' {
		return false
	}
	start := 0
	for i := 0; i < n; i++ {
		if s[i] == '/' {
			seg := s[start:i]
			if len(seg) == 0 || seg == "." || seg == ".." {
				return false
			}
			start = i + 1
		}
	}
	seg := s[start:]
	return seg != "." && seg != ".."
}

// cleanName normalizes a tar entry name to the model's path form:
// leading slashes stripped, then slash-cleaned *relatively*, so that
// dot-dot traversal survives as a leading ".." component for escapes
// to detect instead of being silently absorbed by a root-anchored
// clean. The empty name and "/" clean to ".".
func cleanName(name string) string {
	for len(name) > 0 && name[0] == '/' {
		name = name[1:]
	}
	if len(name) == 0 || name == "." || name == "./" {
		return "."
	}
	if isCleanRelPath(name) {
		return name
	}
	if len(name) > 2 && name[0] == '.' && name[1] == '/' && isCleanRelPath(name[2:]) {
		return name[2:]
	}
	return path.Clean(name)
}

func splitDirBase(name string) (dir, base string) {
	i := strings.LastIndexByte(name, '/')
	if i < 0 {
		return ".", name
	}
	return name[:i], name[i+1:]
}

// escapes reports whether a cleaned name points above the image root
// (REQ-unify-contained).
func escapes(name string) bool {
	return name == ".." || strings.HasPrefix(name, "../")
}

// metaType reports tar entry kinds that are archive metadata rather
// than filesystem objects.
func metaType(flag byte) bool {
	switch flag {
	case tar.TypeXHeader, tar.TypeXGlobalHeader, tar.TypeGNULongName, tar.TypeGNULongLink:
		return true
	}
	return false
}

// Unify resolves a stack of layers, ordered base to top, into the
// unified view (docs/specs/layer-semantics.md).
func Unify(layers []Layer) (*View, error) {
	totalEntries := 0
	maxLayerLen := 0
	for _, l := range layers {
		totalEntries += len(l)
		if len(l) > maxLayerLen {
			maxLayerLen = len(l)
		}
	}

	nodes := make([]node, 1, totalEntries+1)
	nodes[0] = node{layerIdx: layerNone, children: map[string]int{}}
	var staged []Entry
	cleaned := make([]string, maxLayerLen)

	for li, l := range layers {
		// Pass 1 — whiteout markers, applied to the state built from
		// lower layers only. Content entries of this same layer are
		// invisible here, which is what makes whiteout application
		// independent of tar order.
		for ei := range l {
			e := &l[ei]
			if metaType(e.Header.Typeflag) {
				continue
			}
			name := cleanName(e.Header.Name)
			if escapes(name) || len(name) > maxNameLen {
				return nil, &LayerError{Kind: LayerPathEscape, Layer: li, Path: e.Header.Name}
			}
			cleaned[ei] = name
			dir, base := splitDirBase(name)
			if !strings.HasPrefix(base, whiteoutPrefix) {
				continue
			}
			if base == opaqueMarker {
				if dIdx := lookupNode(nodes, dir); dIdx >= 0 && nodes[dIdx].isDir() {
					clear(nodes[dIdx].children)
				}
				continue
			}
			target := base[len(whiteoutPrefix):]
			// Degenerate or reserved markers have no effect.
			if target == "" || target == "." || target == ".." || strings.HasPrefix(target, whiteoutPrefix) {
				continue
			}
			if dIdx := lookupNode(nodes, dir); dIdx >= 0 && nodes[dIdx].isDir() {
				delete(nodes[dIdx].children, target)
			}
		}

		// Pass 2 — content entries in tar order. Later entries
		// overwrite earlier ones (sequential-extraction semantics).
		for ei := range l {
			e := &l[ei]
			if metaType(e.Header.Typeflag) {
				continue
			}
			name := cleaned[ei]
			_, base := splitDirBase(name)
			if strings.HasPrefix(base, whiteoutPrefix) {
				continue // marker, already applied in pass 1
			}
			if reservedComponent(name) {
				continue // unrepresentable path: inert (REQ-unify-clean)
			}
			tf := e.Header.Typeflag
			if tf == 0 { // legacy regular-file flag
				tf = tar.TypeReg
			}
			isDir := tf == tar.TypeDir

			if name == "." {
				if !isDir {
					return nil, &LayerError{Kind: LayerRootNotDir, Layer: li, Path: e.Header.Name}
				}
				if e.Header.Name == "." && e.Header.Typeflag == tar.TypeDir {
					nodes[0].layerIdx = li
					nodes[0].entryIdx = ei
				} else {
					ec := *e
					ec.Header.Name = "."
					ec.Header.Typeflag = tar.TypeDir
					nodes[0].layerIdx = layerStaged
					nodes[0].entryIdx = len(staged)
					staged = append(staged, ec)
				}
				continue
			}

			parentIdx := 0
			rem := name
			discarded := false
			for {
				slash := strings.IndexByte(rem, '/')
				if slash < 0 {
					break
				}
				c := rem[:slash]
				rem = rem[slash+1:]
				childIdx, ok := nodes[parentIdx].children[c]
				if !ok {
					childIdx = len(nodes)
					nodes = append(nodes, node{layerIdx: layerNone, children: map[string]int{}})
					nodes[parentIdx].children[c] = childIdx
				} else if !nodes[childIdx].isDir() {
					// Ancestor is a non-directory: the entry is
					// discarded (REQ-unify-clean).
					discarded = true
					break
				}
				parentIdx = childIdx
			}
			if discarded {
				continue
			}

			srcLayer, srcEntry := li, ei
			if tf == tar.TypeLink {
				// Hardlinks resolve at their own position, like
				// os.Link at extraction time. The captured content
				// identity rides the entry (REQ-unify-hardlink).
				target := cleanName(e.Header.Linkname)
				if target == name {
					continue // self-link: linking to one's own inode is a no-op
				}
				tnIdx := lookupNode(nodes, target)
				if tnIdx < 0 || nodes[tnIdx].layerIdx == layerNone {
					continue // unresolvable link: omitted
				}
				var te *Entry
				if nodes[tnIdx].layerIdx == layerStaged {
					te = &staged[nodes[tnIdx].entryIdx]
				} else {
					te = &layers[nodes[tnIdx].layerIdx][nodes[tnIdx].entryIdx]
				}
				if te.Header.Typeflag != tar.TypeReg && te.Header.Typeflag != tar.TypeLink {
					continue // unresolvable link: omitted
				}
				ec := *e
				ec.Digest = te.Digest
				ec.Header.Size = te.Header.Size
				// A hardlink shares its target's inode, so the
				// inode attributes are the target's, not the link
				// header's.
				ec.Header.Mode = te.Header.Mode
				ec.Header.Uid = te.Header.Uid
				ec.Header.Gid = te.Header.Gid
				ec.Header.Uname = te.Header.Uname
				ec.Header.Gname = te.Header.Gname
				ec.Header.ModTime = te.Header.ModTime
				ec.Header.AccessTime = te.Header.AccessTime
				ec.Header.ChangeTime = te.Header.ChangeTime
				ec.Header.Xattrs = te.Header.Xattrs //nolint:staticcheck // carried for legacy producers
				ec.Header.PAXRecords = te.Header.PAXRecords
				ec.Header.Linkname = target
				ec.Header.Name = name
				srcLayer = layerStaged
				srcEntry = len(staged)
				staged = append(staged, ec)
			} else if e.Header.Name != name || e.Header.Typeflag == 0 {
				ec := *e
				ec.Header.Typeflag = tf
				ec.Header.Name = name
				srcLayer = layerStaged
				srcEntry = len(staged)
				staged = append(staged, ec)
			}

			existingIdx, hasExisting := nodes[parentIdx].children[base]
			switch {
			case isDir && hasExisting && nodes[existingIdx].isDir():
				// Directory over directory: attributes update,
				// children survive.
				nodes[existingIdx].layerIdx = srcLayer
				nodes[existingIdx].entryIdx = srcEntry
			case isDir:
				nIdx := len(nodes)
				nodes = append(nodes, node{layerIdx: srcLayer, entryIdx: srcEntry, children: map[string]int{}})
				nodes[parentIdx].children[base] = nIdx
			default:
				// Non-directory placement replaces whatever was
				// there, subtree included.
				nIdx := len(nodes)
				nodes = append(nodes, node{layerIdx: srcLayer, entryIdx: srcEntry})
				nodes[parentIdx].children[base] = nIdx
			}
		}
	}

	return buildView(layers, nodes, staged), nil
}

func lookupNode(nodes []node, name string) int {
	if name == "." {
		return 0
	}
	cur := 0
	for {
		if !nodes[cur].isDir() {
			return -1
		}
		slash := strings.IndexByte(name, '/')
		var c string
		if slash < 0 {
			c = name
		} else {
			c = name[:slash]
		}
		childIdx, ok := nodes[cur].children[c]
		if !ok {
			return -1
		}
		cur = childIdx
		if slash < 0 {
			return cur
		}
		name = name[slash+1:]
	}
}

type viewRef struct {
	name     string
	layerIdx int
	entryIdx int
}

func nodeEntryName(layers []Layer, staged []Entry, n *node) string {
	if n.layerIdx == layerStaged {
		return staged[n.entryIdx].Header.Name
	}
	return layers[n.layerIdx][n.entryIdx].Header.Name
}

func buildView(layers []Layer, nodes []node, staged []Entry) *View {
	count := 0
	if nodes[0].layerIdx != layerNone {
		count++
	}
	var countWalk func(idx int)
	countWalk = func(idx int) {
		for _, childIdx := range nodes[idx].children {
			child := &nodes[childIdx]
			if child.layerIdx != layerNone || child.isDir() {
				count++
			}
			if child.isDir() {
				countWalk(childIdx)
			}
		}
	}
	countWalk(0)

	// Sort compact viewRef records rather than full tar.Header-bearing
	// Entry structs, then copy each surviving entry once into its final
	// sorted slot.
	refs := make([]viewRef, 0, count)
	if nodes[0].layerIdx != layerNone {
		refs = append(refs, viewRef{
			name:     nodeEntryName(layers, staged, &nodes[0]),
			layerIdx: nodes[0].layerIdx,
			entryIdx: nodes[0].entryIdx,
		})
	}
	var walk func(prefix string, idx int)
	walk = func(prefix string, idx int) {
		for name, childIdx := range nodes[idx].children {
			child := &nodes[childIdx]
			switch {
			case child.layerIdx != layerNone:
				// The placement site already wrote the cleaned full
				// path. A second write here would be a redundant
				// source that could silently disagree.
				full := nodeEntryName(layers, staged, child)
				refs = append(refs, viewRef{
					name:     full,
					layerIdx: child.layerIdx,
					entryIdx: child.entryIdx,
				})
				if child.isDir() {
					walk(full, childIdx)
				}
			case child.isDir():
				full := name
				if prefix != "" {
					full = prefix + "/" + name
				}
				refs = append(refs, viewRef{
					name:     full,
					layerIdx: layerNone,
				})
				walk(full, childIdx)
			}
		}
	}
	walk("", 0)
	slices.SortFunc(refs, func(a, b viewRef) int {
		return cmp.Compare(a.name, b.name)
	})
	entries := make([]Entry, len(refs))
	index := make(map[string]int, len(refs))
	for i, r := range refs {
		switch r.layerIdx {
		case layerNone:
			// Implied directory: extraction made it real, so the view
			// carries it as a synthesized plain directory
			// (REQ-unify-sorted).
			entries[i] = Entry{Header: tar.Header{
				Name:     r.name,
				Typeflag: tar.TypeDir,
				Mode:     0o755,
			}}
		case layerStaged:
			entries[i] = staged[r.entryIdx]
		default:
			entries[i] = layers[r.layerIdx][r.entryIdx]
		}
		index[r.name] = i
	}
	return &View{entries: entries, index: index}
}
