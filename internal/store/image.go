package store

import (
	"github.com/greatliontech/ocifs/internal/layer"
	"github.com/greatliontech/ocifs/internal/oci"
)

// Image is a materialized image: its manifest digest, config, and
// recorded layer entries, base to top. The digest is the
// platform-selected manifest's, never an index's
// (REQ-store-platform-serves-child).
type Image struct {
	h      oci.Digest
	conf   *oci.ConfigFile
	layers []layer.Layer
}

func (i *Image) Hash() oci.Digest {
	if i == nil {
		return oci.Digest{}
	}
	return i.h
}

func (i *Image) ConfigFile() *oci.ConfigFile {
	if i == nil {
		return nil
	}
	return i.conf.Clone()
}

// Layers returns the image's recorded layer entries, base to top.
func (i *Image) Layers() []layer.Layer {
	return i.layers
}

// Unify resolves the image's layers into the unified view
// (docs/specs/layer-semantics.md).
func (i *Image) Unify() (*layer.View, error) {
	return layer.Unify(i.layers)
}
