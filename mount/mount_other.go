//go:build !linux && !(windows && amd64) && !darwin

package mount

import (
	"github.com/greatliontech/ocifs/internal/layer"
	"github.com/greatliontech/ocifs/internal/store"
)

func platformResolveUpper(im *ImageMount, _ *store.Image) error {
	if im.upperDir != "" || im.upperName != "" {
		return ErrWritableUnsupported
	}
	return nil
}

func platformMount(_ *ImageMount, _ string, _ *store.Image, _ *layer.View, _, _, _, _ string) (mountServer, error) {
	return nil, ErrMountUnsupported
}
