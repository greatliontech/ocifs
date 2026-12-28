//go:build !linux && !darwin

package ocifs

import "context"

// Commit requires the POSIX upper dialect reader. The windows write
// arm lands with the ProjFS dialect (docs/specs/writable.md
// non-goals).
func (o *OCIFS) Commit(ctx context.Context, baseRef string, opts ...CommitOption) (*Image, error) {
	if o == nil || o.store == nil {
		return nil, ErrNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return nil, ErrCommitUnsupported
}
