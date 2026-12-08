//go:build unix && !linux && !openbsd && !netbsd

package export

import (
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// mkfifo creates a FIFO node at name inside root on Unix targets where
// x/sys/unix exposes Mkfifo without Mkfifoat (such as Darwin, FreeBSD, and
// DragonFly BSD). Every ancestor of name is a real directory materialized
// inside this private temporary root (the view admits no symlink ancestors),
// so the path cannot traverse a symlink.
func mkfifo(root *os.Root, name string) error {
	if _, err := root.Lstat(name); err == nil {
		return &os.PathError{Op: "mkfifo", Path: name, Err: os.ErrExist}
	}
	if err := unix.Mkfifo(filepath.Join(root.Name(), name), 0o600); err != nil {
		return &os.PathError{Op: "mkfifo", Path: name, Err: err}
	}
	return nil
}
