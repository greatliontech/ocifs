//go:build !windows

package store

import "os"

func openProbeReadOnly(path string) (*os.File, error) {
	return os.Open(path)
}
