//go:build unix

package ocifs

import (
	"testing"

	"golang.org/x/sys/unix"
)

func makeTestFIFO(t *testing.T, path string) bool {
	t.Helper()
	if err := unix.Mkfifo(path, 0o600); err != nil {
		t.Fatalf("Mkfifo(%s): %v", path, err)
	}
	return true
}
