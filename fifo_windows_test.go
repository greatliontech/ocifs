//go:build windows

package ocifs

import "testing"

func makeTestFIFO(*testing.T, string) bool {
	return false
}
