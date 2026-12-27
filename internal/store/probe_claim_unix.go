//go:build !windows

package store

import (
	"errors"
	"io/fs"
	"os"
	"runtime"
	"sync"
	"syscall"
)

func isUnixClaimAbsent(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR)
}

func unlockAndCloseClaimProbe(f *os.File) {
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		runtime.KeepAlive(f)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	_ = f.Close()
}

// claimHeld probes whether an advisory claim lock at path is currently held
// without creating or unlinking any file.
func claimHeld(path string) bool {
	return claimHeldWith(path, nil)
}

// claimHeldWith probes whether an advisory claim lock at path is currently
// held without creating or unlinking any file. An absent path returns false;
// contention or any undecided filesystem condition conservatively returns true.
func claimHeldWith(path string, mu *sync.RWMutex) bool {
	if path == "" {
		return true
	}
	if mu != nil {
		mu.RLock()
		defer mu.RUnlock()
	}
	for range maxClaimProbeRetries {
		pst, err := os.Lstat(path)
		if isUnixClaimAbsent(err) {
			return false
		}
		if err != nil || pst.Mode()&os.ModeSymlink != 0 || !pst.Mode().IsRegular() {
			return true
		}

		f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
		if isUnixClaimAbsent(err) {
			return false
		}
		if err != nil {
			return true
		}

		var lerr error
		for {
			lerr = syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB)
			runtime.KeepAlive(f)
			if !errors.Is(lerr, syscall.EINTR) {
				break
			}
		}
		if lerr != nil {
			_ = f.Close()
			return true
		}

		fInfo, err := f.Stat()
		if err != nil {
			unlockAndCloseClaimProbe(f)
			return true
		}
		pst2, err := os.Lstat(path)
		if isUnixClaimAbsent(err) {
			unlockAndCloseClaimProbe(f)
			return false
		}
		if err != nil || pst2.Mode()&os.ModeSymlink != 0 || !pst2.Mode().IsRegular() {
			unlockAndCloseClaimProbe(f)
			return true
		}
		if !os.SameFile(fInfo, pst2) {
			unlockAndCloseClaimProbe(f)
			continue
		}
		unlockAndCloseClaimProbe(f)
		return false
	}
	return true
}
