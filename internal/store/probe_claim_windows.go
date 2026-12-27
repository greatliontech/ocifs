//go:build windows

package store

import (
	"errors"
	"sync"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	claimProbeOffsetLow  = 0xFFFFFFFF
	claimProbeOffsetHigh = 0x7FFFFFFF
)

type winFileStandardInfo struct {
	AllocationSize int64
	EndOfFile      int64
	NumberOfLinks  uint32
	DeletePending  byte
	Directory      byte
	_              [2]byte
}

type winFileIDInfo struct {
	VolumeSerialNumber uint64
	FileID             [16]byte
}

type winFileAttributeTagInfo struct {
	FileAttributes uint32
	ReparseTag     uint32
}

// Compile-time ABI layout guards for GetFileInformationByHandleEx structs.
var (
	_ [24 - unsafe.Sizeof(winFileStandardInfo{})]byte
	_ [unsafe.Sizeof(winFileStandardInfo{}) - 24]byte
	_ [24 - unsafe.Sizeof(winFileIDInfo{})]byte
	_ [unsafe.Sizeof(winFileIDInfo{}) - 24]byte
	_ [8 - unsafe.Sizeof(winFileAttributeTagInfo{})]byte
	_ [unsafe.Sizeof(winFileAttributeTagInfo{}) - 8]byte
)

func isWinClaimAbsent(err error) bool {
	return errors.Is(err, windows.ERROR_FILE_NOT_FOUND) || errors.Is(err, windows.ERROR_PATH_NOT_FOUND)
}

func unlockAndCloseWinClaimProbe(h windows.Handle) {
	ov := windows.Overlapped{
		Offset:     claimProbeOffsetLow,
		OffsetHigh: claimProbeOffsetHigh,
	}
	_ = windows.UnlockFileEx(h, 0, 1, 0, &ov)
	_ = windows.CloseHandle(h)
}

func checkWinProbeRegular(h windows.Handle) bool {
	var tag winFileAttributeTagInfo
	if err := windows.GetFileInformationByHandleEx(
		h,
		windows.FileAttributeTagInfo,
		(*byte)(unsafe.Pointer(&tag)),
		uint32(unsafe.Sizeof(tag)),
	); err == nil {
		return tag.FileAttributes&(windows.FILE_ATTRIBUTE_REPARSE_POINT|windows.FILE_ATTRIBUTE_DIRECTORY) == 0
	}
	var fi windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &fi); err == nil {
		return fi.FileAttributes&(windows.FILE_ATTRIBUTE_REPARSE_POINT|windows.FILE_ATTRIBUTE_DIRECTORY) == 0
	}
	return false
}

func readWinHandleMeta(h windows.Handle) winHandleMeta {
	var m winHandleMeta
	var tag winFileAttributeTagInfo
	if err := windows.GetFileInformationByHandleEx(
		h,
		windows.FileAttributeTagInfo,
		(*byte)(unsafe.Pointer(&tag)),
		uint32(unsafe.Sizeof(tag)),
	); err == nil {
		if tag.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
			m.isReparse = true
		}
		if tag.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 {
			m.isDir = true
		}
	}
	var fi windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &fi); err == nil {
		m.hasBasic = true
		m.nlinks = fi.NumberOfLinks
		m.volBasic = fi.VolumeSerialNumber
		m.idxHigh = fi.FileIndexHigh
		m.idxLow = fi.FileIndexLow
		if fi.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
			m.isReparse = true
		}
		if fi.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 {
			m.isDir = true
		}
	}
	var id winFileIDInfo
	if err := windows.GetFileInformationByHandleEx(
		h,
		windows.FileIdInfo,
		(*byte)(unsafe.Pointer(&id)),
		uint32(unsafe.Sizeof(id)),
	); err == nil {
		m.hasID128 = true
		m.vol128 = id.VolumeSerialNumber
		m.id128 = id.FileID
	}
	var std winFileStandardInfo
	if err := windows.GetFileInformationByHandleEx(
		h,
		windows.FileStandardInfo,
		(*byte)(unsafe.Pointer(&std)),
		uint32(unsafe.Sizeof(std)),
	); err == nil {
		m.hasStd = true
		m.deletePending = std.DeletePending != 0
		m.nlinks = std.NumberOfLinks
		if std.Directory != 0 {
			m.isDir = true
		}
	}
	return m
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
	p16, err := windows.UTF16PtrFromString(winLongPath(path))
	if err != nil {
		return true
	}
	if mu != nil {
		mu.RLock()
		defer mu.RUnlock()
	}
	for range maxClaimProbeRetries {
		h, err := windows.CreateFile(
			p16,
			windows.GENERIC_READ,
			windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
			nil,
			windows.OPEN_EXISTING,
			windows.FILE_ATTRIBUTE_NORMAL|windows.FILE_FLAG_OPEN_REPARSE_POINT,
			0,
		)
		if err != nil {
			if isWinClaimAbsent(err) {
				return false
			}
			return true
		}

		if !checkWinProbeRegular(h) {
			_ = windows.CloseHandle(h)
			return true
		}

		ov := windows.Overlapped{
			Offset:     claimProbeOffsetLow,
			OffsetHigh: claimProbeOffsetHigh,
		}
		if err := windows.LockFileEx(h, windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &ov); err != nil {
			_ = windows.CloseHandle(h)
			return true
		}

		// Read handle metadata AFTER acquiring the shared lock so delete-pending,
		// POSIX-unlinked (NumberOfLinks == 0), and 128-bit FileIdInfo reflect
		// the post-lock state of h.
		lockedMeta := readWinHandleMeta(h)

		var (
			pathAbsent bool
			pathErr    bool
			pathMeta   winHandleMeta
		)
		ph, err := windows.CreateFile(
			p16,
			windows.FILE_READ_ATTRIBUTES,
			windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
			nil,
			windows.OPEN_EXISTING,
			windows.FILE_ATTRIBUTE_NORMAL|windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT,
			0,
		)
		if err != nil {
			pathAbsent = isWinClaimAbsent(err)
			pathErr = !pathAbsent
		} else {
			pathMeta = readWinHandleMeta(ph)
			_ = windows.CloseHandle(ph)
		}

		outcome := classifyWinLockedPair(lockedMeta, pathAbsent, pathErr, pathMeta)
		unlockAndCloseWinClaimProbe(h)
		switch outcome {
		case winClaimUnheld:
			return false
		case winClaimUndecided:
			return true
		case winClaimRetry:
			continue
		}
	}
	return true
}
