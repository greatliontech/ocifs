package store

type winClaimVerifyOutcome uint8

const (
	winClaimUnheld winClaimVerifyOutcome = iota
	winClaimRetry
	winClaimUndecided
)

type winHandleMeta struct {
	hasStd        bool
	deletePending bool
	nlinks        uint32
	isReparse     bool
	isDir         bool

	hasID128 bool
	vol128   uint64
	id128    [16]byte

	hasBasic bool
	volBasic uint32
	idxHigh  uint32
	idxLow   uint32
}

// sameWinHandleIdentity reports whether two open Windows file handles refer
// to the exact same on-disk file, preferring 128-bit FileIdInfo (required on
// ReFS where 64-bit file indices saturate to 0xFFFFFFFF:0xFFFFFFFF) and
// rejecting zero or FILE_INVALID_FILE_ID sentinels on the 64-bit fallback.
func sameWinHandleIdentity(a, b winHandleMeta) bool {
	if a.hasID128 && b.hasID128 {
		if a.vol128 == 0 && a.id128 == ([16]byte{}) {
			return false
		}
		return a.vol128 == b.vol128 && a.id128 == b.id128
	}
	if a.hasBasic && b.hasBasic {
		if (a.idxHigh == 0xFFFFFFFF && a.idxLow == 0xFFFFFFFF) ||
			(a.volBasic == 0 && a.idxHigh == 0 && a.idxLow == 0) {
			return false
		}
		return a.volBasic == b.volBasic && a.idxHigh == b.idxHigh && a.idxLow == b.idxLow
	}
	return false
}

func winHandleInvalidOrTypeMismatch(m winHandleMeta) bool {
	return (!m.hasStd && !m.hasBasic) || m.isReparse || m.isDir
}

func winHandleUnlinked(m winHandleMeta) bool {
	return (m.hasStd && m.deletePending) || m.nlinks == 0
}

// classifyWinLockedPair classifies a shared-locked Windows probe handle
// paired against a freshly opened metadata handle at the same path. Unlinked,
// delete-pending, absent, or mismatched handles always retry from top-of-loop
// OPEN_EXISTING so a retired lock replaced by a live successor lock can never
// be misjudged unheld.
func classifyWinLockedPair(lockedMeta winHandleMeta, pathAbsent, pathErr bool, pathMeta winHandleMeta) winClaimVerifyOutcome {
	if winHandleInvalidOrTypeMismatch(lockedMeta) {
		return winClaimUndecided
	}
	if winHandleUnlinked(lockedMeta) {
		return winClaimRetry
	}
	if pathAbsent {
		return winClaimRetry
	}
	if pathErr || winHandleInvalidOrTypeMismatch(pathMeta) {
		return winClaimUndecided
	}
	if winHandleUnlinked(pathMeta) {
		return winClaimRetry
	}
	if !sameWinHandleIdentity(lockedMeta, pathMeta) {
		return winClaimRetry
	}
	return winClaimUnheld
}
