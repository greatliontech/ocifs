package oci

// IsGzipMagic reports whether hdr begins with the 2-byte gzip header magic
// (0x1f 0x8b).
func IsGzipMagic(hdr []byte) bool {
	return len(hdr) >= 2 && hdr[0] == 0x1f && hdr[1] == 0x8b
}

// IsZstdMagic reports whether hdr begins with a 4-byte Zstandard frame
// magic (28 b5 2f fd) or skippable frame magic (50..5f 2a 4d 18).
func IsZstdMagic(hdr []byte) bool {
	if len(hdr) < 4 {
		return false
	}
	if hdr[0] == 0x28 && hdr[1] == 0xb5 && hdr[2] == 0x2f && hdr[3] == 0xfd {
		return true
	}
	return (hdr[0]&0xf0) == 0x50 && hdr[1] == 0x2a && hdr[2] == 0x4d && hdr[3] == 0x18
}

// IsTarHeaderBlock reports whether hdr begins with a non-zero 512-byte tar
// header block carrying a positive octal checksum in hdr[148:156] that
// matches either the unsigned (POSIX) or signed (legacy Sun) byte sum of
// hdr[:512] with hdr[148:156] treated as eight ASCII space (' ') bytes.
func IsTarHeaderBlock(hdr []byte) bool {
	if len(hdr) < 512 {
		return false
	}
	field := hdr[148:156]
	start := 0
	for start < len(field) && (field[start] == ' ' || field[start] == 0) {
		start++
	}
	end := len(field)
	for end > start && (field[end-1] == ' ' || field[end-1] == 0) {
		end--
	}
	for i := start; i < end; i++ {
		if field[i] == 0 {
			end = i
			break
		}
	}
	if start == end {
		return false
	}
	var want int64
	for i := start; i < end; i++ {
		c := field[i]
		if c < '0' || c > '7' {
			return false
		}
		want = want*8 + int64(c-'0')
	}
	if want <= 0 {
		return false
	}
	var unsigned, signed int64
	for i := 0; i < 512; i++ {
		c := hdr[i]
		if i >= 148 && i < 156 {
			c = ' '
		}
		unsigned += int64(c)
		signed += int64(int8(c))
	}
	return want == unsigned || want == signed
}
