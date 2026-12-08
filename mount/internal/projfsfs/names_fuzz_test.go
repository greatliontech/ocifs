package projfsfs

import (
	"strings"
	"testing"
	"unicode/utf16"
)

func FuzzValidName(f *testing.F) {
	for _, seed := range []string{
		"",
		".",
		"..",
		"normal.txt",
		"CON",
		"con.txt",
		"prn.tar.gz",
		"AUX",
		"nul",
		"COM0",
		"com9.log",
		"LPT1",
		"lpt9.dat",
		"com10",
		"trail.",
		"trail ",
		"a/b",
		"a\\b",
		"a:b",
		"a*b",
		"a?b",
		"a\"b",
		"a<b",
		"a>b",
		"a|b",
		"ctrl\x00x",
		"ctrl\x1fx",
		strings.Repeat("a", 255),
		strings.Repeat("a", 256),
		strings.Repeat("😀", 127),
		strings.Repeat("😀", 128),
	} {
		f.Add(seed)
	}

	oracleValid := func(name string) bool {
		if name == "" {
			return false
		}
		for i := 0; i < len(name); i++ {
			c := name[i]
			if c < 0x20 || strings.ContainsRune(`<>:"/\|?*`, rune(c)) {
				return false
			}
		}
		if last := name[len(name)-1]; last == '.' || last == ' ' {
			return false
		}
		if len(utf16.Encode([]rune(name))) > 255 {
			return false
		}
		seg, _, _ := strings.Cut(name, ".")
		switch strings.ToLower(seg) {
		case "con", "prn", "aux", "nul",
			"com0", "com1", "com2", "com3", "com4", "com5", "com6", "com7", "com8", "com9",
			"lpt0", "lpt1", "lpt2", "lpt3", "lpt4", "lpt5", "lpt6", "lpt7", "lpt8", "lpt9":
			return false
		}
		return true
	}

	f.Fuzz(func(t *testing.T, name string) {
		got := ValidName(name)
		want := oracleValid(name)
		if got != want {
			t.Fatalf("ValidName(%q) = %v, want %v", name, got, want)
		}
	})
}
