package scratchtest

import (
	"errors"
	"slices"
	"testing"
)

type constErr string

func (e constErr) Error() string { return string(e) }

const errScratchCause constErr = "lock acquisition timed out"

func TestErrorFormattingAndUnwrap(t *testing.T) {
	var nilErr *Error
	if nilErr.Error() != "scratchtest: <nil>" || nilErr.Unwrap() != nil {
		t.Fatalf("nil Error = %q / %v", nilErr.Error(), nilErr.Unwrap())
	}

	cases := []struct {
		err      *Error
		wantStr  string
		wantWrap error
	}{
		{
			err:      &Error{Op: "hold", Path: ".scratch/tier/1", Err: errScratchCause, detail: "held by another process"},
			wantStr:  "scratchtest: hold .scratch/tier/1: held by another process: lock acquisition timed out",
			wantWrap: errScratchCause,
		},
		{
			err:      &Error{Op: "reap", Path: ".scratch/tier/1", Remaining: []string{"/mnt/a", "/mnt/b"}},
			wantStr:  "scratchtest: reap .scratch/tier/1: remaining mounts [/mnt/a, /mnt/b]",
			wantWrap: nil,
		},
		{
			err:      &Error{Op: "detach", Path: "/mnt/a", Err: errScratchCause, detail: "fusermount: entry not found"},
			wantStr:  "scratchtest: detach /mnt/a: fusermount: entry not found: lock acquisition timed out",
			wantWrap: errScratchCause,
		},
		{
			err:      &Error{Path: ".scratch/tier/2", Err: errScratchCause},
			wantStr:  "scratchtest: .scratch/tier/2: lock acquisition timed out",
			wantWrap: errScratchCause,
		},
		{
			err:      &Error{Op: "reap", detail: "mount table unreadable"},
			wantStr:  "scratchtest: reap: mount table unreadable",
			wantWrap: nil,
		},
	}

	for _, tc := range cases {
		if got := tc.err.Error(); got != tc.wantStr {
			t.Fatalf("Error() = %q, want %q", got, tc.wantStr)
		}
		var asErr *Error
		if !errors.As(tc.err, &asErr) || asErr.Op != tc.err.Op || asErr.Path != tc.err.Path || !slices.Equal(asErr.Remaining, tc.err.Remaining) {
			t.Fatalf("errors.As(*Error) mismatch: %+v", asErr)
		}
		if tc.wantWrap != nil && !errors.Is(tc.err, tc.wantWrap) {
			t.Fatalf("errors.Is(%v, %v) = false", tc.err, tc.wantWrap)
		}
	}
}
