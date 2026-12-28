package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/static"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/greatliontech/ocifs"
)

const (
	errSyntheticLeaf cliError = "synthetic leaf cause"
	errBrokenPipe    cliError = "broken stdout pipe"
	errBrokenStdin   cliError = "broken stdin stream"
)

// TestCLIErrorFormatting is the single dedicated Error() projection unit test
// covering every usageErrorKind arm of *cliUsageError and both coordinate arms
// of *cliOpError.
func TestCLIErrorFormatting(t *testing.T) {
	cases := []struct {
		err  *cliUsageError
		want string
	}{
		{
			err:  &cliUsageError{kind: usageErrFlag, cmd: "ocifs pull", err: errSyntheticLeaf},
			want: "ocifs pull: synthetic leaf cause",
		},
		{
			err:  &cliUsageError{kind: usageErrFlag, err: errSyntheticLeaf},
			want: "synthetic leaf cause",
		},
		{
			err:  &cliUsageError{kind: usageErrFlag},
			want: "invalid flag",
		},
		{
			err:  &cliUsageError{kind: usageErrUnknownCommand, cmd: "ocifs", value: "bogus"},
			want: `ocifs: unknown command "bogus"`,
		},
		{
			err:  &cliUsageError{kind: usageErrUnknownCommand, value: "bogus"},
			want: `unknown command "bogus"`,
		},
		{
			err:  &cliUsageError{kind: usageErrNoArgs, cmd: "ocifs gc", got: 2},
			want: "ocifs gc accepts no positional arguments (got 2)",
		},
		{
			err:  &cliUsageError{kind: usageErrExactArgs, cmd: "ocifs pull", min: 1, max: 1, got: 0},
			want: "ocifs pull requires 1 argument(s) (got 0)",
		},
		{
			err:  &cliUsageError{kind: usageErrRangeArgs, cmd: "ocifs export", min: 1, max: 2, got: 3},
			want: "ocifs export accepts between 1 and 2 argument(s) (got 3)",
		},
		{
			err:  &cliUsageError{kind: usageErrMinArgs, cmd: "ocifs rm ref", min: 1, got: 0},
			want: "ocifs rm ref requires at least 1 argument(s) (got 0)",
		},
		{
			err:  &cliUsageError{kind: usageErrEmptyValue, flag: "--workdir"},
			want: "--workdir must not be empty",
		},
		{
			err:  &cliUsageError{kind: usageErrInvalidChoice, flag: "--policy", value: "maybe"},
			want: `invalid --policy value "maybe"`,
		},
		{
			err:  &cliUsageError{kind: usageErrMutuallyExclusive, flag: "--upper and --upper-dir"},
			want: "--upper and --upper-dir cannot be combined",
		},
		{
			err:  &cliUsageError{kind: usageErrMissingRequired, cmd: "ocifs rm", flag: "subcommand"},
			want: "ocifs rm: missing required subcommand",
		},
		{
			err:  &cliUsageError{kind: usageErrMissingRequired, flag: "--output"},
			want: "missing required --output",
		},
		{
			err:  &cliUsageError{kind: usageErrInvalidKeyValue, flag: "--label", value: "bad"},
			want: `invalid --label "bad": expected KEY=VALUE with non-empty KEY`,
		},
		{
			err:  &cliUsageError{kind: usageErrInvalidDigest, flag: "--digest", value: "sha256:zz", err: errSyntheticLeaf},
			want: `invalid --digest digest "sha256:zz"`,
		},
		{
			err:  &cliUsageError{kind: usageErrInvalidPlatform, flag: "--platform", value: "BAD"},
			want: `invalid --platform platform "BAD"`,
		},
		{
			err:  &cliUsageError{kind: usageErrBuildSpec, value: "mode", err: errSyntheticLeaf},
			want: "invalid build spec (mode): synthetic leaf cause",
		},
		{
			err:  &cliUsageError{kind: usageErrBuildSpec, err: errSyntheticLeaf},
			want: "invalid build spec: synthetic leaf cause",
		},
		{
			err:  &cliUsageError{kind: usageErrBuildSpec, value: "trailing JSON value"},
			want: "invalid build spec: trailing JSON value",
		},
		{
			err:  &cliUsageError{kind: usageErrorKind(255)},
			want: "invalid cli usage",
		},
	}

	for _, tc := range cases {
		if !errors.Is(tc.err, errUsage) {
			t.Fatalf("%+v did not match errUsage", tc.err)
		}
		if got := tc.err.Error(); got != tc.want {
			t.Fatalf("Error() = %q, want %q", got, tc.want)
		}
		if tc.err.err != nil && !errors.Is(tc.err, errSyntheticLeaf) {
			t.Fatalf("Unwrap() on %+v lost synthetic leaf cause", tc.err)
		}
	}

	opWithPath := &cliOpError{op: "read build spec", path: "/tmp/spec.json", err: errSyntheticLeaf}
	if got := opWithPath.Error(); got != "read build spec /tmp/spec.json: synthetic leaf cause" {
		t.Fatalf("cliOpError with path = %q", got)
	}
	if !errors.Is(opWithPath, errSyntheticLeaf) {
		t.Fatal("cliOpError Unwrap failed")
	}

	opNoPath := &cliOpError{op: "getwd", err: errSyntheticLeaf}
	if got := opNoPath.Error(); got != "getwd: synthetic leaf cause" {
		t.Fatalf("cliOpError without path = %q", got)
	}
}

func executeForTypedError(t *testing.T, env cliEnv, args ...string) error {
	t.Helper()
	var outBuf, errBuf bytes.Buffer
	env.stdout = &outBuf
	env.stderr = &errBuf
	root := newRootCmd(env)
	root.SetArgs(args)
	return root.ExecuteContext(t.Context())
}

// TestUsageErrorMatrixExit2 audits every usageErrorKind emission site across
// all subcommands, asserting errors.Is(err, errUsage), exact usageErrorKind via
// errors.As, and exit code 2 from runCLI.
func TestUsageErrorMatrixExit2(t *testing.T) {
	h := newHarness(t)

	type faultCase struct {
		name     string
		stdin    string
		envVars  map[string]string
		args     []string
		wantKind usageErrorKind
	}

	cases := []faultCase{
		// 1. usageErrFlag
		{name: "root-unknown-flag", args: []string{"--unknown-flag"}, wantKind: usageErrFlag},
		{name: "subcmd-unknown-flag", args: []string{"pull", "--bogus-flag"}, wantKind: usageErrFlag},

		// 2. usageErrUnknownCommand
		{name: "root-unknown-cmd", args: []string{"bogus"}, wantKind: usageErrUnknownCommand},
		{name: "rm-unknown-cmd", args: []string{"rm", "bogus"}, wantKind: usageErrUnknownCommand},
		{name: "layout-unknown-cmd", args: []string{"layout", "bogus"}, wantKind: usageErrUnknownCommand},
		{name: "help-unknown-cmd", args: []string{"help", "bogus"}, wantKind: usageErrUnknownCommand},
		{name: "help-rm-unknown-cmd", args: []string{"help", "rm", "bogus"}, wantKind: usageErrUnknownCommand},

		// 3. usageErrNoArgs
		{name: "root-version-extra-arg", args: []string{"--version", "extra"}, wantKind: usageErrNoArgs},
		{name: "version-extra-arg", args: []string{"version", "extra"}, wantKind: usageErrNoArgs},
		{name: "gc-extra-arg", args: []string{"gc", "extra"}, wantKind: usageErrNoArgs},
		{name: "rm-all-extra-arg", args: []string{"rm", "all", "extra"}, wantKind: usageErrNoArgs},
		{name: "build-extra-arg", args: []string{"build", "extra"}, wantKind: usageErrNoArgs},

		// 4. usageErrExactArgs
		{name: "pull-0-args", args: []string{"pull"}, wantKind: usageErrExactArgs},
		{name: "resolve-0-args", args: []string{"resolve"}, wantKind: usageErrExactArgs},
		{name: "load-0-args", args: []string{"load"}, wantKind: usageErrExactArgs},
		{name: "save-1-arg", args: []string{"save", "only-src"}, wantKind: usageErrExactArgs},
		{name: "archive-0-args", args: []string{"archive"}, wantKind: usageErrExactArgs},
		{name: "report-0-args", args: []string{"report"}, wantKind: usageErrExactArgs},
		{name: "commit-0-args", args: []string{"commit"}, wantKind: usageErrExactArgs},
		{name: "layout-verify-0-args", args: []string{"layout", "verify"}, wantKind: usageErrExactArgs},
		{name: "push-1-arg", args: []string{"push", "only-src"}, wantKind: usageErrExactArgs},
		{name: "tags-0-args", args: []string{"tags"}, wantKind: usageErrExactArgs},
		{name: "carriers-0-args", args: []string{"carriers"}, wantKind: usageErrExactArgs},
		{name: "completion-0-args", args: []string{"completion"}, wantKind: usageErrExactArgs},

		// 5. usageErrRangeArgs
		{name: "ls-2-args", args: []string{"ls", "refs", "images"}, wantKind: usageErrRangeArgs},
		{name: "export-0-args", args: []string{"export"}, wantKind: usageErrRangeArgs},
		{name: "export-3-args", args: []string{"export", "a", "b", "c"}, wantKind: usageErrRangeArgs},
		{name: "mount-0-args", args: []string{"mount"}, wantKind: usageErrRangeArgs},
		{name: "mount-3-args", args: []string{"mount", "a", "b", "c"}, wantKind: usageErrRangeArgs},

		// 6. usageErrMinArgs
		{name: "rm-ref-0-args", args: []string{"rm", "ref"}, wantKind: usageErrMinArgs},
		{name: "rm-image-0-args", args: []string{"rm", "image"}, wantKind: usageErrMinArgs},
		{name: "rm-upper-0-args", args: []string{"rm", "upper"}, wantKind: usageErrMinArgs},

		// 7. usageErrEmptyValue
		{name: "empty-workdir-flag", args: []string{"gc", "-w", "   "}, wantKind: usageErrEmptyValue},
		{name: "whitespace-workdir-env", envVars: map[string]string{"OCIFS_WORKDIR": "  \t "}, args: []string{"gc"}, wantKind: usageErrEmptyValue},
		{name: "pull-empty-ref", args: []string{"pull", "  "}, wantKind: usageErrEmptyValue},
		{name: "resolve-empty-ref", args: []string{"resolve", ""}, wantKind: usageErrEmptyValue},
		{name: "load-empty-path", args: []string{"load", " "}, wantKind: usageErrEmptyValue},
		{name: "save-empty-source", args: []string{"save", "", "out"}, wantKind: usageErrEmptyValue},
		{name: "save-empty-dir", args: []string{"save", "reg.io/a:v1", " "}, wantKind: usageErrEmptyValue},
		{name: "rm-ref-empty", args: []string{"rm", "ref", ""}, wantKind: usageErrEmptyValue},
		{name: "rm-image-empty", args: []string{"rm", "image", " "}, wantKind: usageErrEmptyValue},
		{name: "rm-upper-empty", args: []string{"rm", "upper", ""}, wantKind: usageErrEmptyValue},
		{name: "export-empty-ref", args: []string{"export", ""}, wantKind: usageErrEmptyValue},
		{name: "export-empty-target", args: []string{"export", "reg.io/a:v1", "  "}, wantKind: usageErrEmptyValue},
		{name: "archive-empty-ref", args: []string{"archive", "", "-o", "a.tar"}, wantKind: usageErrEmptyValue},
		{name: "archive-empty-output", args: []string{"archive", "reg.io/a:v1", "-o", " "}, wantKind: usageErrEmptyValue},
		{name: "mount-empty-ref", args: []string{"mount", ""}, wantKind: usageErrEmptyValue},
		{name: "mount-empty-target", args: []string{"mount", "reg.io/a:v1", " "}, wantKind: usageErrEmptyValue},
		{name: "mount-empty-id", args: []string{"mount", "reg.io/a:v1", "--id", " "}, wantKind: usageErrEmptyValue},
		{name: "mount-empty-upper", args: []string{"mount", "reg.io/a:v1", "--upper", ""}, wantKind: usageErrEmptyValue},
		{name: "mount-empty-upper-dir", args: []string{"mount", "reg.io/a:v1", "--upper-dir", " "}, wantKind: usageErrEmptyValue},
		{name: "mount-empty-extra-dir", args: []string{"mount", "reg.io/a:v1", "-e", " "}, wantKind: usageErrEmptyValue},
		{name: "report-empty-id", args: []string{"report", " "}, wantKind: usageErrEmptyValue},
		{name: "commit-empty-ref", args: []string{"commit", "", "--upper", "u"}, wantKind: usageErrEmptyValue},
		{name: "commit-empty-upper", args: []string{"commit", "reg.io/a:v1", "--upper", " "}, wantKind: usageErrEmptyValue},
		{name: "commit-empty-upper-dir", args: []string{"commit", "reg.io/a:v1", "--upper-dir", ""}, wantKind: usageErrEmptyValue},
		{name: "build-empty-file", args: []string{"build", "-f", " "}, wantKind: usageErrEmptyValue},
		{name: "build-empty-platform", args: []string{"build", "--platform", ""}, wantKind: usageErrEmptyValue},
		{name: "build-empty-compression", args: []string{"build", "--platform", "linux/amd64", "--compression", " "}, wantKind: usageErrEmptyValue},
		{name: "build-empty-base", args: []string{"build", "--platform", "linux/amd64", "--base", " "}, wantKind: usageErrEmptyValue},
		{name: "build-empty-layer", args: []string{"build", "--platform", "linux/amd64", "--layer", ""}, wantKind: usageErrEmptyValue},
		{name: "build-empty-layout", args: []string{"build", "--platform", "linux/amd64", "--layout", " "}, wantKind: usageErrEmptyValue},
		{name: "build-empty-push", args: []string{"build", "--platform", "linux/amd64", "--push", ""}, wantKind: usageErrEmptyValue},
		{name: "layout-verify-empty", args: []string{"layout", "verify", " "}, wantKind: usageErrEmptyValue},
		{name: "push-empty-src", args: []string{"push", "", "reg.io/a:v1"}, wantKind: usageErrEmptyValue},
		{name: "push-empty-tag", args: []string{"push", "src", " "}, wantKind: usageErrEmptyValue},
		{name: "tags-empty-repo", args: []string{"tags", " "}, wantKind: usageErrEmptyValue},
		{name: "carriers-empty-ref", args: []string{"carriers", ""}, wantKind: usageErrEmptyValue},
		{name: "carriers-empty-digest", args: []string{"carriers", "reg.io/a:v1", "--digest", " "}, wantKind: usageErrEmptyValue},

		// 8. usageErrInvalidChoice
		{name: "pull-bad-policy", args: []string{"pull", "reg.io/a:v1", "--policy", "sometimes"}, wantKind: usageErrInvalidChoice},
		{name: "resolve-bad-policy", args: []string{"resolve", "reg.io/a:v1", "--policy", "bogus"}, wantKind: usageErrInvalidChoice},
		{name: "ls-bad-section", args: []string{"ls", "blobs"}, wantKind: usageErrInvalidChoice},
		{name: "archive-bad-format", args: []string{"archive", "reg.io/a:v1", "-o", "out.tar", "--format", "tar.xz"}, wantKind: usageErrInvalidChoice},
		{name: "build-bad-compression-flag", args: []string{"build", "--platform", "linux/amd64", "--compression", "lz4"}, wantKind: usageErrInvalidChoice},
		{name: "build-bad-compression-spec", stdin: `{"compression":"lz4","platforms":{"linux/amd64":{}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrInvalidChoice},
		{name: "build-bad-push-tag", args: []string{"build", "--platform", "linux/amd64", "--push", "badtag"}, wantKind: usageErrInvalidChoice},
		{name: "build-local-push-tag", args: []string{"build", "--platform", "linux/amd64", "--push", "ocifs.local/app:v1"}, wantKind: usageErrInvalidChoice},
		{name: "push-bad-from", args: []string{"push", "src", "reg.io/a:v1", "--from", "tarball"}, wantKind: usageErrInvalidChoice},
		{name: "completion-bad-shell", args: []string{"completion", "tcsh"}, wantKind: usageErrInvalidChoice},

		// 9. usageErrMutuallyExclusive
		{name: "archive-stdout-and-json", args: []string{"archive", "reg.io/a:v1", "-o", "-", "--json"}, wantKind: usageErrMutuallyExclusive},
		{name: "mount-both-uppers", args: []string{"mount", "reg.io/a:v1", "--upper", "a", "--upper-dir", "b"}, wantKind: usageErrMutuallyExclusive},
		{name: "commit-both-uppers", args: []string{"commit", "reg.io/a:v1", "--upper", "a", "--upper-dir", "b"}, wantKind: usageErrMutuallyExclusive},
		{name: "push-layout-with-platform", args: []string{"push", "./dir", "reg.io/a:v1", "--from", "layout", "--platform", "linux/amd64"}, wantKind: usageErrMutuallyExclusive},
		{name: "push-layout-with-policy", args: []string{"push", "./dir", "reg.io/a:v1", "--from", "layout", "--policy", "never"}, wantKind: usageErrMutuallyExclusive},
		{name: "push-layout-with-workdir", args: []string{"push", "./dir", "reg.io/a:v1", "--from", "layout", "-w", "/tmp/store"}, wantKind: usageErrMutuallyExclusive},
		{name: "push-auto-layout-with-policy", args: []string{"push", "./dir", "reg.io/a:v1", "--policy", "never"}, wantKind: usageErrMutuallyExclusive},
		{name: "build-both-entrypoint-and-clear", args: []string{"build", "--platform", "linux/amd64", "--entrypoint", "/bin/x", "--clear-entrypoint"}, wantKind: usageErrMutuallyExclusive},
		{name: "build-both-cmd-and-clear", args: []string{"build", "--platform", "linux/amd64", "--cmd", "--flag", "--clear-cmd"}, wantKind: usageErrMutuallyExclusive},
		{name: "build-workdir-without-load", args: []string{"build", "--platform", "linux/amd64", "-w", "/tmp/store"}, wantKind: usageErrMutuallyExclusive},
		{name: "build-spec-both-base-ref-and-layout", stdin: `{"platforms":{"linux/amd64":{"base":{"ref":"reg.io/a@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","layout":"./l"}}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrMutuallyExclusive},

		// 10. usageErrMissingRequired
		{name: "rm-no-subcmd", args: []string{"rm"}, wantKind: usageErrMissingRequired},
		{name: "layout-no-subcmd", args: []string{"layout"}, wantKind: usageErrMissingRequired},
		{name: "archive-no-output", args: []string{"archive", "reg.io/a:v1"}, wantKind: usageErrMissingRequired},
		{name: "commit-no-upper", args: []string{"commit", "reg.io/a:v1"}, wantKind: usageErrMissingRequired},
		{name: "build-no-file-no-platform", args: []string{"build"}, wantKind: usageErrMissingRequired},
		{name: "build-spec-empty-platforms", stdin: `{}`, args: []string{"build", "-f", "-"}, wantKind: usageErrMissingRequired},
		{name: "build-executable-without-layer", args: []string{"build", "--platform", "linux/amd64", "--executable", "/bin/x"}, wantKind: usageErrMissingRequired},
		{name: "build-force-without-push", args: []string{"build", "--platform", "linux/amd64", "--force"}, wantKind: usageErrMissingRequired},

		// 11. usageErrInvalidKeyValue
		{name: "build-bad-label-no-eq", args: []string{"build", "--platform", "linux/amd64", "--label", "NOEQUALS"}, wantKind: usageErrInvalidKeyValue},
		{name: "build-bad-label-empty-key", args: []string{"build", "--platform", "linux/amd64", "--label", "=val"}, wantKind: usageErrInvalidKeyValue},
		{name: "build-bad-label-nul", args: []string{"build", "--platform", "linux/amd64", "--label", "k=v\x00x"}, wantKind: usageErrInvalidKeyValue},
		{name: "build-bad-annotation", args: []string{"build", "--platform", "linux/amd64", "--annotation", "NOEQUALS"}, wantKind: usageErrInvalidKeyValue},
		{name: "build-bad-annotation-nul", args: []string{"build", "--platform", "linux/amd64", "--annotation", "k=v\x00x"}, wantKind: usageErrInvalidKeyValue},
		{name: "build-bad-env-no-eq", args: []string{"build", "--platform", "linux/amd64", "--env", "NOEQUALS"}, wantKind: usageErrInvalidKeyValue},
		{name: "build-bad-env-empty-key", args: []string{"build", "--platform", "linux/amd64", "--env", "=val"}, wantKind: usageErrInvalidKeyValue},
		{name: "build-bad-env-newline", args: []string{"build", "--platform", "linux/amd64", "--env", "K=line1\nline2"}, wantKind: usageErrInvalidKeyValue},
		{name: "build-bad-env-nul", args: []string{"build", "--platform", "linux/amd64", "--env", "K=a\x00b"}, wantKind: usageErrInvalidKeyValue},

		// 12. usageErrInvalidDigest
		{name: "rm-image-bad-digest", args: []string{"rm", "image", "reg.io/a:v1"}, wantKind: usageErrInvalidDigest},
		{name: "carriers-bad-digest-syntax", args: []string{"carriers", "reg.io/a:v1", "--digest", "not-a-digest"}, wantKind: usageErrInvalidDigest},
		{name: "carriers-uppercase-sha256", args: []string{"carriers", "reg.io/a:v1", "--digest", "sha256:" + strings.Repeat("A", 64)}, wantKind: usageErrInvalidDigest},
		{name: "carriers-short-sha256", args: []string{"carriers", "reg.io/a:v1", "--digest", "sha256:abcd"}, wantKind: usageErrInvalidDigest},
		{name: "carriers-short-sha512", args: []string{"carriers", "reg.io/a:v1", "--digest", "sha512:abcd"}, wantKind: usageErrInvalidDigest},
		{name: "carriers-unsupported-algo", args: []string{"carriers", "reg.io/a:v1", "--digest", "md5:0123456789abcdef0123456789abcdef"}, wantKind: usageErrInvalidDigest},
		{name: "build-tag-base-instead-of-digest", args: []string{"build", "--platform", "linux/amd64", "--base", "reg.io/a:latest"}, wantKind: usageErrInvalidDigest},
		{name: "build-local-base-digest", args: []string{"build", "--platform", "linux/amd64", "--base", "ocifs.local/x@sha256:" + strings.Repeat("a", 64)}, wantKind: usageErrInvalidDigest},
		{name: "build-spec-bad-base-ref", stdin: `{"platforms":{"linux/amd64":{"base":{"ref":"reg.io/a:latest"}}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrInvalidDigest},
		{name: "build-spec-local-base-ref", stdin: `{"platforms":{"linux/amd64":{"base":{"ref":"ocifs.local/x@sha256:` + strings.Repeat("a", 64) + `"}}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrInvalidDigest},
		{name: "build-spec-bad-base-string", stdin: `{"platforms":{"linux/amd64":{"base":"reg.io/a:latest"}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrInvalidDigest},
		{name: "build-spec-local-base-string", stdin: `{"platforms":{"linux/amd64":{"base":"ocifs.local/x@sha256:` + strings.Repeat("a", 64) + `"}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrInvalidDigest},

		// 13. usageErrInvalidPlatform
		{name: "pull-single-segment-platform", args: []string{"pull", "reg.io/a:v1", "--platform", "linux"}, wantKind: usageErrInvalidPlatform},
		{name: "pull-four-segment-platform", args: []string{"pull", "reg.io/a:v1", "--platform", "linux/amd64/v1/extra"}, wantKind: usageErrInvalidPlatform},
		{name: "pull-empty-variant-platform", args: []string{"pull", "reg.io/a:v1", "--platform", "linux/arm/"}, wantKind: usageErrInvalidPlatform},
		{name: "pull-uppercase-platform", args: []string{"pull", "reg.io/a:v1", "--platform", "Linux/amd64"}, wantKind: usageErrInvalidPlatform},
		{name: "save-bad-platform", args: []string{"save", "reg.io/a:v1", "out", "--platform", "BAD"}, wantKind: usageErrInvalidPlatform},
		{name: "export-bad-platform", args: []string{"export", "reg.io/a:v1", "--platform", "BAD"}, wantKind: usageErrInvalidPlatform},
		{name: "archive-bad-platform", args: []string{"archive", "reg.io/a:v1", "-o", "out.tar", "--platform", "BAD"}, wantKind: usageErrInvalidPlatform},
		{name: "mount-bad-platform", args: []string{"mount", "reg.io/a:v1", "--platform", "BAD"}, wantKind: usageErrInvalidPlatform},
		{name: "commit-bad-platform", args: []string{"commit", "reg.io/a:v1", "--upper", "u", "--platform", "BAD"}, wantKind: usageErrInvalidPlatform},
		{name: "push-store-bad-platform", args: []string{"push", "reg.io/a:v1", "reg.io/b:v1", "--from", "store", "--platform", "BAD"}, wantKind: usageErrInvalidPlatform},
		{name: "build-flag-bad-platform", args: []string{"build", "--platform", "BAD"}, wantKind: usageErrInvalidPlatform},
		{name: "build-spec-bad-platform-key", stdin: `{"platforms":{"LINUX/AMD64":{}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrInvalidPlatform},

		// 14. usageErrBuildSpec
		{name: "build-duplicate-platform", args: []string{"build", "--platform", "linux/amd64", "--platform", "linux/amd64"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-empty-stdin", stdin: ``, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-malformed-json", stdin: `{bad`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-unknown-field", stdin: `{"unknown_field":true,"platforms":{"linux/amd64":{}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-unknown-base-field", stdin: `{"platforms":{"linux/amd64":{"base":{"bogus":"x"}}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-non-object-base", stdin: `{"platforms":{"linux/amd64":{"base":123}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-empty-base-string", stdin: `{"platforms":{"linux/amd64":{"base":""}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-whitespace-base-string", stdin: `{"platforms":{"linux/amd64":{"base":"   "}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-empty-base-object", stdin: `{"platforms":{"linux/amd64":{"base":{}}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-empty-base-ref-object", stdin: `{"platforms":{"linux/amd64":{"base":{"ref":""}}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-whitespace-base-ref-object", stdin: `{"platforms":{"linux/amd64":{"base":{"ref":"  "}}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-whitespace-base-layout-object", stdin: `{"platforms":{"linux/amd64":{"base":{"layout":"\t"}}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-both-entrypoint-and-clear", stdin: `{"config":{"entrypoint":["/bin/a"],"clear_entrypoint":true},"platforms":{"linux/amd64":{}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-both-cmd-and-clear", stdin: `{"config":{"cmd":["--a"],"clear_cmd":true},"platforms":{"linux/amd64":{}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-bad-config-env", stdin: `{"config":{"env":["NOEQUALS"]},"platforms":{"linux/amd64":{}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-platform-config-conflict", stdin: `{"platforms":{"linux/amd64":{"config":{"entrypoint":["/bin/a"],"clear_entrypoint":true}}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-negative-layer-uid", stdin: `{"platforms":{"linux/amd64":{"layers":[{"dir":"x","uid":-1}]}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-negative-layer-gid", stdin: `{"platforms":{"linux/amd64":{"layers":[{"dir":"x","gid":-1}]}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-negative-override-uid", stdin: `{"platforms":{"linux/amd64":{"layers":[{"dir":"x","overrides":{"/a":{"uid":-1}}}]}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-negative-override-gid", stdin: `{"platforms":{"linux/amd64":{"layers":[{"dir":"x","overrides":{"/a":{"gid":-1}}}]}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-trailing-json", stdin: `{"platforms":{"linux/amd64":{}}} {"extra":1}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-trailing-syntax-err", stdin: `{"platforms":{"linux/amd64":{}}} {invalid`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-empty-layer-dir", stdin: `{"platforms":{"linux/amd64":{"layers":[{"dir":"  "}]}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-empty-override-mode", stdin: `{"platforms":{"linux/amd64":{"layers":[{"dir":"x","overrides":{"a":{"mode":""}}}]}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-invalid-octal-mode", stdin: `{"platforms":{"linux/amd64":{"layers":[{"dir":"x","overrides":{"a":{"mode":"0999"}}}]}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-overflow-octal-mode", stdin: `{"platforms":{"linux/amd64":{"layers":[{"dir":"x","overrides":{"a":{"mode":"17777"}}}]}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-expose-zero", args: []string{"build", "--platform", "linux/amd64", "--expose", "0"}, wantKind: usageErrBuildSpec},
		{name: "build-expose-overflow", args: []string{"build", "--platform", "linux/amd64", "--expose", "70000"}, wantKind: usageErrBuildSpec},
		{name: "build-expose-leading-zero", args: []string{"build", "--platform", "linux/amd64", "--expose", "080"}, wantKind: usageErrBuildSpec},
		{name: "build-expose-uppercase-proto", args: []string{"build", "--platform", "linux/amd64", "--expose", "80/TCP"}, wantKind: usageErrBuildSpec},
		{name: "build-expose-empty", args: []string{"build", "--platform", "linux/amd64", "--expose", ""}, wantKind: usageErrBuildSpec},
		{name: "build-expose-space", args: []string{"build", "--platform", "linux/amd64", "--expose", "80 /tcp"}, wantKind: usageErrBuildSpec},
		{name: "build-volume-empty", args: []string{"build", "--platform", "linux/amd64", "--volume", ""}, wantKind: usageErrBuildSpec},
		{name: "build-volume-newline", args: []string{"build", "--platform", "linux/amd64", "--volume", "/data\nb"}, wantKind: usageErrBuildSpec},
		{name: "build-entrypoint-empty", args: []string{"build", "--platform", "linux/amd64", "--entrypoint", ""}, wantKind: usageErrBuildSpec},
		{name: "build-entrypoint-trailing-slash", args: []string{"build", "--platform", "linux/amd64", "--entrypoint", "/dir/"}, wantKind: usageErrBuildSpec},
		{name: "build-entrypoint-root-slash", args: []string{"build", "--platform", "linux/amd64", "--entrypoint", "/"}, wantKind: usageErrBuildSpec},
		{name: "build-entrypoint-dotdot", args: []string{"build", "--platform", "linux/amd64", "--entrypoint", "/bin/../sh"}, wantKind: usageErrBuildSpec},
		{name: "build-entrypoint-nul", args: []string{"build", "--platform", "linux/amd64", "--entrypoint", "/bin/a\x00b"}, wantKind: usageErrBuildSpec},
		{name: "build-cmd-nul", args: []string{"build", "--platform", "linux/amd64", "--cmd", "--a\x00b"}, wantKind: usageErrBuildSpec},
		{name: "build-require-entrypoint-scratch-missing", args: []string{"build", "--platform", "linux/amd64", "--require-entrypoint"}, wantKind: usageErrBuildSpec},
		{name: "build-require-entrypoint-with-clear", args: []string{"build", "--platform", "linux/amd64", "--clear-entrypoint", "--require-entrypoint"}, wantKind: usageErrBuildSpec},
		{name: "build-require-entrypoint-relative", args: []string{"build", "--platform", "linux/amd64", "--entrypoint", "sh", "--require-entrypoint"}, wantKind: usageErrBuildSpec},
		{name: "build-stop-signal-space", args: []string{"build", "--platform", "linux/amd64", "--stop-signal", "SIG TERM"}, wantKind: usageErrBuildSpec},
		{name: "build-user-newline", args: []string{"build", "--platform", "linux/amd64", "--user", "u\nb"}, wantKind: usageErrBuildSpec},
		{name: "build-working-dir-nul", args: []string{"build", "--platform", "linux/amd64", "--working-dir", "w\x00d"}, wantKind: usageErrBuildSpec},
		{name: "build-executable-relative", args: []string{"build", "--platform", "linux/amd64", "--layer", "./dir", "--executable", "bin/rel"}, wantKind: usageErrBuildSpec},
		{name: "build-executable-dir-slash", args: []string{"build", "--platform", "linux/amd64", "--layer", "./dir", "--executable", "/bin/"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-override-traversal", stdin: `{"platforms":{"linux/amd64":{"layers":[{"dir":"x","overrides":{"../etc":{"uid":0}}}]}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-override-root", stdin: `{"platforms":{"linux/amd64":{"layers":[{"dir":"x","overrides":{"/":{"uid":0}}}]}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-override-duplicate-normalized", stdin: `{"platforms":{"linux/amd64":{"layers":[{"dir":"x","overrides":{"/bin/a":{"uid":0},"bin/a":{"uid":1}}}]}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-empty-top-annotation-key", stdin: `{"annotations":{"":"v"},"platforms":{"linux/amd64":{}}}`, args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-nul-top-annotation-val", stdin: "{\"annotations\":{\"k\":\"v\\u0000\"},\"platforms\":{\"linux/amd64\":{}}}", args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-nul-config-label", stdin: "{\"config\":{\"labels\":{\"k\":\"v\\u0000\"}},\"platforms\":{\"linux/amd64\":{}}}", args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
		{name: "build-spec-nul-config-annotation", stdin: "{\"config\":{\"annotations\":{\"k\":\"v\\u0000\"}},\"platforms\":{\"linux/amd64\":{}}}", args: []string{"build", "-f", "-"}, wantKind: usageErrBuildSpec},
	}

	seenKinds := make(map[usageErrorKind]bool)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sub := h
			if tc.envVars != nil {
				sub = h.cloneWithEnv(tc.envVars)
			}
			env := sub.env
			env.stdin = strings.NewReader(tc.stdin)

			err := executeForTypedError(t, env, tc.args...)
			if !errors.Is(err, errUsage) {
				t.Fatalf("ExecuteContext(%v) err = %v, want errors.Is(errUsage)", tc.args, err)
			}
			var uerr *cliUsageError
			if !errors.As(err, &uerr) {
				t.Fatalf("ExecuteContext(%v) err = %T, want *cliUsageError", tc.args, err)
			}
			if uerr.kind != tc.wantKind {
				t.Fatalf("uerr.kind = %d, want %d (err=%v)", uerr.kind, tc.wantKind, err)
			}
			seenKinds[uerr.kind] = true

			var outBuf, errBuf bytes.Buffer
			env.stdin = strings.NewReader(tc.stdin)
			env.stdout = &outBuf
			env.stderr = &errBuf
			code := runCLI(t.Context(), env, tc.args)
			if code != 2 {
				t.Fatalf("runCLI(%v) = %d, want 2 (stderr=%q)", tc.args, code, errBuf.String())
			}
			if outBuf.Len() != 0 {
				t.Fatalf("runCLI(%v) wrote unexpected stdout %q on usage error", tc.args, outBuf.String())
			}
			if !strings.HasPrefix(errBuf.String(), "ocifs: ") {
				t.Fatalf("runCLI(%v) stderr = %q, want 'ocifs: ' prefix", tc.args, errBuf.String())
			}
		})
	}

	for kind := usageErrFlag; kind <= usageErrBuildSpec; kind++ {
		if !seenKinds[kind] {
			t.Fatalf("usageErrorKind %d was not exercised by TestUsageErrorMatrixExit2", kind)
		}
	}
}

type failingWriter struct {
	err error
}

func (f failingWriter) Write([]byte) (int, error) {
	return 0, f.err
}

type failingReader struct {
	err error
}

func (f failingReader) Read([]byte) (int, error) {
	return 0, f.err
}

type zeroFillReader struct {
	remaining int64
}

func (z *zeroFillReader) Read(p []byte) (int, error) {
	if z.remaining <= 0 {
		return 0, io.EOF
	}
	n := len(p)
	if int64(n) > z.remaining {
		n = int(z.remaining)
	}
	for i := range n {
		p[i] = ' '
	}
	z.remaining -= int64(n)
	return n, nil
}

// TestOperationalFaultMatrixExit1 verifies paired valid/fault operational
// scenarios across exit code 1 errors and non-halting ErrRejectedCarrier
// warnings.
func TestOperationalFaultMatrixExit1(t *testing.T) {
	srv, host := startLoopbackRegistry(t)
	h := newHarness(t)
	h.env.transport = srv.Client().Transport

	// 1. errNoDefaultWorkDir across linux, darwin, and windows when no workdir/home env exists.
	for _, goos := range []string{"linux", "darwin", "windows"} {
		noHome := h.cloneWithEnv(map[string]string{})
		noHome.env.goos = goos
		err := executeForTypedError(t, noHome.env, "ls")
		if !errors.Is(err, errNoDefaultWorkDir) {
			t.Fatalf("goos=%s: err=%v, want errNoDefaultWorkDir", goos, err)
		}
		if code, _, _ := noHome.run("ls"); code != 1 {
			t.Fatalf("goos=%s: exit=%d, want 1", goos, code)
		}
	}

	// 2. ErrTagTaken refusal vs --force overwrite on push and build --push.
	pushSyntheticImage(t, host+"/fault/collide:v1", "linux", "amd64", []tarEntrySpec{{name: "v1.txt", body: "one"}})
	layer2 := filepath.Join(h.rootDir, "layer2")
	if err := os.MkdirAll(layer2, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(layer2, "v2.txt"), []byte("two"), 0o644); err != nil {
		t.Fatal(err)
	}
	layout2 := filepath.Join(h.rootDir, "layout2")
	if code, _, errOut := h.run("build", "--platform", "linux/amd64", "--layer", layer2, "--layout", layout2); code != 0 {
		t.Fatalf("build layout2 failed: %s", errOut)
	}
	errCollide := executeForTypedError(t, h.env, "push", layout2, host+"/fault/collide:v1")
	if !errors.Is(errCollide, ocifs.ErrTagTaken) {
		t.Fatalf("colliding push err = %v, want ErrTagTaken", errCollide)
	}
	if code, _, _ := h.run("push", layout2, host+"/fault/collide:v1"); code != 1 {
		t.Fatalf("colliding push exit = %d, want 1", code)
	}
	if code, _, errOut := h.run("push", layout2, host+"/fault/collide:v1", "--force"); code != 0 {
		t.Fatalf("push --force failed: %s", errOut)
	}

	// 3. *ocifs.RegistryError and ocifs.ErrNotFound on missing remote reference & HTTP 500 registry.
	storeDir := filepath.Join(h.rootDir, "store")
	errMissing := executeForTypedError(t, h.env, "pull", host+"/fault/missing:v1", "-w", storeDir)
	if !errors.Is(errMissing, ocifs.ErrNotFound) || !errors.Is(errMissing, ocifs.ErrRegistry) {
		t.Fatalf("missing pull err = %v, want ErrNotFound & ErrRegistry", errMissing)
	}
	var regErr *ocifs.RegistryError
	if !errors.As(errMissing, &regErr) || regErr.StatusCode != http.StatusNotFound {
		t.Fatalf("missing pull RegistryError = %+v, want HTTP 404", regErr)
	}
	if code, _, _ := h.run("pull", host+"/fault/missing:v1", "-w", storeDir); code != 1 {
		t.Fatalf("missing pull exit = %d, want 1", code)
	}

	// Registry returning HTTP 500 with sensitive body: ensure body never leaks to stderr.
	secretToken := "SUPER_SECRET_UPSTREAM_BODY_9912"
	failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, secretToken)
	}))
	t.Cleanup(failSrv.Close)
	failURL, err := url.Parse(failSrv.URL)
	if err != nil {
		t.Fatal(err)
	}
	failHarness := h.cloneWithEnv(h.envVars)
	failHarness.env.transport = failSrv.Client().Transport
	code500, _, stderr500 := failHarness.run("tags", failURL.Host+"/broken/repo")
	if code500 != 1 {
		t.Fatalf("HTTP 500 tags exit = %d, want 1", code500)
	}
	if strings.Contains(stderr500, secretToken) {
		t.Fatalf("stderr leaked raw upstream HTTP body: %q", stderr500)
	}
	// Mid-stream transport failure in `carriers` when --digest skips head Resolve and fails inside DiscoverCarriers.
	codeCar500, _, stderrCar500 := failHarness.run("carriers", failURL.Host+"/broken/repo", "--digest", "sha256:"+strings.Repeat("a", 64))
	if codeCar500 != 1 {
		t.Fatalf("HTTP 500 carriers --digest exit = %d, want 1", codeCar500)
	}
	if strings.Contains(stderrCar500, secretToken) {
		t.Fatalf("carriers stderr leaked raw upstream HTTP body: %q", stderrCar500)
	}

	// 4. ErrIntegrity on tampered content-CAS blob under export --verify.
	tamperStore := filepath.Join(h.rootDir, "tamper-store")
	payloadText := "integrity-checked-payload-bytes"
	pushSyntheticImage(t, host+"/fault/integrity:v1", "linux", "amd64", []tarEntrySpec{{name: "data.txt", body: payloadText}})
	// Valid control: export --verify succeeds.
	validExport := filepath.Join(h.rootDir, "valid-export")
	if code, _, errOut := h.run("export", "--verify", host+"/fault/integrity:v1", validExport, "-w", tamperStore); code != 0 {
		t.Fatalf("valid export --verify failed: %s", errOut)
	}
	// Corrupt the unpacked regular-file blob in blobs/sha256/ inside tamperStore.
	corrupted := false
	blobsRoot := filepath.Join(tamperStore, "blobs", "sha256")
	entries, err := os.ReadDir(blobsRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		p := filepath.Join(blobsRoot, e.Name())
		b, rerr := os.ReadFile(p)
		if rerr == nil && string(b) == payloadText {
			_ = os.Chmod(p, 0o644)
			if werr := os.WriteFile(p, []byte("CORRUPTED-BYTES"), 0o644); werr != nil {
				t.Fatal(werr)
			}
			corrupted = true
			break
		}
	}
	if !corrupted {
		t.Fatal("failed to locate target CAS blob to corrupt")
	}
	tamperExport := filepath.Join(h.rootDir, "tamper-export")
	errIntegrity := executeForTypedError(t, h.env, "export", "--verify", host+"/fault/integrity:v1", tamperExport, "-w", tamperStore)
	if !errors.Is(errIntegrity, ocifs.ErrIntegrity) {
		t.Fatalf("tampered export --verify err = %v, want ErrIntegrity", errIntegrity)
	}
	var intErr *ocifs.IntegrityError
	if !errors.As(errIntegrity, &intErr) {
		t.Fatalf("tampered export --verify err = %T, want *ocifs.IntegrityError", errIntegrity)
	}
	if code, _, _ := h.run("export", "--verify", host+"/fault/integrity:v1", tamperExport, "-w", tamperStore); code != 1 {
		t.Fatalf("tampered export --verify exit = %d, want 1", code)
	}
	// Mid-stream archive -o <file> failure when the retained OCI layer blob in oci/blobs/sha256/ is unreadable/replaced
	// after writing partial tar headers into tmpFile: closes & unlinks staged .ocifs-archive-* file!
	ociBlobsRoot := filepath.Join(tamperStore, "oci", "blobs", "sha256")
	ociEntries, err := os.ReadDir(ociBlobsRoot)
	if err != nil {
		t.Fatal(err)
	}
	replacedLayerBlob := false
	for _, e := range ociEntries {
		p := filepath.Join(ociBlobsRoot, e.Name())
		b, rerr := os.ReadFile(p)
		if rerr == nil && len(b) > 0 && b[0] != '{' {
			if err := os.Remove(p); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(p, 0o755); err != nil {
				t.Fatal(err)
			}
			replacedLayerBlob = true
			break
		}
	}
	if !replacedLayerBlob {
		t.Fatal("failed to locate non-JSON OCI layer blob to fault")
	}
	tamperArchiveDir := filepath.Join(h.rootDir, "tamper-archive-dir")
	if err := os.MkdirAll(tamperArchiveDir, 0o755); err != nil {
		t.Fatal(err)
	}
	tamperArchiveOut := filepath.Join(tamperArchiveDir, "corrupt.tar")
	if code, _, _ := h.run("archive", host+"/fault/integrity:v1", "--policy", "never", "-o", tamperArchiveOut, "-w", tamperStore); code != 1 {
		t.Fatalf("tampered archive -o exit = %d, want 1", code)
	}
	if _, err := os.Stat(tamperArchiveOut); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("tampered archive left partial file: %v", err)
	}
	if ents, err := os.ReadDir(tamperArchiveDir); err != nil || len(ents) != 0 {
		t.Fatalf("tampered archive left staged temp files: %v (err=%v)", ents, err)
	}

	// 5. Pre-existing target directory refused across export, save, and build --layout.
	existingDir := filepath.Join(h.rootDir, "already-exists")
	if err := os.MkdirAll(existingDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if code, _, _ := h.run("export", host+"/fault/collide:v1", existingDir, "-w", storeDir); code != 1 {
		t.Fatalf("export pre-existing dir exit = %d, want 1", code)
	}
	for _, args := range [][]string{
		{"save", host + "/fault/collide:v1", existingDir, "-w", storeDir},
		{"build", "--platform", "linux/amd64", "--layer", layer2, "--layout", existingDir},
	} {
		err := executeForTypedError(t, h.env, args...)
		if !errors.Is(err, fs.ErrExist) {
			t.Fatalf("%v err = %v, want fs.ErrExist", args, err)
		}
		if code, _, _ := h.run(args...); code != 1 {
			t.Fatalf("%v exit = %d, want 1", args, code)
		}
	}

	// 6. Failed archive -o leaves zero partial output file and zero staging temp files.
	archiveStageDir := filepath.Join(h.rootDir, "archive-stage")
	if err := os.MkdirAll(archiveStageDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Failure case A: missing image leaves no file at outA and no .ocifs-archive-* in archiveStageDir.
	outA := filepath.Join(archiveStageDir, "missing.tar")
	if code, _, _ := h.run("archive", host+"/fault/no-such-img:v1", "-o", outA, "-w", storeDir); code != 1 {
		t.Fatalf("archive missing image exit = %d, want 1", code)
	}
	if _, err := os.Stat(outA); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("failed archive left partial file at %s: %v", outA, err)
	}
	// Failure case B: rename target is an existing directory (os.Rename fails after writing temp archive),
	// proving deferred cleanup unlinks the temp file!
	collideDirTarget := filepath.Join(archiveStageDir, "dir-collision")
	if err := os.MkdirAll(collideDirTarget, 0o755); err != nil {
		t.Fatal(err)
	}
	if code, _, _ := h.run("archive", host+"/fault/collide:v1", "-o", collideDirTarget, "-w", storeDir); code != 1 {
		t.Fatalf("archive rename-onto-dir exit = %d, want 1", code)
	}
	remEntries, err := os.ReadDir(archiveStageDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(remEntries) != 1 || remEntries[0].Name() != "dir-collision" {
		t.Fatalf("failed archive left staging temp files in %s: %v", archiveStageDir, remEntries)
	}
	// Failure case C: missing parent directory for -o returns *cliOpError.
	missingParentOut := filepath.Join(h.rootDir, "no-such-parent", "out.tar")
	errStage := executeForTypedError(t, h.env, "archive", host+"/fault/collide:v1", "-o", missingParentOut, "-w", storeDir)
	var opErr *cliOpError
	if !errors.As(errStage, &opErr) || !errors.Is(errStage, fs.ErrNotExist) {
		t.Fatalf("archive missing parent err = %v, want *cliOpError wrapping fs.ErrNotExist", errStage)
	}

	// 7. Build spec file I/O errors (exit 1) vs disk malformed/oversized (>16 MiB) schema refusals (exit 2).
	errSpecMissing := executeForTypedError(t, h.env, "build", "-f", filepath.Join(h.rootDir, "missing-spec.json"))
	if !errors.As(errSpecMissing, &opErr) || !errors.Is(errSpecMissing, fs.ErrNotExist) {
		t.Fatalf("build missing spec err = %v, want *cliOpError wrapping fs.ErrNotExist", errSpecMissing)
	}
	if code, _, _ := h.run("build", "-f", filepath.Join(h.rootDir, "missing-spec.json")); code != 1 {
		t.Fatalf("build missing spec exit = %d, want 1", code)
	}
	// Directory passed to -f fails read with *cliOpError (exit 1).
	if code, _, _ := h.run("build", "-f", existingDir); code != 1 {
		t.Fatalf("build -f directory exit = %d, want 1", code)
	}
	// Broken stdin reader on -f - returns *cliOpError (exit 1).
	brokenInEnv := h.env
	brokenInEnv.stdin = failingReader{err: errBrokenStdin}
	if errIn := executeForTypedError(t, brokenInEnv, "build", "-f", "-"); !errors.Is(errIn, errBrokenStdin) {
		t.Fatalf("broken stdin build err = %v, want errBrokenStdin", errIn)
	}
	// Malformed JSON on disk -f <file> exits 2 (usageErrBuildSpec).
	badSpecDisk := filepath.Join(h.rootDir, "bad-spec.json")
	if err := os.WriteFile(badSpecDisk, []byte(`{"platforms":`), 0o644); err != nil {
		t.Fatal(err)
	}
	if code, _, _ := h.run("build", "-f", badSpecDisk); code != 2 {
		t.Fatalf("malformed disk build spec exit = %d, want 2", code)
	}
	// Oversized (>16 MiB) build spec on disk (via Truncate) and on stdin (-f -) both exit 2!
	hugeSpecDisk := filepath.Join(h.rootDir, "huge-spec.json")
	if err := os.WriteFile(hugeSpecDisk, []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(hugeSpecDisk, maxBuildSpecBytes+1); err != nil {
		t.Fatal(err)
	}
	if code, _, _ := h.run("build", "-f", hugeSpecDisk); code != 2 {
		t.Fatalf("oversized disk build spec exit = %d, want 2", code)
	}
	hugeInEnv := h.env
	hugeInEnv.stdin = &zeroFillReader{remaining: maxBuildSpecBytes + 1}
	var hugeOut, hugeErr bytes.Buffer
	hugeInEnv.stdout = &hugeOut
	hugeInEnv.stderr = &hugeErr
	if code := runCLI(t.Context(), hugeInEnv, []string{"build", "-f", "-"}); code != 2 {
		t.Fatalf("oversized stdin build spec exit = %d, want 2 (stderr=%s)", code, hugeErr.String())
	}

	// 8. report missing & invalid mount IDs return ErrMountNotFound and ErrInvalidMountID (exit 1),
	// and missing local/remote operational paths across resolve, load, save, layout verify, push, and commit exit 1.
	errMntMissing := executeForTypedError(t, h.env, "report", "nonexistent-id", "-w", storeDir)
	if !errors.Is(errMntMissing, ocifs.ErrMountNotFound) {
		t.Fatalf("report missing err = %v, want ErrMountNotFound", errMntMissing)
	}
	errMntInvalid := executeForTypedError(t, h.env, "report", "../escape", "-w", storeDir)
	if !errors.Is(errMntInvalid, ocifs.ErrInvalidMountID) {
		t.Fatalf("report invalid err = %v, want ErrInvalidMountID", errMntInvalid)
	}
	fileNotDir := filepath.Join(h.rootDir, "not-a-dir-store")
	if err := os.WriteFile(fileNotDir, []byte("regular-file"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, opArgs := range [][]string{
		{"resolve", host + "/fault/missing:v1", "-w", storeDir},
		{"load", filepath.Join(h.rootDir, "no-such-archive.tar"), "-w", storeDir},
		{"save", "sha256:" + strings.Repeat("f", 64), filepath.Join(h.rootDir, "save-fail"), "-w", storeDir},
		{"save", host + "/fault/missing:v1", filepath.Join(h.rootDir, "save-fail-tag"), "-w", storeDir},
		{"layout", "verify", filepath.Join(h.rootDir, "no-such-layout")},
		{"push", "./no-such-layout", host + "/fault/nope:v1"},
		{"push", "sha256:" + strings.Repeat("f", 64), host + "/fault/nope:v1", "-w", storeDir},
		{"carriers", host + "/fault/missing:v1"},
		{"commit", host + "/fault/missing:v1", "--upper", "no-upper", "-w", storeDir},
		{"rm", "ref", "NOT A VALID REF!!!", "-w", storeDir},
		{"rm", "upper", "../bad-upper", "-w", storeDir},
		{"build", "--platform", "linux/amd64", "--base", "./no-such-base-layout"},
		{"build", "--platform", "linux/amd64", "--base", filepath.Join(h.rootDir, "nonexistent-abs-layout")},
		{"build", "--platform", "linux/amd64", "--layer", "./no-such-layer-dir"},
		{"build", "--platform", "linux/amd64", "--layer", layer2, "--env", "DIFF=1", "--push", host + "/fault/collide:v1"},
		{"build", "--platform", "linux/amd64", "--layer", layer2, "--load", "-w", fileNotDir},
		{"pull", host + "/fault/collide:v1", "-w", fileNotDir},
		{"resolve", host + "/fault/collide:v1", "-w", fileNotDir},
		{"load", layout2, "-w", fileNotDir},
		{"save", host + "/fault/collide:v1", filepath.Join(h.rootDir, "save-f2"), "-w", fileNotDir},
		{"ls", "-w", fileNotDir},
		{"rm", "ref", host + "/fault/collide:v1", "-w", fileNotDir},
		{"rm", "image", "sha256:" + strings.Repeat("f", 64), "-w", fileNotDir},
		{"rm", "upper", "u1", "-w", fileNotDir},
		{"rm", "all", "-w", fileNotDir},
		{"gc", "-w", fileNotDir},
		{"export", host + "/fault/collide:v1", "-w", fileNotDir},
		{"archive", host + "/fault/collide:v1", "-o", filepath.Join(h.rootDir, "a.tar"), "-w", fileNotDir},
		{"mount", host + "/fault/collide:v1", "-w", fileNotDir},
		{"report", "m1", "-w", fileNotDir},
		{"commit", host + "/fault/collide:v1", "--upper", "u1", "-w", fileNotDir},
		{"push", host + "/fault/collide:v1", host + "/fault/p:v1", "--from", "store", "-w", fileNotDir},
	} {
		if code, _, _ := h.run(opArgs...); code != 1 {
			t.Fatalf("operational fault %v exited %d, want 1", opArgs, code)
		}
	}

	// Missing base.layout in JSON spec (-f -), LoadIndex failure on corrupt oci/index.json, and rm all --gc failure on corrupt oci/index.json.
	missingBaseObjSpecEnv := h.env
	missingBaseObjSpecEnv.stdin = strings.NewReader(`{"platforms":{"linux/amd64":{"base":{"layout":"./no-such-base-obj"}}}}`)
	var tmpOut, tmpErr bytes.Buffer
	missingBaseObjSpecEnv.stdout = &tmpOut
	missingBaseObjSpecEnv.stderr = &tmpErr
	if code := runCLI(t.Context(), missingBaseObjSpecEnv, []string{"build", "-f", "-"}); code != 1 {
		t.Fatalf("missing base.layout object exit = %d, want 1", code)
	}

	corruptIdxStore := filepath.Join(h.rootDir, "corrupt-idx-store")
	if code, _, errOut := h.run("pull", host+"/fault/collide:v1", "-w", corruptIdxStore); code != 0 {
		t.Fatalf("pull into corruptIdxStore: %s", errOut)
	}
	if err := os.WriteFile(filepath.Join(corruptIdxStore, "oci", "index.json"), []byte("{corrupt"), 0o644); err != nil {
		t.Fatal(err)
	}
	if code, _, _ := h.run("build", "--platform", "linux/amd64", "--layer", layer2, "--load", "-w", corruptIdxStore); code != 1 {
		t.Fatalf("build --load onto corrupt oci/index.json exit = %d, want 1", code)
	}
	if err := os.RemoveAll(filepath.Join(corruptIdxStore, "exports")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(corruptIdxStore, "exports"), []byte("not-a-dir"), 0o644); err != nil {
		t.Fatal(err)
	}
	if code, _, _ := h.run("rm", "all", "--gc", "-w", corruptIdxStore); code != 1 {
		t.Fatalf("rm all --gc onto non-dir exports tier exit = %d, want 1", code)
	}

	// Store-mode push ErrTagTaken refusal when destination tag points to a different digest,
	// plus canceled-context propagation across ls, rm image, rm all, and gc!
	holdStore := filepath.Join(h.rootDir, "hold-store")
	if code, _, errOut := h.run("pull", host+"/fault/collide:v1", "-w", holdStore); code != 0 {
		t.Fatalf("pull into holdStore: %s", errOut)
	}
	pushSyntheticImage(t, host+"/fault/other-tag:v1", "linux", "amd64", []tarEntrySpec{{name: "other.txt", body: "diff"}})
	errStoreCollide := executeForTypedError(t, h.env, "push", host+"/fault/collide:v1", host+"/fault/other-tag:v1", "--from", "store", "-w", holdStore)
	if !errors.Is(errStoreCollide, ocifs.ErrTagTaken) {
		t.Fatalf("store-mode colliding push err = %v, want ErrTagTaken", errStoreCollide)
	}

	// Canceled context across ls sections, rm image, rm all, and gc returns exit 1 cleanly.
	cctx, cancelOps := context.WithCancel(t.Context())
	cancelOps()
	for _, cancelArgs := range [][]string{
		{"ls", "-w", holdStore},
		{"ls", "refs", "-w", holdStore},
		{"ls", "images", "-w", holdStore},
		{"ls", "uppers", "-w", holdStore},
		{"ls", "mounts", "-w", holdStore},
		{"rm", "image", "sha256:" + strings.Repeat("a", 64), "-w", holdStore},
		{"rm", "all", "-w", holdStore},
		{"gc", "-w", holdStore},
	} {
		if code, _, _ := h.runCtx(cctx, cancelArgs...); code != 1 {
			t.Fatalf("canceled %v exit = %d, want 1", cancelArgs, code)
		}
	}

	// 9. ErrRejectedCarrier logs warning to stderr and continues past malformed carrier to valid carriers (exit 0),
	// whereas registry transport error exits 1.
	subjectRef := host + "/fault/signed:v1"
	subjDigest := pushSyntheticImage(t, subjectRef, "linux", "amd64", []tarEntrySpec{{name: "signed.txt", body: "ok"}})
	repo, err := name.NewRepository(host + "/fault/signed")
	if err != nil {
		t.Fatal(err)
	}
	// Attach a malformed Sigstore bundle referrer (2 layers instead of 1 -> ErrRejectedCarrier)
	// and a valid Sigstore bundle referrer, setting ConfigMediaType so the OCI 1.1 referrers index sets artifactType.
	const bundleMT = types.MediaType("application/vnd.dev.sigstore.bundle.v0.3+json")
	badBundleBase := mutate.ConfigMediaType(mutate.MediaType(empty.Image, types.OCIManifestSchema1), bundleMT)
	badBundleImg, err := mutate.Append(badBundleBase,
		mutate.Addendum{
			Layer:     static.NewLayer([]byte(`{"a":1}`), bundleMT),
			MediaType: bundleMT,
		},
		mutate.Addendum{
			Layer:     static.NewLayer([]byte(`{"b":2}`), bundleMT),
			MediaType: bundleMT,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	badBundleImg = mutate.Annotations(badBundleImg, map[string]string{
		"dev.sigstore.bundle.predicateType": "https://sigstore.dev/cosign/sign/v1",
	}).(v1.Image)
	badBundleImg = mutate.Subject(badBundleImg, v1.Descriptor{
		MediaType: types.OCIManifestSchema1,
		Digest:    subjDigest,
		Size:      100,
	}).(v1.Image)
	badDigest, err := badBundleImg.Digest()
	if err != nil {
		t.Fatal(err)
	}
	badDigestRef, err := name.NewDigest(repo.Name() + "@" + badDigest.String())
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(badDigestRef, badBundleImg); err != nil {
		t.Fatal(err)
	}

	goodBundleBase := mutate.ConfigMediaType(mutate.MediaType(empty.Image, types.OCIManifestSchema1), bundleMT)
	goodBundleImg, err := mutate.Append(goodBundleBase, mutate.Addendum{
		Layer:     static.NewLayer([]byte(`{"mediaType":"application/vnd.dev.sigstore.bundle.v0.3+json"}`), bundleMT),
		MediaType: bundleMT,
	})
	if err != nil {
		t.Fatal(err)
	}
	goodBundleImg = mutate.Annotations(goodBundleImg, map[string]string{
		"dev.sigstore.bundle.predicateType": "https://sigstore.dev/cosign/sign/v1",
	}).(v1.Image)
	goodBundleImg = mutate.Subject(goodBundleImg, v1.Descriptor{
		MediaType: types.OCIManifestSchema1,
		Digest:    subjDigest,
		Size:      100,
	}).(v1.Image)
	goodDigest, err := goodBundleImg.Digest()
	if err != nil {
		t.Fatal(err)
	}
	goodDigestRef, err := name.NewDigest(repo.Name() + "@" + goodDigest.String())
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(goodDigestRef, goodBundleImg); err != nil {
		t.Fatal(err)
	}

	sigTag, err := name.NewTag(repo.Name() + ":" + subjDigest.Algorithm + "-" + subjDigest.Hex + ".sig")
	if err != nil {
		t.Fatal(err)
	}
	simpleImg, err := mutate.Append(empty.Image, mutate.Addendum{
		Layer:     static.NewLayer([]byte(`{"critical":{"identity":{}}}`), types.MediaType("application/vnd.dev.cosign.simplesigning.v1+json")),
		MediaType: types.MediaType("application/vnd.dev.cosign.simplesigning.v1+json"),
		Annotations: map[string]string{
			"dev.cosignproject.cosign/signature": "MEUCIQD=",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(sigTag, simpleImg); err != nil {
		t.Fatal(err)
	}

	codeCar, outCar, errCar := h.run("carriers", subjectRef, "--json")
	if codeCar != 0 {
		t.Fatalf("carriers with 1 rejected + 2 valid exited %d: %s", codeCar, errCar)
	}
	if !strings.Contains(errCar, "warning:") {
		t.Fatalf("carriers stderr missing rejected-carrier warning: %q", errCar)
	}
	var carJSON carriersOutputJSON
	if err := json.Unmarshal([]byte(outCar), &carJSON); err != nil {
		t.Fatal(err)
	}
	if len(carJSON.Rejected) != 1 || len(carJSON.Carriers) != 2 {
		t.Fatalf("carriers JSON = %+v, want 1 rejected and 2 valid carriers", carJSON)
	}
	// Also exercise human table output and digest-reference / --digest entry modes on carriers.
	codeHumanCar, outHumanCar, errHumanCar := h.run("carriers", repo.Name()+"@"+subjDigest.String())
	if codeHumanCar != 0 || !strings.Contains(outHumanCar, "sigstore-bundle") || !strings.Contains(outHumanCar, "simple-signing") || !strings.Contains(errHumanCar, "warning:") {
		t.Fatalf("carriers human: code=%d out=%q err=%q", codeHumanCar, outHumanCar, errHumanCar)
	}
	codeDigestFlag, _, _ := h.run("carriers", repo.Name(), "--digest", subjDigest.String())
	if codeDigestFlag != 0 {
		t.Fatalf("carriers --digest exited %d, want 0", codeDigestFlag)
	}

	// 10. Broken stdout writer fails cleanly with exit code 1.
	brokenEnv := h.env
	brokenEnv.stdout = failingWriter{err: errBrokenPipe}
	errWrite := newRootCmd(brokenEnv)
	errWrite.SetArgs([]string{"version", "--json"})
	if werr := errWrite.ExecuteContext(t.Context()); !errors.Is(werr, errBrokenPipe) {
		t.Fatalf("broken stdout err = %v, want errBrokenPipe", werr)
	}
	var stderrBroken bytes.Buffer
	brokenEnv.stderr = &stderrBroken
	if code := runCLI(t.Context(), brokenEnv, []string{"version"}); code != 1 {
		t.Fatalf("broken stdout runCLI = %d, want 1", code)
	}
}
