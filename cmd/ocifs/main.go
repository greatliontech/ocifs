// Command ocifs is the standalone command-line interface for ocifs and
// ocifs/mount.
//
// Living in its own leaf module keeps CLI flag and command-tree dependencies
// out of library consumers importing github.com/greatliontech/ocifs or
// github.com/greatliontech/ocifs/mount. Each invocation builds a fresh
// command tree bound to an explicit environment descriptor so concurrent
// callers and tests share no mutable package state and touch neither ambient
// host credentials nor default home directories unless configured.
package main

import (
	"context"
	"errors"
	"io"
	"os"
	"runtime/debug"

	"github.com/greatliontech/ocifs"
)

// version is the build-stamped CLI version, overridden at link time via
// -ldflags "-X main.version=vX.Y.Z".
var version = "dev"

func main() {
	os.Exit(runCLI(context.Background(), defaultCLIEnv(), os.Args[1:]))
}

func currentVersion() string {
	info, ok := debug.ReadBuildInfo()
	return resolveVersion(version, info, ok)
}

func resolveVersion(stamped string, info *debug.BuildInfo, ok bool) string {
	if stamped != "" && stamped != "dev" {
		return stamped
	}
	if ok && info != nil && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return "dev"
}

func exitCodeForError(err error) int {
	if err == nil {
		return 0
	}
	if errors.Is(err, errUsage) || errors.Is(err, ocifs.ErrBuildSpec) {
		return 2
	}
	return 1
}

func runCLI(ctx context.Context, env cliEnv, args []string) int {
	if ctx == nil {
		ctx = context.Background()
	}
	if args == nil {
		args = []string{}
	}
	root := newRootCmd(env)
	root.SetArgs(args)
	err := root.ExecuteContext(ctx)
	if err == nil {
		return 0
	}
	_, _ = io.WriteString(env.effectiveStderr(), "ocifs: "+err.Error()+"\n")
	return exitCodeForError(err)
}
