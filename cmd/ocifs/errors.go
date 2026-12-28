package main

import (
	"strconv"
	"strings"

	"github.com/greatliontech/ocifs"
	"github.com/spf13/cobra"
)

type cliError string

func (e cliError) Error() string { return string(e) }

const (
	errUsage            cliError = "cli usage error"
	errNoDefaultWorkDir cliError = "cannot resolve default store workdir: set --workdir or OCIFS_WORKDIR"
)

type usageErrorKind uint8

const (
	usageErrFlag usageErrorKind = iota + 1
	usageErrUnknownCommand
	usageErrNoArgs
	usageErrExactArgs
	usageErrRangeArgs
	usageErrMinArgs
	usageErrEmptyValue
	usageErrInvalidChoice
	usageErrMutuallyExclusive
	usageErrMissingRequired
	usageErrInvalidKeyValue
	usageErrInvalidDigest
	usageErrInvalidPlatform
	usageErrBuildSpec
)

type cliUsageError struct {
	kind  usageErrorKind
	cmd   string
	flag  string
	value string
	min   int
	max   int
	got   int
	err   error
}

func (e *cliUsageError) Is(target error) bool {
	return target == errUsage
}

func (e *cliUsageError) Unwrap() error {
	return e.err
}

func (e *cliUsageError) Error() string {
	switch e.kind {
	case usageErrFlag:
		if e.err != nil {
			if e.cmd != "" {
				return e.cmd + ": " + e.err.Error()
			}
			return e.err.Error()
		}
		return "invalid flag"
	case usageErrUnknownCommand:
		if e.cmd != "" {
			return e.cmd + ": unknown command " + strconv.Quote(e.value)
		}
		return "unknown command " + strconv.Quote(e.value)
	case usageErrNoArgs:
		return e.cmd + " accepts no positional arguments (got " + strconv.Itoa(e.got) + ")"
	case usageErrExactArgs:
		return e.cmd + " requires " + strconv.Itoa(e.min) + " argument(s) (got " + strconv.Itoa(e.got) + ")"
	case usageErrRangeArgs:
		return e.cmd + " accepts between " + strconv.Itoa(e.min) + " and " + strconv.Itoa(e.max) + " argument(s) (got " + strconv.Itoa(e.got) + ")"
	case usageErrMinArgs:
		return e.cmd + " requires at least " + strconv.Itoa(e.min) + " argument(s) (got " + strconv.Itoa(e.got) + ")"
	case usageErrEmptyValue:
		return e.flag + " must not be empty"
	case usageErrInvalidChoice:
		return "invalid " + e.flag + " value " + strconv.Quote(e.value)
	case usageErrMutuallyExclusive:
		return e.flag + " cannot be combined"
	case usageErrMissingRequired:
		if e.cmd != "" {
			return e.cmd + ": missing required " + e.flag
		}
		return "missing required " + e.flag
	case usageErrInvalidKeyValue:
		return "invalid " + e.flag + " " + strconv.Quote(e.value) + ": expected KEY=VALUE with non-empty KEY"
	case usageErrInvalidDigest:
		return "invalid " + e.flag + " digest " + strconv.Quote(e.value)
	case usageErrInvalidPlatform:
		return "invalid " + e.flag + " platform " + strconv.Quote(e.value)
	case usageErrBuildSpec:
		if e.err != nil {
			if e.value != "" {
				return "invalid build spec (" + e.value + "): " + e.err.Error()
			}
			return "invalid build spec: " + e.err.Error()
		}
		return "invalid build spec: " + e.value
	default:
		return "invalid cli usage"
	}
}

type cliOpError struct {
	op   string
	path string
	err  error
}

func (e *cliOpError) Unwrap() error {
	return e.err
}

func (e *cliOpError) Error() string {
	if e.path != "" {
		return e.op + " " + e.path + ": " + e.err.Error()
	}
	return e.op + ": " + e.err.Error()
}

func noArgs(cmd *cobra.Command, args []string) error {
	if len(args) != 0 {
		return &cliUsageError{kind: usageErrNoArgs, cmd: cmd.CommandPath(), got: len(args)}
	}
	return nil
}

func exactArgs(n int) cobra.PositionalArgs {
	return func(cmd *cobra.Command, args []string) error {
		if len(args) != n {
			return &cliUsageError{kind: usageErrExactArgs, cmd: cmd.CommandPath(), min: n, max: n, got: len(args)}
		}
		return nil
	}
}

func rangeArgs(minN, maxN int) cobra.PositionalArgs {
	return func(cmd *cobra.Command, args []string) error {
		if len(args) < minN || len(args) > maxN {
			return &cliUsageError{kind: usageErrRangeArgs, cmd: cmd.CommandPath(), min: minN, max: maxN, got: len(args)}
		}
		return nil
	}
}

func minArgs(minN int) cobra.PositionalArgs {
	return func(cmd *cobra.Command, args []string) error {
		if len(args) < minN {
			return &cliUsageError{kind: usageErrMinArgs, cmd: cmd.CommandPath(), min: minN, got: len(args)}
		}
		return nil
	}
}

func subcommandOnlyArgs(cmd *cobra.Command, args []string) error {
	if len(args) == 0 {
		return &cliUsageError{kind: usageErrMissingRequired, cmd: cmd.CommandPath(), flag: "subcommand"}
	}
	return &cliUsageError{kind: usageErrUnknownCommand, cmd: cmd.CommandPath(), value: args[0]}
}

func requireNonEmpty(raw, label string) error {
	if strings.TrimSpace(raw) == "" {
		return &cliUsageError{kind: usageErrEmptyValue, flag: label}
	}
	return nil
}

func parsePlatformValue(raw, flagName string) (ocifs.Platform, error) {
	if strings.TrimSpace(raw) == "" {
		return ocifs.Platform{}, &cliUsageError{kind: usageErrEmptyValue, flag: flagName}
	}
	p, err := ocifs.ParsePlatform(raw)
	if err != nil {
		return ocifs.Platform{}, &cliUsageError{kind: usageErrInvalidPlatform, flag: flagName, value: raw, err: err}
	}
	return p, nil
}

func parseOptionalPlatformFlag(cmd *cobra.Command, raw string) (*ocifs.Platform, error) {
	if !cmd.Flags().Changed("platform") {
		return nil, nil
	}
	p, err := parsePlatformValue(raw, "--platform")
	if err != nil {
		return nil, err
	}
	return &p, nil
}

func parseKeyValue(raw, flagName string) (string, string, error) {
	k, v, ok := strings.Cut(raw, "=")
	if !ok || k == "" || strings.ContainsRune(raw, '\x00') {
		return "", "", &cliUsageError{kind: usageErrInvalidKeyValue, flag: flagName, value: raw}
	}
	return k, v, nil
}

func parseEnvKeyValue(raw, flagName string) error {
	k, _, ok := strings.Cut(raw, "=")
	if !ok || k == "" || strings.ContainsAny(raw, "\x00\r\n") {
		return &cliUsageError{kind: usageErrInvalidKeyValue, flag: flagName, value: raw}
	}
	return nil
}

func parseDigestFlag(raw, flagName string) (ocifs.Digest, error) {
	if strings.TrimSpace(raw) == "" {
		return ocifs.Digest{}, &cliUsageError{kind: usageErrEmptyValue, flag: flagName}
	}
	d, err := ocifs.ParseDigest(raw)
	if err != nil {
		return ocifs.Digest{}, &cliUsageError{kind: usageErrInvalidDigest, flag: flagName, value: raw, err: err}
	}
	return d, nil
}

func parseBareOrLocalDigest(raw string) (ocifs.Digest, bool) {
	if d, err := ocifs.ParseDigest(raw); err == nil {
		return d, true
	}
	ref, err := ocifs.ParseDigestReference(raw)
	if err != nil || !ref.IsLocal() {
		return ocifs.Digest{}, false
	}
	return ref.Digest(), true
}
