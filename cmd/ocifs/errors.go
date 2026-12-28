package main

import (
	"net"
	"strconv"
	"strings"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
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

func validPlatformSegment(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		if !isLower && !isDigit && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

func parsePlatformValue(raw, flagName string) (v1.Platform, error) {
	if strings.TrimSpace(raw) == "" {
		return v1.Platform{}, &cliUsageError{kind: usageErrEmptyValue, flag: flagName}
	}
	parts := strings.Split(raw, "/")
	if len(parts) != 2 && len(parts) != 3 {
		return v1.Platform{}, &cliUsageError{kind: usageErrInvalidPlatform, flag: flagName, value: raw}
	}
	osName, arch := parts[0], parts[1]
	var variant string
	if len(parts) == 3 {
		variant = parts[2]
		if !validPlatformSegment(variant) {
			return v1.Platform{}, &cliUsageError{kind: usageErrInvalidPlatform, flag: flagName, value: raw}
		}
	}
	if !validPlatformSegment(osName) || !validPlatformSegment(arch) {
		return v1.Platform{}, &cliUsageError{kind: usageErrInvalidPlatform, flag: flagName, value: raw}
	}
	return v1.Platform{OS: osName, Architecture: arch, Variant: variant}, nil
}

func parseOptionalPlatformFlag(cmd *cobra.Command, raw string) (*v1.Platform, error) {
	if !cmd.Flags().Changed("platform") {
		return nil, nil
	}
	p, err := parsePlatformValue(raw, "--platform")
	if err != nil {
		return nil, err
	}
	return &p, nil
}

func formatPlatform(p v1.Platform) string {
	if p.OS == "" && p.Architecture == "" {
		return ""
	}
	if p.Variant != "" {
		return p.OS + "/" + p.Architecture + "/" + p.Variant
	}
	return p.OS + "/" + p.Architecture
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

func isLowerHexLen(s string, wantLen int) bool {
	if len(s) != wantLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func parseSHA256Hash(raw string) (v1.Hash, bool) {
	const prefix = "sha256:"
	if !strings.HasPrefix(raw, prefix) {
		return v1.Hash{}, false
	}
	hexPart := raw[len(prefix):]
	if !isLowerHexLen(hexPart, 64) {
		return v1.Hash{}, false
	}
	return v1.Hash{Algorithm: "sha256", Hex: hexPart}, true
}

func parseDigestFlag(raw, flagName string) (v1.Hash, error) {
	if strings.TrimSpace(raw) == "" {
		return v1.Hash{}, &cliUsageError{kind: usageErrEmptyValue, flag: flagName}
	}
	h, ok := parseSHA256Hash(raw)
	if !ok {
		return v1.Hash{}, &cliUsageError{kind: usageErrInvalidDigest, flag: flagName, value: raw}
	}
	return h, nil
}

func isLocalRegistryHost(registry string) bool {
	host := strings.TrimSpace(registry)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	} else if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	host = strings.TrimRight(host, ".")
	return strings.EqualFold(host, "ocifs.local")
}

func parseBareOrLocalDigest(raw string) (v1.Hash, bool) {
	if h, ok := parseSHA256Hash(raw); ok {
		return h, true
	}
	d, err := name.NewDigest(raw, name.StrictValidation)
	if err != nil || !isLocalRegistryHost(d.Context().RegistryStr()) {
		return v1.Hash{}, false
	}
	return parseSHA256Hash(d.DigestStr())
}

func hashString(h v1.Hash) string {
	if h == (v1.Hash{}) {
		return ""
	}
	return h.String()
}
