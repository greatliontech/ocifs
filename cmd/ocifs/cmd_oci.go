package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/greatliontech/ocifs"
	"github.com/spf13/cobra"
)

const maxBuildSpecBytes = 16 << 20

type buildSpecJSON struct {
	Compression string                      `json:"compression,omitempty"`
	Annotations map[string]string           `json:"annotations,omitempty"`
	Config      *imageConfigJSON            `json:"config,omitempty"`
	Platforms   map[string]platformSpecJSON `json:"platforms,omitempty"`
}

type platformSpecJSON struct {
	Base   *baseSourceJSON   `json:"base,omitempty"`
	Layers []layerSourceJSON `json:"layers,omitempty"`
	Config *imageConfigJSON  `json:"config,omitempty"`
}

type baseSourceJSON struct {
	isString bool
	raw      string
	Ref      string `json:"ref,omitempty"`
	Layout   string `json:"layout,omitempty"`
}

func (b *baseSourceJSON) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) > 0 && trimmed[0] == '"' {
		b.isString = true
		return json.Unmarshal(trimmed, &b.raw)
	}
	type plain struct {
		Ref    string `json:"ref,omitempty"`
		Layout string `json:"layout,omitempty"`
	}
	var p plain
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return err
	}
	b.isString = false
	b.Ref = p.Ref
	b.Layout = p.Layout
	return nil
}

type layerSourceJSON struct {
	Dir                 string                       `json:"dir"`
	Executables         []string                     `json:"executables,omitempty"`
	RequireExecutables  bool                         `json:"require_executables,omitempty"`
	ForbidSymlinks      bool                         `json:"forbid_symlinks,omitempty"`
	AllowCaseCollisions bool                         `json:"allow_case_collisions,omitempty"`
	UID                 int                          `json:"uid,omitempty"`
	GID                 int                          `json:"gid,omitempty"`
	Overrides           map[string]entryOverrideJSON `json:"overrides,omitempty"`
}

type entryOverrideJSON struct {
	Mode *string `json:"mode,omitempty"`
	UID  *int    `json:"uid,omitempty"`
	GID  *int    `json:"gid,omitempty"`
}

type imageConfigJSON struct {
	Entrypoint        []string          `json:"entrypoint,omitempty"`
	ClearEntrypoint   bool              `json:"clear_entrypoint,omitempty"`
	RequireEntrypoint bool              `json:"require_entrypoint,omitempty"`
	Cmd               []string          `json:"cmd,omitempty"`
	ClearCmd          bool              `json:"clear_cmd,omitempty"`
	Env               []string          `json:"env,omitempty"`
	ClearBaseEnv      bool              `json:"clear_base_env,omitempty"`
	User              string            `json:"user,omitempty"`
	WorkingDir        string            `json:"working_dir,omitempty"`
	ExposedPorts      []string          `json:"exposed_ports,omitempty"`
	Volumes           []string          `json:"volumes,omitempty"`
	StopSignal        string            `json:"stop_signal,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
	Annotations       map[string]string `json:"annotations,omitempty"`
}

func (c *imageConfigJSON) toOCIFS() ocifs.ImageConfig {
	if c == nil {
		return ocifs.ImageConfig{}
	}
	return ocifs.ImageConfig{
		Entrypoint:                slices.Clone(c.Entrypoint),
		ClearEntrypoint:           c.ClearEntrypoint,
		RequireEntrypointInLayers: c.RequireEntrypoint,
		Cmd:                       slices.Clone(c.Cmd),
		ClearCmd:                  c.ClearCmd,
		Env:                       slices.Clone(c.Env),
		ClearBaseEnv:              c.ClearBaseEnv,
		User:                      c.User,
		WorkingDir:                c.WorkingDir,
		ExposedPorts:              slices.Clone(c.ExposedPorts),
		Volumes:                   slices.Clone(c.Volumes),
		StopSignal:                c.StopSignal,
		Labels:                    maps.Clone(c.Labels),
		Annotations:               maps.Clone(c.Annotations),
	}
}

func cleanContainerNonRootPath(raw string) (string, bool) {
	if raw == "" || strings.HasSuffix(raw, "/") || strings.ContainsAny(raw, "\\\x00") {
		return "", false
	}
	trimmed := strings.TrimPrefix(raw, "/")
	for seg := range strings.SplitSeq(trimmed, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", false
		}
	}
	return trimmed, true
}

func validateContainerAbsFilePath(raw string) bool {
	if !strings.HasPrefix(raw, "/") {
		return false
	}
	_, ok := cleanContainerNonRootPath(raw)
	return ok
}

func validExposedPort(ep string) bool {
	if ep == "" || strings.ContainsAny(ep, "\x00\r\n \t") {
		return false
	}
	portStr, proto, hasProto := strings.Cut(ep, "/")
	portNum, err := strconv.Atoi(portStr)
	if err != nil || portNum < 1 || portNum > 65535 || strconv.Itoa(portNum) != portStr {
		return false
	}
	if hasProto && !validPlatformSegment(proto) {
		return false
	}
	return true
}

func validateStringMapForCLI(field string, m map[string]string) error {
	for k, v := range m {
		if k == "" {
			return &cliUsageError{kind: usageErrBuildSpec, value: "empty " + field + " key"}
		}
		if strings.ContainsRune(k, '\x00') || strings.ContainsRune(v, '\x00') {
			return &cliUsageError{kind: usageErrBuildSpec, value: field + " contains NUL byte"}
		}
	}
	return nil
}

func validateImageConfigForCLI(ic ocifs.ImageConfig) error {
	if ic.ClearEntrypoint && len(ic.Entrypoint) > 0 {
		return &cliUsageError{kind: usageErrBuildSpec, value: "entrypoint and clear_entrypoint cannot be combined"}
	}
	for _, arg := range ic.Entrypoint {
		if strings.ContainsRune(arg, '\x00') {
			return &cliUsageError{kind: usageErrBuildSpec, value: "entrypoint contains NUL byte"}
		}
	}
	if len(ic.Entrypoint) > 0 {
		if ic.Entrypoint[0] == "" {
			return &cliUsageError{kind: usageErrBuildSpec, value: "entrypoint[0] must not be empty"}
		}
		if strings.HasPrefix(ic.Entrypoint[0], "/") && !validateContainerAbsFilePath(ic.Entrypoint[0]) {
			return &cliUsageError{kind: usageErrBuildSpec, value: "invalid entrypoint path " + strconv.Quote(ic.Entrypoint[0])}
		}
	}
	if ic.ClearCmd && len(ic.Cmd) > 0 {
		return &cliUsageError{kind: usageErrBuildSpec, value: "cmd and clear_cmd cannot be combined"}
	}
	for _, arg := range ic.Cmd {
		if strings.ContainsRune(arg, '\x00') {
			return &cliUsageError{kind: usageErrBuildSpec, value: "cmd contains NUL byte"}
		}
	}
	for _, kv := range ic.Env {
		if err := parseEnvKeyValue(kv, "config.env"); err != nil {
			return &cliUsageError{kind: usageErrBuildSpec, value: "invalid env entry " + strconv.Quote(kv)}
		}
	}
	if strings.ContainsAny(ic.User, "\x00\r\n") {
		return &cliUsageError{kind: usageErrBuildSpec, value: "user contains NUL or newline"}
	}
	if strings.ContainsAny(ic.WorkingDir, "\x00\r\n") {
		return &cliUsageError{kind: usageErrBuildSpec, value: "working_dir contains NUL or newline"}
	}
	for _, ep := range ic.ExposedPorts {
		if !validExposedPort(ep) {
			return &cliUsageError{kind: usageErrBuildSpec, value: "invalid exposed port " + strconv.Quote(ep)}
		}
	}
	for _, vol := range ic.Volumes {
		if vol == "" || strings.ContainsAny(vol, "\x00\r\n") {
			return &cliUsageError{kind: usageErrBuildSpec, value: "invalid volume " + strconv.Quote(vol)}
		}
	}
	if strings.ContainsAny(ic.StopSignal, "\x00\r\n \t") {
		return &cliUsageError{kind: usageErrBuildSpec, value: "invalid stop_signal " + strconv.Quote(ic.StopSignal)}
	}
	if err := validateStringMapForCLI("label", ic.Labels); err != nil {
		return err
	}
	if err := validateStringMapForCLI("annotation", ic.Annotations); err != nil {
		return err
	}
	return nil
}

func validateLayerSourceForCLI(ls ocifs.LayerSource) error {
	if strings.TrimSpace(ls.Dir) == "" {
		return &cliUsageError{kind: usageErrBuildSpec, value: "layer dir must not be empty"}
	}
	if ls.UID < 0 || ls.GID < 0 {
		return &cliUsageError{kind: usageErrBuildSpec, value: "layer uid/gid must be non-negative"}
	}
	for _, execPath := range ls.Executables {
		if !validateContainerAbsFilePath(execPath) {
			return &cliUsageError{kind: usageErrBuildSpec, value: "invalid executable path " + strconv.Quote(execPath)}
		}
	}
	return nil
}

func validateRemoteBaseDigestRef(raw, flagLabel string) error {
	d, err := name.NewDigest(raw, name.StrictValidation)
	if err != nil {
		return &cliUsageError{kind: usageErrInvalidDigest, flag: flagLabel, value: raw, err: err}
	}
	if isLocalRegistryHost(d.Context().RegistryStr()) {
		return &cliUsageError{kind: usageErrInvalidDigest, flag: flagLabel, value: raw}
	}
	return nil
}

func validateRemotePushTag(raw, flagLabel string) error {
	tag, err := name.NewTag(raw, name.StrictValidation)
	if err != nil {
		return &cliUsageError{kind: usageErrInvalidChoice, flag: flagLabel, value: raw, err: err}
	}
	if isLocalRegistryHost(tag.Context().RegistryStr()) {
		return &cliUsageError{kind: usageErrInvalidChoice, flag: flagLabel, value: raw}
	}
	return nil
}

func appendOrReplaceEnv(env []string, entry string) []string {
	key, _, _ := strings.Cut(entry, "=")
	for i, cur := range env {
		curKey, _, _ := strings.Cut(cur, "=")
		if curKey == key {
			env[i] = entry
			return env
		}
	}
	return append(env, entry)
}

func mergeEnvSlice(base, additions []string) []string {
	if len(base) == 0 && len(additions) == 0 {
		return nil
	}
	out := make([]string, 0, len(base)+len(additions))
	for _, entry := range base {
		out = appendOrReplaceEnv(out, entry)
	}
	for _, entry := range additions {
		out = appendOrReplaceEnv(out, entry)
	}
	return out
}

func mergeImageConfigs(global ocifs.ImageConfig, plat *ocifs.ImageConfig) ocifs.ImageConfig {
	out := ocifs.ImageConfig{
		Entrypoint:                slices.Clone(global.Entrypoint),
		ClearEntrypoint:           global.ClearEntrypoint,
		RequireEntrypointInLayers: global.RequireEntrypointInLayers,
		Cmd:                       slices.Clone(global.Cmd),
		ClearCmd:                  global.ClearCmd,
		Env:                       mergeEnvSlice(nil, global.Env),
		ClearBaseEnv:              global.ClearBaseEnv,
		User:                      global.User,
		WorkingDir:                global.WorkingDir,
		ExposedPorts:              slices.Clone(global.ExposedPorts),
		Volumes:                   slices.Clone(global.Volumes),
		StopSignal:                global.StopSignal,
		Labels:                    maps.Clone(global.Labels),
		Annotations:               maps.Clone(global.Annotations),
	}
	if plat == nil {
		return out
	}
	if plat.ClearEntrypoint {
		out.Entrypoint = nil
		out.ClearEntrypoint = true
	} else if len(plat.Entrypoint) > 0 {
		out.Entrypoint = slices.Clone(plat.Entrypoint)
		out.ClearEntrypoint = false
	}
	if plat.RequireEntrypointInLayers {
		out.RequireEntrypointInLayers = true
	}
	if plat.ClearCmd {
		out.Cmd = nil
		out.ClearCmd = true
	} else if len(plat.Cmd) > 0 {
		out.Cmd = slices.Clone(plat.Cmd)
		out.ClearCmd = false
	}
	if len(plat.Env) > 0 {
		out.Env = mergeEnvSlice(out.Env, plat.Env)
	}
	if plat.ClearBaseEnv {
		out.ClearBaseEnv = true
	}
	if plat.User != "" {
		out.User = plat.User
	}
	if plat.WorkingDir != "" {
		out.WorkingDir = plat.WorkingDir
	}
	if plat.StopSignal != "" {
		out.StopSignal = plat.StopSignal
	}
	if len(plat.ExposedPorts) > 0 {
		out.ExposedPorts = append(out.ExposedPorts, plat.ExposedPorts...)
	}
	if len(plat.Volumes) > 0 {
		out.Volumes = append(out.Volumes, plat.Volumes...)
	}
	if len(plat.Labels) > 0 {
		if out.Labels == nil {
			out.Labels = make(map[string]string, len(plat.Labels))
		}
		maps.Copy(out.Labels, plat.Labels)
	}
	if len(plat.Annotations) > 0 {
		if out.Annotations == nil {
			out.Annotations = make(map[string]string, len(plat.Annotations))
		}
		maps.Copy(out.Annotations, plat.Annotations)
	}
	return out
}

func parseCompressionValue(raw, flagName string) (ocifs.Compression, error) {
	switch raw {
	case "", "gzip":
		return ocifs.CompressionGzip, nil
	case "zstd":
		return ocifs.CompressionZstd, nil
	case "none":
		return ocifs.CompressionNone, nil
	default:
		return 0, &cliUsageError{kind: usageErrInvalidChoice, flag: flagName, value: raw}
	}
}

func parseOctalMode(raw string) (fs.FileMode, error) {
	if strings.TrimSpace(raw) == "" {
		return 0, &cliUsageError{kind: usageErrBuildSpec, value: "empty override mode"}
	}
	u, err := strconv.ParseUint(raw, 8, 32)
	if err != nil || u > 0o7777 {
		return 0, &cliUsageError{kind: usageErrBuildSpec, value: "invalid octal override mode " + strconv.Quote(raw), err: err}
	}
	return fs.FileMode(u), nil
}

func hasExplicitPathPrefix(s string) bool {
	if isWindowsAbsPath(s) || strings.HasPrefix(s, "/") || strings.HasPrefix(s, `\`) {
		return true
	}
	return strings.HasPrefix(s, "./") || strings.HasPrefix(s, "../") ||
		strings.HasPrefix(s, `.\`) || strings.HasPrefix(s, `..\`) ||
		s == "." || s == ".."
}

func isExistingDir(p string) bool {
	fi, err := os.Stat(p)
	return err == nil && fi.IsDir()
}

func resolveBaseSourceValue(ctx context.Context, goos, baseDir, raw, flagLabel string, cache map[string]*ocifs.Index) (ocifs.BaseSource, error) {
	if strings.TrimSpace(raw) == "" {
		return ocifs.BaseSource{}, &cliUsageError{kind: usageErrEmptyValue, flag: flagLabel}
	}
	candidate := resolvePathForGOOS(goos, baseDir, raw)
	if isExistingDir(candidate) || hasExplicitPathPrefix(raw) {
		idx, err := readCachedLayout(ctx, goos, candidate, cache)
		if err != nil {
			return ocifs.BaseSource{}, err
		}
		return ocifs.BaseSource{Index: idx}, nil
	}
	if err := validateRemoteBaseDigestRef(raw, flagLabel); err != nil {
		return ocifs.BaseSource{}, err
	}
	return ocifs.BaseSource{Ref: raw}, nil
}

func readCachedLayout(ctx context.Context, goos, dir string, cache map[string]*ocifs.Index) (*ocifs.Index, error) {
	clean := cleanPathForGOOS(goos, dir)
	if hit, ok := cache[clean]; ok {
		return hit, nil
	}
	idx, err := ocifs.ReadLayout(ctx, clean)
	if err != nil {
		return nil, err
	}
	cache[clean] = idx
	return idx, nil
}

func readBoundedBuildSpec(r io.Reader) (buildSpecJSON, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxBuildSpecBytes+1))
	if err != nil {
		return buildSpecJSON{}, err
	}
	if len(data) > maxBuildSpecBytes {
		return buildSpecJSON{}, &cliUsageError{kind: usageErrBuildSpec, value: "build spec exceeds 16 MiB"}
	}
	return decodeStrictBuildSpec(bytes.NewReader(data))
}

func decodeStrictBuildSpec(r io.Reader) (buildSpecJSON, error) {
	var spec buildSpecJSON
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&spec); err != nil {
		return buildSpecJSON{}, &cliUsageError{kind: usageErrBuildSpec, err: err}
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return buildSpecJSON{}, &cliUsageError{kind: usageErrBuildSpec, value: "trailing JSON value"}
		}
		return buildSpecJSON{}, &cliUsageError{kind: usageErrBuildSpec, value: "trailing JSON data", err: err}
	}
	return spec, nil
}

type pushOutputJSON struct {
	Reference string              `json:"reference"`
	Digest    string              `json:"digest"`
	Unchanged bool                `json:"unchanged"`
	Platforms []platformEntryJSON `json:"platforms"`
}

type buildOutputJSON struct {
	Digest    string              `json:"digest"`
	Platforms []platformEntryJSON `json:"platforms"`
	Layout    string              `json:"layout,omitempty"`
	LocalRef  string              `json:"local_ref,omitempty"`
	Pushed    *pushOutputJSON     `json:"pushed,omitempty"`
}

func newBuildCmd(env cliEnv) *cobra.Command {
	var (
		fileFlag                string
		platformsFlag           []string
		baseFlag                string
		layersFlag              []string
		executablesFlag         []string
		requireExecutablesFlag  bool
		forbidSymlinksFlag      bool
		allowCaseCollisionsFlag bool
		compressionFlag         string
		entrypointFlag          []string
		clearEntrypointFlag     bool
		requireEntrypointFlag   bool
		cmdFlag                 []string
		clearCmdFlag            bool
		envFlag                 []string
		clearBaseEnvFlag        bool
		userFlag                string
		workingDirFlag          string
		stopSignalFlag          string
		exposeFlag              []string
		volumeFlag              []string
		labelFlag               []string
		annotationFlag          []string
		layoutFlag              string
		loadFlag                bool
		workdirFlag             string
		pushFlag                string
		forceFlag               bool
		jsonOut                 bool
	)

	cmd := &cobra.Command{
		Use:     "build",
		GroupID: groupOCI,
		Short:   "Assemble a deterministic multi-platform OCI image index without a container daemon",
		Args:    noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			goos := env.effectiveGOOS()
			cwd := env.effectiveCwd()
			layoutCache := make(map[string]*ocifs.Index)

			if cmd.Flags().Changed("entrypoint") && clearEntrypointFlag {
				return &cliUsageError{kind: usageErrMutuallyExclusive, flag: "--entrypoint and --clear-entrypoint"}
			}
			if cmd.Flags().Changed("cmd") && clearCmdFlag {
				return &cliUsageError{kind: usageErrMutuallyExclusive, flag: "--cmd and --clear-cmd"}
			}
			if !loadFlag && cmd.Flags().Changed("workdir") {
				return &cliUsageError{kind: usageErrMutuallyExclusive, flag: "--workdir requires --load"}
			}
			hasLayerModifiers := cmd.Flags().Changed("executable") ||
				cmd.Flags().Changed("require-executables") ||
				cmd.Flags().Changed("forbid-symlinks") ||
				cmd.Flags().Changed("allow-case-collisions")
			if len(layersFlag) == 0 && hasLayerModifiers {
				return &cliUsageError{kind: usageErrMissingRequired, flag: "--layer"}
			}
			hasLayout := cmd.Flags().Changed("layout")
			var resolvedLayoutDir string
			if hasLayout {
				if err := requireNonEmpty(layoutFlag, "--layout"); err != nil {
					return err
				}
				resolvedLayoutDir = resolvePathForGOOS(goos, cwd, layoutFlag)
			}
			hasPush := cmd.Flags().Changed("push")
			if hasPush {
				if err := requireNonEmpty(pushFlag, "--push"); err != nil {
					return err
				}
				if err := validateRemotePushTag(pushFlag, "--push"); err != nil {
					return err
				}
			}
			if forceFlag && !hasPush {
				return &cliUsageError{kind: usageErrMissingRequired, flag: "--push"}
			}

			spec := ocifs.BuildSpec{
				Platforms: make(map[string]ocifs.PlatformSpec),
			}
			var globalCfg ocifs.ImageConfig

			hasFile := cmd.Flags().Changed("file")
			if hasFile {
				if err := requireNonEmpty(fileFlag, "--file"); err != nil {
					return err
				}
				var (
					rawSpec     buildSpecJSON
					specBaseDir string
					err         error
				)
				if fileFlag == "-" {
					specBaseDir = cwd
					rawSpec, err = readBoundedBuildSpec(env.effectiveStdin())
					if err != nil {
						if errors.Is(err, errUsage) {
							return err
						}
						return &cliOpError{op: "read build spec", path: "-", err: err}
					}
				} else {
					specPath := resolvePathForGOOS(goos, cwd, fileFlag)
					specBaseDir = dirForGOOS(goos, specPath)
					f, oerr := os.Open(specPath)
					if oerr != nil {
						return &cliOpError{op: "read build spec", path: specPath, err: oerr}
					}
					if fi, serr := f.Stat(); serr == nil && fi.Size() > maxBuildSpecBytes {
						_ = f.Close()
						return &cliUsageError{kind: usageErrBuildSpec, value: "build spec exceeds 16 MiB"}
					}
					rawSpec, err = readBoundedBuildSpec(f)
					_ = f.Close()
					if err != nil {
						if errors.Is(err, errUsage) {
							return err
						}
						return &cliOpError{op: "read build spec", path: specPath, err: err}
					}
				}

				comp, err := parseCompressionValue(rawSpec.Compression, "compression")
				if err != nil {
					return err
				}
				if err := validateStringMapForCLI("annotation", rawSpec.Annotations); err != nil {
					return err
				}
				globalCfg = rawSpec.Config.toOCIFS()
				if err := validateImageConfigForCLI(globalCfg); err != nil {
					return err
				}
				spec.Compression = comp
				if len(rawSpec.Annotations) > 0 {
					spec.Annotations = maps.Clone(rawSpec.Annotations)
				}

				for _, platKey := range slices.Sorted(maps.Keys(rawSpec.Platforms)) {
					ps := rawSpec.Platforms[platKey]
					if _, err := parsePlatformValue(platKey, "platforms"); err != nil {
						return err
					}
					var platCfgPtr *ocifs.ImageConfig
					if ps.Config != nil {
						c := ps.Config.toOCIFS()
						if err := validateImageConfigForCLI(c); err != nil {
							return err
						}
						platCfgPtr = &c
					}
					mergedCfg := mergeImageConfigs(globalCfg, platCfgPtr)
					outPS := ocifs.PlatformSpec{
						Config: &mergedCfg,
					}
					for _, ls := range ps.Layers {
						var ovs map[string]ocifs.EntryOverride
						if len(ls.Overrides) > 0 {
							ovs = make(map[string]ocifs.EntryOverride, len(ls.Overrides))
							for _, rawKey := range slices.Sorted(maps.Keys(ls.Overrides)) {
								ov := ls.Overrides[rawKey]
								cleanKey, ok := cleanContainerNonRootPath(rawKey)
								if !ok {
									return &cliUsageError{kind: usageErrBuildSpec, value: "invalid override path " + strconv.Quote(rawKey)}
								}
								if _, dup := ovs[cleanKey]; dup {
									return &cliUsageError{kind: usageErrBuildSpec, value: "duplicate override path " + strconv.Quote(rawKey)}
								}
								var outOv ocifs.EntryOverride
								if ov.Mode != nil {
									m, err := parseOctalMode(*ov.Mode)
									if err != nil {
										return err
									}
									outOv.Mode = &m
								}
								if ov.UID != nil {
									if *ov.UID < 0 {
										return &cliUsageError{kind: usageErrBuildSpec, value: "override uid must be non-negative"}
									}
									u := *ov.UID
									outOv.UID = &u
								}
								if ov.GID != nil {
									if *ov.GID < 0 {
										return &cliUsageError{kind: usageErrBuildSpec, value: "override gid must be non-negative"}
									}
									g := *ov.GID
									outOv.GID = &g
								}
								ovs[cleanKey] = outOv
							}
						}
						outLayer := ocifs.LayerSource{
							Dir:                 ls.Dir,
							Executables:         slices.Clone(ls.Executables),
							RequireExecutables:  ls.RequireExecutables,
							ForbidSymlinks:      ls.ForbidSymlinks,
							AllowCaseCollisions: ls.AllowCaseCollisions,
							UID:                 ls.UID,
							GID:                 ls.GID,
							Overrides:           ovs,
						}
						if err := validateLayerSourceForCLI(outLayer); err != nil {
							return err
						}
						outLayer.Dir = resolvePathForGOOS(goos, specBaseDir, ls.Dir)
						outPS.Layers = append(outPS.Layers, outLayer)
					}
					if ps.Base != nil {
						if ps.Base.isString {
							if strings.TrimSpace(ps.Base.raw) == "" {
								return &cliUsageError{kind: usageErrBuildSpec, value: "platform base must not be empty"}
							}
							bs, err := resolveBaseSourceValue(ctx, goos, specBaseDir, ps.Base.raw, "base", layoutCache)
							if err != nil {
								return err
							}
							outPS.Base = bs
						} else {
							refTrim := strings.TrimSpace(ps.Base.Ref)
							layoutTrim := strings.TrimSpace(ps.Base.Layout)
							if (ps.Base.Ref != "" && refTrim == "") || (ps.Base.Layout != "" && layoutTrim == "") {
								return &cliUsageError{kind: usageErrBuildSpec, value: "platform base ref/layout must not be whitespace"}
							}
							hasRef := refTrim != ""
							hasBaseLayout := layoutTrim != ""
							if hasRef && hasBaseLayout {
								return &cliUsageError{kind: usageErrMutuallyExclusive, flag: "base.ref and base.layout"}
							}
							if !hasRef && !hasBaseLayout {
								return &cliUsageError{kind: usageErrBuildSpec, value: "platform base requires ref or layout"}
							}
							if hasRef {
								if err := validateRemoteBaseDigestRef(ps.Base.Ref, "base.ref"); err != nil {
									return err
								}
								outPS.Base = ocifs.BaseSource{Ref: ps.Base.Ref}
							} else {
								idx, err := readCachedLayout(ctx, goos, resolvePathForGOOS(goos, specBaseDir, ps.Base.Layout), layoutCache)
								if err != nil {
									return err
								}
								outPS.Base = ocifs.BaseSource{Index: idx}
							}
						}
					}
					spec.Platforms[platKey] = outPS
				}
			}

			if !hasFile && len(platformsFlag) == 0 {
				return &cliUsageError{kind: usageErrMissingRequired, flag: "--platform"}
			}

			var targetPlatforms []string
			if len(platformsFlag) > 0 {
				seenPlatforms := make(map[string]bool, len(platformsFlag))
				for _, p := range platformsFlag {
					parsedPlat, err := parsePlatformValue(p, "--platform")
					if err != nil {
						return err
					}
					canonicalPlat := formatPlatform(parsedPlat)
					if seenPlatforms[canonicalPlat] {
						return &cliUsageError{kind: usageErrBuildSpec, value: "duplicate --platform " + strconv.Quote(p)}
					}
					seenPlatforms[canonicalPlat] = true
					if _, exists := spec.Platforms[canonicalPlat]; !exists {
						cfgCopy := mergeImageConfigs(globalCfg, nil)
						spec.Platforms[canonicalPlat] = ocifs.PlatformSpec{Config: &cfgCopy}
					}
					targetPlatforms = append(targetPlatforms, canonicalPlat)
				}
			} else {
				targetPlatforms = slices.Sorted(maps.Keys(spec.Platforms))
			}
			if len(spec.Platforms) == 0 {
				return &cliUsageError{kind: usageErrMissingRequired, flag: "--platform"}
			}

			if cmd.Flags().Changed("compression") {
				if err := requireNonEmpty(compressionFlag, "--compression"); err != nil {
					return err
				}
				comp, err := parseCompressionValue(compressionFlag, "--compression")
				if err != nil {
					return err
				}
				spec.Compression = comp
			}

			if cmd.Flags().Changed("env") {
				for _, kv := range envFlag {
					if err := parseEnvKeyValue(kv, "--env"); err != nil {
						return err
					}
				}
			}
			type kvPair struct{ k, v string }
			var cliLabels []kvPair
			if len(labelFlag) > 0 {
				cliLabels = make([]kvPair, 0, len(labelFlag))
				for _, kv := range labelFlag {
					k, v, err := parseKeyValue(kv, "--label")
					if err != nil {
						return err
					}
					cliLabels = append(cliLabels, kvPair{k: k, v: v})
				}
			}
			if len(annotationFlag) > 0 {
				if spec.Annotations == nil {
					spec.Annotations = make(map[string]string, len(annotationFlag))
				}
				for _, kv := range annotationFlag {
					k, v, err := parseKeyValue(kv, "--annotation")
					if err != nil {
						return err
					}
					spec.Annotations[k] = v
				}
			}

			for _, p := range targetPlatforms {
				ps := spec.Platforms[p]
				ic := ps.Config
				if cmd.Flags().Changed("entrypoint") {
					ic.Entrypoint = slices.Clone(entrypointFlag)
					ic.ClearEntrypoint = false
				}
				if cmd.Flags().Changed("clear-entrypoint") {
					ic.ClearEntrypoint = clearEntrypointFlag
					if clearEntrypointFlag {
						ic.Entrypoint = nil
						ic.RequireEntrypointInLayers = false
					}
				}
				if cmd.Flags().Changed("require-entrypoint") {
					ic.RequireEntrypointInLayers = requireEntrypointFlag
				}
				if cmd.Flags().Changed("cmd") {
					ic.Cmd = slices.Clone(cmdFlag)
					ic.ClearCmd = false
				}
				if cmd.Flags().Changed("clear-cmd") {
					ic.ClearCmd = clearCmdFlag
					if clearCmdFlag {
						ic.Cmd = nil
					}
				}
				if cmd.Flags().Changed("env") {
					ic.Env = mergeEnvSlice(ic.Env, envFlag)
				}
				if cmd.Flags().Changed("clear-base-env") {
					ic.ClearBaseEnv = clearBaseEnvFlag
				}
				if cmd.Flags().Changed("user") {
					ic.User = userFlag
				}
				if cmd.Flags().Changed("working-dir") {
					ic.WorkingDir = workingDirFlag
				}
				if cmd.Flags().Changed("stop-signal") {
					ic.StopSignal = stopSignalFlag
				}
				if cmd.Flags().Changed("expose") {
					ic.ExposedPorts = append(ic.ExposedPorts, exposeFlag...)
				}
				if cmd.Flags().Changed("volume") {
					ic.Volumes = append(ic.Volumes, volumeFlag...)
				}
				if len(cliLabels) > 0 {
					if ic.Labels == nil {
						ic.Labels = make(map[string]string, len(cliLabels))
					}
					for _, kv := range cliLabels {
						ic.Labels[kv.k] = kv.v
					}
				}
				if err := validateImageConfigForCLI(*ic); err != nil {
					return err
				}
				spec.Platforms[p] = ps
			}

			if len(layersFlag) > 0 {
				cliLayers := make([]ocifs.LayerSource, 0, len(layersFlag))
				for _, dir := range layersFlag {
					if err := requireNonEmpty(dir, "--layer"); err != nil {
						return err
					}
					ls := ocifs.LayerSource{
						Dir:                 resolvePathForGOOS(goos, cwd, dir),
						Executables:         slices.Clone(executablesFlag),
						RequireExecutables:  requireExecutablesFlag,
						ForbidSymlinks:      forbidSymlinksFlag,
						AllowCaseCollisions: allowCaseCollisionsFlag,
					}
					if err := validateLayerSourceForCLI(ls); err != nil {
						return err
					}
					cliLayers = append(cliLayers, ls)
				}
				for _, p := range targetPlatforms {
					ps := spec.Platforms[p]
					ps.Layers = append(ps.Layers, cliLayers...)
					spec.Platforms[p] = ps
				}
			}

			if cmd.Flags().Changed("base") {
				bs, err := resolveBaseSourceValue(ctx, goos, cwd, baseFlag, "--base", layoutCache)
				if err != nil {
					return err
				}
				for _, p := range targetPlatforms {
					ps := spec.Platforms[p]
					ps.Base = bs
					spec.Platforms[p] = ps
				}
			}

			for _, p := range slices.Sorted(maps.Keys(spec.Platforms)) {
				ps := spec.Platforms[p]
				ic := ps.Config
				if ic.RequireEntrypointInLayers {
					hasBase := ps.Base.Ref != "" || ps.Base.Index != nil
					if ic.ClearEntrypoint ||
						(len(ic.Entrypoint) > 0 && !strings.HasPrefix(ic.Entrypoint[0], "/")) ||
						(len(ic.Entrypoint) == 0 && !hasBase) {
						return &cliUsageError{kind: usageErrBuildSpec, value: "require_entrypoint requires an absolute /... entrypoint"}
					}
				}
			}

			reg := env.newRegistry()
			idx, err := ocifs.BuildIndex(ctx, spec, ocifs.BuildWithRegistry(reg))
			if err != nil {
				return err
			}

			if hasLayout {
				if err := idx.WriteLayout(resolvedLayoutDir); err != nil {
					return err
				}
			}

			var localRef string
			if loadFlag {
				ofs, err := env.openStore(cmd, workdirFlag, true, false, "")
				if err != nil {
					return err
				}
				defer ofs.Close()
				h, err := ofs.LoadIndex(ctx, idx)
				if err != nil {
					return err
				}
				localRef = ocifs.LocalRef(h)
			}

			var pushedJSON *pushOutputJSON
			if hasPush {
				var pushOpts []ocifs.PushOption
				if forceFlag {
					pushOpts = append(pushOpts, ocifs.PushWithForce())
				}
				pushed, err := reg.Push(ctx, pushFlag, idx, pushOpts...)
				if err != nil {
					return err
				}
				pushedJSON = &pushOutputJSON{
					Reference: pushed.Reference,
					Digest:    pushed.Digest.String(),
					Unchanged: pushed.Unchanged,
					Platforms: toPlatformEntriesJSON(pushed.Platforms),
				}
			}

			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), buildOutputJSON{
					Digest:    idx.Digest().String(),
					Platforms: toPlatformEntriesJSON(idx.Platforms()),
					Layout:    resolvedLayoutDir,
					LocalRef:  localRef,
					Pushed:    pushedJSON,
				})
			}
			return writeLine(cmd.OutOrStdout(), idx.Digest().String())
		},
	}

	cmd.Flags().StringVarP(&fileFlag, "file", "f", "", "JSON build specification file or - for stdin")
	cmd.Flags().StringArrayVar(&platformsFlag, "platform", nil, "Target platform (<os>/<arch>[/<variant>])")
	cmd.Flags().StringVar(&baseFlag, "base", "", "Base image digest reference or OCI layout directory")
	cmd.Flags().StringArrayVar(&layersFlag, "layer", nil, "Directory tree to package as a deterministic layer")
	cmd.Flags().StringArrayVar(&executablesFlag, "executable", nil, "Container path inside --layer marked executable")
	cmd.Flags().BoolVar(&requireExecutablesFlag, "require-executables", false, "Require every --executable path to match a regular file")
	cmd.Flags().BoolVar(&forbidSymlinksFlag, "forbid-symlinks", false, "Reject symbolic links in --layer directories")
	cmd.Flags().BoolVar(&allowCaseCollisionsFlag, "allow-case-collisions", false, "Allow ASCII case-colliding paths in --layer directories")
	cmd.Flags().StringVar(&compressionFlag, "compression", "", "Layer compression (gzip|zstd|none)")
	cmd.Flags().StringArrayVar(&entrypointFlag, "entrypoint", nil, "Container entrypoint argument")
	cmd.Flags().BoolVar(&clearEntrypointFlag, "clear-entrypoint", false, "Clear inherited base entrypoint")
	cmd.Flags().BoolVar(&requireEntrypointFlag, "require-entrypoint", false, "Require entrypoint binary in added layers")
	cmd.Flags().StringArrayVar(&cmdFlag, "cmd", nil, "Container default command argument")
	cmd.Flags().BoolVar(&clearCmdFlag, "clear-cmd", false, "Clear inherited base cmd")
	cmd.Flags().StringArrayVar(&envFlag, "env", nil, "Environment variable (KEY=VALUE)")
	cmd.Flags().BoolVar(&clearBaseEnvFlag, "clear-base-env", false, "Clear inherited base environment variables")
	cmd.Flags().StringVar(&userFlag, "user", "", "Container execution user")
	cmd.Flags().StringVar(&workingDirFlag, "working-dir", "", "Container working directory")
	cmd.Flags().StringVar(&stopSignalFlag, "stop-signal", "", "Container stop signal")
	cmd.Flags().StringArrayVar(&exposeFlag, "expose", nil, "Exposed port (<port>[/tcp|/udp])")
	cmd.Flags().StringArrayVar(&volumeFlag, "volume", nil, "Container volume mountpoint")
	cmd.Flags().StringArrayVar(&labelFlag, "label", nil, "Image configuration label (KEY=VALUE)")
	cmd.Flags().StringArrayVar(&annotationFlag, "annotation", nil, "Top-level OCI index annotation (KEY=VALUE)")
	cmd.Flags().StringVar(&layoutFlag, "layout", "", "Write built index to a new OCI Image Layout directory")
	cmd.Flags().BoolVar(&loadFlag, "load", false, "Ingest built index into the local ocifs store")
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory (used only with --load)")
	cmd.Flags().StringVar(&pushFlag, "push", "", "Publish built index to an explicit OCI tag reference")
	cmd.Flags().BoolVar(&forceFlag, "force", false, "Overwrite --push tag if it points to another digest")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	return cmd
}

func newLayoutCmd(env cliEnv) *cobra.Command {
	layoutCmd := &cobra.Command{
		Use:     "layout",
		GroupID: groupOCI,
		Short:   "Inspect and verify offline OCI Image Layout directories",
		Args:    subcommandOnlyArgs,
		RunE:    subcommandOnlyArgs,
	}
	layoutCmd.AddCommand(newLayoutVerifyCmd(env))
	return layoutCmd
}

func newLayoutVerifyCmd(env cliEnv) *cobra.Command {
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "verify <dir>",
		Short: "Cryptographically verify an on-disk OCI Image Layout directory offline",
		Args:  exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := requireNonEmpty(args[0], "dir"); err != nil {
				return err
			}
			resolvedDir := env.resolvePath(args[0])
			idx, err := ocifs.ReadLayout(cmd.Context(), resolvedDir)
			if err != nil {
				return err
			}
			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), layoutOutputJSON{
					Digest:    idx.Digest().String(),
					Path:      resolvedDir,
					Platforms: toPlatformEntriesJSON(idx.Platforms()),
				})
			}
			var buf bytes.Buffer
			buf.WriteString(idx.Digest().String() + "\n")
			for _, p := range idx.Platforms() {
				buf.WriteString(p.Platform + "\t" + p.Digest.String() + "\n")
			}
			_, err = cmd.OutOrStdout().Write(buf.Bytes())
			return err
		},
	}
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	return cmd
}

func newPushCmd(env cliEnv) *cobra.Command {
	var (
		workdirFlag  string
		fromFlag     string
		platformFlag string
		policyFlag   string
		forceFlag    bool
		jsonOut      bool
	)
	cmd := &cobra.Command{
		Use:     "push <source> <tag>",
		GroupID: groupOCI,
		Short:   "Publish an OCI layout directory or stored image/index to a remote tag",
		Args:    exactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			source, tag := args[0], args[1]
			if err := requireNonEmpty(source, "source"); err != nil {
				return err
			}
			if err := requireNonEmpty(tag, "tag"); err != nil {
				return err
			}
			switch fromFlag {
			case "auto", "layout", "store":
			default:
				return &cliUsageError{kind: usageErrInvalidChoice, flag: "--from", value: fromFlag}
			}

			mode := fromFlag
			var resolvedSource string
			if mode == "auto" {
				if _, isLocalOrBare := parseBareOrLocalDigest(source); isLocalOrBare {
					mode = "store"
				} else {
					cand := env.resolvePath(source)
					if isExistingDir(cand) || hasExplicitPathPrefix(source) {
						mode = "layout"
						resolvedSource = cand
					} else {
						mode = "store"
					}
				}
			}

			var pushOpts []ocifs.PushOption
			if forceFlag {
				pushOpts = append(pushOpts, ocifs.PushWithForce())
			}

			var pushed *ocifs.Pushed
			if mode == "layout" {
				if cmd.Flags().Changed("platform") {
					return &cliUsageError{kind: usageErrMutuallyExclusive, flag: "--platform and layout source"}
				}
				if cmd.Flags().Changed("policy") {
					return &cliUsageError{kind: usageErrMutuallyExclusive, flag: "--policy and layout source"}
				}
				if cmd.Flags().Changed("workdir") {
					return &cliUsageError{kind: usageErrMutuallyExclusive, flag: "--workdir and layout source"}
				}
				if resolvedSource == "" {
					resolvedSource = env.resolvePath(source)
				}
				idx, err := ocifs.ReadLayout(cmd.Context(), resolvedSource)
				if err != nil {
					return err
				}
				pushed, err = env.newRegistry().Push(cmd.Context(), tag, idx, pushOpts...)
				if err != nil {
					return err
				}
			} else {
				plat, err := parseOptionalPlatformFlag(cmd, platformFlag)
				if err != nil {
					return err
				}
				ofs, err := env.openStore(cmd, workdirFlag, true, true, policyFlag)
				if err != nil {
					return err
				}
				defer ofs.Close()

				idx, err := exportStoreIndex(cmd.Context(), ofs, source, plat)
				if err != nil {
					return err
				}
				pushed, err = ofs.Registry().Push(cmd.Context(), tag, idx, pushOpts...)
				if err != nil {
					return err
				}
			}

			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), pushOutputJSON{
					Reference: pushed.Reference,
					Digest:    pushed.Digest.String(),
					Unchanged: pushed.Unchanged,
					Platforms: toPlatformEntriesJSON(pushed.Platforms),
				})
			}
			return writeLine(cmd.OutOrStdout(), pushed.Digest.String())
		},
	}
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory (store mode only)")
	cmd.Flags().StringVar(&fromFlag, "from", "auto", "Source kind (auto|layout|store)")
	cmd.Flags().StringVar(&platformFlag, "platform", "", "Target platform (<os>/<arch>[/<variant>])")
	cmd.Flags().StringVar(&policyFlag, "policy", "", "Pull policy (if-not-present|always|never)")
	cmd.Flags().BoolVar(&forceFlag, "force", false, "Overwrite destination tag if it points to another digest")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	return cmd
}

type tagsOutputJSON struct {
	Repository string   `json:"repository"`
	Tags       []string `json:"tags"`
}

func newTagsCmd(env cliEnv) *cobra.Command {
	var jsonOut bool
	cmd := &cobra.Command{
		Use:     "tags <repository>",
		GroupID: groupOCI,
		Short:   "List tags in a remote OCI repository across paginated responses",
		Args:    exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := requireNonEmpty(args[0], "repository"); err != nil {
				return err
			}
			tags, err := env.newRegistry().ListTags(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), tagsOutputJSON{
					Repository: args[0],
					Tags:       tags,
				})
			}
			var buf bytes.Buffer
			for _, t := range tags {
				buf.WriteString(displayCell(t) + "\n")
			}
			_, err = cmd.OutOrStdout().Write(buf.Bytes())
			return err
		},
	}
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	return cmd
}

type carrierEntryJSON struct {
	Kind             string `json:"kind"`
	Where            string `json:"where"`
	Bytes            int    `json:"bytes"`
	Signature        string `json:"signature,omitempty"`
	Certificate      string `json:"certificate,omitempty"`
	Chain            string `json:"chain,omitempty"`
	RekorBundle      string `json:"rekor_bundle,omitempty"`
	RFC3161Timestamp string `json:"rfc3161_timestamp,omitempty"`
}

type carriersOutputJSON struct {
	Reference string             `json:"reference"`
	Digest    string             `json:"digest"`
	Carriers  []carrierEntryJSON `json:"carriers"`
	Rejected  []string           `json:"rejected"`
}

func newCarriersCmd(env cliEnv) *cobra.Command {
	var (
		digestFlag string
		jsonOut    bool
	)
	cmd := &cobra.Command{
		Use:     "carriers <reference>",
		GroupID: groupOCI,
		Short:   "Discover Sigstore bundle and cosign signature carriers for an OCI artifact",
		Args:    exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			reference := args[0]
			if err := requireNonEmpty(reference, "reference"); err != nil {
				return err
			}
			reg := env.newRegistry()
			ctx := cmd.Context()

			var targetDigest v1.Hash
			if cmd.Flags().Changed("digest") {
				var err error
				targetDigest, err = parseDigestFlag(digestFlag, "--digest")
				if err != nil {
					return err
				}
			} else if d, err := name.NewDigest(reference, name.StrictValidation); err == nil && !isLocalRegistryHost(d.Context().RegistryStr()) {
				targetDigest, _ = v1.NewHash(d.DigestStr())
			} else {
				var err error
				targetDigest, err = reg.Resolve(ctx, reference)
				if err != nil {
					return err
				}
			}

			carriers := []carrierEntryJSON{}
			rejected := []string{}
			errOut := cmd.ErrOrStderr()

			for c, err := range reg.DiscoverCarriers(ctx, reference, targetDigest) {
				if err != nil {
					if errors.Is(err, ocifs.ErrRejectedCarrier) {
						_, _ = io.WriteString(errOut, "ocifs: warning: "+err.Error()+"\n")
						rejected = append(rejected, err.Error())
						continue
					}
					return err
				}
				entry := carrierEntryJSON{
					Where: c.Where,
				}
				switch c.Kind {
				case ocifs.CarrierSigstoreBundle:
					entry.Kind = "sigstore-bundle"
					entry.Bytes = len(c.BundleJSON)
				case ocifs.CarrierSimpleSigning:
					entry.Kind = "simple-signing"
					if c.SimpleSigning != nil {
						entry.Bytes = len(c.SimpleSigning.Payload)
						entry.Signature = c.SimpleSigning.Signature
						entry.Certificate = c.SimpleSigning.Certificate
						entry.Chain = c.SimpleSigning.Chain
						entry.RekorBundle = c.SimpleSigning.RekorBundle
						entry.RFC3161Timestamp = c.SimpleSigning.RFC3161Timestamp
					}
				}
				carriers = append(carriers, entry)
			}

			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), carriersOutputJSON{
					Reference: reference,
					Digest:    targetDigest.String(),
					Carriers:  carriers,
					Rejected:  rejected,
				})
			}

			var buf bytes.Buffer
			tw := tabwriter.NewWriter(&buf, 0, 0, 2, ' ', 0)
			_, _ = io.WriteString(tw, "KIND\tWHERE\tBYTES\n")
			for _, c := range carriers {
				_, _ = io.WriteString(tw, c.Kind+"\t"+displayCell(c.Where)+"\t"+strconv.Itoa(c.Bytes)+"\n")
			}
			_ = tw.Flush()
			_, err := cmd.OutOrStdout().Write(buf.Bytes())
			return err
		},
	}
	cmd.Flags().StringVar(&digestFlag, "digest", "", "Explicit subject digest (<sha256:hex>) instead of resolving reference")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	return cmd
}
