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
	"syscall"
	"text/tabwriter"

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

func validateRemoteBaseDigestRef(raw, flagLabel string) error {
	if _, err := ocifs.ParseRemoteDigestReference(raw); err != nil {
		return &cliUsageError{kind: usageErrInvalidDigest, flag: flagLabel, value: raw, err: err}
	}
	return nil
}

func validateRemotePushTag(raw, flagLabel string) error {
	if _, err := ocifs.ParseTag(raw); err != nil {
		return &cliUsageError{kind: usageErrInvalidChoice, flag: flagLabel, value: raw, err: err}
	}
	return nil
}

func mergeEnvSlice(base, additions []string) []string {
	out := slices.Clone(base)
	for _, entry := range additions {
		key, _, _ := strings.Cut(entry, "=")
		replaced := false
		w := 0
		for _, cur := range out {
			curKey, _, ok := strings.Cut(cur, "=")
			if ok && curKey == key {
				if !replaced {
					out[w] = entry
					w++
					replaced = true
				}
				continue
			}
			out[w] = cur
			w++
		}
		out = out[:w]
		if !replaced {
			out = append(out, entry)
		}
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

func isIgnorableBaseDetectErr(derr error, raw string) bool {
	if errors.Is(derr, ocifs.ErrArtifactFormat) || errors.Is(derr, fs.ErrPermission) {
		return false
	}
	if errors.Is(derr, fs.ErrNotExist) || errors.Is(derr, syscall.ENOTDIR) {
		return true
	}
	_, err := ocifs.ParseRemoteDigestReference(raw)
	return err == nil
}

func validateStorePushSource(raw string) error {
	if _, ok := parseBareOrLocalDigest(raw); ok {
		return nil
	}
	_, err := ocifs.ParseStoreReference(raw)
	return err
}

func isValidStorePushSource(raw string) bool {
	return validateStorePushSource(raw) == nil
}

func sortPlatforms(plats []ocifs.Platform) {
	slices.SortFunc(plats, func(a, b ocifs.Platform) int {
		return strings.Compare(a.String(), b.String())
	})
}

type pendingBaseSource struct {
	isAutoString bool
	raw          string
	baseDir      string
	flagLabel    string
}

const pendingBasePlaceholderRef = "example.com/ocifs/pending@sha256:0000000000000000000000000000000000000000000000000000000000000000"

func preMergeEffectiveEntrypointEmpty(global ocifs.ImageConfig, plat *ocifs.ImageConfig) bool {
	if plat != nil {
		if plat.ClearEntrypoint {
			return true
		}
		if len(plat.Entrypoint) > 0 {
			return false
		}
	}
	return len(global.Entrypoint) == 0
}

func validatePreMergeBuildSpec(spec ocifs.BuildSpec, pendingBases map[ocifs.Platform]pendingBaseSource, overridden map[ocifs.Platform]bool) error {
	if len(overridden) > 0 {
		globalReq := spec.Config.RequireEntrypointInLayers
		var cloned map[ocifs.Platform]ocifs.PlatformSpec
		var relaxed map[ocifs.Platform]bool
		for p, ps := range spec.Platforms {
			platReq := globalReq || (ps.Config != nil && ps.Config.RequireEntrypointInLayers)
			if !platReq || !overridden[p] || !preMergeEffectiveEntrypointEmpty(spec.Config, ps.Config) {
				continue
			}
			if cloned == nil {
				cloned = maps.Clone(spec.Platforms)
				relaxed = make(map[ocifs.Platform]bool, len(spec.Platforms))
			}
			relaxed[p] = true
			if ps.Config != nil && ps.Config.RequireEntrypointInLayers {
				cfgCopy := *ps.Config
				cfgCopy.RequireEntrypointInLayers = false
				ps.Config = &cfgCopy
				cloned[p] = ps
			}
		}
		if len(relaxed) > 0 {
			spec.Platforms = cloned
			if globalReq {
				spec.Config.RequireEntrypointInLayers = false
				for p, ps := range spec.Platforms {
					if relaxed[p] {
						continue
					}
					var cfgCopy ocifs.ImageConfig
					if ps.Config != nil {
						cfgCopy = *ps.Config
					}
					cfgCopy.RequireEntrypointInLayers = true
					ps.Config = &cfgCopy
					spec.Platforms[p] = ps
				}
			}
		}
	}
	return validateCLIBuildSpec(spec, pendingBases)
}

func validateCLIBuildSpec(spec ocifs.BuildSpec, pendingBases map[ocifs.Platform]pendingBaseSource) error {
	if len(pendingBases) > 0 {
		cloned := maps.Clone(spec.Platforms)
		for p := range pendingBases {
			ps := cloned[p]
			ps.Base = ocifs.BaseSource{Ref: pendingBasePlaceholderRef}
			cloned[p] = ps
		}
		spec.Platforms = cloned
	}
	return spec.ValidateConfig()
}

func resolveBaseSourceValue(ctx context.Context, goos, baseDir, raw, flagLabel string, cache map[string]*ocifs.Index) (ocifs.BaseSource, error) {
	candidate := resolvePathForGOOS(goos, baseDir, raw)
	if hasExplicitPathPrefix(raw) {
		idx, err := readCachedSource(ctx, goos, candidate, cache)
		if err != nil {
			return ocifs.BaseSource{}, err
		}
		return ocifs.BaseSource{Index: idx}, nil
	}
	_, derr := ocifs.DetectSource(candidate)
	if derr == nil {
		idx, err := readCachedSource(ctx, goos, candidate, cache)
		if err != nil {
			return ocifs.BaseSource{}, err
		}
		return ocifs.BaseSource{Index: idx}, nil
	}
	if !isIgnorableBaseDetectErr(derr, raw) {
		return ocifs.BaseSource{}, derr
	}
	if err := validateRemoteBaseDigestRef(raw, flagLabel); err != nil {
		return ocifs.BaseSource{}, err
	}
	return ocifs.BaseSource{Ref: raw}, nil
}

func readCachedSource(ctx context.Context, goos, srcPath string, cache map[string]*ocifs.Index) (*ocifs.Index, error) {
	clean := cleanPathForGOOS(goos, srcPath)
	if hit, ok := cache[clean]; ok {
		return hit, nil
	}
	idx, err := ocifs.ReadSource(ctx, clean)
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
	From      string              `json:"from,omitempty"`
	Unchanged bool                `json:"unchanged"`
	Platforms []platformEntryJSON `json:"platforms"`
}

type buildOutputJSON struct {
	Digest    string              `json:"digest"`
	Platforms []platformEntryJSON `json:"platforms"`
	Layout    string              `json:"layout,omitempty"`
	Archive   string              `json:"archive,omitempty"`
	LocalRef  string              `json:"local_ref,omitempty"`
	Pushed    *pushOutputJSON     `json:"pushed,omitempty"`
}

func newBuildCmd(env cliEnv) *cobra.Command {
	var (
		fileFlag                string
		platformsFlag           []string
		baseFlag                string
		baseLayoutFlag          string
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
		archiveFlag             string
		loadFlag                bool
		workdirFlag             string
		pushFlag                string
		forceFlag               bool
		jsonOut                 bool
	)

	cmd := &cobra.Command{
		Use:               "build",
		GroupID:           groupOCI,
		Short:             "Assemble a deterministic multi-platform OCI image index without a container daemon",
		Args:              noArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			goos := env.effectiveGOOS()
			cwd := env.effectiveCwd()

			// Phase 1: Validate all pure CLI flags upfront before opening -f or touching disk.
			if cmd.Flags().Changed("base") && cmd.Flags().Changed("base-layout") {
				return &cliUsageError{kind: usageErrMutuallyExclusive, flag: "--base and --base-layout"}
			}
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
			hasPush := cmd.Flags().Changed("push")
			if forceFlag && !hasPush {
				return &cliUsageError{kind: usageErrMissingRequired, flag: "--push"}
			}

			var resolvedWorkDir string
			if loadFlag {
				var err error
				resolvedWorkDir, err = env.resolveWorkDir(cmd.Flags().Changed("workdir"), workdirFlag)
				if err != nil {
					return err
				}
			}

			hasFile := cmd.Flags().Changed("file")
			if hasFile {
				if err := requireNonEmpty(fileFlag, "--file"); err != nil {
					return err
				}
			}
			hasLayout := cmd.Flags().Changed("layout")
			var resolvedLayoutDir string
			if hasLayout {
				if err := requireNonEmpty(layoutFlag, "--layout"); err != nil {
					return err
				}
				resolvedLayoutDir = resolvePathForGOOS(goos, cwd, layoutFlag)
			}
			hasArchive := cmd.Flags().Changed("archive")
			var resolvedArchivePath string
			if hasArchive {
				if err := requireNonEmpty(archiveFlag, "--archive"); err != nil {
					return err
				}
				resolvedArchivePath = resolvePathForGOOS(goos, cwd, archiveFlag)
			}
			if hasPush {
				if err := requireNonEmpty(pushFlag, "--push"); err != nil {
					return err
				}
				if err := validateRemotePushTag(pushFlag, "--push"); err != nil {
					return err
				}
			}

			var cliPlatforms []ocifs.Platform
			if len(platformsFlag) > 0 {
				seenPlatforms := make(map[ocifs.Platform]bool, len(platformsFlag))
				cliPlatforms = make([]ocifs.Platform, 0, len(platformsFlag))
				for _, p := range platformsFlag {
					parsedPlat, err := parsePlatformValue(p, "--platform")
					if err != nil {
						return err
					}
					if seenPlatforms[parsedPlat] {
						return &cliUsageError{kind: usageErrBuildSpec, value: "duplicate --platform " + strconv.Quote(p)}
					}
					seenPlatforms[parsedPlat] = true
					cliPlatforms = append(cliPlatforms, parsedPlat)
				}
			}

			hasCompression := cmd.Flags().Changed("compression")
			var cliCompression ocifs.Compression
			if hasCompression {
				if err := requireNonEmpty(compressionFlag, "--compression"); err != nil {
					return err
				}
				var err error
				cliCompression, err = parseCompressionValue(compressionFlag, "--compression")
				if err != nil {
					return err
				}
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
			var cliAnnotations []kvPair
			if len(annotationFlag) > 0 {
				cliAnnotations = make([]kvPair, 0, len(annotationFlag))
				for _, kv := range annotationFlag {
					k, v, err := parseKeyValue(kv, "--annotation")
					if err != nil {
						return err
					}
					cliAnnotations = append(cliAnnotations, kvPair{k: k, v: v})
				}
			}

			var cliLayers []ocifs.LayerSource
			if len(layersFlag) > 0 {
				cliLayers = make([]ocifs.LayerSource, 0, len(layersFlag))
				for _, dir := range layersFlag {
					if err := requireNonEmpty(dir, "--layer"); err != nil {
						return err
					}
					cliLayers = append(cliLayers, ocifs.LayerSource{
						Dir:                 resolvePathForGOOS(goos, cwd, dir),
						Executables:         slices.Clone(executablesFlag),
						RequireExecutables:  requireExecutablesFlag,
						ForbidSymlinks:      forbidSymlinksFlag,
						AllowCaseCollisions: allowCaseCollisionsFlag,
					})
				}
			}

			hasBaseFlag := cmd.Flags().Changed("base")
			if hasBaseFlag {
				if err := requireNonEmpty(baseFlag, "--base"); err != nil {
					return err
				}
			}
			hasBaseLayoutFlag := cmd.Flags().Changed("base-layout")
			if hasBaseLayoutFlag {
				if err := requireNonEmpty(baseLayoutFlag, "--base-layout"); err != nil {
					return err
				}
			}

			if !hasFile && len(cliPlatforms) == 0 {
				return &cliUsageError{kind: usageErrMissingRequired, flag: "--platform"}
			}

			spec := ocifs.BuildSpec{
				Platforms: make(map[ocifs.Platform]ocifs.PlatformSpec),
			}
			pendingBases := make(map[ocifs.Platform]pendingBaseSource)

			// Phase 2: Read & strictly parse -f JSON schema and validate all unmerged -f pure schema invariants.
			if hasFile {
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
				spec.Compression = comp
				spec.Config = rawSpec.Config.toOCIFS()
				if len(rawSpec.Annotations) > 0 {
					spec.Annotations = maps.Clone(rawSpec.Annotations)
				}

				for _, platKey := range slices.Sorted(maps.Keys(rawSpec.Platforms)) {
					ps := rawSpec.Platforms[platKey]
					parsedPlat, err := parsePlatformValue(platKey, "platforms")
					if err != nil {
						return err
					}
					var platCfgPtr *ocifs.ImageConfig
					if ps.Config != nil {
						c := ps.Config.toOCIFS()
						platCfgPtr = &c
					}
					outPS := ocifs.PlatformSpec{
						Config: platCfgPtr,
					}
					for _, ls := range ps.Layers {
						var ovs map[string]ocifs.EntryOverride
						if len(ls.Overrides) > 0 {
							ovs = make(map[string]ocifs.EntryOverride, len(ls.Overrides))
							for _, rawKey := range slices.Sorted(maps.Keys(ls.Overrides)) {
								ov := ls.Overrides[rawKey]
								var outOv ocifs.EntryOverride
								if ov.Mode != nil {
									m, err := parseOctalMode(*ov.Mode)
									if err != nil {
										return err
									}
									outOv.Mode = &m
								}
								if ov.UID != nil {
									u := *ov.UID
									outOv.UID = &u
								}
								if ov.GID != nil {
									g := *ov.GID
									outOv.GID = &g
								}
								ovs[rawKey] = outOv
							}
						}
						layerDir := ls.Dir
						if strings.TrimSpace(ls.Dir) != "" {
							layerDir = resolvePathForGOOS(goos, specBaseDir, ls.Dir)
						}
						outPS.Layers = append(outPS.Layers, ocifs.LayerSource{
							Dir:                 layerDir,
							Executables:         slices.Clone(ls.Executables),
							RequireExecutables:  ls.RequireExecutables,
							ForbidSymlinks:      ls.ForbidSymlinks,
							AllowCaseCollisions: ls.AllowCaseCollisions,
							UID:                 ls.UID,
							GID:                 ls.GID,
							Overrides:           ovs,
						})
					}
					if ps.Base != nil {
						if ps.Base.isString {
							if strings.TrimSpace(ps.Base.raw) == "" {
								return &cliUsageError{kind: usageErrBuildSpec, value: "platform base must not be empty"}
							}
							if ps.Base.raw != "scratch" {
								pendingBases[parsedPlat] = pendingBaseSource{
									isAutoString: true,
									raw:          ps.Base.raw,
									baseDir:      specBaseDir,
									flagLabel:    "base",
								}
							}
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
								pendingBases[parsedPlat] = pendingBaseSource{
									isAutoString: false,
									raw:          ps.Base.Layout,
									baseDir:      specBaseDir,
									flagLabel:    "base.layout",
								}
							}
						}
					}
					spec.Platforms[parsedPlat] = outPS
				}
				cliOverridesEntrypointRequirement := cmd.Flags().Changed("entrypoint") ||
					cmd.Flags().Changed("require-entrypoint") ||
					(hasBaseFlag && baseFlag != "scratch") ||
					hasBaseLayoutFlag
				var entrypointOverriddenPlatforms map[ocifs.Platform]bool
				if cliOverridesEntrypointRequirement {
					if len(cliPlatforms) > 0 {
						entrypointOverriddenPlatforms = make(map[ocifs.Platform]bool, len(cliPlatforms))
						for _, p := range cliPlatforms {
							entrypointOverriddenPlatforms[p] = true
						}
					} else {
						entrypointOverriddenPlatforms = make(map[ocifs.Platform]bool, len(spec.Platforms))
						for p := range spec.Platforms {
							entrypointOverriddenPlatforms[p] = true
						}
					}
				}
				if err := validatePreMergeBuildSpec(spec, pendingBases, entrypointOverriddenPlatforms); err != nil {
					return err
				}
			}

			// Phase 3: Apply composable CLI overrides and re-validate pure BuildSpec schema.
			var targetPlatforms []ocifs.Platform
			if len(cliPlatforms) > 0 {
				for _, parsedPlat := range cliPlatforms {
					if _, exists := spec.Platforms[parsedPlat]; !exists {
						spec.Platforms[parsedPlat] = ocifs.PlatformSpec{}
					}
				}
				targetPlatforms = cliPlatforms
			} else {
				targetPlatforms = make([]ocifs.Platform, 0, len(spec.Platforms))
				for p := range spec.Platforms {
					targetPlatforms = append(targetPlatforms, p)
				}
				sortPlatforms(targetPlatforms)
			}
			if len(spec.Platforms) == 0 {
				return &cliUsageError{kind: usageErrMissingRequired, flag: "--platform"}
			}

			if hasCompression {
				spec.Compression = cliCompression
			}
			if len(cliAnnotations) > 0 {
				if spec.Annotations == nil {
					spec.Annotations = make(map[string]string, len(cliAnnotations))
				}
				for _, kv := range cliAnnotations {
					spec.Annotations[kv.k] = kv.v
				}
			}

			hasCLIConfigOverrides := cmd.Flags().Changed("entrypoint") ||
				cmd.Flags().Changed("clear-entrypoint") ||
				cmd.Flags().Changed("require-entrypoint") ||
				cmd.Flags().Changed("cmd") ||
				cmd.Flags().Changed("clear-cmd") ||
				cmd.Flags().Changed("env") ||
				cmd.Flags().Changed("clear-base-env") ||
				cmd.Flags().Changed("user") ||
				cmd.Flags().Changed("working-dir") ||
				cmd.Flags().Changed("stop-signal") ||
				cmd.Flags().Changed("expose") ||
				cmd.Flags().Changed("volume") ||
				cmd.Flags().Changed("label")

			if hasCLIConfigOverrides {
				for p, ps := range spec.Platforms {
					merged := mergeImageConfigs(spec.Config, ps.Config)
					ps.Config = &merged
					spec.Platforms[p] = ps
				}
				spec.Config = ocifs.ImageConfig{}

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
					spec.Platforms[p] = ps
				}
			}

			if len(cliLayers) > 0 {
				for _, p := range targetPlatforms {
					ps := spec.Platforms[p]
					ps.Layers = append(ps.Layers, cliLayers...)
					spec.Platforms[p] = ps
				}
			}

			if hasBaseFlag {
				for _, p := range targetPlatforms {
					ps := spec.Platforms[p]
					ps.Base = ocifs.BaseSource{}
					spec.Platforms[p] = ps
					if baseFlag == "scratch" {
						delete(pendingBases, p)
					} else {
						pendingBases[p] = pendingBaseSource{
							isAutoString: true,
							raw:          baseFlag,
							baseDir:      cwd,
							flagLabel:    "--base",
						}
					}
				}
			}
			if hasBaseLayoutFlag {
				for _, p := range targetPlatforms {
					ps := spec.Platforms[p]
					ps.Base = ocifs.BaseSource{}
					spec.Platforms[p] = ps
					pendingBases[p] = pendingBaseSource{
						isAutoString: false,
						raw:          baseLayoutFlag,
						baseDir:      cwd,
						flagLabel:    "--base-layout",
					}
				}
			}

			if err := validateCLIBuildSpec(spec, pendingBases); err != nil {
				return err
			}

			// Phase 4: Resolve surviving pending bases in deterministic platform order and execute BuildIndex + outputs.
			if len(pendingBases) > 0 {
				sourceCache := make(map[string]*ocifs.Index, len(pendingBases))
				pendingPlats := make([]ocifs.Platform, 0, len(pendingBases))
				for p := range pendingBases {
					pendingPlats = append(pendingPlats, p)
				}
				sortPlatforms(pendingPlats)
				for _, p := range pendingPlats {
					pb := pendingBases[p]
					var (
						bs  ocifs.BaseSource
						err error
					)
					if pb.isAutoString {
						bs, err = resolveBaseSourceValue(ctx, goos, pb.baseDir, pb.raw, pb.flagLabel, sourceCache)
					} else {
						var idx *ocifs.Index
						idx, err = readCachedSource(ctx, goos, resolvePathForGOOS(goos, pb.baseDir, pb.raw), sourceCache)
						if err == nil {
							bs = ocifs.BaseSource{Index: idx}
						}
					}
					if err != nil {
						return err
					}
					ps := spec.Platforms[p]
					ps.Base = bs
					spec.Platforms[p] = ps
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

			if hasArchive {
				if err := writeNewIndexArchiveFile(goos, resolvedArchivePath, idx, spec.Compression); err != nil {
					return err
				}
			}

			var localRef string
			if loadFlag {
				ofs, err := env.openStoreAt(resolvedWorkDir, true)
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
					Archive:   resolvedArchivePath,
					LocalRef:  localRef,
					Pushed:    pushedJSON,
				})
			}
			return writeLine(cmd.OutOrStdout(), idx.Digest().String())
		},
	}

	cmd.Flags().StringVarP(&fileFlag, "file", "f", "", "JSON build specification file or - for stdin")
	cmd.Flags().StringArrayVar(&platformsFlag, "platform", nil, "Target platform (<os>/<arch>[/<variant>])")
	cmd.Flags().StringVar(&baseFlag, "base", "", "Base image (scratch, remote digest reference, OCI layout directory, or image archive)")
	cmd.Flags().StringVar(&baseLayoutFlag, "base-layout", "", "Local base OCI layout directory or image archive")
	cmd.Flags().StringArrayVar(&layersFlag, "layer", nil, "Directory tree to package as a deterministic layer")
	cmd.Flags().StringArrayVar(&executablesFlag, "executable", nil, "Container path inside --layer marked executable")
	cmd.Flags().BoolVar(&requireExecutablesFlag, "require-executables", false, "Require every --executable path to match a regular file")
	cmd.Flags().BoolVar(&forbidSymlinksFlag, "forbid-symlinks", false, "Reject symbolic links in --layer directories")
	cmd.Flags().BoolVar(&allowCaseCollisionsFlag, "allow-case-collisions", false, "Allow ASCII case-colliding paths in --layer directories")
	cmd.Flags().StringVar(&compressionFlag, "compression", "", "Layer and archive compression (gzip|zstd|none)")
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
	cmd.Flags().StringVar(&archiveFlag, "archive", "", "Write built index to a new OCI Image Layout archive")
	cmd.Flags().BoolVar(&loadFlag, "load", false, "Ingest built index into the local ocifs store")
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory (used only with --load)")
	cmd.Flags().StringVar(&pushFlag, "push", "", "Publish built index to an explicit OCI tag reference")
	cmd.Flags().BoolVar(&forceFlag, "force", false, "Overwrite --push tag if it points to another digest")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	registerFlagCompletion(cmd, "file", completeFilePathFlag)
	registerFlagCompletion(cmd, "platform", completePlatformsFlag(env))
	registerFlagCompletion(cmd, "base", completeBuildBaseFlag(env))
	registerFlagCompletion(cmd, "base-layout", completeFilePathFlag)
	registerFlagCompletion(cmd, "layer", completeDirFlag)
	registerFlagCompletion(cmd, "executable", cobra.NoFileCompletions)
	registerFlagCompletion(cmd, "compression", completeChoiceFlag(compressionChoices))
	registerFlagCompletion(cmd, "entrypoint", cobra.NoFileCompletions)
	registerFlagCompletion(cmd, "cmd", cobra.NoFileCompletions)
	registerFlagCompletion(cmd, "env", cobra.NoFileCompletions)
	registerFlagCompletion(cmd, "user", cobra.NoFileCompletions)
	registerFlagCompletion(cmd, "working-dir", cobra.NoFileCompletions)
	registerFlagCompletion(cmd, "stop-signal", cobra.NoFileCompletions)
	registerFlagCompletion(cmd, "expose", cobra.NoFileCompletions)
	registerFlagCompletion(cmd, "volume", cobra.NoFileCompletions)
	registerFlagCompletion(cmd, "label", cobra.NoFileCompletions)
	registerFlagCompletion(cmd, "annotation", cobra.NoFileCompletions)
	registerFlagCompletion(cmd, "layout", completeDirFlag)
	registerFlagCompletion(cmd, "archive", completeFilePathFlag)
	registerFlagCompletion(cmd, "workdir", completeDirFlag)
	registerFlagCompletion(cmd, "push", cobra.NoFileCompletions)
	return cmd
}

func newLayoutCmd(env cliEnv) *cobra.Command {
	layoutCmd := &cobra.Command{
		Use:               "layout",
		GroupID:           groupOCI,
		Short:             "Inspect and verify offline OCI Image Layout directories",
		Args:              subcommandOnlyArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE:              subcommandOnlyArgs,
	}
	layoutCmd.AddCommand(newLayoutVerifyCmd(env))
	return layoutCmd
}

func newLayoutVerifyCmd(env cliEnv) *cobra.Command {
	var jsonOut bool
	cmd := &cobra.Command{
		Use:               "verify <dir>",
		Short:             "Cryptographically verify an on-disk OCI Image Layout directory offline",
		Args:              exactArgs(1),
		ValidArgsFunction: completeFirstArgDir,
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
				buf.WriteString(p.Platform.String() + "\t" + p.Digest.String() + "\n")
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
		Use:               "push <source> <tag>",
		GroupID:           groupOCI,
		Short:             "Publish an OCI layout directory, image archive, or stored image/index to a remote tag",
		Args:              exactArgs(2),
		ValidArgsFunction: completePushArgs(env),
		RunE: func(cmd *cobra.Command, args []string) error {
			source, tag := args[0], args[1]
			if err := requireNonEmpty(source, "source"); err != nil {
				return err
			}
			if err := requireNonEmpty(tag, "tag"); err != nil {
				return err
			}
			if err := validateRemotePushTag(tag, "tag"); err != nil {
				return err
			}
			switch fromFlag {
			case "auto", "source", "layout", "store":
			default:
				return &cliUsageError{kind: usageErrInvalidChoice, flag: "--from", value: fromFlag}
			}

			rejectLocalSourceStoreFlags := func(label string) error {
				if cmd.Flags().Changed("platform") {
					return &cliUsageError{kind: usageErrMutuallyExclusive, flag: "--platform and " + label}
				}
				if cmd.Flags().Changed("policy") {
					return &cliUsageError{kind: usageErrMutuallyExclusive, flag: "--policy and " + label}
				}
				if cmd.Flags().Changed("workdir") {
					return &cliUsageError{kind: usageErrMutuallyExclusive, flag: "--workdir and " + label}
				}
				return nil
			}

			var (
				plat   *ocifs.Platform
				policy *ocifs.PullPolicy
			)
			switch fromFlag {
			case "layout":
				if err := rejectLocalSourceStoreFlags("layout source"); err != nil {
					return err
				}
			case "source":
				if err := rejectLocalSourceStoreFlags("local source"); err != nil {
					return err
				}
			default:
				var err error
				plat, err = parseOptionalPlatformFlag(cmd, platformFlag)
				if err != nil {
					return err
				}
				policy, err = parseOptionalPolicyFlag(cmd, policyFlag)
				if err != nil {
					return err
				}
				if cmd.Flags().Changed("workdir") {
					if err := requireNonEmpty(workdirFlag, "--workdir"); err != nil {
						return err
					}
				}
			}

			mode := fromFlag
			var (
				resolvedSource string
				detectedFrom   string
			)
			if mode == "auto" {
				if _, isLocalOrBare := parseBareOrLocalDigest(source); isLocalOrBare {
					mode = "store"
				} else if hasExplicitPathPrefix(source) {
					resolvedSource = env.resolvePath(source)
					mode = "source"
				} else {
					resolvedSource = env.resolvePath(source)
					kind, derr := ocifs.DetectSource(resolvedSource)
					if derr == nil {
						mode = "source"
						switch kind {
						case ocifs.SourceArchive:
							detectedFrom = "archive"
						case ocifs.SourceLayout:
							detectedFrom = "layout"
						default:
							detectedFrom = "source"
						}
					} else if !errors.Is(derr, ocifs.ErrArtifactFormat) && !errors.Is(derr, fs.ErrPermission) && isValidStorePushSource(source) {
						mode = "store"
					} else {
						return derr
					}
				}
			}

			var pushOpts []ocifs.PushOption
			if forceFlag {
				pushOpts = append(pushOpts, ocifs.PushWithForce())
			}

			var pushed *ocifs.Pushed
			switch mode {
			case "layout":
				resolvedSource = env.resolvePath(source)
				idx, err := ocifs.ReadLayout(cmd.Context(), resolvedSource)
				if err != nil {
					return err
				}
				detectedFrom = "layout"
				pushed, err = env.newRegistry().Push(cmd.Context(), tag, idx, pushOpts...)
				if err != nil {
					return err
				}
			case "source":
				if err := rejectLocalSourceStoreFlags("local source"); err != nil {
					return err
				}
				if resolvedSource == "" {
					resolvedSource = env.resolvePath(source)
				}
				if detectedFrom == "" {
					kind, derr := ocifs.DetectSource(resolvedSource)
					if derr != nil {
						return derr
					}
					if kind == ocifs.SourceArchive {
						detectedFrom = "archive"
					} else {
						detectedFrom = "layout"
					}
				}
				idx, err := ocifs.ReadSource(cmd.Context(), resolvedSource)
				if err != nil {
					return err
				}
				pushed, err = env.newRegistry().Push(cmd.Context(), tag, idx, pushOpts...)
				if err != nil {
					return err
				}
			default:
				if err := validateStorePushSource(source); err != nil {
					return err
				}
				ofs, err := env.openStore(cmd, workdirFlag, true)
				if err != nil {
					return err
				}
				defer ofs.Close()

				idx, err := exportStoreIndex(cmd.Context(), ofs, source, plat, policy)
				if err != nil {
					return err
				}
				detectedFrom = "store"
				pushed, err = ofs.Registry().Push(cmd.Context(), tag, idx, pushOpts...)
				if err != nil {
					return err
				}
			}

			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), pushOutputJSON{
					Reference: pushed.Reference,
					Digest:    pushed.Digest.String(),
					From:      detectedFrom,
					Unchanged: pushed.Unchanged,
					Platforms: toPlatformEntriesJSON(pushed.Platforms),
				})
			}
			return writeLine(cmd.OutOrStdout(), pushed.Digest.String())
		},
	}
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory (store mode only)")
	cmd.Flags().StringVar(&fromFlag, "from", "auto", "Source kind (auto|source|layout|store)")
	cmd.Flags().StringVar(&platformFlag, "platform", "", "Target platform (<os>/<arch>[/<variant>])")
	cmd.Flags().StringVar(&policyFlag, "policy", "", "Pull policy (if-not-present|always|never)")
	cmd.Flags().BoolVar(&forceFlag, "force", false, "Overwrite destination tag if it points to another digest")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	registerFlagCompletion(cmd, "workdir", completeDirFlag)
	registerFlagCompletion(cmd, "from", completeChoiceFlag(pushFromChoices))
	registerFlagCompletion(cmd, "platform", completePlatformsFlag(env))
	registerFlagCompletion(cmd, "policy", completeChoiceFlag(policyChoices))
	return cmd
}

type tagsOutputJSON struct {
	Repository string   `json:"repository"`
	Tags       []string `json:"tags"`
}

func newTagsCmd(env cliEnv) *cobra.Command {
	var jsonOut bool
	cmd := &cobra.Command{
		Use:               "tags <repository>",
		GroupID:           groupOCI,
		Short:             "List tags in a remote OCI repository across paginated responses",
		Args:              exactArgs(1),
		ValidArgsFunction: completeFirstArgWith(env, completeRemoteRepositories),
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
		Use:               "carriers <reference>",
		GroupID:           groupOCI,
		Short:             "Discover Sigstore bundle and cosign signature carriers for an OCI artifact",
		Args:              exactArgs(1),
		ValidArgsFunction: completeFirstArgWith(env, completeRemoteReferences),
		RunE: func(cmd *cobra.Command, args []string) error {
			reference := args[0]
			if err := requireNonEmpty(reference, "reference"); err != nil {
				return err
			}
			reg := env.newRegistry()
			ctx := cmd.Context()

			var targetDigest ocifs.Digest
			if cmd.Flags().Changed("digest") {
				var err error
				targetDigest, err = parseDigestFlag(digestFlag, "--digest")
				if err != nil {
					return err
				}
			} else if dref, err := ocifs.ParseRemoteDigestReference(reference); err == nil {
				targetDigest = dref.Digest()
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
	registerFlagCompletion(cmd, "digest", func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		return completeCarrierDigest(cmd, env, args, toComplete)
	})
	return cmd
}
