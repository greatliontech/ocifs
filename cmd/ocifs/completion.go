package main

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/greatliontech/ocifs"
	"github.com/spf13/cobra"
)

const maxCompletionOCIBlobBytes = 4 << 20

type compChoice struct {
	val  string
	desc string
}

var (
	storeRequiredDirs = [...]string{
		"bookkeeping",
		"locks",
		"blobs",
		"oci",
		"mounts",
		"exports",
		"uppers",
	}
	storeRequiredFiles = [...][2]string{
		{"bookkeeping", "db"},
		{"bookkeeping", "db.lock"},
		{"oci", "oci-layout"},
		{"oci", "index.json"},
	}

	shellChoices = []compChoice{
		{val: "bash", desc: "Bash completion script"},
		{val: "zsh", desc: "Zsh completion script"},
		{val: "fish", desc: "Fish completion script"},
		{val: "powershell", desc: "PowerShell completion script"},
	}
	lsSectionChoices = []compChoice{
		{val: "refs", desc: "Cached remote reference resolutions"},
		{val: "images", desc: "Committed and locally loaded images"},
		{val: "uppers", desc: "Store-managed named writable uppers"},
		{val: "mounts", desc: "Registered live and dead mount records"},
	}
	policyChoices = []compChoice{
		{val: "if-not-present", desc: "Use cached artifact if present, otherwise pull"},
		{val: "always", desc: "Revalidate against remote registry before serving"},
		{val: "never", desc: "Serve strictly from local store without network access"},
	}
	compressionChoices = []compChoice{
		{val: "gzip", desc: "Gzip compression"},
		{val: "zstd", desc: "Zstandard compression"},
		{val: "none", desc: "Uncompressed tar"},
	}
	archiveFormatChoices = []compChoice{
		{val: "docker", desc: "Docker daemon-loadable archive"},
		{val: "oci", desc: "OCI Image Layout tar archive"},
	}
	pushFromChoices = []compChoice{
		{val: "auto", desc: "Auto-detect local layout, archive, or store source"},
		{val: "source", desc: "Local OCI layout directory or image archive"},
		{val: "layout", desc: "Local OCI Image Layout directory"},
		{val: "store", desc: "Image or index from local ocifs store"},
	}
	standardOCIPlatforms = []string{
		"linux/amd64",
		"linux/arm64",
		"linux/arm/v7",
		"linux/386",
		"linux/ppc64le",
		"linux/riscv64",
		"linux/s390x",
		"darwin/arm64",
		"darwin/amd64",
		"windows/amd64",
		"windows/arm64",
		"freebsd/amd64",
		"wasip1/wasm",
	}
)

func isDirOnDisk(p string) bool {
	fi, err := os.Stat(p)
	return err == nil && fi.IsDir()
}

func isRegularFileOnDisk(p string) bool {
	fi, err := os.Stat(p)
	return err == nil && fi.Mode().IsRegular()
}

func storeInitializedOnDisk(workDir string) bool {
	for _, dir := range storeRequiredDirs {
		if !isDirOnDisk(filepath.Join(workDir, dir)) {
			return false
		}
	}
	for _, file := range storeRequiredFiles {
		if !isRegularFileOnDisk(filepath.Join(workDir, file[0], file[1])) {
			return false
		}
	}
	return true
}

func (e cliEnv) openExistingStoreForCompletion(cmd *cobra.Command) (*ocifs.OCIFS, string, bool) {
	var (
		changed bool
		raw     string
	)
	if f := cmd.Flags().Lookup("workdir"); f != nil && f.Changed {
		changed = true
		raw = f.Value.String()
	}
	workDir, err := e.resolveWorkDir(changed, raw)
	if err != nil || !storeInitializedOnDisk(workDir) {
		return nil, "", false
	}
	ofs, err := e.openStoreAt(workDir, false, ocifs.WithPullPolicy(ocifs.PullNever))
	if err != nil {
		return nil, "", false
	}
	return ofs, workDir, true
}

func formatCompletion(value, desc string) (string, bool) {
	if value == "" || strings.TrimSpace(value) != value || displayCell(value) != value {
		return "", false
	}
	if desc == "" {
		return value, true
	}
	return value + "\t" + displayCell(desc), true
}

func appendCandidate(dst []string, toComplete, value, desc string) []string {
	if !strings.HasPrefix(value, toComplete) {
		return dst
	}
	if c, ok := formatCompletion(value, desc); ok {
		dst = append(dst, c)
	}
	return dst
}

func registerFlagCompletion(cmd *cobra.Command, name string, fn cobra.CompletionFunc) {
	_ = cmd.RegisterFlagCompletionFunc(name, fn)
}

func completeChoices(choices []compChoice, toComplete string) ([]string, cobra.ShellCompDirective) {
	var out []string
	for _, ch := range choices {
		out = appendCandidate(out, toComplete, ch.val, ch.desc)
	}
	return out, cobra.ShellCompDirectiveNoFileComp | cobra.ShellCompDirectiveKeepOrder
}

func completeChoiceFlag(choices []compChoice) cobra.CompletionFunc {
	return func(_ *cobra.Command, _ []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		return completeChoices(choices, toComplete)
	}
}

func completeFirstArgChoices(choices []compChoice) cobra.CompletionFunc {
	return func(_ *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		if len(args) > 0 {
			return nil, cobra.ShellCompDirectiveNoFileComp
		}
		return completeChoices(choices, toComplete)
	}
}

func completeDirFlag(_ *cobra.Command, _ []string, _ string) ([]string, cobra.ShellCompDirective) {
	return nil, cobra.ShellCompDirectiveFilterDirs
}

func completeFilePathFlag(_ *cobra.Command, _ []string, _ string) ([]string, cobra.ShellCompDirective) {
	return nil, cobra.ShellCompDirectiveDefault
}

func completeFirstArgDir(_ *cobra.Command, args []string, _ string) ([]string, cobra.ShellCompDirective) {
	if len(args) > 0 {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	return nil, cobra.ShellCompDirectiveFilterDirs
}

func completeFirstArgFilePath(_ *cobra.Command, args []string, _ string) ([]string, cobra.ShellCompDirective) {
	if len(args) > 0 {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	return nil, cobra.ShellCompDirectiveDefault
}

func completeHelpSubcommands(root *cobra.Command) cobra.CompletionFunc {
	return func(_ *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		target, rest, err := root.Find(args)
		if err != nil || target == nil || len(rest) > 0 {
			return nil, cobra.ShellCompDirectiveNoFileComp
		}
		var out []string
		for _, sub := range target.Commands() {
			if !sub.Hidden {
				out = appendCandidate(out, toComplete, sub.Name(), sub.Short)
			}
		}
		return out, cobra.ShellCompDirectiveNoFileComp
	}
}

func formatValidCLIPlatform(osName, arch, variant string) (string, bool) {
	if osName == "unknown" && arch == "unknown" {
		return "", false
	}
	s := ocifs.FormatPlatform(osName, arch, variant)
	if _, err := ocifs.ParsePlatform(s); err != nil {
		return "", false
	}
	return s, true
}

func formatPlatformImages(plats []ocifs.PlatformImage) []string {
	var names []string
	for _, p := range plats {
		if s, ok := formatValidCLIPlatform(p.Platform.OS, p.Platform.Architecture, p.Platform.Variant); ok {
			names = append(names, s)
		}
	}
	return names
}

func localImageDesc(r ocifs.LocalImageRecord) string {
	names := formatPlatformImages(r.Platforms)
	if len(names) == 0 {
		return "local image"
	}
	return strings.Join(names, ",") + "  local image"
}

func parseCanonicalStoreRef(raw string) (ocifs.Reference, string, bool) {
	parsed, err := ocifs.ParseStoreReference(raw)
	if err != nil {
		return ocifs.Reference{}, "", false
	}
	reg := strings.ToLower(parsed.Registry())
	if parsed.IsDigest() {
		return parsed, reg + "/" + parsed.Repository() + "@" + parsed.Digest().String(), true
	}
	return parsed, reg + "/" + parsed.Repository() + ":" + parsed.Tag(), true
}

func canonicalStoreRef(raw string) (string, bool) {
	_, canon, ok := parseCanonicalStoreRef(raw)
	return canon, ok
}

func containsPlatformDigest(plats []ocifs.PlatformImage, want ocifs.Digest) bool {
	for _, p := range plats {
		if p.Digest == want {
			return true
		}
	}
	return false
}

type storeRefCandidate struct {
	val  string
	desc string
	prio bool
}

func completeStoreReferencesFrom(ctx context.Context, ofs *ocifs.OCIFS, workDir, toComplete string, prioritizeDigest ocifs.Digest) ([]string, cobra.ShellCompDirective) {
	refs, _ := ofs.Refs(ctx)
	imgs, _ := ofs.LocalImages(ctx)

	localDesc := make(map[string]string, len(imgs))
	matchingTop := make(map[ocifs.Digest]bool)
	if prioritizeDigest.Valid() {
		matchingTop[prioritizeDigest] = true
	}
	for _, img := range imgs {
		localDesc[img.Reference] = localImageDesc(img)
		if prioritizeDigest.Valid() && containsPlatformDigest(img.Platforms, prioritizeDigest) {
			matchingTop[img.Digest] = true
		}
	}

	var checkedTop map[ocifs.Digest]bool
	if prioritizeDigest.Valid() {
		checkedTop = make(map[ocifs.Digest]bool, len(refs))
	}

	seen := make(map[string]bool, len(refs)+len(imgs))
	entries := make([]storeRefCandidate, 0, len(refs)+len(imgs))
	anyPrioritized := false

	for _, r := range refs {
		seen[r.Reference] = true
		desc := r.Digest.String()
		if ld, ok := localDesc[r.Reference]; ok {
			desc = ld
		}
		if prioritizeDigest.Valid() && !matchingTop[r.Digest] && !checkedTop[r.Digest] {
			checkedTop[r.Digest] = true
			_, children := inspectRetainedOCIArtifact(workDir, r.Digest)
			if slices.Contains(children, prioritizeDigest) {
				matchingTop[r.Digest] = true
			}
		}
		prio := matchingTop[r.Digest]
		if prio {
			anyPrioritized = true
		}
		entries = append(entries, storeRefCandidate{val: r.Reference, desc: desc, prio: prio})
	}
	for _, img := range imgs {
		if seen[img.Reference] {
			continue
		}
		seen[img.Reference] = true
		prio := matchingTop[img.Digest]
		if prio {
			anyPrioritized = true
		}
		entries = append(entries, storeRefCandidate{val: img.Reference, desc: localDesc[img.Reference], prio: prio})
	}

	var out []string
	if !prioritizeDigest.Valid() {
		for _, e := range entries {
			out = appendCandidate(out, toComplete, e.val, e.desc)
		}
		return out, cobra.ShellCompDirectiveNoFileComp
	}

	if !anyPrioritized {
		out = appendCandidate(out, toComplete, ocifs.LocalRef(prioritizeDigest), "bound base  "+prioritizeDigest.String())
	}
	for _, e := range entries {
		if e.prio {
			out = appendCandidate(out, toComplete, e.val, e.desc)
		}
	}
	for _, e := range entries {
		if !e.prio {
			out = appendCandidate(out, toComplete, e.val, e.desc)
		}
	}
	return out, cobra.ShellCompDirectiveNoFileComp | cobra.ShellCompDirectiveKeepOrder
}

func completeStoreReferences(cmd *cobra.Command, env cliEnv, toComplete string, prioritizeDigest ocifs.Digest) ([]string, cobra.ShellCompDirective) {
	ofs, workDir, ok := env.openExistingStoreForCompletion(cmd)
	if !ok {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	defer ofs.Close()
	return completeStoreReferencesFrom(cmd.Context(), ofs, workDir, toComplete, prioritizeDigest)
}

func completeFirstArgWith(env cliEnv, fn func(*cobra.Command, cliEnv, string) ([]string, cobra.ShellCompDirective)) cobra.CompletionFunc {
	return func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		if len(args) > 0 {
			return nil, cobra.ShellCompDirectiveNoFileComp
		}
		return fn(cmd, env, toComplete)
	}
}

func completeFirstArgStoreRef(env cliEnv) cobra.CompletionFunc {
	return completeFirstArgWith(env, func(cmd *cobra.Command, env cliEnv, toComplete string) ([]string, cobra.ShellCompDirective) {
		return completeStoreReferences(cmd, env, toComplete, ocifs.Digest{})
	})
}

func completeRefAndOptionalDirArgs(env cliEnv) cobra.CompletionFunc {
	return func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		switch len(args) {
		case 0:
			return completeStoreReferences(cmd, env, toComplete, ocifs.Digest{})
		case 1:
			return nil, cobra.ShellCompDirectiveFilterDirs
		default:
			return nil, cobra.ShellCompDirectiveNoFileComp
		}
	}
}

func completeSaveArgs(env cliEnv) cobra.CompletionFunc {
	return func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		switch len(args) {
		case 0:
			return completeStoreReferences(cmd, env, toComplete, ocifs.Digest{})
		case 1:
			if f := cmd.Flags().Lookup("archive"); f != nil && f.Value.String() == "true" {
				return nil, cobra.ShellCompDirectiveDefault
			}
			return nil, cobra.ShellCompDirectiveFilterDirs
		default:
			return nil, cobra.ShellCompDirectiveNoFileComp
		}
	}
}

func completeCommitArgs(env cliEnv) cobra.CompletionFunc {
	return func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		if len(args) > 0 {
			return nil, cobra.ShellCompDirectiveNoFileComp
		}
		ofs, workDir, ok := env.openExistingStoreForCompletion(cmd)
		if !ok {
			return nil, cobra.ShellCompDirectiveNoFileComp
		}
		defer ofs.Close()

		var boundBase ocifs.Digest
		if f := cmd.Flags().Lookup("upper"); f != nil && f.Changed && f.Value.String() != "" {
			upperName := f.Value.String()
			uppers, _ := ofs.Uppers(cmd.Context())
			for _, u := range uppers {
				if u.Name == upperName {
					boundBase = u.Base
					break
				}
			}
		}
		return completeStoreReferencesFrom(cmd.Context(), ofs, workDir, toComplete, boundBase)
	}
}

func completeRmRefs(cmd *cobra.Command, env cliEnv, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	ofs, _, ok := env.openExistingStoreForCompletion(cmd)
	if !ok {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	defer ofs.Close()

	excluded := make(map[string]bool, len(args))
	for _, a := range args {
		if canon, ok := canonicalStoreRef(a); ok {
			excluded[canon] = true
		}
	}
	refs, _ := ofs.Refs(cmd.Context())
	var out []string
	for _, r := range refs {
		if excluded[r.Reference] {
			continue
		}
		out = appendCandidate(out, toComplete, r.Reference, r.Digest.String())
	}
	return out, cobra.ShellCompDirectiveNoFileComp
}

func completeRmImages(cmd *cobra.Command, env cliEnv, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	ofs, _, ok := env.openExistingStoreForCompletion(cmd)
	if !ok {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	defer ofs.Close()

	excludedDigests := make(map[ocifs.Digest]bool, len(args))
	for _, a := range args {
		if d, ok := parseBareOrLocalDigest(a); ok {
			excludedDigests[d] = true
		}
	}
	bareMode := strings.HasPrefix(toComplete, "sha256:")
	imgs, _ := ofs.LocalImages(cmd.Context())
	var out []string
	for _, img := range imgs {
		if excludedDigests[img.Digest] {
			continue
		}
		val := img.Reference
		if bareMode {
			val = img.Digest.String()
		}
		out = appendCandidate(out, toComplete, val, localImageDesc(img))
	}
	return out, cobra.ShellCompDirectiveNoFileComp
}

func completeNamedUppers(cmd *cobra.Command, env cliEnv, excludeArgs []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	ofs, _, ok := env.openExistingStoreForCompletion(cmd)
	if !ok {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	defer ofs.Close()

	excluded := make(map[string]bool, len(excludeArgs))
	for _, a := range excludeArgs {
		excluded[a] = true
	}
	uppers, _ := ofs.Uppers(cmd.Context())
	var out []string
	for _, u := range uppers {
		if excluded[u.Name] {
			continue
		}
		state := "idle"
		if u.Active {
			state = "active"
		}
		out = appendCandidate(out, toComplete, u.Name, state+"  "+u.Base.String())
	}
	return out, cobra.ShellCompDirectiveNoFileComp
}

func completeMountIDs(cmd *cobra.Command, env cliEnv, toComplete string) ([]string, cobra.ShellCompDirective) {
	ofs, _, ok := env.openExistingStoreForCompletion(cmd)
	if !ok {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	defer ofs.Close()

	mounts, _ := ofs.Mounts(cmd.Context())
	var out []string
	for _, m := range mounts {
		state := "dead"
		if m.Live {
			state = "live"
		}
		out = appendCandidate(out, toComplete, m.ID, state+"  "+dashIfEmpty(m.MountPoint))
	}
	return out, cobra.ShellCompDirectiveNoFileComp
}

func completeRemoteRepositories(cmd *cobra.Command, env cliEnv, toComplete string) ([]string, cobra.ShellCompDirective) {
	ofs, _, ok := env.openExistingStoreForCompletion(cmd)
	if !ok {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	defer ofs.Close()

	refs, _ := ofs.Refs(cmd.Context())
	seen := make(map[string]bool, len(refs))
	var out []string
	for _, r := range refs {
		if r.Registry == ocifs.LocalRegistry {
			continue
		}
		repo := r.Registry + "/" + r.Repository
		if seen[repo] {
			continue
		}
		seen[repo] = true
		out = appendCandidate(out, toComplete, repo, "")
	}
	return out, cobra.ShellCompDirectiveNoFileComp
}

func completeRemoteReferences(cmd *cobra.Command, env cliEnv, toComplete string) ([]string, cobra.ShellCompDirective) {
	ofs, _, ok := env.openExistingStoreForCompletion(cmd)
	if !ok {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	defer ofs.Close()

	refs, _ := ofs.Refs(cmd.Context())
	var out []string
	for _, r := range refs {
		if r.Registry == ocifs.LocalRegistry {
			continue
		}
		out = appendCandidate(out, toComplete, r.Reference, r.Digest.String())
	}
	return out, cobra.ShellCompDirectiveNoFileComp
}

func completeCarrierDigest(cmd *cobra.Command, env cliEnv, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	if len(args) == 0 {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	canon, ok := canonicalStoreRef(args[0])
	if !ok {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	ofs, _, ok := env.openExistingStoreForCompletion(cmd)
	if !ok {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	defer ofs.Close()

	refs, _ := ofs.Refs(cmd.Context())
	var out []string
	for _, r := range refs {
		if r.Registry == ocifs.LocalRegistry {
			continue
		}
		if r.Reference == canon {
			out = appendCandidate(out, toComplete, r.Digest.String(), r.Reference)
		}
	}
	return out, cobra.ShellCompDirectiveNoFileComp
}

func hasTagColon(s string) bool {
	slash := strings.LastIndexByte(s, '/')
	if slash < 0 {
		return false
	}
	after := s[slash+1:]
	return !strings.Contains(after, "@") && strings.IndexByte(after, ':') >= 0
}

func completePushTargetTag(cmd *cobra.Command, env cliEnv, toComplete string) ([]string, cobra.ShellCompDirective) {
	ofs, _, ok := env.openExistingStoreForCompletion(cmd)
	if !ok {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	defer ofs.Close()

	refs, _ := ofs.Refs(cmd.Context())
	if hasTagColon(toComplete) {
		var tags []string
		for _, r := range refs {
			if r.Registry == ocifs.LocalRegistry || strings.Contains(r.Identifier, ":") {
				continue
			}
			tags = appendCandidate(tags, toComplete, r.Reference, r.Digest.String())
		}
		if len(tags) > 0 {
			return tags, cobra.ShellCompDirectiveNoFileComp
		}
	}

	seenRepo := make(map[string]bool, len(refs))
	var out []string
	for _, r := range refs {
		if r.Registry == ocifs.LocalRegistry {
			continue
		}
		prefix := r.Registry + "/" + r.Repository + ":"
		if seenRepo[prefix] {
			continue
		}
		seenRepo[prefix] = true
		out = appendCandidate(out, toComplete, prefix, "target repository")
	}
	if len(out) == 0 {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	return out, cobra.ShellCompDirectiveNoFileComp | cobra.ShellCompDirectiveNoSpace
}

func completePushArgs(env cliEnv) cobra.CompletionFunc {
	return func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		switch len(args) {
		case 0:
			fromMode := "auto"
			if f := cmd.Flags().Lookup("from"); f != nil {
				fromMode = f.Value.String()
			}
			switch fromMode {
			case "layout":
				return nil, cobra.ShellCompDirectiveFilterDirs
			case "source":
				return nil, cobra.ShellCompDirectiveDefault
			case "store":
				return completeStoreReferences(cmd, env, toComplete, ocifs.Digest{})
			default:
				if hasExplicitPathPrefix(toComplete) {
					return nil, cobra.ShellCompDirectiveDefault
				}
				comps, _ := completeStoreReferences(cmd, env, toComplete, ocifs.Digest{})
				return comps, cobra.ShellCompDirectiveDefault
			}
		case 1:
			return completePushTargetTag(cmd, env, toComplete)
		default:
			return nil, cobra.ShellCompDirectiveNoFileComp
		}
	}
}

func completeBuildBaseFlag(env cliEnv) cobra.CompletionFunc {
	return func(cmd *cobra.Command, _ []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		if hasExplicitPathPrefix(toComplete) {
			return nil, cobra.ShellCompDirectiveDefault
		}
		var out []string
		out = appendCandidate(out, toComplete, "scratch", "Empty scratch base image")
		ofs, _, ok := env.openExistingStoreForCompletion(cmd)
		if !ok {
			return out, cobra.ShellCompDirectiveDefault
		}
		defer ofs.Close()

		refs, _ := ofs.Refs(cmd.Context())
		seen := make(map[string]bool, len(refs))
		for _, r := range refs {
			if r.Registry == ocifs.LocalRegistry {
				continue
			}
			digestRef := r.Registry + "/" + r.Repository + "@" + r.Digest.String()
			if seen[digestRef] {
				continue
			}
			seen[digestRef] = true
			desc := r.Reference
			if r.Reference == digestRef {
				desc = "cached base digest"
			}
			out = appendCandidate(out, toComplete, digestRef, desc)
		}
		return out, cobra.ShellCompDirectiveDefault
	}
}

func isLocalPushFromMode(cmd *cobra.Command) bool {
	f := cmd.Flags().Lookup("from")
	return f != nil && (f.Value.String() == "layout" || f.Value.String() == "source")
}

func shouldInspectStoredTargetPlatforms(cmd *cobra.Command, args []string) bool {
	if cmd.Name() == "build" || isLocalPushFromMode(cmd) || len(args) == 0 || args[0] == "" {
		return false
	}
	return !(cmd.Name() == "push" && hasExplicitPathPrefix(args[0]))
}

type completionPlatformJSON struct {
	OS           string `json:"os"`
	Architecture string `json:"architecture"`
	Variant      string `json:"variant"`
}

type completionDescriptorJSON struct {
	Digest      string                  `json:"digest"`
	Platform    *completionPlatformJSON `json:"platform"`
	Annotations map[string]string       `json:"annotations"`
}

type completionManifestOrIndexJSON struct {
	Manifests []completionDescriptorJSON `json:"manifests"`
	Config    struct {
		Digest string `json:"digest"`
	} `json:"config"`
}

func readVerifiedOCIBlobJSON(workDir string, d ocifs.Digest, dst any) bool {
	if !d.Valid() {
		return false
	}
	f, err := os.Open(filepath.Join(workDir, "oci", "blobs", d.Algorithm, d.Hex))
	if err != nil {
		return false
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() || fi.Size() > maxCompletionOCIBlobBytes {
		return false
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxCompletionOCIBlobBytes+1))
	if err != nil || ocifs.SHA256Bytes(raw) != d {
		return false
	}
	return json.Unmarshal(raw, dst) == nil
}

func readConfigBlobPlatform(workDir, rawCfgDigest string) (completionPlatformJSON, bool) {
	cfgDigest, err := ocifs.ParseDigest(rawCfgDigest)
	if err != nil {
		return completionPlatformJSON{}, false
	}
	var cfg completionPlatformJSON
	if !readVerifiedOCIBlobJSON(workDir, cfgDigest, &cfg) {
		return completionPlatformJSON{}, false
	}
	return cfg, true
}

func readChildManifestConfigPlatform(workDir string, childDigest ocifs.Digest) (completionPlatformJSON, bool) {
	var child completionManifestOrIndexJSON
	if !readVerifiedOCIBlobJSON(workDir, childDigest, &child) || len(child.Manifests) > 0 {
		return completionPlatformJSON{}, false
	}
	return readConfigBlobPlatform(workDir, child.Config.Digest)
}

func inspectRetainedOCIArtifact(workDir string, top ocifs.Digest) ([]string, []ocifs.Digest) {
	var doc completionManifestOrIndexJSON
	if !readVerifiedOCIBlobJSON(workDir, top, &doc) {
		return nil, nil
	}
	if len(doc.Manifests) > 0 {
		var (
			platforms []string
			children  []ocifs.Digest
		)
		for _, m := range doc.Manifests {
			if m.Annotations["vnd.docker.reference.type"] == "attestation-manifest" ||
				(m.Platform != nil && m.Platform.OS == "unknown" && m.Platform.Architecture == "unknown") {
				continue
			}
			childDigest, childErr := ocifs.ParseDigest(m.Digest)
			childOK := childErr == nil
			if childOK {
				children = append(children, childDigest)
			}
			if m.Platform != nil && (m.Platform.OS != "" || m.Platform.Architecture != "" || m.Platform.Variant != "") {
				variant := m.Platform.Variant
				if variant == "" && childOK {
					if cfg, ok := readChildManifestConfigPlatform(workDir, childDigest); ok &&
						cfg.OS == m.Platform.OS && cfg.Architecture == m.Platform.Architecture {
						variant = cfg.Variant
					}
				}
				if s, ok := formatValidCLIPlatform(m.Platform.OS, m.Platform.Architecture, variant); ok {
					platforms = append(platforms, s)
				}
				continue
			}
			if childOK {
				if cfg, ok := readChildManifestConfigPlatform(workDir, childDigest); ok {
					if s, ok := formatValidCLIPlatform(cfg.OS, cfg.Architecture, cfg.Variant); ok {
						platforms = append(platforms, s)
					}
				}
			}
		}
		slices.Sort(platforms)
		return platforms, children
	}
	if cfg, ok := readConfigBlobPlatform(workDir, doc.Config.Digest); ok {
		if s, valid := formatValidCLIPlatform(cfg.OS, cfg.Architecture, cfg.Variant); valid {
			return []string{s}, nil
		}
	}
	return nil, nil
}

func readRetainedOCIPlatforms(workDir string, top ocifs.Digest) []string {
	plats, _ := inspectRetainedOCIArtifact(workDir, top)
	return plats
}

func resolveStoredTargetDigest(ctx context.Context, ofs *ocifs.OCIFS, target string) (ocifs.Digest, bool) {
	if d, err := ocifs.ParseDigest(target); err == nil {
		return d, true
	}
	parsed, canon, ok := parseCanonicalStoreRef(target)
	if !ok {
		return ocifs.Digest{}, false
	}
	if parsed.IsDigest() {
		return parsed.Digest(), true
	}
	refs, _ := ofs.Refs(ctx)
	for _, r := range refs {
		if r.Reference == canon {
			return r.Digest, true
		}
	}
	return ocifs.Digest{}, false
}

func inspectStoredTargetPlatforms(ctx context.Context, ofs *ocifs.OCIFS, workDir, target string) []string {
	d, ok := resolveStoredTargetDigest(ctx, ofs, target)
	if !ok {
		return nil
	}
	return readRetainedOCIPlatforms(workDir, d)
}

func completePlatforms(cmd *cobra.Command, env cliEnv, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	seen := make(map[string]bool, len(standardOCIPlatforms)+4)
	var out []string
	if shouldInspectStoredTargetPlatforms(cmd, args) {
		if ofs, workDir, ok := env.openExistingStoreForCompletion(cmd); ok {
			plats := inspectStoredTargetPlatforms(cmd.Context(), ofs, workDir, args[0])
			_ = ofs.Close()
			desc := "available in " + args[0]
			for _, ps := range plats {
				if !seen[ps] {
					seen[ps] = true
					out = appendCandidate(out, toComplete, ps, desc)
				}
			}
		}
	}
	for _, sp := range standardOCIPlatforms {
		if !seen[sp] {
			seen[sp] = true
			out = appendCandidate(out, toComplete, sp, "")
		}
	}
	return out, cobra.ShellCompDirectiveNoFileComp | cobra.ShellCompDirectiveKeepOrder
}

func completePlatformsFlag(env cliEnv) cobra.CompletionFunc {
	return func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		return completePlatforms(cmd, env, args, toComplete)
	}
}
