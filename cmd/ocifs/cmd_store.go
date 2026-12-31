package main

import (
	"bytes"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/greatliontech/ocifs"
	"github.com/spf13/cobra"
)

type pullOutputJSON struct {
	Reference string `json:"reference"`
	Digest    string `json:"digest"`
	Platform  string `json:"platform"`
}

func newPullCmd(env cliEnv) *cobra.Command {
	var (
		workdirFlag  string
		platformFlag string
		policyFlag   string
		jsonOut      bool
	)
	cmd := &cobra.Command{
		Use:               "pull <reference>",
		GroupID:           groupStore,
		Short:             "Acquire and materialize an OCI image into the local store",
		Args:              exactArgs(1),
		ValidArgsFunction: completeFirstArgStoreRef(env),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := requireNonEmpty(args[0], "reference"); err != nil {
				return err
			}
			plat, err := parseOptionalPlatformFlag(cmd, platformFlag)
			if err != nil {
				return err
			}
			policy, err := parseOptionalPolicyFlag(cmd, policyFlag)
			if err != nil {
				return err
			}
			ofs, err := env.openStore(cmd, workdirFlag, true)
			if err != nil {
				return err
			}
			defer ofs.Close()

			var pullOpts []ocifs.PullOption
			if plat != nil {
				pullOpts = append(pullOpts, ocifs.PullWithPlatform(*plat))
			}
			if policy != nil {
				pullOpts = append(pullOpts, ocifs.PullWithPolicy(*policy))
			}
			img, err := ofs.Pull(cmd.Context(), args[0], pullOpts...)
			if err != nil {
				return err
			}
			var platStr string
			if cfg := img.ConfigFile(); cfg != nil {
				platStr = ocifs.FormatPlatform(cfg.OS, cfg.Architecture, cfg.Variant)
			}
			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), pullOutputJSON{
					Reference: args[0],
					Digest:    img.Digest().String(),
					Platform:  platStr,
				})
			}
			return writeLine(cmd.OutOrStdout(), img.Digest().String())
		},
	}
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory")
	cmd.Flags().StringVar(&platformFlag, "platform", "", "Target platform (<os>/<arch>[/<variant>])")
	cmd.Flags().StringVar(&policyFlag, "policy", "", "Pull policy (if-not-present|always|never)")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	registerFlagCompletion(cmd, "workdir", completeDirFlag)
	registerFlagCompletion(cmd, "platform", completePlatformsFlag(env))
	registerFlagCompletion(cmd, "policy", completeChoiceFlag(policyChoices))
	return cmd
}

type resolveOutputJSON struct {
	Reference string              `json:"reference"`
	Digest    string              `json:"digest"`
	MediaType string              `json:"media_type"`
	IsIndex   bool                `json:"is_index"`
	Platforms []platformEntryJSON `json:"platforms"`
}

func newResolveCmd(env cliEnv) *cobra.Command {
	var (
		workdirFlag string
		policyFlag  string
		jsonOut     bool
	)
	cmd := &cobra.Command{
		Use:               "resolve <reference>",
		GroupID:           groupStore,
		Short:             "Resolve an OCI image reference to its top-level artifact metadata without materializing layers",
		Args:              exactArgs(1),
		ValidArgsFunction: completeFirstArgStoreRef(env),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := requireNonEmpty(args[0], "reference"); err != nil {
				return err
			}
			policy, err := parseOptionalPolicyFlag(cmd, policyFlag)
			if err != nil {
				return err
			}
			var resolveOpts []ocifs.ResolveOption
			if policy != nil {
				resolveOpts = append(resolveOpts, ocifs.ResolveWithPolicy(*policy))
			}
			ofs, err := env.openStore(cmd, workdirFlag, true)
			if err != nil {
				return err
			}
			defer ofs.Close()

			res, err := ofs.Resolve(cmd.Context(), args[0], resolveOpts...)
			if err != nil {
				return err
			}
			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), resolveOutputJSON{
					Reference: res.Reference,
					Digest:    res.Digest.String(),
					MediaType: res.MediaType,
					IsIndex:   res.IsIndex,
					Platforms: toPlatformEntriesJSON(res.Platforms),
				})
			}
			return writeLine(cmd.OutOrStdout(), res.Digest.String())
		},
	}
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory")
	cmd.Flags().StringVar(&policyFlag, "policy", "", "Resolution policy (if-not-present|always|never)")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	registerFlagCompletion(cmd, "workdir", completeDirFlag)
	registerFlagCompletion(cmd, "policy", completeChoiceFlag(policyChoices))
	return cmd
}

type loadOutputJSON struct {
	Digest    string   `json:"digest"`
	LocalRef  string   `json:"local_ref"`
	Platforms []string `json:"platforms"`
}

func newLoadCmd(env cliEnv) *cobra.Command {
	var (
		workdirFlag string
		jsonOut     bool
	)
	cmd := &cobra.Command{
		Use:               "load <path>",
		GroupID:           groupStore,
		Short:             "Ingest an OCI layout directory, layout archive, or docker save archive into the local store",
		Args:              exactArgs(1),
		ValidArgsFunction: completeFirstArgFilePath,
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := requireNonEmpty(args[0], "path"); err != nil {
				return err
			}
			resolvedPath := env.resolvePath(args[0])
			ofs, err := env.openStore(cmd, workdirFlag, true)
			if err != nil {
				return err
			}
			defer ofs.Close()

			digest, platforms, err := ofs.Load(cmd.Context(), resolvedPath)
			if err != nil {
				return err
			}
			localRef := ocifs.LocalRef(digest)
			if jsonOut {
				plats := make([]string, 0, len(platforms))
				for _, p := range platforms {
					plats = append(plats, p.String())
				}
				return writeJSON(cmd.OutOrStdout(), loadOutputJSON{
					Digest:    digest.String(),
					LocalRef:  localRef,
					Platforms: plats,
				})
			}
			return writeLine(cmd.OutOrStdout(), localRef)
		},
	}
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	registerFlagCompletion(cmd, "workdir", completeDirFlag)
	return cmd
}

type layoutOutputJSON struct {
	Digest    string              `json:"digest"`
	Path      string              `json:"path"`
	Platforms []platformEntryJSON `json:"platforms"`
}

func newSaveCmd(env cliEnv) *cobra.Command {
	var (
		workdirFlag     string
		platformFlag    string
		policyFlag      string
		archiveFlag     bool
		compressionFlag string
		jsonOut         bool
	)
	cmd := &cobra.Command{
		Use:               "save <source> <target>",
		GroupID:           groupStore,
		Short:             "Export a stored image or index to a new verified OCI Image Layout directory or archive",
		Args:              exactArgs(2),
		ValidArgsFunction: completeSaveArgs(env),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := requireNonEmpty(args[0], "source"); err != nil {
				return err
			}
			if err := requireNonEmpty(args[1], "target"); err != nil {
				return err
			}
			if cmd.Flags().Changed("compression") && !archiveFlag {
				return &cliUsageError{kind: usageErrMissingRequired, flag: "--archive"}
			}
			comp := ocifs.CompressionGzip
			if archiveFlag && cmd.Flags().Changed("compression") {
				if err := requireNonEmpty(compressionFlag, "--compression"); err != nil {
					return err
				}
				var err error
				comp, err = parseCompressionValue(compressionFlag, "--compression")
				if err != nil {
					return err
				}
			}
			if args[1] == "-" {
				if !archiveFlag {
					return &cliUsageError{kind: usageErrMissingRequired, flag: "--archive"}
				}
				if jsonOut {
					return &cliUsageError{kind: usageErrMutuallyExclusive, flag: "--json and -"}
				}
			}
			plat, err := parseOptionalPlatformFlag(cmd, platformFlag)
			if err != nil {
				return err
			}
			policy, err := parseOptionalPolicyFlag(cmd, policyFlag)
			if err != nil {
				return err
			}
			ofs, err := env.openStore(cmd, workdirFlag, true)
			if err != nil {
				return err
			}
			defer ofs.Close()

			idx, err := exportStoreIndex(cmd.Context(), ofs, args[0], plat, policy)
			if err != nil {
				return err
			}
			if archiveFlag {
				if args[1] == "-" {
					return idx.WriteArchive(cmd.OutOrStdout(), comp)
				}
				resolvedTarget := env.resolvePath(args[1])
				if err := writeNewIndexArchiveFile(env.effectiveGOOS(), resolvedTarget, idx, comp); err != nil {
					return err
				}
				if jsonOut {
					return writeJSON(cmd.OutOrStdout(), layoutOutputJSON{
						Digest:    idx.Digest().String(),
						Path:      resolvedTarget,
						Platforms: toPlatformEntriesJSON(idx.Platforms()),
					})
				}
				return writeLine(cmd.OutOrStdout(), idx.Digest().String())
			}

			resolvedDir := env.resolvePath(args[1])
			if err := idx.WriteLayout(resolvedDir); err != nil {
				return err
			}
			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), layoutOutputJSON{
					Digest:    idx.Digest().String(),
					Path:      resolvedDir,
					Platforms: toPlatformEntriesJSON(idx.Platforms()),
				})
			}
			return writeLine(cmd.OutOrStdout(), idx.Digest().String())
		},
	}
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory")
	cmd.Flags().StringVar(&platformFlag, "platform", "", "Target platform (<os>/<arch>[/<variant>])")
	cmd.Flags().StringVar(&policyFlag, "policy", "", "Pull policy (if-not-present|always|never)")
	cmd.Flags().BoolVar(&archiveFlag, "archive", false, "Write a deterministic OCI Image Layout tar archive instead of a directory")
	cmd.Flags().StringVar(&compressionFlag, "compression", "", "Archive compression with --archive (gzip|zstd|none)")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	registerFlagCompletion(cmd, "workdir", completeDirFlag)
	registerFlagCompletion(cmd, "platform", completePlatformsFlag(env))
	registerFlagCompletion(cmd, "policy", completeChoiceFlag(policyChoices))
	registerFlagCompletion(cmd, "compression", completeChoiceFlag(compressionChoices))
	return cmd
}

type refRecordJSON struct {
	Reference  string `json:"reference"`
	Registry   string `json:"registry"`
	Repository string `json:"repository"`
	Identifier string `json:"identifier"`
	Digest     string `json:"digest"`
}

type localImageJSON struct {
	Digest    string              `json:"digest"`
	LocalRef  string              `json:"local_ref"`
	Created   string              `json:"created"`
	Platforms []platformEntryJSON `json:"platforms"`
}

type upperRecordJSON struct {
	Name   string `json:"name"`
	Base   string `json:"base"`
	Path   string `json:"path"`
	Active bool   `json:"active"`
}

type reportEntryJSON struct {
	Path        string `json:"path"`
	Disposition string `json:"disposition"`
	Reason      string `json:"reason"`
	Detail      string `json:"detail,omitempty"`
}

type mountStatusJSON struct {
	ID             string            `json:"id"`
	Live           bool              `json:"live"`
	ForeignVersion bool              `json:"foreign_version"`
	PID            int64             `json:"pid"`
	Image          string            `json:"image"`
	UpperName      string            `json:"upper_name"`
	MountPoint     string            `json:"mountpoint"`
	Published      bool              `json:"published"`
	Report         []reportEntryJSON `json:"report"`
}

type lsSummaryJSON struct {
	Refs   []refRecordJSON   `json:"refs"`
	Images []localImageJSON  `json:"images"`
	Uppers []upperRecordJSON `json:"uppers"`
	Mounts []mountStatusJSON `json:"mounts"`
}

func toRefRecordsJSON(in []ocifs.RefRecord) []refRecordJSON {
	out := make([]refRecordJSON, 0, len(in))
	for _, r := range in {
		out = append(out, refRecordJSON{
			Reference:  r.Reference,
			Registry:   r.Registry,
			Repository: r.Repository,
			Identifier: r.Identifier,
			Digest:     r.Digest.String(),
		})
	}
	return out
}

func toLocalImagesJSON(in []ocifs.LocalImageRecord) []localImageJSON {
	out := make([]localImageJSON, 0, len(in))
	for _, r := range in {
		out = append(out, localImageJSON{
			Digest:    r.Digest.String(),
			LocalRef:  r.Reference,
			Created:   r.Created.UTC().Format(time.RFC3339Nano),
			Platforms: toPlatformEntriesJSON(r.Platforms),
		})
	}
	return out
}

func toUpperRecordsJSON(in []ocifs.UpperRecord) []upperRecordJSON {
	out := make([]upperRecordJSON, 0, len(in))
	for _, r := range in {
		out = append(out, upperRecordJSON{
			Name:   r.Name,
			Base:   r.Base.String(),
			Path:   r.Path,
			Active: r.Active,
		})
	}
	return out
}

func toMountStatusJSON(m ocifs.MountStatus) mountStatusJSON {
	entries := make([]reportEntryJSON, 0, len(m.Report.Entries))
	for _, e := range m.Report.Entries {
		entries = append(entries, reportEntryJSON{
			Path:        e.Path,
			Disposition: string(e.Disposition),
			Reason:      string(e.Reason),
			Detail:      e.Detail,
		})
	}
	return mountStatusJSON{
		ID:             m.ID,
		Live:           m.Live,
		ForeignVersion: m.ForeignVersion,
		PID:            m.PID,
		Image:          m.Image.String(),
		UpperName:      m.UpperName,
		MountPoint:     m.MountPoint,
		Published:      m.Published,
		Report:         entries,
	}
}

func toMountsJSON(in []ocifs.MountStatus) []mountStatusJSON {
	out := make([]mountStatusJSON, 0, len(in))
	for _, m := range in {
		out = append(out, toMountStatusJSON(m))
	}
	return out
}

func writeRefsTable(buf *bytes.Buffer, refs []ocifs.RefRecord) {
	tw := tabwriter.NewWriter(buf, 0, 0, 2, ' ', 0)
	_, _ = io.WriteString(tw, "REFERENCE\tDIGEST\n")
	for _, r := range refs {
		_, _ = io.WriteString(tw, displayCell(r.Reference)+"\t"+displayCell(r.Digest.String())+"\n")
	}
	_ = tw.Flush()
}

func writeImagesTable(buf *bytes.Buffer, imgs []ocifs.LocalImageRecord) {
	tw := tabwriter.NewWriter(buf, 0, 0, 2, ' ', 0)
	_, _ = io.WriteString(tw, "DIGEST\tPLATFORMS\tCREATED\tLOCAL_REF\n")
	for _, r := range imgs {
		plats := "-"
		if len(r.Platforms) > 0 {
			names := make([]string, 0, len(r.Platforms))
			for _, p := range r.Platforms {
				names = append(names, p.Platform.String())
			}
			plats = strings.Join(names, ",")
		}
		_, _ = io.WriteString(tw,
			displayCell(r.Digest.String())+"\t"+
				displayCell(plats)+"\t"+
				r.Created.UTC().Format(time.RFC3339)+"\t"+
				displayCell(r.Reference)+"\n")
	}
	_ = tw.Flush()
}

func writeUppersTable(buf *bytes.Buffer, uppers []ocifs.UpperRecord) {
	tw := tabwriter.NewWriter(buf, 0, 0, 2, ' ', 0)
	_, _ = io.WriteString(tw, "NAME\tBASE\tSTATE\tPATH\n")
	for _, r := range uppers {
		state := "idle"
		if r.Active {
			state = "active"
		}
		_, _ = io.WriteString(tw,
			displayCell(r.Name)+"\t"+
				displayCell(r.Base.String())+"\t"+
				state+"\t"+
				displayCell(r.Path)+"\n")
	}
	_ = tw.Flush()
}

func mountReportSummary(m ocifs.MountStatus) string {
	if m.ForeignVersion {
		return "foreign-version"
	}
	if !m.Published {
		return "unpublished"
	}
	if len(m.Report.Entries) == 0 {
		return "clean"
	}
	return strconv.Itoa(len(m.Report.Entries)) + " entries"
}

func dashIfEmpty(s string) string {
	if s == "" {
		return "-"
	}
	return displayCell(s)
}

func writeMountsTable(buf *bytes.Buffer, mounts []ocifs.MountStatus) {
	tw := tabwriter.NewWriter(buf, 0, 0, 2, ' ', 0)
	_, _ = io.WriteString(tw, "ID\tSTATE\tIMAGE\tUPPER\tMOUNTPOINT\tREPORT\n")
	for _, m := range mounts {
		state := "dead"
		if m.Live {
			state = "live"
		}
		_, _ = io.WriteString(tw,
			displayCell(m.ID)+"\t"+
				state+"\t"+
				dashIfEmpty(m.Image.String())+"\t"+
				dashIfEmpty(m.UpperName)+"\t"+
				dashIfEmpty(m.MountPoint)+"\t"+
				mountReportSummary(m)+"\n")
	}
	_ = tw.Flush()
}

func newLsCmd(env cliEnv) *cobra.Command {
	var (
		workdirFlag string
		jsonOut     bool
	)
	cmd := &cobra.Command{
		Use:               "ls [refs|images|uppers|mounts]",
		GroupID:           groupStore,
		Short:             "Inspect cached references, local images, named uppers, and mount records",
		Args:              rangeArgs(0, 1),
		ValidArgsFunction: completeFirstArgChoices(lsSectionChoices),
		RunE: func(cmd *cobra.Command, args []string) error {
			section := ""
			if len(args) == 1 {
				switch args[0] {
				case "refs", "images", "uppers", "mounts":
					section = args[0]
				default:
					return &cliUsageError{kind: usageErrInvalidChoice, flag: "section", value: args[0]}
				}
			}
			ofs, err := env.openStore(cmd, workdirFlag, false)
			if err != nil {
				return err
			}
			defer ofs.Close()

			ctx := cmd.Context()
			out := cmd.OutOrStdout()

			switch section {
			case "refs":
				refs, err := ofs.Refs(ctx)
				if err != nil {
					return err
				}
				if jsonOut {
					return writeJSON(out, toRefRecordsJSON(refs))
				}
				var buf bytes.Buffer
				writeRefsTable(&buf, refs)
				_, err = out.Write(buf.Bytes())
				return err
			case "images":
				imgs, err := ofs.LocalImages(ctx)
				if err != nil {
					return err
				}
				if jsonOut {
					return writeJSON(out, toLocalImagesJSON(imgs))
				}
				var buf bytes.Buffer
				writeImagesTable(&buf, imgs)
				_, err = out.Write(buf.Bytes())
				return err
			case "uppers":
				uppers, err := ofs.Uppers(ctx)
				if err != nil {
					return err
				}
				if jsonOut {
					return writeJSON(out, toUpperRecordsJSON(uppers))
				}
				var buf bytes.Buffer
				writeUppersTable(&buf, uppers)
				_, err = out.Write(buf.Bytes())
				return err
			case "mounts":
				mounts, err := ofs.Mounts(ctx)
				if err != nil {
					return err
				}
				if jsonOut {
					return writeJSON(out, toMountsJSON(mounts))
				}
				var buf bytes.Buffer
				writeMountsTable(&buf, mounts)
				_, err = out.Write(buf.Bytes())
				return err
			default:
				refs, err := ofs.Refs(ctx)
				if err != nil {
					return err
				}
				imgs, err := ofs.LocalImages(ctx)
				if err != nil {
					return err
				}
				uppers, err := ofs.Uppers(ctx)
				if err != nil {
					return err
				}
				mounts, err := ofs.Mounts(ctx)
				if err != nil {
					return err
				}
				if jsonOut {
					return writeJSON(out, lsSummaryJSON{
						Refs:   toRefRecordsJSON(refs),
						Images: toLocalImagesJSON(imgs),
						Uppers: toUpperRecordsJSON(uppers),
						Mounts: toMountsJSON(mounts),
					})
				}
				var buf bytes.Buffer
				writeRefsTable(&buf, refs)
				buf.WriteByte('\n')
				writeImagesTable(&buf, imgs)
				buf.WriteByte('\n')
				writeUppersTable(&buf, uppers)
				buf.WriteByte('\n')
				writeMountsTable(&buf, mounts)
				_, err = out.Write(buf.Bytes())
				return err
			}
		},
	}
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	registerFlagCompletion(cmd, "workdir", completeDirFlag)
	return cmd
}

type rmRemovedJSON struct {
	Removed []string `json:"removed"`
}

type rmAllOutputJSON struct {
	Kept []string      `json:"kept"`
	GC   *gcOutputJSON `json:"gc,omitempty"`
}

func newRmCmd(env cliEnv) *cobra.Command {
	rmCmd := &cobra.Command{
		Use:               "rm",
		GroupID:           groupStore,
		Short:             "Remove cached references, local images, named uppers, or all store roots",
		Args:              subcommandOnlyArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE:              subcommandOnlyArgs,
	}
	rmCmd.AddCommand(
		newRmRefCmd(env),
		newRmImageCmd(env),
		newRmUpperCmd(env),
		newRmAllCmd(env),
	)
	return rmCmd
}

func newRmRefCmd(env cliEnv) *cobra.Command {
	var (
		workdirFlag string
		jsonOut     bool
	)
	cmd := &cobra.Command{
		Use:   "ref <reference>...",
		Short: "Remove one or more cached reference resolutions",
		Args:  minArgs(1),
		ValidArgsFunction: func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
			return completeRmRefs(cmd, env, args, toComplete)
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			for _, a := range args {
				if err := requireNonEmpty(a, "reference"); err != nil {
					return err
				}
			}
			ofs, err := env.openStore(cmd, workdirFlag, true)
			if err != nil {
				return err
			}
			defer ofs.Close()

			removed := make([]string, 0, len(args))
			for _, ref := range args {
				if err := ofs.RemoveRef(cmd.Context(), ref); err != nil {
					return err
				}
				removed = append(removed, ref)
			}
			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), rmRemovedJSON{Removed: removed})
			}
			var buf bytes.Buffer
			for _, ref := range removed {
				buf.WriteString("removed ref " + displayCell(ref) + "\n")
			}
			_, err = cmd.OutOrStdout().Write(buf.Bytes())
			return err
		},
	}
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	registerFlagCompletion(cmd, "workdir", completeDirFlag)
	return cmd
}

func newRmImageCmd(env cliEnv) *cobra.Command {
	var (
		workdirFlag string
		jsonOut     bool
	)
	cmd := &cobra.Command{
		Use:   "image <digest-or-local-ref>...",
		Short: "Remove one or more committed or locally loaded image roots",
		Args:  minArgs(1),
		ValidArgsFunction: func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
			return completeRmImages(cmd, env, args, toComplete)
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			digests := make([]ocifs.Digest, 0, len(args))
			for _, a := range args {
				if err := requireNonEmpty(a, "digest"); err != nil {
					return err
				}
				h, ok := parseBareOrLocalDigest(a)
				if !ok {
					return &cliUsageError{kind: usageErrInvalidDigest, flag: "digest", value: a}
				}
				digests = append(digests, h)
			}
			ofs, err := env.openStore(cmd, workdirFlag, true)
			if err != nil {
				return err
			}
			defer ofs.Close()

			removed := make([]string, 0, len(digests))
			for _, d := range digests {
				if err := ofs.RemoveImage(cmd.Context(), d); err != nil {
					return err
				}
				removed = append(removed, d.String())
			}
			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), rmRemovedJSON{Removed: removed})
			}
			var buf bytes.Buffer
			for _, d := range removed {
				buf.WriteString("removed image " + d + "\n")
			}
			_, err = cmd.OutOrStdout().Write(buf.Bytes())
			return err
		},
	}
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	registerFlagCompletion(cmd, "workdir", completeDirFlag)
	return cmd
}

func newRmUpperCmd(env cliEnv) *cobra.Command {
	var (
		workdirFlag string
		jsonOut     bool
	)
	cmd := &cobra.Command{
		Use:   "upper <name>...",
		Short: "Remove one or more store-managed named uppers",
		Args:  minArgs(1),
		ValidArgsFunction: func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
			return completeNamedUppers(cmd, env, args, toComplete)
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			for _, a := range args {
				if err := requireNonEmpty(a, "upper"); err != nil {
					return err
				}
			}
			ofs, err := env.openStore(cmd, workdirFlag, true)
			if err != nil {
				return err
			}
			defer ofs.Close()

			removed := make([]string, 0, len(args))
			for _, name := range args {
				if err := ofs.RemoveUpper(cmd.Context(), name); err != nil {
					return err
				}
				removed = append(removed, name)
			}
			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), rmRemovedJSON{Removed: removed})
			}
			var buf bytes.Buffer
			for _, name := range removed {
				buf.WriteString("removed upper " + displayCell(name) + "\n")
			}
			_, err = cmd.OutOrStdout().Write(buf.Bytes())
			return err
		},
	}
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	registerFlagCompletion(cmd, "workdir", completeDirFlag)
	return cmd
}

func newRmAllCmd(env cliEnv) *cobra.Command {
	var (
		workdirFlag string
		runGC       bool
		jsonOut     bool
	)
	cmd := &cobra.Command{
		Use:               "all",
		Short:             "Sever all cached references and unmounted local image roots",
		Args:              noArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ofs, err := env.openStore(cmd, workdirFlag, !runGC)
			if err != nil {
				return err
			}
			defer ofs.Close()

			keptDigests, err := ofs.RemoveAll(cmd.Context())
			if err != nil {
				return err
			}
			kept := make([]string, 0, len(keptDigests))
			for _, d := range keptDigests {
				kept = append(kept, d.String())
			}
			var gcRes *ocifs.GCResult
			if runGC {
				gcRes, err = ofs.GC(cmd.Context(), ocifs.GCIgnoreGrace())
				if err != nil {
					return err
				}
			}
			if jsonOut {
				out := rmAllOutputJSON{Kept: kept}
				if runGC {
					g := toGCOutputJSON(gcRes)
					out.GC = &g
				}
				return writeJSON(cmd.OutOrStdout(), out)
			}
			var buf bytes.Buffer
			for _, d := range kept {
				buf.WriteString("kept " + d + "\n")
			}
			if runGC {
				appendGCResultLines(&buf, gcRes)
			}
			_, err = cmd.OutOrStdout().Write(buf.Bytes())
			return err
		},
	}
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory")
	cmd.Flags().BoolVar(&runGC, "gc", false, "Run immediate garbage collection ignoring retention grace")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	registerFlagCompletion(cmd, "workdir", completeDirFlag)
	return cmd
}

type gcOutputJSON struct {
	CollectedBlobs     []string `json:"collected_blobs"`
	CollectedPaths     []string `json:"collected_paths"`
	ReclaimedMounts    []string `json:"reclaimed_mounts"`
	ForeignVersionRows []string `json:"foreign_version_rows"`
	Deferred           []string `json:"deferred"`
}

func toGCOutputJSON(res *ocifs.GCResult) gcOutputJSON {
	out := gcOutputJSON{
		CollectedBlobs:     []string{},
		CollectedPaths:     []string{},
		ReclaimedMounts:    []string{},
		ForeignVersionRows: []string{},
		Deferred:           []string{},
	}
	if res == nil {
		return out
	}
	for _, h := range res.CollectedBlobs {
		out.CollectedBlobs = append(out.CollectedBlobs, h.String())
	}
	for _, p := range res.CollectedPaths {
		out.CollectedPaths = append(out.CollectedPaths, p)
	}
	for _, id := range res.ReclaimedMounts {
		out.ReclaimedMounts = append(out.ReclaimedMounts, id)
	}
	for _, id := range res.ForeignVersionRows {
		out.ForeignVersionRows = append(out.ForeignVersionRows, id)
	}
	for _, item := range res.Deferred {
		out.Deferred = append(out.Deferred, strings.ReplaceAll(item, "\x00", ":"))
	}
	return out
}

func appendGCResultLines(buf *bytes.Buffer, res *ocifs.GCResult) {
	if res == nil {
		return
	}
	for _, h := range res.CollectedBlobs {
		buf.WriteString("collected blob " + h.String() + "\n")
	}
	for _, p := range res.CollectedPaths {
		buf.WriteString("collected path " + displayCell(p) + "\n")
	}
	for _, id := range res.ReclaimedMounts {
		buf.WriteString("reclaimed dead mount " + displayCell(id) + "\n")
	}
	for _, id := range res.ForeignVersionRows {
		buf.WriteString("live foreign-version row " + displayCell(id) + " halted image-tier collection (a matching ocifs version's sweep resolves it)\n")
	}
	for _, item := range res.Deferred {
		sanitized := strings.ReplaceAll(item, "\x00", ":")
		buf.WriteString("deferred " + displayCell(sanitized) + "\n")
	}
}

func writeGCResult(w io.Writer, res *ocifs.GCResult) error {
	var buf bytes.Buffer
	appendGCResultLines(&buf, res)
	_, err := w.Write(buf.Bytes())
	return err
}

func newGCCmd(env cliEnv) *cobra.Command {
	var (
		workdirFlag string
		ignoreGrace bool
		jsonOut     bool
	)
	cmd := &cobra.Command{
		Use:               "gc",
		GroupID:           groupStore,
		Short:             "Collect unreachable store blobs, cached exports, and dead mount state",
		Args:              noArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ofs, err := env.openStore(cmd, workdirFlag, false)
			if err != nil {
				return err
			}
			defer ofs.Close()

			var opts []ocifs.GCOption
			if ignoreGrace {
				opts = append(opts, ocifs.GCIgnoreGrace())
			}
			res, err := ofs.GC(cmd.Context(), opts...)
			if err != nil {
				return err
			}
			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), toGCOutputJSON(res))
			}
			return writeGCResult(cmd.OutOrStdout(), res)
		},
	}
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory")
	cmd.Flags().BoolVar(&ignoreGrace, "ignore-grace", false, "Collect unreachable content regardless of retention age")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	registerFlagCompletion(cmd, "workdir", completeDirFlag)
	return cmd
}
