package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/signal"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/greatliontech/ocifs"
	"github.com/greatliontech/ocifs/mount"
	"github.com/spf13/cobra"
)

type exportOutputJSON struct {
	Reference string `json:"reference"`
	Path      string `json:"path"`
	Verified  bool   `json:"verified"`
	Cached    bool   `json:"cached"`
}

func newExportCmd(env cliEnv) *cobra.Command {
	var (
		workdirFlag  string
		platformFlag string
		policyFlag   string
		verifyFlag   bool
		jsonOut      bool
	)
	cmd := &cobra.Command{
		Use:               "export <reference> [target-dir]",
		GroupID:           groupFS,
		Short:             "Materialize an OCI image's unified filesystem tree",
		Args:              rangeArgs(1, 2),
		ValidArgsFunction: completeRefAndOptionalDirArgs(env),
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
			var exportOpts []ocifs.ExportOption
			if plat != nil {
				exportOpts = append(exportOpts, ocifs.ExportWithPlatform(*plat))
			}
			if policy != nil {
				exportOpts = append(exportOpts, ocifs.ExportWithPolicy(*policy))
			}
			if verifyFlag {
				exportOpts = append(exportOpts, ocifs.ExportWithVerify())
			}
			cached := true
			if len(args) == 2 {
				if err := requireNonEmpty(args[1], "target-dir"); err != nil {
					return err
				}
				exportOpts = append(exportOpts, ocifs.ExportWithTargetPath(env.resolvePath(args[1])))
				cached = false
			}

			ofs, err := env.openStore(cmd, workdirFlag, true)
			if err != nil {
				return err
			}
			defer ofs.Close()

			outPath, err := ofs.Export(cmd.Context(), args[0], exportOpts...)
			if err != nil {
				return err
			}
			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), exportOutputJSON{
					Reference: args[0],
					Path:      outPath,
					Verified:  verifyFlag,
					Cached:    cached,
				})
			}
			return writeLine(cmd.OutOrStdout(), outPath)
		},
	}
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory")
	cmd.Flags().StringVar(&platformFlag, "platform", "", "Target platform (<os>/<arch>[/<variant>])")
	cmd.Flags().StringVar(&policyFlag, "policy", "", "Pull policy (if-not-present|always|never)")
	cmd.Flags().BoolVar(&verifyFlag, "verify", false, "Cryptographically verify cached export tree and CAS blobs")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	registerFlagCompletion(cmd, "workdir", completeDirFlag)
	registerFlagCompletion(cmd, "platform", completePlatformsFlag(env))
	registerFlagCompletion(cmd, "policy", completeChoiceFlag(policyChoices))
	return cmd
}

type archiveOutputJSON struct {
	Reference string `json:"reference"`
	Digest    string `json:"digest"`
	ImageID   string `json:"image_id"`
	Format    string `json:"format"`
	Output    string `json:"output"`
}

func newArchiveCmd(env cliEnv) *cobra.Command {
	var (
		workdirFlag  string
		outputFlag   string
		formatFlag   string
		platformFlag string
		policyFlag   string
		jsonOut      bool
	)
	cmd := &cobra.Command{
		Use:               "archive <reference>",
		GroupID:           groupFS,
		Short:             "Stream an acquired image as a Docker or OCI daemon-loadable tar archive",
		Args:              exactArgs(1),
		ValidArgsFunction: completeFirstArgStoreRef(env),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := requireNonEmpty(args[0], "reference"); err != nil {
				return err
			}
			if !cmd.Flags().Changed("output") {
				return &cliUsageError{kind: usageErrMissingRequired, flag: "--output"}
			}
			if err := requireNonEmpty(outputFlag, "--output"); err != nil {
				return err
			}
			if outputFlag == "-" && jsonOut {
				return &cliUsageError{kind: usageErrMutuallyExclusive, flag: "--json and --output -"}
			}
			var form ocifs.ArchiveForm
			switch formatFlag {
			case "docker":
				form = ocifs.DockerArchive
			case "oci":
				form = ocifs.OCILayout
			default:
				return &cliUsageError{kind: usageErrInvalidChoice, flag: "--format", value: formatFlag}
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

			if outputFlag == "-" {
				_, err := img.Archive(cmd.Context(), cmd.OutOrStdout(), form)
				return err
			}

			outPath := env.resolvePath(outputFlag)
			var imageID ocifs.Digest
			if err := stageArchiveFile(dirForGOOS(env.effectiveGOOS(), outPath), outPath, true, func(w io.Writer) error {
				var archErr error
				imageID, archErr = img.Archive(cmd.Context(), w, form)
				return archErr
			}); err != nil {
				return err
			}

			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), archiveOutputJSON{
					Reference: args[0],
					Digest:    img.Digest().String(),
					ImageID:   imageID.String(),
					Format:    formatFlag,
					Output:    outPath,
				})
			}
			return writeLine(cmd.OutOrStdout(), imageID.String())
		},
	}
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory")
	cmd.Flags().StringVarP(&outputFlag, "output", "o", "", "Output archive file path or - for stdout")
	cmd.Flags().StringVar(&formatFlag, "format", "docker", "Archive format (docker|oci)")
	cmd.Flags().StringVar(&platformFlag, "platform", "", "Target platform (<os>/<arch>[/<variant>])")
	cmd.Flags().StringVar(&policyFlag, "policy", "", "Pull policy (if-not-present|always|never)")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	registerFlagCompletion(cmd, "workdir", completeDirFlag)
	registerFlagCompletion(cmd, "output", completeFilePathFlag)
	registerFlagCompletion(cmd, "format", completeChoiceFlag(archiveFormatChoices))
	registerFlagCompletion(cmd, "platform", completePlatformsFlag(env))
	registerFlagCompletion(cmd, "policy", completeChoiceFlag(policyChoices))
	return cmd
}

type mountOutputJSON struct {
	ID         string `json:"id"`
	Reference  string `json:"reference"`
	Digest     string `json:"digest"`
	MountPoint string `json:"mountpoint"`
	UpperPath  string `json:"upper_path"`
}

func newMountCmd(env cliEnv) *cobra.Command {
	var (
		workdirFlag  string
		idFlag       string
		platformFlag string
		policyFlag   string
		upperFlag    string
		upperDirFlag string
		extraDirs    []string
		jsonOut      bool
	)
	cmd := &cobra.Command{
		Use:               "mount <reference> [mountpoint]",
		GroupID:           groupFS,
		Short:             "Mount an OCI image as a read-only or writable live filesystem projection",
		Args:              rangeArgs(1, 2),
		ValidArgsFunction: completeRefAndOptionalDirArgs(env),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := requireNonEmpty(args[0], "reference"); err != nil {
				return err
			}
			var targetPath string
			if len(args) == 2 {
				if err := requireNonEmpty(args[1], "mountpoint"); err != nil {
					return err
				}
				targetPath = env.resolvePath(args[1])
			}
			if cmd.Flags().Changed("id") {
				if err := requireNonEmpty(idFlag, "--id"); err != nil {
					return err
				}
			}
			hasUpper := cmd.Flags().Changed("upper")
			hasUpperDir := cmd.Flags().Changed("upper-dir")
			if hasUpper && hasUpperDir {
				return &cliUsageError{kind: usageErrMutuallyExclusive, flag: "--upper and --upper-dir"}
			}
			if hasUpper {
				if err := requireNonEmpty(upperFlag, "--upper"); err != nil {
					return err
				}
			}
			var resolvedUpperDir string
			if hasUpperDir {
				if err := requireNonEmpty(upperDirFlag, "--upper-dir"); err != nil {
					return err
				}
				resolvedUpperDir = env.resolvePath(upperDirFlag)
			}
			plat, err := parseOptionalPlatformFlag(cmd, platformFlag)
			if err != nil {
				return err
			}
			policy, err := parseOptionalPolicyFlag(cmd, policyFlag)
			if err != nil {
				return err
			}
			for _, d := range extraDirs {
				if err := requireNonEmpty(d, "--extra-dir"); err != nil {
					return err
				}
			}

			var storeOpts []ocifs.Option
			if len(extraDirs) > 0 {
				storeOpts = append(storeOpts, ocifs.WithExtraDirs(extraDirs))
			}
			ofs, err := env.openStore(cmd, workdirFlag, true, storeOpts...)
			if err != nil {
				return err
			}
			defer ofs.Close()

			sigCh := env.sigCh
			if sigCh == nil {
				sigs := make(chan os.Signal, 2)
				signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)
				defer signal.Stop(sigs)
				sigCh = sigs
			}

			mountCtx, cancelMount := context.WithCancel(cmd.Context())
			defer cancelMount()
			forwardSigs := make(chan struct{}, 1)
			stopForward := make(chan struct{})
			defer close(stopForward)
			go func() {
				for {
					select {
					case <-stopForward:
						return
					case _, ok := <-sigCh:
						if !ok {
							return
						}
						cancelMount()
						select {
						case forwardSigs <- struct{}{}:
						default:
						}
					}
				}
			}()

			mountOpts := []mount.Option{mount.WithContext(mountCtx)}
			if targetPath != "" {
				mountOpts = append(mountOpts, mount.WithTargetPath(targetPath))
			}
			if cmd.Flags().Changed("id") {
				mountOpts = append(mountOpts, mount.WithID(idFlag))
			}
			if plat != nil {
				mountOpts = append(mountOpts, mount.WithPlatform(*plat))
			}
			if policy != nil {
				mountOpts = append(mountOpts, mount.WithPullPolicy(*policy))
			}
			if hasUpper {
				mountOpts = append(mountOpts, mount.WithNamedUpper(upperFlag))
			}
			if hasUpperDir {
				mountOpts = append(mountOpts, mount.WithUpperDir(resolvedUpperDir))
			}

			im, err := mount.Mount(ofs, args[0], mountOpts...)
			if err != nil {
				return err
			}

			waitDone := make(chan struct{})
			go func() {
				im.Wait()
				close(waitDone)
			}()

			var writeErr error
			if jsonOut {
				writeErr = writeJSON(cmd.OutOrStdout(), mountOutputJSON{
					ID:         im.ID(),
					Reference:  args[0],
					Digest:     im.Digest().String(),
					MountPoint: im.MountPoint(),
					UpperPath:  im.UpperPath(),
				})
			} else {
				writeErr = writeLine(cmd.OutOrStdout(), im.MountPoint())
			}
			ctxDone := cmd.Context().Done()
			var (
				retryTicker *time.Ticker
				retryCh     <-chan time.Time
			)
			defer func() {
				if retryTicker != nil {
					retryTicker.Stop()
				}
			}()
			triggerUnmount := func() bool {
				err := im.Unmount()
				if err == nil {
					<-waitDone
					return true
				}
				_, _ = io.WriteString(
					cmd.ErrOrStderr(),
					"ocifs: warning: unmount "+im.MountPoint()+": "+err.Error()+" (retrying until idle)\n",
				)
				if retryTicker == nil {
					retryTicker = time.NewTicker(100 * time.Millisecond)
					retryCh = retryTicker.C
				}
				return false
			}
			unmounted := false
			if writeErr != nil {
				cancelMount()
				unmounted = triggerUnmount()
			}
			for !unmounted {
				select {
				case <-waitDone:
					unmounted = true
				case <-ctxDone:
					ctxDone = nil
					unmounted = triggerUnmount()
				case <-forwardSigs:
					unmounted = triggerUnmount()
				case <-retryCh:
					if im.Unmount() == nil {
						<-waitDone
						unmounted = true
					}
				}
			}
			return writeErr
		},
	}
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory")
	cmd.Flags().StringVar(&idFlag, "id", "", "Explicit single-element mount identifier")
	cmd.Flags().StringVar(&platformFlag, "platform", "", "Target platform (<os>/<arch>[/<variant>])")
	cmd.Flags().StringVar(&policyFlag, "policy", "", "Pull policy (if-not-present|always|never)")
	cmd.Flags().StringVar(&upperFlag, "upper", "", "Store-managed named writable upper")
	cmd.Flags().StringVar(&upperDirFlag, "upper-dir", "", "Caller-managed writable upper directory")
	cmd.Flags().StringArrayVarP(&extraDirs, "extra-dir", "e", nil, "Extra synthetic anchor directory inside mount")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format readiness output as JSON")
	registerFlagCompletion(cmd, "workdir", completeDirFlag)
	registerFlagCompletion(cmd, "id", cobra.NoFileCompletions)
	registerFlagCompletion(cmd, "platform", completePlatformsFlag(env))
	registerFlagCompletion(cmd, "policy", completeChoiceFlag(policyChoices))
	registerFlagCompletion(cmd, "upper", func(cmd *cobra.Command, _ []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		return completeNamedUppers(cmd, env, nil, toComplete)
	})
	registerFlagCompletion(cmd, "upper-dir", completeDirFlag)
	registerFlagCompletion(cmd, "extra-dir", cobra.NoFileCompletions)
	return cmd
}

func newReportCmd(env cliEnv) *cobra.Command {
	var (
		workdirFlag string
		jsonOut     bool
	)
	cmd := &cobra.Command{
		Use:               "report <mount-id>",
		GroupID:           groupFS,
		Short:             "Inspect a mount's status, liveness, and projection omission/alteration report",
		Args:              exactArgs(1),
		ValidArgsFunction: completeFirstArgWith(env, completeMountIDs),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := requireNonEmpty(args[0], "mount-id"); err != nil {
				return err
			}
			ofs, err := env.openStore(cmd, workdirFlag, false)
			if err != nil {
				return err
			}
			defer ofs.Close()

			st, err := ofs.MountStatus(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), toMountStatusJSON(st))
			}

			state := "dead"
			if st.Live {
				state = "live"
			}
			var buf bytes.Buffer
			buf.WriteString("mount " + displayCell(st.ID) +
				" state=" + state +
				" image=" + dashIfEmpty(st.Image.String()) +
				" upper=" + dashIfEmpty(st.UpperName) +
				" mountpoint=" + dashIfEmpty(st.MountPoint) +
				" report=" + mountReportSummary(st) + "\n")
			tw := tabwriter.NewWriter(&buf, 0, 0, 2, ' ', 0)
			_, _ = io.WriteString(tw, "DISPOSITION\tREASON\tPATH\tDETAIL\n")
			for _, e := range st.Report.Entries {
				_, _ = io.WriteString(tw,
					displayCell(string(e.Disposition))+"\t"+
						displayCell(string(e.Reason))+"\t"+
						displayCell(e.Path)+"\t"+
						dashIfEmpty(e.Detail)+"\n")
			}
			_ = tw.Flush()
			_, err = cmd.OutOrStdout().Write(buf.Bytes())
			return err
		},
	}
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	registerFlagCompletion(cmd, "workdir", completeDirFlag)
	return cmd
}

type commitOutputJSON struct {
	Base     string `json:"base"`
	Digest   string `json:"digest"`
	LocalRef string `json:"local_ref"`
}

func newCommitCmd(env cliEnv) *cobra.Command {
	var (
		workdirFlag  string
		upperFlag    string
		upperDirFlag string
		platformFlag string
		policyFlag   string
		jsonOut      bool
	)
	cmd := &cobra.Command{
		Use:               "commit <base-reference>",
		GroupID:           groupFS,
		Short:             "Commit a named or directory upper over its base image into ocifs.local",
		Args:              exactArgs(1),
		ValidArgsFunction: completeCommitArgs(env),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := requireNonEmpty(args[0], "base-reference"); err != nil {
				return err
			}
			hasUpper := cmd.Flags().Changed("upper")
			hasUpperDir := cmd.Flags().Changed("upper-dir")
			if hasUpper && hasUpperDir {
				return &cliUsageError{kind: usageErrMutuallyExclusive, flag: "--upper and --upper-dir"}
			}
			if !hasUpper && !hasUpperDir {
				return &cliUsageError{kind: usageErrMissingRequired, flag: "--upper or --upper-dir"}
			}
			var commitOpts []ocifs.CommitOption
			if hasUpper {
				if err := requireNonEmpty(upperFlag, "--upper"); err != nil {
					return err
				}
				commitOpts = append(commitOpts, ocifs.CommitWithNamedUpper(upperFlag))
			}
			if hasUpperDir {
				if err := requireNonEmpty(upperDirFlag, "--upper-dir"); err != nil {
					return err
				}
				commitOpts = append(commitOpts, ocifs.CommitWithUpperDir(env.resolvePath(upperDirFlag)))
			}
			plat, err := parseOptionalPlatformFlag(cmd, platformFlag)
			if err != nil {
				return err
			}
			if plat != nil {
				commitOpts = append(commitOpts, ocifs.CommitWithPlatform(*plat))
			}
			policy, err := parseOptionalPolicyFlag(cmd, policyFlag)
			if err != nil {
				return err
			}
			if policy != nil {
				commitOpts = append(commitOpts, ocifs.CommitWithPolicy(*policy))
			}

			ofs, err := env.openStore(cmd, workdirFlag, true)
			if err != nil {
				return err
			}
			defer ofs.Close()

			img, err := ofs.Commit(cmd.Context(), args[0], commitOpts...)
			if err != nil {
				return err
			}
			localRef := ocifs.LocalRef(img.Digest())
			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), commitOutputJSON{
					Base:     args[0],
					Digest:   img.Digest().String(),
					LocalRef: localRef,
				})
			}
			return writeLine(cmd.OutOrStdout(), localRef)
		},
	}
	cmd.Flags().StringVarP(&workdirFlag, "workdir", "w", "", "Store root directory")
	cmd.Flags().StringVar(&upperFlag, "upper", "", "Store-managed named writable upper")
	cmd.Flags().StringVar(&upperDirFlag, "upper-dir", "", "Caller-managed writable upper directory")
	cmd.Flags().StringVar(&platformFlag, "platform", "", "Target platform (<os>/<arch>[/<variant>])")
	cmd.Flags().StringVar(&policyFlag, "policy", "", "Pull policy (if-not-present|always|never)")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	registerFlagCompletion(cmd, "workdir", completeDirFlag)
	registerFlagCompletion(cmd, "upper", func(cmd *cobra.Command, _ []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		return completeNamedUppers(cmd, env, nil, toComplete)
	})
	registerFlagCompletion(cmd, "upper-dir", completeDirFlag)
	registerFlagCompletion(cmd, "platform", completePlatformsFlag(env))
	registerFlagCompletion(cmd, "policy", completeChoiceFlag(policyChoices))
	return cmd
}
