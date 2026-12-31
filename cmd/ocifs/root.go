package main

import (
	"github.com/spf13/cobra"
)

const (
	groupStore = "store"
	groupFS    = "fs"
	groupOCI   = "oci"
	groupMeta  = "meta"
)

func newRootCmd(env cliEnv) *cobra.Command {
	var showVersion bool

	root := &cobra.Command{
		Use:           "ocifs",
		Short:         "OCI image store, filesystem projection, archive, and containerless build CLI",
		SilenceUsage:      true,
		SilenceErrors:     true,
		ValidArgsFunction: cobra.NoFileCompletions,
		Args: func(cmd *cobra.Command, args []string) error {
			if len(args) == 0 {
				return nil
			}
			if showVersion {
				return &cliUsageError{kind: usageErrNoArgs, cmd: cmd.CommandPath(), got: len(args)}
			}
			return &cliUsageError{kind: usageErrUnknownCommand, cmd: cmd.CommandPath(), value: args[0]}
		},
		RunE: func(cmd *cobra.Command, _ []string) error {
			if showVersion {
				return writeLine(cmd.OutOrStdout(), "ocifs "+currentVersion())
			}
			return cmd.Help()
		},
	}

	root.CompletionOptions.DisableDefaultCmd = true
	root.SetIn(env.effectiveStdin())
	root.SetOut(env.effectiveStdout())
	root.SetErr(env.effectiveStderr())
	root.SetFlagErrorFunc(func(cmd *cobra.Command, err error) error {
		return &cliUsageError{kind: usageErrFlag, cmd: cmd.CommandPath(), err: err}
	})

	root.Flags().BoolVar(&showVersion, "version", false, "Print ocifs version and exit")

	root.AddGroup(
		&cobra.Group{ID: groupStore, Title: "Store & Lifecycle Commands:"},
		&cobra.Group{ID: groupFS, Title: "Filesystem, Archive, Mount & Commit Commands:"},
		&cobra.Group{ID: groupOCI, Title: "Build, Layout & Registry Commands:"},
		&cobra.Group{ID: groupMeta, Title: "Version & Shell Completion:"},
	)

	root.SetHelpCommand(newHelpCmd(root))

	root.AddCommand(
		newPullCmd(env),
		newResolveCmd(env),
		newLoadCmd(env),
		newSaveCmd(env),
		newLsCmd(env),
		newRmCmd(env),
		newGCCmd(env),
		newExportCmd(env),
		newArchiveCmd(env),
		newMountCmd(env),
		newReportCmd(env),
		newCommitCmd(env),
		newBuildCmd(env),
		newLayoutCmd(env),
		newPushCmd(env),
		newTagsCmd(env),
		newCarriersCmd(env),
		newVersionCmd(),
		newCompletionCmd(root),
	)

	return root
}

func newHelpCmd(root *cobra.Command) *cobra.Command {
	return &cobra.Command{
		Use:               "help [command]",
		GroupID:           groupMeta,
		Short:             "Help about any command",
		ValidArgsFunction: completeHelpSubcommands(root),
		RunE: func(_ *cobra.Command, args []string) error {
			if len(args) == 0 {
				root.InitDefaultHelpFlag()
				return root.Help()
			}
			target, rest, _ := root.Find(args)
			if len(rest) > 0 {
				return &cliUsageError{kind: usageErrUnknownCommand, cmd: target.CommandPath(), value: rest[0]}
			}
			target.InitDefaultHelpFlag()
			return target.Help()
		},
	}
}

type versionOutputJSON struct {
	Version string `json:"version"`
}

func newVersionCmd() *cobra.Command {
	var jsonOut bool
	cmd := &cobra.Command{
		Use:               "version",
		GroupID:           groupMeta,
		Short:             "Print ocifs version information",
		Args:              noArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ver := currentVersion()
			if jsonOut {
				return writeJSON(cmd.OutOrStdout(), versionOutputJSON{Version: ver})
			}
			return writeLine(cmd.OutOrStdout(), "ocifs "+ver)
		},
	}
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Format output as JSON")
	return cmd
}

func newCompletionCmd(root *cobra.Command) *cobra.Command {
	return &cobra.Command{
		Use:               "completion <bash|zsh|fish|powershell>",
		GroupID:           groupMeta,
		Short:             "Generate shell completion script",
		Args:              exactArgs(1),
		ValidArgsFunction: completeFirstArgChoices(shellChoices),
		RunE: func(cmd *cobra.Command, args []string) error {
			out := cmd.OutOrStdout()
			switch args[0] {
			case "bash":
				return root.GenBashCompletionV2(out, true)
			case "zsh":
				return root.GenZshCompletion(out)
			case "fish":
				return root.GenFishCompletion(out, true)
			case "powershell":
				return root.GenPowerShellCompletionWithDesc(out)
			default:
				return &cliUsageError{kind: usageErrInvalidChoice, flag: "shell", value: args[0]}
			}
		},
	}
}
