// Copyright 2026 Aerospike, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"context"
	"fmt"

	"github.com/aerospike/absctl/internal/config"
	"github.com/aerospike/absctl/internal/flags"
	"github.com/aerospike/absctl/internal/models"
	"github.com/aerospike/absctl/internal/server"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// restoreCtx groups the storage flag holders shared by the "server restore"
// subcommands.
type restoreCtx struct {
	start    *flags.ServerRestore
	progress *flags.ServerRestoreProgress
	abort    *flags.ServerRestoreAbort
	open     *flags.ServerRestoreOpen
	clear    *flags.ServerRestoreClearStorage
	// s3Start is the restore read source (start).
	s3Start *flags.SnapshotS3

	// fileCfg is the service config decoded from --config for the subcommand being
	// run. It is set by the PersistentPreRunE of the group.
	fileCfg *config.ServerRestoreServiceConfig
}

func newRestoreCtx() *restoreCtx {
	return &restoreCtx{
		start:    flags.NewServerRestore(),
		progress: flags.NewServerRestoreProgress(),
		abort:    flags.NewServerRestoreAbort(),
		open:     flags.NewServerRestoreOpen(),
		clear:    flags.NewServerRestoreClearStorage(),
		s3Start:  flags.NewSnapshotS3(flags.SnapshotS3ModeRestoreStart),
	}
}

// restoreServiceConfig returns the service config for one snapshot-restore
// subcommand. When --config is set, the YAML file is the single source of truth,
// matching the scan commands: it was decoded by the PersistentPreRunE of the group,
// with only the section belonging to the subcommand populated, so the unrelated ones
// are skipped during validation. Otherwise fromFlags supplies the flag-based config.
func restoreServiceConfig(
	rc *runCtx,
	rf *restoreCtx,
	fromFlags func() *config.ServerRestoreServiceConfig,
) (*config.ServerRestoreServiceConfig, error) {
	path := rc.app.GetApp().ConfigFilePath
	if path == "" {
		return fromFlags(), nil
	}

	// Falling back to the flags here would silently ignore the file the user asked for.
	if rf.fileCfg == nil {
		return nil, fmt.Errorf("%w: %s", errConfigNotLoaded, path)
	}

	return rf.fileCfg, nil
}

// restoreConfigLoader returns the configLoader of the snapshot-restore group: it
// decodes the section of the file that belongs to the subcommand being run and keeps
// the result in rf for restoreServiceConfig.
func restoreConfigLoader(rf *restoreCtx, leaves map[*cobra.Command]config.ServerRestoreCommand) configLoader {
	return func(ctx context.Context, leaf *cobra.Command, path string) (*models.App, error) {
		command, ok := leaves[leaf]
		if !ok {
			return nil, fmt.Errorf("no config file section registered for subcommand %q", leaf.Name())
		}

		cfg, err := config.DecodeServerRestoreServiceConfig(ctx, path, command)
		if err != nil {
			return nil, fmt.Errorf("failed to load config file %s: %w", path, err)
		}

		rf.fileCfg = cfg

		return cfg.App, nil
	}
}

// newRestoreServiceConfig builds the flag-based service config of a snapshot-restore
// subcommand, whose own configuration is the only one set in commands. awsS3 is nil for
// the subcommands served by the cluster alone.
func newRestoreServiceConfig(
	rc *runCtx,
	commands config.ServerRestoreCommands,
	awsS3 *models.AwsS3,
) *config.ServerRestoreServiceConfig {
	return config.NewServerRestoreServiceConfig(
		commands,
		rc.app.GetApp(),
		rc.aerospike.NewAerospikeConfig(),
		rc.clientPolicy.GetClientPolicy(),
		rc.secretAgent.GetSecretAgent(),
		awsS3,
	)
}

// NewRestoreCmd builds the top-level "restore" command for server-integrated
// restores.
func NewRestoreCmd(flagsRoot *flags.Root, appVersion, commitHash, buildTime string) *cobra.Command {
	rc := newRunCtx(flagsRoot, appVersion, commitHash, buildTime)

	return newRestoreCmd(rc, newRestoreCtx())
}

// newRestoreCmd builds the command group around rc and rf, which hold its flags and
// the config file decoded for the subcommand being run.
func newRestoreCmd(rc *runCtx, rf *restoreCtx) *cobra.Command {
	cmd := &cobra.Command{
		Use:   UseSnapshotRestore,
		Short: ShortRestore,
		Args:  groupArgs,
		RunE:  groupRunE(rc),
	}

	leaves := addSubcommands(cmd, []subcommandSection[config.ServerRestoreCommand]{
		{newRestoreStartCmd(rc, rf), config.ServerRestoreCommandStart},
		{newRestoreProgressCmd(rc, rf), config.ServerRestoreCommandProgress},
		{newRestoreAbortCmd(rc, rf), config.ServerRestoreCommandAbort},
		{newRestoreOpenCmd(rc, rf), config.ServerRestoreCommandOpen},
		{newRestoreClearStorageCmd(rc, rf), config.ServerRestoreCommandClearStorage},
	})

	applyRootPersistent(cmd, rc, restoreConfigLoader(rf, leaves))
	setHelpRestore(cmd)

	return cmd
}

func setHelpRestore(cmd *cobra.Command) {
	cmd.SetHelpFunc(func(c *cobra.Command, _ []string) {
		printHelpHeader(flags.SectionTextUsageRestoreServer)
		printCommands(c)
	})

	usageFromHelp(cmd)
}

func newRestoreStartCmd(rc *runCtx, rf *restoreCtx) *cobra.Command {
	startFlags := rf.start.NewFlagSet()
	objectStoreFlagSet := rf.s3Start.NewFlagSet()

	cmd := &cobra.Command{
		Use:   UseStart,
		Short: ShortRestoreStart,
		Long:  LongRestoreStart,
		// A stray argument is a mistyped flag value, such as "--hydrate-replica false",
		// which must fail rather than be dropped.
		Args: cobra.NoArgs,
		RunE: runOrVersion(rc, func(cmd *cobra.Command) error {
			cfg, err := restoreServiceConfig(rc, rf,
				func() *config.ServerRestoreServiceConfig {
					return newRestoreServiceConfig(rc,
						config.ServerRestoreCommands{Start: rf.start.GetServerRestore()},
						rf.s3Start.ToAwsS3())
				})
			if err != nil {
				return err
			}

			svc, err := newService(rc, nil, cfg)
			if err != nil {
				return fmt.Errorf("failed to initialize server integrated restore: %w", err)
			}

			if err := svc.StartRestore(cmd.Context()); err != nil {
				return fmt.Errorf("failed to start server integrated restore: %w", err)
			}

			return nil
		}),
	}

	common := applyCommon(cmd, rc)
	cmd.Flags().AddFlagSet(startFlags)
	cmd.Flags().AddFlagSet(objectStoreFlagSet)

	setHelpRestoreStart(cmd, startFlags, objectStoreFlagSet, common)

	return cmd
}

func setHelpRestoreStart(
	cmd *cobra.Command,
	startFS, objectStoreFS *pflag.FlagSet,
	common commonFlagSets,
) {
	doc := SubcommandDoc{
		Usage:    flags.SectionTextUsageRestoreStart,
		Sections: restoreStartHelpSections(startFS, objectStoreFS, common),
		Note:     textReportDuration,
	}

	cmd.SetHelpFunc(func(_ *cobra.Command, _ []string) {
		printSubcommandHelp(doc)
	})

	usageFromHelp(cmd)
}

// restoreSubcommand describes a snapshot-restore subcommand that is configured by a
// single flag set of its own and is served by the cluster alone.
type restoreSubcommand struct {
	use   string
	short string
	long  string
	// usage is the line the help of the subcommand opens with.
	usage   string
	flagSet *pflag.FlagSet
	// helpSections lays out the help of the subcommand, and helpNote ends it, see
	// SubcommandDoc.Note.
	helpSections func(fs *pflag.FlagSet, common commonFlagSets) []HelpSection
	helpNote     string
	// commands returns the configuration of the subcommand, parsed from its flags.
	commands func() config.ServerRestoreCommands
	// initErrMsg prefixes a failure to build the service. When it is empty, the failure
	// is returned as it is.
	initErrMsg string
	// run runs the subcommand with the service built from its configuration. The
	// services of abort, open and clear-storage already report what went wrong and for
	// which job, so their errors are passed through instead of being prefixed again.
	run func(ctx context.Context, svc *server.Service) error
}

// newRestoreSubcommandCmd builds the cobra command of sub.
func newRestoreSubcommandCmd(rc *runCtx, rf *restoreCtx, sub *restoreSubcommand) *cobra.Command {
	cmd := &cobra.Command{
		Use:   sub.use,
		Short: sub.short,
		Long:  sub.long,
		Args:  cobra.NoArgs,
		RunE: runOrVersion(rc, func(cmd *cobra.Command) error {
			cfg, err := restoreServiceConfig(rc, rf,
				func() *config.ServerRestoreServiceConfig {
					return newRestoreServiceConfig(rc, sub.commands(), nil)
				})
			if err != nil {
				return err
			}

			svc, err := newService(rc, nil, cfg)
			if err != nil {
				if sub.initErrMsg == "" {
					return err
				}

				return fmt.Errorf("%s: %w", sub.initErrMsg, err)
			}

			return sub.run(cmd.Context(), svc)
		}),
	}

	common := applyCommon(cmd, rc)
	cmd.Flags().AddFlagSet(sub.flagSet)

	doc := SubcommandDoc{
		Usage:    sub.usage,
		Sections: sub.helpSections(sub.flagSet, common),
		Note:     sub.helpNote,
	}

	cmd.SetHelpFunc(func(_ *cobra.Command, _ []string) {
		printSubcommandHelp(doc)
	})

	usageFromHelp(cmd)

	return cmd
}

func newRestoreProgressCmd(rc *runCtx, rf *restoreCtx) *cobra.Command {
	return newRestoreSubcommandCmd(rc, rf, &restoreSubcommand{
		use:          UseProgress,
		short:        ShortRestoreProgress,
		long:         LongRestoreProgress,
		usage:        flags.SectionTextUsageRestoreProgress,
		flagSet:      rf.progress.NewFlagSet(),
		helpSections: restoreProgressHelpSections,
		helpNote:     textReportDuration,
		commands: func() config.ServerRestoreCommands {
			return config.ServerRestoreCommands{Progress: rf.progress.GetServerRestoreProgress()}
		},
		run: func(ctx context.Context, svc *server.Service) error {
			if err := svc.RestoreProgress(ctx); err != nil {
				return fmt.Errorf("failed to get server side restore progress: %w", err)
			}

			return nil
		},
	})
}

func newRestoreAbortCmd(rc *runCtx, rf *restoreCtx) *cobra.Command {
	return newRestoreSubcommandCmd(rc, rf, &restoreSubcommand{
		use:          UseAbort,
		short:        ShortRestoreAbort,
		long:         LongRestoreAbort,
		usage:        flags.SectionTextUsageRestoreAbort,
		flagSet:      rf.abort.NewFlagSet(),
		helpSections: restoreAbortHelpSections,
		commands: func() config.ServerRestoreCommands {
			return config.ServerRestoreCommands{Abort: rf.abort.GetServerRestoreAbort()}
		},
		initErrMsg: "failed to initialize restore abort",
		run: func(ctx context.Context, svc *server.Service) error {
			return svc.AbortRestore(ctx)
		},
	})
}

func newRestoreOpenCmd(rc *runCtx, rf *restoreCtx) *cobra.Command {
	return newRestoreSubcommandCmd(rc, rf, &restoreSubcommand{
		use:          UseOpen,
		short:        ShortRestoreOpen,
		long:         LongRestoreOpen,
		usage:        flags.SectionTextUsageRestoreOpen,
		flagSet:      rf.open.NewFlagSet(),
		helpSections: restoreOpenHelpSections,
		commands: func() config.ServerRestoreCommands {
			return config.ServerRestoreCommands{Open: rf.open.GetServerRestoreOpen()}
		},
		initErrMsg: "failed to initialize restore open",
		run: func(ctx context.Context, svc *server.Service) error {
			return svc.OpenRestore(ctx)
		},
	})
}

func newRestoreClearStorageCmd(rc *runCtx, rf *restoreCtx) *cobra.Command {
	return newRestoreSubcommandCmd(rc, rf, &restoreSubcommand{
		use:          UseClearStorage,
		short:        ShortRestoreClear,
		long:         LongRestoreClear,
		usage:        flags.SectionTextUsageRestoreClear,
		flagSet:      rf.clear.NewFlagSet(),
		helpSections: restoreClearStorageHelpSections,
		commands: func() config.ServerRestoreCommands {
			return config.ServerRestoreCommands{ClearStorage: rf.clear.GetServerRestoreClearStorage()}
		},
		initErrMsg: "failed to initialize restore clear storage",
		run: func(ctx context.Context, svc *server.Service) error {
			return svc.ClearRestoreStorage(ctx)
		},
	})
}
