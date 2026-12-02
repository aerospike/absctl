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
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// backupCtx groups the storage flag holders shared by the "server backup"
// subcommands.
type backupCtx struct {
	start    *flags.ServerBackup
	list     *flags.ServerBackupList
	validate *flags.ServerBackupValidate
	progress *flags.ServerBackupProgress
	abort    *flags.ServerBackupAbort

	// s3Start is the backup write target (start).
	s3Start *flags.SnapshotS3
	// s3Reader is the listing/validation source (list, validate).
	s3Reader *flags.SnapshotS3
	// s3Progress is the backup metadata source (progress).
	s3Progress *flags.SnapshotS3

	// fileCfg is the service config decoded from --config for the subcommand being
	// run. It is set by the PersistentPreRunE of the group.
	fileCfg *config.ServerBackupServiceConfig
}

func newBackupCtx() *backupCtx {
	return &backupCtx{
		start:    flags.NewServerBackup(),
		list:     flags.NewServerBackupList(),
		validate: flags.NewServerBackupValidate(),
		progress: flags.NewServerBackupProgress(),
		abort:    flags.NewServerBackupAbort(),

		s3Start:    flags.NewSnapshotS3(flags.SnapshotS3ModeBackupStart),
		s3Reader:   flags.NewSnapshotS3(flags.SnapshotS3ModeReader),
		s3Progress: flags.NewSnapshotS3(flags.SnapshotS3ModeProgress),
	}
}

// backupServiceConfig returns the service config for one snapshot-backup
// subcommand. When --config is set, the YAML file is the single source of truth,
// matching the scan commands: it was decoded by the PersistentPreRunE of the group,
// with only the section belonging to the subcommand populated, so the unrelated ones
// are skipped during validation. Otherwise fromFlags supplies the flag-based config.
func backupServiceConfig(
	rc *runCtx,
	bf *backupCtx,
	fromFlags func() *config.ServerBackupServiceConfig,
) (*config.ServerBackupServiceConfig, error) {
	path := rc.app.GetApp().ConfigFilePath
	if path == "" {
		return fromFlags(), nil
	}

	// Falling back to the flags here would silently ignore the file the user asked for.
	if bf.fileCfg == nil {
		return nil, fmt.Errorf("%w: %s", errConfigNotLoaded, path)
	}

	return bf.fileCfg, nil
}

// backupConfigLoader returns the configLoader of the snapshot-backup group: it decodes
// the section of the file that belongs to the subcommand being run and keeps the
// result in bf for backupServiceConfig.
func backupConfigLoader(bf *backupCtx, leaves map[*cobra.Command]config.ServerBackupCommand) configLoader {
	return func(ctx context.Context, leaf *cobra.Command, path string) (*models.App, error) {
		command, ok := leaves[leaf]
		if !ok {
			return nil, fmt.Errorf("no config file section registered for subcommand %q", leaf.Name())
		}

		cfg, err := config.DecodeServerBackupServiceConfig(ctx, path, command)
		if err != nil {
			return nil, fmt.Errorf("failed to load config file %s: %w", path, err)
		}

		bf.fileCfg = cfg

		return cfg.App, nil
	}
}

// NewBackupCmd builds the top-level "backup" command for server-integrated
// backups.
func NewBackupCmd(flagsRoot *flags.Root, appVersion, commitHash, buildTime string) *cobra.Command {
	rc := newRunCtx(flagsRoot, appVersion, commitHash, buildTime)

	return newBackupCmd(rc, newBackupCtx())
}

// newBackupCmd builds the command group around rc and bf, which hold its flags and
// the config file decoded for the subcommand being run.
func newBackupCmd(rc *runCtx, bf *backupCtx) *cobra.Command {
	cmd := &cobra.Command{
		Use:   UseSnapshotBackup,
		Short: ShortBackup,
		Args:  groupArgs,
		RunE:  groupRunE(rc),
	}

	leaves := addSubcommands(cmd, []subcommandSection[config.ServerBackupCommand]{
		{newBackupStartCmd(rc, bf), config.ServerBackupCommandStart},
		{newBackupListCmd(rc, bf), config.ServerBackupCommandList},
		{newBackupProgressCmd(rc, bf), config.ServerBackupCommandProgress},
		{newBackupValidateCmd(rc, bf), config.ServerBackupCommandValidate},
		{newBackupAbortCmd(rc, bf), config.ServerBackupCommandAbort},
	})

	applyRootPersistent(cmd, rc, backupConfigLoader(bf, leaves))
	setHelpBackup(cmd)

	return cmd
}

func setHelpBackup(cmd *cobra.Command) {
	cmd.SetHelpFunc(func(c *cobra.Command, _ []string) {
		printHelpHeader(flags.SectionTextUsageBackupServer)
		printCommands(c)
	})

	usageFromHelp(cmd)
}

func newBackupStartCmd(rc *runCtx, bf *backupCtx) *cobra.Command {
	startFlagSet := bf.start.NewFlagSet()
	objectStoreFlagSet := bf.s3Start.NewFlagSet()

	cmd := &cobra.Command{
		Use:   UseStart,
		Short: ShortBackupStart,
		Long:  LongBackupStart,
		Args:  cobra.NoArgs,
		RunE: runOrVersion(rc, func(cmd *cobra.Command) error {
			cfg, err := backupServiceConfig(rc, bf,
				func() *config.ServerBackupServiceConfig {
					return config.NewServerBackupServiceConfig(
						bf.start.GetServerBackup(),
						nil, nil, nil, nil,
						rc.app.GetApp(),
						rc.aerospike.NewAerospikeConfig(),
						rc.clientPolicy.GetClientPolicy(),
						rc.secretAgent.GetSecretAgent(),
						bf.s3Start.GetSnapshotS3(),
					)
				})
			if err != nil {
				return err
			}

			svc, err := newService(rc, cfg, nil)
			if err != nil {
				return fmt.Errorf("failed to initialize server integrated backup: %w", err)
			}

			if err := svc.StartBackup(cmd.Context()); err != nil {
				return fmt.Errorf("failed to start server integrated backup: %w", err)
			}

			return nil
		}),
	}

	common := applyCommon(cmd, rc)
	cmd.Flags().AddFlagSet(startFlagSet)
	cmd.Flags().AddFlagSet(objectStoreFlagSet)

	setHelpBackupStart(cmd, startFlagSet, objectStoreFlagSet, common)

	return cmd
}

func setHelpBackupStart(
	cmd *cobra.Command,
	startFS, objectStoreFS *pflag.FlagSet,
	common commonFlagSets,
) {
	doc := SubcommandDoc{
		Usage:    flags.SectionTextUsageBackupStart,
		Sections: backupStartHelpSections(startFS, objectStoreFS, common),
		Note:     textReportDuration,
	}

	cmd.SetHelpFunc(func(_ *cobra.Command, _ []string) {
		printSubcommandHelp(doc)
	})

	usageFromHelp(cmd)
}

func newBackupListCmd(rc *runCtx, bf *backupCtx) *cobra.Command {
	awsFlagSet := bf.s3Reader.NewFlagSet()
	listFlagSet := bf.list.NewFlagSet()

	cmd := &cobra.Command{
		Use:   UseList,
		Short: ShortBackupList,
		Long:  LongBackupList,
		Args:  cobra.NoArgs,
		RunE: runOrVersion(rc, func(cmd *cobra.Command) error {
			cfg, err := backupServiceConfig(rc, bf,
				func() *config.ServerBackupServiceConfig {
					return config.NewServerBackupServiceConfig(
						nil,
						bf.list.GetServerBackupList(),
						nil, nil, nil,
						rc.app.GetApp(),
						rc.aerospike.NewAerospikeConfig(),
						rc.clientPolicy.GetClientPolicy(),
						rc.secretAgent.GetSecretAgent(),
						bf.s3Reader.GetSnapshotS3(),
					)
				})
			if err != nil {
				return err
			}

			svc, err := newService(rc, cfg, nil)
			if err != nil {
				return fmt.Errorf("failed to initialize listing backups: %w", err)
			}

			if err := svc.ListBackups(cmd.Context()); err != nil {
				return fmt.Errorf("failed to list backups: %w", err)
			}

			return nil
		}),
	}

	// The command reads the storage only, so it has the Secret Agent flags for the
	// storage credentials without the Aerospike connection flags of applyCommon.
	secretAgentFlagSet := rc.secretAgent.NewFlagSet()

	cmd.Flags().AddFlagSet(listFlagSet)
	cmd.Flags().AddFlagSet(awsFlagSet)
	cmd.Flags().AddFlagSet(secretAgentFlagSet)

	setHelpBackupList(cmd, rc.app.NewFlagSet(), listFlagSet, awsFlagSet, secretAgentFlagSet)

	return cmd
}

func setHelpBackupList(cmd *cobra.Command, appFS, listFS, awsFS, secretAgentFS *pflag.FlagSet) {
	doc := SubcommandDoc{
		Usage:    flags.SectionTextUsageBackupList,
		Sections: backupListHelpSections(appFS, listFS, awsFS, secretAgentFS),
	}

	cmd.SetHelpFunc(func(_ *cobra.Command, _ []string) {
		printSubcommandHelp(doc)
	})

	usageFromHelp(cmd)
}

func newBackupProgressCmd(rc *runCtx, bf *backupCtx) *cobra.Command {
	awsFlagSet := bf.s3Progress.NewFlagSet()
	progressFlagSet := bf.progress.NewFlagSet()

	cmd := &cobra.Command{
		Use:   UseProgress,
		Short: ShortBackupProgress,
		Long:  LongBackupProgress,
		Args:  cobra.NoArgs,
		RunE: runOrVersion(rc, func(cmd *cobra.Command) error {
			cfg, err := backupServiceConfig(rc, bf,
				func() *config.ServerBackupServiceConfig {
					return config.NewServerBackupServiceConfig(
						nil, nil, nil,
						bf.progress.GetServerBackupProgress(),
						nil,
						rc.app.GetApp(),
						rc.aerospike.NewAerospikeConfig(),
						rc.clientPolicy.GetClientPolicy(),
						rc.secretAgent.GetSecretAgent(),
						bf.s3Progress.GetSnapshotS3(),
					)
				})
			if err != nil {
				return err
			}

			svc, err := newService(rc, cfg, nil)
			if err != nil {
				return fmt.Errorf("failed to initialize backup progress: %w", err)
			}

			if err := svc.BackupProgress(cmd.Context()); err != nil {
				return fmt.Errorf("failed to get backup progress: %w", err)
			}

			return nil
		}),
	}

	cmd.Flags().AddFlagSet(progressFlagSet)
	cmd.Flags().AddFlagSet(awsFlagSet)

	common := applyCommon(cmd, rc)

	setHelpBackupProgress(cmd, common, progressFlagSet, awsFlagSet)

	return cmd
}

func setHelpBackupProgress(cmd *cobra.Command, common commonFlagSets, progressFs, awsFs *pflag.FlagSet) {
	doc := SubcommandDoc{
		Usage:    flags.SectionTextUsageBackupProgress,
		Sections: backupProgressHelpSections(common, progressFs, awsFs),
		Note:     textReportDuration,
	}

	cmd.SetHelpFunc(func(_ *cobra.Command, _ []string) {
		printSubcommandHelp(doc)
	})

	usageFromHelp(cmd)
}

func newBackupValidateCmd(rc *runCtx, bf *backupCtx) *cobra.Command {
	validationFlagSet := bf.validate.NewFlagSet()
	awsFlagSet := bf.s3Reader.NewFlagSet()

	cmd := &cobra.Command{
		Use:   UseValidate,
		Short: ShortBackupValidate,
		Long:  LongBackupValidate,
		Args:  cobra.NoArgs,
		RunE: runOrVersion(rc, func(cmd *cobra.Command) error {
			cfg, err := backupServiceConfig(rc, bf,
				func() *config.ServerBackupServiceConfig {
					return config.NewServerBackupServiceConfig(
						nil, nil,
						bf.validate.GetServerBackupValidate(),
						nil, nil,
						rc.app.GetApp(),
						rc.aerospike.NewAerospikeConfig(),
						rc.clientPolicy.GetClientPolicy(),
						rc.secretAgent.GetSecretAgent(),
						bf.s3Reader.GetSnapshotS3(),
					)
				})
			if err != nil {
				return err
			}

			svc, err := newService(rc, cfg, nil)
			if err != nil {
				return fmt.Errorf("failed to initialize backup validation: %w", err)
			}

			if err := svc.BackupValidate(cmd.Context()); err != nil {
				return fmt.Errorf("failed to validate backup: %w", err)
			}

			return nil
		}),
	}

	// The command reads the storage only, so it has the Secret Agent flags for the
	// storage credentials without the Aerospike connection flags of applyCommon.
	secretAgentFlagSet := rc.secretAgent.NewFlagSet()

	cmd.Flags().AddFlagSet(validationFlagSet)
	cmd.Flags().AddFlagSet(awsFlagSet)
	cmd.Flags().AddFlagSet(secretAgentFlagSet)

	setHelpBackupValidate(cmd, rc.app.NewFlagSet(), validationFlagSet, awsFlagSet, secretAgentFlagSet)

	return cmd
}

func setHelpBackupValidate(cmd *cobra.Command, appFS, validationFS, awsFS, secretAgentFS *pflag.FlagSet) {
	doc := SubcommandDoc{
		Usage:    flags.SectionTextUsageValidate,
		Sections: backupValidateHelpSections(appFS, validationFS, awsFS, secretAgentFS),
	}

	cmd.SetHelpFunc(func(_ *cobra.Command, _ []string) {
		printSubcommandHelp(doc)
	})

	usageFromHelp(cmd)
}

func newBackupAbortCmd(rc *runCtx, bf *backupCtx) *cobra.Command {
	abortFlagSet := bf.abort.NewFlagSet()

	cmd := &cobra.Command{
		Use:   UseAbort,
		Short: ShortBackupAbort,
		Long:  LongBackupAbort,
		Args:  cobra.NoArgs,
		RunE: runOrVersion(rc, func(cmd *cobra.Command) error {
			cfg, err := backupServiceConfig(rc, bf,
				func() *config.ServerBackupServiceConfig {
					return config.NewServerBackupServiceConfig(
						nil, nil, nil, nil,
						bf.abort.GetServerBackupAbort(),
						rc.app.GetApp(),
						rc.aerospike.NewAerospikeConfig(),
						rc.clientPolicy.GetClientPolicy(),
						rc.secretAgent.GetSecretAgent(),
						nil,
					)
				})
			if err != nil {
				return err
			}

			svc, err := newService(rc, cfg, nil)
			if err != nil {
				return fmt.Errorf("failed to initialize backup abort: %w", err)
			}

			// The service already reports what went wrong and for which job, so the
			// error is passed through instead of being prefixed again.
			if err := svc.AbortBackup(cmd.Context()); err != nil {
				return err
			}

			return nil
		}),
	}

	common := applyCommon(cmd, rc)
	cmd.Flags().AddFlagSet(abortFlagSet)

	setHelpBackupAbort(cmd, common, abortFlagSet)

	return cmd
}

func setHelpBackupAbort(cmd *cobra.Command, common commonFlagSets, abortFS *pflag.FlagSet) {
	doc := SubcommandDoc{
		Usage:    flags.SectionTextUsageBackupAbort,
		Sections: backupAbortHelpSections(common, abortFS),
	}

	cmd.SetHelpFunc(func(_ *cobra.Command, _ []string) {
		printSubcommandHelp(doc)
	})

	usageFromHelp(cmd)
}
