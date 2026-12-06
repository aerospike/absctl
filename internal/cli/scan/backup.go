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

package scan

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"strings"

	"github.com/aerospike/absctl/internal/backup"
	"github.com/aerospike/absctl/internal/config"
	"github.com/aerospike/absctl/internal/flags"
	"github.com/aerospike/absctl/internal/models"
	"github.com/aerospike/absctl/internal/subcmd"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

type backupRunner struct {
	flagsBackup *flags.Backup
	flagsCommon *flags.Common
	flagsLocal  *flags.Local

	commonFlagSet *pflag.FlagSet
	backupFlagSet *pflag.FlagSet
	localFlagSet  *pflag.FlagSet
}

// NewExportCmd builds the top-level "backup" command for scan-based backups.
func NewExportCmd(
	flagsRoot *flags.Root, appVersion, commitHash, buildTime string,
) (*cobra.Command, *subcmd.SharedFlags) {
	r := &backupRunner{
		flagsBackup: flags.NewBackup(),
		flagsLocal:  flags.NewLocal(flags.OperationBackup),
	}
	r.flagsCommon = flags.NewCommon(&r.flagsBackup.Common, flags.OperationBackup)

	return subcmd.BuildCommand(
		UseBackup, ShortBackup, LongBackup,
		flagsRoot, appVersion, commitHash, buildTime,
		flags.OperationBackup, r,
	)
}

func (r *backupRunner) FlagSets() []*pflag.FlagSet {
	r.commonFlagSet = r.flagsCommon.NewFlagSet()
	r.backupFlagSet = r.flagsBackup.NewFlagSet()
	r.localFlagSet = r.flagsLocal.NewFlagSet()

	return []*pflag.FlagSet{
		r.commonFlagSet,
		r.backupFlagSet,
		r.localFlagSet,
	}
}

func (r *backupRunner) PostRegistration(cmd *cobra.Command) {
	if err := cmd.Flags().MarkDeprecated(flags.FlagNice, "use --bandwidth instead"); err != nil {
		log.Fatal(err)
	}

	cmd.Flags().Lookup(flags.FlagNice).Hidden = false
}

func (r *backupRunner) SetHelpUsage(cmd *cobra.Command, shared *subcmd.SharedFlagSets) {
	helpFunc := newBackupHelpFunction(
		shared.App,
		shared.Aerospike,
		shared.ClientPolicy,
		r.commonFlagSet,
		r.backupFlagSet,
		shared.Compression,
		shared.Encryption,
		shared.SecretAgent,
		shared.Aws,
		shared.Gcp,
		shared.Azure,
		r.localFlagSet,
	)

	cmd.SetUsageFunc(func(_ *cobra.Command) error {
		helpFunc()
		return nil
	})
	cmd.SetHelpFunc(func(_ *cobra.Command, _ []string) {
		helpFunc()
	})
}

func (r *backupRunner) NewServiceConfig(ctx context.Context, shared *subcmd.SharedFlags) (subcmd.ServiceConfig, error) {
	app := shared.App.GetApp()
	if app != nil && app.ConfigFilePath != "" {
		cfg, err := config.DecodeBackupServiceConfig(ctx, app.ConfigFilePath)
		if err != nil {
			return nil, fmt.Errorf("failed to load config file %s: %w", app.ConfigFilePath, err)
		}

		return cfg, nil
	}

	return config.NewBackupServiceConfig(
		shared.App.GetApp(),
		shared.Aerospike.NewAerospikeConfig(),
		shared.ClientPolicy.GetClientPolicy(),
		r.flagsBackup.GetBackup(),
		shared.Compression.GetCompression(),
		shared.Encryption.GetEncryption(),
		shared.SecretAgent.GetSecretAgent(),
		shared.Aws.GetAwsS3(),
		shared.Gcp.GetGcpStorage(),
		shared.Azure.GetAzureBlob(),
		r.flagsLocal.GetLocal(),
	), nil
}

func (r *backupRunner) RunService(ctx context.Context, cfg subcmd.ServiceConfig, logger *slog.Logger) error {
	backupCfg, ok := cfg.(*config.BackupServiceConfig)
	if !ok {
		return fmt.Errorf("unexpected service config type %T", cfg)
	}

	svc, err := backup.NewService(ctx, backupCfg, logger)

	switch {
	case errors.Is(err, models.ErrArtifactsRemoved):
		// --remove-artifacts was requested: the target was cleaned during
		// initialization, and there is nothing to run.
		logger.Info("backup artifacts removed")

		return nil
	case err != nil:
		return fmt.Errorf("backup initialization failed: %w", err)
	}

	defer svc.Close()

	if err = svc.Run(ctx); err != nil {
		return fmt.Errorf("backup failed: %w", err)
	}

	return nil
}

func newBackupHelpFunction(
	appFlagSet,
	aerospikeFlagSet,
	clientPolicyFlagSet,
	commonFlagSet,
	backupFlagSet,
	compressionFlagSet,
	encryptionFlagSet,
	secretAgentFlagSet,
	awsFlagSet,
	gcpFlagSet,
	azureFlagSet,
	localFlagSet *pflag.FlagSet,
) func() {
	return func() {
		fmt.Println(textWelcomeMessageBackup)
		fmt.Println(strings.Repeat("-", len(textWelcomeMessageBackup)))
		fmt.Println(flags.SectionTextUsageBackup)

		// Print section: App Flags
		fmt.Println(flags.SectionTextGeneral)
		appFlagSet.PrintDefaults()

		// Print section: Common Flags
		fmt.Println(flags.SectionTextAerospike)
		aerospikeFlagSet.PrintDefaults()
		clientPolicyFlagSet.PrintDefaults()

		// Print section: Backup Flags
		fmt.Println(flags.SectionTextBackup)
		commonFlagSet.PrintDefaults()
		backupFlagSet.PrintDefaults()

		// Print section: Compression Flags
		fmt.Println(flags.SectionTextCompression)
		compressionFlagSet.PrintDefaults()

		// Print section: Encryption Flags
		fmt.Println(flags.SectionTextEncryption)
		encryptionFlagSet.PrintDefaults()

		// Print section: Secret Agent Flags
		fmt.Println(flags.SecretAgentSection{
			Command: UseBackup,
			Listed:  []*pflag.FlagSet{aerospikeFlagSet, encryptionFlagSet},
			Storage: []*pflag.FlagSet{awsFlagSet, gcpFlagSet, azureFlagSet},
		}.Text())
		secretAgentFlagSet.PrintDefaults()

		// Print section: Local Flags
		fmt.Println(flags.SectionTextLocal)
		localFlagSet.PrintDefaults()

		// Print section: AWS Flags
		fmt.Println(flags.WithSecretFlags(flags.SectionTextAWS, awsFlagSet))
		awsFlagSet.PrintDefaults()

		// Print section: GCP Flags
		fmt.Println(flags.WithSecretFlags(flags.SectionTextGCP, gcpFlagSet))
		gcpFlagSet.PrintDefaults()

		// Print section: Azure Flags
		fmt.Println(flags.WithSecretFlags(flags.SectionTextAzure, azureFlagSet))
		azureFlagSet.PrintDefaults()
	}
}
