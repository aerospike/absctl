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
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/aerospike/absctl/internal/logging"
	"github.com/aerospike/absctl/internal/models"
	"github.com/aerospike/absctl/internal/storage"
	"github.com/aerospike/backup-go/pkg/server/segvalidator"
	sModels "github.com/aerospike/backup-go/pkg/server/segvalidator/models"
	"github.com/aerospike/backup-go/pkg/server/segvalidator/streamers"
)

const (
	// msgIssuesWritten announces the file the issues found by validation were
	// written to.
	msgIssuesWritten = "validation issues written to file"

	// msgSampled tells that validation checked a random sample of the segments, so its
	// result does not cover the segments outside the sample.
	msgSampled = "validated a sample of the backup segments"
)

// errBackupInvalid is returned when validation found the backup unusable: a segment
// that does not read back, a manifest that does not match the storage, or a commit
// record a restore would refuse to start from.
var errBackupInvalid = errors.New("backup is not valid")

// BackupValidate validates the backup identified by the configured job ID, read from
// under the configured path. The report is printed whatever the outcome, and a backup
// it finds unusable fails the command.
//
// It requires the Validation section of the backup configuration.
func (s *Service) BackupValidate(ctx context.Context) error {
	if s.backupCfg == nil || s.backupCfg.Validation == nil {
		return fmt.Errorf("failed to validate backup: %w", errCommandConfig)
	}

	// The issues file is checked before anything is read from the storage, so that a
	// file that cannot be written fails the command right away rather than at the
	// first issue found, possibly long into the run.
	issues, err := newValidationIssuesFile(s.logger, s.backupCfg.Validation.IssuesFile,
		s.backupCfg.Validation.JobID, time.Now())
	if err != nil {
		return err
	}

	prefix := models.NormalizeS3Prefix(s.backupCfg.Validation.Path)

	// The manifest is read with the bounded manifest timeout, so that an unreachable
	// storage fails the command right away. Validation itself streams whole segments
	// and gets a client without that timeout.
	metaClient, err := s.metadataS3Client(ctx, s.backupCfg.AwsS3)
	if err != nil {
		return err
	}

	if _, err := s.checkBackupExists(ctx, metaClient, s.backupCfg.AwsS3.BucketName, prefix,
		s.backupCfg.Validation.JobID); err != nil {
		return err
	}

	client, err := storage.NewS3Client(ctx, s.backupCfg.AwsS3)
	if err != nil {
		return fmt.Errorf("failed to create s3 client: %w", err)
	}

	// The streamer addresses a backup by a single key, so the path it was written under
	// is part of that key.
	streamer, err := streamers.NewS3(
		client,
		s.backupCfg.AwsS3.BucketName,
		s.backupCfg.Validation.JobID,
		streamers.WithLogger(s.logger),
		streamers.WithPath(prefix),
	)
	if err != nil {
		return fmt.Errorf("failed to create s3 streamer: %w", err)
	}

	return s.validateBackup(ctx, streamer, issues)
}

// validateBackup runs the validation of the backup streamer covers, writing the
// issues it finds to issues, and prints the report. The progress of the run is
// logged while it goes on.
func (s *Service) validateBackup(ctx context.Context, streamer segvalidator.Streamer, issues *issuesFile) error {
	v, err := segvalidator.NewSegValidator(
		streamer,
		issues,
		segvalidator.WithLogger(s.logger),
		segvalidator.WithParseSegments(s.backupCfg.Validation.ParseSegments),
	)
	if err != nil {
		return fmt.Errorf("failed to create seg validator: %w", err)
	}

	progressCtx, stopProgress := context.WithCancel(ctx)

	var wg sync.WaitGroup

	wg.Go(func() {
		s.reportValidationProgress(progressCtx, v, s.backupCfg.Validation.JobID, time.Now())
	})

	report, err := v.Validate(ctx, s.backupCfg.Validation.SampleSize)

	stopProgress()
	wg.Wait()

	return s.finishValidation(report, err, issues)
}

// finishValidation closes the issues file of a run that is over, whether it ended
// with report or stopped with runErr, prints the report of a run that ended, tells
// whether the run checked only a sample of the segments, and points at the issues file
// once everything else is said.
func (s *Service) finishValidation(report *sModels.ValidationReport, runErr error, issues *issuesFile) error {
	// The validator does not close the file. It is closed before the file is named,
	// so that it is never named while it does not hold every issue found.
	issuesPath, closeErr := closeIssues(issues)

	if runErr != nil {
		// Issues found before the run stopped are written all the same.
		s.logIssuesFile(issuesPath, nil)

		return errors.Join(fmt.Errorf("failed to validate: %w", runErr), closeErr)
	}

	logging.PrintServerValidationReport(report, issuesPath, s.backupCfg.App.LogJSON, s.logger)
	s.logSampled(report, s.backupCfg.Validation.SampleSize)
	s.logIssuesFile(issuesPath, report)

	return errors.Join(validationOutcome(report), closeErr)
}

// logSampled tells that a run with a sampleSize other than segvalidator.CheckAll left
// segments of the backup unchecked. A sample at least as big as the backup checks every
// segment, so nothing is said when the run checked as many segments as the backup holds.
func (s *Service) logSampled(report *sModels.ValidationReport, sampleSize int) {
	if sampleSize == segvalidator.CheckAll {
		return
	}

	known := report.TotalSegments != sModels.UnknownTotalSegments
	if known && report.CheckedSegments >= report.TotalSegments {
		return
	}

	attrs := make([]any, 0, 3)
	attrs = append(attrs,
		slog.Int("sample-size", sampleSize),
		slog.Int64("checked-segments", report.CheckedSegments))

	if known {
		attrs = append(attrs, slog.Int64("total-segments", report.TotalSegments))
	}

	s.logger.Info(msgSampled, attrs...)
}

// logIssuesFile points at the issues file, if the run wrote one. report is nil for a
// run that stopped before it ended, which has no count of the issues.
func (s *Service) logIssuesFile(path string, report *sModels.ValidationReport) {
	if path == "" {
		return
	}

	attrs := make([]any, 0, 2)
	if report != nil {
		attrs = append(attrs, slog.Int64("issues", report.Issues))
	}

	s.logger.Info(msgIssuesWritten, append(attrs, slog.String("issues-file", path))...)
}

// validationOutcome turns a validation report into the result of the command: nil for
// a backup the run found nothing wrong with, errBackupInvalid otherwise.
func validationOutcome(report *sModels.ValidationReport) error {
	if report.Failed() {
		return fmt.Errorf("%w: %s", errBackupInvalid, report.BackupID)
	}

	return nil
}
