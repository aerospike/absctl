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
	"time"

	"github.com/aerospike/absctl/internal/logging"
	"github.com/aerospike/absctl/internal/models"
	"github.com/aerospike/backup-go"
	"github.com/aerospike/backup-go/errclass"
	"github.com/aerospike/backup-go/pkg/asinfo"
	infomodels "github.com/aerospike/backup-go/pkg/asinfo/models"
	servermodels "github.com/aerospike/backup-go/pkg/server/lister/models"
)

const (
	// midBackupGapConfirmations bounds the wait vanishedJobConfirmations bounds, for a
	// job that stopped reporting before it reached its last stages. Such a gap cannot be a completion, so the job
	// is given a much longer benefit of the doubt before the watch gives up on it.
	midBackupGapConfirmations = 40

	// msgBackupProgress is the message every progress line of a backup is logged under.
	msgBackupProgress = "backup progress"

	// msgMissingRecords warns that a completed backup is missing the records the job
	// failed to read.
	msgMissingRecords = "backup completed without records the server failed to read"
)

var (
	// errBackupNotFound is returned when the cluster does not report the requested job
	// at all: the id names no backup the cluster is working on, and none whose state it
	// still holds.
	errBackupNotFound = errors.New("no backup found")

	// errEmptyBackupStatus stands for a status lookup that came back with neither a
	// status nor a failure. It wraps asinfo.ErrNotFound because an empty answer says
	// exactly as much about the job as one that did not find it, and every caller
	// already knows what to do with a job the cluster does not report.
	errEmptyBackupStatus = fmt.Errorf("empty backup status: %w", asinfo.ErrNotFound)

	// errBackupFailed is returned when the cluster reports a failed backup job.
	errBackupFailed = errors.New("backup failed")

	// errBackupAborted is returned when the cluster reports a backup job that was
	// aborted: the job stopped on request and left no usable backup behind.
	errBackupAborted = errors.New("backup aborted")

	// errBackupStatusLost is returned when the cluster stopped reporting a job before its
	// end was confirmed: by a manifest while following a backup, or by the job state
	// while confirming an abort.
	errBackupStatusLost = errors.New("cluster stopped reporting backup status")
)

// completionStates are the stages a backup job can be in when the cluster drops its
// status because the job is done: the state of a finished job is kept for a while and
// then discarded. A job that stops reporting from one of these stages has completed.
// A job that stops reporting from an earlier stage has not - its status is either
// temporarily unavailable or the job is gone for good - and treating that as a finished
// backup makes the watcher announce a success in the middle of a backup.
var completionStates = map[infomodels.BackupState]bool{
	infomodels.BackupStateStoppingChangeStream: true,
	infomodels.BackupStateFinalDraining:        true,
	infomodels.BackupStateCommitting:           true,
	infomodels.BackupStateComplete:             true,
}

// BackupProgress returns the progress of the currently running backup.
//
// It requires the Progress section of the backup configuration.
func (s *Service) BackupProgress(ctx context.Context) error {
	if s.backupCfg == nil || s.backupCfg.Progress == nil {
		return fmt.Errorf("failed to report backup progress: %w", errCommandConfig)
	}

	client, err := s.newInfoClient(ctx)
	if err != nil {
		return err
	}
	defer client.Close()

	// The storage client is created before the watch loop on purpose: a wrong endpoint
	// or wrong credentials must fail now, not after hours of watching a backup.
	l, err := s.newMetadataLister(ctx, models.NormalizeS3Prefix(s.backupCfg.Progress.Path))
	if err != nil {
		return err
	}

	mode := reportOnce
	if s.backupCfg.Progress.Watch {
		mode = followJob
	}

	return s.reportBackupProgress(ctx, client, l, s.backupCfg.Progress.JobID, mode)
}

// reportBackupProgress polls the cluster for the status of jobID and logs it until the
// backup reaches a terminal state, or once in reportOnce mode. The job is named by the
// caller rather than taken from the configuration, because the job that "backup start"
// follows is the one the cluster just handed it and not one named on the command line.
//
// A job named on the command line that the cluster does not report ends the watch right
// away: the id names no job the cluster holds, and there is nothing to wait for. The job
// "backup start" follows is different - the cluster handed out its id, so it does exist -
// and is given startedJobConfirmations lookups to turn up in the status.
//
// Only a job that was reported at least once can be missing for a reason worth waiting
// out - see jobVanished.
func (s *Service) reportBackupProgress(
	ctx context.Context,
	client backup.ServerBackupInfo,
	l metadataGetter,
	jobID string,
	mode progressMode,
) error {
	printer := newProgressPrinter(s.logger, msgBackupProgress)

	var (
		// sawRunning is set once the watch has read the job before it ended, and
		// lastState is the state it read the job in last, see detectedEnd.
		sawRunning bool
		lastState  infomodels.BackupState
	)

	w := s.newBackupWatch(client, jobID, mode.unseenLookups(),
		func(ctx context.Context, last *infomodels.ResponseBackupState, seen bool, missedSince time.Time) error {
			if !seen {
				return fmt.Errorf("%w: backup-id %s", errBackupNotFound, jobID)
			}

			return s.reportMissingBackup(ctx, l, jobID, last, missedSince)
		})

	w.handle = func(ctx context.Context, status *infomodels.ResponseBackupState) (bool, time.Duration, error) {
		// The clock is read after the lookup so that the estimate is measured against
		// the status just read.
		now := time.Now()
		snap := backupSnapshot(status)

		printer.Print(ctx, snap, now)

		// BackupStateAborting is not terminal: the job is still winding down and keeps
		// reporting until it reaches BackupStateAborted or leaves the cluster status.
		switch status.State {
		case infomodels.BackupStateComplete:
			// A job last read in one of the completionStates was close to its end.
			detected := detectedEnd(now, w.gapSince, sawRunning, completionStates[lastState])
			times := finishedJobTimes(status.StartTime, status.FinishTime, detected)

			// The records the job failed to read are reported after the backup report,
			// which is printed whatever their count.
			return true, 0, errors.Join(
				s.printBackupReport(ctx, l, jobID, times),
				s.reportMissingRecords(jobID, status),
			)
		case infomodels.BackupStateFailed:
			return true, 0, terminalStateError(errBackupFailed, jobID, status.ErrorReason)
		case infomodels.BackupStateAborted:
			return true, 0, terminalStateError(errBackupAborted, jobID, status.ErrorReason)
		}

		sawRunning, lastState = true, status.State

		return mode == reportOnce, nextPoll(snap, now), nil
	}

	w.vanished = func(last *infomodels.ResponseBackupState, misses int) bool {
		return jobVanished(last.State, misses)
	}

	return w.run(ctx)
}

// reportMissingRecords warns about a backup job that completed with records it failed to
// read and returns models.ErrIncomplete for it: the backup is usable, but those records
// are missing from it. It returns nil when status reports no failed read. The manifest
// does not hold the counter, so status is the last one read, which for a job that dropped
// out of the cluster status may be one read before the job completed: the records it
// reports as failed are missing all the same, but more may have failed after it was read.
func (s *Service) reportMissingRecords(jobID string, status *infomodels.ResponseBackupState) error {
	if status.RecsReadFailed == 0 {
		return nil
	}

	s.logger.Warn(msgMissingRecords,
		slog.String("backup-id", jobID),
		slog.Uint64("records-read-failed", status.RecsReadFailed))

	return fmt.Errorf("%w: backup-id %s", models.ErrIncomplete, jobID)
}

// newBackupWatch returns the watch of the backup job jobID, with everything but what
// the caller does with the status filled in. unseenLookups is how many lookups the job
// is given to turn up in the status, and missing decides how the watch ends once the
// job is accepted as missing, see jobWatch.
func (s *Service) newBackupWatch(
	client backup.ServerBackupInfo,
	jobID string,
	unseenLookups int,
	missing func(ctx context.Context, last *infomodels.ResponseBackupState, seen bool, missedSince time.Time) error,
) *jobWatch[*infomodels.ResponseBackupState] {
	return &jobWatch[*infomodels.ResponseBackupState]{
		logger:        s.logger,
		attrs:         []any{slog.String("backup-id", jobID)},
		gapInterval:   s.vanishedPollInterval,
		unseenLookups: unseenLookups,
		lookup: func(ctx context.Context) (*infomodels.ResponseBackupState, error) {
			return backupStatus(ctx, client, jobID)
		},
		missing: missing,
		describe: func(status *infomodels.ResponseBackupState) string {
			return backupStateLabel(status.State)
		},
	}
}

// terminalStateError names the job that ended in a terminal state, along with the reason
// the cluster gave for it when there was one.
func terminalStateError(err error, jobID, errorReason string) error {
	if errorReason == "" {
		return fmt.Errorf("%w: backup-id %s", err, jobID)
	}

	return fmt.Errorf("%w: backup-id %s, reason %q", err, jobID, errorReason)
}

// jobVanished reports whether a job that was reported before and is missing now has been
// missing long enough to be accepted as gone. It has to be missing several times in a
// row, so that a momentary gap in the cluster status is not mistaken for a terminal
// outcome, and a job that was last seen before it reached its last stages gets the longer
// of the two waits: its status is the only thing that can end the watch.
func jobVanished(lastState infomodels.BackupState, misses int) bool {
	if completionStates[lastState] {
		return misses >= vanishedJobConfirmations
	}

	return misses >= midBackupGapConfirmations
}

// backupStatus reads the status of jobID, and reports an answer that carries no status at
// all as a job the cluster does not report. The status is dereferenced by every caller,
// so the one place that can hand out a nil is here.
func backupStatus(
	ctx context.Context,
	client backup.ServerBackupInfo,
	jobID string,
) (*infomodels.ResponseBackupState, error) {
	status, err := client.GetBackupStatus(ctx, jobID)
	if err != nil {
		return nil, fmt.Errorf("failed to get backup status: %w", err)
	}

	if status == nil {
		return nil, errEmptyBackupStatus
	}

	return status, nil
}

// reportMissingBackup handles a job that was being watched and that the cluster no longer
// reports, once the caller has confirmed that it is really gone. The cluster keeps the
// state of a finished job, but loses it when the job is evicted from its bounded list of
// finished jobs or a node restarts. A job last seen in one of the completionStates got
// through the backup before that, and its manifest is worth waiting for. Anything else
// stopped reporting in the middle of a backup, and only a manifest can turn that into a
// completion.
//
// The job left the status before the cluster reported its finish time. A job last seen
// in one of the completionStates was close to its end, so its duration is measured up to
// missedSince, when the first lookup that missed it started, see finishedJobTimes. The
// watch read it running then: a job in a terminal state ends the watch before it can go
// missing. A job last seen mid-backup may have run on through the whole gap, which takes
// minutes, so its duration is not known.
func (s *Service) reportMissingBackup(
	ctx context.Context,
	l metadataGetter,
	jobID string,
	last *infomodels.ResponseBackupState,
	missedSince time.Time,
) error {
	if completionStates[last.State] {
		// A job gone from the status has no finish time the cluster could report.
		var reported time.Time

		times := finishedJobTimes(last.StartTime, reported, missedSince)

		return errors.Join(
			s.printBackupReport(ctx, l, jobID, times),
			s.reportMissingRecords(jobID, last),
		)
	}

	// The watch may have been between polls while the job ran through its last stages,
	// in which case the backup is done and the manifest is already in place. A missing
	// manifest means the backup did not finish, and reporting it as complete would hide
	// a job that died, was aborted, or fell out of the cluster status for good. Any
	// other failure is about the storage and is reported as itself.
	md, err := s.fetchMetadata(ctx, l, jobID, false)

	switch {
	case err == nil:
		s.reportBackup(md, logging.JobTimes{Start: last.StartTime})

		return s.reportMissingRecords(jobID, last)
	case errors.Is(err, errclass.ErrNotFound):
		return fmt.Errorf("%w: backup-id %s, last reported state %q",
			errBackupStatusLost, jobID, backupStateLabel(last.State))
	default:
		return err
	}
}

// printBackupReport reads the manifest of a finished backup and prints the report of the
// backup. The manifest is waited for: every caller has seen the job reach its end, and the
// server uploads the manifest shortly after that. times are when the job ran, see
// finishedJobTimes.
func (s *Service) printBackupReport(
	ctx context.Context,
	l metadataGetter,
	jobID string,
	times logging.JobTimes,
) error {
	md, err := s.fetchMetadata(ctx, l, jobID, true)
	if err != nil {
		return err
	}

	s.reportBackup(md, times)

	return nil
}

// reportBackup prints the report of a finished backup described by its manifest.
func (s *Service) reportBackup(md *servermodels.Metadata, times logging.JobTimes) {
	logging.ReportServerBackup(&logging.ServerBackupReport{
		Manifest: md,
		Times:    times,
	}, s.backupCfg.App.LogJSON, s.logger)
}

// finishedJobTimes returns when a finished job ran. The finish time is the one the cluster
// reported. The cluster may report none: it drops a finished backup job soon after it
// completes, often before the watch reads its finish time, and a node that has not
// reported its own finish leaves the merged one empty, for a backup and a restore alike.
// The finish time is then detected, when the watch saw the job end, see detectedEnd, and
// is not known when detected is zero. A detected end is late by up to the time between
// the last lookup that saw the job running and detected. It is also off by any skew
// between the clock of the client, detected, and that of the cluster, start, which no
// lookup can measure.
func finishedJobTimes(start, reported, detected time.Time) logging.JobTimes {
	switch {
	case !reported.IsZero():
		return logging.JobTimes{Start: start, Finish: reported}
	case !detected.IsZero():
		return logging.JobTimes{Start: start, Finish: detected, FinishEstimated: true}
	default:
		return logging.JobTimes{Start: start}
	}
}

// detectedEnd returns when the watch saw a job end that it read in a terminal state now,
// or zero when that moment says too little of the real end to measure the duration up
// to. sawRunning tells that the watch read the job running before: a job read terminal
// at the first look may have ended long before the watch began. gapSince is the start of
// the gap the watch read the job after, zero when there was none. Such a job ended in the
// gap: when it was close to its end before the gap, as closeToEnd tells, it ended soon
// after the gap began, and otherwise at any time in it, which takes minutes.
func detectedEnd(now, gapSince time.Time, sawRunning, closeToEnd bool) time.Time {
	switch {
	case !sawRunning:
		return time.Time{}
	case gapSince.IsZero():
		return now
	case closeToEnd:
		return gapSince
	default:
		return time.Time{}
	}
}

// fetchMetadata reads the backup manifest from object storage. Only a missing manifest is
// retried, and only when wait is set: every other failure is permanent, and polling for a
// backup that never existed would just hang the command.
func (s *Service) fetchMetadata(
	ctx context.Context,
	l metadataGetter,
	jobID string,
	wait bool,
) (*servermodels.Metadata, error) {
	if !wait {
		md, err := l.GetMetadata(ctx, jobID)
		if err != nil {
			return nil, fmt.Errorf("failed to get backup metadata: %w", err)
		}

		return &md, nil
	}

	var (
		md      servermodels.Metadata
		permErr error
	)

	retryErr := s.metadataRetryPolicy.Do(ctx, func() error {
		var err error

		md, err = l.GetMetadata(ctx, jobID)

		switch {
		case err == nil:
			return nil
		case errors.Is(err, errclass.ErrNotFound):
			s.logger.Debug("backup metadata is not uploaded yet", slog.String("backup-id", jobID))

			return err
		default:
			permErr = err

			return nil
		}
	})

	switch {
	case permErr != nil:
		return nil, fmt.Errorf("failed to get backup metadata: %w", permErr)
	case retryErr != nil:
		return nil, fmt.Errorf("timed out waiting for backup metadata: %w", retryErr)
	}

	return &md, nil
}

// backupSnapshot describes the progress of a backup job.
func backupSnapshot(status *infomodels.ResponseBackupState) *progressSnapshot {
	return &progressSnapshot{
		attrs: []any{
			slog.String("backup-id", status.JobID),
			slog.String("state", backupStateLabel(status.State)),
		},
		debugAttrs: func() []any {
			return []any{
				slog.String("description", backupStateDescription(status.State)),
				slog.String("server-state", string(status.State)),
			}
		},
		stage:      string(status.State),
		ratio:      completionRatio(status.ProgressPct, status.State == infomodels.BackupStateComplete),
		recsPerSec: status.RecsPerSec,
		startTime:  status.StartTime,
	}
}
