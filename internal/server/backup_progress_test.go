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
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aerospike/absctl/internal/logging"
	"github.com/aerospike/absctl/internal/models"
	"github.com/aerospike/backup-go/pkg/asinfo"
	infomodels "github.com/aerospike/backup-go/pkg/asinfo/models"
	"github.com/aerospike/backup-go/pkg/server/lister"
	servermodels "github.com/aerospike/backup-go/pkg/server/lister/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// testRecsReadFailed is the number of records a complete job failed to read,
	// testRecsReadFailedMsg how the error of the command names the backup, and
	// testMissingRecordsWarn the start of the warning about them.
	testRecsReadFailed     = 5
	testRecsReadFailedMsg  = "backup-id " + testJobID
	testMissingRecordsWarn = `level=WARN msg="` + msgMissingRecords + `"`
)

// testRecsReadFailedLog is how the warning about the records a job failed to read names
// the backup and counts them.
var testRecsReadFailedLog = fmt.Sprintf("backup-id=%s records-read-failed=%d", testJobID, testRecsReadFailed)

// fakeMetadataGetter answers "not found" a given number of times before it either
// returns the manifest or fails permanently.
type fakeMetadataGetter struct {
	notFound int
	md       servermodels.Metadata
	err      error
	calls    int
}

func (f *fakeMetadataGetter) GetMetadata(_ context.Context, _ string) (servermodels.Metadata, error) {
	f.calls++

	if f.calls <= f.notFound {
		return servermodels.Metadata{}, lister.ErrMetadataNotFound
	}

	if f.err != nil {
		return servermodels.Metadata{}, f.err
	}

	return f.md, nil
}

func TestServiceReportBackupProgress(t *testing.T) {
	t.Parallel()

	const (
		// logReportLine marks the report line, which every path that announces a
		// finished backup has to log with logJobBackupID among its attributes.
		logReportLine = `msg="` + logBackupReport + `"`
	)

	md := servermodels.Metadata{BackupID: testJobID, Namespace: testNamespace}

	// midBackup is a job seen in the middle of the backup, and logStartTime how the report
	// gives its start, in the millisecond form slog writes times in.
	midBackup := testStatus(infomodels.BackupStateIncrScanActive, 95)
	logStartTime := "start-time=" + midBackup.StartTime.Format("2006-01-02T15:04:05.000Z07:00")

	// completeWithFailedReads is a complete job that could not read some records, and
	// drainingWithFailedReads and scanningWithFailedReads ones that had failed to read
	// some before they vanished.
	completeWithFailedReads := testFinishedStatus(infomodels.BackupStateComplete, 100)
	completeWithFailedReads.RecsReadFailed = testRecsReadFailed
	drainingWithFailedReads := testStatus(infomodels.BackupStateFinalDraining, 97)
	drainingWithFailedReads.RecsReadFailed = testRecsReadFailed
	scanningWithFailedReads := testStatus(infomodels.BackupStateBaseScanActive, 3)
	scanningWithFailedReads.RecsReadFailed = testRecsReadFailed
	// completeWithOneFailedRead is a complete job that could not read a single record.
	completeWithOneFailedRead := testFinishedStatus(infomodels.BackupStateComplete, 100)
	completeWithOneFailedRead.RecsReadFailed = 1

	tests := []struct {
		name     string
		mode     progressMode
		answers  []statusAnswer
		metadata *fakeMetadataGetter
		wantErr  error
		// wantAlsoErr is another error the result must hold next to wantErr.
		wantAlsoErr error
		wantErrMsg  string
		// wantIncomplete tells that the error is models.ErrIncomplete alone, which the
		// process exits with a code of its own for.
		wantIncomplete bool
		wantCalls      int
		wantLogs       []string
		notWantLogs    []string
	}{
		{
			// The cluster reports both ends of a finished job, so the report can say
			// exactly how long the backup took.
			name:      "reports a completed backup with the time it took",
			mode:      followJob,
			answers:   []statusAnswer{{status: testFinishedStatus(infomodels.BackupStateComplete, 100)}},
			wantCalls: 1,
			wantLogs:  []string{logBackupReport, logDuration},
		},
		{
			// A job read for the first time when it is already complete may have ended
			// long before the watch began, so the time the watch read it is no estimate
			// of when it finished.
			name:        "reports no duration for a job first seen complete without a finish time",
			mode:        followJob,
			answers:     []statusAnswer{{status: testStatus(infomodels.BackupStateComplete, 100)}},
			wantCalls:   1,
			wantLogs:    []string{logBackupReport},
			notWantLogs: []string{logDurationKey},
		},
		{
			// A job seen running and then complete ended between the two lookups, so the
			// lookup that read it complete is close enough to estimate the duration, see
			// TestServiceBackupDurationEstimate for its value.
			name: "estimates the duration of a job seen running and then complete without a finish time",
			mode: followJob,
			answers: []statusAnswer{
				{status: testStatus(infomodels.BackupStateFinalDraining, 97)},
				{status: testStatus(infomodels.BackupStateComplete, 100)},
			},
			wantCalls: 2,
			wantLogs:  []string{logBackupReport, logDurationKey},
		},
		{
			// The cluster drops the job state right after finishing the backup. The job
			// was last seen draining, so this is a completion and not a missing backup.
			name: "treats a job vanished while draining as a completed backup",
			mode: followJob,
			answers: []statusAnswer{
				{status: testStatus(infomodels.BackupStateFinalDraining, 97)},
				{err: asinfo.ErrNotFound},
				{err: asinfo.ErrNotFound},
				{err: asinfo.ErrNotFound},
				{err: asinfo.ErrNotFound},
				{err: asinfo.ErrNotFound},
			},
			wantCalls: 6,
			wantLogs:  []string{logBackupReport, logDurationKey},
		},
		{
			// The status of a running job can be unavailable for a moment. Reporting
			// that gap as a completed backup is the bug this case guards against.
			name: "keeps watching after a transient status gap",
			mode: followJob,
			answers: []statusAnswer{
				{status: testStatus(infomodels.BackupStateBaseScanActive, 3)},
				{err: asinfo.ErrNotFound},
				{status: testStatus(infomodels.BackupStateBaseScanActive, 47)},
				{status: testStatus(infomodels.BackupStateComplete, 100)},
			},
			wantCalls: 4,
			wantLogs:  []string{logBackupReport},
		},
		{
			// A scan that stops reporting for longer than the confirmations of a
			// finished job still has to be waited for: it is nowhere near the stages a
			// backup can complete from, so the watch keeps the job until it comes back.
			name: "keeps watching a scan that stops reporting for a long time",
			mode: followJob,
			answers: append(
				append(
					[]statusAnswer{{status: testStatus(infomodels.BackupStateBaseScanActive, 4)}},
					repeatNotFound(vanishedJobConfirmations*3)...,
				),
				statusAnswer{status: testStatus(infomodels.BackupStateIncrScanActive, 95)},
				statusAnswer{status: testStatus(infomodels.BackupStateComplete, 100)},
			),
			wantCalls: vanishedJobConfirmations*3 + 3,
			wantLogs:  []string{logBackupReport},
		},
		{
			// The watch can be between polls while the job runs through its last stages.
			// The manifest proves the backup finished even though the last state seen
			// was not one a backup completes from. The job may have run on through the
			// whole gap, so its duration is not known.
			name: "reports a backup that finished between polls",
			mode: followJob,
			answers: append(
				[]statusAnswer{{status: midBackup}},
				repeatNotFound(midBackupGapConfirmations)...,
			),
			wantCalls: midBackupGapConfirmations + 1,
			// The start the cluster reported is known all the same.
			wantLogs:    []string{logBackupReport, logStartTime},
			notWantLogs: []string{logDurationKey},
		},
		{
			// A job that stopped reporting in the middle of a backup and left no
			// manifest behind did not complete, and must not be announced as complete.
			name: "fails when a job vanished mid-backup left no manifest",
			mode: followJob,
			answers: append(
				[]statusAnswer{{status: testStatus(infomodels.BackupStateBaseScanActive, 3)}},
				repeatNotFound(midBackupGapConfirmations)...,
			),
			metadata:    &fakeMetadataGetter{notFound: 10},
			wantErr:     errBackupStatusLost,
			wantCalls:   midBackupGapConfirmations + 1,
			notWantLogs: []string{logBackupReport},
		},
		{
			// A job the cluster does not report has no status to wait for: the lookup
			// itself already gives a job that is about to appear a few seconds of grace,
			// so the first answer is final. Polling it instead left the command silent
			// for half a minute before it said the same thing.
			name:        "fails right away when the cluster does not report the job",
			mode:        followJob,
			answers:     repeatNotFound(1),
			wantErr:     errBackupNotFound,
			wantErrMsg:  testJobID,
			wantCalls:   1,
			notWantLogs: []string{logBackupReport},
		},
		{
			name:        "fails right away when the cluster does not report the job and watching is disabled",
			mode:        reportOnce,
			answers:     repeatNotFound(1),
			wantErr:     errBackupNotFound,
			wantCalls:   1,
			notWantLogs: []string{logBackupReport},
		},
		{
			// The job "backup start" follows exists: the cluster answered with its id.
			// Failing the command because the status does not list it in the first
			// moment would report a backup that is running as one that was never there.
			name: "waits for a just-started job to turn up in the status",
			mode: followStartedJob,
			answers: append(
				repeatNotFound(startedJobConfirmations-1),
				statusAnswer{status: testStatus(infomodels.BackupStateBaseScanActive, 7)},
				statusAnswer{status: testStatus(infomodels.BackupStateComplete, 100)},
			),
			wantCalls: startedJobConfirmations + 1,
			wantLogs:  []string{logBackupReport},
		},
		{
			// The grace is bounded: a job that never turns up ends the command rather
			// than leaving it watching a job the cluster will not report.
			name:        "fails when a just-started job never turns up",
			mode:        followStartedJob,
			answers:     repeatNotFound(startedJobConfirmations),
			wantErr:     errBackupNotFound,
			wantErrMsg:  testJobID,
			wantCalls:   startedJobConfirmations,
			notWantLogs: []string{logBackupReport},
		},
		{
			// A status the cluster answers with neither a state nor an error says as
			// little about the job as one that was not found.
			name:      "fails right away on a status without a state or an error",
			mode:      followJob,
			answers:   []statusAnswer{{}},
			wantErr:   errBackupNotFound,
			wantCalls: 1,
		},
		{
			// A manifest that cannot be read for a reason other than being absent is a
			// storage failure, and must not be reported as a job that stopped reporting.
			name: "propagates a storage failure for a job vanished mid-backup",
			mode: followJob,
			answers: append(
				[]statusAnswer{{status: testStatus(infomodels.BackupStateBaseScanActive, 3)}},
				repeatNotFound(midBackupGapConfirmations)...,
			),
			metadata:    &fakeMetadataGetter{err: errBoom},
			wantErr:     errBoom,
			wantCalls:   midBackupGapConfirmations + 1,
			notWantLogs: []string{logBackupReport},
		},
		{
			// COMMITTING is the last stage before COMPLETE, so a job that stops
			// reporting from it has finished just as much as one that was draining.
			name: "treats a job vanished while committing as a completed backup",
			mode: followJob,
			answers: append(
				[]statusAnswer{{status: testStatus(infomodels.BackupStateCommitting, 99)}},
				repeatNotFound(vanishedJobConfirmations)...,
			),
			wantCalls: vanishedJobConfirmations + 1,
			wantLogs:  []string{logBackupReport},
		},
		{
			// The backup is usable, so its report is printed, but the records the job
			// could not read are missing from it: the command must not end as a success.
			name:           "fails as incomplete on a complete backup that failed to read records",
			mode:           followJob,
			answers:        []statusAnswer{{status: completeWithFailedReads}},
			wantErr:        models.ErrIncomplete,
			wantErrMsg:     testRecsReadFailedMsg,
			wantIncomplete: true,
			wantCalls:      1,
			wantLogs:       []string{logBackupReport, testMissingRecordsWarn, testRecsReadFailedLog},
		},
		{
			// A single record the job failed to read is missing from the backup all the same.
			name:           "fails as incomplete on a complete backup that failed to read one record",
			mode:           followJob,
			answers:        []statusAnswer{{status: completeWithOneFailedRead}},
			wantErr:        models.ErrIncomplete,
			wantIncomplete: true,
			wantCalls:      1,
			wantLogs:       []string{logBackupReport, testMissingRecordsWarn, "records-read-failed=1"},
		},
		{
			name:           "fails as incomplete on a started backup that failed to read records",
			mode:           followStartedJob,
			answers:        []statusAnswer{{status: completeWithFailedReads}},
			wantErr:        models.ErrIncomplete,
			wantErrMsg:     testRecsReadFailedMsg,
			wantIncomplete: true,
			wantCalls:      1,
			wantLogs:       []string{logBackupReport, testMissingRecordsWarn, testRecsReadFailedLog},
		},
		{
			name:           "fails as incomplete when a single report finds failed reads",
			mode:           reportOnce,
			answers:        []statusAnswer{{status: completeWithFailedReads}},
			wantErr:        models.ErrIncomplete,
			wantErrMsg:     testRecsReadFailedMsg,
			wantIncomplete: true,
			wantCalls:      1,
			wantLogs:       []string{logBackupReport, testMissingRecordsWarn, testRecsReadFailedLog},
		},
		{
			// A report that cannot be printed is a failure of its own, which the missing
			// records must not hide.
			name:        "keeps a report failure of a complete backup that failed to read records",
			mode:        followJob,
			answers:     []statusAnswer{{status: completeWithFailedReads}},
			metadata:    &fakeMetadataGetter{err: errBoom},
			wantErr:     errBoom,
			wantAlsoErr: models.ErrIncomplete,
			wantCalls:   1,
			wantLogs:    []string{testMissingRecordsWarn, testRecsReadFailedLog},
		},
		{
			// The manifest holds no count, so the last status read is the only evidence of
			// the failed reads. The counter only grows, so it proves records are missing.
			name: "fails as incomplete on a job vanished on completion that failed to read records",
			mode: followJob,
			answers: append(
				[]statusAnswer{{status: drainingWithFailedReads}},
				repeatNotFound(vanishedJobConfirmations)...,
			),
			wantErr:        models.ErrIncomplete,
			wantErrMsg:     testRecsReadFailedMsg,
			wantIncomplete: true,
			wantCalls:      vanishedJobConfirmations + 1,
			wantLogs:       []string{logBackupReport, testMissingRecordsWarn, testRecsReadFailedLog},
		},
		{
			name: "fails as incomplete on a job vanished mid-backup that failed to read records",
			mode: followJob,
			answers: append(
				[]statusAnswer{{status: scanningWithFailedReads}},
				repeatNotFound(midBackupGapConfirmations)...,
			),
			wantErr:        models.ErrIncomplete,
			wantErrMsg:     testRecsReadFailedMsg,
			wantIncomplete: true,
			wantCalls:      midBackupGapConfirmations + 1,
			wantLogs:       []string{logBackupReport, testMissingRecordsWarn, testRecsReadFailedLog},
		},
		{
			name:      "fails on a failed backup",
			mode:      followJob,
			answers:   []statusAnswer{{status: testStatus(infomodels.BackupStateFailed, 42)}},
			wantErr:   errBackupFailed,
			wantCalls: 1,
		},
		{
			// The reason is the only thing that says why the job died, so it belongs in
			// the error rather than in a log line the caller may never see.
			name:       "names the reason the cluster gave for a failure",
			mode:       followJob,
			answers:    []statusAnswer{{status: testFailedStatus(infomodels.BackupStateFailed)}},
			wantErr:    errBackupFailed,
			wantErrMsg: testErrorReason,
			wantCalls:  1,
		},
		{
			// An aborted job stopped on request and left no usable backup behind, so it
			// must not be reported as a completion.
			name:        "fails on an aborted backup",
			mode:        followJob,
			answers:     []statusAnswer{{status: testFinishedStatus(infomodels.BackupStateAborted, 42)}},
			wantErr:     errBackupAborted,
			wantCalls:   1,
			notWantLogs: []string{logBackupReport},
		},
		{
			// ABORTING is not terminal: the job is still winding down, and the watch has
			// to stay on it until it reports the abort.
			name: "keeps watching a job that is still aborting",
			mode: followJob,
			answers: []statusAnswer{
				{status: testStatus(infomodels.BackupStateAborting, 42)},
				{status: testFinishedStatus(infomodels.BackupStateAborted, 42)},
			},
			wantErr:   errBackupAborted,
			wantCalls: 2,
		},
		{
			name:      "propagates an unexpected status error",
			mode:      followJob,
			answers:   []statusAnswer{{err: errBoom}},
			wantErr:   errBoom,
			wantCalls: 1,
		},
		{
			name:        "prints once when watching is disabled",
			mode:        reportOnce,
			answers:     []statusAnswer{{status: testStatus(infomodels.BackupStateBaseScanActive, 5)}},
			wantCalls:   1,
			wantLogs:    []string{msgBackupProgress},
			notWantLogs: []string{logBackupReport},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc, buf := newTestService(t)
			status := &fakeInfoClient{answers: tt.answers}

			metadata := tt.metadata
			if metadata == nil {
				metadata = &fakeMetadataGetter{md: md}
			}

			err := svc.reportBackupProgress(t.Context(), status, metadata, testJobID, tt.mode)

			if tt.wantErr == nil && tt.wantErrMsg == "" {
				require.NoError(t, err)
			}

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			}

			if tt.wantAlsoErr != nil {
				require.ErrorIs(t, err, tt.wantAlsoErr)
			}

			if tt.wantErrMsg != "" {
				require.ErrorContains(t, err, tt.wantErrMsg)
			}

			assert.Equal(t, tt.wantIncomplete, models.IsIncomplete(err))

			assert.Equal(t, tt.wantCalls, status.calls)

			for _, want := range tt.wantLogs {
				assert.Contains(t, buf.String(), want)
			}

			for _, notWant := range tt.notWantLogs {
				assert.NotContains(t, buf.String(), notWant)
			}

			// The records the job failed to read are reported after the backup report.
			report := strings.Index(buf.String(), logBackupReport)
			warning := strings.Index(buf.String(), testMissingRecordsWarn)

			if report >= 0 && warning >= 0 {
				assert.Less(t, report, warning)
			}

			for line := range strings.Lines(buf.String()) {
				if strings.Contains(line, logReportLine) {
					assert.Contains(t, line, logJobBackupID)
				}
			}
		})
	}
}

// TestServiceJobVanished pins down what a job disappearing from the cluster status means
// for every stage of the backup lifecycle: only the last stages may be read as a finished
// backup, and every earlier one has to be waited out.
//
// Every case describes a job that was reported at least once, which is the only kind
// jobVanished is asked about: a job the cluster has never reported ends the watch without
// any confirmation, and is covered by TestServiceReportBackupProgress.
func TestServiceJobVanished(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		lastState    infomodels.BackupState
		wantAfter    int
		wantNotAfter int
	}{
		{
			name:         "init",
			lastState:    infomodels.BackupStateInit,
			wantAfter:    midBackupGapConfirmations,
			wantNotAfter: midBackupGapConfirmations - 1,
		},
		{
			name:         "base scan active",
			lastState:    infomodels.BackupStateBaseScanActive,
			wantAfter:    midBackupGapConfirmations,
			wantNotAfter: midBackupGapConfirmations - 1,
		},
		{
			name:         "base scan done",
			lastState:    infomodels.BackupStateBaseScanDone,
			wantAfter:    midBackupGapConfirmations,
			wantNotAfter: midBackupGapConfirmations - 1,
		},
		{
			name:         "incremental scan active",
			lastState:    infomodels.BackupStateIncrScanActive,
			wantAfter:    midBackupGapConfirmations,
			wantNotAfter: midBackupGapConfirmations - 1,
		},
		{
			name:         "unknown state",
			lastState:    infomodels.BackupStateUnknown,
			wantAfter:    midBackupGapConfirmations,
			wantNotAfter: midBackupGapConfirmations - 1,
		},
		{
			name:         "stopping change stream",
			lastState:    infomodels.BackupStateStoppingChangeStream,
			wantAfter:    vanishedJobConfirmations,
			wantNotAfter: vanishedJobConfirmations - 1,
		},
		{
			name:         "final draining",
			lastState:    infomodels.BackupStateFinalDraining,
			wantAfter:    vanishedJobConfirmations,
			wantNotAfter: vanishedJobConfirmations - 1,
		},
		{
			name:         "committing",
			lastState:    infomodels.BackupStateCommitting,
			wantAfter:    vanishedJobConfirmations,
			wantNotAfter: vanishedJobConfirmations - 1,
		},
		{
			name:         "complete",
			lastState:    infomodels.BackupStateComplete,
			wantAfter:    vanishedJobConfirmations,
			wantNotAfter: vanishedJobConfirmations - 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.False(t, jobVanished(tt.lastState, tt.wantNotAfter),
				"the job must still be waited for after %d misses", tt.wantNotAfter)

			assert.True(t, jobVanished(tt.lastState, tt.wantAfter),
				"the job must be given up after %d misses", tt.wantAfter)
		})
	}
}

// TestServiceReportBackupProgressSkipsMetadataForMissingJob makes sure a job the cluster
// does not report is answered from the cluster alone. Reading a manifest for it turned
// "no such backup" into whatever the storage had to say about a backup that was never
// there - an unreadable bucket answered a question about a job id with a credentials
// failure.
func TestServiceReportBackupProgressSkipsMetadataForMissingJob(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		mode progressMode
	}{
		{
			name: "watching",
			mode: followJob,
		},
		{
			name: "reporting once",
			mode: reportOnce,
		},
		{
			// A just-started job is waited for, but once the wait runs out it is still
			// the cluster that answers, not the storage.
			name: "following a just-started job",
			mode: followStartedJob,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc, _ := newTestService(t)
			client := &fakeInfoClient{answers: repeatNotFound(1)}
			// A getter that fails on any call, so that reading the manifest at all
			// would be reported instead of the missing job.
			metadata := &fakeMetadataGetter{err: errBoom}

			err := svc.reportBackupProgress(t.Context(), client, metadata, testJobID, tt.mode)

			require.ErrorIs(t, err, errBackupNotFound)
			require.NotErrorIs(t, err, errBoom)
			assert.Equal(t, 0, metadata.calls, "the manifest of a missing job must not be read")
		})
	}
}

func TestServiceFetchMetadata(t *testing.T) {
	t.Parallel()

	md := servermodels.Metadata{BackupID: testJobID, Namespace: testNamespace}

	tests := []struct {
		name      string
		wait      bool
		getter    *fakeMetadataGetter
		wantErr   string
		wantCalls int
	}{
		{
			name:      "returns the manifest right away",
			wait:      true,
			getter:    &fakeMetadataGetter{md: md},
			wantCalls: 1,
		},
		{
			name:      "waits until the manifest is uploaded",
			wait:      true,
			getter:    &fakeMetadataGetter{notFound: 2, md: md},
			wantCalls: 3,
		},
		{
			name:      "gives up after the last attempt",
			wait:      true,
			getter:    &fakeMetadataGetter{notFound: 10, md: md},
			wantErr:   "timed out waiting for backup metadata",
			wantCalls: 3,
		},
		{
			name:      "does not retry a permanent failure",
			wait:      true,
			getter:    &fakeMetadataGetter{err: errBoom},
			wantErr:   "failed to get backup metadata",
			wantCalls: 1,
		},
		{
			name:      "does not wait when the job was never running",
			wait:      false,
			getter:    &fakeMetadataGetter{notFound: 1, md: md},
			wantErr:   "failed to get backup metadata",
			wantCalls: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc, _ := newTestService(t)

			got, err := svc.fetchMetadata(t.Context(), tt.getter, testJobID, tt.wait)

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Nil(t, got)
			} else {
				require.NoError(t, err)
				assert.Equal(t, &md, got)
			}

			assert.Equal(t, tt.wantCalls, tt.getter.calls)
		})
	}
}

// TestProgressPrinterPrint pins down the progress line itself. It carries the same
// fields as the client side backup progress - completion, estimate and speed - so that a
// server side backup reads the same way.
func TestProgressPrinterPrint(t *testing.T) {
	t.Parallel()

	now := time.Now()

	tests := []struct {
		name        string
		printer     *progressPrinter
		status      *infomodels.ResponseBackupState
		wantLogs    []string
		notWantLogs []string
	}{
		{
			name: "reports the progress of a running backup",
			status: &infomodels.ResponseBackupState{
				JobID:        testJobID,
				Namespace:    testNamespace,
				State:        infomodels.BackupStateBaseScanActive,
				ProgressPct:  50,
				RecsBackedUp: 1000,
				RecsBase:     1000,
				StartTime:    now.Add(-time.Hour),
			},
			wantLogs: []string{
				msgBackupProgress,
				logJobBackupID,
				"pct=50",
				"rec/s=0",
				"remaining=1h0m0s",
			},
		},
		{
			name: "rounds the percentage to two decimals",
			status: &infomodels.ResponseBackupState{
				JobID:       testJobID,
				State:       infomodels.BackupStateBaseScanActive,
				ProgressPct: 33.33333,
				StartTime:   now.Add(-time.Hour),
			},
			wantLogs: []string{"pct=33.33"},
		},
		{
			// Without a start time there is nothing to project the estimate from, and a
			// made up one is worse than none.
			name: "omits the estimate when the cluster reported no start time",
			status: &infomodels.ResponseBackupState{
				JobID:       testJobID,
				State:       infomodels.BackupStateInit,
				ProgressPct: 0,
			},
			wantLogs:    []string{msgBackupProgress},
			notWantLogs: []string{"remaining="},
		},
		{
			// The merged percentage of a finished job can fall short of 100 when the
			// rows of its nodes report no partitions.
			name: "reports a complete backup at 100 percent",
			status: &infomodels.ResponseBackupState{
				JobID:       testJobID,
				State:       infomodels.BackupStateComplete,
				ProgressPct: 95,
				StartTime:   now.Add(-time.Hour),
			},
			wantLogs:    []string{"pct=100"},
			notWantLogs: []string{"remaining="},
		},
		{
			name: "reports the record rate of the cluster",
			status: &infomodels.ResponseBackupState{
				JobID:        testJobID,
				State:        infomodels.BackupStateBaseScanActive,
				ProgressPct:  50,
				RecsBackedUp: 3000,
				RecsPerSec:   200,
				StartTime:    now.Add(-time.Hour),
			},
			wantLogs: []string{"rec/s=200"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer

			printer := tt.printer
			if printer == nil {
				printer = &progressPrinter{}
			}

			printer.logger = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
			printer.msg = msgBackupProgress

			require.True(t, printer.Print(t.Context(), backupSnapshot(tt.status), now))

			for _, want := range tt.wantLogs {
				assert.Contains(t, buf.String(), want)
			}

			for _, notWant := range tt.notWantLogs {
				assert.NotContains(t, buf.String(), notWant)
			}
		})
	}
}

func TestFinishedJobTimes(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 9, 22, 10, 0, 0, 0, time.UTC)
	reported := start.Add(time.Minute)
	detected := start.Add(2 * time.Minute)

	tests := []struct {
		name         string
		giveReported time.Time
		giveDetected time.Time
		want         logging.JobTimes
	}{
		{
			// The finish time the cluster reported wins over any the watch detected.
			name:         "finish time reported by the cluster",
			giveReported: reported,
			giveDetected: detected,
			want:         logging.JobTimes{Start: start, Finish: reported},
		},
		{
			name:         "finish time detected by the watch",
			giveDetected: detected,
			want:         logging.JobTimes{Start: start, Finish: detected, FinishEstimated: true},
		},
		{
			name: "finish time not known",
			want: logging.JobTimes{Start: start},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := finishedJobTimes(start, tt.giveReported, tt.giveDetected)

			assert.Equal(t, tt.want, got)
		})
	}
}

func TestDetectedEnd(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 9, 22, 10, 10, 0, 0, time.UTC)
	gapSince := now.Add(-4 * time.Minute)

	tests := []struct {
		name           string
		giveGapSince   time.Time
		giveSawRunning bool
		giveCloseToEnd bool
		want           time.Time
	}{
		{
			// The job ended between the lookup that saw it running and this one.
			name:           "read terminal right after running",
			giveSawRunning: true,
			want:           now,
		},
		{
			// A job read terminal at the first look may have ended hours ago.
			name: "never seen running",
		},
		{
			// A job close to its end before the gap ended soon after the gap began.
			name:           "after a gap, close to its end before it",
			giveGapSince:   gapSince,
			giveSawRunning: true,
			giveCloseToEnd: true,
			want:           gapSince,
		},
		{
			// A job in the middle of its work before the gap ended at any time in it.
			name:           "after a gap, mid-work before it",
			giveGapSince:   gapSince,
			giveSawRunning: true,
		},
		{
			name:           "after a gap, never seen running",
			giveGapSince:   gapSince,
			giveCloseToEnd: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := detectedEnd(now, tt.giveGapSince, tt.giveSawRunning, tt.giveCloseToEnd)

			assert.Equal(t, tt.want, got)
		})
	}
}

// TestServiceBackupDurationEstimate pins down which moment the duration of a backup is
// measured up to when the cluster did not report its finish time. The clock is the fake
// one of a synctest bubble, so the moments are exact.
func TestServiceBackupDurationEstimate(t *testing.T) {
	t.Parallel()

	// retryDelay stands for the retries the info client makes before it reports a job
	// as missing, which the estimate must not count.
	const retryDelay = 3 * time.Second

	miss := statusAnswer{err: asinfo.ErrNotFound, delay: retryDelay}
	misses := func(n int) []statusAnswer {
		answers := make([]statusAnswer, n)
		for i := range answers {
			answers[i] = miss
		}

		return answers
	}

	tests := []struct {
		name    string
		answers func() []statusAnswer
		// wantFinishCall is the lookup the duration is measured up to: to its start, or
		// with wantAfterLookup to when it answered. wantNoDuration is for a report that
		// cannot tell how long the backup took.
		wantFinishCall  int
		wantAfterLookup bool
		wantNoDuration  bool
	}{
		{
			// The job was gone by the time the first lookup that missed it started.
			name: "job that left the status",
			answers: func() []statusAnswer {
				return append([]statusAnswer{{status: testStatus(infomodels.BackupStateFinalDraining, 97)}},
					misses(vanishedJobConfirmations)...)
			},
			wantFinishCall: 1,
		},
		{
			// A gap the job came back from says nothing of its end: the misses are
			// counted, and the first one taken, from the last gap only.
			name: "job that left the status after a transient gap",
			answers: func() []statusAnswer {
				draining := statusAnswer{status: testStatus(infomodels.BackupStateFinalDraining, 97)}

				return append([]statusAnswer{draining, miss, draining},
					misses(vanishedJobConfirmations)...)
			},
			wantFinishCall: 3,
		},
		{
			// The job ended before the lookup that read it complete answered, which takes
			// a while here so that its start and its answer are told apart.
			name: "job seen complete without a finish time",
			answers: func() []statusAnswer {
				return []statusAnswer{
					{status: testStatus(infomodels.BackupStateFinalDraining, 97)},
					{status: testStatus(infomodels.BackupStateComplete, 100), delay: retryDelay},
				}
			},
			wantFinishCall:  1,
			wantAfterLookup: true,
		},
		{
			// A job close to its end before a gap, read complete after it, ended soon
			// after the gap began.
			name: "job seen complete after a gap that began near its end",
			answers: func() []statusAnswer {
				return append(
					append([]statusAnswer{{status: testStatus(infomodels.BackupStateFinalDraining, 97)}},
						misses(vanishedJobConfirmations-1)...),
					statusAnswer{status: testStatus(infomodels.BackupStateComplete, 100)})
			},
			wantFinishCall: 1,
		},
		{
			// A job in the middle of its work before a gap, read complete after it, may
			// have ended at any time in the gap, which takes minutes.
			name: "job seen complete after a gap that began mid-backup",
			answers: func() []statusAnswer {
				return append(
					append([]statusAnswer{{status: testStatus(infomodels.BackupStateIncrScanActive, 60)}},
						misses(vanishedJobConfirmations*3)...),
					statusAnswer{status: testStatus(infomodels.BackupStateComplete, 100)})
			},
			wantNoDuration: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				svc, buf := newTestService(t)
				svc.vanishedPollInterval = retryDelay

				answers := tt.answers()
				status := &fakeInfoClient{answers: answers}
				metadata := &fakeMetadataGetter{md: servermodels.Metadata{BackupID: testJobID}}

				require.NoError(t, svc.reportBackupProgress(t.Context(), status, metadata, testJobID, followJob))
				require.Contains(t, buf.String(), logBackupReport)

				if tt.wantNoDuration {
					assert.NotContains(t, buf.String(), logDurationKey)

					return
				}

				require.Greater(t, len(status.callTimes), tt.wantFinishCall)

				finish := status.callTimes[tt.wantFinishCall]
				if tt.wantAfterLookup {
					finish = finish.Add(answers[tt.wantFinishCall].delay)
				}

				want := finish.Sub(answers[0].status.StartTime).Round(time.Second)

				assert.Contains(t, buf.String(), logDurationKey+want.String())
			})
		})
	}
}

// TestServiceReportsAsText pins down that each report is printed as text when its own
// command does not log as JSON, whatever the configuration of the other command says, and
// that the text report marks an estimated duration as approximate.
//
// The test is not parallel: it replaces the writer the text reports go to, which the
// logging package keeps for the whole process.
func TestServiceReportsAsText(t *testing.T) {
	const (
		headerBackup   = "Backup report"
		headerRestore  = "Restore report"
		approxDuration = "~1m0s"
	)

	start := time.Date(2026, 9, 22, 10, 0, 0, 0, time.UTC)
	times := logging.JobTimes{Start: start, Finish: start.Add(testBackupDuration), FinishEstimated: true}

	tests := []struct {
		name string
		// giveBackupJSON and giveRestoreJSON are the --log-json of the two commands,
		// set apart so that a report that reads the other command's is caught.
		giveBackupJSON  bool
		giveRestoreJSON bool
		report          func(svc *Service)
		wantHeader      string
		wantLogMsg      string
	}{
		{
			name:            "backup report",
			giveRestoreJSON: true,
			report: func(svc *Service) {
				svc.reportBackup(&servermodels.Metadata{BackupID: testJobID, Namespace: testNamespace}, times)
			},
			wantHeader: headerBackup,
			wantLogMsg: logBackupReport,
		},
		{
			name:           "restore report",
			giveBackupJSON: true,
			report: func(svc *Service) {
				status := testFuzzyStatus(infomodels.RestoreStateComplete)
				svc.reportRestore(testNamespace, testJobID, status, times, nil)
			},
			wantHeader: headerRestore,
			wantLogMsg: logRestoreReport,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out := &bytes.Buffer{}
			prev := logging.SetOutWriter(out)

			t.Cleanup(func() {
				logging.SetOutWriter(prev)
			})

			svc, buf := newTestService(t)
			svc.backupCfg.App.LogJSON = tt.giveBackupJSON
			svc.restoreCfg.App = &models.App{LogJSON: tt.giveRestoreJSON}

			tt.report(svc)

			assert.Contains(t, out.String(), tt.wantHeader)
			assert.Contains(t, out.String(), approxDuration)
			assert.NotContains(t, buf.String(), tt.wantLogMsg)
		})
	}
}
