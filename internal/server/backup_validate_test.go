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
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aerospike/absctl/internal/models"
	servermodels "github.com/aerospike/backup-go/pkg/server/lister/models"
	"github.com/aerospike/backup-go/pkg/server/segvalidator"
	sModels "github.com/aerospike/backup-go/pkg/server/segvalidator/models"
	"github.com/aerospike/backup-go/pkg/server/segvalidator/streamers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testValidatedBackupID = "519118324"

var errTestRestoreRefused = errors.New("backup was aborted")

func TestValidationOutcome(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		give    *sModels.ValidationReport
		name    string
	}{
		{
			name: "clean backup",
			give: &sModels.ValidationReport{CheckedSegments: 10, ValidSegments: 10},
		},
		{
			// Segments nothing recorded are reported, not counted as failures.
			name: "unrecorded segments alone",
			give: &sModels.ValidationReport{
				CheckedSegments: 10,
				ValidSegments:   10,
				Manifests:       sModels.ManifestReport{Unrecorded: 3},
			},
		},
		{
			name:    "unreadable segment",
			give:    &sModels.ValidationReport{CheckedSegments: 10, ValidSegments: 9, InvalidSegments: 1},
			wantErr: errBackupInvalid,
		},
		{
			name: "manifest problem",
			give: &sModels.ValidationReport{
				CheckedSegments: 10,
				ValidSegments:   10,
				Manifests:       sModels.ManifestReport{Problems: 1},
			},
			wantErr: errBackupInvalid,
		},
		{
			// Every segment reads back and a restore still refuses to start.
			name: "restore would refuse the backup",
			give: &sModels.ValidationReport{
				CheckedSegments: 10,
				ValidSegments:   10,
				Commit:          sModels.CommitReport{Refusal: errTestRestoreRefused},
			},
			wantErr: errBackupInvalid,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.give.BackupID = testValidatedBackupID

			err := validationOutcome(tt.give)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Contains(t, err.Error(), testValidatedBackupID)

				return
			}

			require.NoError(t, err)
		})
	}
}

const (
	// testJSONNamespace is the namespace field of a commit record and a manifest.
	testJSONNamespace = "namespace"
	// testIssuesFileAttr is the log attribute naming the issues file.
	testIssuesFileAttr = "issues-file="
	// testDryRunOKLine and testDryRunBadLine are the report log lines.
	testDryRunOKLine  = "backup dry run passed"
	testDryRunBadLine = "backup dry run failed"
	// testDryRunLine is in every report log line.
	testDryRunLine = "backup dry run"
	// testBadChecksum is what no segment checksums to.
	testBadChecksum = "00000000"
	// testValidateFailed starts the error of a run that stopped.
	testValidateFailed = "failed to validate"
	// testIssuesAttr is the log attribute counting the issues.
	testIssuesAttr = "issues="
	// testSegmentPayload is not a segment a restore can read: only parsing tells.
	testSegmentPayload = "segment payload"
)

// writeLocalBackup lays out a fuzzy backup of testNamespace under root, the way the
// server writes one: a commit record, and one query stream partition of one segment
// recorded by its manifest. checksum is what the manifest records for the segment.
func writeLocalBackup(t *testing.T, root string, body []byte, checksum string) {
	t.Helper()

	backupDir := path.Join(testValidatedBackupID, "ns", testNamespace, string(streamers.QueryStream))
	segment := path.Join(backupDir, "data", "p0", "7-0000000000-000000.seg")

	manifest, err := json.Marshal(map[string]any{
		"backup_id":          testValidatedBackupID,
		testJSONNamespace:    testNamespace,
		"format_version":     1,
		"node_id":            "BB951D8A16DC7A2",
		"checksum_algorithm": "crc32c",
		"partition_id":       0,
		"partition_complete": true,
		"entry_count":        1,
		"segments": []map[string]any{{
			"segment_name": segment,
			"size":         len(body),
			"checksum":     checksum,
			"record_count": 1,
		}},
	})
	require.NoError(t, err)

	commit, err := json.Marshal(map[string]any{
		"status":               streamers.StatusComplete,
		"achieved_consistency": streamers.ConsistencyFuzzy,
		"backup_policy":        "fuzzy",
		testJSONNamespace:      testNamespace,
	})
	require.NoError(t, err)

	files := map[string][]byte{
		path.Join(testValidatedBackupID, "metadata.json"):                 commit,
		path.Join(backupDir, "manifest", "0-7-0000181197010-000000.json"): manifest,
		segment: body,
	}

	for name, data := range files {
		full := filepath.Join(root, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o700))
		require.NoError(t, os.WriteFile(full, data, 0o600))
	}
}

func TestValidateBackup(t *testing.T) {
	t.Parallel()

	segmentBody := []byte(testSegmentPayload)
	goodChecksum := fmt.Sprintf("%08x", crc32.Checksum(segmentBody, crc32.MakeTable(crc32.Castagnoli)))

	tests := []struct {
		wantErr           error
		name              string
		giveChecksum      string
		wantLogged        []string
		giveParseSegments bool
		wantIssues        bool
	}{
		{
			name:         "clean backup leaves no issues file",
			giveChecksum: goodChecksum,
			wantLogged:   []string{testDryRunOKLine, "segments-parsed=false"},
		},
		{
			name:         "issues are written to the issues file",
			giveChecksum: testBadChecksum,
			wantLogged:   []string{testDryRunBadLine},
			wantIssues:   true,
			wantErr:      errBackupInvalid,
		},
		{
			// The segment checksums right, and only parsing it finds it broken.
			name:              "parse segments reaches the validator",
			giveChecksum:      goodChecksum,
			giveParseSegments: true,
			wantLogged:        []string{testDryRunBadLine, "segments-parsed=true"},
			wantIssues:        true,
			wantErr:           errBackupInvalid,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			root := t.TempDir()
			writeLocalBackup(t, root, segmentBody, tt.giveChecksum)

			streamer, err := streamers.NewLocal(root, testValidatedBackupID)
			require.NoError(t, err)

			svc, logs := newTestService(t)
			svc.backupCfg.Validation = &models.ServerBackupValidate{
				JobID:         testValidatedBackupID,
				ParseSegments: tt.giveParseSegments,
			}

			issuesPath := filepath.Join(t.TempDir(), testIssuesFileName)
			issues, err := newValidationIssuesFile(svc.logger, issuesPath, testValidatedBackupID, testIssuesTime)
			require.NoError(t, err)

			err = svc.validateBackup(t.Context(), streamer, issues)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			for _, want := range tt.wantLogged {
				assert.Contains(t, logs.String(), want)
			}

			// The segment was checked, so a clean run passed on its merits.
			assert.Contains(t, logs.String(), "checked-segments=1")

			content, err := os.ReadFile(issuesPath)
			if !tt.wantIssues {
				require.ErrorIs(t, err, os.ErrNotExist)
				assert.NotContains(t, logs.String(), testIssuesFileAttr)
				assert.NotContains(t, logs.String(), msgIssuesWritten)

				return
			}

			require.NoError(t, err)
			assert.Contains(t, string(content), `"kind":"segment"`)
			assert.Contains(t, logs.String(), testIssuesFileAttr+issuesPath)
			assert.Greater(t, strings.Index(logs.String(), msgIssuesWritten),
				strings.Index(logs.String(), testDryRunLine), "the issues file is pointed at after the report")
			assert.Contains(t, logs.String(), "level=INFO msg="+`"`+msgIssuesWritten+`"`)
		})
	}
}

// TestValidateBackupCanceled checks that a run stopped before it ends prints no
// report and says why it stopped.
func TestValidateBackupCanceled(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	writeLocalBackup(t, root, []byte(testSegmentPayload), testBadChecksum)

	streamer, err := streamers.NewLocal(root, testValidatedBackupID)
	require.NoError(t, err)

	svc, logs := newTestService(t)
	svc.backupCfg.Validation = &models.ServerBackupValidate{JobID: testValidatedBackupID}

	issuesPath := filepath.Join(t.TempDir(), testIssuesFileName)
	issues, err := newValidationIssuesFile(svc.logger, issuesPath, testValidatedBackupID, testIssuesTime)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err = svc.validateBackup(ctx, streamer, issues)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, testValidateFailed)
	assert.NotContains(t, logs.String(), testDryRunLine)
}

// TestBackupValidateChecksIssuesFileFirst checks that an issues file that cannot be
// written fails the command before the storage is reached.
func TestBackupValidateChecksIssuesFileFirst(t *testing.T) {
	t.Parallel()

	issuesPath := filepath.Join(t.TempDir(), "missing-dir", testIssuesFileName)

	svc, _ := newTestService(t)
	svc.backupCfg.Validation = &models.ServerBackupValidate{
		JobID:      testValidatedBackupID,
		IssuesFile: issuesPath,
	}

	var storageReached bool

	svc.metadataS3Client = func(context.Context, *models.AwsS3) (s3API, error) {
		storageReached = true

		return nil, errTestRestoreRefused
	}

	err := svc.BackupValidate(t.Context())
	require.ErrorContains(t, err, filepath.Dir(issuesPath))
	assert.False(t, storageReached, "the storage must not be reached before the issues file is checked")
}

// TestBackupValidateRejectsForeignManifest checks that a backup whose manifest names
// another backup, as a copied or edited manifest does, fails the command before its
// segments are read.
func TestBackupValidateRejectsForeignManifest(t *testing.T) {
	t.Parallel()

	manifest, err := json.Marshal(servermodels.Metadata{
		BackupID: testForeignBackupID,
		Status:   servermodels.BackupStatusComplete,
	})
	require.NoError(t, err)

	svc, _ := newTestService(t)
	svc.backupCfg.Validation = &models.ServerBackupValidate{
		JobID:      testRequestBackupID,
		IssuesFile: filepath.Join(t.TempDir(), testIssuesFileName),
	}

	client := &fakeManifestS3{manifest: manifest}
	svc.metadataS3Client = func(context.Context, *models.AwsS3) (s3API, error) {
		return client, nil
	}

	err = svc.BackupValidate(t.Context())
	require.ErrorIs(t, err, errManifestMismatch)
	require.ErrorContains(t, err, manifestMismatchMsg(testRequestBackupID, testForeignBackupID))
	assert.Equal(t, []string{testRequestBackupID + testManifestSuffix}, client.keys)
}

func TestLogIssuesFile(t *testing.T) {
	t.Parallel()

	const issuesPath = "/abs/issues.jsonl"

	tests := []struct {
		name          string
		givePath      string
		giveReport    *sModels.ValidationReport
		wantLogged    []string
		wantNotLogged []string
	}{
		{
			name:          "no file",
			wantNotLogged: []string{msgIssuesWritten},
		},
		{
			name:       "run over",
			givePath:   issuesPath,
			giveReport: &sModels.ValidationReport{Issues: 3},
			wantLogged: []string{
				"level=INFO", msgIssuesWritten, "issues=3", testIssuesFileAttr + issuesPath,
			},
		},
		{
			// A run that stopped has no count of its issues.
			name:          "run stopped",
			givePath:      issuesPath,
			wantLogged:    []string{msgIssuesWritten, testIssuesFileAttr + issuesPath},
			wantNotLogged: []string{testIssuesAttr},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc, logs := newTestService(t)
			svc.logIssuesFile(tt.givePath, tt.giveReport)

			for _, want := range tt.wantLogged {
				assert.Contains(t, logs.String(), want)
			}

			for _, notWant := range tt.wantNotLogged {
				assert.NotContains(t, logs.String(), notWant)
			}
		})
	}
}

// errTestRunStopped stands for what stops a validation run before it ends.
var errTestRunStopped = errors.New("storage stopped serving the backup")

func TestFinishValidation(t *testing.T) {
	t.Parallel()

	failed := &sModels.ValidationReport{
		BackupID:        testValidatedBackupID,
		CheckedSegments: 1,
		InvalidSegments: 1,
		Issues:          1,
	}

	tests := []struct {
		wantErr    error
		giveRunErr error
		giveReport *sModels.ValidationReport
		// giveSampleSize is the sample size of the run, segvalidator.CheckAll when zero.
		giveSampleSize int
		// give writes to the issues file, or breaks it.
		give        func(t *testing.T, f *issuesFile)
		name        string
		wantErrText string
		wantLogged  []string
		wantNot     []string
	}{
		{
			name:       "run ended without issues",
			give:       func(*testing.T, *issuesFile) {},
			giveReport: &sModels.ValidationReport{BackupID: testValidatedBackupID, CheckedSegments: 1, ValidSegments: 1},
			wantLogged: []string{testDryRunOKLine},
			wantNot:    []string{msgIssuesWritten, testIssuesFileAttr},
		},
		{
			// A sample is told about before the issues file, which comes last.
			name: "run ended checking a sample",
			give: writeIssue,
			giveReport: &sModels.ValidationReport{
				BackupID:        testValidatedBackupID,
				TotalSegments:   3,
				CheckedSegments: 1,
				InvalidSegments: 1,
				Issues:          1,
			},
			giveSampleSize: 1,
			wantErr:        errBackupInvalid,
			wantLogged:     []string{testDryRunBadLine, msgSampled, msgIssuesWritten},
		},
		{
			name:       "run ended with issues",
			give:       writeIssue,
			giveReport: failed,
			wantErr:    errBackupInvalid,
			wantLogged: []string{testDryRunBadLine, msgIssuesWritten, "issues=1", testIssuesFileAttr},
		},
		{
			// The issues never reached the file, so it is not pointed at, and the
			// command says why.
			name:        "run ended and the file failed",
			give:        breakFile,
			giveReport:  failed,
			wantErr:     errBackupInvalid,
			wantErrText: testWriteFailed,
			wantLogged:  []string{testDryRunBadLine},
			wantNot:     []string{msgIssuesWritten, testIssuesFileAttr},
		},
		{
			// A run that stopped prints no report, and points at the issues it found
			// before it stopped, which it has no count of.
			name:        "run stopped with issues",
			give:        writeIssue,
			giveRunErr:  errTestRunStopped,
			wantErr:     errTestRunStopped,
			wantErrText: testValidateFailed,
			wantLogged:  []string{msgIssuesWritten, testIssuesFileAttr},
			wantNot:     []string{testDryRunLine, testIssuesAttr},
		},
		{
			// The issues never reached the file, and the command says why on top
			// of why the run stopped.
			name:        "run stopped and the file failed",
			give:        breakFile,
			giveRunErr:  errTestRunStopped,
			wantErr:     errTestRunStopped,
			wantErrText: testWriteFailed,
			wantNot:     []string{testDryRunLine, msgIssuesWritten},
		},
		{
			name:        "run stopped by a failed write",
			give:        failWrite,
			giveRunErr:  errTestRunStopped,
			wantErr:     errTestRunStopped,
			wantErrText: testValidateFailed,
			wantNot:     []string{testDryRunLine, msgIssuesWritten},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc, logs := newTestService(t)
			f := newTestNamedIssuesFile(t, svc.logger)

			tt.give(t, f)

			svc.backupCfg.Validation = &models.ServerBackupValidate{SampleSize: tt.giveSampleSize}

			err := svc.finishValidation(tt.giveReport, tt.giveRunErr, f)

			switch {
			case tt.wantErr != nil:
				require.ErrorIs(t, err, tt.wantErr)
				require.ErrorContains(t, err, tt.wantErrText)
			default:
				require.NoError(t, err)
			}

			for _, want := range tt.wantLogged {
				assert.Contains(t, logs.String(), want)
			}

			for _, notWant := range tt.wantNot {
				assert.NotContains(t, logs.String(), notWant)
			}

			if tt.giveSampleSize != 0 {
				// The sample notice follows the report and comes before the issues file.
				report := strings.Index(logs.String(), testDryRunLine)
				sampled := strings.Index(logs.String(), msgSampled)
				issuesFile := strings.Index(logs.String(), msgIssuesWritten)

				require.GreaterOrEqual(t, report, 0)
				assert.Less(t, report, sampled)
				assert.Less(t, sampled, issuesFile)
			}
		})
	}
}

func TestLogSampled(t *testing.T) {
	t.Parallel()

	const (
		sampleSize = 2
		checkedTwo = "checked-segments=2"
	)

	tests := []struct {
		name           string
		giveSampleSize int
		giveReport     *sModels.ValidationReport
		wantLogged     []string
		wantNotLogged  []string
	}{
		{
			name:          "every segment asked for",
			giveReport:    &sModels.ValidationReport{TotalSegments: 5, CheckedSegments: 5},
			wantNotLogged: []string{msgSampled},
		},
		{
			name:           "sample of a bigger backup",
			giveSampleSize: sampleSize,
			giveReport:     &sModels.ValidationReport{TotalSegments: 5, CheckedSegments: sampleSize},
			wantLogged:     []string{msgSampled, "sample-size=2", checkedTwo, "total-segments=5"},
		},
		{
			// Every segment was asked for, so the run checked them all whatever the
			// count of the segments says.
			name:           "every segment asked for of a backup of unknown size",
			giveSampleSize: segvalidator.CheckAll,
			giveReport: &sModels.ValidationReport{
				TotalSegments:   sModels.UnknownTotalSegments,
				CheckedSegments: sampleSize,
			},
			wantNotLogged: []string{msgSampled},
		},
		{
			// A sample as big as the backup checked every segment.
			name:           "sample covering the backup",
			giveSampleSize: sampleSize,
			giveReport:     &sModels.ValidationReport{TotalSegments: 1, CheckedSegments: 1},
			wantNotLogged:  []string{msgSampled},
		},
		{
			// Without a count of the segments, the run cannot tell that it checked them all.
			name:           "sample of a backup of unknown size",
			giveSampleSize: sampleSize,
			giveReport: &sModels.ValidationReport{
				TotalSegments:   sModels.UnknownTotalSegments,
				CheckedSegments: sampleSize,
			},
			wantLogged:    []string{msgSampled, checkedTwo},
			wantNotLogged: []string{"total-segments"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc, logs := newTestService(t)
			svc.logSampled(tt.giveReport, tt.giveSampleSize)

			for _, want := range tt.wantLogged {
				assert.Contains(t, logs.String(), want)
			}

			for _, notWant := range tt.wantNotLogged {
				assert.NotContains(t, logs.String(), notWant)
			}
		})
	}
}

// slowStreamer opens every segment after a delay, so that a run lasts long enough
// for its progress to be printed.
type slowStreamer struct {
	*streamers.Streamer
}

func (s slowStreamer) OpenSegment(ctx context.Context, seg *streamers.Segment) (io.ReadCloser, error) {
	time.Sleep(3 * minPollInterval)

	return s.Streamer.OpenSegment(ctx, seg)
}

// stallingHandler holds the report line back for a while on the fake clock, and
// counts the progress lines logged meanwhile: a progress loop still going on
// while the report is printed would log some.
type stallingHandler struct {
	slog.Handler

	stalled      atomic.Bool
	lateProgress atomic.Int32
}

//nolint:gocritic // slog.Handler takes the record by value.
func (h *stallingHandler) Handle(ctx context.Context, r slog.Record) error {
	switch {
	case strings.Contains(r.Message, testDryRunLine):
		h.stalled.Store(true)
		time.Sleep(2 * heartbeatInterval)
	case r.Message == msgValidationProgress && h.stalled.Load():
		h.lateProgress.Add(1)
	}

	return h.Handler.Handle(ctx, r)
}

// TestValidateBackupProgressBeforeReport runs a validation on a fake clock long
// enough for its progress to be printed, and checks that the progress is over
// before the report is printed.
func TestValidateBackupProgressBeforeReport(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	writeLocalBackup(t, root, []byte(testSegmentPayload), testBadChecksum)

	synctest.Test(t, func(t *testing.T) {
		streamer, err := streamers.NewLocal(root, testValidatedBackupID)
		require.NoError(t, err)

		svc, logs := newTestService(t)
		svc.backupCfg.Validation = &models.ServerBackupValidate{JobID: testValidatedBackupID}

		handler := &stallingHandler{Handler: svc.logger.Handler()}
		svc.logger = slog.New(handler)

		issuesPath := filepath.Join(t.TempDir(), testIssuesFileName)
		issues, err := newValidationIssuesFile(svc.logger, issuesPath, testValidatedBackupID, testIssuesTime)
		require.NoError(t, err)

		err = svc.validateBackup(t.Context(), slowStreamer{streamer}, issues)
		require.ErrorIs(t, err, errBackupInvalid)

		out := logs.String()

		require.Contains(t, out, msgValidationProgress, "the run lasted long enough to print its progress")
		require.True(t, handler.stalled.Load(), "the report was printed")
		assert.Zero(t, handler.lateProgress.Load(), "no progress is printed while the report is")
		assert.Less(t, strings.Index(out, testDryRunLine), strings.Index(out, msgIssuesWritten))
	})
}
