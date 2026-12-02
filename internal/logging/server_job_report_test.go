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

package logging

import (
	"bytes"
	"cmp"
	"encoding/json"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aerospike/backup-go/pkg/server/lister/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testJobBackupID      = "519118324"
	testJobBackupID2     = "519118999"
	testJobNamespace     = "source-ns1"
	testJobRestoreID     = "527069025"
	testJobRestoreNs     = "target-ns1"
	testJobRestoreKind   = "cold"
	testJobRestoreResult = "complete"
	testJobFallback      = "node bb9a1b2c3d4e5f6 failed - timeout"
	testJobDuration      = 90 * time.Second
	// testJobApproxDuration is testJobDuration measured against a finish time the
	// client took, rounded and marked as approximate.
	testJobApproxDuration = "~1m30s"
	// testJobClientLag is how far past the second a finish time taken by the client is.
	testJobClientLag = 400 * time.Millisecond

	keyBackupID    = "backup-id"
	keyStartTime   = "start-time"
	keyDuration    = "duration"
	keyBackups     = "backups"
	keyBackupType  = "backup-type"
	keyCheckpoint  = "checkpoint"
	keyJobID       = "job-id"
	keyNamespace   = "namespace"
	keyRestoreKind = "restore-kind"
	keyResult      = "result"

	// The names of the cases more than one test runs.
	caseBackupsNotKnown  = "backups not known"
	caseBothEndsReported = "both ends of the job reported"
	caseChainOfBackups   = "chain of backups"
	caseFinishEstimated  = "finish time estimated"
	caseFinishNotKnown   = "finish time not known"

	metricBackupType     = "Backup Type"
	metricBackupPolicy   = "Backup Policy"
	metricConsistency    = "Achieved Consistency"
	metricFallbackReason = "Fallback Reason"
	metricSets           = "Sets"
	metricStatus         = "Status"
	metricJobID          = "Job ID"
	metricRestoreKind    = "Restore Kind"
	metricResult         = "Result"
	metricNamespace      = "Namespace"
	metricDuration       = "Duration"
	metricStartTime      = "Start Time"
	metricCheckpoint     = "Checkpoint"
	metricModifiedAfter  = "Modified After"
	metricModifiedBefore = "Modified Before"
)

// testJobStart is when the jobs of the tests started.
var testJobStart = time.Date(2026, 9, 22, 10, 36, 53, 0, time.UTC)

// testJobTimes are the times of a job the cluster reported both ends of, and
// testJobTimesEstimated those of one whose finish the client took, testJobClientLag past
// the second.
var (
	testJobTimes          = JobTimes{Start: testJobStart, Finish: testJobStart.Add(testJobDuration)}
	testJobTimesEstimated = JobTimes{
		Start:           testJobStart,
		Finish:          testJobStart.Add(testJobDuration + testJobClientLag),
		FinishEstimated: true,
	}
)

// testJobManifest returns the manifest of a complete backup with every field set.
func testJobManifest(backupID string, backupType models.BackupType) models.Metadata {
	return models.Metadata{
		BackupID:            backupID,
		Namespace:           testJobNamespace,
		Status:              models.BackupStatusComplete,
		CheckpointMs:        testCheckpointMs,
		BackupType:          backupType,
		BackupPolicy:        models.BackupPolicyBestEffort,
		AchievedConsistency: models.AchievedConsistencyFuzzy,
		FallbackReason:      testJobFallback,
	}
}

// newTestJSONLogger returns a logger that writes JSON records into buf with the handler
// options the command logs with, so that a duration reads as it does in production.
func newTestJSONLogger(t *testing.T, buf *bytes.Buffer) *slog.Logger {
	t.Helper()

	opts, err := newHandlerOptions(&Config{})
	require.NoError(t, err)

	return slog.New(slog.NewJSONHandler(buf, opts))
}

// decodeLogRecord parses the single JSON record the logger wrote into buf, and returns
// the message apart from the attributes of the record.
func decodeLogRecord(t *testing.T, buf *bytes.Buffer) (msg string, attrs map[string]any) {
	t.Helper()

	require.NoError(t, json.Unmarshal(buf.Bytes(), &attrs))

	msg, ok := attrs[slog.MessageKey].(string)
	require.True(t, ok, "a record must have a message")

	for _, key := range []string{slog.TimeKey, slog.LevelKey, slog.MessageKey} {
		delete(attrs, key)
	}

	return msg, attrs
}

// manifestKeys returns the keys a manifest is logged with, in their order. They are
// spelled out rather than taken from metadataAttrs, so that a key added there, such as a
// counter of the job status, fails the tests that pin the records down.
func manifestKeys() []string {
	return []string{
		keyBackupID, keyNamespace, "sets", "status", keyBackupType, "backup-policy",
		"achieved-consistency", keyCheckpoint, "modified-after", "modified-before", "fallback-reason",
	}
}

func TestMetadataAttrsKeys(t *testing.T) {
	t.Parallel()

	md := testJobManifest(testJobBackupID, models.BackupTypeFull)

	keys := make([]string, 0, len(manifestKeys()))
	for _, a := range metadataAttrs(&md) {
		keys = append(keys, a.Key)

		// The restore report nests the manifests as objects of strings, see
		// logServerRestoreReport.
		assert.Equalf(t, slog.KindString, a.Value.Kind(), "key %s", a.Key)
	}

	// The order is pinned too: `snapshot-backup list` logs the keys in it.
	assert.Equal(t, manifestKeys(), keys)
}

func TestPrintServerBackupReport(t *testing.T) {
	md := testJobManifest(testJobBackupID, models.BackupTypeFull)

	noCheckpoint := testJobManifest(testJobBackupID, models.BackupTypeFull)
	noCheckpoint.CheckpointMs = 0

	escaped := testJobManifest(testListEscape+testJobBackupID, models.BackupTypeFull)
	escaped.Namespace = testListEscape + testJobNamespace

	tests := []struct {
		name        string
		give        *ServerBackupReport
		wantLines   []string
		notWantLine string
	}{
		{
			name: caseBothEndsReported,
			give: &ServerBackupReport{
				Manifest: &md,
				Times:    testJobTimes,
			},
			wantLines: []string{
				headerBackupReport,
				indent(testBackupIDLabel) + testJobBackupID,
				indent(metricNamespace) + testJobNamespace,
				indent(metricStatus) + string(models.BackupStatusComplete),
				indent(metricStartTime) + testJobStart.Format(time.RFC1123),
				indent(metricDuration) + testJobDuration.String(),
				indent(metricBackupType) + string(models.BackupTypeFull),
				indent(metricBackupPolicy) + string(models.BackupPolicyBestEffort),
				indent(metricConsistency) + string(models.AchievedConsistencyFuzzy),
				indent(metricFallbackReason) + testJobFallback,
				indent(metricCheckpoint) + testCheckpointTime,
				indent(metricSets) + emptyCell,
			},
		},
		{
			// A job whose end the watch did not see has no duration, which must read as
			// unknown rather than as zero.
			name: caseFinishNotKnown,
			give: &ServerBackupReport{Manifest: &md, Times: JobTimes{Start: testJobStart}},
			wantLines: []string{
				indent(metricDuration) + emptyCell,
			},
			notWantLine: indent(metricDuration) + "0s",
		},
		{
			// The cluster did not report the finish time, so the duration is measured up
			// to when the watch saw the job end, rounded to the second and marked as
			// approximate.
			name: caseFinishEstimated,
			give: &ServerBackupReport{
				Manifest: &md,
				Times:    testJobTimesEstimated,
			},
			wantLines: []string{
				indent(metricDuration) + testJobApproxDuration,
			},
		},
		{
			// A job the cluster reported no time for reads as unknown, not as the zero
			// time.
			name: "no time known",
			give: &ServerBackupReport{Manifest: &md},
			wantLines: []string{
				indent(metricStartTime) + emptyCell + "\n",
				indent(metricDuration) + emptyCell + "\n",
			},
			notWantLine: "0001",
		},
		{
			// A fuzzy backup has no checkpoint, which reads as absent rather than as an
			// empty value.
			name: "no checkpoint",
			give: &ServerBackupReport{Manifest: &noCheckpoint, Times: testJobTimes},
			wantLines: []string{
				indent(metricCheckpoint) + emptyCell + "\n",
			},
		},
		{
			// The id and the namespace come from the manifest, which anyone who can
			// write to the bucket can change, so they lose their control characters.
			name: "id and namespace with terminal escapes",
			give: &ServerBackupReport{Manifest: &escaped},
			wantLines: []string{
				indent(testBackupIDLabel) + testListEscapeShown + testJobBackupID,
				indent(metricNamespace) + testListEscapeShown + testJobNamespace,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			output := captureOutput(t, func() {
				ReportServerBackup(tt.give, false, nil)
			})

			assert.NotContains(t, output, testEscapeByte)

			for _, want := range tt.wantLines {
				assert.Contains(t, output, want)
			}

			if tt.notWantLine != "" {
				assert.NotContains(t, output, tt.notWantLine)
			}
		})
	}
}

// fieldValue returns a value unique to the field printed under label, so that a check of
// label cannot pass on what another field holds.
func fieldValue(label string) string {
	return strings.ReplaceAll(strings.ToLower(label), " ", "-") + "-value"
}

// TestPrintServerJobReportPrintable pins down that every field the backup and restore
// reports print from the manifest or the cluster loses its control characters, and that
// an empty one reads as a dash.
//
// The test is not parallel: the printer writes to a package level writer that
// captureOutput swaps.
func TestPrintServerJobReportPrintable(t *testing.T) {
	// manifestSetter sets the string field of a manifest a report prints under label.
	type manifestSetter struct {
		label string
		set   func(md *models.Metadata, v string)
	}

	manifestSetters := []manifestSetter{
		{label: testBackupIDLabel, set: func(md *models.Metadata, v string) { md.BackupID = v }},
		{label: metricBackupType, set: func(md *models.Metadata, v string) { md.BackupType = models.BackupType(v) }},
		{label: metricBackupPolicy, set: func(md *models.Metadata, v string) { md.BackupPolicy = models.BackupPolicy(v) }},
		{
			label: metricConsistency,
			set: func(md *models.Metadata, v string) {
				md.AchievedConsistency = models.AchievedConsistency(v)
			},
		},
		{label: metricFallbackReason, set: func(md *models.Metadata, v string) { md.FallbackReason = v }},
		{label: metricSets, set: func(md *models.Metadata, v string) { md.Sets = v }},
		{label: metricModifiedAfter, set: func(md *models.Metadata, v string) { md.ModifiedAfter = v }},
		{label: metricModifiedBefore, set: func(md *models.Metadata, v string) { md.ModifiedBefore = v }},
	}

	// The backup report prints a manifest along with its namespace and status.
	backupSetters := append(slices.Clone(manifestSetters),
		manifestSetter{label: metricNamespace, set: func(md *models.Metadata, v string) { md.Namespace = v }},
		manifestSetter{label: metricStatus, set: func(md *models.Metadata, v string) { md.Status = models.BackupStatus(v) }},
	)

	// restoreSetter sets the field of a restore report printed under label.
	type restoreSetter struct {
		label string
		set   func(r *ServerRestoreReport, v string)
	}

	// The restore report prints the job, then each backup of the chain.
	restoreSetters := []restoreSetter{
		{label: metricJobID, set: func(r *ServerRestoreReport, v string) { r.JobID = v }},
		{label: metricNamespace, set: func(r *ServerRestoreReport, v string) { r.Namespace = v }},
		{label: metricRestoreKind, set: func(r *ServerRestoreReport, v string) { r.Kind = v }},
		{label: metricResult, set: func(r *ServerRestoreReport, v string) { r.Result = v }},
		{label: testBackupNamespaceLabel, set: func(r *ServerRestoreReport, v string) { r.Backups[0].Namespace = v }},
	}

	for _, ms := range manifestSetters {
		restoreSetters = append(restoreSetters, restoreSetter{
			label: ms.label,
			set:   func(r *ServerRestoreReport, v string) { ms.set(&r.Backups[0], v) },
		})
	}

	// fieldCase prints a report whose field under label holds the value print is given.
	type fieldCase struct {
		name  string
		label string
		print func(v string)
	}

	cases := make([]fieldCase, 0, len(backupSetters)+len(restoreSetters))

	for _, bs := range backupSetters {
		cases = append(cases, fieldCase{name: "backup " + bs.label, label: bs.label, print: func(v string) {
			md := testJobManifest(testJobBackupID, models.BackupTypeFull)
			bs.set(&md, v)

			ReportServerBackup(&ServerBackupReport{Manifest: &md, Times: testJobTimes}, false, nil)
		}})
	}

	for _, rs := range restoreSetters {
		cases = append(cases, fieldCase{name: "restore " + rs.label, label: rs.label, print: func(v string) {
			r := &ServerRestoreReport{
				JobID:     testJobRestoreID,
				Namespace: testJobRestoreNs,
				Kind:      testJobRestoreKind,
				Result:    testJobRestoreResult,
				Times:     testJobTimes,
				Backups:   []models.Metadata{testJobManifest(testJobBackupID, models.BackupTypeFull)},
			}
			rs.set(r, v)

			ReportServerRestore(r, false, nil)
		}})
	}

	for _, tc := range cases {
		for _, give := range []string{testListEscape + fieldValue(tc.label), ""} {
			t.Run(tc.name+" "+strconv.Quote(give), func(t *testing.T) {
				output := captureOutput(t, func() {
					tc.print(give)
				})

				assertPrintedField(t, output, tc.label, give)
			})
		}
	}
}

// assertPrintedField checks how a report printed the field under label that was given
// give: an escaped value without its control characters, an empty one as a dash.
func assertPrintedField(t *testing.T, output, label, give string) {
	t.Helper()

	assert.NotContains(t, output, testEscapeByte)

	if give == "" {
		assert.Contains(t, output, indent(label)+emptyCell+"\n")

		return
	}

	assert.Contains(t, output, indent(label)+testListEscapeShown+fieldValue(label))
}

func TestLogServerBackupReport(t *testing.T) {
	t.Parallel()

	md := testJobManifest(testJobBackupID, models.BackupTypeFull)

	tests := []struct {
		name         string
		give         *ServerBackupReport
		wantTimeKeys []string
		wantDuration string
	}{
		{
			name: caseBothEndsReported,
			give: &ServerBackupReport{
				Manifest: &md,
				Times:    testJobTimes,
			},
			wantTimeKeys: []string{keyStartTime, keyDuration},
			wantDuration: testJobDuration.String(),
		},
		{
			name: "no time reported",
			give: &ServerBackupReport{Manifest: &md},
		},
		{
			// The log carries the rounded duration as the scan reports log theirs; only
			// the text report marks it as approximate.
			name: caseFinishEstimated,
			give: &ServerBackupReport{
				Manifest: &md,
				Times:    testJobTimesEstimated,
			},
			wantTimeKeys: []string{keyStartTime, keyDuration},
			wantDuration: testJobDuration.String(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			buf := &bytes.Buffer{}
			ReportServerBackup(tt.give, true, newTestJSONLogger(t, buf))

			msg, record := decodeLogRecord(t, buf)

			assert.Equal(t, strings.ToLower(headerBackupReport), msg)
			assert.Equal(t, testJobBackupID, record[keyBackupID])
			assert.Equal(t, string(models.BackupTypeFull), record[keyBackupType])
			assert.Equal(t, testCheckpointTime, record[keyCheckpoint])

			// The record holds the manifest and the job times and nothing else, so no
			// counter of the job status can slip into it.
			wantKeys := slices.Concat(manifestKeys(), tt.wantTimeKeys)
			assert.ElementsMatch(t, wantKeys, slices.Collect(maps.Keys(record)))

			if tt.wantDuration != "" {
				assert.Equal(t, tt.wantDuration, record[keyDuration])
			}
		})
	}
}

func TestPrintServerRestoreReport(t *testing.T) {
	tests := []struct {
		name string
		// giveJobID is the job of the report, testJobRestoreID when empty, and wantJobID
		// how the report shows it.
		giveJobID     string
		wantJobID     string
		giveBackups   []models.Metadata
		wantBackupIDs []string
	}{
		{
			name: caseChainOfBackups,
			giveBackups: []models.Metadata{
				testJobManifest(testJobBackupID, models.BackupTypeFull),
				testJobManifest(testJobBackupID2, models.BackupTypeIncremental),
			},
			wantBackupIDs: []string{testJobBackupID, testJobBackupID2},
		},
		{
			// The progress command does not know which backups the job restores, and
			// the report then describes the job alone.
			name: caseBackupsNotKnown,
		},
		{
			// The job id the start prints is the one the cluster handed out, so it is
			// made printable like every other field.
			name:      "job id with terminal escapes",
			giveJobID: testListEscape + testJobRestoreID,
			wantJobID: testListEscapeShown + testJobRestoreID,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			output := captureOutput(t, func() {
				ReportServerRestore(&ServerRestoreReport{
					JobID:     cmp.Or(tt.giveJobID, testJobRestoreID),
					Namespace: testJobRestoreNs,
					Kind:      testJobRestoreKind,
					Result:    testJobRestoreResult,
					Times:     testJobTimes,
					Backups:   tt.giveBackups,
				}, false, nil)
			})

			assert.NotContains(t, output, testEscapeByte)
			assert.Contains(t, output, headerRestoreReport)
			assert.Contains(t, output, indent(metricJobID)+cmp.Or(tt.wantJobID, testJobRestoreID))
			assert.Contains(t, output, indent(metricNamespace)+testJobRestoreNs)
			assert.Contains(t, output, indent(metricRestoreKind)+testJobRestoreKind)
			assert.Contains(t, output, indent(metricResult)+testJobRestoreResult)
			assert.Contains(t, output, indent(metricDuration)+testJobDuration.String())

			// The backups are listed in the order of the chain.
			last := -1

			for _, id := range tt.wantBackupIDs {
				at := strings.Index(output, indent(testBackupIDLabel)+id)
				require.Greater(t, at, last, "backup %s must follow the backups before it", id)

				last = at
			}

			if len(tt.wantBackupIDs) == 0 {
				assert.NotContains(t, output, indent(testBackupIDLabel))
			}
		})
	}
}

func TestLogServerRestoreReport(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		giveBackups   []models.Metadata
		wantBackupIDs []string
	}{
		{
			name: caseChainOfBackups,
			giveBackups: []models.Metadata{
				testJobManifest(testJobBackupID, models.BackupTypeFull),
				testJobManifest(testJobBackupID2, models.BackupTypeIncremental),
			},
			wantBackupIDs: []string{testJobBackupID, testJobBackupID2},
		},
		{
			name: caseBackupsNotKnown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			buf := &bytes.Buffer{}
			ReportServerRestore(&ServerRestoreReport{
				JobID:     testJobRestoreID,
				Namespace: testJobRestoreNs,
				Kind:      testJobRestoreKind,
				Result:    testJobRestoreResult,
				Times:     testJobTimes,
				Backups:   tt.giveBackups,
			}, true, newTestJSONLogger(t, buf))

			msg, record := decodeLogRecord(t, buf)

			assert.Equal(t, strings.ToLower(headerRestoreReport), msg)
			assert.Equal(t, testJobRestoreID, record[keyJobID])
			assert.Equal(t, testJobRestoreKind, record[keyRestoreKind])
			assert.Equal(t, testJobRestoreResult, record[keyResult])
			assert.Equal(t, testJobDuration.String(), record[keyDuration])

			// The record holds the job, its times and its backups and nothing else, so no
			// counter of the job status can slip into it.
			assert.ElementsMatch(t, []string{
				keyJobID, keyNamespace, keyRestoreKind, keyResult, keyStartTime, keyDuration, keyBackups,
			}, slices.Collect(maps.Keys(record)))

			// The backups are nested in the one record, an empty list when not known.
			backups, ok := record[keyBackups].([]any)
			require.True(t, ok, "backups must be a JSON array")
			require.Len(t, backups, len(tt.wantBackupIDs))

			for i, id := range tt.wantBackupIDs {
				backup, ok := backups[i].(map[string]any)
				require.True(t, ok, "a backup must be a JSON object")

				// A backup of the chain is logged under the keys of a manifest of its own.
				assert.ElementsMatch(t, manifestKeys(), slices.Collect(maps.Keys(backup)))
				assert.Equal(t, id, backup[keyBackupID])
				assert.Equal(t, testCheckpointTime, backup[keyCheckpoint])
			}
		})
	}
}

func TestJobTimesDurationText(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		give   JobTimes
		want   string
		wantOK bool
	}{
		{
			// A duration the cluster reported is printed as it is, its fraction of a
			// second included.
			name:   "finish time reported",
			give:   JobTimes{Start: testJobStart, Finish: testJobStart.Add(testJobDuration + testJobClientLag)},
			want:   (testJobDuration + testJobClientLag).String(),
			wantOK: true,
		},
		{
			// The cluster reports no finish time while the job runs.
			name: caseFinishNotKnown,
			give: JobTimes{Start: testJobStart},
		},
		{
			name:   caseFinishEstimated,
			give:   testJobTimesEstimated,
			want:   testJobApproxDuration,
			wantOK: true,
		},
		{
			// Without a start time there is nothing to measure from, estimate or not.
			name: "start time not reported",
			give: JobTimes{Finish: testJobStart, FinishEstimated: true},
		},
		{
			// A client clock behind the cluster one can put the estimate before the
			// start, which is no duration at all.
			name: "estimate before the start",
			give: JobTimes{Start: testJobStart, Finish: testJobStart.Add(-time.Second), FinishEstimated: true},
		},
		{
			// Merging per node statuses takes the earliest start and the latest finish,
			// but a clock skew between nodes can still invert them.
			name: "reported finish before the start",
			give: JobTimes{Start: testJobStart, Finish: testJobStart.Add(-time.Second)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, ok := tt.give.durationText()

			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.want, got)
		})
	}
}
