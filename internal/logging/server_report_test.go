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
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	sModels "github.com/aerospike/backup-go/pkg/server/segvalidator/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testBackupID        = "519118324"
	testIssuesFile      = "519118324-validation-20261201T153045Z.jsonl"
	testCommitPath      = "519118324/metadata.json"
	testEmptyNamespace  = "source-ns2"
	testBackupPolicy    = "best-effort"
	testFallbackReason  = "change stream lagged"
	testRefusalAttr     = "restore-refusal="
	testRefusalLabel    = "Restore Refusal"
	testValidatedForKey = "validated-for-restore="
	testIssuesFileLabel = "Issues File"
	testIssuesFileAttr  = "issues-file="
	testRecordsReadBase = "Records Read Base"
	testUnrecordedRecs  = "Unrecorded Records"
	testDryRunOKMsg     = "backup dry run passed"
	testDryRunBadMsg    = "backup dry run failed"
	testRecordsReadAttr = "records-read.query-stream.base="
	testUnrecordedAttr  = "unrecorded-records="

	testBackupIDLabel        = "Backup ID"
	testSegmentsParsedLabel  = "Segments Parsed"
	testCommitRecordLabel    = "Commit Record"
	testCommitStateLabel     = "Commit State"
	testBackupStatusLabel    = "Backup Status"
	testBackupNamespaceLabel = "Backup Namespace"
	testEmptyNamespacesLabel = "Empty Namespaces"
	testTotalManifestsLabel  = "Total Manifests"
	testRecordsTotalLabel    = "Records Total"
	testTotalSegmentsLabel   = "Total Segments"
	testSkippedSegmentsLabel = "Skipped Segments"
	testRecordsReadTotal     = "Records Read Total"
	testBytesParsedLabel     = "Bytes Parsed"
	testParsedBaseRecords    = "3001"
	testUnrecordedRecords    = "21"
	testNewline              = "\n"
)

var errRestoreRefused = errors.New("backup was aborted")

// newSampleValidationReport builds a report of a backup that validated clean
// without parsing its segments.
func newSampleValidationReport() *sModels.ValidationReport {
	return &sModels.ValidationReport{
		BackupID:        testBackupID,
		TotalSegments:   1000,
		CheckedSegments: 100,
		ValidSegments:   100,
		SkippedSegments: 7,
		Manifests: sModels.ManifestReport{
			Total:           500,
			Checked:         500,
			CheckedSegments: 100,
			Unrecorded:      7,
		},
		ManifestRecords: sModels.ManifestRecordCounts{
			Total:            4200,
			BaseRound:        3000,
			IncrementalRound: 1000,
			Unclassified:     150,
			ChangeStream:     50,
		},
	}
}

// newParsedValidationReport builds a report of a backup that validated clean
// with its segments parsed.
func newParsedValidationReport() *sModels.ValidationReport {
	r := newSampleValidationReport()
	r.SegmentsParsed = true
	r.SkippedSegments = 0
	r.Manifests.UnrecordedRecords = 21
	r.BaseRoundRecords = 3001
	r.IncrementalRoundRecords = 1001
	r.UnclassifiedRecords = 171
	r.ChangeStreamRecords = 51
	r.TotalRecords = 4224
	r.TotalBytes = 5000000

	return r
}

// TestPrintServerValidationReportBlocks is not parallel: the printer writes to
// a package level writer that captureOutput swaps.
func TestPrintServerValidationReportBlocks(t *testing.T) {
	output := captureOutput(t, func() {
		printServerValidationReport(newParsedValidationReport(), testIssuesFile)
	})

	// General information comes first, then the manifests, then the segments.
	order := []string{
		headerDryRunReport, testBackupIDLabel, testSegmentsParsedLabel, testIssuesFileLabel, testCommitRecordLabel,
		headerManifests + testNewline, testTotalManifestsLabel, testRecordsTotalLabel,
		headerSegments + testNewline, testTotalSegmentsLabel, testSkippedSegmentsLabel, testBytesParsedLabel,
	}

	last := -1

	for _, label := range order {
		idx := strings.Index(output, label)
		require.GreaterOrEqual(t, idx, 0, "missing %q", label)
		assert.Greater(t, idx, last, "%q is out of order", label)

		last = idx
	}
}

// reportCase is a report and what each renderer must and must not say about
// it.
type reportCase struct {
	name           string
	give           func() *sModels.ValidationReport
	giveIssuesFile string
	wantPrinted    []string
	wantLogged     []string
	wantNotPrinted []string
	wantNotLogged  []string
}

// withCommit builds a sample report carrying the given commit record and
// empty namespaces.
func withCommit(commit *sModels.CommitReport, empty ...string) func() *sModels.ValidationReport {
	return func() *sModels.ValidationReport {
		r := newSampleValidationReport()
		r.Commit = *commit
		r.EmptyNamespaces = empty

		return r
	}
}

// newCommitReport builds the commit record report of a strict backup a restore
// accepts.
func newCommitReport() sModels.CommitReport {
	return sModels.CommitReport{
		Path:                testCommitPath,
		State:               "present",
		Status:              "complete",
		BackupPolicy:        testBackupPolicy,
		AchievedConsistency: "strict",
		Namespace:           "source-ns1",
		BackupType:          "full",
		Strict:              true,
	}
}

// reportCases are the reports both renderers are checked against.
func reportCases() []reportCase {
	fuzzy := newCommitReport()
	fuzzy.AchievedConsistency = restoreFuzzy
	fuzzy.FallbackReason = testFallbackReason
	fuzzy.Strict = false
	fuzzy.ChangeStreamSkipped = true

	refused := newCommitReport()
	refused.Status = "aborted"
	refused.Refusal = errRestoreRefused

	return []reportCase{
		{
			// Without parsing, nothing is read out of segments, so the counts of
			// records read are left out rather than shown as zeros.
			name: "segments not parsed",
			give: newSampleValidationReport,
			wantPrinted: []string{
				testSegmentsParsedLabel + ":", testSkippedSegmentsLabel + ":", "Records Base:",
				testRecordsTotalLabel + ":", "4200",
			},
			wantLogged: []string{
				testDryRunOKMsg, "segments-parsed=false", "skipped-segments=7",
				"manifest-records.query-stream.base=3000", "manifest-records.total=4200",
				"manifest-records.partial=false",
			},
			wantNotPrinted: []string{testRecordsReadBase, testBytesParsedLabel, testUnrecordedRecs},
			wantNotLogged:  []string{testRecordsReadAttr, "bytes-parsed=", testUnrecordedAttr},
		},
		{
			name: "segments parsed",
			give: newParsedValidationReport,
			wantPrinted: []string{
				testRecordsReadBase, testParsedBaseRecords, testRecordsReadTotal, "4224", testBytesParsedLabel, "5000000",
				testUnrecordedRecs, testUnrecordedRecords,
			},
			wantLogged: []string{
				"segments-parsed=true", testRecordsReadAttr + testParsedBaseRecords, "records-read.total=4224",
				"bytes-parsed=5000000", testUnrecordedAttr + testUnrecordedRecords,
			},
		},
		{
			name:           "issues written to a file",
			give:           newSampleValidationReport,
			giveIssuesFile: testIssuesFile,
			wantPrinted:    []string{testIssuesFileLabel, testIssuesFile},
			wantLogged:     []string{testIssuesFileAttr + testIssuesFile},
		},
		{
			name:           "no issues file",
			give:           newSampleValidationReport,
			wantNotPrinted: []string{testIssuesFileLabel},
			wantNotLogged:  []string{testIssuesFileAttr},
		},
		{
			name: "segments not counted",
			give: func() *sModels.ValidationReport {
				r := newSampleValidationReport()
				r.TotalSegments = sModels.UnknownTotalSegments

				return r
			},
			wantPrinted: []string{unknownCount},
			wantLogged:  []string{"total-segments=-1"},
		},
		{
			name: "issues fail the run",
			give: func() *sModels.ValidationReport {
				r := newSampleValidationReport()
				r.ValidSegments = 98
				r.InvalidSegments = 2
				r.Issues = 2

				return r
			},
			giveIssuesFile: testIssuesFile,
			wantPrinted:    []string{resultFailed},
			wantLogged:     []string{testDryRunBadMsg, "issues=2", "invalid-segments=2"},
		},
		{
			name: "strict backup a restore accepts",
			give: withCommit(new(newCommitReport())),
			wantPrinted: []string{
				"Result:", resultPassed, testCommitPath, testBackupPolicy, "Validated For Restore:",
			},
			wantLogged: []string{
				testDryRunOKMsg,
				"commit-record=" + testCommitPath,
				"commit-state=present",
				"backup-status=complete",
				"backup-policy=" + testBackupPolicy,
				"achieved-consistency=strict",
				"backup-namespace=source-ns1",
				"backup-type=full",
				testValidatedForKey + restoreStrict,
				"change-stream-skipped=false",
			},
			wantNotPrinted: []string{testRefusalLabel},
			wantNotLogged:  []string{testRefusalAttr},
		},
		{
			// A fuzzy backup is restored from its query stream alone.
			name:        "fuzzy backup skips the change stream",
			give:        withCommit(&fuzzy),
			wantPrinted: []string{testFallbackReason, "true"},
			wantLogged: []string{
				testValidatedForKey + restoreFuzzy,
				"change-stream-skipped=true",
				`fallback-reason="` + testFallbackReason + `"`,
			},
		},
		{
			// Every segment reads back, and the backup still fails.
			name:        "restore would refuse the backup",
			give:        withCommit(&refused),
			wantPrinted: []string{testRefusalLabel, errRestoreRefused.Error(), resultFailed},
			wantLogged: []string{
				testDryRunBadMsg,
				testRefusalAttr + `"` + errRestoreRefused.Error() + `"`,
			},
		},
		{
			// A record that was not read decides no restore.
			name:          "commit record not read",
			give:          withCommit(&sModels.CommitReport{}),
			wantLogged:    []string{testValidatedForKey + `""`},
			wantNotLogged: []string{testValidatedForKey + restoreFuzzy},
		},
		{
			name:        "empty namespaces",
			give:        withCommit(new(newCommitReport()), testEmptyNamespace),
			wantPrinted: []string{testEmptyNamespace},
			wantLogged:  []string{"empty-namespaces=[" + testEmptyNamespace + "]"},
		},
	}
}

func TestLogServerValidationReport(t *testing.T) {
	t.Parallel()

	for _, tt := range reportCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer

			logServerValidationReport(tt.give(), tt.giveIssuesFile, slog.New(slog.NewTextHandler(&buf, nil)))
			logOutput := buf.String()

			for _, want := range tt.wantLogged {
				assert.Contains(t, logOutput, want)
			}

			for _, notWant := range tt.wantNotLogged {
				assert.NotContains(t, logOutput, notWant)
			}
		})
	}
}

// TestPrintServerValidationReport is not parallel: the printer writes to a
// package level writer that captureOutput swaps.
func TestPrintServerValidationReport(t *testing.T) {
	for _, tt := range reportCases() {
		t.Run(tt.name, func(t *testing.T) {
			output := captureOutput(t, func() {
				printServerValidationReport(tt.give(), tt.giveIssuesFile)
			})

			for _, want := range tt.wantPrinted {
				assert.Contains(t, output, want)
			}

			for _, notWant := range tt.wantNotPrinted {
				assert.NotContains(t, output, notWant)
			}
		})
	}
}

// TestPrintServerValidationReportPrintable pins down that every field the validation
// report reads from object storage loses its control characters before it reaches the
// terminal.
//
// The test is not parallel: the printer writes to a package level writer that
// captureOutput swaps.
func TestPrintServerValidationReportPrintable(t *testing.T) {
	// Every field the report reads from the bucket gets a value of its own behind the
	// escape, so that each label is checked for its own field.
	tests := []struct {
		label  string
		poison func(r *sModels.ValidationReport, value string)
	}{
		{label: testBackupIDLabel, poison: func(r *sModels.ValidationReport, v string) { r.BackupID = v }},
		{label: testCommitRecordLabel, poison: func(r *sModels.ValidationReport, v string) { r.Commit.Path = v }},
		{label: testCommitStateLabel, poison: func(r *sModels.ValidationReport, v string) { r.Commit.State = v }},
		{label: testBackupStatusLabel, poison: func(r *sModels.ValidationReport, v string) { r.Commit.Status = v }},
		{label: metricBackupPolicy, poison: func(r *sModels.ValidationReport, v string) { r.Commit.BackupPolicy = v }},
		{
			label:  metricConsistency,
			poison: func(r *sModels.ValidationReport, v string) { r.Commit.AchievedConsistency = v },
		},
		{label: metricFallbackReason, poison: func(r *sModels.ValidationReport, v string) { r.Commit.FallbackReason = v }},
		{label: testBackupNamespaceLabel, poison: func(r *sModels.ValidationReport, v string) { r.Commit.Namespace = v }},
		{label: metricBackupType, poison: func(r *sModels.ValidationReport, v string) { r.Commit.BackupType = v }},
		{
			label:  testEmptyNamespacesLabel,
			poison: func(r *sModels.ValidationReport, v string) { r.EmptyNamespaces = []string{v} },
		},
		{
			// The refusal quotes what the commit record says.
			label:  testRefusalLabel,
			poison: func(r *sModels.ValidationReport, v string) { r.Commit.Refusal = errors.New(v) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.label, func(t *testing.T) {
			value := fieldValue(tt.label)

			r := newSampleValidationReport()
			r.Commit = newCommitReport()
			tt.poison(r, testListEscape+value)

			output := captureOutput(t, func() {
				printServerValidationReport(r, "")
			})

			assert.NotContains(t, output, testEscapeByte)
			assert.Contains(t, output, indent(tt.label)+testListEscapeShown+value)
		})
	}
}

func TestPrintServerValidationReportRouting(t *testing.T) {
	r := newSampleValidationReport()

	var buf bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&buf, nil))

	output := captureOutput(t, func() {
		PrintServerValidationReport(r, "", true, logger)
	})

	assert.Empty(t, output, "logging must not write to the printer output")
	assert.Contains(t, buf.String(), testDryRunOKMsg)

	buf.Reset()

	output = captureOutput(t, func() {
		PrintServerValidationReport(r, "", false, logger)
	})

	assert.Contains(t, output, headerDryRunReport)
	assert.Empty(t, buf.String(), "printing must not write to the log")
}

// TestServerValidationReportFieldsAgree pins the two renderers to the same report
// fields in the same order, so neither can gain or move a field without the other,
// and the log to a single line.
func TestServerValidationReportFieldsAgree(t *testing.T) {
	r := newParsedValidationReport()
	r.Commit = newCommitReport()
	r.Commit.Refusal = errRestoreRefused

	var buf bytes.Buffer

	output := captureOutput(t, func() {
		printServerValidationReport(r, testIssuesFile)
	})

	logServerValidationReport(r, testIssuesFile, slog.New(slog.NewTextHandler(&buf, nil)))
	logOutput := buf.String()

	assert.Equal(t, 1, strings.Count(logOutput, testNewline), "the report must be logged as one line")

	// Printed label paired with the log attribute that must carry the same field
	// of the report, in the order both renderers give them.
	fields := []struct{ label, attr string }{
		{testBackupIDLabel, "backup-id"},
		{testSegmentsParsedLabel, "segments-parsed"},
		{"Issues", "issues"},
		{testIssuesFileLabel, "issues-file"},
		{testCommitRecordLabel, "commit-record"},
		{testCommitStateLabel, "commit-state"},
		{testBackupStatusLabel, "backup-status"},
		{metricBackupPolicy, "backup-policy"},
		{metricConsistency, "achieved-consistency"},
		{metricFallbackReason, "fallback-reason"},
		{testBackupNamespaceLabel, "backup-namespace"},
		{metricBackupType, "backup-type"},
		{"Validated For Restore", "validated-for-restore"},
		{"Change Stream Skipped", "change-stream-skipped"},
		{testEmptyNamespacesLabel, "empty-namespaces"},
		{testRefusalLabel, "restore-refusal"},
		{testTotalManifestsLabel, "total-manifests"},
		{"Checked Manifests", "checked-manifests"},
		{"Superseded Manifests", "superseded-manifests"},
		{"Checked Segment Records", "checked-segment-records"},
		{"Missing Segments", "missing-segments"},
		{"Unrecorded Segments", "unrecorded-segments"},
		{testUnrecordedRecs, "unrecorded-records"},
		{"Manifest Problems", "manifest-problems"},
		{groupIndent + "Records Base", "manifest-records.query-stream.base"},
		{groupIndent + "Records Incremental", "manifest-records.query-stream.incremental"},
		{groupIndent + "Records Unclassified", "manifest-records.query-stream.unclassified"},
		{groupIndent + "Records", "manifest-records.change-stream.records"},
		{testRecordsTotalLabel, "manifest-records.total"},
		{"Records Partial", "manifest-records.partial"},
		{testTotalSegmentsLabel, "total-segments"},
		{"Checked Segments", "checked-segments"},
		{"Valid Segments", "valid-segments"},
		{"Invalid Segments", "invalid-segments"},
		{testSkippedSegmentsLabel, "skipped-segments"},
		{groupIndent + testRecordsReadBase, "records-read.query-stream.base"},
		{groupIndent + "Records Read Incremental", "records-read.query-stream.incremental"},
		{groupIndent + "Records Read Unclassified", "records-read.query-stream.unclassified"},
		{groupIndent + "Records Read", "records-read.change-stream.records"},
		{testRecordsReadTotal, "records-read.total"},
		{testBytesParsedLabel, "bytes-parsed"},
	}

	lastPrinted, lastLogged := -1, -1

	for _, f := range fields {
		printed := strings.Index(output, f.label+":")
		logged := strings.Index(logOutput, " "+f.attr+"=")

		require.GreaterOrEqual(t, printed, 0, "printed report is missing %q", f.label)
		require.GreaterOrEqual(t, logged, 0, "logged report is missing %q", f.attr)
		assert.Greater(t, printed, lastPrinted, "%q is printed out of order", f.label)
		assert.Greater(t, logged, lastLogged, "%q is logged out of order", f.attr)

		lastPrinted, lastLogged = printed, logged
	}
}

// TestPrintServerValidationReportRecordGroups is not parallel: the printer
// writes to a package level writer that captureOutput swaps.
func TestPrintServerValidationReportRecordGroups(t *testing.T) {
	output := captureOutput(t, func() {
		printServerValidationReport(newParsedValidationReport(), "")
	})

	tests := []struct {
		name string
		want string
	}{
		{
			name: "manifest records",
			want: groupQueryStream + testNewline +
				indent(groupIndent+"Records Base") + "3000\n" +
				indent(groupIndent+"Records Incremental") + "1000\n" +
				indent(groupIndent+"Records Unclassified") + "150\n" +
				groupChangeStream + testNewline +
				indent(groupIndent+"Records") + "50\n" +
				indent(testRecordsTotalLabel) + "4200\n",
		},
		{
			name: "records read",
			want: groupQueryStream + testNewline +
				indent(groupIndent+testRecordsReadBase) + testParsedBaseRecords + testNewline +
				indent(groupIndent+"Records Read Incremental") + "1001\n" +
				indent(groupIndent+"Records Read Unclassified") + "171\n" +
				groupChangeStream + testNewline +
				indent(groupIndent+"Records Read") + "51\n" +
				indent(testRecordsReadTotal) + "4224\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Contains(t, output, tt.want)
		})
	}
}

func TestLogServerValidationReportRecordGroups(t *testing.T) {
	t.Parallel()

	type streamCounts struct {
		QueryStream struct {
			Base         int64 `json:"base"`
			Incremental  int64 `json:"incremental"`
			Unclassified int64 `json:"unclassified"`
		} `json:"query-stream"`
		ChangeStream struct {
			Records int64 `json:"records"`
		} `json:"change-stream"`
		Total int64 `json:"total"`
	}

	var buf bytes.Buffer

	logServerValidationReport(newParsedValidationReport(), "", slog.New(slog.NewJSONHandler(&buf, nil)))

	var got struct {
		ManifestRecords struct {
			streamCounts

			Partial bool `json:"partial"`
		} `json:"manifest-records"`
		RecordsRead streamCounts `json:"records-read"`
	}

	require.NoError(t, json.Unmarshal(buf.Bytes(), &got))

	mr := got.ManifestRecords
	assert.Equal(t, int64(3000), mr.QueryStream.Base)
	assert.Equal(t, int64(1000), mr.QueryStream.Incremental)
	assert.Equal(t, int64(150), mr.QueryStream.Unclassified)
	assert.Equal(t, int64(50), mr.ChangeStream.Records)
	assert.Equal(t, int64(4200), mr.Total)
	assert.False(t, mr.Partial)

	rr := got.RecordsRead
	assert.Equal(t, int64(3001), rr.QueryStream.Base)
	assert.Equal(t, int64(1001), rr.QueryStream.Incremental)
	assert.Equal(t, int64(171), rr.QueryStream.Unclassified)
	assert.Equal(t, int64(51), rr.ChangeStream.Records)
	assert.Equal(t, int64(4224), rr.Total)
}
