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
	"errors"
	"log/slog"
	"testing"

	sModels "github.com/aerospike/backup-go/pkg/server/segvalidator/models"
	"github.com/stretchr/testify/assert"
)

var errSegmentUnreadable = errors.New("bad record magic")

// newSampleValidationReport builds a report of a backup that validated clean.
func newSampleValidationReport() *sModels.ValidationReport {
	return &sModels.ValidationReport{
		BackupID:        "519118324",
		TotalSegments:   1000,
		CheckedSegments: 100,
		ValidSegments:   100,

		BaseRoundRecords:        3000,
		IncrementalRoundRecords: 1000,
		UnclassifiedRecords:     150,
		ChangeStreamRecords:     50,
		TotalRecords:            4200,
		TotalBytes:              5000000,
	}
}

func TestPrintServerValidationReport(t *testing.T) {
	r := newSampleValidationReport()

	output := captureOutput(t, func() {
		printServerValidationReport(r)
	})

	assert.Contains(t, output, headerDryRunReport)
	assert.Contains(t, output, "Backup ID")
	assert.Contains(t, output, "519118324")
	assert.Contains(t, output, "Total Segments")
	assert.Contains(t, output, "1000")
	assert.Contains(t, output, "Checked Segments")
	assert.Contains(t, output, "Valid Segments")
	assert.Contains(t, output, "Unreadable Segments")
	assert.Contains(t, output, "Records Read Base")
	assert.Contains(t, output, "3000")
	assert.Contains(t, output, "Records Read Incremental")
	assert.Contains(t, output, "Records Read Unclassified")
	assert.Contains(t, output, "150")
	assert.Contains(t, output, "Records Read Change Stream")
	assert.Contains(t, output, "Records Read Total")
	assert.Contains(t, output, "4200")
	assert.Contains(t, output, "Bytes Parsed")
	assert.Contains(t, output, "5000000")
	assert.NotContains(t, output, segmentParseHeader)
}

func TestPrintServerValidationReportWithIssues(t *testing.T) {
	r := newSampleValidationReport()
	r.ValidSegments = 98
	r.InvalidSegments = 2
	r.Issues = []sModels.ValidationIssue{
		{
			Err:         errSegmentUnreadable,
			Namespace:   "source-ns1",
			SegmentPath: "519118324/segment/ns/source-ns1/s0.seg",
			RecordIndex: 3,
			Offset:      192,
		},
		{
			Err:         errSegmentUnreadable,
			Namespace:   "source-ns1",
			SegmentPath: "519118324/segment/ns/source-ns1/s1.seg",
			RecordIndex: sModels.UnknownRecordIndex,
		},
	}

	output := captureOutput(t, func() {
		printServerValidationReport(r)
	})

	assert.Contains(t, output, segmentParseHeader)
	assert.Contains(t, output, "source-ns1")
	assert.Contains(t, output, "519118324/segment/ns/source-ns1/s0.seg")
	assert.Contains(t, output, errSegmentUnreadable.Error())

	// The record position is shown for the issue that has one.
	assert.Contains(t, output, "Record Index")
	assert.Contains(t, output, "192")

	// A whole report is printed, so nothing hints at a truncated list.
	assert.NotContains(t, output, "Describing the first")
}

func TestPrintServerValidationReportTruncated(t *testing.T) {
	r := newSampleValidationReport()
	r.ValidSegments = 0
	r.InvalidSegments = 5000
	r.Issues = []sModels.ValidationIssue{
		{
			Err:         errSegmentUnreadable,
			Namespace:   "source-ns1",
			SegmentPath: "519118324/segment/ns/source-ns1/s0.seg",
			RecordIndex: sModels.UnknownRecordIndex,
		},
	}

	output := captureOutput(t, func() {
		printServerValidationReport(r)
	})

	// The count of failures must not be mistaken for the length of the list.
	assert.Contains(t, output, "Describing the first 1 of 5000 unreadable segments.")
	assert.Contains(t, output, "5000")
}

func TestLogServerValidationReport(t *testing.T) {
	var buf bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&buf, nil))
	logServerValidationReport(newSampleValidationReport(), logger)

	logOutput := buf.String()
	assert.Contains(t, logOutput, "backup dry run passed")
	assert.Contains(t, logOutput, "backup-id=519118324")
	assert.Contains(t, logOutput, "total-segments=1000")
	assert.Contains(t, logOutput, "checked-segments=100")
	assert.Contains(t, logOutput, "valid-segments=100")
	assert.Contains(t, logOutput, "records-read-base=3000")
	assert.Contains(t, logOutput, "records-read-incremental=1000")
	assert.Contains(t, logOutput, "records-read-unclassified=150")
	assert.Contains(t, logOutput, "records-read-change-stream=50")
	assert.Contains(t, logOutput, "records-read-total=4200")
	assert.Contains(t, logOutput, "bytes-parsed=5000000")
	assert.NotContains(t, logOutput, "unreadable segment")
}

func TestLogServerValidationReportWithIssues(t *testing.T) {
	r := newSampleValidationReport()
	r.ValidSegments = 99
	r.InvalidSegments = 1
	r.Issues = []sModels.ValidationIssue{
		{
			Err:         errSegmentUnreadable,
			Namespace:   "source-ns1",
			SegmentPath: "519118324/segment/ns/source-ns1/s0.seg",
			RecordIndex: 3,
			Offset:      192,
		},
	}

	var buf bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&buf, nil))
	logServerValidationReport(r, logger)

	logOutput := buf.String()
	assert.Contains(t, logOutput, "backup dry run failed")
	assert.Contains(t, logOutput, "unreadable-segments=1")
	assert.Contains(t, logOutput, "unreadable segment")
	assert.Contains(t, logOutput, "namespace=source-ns1")
	assert.Contains(t, logOutput, "record-index=3")
	assert.Contains(t, logOutput, "record-offset=192")
	assert.NotContains(t, logOutput, "truncated")
}

func TestLogServerValidationReportTruncated(t *testing.T) {
	r := newSampleValidationReport()
	r.ValidSegments = 0
	r.InvalidSegments = 5000
	r.Issues = []sModels.ValidationIssue{
		{
			Err:         errSegmentUnreadable,
			Namespace:   "source-ns1",
			SegmentPath: "519118324/segment/ns/source-ns1/s0.seg",
			RecordIndex: sModels.UnknownRecordIndex,
		},
	}

	var buf bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&buf, nil))
	logServerValidationReport(r, logger)

	logOutput := buf.String()
	assert.Contains(t, logOutput, "unreadable segment list truncated")
	assert.Contains(t, logOutput, "described-segments=1")
	assert.Contains(t, logOutput, "unreadable-segments=5000")

	// An issue without a record position must not claim one.
	assert.NotContains(t, logOutput, "record-index=")
}

func TestPrintServerValidationReportRouting(t *testing.T) {
	r := newSampleValidationReport()

	var buf bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&buf, nil))

	output := captureOutput(t, func() {
		PrintServerValidationReport(r, true, logger)
	})

	assert.Empty(t, output, "logging must not write to the printer output")
	assert.Contains(t, buf.String(), "backup dry run passed")

	buf.Reset()

	output = captureOutput(t, func() {
		PrintServerValidationReport(r, false, logger)
	})

	assert.Contains(t, output, headerDryRunReport)
	assert.Empty(t, buf.String(), "printing must not write to the log")
}

// withManifestProblem adds a manifest issue about a missing segment.
func withManifestProblem(r *sModels.ValidationReport) *sModels.ValidationReport {
	r.Manifests = sModels.ManifestReport{
		Total:           500,
		Checked:         4,
		CheckedSegments: 40,
		MissingSegments: 1,
		Problems:        1,
		Issues: []sModels.ManifestIssue{
			{
				Err:          errSegmentUnreadable,
				Namespace:    "source-ns1",
				ManifestPath: "519118324/ns/source-ns1/query-stream/p1/manifest_0.json",
				SegmentPath:  "519118324/ns/source-ns1/query-stream/p1/s9.seg",
			},
		},
	}

	return r
}

func TestPrintServerValidationReportManifests(t *testing.T) {
	r := withManifestProblem(newSampleValidationReport())

	output := captureOutput(t, func() {
		printServerValidationReport(r)
	})

	assert.Contains(t, output, "Total Manifests")
	assert.Contains(t, output, "Checked Manifests")
	assert.Contains(t, output, "Checked Segment Records")
	assert.Contains(t, output, "Missing Segments")
	assert.Contains(t, output, manifestIssueHeader)
	assert.Contains(t, output, "519118324/ns/source-ns1/query-stream/p1/manifest_0.json")
	assert.Contains(t, output, "519118324/ns/source-ns1/query-stream/p1/s9.seg")
}

func TestPrintServerValidationReportManifestsTruncated(t *testing.T) {
	r := withManifestProblem(newSampleValidationReport())
	r.Manifests.Problems = 900

	output := captureOutput(t, func() {
		printServerValidationReport(r)
	})

	assert.Contains(t, output, "Describing the first 1 of 900 manifest problems.")
}

func TestLogServerValidationReportManifests(t *testing.T) {
	r := withManifestProblem(newSampleValidationReport())

	var buf bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&buf, nil))
	logServerValidationReport(r, logger)

	logOutput := buf.String()

	// A missing segment is a failed backup even though every segment that does
	// exist parsed cleanly.
	assert.Contains(t, logOutput, "backup dry run failed")
	assert.Contains(t, logOutput, "manifest-problems=1")
	assert.Contains(t, logOutput, "total-manifests=500")
	assert.Contains(t, logOutput, "checked-manifests=4")
	assert.Contains(t, logOutput, "checked-segment-records=40")
	assert.Contains(t, logOutput, "missing-segments=1")
	assert.Contains(t, logOutput, "manifest does not match storage")
}

// withUnrecordedSegments adds segments that no manifest names. They are not
// problems, so a report carrying them still passes.
func withUnrecordedSegments(r *sModels.ValidationReport) *sModels.ValidationReport {
	r.Manifests = sModels.ManifestReport{
		Total:              500,
		Checked:            4,
		CheckedSegments:    40,
		Unrecorded:         12,
		UnrecordedExamples: []string{"519118324/ns/source-ns1/query-stream/p1/s41.seg"},
	}

	return r
}

func TestPrintServerValidationReportUnrecorded(t *testing.T) {
	r := withUnrecordedSegments(newSampleValidationReport())

	output := captureOutput(t, func() {
		printServerValidationReport(r)
	})

	assert.Contains(t, output, "Unrecorded Segments")
	assert.Contains(t, output, "Manifest Problems")
	assert.Contains(t, output, unrecordedHeader)
	assert.Contains(t, output, "Naming the first 1 of 12 unrecorded segments.")
	assert.Contains(t, output, "519118324/ns/source-ns1/query-stream/p1/s41.seg")
}

func TestLogServerValidationReportUnrecorded(t *testing.T) {
	r := withUnrecordedSegments(newSampleValidationReport())

	var buf bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&buf, nil))
	logServerValidationReport(r, logger)

	logOutput := buf.String()

	// Unrecorded segments are not problems, so the run still passed, and they
	// must be reported all the same.
	assert.Contains(t, logOutput, "backup dry run passed")
	assert.Contains(t, logOutput, "unrecorded-segments=12")
	assert.Contains(t, logOutput, "segments not named by any manifest")
	assert.Contains(t, logOutput, "519118324/ns/source-ns1/query-stream/p1/s41.seg")
}

// TestServerValidationReportFieldsAgree pins the two renderers to the same set
// of report fields, so neither can gain a field without the other.
func TestServerValidationReportFieldsAgree(t *testing.T) {
	r := withUnrecordedSegments(newSampleValidationReport())
	r.Manifests.MissingSegments = 1
	r.Manifests.Problems = 1
	r.InvalidSegments = 2

	var buf bytes.Buffer

	output := captureOutput(t, func() {
		printServerValidationReport(r)
	})

	logServerValidationReport(r, slog.New(slog.NewTextHandler(&buf, nil)))
	logOutput := buf.String()

	// Printed label paired with the log attribute that must carry the same
	// field of the report.
	fields := map[string]string{
		"Backup ID":                  "backup-id",
		"Total Segments":             "total-segments",
		"Checked Segments":           "checked-segments",
		"Valid Segments":             "valid-segments",
		"Unreadable Segments":        "unreadable-segments",
		"Records Read Base":          "records-read-base",
		"Records Read Incremental":   "records-read-incremental",
		"Records Read Unclassified":  "records-read-unclassified",
		"Records Read Change Stream": "records-read-change-stream",
		"Records Read Total":         "records-read-total",
		"Bytes Parsed":               "bytes-parsed",
		"Total Manifests":            "total-manifests",
		"Checked Manifests":          "checked-manifests",
		"Checked Segment Records":    "checked-segment-records",
		"Missing Segments":           "missing-segments",
		"Unrecorded Segments":        "unrecorded-segments",
		"Manifest Problems":          "manifest-problems",
		"Superseded Manifests":       "superseded-manifests",
		"Empty Namespaces":           "empty-namespaces",
		"Commit Record":              "commit-record",
		"Commit State":               "commit-state",
		"Backup Status":              "backup-status",
		"Backup Policy":              "backup-policy",
		"Achieved Consistency":       "achieved-consistency",
		"Fallback Reason":            "fallback-reason",
		"Backup Namespace":           "backup-namespace",
		"Backup Type":                "backup-type",
		"Validated For Restore":      "validated-for-restore",
		"Change Stream Skipped":      "change-stream-skipped",
	}

	for label, attr := range fields {
		assert.Contains(t, output, label, "printed report is missing a field")
		assert.Contains(t, logOutput, attr+"=", "logged report is missing a field")
	}
}

const (
	testCommitPath      = "519118324/metadata.json"
	testEmptyNamespace  = "source-ns2"
	testBackupPolicy    = "best-effort"
	testFallbackReason  = "change stream lagged"
	testRefusalAttr     = "restore-refusal="
	testValidatedForKey = "validated-for-restore="
)

var errRestoreRefused = errors.New("backup was aborted")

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

// commitReportCase is a report of a backup with the given commit record and
// empty namespaces, and what each renderer must say about it.
type commitReportCase struct {
	name           string
	give           func() sModels.CommitReport
	giveEmpty      []string
	wantPrinted    []string
	wantLogged     []string
	wantNotPrinted []string
	wantNotLogged  []string
}

// report builds the validation report the case describes.
func (c *commitReportCase) report() *sModels.ValidationReport {
	r := newSampleValidationReport()
	r.Commit = c.give()
	r.EmptyNamespaces = c.giveEmpty

	return r
}

// commitReportCases are the reports both renderers are checked against.
func commitReportCases() []commitReportCase {
	return []commitReportCase{
		{
			name: "strict backup a restore accepts",
			give: newCommitReport,
			wantPrinted: []string{
				"Result:", resultPassed, testCommitPath, testBackupPolicy, "Validated For Restore:",
			},
			wantLogged: []string{
				"backup dry run passed",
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
			wantNotPrinted: []string{refusalHeader},
			wantNotLogged:  []string{testRefusalAttr},
		},
		{
			// A fuzzy backup is restored from its query stream alone.
			name: "fuzzy backup skips the change stream",
			give: func() sModels.CommitReport {
				c := newCommitReport()
				c.AchievedConsistency = restoreFuzzy
				c.FallbackReason = testFallbackReason
				c.Strict = false
				c.ChangeStreamSkipped = true

				return c
			},
			wantPrinted: []string{testFallbackReason, "true"},
			wantLogged: []string{
				testValidatedForKey + restoreFuzzy,
				"change-stream-skipped=true",
				`fallback-reason="` + testFallbackReason + `"`,
			},
		},
		{
			// Every segment reads back, and the backup still fails.
			name: "restore would refuse the backup",
			give: func() sModels.CommitReport {
				c := newCommitReport()
				c.Status = "aborted"
				c.Refusal = errRestoreRefused

				return c
			},
			wantPrinted: []string{refusalHeader, errRestoreRefused.Error(), resultFailed},
			wantLogged: []string{
				"backup dry run failed",
				testRefusalAttr + `"` + errRestoreRefused.Error() + `"`,
			},
		},
		{
			// A record that was not read decides no restore.
			name: "commit record not read",
			give: func() sModels.CommitReport {
				return sModels.CommitReport{}
			},
			wantLogged:    []string{testValidatedForKey + `""`},
			wantNotLogged: []string{testValidatedForKey + restoreFuzzy},
		},
		{
			name:        "empty namespaces",
			give:        newCommitReport,
			giveEmpty:   []string{testEmptyNamespace},
			wantPrinted: []string{testEmptyNamespace},
			wantLogged:  []string{"empty-namespaces=[" + testEmptyNamespace + "]"},
		},
	}
}

func TestLogServerValidationReportCommit(t *testing.T) {
	t.Parallel()

	for _, tt := range commitReportCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer

			logServerValidationReport(tt.report(), slog.New(slog.NewTextHandler(&buf, nil)))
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

// TestPrintServerValidationReportCommit is not parallel: the printer writes to
// a package level writer that captureOutput swaps.
func TestPrintServerValidationReportCommit(t *testing.T) {
	for _, tt := range commitReportCases() {
		t.Run(tt.name, func(t *testing.T) {
			output := captureOutput(t, func() {
				printServerValidationReport(tt.report())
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
