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
	"log/slog"
	"strings"

	sModels "github.com/aerospike/backup-go/pkg/server/segvalidator/models"
)

const (
	headerDryRunReport = "Dry Run Validation Report"
	headerManifests    = "Manifests"
	headerSegments     = "Segments"

	groupQueryStream  = "Query Stream"
	groupChangeStream = "Change Stream"
	// groupIndent shifts the metrics of a group under its title. It is part of
	// the label, so the values stay aligned with the ungrouped metrics.
	groupIndent = "  "

	attrQueryStream  = "query-stream"
	attrChangeStream = "change-stream"

	resultPassed = "passed"
	resultFailed = "failed"

	restoreStrict = "strict"
	restoreFuzzy  = "fuzzy"

	unknownCount = "unknown"
)

// PrintServerValidationReport logs or prints the dry-run validation report
// based on the given parameters. issuesFile is the file the issues of the run
// were written to, or empty when the run found none.
func PrintServerValidationReport(
	r *sModels.ValidationReport, issuesFile string, toLog bool, logger *slog.Logger,
) {
	if toLog {
		logServerValidationReport(r, issuesFile, logger)
		return
	}

	printServerValidationReport(r, issuesFile)
}

// printServerValidationReport prints the report in three blocks: what the run
// says about the backup as a whole, what the manifests say, and what the
// segments checked say.
func printServerValidationReport(r *sModels.ValidationReport, issuesFile string) {
	printHeader(headerDryRunReport)
	printGeneralMetrics(r, issuesFile)

	printHeader(headerManifests)
	printManifestMetrics(r)

	printHeader(headerSegments)
	printSegmentMetrics(r)
}

func printHeader(header string) {
	printToOutWriter("")
	printToOutWriter(header)
	printToOutWriter(strings.Repeat("-", len(header)))
}

// printGeneralMetrics reports the verdict, where the issues are, and what the
// commit record of the backup says, which decides the restore the backup was
// validated for.
func printGeneralMetrics(r *sModels.ValidationReport, issuesFile string) {
	c := &r.Commit

	printMetric("Result", validationResult(r))
	printMetric("Backup ID", printable(r.BackupID))
	printMetric("Segments Parsed", r.SegmentsParsed)
	printMetric("Issues", r.Issues)

	if issuesFile != "" {
		printMetric("Issues File", issuesFile)
	}

	printMetric("Commit Record", printable(c.Path))
	printMetric("Commit State", printable(c.State))
	printMetric("Backup Status", printable(c.Status))
	printMetric("Backup Policy", printable(c.BackupPolicy))
	printMetric("Achieved Consistency", printable(c.AchievedConsistency))
	printMetric("Fallback Reason", printable(c.FallbackReason))
	printMetric("Backup Namespace", printable(c.Namespace))
	printMetric("Backup Type", printable(c.BackupType))
	printMetric("Validated For Restore", validatedRestore(c))
	printMetric("Change Stream Skipped", c.ChangeStreamSkipped)
	printMetric("Empty Namespaces", printable(strings.Join(r.EmptyNamespaces, ", ")))

	// A restore refusing the backup fails it even when every segment reads back.
	if c.Refusal != nil {
		printMetric("Restore Refusal", printable(c.Refusal.Error()))
	}
}

// printManifestMetrics reports what comparing manifests against the storage
// found, and the records the manifests record. Only a manifest can tell that a
// segment is missing rather than merely unreadable.
func printManifestMetrics(r *sModels.ValidationReport) {
	m := &r.Manifests
	mr := &r.ManifestRecords

	printMetric("Total Manifests", m.Total)
	printMetric("Checked Manifests", m.Checked)
	printMetric("Superseded Manifests", m.Superseded)
	printMetric("Checked Segment Records", m.CheckedSegments)
	printMetric("Missing Segments", m.MissingSegments)
	printMetric("Unrecorded Segments", m.Unrecorded)

	// Records are read out of unrecorded segments only when segments are parsed.
	if r.SegmentsParsed {
		printMetric("Unrecorded Records", m.UnrecordedRecords)
	}

	printMetric("Manifest Problems", m.Problems)
	printRecordCounts("Records", manifestRecordCounts(mr))
	printMetric("Records Partial", mr.Partial)
}

// printSegmentMetrics reports what checking segments found. The records read
// out of segments are counted only when segments are parsed, so they are left
// out otherwise rather than shown as zeros.
func printSegmentMetrics(r *sModels.ValidationReport) {
	printMetric("Total Segments", totalSegments(r))
	printMetric("Checked Segments", r.CheckedSegments)
	printMetric("Valid Segments", r.ValidSegments)
	printMetric("Invalid Segments", r.InvalidSegments)
	printMetric("Skipped Segments", r.SkippedSegments)

	if !r.SegmentsParsed {
		return
	}

	printRecordCounts("Records Read", segmentRecordCounts(r))
	printMetric("Bytes Parsed", r.TotalBytes)
}

// recordCounts are the records of a backup split by the stream that saved them:
// the query stream by round, and the change stream.
type recordCounts struct {
	base         int64
	incremental  int64
	unclassified int64
	changeStream int64
	total        int64
}

// manifestRecordCounts are the records the manifests record.
func manifestRecordCounts(mr *sModels.ManifestRecordCounts) recordCounts {
	return recordCounts{
		base:         mr.BaseRound,
		incremental:  mr.IncrementalRound,
		unclassified: mr.Unclassified,
		changeStream: mr.ChangeStream,
		total:        mr.Total,
	}
}

// segmentRecordCounts are the records read out of the checked segments.
func segmentRecordCounts(r *sModels.ValidationReport) recordCounts {
	return recordCounts{
		base:         r.BaseRoundRecords,
		incremental:  r.IncrementalRoundRecords,
		unclassified: r.UnclassifiedRecords,
		changeStream: r.ChangeStreamRecords,
		total:        r.TotalRecords,
	}
}

// printRecordCounts prints the counts grouped by stream, every label starting
// with prefix, and their total after the groups.
func printRecordCounts(prefix string, c recordCounts) {
	printToOutWriter(groupQueryStream)
	printMetric(groupIndent+prefix+" Base", c.base)
	printMetric(groupIndent+prefix+" Incremental", c.incremental)
	printMetric(groupIndent+prefix+" Unclassified", c.unclassified)
	printToOutWriter(groupChangeStream)
	printMetric(groupIndent+prefix, c.changeStream)
	printMetric(prefix+" Total", c.total)
}

// recordCountsAttrs are the log attributes of the counts, grouped the way
// printRecordCounts groups them.
func recordCountsAttrs(c recordCounts) []any {
	return []any{
		slog.Group(attrQueryStream,
			slog.Int64("base", c.base),
			slog.Int64("incremental", c.incremental),
			slog.Int64("unclassified", c.unclassified),
		),
		slog.Group(attrChangeStream,
			slog.Int64("records", c.changeStream),
		),
		slog.Int64("total", c.total),
	}
}

// totalSegments is the number of segments the backup holds, or unknownCount when
// the run could not count them.
func totalSegments(r *sModels.ValidationReport) any {
	if r.TotalSegments == sModels.UnknownTotalSegments {
		return unknownCount
	}

	return r.TotalSegments
}

// validationResult is the verdict of the run in the words both renderers use.
func validationResult(r *sModels.ValidationReport) string {
	if r.Failed() {
		return resultFailed
	}

	return resultPassed
}

// validatedRestore names the restore the backup was validated for, or nothing
// when the commit record was not read and so decided nothing.
func validatedRestore(c *sModels.CommitReport) string {
	switch {
	case c.State == "":
		return ""
	case c.Strict:
		return restoreStrict
	default:
		return restoreFuzzy
	}
}

// logServerValidationReport logs the report as one line, its attributes in the
// order of the printed blocks.
func logServerValidationReport(r *sModels.ValidationReport, issuesFile string, logger *slog.Logger) {
	attrs := generalAttrs(r, issuesFile)
	attrs = append(attrs, manifestAttrs(r)...)
	attrs = append(attrs, segmentAttrs(r)...)

	if r.Failed() {
		logger.Error("backup dry run failed", attrs...)
	} else {
		logger.Info("backup dry run passed", attrs...)
	}
}

func generalAttrs(r *sModels.ValidationReport, issuesFile string) []any {
	c := &r.Commit

	attrs := []any{
		slog.String("backup-id", r.BackupID),
		slog.Bool("segments-parsed", r.SegmentsParsed),
		slog.Int64("issues", r.Issues),
	}

	if issuesFile != "" {
		attrs = append(attrs, slog.String("issues-file", issuesFile))
	}

	attrs = append(attrs,
		slog.String("commit-record", c.Path),
		slog.String("commit-state", c.State),
		slog.String("backup-status", c.Status),
		slog.String("backup-policy", c.BackupPolicy),
		slog.String("achieved-consistency", c.AchievedConsistency),
		slog.String("fallback-reason", c.FallbackReason),
		slog.String("backup-namespace", c.Namespace),
		slog.String("backup-type", c.BackupType),
		slog.String("validated-for-restore", validatedRestore(c)),
		slog.Bool("change-stream-skipped", c.ChangeStreamSkipped),
		slog.Any("empty-namespaces", r.EmptyNamespaces),
	)

	if c.Refusal != nil {
		attrs = append(attrs, slog.String("restore-refusal", c.Refusal.Error()))
	}

	return attrs
}

func manifestAttrs(r *sModels.ValidationReport) []any {
	m := &r.Manifests
	mr := &r.ManifestRecords

	attrs := []any{
		slog.Int64("total-manifests", m.Total),
		slog.Int64("checked-manifests", m.Checked),
		slog.Int64("superseded-manifests", m.Superseded),
		slog.Int64("checked-segment-records", m.CheckedSegments),
		slog.Int64("missing-segments", m.MissingSegments),
		slog.Int64("unrecorded-segments", m.Unrecorded),
	}

	if r.SegmentsParsed {
		attrs = append(attrs, slog.Int64("unrecorded-records", m.UnrecordedRecords))
	}

	records := recordCountsAttrs(manifestRecordCounts(mr))
	records = append(records, slog.Bool("partial", mr.Partial))

	return append(attrs,
		slog.Int64("manifest-problems", m.Problems),
		slog.Group("manifest-records", records...),
	)
}

func segmentAttrs(r *sModels.ValidationReport) []any {
	const maxSegmentAttrs = 7

	// A log reader parses numbers, so an unknown total stays the -1 the report
	// gives it rather than a word.
	attrs := make([]any, 0, maxSegmentAttrs)
	attrs = append(attrs,
		slog.Int64("total-segments", r.TotalSegments),
		slog.Int64("checked-segments", r.CheckedSegments),
		slog.Int64("valid-segments", r.ValidSegments),
		slog.Int64("invalid-segments", r.InvalidSegments),
		slog.Int64("skipped-segments", r.SkippedSegments),
	)

	if !r.SegmentsParsed {
		return attrs
	}

	return append(attrs,
		slog.Group("records-read", recordCountsAttrs(segmentRecordCounts(r))...),
		slog.Int64("bytes-parsed", r.TotalBytes),
	)
}
