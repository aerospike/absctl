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
	"context"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/aerospike/backup-go/pkg/server/lister/models"
)

// approximatePrefix marks a duration measured against a finish time the cluster did not
// report.
const approximatePrefix = "~"

// JobTimes holds when a server-integrated job started and finished.
type JobTimes struct {
	// Start and Finish are the ends of the job. Either is zero when it is not known; the
	// report then has no duration, as it has none when Finish precedes Start.
	Start  time.Time
	Finish time.Time
	// FinishEstimated tells that the cluster did not report the finish time, and that
	// Finish is when the command saw the job end instead. The duration is then
	// approximate: the text report marks it with "~", and both reports round it to the
	// second.
	FinishEstimated bool
}

// duration returns how long the job took, and whether it is known: both ends are set and
// in order. An approximate duration is rounded to the second, which is all the precision
// a finish time taken by the client carries.
func (t JobTimes) duration() (time.Duration, bool) {
	if t.Start.IsZero() || t.Finish.IsZero() || t.Finish.Before(t.Start) {
		return 0, false
	}

	d := t.Finish.Sub(t.Start)
	if t.FinishEstimated {
		d = d.Round(time.Second)
	}

	return d, true
}

// durationText returns how long the job took as text, and whether it is known. An
// approximate duration is marked with approximatePrefix.
func (t JobTimes) durationText() (string, bool) {
	d, ok := t.duration()
	if !ok {
		return "", false
	}

	if t.FinishEstimated {
		return approximatePrefix + d.String(), true
	}

	return d.String(), true
}

// ServerBackupReport is what the report of a finished server-integrated backup is built
// from. The report describes the backup by its manifest only: the record counters of the
// job status are lost once the cluster drops the job, and a report of zeros would read as
// an empty backup.
type ServerBackupReport struct {
	// Manifest is the manifest the server wrote for the backup.
	Manifest *models.Metadata
	// Times are when the job ran.
	Times JobTimes
}

// ServerRestoreReport is what the report of a server-integrated restore that reached a
// terminal state is built from. Like ServerBackupReport, it describes what was restored
// rather than the record counters of the job.
type ServerRestoreReport struct {
	// JobID and Namespace name the restore job.
	JobID     string
	Namespace string
	// Kind is the kind of the restore, cold or fuzzy.
	Kind string
	// Result is the terminal state the restore reached: complete, failed or aborted.
	Result string
	// Times are when the job ran.
	Times JobTimes
	// Backups are the manifests of the restored backups, in the order of the request.
	// It is empty when the command does not know which backups the job restores.
	Backups []models.Metadata
}

// ReportServerBackup prints the report of a finished server-integrated backup, or logs it
// when toLog is set.
func ReportServerBackup(r *ServerBackupReport, toLog bool, logger *slog.Logger) {
	if toLog {
		logServerBackupReport(r, logger)
		return
	}

	printServerBackupReport(r)
}

// ReportServerRestore prints the report of a server-integrated restore that reached a
// terminal state, or logs it when toLog is set.
func ReportServerRestore(r *ServerRestoreReport, toLog bool, logger *slog.Logger) {
	if toLog {
		logServerRestoreReport(r, logger)
		return
	}

	printServerRestoreReport(r)
}

func printServerBackupReport(r *ServerBackupReport) {
	md := r.Manifest

	printHeader(headerBackupReport)

	printMetric("Backup ID", cell(md.BackupID))
	printMetric("Namespace", cell(md.Namespace))
	printMetric("Status", cell(string(md.Status)))
	printJobTimes(r.Times)

	printToOutWriter("")

	printBackupManifest(md)
}

func printServerRestoreReport(r *ServerRestoreReport) {
	printHeader(headerRestoreReport)

	printMetric("Job ID", cell(r.JobID))
	printMetric("Namespace", cell(r.Namespace))
	printMetric("Restore Kind", cell(r.Kind))
	printMetric("Result", cell(r.Result))
	printJobTimes(r.Times)

	// Every backup of a chain gets a block of its own, led by its id.
	for i := range r.Backups {
		md := &r.Backups[i]

		printToOutWriter("")
		printMetric("Backup ID", cell(md.BackupID))
		printMetric("Backup Namespace", cell(md.Namespace))
		printBackupManifest(md)
	}
}

// printJobTimes prints when the job started and how long it took, with a dash for what
// is not known.
func printJobTimes(t JobTimes) {
	start := emptyCell
	if !t.Start.IsZero() {
		start = t.Start.Format(time.RFC1123)
	}

	printMetric("Start Time", start)

	duration, ok := t.durationText()
	if !ok {
		duration = emptyCell
	}

	printMetric("Duration", duration)
}

// printBackupManifest prints what the manifest says about the backup, past its id and
// namespace, which each report places itself.
func printBackupManifest(md *models.Metadata) {
	printMetric("Backup Type", cell(string(md.BackupType)))
	printMetric("Backup Policy", cell(string(md.BackupPolicy)))
	printMetric("Achieved Consistency", cell(string(md.AchievedConsistency)))
	printMetric("Fallback Reason", cell(md.FallbackReason))
	printMetric("Sets", cell(md.Sets))
	printMetric("Checkpoint", cell(checkpointTime(md.CheckpointMs)))
	printMetric("Modified After", cell(md.ModifiedAfter))
	printMetric("Modified Before", cell(md.ModifiedBefore))
}

func logServerBackupReport(r *ServerBackupReport, logger *slog.Logger) {
	attrs := slices.Concat(
		metadataAttrs(r.Manifest),
		jobTimeAttrs(r.Times),
	)

	// Logger.Info logs with the background context as well.
	logger.LogAttrs(context.Background(), slog.LevelInfo, strings.ToLower(headerBackupReport), attrs...)
}

func logServerRestoreReport(r *ServerRestoreReport, logger *slog.Logger) {
	// The backups are nested in the one record, so that a report stays a single line
	// however long the chain is. Each is an object under the keys a manifest is logged
	// with on its own, see metadataAttrs.
	backups := make([]map[string]string, 0, len(r.Backups))
	for i := range r.Backups {
		attrs := metadataAttrs(&r.Backups[i])

		backup := make(map[string]string, len(attrs))
		for _, a := range attrs {
			backup[a.Key] = a.Value.String()
		}

		backups = append(backups, backup)
	}

	attrs := slices.Concat(
		[]slog.Attr{
			slog.String("job-id", r.JobID),
			slog.String("namespace", r.Namespace),
			slog.String("restore-kind", r.Kind),
			slog.String("result", r.Result),
		},
		jobTimeAttrs(r.Times),
		[]slog.Attr{slog.Any("backups", backups)},
	)

	logger.LogAttrs(context.Background(), slog.LevelInfo, strings.ToLower(headerRestoreReport), attrs...)
}

// jobTimeAttrs returns the start time and the duration of the job for a log record,
// leaving out what is not known rather than logging a zero time. The duration is logged
// as the scan reports log it, without the mark of an approximate one.
func jobTimeAttrs(t JobTimes) []slog.Attr {
	var attrs []slog.Attr

	if !t.Start.IsZero() {
		attrs = append(attrs, slog.Time("start-time", t.Start))
	}

	if d, ok := t.duration(); ok {
		attrs = append(attrs, slog.Duration("duration", d))
	}

	return attrs
}
