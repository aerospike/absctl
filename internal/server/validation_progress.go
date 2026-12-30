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
	"log/slog"
	"time"

	sModels "github.com/aerospike/backup-go/pkg/server/segvalidator/models"
)

const (
	msgValidationProgress = "validation progress"

	// validationStageChecking is the stage of a run checking segments.
	validationStageChecking = "checking"
	// validationStageCounting is the stage of a run that checked every segment it
	// checks, and still counts the segments the backup holds.
	validationStageCounting = "counting"
)

// validationProgresser reports how far a validation run is.
type validationProgresser interface {
	Progress() sModels.ValidationProgress
}

// reportValidationProgress logs the progress of the validation run v goes through over
// the backup backupID, started at start, until ctx is done. Lines are printed as the
// progress of backup and restore jobs are: at the first look, on a stage change, as the
// run advances enough to be worth a line, and on a heartbeat. Nothing is printed once
// the run is over, as the report follows.
func (s *Service) reportValidationProgress(
	ctx context.Context, v validationProgresser, backupID string, start time.Time,
) {
	printer := newProgressPrinter(s.logger, msgValidationProgress)

	timer := time.NewTimer(minPollInterval)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}

		now := time.Now()
		progress := v.Progress()
		snap := validationSnapshot(&progress, backupID, start)

		// A run that has not got anywhere yet has nothing to say.
		if validationStarted(&progress) {
			printer.Print(ctx, snap, now)
		}

		timer.Reset(nextPoll(snap, now))
	}
}

// validationSnapshot is the progress of a validation run over the backup backupID as
// the progress printer takes it. The backup leads the line, as it does on the progress
// of a backup job. A run has no record rate: it checks segments, and the records it
// reads, if any, say nothing of how far it is.
func validationSnapshot(p *sModels.ValidationProgress, backupID string, start time.Time) *progressSnapshot {
	stage := validationStage(p)

	return &progressSnapshot{
		attrs: []any{
			slog.String("backup-id", backupID),
			slog.String("stage", stage),
			slog.Int64("checked-segments", p.CheckedSegments),
			slog.Int64("skipped-segments", p.SkippedSegments),
			slog.Int64("counted-segments", p.SegmentsCounted),
		},
		stage:     stage,
		ratio:     completionRatio(p.Pct, false),
		noRate:    true,
		startTime: start,
	}
}

// validationStarted tells that the run got somewhere: it checked, skipped or
// counted a segment, or advanced.
func validationStarted(p *sModels.ValidationProgress) bool {
	return p.Pct > 0 || p.CheckedSegments > 0 || p.SkippedSegments > 0 || p.SegmentsCounted > 0
}

// validationStage names what the run does: checking segments, or, once it checked
// every segment it checks, counting the segments the backup holds. While the number
// of segments to check is an estimate, every segment counts as not checked yet: the
// estimate may grow past the segments checked, which would turn the stage back.
func validationStage(p *sModels.ValidationProgress) string {
	if p.SegmentsToCheck > 0 && !p.SegmentsToCheckEstimated && p.CheckedPct >= percentScale && !p.CountDone {
		return validationStageCounting
	}

	return validationStageChecking
}
