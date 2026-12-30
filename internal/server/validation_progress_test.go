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
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	sModels "github.com/aerospike/backup-go/pkg/server/segvalidator/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testRateAttr = "rec/s="

func TestValidationStage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		give sModels.ValidationProgress
		want string
	}{
		{name: "nothing known yet", want: validationStageChecking},
		{
			// A run that has nothing to check is not done checking.
			name: "nothing to check",
			give: sModels.ValidationProgress{CheckedPct: 100},
			want: validationStageChecking,
		},
		{
			name: "checking segments",
			give: sModels.ValidationProgress{SegmentsToCheck: 10, CheckedPct: 40, CountedPct: 90},
			want: validationStageChecking,
		},
		{
			// Every segment is checked, and the count holds the run back.
			name: "counting segments",
			give: sModels.ValidationProgress{SegmentsToCheck: 10, CheckedPct: 100, CountedPct: 30},
			want: validationStageCounting,
		},
		{
			// An estimate may grow past the segments checked, so a run checked
			// every segment only once their number is exact.
			name: "estimated segments to check",
			give: sModels.ValidationProgress{
				SegmentsToCheck: 10, SegmentsToCheckEstimated: true, CheckedPct: 100, CountedPct: 30,
			},
			want: validationStageChecking,
		},
		{
			// Both are over, and the run writes what is left before it ends.
			name: "both over",
			give: sModels.ValidationProgress{SegmentsToCheck: 10, CheckedPct: 100, CountDone: true},
			want: validationStageChecking,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, validationStage(&tt.give))
		})
	}
}

func TestValidationSnapshotPrint(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer

	printer := newProgressPrinter(slog.New(slog.NewTextHandler(&buf, nil)), msgValidationProgress)

	now := time.Now()
	// The run is the smaller of checking and counting, which differ here.
	progress := sModels.ValidationProgress{
		CheckedSegments:          25,
		SkippedSegments:          5,
		SegmentsToCheck:          100,
		SegmentsToCheckEstimated: true,
		CheckedPct:               80,
		SegmentsCounted:          900,
		DirectoriesCounted:       3,
		DirectoriesToCount:       4,
		CountedPct:               30,
		Pct:                      30,
	}

	// Long enough ago for the time left to be projected.
	start := now.Add(-time.Hour)

	require.True(t, printer.Print(t.Context(), validationSnapshot(&progress, testJobID, start), now))

	line := buf.String()

	for _, want := range []string{
		msgValidationProgress,
		logJobBackupID,
		"stage=" + validationStageChecking,
		"checked-segments=25",
		"skipped-segments=5",
		"counted-segments=900",
		"pct=30",
		"remaining=",
	} {
		assert.Contains(t, line, want)
	}

	// A validation run has no record rate, and the inner counts of the run say nothing
	// a user acts on.
	for _, notWant := range []string{
		testRateAttr,
		"segments-to-check=",
		"segments-to-check-estimated=",
		"directories-counted=",
		"directories-to-count=",
	} {
		assert.NotContains(t, line, notWant)
	}
}

func TestValidationStarted(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		give sModels.ValidationProgress
		want bool
	}{
		{name: "nothing yet"},
		{
			// Knowing how much is to come is not progress.
			name: "only the work ahead is known",
			give: sModels.ValidationProgress{SegmentsToCheck: 100, DirectoriesToCount: 4},
		},
		{name: "a segment checked", give: sModels.ValidationProgress{CheckedSegments: 1}, want: true},
		{name: "a segment skipped", give: sModels.ValidationProgress{SkippedSegments: 1}, want: true},
		{name: "a segment counted", give: sModels.ValidationProgress{SegmentsCounted: 1}, want: true},
		{name: "advanced", give: sModels.ValidationProgress{Pct: 0.5}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, validationStarted(&tt.give))
		})
	}
}

// fakeValidationProgress reports a fixed progress and counts the looks at it.
type fakeValidationProgress struct {
	mu       sync.Mutex
	progress sModels.ValidationProgress
	looks    int
}

func (f *fakeValidationProgress) Progress() sModels.ValidationProgress {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.looks++

	return f.progress
}

func (f *fakeValidationProgress) set(p *sModels.ValidationProgress) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.progress = *p
}

func (f *fakeValidationProgress) Looks() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.looks
}

// lockedBuffer is a log sink read by the test while the loop writes to it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// TestReportValidationProgress runs the progress loop on a fake clock: it prints
// the first look, keeps polling while the run goes on, and returns once its context
// is done.
func TestReportValidationProgress(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		logs := &lockedBuffer{}

		svc, _ := newTestService(t)
		svc.logger = slog.New(slog.NewTextHandler(logs, nil))

		v := &fakeValidationProgress{}

		ctx, cancel := context.WithCancel(t.Context())

		var wg sync.WaitGroup

		wg.Go(func() {
			svc.reportValidationProgress(ctx, v, testJobID, time.Now())
		})

		// Nothing is printed before the first poll, nor while the run got nowhere.
		synctest.Wait()
		assert.NotContains(t, logs.String(), msgValidationProgress)

		time.Sleep(minPollInterval)
		synctest.Wait()
		require.Equal(t, 1, v.Looks())
		assert.NotContains(t, logs.String(), msgValidationProgress)

		v.set(&sModels.ValidationProgress{
			SegmentsToCheck: 100,
			CheckedSegments: 10,
			CheckedPct:      10,
			Pct:             10,
		})

		time.Sleep(minPollInterval)
		synctest.Wait()

		assert.Equal(t, 1, strings.Count(logs.String(), msgValidationProgress))
		assert.NotContains(t, logs.String(), testRateAttr)
		// The line names the backup the loop was given.
		assert.Contains(t, logs.String(), logJobBackupID)

		// The run keeps being polled, and printed as it advances, while it goes on.
		looks := v.Looks()

		v.set(&sModels.ValidationProgress{
			SegmentsToCheck: 100,
			CheckedSegments: 60,
			CheckedPct:      60,
			Pct:             60,
		})

		time.Sleep(maxPollInterval)
		synctest.Wait()
		assert.Greater(t, v.Looks(), looks)
		assert.Equal(t, 2, strings.Count(logs.String(), msgValidationProgress))

		cancel()
		wg.Wait()

		looks = v.Looks()

		time.Sleep(maxPollInterval)
		assert.Equal(t, looks, v.Looks(), "the loop must stop polling once its context is done")
	})
}
