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
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/aerospike/absctl/internal/config"
	"github.com/aerospike/absctl/internal/models"
	"github.com/aerospike/backup-go/mocks"
	backupmodels "github.com/aerospike/backup-go/models"
	"github.com/aerospike/backup-go/pkg/asinfo"
	infomodels "github.com/aerospike/backup-go/pkg/asinfo/models"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testBucket     = "asbackup"
	testBackupPath = "backups/daily"
	logBackupEntry = "backup entry"
	logOpenHint    = "released with"

	// logBackupReport and logRestoreReport are the messages the reports of a finished
	// job are logged under.
	logBackupReport  = "backup report"
	logRestoreReport = "restore report"

	// logJobID and logJobBackupID name the job testJobID on a restore and on a backup
	// line.
	logJobID       = "job-id=" + testJobID
	logJobBackupID = "backup-id=" + testJobID

	// testBackupDuration is how long a finished job ran in the tests, and logDuration is
	// how the report says it. logDurationKey is any duration of a report.
	testBackupDuration = time.Minute
	logDuration        = "duration=1m0s"
	logDurationKey     = "duration="

	// testErrorReason stands for the reason the cluster gives for a terminal state.
	testErrorReason = "storage unreachable"

	testJobID     = "527069025"
	testNamespace = "source-ns1"

	testRequestNamespace = "source-ns"
	testRequestStorage   = models.StorageTypeAwsS3
	// errMsgStorageNotConfigured is the error of a server-integrated command without
	// object storage.
	errMsgStorageNotConfigured = "object storage is not configured"
	testRequestRegion          = "eu-central-1"
	testRequestProfile         = "default"
	testRequestEndpoint        = "http://127.0.0.1:9000"
	testRequestSetList         = "set1,set2"
	testRequestSetListPadded   = " set1 , set2 "
	testRequestFilterExp       = "kwGTUQKkYmluMQE="
	// Backup ids have the job id form, the only one a manifest is looked up by.
	testRequestBackupID  = "261025T120000-ab12"
	testRequestBackupID2 = "261025T130000-cd34"
	testRequestBackupID3 = "261025T140000-ef56"
	// testForeignBackupID is a backup no command asks for, named by a manifest that was
	// copied or edited.
	testForeignBackupID = "260101T000000-zzzz"
	// testRequestBackupIDs is the list form a multi-backup restore is given.
	testRequestBackupIDs = testRequestBackupID + "," + testRequestBackupID2
	testMetadataKey      = testBackupPath + "/" + testRequestBackupID
	testManifestSuffix   = "/metadata.json"
)

// errBoom stands for any failure that is not a missing job or a missing manifest.
var errBoom = errors.New("boom")

// statusAnswer is a single canned answer of fakeInfoClient. delay is how long the answer
// takes, such as the retries the info client makes before it reports a job as missing.
type statusAnswer struct {
	status *infomodels.ResponseBackupState
	err    error
	delay  time.Duration
}

// fakeInfoClient replays canned answers to the status lookups, one per call, and keeps
// reporting the job as missing once they run out - unless repeatLast is set, which makes
// the last answer stand forever, for the loops that only a cancellation can end. Every call is
// counted, so that a test which expects a loop to stop also proves that it stopped
// polling.
//
// The embedded mock supplies the rest of backup.ServerBackupInfo: reaching one of those
// methods means the code under test called something it has no business calling, and the
// mock panics instead of quietly answering.
type fakeInfoClient struct {
	mocks.MockServerBackupInfo

	answers    []statusAnswer
	repeatLast bool
	calls      int
	// callTimes are when the status lookups were made.
	callTimes []time.Time

	abortErr   error
	abortJobID string
	abortCalls int

	fakeStability

	startCalls int
}

// fakeStability answers the stability checks of the fake info clients and records how
// they were made.
type fakeStability struct {
	// unstable reports migrations in flight, so the zero value is a stable cluster.
	unstable bool
	// stableCalls counts the stability checks, and stableIgnoreMigrations is the
	// ignoreMigrations the last one was made with.
	stableCalls            int
	stableIgnoreMigrations bool
}

func (f *fakeStability) GetClusterStable(_ context.Context, _ string, ignoreMigrations bool) (bool, error) {
	f.stableCalls++
	f.stableIgnoreMigrations = ignoreMigrations

	return !f.unstable, nil
}

func (f *fakeInfoClient) StartBackup(_ context.Context, _ *infomodels.RequestBackup) (string, error) {
	f.startCalls++

	return testJobID, nil
}

func (f *fakeInfoClient) GetBackupStatus(
	_ context.Context, _ string,
) (*infomodels.ResponseBackupState, error) {
	call := f.calls
	f.calls++
	f.callTimes = append(f.callTimes, time.Now())

	if call >= len(f.answers) {
		if !f.repeatLast || len(f.answers) == 0 {
			return nil, asinfo.ErrNotFound
		}

		call = len(f.answers) - 1
	}

	time.Sleep(f.answers[call].delay)

	return f.answers[call].status, f.answers[call].err
}

func (f *fakeInfoClient) AbortBackup(_ context.Context, jobID string) error {
	f.abortCalls++
	f.abortJobID = jobID

	return f.abortErr
}

// restoreAnswer is a single canned answer of fakeRestoreInfoClient.
type restoreAnswer struct {
	status *infomodels.ResponseRestoreState
	err    error
	// delay is how long the answer takes, see statusAnswer.
	delay time.Duration
}

// fakeRestoreInfoClient is the restore counterpart of fakeInfoClient: it replays canned
// restore status answers, one per call, and reports the job as missing once they run
// out - unless repeatLast is set, which makes the last answer stand forever, for the
// loops that only a cancellation can end.
type fakeRestoreInfoClient struct {
	mocks.MockServerBackupInfo

	answers    []restoreAnswer
	repeatLast bool
	calls      int
	// callTimes are when the status lookups were made.
	callTimes []time.Time

	abortErr       error
	abortNamespace string
	abortJobID     string
	abortCalls     int

	openErr       error
	openNamespace string
	openCalls     int

	// clearErrs are the answers to the clear requests, one per call; the requests past
	// them succeed.
	clearErrs []error
	// clearTargets names the job of each clear request, as namespace/job-id.
	clearTargets []string
	clearCalls   int

	fakeStability

	startErr error
	// startSent makes a failed start wrap asinfo.ErrOutcomeUnknown, as one whose answer
	// was lost does. The generated job id comes with every failure, as with the real client.
	startSent    bool
	startRequest *infomodels.RequestRestore
	startCalls   int
	// statusJobID is the job id the last status lookup asked for.
	statusJobID string
}

// withUnknownOutcome wraps err as backup-go wraps a failed start that may have reached
// the server.
func withUnknownOutcome(err error) error {
	return fmt.Errorf("%w: %w", asinfo.ErrOutcomeUnknown, err)
}

// testGeneratedRestoreJobID is the job id the fake client generates for a restore it
// starts.
const testGeneratedRestoreJobID = "261105T120000-rs01"

func (f *fakeRestoreInfoClient) StartRestore(
	_ context.Context, request *infomodels.RequestRestore,
) (string, error) {
	f.startCalls++
	f.startRequest = request

	if f.startErr != nil {
		if f.startSent {
			return testGeneratedRestoreJobID, withUnknownOutcome(f.startErr)
		}

		return testGeneratedRestoreJobID, f.startErr
	}

	return testGeneratedRestoreJobID, nil
}

func (f *fakeRestoreInfoClient) GetRestoreStatus(
	_ context.Context, _, jobID string,
) (*infomodels.ResponseRestoreState, error) {
	f.statusJobID = jobID

	call := f.calls
	f.calls++
	f.callTimes = append(f.callTimes, time.Now())

	if call >= len(f.answers) {
		if !f.repeatLast || len(f.answers) == 0 {
			return nil, asinfo.ErrNotFound
		}

		call = len(f.answers) - 1
	}

	time.Sleep(f.answers[call].delay)

	return f.answers[call].status, f.answers[call].err
}

func (f *fakeRestoreInfoClient) AbortRestore(_ context.Context, namespace, jobID string) error {
	f.abortCalls++
	f.abortNamespace = namespace
	f.abortJobID = jobID

	return f.abortErr
}

func (f *fakeRestoreInfoClient) OpenRestore(_ context.Context, namespace string) error {
	f.openCalls++
	f.openNamespace = namespace

	return f.openErr
}

func (f *fakeRestoreInfoClient) ClearRestoreStorage(_ context.Context, namespace, jobID string) error {
	call := f.clearCalls
	f.clearCalls++
	f.clearTargets = append(f.clearTargets, namespace+"/"+jobID)

	if call < len(f.clearErrs) {
		return f.clearErrs[call]
	}

	return nil
}

// fakeClusterInfo answers the two questions asked about the cluster before a job is
// requested from it.
type fakeClusterInfo struct {
	version    infomodels.AerospikeVersion
	versionErr error

	stable    bool
	stableErr error
	// gotIgnoreMigrations is the ignoreMigrations the last stability check was made with.
	gotIgnoreMigrations bool
}

func (f *fakeClusterInfo) GetVersion(_ context.Context) (infomodels.AerospikeVersion, error) {
	return f.version, f.versionErr
}

func (f *fakeClusterInfo) GetClusterStable(_ context.Context, _ string, ignoreMigrations bool) (bool, error) {
	f.gotIgnoreMigrations = ignoreMigrations

	return f.stable, f.stableErr
}

// TestNewService covers the one thing the constructor decides: a service serves the
// backup commands or the restore commands, and it reads the cluster and storage settings
// from the configuration of those commands. A service built with neither has nothing to
// read them from, and one built with both would silently ignore one of them.
func TestNewService(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		backupCfg  *config.ServerBackupServiceConfig
		restoreCfg *config.ServerRestoreServiceConfig
		wantErr    error
	}{
		{
			name:      "serves the backup commands",
			backupCfg: &config.ServerBackupServiceConfig{},
		},
		{
			name:       "serves the restore commands",
			restoreCfg: &config.ServerRestoreServiceConfig{},
		},
		{
			name:    "rejects a service with no configuration",
			wantErr: errServiceConfig,
		},
		{
			name:       "rejects a service with both configurations",
			backupCfg:  &config.ServerBackupServiceConfig{},
			restoreCfg: &config.ServerRestoreServiceConfig{},
			wantErr:    errServiceConfig,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc, err := NewService(tt.backupCfg, tt.restoreCfg, slog.New(slog.DiscardHandler))

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, svc)

				return
			}

			require.NoError(t, err)
			require.NotNil(t, svc)
		})
	}
}

// TestServiceMethodsRequireTheirSection pins down that every command of the service
// refuses to run, instead of panicking, when the configuration the service was built
// with lacks the section of that command.
func TestServiceMethodsRequireTheirSection(t *testing.T) {
	t.Parallel()

	// fullBackupCfg and fullRestoreCfg return configurations with every command section
	// set, from which a case removes the section of the command it runs.
	fullBackupCfg := func() *config.ServerBackupServiceConfig {
		return &config.ServerBackupServiceConfig{
			Start:      &models.ServerBackup{},
			List:       &models.ServerBackupList{},
			Validation: &models.ServerBackupValidate{},
			Progress:   &models.ServerBackupProgress{},
			Abort:      &models.ServerBackupAbort{},
		}
	}
	fullRestoreCfg := func() *config.ServerRestoreServiceConfig {
		return &config.ServerRestoreServiceConfig{
			Start:        &models.ServerRestore{},
			Progress:     &models.ServerRestoreProgress{},
			Abort:        &models.ServerRestoreAbort{},
			Open:         &models.ServerRestoreOpen{},
			ClearStorage: &models.ServerRestoreClearStorage{},
		}
	}

	// Each method removes its own section from a configuration of its kind: exactly one
	// of unsetBackup and unsetRestore is set.
	methods := []struct {
		name         string
		call         func(s *Service, ctx context.Context) error
		unsetBackup  func(c *config.ServerBackupServiceConfig)
		unsetRestore func(c *config.ServerRestoreServiceConfig)
	}{
		{
			name:        "StartBackup",
			call:        (*Service).StartBackup,
			unsetBackup: func(c *config.ServerBackupServiceConfig) { c.Start = nil },
		},
		{
			name:        "ListBackups",
			call:        (*Service).ListBackups,
			unsetBackup: func(c *config.ServerBackupServiceConfig) { c.List = nil },
		},
		{
			name:        "BackupValidate",
			call:        (*Service).BackupValidate,
			unsetBackup: func(c *config.ServerBackupServiceConfig) { c.Validation = nil },
		},
		{
			name:        "BackupProgress",
			call:        (*Service).BackupProgress,
			unsetBackup: func(c *config.ServerBackupServiceConfig) { c.Progress = nil },
		},
		{
			name:        "AbortBackup",
			call:        (*Service).AbortBackup,
			unsetBackup: func(c *config.ServerBackupServiceConfig) { c.Abort = nil },
		},
		{
			name:         "StartRestore",
			call:         (*Service).StartRestore,
			unsetRestore: func(c *config.ServerRestoreServiceConfig) { c.Start = nil },
		},
		{
			name:         "RestoreProgress",
			call:         (*Service).RestoreProgress,
			unsetRestore: func(c *config.ServerRestoreServiceConfig) { c.Progress = nil },
		},
		{
			name:         "AbortRestore",
			call:         (*Service).AbortRestore,
			unsetRestore: func(c *config.ServerRestoreServiceConfig) { c.Abort = nil },
		},
		{
			name:         "OpenRestore",
			call:         (*Service).OpenRestore,
			unsetRestore: func(c *config.ServerRestoreServiceConfig) { c.Open = nil },
		},
		{
			name:         "ClearRestoreStorage",
			call:         (*Service).ClearRestoreStorage,
			unsetRestore: func(c *config.ServerRestoreServiceConfig) { c.ClearStorage = nil },
		},
	}

	requireCommandConfigErr := func(
		t *testing.T,
		call func(s *Service, ctx context.Context) error,
		backupCfg *config.ServerBackupServiceConfig,
		restoreCfg *config.ServerRestoreServiceConfig,
	) {
		t.Helper()

		s, err := NewService(backupCfg, restoreCfg, slog.New(slog.DiscardHandler))
		require.NoError(t, err)

		var callErr error

		require.NotPanics(t, func() { callErr = call(s, t.Context()) })
		require.ErrorIs(t, callErr, errCommandConfig)
	}

	// Each command is run on services of both kinds built with no command section, so
	// the commands of the other kind meet a nil configuration too.
	emptyServices := []struct {
		name       string
		backupCfg  *config.ServerBackupServiceConfig
		restoreCfg *config.ServerRestoreServiceConfig
	}{
		{name: "empty backup service", backupCfg: &config.ServerBackupServiceConfig{}},
		{name: "empty restore service", restoreCfg: &config.ServerRestoreServiceConfig{}},
	}

	for _, svc := range emptyServices {
		for _, m := range methods {
			t.Run(svc.name+"/"+m.name, func(t *testing.T) {
				t.Parallel()

				requireCommandConfigErr(t, m.call, svc.backupCfg, svc.restoreCfg)
			})
		}
	}

	// Each command is also run on a service of its own kind that lacks its section only,
	// so that a command which checks a section other than its own is found.
	for _, m := range methods {
		t.Run("service lacking only its section/"+m.name, func(t *testing.T) {
			t.Parallel()

			if m.unsetBackup != nil {
				cfg := fullBackupCfg()
				m.unsetBackup(cfg)
				requireCommandConfigErr(t, m.call, cfg, nil)

				return
			}

			cfg := fullRestoreCfg()
			m.unsetRestore(cfg)
			requireCommandConfigErr(t, m.call, nil, cfg)
		})
	}
}

// TestServiceCheckServerVersion covers the gate every command that talks to the cluster
// passes through. The versions are derived from the requirement rather than written out,
// so that the test keeps testing the gate and not a version number.
func TestServiceCheckServerVersion(t *testing.T) {
	t.Parallel()

	required := infomodels.AerospikeVersionSupportsIntegratedBackup

	tests := []struct {
		name       string
		client     *fakeClusterInfo
		wantErr    error
		wantErrMsg string
	}{
		{
			name:   "accepts the oldest supported version",
			client: &fakeClusterInfo{version: required},
		},
		{
			name: "accepts a newer version",
			client: &fakeClusterInfo{
				version: infomodels.AerospikeVersion{Major: required.Major + 1},
			},
		},
		{
			// The version is named in the failure: an operator has to know which node
			// holds the cluster back.
			name: "rejects an older version",
			client: &fakeClusterInfo{
				version: infomodels.AerospikeVersion{
					Major: required.Major - 1,
					Minor: required.Minor,
					Patch: required.Patch,
				},
			},
			wantErr:    errVersionUnsupported,
			wantErrMsg: "server version",
		},
		{
			name:       "propagates a failed lookup",
			client:     &fakeClusterInfo{versionErr: errBoom},
			wantErr:    errBoom,
			wantErrMsg: "failed to get server version",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc, _ := newTestService(t)

			err := svc.checkServerVersion(t.Context(), tt.client)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.ErrorContains(t, err, tt.wantErrMsg)

				return
			}

			require.NoError(t, err)
		})
	}
}

// TestServiceCheckClusterStable covers the check that keeps a job that reads or writes a
// whole namespace from starting while the namespace is still migrating.
func TestServiceCheckClusterStable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                 string
		client               *fakeClusterInfo
		giveIgnoreMigrations bool
		wantErr              error
		wantErrMsg           string
	}{
		{
			name:   "accepts a stable namespace",
			client: &fakeClusterInfo{stable: true},
		},
		{
			// The check is asked to ignore migrations, and the request has to reach the
			// cluster as given.
			name:                 "passes ignore migrations to the cluster",
			client:               &fakeClusterInfo{stable: true},
			giveIgnoreMigrations: true,
		},
		{
			// The namespace belongs in the failure: it is the one the job would have
			// run on.
			name:       "rejects a namespace with migrations in flight",
			client:     &fakeClusterInfo{},
			wantErr:    errClusterNotStable,
			wantErrMsg: testNamespace,
		},
		{
			// A check that could not be made says nothing about the cluster, and must
			// not be read as a stable one.
			name:       "propagates a failed check",
			client:     &fakeClusterInfo{stableErr: errBoom},
			wantErr:    errBoom,
			wantErrMsg: "failed to check cluster stability",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc, _ := newTestService(t)

			err := svc.checkClusterStable(t.Context(), tt.client, testNamespace, tt.giveIgnoreMigrations)
			assert.Equal(t, tt.giveIgnoreMigrations, tt.client.gotIgnoreMigrations)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.ErrorContains(t, err, tt.wantErrMsg)

				return
			}

			require.NoError(t, err)
		})
	}
}

// newTestService builds a service that logs into the returned buffer and polls and
// retries fast enough not to slow the tests down.
func newTestService(t *testing.T) (*Service, *bytes.Buffer) {
	t.Helper()

	buf := &bytes.Buffer{}

	return &Service{
		backupCfg: &config.ServerBackupServiceConfig{
			Abort: &models.ServerBackupAbort{JobID: testJobID},
			App:   &models.App{LogJSON: true},
			AwsS3: &models.AwsS3{BucketName: testBucket},
		},
		restoreCfg: &config.ServerRestoreServiceConfig{
			App:          &models.App{LogJSON: true},
			Abort:        &models.ServerRestoreAbort{Namespace: testNamespace, JobID: testJobID},
			Open:         &models.ServerRestoreOpen{Namespace: testNamespace, JobID: testJobID},
			ClearStorage: &models.ServerRestoreClearStorage{Namespace: testNamespace, JobID: testJobID},
		},
		logger:               slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelInfo})),
		metadataRetryPolicy:  backupmodels.NewRetryPolicy(time.Millisecond, 1.0, 2, nil),
		vanishedPollInterval: time.Millisecond,
		statePollInterval:    time.Millisecond,
	}, buf
}

// manifestMismatchMsg is the message of errManifestMismatch for the backup id whose
// manifest names the backup named.
func manifestMismatchMsg(id, named string) string {
	return fmt.Sprintf("backup %s, manifest names backup %q", id, named)
}

// repeatNotFound builds n answers that report the job as missing.
func repeatNotFound(n int) []statusAnswer {
	answers := make([]statusAnswer, n)
	for i := range answers {
		answers[i] = statusAnswer{err: asinfo.ErrNotFound}
	}

	return answers
}

func testStatus(state infomodels.BackupState, pct float64) *infomodels.ResponseBackupState {
	return &infomodels.ResponseBackupState{
		JobID:       testJobID,
		Namespace:   testNamespace,
		State:       state,
		ProgressPct: pct,
		StartTime:   time.Now().Add(-testBackupDuration),
	}
}

// testFinishedStatus reports a job that reached a terminal state, which is the only case
// in which the cluster fills in the finish time.
func testFinishedStatus(state infomodels.BackupState, pct float64) *infomodels.ResponseBackupState {
	status := testStatus(state, pct)
	status.FinishTime = status.StartTime.Add(testBackupDuration)

	return status
}

// testFailedStatus reports a job that ended in a terminal state with a reason attached.
func testFailedStatus(state infomodels.BackupState) *infomodels.ResponseBackupState {
	status := testFinishedStatus(state, 42)
	status.ErrorReason = testErrorReason

	return status
}

// testColdStatus reports a cold restore job of a single backup.
func testColdStatus(state infomodels.RestoreState, nsState infomodels.NamespaceState) *infomodels.ResponseRestoreState {
	return &infomodels.ResponseRestoreState{
		JobID:         testJobID,
		Namespace:     testNamespace,
		Kind:          infomodels.RestoreKindCold,
		State:         state,
		NsState:       nsState,
		BackupEntries: 1,
		StartTime:     time.Now().Add(-testBackupDuration),
	}
}

// testFuzzyStatus reports a fuzzy restore job of a single backup.
func testFuzzyStatus(state infomodels.RestoreState) *infomodels.ResponseRestoreState {
	return &infomodels.ResponseRestoreState{
		JobID:         testJobID,
		Namespace:     testNamespace,
		Kind:          infomodels.RestoreKindFuzzy,
		State:         state,
		BackupEntries: 1,
		StartTime:     time.Now().Add(-testBackupDuration),
	}
}

// testCompleteRestore reports a job the cluster finished, at the progress every node
// reports once the job is complete.
func testCompleteRestore(status *infomodels.ResponseRestoreState) *infomodels.ResponseRestoreState {
	status.ProgressPct = 100

	return testFinishedRestore(status)
}

// testFinishedRestore reports a job that reached a terminal state, which is the only case
// in which the cluster fills in the finish time.
func testFinishedRestore(status *infomodels.ResponseRestoreState) *infomodels.ResponseRestoreState {
	status.FinishTime = status.StartTime.Add(testBackupDuration)

	return status
}

// testFailedRestore reports a job that ended in a terminal state with a reason attached.
func testFailedRestore(status *infomodels.ResponseRestoreState) *infomodels.ResponseRestoreState {
	status.ErrorReason = testErrorReason

	return testFinishedRestore(status)
}

// repeatRestoreNotFound builds n answers that report the restore job as missing.
func repeatRestoreNotFound(n int) []restoreAnswer {
	answers := make([]restoreAnswer, n)
	for i := range answers {
		answers[i] = restoreAnswer{err: asinfo.ErrNotFound}
	}

	return answers
}

// testRequestS3 returns the storage settings the request tests share. The access keys
// are set to make sure they never reach a request.
func testRequestS3() *models.AwsS3 {
	return &models.AwsS3{
		BucketName:      testBucket,
		Region:          testRequestRegion,
		Profile:         testRequestProfile,
		Endpoint:        testRequestEndpoint,
		AccessKeyID:     "access",
		SecretAccessKey: "secret",
	}
}

// testRequestCommon returns the storage part of a request built from testRequestS3.
func testRequestCommon() infomodels.RequestCommon {
	return infomodels.RequestCommon{
		Namespace: testRequestNamespace,
		Storage:   testRequestStorage,
		Bucket:    testBucket,
		Region:    testRequestRegion,
		Profile:   testRequestProfile,
		Endpoint:  testRequestEndpoint,
		NoIndexes: new(false),
		NoUDFs:    new(false),
	}
}

// fakeManifestS3 serves a single complete manifest and records the object keys read.
type fakeManifestS3 struct {
	manifest []byte
	// manifestsByKey overrides manifest for the keys it holds.
	manifestsByKey map[string][]byte
	keys           []string
}

func (f *fakeManifestS3) ListObjectsV2(
	context.Context, *s3.ListObjectsV2Input, ...func(*s3.Options),
) (*s3.ListObjectsV2Output, error) {
	return &s3.ListObjectsV2Output{}, nil
}

func (f *fakeManifestS3) GetObject(
	_ context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options),
) (*s3.GetObjectOutput, error) {
	key := aws.ToString(in.Key)
	f.keys = append(f.keys, key)

	manifest := f.manifest
	if m, ok := f.manifestsByKey[key]; ok {
		manifest = m
	}

	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(manifest))}, nil
}

func TestStartError(t *testing.T) {
	t.Parallel()

	const (
		followCmd         = "absctl snapshot-restore progress --namespace " + testNamespace + " --job-id " + testJobID + " ..."
		errMsgMayBeActive = "may have been accepted"
		msgNotStarted     = "failed to start restore: "
	)

	errUnknown := withUnknownOutcome(errBoom)

	tests := []struct {
		name          string
		giveJobID     string
		giveFollowCmd string
		giveErr       error
		wantMsg       string
		notWantMsg    string
	}{
		{
			name:       "request never sent",
			giveErr:    errBoom,
			wantMsg:    msgNotStarted + errBoom.Error(),
			notWantMsg: errMsgMayBeActive,
		},
		{
			// The job id comes with every failure, but only an unknown outcome may
			// leave a job behind.
			name:          "refused by the server",
			giveJobID:     testJobID,
			giveFollowCmd: followCmd,
			giveErr:       errBoom,
			wantMsg:       msgNotStarted + errBoom.Error(),
			notWantMsg:    testJobID,
		},
		{
			name:          "outcome unknown with a command to follow the job",
			giveJobID:     testJobID,
			giveFollowCmd: followCmd,
			giveErr:       errUnknown,
			wantMsg:       "job-id " + testJobID + " " + errMsgMayBeActive + ", check it with '" + followCmd + "'",
			// A start that may have been accepted is not reported as one never sent.
			notWantMsg: msgNotStarted,
		},
		{
			name:       "outcome unknown without a command",
			giveJobID:  testJobID,
			giveErr:    errUnknown,
			wantMsg:    "job-id " + testJobID + " " + errMsgMayBeActive + ": " + errUnknown.Error(),
			notWantMsg: "check it with",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := startError("restore", tt.giveJobID, tt.giveFollowCmd, tt.giveErr)

			require.ErrorIs(t, err, errBoom)
			require.ErrorContains(t, err, tt.wantMsg)
			assert.NotContains(t, err.Error(), tt.notWantMsg)
		})
	}
}
