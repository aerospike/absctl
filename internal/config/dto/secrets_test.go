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

package dto

import (
	"context"
	"io/fs"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/aerospike/absctl/internal/secrets"
	"github.com/aerospike/absctl/internal/testutil"
	"github.com/aerospike/backup-go"
	"github.com/aerospike/tools-common-go/flags"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

const (
	pathUser        = "cluster.user"
	pathPassword    = "cluster.password"
	pathKeyPassword = "cluster.tls.keyfile-password" //nolint:gosec // It is a YAML path, not a hardcoded password.
	pathCaFile      = "cluster.tls.cafile"
	pathCertFile    = "cluster.tls.certfile"
	pathTLSKeyFile  = "cluster.tls.keyfile"
	pathKeyFile     = "encryption.key-file"
	pathKeyEnv      = "encryption.key-env"
	pathKeySecret   = "encryption.key-secret"
	pathS3Region    = "aws.s3.region"
	pathS3SecretKey = "aws.s3.secret-access-key" //nolint:gosec // It is a YAML path, not a hardcoded credential.
	pathGcpKeyPath  = "gcp.storage.key-path"

	// The configuration files, named after their commands.
	docBackup          = "backup"
	docRestore         = "restore"
	docSnapshotBackup  = "snapshot-backup"
	docSnapshotRestore = "snapshot-restore"

	// paddedRefPlain is testutil.SecretRefPlain in the white space that may surround
	// a reference.
	paddedRefPlain = " \t" + testutil.SecretRefPlain + "\n"

	// wantCaFileRequiresTLS is the error for a CA file while TLS is disabled.
	wantCaFileRequiresTLS = pathCaFile + " requires cluster.tls.enable: true"
	// wantTLSDisabledCaFile is that error as loading the secrets reports it.
	wantTLSDisabledCaFile = "invalid TLS configuration: " + wantCaFileRequiresTLS
)

// secretValues is what the DTO-to-model conversion makes of the secret-capable
// settings of a Backup DTO.
type secretValues struct {
	Password    string
	KeyPassword string
	CaFile      string
	CertFile    string
	TLSKeyFile  string
	KeyFile     string
	KeyEnv      string
	KeySecret   string
	S3Region    string
	GcpKeyPath  string
}

// convert runs the conversion of the cluster section, which parses passwords and
// certificates, and collects the settings that are passed on as text.
func convert(t *testing.T, backup *Backup) secretValues {
	t.Helper()

	f := flags.NewDefaultAerospikeFlags()

	require.NoError(t, backup.Cluster.applyAuthAndUser(f))
	require.NoError(t, backup.Cluster.applyTLS(f))

	return secretValues{
		Password:    f.Password.String(),
		KeyPassword: f.TLSKeyFilePass.String(),
		CaFile:      string(f.TLSRootCAFile),
		CertFile:    string(f.TLSCertFile),
		TLSKeyFile:  string(f.TLSKeyFile),
		KeyFile:     derefString(backup.Encryption.KeyFile),
		KeyEnv:      derefString(backup.Encryption.KeyEnv),
		KeySecret:   derefString(backup.Encryption.KeySecret),
		S3Region:    derefString(backup.Aws.S3.Region),
		GcpKeyPath:  derefString(backup.Gcp.Storage.KeyFile),
	}
}

// newSecretBackup returns a Backup DTO with TLS enabled, the Secret Agent of the
// fixture and the given values set by YAML path.
func newSecretBackup(t *testing.T, fixture testutil.SecretFixture, give map[string]string) *Backup {
	t.Helper()

	backup := DefaultBackup()
	backup.SecretAgent.Address = &fixture.Host
	backup.SecretAgent.Port = &fixture.Port
	backup.Cluster.TLS.Enable = new(true)

	root := reflect.ValueOf(backup)

	for path, value := range give {
		field := stringAtYAMLPath(root, path)
		require.NotNil(t, field, path)

		*field = &value
	}

	return backup
}

func TestBackup_LoadSecrets(t *testing.T) {
	t.Parallel()

	fixture := testutil.NewSecretAgentFixture(t)

	tests := []struct {
		name string
		give map[string]string
		want secretValues
	}{
		{
			name: "plain value",
			give: map[string]string{pathS3Region: testutil.SecretRefPlain},
			want: secretValues{S3Region: testutil.SecretMarker},
		},
		{
			name: "literal value",
			give: map[string]string{pathS3Region: testutil.SecretMarker},
			want: secretValues{S3Region: testutil.SecretMarker},
		},
		{
			name: "password",
			give: map[string]string{pathPassword: testutil.SecretRefPlain},
			want: secretValues{Password: testutil.SecretMarker},
		},
		{
			name: "password stored in the agent as a source",
			give: map[string]string{pathPassword: testutil.SecretRefSource},
			want: secretValues{Password: testutil.SecretSourcePassword},
		},
		{
			name: "password stored in the agent as a file source",
			give: map[string]string{pathPassword: testutil.SecretRefSourceFile},
			want: secretValues{Password: testutil.SecretFileData},
		},
		{
			name: "literal password source",
			give: map[string]string{pathPassword: testutil.SecretSource},
			want: secretValues{Password: testutil.SecretSourcePassword},
		},
		{
			name: "references in white space",
			give: map[string]string{pathPassword: paddedRefPlain, pathS3Region: paddedRefPlain},
			want: secretValues{Password: testutil.SecretMarker, S3Region: testutil.SecretMarker},
		},
		{
			name: "TLS settings",
			give: map[string]string{
				pathCaFile:      testutil.SecretRefPEM,
				pathCertFile:    testutil.SecretRefPath,
				pathTLSKeyFile:  testutil.SecretRefPEM,
				pathKeyPassword: testutil.SecretRefPlain,
			},
			want: secretValues{
				CaFile:      testutil.SecretPEM,
				CertFile:    testutil.SecretFileData,
				TLSKeyFile:  testutil.SecretPEM,
				KeyPassword: testutil.SecretMarker,
			},
		},
		{
			name: "literal certificate content",
			give: map[string]string{pathCaFile: testutil.SecretPEM},
			want: secretValues{CaFile: testutil.SecretPEM},
		},
		{
			name: "encryption key file path",
			give: map[string]string{pathKeyFile: testutil.SecretRefPath},
			want: secretValues{KeyFile: fixture.ExistingFile},
		},
		{
			name: "encryption key content in key file goes to the key secret",
			give: map[string]string{pathKeyFile: testutil.SecretRefPEM},
			want: secretValues{KeySecret: testutil.SecretRefPEM},
		},
		{
			name: "encryption key env name",
			give: map[string]string{pathKeyEnv: testutil.SecretRefEnv},
			want: secretValues{KeyEnv: testutil.SecretEnvName},
		},
		{
			name: "encryption key content in key env goes to the key secret",
			give: map[string]string{pathKeyEnv: testutil.SecretRefPEM},
			want: secretValues{KeySecret: testutil.SecretRefPEM},
		},
		{
			name: "credential file path",
			give: map[string]string{pathGcpKeyPath: testutil.SecretRefPath},
			want: secretValues{GcpKeyPath: fixture.ExistingFile},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backup := newSecretBackup(t, fixture, tt.give)
			require.NoError(t, backup.LoadSecrets(t.Context()))

			assert.Equal(t, tt.want, convert(t, backup))
		})
	}
}

func TestBackup_LoadSecrets_Errors(t *testing.T) {
	t.Parallel()

	fixture := testutil.NewSecretAgentFixture(t)

	tests := []struct {
		name     string
		give     map[string]string
		wantPath string
		wantRef  string
	}{
		{
			name:     "password source that cannot be read",
			give:     map[string]string{pathPassword: testutil.SecretRefSourceMissing},
			wantPath: pathPassword,
			wantRef:  testutil.SecretRefSourceMissing,
		},
		{
			name:     "password with a broken base64 payload",
			give:     map[string]string{pathPassword: testutil.SecretRefSourceBad},
			wantPath: pathPassword,
			wantRef:  testutil.SecretRefSourceBad,
		},
		{
			name:     "key password with an empty base64 payload",
			give:     map[string]string{pathKeyPassword: testutil.SecretRefSourceEmpty},
			wantPath: pathKeyPassword,
			wantRef:  testutil.SecretRefSourceEmpty,
		},
		{
			name:     "certificate that is neither content nor a file",
			give:     map[string]string{pathCertFile: testutil.SecretRefPathMissing},
			wantPath: pathCertFile,
			wantRef:  testutil.SecretRefPathMissing,
		},
		{
			name:     "certificate with an empty base64 payload",
			give:     map[string]string{pathCaFile: testutil.SecretRefSourceEmpty},
			wantPath: pathCaFile,
			wantRef:  testutil.SecretRefSourceEmpty,
		},
		{
			name:     "certificate with a broken base64 payload",
			give:     map[string]string{pathTLSKeyFile: testutil.SecretRefSourceBad},
			wantPath: pathTLSKeyFile,
			wantRef:  testutil.SecretRefSourceBad,
		},
		{
			name:     "value that is a reference again",
			give:     map[string]string{pathPassword: testutil.SecretRefNested},
			wantPath: pathPassword,
			wantRef:  testutil.SecretRefNested,
		},
		{
			name:     "encryption key file that does not exist",
			give:     map[string]string{pathKeyFile: testutil.SecretRefPathMissing},
			wantPath: pathKeyFile,
			wantRef:  testutil.SecretRefPathMissing,
		},
		{
			name:     "encryption key file that is a directory",
			give:     map[string]string{pathKeyFile: testutil.SecretRefDir},
			wantPath: pathKeyFile,
			wantRef:  testutil.SecretRefDir,
		},
		{
			name:     "encryption key env that is not set",
			give:     map[string]string{pathKeyEnv: testutil.SecretRefEnvUnset},
			wantPath: pathKeyEnv,
			wantRef:  testutil.SecretRefEnvUnset,
		},
		{
			name: "encryption key content with another key secret",
			give: map[string]string{
				pathKeyFile:   testutil.SecretRefPEMMarked,
				pathKeySecret: testutil.SecretRefPlain,
			},
			wantPath: pathKeyFile,
			wantRef:  testutil.SecretRefPEMMarked,
		},
		{
			name:     "credential instead of the path of its file",
			give:     map[string]string{pathGcpKeyPath: testutil.SecretRefJSON},
			wantPath: pathGcpKeyPath,
			wantRef:  testutil.SecretRefJSON,
		},
		{
			name:     "credential file path that is a directory",
			give:     map[string]string{pathGcpKeyPath: testutil.SecretRefDir},
			wantPath: pathGcpKeyPath,
			wantRef:  testutil.SecretRefDir,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := newSecretBackup(t, fixture, tt.give).LoadSecrets(t.Context())
			require.ErrorIs(t, err, secrets.ErrUnusableSecret)
			require.ErrorContains(t, err, tt.wantPath)
			require.ErrorContains(t, err, tt.wantRef)

			// Neither a fetched value nor the password that a fetched source decodes
			// to may be quoted.
			assert.NotContains(t, err.Error(), testutil.SecretMarker)
			assert.NotContains(t, err.Error(), testutil.SecretSource)
			assert.NotContains(t, err.Error(), testutil.SecretSourcePassword)
		})
	}
}

func TestBackup_LoadSecrets_UnknownSecret(t *testing.T) {
	t.Parallel()

	fixture := testutil.NewSecretAgentFixture(t)

	scanBackup := newSecretBackup(t, fixture, map[string]string{pathPassword: testutil.SecretRefUnknown})

	err := scanBackup.LoadSecrets(t.Context())
	require.ErrorIs(t, err, backup.ErrSecretAgent)
	require.ErrorContains(t, err, pathPassword)
	require.ErrorContains(t, err, testutil.SecretRefUnknown)
}

// TestBackup_LoadSecrets_TLSDisabled checks that TLS settings while TLS is
// disabled are rejected before any reference is resolved, and by the conversion
// too, instead of being ignored.
func TestBackup_LoadSecrets_TLSDisabled(t *testing.T) {
	t.Parallel()

	fixture := testutil.NewSecretAgentFixture(t)

	backup := newSecretBackup(t, fixture, map[string]string{
		pathCaFile:      testutil.SecretRefPathMissing,
		pathKeyPassword: testutil.SecretRefSourceMissing,
		pathPassword:    testutil.SecretRefPlain,
	})
	backup.Cluster.TLS.Enable = new(false)

	require.EqualError(t, backup.LoadSecrets(t.Context()), wantTLSDisabledCaFile)
	assert.Equal(t, testutil.SecretRefPlain, derefString(backup.Cluster.Password))
	assert.Equal(t, testutil.SecretRefPathMissing, derefString(backup.Cluster.TLS.CaFile))

	require.EqualError(t, backup.Cluster.applyTLS(flags.NewDefaultAerospikeFlags()), wantCaFileRequiresTLS)
}

// TestBackup_LoadSecrets_AgentTLSWithoutCA checks that Secret Agent TLS settings
// without a CA file are rejected before the agent is contacted: the reference is
// left unresolved.
func TestBackup_LoadSecrets_AgentTLSWithoutCA(t *testing.T) {
	t.Parallel()

	fixture := testutil.NewSecretAgentFixture(t)

	backup := newSecretBackup(t, fixture, map[string]string{pathPassword: testutil.SecretRefPlain})
	backup.SecretAgent.TLSName = new(fixture.Host)

	require.EqualError(t, backup.LoadSecrets(t.Context()), "invalid TLS configuration: secret agent "+
		"--sa-tls-name (secret-agent.tls-name) requires --sa-ca-file (secret-agent.ca-file)")
	assert.Equal(t, testutil.SecretRefPlain, derefString(backup.Cluster.Password))
}

// secretLoader is a DTO of a configuration file.
type secretLoader interface {
	LoadSecrets(ctx context.Context) error
}

// TestLoadSecrets_Documents checks that every configuration file resolves its
// references through its own Secret Agent section, and rejects a reference when the
// section is not set.
func TestLoadSecrets_Documents(t *testing.T) {
	t.Parallel()

	fixture := testutil.NewSecretAgentFixture(t)

	scanBackup := DefaultBackup()
	restore := DefaultRestore()
	serverBackup := DefaultServerBackup()
	serverRestore := DefaultServerRestore()

	tests := []struct {
		name      string
		give      secretLoader
		giveAgent *SecretAgent
		giveUser  **string
	}{
		{
			name: docBackup, give: scanBackup,
			giveAgent: &scanBackup.SecretAgent, giveUser: &scanBackup.Cluster.User,
		},
		{name: docRestore, give: restore, giveAgent: &restore.SecretAgent, giveUser: &restore.Cluster.User},
		{
			name: docSnapshotBackup, give: serverBackup,
			giveAgent: &serverBackup.SecretAgent, giveUser: &serverBackup.Cluster.User,
		},
		{
			name: docSnapshotRestore, give: serverRestore,
			giveAgent: &serverRestore.SecretAgent, giveUser: &serverRestore.Cluster.User,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// A file without references needs no Secret Agent.
			require.NoError(t, tt.give.LoadSecrets(t.Context()))

			*tt.giveUser = new(testutil.SecretRefPlain)

			err := tt.give.LoadSecrets(t.Context())
			require.ErrorIs(t, err, secrets.ErrNoSecretAgent)
			require.ErrorIs(t, err, backup.ErrInvalidConfig)
			require.ErrorContains(t, err, pathUser)

			tt.giveAgent.Address = &fixture.Host
			tt.giveAgent.Port = &fixture.Port

			// A storage setting is resolved like a cluster setting.
			s3Secret := stringAtYAMLPath(reflect.ValueOf(tt.give), pathS3SecretKey)
			require.NotNil(t, s3Secret)

			*s3Secret = new(paddedRefPlain)

			require.NoError(t, tt.give.LoadSecrets(t.Context()))
			assert.Equal(t, testutil.SecretMarker, derefString(*tt.giveUser))
			assert.Equal(t, testutil.SecretMarker, derefString(*s3Secret))
		})
	}
}

// gatedDoc is a configuration file with the section that the TLS gating tests set.
type gatedDoc struct {
	name    string
	loader  secretLoader
	cluster *Cluster
}

// newGatedDocs returns every configuration file with the Secret Agent of the
// fixture and with a reference for the user of the cluster.
func newGatedDocs(fixture testutil.SecretFixture) []gatedDoc {
	scanBackup := DefaultBackup()
	restore := DefaultRestore()
	serverBackup := DefaultServerBackup()
	serverRestore := DefaultServerRestore()

	for _, agent := range []*SecretAgent{
		&scanBackup.SecretAgent, &restore.SecretAgent, &serverBackup.SecretAgent, &serverRestore.SecretAgent,
	} {
		agent.Address = &fixture.Host
		agent.Port = &fixture.Port
	}

	docs := []gatedDoc{
		{name: docBackup, loader: scanBackup, cluster: &scanBackup.Cluster},
		{name: docRestore, loader: restore, cluster: &restore.Cluster},
		{name: docSnapshotBackup, loader: serverBackup, cluster: &serverBackup.Cluster},
		{name: docSnapshotRestore, loader: serverRestore, cluster: &serverRestore.Cluster},
	}

	for _, doc := range docs {
		doc.cluster.User = new(testutil.SecretRefPlain)
	}

	return docs
}

// TestLoadSecrets_TLSDisabled checks for every configuration file that a TLS
// setting while TLS is disabled is rejected before the Secret Agent is contacted:
// no reference is resolved.
func TestLoadSecrets_TLSDisabled(t *testing.T) {
	t.Parallel()

	fixture := testutil.NewSecretAgentFixture(t)

	for _, tt := range newGatedDocs(fixture) {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tls := &ClusterTLS{
				Enable: new(false),
				CaFile: new(testutil.SecretRefPathMissing),
			}
			tt.cluster.TLS = tls

			require.EqualError(t, tt.loader.LoadSecrets(t.Context()), wantTLSDisabledCaFile)
			assert.Equal(t, testutil.SecretRefPlain, derefString(tt.cluster.User))
			assert.Equal(t, testutil.SecretRefPathMissing, derefString(tls.CaFile))
		})
	}
}

// TestLoadSecrets_TLSDisabledDefaults checks for every configuration file that the
// default TLS section, which has TLS disabled and the default protocols, resolves
// the other references.
func TestLoadSecrets_TLSDisabledDefaults(t *testing.T) {
	t.Parallel()

	fixture := testutil.NewSecretAgentFixture(t)

	for _, tt := range newGatedDocs(fixture) {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.cluster.TLS = defaultClusterTLS()

			require.NoError(t, tt.loader.LoadSecrets(t.Context()))
			assert.Equal(t, testutil.SecretMarker, derefString(tt.cluster.User))
		})
	}
}

// TestLoadSecrets_NoTLSSection checks for every configuration file that a file
// without the TLS section, which has TLS disabled, resolves its other references.
func TestLoadSecrets_NoTLSSection(t *testing.T) {
	t.Parallel()

	fixture := testutil.NewSecretAgentFixture(t)

	for _, tt := range newGatedDocs(fixture) {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.cluster.TLS = nil

			require.NoError(t, tt.loader.LoadSecrets(t.Context()))
			assert.Equal(t, testutil.SecretMarker, derefString(tt.cluster.User))
		})
	}
}

// TestLoadSecrets_TLSEnabled checks for every configuration file that the
// references of the TLS settings are resolved when TLS is enabled.
func TestLoadSecrets_TLSEnabled(t *testing.T) {
	t.Parallel()

	fixture := testutil.NewSecretAgentFixture(t)

	for _, tt := range newGatedDocs(fixture) {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.cluster.TLS = &ClusterTLS{
				Enable: new(true),
				CaFile: new(testutil.SecretRefPathMissing),
			}

			err := tt.loader.LoadSecrets(t.Context())
			require.ErrorIs(t, err, secrets.ErrUnusableSecret)
			require.ErrorContains(t, err, pathCaFile)
		})
	}
}

// TestCluster_PasswordErrorsOmitValue checks that the value of a b64: password
// source typed in the file never reaches the error of the DTO-to-model conversion.
func TestCluster_PasswordErrorsOmitValue(t *testing.T) {
	t.Parallel()

	const wantNotBase64 = `the "b64:" value is not valid Base64`

	source := "b64:" + testutil.SecretMarker + "!"

	tests := []struct {
		name string
		// give is the YAML path of the password.
		give    string
		wantErr string
	}{
		{name: "password", give: pathPassword, wantErr: "failed to set password: " + wantNotBase64},
		{name: "key password", give: pathKeyPassword, wantErr: "failed to set tls key file password: " + wantNotBase64},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backup := DefaultBackup()
			backup.Cluster.TLS.Enable = new(true)
			*stringAtYAMLPath(reflect.ValueOf(backup), tt.give) = &source

			_, err := backup.Cluster.ToAerospikeConfig()
			require.EqualError(t, err, tt.wantErr)
		})
	}
}

// TestCluster_PasswordFileErrors checks that the error of the DTO-to-model
// conversion names the file of a file: password source typed in the file, with the
// reason of the operating system.
func TestCluster_PasswordFileErrors(t *testing.T) {
	t.Parallel()

	missing := filepath.Join(t.TempDir(), "missing-password")
	source := "file:" + missing

	tests := []struct {
		name string
		// give is the YAML path of the password.
		give string
	}{
		{name: "password", give: pathPassword},
		{name: "key password", give: pathKeyPassword},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backup := DefaultBackup()
			backup.Cluster.TLS.Enable = new(true)
			*stringAtYAMLPath(reflect.ValueOf(backup), tt.give) = &source

			_, err := backup.Cluster.ToAerospikeConfig()
			require.ErrorContains(t, err, "failed to read the password from file "+missing+": ")
			require.ErrorIs(t, err, fs.ErrNotExist)
		})
	}
}

// yamlDocument returns a YAML document that sets every given path to value.
func yamlDocument(t *testing.T, paths []string, value string) []byte {
	t.Helper()

	doc := make(map[string]any)

	for _, path := range paths {
		keys := strings.Split(path, ".")
		section := doc

		for _, key := range keys[:len(keys)-1] {
			next, ok := section[key].(map[string]any)
			if !ok {
				next = make(map[string]any)
				section[key] = next
			}

			section = next
		}

		section[keys[len(keys)-1]] = value
	}

	data, err := yaml.Marshal(doc)
	require.NoError(t, err)

	return data
}

// TestSecretFieldsParity checks that every secret-capable setting with a YAML path
// is a real key of the scan configuration files, and pins the subset that the
// snapshot configuration files have.
func TestSecretFieldsParity(t *testing.T) {
	t.Parallel()

	var paths []string

	for _, field := range append(secrets.Fields(), secrets.KeySecretField()) {
		if field.YAMLPath != "" {
			paths = append(paths, field.YAMLPath)
		}
	}

	require.NotEmpty(t, paths)

	wantServer := []string{
		pathUser, pathPassword,
		pathCaFile, pathCertFile, pathTLSKeyFile, pathKeyPassword,
		"aws.s3.bucket-name", pathS3Region, "aws.s3.profile",
		"aws.s3.endpoint-override", "aws.s3.access-key-id", pathS3SecretKey,
	}

	tests := []struct {
		name string
		give any
		want []string
	}{
		{name: docBackup, give: DefaultBackup(), want: paths},
		{name: docRestore, give: DefaultRestore(), want: paths},
		{name: docSnapshotBackup, give: DefaultServerBackup(), want: wantServer},
		{name: docSnapshotRestore, give: DefaultServerRestore(), want: wantServer},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// The file sets only the paths the command has: unknown keys are rejected.
			document := string(yamlDocument(t, tt.want, testutil.SecretMarker))
			decoder := yaml.NewDecoder(strings.NewReader(document))
			decoder.KnownFields(true)
			require.NoError(t, decoder.Decode(tt.give))

			root := reflect.ValueOf(tt.give)

			var got []string

			for _, path := range paths {
				field := stringAtYAMLPath(root, path)
				if field == nil {
					continue
				}

				assert.Equal(t, testutil.SecretMarker, derefString(*field), path)

				got = append(got, path)
			}

			assert.ElementsMatch(t, tt.want, got)
		})
	}
}
