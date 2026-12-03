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

package flags

import (
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/aerospike/absctl/internal/secrets"
	"github.com/aerospike/absctl/internal/testutil"
	"github.com/aerospike/backup-go"
	asFlags "github.com/aerospike/tools-common-go/flags"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	argUser           = "--user"
	argHost           = "--host"
	argPort           = "--port"
	argPassword       = "--password"
	argTLSEnable      = "--tls-enable"
	argTLSKeyPassword = "--tls-keyfile-password" //nolint:gosec // It is a flag name, not a hardcoded password.
	argTLSCaFile      = "--tls-cafile"
	argTLSCertFile    = "--tls-certfile"
	argTLSKeyFile     = "--tls-keyfile"
	argTLSName        = "--tls-name"
	argTLSCaPath      = "--tls-capath"
	argTLSProtocols   = "--tls-protocols"
	argSaTLSName      = "--sa-tls-name"
	argSaCertFile     = "--sa-cert-file"
	argSaKeyFile      = "--sa-key-file"
	argKeyFile        = "--encryption-key-file"
	argKeyEnv         = "--encryption-key-env"
	argKeySecret      = "--encryption-key-secret"
	argS3Region       = "--s3-region"
	argGcpKeyPath     = "--gcp-key-path"

	// flagPrefix starts the name of a flag on the command line.
	flagPrefix = "--"
	// b64Source starts a Base64 password or certificate source.
	b64Source = "b64:"
	// wantTypedValue is what the error of a typed flag says about the value it
	// expects.
	wantTypedValue = "expected a value of type "
	wantTypedInt   = wantTypedValue + "int"
	// What the error of a password flag that cannot be set starts with.
	wantSetPassword    = "failed to set " + argPassword + ": "
	wantSetKeyPassword = "failed to set " + argTLSKeyPassword + ": "

	literalPort = 3100
	// refLikePassword is a password source whose content is a Secret Agent reference.
	refLikePassword = "b64:c2VjcmV0czpyZXM6cGxhaW4=" //nolint:gosec // It is the Base64 form of a test reference.
)

// secretFlags holds the flag structs of a command built by newSecretCmd.
type secretFlags struct {
	app         *App
	aerospike   *asFlags.AerospikeFlags
	encryption  *Encryption
	aws         *AwsS3
	gcp         *GcpStorage
	secretAgent *SecretAgent
}

// secretValues is what a command resolved its secret-capable flags to. A setting
// that kept its default is left empty.
type secretValues struct {
	User        string
	Seeds       string
	Port        int
	Password    string
	KeyPassword string
	CaFile      string
	CertFile    string
	TLSKeyFile  string
	TLSName     string
	CaPath      string
	Protocols   string
	KeyFile     string
	KeyEnv      string
	KeySecret   string
	S3Region    string
	GcpKeyPath  string
}

func (f *secretFlags) values() secretValues {
	v := secretValues{
		User:        f.aerospike.User,
		Seeds:       f.aerospike.Seeds.String(),
		Port:        f.aerospike.DefaultPort,
		Password:    f.aerospike.Password.String(),
		KeyPassword: f.aerospike.TLSKeyFilePass.String(),
		CaFile:      string(f.aerospike.TLSRootCAFile),
		CertFile:    string(f.aerospike.TLSCertFile),
		TLSKeyFile:  string(f.aerospike.TLSKeyFile),
		TLSName:     f.aerospike.TLSName,
		CaPath:      f.aerospike.TLSRootCAPath.String(),
		Protocols:   f.aerospike.TLSProtocols.String(),
		KeyFile:     f.encryption.KeyFile,
		KeyEnv:      f.encryption.KeyEnv,
		KeySecret:   f.encryption.KeySecret,
		S3Region:    f.aws.Region,
		GcpKeyPath:  f.gcp.KeyFile,
	}

	defaults := asFlags.NewDefaultAerospikeFlags()

	if v.Seeds == defaults.Seeds.String() {
		v.Seeds = ""
	}

	if v.Port == defaults.DefaultPort {
		v.Port = 0
	}

	if v.Protocols == defaults.TLSProtocols.String() {
		v.Protocols = ""
	}

	return v
}

// newSecretCmd builds a command with the flag sets that hold secret-capable flags,
// registered the way the real commands register them.
func newSecretCmd(t *testing.T) (*cobra.Command, *secretFlags) {
	t.Helper()

	f := &secretFlags{
		app:         NewApp(),
		aerospike:   asFlags.NewDefaultAerospikeFlags(),
		encryption:  NewEncryption(OperationBackup),
		aws:         NewAwsS3(OperationBackup),
		gcp:         NewGcpStorage(OperationBackup),
		secretAgent: NewSecretAgent(),
	}

	aerospikeSet := f.aerospike.NewFlagSet(asFlags.DefaultWrapHelpString)
	PrepareAerospikeFlags(aerospikeSet)

	cmd := &cobra.Command{Use: "test"}
	cmd.SetContext(t.Context())
	cmd.Flags().AddFlagSet(aerospikeSet)
	cmd.Flags().AddFlagSet(f.encryption.NewFlagSet())
	cmd.Flags().AddFlagSet(f.aws.NewFlagSet())
	cmd.Flags().AddFlagSet(f.gcp.NewFlagSet())
	cmd.Flags().AddFlagSet(f.secretAgent.NewFlagSet())

	return cmd, f
}

// agentArgs returns the flags that point to the Secret Agent of the fixture.
func agentArgs(fixture testutil.SecretFixture) []string {
	return []string{"--sa-address", fixture.Host, "--sa-port", strconv.Itoa(fixture.Port)}
}

// padded returns ref in the white space that may surround a reference.
func padded(ref string) string {
	return " \t" + ref + "\n"
}

func TestApp_PreRun_Secrets(t *testing.T) {
	t.Parallel()

	fixture := testutil.NewSecretAgentFixture(t)

	tests := []struct {
		name string
		give []string
		want secretValues
	}{
		{
			name: "plain flags",
			give: []string{argUser, testutil.SecretRefPlain, argS3Region, testutil.SecretRefPlain},
			want: secretValues{User: testutil.SecretMarker, S3Region: testutil.SecretMarker},
		},
		{
			name: "typed flags are parsed after resolution",
			give: []string{argPort, testutil.SecretRefPort, argHost, testutil.SecretRefHost},
			want: secretValues{Port: testutil.SecretPort, Seeds: testutil.SecretHost},
		},
		{
			name: "literal after a reference wins",
			give: []string{argPort, testutil.SecretRefPort, argPort, strconv.Itoa(literalPort)},
			want: secretValues{Port: literalPort},
		},
		{
			name: "password",
			give: []string{argPassword, testutil.SecretRefPlain},
			want: secretValues{Password: testutil.SecretMarker},
		},
		{
			name: "password stored in the agent as a source",
			give: []string{argPassword, testutil.SecretRefSource},
			want: secretValues{Password: testutil.SecretSourcePassword},
		},
		{
			name: "password stored in the agent as a file source",
			give: []string{argPassword, testutil.SecretRefSourceFile},
			want: secretValues{Password: testutil.SecretFileData},
		},
		{
			name: "literal password source",
			give: []string{argPassword, testutil.SecretSource},
			want: secretValues{Password: testutil.SecretSourcePassword},
		},
		{
			// A reference is the same text for every flag, whatever its type.
			name: "references in white space",
			give: []string{
				argUser, padded(testutil.SecretRefPlain),
				argPassword, padded(testutil.SecretRefPlain),
				argPort, padded(testutil.SecretRefPort),
				argTLSEnable,
				argTLSCaFile, padded(testutil.SecretRefPEM),
			},
			want: secretValues{
				User:     testutil.SecretMarker,
				Password: testutil.SecretMarker,
				Port:     testutil.SecretPort,
				CaFile:   testutil.SecretPEM,
			},
		},
		{
			name: "reference after a bad literal password wins",
			give: []string{argPassword, b64Source, argPassword, testutil.SecretRefPlain},
			want: secretValues{Password: testutil.SecretMarker},
		},
		{
			// The content of a literal source is the password, even when it looks
			// like a reference: it is neither resolved nor reported.
			name: "literal password source that holds a reference",
			give: []string{argPassword, refLikePassword},
			want: secretValues{Password: testutil.SecretRefPlain},
		},
		{
			name: "TLS settings with TLS enabled",
			give: []string{
				argTLSEnable,
				argTLSCaFile, testutil.SecretRefPEM,
				argTLSCertFile, testutil.SecretRefPath,
				argTLSKeyFile, testutil.SecretRefPEM,
				argTLSKeyPassword, testutil.SecretRefPlain,
				argTLSName, testutil.SecretRefPlain,
			},
			want: secretValues{
				CaFile:      testutil.SecretPEM,
				CertFile:    testutil.SecretFileData,
				TLSKeyFile:  testutil.SecretPEM,
				KeyPassword: testutil.SecretMarker,
				TLSName:     testutil.SecretMarker,
			},
		},
		{
			name: "TLS CA path and protocols with TLS enabled",
			give: []string{
				argTLSEnable,
				argTLSCaPath, testutil.SecretRefDir,
				argTLSProtocols, testutil.SecretRefProtocols,
			},
			want: secretValues{
				// The CA path is a directory, read as the list of its files.
				CaPath:    "[" + testutil.SecretFileData + "]",
				Protocols: testutil.SecretProtocols,
			},
		},
		{
			name: "reference after a literal certificate wins",
			give: []string{argTLSEnable, argTLSCaFile, fixture.ExistingFile, argTLSCaFile, testutil.SecretRefPEM},
			want: secretValues{CaFile: testutil.SecretPEM},
		},
		{
			// As a literal TLS setting is not used while TLS is disabled, its
			// reference is not resolved then, whatever it refers to. The TLS name
			// is a plain string, so it keeps the reference as text.
			name: "TLS settings with TLS disabled are not resolved",
			give: []string{
				argTLSCaFile, testutil.SecretRefPathMissing,
				argTLSKeyPassword, testutil.SecretRefSourceMissing,
				argTLSName, testutil.SecretRefPlain,
				argTLSCaPath, testutil.SecretRefPathMissing,
				argTLSProtocols, testutil.SecretRefPlain,
			},
			want: secretValues{TLSName: testutil.SecretRefPlain},
		},
		{
			name: "encryption key file path",
			give: []string{argKeyFile, testutil.SecretRefPath},
			want: secretValues{KeyFile: fixture.ExistingFile},
		},
		{
			name: "encryption key content in key file goes to the key secret",
			give: []string{argKeyFile, testutil.SecretRefPEM},
			want: secretValues{KeySecret: testutil.SecretRefPEM},
		},
		{
			name: "encryption key env name",
			give: []string{argKeyEnv, testutil.SecretRefEnv},
			want: secretValues{KeyEnv: testutil.SecretEnvName},
		},
		{
			name: "encryption key content in key env goes to the key secret",
			give: []string{argKeyEnv, testutil.SecretRefPEM},
			want: secretValues{KeySecret: testutil.SecretRefPEM},
		},
		{
			name: "credential file path",
			give: []string{argGcpKeyPath, testutil.SecretRefPath},
			want: secretValues{GcpKeyPath: fixture.ExistingFile},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cmd, f := newSecretCmd(t)
			require.NoError(t, cmd.ParseFlags(append(tt.give, agentArgs(fixture)...)))
			require.NoError(t, f.app.PreRun(cmd, f.secretAgent.GetSecretAgent()))

			assert.Equal(t, tt.want, f.values())
		})
	}
}

func TestApp_PreRun_SecretErrors(t *testing.T) {
	t.Parallel()

	fixture := testutil.NewSecretAgentFixture(t)

	tests := []struct {
		name string
		give []string
		// wantErr lists what the error must name.
		wantErr []string
	}{
		{
			name:    "password source that cannot be read",
			give:    []string{argPassword, testutil.SecretRefSourceMissing},
			wantErr: []string{argPassword, testutil.SecretRefSourceMissing},
		},
		{
			name:    "password with a broken base64 payload",
			give:    []string{argPassword, testutil.SecretRefSourceBad},
			wantErr: []string{argPassword, testutil.SecretRefSourceBad},
		},
		{
			name:    "key password with an empty base64 payload",
			give:    []string{argTLSEnable, argTLSKeyPassword, testutil.SecretRefSourceEmpty},
			wantErr: []string{argTLSKeyPassword, testutil.SecretRefSourceEmpty},
		},
		{
			name:    "certificate that is neither content nor a file",
			give:    []string{argTLSEnable, argTLSCertFile, testutil.SecretRefPathMissing},
			wantErr: []string{argTLSCertFile, testutil.SecretRefPathMissing},
		},
		{
			name:    "certificate with an empty base64 payload",
			give:    []string{argTLSEnable, argTLSCertFile, testutil.SecretRefSourceEmpty},
			wantErr: []string{argTLSCertFile, testutil.SecretRefSourceEmpty},
		},
		{
			name:    "certificate with a broken base64 payload",
			give:    []string{argTLSEnable, argTLSKeyFile, testutil.SecretRefSourceBad},
			wantErr: []string{argTLSKeyFile, testutil.SecretRefSourceBad},
		},
		{
			name:    "typed flag that cannot be parsed",
			give:    []string{argPort, testutil.SecretRefPlain},
			wantErr: []string{argPort, testutil.SecretRefPlain, wantTypedInt},
		},
		{
			// The error must not quote the source nor the password it decodes to.
			name:    "typed flag given a password source",
			give:    []string{argPort, testutil.SecretRefSource},
			wantErr: []string{argPort, testutil.SecretRefSource, wantTypedInt},
		},
		{
			name: "TLS CA path that is not a directory",
			give: []string{argTLSEnable, argTLSCaPath, testutil.SecretRefPathMissing},
			wantErr: []string{
				argTLSCaPath, testutil.SecretRefPathMissing, wantTypedValue + new(asFlags.CertPathFlag).Type(),
			},
		},
		{
			name: "TLS protocols that cannot be parsed",
			give: []string{argTLSEnable, argTLSProtocols, testutil.SecretRefPlain},
			wantErr: []string{
				argTLSProtocols, testutil.SecretRefPlain, wantTypedValue + new(asFlags.TLSProtocolsFlag).Type(),
			},
		},
		{
			name:    "value that is a reference again",
			give:    []string{argPassword, testutil.SecretRefNested},
			wantErr: []string{argPassword, testutil.SecretRefNested},
		},
		{
			name:    "encryption key file that does not exist",
			give:    []string{argKeyFile, testutil.SecretRefPathMissing},
			wantErr: []string{argKeyFile, testutil.SecretRefPathMissing},
		},
		{
			name:    "encryption key file that is a directory",
			give:    []string{argKeyFile, testutil.SecretRefDir},
			wantErr: []string{argKeyFile, testutil.SecretRefDir},
		},
		{
			name:    "encryption key env that is not set",
			give:    []string{argKeyEnv, testutil.SecretRefEnvUnset},
			wantErr: []string{argKeyEnv, testutil.SecretRefEnvUnset},
		},
		{
			name:    "encryption key content with another key secret",
			give:    []string{argKeyFile, testutil.SecretRefPEMMarked, argKeySecret, testutil.SecretRefPlain},
			wantErr: []string{argKeyFile, testutil.SecretRefPEMMarked, argKeySecret},
		},
		{
			name:    "credential instead of the path of its file",
			give:    []string{argGcpKeyPath, testutil.SecretRefJSON},
			wantErr: []string{argGcpKeyPath, testutil.SecretRefJSON},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cmd, f := newSecretCmd(t)
			require.NoError(t, cmd.ParseFlags(append(tt.give, agentArgs(fixture)...)))

			err := f.app.PreRun(cmd, f.secretAgent.GetSecretAgent())
			require.ErrorIs(t, err, secrets.ErrUnusableSecret)

			for _, want := range tt.wantErr {
				require.ErrorContains(t, err, want)
			}

			// Neither a fetched value nor the password that a fetched source decodes
			// to may be quoted.
			assert.NotContains(t, err.Error(), testutil.SecretMarker)
			assert.NotContains(t, err.Error(), testutil.SecretSource)
			assert.NotContains(t, err.Error(), testutil.SecretSourcePassword)
		})
	}
}

func TestApp_PreRun_UnknownSecret(t *testing.T) {
	t.Parallel()

	fixture := testutil.NewSecretAgentFixture(t)

	cmd, f := newSecretCmd(t)
	require.NoError(t, cmd.ParseFlags(append([]string{argPassword, testutil.SecretRefUnknown}, agentArgs(fixture)...)))

	err := f.app.PreRun(cmd, f.secretAgent.GetSecretAgent())
	require.ErrorIs(t, err, backup.ErrSecretAgent)
	require.ErrorContains(t, err, argPassword)
	require.ErrorContains(t, err, testutil.SecretRefUnknown)
}

// TestApp_PreRun_LiteralPasswordErrors checks that a literal password source that
// cannot be read passes flag parsing, where pflag would print the whole flag value,
// and is reported by PreRun: with the environment variable that the user has to
// fix, and without the value of a b64: source.
func TestApp_PreRun_LiteralPasswordErrors(t *testing.T) {
	t.Parallel()

	const (
		unsetEnv     = "ABSCTL_UNSET_" + testutil.SecretMarker
		envSource    = "env:" + unsetEnv
		wantUnsetEnv = "environment variable " + unsetEnv + " is not set or empty"
	)

	tests := []struct {
		name    string
		give    []string
		wantErr string
	}{
		{
			name:    "unset environment variable",
			give:    []string{argPassword, envSource},
			wantErr: wantSetPassword + wantUnsetEnv,
		},
		{
			name:    "unset environment variable with base64",
			give:    []string{argTLSKeyPassword, "env-b64:" + unsetEnv},
			wantErr: wantSetKeyPassword + wantUnsetEnv,
		},
		{
			name:    "broken base64",
			give:    []string{argTLSKeyPassword, b64Source + testutil.SecretMarker + "!"},
			wantErr: wantSetKeyPassword + `the "b64:" value is not valid Base64`,
		},
		{
			name:    "empty base64",
			give:    []string{argPassword, b64Source},
			wantErr: wantSetPassword + `the "b64:" value is empty`,
		},
		{
			// The flag has the value that was typed last, and no Secret Agent is needed.
			name:    "source after a reference",
			give:    []string{argPassword, testutil.SecretRefPlain, argPassword, envSource},
			wantErr: wantSetPassword + wantUnsetEnv,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cmd, f := newSecretCmd(t)
			require.NoError(t, cmd.ParseFlags(tt.give))

			require.EqualError(t, f.app.PreRun(cmd, f.secretAgent.GetSecretAgent()), tt.wantErr)
		})
	}
}

// TestApp_PreRun_LiteralPasswordFile checks that PreRun names the file of a literal
// file: password source that cannot be read, with the reason of the operating
// system.
func TestApp_PreRun_LiteralPasswordFile(t *testing.T) {
	t.Parallel()

	missing := filepath.Join(t.TempDir(), "missing-password")

	cmd, f := newSecretCmd(t)
	require.NoError(t, cmd.ParseFlags([]string{argPassword, "file:" + missing}))

	err := f.app.PreRun(cmd, f.secretAgent.GetSecretAgent())
	require.ErrorContains(t, err, wantSetPassword+"failed to read the password from file "+missing+": ")
	require.ErrorIs(t, err, fs.ErrNotExist)
}

// TestPasswordFlags_SetWithoutPreRun checks that a literal password is set by flag
// parsing alone, for a command that does not call App.PreRun.
func TestPasswordFlags_SetWithoutPreRun(t *testing.T) {
	t.Parallel()

	cmd, f := newSecretCmd(t)
	require.NoError(t, cmd.ParseFlags([]string{
		argPassword, testutil.SecretMarker, argTLSKeyPassword, testutil.SecretSource,
	}))

	assert.Equal(t, testutil.SecretMarker, f.aerospike.Password.String())
	assert.Equal(t, testutil.SecretSourcePassword, f.aerospike.TLSKeyFilePass.String())
}

// TestApp_PreRun_AgentTLSWithoutCA checks that PreRun rejects Secret Agent TLS
// settings without a CA file before the agent is contacted: the reference is left
// unresolved.
func TestApp_PreRun_AgentTLSWithoutCA(t *testing.T) {
	t.Parallel()

	const wantRequiresCA = " requires --sa-ca-file"

	fixture := testutil.NewSecretAgentFixture(t)

	tests := []struct {
		name    string
		give    []string
		wantErr string
	}{
		{
			name:    "TLS name",
			give:    []string{argSaTLSName, fixture.Host},
			wantErr: argSaTLSName + wantRequiresCA,
		},
		{
			name:    "cert file",
			give:    []string{argSaCertFile, fixture.ExistingFile},
			wantErr: argSaCertFile + wantRequiresCA,
		},
		{
			name:    "key file",
			give:    []string{argSaKeyFile, fixture.ExistingFile},
			wantErr: argSaKeyFile + wantRequiresCA,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cmd, f := newSecretCmd(t)
			require.NoError(t, cmd.ParseFlags(append(append(agentArgs(fixture), tt.give...),
				argUser, testutil.SecretRefPlain)))

			require.EqualError(t, f.app.PreRun(cmd, f.secretAgent.GetSecretAgent()), tt.wantErr)
			assert.Equal(t, testutil.SecretRefPlain, f.aerospike.User)
		})
	}
}

// TestApp_PreRun_AgentTLSOnUnixSocket checks that PreRun does not require a CA
// file for an agent on a unix socket, which is local and takes no TLS: the TLS
// settings reach the agent client, which fails to connect to the missing socket.
func TestApp_PreRun_AgentTLSOnUnixSocket(t *testing.T) {
	t.Parallel()

	socket := filepath.Join(t.TempDir(), "missing.sock")

	cmd, f := newSecretCmd(t)
	require.NoError(t, cmd.ParseFlags([]string{
		"--sa-connection-type", "unix", "--sa-address", socket,
		argSaTLSName, "agent.example.com", argUser, testutil.SecretRefPlain,
	}))

	err := f.app.PreRun(cmd, f.secretAgent.GetSecretAgent())
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "--sa-ca-file")
}

// TestTLSEnableAloneUsesTLS pins that --tls-enable without any other TLS flag gives
// the Aerospike client a TLS configuration, verified against the system roots,
// instead of a nil one, which means plaintext. It tests the behavior of
// tools-common-go (fixed in v0.5.1), not a check of absctl: it guards against a
// regression when that dependency is upgraded.
func TestTLSEnableAloneUsesTLS(t *testing.T) {
	t.Parallel()

	cmd, f := newSecretCmd(t)
	require.NoError(t, cmd.ParseFlags([]string{argTLSEnable}))
	require.NoError(t, f.app.PreRun(cmd, f.secretAgent.GetSecretAgent()))

	policy, err := f.aerospike.NewAerospikeConfig().NewClientPolicy()
	require.NoError(t, err)
	require.NotNil(t, policy.TlsConfig)
	assert.False(t, policy.TlsConfig.InsecureSkipVerify)
}

func TestApp_PreRun_NoSecretAgent(t *testing.T) {
	t.Parallel()

	cmd, f := newSecretCmd(t)
	require.NoError(t, cmd.ParseFlags([]string{argPassword, testutil.SecretRefPlain}))

	err := f.app.PreRun(cmd, f.secretAgent.GetSecretAgent())
	require.ErrorIs(t, err, secrets.ErrNoSecretAgent)
	require.ErrorIs(t, err, backup.ErrInvalidConfig)
	require.ErrorContains(t, err, argPassword)
}

// newSecretFlagSet returns every flag set that holds a flag of secrets.Fields, for
// both operations, with the flags wrapped for Secret Agent references.
func newSecretFlagSet(t *testing.T) *pflag.FlagSet {
	t.Helper()

	fs := pflag.NewFlagSet(t.Name(), pflag.ContinueOnError)
	fs.AddFlagSet(aerospikeFlagSet())

	for _, operation := range []Operation{OperationBackup, OperationRestore} {
		fs.AddFlagSet(NewEncryption(operation).NewFlagSet())
		fs.AddFlagSet(NewAwsS3(operation).NewFlagSet())
		fs.AddFlagSet(NewGcpStorage(operation).NewFlagSet())
		fs.AddFlagSet(NewAzureBlob(operation).NewFlagSet())
	}

	WrapFlagsForSecrets(fs)

	return fs
}

// wrappedFlagCase is a flag of secrets.Fields that is not a plain string.
type wrappedFlagCase struct {
	// name is the flag on the command line.
	name string
	// giveLiteral is a value that the flag accepts.
	giveLiteral string
	// want is the wrapper that the flag gets.
	want pflag.Value
}

// wrappedFlagCases returns the flags of secrets.Fields that are not plain strings.
// dir is an existing directory.
func wrappedFlagCases(dir string) []wrappedFlagCase {
	port := strconv.Itoa(literalPort)

	return []wrappedFlagCase{
		{name: argHost, giveLiteral: testutil.SecretHost, want: &deferredSecretValue{}},
		{name: argPort, giveLiteral: port, want: &deferredSecretValue{}},
		{name: argPassword, giveLiteral: testutil.SecretMarker, want: &deferredPasswordValue{}},
		{name: argTLSKeyPassword, giveLiteral: testutil.SecretMarker, want: &deferredPasswordValue{}},
		{name: argTLSCaFile, giveLiteral: testutil.SecretSource, want: &deferredCertValue{}},
		{name: argTLSCertFile, giveLiteral: testutil.SecretSource, want: &deferredCertValue{}},
		{name: argTLSKeyFile, giveLiteral: testutil.SecretSource, want: &deferredCertValue{}},
		{name: argTLSCaPath, giveLiteral: dir, want: &deferredSecretValue{}},
		{name: argTLSProtocols, giveLiteral: testutil.SecretProtocols, want: &deferredSecretValue{}},
	}
}

// TestWrapFlagsForSecrets pins the wrapper of every flag of secrets.Fields that is
// not a plain string, and checks that the flag accepts a reference during flag
// parsing, reports it as pending and drops it for a literal.
func TestWrapFlagsForSecrets(t *testing.T) {
	t.Parallel()

	for _, tt := range wrappedFlagCases(t.TempDir()) {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flag := newSecretFlagSet(t).Lookup(strings.TrimPrefix(tt.name, flagPrefix))
			require.NotNil(t, flag)
			require.IsType(t, tt.want, flag.Value)

			require.NoError(t, flag.Value.Set(testutil.SecretRefPlain))
			assert.Equal(t, testutil.SecretRefPlain, flag.Value.String())
			assert.Equal(t, testutil.SecretRefPlain, flagTarget{flag: flag}.Value())

			require.NoError(t, flag.Value.Set(tt.giveLiteral))
			assert.Empty(t, flagTarget{flag: flag}.Value(), "a literal drops the pending reference")
		})
	}
}

// TestWrapFlagsForSecrets_PlainStrings checks that every other flag of
// secrets.Fields is a plain string flag, which accepts a reference as is and stays
// unwrapped. A flag of another type fails here until wrappedFlagCases pins its
// wrapper.
func TestWrapFlagsForSecrets_PlainStrings(t *testing.T) {
	t.Parallel()

	wrapped := make(map[string]bool)
	for _, tt := range wrappedFlagCases(t.TempDir()) {
		wrapped[tt.name] = true
	}

	for _, field := range secrets.Fields() {
		if wrapped[flagPrefix+field.Flag] {
			continue
		}

		t.Run(field.Flag, func(t *testing.T) {
			t.Parallel()

			flag := newSecretFlagSet(t).Lookup(field.Flag)
			require.NotNil(t, flag)
			assert.Equal(t, stringFlagType, flag.Value.Type())
			assert.NotImplements(t, (*deferredValue)(nil), flag.Value)

			require.NoError(t, flag.Value.Set(testutil.SecretRefPlain))
			assert.Equal(t, testutil.SecretRefPlain, flag.Value.String())
			assert.Equal(t, testutil.SecretRefPlain, flagTarget{flag: flag}.Value())
		})
	}
}
