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

package secrets

import (
	"encoding/base64"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/aerospike/absctl/internal/testutil"
	"github.com/aerospike/backup-go"
	asFlags "github.com/aerospike/tools-common-go/flags"
	"github.com/aerospike/tools-common-go/secretagent"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testResource = "res"
	testKey      = "key"
	testRef      = "secrets:res:key"
	testOtherRef = "secrets:res:other"
	// testMarker is part of every fetched value that must never reach an error.
	testMarker     = testutil.SecretMarker
	testPEM        = testutil.SecretPEM
	testSource     = testutil.SecretSource
	testPassword   = testutil.SecretSourcePassword
	testLiteral    = "literal-value"
	testTarget     = "target-name"
	testMissingDir = "/nonexistent/"
	// testMissingFile is the path of a file that does not exist.
	testMissingFile = testMissingDir + testMarker
	// testHost and testClosedPort are an address that nothing listens on, so a
	// connection to it is refused at once.
	testHost       = "127.0.0.1"
	testClosedPort = 1
	// unsetEnvName is the name of an environment variable that is not set.
	unsetEnvName = "ABSCTL_UNSET_" + testMarker
	// brokenB64 is a b64: source whose payload, brokenB64Payload, is not Base64.
	brokenB64Payload = testMarker + "!"
	brokenB64        = b64Prefix + brokenB64Payload
	certFileName     = "cert.pem"
	// spaceBefore and spaceAfter are the white space that may surround a reference.
	spaceBefore = " \t"
	spaceAfter  = "\r\n"
	// testPaddedRef is testRef in white space.
	testPaddedRef = spaceBefore + testRef + spaceAfter

	fileSource   = "file:"
	envSource    = "env:"
	envB64Source = "env-b64:"

	// What the errors say about a value that cannot be used.
	wantExistingFile = "existing file"
	wantNotBase64    = "not valid Base64"
	wantNotSet       = "not set or empty"
	wantTypedValue   = "a value of type int"
	wantAnotherRef   = "another Secret Agent reference"
	wantPasswordSrc  = "password source"
	// msgKeptValue explains the check of a password flag after a failed set.
	msgKeptValue = "a failed set must keep the previous value"
	// msgKind names the kind that an assertion is about.
	msgKind = "kind %d"

	flagUser      = "user"
	flagPlain     = "s3-region"
	flagPassword  = "password"
	flagKeyFile   = "encryption-key-file"
	flagKeyEnv    = "encryption-key-env"
	flagKeySecret = "encryption-key-secret"
	flagFilePath  = "gcp-key-path"
)

// memTarget is an in-memory secrets.Target.
type memTarget struct {
	name     string
	value    string
	storeErr error
}

func (m *memTarget) Name() string { return m.name }

func (m *memTarget) Value() string { return m.value }

func (m *memTarget) Store(val string) error {
	if m.storeErr != nil {
		return m.storeErr
	}

	m.value = val

	return nil
}

// describedTarget is a memTarget that says which values it accepts.
type describedTarget struct {
	memTarget

	expected string
}

func (d *describedTarget) Expected() string { return d.expected }

// newAgentConfig starts a fake Secret Agent that serves value under testRef.
func newAgentConfig(t *testing.T, value string) *backup.SecretAgentConfig {
	t.Helper()

	host, port := testutil.NewSecretAgent(t, map[string]map[string]string{
		testResource: {testKey: value},
	})

	return agentConfig(host, port)
}

func agentConfig(host string, port int) *backup.SecretAgentConfig {
	connType := secretagent.ConnectionTypeTCP

	return &backup.SecretAgentConfig{ConnectionType: &connType, Address: &host, Port: &port}
}

// lookupByFlag returns a lookup that serves targets by flag name.
func lookupByFlag(targets map[string]*memTarget) func(Field) Target {
	return func(field Field) Target {
		target, ok := targets[field.Flag]
		if !ok {
			return nil
		}

		return target
	}
}

func TestFields(t *testing.T) {
	t.Parallel()

	// The whole list. The help, the documentation and both input paths are built
	// from it, so a setting cannot be added, removed or changed without changing
	// this copy as well. A setting without a YAML path accepts a reference on the
	// command line only.
	want := []Field{
		{Flag: "host", Kind: KindPlain},
		{Flag: "port", Kind: KindPlain},
		{Flag: flagUser, YAMLPath: "cluster.user", Kind: KindPlain},
		{Flag: flagPassword, YAMLPath: "cluster.password", Kind: KindPassword},
		{Flag: "tls-name", Kind: KindPlain, TLS: true},
		{Flag: "tls-cafile", YAMLPath: "cluster.tls.cafile", Kind: KindPEMOrPath, TLS: true},
		{Flag: "tls-capath", Kind: KindPlain, TLS: true},
		{Flag: "tls-certfile", YAMLPath: "cluster.tls.certfile", Kind: KindPEMOrPath, TLS: true},
		{Flag: "tls-keyfile", YAMLPath: "cluster.tls.keyfile", Kind: KindPEMOrPath, TLS: true},
		{
			Flag: "tls-keyfile-password", YAMLPath: "cluster.tls.keyfile-password",
			Kind: KindPassword, TLS: true,
		},
		{Flag: "tls-protocols", Kind: KindPlain, TLS: true},
		{Flag: flagKeyFile, YAMLPath: "encryption.key-file", Kind: KindKeyFile},
		{Flag: flagKeyEnv, YAMLPath: "encryption.key-env", Kind: KindKeyEnv},
		{Flag: "s3-bucket-name", YAMLPath: "aws.s3.bucket-name", Kind: KindPlain},
		{Flag: flagPlain, YAMLPath: "aws.s3.region", Kind: KindPlain},
		{Flag: "s3-profile", YAMLPath: "aws.s3.profile", Kind: KindPlain},
		{Flag: "s3-endpoint-override", YAMLPath: "aws.s3.endpoint-override", Kind: KindPlain},
		{Flag: "s3-access-key-id", YAMLPath: "aws.s3.access-key-id", Kind: KindPlain},
		{Flag: "s3-secret-access-key", YAMLPath: "aws.s3.secret-access-key", Kind: KindPlain},
		{Flag: "s3-storage-class", YAMLPath: "aws.s3.storage-class", Kind: KindPlain},
		{Flag: "s3-tier", YAMLPath: "aws.s3.tier", Kind: KindPlain},
		{Flag: "azure-account-name", YAMLPath: "azure.blob.account-name", Kind: KindPlain},
		{Flag: "azure-account-key", YAMLPath: "azure.blob.account-key", Kind: KindPlain},
		{Flag: "azure-tenant-id", YAMLPath: "azure.blob.tenant-id", Kind: KindPlain},
		{Flag: "azure-client-id", YAMLPath: "azure.blob.client-id", Kind: KindPlain},
		{Flag: "azure-client-secret", YAMLPath: "azure.blob.client-secret", Kind: KindPlain},
		{Flag: "azure-endpoint", YAMLPath: "azure.blob.endpoint", Kind: KindPlain},
		{Flag: "azure-container-name", YAMLPath: "azure.blob.container-name", Kind: KindPlain},
		{Flag: "azure-access-tier", YAMLPath: "azure.blob.access-tier", Kind: KindPlain},
		{Flag: flagFilePath, YAMLPath: "gcp.storage.key-path", Kind: KindFilePath},
		{Flag: "gcp-bucket-name", YAMLPath: "gcp.storage.bucket-name", Kind: KindPlain},
		{Flag: "gcp-endpoint-override", YAMLPath: "gcp.storage.endpoint-override", Kind: KindPlain},
	}

	assert.ElementsMatch(t, want, Fields())

	// The key secret setting is resolved by backup-go, not here.
	keySecret := KeySecretField()
	assert.Equal(t, Field{Flag: flagKeySecret, YAMLPath: "encryption.key-secret", Kind: KindPlain}, keySecret)

	for _, field := range Fields() {
		assert.NotEqual(t, keySecret.Flag, field.Flag)
		assert.NotEqual(t, keySecret.YAMLPath, field.YAMLPath)
	}
}

func TestKinds(t *testing.T) {
	t.Parallel()

	assert.Len(t, kindRules, int(kindEnd)-1, "every Kind needs exactly one rule")

	for kind := KindPlain; kind < kindEnd; kind++ {
		rule, err := ruleOf(kind)
		require.NoError(t, err, msgKind, kind)
		require.ErrorIs(t, rule.unusable(), ErrUnusableSecret, msgKind, kind)

		// Only a kind that accepts any value has nothing to say about what it expects.
		assert.Equal(t, kind != KindPlain, rule.expected != "", msgKind, kind)
		// A key location must be checked, or a key could be used as a location.
		assert.False(t, rule.keyLocation && rule.exists == nil, msgKind, kind)
	}

	for _, kind := range []Kind{0, kindEnd} {
		_, err := ruleOf(kind)
		require.Error(t, err, msgKind, kind)

		_, err = Normalize(kind, testLiteral)
		require.Error(t, err, msgKind, kind)
	}

	for _, field := range append(Fields(), KeySecretField()) {
		_, err := ruleOf(field.Kind)
		require.NoError(t, err, field.Flag)
	}
}

func TestReference(t *testing.T) {
	t.Parallel()

	const refWithoutResource = "secrets:" + testKey

	tests := []struct {
		name   string
		give   string
		want   string
		wantOK bool
	}{
		{name: "reference with a resource", give: testRef, want: testRef, wantOK: true},
		{name: "reference without a resource", give: refWithoutResource, want: refWithoutResource, wantOK: true},
		{name: "surrounding white space", give: testPaddedRef, want: testRef, wantOK: true},
		{name: "literal", give: testLiteral},
		{name: "reference inside a literal", give: testLiteral + testRef},
		{name: "white space only", give: spaceBefore},
		{name: "empty", give: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, ok := Reference(tt.give)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestResolve(t *testing.T) {
	t.Parallel()

	keyPath := filepath.Join(t.TempDir(), "private.pem")
	require.NoError(t, os.WriteFile(keyPath, []byte(testPEM), 0o600))

	tests := []struct {
		name string
		// giveSecret is the value the Secret Agent serves under testRef.
		giveSecret string
		give       map[string]string
		want       map[string]string
	}{
		{
			name:       "plain value is stored as is",
			giveSecret: testMarker,
			give:       map[string]string{flagPlain: testRef},
			want:       map[string]string{flagPlain: testMarker},
		},
		{
			name:       "several references",
			giveSecret: testMarker,
			give:       map[string]string{flagPlain: testRef, flagPassword: testRef},
			want:       map[string]string{flagPlain: testMarker, flagPassword: testMarker},
		},
		{
			name:       "surrounding spaces of a reference are ignored",
			giveSecret: testMarker,
			give:       map[string]string{flagPlain: testPaddedRef},
			want:       map[string]string{flagPlain: testMarker},
		},
		{
			name:       "literal value is left untouched",
			giveSecret: testMarker,
			give:       map[string]string{flagPlain: testLiteral},
			want:       map[string]string{flagPlain: testLiteral},
		},
		{
			name:       "key file path is stored as is",
			giveSecret: keyPath,
			give:       map[string]string{flagKeyFile: testRef, flagKeySecret: ""},
			want:       map[string]string{flagKeyFile: keyPath, flagKeySecret: ""},
		},
		{
			name:       "key content in key file moves the reference to the key secret",
			giveSecret: testPEM,
			give:       map[string]string{flagKeyFile: testRef, flagKeySecret: ""},
			want:       map[string]string{flagKeyFile: "", flagKeySecret: testRef},
		},
		{
			name:       "key content with the same key secret reference",
			giveSecret: testPEM,
			give:       map[string]string{flagKeyFile: testRef, flagKeySecret: testRef},
			want:       map[string]string{flagKeyFile: "", flagKeySecret: testRef},
		},
		{
			name:       "key env name is stored as is",
			giveSecret: testutil.SecretEnvName,
			give:       map[string]string{flagKeyEnv: testRef, flagKeySecret: ""},
			want:       map[string]string{flagKeyEnv: testutil.SecretEnvName, flagKeySecret: ""},
		},
		{
			name:       "key content in key env moves the reference to the key secret",
			giveSecret: testPEM,
			give:       map[string]string{flagKeyEnv: testRef, flagKeySecret: ""},
			want:       map[string]string{flagKeyEnv: "", flagKeySecret: testRef},
		},
		{
			name:       "credential file path is stored as is",
			giveSecret: keyPath,
			give:       map[string]string{flagFilePath: testRef},
			want:       map[string]string{flagFilePath: keyPath},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			targets := make(map[string]*memTarget, len(tt.give))
			for flag, value := range tt.give {
				targets[flag] = &memTarget{name: flag, value: value}
			}

			err := Resolve(t.Context(), newAgentConfig(t, tt.giveSecret), lookupByFlag(targets))
			require.NoError(t, err)

			got := make(map[string]string, len(targets))
			for flag, target := range targets {
				got[flag] = target.value
			}

			assert.Equal(t, tt.want, got)
		})
	}
}

func TestResolve_Errors(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	tests := []struct {
		name       string
		giveSecret string
		give       map[string]*memTarget
		// wantErr is what the error must say besides the setting and the reference.
		wantErr string
	}{
		{
			name:       "store error is not reported",
			giveSecret: testMarker,
			give: map[string]*memTarget{
				// The error of a real target may quote the value.
				flagPassword: {name: testTarget, value: testRef, storeErr: assert.AnError},
			},
			wantErr: wantPasswordSrc,
		},
		{
			name:       "value that is a reference again",
			giveSecret: testOtherRef + testMarker,
			give:       map[string]*memTarget{flagPlain: {name: testTarget, value: testRef}},
			wantErr:    wantAnotherRef,
		},
		{
			name:       "value that is a reference in white space",
			giveSecret: spaceBefore + testOtherRef + testMarker + spaceAfter,
			give:       map[string]*memTarget{flagPlain: {name: testTarget, value: testRef}},
			wantErr:    wantAnotherRef,
		},
		{
			name:       "key content without a key secret setting",
			giveSecret: testPEM + testMarker,
			give:       map[string]*memTarget{flagKeyFile: {name: testTarget, value: testRef}},
			wantErr:    "key content",
		},
		{
			name:       "key content with another key secret reference",
			giveSecret: testPEM + testMarker,
			give: map[string]*memTarget{
				flagKeyFile:   {name: testTarget, value: testRef},
				flagKeySecret: {name: flagKeySecret, value: testOtherRef},
			},
			wantErr: flagKeySecret + " is already set",
		},
		{
			name:       "key file that does not exist",
			giveSecret: testMissingFile,
			give: map[string]*memTarget{
				flagKeyFile:   {name: testTarget, value: testRef},
				flagKeySecret: {name: flagKeySecret},
			},
			wantErr: wantExistingFile,
		},
		{
			name:       "key file that is a directory",
			giveSecret: dir,
			give:       map[string]*memTarget{flagKeyFile: {name: testTarget, value: testRef}},
			wantErr:    wantExistingFile,
		},
		{
			name:       "key env that is not set",
			giveSecret: unsetEnvName,
			give:       map[string]*memTarget{flagKeyEnv: {name: testTarget, value: testRef}},
			wantErr:    "environment variable",
		},
		{
			name:       "credential instead of the path of its file",
			giveSecret: `{"private_key":"` + testMarker + `"}`,
			give:       map[string]*memTarget{flagFilePath: {name: testTarget, value: testRef}},
			wantErr:    wantExistingFile,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := Resolve(t.Context(), newAgentConfig(t, tt.giveSecret), lookupByFlag(tt.give))
			require.ErrorIs(t, err, ErrUnusableSecret)
			require.NotErrorIs(t, err, assert.AnError)
			require.ErrorContains(t, err, testTarget)
			require.ErrorContains(t, err, testRef)
			require.ErrorContains(t, err, tt.wantErr)
			assert.NotContains(t, err.Error(), testMarker)
			assert.Equal(t, testRef, tt.give[firstKey(tt.give)].value, "the setting must keep its reference")
		})
	}
}

// firstKey returns the key of the target that holds testRef.
func firstKey(targets map[string]*memTarget) string {
	for key, target := range targets {
		if target.value == testRef {
			return key
		}
	}

	return ""
}

func TestResolve_NoSecretAgent(t *testing.T) {
	t.Parallel()

	targets := map[string]*memTarget{
		flagPlain:    {name: flagPlain, value: testLiteral},
		flagPassword: {name: testTarget, value: testRef},
	}

	err := Resolve(t.Context(), nil, lookupByFlag(targets))
	require.ErrorIs(t, err, ErrNoSecretAgent)
	require.ErrorIs(t, err, backup.ErrInvalidConfig)
	require.ErrorContains(t, err, testTarget)
	require.ErrorContains(t, err, testRef)
}

func TestResolve_LiteralsNeedNoSecretAgent(t *testing.T) {
	t.Parallel()

	targets := map[string]*memTarget{flagPassword: {name: testTarget, value: testLiteral}}

	require.NoError(t, Resolve(t.Context(), nil, lookupByFlag(targets)))
	assert.Equal(t, testLiteral, targets[flagPassword].value)
}

func TestResolve_AgentErrors(t *testing.T) {
	t.Parallel()

	host := testHost
	badConnType := "bogus"

	tests := []struct {
		name      string
		give      *backup.SecretAgentConfig
		wantErrIs error
	}{
		{
			name:      "unknown secret",
			give:      newAgentConfig(t, testMarker),
			wantErrIs: backup.ErrSecretAgent,
		},
		{
			name:      "unreachable agent",
			give:      agentConfig(testHost, testClosedPort),
			wantErrIs: backup.ErrSecretAgent,
		},
		{
			name:      "invalid agent configuration",
			give:      &backup.SecretAgentConfig{ConnectionType: &badConnType, Address: &host},
			wantErrIs: backup.ErrInvalidConfig,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			targets := map[string]*memTarget{flagPassword: {name: testTarget, value: testOtherRef}}

			err := Resolve(t.Context(), tt.give, lookupByFlag(targets))
			require.ErrorIs(t, err, tt.wantErrIs)
			require.ErrorContains(t, err, testTarget)
			require.ErrorContains(t, err, testOtherRef)
			assert.Equal(t, testOtherRef, targets[flagPassword].value)
		})
	}
}

func TestResolve_OneClient(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		give map[string]string
		// want is how many Secret Agent clients the run creates.
		want int
	}{
		{
			name: "several references",
			give: map[string]string{flagUser: testRef, flagPassword: testRef, flagPlain: testRef},
			want: 1,
		},
		{name: "one reference", give: map[string]string{flagUser: testLiteral, flagPlain: testRef}, want: 1},
		{name: "no reference", give: map[string]string{flagUser: testLiteral, flagPlain: ""}, want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			targets := make(map[string]*memTarget, len(tt.give))
			for flag, value := range tt.give {
				targets[flag] = &memTarget{name: flag, value: value}
			}

			var clients int

			newClient := func(cfg *backup.SecretAgentConfig) (*secretagent.Client, error) {
				clients++

				return backup.NewSecretAgentClient(cfg)
			}

			err := resolve(t.Context(), newAgentConfig(t, testMarker), lookupByFlag(targets), newClient)
			require.NoError(t, err)
			assert.Equal(t, tt.want, clients)
		})
	}
}

func TestResolve_RejectedValue(t *testing.T) {
	t.Parallel()

	// rejecting returns a target that refuses any value with an error that must not
	// be reported.
	rejecting := func() memTarget {
		return memTarget{name: testTarget, value: testRef, storeErr: assert.AnError}
	}

	plain := rejecting()

	tests := []struct {
		name     string
		giveFlag string
		give     Target
		// wantSuffix is how the error ends.
		wantSuffix string
	}{
		{
			name:       "typed setting of a kind that accepts any value",
			giveFlag:   flagPlain,
			give:       &describedTarget{memTarget: rejecting(), expected: wantTypedValue},
			wantSuffix: ": expected " + wantTypedValue,
		},
		{
			name:       "setting that does not describe its values",
			giveFlag:   flagPlain,
			give:       &plain,
			wantSuffix: ErrUnusableSecret.Error(),
		},
		{
			name:       "setting with an empty description",
			giveFlag:   flagPlain,
			give:       &describedTarget{memTarget: rejecting()},
			wantSuffix: ErrUnusableSecret.Error(),
		},
		{
			name:       "description of the kind wins",
			giveFlag:   flagPassword,
			give:       &describedTarget{memTarget: rejecting(), expected: wantTypedValue},
			wantSuffix: wantPasswordSrc,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := Resolve(t.Context(), newAgentConfig(t, testMarker), func(field Field) Target {
				if field.Flag != tt.giveFlag {
					return nil
				}

				return tt.give
			})
			require.ErrorIs(t, err, ErrUnusableSecret)
			require.NotErrorIs(t, err, assert.AnError)
			assert.True(t, strings.HasSuffix(err.Error(), tt.wantSuffix), err.Error())
			assert.NotContains(t, err.Error(), testMarker)
		})
	}
}

func TestNormalize(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	certFile := filepath.Join(dir, "cert.der")
	certData := "binary content"
	require.NoError(t, os.WriteFile(certFile, []byte(certData), 0o600))

	passwordFile := filepath.Join(dir, "password.txt")
	require.NoError(t, os.WriteFile(passwordFile, []byte(testMarker), 0o600))

	tests := []struct {
		name     string
		giveKind Kind
		give     string
		// wantStored is the prefix of the normalized value.
		wantStored string
		// want is what the setting parses the normalized value to.
		want string
	}{
		{name: "plain", giveKind: KindPlain, give: testMarker, wantStored: testMarker, want: testMarker},
		{name: "password", giveKind: KindPassword, give: testMarker, wantStored: b64Prefix, want: testMarker},
		{name: "empty password", giveKind: KindPassword, give: "", wantStored: "", want: ""},
		{
			name: "password that looks like a source", giveKind: KindPassword,
			give: "b64:ZW52OkhPTUU=", wantStored: b64Prefix, want: "env:HOME",
		},
		{
			name: "password source", giveKind: KindPassword,
			give: testSource, wantStored: b64Prefix, want: testPassword,
		},
		{
			name: "password from a file", giveKind: KindPassword,
			give: fileSource + passwordFile, wantStored: b64Prefix, want: testMarker,
		},
		// Content that ends with a line feed must survive the b64: round trip.
		{
			name: "certificate content", giveKind: KindPEMOrPath,
			give: testPEM, wantStored: b64Prefix, want: testPEM,
		},
		{
			name: "certificate file", giveKind: KindPEMOrPath,
			give: certFile, wantStored: b64Prefix, want: certData,
		},
		{
			name: "certificate from a file source", giveKind: KindPEMOrPath,
			give: fileSource + certFile, wantStored: b64Prefix, want: certData,
		},
		{
			name: "certificate from a base64 source", giveKind: KindPEMOrPath,
			give: testSource, wantStored: b64Prefix, want: testPassword,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			normalized, err := Normalize(tt.giveKind, tt.give)
			require.NoError(t, err)

			// A source is read here once: the stored form does not refer to it.
			assert.True(t, strings.HasPrefix(normalized, tt.wantStored), normalized)
			assert.Equal(t, tt.want, parseAs(t, tt.giveKind, normalized))
		})
	}
}

// parseAs parses val the way a setting of the kind does.
func parseAs(t *testing.T, kind Kind, val string) string {
	t.Helper()

	switch kind {
	case KindPassword:
		var password asFlags.PasswordFlag

		require.NoError(t, SetPassword(&password, val))

		return password.String()
	case KindPEMOrPath:
		var cert asFlags.CertFlag

		require.NoError(t, SetCert(&cert, val))

		return string(cert)
	default:
		return val
	}
}

func TestNormalize_Errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		giveKind Kind
		give     string
	}{
		{name: "password with empty base64", giveKind: KindPassword, give: b64Prefix},
		{name: "password with broken base64", giveKind: KindPassword, give: brokenB64},
		{name: "password from missing file", giveKind: KindPassword, give: fileSource + testMissingFile},
		{name: "password from unset env", giveKind: KindPassword, give: envSource + unsetEnvName},
		{name: "certificate from missing file", giveKind: KindPEMOrPath, give: testMissingFile},
		{name: "certificate with empty base64", giveKind: KindPEMOrPath, give: b64Prefix},
		{name: "certificate with broken base64", giveKind: KindPEMOrPath, give: brokenB64},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := Normalize(tt.giveKind, tt.give)
			require.ErrorIs(t, err, ErrUnusableSecret)
			assert.NotContains(t, err.Error(), testMarker)
		})
	}
}

func TestSetPassword(t *testing.T) {
	t.Parallel()

	// colonPassword has a colon, but no source prefix.
	const colonPassword = "user:" + testMarker

	tests := []struct {
		name string
		give string
		want string
	}{
		{name: "plain password", give: testMarker, want: testMarker},
		{name: "password with a colon", give: colonPassword, want: colonPassword},
		{name: "base64 source", give: testSource, want: testPassword},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// A fetched value and a value that the user typed are read the same way.
			var password, literal asFlags.PasswordFlag

			require.NoError(t, SetPassword(&password, tt.give))
			require.NoError(t, SetLiteralPassword(&literal, tt.give))
			assert.Equal(t, tt.want, password.String())
			assert.Equal(t, tt.want, literal.String())
		})
	}
}

func TestSetPassword_Errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		give string
		// wantSource and wantReason are the source and the reason that the error names.
		wantSource string
		wantReason string
	}{
		{
			name: "missing file", give: fileSource + testMissingFile,
			wantSource: fileSource, wantReason: "file cannot be read",
		},
		{
			name: "unset environment variable", give: envSource + unsetEnvName,
			wantSource: envSource, wantReason: wantNotSet,
		},
		{
			name: "unset environment variable with base64", give: envB64Source + unsetEnvName,
			wantSource: envB64Source, wantReason: wantNotSet,
		},
		{name: "broken base64", give: brokenB64, wantSource: b64Prefix, wantReason: wantNotBase64},
		{name: "empty base64", give: b64Prefix, wantSource: b64Prefix, wantReason: "the value is empty"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			password := asFlags.PasswordFlag(testPassword)

			err := SetPassword(&password, tt.give)
			require.ErrorContains(t, err, strconv.Quote(tt.wantSource))
			require.ErrorContains(t, err, tt.wantReason)
			assert.NotContains(t, err.Error(), testMarker)
			assert.Equal(t, testPassword, password.String(), msgKeptValue)
		})
	}
}

// TestPasswordSources_Env is not parallel: it sets an environment variable.
func TestPasswordSources_Env(t *testing.T) {
	const envName = "ABSCTL_TEST_PASSWORD_SOURCE"

	tests := []struct {
		name string
		// giveEnv is the value of the environment variable envName.
		giveEnv string
		give    string
		want    string
		// wantErr is the reason that the error names, or empty when the source is read.
		wantErr string
	}{
		{name: "env", giveEnv: testMarker, give: envSource + envName, want: testMarker},
		{
			name: "env-b64", giveEnv: strings.TrimPrefix(testSource, b64Prefix),
			give: envB64Source + envName, want: testPassword,
		},
		{
			name: "env-b64 that is not Base64", giveEnv: brokenB64Payload,
			give: envB64Source + envName, wantErr: wantNotBase64,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(envName, tt.giveEnv)

			var password asFlags.PasswordFlag

			err := SetPassword(&password, tt.give)
			normalized, normErr := Normalize(KindPassword, tt.give)

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				require.ErrorIs(t, normErr, ErrUnusableSecret)
				assert.NotContains(t, err.Error()+normErr.Error(), testMarker)

				return
			}

			require.NoError(t, err)
			require.NoError(t, normErr)
			assert.Equal(t, tt.want, password.String())
			// The stored form holds the password, not the name of the variable.
			assert.NotContains(t, normalized, envName)
			assert.Equal(t, tt.want, parseAs(t, KindPassword, normalized))
		})
	}
}

// TestSetLiteralPassword_Errors pins what the error says about a password source
// that the user typed: the environment variable that is not set, and nothing of the
// value of a b64: source.
func TestSetLiteralPassword_Errors(t *testing.T) {
	t.Parallel()

	const wantUnsetEnv = "environment variable " + unsetEnvName + " is not set or empty"

	tests := []struct {
		name    string
		give    string
		wantErr string
	}{
		{name: "unset environment variable", give: envSource + unsetEnvName, wantErr: wantUnsetEnv},
		{name: "unset environment variable with base64", give: envB64Source + unsetEnvName, wantErr: wantUnsetEnv},
		{name: "broken base64", give: brokenB64, wantErr: `the "b64:" value is not valid Base64`},
		{name: "empty base64", give: b64Prefix, wantErr: `the "b64:" value is empty`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			password := asFlags.PasswordFlag(testPassword)

			require.EqualError(t, SetLiteralPassword(&password, tt.give), tt.wantErr)
			assert.Equal(t, testPassword, password.String(), msgKeptValue)
		})
	}
}

// TestSetLiteralPassword_FileErrors checks that the error of a file: source names
// the file the way the user typed it, followed by the reason of the operating
// system.
func TestSetLiteralPassword_FileErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// give is the file of the source.
		give string
	}{
		{name: "missing file", give: testMissingFile},
		{name: "relative path", give: filepath.Join("missing-dir", testMarker)},
		{name: "directory", give: t.TempDir()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			password := asFlags.PasswordFlag(testPassword)

			err := SetLiteralPassword(&password, fileSource+tt.give)
			require.ErrorContains(t, err, "failed to read the password from file "+tt.give+": ")
			require.NotErrorIs(t, err, errPasswordFileUnreadable)
			assert.Equal(t, testPassword, password.String(), msgKeptValue)
		})
	}
}

// TestSetLiteralPassword_EnvContent is not parallel: it sets an environment variable.
func TestSetLiteralPassword_EnvContent(t *testing.T) {
	const envName = "ABSCTL_TEST_LITERAL_PASSWORD"

	t.Setenv(envName, brokenB64Payload)

	var password asFlags.PasswordFlag

	// The error names the variable, and nothing of its content.
	err := SetLiteralPassword(&password, envB64Source+envName)
	require.EqualError(t, err, "the content of environment variable "+envName+" is not valid Base64")
}

func TestPasswordFileError(t *testing.T) {
	t.Parallel()

	readable := filepath.Join(t.TempDir(), "password")
	require.NoError(t, os.WriteFile(readable, []byte(testMarker), 0o600))

	tests := []struct {
		name    string
		give    string
		wantErr error
	}{
		{name: "missing file", give: testMissingFile, wantErr: fs.ErrNotExist},
		// PasswordFlag.Set failed to read the file, and reading it again does not fail.
		{name: "readable file", give: readable, wantErr: errPasswordFileUnreadable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := passwordFileError(tt.give)
			require.ErrorIs(t, err, tt.wantErr)
			// The path is named by the caller.
			assert.NotContains(t, err.Error(), tt.give)
		})
	}
}

func TestSetCert(t *testing.T) {
	t.Parallel()

	certFile := filepath.Join(t.TempDir(), certFileName)
	require.NoError(t, os.WriteFile(certFile, []byte(testLiteral), 0o600))

	tests := []struct {
		name string
		give string
		want string
	}{
		{name: "PEM content", give: testPEM, want: testPEM},
		{name: "file path", give: certFile, want: testLiteral},
		{name: "base64 content", give: testSource, want: testPassword},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cert := asFlags.CertFlag(testMarker)

			require.NoError(t, SetCert(&cert, tt.give))
			assert.Equal(t, tt.want, string(cert))
		})
	}
}

func TestSetCert_MissingFile(t *testing.T) {
	t.Parallel()

	var cert asFlags.CertFlag

	require.Error(t, SetCert(&cert, testMissingDir+certFileName))
}

func TestLooksLikeKey(t *testing.T) {
	t.Parallel()

	// The Base64 form of DER data, as stored in the body of a PEM block.
	derBody := base64.StdEncoding.EncodeToString(append([]byte{0x30, 0x82}, make([]byte, 120)...))
	// A path that is long enough for key content and has only Base64 characters.
	longPath := strings.Repeat("dir/", 40)

	tests := []struct {
		name string
		give string
		want bool
	}{
		{name: "PEM block", give: testPEM, want: true},
		{name: "base64 body", give: derBody, want: true},
		{name: "base64 body with line breaks", give: derBody[:64] + "\n" + derBody[64:], want: true},
		{name: "base64 body encoded twice", give: base64.StdEncoding.EncodeToString([]byte(derBody)), want: true},
		{
			name: "base64 PEM block",
			give: base64.StdEncoding.EncodeToString([]byte(strings.Repeat(testPEM, 3))),
			want: true,
		},
		{name: "long path of base64 characters", give: longPath, want: false},
		{name: "short base64", give: "QUJD", want: false},
		{name: "file path", give: "/etc/absctl/keys/private.pem", want: false},
		{name: "long file path", give: "/" + longPath + "key.pem", want: false},
		{name: "environment variable name", give: "ABSCTL_ENCRYPTION_KEY", want: false},
		{name: "empty", give: "", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, looksLikeKey(tt.give))
		})
	}
}
