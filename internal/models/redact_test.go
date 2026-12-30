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

package models

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Values that more than one test uses.
const (
	httpsScheme    = "https://"
	nameEmpty      = "empty"
	nameAwsS3      = "aws s3"
	nameAzureBlob  = "azure blob"
	nameSnapshotS3 = "snapshot s3"
)

// Keys of the LogValue groups that more than one test checks.
const (
	keyBucketName          = "bucket-name"
	keyRegion              = "region"
	keyProfile             = "profile"
	keyEndpoint            = "endpoint"
	keyAccessKeyID         = "access-key-id"
	keySecretAccessKey     = "secret-access-key"
	keyAccountKey          = "account-key"
	keyClientSecret        = "client-secret"
	keyAccessTier          = "access-tier"
	keyRestorePollDuration = "restore-poll-duration"
	keyRetryMaxAttempts    = "retry-max-attempts"
	keyRetryMaxBackoff     = "retry-max-backoff"
	keyUploadConcurrency   = "upload-concurrency"
	keyMaxConnsPerHost     = "max-conns-per-host"
	keyRequestTimeout      = "request-timeout"
)

func TestRedactEndpoint(t *testing.T) {
	t.Parallel()

	const (
		azureEndpoint = "https://account.blob.core.windows.net"
		hostPort      = "127.0.0.1:9000"
		pathEndpoint  = "http://localhost:4443/storage/v1/"
		atSignPath    = pathEndpoint + "a@b"
		tokenQuery    = "?sig=token"
	)

	tests := []struct {
		name string
		give string
		want string
	}{
		{name: nameEmpty, give: "", want: ""},
		{name: "plain URL", give: azureEndpoint, want: azureEndpoint},
		{name: "URL with path", give: pathEndpoint, want: pathEndpoint},
		{name: "host and port", give: hostPort, want: hostPort},
		{name: "path with at sign", give: atSignPath, want: atSignPath},
		{name: "query", give: azureEndpoint + "?sv=2024&sig=token", want: azureEndpoint},
		{name: "query after path", give: pathEndpoint + tokenQuery, want: pathEndpoint},
		{name: "fragment", give: azureEndpoint + "#token", want: azureEndpoint},
		//nolint:gosec // It is a made-up URL, not a real credential.
		{
			name: "user information",
			give: "https://user:token@account.example.com/path",
			want: "https://account.example.com/path",
		},
		{name: "user information without scheme", give: "user:token@" + hostPort, want: hostPort},
		// The last '@' ends the user information, so a password holding '@' is cut whole.
		{
			name: "at sign in password",
			give: httpsScheme + "user:p@ss@" + hostPort,
			want: httpsScheme + hostPort,
		},
		{name: "host and port with query", give: hostPort + tokenQuery, want: hostPort},
		{name: "query only", give: tokenQuery, want: ""},
		{name: "at sign in query only", give: azureEndpoint + "?sig=a@b", want: azureEndpoint},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, RedactEndpoint(tt.give))
		})
	}
}

func TestRedactSecret(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		give string
		want string
	}{
		{name: nameEmpty, give: "", want: ""},
		{name: "set", give: "secret", want: redactedValue},
		{name: "whitespace only", give: " ", want: redactedValue},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, redactSecret(tt.give))
		})
	}
}

// logValueJSON logs v as the attribute "config" and returns that attribute decoded
// from the JSON log line.
func logValueJSON(t *testing.T, v slog.LogValuer) map[string]any {
	t.Helper()

	var buf bytes.Buffer

	slog.New(slog.NewJSONHandler(&buf, nil)).Info("test", slog.Any("config", v))

	var line struct {
		Config map[string]any `json:"config"`
	}

	require.NoError(t, json.Unmarshal(buf.Bytes(), &line))

	return line.Config
}

func TestLogValueRedactsSecrets(t *testing.T) {
	t.Parallel()

	// Made-up credentials: none of the secrets may reach the log. The access key ID
	// only names a key, so it is logged as is.
	const (
		testAccessKeyID = "example-access-key-id"
		testSecretKey   = "secret-access-key-value"
		testAccountKey  = "account-key-value"
		testClientSec   = "client-secret-value"
		testSASToken    = "sas-signature-value"
		testUserInfo    = "user:userinfo-password"
		testHost        = "storage.example.com"
		testPath        = "/path"
		testRedactedURL = httpsScheme + testHost + testPath
		testUserInfoURL = httpsScheme + testUserInfo + "@" + testHost + testPath
		testSASURL      = httpsScheme + testHost + testPath + "?sv=2024&sig=" + testSASToken
	)

	secrets := []string{testSecretKey, testAccountKey, testClientSec, testSASToken, testUserInfo}

	tests := []struct {
		name string
		give slog.LogValuer
		want map[string]string
	}{
		{
			name: nameAwsS3,
			give: &AwsS3{
				Endpoint: testUserInfoURL, AccessKeyID: testAccessKeyID, SecretAccessKey: testSecretKey,
			},
			want: map[string]string{
				keyEndpoint:        testRedactedURL,
				keyAccessKeyID:     testAccessKeyID,
				keySecretAccessKey: redactedValue,
			},
		},
		{
			name: "aws s3 without secrets",
			give: &AwsS3{},
			want: map[string]string{keyEndpoint: "", keyAccessKeyID: "", keySecretAccessKey: ""},
		},
		// One field of a pair set at a time, so each key is tied to its own field.
		{
			name: "aws s3 secret access key only",
			give: &AwsS3{SecretAccessKey: testSecretKey},
			want: map[string]string{keyAccessKeyID: "", keySecretAccessKey: redactedValue},
		},
		{
			name: "aws s3 access key id only",
			give: &AwsS3{AccessKeyID: testAccessKeyID},
			want: map[string]string{keyAccessKeyID: testAccessKeyID, keySecretAccessKey: ""},
		},
		{
			name: nameAzureBlob,
			give: &AzureBlob{Endpoint: testSASURL, AccountKey: testAccountKey, ClientSecret: testClientSec},
			want: map[string]string{
				keyEndpoint:     testRedactedURL,
				keyAccountKey:   redactedValue,
				keyClientSecret: redactedValue,
			},
		},
		{
			name: "azure blob without secrets",
			give: &AzureBlob{},
			want: map[string]string{keyEndpoint: "", keyAccountKey: "", keyClientSecret: ""},
		},
		{
			name: "azure blob account key only",
			give: &AzureBlob{AccountKey: testAccountKey},
			want: map[string]string{keyAccountKey: redactedValue, keyClientSecret: ""},
		},
		{
			name: "azure blob client secret only",
			give: &AzureBlob{ClientSecret: testClientSec},
			want: map[string]string{keyAccountKey: "", keyClientSecret: redactedValue},
		},
		{
			name: nameSnapshotS3,
			give: &SnapshotS3{
				Endpoint: testUserInfoURL, AccessKeyID: testAccessKeyID, SecretAccessKey: testSecretKey,
			},
			want: map[string]string{
				keyEndpoint:        testRedactedURL,
				keyAccessKeyID:     testAccessKeyID,
				keySecretAccessKey: redactedValue,
			},
		},
		{
			name: "snapshot s3 without secrets",
			give: &SnapshotS3{},
			want: map[string]string{keyEndpoint: "", keyAccessKeyID: "", keySecretAccessKey: ""},
		},
		{
			name: "snapshot s3 secret access key only",
			give: &SnapshotS3{SecretAccessKey: testSecretKey},
			want: map[string]string{keyAccessKeyID: "", keySecretAccessKey: redactedValue},
		},
		{
			name: "snapshot s3 access key id only",
			give: &SnapshotS3{AccessKeyID: testAccessKeyID},
			want: map[string]string{keyAccessKeyID: testAccessKeyID, keySecretAccessKey: ""},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := logValueJSON(t, tt.give)

			for key, want := range tt.want {
				assert.Equal(t, want, got[key], key)
			}

			raw, err := json.Marshal(got)
			require.NoError(t, err)

			for _, secret := range secrets {
				assert.NotContains(t, string(raw), secret)
			}
		})
	}
}

func TestLogValueNil(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		give slog.LogValuer
	}{
		{name: nameAwsS3, give: (*AwsS3)(nil)},
		{name: nameAzureBlob, give: (*AzureBlob)(nil)},
		{name: nameSnapshotS3, give: (*SnapshotS3)(nil)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got slog.Value

			require.NotPanics(t, func() { got = tt.give.LogValue() })
			assert.Equal(t, slog.KindAny, got.Kind())
			assert.Nil(t, got.Any())
		})
	}
}

// leafFieldCount returns the number of fields of the struct type t, counting the
// fields of an embedded struct in place of the struct itself.
func leafFieldCount(t reflect.Type) int {
	n := 0

	for f := range t.Fields() {
		if f.Anonymous && f.Type.Kind() == reflect.Struct {
			n += leafFieldCount(f.Type)

			continue
		}

		n++
	}

	return n
}

func TestLogValueAllFields(t *testing.T) {
	t.Parallel()

	// Every field gets a value of its own, so a field that is left out, logged under
	// another key or logged with another field's value fails the comparison.
	const (
		testBucket       = "bucket-value"
		testRegion       = "region-value"
		testProfile      = "profile-value"
		testAccessKeyID  = "access-key-id-value"
		testSecret       = "secret-value"
		testStorageClass = "storage-class-value"
		testAccessTier   = "access-tier-value"
		testAccountName  = "account-name-value"
		testTenantID     = "tenant-id-value"
		testClientID     = "client-id-value"
		testContainer    = "container-value"
		testHostURL      = httpsScheme + "storage.example.com/path"
		testEndpoint     = testHostURL + "?sig=" + testSecret
	)

	// The two groups differ in every field, CalculateChecksum included, so a field
	// logged as a constant fails one of them.
	awsCommon := StorageCommon{
		MaxConnsPerHost:      21,
		RequestTimeout:       22,
		CalculateChecksum:    true,
		RetryReadBackoff:     23,
		RetryReadMultiplier:  1.5,
		RetryReadMaxAttempts: 24,
	}
	azureCommon := StorageCommon{
		MaxConnsPerHost:      31,
		RequestTimeout:       32,
		CalculateChecksum:    false,
		RetryReadBackoff:     33,
		RetryReadMultiplier:  2.5,
		RetryReadMaxAttempts: 34,
	}

	// withCommon adds the keys of c to m. JSON decodes every number as float64.
	withCommon := func(c StorageCommon, m map[string]any) map[string]any {
		m[keyMaxConnsPerHost] = float64(c.MaxConnsPerHost)
		m[keyRequestTimeout] = float64(c.RequestTimeout)
		m["calculate-checksum"] = c.CalculateChecksum
		m["retry-read-backoff"] = float64(c.RetryReadBackoff)
		m["retry-read-multiplier"] = c.RetryReadMultiplier
		m["retry-read-max-attempts"] = float64(c.RetryReadMaxAttempts)

		return m
	}

	tests := []struct {
		name string
		give slog.LogValuer
		want map[string]any
	}{
		{
			name: nameAwsS3,
			give: &AwsS3{
				BucketName:          testBucket,
				Region:              testRegion,
				Profile:             testProfile,
				Endpoint:            testEndpoint,
				AccessKeyID:         testAccessKeyID,
				SecretAccessKey:     testSecret,
				StorageClass:        testStorageClass,
				AccessTier:          testAccessTier,
				RestorePollDuration: 1,
				RetryMaxAttempts:    2,
				RetryMaxBackoff:     3,
				ChunkSize:           4,
				UploadConcurrency:   5,
				StorageCommon:       awsCommon,
			},
			want: withCommon(awsCommon, map[string]any{
				keyBucketName:          testBucket,
				keyRegion:              testRegion,
				keyProfile:             testProfile,
				keyEndpoint:            testHostURL,
				keyAccessKeyID:         testAccessKeyID,
				keySecretAccessKey:     redactedValue,
				"storage-class":        testStorageClass,
				keyAccessTier:          testAccessTier,
				keyRestorePollDuration: float64(1),
				keyRetryMaxAttempts:    float64(2),
				keyRetryMaxBackoff:     float64(3),
				"chunk-size":           float64(4),
				keyUploadConcurrency:   float64(5),
			}),
		},
		{
			name: nameAzureBlob,
			give: &AzureBlob{
				AccountName:         testAccountName,
				AccountKey:          testSecret,
				TenantID:            testTenantID,
				ClientID:            testClientID,
				ClientSecret:        testSecret,
				Endpoint:            testEndpoint,
				ContainerName:       testContainer,
				AccessTier:          testAccessTier,
				RestorePollDuration: 1,
				RetryMaxAttempts:    2,
				RetryDelay:          3,
				RetryMaxDelay:       4,
				BlockSize:           5,
				UploadConcurrency:   6,
				StorageCommon:       azureCommon,
			},
			want: withCommon(azureCommon, map[string]any{
				"account-name":         testAccountName,
				keyAccountKey:          redactedValue,
				"tenant-id":            testTenantID,
				"client-id":            testClientID,
				keyClientSecret:        redactedValue,
				keyEndpoint:            testHostURL,
				"container-name":       testContainer,
				keyAccessTier:          testAccessTier,
				keyRestorePollDuration: float64(1),
				keyRetryMaxAttempts:    float64(2),
				"retry-delay":          float64(3),
				"retry-max-delay":      float64(4),
				"block-size":           float64(5),
				keyUploadConcurrency:   float64(6),
			}),
		},
		{
			name: nameSnapshotS3,
			give: &SnapshotS3{
				BucketName:       testBucket,
				Region:           testRegion,
				Profile:          testProfile,
				Endpoint:         testEndpoint,
				AccessKeyID:      testAccessKeyID,
				SecretAccessKey:  testSecret,
				RetryMaxAttempts: 1,
				RetryMaxBackoff:  2,
				MaxConnsPerHost:  3,
				RequestTimeout:   4,
				Throughput:       5,
			},
			want: map[string]any{
				keyBucketName:       testBucket,
				keyRegion:           testRegion,
				keyProfile:          testProfile,
				keyEndpoint:         testHostURL,
				keyAccessKeyID:      testAccessKeyID,
				keySecretAccessKey:  redactedValue,
				keyRetryMaxAttempts: float64(1),
				keyRetryMaxBackoff:  float64(2),
				keyMaxConnsPerHost:  float64(3),
				keyRequestTimeout:   float64(4),
				"throughput":        float64(5),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// A field added to the struct must be added to LogValue and to want.
			require.Len(t, tt.want, leafFieldCount(reflect.TypeOf(tt.give).Elem()))
			assert.Equal(t, tt.want, logValueJSON(t, tt.give))
		})
	}
}
