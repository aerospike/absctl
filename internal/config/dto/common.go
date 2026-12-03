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
	"fmt"
	"strings"

	appflags "github.com/aerospike/absctl/internal/flags"
	"github.com/aerospike/absctl/internal/models"
	"github.com/aerospike/absctl/internal/secrets"
	"github.com/aerospike/tools-common-go/client"
	"github.com/aerospike/tools-common-go/flags"
)

// App represents the application-level configuration parsed from a YAML file.
type App struct {
	Verbose  *bool   `yaml:"verbose"`
	LogLevel *string `yaml:"log-level"`
	LogJSON  *bool   `yaml:"log-json"`
	LogFile  *string `yaml:"log-file"`
}

// defaultApp creates a new App with default values.
func defaultApp() App {
	return App{
		Verbose:  new(models.DefaultAppVerbose),
		LogLevel: new(models.DefaultAppLogLevel),
		LogJSON:  new(models.DefaultAppLogJSON),
		LogFile:  new(models.DefaultAppLogFile),
	}
}

func (a *App) ToModelApp() *models.App {
	return &models.App{
		Verbose:  derefBool(a.Verbose),
		LogLevel: derefString(a.LogLevel),
		LogJSON:  derefBool(a.LogJSON),
		LogFile:  derefString(a.LogFile),
	}
}

// Cluster defines the configuration for connecting to an Aerospike cluster, including seeds, auth, and TLS settings
// parsed from a YAML file.
type Cluster struct {
	Seeds              []ClusterSeed `yaml:"seeds"`
	User               *string       `yaml:"user"`
	Password           *string       `yaml:"password"` // #nosec G117
	Auth               *string       `yaml:"auth"`
	ClientTimeout      *int64        `yaml:"client-timeout"`
	ClientIdleTimeout  *int64        `yaml:"client-idle-timeout"`
	ClientLoginTimeout *int64        `yaml:"client-login-timeout"`
	ServiceAlternate   *bool         `yaml:"services-alternate"`
	TLS                *ClusterTLS   `yaml:"tls"`
}

type ClusterSeed struct {
	Host    *string `yaml:"host"`
	TLSName *string `yaml:"tls-name"`
	Port    *int    `yaml:"port"`
}

func defaultClusterSeed() *ClusterSeed {
	return &ClusterSeed{
		Host:    new(flags.DefaultIPv4),
		Port:    new(flags.DefaultPort),
		TLSName: new(""),
	}
}

type ClusterTLS struct {
	Enable          *bool   `yaml:"enable"`
	Protocols       *string `yaml:"protocols"`
	CaFile          *string `yaml:"cafile"`
	CaPath          *string `yaml:"capath"`
	CertFile        *string `yaml:"certfile"`
	KeyFile         *string `yaml:"keyfile"`
	KeyFilePassword *string `yaml:"keyfile-password"`
}

// checkDisabled returns an error when a TLS setting is set while TLS is disabled:
// the setting would be ignored and the connection would run in plaintext although
// the file asks for TLS settings. The default protocols, in any spelling, set
// nothing, as the defaults of every file fill them in.
func (t *ClusterTLS) checkDisabled() error {
	if !isDefaultTLSProtocols(derefString(t.Protocols)) {
		return errTLSDisabled("protocols")
	}

	settings := []struct {
		key   string
		value *string
	}{
		{key: "cafile", value: t.CaFile},
		{key: "capath", value: t.CaPath},
		{key: "certfile", value: t.CertFile},
		{key: "keyfile", value: t.KeyFile},
		{key: "keyfile-password", value: t.KeyFilePassword},
	}

	for _, s := range settings {
		if derefString(s.value) != "" {
			return errTLSDisabled(s.key)
		}
	}

	return nil
}

// isDefaultTLSProtocols reports whether protocols is empty, the text that the
// defaults of a file fill in, or selects the default protocols. The text is checked
// on its own, as it does not parse back to the default: it selects TLS 1.2 only.
// So the same text written in a file is taken for the default too, as the two
// cannot be told apart. A value that cannot be parsed is not the default.
func isDefaultTLSProtocols(protocols string) bool {
	defaults := flags.NewDefaultTLSProtocolsFlag()
	if protocols == "" || protocols == defaults.String() {
		return true
	}

	parsed := flags.NewDefaultTLSProtocolsFlag()
	if err := parsed.Set(protocols); err != nil {
		return false
	}

	return parsed == defaults
}

// errTLSDisabled returns the error for the TLS setting key set while TLS is disabled.
func errTLSDisabled(key string) error {
	return fmt.Errorf("cluster.tls.%s requires cluster.tls.enable: true", key)
}

func defaultClusterTLS() *ClusterTLS {
	flag := flags.NewDefaultTLSProtocolsFlag()

	return &ClusterTLS{
		Enable:          new(false),
		Protocols:       new(flag.String()),
		CaFile:          new(""),
		CaPath:          new(""),
		CertFile:        new(""),
		KeyFile:         new(""),
		KeyFilePassword: new(""),
	}
}

func defaultCluster() Cluster {
	return Cluster{
		Seeds:              []ClusterSeed{*defaultClusterSeed()},
		TLS:                defaultClusterTLS(),
		User:               new(""),
		Password:           new(""),
		Auth:               new("INTERNAL"),
		ClientTimeout:      new(models.DefaultClientPolicyTimeout),
		ClientIdleTimeout:  new(models.DefaultClientPolicyIdleTimeout),
		ClientLoginTimeout: new(models.DefaultClientPolicyLoginTimeout),
		ServiceAlternate:   new(false),
	}
}

func (c *Cluster) ToAerospikeConfig() (*client.AerospikeConfig, error) {
	if c == nil {
		return nil, fmt.Errorf("cluster cannot be nil")
	}

	var f flags.AerospikeFlags

	if err := c.applySeeds(&f); err != nil {
		return nil, err
	}

	if err := c.applyAuthAndUser(&f); err != nil {
		return nil, err
	}

	if err := c.applyTLS(&f); err != nil {
		return nil, err
	}

	f.UseServicesAlternate = derefBool(c.ServiceAlternate)

	return f.NewAerospikeConfig(), nil
}

func (c *Cluster) applySeeds(f *flags.AerospikeFlags) error {
	if c.Seeds == nil {
		return nil
	}

	hosts := make([]string, 0, len(c.Seeds))

	for i := range c.Seeds {
		seed := c.Seeds[i]

		hostStr := derefString(seed.Host)

		if seed.TLSName != nil && *seed.TLSName != "" {
			hostStr = fmt.Sprintf("%s:%s", hostStr, derefString(seed.TLSName))
		}

		if seed.Port != nil && *seed.Port != 0 {
			hostStr = fmt.Sprintf("%s:%d", hostStr, *seed.Port)
		}

		hosts = append(hosts, hostStr)
	}

	hostPorts := strings.Join(hosts, ",")
	if hostPorts == "" {
		return nil
	}

	if err := f.Seeds.Set(hostPorts); err != nil {
		return fmt.Errorf("failed to set seeds: %w", err)
	}

	return nil
}

func (c *Cluster) applyAuthAndUser(f *flags.AerospikeFlags) error {
	if c.User != nil && *c.User != "" {
		f.User = *c.User
	}

	if c.Password != nil && *c.Password != "" {
		if err := secrets.SetLiteralPassword(&f.Password, *c.Password); err != nil {
			return fmt.Errorf("failed to set password: %w", err)
		}
	}

	if c.Auth != nil && *c.Auth != "" {
		if err := appflags.SetAuthMode(&f.AuthMode, *c.Auth); err != nil {
			return fmt.Errorf("failed to set auth mode: %w", err)
		}
	}

	return nil
}

func (c *Cluster) applyTLS(f *flags.AerospikeFlags) error {
	if c.TLS == nil {
		return nil
	}

	f.TLSEnable = derefBool(c.TLS.Enable)

	if !f.TLSEnable {
		return c.TLS.checkDisabled()
	}

	// Protocols
	if c.TLS.Protocols != nil && *c.TLS.Protocols != "" {
		if err := f.TLSProtocols.Set(*c.TLS.Protocols); err != nil {
			return fmt.Errorf("failed to set tls protocols: %w", err)
		}
	}

	// CA file
	if c.TLS.CaFile != nil && *c.TLS.CaFile != "" {
		if err := secrets.SetCert(&f.TLSRootCAFile, *c.TLS.CaFile); err != nil {
			return fmt.Errorf("failed to set tls root ca file: %w", err)
		}
	}

	// CA path
	if c.TLS.CaPath != nil && *c.TLS.CaPath != "" {
		if err := f.TLSRootCAPath.Set(*c.TLS.CaPath); err != nil {
			return fmt.Errorf("failed to set tls root ca path: %w", err)
		}
	}

	// Cert file
	if c.TLS.CertFile != nil && *c.TLS.CertFile != "" {
		if err := secrets.SetCert(&f.TLSCertFile, *c.TLS.CertFile); err != nil {
			return fmt.Errorf("failed to set tls cert file: %w", err)
		}
	}

	// Key file
	if c.TLS.KeyFile != nil && *c.TLS.KeyFile != "" {
		if err := secrets.SetCert(&f.TLSKeyFile, *c.TLS.KeyFile); err != nil {
			return fmt.Errorf("failed to set tls key file: %w", err)
		}
	}

	// Key password
	if c.TLS.KeyFilePassword != nil && *c.TLS.KeyFilePassword != "" {
		if err := secrets.SetLiteralPassword(&f.TLSKeyFilePass, *c.TLS.KeyFilePassword); err != nil {
			return fmt.Errorf("failed to set tls key file password: %w", err)
		}
	}

	return nil
}

func (c *Cluster) ToModelClientPolicy() *models.ClientPolicy {
	if c == nil {
		return nil
	}

	return &models.ClientPolicy{
		Timeout:      derefInt64(c.ClientTimeout),
		IdleTimeout:  derefInt64(c.ClientIdleTimeout),
		LoginTimeout: derefInt64(c.ClientLoginTimeout),
	}
}

// Compression represents the configuration for data compression, including the mode and compression level
// parsed from a YAML file.
type Compression struct {
	Mode  *string `yaml:"compress"`
	Level *int    `yaml:"level"`
}

func defaultCompression() Compression {
	return Compression{
		Mode:  new(models.DefaultCompressionMode),
		Level: new(models.DefaultCompressionLevel),
	}
}

func (c *Compression) ToModelCompression() *models.Compression {
	if c == nil {
		return nil
	}

	return &models.Compression{
		Mode:  derefString(c.Mode),
		Level: derefInt(c.Level),
	}
}

// Encryption defines encryption configuration options parsed from a YAML file.
// It includes fields for mode, key file, key environment variable, and key secret
// parsed from a YAML file.
type Encryption struct {
	Mode      *string `yaml:"encrypt"`
	KeyFile   *string `yaml:"key-file"`
	KeyEnv    *string `yaml:"key-env"`
	KeySecret *string `yaml:"key-secret"`
}

func defaultEncryption() Encryption {
	return Encryption{
		Mode:      new(models.DefaultEncryptionMode),
		KeyFile:   new(models.DefaultEncryptionKeyFile),
		KeyEnv:    new(models.DefaultEncryptionKeyEnv),
		KeySecret: new(models.DefaultEncryptionKeySecret),
	}
}

func (e *Encryption) ToModelEncryption() *models.Encryption {
	if e == nil {
		return nil
	}

	return &models.Encryption{
		Mode:      derefString(e.Mode),
		KeyFile:   derefString(e.KeyFile),
		KeyEnv:    derefString(e.KeyEnv),
		KeySecret: derefString(e.KeySecret),
	}
}

// SecretAgent defines connection properties for a secure agent, including address, port,
// timeout, and encryption settings parsed from a YAML file.
type SecretAgent struct {
	ConnectionType     *string `yaml:"connection-type"`
	Address            *string `yaml:"address"`
	Port               *int    `yaml:"port"`
	TimeoutMillisecond *int    `yaml:"timeout"`
	CaFile             *string `yaml:"ca-file"`
	CertFile           *string `yaml:"cert-file"`
	KeyFile            *string `yaml:"key-file"`
	TLSName            *string `yaml:"tls-name"`
	IsBase64           *bool   `yaml:"is-base64"`
}

func defaultSecretAgent() SecretAgent {
	return SecretAgent{
		ConnectionType:     new(models.DefaultSecretAgentConnectionType),
		Address:            new(models.DefaultSecretAgentAddress),
		Port:               new(models.DefaultSecretAgentPort),
		TimeoutMillisecond: new(models.DefaultSecretAgentTimeoutMillisecond),
		CaFile:             new(models.DefaultSecretAgentCaFile),
		CertFile:           new(models.DefaultSecretAgentCertFile),
		KeyFile:            new(models.DefaultSecretAgentKeyFile),
		TLSName:            new(models.DefaultSecretAgentTLSName),
		IsBase64:           new(models.DefaultSecretAgentIsBase64),
	}
}

func (s *SecretAgent) ToModelSecretAgent() *models.SecretAgent {
	if s == nil {
		return nil
	}

	return &models.SecretAgent{
		ConnectionType:     derefString(s.ConnectionType),
		Address:            derefString(s.Address),
		Port:               derefInt(s.Port),
		TimeoutMillisecond: derefInt(s.TimeoutMillisecond),
		CaFile:             derefString(s.CaFile),
		CertFile:           derefString(s.CertFile),
		KeyFile:            derefString(s.KeyFile),
		TLSName:            derefString(s.TLSName),
		IsBase64:           derefBool(s.IsBase64),
	}
}

// AwsS3Common defines the S3 connection settings shared by the scan-based
// commands (backup, restore) and the server-integrated ones (snapshot-backup,
// snapshot-restore). It is embedded inline so both schemas expose these keys at
// the same YAML level.
type AwsS3Common struct {
	BucketName       *string `yaml:"bucket-name"`
	Region           *string `yaml:"region"`
	Profile          *string `yaml:"profile"`
	EndpointOverride *string `yaml:"endpoint-override"`
	AccessKeyID      *string `yaml:"access-key-id"`
	SecretAccessKey  *string `yaml:"secret-access-key"`
}

func defaultAwsS3Common() AwsS3Common {
	return AwsS3Common{
		BucketName:       new(models.DefaultS3BucketName),
		Region:           new(models.DefaultS3Region),
		Profile:          new(models.DefaultS3Profile),
		EndpointOverride: new(models.DefaultS3Endpoint),
		AccessKeyID:      new(models.DefaultS3AccessKeyID),
		SecretAccessKey:  new(models.DefaultS3SecretAccessKey),
	}
}

// AwsS3 defines configuration for AWS S3 storage including bucket details and retry mechanisms
// parsed from a YAML file.
type AwsS3 struct {
	AwsS3Common `yaml:",inline"`

	RestorePollDuration  *int64   `yaml:"restore-poll-duration"`
	StorageClass         *string  `yaml:"storage-class"`
	AccessTier           *string  `yaml:"tier"`
	RetryMaxAttempts     *int     `yaml:"retry-max-attempts"`
	RetryMaxBackoff      *int     `yaml:"retry-max-backoff"`
	ChunkSize            *int     `yaml:"chunk-size"`
	UploadConcurrency    *int     `yaml:"upload-concurrency"`
	CalculateChecksum    *bool    `yaml:"calculate-checksum"`
	RetryReadBackoff     *int     `yaml:"retry-read-backoff"`
	RetryReadMultiplier  *float64 `yaml:"retry-read-multiplier"`
	RetryReadMaxAttempts *uint    `yaml:"retry-read-max-attempts"`
	MaxConnsPerHost      *int     `yaml:"max-conns-per-host"`
	RequestTimeout       *int     `yaml:"request-timeout"`
}

func defaultAwsS3() AwsS3 {
	return AwsS3{
		AwsS3Common:          defaultAwsS3Common(),
		RestorePollDuration:  new(models.DefaultS3RestorePollDuration),
		StorageClass:         new(models.DefaultS3StorageClass),
		AccessTier:           new(models.DefaultS3AccessTier),
		RetryMaxAttempts:     new(models.DefaultS3RetryMaxAttempts),
		RetryMaxBackoff:      new(models.DefaultS3RetryMaxBackoff),
		ChunkSize:            new(models.DefaultS3ChunkSize),
		UploadConcurrency:    new(models.DefaultS3UploadConcurrency),
		CalculateChecksum:    new(models.DefaultCloudCalculateChecksum),
		RetryReadBackoff:     new(models.DefaultCloudRetryReadBackoff),
		RetryReadMultiplier:  new(models.DefaultCloudRetryReadMultiplier),
		RetryReadMaxAttempts: new(models.DefaultCloudRetryReadMaxAttempts),
		MaxConnsPerHost:      new(models.DefaultCloudMaxConnsPerHost),
		RequestTimeout:       new(models.DefaultCloudRequestTimeout),
	}
}

func (a *AwsS3) ToModelAwsS3() *models.AwsS3 {
	if a == nil {
		return nil
	}

	return &models.AwsS3{
		BucketName:           derefString(a.BucketName),
		Region:               derefString(a.Region),
		Profile:              derefString(a.Profile),
		Endpoint:             derefString(a.EndpointOverride),
		AccessKeyID:          derefString(a.AccessKeyID),
		SecretAccessKey:      derefString(a.SecretAccessKey),
		StorageClass:         derefString(a.StorageClass),
		AccessTier:           derefString(a.AccessTier),
		RetryMaxAttempts:     derefInt(a.RetryMaxAttempts),
		RetryMaxBackoff:      derefInt(a.RetryMaxBackoff),
		ChunkSize:            derefInt(a.ChunkSize),
		UploadConcurrency:    derefInt(a.UploadConcurrency),
		RestorePollDuration:  derefInt64(a.RestorePollDuration),
		CalculateChecksum:    derefBool(a.CalculateChecksum),
		RetryReadBackoff:     derefInt(a.RetryReadBackoff),
		RetryReadMultiplier:  derefFloat64(a.RetryReadMultiplier),
		RetryReadMaxAttempts: derefUint(a.RetryReadMaxAttempts),
		MaxConnsPerHost:      derefInt(a.MaxConnsPerHost),
		RequestTimeout:       derefInt(a.RequestTimeout),
	}
}

// SnapshotS3 is the S3 schema of the snapshot-backup commands. The Aerospike server
// performs the transfer itself, so besides the connection settings it holds only the
// target throughput of the server and the settings of the local S3 client that reads
// backup metadata and segments. The other client-side settings of AwsS3 do not apply.
type SnapshotS3 struct {
	AwsS3Common `yaml:",inline"`

	RetryMaxAttempts *int `yaml:"retry-max-attempts"`
	RetryMaxBackoff  *int `yaml:"retry-max-backoff"`
	MaxConnsPerHost  *int `yaml:"max-conns-per-host"`
	RequestTimeout   *int `yaml:"request-timeout"`
	Throughput       *int `yaml:"throughput"`
}

func defaultSnapshotS3() SnapshotS3 {
	return SnapshotS3{
		AwsS3Common:      defaultAwsS3Common(),
		RetryMaxAttempts: new(models.DefaultS3RetryMaxAttempts),
		RetryMaxBackoff:  new(models.DefaultS3RetryMaxBackoff),
		MaxConnsPerHost:  new(models.DefaultCloudMaxConnsPerHost),
		RequestTimeout:   new(models.DefaultCloudRequestTimeout),
		Throughput:       new(models.DefaultSnapshotS3Throughput),
	}
}

// ToModelSnapshotS3 maps the schema onto its model.
func (s *SnapshotS3) ToModelSnapshotS3() *models.SnapshotS3 {
	if s == nil {
		return nil
	}

	return &models.SnapshotS3{
		BucketName:       derefString(s.BucketName),
		Region:           derefString(s.Region),
		Profile:          derefString(s.Profile),
		Endpoint:         derefString(s.EndpointOverride),
		AccessKeyID:      derefString(s.AccessKeyID),
		SecretAccessKey:  derefString(s.SecretAccessKey),
		RetryMaxAttempts: derefInt(s.RetryMaxAttempts),
		RetryMaxBackoff:  derefInt(s.RetryMaxBackoff),
		MaxConnsPerHost:  derefInt(s.MaxConnsPerHost),
		RequestTimeout:   derefInt(s.RequestTimeout),
		Throughput:       derefInt(s.Throughput),
	}
}

// SnapshotRestoreS3 is the S3 schema of the snapshot-restore commands. Only
// "snapshot-restore start" reaches the bucket, and it needs the connection settings
// only.
type SnapshotRestoreS3 struct {
	AwsS3Common `yaml:",inline"`
}

func defaultSnapshotRestoreS3() SnapshotRestoreS3 {
	return SnapshotRestoreS3{AwsS3Common: defaultAwsS3Common()}
}

// ToModelSnapshotS3 maps the schema onto models.SnapshotS3, filling the local S3
// client settings with their defaults.
func (s *SnapshotRestoreS3) ToModelSnapshotS3() *models.SnapshotS3 {
	if s == nil {
		return nil
	}

	return &models.SnapshotS3{
		BucketName:       derefString(s.BucketName),
		Region:           derefString(s.Region),
		Profile:          derefString(s.Profile),
		Endpoint:         derefString(s.EndpointOverride),
		AccessKeyID:      derefString(s.AccessKeyID),
		SecretAccessKey:  derefString(s.SecretAccessKey),
		RetryMaxAttempts: models.DefaultS3RetryMaxAttempts,
		RetryMaxBackoff:  models.DefaultS3RetryMaxBackoff,
		MaxConnsPerHost:  models.DefaultCloudMaxConnsPerHost,
		RequestTimeout:   models.DefaultCloudRequestTimeout,
	}
}

type GcpStorage struct {
	KeyFile                *string  `yaml:"key-path"`
	BucketName             *string  `yaml:"bucket-name"`
	EndpointOverride       *string  `yaml:"endpoint-override"`
	RetryMaxAttempts       *int     `yaml:"retry-max-attempts"`
	RetryMaxBackoff        *int     `yaml:"retry-max-backoff"`
	RetryInitBackoff       *int     `yaml:"retry-init-backoff"`
	RetryBackoffMultiplier *float64 `yaml:"retry-backoff-multiplier"`
	ChunkSize              *int     `yaml:"chunk-size"`
	CalculateChecksum      *bool    `yaml:"calculate-checksum"`
	RetryReadBackoff       *int     `yaml:"retry-read-backoff"`
	RetryReadMultiplier    *float64 `yaml:"retry-read-multiplier"`
	RetryReadMaxAttempts   *uint    `yaml:"retry-read-max-attempts"`
	MaxConnsPerHost        *int     `yaml:"max-conns-per-host"`
	RequestTimeout         *int     `yaml:"request-timeout"`
}

func defaultGcpStorage() GcpStorage {
	return GcpStorage{
		KeyFile:                new(models.DefaultGcpKeyFile),
		BucketName:             new(models.DefaultGcpBucketName),
		EndpointOverride:       new(models.DefaultGcpEndpoint),
		RetryMaxAttempts:       new(models.DefaultGcpRetryMaxAttempts),
		RetryMaxBackoff:        new(models.DefaultGcpRetryBackoffMax),
		RetryInitBackoff:       new(models.DefaultGcpRetryBackoffInit),
		RetryBackoffMultiplier: new(models.DefaultGcpRetryBackoffMultiplier),
		ChunkSize:              new(models.DefaultGcpChunkSize),
		CalculateChecksum:      new(models.DefaultCloudCalculateChecksum),
		RetryReadBackoff:       new(models.DefaultCloudRetryReadBackoff),
		RetryReadMultiplier:    new(models.DefaultCloudRetryReadMultiplier),
		RetryReadMaxAttempts:   new(models.DefaultCloudRetryReadMaxAttempts),
		MaxConnsPerHost:        new(models.DefaultCloudMaxConnsPerHost),
		RequestTimeout:         new(models.DefaultCloudRequestTimeout),
	}
}

func (g *GcpStorage) ToModelGcpStorage() *models.GcpStorage {
	if g == nil {
		return nil
	}

	return &models.GcpStorage{
		KeyFile:                derefString(g.KeyFile),
		BucketName:             derefString(g.BucketName),
		Endpoint:               derefString(g.EndpointOverride),
		RetryMaxAttempts:       derefInt(g.RetryMaxAttempts),
		RetryBackoffMax:        derefInt(g.RetryMaxBackoff),
		RetryBackoffInit:       derefInt(g.RetryInitBackoff),
		RetryBackoffMultiplier: derefFloat64(g.RetryBackoffMultiplier),
		ChunkSize:              derefInt(g.ChunkSize),
		CalculateChecksum:      derefBool(g.CalculateChecksum),
		RetryReadBackoff:       derefInt(g.RetryReadBackoff),
		RetryReadMultiplier:    derefFloat64(g.RetryReadMultiplier),
		RetryReadMaxAttempts:   derefUint(g.RetryReadMaxAttempts),
		MaxConnsPerHost:        derefInt(g.MaxConnsPerHost),
		RequestTimeout:         derefInt(g.RequestTimeout),
	}
}

type AzureBlob struct {
	AccountName          *string  `yaml:"account-name"`
	AccountKey           *string  `yaml:"account-key"`
	TenantID             *string  `yaml:"tenant-id"`
	ClientID             *string  `yaml:"client-id"`
	ClientSecret         *string  `yaml:"client-secret"` // #nosec G117
	EndpointOverride     *string  `yaml:"endpoint"`
	ContainerName        *string  `yaml:"container-name"`
	AccessTier           *string  `yaml:"access-tier"`
	RestorePollDuration  *int64   `yaml:"rehydrate-poll-duration"`
	RetryMaxAttempts     *int     `yaml:"retry-max-attempts"`
	RetryDelay           *int     `yaml:"retry-delay"`
	RetryMaxDelay        *int     `yaml:"retry-max-delay"`
	UploadConcurrency    *int     `yaml:"upload-concurrency"`
	CalculateChecksum    *bool    `yaml:"calculate-checksum"`
	RetryReadBackoff     *int     `yaml:"retry-read-backoff"`
	RetryReadMultiplier  *float64 `yaml:"retry-read-multiplier"`
	RetryReadMaxAttempts *uint    `yaml:"retry-read-max-attempts"`
	MaxConnsPerHost      *int     `yaml:"max-conns-per-host"`
	RequestTimeout       *int     `yaml:"request-timeout"`
	BlockSize            *int     `yaml:"block-size"`
}

func defaultAzureBlob() AzureBlob {
	return AzureBlob{
		AccountName:          new(models.DefaultAzureAccountName),
		AccountKey:           new(models.DefaultAzureAccountKey),
		TenantID:             new(models.DefaultAzureTenantID),
		ClientID:             new(models.DefaultAzureClientID),
		ClientSecret:         new(models.DefaultAzureClientSecret),
		EndpointOverride:     new(models.DefaultAzureEndpoint),
		ContainerName:        new(models.DefaultAzureContainerName),
		AccessTier:           new(models.DefaultAzureAccessTier),
		RestorePollDuration:  new(models.DefaultAzureRestorePollDuration),
		RetryMaxAttempts:     new(models.DefaultAzureRetryMaxAttempts),
		RetryDelay:           new(models.DefaultAzureRetryDelay),
		RetryMaxDelay:        new(models.DefaultAzureRetryMaxDelay),
		UploadConcurrency:    new(models.DefaultAzureUploadConcurrency),
		BlockSize:            new(models.DefaultAzureBlockSize),
		CalculateChecksum:    new(models.DefaultCloudCalculateChecksum),
		RetryReadBackoff:     new(models.DefaultCloudRetryReadBackoff),
		RetryReadMultiplier:  new(models.DefaultCloudRetryReadMultiplier),
		RetryReadMaxAttempts: new(models.DefaultCloudRetryReadMaxAttempts),
		MaxConnsPerHost:      new(models.DefaultCloudMaxConnsPerHost),
		RequestTimeout:       new(models.DefaultCloudRequestTimeout),
	}
}

func (a *AzureBlob) ToModelAzureBlob() *models.AzureBlob {
	if a == nil {
		return nil
	}

	return &models.AzureBlob{
		AccountName:          derefString(a.AccountName),
		AccountKey:           derefString(a.AccountKey),
		TenantID:             derefString(a.TenantID),
		ClientID:             derefString(a.ClientID),
		ClientSecret:         derefString(a.ClientSecret),
		Endpoint:             derefString(a.EndpointOverride),
		ContainerName:        derefString(a.ContainerName),
		AccessTier:           derefString(a.AccessTier),
		RetryMaxAttempts:     derefInt(a.RetryMaxAttempts),
		RetryDelay:           derefInt(a.RetryDelay),
		RetryMaxDelay:        derefInt(a.RetryMaxDelay),
		UploadConcurrency:    derefInt(a.UploadConcurrency),
		RestorePollDuration:  derefInt64(a.RestorePollDuration),
		BlockSize:            derefInt(a.BlockSize),
		CalculateChecksum:    derefBool(a.CalculateChecksum),
		RetryReadBackoff:     derefInt(a.RetryReadBackoff),
		RetryReadMultiplier:  derefFloat64(a.RetryReadMultiplier),
		RetryReadMaxAttempts: derefUint(a.RetryReadMaxAttempts),
		MaxConnsPerHost:      derefInt(a.MaxConnsPerHost),
		RequestTimeout:       derefInt(a.RequestTimeout),
	}
}

type Local struct {
	BufferSize int `yaml:"buffer-size"`
}

func defaultLocal() Local {
	return Local{
		BufferSize: models.DefaultLocalBufferSize,
	}
}

func (l *Local) ToModelLocal() *models.Local {
	if l == nil {
		return nil
	}

	return &models.Local{
		BufferSize: l.BufferSize,
	}
}

func derefInt(p *int) int {
	if p == nil {
		return 0
	}

	return *p
}

func derefUint(p *uint) uint {
	if p == nil {
		return 0
	}

	return *p
}

func derefInt64(p *int64) int64 {
	if p == nil {
		return 0
	}

	return *p
}

func derefUint64(p *uint64) uint64 {
	if p == nil {
		return 0
	}

	return *p
}

func derefBool(p *bool) bool {
	if p == nil {
		return false
	}

	return *p
}

func derefString(p *string) string {
	if p == nil {
		return ""
	}

	return *p
}

func derefFloat64(p *float64) float64 {
	if p == nil {
		return 0
	}

	return *p
}

// cloneValue returns a pointer to a copy of *p, or nil when p is nil, so that the model
// does not share the value with the DTO.
func cloneValue[T any](p *T) *T {
	if p == nil {
		return nil
	}

	v := *p

	return &v
}
