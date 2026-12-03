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

// Package secrets resolves Secret Agent references (secrets:resource:key) for both
// input paths of absctl, command line flags and the YAML configuration file. It owns
// the single list of settings that accept a reference and the rules for writing a
// resolved value back, so the two paths cannot drift apart.
//
// What the package keeps out of error messages is the fetched value at the point
// where it is applied to its setting, and any password. A password source that the
// user typed is not a password: when it cannot be read, the error names its file or
// its environment variable (see SetLiteralPassword). Passwords, certificates and
// encryption keys are passed on in a form that a later error cannot quote. Every
// other setting, a storage credential included, is passed on as is, like the same
// setting typed in directly, and the code that uses it decides what its logs and
// errors show. An endpoint is the case to know about: absctl logs it without its
// user information and query, but a storage client library can quote the whole URL
// in an error, so a token that is part of an endpoint, such as an Azure SAS, is not
// kept out of error messages.
package secrets

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"strings"

	"github.com/aerospike/backup-go"
	asFlags "github.com/aerospike/tools-common-go/flags"
	"github.com/aerospike/tools-common-go/secretagent"
)

const (
	pemHeader = "-----BEGIN"
	b64Prefix = "b64:"
	// passwordSourceFile is the name of the file: password source.
	passwordSourceFile = "file"
	// passwordSourceB64 is the name of the b64: password source.
	passwordSourceB64 = "b64"
	// passwordSourceEnvB64 is the name of the env-b64: password source.
	passwordSourceEnvB64 = "env-b64"
	// minBase64KeyLen is the shortest Base64 value treated as key content. The DER
	// body of the smallest supported private key is far longer. A long path or
	// variable name can still be valid Base64, so the decoded data must also start
	// with a DER sequence or contain a PEM header (see isBase64Key).
	minBase64KeyLen = 128
	// maxBase64KeyDepth is how many times key content may be Base64 encoded.
	maxBase64KeyDepth = 2
	// derSequenceTag is the first byte of a DER encoded private key.
	derSequenceTag = 0x30
)

// ErrNoSecretAgent is returned when a setting holds a Secret Agent reference, but no
// Secret Agent is configured. Resolve returns it together with the
// backup.ErrInvalidConfig class.
var ErrNoSecretAgent = errors.New("no Secret Agent is configured")

// ErrUnusableSecret is returned when a value fetched from the Secret Agent cannot be
// used for the setting that referenced it.
var ErrUnusableSecret = errors.New("the resolved value is not valid for this setting")

// Kind says how a resolved value is written back to its setting.
type Kind int

const (
	// KindPlain is stored as is.
	KindPlain Kind = iota + 1
	// KindPassword is a password or a file:, env:, env-b64: or b64: password source.
	KindPassword
	// KindPEMOrPath is PEM content, stored as content, or a file path or b64: value.
	KindPEMOrPath
	// KindKeyFile is the path of an encryption key file. When the Secret Agent
	// returns the key itself, the reference is moved to the key secret setting, so
	// that the key is read straight from the Secret Agent and is never used as a
	// path. Any other value must be an existing file.
	KindKeyFile
	// KindKeyEnv is the name of an environment variable that holds an encryption
	// key. Key content is handled as for KindKeyFile. Any other value must be the
	// name of a set variable.
	KindKeyEnv
	// KindFilePath is the path of a file that holds a credential. The value must be
	// an existing file: anything else may be the credential itself, which the code
	// that opens the file would report as a path.
	KindFilePath
	// kindEnd is one more than the last Kind. A new Kind goes above it and needs a
	// rule in kindRules.
	kindEnd
)

// kindRule is everything that depends on the Kind of a setting when a fetched value
// is written back. Resolve and Normalize read the rules instead of switching on the
// Kind, so that a Kind cannot be handled in one place and forgotten in another.
//
// The choice of the flag value wrapper (wrapForSecrets in internal/flags) is not
// part of the rules: it depends on the Go type of the flag value, not only on the
// Kind.
type kindRule struct {
	// keyLocation marks a setting that holds the location of an encryption key. A
	// fetched value that is key content is redirected to the key secret setting.
	keyLocation bool
	// exists reports whether a fetched value is a location that can be used. It is
	// nil for a kind that does not hold a location.
	exists func(val string) bool
	// normalize is the kind-specific part of Normalize. It is nil for a kind whose
	// values are passed on as is. Its error is never reported.
	normalize func(val string) (string, error)
	// expected describes the values that the kind accepts, for the error of a value
	// that cannot be used. It is empty for a kind that accepts any value.
	expected string
}

// unusable returns the error for a fetched value that cannot be used for a setting
// of the kind. It wraps ErrUnusableSecret and never contains the value.
func (r kindRule) unusable() error {
	if r.expected == "" {
		return ErrUnusableSecret
	}

	return fmt.Errorf("%w: expected %s", ErrUnusableSecret, r.expected)
}

// kindRules holds the rule of every Kind. The functions of a rule must not read
// kindRules, which would be an initialization cycle.
var kindRules = map[Kind]kindRule{
	KindPlain: {},
	KindPassword: {
		normalize: normalizePassword,
		expected:  "a password or a file:, env:, env-b64: or b64: password source",
	},
	KindPEMOrPath: {
		normalize: normalizeCert,
		expected:  "PEM content, the path of a readable file or a file:, env-b64: or b64: source",
	},
	KindKeyFile: {
		keyLocation: true,
		exists:      fileExists,
		expected:    "key content or the path of an existing file",
	},
	KindKeyEnv: {
		keyLocation: true,
		exists:      envExists,
		expected:    "key content or the name of a set environment variable",
	},
	KindFilePath: {
		exists:   fileExists,
		expected: "the path of an existing file",
	},
}

// ruleOf returns the rule of a kind. Every Kind has one, so the error is a
// programming error.
func ruleOf(kind Kind) (kindRule, error) {
	rule, ok := kindRules[kind]
	if !ok {
		return kindRule{}, fmt.Errorf("secret kind %d has no rule", int(kind))
	}

	return rule, nil
}

// Field is one setting that accepts a Secret Agent reference. Flag or YAMLPath is
// empty when the setting accepts a reference on one input path only.
type Field struct {
	// Flag is the command line flag name, without dashes.
	Flag string
	// YAMLPath is the dot-separated path of the key in the configuration file.
	YAMLPath string
	Kind     Kind
	// TLS marks a setting that is used only when TLS is enabled for the Aerospike
	// connection. Its reference is not resolved while TLS is disabled, because the
	// setting is not used then.
	TLS bool
}

// Fields returns the settings that accept a Secret Agent reference.
func Fields() []Field {
	return slices.Clone(fields)
}

// KeySecretField returns the setting that holds a Secret Agent reference to the
// encryption key. The reference is resolved by backup-go, so the setting is not part
// of Fields; it only receives the references redirected from the key location
// settings, KindKeyFile and KindKeyEnv.
func KeySecretField() Field {
	return Field{Flag: "encryption-key-secret", YAMLPath: "encryption.key-secret", Kind: KindPlain}
}

var fields = []Field{
	// Aerospike connection.
	{Flag: "host", Kind: KindPlain},
	{Flag: "port", Kind: KindPlain},
	{Flag: "user", YAMLPath: "cluster.user", Kind: KindPlain},
	{Flag: "password", YAMLPath: "cluster.password", Kind: KindPassword},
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
	// Encryption.
	{Flag: "encryption-key-file", YAMLPath: "encryption.key-file", Kind: KindKeyFile},
	{Flag: "encryption-key-env", YAMLPath: "encryption.key-env", Kind: KindKeyEnv},
	// AWS S3.
	{Flag: "s3-bucket-name", YAMLPath: "aws.s3.bucket-name", Kind: KindPlain},
	{Flag: "s3-region", YAMLPath: "aws.s3.region", Kind: KindPlain},
	{Flag: "s3-profile", YAMLPath: "aws.s3.profile", Kind: KindPlain},
	{Flag: "s3-endpoint-override", YAMLPath: "aws.s3.endpoint-override", Kind: KindPlain},
	{Flag: "s3-access-key-id", YAMLPath: "aws.s3.access-key-id", Kind: KindPlain},
	{Flag: "s3-secret-access-key", YAMLPath: "aws.s3.secret-access-key", Kind: KindPlain},
	{Flag: "s3-storage-class", YAMLPath: "aws.s3.storage-class", Kind: KindPlain},
	{Flag: "s3-tier", YAMLPath: "aws.s3.tier", Kind: KindPlain},
	// Azure Blob.
	{Flag: "azure-account-name", YAMLPath: "azure.blob.account-name", Kind: KindPlain},
	{Flag: "azure-account-key", YAMLPath: "azure.blob.account-key", Kind: KindPlain},
	{Flag: "azure-tenant-id", YAMLPath: "azure.blob.tenant-id", Kind: KindPlain},
	{Flag: "azure-client-id", YAMLPath: "azure.blob.client-id", Kind: KindPlain},
	{Flag: "azure-client-secret", YAMLPath: "azure.blob.client-secret", Kind: KindPlain},
	{Flag: "azure-endpoint", YAMLPath: "azure.blob.endpoint", Kind: KindPlain},
	{Flag: "azure-container-name", YAMLPath: "azure.blob.container-name", Kind: KindPlain},
	{Flag: "azure-access-tier", YAMLPath: "azure.blob.access-tier", Kind: KindPlain},
	// GCP Storage.
	{Flag: "gcp-key-path", YAMLPath: "gcp.storage.key-path", Kind: KindFilePath},
	{Flag: "gcp-bucket-name", YAMLPath: "gcp.storage.bucket-name", Kind: KindPlain},
	{Flag: "gcp-endpoint-override", YAMLPath: "gcp.storage.endpoint-override", Kind: KindPlain},
}

// Target is a secret-capable setting on one input path.
type Target interface {
	// Name returns the name of the setting for error messages.
	Name() string
	// Value returns the current value of the setting as it was given: a Secret
	// Agent reference, or anything else, which Resolve leaves alone. A target that
	// has already parsed a literal value must not return the parsed result, which
	// could be mistaken for a reference.
	Value() string
	// Store writes a value to the setting. Resolve never reports the error it
	// returns, because the error may quote the value.
	Store(val string) error
}

// Describer is an optional interface of a Target. Resolve uses it for the error of
// a fetched value that the setting rejected, when the Kind of the setting does not
// describe the expected value itself.
type Describer interface {
	// Expected describes the values that the setting accepts, for example "a value
	// of type int". It must not quote any value of the setting.
	Expected() string
}

// Reference returns the Secret Agent reference that val holds, without the
// surrounding white space, and whether val is a reference at all. It is the one
// test for a reference on every input path, so that the same text cannot be a
// reference for one setting and a literal for another.
func Reference(val string) (ref string, ok bool) {
	ref = strings.TrimSpace(val)
	if !secretagent.IsSecret(ref) {
		return "", false
	}

	return ref, true
}

// clientFactory creates the Secret Agent client of a resolution run.
type clientFactory func(*backup.SecretAgentConfig) (*secretagent.Client, error)

// Resolve fetches every Secret Agent reference found in the settings of Fields and
// writes the value back according to the Kind of the setting. lookup returns the
// target of a field, or nil when the input path does not have it. All references are
// fetched over one Secret Agent client, created when the first reference is found.
// Errors name the setting and the reference, never the fetched value.
func Resolve(ctx context.Context, saCfg *backup.SecretAgentConfig, lookup func(Field) Target) error {
	return resolve(ctx, saCfg, lookup, backup.NewSecretAgentClient)
}

// resolve is Resolve with the function that creates the Secret Agent client. It is
// called once at most, for the first reference found.
func resolve(
	ctx context.Context,
	saCfg *backup.SecretAgentConfig,
	lookup func(Field) Target,
	newClient clientFactory,
) error {
	var client *secretagent.Client

	for _, field := range fields {
		target := lookup(field)
		if target == nil {
			continue
		}

		ref, ok := Reference(target.Value())
		if !ok {
			continue
		}

		if saCfg == nil {
			return fmt.Errorf("failed to resolve secret reference %s for %s: %w: %w",
				ref, target.Name(), backup.ErrInvalidConfig, ErrNoSecretAgent)
		}

		if client == nil {
			var err error

			// The error is already classified by backup-go.
			client, err = newClient(saCfg)
			if err != nil {
				return fmt.Errorf("failed to resolve secret reference %s for %s: %w", ref, target.Name(), err)
			}
		}

		// The error is already classified by backup-go.
		val, err := backup.ResolveSecret(ctx, client, ref)
		if err != nil {
			return fmt.Errorf("failed to resolve secret reference %s for %s: %w", ref, target.Name(), err)
		}

		if err := store(field, target, ref, val, lookup); err != nil {
			return fmt.Errorf("failed to apply the value of %s to %s: %w", ref, target.Name(), err)
		}
	}

	return nil
}

// store writes a fetched value to its target. The errors it returns are safe to
// print: they never contain val.
func store(field Field, target Target, ref, val string, lookup func(Field) Target) error {
	rule, err := ruleOf(field.Kind)
	if err != nil {
		return err
	}

	// A fetched value is final. One that is a reference again is rejected rather
	// than stored as text or resolved once more.
	if _, ok := Reference(val); ok {
		return fmt.Errorf("%w: it is another Secret Agent reference", ErrUnusableSecret)
	}

	if rule.keyLocation && looksLikeKey(val) {
		return redirectKey(rule, target, ref, lookup)
	}

	// A value that is not a usable location is rejected here: the code that opens
	// it would report it together with the value, which may be a key or a
	// credential rather than a location.
	if rule.exists != nil && !rule.exists(val) {
		return rule.unusable()
	}

	if err := target.Store(val); err != nil {
		// The error of Store is dropped on purpose, it may quote the value.
		return rejected(rule, target)
	}

	return nil
}

// rejected returns the error for a fetched value that its setting refused to
// store. A kind that accepts any value cannot say what was expected, so the
// description comes from the target when it has one.
func rejected(rule kindRule, target Target) error {
	if rule.expected != "" {
		return rule.unusable()
	}

	describer, ok := target.(Describer)
	if !ok || describer.Expected() == "" {
		return rule.unusable()
	}

	return fmt.Errorf("%w: expected %s", ErrUnusableSecret, describer.Expected())
}

// fileExists reports whether val is the path of an existing file.
func fileExists(val string) bool {
	info, err := os.Stat(val)

	return err == nil && !info.IsDir()
}

// envExists reports whether val is the name of a set environment variable.
func envExists(val string) bool {
	return os.Getenv(val) != ""
}

// redirectKey moves a reference to key content from a key location setting to the
// key secret setting. Both writes bypass the rules on purpose: the key secret
// setting receives the reference itself, and the key location setting is cleared.
func redirectKey(rule kindRule, target Target, ref string, lookup func(Field) Target) error {
	keySecret := lookup(KeySecretField())
	if keySecret == nil {
		return fmt.Errorf("%w: it holds key content, which this command does not accept", ErrUnusableSecret)
	}

	if current := strings.TrimSpace(keySecret.Value()); current != "" && current != ref {
		return fmt.Errorf("%w: it holds key content, but %s is already set", ErrUnusableSecret, keySecret.Name())
	}

	if err := keySecret.Store(ref); err != nil {
		return rule.unusable()
	}

	if err := target.Store(""); err != nil {
		return rule.unusable()
	}

	return nil
}

// Normalize parses a fetched value the way its setting does and returns it in a
// form that the setting can parse again without reading any file or environment
// variable: a password or the content of a certificate, Base64 encoded behind the
// b64: prefix. It is for the input paths that store a fetched value as text and
// parse it later, so that the source is read once and the later parsing cannot
// fail with an error that quotes the value. Other kinds are returned as is.
// The error never contains val.
func Normalize(kind Kind, val string) (string, error) {
	rule, err := ruleOf(kind)
	if err != nil {
		return "", err
	}

	if rule.normalize == nil {
		return val, nil
	}

	normalized, err := rule.normalize(val)
	if err != nil {
		// The error is dropped on purpose, it may quote the value.
		return "", rule.unusable()
	}

	return normalized, nil
}

// normalizePassword reads a password or a password source and returns the
// password as a b64: value.
func normalizePassword(val string) (string, error) {
	var password asFlags.PasswordFlag
	if err := SetPassword(&password, val); err != nil {
		return "", err
	}

	return encodeB64(password.String()), nil
}

// normalizeCert reads a certificate value and returns its content as a b64: value.
func normalizeCert(val string) (string, error) {
	var cert asFlags.CertFlag
	if err := SetCert(&cert, val); err != nil {
		return "", err
	}

	return encodeB64(string(cert)), nil
}

// encodeB64 returns val as a b64: value of the tools-common-go flags, or an empty
// string for an empty val.
func encodeB64(val string) string {
	if val == "" {
		return ""
	}

	// The b64: decoder of tools-common-go drops one trailing line feed, so one more
	// is added to keep the content intact. TestNormalize checks the round trip
	// against that decoder and fails if its behavior changes.
	if strings.HasSuffix(val, "\n") {
		val += "\n"
	}

	return b64Prefix + base64.StdEncoding.EncodeToString([]byte(val))
}

// SetPassword sets a password flag from a value fetched from the Secret Agent: a
// password or a file:, env:, env-b64: or b64: password source. Unlike
// PasswordFlag.Set, the error names only the kind of the source and why it could
// not be read, never the value or a part of it: a fetched value is a secret as a
// whole. Use SetLiteralPassword for a value that the user typed.
func SetPassword(dst *asFlags.PasswordFlag, val string) error {
	err := dst.Set(val)
	if err == nil {
		return nil
	}

	return unreadablePasswordSource(val, err)
}

// unreadablePasswordSource returns the error for a password source that
// PasswordFlag.Set failed to read with err. It names the kind of the source and
// the reason, and nothing of val.
func unreadablePasswordSource(val string, err error) error {
	// PasswordFlag.Set fails only for a value with one of its source prefixes. The
	// underlying error is dropped on purpose, it may quote the password.
	source, payload, _ := strings.Cut(val, ":")
	reason := "the value is not valid Base64"

	switch {
	case errors.Is(err, asFlags.ErrEnvironmentVariableNotFound):
		reason = "the environment variable is not set or empty"
	case source == passwordSourceFile:
		reason = "the file cannot be read"
	case source == passwordSourceB64 && payload == "":
		reason = "the value is empty"
	}

	return fmt.Errorf("failed to read the password from the %q source: %s", source+":", reason)
}

// SetLiteralPassword sets a password flag from a value that the user typed on the
// command line or in the configuration file: a password or a file:, env:, env-b64:
// or b64: password source. When a source cannot be read, the error names what the
// user has to fix, the file with the reason of the operating system or the
// environment variable. It never contains a password: the value of a b64: source
// and the content of a file or of a variable are not part of it.
func SetLiteralPassword(dst *asFlags.PasswordFlag, val string) error {
	err := dst.Set(val)
	if err == nil {
		return nil
	}

	// PasswordFlag.Set fails only for a value with one of its source prefixes. Its
	// own error is not passed on, it quotes the value of a b64: source.
	source, payload, _ := strings.Cut(val, ":")

	switch {
	case source == passwordSourceFile:
		return fmt.Errorf("failed to read the password from file %s: %w", payload, passwordFileError(payload))
	case errors.Is(err, asFlags.ErrEnvironmentVariableNotFound):
		return fmt.Errorf("environment variable %s is not set or empty", payload)
	case source == passwordSourceEnvB64:
		return fmt.Errorf("the content of environment variable %s is not valid Base64", payload)
	case source == passwordSourceB64 && payload == "":
		return errors.New(`the "b64:" value is empty`)
	case source == passwordSourceB64:
		return errors.New(`the "b64:" value is not valid Base64`)
	default:
		return unreadablePasswordSource(val, err)
	}
}

// errPasswordFileUnreadable is the reason given for a password file that
// PasswordFlag.Set failed to read, when reading it again does not fail.
var errPasswordFileUnreadable = errors.New("the file cannot be read")

// passwordFileError returns why the file of a file: password source cannot be
// read, without its path, which the caller names. PasswordFlag.Set does not wrap
// the error of the operating system, so the file is read once more to get it.
func passwordFileError(path string) error {
	_, err := os.ReadFile(path)

	var pathErr *fs.PathError

	switch {
	case errors.As(err, &pathErr):
		return pathErr.Err
	case err != nil:
		return err
	default:
		return errPasswordFileUnreadable
	}
}

// SetCert sets a certificate flag. PEM content, for example a value fetched from
// the Secret Agent, is stored as content. Anything else goes through CertFlag.Set,
// which reads a file path or decodes a b64: value.
func SetCert(dst *asFlags.CertFlag, val string) error {
	if strings.Contains(val, pemHeader) {
		*dst = asFlags.CertFlag(val)

		return nil
	}

	return dst.Set(val)
}

// looksLikeKey reports whether val is key content rather than the location of a
// key. Key content is what backup-go accepts from the Secret Agent: a PEM block, or
// the Base64 form of a PEM block or of its DER body, possibly encoded twice.
//
// backup-go decides the same thing in an unexported function, so this is a second
// copy of that rule and has to follow it. A value that only one of the two takes
// for a key ends as an error (not a usable location here, or not a key there), not
// as a key used as a path.
func looksLikeKey(val string) bool {
	if strings.Contains(val, pemHeader) {
		return true
	}

	return isBase64Key(val, maxBase64KeyDepth)
}

// isBase64Key reports whether val is a long Base64 value that decodes, in at most
// depth steps, to a PEM block or to DER data.
func isBase64Key(val string, depth int) bool {
	compact := strings.Join(strings.Fields(val), "")
	if depth == 0 || len(compact) < minBase64KeyLen {
		return false
	}

	decoded, err := base64.StdEncoding.DecodeString(compact)
	if err != nil {
		return false
	}

	if decoded[0] == derSequenceTag || bytes.Contains(decoded, []byte(pemHeader)) {
		return true
	}

	return isBase64Key(string(decoded), depth-1)
}
