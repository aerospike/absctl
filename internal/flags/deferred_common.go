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
	"github.com/aerospike/absctl/internal/secrets"
	asFlags "github.com/aerospike/tools-common-go/flags"
	"github.com/spf13/pflag"
)

// stringFlagType is the pflag type name of a plain string flag.
const stringFlagType = "string"

// deferredValue is implemented by the flag value wrappers of this file.
type deferredValue interface {
	// pendingRef returns the Secret Agent reference that the flag was given and
	// that is not resolved yet, or an empty string. Unlike String(), it never
	// returns a parsed value.
	pendingRef() string
}

// pendingReference is the state that the flag value wrappers of this file share:
// the Secret Agent reference that the flag was given and that is not resolved yet.
type pendingReference struct {
	// raw is the reference without the surrounding white space, or an empty string.
	raw string
}

// take records val when it is a Secret Agent reference and drops the recorded
// reference otherwise. It reports whether val is a reference, and whether a
// reference was recorded before the call, which makes val its resolved value.
func (p *pendingReference) take(val string) (isRef, wasPending bool) {
	wasPending = p.raw != ""
	p.raw, isRef = secrets.Reference(val)

	return isRef, wasPending
}

func (p *pendingReference) pendingRef() string {
	return p.raw
}

// text returns the recorded reference, or the text of the wrapped value when
// there is none.
func (p *pendingReference) text(original pflag.Value) string {
	if p.raw != "" {
		return p.raw
	}

	return original.String()
}

// deferredCertValue wraps a CertFlag to defer file reading when the value is a
// Secret Agent reference (secrets:resource:key). Without this wrapper,
// CertFlag.Set() attempts to read the value as a file path during flag parsing,
// which fails before PersistentPreRunE can resolve secrets.
//
// After resolution PEM content is assigned directly, and anything else goes
// through CertFlag.Set() as a file path or a b64: value (see secrets.SetCert).
type deferredCertValue struct {
	pendingReference

	original *asFlags.CertFlag
}

func (d *deferredCertValue) Set(val string) error {
	isRef, wasPending := d.take(val)

	switch {
	case isRef:
		return nil
	case wasPending:
		return secrets.SetCert(d.original, val)
	default:
		return d.original.Set(val)
	}
}

func (d *deferredCertValue) String() string {
	return d.text(d.original)
}

func (d *deferredCertValue) Type() string {
	return d.original.Type()
}

// deferredSecretValue wraps any pflag.Value to defer validation when the value
// is a Secret Agent reference (secrets:resource:key). The resolved value is
// always passed to the original Set() method, which is correct for types like
// HostTLSPortSliceFlag, TLSProtocolsFlag, CertPathFlag and int where Set() can
// parse the resolved string.
type deferredSecretValue struct {
	pendingReference

	original pflag.Value
}

func (d *deferredSecretValue) Set(val string) error {
	if isRef, _ := d.take(val); isRef {
		return nil
	}

	return d.original.Set(val)
}

func (d *deferredSecretValue) String() string {
	return d.text(d.original)
}

func (d *deferredSecretValue) Type() string {
	return d.original.Type()
}

// deferredPasswordValue wraps a PasswordFlag to keep a password out of flag parsing
// errors. PasswordFlag.Set() reads the file:, env:, env-b64: and b64: sources, and
// when it fails during flag parsing, pflag reports the error together with the whole
// flag value, which may be the password. Set() therefore never fails: it parses
// the value at once, so that the password is set even on a command that does not
// call App.PreRun, and keeps a parsing error for takeErr(), which App.PreRun
// reports. That error names the file or the environment variable of a source that
// cannot be read, and never the value of a b64: source (see
// secrets.SetLiteralPassword). A Secret Agent reference is kept until it is
// resolved, and its value is stored with setResolved().
type deferredPasswordValue struct {
	pendingReference

	// err is the error of the last Set(), reported by takeErr().
	err      error
	original *asFlags.PasswordFlag
}

func (d *deferredPasswordValue) Set(val string) error {
	d.err = nil

	if isRef, _ := d.take(val); isRef {
		return nil
	}

	d.err = secrets.SetLiteralPassword(d.original, val)

	return nil
}

// setResolved stores the value that the Secret Agent returned for the reference of
// the flag. Unlike the error that Set() keeps, its error has nothing of val in it:
// a fetched value is a secret as a whole (see secrets.SetPassword).
func (d *deferredPasswordValue) setResolved(val string) error {
	d.raw = ""
	d.err = nil

	return secrets.SetPassword(d.original, val)
}

// takeErr returns the error of the last Set(), once.
func (d *deferredPasswordValue) takeErr() error {
	err := d.err
	d.err = nil

	return err
}

func (d *deferredPasswordValue) String() string {
	return d.text(d.original)
}

func (d *deferredPasswordValue) Type() string {
	return d.original.Type()
}

// PrepareAerospikeFlags adapts the tools-common-go Aerospike connection flags
// for absctl: it defers Secret Agent references (see WrapFlagsForSecrets) and
// hides the unsupported EXTERNAL_INSECURE auth mode.
// Must be called after NewFlagSet() and before the flagset is parsed by cobra.
func PrepareAerospikeFlags(fs *pflag.FlagSet) {
	WrapFlagsForSecrets(fs)
	hideInsecureAuthMode(fs)
}

// WrapFlagsForSecrets replaces the Values of the secret-capable flags listed in
// secrets.Fields with deferred wrappers, so that a Secret Agent reference
// (secrets:resource:key) passes flag parsing and is resolved by App.PreRun.
// Must be called after NewFlagSet() and before the flagset is parsed by cobra.
//
// The wrapper is chosen by the Kind of the field, see wrapForSecrets.
func WrapFlagsForSecrets(fs *pflag.FlagSet) {
	for _, field := range secrets.Fields() {
		if field.Flag == "" {
			continue
		}

		f := fs.Lookup(field.Flag)
		if f == nil {
			continue
		}

		f.Value = wrapForSecrets(field.Kind, f.Value)
	}
}

// wrapForSecrets returns the deferred wrapper of a flag value for a field of the
// given kind. Certificate and password flags get specialized wrappers. Any other
// value that is not a plain string gets a generic wrapper that delegates to the
// original Set() after resolution. A plain string accepts a reference as is and is
// returned unwrapped.
//
// The choice depends on the Go type of the value as well as on the kind, so it is
// not part of the kind rules of the secrets package. TestWrapFlagsForSecrets pins
// the wrapper that every flag of secrets.Fields gets.
func wrapForSecrets(kind secrets.Kind, value pflag.Value) pflag.Value {
	switch kind {
	case secrets.KindPEMOrPath:
		if cert, ok := value.(*asFlags.CertFlag); ok {
			return &deferredCertValue{original: cert}
		}
	case secrets.KindPassword:
		if password, ok := value.(*asFlags.PasswordFlag); ok {
			return &deferredPasswordValue{original: password}
		}
	}

	if value.Type() == stringFlagType {
		return value
	}

	return &deferredSecretValue{original: value}
}
