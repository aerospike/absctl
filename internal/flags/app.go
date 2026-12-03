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
	"fmt"
	"slices"
	"strings"

	"github.com/aerospike/absctl/internal/models"
	"github.com/aerospike/absctl/internal/secrets"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// Flag names referenced outside the flag set that registers them.
const (
	// FlagConfig is the name of the flag that sets the YAML configuration file.
	FlagConfig = "config"
	// FlagVersion is the name of the flag that prints the application version.
	FlagVersion = "version"
	// FlagHelp is the name of the flag that prints help.
	FlagHelp = "help"
)

const (
	// flagTLSEnable is the name of the tools-common-go flag that enables TLS for the
	// Aerospike connection.
	flagTLSEnable = "tls-enable"
	// boolFlagTrue is the text of a boolean flag that is set.
	boolFlagTrue = "true"
)

// ConfigCompatibleFlags returns the names of the flags that may be combined with
// --config. The configuration file is the single source of truth, so any other flag
// would be silently overridden by it and is rejected instead.
func ConfigCompatibleFlags() []string {
	return []string{FlagConfig, FlagVersion, FlagHelp}
}

// TextConfigExclusive returns the rule for combining --config with other flags, as
// plain text for help output.
func TextConfigExclusive() string {
	return FormatConfigExclusive(func(name string) string { return "--" + name })
}

// FormatConfigExclusive returns the rule for combining --config with other flags, with
// every flag name rendered by flagName, for example as a markdown code span.
func FormatConfigExclusive(flagName func(name string) string) string {
	allowed := make([]string, 0, len(ConfigCompatibleFlags()))

	for _, name := range ConfigCompatibleFlags() {
		if name != FlagConfig {
			allowed = append(allowed, flagName(name))
		}
	}

	return "The file is the single source of truth: no other flags are allowed with " + flagName(FlagConfig) +
		", except " + strings.Join(allowed, ", ") + "."
}

type App struct {
	models.App
}

func NewApp() *App {
	return &App{}
}

func (f *App) NewFlagSet() *pflag.FlagSet {
	flagSet := &pflag.FlagSet{}

	flagSet.BoolP(FlagHelp, "Z", models.DefaultAppHelp, "Display help information.")
	flagSet.BoolVarP(&f.Verbose, "verbose", "v",
		models.DefaultAppVerbose,
		"Enable more detailed logging.")
	flagSet.StringVar(&f.LogLevel, "log-level",
		models.DefaultAppLogLevel,
		"Determine log level for --verbose output. Log levels are: debug, info, warn, error.")
	flagSet.BoolVar(&f.LogJSON, "log-json",
		models.DefaultAppLogJSON,
		"Set output in JSON format for parsing by external tools.")
	flagSet.StringVar(&f.LogFile, "log-file",
		models.DefaultAppLogFile,
		"Path to log file. If empty, logs will be printed to stderr.")
	flagSet.StringVar(&f.ConfigFilePath, FlagConfig,
		models.DefaultAppConfigFilePath,
		"Path to YAML configuration file. "+TextConfigExclusive())

	return flagSet
}

// GetApp returns the App struct.
func (f *App) GetApp() *models.App {
	return &f.App
}

// PreRun contains logic that is executed right after flag parsing: it resolves the
// Secret Agent references of the flags listed in secrets.Fields and reports the
// errors that the password flags kept back during flag parsing (see
// deferredPasswordValue). Before contacting the Secret Agent, it rejects TLS flags
// set without --tls-enable (see checkTLSFlags) and Secret Agent TLS settings
// without a CA file (see models.SecretAgent.ValidateTLS).
func (f *App) PreRun(cmd *cobra.Command, sa *models.SecretAgent) error {
	fs := cmd.Flags()

	if err := checkTLSFlags(fs); err != nil {
		return err
	}

	if err := sa.ValidateTLS(); err != nil {
		return err
	}

	err := secrets.Resolve(cmd.Context(), sa.Config(), func(field secrets.Field) secrets.Target {
		return newFlagTarget(fs, field)
	})
	if err != nil {
		return err
	}

	return deferredFlagErrors(fs)
}

// flagTarget adapts a flag to secrets.Target.
type flagTarget struct {
	flag *pflag.Flag
}

// newFlagTarget returns the target of a secret-capable field on the command line,
// or nil when the field has no flag in fs. A TLS flag set while TLS is disabled is
// rejected by checkTLSFlags before, so it is never resolved.
func newFlagTarget(fs *pflag.FlagSet, field secrets.Field) secrets.Target {
	if field.Flag == "" {
		return nil
	}

	flag := fs.Lookup(field.Flag)
	if flag == nil {
		return nil
	}

	return flagTarget{flag: flag}
}

// tlsTextFlags are the TLS flags whose value shows what was given, so that one
// given its default value sets nothing. The value of the certificate and password
// flags is what was read from a file or a source instead, which can be empty
// although a path or a source was given, so any of them given sets TLS.
var tlsTextFlags = []string{flagTLSEnable, "tls-name", "tls-protocols"}

// checkTLSFlags returns an error when a TLS flag of the Aerospike connection is set
// while TLS is disabled: the flag would be ignored and the connection would run in
// plaintext although the user asked for TLS settings. A flag of tlsTextFlags given
// its default value, such as the default protocols in any spelling, sets nothing,
// as in a configuration file; a given --tls-enable is false here, its default.
func checkTLSFlags(fs *pflag.FlagSet) error {
	if tlsEnabled(fs) {
		return nil
	}

	var name string

	// Visit walks only the flags that were given, in lexical order.
	fs.Visit(func(flag *pflag.Flag) {
		if name != "" || !strings.HasPrefix(flag.Name, tlsFlagPrefix) {
			return
		}

		if slices.Contains(tlsTextFlags, flag.Name) && flag.Value.String() == flag.DefValue {
			return
		}

		name = flag.Name
	})

	if name != "" {
		return fmt.Errorf("--%s requires --%s", name, flagTLSEnable)
	}

	return nil
}

// tlsEnabled reports whether the flag that enables TLS for the Aerospike
// connection is set to true.
func tlsEnabled(fs *pflag.FlagSet) bool {
	flag := fs.Lookup(flagTLSEnable)

	return flag != nil && flag.Value.String() == boolFlagTrue
}

func (t flagTarget) Name() string {
	return "--" + t.flag.Name
}

// Value returns the pending reference of a wrapped flag, which has already parsed
// any other value, and the value of a plain string flag.
func (t flagTarget) Value() string {
	if deferred, ok := t.flag.Value.(deferredValue); ok {
		return deferred.pendingRef()
	}

	return t.flag.Value.String()
}

// Expected implements secrets.Describer with the type that the help shows for the
// flag. A plain string flag accepts any value and has no description.
func (t flagTarget) Expected() string {
	typ := t.flag.Value.Type()
	if typ == stringFlagType {
		return ""
	}

	return "a value of type " + typ
}

func (t flagTarget) Store(val string) error {
	// Set() of a password flag is for a value that the user typed, and its error
	// names the file or the variable of a password source.
	if deferred, ok := t.flag.Value.(*deferredPasswordValue); ok {
		return deferred.setResolved(val)
	}

	return t.flag.Value.Set(val)
}

// deferredFlagErrors reports the errors that the password flags kept back during
// flag parsing.
func deferredFlagErrors(fs *pflag.FlagSet) error {
	var err error

	fs.VisitAll(func(flag *pflag.Flag) {
		deferred, ok := flag.Value.(*deferredPasswordValue)
		if !ok || err != nil {
			return
		}

		if setErr := deferred.takeErr(); setErr != nil {
			err = fmt.Errorf("failed to set --%s: %w", flag.Name, setErr)
		}
	})

	return err
}
