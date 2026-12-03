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
	"fmt"
	"strings"

	"github.com/aerospike/backup-go"
	sa "github.com/aerospike/tools-common-go/secretagent"
)

// SecretAgent contains flags that will be mapped to SecretAgentConfig for backup and restore operations.
type SecretAgent struct {
	ConnectionType     string
	Address            string
	Port               int
	TimeoutMillisecond int

	CaFile   string
	TLSName  string
	CertFile string
	KeyFile  string

	IsBase64 bool
}

// Validate checks if SecretAgent params are valid.
func (s *SecretAgent) Validate() error {
	if s == nil {
		return nil
	}

	if s.ConnectionType == "" {
		return fmt.Errorf("missing connection type")
	}

	if !strings.EqualFold(s.ConnectionType, sa.ConnectionTypeTCP) &&
		!strings.EqualFold(s.ConnectionType, sa.ConnectionTypeUDS) {
		return fmt.Errorf("unsupported connection type: %s", s.ConnectionType)
	}

	return s.ValidateTLS()
}

// ValidateTLS checks that the TLS settings of a configured agent come with a CA
// file. The agent client uses TLS only when a CA file is set, so without one a TLS
// name would be dropped and the connection, which carries every secret, would run
// in plaintext. An agent without an address is not used, and one on a unix socket
// is local and takes no TLS, so neither is checked. Call it before the agent is
// first contacted.
func (s *SecretAgent) ValidateTLS() error {
	if s == nil || s.Address == "" || s.CaFile != "" ||
		strings.EqualFold(s.ConnectionType, sa.ConnectionTypeUDS) {
		return nil
	}

	// The setting is named as a flag and as a key of the secret-agent section of a
	// configuration file, as the agent is configured either way.
	var setting string

	switch {
	case s.CertFile != "":
		setting = "cert-file"
	case s.KeyFile != "":
		setting = "key-file"
	case s.TLSName != "":
		setting = "tls-name"
	default:
		return nil
	}

	return fmt.Errorf("secret agent --sa-%s (secret-agent.%s) requires --sa-ca-file (secret-agent.ca-file)",
		setting, setting)
}

// Config returns SecretAgentConfig for backup and restore operations.
func (s *SecretAgent) Config() *backup.SecretAgentConfig {
	if s == nil {
		return nil
	}

	if s.Address == "" {
		return nil
	}

	c := &backup.SecretAgentConfig{}
	c.Address = &s.Address

	if s.ConnectionType != "" {
		ct := strings.ToLower(s.ConnectionType)
		c.ConnectionType = &ct
	}

	if s.Port != 0 {
		c.Port = &s.Port
	}

	if s.TimeoutMillisecond != 0 {
		c.TimeoutMillisecond = &s.TimeoutMillisecond
	}

	if s.CaFile != "" {
		c.CaFile = &s.CaFile
	}

	if s.TLSName != "" {
		c.TLSName = &s.TLSName
	}

	if s.CertFile != "" {
		c.CertFile = &s.CertFile
	}

	if s.KeyFile != "" {
		c.KeyFile = &s.KeyFile
	}

	if s.CertFile != "" {
		c.CertFile = &s.CertFile
	}

	if s.KeyFile != "" {
		c.KeyFile = &s.KeyFile
	}

	if s.IsBase64 {
		c.IsBase64 = &s.IsBase64
	}

	return c
}
