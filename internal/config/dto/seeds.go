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
	"net/netip"
	"strconv"
	"strings"
	"unicode"
)

// maxPort is the largest TCP port.
const maxPort = 65535

// seedString returns the seed at position pos of cluster.seeds in the form
// host[:tls-name][:port] that the seed parser reads. Host and tls-name are trimmed of
// surrounding white space. The parser splits the seeds at commas and reads the parts
// of a seed by their colons, so a seed is rejected, in this order, when:
//   - it is null or has no host;
//   - its host contains a comma;
//   - its host is not a valid address, see parseSeedHost;
//   - its tls-name contains a comma or a colon, while TLS is enabled;
//   - its port is outside 0-65535, where 0 means the default port;
//   - its host carries its own port and port is set;
//   - its host carries its own port or TLS name and tls-name is set, while TLS is
//     enabled.
//
// While TLS is disabled, tls-name is ignored, like the other TLS settings. A seed
// without a port gets defaultPort from the client configuration, but a TLS name is
// read only when a port follows it, so defaultPort is written out then.
//
// The errors name the position and the rule, but not the value, which may carry
// credentials, such as a host written as user:password@host.
func seedString(seed *ClusterSeed, pos int, tlsEnabled bool, defaultPort int) (string, error) {
	var host string
	if seed != nil {
		host = strings.TrimSpace(derefString(seed.Host))
	}

	if host == "" {
		return "", fmt.Errorf("cluster.seeds host at position %d must not be empty", pos)
	}

	if strings.Contains(host, ",") {
		return "", fmt.Errorf("cluster.seeds host at position %d must not contain \",\"", pos)
	}

	parts, ok := parseSeedHost(host)
	if !ok {
		return "", fmt.Errorf("cluster.seeds host at position %d is not a valid address", pos)
	}

	var tlsName string
	if tlsEnabled {
		tlsName = strings.TrimSpace(derefString(seed.TLSName))
		if strings.ContainsAny(tlsName, ",:") {
			return "", fmt.Errorf("cluster.seeds tls-name at position %d must not contain \",\" or \":\"", pos)
		}
	}

	port := derefInt(seed.Port)
	if port < 0 || port > maxPort {
		return "", fmt.Errorf("cluster.seeds port at position %d must be between 0 and %d, got %d",
			pos, maxPort, port)
	}

	if port != 0 && parts.hasPort {
		return "", fmt.Errorf("cluster.seeds host at position %d already contains a port, "+
			"so port must not be set", pos)
	}

	if tlsName != "" && (parts.hasPort || parts.hasTLSName) {
		return "", fmt.Errorf("cluster.seeds host at position %d already contains a port or TLS name, "+
			"so tls-name must not be set", pos)
	}

	hostStr := seedHost(host)

	if tlsName != "" {
		hostStr += ":" + tlsName
	}

	if port == 0 && !parts.hasPort && (tlsName != "" || parts.hasTLSName) {
		port = defaultPort
	}

	if port != 0 {
		hostStr += ":" + strconv.Itoa(port)
	}

	return hostStr, nil
}

// seedHostParts describes what a seed host carries after its address.
type seedHostParts struct {
	// hasTLSName is set when the host carries a TLS name, with or without a port.
	hasTLSName bool
	// hasPort is set when the host carries a port.
	hasPort bool
}

// parseSeedHost reports what host carries after its address, and whether host is a
// valid seed host. A valid host is one of:
//   - an IP address without brackets; an IPv6 zone must be a name, see isSeedName;
//   - a name, or an IP address in brackets, optionally followed by :port, :tls-name or
//     :tls-name:port, where a port is 1-65535 in decimal digits without a
//     leading zero, which the seed parser would read as octal, and a TLS name is one or
//     more parts separated by colons, see isSeedTLSNamePart, but a single part when no
//     port follows it.
func parseSeedHost(host string) (seedHostParts, bool) {
	var parts seedHostParts

	if addr, err := netip.ParseAddr(host); err == nil {
		return parts, validZone(addr)
	}

	rest, hasRest, ok := cutSeedAddress(host)
	if !ok {
		return parts, false
	}

	if !hasRest {
		return parts, true
	}

	names := strings.Split(rest, ":")
	for _, name := range names {
		if !isSeedTLSNamePart(name) {
			return parts, false
		}
	}

	last := names[len(names)-1]
	if !isDigits(last) {
		// The host ends with a TLS name, which is a single name without a port.
		parts.hasTLSName = true

		return parts, len(names) == 1
	}

	port, err := strconv.Atoi(last)
	// The name holds digits only and has no leading zero, so the port is at least 1.
	if err != nil || port > maxPort || last[0] == '0' {
		return parts, false
	}

	parts.hasPort = true
	parts.hasTLSName = len(names) > 1

	return parts, true
}

// cutSeedAddress checks the address at the start of host, a name or an IP address in
// brackets, and returns what follows the colon after it, and whether there is one.
func cutSeedAddress(host string) (rest string, hasRest, ok bool) {
	inner, bracketed := strings.CutPrefix(host, "[")
	if !bracketed {
		var addr string

		addr, rest, hasRest = strings.Cut(host, ":")

		return rest, hasRest, isSeedName(addr)
	}

	addr, suffix, closed := strings.Cut(inner, "]")
	if !closed {
		return "", false, false
	}

	ip, err := netip.ParseAddr(addr)
	if err != nil || !validZone(ip) {
		return "", false, false
	}

	if suffix == "" {
		return "", false, true
	}

	// Anything after the closing bracket must start with a colon.
	rest, hasRest = strings.CutPrefix(suffix, ":")
	if !hasRest {
		return "", false, false
	}

	return rest, true, true
}

// validZone reports whether the IPv6 zone of addr, if any, is a name.
func validZone(addr netip.Addr) bool {
	zone := addr.Zone()

	return zone == "" || isSeedName(zone)
}

// isSeedName reports whether s is a valid host name or IPv6 zone: a non-empty string
// without ',', ':', '[', ']' and white space, which the seed parser would read as
// separators or which would make the host ambiguous. Other characters, such as
// non-ASCII letters or '*', are accepted, as the seed parser accepts them.
func isSeedName(s string) bool {
	return s != "" && !strings.ContainsFunc(s, isSeedSeparator)
}

// isDigits reports whether s holds ASCII decimal digits only.
func isDigits(s string) bool {
	return !strings.ContainsFunc(s, func(r rune) bool { return r < '0' || r > '9' })
}

// isSeedTLSNamePart reports whether s is a valid part of a TLS name inside a seed host:
// a non-empty string without ',' and ']', like the tls-name setting, which also allows
// white space and '['. A ']' is rejected, as in a host such as [::1]:x]:y:4000 the seed
// parser would read the address up to the last "]:".
func isSeedTLSNamePart(s string) bool {
	return s != "" && !strings.ContainsAny(s, ",]")
}

// isSeedSeparator reports whether r must not occur in a host name or IPv6 zone, see
// isSeedName.
func isSeedSeparator(r rune) bool {
	return r == ',' || r == ':' || r == '[' || r == ']' || unicode.IsSpace(r)
}

// seedHost returns host in the form the seed parser expects: an IPv6 address is
// put in brackets, so that its colons are not read as the separators of the TLS
// name and the port. Other hosts, including an IPv6 address already in brackets,
// are returned as is.
func seedHost(host string) string {
	if addr, err := netip.ParseAddr(host); err == nil && addr.Is6() {
		return "[" + host + "]"
	}

	return host
}
