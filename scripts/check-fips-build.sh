#!/bin/bash
# Checks that absctl binaries were built with the pinned Go Cryptographic Module and without cgo.
#
# Usage: scripts/check-fips-build.sh <gofips140-version> <binary>...
#   e.g. scripts/check-fips-build.sh "$(make -s print-gofips140)" dist/absctl_linux_amd64
#
# `go version -m` reports the resolved snapshot, such as GOFIPS140=v1.0.0-c2097c7c, so the
# pinned version may be followed by a hash suffix.
set -euo pipefail

if [ "$#" -lt 2 ]; then
	echo "usage: $0 <gofips140-version> <binary>..." >&2
	exit 2
fi

want="$1"
shift

fail=0
for bin in "$@"; do
	if ! info="$(go version -m "$bin")"; then
		echo "::error::failed to read build info from ${bin}"
		fail=1
		continue
	fi

	bad=0

	if ! grep -qE "^[[:space:]]+build[[:space:]]+GOFIPS140=${want//./\\.}(-[0-9a-f]+)?$" <<<"$info"; then
		got="$(grep -E 'GOFIPS140=' <<<"$info" | awk '{print $2}' || true)"
		echo "::error::${bin} is not built with GOFIPS140=${want} (got: ${got:-none})"
		bad=1
	fi
	if ! grep -qE '^[[:space:]]+build[[:space:]]+CGO_ENABLED=0$' <<<"$info"; then
		echo "::error::${bin} is not built with CGO_ENABLED=0"
		bad=1
	fi
	if ! grep -qE '^[[:space:]]+build[[:space:]]+DefaultGODEBUG=.*fips140=off' <<<"$info"; then
		echo "::error::${bin} does not default to fips140=off"
		bad=1
	fi

	if [ "$bad" -ne 0 ]; then
		fail=1
		continue
	fi
	echo "OK: ${bin} (GOFIPS140=${want}, CGO_ENABLED=0, fips140=off by default)"
done

exit "$fail"
