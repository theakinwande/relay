#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Verify the active Go toolchain is at least the supported 1.26 patch.
set -eu

required=1.26.12

detected=$(go env GOVERSION 2>/dev/null | sed 's/^go//' || true)
if [ -z "$detected" ]; then
	echo "Go $required or newer is required; the 'go' command was not found or reported no version." >&2
	echo "Install Go $required from https://go.dev/dl/ and retry." >&2
	exit 1
fi

# Ignore pre-release/build suffixes for the minimum comparison.
base=$(printf '%s' "$detected" | sed 's/[^0-9.].*$//')
if [ -z "$base" ]; then
	echo "Go $required or newer is required; detected unparseable version 'go$detected'." >&2
	exit 1
fi

if ! awk -v required="$required" -v detected="$base" 'BEGIN {
	nr = split(required, r, ".")
	nd = split(detected, d, ".")
	for (i = 1; i <= 3; i++) {
		rv = (i <= nr ? r[i] : 0) + 0
		dv = (i <= nd ? d[i] : 0) + 0
		if (dv > rv) exit 0
		if (dv < rv) exit 1
	}
	exit 0
}'; then
	echo "Go $required or newer is required; detected go$detected." >&2
	echo "Install Go $required from https://go.dev/dl/ and retry." >&2
	exit 1
fi
echo "Go toolchain ok: go$detected (required >= $required)"
