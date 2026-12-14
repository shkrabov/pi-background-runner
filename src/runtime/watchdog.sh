#!/bin/bash
# Keep a cheap pipe reader while the owner lives. Only a nonempty registry
# at EOF needs the shared Linux process-group verification code.
set -eu
cat >/dev/null
[[ -s "$1" ]] || exit 0
exec "$3" "${0%/*}/watchdog-cleanup.mjs" "$1" "$2"
