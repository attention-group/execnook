#!/bin/sh
# Usage: sh examples/batch/ci.sh TEMPLATE INPUT NEW_OUTPUT
set -eu
if [ "$#" -ne 3 ] || [ ! -r "$2" ] || [ -e "$3" ]; then
    echo "usage: ci.sh TEMPLATE READABLE_INPUT NEW_OUTPUT" >&2
    exit 2
fi

sandbox=$(sandboxctl sandbox create --template "$1" --ttl 15m --output id)
cleanup() {
    status=$?
    trap - EXIT
    if ! sandboxctl sandbox delete "$sandbox" >&2; then
        echo "cleanup failed for $sandbox" >&2
        if [ "$status" -eq 0 ]; then status=125; fi
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

sandboxctl sandbox wait "$sandbox" >&2
sandboxctl files upload "$sandbox" "$2" --to targets.txt --wait >&2
# Git Bash must leave the remote POSIX path intact for the native CLI.
job=$(MSYS2_ARG_CONV_EXCL=/bin/sh sandboxctl exec "$sandbox" --timeout 2m --output id -- \
    /bin/sh -ec 'LC_ALL=C sort -u targets.txt > plan.txt')
echo "execution $job" >&2
sandboxctl execution wait "$job" >&2
sandboxctl artifact export "$sandbox" plan.txt --download "$3" >&2
