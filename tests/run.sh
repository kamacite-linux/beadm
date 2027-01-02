#!/bin/bash
# Build the test image, boot it in a throwaway VM, and run the integration tests
# there. Nothing in this script should use ZFS on the host.
#
# Usage: run.sh [target]
#
# Each target is a profile in mkosi.profiles/.
set -eu -o pipefail

# Without root, neither the build nor the VM can affect the host's ZFS pools.
if [ "$(id -u)" -eq 0 ]; then
        echo "The integration tests must not be run as root." >&2
        exit 1
fi

cd "$(dirname "$0")"
target=${1:-noble}

if [ ! -e "mkosi.profiles/$target" ] && [ ! -e "mkosi.profiles/$target.conf" ]; then
        echo "Unknown target: '$target'." >&2
        exit 1
fi

mkosi --profile="$target" --force build

# Logging in mounts /run/user/0, which can prevent tests from cleaning up if it
# happens while they are running. Mask getty.target to avoid this. Targets
# without systemd ignore its options and look for beadm.run-tests instead.
#
# QEMU overwrites existing output if stdout is a regular file, so use a pipe.
status=0
timeout --foreground "${TIMEOUT:-300}" mkosi \
        --profile="$target" \
        --console=read-only \
        --kernel-command-line-extra="beadm.run-tests" \
        --kernel-command-line-extra="systemd.wants=beadm-integration-tests.service" \
        --kernel-command-line-extra="systemd.mask=getty.target" \
        vm | cat || status=$?

# The VM only exits with this status if every test passes.
case $status in
123) echo "Integration tests passed." ;;
124) echo "Integration tests timed out." >&2; exit 1 ;;
*) echo "Integration tests failed (status $status)." >&2; exit 1 ;;
esac
