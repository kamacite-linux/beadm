# Common setup for integration tests, which should source this file first. It
# gives each test a new pool, $POOL, that is destroyed when the test exits.

# These tests create and destroy pools, so refuse to run on a real system. That
# includes containers, which share the pools of their host.
if [ ! -e /etc/beadm-integration-tests ] ||
        ! grep -qw beadm.test-vm /proc/cmdline; then
        echo "Integration tests must only be run in the test VM." >&2
        exit 1
fi

set -eu -o pipefail

# Trace commands, but keep the trace out of any output that tests capture.
exec 3>&2
BASH_XTRACEFD=3
set -x

POOL=beadmtest
ROOT=$POOL/ROOT
POOL_FILE=/run/$POOL.img

DESCRIPTION=ca.kamacite:description
PREVIOUS_BOOTFS=ca.kamacite:previous-bootfs

# Setup and cleanup ------------------------------------------------------------

cleanup() {
        set +e
        if zpool list "$POOL" >/dev/null 2>&1; then
                zpool destroy -f "$POOL"
        fi
        if zpool list "$POOL" >/dev/null 2>&1; then
                echo "Failed to clean up $POOL." >&2
                exit 1
        fi
        rm -rf "$POOL_FILE" "$WORK"
}

# Create empty boot environments.
create_empty() {
        local name
        for name in "$@"; do
                beadm create --empty "$name"
        done
}

# Running beadm ----------------------------------------------------------------

# Run beadm using libzfs and an explicit root.
beadm() {
        command beadm --client=libzfs -r "$ROOT" "$@"
}

# Inspecting and changing ZFS --------------------------------------------------

# Get the value of a dataset property.
prop() {
        zfs get -H -p -o value "$1" "$2"
}

# Get the value of a pool property.
pool_prop() {
        zpool get -H -o value "$1" "$POOL"
}

# List datasets, snapshots, and bookmarks under the root by their short names.
datasets() {
        zfs list -H -o name -t all -r "$ROOT" | sed -n "s|^$ROOT/||p" | sort | xargs
}

# Describe everything in the pool that beadm might change.
state() {
        zfs list -H -p -t all -r "$POOL" -s name \
                -o "name,guid,origin,mounted,canmount,mountpoint,userrefs,$DESCRIPTION"
        zpool get -H -o property,value "bootfs,$PREVIOUS_BOOTFS" "$POOL"
}

# Replace the contents of /file in a boot environment that isn't mounted.
write_file() {
        mount -t zfs -o zfsutil "$ROOT/$1" "$WORK/mnt"
        echo "$2" >"$WORK/mnt/file"
        umount "$WORK/mnt"
}

# Get the contents of /file in a boot environment that isn't mounted.
read_file() {
        mount -t zfs -o zfsutil,ro "$ROOT/$1" "$WORK/mnt"
        cat "$WORK/mnt/file"
        umount "$WORK/mnt"
}

# Assertions -------------------------------------------------------------------

fail() {
        echo "$*" >&2
        exit 1
}

assert_eq() {
        [ "$1" = "$2" ] || fail "expected '$2', got '$1'"
}

# Check that a command fails with an error containing the given text, and that
# it does so without changing anything.
assert_refused() {
        local expected=$1 before output
        shift
        before=$(state)
        if output=$("$@" 2>&1); then
                fail "expected an error from: $*"
        fi
        [[ "$output" == *"$expected"* ]] || fail "expected '$expected', got '$output'"
        assert_eq "$(state)" "$before"
}

WORK=$(mktemp -d)
mkdir "$WORK/mnt"
trap cleanup EXIT
truncate -s 256M "$POOL_FILE"
zpool create -m none "$POOL" "$POOL_FILE"
