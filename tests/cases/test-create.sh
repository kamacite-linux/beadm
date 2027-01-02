#!/bin/bash
# Create boot environments.
. "$(dirname "$0")/lib.sh"
zfs create -o mountpoint=none "$ROOT"

# Empty boot environments.
beadm create --empty -d "The first" first
assert_eq "$(prop type "$ROOT/first")" filesystem
assert_eq "$(prop canmount "$ROOT/first")" noauto
assert_eq "$(prop mountpoint "$ROOT/first")" /
assert_eq "$(prop mounted "$ROOT/first")" no
assert_eq "$(prop $DESCRIPTION "$ROOT/first")" "The first"

echo 'PRETTY_NAME="Test OS 1.0"' >"$WORK/os-release"
beadm create --empty --use-os-release "$WORK/os-release" described
assert_eq "$(prop $DESCRIPTION "$ROOT/described")" "Test OS 1.0"
beadm destroy described

# From another boot environment, via a new snapshot.
write_file first original
beadm create -e first -d "The second" second
origin=$(prop origin "$ROOT/second")
[[ "$origin" == "$ROOT/first@"* ]]
assert_eq "$(prop $DESCRIPTION "$origin")" "The second"
assert_eq "$(prop canmount "$ROOT/second")" noauto
assert_eq "$(prop mountpoint "$ROOT/second")" /
assert_eq "$(prop mounted "$ROOT/second")" no
assert_eq "$(prop $DESCRIPTION "$ROOT/second")" "The second"
assert_eq "$(read_file second)" original

# From an existing snapshot, which should be used directly.
zfs snapshot "$ROOT/first@existing"
write_file first changed
beadm create -e first@existing third
assert_eq "$(prop origin "$ROOT/third")" "$ROOT/first@existing"
assert_eq "$(read_file third)" original
assert_eq "$(zfs list -H -o name -t snapshot -r "$ROOT" | grep -c '')" 2

# Setting properties.
beadm create -e first@existing -o compression=zstd -o test:prop=value=1 props
assert_eq "$(prop compression "$ROOT/props")" zstd
assert_eq "$(prop test:prop "$ROOT/props")" value=1
beadm create --empty -o compression=lz4 props-empty
assert_eq "$(prop compression "$ROOT/props-empty")" lz4

# Failures shouldn't leave anything behind, including a snapshot. Wait first,
# because generated snapshot names are only unique to the second.
sleep 1
assert_refused "'second' already exists" beadm create -e first second
assert_refused "'second' already exists" beadm create -e first@existing second
assert_refused "'second' already exists" beadm create --empty second
assert_refused "'missing' not found" beadm create -e missing new
assert_refused "'first@missing' not found" beadm create -e first@missing new
assert_refused "Invalid property 'canmount=on'" beadm create -e first -o canmount=on new
assert_refused "Invalid property 'mountpoint=/mnt'" \
        beadm create --empty -o mountpoint=/mnt new
assert_refused "compression" beadm create -e first -o compression=bogus new
assert_refused "Invalid" beadm create -e first -o malformed new
assert_refused "Invalid boot environment name" beadm create -e first "bad name"
assert_refused "Invalid boot environment name" beadm create -e first "nested/name"

# There is no active boot environment to use by default.
assert_refused "not a ZFS boot environment" beadm create new
assert_refused "not a ZFS boot environment" command beadm --client=libzfs create -e first new
