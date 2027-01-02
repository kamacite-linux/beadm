#!/bin/bash
# Use the active boot environment.
. "$(dirname "$0")/lib.sh"
zfs create -o mountpoint=none "$ROOT"
create_empty default other
beadm activate default
use_active default
echo original >"$ACTIVE/file"

# The root is detected automatically.
assert_eq "$(active_beadm list -H -k name | cut -f 1-3)" $'default\tNR\t/\nother\t\t'

# It is the default source for snapshots and new boot environments.
active_beadm snapshot -d "A snapshot"
snapshot=$(zfs list -H -o name -t snapshot "$ROOT/default")
assert_eq "$(prop $DESCRIPTION "$snapshot")" "A snapshot"
zfs destroy "$snapshot"
active_beadm create new
[[ "$(prop origin "$ROOT/new")" == "$ROOT/default@"* ]]
assert_eq "$(read_file new)" original

# It is protected even when it won't be used for the next boot.
active_beadm activate other
assert_eq "$(active_beadm list -H -k name | cut -f 1,2)" $'default\tN\nnew\t\nother\tR'
assert_refused "Cannot destroy active" active_beadm destroy default
assert_refused "Cannot destroy active" active_beadm destroy -fs default

# It can't be mounted elsewhere, or unmounted.
assert_refused "currently mounted at '/'" active_beadm mount default /mnt
assert_refused "Cannot unmount active" active_beadm unmount default
assert_refused "Cannot unmount active" active_beadm unmount -f default
touch "$ACTIVE/still-writable"

# It can be renamed while in use.
active_beadm rename default renamed
assert_eq "$(active_beadm list -H renamed | cut -f 1-3)" $'renamed\tN\t/'
touch "$ACTIVE/still-writable"

# The service for clearing temporary activations at boot.
active_beadm activate -t new
run_service beadm-clear-boot-once
assert_eq "$(pool_prop bootfs)" "$ROOT/other"

# Roots that don't have the expected layout are ignored.
zfs set canmount=on "$ROOT/renamed"
assert_refused "not a ZFS boot environment" active_beadm list
zfs set canmount=noauto "$ROOT/renamed"
active_beadm list
zfs set mountpoint=/elsewhere "$ROOT"
assert_refused "not a ZFS boot environment" active_beadm list
