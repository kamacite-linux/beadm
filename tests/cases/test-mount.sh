#!/bin/bash
# Mount and unmount boot environments.
. "$(dirname "$0")/lib.sh"
zfs create -o mountpoint=none "$ROOT"
create_empty default
mkdir "$WORK/be" "$WORK/other"

# Temporary mountpoints.
mountpoint=$(beadm mount default)
[[ "$mountpoint" =~ ^/run/be/[a-z0-9]{2}$ ]]
assert_eq "$(findmnt -n -o SOURCE "$mountpoint")" "$ROOT/default"
echo writable >"$mountpoint/file"
assert_eq "$(beadm mount default)" "$mountpoint"
beadm unmount default
[ ! -e "$mountpoint" ]

# Explicit mountpoints.
assert_eq "$(beadm mount default "$WORK/be")" ""
assert_eq "$(cat "$WORK/be/file")" writable
assert_eq "$(beadm list -H default | cut -f 3)" "$WORK/be"
beadm mount default "$WORK/be"
assert_eq "$(findmnt -n -o TARGET -S "$ROOT/default")" "$WORK/be"
assert_refused "currently mounted at '$WORK/be'" beadm mount default "$WORK/other"
assert_refused "already mounted read-write at '$WORK/be'" beadm mount -s ro default

# Unmounting fails if it is in use.
exec 4<"$WORK/be/file"
assert_refused "busy" beadm unmount default
exec 4<&-
beadm umount default
[ -d "$WORK/be" ]
assert_eq "$(prop mounted "$ROOT/default")" no
beadm unmount default

# Read-only mounts.
beadm mount -s ro default "$WORK/be"
findmnt -n -o OPTIONS "$WORK/be" | grep -qw ro
(! touch "$WORK/be/file")
beadm mount -s ro default "$WORK/be"
beadm unmount -f default

# This doesn't affect how it will be mounted at boot.
assert_eq "$(prop mountpoint "$ROOT/default")" /
assert_eq "$(prop canmount "$ROOT/default")" noauto

assert_refused "'missing' not found" beadm mount missing
assert_refused "'missing' not found" beadm unmount missing

# Reading the host ID requires mounting it first.
assert_refused "must be mounted" beadm hostid default
beadm mount default "$WORK/be"
assert_refused "No host ID found" beadm hostid default
mkdir "$WORK/be/etc"
zgenhostid -o "$WORK/be/etc/hostid" 0x00bab10c
assert_eq "$(beadm hostid default)" 0x00bab10c
