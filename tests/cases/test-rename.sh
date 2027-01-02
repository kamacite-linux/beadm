#!/bin/bash
# Rename boot environments.
. "$(dirname "$0")/lib.sh"
zfs create -o mountpoint=none "$ROOT"
create_empty default other
beadm snapshot default@one
beadm activate default
guid=$(prop guid "$ROOT/default")

beadm rename default renamed
assert_eq "$(datasets)" "other renamed renamed@one"
assert_eq "$(prop guid "$ROOT/renamed")" "$guid"
assert_eq "$(pool_prop bootfs)" "$ROOT/renamed"

assert_refused "'other' already exists" beadm rename renamed other
assert_refused "'missing' not found" beadm rename missing new
assert_refused "Invalid boot environment name" beadm rename renamed "bad name"

# A mounted boot environment should stay where it is. In particular, it must not
# be mounted over the root filesystem.
mkdir "$WORK/be"
beadm mount renamed "$WORK/be"
root_before=$(findmnt -n -o SOURCE,OPTIONS /)
beadm rename renamed moved
assert_eq "$(findmnt -n -o TARGET -t zfs)" "$WORK/be"
assert_eq "$(findmnt -n -o SOURCE "$WORK/be")" "$ROOT/moved"
assert_eq "$(findmnt -n -o SOURCE,OPTIONS /)" "$root_before"
touch "$WORK/be/file"
