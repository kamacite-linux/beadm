#!/bin/bash
# Destroy boot environments and snapshots.
. "$(dirname "$0")/lib.sh"
zfs create -o mountpoint=none "$ROOT"

# Remove everything between scenarios.
reset() {
        zfs destroy -R "$ROOT"
        zfs create -o mountpoint=none "$ROOT"
}

create_empty a b
beadm destroy a
assert_eq "$(datasets)" b
assert_refused "'missing' not found" beadm destroy missing
reset

# Anything that is going to be booted is protected.
create_empty a b c
beadm activate a
assert_refused "Cannot destroy active boot environment 'a'" beadm destroy a
assert_refused "Cannot destroy active boot environment 'a'" beadm destroy -fs a
beadm activate -t b
assert_refused "Cannot destroy active boot environment 'a'" beadm destroy a
assert_refused "Cannot destroy active boot environment 'b'" beadm destroy b
beadm destroy c
beadm activate -T
zpool set bootfs= "$POOL"
reset

# Mounted boot environments need -f. They should stay mounted if they can't be
# destroyed for another reason.
create_empty a
beadm mount a "$WORK/mnt"
assert_refused "currently mounted at '$WORK/mnt'" beadm destroy a
zfs snapshot "$ROOT/a@one"
assert_refused "has snapshots" beadm destroy -f a
zfs create -o canmount=off "$ROOT/a/child"
assert_refused "has child datasets" beadm destroy -fs a
zfs destroy "$ROOT/a/child"
beadm destroy -fs a
assert_eq "$(datasets)" ""
(! mountpoint -q "$WORK/mnt")

# A clone takes ownership of the snapshots it needs, and any older ones.
create_empty a
write_file a original
zfs snapshot "$ROOT/a@1"
zfs snapshot "$ROOT/a@2"
beadm create -e a@2 b
zfs snapshot "$ROOT/a@3"
zfs snapshot "$ROOT/b@own"
assert_refused "has snapshots" beadm destroy a
beadm destroy -s a
assert_eq "$(datasets)" "b b@1 b@2 b@own"
assert_eq "$(prop origin "$ROOT/b")" -
assert_eq "$(read_file b)" original
reset

# With clones of several snapshots, it should be a clone of the newest.
create_empty a
write_file a original
zfs snapshot "$ROOT/a@1"
zfs snapshot "$ROOT/a@2"
zfs snapshot "$ROOT/a@3"
beadm create -e a@1 b
beadm create -e a@2 c
beadm destroy -s a
assert_eq "$(datasets)" "b c c@1 c@2"
assert_eq "$(prop origin "$ROOT/b")" "$ROOT/c@1"
assert_eq "$(prop origin "$ROOT/c")" -
assert_eq "$(read_file b)" original
assert_eq "$(read_file c)" original
reset

# With several clones of the same snapshot, it should be the oldest.
create_empty a
zfs snapshot "$ROOT/a@1"
beadm create -e a@1 z
beadm create -e a@1 b
beadm destroy -s a
assert_eq "$(datasets)" "b z z@1"
assert_eq "$(prop origin "$ROOT/b")" "$ROOT/z@1"
reset

# A boot environment that is itself a clone.
create_empty a
zfs snapshot "$ROOT/a@1"
beadm create -e a@1 b
zfs snapshot "$ROOT/b@2"
beadm create -e b@2 c
beadm destroy -s b
assert_eq "$(datasets)" "a a@1 c c@2"
assert_eq "$(prop origin "$ROOT/c")" "$ROOT/a@1"
reset

# Clones outside of the root only get the snapshots that no boot environment
# needs.
create_empty a
zfs snapshot "$ROOT/a@1"
zfs snapshot "$ROOT/a@2"
beadm create -e a@1 b
zfs clone -o mountpoint=none "$ROOT/a@2" "$POOL/outside"
beadm destroy -s a
assert_eq "$(datasets)" "b b@1"
assert_eq "$(prop origin "$POOL/outside")" "$ROOT/b@1"
zfs list "$POOL/outside@2"
zfs destroy -r "$POOL/outside"
reset

# Promotion isn't possible if both have a snapshot with the same name.
create_empty a
zfs snapshot "$ROOT/a@same"
zfs snapshot "$ROOT/a@2"
beadm create -e a@2 b
zfs snapshot "$ROOT/b@same"
assert_refused "'a@same' cannot be moved to a clone because 'b@same' already exists" \
        beadm destroy -s a
reset

# Snapshots with holds can't be destroyed, but they can move to a clone.
create_empty a
zfs snapshot "$ROOT/a@1"
zfs snapshot "$ROOT/a@2"
zfs hold keep "$ROOT/a@2"
assert_refused "'a@2' is held" beadm destroy -s a
beadm create -e a@2 b
beadm destroy -s a
assert_eq "$(datasets)" "b b@1 b@2"
assert_eq "$(prop userrefs "$ROOT/b@2")" 1
zfs release keep "$ROOT/b@2"
reset

# Individual snapshots.
create_empty a
zfs snapshot "$ROOT/a@1"
zfs snapshot "$ROOT/a@2"
zfs snapshot "$ROOT/a@3"
beadm create -e a@2 b
beadm create -e a@2 c
zfs hold keep "$ROOT/a@3"
assert_refused "'a@2' cannot be destroyed because it has clones: b, c" beadm destroy a@2
assert_refused "'a@2' cannot be destroyed because it has clones: b, c" beadm destroy -s a@2
assert_refused "'a@3' is held" beadm destroy a@3
assert_refused "does not exist" beadm destroy a@missing
beadm destroy a@1
assert_eq "$(datasets)" "a a@2 a@3 b c"
zfs release keep "$ROOT/a@3"
