#!/bin/bash
# Activate boot environments, including temporarily.
. "$(dirname "$0")/lib.sh"
zfs create -o mountpoint=none "$ROOT"
create_empty a b c

# List boot environments with activation flags.
flags() {
        beadm list -H -k name | awk -F '\t' '$2 { print $1 ":" $2 }' | xargs
}

assert_previous() {
        # Properties can't be removed entirely, so "cleared" means empty.
        assert_eq "$(pool_prop $PREVIOUS_BOOTFS | sed 's/^-$//')" "$1"
}

assert_eq "$(flags)" ""
# There is nothing to go back to afterwards.
assert_refused "not a ZFS boot environment" beadm activate -t a

beadm activate a
assert_eq "$(pool_prop bootfs)" "$ROOT/a"
assert_eq "$(flags)" a:R
assert_refused "'missing' not found" beadm activate missing
assert_refused "'missing' not found" beadm activate -t missing

# Temporary activations remember the original, even if there are several.
beadm activate -t b
assert_eq "$(pool_prop bootfs)" "$ROOT/b"
assert_previous "$ROOT/a"
assert_eq "$(flags)" "a:R b:T"
beadm activate -t c
assert_eq "$(pool_prop bootfs)" "$ROOT/c"
assert_previous "$ROOT/a"
beadm activate -T
assert_eq "$(pool_prop bootfs)" "$ROOT/a"
assert_previous ""
assert_eq "$(flags)" a:R

# It is fine if there is nothing to remove.
beadm activate -T
assert_eq "$(pool_prop bootfs)" "$ROOT/a"

# Permanent activations replace temporary ones.
beadm activate -t b
beadm activate c
assert_eq "$(flags)" c:R
beadm activate -T
assert_eq "$(pool_prop bootfs)" "$ROOT/c"

# Renames in between are handled, even if they aren't done by beadm.
beadm activate -t b
beadm rename c c2
assert_previous "$ROOT/c2"
beadm rename b b2
assert_eq "$(flags)" "b2:T c2:R"
zfs rename -u "$ROOT/c2" "$ROOT/c3"
assert_eq "$(flags)" "b2:T c3:R"
assert_refused "Cannot destroy active" beadm destroy c3
beadm activate -T
assert_eq "$(pool_prop bootfs)" "$ROOT/c3"

# Older versions of beadm only save the name.
zpool set "$PREVIOUS_BOOTFS=$ROOT/a" "$POOL"
assert_eq "$(flags)" "a:R c3:T"
beadm activate -T
assert_eq "$(pool_prop bootfs)" "$ROOT/a"

# Activating as part of creation.
beadm snapshot a@one
beadm create -t -e a@one temporary
assert_eq "$(flags)" "a:R temporary:T"
beadm create -a -e a@one permanent
assert_eq "$(flags)" permanent:R
