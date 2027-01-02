#!/bin/bash
# List boot environments and snapshots.
. "$(dirname "$0")/lib.sh"
zfs create -o mountpoint=none "$ROOT"

names() {
        beadm list -H "$@" | cut -f 1 | xargs
}

assert_eq "$(beadm list -H)" ""
assert_refused "dataset does not exist" command beadm --client=libzfs -r "$POOL/missing" list

beadm create --empty -d "The first" beta
beadm create --empty alpha
zfs snapshot "$ROOT/beta@one"
zfs snapshot -o "$DESCRIPTION=A snapshot" "$ROOT/beta@two"

# Every field should match what ZFS reports.
mkdir "$WORK/beta"
beadm mount beta "$WORK/beta"
head -c 4M /dev/urandom >"$WORK/beta/data"
zpool sync "$POOL"
assert_eq "$(beadm list -H beta)" "$(printf '%s\t%s\t%s\t%s\t%s\t%s' \
        beta "" "$WORK/beta" "$(prop used "$ROOT/beta")" \
        "$(prop creation "$ROOT/beta")" "The first")"
assert_eq "$(beadm list -H -s -k name beta | cut -f 1,6)" \
        $'beta\tThe first\nbeta@one\t\nbeta@two\tA snapshot'
output=$(beadm list)
grep -q '^NAME  *ACTIVE  *MOUNTPOINT  *SPACE  *CREATED  *DESCRIPTION$' <<<"$output"

# Sorting and filtering.
assert_eq "$(names -k name)" "alpha beta"
assert_eq "$(names -K name)" "beta alpha"
assert_eq "$(names -k space)" "alpha beta"
assert_eq "$(names -K space)" "beta alpha"
assert_eq "$(names alpha)" alpha
assert_eq "$(names missing)" ""

# Only the direct children of the root are boot environments.
zfs create -o canmount=off "$ROOT/beta/child"
zfs snapshot "$ROOT@snapshot"
zfs create -o mountpoint=none "$POOL/OTHER"
zfs create -o canmount=noauto "$POOL/OTHER/gamma"
assert_eq "$(names -k name)" "alpha beta"
assert_eq "$(command beadm --client=libzfs -r "$POOL/OTHER" list -H | cut -f 1)" gamma

# Inherited descriptions don't describe the boot environment itself.
zfs set "$DESCRIPTION=Inherited" "$ROOT"
assert_eq "$(beadm list -H alpha | cut -f 6)" ""
