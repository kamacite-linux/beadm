#!/bin/bash
# Set up the dataset layout for boot environments.
. "$(dirname "$0")/lib.sh"

assert_init_refused() {
        assert_refused "$1" command beadm --client=libzfs init "$2"
}

command beadm --client=libzfs init "$POOL"
assert_eq "$(prop mountpoint "$ROOT")" none
assert_eq "$(prop mountpoint "$POOL/home")" /home

# Repeating it is harmless.
before=$(state)
command beadm --client=libzfs init "$POOL"
assert_eq "$(state)" "$before"

assert_init_refused "no such pool" missing

# Existing datasets that we can't use are left alone.
zfs set mountpoint=/elsewhere "$POOL/home"
assert_init_refused "Invalid property 'mountpoint=/elsewhere'" "$POOL"
zfs set mountpoint=/elsewhere canmount=off "$ROOT"
assert_init_refused "Invalid boot environment root: '$ROOT'" "$POOL"
