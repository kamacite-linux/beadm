#!/bin/bash
# Create and describe snapshots.
. "$(dirname "$0")/lib.sh"
zfs create -o mountpoint=none "$ROOT"
create_empty default

# Generated names.
output=$(beadm snapshot -d "Generated" default)
[[ "$output" =~ ^Created\ \'(default@[0-9]{4}-[0-9-]+T[0-9:]+Z)\'\.$ ]]
snapshot=${BASH_REMATCH[1]}
assert_eq "$(datasets)" "default $snapshot"
assert_eq "$(prop $DESCRIPTION "$ROOT/$snapshot")" Generated

# Explicit names.
assert_eq "$(beadm snapshot default@named)" "Created 'default@named'."
assert_eq "$(prop $DESCRIPTION "$ROOT/default@named")" -

assert_refused "dataset already exists" beadm snapshot default@named
assert_refused "not found" beadm snapshot missing
assert_refused "not found" beadm snapshot missing@named
assert_refused "not a ZFS boot environment" beadm snapshot

# Descriptions.
beadm describe default "A description"
assert_eq "$(prop $DESCRIPTION "$ROOT/default")" "A description"
beadm describe default@named "A snapshot"
assert_eq "$(prop $DESCRIPTION "$ROOT/default@named")" "A snapshot"
beadm describe default "Something else"
assert_eq "$(prop $DESCRIPTION "$ROOT/default")" "Something else"
assert_eq "$(prop $DESCRIPTION "$ROOT/default@named")" "A snapshot"
assert_refused "'missing' not found" beadm describe missing "A description"
assert_refused "'default@missing' not found" beadm describe default@missing "A description"
