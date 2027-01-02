#!/bin/bash
# Roll back boot environments to a snapshot.
. "$(dirname "$0")/lib.sh"
zfs create -o mountpoint=none "$ROOT"

# Create a boot environment with snapshots @1, @2, and @3, where the contents of
# its file match the name of the snapshot.
setup() {
        local i
        if zfs list "$ROOT/a" >/dev/null 2>&1; then
                zfs destroy -R "$ROOT/a"
        fi
        create_empty a
        for i in 1 2 3; do
                write_file a "$i"
                zfs snapshot "$ROOT/a@$i"
        done
        write_file a current
}

# The most recent snapshot.
setup
beadm rollback a@3
assert_eq "$(read_file a)" 3
assert_eq "$(datasets)" "a a@1 a@2 a@3"
write_file a current
beadm rollback a 3
assert_eq "$(read_file a)" 3

# Older snapshots, which requires destroying any newer ones.
assert_refused "without destroying newer snapshots: a@2, a@3" beadm rollback a@1
assert_eq "$(read_file a)" 3
beadm rollback -s a@1
assert_eq "$(read_file a)" 1
assert_eq "$(datasets)" "a a@1"

# Newer snapshots with clones are never destroyed.
setup
beadm create -e a@2 b
assert_refused "without destroying newer snapshots: a@2, a@3" beadm rollback a@1
assert_refused "'a@2' cannot be destroyed because it has clones: b" beadm rollback -s a@1
assert_eq "$(read_file a)" current

# Clones of the target itself don't matter.
beadm rollback -s a@2
assert_eq "$(read_file a)" 2
assert_eq "$(read_file b)" 2
assert_eq "$(datasets)" "a a@1 a@2 b"

# Newer snapshots with holds are never destroyed.
setup
zfs hold keep "$ROOT/a@2"
assert_refused "'a@2' is held" beadm rollback -s a@1
beadm rollback -s a@2
assert_eq "$(read_file a)" 2
zfs release keep "$ROOT/a@2"

# The same is true of bookmarks. Older ones don't matter.
setup
zfs bookmark "$ROOT/a@1" "$ROOT/a#old"
zfs bookmark "$ROOT/a@2" "$ROOT/a#new"
assert_refused "there are newer bookmarks: a#new" beadm rollback -s a@1
beadm rollback -s a@2
assert_eq "$(read_file a)" 2
assert_eq "$(datasets)" "a a#new a#old a@1 a@2"

# Mounted boot environments can be rolled back in place.
setup
beadm mount a "$WORK/mnt"
beadm rollback a@3
assert_eq "$(cat "$WORK/mnt/file")" 3
beadm unmount a

assert_refused "does not exist" beadm rollback a@missing
assert_refused "does not exist" beadm rollback missing@1
