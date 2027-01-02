#!/bin/bash
# Take snapshots using the APK hook.
. "$(dirname "$0")/lib.sh"
zfs create -o mountpoint=none "$ROOT"
create_empty default
use_active default

mkdir -p "$WORK/package/usr/share/beadm-test-package"
apk mkpkg --files "$WORK/package" --output "$ACTIVE/root/test.apk" \
        --info name:beadm-test-package --info version:1.0-r0 \
        --info "description:A package for testing the APK hook"

active_apk() {
        chroot "$ACTIVE" apk --no-interactive --no-network "$@"
}

active_apk add --allow-untrusted /root/test.apk
snapshot=$(zfs list -H -o name -t snapshot -r "$ROOT")
[[ "$snapshot" == "$ROOT/default@"* ]]
assert_eq "$(prop $DESCRIPTION "$snapshot")" "before apk commit"
zfs destroy "$snapshot"

active_apk del beadm-test-package

# Failing to take a snapshot doesn't prevent changes. Without the chroot, there
# is no active boot environment.
cp "$ACTIVE/root/test.apk" "$WORK"
stop_daemon
umount -R "$ACTIVE"
before=$(state)
output=$(apk --no-interactive --no-network add --allow-untrusted "$WORK/test.apk" 2>&1)
[[ "$output" == *"Failed to create snapshot"* ]]
apk info --installed beadm-test-package
assert_eq "$(state)" "$before"
apk --no-interactive --no-network del beadm-test-package
