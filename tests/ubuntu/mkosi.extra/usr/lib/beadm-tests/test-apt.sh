#!/bin/bash
# Take snapshots using the APT hook.
. "$(dirname "$0")/lib.sh"
zfs create -o mountpoint=none "$ROOT"
create_empty default
use_active default

mkdir -p "$WORK/package/DEBIAN"
cat >"$WORK/package/DEBIAN/control" <<END
Package: beadm-test-package
Version: 1.0
Architecture: all
Maintainer: Nobody <nobody@example.com>
Description: A package for testing the APT hook
END
dpkg-deb --build "$WORK/package" "$ACTIVE/root/test.deb"

apt_install() {
        chroot "$ACTIVE" apt install -y --reinstall /root/test.deb 2>&1
}

output=$(apt_install)
[[ "$output" == *"Backing up system prior to changes... done."* ]]
[[ "$output" == *"Boot into your system prior to these changes"* ]]
snapshot=$(zfs list -H -o name -t snapshot -r "$ROOT")
[[ "$snapshot" == "$ROOT/default@"* ]]
[[ "$(prop $DESCRIPTION "$snapshot")" == "before apt install"* ]]
zfs destroy "$snapshot"

# Boot environments can opt out.
zfs set ca.kamacite:auto-snapshot=false "$ROOT/default"
# The service may not notice this change right away, so start it again.
stop_daemon
apt_install
assert_eq "$(datasets)" default

chroot "$ACTIVE" dpkg --purge beadm-test-package
