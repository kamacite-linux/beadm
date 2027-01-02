#!/bin/bash
# Use the D-Bus service, via the system bus.
. "$(dirname "$0")/lib.sh"
zfs create -o mountpoint=none "$ROOT"
create_empty default
beadm activate default
use_active default

SERVICE=ca.kamacite.BootEnvironments1
MANAGER_PATH=/ca/kamacite/BootEnvironments
MANAGER_IFACE=ca.kamacite.BootEnvironmentManager
BE_IFACE=ca.kamacite.BootEnvironment

dbus_beadm() {
        command beadm --client=dbus "$@"
}

# The object path of a boot environment.
be_path() {
        printf '%s/%016x' "$MANAGER_PATH" "$(prop guid "$ROOT/$1")"
}

# Call a method on an object, and print the reply with its types.
call() {
        dbus-send --system --print-reply=literal --dest="$SERVICE" "$@" | xargs
}

get_property() {
        call "$1" org.freedesktop.DBus.Properties.Get "string:$2" "string:$3"
}

be_property() {
        get_property "$(be_path "$1")" "$BE_IFACE" "$2"
}

# Check that the service agrees with libzfs about the current state.
assert_in_sync() {
        # The reported space depends on when it was last refreshed.
        assert_eq "$(dbus_beadm list -H -s -k name | cut -f 1-3,5-)" \
                "$(active_beadm list -H -s -k name | cut -f 1-3,5-)"
}

# Using the service should start it.
assert_eq "$(dbus_beadm list -H | cut -f 1-3)" $'default\tNR\t/'
assert_eq "$(get_property "$MANAGER_PATH" "$MANAGER_IFACE" ActiveRoot)" "variant $ROOT"

# Each operation should affect ZFS and then update the service.
dbus_beadm create -d "From the active one" new
[[ "$(prop origin "$ROOT/new")" == "$ROOT/default@"* ]]
assert_eq "$(prop $DESCRIPTION "$ROOT/new")" "From the active one"
assert_in_sync
dbus_beadm create --empty -o compression=lz4 empty
assert_eq "$(prop compression "$ROOT/empty")" lz4
assert_in_sync
dbus_beadm activate -t new
assert_eq "$(pool_prop bootfs)" "$ROOT/new"
assert_in_sync
dbus_beadm activate -T
assert_eq "$(pool_prop bootfs)" "$ROOT/default"
assert_in_sync
dbus_beadm rename new renamed
assert_in_sync
dbus_beadm describe renamed "A description"
assert_eq "$(prop $DESCRIPTION "$ROOT/renamed")" "A description"
assert_in_sync
mountpoint=$(dbus_beadm mount -s ro renamed)
[[ "$mountpoint" == /run/be/* ]]
assert_in_sync
(! touch "$ACTIVE$mountpoint/file")
dbus_beadm unmount renamed
assert_eq "$(prop mounted "$ROOT/renamed")" no
assert_in_sync
dbus_beadm snapshot -d "A snapshot" renamed@1
dbus_beadm snapshot renamed@2
assert_in_sync
dbus_beadm rollback -s renamed@1
assert_eq "$(zfs list -H -o name -t snapshot "$ROOT/renamed")" "$ROOT/renamed@1"
dbus_beadm destroy renamed@1
dbus_beadm destroy renamed
dbus_beadm destroy empty
assert_eq "$(zfs list -H -o name -d 1 "$ROOT" | xargs)" "$ROOT $ROOT/default"
assert_in_sync

# Errors are passed on.
assert_refused "Cannot destroy active boot environment 'default'" dbus_beadm destroy default
assert_refused "'missing' not found" dbus_beadm rename missing new

# Individual boot environments are also objects.
assert_eq "$(be_property default Name)" "variant default"
call "$(be_path default)" org.freedesktop.DBus.Properties.Set \
        "string:$BE_IFACE" string:AutoSnapshot variant:boolean:false
assert_eq "$(prop ca.kamacite:auto-snapshot "$ROOT/default")" false
assert_eq "$(be_property default AutoSnapshot)" "variant boolean false"

# Changes made by something else are noticed on a refresh.
zfs create -o canmount=noauto -o mountpoint=/ "$ROOT/external"
call "$MANAGER_PATH" "$MANAGER_IFACE.Refresh"
assert_eq "$(be_property external Name)" "variant external"
assert_in_sync

# Other users can look, but not make changes.
as_nobody() {
        runuser -u nobody -- beadm --client=dbus "$@"
}
assert_eq "$(as_nobody list -H -k name | cut -f 1 | xargs)" "default external"
assert_refused "Access denied" as_nobody create new
assert_refused "Access denied" as_nobody activate external
assert_refused "Access denied" as_nobody destroy external
assert_refused "Access denied" as_nobody mount external
assert_refused "Access denied" as_nobody rename external new
assert_refused "Access denied" as_nobody snapshot external

# Unless Polkit allows it.
runuser -u beadm-admin -- beadm --client=dbus create allowed
assert_in_sync
