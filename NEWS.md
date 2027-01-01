# beadm (development version)

* `beadm destroy` now refuses to destroy a snapshot that backs another boot
  environment. This better matches the behaviour of `beadm` on illumos and
  FreeBSD's `bectl`.

* `beadm destroy -f` no longer unmounts a boot environment before deciding if it
  can actually be destroyed.

* `beadm destroy -s` now checks for clones and holds before destroying any
  snapshots, making partial failures much less likely.

* `beadm destroy -s` is now more careful, handling boot environments created
  from more than one of the snapshots, or in succession from one another. It now
  prefers to promote other boot environments over unrelated clones, too, like
  `beadm` on illumos.

* `beadm rollback` now refuses to roll back past newer snapshots unless a new
  `-s` flag is passed. This departs from `beadm` on illumos but now mirrors the
  semantics of `zfs rollback`, instead, erring on the side of safety.

* `beadm rollback` now accepts a `name@snapshot` target, matching the form used
  by the `beadm snapshot`, `beadm destroy`, and `beadm describe` subcommands.

* `beadm list` no longer shows outdated sizes when using the D-Bus service.

* The APT hook now works when `beadm` is built without D-Bus support.

* `beadm list` no longer shows snapshots of the boot environment root as boot
  environments.

* `beadm create` no longer leaves a snapshot behind when it fails.

* Renaming the default boot environment no longer makes a temporary activation
  permanent.

* `beadm list` now correctly shows "-" for missing descriptions and mountpoints
  when using the D-Bus client.

* D-Bus error messages are no longer printed twice.

* Various improvements or clarifications in the man page and `--help` output.

* Unmounting the active boot environment now fails, as documented, rather than
  making it read-only.

* `beadm activate -T` and repeated `beadm activate -t` invocations now work
  correctly on OpenZFS 2.2.

# beadm v0.2.3

* The APT hook now respects a `ca.kamacite:auto-snapshot=false` property. This
  allows boot environments to opt out of automatic snapshots.

* `beadm rename` no longer unmounts and remounts mounted boot environments.

* `beadm mount -s ro` now mounts boot environments read-only. Previously the
  mode was ignored, and they were mounted read-write. Requesting a read-only
  mount of a boot environment that is already mounted read-write is now an
  error.

* `beadm create --empty` and `beadm activate -T` no longer fail when using the
  D-Bus service.

* Creating boot environments in another root with `beadm -r` now works when using
  the D-Bus service. Previously `--empty` would use the default root instead.

* The systemd service that ends temporary activations is now always enabled.
  Previously `beadm activate -t` was permanent unless you enabled it yourself.

* The `Mount` and `Unmount` D-Bus methods now require authorization, like all
  other operations that make changes. Previously any local user could mount or
  unmount any dataset at any path, potentially threatening the running system.

# beadm v0.2.2

* Mounting an already-mounted boot environment is now a no-op.

* `beadm umount` is now an alias for `beadm unmount`, matching the convention on
  the original Solaris (#4, @jmcp).

* The `-o property=value` flag to `beadm create` now actually works.

* `beadm rollback` now works as expected.

* `beadm list` no longer shows DESCRIPTION entires inherited from parent
  datasets on either boot environments or snapshots.

# beadm v0.2.1

* D-Bus errors are now more informative.

* `beadm daemon` will no longer emit changed signals for the Space property on
  boot environment objects, which were causing unnecessary message traffic.

* Methods called on individual boot environment objects (as opposed to the
  manager) will now flush the cache, emitting signals for any changed properties
  immediately and yielding correct `beadm list` output.

# beadm v0.2.0

* When compiled with D-Bus support, all non-`daemon` subcommands now attempt to
  communicate over D-Bus before falling back to `libzfs`. Pass `--client=libzfs`
  to override this behaviour.

* `beadm list` now works correctly if the D-Bus service has to be activated.

* `beadm daemon` now shuts down automatically after five minutes of inactivity.

* `beadm mount` will now create mountpoints in `/run/be` rather than `/tmp` when
  no mountpoint is supplied by the user.

* Most D-Bus methods now take a `beroot` parameter, matching the behaviour of
  `beadm` itself.

# beadm v0.1.0

`beadm` is a tool for managing ZFS boot environments on Linux. It is largely
compatible with `beadm` from illumos and `bectl` from FreeBSD, but can operate
over D-Bus and outsource authorisation to Polkit. `beadm` is made available
under the terms of the Mozilla Public License, version 2.0.

## Features

* `beadm` implements the traditional `activate`, `create`, `snapshot`,
  `destroy`, `list`, `mount`, `unmount`, `rename`, and `rollback` subcommands.

* A `beadm describe` subcommand sets a description for a boot environment or
  snapshot, which is then visible in `beadm list`.

* A `beadm daemon` subcommand starts the D-Bus service.

* A `beadm init` subcommand creates the ZFS dataset layout for boot
  environments.

* A `beadm(8)` man page.

* systemd and Dinit services.

* APT and APK hooks that take a snapshot prior to changes.
