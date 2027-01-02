# Integration tests

These tests run `beadm` against a real copy of ZFS. To protect the host's own
pools, they only ever run inside a disposable virtual machine.

[mkosi](https://github.com/systemd/mkosi) builds an image that includes ZFS and
`beadm`, and QEMU boots it entirely from memory. Neither needs root, and
the tests refuse to run outside of the VM.

Containers are not safe for this, because they share the host's kernel and
therefore its ZFS pools. The image uses the `cpio` format partly because mkosi
can't run it as a container, so `mkosi boot` and `mkosi shell` will fail.

## Requirements

- A recent version of mkosi.
- Access to `/dev/kvm` and `/dev/vhost-vsock`, usually through the `kvm` group.
- Unprivileged user namespaces, and a range for your user in `/etc/subuid` and
  `/etc/subgid`.
- `apt`, plus the Debian and Ubuntu archive keyrings.

mkosi downloads everything else, including QEMU.

## Running the tests

```sh
./tests/run.sh
```

This uses Ubuntu 24.04 by default. Pass the name of another target to test a
different version of ZFS:

| Target     | Distribution | ZFS |
|------------|--------------|-----|
| `noble`    | Ubuntu 24.04 | 2.2 |
| `resolute` | Ubuntu 26.04 | 2.4 |

Or, to test all of these with Meson:

```sh
meson setup build
meson test -C build --suite integration --verbose
```

Meson skips these tests unless you ask for that suite.

The first run downloads packages and builds the image, which takes a while.
Later runs reuse most of that work.

## Targets

`mkosi.conf` has the settings that every target shares. Each target is a mkosi
profile in `mkosi.profiles/`, which can add its own settings, scripts, and files.
Ubuntu releases also share the contents of `ubuntu/`.

## Writing tests

Each `cases/test-*.sh` script is a separate test that runs on every target. Tests
for something only one distribution has, such as its package manager, are in
`mkosi.extra/usr/lib/beadm-tests/` for that target instead.

They all source `lib.sh`, which creates an empty pool (`$POOL`), destroys it
afterwards, and has helpers for common tasks:

- `beadm` uses libzfs directly, with an explicit root (`$ROOT`).
- `use_active` mounts a boot environment in a way that makes it look like the
  root filesystem to anything in a chroot there, such as `active_beadm`. Services
  also use it.
- `assert_refused` checks that a command fails with the right error, and that it
  doesn't change anything.
- `run_service` runs a service and waits for it to finish.

Where possible, check results using `zfs` and `zpool` rather than `beadm`
itself. Output is only shown for tests that fail.

To debug a test, boot the VM without running anything and start the test from
the console:

```sh
mkosi --directory tests --profile noble vm
/usr/lib/beadm-tests/test-destroy.sh
```
