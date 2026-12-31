beadm(8)

# NAME

beadm - Boot Environment Administration

# SYNOPSIS

*beadm* *activate* { _name_ | *-t* _name_ | *-T* } ++
*beadm* *create* [*-a* | *-t*] [*-d* _desc_] [*-o* _property=value_]
	\[*-e* _source_] _name_
*beadm* *create* [*-a* | *-t*] [*-d* _desc_] [*-o* _property=value_]
	\[*--use-os-release* _file_] *--empty* _name_
*beadm* *snapshot* [*-d* _desc_] [_name_ | _name@snapshot_] ++
*beadm* *destroy* [*-fs*] { _name_ | _name@snapshot_ } ++
*beadm* *list* [*-adsH*] [*-k* _property_ | *-K* _property_] [_name_] ++
*beadm* *mount* [*-s* _mode_] _name_ [_mountpoint_] ++
*beadm* *unmount* [*-f*] _name_ ++
*beadm* *umount* [*-f*] _name_ ++
*beadm* *rename* _name_ _new-name_ ++
*beadm* *describe* { _name_ | _name@snapshot_ } _desc_ ++
*beadm* *rollback* [*-s*] { _name_ _snapshot_ | _name@snapshot_ } ++
*beadm* *init* _pool_ ++
*beadm* *daemon*

# DESCRIPTION

*beadm* is a utility for managing ZFS boot environments. Boot environments
provide a way to swap between multiple Linux installations (or versions of the
same installation) on a single system.

*beadm* also facilitates safe system updates and easy rollback if problems occur.

# COMMANDS

*activate* { _name_ | *-t* _name_ | *-T* }

	Mark a boot environment as the default root filesystem. This takes effect on
	the next boot and does not change the running system.

	_name_
		The boot environment to activate.

	*-t* _name_
		Activate this boot environment only for the next boot.

	*-T*
		Remove any temporary activations instead.

*create* [*-a* | *-t*] [*-d* _desc_] [*-o* _property=value_]
	\[*-e* _source_ | *--empty*] [*--use-os-release* _file_] _name_

	Create a new boot environment by cloning a snapshot of an existing one. This
	takes a new snapshot unless *-e* specifies one.

	Only the boot environment's own dataset is cloned. Other datasets, such as a
	separate _/home_, are not included.

	*-a*
		Activate the new boot environment after creating it.

	*-t*
		Temporarily activate the new boot environment after creating it.

	*-d* _desc_
		Set a description for the new boot environment.

	*-e* _source_
		Create the new boot environment from this boot environment or snapshot (in
		the form _name_ or _name@snapshot_), rather than the active one.

	*-o* _property=value_
		Set additional ZFS properties for the new boot environment. May be specified
		multiple times. See *zfsprops(7)* for available properties. Note that
		*canmount* and *mountpoint* properties cannot be set as they are managed
		automatically for boot environments.

	*--empty*
		Create an empty boot environment instead of cloning another boot environment
		or snapshot.

	*--use-os-release* _file_
		Set a description for an empty boot environment using *PRETTY_NAME* from the
		specified *os-release(5)* file.

*snapshot* [*-d* _desc_] [_name_ | _name@snapshot_]

	Create a snapshot of a boot environment.

	_name_ | _name@snapshot_
		The boot environment and optional snapshot name. When the snapshot name is
		omitted, one will be generated automatically from the current time. When
		both are omitted, a snapshot is taken of the active boot environment.

	*-d* _desc_
		Set a description for the snapshot.

*destroy* [*-fs*] { _name_ | _name@snapshot_ }

	Destroy an existing boot environment or snapshot. This is permanent and does
	not ask for confirmation.

	The active boot environment cannot be destroyed, nor can one that is activated
	for the next boot.

	_name_ | _name@snapshot_
		The boot environment or snapshot to destroy. Snapshots that back other boot
		environments cannot be destroyed.

	*-f*
		Forcefully unmount the boot environment if needed.

	*-s*
		Destroy snapshots of the boot environment if needed. If other boot
		environments were created from any of these snapshots, one of them takes
		ownership of the requisite snapshots, along with any older ones.

*list* [*-adsH*] [*-k* _property_ | *-K* _property_] [_name_]

	List boot environments.

	_name_
		Include only this boot environment.

	*-a*
		Include subordinate filesystems and snapshots of each boot environment.

	*-d*
		Include subordinate filesystems of each boot environment.

	*-s*
		Include snapshots of each boot environment.

	*-H*
		Omit headers and formatting, separate fields by a single tab.

	*-k* _property_
		Sort boot environments by this property, ascending. Valid properties are:
		_name_, _date_, _space_. The default is _date_.

	*-K* _property_
		Sort boot environments by this property, descending.

*mount* [*-s* _mode_] _name_ [_mountpoint_]

	Mount a boot environment.

	_name_
		The boot environment to mount. The active boot environment cannot have its
		mountpoint changed.

	_mountpoint_
		A mount point. If omitted, creates a temporary mount in _/run/be_ and prints
		the path to stdout.

	*-s* _mode_
		Mount as read/write (_rw_) or read-only (_ro_). Default is _rw_.
		Requesting _ro_ fails if the boot environment is already mounted
		read/write.

*unmount* [*-f*] _name_ ++
*umount* [*-f*] _name_

	Unmount an inactive boot environment.

	_name_
		The boot environment to unmount. The active boot environment cannot be
		unmounted.

	*-f*
		Force unmounting.

*rename* _name_ _new-name_

	Rename a boot environment.

	_name_
		The boot environment to rename.

	_new-name_
		The new name for the boot environment.

*describe* { _name_ | _name@snapshot_ } _desc_

	Set a description for a boot environment or snapshot.

	_name_ | _name@snapshot_
		The boot environment or snapshot to describe.

	_desc_
		The description to set.

*rollback* [*-s*] { _name_ _snapshot_ | _name@snapshot_ }

	Roll back a boot environment to an earlier snapshot. Without *-s* this must be
	the most recent one.

	Any changes made since the snapshot are permanently lost. This does not ask
	for confirmation. To keep them, use *beadm create -e* _name@snapshot_ to create
	a new boot environment from the snapshot instead.

	_name_ _snapshot_ | _name@snapshot_
		The boot environment snapshot to roll back to.

	*-s*
		Destroy newer snapshots of the boot environment if needed. Snapshots that
		back other boot environments cannot be destroyed.

*init* _pool_

	Create the ZFS dataset layout for boot environments.

	_pool_
		The ZFS pool to initialize.

*daemon*

	Start the boot environment D-Bus daemon. It will terminate automatically after
	five minutes of inactivity.

# GLOBAL OPTIONS

*-r* _dataset_
	Set the boot environment root dataset. This is the parent dataset of all boot
	environments. If not specified, *beadm* will attempt to auto-detect the root
	from the currently active boot environment.

*-v*
	Enable verbose output.

*--client* _type_
	One of:
	- _default_: Use the D-Bus service when available or libzfs otherwise.
	- _dbus_: Use the D-Bus service (if compiled with D-Bus support).
	- _libzfs_: Use libzfs directly.

	For *beadm daemon* only --client=_libzfs_ is valid and other values are ignored.

# OUTPUT FORMAT

*beadm list* displays boot environments in a tabular format with the following
columns:

*NAME*
	The name of the boot environment or snapshot.

*ACTIVE*
	One or more flags for the activation status of the boot environment:

	- _N_: Active "now" (i.e. it is the current filesystem for _/_).
	- _R_: Active on "reboot".
	- _T_: Active on reboot "temporarily", i.e. for the next boot only.

*MOUNTPOINT*
	The current mount point of the boot environment, if any.

*SPACE*
	The amount of space used by the boot environment or snapshot, from the ZFS
	*used* property. For boot environments this includes their associated
	snapshots. Snapshots show only the space that is unique to them.

*CREATED*
	The date and time when the boot environment was created.

*DESCRIPTION*
	The description of the boot environment, if any.

# PRIVILEGES

Listing boot environments does not require any special privileges. Most
other commands do.

When the D-Bus service is available, *beadm* will prompt the user to
authenticate as an administrator via *polkit*(8). By default this is
only possible from an active local session, so *beadm* must be run as
root elsewhere, such as over SSH.

Without the D-Bus service, *beadm* must be run as root to make changes.

# EXAMPLES

## Safe system upgrades

Before upgrading, create a boot environment to fall back on from the one active
now:

	*beadm create -d "Before system upgrade" backup*

Then upgrade the running system as usual. If all is well, the fallback can be
destroyed later:

	*beadm destroy backup*

This leaves behind the snapshot that the fallback was created from, which keeps
using space. To find and destroy it as well:

	*beadm list -s current*++
*beadm destroy current@snapshot*

If all is _not_ well, one can activate the fallback, then reboot into it:

	*beadm activate backup*

If the system no longer boots, choose the fallback from the bootloader's menu
first, then activate it after boot. It can also be handy to rename the boot
environments in question:

	*beadm rename current broken*++
*beadm rename backup current*

The broken boot environment is intact, so files can still be recovered (or
manual attempts can be made to fix it) with *beadm mount*, which will mount it
under _/run/be_ by default:

	*beadm mount broken*

To test the fixes, activate it temporarily:

	*beadm activate -t broken*

If the broken boot environment is no longer needed, unmount it (if it is still
mounted) and destroy it. This requires *-s*, because the fallback was created
from one of its snapshots:

	*beadm unmount broken*++
*beadm destroy -s broken*

## Recovering from a snapshot

If there is only a snapshot from before the problem, such as one taken by a
package manager hook or standalone ZFS snapshotting tool, a new boot environment
can be created from the snapshot:

	*beadm list -s*++
*beadm create -a -e current@snapshot recovered*

Prefer creating new boot environments and rebooting into them to *beadm
rollback*, which permanently discards all changes made since the snapshot.

## Trying out risky changes

Create a boot environment that is activated only for the next boot, then reboot
into it and make the changes there:

	*beadm create -t experiment*

To keep the result, activate it permanently:

	*beadm activate experiment*

Otherwise, reboot again to return to the original boot environment and discard
the experiment:

	*beadm destroy -s experiment*

## Describing boot environments

It can be handy to include human-readable descriptions of boot environments or
their snapshots to illuminate their origin or purpose. *beadm create* and *beadm
snapshot* have a *-d* flag to attach a description; they are shown in *beadm
list* output.

To set a description for an existing boot environment or snapshot, use *beadm
describe*:

	*beadm describe ubuntu "Ubuntu LTS"*++
*beadm describe ubuntu@pre-upgrade "Before system update"*

# EXIT STATUS

*0*
	Success

*1*
	Failure

# SEE ALSO

*zfs*(8), *zpool*(8), *zfsprops*(7), *polkit*(8)

# HISTORY

The original *beadm* (and the accompanying *libbe*) first appeared in Solaris
10, with later improvements under the illumos project.

Slawomir Wojciech Wojtczak (vermaden) wrote a well-known *beadm* clone (in
Shell) for FreeBSD, where it was available as a port. FreeBSD 13 introduced its
successor *bectl* (rewritten in C by Kyle Kneitingerone and once again
accompanied by a *libbe*) as part of the base system.

There have been numerous cosmetic ports of vermaden's *beadm* to Linux, as well
as the *zectl* utility used by TrueNAS SCALE.

This version of *beadm* is an independent reimplementation targeting Linux.
Its commands and flags are largely compatible with the illumos variant of
*beadm* and FreeBSD's *bectl*, but it has a totally different architecture.

# AUTHORS

*beadm* was written by Aaron Jacobs <atheriel@gmail.com>.
