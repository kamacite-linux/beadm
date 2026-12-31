// SPDX-License-Identifier: MPL-2.0

// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use std::ffi::{CStr, CString, OsStr, c_char, c_int, c_void};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::{LazyLock, Mutex, MutexGuard};

use super::validation::{validate_component, validate_dataset_name};
use super::{
    BootEnvironment, Client, Error, Label, MountMode, Root, Snapshot, generate_snapshot_name,
    generate_temp_mountpoint, is_temp_mountpoint,
};

const DESCRIPTION_PROP: &str = "ca.kamacite:description";
const AUTO_SNAPSHOT_PROP: &str = "ca.kamacite:auto-snapshot";
const PREVIOUS_BOOTFS_PROP: &str = "ca.kamacite:previous-bootfs";
const PREVIOUS_BOOTFS_ID_PROP: &str = "ca.kamacite:previous-bootfs-id";

/// A ZFS boot environment client backed by libzfs.
pub struct LibZfsClient {
    active_root: Option<Root>,
}

impl LibZfsClient {
    /// Create a new client backed by libzfs.
    pub fn new() -> Self {
        Self {
            // We're likely to need this at some point, so compute it at the
            // outset.
            active_root: get_active_boot_environment_root().ok(),
        }
    }

    /// Get the effective boot environment root dataset.
    ///
    /// When `root` is `None`, we fall back to the active boot environment, or
    /// return `Error::NoActiveBootEnvironment` if there is none.
    fn effective_root(&self, root: Option<&Root>) -> Result<DatasetName, Error> {
        if let Some(r) = root {
            return Ok(r.to_dataset());
        }
        if let Some(ref r) = self.active_root {
            return Ok(r.to_dataset());
        }
        Err(Error::NoActiveBootEnvironment)
    }
}

impl Client for LibZfsClient {
    fn create(
        &self,
        be_name: &str,
        description: Option<&str>,
        source: Option<&Label>,
        properties: &[String],
        root: Option<&Root>,
    ) -> Result<(), Error> {
        let root = self.effective_root(root)?;
        let be_path = root.append(be_name)?;
        let lzh = LibHandle::get();

        // Create properties nvlist with description if provided
        let props = if let Some(desc) = description {
            Some(NvList::from(&[(DESCRIPTION_PROP, desc)])?)
        } else {
            None
        };

        // Build the clone properties (and validate user-specified properties)
        // before creating any snapshot, so that invalid input fails without
        // leaving an intermediate snapshot behind.
        let mut clone_props = NvList::from(&[("canmount", "noauto"), ("mountpoint", "/")])?;
        if let Some(desc) = description {
            clone_props.add_string(DESCRIPTION_PROP, desc)?;
        }

        // Add user-specified properties, protecting critical properties
        for prop_string in properties {
            let (name, value) = super::parse_property(prop_string)?;

            // Protect critical properties that are essential for boot environments
            if name == "canmount" || name == "mountpoint" {
                return Err(Error::invalid_prop(name, value));
            }

            clone_props.add_string(name, value)?;
        }

        let snapshot = match source {
            Some(Label::Snapshot(name, snapshot)) => {
                // Case #1: beadm create -e EXISTING@SNAPSHOT NAME, which
                // creates the clone from an existing snapshot of a boot
                // environment.

                // Build the full snapshot path (which handles validation).
                let snapshot_path = root.append(name)?.snapshot(snapshot)?;

                // Open the snapshot (which also verifies it exists).
                Dataset::snapshot(&lzh, &snapshot_path).map_err(|err| {
                    // Special casing for EZFS_NOENT.
                    if let Error::LibzfsError(LibzfsError {
                        errno: ffi::EZFS_NOENT,
                        ..
                    }) = err
                    {
                        return Error::not_found(&format!("{}@{}", name, snapshot));
                    }
                    err
                })
            }
            Some(Label::Name(name)) => {
                // Case #2: beadm create -e EXISTING NAME, which creates the
                // clone from a new snapshot of a source boot environment.
                let snapshot_path = root.append(name)?.generate_snapshot()?;

                Dataset::create_snapshot(&lzh, &snapshot_path, props.as_ref()).map_err(|err| {
                    // Special casing for EZFS_NOENT.
                    if let Error::LibzfsError(LibzfsError {
                        errno: ffi::EZFS_NOENT,
                        ..
                    }) = err
                    {
                        return Error::not_found(name);
                    }
                    err
                })
            }
            None => {
                // Case #3: beadm create NAME, which creates the clone from a
                // snapshot of the active boot environment.
                let snapshot_path = get_rootfs()?
                    .ok_or_else(|| Error::NoActiveBootEnvironment)?
                    .generate_snapshot()?;

                Dataset::create_snapshot(&lzh, &snapshot_path, props.as_ref())
            }
        }?;

        // Clone the source snapshot to create the new boot environment.
        //
        // TODO: Investigate 'beadm' for whether we need to handle recursion.
        // In 'bectl' it is manually specified.
        let result = snapshot
            .clone(&lzh, &be_path, Some(&clone_props))
            .map_err(|err| {
                // Special casing for EZFS_EEXIST.
                if let Error::LibzfsError(LibzfsError {
                    errno: ffi::EZFS_EEXIST,
                    ..
                }) = err
                {
                    return Error::conflict(be_name);
                }
                err
            });

        // Clean up the snapshot if we created it and it ended up unused.
        if result.is_err() && !matches!(source, Some(Label::Snapshot(..))) {
            let _ = snapshot.destroy(&lzh);
        }
        result
    }

    fn create_empty(
        &self,
        be_name: &str,
        description: Option<&str>,
        _host_id: Option<&str>,
        properties: &[String],
        root: Option<&Root>,
    ) -> Result<(), Error> {
        let mut props = NvList::from(&[("canmount", "noauto"), ("mountpoint", "/")])?;
        if let Some(desc) = description {
            props.add_string(DESCRIPTION_PROP, desc)?;
        }

        // Add user-specified properties, protecting critical properties
        for prop_string in properties {
            let (name, value) = super::parse_property(prop_string)?;

            // Protect critical properties that are essential for boot environments
            if name == "canmount" || name == "mountpoint" {
                return Err(Error::invalid_prop(name, value));
            }

            props.add_string(name, value)?;
        }

        let be_path = self.effective_root(root)?.append(be_name)?;
        let lzh = LibHandle::get();
        Dataset::create(&lzh, &be_path, &props).map_err(|err| {
            // Special casing for EZFS_EEXIST.
            if let Error::LibzfsError(LibzfsError {
                errno: ffi::EZFS_EEXIST,
                ..
            }) = err
            {
                return Error::conflict(be_name);
            }
            err
        })
    }

    fn destroy(
        &self,
        target: &Label,
        force_unmount: bool,
        destroy_snapshots: bool,
        root: Option<&Root>,
    ) -> Result<(), Error> {
        let root = self.effective_root(root)?;
        let lzh = LibHandle::get();

        let dataset = match target {
            Label::Name(name) => {
                let zpool = Zpool::open(&lzh, &root.pool())?;
                let path = root.append(name)?;
                let dataset = Dataset::boot_environment(&lzh, name, &path)?;

                // Cannot destroy the active, next, or boot once boot environment.
                if let Some(rootfs) = get_rootfs()? {
                    if path == rootfs {
                        return Err(Error::CannotDestroyActive {
                            name: name.to_string(),
                        });
                    }
                }
                if let Some(bootfs) = zpool.get_bootfs() {
                    if path == bootfs {
                        return Err(Error::CannotDestroyActive {
                            name: name.to_string(),
                        });
                    }
                }
                if let Some(bootfs) = zpool.get_previous_bootfs(&lzh)? {
                    if path == bootfs {
                        return Err(Error::CannotDestroyActive {
                            name: name.to_string(),
                        });
                    }
                }

                let mountpoint = dataset.get_mountpoint();
                if let Some(mountpoint) = &mountpoint {
                    if !force_unmount {
                        return Err(Error::mounted(name, mountpoint));
                    }
                }

                // Check for anything else that would prevent us from destroying
                // the boot environment before making any changes.
                dataset.iter_filesystems(&lzh, |_| {
                    Err(Error::HasChildren {
                        name: name.to_string(),
                    })
                })?;
                let mut snapshots = Vec::new();
                dataset.iter_snapshots(&lzh, |snapshot| {
                    if !destroy_snapshots {
                        return Err(Error::has_snapshots(name));
                    }
                    snapshots.push(SnapshotStatus::new(&lzh, snapshot)?);
                    Ok(())
                })?;
                snapshots.sort_by_key(|snapshot| snapshot.created_txg);

                // If there are any clones of this boot environment, we need to
                // promote some of them so that nothing depends on it.
                let mut to_promote = Vec::new();
                for (clone, moving) in take_clones_to_promote(&root, &mut snapshots) {
                    let clone = Dataset::filesystem(&lzh, &clone.parse()?)?;
                    clone.iter_snapshots(&lzh, |existing| {
                        check_snapshot_conflict(&root, &moving, &existing.get_raw_name())
                    })?;
                    to_promote.push(clone);
                }
                if let Some(snapshot) = snapshots.iter().find(|s| s.held) {
                    return Err(Error::SnapshotHeld {
                        name: relative_name(&root, &snapshot.name),
                    });
                }

                if mountpoint.is_some() {
                    dataset.unmount(&lzh, true)?;
                }
                for clone in to_promote {
                    clone.promote(&lzh)?;
                }
                Dataset::destroy_snapshots(&lzh, snapshots.iter().map(|s| s.name.as_str()))?;

                dataset
            }
            Label::Snapshot(name, snapshot) => {
                let path = root.append(name)?.snapshot(snapshot)?;
                let dataset = Dataset::snapshot(&lzh, &path)?;

                let usage = SnapshotStatus::new(&lzh, &dataset)?;
                if !usage.clones.is_empty() {
                    let clones = usage.clones.iter();
                    return Err(Error::HasClones {
                        name: target.to_string(),
                        clones: clones.map(|clone| relative_name(&root, clone)).collect(),
                    });
                }
                if usage.held {
                    return Err(Error::SnapshotHeld {
                        name: target.to_string(),
                    });
                }

                dataset
            }
        };

        dataset.destroy(&lzh)
    }

    fn mount(
        &self,
        be_name: &str,
        mountpoint: Option<&Path>,
        mode: MountMode,
        root: Option<&Root>,
    ) -> Result<PathBuf, Error> {
        let be_path = self.effective_root(root)?.append(be_name)?;
        let lzh = LibHandle::get();
        let dataset = Dataset::boot_environment(&lzh, be_name, &be_path)?;

        // Check if it's already mounted. Otherwise zfs_mount_at() seems to
        // create a second mountpoint, which is not ideal.
        if let Some(existing) = dataset.get_mountpoint() {
            if mountpoint.is_some_and(|mp| mp != existing) {
                return Err(Error::mounted(be_name, &existing));
            }
            // Don't report success for a mount that would still allow writes.
            if matches!(mode, MountMode::ReadOnly) && !is_read_only(&existing)? {
                return Err(Error::MountedReadWrite {
                    name: be_name.to_string(),
                    mountpoint: existing.display().to_string(),
                });
            }
            return Ok(existing);
        }

        let mountpoint = if let Some(mp) = mountpoint {
            mp.to_path_buf()
        } else {
            // Note: we only create mountpoint directories if we generate them.
            // Otherwise users might use beadm's escalated privileges to create
            // directories they wouldn't normally be able to.
            let mp = generate_temp_mountpoint();
            std::fs::create_dir_all(&mp)?;
            mp
        };

        // TODO: Support recursively mounting child datasets.
        dataset.mount_at(&lzh, mountpoint.as_os_str(), mode)?;
        Ok(mountpoint)
    }

    fn unmount(
        &self,
        be_name: &str,
        force: bool,
        root: Option<&Root>,
    ) -> Result<Option<PathBuf>, Error> {
        let be_path = self.effective_root(root)?.append(be_name)?;
        let lzh = LibHandle::get();
        let dataset = Dataset::boot_environment(&lzh, be_name, &be_path)?;

        match dataset.get_mountpoint() {
            None => Ok(None), // Nothing to do.
            Some(mountpoint) => {
                // TODO: Support recursively unmounting child datasets.
                dataset.unmount(&lzh, force)?;

                // Clean up the mountpoint if we created it.
                if is_temp_mountpoint(&mountpoint) {
                    std::fs::remove_dir(&mountpoint)?;
                }
                Ok(Some(mountpoint))
            }
        }
    }

    fn hostid(&self, be_name: &str, root: Option<&Root>) -> Result<Option<u32>, Error> {
        let be_path = self.effective_root(root)?.append(be_name)?;
        let lzh = LibHandle::get();
        let dataset = Dataset::boot_environment(&lzh, be_name, &be_path)?;
        if let Some(mountpoint) = dataset.get_mountpoint() {
            read_hostid(Some(mountpoint)).map_err(From::from)
        } else {
            Err(Error::not_mounted(be_name))
        }
    }

    fn rename(&self, be_name: &str, new_name: &str, root: Option<&Root>) -> Result<(), Error> {
        let root = self.effective_root(root)?;
        let be_path = root.append(be_name)?;
        let new_path = root.append(new_name)?;
        let lzh = LibHandle::get();
        let dataset = Dataset::boot_environment(&lzh, be_name, &be_path)?;
        let zpool = Zpool::open(&lzh, &root.pool())?;
        let previous_bootfs = zpool.get_previous_bootfs(&lzh)?;
        dataset
            .rename(
                &lzh,
                &new_path,
                ffi::RenameFlags::NOUNMOUNT, // Leave boot environment mounts in place.
            )
            .map_err(|err| {
                // Special casing for EZFS_EEXIST.
                if let Error::LibzfsError(LibzfsError {
                    errno: ffi::EZFS_EEXIST,
                    ..
                }) = err
                {
                    return Error::conflict(new_name);
                }
                err
            })?;

        // Unlike `bootfs`, this isn't updated by ZFS.
        if previous_bootfs.is_some_and(|fs| fs == be_path) {
            zpool.set_previous_bootfs(&lzh, &new_path)?;
        }
        Ok(())
    }

    fn activate(&self, be_name: &str, temporary: bool, root: Option<&Root>) -> Result<(), Error> {
        let root = self.effective_root(root)?;
        let dataset = root.append(be_name)?;
        let lzh = LibHandle::get();
        Dataset::boot_environment(&lzh, be_name, &dataset)?; // Check existence.
        let zpool = Zpool::open(&lzh, &root.pool())?;

        if !temporary {
            // Unset any temporary activations *before* setting the new `bootfs`
            // value. That way we don't end up in an inconsistent state if
            // either operation fails.
            zpool.clear_previous_bootfs(&lzh)?;
        } else if zpool.get_previous_bootfs(&lzh)?.is_none() {
            // For temporary activation, copy the current `bootfs` into the
            // `previous-bootfs` property before write the new `bootfs` value,
            // but *only* if there isn't a value already.
            let current_bootfs = zpool
                .get_bootfs()
                // TODO: We could potentially have a more useful error here.
                .ok_or_else(|| Error::NoActiveBootEnvironment)?;
            zpool.set_previous_bootfs(&lzh, &current_bootfs)?;
        }

        zpool.set_bootfs(&lzh, &dataset)
    }

    fn rollback(
        &self,
        be_name: &str,
        snapshot: &str,
        destroy_snapshots: bool,
        root: Option<&Root>,
    ) -> Result<(), Error> {
        let root = self.effective_root(root)?;
        let lzh = LibHandle::get();
        let be_path = root.append(be_name)?;
        let be_dataset = Dataset::filesystem(&lzh, &be_path)?;
        let snap_path = be_path.snapshot(snapshot)?;
        let snap_dataset = Dataset::snapshot(&lzh, &snap_path)?;
        let target = relative_name(&root, &snap_path.to_string());

        // ZFS only allows rolling back to the most recent snapshot, so we need
        // to destroy any newer ones first.
        let target_txg = snap_dataset
            .get_numeric_property(ffi::ZFS_PROP_CREATETXG)
            .ok_or_else(|| lzh.libzfs_error())?;
        let mut newer = Vec::new();
        be_dataset.iter_snapshots(&lzh, |snapshot| {
            if snapshot.get_created_txg() > target_txg {
                newer.push(SnapshotStatus::new(&lzh, snapshot)?);
            }
            Ok(())
        })?;
        newer.sort_by_key(|snapshot| snapshot.created_txg);
        check_newer_snapshots(&root, &target, &newer, destroy_snapshots)?;

        // The same is true of bookmarks, but we don't manage those.
        let mut bookmarks = Vec::new();
        be_dataset.iter_bookmarks(|bookmark| {
            if bookmark.get_created_txg() > target_txg {
                bookmarks.push(relative_name(&root, &bookmark.get_raw_name()));
            }
            Ok(())
        })?;
        if !bookmarks.is_empty() {
            return Err(Error::HasNewerBookmarks {
                name: target,
                bookmarks,
            });
        }

        Dataset::destroy_snapshots(&lzh, newer.iter().map(|s| s.name.as_str()))?;
        be_dataset.rollback_to(&snap_dataset)
    }

    fn get_boot_environments(&self, root: Option<&Root>) -> Result<Vec<BootEnvironment>, Error> {
        let root = self.effective_root(root)?;
        let lzh = LibHandle::get();
        let root_dataset = Dataset::filesystem(&lzh, &root)?;
        let rootfs = get_rootfs()?;
        let zpool = Zpool::open(&lzh, &root.pool())?;
        let bootfs = zpool.get_bootfs();
        let previous_bootfs = zpool.get_previous_bootfs(&lzh)?;
        let mut bes = Vec::new();
        root_dataset.iter_filesystems(&lzh, |dataset| {
            let path = match dataset.get_name() {
                Some(name) => name,
                None => return Ok(()), // Skip this iteration
            };
            let active = rootfs.as_ref().map_or(false, |fs| *fs == path);
            let next_boot = if let Some(prev) = previous_bootfs.as_ref() {
                // There is a temporary activation.
                *prev == path
            } else {
                // There is no temporary activation.
                bootfs.as_ref().map_or(false, |fs| *fs == path)
            };
            let boot_once = if previous_bootfs.is_some() {
                bootfs.as_ref().map_or(false, |fs| *fs == path)
            } else {
                false
            };

            bes.push(BootEnvironment {
                name: path.basename(),
                root: Root::from(root.clone()),
                guid: dataset.get_guid(),
                description: dataset.get_user_property(DESCRIPTION_PROP, false),
                auto_snapshot: dataset
                    .get_user_property(AUTO_SNAPSHOT_PROP, true)
                    .map_or(true, |v| v != "false"),
                mountpoint: dataset.get_mountpoint(),
                active,
                next_boot,
                boot_once,
                space: dataset.get_used_space(),
                created: dataset.get_creation_time(),
            });
            Ok(())
        })?;
        Ok(bes)
    }

    fn get_snapshots(&self, be_name: &str, root: Option<&Root>) -> Result<Vec<Snapshot>, Error> {
        let root = self.effective_root(root)?;
        let be_path = root.append(be_name)?;
        let lzh = LibHandle::get();
        let dataset = Dataset::filesystem(&lzh, &be_path)?;
        let mut snapshots = Vec::new();
        dataset.iter_snapshots(&lzh, |snapshot| {
            if let Some(path) = snapshot.get_name() {
                snapshots.push(Snapshot {
                    name: path.basename(),
                    root: Root::from(root.clone()),
                    description: snapshot.get_user_property(DESCRIPTION_PROP, false),
                    space: snapshot.get_used_space(),
                    created: snapshot.get_creation_time(),
                });
            }
            Ok(())
        })?;
        Ok(snapshots)
    }

    fn snapshot(
        &self,
        source: Option<&Label>,
        description: Option<&str>,
        root: Option<&Root>,
    ) -> Result<String, Error> {
        let root = self.effective_root(root)?;
        let snapshot_path = match source {
            Some(label) => match label {
                Label::Name(name) => root.append(name)?.generate_snapshot(),
                Label::Snapshot(name, snapshot) => root.append(name)?.snapshot(snapshot),
            },
            None => {
                // Snapshot the active boot environment with auto-generated name
                get_rootfs()?
                    .ok_or_else(|| Error::NoActiveBootEnvironment)?
                    .generate_snapshot()
            }
        }?;

        // Pass the description (if provided) as a snapshot property.
        let props = if let Some(desc) = description {
            Some(NvList::from(&[(DESCRIPTION_PROP, desc)])?)
        } else {
            None
        };

        let lzh = LibHandle::get();
        Dataset::create_snapshot(&lzh, &snapshot_path, props.as_ref()).map_err(|err| {
            // Special casing for EZFS_NOENT.
            if let Error::LibzfsError(LibzfsError {
                errno: ffi::EZFS_NOENT,
                ..
            }) = err
            {
                return Error::not_found(&snapshot_path.basename());
            }
            err
        })?;

        Ok(snapshot_path.basename())
    }

    fn clear_boot_once(&self, root: Option<&Root>) -> Result<(), Error> {
        let root = self.effective_root(root)?;
        let lzh = LibHandle::get();
        let zpool = Zpool::open(&lzh, &root.pool())?;

        // Get the previous bootfs value
        let previous_bootfs = match zpool.get_previous_bootfs(&lzh)? {
            Some(value) => value,
            None => return Ok(()), // Nothing to clear.
        };

        // Set the bootfs back to the previous value.
        zpool.set_bootfs(&lzh, &previous_bootfs)?;

        // Clear the temporary activation.
        zpool.clear_previous_bootfs(&lzh)
    }

    fn init(&self, pool: &str) -> Result<(), Error> {
        let lzh = LibHandle::get();
        let pool_dataset = DatasetName::new(pool)?;
        let _ = Zpool::open(&lzh, &pool_dataset)?; // Ensure the pool exists.

        // Initialize the ROOT dataset to hold boot environments.
        let root_dataset = pool_dataset.append("ROOT").unwrap();
        match Dataset::filesystem(&lzh, &root_dataset) {
            Ok(dataset) => {
                // Verify that mountpoint=none.
                if let Some(mountpoint) = dataset.get_mountpoint_property() {
                    if mountpoint != "none" {
                        return Err(Error::InvalidBootEnvironmentRoot {
                            name: root_dataset.to_string(),
                        });
                    }
                }
            }
            Err(Error::LibzfsError(LibzfsError {
                errno: ffi::EZFS_NOENT,
                ..
            })) => {
                // Create it.
                let props = NvList::from(&[("mountpoint", "none")])?;
                Dataset::create(&lzh, &root_dataset, &props)?;
            }
            Err(e) => return Err(e),
        }

        // Initialize the home dataset to hold home directories.
        let home_dataset = pool_dataset.append("home").unwrap();
        match Dataset::filesystem(&lzh, &home_dataset) {
            Ok(dataset) => {
                // Verify that mountpoint=/home.
                if let Some(mountpoint) = dataset.get_mountpoint_property() {
                    if mountpoint != "/home" {
                        return Err(Error::invalid_prop("mountpoint", &mountpoint));
                    }
                }
            }
            Err(Error::LibzfsError(LibzfsError {
                errno: ffi::EZFS_NOENT,
                ..
            })) => {
                // Create it.
                let props = NvList::from(&[("mountpoint", "/home")])?;
                Dataset::create(&lzh, &home_dataset, &props)?;
            }
            Err(e) => return Err(e),
        }

        Ok(())
    }

    fn describe(
        &self,
        target: &Label,
        description: &str,
        root: Option<&Root>,
    ) -> Result<(), Error> {
        let root = self.effective_root(root)?;
        let lzh = LibHandle::get();
        let dataset = match target {
            Label::Snapshot(name, snapshot) => {
                let dataset_path = root.append(name)?.snapshot(snapshot)?;
                Dataset::snapshot(&lzh, &dataset_path).map_err(|err| {
                    if let Error::LibzfsError(LibzfsError {
                        errno: ffi::EZFS_NOENT,
                        ..
                    }) = err
                    {
                        return Error::not_found(&format!("{}", target));
                    }
                    err
                })?
            }
            Label::Name(name) => {
                let dataset_path = root.append(name)?;
                Dataset::boot_environment(&lzh, name, &dataset_path)?
            }
        };
        dataset.set_property(&lzh, DESCRIPTION_PROP, description)
    }

    fn auto_snapshot(&self, name: &str, enabled: bool, root: Option<&Root>) -> Result<(), Error> {
        let root = self.effective_root(root)?;
        let lzh = LibHandle::get();
        let dataset_path = root.append(name)?;
        let dataset = Dataset::boot_environment(&lzh, name, &dataset_path)?;
        dataset.set_property(
            &lzh,
            AUTO_SNAPSHOT_PROP,
            if enabled { "true" } else { "false" },
        )
    }

    fn active_root(&self) -> Option<&Root> {
        self.active_root.as_ref()
    }
}

/// Safe wrapper for various operations on an owned ZFS dataset handle.
struct Dataset {
    handle: ptr::NonNull<ffi::ZfsHandle>,
}

impl Dataset {
    /// Open a ZFS dataset with the given name and type.
    pub fn open(lzh: &LibHandle, name: &DatasetName, zfs_type: c_int) -> Result<Self, Error> {
        let handle = unsafe { ffi::zfs_open(lzh.as_ptr(), name.as_ptr(), zfs_type) };
        if handle.is_null() {
            return Err(lzh.libzfs_error().into());
        }
        Ok(Dataset {
            handle: unsafe { ptr::NonNull::new_unchecked(handle) },
        })
    }

    // Open a filesystem dataset.
    pub fn filesystem(lzh: &LibHandle, name: &DatasetName) -> Result<Self, Error> {
        Dataset::open(lzh, name, ffi::ZFS_TYPE_FILESYSTEM)
    }

    // Open a snapshot dataset.
    pub fn snapshot(lzh: &LibHandle, name: &DatasetName) -> Result<Self, Error> {
        Dataset::open(lzh, name, ffi::ZFS_TYPE_SNAPSHOT)
    }

    // Open a filesystem dataset corresponding to a boot environment of the
    // given name.
    pub fn boot_environment(
        lzh: &LibHandle,
        be_name: &str,
        path: &DatasetName,
    ) -> Result<Self, Error> {
        Dataset::filesystem(lzh, path).map_err(|err| {
            // Special casing for EZFS_NOENT.
            if let Error::LibzfsError(LibzfsError {
                errno: ffi::EZFS_NOENT,
                ..
            }) = err
            {
                return Error::not_found(be_name);
            }
            err
        })
    }

    /// Take ownership of an existing handle.
    ///
    /// # Safety
    ///
    /// The pointer must be non-null, and must not be used (or closed)
    /// elsewhere.
    pub unsafe fn from_ptr(ptr: *mut ffi::ZfsHandle) -> Self {
        Dataset {
            handle: unsafe { ptr::NonNull::new_unchecked(ptr) },
        }
    }

    /// Create a new ZFS filesystem.
    pub fn create(lzh: &LibHandle, name: &DatasetName, properties: &NvList) -> Result<(), Error> {
        let result = unsafe {
            ffi::zfs_create(
                lzh.as_ptr(),
                name.as_ptr(),
                ffi::ZFS_TYPE_FILESYSTEM,
                properties.as_ptr(),
            )
        };
        if result != 0 {
            return Err(lzh.libzfs_error().into());
        }
        Ok(())
    }

    /// Create a snapshot of a dataset.
    pub fn create_snapshot(
        lzh: &LibHandle,
        snapshot_path: &DatasetName,
        properties: Option<&NvList>,
    ) -> Result<Dataset, Error> {
        let props_ptr = properties.map_or(ptr::null_mut(), |p| p.as_nvlist_ptr());
        let result = unsafe {
            ffi::zfs_snapshot(
                lzh.as_ptr(),
                snapshot_path.as_ptr(),
                0, // recursive = false (boolean_t)
                props_ptr,
            )
        };
        if result != 0 {
            return Err(lzh.libzfs_error().into());
        }
        Dataset::snapshot(lzh, snapshot_path)
    }

    /// Get the dataset name, provided it is one that we support.
    pub fn get_name(&self) -> Option<DatasetName> {
        DatasetName::new(&self.get_raw_name()).ok()
    }

    /// Get the dataset name as reported by ZFS, which is less strict than we
    /// are about what is allowed.
    pub fn get_raw_name(&self) -> String {
        // SAFETY: This points into the handle itself, and is never null.
        let name = unsafe { CStr::from_ptr(ffi::zfs_get_name(self.handle.as_ptr())) };
        name.to_string_lossy().to_string()
    }

    /// Get the dataset's current mountpoint if it is mounted.
    pub fn get_mountpoint(&self) -> Option<PathBuf> {
        let mut mountpoint_ptr: *mut std::os::raw::c_char = ptr::null_mut();
        let result = unsafe {
            ffi::zfs_is_mounted(
                self.handle.as_ptr(),
                &mut mountpoint_ptr as *mut *mut std::os::raw::c_char,
            )
        };
        // `zfs_is_mounted` allocates the mountpoint string with strdup() and
        // transfers ownership to us, so we must free it once we've copied it
        // into an owned PathBuf. It is only set when the call returns true, but
        // we free unconditionally whenever the pointer is non-null to be safe.
        let mountpoint = if result != 0 && !mountpoint_ptr.is_null() {
            let cstr = unsafe { CStr::from_ptr(mountpoint_ptr) };
            let path = Path::new(OsStr::from_bytes(cstr.to_bytes()));
            Some(path.to_path_buf())
        } else {
            None
        };
        if !mountpoint_ptr.is_null() {
            unsafe { libc::free(mountpoint_ptr as *mut c_void) };
        }
        mountpoint
    }

    /// Get the space used by this dataset.
    pub fn get_used_space(&self) -> u64 {
        self.get_numeric_property(ffi::ZFS_PROP_USED).unwrap_or(0)
    }

    /// Get the creation timestamp for this dataset.
    pub fn get_creation_time(&self) -> i64 {
        self.get_numeric_property(ffi::ZFS_PROP_CREATION)
            .unwrap_or(0) as i64
    }

    /// Get the transaction group this dataset was created in. Unlike the
    /// creation time, this always reflects the order of events.
    pub fn get_created_txg(&self) -> u64 {
        self.get_numeric_property(ffi::ZFS_PROP_CREATETXG)
            .unwrap_or(0)
    }

    /// Get the GUID of this dataset.
    pub fn get_guid(&self) -> u64 {
        self.get_numeric_property(ffi::ZFS_PROP_GUID).unwrap_or(0)
    }

    // Rename this dataset.
    pub fn rename(
        &self,
        lzh: &LibHandle,
        new_name: &DatasetName,
        flags: ffi::RenameFlags,
    ) -> Result<(), Error> {
        let result = unsafe { ffi::zfs_rename(self.handle.as_ptr(), new_name.as_ptr(), flags) };
        if result != 0 {
            return Err(lzh.libzfs_error().into());
        }
        Ok(())
    }

    /// Destroy this dataset.
    pub fn destroy(&self, lzh: &LibHandle) -> Result<(), Error> {
        let result = unsafe { ffi::zfs_destroy(self.handle.as_ptr(), 0) };
        if result != 0 {
            return Err(lzh.libzfs_error().into());
        }
        Ok(())
    }

    /// Destroy any number of snapshots in the same pool. Not all versions of ZFS
    /// do this atomically, so some may be destroyed even if this fails.
    pub fn destroy_snapshots<'a>(
        lzh: &LibHandle,
        names: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), Error> {
        let mut snapshots = NvList::new()?;
        for name in names {
            snapshots.add_boolean(name)?;
        }
        let result =
            unsafe { ffi::zfs_destroy_snaps_nvl(lzh.as_ptr(), snapshots.as_nvlist_ptr(), 0) };
        if result != 0 {
            return Err(lzh.libzfs_error().into());
        }
        Ok(())
    }

    /// Unmount this dataset with optional force flag.
    pub fn unmount(&self, lzh: &LibHandle, force: bool) -> Result<(), Error> {
        let flags = if force { 1 } else { 0 };
        let result = unsafe { ffi::zfs_unmount(self.handle.as_ptr(), ptr::null(), flags) };
        if result != 0 {
            return Err(lzh.libzfs_error().into());
        }
        Ok(())
    }

    /// Mount this dataset at the specified path.
    pub fn mount_at(
        &self,
        lzh: &LibHandle,
        mountpoint: &OsStr,
        mode: MountMode,
    ) -> Result<(), Error> {
        let c_mountpoint = CString::new(mountpoint.as_bytes()).map_err(|_| Error::InvalidPath {
            path: mountpoint.display().to_string(),
        })?;
        let options = match mode {
            MountMode::ReadOnly => c"ro".as_ptr(),
            MountMode::ReadWrite => ptr::null(), // Use the defaults.
        };
        let result =
            unsafe { ffi::zfs_mount_at(self.handle.as_ptr(), options, 0, c_mountpoint.as_ptr()) };
        if result != 0 {
            // TODO: zfs_mount_at() sets regular ELOOP, ENOENT, ENOTDIR, EPERM,
            // EBUSY via errno. We should convert these to the relevant errors
            // rather than this generic one.
            return Err(lzh.libzfs_error().into());
        }
        Ok(())
    }

    /// Rollback this dataset to the specified snapshot, which must be the most
    /// recent one.
    ///
    /// Note that zfs_rollback() would silently destroy any newer snapshots and
    /// their clones. This fails instead.
    pub fn rollback_to(&self, snapshot: &Dataset) -> Result<(), Error> {
        let result = unsafe {
            ffi::lzc_rollback_to(
                ffi::zfs_get_name(self.handle.as_ptr()),
                ffi::zfs_get_name(snapshot.handle.as_ptr()),
            )
        };
        if result != 0 {
            return Err(std::io::Error::from_raw_os_error(result).into());
        }
        Ok(())
    }

    /// Promote this clone to be independent of its origin snapshot.
    pub fn promote(&self, lzh: &LibHandle) -> Result<(), Error> {
        let result = unsafe { ffi::zfs_promote(self.handle.as_ptr()) };
        if result != 0 {
            return Err(lzh.libzfs_error().into());
        }
        Ok(())
    }

    /// Iterate over the snapshots of this dataset.
    pub fn iter_snapshots<F>(&self, lzh: &LibHandle, callback: F) -> Result<(), Error>
    where
        F: FnMut(&Dataset) -> Result<(), Error>,
    {
        let mut data = IterData::from(callback);
        let result = unsafe {
            ffi::zfs_iter_snapshots(
                self.handle.as_ptr(),
                0, // simple = false for recursive iteration
                iter_callback::<F>,
                data.as_mut_ptr(),
                0,        // min_txg = 0 (no minimum)
                u64::MAX, // max_txg = max (no maximum)
            )
        };

        // Check if the callback set an error.
        if let Some(error) = data.error {
            return Err(error);
        }

        // Check for iteration failures.
        if result != 0 {
            return Err(lzh.libzfs_error().into());
        }

        Ok(())
    }

    /// Iterate over child datasets.
    pub fn iter_filesystems<F>(&self, lzh: &LibHandle, callback: F) -> Result<(), Error>
    where
        F: FnMut(&Dataset) -> Result<(), Error>,
    {
        let mut data = IterData::from(callback);
        let result = unsafe {
            ffi::zfs_iter_filesystems(self.handle.as_ptr(), iter_callback::<F>, data.as_mut_ptr())
        };

        // Check if the callback set an error.
        if let Some(error) = data.error {
            return Err(error);
        }

        // Check for iteration failures.
        if result != 0 {
            return Err(lzh.libzfs_error().into());
        }

        Ok(())
    }

    /// Iterate over the bookmarks of this dataset.
    pub fn iter_bookmarks<F>(&self, callback: F) -> Result<(), Error>
    where
        F: FnMut(&Dataset) -> Result<(), Error>,
    {
        let mut data = IterData::from(callback);
        let result = unsafe {
            ffi::zfs_iter_bookmarks(self.handle.as_ptr(), iter_callback::<F>, data.as_mut_ptr())
        };

        // Check if the callback set an error.
        if let Some(error) = data.error {
            return Err(error);
        }

        // Check for iteration failures. Unlike the other iterators, this
        // returns an errno.
        if result != 0 {
            return Err(std::io::Error::from_raw_os_error(result).into());
        }

        Ok(())
    }

    /// Iterate over everything that depends on this dataset, whether directly or
    /// otherwise. For snapshots, this includes clones, their snapshots, clones
    /// of those snapshots, and so on.
    pub fn iter_dependents<F>(
        &self,
        lzh: &LibHandle,
        allow_recursion: bool,
        callback: F,
    ) -> Result<(), Error>
    where
        F: FnMut(&Dataset) -> Result<(), Error>,
    {
        let mut data = IterData::from(callback);
        let result = unsafe {
            ffi::zfs_iter_dependents(
                self.handle.as_ptr(),
                if allow_recursion { 1 } else { 0 },
                iter_callback::<F>,
                data.as_mut_ptr(),
            )
        };

        // Check if the callback set an error.
        if let Some(error) = data.error {
            return Err(error);
        }

        // Check for iteration failures.
        if result != 0 {
            return Err(lzh.libzfs_error().into());
        }

        Ok(())
    }

    /// Get the canmount property of this dataset.
    pub fn get_canmount(&self) -> Option<String> {
        self.get_property(ffi::ZFS_PROP_CANMOUNT)
    }

    /// Get the mountpoint property of this dataset.
    pub fn get_mountpoint_property(&self) -> Option<String> {
        self.get_property(ffi::ZFS_PROP_MOUNTPOINT)
    }

    /// Get a ZFS property for this dataset.
    fn get_property(&self, prop: c_int) -> Option<String> {
        const PROP_BUF_SIZE: usize = 1024;
        let mut buf = vec![0u8; PROP_BUF_SIZE];
        let result = unsafe {
            ffi::zfs_prop_get(
                self.handle.as_ptr(),
                prop,
                buf.as_mut_ptr() as *mut std::os::raw::c_char,
                PROP_BUF_SIZE,
                ptr::null_mut(),
                ptr::null_mut(),
                0,
                0,
            )
        };
        if result == 0 {
            if let Some(null_pos) = buf.iter().position(|&x| x == 0) {
                buf.truncate(null_pos);
            }
            String::from_utf8(buf).ok()
        } else {
            None
        }
    }

    /// Get a numeric ZFS property for this dataset.
    fn get_numeric_property(&self, prop: c_int) -> Option<u64> {
        let mut value: u64 = 0;
        let result = unsafe {
            ffi::zfs_prop_get_numeric(
                self.handle.as_ptr(),
                prop,
                &mut value as *mut u64,
                ptr::null_mut(),
                ptr::null_mut(),
                0,
            )
        };
        if result == 0 { Some(value) } else { None }
    }

    /// Get a specific ZFS user property for this dataset.
    fn get_user_property(&self, prop_name: &str, allow_inherited: bool) -> Option<String> {
        let prop_cstr = match CString::new(prop_name) {
            Ok(cstr) => cstr,
            Err(_) => return None,
        };

        let user_props = unsafe { ffi::zfs_get_user_props(self.handle.as_ptr()) };
        if user_props.is_null() {
            // This should never happen.
            return None;
        }

        // User properties are stored as an nvlist of nvlists.
        let mut prop_nvlist_ptr: *mut ffi::NvList = ptr::null_mut();
        let result = unsafe {
            ffi::nvlist_lookup_nvlist(
                user_props,
                prop_cstr.as_ptr(),
                &mut prop_nvlist_ptr as *mut *mut ffi::NvList,
            )
        };

        if result != 0 || prop_nvlist_ptr.is_null() {
            // No entry for this user property.
            return None;
        }

        if !allow_inherited {
            let own_name = match self.get_name() {
                Some(n) => n.to_string(),
                None => return None,
            };
            let source_cstr = CString::new("source").unwrap();
            let mut source_ptr: *mut std::os::raw::c_char = ptr::null_mut();
            let result = unsafe {
                ffi::nvlist_lookup_string(
                    prop_nvlist_ptr,
                    source_cstr.as_ptr(),
                    &mut source_ptr as *mut *mut std::os::raw::c_char,
                )
            };
            if result != 0 || source_ptr.is_null() {
                return None;
            }
            let source = unsafe { CStr::from_ptr(source_ptr) }.to_string_lossy();
            if source != own_name && source != "$recvd" {
                return None;
            }
        }

        // The property is stored under the aptly-named "value" name.
        let value_cstr = CString::new("value").unwrap();
        let mut value_ptr: *mut std::os::raw::c_char = ptr::null_mut();
        let result = unsafe {
            ffi::nvlist_lookup_string(
                prop_nvlist_ptr,
                value_cstr.as_ptr(),
                &mut value_ptr as *mut *mut std::os::raw::c_char,
            )
        };

        if result != 0 || value_ptr.is_null() {
            // This should never happen.
            return None;
        }

        let cstr = unsafe { CStr::from_ptr(value_ptr) };
        let value_str = cstr.to_string_lossy().to_string();
        // TODO: Can this '-' ever be a legitimate value?
        if !value_str.is_empty() && value_str != "-" {
            Some(value_str)
        } else {
            None
        }
    }

    /// Set a ZFS property for this dataset.
    fn set_property(&self, lzh: &LibHandle, prop_name: &str, value: &str) -> Result<(), Error> {
        let prop_cstr =
            CString::new(prop_name).map_err(|_| Error::invalid_prop(prop_name, value))?;
        let value_cstr = CString::new(value).map_err(|_| Error::invalid_prop(prop_name, value))?;
        let result = unsafe {
            ffi::zfs_prop_set(
                self.handle.as_ptr(),
                prop_cstr.as_ptr(),
                value_cstr.as_ptr(),
            )
        };
        if result != 0 {
            return Err(lzh.libzfs_error().into());
        }
        Ok(())
    }

    /// Clone a dataset from an existing snapshot.
    pub fn clone(
        &self,
        lzh: &LibHandle,
        name: &DatasetName,
        properties: Option<&NvList>,
    ) -> Result<(), Error> {
        let props_ptr = properties.map_or(ptr::null_mut(), |p| p.as_nvlist_ptr());
        let result = unsafe { ffi::zfs_clone(self.handle.as_ptr(), name.as_ptr(), props_ptr) };
        if result != 0 {
            return Err(lzh.libzfs_error().into());
        }
        Ok(())
    }
}

impl Drop for Dataset {
    fn drop(&mut self) {
        unsafe {
            ffi::zfs_close(self.handle.as_ptr());
        }
    }
}

/// Helper struct to pass both a closure and error state to libzfs iterator
/// callbacks.
struct IterData<F> {
    callback: F,
    error: Option<Error>,
}

impl<F> IterData<F>
where
    F: FnMut(&Dataset) -> Result<(), Error>,
{
    pub fn from(callback: F) -> Self {
        IterData {
            callback,
            error: None,
        }
    }

    pub fn as_mut_ptr(&mut self) -> *mut c_void {
        self as *mut IterData<F> as *mut c_void
    }
}

/// What we need to know about a snapshot in order to destroy it.
struct SnapshotStatus {
    name: String,
    created_txg: u64,
    /// Whether there is a hold on the snapshot (see zfs-hold(8)).
    held: bool,
    /// The names of filesystems cloned from the snapshot, oldest first.
    clones: Vec<String>,
}

impl SnapshotStatus {
    fn new(lzh: &LibHandle, snapshot: &Dataset) -> Result<Self, Error> {
        let name = snapshot.get_raw_name();
        let mut clones = Vec::new();
        snapshot.iter_dependents(lzh, false, |dependent| {
            if dependent.get_property(ffi::ZFS_PROP_ORIGIN).as_ref() == Some(&name) {
                clones.push((dependent.get_created_txg(), dependent.get_raw_name()));
            }
            Ok(())
        })?;
        clones.sort();
        Ok(Self {
            name,
            created_txg: snapshot.get_created_txg(),
            held: snapshot.get_numeric_property(ffi::ZFS_PROP_USERREFS) != Some(0),
            clones: clones.into_iter().map(|(_, name)| name).collect(),
        })
    }
}

/// Choose which clones to promote, in order, and remove the snapshots that will
/// move to them. Returns each clone along with those snapshots. Snapshots must be
/// sorted oldest to newest.
fn take_clones_to_promote(
    root: &DatasetName,
    snapshots: &mut Vec<SnapshotStatus>,
) -> Vec<(String, Vec<SnapshotStatus>)> {
    let mut to_promote = Vec::new();
    for only_boot_environments in [true, false] {
        let found = snapshots
            .iter()
            .enumerate()
            .rev()
            .find_map(|(i, snapshot)| {
                let mut clones = snapshot.clones.iter();
                let clone = clones.find(|c| !only_boot_environments || is_child(root, c))?;
                Some((i, clone.clone()))
            });
        if let Some((index, clone)) = found {
            to_promote.push((clone, snapshots.drain(..=index).collect()));
        }
    }
    to_promote
}

/// Check that a clone's existing snapshot doesn't share a name with any of those
/// that will move to it, since ZFS won't promote the clone in that case.
fn check_snapshot_conflict(
    root: &DatasetName,
    moving: &[SnapshotStatus],
    existing: &str,
) -> Result<(), Error> {
    let short_name = |name: &str| name.rsplit_once('@').map(|(_, s)| s.to_string());
    match moving
        .iter()
        .find(|s| short_name(&s.name) == short_name(existing))
    {
        Some(snapshot) => Err(Error::SnapshotConflict {
            name: relative_name(root, &snapshot.name),
            existing: relative_name(root, existing),
        }),
        None => Ok(()),
    }
}

/// Whether a dataset is directly beneath the boot environment root.
fn is_child(root: &DatasetName, name: &str) -> bool {
    name.rsplit_once('/')
        .is_some_and(|(parent, _)| parent == root.to_string())
}

/// Check that we are allowed (and able) to destroy the snapshots that are newer
/// than the target of a rollback.
fn check_newer_snapshots(
    root: &DatasetName,
    target: &str,
    newer: &[SnapshotStatus],
    destroy_snapshots: bool,
) -> Result<(), Error> {
    if !destroy_snapshots && !newer.is_empty() {
        return Err(Error::HasNewerSnapshots {
            name: target.to_string(),
            snapshots: newer.iter().map(|s| relative_name(root, &s.name)).collect(),
        });
    }
    for snapshot in newer {
        let name = relative_name(root, &snapshot.name);
        if !snapshot.clones.is_empty() {
            let clones = snapshot.clones.iter();
            return Err(Error::HasClones {
                name,
                clones: clones.map(|clone| relative_name(root, clone)).collect(),
            });
        }
        if snapshot.held {
            return Err(Error::SnapshotHeld { name });
        }
    }
    Ok(())
}

/// Shorten the name of a boot environment or snapshot to the form we use on the
/// command line. Other datasets are left as-is.
fn relative_name(root: &DatasetName, name: &str) -> String {
    let prefix = format!("{}/", root.to_string());
    name.strip_prefix(&prefix).unwrap_or(name).to_string()
}

/// C-style callback that can be passed to libzfs iterator functions.
///
/// SAFETY: This function assumes that the data is valid IterData.
extern "C" fn iter_callback<F>(
    zhp: *mut ffi::ZfsHandle,
    data: *mut std::os::raw::c_void,
) -> std::os::raw::c_int
where
    F: FnMut(&Dataset) -> Result<(), Error>,
{
    if data.is_null() || zhp.is_null() {
        return 1;
    }
    let iter_data = unsafe { &mut *(data as *mut IterData<F>) };
    let dataset = unsafe { Dataset::from_ptr(zhp) };

    match (iter_data.callback)(&dataset) {
        Ok(()) => 0, // Continue iteration
        Err(e) => {
            iter_data.error = Some(e);
            1 // Stop iteration
        }
    }
}

/// Safe wrapper for zpool operations.
struct Zpool {
    handle: ptr::NonNull<ffi::ZpoolHandle>,
}

impl Zpool {
    /// Open a zpool by name.
    pub fn open(lzh: &LibHandle, name: &DatasetName) -> Result<Self, Error> {
        let handle = unsafe { ffi::zpool_open(lzh.as_ptr(), name.as_ptr()) };
        if handle.is_null() {
            return Err(lzh.libzfs_error().into());
        }
        Ok(Zpool {
            handle: unsafe { ptr::NonNull::new_unchecked(handle) },
        })
    }

    /// Get a zpool property.
    pub fn get_property(&self, prop: c_int) -> Option<String> {
        const PROP_BUF_SIZE: usize = 1024;
        let mut buf = vec![0u8; PROP_BUF_SIZE];
        let result = unsafe {
            ffi::zpool_get_prop(
                self.handle.as_ptr(),
                prop,
                buf.as_mut_ptr() as *mut std::os::raw::c_char,
                PROP_BUF_SIZE,
                ptr::null_mut(),
                0,
            )
        };
        if result == 0 {
            if let Some(null_pos) = buf.iter().position(|&x| x == 0) {
                buf.truncate(null_pos);
            }
            String::from_utf8(buf).ok()
        } else {
            None
        }
    }

    /// Get the bootfs property (which dataset boots by default).
    pub fn get_bootfs(&self) -> Option<DatasetName> {
        match self.get_property(ffi::ZPOOL_PROP_BOOTFS) {
            Some(fs) => DatasetName::new(&fs).map_or(None, |ds| Some(ds)),
            None => None,
        }
    }

    /// Set the bootfs property (which dataset boots by default).
    pub fn set_bootfs(&self, lzh: &LibHandle, dataset: &DatasetName) -> Result<(), Error> {
        self.set_property(lzh, "bootfs", &dataset.to_string())
    }

    /// Get the "previous bootfs" (used for temporary activation).
    ///
    /// This will find it even if it has been renamed outside of beadm, provided
    /// it still has the same parent.
    pub fn get_previous_bootfs(&self, lzh: &LibHandle) -> Result<Option<DatasetName>, Error> {
        let Some(name) = self
            .get_user_property(PREVIOUS_BOOTFS_PROP)
            .and_then(|name| DatasetName::new(&name).ok())
        else {
            return Ok(None);
        };

        // Older versions of beadm only save the name, so ignore the GUID if it
        // was saved for a different one.
        let guid = self
            .get_user_property(PREVIOUS_BOOTFS_ID_PROP)
            .and_then(|value| {
                let (guid, saved_name) = value.split_once(' ')?;
                guid.parse::<u64>()
                    .ok()
                    .filter(|_| saved_name == name.to_string())
            });
        let Some(guid) = guid else {
            return Ok(Some(name));
        };

        let mut renamed = None;
        let parent = name.parent().map(|path| Dataset::filesystem(lzh, &path));
        if let Some(Ok(parent)) = parent {
            parent.iter_filesystems(lzh, |dataset| {
                if dataset.get_guid() == guid {
                    renamed = dataset.get_name();
                }
                Ok(())
            })?;
        }
        Ok(Some(renamed.unwrap_or(name)))
    }

    /// Set the "previous bootfs" (used for temporary activation).
    pub fn set_previous_bootfs(&self, lzh: &LibHandle, dataset: &DatasetName) -> Result<(), Error> {
        let guid = Dataset::filesystem(lzh, dataset)?.get_guid();
        self.set_property(
            lzh,
            PREVIOUS_BOOTFS_ID_PROP,
            &format!("{} {}", guid, dataset.to_string()),
        )?;
        self.set_property(lzh, PREVIOUS_BOOTFS_PROP, &dataset.to_string())
    }

    /// Clear the "previous bootfs" (used for temporary activation).
    pub fn clear_previous_bootfs(&self, lzh: &LibHandle) -> Result<(), Error> {
        self.set_property(lzh, PREVIOUS_BOOTFS_PROP, "")?;
        self.set_property(lzh, PREVIOUS_BOOTFS_ID_PROP, "")
    }

    /// Get a user property, if it is set.
    fn get_user_property(&self, prop: &str) -> Option<String> {
        const PROP_BUF_SIZE: usize = 1024;
        let prop = CString::new(prop).unwrap();
        let mut buf = vec![0u8; PROP_BUF_SIZE];
        let result = unsafe {
            ffi::zpool_get_userprop(
                self.handle.as_ptr(),
                prop.as_ptr(),
                buf.as_mut_ptr() as *mut std::os::raw::c_char,
                PROP_BUF_SIZE,
                ptr::null_mut(), // Don't need source info
            )
        };
        if result != 0 {
            return None;
        }
        let value = CStr::from_bytes_until_nul(&buf).ok()?.to_str().ok()?;
        (!value.is_empty() && value != "-").then(|| value.to_string())
    }

    /// Set a zpool property.
    fn set_property(&self, lzh: &LibHandle, prop: &str, value: &str) -> Result<(), Error> {
        let prop = CString::new(prop).unwrap();
        let value = CString::new(value).unwrap();
        let result =
            unsafe { ffi::zpool_set_prop(self.handle.as_ptr(), prop.as_ptr(), value.as_ptr()) };
        if result != 0 {
            Err(lzh.libzfs_error().into())
        } else {
            Ok(())
        }
    }
}

impl Drop for Zpool {
    fn drop(&mut self) {
        unsafe {
            ffi::zpool_close(self.handle.as_ptr());
        }
    }
}

// Convenience type for already-validated ZFS dataset names that can be passed
// directly to the FFI layer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatasetName {
    inner: CString,
}

impl DatasetName {
    fn new(name: &str) -> Result<Self, Error> {
        validate_dataset_name(name)?;
        Ok(Self {
            inner: CString::new(name).unwrap(),
        })
    }

    pub fn append(&self, child: &str) -> Result<Self, Error> {
        validate_component(child, true)?;
        let mut v = Vec::from(self.inner.to_bytes());
        v.push('/' as u8);
        v.append(&mut Vec::from(child));
        // We know all components are valid at this point, it is safe to skip
        // UTF-8 and nul-byte checks.
        unsafe { Self::from_vec_unchecked(v) }
    }

    pub fn snapshot(&self, name: &str) -> Result<Self, Error> {
        validate_component(name, false)?;
        let mut v = Vec::from(self.inner.to_bytes());
        v.push('@' as u8);
        v.append(&mut Vec::from(name));
        // We know all components are valid at this point, it is safe to skip
        // UTF-8 and nul-byte checks.
        unsafe { Self::from_vec_unchecked(v) }
    }

    /// Generate a snapshot with an auto-generated timestamp-based name.
    pub fn generate_snapshot(&self) -> Result<Self, Error> {
        let snapshot_name = generate_snapshot_name();
        self.snapshot(&snapshot_name)
    }

    // Create a dataset name from a byte vector that is known to be (1) UTF-8;
    // and (2) contain no nul bytes.
    unsafe fn from_vec_unchecked(v: Vec<u8>) -> Result<Self, Error> {
        unsafe {
            // Don't trust the caller to have done end-to-end validation.
            validate_dataset_name(str::from_utf8_unchecked(&v))?;
            Ok(Self {
                inner: CString::from_vec_unchecked(v),
            })
        }
    }

    pub fn as_ptr(&self) -> *const c_char {
        self.inner.as_ptr()
    }

    pub fn to_string(&self) -> String {
        // We can safely unwrap here because dataset names are valid UTF-8.
        self.inner.to_str().unwrap().to_string()
    }

    /// Get the pool name (the first component) for the dataset.
    pub fn pool(&self) -> Self {
        let mut v = Vec::from(self.inner.to_bytes());
        for (i, b) in v.iter().enumerate() {
            if *b == ('/' as u8) {
                v.truncate(i);
                break;
            }
        }
        Self {
            // We know there are no nul bytes in either component at this
            // point, so this is safe.
            inner: unsafe { CString::from_vec_unchecked(v) },
        }
    }

    /// Get the "basename" for the dataset, e.g. for `zfs/ROOT/be@snapshot`
    /// this is `be@snapshot`.
    pub fn basename(&self) -> String {
        let name = self.to_string();
        if let Some(slash_pos) = name.rfind('/') {
            name[slash_pos + 1..].to_string()
        } else {
            name
        }
    }

    /// Get the parent of this dataset.
    pub fn parent(&self) -> Option<DatasetName> {
        let name = self.to_string();
        if let Some(index) = name.rfind('/') {
            // This is safe to unwrap() because we've already validated it.
            Some(DatasetName::new(&name[..index]).unwrap())
        } else {
            // No parent (this is a pool root dataset).
            None
        }
    }
}

impl std::str::FromStr for DatasetName {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

// Wraps the libzfs handle to manage its lifetime.
struct LibHandle {
    handle: ptr::NonNull<ffi::LibzfsHandle>,
}

impl LibHandle {
    /// Get a guarded reference to the underlying `libzfs` handle.
    ///
    /// ## Deadlocks
    ///
    /// This function may cause a deadlock if called from a thread that is
    /// already holding the lock. Use with caution.
    ///
    /// ## Panics
    ///
    /// Panics if `libzfs` cannot be initialized, or (maybe) if the handle is
    /// already locked by the current thread.
    pub fn get() -> MutexGuard<'static, Self> {
        // TODO: This would be a hell of a lot safer if ReentrantLock was stable.
        static LZH: LazyLock<Mutex<LibHandle>> = LazyLock::new(|| {
            let handle = unsafe { ffi::libzfs_init() };
            if handle.is_null() {
                panic!("Failed to initialize libzfs");
            }
            Mutex::new(LibHandle {
                handle: unsafe { ptr::NonNull::new_unchecked(handle) },
            })
        });
        // Recover from a poisoned lock rather than propagating the panic. A
        // panic while the guard was held (e.g. in an iterator callback) leaves
        // the libzfs handle itself intact -- it's an opaque pointer we never
        // mutate from Rust -- so poisoning would otherwise turn one failed
        // operation into a permanently dead daemon.
        LZH.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Get the current libzfs error.
    pub fn libzfs_error(&self) -> LibzfsError {
        let errno = unsafe { ffi::libzfs_errno(self.handle.as_ptr()) };
        let desc_ptr = unsafe { ffi::libzfs_error_description(self.handle.as_ptr()) };
        let description = if desc_ptr.is_null() {
            // This should never happen (tm).
            "unknown".to_string()
        } else {
            let cstr = unsafe { CStr::from_ptr(desc_ptr) };
            cstr.to_string_lossy().to_string()
        };
        LibzfsError { errno, description }
    }

    // Get the underlying libzfs handle as a raw pointer.
    pub fn as_ptr(&self) -> *mut ffi::LibzfsHandle {
        self.handle.as_ptr()
    }
}

impl Drop for LibHandle {
    fn drop(&mut self) {
        // This is here for completeness; it's never called when accessing the
        // handle through the LazyLock.
        unsafe {
            ffi::libzfs_fini(self.handle.as_ptr());
        }
    }
}

// SAFETY: Since we have complete control over the lifetime of the underlying
// libzfs handle and serialize access to it, it is safe to send LibHandle
// across threads.
unsafe impl Send for LibHandle {}

/// Surfaces errors from the underlying libzfs library.
#[derive(Debug)]
pub struct LibzfsError {
    pub errno: i32,
    pub description: String,
}

impl std::fmt::Display for LibzfsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.description)
    }
}

impl std::error::Error for LibzfsError {}

/// Wraps an nvlist to manage its lifetime.
struct NvList {
    nvl: ptr::NonNull<ffi::NvList>,
}

impl NvList {
    pub fn new() -> Result<Self, Error> {
        let mut nvl: *mut ffi::NvList = ptr::null_mut();
        let result =
            unsafe { ffi::nvlist_alloc(&mut nvl as *mut *mut ffi::NvList, ffi::NV_UNIQUE_NAME, 0) };
        if result != 0 {
            return Err(std::io::Error::from_raw_os_error(result).into());
        }
        if nvl.is_null() {
            let err: std::io::Error = std::io::ErrorKind::OutOfMemory.into();
            return Err(err.into());
        }
        Ok(NvList {
            nvl: unsafe { ptr::NonNull::new_unchecked(nvl) },
        })
    }

    pub fn from(pairs: &[(&str, &str)]) -> Result<Self, Error> {
        let mut nvl = Self::new()?;
        for (key, value) in pairs {
            nvl.add_string(key, value)?;
        }
        Ok(nvl)
    }

    pub fn add_string(&mut self, name: &str, value: &str) -> Result<(), Error> {
        let name_cstr = CString::new(name).map_err(|_| Error::invalid_prop(name, value))?;
        let value_cstr = CString::new(value).map_err(|_| Error::invalid_prop(name, value))?;
        let result = unsafe {
            ffi::nvlist_add_string(self.nvl.as_ptr(), name_cstr.as_ptr(), value_cstr.as_ptr())
        };
        if result != 0 {
            return Err(std::io::Error::from_raw_os_error(result).into());
        }
        Ok(())
    }

    pub fn add_boolean(&mut self, name: &str) -> Result<(), Error> {
        let name_cstr = CString::new(name).map_err(|_| Error::invalid_prop(name, ""))?;
        let result = unsafe { ffi::nvlist_add_boolean(self.nvl.as_ptr(), name_cstr.as_ptr()) };
        if result != 0 {
            return Err(std::io::Error::from_raw_os_error(result).into());
        }
        Ok(())
    }

    fn as_ptr(&self) -> *mut c_void {
        self.nvl.as_ptr() as *mut c_void
    }

    pub fn as_nvlist_ptr(&self) -> *mut ffi::NvList {
        self.nvl.as_ptr()
    }
}

impl Drop for NvList {
    fn drop(&mut self) {
        unsafe { ffi::nvlist_free(self.nvl.as_ptr()) };
    }
}

/// Format a byte count using the same method as the standard ZFS CLI tools.
pub fn format_zfs_bytes(bytes: u64) -> String {
    // zfs_nicebytes is guaranteed to return something that fits in five bytes.
    const BUF_SIZE: usize = 6;
    let mut buf = vec![0u8; BUF_SIZE];
    unsafe {
        ffi::zfs_nicebytes(
            bytes,
            buf.as_mut_ptr() as *mut std::os::raw::c_char,
            BUF_SIZE,
        );
    }
    // Truncate at the null terminator.
    if let Some(null_pos) = buf.iter().position(|&x| x == 0) {
        buf.truncate(null_pos);
    }
    String::from_utf8(buf).unwrap_or("-".to_string())
}

/// Read a host ID, from `/sys/module/spl/parameters/spl_hostid` if possible
/// (i.e. when on Linux with the ZFS module loaded) or `/etc/hostid` otherwise.
/// `root_dir` can be used to point to a specific root filesystem and disable
/// the kernel module parameter check.
pub fn read_hostid<P: AsRef<Path>>(root_dir: Option<P>) -> Result<Option<u32>, std::io::Error> {
    // Prefer the kernel module parameter for the live system, which will
    // supercede whatever is in /etc/hostid.
    if root_dir.is_none() {
        if let Ok(hostid) = std::fs::read_to_string("/sys/module/spl/parameters/spl_hostid") {
            // Ideally we'd return std::num::ParseIntError, but it's
            // non-constructable.
            return u32::from_str_radix(hostid.trim(), 10)
                .map(Some)
                .map_err(|e| std::io::Error::other(e));
        }
    };
    let path = match root_dir {
        Some(dir) => dir.as_ref().join("etc/hostid"),
        None => PathBuf::from("/etc/hostid"),
    };
    let hostid = match std::fs::read(path) {
        Ok(bytes) => {
            if bytes.len() != 4 {
                return Err(std::io::Error::other("incorrect byte count"));
            }
            Some(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
        }
        Err(_) => None,
    };
    Ok(hostid)
}

/// Get the root ZFS filesystem, if any, from `/proc/mounts`.
fn get_rootfs() -> Result<Option<DatasetName>, Error> {
    let file = File::open("/proc/mounts")?;
    for line in BufReader::new(file).lines() {
        let line = line?;
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() < 3 {
            continue;
        }
        let device = parts[0];
        let mountpoint = parts[1];
        let fstype = parts[2];

        if mountpoint == "/" && fstype != "zfs" {
            // Not running ZFS-on-root at all.
            break;
        }

        if mountpoint == "/" && fstype == "zfs" {
            return DatasetName::new(device).map(|ds| Some(ds));
        }
    }
    Ok(None)
}

// Gets the parent dataset of the active boot environment, provided it exists
// and looks valid.
fn get_active_boot_environment_root() -> Result<Root, Error> {
    // We're looking for a ZFS filesystem layout that looks like the
    // following:
    //
    // 1. A dataset like zroot/ROOT/default mounted at '/' with the
    //    canmount=noauto property set.
    // 2. The parent dataset with mountpoint=none.
    //
    // This parent dataset is the boot environment root.
    let rootfs = match get_rootfs()? {
        Some(fs) => fs,
        None => return Err(Error::NoActiveBootEnvironment),
    };
    let parent = match rootfs.parent() {
        Some(ds) => ds,
        None => return Err(Error::NoActiveBootEnvironment),
    };

    // Check if we have the expected canmount/mountpoint setup.
    let lzh = LibHandle::get();
    let rootfs_ds = Dataset::filesystem(&lzh, &rootfs)?;
    if rootfs_ds.get_canmount() != Some("noauto".to_string()) {
        return Err(Error::invalid_root(&parent.to_string()));
    }
    let parent_ds = Dataset::filesystem(&lzh, &parent)?;
    if parent_ds.get_mountpoint_property() != Some("none".to_string()) {
        return Err(Error::invalid_root(&parent.to_string()));
    }

    Ok(Root::from(parent))
}

/// Whether the filesystem mounted at this path is read-only.
fn is_read_only(path: &Path) -> Result<bool, Error> {
    let c_path = CString::new(path.as_os_str().as_bytes()).map_err(|_| Error::InvalidPath {
        path: path.display().to_string(),
    })?;
    let mut stats = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    if unsafe { libc::statvfs(c_path.as_ptr(), stats.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: statvfs() initializes the struct when it succeeds.
    let stats = unsafe { stats.assume_init() };
    Ok(stats.f_flag & libc::ST_RDONLY != 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Choose clones to promote given snapshots 1, 2, 3, etc. with these clones.
    /// Returns those clones and the names of the snapshots that remain.
    fn choose_clones(clones: &[&[&str]]) -> (Vec<String>, Vec<String>) {
        let root = DatasetName::new("tank/ROOT").unwrap();
        let mut snapshots = clones
            .iter()
            .zip(1..)
            .map(|(clones, txg)| SnapshotStatus {
                name: txg.to_string(),
                created_txg: txg,
                held: false,
                clones: clones.iter().map(|c| c.to_string()).collect(),
            })
            .collect();
        let to_promote = take_clones_to_promote(&root, &mut snapshots)
            .into_iter()
            .map(|(clone, _)| clone)
            .collect();
        (to_promote, snapshots.into_iter().map(|s| s.name).collect())
    }

    #[test]
    fn test_take_clones_to_promote() {
        let (promoted, remaining) = choose_clones(&[&[], &[]]);
        assert!(promoted.is_empty());
        assert_eq!(remaining, ["1", "2"]);

        // The oldest clone of the newest snapshot.
        let (promoted, remaining) =
            choose_clones(&[&["tank/ROOT/a"], &["tank/ROOT/b", "tank/ROOT/c"], &[]]);
        assert_eq!(promoted, ["tank/ROOT/b"]);
        assert_eq!(remaining, ["3"]);
    }

    #[test]
    fn test_take_clones_to_promote_prefers_boot_environments() {
        // From the same snapshot.
        let (promoted, remaining) = choose_clones(&[&["tank/scratch", "tank/ROOT/a"], &[]]);
        assert_eq!(promoted, ["tank/ROOT/a"]);
        assert_eq!(remaining, ["2"]);

        // From an older snapshot, which leaves the other clone's origin behind.
        let (promoted, remaining) = choose_clones(&[
            &["tank/ROOT/a"],
            &["tank/scratch"],
            &["tank/ROOT/a/var"],
            &[],
        ]);
        assert_eq!(promoted, ["tank/ROOT/a", "tank/ROOT/a/var"]);
        assert_eq!(remaining, ["4"]);

        // From a newer snapshot, which takes the other clone's origin with it.
        let (promoted, remaining) = choose_clones(&[&["tank/scratch"], &["tank/ROOT/a"]]);
        assert_eq!(promoted, ["tank/ROOT/a"]);
        assert!(remaining.is_empty());
    }

    #[test]
    fn test_check_snapshot_conflict() {
        let root = DatasetName::new("tank/ROOT").unwrap();
        let snapshot = |txg: u64, name: &str, clones: &[&str]| SnapshotStatus {
            name: name.to_string(),
            created_txg: txg,
            held: false,
            clones: clones.iter().map(|c| c.to_string()).collect(),
        };
        let mut snapshots = vec![
            snapshot(1, "tank/ROOT/x@older", &[]),
            snapshot(2, "tank/ROOT/x@origin", &["tank/ROOT/a"]),
            snapshot(3, "tank/ROOT/x@newer", &[]),
        ];
        let promoted = take_clones_to_promote(&root, &mut snapshots);
        let [(clone, moving)] = promoted.as_slice() else {
            panic!("expected one clone");
        };
        assert_eq!(clone, "tank/ROOT/a");

        for name in ["older", "origin"] {
            let existing = format!("tank/ROOT/a@{name}");
            let err = check_snapshot_conflict(&root, moving, &existing).unwrap_err();
            assert_eq!(
                err.to_string(),
                format!(
                    "Snapshot 'x@{name}' cannot be moved to a clone because 'a@{name}' already exists"
                )
            );
        }

        // Snapshots that stay behind can't conflict.
        for existing in ["tank/ROOT/a@newer", "tank/ROOT/a@other"] {
            assert!(check_snapshot_conflict(&root, moving, existing).is_ok());
        }
    }

    #[test]
    fn test_check_newer_snapshots() {
        let root = DatasetName::new("tank/ROOT").unwrap();
        let usage = |name: &str, held: bool, clones: &[&str]| SnapshotStatus {
            name: format!("tank/ROOT/default@{name}"),
            created_txg: 1,
            held,
            clones: clones.iter().map(|c| c.to_string()).collect(),
        };
        let check = |newer: &[SnapshotStatus], destroy_snapshots| {
            check_newer_snapshots(&root, "default@1", newer, destroy_snapshots)
                .map_err(|err| err.to_string())
        };

        assert_eq!(check(&[], false), Ok(()));
        assert_eq!(check(&[], true), Ok(()));

        let newer = [usage("2", false, &[]), usage("3", false, &[])];
        assert_eq!(
            check(&newer, false).unwrap_err(),
            "Cannot roll back to 'default@1' without destroying newer snapshots: default@2, default@3"
        );
        assert_eq!(check(&newer, true), Ok(()));

        let cloned = [
            usage("2", false, &[]),
            usage("3", false, &["tank/ROOT/new"]),
        ];
        assert_eq!(
            check(&cloned, true).unwrap_err(),
            "Snapshot 'default@3' cannot be destroyed because it has clones: new"
        );
        assert_eq!(
            check(&[usage("2", true, &[])], true).unwrap_err(),
            "Snapshot 'default@2' is held and cannot be destroyed"
        );
    }

    #[test]
    fn test_dataset_name_pool() {
        let name = DatasetName::new("rpool/ROOT/default").unwrap();
        assert_eq!(name.pool().to_string(), "rpool");

        let name = DatasetName::new("tank/data/projects").unwrap();
        assert_eq!(name.pool().to_string(), "tank");

        let name = DatasetName::new("simple").unwrap();
        assert_eq!(name.pool().to_string(), "simple");
    }

    #[test]
    fn test_dataset_name_basename() {
        assert_eq!(DatasetName::new("pool").unwrap().basename(), "pool");
        assert_eq!(
            DatasetName::new("rpool/ROOT/default").unwrap().basename(),
            "default"
        );
        assert_eq!(
            DatasetName::new("rpool/ROOT/default@backup")
                .unwrap()
                .basename(),
            "default@backup"
        );
        assert_eq!(
            DatasetName::new("simple@snap").unwrap().basename(),
            "simple@snap"
        );
    }

    #[test]
    fn test_dataset_name_append_and_snapshot() {
        // Test append() method
        let base = DatasetName::new("pool").unwrap();
        let child = base.append("data").unwrap();
        assert_eq!(child.to_string(), "pool/data");

        let grandchild = child.append("projects").unwrap();
        assert_eq!(grandchild.to_string(), "pool/data/projects");

        // Test snapshot() method
        let snap = base.snapshot("backup").unwrap();
        assert_eq!(snap.to_string(), "pool@backup");

        let child_snap = grandchild.snapshot("2023-12-01").unwrap();
        assert_eq!(child_snap.to_string(), "pool/data/projects@2023-12-01");

        // Test error cases - cannot append to a snapshot
        let snapshot = DatasetName::new("pool/dataset@snap").unwrap();
        assert!(snapshot.append("child").is_err());

        // Test error cases - cannot create snapshot of a snapshot
        assert!(snapshot.snapshot("another").is_err());

        // Test validation still works
        assert!(base.append("").is_err()); // empty component
        assert!(base.append("invalid name").is_err()); // space in name
        assert!(base.snapshot("").is_err()); // empty snapshot name
        assert!(base.snapshot("invalid name").is_err()); // space in snapshot name
    }

    #[test]
    fn test_dataset_parent() {
        assert_eq!(DatasetName::new("rpool").unwrap().parent(), None);
        assert_eq!(
            DatasetName::new("rpool/ROOT/default")
                .unwrap()
                .parent()
                .unwrap()
                .to_string(),
            "rpool/ROOT"
        );
        assert_eq!(
            DatasetName::new("rpool/ROOT/default@backup")
                .unwrap()
                .parent()
                .unwrap()
                .to_string(),
            "rpool/ROOT"
        );
    }

    #[test]
    fn test_libzfs_error() {
        let libzfs_err = LibzfsError {
            errno: ffi::EZFS_NOENT,
            description: "no such pool or dataset".to_string(),
        };
        let err: Error = libzfs_err.into();
        assert_eq!(format!("{}", err), "no such pool or dataset");
    }

    #[test]
    fn test_read_hostid() {
        let cases = [
            (vec![0x0c, 0xb1, 0xba, 0x00], "0x00bab10c".to_string()), // ZFSBootMenu
            (vec![0x00, 0x00, 0x00, 0x00], "0x00000000".to_string()),
            (vec![0xff, 0xff, 0xff, 0xff], "0xffffffff".to_string()),
            (vec![0xef, 0xbe, 0xad, 0xde], "0xdeadbeef".to_string()), // zgenhostid(8)
        ];

        for (bytes, expected) in cases {
            // Set up a temporary directory that looks like a root filesystem
            // with an /etc/hostid file.
            let temp_dir = tempfile::TempDir::new().unwrap();
            let temp_root_dir = temp_dir.path();
            std::fs::create_dir(temp_root_dir.join("etc")).unwrap();
            let temp_hostid = temp_root_dir.join("etc/hostid");
            std::fs::write(&temp_hostid, &bytes).unwrap();

            let hostid = read_hostid(Some(temp_root_dir))
                .expect(&format!("Failed to read hostid for case: {}", expected))
                .map(|hostid| format!("0x{:08x}", hostid))
                .unwrap();
            assert_eq!(hostid, expected);
        }

        // Test with non-existent file
        assert_eq!(
            read_hostid(Some("/path/that/does/not/exist")).unwrap(),
            None
        );

        // Test with an invalid hostid file.
        let temp_dir = tempfile::TempDir::new().unwrap();
        let temp_root_dir = temp_dir.path();
        std::fs::create_dir(temp_root_dir.join("etc")).unwrap();
        let temp_hostid = temp_root_dir.join("etc/hostid");
        std::fs::write(&temp_hostid, vec![0x00]).unwrap();
        assert!(read_hostid(Some(temp_root_dir)).is_err());
    }

    #[test]
    fn test_is_read_only() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        assert!(!is_read_only(temp_dir.path()).unwrap());
        assert!(is_read_only(Path::new("/path/that/does/not/exist")).is_err());
    }

    #[test]
    fn test_nvlist() {
        assert!(
            NvList::from(&[
                ("canmount", "noauto"),
                ("mountpoint", "none"),
                ("compression", "lz4"),
            ])
            .is_ok()
        );
        assert!(NvList::from(&[("invalid\0key", "value")]).is_err());
        assert!(NvList::from(&[("key", "invalid\0value")]).is_err());
    }

    #[test]
    fn test_format_zfs_bytes() {
        // We're technically just testing a ZFS library function here, but
        // these are useful to have in case we ever need to write an
        // independent implementation.

        // Boundary values.
        assert_eq!(format_zfs_bytes(0), "0B");
        assert_eq!(format_zfs_bytes(u64::MAX), "16.0E");

        // Verify no decimal places for exact order of magnitude values.
        assert_eq!(format_zfs_bytes(1024), "1K");
        assert_eq!(format_zfs_bytes(1_048_576), "1M");
        assert_eq!(format_zfs_bytes(1_073_741_824), "1G");
        assert_eq!(format_zfs_bytes(1_099_511_627_776), "1T");
        assert_eq!(format_zfs_bytes(1_125_899_906_842_624), "1P");
        assert_eq!(format_zfs_bytes(1_152_921_504_606_846_976), "1E");

        // Verify for values that need rounding to truncate precision.
        assert_eq!(format_zfs_bytes(10239), "10.0K"); // 9.999K
        assert_eq!(format_zfs_bytes(10289), "10.0K"); // 10.04K
        assert_eq!(format_zfs_bytes(1023), "1023B"); // 0.999K
        assert_eq!(format_zfs_bytes(1025), "1.00K"); // 1.001K
        assert_eq!(format_zfs_bytes(1028), "1.00K"); // 1.004K
        assert_eq!(format_zfs_bytes(1610612736), "1.50G"); // 1.5G exactly

        // Test 5-character formatting limit edge cases.
        assert_eq!(format_zfs_bytes(10_234_880), "9.76M");
        assert_eq!(format_zfs_bytes(102_348_800), "97.6M");
        assert_eq!(format_zfs_bytes(1_023_488_000), "976M");
    }
}

// libzfs FFI bindings
//
// Using bindgen or a separate -sys crate is the "correct" way to do this, but
// it significantly complicates the build process for this crate for little
// benefit. Although libzfs is, in theory, an unstable API, in practice the
// constants referenced here have been stable for almost 20 years, as have most
// of the function signatures.
mod ffi {
    use std::os::raw::{c_char, c_int, c_uint, c_void};

    // Opaque handle types matching libzfs
    #[repr(C)]
    pub struct LibzfsHandle {
        _opaque: [u8; 0],
    }

    #[repr(C)]
    pub struct ZfsHandle {
        _opaque: [u8; 0],
    }

    #[repr(C)]
    pub struct ZpoolHandle {
        _opaque: [u8; 0],
    }

    #[repr(C)]
    pub struct NvList {
        _opaque: [u8; 0],
    }

    // ZFS type constants from sys/fs/zfs.h
    pub const ZFS_TYPE_FILESYSTEM: c_int = 1 << 0;
    pub const ZFS_TYPE_SNAPSHOT: c_int = 1 << 1;

    // ZFS property constants from sys/fs/zfs.h
    pub const ZFS_PROP_CREATION: c_int = 1;
    pub const ZFS_PROP_USED: c_int = 2;
    pub const ZFS_PROP_ORIGIN: c_int = 7;
    pub const ZFS_PROP_MOUNTPOINT: c_int = 13;
    pub const ZFS_PROP_CREATETXG: c_int = 26;
    pub const ZFS_PROP_CANMOUNT: c_int = 28;
    pub const ZFS_PROP_GUID: c_int = 42;
    pub const ZFS_PROP_USERREFS: c_int = 52;

    // ZPool property constants from sys/fs/zfs.h
    pub const ZPOOL_PROP_BOOTFS: c_int = 7;

    // NvList constants
    pub const NV_UNIQUE_NAME: c_uint = 0x1;

    // ZFS property type (placeholder - we'd need to define proper enum)
    pub type ZfsProp = c_int;
    pub type ZpoolProp = c_int;

    // Rename flags structure matching libzfs.h, where the flags are single-bit
    // fields sharing one unsigned int.
    #[repr(C)]
    pub struct RenameFlags {
        bits: c_uint,
    }

    #[allow(dead_code)]
    impl RenameFlags {
        pub const RECURSIVE: Self = Self { bits: 1 << 0 };
        pub const NOUNMOUNT: Self = Self { bits: 1 << 1 };
        pub const FORCEUNMOUNT: Self = Self { bits: 1 << 2 };
    }

    // The subset of error codes in libzfs.h we pay special attention to.
    pub const EZFS_EEXIST: c_int = 2008;
    pub const EZFS_NOENT: c_int = 2009;

    unsafe extern "C" {
        // Library initialization
        pub fn libzfs_init() -> *mut LibzfsHandle;
        pub fn libzfs_fini(hdl: *mut LibzfsHandle);

        // Error handling
        pub fn libzfs_errno(hdl: *mut LibzfsHandle) -> c_int;
        pub fn libzfs_error_description(hdl: *mut LibzfsHandle) -> *const c_char;

        // Dataset handle management
        pub fn zfs_open(
            hdl: *mut LibzfsHandle,
            name: *const c_char,
            types: c_int,
        ) -> *mut ZfsHandle;
        pub fn zfs_close(zhp: *mut ZfsHandle);

        // Dataset operations
        pub fn zfs_create(
            hdl: *mut LibzfsHandle,
            path: *const c_char,
            typ: c_int,
            props: *mut c_void,
        ) -> c_int;

        pub fn zfs_destroy(zhp: *mut ZfsHandle, defer: c_int) -> c_int;
        pub fn zfs_destroy_snaps_nvl(
            hdl: *mut LibzfsHandle,
            snaps: *mut NvList,
            defer: c_int, // boolean_t
        ) -> c_int;

        pub fn zfs_snapshot(
            hdl: *mut LibzfsHandle,
            path: *const c_char,
            recursive: c_int, // boolean_t
            props: *mut NvList,
        ) -> c_int;

        pub fn zfs_clone(zhp: *mut ZfsHandle, target: *const c_char, props: *mut NvList) -> c_int;

        // Mount operations
        pub fn zfs_mount_at(
            zhp: *mut ZfsHandle,
            options: *const c_char,
            flags: c_int,
            mountpoint: *const c_char,
        ) -> c_int;
        pub fn zfs_unmount(zhp: *mut ZfsHandle, mountpoint: *const c_char, flags: c_int) -> c_int;
        pub fn zfs_is_mounted(zhp: *mut ZfsHandle, where_: *mut *mut c_char) -> c_int;

        // Rename operation
        pub fn zfs_rename(zhp: *mut ZfsHandle, target: *const c_char, flags: RenameFlags) -> c_int;

        // Rollback operation (from libzfs_core)
        pub fn lzc_rollback_to(fsname: *const c_char, snapname: *const c_char) -> c_int;

        // Promote operation
        pub fn zfs_promote(zhp: *mut ZfsHandle) -> c_int;

        // Iterator functions
        pub fn zfs_iter_filesystems(
            zhp: *mut ZfsHandle,
            func: extern "C" fn(*mut ZfsHandle, *mut c_void) -> c_int,
            data: *mut c_void,
        ) -> c_int;

        pub fn zfs_iter_bookmarks(
            zhp: *mut ZfsHandle,
            func: extern "C" fn(*mut ZfsHandle, *mut c_void) -> c_int,
            data: *mut c_void,
        ) -> c_int;

        pub fn zfs_iter_snapshots(
            zhp: *mut ZfsHandle,
            simple: c_int,
            func: extern "C" fn(*mut ZfsHandle, *mut c_void) -> c_int,
            data: *mut c_void,
            min_txg: u64,
            max_txg: u64,
        ) -> c_int;

        pub fn zfs_iter_dependents(
            zhp: *mut ZfsHandle,
            allowrecursion: c_int, // boolean_t
            func: extern "C" fn(*mut ZfsHandle, *mut c_void) -> c_int,
            data: *mut c_void,
        ) -> c_int;

        // Property functions
        pub fn zfs_get_name(zhp: *mut ZfsHandle) -> *const c_char;
        pub fn zfs_prop_get(
            zhp: *mut ZfsHandle,
            prop: ZfsProp,
            buf: *mut c_char,
            len: usize,
            source: *mut c_int,
            statbuf: *mut c_char,
            statlen: usize,
            literal: c_int, // boolean_t
        ) -> c_int;
        pub fn zfs_prop_get_numeric(
            zhp: *mut ZfsHandle,
            prop: ZfsProp,
            value: *mut u64,
            source: *mut c_int,
            buf: *mut c_char,
            len: usize,
        ) -> c_int;
        pub fn zfs_get_user_props(zhp: *mut ZfsHandle) -> *mut NvList;
        pub fn zfs_prop_set(
            zhp: *mut ZfsHandle,
            propname: *const c_char,
            propval: *const c_char,
        ) -> c_int;

        // Utility functions
        pub fn zfs_nicebytes(bytes: u64, buf: *mut c_char, len: usize);

        // NvList functions for property management
        pub fn nvlist_alloc(nvlp: *mut *mut NvList, nvflag: c_uint, kmflag: c_int) -> c_int;
        pub fn nvlist_add_boolean(nvl: *mut NvList, name: *const c_char) -> c_int;
        pub fn nvlist_add_string(
            nvl: *mut NvList,
            name: *const c_char,
            val: *const c_char,
        ) -> c_int;
        pub fn nvlist_lookup_string(
            nvl: *mut NvList,
            name: *const c_char,
            val: *mut *mut c_char,
        ) -> c_int;
        pub fn nvlist_lookup_nvlist(
            nvl: *mut NvList,
            name: *const c_char,
            val: *mut *mut NvList,
        ) -> c_int;
        pub fn nvlist_free(nvl: *mut NvList);

        // ZPool functions
        pub fn zpool_open(hdl: *mut LibzfsHandle, name: *const c_char) -> *mut ZpoolHandle;
        pub fn zpool_close(zhp: *mut ZpoolHandle);
        pub fn zpool_get_prop(
            zhp: *mut ZpoolHandle,
            prop: ZpoolProp,
            buf: *mut c_char,
            len: usize,
            source: *mut c_int,
            literal: c_int,
        ) -> c_int;
        pub fn zpool_set_prop(
            zhp: *mut ZpoolHandle,
            prop: *const c_char,
            value: *const c_char,
        ) -> c_int;
        pub fn zpool_get_userprop(
            zhp: *mut ZpoolHandle,
            prop: *const c_char,
            buf: *mut c_char,
            len: usize,
            source: *mut c_int,
        ) -> c_int;
    }
}
