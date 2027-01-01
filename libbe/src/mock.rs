// SPDX-License-Identifier: MPL-2.0

// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, RwLock};

use chrono::Utc;

use super::validation::{validate_be_name, validate_component};
use super::{
    BootEnvironment, Client, Error, Label, MountMode, Root, Snapshot, generate_snapshot_name,
    generate_temp_mountpoint,
};

/// A boot environment client populated with static data that operates
/// entirely in-memory with no side effects.
pub struct EmulatorClient {
    active_root: Root,
    bes: RwLock<Vec<BootEnvironment>>,
    /// All GUIDs used so far, including by destroyed boot environments.
    guids: RwLock<Vec<u64>>,
    properties: Arc<RwLock<HashMap<String, HashMap<String, String>>>>,
}

impl EmulatorClient {
    pub fn new(bes: Vec<BootEnvironment>) -> Self {
        Self {
            active_root: Root::from_str("zfake/ROOT").unwrap(),
            guids: RwLock::new(bes.iter().map(|be| be.guid).collect()),
            bes: RwLock::new(bes),
            properties: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Generate a fake GUID based on the boot environment name
    pub fn generate_guid(be_name: &str) -> u64 {
        let mut hasher = DefaultHasher::new();
        be_name.hash(&mut hasher);
        hasher.finish()
    }

    #[cfg(test)]
    pub fn empty() -> Self {
        Self::new(vec![])
    }

    pub fn sampled() -> Self {
        Self::new(sample_boot_environments())
    }

    /// Get the effective root to use for an operation.
    fn effective_root<'a>(&'a self, root: Option<&'a Root>) -> &'a Root {
        root.unwrap_or(&self.active_root)
    }

    /// Add a new boot environment, provided its name isn't already in use.
    fn add(
        &self,
        bes: &mut Vec<BootEnvironment>,
        be_name: &str,
        root: &Root,
        description: Option<&str>,
        properties: &[String],
        space: u64,
    ) -> Result<(), Error> {
        if find(bes, be_name, root).is_ok() {
            return Err(Error::conflict(be_name));
        }

        let props_map: HashMap<String, String> = super::parse_be_properties(properties)?
            .into_iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();
        if !props_map.is_empty() {
            let key = Self::property_key(root, be_name);
            self.properties.write().unwrap().insert(key, props_map);
        }

        // GUIDs are never reused, even when names are.
        let mut guid = Self::generate_guid(be_name);
        let mut guids = self.guids.write().unwrap();
        while guids.contains(&guid) {
            guid = guid.wrapping_add(1);
        }
        guids.push(guid);

        bes.push(BootEnvironment {
            name: be_name.to_string(),
            root: root.clone(),
            guid,
            description: description.map(|s| s.to_string()),
            auto_snapshot: true,
            mountpoint: None,
            active: false,
            next_boot: false,
            boot_once: false,
            space,
            created: Utc::now().timestamp(),
        });
        Ok(())
    }

    /// Build the key used to track properties for a boot environment.
    ///
    /// Properties are scoped by root (the same way boot environments are), so
    /// the key is the full dataset path rather than the bare name. This avoids
    /// collisions when the same name exists under different roots.
    fn property_key(root: &Root, be_name: &str) -> String {
        format!("{}/{}", root.as_str(), be_name)
    }

    /// Get properties for a boot environment in the active root (for testing).
    #[cfg(test)]
    pub fn get_properties(&self, be_name: &str) -> Option<HashMap<String, String>> {
        let key = Self::property_key(&self.active_root, be_name);
        let props = self.properties.read().unwrap();
        props.get(&key).cloned()
    }
}

/// Find a boot environment by name within a root.
fn find<'a>(
    bes: &'a [BootEnvironment],
    be_name: &str,
    root: &Root,
) -> Result<&'a BootEnvironment, Error> {
    bes.iter()
        .find(|be| be.name == be_name && be.root == *root)
        .ok_or_else(|| Error::not_found(be_name))
}

/// Find a boot environment by name within a root, in order to modify it.
fn find_mut<'a>(
    bes: &'a mut [BootEnvironment],
    be_name: &str,
    root: &Root,
) -> Result<&'a mut BootEnvironment, Error> {
    bes.iter_mut()
        .find(|be| be.name == be_name && be.root == *root)
        .ok_or_else(|| Error::not_found(be_name))
}

/// Find the active boot environment, which may be in any root.
fn find_active(bes: &[BootEnvironment]) -> Result<&BootEnvironment, Error> {
    bes.iter()
        .find(|be| be.active)
        .ok_or(Error::NoActiveBootEnvironment)
}

impl Client for EmulatorClient {
    fn create(
        &self,
        be_name: &str,
        description: Option<&str>,
        source: Option<&Label>,
        properties: &[String],
        root: Option<&Root>,
    ) -> Result<(), Error> {
        let root = self.effective_root(root);
        validate_be_name(be_name, root.as_str())?;

        let mut bes = self.bes.write().unwrap();

        // Clones inherit the space of their source.
        let space = match source {
            Some(Label::Snapshot(name, snapshot)) => {
                // Case #1: beadm create -e EXISTING@SNAPSHOT NAME, which
                // creates the clone from an existing snapshot of a boot
                // environment.

                validate_component(name, true)?;
                validate_component(snapshot, false)?;

                find(&bes, name, root)
                    .map_err(|_| Error::not_found(&format!("{}@{}", name, snapshot)))?
                    .space
            }
            Some(Label::Name(name)) => {
                // Case #2: beadm create -e EXISTING NAME, which creates the
                // clone from a new snapshot of a source boot environment.
                // Validate that src is a valid component (not a path)
                validate_component(name, true)?;

                find(&bes, name, root)?.space
            }
            None => {
                // Case #3: beadm create NAME, which creates the clone from a
                // snapshot of the active boot environment.
                find_active(&bes)?.space
            }
        };

        self.add(&mut bes, be_name, root, description, properties, space)
    }

    fn create_empty(
        &self,
        be_name: &str,
        description: Option<&str>,
        _host_id: Option<&str>,
        properties: &[String],
        root: Option<&Root>,
    ) -> Result<(), Error> {
        let root = self.effective_root(root);
        validate_be_name(be_name, root.as_str())?;
        let mut bes = self.bes.write().unwrap();

        // ZFS datasets consume 8K to start.
        self.add(&mut bes, be_name, root, description, properties, 8192)
    }

    fn destroy(
        &self,
        target: &Label,
        force_unmount: bool,
        snapshots: bool,
        root: Option<&Root>,
    ) -> Result<(), Error> {
        let root = self.effective_root(root);

        match target {
            Label::Name(be_name) => {
                // Destroy a boot environment
                // First, check if the BE exists and validate constraints
                {
                    let bes = self.bes.read().unwrap();
                    let be = find(&bes, be_name, root)?;

                    if be.active {
                        return Err(Error::CannotDestroyActive {
                            name: be.name.to_string(),
                        });
                    }

                    if !force_unmount && be.mountpoint.is_some() {
                        return Err(Error::Mounted {
                            name: be.name.to_string(),
                            mountpoint: be.mountpoint.as_ref().unwrap().display().to_string(),
                        });
                    }
                } // Release the borrow here

                if snapshots {
                    unimplemented!("Mocking does not yet track snapshots");
                }

                // Now we can safely borrow mutably to remove the BE (matching both name and root)
                self.bes
                    .write()
                    .unwrap()
                    .retain(|x| !(x.name == *be_name && x.root == *root));

                // Drop any properties tracked for the destroyed BE.
                let key = Self::property_key(root, be_name);
                self.properties.write().unwrap().remove(&key);

                Ok(())
            }
            Label::Snapshot(be_name, _snapshot_name) => {
                // Destroy a snapshot - for mock implementation, we just validate the BE exists with matching root
                find(&self.bes.read().unwrap(), be_name, root)?;

                // For mock implementation, snapshots are generated on-the-fly
                // so we can't actually destroy them, but we can pretend to succeed
                Ok(())
            }
        }
    }

    fn mount(
        &self,
        be_name: &str,
        mountpoint: Option<&Path>,
        _mode: MountMode,
        root: Option<&Root>,
    ) -> Result<PathBuf, Error> {
        let root = self.effective_root(root);
        let mut bes = self.bes.write().unwrap();

        let be = find(&bes, be_name, root)?;

        // Check if it's already mounted
        if let Some(ref existing) = be.mountpoint {
            if mountpoint.map_or_else(|| false, |mp| mp == existing) {
                // We're already done.
                return Ok(existing.clone());
            }
            return Err(Error::Mounted {
                name: be_name.to_string(),
                mountpoint: existing.display().to_string(),
            });
        }

        let mountpoint = if let Some(mp) = mountpoint {
            // Check if another BE is already mounted at this path
            if bes.iter().any(|other_be| {
                other_be
                    .mountpoint
                    .as_ref()
                    .map_or(false, |existing| existing == mp)
            }) {
                return Err(Error::MountPointInUse {
                    path: mp.display().to_string(),
                });
            }
            mp.to_path_buf()
        } else {
            // Note: this won't actually create the directory.
            generate_temp_mountpoint()
        };

        find_mut(&mut bes, be_name, root)?.mountpoint = Some(mountpoint.clone());
        Ok(mountpoint)
    }

    fn unmount(
        &self,
        target: &str,
        _force: bool,
        root: Option<&Root>,
    ) -> Result<Option<PathBuf>, Error> {
        let root = self.effective_root(root);
        let mut bes = self.bes.write().unwrap();

        // Target can be either a BE name or a mountpoint path (with matching root)
        let be = match bes.iter_mut().find(|be| {
            be.root == *root
                && (be.name == target
                    || be
                        .mountpoint
                        .as_ref()
                        .map_or(false, |mp| mp.display().to_string() == target))
        }) {
            Some(be) => be,
            None => {
                return Err(Error::NotFound {
                    name: target.to_string(),
                });
            }
        };

        if be.active {
            return Err(Error::CannotUnmountActive {
                name: be.name.clone(),
            });
        }

        // Get the mountpoint and unmount
        let mountpoint = be.mountpoint.clone();
        be.mountpoint = None;
        Ok(mountpoint)
    }

    fn hostid(&self, be_name: &str, root: Option<&Root>) -> Result<Option<u32>, Error> {
        let root = self.effective_root(root);
        let bes = self.bes.read().unwrap();

        let be = find(&bes, be_name, root)?;

        // Check if the BE is mounted
        if be.mountpoint.is_none() {
            return Err(Error::NotMounted {
                name: be_name.to_string(),
            });
        }

        // For the mock implementation, return a predictable hostid
        // In a real implementation this would read from the BE's /etc/hostid
        // Return None for BEs with "no-hostid" in the name to test that case
        if be_name.contains("no-hostid") {
            Ok(None)
        } else {
            Ok(Some(0x00deadbeef))
        }
    }

    fn rename(&self, be_name: &str, new_name: &str, root: Option<&Root>) -> Result<(), Error> {
        let root = self.effective_root(root);
        validate_be_name(new_name, root.as_str())?;
        let mut bes = self.bes.write().unwrap();

        find(&bes, be_name, root)?;
        if find(&bes, new_name, root).is_ok() {
            return Err(Error::conflict(new_name));
        }
        find_mut(&mut bes, be_name, root)?.name = new_name.to_string();

        // Move any tracked properties to the new name (within the same root).
        let old_key = Self::property_key(root, be_name);
        let new_key = Self::property_key(root, new_name);
        let mut props = self.properties.write().unwrap();
        if let Some(be_props) = props.remove(&old_key) {
            props.insert(new_key, be_props);
        }

        Ok(())
    }

    fn activate(&self, be_name: &str, temporary: bool, root: Option<&Root>) -> Result<(), Error> {
        let root = self.effective_root(root);
        let mut bes = self.bes.write().unwrap();

        find(&bes, be_name, root)?;

        if temporary {
            // Set temporary activation (boot_once only)
            // Only one BE can have boot_once=true within the same root, and no BE should have next_boot=true when using temporary activation
            for be in bes.iter_mut().filter(|be| be.root == *root) {
                be.boot_once = false;
                be.next_boot = false;
            }
            find_mut(&mut bes, be_name, root)?.boot_once = true;
        } else {
            // Permanent activation - this would normally require a reboot
            // For simulation purposes, we'll set it as the next boot environment
            // Only one BE can have next_boot=true within the same root, and no BE should have boot_once=true
            for be in bes.iter_mut().filter(|be| be.root == *root) {
                be.next_boot = false;
                be.boot_once = false;
            }
            find_mut(&mut bes, be_name, root)?.next_boot = true;
        }

        Ok(())
    }

    fn clear_boot_once(&self, root: Option<&Root>) -> Result<(), Error> {
        let root = self.effective_root(root);
        let mut bes = self.bes.write().unwrap();

        let temporary_be_index = bes.iter().position(|be| be.boot_once && be.root == *root);
        if temporary_be_index.is_none() {
            return Ok(()); // Nothing to clear.
        }

        if let Some(index) = temporary_be_index {
            bes[index].boot_once = false;
        }

        // Since the mock doesn't store the previously-activated boot
        // environment explicitly, we simulate the restoration by finding the
        // *active* boot environment (within the same root) and setting that as next_boot.
        if let Some(active_index) = bes.iter().position(|be| be.active && be.root == *root) {
            bes[active_index].next_boot = true;
        }

        Ok(())
    }

    fn rollback(
        &self,
        be_name: &str,
        _snapshot: &str,
        _destroy_snapshots: bool,
        root: Option<&Root>,
    ) -> Result<(), Error> {
        let root = self.effective_root(root);
        find(&self.bes.read().unwrap(), be_name, root)?;
        unimplemented!("Mocking does not yet track snapshots");
    }

    fn get_boot_environments(&self, root: Option<&Root>) -> Result<Vec<BootEnvironment>, Error> {
        let root = self.effective_root(root);
        Ok(self
            .bes
            .read()
            .unwrap()
            .iter()
            .filter(|be| be.root == *root)
            .cloned()
            .collect())
    }

    fn get_snapshots(&self, be_name: &str, root: Option<&Root>) -> Result<Vec<Snapshot>, Error> {
        let root = self.effective_root(root);
        find(&self.bes.read().unwrap(), be_name, root)?;
        Ok(sample_snapshots(be_name))
    }

    fn snapshot(
        &self,
        source: Option<&Label>,
        _description: Option<&str>,
        root: Option<&Root>,
    ) -> Result<String, Error> {
        let root = self.effective_root(root);
        let (name, snapshot) = match source {
            Some(label) => match label {
                Label::Name(name) => (name.clone(), generate_snapshot_name()),
                Label::Snapshot(name, snapshot) => (name.clone(), snapshot.clone()),
            },
            None => {
                // Form: beadm snapshot (snapshot active BE with auto-generated name)
                let bes = self.bes.read().unwrap();
                let active_be = find_active(&bes)?;
                (active_be.name.clone(), generate_snapshot_name())
            }
        };

        // Ensure the boot environment exists.
        if source.is_some() {
            find(&self.bes.read().unwrap(), &name, root)?;
        }

        // In a real implementation, we would add the snapshot to storage with the
        // description, but for the mock client we just validate and return the name.
        // The description parameter is accepted but ignored in the mock.
        Ok(format!("{}@{}", name, snapshot))
    }

    fn init(&self, pool: &str) -> Result<(), Error> {
        // For the mock implementation, we simply validate the pool name format
        // and simulate success.
        if pool.is_empty() || pool.contains('/') || pool.contains('@') {
            return Err(Error::InvalidName {
                name: pool.to_string(),
                reason: "pool name cannot contain '/' or '@' characters or be empty".to_string(),
            });
        }
        Ok(())
    }

    fn describe(
        &self,
        target: &Label,
        description: &str,
        root: Option<&Root>,
    ) -> Result<(), Error> {
        let root = self.effective_root(root);
        match target {
            Label::Snapshot(name, _snapshot) => {
                // For mock implementation, we can't actually modify snapshots
                // since they're generated on-the-fly, but we validate at least
                // that the boot environment exists with matching root and then pretend to succeed.
                find(&self.bes.read().unwrap(), name, root)?;
                Ok(())
            }
            Label::Name(name) => {
                let mut bes = self.bes.write().unwrap();
                find_mut(&mut bes, name, root)?.description = Some(description.to_string());
                Ok(())
            }
        }
    }

    fn auto_snapshot(&self, name: &str, enabled: bool, root: Option<&Root>) -> Result<(), Error> {
        let root = self.effective_root(root);
        let mut bes = self.bes.write().unwrap();
        find_mut(&mut bes, name, root)?.auto_snapshot = enabled;
        Ok(())
    }

    fn active_root(&self) -> Option<&Root> {
        Some(&self.active_root)
    }
}

fn sample_boot_environments() -> Vec<BootEnvironment> {
    vec![
        BootEnvironment {
            name: "default".to_string(),
            root: Root::from_str("zfake/ROOT").unwrap(),
            guid: EmulatorClient::generate_guid("default"),
            description: None,
            auto_snapshot: true,
            mountpoint: Some(std::path::PathBuf::from("/")),
            active: true,
            next_boot: true,
            boot_once: false,
            space: 950_000_000,  // ~906M
            created: 1623301740, // 2021-06-10 01:09
        },
        BootEnvironment {
            name: "alt".to_string(),
            root: Root::from_str("zfake/ROOT").unwrap(),
            guid: EmulatorClient::generate_guid("alt"),
            description: Some("Testing".to_string()),
            auto_snapshot: true,
            mountpoint: None,
            active: false,
            next_boot: false,
            boot_once: false,
            space: 8192,         // 8K
            created: 1623305460, // 2021-06-10 02:11
        },
    ]
}

fn sample_snapshots(be_name: &str) -> Vec<Snapshot> {
    match be_name {
        "default" => vec![
            Snapshot {
                name: "default@2021-06-10-04:30".to_string(),
                root: Root::from_str("zfake/ROOT").unwrap(),
                description: Some("Automatic snapshot".to_string()),
                space: 404_000,      // 404K
                created: 1623303000, // 2021-06-10 04:30
            },
            Snapshot {
                name: "default@2021-06-10-05:10".to_string(),
                root: Root::from_str("zfake/ROOT").unwrap(),
                description: None,
                space: 404_000,      // 404K
                created: 1623305400, // 2021-06-10 05:10
            },
        ],
        "alt" => vec![Snapshot {
            name: "alt@backup".to_string(),
            root: Root::from_str("zfake/ROOT").unwrap(),
            description: Some("Manual backup".to_string()),
            space: 1024,         // 1K
            created: 1623306000, // 2021-06-10 05:06:40
        }],
        _ => vec![],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(be_name: &str) -> Label {
        Label::Name(be_name.to_string())
    }

    fn get(client: &EmulatorClient, be_name: &str) -> BootEnvironment {
        let bes = client.get_boot_environments(None).unwrap();
        find(&bes, be_name, &client.active_root).unwrap().clone()
    }

    #[test]
    fn test_create() {
        let client = EmulatorClient::sampled();
        let snapshot = Label::from_str("default@2021-06-10-04:30").unwrap();
        let sources = [
            ("from-active", None, "default"),
            ("from-name", Some(name("alt")), "alt"),
            ("from-snapshot", Some(snapshot), "default"),
        ];
        for (be_name, source, expected) in sources {
            client
                .create(be_name, Some("A clone"), source.as_ref(), &[], None)
                .unwrap();
            let created = get(&client, be_name);
            assert_eq!(created.description.as_deref(), Some("A clone"));
            assert_eq!(created.space, get(&client, expected).space);
            assert!(created.auto_snapshot);
        }

        client
            .create_empty("empty", Some("Empty"), None, &[], None)
            .unwrap();
        let created = get(&client, "empty");
        assert_eq!(created.description.as_deref(), Some("Empty"));
        assert_eq!(created.space, 8192);
    }

    #[test]
    fn test_create_errors() {
        let client = EmulatorClient::sampled();
        let before = client.get_boot_environments(None).unwrap();

        let result = client.create("alt", None, None, &[], None);
        assert!(matches!(result, Err(Error::Conflict { name }) if name == "alt"));
        let result = client.create_empty("alt", None, None, &[], None);
        assert!(matches!(result, Err(Error::Conflict { name }) if name == "alt"));
        let result = client.create("invalid name", None, None, &[], None);
        assert!(matches!(result, Err(Error::InvalidName { .. })));
        let result = client.create_empty("invalid name", None, None, &[], None);
        assert!(matches!(result, Err(Error::InvalidName { .. })));

        for source in ["missing", "missing@backup"] {
            let label = Label::from_str(source).unwrap();
            let result = client.create("new", None, Some(&label), &[], None);
            assert!(matches!(result, Err(Error::NotFound { name }) if name == source));
        }
        for source in ["zfake/ROOT/alt", "alt@invalid#name"] {
            let label = Label::from_str(source).unwrap();
            let result = client.create("new", None, Some(&label), &[], None);
            assert!(matches!(result, Err(Error::InvalidName { .. })));
        }
        assert_eq!(client.get_boot_environments(None).unwrap(), before);

        let result = EmulatorClient::empty().create("new", None, None, &[], None);
        assert!(matches!(result, Err(Error::NoActiveBootEnvironment)));
    }

    #[test]
    fn test_properties() {
        let client = EmulatorClient::sampled();
        let props = ["compression=lz4".to_string()];
        let expected = HashMap::from([("compression".to_string(), "lz4".to_string())]);
        client.create("clone", None, None, &props, None).unwrap();
        assert_eq!(client.get_properties("clone").unwrap(), expected);
        client
            .create_empty("empty", None, None, &props, None)
            .unwrap();
        assert_eq!(client.get_properties("empty").unwrap(), expected);

        // Properties follow a boot environment to its new name.
        client.rename("clone", "renamed", None).unwrap();
        assert!(client.get_properties("clone").is_none());
        assert_eq!(client.get_properties("renamed").unwrap(), expected);

        // They don't outlive it.
        client
            .destroy(&name("renamed"), false, false, None)
            .unwrap();
        client.create("renamed", None, None, &[], None).unwrap();
        assert!(client.get_properties("renamed").is_none());

        let props = ["canmount=on".to_string()];
        let result = client.create("new", None, None, &props, None);
        assert!(matches!(result, Err(Error::InvalidProp { .. })));
        let result = client.create_empty("new", None, None, &props, None);
        assert!(matches!(result, Err(Error::InvalidProp { .. })));
    }

    #[test]
    fn test_destroy() {
        let client = EmulatorClient::sampled();
        let result = client.destroy(&name("default"), true, false, None);
        assert!(matches!(result, Err(Error::CannotDestroyActive { name }) if name == "default"));

        client
            .mount("alt", None, MountMode::ReadWrite, None)
            .unwrap();
        let result = client.destroy(&name("alt"), false, false, None);
        assert!(matches!(result, Err(Error::Mounted { name, .. }) if name == "alt"));
        client.destroy(&name("alt"), true, false, None).unwrap();
        assert_eq!(client.get_boot_environments(None).unwrap().len(), 1);

        let result = client.destroy(&name("alt"), false, false, None);
        assert!(matches!(result, Err(Error::NotFound { name }) if name == "alt"));
    }

    #[test]
    fn test_mount_and_unmount() {
        let client = EmulatorClient::sampled();
        client.create("other", None, None, &[], None).unwrap();
        let mount = |be_name: &str, mountpoint: &str| {
            client.mount(
                be_name,
                Some(Path::new(mountpoint)),
                MountMode::ReadWrite,
                None,
            )
        };

        assert_eq!(mount("alt", "/mnt").unwrap(), Path::new("/mnt"));
        assert_eq!(get(&client, "alt").mountpoint, Some(PathBuf::from("/mnt")));
        // Repeating this has no effect, but the mountpoint can't be changed.
        assert_eq!(mount("alt", "/mnt").unwrap(), Path::new("/mnt"));
        let result = mount("alt", "/other");
        assert!(matches!(result, Err(Error::Mounted { mountpoint, .. }) if mountpoint == "/mnt"));
        let result = mount("other", "/mnt");
        assert!(matches!(result, Err(Error::MountPointInUse { path }) if path == "/mnt"));
        let result = mount("missing", "/mnt");
        assert!(matches!(result, Err(Error::NotFound { name }) if name == "missing"));

        let unmounted = client.unmount("alt", false, None).unwrap();
        assert_eq!(unmounted, Some(PathBuf::from("/mnt")));
        assert_eq!(get(&client, "alt").mountpoint, None);
        assert_eq!(client.unmount("alt", false, None).unwrap(), None);
        let result = client.unmount("default", true, None);
        assert!(matches!(result, Err(Error::CannotUnmountActive { name }) if name == "default"));

        // Mountpoints can be used in place of a name.
        mount("alt", "/mnt").unwrap();
        client.unmount("/mnt", false, None).unwrap();
        assert_eq!(get(&client, "alt").mountpoint, None);
    }

    #[test]
    fn test_hostid() {
        let client = EmulatorClient::sampled();
        assert_eq!(client.hostid("default", None).unwrap(), Some(0xdeadbeef));
        let result = client.hostid("alt", None);
        assert!(matches!(result, Err(Error::NotMounted { name }) if name == "alt"));

        client.rename("alt", "no-hostid", None).unwrap();
        client
            .mount("no-hostid", None, MountMode::ReadWrite, None)
            .unwrap();
        assert_eq!(client.hostid("no-hostid", None).unwrap(), None);
    }

    #[test]
    fn test_rename() {
        let client = EmulatorClient::sampled();
        let before = get(&client, "alt");
        client.rename("alt", "renamed", None).unwrap();
        let expected = BootEnvironment {
            name: "renamed".to_string(),
            ..before
        };
        assert_eq!(get(&client, "renamed"), expected);

        let result = client.rename("alt", "new", None);
        assert!(matches!(result, Err(Error::NotFound { name }) if name == "alt"));
        let result = client.rename("renamed", "default", None);
        assert!(matches!(result, Err(Error::Conflict { name }) if name == "default"));
        let result = client.rename("renamed", "invalid name", None);
        assert!(matches!(result, Err(Error::InvalidName { .. })));
    }

    #[test]
    fn test_activate() {
        let client = EmulatorClient::sampled();
        // Get the boot environments with next_boot and boot_once set.
        let activated = || {
            let bes = client.get_boot_environments(None).unwrap();
            let names = |is_set: fn(&BootEnvironment) -> bool| {
                let names = bes.iter().filter(|be| is_set(be)).map(|be| be.name.clone());
                names.collect::<Vec<_>>().join(",")
            };
            (names(|be| be.next_boot), names(|be| be.boot_once))
        };
        let expect = |next_boot: &str, boot_once: &str| {
            assert_eq!(activated(), (next_boot.to_string(), boot_once.to_string()));
        };

        expect("default", "");
        client.activate("alt", true, None).unwrap();
        expect("", "alt");
        client.activate("default", true, None).unwrap();
        expect("", "default");
        client.activate("alt", false, None).unwrap();
        expect("alt", "");

        // Without a temporary activation there is nothing to clear.
        client.clear_boot_once(None).unwrap();
        expect("alt", "");
        client.activate("alt", true, None).unwrap();
        client.clear_boot_once(None).unwrap();
        expect("default", "");

        let result = client.activate("missing", false, None);
        assert!(matches!(result, Err(Error::NotFound { name }) if name == "missing"));
    }

    #[test]
    fn test_describe_and_auto_snapshot() {
        let client = EmulatorClient::sampled();
        client.describe(&name("alt"), "Changed", None).unwrap();
        assert_eq!(get(&client, "alt").description.unwrap(), "Changed");
        let result = client.describe(&name("missing"), "Changed", None);
        assert!(matches!(result, Err(Error::NotFound { name }) if name == "missing"));

        client.auto_snapshot("alt", false, None).unwrap();
        assert!(!get(&client, "alt").auto_snapshot);
        assert!(get(&client, "default").auto_snapshot);
        client.auto_snapshot("alt", true, None).unwrap();
        assert!(get(&client, "alt").auto_snapshot);
        let result = client.auto_snapshot("missing", false, None);
        assert!(matches!(result, Err(Error::NotFound { name }) if name == "missing"));
    }

    #[test]
    fn test_snapshots() {
        let client = EmulatorClient::sampled();
        assert_eq!(client.get_snapshots("default", None).unwrap().len(), 2);
        let result = client.get_snapshots("missing", None);
        assert!(matches!(result, Err(Error::NotFound { name }) if name == "missing"));

        let label = Label::from_str("alt@new").unwrap();
        let snapshot = client.snapshot(Some(&label), None, None).unwrap();
        assert_eq!(snapshot, "alt@new");
        let snapshot = client.snapshot(Some(&name("alt")), None, None).unwrap();
        assert!(snapshot.starts_with("alt@"));
        let snapshot = client.snapshot(None, None, None).unwrap();
        assert!(snapshot.starts_with("default@"));
        client.describe(&label, "Changed", None).unwrap();

        let missing = Label::from_str("missing@new").unwrap();
        let result = client.snapshot(Some(&missing), None, None);
        assert!(matches!(result, Err(Error::NotFound { name }) if name == "missing"));
        let result = client.describe(&missing, "Changed", None);
        assert!(matches!(result, Err(Error::NotFound { name }) if name == "missing"));
    }

    #[test]
    fn test_operations_only_affect_their_root() {
        let client = EmulatorClient::sampled();
        client.activate("alt", false, None).unwrap();
        let before = client.get_boot_environments(None).unwrap();
        let root = Root::from_str("zfake/OTHER").unwrap();
        let root = Some(&root);
        let alt = Label::Name("alt".to_string());

        // Boot environments in other roots can't be found.
        assert!(client.get_boot_environments(root).unwrap().is_empty());
        let result = client.create("clone", None, Some(&alt), &[], root);
        assert!(matches!(result, Err(Error::NotFound { .. })));
        let result = client.destroy(&alt, false, false, root);
        assert!(matches!(result, Err(Error::NotFound { .. })));

        let result = client.snapshot(Some(&alt), None, root);
        assert!(matches!(result, Err(Error::NotFound { .. })));

        // The active boot environment is the default source for any root.
        let snapshot = client.snapshot(None, None, root).unwrap();
        assert!(snapshot.starts_with("default@"));

        // The same names can be used in both.
        client.create("default", None, None, &[], root).unwrap();
        client.create_empty("alt", None, None, &[], root).unwrap();
        client.create("clone", None, Some(&alt), &[], root).unwrap();
        client.describe(&alt, "Changed", root).unwrap();
        client.auto_snapshot("alt", false, root).unwrap();
        client.activate("alt", true, root).unwrap();
        client.clear_boot_once(root).unwrap();
        client.activate("alt", false, root).unwrap();
        client
            .mount("alt", None, MountMode::ReadWrite, root)
            .unwrap();
        assert_eq!(client.get_boot_environments(None).unwrap(), before);

        assert!(client.unmount("alt", false, root).unwrap().is_some());
        client.destroy(&alt, false, false, root).unwrap();
        client.rename("clone", "alt", root).unwrap();
        assert_eq!(client.get_boot_environments(None).unwrap(), before);
        assert_eq!(client.get_boot_environments(root).unwrap().len(), 2);
    }

    #[test]
    fn test_guids_are_not_reused() {
        let client = EmulatorClient::sampled();
        let original = get(&client, "alt").guid;
        client.rename("alt", "renamed", None).unwrap();
        client.create_empty("alt", None, None, &[], None).unwrap();
        let second = get(&client, "alt").guid;
        client.destroy(&name("alt"), false, false, None).unwrap();
        client.create_empty("alt", None, None, &[], None).unwrap();
        let third = get(&client, "alt").guid;
        assert!(original != second && original != third && second != third);
    }
}
