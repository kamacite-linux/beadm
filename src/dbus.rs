// SPDX-License-Identifier: MPL-2.0

// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};

use event_listener::Listener;
use tracing;
use tracing_subscriber;
use zbus::object_server::SignalEmitter;
use zbus::{blocking, interface};
use zvariant::ObjectPath;

use crate::be::{BootEnvironment, Client, Error, Label, MountMode, Root, Snapshot};

// D-Bus service constants
const SERVICE_NAME: &str = "ca.kamacite.BootEnvironments1";
const MANAGER_INTERFACE: &str = "ca.kamacite.BootEnvironmentManager";
const BOOT_ENV_INTERFACE: &str = "ca.kamacite.BootEnvironment";
const BOOT_ENV_PATH: &str = "/ca/kamacite/BootEnvironments";

/// Translate a boot environment GUID to a D-Bus object path.
fn be_object_path(guid: u64) -> ObjectPath<'static> {
    // This is safe to unwrap because hex strings are always valid object path components.
    ObjectPath::try_from(format!("{}/{:016x}", BOOT_ENV_PATH, guid)).unwrap()
}

// A D-Bus proxy (remote object) for boot environment administration.
//
// Implements the traditional `beadm` commands as D-Bus method calls.
pub struct ClientProxy {
    connection: blocking::Connection,
    active_root: Option<Root>,
}

impl ClientProxy {
    /// Connect to the beadm D-Bus service or return an error if either the
    /// service or D-Bus itself is unavailable.
    ///
    /// This will also ping the D-Bus service to check if it's available.
    pub fn new() -> Result<Self, Error> {
        // This is equivalent to async_io::block_on(zbus::Connection::system())?.
        let connection = zbus::blocking::Connection::system()?;
        // Look up the ActiveRoot property, which is an indirect way to check if
        // the service is available and we're likely to need anyway.
        let result = connection
            .call_method(
                Some(SERVICE_NAME),
                BOOT_ENV_PATH,
                Some("org.freedesktop.DBus.Properties"),
                "Get",
                &(MANAGER_INTERFACE, "ActiveRoot"),
            )?
            .body();
        let active_root = match result.deserialize()? {
            zvariant::Value::Str(root) => Some(Root::from_str(&root)?),
            _ => None,
        };
        Ok(Self {
            connection,
            active_root,
        })
    }
}

impl Client for ClientProxy {
    fn create(
        &self,
        be_name: &str,
        description: Option<&str>,
        source: Option<&Label>,
        properties: &[String],
        root: Option<&Root>,
    ) -> Result<(), Error> {
        let desc = description.unwrap_or("");
        let src = source.map(|label| label.to_string()).unwrap_or_default();
        let props: Vec<String> = properties.to_vec();
        let beroot = root.map(|r| r.as_str()).unwrap_or_default();
        self.connection.call_method(
            Some(SERVICE_NAME),
            BOOT_ENV_PATH,
            Some(MANAGER_INTERFACE),
            "Create",
            &(be_name, desc, src, props, beroot),
        )?;
        Ok(())
    }

    fn create_empty(
        &self,
        be_name: &str,
        description: Option<&str>,
        _host_id: Option<&str>,
        properties: &[String],
        root: Option<&Root>,
    ) -> Result<(), Error> {
        let desc = description.unwrap_or("");
        let props: Vec<String> = properties.to_vec();
        let beroot = root.map(|r| r.as_str()).unwrap_or_default();
        self.connection.call_method(
            Some(SERVICE_NAME),
            BOOT_ENV_PATH,
            Some(MANAGER_INTERFACE),
            "CreateEmpty",
            &(be_name, desc, props, beroot),
        )?;
        Ok(())
    }

    fn destroy(
        &self,
        target: &Label,
        force_unmount: bool,
        snapshots: bool,
        root: Option<&Root>,
    ) -> Result<(), Error> {
        let beroot = root.map(|r| r.as_str()).unwrap_or_default();
        match target {
            Label::Name(name) => self.connection.call_method(
                Some(SERVICE_NAME),
                BOOT_ENV_PATH,
                Some(MANAGER_INTERFACE),
                "Destroy",
                &(name, force_unmount, snapshots, beroot),
            ),
            Label::Snapshot(name, snapshot) => self.connection.call_method(
                Some(SERVICE_NAME),
                BOOT_ENV_PATH,
                Some(MANAGER_INTERFACE),
                "DestroySnapshot",
                &(name, snapshot, beroot),
            ),
        }?;
        Ok(())
    }

    fn mount(
        &self,
        be_name: &str,
        mountpoint: Option<&Path>,
        mode: MountMode,
        root: Option<&Root>,
    ) -> Result<PathBuf, Error> {
        let beroot = root.map(|r| r.as_str()).unwrap_or_default();
        let read_only = match mode {
            MountMode::ReadOnly => true,
            MountMode::ReadWrite => false,
        };
        let mountpoint = mountpoint.map_or("".to_string(), |mp| mp.to_string_lossy().to_string());
        self.connection
            .call_method(
                Some(SERVICE_NAME),
                BOOT_ENV_PATH,
                Some(MANAGER_INTERFACE),
                "Mount",
                &(be_name, mountpoint, read_only, beroot),
            )?
            .body()
            .deserialize()
            .map_err(From::from)
    }

    fn unmount(
        &self,
        be_name: &str,
        force: bool,
        root: Option<&Root>,
    ) -> Result<Option<PathBuf>, Error> {
        let beroot = root.map(|r| r.as_str()).unwrap_or_default();
        let result: String = self
            .connection
            .call_method(
                Some(SERVICE_NAME),
                BOOT_ENV_PATH,
                Some(MANAGER_INTERFACE),
                "Unmount",
                &(be_name, force, beroot),
            )?
            .body()
            .deserialize()?;

        if result.is_empty() {
            Ok(None)
        } else {
            Ok(Some(PathBuf::from(result)))
        }
    }

    fn hostid(&self, _be_name: &str, _root: Option<&Root>) -> Result<Option<u32>, Error> {
        // TODO: Decide whether to implement this.
        Ok(None)
    }

    fn rename(&self, be_name: &str, new_name: &str, root: Option<&Root>) -> Result<(), Error> {
        let beroot = root.map(|r| r.as_str()).unwrap_or_default();
        self.connection.call_method(
            Some(SERVICE_NAME),
            BOOT_ENV_PATH,
            Some(MANAGER_INTERFACE),
            "Rename",
            &(be_name, new_name, beroot),
        )?;
        Ok(())
    }

    fn activate(&self, be_name: &str, temporary: bool, root: Option<&Root>) -> Result<(), Error> {
        let beroot = root.map(|r| r.as_str()).unwrap_or_default();
        self.connection.call_method(
            Some(SERVICE_NAME),
            BOOT_ENV_PATH,
            Some(MANAGER_INTERFACE),
            "Activate",
            &(be_name, temporary, beroot),
        )?;
        Ok(())
    }

    fn clear_boot_once(&self, root: Option<&Root>) -> Result<(), Error> {
        let beroot = root.map(|r| r.as_str()).unwrap_or_default();
        self.connection.call_method(
            Some(SERVICE_NAME),
            BOOT_ENV_PATH,
            Some(MANAGER_INTERFACE),
            "ClearTemporaryActivations",
            &(beroot,),
        )?;
        Ok(())
    }

    fn rollback(
        &self,
        be_name: &str,
        snapshot: &str,
        destroy_snapshots: bool,
        root: Option<&Root>,
    ) -> Result<(), Error> {
        let beroot = root.map(|r| r.as_str()).unwrap_or_default();
        self.connection.call_method(
            Some(SERVICE_NAME),
            BOOT_ENV_PATH,
            Some(MANAGER_INTERFACE),
            "Rollback",
            &(be_name, snapshot, destroy_snapshots, beroot),
        )?;
        Ok(())
    }

    fn get_boot_environments(&self, root: Option<&Root>) -> Result<Vec<BootEnvironment>, Error> {
        let root = match root.or(self.active_root.as_ref()) {
            Some(root) => root,
            None => return Err(Error::NoActiveBootEnvironment),
        };
        let body = self
            .connection
            .call_method(
                Some(SERVICE_NAME),
                BOOT_ENV_PATH,
                Some("org.freedesktop.DBus.ObjectManager"),
                "GetManagedObjects",
                &(),
            )?
            .body();

        let managed_objects: BTreeMap<ObjectPath, BTreeMap<String, BootEnvironment>> =
            body.deserialize()?;

        let mut boot_environments = Vec::new();
        for (_path, interfaces) in managed_objects {
            if let Some(be) = interfaces.get(BOOT_ENV_INTERFACE) {
                if be.root == *root {
                    // Missing values are represented by empty strings over D-Bus.
                    let mut be = be.clone();
                    be.description = be.description.filter(|d| !d.is_empty());
                    be.mountpoint = be.mountpoint.filter(|mp| !mp.as_os_str().is_empty());
                    boot_environments.push(be);
                }
            }
        }
        Ok(boot_environments)
    }

    fn get_snapshots(&self, be_name: &str, root: Option<&Root>) -> Result<Vec<Snapshot>, Error> {
        let beroot = root.map(|r| r.as_str()).unwrap_or_default();
        let snapshots_data: Vec<(String, Root, String, u64, i64)> = self
            .connection
            .call_method(
                Some(SERVICE_NAME),
                BOOT_ENV_PATH,
                Some(MANAGER_INTERFACE),
                "GetSnapshots",
                &(be_name, beroot),
            )?
            .body()
            .deserialize()?;

        let snapshots = snapshots_data
            .into_iter()
            .map(|(name, root, description, space, created)| Snapshot {
                name,
                root,
                description: if description.is_empty() {
                    None
                } else {
                    Some(description)
                },
                space,
                created,
            })
            .collect();

        Ok(snapshots)
    }

    fn snapshot(
        &self,
        source: Option<&Label>,
        description: Option<&str>,
        root: Option<&Root>,
    ) -> Result<String, Error> {
        let src = source.map(|label| label.to_string()).unwrap_or_default();
        let desc = description.unwrap_or("");
        let beroot = root.map(|r| r.as_str()).unwrap_or_default();
        self.connection
            .call_method(
                Some(SERVICE_NAME),
                BOOT_ENV_PATH,
                Some(MANAGER_INTERFACE),
                "Snapshot",
                &(src, desc, beroot),
            )?
            .body()
            .deserialize()
            .map_err(From::from)
    }

    fn init(&self, pool: &str) -> Result<(), Error> {
        self.connection.call_method(
            Some(SERVICE_NAME),
            BOOT_ENV_PATH,
            Some(MANAGER_INTERFACE),
            "Init",
            &(pool,),
        )?;
        Ok(())
    }

    fn describe(
        &self,
        target: &Label,
        description: &str,
        root: Option<&Root>,
    ) -> Result<(), Error> {
        let target_str = target.to_string();
        let beroot = root.map(|r| r.as_str()).unwrap_or_default();
        self.connection.call_method(
            Some(SERVICE_NAME),
            BOOT_ENV_PATH,
            Some(MANAGER_INTERFACE),
            "Describe",
            &(target_str, description, beroot),
        )?;
        Ok(())
    }

    fn auto_snapshot(&self, name: &str, enabled: bool, root: Option<&Root>) -> Result<(), Error> {
        let beroot = root.map(|r| r.as_str()).unwrap_or_default();
        self.connection.call_method(
            Some(SERVICE_NAME),
            BOOT_ENV_PATH,
            Some(MANAGER_INTERFACE),
            "SetAutoSnapshot",
            &(name, enabled, beroot),
        )?;
        Ok(())
    }

    fn active_root(&self) -> Option<&Root> {
        self.active_root.as_ref()
    }
}

// ============================================================================
// D-Bus Server (BeadmServer and related components)
// ============================================================================

/// Individual boot environment D-Bus object
#[derive(Clone)]
pub struct BootEnvironmentObject<T> {
    data: Arc<RwLock<BootEnvironment>>,
    manager: BootEnvironmentManager<T>,
}

impl<T: Client + 'static> BootEnvironmentObject<T> {
    pub fn new(data: BootEnvironment, manager: BootEnvironmentManager<T>) -> Self {
        Self {
            data: Arc::new(RwLock::new(data)),
            manager,
        }
    }

    /// Synchronize the object with the current state of the boot environment
    /// and emit property changed signals as needed.
    pub async fn sync(
        &self,
        current: BootEnvironment,
        signal_emitter: &SignalEmitter<'_>,
    ) -> zbus::fdo::Result<()> {
        // Check which signals we need to emit.
        struct Changed {
            name: bool,
            root: bool,
            description: bool,
            auto_snapshot: bool,
            mountpoint: bool,
            next_boot: bool,
            boot_once: bool,
        }
        let changed = self
            .data
            .read() // Use map() to simplify guard lifetime across await calls below.
            .map(|stored| Changed {
                name: stored.name != current.name,
                root: stored.root != current.root,
                description: stored.description != current.description,
                auto_snapshot: stored.auto_snapshot != current.auto_snapshot,
                mountpoint: stored.mountpoint != current.mountpoint,
                next_boot: stored.next_boot != current.next_boot,
                boot_once: stored.boot_once != current.boot_once,
            })
            .expect("Failed to acquire read lock");

        // Always update the data, since not all properties emit signals.
        {
            *self.data.write().expect("Failed to acquire write lock") = current;
        } // Write lock dropped.

        // Emit signals now that the data has been updated (and the write lock
        // released).
        if changed.name {
            self.name_changed(signal_emitter).await?;
        }
        if changed.root {
            self.root_changed(signal_emitter).await?;
        }
        if changed.description {
            self.description_changed(signal_emitter).await?;
        }
        if changed.auto_snapshot {
            self.auto_snapshot_changed(signal_emitter).await?;
        }
        if changed.mountpoint {
            self.mountpoint_changed(signal_emitter).await?;
        }
        if changed.next_boot {
            self.next_boot_changed(signal_emitter).await?;
        }
        if changed.boot_once {
            self.boot_once_changed(signal_emitter).await?;
        }

        Ok(())
    }

    /// Instruct the boot environment manager to flush its cached boot
    /// environments.
    async fn refresh(&self, conn: &zbus::Connection) -> Result<(), zbus::fdo::Error> {
        self.manager.refresh(conn.object_server()).await
    }

    /// Run an operation on this boot environment, given its current name and
    /// root.
    ///
    /// The cached name may be out of date, and could even refer to a different
    /// boot environment by now, so it's not safe to use here.
    fn with_current<F, R>(&self, operation: F) -> Result<R, Error>
    where
        F: FnOnce(&T, &str, &Root) -> Result<R, Error>,
    {
        let cached = self.data.read().unwrap().clone();
        let client = self.manager.client();
        let current = client
            .get_boot_environments(Some(&cached.root))?
            .into_iter()
            .find(|be| be.guid == cached.guid)
            .ok_or_else(|| Error::not_found(&cached.name))?;
        operation(&client, &current.name, &current.root)
    }
}

#[interface(name = "ca.kamacite.BootEnvironment")]
impl<T: Client + 'static> BootEnvironmentObject<T> {
    /// The name of this boot environment.
    #[zbus(property)]
    fn name(&self) -> String {
        self.data.read().unwrap().name.clone()
    }

    /// The boot environment root.
    #[zbus(property)]
    fn root(&self) -> String {
        self.data.read().unwrap().root.as_str().to_string()
    }

    /// The ZFS dataset GUID.
    #[zbus(property(emits_changed_signal = "const"))]
    fn guid(&self) -> u64 {
        self.data.read().unwrap().guid
    }

    /// A description for this boot environment, if any.
    #[zbus(property)]
    fn description(&self) -> String {
        self.data
            .read()
            .unwrap()
            .description
            .clone()
            .unwrap_or_default()
    }

    /// Whether automatic snapshots (e.g. before APT operations) are enabled.
    #[zbus(property)]
    fn auto_snapshot(&self) -> bool {
        self.data.read().unwrap().auto_snapshot
    }

    /// If the boot environment is currently mounted, this is its mountpoint.
    #[zbus(property)]
    fn mountpoint(&self) -> String {
        self.data
            .read()
            .unwrap()
            .mountpoint
            .as_ref()
            .map(|p| p.display().to_string())
            .unwrap_or_default()
    }

    /// Whether the system is currently booted into this boot environment.
    #[zbus(property(emits_changed_signal = "const"))]
    fn active(&self) -> bool {
        self.data.read().unwrap().active
    }

    /// Whether the system will reboot into this environment.
    #[zbus(property)]
    fn next_boot(&self) -> bool {
        self.data.read().unwrap().next_boot
    }

    /// Whether the system will reboot into this environment temporarily.
    #[zbus(property)]
    fn boot_once(&self) -> bool {
        self.data.read().unwrap().boot_once
    }

    /// Bytes on the filesystem associated with this boot environment.
    #[zbus(property(emits_changed_signal = "false"))]
    fn space(&self) -> u64 {
        self.data.read().unwrap().space
    }

    /// Unix timestamp for when this boot environment was created.
    #[zbus(property(emits_changed_signal = "const"))]
    fn created(&self) -> i64 {
        self.data.read().unwrap().created
    }

    /// Mark this boot environment as the default root filesystem.
    async fn activate(
        &self,
        temporary: bool,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<()> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        self.with_current(|client, name, root| {
            client.activate(name, temporary, Some(root))?;
            tracing::info!(name, temporary, "Activated boot environment");
            Ok(())
        })?;
        self.refresh(conn).await
    }

    /// Destroy this boot environment.
    async fn destroy(
        &self,
        force_unmount: bool,
        snapshots: bool,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<()> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        self.with_current(|client, name, root| {
            let label = Label::Name(name.to_string());
            client.destroy(&label, force_unmount, snapshots, Some(root))?;
            tracing::info!(name, force_unmount, snapshots, "Destroyed boot environment");
            Ok(())
        })?;
        self.refresh(conn).await
    }

    /// Destroy a snapshot of this boot environment.
    async fn destroy_snapshot(
        &self,
        snapshot: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<()> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        self.with_current(|client, name, root| {
            let label = Label::Snapshot(name.to_string(), snapshot.to_string());
            client.destroy(&label, false, false, Some(root))?;
            tracing::info!(snapshot = label.to_string(), "Destroyed snapshot");
            Ok(())
        })?;
        self.refresh(conn).await
    }

    /// Mount this boot environment.
    async fn mount(
        &self,
        mountpoint: &str,
        read_only: bool,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<()> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        let mode = if read_only {
            MountMode::ReadOnly
        } else {
            MountMode::ReadWrite
        };
        let mountpoint = if mountpoint.is_empty() {
            None
        } else {
            Some(PathBuf::from(mountpoint))
        };
        self.with_current(|client, name, root| {
            let result = client.mount(name, mountpoint.as_deref(), mode, Some(root))?;
            tracing::info!(
                name,
                mountpoint = result.display().to_string(),
                read_only,
                "Mounted boot environment"
            );
            Ok(())
        })?;
        self.refresh(conn).await
    }

    /// Unmount this boot environment.
    #[zbus(out_args("mountpoint"))]
    async fn unmount(
        &self,
        force: bool,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<String> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        let mountpoint = self.with_current(|client, name, root| {
            let mountpoint = client
                .unmount(name, force, Some(root))?
                .map(|p| p.display().to_string());
            tracing::info!(name, mountpoint, "Unmounted boot environment");
            Ok(mountpoint)
        })?;
        self.refresh(conn).await?;
        Ok(mountpoint.unwrap_or_default())
    }

    /// Rename this boot environment.
    async fn rename(
        &self,
        new_name: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<()> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        self.with_current(|client, name, root| {
            client.rename(name, new_name, Some(root))?;
            tracing::info!(name, new_name, "Renamed boot environment");
            Ok(())
        })?;
        self.refresh(conn).await
    }

    /// Roll this boot environment back to a snapshot.
    async fn rollback(
        &self,
        snapshot: &str,
        destroy_snapshots: bool,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<()> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        self.with_current(|client, name, root| {
            client.rollback(name, snapshot, destroy_snapshots, Some(root))?;
            tracing::info!(
                name,
                snapshot,
                destroy_snapshots,
                "Rolled boot environment back to snapshot"
            );
            Ok(())
        })?;
        self.refresh(conn).await
    }

    /// Get snapshots for this boot environment.
    #[zbus(out_args("snapshots"))]
    fn get_snapshots(&self) -> zbus::fdo::Result<Vec<(String, Root, String, u64, i64)>> {
        let snapshots =
            self.with_current(|client, name, root| client.get_snapshots(name, Some(root)))?;
        Ok(snapshots
            .into_iter()
            .map(|snap| {
                (
                    snap.name,
                    snap.root,
                    snap.description.unwrap_or_default(),
                    snap.space,
                    snap.created,
                )
            })
            .collect())
    }

    // TODO: This is probably not useful, so hide it for now.

    // /// Get host ID for this boot environment
    // fn get_hostid(&self) -> zbus::fdo::Result<u32> {
    //     let hostid = self.with_current(|client, name, root| client.hostid(name, Some(root)))?;
    //     Ok(hostid.unwrap_or(0))
    // }

    /// Create a snapshot of this boot environment.
    #[zbus(out_args("snapshot"))]
    async fn snapshot(
        &self,
        snapshot_name: &str,
        description: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<String> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        let snapshot = self.with_current(|client, name, root| {
            let label = if snapshot_name.is_empty() {
                Label::Name(name.to_string())
            } else {
                Label::Snapshot(name.to_string(), snapshot_name.to_string())
            };
            let desc = if !description.is_empty() {
                Some(description)
            } else {
                None
            };
            let snapshot = client.snapshot(Some(&label), desc, Some(root))?;
            tracing::info!(snapshot, "Created snapshot");
            Ok(snapshot)
        })?;
        self.refresh(conn).await?;
        Ok(snapshot)
    }

    /// Set a description for this boot environment.
    async fn describe(
        &self,
        description: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<()> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        self.with_current(|client, name, root| {
            client.describe(&Label::Name(name.to_string()), description, Some(root))?;
            tracing::info!(name, description, "Set description");
            Ok(())
        })?;
        self.refresh(conn).await
    }

    /// Enable or disable automatic snapshots for this boot environment.
    #[zbus(property)]
    async fn set_auto_snapshot(
        &self,
        enabled: bool,
        #[zbus(header)] header: Option<zbus::message::Header<'_>>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::Result<()> {
        let Some(header) = header else {
            tracing::error!("Denying authorization due to missing message header");
            return Err(zbus::fdo::Error::AccessDenied("Access denied".to_string()).into());
        };
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage")
            .await
            .map_err(zbus::Error::from)?;
        self.with_current(|client, name, root| {
            client.auto_snapshot(name, enabled, Some(root))?;
            tracing::info!(name, enabled, "Set auto-snapshot");
            Ok(())
        })
        .map_err(zbus::Error::from)?;
        self.data.write().unwrap().auto_snapshot = enabled;

        // Other properties may have changed, too. We can't wait for a refresh
        // here because zbus locks the object tree while setting properties, and
        // refreshing may need to add or remove objects.
        let (manager, conn) = (self.manager.clone(), conn.clone());
        tokio::spawn(async move {
            if let Err(e) = manager.refresh(conn.object_server()).await {
                tracing::error!("Error refreshing objects: {}", e);
            }
        });
        Ok(())
    }
}

/// Main beadm manager implementing ObjectManager
pub struct BootEnvironmentManager<T> {
    client: Arc<Mutex<T>>,
    guids: Arc<tokio::sync::Mutex<HashSet<u64>>>,
    active_root: Option<Root>,
}

// Clones share the same state. Deriving this would require `T: Clone`.
impl<T> Clone for BootEnvironmentManager<T> {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            guids: self.guids.clone(),
            active_root: self.active_root.clone(),
        }
    }
}

impl<T: Client> BootEnvironmentManager<T> {
    pub fn new(client: T) -> Self {
        Self {
            // This is constant per reboot, so compute it from the outset.
            active_root: client.active_root().cloned(),
            client: Arc::new(Mutex::new(client)),
            guids: Default::default(),
        }
    }

    fn client(&self) -> MutexGuard<'_, T> {
        // A panic in one operation shouldn't break all of the later ones.
        self.client.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[interface(name = "ca.kamacite.BootEnvironmentManager")]
impl<T: Client + 'static> BootEnvironmentManager<T> {
    /// Refresh managed objects.
    pub async fn refresh(
        &self,
        #[zbus(object_server)] object_server: &zbus::ObjectServer,
    ) -> zbus::fdo::Result<()> {
        let mut guids = self.guids.lock().await;
        let mut envs: HashMap<u64, BootEnvironment> = self
            .client()
            .get_boot_environments(None)?
            .into_iter()
            .map(|env| (env.guid, env))
            .collect();

        // Sync current boot environments to the objects we already have.
        let mut to_remove = Vec::new();
        for guid in guids.iter() {
            let path = be_object_path(*guid);
            if let Some(current) = envs.remove(guid) {
                let iface = object_server
                    .interface::<_, BootEnvironmentObject<T>>(path)
                    .await?;
                iface
                    .get()
                    .await
                    .sync(current, iface.signal_emitter())
                    .await?;
            } else {
                to_remove.push(*guid);
            }
        }

        // Remove objects for boot environments that no longer exist.
        for guid in to_remove.into_iter() {
            let path = be_object_path(guid);
            // The object is gone even if this fails to notify others about it.
            guids.remove(&guid);
            object_server
                .remove::<BootEnvironmentObject<T>, _>(&path)
                .await?;
            tracing::debug!(path = path.to_string(), "Removed boot environment object");
        }

        // Add objects for new boot environments.
        for (guid, env) in envs.drain() {
            if guids.insert(guid) {
                let obj = BootEnvironmentObject::new(env.clone(), self.clone());
                let path = be_object_path(guid);
                if object_server.at(&path, obj).await? {
                    tracing::debug!(path = path.to_string(), "Added boot environment object");
                }
            }
        }

        Ok(())
    }

    /// Mark a boot environment as the default root filesystem.
    async fn activate(
        &self,
        name: &str,
        temporary: bool,
        beroot: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<()> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        self.client()
            .activate(name, temporary, root_from_arg(beroot)?.as_ref())?;
        tracing::info!(name, temporary, "Activated boot environment");
        self.refresh(conn.object_server()).await?;
        Ok(())
    }

    /// Clear any temporary boot environment activations.
    async fn clear_temporary_activations(
        &self,
        beroot: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<()> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        self.client()
            .clear_boot_once(root_from_arg(beroot)?.as_ref())?;
        tracing::info!("Removed temporary boot environment activations");
        self.refresh(conn.object_server()).await?;
        Ok(())
    }

    /// Create a boot environment from an existing boot environment or snapshot.
    #[zbus(out_args("object_path"))]
    async fn create(
        &self,
        name: &str,
        description: &str,
        source: &str,
        properties: Vec<String>,
        beroot: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<ObjectPath<'static>> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        let desc = if description.is_empty() {
            None
        } else {
            Some(description)
        };
        let src = if source.is_empty() {
            None
        } else {
            Some(source.parse::<Label>()?)
        };

        let root = root_from_arg(beroot)?;
        let guid = {
            let client = self.client();
            client.create(name, desc, src.as_ref(), &properties, root.as_ref())?;

            // Find the GUID before anything else can rename or destroy it.
            client
                .get_boot_environments(root.as_ref())?
                .into_iter()
                .find(|be| be.name == name)
                .map(|be| be.guid)
                .ok_or_else(|| Error::not_found(name))?
        };

        tracing::info!(
            name,
            source = src.as_ref().map(|s| s.to_string()),
            description = desc,
            "Created boot environment"
        );
        self.refresh(conn.object_server()).await?;
        Ok(be_object_path(guid))
    }

    /// Create a new empty boot environment.
    #[zbus(out_args("object_path"))]
    async fn create_empty(
        &self,
        name: &str,
        description: &str,
        properties: Vec<String>,
        beroot: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<ObjectPath<'static>> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        let desc = if description.is_empty() {
            None
        } else {
            Some(description)
        };
        let root = root_from_arg(beroot)?;
        let guid = {
            let client = self.client();
            client.create_empty(name, desc, None, &properties, root.as_ref())?;

            // Find the GUID before anything else can rename or destroy it.
            client
                .get_boot_environments(root.as_ref())?
                .into_iter()
                .find(|be| be.name == name)
                .map(|be| be.guid)
                .ok_or_else(|| Error::not_found(name))?
        };

        tracing::info!(name, description = desc, "Created empty boot environment");
        self.refresh(conn.object_server()).await?;
        Ok(be_object_path(guid))
    }

    /// Create a snapshot of a boot environment.
    #[zbus(out_args("snapshot"))]
    async fn snapshot(
        &self,
        target: &str,
        description: &str,
        beroot: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<String> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        let target_opt = if target.is_empty() {
            None
        } else {
            Some(target.parse::<Label>()?)
        };
        let desc_opt = if description.is_empty() {
            None
        } else {
            Some(description)
        };
        let snapshot = self.client().snapshot(
            target_opt.as_ref(),
            desc_opt,
            root_from_arg(beroot)?.as_ref(),
        )?;
        tracing::info!(snapshot, "Created snapshot");
        self.refresh(conn.object_server()).await?;
        Ok(snapshot)
    }

    /// Destroy an existing boot environment or snapshot.
    async fn destroy(
        &self,
        name: &str,
        force_unmount: bool,
        snapshots: bool,
        beroot: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<()> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        let label = Label::Name(name.to_string());
        self.client().destroy(
            &label,
            force_unmount,
            snapshots,
            root_from_arg(beroot)?.as_ref(),
        )?;
        tracing::info!(name, force_unmount, snapshots, "Destroyed boot environment");
        self.refresh(conn.object_server()).await?;
        Ok(())
    }

    /// Destroy an existing boot environment snapshot.
    async fn destroy_snapshot(
        &self,
        name: &str,
        snapshot: &str,
        beroot: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<()> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        let label = Label::Snapshot(name.to_string(), snapshot.to_string());
        self.client()
            .destroy(&label, false, false, root_from_arg(beroot)?.as_ref())?;
        tracing::info!(snapshot = label.to_string(), "Destroyed snapshot");
        self.refresh(conn.object_server()).await?;
        Ok(())
    }

    /// Mount a boot environment.
    #[zbus(out_args("mountpoint"))]
    async fn mount(
        &self,
        name: &str,
        mountpoint: &str,
        read_only: bool,
        beroot: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<PathBuf> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        let mode = if read_only {
            MountMode::ReadOnly
        } else {
            MountMode::ReadWrite
        };
        let mountpoint = if mountpoint.is_empty() {
            None
        } else {
            Some(PathBuf::from(mountpoint))
        };
        let result = self.client().mount(
            name,
            mountpoint.as_ref().map(|mp| mp.as_path()),
            mode,
            root_from_arg(beroot)?.as_ref(),
        )?;
        tracing::info!(
            name,
            mountpoint = result.display().to_string(),
            read_only,
            "Mounted boot environment"
        );
        self.refresh(conn.object_server()).await?;
        Ok(result)
    }

    /// Unmount an inactive boot environment.
    #[zbus(out_args("mountpoint"))]
    async fn unmount(
        &self,
        name: &str,
        force: bool,
        beroot: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<String> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        let mountpoint = self
            .client()
            .unmount(name, force, root_from_arg(beroot)?.as_ref())?
            .map(|p| p.display().to_string());
        tracing::info!(name, mountpoint, "Unmounted boot environment");
        self.refresh(conn.object_server()).await?;
        Ok(mountpoint.unwrap_or_default())
    }

    /// Rename a boot environment.
    async fn rename(
        &self,
        name: &str,
        new_name: &str,
        beroot: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<()> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        self.client()
            .rename(name, new_name, root_from_arg(beroot)?.as_ref())?;
        tracing::info!(name, new_name, "Renamed boot environment");
        self.refresh(conn.object_server()).await?;
        Ok(())
    }

    /// Set a description for an existing boot environment or snapshot.
    async fn describe(
        &self,
        target: &str,
        description: &str,
        beroot: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<()> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        let label = target.parse::<Label>()?;
        self.client()
            .describe(&label, description, root_from_arg(beroot)?.as_ref())?;
        tracing::info!(target, description, "Set description");
        self.refresh(conn.object_server()).await?;
        Ok(())
    }

    /// Enable or disable automatic snapshots for a boot environment.
    async fn set_auto_snapshot(
        &self,
        name: &str,
        enabled: bool,
        beroot: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<()> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        self.client()
            .auto_snapshot(name, enabled, root_from_arg(beroot)?.as_ref())?;
        tracing::info!(name, enabled, "Set auto-snapshot");
        self.refresh(conn.object_server()).await?;
        Ok(())
    }

    /// Roll back a boot environment to an earlier snapshot.
    async fn rollback(
        &self,
        name: &str,
        snapshot: &str,
        destroy_snapshots: bool,
        beroot: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<()> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        self.client().rollback(
            name,
            snapshot,
            destroy_snapshots,
            root_from_arg(beroot)?.as_ref(),
        )?;
        tracing::info!(
            name,
            snapshot,
            destroy_snapshots,
            "Rolled boot environment back to snapshot"
        );
        self.refresh(conn.object_server()).await?;
        Ok(())
    }

    /// Get snapshots for a boot environment.
    #[zbus(out_args("snapshots"))]
    fn get_snapshots(
        &self,
        be_name: &str,
        beroot: &str,
    ) -> zbus::fdo::Result<Vec<(String, Root, String, u64, i64)>> {
        let snapshots = self
            .client()
            .get_snapshots(be_name, root_from_arg(beroot)?.as_ref())?;
        Ok(snapshots
            .into_iter()
            .map(|snap| {
                (
                    snap.name,
                    snap.root,
                    snap.description.unwrap_or_default(),
                    snap.space,
                    snap.created,
                )
            })
            .collect())
    }

    /// Create the ZFS dataset layout for boot environments.
    async fn init(
        &self,
        pool: &str,
        #[zbus(header)] header: zbus::message::Header<'_>,
        #[zbus(connection)] conn: &zbus::Connection,
    ) -> zbus::fdo::Result<()> {
        check_authorization(conn, &header, "ca.kamacite.BootEnvironments1.manage").await?;
        self.client().init(pool)?;
        tracing::info!(pool, "Initialized boot environment dataset layout");
        Ok(())
    }

    /// The active boot environment root.
    #[zbus(property(emits_changed_signal = "const"))]
    fn active_root(&self) -> String {
        self.active_root
            .as_ref()
            .map(|root| root.to_string())
            .unwrap_or_default()
    }
}

async fn check_authorization(
    conn: &zbus::Connection,
    header: &zbus::message::Header<'_>,
    action_id: &str,
) -> zbus::fdo::Result<()> {
    // Check if the sender is privileged (i.e. root, currently).
    let sender_name = match header.sender() {
        Some(name) => zbus::names::BusName::Unique(name.clone()),
        None => {
            tracing::error!(action_id, "Denying authorization due to missing sender");
            return Err(zbus::fdo::Error::AccessDenied("Access denied".to_string()));
        }
    };
    let dbus_proxy = zbus::fdo::DBusProxy::new(conn).await?;
    let uid = dbus_proxy.get_connection_unix_user(sender_name).await?;
    if uid == 0 {
        tracing::debug!(action_id, uid, "Authorization granted for privileged user");
        return Ok(());
    }

    // Otherwise check authorization via polkit.
    //
    // Note: This won't work if beadm is running on the user bus, because Polkit
    // isn't available. You'll get an org.freedesktop.DBus.Error.ServiceUnknown.
    let proxy = zbus_polkit::policykit1::AuthorityProxy::new(conn).await?;
    tracing::debug!(action_id, uid, "Checking authorization via polkit");
    let subject = match zbus_polkit::policykit1::Subject::new_for_message_header(header) {
        Ok(subject) => subject,
        Err(e) => {
            tracing::error!(
                action_id,
                error = e.to_string(),
                "Denying authorization due to invalid subject"
            );
            return Err(zbus::fdo::Error::AccessDenied("Access denied".to_string()));
        }
    };
    let result = proxy
        .check_authorization(
            &subject,
            action_id,
            &std::collections::HashMap::new(),
            zbus_polkit::policykit1::CheckAuthorizationFlags::AllowUserInteraction.into(),
            "", // No cancellation support.
        )
        .await
        .map_err(|e| {
            tracing::error!(
                action_id,
                error = e.to_string(),
                "Polkit authorization check failed"
            );
            zbus::fdo::Error::AccessDenied("Access denied".to_string())
        })?;
    if result.is_authorized {
        tracing::debug!(action_id, "Authorization granted");
        Ok(())
    } else if result.is_challenge {
        tracing::debug!(action_id, "Authorization requires user interaction");
        Err(zbus::fdo::Error::InteractiveAuthorizationRequired(
            "Interactive authorization required".to_string(),
        ))
    } else {
        tracing::debug!(action_id, "Authorization failed");
        Err(zbus::fdo::Error::AccessDenied("Access denied".to_string()))
    }
}

fn root_from_arg(root: &str) -> Result<Option<Root>, zbus::fdo::Error> {
    if root.is_empty() {
        Ok(None)
    } else {
        Ok(Some(Root::from_str(root)?))
    }
}

/// Start a D-Bus service for boot environment administration.
pub async fn serve<T: Client + 'static>(client: T, use_session_bus: bool) -> zbus::Result<()> {
    // Logs in journald don't need colours.
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .event_format(tracing_subscriber::fmt::format().with_ansi(false).compact())
        .init();

    let builder = if use_session_bus {
        zbus::connection::Builder::session()?
    } else {
        zbus::connection::Builder::system()?
    };

    // We don't use the usual zbus builder pattern for all our interfaces here,
    // because we want `beadm list` to see all the boot environments when it
    // triggers activation, and that means that we have to populate all of the
    // objects *before* we request ownership of the well-known name.
    //
    // Instead, start by registering the manager.
    let connection = builder
        .serve_at(BOOT_ENV_PATH, BootEnvironmentManager::new(client))?
        .build()
        .await?;

    // Populate the tree of boot environment objects.
    let iface_ref = connection
        .object_server()
        .interface::<_, BootEnvironmentManager<T>>(BOOT_ENV_PATH)
        .await?;
    let manager = iface_ref.get().await;
    manager.refresh(&connection.object_server()).await?;

    // Add the ObjectManager interface *after* the initial population of boot
    // environment objects to avoid emitting signals before anyone is listening
    // to them.
    connection
        .object_server()
        .at(BOOT_ENV_PATH, zbus::fdo::ObjectManager)
        .await?;

    // Finally, request ownership of the well-known name.
    connection.request_name(SERVICE_NAME).await?;

    let bus = if use_session_bus { "session" } else { "system" };
    tracing::info!(service_name = SERVICE_NAME, bus, "D-Bus service started");

    // Wait up to five minutes of inactivity before shutting down again.
    let mut idle_count = 0;
    while idle_count < 5 {
        if connection
            .monitor_activity()
            .wait_timeout(std::time::Duration::from_secs(60))
            .is_none()
        {
            idle_count += 1;
        } else {
            tracing::trace!("Activity detected, reseting idle timeout");
            idle_count = 0;
        }
        // Periodically refresh objects in case they are changed out from under
        // us (by e.g. a direct zfs CLI call).
        if let Err(e) = manager.refresh(&connection.object_server()).await {
            tracing::error!("Error refreshing objects: {}", e);
        }
    }
    tracing::info!(
        service_name = SERVICE_NAME,
        "D-Bus service stopping due to inactivity"
    );
    // Emulate systemd's bus_event_loop_with_idle() and notify that we're
    // stopping before releasing the name. Apparently this results in better
    // queuing behaviour.
    let _ = sd_notify::notify(false, &[sd_notify::NotifyState::Stopping]);
    connection.release_name(SERVICE_NAME).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::be::EmulatorClient;

    /// Connect directly to a boot environment service as root, without a
    /// message bus.
    ///
    /// Returns the connections for the caller and the service.
    async fn connect(client: Arc<Mutex<EmulatorClient>>) -> (zbus::Connection, zbus::Connection) {
        connect_as(0, client).await
    }

    /// Connect directly to a boot environment service as a given user. Polkit
    /// is not available, so only root is authorized to make changes.
    async fn connect_as(
        uid: u32,
        client: Arc<Mutex<EmulatorClient>>,
    ) -> (zbus::Connection, zbus::Connection) {
        let active_root = client.lock().unwrap().active_root().cloned();
        let manager = BootEnvironmentManager {
            active_root,
            client,
            guids: Default::default(),
        };
        let (ours, theirs) = tokio::net::UnixStream::pair().unwrap();
        let service = zbus::connection::Builder::unix_stream(theirs)
            .server(zbus::Guid::generate())
            .unwrap()
            .p2p()
            .serve_at(BOOT_ENV_PATH, manager)
            .unwrap()
            .serve_at(BOOT_ENV_PATH, zbus::fdo::ObjectManager)
            .unwrap()
            .build();
        let service = tokio::spawn(service);
        let caller = zbus::connection::Builder::unix_stream(ours)
            .p2p()
            .serve_at("/org/freedesktop/DBus", FakeBus { uid })
            .unwrap()
            .build()
            .await
            .unwrap();
        caller.set_unique_name(":1.1").unwrap();
        (caller, service.await.unwrap().unwrap())
    }

    /// A stand-in for the message bus where all callers are the same user.
    struct FakeBus {
        uid: u32,
    }

    #[interface(name = "org.freedesktop.DBus")]
    impl FakeBus {
        fn get_connection_unix_user(&self, _bus_name: &str) -> u32 {
            self.uid
        }
    }

    /// Call a method on an object belonging to the service.
    async fn call<B>(
        conn: &zbus::Connection,
        path: &str,
        interface: &str,
        method: &str,
        body: &B,
    ) -> zbus::Result<zbus::Message>
    where
        B: serde::Serialize + zvariant::DynamicType,
    {
        conn.call_method(None::<&str>, path, Some(interface), method, body)
            .await
    }

    /// Call a method on the boot environment manager.
    async fn call_manager<B>(conn: &zbus::Connection, method: &str, body: &B) -> zbus::Result<()>
    where
        B: serde::Serialize + zvariant::DynamicType,
    {
        call(conn, BOOT_ENV_PATH, MANAGER_INTERFACE, method, body)
            .await
            .map(|_| ())
    }

    /// Get the paths of all boot environment objects.
    async fn object_paths(conn: &zbus::Connection) -> HashSet<String> {
        let interface = "org.freedesktop.DBus.ObjectManager";
        let reply = call(conn, BOOT_ENV_PATH, interface, "GetManagedObjects", &())
            .await
            .unwrap();
        let objects: zbus::fdo::ManagedObjects = reply.body().deserialize().unwrap();
        objects.keys().map(|path| path.to_string()).collect()
    }

    /// Get the object paths expected for a client's boot environments.
    fn expected_paths(client: &Mutex<impl Client>) -> HashSet<String> {
        let bes = client.lock().unwrap().get_boot_environments(None).unwrap();
        bes.iter()
            .map(|be| be_object_path(be.guid).to_string())
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_concurrent_changes() {
        let client = Arc::new(Mutex::new(EmulatorClient::sampled()));
        let (conn, _service) = connect(client.clone()).await;
        call_manager(&conn, "Refresh", &()).await.unwrap();

        let no_props: Vec<String> = Vec::new();
        let tasks: Vec<_> = (0..8)
            .map(|task| {
                let (conn, no_props) = (conn.clone(), no_props.clone());
                tokio::spawn(async move {
                    for i in 0..20 {
                        let name = format!("be-{task}-{i}");
                        call_manager(&conn, "CreateEmpty", &(&name, "", &no_props, ""))
                            .await
                            .unwrap();
                        call_manager(&conn, "Destroy", &(&name, false, false, ""))
                            .await
                            .unwrap();
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.unwrap();
        }

        call_manager(&conn, "Refresh", &()).await.unwrap();
        assert_eq!(object_paths(&conn).await, expected_paths(&client));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_client_proxy() {
        let client = Arc::new(Mutex::new(EmulatorClient::sampled()));
        let (conn, _service) = connect(client.clone()).await;
        let proxy = ClientProxy {
            active_root: client.lock().unwrap().active_root().cloned(),
            connection: conn.into(),
        };
        let list = |root: Option<&Root>| {
            let client = client.lock().unwrap();
            client.get_boot_environments(root).unwrap()
        };
        let find = |name: &str| list(None).into_iter().find(|be| be.name == name);
        let alt = Label::Name("alt".to_string());
        let backup = Label::Snapshot("alt".to_string(), "backup".to_string());

        // The client makes blocking calls, which async code can't do directly.
        tokio::task::block_in_place(|| {
            proxy
                .create("new", Some("A clone"), Some(&alt), &[], None)
                .unwrap();
            assert_eq!(find("new").unwrap().description.unwrap(), "A clone");
            proxy
                .create_empty("empty", Some("Empty"), None, &[], None)
                .unwrap();
            assert_eq!(find("empty").unwrap().description.unwrap(), "Empty");

            proxy.activate("alt", true, None).unwrap();
            assert!(find("alt").unwrap().boot_once);
            proxy.clear_boot_once(None).unwrap();
            assert!(!find("alt").unwrap().boot_once);

            proxy.describe(&alt, "Changed", None).unwrap();
            assert_eq!(find("alt").unwrap().description.unwrap(), "Changed");
            proxy.auto_snapshot("alt", false, None).unwrap();
            assert!(!find("alt").unwrap().auto_snapshot);

            let mountpoint = Path::new("/mnt/test");
            let mounted = proxy.mount("alt", Some(mountpoint), MountMode::ReadOnly, None);
            assert_eq!(mounted.unwrap(), mountpoint);
            let unmounted = proxy.unmount("alt", false, None).unwrap();
            assert_eq!(unmounted.as_deref(), Some(mountpoint));

            let snapshot = proxy.snapshot(Some(&backup), None, None).unwrap();
            assert_eq!(snapshot, "alt@backup");
            assert_eq!(proxy.get_snapshots("alt", None).unwrap().len(), 1);
            proxy.destroy(&backup, false, false, None).unwrap();

            proxy.rename("new", "renamed", None).unwrap();
            assert!(find("renamed").is_some());
            let renamed = Label::Name("renamed".to_string());
            proxy.destroy(&renamed, false, false, None).unwrap();
            assert!(find("renamed").is_none());

            proxy.init("zfake").unwrap();

            let root = Root::from_str("zfake/OTHER").unwrap();
            let source = Label::Name("source".to_string());
            proxy
                .create_empty("source", None, None, &[], Some(&root))
                .unwrap();
            proxy
                .create("clone", None, Some(&source), &[], Some(&root))
                .unwrap();
            assert_eq!(list(Some(&root)).len(), 2);

            let mut listed = proxy.get_boot_environments(None).unwrap();
            let mut expected = list(None);
            listed.sort_by_key(|be| be.guid);
            expected.sort_by_key(|be| be.guid);
            assert_eq!(listed, expected);
        });
    }

    /// Get the names of all methods on an interface.
    async fn method_names(conn: &zbus::Connection, path: &str, interface: &str) -> HashSet<String> {
        let introspectable = "org.freedesktop.DBus.Introspectable";
        let reply = call(conn, path, introspectable, "Introspect", &())
            .await
            .unwrap();
        let xml: String = reply.body().deserialize().unwrap();
        let (_, xml) = xml
            .split_once(&format!("<interface name=\"{interface}\">"))
            .unwrap();
        let (xml, _) = xml.split_once("</interface>").unwrap();
        xml.split("<method name=\"")
            .skip(1)
            .map(|method| method.split('"').next().unwrap().to_string())
            .collect()
    }

    #[tokio::test]
    async fn test_changes_require_authorization() {
        let client = Arc::new(Mutex::new(EmulatorClient::sampled()));
        let (conn, _service) = connect_as(1000, client.clone()).await;
        call_manager(&conn, "Refresh", &()).await.unwrap();
        let before = client.lock().unwrap().get_boot_environments(None).unwrap();

        let is_denied = |result: zbus::Result<zbus::Message>| match result {
            Err(zbus::Error::MethodError(name, _, _)) => {
                name == "org.freedesktop.DBus.Error.AccessDenied"
            }
            _ => false,
        };
        let mut checked = HashSet::new();
        macro_rules! assert_denied {
            ($path:expr, $interface:expr, $method:expr, $body:expr) => {
                let result = call(&conn, $path, $interface, $method, &$body).await;
                assert!(is_denied(result), "{} should be denied", $method);
                checked.insert($method.to_string());
            };
        }
        let no_props: Vec<String> = Vec::new();

        let (path, iface) = (BOOT_ENV_PATH, MANAGER_INTERFACE);
        assert_denied!(path, iface, "Activate", ("alt", false, ""));
        assert_denied!(path, iface, "ClearTemporaryActivations", ("",));
        assert_denied!(path, iface, "Create", ("new", "", "", &no_props, ""));
        assert_denied!(path, iface, "CreateEmpty", ("new", "", &no_props, ""));
        assert_denied!(path, iface, "Describe", ("alt", "Changed", ""));
        assert_denied!(path, iface, "Destroy", ("alt", false, false, ""));
        assert_denied!(path, iface, "DestroySnapshot", ("alt", "backup", ""));
        assert_denied!(path, iface, "Init", ("zfake",));
        assert_denied!(path, iface, "Mount", ("alt", "/mnt", false, ""));
        assert_denied!(path, iface, "Rename", ("alt", "new", ""));
        assert_denied!(path, iface, "Rollback", ("alt", "backup", false, ""));
        assert_denied!(path, iface, "SetAutoSnapshot", ("alt", false, ""));
        assert_denied!(path, iface, "Snapshot", ("alt", "", ""));
        assert_denied!(path, iface, "Unmount", ("alt", false, ""));

        // Everything else must be read-only.
        let unchecked = &method_names(&conn, path, iface).await - &checked;
        let read_only = ["GetSnapshots", "Refresh"].map(String::from);
        assert_eq!(unchecked, HashSet::from(read_only));

        checked.clear();
        let path = be_object_path(EmulatorClient::generate_guid("alt"));
        let (path, iface) = (path.as_str(), BOOT_ENV_INTERFACE);
        assert_denied!(path, iface, "Activate", (false,));
        assert_denied!(path, iface, "Describe", ("Changed",));
        assert_denied!(path, iface, "Destroy", (false, false));
        assert_denied!(path, iface, "DestroySnapshot", ("backup",));
        assert_denied!(path, iface, "Mount", ("/mnt", false));
        assert_denied!(path, iface, "Rename", ("new",));
        assert_denied!(path, iface, "Rollback", ("backup", false));
        assert_denied!(path, iface, "Snapshot", ("", ""));
        assert_denied!(path, iface, "Unmount", (false,));

        let unchecked = &method_names(&conn, path, iface).await - &checked;
        assert_eq!(unchecked, HashSet::from(["GetSnapshots".to_string()]));

        let args = (iface, "AutoSnapshot", zvariant::Value::from(false));
        assert_denied!(path, "org.freedesktop.DBus.Properties", "Set", args);

        let after = client.lock().unwrap().get_boot_environments(None).unwrap();
        assert_eq!(after, before);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_object_methods() {
        let client = Arc::new(Mutex::new(EmulatorClient::sampled()));
        let (conn, _service) = connect(client).await;
        call_manager(&conn, "Refresh", &()).await.unwrap();
        let blocking_conn = blocking::Connection::from(conn.clone());
        let messages = blocking::MessageIterator::from(&blocking_conn);

        let path = be_object_path(EmulatorClient::generate_guid("alt"));
        macro_rules! call {
            ($method:expr, $body:expr) => {
                call(&conn, &path, BOOT_ENV_INTERFACE, $method, &$body)
                    .await
                    .unwrap()
            };
        }
        call!("Activate", (true,));
        call!("Describe", ("Changed",));
        call!("Mount", ("/mnt", true));
        let args = (
            BOOT_ENV_INTERFACE,
            "AutoSnapshot",
            zvariant::Value::from(false),
        );
        call(
            &conn,
            &path,
            "org.freedesktop.DBus.Properties",
            "Set",
            &args,
        )
        .await
        .unwrap();
        let reply = call!("Snapshot", ("backup", ""));
        assert_eq!(reply.body().deserialize::<String>().unwrap(), "alt@backup");
        let reply = call!("GetSnapshots", ());
        let snapshots: Vec<(String, Root, String, u64, i64)> = reply.body().deserialize().unwrap();
        assert_eq!(snapshots.len(), 1);
        call!("DestroySnapshot", ("backup",));
        call!("Rename", ("renamed",));
        call!("Unmount", (false,));
        call!("Destroy", (false, false));

        // Changes should be signalled until the object is removed.
        let mut changes = Vec::new();
        tokio::task::block_in_place(|| {
            for message in messages {
                let message = message.unwrap();
                let header = message.header();
                match header.member().map(|member| member.as_str()) {
                    Some("InterfacesRemoved") => break,
                    Some("PropertiesChanged") if header.path() == Some(&path) => {}
                    _ => continue,
                }
                let body = message.body();
                let (_, changed, _): (&str, HashMap<&str, zvariant::Value>, Vec<&str>) =
                    body.deserialize().unwrap();
                changes.extend(
                    changed
                        .iter()
                        .map(|(name, value)| format!("{name}={value}")),
                );
            }
        });
        assert_eq!(
            changes,
            [
                "BootOnce=true",
                "Description=\"Changed\"",
                "Mountpoint=\"/mnt\"",
                "AutoSnapshot=false",
                "Name=\"renamed\"",
                "Mountpoint=\"\"",
            ]
        );
    }

    #[test]
    fn test_be_object_path() {
        assert_eq!(
            be_object_path(0xabc).as_str(),
            "/ca/kamacite/BootEnvironments/0000000000000abc"
        );
    }

    #[tokio::test]
    async fn test_set_auto_snapshot_with_pending_changes() {
        let client = Arc::new(Mutex::new(EmulatorClient::sampled()));
        let (conn, _service) = connect(client.clone()).await;
        call_manager(&conn, "Refresh", &()).await.unwrap();

        // Create a boot environment behind the daemon's back so that it
        // has an object to add.
        client
            .lock()
            .unwrap()
            .create_empty("new", None, None, &[], None)
            .unwrap();

        let path = be_object_path(EmulatorClient::generate_guid("alt"));
        let interface = "org.freedesktop.DBus.Properties";
        let value = zvariant::Value::from(false);
        let args = (BOOT_ENV_INTERFACE, "AutoSnapshot", value);
        let timeout = std::time::Duration::from_secs(10);
        tokio::time::timeout(timeout, call(&conn, &path, interface, "Set", &args))
            .await
            .expect("setting the property should not hang")
            .unwrap();

        let args = (BOOT_ENV_INTERFACE, "AutoSnapshot");
        let reply = call(&conn, &path, interface, "Get", &args).await.unwrap();
        let value: zvariant::OwnedValue = reply.body().deserialize().unwrap();
        assert!(!bool::try_from(value).unwrap());

        // The other change should be picked up without another call.
        let refreshed = async {
            while object_paths(&conn).await != expected_paths(&client) {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(timeout, refreshed)
            .await
            .expect("objects should be refreshed");
    }

    #[tokio::test]
    async fn test_object_methods_after_external_changes() {
        let client = Arc::new(Mutex::new(EmulatorClient::sampled()));
        let (conn, _service) = connect(client.clone()).await;
        let no_props: Vec<String> = Vec::new();
        call_manager(&conn, "CreateEmpty", &("other", "", &no_props, ""))
            .await
            .unwrap();
        let find = |guid: u64| {
            let bes = client.lock().unwrap().get_boot_environments(None).unwrap();
            bes.into_iter().find(|be| be.guid == guid)
        };
        let alt = EmulatorClient::generate_guid("alt");
        let other = EmulatorClient::generate_guid("other");
        let path = be_object_path(alt);

        // Swap two names behind the daemon's back.
        {
            let client = client.lock().unwrap();
            client.rename("alt", "tmp", None).unwrap();
            client.rename("other", "alt", None).unwrap();
            client.rename("tmp", "other", None).unwrap();
        }
        call(&conn, &path, BOOT_ENV_INTERFACE, "Describe", &("Changed",))
            .await
            .unwrap();
        assert_eq!(find(alt).unwrap().description.unwrap(), "Changed");
        assert_eq!(find(other).unwrap().description, None);

        // Destroy one of them and reuse its name.
        {
            let client = client.lock().unwrap();
            let label = Label::Name("other".to_string());
            client.destroy(&label, false, false, None).unwrap();
            client.rename("alt", "other", None).unwrap();
        }
        let result = call(&conn, &path, BOOT_ENV_INTERFACE, "Destroy", &(false, false)).await;
        assert!(result.unwrap_err().to_string().contains("not found"));
        assert!(find(other).is_some());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_create_with_concurrent_renames() {
        let client = Arc::new(Mutex::new(EmulatorClient::sampled()));
        let (conn, _service) = connect(client.clone()).await;

        let renames: Vec<_> = (0..4)
            .map(|_| {
                let conn = conn.clone();
                tokio::spawn(async move {
                    loop {
                        // This fails whenever there is nothing to rename.
                        let _ = call_manager(&conn, "Rename", &("new", "renamed", "")).await;
                    }
                })
            })
            .collect();
        let no_props: Vec<String> = Vec::new();
        for _ in 0..100 {
            let args = ("new", "", &no_props, "");
            let reply = call(
                &conn,
                BOOT_ENV_PATH,
                MANAGER_INTERFACE,
                "CreateEmpty",
                &args,
            )
            .await
            .unwrap();
            let path: zvariant::OwnedObjectPath = reply.body().deserialize().unwrap();
            call(&conn, &path, BOOT_ENV_INTERFACE, "Destroy", &(false, false))
                .await
                .unwrap();
        }
        // Wait for these to stop while the connection is still open.
        for task in renames {
            task.abort();
            let _ = task.await;
        }
    }

    #[tokio::test]
    async fn test_space_is_updated() {
        let client = Arc::new(Mutex::new(EmulatorClient::sampled()));
        let (conn, service) = connect(client.clone()).await;
        call_manager(&conn, "Refresh", &()).await.unwrap();

        let bes = client.lock().unwrap().get_boot_environments(None).unwrap();
        let mut current = bes.into_iter().find(|be| be.name == "alt").unwrap();
        current.space += 1024;
        let expected = current.space;
        let path = be_object_path(current.guid);
        let iface = service
            .object_server()
            .interface::<_, BootEnvironmentObject<EmulatorClient>>(&path)
            .await
            .unwrap();
        let object = iface.get().await;
        object.sync(current, iface.signal_emitter()).await.unwrap();
        assert_eq!(object.space(), expected);
    }

    #[tokio::test]
    async fn test_set_auto_snapshot_without_header() {
        let client = Arc::new(Mutex::new(EmulatorClient::sampled()));
        let (conn, service) = connect(client.clone()).await;
        call_manager(&conn, "Refresh", &()).await.unwrap();

        let path = be_object_path(EmulatorClient::generate_guid("alt"));
        let iface = service
            .object_server()
            .interface::<_, BootEnvironmentObject<EmulatorClient>>(&path)
            .await
            .unwrap();
        let object = iface.get().await;
        let result = object.set_auto_snapshot(false, None, &service).await;
        assert!(result.unwrap_err().to_string().contains("Access denied"));
        assert!(object.auto_snapshot());
    }
}
