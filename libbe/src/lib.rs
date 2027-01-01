// SPDX-License-Identifier: MPL-2.0

// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use std::path::{Path, PathBuf};
use std::str::FromStr;

use clap::ValueEnum;
use thiserror::Error as ThisError;
#[cfg(feature = "dbus")]
use zbus::{DeserializeDict, SerializeDict, Type};

mod mock;
pub mod scan;
mod validation;
mod zfs;

pub use mock::EmulatorClient;
pub use zfs::{LibZfsClient, format_zfs_bytes};

#[derive(ThisError, Debug)]
pub enum Error {
    #[error("Boot environment '{name}' not found")]
    NotFound { name: String },

    #[error("Boot environment '{name}' already exists")]
    Conflict { name: String },

    #[error("Mount point '{path}' is already in use")]
    MountPointInUse { path: String },

    #[error("Cannot destroy active boot environment '{name}'")]
    CannotDestroyActive { name: String },

    #[error("Cannot unmount active boot environment '{name}'")]
    CannotUnmountActive { name: String },

    #[error("Boot environment '{name}' has snapshots and cannot be destroyed")]
    HasSnapshots { name: String },

    #[error("Boot environment '{name}' has child datasets and cannot be destroyed")]
    HasChildren { name: String },

    #[error("Snapshot '{name}' is held and cannot be destroyed")]
    SnapshotHeld { name: String },

    #[error("Snapshot '{name}' cannot be destroyed because it has clones: {}", clones.join(", "))]
    HasClones { name: String, clones: Vec<String> },

    #[error("Snapshot '{name}' cannot be moved to a clone because '{existing}' already exists")]
    SnapshotConflict { name: String, existing: String },

    #[error("Cannot roll back to '{name}' without destroying newer snapshots: {}", snapshots.join(", "))]
    HasNewerSnapshots {
        name: String,
        snapshots: Vec<String>,
    },

    #[error("Cannot roll back to '{name}' because there are newer bookmarks: {}", bookmarks.join(", "))]
    HasNewerBookmarks {
        name: String,
        bookmarks: Vec<String>,
    },

    #[error("Invalid boot environment name '{name}': {reason}")]
    InvalidName { name: String, reason: String },

    #[error("Invalid path: '{path}'")]
    InvalidPath { path: String },

    #[error("Boot environment name '{name}' is currently mounted at '{mountpoint}'")]
    Mounted { name: String, mountpoint: String },

    #[error("Boot environment '{name}' is already mounted read-write at '{mountpoint}'")]
    MountedReadWrite { name: String, mountpoint: String },

    #[error("Boot environment '{name}' must be mounted to access its contents")]
    NotMounted { name: String },

    #[error("Invalid property '{name}={value}'")]
    InvalidProp { name: String, value: String },

    #[error("The root filesystem is not a ZFS boot environment")]
    NoActiveBootEnvironment,

    #[error("Invalid boot environment root: '{name}'")]
    InvalidBootEnvironmentRoot { name: String },

    #[error(transparent)]
    LibzfsError(#[from] zfs::LibzfsError),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[cfg(feature = "dbus")]
    #[error("D-Bus error: {0}")]
    ZbusError(zbus::Error),
}

#[cfg(feature = "dbus")]
impl From<Error> for zbus::fdo::Error {
    fn from(err: Error) -> Self {
        match err {
            Error::NotFound { .. } => zbus::fdo::Error::UnknownObject(err.to_string()),
            Error::Conflict { .. } => zbus::fdo::Error::ObjectPathInUse(err.to_string()),
            Error::MountPointInUse { .. } => zbus::fdo::Error::NotSupported(err.to_string()),
            Error::CannotDestroyActive { .. } => zbus::fdo::Error::NotSupported(err.to_string()),
            Error::CannotUnmountActive { .. } => zbus::fdo::Error::NotSupported(err.to_string()),
            Error::HasSnapshots { .. } => zbus::fdo::Error::NotSupported(err.to_string()),
            Error::HasChildren { .. } => zbus::fdo::Error::NotSupported(err.to_string()),
            Error::SnapshotHeld { .. } => zbus::fdo::Error::NotSupported(err.to_string()),
            Error::HasClones { .. } => zbus::fdo::Error::NotSupported(err.to_string()),
            Error::SnapshotConflict { .. } => zbus::fdo::Error::NotSupported(err.to_string()),
            Error::HasNewerSnapshots { .. } => zbus::fdo::Error::NotSupported(err.to_string()),
            Error::HasNewerBookmarks { .. } => zbus::fdo::Error::NotSupported(err.to_string()),
            Error::InvalidName { .. } => zbus::fdo::Error::InvalidArgs(err.to_string()),
            Error::InvalidPath { .. } => zbus::fdo::Error::InvalidArgs(err.to_string()),
            Error::Mounted { .. } => zbus::fdo::Error::NotSupported(err.to_string()),
            Error::MountedReadWrite { .. } => zbus::fdo::Error::NotSupported(err.to_string()),
            Error::NotMounted { .. } => zbus::fdo::Error::NotSupported(err.to_string()),
            Error::InvalidProp { .. } => zbus::fdo::Error::InvalidArgs(err.to_string()),
            Error::NoActiveBootEnvironment => zbus::fdo::Error::Failed(err.to_string()),
            Error::InvalidBootEnvironmentRoot { .. } => {
                zbus::fdo::Error::InvalidArgs(err.to_string())
            }
            Error::Io(err) => {
                let e: zbus::Error = From::from(err);
                e.into()
            }
            Error::LibzfsError(_) => zbus::fdo::Error::Failed(err.to_string()),
            Error::ZbusError(e) => e.into(),
        }
    }
}

// Deriving this would also make it the source, and print the message twice.
#[cfg(feature = "dbus")]
impl From<zbus::Error> for Error {
    fn from(err: zbus::Error) -> Self {
        Error::ZbusError(err)
    }
}

#[cfg(feature = "dbus")]
impl From<Error> for zbus::Error {
    fn from(err: Error) -> Self {
        match err {
            Error::ZbusError(inner) => inner,
            err => zbus::fdo::Error::from(err).into(),
        }
    }
}

impl Error {
    pub fn not_found(be_name: &str) -> Self {
        Error::NotFound {
            name: be_name.to_string(),
        }
    }

    pub fn conflict(be_name: &str) -> Self {
        Error::Conflict {
            name: be_name.to_string(),
        }
    }

    pub fn mounted(name: &str, mountpoint: &Path) -> Self {
        Error::Mounted {
            name: name.to_string(),
            mountpoint: mountpoint.display().to_string(),
        }
    }

    pub fn invalid_prop(name: &str, value: &str) -> Self {
        Error::InvalidProp {
            name: name.to_string(),
            value: value.to_string(),
        }
    }

    pub fn not_mounted(name: &str) -> Self {
        Error::NotMounted {
            name: name.to_string(),
        }
    }

    pub fn invalid_root(name: &str) -> Self {
        Error::InvalidBootEnvironmentRoot {
            name: name.to_string(),
        }
    }

    pub fn has_snapshots(name: &str) -> Self {
        Error::HasSnapshots {
            name: name.to_string(),
        }
    }
}

/// Whether a boot environment is mounted read-write (the default) or
/// read-only.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, ValueEnum)]
pub enum MountMode {
    /// Mount read-write.
    #[value(name = "rw")]
    ReadWrite,
    /// Mount read-only.
    #[value(name = "ro")]
    ReadOnly,
}

#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "dbus", derive(SerializeDict, DeserializeDict, Type))]
#[cfg_attr(feature = "dbus", zbus(signature = "a{sv}", rename_all = "PascalCase"))]
pub struct BootEnvironment {
    /// The name of this boot environment.
    pub name: String,
    /// The boot environment root.
    pub root: Root,
    /// The ZFS dataset GUID.
    pub guid: u64,
    /// A description for this boot environment, if any.
    pub description: Option<String>,
    /// Whether automatic snapshots (e.g. before APT operations) are enabled.
    pub auto_snapshot: bool,
    /// If the boot environment is currently mounted, this is its mountpoint.
    pub mountpoint: Option<PathBuf>,
    /// Whether the system is currently booted into this boot environment.
    pub active: bool,
    /// Whether the system will reboot into this environment.
    pub next_boot: bool,
    /// Whether the system will reboot into this environment temporarily.
    pub boot_once: bool,
    /// Bytes on the filesystem associated with this boot environment.
    pub space: u64,
    /// Unix timestamp for when this boot environment was created.
    pub created: i64,
}

#[derive(Clone)]
pub struct Snapshot {
    /// The name of this snapshot (e.g., `default@snapshot`).
    pub name: String,
    /// The boot environment root.
    pub root: Root,
    /// Optional description for this snapshot.
    pub description: Option<String>,
    /// Bytes used by this snapshot.
    pub space: u64,
    /// Unix timestamp for when this snapshot was created.
    pub created: i64,
}

/// Represents either a named boot environment or a snapshot of one. Used for
/// operations that are valid for either.
#[derive(Debug, Clone)]
pub enum Label {
    /// A named boot environment.
    Name(String),
    /// A snapshot of a named boot environment.
    Snapshot(String, String),
}

impl FromStr for Label {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if let Some((name, snapshot)) = s.split_once('@') {
            if name.is_empty() {
                return Err(Error::InvalidName {
                    name: s.to_string(),
                    reason: "boot environment name cannot be empty".to_string(),
                });
            }
            if snapshot.is_empty() {
                return Err(Error::InvalidName {
                    name: s.to_string(),
                    reason: "snapshot name cannot be empty".to_string(),
                });
            }
            if snapshot.contains("@") {
                return Err(Error::InvalidName {
                    name: s.to_string(),
                    reason: "too many '@' characters".to_string(),
                });
            }
            Ok(Label::Snapshot(name.to_string(), snapshot.to_string()))
        } else {
            if s.is_empty() {
                return Err(Error::InvalidName {
                    name: s.to_string(),
                    reason: "boot environment name cannot be empty".to_string(),
                });
            }
            Ok(Label::Name(s.to_string()))
        }
    }
}

impl std::fmt::Display for Label {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Label::Name(name) => write!(f, "{}", name),
            Label::Snapshot(name, snapshot) => write!(f, "{}@{}", name, snapshot),
        }
    }
}

/// A "boot environment root", i.e. a dataset whose children are all boot
/// environments.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "dbus", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "dbus", serde(transparent))]
pub struct Root {
    path: String,
}

impl Root {
    pub(crate) fn from(dataset: zfs::DatasetName) -> Self {
        Self {
            path: dataset.to_string(),
        }
    }

    pub(crate) fn to_dataset(&self) -> zfs::DatasetName {
        // SAFETY: Safe to unwrap because we've already validated the name as a dataset.
        zfs::DatasetName::from_str(&self.path).unwrap()
    }

    pub fn as_str(&self) -> &str {
        self.path.as_str()
    }
}

#[cfg(feature = "dbus")]
impl zbus::Type for Root {
    const SIGNATURE: &'static zbus::Signature = &zbus::Signature::Str;
}

impl FromStr for Root {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.contains("@") {
            return Err(Error::InvalidName {
                name: s.to_string(),
                reason: "cannot contain '@'".to_string(),
            });
        }
        validation::validate_dataset_name(s)?;
        Ok(Root {
            path: s.to_string(),
        })
    }
}

pub trait Client: Send + Sync {
    fn create(
        &self,
        be_name: &str,
        description: Option<&str>,
        source: Option<&Label>,
        properties: &[String],
        root: Option<&Root>,
    ) -> Result<(), Error>;

    fn create_empty(
        &self,
        be_name: &str,
        description: Option<&str>,
        host_id: Option<&str>,
        properties: &[String],
        root: Option<&Root>,
    ) -> Result<(), Error>;

    fn destroy(
        &self,
        target: &Label,
        force_unmount: bool,
        snapshots: bool,
        root: Option<&Root>,
    ) -> Result<(), Error>;

    fn mount(
        &self,
        be_name: &str,
        mountpoint: Option<&Path>,
        mode: MountMode,
        root: Option<&Root>,
    ) -> Result<PathBuf, Error>;

    fn unmount(
        &self,
        be_name: &str,
        force: bool,
        root: Option<&Root>,
    ) -> Result<Option<PathBuf>, Error>;

    fn hostid(&self, be_name: &str, root: Option<&Root>) -> Result<Option<u32>, Error>;

    fn rename(&self, be_name: &str, new_name: &str, root: Option<&Root>) -> Result<(), Error>;

    fn activate(&self, be_name: &str, temporary: bool, root: Option<&Root>) -> Result<(), Error>;

    /// Clear temporary boot environment activation.
    fn clear_boot_once(&self, root: Option<&Root>) -> Result<(), Error>;

    /// Roll back to an earlier snapshot. This fails if there are any newer
    /// snapshots, unless `destroy_snapshots` is set. Snapshots that have clones
    /// are never destroyed.
    fn rollback(
        &self,
        be_name: &str,
        snapshot: &str,
        destroy_snapshots: bool,
        root: Option<&Root>,
    ) -> Result<(), Error>;

    /// Get a snapshot of the boot environments.
    fn get_boot_environments(&self, root: Option<&Root>) -> Result<Vec<BootEnvironment>, Error>;

    /// Get snapshots for a specific boot environment.
    fn get_snapshots(&self, be_name: &str, root: Option<&Root>) -> Result<Vec<Snapshot>, Error>;

    /// Create a snapshot of a source boot environment. When `source` is None,
    /// snapshot the active boot environment.
    ///
    /// Returns the final snapshot name (e.g. `be@snapshot`).
    fn snapshot(
        &self,
        source: Option<&Label>,
        description: Option<&str>,
        root: Option<&Root>,
    ) -> Result<String, Error>;

    /// Create the ZFS dataset layout for boot environments. It is not an error
    /// if the required datasets already exist.
    fn init(&self, pool: &str) -> Result<(), Error>;

    /// Set the description for an existing boot environment or snapshot.
    fn describe(&self, target: &Label, description: &str, root: Option<&Root>)
    -> Result<(), Error>;

    /// Enable or disable automatic snapshots for a boot environment.
    fn auto_snapshot(&self, name: &str, enabled: bool, root: Option<&Root>) -> Result<(), Error>;

    /// Get the active boot environment root, if any.
    fn active_root(&self) -> Option<&Root>;
}

/// Generate a snapshot name based on the current time.
///
/// This is similar to the behaviour of FreeBSD's `bectl create` command.
pub(crate) fn generate_snapshot_name() -> String {
    // Currently an RFC 3339-style timestamp.
    chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

/// Generate (but do not create) a temporary mountpoint directory name for a
/// boot environment.
pub(crate) fn generate_temp_mountpoint() -> PathBuf {
    // Use a two-character alphanumeric directory name. 36x36 possible
    // combinations seems like plenty, and this way it fits into the MOUNTPOINT
    // column of `beadm list` nicely.
    const CHARS: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut tempname = String::with_capacity(2);
    loop {
        for _ in 0..2 {
            // SAFETY: If we can't generate a random number, it is the perfect
            // time to panic.
            let index: usize = (getrandom::u64().unwrap() as usize) % CHARS.len();
            tempname.push(CHARS[index] as char);
        }
        let path = PathBuf::from(format!("/run/be/{}", tempname));
        if !path.exists() {
            return path;
        }
        tempname.clear();
    }
}

/// Check if a mountpoint directory looks like one of our temporary ones.
pub fn is_temp_mountpoint(path: &PathBuf) -> bool {
    if path.starts_with(std::path::Path::new("/run/be")) {
        return true;
    }
    // Check the old tempfile approach in case beadm was updated while some
    // mounts were already in place.
    let prefix = std::env::temp_dir().join("be_mount.");
    // Safe to unwrap because we know the prefix is valid UTF-8.
    path.to_string_lossy().starts_with(prefix.to_str().unwrap())
}

/// Parse a "property=value" string into a (property, value) tuple.
///
/// Validates format only.
pub fn parse_property(prop_string: &str) -> Result<(&str, &str), Error> {
    let parts: Vec<&str> = prop_string.splitn(2, '=').collect();

    if parts.len() != 2 {
        return Err(Error::invalid_prop(prop_string, ""));
    }

    let (name, value) = (parts[0], parts[1]);

    if name.is_empty() {
        return Err(Error::invalid_prop("", value));
    }

    if value.is_empty() {
        return Err(Error::invalid_prop(name, ""));
    }

    Ok((name, value))
}

/// Parse the "property=value" strings used to create a boot environment.
///
/// Properties that boot environments rely on can't be overridden.
pub(crate) fn parse_be_properties(properties: &[String]) -> Result<Vec<(&str, &str)>, Error> {
    properties
        .iter()
        .map(|prop_string| match parse_property(prop_string)? {
            (name @ ("canmount" | "mountpoint"), value) => Err(Error::invalid_prop(name, value)),
            property => Ok(property),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "dbus")]
    #[test]
    fn test_dbus_error_conversion() {
        let err = zbus::Error::from(Error::not_found("missing"));
        assert_eq!(
            err,
            zbus::fdo::Error::UnknownObject("Boot environment 'missing' not found".to_string())
                .into()
        );
        // The message already includes the original error.
        assert!(std::error::Error::source(&Error::from(err)).is_none());
    }

    #[test]
    fn test_temp_mountpoints() {
        let generated = generate_temp_mountpoint();
        assert!(is_temp_mountpoint(&generated));
        assert!(is_temp_mountpoint(&PathBuf::from("/run/be/mounted")));
        assert!(is_temp_mountpoint(
            &std::env::temp_dir().join("be_mount.abc123")
        ));
        assert!(!is_temp_mountpoint(&PathBuf::from("/mnt/custom")));
        assert!(!is_temp_mountpoint(&PathBuf::from("/")));
    }

    #[test]
    fn test_label_parsing() {
        let label: Label = "alt".parse().unwrap();
        assert!(matches!(&label, Label::Name(name) if name == "alt"));
        assert_eq!(label.to_string(), "alt");

        let label: Label = "alt@backup".parse().unwrap();
        assert!(matches!(&label, Label::Snapshot(name, snapshot)
            if name == "alt" && snapshot == "backup"));
        assert_eq!(label.to_string(), "alt@backup");

        for invalid in ["", "@backup", "alt@", "alt@backup@extra"] {
            assert!(invalid.parse::<Label>().is_err());
        }
    }

    #[test]
    fn test_parse_property_valid() {
        // Basic property
        let (name, value) = parse_property("compression=lz4").unwrap();
        assert_eq!(name, "compression");
        assert_eq!(value, "lz4");

        // User property
        let (name, value) = parse_property("org.example:tag=production").unwrap();
        assert_eq!(name, "org.example:tag");
        assert_eq!(value, "production");

        // Quota property
        let (name, value) = parse_property("quota=10G").unwrap();
        assert_eq!(name, "quota");
        assert_eq!(value, "10G");

        // Property that clients may protect (but parse_property accepts)
        let (name, value) = parse_property("canmount=noauto").unwrap();
        assert_eq!(name, "canmount");
        assert_eq!(value, "noauto");

        let (name, value) = parse_property("mountpoint=/").unwrap();
        assert_eq!(name, "mountpoint");
        assert_eq!(value, "/");

        // Value containing equals sign
        let (name, value) = parse_property("mountpoint=/mnt/data").unwrap();
        assert_eq!(name, "mountpoint");
        assert_eq!(value, "/mnt/data");

        // Multiple equals in value
        let (name, value) = parse_property("prop=val=ue").unwrap();
        assert_eq!(name, "prop");
        assert_eq!(value, "val=ue");
    }

    #[test]
    fn test_parse_property_invalid() {
        // No equals sign
        assert!(parse_property("invalid").is_err());

        // Empty name
        assert!(parse_property("=value").is_err());

        // Empty value
        assert!(parse_property("property=").is_err());

        // Just equals
        assert!(parse_property("=").is_err());

        // Empty string
        assert!(parse_property("").is_err());
    }

    #[test]
    fn test_parse_be_properties() {
        let parse = |props: &[&str]| {
            let props: Vec<String> = props.iter().map(|prop| prop.to_string()).collect();
            parse_be_properties(&props).map(|parsed| parsed.len())
        };
        assert_eq!(parse(&[]).unwrap(), 0);
        assert_eq!(parse(&["compression=lz4", "quota=10G"]).unwrap(), 2);
        assert!(parse(&["compression=lz4", "invalid"]).is_err());
        assert!(parse(&["compression=lz4", "canmount=on"]).is_err());
        assert!(parse(&["mountpoint=/mnt"]).is_err());
    }
}
