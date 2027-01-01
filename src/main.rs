// SPDX-License-Identifier: MPL-2.0

// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use std::path::PathBuf;

use anyhow::{Context, Result};
use chrono::TimeZone;
use clap::{CommandFactory, Parser, Subcommand, ValueEnum, error::ErrorKind};

use be::{
    BootEnvironment, Client, EmulatorClient, Error, Label, LibZfsClient, MountMode, Root, Snapshot,
    format_zfs_bytes, is_temp_mountpoint, scan,
};

#[cfg(feature = "dbus")]
mod dbus;
#[cfg(feature = "hooks")]
mod hooks;

#[derive(Parser)]
#[command(
    version,
    about = "Boot Environment Administration",
    after_help = "See 'man beadm' for more details and example workflows."
)]
struct Cli {
    /// Set the boot environment root
    ///
    /// The boot environment root is a dataset whose children are all boot
    /// environments. Defaults to the parent dataset of the active boot
    /// environment.
    #[arg(
        name = "beroot", // Match bectl's "beroot" naming convention.
        short = 'r',
        global = true,
        help_heading = "Global options"
    )]
    root: Option<Root>,

    /// Verbose output
    #[arg(short = 'v', global = true, help_heading = "Global options")]
    verbose: bool,

    /// Client implementation
    #[arg(
        long = "client",
        global = true,
        help_heading = "Global options",
        default_value = "default"
    )]
    client: ClientType,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Mark a boot environment as the default root filesystem.
    Activate {
        /// The boot environment to activate.
        #[arg(value_name = "name", required_unless_present = "deactivate")]
        be_name: Option<String>,

        /// Activate the boot environment only for the next boot.
        #[arg(short = 't', conflicts_with = "deactivate")]
        temporary: bool,

        /// Remove any temporary activations instead.
        #[arg(short = 'T', conflicts_with = "temporary")]
        deactivate: bool,
    },
    /// Create a new boot environment.
    Create {
        /// A name for the new boot environment.
        #[arg(value_name = "name")]
        be_name: String,

        /// Activate the new boot environment after creating it.
        #[arg(short = 'a', conflicts_with = "temp_activate")]
        activate: bool,

        /// Temporarily activate the new boot environment after creating it.
        #[arg(short = 't', conflicts_with = "activate")]
        temp_activate: bool,

        /// An optional description for the new boot environment.
        #[arg(short = 'd', value_name = "desc")]
        description: Option<String>,

        /// Create the new boot environment from this boot environment or
        /// snapshot (in the form 'name' or 'name@snapshot'), rather than the
        /// active one.
        #[arg(short = 'e', value_name = "source", conflicts_with = "empty")]
        source: Option<Label>,

        /// Set additional ZFS properties for the new boot environment (in
        /// 'property=value' format).
        #[arg(short = 'o', value_name = "property=value")]
        property: Vec<String>,

        /// Create an empty boot environment instead of cloning another boot
        /// environment or snapshot.
        #[arg(long, conflicts_with_all = vec!["source", "activate", "temp_activate"])]
        empty: bool,

        /// Set the host ID for empty boot environments. Defaults to the value
        /// in /etc/hostid
        #[arg(long, hide = true)]
        host_id: Option<String>,

        /// Set a description for an empty boot environment using PRETTY_NAME
        /// from an os-release(5) file.
        #[arg(
            long,
            value_name = "FILE",
            value_hint = clap::ValueHint::FilePath,
            requires = "empty",
            conflicts_with = "description"
        )]
        use_os_release: Option<PathBuf>,
    },
    /// Create a snapshot of a boot environment.
    Snapshot {
        /// The boot environment and optional snapshot (in the form 'name' or
        /// 'name@snapshot').
        ///
        /// When the snapshot name is omitted, one will be generated
        /// automatically from the current time.
        #[arg(value_name = "name | name@snapshot")]
        source: Option<Label>,

        /// An optional description for the snapshot.
        #[arg(short = 'd', value_name = "desc")]
        description: Option<String>,
    },
    /// Destroy an existing boot environment or snapshot.
    ///
    /// This is permanent and does not ask for confirmation.
    Destroy {
        /// The boot environment or snapshot (in the form 'name' or
        /// 'name@snapshot').
        #[arg(value_name = "name | name@snapshot")]
        target: Label,

        /// Forcefully unmount the boot environment if needed.
        #[arg(short = 'f')]
        force_unmount: bool,

        /// Destroy snapshots of the boot environment if needed.
        #[arg(short = 's')]
        destroy_snapshots: bool,
    },
    /// List boot environments.
    ///
    /// The ACTIVE column shows 'N' for the boot environment that is active now,
    /// 'R' for the one that is active on reboot, and 'T' for one that is active
    /// on reboot temporarily, i.e. for the next boot only.
    List {
        /// Include only this boot environment.
        #[arg(value_name = "name")]
        be_name: Option<String>,

        /// Include subordinate filesystems and snapshots of each boot environment.
        #[arg(short = 'a')]
        all: bool,

        /// Include subordinate filesystems of each boot environment.
        #[arg(short = 'd', conflicts_with = "all")]
        datasets: bool,

        /// Include snapshots of each boot environment.
        #[arg(short = 's', conflicts_with = "all")]
        snapshots: bool,

        /// Omit headers and formatting, separate fields by a single tab.
        #[arg(short = 'H')]
        parseable: bool,

        /// Sort boot environments by this property, ascending.
        #[arg(
            short = 'k',
            value_name = "property",
            default_value = "date",
            conflicts_with = "sort_des"
        )]
        sort_asc: SortField,

        /// Sort boot environments by this property, descending.
        #[arg(short = 'K', value_name = "property", conflicts_with = "sort_asc")]
        sort_des: Option<SortField>,
    },
    /// Mount a boot environment.
    Mount {
        /// The boot environment to mount.
        ///
        /// The active boot environment (i.e. the current root filesystem)
        /// is already mounted and cannot have its mountpoint changed.
        #[arg(value_name = "name")]
        be_name: String,

        /// A mount point (if omitted, creates a temporary mount in /run/be).
        #[arg(value_name = "mountpoint", value_hint = clap::ValueHint::DirPath)]
        mountpoint: Option<PathBuf>,

        /// Mount as read/write or read-only.
        #[arg(short = 's', value_name = "mode", default_value = "rw")]
        mode: MountMode,
    },
    /// Unmount an inactive boot environment.
    ///
    /// Unmounting will not remove the mountpoint unless it is one we created.
    #[command(visible_alias = "umount")]
    Unmount {
        /// The boot environment.
        ///
        /// The active boot environment (i.e. the current root filesystem)
        /// cannot be unmounted.
        #[arg(value_name = "name")]
        be_name: String,

        /// Force unmounting.
        #[arg(short = 'f')]
        force: bool,
    },
    /// Rename a boot environment.
    Rename {
        /// The boot environment.
        #[arg(value_name = "name")]
        be_name: String,

        /// A new name for the boot environment.
        #[arg(value_name = "new-name")]
        new_name: String,
    },
    /// Set a description for an existing boot environment or snapshot.
    Describe {
        /// The boot environment or snapshot (in the form 'name' or
        /// 'name@snapshot').
        #[arg(value_name = "name | name@snapshot")]
        target: Label,

        /// The description to set.
        #[arg(value_name = "desc")]
        description: String,
    },
    /// Roll back a boot environment to an earlier snapshot.
    ///
    /// Any changes made since the snapshot are permanently lost. This does not
    /// ask for confirmation. To keep them, use 'beadm create -e name@snapshot'
    /// to create a new boot environment from the snapshot instead.
    Rollback {
        /// The boot environment and snapshot (in the form 'name snapshot' or
        /// 'name@snapshot').
        #[arg(value_name = "name | name@snapshot")]
        target: Label,

        /// The snapshot name, unless given as 'name@snapshot'.
        #[arg(value_name = "snapshot")]
        snapshot: Option<String>,

        /// Destroy newer snapshots of the boot environment if needed.
        #[arg(short = 's')]
        destroy_snapshots: bool,
    },
    /// Get the host ID from a boot environment.
    #[command(hide = true)]
    Hostid {
        /// The boot environment.
        be_name: String,
    },
    /// Create the ZFS dataset layout for boot environments.
    Init {
        /// The ZFS pool to target.
        pool: String,
    },
    /// Start the boot environment D-Bus daemon.
    #[cfg(feature = "dbus")]
    Daemon {
        /// Run on the session bus instead of the system bus.
        #[arg(long, hide = true)]
        user: bool,
    },
    /// APT hook integration.
    #[cfg(feature = "hooks")]
    #[command(hide = true)]
    AptHook,
}

/// Field to sort boot environments by when listing them.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, ValueEnum)]
enum SortField {
    /// Sort by name.
    Name,
    /// Sort by created date.
    Date,
    /// Sort by space.
    Space,
}

/// Client selection.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, ValueEnum)]
enum ClientType {
    /// Use the D-Bus client when available or LibZFS otherwise.
    #[value(name = "default")]
    Default,
    /// Use the D-Bus client.
    #[cfg(feature = "dbus")]
    #[value(name = "dbus")]
    DBus,
    /// Use LibZFS directly.
    #[value(name = "libzfs")]
    LibZfs,
    /// Use a mock/emulator client (for testing).
    #[value(name = "mock", hide = true)]
    Mock,
}

/// A row in `beadm list` output, either a boot environment or a snapshot.
#[derive(Clone)]
enum ListRow {
    BootEnvironment(BootEnvironment),
    Snapshot(Snapshot),
}

impl ListRow {
    fn name(&self) -> &str {
        match self {
            ListRow::BootEnvironment(be) => &be.name,
            ListRow::Snapshot(snapshot) => &snapshot.name,
        }
    }

    fn space(&self) -> u64 {
        match self {
            ListRow::BootEnvironment(be) => be.space,
            ListRow::Snapshot(snapshot) => snapshot.space,
        }
    }

    fn created(&self) -> i64 {
        match self {
            ListRow::BootEnvironment(be) => be.created,
            ListRow::Snapshot(snapshot) => snapshot.created,
        }
    }

    fn active_flags(&self) -> Option<String> {
        match self {
            ListRow::BootEnvironment(be) => format_active_flags(be),
            ListRow::Snapshot(_) => None,
        }
    }

    fn mountpoint(&self) -> Option<String> {
        match self {
            ListRow::BootEnvironment(be) => match be.mountpoint.as_ref() {
                Some(m) => Some(m.display().to_string()),
                None => None,
            },
            ListRow::Snapshot(_) => None,
        }
    }

    fn description(&self) -> Option<&str> {
        match self {
            ListRow::BootEnvironment(be) => be.description.as_deref(),
            ListRow::Snapshot(snapshot) => snapshot.description.as_deref(),
        }
    }
}

fn format_active_flags(be: &BootEnvironment) -> Option<String> {
    if !be.next_boot && !be.active && !be.boot_once {
        return None;
    }
    let mut flags = String::new();
    if be.active {
        flags.push('N');
    }
    if be.next_boot {
        flags.push('R');
    }
    if be.boot_once {
        flags.push('T');
    }
    Some(flags)
}

fn format_timestamp(timestamp: i64) -> String {
    // Always use UTC for unit tests.
    if cfg!(test) {
        match chrono::Utc.timestamp_opt(timestamp, 0) {
            chrono::LocalResult::Single(dt) => dt.format("%Y-%m-%d %H:%M").to_string(),
            _ => format!("{}", timestamp),
        }
    } else {
        match chrono::Local.timestamp_opt(timestamp, 0) {
            chrono::LocalResult::Single(dt) => dt.format("%Y-%m-%d %H:%M").to_string(),
            _ => format!("{}", timestamp),
        }
    }
}

/// Options to control printing boot environments with `beadm list`.
struct PrintOptions<'a> {
    be_name: &'a Option<String>,
    sort_field: SortField,
    descending: bool,
    parseable: bool,
    snapshots: bool,
}

/// Prints a list of boot environments in the traditional `beadm list` format.
fn print_boot_environments<T: Client>(
    client: &T,
    root: Option<&Root>,
    mut writer: impl std::io::Write,
    options: PrintOptions,
) -> Result<(), Error> {
    let mut bes = client.get_boot_environments(root)?;

    // Allow narrowing the output to a single boot environment (if it exists).
    if let Some(filter_name) = options.be_name {
        bes.retain(|be| be.name == *filter_name);
    }

    // Sort boot environments first.
    match options.sort_field {
        SortField::Date => {
            bes.sort_by_key(|be| be.created);
        }
        SortField::Name => {
            bes.sort_by(|a, b| a.name.cmp(&b.name));
        }
        SortField::Space => {
            bes.sort_by_key(|be| be.space);
        }
    }
    if options.descending {
        bes.reverse();
    }

    // Convert boot environments (and optionally their snapshots) to rows.
    let mut rows: Vec<ListRow> = Vec::new();
    for be in bes.into_iter() {
        let name = be.name.clone();
        rows.push(ListRow::BootEnvironment(be));

        // Group snapshots under their respective boot environment.
        if options.snapshots {
            let mut snapshots = client.get_snapshots(&name, root)?;
            // Sort snapshots by the same field as boot environments
            match options.sort_field {
                SortField::Date => {
                    snapshots.sort_by_key(|snap| snap.created);
                }
                SortField::Name => {
                    snapshots.sort_by(|a, b| a.name.cmp(&b.name));
                }
                SortField::Space => {
                    snapshots.sort_by_key(|snap| snap.space);
                }
            }
            rows.extend(snapshots.into_iter().map(ListRow::Snapshot));
        }
    }

    // "Machine-parsable" output: no headers, tab-separated fields.
    //
    // beadm from illumos uses semicolons for -H, but bectl from FreeBSD
    // (sensibly) opts for tabs, which we follow. This also matches the
    // behaviour of zfs list -H.
    if options.parseable {
        for row in rows {
            writeln!(
                writer,
                "{}\t{}\t{}\t{}\t{}\t{}",
                row.name(),
                row.active_flags().unwrap_or("".to_string()),
                row.mountpoint().unwrap_or("".to_string()),
                row.space(),
                row.created(),
                row.description().unwrap_or("")
            )?;
        }
        return Ok(());
    }

    // Calculate dynamic column widths for fields that can be longer than their
    // respective header.
    let mut name_width = 4;
    let mut mountpoint_width = 10;
    for row in &rows {
        name_width = name_width.max(row.name().len());
        if let Some(mountpoint) = row.mountpoint() {
            mountpoint_width = mountpoint_width.max(mountpoint.len());
        }
    }

    // The traditional 'beadm list' format, with minor differences:
    //
    // - We support a "description" column.
    // - Headers are uppercase with no separator, similar to other zfs commands.
    writeln!(
        writer,
        "{:<name_width$}  {:<6}  {:<mountpoint_width$}  {}  {:<16}  {}",
        "NAME",
        "ACTIVE",
        "MOUNTPOINT",
        "SPACE",
        "CREATED",
        "DESCRIPTION",
        name_width = name_width,
        mountpoint_width = mountpoint_width
    )?;
    for row in rows {
        writeln!(
            writer,
            "{:<name_width$}  {:<6}  {:<mountpoint_width$}  {:<5}  {:<16}  {}",
            row.name(),
            row.active_flags().unwrap_or("-".to_string()),
            row.mountpoint().unwrap_or("-".to_string()),
            format_zfs_bytes(row.space()),
            format_timestamp(row.created()),
            row.description().unwrap_or("-"),
            name_width = name_width,
            mountpoint_width = mountpoint_width
        )?;
    }

    Ok(())
}

/// Get the boot environment and snapshot name from the arguments to
/// `beadm rollback`, which must include exactly one snapshot.
fn rollback_target<'a>(
    target: &'a Label,
    snapshot: Option<&'a str>,
) -> Result<(&'a str, &'a str), clap::Error> {
    let (kind, message) = match (target, snapshot) {
        (Label::Name(name), Some(snapshot)) => return Ok((name, snapshot)),
        (Label::Snapshot(name, snapshot), None) => return Ok((name, snapshot)),
        (Label::Name(_), None) => (
            ErrorKind::MissingRequiredArgument,
            "a snapshot to roll back to is required".to_string(),
        ),
        (Label::Snapshot(..), Some(snapshot)) => (
            ErrorKind::ArgumentConflict,
            format!("'{target}' already includes a snapshot, but '{snapshot}' was also given"),
        ),
    };
    let mut cli = Cli::command();
    cli.build();
    // SAFETY: Safe because the subcommand always exists.
    let command = cli.find_subcommand_mut("rollback").unwrap();
    Err(command.error(kind, message))
}

fn execute_command<T: Client + 'static>(
    command: &Commands,
    root: Option<&Root>,
    client: T,
) -> Result<()> {
    match command {
        Commands::Create {
            be_name,
            activate,
            temp_activate,
            description,
            source,
            property,
            empty,
            host_id,
            use_os_release,
        } => {
            if *empty {
                let final_description = if let Some(path) = use_os_release {
                    let os_release = scan::OsRelease::from_path(path)
                        .context("Failed to parse os-release file")?;
                    Some(os_release.pretty)
                } else {
                    description.clone()
                };

                client
                    .create_empty(
                        be_name,
                        final_description.as_deref(),
                        host_id.as_deref(),
                        property,
                        root,
                    )
                    .context("Failed to create empty boot environment")?;
                println!("Created empty boot environment '{}'.", be_name);
                return Ok(());
            }

            client
                .create(
                    be_name,
                    description.as_deref(),
                    source.as_ref(),
                    property,
                    root,
                )
                .context("Failed to create boot environment")?;
            if *activate || *temp_activate {
                client
                    .activate(be_name, *temp_activate, root)
                    .context("Failed to activate newly-created boot environment")?;
            }
            println!(
                "Created {} boot environment '{}'.",
                if *activate {
                    "active"
                } else if *temp_activate {
                    "temporarily active"
                } else {
                    "inactive"
                },
                be_name
            );
            Ok(())
        }
        Commands::Destroy {
            target,
            force_unmount,
            destroy_snapshots,
        } => {
            client
                .destroy(target, *force_unmount, *destroy_snapshots, root)
                .context("Failed to destroy boot environment")?;
            println!("Destroyed '{}'.", target);
            Ok(())
        }
        Commands::List {
            be_name,
            all,
            datasets,
            snapshots,
            parseable,
            sort_asc,
            sort_des,
        } => {
            if *all || *datasets {
                anyhow::bail!("Listing datasets (via -a or -d) is not yet supported.");
            }

            let sort_field = sort_des.unwrap_or(*sort_asc);
            let options = PrintOptions {
                be_name,
                sort_field,
                descending: sort_des.is_some(),
                parseable: *parseable,
                snapshots: *snapshots,
            };

            print_boot_environments(&client, root, &mut std::io::stdout(), options)
                .context("Failed to list boot environments")?;
            Ok(())
        }
        Commands::Mount {
            be_name,
            mountpoint,
            mode,
        } => {
            let mp = client
                .mount(
                    be_name,
                    mountpoint.as_ref().map(|mp| mp.as_path()),
                    *mode,
                    root,
                )
                .context("Failed to mount boot environment")?;
            if is_temp_mountpoint(&mp) {
                println!("{}", mp.display());
            }
            Ok(())
        }
        Commands::Unmount { be_name, force } => {
            client
                .unmount(be_name, *force, root)
                .context("Failed to unmount boot environment")?;
            Ok(())
        }
        Commands::Rename { be_name, new_name } => {
            client
                .rename(be_name, new_name, root)
                .context("Failed to rename boot environment")?;
            println!("Renamed boot environment '{}' to '{}'.", be_name, new_name);
            Ok(())
        }
        Commands::Activate {
            be_name,
            temporary,
            deactivate,
        } => {
            if *deactivate {
                client
                    .clear_boot_once(root)
                    .context("Failed to remove temporary boot environment activation")?;
                println!("Removed temporary boot environment activation.");
            } else {
                // SAFETY: Safe due to required_unless_present.
                let be_name = be_name.as_ref().unwrap();
                client
                    .activate(be_name, *temporary, root)
                    .context("Failed to activate boot environment")?;
                println!(
                    "Activated '{}'{}.",
                    be_name,
                    if *temporary { " temporarily" } else { "" }
                );
            }
            Ok(())
        }
        Commands::Rollback {
            target,
            snapshot,
            destroy_snapshots,
        } => {
            let (be_name, snapshot) =
                rollback_target(target, snapshot.as_deref()).unwrap_or_else(|e| e.exit());
            client
                .rollback(be_name, snapshot, *destroy_snapshots, root)
                .context("Failed to rollback to snapshot")?;
            println!("Rolled back to '{}'.", snapshot);
            Ok(())
        }
        Commands::Hostid { be_name } => {
            match client
                .hostid(be_name, root)
                .context("Failed to retrieve host ID")?
            {
                Some(id) => println!("0x{:08x}", id),
                None => {
                    // TODO: Should probably be using anyhow here.
                    eprintln!("No host ID found for '{}'.", be_name);
                    std::process::exit(1);
                }
            }
            Ok(())
        }
        Commands::Snapshot {
            source,
            description,
        } => {
            let snapshot_name = client
                .snapshot(source.as_ref(), description.as_deref(), root)
                .context("Failed to create snapshot")?;
            println!("Created '{}'.", snapshot_name);
            Ok(())
        }
        Commands::Describe {
            target,
            description,
        } => {
            client
                .describe(&target, description, root)
                .context("Failed to set description")?;
            println!("Set description for '{}'.", target);
            Ok(())
        }
        Commands::Init { pool } => {
            client
                .init(pool)
                .context("Failed to initialize a boot environment dataset layout")?;
            println!("Boot environment dataset layout initialized.");
            Ok(())
        }
        #[cfg(feature = "dbus")]
        Commands::Daemon { user } => {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("launch of a multi-threaded tokio runtime")
                .block_on(dbus::serve(client, *user))
                .map_err(Error::from)
                .context("Failed to start D-Bus service")?;
            Ok(())
        }
        #[cfg(feature = "hooks")]
        Commands::AptHook => {
            hooks::execute_apt_hook(&client).context("Failed to run APT hook")?;
            Ok(())
        }
    }
}

fn main() -> Result<()> {
    let mut cli = Cli::parse();

    // It doesn't make sense to run the daemon using the D-Bus proxy.
    #[cfg(feature = "dbus")]
    if let Commands::Daemon { .. } = cli.command {
        if cli.client != ClientType::Mock {
            cli.client = ClientType::LibZfs;
        }
    }

    match cli.client {
        ClientType::Mock => {
            let client = EmulatorClient::sampled();
            execute_command(&cli.command, cli.root.as_ref(), client)
        }
        ClientType::Default => {
            // When the client type is "default", we check if the D-Bus service
            // is available but don't emit errors if it's not.
            #[cfg(feature = "dbus")]
            if let Ok(client) = dbus::ClientProxy::new() {
                return execute_command(&cli.command, cli.root.as_ref(), client);
            } else if cli.verbose {
                println!("D-Bus service not available, falling back to libzfs.");
            }

            // Otherwise we fall back to using libzfs.
            execute_command(&cli.command, cli.root.as_ref(), LibZfsClient::new())
        }
        #[cfg(feature = "dbus")]
        ClientType::DBus => {
            // When the client type is explicitly "dbus", errors are fatal.
            let client = dbus::ClientProxy::new()?;
            execute_command(&cli.command, cli.root.as_ref(), client)
        }
        ClientType::LibZfs => execute_command(&cli.command, cli.root.as_ref(), LibZfsClient::new()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verify_cli() {
        Cli::command().debug_assert();
    }

    #[test]
    fn test_rollback_arguments() {
        fn parse(args: &[&str]) -> Result<(String, String), ErrorKind> {
            let cli = Cli::try_parse_from(["beadm", "rollback"].iter().chain(args))
                .map_err(|e| e.kind())?;
            let Commands::Rollback {
                target, snapshot, ..
            } = cli.command
            else {
                panic!("expected the rollback command");
            };
            rollback_target(&target, snapshot.as_deref())
                .map(|(name, snapshot)| (name.to_string(), snapshot.to_string()))
                .map_err(|e| e.kind())
        }

        let expected = Ok(("alt".to_string(), "backup".to_string()));
        assert_eq!(parse(&["alt", "backup"]), expected);
        assert_eq!(parse(&["alt@backup"]), expected);
        assert_eq!(parse(&["-s", "alt@backup"]), expected);

        assert_eq!(parse(&["alt"]), Err(ErrorKind::MissingRequiredArgument));
        assert_eq!(
            parse(&["alt@backup", "backup"]),
            Err(ErrorKind::ArgumentConflict)
        );
        assert_eq!(parse(&["alt@"]), Err(ErrorKind::ValueValidation));
    }

    #[test]
    fn test_print_boot_environments_output() {
        let client = EmulatorClient::sampled();
        let mut output = Vec::new();
        let options = PrintOptions {
            be_name: &None,
            sort_field: SortField::Date,
            descending: false,
            parseable: false,
            snapshots: false,
        };
        print_boot_environments(&client, None, &mut output, options).unwrap();
        assert_eq!(
            String::from_utf8(output).unwrap(),
            r"NAME     ACTIVE  MOUNTPOINT  SPACE  CREATED           DESCRIPTION
default  NR      /           906M   2021-06-10 05:09  -
alt      -       -           8K     2021-06-10 06:11  Testing
"
        );
    }

    #[test]
    fn test_print_boot_environments_parseable() {
        let client = EmulatorClient::sampled();
        let mut output = Vec::new();
        print_boot_environments(
            &client,
            None,
            &mut output,
            PrintOptions {
                be_name: &None,
                sort_field: SortField::Date,
                descending: false,
                parseable: true,
                snapshots: false,
            },
        )
        .unwrap();

        let output_str = String::from_utf8(output).unwrap();
        let lines: Vec<&str> = output_str.lines().collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0], "default\tNR\t/\t950000000\t1623301740\t");
        assert_eq!(lines[1], "alt\t\t\t8192\t1623305460\tTesting");
    }

    #[test]
    fn test_print_boot_environments_filtered() {
        let client = EmulatorClient::sampled();
        let mut output = Vec::new();
        print_boot_environments(
            &client,
            None,
            &mut output,
            PrintOptions {
                be_name: &Some("default".to_string()),
                sort_field: SortField::Date,
                descending: false,
                parseable: true,
                snapshots: false,
            },
        )
        .unwrap();

        // Check that only default BE is shown.
        let output_str = String::from_utf8(output).unwrap();
        let lines: Vec<&str> = output_str.lines().collect();
        assert!(lines[0].starts_with("default"));
        assert_eq!(lines.len(), 1);
    }

    #[test]
    fn test_print_boot_environments_sorting() {
        let client = EmulatorClient::sampled();
        let mut output = Vec::new();
        print_boot_environments(
            &client,
            None,
            &mut output,
            PrintOptions {
                be_name: &None,
                sort_field: SortField::Name,
                descending: true,
                parseable: true,
                snapshots: false,
            },
        )
        .unwrap();

        // With name descending, "default" should come before "alt".
        let output_str = String::from_utf8(output).unwrap();
        let lines: Vec<&str> = output_str.lines().collect();
        assert!(lines[0].starts_with("default"));
        assert!(lines[1].starts_with("alt"));
    }

    #[test]
    fn test_print_boot_environments_with_boot_once_flag() {
        use std::str::FromStr;
        let client = EmulatorClient::new(vec![BootEnvironment {
            name: "temp-boot".to_string(),
            root: Root::from_str("zfake/ROOT").unwrap(),
            guid: EmulatorClient::generate_guid("temp-boot"),
            description: None,
            auto_snapshot: true,
            mountpoint: None,
            active: false,
            next_boot: false,
            boot_once: true, // This should yield the 'T' flag.
            space: 8192,
            created: 1623301740,
        }]);
        let mut output = Vec::new();
        print_boot_environments(
            &client,
            None,
            &mut output,
            PrintOptions {
                be_name: &None,
                sort_field: SortField::Date,
                descending: false,
                parseable: true,
                snapshots: false,
            },
        )
        .unwrap();

        assert_eq!(
            String::from_utf8(output).unwrap(),
            "temp-boot\tT\t\t8192\t1623301740\t\n"
        );
    }

    #[test]
    fn test_hostid_command() {
        let client = EmulatorClient::sampled();

        // Test hostid command execution with existing BE
        let result = execute_command(
            &Commands::Hostid {
                be_name: "default".to_string(),
            },
            None,
            client,
        );
        assert!(result.is_ok());

        // Test with non-existent BE
        let client2 = EmulatorClient::sampled();
        let result = execute_command(
            &Commands::Hostid {
                be_name: "non-existent".to_string(),
            },
            None,
            client2,
        );
        assert!(result.is_err());
        let err = result.unwrap_err();
        let be_err = err.downcast_ref::<Error>().expect("Should be a be::Error");
        assert!(matches!(be_err, Error::NotFound { name } if name == "non-existent"));

        // Note: Testing the "no hostid found" case (exit code 1) requires
        // integration tests since it calls std::process::exit(1)
    }

    #[test]
    fn test_mount_command_with_mountpoint() {
        let client = EmulatorClient::sampled();

        // Test mount with specified mountpoint
        let result = execute_command(
            &Commands::Mount {
                be_name: "alt".to_string(),
                mountpoint: Some(PathBuf::from("/mnt/test")),
                mode: MountMode::ReadWrite,
            },
            None,
            client,
        );
        assert!(result.is_ok());
    }

    #[test]
    fn test_mount_command_temp_directory() {
        let client = EmulatorClient::sampled();

        // Test mount without mountpoint (temp directory)
        let result = execute_command(
            &Commands::Mount {
                be_name: "alt".to_string(),
                mountpoint: None,
                mode: MountMode::ReadOnly,
            },
            None,
            client,
        );
        assert!(result.is_ok());
    }

    #[test]
    fn test_mount_command_not_found() {
        let client = EmulatorClient::sampled();

        // Test mount non-existent BE
        let result = execute_command(
            &Commands::Mount {
                be_name: "non-existent".to_string(),
                mountpoint: Some(PathBuf::from("/mnt/test")),
                mode: MountMode::ReadWrite,
            },
            None,
            client,
        );
        assert!(result.is_err());
        let err = result.unwrap_err();
        let be_err = err.downcast_ref::<Error>().expect("Should be a be::Error");
        assert!(matches!(be_err, Error::NotFound { name } if name == "non-existent"));
    }

    #[test]
    fn test_unmount_command() {
        let client = EmulatorClient::sampled();

        // First mount a BE
        let mount_result = client.mount("alt", None, MountMode::ReadWrite, None);
        assert!(mount_result.is_ok());

        // Then unmount it
        let result = execute_command(
            &Commands::Unmount {
                be_name: "alt".to_string(),
                force: false,
            },
            None,
            client,
        );
        assert!(result.is_ok());

        // Test unmount non-existent BE
        let client2 = EmulatorClient::sampled();
        let result = execute_command(
            &Commands::Unmount {
                be_name: "non-existent".to_string(),
                force: false,
            },
            None,
            client2,
        );
        assert!(result.is_err());
        let err = result.unwrap_err();
        let be_err = err.downcast_ref::<Error>().expect("Should be a be::Error");
        assert!(matches!(be_err, Error::NotFound { name } if name == "non-existent"));
    }

    #[test]
    fn test_print_boot_environments_with_snapshots() {
        let client = EmulatorClient::sampled();
        let mut output = Vec::new();
        print_boot_environments(
            &client,
            None,
            &mut output,
            PrintOptions {
                be_name: &None,
                sort_field: SortField::Date,
                descending: false,
                parseable: false,
                snapshots: true,
            },
        )
        .unwrap();

        assert_eq!(
            String::from_utf8(output).unwrap(),
            r"NAME                      ACTIVE  MOUNTPOINT  SPACE  CREATED           DESCRIPTION
default                   NR      /           906M   2021-06-10 05:09  -
default@2021-06-10-04:30  -       -           395K   2021-06-10 05:30  Automatic snapshot
default@2021-06-10-05:10  -       -           395K   2021-06-10 06:10  -
alt                       -       -           8K     2021-06-10 06:11  Testing
alt@backup                -       -           1K     2021-06-10 06:20  Manual backup
"
        );

        output = Vec::new();
        print_boot_environments(
            &client,
            None,
            &mut output,
            PrintOptions {
                be_name: &None,
                sort_field: SortField::Date,
                descending: false,
                parseable: true,
                snapshots: true,
            },
        )
        .unwrap();

        let output_str = String::from_utf8(output).unwrap();
        let lines: Vec<&str> = output_str.lines().collect();
        assert_eq!(lines.len(), 5);
        assert_eq!(lines[0], "default\tNR\t/\t950000000\t1623301740\t");
        assert_eq!(
            lines[1],
            "default@2021-06-10-04:30\t\t\t404000\t1623303000\tAutomatic snapshot"
        );
        assert_eq!(
            lines[2],
            "default@2021-06-10-05:10\t\t\t404000\t1623305400\t"
        );
        assert_eq!(lines[3], "alt\t\t\t8192\t1623305460\tTesting");
        assert_eq!(lines[4], "alt@backup\t\t\t1024\t1623306000\tManual backup");
    }
}
