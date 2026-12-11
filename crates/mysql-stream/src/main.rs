use std::path::PathBuf;

use anyhow::{Context, Result, ensure};
use clap::{Args, Parser, Subcommand, ValueEnum};
use mysql_stream_core::{
    BackupIdentity, BinlogOptions, MigrationOptions, RelayConfig, SnapshotMode, SnapshotOptions,
    TransferMode, fingerprint_backup, migrate, plan_snapshot, stream_binlog, transfer_backup,
    verify_backup, verify_catchup, verify_snapshot,
};

#[derive(Parser)]
#[command(about = "MySQL physical backups, snapshot migration, and GTID catch-up")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Transfer an immutable physical MySQL backup archive.
    BackupTransfer {
        /// Completed archive from a cleanly stopped MySQL server
        #[arg(long)]
        source: PathBuf,
        /// Durable transfer state
        #[arg(long)]
        state_dir: PathBuf,
        /// Verified archive or private restore file
        #[arg(long)]
        output: PathBuf,
        #[arg(long, value_enum, default_value = "archive")]
        mode: Mode,
        /// Destination spool for relay mode
        #[arg(long, required_if_eq("mode", "relay"))]
        destination_state_dir: Option<PathBuf>,
        /// Encoded byte limit for the source-side WAL spool
        #[arg(long)]
        relay_max_bytes: Option<u64>,
        /// Encoded byte limit for the destination spool
        #[arg(long)]
        destination_max_bytes: Option<u64>,
        /// Minimum free filesystem space to reserve at each spool
        #[arg(long)]
        minimum_free_bytes: Option<u64>,
    },
    /// Fingerprint a saved physical backup or verify a previously recorded identity.
    VerifyBackup {
        #[arg(long)]
        source: PathBuf,
        #[arg(long, requires = "blake3")]
        bytes: Option<u64>,
        #[arg(long, requires = "bytes")]
        blake3: Option<String>,
    },
    /// Plan typed InnoDB primary-key ranges at one consistent snapshot.
    Plan {
        #[command(flatten)]
        snapshot: SnapshotArgs,
    },
    /// Copy an InnoDB snapshot into prepared target tables.
    Migrate {
        #[command(flatten)]
        snapshot: SnapshotArgs,
        #[arg(long)]
        target: String,
        #[arg(long)]
        state_dir: PathBuf,
    },
    /// Compare aligned source and target rows using range Merkle roots.
    Verify {
        #[command(flatten)]
        snapshot: SnapshotArgs,
        #[arg(long)]
        target: String,
        #[arg(long)]
        at_gtid: Option<String>,
        /// CDC state used to verify the target's applied position
        #[arg(long, requires = "at_gtid")]
        state_dir: Option<PathBuf>,
    },
    /// Apply row-based binlog transactions after a verified snapshot.
    BinlogStream {
        #[arg(long)]
        source: String,
        #[arg(long)]
        target: String,
        #[arg(long)]
        schema: String,
        #[arg(long)]
        state_dir: PathBuf,
        /// Exact source GTIDs included in a physical restore. Omit for a local migration.
        #[arg(long)]
        baseline_gtid: Option<String>,
        #[arg(long)]
        until_gtid: Option<String>,
        /// A unique, nonzero replication client ID.
        #[arg(long)]
        server_id: u32,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum Mode {
    Archive,
    Relay,
}

#[derive(Clone, Copy, ValueEnum)]
enum SourceMode {
    Frozen,
    Live,
}

#[derive(Args)]
struct SnapshotArgs {
    #[arg(long)]
    source: String,
    #[arg(long)]
    schema: String,
    #[arg(long, value_enum, default_value = "frozen")]
    snapshot_mode: SourceMode,
    #[arg(long, default_value_t = 4)]
    workers: usize,
    #[arg(long, default_value_t = 50_000)]
    range_rows: usize,
    #[arg(long, default_value_t = 1_000)]
    batch_rows: usize,
}

impl From<SnapshotArgs> for SnapshotOptions {
    fn from(args: SnapshotArgs) -> Self {
        Self {
            source: args.source,
            schema: args.schema,
            mode: match args.snapshot_mode {
                SourceMode::Frozen => SnapshotMode::Frozen,
                SourceMode::Live => SnapshotMode::Live,
            },
            workers: args.workers,
            range_rows: args.range_rows,
            batch_rows: args.batch_rows,
        }
    }
}

fn print_report(report: impl serde::Serialize) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn main() -> Result<()> {
    match Cli::parse().command {
        Command::BackupTransfer {
            source,
            state_dir,
            output,
            mode,
            destination_state_dir,
            relay_max_bytes,
            destination_max_bytes,
            minimum_free_bytes,
        } => {
            let mode = match mode {
                Mode::Archive => {
                    ensure!(
                        destination_state_dir.is_none(),
                        "--destination-state-dir is available in relay mode"
                    );
                    TransferMode::Archive
                }
                Mode::Relay => TransferMode::Relay {
                    destination_state_dir: destination_state_dir
                        .context("relay requires destination state")?,
                },
            };
            let defaults = RelayConfig::default();
            let config = RelayConfig {
                relay_bytes: relay_max_bytes.unwrap_or(defaults.relay_bytes),
                destination_bytes: destination_max_bytes.unwrap_or(defaults.destination_bytes),
                minimum_free_bytes: minimum_free_bytes.unwrap_or(defaults.minimum_free_bytes),
                ..defaults
            };
            let identity = transfer_backup(&source, &state_dir, &output, mode, config)?;
            println!("backup_bytes={}", identity.bytes);
        }
        Command::VerifyBackup {
            source,
            bytes,
            blake3,
        } => {
            let identity = if let (Some(bytes), Some(blake3)) = (bytes, blake3) {
                let mut digest = [0; 32];
                hex::decode_to_slice(blake3, &mut digest)
                    .context("BLAKE3 requires 64 hexadecimal digits")?;
                let expected = BackupIdentity {
                    bytes,
                    blake3: digest,
                };
                verify_backup(&source, expected)?;
                expected
            } else {
                fingerprint_backup(&source)?
            };
            print_report(
                serde_json::json!({ "bytes": identity.bytes, "blake3": hex::encode(identity.blake3) }),
            )?;
        }
        Command::Plan { snapshot } => print_report(plan_snapshot(&snapshot.into())?)?,
        Command::Migrate {
            snapshot,
            target,
            state_dir,
        } => {
            print_report(migrate(&MigrationOptions {
                snapshot: snapshot.into(),
                target,
                state_dir,
            })?)?;
        }
        Command::Verify {
            snapshot,
            target,
            at_gtid,
            state_dir,
        } => {
            let snapshot = snapshot.into();
            let report = match (at_gtid.as_deref(), state_dir.as_deref()) {
                (Some(gtid), Some(state)) => verify_catchup(&snapshot, &target, gtid, state)?,
                _ => verify_snapshot(&snapshot, &target, at_gtid.as_deref())?,
            };
            let verified = report.mismatches.is_empty();
            print_report(report)?;
            ensure!(verified, "source and target ranges differ");
        }
        Command::BinlogStream {
            source,
            target,
            schema,
            state_dir,
            baseline_gtid,
            until_gtid,
            server_id,
        } => {
            print_report(stream_binlog(&BinlogOptions {
                source,
                target,
                schema,
                state_dir,
                baseline_gtid,
                until_gtid,
                server_id,
            })?)?;
        }
    }
    Ok(())
}
