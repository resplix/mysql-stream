//! MySQL physical backup transfer, snapshot migration, and binlog recovery.

mod binlog;
mod database;
mod journal;
mod snapshot;

pub use binlog::{BinlogOptions, BinlogReport, stream_binlog};
pub use database::KeyValue;
pub use snapshot::{
    MigrationOptions, MigrationReport, ShardDigest, ShardMismatch, ShardRange, SnapshotAnchor,
    SnapshotMode, SnapshotOptions, SnapshotPlan, VerificationReport, migrate, plan_snapshot,
    verify_catchup, verify_snapshot,
};

use std::{
    fs::{self, File},
    io,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
pub use resplix_backup_relay::{BackupIdentity, Config as RelayConfig};
use resplix_backup_relay::{RestoreFile, relay_backup};

pub enum TransferMode {
    Archive,
    Relay { destination_state_dir: PathBuf },
}

/// Transfer an immutable MySQL backup artifact. The restore file is verified
/// against the source identity before a successful return.
pub fn transfer_backup(
    source: &Path,
    state_dir: &Path,
    output: &Path,
    mode: TransferMode,
    config: RelayConfig,
) -> Result<BackupIdentity> {
    let source = source
        .canonicalize()
        .context("resolve immutable MySQL backup")?;
    ensure!(source.is_file(), "backup source must be a regular file");
    let name = output.file_name().context("output requires a filename")?;
    let parent = output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .canonicalize()?;
    let output = parent.join(name);
    ensure!(output != source, "source and output must differ");

    match mode {
        TransferMode::Relay {
            destination_state_dir,
        } => {
            let mut sink = RestoreFile::open(&output)?;
            Ok(relay_backup(
                &source,
                state_dir,
                &destination_state_dir,
                config,
                &mut sink,
            )?)
        }
        TransferMode::Archive => {
            if let Some(existing) = matching_output(&source, &output)? {
                return Ok(existing);
            }

            let mut partial_name = name.to_os_string();
            partial_name.push(".mysql-stream.partial");
            let partial = parent.join(partial_name);
            ensure!(
                partial != source,
                "source conflicts with the archive staging path"
            );
            let mut sink = RestoreFile::open(&partial)?;
            let identity = relay_backup(
                &source,
                &state_dir.join("relay"),
                &state_dir.join("destination"),
                config,
                &mut sink,
            )?;
            drop(sink);

            // Publish only the verified file and never overwrite a destination.
            fs::hard_link(&partial, &output).context("publish the verified MySQL backup")?;
            #[cfg(unix)]
            {
                File::open(&parent)?.sync_all()?;
                fs::remove_file(&partial)?;
            }
            Ok(identity)
        }
    }
}

fn matching_output(source: &Path, output: &Path) -> Result<Option<BackupIdentity>> {
    match output.symlink_metadata() {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
        Ok(metadata) => ensure!(metadata.is_file(), "archive output is not a regular file"),
    }
    let expected = fingerprint_backup(source)?;
    verify_backup(output, expected)
        .context("archive output already exists with different contents")?;
    File::open(output)?.sync_all()?;
    #[cfg(unix)]
    if let Some(parent) = output.parent() {
        File::open(parent)?.sync_all()?;
    }
    Ok(Some(expected))
}

/// Compute the length and BLAKE3 identity of a completed backup artifact.
pub fn fingerprint_backup(path: &Path) -> Result<BackupIdentity> {
    let input = File::open(path)?;
    ensure!(input.metadata()?.is_file(), "backup must be a regular file");
    Ok(fingerprint(input)?)
}

/// Verify a saved artifact against its previously recorded identity.
pub fn verify_backup(path: &Path, expected: BackupIdentity) -> Result<()> {
    ensure!(
        fingerprint_backup(path)? == expected,
        "backup length or BLAKE3 digest differs"
    );
    Ok(())
}

fn fingerprint(mut input: impl io::Read) -> io::Result<BackupIdentity> {
    let mut digest = blake3::Hasher::new();
    let bytes = io::copy(&mut input, &mut digest)?;
    Ok(BackupIdentity {
        bytes,
        blake3: *digest.finalize().as_bytes(),
    })
}

#[cfg(feature = "chaos")]
pub(crate) fn crash_barrier(phase: &str) -> anyhow::Result<()> {
    use std::io::{self, Write};

    if std::env::var("MYSQL_STREAM_CRASH_BARRIER").as_deref() == Ok(phase) {
        let mut out = io::stdout().lock();
        writeln!(out, "barrier={phase}")?;
        out.flush()?;
        drop(out);
        let mut line = String::new();
        io::stdin().read_line(&mut line)?;
        if phase == "live_snapshot_open" && line.trim() == "continue" {
            return Ok(());
        }
        anyhow::bail!("crash barrier was released without a process kill");
    }
    Ok(())
}
