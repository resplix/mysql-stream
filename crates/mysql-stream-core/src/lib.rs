//! MySQL physical backup transfer, snapshot migration, and binlog recovery.

mod binlog;
mod database;
pub mod dataset;
mod journal;
mod snapshot;

pub use binlog::{BinlogOptions, BinlogReport};
pub use database::KeyValue;
pub use snapshot::{
    MigrationOptions, MigrationReport, ShardDigest, ShardMismatch, ShardRange, SnapshotAnchor,
    SnapshotMode, SnapshotOptions, SnapshotPlan, VerificationReport,
};

use std::{
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
pub use resplix_backup_relay::{BackupIdentity, Config as RelayConfig};
use resplix_backup_relay::{BackupFile, RestoreFile, relay_backup, relay_with_reader};

/// Recoverable workflow conditions and underlying database, WAL, or I/O errors.
#[derive(Debug)]
pub enum MysqlStreamError {
    BackupMismatch,
    LiveSnapshotLost,
    BinlogHistoryPurged,
    Operation(anyhow::Error),
}

impl std::fmt::Display for MysqlStreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BackupMismatch => write!(f, "backup length or BLAKE3 digest differs"),
            Self::LiveSnapshotLost => write!(
                f,
                "live read views were lost; start a fresh job with empty target tables and a new state directory"
            ),
            Self::BinlogHistoryPurged => write!(
                f,
                "required binlog GTIDs were purged; restore a newer baseline"
            ),
            Self::Operation(error) => write!(f, "{error:#}"),
        }
    }
}

impl std::error::Error for MysqlStreamError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Operation(error) => Some(error.as_ref()),
            _ => None,
        }
    }
}

impl From<anyhow::Error> for MysqlStreamError {
    fn from(error: anyhow::Error) -> Self {
        error.downcast::<Self>().unwrap_or_else(Self::Operation)
    }
}

pub type CoreResult<T> = std::result::Result<T, MysqlStreamError>;

/// Plan ordered, nonoverlapping ranges from one consistent source snapshot.
pub fn plan_snapshot(options: &SnapshotOptions) -> CoreResult<SnapshotPlan> {
    Ok(snapshot::plan_snapshot(options)?)
}

/// Copy a baseline and recover committed target batches from their receipts.
pub fn migrate(options: &MigrationOptions) -> CoreResult<MigrationReport> {
    Ok(snapshot::migrate(options)?)
}

/// Compare source and target ranges while the target is held at the source boundary.
pub fn verify_snapshot(
    source: &SnapshotOptions,
    target: &str,
    at_gtid: Option<&str>,
) -> CoreResult<VerificationReport> {
    Ok(snapshot::verify_snapshot(source, target, at_gtid)?)
}

/// Compare a source snapshot with a target checked against the local CDC checkpoint.
pub fn verify_catchup(
    source: &SnapshotOptions,
    target: &str,
    at_gtid: &str,
    state: &Path,
) -> CoreResult<VerificationReport> {
    Ok(snapshot::verify_catchup(source, target, at_gtid, state)?)
}

/// Capture and apply complete row-based transactions in GTID order.
pub fn stream_binlog(options: &BinlogOptions) -> CoreResult<BinlogReport> {
    Ok(binlog::stream_binlog(options)?)
}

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
            let mut partial_name = name.to_os_string();
            partial_name.push(".mysql-stream.partial");
            let partial = parent.join(partial_name);
            if let Some(existing) = matching_output(&source, &output)? {
                if partial.exists() {
                    fs::remove_file(&partial)?;
                }
                return Ok(existing);
            }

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
            File::open(&parent)?.sync_all()?;
            fs::remove_file(&partial)?;
            Ok(identity)
        }
    }
}

/// Stream a verified physical MySQL backup through bounded spools via `RestoreReader` (`io::Read`) to stdout.
pub fn stream_backup_to_stdout(
    source: &Path,
    relay_dir: &Path,
    destination_dir: &Path,
    config: RelayConfig,
) -> Result<BackupIdentity> {
    let source = source
        .canonicalize()
        .context("resolve immutable MySQL backup")?;
    ensure!(source.is_file(), "backup source must be a regular file");
    Ok(relay_with_reader(
        &BackupFile(&source),
        relay_dir,
        destination_dir,
        config,
        b"stdout-stream",
        |reader| {
            if reader.durable_offset() != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "stdout relay cannot resume from a nonzero checkpoint; pass a file path to --output",
                ));
            }
            reader.confirm_resume()?;
            let mut stdout = io::stdout().lock();
            let mut hasher = blake3::Hasher::new();
            let mut total = 0u64;
            while let Some(chunk) = reader.next_chunk()? {
                let mut buf = vec![0u8; chunk.bytes];
                reader.read_exact(&mut buf)?;
                stdout.write_all(&buf)?;
                stdout.flush()?;
                hasher.update(&buf);
                total += buf.len() as u64;
                reader.acknowledge()?;
            }
            reader.verify(BackupIdentity {
                bytes: total,
                blake3: *hasher.finalize().as_bytes(),
            })
        },
    )?)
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
pub fn fingerprint_backup(path: &Path) -> CoreResult<BackupIdentity> {
    (|| -> Result<_> {
        let input = File::open(path)?;
        ensure!(input.metadata()?.is_file(), "backup must be a regular file");
        Ok(fingerprint(input)?)
    })()
    .map_err(MysqlStreamError::from)
}

/// Verify a saved artifact against its previously recorded identity.
pub fn verify_backup(path: &Path, expected: BackupIdentity) -> CoreResult<()> {
    if fingerprint_backup(path)? != expected {
        return Err(MysqlStreamError::BackupMismatch);
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_same_length_backup_corruption() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("backup.tar");
        fs::write(&path, b"backup").unwrap();
        let identity = fingerprint_backup(&path).unwrap();
        verify_backup(&path, identity).unwrap();
        fs::write(&path, b"Backup").unwrap();
        assert!(matches!(
            verify_backup(&path, identity),
            Err(MysqlStreamError::BackupMismatch)
        ));
    }
}
