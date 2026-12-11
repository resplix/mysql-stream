use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
};

use anyhow::{Context, Result, bail, ensure};
use mysql::{Conn, Params, Row, Value, prelude::Queryable};
use serde::{Deserialize, Serialize};

use crate::{
    database::{
        Hash, INTERNAL, KeyValue, Merkle, Table, connect, durable_target, identity, placeholders,
        qualified, tables, target_matches,
    },
    journal::Journal,
};

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub enum SnapshotMode {
    #[default]
    Frozen,
    Live,
}

#[derive(Clone)]
pub struct SnapshotOptions {
    pub source: String,
    pub schema: String,
    pub mode: SnapshotMode,
    pub workers: usize,
    pub range_rows: usize,
    pub batch_rows: usize,
}

pub struct MigrationOptions {
    pub snapshot: SnapshotOptions,
    pub target: String,
    pub state_dir: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotAnchor {
    pub server_uuid: String,
    pub gtid: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardRange {
    pub id: usize,
    pub table: String,
    pub lower_inclusive: Option<Vec<KeyValue>>,
    pub upper_exclusive: Option<Vec<KeyValue>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotPlan {
    pub anchor: SnapshotAnchor,
    pub ranges: Vec<ShardRange>,
    pub schema: String,
    pub mode: SnapshotMode,
    pub batch_rows: usize,
    pub(crate) tables: Vec<Table>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardDigest {
    pub id: usize,
    pub rows: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrationReport {
    pub anchor: SnapshotAnchor,
    pub shards: Vec<ShardDigest>,
}

#[derive(Debug, Serialize)]
pub struct VerificationReport {
    pub anchor: SnapshotAnchor,
    pub matched: usize,
    pub mismatches: Vec<ShardMismatch>,
}

#[derive(Debug, Serialize)]
pub struct ShardMismatch {
    pub range: ShardRange,
    pub expected: ShardDigest,
    pub actual: ShardDigest,
}

struct Snapshot {
    anchor: SnapshotAnchor,
    readers: Vec<Conn>,
}

impl Snapshot {
    fn begin(options: &SnapshotOptions, workers: usize) -> Result<Self> {
        ensure!(
            (1..=64).contains(&options.workers) && options.batch_rows > 0 && options.range_rows > 0,
            "workers must be 1–64 and batch and range sizes must be positive"
        );
        let mut control = connect(&options.source)?;
        let gtid_mode: String = control
            .query_first("SELECT @@GLOBAL.gtid_mode")?
            .context("GTID mode missing")?;
        ensure!(gtid_mode == "ON", "the source must have GTID mode ON");
        let mut readers = (0..workers)
            .map(|_| connect(&options.source))
            .collect::<Result<Vec<_>>>()?;
        match options.mode {
            SnapshotMode::Frozen => {
                let (read_only, appliers): (u8, u64) = control.query_first(
                    "SELECT @@GLOBAL.super_read_only, (SELECT COUNT(*) FROM performance_schema.replication_applier_status WHERE SERVICE_STATE='ON')",
                )?.context("unable to check frozen source")?;
                ensure!(
                    read_only == 1 && appliers == 0,
                    "frozen mode requires super_read_only and stopped replication appliers"
                );
            }
            SnapshotMode::Live => {
                control.query_drop("SET SESSION lock_wait_timeout=10")?;
                control
                    .query_drop("FLUSH TABLES WITH READ LOCK")
                    .context("acquire a global snapshot read lock")?;
            }
        }

        let (server_uuid, gtid) = identity(&mut control)?;
        for conn in &mut readers {
            ensure!(
                identity(conn)?.0 == server_uuid,
                "snapshot workers must connect to the same MySQL instance"
            );
            begin_read(conn)?;
        }
        if options.mode == SnapshotMode::Live {
            control.query_drop("UNLOCK TABLES")?;
            #[cfg(feature = "chaos")]
            crate::crash_barrier("live_snapshot_open")?;
        } else {
            ensure!(
                identity(&mut control)? == (server_uuid.clone(), gtid.clone()),
                "frozen source changed while snapshots opened"
            );
        }
        Ok(Self {
            anchor: SnapshotAnchor { server_uuid, gtid },
            readers,
        })
    }
}

fn begin_read(conn: &mut Conn) -> Result<()> {
    conn.query_drop("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")?;
    conn.query_drop("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")?;
    Ok(())
}

pub fn plan_snapshot(options: &SnapshotOptions) -> Result<SnapshotPlan> {
    let mut snapshot = Snapshot::begin(options, 1)?;
    build_plan(options, snapshot.anchor, &mut snapshot.readers[0])
}

fn build_plan(
    options: &SnapshotOptions,
    anchor: SnapshotAnchor,
    reader: &mut Conn,
) -> Result<SnapshotPlan> {
    let tables = tables(reader, &options.schema)?;
    let mut ranges = Vec::new();
    for table in &tables {
        let mut lower = None;
        if !table.keys.is_empty() {
            let keys = table.keys();
            let sql = format!(
                "SELECT {keys} FROM {} ORDER BY {keys}",
                qualified(&options.schema, &table.name)
            );
            for (index, row) in reader.exec_iter(sql, ())?.enumerate() {
                let row = row?;
                if index != 0 && index % options.range_rows == 0 {
                    let upper = row
                        .unwrap()
                        .into_iter()
                        .map(KeyValue::from)
                        .collect::<Vec<_>>();
                    ranges.push(ShardRange {
                        id: ranges.len(),
                        table: table.name.clone(),
                        lower_inclusive: lower,
                        upper_exclusive: Some(upper.clone()),
                    });
                    lower = Some(upper);
                }
            }
        }
        ranges.push(ShardRange {
            id: ranges.len(),
            table: table.name.clone(),
            lower_inclusive: lower,
            upper_exclusive: None,
        });
    }
    Ok(SnapshotPlan {
        anchor,
        ranges,
        schema: options.schema.clone(),
        mode: options.mode,
        batch_rows: options.batch_rows,
        tables,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct Receipt {
    batch: usize,
    rows: u64,
    digest: Hash,
    last_key: Option<Vec<KeyValue>>,
}

#[derive(Debug, Serialize, Deserialize)]
enum Record {
    Start {
        plan: SnapshotPlan,
        target: String,
        job: String,
    },
    Batch {
        shard: usize,
        receipt: Receipt,
    },
    Done(ShardDigest),
}

#[derive(Default)]
struct Saved {
    start: Option<(SnapshotPlan, String, String)>,
    latest: BTreeMap<usize, Receipt>,
    done: BTreeMap<usize, ShardDigest>,
}

fn read_saved(journal: &Journal<Record>) -> Result<Saved> {
    let mut saved = Saved::default();
    for record in journal.read() {
        match record? {
            Record::Start { plan, target, job } if saved.start.is_none() => {
                saved.start = Some((plan, target, job))
            }
            Record::Batch { shard, receipt } if saved.start.is_some() => {
                ensure!(
                    !saved.done.contains_key(&shard),
                    "batch follows completed shard"
                );
                let expected = saved.latest.get(&shard).map_or(0, |prior| prior.batch + 1);
                ensure!(receipt.batch == expected, "snapshot checkpoint batch gap");
                saved.latest.insert(shard, receipt);
            }
            Record::Done(digest) if saved.start.is_some() => {
                ensure!(
                    saved.done.insert(digest.id, digest).is_none(),
                    "duplicate completed shard"
                );
            }
            _ => bail!("invalid snapshot journal record order"),
        }
    }
    Ok(saved)
}

pub(crate) fn lock_target(target: &mut Conn, schema: &str) -> Result<()> {
    let key = blake3::hash(format!("mysql-stream:{schema}").as_bytes())
        .to_hex()
        .to_string();
    let locked: Option<u8> = target.exec_first("SELECT GET_LOCK(?,0)", (key,))?.flatten();
    ensure!(
        locked == Some(1),
        "another mysql-stream process holds the target schema lock"
    );
    Ok(())
}

pub fn migrate(options: &MigrationOptions) -> Result<MigrationReport> {
    let snapshot_options = &options.snapshot;
    crate::database::validate_schema(&snapshot_options.schema)?;
    let mut journal = Journal::open(&options.state_dir.join("snapshot"))?;
    let saved = read_saved(&journal)?;
    let mut control = connect(&options.target)?;
    lock_target(&mut control, &snapshot_options.schema)?;
    durable_target(&mut control)?;
    let (target_uuid, _) = identity(&mut control)?;

    if let Some((plan, target, _)) = &saved.start {
        ensure!(
            *target == target_uuid
                && plan.schema == snapshot_options.schema
                && plan.mode == snapshot_options.mode
                && plan.batch_rows == snapshot_options.batch_rows,
            "snapshot checkpoint belongs to a different job"
        );
        let (source_uuid, gtid) = identity(&mut connect(&snapshot_options.source)?)?;
        ensure!(
            source_uuid == plan.anchor.server_uuid
                && (plan.mode == SnapshotMode::Live || gtid == plan.anchor.gtid),
            "snapshot source identity or frozen GTID baseline changed"
        );
        if saved.done.len() == plan.ranges.len() {
            return Ok(MigrationReport {
                anchor: plan.anchor.clone(),
                shards: saved.done.into_values().collect(),
            });
        }
        ensure!(
            snapshot_options.mode == SnapshotMode::Frozen,
            crate::MysqlStreamError::LiveSnapshotLost
        );
    }

    let mut snapshot = Snapshot::begin(snapshot_options, snapshot_options.workers)?;
    ensure!(
        snapshot.anchor.server_uuid != target_uuid,
        "source and target must be different MySQL instances"
    );
    let (plan, job) = if let Some((plan, _, job)) = saved.start {
        ensure!(
            snapshot.anchor == plan.anchor
                && tables(&mut snapshot.readers[0], &plan.schema)? == plan.tables,
            "frozen source or table layout changed"
        );
        (plan, job)
    } else {
        let plan = build_plan(snapshot_options, snapshot.anchor, &mut snapshot.readers[0])?;
        target_matches(&mut control, &plan.schema, &plan.tables)?;
        for table in &plan.tables {
            let populated = control.query_first::<u8, _>(format!(
                "SELECT 1 FROM {} LIMIT 1",
                qualified(&plan.schema, &table.name)
            ))?;
            ensure!(
                populated.is_none(),
                "fresh migration requires empty target table {}",
                table.name
            );
        }
        let job = blake3::hash(&serde_json::to_vec(&(
            &plan,
            &target_uuid,
            options.state_dir.canonicalize()?,
        ))?)
        .to_hex()
        .to_string();
        journal.commit(&Record::Start {
            plan: plan.clone(),
            target: target_uuid,
            job: job.clone(),
        })?;
        (plan, job)
    };
    target_matches(&mut control, &plan.schema, &plan.tables)?;
    control.query_drop(format!("CREATE DATABASE IF NOT EXISTS {INTERNAL}"))?;
    control.query_drop(format!(
        "CREATE TABLE IF NOT EXISTS {INTERNAL}.snapshot_receipts (
        job CHAR(64) CHARACTER SET ascii NOT NULL, shard BIGINT UNSIGNED NOT NULL,
        batch BIGINT UNSIGNED NOT NULL, payload LONGBLOB NOT NULL,
        PRIMARY KEY(job,shard,batch)) ENGINE=InnoDB"
    ))?;

    let work: Vec<_> = plan
        .ranges
        .iter()
        .filter(|range| !saved.done.contains_key(&range.id))
        .collect();
    let next = AtomicUsize::new(0);
    let stopped = AtomicBool::new(false);
    let journal = Mutex::new(journal);
    let engine = Worker {
        plan: &plan,
        job: &job,
        journal: &journal,
        latest: &saved.latest,
    };
    thread::scope(|scope| -> Result<()> {
        let handles: Vec<_> = snapshot
            .readers
            .into_iter()
            .map(|mut reader| {
                let target = &options.target;
                let (next, work, stopped, engine) = (&next, &work, &stopped, &engine);
                scope.spawn(move || {
                    let result = (|| -> Result<()> {
                        let mut writer = connect(target)?;
                        while !stopped.load(Ordering::Relaxed) {
                            let Some(range) = work.get(next.fetch_add(1, Ordering::Relaxed)) else {
                                break;
                            };
                            engine.copy(&mut reader, &mut writer, range)?;
                        }
                        Ok(())
                    })();
                    if result.is_err() {
                        stopped.store(true, Ordering::Relaxed);
                    }
                    result
                })
            })
            .collect();
        for handle in handles {
            handle
                .join()
                .map_err(|_| anyhow::anyhow!("snapshot worker panicked"))??;
        }
        Ok(())
    })?;
    let journal = journal
        .into_inner()
        .map_err(|_| anyhow::anyhow!("snapshot WAL lock poisoned"))?;
    let done = read_saved(&journal)?.done;
    ensure!(
        done.len() == plan.ranges.len(),
        "snapshot ended with incomplete ranges"
    );
    Ok(MigrationReport {
        anchor: plan.anchor,
        shards: done.into_values().collect(),
    })
}

struct Worker<'a> {
    plan: &'a SnapshotPlan,
    job: &'a str,
    journal: &'a Mutex<Journal<Record>>,
    latest: &'a BTreeMap<usize, Receipt>,
}

impl Worker<'_> {
    fn record(&self, record: Record) -> Result<()> {
        self.journal
            .lock()
            .map_err(|_| anyhow::anyhow!("snapshot WAL lock poisoned"))?
            .commit(&record)
    }

    fn copy(&self, reader: &mut Conn, writer: &mut Conn, range: &ShardRange) -> Result<()> {
        let table = self.plan.table(range)?;
        let records: Vec<Vec<u8>> = writer.exec(
            format!("SELECT payload FROM {INTERNAL}.snapshot_receipts WHERE job=? AND shard=? ORDER BY batch"),
            (self.job, range.id as u64))?;
        let mut receipts = records
            .iter()
            .map(|row| serde_json::from_slice::<Receipt>(row))
            .collect::<Result<Vec<_>, _>>()?;
        let latest = self.latest.get(&range.id);
        if let Some(latest) = latest {
            ensure!(
                receipts.get(latest.batch) == Some(latest),
                "target lost a committed snapshot receipt"
            );
        }
        for (index, receipt) in receipts.iter().enumerate() {
            ensure!(receipt.batch == index, "target snapshot receipt gap");
            if latest.is_none_or(|latest| receipt.batch > latest.batch) {
                self.record(Record::Batch {
                    shard: range.id,
                    receipt: receipt.clone(),
                })?;
            }
        }
        let insert = table.insert(&self.plan.schema);
        let (select, values) = select_range(
            &self.plan.schema,
            table,
            range,
            receipts
                .last()
                .and_then(|receipt| receipt.last_key.as_deref()),
        );
        let mut cursor = reader.exec_iter(select, Params::Positional(values))?;

        if table.keys.is_empty() {
            if receipts.is_empty() {
                let mut tx = writer.start_transaction(mysql::TxOpts::default())?;
                let mut tree = Merkle::default();
                let mut rows = 0;
                for row in cursor {
                    let row = row?;
                    tree.row(&row)?;
                    tx.exec_drop(&insert, Params::Positional(row.unwrap()))?;
                    rows += 1;
                }
                let receipt = Receipt {
                    batch: 0,
                    rows,
                    digest: tree.root(),
                    last_key: None,
                };
                insert_receipt(&mut tx, self.job, range.id, &receipt)?;
                tx.commit()?;
                #[cfg(feature = "chaos")]
                crate::crash_barrier("snapshot_after_target_commit")?;
                self.record(Record::Batch {
                    shard: range.id,
                    receipt: receipt.clone(),
                })?;
                receipts.push(receipt);
            }
        } else {
            loop {
                let rows = cursor
                    .by_ref()
                    .take(self.plan.batch_rows)
                    .collect::<Result<Vec<_>, _>>()?;
                if rows.is_empty() {
                    break;
                }
                let mut tree = Merkle::default();
                for row in &rows {
                    tree.row(row)?;
                }
                let last = rows.last().context("batch has no last row")?;
                let last_key = table
                    .keys
                    .iter()
                    .map(|&index| {
                        last.as_ref(index)
                            .cloned()
                            .map(KeyValue::from)
                            .context("last primary key missing")
                    })
                    .collect::<Result<Vec<_>>>()?;
                let receipt = Receipt {
                    batch: receipts.len(),
                    rows: rows.len() as u64,
                    digest: tree.root(),
                    last_key: Some(last_key),
                };
                let mut tx = writer.start_transaction(mysql::TxOpts::default())?;
                tx.exec_batch(
                    &insert,
                    rows.into_iter().map(|row| Params::Positional(row.unwrap())),
                )?;
                insert_receipt(&mut tx, self.job, range.id, &receipt)?;
                tx.commit()?;
                #[cfg(feature = "chaos")]
                crate::crash_barrier("snapshot_after_target_commit")?;
                self.record(Record::Batch {
                    shard: range.id,
                    receipt: receipt.clone(),
                })?;
                receipts.push(receipt);
            }
        }
        let mut tree = Merkle::default();
        let mut rows = 0;
        for receipt in &receipts {
            rows += receipt.rows;
            tree.push(receipt.digest);
        }
        self.record(Record::Done(ShardDigest {
            id: range.id,
            rows,
            sha256: hex::encode(tree.root()),
        }))
    }
}

impl SnapshotPlan {
    fn table(&self, range: &ShardRange) -> Result<&Table> {
        self.tables
            .iter()
            .find(|table| table.name == range.table)
            .context("shard table missing")
    }
}

fn insert_receipt(
    tx: &mut impl Queryable,
    job: &str,
    shard: usize,
    receipt: &Receipt,
) -> Result<()> {
    tx.exec_drop(
        format!(
            "INSERT INTO {INTERNAL}.snapshot_receipts (job,shard,batch,payload) VALUES (?,?,?,?)"
        ),
        (
            job,
            shard as u64,
            receipt.batch as u64,
            serde_json::to_vec(receipt)?,
        ),
    )?;
    Ok(())
}

fn select_range(
    schema: &str,
    table: &Table,
    range: &ShardRange,
    last_key: Option<&[KeyValue]>,
) -> (String, Vec<Value>) {
    let mut conditions = Vec::new();
    let mut values = Vec::new();
    for (operator, bound) in [
        (">", last_key),
        (">=", range.lower_inclusive.as_deref()),
        ("<", range.upper_exclusive.as_deref()),
    ] {
        if let Some(bound) = bound {
            conditions.push(format!(
                "({}) {operator} ({})",
                table.keys(),
                placeholders(bound.len())
            ));
            values.extend(bound.iter().map(Value::from));
        }
    }
    let filter = if conditions.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conditions.join(" AND "))
    };
    (
        format!(
            "SELECT {} FROM {}{filter} ORDER BY {}",
            table.names(),
            qualified(schema, &table.name),
            table.order()
        ),
        values,
    )
}

fn scan_digest(
    conn: &mut Conn,
    plan: &SnapshotPlan,
    table: &Table,
    range: &ShardRange,
) -> Result<ShardDigest> {
    let (sql, values) = select_range(&plan.schema, table, range, None);
    let mut root = Merkle::default();
    let mut leaf = Merkle::default();
    let mut rows = 0;
    for row in conn.exec_iter(sql, Params::Positional(values))? {
        let row: Row = row?;
        leaf.row(&row)?;
        rows += 1;
        if !table.keys.is_empty() && rows % plan.batch_rows as u64 == 0 {
            root.push(std::mem::take(&mut leaf).root());
        }
    }
    if table.keys.is_empty() || rows % plan.batch_rows as u64 != 0 {
        root.push(leaf.root());
    }
    Ok(ShardDigest {
        id: range.id,
        rows,
        sha256: hex::encode(root.root()),
    })
}

/// Compare aligned source and target data. Hold application writes at the target
/// during verification. If given, validate the requested source GTID boundary.
pub fn verify_snapshot(
    source: &SnapshotOptions,
    target: &str,
    at_gtid: Option<&str>,
) -> Result<VerificationReport> {
    verify_at(source, target, at_gtid, None)
}

/// Compare source and target at the exact GTID set recorded by local CDC.
pub fn verify_catchup(
    source: &SnapshotOptions,
    target: &str,
    at_gtid: &str,
    state: &Path,
) -> Result<VerificationReport> {
    verify_at(source, target, Some(at_gtid), Some(state))
}

fn verify_at(
    source: &SnapshotOptions,
    target: &str,
    at_gtid: Option<&str>,
    state: Option<&Path>,
) -> Result<VerificationReport> {
    let mut snapshot = Snapshot::begin(source, 1)?;
    if let Some(gtid) = at_gtid {
        let same: Option<u8> = snapshot.readers[0].exec_first(
            "SELECT GTID_SUBSET(?, ?) AND GTID_SUBSET(?, ?)",
            (gtid, &snapshot.anchor.gtid, &snapshot.anchor.gtid, gtid),
        )?;
        ensure!(
            same == Some(1),
            "source snapshot does not match the requested GTID boundary"
        );
    }
    let plan = build_plan(source, snapshot.anchor, &mut snapshot.readers[0])?;
    let mut target = connect(target)?;
    lock_target(&mut target, &plan.schema)?;
    if let Some(state) = state {
        crate::binlog::verify_checkpoint(
            state,
            &plan.schema,
            &identity(&mut target)?.0,
            &plan.anchor.gtid,
        )?;
    }
    target_matches(&mut target, &plan.schema, &plan.tables)?;
    begin_read(&mut target)?;

    let mut report = VerificationReport {
        anchor: plan.anchor.clone(),
        matched: 0,
        mismatches: Vec::new(),
    };
    for range in &plan.ranges {
        let table = plan.table(range)?;
        let expected = scan_digest(&mut snapshot.readers[0], &plan, table, range)?;
        let actual = scan_digest(&mut target, &plan, table, range)?;
        if expected == actual {
            report.matched += 1;
        } else {
            report.mismatches.push(ShardMismatch {
                range: range.clone(),
                expected,
                actual,
            });
        }
    }
    Ok(report)
}

/// Read the baseline only from a completed job, and check its target using
/// the original range digests before a first CDC handoff.
pub(crate) fn completed_baseline(
    state: &Path,
    schema: &str,
    target: &mut Conn,
    verify: bool,
) -> Result<SnapshotAnchor> {
    let journal = Journal::open(&state.join("snapshot"))?;
    let saved = read_saved(&journal)?;
    let (plan, uuid, _) = saved.start.context("snapshot baseline missing")?;
    ensure!(
        plan.schema == schema
            && uuid == identity(target)?.0
            && saved.done.len() == plan.ranges.len(),
        "completed snapshot for this target is required"
    );
    if verify {
        target_matches(target, schema, &plan.tables)?;
        begin_read(target)?;
        for range in &plan.ranges {
            let actual = scan_digest(target, &plan, plan.table(range)?, range)?;
            ensure!(
                saved.done.get(&range.id) == Some(&actual),
                "target baseline differs at shard {}",
                range.id
            );
        }
        target.query_drop("COMMIT")?;
    }
    Ok(plan.anchor)
}
