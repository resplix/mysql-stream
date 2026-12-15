use std::{collections::BTreeMap, path::PathBuf, str::FromStr, thread, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use mysql::{
    BinlogRequest, BinlogStream, Conn, Params, Row, Value,
    binlog::{
        events::{EventData, RowsEventData},
        row::BinlogRow,
    },
    prelude::Queryable,
};
use mysql_common::packets::{GnoInterval, Sid};
use serde::{Deserialize, Serialize};

use crate::{
    database::{
        INTERNAL, KeyValue, Table, connect, durable_target, identity, qualified, quote, tables,
        target_matches, validate_schema,
    },
    journal::Journal,
    snapshot::{completed_baseline, lock_target},
};

pub struct BinlogOptions {
    pub source: String,
    pub target: String,
    pub schema: String,
    pub state_dir: PathBuf,
    /// Use the exact GTID set of a physical backup restored at the target.
    /// Otherwise use the verified logical snapshot in this state directory.
    pub baseline_gtid: Option<String>,
    pub until_gtid: Option<String>,
    pub server_id: u32,
}

#[derive(Debug, Clone, Serialize)]
pub struct BinlogReport {
    pub applied_gtid: String,
    pub transactions: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct Binding {
    source: String,
    target: String,
    schema: String,
    start: String,
    tables: Vec<Table>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Mutation {
    table: String,
    before: Option<Vec<KeyValue>>,
    after: Option<Vec<KeyValue>>,
}

#[derive(Debug, Serialize, Deserialize)]
enum Record {
    Job(Binding),
    Begin(String),
    Row(Mutation),
    Commit,
    Applied,
    Abandon,
}

#[derive(Default)]
struct Recovery {
    job: Option<Binding>,
    active: Option<(u64, String)>,
    pending: Option<(u64, String)>,
    applied: GtidSet,
    transactions: u64,
}

fn recover(journal: &mut Journal<Record>) -> Result<Recovery> {
    let mut state = Recovery::default();
    for (sequence, entry) in journal.read().enumerate() {
        match entry? {
            Record::Job(job) if sequence == 0 => {
                state.applied = GtidSet::parse(&job.start)?;
                state.job = Some(job);
            }
            Record::Begin(gtid)
                if state.job.is_some() && state.pending.is_none() && state.active.is_none() =>
            {
                state.active = Some((sequence as u64, gtid));
            }
            Record::Row(_) if state.active.is_some() => {}
            Record::Commit if state.active.is_some() => state.pending = state.active.take(),
            Record::Applied if state.pending.is_some() => {
                let (_, gtid) = state
                    .pending
                    .take()
                    .context("applied transaction missing")?;
                state.applied.include(&gtid)?;
                state.transactions += 1;
            }
            Record::Abandon if state.active.is_some() => {
                state.active = None;
            }
            _ => bail!("invalid CDC journal record order"),
        }
    }
    if state.active.take().is_some() {
        journal.commit(&Record::Abandon)?;
    }
    Ok(state)
}

/// Replay complete WAL transactions before opening a GTID auto-positioned binlog connection.
pub fn stream_binlog(options: &BinlogOptions) -> Result<BinlogReport> {
    validate_schema(&options.schema)?;
    ensure!(
        options.server_id > 0,
        "a unique nonzero binlog server ID is required"
    );
    let mut journal = Journal::open(&options.state_dir.join("binlog"))?;
    match wal_rs::sentinel::ShutdownSignals::install() {
        Ok(signals) => journal.watch_shutdown(signals),
        Err(error) => eprintln!("mysql-stream: shutdown signal handler unavailable: {error}"),
    }
    let mut state = recover(&mut journal)?;
    let mut source = connect(&options.source)?;
    let mut target = connect(&options.target)?;
    lock_target(&mut target, &options.schema)?;
    durable_target(&mut target)?;
    let (source_uuid, source_executed) = identity(&mut source)?;
    let (target_uuid, target_executed) = identity(&mut target)?;
    ensure!(
        source_uuid != target_uuid,
        "source and target must be separate MySQL instances"
    );
    let (mode, format, image, metadata, compressed): (String, String, String, String, u8) = source.query_first(
        "SELECT @@GLOBAL.gtid_mode, @@GLOBAL.binlog_format, @@GLOBAL.binlog_row_image, @@GLOBAL.binlog_row_metadata, @@GLOBAL.binlog_transaction_compression",
    )?.context("source binlog configuration missing")?;
    ensure!(
        mode == "ON" && format == "ROW" && image == "FULL" && metadata == "FULL" && compressed == 0,
        "source requires GTID ON, ROW, FULL row images and metadata, and transaction compression OFF"
    );
    let layout = tables(&mut source, &options.schema)?;
    target_matches(&mut target, &options.schema, &layout)?;
    let start = match &options.baseline_gtid {
        Some(gtid) => {
            let base = GtidSet::parse(gtid)?.to_string();
            ensure!(
                subset(&mut source, &base, &target_executed)?,
                "physical backup GTIDs are absent from the target"
            );
            base
        }
        None => GtidSet::parse(
            &completed_baseline(
                &options.state_dir,
                &options.schema,
                &mut target,
                state.job.is_none(),
            )?
            .gtid,
        )?
        .to_string(),
    };
    ensure!(
        subset(&mut source, &start, &source_executed)?,
        "source does not contain the backup GTID baseline"
    );
    let binding = Binding {
        source: source_uuid,
        target: target_uuid,
        schema: options.schema.clone(),
        start,
        tables: layout,
    };
    match &state.job {
        Some(saved) => ensure!(
            saved == &binding,
            "CDC state belongs to a different baseline, target, or schema"
        ),
        None => {
            journal.commit(&Record::Job(binding.clone()))?;
            state.applied = GtidSet::parse(&binding.start)?;
        }
    }
    let job = blake3::hash(&serde_json::to_vec(&binding)?)
        .to_hex()
        .to_string();
    target.query_drop(format!("CREATE DATABASE IF NOT EXISTS {INTERNAL}"))?;
    target.query_drop(format!(
        "CREATE TABLE IF NOT EXISTS {INTERNAL}.binlog_receipts (
        job CHAR(64) CHARACTER SET ascii NOT NULL, gtid VARCHAR(128) CHARACTER SET ascii NOT NULL,
        PRIMARY KEY(job,gtid)) ENGINE=InnoDB"
    ))?;
    let receipt_count: u64 = target
        .exec_first(
            format!("SELECT COUNT(*) FROM {INTERNAL}.binlog_receipts WHERE job=?"),
            (&job,),
        )?
        .context("target receipt count missing")?;
    ensure!(
        receipt_count >= state.transactions
            && receipt_count <= state.transactions + u64::from(state.pending.is_some()),
        "target CDC receipts disagree with the local WAL"
    );
    let goal = options
        .until_gtid
        .as_deref()
        .map(GtidSet::parse)
        .transpose()?;
    if let Some(goal) = &goal {
        ensure!(
            goal.contains(&state.applied),
            "requested GTID boundary precedes target progress"
        );
    }
    if let Some((sequence, gtid)) = state.pending.take() {
        require_before_cutoff(goal.as_ref(), &gtid)?;
        apply(&mut target, &mut journal, &binding, &job, sequence, &gtid)?;
        state.applied.include(&gtid)?;
        state.transactions += 1;
    }
    let mut retries = 0;
    while goal
        .as_ref()
        .is_none_or(|goal| !state.applied.contains(goal))
    {
        let applied = state.applied.to_string();
        let (uuid, executed) = identity(&mut source)?;
        ensure!(
            uuid == binding.source && subset(&mut source, &applied, &executed)?,
            "source identity or GTID history changed"
        );
        let purged: String = source
            .query_first("SELECT @@GLOBAL.gtid_purged")?
            .context("purged GTIDs missing")?;
        ensure!(
            subset(&mut source, &purged, &applied)?,
            crate::MysqlStreamError::BinlogHistoryPurged
        );
        let mut stream_connection = connect(&options.source)?;
        stream_connection.query_drop("SET @master_heartbeat_period=5000000000")?;
        let mut stream = stream_connection.get_binlog_stream(
            BinlogRequest::new(options.server_id)
                .with_use_gtid(true)
                .with_sids(state.applied.sids()),
        )?;
        let before = state.transactions;
        let outcome = capture(
            &mut stream,
            &mut journal,
            &mut target,
            &binding,
            &job,
            &mut state,
            goal.as_ref(),
        );
        if state.transactions != before {
            retries = 0;
        }
        match outcome {
            Ok(true) => break,
            Ok(false) if retries < 5 => {
                retries += 1;
                source = connect(&options.source)?;
                thread::sleep(Duration::from_millis(200 * retries));
            }
            Ok(false) => bail!(
                "binlog disconnected repeatedly; rerun to continue from {}",
                state.applied
            ),
            Err(error) => return Err(error),
        }
    }
    Ok(BinlogReport {
        applied_gtid: state.applied.to_string(),
        transactions: state.transactions,
    })
}

pub(crate) fn verify_checkpoint(
    state: &std::path::Path,
    schema: &str,
    target_uuid: &str,
    gtid: &str,
) -> Result<()> {
    let mut journal = Journal::open(&state.join("binlog"))?;
    let recovered = recover(&mut journal)?;
    let job = recovered
        .job
        .context("no CDC checkpoint in this state directory")?;
    ensure!(
        job.schema == schema
            && job.target == target_uuid
            && recovered.pending.is_none()
            && recovered.applied.0 == GtidSet::parse(gtid)?.0,
        "target CDC checkpoint does not match the requested source GTID boundary"
    );
    Ok(())
}

fn subset(conn: &mut Conn, left: &str, right: &str) -> Result<bool> {
    let contains: Option<u8> = conn.exec_first("SELECT GTID_SUBSET(?,?)", (left, right))?;
    Ok(contains == Some(1))
}

fn capture(
    stream: &mut BinlogStream,
    journal: &mut Journal<Record>,
    target: &mut Conn,
    binding: &Binding,
    job: &str,
    state: &mut Recovery,
    goal: Option<&GtidSet>,
) -> Result<bool> {
    let mut active = None;
    while let Some(event) = stream.next() {
        if let Some(signal) = journal.shutdown_requested() {
            if active.take().is_some() {
                journal.commit(&Record::Abandon)?;
            }
            eprintln!("mysql-stream: shutdown requested ({signal:?}); stopping binlog capture");
            return Ok(true);
        }
        let event = match event {
            Ok(event) => event,
            Err(mysql::Error::MySqlError(error)) if matches!(error.code, 1053 | 1317 | 1927) => {
                break;
            }
            Err(error) if error.is_connectivity_error() => break,
            Err(error) => return Err(error.into()),
        };
        match event.read_data()?.context("unsupported binlog event")? {
            EventData::GtidEvent(event) => {
                ensure!(event.tag().is_none(), "tagged GTIDs are unsupported");
                ensure!(
                    active.is_none(),
                    "GTID started before prior transaction ended"
                );
                let gtid = format!("{}:{}", display_uuid(event.sid()), event.gno());
                let sequence = journal.position();
                journal.append(&Record::Begin(gtid.clone()))?;
                active = Some((sequence, gtid));
            }
            EventData::RowsEvent(rows) => {
                ensure!(active.is_some(), "row event outside a GTID transaction");
                capture_rows(journal, stream, binding, rows)?;
            }
            EventData::QueryEvent(event) if event.query_raw().eq_ignore_ascii_case(b"BEGIN") => {
                ensure!(active.is_some(), "BEGIN without GTID");
            }
            EventData::QueryEvent(event) if event.query_raw().eq_ignore_ascii_case(b"ROLLBACK") => {
                if active.take().is_some() {
                    journal.commit(&Record::Abandon)?;
                }
            }
            EventData::QueryEvent(event) if !event.query_raw().eq_ignore_ascii_case(b"COMMIT") => {
                bail!("statement or DDL event is unsupported; CDC stopped at the last durable GTID")
            }
            EventData::QueryEvent(_) | EventData::XidEvent(_) => {
                let (sequence, gtid) = active.take().context("commit without a GTID")?;
                journal.commit(&Record::Commit)?;
                #[cfg(feature = "chaos")]
                crate::crash_barrier("binlog_after_capture")?;
                require_before_cutoff(goal, &gtid)?;
                apply(target, journal, binding, job, sequence, &gtid)?;
                state.applied.include(&gtid)?;
                state.transactions += 1;
                if goal.is_some_and(|goal| state.applied.contains(goal)) {
                    return Ok(true);
                }
            }
            EventData::RotateEvent(_)
            | EventData::FormatDescriptionEvent(_)
            | EventData::PreviousGtidsEvent(_)
            | EventData::HeartbeatEvent
            | EventData::TableMapEvent(_)
            | EventData::RowsQueryEvent(_)
            | EventData::StopEvent => {}
            _ => bail!("unsupported binlog event; CDC stopped at the last durable GTID"),
        }
    }
    if active.is_some() {
        journal.commit(&Record::Abandon)?;
    }
    Ok(false)
}

fn require_before_cutoff(goal: Option<&GtidSet>, gtid: &str) -> Result<()> {
    if let Some(goal) = goal {
        ensure!(
            goal.contains(&GtidSet::parse(gtid)?),
            "requested GTID set is not a complete commit boundary; stopped before {gtid}"
        );
    }
    Ok(())
}

fn capture_rows(
    journal: &mut Journal<Record>,
    stream: &BinlogStream,
    binding: &Binding,
    rows: RowsEventData<'_>,
) -> Result<()> {
    let map = stream
        .get_tme(rows.table_id())
        .context("missing row event table map")?;
    if map.database_name_raw() != binding.schema.as_bytes() {
        return Ok(());
    }
    ensure!(
        !matches!(rows, RowsEventData::PartialUpdateRowsEvent(_)),
        "partial row images are unsupported"
    );
    let name = std::str::from_utf8(map.table_name_raw())?;
    let table = binding
        .tables
        .iter()
        .find(|table| table.name == name)
        .context("binlog table layout changed")?;
    for row in rows.rows(map) {
        let (before, after) = row?;
        let before = before
            .map(|row| image(row, table.columns.len()))
            .transpose()?;
        let after = after
            .map(|row| image(row, table.columns.len()))
            .transpose()?;
        journal.append(&Record::Row(Mutation {
            table: name.to_owned(),
            before,
            after,
        }))?;
    }
    Ok(())
}

fn image(row: BinlogRow, width: usize) -> Result<Vec<KeyValue>> {
    let row: Row = row.try_into()?;
    ensure!(
        row.len() == width,
        "row image width differs from target schema"
    );
    (0..width)
        .map(|index| {
            row.as_ref(index)
                .cloned()
                .map(KeyValue::from)
                .context("row image is incomplete")
        })
        .collect()
}

fn apply(
    target: &mut Conn,
    journal: &mut Journal<Record>,
    binding: &Binding,
    job: &str,
    sequence: u64,
    gtid: &str,
) -> Result<()> {
    let mut tx = target.start_transaction(mysql::TxOpts::default())?;
    let receipt: Option<u8> = tx.exec_first(
        format!("SELECT 1 FROM {INTERNAL}.binlog_receipts WHERE job=? AND gtid=?"),
        (job, gtid),
    )?;
    if receipt.is_none() {
        let mut records = journal.read_from(sequence)?;
        ensure!(
            matches!(records.next().transpose()?, Some(Record::Begin(saved)) if saved == gtid),
            "captured transaction header differs"
        );
        loop {
            match records.next().transpose()? {
                Some(Record::Row(row)) => apply_row(&mut tx, binding, row)?,
                Some(Record::Commit) => break,
                _ => bail!("captured transaction missing its commit"),
            }
        }
        tx.exec_drop(
            format!("INSERT INTO {INTERNAL}.binlog_receipts (job,gtid) VALUES (?,?)"),
            (job, gtid),
        )?;
    }
    tx.commit()?;
    #[cfg(feature = "chaos")]
    crate::crash_barrier("binlog_after_apply")?;
    journal.commit(&Record::Applied)
}

fn apply_row(tx: &mut impl Queryable, binding: &Binding, row: Mutation) -> Result<()> {
    let table = binding
        .tables
        .iter()
        .find(|table| table.name == row.table)
        .context("captured table missing")?;
    let table_name = qualified(&binding.schema, &table.name);
    match (row.before, row.after) {
        (None, Some(after)) => tx.exec_drop(
            table.insert(&binding.schema),
            Params::Positional(after.iter().map(Value::from).collect()),
        )?,
        (Some(before), after) => {
            ensure!(before.len() == table.columns.len(), "invalid before image");
            let keyless = table.keys.is_empty();
            let match_columns: Vec<_> = if keyless {
                (0..table.columns.len()).collect()
            } else {
                table.keys.clone()
            };
            let filter = match_columns
                .iter()
                .map(|&id| {
                    let column = quote(&table.columns[id].name);
                    if keyless {
                        format!("CAST({column} AS BINARY) <=> CAST(? AS BINARY)")
                    } else {
                        format!("{column} <=> ?")
                    }
                })
                .collect::<Vec<_>>()
                .join(" AND ");
            let keys: Vec<_> = match_columns
                .iter()
                .map(|&id| Value::from(&before[id]))
                .collect();
            let matching: Vec<u8> = tx.exec(
                format!("SELECT 1 FROM {table_name} WHERE {filter} LIMIT 2 FOR UPDATE"),
                Params::Positional(keys.clone()),
            )?;
            ensure!(
                matching.len() == 1,
                "target row is missing or ambiguous in table {}",
                table.name
            );
            if let Some(after) = after {
                let set = table
                    .columns
                    .iter()
                    .map(|col| format!("{}=?", quote(&col.name)))
                    .collect::<Vec<_>>()
                    .join(",");
                let args = after.iter().map(Value::from).chain(keys).collect();
                tx.exec_drop(
                    format!("UPDATE {table_name} SET {set} WHERE {filter} LIMIT 1"),
                    Params::Positional(args),
                )?;
            } else {
                tx.exec_drop(
                    format!("DELETE FROM {table_name} WHERE {filter} LIMIT 1"),
                    Params::Positional(keys),
                )?;
            }
        }
        (None, None) => bail!("row event has no image"),
    }
    Ok(())
}

#[derive(Default)]
struct GtidSet(BTreeMap<[u8; 16], Vec<(u64, u64)>>);

impl GtidSet {
    fn parse(value: &str) -> Result<Self> {
        let mut set = Self::default();
        for item in value
            .split(',')
            .map(str::trim)
            .filter(|item| !item.is_empty())
        {
            set.include(item)?;
        }
        Ok(set)
    }

    fn include(&mut self, item: &str) -> Result<()> {
        let (id, intervals) = item.split_once(':').context("invalid GTID")?;
        let uuid: [u8; 16] = hex::decode(id.replace('-', ""))?
            .try_into()
            .map_err(|_| anyhow::anyhow!("invalid GTID UUID"))?;
        let ranges = self.0.entry(uuid).or_default();
        for interval in intervals.split(':') {
            let (start, end) = interval.split_once('-').unwrap_or((interval, interval));
            let start = u64::from_str(start)
                .context("invalid or tagged GTID; untagged GTIDs are required")?;
            let end = u64::from_str(end)?;
            ensure!(
                start > 0 && end >= start && end < u64::MAX,
                "invalid GTID interval"
            );
            ranges.push((start, end));
        }
        ranges.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(ranges.len());
        for (start, end) in ranges.drain(..) {
            if let Some(last) = merged.last_mut().filter(|last| start <= last.1 + 1) {
                last.1 = last.1.max(end);
            } else {
                merged.push((start, end));
            }
        }
        *ranges = merged;
        Ok(())
    }

    fn contains(&self, other: &Self) -> bool {
        other.0.iter().all(|(uuid, ranges)| {
            self.0.get(uuid).is_some_and(|ours| {
                ranges.iter().all(|(start, end)| {
                    ours.iter()
                        .any(|range| range.0 <= *start && range.1 >= *end)
                })
            })
        })
    }

    fn sids(&self) -> Vec<Sid<'static>> {
        self.0
            .iter()
            .map(|(&uuid, ranges)| {
                Sid::new(uuid).with_intervals(
                    ranges
                        .iter()
                        .map(|&(start, end)| GnoInterval::new(start, end + 1))
                        .collect(),
                )
            })
            .collect()
    }
}

impl std::fmt::Display for GtidSet {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (index, (&uuid, ranges)) in self.0.iter().enumerate() {
            if index != 0 {
                write!(out, ",")?;
            }
            write!(out, "{}", display_uuid(uuid))?;
            for &(start, end) in ranges {
                write!(out, ":{start}")?;
                if end != start {
                    write!(out, "-{end}")?;
                }
            }
        }
        Ok(())
    }
}

fn display_uuid(uuid: [u8; 16]) -> String {
    let s = hex::encode(uuid);
    format!(
        "{}-{}-{}-{}-{}",
        &s[..8],
        &s[8..12],
        &s[12..16],
        &s[16..20],
        &s[20..]
    )
}
