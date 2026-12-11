#![cfg(feature = "chaos")]

use std::{
    io::{BufRead, BufReader, Write},
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use mysql::{Conn, prelude::Queryable};
use mysql_stream_core::{
    BinlogOptions, MigrationOptions, SnapshotMode, SnapshotOptions, migrate, plan_snapshot,
    stream_binlog, verify_catchup, verify_snapshot,
};

const BIN: &str = env!("CARGO_BIN_EXE_mysql-stream");

fn fixture(conn: &mut Conn, schema: &str) {
    conn.query_drop(format!("CREATE DATABASE {schema}"))
        .unwrap();
    conn.query_drop(format!("CREATE TABLE {schema}.items (group_id VARCHAR(40), serial BIGINT UNSIGNED, value_ VARCHAR(40), PRIMARY KEY (group_id,serial)) ENGINE=InnoDB")).unwrap();
    conn.query_drop(format!(
        "CREATE TABLE {schema}.keyless (label VARCHAR(20)) ENGINE=InnoDB"
    ))
    .unwrap();
}

fn barrier(args: &[&str], phase: &str) -> Child {
    let mut child = Command::new(BIN)
        .args(args)
        .env("MYSQL_STREAM_CRASH_BARRIER", phase)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let (send, receive) = mpsc::channel();
    thread::spawn(move || {
        let mut line = String::new();
        let mut stdout = BufReader::new(stdout);
        let _ = stdout.read_line(&mut line);
        let _ = send.send(line);
        let _ = std::io::copy(&mut stdout, &mut std::io::sink());
    });
    let line = receive
        .recv_timeout(Duration::from_secs(30))
        .unwrap_or_default();
    if line.trim() != format!("barrier={phase}") {
        let _ = child.kill();
        let _ = child.wait();
        panic!("missing {phase} barrier: {line}");
    }
    child
}

fn kill(mut child: Child) {
    child.kill().unwrap();
    assert!(!child.wait().unwrap().success());
}

fn invoke(args: &[&str]) -> serde_json::Value {
    let out = Command::new(BIN).args(args).output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

fn gtid(conn: &mut Conn) -> String {
    conn.query_first("SELECT @@GLOBAL.gtid_executed")
        .unwrap()
        .unwrap()
}

#[test]
#[ignore = "requires the two disposable MySQL instances from test/test-migration.sh"]
fn snapshot_and_cdc_resume_and_verify() {
    let root = tempfile::tempdir().unwrap();
    let src = std::env::var("MYSQL_TEST_SOURCE").unwrap();
    let dst = std::env::var("MYSQL_TEST_TARGET").unwrap();
    let mut source = Conn::new(src.as_str()).unwrap();
    let mut target = Conn::new(dst.as_str()).unwrap();
    let schema = "migration_fixture";
    fixture(&mut source, schema);
    fixture(&mut target, schema);
    source.query_drop("INSERT INTO migration_fixture.items VALUES ('z',18446744073709551610,'large'),('a',2,'two'),('a',19,'nineteen'),('é',5,'text'),('a',9523,'sparse')").unwrap();
    source.query_drop("INSERT INTO migration_fixture.keyless VALUES (NULL),('duplicate'),('duplicate'),(''),('é')").unwrap();
    source.query_drop("SET GLOBAL super_read_only=ON").unwrap();

    let options = SnapshotOptions {
        source: src.clone(),
        schema: schema.into(),
        mode: SnapshotMode::Frozen,
        workers: 3,
        range_rows: 2,
        batch_rows: 1,
    };
    let plan = plan_snapshot(&options).unwrap();
    assert_eq!(plan.ranges.len(), 4);
    let state = root.path().to_str().unwrap();
    let base = [
        "migrate",
        "--source",
        &src,
        "--target",
        &dst,
        "--schema",
        schema,
        "--state-dir",
        state,
        "--range-rows",
        "2",
        "--batch-rows",
        "1",
        "--workers",
        "1",
    ];
    kill(barrier(&base, "snapshot_after_target_commit"));
    let mut resume = base;
    *resume.last_mut().unwrap() = "3";
    let migrated = invoke(&resume);
    assert_eq!(migrated["shards"].as_array().unwrap().len(), 4);
    assert_eq!(invoke(&resume), migrated);
    let report = migrate(&MigrationOptions {
        snapshot: options.clone(),
        target: dst.clone(),
        state_dir: root.path().into(),
    })
    .unwrap();
    assert_eq!(serde_json::to_value(report).unwrap(), migrated);

    assert!(
        verify_snapshot(&options, &dst, Some(&plan.anchor.gtid))
            .unwrap()
            .mismatches
            .is_empty()
    );
    target
        .query_drop(
            "UPDATE migration_fixture.items SET value_='bad' WHERE group_id='a' AND serial=2",
        )
        .unwrap();
    assert_eq!(
        verify_snapshot(&options, &dst, None)
            .unwrap()
            .mismatches
            .len(),
        1
    );
    target
        .query_drop(
            "UPDATE migration_fixture.items SET value_='two' WHERE group_id='a' AND serial=2",
        )
        .unwrap();

    source.query_drop("SET GLOBAL super_read_only=OFF").unwrap();
    let mut mutation = source.start_transaction(mysql::TxOpts::default()).unwrap();
    mutation.query_drop("UPDATE migration_fixture.items SET serial=3,value_='three' WHERE group_id='a' AND serial=2").unwrap();
    mutation
        .query_drop("DELETE FROM migration_fixture.items WHERE group_id='a' AND serial=19")
        .unwrap();
    mutation
        .query_drop("INSERT INTO migration_fixture.items VALUES ('bb',7,'new')")
        .unwrap();
    mutation.commit().unwrap();
    source.query_drop("FLUSH BINARY LOGS").unwrap();
    source
        .query_drop("INSERT INTO migration_fixture.items VALUES ('c',9,'rotated')")
        .unwrap();
    let checkpoint = gtid(&mut source);
    let cdc = [
        "binlog-stream",
        "--source",
        &src,
        "--target",
        &dst,
        "--schema",
        schema,
        "--state-dir",
        state,
        "--server-id",
        "401",
        "--until-gtid",
        &checkpoint,
    ];
    kill(barrier(&cdc, "binlog_after_capture"));
    let updated = |target: &mut Conn| {
        target
            .query_first::<u64, _>(
                "SELECT COUNT(*) FROM migration_fixture.items WHERE group_id='a' AND serial=3",
            )
            .unwrap()
            .unwrap()
    };
    assert_eq!(updated(&mut target), 0);
    kill(barrier(&cdc, "binlog_after_apply"));
    assert_eq!(updated(&mut target), 1);
    assert_eq!(invoke(&cdc)["applied_gtid"], checkpoint);
    assert_eq!(updated(&mut target), 1);
    assert_eq!(invoke(&cdc)["transactions"], 2);
    let report = stream_binlog(&BinlogOptions {
        source: src.clone(),
        target: dst.clone(),
        schema: schema.into(),
        state_dir: root.path().into(),
        baseline_gtid: None,
        until_gtid: Some(checkpoint.clone()),
        server_id: 401,
    })
    .unwrap();
    assert_eq!(report.applied_gtid, checkpoint);
    assert_eq!(report.transactions, 2);

    source.query_drop("SET GLOBAL super_read_only=ON").unwrap();
    assert!(
        verify_catchup(&options, &dst, &checkpoint, root.path())
            .unwrap()
            .mismatches
            .is_empty()
    );

    source.query_drop("SET GLOBAL super_read_only=OFF").unwrap();
    reconnect(&cdc[..cdc.len() - 2], &mut source, &mut target);
    source
        .query_drop("INSERT INTO migration_fixture.items VALUES ('missing',10,'purged')")
        .unwrap();
    source.query_drop("FLUSH BINARY LOGS").unwrap();
    let row: mysql::Row = source
        .query_first("SHOW BINARY LOG STATUS")
        .unwrap()
        .unwrap();
    let file: String = row.get(0).unwrap();
    assert!(
        file.bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-'))
    );
    source
        .query_drop(format!("PURGE BINARY LOGS TO '{file}'"))
        .unwrap();
    let current = gtid(&mut source);
    let mut purged = cdc;
    *purged.last_mut().unwrap() = &current;
    let out = Command::new(BIN).args(purged).output().unwrap();
    assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains("purged"));
}

fn reconnect(args: &[&str], source: &mut Conn, target: &mut Conn) {
    fn wait<T>(mut check: impl FnMut() -> Option<T>) -> Option<T> {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(result) = check() {
                return Some(result);
            }
            if Instant::now() >= deadline {
                return None;
            }
            thread::sleep(Duration::from_millis(50));
        }
    }

    fn reader_id(source: &mut Conn) -> Option<u64> {
        source.query_first("SELECT ID FROM INFORMATION_SCHEMA.PROCESSLIST WHERE COMMAND LIKE 'Binlog Dump%' LIMIT 1").unwrap()
    }

    let previous = reader_id(source);
    let mut child = Command::new(BIN)
        .args(args)
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let result = (|| -> Result<(), String> {
        wait(|| reader_id(source).filter(|id| Some(*id) != previous))
            .ok_or_else(|| format!("new binlog reader did not appear after {previous:?}"))?;
        thread::sleep(Duration::from_secs(6));
        let first = reader_id(source)
            .ok_or_else(|| "binlog reader exited during idle heartbeat".to_string())?;
        source
            .query_drop(format!("KILL CONNECTION {first}"))
            .map_err(|error| error.to_string())?;
        wait(|| reader_id(source).filter(|&id| id != first))
            .ok_or_else(|| format!("binlog reader did not reconnect after killing {first}"))?;
        source
            .query_drop("INSERT INTO migration_fixture.items VALUES ('reconnected',12,'delivered')")
            .map_err(|error| error.to_string())?;
        wait(|| {
            let found: Option<u64> = target
                .query_first(
                    "SELECT COUNT(*) FROM migration_fixture.items WHERE group_id='reconnected'",
                )
                .unwrap();
            found.filter(|&count| count == 1)
        })
        .ok_or_else(|| "reconnected reader did not deliver the next row".to_string())?;
        Ok(())
    })();
    let child_status = child.try_wait().unwrap();
    let _ = child.kill();
    let _ = child.wait();
    assert!(
        result.is_ok(),
        "{result:?}; stream CLI status {child_status:?}"
    );
}

#[test]
#[ignore = "requires the two disposable MySQL instances from test/test-migration.sh"]
fn live_snapshot_cutover() {
    let root = tempfile::tempdir().unwrap();
    let src = std::env::var("MYSQL_TEST_SOURCE").unwrap();
    let dst = std::env::var("MYSQL_TEST_TARGET").unwrap();
    let mut source = Conn::new(src.as_str()).unwrap();
    let mut target = Conn::new(dst.as_str()).unwrap();
    fixture(&mut source, "live_fixture");
    fixture(&mut target, "live_fixture");
    source
        .query_drop("INSERT INTO live_fixture.items VALUES ('a',1,'before'),('z',100,'before')")
        .unwrap();
    let state = root.path().to_str().unwrap();
    let args = [
        "migrate",
        "--source",
        &src,
        "--target",
        &dst,
        "--schema",
        "live_fixture",
        "--state-dir",
        state,
        "--snapshot-mode",
        "live",
        "--range-rows",
        "1",
        "--workers",
        "2",
    ];
    let mut child = barrier(&args, "live_snapshot_open");
    let baseline = gtid(&mut source);
    source
        .query_drop("UPDATE live_fixture.items SET value_='after'")
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"continue\n")
        .unwrap();
    assert!(child.wait().unwrap().success());
    let rows: Vec<String> = target
        .query("SELECT value_ FROM live_fixture.items ORDER BY group_id")
        .unwrap();
    assert_eq!(rows, ["before", "before"]);

    let first_checkpoint = gtid(&mut source);
    assert_ne!(baseline, first_checkpoint);
    let mut cdc = [
        "binlog-stream",
        "--source",
        &src,
        "--target",
        &dst,
        "--schema",
        "live_fixture",
        "--state-dir",
        state,
        "--server-id",
        "402",
        "--until-gtid",
        &first_checkpoint,
    ];
    let caught_up = invoke(&cdc);
    assert_eq!(caught_up["applied_gtid"], first_checkpoint);
    assert_eq!(caught_up["transactions"], 1);

    source
        .query_drop("INSERT INTO live_fixture.items VALUES ('late',42,'before-cutover')")
        .unwrap();
    source.query_drop("SET GLOBAL super_read_only=ON").unwrap();
    let cutover = gtid(&mut source);
    assert_ne!(cutover, first_checkpoint);
    *cdc.last_mut().unwrap() = &cutover;
    let caught_up = invoke(&cdc);
    assert_eq!(caught_up["applied_gtid"], cutover);
    assert_eq!(caught_up["transactions"], 2);

    let verified = invoke(&[
        "verify",
        "--source",
        &src,
        "--target",
        &dst,
        "--schema",
        "live_fixture",
        "--state-dir",
        state,
        "--at-gtid",
        &cutover,
    ]);
    assert_eq!(verified["anchor"]["gtid"], cutover);
    assert_eq!(verified["mismatches"], serde_json::json!([]));
    let values: Vec<String> = target
        .query("SELECT value_ FROM live_fixture.items ORDER BY group_id")
        .unwrap();
    assert_eq!(values, ["after", "before-cutover", "after"]);
    source.query_drop("SET GLOBAL super_read_only=OFF").unwrap();
}
