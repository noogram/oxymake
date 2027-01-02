//! The journal `state.db` uses, and what happens to a database that was
//! left in WAL mode.
//!
//! A project on a shared filesystem is opened from several login nodes, and
//! SQLite's write-ahead log needs memory shared between the processes that
//! open the database, which a network filesystem does not provide between
//! hosts. `OX_SQLITE_JOURNAL` forces the choice, which is how these tests
//! exercise the rollback journal on a local disk.
//!
//! The concurrency tests start real processes: POSIX record locks belong to
//! a process, so two threads of one process do not exercise the same code in
//! SQLite. Their number and their time bound are fixed.

#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use ox_state::db::{JobRecord, StateDb};
use tempfile::TempDir;

/// Writers started together, and transactions each of them commits.
const WRITERS: usize = 4;
const WRITES_PER_WRITER: usize = 50;

/// Every writer must be done within this; the point of the rollback journal
/// is that a writer waits for its turn, not for ever.
const WRITE_BOUND: Duration = Duration::from_secs(120);

/// Opening a database another process holds in WAL mode must not wait for
/// that process — `ox status` runs during `ox run --follow`.
const OPEN_BOUND: Duration = Duration::from_secs(5);

fn make_job(id: &str) -> JobRecord {
    JobRecord {
        id: id.to_string(),
        rule_name: "build".into(),
        wildcards: "{}".into(),
        tags: "{}".into(),
        cache_key: None,
        run_id: None,
    }
}

/// `PRAGMA journal_mode` as the file itself reports it, read through a
/// connection of its own so that the answer is not the one `StateDb` chose
/// in this process.
fn journal_mode_of(path: &Path) -> String {
    let conn = rusqlite::Connection::open(path).expect("open for pragma read");
    let mode: String = conn
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .expect("read journal_mode");
    mode.to_ascii_lowercase()
}

fn integrity_check(path: &Path) -> String {
    let conn = rusqlite::Connection::open(path).expect("open for integrity_check");
    conn.query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("run integrity_check")
}

fn wait_for_marker(path: &Path, deadline: Duration) -> bool {
    let start = Instant::now();
    while !path.exists() {
        if start.elapsed() > deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    true
}

/// Re-run this test binary with one `#[ignore]` helper selected.
fn helper(name: &str) -> Command {
    let exe = std::env::current_exe().expect("current_exe");
    let mut cmd = Command::new(exe);
    cmd.args(["--exact", name, "--ignored", "--nocapture"]);
    cmd
}

// ---------------------------------------------------------------------------
// Helper subprocesses
// ---------------------------------------------------------------------------

/// Commits `WRITES_PER_WRITER` transactions of its own on the shared
/// database. Spawned by [`several_processes_lose_no_update_in_rollback_mode`].
#[test]
#[ignore = "subprocess helper"]
fn writer_subprocess() {
    let db_path = std::env::var("OX_TEST_DB").expect("OX_TEST_DB");
    let prefix = std::env::var("OX_TEST_PREFIX").expect("OX_TEST_PREFIX");
    let db = StateDb::open(Path::new(&db_path)).expect("writer: open");
    for i in 0..WRITES_PER_WRITER {
        db.register_jobs(&[make_job(&format!("{prefix}-{i}"))])
            .expect("writer: register");
    }
    db.close().expect("writer: close");
}

/// Holds the database open in WAL mode with a read transaction, which is
/// what stops another process from switching the journal.
#[test]
#[ignore = "subprocess helper"]
fn wal_holder_subprocess() {
    let db_path = std::env::var("OX_TEST_DB").expect("OX_TEST_DB");
    let marker = std::env::var("OX_TEST_MARKER").expect("OX_TEST_MARKER");
    let conn = rusqlite::Connection::open(&db_path).expect("holder: open");
    conn.execute_batch("BEGIN DEFERRED; SELECT COUNT(*) FROM jobs;")
        .expect("holder: read transaction");
    std::fs::write(&marker, b"held").expect("holder: marker");
    std::thread::sleep(Duration::from_secs(120));
}

/// Opens the database the way `ox status` would and reports the journal it
/// ended up on. Its stderr is what the parent reads the warning from.
#[test]
#[ignore = "subprocess helper"]
fn opener_subprocess() {
    let db_path = std::env::var("OX_TEST_DB").expect("OX_TEST_DB");
    let db = StateDb::open(Path::new(&db_path)).expect("opener: open must not fail");
    db.close().expect("opener: close");
    println!("journal={}", journal_mode_of(Path::new(&db_path)));
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Several processes writing to one database in rollback-journal mode: every
/// transaction is recorded, the file stays sound, and no writer waits past
/// the bound.
#[test]
#[serial_test::serial(ox_sqlite_journal)]
fn several_processes_lose_no_update_in_rollback_mode() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("state.db");
    // SAFETY: the variable is read when a database is opened; this test
    // owns the process and sets it before opening anything.
    unsafe { std::env::set_var("OX_SQLITE_JOURNAL", "rollback") };

    StateDb::open(&db_path).unwrap().close().unwrap();
    assert_eq!(
        journal_mode_of(&db_path),
        "delete",
        "the variable must decide the journal"
    );

    let started = Instant::now();
    let children: Vec<_> = (0..WRITERS)
        .map(|w| {
            helper("writer_subprocess")
                .env("OX_TEST_DB", &db_path)
                .env("OX_TEST_PREFIX", format!("w{w}"))
                .env("OX_SQLITE_JOURNAL", "rollback")
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .expect("spawn writer")
        })
        .collect();

    for mut child in children {
        let status = child.wait().expect("wait for writer");
        assert!(status.success(), "a writer failed: {status}");
    }
    let elapsed = started.elapsed();
    assert!(
        elapsed < WRITE_BOUND,
        "writers took {elapsed:?}, more than the {WRITE_BOUND:?} bound"
    );

    let db = StateDb::open(&db_path).unwrap();
    let counts = db.job_counts().unwrap();
    db.close().unwrap();
    assert_eq!(
        counts.pending,
        WRITERS * WRITES_PER_WRITER,
        "an update was lost"
    );
    assert_eq!(integrity_check(&db_path), "ok");
    assert_eq!(journal_mode_of(&db_path), "delete");

    unsafe { std::env::remove_var("OX_SQLITE_JOURNAL") };
}

/// A database left in WAL mode is converted when it is next opened, and
/// keeps its rows.
#[test]
#[serial_test::serial(ox_sqlite_journal)]
fn a_closed_wal_database_is_converted_and_keeps_its_rows() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("state.db");

    // SAFETY: as above — this test owns the process environment.
    unsafe { std::env::set_var("OX_SQLITE_JOURNAL", "wal") };
    let db = StateDb::open(&db_path).unwrap();
    db.register_jobs(&[make_job("kept-1"), make_job("kept-2")])
        .unwrap();
    db.close().unwrap();
    assert_eq!(journal_mode_of(&db_path), "wal");

    unsafe { std::env::set_var("OX_SQLITE_JOURNAL", "rollback") };
    let db = StateDb::open(&db_path).unwrap();
    let pending = db.jobs_by_status("pending").unwrap();
    db.close().unwrap();

    assert_eq!(journal_mode_of(&db_path), "delete", "not converted");
    assert_eq!(pending.len(), 2, "rows lost in the conversion");
    unsafe { std::env::remove_var("OX_SQLITE_JOURNAL") };
}

/// While another process holds a WAL database, the conversion is refused:
/// the opening still succeeds, says so once, stays on WAL, and converts at
/// the next opening once the holder is gone.
#[test]
#[serial_test::serial(ox_sqlite_journal)]
fn a_held_wal_database_stays_wal_with_a_warning_then_converts() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("state.db");
    let marker = dir.path().join("held");

    // SAFETY: as above.
    unsafe { std::env::set_var("OX_SQLITE_JOURNAL", "wal") };
    StateDb::open(&db_path).unwrap().close().unwrap();
    unsafe { std::env::remove_var("OX_SQLITE_JOURNAL") };
    assert_eq!(journal_mode_of(&db_path), "wal");

    let mut holder = helper("wal_holder_subprocess")
        .env("OX_TEST_DB", &db_path)
        .env("OX_TEST_MARKER", &marker)
        .env("OX_SQLITE_JOURNAL", "wal")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn holder");
    assert!(
        wait_for_marker(&marker, Duration::from_secs(15)),
        "the holder never took its read transaction"
    );

    let started = Instant::now();
    let blocked = helper("opener_subprocess")
        .env("OX_TEST_DB", &db_path)
        .env("OX_SQLITE_JOURNAL", "rollback")
        .output()
        .expect("run opener");
    let elapsed = started.elapsed();

    let _ = holder.kill();
    let _ = holder.wait();

    let stdout = String::from_utf8_lossy(&blocked.stdout).to_string();
    let stderr = String::from_utf8_lossy(&blocked.stderr).to_string();
    assert!(
        blocked.status.success(),
        "opening must not fail while another process holds the database: {stderr}"
    );
    assert!(
        stdout.contains("journal=wal"),
        "it must carry on in WAL: {stdout}"
    );
    assert!(
        stderr.to_lowercase().contains("wal"),
        "it must say once that the database is still in WAL: {stderr}"
    );
    assert!(
        elapsed < OPEN_BOUND,
        "opening waited {elapsed:?}, more than the {OPEN_BOUND:?} bound"
    );

    // The holder is gone: the next opening converts.
    let converted = helper("opener_subprocess")
        .env("OX_TEST_DB", &db_path)
        .env("OX_SQLITE_JOURNAL", "rollback")
        .output()
        .expect("run opener again");
    assert!(converted.status.success());
    assert!(
        String::from_utf8_lossy(&converted.stdout).contains("journal=delete"),
        "not converted at the next opening: {}",
        String::from_utf8_lossy(&converted.stdout)
    );
}

/// Nothing changes on a local disk: the databases stay on WAL.
#[test]
#[serial_test::serial(ox_sqlite_journal)]
fn a_local_disk_without_the_variable_stays_on_wal() {
    let dir = TempDir::new().unwrap();
    let db_path: PathBuf = dir.path().join("state.db");
    assert!(
        std::env::var("OX_SQLITE_JOURNAL").is_err(),
        "this test must run without the override"
    );
    StateDb::open(&db_path).unwrap().close().unwrap();
    assert_eq!(journal_mode_of(&db_path), "wal");
}

/// A value the variable does not define is an error, not a silent fallback.
#[test]
#[serial_test::serial(ox_sqlite_journal)]
fn an_unknown_journal_value_is_an_error() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("state.db");
    // SAFETY: as above.
    unsafe { std::env::set_var("OX_SQLITE_JOURNAL", "journal") };
    let opened = StateDb::open(&db_path);
    unsafe { std::env::remove_var("OX_SQLITE_JOURNAL") };
    let err = opened.err().expect("an unknown value must be refused");
    let text = err.to_string();
    assert!(text.contains("OX_SQLITE_JOURNAL"), "{text}");
}
