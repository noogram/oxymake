//! What the CLI does when the databases are on a rollback journal.
//!
//! `OX_SQLITE_JOURNAL=rollback` is how this is exercised on a local disk: a
//! network filesystem is what chooses the rollback journal in the field, and
//! there is none here.

use std::path::Path;
use std::process::Command;

use tempfile::TempDir;

/// What `ox run` says when the rollback journal is in use. Only the start of
/// the line is asserted, so its wording can change.
const NOTICE: &str = "State and cache use SQLite's rollback journal";

fn project() -> TempDir {
    let dir = TempDir::new().unwrap();
    std::fs::write(
        dir.path().join("Oxymakefile.toml"),
        r#"
ox_version = "0.1"

[rule.only]
output = ["out.txt"]
shell = "echo done > out.txt"
"#,
    )
    .unwrap();
    dir
}

fn ox(dir: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ox"));
    cmd.current_dir(dir);
    cmd
}

fn run(dir: &Path, args: &[&str]) -> std::process::Output {
    ox(dir)
        .args(args)
        .env("OX_SQLITE_JOURNAL", "rollback")
        .output()
        .unwrap()
}

/// `PRAGMA journal_mode` as the file reports it.
fn journal_mode_of(path: &Path) -> String {
    let conn = rusqlite::Connection::open(path).unwrap();
    let mode: String = conn
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .unwrap();
    mode.to_ascii_lowercase()
}

/// With `--json`, stdout is the event stream: every line of it has to parse,
/// so the notice must not be printed there.
#[test]
fn every_line_of_json_output_parses_in_rollback_mode() {
    let dir = project();
    let out = run(dir.path(), &["run", "--json"]);
    assert!(out.status.success(), "{out:?}");

    let stdout = String::from_utf8(out.stdout).expect("stdout is UTF-8");
    let mut lines = 0;
    for line in stdout.lines().filter(|l| !l.trim().is_empty()) {
        serde_json::from_str::<serde_json::Value>(line)
            .unwrap_or_else(|e| panic!("stdout line is not JSON ({e}): {line}"));
        lines += 1;
    }
    assert!(lines > 0, "the event stream was empty: {stdout}");
    assert!(
        !stdout.contains(NOTICE),
        "the notice must not reach the event stream: {stdout}"
    );
}

/// Without `--json`, `ox run` says it once; `ox status` and `ox history`
/// never do, and both databases really are on the rollback journal with no
/// `-wal` file left behind.
#[test]
fn ox_run_says_it_once_and_the_reading_commands_never_do() {
    let dir = project();
    let out = run(dir.path(), &["run"]);
    assert!(out.status.success(), "{out:?}");
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert_eq!(
        stdout.matches(NOTICE).count(),
        1,
        "the notice must appear exactly once: {stdout}"
    );

    let oxdir = dir.path().join(".oxymake");
    let state = oxdir.join("state.db");
    let cache = oxdir.join("cache/cache.db");
    for db in [&state, &cache] {
        assert_eq!(
            journal_mode_of(db),
            "delete",
            "{} is not on DELETE",
            db.display()
        );
        let wal = db.with_file_name(format!("{}-wal", db.file_name().unwrap().to_str().unwrap()));
        assert!(!wal.exists(), "{} must not exist", wal.display());
    }

    for command in [vec!["status"], vec!["history"]] {
        let out = run(dir.path(), &command);
        let said = String::from_utf8_lossy(&out.stdout).contains(NOTICE)
            || String::from_utf8_lossy(&out.stderr).contains(NOTICE);
        assert!(
            !said,
            "ox {} must say nothing about the journal",
            command[0]
        );
    }
}

/// A value the variable does not define stops the command: it used to make
/// both databases refuse to open, and the run went on with no cache and no
/// history — every job recomputed, nothing recorded.
#[test]
fn an_unknown_journal_value_stops_the_run_before_any_job() {
    let dir = project();
    let out = ox(dir.path())
        .args(["run"])
        .env("OX_SQLITE_JOURNAL", "journal")
        .output()
        .unwrap();

    assert!(
        !out.status.success(),
        "a typo must not be a warning: {out:?}"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("OX_SQLITE_JOURNAL"),
        "the message must name the variable: {stderr}"
    );
    assert!(
        !dir.path().join("out.txt").exists(),
        "no job may run once the variable is refused"
    );
}

/// The notice is about the rollback journal only: a local disk left to
/// itself still gets WAL and says nothing.
#[test]
fn nothing_is_said_on_a_local_disk() {
    let dir = project();
    let out = ox(dir.path())
        .args(["run"])
        .env_remove("OX_SQLITE_JOURNAL")
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(!stdout.contains(NOTICE), "{stdout}");
    assert_eq!(
        journal_mode_of(&dir.path().join(".oxymake/state.db")),
        "wal"
    );
}
