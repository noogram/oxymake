//! Issue #113: `ox cancel --where KEY=VALUE` selects by the tags of a job.
//!
//! The filter was parsed and never read, so every running and pending job was
//! cancelled whatever was asked for — including jobs with SLURM. These tests
//! drive the real `ox`: a filter that matches one job of two, one that matches
//! nothing, one that is not `KEY=VALUE`, and a row whose tags predate the
//! column that holds them.
#![cfg(unix)]

mod fake_slurm;

use std::fs;
use std::path::Path;
use std::process::{Child, Command as StdCommand, Stdio};
use std::time::{Duration, Instant};

use assert_cmd::Command;
use serde_json::Value;
use tempfile::TempDir;

use fake_slurm::{Fake, stderr, submit, workflow};

/// Every `ox` call is bounded: a defect of the selection must fail a test,
/// not hold it.
const LIMIT: Duration = Duration::from_secs(60);

// --------------------------------------------------------------------------
// A project whose rows are written without running anything
// --------------------------------------------------------------------------

/// A project holding one pending job per `(id, rule, tags)`, as `ox run`
/// records them. Pending rows are cancellable, so the selection is exercised
/// without waiting for a process.
fn project(jobs: &[(&str, &str, &str)]) -> TempDir {
    let dir = TempDir::new().unwrap();
    let oxdir = dir.path().join(".oxymake");
    fs::create_dir_all(&oxdir).unwrap();
    let db = ox_state::db::StateDb::open(&oxdir.join("state.db")).unwrap();
    db.begin_run("run-1", None, jobs.len(), None).unwrap();
    let records: Vec<ox_state::db::JobRecord> = jobs
        .iter()
        .map(|(id, rule, tags)| ox_state::db::JobRecord {
            id: (*id).into(),
            rule_name: (*rule).into(),
            wildcards: "{}".into(),
            tags: (*tags).into(),
            cache_key: None,
            run_id: Some("run-1".into()),
        })
        .collect();
    db.register_jobs(&records).unwrap();
    drop(db);
    dir
}

fn ox(dir: &Path, args: &[&str]) -> std::process::Output {
    Command::cargo_bin("ox")
        .unwrap()
        .args(args)
        .current_dir(dir)
        .timeout(LIMIT)
        .output()
        .unwrap()
}

/// The IDs `ox cancel --json` reports as cancelled, sorted.
fn cancelled(output: &std::process::Output) -> Vec<String> {
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    let mut ids: Vec<String> = value["job_ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|id| id.as_str().unwrap().to_string())
        .collect();
    ids.sort();
    ids
}

fn statuses(dir: &Path) -> Vec<(String, String)> {
    let db = rusqlite::Connection::open(dir.join(".oxymake/state.db")).unwrap();
    let mut stmt = db
        .prepare("SELECT id, status FROM jobs ORDER BY id")
        .unwrap();
    let rows = stmt
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap();
    rows.map(Result::unwrap).collect()
}

const TWO_TAGGED: &[(&str, &str, &str)] = &[
    ("a", "a", r#"{"stage":"align","sample":"S001"}"#),
    ("b", "b", r#"{"stage":"qc","sample":"S002"}"#),
];

// --------------------------------------------------------------------------
// Selection
// --------------------------------------------------------------------------

/// The filter selects: one of the two jobs is cancelled, the other is left
/// pending. Before the fix both were cancelled.
#[test]
fn only_the_jobs_that_carry_the_tag_are_cancelled() {
    let dir = project(TWO_TAGGED);
    let output = ox(dir.path(), &["cancel", "--where", "stage=align", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(cancelled(&output), vec!["a".to_string()]);
    assert_eq!(
        statuses(dir.path()),
        vec![
            ("a".to_string(), "cancelled".to_string()),
            ("b".to_string(), "pending".to_string()),
        ]
    );
}

/// Any key selects, not only the first one a job carries. That a wildcard is
/// recorded as such a key is `a_run_records_the_tags_of_each_job`, in
/// `subscribe_where.rs`.
#[test]
fn any_recorded_key_selects() {
    let dir = project(TWO_TAGGED);
    let output = ox(dir.path(), &["cancel", "--where", "sample=S002", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(cancelled(&output), vec!["b".to_string()]);
}

/// All the filters must match, not any of them: a job carrying one of the two
/// is not selected.
#[test]
fn every_filter_must_match() {
    let dir = project(TWO_TAGGED);
    let neither = ox(
        dir.path(),
        &[
            "cancel",
            "--where",
            "sample=S001",
            "--where",
            "stage=qc",
            "--json",
        ],
    );
    assert!(neither.status.success(), "{}", stderr(&neither));
    assert!(cancelled(&neither).is_empty(), "{:?}", cancelled(&neither));

    let both = ox(
        dir.path(),
        &[
            "cancel",
            "--where",
            "sample=S001",
            "--where",
            "stage=align",
            "--json",
        ],
    );
    assert!(both.status.success(), "{}", stderr(&both));
    assert_eq!(cancelled(&both), vec!["a".to_string()]);
}

/// `--where` narrows `--rule` rather than replacing it: a rule whose job does
/// not carry the tag is not cancelled.
#[test]
fn where_combines_with_rule() {
    let dir = project(TWO_TAGGED);
    let kept = ox(
        dir.path(),
        &["cancel", "--rule", "b", "--where", "stage=align", "--json"],
    );
    assert!(kept.status.success(), "{}", stderr(&kept));
    assert!(cancelled(&kept).is_empty());

    let taken = ox(
        dir.path(),
        &["cancel", "--rule", "b", "--where", "stage=qc", "--json"],
    );
    assert!(taken.status.success(), "{}", stderr(&taken));
    assert_eq!(cancelled(&taken), vec!["b".to_string()]);
}

/// A filter that matches nothing cancels nothing, and says so rather than
/// reporting an empty success that reads like "there was nothing to cancel".
#[test]
fn a_filter_that_matches_nothing_cancels_nothing_and_says_so() {
    let dir = project(TWO_TAGGED);
    let output = ox(dir.path(), &["cancel", "--where", "stage=nosuch"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let said = String::from_utf8_lossy(&output.stdout);
    assert!(
        said.contains("No running or pending job carries stage=nosuch"),
        "{said}"
    );
    assert!(
        statuses(dir.path())
            .iter()
            .all(|(_, status)| status == "pending"),
        "{:?}",
        statuses(dir.path())
    );
}

// --------------------------------------------------------------------------
// A filter the user got wrong stops the command
// --------------------------------------------------------------------------

/// A filter that is not `KEY=VALUE`, or whose key is empty, stops the command
/// before it touches a job. Before the fix it cancelled everything.
#[test]
fn a_malformed_filter_stops_the_command() {
    for wrong in ["stage", "=align", ""] {
        let dir = project(TWO_TAGGED);
        let output = ox(dir.path(), &["cancel", "--where", wrong]);
        assert!(!output.status.success(), "'{wrong}' was accepted");
        assert!(
            stderr(&output).contains("expected KEY=VALUE"),
            "'{wrong}': {}",
            stderr(&output)
        );
        assert!(
            statuses(dir.path())
                .iter()
                .all(|(_, status)| status == "pending"),
            "'{wrong}' cancelled something: {:?}",
            statuses(dir.path())
        );
    }
}

/// Job names and `--all` select jobs of their own, so a tag filter with
/// either is refused rather than silently ignored.
#[test]
fn where_is_refused_with_names_and_with_all() {
    for conflicting in [
        vec!["cancel", "a", "--where", "stage=align"],
        vec!["cancel", "--all", "--where", "stage=align"],
    ] {
        let dir = project(TWO_TAGGED);
        let output = ox(dir.path(), &conflicting);
        assert!(!output.status.success(), "{conflicting:?} was accepted");
        assert!(
            stderr(&output).contains("cannot be used with"),
            "{conflicting:?}: {}",
            stderr(&output)
        );
        assert!(
            statuses(dir.path())
                .iter()
                .all(|(_, status)| status == "pending"),
            "{conflicting:?} cancelled something"
        );
    }
}

// --------------------------------------------------------------------------
// A row written before state.db kept tags
// --------------------------------------------------------------------------

/// A live job registered before the tags column has none recorded. Nothing
/// can say whether it carries the tag asked for, so it is left running and
/// named, instead of being cancelled on a guess.
#[test]
fn a_job_without_recorded_tags_is_not_cancelled_and_is_named() {
    let dir = project(TWO_TAGGED);
    let db = rusqlite::Connection::open(dir.path().join(".oxymake/state.db")).unwrap();
    db.execute("UPDATE jobs SET tags = NULL WHERE id = 'a'", [])
        .unwrap();
    drop(db);

    let output = ox(dir.path(), &["cancel", "--where", "stage=align", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(cancelled(&output).is_empty());
    assert!(
        stderr(&output).contains("a: no tags were recorded for this job"),
        "{}",
        stderr(&output)
    );
    assert_eq!(
        statuses(dir.path()),
        vec![
            ("a".to_string(), "pending".to_string()),
            ("b".to_string(), "pending".to_string()),
        ]
    );
}

// --------------------------------------------------------------------------
// Two runs in flight, locally
// --------------------------------------------------------------------------

/// Wait for `reached`, bounded. A test that waits for ever is a defect of its
/// own.
fn wait_for(reached: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + LIMIT;
    while Instant::now() < deadline {
        if reached() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    false
}

fn running_jobs(dir: &Path) -> Vec<String> {
    let path = dir.join(".oxymake/state.db");
    if !path.exists() {
        return Vec::new();
    }
    let Ok(db) = rusqlite::Connection::open(&path) else {
        return Vec::new();
    };
    let Ok(mut stmt) = db.prepare("SELECT id FROM jobs WHERE status = 'running' ORDER BY id")
    else {
        return Vec::new();
    };
    let Ok(rows) = stmt.query_map([], |row| row.get::<_, String>(0)) else {
        return Vec::new();
    };
    rows.filter_map(Result::ok).collect()
}

fn spawn_run(dir: &Path, target: &str, log: &str) -> Child {
    let file = fs::File::create(dir.join(log)).unwrap();
    StdCommand::new(env!("CARGO_BIN_EXE_ox"))
        .args(["run", target, "--no-cache"])
        .current_dir(dir)
        .stdout(Stdio::from(file.try_clone().unwrap()))
        .stderr(Stdio::from(file))
        .spawn()
        .unwrap()
}

fn ended(child: &mut Child, what: &str) -> std::process::ExitStatus {
    let deadline = Instant::now() + LIMIT;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let _ = child.kill();
    let _ = child.wait();
    panic!("{what} did not end on its own within {LIMIT:?}");
}

/// Two jobs of different rules running at once, one filter: only the job that
/// carries the tag is cancelled, and the other run finishes and leaves its
/// output. Before the fix both were cancelled.
///
/// Each job has its own `ox run`, because cancelling a local job signals the
/// `ox run` that owns it and that process stops every job it has in flight —
/// a limit of the local executor, not of the selection.
#[test]
fn only_the_tagged_run_is_cancelled_while_the_other_finishes() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let go = root.join("go");
    fs::write(
        root.join("Oxymakefile.toml"),
        format!(
            r#"ox_version = "0.1"
[rule.a]
output = ["a.txt"]
tags = {{ stage = "align" }}
shell = "while [ ! -e {go} ]; do sleep 0.05; done; echo a > a.txt"
[rule.b]
output = ["b.txt"]
tags = {{ stage = "qc" }}
shell = "while [ ! -e {go} ]; do sleep 0.05; done; echo b > b.txt"
"#,
            go = go.display()
        ),
    )
    .unwrap();

    let mut first = spawn_run(&root, "a.txt", "a.log");
    let mut second = spawn_run(&root, "b.txt", "b.log");
    let both_running = wait_for(|| running_jobs(&root) == vec!["a".to_string(), "b".to_string()]);
    if !both_running {
        let _ = first.kill();
        let _ = second.kill();
        fs::write(&go, "").unwrap();
        panic!(
            "the two jobs were not both running: {:?}",
            running_jobs(&root)
        );
    }

    let output = ox(&root, &["cancel", "--where", "stage=align", "--json"]);

    // The cancelled run must end before the jobs are released, so that its
    // job cannot reach its output line: what is asserted is the job stopped,
    // not a line it wrote about being stopped.
    let deadline = Instant::now() + LIMIT;
    let mut first_ended = None;
    while Instant::now() < deadline {
        if let Some(status) = first.try_wait().unwrap() {
            first_ended = Some(status);
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    // Whatever happened, the second run is released rather than left waiting.
    fs::write(&go, "").unwrap();
    if first_ended.is_none() {
        let _ = first.kill();
        let _ = first.wait();
        let _ = second.kill();
        let _ = second.wait();
        panic!("the cancelled run did not end within {LIMIT:?}");
    }

    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(cancelled(&output), vec!["a".to_string()]);
    assert!(
        ended(&mut second, "the run of b").success(),
        "{}",
        fs::read_to_string(root.join("b.log")).unwrap_or_default()
    );
    assert_eq!(fs::read_to_string(root.join("b.txt")).unwrap(), "b\n");
    assert!(
        !root.join("a.txt").exists(),
        "the cancelled job still produced its output"
    );
}

/// The tag of a rule is edited while its job runs, and a second `ox run` of
/// the same target waits for that job. The running job still answers to the
/// tag it was started with, and not to the new one.
#[test]
fn a_second_run_does_not_change_the_tags_of_a_running_job() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let go = root.join("go");
    let workflow = |stage: &str| {
        format!(
            r#"ox_version = "0.1"
[rule.a]
output = ["a.txt"]
tags = {{ stage = "{stage}" }}
shell = "while [ ! -e {go} ]; do sleep 0.05; done; echo a > a.txt"
"#,
            go = go.display()
        )
    };
    fs::write(root.join("Oxymakefile.toml"), workflow("align")).unwrap();
    let mut first = spawn_run(&root, "a.txt", "first.log");
    let running = wait_for(|| running_jobs(&root) == vec!["a".to_string()]);

    fs::write(root.join("Oxymakefile.toml"), workflow("qc")).unwrap();
    let mut second = spawn_run(&root, "a.txt", "second.log");
    // The second run has registered the job once its own run is recorded and
    // it says that it waits.
    let waiting = wait_for(|| {
        fs::read_to_string(root.join("second.log"))
            .unwrap_or_default()
            .contains("is being executed by")
    });

    let new_tag = ox(&root, &["cancel", "--where", "stage=qc", "--json"]);
    let old_tag = ox(&root, &["cancel", "--where", "stage=align", "--json"]);

    // Whatever happened, nothing is left waiting.
    fs::write(&go, "").unwrap();
    ended(&mut first, "the first run");
    ended(&mut second, "the second run");
    assert!(running, "the job did not start");
    assert!(
        waiting,
        "the second run did not wait: {}",
        fs::read_to_string(root.join("second.log")).unwrap_or_default()
    );
    assert!(new_tag.status.success(), "{}", stderr(&new_tag));
    assert!(cancelled(&new_tag).is_empty(), "{:?}", cancelled(&new_tag));
    assert!(old_tag.status.success(), "{}", stderr(&old_tag));
    assert_eq!(cancelled(&old_tag), vec!["a".to_string()]);
}

// --------------------------------------------------------------------------
// With SLURM
// --------------------------------------------------------------------------

/// Two jobs submitted to SLURM, one filter: `scancel` is called once, for the
/// job that carries the tag. Before the fix both submissions were cancelled.
#[test]
fn only_the_matching_slurm_job_is_cancelled() {
    let rules = r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
tags = { stage = "align" }
shell = "cat in.txt > a.txt"
[rule.b]
input = ["in.txt"]
output = ["b.txt"]
tags = { stage = "qc" }
shell = "cat in.txt > b.txt"
"#;
    let fake = Fake::new(&workflow(None, rules));
    fake.write("in.txt", "seed");
    let jobs = submit(&fake, &["a.txt", "b.txt"]);
    assert_eq!(jobs.len(), 2, "{jobs:?}");

    let output = fake.output(&["cancel", "--where", "stage=align"]);
    assert!(output.status.success(), "{}", stderr(&output));

    let calls = fake.calls("scancel");
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(calls[0].contains(&jobs["a"].to_string()), "{calls:?}");
    assert!(fake.is_cancelled(jobs["a"]));
    assert!(!fake.is_cancelled(jobs["b"]));
    let statuses = fake.statuses();
    assert_eq!(statuses["a"], "cancelled", "{statuses:?}");
    assert_eq!(statuses["b"], "pending", "{statuses:?}");

    // A native SLURM submission does not run the scheduler, so it emits its
    // own planning: without it a remote run's events carry no tags at all and
    // `ox subscribe --where` could match nothing (#111).
    let mut planned: Vec<(String, String)> = Vec::new();
    for entry in fs::read_dir(fake.at(".oxymake/events")).unwrap() {
        let log = fs::read_to_string(entry.unwrap().path()).unwrap();
        for line in log.lines().filter(|line| !line.trim().is_empty()) {
            let event: Value = serde_json::from_str(line).unwrap();
            if event["event"] == "job_planned" {
                planned.push((
                    event["job_id"].as_str().unwrap().to_string(),
                    event["tags"]["stage"].as_str().unwrap_or("").to_string(),
                ));
            }
        }
    }
    planned.sort();
    assert_eq!(
        planned,
        vec![
            ("a".to_string(), "align".to_string()),
            ("b".to_string(), "qc".to_string()),
        ]
    );
}
