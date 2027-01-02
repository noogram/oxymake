//! Issue #111: `ox subscribe --where KEY=VALUE` selects by the tags of a job.
//!
//! The filter read the tags of `job_queued`, an event no executor emits, so
//! the filtered stream was always empty. `job_planned` now carries the tags
//! of its job, and the subscription keeps every event that names a job whose
//! tags match.
#![cfg(unix)]

use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use assert_cmd::Command;
use serde_json::Value;
use tempfile::TempDir;

const LIMIT: Duration = Duration::from_secs(60);

/// Two stages, the second reading what the first writes, each with a tag of
/// its own and a wildcard.
fn two_stages() -> TempDir {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        r#"ox_version = "0.1"

[config]
samples = ["S001"]

[rule.all]
input = ["qc/{sample}.txt"]

[rule.align]
output = ["aligned/{sample}.txt"]
tags = { stage = "align" }
shell = "mkdir -p aligned && echo {sample} > aligned/{sample}.txt"

[rule.qc]
input = ["aligned/{sample}.txt"]
output = ["qc/{sample}.txt"]
tags = { stage = "qc" }
shell = "mkdir -p qc && cp aligned/{sample}.txt qc/{sample}.txt"
"#,
    )
    .unwrap();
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

fn lines(output: &std::process::Output) -> Vec<Value> {
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("every line of the stream is an event"))
        .collect()
}

/// A replayed subscription under a filter prints the events of the matching
/// job and nothing else, and ends with the run instead of waiting for an
/// event the filter will never let through.
#[test]
fn a_filter_keeps_every_event_of_the_matching_job() {
    let dir = two_stages();
    let run = ox(dir.path(), &["run", "--no-cache"]);
    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );

    let filtered = ox(
        dir.path(),
        &["subscribe", "--replay", "--where", "stage=align"],
    );
    assert!(
        filtered.status.success(),
        "{}",
        String::from_utf8_lossy(&filtered.stderr)
    );
    let events = lines(&filtered);
    assert!(!events.is_empty(), "the filter matched nothing");
    let named: Vec<(&str, &str)> = events
        .iter()
        .map(|event| {
            (
                event["event"].as_str().unwrap(),
                event["job_id"].as_str().unwrap_or(""),
            )
        })
        .collect();
    assert!(
        named.iter().all(|(_, job)| *job == "align-S001"),
        "an event of another job, or about the run, got through: {named:?}"
    );
    let kinds: Vec<&str> = named.iter().map(|(kind, _)| *kind).collect();
    assert_eq!(
        kinds,
        vec!["job_planned", "job_started", "job_completed"],
        "{named:?}"
    );

    // The other stage is reachable the same way, and the two filters do not
    // overlap.
    let other = ox(
        dir.path(),
        &["subscribe", "--replay", "--where", "stage=qc"],
    );
    assert!(other.status.success());
    let jobs: Vec<String> = lines(&other)
        .iter()
        .map(|event| event["job_id"].as_str().unwrap_or("").to_string())
        .collect();
    assert!(
        !jobs.is_empty() && jobs.iter().all(|job| job == "qc-S001"),
        "{jobs:?}"
    );
}

/// A wildcard is an implicit tag, so it selects like any other key: both
/// stages of the sample come through.
#[test]
fn a_wildcard_is_a_key() {
    let dir = two_stages();
    assert!(ox(dir.path(), &["run", "--no-cache"]).status.success());
    let output = ox(
        dir.path(),
        &["subscribe", "--replay", "--where", "sample=S001"],
    );
    assert!(output.status.success());
    let jobs: std::collections::BTreeSet<String> = lines(&output)
        .iter()
        .map(|event| event["job_id"].as_str().unwrap_or("").to_string())
        .collect();
    assert_eq!(
        jobs,
        ["align-S001".to_string(), "qc-S001".to_string()]
            .into_iter()
            .collect()
    );
}

/// `job_planned` carries the tags: that is where the filter reads them, and
/// where a reader of the stream finds them.
#[test]
fn job_planned_carries_the_tags_of_its_job() {
    let dir = two_stages();
    assert!(ox(dir.path(), &["run", "--no-cache"]).status.success());
    let output = ox(
        dir.path(),
        &["subscribe", "--replay", "--event-type", "job_planned"],
    );
    assert!(output.status.success());
    let events = lines(&output);
    assert_eq!(events.len(), 2, "{events:?}");
    let aligned = events
        .iter()
        .find(|event| event["job_id"] == "align-S001")
        .expect("the align job was planned");
    assert_eq!(aligned["tags"]["stage"], "align");
    assert_eq!(aligned["tags"]["sample"], "S001");
}

/// A filter that matches nothing ends with the run rather than waiting for
/// an event that is never coming.
#[test]
fn a_filter_that_matches_nothing_still_ends() {
    let dir = two_stages();
    assert!(ox(dir.path(), &["run", "--no-cache"]).status.success());
    let output = ox(
        dir.path(),
        &["subscribe", "--replay", "--where", "stage=nosuch"],
    );
    assert!(output.status.success());
    assert!(lines(&output).is_empty());
}

/// The events no executor emits are gone: asking for one is refused, with the
/// list of those that exist.
#[test]
fn the_events_nothing_emits_are_refused() {
    let dir = two_stages();
    assert!(ox(dir.path(), &["run", "--no-cache"]).status.success());
    for gone in ["job_queued", "run_failed", "run_summary"] {
        let output = ox(dir.path(), &["subscribe", "--event-type", gone]);
        assert!(!output.status.success(), "{gone} was accepted");
        let said = String::from_utf8_lossy(&output.stderr);
        assert!(said.contains("unknown event type"), "{gone}: {said}");
    }
}

/// A malformed filter stops the command before it opens an event log.
#[test]
fn a_malformed_filter_stops_the_command() {
    let dir = two_stages();
    for wrong in ["stage", "=align"] {
        let output = ox(dir.path(), &["subscribe", "--where", wrong]);
        assert!(!output.status.success(), "'{wrong}' was accepted");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("expected KEY=VALUE"),
            "'{wrong}': {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

/// Without `--replay`, a job planned before the subscription is still
/// recognised: the first pass over the log builds the tag index without
/// printing anything, so an event appended afterwards is matched.
#[test]
fn a_job_planned_before_the_subscription_is_recognised() {
    let dir = TempDir::new().unwrap();
    let events = dir.path().join(".oxymake/events");
    fs::create_dir_all(&events).unwrap();
    let log = events.join("run-1.ndjson");
    let planned = |job: &str, stage: &str| {
        format!(
            r#"{{"event":"job_planned","schema_version":1,"job_id":"{job}","rule":"{job}","wildcards":{{}},"resources":{{}},"dependencies":[],"tags":{{"stage":"{stage}"}}}}
"#
        )
    };
    fs::write(
        &log,
        format!("{}{}", planned("align", "align"), planned("qc", "qc")),
    )
    .unwrap();

    let out = dir.path().join("subscribe.out");
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_ox"))
        .args(["subscribe", "--where", "stage=align"])
        .current_dir(dir.path())
        .stdout(std::process::Stdio::from(fs::File::create(&out).unwrap()))
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();

    // The subscription may still be on its first pass: append the matching
    // event until it comes out, rather than guessing how long that takes.
    let started =
        r#"{"event":"job_started","schema_version":1,"job_id":"align","executor":"local"}"#;
    let deadline = Instant::now() + LIMIT;
    let mut seen = false;
    while Instant::now() < deadline {
        {
            use std::io::Write;
            let mut handle = fs::OpenOptions::new().append(true).open(&log).unwrap();
            writeln!(handle, "{started}").unwrap();
        }
        std::thread::sleep(Duration::from_millis(50));
        if fs::read_to_string(&out)
            .unwrap_or_default()
            .contains("job_started")
        {
            seen = true;
            break;
        }
    }
    // Whatever happened, the subscription is ended rather than left running.
    {
        use std::io::Write;
        let mut handle = fs::OpenOptions::new().append(true).open(&log).unwrap();
        writeln!(
            handle,
            r#"{{"event":"job_started","schema_version":1,"job_id":"qc","executor":"local"}}"#
        )
        .unwrap();
        writeln!(
            handle,
            r#"{{"event":"run_completed","schema_version":1,"total":2,"succeeded":2,"failed":0,"skipped":0,"cancelled":0,"duration_ms":5}}"#
        )
        .unwrap();
    }
    // Bounded: on a build that never leaves the filter, the subscription
    // would not see `run_completed` and would outlive the test.
    let deadline = Instant::now() + LIMIT;
    let mut status = None;
    while Instant::now() < deadline {
        if let Some(ended) = child.try_wait().unwrap() {
            status = Some(ended);
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let ended_on_its_own = status.is_some_and(|ended| ended.success());
    if status.is_none() {
        let _ = child.kill();
        let _ = child.wait();
    }
    assert!(
        seen,
        "the job planned before the subscription was not matched"
    );
    assert!(
        ended_on_its_own,
        "the subscription did not end on run_completed"
    );

    let printed = fs::read_to_string(&out).unwrap();
    let jobs: std::collections::BTreeSet<String> = printed
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            serde_json::from_str::<Value>(line).expect("every line is an event")["job_id"]
                .as_str()
                .unwrap_or("")
                .to_string()
        })
        .collect();
    assert_eq!(jobs, ["align".to_string()].into_iter().collect());
}

/// What `ox run` records for each job is the tags as submitted, wildcards
/// included: that is what `ox cancel --where` then selects on.
#[test]
fn a_run_records_the_tags_of_each_job() {
    let dir = two_stages();
    assert!(ox(dir.path(), &["run", "--no-cache"]).status.success());
    let db = rusqlite::Connection::open(dir.path().join(".oxymake/state.db")).unwrap();
    let tags: String = db
        .query_row("SELECT tags FROM jobs WHERE id = 'align-S001'", [], |row| {
            row.get(0)
        })
        .unwrap();
    let tags: Value = serde_json::from_str(&tags).unwrap();
    assert_eq!(tags["stage"], "align");
    assert_eq!(tags["sample"], "S001");
}

/// A subscription to a run that is over ends and says where its events are,
/// instead of waiting for ever.
#[test]
fn a_subscription_to_a_finished_run_ends() {
    let dir = two_stages();
    assert!(ox(dir.path(), &["run", "--no-cache"]).status.success());
    for args in [
        vec!["subscribe"],
        vec!["subscribe", "--where", "stage=align"],
    ] {
        let output = ox(dir.path(), &args);
        assert!(output.status.success(), "{args:?} did not end");
        assert!(lines(&output).is_empty(), "{args:?}");
        let said = String::from_utf8_lossy(&output.stderr);
        assert!(said.contains("--replay"), "{said}");
    }
}

/// A log of an earlier release has no tags: the filter says it cannot judge
/// it, so an empty stream does not read as "no job matches".
#[test]
fn a_log_without_tags_is_named() {
    let dir = TempDir::new().unwrap();
    let events = dir.path().join(".oxymake/events");
    fs::create_dir_all(&events).unwrap();
    fs::write(
        events.join("run-1.ndjson"),
        concat!(
            r#"{"event":"job_planned","schema_version":1,"job_id":"a","rule":"a","wildcards":{},"resources":{},"dependencies":[]}"#,
            "\n",
            r#"{"event":"run_completed","schema_version":1,"total":1,"succeeded":1,"failed":0,"skipped":0,"cancelled":0,"duration_ms":5}"#,
            "\n",
        ),
    )
    .unwrap();

    let filtered = ox(
        dir.path(),
        &["subscribe", "--replay", "--where", "stage=align"],
    );
    assert!(filtered.status.success());
    assert!(lines(&filtered).is_empty());
    let said = String::from_utf8_lossy(&filtered.stderr);
    assert!(said.contains("recorded no tags"), "{said}");

    let whole = ox(dir.path(), &["subscribe", "--replay"]);
    assert_eq!(lines(&whole).len(), 2);
    assert!(whole.stderr.is_empty());
}
