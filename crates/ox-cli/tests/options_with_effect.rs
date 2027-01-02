//! Issue #115: two options were parsed and never read.
//!
//! `ox plan --no-optimize` printed the same plan as `ox plan`, leaving out the
//! jobs whose output was already up to date, and `ox dag --group-by` was
//! accepted — any value — without changing the graph. The first now does what
//! its help says; the second is gone.
#![cfg(unix)]

use std::fs;
use std::path::Path;
use std::time::Duration;

use assert_cmd::Command;
use serde_json::Value;
use tempfile::TempDir;

const LIMIT: Duration = Duration::from_secs(60);

/// A two-job workflow whose outputs can be brought up to date by running it.
fn project() -> TempDir {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        r#"ox_version = "0.1"

[config]
samples = ["A", "B"]

[rule.all]
input = ["out/{sample}.txt"]

[rule.make]
output = ["out/{sample}.txt"]
shell = "mkdir -p out && echo {sample} > out/{sample}.txt"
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

fn planned_jobs(output: &std::process::Output) -> Vec<String> {
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    let mut ids: Vec<String> = value["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|job| job["job_id"].as_str().unwrap().to_string())
        .collect();
    ids.sort();
    ids
}

/// Once the outputs are up to date, `ox plan` leaves every job out and
/// `ox plan --no-optimize` lists them all. Before the fix both printed the
/// empty plan.
#[test]
fn no_optimize_lists_the_jobs_that_are_up_to_date() {
    let dir = project();
    assert!(ox(dir.path(), &["run"]).status.success());

    let optimized = ox(dir.path(), &["plan", "--json"]);
    assert!(optimized.status.success());
    assert!(
        planned_jobs(&optimized).is_empty(),
        "{:?}",
        planned_jobs(&optimized)
    );

    let whole = ox(dir.path(), &["plan", "--no-optimize", "--json"]);
    assert!(whole.status.success());
    assert_eq!(
        planned_jobs(&whole),
        vec!["make-A".to_string(), "make-B".to_string()]
    );

    let text = ox(dir.path(), &["plan", "--no-optimize"]);
    assert!(text.status.success());
    let said = String::from_utf8_lossy(&text.stdout);
    assert!(said.contains("2 jobs"), "{said}");
    assert!(said.contains("make-A"), "{said}");
    // The cache pass still runs, so the listing does not claim the cache was
    // turned off: what it adds is the jobs that pass leaves out.
    assert!(!said.contains("cache disabled"), "{said}");
    assert!(said.contains("up to date"), "{said}");

    // And a script can tell them from the jobs `ox run` would execute.
    fs::remove_file(dir.path().join("out/A.txt")).unwrap();
    let mixed = ox(dir.path(), &["plan", "--no-optimize", "--json"]);
    let value: Value = serde_json::from_slice(&mixed.stdout).unwrap();
    let status = |id: &str| {
        let jobs = value["jobs"].as_array().unwrap();
        let job = jobs.iter().find(|job| job["job_id"] == id).unwrap();
        job["status"].as_str().unwrap().to_string()
    };
    assert_eq!(status("make-A"), "pending");
    assert_eq!(status("make-B"), "cached");
}

/// An option that did nothing is not accepted any more: `ox dag --group-by`
/// is gone, whatever value it is given.
#[test]
fn dag_no_longer_accepts_group_by() {
    let dir = project();
    for value in ["rule", "nosuch"] {
        let output = ox(dir.path(), &["dag", "--group-by", value]);
        assert!(!output.status.success(), "--group-by {value} was accepted");
        let said = String::from_utf8_lossy(&output.stderr);
        assert!(
            said.contains("unexpected argument") || said.contains("--group-by"),
            "{said}"
        );
    }
    assert!(ox(dir.path(), &["dag"]).status.success());
}
