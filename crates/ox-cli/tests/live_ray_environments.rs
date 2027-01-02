//! A real Ray, one node: the environment a rule declares is entered *on the
//! worker*, a `timeout` stops the command, and `retries` runs it again (#86).
//!
//! No stand-in can prove these: the driver's Python runs under Ray's own
//! worker process, with Ray's signals, Ray's retries and the worker's `PATH`.
//! Ignored by default; the `ray.yml` workflow runs them against a single-node
//! Ray it installs with `uv` at a pinned version. The variables are those of
//! `ox-exec-ray/tests/live_dag_resources.rs`.
use std::path::{Path, PathBuf};

/// The address of the live cluster and a directory every node sees at the
/// same path, which is where the project is written.
fn live() -> (String, PathBuf) {
    let address = std::env::var("OXYMAKE_RAY_LIVE_ADDRESS").expect("set OXYMAKE_RAY_LIVE_ADDRESS");
    let shared = std::env::var("OXYMAKE_RAY_LIVE_DIR")
        .expect("set OXYMAKE_RAY_LIVE_DIR to a directory shared at the same path on every node");
    (address, PathBuf::from(shared))
}

/// A project of its own under the shared directory.
fn project(name: &str, workflow: &str) -> PathBuf {
    let (_, shared) = live();
    let dir = shared.join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("Oxymakefile.toml"), workflow).unwrap();
    dir
}

fn ox_run(dir: &Path, targets: &[&str]) -> std::process::Output {
    let (address, _) = live();
    std::process::Command::new(assert_cmd::cargo::cargo_bin("ox"))
        .current_dir(dir)
        .arg("run")
        .args(targets)
        .args(["--executor", "ray", "--follow", "--ray-address", &address])
        .output()
        .unwrap()
}

/// `uv` builds the environment on the worker and the command sees a package
/// the worker's own Python does not have. Before #86 the `environment` was
/// dropped and the import failed.
#[test]
#[ignore = "needs a live Ray; run by the `ray` workflow"]
fn a_uv_rule_gets_a_package_the_workers_python_lacks() {
    let dir = project(
        "uv-rule",
        r#"ox_version = "0.1"
[rule.imported]
output = ["version.txt"]
environment = { uv = "requirements.txt" }
shell = "python -c 'import cowsay; print(cowsay.__version__)' > {output}"
"#,
    );
    std::fs::write(dir.join("requirements.txt"), "cowsay==6.1\n").unwrap();

    let output = ox_run(&dir, &["version.txt"]);
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        std::fs::read_to_string(dir.join("version.txt"))
            .unwrap()
            .trim(),
        "6.1"
    );
}

/// A command past its limit is stopped, and the run says which limit.
#[test]
#[ignore = "needs a live Ray; run by the `ray` workflow"]
fn a_rule_past_its_timeout_is_stopped_and_says_so() {
    let dir = project(
        "timeout-rule",
        r#"ox_version = "0.1"
[rule.slow]
output = ["slow.txt"]
timeout = "3s"
shell = "sleep 120 && touch {output}"
"#,
    );

    let started = std::time::Instant::now();
    let output = ox_run(&dir, &["slow.txt"]);
    let elapsed = started.elapsed();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(
        stderr.contains("timeout") || stderr.contains("timed out"),
        "the failure does not name the limit:\n{stderr}"
    );
    assert!(!dir.join("slow.txt").exists(), "{stderr}");
    // The command was stopped, not waited out.
    assert!(elapsed < std::time::Duration::from_secs(110), "{elapsed:?}");
    // And the sleep is gone: nothing of it outlives the task.
    let survivors = std::process::Command::new("pgrep")
        .args(["-f", "sleep 120"])
        .output()
        .unwrap();
    assert!(
        survivors.stdout.is_empty(),
        "a stopped job left a process behind: {}",
        String::from_utf8_lossy(&survivors.stdout)
    );
}

/// `retries = 1` gives the rule a second execution, as it does locally (#90).
#[test]
#[ignore = "needs a live Ray; run by the `ray` workflow"]
fn a_rule_that_fails_once_succeeds_on_its_retry() {
    let dir = project(
        "retry-rule",
        r#"ox_version = "0.1"
[rule.flaky]
output = ["done.txt"]
retries = 1
shell = "if [ -e attempted ]; then echo second > {output}; else touch attempted; exit 1; fi"
"#,
    );

    let output = ox_run(&dir, &["done.txt"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert_eq!(
        std::fs::read_to_string(dir.join("done.txt"))
            .unwrap()
            .trim(),
        "second"
    );
}

/// The two rules of #105 with `materialize = "never"`: on a real cluster the
/// declared file is written, the value reaches the second rule through it, and
/// both files exist at the end. Up to 0.11.0 `two` failed with
/// `FileNotFoundError`.
///
/// `PYTHONPATH` names the project because the wrapper is written beside the
/// driver, under `.oxymake/runs/`, so the module next to the Oxymakefile is
/// not on the worker's `sys.path` on its own. Both outputs sit in a directory
/// that does not exist when the run starts: the driver creates the parent
/// directory of every declared output (#118).
#[test]
#[ignore = "needs a live Ray; run by the `ray` workflow"]
fn a_never_output_of_a_call_rule_reaches_the_next_rule() {
    let dir = project(
        "never-call",
        r#"ox_version = "0.1"
[rule.one]
output = [{ path = "made/two/mid.json", materialize = "never" }]
env = { PYTHONPATH = "." }
call = "m:one"
lang = "python"

[rule.two]
input = ["made/two/mid.json"]
output = ["made/two/final.json"]
env = { PYTHONPATH = "." }
call = "m:two"
lang = "python"
"#,
    );
    std::fs::write(
        dir.join("m.py"),
        r#"def one():
    return {'answer': 42}


def two(mid):
    return {'doubled': mid['answer'] * 2}
"#,
    )
    .unwrap();

    let output = ox_run(&dir, &["made/two/final.json"]);
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let read = |name: &str| -> serde_json::Value {
        serde_json::from_str(&std::fs::read_to_string(dir.join(name)).unwrap()).unwrap()
    };
    assert_eq!(read("made/two/mid.json")["answer"], 42);
    assert_eq!(read("made/two/final.json")["doubled"], 84);
}
