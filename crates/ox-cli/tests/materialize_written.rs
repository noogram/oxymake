//! Every declared output is written, and a `materialize` that asks for
//! something else is named (#105, #106).
//!
//! No executor keeps a declared file off the disk: on the local executor the
//! four values have always given the same result, and on Ray a value other
//! than `always` used to lose the output. The value is still read and still
//! accepted; it is now reported as saving no disk write, once per
//! rule, on stderr and returned by `ox lint --json` in its `warnings`.
use std::fs;
use std::process::Command;

use assert_cmd::cargo::cargo_bin;
use serde_json::json;
use tempfile::TempDir;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// `.remote()` runs the task at once; Ray's scheduler is not exercised.
///
/// `init` and `put` are here because the wrapper of 0.11.0 called them. This
/// module is also run against that binary, to check that the cases below fail
/// on the code of before; the wrapper this branch generates calls neither.
const SYNC_RAY_STUB: &str = r#"
class _Context:
    def get_node_id(self): return 'stub-node'
def get_runtime_context(): return _Context()
def init(): pass
class _Stored:
    def hex(self): return '00'
def put(value): return _Stored()
class _Ref:
    def __init__(self, value=None, error=None): self.value, self.error = value, error
class _Task:
    def __init__(self, fn): self.fn = fn
    def options(self, **_): return self
    def remote(self, *args):
        try:
            return _Ref(value=self.fn(*args))
        except Exception as e:
            return _Ref(error=e)
def remote(fn): return _Task(fn)
def get(ref):
    if ref.error is not None:
        raise ref.error
    return ref.value
"#;

/// The two rules of #105 and #106, with `materialize` on the first output.
///
/// `python_path`, when given, is the rules' `PYTHONPATH`. Since #119 a Ray run
/// does not need it — the wrapper puts the project first on `sys.path` — and
/// the Ray case below keeps it as the case that must go on working: a rule
/// that sets `PYTHONPATH = ".:…"` still reaches both the project and the
/// stand-in for `ray`.
fn workflow(version: &str, value: &str, python_path: Option<&str>) -> String {
    let header = match version {
        "1" => "ox_version = \"0.1\"\n".to_string(),
        other => format!("format_version = \"{other}\"\nox_version = \">=0.7.0\"\n"),
    };
    let env = match python_path {
        Some(path) => format!("env = {{ PYTHONPATH = \"{path}\" }}\n"),
        None => String::new(),
    };
    format!(
        "{header}\n\
         [rule.one]\n\
         output = [{{ path = \"mid.json\", materialize = \"{value}\" }}]\n\
         {env}\
         call = \"m:one\"\n\
         lang = \"python\"\n\
         \n\
         [rule.two]\n\
         input = [\"mid.json\"]\n\
         output = [\"final.json\"]\n\
         {env}\
         call = \"m:two\"\n\
         lang = \"python\"\n"
    )
}

const MODULE: &str = r#"def one():
    return {"answer": 42}


def two(mid):
    return {"doubled": mid["answer"] * 2}
"#;

fn project(version: &str, value: &str, python_path: Option<&str>) -> TempDir {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        workflow(version, value, python_path),
    )
    .unwrap();
    fs::write(dir.path().join("m.py"), MODULE).unwrap();
    dir
}

fn ox(dir: &TempDir, args: &[&str]) -> std::process::Output {
    Command::new(cargo_bin("ox"))
        .current_dir(dir.path())
        .args(args)
        .output()
        .unwrap()
}

/// One line per rule on stderr, naming the rule, the output and the value as
/// written, for each value and under both schemas. `always` gets none.
#[test]
fn a_materialize_that_saves_no_write_is_named_once_per_rule() {
    for version in ["1", "2"] {
        for value in ["auto", "never", "final"] {
            let dir = project(version, value, None);
            let output = ox(&dir, &["lint"]);
            assert!(output.status.success(), "{version} {value}");
            let stderr = String::from_utf8_lossy(&output.stderr);
            let said: Vec<&str> = stderr
                .lines()
                .filter(|line| line.starts_with("warning:") && line.contains("materialize"))
                .collect();
            assert_eq!(said.len(), 1, "{version} {value}: {stderr}");
            assert!(said[0].contains("rule `one`"), "{said:?}");
            assert!(
                said[0].contains(&format!("`materialize = \"{value}\"` on output `mid.json`")),
                "{said:?}"
            );
            assert!(said[0].contains("saves no disk write"), "{said:?}");
            assert!(
                said[0].contains("written to disk on every executor"),
                "{said:?}"
            );
            // The rule that declares no value is not mentioned.
            assert!(!said[0].contains("rule `two`"), "{said:?}");
        }
    }
}

#[test]
fn materialize_always_is_named_nowhere() {
    for version in ["1", "2"] {
        let dir = project(version, "always", None);
        let output = ox(&dir, &["lint"]);
        assert!(output.status.success(), "{version}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!stderr.contains("materialize"), "{version}: {stderr}");
    }
}

/// With `--json` the warning is in the document on stdout, never printed
/// beside it: every line of stdout parses.
#[test]
fn the_warning_reaches_json_and_not_the_human_output() {
    for version in ["1", "2"] {
        let dir = project(version, "never", None);
        let output = ox(&dir, &["lint", "--json"]);
        assert!(output.status.success(), "{version}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let document: serde_json::Value = serde_json::from_str(&stdout)
            .unwrap_or_else(|e| panic!("{version}: stdout does not parse: {e}\n{stdout}"));
        let warnings = document["warnings"].as_array().unwrap();
        let said: Vec<&str> = warnings
            .iter()
            .filter_map(|w| w.as_str())
            .filter(|w| w.contains("materialize"))
            .collect();
        assert_eq!(said.len(), 1, "{version}: {warnings:?}");
        assert!(
            said[0].contains("`materialize = \"never\"` on output `mid.json`"),
            "{said:?}"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!stderr.contains("materialize"), "{version}: {stderr}");
    }
}

/// Both rules run, both files exist with the value carried through the file,
/// and a second run finds both in the cache. Switching the value to `always`
/// keeps them cached: the policy does not enter the cache key (#106).
#[test]
fn a_never_output_is_written_and_both_jobs_stay_cached() {
    let dir = project("1", "never", None);
    let first = ox(&dir, &["run", "final.json"]);
    assert!(
        first.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&first.stdout),
        String::from_utf8_lossy(&first.stderr)
    );
    // `ox run` names the value once, on stderr, before it starts the work.
    let told = String::from_utf8_lossy(&first.stderr);
    assert_eq!(
        told.lines()
            .filter(|line| line.starts_with("warning:") && line.contains("materialize"))
            .count(),
        1,
        "{told}"
    );
    let mid: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(dir.path().join("mid.json")).unwrap()).unwrap();
    assert_eq!(mid["answer"], 42);
    let last: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(dir.path().join("final.json")).unwrap()).unwrap();
    assert_eq!(last["doubled"], 84);

    let second = ox(&dir, &["run", "final.json"]);
    assert!(second.status.success());
    let stdout = String::from_utf8_lossy(&second.stdout);
    assert!(
        stdout.contains("2 of 2 job(s) up-to-date"),
        "second run did not find both jobs in the cache: {stdout}"
    );

    fs::write(
        dir.path().join("Oxymakefile.toml"),
        workflow("1", "always", None),
    )
    .unwrap();
    let third = ox(&dir, &["run", "final.json"]);
    assert!(third.status.success());
    let stdout = String::from_utf8_lossy(&third.stdout);
    assert!(
        stdout.contains("2 of 2 job(s) up-to-date"),
        "changing the value invalidated the cache: {stdout}"
    );
}

/// The whole route of #105 with the real program: `ox run --executor ray`
/// writes the driver and the wrappers under `.oxymake/runs/`, and the driver
/// is then run as the Ray job would, against a stand-in for the `ray` module.
/// For each of the four values both declared files exist and the value arrives
/// in `two`. Up to 0.11.0 `two` failed with `FileNotFoundError` for three of
/// them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ray_run_writes_every_declared_file_for_every_policy() {
    for value in ["always", "auto", "never", "final"] {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/version"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"ray_version":"2.40.0"})))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/jobs/"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"submission_id":"driver"})),
            )
            .mount(&server)
            .await;

        // The project, and the stand-in, both on the rules' own `PYTHONPATH`:
        // the wrapper of 0.11.0 imported `ray`, and without the stand-in this
        // case would fail there instead of where #105 is. Since #119 the
        // project no longer has to be named; it stays here as the rule whose
        // `PYTHONPATH` must keep working.
        let stub = TempDir::new().unwrap();
        fs::write(stub.path().join("ray.py"), SYNC_RAY_STUB).unwrap();
        let dir = project("1", value, Some(&format!(".:{}", stub.path().display())));
        let submitted = Command::new(cargo_bin("ox"))
            .current_dir(dir.path())
            .args([
                "run",
                "final.json",
                "--executor",
                "ray",
                "--ray-allow-pending",
                "--no-cache",
                "--ray-address",
                &server.uri(),
            ])
            .output()
            .unwrap();
        assert!(
            submitted.status.success(),
            "{value}: {}\n{}",
            String::from_utf8_lossy(&submitted.stdout),
            String::from_utf8_lossy(&submitted.stderr)
        );

        // The driver Ray would have run, with `ray` stubbed. The wrapper it
        // wrote lives beside it, under `.oxymake/runs/<run>/`.
        let runs: Vec<std::path::PathBuf> = fs::read_dir(dir.path().join(".oxymake/runs"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(runs.len(), 1, "{value}: {runs:?}");
        let driver = std::process::Command::new("python3")
            .arg(runs[0].join("oxymake_dag_driver.py"))
            .current_dir(dir.path())
            .env("PYTHONPATH", stub.path())
            .output()
            .unwrap();
        assert!(
            driver.status.success(),
            "{value}: {}\n{}",
            String::from_utf8_lossy(&driver.stdout),
            String::from_utf8_lossy(&driver.stderr)
        );

        let read = |name: &str| -> serde_json::Value {
            serde_json::from_str(
                &fs::read_to_string(dir.path().join(name))
                    .unwrap_or_else(|e| panic!("{value}: {name}: {e}")),
            )
            .unwrap()
        };
        assert_eq!(read("mid.json")["answer"], 42, "{value}");
        assert_eq!(read("final.json")["doubled"], 84, "{value}");
    }
}

// -- No output is copied into memory because of `materialize` (#120) --------

/// The two rules of the issue: `auto` on the first output, a shell consumer.
const AUTO_SHELL_WORKFLOW: &str = r#"format_version = "2"
ox_version = ">=0.7.0"

[rule.a]
output = [{ path = "a.txt", materialize = "auto" }]
shell = "echo hello > {output}"

[rule.b]
input = ["a.txt"]
output = ["b.txt"]
shell = "cat {input} > {output}"
"#;

/// `--memory-budget` used to drive `auto` and `final` outputs into a branch
/// meant to be unreachable: nothing had put them in the memory map, so the
/// scheduler read the file synchronously behind a `debug_assert!`, and a
/// development build stopped there (#120).
#[test]
fn a_memory_budget_runs_an_auto_output_without_stopping() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("Oxymakefile.toml"), AUTO_SHELL_WORKFLOW).unwrap();

    let output = ox(&dir, &["run", "b.txt", "--memory-budget", "64M"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "{}\n{stderr}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(!stderr.contains("panicked"), "{stderr}");
    assert_eq!(
        fs::read_to_string(dir.path().join("b.txt")).unwrap(),
        "hello\n"
    );
}

/// `two` reports the files it can see while it runs, so the test can tell
/// which file the wrapper was pointed at.
const LISTING_MODULE: &str = r#"import os


def one():
    return {"answer": 42}


def two(mid):
    return {"doubled": mid["answer"] * 2, "saw": sorted(os.listdir(os.getcwd()))}
"#;

/// A `never` output read by a `call` rule: the consumer reads the declared
/// file. The scheduler used to hand it the bytes it had read back, and the
/// local executor wrote them to a second `.oxymake_mem_*.dat` file that the
/// wrapper read instead — a disk write that saved nothing (#120).
#[test]
fn a_never_output_read_by_a_call_rule_comes_from_its_declared_file() {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        workflow("1", "never", None),
    )
    .unwrap();
    fs::write(dir.path().join("m.py"), LISTING_MODULE).unwrap();

    let output = ox(&dir, &["run", "final.json"]);
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let last: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(dir.path().join("final.json")).unwrap()).unwrap();
    assert_eq!(last["doubled"], 84);

    // What the consumer saw while it ran: its input, and no copy of it.
    let saw: Vec<&str> = last["saw"]
        .as_array()
        .unwrap()
        .iter()
        .map(|name| name.as_str().unwrap())
        .collect();
    assert!(saw.contains(&"mid.json"), "{saw:?}");
    assert!(
        !saw.iter().any(|name| name.starts_with(".oxymake_mem_")),
        "the declared file is the only copy: {saw:?}"
    );
}
