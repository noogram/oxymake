//! On Ray, the directory of a declared output is created (#118) and a `call`
//! rule finds a module beside the Oxymakefile (#119).
//!
//! The driver and the wrappers are the ones `ox run --executor ray` writes;
//! they are then run as the Ray job would, against a stand-in for the `ray`
//! module, not on a real cluster.
use std::fs;
use std::process::Command;

use assert_cmd::cargo::cargo_bin;
use serde_json::json;
use tempfile::TempDir;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// `.remote()` runs the task at once; Ray's scheduler is not exercised.
const SYNC_RAY_STUB: &str = r#"
class _Context:
    def get_node_id(self): return 'stub-node'
def get_runtime_context(): return _Context()
def init(): pass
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

/// A `shell` and a `call` rule, each with an output two directories deep, and
/// no `PYTHONPATH`: the module sits beside the workflow.
const WORKFLOW: &str = r#"format_version = "2"
ox_version = ">=0.7.0"

[rule.shelled]
output = ["out/two/deep.txt"]
shell = "echo 1 > {output}"

[rule.called]
output = ["made/two/deep.json"]
call = "m:one"
lang = "python"
"#;

const MODULE: &str = r#"def one():
    return {"answer": 42}
"#;

/// The same module name the project holds, with another answer: the project
/// must win over `PYTHONPATH`, as it does on the local executor.
const DECOY: &str = r#"def one():
    return {"answer": 7}
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ray_run_creates_output_directories_and_imports_the_local_module() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/version"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"ray_version":"2.40.0"})))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/jobs/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"submission_id":"driver"})))
        .mount(&server)
        .await;

    // The stand-in for `ray`, and beside it a module of the project's name:
    // both reach the wrapper through the driver's own `PYTHONPATH`.
    let stub = TempDir::new().unwrap();
    fs::write(stub.path().join("ray.py"), SYNC_RAY_STUB).unwrap();
    fs::write(stub.path().join("m.py"), DECOY).unwrap();

    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("Oxymakefile.toml"), WORKFLOW).unwrap();
    fs::write(dir.path().join("m.py"), MODULE).unwrap();

    let submitted = Command::new(cargo_bin("ox"))
        .current_dir(dir.path())
        .args([
            "run",
            "made/two/deep.json",
            "out/two/deep.txt",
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
        "{}\n{}",
        String::from_utf8_lossy(&submitted.stdout),
        String::from_utf8_lossy(&submitted.stderr)
    );

    // Neither directory exists: the driver is what must create them.
    assert!(!dir.path().join("out/two").exists());
    assert!(!dir.path().join("made/two").exists());

    let runs: Vec<std::path::PathBuf> = fs::read_dir(dir.path().join(".oxymake/runs"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(runs.len(), 1, "{runs:?}");
    let driver = Command::new("python3")
        .arg(runs[0].join("oxymake_dag_driver.py"))
        .current_dir(dir.path())
        .env("PYTHONPATH", stub.path())
        .output()
        .unwrap();
    assert!(
        driver.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&driver.stdout),
        String::from_utf8_lossy(&driver.stderr)
    );

    assert_eq!(
        fs::read_to_string(dir.path().join("out/two/deep.txt")).unwrap(),
        "1\n"
    );
    let value: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(dir.path().join("made/two/deep.json")).unwrap())
            .unwrap();
    assert_eq!(
        value["answer"], 42,
        "the module beside the workflow must win over the one on PYTHONPATH"
    );
}
