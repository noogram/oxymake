//! The generated driver enters the environment each rule declares, and builds
//! one that has to be built once per node, under a lock (#86, #73).
//!
//! Every tool is a stand-in that checks the arguments it was given, exports
//! `OX_STUB_IN`, and then executes the command: a rule really runs, and what
//! it writes says which wrapper it ran under. The driver itself runs under a
//! synchronous stand-in for the `ray` module, as `ray_cache_record.rs` does in
//! `ox-cli`: the recipes execute, Ray's scheduler does not. A real Ray is
//! exercised by the `ray.yml` workflow, which no stand-in can replace.
use std::collections::HashMap;
use std::path::{Path, PathBuf};

use ox_core::job_graph::{JobGraph, make_test_job};
use ox_core::model::{EnvSpec, ExecutionBlock, JobId};
use ox_core::traits::executor::ExecContext;

/// `.remote()` runs the task at once, in this process.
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
            resolved = [get(arg) if isinstance(arg, _Ref) else arg for arg in args]
            return _Ref(value=self.fn(*resolved))
        except Exception as e:
            return _Ref(error=e)
def remote(fn): return _Task(fn)
def get(ref):
    if ref.error is not None:
        raise ref.error
    return ref.value
"#;

/// Each stand-in refuses arguments it does not recognise with exit 9, so a
/// wrapper that changes shape fails this test instead of passing it.
const TOOLS: [(&str, &str); 5] = [
    (
        "conda",
        r#"#!/bin/sh
printf '%s\n' "$*" >> "$STUB_LOG"
if [ "$1" = env ]; then
  [ "$2" = update ] || exit 9
  if [ -e "$STUB_LOG.busy" ]; then echo "two at once" >> "$STUB_LOG"; exit 1; fi
  : > "$STUB_LOG.busy"; sleep 1; rm -f "$STUB_LOG.busy"
  echo "built" >> "$STUB_LOG"
  exit 0
fi
[ "$1" = run ] || exit 9
shift
[ "$1" = --no-capture-output ] || exit 9
shift
case "$1" in -n|-p) shift 2 ;; *) exit 9 ;; esac
OX_STUB_IN=conda; export OX_STUB_IN
exec "$@"
"#,
    ),
    (
        "uv",
        r#"#!/bin/sh
printf '%s\n' "$*" >> "$STUB_LOG"
[ "$1" = run ] || exit 9
shift
while [ "$1" != "--" ]; do [ $# -gt 0 ] || exit 9; shift; done
shift
OX_STUB_IN=uv; export OX_STUB_IN
exec "$@"
"#,
    ),
    (
        "nix",
        r#"#!/bin/sh
printf '%s\n' "$*" >> "$STUB_LOG"
[ "$1" = develop ] || exit 9
shift 2
[ "$1" = -c ] || exit 9
shift
OX_STUB_IN=nix; export OX_STUB_IN
exec "$@"
"#,
    ),
    (
        "apptainer",
        r#"#!/bin/sh
printf '%s\n' "$*" >> "$STUB_LOG"
[ "$1" = exec ] || exit 9
shift
[ "$1" = --bind ] || exit 9
shift 3
OX_STUB_IN=apptainer; export OX_STUB_IN
exec "$@"
"#,
    ),
    (
        "docker",
        r#"#!/bin/sh
printf '%s\n' "$*" >> "$STUB_LOG"
case "$1" in
  info) echo '[name=seccomp,profile=builtin]'; exit 0 ;;
  rm) exit 0 ;;
  run) shift ;;
  *) exit 9 ;;
esac
workdir=
while [ $# -gt 0 ]; do
  case "$1" in
    --workdir) workdir=$2; shift 2 ;;
    --name|--user|--volume) shift 2 ;;
    --env) case "$2" in *=*) export "$2" ;; esac; shift 2 ;;
    --rm|--init|--interactive) shift ;;
    *) break ;;
  esac
done
shift
cd "$workdir" || exit 1
OX_STUB_IN=docker; export OX_STUB_IN
exec "$@"
"#,
    ),
];

/// A directory holding every stand-in, first on the `PATH` the driver gets.
fn tools() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for (name, body) in TOOLS {
        let path = dir.path().join(name);
        std::fs::write(&path, body).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }
    dir
}

fn context(project: &Path, run: &str) -> ExecContext {
    ExecContext {
        global_job_limit: 8,
        run_id: run.into(),
        log_dir: project.join("logs"),
        project_dir: project.to_path_buf(),
        trusted_dirs: vec![],
        input_data: HashMap::new(),
        memory_map: None,
    }
}

/// A rule that writes which wrapper it ran under.
fn job(id: &str, environment: EnvSpec) -> ox_core::model::ConcreteJob {
    let mut job = make_test_job(id, &[], &[]);
    job.execution = ExecutionBlock::Shell {
        command: format!("printf '%s' \"$OX_STUB_IN\" > {id}.txt"),
    };
    job.environment = Some(environment);
    job
}

/// Run the driver the way the Ray job would, with the stand-ins first on
/// `PATH`. Returns its output.
fn run_driver(
    project: &Path,
    driver: &Path,
    stub: &Path,
    tools: &Path,
    log: &Path,
) -> std::process::Output {
    std::process::Command::new("python3")
        .arg(driver)
        .current_dir(project)
        .env("PYTHONPATH", stub)
        .env(
            "PATH",
            format!("{}:/usr/bin:/bin:/usr/sbin:/sbin", tools.display()),
        )
        .env("STUB_LOG", log)
        .output()
        .unwrap()
}

fn write_driver(script: &str, run_dir: &Path) -> PathBuf {
    std::fs::create_dir_all(run_dir).unwrap();
    let path = run_dir.join("driver.py");
    std::fs::write(&path, script).unwrap();
    path
}

fn stub_module() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("ray.py"), SYNC_RAY_STUB).unwrap();
    dir
}

/// Each environment's tool is run with the arguments the wrapper builds, and
/// the rule's command runs *inside* it. Before #86 the driver handed the
/// command to `/bin/sh` and no tool ran at all.
#[test]
fn the_driver_enters_every_environment_on_the_worker() {
    let project = tempfile::tempdir().unwrap();
    let project_dir = std::fs::canonicalize(project.path()).unwrap();
    std::fs::write(project_dir.join("req.txt"), "nothing\n").unwrap();
    let staging = project_dir.join("runs");

    let graph = JobGraph::build(vec![
        job("conda", EnvSpec::Conda { env: "ml".into() }),
        job(
            "uv",
            EnvSpec::Uv {
                project: None,
                requirements: Some("req.txt".into()),
            },
        ),
        job(
            "nix",
            EnvSpec::Nix {
                expr: ".#default".into(),
            },
        ),
        job(
            "apptainer",
            EnvSpec::Apptainer {
                image: "img.sif".into(),
            },
        ),
        job(
            "docker",
            EnvSpec::Docker {
                image: "python:3.12".into(),
            },
        ),
    ])
    .unwrap();
    let ctx = context(&project_dir, "run-1");
    let script =
        ox_exec_ray::driver_script::generate_driver(&graph, &ctx, &staging, &Default::default())
            .unwrap();

    let stub = stub_module();
    let tool_dir = tools();
    let log = project_dir.join("calls");
    let driver = write_driver(&script, &staging);
    let output = run_driver(&project_dir, &driver, stub.path(), tool_dir.path(), &log);
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    for tool in ["conda", "uv", "nix", "apptainer", "docker"] {
        assert_eq!(
            std::fs::read_to_string(project_dir.join(format!("{tool}.txt"))).unwrap(),
            tool,
            "the command of rule {tool} did not run inside its environment"
        );
    }
    let calls = std::fs::read_to_string(&log).unwrap();
    assert!(
        calls.contains("run --no-capture-output -n ml /bin/bash -c"),
        "{calls}"
    );
    assert!(
        calls.contains("run --with-requirements req.txt -- /bin/bash -c"),
        "{calls}"
    );
    let dir = project_dir.display();
    assert!(
        calls.contains(&format!("--volume {dir}:{dir} --workdir {dir}")),
        "{calls}"
    );
    // The runner is read on the worker, not on the submitting host.
    assert!(script.contains("$OX_CONTAINER_RUNNER"), "{script}");
}

/// Two tasks that need one conda file at the same time build it once: several
/// `conda env update` at once on one environment destroy it (#73).
#[test]
fn two_drivers_build_one_conda_file_once() {
    let project = tempfile::tempdir().unwrap();
    let project_dir = std::fs::canonicalize(project.path()).unwrap();
    // The key carries the file's content, so this run's stamp is its own.
    std::fs::write(
        project_dir.join("ml.yaml"),
        format!("name: ml\n# {}\n", project_dir.display()),
    )
    .unwrap();
    let staging = project_dir.join("runs");

    let graph = JobGraph::build(vec![
        job(
            "one",
            EnvSpec::Conda {
                env: "ml.yaml".into(),
            },
        ),
        job(
            "two",
            EnvSpec::Conda {
                env: "ml.yaml".into(),
            },
        ),
    ])
    .unwrap();
    let ctx = context(&project_dir, "run-2");
    let script =
        ox_exec_ray::driver_script::generate_driver(&graph, &ctx, &staging, &Default::default())
            .unwrap();
    let driver = write_driver(&script, &staging);

    let stub = stub_module();
    let tool_dir = tools();
    let log = project_dir.join("calls");
    let mut running = Vec::new();
    for _ in 0..2 {
        running.push(
            std::process::Command::new("python3")
                .arg(&driver)
                .current_dir(&project_dir)
                .env("PYTHONPATH", stub.path())
                .env(
                    "PATH",
                    format!(
                        "{}:/usr/bin:/bin:/usr/sbin:/sbin",
                        tool_dir.path().display()
                    ),
                )
                .env("STUB_LOG", &log)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap(),
        );
    }
    for child in running {
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    let calls = std::fs::read_to_string(&log).unwrap();
    assert!(!calls.contains("two at once"), "{calls}");
    assert_eq!(
        calls.lines().filter(|line| *line == "built").count(),
        1,
        "the environment was built more than once:\n{calls}"
    );
    // And both rules ran inside it.
    for rule in ["one", "two"] {
        assert_eq!(
            std::fs::read_to_string(project_dir.join(format!("{rule}.txt"))).unwrap(),
            "conda"
        );
    }
}

/// A job id is not a container name, and two runs of one rule do not share
/// one.
#[test]
fn a_container_name_is_one_docker_accepts() {
    let project = tempfile::tempdir().unwrap();
    let graph = JobGraph::build(vec![job(
        "rule/sample=1",
        EnvSpec::Docker {
            image: "python:3.12".into(),
        },
    )])
    .unwrap();
    let names: Vec<String> = ["run-a", "run-b"]
        .iter()
        .map(|run| {
            let ctx = context(project.path(), run);
            let script = ox_exec_ray::driver_script::generate_driver(
                &graph,
                &ctx,
                &project.path().join(run),
                &Default::default(),
            )
            .unwrap();
            let start = script.find("--name '").unwrap() + "--name '".len();
            let rest = &script[start..];
            rest[..rest.find('\'').unwrap()].to_string()
        })
        .collect();
    assert_ne!(names[0], names[1]);
    for name in &names {
        assert!(
            name.starts_with("oxymake-")
                && name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "_.-".contains(c)),
            "docker refuses this name: {name}"
        );
    }
    // The id itself is never a name.
    assert!(!names[0].contains('/'));
    let _ = JobId::from("unused");
}
