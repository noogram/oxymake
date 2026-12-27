//! A rule that declares a Docker image runs in a container that can read and
//! write the project, and a job that is stopped leaves none behind (#87).
//!
//! The `docker` here is a stand-in: it records the arguments it was given and
//! then executes the command, so a rule really reads its input and writes its
//! output, and it keeps a file per container it started — this test's
//! `docker ps -a`. A real Docker is exercised by the `docker` job of the CI
//! workflow, which no stand-in can replace.
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use ox_core::model::*;
use ox_core::traits::executor::*;
use ox_exec_local::executor::LocalExecutor;
use ox_exec_local::worker_pool::{WorkerError, WorkerPool};
use serial_test::serial;

/// A `docker` that executes what it is told and leaves a trace of it.
///
/// `run` reads the flags the wrapper sets — `--workdir` becomes the working
/// directory, `--env NAME=value` is exported — and runs the rest, which is
/// the shell and the rule's command. It touches `$STUB_RUNNING/<name>` while
/// the container lives and removes it on its own exit, as `--rm` does: a
/// client that is killed therefore leaves the file behind, exactly as a real
/// one leaves the container.
const DOCKER_STUB: &str = r#"#!/bin/sh
printf '%s\n' "$*" >> "$STUB_LOG"
case "$1" in
  info) echo '[name=seccomp,profile=builtin]'; exit 0 ;;
  rm) for name in "$@"; do :; done; rm -f "$STUB_RUNNING/$name"; exit 0 ;;
  run) shift ;;
  *) echo "stub docker: unexpected $1" >&2; exit 125 ;;
esac
workdir=
name=
while [ $# -gt 0 ]; do
  case "$1" in
    --workdir) workdir=$2; shift 2 ;;
    --name) name=$2; shift 2 ;;
    --env) case "$2" in *=*) export "$2" ;; esac; shift 2 ;;
    --volume|--user) shift 2 ;;
    --rm|--init|--interactive) shift ;;
    *) break ;;
  esac
done
shift  # the image
: > "$STUB_RUNNING/$name"
cd "$workdir" || exit 1
if [ -n "${STUB_IGNORE_TERM:-}" ]; then trap '' TERM; fi
"$@"
status=$?
rm -f "$STUB_RUNNING/$name"
exit $status
"#;

/// Put the stand-in first and make a real `docker` unreachable: this test
/// must never speak to a daemon.
struct Stub {
    dir: tempfile::TempDir,
    previous_path: std::ffi::OsString,
    previous_dir: std::path::PathBuf,
}

impl Stub {
    fn new(project: &Path) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let docker = dir.path().join("docker");
        std::fs::write(&docker, DOCKER_STUB).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&docker, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        std::fs::create_dir_all(dir.path().join("running")).unwrap();
        let previous_path = std::env::var_os("PATH").unwrap_or_default();
        let previous_dir = std::env::current_dir().unwrap();
        // SAFETY: the test is #[serial], so no other thread of this binary
        // reads or writes the environment while these are set.
        unsafe {
            std::env::set_var(
                "PATH",
                format!("{}:/usr/bin:/bin:/usr/sbin:/sbin", dir.path().display()),
            );
            std::env::set_var("STUB_LOG", dir.path().join("calls"));
            std::env::set_var("STUB_RUNNING", dir.path().join("running"));
        }
        std::env::set_current_dir(project).unwrap();
        Self {
            dir,
            previous_path,
            previous_dir,
        }
    }

    fn ignore_term(&self) {
        // SAFETY: as above — the test holds the serial lock.
        unsafe { std::env::set_var("STUB_IGNORE_TERM", "1") };
    }

    /// The arguments of every call, one line each.
    fn calls(&self) -> Vec<String> {
        std::fs::read_to_string(self.dir.path().join("calls"))
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect()
    }

    /// The containers the stand-in still has, as `docker ps -a` would list.
    fn containers(&self) -> Vec<String> {
        std::fs::read_dir(self.dir.path().join("running"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect()
    }
}

impl Drop for Stub {
    fn drop(&mut self) {
        let _ = std::env::set_current_dir(&self.previous_dir);
        // SAFETY: as above.
        unsafe {
            std::env::set_var("PATH", &self.previous_path);
            std::env::remove_var("STUB_IGNORE_TERM");
            std::env::remove_var("STUB_LOG");
            std::env::remove_var("STUB_RUNNING");
        }
    }
}

fn docker_job(id: &str, command: &str) -> ConcreteJob {
    ConcreteJob {
        resume: None,
        id: JobId::from(id),
        rule: RuleName("containerised".into()),
        wildcards: BTreeMap::new(),
        tags: BTreeMap::new(),
        inputs: Vec::new(),
        outputs: Vec::new(),
        execution: ExecutionBlock::Shell {
            command: command.to_owned(),
        },
        resources: BTreeMap::new(),
        env: Default::default(),
        environment: Some(EnvSpec::Docker {
            image: "python:3.12".into(),
        }),
        error_strategy: ErrorStrategy::Terminate,
        timeout: None,
        executor: None,
        priority: None,
        benchmark: None,
        params: BTreeMap::new(),
        param_files: Vec::new(),
        log: LogConfig::default(),
        shell_executable: None,
        clean_outputs: Default::default(),
        platform_scope: Default::default(),
        reproducibility: ReproducibilityClass::default(),
    }
}

fn context(project: &Path) -> ExecContext {
    ExecContext {
        global_job_limit: 1,
        run_id: "docker-run".into(),
        log_dir: project.join("logs"),
        project_dir: project.to_path_buf(),
        trusted_dirs: vec![],
        input_data: std::collections::HashMap::new(),
        memory_map: None,
    }
}

/// The container sees the project at its own path, works there, and runs as
/// the calling user: the rule reads its input and its output lands where the
/// run looks for it.
#[tokio::test]
#[serial]
async fn a_rule_in_a_container_reads_its_input_and_writes_its_output() {
    let project = tempfile::tempdir().unwrap();
    let project_dir = std::fs::canonicalize(project.path()).unwrap();
    std::fs::write(project_dir.join("in.txt"), "seed\n").unwrap();
    let stub = Stub::new(&project_dir);

    let job = docker_job(
        "c",
        "cat in.txt > out.txt && printf '%s' \"$HOME\" > home.txt",
    );
    let exec = LocalExecutor::new();
    let ctx = context(&project_dir);
    let workspace = exec.prepare_workspace(&job, &ctx).await.unwrap();
    let result = exec.execute(&job, &workspace, &ctx).await.unwrap();

    assert_eq!(result.exit_code, 0, "{result:?}");
    assert_eq!(
        std::fs::read_to_string(project_dir.join("out.txt")).unwrap(),
        "seed\n"
    );
    // Under a user the image does not know, HOME would be `/`, which nothing
    // can write to; and it is not the project, or every tool would leave its
    // `.cache` and its `.config` there.
    assert_eq!(
        std::fs::read_to_string(project_dir.join("home.txt")).unwrap(),
        "/tmp"
    );

    let calls = stub.calls();
    let run = calls
        .iter()
        .find(|line| line.starts_with("run "))
        .unwrap_or_else(|| panic!("no run among {calls:?}"));
    let dir = project_dir.display();
    assert!(run.contains(&format!("--volume {dir}:{dir}")), "{run}");
    assert!(run.contains(&format!("--workdir {dir}")), "{run}");
    assert!(run.contains("--init"), "{run}");
    assert!(run.contains("--name oxymake-"), "{run}");
    #[cfg(unix)]
    {
        let id = |flag: &str| {
            let out = std::process::Command::new("id").arg(flag).output().unwrap();
            String::from_utf8(out.stdout).unwrap().trim().to_string()
        };
        // Or the outputs belong to root on Linux.
        assert!(
            run.contains(&format!("--user {}:{}", id("-u"), id("-g"))),
            "{run}"
        );
    }
    // Rootless is asked once per process, not once per job: the answer is one
    // cell for the whole process, so another test in this binary may have
    // asked already.
    assert!(
        calls
            .iter()
            .filter(|line| line.starts_with("info "))
            .count()
            <= 1,
        "{calls:?}"
    );
}

/// A job stopped by its `timeout` leaves no container: `--rm` is the client's
/// own doing, and the client was killed.
#[tokio::test]
#[serial]
async fn a_job_stopped_by_its_timeout_leaves_no_container() {
    let project = tempfile::tempdir().unwrap();
    let project_dir = std::fs::canonicalize(project.path()).unwrap();
    let stub = Stub::new(&project_dir);
    stub.ignore_term();

    let mut job = docker_job("slow", "sleep 30");
    job.timeout = Some(Duration::from_millis(300));
    let exec = LocalExecutor::new();
    let ctx = context(&project_dir);
    let workspace = exec.prepare_workspace(&job, &ctx).await.unwrap();
    let error = exec.execute(&job, &workspace, &ctx).await.unwrap_err();

    assert!(error.to_string().contains("timed out"), "{error}");
    assert_eq!(
        stub.containers(),
        Vec::<String>::new(),
        "a stopped job left a container; calls: {:?}",
        stub.calls()
    );
    assert!(
        stub.calls().iter().any(|line| line.starts_with("rm ")),
        "{:?}",
        stub.calls()
    );
}

/// A warm worker the pool has to kill takes its container with it, whether a
/// job outlasts its limit or the worker never says it is ready: the job is
/// then run again cold, and the two would write the same outputs (#93).
#[tokio::test]
#[serial]
async fn a_killed_warm_worker_leaves_no_container() {
    let project = tempfile::tempdir().unwrap();
    let project_dir = std::fs::canonicalize(project.path()).unwrap();
    let stub = Stub::new(&project_dir);
    let pool = WorkerPool::new(project_dir.clone());
    let script = project_dir.join("worker.py");
    // A container that says one line and then nothing more.
    let container = |name: &str, line: &str| -> Vec<String> {
        let dir = project_dir.display();
        format!("docker run --name {name} --workdir {dir} image /bin/sh -c")
            .split(' ')
            .map(String::from)
            .chain([format!("echo '{line}'; sleep 30")])
            .collect()
    };

    let slow = container("slow", r#"{"status":"ready"}"#);
    pool.ensure_warm("slow", &slow, &script, "", Some("slow".into()))
        .await
        .unwrap();
    assert_eq!(stub.containers(), ["slow"]);
    let job = serde_json::json!({"cmd": "exec"});
    let error = pool
        .dispatch("slow", &job, Duration::from_millis(200))
        .await
        .unwrap_err();
    assert!(matches!(error, WorkerError::DispatchTimeout), "{error:?}");
    assert_eq!(stub.containers(), Vec::<String>::new());

    let broken = container("broken", r#"{"status":"broken"}"#);
    let error = pool
        .ensure_warm("broken", &broken, &script, "", Some("broken".into()))
        .await
        .unwrap_err();
    assert!(matches!(error, WorkerError::BadReady(_)), "{error:?}");
    assert_eq!(stub.containers(), Vec::<String>::new());
}

// ---------------------------------------------------------------------------
// A real Docker. Ignored by default; the `docker` job of the CI workflow runs
// it on Linux, where the ownership of an output is what the fix is about.
// ---------------------------------------------------------------------------

/// Pinned by digest: a tag that moves would silently change what this proves.
/// `debian:trixie-slim`, read on Docker Hub on 2026-12-27. It carries `bash`,
/// the default shell of a rule.
const IMAGE: &str = "debian:trixie-slim@sha256:\
                     faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979";

/// Restore the working directory whatever the test does.
struct Cwd(std::path::PathBuf);

impl Cwd {
    fn to(dir: &Path) -> Self {
        let previous = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir).unwrap();
        Self(previous)
    }
}

impl Drop for Cwd {
    fn drop(&mut self) {
        let _ = std::env::set_current_dir(&self.0);
    }
}

fn docker(args: &[&str]) -> std::process::Output {
    std::process::Command::new("docker")
        .args(args)
        .output()
        .expect("this test needs a real docker client on PATH")
}

/// The containers OxyMake has left behind, as `docker ps -a` lists them.
fn oxymake_containers() -> Vec<String> {
    let out = docker(&[
        "ps",
        "-a",
        "--filter",
        "name=oxymake-",
        "--format",
        "{{.Names}}",
    ]);
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(str::to_string)
        .collect()
}

/// A real container reads an input, writes an output the calling user owns,
/// and a job stopped by its `timeout` leaves none behind (#87).
#[tokio::test]
#[serial]
#[ignore = "starts a real container; run by the `docker` job of the CI workflow"]
async fn a_real_container_reads_writes_and_leaves_nothing_behind() {
    // No stand-in here. Without a daemon this fails; it never skips.
    let version = docker(&["version", "--format", "{{.Server.Version}}"]);
    assert!(
        version.status.success(),
        "no Docker daemon: {}",
        String::from_utf8_lossy(&version.stderr)
    );

    let project = tempfile::tempdir().unwrap();
    let project_dir = std::fs::canonicalize(project.path()).unwrap();
    std::fs::write(project_dir.join("in.txt"), "seed\n").unwrap();
    let _cwd = Cwd::to(&project_dir);
    let exec = LocalExecutor::new();
    let ctx = context(&project_dir);

    let mut job = docker_job("c", "cat in.txt > out.txt");
    job.environment = Some(EnvSpec::Docker {
        image: IMAGE.into(),
    });
    let workspace = exec.prepare_workspace(&job, &ctx).await.unwrap();
    let result = exec.execute(&job, &workspace, &ctx).await.unwrap();
    assert_eq!(result.exit_code, 0, "{result:?}");

    let output = project_dir.join("out.txt");
    assert_eq!(std::fs::read_to_string(&output).unwrap(), "seed\n");
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let uid = String::from_utf8(
            std::process::Command::new("id")
                .arg("-u")
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap();
        // Without `--user` the file would belong to root on Linux.
        assert_eq!(
            std::fs::metadata(&output).unwrap().uid().to_string(),
            uid.trim()
        );
    }

    let mut slow = docker_job("slow", "sleep 60");
    slow.environment = Some(EnvSpec::Docker {
        image: IMAGE.into(),
    });
    slow.timeout = Some(Duration::from_secs(2));
    let workspace = exec.prepare_workspace(&slow, &ctx).await.unwrap();
    let error = exec.execute(&slow, &workspace, &ctx).await.unwrap_err();
    assert!(error.to_string().contains("timed out"), "{error}");
    assert_eq!(
        oxymake_containers(),
        Vec::<String>::new(),
        "a job stopped by its timeout left a container running"
    );
}
