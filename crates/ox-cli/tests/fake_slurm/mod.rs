//! The imitation of SLURM every SLURM integration test drives `ox` against:
//! six scripts on a private `PATH`, sharing one directory that holds a
//! sub-directory per submitted job. `sbatch` only queues; the test decides
//! when a job runs, by calling the `run` helper that plays the compute node.
//!
//! Shared by `slurm_detached.rs` and `slurm_mixed.rs`. Each of them uses a
//! part of it, so the unused rest is allowed rather than split further.
#![allow(dead_code)]

use std::collections::HashMap;
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command as StdCommand, Stdio};
use std::time::{Duration, Instant};

use assert_cmd::Command;
use serde_json::Value;
use tempfile::TempDir;

/// Every `ox` call is bounded: a defect of the followed loop is a hang.
pub const LIMIT: Duration = Duration::from_secs(60);

/// First SLURM job ID the fake hands out.
pub const FIRST_ID: u32 = 1001;
/// A job held open while a test works must still not hold the test for ever.
pub const NODE_LIMIT: Duration = Duration::from_secs(180);
/// What an `ox` process prints while another one holds the submission lock.
pub const WAITING_TO_SUBMIT: &str = "to finish submitting to SLURM";

pub struct Fake {
    /// Kept for its lifetime; paths go through `root`.
    pub _dir: TempDir,
    /// The project directory as the child process sees it: `getcwd` resolves
    /// the symlinks of a temporary directory.
    pub root: PathBuf,
    pub path: OsString,
}

pub fn write_script(path: &Path, body: &str) {
    fs::write(path, body).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

impl Fake {
    /// A project with the fake SLURM on its own `PATH`.
    pub fn new(workflow: &str) -> Self {
        Self::nested(None, workflow)
    }

    /// The same, in a sub-directory of the temporary root: a test can then
    /// give the project a name with a space in it.
    pub fn in_directory(name: &str, workflow: &str) -> Self {
        Self::nested(Some(name), workflow)
    }

    pub fn nested(name: Option<&str>, workflow: &str) -> Self {
        let dir = TempDir::new().unwrap();
        let root = match name {
            Some(name) => {
                let root = dir.path().join(name);
                fs::create_dir_all(&root).unwrap();
                root
            }
            None => dir.path().to_path_buf(),
        };
        let root = root.canonicalize().unwrap();
        let bin = root.join("bin");
        let control = root.join("slurm");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(control.join("jobs")).unwrap();
        fs::write(control.join("next_id"), FIRST_ID.to_string()).unwrap();
        let control = control.display().to_string();
        for (name, body) in [
            ("sbatch", SBATCH),
            ("sacct", SACCT),
            ("squeue", SQUEUE),
            ("scancel", SCANCEL),
            ("scontrol", SCONTROL),
            ("sinfo", SINFO),
            ("run", RUN_JOB),
        ] {
            let body = format!("#!/bin/bash\nF={}\n{body}", shell_quote(&control));
            let path = if name == "run" {
                root.join("slurm/run")
            } else {
                bin.join(name)
            };
            write_script(&path, &body);
        }
        fs::write(root.join("Oxymakefile.toml"), workflow).unwrap();
        let path = std::env::join_paths(
            std::iter::once(bin).chain(std::env::split_paths(&std::env::var_os("PATH").unwrap())),
        )
        .unwrap();
        Self {
            _dir: dir,
            root,
            path,
        }
    }

    pub fn at(&self, relative: &str) -> PathBuf {
        self.root.join(relative)
    }

    /// Add one more program to the fake's `PATH`, for what a job script runs.
    pub fn stub(&self, name: &str, body: &str) {
        write_script(
            &self.at(&format!("bin/{name}")),
            &format!("#!/bin/bash\n{body}"),
        );
    }

    /// The same, recording every call in the file `calls` reads, so a test
    /// can see what `ox` asked of `uv`, `conda` or `apptainer`.
    pub fn recording_stub(&self, name: &str, body: &str) {
        let calls = shell_quote(&self.at("slurm/calls").display().to_string());
        self.stub(name, &format!("echo \"{name} $*\" >> {calls}\n{body}"));
    }

    /// A `uv` that records its call, and the cache directory it was given,
    /// then runs what follows `--`, as `uv run` does.
    pub fn uv_stub(&self) {
        let calls = shell_quote(&self.at("slurm/calls").display().to_string());
        self.stub(
            "uv",
            &format!(
                "echo \"uv $* [cache=${{UV_CACHE_DIR:-unset}}]\" >> {calls}\n\
                 while [ $# -gt 0 ] && [ \"$1\" != -- ]; do shift; done\n\
                 shift || true\nexec \"$@\"\n"
            ),
        );
    }

    /// A `conda` that records its call, answers `shell.bash hook` and
    /// `env update`, and for `conda run` executes what follows its options.
    /// Like conda 24.5, it takes a `--` there for the command itself.
    pub fn conda_stub(&self) {
        self.recording_stub(
            "conda",
            "case \"$1\" in\n\
             shell.bash) printf 'conda() { :; }\\n'; exit 0 ;;\n\
             env) exit 0 ;;\n\
             run) shift ;;\n\
             esac\n\
             while :; do case \"$1\" in\n\
             -n | -p) shift 2 ;;\n\
             --no-capture-output) shift ;;\n\
             --) echo '--: command not found' >&2; exit 127 ;;\n\
             *) exec \"$@\" ;;\n\
             esac; done\n",
        );
    }

    /// Start `ox` without waiting for it, its output kept in `<name>.log`.
    /// Two `ox` processes have to overlap to show what a lock is for.
    pub fn spawn(&self, args: &[&str], name: &str) -> Child {
        self.spawn_env(args, name, &[])
    }

    /// The same, with further environment variables: a short
    /// `OX_SESSION_LEASE_SECS` makes a killed session read as dead in
    /// seconds instead of a minute and a half.
    pub fn spawn_env(&self, args: &[&str], name: &str, env: &[(&str, &str)]) -> Child {
        self.logged(args, name, env).spawn().unwrap()
    }

    /// The same as `spawn`, in a process group of its own, as a shell starts
    /// a command in a terminal: `ctrl_c` reaches it with all it runs there.
    pub fn spawn_in_terminal(&self, args: &[&str], name: &str) -> Child {
        self.logged(args, name, &[])
            .process_group(0)
            .spawn()
            .unwrap()
    }

    fn logged(&self, args: &[&str], name: &str, env: &[(&str, &str)]) -> StdCommand {
        let log = fs::File::create(self.at(&format!("{name}.log"))).unwrap();
        let mut command = StdCommand::new(env!("CARGO_BIN_EXE_ox"));
        command
            .args(args)
            .current_dir(&self.root)
            .env("PATH", &self.path);
        for (key, value) in env {
            command.env(key, value);
        }
        command
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log));
        command
    }

    /// Run `ox` to its end with further environment variables of its own.
    pub fn output_env(&self, args: &[&str], env: &[(&str, &str)]) -> std::process::Output {
        let mut command = self.ox(args);
        for (key, value) in env {
            command.env(key, value);
        }
        finished(command.output().unwrap())
    }

    /// How many times `ox` has called `sbatch`.
    pub fn sbatch_calls(&self) -> usize {
        self.calls("sbatch").len()
    }

    /// Whether the last `sbatch` called still runs. The script cannot say it
    /// was stopped: `ox` is gone, and it would write to a closed pipe.
    pub fn sbatch_runs(&self) -> bool {
        let pid = fs::read_to_string(self.at("slurm/sbatch_pid")).unwrap();
        StdCommand::new("kill")
            .args(["-0", pid.trim()])
            .stderr(Stdio::null())
            .status()
            .unwrap()
            .success()
    }

    /// Wait until the fake has `count` submissions, then kill `child` with
    /// SIGKILL, as a lost login node does. Fails rather than hangs.
    pub fn kill_after_submission(&self, child: &mut Child, count: usize) {
        assert!(
            self.wait_for(|| self.sbatch_calls() >= count),
            "ox never submitted {count} job(s): {}",
            self.log("un")
        );
        // The number is recorded under the submission lock, which `sbatch`
        // answering does not yet mean is released.
        assert!(
            self.wait_for(|| self.submissions().len() >= count),
            "ox submitted {count} job(s) and recorded none: {}",
            self.log("un")
        );
        child.kill().unwrap();
        child.wait().unwrap();
    }

    /// What a spawned `ox` has printed so far.
    pub fn log(&self, name: &str) -> String {
        fs::read_to_string(self.at(&format!("{name}.log"))).unwrap_or_default()
    }

    /// Wait for `reached`, which a concurrent `ox` brings about. A test that
    /// waits for ever is a defect of its own, so the wait is bounded and the
    /// caller decides what an exhausted bound means.
    pub fn wait_for(&self, reached: impl Fn() -> bool) -> bool {
        let deadline = Instant::now() + LIMIT;
        while Instant::now() < deadline {
            if reached() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        false
    }

    /// The submission SLURM accepted for `job`, as state.db holds it: its
    /// SLURM job ID, the log it writes and the run that owns it.
    pub fn submission_row(&self, job: &str) -> (Option<String>, Option<String>, Option<String>) {
        self.db()
            .query_row(
                "SELECT executor_submission_id, log_path, run_id FROM jobs WHERE id = ?1",
                [job],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap()
    }

    /// An `ox` invocation in the project, with the fake SLURM on its `PATH`.
    pub fn ox(&self, args: &[&str]) -> Command {
        let mut command = Command::cargo_bin("ox").unwrap();
        command
            .args(args)
            .current_dir(&self.root)
            .env("PATH", &self.path)
            .timeout(LIMIT);
        command
    }

    /// Run `ox` and return its standard output; the exit status is the
    /// caller's to assert.
    pub fn output(&self, args: &[&str]) -> std::process::Output {
        finished(self.ox(args).output().unwrap())
    }

    pub fn write(&self, relative: &str, content: &str) {
        let path = self.at(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }

    /// Turn a behaviour of the fake on (`down`, `no_accounting`,
    /// `sacct_fails_once`, `auto_run`, `refuse_cancel`, `forgot_dependency`)
    /// or off.
    pub fn flag(&self, name: &str, on: bool) {
        let path = self.at(&format!("slurm/{name}"));
        if on {
            fs::write(path, "").unwrap();
        } else {
            let _ = fs::remove_file(path);
        }
    }

    /// Accept no more than `jobs` jobs in all, every task of an array
    /// counting as one.
    pub fn submission_limit(&self, jobs: usize) {
        self.write("slurm/limit", &jobs.to_string());
    }

    /// Play the compute node for one job: run its script, record its times,
    /// its exit code and the state its outcome gives it.
    pub fn run_job(&self, slurm_job_id: impl std::fmt::Display) {
        let output = Command::new(self.at("slurm/run"))
            .arg(slurm_job_id.to_string())
            .timeout(NODE_LIMIT)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "the fake could not run job {slurm_job_id}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    /// Play the minute between a job's time limit and the end of its script:
    /// accounting has the final state, the queue says it is still completing.
    pub fn completing_after(&self, slurm_job_id: impl std::fmt::Display, accounting_says: &str) {
        self.write(
            &format!("slurm/jobs/{slurm_job_id}/acct_state"),
            accounting_says,
        );
        self.set_state(slurm_job_id, "COMPLETING");
    }

    /// Tell the fake that the next execution of `slurm_job_id` reaches its
    /// time limit: the notice goes to the batch script a second in.
    pub fn warn_next_execution(&self, slurm_job_id: impl std::fmt::Display) {
        self.write(&format!("slurm/jobs/{slurm_job_id}/warn"), "");
    }

    /// What the job wrote to its log, for an assertion that failed to say
    /// why.
    pub fn job_log(&self, slurm_job_id: impl std::fmt::Display) -> String {
        let path = fs::read_to_string(self.at(&format!("slurm/jobs/{slurm_job_id}/log")))
            .unwrap_or_default();
        fs::read_to_string(path.trim()).unwrap_or_else(|error| format!("<no log: {error}>"))
    }

    /// How many executions of `slurm_job_id` SLURM has counted after the
    /// first, which is what it puts in `SLURM_RESTART_COUNT`.
    pub fn restarts(&self, slurm_job_id: impl std::fmt::Display) -> u32 {
        fs::read_to_string(self.at(&format!("slurm/jobs/{slurm_job_id}/restarts")))
            .map(|text| text.trim().parse().unwrap())
            .unwrap_or(0)
    }

    /// Put a queued job in a state SLURM would report, without running it.
    pub fn set_state(&self, slurm_job_id: impl std::fmt::Display, state: &str) {
        self.write(&format!("slurm/jobs/{slurm_job_id}/state"), state);
        if state == "RUNNING" {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            self.write(
                &format!("slurm/jobs/{slurm_job_id}/start"),
                &now.to_string(),
            );
        }
    }

    /// The directory `ox` gave a job in the staging tree: where its log, its
    /// script and the record it writes live.
    pub fn job_dir(&self, job: &str) -> PathBuf {
        let log: Option<String> = self
            .db()
            .query_row("SELECT log_path FROM jobs WHERE id = ?1", [job], |row| {
                row.get(0)
            })
            .unwrap();
        let log = log.unwrap_or_else(|| panic!("state.db kept no log path for job '{job}'"));
        PathBuf::from(log).parent().unwrap().to_path_buf()
    }

    /// `completed_at`, `succeeded` and `failed` of a run in state.db.
    pub fn run_row(&self, run_id: &str) -> (Option<i64>, Option<i64>, Option<i64>) {
        self.db()
            .query_row(
                "SELECT completed_at, succeeded, failed FROM runs WHERE id = ?1",
                [run_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap()
    }

    /// The run `job` belongs to.
    pub fn run_of(&self, job: &str) -> String {
        self.db()
            .query_row("SELECT run_id FROM jobs WHERE id = ?1", [job], |row| {
                row.get(0)
            })
            .unwrap()
    }

    /// What state.db recorded as the start and the end of `job`.
    pub fn row_times(&self, job: &str) -> (Option<i64>, Option<i64>) {
        self.db()
            .query_row(
                "SELECT started_at, completed_at FROM jobs WHERE id = ?1",
                [job],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap()
    }

    /// What the fake SLURM recorded as the start and the end of a job.
    pub fn job_times(&self, id: impl std::fmt::Display) -> (i64, i64) {
        let read = |name: &str| {
            fs::read_to_string(self.at(&format!("slurm/jobs/{id}/{name}")))
                .unwrap_or_else(|e| panic!("job {id} has no {name}: {e}"))
                .trim()
                .parse()
                .unwrap()
        };
        (read("start"), read("end"))
    }

    /// Every call of `program`, as its arguments were given.
    pub fn calls(&self, program: &str) -> Vec<String> {
        fs::read_to_string(self.at("slurm/calls"))
            .unwrap_or_default()
            .lines()
            .filter(|line| line.split(' ').next() == Some(program))
            .map(str::to_string)
            .collect()
    }

    /// When each call to `command` was made, in seconds since the epoch, in
    /// the same order as `calls`.
    pub fn times(&self, command: &str) -> Vec<i64> {
        fs::read_to_string(self.at(&format!("slurm/{command}_times")))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| line.trim().parse().ok())
            .collect()
    }

    pub fn state(&self, slurm_job_id: impl std::fmt::Display) -> String {
        fs::read_to_string(self.at(&format!("slurm/jobs/{slurm_job_id}/state")))
            .unwrap_or_default()
            .trim()
            .to_string()
    }

    /// The queue forgets a job while accounting still has it, which is what
    /// `MinJobAge` does to a job that ended some minutes ago.
    pub fn left_the_queue(&self, slurm_job_id: impl std::fmt::Display) {
        fs::write(
            self.at(&format!("slurm/jobs/{slurm_job_id}/out_of_queue")),
            "",
        )
        .unwrap();
    }

    /// SLURM forgets a job `MinJobAge` after its end: accounting and the queue
    /// both stop answering for it.
    pub fn forget(&self, slurm_job_id: impl std::fmt::Display) {
        self.write(&format!("slurm/jobs/{slurm_job_id}/forgotten"), "");
    }

    /// Report peak memory for a job, as a step row of accounting does.
    pub fn peak_memory(&self, slurm_job_id: impl std::fmt::Display, max_rss: &str) {
        self.write(&format!("slurm/jobs/{slurm_job_id}/maxrss"), max_rss);
    }

    /// What accounting says a job was allocated (`AllocTRES`) and how much
    /// CPU time its steps used (`TotalCPU`).
    pub fn allocation(
        &self,
        slurm_job_id: impl std::fmt::Display,
        alloc_tres: &str,
        total_cpu: &str,
    ) {
        self.write(&format!("slurm/jobs/{slurm_job_id}/tres"), alloc_tres);
        self.write(&format!("slurm/jobs/{slurm_job_id}/totalcpu"), total_cpu);
    }

    /// Make accounting report that a job held its allocation for `seconds`.
    /// The fake's jobs end in a moment, which would put every hour at zero.
    pub fn held_for(&self, slurm_job_id: impl std::fmt::Display, seconds: i64) {
        let slurm_job_id = slurm_job_id.to_string();
        let (_, end) = self.job_times(&slurm_job_id);
        self.write(
            &format!("slurm/jobs/{slurm_job_id}/start"),
            &(end - seconds).to_string(),
        );
    }

    /// Submission ID state.db holds for each job, by OxyMake job ID, as
    /// SLURM wrote it: `1234`, or `1234_7` for one task of an array.
    pub fn ids(&self) -> HashMap<String, String> {
        self.pairs(
            "SELECT id, executor_submission_id FROM jobs WHERE executor_submission_id IS NOT NULL",
        )
    }

    /// The rows of a two-column query on state.db. None while `ox` has not
    /// created the file, or not yet the tables in it.
    fn pairs(&self, query: &str) -> HashMap<String, String> {
        if !self.at(".oxymake/state.db").exists() {
            return HashMap::new();
        }
        let db = self.db();
        let Ok(mut stmt) = db.prepare(query) else {
            return HashMap::new();
        };
        let rows = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap();
        rows.map(Result::unwrap).collect()
    }

    /// The same for jobs submitted one by one, as a number. Empty before
    /// `ox` has opened `state.db`, so a wait loop may ask at any moment.
    pub fn submissions(&self) -> HashMap<String, u32> {
        self.ids()
            .into_iter()
            .map(|(job, submission)| (job, submission.parse().unwrap()))
            .collect()
    }

    /// Whether SLURM holds the job cancelled. `scancel` records who asked,
    /// so the state reads `CANCELLED by <uid>` once someone did.
    pub fn is_cancelled(&self, slurm_job_id: impl std::fmt::Display) -> bool {
        self.state(slurm_job_id).starts_with("CANCELLED")
    }

    /// How many entries the local cache holds; none before anything is
    /// recorded in it.
    pub fn cache_entries(&self) -> i64 {
        let path = self.at(".oxymake/cache/cache.db");
        if !path.exists() {
            return 0;
        }
        rusqlite::Connection::open(path)
            .and_then(|db| db.query_row("SELECT COUNT(*) FROM cache_entries", [], |row| row.get(0)))
            .unwrap_or(0)
    }

    pub fn db(&self) -> rusqlite::Connection {
        rusqlite::Connection::open(self.at(".oxymake/state.db")).unwrap()
    }

    /// Status of each job row in state.db, by OxyMake job ID.
    pub fn statuses(&self) -> HashMap<String, String> {
        self.pairs("SELECT id, status FROM jobs")
    }
}

/// Send SIGINT to a running `ox`, and to it alone.
pub fn interrupt(child: &Child) {
    let status = StdCommand::new("kill")
        .args(["-INT", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success(), "could not interrupt ox");
}

/// Press Ctrl+C in the terminal of an `ox` started by `spawn_in_terminal`:
/// the whole foreground group receives SIGINT.
pub fn ctrl_c(child: &Child) {
    let status = StdCommand::new("kill")
        .args(["-s", "INT", "--", &format!("-{}", child.id())])
        .status()
        .unwrap();
    assert!(status.success(), "could not interrupt the group of ox");
}

pub fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

/// The newline-delimited events of a `--json` run.
pub fn events(bytes: &[u8]) -> Vec<Value> {
    bytes
        .split(|byte| *byte == b'\n')
        .filter_map(|line| serde_json::from_slice(line).ok())
        .collect()
}

/// Require that `ox` ended on its own: a call the time limit killed carries no
/// exit code, and a hang must fail a test rather than satisfy a `!success`.
pub fn finished(output: std::process::Output) -> std::process::Output {
    assert!(
        output.status.code().is_some(),
        "ox did not end on its own within {LIMIT:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

/// Wait for a spawned `ox` to end on its own. A lock that is never released
/// must fail a test, not hold it for ever.
pub fn ended(child: &mut Child, what: &str) -> std::process::ExitStatus {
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

pub fn stderr(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stderr).to_string()
}

pub fn json(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

// --------------------------------------------------------------------------
// The fake SLURM
// --------------------------------------------------------------------------

/// `sbatch --parsable [--dependency=afterok:…] [--kill-on-invalid-dep=yes] <script>`
pub const SBATCH: &str = r#"
echo $$ > "$F/sbatch_pid"
echo "sbatch $*" >> "$F/calls"
date +%s >> "$F/sbatch_times"
if [ -e "$F/down" ]; then
    echo "sbatch: error: Batch job submission failed: Unable to contact slurm controller" >&2
    exit 1
fi
# Wait until the test releases the submission. Bounded: a killed `ox` must not
# leave this script spinning for ever.
held() {
    waited=0
    while [ ! -e "$F/release" ] && [ "$waited" -lt 2400 ]; do
        sleep 0.05
        waited=$((waited + 1))
    done
}
# Held open before SLURM has the job, so a second `ox` can start while this
# one is between its first sbatch and its last.
if [ -e "$F/hold" ]; then held; fi
# SLURM refuses a job that waits for one it has forgotten: once, here.
if [ -e "$F/forgot_dependency" ]; then
    case "$*" in *--dependency=*)
        rm "$F/forgot_dependency"
        echo "sbatch: error: Batch job submission failed: Job dependency problem" >&2
        exit 1 ;;
    esac
fi
for argument do script="$argument"; done
# `--array=<indexes>[%<cap>]`: one submission, one task per index.
array=$(sed -n 's/^#SBATCH --array=//p' "$script" | head -1)
array=${array#\"}
array=${array%\"}
array=${array%\%*}
# Every task of an array counts as a job against what the site takes at once,
# so an array over the limit is refused whole.
if [ -e "$F/limit" ]; then
    tasks=1
    if [ -n "$array" ]; then
        IFS=',' read -ra COUNT <<< "$array"
        tasks=${#COUNT[@]}
    fi
    if [ $(( $(ls "$F/jobs" | wc -l) + tasks )) -gt "$(cat "$F/limit")" ]; then
        echo "sbatch: error: Batch job submission failed: Job violates accounting/QOS policy" >&2
        exit 1
    fi
fi
out=$(sed -n 's/^#SBATCH --output=//p' "$script" | head -1)
out=${out#\"}
out=${out%\"}
# A mixed run submits several jobs at once: one allocation at a time, or two
# jobs would take the same ID. `set -C` creates the file with O_EXCL; `mkdir`
# is no lock here, that of Ubuntu 26.04 (uutils 0.8) can succeed for two
# callers at once.
while ! (set -C; : > "$F/next_id.lock") 2> /dev/null; do sleep 0.01; done
id=$(cat "$F/next_id")
echo $((id + 1)) > "$F/next_id"
started=
if [ -n "$array" ]; then
    IFS=',' read -ra INDEXES <<< "$array"
    mkdir -p "$F/arrays"
    : > "$F/arrays/$id"
    for n in "${!INDEXES[@]}"; do
        i=${INDEXES[$n]}
        t="$F/jobs/${id}_$i"
        mkdir -p "$t"
        cp "$script" "$t/script"
        printf '%s\n' "$@" > "$t/args"
        echo PENDING > "$t/state"
        echo "$id" > "$t/array"
        echo "$i" > "$t/task"
        # One task carries the array's own number in SLURM_JOB_ID — the last
        # one SLURM starts — and the others have numbers of their own.
        if [ "$n" -eq $((${#INDEXES[@]} - 1)) ]; then
            echo "$id" > "$t/jobid"
        else
            echo "$(cat "$F/next_id")" > "$t/jobid"
            echo $(( $(cat "$F/next_id") + 1 )) > "$F/next_id"
        fi
        o=${out//%A/$id}
        echo "${o//%a/$i}" > "$t/log"
        echo "${id}_$i" >> "$F/arrays/$id"
        started="$started ${id}_$i"
    done
else
    d="$F/jobs/$id"
    mkdir -p "$d"
    cp "$script" "$d/script"
    printf '%s\n' "$@" > "$d/args"
    echo PENDING > "$d/state"
    # The job's log is where its own --output directive says, %j expanded.
    echo "${out//%j/$id}" > "$d/log"
    started="$id"
fi
rm "$F/next_id.lock"
# Held open once SLURM has the job and before its number is known.
if [ -e "$F/hold_answer" ]; then held; fi
echo "$id"
for one in $started; do
    # A job SLURM cancels before it runs; sacct then names the author.
    if [ -e "$F/cancelled" ]; then
        echo "CANCELLED by 1000" > "$F/jobs/$one/state"
        date +%s > "$F/jobs/$one/end"
    elif [ -e "$F/auto_run" ]; then
        "$F/run" "$one" > /dev/null 2>&1
    fi
done
exit 0
"#;

/// `run <job id>`: the compute node. Runs the job's script, records when it
/// started and ended, its exit code and its state, then settles the jobs that
/// depend on it.
pub const RUN_JOB: &str = r#"
d="$F/jobs/$1"
[ -d "$d" ] || { echo "the fake has no job $1" >&2; exit 1; }
[ "$(cat "$d/state")" = PENDING ] || { echo "job $1 is $(cat "$d/state")" >&2; exit 1; }
log=$(cat "$d/log")
mkdir -p "$(dirname "$log")"
date +%s > "$d/start"
echo RUNNING > "$d/state"
# `--open-mode=append` keeps the log of the earlier executions, and so does
# the fake: one log, however many executions.
export SLURM_JOB_ID="$(cat "$d/jobid" 2> /dev/null || echo "$1")"
if [ -e "$d/array" ]; then
    export SLURM_ARRAY_JOB_ID="$(cat "$d/array")"
    export SLURM_ARRAY_TASK_ID="$(cat "$d/task")"
fi
export SLURM_RESTART_COUNT=$(cat "$d/restarts" 2> /dev/null || echo 0)
# The script calls `scontrol` on its own behalf: a compute node has the SLURM
# commands on its PATH, and so must the fake's.
export PATH="$(dirname "$F")/bin:$PATH"
bash "$d/script" >> "$log" 2>&1 &
pid=$!
echo "$pid" > "$d/pid"
# `--signal=B:USR1@<delay>`: the notice before the time limit. A test writes
# `warn` for each execution that is to reach its limit, since the fake has no
# clock of its own.
if [ -e "$d/warn" ] && grep -q -- '--signal=B:USR1@' "$d/script" "$d/args"; then
    rm -f "$d/warn"
    # `scontrol show job` puts the end of the job 30 s away from here on.
    : > "$d/near_end"
    (sleep 1; kill -USR1 "$pid" 2> /dev/null || true) &
fi
wait "$pid"
code=$?
# The job asked for another execution: it has not ended.
if [ -e "$d/requeued" ]; then
    echo "$(cat "$d/start") $(date +%s)" >> "$d/executions"
    rm -f "$d/requeued" "$d/start" "$d/near_end"
    echo PENDING > "$d/state"
    exit 0
fi
echo "$code" > "$d/exit"
date +%s > "$d/end"
if [ "$code" -eq 0 ]; then echo COMPLETED > "$d/state"; else echo FAILED > "$d/state"; fi

# What SLURM does to the dependents of a job that did not complete: with
# --kill-on-invalid-dep=yes it cancels them, without it they wait for ever.
# Under aftercorr the corresponding task is never created at all: sacct lists
# the other tasks of the array and nothing for that one.
[ "$code" -eq 0 ] && exit 0
my_array=$(cat "$d/array" 2> /dev/null || echo)
my_task=$(cat "$d/task" 2> /dev/null || echo)
for other in "$F"/jobs/*; do
    [ -d "$other" ] || continue
    [ "$(cat "$other/state" 2> /dev/null)" = PENDING ] || continue
    dep=$(sed -n 's/^--dependency=//p' "$other/args")
    waits=$(tr ',' '\n' <<< "$dep" | sed -n 's/^afterok://p')
    corr=$(tr ',' '\n' <<< "$dep" | sed -n 's/^aftercorr://p')
    vanish=
    hit=
    case ":$waits:" in *":$1:"*) hit=1 ;; esac
    if [ -n "$my_array" ] && [ "$corr" = "$my_array" ] &&
       [ "$(cat "$other/task" 2> /dev/null)" = "$my_task" ]; then
        hit=1
        vanish=1
    fi
    [ -n "$hit" ] || continue
    grep -q -- '--kill-on-invalid-dep=yes' "$other/args" || continue
    if [ -n "$vanish" ]; then
        rm -rf "$other"
    else
        echo "CANCELLED by 1000" > "$other/state"
        date +%s > "$other/end"
    fi
done
exit 0
"#;

/// `sacct -j <ids> --parsable2 --noheader -o <fields>`, with
/// `SLURM_TIME_FORMAT=%s`: one line per allocation, plus a `.batch` line that
/// carries peak memory.
pub const SACCT: &str = r#"
echo "sacct $*" >> "$F/calls"
date +%s >> "$F/sacct_times"
if [ -e "$F/down" ] || [ -e "$F/no_accounting" ]; then
    echo "sacct: error: Problem talking to the database server" >&2
    exit 1
fi
# One question accounting cannot answer, and the next one it can.
if [ -e "$F/sacct_fails_once" ]; then
    rm -f "$F/sacct_fails_once"
    echo "sacct: error: Problem talking to the database server" >&2
    exit 1
fi
ids=""
duplicates=
expand=
while [ $# -gt 0 ]; do
    case "$1" in
        -j) ids="$2"; shift 2 ;;
        --duplicates) duplicates=1; shift ;;
        --array) expand=1; shift ;;
        *) shift ;;
    esac
done
IFS=',' read -ra IDS <<< "$ids"
# Accounting holds one row per task that started, and one row for the whole
# range of tasks that did not, `36_[0-2]`. A question about a task finds its
# own row alone — the range row has no task identifier to pair with — while a
# question about the array finds both kinds, and `--array` prints the range as
# one row per task.
EXPANDED=()
RANGE=()
for id in "${IDS[@]}"; do
    [ -n "$id" ] || continue
    if [ -f "$F/arrays/$id" ]; then
        waiting=
        while read -r task; do
            t="$F/jobs/$task"
            [ -d "$t" ] && [ ! -e "$t/forgotten" ] || continue
            if [ -e "$t/start" ] || [ -n "$expand" ]; then
                EXPANDED+=("$task")
            else
                waiting="$waiting${waiting:+,}$(cat "$t/task")"
            fi
        done < "$F/arrays/$id"
        [ -n "$waiting" ] && RANGE+=("$id|$waiting")
    elif [ -e "$F/jobs/$id/task" ] && [ ! -e "$F/jobs/$id/start" ]; then
        : # a task that never started has no row of its own
    else
        EXPANDED+=("$id")
    fi
done
for id in "${EXPANDED[@]}"; do
    d="$F/jobs/$id"
    [ -n "$id" ] && [ -d "$d" ] && [ ! -e "$d/forgotten" ] || continue
    # Accounting has the final state of a job from its time limit on, while
    # the queue still shows it completing: `acct_state` is that minute.
    state=$(cat "$d/acct_state" 2> /dev/null || cat "$d/state")
    code=$(cat "$d/exit" 2> /dev/null || echo 0)
    start=$(cat "$d/start" 2> /dev/null || echo Unknown)
    end=$(cat "$d/end" 2> /dev/null || echo Unknown)
    # Epoch seconds only when asked for them, as sacct does.
    if [ "${SLURM_TIME_FORMAT:-}" != "%s" ]; then
        [ "$start" != Unknown ] && start=2026-06-01T09:00:00
        [ "$end" != Unknown ] && end=2026-06-01T09:00:01
    fi
    node="None assigned"
    elapsed="00:00:00"
    if [ -e "$d/start" ]; then
        node=c1
        start_s=$(cat "$d/start")
        last=$(cat "$d/end" 2> /dev/null || date +%s)
        elapsed=$(printf '%02d:%02d:%02d' $(((last - start_s) / 3600)) \
                                          $((((last - start_s) / 60) % 60)) \
                                          $(((last - start_s) % 60))
        )
    fi
    # A site without accounting for allocations leaves both columns empty.
    tres=$(cat "$d/tres" 2> /dev/null || echo "")
    cpu=$(cat "$d/totalcpu" 2> /dev/null || echo "")
    name=$(sed -n 's/^#SBATCH --job-name=//p' "$d/script" 2> /dev/null | head -1)
    # `--duplicates` asks for every execution of the job, which is what a
    # requeued one leaves in accounting: one row each, the earlier ones
    # TIMEOUT. `run` records a line per execution.
    if [ -n "$duplicates" ] && [ -s "$d/executions" ]; then
        while read -r past_start past_end; do
            past=$(printf '%02d:%02d:%02d' $(((past_end - past_start) / 3600)) \
                                           $((((past_end - past_start) / 60) % 60)) \
                                           $(((past_end - past_start) % 60))
            )
            echo "$id|TIMEOUT|0:0||$past|c1|$past_start|$past_end|$cpu|$tres|$name"
        done < "$d/executions"
        # An execution that has not started holds nothing yet.
        [ -e "$d/start" ] || { cpu=00:00:00; tres=; }
    fi
    echo "$id|$state|$code:0||$elapsed|$node|$start|$end|$cpu|$tres|$name"
    if [ -e "$d/maxrss" ]; then
        echo "$id.batch|$state|$code:0|$(cat "$d/maxrss")|$elapsed|$node|$start|$end|$cpu|$tres|batch"
    fi
done
# One row for the tasks of an array that never started, as a range.
for entry in ${RANGE[@]+"${RANGE[@]}"}; do
    array=${entry%%|*}
    indexes=${entry#*|}
    d="$F/jobs/${array}_${indexes%%,*}"
    state=$(cat "$d/acct_state" 2> /dev/null || cat "$d/state")
    name=$(sed -n 's/^#SBATCH --job-name=//p' "$d/script" 2> /dev/null | head -1)
    echo "${array}_[$indexes]|$state|0:0||00:00:00|None assigned|Unknown|Unknown|||$name"
done
exit 0
"#;

/// `squeue -j <ids> -h -t all -o <format>`: the queue, which keeps a job a
/// short while after its end. A single unknown ID is an error, as in SLURM.
pub const SQUEUE: &str = r#"
echo "squeue $*" >> "$F/calls"
if [ -e "$F/down" ]; then
    echo "slurm_load_jobs error: Unable to contact slurm controller (connect failure)" >&2
    exit 1
fi
ids=""
format="%i|%T"
all=false
one_per_task=false
while [ $# -gt 0 ]; do
    case "$1" in
        -j) ids="$2"; shift 2 ;;
        -o) format="$2"; shift 2 ;;
        -t) [ "$2" = all ] && all=true; shift 2 ;;
        -r | --array) one_per_task=true; shift ;;
        *) shift ;;
    esac
done
IFS=',' read -ra IDS <<< "$ids"
EXPANDED=()
for id in "${IDS[@]}"; do
    if [ -n "$id" ] && [ -f "$F/arrays/$id" ]; then
        while read -r task; do EXPANDED+=("$task"); done < "$F/arrays/$id"
    else
        EXPANDED+=("$id")
    fi
done
answered=0
for id in "${EXPANDED[@]}"; do
    d="$F/jobs/$id"
    [ -n "$id" ] && [ -d "$d" ] && [ ! -e "$d/forgotten" ] || continue
    [ -e "$d/out_of_queue" ] && continue
    state=$(cat "$d/state")
    case "$state" in
        PENDING|RUNNING) ;;
        *) [ "$all" = true ] || continue ;;
    esac
    shown=$id
    # Without -r, %i of a task is the range of its array, which is no job id.
    if [ -e "$d/task" ] && [ "$one_per_task" = false ]; then
        shown="$(cat "$d/array")_[$(cat "$d/task")]"
    fi
    line="$format"
    line="${line//%i/$shown}"
    line="${line//%T/$state}"
    line="${line//%N/c1}"
    echo "$line"
    answered=1
done
if [ "$answered" = 0 ] && [ "${#IDS[@]}" -eq 1 ]; then
    echo "slurm_load_jobs error: Invalid job id specified" >&2
    exit 1
fi
exit 0
"#;

pub const SCANCEL: &str = r#"
echo "scancel $*" >> "$F/calls"
if [ -e "$F/down" ]; then
    echo "scancel: error: Kill job error on job id $1: Unable to contact slurm controller" >&2
    exit 1
fi
if [ -e "$F/refuse_cancel" ]; then
    echo "scancel: error: Kill job error on job id $1: Access/permission denied" >&2
    exit 1
fi
for argument in "$@"; do
    case "$argument" in -*) continue ;; esac
    # Named by the array alone, scancel reaches every task of it.
    if [ -f "$F/arrays/$argument" ]; then
        targets=$(cat "$F/arrays/$argument")
    else
        targets=$argument
    fi
    for id in $targets; do
        d="$F/jobs/$id"
        [ -d "$d" ] || continue
        case "$(cat "$d/state")" in
            PENDING|RUNNING) echo "CANCELLED by 1000" > "$d/state"; date +%s > "$d/end" ;;
        esac
    done
done
exit 0
"#;

/// `scontrol requeue <id>`: what a job calls when it has reached its time
/// limit and its rule allows another execution. SLURM puts the job back in
/// the queue, counts the restart, and kills the batch script; `run` then
/// plays the next execution. `scontrol show job <id>` is what the job asks
/// first, to know whether the limit is what is stopping it.
pub const SCONTROL: &str = r#"
echo "scontrol $*" >> "$F/calls"
case "$1 $2" in
    "show config")
        echo "MaxArraySize            = 1001"
        echo "NEXT_JOB_ID             = $(cat "$F/next_id")"
        exit 0
        ;;
    "show job")
        d="$F/jobs/$3"
        [ -d "$d" ] || { echo "scontrol: error: Invalid job id specified" >&2; exit 1; }
        end=$(( $(date +%s) + $([ -e "$d/near_end" ] && echo 30 || echo 3600) ))
        # GNU `date` reads an epoch after `-d @`, BSD `date` after `-r`.
        end=$(date -d "@$end" +%FT%T 2> /dev/null || date -r "$end" +%FT%T)
        echo "JobId=$3 JobName=ox UserId=ox(1000)"
        echo "   JobState=$(cat "$d/state") Reason=None Dependency=(null)"
        echo "   StartTime=Unknown EndTime=$end Deadline=N/A"
        exit 0
        ;;
esac
[ "$1" = requeue ] || { echo "the fake knows only requeue, show config and show job" >&2; exit 1; }
# Named by the array alone, a requeue puts every task of it back in the queue.
if [ -f "$F/arrays/$2" ]; then
    targets=$(cat "$F/arrays/$2")
elif [ -d "$F/jobs/$2" ]; then
    targets=$2
else
    echo "scontrol: error: Invalid job id specified" >&2
    exit 1
fi
if [ -e "$F/refuse_requeue" ]; then
    echo "scontrol: error: Requeue of job $2 failed: Job is no longer pending execution" >&2
    exit 1
fi
for id in $targets; do
    d="$F/jobs/$id"
    [ -d "$d" ] || continue
    echo $(( $(cat "$d/restarts" 2> /dev/null || echo 0) + 1 )) > "$d/restarts"
    : > "$d/requeued"
    kill -KILL "$(cat "$d/pid")" 2> /dev/null || true
done
exit 0
"#;

pub const SINFO: &str = r#"
case "$1" in
    --version) echo "slurm 25.11.8" ;;
    *) echo "c1 1 debug idle" ;;
esac
exit 0
"#;

// --------------------------------------------------------------------------
// Workflows
// --------------------------------------------------------------------------

pub const ONE: &str = r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
shell = "cat in.txt > a.txt"
"#;

pub const CHAIN: &str = r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
shell = "cat in.txt > a.txt"
[rule.b]
input = ["a.txt"]
output = ["b.txt"]
shell = "cat a.txt > b.txt"
"#;

/// Two SLURM jobs with nothing between them, both in flight at once.
pub const TWO: &str = r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
shell = "cat in.txt > a.txt"
[rule.b]
input = ["in.txt"]
output = ["b.txt"]
shell = "cat in.txt > b.txt"
"#;

/// A local rule and two SLURM rules that read what it writes: a mixed run,
/// where both SLURM jobs are in flight at the same time.
pub const MIXED_TWO: &str = r#"[rule.seed]
output = ["seed.txt"]
executor = "local"
shell = "echo seed > seed.txt"
[rule.a]
input = ["seed.txt"]
output = ["a.txt"]
shell = "cat seed.txt > a.txt"
[rule.b]
input = ["seed.txt"]
output = ["b.txt"]
shell = "cat seed.txt > b.txt"
"#;

/// The same with a third SLURM rule.
pub const MIXED_THREE: &str = r#"[rule.seed]
output = ["seed.txt"]
executor = "local"
shell = "echo seed > seed.txt"
[rule.a]
input = ["seed.txt"]
output = ["a.txt"]
shell = "cat seed.txt > a.txt"
[rule.b]
input = ["seed.txt"]
output = ["b.txt"]
shell = "cat seed.txt > b.txt"
[rule.c]
input = ["seed.txt"]
output = ["c.txt"]
shell = "cat seed.txt > c.txt"
"#;

/// A rule whose work needs more than one execution: until its last attempt
/// the command waits for the notice before the time limit, then exits 0
/// without writing its output, which is what `resume` resumes from. Its
/// dependent reads what it finally writes.
pub const RESUMED: &str = r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
resources = { time = "0:02:00" }
resume = { attempts = 3, notice = "30s" }
shell = """
if [ "$OX_ATTEMPT" -ge 3 ]; then cat in.txt > a.txt; else sleep 30 & trap 'kill $! 2> /dev/null; exit 0' USR1; wait; fi
"""
[rule.b]
input = ["a.txt"]
output = ["b.txt"]
shell = "cat a.txt > b.txt"
"#;

/// The same, with two executions allowed and a command that never finishes.
pub const EXHAUSTED: &str = r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
resources = { time = "0:02:00" }
resume = { attempts = 2, notice = "30s" }
shell = """
sleep 30 & trap 'kill $! 2> /dev/null; exit 0' USR1; wait
"""
[rule.b]
input = ["a.txt"]
output = ["b.txt"]
shell = "cat a.txt > b.txt"
"#;

/// A sweep: one instance of the rule per sample.
pub const SWEEP: &str = r#"[rule.sweep]
input = ["in/{sample}.txt"]
output = ["out/{sample}.txt"]
shell = "mkdir -p out && cat {input} > {output}"
"#;

/// The same, where the command fails for a sample whose input says `fail`:
/// `grep -v` writes nothing and exits 1 when it selects no line.
pub const CHECKED_SWEEP: &str = r#"[rule.sweep]
input = ["in/{sample}.txt"]
output = ["out/{sample}.txt"]
shell = "mkdir -p out && grep -v fail {input} > {output}"
"#;

/// One job, then a sweep that reads what it writes.
pub const SEED_THEN_SWEEP: &str = r#"[rule.seed]
output = ["seed.txt"]
shell = "echo seed > seed.txt"
[rule.sweep]
input = ["in/{sample}.txt", "seed.txt"]
output = ["out/{sample}.txt"]
shell = "mkdir -p out && cat in/{sample}.txt seed.txt > {output}"
"#;

/// One job that fails, and a sweep that reads what it should have written:
/// SLURM cancels the whole array before any of its tasks starts.
pub const TRAIN_THEN_SWEEP: &str = r#"[rule.train]
input = ["in/seed.txt"]
output = ["model.txt"]
shell = "grep -v fail in/seed.txt > model.txt"
[rule.sweep]
input = ["in/{sample}.txt", "model.txt"]
output = ["out/{sample}.txt"]
shell = "mkdir -p out && cat in/{sample}.txt model.txt > {output}"
"#;

/// Two sweeps that correspond one for one: each instance of the second reads
/// what the instance of the first with the same wildcard wrote.
pub const TWO_SWEEPS: &str = r#"[rule.first]
input = ["in/{sample}.txt"]
output = ["mid/{sample}.txt"]
shell = "mkdir -p mid && grep -v fail in/{sample}.txt > {output}"
[rule.second]
input = ["mid/{sample}.txt"]
output = ["out/{sample}.txt"]
shell = "mkdir -p out && cat {input} > {output}"
"#;

/// A graph that mixes both shapes: a sweep, a job that reads every instance
/// of it, and a sweep that corresponds to the first one.
pub const MIXED_GRAPH: &str = r#"[rule.first]
input = ["in/{sample}.txt"]
output = ["mid/{sample}.txt"]
shell = "mkdir -p mid && cat {input} > {output}"
[rule.second]
input = ["mid/{sample}.txt"]
output = ["out/{sample}.txt"]
shell = "mkdir -p out && cat {input} > {output}"
[rule.gather]
input = ["mid/a.txt", "mid/b.txt"]
output = ["all.txt"]
shell = "cat mid/a.txt mid/b.txt > all.txt"
"#;

/// A rule whose command waits for a `go` file in the project directory.
pub const WAITING: &str = r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
shell = "while [ ! -e go ]; do sleep 0.05; done; cat in.txt > a.txt"
"#;

/// A workflow, with an optional staging directory for the SLURM executor.
/// Every project asks SLURM every second: the default interval would make
/// each test wait for it.
pub fn workflow(staging: Option<&str>, rules: &str) -> String {
    workflow_with(staging, "poll_interval = 1\n", rules)
}

/// The same, with further `[executor.slurm]` lines of the test's own.
pub fn workflow_with(staging: Option<&str>, slurm: &str, rules: &str) -> String {
    let staging = match staging {
        Some(dir) => format!("staging_dir = \"{dir}\"\n"),
        None => String::new(),
    };
    format!("ox_version = \"0.1\"\n[executor.slurm]\n{staging}{slurm}{rules}")
}

/// A project whose single rule reads `in.txt`, with the fake on its `PATH`.
pub fn one_rule(staging: Option<&str>) -> Fake {
    let fake = Fake::new(&workflow(staging, ONE));
    fake.write("in.txt", "seed");
    fake
}

/// Run `body` while SLURM runs `job`, held at the first line of a [`WAITING`]
/// rule, then let the job finish. The job never holds the test: `go` is
/// written and the node joined whether `body` ran or not.
pub fn while_running<T>(
    fake: &Fake,
    job: &str,
    slurm_job_id: impl std::fmt::Display,
    body: impl FnOnce() -> T,
) -> T {
    let started = fake.job_dir(job).join("started");
    let slurm_job_id = slurm_job_id.to_string();
    std::thread::scope(|scope| {
        let node = scope.spawn(|| fake.run_job(&slurm_job_id));
        let deadline = std::time::Instant::now() + LIMIT;
        let mut running = false;
        while std::time::Instant::now() < deadline {
            if started.exists() {
                running = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let outcome = running.then(body);
        fake.write("go", "");
        node.join().unwrap();
        outcome.expect("the job never recorded its start")
    })
}

/// Submit the workflow and return the SLURM job ID of each job.
pub fn submit(fake: &Fake, args: &[&str]) -> HashMap<String, u32> {
    let mut command = vec!["run"];
    command.extend_from_slice(args);
    command.extend_from_slice(&["--executor", "slurm"]);
    let output = fake.output(&command);
    assert!(output.status.success(), "{}", stderr(&output));
    fake.submissions()
}
