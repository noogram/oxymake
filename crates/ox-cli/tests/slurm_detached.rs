//! Issues #67 and #68: a SLURM run outlives the `ox` process that submitted
//! it, and a job it completed is a cache hit for the next one.
//!
//! Every test drives the real `ox` binary against a fake SLURM of its own: five
//! scripts on a private `PATH`, sharing one directory that holds a
//! sub-directory per submitted job. `sbatch` only queues; the test decides when
//! a job runs, by calling the `run` helper that plays the compute node.
#![cfg(unix)]

use std::collections::HashMap;
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command as StdCommand, Stdio};
use std::time::{Duration, Instant};

use assert_cmd::Command;
use serde_json::Value;
use tempfile::TempDir;

/// Every `ox` call is bounded: a defect of the followed loop is a hang.
const LIMIT: Duration = Duration::from_secs(60);

/// First SLURM job ID the fake hands out.
const FIRST_ID: u32 = 1001;
/// A job held open while a test works must still not hold the test for ever.
const NODE_LIMIT: Duration = Duration::from_secs(180);
/// What an `ox` process prints while another one holds the submission lock.
const WAITING_TO_SUBMIT: &str = "to finish submitting to SLURM";

struct Fake {
    /// Kept for its lifetime; paths go through `root`.
    _dir: TempDir,
    /// The project directory as the child process sees it: `getcwd` resolves
    /// the symlinks of a temporary directory.
    root: PathBuf,
    path: OsString,
}

fn write_script(path: &Path, body: &str) {
    fs::write(path, body).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

impl Fake {
    /// A project with the fake SLURM on its own `PATH`.
    fn new(workflow: &str) -> Self {
        Self::nested(None, workflow)
    }

    /// The same, in a sub-directory of the temporary root: a test can then
    /// give the project a name with a space in it.
    fn in_directory(name: &str, workflow: &str) -> Self {
        Self::nested(Some(name), workflow)
    }

    fn nested(name: Option<&str>, workflow: &str) -> Self {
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

    fn at(&self, relative: &str) -> PathBuf {
        self.root.join(relative)
    }

    /// Add one more program to the fake's `PATH`, for what a job script runs.
    fn stub(&self, name: &str, body: &str) {
        write_script(
            &self.at(&format!("bin/{name}")),
            &format!("#!/bin/bash\n{body}"),
        );
    }

    /// The same, recording every call in the file `calls` reads, so a test
    /// can see what `ox` asked of `uv`, `conda` or `apptainer`.
    fn recording_stub(&self, name: &str, body: &str) {
        let calls = shell_quote(&self.at("slurm/calls").display().to_string());
        self.stub(name, &format!("echo \"{name} $*\" >> {calls}\n{body}"));
    }

    /// A `uv` that records its call, and the cache directory it was given,
    /// then runs what follows `--`, as `uv run` does.
    fn uv_stub(&self) {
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
    fn conda_stub(&self) {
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
    fn spawn(&self, args: &[&str], name: &str) -> Child {
        let log = fs::File::create(self.at(&format!("{name}.log"))).unwrap();
        StdCommand::new(env!("CARGO_BIN_EXE_ox"))
            .args(args)
            .current_dir(&self.root)
            .env("PATH", &self.path)
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap()
    }

    /// What a spawned `ox` has printed so far.
    fn log(&self, name: &str) -> String {
        fs::read_to_string(self.at(&format!("{name}.log"))).unwrap_or_default()
    }

    /// Wait for `reached`, which a concurrent `ox` brings about. A test that
    /// waits for ever is a defect of its own, so the wait is bounded and the
    /// caller decides what an exhausted bound means.
    fn wait_for(&self, reached: impl Fn() -> bool) -> bool {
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
    fn submission_row(&self, job: &str) -> (Option<String>, Option<String>, Option<String>) {
        self.db()
            .query_row(
                "SELECT executor_submission_id, log_path, run_id FROM jobs WHERE id = ?1",
                [job],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap()
    }

    /// An `ox` invocation in the project, with the fake SLURM on its `PATH`.
    fn ox(&self, args: &[&str]) -> Command {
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
    fn output(&self, args: &[&str]) -> std::process::Output {
        finished(self.ox(args).output().unwrap())
    }

    fn write(&self, relative: &str, content: &str) {
        let path = self.at(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }

    /// Turn a behaviour of the fake on (`down`, `no_accounting`,
    /// `sacct_fails_once`, `auto_run`, `refuse_cancel`) or off.
    fn flag(&self, name: &str, on: bool) {
        let path = self.at(&format!("slurm/{name}"));
        if on {
            fs::write(path, "").unwrap();
        } else {
            let _ = fs::remove_file(path);
        }
    }

    /// Accept no more than `jobs` jobs in all, every task of an array
    /// counting as one.
    fn submission_limit(&self, jobs: usize) {
        self.write("slurm/limit", &jobs.to_string());
    }

    /// Play the compute node for one job: run its script, record its times,
    /// its exit code and the state its outcome gives it.
    fn run_job(&self, slurm_job_id: impl std::fmt::Display) {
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
    fn completing_after(&self, slurm_job_id: impl std::fmt::Display, accounting_says: &str) {
        self.write(
            &format!("slurm/jobs/{slurm_job_id}/acct_state"),
            accounting_says,
        );
        self.set_state(slurm_job_id, "COMPLETING");
    }

    /// Tell the fake that the next execution of `slurm_job_id` reaches its
    /// time limit: the notice goes to the batch script a second in.
    fn warn_next_execution(&self, slurm_job_id: impl std::fmt::Display) {
        self.write(&format!("slurm/jobs/{slurm_job_id}/warn"), "");
    }

    /// What the job wrote to its log, for an assertion that failed to say
    /// why.
    fn job_log(&self, slurm_job_id: impl std::fmt::Display) -> String {
        let path = fs::read_to_string(self.at(&format!("slurm/jobs/{slurm_job_id}/log")))
            .unwrap_or_default();
        fs::read_to_string(path.trim()).unwrap_or_else(|error| format!("<no log: {error}>"))
    }

    /// How many executions of `slurm_job_id` SLURM has counted after the
    /// first, which is what it puts in `SLURM_RESTART_COUNT`.
    fn restarts(&self, slurm_job_id: impl std::fmt::Display) -> u32 {
        fs::read_to_string(self.at(&format!("slurm/jobs/{slurm_job_id}/restarts")))
            .map(|text| text.trim().parse().unwrap())
            .unwrap_or(0)
    }

    /// Put a queued job in a state SLURM would report, without running it.
    fn set_state(&self, slurm_job_id: impl std::fmt::Display, state: &str) {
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
    fn job_dir(&self, job: &str) -> PathBuf {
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
    fn run_row(&self, run_id: &str) -> (Option<i64>, Option<i64>, Option<i64>) {
        self.db()
            .query_row(
                "SELECT completed_at, succeeded, failed FROM runs WHERE id = ?1",
                [run_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap()
    }

    /// The run `job` belongs to.
    fn run_of(&self, job: &str) -> String {
        self.db()
            .query_row("SELECT run_id FROM jobs WHERE id = ?1", [job], |row| {
                row.get(0)
            })
            .unwrap()
    }

    /// What state.db recorded as the start and the end of `job`.
    fn row_times(&self, job: &str) -> (Option<i64>, Option<i64>) {
        self.db()
            .query_row(
                "SELECT started_at, completed_at FROM jobs WHERE id = ?1",
                [job],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap()
    }

    /// What the fake SLURM recorded as the start and the end of a job.
    fn job_times(&self, id: impl std::fmt::Display) -> (i64, i64) {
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
    fn calls(&self, program: &str) -> Vec<String> {
        fs::read_to_string(self.at("slurm/calls"))
            .unwrap_or_default()
            .lines()
            .filter(|line| line.split(' ').next() == Some(program))
            .map(str::to_string)
            .collect()
    }

    /// When each call to `command` was made, in seconds since the epoch, in
    /// the same order as `calls`.
    fn times(&self, command: &str) -> Vec<i64> {
        fs::read_to_string(self.at(&format!("slurm/{command}_times")))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| line.trim().parse().ok())
            .collect()
    }

    fn state(&self, slurm_job_id: impl std::fmt::Display) -> String {
        fs::read_to_string(self.at(&format!("slurm/jobs/{slurm_job_id}/state")))
            .unwrap_or_default()
            .trim()
            .to_string()
    }

    /// The queue forgets a job while accounting still has it, which is what
    /// `MinJobAge` does to a job that ended some minutes ago.
    fn left_the_queue(&self, slurm_job_id: impl std::fmt::Display) {
        fs::write(
            self.at(&format!("slurm/jobs/{slurm_job_id}/out_of_queue")),
            "",
        )
        .unwrap();
    }

    /// SLURM forgets a job `MinJobAge` after its end: accounting and the queue
    /// both stop answering for it.
    fn forget(&self, slurm_job_id: impl std::fmt::Display) {
        self.write(&format!("slurm/jobs/{slurm_job_id}/forgotten"), "");
    }

    /// Report peak memory for a job, as a step row of accounting does.
    fn peak_memory(&self, slurm_job_id: impl std::fmt::Display, max_rss: &str) {
        self.write(&format!("slurm/jobs/{slurm_job_id}/maxrss"), max_rss);
    }

    /// What accounting says a job was allocated (`AllocTRES`) and how much
    /// CPU time its steps used (`TotalCPU`).
    fn allocation(&self, slurm_job_id: impl std::fmt::Display, alloc_tres: &str, total_cpu: &str) {
        self.write(&format!("slurm/jobs/{slurm_job_id}/tres"), alloc_tres);
        self.write(&format!("slurm/jobs/{slurm_job_id}/totalcpu"), total_cpu);
    }

    /// Make accounting report that a job held its allocation for `seconds`.
    /// The fake's jobs end in a moment, which would put every hour at zero.
    fn held_for(&self, slurm_job_id: impl std::fmt::Display, seconds: i64) {
        let slurm_job_id = slurm_job_id.to_string();
        let (_, end) = self.job_times(&slurm_job_id);
        self.write(
            &format!("slurm/jobs/{slurm_job_id}/start"),
            &(end - seconds).to_string(),
        );
    }

    /// Submission ID state.db holds for each job, by OxyMake job ID, as
    /// SLURM wrote it: `1234`, or `1234_7` for one task of an array.
    fn ids(&self) -> HashMap<String, String> {
        let db = self.db();
        let mut stmt = db
            .prepare("SELECT id, executor_submission_id FROM jobs WHERE executor_submission_id IS NOT NULL")
            .unwrap();
        let rows = stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .unwrap();
        rows.map(Result::unwrap).collect()
    }

    /// The same for jobs submitted one by one, as a number.
    fn submissions(&self) -> HashMap<String, u32> {
        let db = self.db();
        let mut stmt = db
            .prepare("SELECT id, executor_submission_id FROM jobs WHERE executor_submission_id IS NOT NULL")
            .unwrap();
        let rows = stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .unwrap();
        rows.map(|row| {
            let (job, submission) = row.unwrap();
            (job, submission.parse().unwrap())
        })
        .collect()
    }

    /// How many entries the local cache holds; none before anything is
    /// recorded in it.
    fn cache_entries(&self) -> i64 {
        let path = self.at(".oxymake/cache/cache.db");
        if !path.exists() {
            return 0;
        }
        rusqlite::Connection::open(path)
            .and_then(|db| db.query_row("SELECT COUNT(*) FROM cache_entries", [], |row| row.get(0)))
            .unwrap_or(0)
    }

    fn db(&self) -> rusqlite::Connection {
        rusqlite::Connection::open(self.at(".oxymake/state.db")).unwrap()
    }

    /// Status of each job row in state.db, by OxyMake job ID.
    fn statuses(&self) -> HashMap<String, String> {
        let db = self.db();
        let mut stmt = db.prepare("SELECT id, status FROM jobs").unwrap();
        let rows = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap();
        rows.map(Result::unwrap).collect()
    }
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

/// The newline-delimited events of a `--json` run.
fn events(bytes: &[u8]) -> Vec<Value> {
    bytes
        .split(|byte| *byte == b'\n')
        .filter_map(|line| serde_json::from_slice(line).ok())
        .collect()
}

/// Require that `ox` ended on its own: a call the time limit killed carries no
/// exit code, and a hang must fail a test rather than satisfy a `!success`.
fn finished(output: std::process::Output) -> std::process::Output {
    assert!(
        output.status.code().is_some(),
        "ox did not end on its own within {LIMIT:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

/// Wait for a spawned `ox` to end on its own. A lock that is never released
/// must fail a test, not hold it for ever.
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

fn stderr(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stderr).to_string()
}

fn json(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

// --------------------------------------------------------------------------
// The fake SLURM
// --------------------------------------------------------------------------

/// `sbatch --parsable [--dependency=afterok:…] [--kill-on-invalid-dep=yes] <script>`
const SBATCH: &str = r#"
echo "sbatch $*" >> "$F/calls"
date +%s >> "$F/sbatch_times"
if [ -e "$F/down" ]; then
    echo "sbatch: error: Batch job submission failed: Unable to contact slurm controller" >&2
    exit 1
fi
# Hold the submission open until the test releases it, so a second `ox` can
# start while this one is between its first sbatch and its last. Bounded: a
# killed `ox` must not leave this script spinning for ever.
if [ -e "$F/hold" ]; then
    waited=0
    while [ ! -e "$F/release" ] && [ "$waited" -lt 2400 ]; do
        sleep 0.05
        waited=$((waited + 1))
    done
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
const RUN_JOB: &str = r#"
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
    # The fake has no clock, so the notice is the limit: `scontrol show job`
    # answers `Reason=TimeLimit` from here until the job is requeued or ends.
    : > "$d/at_limit"
    (sleep 1; kill -USR1 "$pid" 2> /dev/null || true) &
fi
wait "$pid"
code=$?
# The job asked for another execution: it has not ended.
if [ -e "$d/requeued" ]; then
    echo "$(cat "$d/start") $(date +%s)" >> "$d/executions"
    rm -f "$d/requeued" "$d/start" "$d/at_limit"
    echo PENDING > "$d/state"
    exit 0
fi
echo "$code" > "$d/exit"
rm -f "$d/at_limit"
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
const SACCT: &str = r#"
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
const SQUEUE: &str = r#"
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

const SCANCEL: &str = r#"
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
const SCONTROL: &str = r#"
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
        echo "JobId=$3 JobName=ox UserId=ox(1000)"
        if [ -e "$d/at_limit" ]; then
            echo "   JobState=RUNNING Reason=TimeLimit Dependency=(null)"
        else
            echo "   JobState=$(cat "$d/state" 2> /dev/null || echo RUNNING) Reason=None Dependency=(null)"
        fi
        echo "   StartTime=Unknown EndTime=Unknown Deadline=N/A"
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

const SINFO: &str = r#"
case "$1" in
    --version) echo "slurm 25.11.8" ;;
    *) echo "c1 1 debug idle" ;;
esac
exit 0
"#;

// --------------------------------------------------------------------------
// Workflows
// --------------------------------------------------------------------------

const ONE: &str = r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
shell = "cat in.txt > a.txt"
"#;

const CHAIN: &str = r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
shell = "cat in.txt > a.txt"
[rule.b]
input = ["a.txt"]
output = ["b.txt"]
shell = "cat a.txt > b.txt"
"#;

/// Two SLURM jobs with nothing between them, both in flight at once.
const TWO: &str = r#"[rule.a]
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
const MIXED_TWO: &str = r#"[rule.seed]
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
const MIXED_THREE: &str = r#"[rule.seed]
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
const RESUMED: &str = r#"[rule.a]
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
const EXHAUSTED: &str = r#"[rule.a]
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
const SWEEP: &str = r#"[rule.sweep]
input = ["in/{sample}.txt"]
output = ["out/{sample}.txt"]
shell = "mkdir -p out && cat {input} > {output}"
"#;

/// The same, where the command fails for a sample whose input says `fail`:
/// `grep -v` writes nothing and exits 1 when it selects no line.
const CHECKED_SWEEP: &str = r#"[rule.sweep]
input = ["in/{sample}.txt"]
output = ["out/{sample}.txt"]
shell = "mkdir -p out && grep -v fail {input} > {output}"
"#;

/// One job, then a sweep that reads what it writes.
const SEED_THEN_SWEEP: &str = r#"[rule.seed]
output = ["seed.txt"]
shell = "echo seed > seed.txt"
[rule.sweep]
input = ["in/{sample}.txt", "seed.txt"]
output = ["out/{sample}.txt"]
shell = "mkdir -p out && cat in/{sample}.txt seed.txt > {output}"
"#;

/// One job that fails, and a sweep that reads what it should have written:
/// SLURM cancels the whole array before any of its tasks starts.
const TRAIN_THEN_SWEEP: &str = r#"[rule.train]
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
const TWO_SWEEPS: &str = r#"[rule.first]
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
const MIXED_GRAPH: &str = r#"[rule.first]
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
const WAITING: &str = r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
shell = "while [ ! -e go ]; do sleep 0.05; done; cat in.txt > a.txt"
"#;

/// A workflow, with an optional staging directory for the SLURM executor.
/// Every project asks SLURM every second: the default interval would make
/// each test wait for it.
fn workflow(staging: Option<&str>, rules: &str) -> String {
    workflow_with(staging, "poll_interval = 1\n", rules)
}

/// The same, with further `[executor.slurm]` lines of the test's own.
fn workflow_with(staging: Option<&str>, slurm: &str, rules: &str) -> String {
    let staging = match staging {
        Some(dir) => format!("staging_dir = \"{dir}\"\n"),
        None => String::new(),
    };
    format!("ox_version = \"0.1\"\n[executor.slurm]\n{staging}{slurm}{rules}")
}

/// A project whose single rule reads `in.txt`, with the fake on its `PATH`.
fn one_rule(staging: Option<&str>) -> Fake {
    let fake = Fake::new(&workflow(staging, ONE));
    fake.write("in.txt", "seed");
    fake
}

/// Run `body` while SLURM runs `job`, held at the first line of a [`WAITING`]
/// rule, then let the job finish. The job never holds the test: `go` is
/// written and the node joined whether `body` ran or not.
fn while_running<T>(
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
fn submit(fake: &Fake, args: &[&str]) -> HashMap<String, u32> {
    let mut command = vec!["run"];
    command.extend_from_slice(args);
    command.extend_from_slice(&["--executor", "slurm"]);
    let output = fake.output(&command);
    assert!(output.status.success(), "{}", stderr(&output));
    fake.submissions()
}

// --------------------------------------------------------------------------
// The control: what already worked in 0.9.2 must keep working
// --------------------------------------------------------------------------

/// Each job of the graph is submitted once, the dependent one after the job it
/// reads from, and state.db keeps both SLURM job IDs.
#[test]
fn every_job_is_submitted_once_and_recorded() {
    let fake = Fake::new(&workflow(None, CHAIN));
    fake.write("in.txt", "seed");
    let jobs = submit(&fake, &["b.txt"]);
    assert_eq!(jobs.len(), 2, "{jobs:?}");
    assert_eq!(jobs["a"], FIRST_ID);
    assert_eq!(jobs["b"], FIRST_ID + 1);
    let calls = fake.calls("sbatch");
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert!(!calls[0].contains("--dependency"), "{calls:?}");
    assert!(
        calls[1].contains(&format!("--dependency=afterok:{FIRST_ID}")),
        "{calls:?}"
    );
}

// --------------------------------------------------------------------------
// Issue #72: a job that reaches its time limit resumes
// --------------------------------------------------------------------------

/// Three executions of one submission: the first two reach the time limit and
/// ask SLURM for another, the third writes the output. The dependent waits for
/// that one and is released once.
#[test]
fn a_job_that_reaches_its_time_limit_runs_again_until_it_finishes() {
    let fake = Fake::new(&workflow(None, RESUMED));
    fake.write("in.txt", "seed");
    let jobs = submit(&fake, &["b.txt"]);
    assert_eq!(jobs.len(), 2, "{jobs:?}");
    // Every execution of the job reports the same allocation and five
    // seconds of CPU, so the three of them add up to fifteen.
    fake.allocation(jobs["a"], "cpu=4,mem=8G,billing=4", "00:00:05");

    for execution in 1..=2 {
        fake.warn_next_execution(jobs["a"]);
        fake.run_job(jobs["a"]);
        assert_eq!(
            fake.state(jobs["a"]),
            "PENDING",
            "execution {execution} did not ask for another: {}",
            fake.job_log(jobs["a"])
        );
        // Between two executions the job is queued, never failed, and it
        // says which execution SLURM is about to run.
        let output = fake.output(&["status", "--json", "--units"]);
        assert!(output.status.success(), "{}", stderr(&output));
        let status = json(&output.stdout);
        assert_eq!(status["jobs"]["failed"], 0, "{status}");
        assert_eq!(status["jobs"]["completed"], 0, "{status}");
        assert_eq!(fake.statuses()["a"], "pending");
        let unit = status["units"]
            .as_array()
            .expect("units")
            .iter()
            .find(|unit| unit["rule"] == "a")
            .expect("the resumed rule has no unit");
        assert_eq!(unit["attempt"], execution, "{unit}");
        let text = String::from_utf8_lossy(&fake.output(&["status"]).stdout).to_string();
        assert!(
            text.contains(&format!(
                "queued as SLURM job {}, after attempt {execution}",
                jobs["a"]
            )),
            "{text}"
        );
    }
    assert_eq!(fake.restarts(jobs["a"]), 2, "SLURM counted the restarts");

    fake.run_job(jobs["a"]);
    assert_eq!(fake.state(jobs["a"]), "COMPLETED");
    assert_eq!(fs::read_to_string(fake.at("a.txt")).unwrap(), "seed");
    // One submission for the rule, however many executions it took.
    let calls = fake.calls("sbatch");
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(
        fake.calls("scontrol"),
        vec![
            format!("scontrol show job {}", jobs["a"]),
            format!("scontrol requeue {}", jobs["a"]),
            format!("scontrol show job {}", jobs["a"]),
            format!("scontrol requeue {}", jobs["a"]),
        ]
    );

    fake.run_job(jobs["b"]);
    assert_eq!(fake.state(jobs["b"]), "COMPLETED");
    let output = fake.output(&["status", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(json(&output.stdout)["jobs"]["completed"], 2);

    // History holds the three executions, and the hours of all of them: the
    // job used its allocation three times.
    let run: String = fake
        .db()
        .query_row(
            "SELECT run_id FROM job_history WHERE job_id LIKE 'a%'",
            [],
            |row| row.get(0),
        )
        .expect("accounting left no row in job_history");
    let rows = fake.output(&["history", "--run-id", &run, "--json"]);
    let resumed = events(&rows.stdout)
        .into_iter()
        .find(|row| row["rule_name"] == "a")
        .expect("the resumed rule has no row");
    assert_eq!(resumed["executions"], 3, "{resumed}");
    assert_eq!(resumed["cpu_time_ms"], 15_000, "{resumed}");
    let text = fake.output(&["history", "--run-id", &run]);
    let text = String::from_utf8_lossy(&text.stdout).to_string();
    assert!(
        text.contains(&format!(
            "ran more than once: {} (3 executions)",
            resumed["job_id"].as_str().unwrap()
        )),
        "{text}"
    );
}

/// With no attempt left the job fails, whatever its command returned, says how
/// many it used, and SLURM cancels the dependent that will never read it.
#[test]
fn a_job_that_uses_every_attempt_fails_and_cancels_its_dependent() {
    let fake = Fake::new(&workflow(None, EXHAUSTED));
    fake.write("in.txt", "seed");
    let jobs = submit(&fake, &["b.txt"]);

    fake.warn_next_execution(jobs["a"]);
    fake.run_job(jobs["a"]);
    assert_eq!(
        fake.state(jobs["a"]),
        "PENDING",
        "{}",
        fake.job_log(jobs["a"])
    );

    fake.warn_next_execution(jobs["a"]);
    fake.run_job(jobs["a"]);
    assert_eq!(fake.state(jobs["a"]), "FAILED");
    assert_eq!(
        fake.calls("scontrol"),
        vec![
            format!("scontrol show job {}", jobs["a"]),
            format!("scontrol requeue {}", jobs["a"]),
            // The last execution asks why it is stopping, and does not ask
            // for another: the two attempts of the rule are used.
            format!("scontrol show job {}", jobs["a"]),
        ],
        "it asked for a third execution"
    );
    let (_, log, _) = fake.submission_row("a");
    let log = fs::read_to_string(log.expect("the job has a log")).unwrap();
    assert!(
        log.contains("ox: time limit reached, 2 attempts of 2 used"),
        "{log}"
    );
    assert!(
        fake.state(jobs["b"]).starts_with("CANCELLED"),
        "the dependent was left in {}",
        fake.state(jobs["b"])
    );

    let output = fake.output(&["status", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let status = json(&output.stdout);
    assert_eq!(status["jobs"]["failed"], 1, "{status}");
}

/// The minute between the time limit and the end of the batch script:
/// accounting says TIMEOUT while the script can still ask for another
/// execution. An `ox status` then must not settle the job as failed, or the
/// next run would submit it again beside the one SLURM is about to start.
#[test]
fn a_job_completing_after_its_time_limit_is_not_settled_as_failed() {
    let fake = Fake::new(&workflow(None, RESUMED));
    fake.write("in.txt", "seed");
    let jobs = submit(&fake, &["b.txt"]);

    fake.completing_after(jobs["a"], "TIMEOUT");
    let output = fake.output(&["status", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let status = json(&output.stdout);
    assert_eq!(status["jobs"]["failed"], 0, "{status}");
    assert_eq!(fake.statuses()["a"], "pending", "settled from accounting");

    // The script then asks for its next execution, which finishes the work.
    fs::remove_file(fake.at(&format!("slurm/jobs/{}/acct_state", jobs["a"]))).unwrap();
    fake.write(&format!("slurm/jobs/{}/restarts", jobs["a"]), "2");
    fake.set_state(jobs["a"], "PENDING");
    fake.run_job(jobs["a"]);
    assert_eq!(fake.state(jobs["a"]), "COMPLETED");
    fake.run_job(jobs["b"]);

    let calls = fake.calls("sbatch");
    assert_eq!(calls.len(), 2, "{calls:?}");
    let output = fake.output(&["status", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(json(&output.stdout)["jobs"]["completed"], 2);
}

/// `ox cancel` between two executions cancels the submission, and the job does
/// not come back. The execution it had used its hours: the row a cancellation
/// leaves is completed with them, although the one it cancelled held nothing.
#[test]
fn a_job_cancelled_between_two_executions_does_not_run_again() {
    let fake = Fake::new(&workflow(None, RESUMED));
    fake.write("in.txt", "seed");
    let jobs = submit(&fake, &["b.txt"]);

    fake.warn_next_execution(jobs["a"]);
    fake.run_job(jobs["a"]);
    assert_eq!(
        fake.state(jobs["a"]),
        "PENDING",
        "{}",
        fake.job_log(jobs["a"])
    );

    fake.allocation(jobs["a"], "billing=4,cpu=4,mem=8G", "00:00:05");
    let output = fake.output(&["cancel", "a"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(
        fake.state(jobs["a"]).starts_with("CANCELLED"),
        "{}",
        fake.state(jobs["a"])
    );
    assert!(!fake.at("a.txt").exists());

    let run = fake.run_of("a");
    fake.output(&["status"]);
    let detail = fake.output(&["history", "--run-id", &run, "--json"]);
    let row = events(&detail.stdout)
        .into_iter()
        .find(|row| row["rule_name"] == "a")
        .expect("the cancelled rule has no row");
    assert_eq!(row["executions"], 1, "{row}");
    assert_eq!(row["cpu_time_ms"], 5_000, "{row}");
    assert_eq!(row["node"], "c1", "{row}");
    assert!(row["cpu_hours"].as_f64().unwrap_or_default() > 0.0, "{row}");
}

// --------------------------------------------------------------------------
// Issue #68: submit, disconnect, resume
// --------------------------------------------------------------------------

/// Rows 1 and 2 of the table: `ox status` asks SLURM and records the end,
/// whatever the staging directory, and writes nothing to the cache.
#[test]
fn status_records_the_end_with_the_default_staging_directory() {
    status_records_the_end(None);
}

#[test]
fn status_records_the_end_with_a_configured_staging_directory() {
    status_records_the_end(Some("staging"));
}

fn status_records_the_end(staging: Option<&str>) {
    let fake = one_rule(staging);
    let jobs = submit(&fake, &[]);
    assert!(fake.calls("sacct").is_empty(), "submission queried sacct");
    fake.run_job(jobs["a"]);
    assert_eq!(fake.state(jobs["a"]), "COMPLETED");
    assert_eq!(fake.statuses()["a"], "pending", "ended for SLURM only");

    let output = fake.output(&["status", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(!fake.calls("sacct").is_empty(), "status never asked SLURM");
    let status = json(&output.stdout);
    assert_eq!(status["jobs"]["completed"], 1, "{status}");
    assert_eq!(status["jobs"]["pending"], 0, "{status}");
    assert_eq!(fake.statuses()["a"], "completed");
    // The times are accounting's, which only answers in epoch seconds when
    // asked to: a job recorded with the controller's own clock would not match.
    let (started, ended) = fake.job_times(jobs["a"]);
    assert_eq!(
        fake.row_times("a"),
        (Some(started), Some(ended)),
        "the end was not recorded from accounting"
    );
    // ADR-022: nothing is published in the cache from `ox status`.
    assert_eq!(fake.cache_entries(), 0, "ox status wrote to the cache");
}

/// Row 3: a job SLURM runs is shown as running, and that state is not written
/// to state.db, where nothing claims the job.
#[test]
fn status_shows_a_running_job_without_recording_it() {
    let fake = one_rule(None);
    let jobs = submit(&fake, &[]);
    fake.set_state(jobs["a"], "RUNNING");

    let status = json(&fake.output(&["status", "--json"]).stdout);
    assert_eq!(status["jobs"]["running"], 1, "{status}");
    assert_eq!(status["jobs"]["pending"], 0, "{status}");
    assert_eq!(status["running_jobs"][0]["name"], "a", "{status}");
    assert_eq!(fake.statuses()["a"], "pending", "a running job was written");
}

/// A queued job is reported with the SLURM job ID that holds it.
#[test]
fn status_names_the_slurm_job_a_queued_job_waits_in() {
    let fake = one_rule(None);
    let jobs = submit(&fake, &[]);
    let status = json(&fake.output(&["status", "--json"]).stdout);
    assert_eq!(
        status["pending_jobs"][0]["submission_id"],
        Value::from(jobs["a"].to_string()),
        "{status}"
    );
}

/// Row 4: a second run leaves a job SLURM still has alone, and the new jobs
/// that read from it wait for it.
#[test]
fn a_second_run_does_not_submit_a_job_slurm_still_has() {
    let fake = Fake::new(&workflow(None, CHAIN));
    fake.write("in.txt", "seed");
    let first = submit(&fake, &["a.txt"]);
    fake.set_state(first["a"], "RUNNING");

    let second = submit(&fake, &["b.txt"]);
    assert_eq!(second["a"], first["a"], "the job was submitted again");
    let calls = fake.calls("sbatch");
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert!(calls[1].contains("/b/job.sh"), "{calls:?}");
    assert!(
        calls[1].contains(&format!("--dependency=afterok:{}", first["a"])),
        "{calls:?}"
    );
    assert_eq!(fake.state(first["a"]), "RUNNING");
}

/// Row 5: the run of a detached submission stays open until its jobs end, and
/// closes with what they did.
#[test]
fn a_detached_run_closes_when_its_jobs_have_ended() {
    let fake = Fake::new(&workflow(None, CHAIN));
    fake.write("in.txt", "seed");
    let jobs = submit(&fake, &["b.txt"]);
    let open = json(&fake.output(&["history", "--json"]).stdout);
    assert_eq!(open["completed_at"], Value::Null, "{open}");
    assert_eq!(open["total_jobs"], 2, "{open}");

    fake.run_job(jobs["a"]);
    fake.output(&["status"]);
    let half = json(&fake.output(&["history", "--json"]).stdout);
    assert_eq!(half["completed_at"], Value::Null, "{half}");

    fake.run_job(jobs["b"]);
    fake.output(&["status"]);
    let closed = json(&fake.output(&["history", "--json"]).stdout);
    assert_ne!(closed["completed_at"], Value::Null, "{closed}");
    assert_eq!(closed["succeeded"], 2, "{closed}");
    assert_eq!(closed["failed"], 0, "{closed}");
    let log = fs::read_to_string(
        fake.at(".oxymake/events")
            .join(format!("{}.ndjson", closed["run_id"].as_str().unwrap())),
    )
    .unwrap();
    let completed = events(log.as_bytes())
        .into_iter()
        .find(|event| event["event"] == "run_completed")
        .unwrap_or_else(|| panic!("no run_completed in the event log: {log}"));
    assert_eq!(completed["succeeded"], 2, "{completed}");
}

/// Row 6 and rule 6: `ox cancel` asks SLURM first; the allocation goes away.
#[test]
fn cancel_asks_slurm_before_it_records_anything() {
    let fake = one_rule(None);
    let jobs = submit(&fake, &[]);
    fake.set_state(jobs["a"], "RUNNING");

    let output = fake.output(&["cancel"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        fake.calls("scancel"),
        [format!("scancel {}", jobs["a"])],
        "scancel was not called"
    );
    assert_eq!(fake.state(jobs["a"]), "CANCELLED by 1000");
    assert_eq!(fake.statuses()["a"], "cancelled");
    // Rule 7: no job of the run is pending or running any more.
    let (completed_at, succeeded, _) = fake.run_row(&fake.run_of("a"));
    assert!(completed_at.is_some(), "ox cancel left the run open");
    assert_eq!(succeeded, Some(0));
}

/// Rule 6: a cancellation SLURM does not carry out leaves the rows as they
/// were, whether it refused or could not be reached at all.
#[test]
fn a_refused_cancellation_changes_nothing() {
    a_cancellation_slurm_does_not_carry_out("refuse_cancel");
}

#[test]
fn a_cancellation_stops_when_the_controller_is_unreachable() {
    a_cancellation_slurm_does_not_carry_out("down");
}

fn a_cancellation_slurm_does_not_carry_out(flag: &str) {
    let fake = one_rule(None);
    let jobs = submit(&fake, &[]);
    fake.set_state(jobs["a"], "RUNNING");
    fake.flag(flag, true);

    let output = fake.output(&["cancel"]);
    assert!(!output.status.success(), "{}", stderr(&output));
    // The message must be the one `scancel` refused with, not any error that
    // the word "cancel" happens to appear in.
    let message = stderr(&output);
    assert!(message.contains("could not cancel SLURM jobs"), "{message}");
    assert!(
        message.contains(&format!("Kill job error on job id {}", jobs["a"])),
        "scancel's own refusal is not reported: {message}"
    );
    assert_eq!(fake.state(jobs["a"]), "RUNNING");
    assert_eq!(fake.statuses()["a"], "pending", "the row was changed");
}

/// Row 7: sacct names the author of a cancellation. Read literally the job
/// never ends, and `--follow` never returns.
#[test]
fn a_cancellation_by_a_user_ends_follow() {
    let fake = one_rule(None);
    fake.flag("cancelled", true);
    let output = fake.output(&["run", "--executor", "slurm", "--follow"]);
    assert!(!output.status.success(), "a cancelled job is not a success");
    assert_eq!(fake.statuses()["a"], "cancelled");
}

/// Row 8: `ox logs` reads the log SLURM wrote for the job.
#[test]
fn logs_reads_the_slurm_output_of_a_failed_job() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
output = ["a.txt"]
shell = "echo trouble-on-the-node >&2; exit 3"
"#,
    ));
    let jobs = submit(&fake, &[]);
    fake.run_job(jobs["a"]);
    fake.output(&["status"]);
    assert_eq!(fake.statuses()["a"], "failed");

    let output = fake.output(&["logs", "a"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("trouble-on-the-node"),
        "stdout: {} stderr: {}",
        String::from_utf8_lossy(&output.stdout),
        stderr(&output)
    );
}

/// From the generated files: without `--kill-on-invalid-dep=yes` the
/// dependents of a failed job stay queued for ever.
#[test]
fn the_dependents_of_a_failed_job_are_cancelled_by_slurm() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
output = ["a.txt"]
shell = "exit 4"
[rule.b]
input = ["a.txt"]
output = ["b.txt"]
shell = "cat a.txt > b.txt"
"#,
    ));
    let jobs = submit(&fake, &["b.txt"]);
    fake.run_job(jobs["a"]);
    assert_eq!(fake.state(jobs["a"]), "FAILED");
    assert_eq!(
        fake.state(jobs["b"]),
        "CANCELLED by 1000",
        "the dependent was left in the queue"
    );

    fake.output(&["status"]);
    let statuses = fake.statuses();
    assert_eq!(statuses["a"], "failed", "{statuses:?}");
    assert_eq!(statuses["b"], "cancelled", "{statuses:?}");

    // History names the node a job failed on, and names none for the
    // dependent that never reached one.
    let run: String = fake
        .db()
        .query_row("SELECT run_id FROM job_history", [], |row| row.get(0))
        .expect("the ends left no row in job_history");
    let listed = fake.output(&["history", "--run-id", &run, "--json"]);
    // One job per line.
    let rows: Vec<Value> = String::from_utf8_lossy(&listed.stdout)
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect(line))
        .collect();
    for row in &rows {
        let expected = match row["job_id"].as_str() {
            Some("a") => Value::String("c1".into()),
            _ => Value::Null,
        };
        assert_eq!(row["node"], expected, "{row}");
    }
    assert_eq!(rows.len(), 2, "{rows:?}");
}

/// A command that ends well without its declared output has failed, as it has
/// in a local run. SLURM knows only the exit code, and would otherwise start
/// the job that needs the file (#73).
#[test]
fn a_job_that_does_not_write_its_output_fails() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
output = ["a.txt"]
shell = "true"
[rule.b]
input = ["a.txt"]
output = ["b.txt"]
shell = "cat a.txt > b.txt"
"#,
    ));
    let jobs = submit(&fake, &["b.txt"]);
    fake.run_job(jobs["a"]);
    assert_eq!(fake.state(jobs["a"]), "FAILED");
    assert_eq!(fake.state(jobs["b"]), "CANCELLED by 1000");

    fake.output(&["status"]);
    let statuses = fake.statuses();
    assert_eq!(statuses["a"], "failed", "{statuses:?}");
    assert_eq!(statuses["b"], "cancelled", "{statuses:?}");
    let logs = fake.output(&["logs", "a"]);
    let said = String::from_utf8_lossy(&logs.stdout);
    assert!(said.contains("output not produced: a.txt"), "{said}");
}

/// Rule 8: the staging directory is under the project unless the workflow
/// says otherwise, and `~`, `$VAR` and `${VAR}` are expanded.
#[test]
fn the_default_staging_directory_is_under_the_project() {
    let fake = one_rule(None);
    let jobs = submit(&fake, &[]);
    let log = fs::read_to_string(fake.at(&format!("slurm/jobs/{}/log", jobs["a"]))).unwrap();
    let runs = fake.at(".oxymake/runs");
    assert!(
        log.starts_with(runs.to_str().unwrap()),
        "{log} is not under {}",
        runs.display()
    );
}

#[test]
fn a_variable_in_the_staging_directory_is_expanded() {
    for staging in ["$WORK/queue", "${WORK}/queue", "~/work/queue"] {
        let fake = one_rule(Some(staging));
        let work = fake.at("work");
        let output = finished(
            fake.ox(&["run", "--executor", "slurm"])
                .env("WORK", &work)
                .env("HOME", &fake.root)
                .output()
                .unwrap(),
        );
        assert!(output.status.success(), "{staging}: {}", stderr(&output));
        let jobs = fake.submissions();
        let log = fs::read_to_string(fake.at(&format!("slurm/jobs/{}/log", jobs["a"]))).unwrap();
        assert!(
            log.starts_with(work.join("queue").to_str().unwrap()),
            "{staging}: {log}"
        );
        assert!(!log.contains('$'), "{staging}: {log}");
    }
}

#[test]
fn an_undefined_variable_stops_the_run_before_any_submission() {
    let fake = one_rule(Some("$OX_NO_SUCH_VARIABLE/queue"));
    let output = fake.output(&["run", "--executor", "slurm"]);
    assert!(!output.status.success(), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("OX_NO_SUCH_VARIABLE"),
        "{}",
        stderr(&output)
    );
    assert!(fake.calls("sbatch").is_empty(), "a job was submitted");
}

// --------------------------------------------------------------------------
// Issue #67: a job completed on SLURM is a cache hit
// --------------------------------------------------------------------------

#[test]
fn a_completed_job_is_a_cache_hit_for_the_next_run() {
    completed_is_cached(false);
}

#[test]
fn a_completed_followed_job_is_a_cache_hit_for_the_next_run() {
    completed_is_cached(true);
}

fn completed_is_cached(follow: bool) {
    let fake = one_rule(None);
    let jobs = run_once(&fake, follow);
    assert_eq!(fake.state(jobs["a"]), "COMPLETED");
    assert_eq!(fs::read_to_string(fake.at("a.txt")).unwrap(), "seed");

    let output = fake.output(&["run", "--executor", "slurm", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fake.calls("sbatch").len(), 1, "the job was submitted again");
    assert_eq!(fake.cache_entries(), 1, "the job left no cache entry");
    assert!(
        reported_cached(&output.stdout, "a"),
        "the completed job was not a cache hit: {}",
        String::from_utf8_lossy(&output.stdout)
    );
}

/// Submit one run and let its jobs end; returns the SLURM job IDs.
fn run_once(fake: &Fake, follow: bool) -> HashMap<String, u32> {
    if follow {
        // The job runs as soon as SLURM accepts it, so `--follow` sees its end.
        fake.flag("auto_run", true);
        let output = fake.output(&["run", "--executor", "slurm", "--follow"]);
        assert!(output.status.success(), "{}", stderr(&output));
        fake.flag("auto_run", false);
        fake.submissions()
    } else {
        let jobs = submit(fake, &[]);
        for id in jobs.values() {
            fake.run_job(*id);
        }
        // Without a live process, the next command records the ends.
        fake.output(&["status"]);
        jobs
    }
}

/// The `run_submitted` event of a detached submission.
fn summary(stdout: &[u8]) -> Value {
    events(stdout)
        .into_iter()
        .find(|event| event["event"] == "run_submitted")
        .unwrap_or_else(|| panic!("no run_submitted: {}", String::from_utf8_lossy(stdout)))
}

/// Whether the run reported `job` as a cache hit.
fn reported_cached(stdout: &[u8], job: &str) -> bool {
    events(stdout).iter().any(|event| {
        event["event"] == "job_skipped" && event["job_id"] == job && event["reason"] == "cached"
    })
}

/// The control of a cache test: run again unchanged and require a cache hit.
fn require_cache_hit(fake: &Fake) {
    let output = fake.output(&["run", "--executor", "slurm", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(
        reported_cached(&output.stdout, "a"),
        "an untouched job was not a cache hit: {}",
        String::from_utf8_lossy(&output.stdout)
    );
}

#[test]
fn an_input_changed_after_the_job_started_is_submitted_again() {
    input_changed(false);
}

#[test]
fn an_input_changed_after_a_followed_job_started_is_submitted_again() {
    input_changed(true);
}

fn input_changed(follow: bool) {
    let fake = one_rule(None);
    run_once(&fake, follow);
    require_cache_hit(&fake);
    assert_eq!(fake.calls("sbatch").len(), 1, "the control submitted again");

    fake.write("in.txt", "a second seed");

    let output = fake.output(&["run", "--executor", "slurm", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fake.calls("sbatch").len(), 2, "the job was not resubmitted");
    let submitted = summary(&output.stdout);
    assert_eq!(submitted["cached_jobs"], 0, "{submitted}");
}

/// The trace the job writes is what tells that its outputs no longer belong to
/// its inputs: the input changed while the command ran.
#[test]
fn an_input_changed_while_the_job_ran_is_not_cached() {
    let fake = Fake::new(&workflow(None, WAITING));
    fake.write("in.txt", "seed");
    let jobs = submit(&fake, &[]);
    while_running(&fake, "a", jobs["a"], || fake.write("in.txt", "seed"));
    assert_eq!(fake.state(jobs["a"]), "COMPLETED");

    // The content is the one the job read, but `ox` cannot know that: the
    // input it recorded at its start is not the one on disk now.
    let output = fake.output(&["run", "--executor", "slurm", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fake.calls("sbatch").len(), 2, "{}", stderr(&output));
    assert_eq!(summary(&output.stdout)["cached_jobs"], 0);

    // The control: `go` is there now, so the second job runs undisturbed and
    // its outputs do belong to the inputs it recorded.
    fake.run_job(fake.submissions()["a"]);
    fake.output(&["status"]);
    require_cache_hit(&fake);
}

/// Rule 3: a job SLURM runs whose input changed since it started must not be
/// left to finish — its outputs would not be those of the inputs on disk.
#[test]
fn an_input_changed_after_the_job_started_stops_the_run() {
    let fake = Fake::new(&workflow(None, WAITING));
    fake.write("in.txt", "seed");
    let jobs = submit(&fake, &[]);
    let output = while_running(&fake, "a", jobs["a"], || {
        fake.write("in.txt", "a second seed");
        fake.output(&["run", "--executor", "slurm"])
    });
    assert!(!output.status.success(), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("ox cancel a"),
        "{}",
        stderr(&output)
    );
    assert_eq!(fake.calls("sbatch").len(), 1, "a job was submitted");
}

/// Rule 2: the outputs a run finds must be those the job left.
#[test]
fn an_output_changed_after_the_job_ended_is_not_cached() {
    let fake = one_rule(None);
    let jobs = submit(&fake, &[]);
    fake.run_job(jobs["a"]);
    fake.write("a.txt", "someone else wrote this");

    let output = fake.output(&["run", "--executor", "slurm", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fake.calls("sbatch").len(), 2, "{}", stderr(&output));
    assert_eq!(summary(&output.stdout)["cached_jobs"], 0);

    // The control: left alone, what the job wrote is a cache hit.
    fake.run_job(fake.submissions()["a"]);
    fake.output(&["status"]);
    require_cache_hit(&fake);
}

#[test]
fn a_command_changed_after_the_submission_is_submitted_again() {
    command_changed(false);
}

#[test]
fn a_command_changed_after_a_followed_submission_is_submitted_again() {
    command_changed(true);
}

fn command_changed(follow: bool) {
    let fake = one_rule(None);
    run_once(&fake, follow);
    require_cache_hit(&fake);
    assert_eq!(fake.calls("sbatch").len(), 1, "the control submitted again");

    fake.write(
        "Oxymakefile.toml",
        &workflow(
            None,
            r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
shell = "cat in.txt > a.txt; echo more >> a.txt"
"#,
        ),
    );

    let output = fake.output(&["run", "--executor", "slurm", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fake.calls("sbatch").len(), 2, "{}", stderr(&output));
    assert_eq!(summary(&output.stdout)["cached_jobs"], 0);
}

#[test]
fn only_a_failed_job_and_its_dependents_are_submitted_again() {
    failed_job_alone(false);
}

#[test]
fn only_a_failed_followed_job_and_its_dependents_are_submitted_again() {
    failed_job_alone(true);
}

fn failed_job_alone(follow: bool) {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
shell = "test -e allowed && cat in.txt > a.txt"
[rule.b]
input = ["a.txt"]
output = ["b.txt"]
shell = "cat a.txt > b.txt"
[rule.c]
input = ["in.txt"]
output = ["c.txt"]
shell = "cat in.txt > c.txt"
"#,
    ));
    fake.write("in.txt", "seed");
    if follow {
        fake.flag("auto_run", true);
        let output = fake.output(&["run", "b.txt", "c.txt", "--executor", "slurm", "--follow"]);
        assert!(!output.status.success(), "{}", stderr(&output));
        fake.flag("auto_run", false);
    } else {
        let jobs = submit(&fake, &["b.txt", "c.txt"]);
        fake.run_job(jobs["c"]);
        fake.run_job(jobs["a"]);
        fake.output(&["status"]);
    }
    let statuses = fake.statuses();
    assert_eq!(statuses["a"], "failed", "{statuses:?}");
    assert_eq!(statuses["c"], "completed", "{statuses:?}");
    let before = fake.calls("sbatch").len();

    fake.write("allowed", "");
    let output = fake.output(&["run", "b.txt", "c.txt", "--executor", "slurm", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let mut calls = fake.calls("sbatch");
    let again = calls.split_off(before);
    assert_eq!(again.len(), 2, "{again:?}");
    assert!(
        again.iter().any(|call| call.contains("/a/job.sh")),
        "{again:?}"
    );
    assert!(
        again.iter().any(|call| call.contains("/b/job.sh")),
        "{again:?}"
    );
    assert!(
        !again.iter().any(|call| call.contains("/c/job.sh")),
        "the job that succeeded was submitted again: {again:?}"
    );
}

// --------------------------------------------------------------------------
// The rules the tables do not reach
// --------------------------------------------------------------------------

/// Rule 1: when SLURM cannot say whether it still has a job of the graph, no
/// run touches those jobs, whatever executor it asks for. The error names the
/// jobs and the way out for a project that left the cluster behind.
#[test]
fn an_unreadable_controller_stops_a_slurm_run() {
    let refused = refused_while_slurm_is_down(&["run", "--executor", "slurm"]);
    assert_eq!(
        refused.calls("sbatch").len(),
        1,
        "a second job was submitted"
    );
}

#[test]
fn an_unreadable_controller_stops_another_executor() {
    let refused = refused_while_slurm_is_down(&["run"]);
    assert!(
        !refused.at("a.txt").exists(),
        "the local run wrote the output of a job SLURM may still have"
    );
}

/// Submit one job, make SLURM unreadable, and require that `args` changes
/// nothing: not the files, and not the record of the submission.
fn refused_while_slurm_is_down(args: &[&str]) -> Fake {
    let fake = one_rule(None);
    let jobs = submit(&fake, &[]);
    let before = fake.submission_row("a");
    fake.flag("down", true);

    let output = fake.output(args);
    assert!(!output.status.success(), "{}", stderr(&output));
    let message = stderr(&output);
    assert!(message.contains("nothing was run"), "{message}");
    assert!(
        message.contains("1 job(s) submitted earlier (a)"),
        "{message}"
    );
    assert!(
        message.contains("ox clean --state-only --force"),
        "the way out is not named: {message}"
    );
    assert_eq!(
        fake.submission_row("a"),
        before,
        "the record of the submission was changed"
    );

    // What the record is for: with SLURM answering again, every command that
    // looks for the job finds it.
    fake.flag("down", false);
    let status = json(&fake.output(&["status", "--json"]).stdout);
    assert_eq!(status["jobs"]["pending"], 1, "{status}");

    let adopted = fake.output(&["run", "--executor", "slurm", "--json"]);
    assert!(adopted.status.success(), "{}", stderr(&adopted));
    assert_eq!(summary(&adopted.stdout)["in_flight_jobs"], 1);

    let cancelled = fake.output(&["cancel", "--all", "--json"]);
    assert!(cancelled.status.success(), "{}", stderr(&cancelled));
    assert_eq!(json(&cancelled.stdout)["slurm_cancelled"], 1);
    assert_eq!(fake.state(jobs["a"]), "CANCELLED by 1000");
    fake
}

/// `ox clean` does not forget a job SLURM has not finished with (#67).
#[test]
fn clean_refuses_to_forget_a_job_slurm_still_has() {
    let fake = one_rule(None);
    let jobs = submit(&fake, &[]);
    let before = fake.submission_row("a");

    let refused = fake.output(&["clean", "--state-only", "--yes"]);
    assert!(!refused.status.success(), "{}", stderr(&refused));
    let message = stderr(&refused);
    assert!(
        message.contains("submitted to SLURM") && message.contains("(a)"),
        "the jobs are not named: {message}"
    );
    assert!(
        message.contains("ox status") && message.contains("ox cancel"),
        "the commands that reach them are not named: {message}"
    );
    assert_eq!(fake.submission_row("a"), before, "the row was changed");
    // Nothing was asked of SLURM to decide this.
    assert!(fake.calls("sacct").is_empty(), "{:?}", fake.calls("sacct"));
    assert!(
        fake.calls("squeue").is_empty(),
        "{:?}",
        fake.calls("squeue")
    );
    assert_eq!(fake.state(jobs["a"]), "PENDING");
}

/// And with `--force` it does, which is how a copy of a project that no longer
/// belongs to the cluster runs again.
#[test]
fn clean_forgets_them_with_force_and_the_next_run_works() {
    let fake = one_rule(None);
    submit(&fake, &[]);

    let forced = fake.output(&["clean", "--state-only", "--yes", "--force"]);
    assert!(forced.status.success(), "{}", stderr(&forced));
    assert!(fake.submissions().is_empty(), "{:?}", fake.submissions());

    fake.flag("down", true);
    let local = fake.output(&["run"]);
    assert!(local.status.success(), "{}", stderr(&local));
    assert_eq!(fs::read_to_string(fake.at("a.txt")).unwrap(), "seed");
}

/// A second submission of the same graph waits for the first and finds its
/// jobs, instead of submitting every job a second time (#67).
#[test]
fn two_runs_at_once_submit_each_job_once() {
    let fake = Fake::new(&workflow(None, CHAIN));
    fake.write("in.txt", "seed");
    fake.flag("hold", true);

    let mut first = fake.spawn(&["run", "b.txt", "--executor", "slurm"], "first");
    assert!(
        fake.wait_for(|| !fake.calls("sbatch").is_empty()),
        "the first run never reached sbatch: {}",
        fake.log("first")
    );
    let mut second = fake.spawn(&["run", "b.txt", "--executor", "slurm"], "second");
    // Either it waits for the first run (what point 3 asks for) or it submits
    // alongside it (the defect); both are reached before the release.
    fake.wait_for(|| {
        fake.log("second").contains(WAITING_TO_SUBMIT) || fake.calls("sbatch").len() > 1
    });
    fake.flag("release", true);

    let first = ended(&mut first, "the first run");
    let second = ended(&mut second, "the second run");
    assert!(first.success(), "first run: {}", fake.log("first"));
    assert!(second.success(), "second run: {}", fake.log("second"));
    assert!(
        fake.log("second").contains(WAITING_TO_SUBMIT),
        "the second run did not wait: {}",
        fake.log("second")
    );

    let calls = fake.calls("sbatch");
    assert_eq!(calls.len(), 2, "each job was submitted twice: {calls:?}");
    let jobs = fake.submissions();
    assert_eq!(jobs["a"], FIRST_ID, "{jobs:?}");
    assert_eq!(jobs["b"], FIRST_ID + 1, "{jobs:?}");
}

/// And a cancellation that arrives during a submission reaches the jobs that
/// submission is making, instead of marking rows SLURM still owns.
#[test]
fn a_cancellation_during_a_submission_leaves_no_job_with_slurm() {
    let fake = Fake::new(&workflow(None, CHAIN));
    fake.write("in.txt", "seed");
    fake.flag("hold", true);

    let mut run = fake.spawn(&["run", "b.txt", "--executor", "slurm"], "run");
    assert!(
        fake.wait_for(|| !fake.calls("sbatch").is_empty()),
        "the run never reached sbatch: {}",
        fake.log("run")
    );
    let mut cancel = fake.spawn(&["cancel", "--all"], "cancel");
    fake.wait_for(|| {
        fake.log("cancel").contains(WAITING_TO_SUBMIT) || !fake.calls("scancel").is_empty()
    });
    fake.flag("release", true);

    let run = ended(&mut run, "the run");
    let cancel = ended(&mut cancel, "the cancellation");
    assert!(run.success(), "run: {}", fake.log("run"));
    assert!(cancel.success(), "cancel: {}", fake.log("cancel"));
    for id in [FIRST_ID, FIRST_ID + 1] {
        assert_eq!(
            fake.state(id),
            "CANCELLED by 1000",
            "SLURM job {id} was left running while state.db called it cancelled: {}",
            fake.log("cancel")
        );
    }
}

/// Rule 5: for a named run with jobs in flight an unreadable SLURM is an
/// error; without one it is a warning.
#[test]
fn status_fails_for_a_named_run_whose_controller_is_unreadable() {
    let fake = one_rule(None);
    submit(&fake, &[]);
    let run = fake.run_of("a");
    fake.flag("down", true);

    let broad = fake.output(&["status", "--json"]);
    assert!(broad.status.success(), "{}", stderr(&broad));
    assert!(
        stderr(&broad).contains("failed to read SLURM"),
        "{}",
        stderr(&broad)
    );

    let named = fake.output(&["status", "--run", &run, "--json"]);
    assert!(!named.status.success(), "{}", stderr(&named));
    assert!(
        stderr(&named).contains("run_remote_unavailable"),
        "{}",
        stderr(&named)
    );
}

/// A site may keep no accounting at all. The queue then answers for a job
/// until `MinJobAge`, which is the only source of its state.
#[test]
fn a_cluster_without_accounting_is_read_from_the_queue() {
    let fake = one_rule(None);
    fake.flag("no_accounting", true);
    let jobs = submit(&fake, &[]);
    fake.set_state(jobs["a"], "RUNNING");

    let running = json(&fake.output(&["status", "--json"]).stdout);
    assert_eq!(running["jobs"]["running"], 1, "{running}");
    assert!(!fake.calls("squeue").is_empty(), "the queue was not asked");

    fake.set_state(jobs["a"], "PENDING");
    fake.run_job(jobs["a"]);
    fake.output(&["status"]);
    assert_eq!(fake.statuses()["a"], "completed");
}

/// Rule 3: a job in flight that the workflow has redefined, or that
/// `--forcerun` asks for, stops the run and names `ox cancel`.
#[test]
fn a_job_in_flight_whose_rule_changed_stops_the_run() {
    let fake = one_rule(None);
    submit(&fake, &[]);
    fake.write(
        "Oxymakefile.toml",
        &workflow(
            None,
            r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
shell = "cat in.txt > a.txt; echo more >> a.txt"
"#,
        ),
    );

    let output = fake.output(&["run", "--executor", "slurm"]);
    assert!(!output.status.success(), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("ox cancel a"),
        "{}",
        stderr(&output)
    );
    assert_eq!(fake.calls("sbatch").len(), 1);
}

#[test]
fn forcerun_on_a_job_in_flight_stops_the_run() {
    let fake = one_rule(None);
    submit(&fake, &[]);
    let output = fake.output(&["run", "--executor", "slurm", "--forcerun", "a"]);
    assert!(!output.status.success(), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("ox cancel a"),
        "{}",
        stderr(&output)
    );
    assert_eq!(fake.calls("sbatch").len(), 1);
}

/// Rule 3: a queued job whose dependency has to run again stops the run; the
/// dependency itself is not in flight.
#[test]
fn a_dependency_that_must_run_again_stops_the_run() {
    let fake = Fake::new(&workflow(None, CHAIN));
    fake.write("in.txt", "seed");
    let jobs = submit(&fake, &["b.txt"]);
    fake.run_job(jobs["a"]);
    fake.output(&["status"]);

    let output = fake.output(&["run", "b.txt", "--executor", "slurm", "--forcerun", "a"]);
    assert!(!output.status.success(), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("ox cancel b"),
        "{}",
        stderr(&output)
    );
    assert_eq!(fake.calls("sbatch").len(), 2, "a job was submitted");
}

/// Rule 4: the scheduler cannot take over a job SLURM holds.
#[test]
fn another_executor_refuses_to_run_while_a_job_is_in_flight() {
    let fake = one_rule(None);
    let jobs = submit(&fake, &[]);
    fake.set_state(jobs["a"], "RUNNING");

    let output = fake.output(&["run"]);
    assert!(!output.status.success(), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("still with SLURM"),
        "{}",
        stderr(&output)
    );
    assert!(
        !fake.at("a.txt").exists(),
        "the scheduler ran a job SLURM already has"
    );
}

/// Rule 4: one rule that declares `executor = "local"` takes the whole run off
/// DAG submission, which cannot proceed while SLURM has a job of the graph.
#[test]
fn a_local_rule_refuses_to_mix_with_a_job_in_flight() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
shell = "cat in.txt > a.txt"
[rule.b]
input = ["a.txt"]
output = ["b.txt"]
executor = "local"
shell = "cat a.txt > b.txt"
"#,
    ));
    fake.write("in.txt", "seed");
    let jobs = submit(&fake, &["a.txt"]);
    fake.set_state(jobs["a"], "RUNNING");

    let output = fake.output(&["run", "b.txt", "--executor", "slurm"]);
    assert!(!output.status.success(), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("still with SLURM"),
        "{}",
        stderr(&output)
    );
    assert_eq!(fake.calls("sbatch").len(), 1, "a job was submitted");
    assert!(!fake.at("b.txt").exists(), "the local rule ran");
}

/// Rule 2: SLURM forgets a job minutes after its end. What the job itself
/// recorded then says how it ended, and its outputs stay a cache hit.
#[test]
fn a_job_slurm_has_forgotten_is_read_from_its_own_record() {
    let fake = one_rule(None);
    let jobs = submit(&fake, &[]);
    fake.run_job(jobs["a"]);
    fake.forget(jobs["a"]);

    fake.output(&["status"]);
    assert_eq!(fake.statuses()["a"], "completed");
    let output = fake.output(&["run", "--executor", "slurm", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fake.calls("sbatch").len(), 1, "{}", stderr(&output));
    assert!(reported_cached(&output.stdout, "a"), "{}", stderr(&output));
}

#[test]
fn a_forgotten_job_without_its_record_has_failed() {
    let fake = one_rule(None);
    let jobs = submit(&fake, &[]);
    fake.run_job(jobs["a"]);
    fs::remove_file(fake.job_dir("a").join("ended")).unwrap();
    fake.forget(jobs["a"]);

    fake.output(&["status"]);
    assert_eq!(fake.statuses()["a"], "failed");
    let output = fake.output(&["run", "--executor", "slurm", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fake.calls("sbatch").len(), 2, "{}", stderr(&output));
}

/// Rule 2: an environment no job script can enter stops the run before the
/// first `sbatch`, by name, instead of running the command outside it (#73).
#[test]
fn a_docker_environment_never_reaches_slurm() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
environment = { docker = "alpine" }
shell = "cat in.txt > a.txt"
[rule.plain]
input = ["in.txt"]
output = ["plain.txt"]
shell = "cat in.txt > plain.txt"
"#,
    ));
    fake.write("in.txt", "seed");
    let output = fake.output(&["run", "a.txt", "plain.txt", "--executor", "slurm"]);
    assert!(!output.status.success(), "{}", stderr(&output));
    let said = stderr(&output);
    assert!(said.contains("'a'"), "the rule was not named: {said}");
    assert!(said.contains("apptainer"), "no way out was named: {said}");
    assert!(
        fake.calls("sbatch").is_empty(),
        "{:?}",
        fake.calls("sbatch")
    );
}

/// An image that is not there is an error at submission, not a job that waits
/// in the queue to fail on the compute node (#73).
#[test]
fn a_missing_image_stops_the_run_by_name() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
environment = { apptainer = "images/tools.sif" }
shell = "cat in.txt > a.txt"
"#,
    ));
    fake.write("in.txt", "seed");
    let output = fake.output(&["run", "a.txt", "--executor", "slurm"]);
    assert!(!output.status.success(), "{}", stderr(&output));
    let said = stderr(&output);
    assert!(said.contains("'a'"), "the rule was not named: {said}");
    assert!(
        said.contains("images/tools.sif"),
        "the image was not named: {said}"
    );
    assert!(
        fake.calls("sbatch").is_empty(),
        "{:?}",
        fake.calls("sbatch")
    );
}

/// singularity 3 starts a command in the home directory, without a word, when
/// the current directory is not in the container, and the outputs land there.
/// The project directory is mounted by name (#73).
#[test]
fn a_container_is_given_the_project_directory() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
environment = { apptainer = "image.sif" }
shell = "cat in.txt > a.txt"
"#,
    ));
    fake.write("in.txt", "seed");
    fake.write("image.sif", "");
    // Sees no directory of the host but those it is told to mount.
    fake.recording_stub(
        "apptainer",
        "shift\ncd /\n\
         while [ \"$1\" = --bind ]; do cd \"$2\"; shift 2; done\n\
         shift\nexec \"$@\"\n",
    );
    fake.flag("auto_run", true);
    let output = fake.output(&["run", "a.txt", "--executor", "slurm", "--follow"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fs::read_to_string(fake.at("a.txt")).unwrap(), "seed");
}

/// An image named by a URI has to be pulled to a file first: the compute node
/// has no route to the registry (#73).
#[test]
fn an_image_uri_is_refused_before_submission() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
environment = { apptainer = "docker://python:3.12" }
shell = "cat in.txt > a.txt"
"#,
    ));
    fake.write("in.txt", "seed");
    let output = fake.output(&["run", "a.txt", "--executor", "slurm"]);
    assert!(!output.status.success(), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("docker://python:3.12"),
        "{}",
        stderr(&output)
    );
    assert!(
        fake.calls("sbatch").is_empty(),
        "{:?}",
        fake.calls("sbatch")
    );
}

/// Two rules that declare one environment prepare it once, and the scripts
/// resolve nothing on the compute node (#73).
#[test]
fn two_rules_with_one_environment_prepare_it_once() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
environment = { uv = "requirements.txt" }
shell = "cat in.txt > a.txt"
[rule.b]
input = ["in.txt"]
output = ["b.txt"]
environment = { uv = "requirements.txt" }
shell = "cat in.txt > b.txt"
"#,
    ));
    fake.write("in.txt", "seed");
    fake.write("requirements.txt", "iniconfig\n");
    fake.uv_stub();
    let output = fake.output(&["run", "a.txt", "b.txt", "--executor", "slurm"]);
    assert!(output.status.success(), "{}", stderr(&output));

    let prepared: Vec<String> = fake
        .calls("uv")
        .into_iter()
        .filter(|call| !call.contains("--offline"))
        .collect();
    assert_eq!(prepared.len(), 1, "{prepared:?}");
    assert!(prepared[0].contains("--with-requirements"), "{prepared:?}");
    assert_eq!(fake.calls("sbatch").len(), 2, "{:?}", fake.calls("sbatch"));
    for job in ["a", "b"] {
        let script = fs::read_to_string(fake.job_dir(job).join("job.sh")).unwrap();
        assert!(
            script.contains("uv run --no-sync --offline --with-requirements"),
            "{job}: {script}"
        );
        assert!(!script.contains("uv pip install"), "{job}: {script}");
    }
}

/// A conda environment described by a file is created once, by `ox run`,
/// before the first job — on a local run too, since several jobs updating one
/// environment at the same time destroy it (#73).
#[test]
fn a_local_run_creates_the_conda_environment_once() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
environment = { conda = "ml-env.yaml" }
shell = "cat in.txt > a.txt"
[rule.b]
input = ["in.txt"]
output = ["b.txt"]
environment = { conda = "ml-env.yaml" }
shell = "cat in.txt > b.txt"
"#,
    ));
    fake.write("in.txt", "seed");
    fake.write("ml-env.yaml", "name: whatever\n");
    fake.conda_stub();
    let output = fake.output(&["run", "a.txt", "b.txt"]);
    assert!(output.status.success(), "{}", stderr(&output));

    let calls = fake.calls("conda");
    let updates: Vec<&String> = calls
        .iter()
        .filter(|call| call.contains("env update"))
        .collect();
    assert_eq!(updates.len(), 1, "{calls:?}");
    assert!(updates[0].contains("-n ml-env --prune"), "{calls:?}");
    // Before the first job, and never the creation that removes it.
    assert!(calls[0].contains("env update"), "{calls:?}");
    assert!(
        !calls.iter().any(|call| call.contains("env create")),
        "{calls:?}"
    );
    assert_eq!(
        calls
            .iter()
            .filter(|call| call.contains("run --no-capture-output -n ml-env"))
            .count(),
        2,
        "{calls:?}"
    );
    assert_eq!(fs::read_to_string(fake.at("a.txt")).unwrap(), "seed");
    assert_eq!(fs::read_to_string(fake.at("b.txt")).unwrap(), "seed");
}

/// The preparation runs with the variables the rule declares that a tool may
/// read: a `UV_CACHE_DIR` naming a directory the nodes can read has to be the
/// cache the preparation fills, or the job looks elsewhere and, offline, finds
/// nothing (#73).
#[test]
fn the_preparation_is_given_the_variables_the_rule_declares() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
environment = { uv = "requirements.txt" }
env = { UV_CACHE_DIR = "/work/uv-cache", SEED = "17" }
shell = "cat in.txt > a.txt"
"#,
    ));
    fake.write("in.txt", "seed");
    fake.write("requirements.txt", "iniconfig\n");
    fake.uv_stub();
    let output = fake.output(&["run", "a.txt", "--executor", "slurm"]);
    assert!(output.status.success(), "{}", stderr(&output));

    let prepared: Vec<String> = fake
        .calls("uv")
        .into_iter()
        .filter(|call| !call.contains("--offline"))
        .collect();
    assert_eq!(prepared.len(), 1, "{prepared:?}");
    assert!(
        prepared[0].contains("[cache=/work/uv-cache]"),
        "{prepared:?}"
    );
}

/// A rule may say where conda keeps its environments, as is usual where the
/// home directory is small. The preparation is given that variable, so the
/// activation in the job has to see it too, or it looks for the environment
/// elsewhere and the job dies there (#73).
#[test]
fn the_activation_sees_the_variables_the_rule_declares() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
environment = { conda = "ml" }
env = { CONDA_ENVS_DIRS = "/work/envs" }
shell = "printf '%s' \"$CONDA_PREFIX\" > a.txt"
"#,
    ));
    fake.write("in.txt", "seed");
    fake.recording_stub(
        "conda",
        concat!(
            "if [ \"$1\" = shell.bash ]; then\n",
            "printf 'conda() { export CONDA_PREFIX=\"$CONDA_ENVS_DIRS/$2\"; }\\n'\n",
            "fi\n",
            "exit 0\n",
        ),
    );
    fake.flag("auto_run", true);
    let output = fake.output(&["run", "a.txt", "--executor", "slurm", "--follow"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        fs::read_to_string(fake.at("a.txt")).unwrap(),
        "/work/envs/ml"
    );
}

/// `conda activate` sources the activation scripts of the installed packages,
/// and some of them read variables that nothing set. The script turns `set -u`
/// off around the activation; with it on, the job dies there (#73).
#[test]
fn the_script_survives_an_activation_that_reads_an_unset_variable() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
environment = { conda = "ml" }
shell = "printf '%s' \"$CONDA_DEFAULT_ENV\" > a.txt"
"#,
    ));
    fake.write("in.txt", "seed");
    // `conda shell.bash hook` prints the function the script then calls, as
    // conda does; activating reads a variable nothing set, as a package's own
    // activation script does.
    fake.recording_stub(
        "conda",
        concat!(
            "if [ \"$1\" = shell.bash ]; then\n",
            "printf 'conda() { export CONDA_DEFAULT_ENV=\"$2${NOT_SET_ANYWHERE}\"; }\\n'\n",
            "fi\n",
            "exit 0\n",
        ),
    );
    fake.flag("auto_run", true);
    let output = fake.output(&["run", "a.txt", "--executor", "slurm", "--follow"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fake.statuses()["a"], "completed", "{:?}", fake.statuses());
    // The activation ran: the command saw what it exported.
    assert_eq!(fs::read_to_string(fake.at("a.txt")).unwrap(), "ml");

    // And `set +u` is what carried it: without that line the script dies on
    // the activation instead of running the command.
    let script = fs::read_to_string(fake.job_dir("a").join("job.sh")).unwrap();
    assert!(script.contains("set +u\n"), "{script}");
    let strict = script.replace("set +u\n", "");
    fs::write(fake.at("a.txt"), "untouched").unwrap();
    let broken = StdCommand::new("/bin/bash")
        .arg("-c")
        .arg(&strict)
        .current_dir(&fake.root)
        .env("PATH", &fake.path)
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&broken.stderr);
    assert!(!broken.status.success(), "{said}");
    // It died on the activation, not on something else.
    assert!(said.contains("NOT_SET_ANYWHERE"), "{said}");
    assert_eq!(fs::read_to_string(fake.at("a.txt")).unwrap(), "untouched");
}

/// A run whose jobs are all cached prepares nothing: the environments are
/// prepared for the jobs about to be submitted, not for the whole workflow
/// (#73).
#[test]
fn a_fully_cached_run_prepares_nothing() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
environment = { uv = "requirements.txt" }
shell = "cat in.txt > a.txt"
"#,
    ));
    fake.write("in.txt", "seed");
    fake.write("requirements.txt", "iniconfig\n");
    fake.uv_stub();
    fake.flag("auto_run", true);
    let first = fake.output(&["run", "a.txt", "--executor", "slurm", "--follow"]);
    assert!(first.status.success(), "{}", stderr(&first));
    assert_eq!(fake.statuses()["a"], "completed", "{:?}", fake.statuses());
    fake.flag("auto_run", false);
    let before = fake.calls("uv").len();

    // The job SLURM ran is a cache hit now that the script entered the
    // environment the cache key names, so nothing is submitted and nothing
    // is prepared.
    let submitted = fake.calls("sbatch").len();
    let again = fake.output(&["run", "a.txt", "--executor", "slurm", "--json"]);
    assert!(again.status.success(), "{}", stderr(&again));
    assert!(reported_cached(&again.stdout, "a"), "{}", stderr(&again));
    assert_eq!(
        fake.calls("sbatch").len(),
        submitted,
        "{:?}",
        fake.calls("sbatch")
    );
    assert_eq!(fake.calls("uv").len(), before, "{:?}", fake.calls("uv"));
}

/// Rule 9: a site limit refuses a submission half-way. The jobs SLURM already
/// has are kept, and the next run submits only the others.
#[test]
fn a_submission_refused_half_way_keeps_what_slurm_accepted() {
    let fake = Fake::new(&workflow(None, CHAIN));
    fake.write("in.txt", "seed");
    fake.submission_limit(1);

    let output = fake.output(&["run", "b.txt", "--executor", "slurm"]);
    assert!(!output.status.success(), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("1 job(s) had already been submitted"),
        "{}",
        stderr(&output)
    );
    assert_eq!(fake.calls("sbatch").len(), 2, "one call was refused");
    let accepted = fake.submissions();
    assert_eq!(accepted.len(), 1, "{accepted:?}");
    assert_eq!(accepted["a"], FIRST_ID);

    fake.submission_limit(2);
    let again = fake.output(&["run", "b.txt", "--executor", "slurm"]);
    assert!(again.status.success(), "{}", stderr(&again));
    let jobs = fake.submissions();
    assert_eq!(jobs["a"], FIRST_ID, "the accepted job was submitted again");
    assert_eq!(jobs["b"], FIRST_ID + 1);
    assert_eq!(fake.calls("sbatch").len(), 3);
}

/// A job in flight that this run leaves out keeps the run that submitted it:
/// that run is what its end is counted against.
#[test]
fn a_job_in_flight_left_out_by_until_stays_with_its_run() {
    let fake = Fake::new(&workflow(None, CHAIN));
    fake.write("in.txt", "seed");
    let jobs = submit(&fake, &["b.txt"]);
    let first = fake.run_of("b");

    let output = fake.output(&["run", "b.txt", "--executor", "slurm", "--until", "a"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fake.run_of("b"), first, "the excluded job changed run");
    assert_eq!(fake.submissions()["b"], jobs["b"]);
    assert_eq!(fake.calls("sbatch").len(), 2, "a job was submitted again");

    // The first run closes with the job it kept; the other moved to the second.
    fake.run_job(jobs["a"]);
    fake.run_job(jobs["b"]);
    fake.output(&["status"]);
    let (completed_at, succeeded, failed) = fake.run_row(&first);
    assert!(completed_at.is_some(), "the first run was left open");
    assert_eq!(
        (succeeded, failed),
        (Some(1), Some(0)),
        "the run that submitted the excluded job must count it"
    );
}

/// Rule 7 with `--follow`: a run whose job failed is closed all the same. This
/// is what 0.9.2 already did; the test guards the new follower, it does not
/// detect a defect of #67 or #68.
#[test]
fn a_followed_run_with_a_failed_job_is_closed() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
output = ["a.txt"]
shell = "echo the-node-spoke >&2; exit 9"
"#,
    ));
    fake.flag("auto_run", true);
    let output = fake.output(&["run", "--executor", "slurm", "--follow"]);
    assert!(!output.status.success(), "{}", stderr(&output));

    let closed = json(&fake.output(&["history", "--json"]).stdout);
    assert_ne!(closed["completed_at"], Value::Null, "{closed}");
    assert_eq!(closed["failed"], 1, "{closed}");
    assert_eq!(closed["succeeded"], 0, "{closed}");

    // The node a job failed on is the first thing one looks for on a cluster.
    let run = closed["run_id"]
        .as_str()
        .expect("the run has no id: {closed}");
    let row = json(&fake.output(&["history", "--run-id", run, "--json"]).stdout);
    assert_eq!(row["node"], "c1", "a failed job must name its node: {row}");
}

/// Row 8 with `--follow`: the log the node wrote is where `ox logs` looks.
#[test]
fn a_followed_run_leaves_its_log_where_ox_logs_looks() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
output = ["a.txt"]
shell = "echo the-node-spoke >&2; exit 9"
"#,
    ));
    fake.flag("auto_run", true);
    let output = fake.output(&["run", "--executor", "slurm", "--follow"]);
    assert!(!output.status.success(), "{}", stderr(&output));

    let log = fake.output(&["logs", "a"]);
    assert!(log.status.success(), "{}", stderr(&log));
    assert!(
        String::from_utf8_lossy(&log.stdout).contains("the-node-spoke"),
        "stdout: {} stderr: {}",
        String::from_utf8_lossy(&log.stdout),
        stderr(&log)
    );
}

/// What accounting reports of a completed job reaches job history, whether a
/// process followed the job or not.
#[test]
fn accounting_reaches_job_history_without_a_live_process() {
    let fake = one_rule(None);
    let jobs = submit(&fake, &[]);
    fake.peak_memory(jobs["a"], "2048K");
    fake.run_job(jobs["a"]);
    fake.output(&["status"]);

    let run: String = fake
        .db()
        .query_row("SELECT run_id FROM job_history", [], |row| row.get(0))
        .expect("accounting left no row in job_history");
    let row = json(&fake.output(&["history", "--run-id", &run, "--json"]).stdout);
    assert_eq!(row["peak_mem_mb"], 2, "{row}");
    assert_eq!(row["executor"], "slurm", "{row}");
}

// --------------------------------------------------------------------------
// Environments, counts and the behaviours nothing kept from regressing
// --------------------------------------------------------------------------

/// A `uv` environment with a requirements file is prepared on the submitting
/// host and entered by the job script, so what the job produced is what its
/// cache key describes (#67, #73).
#[test]
fn a_uv_requirements_environment_is_cached() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
environment = { uv = "requirements.txt" }
shell = "cat in.txt > a.txt"
[rule.plain]
input = ["in.txt"]
output = ["plain.txt"]
shell = "cat in.txt > plain.txt"
"#,
    ));
    fake.write("in.txt", "seed");
    fake.write("requirements.txt", "iniconfig\n");
    fake.uv_stub();
    fake.flag("auto_run", true);
    let output = fake.output(&[
        "run",
        "a.txt",
        "plain.txt",
        "--executor",
        "slurm",
        "--follow",
    ]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fake.statuses()["a"], "completed", "{:?}", fake.statuses());
    assert!(
        stderr(&output).contains("uv"),
        "the environment it prepared was not named: {}",
        stderr(&output)
    );
    fake.flag("auto_run", false);

    let submitted = fake.calls("sbatch").len();
    let again = fake.output(&["run", "a.txt", "plain.txt", "--executor", "slurm", "--json"]);
    assert!(again.status.success(), "{}", stderr(&again));
    for job in ["a", "plain"] {
        assert!(reported_cached(&again.stdout, job), "{}", stderr(&again));
    }
    assert_eq!(
        fake.calls("sbatch").len(),
        submitted,
        "{:?}",
        fake.calls("sbatch")
    );
}

/// Every line `--json` writes to stdout parses, including a run that prepares
/// an environment first (#73).
#[test]
fn preparing_an_environment_leaves_json_parseable() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.a]
input = ["in.txt"]
output = ["a.txt"]
environment = { uv = "requirements.txt" }
shell = "cat in.txt > a.txt"
"#,
    ));
    fake.write("in.txt", "seed");
    fake.write("requirements.txt", "iniconfig\n");
    // A preparation that writes to its own stdout, as `conda env create` does.
    fake.recording_stub(
        "uv",
        "echo 'Resolved 3 packages'\nwhile [ $# -gt 0 ] && [ \"$1\" != -- ]; do shift; done\nshift || true\nexec \"$@\"\n",
    );
    let output = fake.output(&["run", "a.txt", "--executor", "slurm", "--json"]);
    assert!(output.status.success(), "{}", stderr(&output));
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        serde_json::from_str::<Value>(line)
            .unwrap_or_else(|e| panic!("stdout line is not JSON ({e}): {line}"));
    }
}

/// A run that adopts a job SLURM already has reports the jobs it submitted
/// itself, the same number on stderr as on stdout (#67).
#[test]
fn an_adopted_job_is_not_counted_as_submitted() {
    let fake = Fake::new(&workflow(None, CHAIN));
    fake.write("in.txt", "seed");
    let first = submit(&fake, &["a.txt"]);
    assert_eq!(first.len(), 1, "{first:?}");

    let output = fake.output(&["run", "b.txt", "--executor", "slurm", "-vv"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let summary = String::from_utf8_lossy(&output.stdout).to_string();
    assert!(
        summary.contains("Submitted: 1 job(s) to slurm (0 cached, 2 total)"),
        "{summary}"
    );
    let message = stderr(&output);
    assert!(
        message.contains("DAG submitted to SLURM: 1 active jobs"),
        "stderr counts the adopted job as submitted: {message}"
    );
    assert!(
        message.contains("Submitting DAG with 1 active jobs"),
        "the executor counts the adopted job as submitted: {message}"
    );
}

/// A project whose path contains a space, end to end: quoting is in the
/// generated script, the recorded paths and `ox logs` alike (#68).
#[test]
fn a_project_path_with_a_space_runs_end_to_end() {
    let fake = Fake::in_directory(
        "p dir",
        &workflow(
            None,
            r#"[rule.a]
input = ["in file.txt"]
output = ["out dir/a.txt"]
shell = "echo copying; mkdir -p 'out dir'; cat 'in file.txt' > 'out dir/a.txt'"
"#,
        ),
    );
    fake.write("in file.txt", "seed");

    let jobs = submit(&fake, &[]);
    fake.run_job(jobs["a"]);
    let status = fake.output(&["status"]);
    assert!(status.status.success(), "{}", stderr(&status));
    assert_eq!(fake.statuses()["a"], "completed", "{:?}", fake.statuses());
    assert_eq!(
        fs::read_to_string(fake.at("out dir/a.txt")).unwrap(),
        "seed"
    );

    let logs = fake.output(&["logs", "a"]);
    assert!(logs.status.success(), "{}", stderr(&logs));
    assert!(
        String::from_utf8_lossy(&logs.stdout).contains("copying"),
        "ox logs did not read the job's output: {}",
        String::from_utf8_lossy(&logs.stdout)
    );

    let again = fake.output(&["run", "--executor", "slurm", "--json"]);
    assert!(again.status.success(), "{}", stderr(&again));
    assert!(
        reported_cached(&again.stdout, "a"),
        "the completed job was not a cache hit: {}",
        String::from_utf8_lossy(&again.stdout)
    );
    assert_eq!(fake.calls("sbatch").len(), 1, "{:?}", fake.calls("sbatch"));
}

/// SLURM requeues a job, so its script runs twice under one submission. The
/// record of the first start is what the cache compares against: unchanged
/// inputs are a cache hit (#67).
#[test]
fn a_requeued_job_is_cached_when_its_input_did_not_change() {
    let fake = requeued(false);
    require_cache_hit(&fake);
    assert_eq!(fake.calls("sbatch").len(), 1, "{:?}", fake.calls("sbatch"));
}

/// And an input changed between the two attempts is submitted again: what the
/// job recorded at its first start no longer describes the files.
#[test]
fn a_requeued_job_is_submitted_again_when_its_input_changed() {
    let fake = requeued(true);
    let again = fake.output(&["run", "--executor", "slurm", "--json"]);
    assert!(again.status.success(), "{}", stderr(&again));
    assert_eq!(summary(&again.stdout)["submitted_jobs"], 1);
    assert_eq!(fake.calls("sbatch").len(), 2, "{:?}", fake.calls("sbatch"));
}

/// A submission SLURM accepted and state.db could not record is not counted
/// among the jobs a later run would find: nothing reaches it but the `scancel`
/// the error names, and saying otherwise would send the user to a command that
/// submits the job a second time (#67).
#[test]
fn a_submission_state_db_cannot_record_is_not_counted() {
    let fake = one_rule(None);
    fake.flag("hold", true);

    let mut run = fake.spawn(&["run", "--executor", "slurm"], "run");
    assert!(
        fake.wait_for(|| !fake.calls("sbatch").is_empty()),
        "the run never reached sbatch: {}",
        fake.log("run")
    );
    // Refuse the write the run is about to make, now that SLURM has accepted
    // the job: there is no other way to lose a submission SLURM holds.
    fake.db()
        .execute_batch(
            "CREATE TRIGGER refuse_submission
             BEFORE UPDATE OF executor_submission_id ON jobs
             BEGIN SELECT RAISE(ABORT, 'refused'); END",
        )
        .unwrap();
    fake.flag("release", true);

    let status = ended(&mut run, "the run");
    let message = fake.log("run");
    assert!(!status.success(), "{message}");
    assert!(message.contains("could not be recorded"), "{message}");
    assert!(
        message.contains(&format!("scancel {FIRST_ID}")),
        "the only way to reach the job is not named: {message}"
    );
    assert!(
        !message.contains("had already been submitted"),
        "a job state.db does not hold was counted as submitted: {message}"
    );
}

/// Run one submission twice, as a requeue does, optionally changing the input
/// between the two attempts.
fn requeued(change_input: bool) -> Fake {
    let fake = one_rule(None);
    let jobs = submit(&fake, &[]);
    fake.run_job(jobs["a"]);
    if change_input {
        fake.write("in.txt", "other");
    }
    // What SLURM does to a requeued job: the same allocation starts again.
    fake.set_state(jobs["a"], "PENDING");
    fake.run_job(jobs["a"]);
    let status = fake.output(&["status"]);
    assert!(status.status.success(), "{}", stderr(&status));
    assert_eq!(fake.statuses()["a"], "completed", "{:?}", fake.statuses());
    fake
}

// --------------------------------------------------------------------------
// Cancelling a job the default targets do not select (#67)
// --------------------------------------------------------------------------

/// Submit the chain through an explicit target, then cancel under `name` and
/// check that exactly `cancelled` ends up cancelled, locally and with SLURM.
///
/// The graph is submitted for `b.txt`, which the Oxymakefile's default targets
/// do not select: with no `all` rule the default is the first rule by name,
/// `a`. Selecting by name used to rebuild that default graph, which holds `a`
/// alone — so `b` could not be named at all, and cancelling `a` left `b`
/// pending with SLURM.
fn cancelled_by_name(name: &str, cancelled: &[&str]) {
    let fake = Fake::new(&workflow(None, CHAIN));
    fake.write("in.txt", "seed");
    let jobs = submit(&fake, &["b.txt"]);
    assert_eq!(jobs.len(), 2, "{jobs:?}");

    let output = fake.output(&["cancel", name]);
    assert!(output.status.success(), "{}", stderr(&output));

    let statuses = fake.statuses();
    for job in ["a", "b"] {
        let expected = if cancelled.contains(&job) {
            ("cancelled", "CANCELLED by 1000")
        } else {
            ("pending", "PENDING")
        };
        assert_eq!(statuses[job], expected.0, "{statuses:?}");
        assert_eq!(
            fake.state(jobs[job]),
            expected.1,
            "SLURM job {} ({job}) is not as '{name}' should have left it",
            jobs[job],
        );
    }
}

/// A job state.db holds is that job, whatever the workflow's default targets:
/// the dependent of the chain is only reachable this way.
#[test]
fn a_job_outside_the_default_targets_is_cancelled_by_its_id() {
    cancelled_by_name("b", &["b"]);
}

/// The same job, named by the output it produces.
#[test]
fn a_job_outside_the_default_targets_is_cancelled_by_its_output() {
    cancelled_by_name("b.txt", &["b"]);
}

/// Cancelling a job cascades to the dependents that were submitted with it,
/// which the default graph does not hold either.
#[test]
fn cancelling_a_job_cancels_the_dependent_submitted_with_it() {
    cancelled_by_name("a", &["a", "b"]);
    cancelled_by_name("a.txt", &["a", "b"]);
}

/// The case a run against a real cluster reported: a chain submitted through
/// an explicit target while the workflow's default target is another rule
/// entirely. Neither job of the chain is in the default graph, so naming the
/// first used to answer `no job found` and leave both with the cluster.
#[test]
fn a_chain_no_default_target_selects_is_cancelled_by_name() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.aa]
output = ["aa.txt"]
shell = "echo other > aa.txt"
[rule.gen]
input = ["in.txt"]
output = ["gen.txt"]
shell = "cat in.txt > gen.txt"
[rule.sum]
input = ["gen.txt"]
output = ["sum.txt"]
shell = "cat gen.txt > sum.txt"
"#,
    ));
    fake.write("in.txt", "seed");
    let jobs = submit(&fake, &["sum.txt"]);
    assert_eq!(jobs.len(), 2, "{jobs:?}");

    let output = fake.output(&["cancel", "gen"]);
    assert!(output.status.success(), "{}", stderr(&output));

    let statuses = fake.statuses();
    for job in ["gen", "sum"] {
        assert_eq!(statuses[job], "cancelled", "{statuses:?}");
        assert_eq!(
            fake.state(jobs[job]),
            "CANCELLED by 1000",
            "SLURM job {} ({job}) was left with the cluster",
            jobs[job],
        );
    }
}

/// A name that is neither a job of state.db nor an output of this workflow
/// must say where the jobs OxyMake has are listed.
#[test]
fn a_name_that_matches_no_job_points_at_ox_status() {
    let fake = one_rule(None);
    submit(&fake, &[]);

    let output = fake.output(&["cancel", "no-such-job"]);
    assert!(!output.status.success(), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("ox status"),
        "the error must point at the command that lists the jobs: {}",
        stderr(&output),
    );
}

// --------------------------------------------------------------------------
// Issue #70: no more often than the file says
// --------------------------------------------------------------------------

/// `poll_interval` is the shortest time between two queries of one `ox`
/// process, `--follow` included. The value is larger than the interval the
/// code used to hold, so a run that honours it waits longer than that.
#[test]
fn follow_asks_no_sooner_than_the_interval_the_file_gives() {
    let fake = Fake::new(&workflow_with(None, "poll_interval = 8\n", ONE));
    fake.write("in.txt", "seed");
    // The job runs as soon as SLURM accepts it, so the first round ends the
    // run and the test waits for one interval, not two.
    fake.flag("auto_run", true);
    let output = fake.output(&["run", "--executor", "slurm", "--follow"]);
    assert!(output.status.success(), "{}", stderr(&output));
    // Counted from the submission, not from the start of the process: what
    // the loop owes the file is the time between two questions, and `ox`
    // takes a while to reach its first one.
    let submitted = *fake.times("sbatch").last().expect("nothing was submitted");
    let first = *fake
        .times("sacct")
        .first()
        .expect("--follow asked SLURM nothing");
    assert!(
        first - submitted >= 7,
        "the first query came {}s after the submission, not after the 8s the file asks for",
        first - submitted
    );
}

// --------------------------------------------------------------------------
// Issue #70: one question for all the jobs
// --------------------------------------------------------------------------

/// The job IDs one `sacct` or `squeue` call asked about, sorted.
fn asked_ids(call: &str) -> Vec<u32> {
    let mut words = call.split(' ').skip_while(|word| *word != "-j");
    let mut ids: Vec<u32> = words
        .nth(1)
        .unwrap_or_default()
        .split(',')
        .filter_map(|id| id.parse().ok())
        .collect();
    ids.sort_unstable();
    ids
}

/// A mixed run keeps `ox` alive and gives every SLURM job its own call to
/// `execute`. Those in flight at the same time share one query per round:
/// seven jobs must not make seven queries a round on a shared controller.
#[test]
fn one_query_a_round_answers_for_every_slurm_job_of_a_mixed_run() {
    // Two seconds, not the harness default of one: every job must be in
    // flight before the first round, and a loaded machine is slow to submit.
    let fake = Fake::new(&workflow_with(None, "poll_interval = 2\n", MIXED_THREE));
    let mut run = fake.spawn(
        &[
            "run",
            "a.txt",
            "b.txt",
            "c.txt",
            "--executor",
            "slurm",
            "--jobs",
            "4",
        ],
        "mixed",
    );
    let mut ids = vec![FIRST_ID, FIRST_ID + 1, FIRST_ID + 2];
    ids.sort_unstable();
    let submitted = |id: &u32| fake.at(&format!("slurm/jobs/{id}")).exists();
    assert!(
        fake.wait_for(|| ids.iter().all(submitted)),
        "the run did not submit three jobs: {}",
        fake.log("mixed")
    );
    // A round asked before the last job was submitted proves nothing: that
    // job waits for the next one, as the guide says.
    let submitted_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let rounds_after = |since: i64| -> Vec<String> {
        fake.calls("sacct")
            .into_iter()
            .zip(fake.times("sacct"))
            .filter(|(_, at)| *at > since)
            .map(|(call, _)| call)
            .collect()
    };
    // Two rounds while all three jobs wait: enough to tell a query per round
    // from a query per job.
    assert!(
        fake.wait_for(|| rounds_after(submitted_at).len() >= 2),
        "the run did not ask SLURM twice after the third job: {}",
        fake.log("mixed")
    );
    let rounds = rounds_after(submitted_at);
    for id in &ids {
        fake.run_job(*id);
    }
    let status = ended(&mut run, "the mixed run");
    assert!(status.success(), "{}", fake.log("mixed"));
    for round in &rounds {
        assert_eq!(
            asked_ids(round),
            ids,
            "a round asked about one job, not all of them: {rounds:?}"
        );
    }
}

/// A job neither `sacct` nor `squeue` knows is asked about twice before it is
/// declared lost. The rule holds per job and per round: two forgotten jobs of
/// one mixed run are lost after two queries in all, not two each.
#[test]
fn a_forgotten_job_of_a_mixed_run_is_lost_after_two_rounds() {
    let fake = Fake::new(&workflow_with(None, "poll_interval = 2\n", MIXED_TWO));
    let mut ids = vec![FIRST_ID, FIRST_ID + 1];
    ids.sort_unstable();
    // SLURM has forgotten both jobs by the time it is first asked: `sbatch`
    // accepts them and neither command answers for them afterwards.
    for id in &ids {
        fake.forget(*id);
    }
    let output = fake.output(&[
        "run",
        "a.txt",
        "b.txt",
        "--executor",
        "slurm",
        "--jobs",
        "3",
    ]);
    assert!(!output.status.success(), "{}", stderr(&output));
    let rounds = fake.calls("sacct");
    assert!(
        rounds.len() < 2 * ids.len(),
        "two rounds per job, not two in all: {rounds:?}"
    );
    for id in &ids {
        let asked = rounds
            .iter()
            .filter(|round| asked_ids(round).contains(id))
            .count();
        assert_eq!(
            asked, 2,
            "job {id} was asked about in {asked} round(s), not two: {rounds:?}"
        );
    }
}

// --------------------------------------------------------------------------
// Issue #74: the hours a run used
// --------------------------------------------------------------------------

/// `AllocTRES` of a GPU node, as Slurm 25.11.8 prints it: the typed and the
/// untyped `gres/gpu` are the same single GPU.
const GPU_TRES: &str = "billing=1,cpu=24,energy=12552,gres/gpu:h100=1,gres/gpu=1,mem=60000M,node=1";

/// The hours of a run are those of every job that ended, not only of the ones
/// that completed: a job its time limit stopped held its allocation too.
#[test]
fn a_run_adds_up_the_hours_of_the_jobs_that_ended() {
    let fake = Fake::new(&workflow(None, TWO));
    fake.write("in.txt", "seed");
    let jobs = submit(&fake, &["a.txt", "b.txt"]);
    for job in ["a", "b"] {
        fake.allocation(jobs[job], GPU_TRES, "00:17.101");
    }
    fake.run_job(jobs["a"]);
    fake.run_job(jobs["b"]);
    fake.held_for(jobs["a"], 3_600);
    fake.held_for(jobs["b"], 1_800);
    fake.set_state(jobs["b"], "TIMEOUT");

    fake.output(&["status"]);
    assert_eq!(fake.statuses()["a"], "completed");
    assert_eq!(fake.statuses()["b"], "failed");

    let run = fake.run_of("a");
    let detail = fake.output(&["history", "--run-id", &run, "--json"]);
    let rows = events(&detail.stdout);
    assert_eq!(rows.len(), 2, "{rows:?}");
    for row in &rows {
        let held = if row["job_id"] == "a" { 1.0 } else { 0.5 };
        assert_eq!(row["gpu_hours"].as_f64(), Some(held), "{row}");
        assert_eq!(row["cpu_hours"].as_f64(), Some(24.0 * held), "{row}");
        assert_eq!(row["billing_hours"].as_f64(), Some(held), "{row}");
        // TotalCPU of the allocation row already sums its steps.
        assert_eq!(row["cpu_time_ms"].as_u64(), Some(17_101), "{row}");
    }

    let totals = json(&fake.output(&["history", "--json"]).stdout);
    assert_eq!(totals["gpu_hours"].as_f64(), Some(1.5), "{totals}");
    assert_eq!(totals["cpu_hours"].as_f64(), Some(36.0), "{totals}");
    assert_eq!(totals["billing_hours"].as_f64(), Some(1.5), "{totals}");
    assert_eq!(totals["hours_unknown"].as_u64(), Some(0), "{totals}");

    let text = String::from_utf8_lossy(&fake.output(&["history"]).stdout).to_string();
    assert!(
        text.contains("used: 1.5 GPU h, 36.0 CPU h (site count: 1.5)"),
        "{text}"
    );
}

/// A job `ox cancel` stopped used its hours, and nothing else would ever ask
/// SLURM for them: its row is terminal at once. The next reading of
/// accounting completes it, and leaves its state alone.
#[test]
fn the_hours_of_a_cancelled_job_are_read_at_the_next_status() {
    let fake = one_rule(None);
    let jobs = submit(&fake, &[]);
    fake.set_state(jobs["a"], "RUNNING");
    fake.allocation(jobs["a"], GPU_TRES, "00:01:32");

    let output = fake.output(&["cancel"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let run = fake.run_of("a");
    // Accounting lags a cancellation by a few seconds, so `ox cancel` does
    // not wait for it: the row it leaves has neither node nor hours.
    let before = json(&fake.output(&["history", "--run-id", &run, "--json"]).stdout);
    assert_eq!(before["node"], Value::Null, "{before}");
    assert_eq!(before["gpu_hours"], Value::Null, "{before}");
    // A job the scheduler answered for whose figures are missing is counted,
    // so the run says how much of its bill it cannot account for.
    let unread = json(&fake.output(&["history", "--json"]).stdout);
    assert_eq!(unread["hours_unknown"].as_u64(), Some(1), "{unread}");

    fake.held_for(jobs["a"], 92);
    let asked = fake.calls("sacct").len();
    fake.output(&["status"]);
    let after = json(&fake.output(&["history", "--run-id", &run, "--json"]).stdout);
    assert_eq!(after["node"], "c1", "{after}");
    assert_eq!(after["gpu_hours"].as_f64(), Some(92.0 / 3600.0), "{after}");
    assert_eq!(
        after["cpu_hours"].as_f64(),
        Some(24.0 * 92.0 / 3600.0),
        "{after}"
    );
    assert_eq!(after["cpu_time_ms"].as_u64(), Some(92_000), "{after}");
    let totals = json(&fake.output(&["history", "--json"]).stdout);
    assert_eq!(totals["hours_unknown"].as_u64(), Some(0), "{totals}");
    // The state the cancellation recorded is not re-decided.
    assert_eq!(fake.statuses()["a"], "cancelled");
    assert_eq!(after["exit_code"], Value::Null, "{after}");

    // Read once: with its allocation known the row is no longer asked about.
    let after_first = fake.calls("sacct").len();
    assert!(after_first > asked, "status never asked accounting");
    fake.output(&["status"]);
    assert_eq!(
        fake.calls("sacct").len(),
        after_first,
        "a completed row was asked about again"
    );
}

/// A later run that submits a cancelled job again takes its `jobs` row over.
/// The hours of the attempt that was cancelled stay with the run that
/// recorded it, and the new attempt counts its own.
#[test]
fn a_cancelled_attempt_keeps_its_hours_when_the_job_runs_again() {
    let fake = Fake::new(&workflow(None, TWO));
    fake.write("in.txt", "seed");
    let jobs = submit(&fake, &["a.txt", "b.txt"]);
    let first = fake.run_of("a");
    fake.set_state(jobs["a"], "RUNNING");
    fake.allocation(jobs["a"], GPU_TRES, "00:01:32");
    let output = fake.output(&["cancel", "a"]);
    assert!(output.status.success(), "{}", stderr(&output));
    fake.held_for(jobs["a"], 92);

    let again = submit(&fake, &["a.txt"]);
    assert_ne!(again["a"], jobs["a"], "the job was not submitted again");
    let second = fake.run_of("a");
    assert_ne!(second, first);
    fake.allocation(again["a"], GPU_TRES, "00:00:10");
    fake.run_job(again["a"]);
    fake.held_for(again["a"], 3_600);
    fake.output(&["status"]);

    let cancelled = json(
        &fake
            .output(&["history", "--run-id", &first, "--json"])
            .stdout,
    );
    assert_eq!(cancelled["job_id"], "a", "{cancelled}");
    assert_eq!(cancelled["node"], "c1", "{cancelled}");
    assert_eq!(
        cancelled["gpu_hours"].as_f64(),
        Some(92.0 / 3600.0),
        "{cancelled}"
    );
    let rerun = json(
        &fake
            .output(&["history", "--run-id", &second, "--json"])
            .stdout,
    );
    assert_eq!(rerun["job_id"], "a", "{rerun}");
    assert_eq!(rerun["gpu_hours"].as_f64(), Some(1.0), "{rerun}");
}

/// The SLURM jobs of a mixed run end in the executor, not through `settle`,
/// so their CPU time reaches history but their allocation does not: their
/// hours are `null` and the run counts them in `hours_unknown`. The local
/// jobs of the same run are not counted at all.
#[test]
fn the_slurm_jobs_of_a_mixed_run_report_cpu_time_without_hours() {
    let fake = Fake::new(&workflow_with(None, "poll_interval = 1\n", MIXED_TWO));
    // The two SLURM rules take the first two IDs; the local rule takes none.
    for id in [FIRST_ID, FIRST_ID + 1] {
        fake.allocation(id, GPU_TRES, "00:00:05");
    }
    fake.flag("auto_run", true);
    let output = fake.output(&[
        "run",
        "a.txt",
        "b.txt",
        "--executor",
        "slurm",
        "--jobs",
        "3",
    ]);
    assert!(output.status.success(), "{}", stderr(&output));

    let run = fake.run_of("a");
    let rows = events(&fake.output(&["history", "--run-id", &run, "--json"]).stdout);
    assert_eq!(rows.len(), 3, "{rows:?}");
    for row in &rows {
        for key in ["cpu_hours", "gpu_hours", "billing_hours"] {
            assert_eq!(row[key], Value::Null, "{row}");
        }
    }
    for row in rows.iter().filter(|row| row["executor"] == "slurm") {
        assert_eq!(row["cpu_time_ms"].as_u64(), Some(5_000), "{row}");
    }
    let totals = json(&fake.output(&["history", "--json"]).stdout);
    assert_eq!(totals["cpu_hours"], Value::Null, "{totals}");
    assert_eq!(totals["hours_unknown"].as_u64(), Some(2), "{totals}");
}

// --------------------------------------------------------------------------
// Issue #75: a sweep of one rule becomes one SLURM job array
// --------------------------------------------------------------------------

/// A sweep over `samples`, with further `[executor.slurm]` lines of the
/// test's own. The samples are config: a run with no target expands the
/// rule's outputs from them.
fn sweep_workflow(samples: &[&str], slurm: &str, rules: &str) -> String {
    let list = samples
        .iter()
        .map(|sample| format!("{sample:?}"))
        .collect::<Vec<_>>()
        .join(", ");
    workflow_with(
        None,
        &format!("poll_interval = 1\n{slurm}"),
        &format!("[config]\nsamples = [{list}]\n{rules}"),
    )
}

/// A project whose sweep has one input file per sample.
fn sweep_project(rules: &str, samples: &[&str]) -> Fake {
    let fake = Fake::new(&sweep_workflow(samples, "", rules));
    for sample in samples {
        fake.write(&format!("in/{sample}.txt"), &format!("{sample}\n"));
    }
    fake
}

/// Run a sweep for `samples`, plus any other target the graph needs.
fn run_sweep(fake: &Fake, samples: &[&str], others: &[&str]) -> std::process::Output {
    let mut command = vec!["run".to_string()];
    command.extend(samples.iter().map(|sample| format!("out/{sample}.txt")));
    command.extend(others.iter().map(|target| (*target).to_string()));
    command.extend(["--executor".to_string(), "slurm".to_string()]);
    let borrowed: Vec<&str> = command.iter().map(String::as_str).collect();
    fake.output(&borrowed)
}

/// The script `sbatch` was given, as the fake kept it.
fn script_of(fake: &Fake, submission: &str) -> String {
    fs::read_to_string(fake.at(&format!("slurm/jobs/{submission}/script"))).unwrap()
}

/// The tasks of an array, by OxyMake job ID, as state.db holds them.
fn tasks_of(fake: &Fake, rule: &str) -> Vec<(String, String)> {
    let mut tasks: Vec<(String, String)> = fake
        .ids()
        .into_iter()
        .filter(|(job, _)| job.starts_with(&format!("{rule}-")))
        .collect();
    tasks.sort();
    tasks
}

/// Five instances of one rule are one `sbatch`, and every task keeps its own
/// identifier, directory, log, state row and cache entry.
#[test]
fn a_sweep_of_five_jobs_is_one_submission() {
    let fake = sweep_project(SWEEP, &["a", "b", "c", "d", "e"]);
    let output = run_sweep(&fake, &["a", "b", "c", "d", "e"], &[]);
    assert!(output.status.success(), "{}", stderr(&output));

    let calls = fake.calls("sbatch");
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(calls[0].contains("--parsable"), "{calls:?}");
    let tasks = tasks_of(&fake, "sweep");
    assert_eq!(tasks.len(), 5, "{tasks:?}");
    let mut named: Vec<&str> = tasks.iter().map(|(_, id)| id.as_str()).collect();
    named.sort_unstable();
    let expected: Vec<String> = (0..5).map(|index| format!("{FIRST_ID}_{index}")).collect();
    assert_eq!(named, expected, "{tasks:?}");
    // The array's script names the indexes and runs each task's own job.sh.
    let script = script_of(&fake, &format!("{FIRST_ID}_0"));
    assert!(script.contains("#SBATCH --array=0,1,2,3,4\n"), "{script}");
    assert!(script.contains("exec bash "), "{script}");
    assert!(script.contains("$SLURM_ARRAY_TASK_ID"), "{script}");

    for (_, submission) in &tasks {
        fake.run_job(submission);
    }
    let output = fake.output(&["status", "--json", "--units"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let status = json(&output.stdout);
    assert_eq!(status["jobs"]["completed"], 5, "{status}");
    assert_eq!(status["jobs"]["failed"], 0, "{status}");

    // SLURM wrote each task's log through the link, in the task's own
    // directory, where `ox logs` reads it.
    for (job, submission) in &tasks {
        let log = fake.job_dir(job).join(format!("slurm-{submission}.log"));
        assert!(log.exists(), "no log for {job} at {}", log.display());
        let output = fake.output(&["logs", job]);
        assert!(output.status.success(), "{}", stderr(&output));
    }
    for sample in ["a", "b", "c", "d", "e"] {
        assert!(fake.at(&format!("out/{sample}.txt")).exists(), "{sample}");
    }
    // The next run submits nothing and leaves every task a cache entry of
    // its own, as a job followed on its own does.
    let again = run_sweep(&fake, &["a", "b", "c", "d", "e"], &[]);
    assert!(again.status.success(), "{}", stderr(&again));
    assert_eq!(fake.calls("sbatch").len(), 1, "{:?}", fake.calls("sbatch"));
    assert_eq!(fake.cache_entries(), 5, "the tasks left no cache entries");
}

/// One task fails: the next run submits that one alone, and the others stay
/// cached.
#[test]
fn only_the_task_that_failed_is_submitted_again() {
    let fake = sweep_project(CHECKED_SWEEP, &["a", "b", "c"]);
    // The command of sample b selects no line, so it writes nothing and fails.
    fake.write("in/b.txt", "fail\n");
    let output = run_sweep(&fake, &["a", "b", "c"], &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let tasks = tasks_of(&fake, "sweep");
    assert_eq!(tasks.len(), 3, "{tasks:?}");

    let failing = tasks
        .iter()
        .find(|(job, _)| job == "sweep-b")
        .expect("the sweep has an instance for b")
        .1
        .clone();
    for (_, submission) in &tasks {
        fake.run_job(submission);
    }
    assert_eq!(fake.state(&failing), "FAILED", "{}", fake.job_log(&failing));

    let status = fake.output(&["status", "--json", "--units"]);
    assert!(status.status.success(), "{}", stderr(&status));
    let status = json(&status.stdout);
    assert_eq!(status["jobs"]["completed"], 2, "{status}");
    assert_eq!(status["jobs"]["failed"], 1, "{status}");

    fake.write("in/b.txt", "b\n");
    let again = run_sweep(&fake, &["a", "b", "c"], &[]);
    assert!(again.status.success(), "{}", stderr(&again));
    let calls = fake.calls("sbatch");
    assert_eq!(calls.len(), 2, "{calls:?}");
    let resubmitted = fake.ids()["sweep-b"].clone();
    assert_ne!(resubmitted, failing, "{resubmitted}");
    assert!(!resubmitted.contains('_'), "{resubmitted}");
    // One job alone is one `sbatch` of the job's own script, not an array of
    // one task: `--array` is a directive of the script, never a flag.
    let script = script_of(&fake, &resubmitted);
    assert!(!script.contains("--array"), "{script}");
    assert!(calls[1].trim_end().ends_with("/job.sh"), "{calls:?}");
    fake.run_job(&resubmitted);
    assert!(fake.at("out/b.txt").exists());
}

/// A task is cancelled by itself: `scancel` names the task, so the others of
/// the array keep running.
#[test]
fn cancelling_one_task_leaves_the_others() {
    let fake = sweep_project(SWEEP, &["a", "b", "c"]);
    let output = run_sweep(&fake, &["a", "b", "c"], &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let tasks = tasks_of(&fake, "sweep");

    let cancelled = fake.output(&["cancel", "sweep-b"]);
    assert!(cancelled.status.success(), "{}", stderr(&cancelled));
    let calls = fake.calls("scancel");
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(calls[0].contains(&format!("{FIRST_ID}_")), "{calls:?}");

    for (job, submission) in &tasks {
        let expected = if job == "sweep-b" {
            "CANCELLED"
        } else {
            "PENDING"
        };
        assert!(
            fake.state(submission).starts_with(expected),
            "{job} is {}",
            fake.state(submission)
        );
    }
}

/// One job and then a sweep that reads it: two submissions, the array
/// waiting for the job.
#[test]
fn one_job_then_a_sweep_is_two_submissions() {
    let fake = sweep_project(SEED_THEN_SWEEP, &["a", "b", "c", "d", "e"]);
    let output = run_sweep(&fake, &["a", "b", "c", "d", "e"], &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let calls = fake.calls("sbatch");
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert!(!calls[0].contains("--dependency"), "{calls:?}");
    assert!(
        calls[1].contains(&format!("--dependency=afterok:{FIRST_ID}")),
        "{calls:?}"
    );
    assert_eq!(tasks_of(&fake, "sweep").len(), 5);

    fake.run_job(FIRST_ID);
    for (_, submission) in tasks_of(&fake, "sweep") {
        fake.run_job(&submission);
    }
    let status = json(&fake.output(&["status", "--json", "--units"]).stdout);
    assert_eq!(status["jobs"]["completed"], 6, "{status}");
}

/// Two corresponding sweeps are two arrays paired task for task. When one
/// task of the first fails, the task of the second that waited for it is
/// cancelled, and the others run.
#[test]
fn two_corresponding_sweeps_are_two_arrays() {
    let fake = sweep_project(TWO_SWEEPS, &["a", "b", "c"]);
    // `grep -v fail` selects no line for this one: it fails without writing.
    fake.write("in/b.txt", "fail\n");
    let output = run_sweep(&fake, &["a", "b", "c"], &[]);
    assert!(output.status.success(), "{}", stderr(&output));

    let calls = fake.calls("sbatch");
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert!(
        calls[1].contains(&format!("--dependency=aftercorr:{FIRST_ID}")),
        "{calls:?}"
    );
    assert!(calls[1].contains("--kill-on-invalid-dep=yes"), "{calls:?}");
    let first = tasks_of(&fake, "first");
    let second = tasks_of(&fake, "second");
    assert_eq!(first.len(), 3, "{first:?}");
    assert_eq!(second.len(), 3, "{second:?}");
    // SLURM pairs equal indexes, so the second array took the first's.
    for ((one, first_id), (other, second_id)) in first.iter().zip(&second) {
        let index = |id: &str| id.split('_').nth(1).unwrap_or_default().to_string();
        assert_eq!(index(first_id), index(second_id), "{one} and {other}");
    }

    // `grep -v fail` writes nothing and exits 1 for sample b.
    for (_, submission) in &first {
        fake.run_job(submission);
    }
    for (job, submission) in &second {
        if job == "second-b" {
            continue;
        }
        fake.run_job(submission);
    }
    let status = json(&fake.output(&["status", "--json", "--units"]).stdout);
    let state_of = |rule: &str| {
        status["units"]
            .as_array()
            .expect("units")
            .iter()
            .filter(|unit| unit["rule"] == rule)
            .map(|unit| unit["state"].as_str().unwrap_or_default().to_string())
            .collect::<Vec<_>>()
    };
    let mut after = state_of("second");
    after.sort();
    assert_eq!(after, ["cancelled", "completed", "completed"], "{status}");
    assert_eq!(fake.statuses()["second-b"], "cancelled", "{status}");
}

/// A graph with both shapes at once: the dependent sweep pairs with the one
/// before it, and the job that reads every instance waits for each task.
#[test]
fn a_mixed_graph_gives_the_right_dependency_list() {
    let fake = sweep_project(MIXED_GRAPH, &["a", "b"]);
    let output = run_sweep(&fake, &["a", "b"], &["all.txt"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let calls = fake.calls("sbatch");
    assert_eq!(calls.len(), 3, "{calls:?}");
    let with = |needle: &str| calls.iter().filter(|call| call.contains(needle)).count();
    // Two of the three submissions are arrays: `sbatch` is given the script of
    // the array, which lives in a directory of its own.
    assert_eq!(with("/arrays/"), 2, "{calls:?}");
    assert_eq!(with(&format!("aftercorr:{FIRST_ID}")), 1, "{calls:?}");
    // `gather` reads both instances of `first`, so it names both tasks.
    assert_eq!(
        with(&format!("--dependency=afterok:{FIRST_ID}_0:{FIRST_ID}_1")),
        1,
        "{calls:?}"
    );
}

/// The task SLURM never created, because the task it corresponded to failed,
/// is cancelled as soon as it is asked about — while the other tasks of its
/// array are still queued, not once they have ended. A job SLURM holds always
/// answers for itself, so one that answers neither the queue nor accounting,
/// of an array they do know, will never exist.
#[test]
fn a_task_its_upstream_took_away_is_cancelled_while_the_array_runs() {
    let fake = sweep_project(TWO_SWEEPS, &["a", "b", "c"]);
    fake.write("in/b.txt", "fail\n");
    let output = run_sweep(&fake, &["a", "b", "c"], &[]);
    assert!(output.status.success(), "{}", stderr(&output));

    // Only the first array runs. The second keeps its tasks for a and c
    // queued, and SLURM never creates the one that waited for b.
    for (_, submission) in tasks_of(&fake, "first") {
        fake.run_job(&submission);
    }
    for round in 1..=3 {
        let status = json(&fake.output(&["status", "--json", "--units"]).stdout);
        let statuses = fake.statuses();
        // Only the upstream task that could not write its output failed; the
        // task that waited for it is cancelled, never failed and never lost.
        assert_eq!(statuses["first-b"], "failed", "round {round}: {status}");
        assert_eq!(status["jobs"]["failed"], 1, "round {round}: {status}");
        assert_eq!(statuses["second-b"], "cancelled", "round {round}: {status}");
        for job in ["second-a", "second-c"] {
            assert_eq!(statuses[job], "pending", "round {round}: {status}");
        }
    }
}

/// A staging directory whose path holds a space: the array's script, the link
/// per task and the line that runs the task's own job all quote it.
#[test]
fn an_array_runs_from_a_staging_directory_with_a_space() {
    let fake = Fake::new(&workflow_with(
        Some("my runs"),
        "poll_interval = 1\n",
        "[config]\nsamples = [\"a\", \"b\", \"c\"]\n",
    ));
    // The rules come after the config the sweep needs.
    let spec = fs::read_to_string(fake.at("Oxymakefile.toml")).unwrap();
    fs::write(fake.at("Oxymakefile.toml"), format!("{spec}{SWEEP}")).unwrap();
    for sample in ["a", "b", "c"] {
        fake.write(&format!("in/{sample}.txt"), &format!("{sample}\n"));
    }
    let output = run_sweep(&fake, &["a", "b", "c"], &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fake.calls("sbatch").len(), 1, "{:?}", fake.calls("sbatch"));

    let tasks = tasks_of(&fake, "sweep");
    assert_eq!(tasks.len(), 3, "{tasks:?}");
    for (_, submission) in &tasks {
        fake.run_job(submission);
    }
    for (job, submission) in &tasks {
        let log = fake.job_dir(job).join(format!("slurm-{submission}.log"));
        assert!(log.exists(), "no log for {job} at {}", log.display());
    }
    for sample in ["a", "b", "c"] {
        assert!(fake.at(&format!("out/{sample}.txt")).exists(), "{sample}");
    }
}

/// A task that ran is read from its own record, never as cancelled, however
/// accounting answers. It left its start and its end behind; only a task with
/// neither may be called cancelled.
#[test]
fn a_task_that_ran_is_never_read_as_cancelled() {
    for accounting in ["no_accounting", "sacct_fails_once"] {
        let fake = sweep_project(SWEEP, &["a", "b", "c"]);
        let output = run_sweep(&fake, &["a", "b", "c"], &[]);
        assert!(output.status.success(), "{}", stderr(&output));
        let tasks = tasks_of(&fake, "sweep");
        assert_eq!(tasks.len(), 3, "{tasks:?}");

        // The first task completes while the others stay queued, and it ended
        // long enough ago that SLURM no longer answers for it.
        let (job, submission) = tasks[0].clone();
        fake.run_job(&submission);
        assert_eq!(fake.state(&submission), "COMPLETED");
        fake.forget(&submission);
        fake.flag(accounting, true);

        let status = json(&fake.output(&["status", "--json", "--units"]).stdout);
        assert_eq!(fake.statuses()[&job], "completed", "{accounting}: {status}");
        assert_eq!(status["jobs"]["cancelled"], 0, "{accounting}: {status}");
        assert_eq!(status["jobs"]["failed"], 0, "{accounting}: {status}");
    }
}

/// A task whose environment cannot be entered ends before it has recorded its
/// start: only the log SLURM opened for it says that it ran. It failed, and was
/// not cancelled.
#[test]
fn a_task_that_ended_before_recording_its_start_is_read_as_failed() {
    let fake = sweep_project(
        r#"[rule.sweep]
input = ["in/{sample}.txt"]
output = ["out/{sample}.txt"]
environment = { conda = "ml" }
shell = "cat {input} > {output}"
"#,
        &["a", "b", "c"],
    );
    fake.recording_stub(
        "conda",
        "if [ \"$1\" = shell.bash ]; then echo 'conda() { return 1; }'; fi\nexit 0\n",
    );
    let output = run_sweep(&fake, &["a", "b", "c"], &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let (job, submission) = tasks_of(&fake, "sweep")[0].clone();
    fake.run_job(&submission);
    assert_eq!(fake.state(&submission), "FAILED");
    assert!(!fake.job_dir(&job).join("started").exists());
    fake.forget(&submission);
    fake.flag("no_accounting", true);

    let status = json(&fake.output(&["status", "--json", "--units"]).stdout);
    assert_eq!(fake.statuses()[&job], "failed", "{status}");
    assert_eq!(status["jobs"]["cancelled"], 0, "{status}");
}

/// An array cancelled before any of its tasks started: accounting holds one
/// row for the whole range, `36_[0-2]`, which a question about one task never
/// finds, and the queue has forgotten them. Each task is read as cancelled,
/// not as a job SLURM lost.
#[test]
fn an_array_cancelled_before_it_started_is_read_as_cancelled() {
    let fake = sweep_project(TRAIN_THEN_SWEEP, &["a", "b", "c"]);
    // The job the sweep waits for writes nothing and fails.
    fake.write("in/seed.txt", "fail\n");
    let output = run_sweep(&fake, &["a", "b", "c"], &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let tasks = tasks_of(&fake, "sweep");
    assert_eq!(tasks.len(), 3, "{tasks:?}");

    fake.run_job(FIRST_ID);
    assert_eq!(fake.state(FIRST_ID), "FAILED");
    for (_, submission) in &tasks {
        assert!(
            fake.state(submission).starts_with("CANCELLED"),
            "{submission} is {}",
            fake.state(submission)
        );
        fake.left_the_queue(submission);
    }

    let status = json(&fake.output(&["status", "--json", "--units"]).stdout);
    let statuses = fake.statuses();
    for (job, _) in &tasks {
        assert_eq!(statuses[job], "cancelled", "{job}: {status}");
    }
    assert_eq!(status["jobs"]["cancelled"], 3, "{status}");
    // Read from the row accounting holds for the range, which only a question
    // about the array, with `--array`, ever returns.
    let asked = fake.calls("sacct");
    assert!(
        asked.iter().any(|call| call.contains("--array")),
        "the array itself must be asked about: {asked:?}"
    );
}

/// A sweep the site will not take at once: every task of an array counts as a
/// job, and the array is refused whole. The message says so, and what to set
/// to submit the rule one job at a time.
#[test]
fn an_array_the_site_refuses_says_that_each_task_counts() {
    let fake = sweep_project(SWEEP, &["a", "b", "c"]);
    // Two jobs is what the site takes at once; the sweep is an array of three.
    fake.submission_limit(2);
    let output = run_sweep(&fake, &["a", "b", "c"], &[]);
    assert!(!output.status.success(), "{}", stderr(&output));
    let message = stderr(&output);
    assert!(
        message.contains("each task of an array counts"),
        "{message}"
    );
    assert!(message.contains("enabled = false"), "{message}");
    assert!(fake.submissions().is_empty(), "{:?}", fake.submissions());

    // What that setting does: one `sbatch` per job fills what the site takes,
    // and the run that follows submits the rest (#68).
    fake.write(
        "Oxymakefile.toml",
        &sweep_workflow(
            &["a", "b", "c"],
            "[executor.slurm.job_array]\nenabled = false\n",
            SWEEP,
        ),
    );
    let again = run_sweep(&fake, &["a", "b", "c"], &[]);
    assert!(!again.status.success(), "{}", stderr(&again));
    assert_eq!(fake.submissions().len(), 2, "{:?}", fake.submissions());
}

/// `[executor.slurm.job_array] enabled = false` keeps one `sbatch` per job.
#[test]
fn a_sweep_may_be_submitted_one_job_at_a_time() {
    let fake = Fake::new(&sweep_workflow(
        &["a", "b", "c"],
        "[executor.slurm.job_array]\nenabled = false\n",
        SWEEP,
    ));
    for sample in ["a", "b", "c"] {
        fake.write(&format!("in/{sample}.txt"), &format!("{sample}\n"));
    }
    let output = run_sweep(&fake, &["a", "b", "c"], &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let calls = fake.calls("sbatch");
    assert_eq!(calls.len(), 3, "{calls:?}");
    for call in &calls {
        assert!(call.trim_end().ends_with("/job.sh"), "{calls:?}");
    }
    for (_, submission) in tasks_of(&fake, "sweep") {
        let script = script_of(&fake, &submission);
        assert!(!script.contains("--array"), "{submission}: {script}");
    }
}

/// `max_concurrent` caps how many tasks of the array run at once.
#[test]
fn an_array_may_cap_how_many_tasks_run_at_once() {
    let fake = Fake::new(&sweep_workflow(
        &["a", "b", "c"],
        "[executor.slurm.job_array]\nmax_concurrent = 2\n",
        SWEEP,
    ));
    for sample in ["a", "b", "c"] {
        fake.write(&format!("in/{sample}.txt"), &format!("{sample}\n"));
    }
    let output = run_sweep(&fake, &["a", "b", "c"], &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let script = script_of(&fake, &format!("{FIRST_ID}_0"));
    assert!(script.contains("#SBATCH --array=0,1,2%2\n"), "{script}");
}

/// A value the operator got wrong stops the command, by name, before
/// anything is submitted.
#[test]
fn a_cap_that_is_no_number_of_tasks_stops_the_run() {
    let fake = Fake::new(&sweep_workflow(
        &["a"],
        "[executor.slurm.job_array]\nmax_concurrent = 0\n",
        SWEEP,
    ));
    fake.write("in/a.txt", "a\n");
    let output = run_sweep(&fake, &["a"], &[]);
    assert!(!output.status.success(), "{}", stderr(&output));
    let message = stderr(&output);
    assert!(message.contains("max_concurrent"), "{message}");
    assert!(
        fake.calls("sbatch").is_empty(),
        "{:?}",
        fake.calls("sbatch")
    );
}

/// The keys the guide once documented and the executor never read say what
/// replaces them, instead of being ignored in silence.
#[test]
fn the_keys_that_were_never_read_say_what_replaces_them() {
    let fake = Fake::new(&workflow_with(
        None,
        "poll_interval = 1\nmax_submit = 4\npoll_interval_min = 2\n",
        ONE,
    ));
    fake.write("in.txt", "seed");
    let output = fake.output(&["run", "--dry-run"]);
    let message = stderr(&output);
    assert!(message.contains("max_submit"), "{message}");
    assert!(message.contains("job_array.max_concurrent"), "{message}");
    assert!(message.contains("poll_interval_min"), "{message}");
}
