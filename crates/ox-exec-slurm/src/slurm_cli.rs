//! Wrapper functions for SLURM CLI commands (sbatch, sacct, squeue, scancel, sinfo).
//!
//! Each function spawns the corresponding SLURM command as a subprocess and
//! parses its output. In tests, these call mock scripts prepended to `$PATH`.

use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

use crate::error::SlurmError;
use crate::submission::SubmissionId;

/// What an interruption of `ox` does to its submissions.
///
/// Ctrl+C in a terminal goes to every process of the foreground group. An
/// `sbatch` it stopped may already have given SLURM the job, which only its
/// answer names. `sbatch` therefore runs in a group of its own, and whoever
/// hears the signal says here what becomes of it.
#[derive(Debug, Default)]
pub struct Interruption {
    asked: AtomicBool,
    /// Set while SLURM may have a job whose number is not recorded yet.
    submitting: AtomicBool,
    /// Locked while `sbatch` starts: [`Self::force`] neither misses one that
    /// has just started nor lets one start behind it.
    sbatch: Mutex<Sbatch>,
}

/// The `sbatch` an [`Interruption`] can stop.
#[derive(Debug, Default)]
enum Sbatch {
    #[default]
    None,
    /// The process group it runs in.
    Group(u32),
    /// `ox` is leaving, and starts no other.
    Refused,
}

/// A submission under way, until its number is recorded and this is dropped.
pub(crate) struct Submitting<'a>(&'a Interruption);

impl Drop for Submitting<'_> {
    fn drop(&mut self) {
        self.0.submitting.store(false, Ordering::SeqCst);
    }
}

impl Interruption {
    /// Submit nothing more. The job `sbatch` has is still submitted, and
    /// recorded.
    pub fn ask(&self) {
        self.asked.store(true, Ordering::SeqCst);
    }

    /// Whether the run was interrupted, for a submission to be tried again.
    pub(crate) fn asked(&self) -> bool {
        self.asked.load(Ordering::SeqCst)
    }

    /// Stop `sbatch` too. True when a submission was under way: SLURM may
    /// then have a job that nothing names.
    pub fn force(&self) -> bool {
        let sbatch = std::mem::replace(&mut *self.sbatch(), Sbatch::Refused);
        let submitting = self.submitting.load(Ordering::SeqCst);
        if let Sbatch::Group(group) = sbatch {
            let _ = std::process::Command::new("kill")
                .args(["-s", "TERM", "--", &format!("-{group}")])
                .status();
        }
        submitting
    }

    fn sbatch(&self) -> MutexGuard<'_, Sbatch> {
        self.sbatch.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Start `sbatch`, in a process group of its own.
    fn start(
        &self,
        command: &mut tokio::process::Command,
    ) -> Result<tokio::process::Child, SlurmError> {
        #[cfg(unix)]
        command.process_group(0);
        let mut sbatch = self.sbatch();
        if matches!(*sbatch, Sbatch::Refused) {
            return Err(SlurmError::Interrupted);
        }
        let child = command
            .spawn()
            .map_err(|e| SlurmError::ClusterUnreachable(format!("sbatch not found: {e}")))?;
        *sbatch = child.id().map_or(Sbatch::None, Sbatch::Group);
        Ok(child)
    }

    /// `sbatch` has ended.
    fn ended(&self) {
        let mut sbatch = self.sbatch();
        if matches!(*sbatch, Sbatch::Group(_)) {
            *sbatch = Sbatch::None;
        }
    }

    /// Begin a submission, unless the run was interrupted.
    pub(crate) fn submitting(&self) -> Option<Submitting<'_>> {
        // Said before the question is read: whoever interrupts the run after
        // the answer finds a submission under way.
        self.submitting.store(true, Ordering::SeqCst);
        let submitting = Submitting(self);
        (!self.asked()).then_some(submitting)
    }
}

/// What a submission waits for.
#[derive(Debug, Default, Clone, Copy)]
pub struct Dependencies<'a> {
    /// Submissions that must complete first, for every task of this one
    /// (`afterok:`). When one of them fails, SLURM cancels this submission;
    /// by default it would stay in the queue for ever, with reason
    /// `DependencyNeverSatisfied`.
    pub after_ok: &'a [SubmissionId],
    /// The array whose task of the same index each task of this submission
    /// waits for (`aftercorr:`). SLURM pairs equal indexes and nothing else.
    pub corresponding_array: Option<&'a str>,
}

impl Dependencies<'_> {
    fn is_empty(&self) -> bool {
        self.after_ok.is_empty() && self.corresponding_array.is_none()
    }

    /// The `--dependency` value, or nothing when there is nothing to wait
    /// for. A comma is the `and` of `sbatch`, so the two kinds combine.
    fn flag(&self) -> Option<String> {
        if self.is_empty() {
            return None;
        }
        let mut waits = Vec::new();
        if let Some(array) = self.corresponding_array {
            waits.push(format!("aftercorr:{array}"));
        }
        if !self.after_ok.is_empty() {
            waits.push(format!(
                "afterok:{}",
                self.after_ok
                    .iter()
                    .map(SubmissionId::as_str)
                    .collect::<Vec<_>>()
                    .join(":")
            ));
        }
        Some(format!("--dependency={}", waits.join(",")))
    }
}

/// Submit a job script via `sbatch --parsable` and return what SLURM
/// numbered it: a job, or the array whose tasks the script's `--array`
/// directive asks for.
pub async fn sbatch(
    script_path: &std::path::Path,
    interruption: &Interruption,
) -> Result<SubmissionId, SlurmError> {
    submit(script_path, Dependencies::default(), interruption).await
}

/// Job IDs sent in one accounting or queue query. The list is a single
/// argument, which Linux limits to 128 KiB.
const IDS_PER_QUERY: usize = 1000;

/// Accounting columns, in the order [`parse_sacct`] reads them. The name is
/// last because it alone may hold any character, the separator included.
const SACCT_FIELDS: &str =
    "JobID,State,ExitCode,MaxRSS,Elapsed,NodeList,Start,End,TotalCPU,AllocTRES,JobName";
const SACCT_COLUMNS: usize = 11;

fn join_ids(job_ids: &[SubmissionId]) -> String {
    job_ids
        .iter()
        .map(SubmissionId::as_str)
        .collect::<Vec<_>>()
        .join(",")
}

/// Query job status via `sacct`. Returns one record for each job ID.
///
/// Uses `--parsable2` format (pipe-delimited, no trailing delimiter), and
/// `--duplicates`, without which `sacct` answers with the last execution
/// alone of a job the scheduler ran more than once (#72).
pub async fn sacct(job_ids: &[SubmissionId]) -> Result<Vec<SacctRecord>, SlurmError> {
    ask_accounting(job_ids, false).await
}

/// The same, with `--array`: accounting holds one row for a whole range of
/// tasks that never started (`36_[0-4]`), and that option prints it as one
/// row per task (`sacct.1`, `_print_expanded_array_job`). Asked of the array,
/// it is how the tasks of an array cancelled before it started are read.
async fn sacct_expanded(job_ids: &[SubmissionId]) -> Result<Vec<SacctRecord>, SlurmError> {
    ask_accounting(job_ids, true).await
}

async fn ask_accounting(
    job_ids: &[SubmissionId],
    expand_arrays: bool,
) -> Result<Vec<SacctRecord>, SlurmError> {
    let mut records = Vec::new();
    for ids in job_ids.chunks(IDS_PER_QUERY) {
        let mut command = tokio::process::Command::new("sacct");
        if expand_arrays {
            command.arg("--array");
        }
        let output = command
            .args([
                "-j",
                &join_ids(ids),
                "--duplicates",
                "--parsable2",
                "--noheader",
                "-o",
                SACCT_FIELDS,
            ])
            // Start and End as seconds since the epoch, whatever the site's
            // time zone and default format.
            .env("SLURM_TIME_FORMAT", "%s")
            .output()
            .await
            .map_err(|e| SlurmError::ClusterUnreachable(format!("sacct not found: {e}")))?;

        if !output.status.success() {
            // sacct may not be available — caller should fall back to squeue.
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(SlurmError::ParseError(format!("sacct failed: {stderr}")));
        }
        records.extend(parse_sacct(&String::from_utf8_lossy(&output.stdout)));
    }
    Ok(records)
}

/// Current state of each of `job_ids`: from accounting, and from the queue
/// for the jobs accounting does not list (just submitted, or no accounting).
///
/// A job absent from the result is in neither. An error means the queue could
/// not be read, so nothing may be concluded about the absent jobs.
pub async fn observe(
    job_ids: &[SubmissionId],
) -> Result<std::collections::HashMap<SubmissionId, SacctRecord>, SlurmError> {
    let mut jobs: std::collections::HashMap<SubmissionId, SacctRecord> = sacct(job_ids)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|record| (record.job_id.clone(), record))
        .collect();
    // Accounting has the final state of a job from its time limit on, while
    // the script still has until `KillWait` to call `scontrol requeue`, and
    // SLURM requeues a NODE_FAIL of its own accord. A job settled as failed
    // from accounting alone would be submitted again by the next run, beside
    // the one SLURM is about to start. So the queue is asked about the jobs
    // accounting does not list, and about every job it calls finished
    // otherwise than COMPLETED (#72).
    let ask: Vec<SubmissionId> = job_ids
        .iter()
        .filter(|id| match jobs.get(*id) {
            None => true,
            Some(record) => {
                crate::status_parser::is_terminal(&record.state)
                    && crate::status_parser::state_name(&record.state) != "COMPLETED"
            }
        })
        .cloned()
        .collect();
    let answered = squeue(&ask).await?;
    // A task of an array that neither answered for: an array cancelled before
    // its tasks started holds one accounting row for the whole range,
    // `36_[0-4]|CANCELLED`, and a question about `36_1` never finds it — that
    // query pairs an array identifier with a task identifier, and the range
    // row has no task identifier of its own
    // (`as_mysql_jobacct_process.c`). A question about the array does find
    // it, and `--array` prints it as one row per task.
    let missing: Vec<SubmissionId> = ask
        .iter()
        .filter(|id| id.task().is_some() && !answered.contains_key(id) && !jobs.contains_key(id))
        .cloned()
        .collect();
    for (id, state) in answered {
        match jobs.get_mut(&id) {
            // `squeue` prints COMPLETING for TIMEOUT|COMPLETING: a job still
            // completing has not finished, whatever accounting already says,
            // and a terminal answer adds nothing to the record accounting
            // gave.
            Some(record) => {
                if !crate::status_parser::is_terminal(&state) {
                    record.state = state;
                }
            }
            // A site without accounting has the queue for its only source:
            // its answer is the job's state, terminal or not.
            None => {
                jobs.insert(id.clone(), SacctRecord::from_state(id, state));
            }
        }
    }
    if !missing.is_empty() {
        let arrays: std::collections::BTreeSet<SubmissionId> = missing
            .iter()
            .filter_map(|id| SubmissionId::parse(id.task()?.0))
            .collect();
        let arrays: Vec<SubmissionId> = arrays.into_iter().collect();
        for record in sacct_expanded(&arrays).await.unwrap_or_default() {
            if missing.contains(&record.job_id) {
                jobs.entry(record.job_id.clone()).or_insert(record);
            }
        }
    }
    Ok(jobs)
}

/// Preserve allocation state/timing and attach the largest step observation.
///
/// A row of another shape is skipped: a whole range of tasks (`12_[3-5]`,
/// which accounting holds for the tasks of an array that never started) and a
/// heterogeneous component (`12+0`) are no submission OxyMake tracks, and
/// must not hide the others. [`sacct_expanded`] is how the tasks of a range
/// are read.
///
/// A job requeued after its time limit, a node failure or a preemption has
/// one allocation row per execution, oldest first
/// (`as_mysql_jobacct_process.c`, SLURM 25.11): [`merge_executions`] makes
/// one record of them.
fn parse_sacct(stdout: &str) -> Vec<SacctRecord> {
    let mut jobs: Vec<Vec<Execution>> = Vec::new();
    let mut position = std::collections::HashMap::<SubmissionId, usize>::new();
    let mut step_peaks = std::collections::HashMap::<(SubmissionId, usize), u64>::new();

    for line in stdout.lines() {
        let fields: Vec<&str> = line.splitn(SACCT_COLUMNS, '|').collect();
        if fields.len() < 6 {
            continue;
        }

        // MaxRSS normally lives on steps, while status belongs to the allocation.
        // Collect independently so row order does not affect the observation.
        if let Some((allocation, _step)) = fields[0].split_once('.') {
            if let (Some(job_id), Some(bytes)) =
                (SubmissionId::parse(allocation), parse_max_rss(fields[3]))
            {
                // The steps of an execution come with its allocation row.
                let execution = position
                    .get(&job_id)
                    .map_or(0, |job| jobs[*job].len().saturating_sub(1));
                step_peaks
                    .entry((job_id, execution))
                    .and_modify(|peak| *peak = (*peak).max(bytes))
                    .or_insert(bytes);
            }
            continue;
        }

        let Some(job_id) = SubmissionId::parse(fields[0]) else {
            continue;
        };
        let seconds = |column: usize| fields.get(column).and_then(|value| value.parse().ok());
        let column = |index: usize| fields.get(index).copied().unwrap_or_default();
        let record = SacctRecord {
            job_id: job_id.clone(),
            state: fields[1].to_string(),
            exit_code: parse_exit_code(fields[2]),
            peak_memory_bytes: parse_max_rss(fields[3]),
            elapsed: parse_elapsed(fields[4]),
            node: fields[5].to_string(),
            first_started_at: seconds(6),
            started_at: seconds(6),
            ended_at: seconds(7),
            // The allocation row already sums the CPU time of its steps. A
            // sum of exactly zero is accounting measuring nothing, as a
            // `MaxRSS` of zero is: a job that ran reports milliseconds.
            cpu_time: parse_elapsed(column(8)).filter(|cpu| !cpu.is_zero()),
            allocated: parse_alloc_tres(column(9)),
            executions: Some(1),
        };
        let job = *position.entry(job_id.clone()).or_insert_with(|| {
            jobs.push(Vec::new());
            jobs.len() - 1
        });
        jobs[job].push(Execution {
            name: column(10).to_string(),
            record,
        });
    }

    jobs.into_iter()
        .filter_map(|mut executions| {
            for (index, execution) in executions.iter_mut().enumerate() {
                let record = &mut execution.record;
                let steps = step_peaks.get(&(record.job_id.clone(), index)).copied();
                record.peak_memory_bytes = record.peak_memory_bytes.max(steps);
            }
            merge_executions(executions)
        })
        .collect()
}

/// One allocation row of `sacct`: one execution of a job.
struct Execution {
    name: String,
    record: SacctRecord,
}

/// One record for a job SLURM ran more than once, from its rows, oldest first
/// (#72).
///
/// Every execution used its hours, so the time held and the CPU time are
/// sums, and the memory is the highest peak. The state, the exit code and the
/// end are those of the last row, which is the job as it stands. The node and
/// the allocated counts come from the last execution that had a node: a job
/// cancelled while it waited to run again has a last row without either, and
/// used the hours of the executions before it all the same.
///
/// A row with another name is another job: `--duplicates` also lists those a
/// controller gave the same id to before its numbers started again.
fn merge_executions(mut rows: Vec<Execution>) -> Option<SacctRecord> {
    let Execution { name, record: last } = rows.pop()?;
    let ran: Vec<&SacctRecord> = rows
        .iter()
        .filter(|row| row.name == name)
        .map(|row| &row.record)
        .chain(std::iter::once(&last))
        .filter(|record| record.assigned_node().is_some())
        .collect();
    let (Some(first), Some(latest)) = (ran.first(), ran.last()) else {
        return Some(SacctRecord {
            executions: Some(0),
            ..last
        });
    };
    let total = |figure: fn(&SacctRecord) -> Option<std::time::Duration>| {
        ran.iter()
            .filter_map(|record| figure(record))
            .reduce(std::time::Duration::saturating_add)
    };
    Some(SacctRecord {
        peak_memory_bytes: ran
            .iter()
            .filter_map(|record| record.peak_memory_bytes)
            .max(),
        elapsed: total(|record| record.elapsed),
        node: latest.node.clone(),
        first_started_at: first.started_at,
        cpu_time: total(|record| record.cpu_time),
        allocated: latest.allocated,
        executions: u32::try_from(ran.len()).ok(),
        ..last.clone()
    })
}

/// Query job states via `squeue`, for the jobs accounting does not list.
///
/// `-t all` includes jobs that ended less than `MinJobAge` ago, the only
/// source of their final state on a cluster without accounting. `-r` asks
/// for one line per task of an array: without it `%i` is the range still
/// pending (`36_[0-4]`), which is no submission. A job absent from the
/// result has left the queue; a controller that does not answer is an error,
/// not an empty queue.
pub async fn squeue(
    job_ids: &[SubmissionId],
) -> Result<std::collections::HashMap<SubmissionId, String>, SlurmError> {
    let mut states = std::collections::HashMap::new();
    for ids in job_ids.chunks(IDS_PER_QUERY) {
        let output = tokio::process::Command::new("squeue")
            .args(["-j", &join_ids(ids), "-h", "-r", "-t", "all", "-o", "%i|%T"])
            .output()
            .await
            .map_err(|e| SlurmError::ClusterUnreachable(format!("squeue not found: {e}")))?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            // Asked about a single job it no longer knows, squeue fails.
            if stderr.contains("Invalid job id") {
                continue;
            }
            return Err(SlurmError::ClusterUnreachable(format!(
                "squeue failed: {}",
                stderr.trim()
            )));
        }
        states.extend(
            String::from_utf8_lossy(&output.stdout)
                .lines()
                .filter_map(|line| {
                    let (id, state) = line.trim().split_once('|')?;
                    Some((SubmissionId::parse(id)?, state.to_string()))
                }),
        );
    }
    Ok(states)
}

/// Submit a job script via `sbatch --parsable`, with what it waits for.
///
/// Returns what SLURM numbered: the job, or the array whose tasks the
/// script's `--array` directive asks for. The tasks of that array are
/// `<array>_<index>`, which [`SubmissionId::of_task`] builds.
pub async fn submit(
    script_path: &std::path::Path,
    deps: Dependencies<'_>,
    interruption: &Interruption,
) -> Result<SubmissionId, SlurmError> {
    let mut cmd = tokio::process::Command::new("sbatch");
    cmd.arg("--parsable");

    if let Some(flag) = deps.flag() {
        cmd.arg(flag);
        cmd.arg("--kill-on-invalid-dep=yes");
    }

    cmd.arg(script_path)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let output = interruption.start(&mut cmd)?.wait_with_output().await;
    interruption.ended();
    let output = output?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(SlurmError::SubmitFailed(stderr.trim().to_string()));
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    // sbatch --parsable output: "12345" or "12345;cluster_name"
    let id = stdout.trim().split(';').next().unwrap_or("");
    SubmissionId::parse(id)
        .ok_or_else(|| SlurmError::ParseError(format!("invalid sbatch output: {stdout}")))
}

/// The longest array the site takes, from `scontrol show config`.
///
/// `MaxArraySize` bounds the index of a task, which must stay below it
/// (`sbatch(1)`), so it bounds the length of an array numbered from zero.
/// A controller that cannot be read leaves SLURM's own default, and a
/// submission too long for the site is refused by `sbatch`, not silently
/// cut.
pub async fn max_array_size() -> Option<usize> {
    let output = tokio::process::Command::new("scontrol")
        .args(["show", "config"])
        .output()
        .await
        .ok()?;
    if !output.status.success() {
        return None;
    }
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .find_map(|line| {
            let (key, value) = line.split_once('=')?;
            (key.trim() == "MaxArraySize").then(|| value.trim().parse().ok())?
        })
        .filter(|size| *size > 0)
}

/// Cancel jobs via `scancel`. Jobs that have already ended are not an error.
pub async fn scancel(job_ids: &[SubmissionId]) -> Result<(), SlurmError> {
    for ids in job_ids.chunks(IDS_PER_QUERY) {
        let output = tokio::process::Command::new("scancel")
            .args(ids.iter().map(SubmissionId::as_str))
            .output()
            .await
            .map_err(|e| SlurmError::ClusterUnreachable(format!("scancel not found: {e}")))?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let refused: Vec<&str> = stderr
                .lines()
                .filter(|line| !line.trim().is_empty())
                .filter(|line| !line.contains("Invalid job id") && !line.contains("completed"))
                .collect();
            if !refused.is_empty() {
                return Err(SlurmError::CancelFailed(refused.join("; ")));
            }
            if stderr.trim().is_empty() {
                return Err(SlurmError::CancelFailed(output.status.to_string()));
            }
        }
    }
    Ok(())
}

/// Verify SLURM is reachable by running `sinfo --version`.
pub async fn check_slurm_available() -> Result<String, SlurmError> {
    let output = tokio::process::Command::new("sinfo")
        .arg("--version")
        .output()
        .await
        .map_err(|e| SlurmError::ClusterUnreachable(format!("sinfo not found: {e}")))?;

    if !output.status.success() {
        return Err(SlurmError::ClusterUnreachable(
            "sinfo --version failed".into(),
        ));
    }

    let version = String::from_utf8_lossy(&output.stdout).trim().to_string();
    Ok(version)
}

/// What SLURM allocated to a job, read from `AllocTRES`.
///
/// Each count is absent when accounting does not report it: a job read from
/// the queue or from `slurmrestd` has none of them, and a figure nobody
/// measured is not a figure of zero.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AllocatedResources {
    /// Hardware threads where the site counts threads, cores where it counts
    /// cores: `ox` cannot know a site's ratio.
    pub cpus: Option<u64>,
    /// GPUs of every type together.
    pub gpus: Option<u64>,
    /// What the site charges the allocation for, in its own unit.
    pub billing: Option<u64>,
}

/// What SLURM says about one job, over every execution it had.
#[derive(Debug, Clone)]
pub struct SacctRecord {
    pub job_id: SubmissionId,
    pub state: String,
    pub exit_code: i32,
    pub peak_memory_bytes: Option<u64>,
    /// How long the job held its allocation, summed over its executions.
    /// Absent when the source does not report it (`squeue`, REST).
    pub elapsed: Option<std::time::Duration>,
    /// As SLURM prints it; [`SacctRecord::assigned_node`] is a node or nothing.
    pub node: String,
    /// When the job first started, in seconds since the epoch.
    pub first_started_at: Option<u64>,
    /// Start and end of the last execution. Absent until they happen, and
    /// when the source does not report them.
    pub started_at: Option<u64>,
    pub ended_at: Option<u64>,
    /// `TotalCPU`: user + system time over every step of every execution.
    /// Absent when the source does not report it.
    pub cpu_time: Option<std::time::Duration>,
    /// The counts of the last execution that had an allocation.
    pub allocated: AllocatedResources,
    /// How many times the scheduler ran the job: 0 for one cancelled before
    /// it started, more than 1 for one requeued after its time limit, a node
    /// failure or a preemption. Absent when the source does not report it.
    pub executions: Option<u32>,
}

impl SacctRecord {
    /// A record for a job whose state alone is known.
    pub(crate) fn from_state(job_id: SubmissionId, state: String) -> Self {
        let exit_code = i32::from(crate::status_parser::state_name(&state) != "COMPLETED");
        Self {
            job_id,
            state,
            exit_code,
            peak_memory_bytes: None,
            elapsed: None,
            node: String::new(),
            first_started_at: None,
            started_at: None,
            ended_at: None,
            cpu_time: None,
            allocated: AllocatedResources::default(),
            executions: None,
        }
    }

    /// The node the job ran on. What `sacct` prints for a job that never
    /// reached one, because of a cancellation or of a failed dependency, is
    /// not a node.
    pub fn assigned_node(&self) -> Option<&str> {
        (!self.node.is_empty() && self.node != "None assigned").then_some(self.node.as_str())
    }

    /// The record of a job SLURM no longer knows, from what the job wrote.
    pub fn from_end(job_id: SubmissionId, end: &crate::job_trace::JobEnd) -> Self {
        let state = if end.exit_code == 0 {
            "COMPLETED"
        } else {
            "FAILED"
        };
        Self {
            exit_code: end.exit_code,
            elapsed: end
                .started_at
                .map(|start| std::time::Duration::from_secs(end.ended_at.saturating_sub(start))),
            first_started_at: end.started_at,
            started_at: end.started_at,
            ended_at: Some(end.ended_at),
            executions: end.attempt,
            ..Self::from_state(job_id, state.into())
        }
    }
}

/// Parse sacct exit code format "exit:signal" → exit code integer.
fn parse_exit_code(s: &str) -> i32 {
    s.split(':')
        .next()
        .and_then(|c| c.parse::<i32>().ok())
        .unwrap_or(-1)
}

/// Parse sacct MaxRSS format (e.g., "1024K", "1536.50M", "2G") → bytes.
/// Zero is absent: disabled accounting or a step ending before the first sample
/// can report zero without measuring its peak. Positive sub-MiB values survive.
fn parse_max_rss(s: &str) -> Option<u64> {
    let s = s.trim();
    let (number, power) = match s.char_indices().last()? {
        (end, 'K') => (&s[..end], 1),
        (end, 'M') => (&s[..end], 2),
        (end, 'G') => (&s[..end], 3),
        (end, 'T') => (&s[..end], 4),
        _ => (s, 0), // Assume bytes
    };
    // f64 is exact up to 8 PiB, far above a node's memory.
    let bytes = number.parse::<f64>().ok()? * 1024f64.powi(power);
    (bytes.is_finite() && bytes >= 1.0).then_some(bytes.round() as u64)
}

/// Parse a sacct duration, `[DD-[HH:]]MM:SS[.mmm]` → Duration.
///
/// `Elapsed` is whole seconds; `TotalCPU` carries milliseconds while it is
/// under a minute (`00:17.101`) and drops them above (`1-02:03:04`).
fn parse_elapsed(s: &str) -> Option<std::time::Duration> {
    let (whole, millis) = match s.trim().split_once('.') {
        Some((whole, fraction)) if (1..=3).contains(&fraction.len()) => (
            whole,
            fraction.parse::<u64>().ok()? * 10u64.pow(3 - fraction.len() as u32),
        ),
        Some(_) => return None,
        None => (s.trim(), 0),
    };
    let (days, time) = match whole.split_once('-') {
        Some((days, time)) => (days.parse::<u64>().ok()?, time),
        None => (0, whole),
    };
    let mut seconds: u64 = 0;
    for part in time.split(':') {
        seconds = seconds
            .checked_mul(60)?
            .checked_add(part.parse::<u64>().ok()?)?;
    }
    let seconds = seconds.checked_add(days.checked_mul(86_400)?)?;
    Some(std::time::Duration::from_millis(
        seconds.checked_mul(1_000)?.checked_add(millis)?,
    ))
}

/// Parse sacct `AllocTRES`, e.g.
/// `billing=1,cpu=24,energy=12552,gres/gpu:h100=1,gres/gpu=1,mem=60000M,node=1`.
///
/// A column that names resources but no GPU is a job that was allocated none,
/// which is known and zero. An empty column is an allocation accounting never
/// recorded, and leaves every count absent.
fn parse_alloc_tres(s: &str) -> AllocatedResources {
    let s = s.trim();
    if s.is_empty() {
        return AllocatedResources::default();
    }
    let mut allocated = AllocatedResources::default();
    // `gres/gpu=N` is the total and `gres/gpu:<type>=N` the same GPUs by
    // type, so a site that prints both must not count them twice; a site that
    // prints only types has its types summed. No `gres/gpu` key at all is a
    // job allocated none, which is known and zero, while a count that cannot
    // be read leaves the figure unknown.
    let (mut total_seen, mut total) = (false, None);
    let (mut typed_seen, mut typed) = (false, Some(0));
    for item in s.split(',') {
        let Some((key, value)) = item.split_once('=') else {
            continue;
        };
        let count = value.trim().parse::<u64>().ok();
        match key.trim() {
            "cpu" => allocated.cpus = count,
            "billing" => allocated.billing = count,
            "gres/gpu" => (total_seen, total) = (true, count),
            typed_key if typed_key.starts_with("gres/gpu:") => {
                typed_seen = true;
                typed = typed.zip(count).map(|(sum, count)| sum + count);
            }
            _ => {}
        }
    }
    allocated.gpus = match (total_seen, typed_seen) {
        (true, _) => total,
        (false, true) => typed,
        (false, false) => Some(0),
    };
    allocated
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn id(text: &str) -> SubmissionId {
        SubmissionId::parse(text).unwrap()
    }

    /// A submission is under way until its number is recorded, and none begins
    /// once the run is interrupted.
    #[test]
    fn no_submission_begins_after_an_interruption() {
        let interruption = Interruption::default();
        let submitting = interruption.submitting();
        assert!(submitting.is_some());
        assert!(interruption.force(), "its number is not recorded yet");
        drop(submitting);
        assert!(!interruption.force());

        interruption.ask();
        assert!(interruption.submitting().is_none());
        assert!(!interruption.force());
    }

    /// An `ox` that leaves stops the `sbatch` it started, and starts no other:
    /// a submission may be anywhere between its beginning and its `sbatch`.
    #[tokio::test]
    async fn no_sbatch_outlives_ox() {
        let sbatch = || {
            let mut command = tokio::process::Command::new("sleep");
            command.arg("60").kill_on_drop(true);
            command
        };
        let interruption = Interruption::default();
        let mut started = interruption.start(&mut sbatch()).unwrap();
        interruption.force();
        let status = tokio::time::timeout(Duration::from_secs(20), started.wait()).await;
        assert!(!status.expect("still running").unwrap().success());
        for _ in 0..2 {
            assert!(matches!(
                interruption.start(&mut sbatch()),
                Err(SlurmError::Interrupted)
            ));
            // What ends late does not open the door again.
            interruption.ended();
        }
    }

    /// `--dependency` carries both kinds at once: a comma is the `and` of
    /// `sbatch` (`_parse_dependency_sep`, SLURM 25.11), and a task is named
    /// as SLURM prints it.
    #[test]
    fn a_submission_waits_for_jobs_tasks_and_a_corresponding_array() {
        assert_eq!(Dependencies::default().flag(), None);
        assert_eq!(
            Dependencies {
                after_ok: &[id("12"), id("36_1")],
                corresponding_array: None,
            }
            .flag()
            .as_deref(),
            Some("--dependency=afterok:12:36_1")
        );
        assert_eq!(
            Dependencies {
                after_ok: &[],
                corresponding_array: Some("36"),
            }
            .flag()
            .as_deref(),
            Some("--dependency=aftercorr:36")
        );
        assert_eq!(
            Dependencies {
                after_ok: &[id("12")],
                corresponding_array: Some("36"),
            }
            .flag()
            .as_deref(),
            Some("--dependency=aftercorr:36,afterok:12")
        );
    }

    #[test]
    fn a_query_names_every_submission_as_slurm_prints_it() {
        assert_eq!(join_ids(&[id("12"), id("36_1")]), "12,36_1");
    }

    /// Columns as Slurm 25.11 prints them with `SLURM_TIME_FORMAT=%s`.
    #[test]
    fn record_carries_node_start_and_end() {
        let records = parse_sacct(
            "42|TIMEOUT|0:0||1-00:20:22|r1i2n5|1798093021|1798180643\n\
             42.batch|FAILED|124:0|970252K|00:23:02|r1i2n5|1798093021|1798094403\n\
             43|RUNNING|0:0||00:01:00|r1i2n6|1798093021|Unknown\n\
             44|CANCELLED by 1000|0:0||00:00:00|None assigned|None|1798093021",
        );
        assert_eq!(records.len(), 3);
        assert_eq!(records[0].node, "r1i2n5");
        assert_eq!(records[0].elapsed, Some(Duration::from_secs(87_622)));
        assert_eq!(records[0].started_at, Some(1_798_093_021));
        assert_eq!(records[0].ended_at, Some(1_798_180_643));
        assert_eq!(records[1].ended_at, None, "still running");
        assert_eq!(records[2].started_at, None, "never started");
    }

    /// A task of an array is a submission like any other; the range of an
    /// array still pending and a heterogeneous component are not, and one
    /// foreign row must not hide the state of every other job.
    #[test]
    fn a_task_is_read_and_every_other_shape_is_skipped() {
        let records = parse_sacct(
            "41_3|COMPLETED|0:0||00:00:01|c1\n\
             41_3.batch|COMPLETED|0:0|700K|00:00:01|c1\n\
             41_[4-9]|PENDING|0:0||00:00:00|None assigned\n\
             40+0|COMPLETED|0:0||00:00:01|c1\n\
             42|COMPLETED|0:0||00:00:03|c1",
        );
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].job_id.as_str(), "41_3");
        // The step row of a task carries its peak memory, as for a job.
        assert_eq!(records[0].peak_memory_bytes, Some(700 * 1024));
        assert_eq!(records[1].job_id.as_str(), "42");
    }

    #[test]
    fn step_memory_is_grouped_by_allocation_independent_of_order() {
        let records = parse_sacct(
            "43.batch|COMPLETED|0:0|2M|00:00:01|c2\n\
             42.0|FAILED|7:0|1500K|00:00:01|c1\n\
             42|RUNNING|0:0||00:00:03|c1\n\
             43|COMPLETED|0:0||00:00:04|c2\n\
             42.batch|COMPLETED|0:0|512K|00:00:02|c1\n\
             42.extern|COMPLETED|0:0|0|00:00:03|c1\n\
             99.batch|COMPLETED|0:0|9G|00:00:01|c9",
        );
        assert_eq!(
            records.len(),
            2,
            "steps alone must not invent allocation status"
        );
        assert_eq!(records[0].job_id.as_str(), "42");
        assert_eq!(records[0].state, "RUNNING");
        assert_eq!(records[0].exit_code, 0);
        assert_eq!(records[0].elapsed, Some(Duration::from_secs(3)));
        assert_eq!(records[0].peak_memory_bytes, Some(1500 * 1024));
        assert_eq!(records[1].job_id.as_str(), "43");
        assert_eq!(records[1].peak_memory_bytes, Some(2 * 1024 * 1024));
    }

    /// A job its time limit stopped twice, then cancelled while it waited to
    /// run again: the hours of both executions, on the node and with the
    /// counts of the last one that ran, and the state of the job as it stands.
    #[test]
    fn the_executions_of_a_job_add_up_to_one_record() {
        let tres = "billing=1,cpu=24,gres/gpu=1,node=1";
        let rows = [
            format!("9|TIMEOUT|0:0||00:02:10|c1|1000|1130|00:10.500|{tres}|ox_train_s01"),
            "9.batch|CANCELLED|0:15|900K|00:02:10|c1|1000|1130|00:10.500||batch".into(),
            format!("9|TIMEOUT|0:0||00:02:20|c2|1300|1440|00:20.000|{tres}|ox_train_s01"),
            "9.batch|CANCELLED|0:15|400K|00:02:20|c2|1300|1440|00:20.000||batch".into(),
            "9|CANCELLED by 1000|0:0||00:00:00|None assigned|None|1500|00:00:00||ox_train_s01"
                .into(),
        ];
        let records = parse_sacct(&rows.join("\n"));
        assert_eq!(records.len(), 1, "{records:?}");
        let job = &records[0];
        assert_eq!(job.executions, Some(2), "the third never started");
        assert_eq!(job.state, "CANCELLED by 1000");
        assert_eq!(job.elapsed, Some(Duration::from_secs(270)));
        assert_eq!(job.cpu_time, Some(Duration::from_millis(30_500)));
        assert_eq!(job.peak_memory_bytes, Some(900 * 1024));
        assert_eq!(job.assigned_node(), Some("c2"));
        assert_eq!(job.allocated.cpus, Some(24));
        assert_eq!(job.first_started_at, Some(1000));
        assert_eq!(job.started_at, None, "the last execution never started");
        assert_eq!(job.ended_at, Some(1500));
    }

    /// While SLURM runs the job again, its state is that of the execution in
    /// progress and not the end of the one before.
    #[test]
    fn a_job_running_again_is_not_read_as_its_earlier_execution() {
        let records = parse_sacct(
            "9|REQUEUED|0:0||00:02:10|c1|1000|1130|00:10.500||ox_a_a\n\
             9|RUNNING|0:0||00:00:05|c1|1300|Unknown|00:00:00||ox_a_a",
        );
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(records[0].state, "RUNNING");
        assert_eq!(records[0].started_at, Some(1300));
        assert_eq!(records[0].first_started_at, Some(1000));
        assert_eq!(records[0].ended_at, None);
        assert_eq!(records[0].executions, Some(2));
    }

    /// A controller whose numbers started again gave the same id to another
    /// job before: that one is not an execution of ours. A name may hold the
    /// separator.
    #[test]
    fn a_row_of_another_job_with_the_same_id_is_not_an_execution() {
        let records = parse_sacct(
            "9|COMPLETED|0:0||10:00:00|c7|10|36010|01:00:00|cpu=64,node=1|someone_else\n\
             9.batch|COMPLETED|0:0|8G|10:00:00|c7|10|36010|01:00:00||batch\n\
             9|COMPLETED|0:0||00:00:04|c1|1000|1004|00:01.000|cpu=2,node=1|ox_a_x|y\n\
             9.batch|COMPLETED|0:0|2M|00:00:04|c1|1000|1004|00:01.000||batch",
        );
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(records[0].executions, Some(1));
        assert_eq!(records[0].elapsed, Some(Duration::from_secs(4)));
        assert_eq!(records[0].allocated.cpus, Some(2));
        assert_eq!(records[0].peak_memory_bytes, Some(2 * 1024 * 1024));
        assert_eq!(records[0].first_started_at, Some(1000));
    }

    #[test]
    fn a_job_cancelled_before_it_started_had_no_execution() {
        let records = parse_sacct(
            "9|CANCELLED by 1000|0:0||00:00:00|None assigned|None|1500|00:00:00||ox_a_a",
        );
        assert_eq!(records[0].executions, Some(0));
        assert_eq!(records[0].elapsed, Some(Duration::ZERO));
        assert_eq!(records[0].assigned_node(), None);
    }

    #[test]
    fn parse_exit_code_success() {
        assert_eq!(parse_exit_code("0:0"), 0);
    }

    #[test]
    fn parse_exit_code_failure() {
        assert_eq!(parse_exit_code("1:0"), 1);
        assert_eq!(parse_exit_code("137:9"), 137);
    }

    #[test]
    fn parse_max_rss_kilobytes() {
        assert_eq!(parse_max_rss("1024K"), Some(1024 * 1024));
    }

    #[test]
    fn parse_max_rss_megabytes() {
        assert_eq!(parse_max_rss("512M"), Some(512 * 1024 * 1024));
    }

    #[test]
    fn parse_max_rss_zero_is_unavailable() {
        for value in ["0", "0K", "0M", "0G"] {
            assert_eq!(parse_max_rss(value), None, "{value}");
        }
        assert_eq!(parse_max_rss("1"), Some(1));
    }

    #[test]
    fn parse_max_rss_empty() {
        assert_eq!(parse_max_rss(""), None);
    }

    #[test]
    fn parse_max_rss_decimal() {
        assert_eq!(parse_max_rss("1.50G"), Some(1536 * 1024 * 1024));
        assert_eq!(parse_max_rss("1536.50M"), Some(1_611_137_024));
        assert_eq!(parse_max_rss("0.00M"), None);
        for value in ["K", "x", "nan", "infM", "-1K"] {
            assert_eq!(parse_max_rss(value), None, "{value}");
        }
    }

    /// The two accounting rows of the issue, read on Slurm 25.11.8: a GPU job
    /// and a job of one core, in the column order of [`SACCT_FIELDS`]. The
    /// typed and untyped `gres/gpu` of one job are one GPU, not two.
    #[test]
    fn allocation_rows_of_a_real_site_give_cpu_time_and_resources() {
        let gpu = "billing=1,cpu=24,energy=12552,gres/gpu:h100=1,gres/gpu=1,mem=60000M,node=1";
        let core = "billing=1,cpu=2,energy=19593,mem=4000M,node=1";
        let rows = [
            format!("2188713|COMPLETED|0:0||00:00:29|r1i2n5|1798093021|1798093050|00:17.101|{gpu}"),
            format!(
                "2188713.batch|COMPLETED|0:0|3092K|00:00:29|r1i2n5|1798093021|1798093050|00:17.101|{gpu}"
            ),
            format!(
                "2188713.extern|COMPLETED|0:0||00:00:29|r1i2n5|1798093021|1798093050|00:00:00|{gpu}"
            ),
            format!("331472|COMPLETED|0:0||00:01:03|r2i0n1|1798180000|1798180063|00:00.112|{core}"),
            format!(
                "331472.batch|COMPLETED|0:0|3980K|00:01:03|r2i0n1|1798180000|1798180063|00:00.112|{core}"
            ),
            format!(
                "331472.extern|COMPLETED|0:0||00:01:03|r2i0n1|1798180000|1798180063|00:00:00|{core}"
            ),
        ];
        let records = parse_sacct(&rows.join("\n"));
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].cpu_time, Some(Duration::from_millis(17_101)));
        assert_eq!(
            records[0].allocated,
            AllocatedResources {
                cpus: Some(24),
                gpus: Some(1),
                billing: Some(1),
            }
        );
        assert_eq!(records[0].peak_memory_bytes, Some(3092 * 1024));
        // One core with --hint=nomultithread is two hardware threads, and the
        // site charges it as one: `ox` reports both, and invents neither.
        assert_eq!(records[1].cpu_time, Some(Duration::from_millis(112)));
        assert_eq!(
            records[1].allocated,
            AllocatedResources {
                cpus: Some(2),
                gpus: Some(0),
                billing: Some(1),
            }
        );
    }

    /// A `TotalCPU` of zero is accounting measuring nothing, not a job that
    /// used no CPU time at all.
    #[test]
    fn a_total_cpu_of_zero_is_unavailable() {
        let records =
            parse_sacct("7|COMPLETED|0:0||00:00:03|c1|1798093021|1798093024|00:00:00|cpu=2,node=1");
        assert_eq!(records[0].cpu_time, None);
        assert_eq!(records[0].allocated.cpus, Some(2));
    }

    /// A site that prints only typed GPUs, and several types in one job.
    #[test]
    fn typed_gpus_are_summed_when_no_total_is_printed() {
        assert_eq!(
            parse_alloc_tres("billing=8,cpu=16,gres/gpu:a100=2,gres/gpu:v100=1,node=1"),
            AllocatedResources {
                cpus: Some(16),
                gpus: Some(3),
                billing: Some(8),
            }
        );
    }

    /// Without `gres` the job had no GPU: zero is known. An empty column is
    /// an allocation nothing recorded, and stays unknown.
    #[test]
    fn a_job_without_gres_has_no_gpu_and_an_empty_column_has_no_figures() {
        assert_eq!(
            parse_alloc_tres("billing=1,cpu=2,energy=19593,mem=4000M,node=1"),
            AllocatedResources {
                cpus: Some(2),
                gpus: Some(0),
                billing: Some(1),
            }
        );
        for value in ["", "   "] {
            assert_eq!(parse_alloc_tres(value), AllocatedResources::default());
        }
        // Some sites price nothing: `billing` alone may be missing.
        assert_eq!(
            parse_alloc_tres("cpu=4,gres/gpu=2,node=1"),
            AllocatedResources {
                cpus: Some(4),
                gpus: Some(2),
                billing: None,
            }
        );
        // A count that cannot be read says nothing about that resource:
        // unknown, not zero.
        assert_eq!(
            parse_alloc_tres("cpu=,gres/gpu=x,node=1"),
            AllocatedResources::default()
        );
        assert_eq!(
            parse_alloc_tres("cpu=4,gres/gpu:a100=2,gres/gpu:v100=x,node=1"),
            AllocatedResources {
                cpus: Some(4),
                gpus: None,
                billing: None,
            }
        );
    }

    /// `TotalCPU` of a job of several days keeps whole seconds; under a
    /// minute it carries milliseconds.
    #[test]
    fn total_cpu_spans_days_and_milliseconds() {
        for (text, millis) in [
            ("3-04:05:06", 273_906_000),
            ("1-00:00:00", 86_400_000),
            ("00:17.101", 17_101),
            ("00:00.112", 112),
            ("00:00:00", 0),
            ("12:30.5", 750_500),
        ] {
            assert_eq!(
                parse_elapsed(text),
                Some(Duration::from_millis(millis)),
                "{text}"
            );
        }
        for text in ["", ".101", "00:17.", "00:17.1012", "UNLIMITED"] {
            assert_eq!(parse_elapsed(text), None, "{text}");
        }
    }

    #[test]
    fn parse_elapsed_formats() {
        for (text, seconds) in [
            ("05:30", 330),
            ("01:30:15", 5_415),
            ("1-02:03:04", 93_784),
            ("10-00:00:00", 864_000),
        ] {
            assert_eq!(
                parse_elapsed(text),
                Some(Duration::from_secs(seconds)),
                "{text}"
            );
        }
        for text in ["", "INVALID", "1-", "UNLIMITED"] {
            assert_eq!(parse_elapsed(text), None, "{text}");
        }
    }
}
