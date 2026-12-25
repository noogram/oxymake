//! What became of the jobs submitted to SLURM, for `ox run`, `ox status` and
//! `ox cancel`.
//!
//! No `ox` process has to live while SLURM jobs run. Each of these commands
//! first asks SLURM about the jobs state.db still has as submitted, records
//! the ends it learns, and closes the runs whose jobs have all ended.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use ox_core::event::EventBus;
use ox_core::job_graph::JobGraph;
use ox_core::model::{ConcreteJob, Event, JobId};
use ox_core::output_visibility::OUTPUT_VISIBILITY_WAIT;
use ox_core::traits::cache::CacheCheck;
use ox_core::traits::executor::{DagSubmission, JobStatus};
use ox_exec_slurm::job_trace::{JobTrace, TraceMismatch};
use ox_exec_slurm::slurm_cli::SacctRecord;
use ox_exec_slurm::{SlurmConfig, SlurmError, SlurmExecutor, status_parser};
use ox_state::db::{
    CancelledSubmission, JobUsage, RemoteJobSubmission, StateDb, SubmissionEnd, SubmissionOutcome,
};

use super::ray_records::append_events;
use super::run::{job_definition, upstream_closure};

const EVENTS_DIR: &str = ".oxymake/events";

/// A job SLURM still has, queued or running.
pub(super) struct LiveJob {
    pub slurm_job_id: u32,
    pub running: bool,
    pub started_at: Option<u64>,
    trace: Option<JobTrace>,
}

impl LiveJob {
    /// Which execution of this job SLURM is running or has queued, as the job
    /// itself recorded it (#72). `None` for a job whose rule does not resume.
    pub(super) fn attempt(&self) -> Option<u32> {
        self.trace.as_ref()?.attempt()
    }
}

/// A job SLURM no longer runs.
struct EndedJob {
    submission: RemoteJobSubmission,
    status: JobStatus,
    /// Absent when neither SLURM nor the job tells how it ended.
    record: Option<SacctRecord>,
    /// Every execution accounting holds, oldest first, for a job the
    /// scheduler ran more than once (#72). Empty when it ran once, when
    /// accounting was not read, or on `slurmrestd`.
    executions: Vec<SacctRecord>,
    trace: Option<JobTrace>,
}

impl EndedJob {
    fn new(
        submission: RemoteJobSubmission,
        slurm_job_id: u32,
        record: Option<SacctRecord>,
        trace: Option<JobTrace>,
    ) -> Self {
        let own = trace
            .as_ref()
            .and_then(JobTrace::end)
            .map(|end| SacctRecord::from_end(slurm_job_id, &end));
        // The queue and slurmrestd give the state of a job but not its times.
        let record = match (record, own) {
            (Some(record), Some(own)) => Some(SacctRecord {
                elapsed: record.elapsed.or(own.elapsed),
                started_at: record.started_at.or(own.started_at),
                ended_at: record.ended_at.or(own.ended_at),
                ..record
            }),
            (record, own) => record.or(own),
        };
        let status = match &record {
            Some(record) => match status_parser::slurm_state_to_job_status(&record.state) {
                JobStatus::Failed(reason) if record.exit_code != 0 => {
                    JobStatus::Failed(format!("{reason} (exit code {})", record.exit_code))
                }
                status => status,
            },
            None => JobStatus::Failed(format!(
                "SLURM no longer knows job {slurm_job_id}, which left no record of its end"
            )),
        };
        Self {
            submission,
            status,
            record,
            executions: Vec::new(),
            trace,
        }
    }

    /// The scheduler's own identifier, as the submission recorded it.
    fn slurm_job_id(&self) -> Option<u32> {
        self.submission.submission_id.parse().ok()
    }

    /// When the first execution of this job started, which bounds what
    /// accounting may be asked for: a controller gives the same id to another
    /// job once it has wrapped around.
    fn first_start(&self) -> Option<u64> {
        self.trace.as_ref().and_then(JobTrace::end)?.started_at
    }

    fn end(&self) -> SubmissionEnd {
        SubmissionEnd {
            job_id: self.submission.job_id.clone(),
            submission_id: self.submission.submission_id.clone(),
            outcome: match self.status {
                JobStatus::Completed => SubmissionOutcome::Completed,
                JobStatus::Cancelled => SubmissionOutcome::Cancelled,
                _ => SubmissionOutcome::Failed {
                    exit_code: self.exit_code(),
                },
            },
            started_at: self.record.as_ref().and_then(|record| record.started_at),
            ended_at: self.record.as_ref().and_then(|record| record.ended_at),
        }
    }

    /// Exit code of a failed job. SLURM reports zero for many of the jobs it
    /// kills.
    fn exit_code(&self) -> i32 {
        self.record
            .as_ref()
            .map(|record| record.exit_code)
            .filter(|code| *code != 0)
            .unwrap_or(1)
    }

    fn wall_time_ms(&self) -> Option<u64> {
        if self.executions.len() > 1 {
            return self.usage().and_then(|usage| usage.alloc_ms);
        }
        Some(self.record.as_ref()?.elapsed?.as_millis() as u64)
    }

    fn peak_memory_bytes(&self) -> Option<u64> {
        self.record.as_ref()?.peak_memory_bytes
    }

    /// What SLURM says this job's allocation used, whatever its outcome: a
    /// job its time limit or a cancellation stopped used its hours too.
    /// Absent when neither SLURM nor the job said anything about its end.
    fn usage(&self) -> Option<JobUsage> {
        if self.executions.len() > 1 {
            return Some(usage_of_executions(&self.executions));
        }
        let usage = usage_of(self.record.as_ref()?);
        Some(JobUsage {
            // A job the scheduler ran once used one allocation. For one it
            // ran more than once, only the duplicates say how many and for
            // how long; without them the figures cover the last execution
            // alone, and the count is unknown rather than wrong.
            executions: match self.attempt() {
                Some(attempt) if attempt > 1 => None,
                _ => Some(1),
            },
            ..usage
        })
    }

    /// Which execution the job was on, as the job itself recorded it.
    fn attempt(&self) -> Option<u32> {
        self.trace.as_ref().and_then(JobTrace::attempt)
    }

    fn node(&self) -> Option<String> {
        node_of(self.record.as_ref()?)
    }

    fn event(&self) -> Event {
        let job_id = JobId::from(self.submission.job_id.as_str());
        match &self.status {
            JobStatus::Completed => Event::JobCompleted {
                job_id,
                duration_ms: self.wall_time_ms().unwrap_or_default(),
                outputs: self
                    .trace
                    .as_ref()
                    .map(JobTrace::outputs)
                    .unwrap_or_default(),
                peak_memory_bytes: self.peak_memory_bytes(),
                cpu_time_ms: None,
                node: self.node(),
                endpoint: self.submission.address.clone(),
                submission_id: Some(self.submission.submission_id.clone()),
            },
            JobStatus::Cancelled => Event::JobCancelled {
                job_id,
                reason: format!("SLURM job {} was cancelled", self.submission.submission_id),
            },
            JobStatus::Failed(reason) => self.failure(job_id, reason),
            JobStatus::Queued | JobStatus::Running => self.failure(job_id, "job ended"),
        }
    }

    fn failure(&self, job_id: JobId, reason: &str) -> Event {
        Event::JobFailed {
            job_id,
            error_message: reason.into(),
            exit_code: Some(self.exit_code()),
            stderr_tail: None,
        }
    }
}

/// What SLURM says a job used over every execution it had: the hours add
/// up, the counts are those of the last allocation, and the number of
/// executions is the number of rows accounting holds.
///
/// A figure absent from every row stays absent: a figure nobody measured is
/// not a figure of zero.
fn usage_of_executions(records: &[SacctRecord]) -> JobUsage {
    let last = usage_of(records.last().expect("at least one execution"));
    let sum = |figures: &mut dyn Iterator<Item = Option<u64>>| {
        figures.fold(None, |total, figure| match (total, figure) {
            (total, None) => total,
            (None, Some(figure)) => Some(figure),
            (Some(total), Some(figure)) => Some(total.saturating_add(figure)),
        })
    };
    let millis = |duration: std::time::Duration| duration.as_millis() as u64;
    JobUsage {
        alloc_ms: sum(&mut records.iter().map(|r| r.elapsed.map(millis))),
        cpu_time_ms: sum(&mut records.iter().map(|r| r.cpu_time.map(millis))),
        started_at: records.iter().filter_map(|r| r.started_at).min(),
        completed_at: records.iter().filter_map(|r| r.ended_at).max(),
        executions: Some(records.len() as u32),
        ..last
    }
}

/// What SLURM says one allocation used.
fn usage_of(record: &SacctRecord) -> JobUsage {
    let millis = |duration: std::time::Duration| duration.as_millis() as u64;
    JobUsage {
        alloc_cpus: record.allocated.cpus,
        alloc_gpus: record.allocated.gpus,
        alloc_billing: record.allocated.billing,
        alloc_ms: record.elapsed.map(millis),
        cpu_time_ms: record.cpu_time.map(millis),
        node: node_of(record),
        started_at: record.started_at,
        completed_at: record.ended_at,
        // One row is one execution; whether there were others is for the
        // caller, which alone knows if it asked for the duplicates.
        executions: None,
    }
}

/// The node an allocation was placed on. What `sacct` prints for a job that
/// never reached one — a cancellation, or a dependent SLURM killed — is not
/// a node.
fn node_of(record: &SacctRecord) -> Option<String> {
    let node = &record.node;
    (!node.is_empty() && node != "None assigned").then(|| node.clone())
}

/// The directory of a submitted job, found through its log.
fn trace_of(submission: &RemoteJobSubmission) -> Option<JobTrace> {
    JobTrace::of_log(Path::new(submission.log_path.as_deref()?))
}

fn is_in_flight(submission: &RemoteJobSubmission) -> bool {
    submission.executor == "slurm" && matches!(submission.status.as_str(), "pending" | "running")
}

/// The jobs state.db has as submitted to SLURM and not ended, by the
/// slurmrestd address they were submitted to, if any.
fn in_flight(db: &StateDb) -> Result<BTreeMap<Option<String>, Vec<RemoteJobSubmission>>> {
    let mut jobs: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for job in db
        .remote_job_submissions()?
        .into_iter()
        .filter(is_in_flight)
    {
        jobs.entry(job.address.clone()).or_default().push(job);
    }
    Ok(jobs)
}

/// Whether state.db has jobs of `run_id` as submitted to SLURM and not ended.
pub(super) fn has_jobs_in_flight(db: &StateDb, run_id: &str) -> Result<bool> {
    Ok(db
        .remote_job_submissions()?
        .iter()
        .any(|job| job.run_id == run_id && is_in_flight(job)))
}

/// What a workflow file says about `slurmrestd`: the address it names, if
/// any, and the command that mints a token for that address.
#[derive(Debug, Clone, Default)]
pub(super) struct FileToken {
    /// The addresses that may be sent that token. Empty when the file names
    /// no `api_url`: the token is then tied to no address. Otherwise that
    /// address and, for `ox run`, the one `--slurm-api` gives.
    pub addresses: Vec<String>,
    pub token_cmd: Option<String>,
}

impl FileToken {
    /// The same for a command that names `address` as well. A file that names
    /// none lends its command to every address already: naming one must not
    /// take the others away.
    pub fn naming_also(mut self, address: Option<&str>) -> Self {
        if !self.addresses.is_empty() {
            self.addresses.extend(address.map(Into::into));
        }
        self
    }
}

/// What may authenticate a read of the jobs recorded at one address.
#[derive(Debug, PartialEq)]
enum Credential<'a> {
    /// Those jobs went through `sacct` and `squeue`: no token is involved.
    Cli,
    /// The command the workflow file names.
    Command(&'a str),
    /// `SLURM_JWT`, or no token at all.
    Environment,
    /// Nothing this project holds may be sent to that address.
    Refused,
}

/// Which credential reads the jobs recorded at `address`.
///
/// A file's `token_cmd` is used for a recorded address only when this command
/// names that address, or names none: a token minted for one `slurmrestd` is
/// an authorisation on that server, and offering it to another hands it over.
/// For any other address `SLURM_JWT` is used when it is set, and otherwise
/// that address cannot be read at all — which still leaves every other run of
/// the project readable.
fn credential<'a>(address: Option<&str>, file: &'a FileToken, jwt: bool) -> Credential<'a> {
    let Some(address) = address else {
        return Credential::Cli;
    };
    let Some(command) = file.token_cmd.as_deref() else {
        return Credential::Environment;
    };
    let named = file.addresses.is_empty()
        || file
            .addresses
            .iter()
            .any(|named| same_address(named, address));
    match (named, jwt) {
        (true, _) => Credential::Command(command),
        (false, true) => Credential::Environment,
        (false, false) => Credential::Refused,
    }
}

/// Whether two spellings name the same server. The REST client drops a
/// trailing `/` from the address it is given, so a file changed from
/// `http://host:6820/` to `http://host:6820` still names its own runs.
fn same_address(one: &str, other: &str) -> bool {
    one.trim_end_matches('/') == other.trim_end_matches('/')
}

/// Whether `SLURM_JWT` holds a token.
fn slurm_jwt_is_set() -> bool {
    std::env::var("SLURM_JWT").is_ok_and(|token| !token.trim().is_empty())
}

fn executor_at(address: Option<String>, credential: &Credential<'_>) -> SlurmExecutor {
    let config = SlurmConfig {
        api_url: address,
        token_cmd: match credential {
            Credential::Command(command) => Some((*command).to_string()),
            _ => None,
        },
        ..SlurmConfig::default()
    };
    SlurmExecutor::new(config, EventBus::new())
}

/// Ask SLURM about jobs that were all submitted to `executor`: those it still
/// has, by OxyMake job ID, and those that have ended.
async fn observe(
    executor: &SlurmExecutor,
    submissions: Vec<RemoteJobSubmission>,
) -> Result<(HashMap<String, LiveJob>, Vec<EndedJob>), SlurmError> {
    let submissions: Vec<(u32, RemoteJobSubmission)> = submissions
        .into_iter()
        .filter_map(|job| Some((job.submission_id.parse().ok()?, job)))
        .collect();
    let ids: Vec<u32> = submissions.iter().map(|(id, _)| *id).collect();
    let mut records = executor.observe(&ids).await?;
    let mut live = HashMap::new();
    let mut ended = Vec::new();
    for (slurm_job_id, submission) in submissions {
        let trace = trace_of(&submission);
        match records.remove(&slurm_job_id) {
            Some(record) if !status_parser::is_terminal(&record.state) => {
                let job = LiveJob {
                    slurm_job_id,
                    running: status_parser::slurm_state_to_job_status(&record.state)
                        == JobStatus::Running,
                    started_at: record.started_at,
                    trace,
                };
                live.insert(submission.job_id, job);
            }
            record => ended.push(EndedJob::new(submission, slurm_job_id, record, trace)),
        }
    }
    // A job the scheduler ran more than once used the hours of every
    // execution, and accounting holds one row for each. Only the job itself
    // knows there were several, so only those are asked for, one question
    // each: a run of ordinary jobs asks nothing more than before (#72).
    for job in &mut ended {
        let Some(slurm_job_id) = job.slurm_job_id() else {
            continue;
        };
        if job.trace.as_ref().and_then(JobTrace::attempt).unwrap_or(1) < 2 {
            continue;
        }
        match executor.executions(slurm_job_id, job.first_start()).await {
            Ok(records) => job.executions = records,
            // The hours of the earlier executions are then unknown, which is
            // what `executions = NULL` says. It is no reason to leave the end
            // of the job unrecorded.
            Err(error) => {
                eprintln!(
                    "Warning: SLURM job {slurm_job_id} ran more than once and its executions \
                     could not be read: {error}"
                );
            }
        }
    }
    Ok((live, ended))
}

/// Record in state.db and in job history how jobs ended. Returns the events
/// that tell it, by the run each job now belongs to, for the jobs whose end
/// no other process had recorded.
fn settle(db: &StateDb, ended: &[EndedJob]) -> Result<BTreeMap<String, Vec<Event>>> {
    let ends: Vec<SubmissionEnd> = ended.iter().map(EndedJob::end).collect();
    let mut runs: BTreeMap<String, Vec<&EndedJob>> = BTreeMap::new();
    for (job, run) in ended.iter().zip(db.settle_submissions(&ends)?) {
        if let Some(run) = run {
            runs.entry(run).or_default().push(job);
        }
    }
    let mut events = BTreeMap::new();
    for (run, jobs) in runs {
        // History keeps the usage of completed jobs, whatever the executor.
        let completed = || {
            jobs.iter()
                .filter(|job| job.status == JobStatus::Completed)
                .map(|job| (job.submission.job_id.clone(), job))
        };
        // The node and the hours, though, belong to every job that ended: a
        // job a time limit or a cancellation stopped used its hours, and the
        // node is the first thing one looks for after a failure.
        let usage: HashMap<String, JobUsage> = jobs
            .iter()
            .filter_map(|job| Some((job.submission.job_id.clone(), job.usage()?)))
            .collect();
        db.record_synced_job_history(
            &run,
            &jobs
                .iter()
                .map(|job| job.submission.job_id.clone())
                .collect::<Vec<_>>(),
            "slurm",
            ox_state::host::hostname(),
            &completed()
                .filter_map(|(id, job)| Some((id, job.wall_time_ms()?)))
                .collect(),
            &completed()
                .filter_map(|(id, job)| Some((id, job.peak_memory_bytes()?)))
                .collect(),
            &usage,
        )?;
        events.insert(run, jobs.iter().map(|job| job.event()).collect());
    }
    Ok(events)
}

/// What the workflow at `file` says about `slurmrestd`.
pub(super) fn file_token(file: &str) -> FileToken {
    let Ok(workflow) = super::common::load_workflow_quiet(Path::new(file)) else {
        return FileToken::default();
    };
    match workflow.executor_config.slurm {
        Some(slurm) => FileToken {
            addresses: slurm.api_url.into_iter().collect(),
            token_cmd: slurm.token_cmd,
        },
        None => FileToken::default(),
    }
}

/// What the workflow file says, read only when a job went through slurmrestd.
fn file_token_if_needed(needed: bool, file: impl FnOnce() -> FileToken) -> FileToken {
    needed.then(file).unwrap_or_default()
}

/// Whether any of these jobs went through `slurmrestd`.
fn any_address(jobs: &BTreeMap<Option<String>, Vec<RemoteJobSubmission>>) -> bool {
    jobs.keys().any(Option::is_some)
}

/// How long a cancelled row is still asked about. Accounting keeps a job for
/// months, but a site that has none — or that forgot the job — would
/// otherwise be asked at every command for ever.
const USAGE_MAX_AGE: u64 = 30 * 24 * 3600;

/// Record what the jobs `ox cancel` ended used, once SLURM answers for them.
///
/// Their state is not re-decided: only the figures their row does not have
/// are written. A job SLURM still runs — a cancellation it has not applied
/// yet — is left for the next reading, and so is one accounting does not
/// answer for: nothing was learned, and nothing is written.
async fn complete_usage(db: &StateDb, cancelled: &[CancelledSubmission]) -> Result<()> {
    let ids: Vec<u32> = cancelled
        .iter()
        .filter_map(|job| job.submission_id.parse().ok())
        .collect();
    // These jobs went through `sacct`, so no token is involved.
    let executor = executor_at(None, &Credential::Cli);
    let Ok(records) = executor.observe(&ids).await else {
        return Ok(());
    };
    for job in cancelled {
        let Ok(slurm_job_id) = job.submission_id.parse::<u32>() else {
            continue;
        };
        let Some(record) = records.get(&slurm_job_id) else {
            continue;
        };
        if !status_parser::is_terminal(&record.state) {
            continue;
        }
        // A job cancelled between two executions used the hours of those
        // before it too, and only the duplicates hold them. The trace is not
        // read here — `ox cancel` may run from another host — so the count
        // stays unknown unless this was the only execution.
        let usage = usage_of(record);
        db.record_job_usage(&job.run_id, &job.job_id, &usage)?;
    }
    Ok(())
}

/// Write the history row of each SLURM job a cancellation has just ended.
///
/// `ox cancel` does not wait for accounting, which lags `scancel` by a few
/// seconds, so the row it writes has neither node nor hours; a later reading
/// completes it. The row has to exist now all the same: a run that submits
/// the job again takes its `jobs` row over, and the hours of the cancelled
/// attempt belong to the run that recorded it. Idempotent.
pub(super) fn record_cancelled(db: &StateDb, cancelled: &[String]) -> Result<()> {
    let cancelled: HashSet<&str> = cancelled.iter().map(String::as_str).collect();
    let mut runs: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for job in db.remote_job_submissions()? {
        if job.executor == "slurm" && cancelled.contains(job.job_id.as_str()) {
            runs.entry(job.run_id).or_default().push(job.job_id);
        }
    }
    for (run, jobs) in runs {
        db.record_synced_job_history(
            &run,
            &jobs,
            "slurm",
            ox_state::host::hostname(),
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
        )?;
    }
    Ok(())
}

/// Say that the jobs recorded at `address` were not asked about, and why.
fn warn_refused(address: &str, jobs: usize) {
    eprintln!(
        "warning: {jobs} job(s) of this project were submitted to {address}, and no token it \
         holds may be sent there: the token_cmd of this workflow file is for another \
         address. Set SLURM_JWT, or use the workflow file that names {address}."
    );
}

/// What SLURM said about the jobs state.db has as submitted.
pub(super) struct Reconciled {
    /// The jobs SLURM still has, by OxyMake job ID.
    pub live: HashMap<String, LiveJob>,
    /// Jobs nothing was asked about, because no token of this project may be
    /// sent to the address they were submitted to, by that address.
    pub unread: BTreeMap<String, Vec<RemoteJobSubmission>>,
}

impl Reconciled {
    /// The address of the run `run`, when its jobs are among those nothing
    /// was asked about. Such a run has no status to give: `pending` with exit
    /// code 0 would be a guess.
    pub fn unread_run(&self, run: &str) -> Option<&str> {
        self.unread
            .iter()
            .find(|(_, jobs)| jobs.iter().any(|job| job.run_id == run))
            .map(|(address, _)| address.as_str())
    }
}

/// Bring state.db up to date with SLURM, and return the jobs it still has by
/// OxyMake job ID. An error means that SLURM could not be read: nothing is
/// known of the jobs state.db has as submitted.
///
/// An address this project has no token for is named and skipped; the runs
/// at every other address are still read.
pub(super) fn reconcile(db: &StateDb, file: impl FnOnce() -> FileToken) -> Result<Reconciled> {
    let mut reconciled = Reconciled {
        live: HashMap::new(),
        unread: BTreeMap::new(),
    };
    let submitted = in_flight(db)?;
    let awaiting = db.cancelled_submissions_without_usage("slurm", USAGE_MAX_AGE)?;
    if !submitted.is_empty() || !awaiting.is_empty() {
        let file = file_token_if_needed(any_address(&submitted), file);
        let jwt = slurm_jwt_is_set();
        let live = &mut reconciled.live;
        let unread = &mut reconciled.unread;
        super::ray_remote::runtime()?.block_on(async {
            for (address, jobs) in submitted {
                let credential = credential(address.as_deref(), &file, jwt);
                if credential == Credential::Refused {
                    let address = address.expect("only an address can be refused");
                    warn_refused(&address, jobs.len());
                    unread.insert(address, jobs);
                    continue;
                }
                let executor = executor_at(address, &credential);
                let (still, ended) = observe(&executor, jobs).await?;
                live.extend(still);
                for (run, events) in settle(db, &ended)? {
                    append_events(Path::new(EVENTS_DIR), &run, &events).await;
                }
            }
            // The hours of cancelled jobs are read after the jobs in flight.
            if !awaiting.is_empty() {
                complete_usage(db, &awaiting).await?;
            }
            anyhow::Ok(())
        })?;
    }
    close_runs(db)?;
    Ok(reconciled)
}

/// Close the runs whose jobs have all ended, and end their event logs.
pub(super) fn close_runs(db: &StateDb) -> Result<()> {
    for run in db.close_finished_submissions("slurm")? {
        super::ray_records::append_to_event_log(
            Path::new(EVENTS_DIR),
            &run.run_id,
            &[Event::RunCompleted {
                total: run.total,
                succeeded: run.succeeded,
                failed: run.failed,
                skipped: run.skipped,
                cancelled: run.cancelled,
                duration_ms: run.duration_ms,
            }],
        );
    }
    Ok(())
}

/// What earlier runs left with SLURM, among the jobs of a graph.
pub(super) struct EarlierJobs {
    /// Jobs SLURM still has.
    pub live: HashMap<JobId, LiveJob>,
    /// Jobs SLURM completed and whose files have not changed since.
    pub completed: HashSet<JobId>,
}

/// Learn from SLURM and state.db what earlier runs did with the jobs of
/// `graph`. When SLURM cannot say whether it still has some of them, the run
/// stops whatever its executor: those jobs will write their outputs, so no
/// other process may write them too, and the submission IDs in state.db are
/// the only way back to them. `submitting` says whether the run would submit
/// to SLURM itself, which is the case where state.db must also be readable.
pub(super) fn earlier_jobs(
    state_db: &Path,
    graph: &JobGraph,
    file: impl FnOnce() -> FileToken,
    submitting: bool,
) -> Result<EarlierJobs> {
    let mut earlier = EarlierJobs {
        live: HashMap::new(),
        completed: HashSet::new(),
    };
    if !state_db.exists() {
        return Ok(earlier);
    }
    let db = match StateDb::open(state_db) {
        Ok(db) => db,
        Err(e) if submitting => {
            return Err(e).with_context(|| {
                format!(
                    "nothing was submitted: {} cannot be read, and may name jobs SLURM still has",
                    state_db.display()
                )
            });
        }
        // The run goes on without its state database, and says so.
        Err(_) => return Ok(earlier),
    };
    match reconcile(&db, file) {
        Ok(Reconciled { live, unread }) => {
            // A job of this graph at an address no token may be sent to is a
            // job SLURM may still have: nothing of this run may write under
            // it, and the run stops instead of guessing.
            for (address, jobs) in &unread {
                let mut ours: Vec<&str> = jobs
                    .iter()
                    .map(|job| job.job_id.as_str())
                    .filter(|id| graph.get_job(&JobId::from(*id)).is_some())
                    .collect();
                ours.sort_unstable();
                if !ours.is_empty() {
                    bail!(
                        "nothing was run: {} job(s) of this run ({}) were submitted to {address}, \
                         and no token this project holds may be sent there. Set SLURM_JWT, or \
                         run the command with the workflow file that names {address}",
                        ours.len(),
                        ours.join(", ")
                    );
                }
            }
            earlier.live = live
                .into_iter()
                .map(|(id, job)| (JobId::from(id.as_str()), job))
                .filter(|(id, _)| graph.get_job(id).is_some())
                .collect();
        }
        Err(e) => {
            let mut jobs: Vec<String> = in_flight(&db)?
                .into_values()
                .flatten()
                .map(|job| job.job_id)
                .filter(|id| graph.get_job(&JobId::from(id.as_str())).is_some())
                .collect();
            jobs.sort_unstable();
            if !jobs.is_empty() {
                let jobs = format!(
                    "{} job(s) submitted earlier ({})",
                    jobs.len(),
                    jobs.join(", ")
                );
                return Err(e).with_context(|| {
                    format!(
                        "nothing was run: SLURM did not say whether it still has {jobs}. \
                         Run the same command again once SLURM answers; if this project no \
                         longer belongs to that cluster, forget those jobs with \
                         'ox clean --state-only --force'"
                    )
                });
            }
        }
    }
    earlier.completed = completed(&db, graph)?;
    Ok(earlier)
}

/// What a cancellation reached, and what it did not.
pub(super) struct Cancelled {
    /// How many jobs SLURM was asked to cancel.
    pub count: usize,
    /// Jobs SLURM was not asked about, by the address they are with: no token
    /// of this project may be sent there. Their rows must stay as they are,
    /// because SLURM still has them and the submission IDs in state.db are
    /// the only way back.
    pub refused: BTreeMap<String, Vec<String>>,
}

/// Cancel the jobs among `selected` that SLURM may still have. After an
/// error, state.db still names them.
pub(super) fn cancel(
    db: &StateDb,
    selected: &[String],
    file: impl FnOnce() -> FileToken,
) -> Result<Cancelled> {
    let selected: HashSet<&str> = selected.iter().map(String::as_str).collect();
    let submitted = in_flight(db)?;
    let file = file_token_if_needed(any_address(&submitted), file);
    let jwt = slurm_jwt_is_set();
    let mut cancelled = Cancelled {
        count: 0,
        refused: BTreeMap::new(),
    };
    for (address, jobs) in submitted {
        let chosen: Vec<&RemoteJobSubmission> = jobs
            .iter()
            .filter(|job| selected.contains(job.job_id.as_str()))
            .collect();
        if chosen.is_empty() {
            continue;
        }
        let credential = credential(address.as_deref(), &file, jwt);
        // The jobs at the other addresses are still cancelled; these keep
        // their rows, and the command ends in an error that names them.
        if credential == Credential::Refused {
            cancelled.refused.insert(
                address.expect("only an address can be refused"),
                chosen.iter().map(|job| job.job_id.clone()).collect(),
            );
            continue;
        }
        let ids: Vec<u32> = chosen
            .iter()
            .filter_map(|job| job.submission_id.parse().ok())
            .collect();
        super::ray_remote::runtime()?
            .block_on(executor_at(address, &credential).cancel_slurm_jobs(&ids))
            .context("could not cancel SLURM jobs; local cancellation not recorded")?;
        cancelled.count += ids.len();
    }
    Ok(cancelled)
}

/// Jobs of `graph` that SLURM completed and whose files are still those they
/// read and wrote. No `ox` process may have been there to cache them.
fn completed(db: &StateDb, graph: &JobGraph) -> Result<HashSet<JobId>> {
    Ok(db
        .remote_job_submissions()?
        .into_iter()
        .filter(|job| job.executor == "slurm" && job.status == "completed")
        .filter_map(|submission| {
            let id = JobId::from(submission.job_id.as_str());
            let job = graph.get_job(&id)?;
            let trace = trace_of(&submission)?;
            (trace.definition()? == job_definition(job) && check_files(job, &trace).is_ok())
                .then_some(id)
        })
        .collect())
}

fn check_files(job: &ConcreteJob, trace: &JobTrace) -> Result<(), TraceMismatch> {
    trace.check_inputs(job)?;
    trace.check_outputs(job)
}

/// Check that `live`, the jobs of `graph` that SLURM still has, can be left
/// to finish while the jobs outside `skip_jobs` are submitted. The jobs they
/// read from must not run under them: one that SLURM `completed` is skipped
/// even though it is not in the cache.
pub(super) fn keep_live_jobs(
    graph: &JobGraph,
    live: &HashMap<JobId, LiveJob>,
    completed: &HashSet<JobId>,
    forced: &HashSet<JobId>,
    skip_jobs: &mut HashSet<JobId>,
) -> Result<()> {
    for (id, live_job) in live {
        let Some(job) = graph.get_job(id) else {
            continue;
        };
        let refuse = |why: String| -> Result<()> {
            bail!(
                "job '{id}' is still with SLURM (job {}), but {why}; cancel it with 'ox cancel {id}' or wait for its end, then run again",
                live_job.slurm_job_id
            )
        };
        if forced.contains(id) {
            return refuse("--forcerun asks to run it again".into());
        }
        if let Some(trace) = &live_job.trace {
            if trace
                .definition()
                .is_some_and(|definition| definition != job_definition(job))
            {
                return refuse("its rule has changed since it was submitted".into());
            }
            if let Err(changed @ TraceMismatch::InputChanged(_)) = trace.check_inputs(job) {
                return refuse(changed.to_string());
            }
        }
        for upstream in upstream_closure(graph, id) {
            if live.contains_key(&upstream) || skip_jobs.contains(&upstream) {
                continue;
            }
            if forced.contains(&upstream) || !completed.contains(&upstream) {
                return refuse(format!(
                    "'{upstream}', which it depends on, has to run again"
                ));
            }
            skip_jobs.insert(upstream);
        }
    }
    Ok(())
}

/// Per-job polling for `ox run --follow`. One query answers for every job of
/// a round. The end of a job is recorded and its event emitted once; what a
/// completed job computed is then recorded in the cache.
///
/// The shortest time between two queries is the executor's `poll_interval`,
/// and it grows while no job changes state: a scheduler shared by a whole
/// cluster should not be asked every few seconds about a job of ten hours.
pub(super) struct Follower<'a> {
    executor: &'a SlurmExecutor,
    db: &'a StateDb,
    run_id: &'a str,
    graph: &'a JobGraph,
    bus: &'a EventBus,
    cache: Option<Arc<dyn CacheCheck>>,
    /// Jobs whose end was not recorded when following began.
    submissions: Vec<RemoteJobSubmission>,
    statuses: RefCell<HashMap<String, JobStatus>>,
    asked_at: Cell<Option<Instant>>,
    interval: Cell<Duration>,
}

impl<'a> Follower<'a> {
    pub(super) fn new(
        executor: &'a SlurmExecutor,
        db: &'a StateDb,
        dag: &'a DagSubmission,
        graph: &'a JobGraph,
        bus: &'a EventBus,
        cache: Option<Arc<dyn CacheCheck>>,
    ) -> Result<Self> {
        let mut submissions = Vec::new();
        let mut statuses = HashMap::new();
        for job in db.remote_job_submissions()? {
            if dag.job_submissions.get(&job.job_id) != Some(&job.submission_id) {
                continue;
            }
            // Another `ox` process may have recorded an end already.
            let status = match job.status.as_str() {
                "pending" | "running" => {
                    submissions.push(job);
                    continue;
                }
                "completed" => JobStatus::Completed,
                "cancelled" => JobStatus::Cancelled,
                _ => JobStatus::Failed(format!("SLURM job {} failed", job.submission_id)),
            };
            statuses.insert(job.job_id, status);
        }
        Ok(Self {
            executor,
            db,
            run_id: &dag.run_id,
            graph,
            bus,
            cache,
            submissions,
            statuses: RefCell::new(statuses),
            asked_at: Cell::new(None),
            interval: Cell::new(executor.poll_interval()),
        })
    }

    /// The last known status of `job`. A failed query is reported once, by
    /// the call that made it, and made again in the next round.
    pub(super) async fn poll(&self, job: &str) -> Result<JobStatus> {
        if self
            .asked_at
            .get()
            .is_none_or(|at| at.elapsed() >= self.interval.get())
        {
            let changed = self.refresh().await;
            self.asked_at.set(Some(Instant::now()));
            self.interval.set(match changed {
                Ok(false) => self
                    .interval
                    .get()
                    .mul_f64(1.5)
                    .min(self.executor.poll_interval_max()),
                _ => self.executor.poll_interval(),
            });
            changed?;
        }
        if let Some(status) = self.statuses.borrow().get(job) {
            return Ok(status.clone());
        }
        if self.submissions.iter().any(|known| known.job_id == job) {
            return Ok(JobStatus::Queued);
        }
        bail!("state.db has another submission of this job")
    }

    /// Ask SLURM about the unfinished jobs; true when one changed state.
    async fn refresh(&self) -> Result<bool> {
        let unfinished: Vec<RemoteJobSubmission> = {
            let statuses = self.statuses.borrow();
            self.submissions
                .iter()
                .filter(|job| {
                    matches!(
                        statuses.get(&job.job_id),
                        None | Some(JobStatus::Queued | JobStatus::Running)
                    )
                })
                .cloned()
                .collect()
        };
        if unfinished.is_empty() {
            return Ok(false);
        }
        let (live, ended) = observe(self.executor, unfinished).await?;
        for (run, events) in settle(self.db, &ended)? {
            if run == self.run_id {
                for event in events {
                    self.bus.emit(event);
                }
            } else {
                // A later `ox run` has taken the job over.
                append_events(Path::new(EVENTS_DIR), &run, &events).await;
            }
        }
        let mut changed = !ended.is_empty();
        for (id, job) in live {
            let status = if job.running {
                JobStatus::Running
            } else {
                JobStatus::Queued
            };
            let previous = self.statuses.borrow_mut().insert(id, status.clone());
            changed |= previous.is_some_and(|previous| previous != status);
        }
        for job in &ended {
            self.statuses
                .borrow_mut()
                .insert(job.submission.job_id.clone(), job.status.clone());
        }
        self.record_in_cache(&ended).await;
        Ok(changed)
    }

    /// Record in the cache what the completed jobs among `ended` computed.
    async fn record_in_cache(&self, ended: &[EndedJob]) {
        let Some(cache) = &self.cache else {
            return;
        };
        let mut jobs: Vec<(&ConcreteJob, &JobTrace)> = ended
            .iter()
            .filter(|job| job.status == JobStatus::Completed)
            .filter_map(|job| {
                let id = JobId::from(job.submission.job_id.as_str());
                Some((self.graph.get_job(&id)?, job.trace.as_ref()?))
            })
            .collect();
        // This host may see the files of a job a moment after its node.
        let start = Instant::now();
        while !jobs.is_empty() {
            let late = start.elapsed() >= OUTPUT_VISIBILITY_WAIT;
            let mut unseen = Vec::new();
            for (job, trace) in jobs {
                match check_files(job, trace) {
                    Ok(()) => cache.record(job).await,
                    Err(_) if !late => unseen.push((job, trace)),
                    // The next `ox run` looks for the record again.
                    Err(TraceMismatch::Unrecorded(_)) => {}
                    Err(changed) => eprintln!("warning: not caching job {}: {changed}", job.id),
                }
            }
            jobs = unseen;
            if !jobs.is_empty() {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(api_url: Option<&str>, token_cmd: Option<&str>) -> FileToken {
        FileToken {
            addresses: api_url.map(Into::into).into_iter().collect(),
            token_cmd: token_cmd.map(Into::into),
        }
    }

    /// Jobs submitted through `sacct` and `squeue` need no token at all.
    #[test]
    fn jobs_with_no_address_need_no_token() {
        let file = file(Some("http://a:6820"), Some("mint"));
        assert_eq!(credential(None, &file, false), Credential::Cli);
    }

    /// A file that names the address, or no address, lends its command.
    #[test]
    fn the_file_command_serves_its_own_address() {
        let named = file(Some("http://a:6820"), Some("mint"));
        assert_eq!(
            credential(Some("http://a:6820"), &named, false),
            Credential::Command("mint")
        );
        let anywhere = file(None, Some("mint"));
        assert_eq!(
            credential(Some("http://a:6820"), &anywhere, false),
            Credential::Command("mint")
        );
    }

    /// For another address the command is not used: `SLURM_JWT` if it is set,
    /// and otherwise that address cannot be read (#70).
    #[test]
    fn the_file_command_never_reaches_another_address() {
        let other = file(Some("http://b:6820"), Some("mint"));
        assert_eq!(
            credential(Some("http://a:6820"), &other, true),
            Credential::Environment
        );
        assert_eq!(
            credential(Some("http://a:6820"), &other, false),
            Credential::Refused
        );
    }

    /// A file with no command of its own refuses nothing: there is no token
    /// to misdirect, so the environment answers as it always did.
    #[test]
    fn a_file_without_a_command_refuses_nothing() {
        let bare = file(Some("http://b:6820"), None);
        assert_eq!(
            credential(Some("http://a:6820"), &bare, false),
            Credential::Environment
        );
    }

    /// The same server written with and without its trailing `/` is the same
    /// server: the REST client drops it before asking (#70).
    #[test]
    fn a_trailing_slash_does_not_make_another_server() {
        let named = file(Some("http://a:6820/"), Some("mint"));
        assert_eq!(
            credential(Some("http://a:6820"), &named, false),
            Credential::Command("mint")
        );
    }

    /// `ox run --slurm-api` is the operator naming an address for this
    /// command: the jobs already recorded there are read with the file's own
    /// token, as the new ones are submitted with it (#70).
    #[test]
    fn a_run_reads_the_address_its_own_command_named() {
        let both = file(Some("http://a:6820"), Some("mint")).naming_also(Some("http://b:6820"));
        for address in ["http://a:6820", "http://b:6820"] {
            assert_eq!(
                credential(Some(address), &both, false),
                Credential::Command("mint")
            );
        }
        assert_eq!(
            credential(Some("http://c:6820"), &both, false),
            Credential::Refused
        );
    }

    /// A file that names no address lends its command to any of them, and
    /// `--slurm-api` does not narrow that (#70).
    #[test]
    fn an_address_on_the_command_line_does_not_narrow_a_file_that_names_none() {
        let anywhere = file(None, Some("mint")).naming_also(Some("http://b:6820"));
        for address in ["http://b:6820", "http://c:6820"] {
            assert_eq!(
                credential(Some(address), &anywhere, false),
                Credential::Command("mint")
            );
        }
    }
}
