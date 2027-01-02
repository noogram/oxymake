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
use ox_core::output_visibility::{OUTPUT_VISIBILITY_WAIT, output_exists};
use ox_core::traits::cache::CacheCheck;
use ox_core::traits::executor::{DagSubmission, JobStatus};
use ox_exec_slurm::job_trace::{JobTrace, TraceMismatch};
use ox_exec_slurm::slurm_cli::SacctRecord;
use ox_exec_slurm::{
    JobRecords, Recorded, SlurmConfig, SlurmError, SlurmExecutor, Submission, SubmissionContext,
    SubmissionId, Turn, never_ran, status_parser, still_with_slurm,
};
use ox_state::db::{
    CancelledSubmission, JobUsage, RemoteJobSubmission, StateDb, SubmissionEnd, SubmissionOutcome,
};
use ox_state::effective::{EffectiveStatus, lease_secs_from_env};

use super::ray_records::append_events;
use super::run::{job_definition, upstream_closure};

const EVENTS_DIR: &str = ".oxymake/events";

/// A job no command of this process may settle: SLURM still has it, or an
/// `ox` is still waiting for it.
pub(super) struct LiveJob {
    pub slurm_job_id: SubmissionId,
    pub running: bool,
    pub started_at: Option<u64>,
    /// The state SLURM last named, when it answered for the job at all.
    /// Terminal for a job whose `ox` has not seen its end yet.
    pub state: Option<String>,
    /// Whether a live session holds the row: that `ox` writes the end.
    pub awaited: bool,
    /// The slurmrestd address it was submitted to, if any. Its number means
    /// nothing anywhere else.
    pub address: Option<String>,
    trace: Option<JobTrace>,
}

impl LiveJob {
    /// The job's own directory, when it has one: what it found when it started.
    pub(super) fn trace(&self) -> Option<&JobTrace> {
        self.trace.as_ref()
    }

    /// The last execution of this job that started, as the job itself
    /// recorded it (#72): the one in progress, or the one after which SLURM
    /// queued the job again. `None` before the first, and for a job whose
    /// rule does not resume.
    pub(super) fn attempt(&self) -> Option<u32> {
        self.trace.as_ref()?.attempt()
    }

    /// What the job is while SLURM has it, which its row does not say: it is
    /// `pending` where no session claims the job, and `running` from the claim
    /// of one on, for as long as that session is alive. `None` once it ended.
    pub(super) fn effective(&self) -> Option<EffectiveStatus> {
        let state = status_parser::slurm_state_to_job_status(self.state.as_deref()?);
        match state {
            JobStatus::Running => Some(EffectiveStatus::Running),
            JobStatus::Queued => Some(EffectiveStatus::Pending),
            _ => None,
        }
    }

    /// Whether SLURM has ended this job while the `ox` waiting for it has
    /// not written that end yet. A reading command shows it and changes
    /// nothing: the row and the run stay open (#85). A job SLURM gave no
    /// answer for may be one accounting has yet to hear of.
    pub(super) fn ended_at_slurm(&self) -> bool {
        self.awaited
            && self
                .state
                .as_deref()
                .is_some_and(status_parser::is_terminal)
    }

    /// Whether SLURM has completed this job, whose row does not say so yet:
    /// there is nothing left of it to cancel. A failure is another matter, the
    /// `ox` waiting for the job may be about to try it again.
    pub(super) fn completed_at_slurm(&self) -> bool {
        self.state.as_deref().is_some_and(|state| {
            status_parser::slurm_state_to_job_status(state) == JobStatus::Completed
        })
    }
}

/// A job SLURM no longer runs.
struct EndedJob {
    submission: RemoteJobSubmission,
    status: JobStatus,
    /// Absent when neither SLURM nor the job tells how it ended.
    record: Option<SacctRecord>,
    trace: Option<JobTrace>,
}

impl EndedJob {
    fn new(
        submission: RemoteJobSubmission,
        slurm_job_id: SubmissionId,
        record: Option<SacctRecord>,
        trace: Option<JobTrace>,
    ) -> Self {
        let own = trace
            .as_ref()
            .and_then(JobTrace::end)
            .map(|end| SacctRecord::from_end(slurm_job_id.clone(), &end));
        // The queue and slurmrestd give the state of a job, but neither its
        // times nor how many executions it had.
        let record = match (record, own) {
            (Some(record), Some(own)) => Some(SacctRecord {
                elapsed: record.elapsed.or(own.elapsed),
                first_started_at: record.first_started_at.or(own.first_started_at),
                started_at: record.started_at.or(own.started_at),
                ended_at: record.ended_at.or(own.ended_at),
                executions: record.executions.or(own.executions),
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
            // A task of an array SLURM has no answer for, and whose log it
            // never opened, did not run (#75); `never_ran` is the same
            // judgment the executor makes for a task it adopted.
            None if never_ran(&slurm_job_id, has_log(&submission)) => JobStatus::Cancelled,
            None => JobStatus::Failed(format!(
                "SLURM no longer knows job {slurm_job_id}, which left no record of its end"
            )),
        };
        Self {
            submission,
            status,
            record,
            trace,
        }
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
            started_at: self
                .record
                .as_ref()
                .and_then(|record| record.first_started_at),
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
        Some(self.record.as_ref()?.elapsed?.as_millis() as u64)
    }

    fn peak_memory_bytes(&self) -> Option<u64> {
        self.record.as_ref()?.peak_memory_bytes
    }

    /// What SLURM says this job's allocation used, whatever its outcome: a
    /// job its time limit or a cancellation stopped used its hours too.
    /// Absent when neither SLURM nor the job said anything about its end.
    fn usage(&self) -> Option<JobUsage> {
        Some(usage_of(self.record.as_ref()?))
    }

    fn node(&self) -> Option<String> {
        self.record.as_ref()?.assigned_node().map(str::to_owned)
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

/// What SLURM says a job used, over every execution it had (#72).
fn usage_of(record: &SacctRecord) -> JobUsage {
    let millis = |duration: std::time::Duration| duration.as_millis() as u64;
    JobUsage {
        alloc_cpus: record.allocated.cpus,
        alloc_gpus: record.allocated.gpus,
        alloc_billing: record.allocated.billing,
        alloc_ms: record.elapsed.map(millis),
        cpu_time_ms: record.cpu_time.map(millis),
        node: record.assigned_node().map(str::to_owned),
        started_at: record.first_started_at,
        completed_at: record.ended_at,
        executions: record.executions,
    }
}

/// Whether SLURM started the job: it opens the log before the script runs.
fn has_log(submission: &RemoteJobSubmission) -> bool {
    submission
        .log_path
        .as_deref()
        .is_some_and(|log| output_exists(Path::new(log)))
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
///
/// A job whose row a live session holds is never among the ended ones,
/// whatever SLURM says: that session is an `ox` waiting for it, and it alone
/// decides on retries, checks the outputs, fills the cache and writes the
/// end. Reading commands say what SLURM says and leave the row open (#85).
async fn observe(
    executor: &SlurmExecutor,
    submissions: Vec<RemoteJobSubmission>,
    lease_secs: u64,
) -> Result<(HashMap<String, LiveJob>, Vec<EndedJob>), SlurmError> {
    let submissions: Vec<(SubmissionId, RemoteJobSubmission)> = submissions
        .into_iter()
        .filter_map(|job| Some((SubmissionId::parse(&job.submission_id)?, job)))
        .collect();
    let ids: Vec<SubmissionId> = submissions.iter().map(|(id, _)| id.clone()).collect();
    let mut records = executor.observe(&ids).await?;
    let mut live = HashMap::new();
    let mut ended = Vec::new();
    for (slurm_job_id, submission) in submissions {
        let trace = trace_of(&submission);
        let awaited = submission.owner_live(lease_secs);
        match records.remove(&slurm_job_id) {
            Some(record) if awaited || !status_parser::is_terminal(&record.state) => {
                let job = LiveJob {
                    slurm_job_id,
                    running: status_parser::slurm_state_to_job_status(&record.state)
                        == JobStatus::Running,
                    started_at: record.started_at,
                    state: Some(record.state),
                    awaited,
                    address: submission.address.clone(),
                    trace,
                };
                live.insert(submission.job_id, job);
            }
            // SLURM no longer answers for a job its `ox` is still waiting
            // for: that `ox` reads its own end record. Nothing is concluded
            // here, and nothing is written.
            None if awaited => {
                live.insert(
                    submission.job_id,
                    LiveJob {
                        slurm_job_id,
                        running: false,
                        started_at: None,
                        state: None,
                        awaited,
                        address: submission.address.clone(),
                        trace,
                    },
                );
            }
            record => ended.push(EndedJob::new(submission, slurm_job_id, record, trace)),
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
    // Not judged: a mistake in a condition must not lose the token of jobs
    // already submitted, and nothing would say why.
    let Ok(workflow) = super::common::parse(Path::new(file)) else {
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

/// The lease [`observe`] is given by a process waiting for the jobs itself:
/// zero, so no session reads as live and the caller writes their ends, which
/// is its own work to do (#85).
const SETTLES_ITS_OWN: u64 = 0;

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
    let ids: Vec<SubmissionId> = cancelled
        .iter()
        .filter_map(|job| SubmissionId::parse(&job.submission_id))
        .collect();
    // These jobs went through `sacct`, so no token is involved.
    let executor = executor_at(None, &Credential::Cli);
    let Ok(records) = executor.observe(&ids).await else {
        return Ok(());
    };
    for job in cancelled {
        let Some(slurm_job_id) = SubmissionId::parse(&job.submission_id) else {
            continue;
        };
        let Some(record) = records.get(&slurm_job_id) else {
            continue;
        };
        if !status_parser::is_terminal(&record.state) {
            continue;
        }
        db.record_job_usage(&job.run_id, &job.job_id, &usage_of(record))?;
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

/// Refuse a run that would give its jobs to SLURM at `address` while SLURM
/// has some of them at another. The number of a job is the one that SLURM gave
/// it: at the other address it names nothing, or the job of someone else, which
/// this run would wait for and `ox cancel` would cancel.
pub(super) fn refuse_other_address(
    live: &HashMap<JobId, LiveJob>,
    address: Option<&str>,
) -> Result<()> {
    let elsewhere = |job: &LiveJob| match (job.address.as_deref(), address) {
        (Some(theirs), Some(ours)) => !same_address(theirs, ours),
        (theirs, ours) => theirs != ours,
    };
    let mut jobs: Vec<(&str, Option<&str>)> = live
        .iter()
        .filter(|(_, job)| elsewhere(job))
        .map(|(id, job)| (id.as_str(), job.address.as_deref()))
        .collect();
    jobs.sort_unstable();
    let Some(&(_, theirs)) = jobs.first() else {
        return Ok(());
    };
    let named = |address: Option<&str>| match address {
        Some(address) => format!("slurmrestd at {address}"),
        None => "sbatch".into(),
    };
    bail!(
        "nothing was submitted: {} job(s) of this run are still with SLURM ({}), submitted through \
         {}, and this run would use {}. Submit the same way as before, wait for them to end, or \
         cancel them with 'ox cancel'",
        jobs.len(),
        jobs.iter()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>()
            .join(", "),
        named(theirs),
        named(address)
    );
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
    let lease_secs = lease_secs_from_env();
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
                let (still, ended) = observe(&executor, jobs, lease_secs).await?;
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
    close_runs(db, None)?;
    Ok(reconciled)
}

/// Close the runs whose jobs have all ended, and end their event logs.
/// `session` is that of the calling run, which none of them is.
pub(super) fn close_runs(db: &StateDb, session: Option<&str>) -> Result<()> {
    for run in db.close_finished_submissions("slurm", session)? {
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
    /// The SLURM job each cancelled job was, by OxyMake job ID. SLURM was
    /// asked about every one of them, whether or not an `ox` was waiting.
    pub jobs: BTreeMap<String, String>,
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
        jobs: BTreeMap::new(),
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
        // A row `ox` cannot read is not a row it may call cancelled: SLURM
        // would still have the job, and `state.db` is the only way back to
        // it.
        let mut ids: Vec<SubmissionId> = Vec::with_capacity(chosen.len());
        for job in &chosen {
            let id = SubmissionId::parse(&job.submission_id).with_context(|| {
                format!(
                    "nothing was cancelled: state.db holds '{}' as the SLURM submission of job \
                     {}, which is no job and no array task",
                    job.submission_id, job.job_id
                )
            })?;
            ids.push(id);
        }
        super::ray_remote::runtime()?
            .block_on(executor_at(address, &credential).cancel_slurm_jobs(&ids))
            .context("could not cancel SLURM jobs; local cancellation not recorded")?;
        for job in &chosen {
            cancelled
                .jobs
                .insert(job.job_id.clone(), job.submission_id.clone());
        }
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
            bail!(still_with_slurm(id, &live_job.slurm_job_id, &why))
        };
        if forced.contains(id) {
            return refuse("--forcerun asks to run it again".into());
        }
        if let Some(trace) = &live_job.trace
            && let Some(why) = trace.changed(job, &job_definition(job))
        {
            return refuse(why);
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
        // This process is the one waiting for these jobs, so no row owner
        // may hold its writing back: it is that owner.
        let (live, ended) = observe(self.executor, unfinished, SETTLES_ITS_OWN).await?;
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

// ---------------------------------------------------------------------------
// The record of the jobs of a run
// ---------------------------------------------------------------------------

/// `state.db` as the SLURM executor writes to and reads it while a run is
/// under way.
///
/// A detached run holds the submission lock for its whole submission and only
/// records what `sbatch` accepted. A run the scheduler drives submits one job
/// at a time and lives as long as the run, so it takes the lock for each
/// submission and gives it back at once: between `sbatch` and the record, no
/// other `ox` may read `state.db` as if nothing had been submitted (#85).
pub(super) struct Records {
    db: std::sync::Mutex<StateDb>,
    oxymake_dir: std::path::PathBuf,
    /// The session of a run the scheduler drives. Each of its submissions
    /// takes the lock itself, and its rows are its own to end.
    session: Option<String>,
    /// What SLURM said each job's allocation used, by OxyMake job ID. The
    /// run writes it into job history once the history rows exist: an
    /// update before them would touch nothing.
    used: Usage,
}

/// What SLURM said the allocations of a run's jobs used, shared between the
/// executor that read it and the run that writes the history rows.
pub(super) type Usage = Arc<std::sync::Mutex<HashMap<String, JobUsage>>>;

impl Records {
    fn with<T>(
        &self,
        f: impl FnOnce(&StateDb) -> Result<T, ox_state::error::StateError>,
    ) -> Result<T, String> {
        let db = self.db.lock().map_err(|e| e.to_string())?;
        f(&db).map_err(|e| e.to_string())
    }
}

impl JobRecords for Records {
    fn lock(&self) -> Result<Box<dyn Send>, String> {
        if self.session.is_none() {
            return Ok(Box::new(()));
        }
        super::submit_lock::SubmitLock::take(&self.oxymake_dir)
            .map(|lock| Box::new(lock) as Box<dyn Send>)
            .map_err(|e| format!("{e:#}"))
    }

    fn turn(&self, job: &JobId) -> Result<Turn, String> {
        let Some((status, holder)) = self.with(|db| db.job_holder(job.as_str()))? else {
            return Err(format!("state.db has no row to record job '{job}' in"));
        };
        Ok(match &self.session {
            _ if status == "cancelled" => Turn::Cancelled,
            Some(session) if holder.as_ref() != Some(session) => Turn::Taken,
            _ => Turn::Ours,
        })
    }

    fn recorded(&self, job: &JobId) -> Result<Option<Recorded>, String> {
        // Only a row that is still open: a number left by a submission whose
        // end is already written belongs to that attempt, not to this one,
        // and the job is submitted again.
        let row: Option<(String, Option<String>)> =
            self.with(|db| db.open_submission(job.as_str()))?;
        let Some((submission_id, log_path)) = row else {
            return Ok(None);
        };
        let Some(slurm_job_id) = SubmissionId::parse(&submission_id) else {
            return Err(format!(
                "state.db holds '{submission_id}' as the SLURM submission of job {job}, \
                 which is no job and no array task"
            ));
        };
        Ok(Some(Recorded {
            slurm_job_id,
            work_dir: log_path
                .as_deref()
                .map(Path::new)
                .and_then(Path::parent)
                .map(Path::to_path_buf),
        }))
    }

    fn record(&self, submissions: &[Submission]) -> Result<(), String> {
        let rows: Vec<(String, String, String)> = submissions
            .iter()
            .map(|job| {
                (
                    job.job_id.to_string(),
                    job.slurm_job_id.to_string(),
                    job.log_path.to_string_lossy().into_owned(),
                )
            })
            .collect();
        self.with(|db| db.record_submissions(&rows, self.session.as_deref()))
    }

    fn relocate(&self, job: &JobId, log_path: &Path) -> Result<(), String> {
        let log = log_path.to_string_lossy().into_owned();
        self.with(|db| db.relocate_log(job.as_str(), &log))
    }

    fn ended(&self, job: &JobId, record: &SacctRecord) {
        if let Ok(mut used) = self.used.lock() {
            used.insert(job.to_string(), usage_of(record));
        }
        let Some(session) = &self.session else {
            return;
        };
        let number = record.job_id.to_string();
        let cancelled = status_parser::is_cancelled(&record.state);
        if let Err(e) = self.with(|db| db.end_submission(job.as_str(), &number, session, cancelled))
        {
            eprintln!("warning: could not record that SLURM ended {job}: {e}");
        }
    }
}

/// What the SLURM executor needs to record this run's jobs and to take over
/// what an earlier one left: the jobs still in flight, what each job
/// computes, and `state.db` itself.
///
/// `session` is that of a run which submits its jobs one at a time while it
/// lives: each submission then takes the lock.
pub(super) fn submission_context(
    state_db: &Path,
    oxymake_dir: &Path,
    graph: &JobGraph,
    live: &HashMap<JobId, LiveJob>,
    skip_jobs: &HashSet<JobId>,
    session: Option<&str>,
    used: &Usage,
) -> Result<SubmissionContext> {
    let db = StateDb::open(state_db).with_context(|| {
        format!(
            "nothing was submitted: {} could not be opened to record the jobs",
            state_db.display()
        )
    })?;
    Ok(SubmissionContext {
        in_flight: live
            .iter()
            .map(|(id, job)| (id.clone(), job.slurm_job_id.clone()))
            .collect(),
        definitions: graph
            .job_ids()
            .into_iter()
            .filter(|id| !skip_jobs.contains(*id))
            .filter_map(|id| graph.get_job(id))
            .map(|job| (job.id.clone(), job_definition(job)))
            .collect(),
        records: Some(Arc::new(Records {
            db: std::sync::Mutex::new(db),
            oxymake_dir: oxymake_dir.to_path_buf(),
            session: session.map(str::to_owned),
            used: Arc::clone(used),
        })),
        ..Default::default()
    })
}

/// A record that counts the jobs it has taken.
///
/// A submission refused half-way leaves the jobs SLURM already accepted
/// running; the count is what the error tells the user to run again for.
pub(super) struct Counted {
    inner: Arc<dyn JobRecords>,
    accepted: Arc<std::sync::atomic::AtomicUsize>,
}

impl Counted {
    pub(super) fn new(
        inner: Arc<dyn JobRecords>,
        accepted: Arc<std::sync::atomic::AtomicUsize>,
    ) -> Self {
        Self { inner, accepted }
    }
}

impl JobRecords for Counted {
    fn lock(&self) -> Result<Box<dyn Send>, String> {
        self.inner.lock()
    }

    fn turn(&self, job: &JobId) -> Result<Turn, String> {
        self.inner.turn(job)
    }

    fn recorded(&self, job: &JobId) -> Result<Option<Recorded>, String> {
        self.inner.recorded(job)
    }

    fn record(&self, submissions: &[Submission]) -> Result<(), String> {
        self.inner.record(submissions)?;
        self.accepted
            .fetch_add(submissions.len(), std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    fn relocate(&self, job: &JobId, log_path: &Path) -> Result<(), String> {
        self.inner.relocate(job, log_path)
    }

    fn ended(&self, job: &JobId, record: &SacctRecord) {
        self.inner.ended(job, record);
    }
}

/// Write what SLURM said the allocations of this run's jobs used.
///
/// Called once the history rows exist: `record_job_usage` updates a row and
/// would otherwise touch nothing. A job accounting said nothing about keeps
/// its figures empty and counts in `hours_unknown` (#85).
pub(super) fn record_usage(db: &StateDb, run_id: &str, used: &Usage) {
    let Ok(used) = used.lock() else {
        return;
    };
    for (job_id, usage) in used.iter() {
        if let Err(e) = db.record_job_usage(run_id, job_id, usage) {
            eprintln!("warning: could not record what job {job_id} used: {e}");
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

    /// Losing the command here would leave the jobs of a finished `ox run`
    /// unread, with nothing to say why (#107).
    #[test]
    fn a_mistake_in_a_condition_does_not_lose_the_command() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("Oxymakefile.toml");
        std::fs::write(
            &path,
            r#"format_version = "2"
ox_version = ">=0.1.0"
[executor.slurm]
api_url = "http://a:6820"
token_cmd = "mint"
[rule.a]
output = ["{s}.txt"]
shell = "echo {s} > {output}"
when = { op = "regex", field = "nosuch", pattern = "[" }
"#,
        )
        .unwrap();
        let read = file_token(path.to_str().unwrap());
        assert_eq!(read.token_cmd.as_deref(), Some("mint"));
        assert!(read.addresses.iter().any(|a| a == "http://a:6820"));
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
