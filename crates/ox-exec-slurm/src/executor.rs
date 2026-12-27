//! SLURM executor — submits jobs to SLURM clusters via `sbatch` and polls
//! completion via `sacct`/`squeue`.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

use ox_core::event::EventBus;
use ox_core::model::{ConcreteJob, Event, JobId};
use ox_core::traits::executor::*;

use crate::error::SlurmError;
use crate::job_array::{self, JobArrayConfig};
use crate::job_trace::JobTrace;
use crate::slurm_cli::Interruption;
use crate::slurm_rest::SlurmRestClient;
use crate::status_parser;
use crate::submission::SubmissionId;
use crate::{job_script, slurm_cli, slurm_rest};

/// Shortest time between two questions to SLURM when `[executor.slurm]` names
/// no `poll_interval`. A whole site shares one controller, so a job that runs
/// for ten hours must not be asked about every few seconds; a cluster of
/// one's own can be told to ask more often.
pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(30);

/// How far that time grows while no job changes state.
pub const POLL_BACKOFF: u32 = 4;

/// Where the directory of each array of a run goes. A job's own directory is
/// `<run>/<job id>`, so arrays sit one level down and no job id can take the
/// name of one.
const ARRAYS: &str = "arrays";

/// The script one `sbatch` submits for a whole array.
const ARRAY_SCRIPT: &str = "array.sh";

/// What `slurmrestd` cannot be asked. Its job endpoints take a number, and a
/// task of an array has none of its own: the number is the array's, which
/// names every task of it.
fn rest_has_no_task(id: &SubmissionId) -> SlurmError {
    SlurmError::SubmitFailed(format!(
        "slurmrestd has no endpoint for {id}, one task of a job array; \
         `--slurm-api` submits one job per rule instance"
    ))
}

/// Configuration for the SLURM executor.
#[derive(Debug, Clone)]
pub struct SlurmConfig {
    /// SLURM partition to submit to (default: cluster default).
    pub partition: Option<String>,
    /// SLURM account for resource accounting.
    pub account: Option<String>,
    /// Maximum concurrent submitted jobs (rate limiting).
    pub max_submit: Option<usize>,
    /// Base directory for job scripts and logs (must be on shared filesystem).
    pub staging_dir: PathBuf,
    /// Minimum polling interval for adaptive backoff.
    pub poll_interval_min: Duration,
    /// Maximum polling interval for adaptive backoff.
    pub poll_interval_max: Duration,
    /// Extra `sbatch` flags passed through verbatim. Configuration, so a
    /// rule's resources override whichever of them name the same option.
    pub extra_flags: Vec<String>,
    /// SLURM options never sent, on either path: long option names, for a
    /// site that refuses them. Dropping an option this way is silent.
    pub omit_flags: Vec<String>,
    /// SLURM QOS for job submissions.
    pub qos: Option<String>,
    /// Job array configuration for wildcard-expanded rules.
    pub job_array: JobArrayConfig,
    /// slurmrestd API URL. When set, the executor uses the REST API instead of
    /// CLI commands (sbatch/sacct/squeue). Example: `http://localhost:6820`.
    pub api_url: Option<String>,
    /// Shell command to execute to obtain a JWT token before REST submissions.
    /// The command's stdout (trimmed) is used as the token value.
    /// Example: `"scontrol token lifespan=3600"` or `"gcloud auth print-access-token"`.
    pub token_cmd: Option<String>,
}

impl Default for SlurmConfig {
    fn default() -> Self {
        Self {
            partition: None,
            account: None,
            max_submit: None,
            staging_dir: PathBuf::from(".oxymake/runs"),
            poll_interval_min: DEFAULT_POLL_INTERVAL,
            poll_interval_max: DEFAULT_POLL_INTERVAL * POLL_BACKOFF,
            extra_flags: vec![],
            omit_flags: vec![],
            qos: None,
            job_array: JobArrayConfig::default(),
            api_url: None,
            token_cmd: None,
        }
    }
}

/// A job accepted by SLURM.
#[derive(Debug, Clone)]
pub struct Submission {
    pub job_id: JobId,
    /// What SLURM answered: a job of its own, or one task of an array.
    pub slurm_job_id: SubmissionId,
    /// Standard output and error of the job, in the job's directory.
    pub log_path: PathBuf,
}

/// Where an earlier run left a job: what SLURM numbered it, and the directory
/// it writes its log, its record and its end in.
#[derive(Debug, Clone)]
pub struct Recorded {
    pub slurm_job_id: SubmissionId,
    /// The directory the recorded log is in. It is the job's own until the
    /// `ox` that read its end puts the log with those of the project, and it
    /// may then be that shared one. Absent when no log was recorded.
    pub work_dir: Option<PathBuf>,
}

/// Whose turn it is to submit a job, as the record says once it is locked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Turn {
    /// This run's, which took the job and has it still.
    Ours,
    /// Nobody's: the job was cancelled since this run took it.
    Cancelled,
    /// Another run's: this one was stopped for so long that it read as dead.
    Taken,
}

/// The record of the jobs of a run, as the caller keeps it.
///
/// A job submitted to SLURM outlives the `ox` process that submitted it — a
/// lost ssh session is enough — so the number `sbatch` answers has to be kept
/// before anything else happens, and the run that follows has to find it
/// there instead of submitting the job a second time (#85).
pub trait JobRecords: Send + Sync {
    /// Taken before `sbatch` and dropped once the submission is recorded.
    /// Between the two no other `ox` may read the record as if nothing had
    /// been submitted. Dropping the returned value releases it.
    fn lock(&self) -> Result<Box<dyn Send>, String>;

    /// Whether this run may submit `job`, read under that lock.
    fn turn(&self, job: &JobId) -> Result<Turn, String>;

    /// What the record holds for `job`, read under that lock: a job an
    /// earlier run left with SLURM is waited for, not submitted again.
    fn recorded(&self, job: &JobId) -> Result<Option<Recorded>, String>;

    /// Record what SLURM accepted, before the lock is released. An error
    /// means that nothing leads to these jobs: the caller cancels them.
    fn record(&self, submissions: &[Submission]) -> Result<(), String>;

    /// Say where the job's log is now that its directory is gone.
    fn relocate(&self, job: &JobId, log_path: &Path) -> Result<(), String>;

    /// How SLURM says the job ended, and what its allocation used: the hours
    /// of a job this process waited for come from that same answer, and are
    /// unknown only when accounting did not give them.
    ///
    /// Until this is called SLURM may still have the job, and the record must
    /// lead back to it: a run that stops waiting calls its jobs cancelled or
    /// failed whether or not SLURM did as it was told.
    fn ended(&self, job: &JobId, record: &slurm_cli::SacctRecord);
}

/// What [`SlurmExecutor::submit_dag`] needs to know beyond the graph and the
/// jobs to skip. [`SlurmExecutor::execute`] reads the same context, because a
/// run the scheduler drives submits one job at a time and records it the same
/// way.
#[derive(Default, Clone)]
pub struct SubmissionContext {
    /// Jobs of an earlier run that are still queued or running, with their
    /// SLURM IDs. They are not submitted again; jobs that need them depend
    /// on them.
    pub in_flight: HashMap<JobId, SubmissionId>,
    /// Identity of what each job computes, kept in the job's directory for a
    /// later run to compare.
    pub definitions: HashMap<JobId, String>,
    /// Where each job is recorded as soon as SLURM accepts it and before the
    /// next one, so that a submission cut short does not lose the jobs SLURM
    /// already has.
    pub records: Option<Arc<dyn JobRecords>>,
    /// Whether the user stopped the run, read before each submission.
    pub interruption: Arc<Interruption>,
}

impl std::fmt::Debug for SubmissionContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubmissionContext")
            .field("in_flight", &self.in_flight)
            .field("definitions", &self.definitions.len())
            .field("records", &self.records.is_some())
            .field("interruption", &self.interruption)
            .finish()
    }
}

/// What one question to SLURM answered about one job.
enum Seen {
    /// SLURM answered for the job.
    Known(Box<slurm_cli::SacctRecord>),
    /// The question succeeded and named neither the job nor its end. The
    /// count is how many rounds in a row have been like that.
    Absent(u32),
    /// The question failed, so nothing may be concluded about any job it
    /// asked about.
    Unavailable,
}

/// One question about every job in flight, shared by the jobs of a mixed run.
///
/// Each job has its own call to [`SlurmExecutor::execute`], and a site's
/// controller is shared by everyone on it: whoever finds the last answer too
/// old asks for all the jobs at once, and the others read that answer. A job
/// submitted between two rounds waits for the next one.
#[derive(Debug, Default)]
struct Round {
    /// When the next question is due. Absent until a job first waits, so the
    /// first question comes one interval after that, as a job's own loop did.
    due_at: Option<Instant>,
    /// Time between this question and the next.
    interval: Duration,
    /// How many questions have been asked. A caller reads each answer once.
    number: u64,
    /// The jobs the last question asked about.
    asked: HashSet<SubmissionId>,
    /// What it answered, or `None` when it failed.
    answer: Option<HashMap<SubmissionId, slurm_cli::SacctRecord>>,
    /// The state each job was last answered to be in, to see a change.
    state: HashMap<SubmissionId, String>,
    /// Rounds in a row in which a job was asked about and not answered for.
    /// Counted per job and per round, so a caller that reads an answer late
    /// neither skips nor repeats a round.
    absent: HashMap<SubmissionId, u32>,
}

impl Round {
    fn seen(&self, slurm_job_id: &SubmissionId) -> Seen {
        let Some(answer) = &self.answer else {
            return Seen::Unavailable;
        };
        match answer.get(slurm_job_id) {
            Some(record) => Seen::Known(Box::new(record.clone())),
            None => Seen::Absent(self.absent.get(slurm_job_id).copied().unwrap_or_default()),
        }
    }
}

/// What a job SLURM no longer answers for becomes.
#[derive(Debug, PartialEq)]
enum Absent<T> {
    /// It ended, and its own directory says how.
    Ended(T),
    /// SLURM does not have it and it left no end behind.
    Lost,
    /// Nothing is concluded yet.
    Waiting,
}

/// What to do with a job SLURM no longer answers for.
///
/// Its own end record settles it whatever the interface: `slurmrestd` forgets
/// a finished job once `MinJobAge` has passed, so a round that misses the
/// window would otherwise wait for ever. Without that record the CLI declares
/// it lost — `sacct` knows every job of the day — while `slurmrestd` keeps
/// waiting, because it may not show a job it has just accepted.
///
/// A run that submits its jobs one by one never waits for a task of an
/// array, but one that adopts what an earlier run left may: a detached run
/// submits a sweep as an array, and a local rule can be active again by the
/// time the next run takes those tasks over. SLURM keeps no record of a task
/// cancelled before it started, so [`never_ran`] settles that case.
fn absent_outcome<T>(end: Option<T>, cli: bool) -> Absent<T> {
    match (end, cli) {
        (Some(end), _) => Absent::Ended(end),
        (None, true) => Absent::Lost,
        (None, false) => Absent::Waiting,
    }
}

/// Whether a job SLURM has no answer for never ran.
///
/// A task of an array whose log SLURM never opened did not run: what it
/// waited for failed, or it was cancelled before it started. SLURM keeps no
/// record of either, and a task that did run is judged like any other job —
/// even one whose environment could not be prepared and that recorded
/// nothing itself (#75).
pub fn never_ran(slurm_job_id: &SubmissionId, has_log: bool) -> bool {
    slurm_job_id.task().is_some() && !has_log
}

/// What to say when a job SLURM accepted could not be recorded.
///
/// A number `state.db` does not hold can neither be cancelled nor adopted,
/// so the job is taken back at once and the message names it. When the
/// cancellation could not be made either, the message says so and leaves the
/// `scancel` to the operator: what `ox` records must be what happened.
fn unrecorded_job(
    job_id: &JobId,
    submitted: &SubmissionId,
    failure: &str,
    cancelled: Result<(), SlurmError>,
) -> SlurmError {
    let taken_back = match cancelled {
        Ok(()) => format!("it has been cancelled ('scancel {submitted}')"),
        Err(e) => format!("cancelling it failed too ({e}); cancel it with 'scancel {submitted}'"),
    };
    SlurmError::SubmitFailed(format!(
        "SLURM accepted {job_id} as job {submitted}, which could not be recorded: {failure}; {taken_back}"
    ))
}

/// What to say when SLURM accepted a submission that could not be recorded.
///
/// A job `state.db` does not know can neither be cancelled nor adopted by the
/// next run, so the message names what SLURM holds as one `sbatch` left it,
/// and the single `scancel` that takes it back: for an array, the array
/// itself and not its tasks one by one (#75).
fn unrecorded(unit: &job_array::Unit, submitted: &SubmissionId, failure: &str) -> SlurmError {
    let what = if unit.is_array() {
        format!(
            "the {} jobs of rule '{}' as array {submitted}",
            unit.tasks.len(),
            unit.rule
        )
    } else {
        format!("{} as job {submitted}", unit.tasks[0].job)
    };
    SlurmError::SubmitFailed(format!(
        "SLURM accepted {what}, which could not be recorded: {failure}; cancel it with 'scancel {submitted}'"
    ))
}

/// What `sbatch` said of an array it refused, and what to do about it.
///
/// Every task counts as a job against the limits a site sets on how many one
/// may submit at once (`MaxSubmitJobs`, `QOSMaxSubmitJobPerUserLimit`,
/// `AssocMaxSubmitJobLimit`), and an array over the limit is refused whole,
/// every time — where one submission per job fills what the site allows and
/// leaves the rest to the run that follows (#68, #75).
fn submit_refusal(unit: &job_array::Unit, refusal: SlurmError) -> SlurmError {
    const LIMITS: [&str; 4] = [
        "MaxSubmitJobs",
        "QOSMaxSubmitJobPerUser",
        "AssocMaxSubmitJob",
        "violates accounting/QOS policy",
    ];
    let said = refusal.to_string();
    if !unit.is_array() || !LIMITS.iter().any(|limit| said.contains(limit)) {
        return refusal;
    }
    SlurmError::SubmitFailed(format!(
        "{said}. The {} jobs of rule '{}' were submitted as one array, and each task of an array counts \
         as a job against the limit the site sets on how many may be submitted at once; an array over \
         that limit is refused whole. Set `[executor.slurm.job_array] enabled = false` to submit this \
         rule one job at a time instead: as many as the site takes now, the others in the run that \
         follows",
        unit.tasks.len(),
        unit.rule
    ))
}

/// Where a job this process has in hand stands with SLURM.
///
/// Jobs are submitted one at a time, so a run of many jobs has some that wait
/// their turn, and one `sbatch` has and has not numbered. Whoever cancels a job
/// must not leave either to reach SLURM behind it (#85).
#[derive(Debug)]
enum Standing {
    /// `sbatch` has the job: its number is about to be known.
    Submitting,
    /// SLURM has the job under this number.
    At(SubmissionId),
    /// SLURM took the order to cancel the job of this number, and has not
    /// said that it ended.
    Ending(SubmissionId),
    /// Cancelled before `sbatch` was asked: the job is not submitted.
    Withdrawn,
}

impl Standing {
    fn number(&self) -> Option<&SubmissionId> {
        match self {
            Self::At(id) | Self::Ending(id) => Some(id),
            Self::Submitting | Self::Withdrawn => None,
        }
    }
}

/// What became of a job this run had to give to SLURM.
enum Placed {
    /// SLURM has it: its number, and the directory it writes in.
    At(SubmissionId, PathBuf),
    /// It was cancelled before SLURM had it.
    Cancelled,
    /// An earlier run left SLURM another job under the same name. The two
    /// would write the same files, so this one cannot run yet.
    Refused(String),
}

/// What a job another `ox` left with SLURM is to this run.
#[derive(Debug, PartialEq)]
enum Left {
    /// The job this run wants: it waits for that one.
    Ours,
    /// Nothing to wait for: this run submits its own.
    Nothing,
    /// A job of the same name that computes something else, and why.
    Other(String),
}

/// Judge a job a peer left, from the `state` SLURM gives it, the exit code its
/// own record ends with, and what `changed` since it was submitted.
///
/// A completion is this run's as well. A failure or a cancellation is not: it
/// was about the run of the peer, and this one submits the job again, as a run
/// started later would (ADR-012). A job SLURM does not know has ended, except
/// through `slurmrestd`, which may not show one it has just accepted.
fn left_by_a_peer(
    state: Option<&str>,
    exit_code: Option<i32>,
    changed: Option<String>,
    cli: bool,
) -> Left {
    let (over, completed) = match state {
        Some(state) => (
            status_parser::is_terminal(state),
            status_parser::slurm_state_to_job_status(state) == JobStatus::Completed,
        ),
        None => (exit_code.is_some() || cli, exit_code == Some(0)),
    };
    match changed {
        Some(why) if !over => Left::Other(why),
        None if !over || completed => Left::Ours,
        _ => Left::Nothing,
    }
}

/// Why a job that SLURM still has keeps this run from running its own.
pub fn still_with_slurm(job: &JobId, slurm_job_id: &SubmissionId, why: &str) -> String {
    format!(
        "job '{job}' is still with SLURM (job {slurm_job_id}), but {why}; cancel it with \
         'ox cancel {job}' or wait for its end, then run again"
    )
}

/// Workspace state held between `prepare_workspace` and `finalize_workspace`.
#[derive(Debug)]
#[allow(dead_code)] // Fields used in finalize_workspace production impl
struct SlurmWorkspaceState {
    script_path: PathBuf,
    job_staging_dir: PathBuf,
}

/// SLURM executor — submits OxyMake jobs to a SLURM cluster.
///
/// # Usage
///
/// ```no_run
/// use ox_exec_slurm::{SlurmExecutor, SlurmConfig};
/// use ox_core::event::EventBus;
///
/// let config = SlurmConfig {
///     partition: Some("gpu".into()),
///     account: Some("my-lab".into()),
///     staging_dir: "/scratch/oxymake".into(),
///     ..SlurmConfig::default()
/// };
/// let executor = SlurmExecutor::new(config, EventBus::new());
/// ```
#[derive(Debug)]
pub struct SlurmExecutor {
    config: SlurmConfig,
    /// Where each job stands with SLURM, by OxyMake job ID.
    standing: Mutex<HashMap<String, Standing>>,
    /// Told when a submission has ended, whatever it gave.
    numbered: tokio::sync::Notify,
    /// Nodes that failed during this run — excluded from future submissions.
    excluded_nodes: Arc<Mutex<HashSet<String>>>,
    /// Event bus for structured diagnostic output.
    event_bus: EventBus,
    /// Jobs to skip (cached) during DAG submission.
    /// Set via [`set_skip_jobs`] before calling [`submit_dag`].
    skip_jobs: Mutex<HashSet<JobId>>,
    /// Set via [`set_submission_context`](Self::set_submission_context).
    submission: Mutex<SubmissionContext>,
    /// REST API client (present when `config.api_url` is set).
    rest_client: Option<SlurmRestClient>,
    /// One question per round for every job in flight.
    round: Mutex<Round>,
    /// One submission at a time in this process: see [`Self::place`].
    submitting: Mutex<()>,
    /// The directory of a job this run adopted rather than submitted: the
    /// one the earlier run gave it, which holds its log and its end.
    adopted: Mutex<HashMap<String, PathBuf>>,
    /// Jobs this process has already submitted or adopted. A retry asks for
    /// the same job again while its row still holds the number of the
    /// attempt that failed: only the first attempt may adopt it, or the
    /// retry would wait for a job that has already ended (#85).
    attempted: Mutex<HashSet<String>>,
    /// Jobs SLURM ended by a cancellation. A cancellation is a decision,
    /// not a fault, so the scheduler does not retry them (#85). Read
    /// without awaiting, from [`Executor::ended_cancelled`].
    cancelled: std::sync::Mutex<HashSet<String>>,
}

/// Resolve a JWT token for slurmrestd authentication.
///
/// Priority: `token_cmd` output > `SLURM_JWT` env var > `None`.
fn resolve_token(token_cmd: &Option<String>) -> Option<String> {
    if let Some(cmd) = token_cmd {
        match std::process::Command::new("sh").args(["-c", cmd]).output() {
            Ok(output) if output.status.success() => {
                // `scontrol token`, the documented command, prints
                // `SLURM_JWT=<token>`; sent verbatim that makes a malformed
                // header. A command that prints a bare token is unchanged.
                let token = String::from_utf8_lossy(&output.stdout).trim().to_string();
                let token = token
                    .strip_prefix("SLURM_JWT=")
                    .unwrap_or(&token)
                    .to_string();
                if !token.is_empty() {
                    return Some(token);
                }
                eprintln!("warning: token_cmd produced empty output, falling back to SLURM_JWT");
            }
            Ok(output) => {
                let stderr = String::from_utf8_lossy(&output.stderr);
                eprintln!(
                    "warning: token_cmd failed (exit {}): {stderr}",
                    output.status
                );
            }
            Err(e) => {
                eprintln!("warning: failed to execute token_cmd: {e}");
            }
        }
    }
    std::env::var("SLURM_JWT").ok()
}

impl SlurmExecutor {
    /// Current state of each of `slurm_job_ids`, in as few queries as the
    /// interface allows. A job absent from the result is known neither to
    /// accounting nor to the queue; an error means nothing may be concluded
    /// about the absent ones.
    pub async fn observe(
        &self,
        slurm_job_ids: &[SubmissionId],
    ) -> Result<HashMap<SubmissionId, slurm_cli::SacctRecord>, SlurmError> {
        let Some(ref client) = self.rest_client else {
            return slurm_cli::observe(slurm_job_ids).await;
        };
        let mut jobs = HashMap::new();
        for id in slurm_job_ids {
            let number = id.number().ok_or_else(|| rest_has_no_task(id))?;
            if let Some(info) = client.get_job(number).await? {
                jobs.insert(id.clone(), SlurmRestClient::job_info_to_sacct_record(&info));
            }
        }
        Ok(jobs)
    }

    /// What the next round of questions says about `slurm_job_id`.
    ///
    /// `read` is the round this caller last read: it never reads an answer
    /// twice, and a job submitted after the last question waits for the next
    /// one. Whoever finds a question due asks it, for every job in flight;
    /// the others wait on it and read its answer.
    async fn next_round(&self, slurm_job_id: &SubmissionId, read: u64) -> (u64, Seen) {
        loop {
            let mut round = self.round.lock().await;
            if round.number > read && round.asked.contains(slurm_job_id) {
                return (round.number, round.seen(slurm_job_id));
            }
            if round.interval.is_zero() {
                round.interval = self.config.poll_interval_min;
            }
            let now = Instant::now();
            let next = now + round.interval;
            let due = *round.due_at.get_or_insert(next);
            if let Some(wait) = due.checked_duration_since(now) {
                drop(round);
                tokio::time::sleep(wait).await;
                continue;
            }
            // The lock is held across the question, so one of them is asked
            // and every other job of the round reads its answer.
            let ids = self.numbers().await;
            let answer = self.observe(&ids).await.ok();
            let asked: HashSet<SubmissionId> = ids.iter().cloned().collect();
            round.state.retain(|id, _| asked.contains(id));
            round.absent.retain(|id, _| asked.contains(id));
            // A failed question says nothing, so it does not slow the next
            // one down either.
            let mut changed = answer.is_none();
            if let Some(answer) = &answer {
                for id in &ids {
                    let state = answer.get(id).map(|record| record.state.clone());
                    changed |= round.state.get(id).cloned() != state;
                    match state {
                        Some(state) => {
                            round.state.insert(id.clone(), state);
                            round.absent.remove(id);
                        }
                        None => {
                            *round.absent.entry(id.clone()).or_default() += 1;
                        }
                    }
                }
            }
            let interval = if changed {
                self.config.poll_interval_min
            } else {
                round
                    .interval
                    .mul_f64(1.5)
                    .min(self.config.poll_interval_max)
            };
            round.interval = interval;
            round.asked = asked;
            round.answer = answer;
            round.number += 1;
            round.due_at = Some(Instant::now() + interval);
            return (round.number, round.seen(slurm_job_id));
        }
    }

    /// Create a new SLURM executor with the given configuration and event bus.
    ///
    /// If `config.api_url` is set, the executor creates a REST client for
    /// slurmrestd. Token resolution order:
    /// 1. `config.token_cmd` — executed to obtain a fresh JWT token
    /// 2. `SLURM_JWT` environment variable
    /// 3. No token (unauthenticated)
    pub fn new(config: SlurmConfig, event_bus: EventBus) -> Self {
        let rest_client = config.api_url.as_ref().map(|url| {
            let user = std::env::var("USER")
                .or_else(|_| std::env::var("SLURM_USER"))
                .unwrap_or_else(|_| "root".to_string());
            let token = resolve_token(&config.token_cmd);
            SlurmRestClient::new(url.clone(), user, token)
        });
        Self {
            config,
            standing: Mutex::new(HashMap::new()),
            numbered: tokio::sync::Notify::new(),
            excluded_nodes: Arc::new(Mutex::new(HashSet::new())),
            event_bus,
            skip_jobs: Mutex::new(HashSet::new()),
            submission: Mutex::new(SubmissionContext::default()),
            rest_client,
            round: Mutex::new(Round::default()),
            submitting: Mutex::new(()),
            adopted: Mutex::new(HashMap::new()),
            attempted: Mutex::new(HashSet::new()),
            cancelled: std::sync::Mutex::new(HashSet::new()),
        }
    }

    /// Shortest time between two questions to SLURM, from `poll_interval`.
    pub fn poll_interval(&self) -> Duration {
        self.config.poll_interval_min
    }

    /// Longest, reached while no job changes state.
    pub fn poll_interval_max(&self) -> Duration {
        self.config.poll_interval_max
    }

    /// Whether this executor is using the REST API mode.
    pub fn is_rest_mode(&self) -> bool {
        self.rest_client.is_some()
    }

    /// Set the jobs to skip (cached) during the next DAG submission.
    ///
    /// Call this before `submit_dag()` to ensure cached jobs are omitted
    /// from the submission. Only uncached jobs will be submitted via `sbatch`.
    pub async fn set_skip_jobs(&self, jobs: HashSet<JobId>) {
        *self.skip_jobs.lock().await = jobs;
    }

    /// Those of `slurm_job_ids` that have not completed successfully.
    ///
    /// SLURM forgets a job some minutes after its end (`MinJobAge`) and then
    /// refuses it as a dependency, although accounting still has its success.
    async fn unfinished(
        &self,
        slurm_job_ids: &[SubmissionId],
    ) -> Result<Vec<SubmissionId>, SlurmError> {
        let jobs = self.observe(slurm_job_ids).await?;
        Ok(slurm_job_ids
            .iter()
            .filter(|id| {
                jobs.get(*id).is_none_or(|record| {
                    status_parser::slurm_state_to_job_status(&record.state) != JobStatus::Completed
                })
            })
            .cloned()
            .collect())
    }

    /// Set the context of the next submission, whichever path makes it.
    /// Call this before `submit_dag()`, or before the scheduler dispatches
    /// the first job of a run it drives.
    pub async fn set_submission_context(&self, context: SubmissionContext) {
        *self.submission.lock().await = context;
    }

    /// Where the jobs of this run are recorded, when the caller keeps a
    /// record at all.
    async fn records(&self) -> Option<Arc<dyn JobRecords>> {
        self.submission.lock().await.records.clone()
    }

    async fn interruption(&self) -> Arc<Interruption> {
        Arc::clone(&self.submission.lock().await.interruption)
    }

    /// Identity of what `job` computes, written beside its script so a later
    /// run can tell whether its rule has changed.
    async fn definition_of(&self, job: &JobId) -> Option<String> {
        self.submission.lock().await.definitions.get(job).cloned()
    }

    /// Cancel jobs by SLURM ID. Jobs that have already ended are not an error.
    pub async fn cancel_slurm_jobs(
        &self,
        slurm_job_ids: &[SubmissionId],
    ) -> Result<(), SlurmError> {
        let Some(ref client) = self.rest_client else {
            return slurm_cli::scancel(slurm_job_ids).await;
        };
        for id in slurm_job_ids {
            client
                .cancel_job(id.number().ok_or_else(|| rest_has_no_task(id))?)
                .await?;
        }
        Ok(())
    }

    /// Cancel one job of this process, and say so when that failed: whoever
    /// asked may have no one to report it to, and SLURM still has the job.
    async fn take_back(&self, slurm_job_id: &SubmissionId) -> Result<(), SlurmError> {
        let cancelled = self
            .cancel_slurm_jobs(std::slice::from_ref(slurm_job_id))
            .await;
        if let Err(e) = &cancelled {
            eprintln!("warning: SLURM job {slurm_job_id} was not cancelled: {e}");
        }
        cancelled
    }

    /// Emit a structured diagnostic message on the event bus.
    fn emit_message(&self, message: impl Into<String>) {
        self.event_bus.emit(Event::ExecutorMessage {
            executor: "slurm".into(),
            message: message.into(),
        });
    }

    /// Get the list of excluded nodes (for reporting at workflow end).
    pub async fn excluded_nodes(&self) -> Vec<String> {
        self.excluded_nodes.lock().await.iter().cloned().collect()
    }

    /// Take note of how SLURM says a job of this run ended.
    async fn ended(
        &self,
        job_id: &JobId,
        record: &slurm_cli::SacctRecord,
        ctx: &ExecContext,
    ) -> JobResult {
        if status_parser::is_cancelled(&record.state) {
            self.note_cancellation(job_id);
        }
        if let Some(records) = self.records().await {
            records.ended(job_id, record);
        }
        self.standing.lock().await.remove(job_id.as_str());
        let log_path = ctx.log_dir.join(format!("{job_id}.log"));
        record_to_job_result(job_id, record, log_path)
    }

    /// Keep a cancellation apart from a fault, so the scheduler does not
    /// retry it. A time limit, a lost node, a preemption and memory stay
    /// failures.
    fn note_cancellation(&self, job_id: &JobId) {
        if let Ok(mut cancelled) = self.cancelled.lock() {
            cancelled.insert(job_id.to_string());
        }
    }

    /// The jobs SLURM has from this process, by number.
    async fn numbers(&self) -> Vec<SubmissionId> {
        let standing = self.standing.lock().await;
        let numbers = standing.values().filter_map(Standing::number);
        numbers.cloned().collect()
    }

    /// Submit one job and return what SLURM numbered it.
    async fn submit(
        &self,
        job: &ConcreteJob,
        script_path: &Path,
        ctx: &ExecContext,
        interruption: &Interruption,
    ) -> Result<SubmissionId, SlurmError> {
        let slurm_job_id = if let Some(ref client) = self.rest_client {
            let script_content = tokio::fs::read_to_string(script_path).await?;
            let work_dir = script_path.parent().unwrap_or(script_path);
            let log_path = work_dir.join(job_script::log_name("%j"));
            let excluded: Vec<String> = self.excluded_nodes.lock().await.iter().cloned().collect();
            let request = slurm_rest::build_submit_request(&slurm_rest::SubmitParams {
                script: &script_content,
                job_name: &format!("ox_{}_{}", job.rule, job.id),
                config: &self.config,
                log_path: &log_path.display().to_string(),
                excluded_nodes: &excluded,
                working_dir: &ctx.project_dir.display().to_string(),
                env_vars: &std::collections::HashMap::new(),
                options: &job_script::options(job, &self.config)?,
            });
            SubmissionId::of_job(client.submit_job(&request).await?)
        } else {
            slurm_cli::sbatch(script_path, interruption).await?
        };
        self.emit_message(format!("Submitted {} as SLURM job {slurm_job_id}", job.id));
        Ok(slurm_job_id)
    }

    /// Give `job` to SLURM, or take over what an earlier run gave it, and
    /// keep where the job then stands.
    async fn place(
        &self,
        job: &ConcreteJob,
        script_path: &Path,
        ctx: &ExecContext,
    ) -> Result<Placed, SlurmError> {
        // One at a time in this process: the lock a record is taken under
        // belongs to the operating system, and a second waiter would block a
        // runtime thread while this one awaits `sbatch`.
        let _one_at_a_time = self.submitting.lock().await;
        let placed = match self.records().await {
            Some(records) => self.place_recorded(job, script_path, ctx, &records).await,
            // Without a record there is nothing to adopt and nothing to keep
            // the number in: a submission by `submit_dag` records its own.
            None => self.sbatch(job, script_path, ctx).await,
        };
        let withdrawn = {
            let mut standing = self.standing.lock().await;
            let before = standing.remove(job.id.as_str());
            if let Ok(Placed::At(id, _)) = &placed {
                standing.insert(job.id.to_string(), Standing::At(id.clone()));
            }
            matches!(before, Some(Standing::Withdrawn))
        };
        self.numbered.notify_waiters();
        match placed {
            // Cancelled while it was being taken over: SLURM has it all the
            // same, under the number the record gave.
            Ok(Placed::At(id, _)) if withdrawn => {
                let _ = self.take_back(&id).await;
                self.standing.lock().await.remove(job.id.as_str());
                Ok(Placed::Cancelled)
            }
            placed => placed,
        }
    }

    /// Submit `job`, unless it was cancelled while it waited its turn.
    async fn sbatch(
        &self,
        job: &ConcreteJob,
        script_path: &Path,
        ctx: &ExecContext,
    ) -> Result<Placed, SlurmError> {
        {
            let mut standing = self.standing.lock().await;
            if matches!(standing.get(job.id.as_str()), Some(Standing::Withdrawn)) {
                return Ok(Placed::Cancelled);
            }
            standing.insert(job.id.to_string(), Standing::Submitting);
        }
        let interruption = self.interruption().await;
        match self.submit(job, script_path, ctx, &interruption).await {
            Ok(id) => Ok(Placed::At(id, directory_of(script_path))),
            Err(SlurmError::Interrupted) => Ok(Placed::Cancelled),
            Err(refusal) => Err(refusal),
        }
    }

    /// The same, for a run that keeps a record of its jobs: it takes over the
    /// job an earlier run left with SLURM, and records its own submission
    /// before anything else may read that record.
    ///
    /// The record is locked from before `sbatch` until the number is in it.
    /// A number that could not be recorded is cancelled at once: no later
    /// command could reach that job, and the next run would submit it again.
    /// That goes for a retry too. A machine put to sleep between the claim and
    /// the submission wakes to find that a peer has submitted the job.
    async fn place_recorded(
        &self,
        job: &ConcreteJob,
        script_path: &Path,
        ctx: &ExecContext,
        records: &Arc<dyn JobRecords>,
    ) -> Result<Placed, SlurmError> {
        let failed = |message: String| SlurmError::SubmitFailed(message);
        let taking = Arc::clone(records);
        let locked = tokio::task::spawn_blocking(move || taking.lock())
            .await
            .map_err(|e| failed(format!("could not take the submission lock: {e}")))?
            .map_err(failed)?;
        match records.turn(&job.id).map_err(failed)? {
            Turn::Ours => {}
            Turn::Cancelled => return Ok(Placed::Cancelled),
            Turn::Taken => return Ok(Placed::Refused(taken_over(&job.id))),
        }

        let first_attempt = !self.attempted.lock().await.contains(job.id.as_str());
        if first_attempt && let Some(recorded) = records.recorded(&job.id).map_err(failed)? {
            let id = recorded.slurm_job_id;
            let own_dir = recorded
                .work_dir
                .filter(|dir| JobTrace::new(dir).is_job_directory());
            match self.left(job, &id, own_dir.as_deref()).await? {
                Left::Ours => {
                    self.attempted.lock().await.insert(job.id.to_string());
                    let work_dir = own_dir.unwrap_or_else(|| directory_of(script_path));
                    let mut adopted = self.adopted.lock().await;
                    adopted.insert(job.id.to_string(), work_dir.clone());
                    self.emit_message(format!(
                        "{} is SLURM job {id} from an earlier run — waiting for it instead of submitting it",
                        job.id
                    ));
                    return Ok(Placed::At(id, work_dir));
                }
                Left::Other(why) => {
                    return Ok(Placed::Refused(still_with_slurm(&job.id, &id, &why)));
                }
                Left::Nothing => {}
            }
        }

        self.attempted.lock().await.insert(job.id.to_string());
        let interruption = self.interruption().await;
        let Some(_until_recorded) = interruption.submitting() else {
            return Ok(Placed::Cancelled);
        };
        let placed = self.sbatch(job, script_path, ctx).await?;
        if let Placed::At(id, work_dir) = &placed {
            let submission = Submission {
                job_id: job.id.clone(),
                slurm_job_id: id.clone(),
                log_path: work_dir.join(job_script::log_name(id)),
            };
            if let Err(failure) = records.record(std::slice::from_ref(&submission)) {
                let cancelled = self.cancel_slurm_jobs(std::slice::from_ref(id)).await;
                return Err(unrecorded_job(&job.id, id, &failure, cancelled));
            }
        }
        drop(locked);
        Ok(placed)
    }

    /// What the job SLURM numbered `id` for another `ox`, in `work_dir`, is to
    /// this run.
    ///
    /// Those SLURM had when the run started were compared then, and asking
    /// about each of them again would cost a question a job. One recorded
    /// since — by a peer this run waited for, and that died — was not.
    ///
    /// A job without its directory has ended: the `ox` that read its end puts
    /// the directory away. Only SLURM can say how, and it may have forgotten.
    async fn left(
        &self,
        job: &ConcreteJob,
        id: &SubmissionId,
        work_dir: Option<&Path>,
    ) -> Result<Left, SlurmError> {
        let (known, definition) = {
            let context = self.submission.lock().await;
            (
                context.in_flight.get(&job.id) == Some(id),
                context.definitions.get(&job.id).cloned(),
            )
        };
        if known && work_dir.is_some() {
            return Ok(Left::Ours);
        }
        let trace = work_dir.map(JobTrace::new);
        let changed = trace
            .as_ref()
            .zip(definition)
            .and_then(|(trace, definition)| trace.changed(job, &definition));
        let state = self
            .observe(std::slice::from_ref(id))
            .await?
            .remove(id)
            .map(|record| record.state);
        Ok(left_by_a_peer(
            state.as_deref(),
            trace
                .as_ref()
                .and_then(JobTrace::end)
                .map(|end| end.exit_code),
            changed,
            trace.is_none() || self.rest_client.is_none(),
        ))
    }
}

/// Why a job that this run took is not submitted by it after all.
fn taken_over(job: &JobId) -> String {
    format!(
        "another ox took job '{job}' over while this one was stopped, and has it now; \
         'ox status' says where the job is"
    )
}

/// The directory of a job, from the path of its script.
fn directory_of(script_path: &Path) -> PathBuf {
    script_path.parent().unwrap_or(script_path).to_path_buf()
}

impl Executor for SlurmExecutor {
    fn executor_name(&self, _job: &ConcreteJob) -> &str {
        "slurm"
    }

    type Error = SlurmError;

    async fn init(&self) -> Result<(), Self::Error> {
        if let Some(ref client) = self.rest_client {
            // REST mode: verify slurmrestd is reachable.
            let version_info = client.check_available().await?;
            self.emit_message(format!("SLURM executor initialized (REST): {version_info}"));
        } else {
            // CLI mode: verify SLURM CLI is available.
            let version = slurm_cli::check_slurm_available().await?;
            self.emit_message(format!("SLURM executor initialized: {version}"));
        }

        // Create staging directory.
        tokio::fs::create_dir_all(&self.config.staging_dir).await?;
        Ok(())
    }

    async fn health_check(&self) -> Result<(), Self::Error> {
        if let Some(ref client) = self.rest_client {
            // REST mode: check nodes via API.
            client.health_check().await
        } else {
            // CLI mode: check that at least one node is available.
            let output = tokio::process::Command::new("sinfo")
                .args(["-N", "-h"])
                .output()
                .await
                .map_err(|e| SlurmError::ClusterUnreachable(format!("sinfo failed: {e}")))?;

            let stdout = String::from_utf8_lossy(&output.stdout);
            if stdout.trim().is_empty() {
                return Err(SlurmError::ClusterUnreachable("no nodes available".into()));
            }
            Ok(())
        }
    }

    async fn cleanup(&self) -> Result<(), Self::Error> {
        // Cancel all tracked jobs, one by one: a refusal must not spare the
        // others. A task of an array is named as such, so cancelling one
        // leaves the others.
        for id in self.numbers().await {
            let _ = self.take_back(&id).await;
        }

        // Report excluded nodes.
        let excluded = self.excluded_nodes.lock().await;
        if !excluded.is_empty() {
            let nodes: Vec<_> = excluded.iter().collect();
            self.emit_message(format!(
                "SLURM executor: {} nodes were excluded during this run: {}",
                nodes.len(),
                nodes
                    .iter()
                    .map(|n| n.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }

        Ok(())
    }

    fn capabilities(&self) -> ExecutorCapabilities {
        ExecutorCapabilities {
            supports_gpu: true,
            supports_streaming: false,
            supports_shadow_dirs: false,
            supports_memory_passing: false,
            max_timeout: None,
            supports_job_arrays: self.config.job_array.enabled,
            supports_dag_submission: true,
        }
    }

    fn max_concurrency(&self) -> Option<usize> {
        self.config.max_submit
    }

    fn ended_cancelled(&self, job_id: &JobId) -> bool {
        self.cancelled
            .lock()
            .map(|cancelled| cancelled.contains(job_id.as_str()))
            .unwrap_or(false)
    }

    async fn prepare_workspace(
        &self,
        job: &ConcreteJob,
        ctx: &ExecContext,
    ) -> Result<Workspace, Self::Error> {
        // Create per-job staging directory.
        let run_staging = self.config.staging_dir.join(&ctx.run_id);
        let job_staging = run_staging.join(job.id.as_str());

        // Generate the sbatch script.
        let excluded: Vec<String> = self.excluded_nodes.lock().await.iter().cloned().collect();
        let script_content =
            job_script::generate(job, &self.config, &run_staging, &excluded, &ctx.project_dir)?;

        // The definition goes in with the script: `ox cancel`, `ox status`
        // and the next `ox run` compare it before they take the job over.
        let definition = self.definition_of(&job.id).await;
        let script_path = JobTrace::new(&job_staging)
            .write_script(&script_content, definition.as_deref())
            .await?;

        Ok(Workspace::with_state(
            job_staging.clone(),
            SlurmWorkspaceState {
                script_path,
                job_staging_dir: job_staging,
            },
        ))
    }

    async fn execute(
        &self,
        job: &ConcreteJob,
        workspace: &Workspace,
        ctx: &ExecContext,
    ) -> Result<JobResult, Self::Error> {
        let script_path = workspace.work_dir.join("job.sh");

        // The number, and the directory the job writes in: its own, or the
        // one of the earlier run this one takes the job over from.
        let not_run = |why: String| JobResult {
            job_id: job.id.clone(),
            exit_code: 1,
            duration: Duration::ZERO,
            peak_memory_bytes: None,
            cpu_time: None,
            log_path: None,
            stderr_tail: Some(why),
        };
        let (slurm_job_id, work_dir) = match self.place(job, &script_path, ctx).await? {
            Placed::At(slurm_job_id, work_dir) => (slurm_job_id, work_dir),
            Placed::Cancelled => {
                self.note_cancellation(&job.id);
                return Ok(not_run("cancelled before it was submitted to SLURM".into()));
            }
            Placed::Refused(why) => return Ok(not_run(why)),
        };

        // Wait for the job's end, one question a round for every job this
        // process has in flight.
        let mut read = 0;
        loop {
            let (round, seen) = self.next_round(&slurm_job_id, read).await;
            read = round;
            let record = match seen {
                Seen::Known(record) if status_parser::is_terminal(&record.state) => {
                    // Handle node failure — add to exclusion set.
                    if status_parser::is_node_failure(&record.state) && !record.node.is_empty() {
                        let mut excluded = self.excluded_nodes.lock().await;
                        excluded.insert(record.node.clone());
                        self.emit_message(format!(
                            "Node {} failed for SLURM job {slurm_job_id} — excluded",
                            record.node
                        ));
                    }
                    *record
                }
                // Accounting may lag behind the end of a job that has left
                // the queue: it is asked about twice before anything is
                // concluded.
                Seen::Absent(rounds) if rounds > 1 => {
                    let end = JobTrace::new(&work_dir).end();
                    // A task of an array SLURM has no answer for and whose
                    // log it never opened did not run: it was cancelled
                    // before it started, or what it waited for failed.
                    let log = work_dir.join(job_script::log_name(&slurm_job_id));
                    if end.is_none() && never_ran(&slurm_job_id, log.exists()) {
                        slurm_cli::SacctRecord::from_state(slurm_job_id.clone(), "CANCELLED".into())
                    } else {
                        match absent_outcome(end, self.rest_client.is_none()) {
                            Absent::Ended(end) => {
                                slurm_cli::SacctRecord::from_end(slurm_job_id.clone(), &end)
                            }
                            Absent::Lost => {
                                self.standing.lock().await.remove(job.id.as_str());
                                return Err(SlurmError::JobNotFound { slurm_job_id });
                            }
                            Absent::Waiting => continue,
                        }
                    }
                }
                // A failed question says nothing about any job of the round.
                Seen::Known(_) | Seen::Absent(_) | Seen::Unavailable => continue,
            };
            return Ok(self.ended(&job.id, &record, ctx).await);
        }
    }

    async fn finalize_workspace(
        &self,
        workspace: Workspace,
        result: &JobResult,
    ) -> Result<(), Self::Error> {
        // The job's own directory: the one this run gave it, or the one of
        // the earlier run it adopted the job from.
        let adopted = self.adopted.lock().await.remove(result.job_id.as_str());
        let work_dir = adopted
            .clone()
            .unwrap_or_else(|| workspace.work_dir.clone());

        // Keep the job's log where `ox logs` looks for it. A retry leaves the
        // log of its last attempt.
        if let Some(log_path) = &result.log_path {
            if let Some(parent) = log_path.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            let mut entries = tokio::fs::read_dir(&work_dir).await?;
            while let Some(entry) = entries.next_entry().await? {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if name.starts_with("slurm-")
                    && name.ends_with(".log")
                    && let Err(e) = tokio::fs::copy(entry.path(), log_path).await
                {
                    self.emit_message(format!("Warning: failed to copy {name}: {e}"));
                }
            }
            // The directory goes next, so the record has to name the copy
            // instead: `ox logs` and `ox status` read the recorded path.
            if let Some(records) = self.records().await
                && let Err(e) = records.relocate(&result.job_id, log_path)
            {
                self.emit_message(format!(
                    "Warning: could not record the log of {}: {e}",
                    result.job_id
                ));
            }
        }

        // Clean up the job staging directory, and the one this run prepared
        // for a job it adopted and never submitted. Nothing else is removed:
        // where a job was comes from a path that was read back.
        let prepared = workspace.work_dir.clone();
        let taken = (work_dir != prepared).then_some(work_dir);
        for dir in taken.into_iter().chain([prepared]) {
            if !JobTrace::new(&dir).is_job_directory() {
                continue;
            }
            if let Err(e) = tokio::fs::remove_dir_all(&dir).await {
                self.emit_message(format!(
                    "Warning: failed to clean staging dir {}: {e}",
                    dir.display()
                ));
            }
        }

        Ok(())
    }

    /// Once this returns, SLURM does not have the job or was told to cancel
    /// it, wherever the submission stood.
    ///
    /// It is told once. The scheduler comes back here every grace period, to
    /// kill what outlives its cancellation; SLURM does that on its own clock,
    /// and a run of many jobs would only repeat itself to a shared controller.
    /// A refusal is another matter: that job is named again.
    async fn cancel(&self, job_id: &JobId) -> Result<(), Self::Error> {
        loop {
            // Listened to before the state is read, so that a number given
            // in between is not missed.
            let numbered = self.numbered.notified();
            tokio::pin!(numbered);
            numbered.as_mut().enable();
            let slurm_job_id = {
                let mut standing = self.standing.lock().await;
                match standing.get(job_id.as_str()) {
                    Some(Standing::At(id)) => Some(id.clone()),
                    Some(Standing::Submitting) => None,
                    Some(Standing::Ending(_)) => return Ok(()),
                    Some(Standing::Withdrawn) | None => {
                        standing.insert(job_id.to_string(), Standing::Withdrawn);
                        return Ok(());
                    }
                }
            };
            let Some(id) = slurm_job_id else {
                numbered.await;
                continue;
            };
            self.take_back(&id).await?;
            let mut standing = self.standing.lock().await;
            if let Some(standing) = standing.get_mut(job_id.as_str())
                && standing.number() == Some(&id)
            {
                *standing = Standing::Ending(id);
            }
            return Ok(());
        }
    }

    async fn poll_status(&self, job_id: &JobId) -> Result<JobStatus, Self::Error> {
        let slurm_job_id = {
            let standing = self.standing.lock().await;
            standing
                .get(job_id.as_str())
                .and_then(Standing::number)
                .cloned()
                .ok_or_else(|| SlurmError::JobNotTracked {
                    job_id: job_id.to_string(),
                })?
            // The lock is released before the query.
        };
        let record = self
            .observe(std::slice::from_ref(&slurm_job_id))
            .await?
            .remove(&slurm_job_id)
            .ok_or(SlurmError::JobNotFound { slurm_job_id })?;
        Ok(status_parser::slurm_state_to_job_status(&record.state))
    }

    async fn submit_dag(
        &self,
        graph: &ox_core::job_graph::JobGraph,
        ctx: &ExecContext,
    ) -> Result<DagSubmission, Self::Error> {
        let skip_jobs = self.skip_jobs.lock().await.clone();
        let context = std::mem::take(&mut *self.submission.lock().await);
        for id in graph.job_ids() {
            let job = graph.get_job(id).expect("graph job");
            if !skip_jobs.contains(id) && job.executor.as_deref() == Some("local") {
                return Err(SlurmError::SubmitFailed(format!(
                    "rule '{}' declares executor = \"local\"; SLURM DAG submission cannot honour it, use the scheduler with local routing",
                    job.rule
                )));
            }
        }
        let topo_order = graph
            .topological_order()
            .map_err(|e| SlurmError::SubmitFailed(format!("topological sort failed: {e}")))?;

        let total_jobs = topo_order.len();

        let skipped_count = topo_order
            .iter()
            .filter(|id| skip_jobs.contains(id))
            .count();
        let active_count = total_jobs - skipped_count;

        if active_count == 0 {
            return Ok(DagSubmission {
                run_id: ctx.run_id.clone(),
                total_jobs,
                submitted: 0,
                pending: 0,
                skipped: skipped_count,
                job_submissions: HashMap::new(),
            });
        }

        let mode_label = if self.rest_client.is_some() {
            "slurmrestd"
        } else {
            "sbatch --dependency chains"
        };
        // A job an earlier run left with SLURM is adopted, not submitted:
        // counting it here would report work this run does not do.
        let adopted_count = topo_order
            .iter()
            .filter(|id| !skip_jobs.contains(id) && context.in_flight.contains_key(*id))
            .count();
        self.emit_message(format!(
            "Submitting DAG with {} active jobs ({} cached, {} total) via {mode_label}",
            active_count - adopted_count,
            skipped_count,
            total_jobs
        ));

        // Create staging directory for this run.
        let run_staging = self.config.staging_dir.join(&ctx.run_id);
        tokio::fs::create_dir_all(&run_staging).await?;

        // What SLURM numbered each job of this run, as the dependencies of
        // the next submissions name it. A job an earlier run left in flight
        // is adopted: it keeps its identifier and is not submitted again.
        let mut ox_to_slurm: HashMap<JobId, SubmissionId> = HashMap::new();
        let mut job_submissions: HashMap<String, String> = HashMap::new();
        let mut submitted_roots = 0usize;
        let mut pending_deps = 0usize;

        for job_id in &topo_order {
            if skip_jobs.contains(job_id) {
                continue;
            }
            if let Some(slurm_job_id) = context.in_flight.get(*job_id) {
                ox_to_slurm.insert((*job_id).clone(), slurm_job_id.clone());
                job_submissions.insert(job_id.to_string(), slurm_job_id.to_string());
            }
        }

        let excluded: Vec<String> = self.excluded_nodes.lock().await.iter().cloned().collect();

        // Which jobs go to SLURM as one array. Submitted in topological
        // order, so the identifier of every upstream is known before the
        // submissions that depend on it are made.
        let mut candidates = Vec::new();
        for job_id in &topo_order {
            if skip_jobs.contains(job_id) || context.in_flight.contains_key(*job_id) {
                continue;
            }
            let job = graph.get_job(job_id).ok_or_else(|| {
                SlurmError::SubmitFailed(format!("job {job_id} not found in graph"))
            })?;
            candidates.push(job_array::Candidate {
                job: (*job_id).clone(),
                rule: job.rule.clone(),
                options: job_script::options(job, &self.config)?,
                // Cached upstream jobs are already done — their outputs exist
                // on disk — so nothing waits for them.
                after: graph
                    .upstream(job_id)
                    .into_iter()
                    .filter(|uid| !skip_jobs.contains(uid))
                    .cloned()
                    .collect(),
            });
        }
        let mut job_array = self.config.job_array.clone();
        // A sweep longer than the site takes is cut, rather than refused by
        // `sbatch` once the first arrays are already queued. Only a rule with
        // more than one job in this run can make an array, and a run without
        // one does not ask the site about its limits.
        let sweeps = {
            let mut seen = std::collections::HashSet::new();
            candidates
                .iter()
                .any(|candidate| !seen.insert(candidate.rule.clone()))
        };
        if job_array.enabled
            && sweeps
            && job_array.max_array_size.is_none()
            && self.rest_client.is_none()
        {
            job_array.max_array_size = slurm_cli::max_array_size().await;
        }
        // `--slurm-api` keeps one submission per job: the REST surface of an
        // array is not wired (#75).
        if self.rest_client.is_some() {
            job_array.enabled = false;
        }
        let units = job_array::plan(&candidates, &job_array);

        for (position, unit) in units.iter().enumerate() {
            // Every task writes its own script in its own directory, which is
            // also where its log, its `started` and its `ended` go.
            let mut scripts = Vec::new();
            for task in &unit.tasks {
                let job = graph.get_job(&task.job).ok_or_else(|| {
                    SlurmError::SubmitFailed(format!("job {} not found in graph", task.job))
                })?;
                let job_staging = run_staging.join(task.job.as_str());
                let script_content = job_script::generate(
                    job,
                    &self.config,
                    &run_staging,
                    &excluded,
                    &ctx.project_dir,
                )?;
                let definition = context.definitions.get(&task.job).map(String::as_str);
                let script_path = JobTrace::new(&job_staging)
                    .write_script(&script_content, definition)
                    .await?;
                scripts.push((script_content, script_path, job_staging));
            }

            // What this submission waits for. `plan` put every upstream in an
            // earlier unit or in flight, so both are known by now. Sorted, so
            // that the dependency the run records is the same every time.
            let mut after: Vec<SubmissionId> = unit
                .after
                .iter()
                .filter_map(|uid| ox_to_slurm.get(uid).cloned())
                .collect();
            after.sort_unstable();
            let corresponding = match &unit.corresponds_to {
                None => None,
                Some(uid) => Some(
                    ox_to_slurm
                        .get(uid)
                        .and_then(|id| id.task().map(|(array, _)| array.to_string()))
                        .ok_or_else(|| {
                            SlurmError::SubmitFailed(format!(
                                "the array of rule '{}' pairs with {uid}, which is no task of an array",
                                unit.rule
                            ))
                        })?,
                ),
            };

            // The script `sbatch` is given: the array's, or the task's own.
            let script_path = if unit.is_array() {
                let array_dir = run_staging.join(ARRAYS).join(position.to_string());
                tokio::fs::create_dir_all(&array_dir).await?;
                for (task, (_, _, job_staging)) in unit.tasks.iter().zip(&scripts) {
                    let link = array_dir.join(task.index.to_string());
                    // A run submitted again writes the same links.
                    let _ = tokio::fs::remove_file(&link).await;
                    tokio::fs::symlink(job_staging, &link).await?;
                }
                let template = graph
                    .get_job(&unit.tasks[0].job)
                    .expect("a task of the unit is a job of the graph");
                let script = job_script::array_script(
                    unit,
                    template,
                    &self.config,
                    &array_dir,
                    &excluded,
                    self.config.job_array.max_concurrent,
                )?;
                let path = array_dir.join(ARRAY_SCRIPT);
                tokio::fs::write(&path, &script).await?;
                path
            } else {
                scripts[0].1.clone()
            };

            let _until_recorded = context
                .interruption
                .submitting()
                .ok_or(SlurmError::Interrupted)?;
            let mut retried = false;
            let submitted = loop {
                let outcome = if let Some(ref client) = self.rest_client {
                    let (script_content, _, job_staging) = &scripts[0];
                    let job = graph
                        .get_job(&unit.tasks[0].job)
                        .expect("a task of the unit is a job of the graph");
                    let log_path = job_staging.join(job_script::log_name("%j"));
                    let request = slurm_rest::build_submit_request(&slurm_rest::SubmitParams {
                        script: script_content,
                        job_name: &format!("ox_{}_{}", job.rule, job.id),
                        config: &self.config,
                        log_path: &log_path.display().to_string(),
                        excluded_nodes: &excluded,
                        working_dir: &ctx.project_dir.display().to_string(),
                        env_vars: &std::collections::HashMap::new(),
                        options: &job_script::options(job, &self.config)?,
                    });
                    let mut numbers = Vec::with_capacity(after.len());
                    for id in &after {
                        numbers.push(id.number().ok_or_else(|| rest_has_no_task(id))?);
                    }
                    client
                        .submit_job_with_deps(request, &numbers)
                        .await
                        .map(SubmissionId::of_job)
                } else {
                    slurm_cli::submit(
                        &script_path,
                        slurm_cli::Dependencies {
                            after_ok: &after,
                            corresponding_array: corresponding.as_deref(),
                        },
                        &context.interruption,
                    )
                    .await
                };
                match outcome {
                    // SLURM forgets a job some minutes after its end
                    // (`MinJobAge`) and then refuses it as a dependency,
                    // although accounting still has its success. A
                    // corresponding array was submitted moments ago by this
                    // very run, so it cannot have been forgotten and stays.
                    Err(refusal) if !retried && !after.is_empty() => {
                        let remaining = self.unfinished(&after).await?;
                        if remaining.len() == after.len() {
                            return Err(refusal);
                        }
                        // The user may have stopped the run meanwhile.
                        if context.interruption.asked() {
                            return Err(SlurmError::Interrupted);
                        }
                        after = remaining;
                        retried = true;
                    }
                    outcome => break outcome.map_err(|refusal| submit_refusal(unit, refusal))?,
                }
            };

            // The identifier of each task: `<array>_<index>`, which `sacct`,
            // `squeue -r`, `scancel` and `afterok:` all take as it is.
            let identifiers: Vec<SubmissionId> = if unit.is_array() {
                let array = submitted.number().ok_or_else(|| {
                    SlurmError::SubmitFailed(format!(
                        "sbatch answered '{submitted}' for the array of rule '{}'",
                        unit.rule
                    ))
                })?;
                unit.tasks
                    .iter()
                    .map(|task| SubmissionId::of_task(array, task.index))
                    .collect()
            } else {
                vec![submitted.clone()]
            };

            // One `sbatch` is one record: a thousand tasks written one by one
            // on a shared file system take long enough that an `ox` stopped
            // meanwhile would leave tasks `state.db` does not know, which the
            // next run would submit again beside the ones already queued.
            if let Some(records) = &context.records {
                let submissions: Vec<Submission> = unit
                    .tasks
                    .iter()
                    .zip(&identifiers)
                    .zip(&scripts)
                    .map(|((task, slurm_job_id), (_, _, job_staging))| Submission {
                        job_id: task.job.clone(),
                        slurm_job_id: slurm_job_id.clone(),
                        log_path: job_staging.join(job_script::log_name(slurm_job_id)),
                    })
                    .collect();
                records
                    .record(&submissions)
                    .map_err(|e| unrecorded(unit, &submitted, &e))?;
            }

            for (task, slurm_job_id) in unit.tasks.iter().zip(&identifiers) {
                ox_to_slurm.insert(task.job.clone(), slurm_job_id.clone());
                job_submissions.insert(task.job.to_string(), slurm_job_id.to_string());
                self.standing
                    .lock()
                    .await
                    .insert(task.job.to_string(), Standing::At(slurm_job_id.clone()));
            }

            if after.is_empty() && corresponding.is_none() {
                submitted_roots += unit.tasks.len();
            } else {
                pending_deps += unit.tasks.len();
            }

            let waits = match (after.is_empty(), &corresponding) {
                (true, None) => String::new(),
                _ => format!(
                    " (depends on {})",
                    corresponding
                        .iter()
                        .map(|array| format!("each task of {array}"))
                        .chain(after.iter().map(SubmissionId::to_string))
                        .collect::<Vec<_>>()
                        .join(",")
                ),
            };
            if unit.is_array() {
                self.emit_message(format!(
                    "Submitted {} jobs of rule '{}' as SLURM array {submitted}{waits}",
                    unit.tasks.len(),
                    unit.rule
                ));
            } else {
                self.emit_message(format!(
                    "Submitted {} as SLURM job {submitted}{waits}",
                    unit.tasks[0].job
                ));
            }
        }

        // Write run metadata so `ox status` can detect the executor type.
        // The submission IDs are not repeated here: state.db holds them, and
        // it is what every command reads.
        let meta = serde_json::json!({
            "executor": "slurm",
            "version": 1,
            "run_id": ctx.run_id,
            "total_jobs": total_jobs,
            "active_jobs": active_count,
            "skipped_jobs": skipped_count,
        });
        let meta_path = run_staging.join("meta.json");
        let _ = tokio::fs::write(&meta_path, serde_json::to_string_pretty(&meta).unwrap()).await;

        self.emit_message(format!(
            "DAG submission complete: {} jobs submitted ({} roots, {} with dependencies)",
            submitted_roots + pending_deps,
            submitted_roots,
            pending_deps
        ));

        Ok(DagSubmission {
            run_id: ctx.run_id.clone(),
            total_jobs,
            submitted: submitted_roots,
            pending: pending_deps,
            skipped: skipped_count,
            job_submissions,
        })
    }
}

/// Build a [`JobResult`] from a terminal sacct record.
///
/// The terminal state is consulted BEFORE the exit code: any state other
/// than `COMPLETED` is a failure even when sacct reports exit code 0
/// (TIMEOUT → "0:15", OOM → "0:9", PREEMPTED → "0:0"). SLURM jobs have no
/// atomic-write protocol, so classifying a killed job as successful would
/// cache its partial output as a valid artifact.
fn record_to_job_result(
    job_id: &JobId,
    record: &slurm_cli::SacctRecord,
    log_path: PathBuf,
) -> JobResult {
    let failure = status_parser::terminal_failure(&record.state);
    let exit_code = match failure {
        Some(_) if record.exit_code == 0 => 1,
        _ => record.exit_code,
    };
    JobResult {
        job_id: job_id.clone(),
        exit_code,
        duration: record.elapsed.unwrap_or_default(),
        peak_memory_bytes: record.peak_memory_bytes,
        cpu_time: record.cpu_time,
        log_path: Some(log_path),
        stderr_tail: failure.map(|f| format!("SLURM terminal state {}: {f}", record.state)),
    }
}

#[cfg(test)]
mod tests {
    /// A submission SLURM accepted that `state.db` could not record: the
    /// message names what one `sbatch` left behind, and the single `scancel`
    /// that takes it back — for an array, the array and not its tasks (#75).
    #[test]
    fn a_submission_that_could_not_be_recorded_names_one_scancel() {
        use super::{SubmissionId, unrecorded};
        use crate::job_array::{Task, Unit};
        use ox_core::model::{JobId, RuleName};

        let unit = Unit {
            rule: RuleName::from("sweep"),
            tasks: (0..3)
                .map(|index| Task {
                    job: JobId::from(format!("sweep-{index}").as_str()),
                    index,
                })
                .collect(),
            after: Vec::new(),
            corresponds_to: None,
        };
        let said = unrecorded(&unit, &SubmissionId::of_job(36), "database is locked").to_string();
        assert!(
            said.contains("the 3 jobs of rule 'sweep' as array 36"),
            "{said}"
        );
        assert!(said.contains("scancel 36"), "{said}");
        assert!(
            !said.contains("36_"),
            "one scancel, not one per task: {said}"
        );

        let alone = Unit {
            tasks: vec![unit.tasks[0].clone()],
            ..unit
        };
        let said = unrecorded(&alone, &SubmissionId::of_job(36), "database is locked").to_string();
        assert!(said.contains("sweep-0 as job 36"), "{said}");
    }

    /// A job SLURM no longer answers for: its own end record settles it
    /// whatever the interface, and without one only the CLI declares it lost
    /// — through `slurmrestd` a job just accepted may not show yet (#70).
    #[test]
    fn an_absent_job_is_ended_by_its_own_record_on_either_interface() {
        use super::{Absent, absent_outcome};
        assert_eq!(absent_outcome(Some(7), true), Absent::Ended(7));
        assert_eq!(absent_outcome(Some(7), false), Absent::Ended(7));
        assert_eq!(absent_outcome(None::<u32>, true), Absent::Lost);
        assert_eq!(absent_outcome(None::<u32>, false), Absent::Waiting);
    }

    /// A run that waited for a peer finds the job that peer left with SLURM
    /// when it died. It waits for that job, takes its completion, or submits
    /// its own — and never beside one that still runs (#85).
    #[test]
    fn a_job_a_dead_peer_left_is_judged_before_it_is_taken_over() {
        use super::{Left, left_by_a_peer};
        let same = |state, exit_code, cli| left_by_a_peer(state, exit_code, None, cli);
        for state in ["PENDING", "RUNNING", "COMPLETING", "COMPLETED"] {
            assert_eq!(same(Some(state), None, true), Left::Ours, "{state}");
        }
        for state in ["CANCELLED", "FAILED", "TIMEOUT", "NODE_FAIL"] {
            assert_eq!(same(Some(state), None, true), Left::Nothing, "{state}");
        }
        // SLURM no longer names the job: its own record tells its end, and
        // without one only `slurmrestd` leaves a doubt.
        assert_eq!(same(None, Some(0), true), Left::Ours);
        assert_eq!(same(None, Some(3), true), Left::Nothing);
        assert_eq!(same(None, None, true), Left::Nothing);
        assert_eq!(same(None, None, false), Left::Ours);

        // The rule or an input has changed: what the job computes is not what
        // this run wants, and the two would write the same files.
        let changed = |state, cli| left_by_a_peer(state, None, Some("its rule".into()), cli);
        let other = Left::Other("its rule".into());
        assert_eq!(changed(Some("RUNNING"), true), other);
        assert_eq!(changed(None, false), other);
        assert_eq!(changed(Some("COMPLETED"), true), Left::Nothing);
        assert_eq!(changed(None, true), Left::Nothing);
    }

    /// A run submits its jobs one at a time. One cancelled while it waits its
    /// turn never reaches `sbatch`; one that `sbatch` has is cancelled as soon
    /// as it has a number (#85).
    #[tokio::test]
    async fn a_cancellation_finds_a_job_wherever_its_submission_stands() {
        let executor = Arc::new(SlurmExecutor::new(SlurmConfig::default(), EventBus::new()));
        let job = JobId::from("a");
        executor.cancel(&job).await.unwrap();
        let standing = executor.standing.lock().await;
        assert!(matches!(standing.get("a"), Some(Standing::Withdrawn)));
        drop(standing);

        // `sbatch` has it: the cancellation waits for the answer, here a
        // refusal, and only then says there is nothing left to cancel.
        let job = JobId::from("b");
        executor
            .standing
            .lock()
            .await
            .insert("b".into(), Standing::Submitting);
        let cancelling = {
            let executor = Arc::clone(&executor);
            let job = job.clone();
            tokio::spawn(async move { executor.cancel(&job).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!cancelling.is_finished(), "the submission is not over");
        executor.standing.lock().await.remove("b");
        executor.numbered.notify_waiters();
        tokio::time::timeout(Duration::from_secs(5), cancelling)
            .await
            .expect("the cancellation saw the end of the submission")
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn unsupported_local_override_dag() {
        let mut job = ox_core::job_graph::make_test_job("on_host", &[], &["a"]);
        job.executor = Some("local".into());
        let graph = ox_core::job_graph::JobGraph::build(vec![job]).unwrap();
        let executor = SlurmExecutor::new(SlurmConfig::default(), ox_core::event::EventBus::new());
        let dir = tempfile::tempdir().unwrap();
        let ctx = ExecContext {
            global_job_limit: 1,
            run_id: "override-test".into(),
            log_dir: dir.path().into(),
            project_dir: dir.path().into(),
            trusted_dirs: vec![],
            input_data: Default::default(),
            memory_map: None,
        };
        let err = executor
            .submit_dag(&graph, &ctx)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("on_host") && err.contains("local") && err.contains("DAG"),
            "{err}"
        );

        executor
            .set_skip_jobs(graph.job_ids().into_iter().cloned().collect())
            .await;
        let submission = executor.submit_dag(&graph, &ctx).await.unwrap();
        assert_eq!(submission.submitted, 0);
        assert_eq!(submission.skipped, 1);
    }

    use super::*;
    use crate::slurm_cli::SacctRecord;

    fn record(state: &str, exit_code: i32) -> SacctRecord {
        SacctRecord {
            job_id: SubmissionId::of_job(42),
            state: state.into(),
            exit_code,
            peak_memory_bytes: Some(1024),
            elapsed: Some(Duration::from_secs(3)),
            node: "c1".into(),
            first_started_at: None,
            started_at: None,
            ended_at: None,
            cpu_time: Some(Duration::from_millis(2_500)),
            allocated: Default::default(),
            executions: Some(1),
        }
    }

    /// B12: a job killed by SLURM (TIMEOUT, OOM, PREEMPTED, CANCELLED)
    /// frequently reports exit code 0 in sacct ("0:15", "0:9", "0:0").
    /// Classifying success on the exit code alone caches the partial
    /// output of a killed job as a valid artifact. The terminal state
    /// must gate success BEFORE the exit code is consulted.
    #[test]
    fn killed_states_with_exit_zero_are_failures() {
        for state in [
            "TIMEOUT",
            "OUT_OF_MEMORY",
            "PREEMPTED",
            "CANCELLED",
            "NODE_FAIL",
        ] {
            let result = record_to_job_result(
                &JobId::from("j-1"),
                &record(state, 0),
                PathBuf::from("/logs/j-1.log"),
            );
            assert_ne!(
                result.exit_code, 0,
                "state {state} with sacct exit 0 must not be classified as success"
            );
            let tail = result.stderr_tail.expect("failure reason populated");
            assert!(
                tail.contains(state),
                "stderr_tail should name the state: {tail}"
            );
        }
    }

    #[test]
    fn completed_with_exit_zero_is_success() {
        let result = record_to_job_result(
            &JobId::from("j-2"),
            &record("COMPLETED", 0),
            PathBuf::from("/logs/j-2.log"),
        );
        assert_eq!(result.exit_code, 0);
        assert!(result.stderr_tail.is_none());
        assert_eq!(result.duration, Duration::from_secs(3));
        assert_eq!(result.peak_memory_bytes, Some(1024));
    }

    #[test]
    fn failed_state_preserves_real_exit_code() {
        let result = record_to_job_result(
            &JobId::from("j-3"),
            &record("FAILED", 7),
            PathBuf::from("/logs/j-3.log"),
        );
        assert_eq!(result.exit_code, 7);
    }

    #[test]
    fn default_config() {
        let config = SlurmConfig::default();
        assert!(config.partition.is_none());
        // 30 seconds, not 5: a shared controller is asked about a run no
        // more often than `[executor.slurm] poll_interval` says, and the
        // default is the one a site that said nothing can live with (#70).
        assert_eq!(config.poll_interval_min, DEFAULT_POLL_INTERVAL);
        assert_eq!(
            config.poll_interval_max,
            DEFAULT_POLL_INTERVAL * POLL_BACKOFF
        );
        assert_eq!(config.poll_interval_min, Duration::from_secs(30));
        // `/tmp` is local to one host on most clusters, so a detached run's
        // scripts and logs went where the submitting host could not read them.
        assert_eq!(config.staging_dir, PathBuf::from(".oxymake/runs"));
    }

    /// `scontrol token`, the command the guide gives, prints
    /// `SLURM_JWT=<token>`. Sent verbatim it makes a malformed header.
    #[test]
    fn a_token_command_may_print_the_variable_it_sets() {
        assert_eq!(
            resolve_token(&Some("echo SLURM_JWT=abc".into())),
            Some("abc".into())
        );
    }

    #[test]
    fn a_bare_token_is_passed_through() {
        assert_eq!(resolve_token(&Some("echo abc".into())), Some("abc".into()));
    }

    #[test]
    fn executor_is_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<SlurmExecutor>();
    }

    #[test]
    fn capabilities_support_gpu() {
        let executor = SlurmExecutor::new(SlurmConfig::default(), EventBus::new());
        assert!(executor.capabilities().supports_gpu);
        assert!(!executor.capabilities().supports_memory_passing);
    }

    /// A number that could not be recorded is named, and so is the single
    /// `scancel` that takes the job back — or the fact that it failed, since
    /// the operator then has to run it (#85).
    #[test]
    fn an_unrecorded_job_is_named_with_what_was_done_to_it() {
        let job = JobId::from("train");
        let submitted = SubmissionId::of_job(4321);

        let taken_back = unrecorded_job(&job, &submitted, "disk full", Ok(())).to_string();
        assert!(taken_back.contains("job 4321"), "{taken_back}");
        assert!(taken_back.contains("disk full"), "{taken_back}");
        assert!(taken_back.contains("scancel 4321"), "{taken_back}");

        let left = unrecorded_job(
            &job,
            &submitted,
            "disk full",
            Err(SlurmError::CancelFailed(
                "no route to the controller".into(),
            )),
        )
        .to_string();
        assert!(left.contains("job 4321"), "{left}");
        assert!(left.contains("no route to the controller"), "{left}");
        assert!(left.contains("scancel 4321"), "{left}");
    }

    /// A task of an array that never started leaves SLURM no record at all,
    /// and is a cancellation rather than a loss. A job of its own, and a task
    /// that did run and wrote a log, are judged like any other job (#75).
    #[test]
    fn only_a_task_without_a_log_never_ran() {
        assert!(never_ran(&SubmissionId::of_task(1001, 2), false));
        assert!(!never_ran(&SubmissionId::of_task(1001, 2), true));
        assert!(!never_ran(&SubmissionId::of_job(1001), false));
    }

    /// Regression test for ox-pfu: init() must fail when SLURM CLI tools
    /// (sinfo, sbatch) are not available on the system. Without this check,
    /// `ox run --executor slurm` silently succeeds with 0 jobs.
    #[tokio::test]
    async fn init_fails_when_slurm_not_available() {
        // On CI / dev machines without SLURM installed, init() must return
        // an error (ClusterUnreachable) rather than silently succeeding.
        let executor = SlurmExecutor::new(SlurmConfig::default(), EventBus::new());
        let result = executor.init().await;
        // If SLURM happens to be installed, init() succeeds — that's fine.
        // But if it's NOT installed (the common case), it must be an error.
        if std::process::Command::new("sinfo")
            .arg("--version")
            .output()
            .is_err()
        {
            assert!(
                result.is_err(),
                "init() should fail when sinfo is not found"
            );
            let err = result.unwrap_err();
            assert!(
                matches!(err, SlurmError::ClusterUnreachable(_)),
                "expected ClusterUnreachable, got: {err}"
            );
        }
    }
}
