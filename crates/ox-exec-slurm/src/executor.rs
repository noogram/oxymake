//! SLURM executor — submits jobs to SLURM clusters via `sbatch` and polls
//! completion via `sacct`/`squeue`.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

use ox_core::event::EventBus;
use ox_core::model::{ConcreteJob, Event, JobId};
use ox_core::traits::executor::*;

use crate::error::SlurmError;
use crate::job_array::{JobArrayConfig, JobArrayInfo, JobArraySpec};
use crate::job_trace::JobTrace;
use crate::slurm_rest::SlurmRestClient;
use crate::status_parser;
use crate::{job_script, slurm_cli, slurm_rest};

/// Shortest time between two questions to SLURM when `[executor.slurm]` names
/// no `poll_interval`. A whole site shares one controller, so a job that runs
/// for ten hours must not be asked about every few seconds; a cluster of
/// one's own can be told to ask more often.
pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(30);

/// How far that time grows while no job changes state.
pub const POLL_BACKOFF: u32 = 4;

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
    pub slurm_job_id: u32,
    /// Standard output and error of the job, in the job's directory.
    pub log_path: PathBuf,
}

/// What [`SlurmExecutor::submit_dag`] needs to know beyond the graph and the
/// jobs to skip.
#[derive(Default)]
pub struct SubmissionContext {
    /// Jobs of an earlier run that are still queued or running, with their
    /// SLURM IDs. They are not submitted again; jobs that need them depend
    /// on them.
    pub in_flight: HashMap<JobId, u32>,
    /// Identity of what each job computes, kept in the job's directory for a
    /// later run to compare.
    pub definitions: HashMap<JobId, String>,
    /// Records each job as soon as SLURM accepts it and before the next one,
    /// so that a submission cut short does not lose the jobs SLURM already
    /// has. An error stops the submission.
    #[allow(clippy::type_complexity)]
    pub on_submitted: Option<Box<dyn Fn(&Submission) -> Result<(), String> + Send + Sync>>,
}

impl std::fmt::Debug for SubmissionContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubmissionContext")
            .field("in_flight", &self.in_flight)
            .field("definitions", &self.definitions.len())
            .field("on_submitted", &self.on_submitted.is_some())
            .finish()
    }
}

/// What one question to SLURM answered about one job.
enum Seen {
    /// SLURM answered for the job.
    Known(slurm_cli::SacctRecord),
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
    asked: HashSet<u32>,
    /// What it answered, or `None` when it failed.
    answer: Option<HashMap<u32, slurm_cli::SacctRecord>>,
    /// The state each job was last answered to be in, to see a change.
    state: HashMap<u32, String>,
    /// Rounds in a row in which a job was asked about and not answered for.
    /// Counted per job and per round, so a caller that reads an answer late
    /// neither skips nor repeats a round.
    absent: HashMap<u32, u32>,
}

impl Round {
    fn seen(&self, slurm_job_id: u32) -> Seen {
        let Some(answer) = &self.answer else {
            return Seen::Unavailable;
        };
        match answer.get(&slurm_job_id) {
            Some(record) => Seen::Known(record.clone()),
            None => Seen::Absent(self.absent.get(&slurm_job_id).copied().unwrap_or_default()),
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
fn absent_outcome<T>(end: Option<T>, cli: bool) -> Absent<T> {
    match (end, cli) {
        (Some(end), _) => Absent::Ended(end),
        (None, true) => Absent::Lost,
        (None, false) => Absent::Waiting,
    }
}

/// Internal tracking info for a submitted SLURM job.
#[derive(Debug, Clone)]
struct SlurmJobInfo {
    slurm_job_id: u32,
    #[allow(dead_code)] // Used in production for log collection
    script_path: PathBuf,
    #[allow(dead_code)] // Used for timeout detection
    submitted_at: Instant,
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
    /// Maps OxyMake job IDs to SLURM job tracking info.
    running_jobs: Arc<Mutex<HashMap<String, SlurmJobInfo>>>,
    /// Nodes that failed during this run — excluded from future submissions.
    excluded_nodes: Arc<Mutex<HashSet<String>>>,
    /// Active job arrays: parent SLURM ID → array info.
    running_arrays: Arc<Mutex<HashMap<u32, JobArrayInfo>>>,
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
        slurm_job_ids: &[u32],
    ) -> Result<HashMap<u32, slurm_cli::SacctRecord>, SlurmError> {
        let Some(ref client) = self.rest_client else {
            return slurm_cli::observe(slurm_job_ids).await;
        };
        let mut jobs = HashMap::new();
        for id in slurm_job_ids {
            if let Some(info) = client.get_job(*id).await? {
                jobs.insert(*id, SlurmRestClient::job_info_to_sacct_record(&info));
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
    async fn next_round(&self, slurm_job_id: u32, read: u64) -> (u64, Seen) {
        loop {
            let mut round = self.round.lock().await;
            if round.number > read && round.asked.contains(&slurm_job_id) {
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
            let ids: Vec<u32> = self
                .running_jobs
                .lock()
                .await
                .values()
                .map(|info| info.slurm_job_id)
                .collect();
            let answer = self.observe(&ids).await.ok();
            let asked: HashSet<u32> = ids.iter().copied().collect();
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
                            round.state.insert(*id, state);
                            round.absent.remove(id);
                        }
                        None => {
                            *round.absent.entry(*id).or_default() += 1;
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
            running_jobs: Arc::new(Mutex::new(HashMap::new())),
            excluded_nodes: Arc::new(Mutex::new(HashSet::new())),
            running_arrays: Arc::new(Mutex::new(HashMap::new())),
            event_bus,
            skip_jobs: Mutex::new(HashSet::new()),
            submission: Mutex::new(SubmissionContext::default()),
            rest_client,
            round: Mutex::new(Round::default()),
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
    async fn unfinished(&self, slurm_job_ids: &[u32]) -> Result<Vec<u32>, SlurmError> {
        let jobs = self.observe(slurm_job_ids).await?;
        Ok(slurm_job_ids
            .iter()
            .copied()
            .filter(|id| {
                jobs.get(id).is_none_or(|record| {
                    status_parser::slurm_state_to_job_status(&record.state) != JobStatus::Completed
                })
            })
            .collect())
    }

    /// Set the context of the next DAG submission. Call this before
    /// `submit_dag()`.
    pub async fn set_submission_context(&self, context: SubmissionContext) {
        *self.submission.lock().await = context;
    }

    /// Cancel jobs by SLURM ID. Jobs that have already ended are not an error.
    pub async fn cancel_slurm_jobs(&self, slurm_job_ids: &[u32]) -> Result<(), SlurmError> {
        let Some(ref client) = self.rest_client else {
            return slurm_cli::scancel(slurm_job_ids).await;
        };
        for id in slurm_job_ids {
            client.cancel_job(*id).await?;
        }
        Ok(())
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

    /// Whether job array mode is enabled and the spec qualifies.
    ///
    /// A spec qualifies if it has more than one job and doesn't exceed the
    /// configured maximum array size.
    pub fn should_use_array(&self, spec: &JobArraySpec) -> bool {
        if !self.config.job_array.enabled || spec.len() <= 1 {
            return false;
        }
        if let Some(max) = self.config.job_array.max_array_size {
            spec.len() <= max
        } else {
            true
        }
    }

    /// Submit a job array to SLURM.
    ///
    /// Generates an array job script + params file, writes them to the staging
    /// directory, and submits via `sbatch`. Returns the parent SLURM job ID
    /// and the mapping from task indices to OxyMake job IDs.
    pub async fn submit_job_array(
        &self,
        spec: &JobArraySpec,
        ctx: &ExecContext,
    ) -> Result<JobArrayInfo, SlurmError> {
        let run_staging = self.config.staging_dir.join(&ctx.run_id);
        let array_staging = run_staging.join(format!("array_{}", spec.rule));
        tokio::fs::create_dir_all(&array_staging).await?;

        let excluded: Vec<String> = self.excluded_nodes.lock().await.iter().cloned().collect();
        let (script_content, params_content) = job_script::generate_array(
            spec,
            &self.config,
            &array_staging,
            &excluded,
            &ctx.project_dir,
            self.config.job_array.max_concurrent,
        )?;

        // Write script and params files.
        let script_path = array_staging.join("job_array.sh");
        let params_path = array_staging.join("array_params.jsonl");
        tokio::fs::write(&script_path, &script_content).await?;
        tokio::fs::write(&params_path, &params_content).await?;

        // Submit via REST or CLI.
        let slurm_job_id = if let Some(ref client) = self.rest_client {
            let out_path = array_staging.join("slurm-%j_%a.out");
            let err_path = array_staging.join("slurm-%j_%a.err");
            let array_flag = spec.array_flag(self.config.job_array.max_concurrent);
            let request = slurm_rest::build_array_submit_request(&slurm_rest::ArraySubmitParams {
                script: &script_content,
                job_name: &format!("ox_array_{}", spec.rule),
                config: &self.config,
                stdout_path: &out_path.display().to_string(),
                stderr_path: &err_path.display().to_string(),
                excluded_nodes: &excluded,
                working_dir: &ctx.project_dir.display().to_string(),
                array_spec: &array_flag,
                env_vars: &std::collections::HashMap::new(),
                options: &job_script::options(&spec.jobs[0], &self.config)?,
            });
            client.submit_job(&request).await?
        } else {
            slurm_cli::sbatch(&script_path).await?
        };
        self.emit_message(format!(
            "Submitted job array for rule '{}' as SLURM job {slurm_job_id} ({} tasks)",
            spec.rule.as_str(),
            spec.len()
        ));

        // Build task mapping.
        let task_job_ids: Vec<(usize, JobId)> = spec
            .jobs
            .iter()
            .enumerate()
            .map(|(i, j)| (i, j.id.clone()))
            .collect();

        let info = JobArrayInfo {
            slurm_job_id,
            task_job_ids: task_job_ids.clone(),
            staging_dir: array_staging,
        };

        // Track the array.
        {
            let mut arrays = self.running_arrays.lock().await;
            arrays.insert(slurm_job_id, info.clone());
        }

        // Also track individual tasks in running_jobs for poll_status compatibility.
        {
            let mut running = self.running_jobs.lock().await;
            for (_, job_id) in &task_job_ids {
                running.insert(
                    job_id.to_string(),
                    SlurmJobInfo {
                        slurm_job_id,
                        script_path: script_path.clone(),
                        submitted_at: Instant::now(),
                    },
                );
            }
        }

        Ok(info)
    }

    /// Poll status of all tasks in a job array via sacct.
    ///
    /// Returns a map from array task index → (OxyMake JobId, SLURM state string).
    /// Only includes tasks that have sacct records (pending tasks may not appear).
    pub async fn poll_array_status(
        &self,
        parent_job_id: u32,
    ) -> Result<HashMap<usize, (JobId, String)>, SlurmError> {
        let arrays = self.running_arrays.lock().await;
        let info = arrays
            .get(&parent_job_id)
            .ok_or(SlurmError::JobNotTracked {
                job_id: format!("array_{parent_job_id}"),
            })?
            .clone();
        drop(arrays);

        let mut results = HashMap::new();

        // Use REST or CLI to query per-task array status.
        let task_records = if let Some(ref client) = self.rest_client {
            client.get_array_tasks(parent_job_id).await?
        } else {
            slurm_cli::sacct_array(parent_job_id).await?
        };
        for (task_index, state) in task_records {
            if let Some((_, job_id)) = info.task_job_ids.iter().find(|(idx, _)| *idx == task_index)
            {
                results.insert(task_index, (job_id.clone(), state));
            }
        }

        Ok(results)
    }

    /// Cancel all tasks in a job array.
    pub async fn cancel_array(&self, parent_job_id: u32) -> Result<(), SlurmError> {
        self.cancel_slurm_jobs(&[parent_job_id]).await
    }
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
        // Cancel all tracked jobs and job arrays, one by one: a refusal must
        // not spare the others.
        let mut ids: Vec<u32> = self.running_arrays.lock().await.keys().copied().collect();
        ids.extend(
            self.running_jobs
                .lock()
                .await
                .values()
                .map(|info| info.slurm_job_id),
        );
        for id in ids {
            let _ = self.cancel_slurm_jobs(&[id]).await;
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

        let script_path = JobTrace::new(&job_staging)
            .write_script(&script_content, None)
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

        // Submit the job (REST or CLI).
        let slurm_job_id = if let Some(ref client) = self.rest_client {
            let script_content = tokio::fs::read_to_string(&script_path).await?;
            let log_path = workspace.work_dir.join(job_script::log_name("%j"));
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
            client.submit_job(&request).await?
        } else {
            slurm_cli::sbatch(&script_path).await?
        };
        self.emit_message(format!("Submitted {} as SLURM job {slurm_job_id}", job.id));

        // Track the job.
        {
            let mut running = self.running_jobs.lock().await;
            running.insert(
                job.id.to_string(),
                SlurmJobInfo {
                    slurm_job_id,
                    script_path: script_path.clone(),
                    submitted_at: Instant::now(),
                },
            );
        }

        // Wait for the job's end, one question a round for every job this
        // process has in flight.
        let mut read = 0;
        loop {
            let (round, seen) = self.next_round(slurm_job_id, read).await;
            read = round;
            match seen {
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
                    self.running_jobs.lock().await.remove(job.id.as_str());
                    let log_path = ctx.log_dir.join(format!("{}.log", job.id));
                    return Ok(record_to_job_result(&job.id, &record, log_path));
                }
                // Accounting may lag behind the end of a job that has left
                // the queue: it is asked about twice before anything is
                // concluded.
                Seen::Absent(rounds) if rounds > 1 => {
                    let end = JobTrace::new(&workspace.work_dir).end();
                    match absent_outcome(end, self.rest_client.is_none()) {
                        Absent::Ended(end) => {
                            self.running_jobs.lock().await.remove(job.id.as_str());
                            let log_path = ctx.log_dir.join(format!("{}.log", job.id));
                            return Ok(record_to_job_result(
                                &job.id,
                                &slurm_cli::SacctRecord::from_end(slurm_job_id, &end),
                                log_path,
                            ));
                        }
                        Absent::Lost => {
                            self.running_jobs.lock().await.remove(job.id.as_str());
                            return Err(SlurmError::JobNotFound { slurm_job_id });
                        }
                        Absent::Waiting => {}
                    }
                }
                // A failed question says nothing about any job of the round.
                Seen::Known(_) | Seen::Absent(_) | Seen::Unavailable => {}
            }
        }
    }

    async fn finalize_workspace(
        &self,
        workspace: Workspace,
        result: &JobResult,
    ) -> Result<(), Self::Error> {
        // Keep the job's log where `ox logs` looks for it. A retry leaves the
        // log of its last attempt.
        if let Some(log_path) = &result.log_path {
            if let Some(parent) = log_path.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            let mut entries = tokio::fs::read_dir(&workspace.work_dir).await?;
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
        }

        // Clean up the job staging directory.
        if let Err(e) = tokio::fs::remove_dir_all(&workspace.work_dir).await {
            self.emit_message(format!(
                "Warning: failed to clean staging dir {}: {e}",
                workspace.work_dir.display()
            ));
        }

        Ok(())
    }

    async fn cancel(&self, job_id: &JobId) -> Result<(), Self::Error> {
        let slurm_job_id = self
            .running_jobs
            .lock()
            .await
            .get(job_id.as_str())
            .map(|info| info.slurm_job_id);
        match slurm_job_id {
            Some(id) => self.cancel_slurm_jobs(&[id]).await,
            None => Ok(()),
        }
    }

    async fn poll_status(&self, job_id: &JobId) -> Result<JobStatus, Self::Error> {
        let slurm_job_id = {
            let running = self.running_jobs.lock().await;
            running
                .get(job_id.as_str())
                .ok_or_else(|| SlurmError::JobNotTracked {
                    job_id: job_id.to_string(),
                })?
                .slurm_job_id
            // The lock is released before the query.
        };
        let record = self
            .observe(&[slurm_job_id])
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

        let mut warned = HashSet::new();
        for job_id in &topo_order {
            if let Some(job) = graph.get_job(job_id)
                && !skip_jobs.contains(job_id)
                && !context.in_flight.contains_key(job_id)
                && let Some(kind) = job_script::unapplied_environment(job)
                && warned.insert(&job.rule)
            {
                self.emit_message(format!(
                    "Warning: rule '{}' declares a {kind} environment that SLURM job scripts do not apply: its command runs in the environment of the job, and its outputs are not cached",
                    job.rule
                ));
            }
        }

        // Create staging directory for this run.
        let run_staging = self.config.staging_dir.join(&ctx.run_id);
        tokio::fs::create_dir_all(&run_staging).await?;

        // Maps OxyMake job ID → SLURM job ID (populated as we submit).
        let mut ox_to_slurm: HashMap<String, u32> = HashMap::new();
        let mut job_submissions: HashMap<String, String> = HashMap::new();
        let mut submitted_roots = 0usize;
        let mut pending_deps = 0usize;

        let excluded: Vec<String> = self.excluded_nodes.lock().await.iter().cloned().collect();

        // Submit in topological order so upstream SLURM IDs are known
        // before downstream jobs reference them via --dependency.
        for job_id in &topo_order {
            if skip_jobs.contains(job_id) {
                continue;
            }

            if let Some(&slurm_job_id) = context.in_flight.get(job_id) {
                ox_to_slurm.insert(job_id.to_string(), slurm_job_id);
                job_submissions.insert(job_id.to_string(), slurm_job_id.to_string());
                continue;
            }

            let job = graph.get_job(job_id).ok_or_else(|| {
                SlurmError::SubmitFailed(format!("job {} not found in graph", job_id))
            })?;

            // Generate the sbatch script for this job.
            let job_staging = run_staging.join(job_id.as_str());
            let script_content =
                job_script::generate(job, &self.config, &run_staging, &excluded, &ctx.project_dir)?;
            let definition = context.definitions.get(job_id).map(String::as_str);
            let script_path = JobTrace::new(&job_staging)
                .write_script(&script_content, definition)
                .await?;

            // Collect SLURM IDs of upstream dependencies that were actually
            // submitted (not cached). Cached upstream jobs are already done —
            // their outputs exist on disk — so we don't need to wait for them.
            let upstream = graph.upstream(job_id);
            let mut dep_slurm_ids: Vec<u32> = upstream
                .iter()
                .filter(|uid| !skip_jobs.contains(uid))
                .filter_map(|uid| ox_to_slurm.get(uid.as_str()).copied())
                .collect();

            // Submit via sbatch (CLI) or REST API with dependency chain.
            let slurm_job_id = if let Some(ref client) = self.rest_client {
                let log_path = job_staging.join(job_script::log_name("%j"));
                let request = slurm_rest::build_submit_request(&slurm_rest::SubmitParams {
                    script: &script_content,
                    job_name: &format!("ox_{}_{}", job.rule, job_id),
                    config: &self.config,
                    log_path: &log_path.display().to_string(),
                    excluded_nodes: &excluded,
                    working_dir: &ctx.project_dir.display().to_string(),
                    env_vars: &std::collections::HashMap::new(),
                    options: &job_script::options(job, &self.config)?,
                });
                client.submit_job_with_deps(request, &dep_slurm_ids).await?
            } else {
                match slurm_cli::sbatch_with_deps(&script_path, &dep_slurm_ids).await {
                    Err(refusal) if !dep_slurm_ids.is_empty() => {
                        let remaining = self.unfinished(&dep_slurm_ids).await?;
                        if remaining.len() == dep_slurm_ids.len() {
                            return Err(refusal);
                        }
                        dep_slurm_ids = remaining;
                        slurm_cli::sbatch_with_deps(&script_path, &dep_slurm_ids).await?
                    }
                    submitted => submitted?,
                }
            };

            if let Some(on_submitted) = &context.on_submitted {
                on_submitted(&Submission {
                    job_id: (*job_id).clone(),
                    slurm_job_id,
                    log_path: job_staging.join(job_script::log_name(slurm_job_id)),
                })
                .map_err(|e| {
                    SlurmError::SubmitFailed(format!(
                        "SLURM accepted {job_id} as job {slurm_job_id}, which could not be recorded: {e}; cancel it with 'scancel {slurm_job_id}'"
                    ))
                })?;
            }

            if dep_slurm_ids.is_empty() {
                submitted_roots += 1;
            } else {
                pending_deps += 1;
            }

            self.emit_message(format!(
                "Submitted {} as SLURM job {slurm_job_id}{}",
                job_id,
                if dep_slurm_ids.is_empty() {
                    String::new()
                } else {
                    format!(
                        " (depends on {})",
                        dep_slurm_ids
                            .iter()
                            .map(|id| id.to_string())
                            .collect::<Vec<_>>()
                            .join(",")
                    )
                }
            ));

            ox_to_slurm.insert(job_id.to_string(), slurm_job_id);
            job_submissions.insert(job_id.to_string(), slurm_job_id.to_string());

            // Track in running_jobs for poll_status() / cancel().
            {
                let mut running = self.running_jobs.lock().await;
                running.insert(
                    job_id.to_string(),
                    SlurmJobInfo {
                        slurm_job_id,
                        script_path,
                        submitted_at: Instant::now(),
                    },
                );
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
            job_id: 42,
            state: state.into(),
            exit_code,
            peak_memory_bytes: Some(1024),
            elapsed: Some(Duration::from_secs(3)),
            node: "c1".into(),
            started_at: None,
            ended_at: None,
            cpu_time: Some(Duration::from_millis(2_500)),
            allocated: Default::default(),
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
