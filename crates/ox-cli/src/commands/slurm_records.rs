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
use ox_exec_slurm::job_script::unapplied_environment;
use ox_exec_slurm::job_trace::{JobTrace, TraceMismatch};
use ox_exec_slurm::slurm_cli::SacctRecord;
use ox_exec_slurm::{SlurmConfig, SlurmError, SlurmExecutor, status_parser};
use ox_state::db::{RemoteJobSubmission, StateDb, SubmissionEnd, SubmissionOutcome};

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
        Some(self.record.as_ref()?.elapsed?.as_millis() as u64)
    }

    fn peak_memory_bytes(&self) -> Option<u64> {
        self.record.as_ref()?.peak_memory_bytes
    }

    fn node(&self) -> Option<String> {
        let node = &self.record.as_ref()?.node;
        // What `sacct` prints for a job that never reached a node — a
        // cancellation, or a dependent SLURM killed.
        (!node.is_empty() && node != "None assigned").then(|| node.clone())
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

fn executor_at(address: Option<String>, token_cmd: Option<&str>) -> SlurmExecutor {
    let config = SlurmConfig {
        api_url: address,
        token_cmd: token_cmd.map(Into::into),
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
        // The node, though, is recorded for every job that ended: it is the
        // first thing one looks for after a failure on a cluster.
        let nodes = jobs
            .iter()
            .filter_map(|job| Some((job.submission.job_id.clone(), job.node()?)))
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
            &HashMap::new(),
            &nodes,
        )?;
        events.insert(run, jobs.iter().map(|job| job.event()).collect());
    }
    Ok(events)
}

/// The command that gives a slurmrestd token, from the workflow at `file`.
pub(super) fn token_cmd(file: &str) -> Option<String> {
    let workflow = super::common::load_workflow_quiet(Path::new(file)).ok()?;
    workflow.executor_config.slurm?.token_cmd
}

/// The token command to use, read only when a job went through slurmrestd.
fn token_cmd_if_needed(
    jobs: &BTreeMap<Option<String>, Vec<RemoteJobSubmission>>,
    token_cmd: impl FnOnce() -> Option<String>,
) -> Option<String> {
    jobs.keys().any(Option::is_some).then(token_cmd).flatten()
}

/// Bring state.db up to date with SLURM, and return the jobs it still has by
/// OxyMake job ID. An error means that SLURM could not be read: nothing is
/// known of the jobs state.db has as submitted.
pub(super) fn reconcile(
    db: &StateDb,
    token_cmd: impl FnOnce() -> Option<String>,
) -> Result<HashMap<String, LiveJob>> {
    let mut live = HashMap::new();
    let submitted = in_flight(db)?;
    if !submitted.is_empty() {
        let token_cmd = token_cmd_if_needed(&submitted, token_cmd);
        super::ray_remote::runtime()?.block_on(async {
            for (address, jobs) in submitted {
                let executor = executor_at(address, token_cmd.as_deref());
                let (still, ended) = observe(&executor, jobs).await?;
                live.extend(still);
                for (run, events) in settle(db, &ended)? {
                    append_events(Path::new(EVENTS_DIR), &run, &events).await;
                }
            }
            anyhow::Ok(())
        })?;
    }
    close_runs(db)?;
    Ok(live)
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
    token_cmd: impl FnOnce() -> Option<String>,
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
    match reconcile(&db, token_cmd) {
        Ok(live) => {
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

/// Cancel the jobs among `selected` that SLURM may still have, and return how
/// many there were. After an error, state.db still names them.
pub(super) fn cancel(
    db: &StateDb,
    selected: &[String],
    token_cmd: impl FnOnce() -> Option<String>,
) -> Result<usize> {
    let selected: HashSet<&str> = selected.iter().map(String::as_str).collect();
    let submitted = in_flight(db)?;
    let token_cmd = token_cmd_if_needed(&submitted, token_cmd);
    let mut cancelled = 0;
    for (address, jobs) in submitted {
        let ids: Vec<u32> = jobs
            .iter()
            .filter(|job| selected.contains(job.job_id.as_str()))
            .filter_map(|job| job.submission_id.parse().ok())
            .collect();
        if ids.is_empty() {
            continue;
        }
        super::ray_remote::runtime()?
            .block_on(executor_at(address, token_cmd.as_deref()).cancel_slurm_jobs(&ids))
            .context("could not cancel SLURM jobs; local cancellation not recorded")?;
        cancelled += ids.len();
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

/// Whether the outputs of a job that SLURM ran may be cached: its script must
/// have applied the environment that its cache key covers.
pub(super) fn is_cacheable(job: &ConcreteJob) -> bool {
    unapplied_environment(job).is_none()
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
            .filter(|(job, _)| is_cacheable(job))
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
