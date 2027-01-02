//! Implementation of `ox cancel` — cancel running or pending jobs.
//!
//! Supports four modes:
//! - `ox cancel <job-name>...` — cancel specific jobs and their downstream dependents
//! - `ox cancel --all` — cancel every running/pending job
//! - `ox cancel --rule <name>` — cancel all jobs for a rule (legacy)
//! - `ox cancel --where KEY=VALUE` — cancel the jobs that carry those tags
//!
//! A name is read against `state.db` first and the Oxymakefile only after, so
//! a running job is reachable whatever the workflow's default targets select,
//! and the cascade follows the edges that were submitted rather than the
//! graph the workflow would build today.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use ox_core::job_graph::JobGraph;
use ox_core::model::{JobId, OutputRef};
use ox_core::resolver::ResolveRequest;

use super::slurm_records::LiveJob;
use super::{common, slurm_records, submit_lock};

// ---------------------------------------------------------------------------
// Args
// ---------------------------------------------------------------------------

#[derive(clap::Args)]
pub struct CancelArgs {
    /// Job names to cancel (cancels each job and its downstream dependents).
    ///
    /// Accepts job IDs (e.g. `call-sample01`) or output file paths.
    /// When omitted, every running and pending job is selected; narrow with
    /// --rule, --session or --where.
    pub names: Vec<String>,

    /// Cancel ALL running and pending jobs.
    #[arg(long)]
    pub all: bool,

    /// Filter by tag (KEY=VALUE, repeatable; a job must carry all of them)
    ///
    /// Selects among the running and pending jobs `state.db` holds, and
    /// combines with --rule and --session. Not with job names or --all,
    /// which select jobs of their own.
    #[arg(
        long = "where",
        value_name = "KEY=VALUE",
        value_parser = common::parse_tag_filter,
        conflicts_with_all = ["names", "all"],
    )]
    pub filters: Vec<(String, String)>,

    /// Cancel only jobs for this rule
    #[arg(long)]
    pub rule: Option<String>,

    /// Cancel only jobs in this session
    #[arg(long)]
    pub session: Option<u64>,

    /// Output JSON
    #[arg(long)]
    pub json: bool,

    /// Oxymakefile path
    #[arg(short = 'f', long, default_value = "Oxymakefile.toml")]
    pub file: String,
}

// ---------------------------------------------------------------------------
// Command
// ---------------------------------------------------------------------------

pub fn cmd_cancel(args: CancelArgs) -> Result<()> {
    let db_path = Path::new(".oxymake/state.db");
    if !db_path.exists() {
        anyhow::bail!("No OxyMake state found. Run 'ox run' first.");
    }

    // A job submitted while this command works would be left with SLURM while
    // its row said `cancelled`: wait for a submission in progress to finish
    // before reading state.db at all.
    let _submitting = submit_lock::SubmitLock::take(Path::new(".oxymake"))?;

    let db = ox_state::db::StateDb::open(db_path).context("failed to open state database")?;

    // Jobs that have ended are not cancelled. When SLURM cannot say, the
    // attempt to cancel below decides.
    let live = match slurm_records::reconcile(&db, || slurm_records::file_token(&args.file)) {
        Ok(reconciled) => reconciled.live,
        Err(error) => {
            eprintln!("Warning: SLURM did not say which jobs have ended: {error:#}");
            HashMap::new()
        }
    };

    // Collect PIDs of running jobs before cancelling so we can send signals.
    let running_before = db.running_jobs_detail()?;

    // Determine which job IDs to cancel.
    let selected = if !args.names.is_empty() {
        select_by_names(&args, &db)?
    } else {
        let session_id = resolve_session_id(&db, args.session)?;
        let cancellable = db.cancellable_job_ids(args.rule.as_deref(), session_id.as_deref())?;
        select_by_tags(&db, cancellable, &args.filters)?
    };
    // One that SLURM has completed is not cancelled either. Its row still says
    // `running` when an `ox` waits for it: that one has yet to ask SLURM, and
    // writes the end (#85).
    let (completed, selected): (Vec<String>, Vec<String>) = selected
        .into_iter()
        .partition(|id| live.get(id).is_some_and(LiveJob::completed_at_slurm));
    for id in &completed {
        eprintln!("{id}: SLURM has completed it, so it is not cancelled");
    }
    // A queued remote driver must be stopped before local rows are cancelled.
    // A failed stop leaves those rows retryable. One Ray driver owns the DAG,
    // so selecting any member also cancels its active siblings.
    let selected = super::ray_remote::stop_selected(&db, selected)?;
    let slurm = slurm_records::cancel(&db, &selected, || slurm_records::file_token(&args.file))?;
    let slurm_cancelled = slurm.jobs.len();
    // A job SLURM was not asked to cancel keeps its row: it is still running
    // there, and its submission ID is the only way back to it.
    let stranded: std::collections::HashSet<&str> = slurm
        .refused
        .values()
        .flatten()
        .map(String::as_str)
        .collect();
    let selected: Vec<String> = selected
        .into_iter()
        .filter(|id| !stranded.contains(id.as_str()))
        .collect();
    let cancelled_ids = db.cancel_and_hold(&selected)?;
    // The history row of each SLURM job goes in now, while its `jobs` row is
    // still this run's: a later run that submits the job again takes that row
    // over, and the hours of the cancelled attempt belong to this one.
    slurm_records::record_cancelled(&db, &cancelled_ids)?;
    slurm_records::close_runs(&db, None)?;

    // Send SIGTERM to processes that were running (not just pending).
    //
    // Never for a job SLURM runs: the signal would stop the whole `ox` run
    // instead of the one job the command named. When SLURM has the job,
    // `scancel` took it back, and the `ox` waiting for it sees that in its next
    // question to SLURM. When the job was still waiting to be submitted, that
    // `ox` finds its row cancelled at its turn. Either way it ends that job
    // alone (#85).
    let mut signalled = 0usize;
    let mut signalled_ids: HashSet<&str> = HashSet::new();
    for detail in &running_before {
        if cancelled_ids.contains(&detail.id)
            && !detail.for_slurm
            && !slurm.jobs.contains_key(&detail.id)
            && let Some(pid) = find_job_pid(&db, &detail.id)?
        {
            send_sigterm(pid);
            signalled += 1;
            signalled_ids.insert(detail.id.as_str());
        }
    }

    // What was done to each job the command cancelled.
    let done = |id: &str| -> String {
        match (slurm.jobs.get(id), signalled_ids.contains(id)) {
            (Some(submission), _) => format!("SLURM job {submission} cancelled"),
            (None, true) => "running process signalled".into(),
            (None, false) => "had not started".into(),
        }
    };

    if args.json {
        let json = serde_json::json!({
            "cancelled": cancelled_ids.len(),
            "signalled": signalled,
            "slurm_cancelled": slurm_cancelled,
            "job_ids": cancelled_ids,
            // What was done to each job: the SLURM job cancelled by its
            // number, the `ox` process signalled, or neither.
            "jobs": cancelled_ids
                .iter()
                .map(|id| serde_json::json!({
                    "job_id": id,
                    "slurm_job_id": slurm.jobs.get(id),
                    "signalled": signalled_ids.contains(id.as_str()),
                }))
                .collect::<Vec<_>>(),
        });
        println!("{}", serde_json::to_string_pretty(&json)?);
    } else if cancelled_ids.is_empty() {
        if args.filters.is_empty() {
            println!("No running or pending jobs to cancel.");
        } else {
            println!(
                "No running or pending job carries {}. Nothing was cancelled.",
                common::describe_tag_filters(&args.filters)
            );
        }
    } else {
        let cancelled_at_slurm = match slurm_cancelled {
            0 => String::new(),
            n => format!(", {n} SLURM job(s) cancelled"),
        };
        println!(
            "Cancelled {} job(s) ({} running process(es) signalled{cancelled_at_slurm}).",
            cancelled_ids.len(),
            signalled,
        );
        for id in &cancelled_ids {
            println!("  {id}: {}", done(id));
        }
    }

    // Said last, and as an error: what the command was asked to cancel is
    // still running, and nothing here can reach it.
    if let Some((address, jobs)) = slurm.refused.iter().next() {
        let total: usize = slurm.refused.values().map(Vec::len).sum();
        anyhow::bail!(
            "{total} job(s) were not cancelled: {} of them are with {address}, and no token \
             this project holds may be sent there. Their rows are unchanged. Set SLURM_JWT, \
             or cancel them with the workflow file that names {address}",
            jobs.len()
        );
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Selection by tag
// ---------------------------------------------------------------------------

/// Keep the jobs that carry every filter tag, as `state.db` recorded them.
///
/// The tags come from the database, not from the workflow: a job is selected
/// on what was submitted, which may no longer be what the Oxymakefile would
/// build. A row registered before `state.db` kept tags has none recorded; it
/// is left alone rather than cancelled on a guess, and named so it can be
/// cancelled by name.
fn select_by_tags(
    db: &ox_state::db::StateDb,
    cancellable: Vec<String>,
    filters: &[(String, String)],
) -> Result<Vec<String>> {
    if filters.is_empty() {
        return Ok(cancellable);
    }
    let recorded = db.job_tags(&cancellable)?;
    let mut selected = Vec::new();
    let mut unknown = Vec::new();
    for id in cancellable {
        match recorded.get(&id) {
            Some(Some(tags)) => {
                if filters
                    .iter()
                    .all(|(key, value)| tags.get(key).is_some_and(|held| held == value))
                {
                    selected.push(id);
                }
            }
            _ => unknown.push(id),
        }
    }
    unknown.sort();
    for id in &unknown {
        eprintln!(
            "{id}: no tags were recorded for this job, so --where cannot judge it; \
             it is left alone. Cancel it by name or with --rule"
        );
    }
    Ok(selected)
}

// ---------------------------------------------------------------------------
// Granular cancel with downstream cascade
// ---------------------------------------------------------------------------

/// Select specific jobs by name and include their downstream dependents.
///
/// A name that `state.db` holds as a job is that job: no workflow is loaded
/// for it, so a job submitted through an explicit target — or one the
/// Oxymakefile no longer has — is still reachable. Any other name is an
/// output path, resolved by asking the workflow for *that* target rather than
/// for its defaults.
///
/// The cascade then follows the edges `state.db` recorded when the graph was
/// submitted, which is what is out there, not what the workflow would build
/// today.
fn select_by_names(args: &CancelArgs, db: &ox_state::db::StateDb) -> Result<Vec<String>> {
    let mut roots: Vec<String> = Vec::new();
    let mut paths: Vec<&String> = Vec::new();
    for name in &args.names {
        if db.job_status(name)?.is_some() {
            roots.push(name.clone());
        } else {
            paths.push(name);
        }
    }

    if !paths.is_empty() {
        let job_graph = graph_for(args, &paths).with_context(|| unknown_names(&paths))?;
        for name in &paths {
            roots.push(find_target_job(&job_graph, name)?.to_string());
        }
    }

    Ok(downstream_closure(&db.job_edges()?, &roots))
}

/// What to tell someone whose name matched nothing.
fn unknown_names<S: AsRef<str>>(names: &[S]) -> String {
    let list = names
        .iter()
        .map(|name| format!("'{}'", name.as_ref()))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "no job found matching {list}. `ox status` lists the jobs OxyMake has, \
         `ox plan` the targets of this workflow"
    )
}

/// Resolve the workflow for the given target paths and build their graph.
fn graph_for(args: &CancelArgs, paths: &[&String]) -> Result<JobGraph> {
    let file_path = PathBuf::from(&args.file);
    let workflow = common::load_workflow(&file_path)?;
    let config = common::workflow_config(&workflow);
    let wanted: Vec<String> = paths.iter().map(|name| (*name).clone()).collect();
    let targets = common::resolve_targets(&workflow, &config, &wanted);

    let existing_files = common::discover_source_files(&file_path, &workflow, &config, true);
    let request = ResolveRequest {
        targets,
        config,
        existing_files,
    };
    let resolve_result = common::resolve(&file_path, &workflow.rules, &request)
        .context("failed to resolve targets")?;
    JobGraph::build(resolve_result.jobs).context("failed to build JobGraph")
}

/// Find the job that produces the given target (job ID or output file path).
fn find_target_job(job_graph: &JobGraph, target: &str) -> Result<JobId> {
    let target_id = JobId::from(target);
    if job_graph.get_job(&target_id).is_some() {
        return Ok(target_id);
    }

    // Otherwise, find the job that produces an output matching the target path.
    for job_id in job_graph.job_ids() {
        let job = job_graph
            .get_job(job_id)
            .expect("BUG: job_ids() returned an ID not present in the graph");
        for output in &job.outputs {
            let key = match &output.reference {
                OutputRef::File(p) => p.to_string_lossy().to_string(),
                OutputRef::Virtual { id, .. } => id.clone(),
                OutputRef::InMemory { type_hint } => {
                    type_hint.clone().unwrap_or_else(|| "<memory>".into())
                }
            };
            if key == target {
                return Ok(job_id.clone());
            }
        }
    }

    anyhow::bail!("{}", unknown_names(&[target]))
}

/// The roots and everything that depends on them, as `state.db` recorded the
/// graph when it was submitted.
fn downstream_closure(edges: &[(String, String)], roots: &[String]) -> Vec<String> {
    let mut dependents: HashMap<&str, Vec<&str>> = HashMap::new();
    for (from, to) in edges {
        dependents.entry(from).or_default().push(to);
    }
    let mut selected: HashSet<&str> = roots.iter().map(String::as_str).collect();
    let mut queue: Vec<&str> = selected.iter().copied().collect();
    while let Some(job) = queue.pop() {
        for &dependent in dependents.get(job).into_iter().flatten() {
            if selected.insert(dependent) {
                queue.push(dependent);
            }
        }
    }
    selected.into_iter().map(String::from).collect()
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Resolve `--session N` (a numeric shorthand) to the actual session ID string.
///
/// If `--session` is not provided, returns `None` (cancel across all sessions).
/// The numeric value is matched against the session's PID.
fn resolve_session_id(
    db: &ox_state::db::StateDb,
    session_num: Option<u64>,
) -> Result<Option<String>> {
    let pid = match session_num {
        Some(p) => p,
        None => return Ok(None),
    };

    let sessions = db.active_sessions()?;
    for s in &sessions {
        if u64::from(s.pid) == pid {
            return Ok(Some(s.id.clone()));
        }
    }

    // Also try matching against session index (1-based order by start time).
    let mut sorted = sessions;
    sorted.sort_by_key(|s| s.started_at);
    let idx = pid as usize;
    if idx >= 1 && idx <= sorted.len() {
        return Ok(Some(sorted[idx - 1].id.clone()));
    }

    anyhow::bail!("No active session matching --session {pid}");
}

/// Find the PID of the `ox run` session that OWNS a running job.
///
/// Jobs track their session_id; sessions track their PID. The session PID
/// is the `ox run` process, not the individual job subprocess: `ox cancel`
/// runs out-of-band, so it sends SIGTERM to the owning `ox run`, which
/// handles it on the same graceful path as Ctrl+C and cancels its
/// in-flight jobs via the executor (B8).
///
/// Returns `None` when the job has no *active* owning session — never the
/// first active session in the table, which could be an unrelated run
/// (or, with a recycled PID, an unrelated process).
fn find_job_pid(db: &ox_state::db::StateDb, job_id: &str) -> Result<Option<u32>> {
    Ok(db.job_session_pid(job_id)?)
}

/// Send SIGTERM to a process via the `kill` command.
fn send_sigterm(pid: u32) {
    let _ = std::process::Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status();
}
