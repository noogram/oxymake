//! Implementation of `ox status` — show current workflow execution state.
//!
//! Automatically detects Ray DAG submissions from state.db and polls the
//! Ray Jobs API for driver status using the specific driver job ID from
//! meta.json (follow mode). Asks SLURM about the jobs submitted to it, by
//! any `ox run`, and records in state.db those that have ended.
//! Use `--ray-address` to override the auto-detected Ray dashboard address.

use std::collections::HashMap;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use ox_state::effective::{EffectiveCounts, EffectiveStatus, JobView, PendingJobView};

use super::slurm_records::{self, LiveJob};

// ---------------------------------------------------------------------------
// Args
// ---------------------------------------------------------------------------

#[derive(clap::Args)]
pub struct StatusArgs {
    /// Show status for a specific run ID (default: latest run)
    #[arg(long)]
    pub run: Option<String>,

    /// Group output by field
    #[arg(long)]
    pub group_by: Option<String>,

    /// Output JSON
    #[arg(long)]
    pub json: bool,

    /// With --json, add one record per unit (rule, wildcards, outputs, state,
    /// endpoint, submission ID, node, start/end, exit code, cache hit)
    #[arg(long, requires = "json")]
    pub units: bool,

    /// Oxymakefile path
    #[arg(short = 'f', long, default_value = "Oxymakefile.toml")]
    pub file: String,

    /// Ray dashboard address for remote DAG status (e.g., http://127.0.0.1:8265)
    #[arg(long)]
    pub ray_address: Option<String>,
}

// ---------------------------------------------------------------------------
// Command
// ---------------------------------------------------------------------------

// Snapshot schema, independent of history records and run-event envelopes.
const SCHEMA_VERSION: u32 = 1;

/// Supported `--group-by` dimensions.  Currently only `rule_name` is stored
/// in the database; `stage` is accepted as an alias (the TUI already treats
/// rule names as pipeline stages).
const VALID_GROUP_BY: &[&str] = &["rule", "stage"];

/// Format a duration in seconds into a human-readable string.
fn format_elapsed(secs: u64) -> String {
    if secs < 60 {
        format!("{}s", secs)
    } else if secs < 3600 {
        format!("{}m{}s", secs / 60, secs % 60)
    } else {
        format!("{}h{}m{}s", secs / 3600, (secs % 3600) / 60, secs % 60)
    }
}

/// Format a job's display name from its rule name and wildcard bindings.
fn format_job_name(rule_name: &str, wildcards_json: &str) -> String {
    // Parse wildcards; if non-empty, append them to make the name unique.
    if let Ok(map) =
        serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(wildcards_json)
    {
        if map.is_empty() {
            return rule_name.to_string();
        }
        let vals: Vec<String> = map
            .values()
            .map(|v| match v {
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            })
            .collect();
        format!("{}[{}]", rule_name, vals.join(","))
    } else {
        rule_name.to_string()
    }
}

/// Per-rule rollup of the effective statuses, for `--group-by`.
///
/// Derived from the same [`JobView`]s as everything else so a rule's
/// "running" column never counts a job whose session is gone.
struct RuleRollup {
    rule_name: String,
    completed: usize,
    running: usize,
    orphaned: usize,
    pending: usize,
    total: usize,
}

fn rollup_by_rule(views: &[JobView]) -> Vec<RuleRollup> {
    let mut by_rule: std::collections::BTreeMap<String, RuleRollup> =
        std::collections::BTreeMap::new();
    for v in views {
        let entry = by_rule
            .entry(v.rule_name.clone())
            .or_insert_with(|| RuleRollup {
                rule_name: v.rule_name.clone(),
                completed: 0,
                running: 0,
                orphaned: 0,
                pending: 0,
                total: 0,
            });
        entry.total += 1;
        match &v.effective {
            EffectiveStatus::Completed | EffectiveStatus::Failed | EffectiveStatus::Skipped => {
                entry.completed += 1
            }
            EffectiveStatus::Running => entry.running += 1,
            EffectiveStatus::Orphaned { .. } => entry.orphaned += 1,
            EffectiveStatus::Pending => entry.pending += 1,
            _ => {}
        }
    }
    by_rule.into_values().collect()
}

pub fn cmd_status(args: StatusArgs, theme: &ox_render::Theme) -> Result<()> {
    let db_path = Path::new(".oxymake/state.db");
    if !db_path.exists() {
        if let Some(selector) = args.run.as_deref() {
            return if args.json {
                Err(super::selector_error("run_not_found", selector, None))
            } else {
                anyhow::bail!("run '{selector}' not found")
            };
        }
        if args.json {
            // Emit a structured object so an agent parsing stdout as JSON does
            // not crash on a human-readable sentence. Absence of state is a
            // valid empty state, not an error — exit 0.
            println!(
                "{}",
                serde_json::json!({
                    "schema_version": SCHEMA_VERSION,
                    "state": "absent",
                    "message": "No OxyMake state found.",
                    "hint": "Run 'ox run' first.",
                })
            );
        } else {
            println!("No OxyMake state found. Run 'ox run' first.");
        }
        return Ok(());
    }

    // Validate --group-by early.
    if let Some(ref g) = args.group_by
        && !VALID_GROUP_BY.contains(&g.as_str())
    {
        anyhow::bail!(
            "unsupported --group-by value '{}'; valid values: {}",
            g,
            VALID_GROUP_BY.join(", ")
        );
    }

    let db = ox_state::db::StateDb::open(db_path)?;

    if let Some(selector) = args.run.as_deref()
        && !super::exact_run_exists(&db, selector)?
    {
        return if args.json {
            Err(super::selector_error("run_not_found", selector, None))
        } else {
            anyhow::bail!("run '{selector}' not found")
        };
    }

    // Resolve the target run: explicit --run, or latest from the runs table.
    let run_id = match args.run {
        Some(ref id) => Some(id.clone()),
        None => db.latest_run_id()?,
    };

    // Determine executor type and Ray address for the target run.
    // Scope detection to the current run to avoid bleeding metadata from
    // prior runs (e.g., showing Ray info after a local run).
    let (executor_type, ray_addr) = if let Some(ref addr) = args.ray_address {
        ("ray".to_string(), Some(addr.clone()))
    } else if let Some(ref rid) = run_id {
        match db.dag_submission_for_run(rid) {
            Ok(Some((executor, addr))) => {
                let ray = if executor == "ray" { addr } else { None };
                (executor, ray)
            }
            _ => {
                // No dag_submission for this run — check meta.json scoped to run.
                if let Some(meta) = read_run_meta(rid) {
                    let executor = meta
                        .get("executor")
                        .and_then(|v| v.as_str())
                        .unwrap_or("local")
                        .to_string();
                    let ray = if executor == "ray" {
                        meta.get("ray_address")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string())
                    } else {
                        None
                    };
                    (executor, ray)
                } else {
                    ("local".to_string(), None)
                }
            }
        }
    } else {
        ("local".to_string(), None)
    };

    // Sync results from the remote executor *before* reading counts so
    // that the displayed state is up-to-date on the very first call.
    if let Some(ref rid) = run_id
        && executor_type == "ray"
    {
        sync_results_from_driver(&db, rid);
        if let Err(error) = super::ray_remote::sync_driver_failures(&db, rid, ray_addr.as_deref()) {
            if args.run.is_some() {
                let reason = format!("{error:#}");
                return if args.json {
                    Err(super::selector_error(
                        "run_remote_unavailable",
                        rid,
                        Some(&reason),
                    ))
                } else {
                    anyhow::bail!("remote status for run '{rid}' is unavailable: {reason}")
                };
            }
            eprintln!("Warning: failed to sync Ray driver: {error:#}");
        }
    }
    // Whatever the target run: jobs of any run may still be with SLURM.
    let slurm_jobs = match slurm_records::reconcile(&db, || slurm_records::file_token(&args.file)) {
        Ok(reconciled) => {
            // A run whose own jobs are at an address no token may be sent to
            // cannot be reported on: it is already an error here when SLURM
            // cannot be read at all, and this is the same ignorance.
            if let Some(rid) = args.run.as_deref()
                && let Some(address) = reconciled.unread_run(rid)
            {
                let reason = format!(
                    "no token this project holds may be sent to {address}, where this run's \
                     jobs were submitted. Set SLURM_JWT, or use the workflow file that names \
                     {address}"
                );
                return if args.json {
                    Err(super::selector_error(
                        "run_remote_unavailable",
                        rid,
                        Some(&reason),
                    ))
                } else {
                    anyhow::bail!("remote status for run '{rid}' is unavailable: {reason}")
                };
            }
            reconciled.live
        }
        Err(error) => {
            let reason = format!("{error:#}");
            if let Some(rid) = args.run.as_deref()
                && slurm_records::has_jobs_in_flight(&db, rid)?
            {
                return if args.json {
                    Err(super::selector_error(
                        "run_remote_unavailable",
                        rid,
                        Some(&reason),
                    ))
                } else {
                    anyhow::bail!("remote status for run '{rid}' is unavailable: {reason}")
                };
            }
            eprintln!("Warning: failed to read SLURM: {reason}");
            HashMap::new()
        }
    };

    // A user-supplied selector is a closed namespace. Resolve its one bound
    // Ray driver before emitting local status, and never broaden to a cluster
    // listing when that driver is unavailable.
    let strict_ray_printed = if args.run.is_some() {
        if let Some(ref addr) = ray_addr {
            sync_and_print_ray_status(addr, run_id.as_deref(), true, args.json, theme)?;
            true
        } else {
            false
        }
    } else {
        false
    };

    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    // Every count and every line below comes from the one read-side
    // derivation in `ox-state` (ADR-012): a `running` row counts as running
    // only while its session is `active` with a heartbeat younger than the
    // lease.  Reading `jobs.status` verbatim is what used to print
    // "Sessions: 0 active" next to "1 running".  This reader never writes:
    // reclaiming orphaned rows stays with `ox run`.
    let lease_secs = ox_state::effective::lease_secs_from_env();

    // Scope queries to the target run when available.  Fall back to the
    // unscoped (all-jobs) queries when no run is recorded yet (e.g., old
    // databases that predate the run_id column on jobs).
    // The live state of a job SLURM has comes from SLURM.
    let overlay = |view: &mut JobView| {
        let Some(job) = slurm_jobs.get(&view.id) else {
            return;
        };
        if let Some(effective) = job.effective() {
            let started_at = job.started_at.or(view.started_at);
            view.started_at = started_at.filter(|_| effective.is_running());
            view.effective = effective;
        }
    };
    let mut views = db.job_views(run_id.as_deref(), now_secs, lease_secs)?;
    views.iter_mut().for_each(overlay);
    let views = views;
    let counts = EffectiveCounts::from_views(&views);
    let sessions = db.active_sessions()?;

    let total = counts.total();

    let running_jobs: Vec<&JobView> = views.iter().filter(|v| v.effective.is_running()).collect();
    let orphaned_jobs: Vec<&JobView> = views.iter().filter(|v| v.effective.is_orphaned()).collect();
    let mut pending_jobs = db.pending_job_views(run_id.as_deref(), now_secs, lease_secs)?;
    pending_jobs.retain(|job| !slurm_jobs.get(&job.id).is_some_and(|job| job.running));
    // In SLURM's queue for a session that claimed it, which only claims a job
    // whose upstreams have ended.
    let claimed = |view: &&JobView| {
        view.effective == EffectiveStatus::Pending && view.declared_status != "pending"
    };
    pending_jobs.extend(views.iter().filter(claimed).map(|view| PendingJobView {
        id: view.id.clone(),
        rule_name: view.rule_name.clone(),
        wildcards: view.wildcards.clone(),
        waiting_for: Vec::new(),
    }));
    for upstream in pending_jobs.iter_mut().flat_map(|job| &mut job.waiting_for) {
        if let Some(effective) = slurm_jobs.get(&upstream.id).and_then(LiveJob::effective) {
            upstream.effective = effective;
        }
    }

    // Age of an orphan, measured from the abandoned attempt's start.
    let orphan_age = |v: &JobView| v.started_at.map(|s| now_secs.saturating_sub(s));

    if args.json {
        let running_json: Vec<serde_json::Value> = running_jobs
            .iter()
            .map(|j| {
                let elapsed = j.started_at.map(|s| now_secs.saturating_sub(s));
                serde_json::json!({
                    "name": format_job_name(&j.rule_name, &j.wildcards),
                    "status": "running",
                    "elapsed_secs": elapsed,
                })
            })
            .collect();

        let orphaned_json: Vec<serde_json::Value> = orphaned_jobs
            .iter()
            .map(|j| {
                let reason = j.effective.orphan_reason();
                serde_json::json!({
                    "name": format_job_name(&j.rule_name, &j.wildcards),
                    "status": "orphaned",
                    "declared_status": j.declared_status,
                    "reason": reason.map(|r| r.as_str()),
                    "reason_description": reason.map(|r| r.describe()),
                    "session_id": j.session_id,
                    "elapsed_secs": orphan_age(j),
                })
            })
            .collect();

        let pending_json: Vec<serde_json::Value> = pending_jobs
            .iter()
            .map(|j| {
                let waiting_for: Vec<&str> =
                    j.waiting_for.iter().map(|u| u.rule_name.as_str()).collect();
                serde_json::json!({
                    "name": format_job_name(&j.rule_name, &j.wildcards),
                    "status": "pending",
                    "waiting_for": waiting_for,
                    "waiting_for_orphaned": j.orphaned_upstreams(),
                    "submission_id": slurm_jobs.get(&j.id).map(|job| job.slurm_job_id.to_string()),
                })
            })
            .collect();

        let mut json = serde_json::json!({
            "schema_version": SCHEMA_VERSION,
            "run_id": run_id,
            "executor": executor_type,
            "sessions": sessions.len(),
            "jobs": {
                "total": total,
                "completed": counts.completed,
                "running": counts.running,
                "orphaned": counts.orphaned,
                "failed": counts.failed,
                "pending": counts.pending,
                "skipped": counts.skipped,
                "cached": counts.cached,
                "cancelled": counts.cancelled,
            },
            "running_jobs": running_json,
            "orphaned_jobs": orphaned_json,
            "pending_jobs": pending_json,
        });

        if args.units {
            let run = run_id.as_deref().unwrap_or_default();
            let units: Vec<serde_json::Value> = db
                .unit_views(run, now_secs, lease_secs)?
                .iter_mut()
                .map(|u| {
                    overlay(&mut u.view);
                    let wildcards = serde_json::from_str::<serde_json::Value>(&u.view.wildcards)
                        .unwrap_or_else(|_| serde_json::json!({}));
                    serde_json::json!({
                        "job_id": u.view.id,
                        "rule": u.view.rule_name,
                        "wildcards": wildcards,
                        "outputs": u.outputs,
                        "state": u.view.effective.as_str(),
                        "executor": u.executor,
                        "endpoint": u.endpoint,
                        "submission_id": u.submission_id,
                        "node": u.node,
                        "started_at": u.view.started_at,
                        "ended_at": u.view.completed_at,
                        "exit_code": u.view.exit_code,
                        "cache_hit": u.cache_hit,
                        // The last execution that started, for a rule that
                        // resumes after its time limit (#72).
                        "attempt": slurm_jobs.get(&u.view.id).and_then(slurm_records::LiveJob::attempt),
                        // What SLURM last answered for the job, which may be
                        // terminal while the `ox` waiting for it has not
                        // written that end yet (#85).
                        "slurm_state": slurm_jobs.get(&u.view.id).and_then(|job| job.state.clone()),
                    })
                })
                .collect();
            json.as_object_mut()
                .unwrap()
                .insert("units".to_string(), serde_json::Value::Array(units));
        }

        if args.group_by.is_some() {
            let stats = rollup_by_rule(&views);
            let groups: Vec<serde_json::Value> = stats
                .iter()
                .map(|s| {
                    let progress_pct = if s.total == 0 {
                        0.0
                    } else {
                        (s.completed as f64 / s.total as f64) * 100.0
                    };
                    serde_json::json!({
                        "name": s.rule_name,
                        "total": s.total,
                        "completed": s.completed,
                        "running": s.running,
                        "orphaned": s.orphaned,
                        "pending": s.pending,
                        "progress_pct": (progress_pct * 100.0).round() / 100.0,
                    })
                })
                .collect();
            json.as_object_mut()
                .unwrap()
                .insert("groups".to_string(), serde_json::Value::Array(groups));
        }

        println!("{}", serde_json::to_string_pretty(&json)?);
    } else {
        // ------ Run header ------
        if let Some(ref rid) = run_id {
            println!(
                "{} {}  ({})",
                theme.header.apply_to("Run:"),
                theme.highlight.apply_to(rid),
                theme.info.apply_to(&executor_type)
            );
        }
        println!(
            "{} {} active",
            theme.header.apply_to("Sessions:"),
            sessions.len()
        );
        let orphaned_segment = if counts.orphaned > 0 {
            format!(
                ", {}",
                theme
                    .error
                    .apply_to(format!("{} orphaned", counts.orphaned))
            )
        } else {
            String::new()
        };
        println!(
            "{} {} total ({}, {}{}, {}, {} pending, {} cached, {} cancelled)",
            theme.header.apply_to("Jobs:"),
            total,
            theme
                .success
                .apply_to(format!("{} completed", counts.completed)),
            theme
                .running
                .apply_to(format!("{} running", counts.running)),
            orphaned_segment,
            theme.error.apply_to(format!("{} failed", counts.failed)),
            counts.pending,
            counts.cached,
            counts.cancelled
        );

        // ------ Running jobs with elapsed time ------
        if !running_jobs.is_empty() {
            println!(
                "{} {} jobs in progress",
                theme.running.apply_to("Running:"),
                running_jobs.len()
            );
            for j in &running_jobs {
                let name = format_job_name(&j.rule_name, &j.wildcards);
                let mut elapsed = j
                    .started_at
                    .map(|s| format_elapsed(now_secs.saturating_sub(s)))
                    .unwrap_or_else(|| "?".to_string());
                // Which execution this is, for a rule that resumes after its
                // time limit (#72).
                if let Some(attempt) = slurm_jobs.get(&j.id).and_then(|job| job.attempt()) {
                    elapsed.push_str(&format!("  attempt {attempt}"));
                }
                // SLURM has ended it; the `ox` waiting for it decides on
                // retries, checks the outputs and writes the end. Said, not
                // written: the row and the run stay as they are (#85).
                if slurm_jobs
                    .get(&j.id)
                    .is_some_and(|job| job.ended_at_slurm())
                {
                    elapsed.push_str("  ended at SLURM, not yet recorded");
                }
                println!(
                    "  {:<30} {}  {}",
                    theme.highlight.apply_to(&name),
                    theme.running.apply_to("running"),
                    theme.muted.apply_to(&elapsed)
                );
            }
            println!();
        }

        // ------ Orphaned jobs: claimed by a session that is gone ------
        if !orphaned_jobs.is_empty() {
            println!(
                "{} {} jobs abandoned by a dead session",
                theme.error.apply_to("Orphaned:"),
                orphaned_jobs.len()
            );
            for j in &orphaned_jobs {
                let name = format_job_name(&j.rule_name, &j.wildcards);
                let age = orphan_age(j)
                    .map(format_elapsed)
                    .unwrap_or_else(|| "?".to_string());
                let reason = j
                    .effective
                    .orphan_reason()
                    .map(|r| r.describe())
                    .unwrap_or("unknown");
                println!(
                    "  {:<30} {}  {}  {}",
                    theme.highlight.apply_to(&name),
                    theme.error.apply_to("orphaned"),
                    theme.muted.apply_to(&age),
                    theme.muted.apply_to(format!("({reason})"))
                );
            }
            println!(
                "  {}",
                theme
                    .muted
                    .apply_to("the next `ox run` re-evaluates them; `ox status` never reclaims")
            );
            println!();
        }

        // ------ Pending jobs with blockers ------
        if !pending_jobs.is_empty() {
            println!(
                "{} {} jobs waiting",
                theme.muted.apply_to("Pending:"),
                pending_jobs.len()
            );
            for j in &pending_jobs {
                let name = format_job_name(&j.rule_name, &j.wildcards);
                if let Some(job) = slurm_jobs.get(&j.id) {
                    let mut queued = format!("queued as SLURM job {}", job.slurm_job_id);
                    if let Some(attempt) = job.attempt() {
                        queued.push_str(&format!(", after attempt {attempt}"));
                    }
                    if job.ended_at_slurm() {
                        queued =
                            format!("SLURM job {} has ended, not yet recorded", job.slurm_job_id);
                    }
                    println!(
                        "  {:<30} {}",
                        theme.highlight.apply_to(&name),
                        theme.muted.apply_to(queued)
                    );
                } else if j.waiting_for.is_empty() {
                    println!(
                        "  {:<30} {}",
                        theme.highlight.apply_to(&name),
                        theme.success.apply_to("ready")
                    );
                } else {
                    // Name the upstream's effective status so a blocker that
                    // nobody is executing any more does not read as progress.
                    let blockers = j
                        .waiting_for
                        .iter()
                        .map(|u| {
                            if u.effective.is_orphaned() {
                                format!("{} (orphaned)", u.rule_name)
                            } else {
                                u.rule_name.clone()
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    println!(
                        "  {:<30} waiting for: {}",
                        theme.highlight.apply_to(&name),
                        theme.muted.apply_to(&blockers)
                    );
                }
            }
            println!();
        }

        // ------ Group-by breakdown ------
        if args.group_by.is_some() {
            for s in &rollup_by_rule(&views) {
                let progress_pct = if s.total == 0 {
                    0.0
                } else {
                    (s.completed as f64 / s.total as f64) * 100.0
                };
                let orphaned = if s.orphaned > 0 {
                    format!(", {} orphaned", s.orphaned)
                } else {
                    String::new()
                };
                println!(
                    "  {:<20} {}/{} ({:.1}%)  {} running{}",
                    theme.highlight.apply_to(&s.rule_name),
                    s.completed,
                    s.total,
                    progress_pct,
                    s.running,
                    orphaned
                );
            }
        }
    }

    if let Some(ref addr) = ray_addr
        && !strict_ray_printed
    {
        // Print run metadata from meta.json if available.
        if !args.json
            && let Some(ref rid) = run_id
        {
            print_run_meta(rid, theme);
        }
        sync_and_print_ray_status(
            addr,
            run_id.as_deref(),
            args.run.is_some(),
            args.json,
            theme,
        )?;
    }

    Ok(())
}

/// Read and parse a specific run's meta.json file.
fn read_run_meta(run_id: &str) -> Option<serde_json::Value> {
    let meta_path = std::path::Path::new(".oxymake/runs")
        .join(run_id)
        .join("meta.json");
    let content = std::fs::read_to_string(&meta_path).ok()?;
    serde_json::from_str(&content).ok()
}

/// Print Ray run metadata from a specific run's meta.json file.
fn print_run_meta(run_id: &str, theme: &ox_render::Theme) {
    let meta_path = std::path::Path::new(".oxymake/runs")
        .join(run_id)
        .join("meta.json");

    let content = match std::fs::read_to_string(&meta_path) {
        Ok(c) => c,
        Err(_) => return,
    };

    let meta: serde_json::Value = match serde_json::from_str(&content) {
        Ok(m) => m,
        Err(_) => return,
    };

    if meta.get("executor").and_then(|v| v.as_str()) != Some("ray") {
        return;
    }

    let ray_addr = meta
        .get("ray_address")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    let ray_job_id = meta
        .get("ray_job_id")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    let active = meta
        .get("active_jobs")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let skipped = meta
        .get("skipped_jobs")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let total = meta.get("total_jobs").and_then(|v| v.as_u64()).unwrap_or(0);

    println!(
        "\n{} {}",
        theme.header.apply_to("Executor:"),
        theme.info.apply_to("Ray")
    );
    println!("  Dashboard: {}", theme.highlight.apply_to(ray_addr));
    println!("  Driver job: {}", theme.muted.apply_to(ray_job_id));
    println!(
        "  Jobs: {} active, {} cached, {} total",
        theme.running.apply_to(active),
        theme.cached.apply_to(skipped),
        total
    );
}

/// Poll the Ray Jobs API for the specific driver job ID (follow mode).
///
/// Instead of listing all jobs on the cluster and filtering, reads the
/// driver submission ID from meta.json and polls its status directly.
/// Falls back to listing all OxyMake DAG drivers if no run-specific
/// driver ID is available.
fn sync_and_print_ray_status(
    ray_address: &str,
    run_id: Option<&str>,
    explicit_selector: bool,
    json_output: bool,
    theme: &ox_render::Theme,
) -> Result<()> {
    // Use a blocking tokio runtime since cmd_status is sync.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;

    rt.block_on(async {
        let http_client = match ox_exec_ray::ray_client_http(std::time::Duration::from_secs(10)) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("\nFailed to create HTTP client: {}", e);
                return Ok(());
            }
        };

        let ray_client =
            ox_exec_ray::ray_client::RayClient::new(ray_address.to_string(), http_client)?;

        // Follow mode: poll the specific driver job ID from meta.json.
        if let Some(rid) = run_id {
            if let Some(driver_job_id) = read_run_meta(rid).and_then(|m| {
                m.get("ray_job_id")
                    .and_then(|v| v.as_str())
                    .map(String::from)
            }) {
                match ray_client.get_job_details(&driver_job_id).await {
                    Ok(details) => {
                        let status = format!("{:?}", details.status).to_uppercase();
                        if json_output {
                            println!(
                                "\n{}",
                                serde_json::to_string_pretty(&serde_json::json!({
                                    "schema_version": SCHEMA_VERSION,
                                    "ray_driver": {
                                        "run_id": rid,
                                        "driver_job_id": driver_job_id,
                                        "status": status,
                                        "message": details.message,
                                    }
                                }))?
                            );
                        } else {
                            let styled_status = match status.as_str() {
                                "RUNNING" | "PENDING" => theme.running.apply_to(&status),
                                "SUCCEEDED" => theme.success.apply_to(&status),
                                "FAILED" | "STOPPED" => theme.error.apply_to(&status),
                                _ => theme.muted.apply_to(&status),
                            };
                            println!(
                                "\n{} driver {} ({})",
                                theme.header.apply_to("Ray:"),
                                styled_status,
                                theme.muted.apply_to(&driver_job_id),
                            );
                            if let Some(ref msg) = details.message
                                && !msg.is_empty()
                            {
                                println!("  {}", theme.muted.apply_to(msg));
                            }
                        }
                        return Ok(());
                    }
                    Err(e) => {
                        if explicit_selector {
                            let reason = format!("failed to poll Ray driver {driver_job_id}: {e}");
                            return if json_output {
                                Err(super::selector_error(
                                    "run_remote_unavailable",
                                    rid,
                                    Some(&reason),
                                ))
                            } else {
                                anyhow::bail!(
                                    "remote status for run '{rid}' is unavailable: {reason}"
                                )
                            };
                        }
                        eprintln!("\nFailed to poll Ray driver job {}: {}", driver_job_id, e);
                    }
                }
            }
            if explicit_selector {
                let reason = "the selected run has no bound Ray driver metadata";
                return if json_output {
                    Err(super::selector_error(
                        "run_remote_unavailable",
                        rid,
                        Some(reason),
                    ))
                } else {
                    anyhow::bail!("remote status for run '{rid}' is unavailable: {reason}")
                };
            }
        }

        // Fallback: list all OxyMake DAG driver jobs on the cluster.
        let job_list = match ray_client.list_jobs().await {
            Ok(list) => list,
            Err(e) => {
                eprintln!("\nRay cluster at {} unreachable: {}", ray_address, e);
                return Ok(());
            }
        };

        let driver_jobs: Vec<&ox_exec_ray::JobSummary> = job_list
            .data
            .iter()
            .filter(|j| {
                j.metadata
                    .as_ref()
                    .and_then(|m| m.get("oxymake_dag_driver"))
                    .map(|v| v == "true")
                    .unwrap_or(false)
            })
            .collect();

        if driver_jobs.is_empty() {
            if !json_output {
                eprintln!("\nNo OxyMake DAG submissions found on Ray cluster.");
            }
            return Ok(());
        }

        if json_output {
            let ray_status: Vec<serde_json::Value> = driver_jobs
                .iter()
                .map(|j| {
                    let run_id = j
                        .metadata
                        .as_ref()
                        .and_then(|m| m.get("oxymake_run_id"))
                        .cloned()
                        .unwrap_or_else(|| "unknown".to_string());
                    let total: usize = j
                        .metadata
                        .as_ref()
                        .and_then(|m| m.get("oxymake_dag_total_jobs"))
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0);
                    serde_json::json!({
                        "run_id": run_id,
                        "driver_status": j.status,
                        "total_jobs": total,
                    })
                })
                .collect();
            println!(
                "\n{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "schema_version": SCHEMA_VERSION,
                    "ray_dag_submissions": ray_status
                }))?
            );
        } else {
            println!("\n{}", theme.header.apply_to("--- Ray DAG Submissions ---"));
            for j in &driver_jobs {
                let run_id = j
                    .metadata
                    .as_ref()
                    .and_then(|m| m.get("oxymake_run_id"))
                    .cloned()
                    .unwrap_or_else(|| "unknown".to_string());
                let total: usize = j
                    .metadata
                    .as_ref()
                    .and_then(|m| m.get("oxymake_dag_total_jobs"))
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
                let status_upper = j.status.to_uppercase();
                let styled_status = match status_upper.as_str() {
                    "RUNNING" | "PENDING" => theme.running.apply_to(&status_upper),
                    "SUCCEEDED" => theme.success.apply_to(&status_upper),
                    "FAILED" | "STOPPED" => theme.error.apply_to(&status_upper),
                    _ => theme.muted.apply_to(&status_upper),
                };
                println!(
                    "  Run {}: driver {} ({} tasks)",
                    theme.highlight.apply_to(&run_id),
                    styled_status,
                    total,
                );
            }
        }

        Ok(())
    })
}

/// Reconcile only this run's results and current rows. Older result files must
/// never mask a newly submitted driver's failure or modify a newer run's jobs.
///
/// Per-task records come first: each task writes one as soon as it ends, so
/// they survive a killed driver and carry the task's usage and node, which
/// reach job history and the run's event log. The driver's end-of-run
/// `results.json` still covers jobs without a record (a task that never ran
/// because an upstream failed).
fn sync_results_from_driver(db: &ox_state::db::StateDb, run_id: &str) {
    let runs = std::path::Path::new(".oxymake/runs");
    let Ok(current) = db.job_ids_for_run(run_id) else {
        return;
    };
    let current: std::collections::HashSet<_> = current.into_iter().collect();
    let records: Vec<_> =
        ox_exec_ray::task_record::read_all(&super::ray_records::tasks_dir(runs, run_id))
            .into_iter()
            .filter(|record| current.contains(&record.job_id))
            .collect();
    let results = std::fs::read_to_string(runs.join(run_id).join("results.json"))
        .ok()
        .and_then(|content| {
            serde_json::from_str::<HashMap<String, serde_json::Value>>(&content).ok()
        })
        .unwrap_or_default();
    if records.is_empty() && results.is_empty() {
        return;
    }
    let Ok(session) = db.create_session(std::process::id(), "ray-results-sync", None) else {
        return;
    };
    let events = super::ray_records::apply(
        db,
        run_id,
        &session,
        super::ray_records::Owner::Reconcile,
        &records,
        // The workflow is not loaded here, so declared outputs are unknown.
        &|_| Vec::new(),
    );
    super::ray_records::append_to_event_log(
        std::path::Path::new(".oxymake/events"),
        run_id,
        &events,
    );
    let recorded: std::collections::HashSet<_> = records
        .iter()
        .map(|record| record.job_id.as_str())
        .collect();
    for (job_id, info) in results {
        if !current.contains(&job_id) || recorded.contains(job_id.as_str()) {
            continue;
        }
        let status = info.get("status").and_then(|v| v.as_str());
        let exit_code = info.get("exit_code").and_then(|v| v.as_i64()).unwrap_or(1) as i32;
        match status {
            Some("completed") => {
                let _ = db.claim_job(&job_id, &session);
                let _ = db.reconcile_complete_job(&job_id, exit_code, "");
            }
            Some("failed") => {
                let _ = db.claim_job(&job_id, &session);
                let _ = db.reconcile_fail_job(&job_id, exit_code);
            }
            _ => {}
        }
    }
    let _ = db.complete_session(&session);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_run_meta_returns_none_for_missing_dir() {
        assert!(read_run_meta("nonexistent-run-id-xyz").is_none());
    }

    #[test]
    fn ray_meta_json_round_trip() {
        let meta = serde_json::json!({
            "executor": "ray",
            "ray_address": "http://127.0.0.1:8265",
            "ray_job_id": "raysubmit_abc123",
            "run_id": "run-001",
            "total_jobs": 10,
            "active_jobs": 8,
            "skipped_jobs": 2,
        });

        assert_eq!(meta.get("executor").and_then(|v| v.as_str()), Some("ray"));
        assert_eq!(
            meta.get("ray_job_id").and_then(|v| v.as_str()),
            Some("raysubmit_abc123")
        );
        assert_eq!(
            meta.get("ray_address").and_then(|v| v.as_str()),
            Some("http://127.0.0.1:8265")
        );
    }

    #[test]
    fn results_json_parsing() {
        let results_str = r#"{"job-a":{"status":"completed","exit_code":0},"job-b":{"status":"failed","exit_code":1},"job-c":{"status":"running"}}"#;
        let parsed: HashMap<String, serde_json::Value> = serde_json::from_str(results_str).unwrap();

        assert_eq!(parsed.len(), 3);
        assert_eq!(
            parsed["job-a"].get("status").and_then(|v| v.as_str()),
            Some("completed")
        );
        assert_eq!(
            parsed["job-b"].get("exit_code").and_then(|v| v.as_i64()),
            Some(1)
        );
    }

    #[test]
    fn format_elapsed_formatting() {
        assert_eq!(format_elapsed(0), "0s");
        assert_eq!(format_elapsed(59), "59s");
        assert_eq!(format_elapsed(60), "1m0s");
        assert_eq!(format_elapsed(3661), "1h1m1s");
    }

    #[test]
    fn format_job_name_no_wildcards() {
        assert_eq!(format_job_name("build", "{}"), "build");
    }

    #[test]
    fn format_job_name_with_wildcards() {
        assert_eq!(format_job_name("build", r#"{"arch":"x86"}"#), "build[x86]");
    }
}
