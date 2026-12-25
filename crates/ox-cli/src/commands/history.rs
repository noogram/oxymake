//! Implementation of `ox history` — display past runs and job execution details.

use std::path::Path;

use anyhow::Result;

// ---------------------------------------------------------------------------
// Args
// ---------------------------------------------------------------------------

#[derive(clap::Args)]
pub struct HistoryArgs {
    /// Show details for a specific run ID (e.g., "run-1234")
    #[arg(long)]
    pub run_id: Option<String>,

    /// Output NDJSON (one JSON object per line)
    #[arg(long)]
    pub json: bool,

    /// Oxymakefile path
    #[arg(short = 'f', long, default_value = "Oxymakefile.toml")]
    pub file: String,
}

// ---------------------------------------------------------------------------
// Command
// ---------------------------------------------------------------------------

// History schema, independent of status snapshots and run-event envelopes.
const SCHEMA_VERSION: u32 = 1;

pub fn cmd_history(args: HistoryArgs, theme: &ox_render::Theme) -> Result<()> {
    let db_path = Path::new(".oxymake/state.db");
    if !db_path.exists() {
        if let Some(selector) = args.run_id.as_deref() {
            return if args.json {
                Err(super::selector_error("run_not_found", selector, None))
            } else {
                anyhow::bail!("run '{selector}' not found")
            };
        }
        if !args.json {
            println!("No OxyMake state found. Run 'ox run' first.");
        }
        return Ok(());
    }

    let db = ox_state::db::StateDb::open(db_path)?;

    match args.run_id {
        Some(ref run_id) => show_run_detail(&db, run_id, args.json, theme),
        None => list_runs(&db, args.json, theme),
    }
}

// ---------------------------------------------------------------------------
// List runs
// ---------------------------------------------------------------------------

fn list_runs(db: &ox_state::db::StateDb, json: bool, theme: &ox_render::Theme) -> Result<()> {
    let runs = db.list_runs()?;
    if runs.is_empty() {
        if json {
            // Emit nothing (empty NDJSON stream)
        } else {
            println!("No runs found.");
        }
        return Ok(());
    }

    if json {
        for run in &runs {
            let slowest = db.slowest_rules_for_run(&run.id, 3).unwrap_or_default();
            let slowest_json: Vec<_> = slowest
                .iter()
                .map(|s| {
                    serde_json::json!({
                        "rule": s.rule_name,
                        "total_ms": s.total_ms,
                        "max_ms": s.max_ms,
                        "job_count": s.job_count,
                    })
                })
                .collect();
            let usage = db.run_usage(&run.id)?;
            let obj = serde_json::json!({
                "schema_version": SCHEMA_VERSION,
                "run_id": run.id,
                "started_at": format_iso8601(run.started_at),
                "completed_at": run.completed_at.map(format_iso8601),
                "note": run.note,
                "metadata": run.metadata,
                "workflow_hash": run.workflow_hash,
                "total_jobs": run.job_count,
                "succeeded": run.succeeded,
                "failed": run.failed,
                "skipped": run.skipped,
                "slowest_rules": slowest_json,
                // What the scheduler allocated × how long it was held (#74).
                // `null` when no job of the run reports it; the site's own
                // accounts stay the reference.
                "cpu_hours": usage.cpu_hours,
                "gpu_hours": usage.gpu_hours,
                "billing_hours": usage.billing_hours,
                "hours_unknown": usage.hours_unknown,
            });
            println!("{}", serde_json::to_string(&obj)?);
        }
    } else {
        let header = format!(
            "{:<16} {:>20} {:>10} {:>6} {:>6} {:>6}  NOTE",
            "RUN", "STARTED", "DURATION", "OK", "FAIL", "SKIP"
        );
        println!("{}", theme.header.apply_to(&header));
        println!("{}", theme.muted.apply_to("-".repeat(80)));
        for run in &runs {
            let started = format_timestamp(run.started_at);
            let duration = match run.completed_at {
                Some(end) => format_duration_secs(end.saturating_sub(run.started_at)),
                None => "running".to_string(),
            };
            let ok = run.succeeded.map_or("-".to_string(), |v| v.to_string());
            let fail = run.failed.map_or("-".to_string(), |v| v.to_string());
            let skip = run.skipped.map_or("-".to_string(), |v| v.to_string());
            let note = run.note.as_deref().unwrap_or("");

            let has_failures = run.failed.unwrap_or(0) > 0;
            println!(
                "{:<16} {:>20} {:>10} {:>6} {:>6} {:>6}  {}",
                theme.highlight.apply_to(&run.id),
                theme.muted.apply_to(&started),
                theme.muted.apply_to(&duration),
                theme.success.apply_to(&ok),
                if has_failures {
                    theme.error.apply_to(&fail)
                } else {
                    theme.muted.apply_to(&fail)
                },
                theme.muted.apply_to(&skip),
                note
            );

            if let Some(line) = used_line(&db.run_usage(&run.id)?) {
                println!("  {line}");
            }

            // Show slowest rules for completed runs (ox-mnbb).
            let slowest = db.slowest_rules_for_run(&run.id, 3).unwrap_or_default();
            if !slowest.is_empty() {
                let parts: Vec<String> = slowest
                    .iter()
                    .map(|s| {
                        format!(
                            "{} ({})",
                            theme.highlight.apply_to(&s.rule_name),
                            theme.muted.apply_to(format_duration_ms(s.total_ms))
                        )
                    })
                    .collect();
                println!("  slowest: {}", parts.join(", "));
            }
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Show run detail
// ---------------------------------------------------------------------------

fn show_run_detail(
    db: &ox_state::db::StateDb,
    run_id: &str,
    json: bool,
    theme: &ox_render::Theme,
) -> Result<()> {
    if !super::exact_run_exists(db, run_id)? {
        return if json {
            Err(super::selector_error("run_not_found", run_id, None))
        } else {
            anyhow::bail!("run '{run_id}' not found")
        };
    }
    let jobs = db.job_history_for_run(run_id)?;
    if jobs.is_empty() {
        if json {
            // Emit nothing
        } else {
            println!("No job history found for run '{run_id}'.");
        }
        return Ok(());
    }

    if json {
        for job in &jobs {
            let obj = serde_json::json!({
                "schema_version": SCHEMA_VERSION,
                "run_id": job.run_id,
                "job_id": job.job_id,
                "rule_name": job.rule_name,
                "wildcards": job.wildcards,
                "executor": job.executor,
                "hostname": job.hostname,
                "started_at": job.started_at.map(format_iso8601),
                "completed_at": job.completed_at.map(format_iso8601),
                "wall_time_ms": job.wall_time_ms,
                "peak_mem_mb": job.peak_mem_mb,
                "cpu_time_ms": job.cpu_time_ms,
                "node": job.node,
                "exit_code": job.exit_code,
                // Provenance of the cache decision (#12): what the job was
                // keyed on. `null` for a job the cache layer never keyed
                // (`--no-cache`, or mtime-only validation).
                "input_hashes": job.input_hashes,
                "output_hashes": job.output_hashes,
                "params_hash": job.params_hash,
                "env_hash": job.env_hash,
                "reproducibility_class": job.reproducibility_class,
                "artifact_provenance": job.artifact_provenance_json,
                // Allocated resources × the time the allocation was held
                // (#74). `null` when accounting did not report them.
                "cpu_hours": hours(job.alloc_cpus, job.alloc_ms),
                "gpu_hours": hours(job.alloc_gpus, job.alloc_ms),
                "billing_hours": hours(job.alloc_billing, job.alloc_ms),
                // How many times the scheduler executed the job, and so over
                // how many executions the hours above add up (#72). `null`
                // when accounting did not say.
                "executions": job.executions,
            });
            println!("{}", serde_json::to_string(&obj)?);
        }
    } else {
        println!(
            "{} {}",
            theme.header.apply_to("Run:"),
            theme.highlight.apply_to(run_id)
        );
        println!();
        let header = format!(
            "{:<24} {:<20} {:<10} {:>10} {:>8} {:>6}",
            "JOB", "RULE", "EXECUTOR", "WALL TIME", "MEM MiB", "EXIT"
        );
        println!("{}", theme.header.apply_to(&header));
        println!("{}", theme.muted.apply_to("-".repeat(84)));
        for job in &jobs {
            let wall = job.wall_time_ms.map_or("-".to_string(), format_duration_ms);
            let mem = job.peak_mem_mb.map_or("-".to_string(), |v| v.to_string());
            let exit_code = job.exit_code;
            let exit = exit_code.map_or("-".to_string(), |v| v.to_string());
            let exit_styled = match exit_code {
                Some(0) => theme.success.apply_to(&exit),
                Some(_) => theme.error.apply_to(&exit),
                None => theme.muted.apply_to(&exit),
            };
            println!(
                "{:<24} {:<20} {:<10} {:>10} {:>8} {:>6}",
                theme.highlight.apply_to(&job.job_id),
                theme.info.apply_to(&job.rule_name),
                job.executor.as_deref().unwrap_or("-"),
                theme.muted.apply_to(&wall),
                theme.muted.apply_to(&mem),
                exit_styled
            );
        }
        if let Some(line) = again_line(&jobs) {
            println!();
            println!("  {line}");
        }
        if let Some(line) = used_line(&db.run_usage(run_id)?) {
            println!();
            println!("  {line}");
        }
    }

    Ok(())
}

/// The jobs the scheduler ran more than once, whose times above are sums:
/// `ran more than once: train-s01 (3 executions)` (#72).
fn again_line(jobs: &[ox_state::db::JobHistoryEntry]) -> Option<String> {
    let again: Vec<String> = jobs
        .iter()
        .filter_map(|job| {
            let executions = job.executions.filter(|executions| *executions > 1)?;
            Some(format!("{} ({executions} executions)", job.job_id))
        })
        .collect();
    (!again.is_empty()).then(|| format!("ran more than once: {}", again.join(", ")))
}

// ---------------------------------------------------------------------------
// Allocated hours (#74)
// ---------------------------------------------------------------------------

/// Milliseconds in an hour: allocated resources are counted for as long as
/// the allocation was held.
const MS_PER_HOUR: f64 = 3_600_000.0;

/// Allocated `resources` held for `alloc_ms`, in hours. Absent when either is
/// unknown: a figure nobody measured is not a figure of zero.
fn hours(resources: Option<u64>, alloc_ms: Option<u64>) -> Option<f64> {
    Some(resources? as f64 * alloc_ms? as f64 / MS_PER_HOUR)
}

/// Two significant digits below one hour, one decimal below a hundred, whole
/// hours above: a minute on two threads is 0.033 h, and printing it as 0 would
/// say a small run used nothing.
fn format_hours(hours: f64) -> String {
    if hours >= 100.0 {
        format!("{hours:.0}")
    } else if hours >= 1.0 {
        format!("{hours:.1}")
    } else if hours > 0.0 {
        // The first significant digit sits at the first non-zero decimal.
        let decimals = ((-hours.log10().floor()) as usize + 1).min(9);
        format!("{hours:.decimals$}")
    } else {
        "0".to_string()
    }
}

/// What a run used, for a reader: `used: 12.4 GPU h, 298 CPU h (site count:
/// 12.4)`. Absent for a run that reports none of the three, which is every
/// run that did not go through a scheduler that accounts for allocations.
fn used_line(usage: &ox_state::db::RunUsage) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(gpu) = usage.gpu_hours.filter(|hours| *hours > 0.0) {
        parts.push(format!("{} GPU h", format_hours(gpu)));
    }
    if let Some(cpu) = usage.cpu_hours {
        parts.push(format!("{} CPU h", format_hours(cpu)));
    }
    if parts.is_empty() {
        return None;
    }
    let mut line = format!("used: {}", parts.join(", "));
    if let Some(billing) = usage.billing_hours {
        line.push_str(&format!(" (site count: {})", format_hours(billing)));
    }
    if usage.hours_unknown > 0 {
        line.push_str(&format!(", {} job(s) without figures", usage.hours_unknown));
    }
    Some(line)
}

// ---------------------------------------------------------------------------
// Formatting helpers
// ---------------------------------------------------------------------------

fn format_iso8601(ts: u64) -> String {
    let days = ts / 86400;
    let rem = ts % 86400;
    let h = rem / 3600;
    let m = (rem % 3600) / 60;
    let s = rem % 60;
    let (y, mo, d) = days_to_ymd(days);
    format!("{y:04}-{mo:02}-{d:02}T{h:02}:{m:02}:{s:02}Z")
}

fn format_timestamp(ts: u64) -> String {
    use std::time::{Duration, UNIX_EPOCH};
    let dt = UNIX_EPOCH + Duration::from_secs(ts);
    // Format as ISO-ish local time using libc/chrono-free approach:
    // Since we don't have chrono, use a compact UTC representation.
    let secs = ts;
    let days = secs / 86400;
    let rem = secs % 86400;
    let h = rem / 3600;
    let m = (rem % 3600) / 60;
    let s = rem % 60;

    // Days since 1970-01-01
    let (y, mo, d) = days_to_ymd(days);
    let _ = dt; // suppress unused warning
    format!("{y:04}-{mo:02}-{d:02} {h:02}:{m:02}:{s:02}")
}

fn days_to_ymd(mut days: u64) -> (u64, u64, u64) {
    // Civil days → (year, month, day). Adapted from Howard Hinnant's algorithm.
    days += 719_468;
    let era = days / 146_097;
    let doe = days % 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d)
}

fn format_duration_secs(secs: u64) -> String {
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m{}s", secs / 60, secs % 60)
    } else {
        format!("{}h{}m", secs / 3600, (secs % 3600) / 60)
    }
}

fn format_duration_ms(ms: u64) -> String {
    if ms < 1000 {
        format!("{ms}ms")
    } else {
        format_duration_secs(ms / 1000)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A run of a few minutes must not read as zero, and a run of hundreds of
    /// hours must not read as a measurement to the tenth.
    #[test]
    fn hours_are_printed_to_a_useful_precision() {
        for (hours, text) in [
            (0.0, "0"),
            (0.033_333, "0.033"),
            (0.003_3, "0.0033"),
            (0.5, "0.50"),
            (1.5, "1.5"),
            (12.44, "12.4"),
            (36.0, "36.0"),
            (298.4, "298"),
        ] {
            assert_eq!(format_hours(hours), text, "{hours}");
        }
    }

    /// One minute of two allocated threads, the example of the issue.
    #[test]
    fn a_minute_on_two_threads_is_a_thirtieth_of_an_hour() {
        let hours = hours(Some(2), Some(60_000)).unwrap();
        assert_eq!(format_hours(hours), "0.033");
    }

    /// A figure the source did not report is absent, never zero.
    #[test]
    fn an_unknown_resource_or_duration_has_no_hours() {
        assert_eq!(hours(None, Some(3_600_000)), None);
        assert_eq!(hours(Some(4), None), None);
        assert_eq!(hours(Some(0), Some(3_600_000)), Some(0.0));
    }
}
