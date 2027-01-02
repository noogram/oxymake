//! Implementation of `ox subscribe` — stream events from an active session.
//!
//! Event streaming is CLI-only — there is no MCP counterpart. It tails the
//! NDJSON event log written by `ox run` and streams matching events to stdout.
//!
//! `--where KEY=VALUE` selects by the tags of a job. Only `job_planned`
//! carries them, so the log is read from its start to learn which job has
//! which tags — even without `--replay`, where nothing of that first pass is
//! printed. Every event that carries the `job_id` of a matching job is then
//! kept. The others — those of the run, of a gate, `root_cause_detected` and
//! `executor_message` — are dropped while a filter is active.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, bail};

use super::common;

// ---------------------------------------------------------------------------
// Args
// ---------------------------------------------------------------------------

#[derive(clap::Args)]
pub struct SubscribeArgs {
    /// Session (run) ID to subscribe to. If omitted, subscribes to the most
    /// recent active session.
    #[arg(long)]
    pub session_id: Option<String>,

    /// Filter to specific event types (repeatable). If omitted, all events
    /// are streamed. Valid types: run_started, job_planned, job_started,
    /// job_completed, job_failed, job_skipped, job_cancelled, gate_reached,
    /// gate_approved, root_cause_detected, executor_message, job_output,
    /// run_completed.
    #[arg(long = "event-type", value_name = "TYPE")]
    pub event_types: Vec<String>,

    /// Filter events by the tags of the job they name (repeatable,
    /// KEY=VALUE format, AND logic). Events without a job_id, those of a gate
    /// included, are dropped.
    #[arg(long = "where", value_name = "KEY=VALUE", value_parser = common::parse_tag_filter)]
    pub filters: Vec<(String, String)>,

    /// Replay all events from session start before streaming live events.
    /// Without this flag, only new events are shown.
    #[arg(long)]
    pub replay: bool,
}

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

const EVENTS_DIR: &str = ".oxymake/events";
const POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Every event `ox run` emits. A type this list does not hold is refused
/// rather than silently matching nothing.
const VALID_EVENT_TYPES: &[&str] = &[
    "run_started",
    "job_planned",
    "job_started",
    "job_completed",
    "job_failed",
    "job_skipped",
    "job_cancelled",
    "gate_reached",
    "gate_approved",
    "root_cause_detected",
    "executor_message",
    "job_output",
    "run_completed",
];

/// The event that ends a run, and with it a subscription. A failed run ends
/// with this one too.
const TERMINAL_EVENT: &str = "run_completed";

// ---------------------------------------------------------------------------
// Command
// ---------------------------------------------------------------------------

pub fn cmd_subscribe(args: SubscribeArgs) -> Result<()> {
    // Validate event types early.
    for et in &args.event_types {
        if !VALID_EVENT_TYPES.contains(&et.as_str()) {
            bail!(
                "unknown event type '{}'; valid types: {}",
                et,
                VALID_EVENT_TYPES.join(", ")
            );
        }
    }

    let event_types: HashSet<&str> = args.event_types.iter().map(|s| s.as_str()).collect();

    let log_path = resolve_event_log(&args.session_id)?;

    let file = fs::File::open(&log_path)
        .with_context(|| format!("cannot open event log: {}", log_path.display()))?;
    let mut reader = BufReader::new(file);

    // First pass over what the log already holds. It builds the tag index a
    // filter needs — a job planned before this subscription is still
    // recognised — and prints those events only under `--replay`.
    let mut tags = TagIndex::default();
    let mut line = Vec::new();
    let mut ended = false;
    while next_line(&mut reader, &mut line)? {
        let text = String::from_utf8_lossy(&line);
        let event = text.trim();
        tags.learn(event);
        if args.replay && should_emit(event, &event_types, &args.filters, &tags) {
            print!("{text}");
        }
        // The run ends the subscription whether or not the filters keep its
        // last event, and whether or not it is replayed: waiting for the
        // events of a run that is over would be a wait with no end.
        if is_terminal(event) {
            ended = true;
            break;
        }
    }
    let mut warned = warn_untagged(&tags, &args.filters);
    if ended {
        if !args.replay {
            eprintln!(
                "this run has ended; `ox subscribe --replay` prints its events: {}",
                log_path.display()
            );
        }
        return Ok(());
    }
    // Without `--replay` the reader is already where the first pass stopped,
    // at the end of what the log held: seeking to the end again would skip a
    // line appended while that pass ran.

    // Tail the event log, printing matching lines.
    loop {
        if !next_line(&mut reader, &mut line)? {
            // Check for truncation (log rotation).
            if let Ok(metadata) = reader.get_ref().metadata()
                && let Ok(pos) = reader.stream_position()
                && metadata.len() < pos
            {
                reader.seek(SeekFrom::Start(0))?;
                tags = TagIndex::default();
                line.clear();
                continue;
            }
            thread::sleep(POLL_INTERVAL);
            continue;
        }

        let text = String::from_utf8_lossy(&line);
        let event = text.trim();
        tags.learn(event);
        warned = warned || warn_untagged(&tags, &args.filters);
        if should_emit(event, &event_types, &args.filters, &tags) {
            print!("{text}");
        }
        if is_terminal(event) {
            return Ok(());
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Read the next whole line into `line`; `false` when the log does not hold
/// one yet.
///
/// A long event may reach the file in several writes. Its beginning is then
/// kept in `line` and the next call completes it: read as an event of its own
/// it would be lost, and with a `job_planned` the tags of that job.
fn next_line(reader: &mut impl BufRead, line: &mut Vec<u8>) -> std::io::Result<bool> {
    if line.ends_with(b"\n") {
        line.clear();
    }
    reader.read_until(b'\n', line)?;
    Ok(line.ends_with(b"\n"))
}

/// Say that a filter cannot judge a log without tags: its empty output would
/// otherwise read as "no job matches". Returns whether it was said.
fn warn_untagged(tags: &TagIndex, filters: &[(String, String)]) -> bool {
    let warn = tags.untagged && !filters.is_empty();
    if warn {
        eprintln!(
            "warning: jobs of this run were planned by an earlier ox, which recorded no tags; \
             --where cannot judge them and drops their events"
        );
    }
    warn
}

/// The tags of each job the log has planned so far.
///
/// `job_planned` is the one event that carries them, and the scheduler emits
/// it for every job of the run before any of them settles, so a later event
/// naming that job can be judged by them.
#[derive(Default)]
struct TagIndex {
    by_job: HashMap<String, BTreeMap<String, String>>,
    /// A `job_planned` without `tags` was read: an earlier release wrote it.
    untagged: bool,
}

impl TagIndex {
    /// Record what a `job_planned` line says about its job. Any other line,
    /// and any line that is not an event, leaves the index as it was.
    fn learn(&mut self, json_line: &str) {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(json_line) else {
            return;
        };
        if value.get("event").and_then(|e| e.as_str()) != Some("job_planned") {
            return;
        }
        let Some(job_id) = value.get("job_id").and_then(|j| j.as_str()) else {
            return;
        };
        let Some(object) = value.get("tags").and_then(|t| t.as_object()) else {
            self.untagged = true;
            return;
        };
        let tags = object
            .iter()
            .filter_map(|(key, value)| Some((key.clone(), value.as_str()?.to_string())))
            .collect();
        self.by_job.insert(job_id.to_string(), tags);
    }

    /// Whether the job this event names carries every filter tag. An event
    /// that names no job — one about the run — never matches, and neither
    /// does one naming a job the log never planned.
    fn matches(&self, event: &serde_json::Value, filters: &[(String, String)]) -> bool {
        let Some(job_id) = event.get("job_id").and_then(|j| j.as_str()) else {
            return false;
        };
        let Some(tags) = self.by_job.get(job_id) else {
            return false;
        };
        filters
            .iter()
            .all(|(key, value)| tags.get(key).is_some_and(|held| held == value))
    }
}

/// Whether this line is the event that ends the run.
fn is_terminal(json_line: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(json_line)
        .ok()
        .and_then(|v| {
            v.get("event")
                .and_then(|e| e.as_str())
                .map(|e| e == TERMINAL_EVENT)
        })
        .unwrap_or(false)
}

/// Decide whether a JSON event line should be emitted given the active filters.
fn should_emit(
    json_line: &str,
    event_types: &HashSet<&str>,
    tag_filters: &[(String, String)],
    tags: &TagIndex,
) -> bool {
    let v: serde_json::Value = match serde_json::from_str(json_line) {
        Ok(v) => v,
        Err(_) => return false,
    };

    // Event type filter.
    if !event_types.is_empty() {
        if let Some(et) = v.get("event").and_then(|e| e.as_str()) {
            if !event_types.contains(et) {
                return false;
            }
        } else {
            return false;
        }
    }

    // Tag filter — on the tags of the job the event names.
    tag_filters.is_empty() || tags.matches(&v, tag_filters)
}

/// Find the event log file for the given session, or the most recent one.
fn resolve_event_log(session_id: &Option<String>) -> Result<PathBuf> {
    let events_dir = Path::new(EVENTS_DIR);
    if !events_dir.exists() {
        bail!(
            "No event logs found. Run 'ox run' first (events are written to {}).",
            EVENTS_DIR
        );
    }

    if let Some(sid) = session_id {
        let path = events_dir.join(format!("{sid}.ndjson"));
        if path.exists() {
            return Ok(path);
        }
        bail!(
            "No event log for session '{}'. Available logs:\n{}",
            sid,
            list_event_logs(events_dir)?
        );
    }

    // Find the most recent event log by modification time.
    let mut newest: Option<(PathBuf, std::time::SystemTime)> = None;
    for entry in fs::read_dir(events_dir).context("cannot read events directory")? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) == Some("ndjson")
            && let Ok(meta) = entry.metadata()
            && let Ok(modified) = meta.modified()
            && newest.as_ref().is_none_or(|(_, t)| modified > *t)
        {
            newest = Some((path, modified));
        }
    }

    match newest {
        Some((path, _)) => Ok(path),
        None => bail!("No event logs found in {}. Run 'ox run' first.", EVENTS_DIR),
    }
}

/// List available event log files for error messages.
fn list_event_logs(dir: &Path) -> Result<String> {
    let mut names = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.path().extension().and_then(|e| e.to_str()) == Some("ndjson")
            && let Some(stem) = entry.path().file_stem()
        {
            names.push(format!("  {}", stem.to_string_lossy()));
        }
    }
    names.sort();
    if names.is_empty() {
        Ok("  (none)".to_string())
    } else {
        Ok(names.join("\n"))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// A tag index holding one planned job.
    fn index(lines: &[&str]) -> TagIndex {
        let mut tags = TagIndex::default();
        for line in lines {
            tags.learn(line);
        }
        tags
    }

    /// A line that reaches the file in two writes is read once, whole.
    #[test]
    fn a_line_written_in_two_parts_is_read_whole() {
        let (head, tail) = PLANNED.split_at(40);
        let mut line = Vec::new();
        assert!(!next_line(&mut head.as_bytes(), &mut line).unwrap());
        let rest = format!("{tail}\nnext\n");
        let mut rest = rest.as_bytes();
        assert!(next_line(&mut rest, &mut line).unwrap());
        assert_eq!(String::from_utf8_lossy(&line), format!("{PLANNED}\n"));
        assert!(next_line(&mut rest, &mut line).unwrap());
        assert_eq!(line, b"next\n");
        assert!(!next_line(&mut rest, &mut line).unwrap());
    }

    const PLANNED: &str = r#"{"event":"job_planned","job_id":"align_S001","rule":"align","wildcards":{"sample":"S001"},"resources":{},"dependencies":[],"tags":{"sample":"S001","stage":"align"}}"#;
    const OTHER: &str = r#"{"event":"job_planned","job_id":"qc_S001","rule":"qc","wildcards":{},"resources":{},"dependencies":[],"tags":{"stage":"qc"}}"#;

    #[test]
    fn job_planned_is_a_valid_subscription_filter() {
        assert!(VALID_EVENT_TYPES.contains(&"job_planned"));
    }

    /// The events no executor emits are gone, so asking for one is an error
    /// rather than a subscription that can never match.
    #[test]
    fn the_events_nothing_emits_are_not_subscribable() {
        for gone in ["job_queued", "run_failed", "run_summary"] {
            assert!(!VALID_EVENT_TYPES.contains(&gone), "{gone}");
        }
    }

    #[test]
    fn should_emit_no_filters() {
        let line = r#"{"event":"run_started","total_jobs":10,"to_run":3,"cached":7}"#;
        assert!(should_emit(line, &HashSet::new(), &[], &index(&[])));
    }

    #[test]
    fn should_emit_event_type_match() {
        let line = r#"{"event":"job_started","job_id":"j1","executor":"local"}"#;
        let types: HashSet<&str> = ["job_started"].into_iter().collect();
        assert!(should_emit(line, &types, &[], &index(&[])));
    }

    #[test]
    fn should_emit_event_type_mismatch() {
        let line = r#"{"event":"job_started","job_id":"j1","executor":"local"}"#;
        let types: HashSet<&str> = ["job_completed"].into_iter().collect();
        assert!(!should_emit(line, &types, &[], &index(&[])));
    }

    /// The point of #111: an event that carries no tags of its own is kept
    /// when the job it names was planned with the tags asked for.
    #[test]
    fn a_later_event_is_judged_by_the_tags_of_its_planned_job() {
        let started = r#"{"event":"job_started","job_id":"align_S001","executor":"local"}"#;
        let filters = vec![("stage".to_string(), "align".to_string())];
        let tags = index(&[PLANNED, OTHER]);
        assert!(should_emit(started, &HashSet::new(), &filters, &tags));
        assert!(should_emit(PLANNED, &HashSet::new(), &filters, &tags));
        let other_started = r#"{"event":"job_started","job_id":"qc_S001","executor":"local"}"#;
        assert!(!should_emit(
            other_started,
            &HashSet::new(),
            &filters,
            &tags
        ));
    }

    /// A wildcard is an implicit tag, so it selects like any other.
    #[test]
    fn a_wildcard_is_a_key() {
        let filters = vec![("sample".to_string(), "S001".to_string())];
        assert!(should_emit(
            PLANNED,
            &HashSet::new(),
            &filters,
            &index(&[PLANNED])
        ));
    }

    #[test]
    fn every_filter_must_match() {
        let tags = index(&[PLANNED]);
        let both = vec![
            ("stage".to_string(), "align".to_string()),
            ("sample".to_string(), "S001".to_string()),
        ];
        assert!(should_emit(PLANNED, &HashSet::new(), &both, &tags));
        let one_wrong = vec![
            ("stage".to_string(), "align".to_string()),
            ("sample".to_string(), "S002".to_string()),
        ];
        assert!(!should_emit(PLANNED, &HashSet::new(), &one_wrong, &tags));
    }

    /// Events about the run name no job, so a filter drops them.
    #[test]
    fn should_emit_tag_filter_drops_run_events() {
        let line = r#"{"event":"run_started","total_jobs":10,"to_run":3,"cached":7}"#;
        let filters = vec![("sample".to_string(), "S001".to_string())];
        assert!(!should_emit(
            line,
            &HashSet::new(),
            &filters,
            &index(&[PLANNED])
        ));
    }

    /// A job the log never planned cannot be judged, so it is not kept.
    #[test]
    fn an_unplanned_job_does_not_match() {
        let line = r#"{"event":"job_started","job_id":"ghost","executor":"local"}"#;
        let filters = vec![("stage".to_string(), "align".to_string())];
        assert!(!should_emit(
            line,
            &HashSet::new(),
            &filters,
            &index(&[PLANNED])
        ));
    }

    #[test]
    fn should_emit_invalid_json() {
        assert!(!should_emit("not json", &HashSet::new(), &[], &index(&[])));
    }

    #[test]
    fn should_emit_combined_filters() {
        let types: HashSet<&str> = ["job_planned"].into_iter().collect();
        let filters = vec![("sample".to_string(), "S001".to_string())];
        assert!(should_emit(PLANNED, &types, &filters, &index(&[PLANNED])));
    }

    #[test]
    fn should_emit_combined_type_mismatch() {
        let types: HashSet<&str> = ["job_started"].into_iter().collect();
        let filters = vec![("sample".to_string(), "S001".to_string())];
        assert!(!should_emit(PLANNED, &types, &filters, &index(&[PLANNED])));
    }

    /// The run ends the subscription whatever the filters keep: the check is
    /// made on every line, not only on the ones that are printed.
    #[test]
    fn the_run_ends_the_subscription_even_under_a_filter() {
        let completed = r#"{"event":"run_completed","total":1,"succeeded":1,"failed":0,"skipped":0,"cancelled":0,"duration_ms":5}"#;
        assert!(is_terminal(completed));
        let filters = vec![("stage".to_string(), "align".to_string())];
        assert!(!should_emit(
            completed,
            &HashSet::new(),
            &filters,
            &index(&[PLANNED])
        ));
    }

    /// A filter parses before anything is opened, and an empty key is not a
    /// filter.
    #[test]
    fn a_malformed_filter_is_refused() {
        assert!(common::parse_tag_filter("stage").is_err());
        assert!(common::parse_tag_filter("=align").is_err());
        assert_eq!(
            common::parse_tag_filter("stage=align").unwrap(),
            ("stage".to_string(), "align".to_string())
        );
        // A value may hold an `=`; only the first one separates.
        assert_eq!(
            common::parse_tag_filter("expr=a=b").unwrap(),
            ("expr".to_string(), "a=b".to_string())
        );
    }
}
