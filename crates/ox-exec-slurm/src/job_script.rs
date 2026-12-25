//! Generates sbatch job scripts from OxyMake job definitions.

use std::path::Path;

use ox_core::environment::{self, Wrap};
use ox_core::model::{ConcreteJob, ExecutionBlock, Resume};

use crate::error::SlurmError;
use crate::executor::SlurmConfig;
use crate::job_array::{ArrayTaskParams, JobArraySpec};
use crate::job_options::{self, JobOptions};
use crate::job_trace;

/// Log file name of a job, standard output and error together. `job_id` is
/// the SLURM job ID, or `%j` in a directive.
pub(crate) fn log_name(job_id: impl std::fmt::Display) -> String {
    format!("slurm-{job_id}.log")
}

/// Generate a complete sbatch job script for the given job.
///
/// The script includes `#SBATCH` directives derived from the job's resources,
/// environment setup based on the `EnvSpec`, and the execution command. It
/// records the job's files and exit code in the job's directory,
/// `staging_dir/<job>` (see [`crate::job_trace`]).
///
/// `project_dir` is the directory where the Oxymakefile lives. The generated
/// script `cd`s to this directory so that relative output paths resolve to the
/// same locations as the local executor, which is required for cache correctness.
pub fn generate(
    job: &ConcreteJob,
    config: &SlurmConfig,
    staging_dir: &Path,
    excluded_nodes: &[String],
    project_dir: &Path,
) -> Result<String, SlurmError> {
    let mut script = String::with_capacity(2048);

    // Shebang
    script.push_str("#!/bin/bash\n");

    // --- SBATCH directives ---
    let job_name = format!("ox_{}_{}", job.rule, job.id);
    // Truncate to 255 bytes (SLURM limit)
    let job_name = truncate_to_char_boundary(&job_name, 255);
    write_directive(&mut script, "--job-name", job_name);

    // Without --error, SLURM writes standard error to the same file.
    let job_dir = staging_dir.join(job.id.as_str());
    let log_path = job_dir.join(log_name("%j")).display().to_string();
    write_directive(&mut script, "--output", &log_path);

    // One option list per job, configuration then rule (#70). The REST path
    // builds its request fields from the same list.
    for flag in options(job, config)?.as_flags() {
        script.push_str(&format!("#SBATCH {flag}\n"));
    }

    // Excluded nodes (failed in this run)
    if !excluded_nodes.is_empty() {
        write_directive(&mut script, "--exclude", &excluded_nodes.join(","));
    }

    script.push('\n');

    // --- Environment setup ---
    let wrapped = wrap(&resolve_command(job)?, job)?;
    script.push_str("# --- Environment setup ---\n");
    script.push_str("set -euo pipefail\n");
    script.push_str(&attempt(job, &job_dir));
    // The rule's variables first, as for a local run: they may name the
    // directory its environments are in (`CONDA_ENVS_DIRS`), or the one the
    // tool itself is in (`PATH`).
    write_declared_env(&mut script, &job.env);
    script.push_str(&wrapped.prelude);
    script.push('\n');

    // --- Working directory ---
    // Use the project directory as working dir so that relative output paths
    // resolve to the same locations as the local executor. This is essential
    // for the content-addressable cache: outputs must exist at the paths
    // recorded in the cache manifest for cache hits to work on re-runs.
    script.push_str("# --- Working directory ---\n");
    script.push_str(&format!("cd \"{}\"\n\n", project_dir.display()));

    // --- Create output directories ---
    // The local executor creates parent directories for outputs automatically
    // (see ox-exec-local create_dir_all). SLURM jobs run on compute nodes where
    // these directories may not exist yet, so we create them in the script.
    let output_dirs = collect_output_dirs(job);
    if !output_dirs.is_empty() {
        script.push_str("# --- Create output directories ---\n");
        for dir in &output_dirs {
            script.push_str(&format!("mkdir -p \"{dir}\"\n"));
        }
        script.push('\n');
    }

    script.push_str("# --- Record the inputs for ox ---\n");
    script.push_str(&job_trace::record_start(job, &job_dir));
    script.push('\n');

    script.push_str("# --- Execute command ---\n");
    script.push_str(&run_command(&wrapped.command, job.resume));
    script.push('\n');

    if job.resume.is_some() {
        script.push_str("# --- Resume after the time limit ---\n");
        script.push_str(&resume_or_end(job));
        script.push('\n');
    }

    script.push_str("# --- Record the outputs for ox ---\n");
    // A `date` or a `stat` killed here leaves a record nobody can read, and a
    // SIGTERM may come at any moment. The script is ending anyway: nothing is
    // left to interrupt.
    script.push_str("trap '' TERM\n");
    script.push_str(&job_trace::record_end(job));
    script.push_str("exit \"$ox_status\"\n");

    Ok(script)
}

/// The relay: it walks the processes of the command and gives the signal to
/// each program that has decided what to do with it. Kept as its own file so
/// that it is the form the trial of #72 measured, byte for byte.
const SIGNAL_RELAY: &str = include_str!("signal_relay.sh");

/// Run `command` in a subshell and keep its exit code in `$ox_status`: a trap,
/// an `exec` or an `exit` of the command must not end the script before it has
/// recorded the outputs.
///
/// The subshell runs in the background because bash delays its traps while a
/// foreground command runs, and a signal sent to the batch shell alone
/// (`--signal=B:USR1@60`) must reach the command at once.
///
/// What each signal does (#72):
///
/// - HUP, INT, QUIT, USR1 and USR2 reach the batch shell alone, so the relay
///   passes each to every program of the command that catches, blocks or
///   ignores it, wherever it stands: `bash train.sh`, `srun`, a launcher of
///   several processes, a pipeline. If no program has decided anything, the
///   signal stops the whole command.
/// - TERM, at the time limit and on `scancel`, reaches every process of the
///   job on some sites, and this shell alone on those that track processes by
///   cgroup (`SignalChildrenProcesses=no`, the default). There the relay
///   passes it on, to the same programs and to the shells above them, so that
///   a program can save its work before SLURM's SIGKILL. Either way the script
///   waits for the running program to end, and `trap 'exit 143' TERM` in the
///   command's own shell keeps the next commands of the rule from starting.
///
/// Nothing is recorded while a program the relay signalled is still alive: a
/// wrong guess may cost a status, never a checkpoint.
fn run_command(command: &str, resume: Option<Resume>) -> String {
    let mut script = String::with_capacity(SIGNAL_RELAY.len() + command.len() + 512);
    script.push_str(SIGNAL_RELAY);
    if let Some(resume) = resume {
        script.push_str(&ask_again(resume));
    }
    script.push_str("(\ntrap - INT QUIT\ntrap 'exit 143' TERM\n");
    script.push_str(command);
    script.push_str(TAIL);
    if resume.is_some() {
        // The same relay, and what a rule that resumes does with each.
        script.push_str(
            "trap 'ox_notice=1; ox_signal USR1' USR1\n\
             trap '((ox_terms++)) || { ox_terminate; ox_limit; }' TERM\n",
        );
    }
    script.push_str(WAIT);
    script
}

/// The traps of the command section, after the subshell holding the command.
const TAIL: &str = r#"
) <&0 &
ox_command=$!
for ox_signal in HUP INT QUIT USR1 USR2; do
    trap "ox_signal $ox_signal" "$ox_signal"
done
# One command reads the count and adds to it: a second SIGTERM can interrupt the
# handler of the first, and must find it taken.
trap '((ox_terms++)) || ox_terminate' TERM
"#;

/// Waiting for the command, and then for the programs the relay told.
const WAIT: &str = r#"while :; do
    ox_status=0
    wait "$ox_command" || ox_status=$?
    # A trapped signal interrupts wait while the command still runs.
    [ "$ox_status" -gt 128 ] && kill -0 "$ox_command" 2> /dev/null || break
done
# The command may have ended while the relay was still telling the programs of
# a signal: the interrupted `wait` then carries the signal's number and not the
# command's status, which would have a finished command resumed. 127 is the
# answer of a `wait` whose child has already been reaped, so the status the
# loop has is the right one.
if [ "$ox_status" -gt 128 ]; then
    ox_reaped=0
    wait "$ox_command" || ox_reaped=$?
    [ "$ox_reaped" -eq 127 ] || ox_status=$ox_reaped
fi
# A program that was told may outlive the shell that ran it. A SIGTERM kills this
# `sleep` too, and `set -e` would leave with nothing recorded and the program
# still writing.
while [ -n "${ox_told:-}" ] && kill -0 $ox_told 2> /dev/null; do sleep 0.5 || true; done
"#;

/// The number of this execution, exported for the command, and the refusal
/// of an execution past the cap.
///
/// SLURM counts the restarts of a job in `SLURM_RESTART_COUNT`, and it
/// requeues a job of its own accord after a node failure or a preemption, so
/// an execution beyond what the rule allows is possible and is not this
/// script's to run: it stops at its first line rather than spend the hours.
fn attempt(job: &ConcreteJob, job_dir: &Path) -> String {
    let Some(resume) = job.resume else {
        return String::new();
    };
    let attempts = resume.attempts;
    let dir = shell_quote(&job_dir.display().to_string());
    let record = job_trace::ATTEMPT;
    format!(
        r#"export OX_ATTEMPT=$((${{SLURM_RESTART_COUNT:-0}} + 1))
if [ "$OX_ATTEMPT" -gt {attempts} ]; then
    echo "ox: attempt $OX_ATTEMPT of {attempts}: this job has used every attempt its rule allows" >&2
    exit 1
fi
ox_attempt={dir}/{record}
printf '%s\n' "$OX_ATTEMPT" > "$ox_attempt.part" 2> /dev/null || true
mv -f "$ox_attempt.part" "$ox_attempt" 2> /dev/null || true
"#
    )
}

/// How a job whose rule declares `resume` asks SLURM for another execution,
/// and when: at once at the time limit, or once its command has ended after
/// the notice ([`resume_or_end`]).
fn ask_again(resume: Resume) -> String {
    let attempts = resume.attempts;
    format!(
        r#"ox_notice=
ox_asked=
ox_requeued=
ox_ask_again() {{
    local job=${{SLURM_JOB_ID:-}}
    [ -z "$ox_asked" ] || return 0
    ox_asked=1
    if [ "$OX_ATTEMPT" -ge {attempts} ]; then
        echo "ox: time limit reached, {attempts} attempts of {attempts} used" >&2
        return 0
    fi
    # One task of an array has SLURM_JOB_ID equal to SLURM_ARRAY_JOB_ID, and
    # requeueing that number requeues every task of the array.
    [ -z "${{SLURM_ARRAY_TASK_ID:-}}" ] || job="${{SLURM_ARRAY_JOB_ID:-$job}}_$SLURM_ARRAY_TASK_ID"
    echo "ox: time limit reached after attempt $OX_ATTEMPT of {attempts}, asking SLURM to run this job again"
    # A SIGTERM that reached `scontrol` would pass for a refusal: an ignored
    # signal stays ignored through `exec`.
    if (trap '' TERM; exec scontrol requeue "$job"); then
        ox_requeued=1
    else
        echo "ox: scontrol requeue $job failed: this job will not be resumed" >&2
    fi
}}
# Only a SIGTERM at the job's end time or later is the time limit. An earlier one
# is `scancel`, and SLURM would accept to requeue a job it has cancelled. Five
# seconds of tolerance for the clocks; with no end time to compare, do not ask.
#
# At the limit, ask at once: SLURM has already closed the job as TIMEOUT, whatever
# its program still does, and it kills this script `KillWait` later.
ox_limit() {{
    case "${{SLURM_JOB_END_TIME:-}}" in
        '' | *[!0-9]*) ;;
        *) [ "$ox_term" -lt $((SLURM_JOB_END_TIME - 5)) ] || ox_ask_again ;;
    esac
}}
"#
    )
}

/// What the script of a rule that resumes does once its command has ended.
///
/// Ended by itself after the notice, the work is unfinished when the exit
/// code is not zero or a declared output is missing, so a program that caught
/// the notice, wrote its checkpoint and exited 0 without its output is
/// resumed, not failed for the missing output. With no attempt left the job
/// fails, whatever the command's own exit code, and the log says so.
///
/// A requeued job records nothing: it has not ended, and its `started` and
/// its outputs are what the next execution resumes from.
fn resume_or_end(job: &ConcreteJob) -> String {
    // The very list `record_end` checks, so that the two never disagree
    // about which output is missing.
    let outputs = job_trace::quoted(&job_trace::outputs_of(job));
    let missing = if outputs.is_empty() {
        String::new()
    } else {
        format!(
            r#"    for ox_output in {outputs}; do
        # Reading the directory makes an NFS client look for the file again.
        [ -e "$ox_output" ] || ls "$(dirname -- "$ox_output")" > /dev/null 2>&1 || true
        [ -e "$ox_output" ] || ox_unfinished=1
    done
"#
        )
    };
    format!(
        r#"if [ -n "$ox_notice" ] && [ -z "$ox_term" ]; then
    ox_unfinished=
    [ "$ox_status" -eq 0 ] || ox_unfinished=1
{missing}    if [ -n "$ox_unfinished" ]; then
        ox_ask_again
        if [ -n "$ox_requeued" ]; then
            # SLURM stops this script a moment after the call, with a SIGTERM
            # that may have come already.
            trap 'exit 143' TERM
            [ -z "$ox_term" ] || exit 143
            sleep 300 &
            wait "$!" || true
            echo "ox: SLURM took the requeue but did not stop this script" >&2
            ox_requeued=
        fi
        # A job nothing will resume has ended, and it failed: a record is what
        # keeps `ox status` from waiting for an execution that never comes.
        [ "$ox_status" -ne 0 ] || ox_status=1
    fi
fi
[ -z "$ox_requeued" ] || exit 143
"#
    )
}

/// Truncate `s` to at most `max` bytes without splitting a UTF-8 character.
/// Rule names are user input and may be non-ASCII; a raw byte slice panics
/// when `max` falls inside a multi-byte character.
fn truncate_to_char_boundary(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Collect unique parent directories of a job's file outputs, excluding the
/// current directory (`.` or empty). Returns sorted, deduplicated paths.
fn collect_output_dirs(job: &ConcreteJob) -> Vec<String> {
    use std::collections::BTreeSet;
    let mut dirs = BTreeSet::new();
    for output in &job.outputs {
        if let ox_core::model::OutputRef::File(path) = &output.reference
            && let Some(parent) = path.parent()
        {
            let s = parent.to_string_lossy();
            if !s.is_empty() && s != "." {
                dirs.insert(s.into_owned());
            }
        }
    }
    dirs.into_iter().collect()
}

/// Write a single `#SBATCH` directive, with the value quoted so that
/// `sbatch` reads it back unchanged (see [`job_options::quote`]).
fn write_directive(script: &mut String, flag: &str, value: &str) {
    script.push_str(&format!("#SBATCH {flag}={}\n", job_options::quote(value)));
}

/// The SLURM options of `job`: the one list both submission paths use.
///
/// # Errors
///
/// Whatever [`job_options::compute`] refuses: a conflict between two
/// resources, a value it cannot read, or a `hint` `slurmrestd` cannot carry.
pub fn options(job: &ConcreteJob, config: &SlurmConfig) -> Result<JobOptions, SlurmError> {
    Ok(job_options::compute(&job.resources, job.timeout, job.resume, config)?.options)
}

/// Resolve the job's `ExecutionBlock` into a shell command string.
fn resolve_command(job: &ConcreteJob) -> Result<String, SlurmError> {
    match &job.execution {
        ExecutionBlock::Shell { command } => Ok(command.clone()),
        ExecutionBlock::Run { code, lang } => {
            Ok(format!("{lang} -c '{}'", code.replace('\'', "'\\''")))
        }
        ExecutionBlock::Script { path, lang } => {
            let interpreter = lang.as_deref().unwrap_or("sh");
            Ok(format!("{interpreter} {}", path.display()))
        }
        ExecutionBlock::Call { function, lang, .. } => {
            // Call mode is not directly supported on SLURM — it requires
            // same-process execution. Generate a Python wrapper instead.
            Ok(format!(
                "{lang} -c 'from {mod_path} import {func_name}; {func_name}()'",
                mod_path = function
                    .rsplit_once('.')
                    .map(|(m, _)| m)
                    .unwrap_or("__main__"),
                func_name = function
                    .rsplit_once('.')
                    .map(|(_, f)| f)
                    .unwrap_or(function),
            ))
        }
    }
}

/// Generate a job array sbatch script and the associated params file.
///
/// The params file is a JSON-lines file (one JSON object per line) mapping
/// `SLURM_ARRAY_TASK_ID` to the wildcard values and command for each task.
/// The script reads the appropriate line at runtime.
///
/// Returns `(script_content, params_content)`.
pub fn generate_array(
    spec: &JobArraySpec,
    config: &SlurmConfig,
    staging_dir: &Path,
    excluded_nodes: &[String],
    project_dir: &Path,
    max_concurrent: Option<usize>,
) -> Result<(String, String), SlurmError> {
    if spec.is_empty() {
        return Err(SlurmError::SubmitFailed("empty job array".into()));
    }

    // Use the first job as a template for shared properties (resources, env, etc.).
    let template = &spec.jobs[0];
    // A task of an array runs through `eval`, with neither the relay that
    // carries the notice to the program nor the tail that requeues the task,
    // and `scontrol requeue` of an array's own ID requeues every task of it.
    // Issue #75 is where the two meet.
    if template.resume.is_some() {
        return Err(SlurmError::SubmitFailed(format!(
            "rule '{}' declares `resume`, which a job array does not carry yet (#75); \
             set job_array.enabled = false for this run",
            spec.rule
        )));
    }

    let mut script = String::with_capacity(4096);

    // Shebang
    script.push_str("#!/bin/bash\n");

    // --- SBATCH directives ---
    let job_name = format!("ox_array_{}", spec.rule);
    let job_name = truncate_to_char_boundary(&job_name, 255);
    write_directive(&mut script, "--job-name", job_name);

    // Array directive
    let array_val = spec.array_flag(max_concurrent);
    write_directive(&mut script, "--array", &array_val);

    // Output/error use %A (array parent ID) and %a (task index)
    let out_path = staging_dir.join("slurm-%A_%a.out");
    let err_path = staging_dir.join("slurm-%A_%a.err");
    write_directive(&mut script, "--output", &out_path.display().to_string());
    write_directive(&mut script, "--error", &err_path.display().to_string());

    // The same option list as a single job, from the template (#70).
    for flag in options(template, config)?.as_flags() {
        script.push_str(&format!("#SBATCH {flag}\n"));
    }

    // Excluded nodes
    if !excluded_nodes.is_empty() {
        write_directive(&mut script, "--exclude", &excluded_nodes.join(","));
    }

    script.push('\n');

    // --- Environment setup ---
    // Every task of an array shares the template's environment; its prelude
    // runs once, in the shell that runs each task's command.
    script.push_str("# --- Environment setup ---\n");
    script.push_str("set -euo pipefail\n");
    script.push_str(&wrap("true", template)?.prelude);
    script.push('\n');

    // --- Working directory ---
    script.push_str("# --- Working directory ---\n");
    script.push_str(&format!("cd \"{}\"\n\n", project_dir.display()));

    // --- Array dispatch ---
    // The params file lives next to the script. Each line is a JSON object
    // keyed by `index`. We use `sed` to extract the line matching our task ID.
    script.push_str("# --- Array task dispatch ---\n");
    script.push_str("PARAMS_FILE=\"$(dirname \"$0\")/array_params.jsonl\"\n");
    script.push_str("TASK_LINE=$(sed -n \"$((SLURM_ARRAY_TASK_ID + 1))p\" \"$PARAMS_FILE\")\n");
    script.push_str("if [ -z \"$TASK_LINE\" ]; then\n");
    script
        .push_str("  echo \"ERROR: no params for SLURM_ARRAY_TASK_ID=$SLURM_ARRAY_TASK_ID\" >&2\n");
    script.push_str("  exit 1\n");
    script.push_str("fi\n\n");

    // Values are quoted by Python's shlex.quote before eval; emitting raw
    // JSON values here would permit command substitution in the job shell.
    script.push_str("# Export declared environment variables safely\n");
    script.push_str("eval \"$(printf '%s' \"$TASK_LINE\" | python3 -c 'import sys,json,shlex; d=json.load(sys.stdin); print(\"\\n\".join(\"export \"+k+\"=\"+shlex.quote(v) for k,v in d[\"env\"].items()))')\"\n\n");

    // Export wildcards as environment variables (OX_WC_<name>=<value>)
    script.push_str("# Export wildcard values as environment variables\n");
    script.push_str("export OX_JOB_ID=$(echo \"$TASK_LINE\" | ");
    // Use python for reliable JSON parsing (available on virtually all HPC systems)
    script.push_str("python3 -c 'import sys,json; print(json.load(sys.stdin)[\"job_id\"])')\n");

    // Extract and export each wildcard
    if let Some(first_job) = spec.jobs.first() {
        for wc_name in first_job.wildcards.keys() {
            script.push_str(&format!(
                "export OX_WC_{name}=$(echo \"$TASK_LINE\" | python3 -c 'import sys,json; print(json.load(sys.stdin)[\"wildcards\"][\"{name}\"])')\n",
                name = wc_name,
            ));
        }
    }
    script.push('\n');

    // --- Create output directories ---
    // Collect all unique output dirs across all tasks in the array.
    {
        use std::collections::BTreeSet;
        let mut all_dirs = BTreeSet::new();
        for job in &spec.jobs {
            for dir in collect_output_dirs(job) {
                all_dirs.insert(dir);
            }
        }
        if !all_dirs.is_empty() {
            script.push_str("# --- Create output directories ---\n");
            for dir in &all_dirs {
                script.push_str(&format!("mkdir -p \"{dir}\"\n"));
            }
            script.push('\n');
        }
    }

    // Extract and execute the command
    script.push_str("# --- Execute command ---\n");
    script.push_str("TASK_CMD=$(echo \"$TASK_LINE\" | python3 -c 'import sys,json; print(json.load(sys.stdin)[\"command\"])')\n");
    script.push_str("eval \"$TASK_CMD\"\n");

    // --- Generate params file (JSON lines) ---
    let mut params = String::with_capacity(1024);
    for (index, job) in spec.jobs.iter().enumerate() {
        let command = wrap(&resolve_command(job)?, job)?.command;
        let entry = ArrayTaskParams {
            index,
            job_id: job.id.as_str().to_string(),
            wildcards: job.wildcards.clone(),
            env: job.env.clone(),
            command,
        };
        let line = serde_json::to_string(&entry)
            .map_err(|e| SlurmError::ParseError(format!("failed to serialize params: {e}")))?;
        params.push_str(&line);
        params.push('\n');
    }

    Ok((script, params))
}

fn write_declared_env(script: &mut String, env: &std::collections::BTreeMap<String, String>) {
    if env.is_empty() {
        return;
    }
    script.push_str("# Declared environment variables\n");
    for (name, value) in env {
        script.push_str(&format!("export {name}={}\n", shell_quote(value)));
    }
}

pub(crate) fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

/// The command of `job` inside the environment its rule declares, and the
/// lines the job's own shell runs first.
///
/// The job runs on a compute node, which on many sites — Jean Zay among them
/// — has no route to the network: the wrapper is told to resolve nothing, and
/// what the environment needs is made ready before submission by the step of
/// `ox run` that prepares environments (#73).
///
/// # Errors
///
/// [`SlurmError::SubmitFailed`] for an environment no job script can enter.
/// `ox run` refuses the same environments before the first `sbatch`; this is
/// the backstop, so that no script can be written for one.
fn wrap(command: &str, job: &ConcreteJob) -> Result<environment::Wrapped, SlurmError> {
    let shell = job
        .shell_executable
        .as_deref()
        .unwrap_or(ox_core::model::DEFAULT_SHELL);
    environment::wrap(command, job.environment.as_ref(), &Wrap::offline(shell)).map_err(|refused| {
        SlurmError::SubmitFailed(format!("rule '{}' declares {refused}", job.rule))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job_trace::{JobTrace, TraceMismatch};
    use ox_core::model::*;
    use std::collections::{BTreeMap, HashMap};
    use std::path::PathBuf;
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    fn test_config() -> SlurmConfig {
        SlurmConfig {
            partition: Some("gpu".into()),
            account: Some("lab-01".into()),
            max_submit: Some(100),
            staging_dir: PathBuf::from("/scratch/staging"),
            poll_interval_min: Duration::from_secs(5),
            poll_interval_max: Duration::from_secs(60),
            extra_flags: vec![],
            omit_flags: vec![],
            qos: None,
            job_array: crate::job_array::JobArrayConfig::default(),
            api_url: None,
            token_cmd: None,
        }
    }

    fn test_job(id: &str, command: &str) -> ConcreteJob {
        ConcreteJob {
            resume: None,
            id: JobId::from(id),
            rule: RuleName::from("test_rule"),
            wildcards: BTreeMap::new(),
            tags: BTreeMap::new(),
            inputs: vec![],
            outputs: vec![],
            execution: ExecutionBlock::Shell {
                command: command.into(),
            },
            resources: BTreeMap::new(),
            env: Default::default(),
            environment: None,
            error_strategy: ErrorStrategy::Terminate,
            timeout: None,
            executor: Some("slurm".into()),
            priority: None,
            benchmark: None,
            params: BTreeMap::new(),
            param_files: Vec::new(),
            log: LogConfig::default(),
            shell_executable: None,
            clean_outputs: Default::default(),
            platform_scope: Default::default(),
            reproducibility: ReproducibilityClass::default(),
        }
    }

    fn test_project_dir() -> PathBuf {
        PathBuf::from("/home/user/my-project")
    }

    #[test]
    fn generates_basic_script() {
        let job = test_job("j-001", "echo hello");
        let config = test_config();
        let staging = PathBuf::from("/scratch/staging/run-001");

        let script = generate(&job, &config, &staging, &[], &test_project_dir()).unwrap();

        assert!(script.starts_with("#!/bin/bash\n"));
        assert!(script.contains("#SBATCH --job-name=ox_test_rule_j-001"));
        assert!(script.contains("#SBATCH --partition=gpu"));
        assert!(script.contains("#SBATCH --account=lab-01"));
        assert!(script.contains("echo hello"));
    }

    #[test]
    fn declared_environment_is_shell_quoted_and_not_executed() {
        let project = tempfile::tempdir().unwrap();
        let marker = project.path().join("pwned");
        let mut job = test_job("j-env", "test \"$PAYLOAD\" = 'p$(touch pwned)d'");
        job.env.insert("PAYLOAD".into(), "p$(touch pwned)d".into());
        let script = generate(&job, &test_config(), project.path(), &[], project.path()).unwrap();

        assert!(script.contains("export PAYLOAD='p$(touch pwned)d'"));
        let status = std::process::Command::new("/bin/bash")
            .arg("-c")
            .arg(&script)
            .status()
            .unwrap();
        assert!(status.success());
        assert!(
            !marker.exists(),
            "environment value executed command substitution"
        );
    }

    #[test]
    fn script_cds_to_project_dir_not_staging() {
        let job = test_job("j-010", "echo hello");
        let config = test_config();
        let staging = PathBuf::from("/scratch/staging/run-001");
        let project = PathBuf::from("/data/projects/my-pipeline");

        let script = generate(&job, &config, &staging, &[], &project).unwrap();

        // Must cd to project dir for cache correctness.
        assert!(
            script.contains("cd \"/data/projects/my-pipeline\""),
            "script should cd to project dir, got:\n{script}"
        );
        // Must NOT cd to staging dir (the old broken behavior).
        assert!(
            !script.contains("cd \"/scratch/staging/run-001/j-010\""),
            "script should not cd to staging dir"
        );
    }

    /// SIGTERM as a site that tracks processes by cgroup sends it: to the batch
    /// shell, and to no process of its command.
    const TERM_ALONE: &str = "TERM to the batch shell alone";

    /// The end of a `scontrol` stub that took a requeue before the time limit.
    const KILLS_THE_SCRIPT: &str = "kill -KILL \"$PPID\"";

    /// A job run by its generated script, without SLURM.
    struct ScriptRun {
        dir: tempfile::TempDir,
        job: ConcreteJob,
        trace: JobTrace,
        script: PathBuf,
    }

    impl ScriptRun {
        async fn prepare(command: &str, inputs: &[&str], outputs: &[&str]) -> Self {
            Self::prepare_with(command, inputs, outputs, None).await
        }

        /// The same, for a rule that declares `resume` (#72), with `attempts`
        /// executions and the shortest notice a one-minute limit allows.
        async fn prepare_resume(command: &str, outputs: &[&str], attempts: u32) -> Self {
            let resume = Resume {
                attempts,
                notice: Duration::from_secs(30),
            };
            Self::prepare_with(command, &[], outputs, Some(resume)).await
        }

        async fn prepare_with(
            command: &str,
            inputs: &[&str],
            outputs: &[&str],
            resume: Option<Resume>,
        ) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let absolute = |name: &&str| dir.path().join(name).display().to_string();
            let inputs: Vec<String> = inputs.iter().map(absolute).collect();
            let outputs: Vec<String> = outputs.iter().map(absolute).collect();
            let mut job = ox_core::job_graph::make_test_job(
                "work",
                &inputs.iter().map(String::as_str).collect::<Vec<_>>(),
                &outputs.iter().map(String::as_str).collect::<Vec<_>>(),
            );
            job.execution = ExecutionBlock::Shell {
                command: command.into(),
            };
            job.resume = resume;
            if resume.is_some() {
                job.resources
                    .insert("time".into(), ResourceValue::Str("0:05:00".into()));
            }
            let staging = dir.path().join("it's staging");
            let script = generate(&job, &test_config(), &staging, &[], dir.path()).unwrap();
            let trace = JobTrace::new(staging.join("work"));
            let script = trace.write_script(&script, Some("abc")).await.unwrap();
            Self {
                dir,
                job,
                trace,
                script,
            }
        }

        fn command(&self) -> std::process::Command {
            let mut command = std::process::Command::new("bash");
            command.arg(&self.script).current_dir(self.dir.path());
            command
        }

        fn run(&self) -> Option<i32> {
            self.command().status().unwrap().code()
        }

        fn path(&self, name: &str) -> PathBuf {
            self.dir.path().join(name)
        }

        /// A record the job writes in its own directory.
        fn record(&self, name: &str) -> PathBuf {
            self.dir.path().join("it's staging").join("work").join(name)
        }

        /// How SLURM's own `scontrol` behaves once it has taken a requeue: it
        /// says nothing, and the controller kills the batch script a moment
        /// later. `refuse` plays a controller that says no.
        fn scontrol_stub(&self, refuse: bool) {
            // SIGKILL, as the controller sends it: the script has no say.
            self.scontrol_that("", if refuse { "exit 1" } else { KILLS_THE_SCRIPT });
        }

        /// A `scontrol` that takes 200 ms to answer, as a busy controller
        /// does, and says so only once it has finished: a SIGTERM that
        /// reaches it leaves the log empty.
        fn slow_scontrol_stub(&self) {
            self.scontrol_that("sleep 0.2", KILLS_THE_SCRIPT);
        }

        /// A `scontrol` that runs `before`, notes how it was called in
        /// `scontrol.log`, then runs `after`.
        fn scontrol_that(&self, before: &str, after: &str) {
            let bin = self.path("bin");
            std::fs::create_dir_all(&bin).unwrap();
            let script = bin.join("scontrol");
            let calls = self.path("scontrol.log").display().to_string();
            std::fs::write(
                &script,
                format!("#!/bin/sh\n{before}\necho \"$*\" >> '{calls}'\n{after}\n"),
            )
            .unwrap();
            let mut mode = std::fs::metadata(&script).unwrap().permissions();
            std::os::unix::fs::PermissionsExt::set_mode(&mut mode, 0o755);
            std::fs::set_permissions(&script, mode).unwrap();
        }

        /// Run the script with `env` on top and the stub on its `PATH`, send
        /// it SIGUSR1 once the command is waiting for one, and answer with its
        /// exit code — `None` when a signal ended it, as SLURM ends a script
        /// it has requeued.
        fn run_with_notice(&self, env: &[(&str, &str)], notice: bool) -> Option<i32> {
            self.run_with_signals(env, if notice { &["USR1"] } else { &[] })
        }

        /// The same, sending each of `signals` in turn the way SLURM sends it:
        /// `--signal=B:` gives the notice to the batch shell alone, while
        /// SIGTERM, from the time limit or from `scancel`, reaches every
        /// process of the job, or the batch shell alone for [`TERM_ALONE`].
        fn run_with_signals(&self, env: &[(&str, &str)], signals: &[&str]) -> Option<i32> {
            // Long enough for the trap of each signal to have run before the
            // next one is sent.
            let spaced: Vec<(&str, u64)> = signals.iter().map(|signal| (*signal, 1500)).collect();
            self.run_spaced(env, &spaced)
        }

        /// The same, with the pause after each signal in milliseconds.
        fn run_spaced(&self, env: &[(&str, &str)], signals: &[(&str, u64)]) -> Option<i32> {
            let log = std::fs::File::create(self.path("job.log")).unwrap();
            let mut command = self.command();
            for (name, value) in env {
                command.env(name, value);
            }
            command
                .env(
                    "PATH",
                    format!(
                        "{}:{}",
                        self.path("bin").display(),
                        std::env::var("PATH").unwrap_or_default()
                    ),
                )
                .stderr(Stdio::from(log.try_clone().unwrap()))
                .stdout(Stdio::from(log));
            let mut child = command.spawn().unwrap();
            if !signals.is_empty() {
                // `ready` says the command has its trap in place: a notice
                // sent to a command that is still starting proves nothing.
                let deadline = Instant::now() + Duration::from_secs(30);
                while !self.path("ready").exists() {
                    assert!(Instant::now() < deadline, "the command never started");
                    std::thread::sleep(Duration::from_millis(20));
                }
                std::thread::sleep(Duration::from_millis(300));
                for (signal, pause) in signals {
                    let (signal, told) = match *signal {
                        "TERM" => ("TERM", process_tree(child.id())),
                        TERM_ALONE => ("TERM", vec![child.id()]),
                        signal => (signal, vec![child.id()]),
                    };
                    kill_processes(signal, &told);
                    std::thread::sleep(Duration::from_millis(*pause));
                }
            }
            child.wait().unwrap().code()
        }

        /// What the script wrote to its log.
        fn log(&self) -> String {
            std::fs::read_to_string(self.path("job.log")).unwrap_or_default()
        }
    }

    /// A command that waits for the notice, then runs `after`. It writes
    /// `ready` as soon as its trap is in place.
    fn waits_for_the_notice(after: &str) -> String {
        format!(
            "trap 'kill $ox_wait 2> /dev/null; {after}' USR1\n\
             touch ready\nsleep 30 &\nox_wait=$!\nwait\n"
        )
    }

    #[tokio::test]
    async fn a_command_that_handles_the_notice_and_finishes_is_not_requeued() {
        let run = ScriptRun::prepare_resume(
            &waits_for_the_notice("echo done > out.txt; exit 0"),
            &["out.txt"],
            3,
        )
        .await;
        run.scontrol_stub(false);

        assert_eq!(
            run.run_with_notice(&[("SLURM_JOB_ID", "4242")], true),
            Some(0),
            "{}",
            run.log()
        );
        assert!(
            !run.path("scontrol.log").exists(),
            "SLURM was asked to requeue a job that finished"
        );
        let end = run.trace.end().expect("the job recorded its end");
        assert_eq!(end.exit_code, 0);
        assert_eq!(
            std::fs::read_to_string(run.record("attempt")).unwrap(),
            "1\n"
        );
    }

    /// The operator's question of #73: for a job whose rule says `resume`, the
    /// missing output does not decide — `resume` does.
    #[tokio::test]
    async fn a_command_that_checkpoints_without_its_output_is_requeued() {
        let run = ScriptRun::prepare_resume(
            &waits_for_the_notice("echo state > ckpt; exit 0"),
            &["out.txt"],
            3,
        )
        .await;
        run.scontrol_stub(false);

        // SLURM kills the script once it has taken the requeue.
        assert_eq!(
            run.run_with_notice(&[("SLURM_JOB_ID", "4242")], true),
            None,
            "{}",
            run.log()
        );
        assert_eq!(
            std::fs::read_to_string(run.path("scontrol.log")).unwrap(),
            "requeue 4242\n"
        );
        assert_eq!(run.trace.end(), None, "a requeued job records no end");
        assert!(!run.log().contains("output not produced"), "{}", run.log());
        assert!(run.path("ckpt").exists(), "the checkpoint was kept");
    }

    /// The documented default: a command that decided nothing about SIGUSR1 is
    /// stopped by it, and starts again from its last checkpoint.
    #[tokio::test]
    async fn a_command_that_ignores_the_notice_is_stopped_and_requeued() {
        let run = ScriptRun::prepare_resume("touch ready; exec sleep 20", &["out.txt"], 3).await;
        run.scontrol_stub(false);

        assert_eq!(
            run.run_with_notice(&[("SLURM_JOB_ID", "7")], true),
            None,
            "{}",
            run.log()
        );
        assert_eq!(
            std::fs::read_to_string(run.path("scontrol.log")).unwrap(),
            "requeue 7\n"
        );
        assert_eq!(run.trace.end(), None);
    }

    #[tokio::test]
    async fn one_task_of_an_array_requeues_itself_and_not_the_array() {
        let run = ScriptRun::prepare_resume("touch ready; exec sleep 20", &["out.txt"], 3).await;
        run.scontrol_stub(false);

        run.run_with_notice(
            &[
                ("SLURM_JOB_ID", "99"),
                ("SLURM_ARRAY_JOB_ID", "99"),
                ("SLURM_ARRAY_TASK_ID", "3"),
            ],
            true,
        );
        assert_eq!(
            std::fs::read_to_string(run.path("scontrol.log")).unwrap(),
            "requeue 99_3\n"
        );
    }

    #[tokio::test]
    async fn the_last_attempt_fails_and_says_how_many_it_used() {
        let run = ScriptRun::prepare_resume(
            &waits_for_the_notice("echo state > ckpt; exit 0"),
            &["out.txt"],
            2,
        )
        .await;
        run.scontrol_stub(false);

        let status = run.run_with_notice(
            &[("SLURM_JOB_ID", "4242"), ("SLURM_RESTART_COUNT", "1")],
            true,
        );

        assert_eq!(status, Some(1), "it fails whatever the command returned");
        assert!(!run.path("scontrol.log").exists(), "nothing was requeued");
        assert!(
            run.log()
                .contains("ox: time limit reached, 2 attempts of 2 used"),
            "{}",
            run.log()
        );
        let end = run.trace.end().expect("the job recorded its end");
        assert_eq!(end.exit_code, 1);
        assert_eq!(
            std::fs::read_to_string(run.record("attempt")).unwrap(),
            "2\n"
        );
    }

    #[tokio::test]
    async fn a_refused_requeue_fails_the_job_and_records_it() {
        let run = ScriptRun::prepare_resume("touch ready; exec sleep 20", &["out.txt"], 3).await;
        run.scontrol_stub(true);

        let status = run.run_with_notice(&[("SLURM_JOB_ID", "4242")], true);

        assert!(status.is_some_and(|code| code != 0), "{status:?}");
        assert!(
            run.log().contains("scontrol requeue 4242 failed"),
            "{}",
            run.log()
        );
        assert!(
            !run.log().contains("attempts of 3 used"),
            "it still had attempts left: {}",
            run.log()
        );
        let end = run
            .trace
            .end()
            .expect("a job nothing will resume has ended");
        assert_ne!(end.exit_code, 0);
    }

    #[tokio::test]
    async fn an_execution_past_the_cap_stops_at_the_first_line() {
        let run = ScriptRun::prepare_resume("touch out.txt", &["out.txt"], 2).await;

        assert_eq!(
            run.run_with_notice(
                &[("SLURM_JOB_ID", "4242"), ("SLURM_RESTART_COUNT", "5")],
                false
            ),
            Some(1)
        );
        assert!(!run.trace.has_started(), "the job did not start");
        assert!(!run.path("out.txt").exists(), "the command did not run");
        assert!(run.log().contains("attempt 6 of 2"), "{}", run.log());
    }

    /// A command that keeps working after the notice, until something stops
    /// it. It writes `ready` once its trap is in place.
    fn keeps_working_after_the_notice() -> &'static str {
        // A short sleep, so that the trap of a signal waiting behind it runs
        // well before the next one arrives.
        "trap 'echo state > ckpt' USR1\ntouch ready\nwhile :; do sleep 0.2 || true; done\n"
    }

    /// `scancel` sends SIGTERM, and SLURM would accept a requeue of a job it
    /// has already cancelled: `ox cancel` must not be undone by the script.
    /// Only a SIGTERM at the job's end time or later is the time limit.
    #[tokio::test]
    async fn a_job_stopped_before_its_end_time_is_not_requeued() {
        for term in ["TERM", TERM_ALONE] {
            let run =
                ScriptRun::prepare_resume(keeps_working_after_the_notice(), &["out.txt"], 3).await;
            run.scontrol_stub(false);
            let end_time = (now() + 3600).to_string();

            let status = run.run_with_signals(
                &[("SLURM_JOB_ID", "4242"), ("SLURM_JOB_END_TIME", &end_time)],
                &["USR1", term],
            );

            assert_eq!(status, Some(143), "{term}: {}", run.log());
            assert!(
                !run.path("scontrol.log").exists(),
                "{term}: a cancelled job asked to run again: {}",
                run.log()
            );
            assert!(run.path("ckpt").exists(), "{term}: the program was told");
            let end = run.trace.end().expect("a stopped job records its end");
            assert_eq!(end.exit_code, 143, "{term}");
        }
    }

    /// The same signals at the time limit: the program saved what it had and
    /// was stopped, so the job is resumed.
    #[tokio::test]
    async fn a_job_stopped_at_its_end_time_is_requeued() {
        for term in ["TERM", TERM_ALONE] {
            let run =
                ScriptRun::prepare_resume(keeps_working_after_the_notice(), &["out.txt"], 3).await;
            run.scontrol_stub(false);
            let end_time = (now() - 10).to_string();

            run.run_with_signals(
                &[("SLURM_JOB_ID", "4242"), ("SLURM_JOB_END_TIME", &end_time)],
                &["USR1", term],
            );

            assert_eq!(
                std::fs::read_to_string(run.path("scontrol.log")).unwrap_or_default(),
                "requeue 4242\n",
                "{term}: {}",
                run.log()
            );
            assert_eq!(run.trace.end(), None, "a requeued job records no end");
        }
    }

    /// At the time limit SLURM has closed the job whatever its program does,
    /// and kills it `KillWait` seconds later. A program still saving its work
    /// at that moment, or one that does not listen, must not cost the job its
    /// next execution: the script asks first, then waits for the program. The
    /// job had no notice here, which changes nothing.
    #[tokio::test]
    async fn the_requeue_at_the_limit_does_not_wait_for_the_program() {
        for term in ["TERM", TERM_ALONE] {
            // It ends only once it has seen the request.
            let run = ScriptRun::prepare_resume(
                "trap 'for i in $(seq 100); do\n\
                 [ ! -e scontrol.log ] || { echo asked > ckpt; exit 0; }\n\
                 sleep 0.1 || true\ndone\nexit 1' TERM\n\
                 touch ready\nwhile :; do sleep 0.2 || true; done\n",
                &["out.txt"],
                3,
            )
            .await;
            run.scontrol_that("", "exit 0");
            let end_time = (now() - 10).to_string();

            let status = run.run_with_signals(
                &[("SLURM_JOB_ID", "4242"), ("SLURM_JOB_END_TIME", &end_time)],
                &[term],
            );

            assert_eq!(status, Some(143), "{term}: {}", run.log());
            assert_eq!(
                std::fs::read_to_string(run.path("ckpt")).unwrap_or_default(),
                "asked\n",
                "{term}: the request waited for the program, or the program was not awaited: {}",
                run.log()
            );
            assert_eq!(
                std::fs::read_to_string(run.path("scontrol.log")).unwrap(),
                "requeue 4242\n",
                "{term}"
            );
            assert_eq!(run.trace.end(), None, "a requeued job records no end");
        }
    }

    /// The last execution a rule allows ends at the time limit as any other
    /// job does, and its log says why nothing follows.
    #[tokio::test]
    async fn the_last_attempt_stopped_at_the_limit_is_recorded() {
        for term in ["TERM", TERM_ALONE] {
            let run =
                ScriptRun::prepare_resume(keeps_working_after_the_notice(), &["out.txt"], 2).await;
            run.scontrol_stub(false);
            let end_time = (now() - 10).to_string();

            let status = run.run_with_signals(
                &[
                    ("SLURM_JOB_ID", "4242"),
                    ("SLURM_RESTART_COUNT", "1"),
                    ("SLURM_JOB_END_TIME", &end_time),
                ],
                &["USR1", term],
            );

            assert_eq!(status, Some(143), "{term}: {}", run.log());
            assert!(!run.path("scontrol.log").exists(), "{term}: requeued");
            assert!(
                run.log()
                    .contains("ox: time limit reached, 2 attempts of 2 used"),
                "{term}: {}",
                run.log()
            );
            let end = run.trace.end().expect("the job recorded its end");
            assert_eq!(end.exit_code, 143, "{term}");
        }
    }

    /// SIGTERM may come twice, from SLURM and from whoever signals the job by
    /// hand. The second one reaches whatever the script started after the
    /// first, and a `scontrol requeue` killed there is reported as a requeue
    /// the controller refused — the job would not be resumed at all.
    #[tokio::test]
    async fn the_requeue_survives_the_second_sigterm() {
        for term in ["TERM", TERM_ALONE] {
            let run =
                ScriptRun::prepare_resume(keeps_working_after_the_notice(), &["out.txt"], 3).await;
            run.slow_scontrol_stub();
            let end_time = (now() - 10).to_string();

            run.run_spaced(
                &[("SLURM_JOB_ID", "4242"), ("SLURM_JOB_END_TIME", &end_time)],
                &[("USR1", 1500), (term, 20), (term, 1500)],
            );

            assert_eq!(
                std::fs::read_to_string(run.path("scontrol.log")).unwrap_or_default(),
                "requeue 4242\n",
                "{term}: the requeue did not run to its end: {}",
                run.log()
            );
            assert!(
                !run.log().contains("failed: this job will not be resumed"),
                "{term}: {}",
                run.log()
            );
            assert_eq!(run.trace.end(), None, "a requeued job records no end");
        }
    }

    /// Seconds since the epoch, as `SLURM_JOB_END_TIME` carries them.
    fn now() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
    }

    /// A second SIGTERM interrupts the wait for a program that was told, and
    /// `set -e` would leave with nothing recorded while the program is still
    /// writing.
    #[cfg_attr(
        not(target_os = "linux"),
        ignore = "the relay walks /proc, so only there does a program outlive the shell"
    )]
    #[tokio::test]
    async fn a_second_sigterm_does_not_cut_the_wait_for_a_told_program() {
        let run = ScriptRun::prepare("bash slow.sh", &[], &["checkpoint"]).await;
        std::fs::write(
            run.path("slow.sh"),
            "trap 'sleep 3; echo saved > checkpoint' USR1\ntrap 'echo over >> done' EXIT\n\
             touch ready\npython3 -c 'import time; time.sleep(60)'\n",
        )
        .unwrap();
        let mut child = run.command().spawn().unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        while !run.path("ready").exists() {
            assert!(Instant::now() < deadline, "the command never started");
            std::thread::sleep(Duration::from_millis(20));
        }
        std::thread::sleep(Duration::from_millis(200));
        kill_processes("USR1", &[child.id()]);
        std::thread::sleep(Duration::from_millis(200));
        for _ in 0..2 {
            kill_processes("TERM", &process_tree(child.id()));
            std::thread::sleep(Duration::from_millis(200));
        }
        child.wait().unwrap();

        assert_eq!(
            std::fs::read_to_string(run.path("checkpoint")).unwrap(),
            "saved\n"
        );
        assert_eq!(
            run.trace.outputs(),
            [run.path("checkpoint").display().to_string()],
            "the record was written before the checkpoint"
        );
    }

    /// Point 3 of the brief: between two executions the job keeps the record
    /// of its first start, its outputs and its checkpoints. Nothing is deleted.
    #[tokio::test]
    async fn a_second_execution_keeps_what_the_first_one_left() {
        let run = ScriptRun::prepare_resume("touch out.txt", &["out.txt"], 3).await;

        assert_eq!(
            run.run_with_notice(&[("SLURM_JOB_ID", "4242")], false),
            Some(0),
            "{}",
            run.log()
        );
        let started = std::fs::read(run.record("started")).unwrap();
        std::fs::write(run.path("ckpt"), "state").unwrap();

        assert_eq!(
            run.run_with_notice(
                &[("SLURM_JOB_ID", "4242"), ("SLURM_RESTART_COUNT", "1")],
                false
            ),
            Some(0),
            "{}",
            run.log()
        );
        assert_eq!(
            std::fs::read(run.record("started")).unwrap(),
            started,
            "the second execution rewrote the first one's record"
        );
        assert_eq!(
            std::fs::read_to_string(run.record("attempt")).unwrap(),
            "2\n"
        );
        assert!(run.path("ckpt").exists(), "the checkpoint was deleted");
        assert!(run.path("out.txt").exists());
    }

    /// Without `resume` the same command ends as failed, which is right:
    /// nothing is going to produce the file.
    #[tokio::test]
    async fn without_resume_a_missing_output_fails_the_job() {
        let run = ScriptRun::prepare("echo state > ckpt", &[], &["out.txt"]).await;

        assert_eq!(run.run(), Some(1));
        assert_eq!(run.trace.end().unwrap().exit_code, 1);
    }

    #[tokio::test]
    async fn a_job_records_the_files_it_read_and_wrote() {
        let run = ScriptRun::prepare("cat 'in a.txt' > out.txt", &["in a.txt"], &["out.txt"]).await;
        std::fs::write(run.path("in a.txt"), "data").unwrap();
        assert!(!run.trace.has_started());
        assert_eq!(run.trace.end(), None);
        assert_eq!(
            run.trace.check_outputs(&run.job),
            Err(TraceMismatch::Unrecorded("outputs"))
        );

        assert_eq!(run.run(), Some(0));
        let end = run.trace.end().expect("the job recorded its end");
        assert_eq!(end.exit_code, 0);
        assert!(end.started_at.unwrap() <= end.ended_at);
        assert_eq!(run.trace.definition().as_deref(), Some("abc"));
        assert_eq!(
            run.trace.outputs(),
            [run.path("out.txt").display().to_string()]
        );
        assert_eq!(run.trace.check_inputs(&run.job), Ok(()));
        assert_eq!(run.trace.check_outputs(&run.job), Ok(()));

        std::fs::write(run.path("in a.txt"), "other data").unwrap();
        assert_eq!(
            run.trace.check_inputs(&run.job),
            Err(TraceMismatch::InputChanged(run.path("in a.txt")))
        );
        std::fs::remove_file(run.path("out.txt")).unwrap();
        assert_eq!(
            run.trace.check_outputs(&run.job),
            Err(TraceMismatch::OutputChanged(run.path("out.txt")))
        );
    }

    /// An output the command did not write fails the job, as it does in a
    /// local run, and must not pass for recorded.
    #[tokio::test]
    async fn a_missing_output_fails_the_job() {
        let run = ScriptRun::prepare("echo done > one", &[], &["one", "two"]).await;
        let output = run.command().output().unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(
            String::from_utf8_lossy(&output.stderr),
            format!("ox: output not produced: {}\n", run.path("two").display())
        );
        assert_eq!(run.trace.end().unwrap().exit_code, 1);
        std::fs::write(run.path("two"), "written by someone else").unwrap();
        assert_eq!(
            run.trace.check_outputs(&run.job),
            Err(TraceMismatch::OutputChanged(run.path("two")))
        );
    }

    #[tokio::test]
    async fn the_exit_code_is_recorded_however_the_command_ends() {
        for (command, expected) in [
            ("exit 7", 7),
            ("false\ntouch never", 1),
            ("exec sh -c 'exit 3'", 3),
            ("trap 'exit 5' EXIT", 5),
            ("sh -c 'kill -TERM $PPID'\nsleep 5", 143),
            ("false | true", 1),
        ] {
            let run = ScriptRun::prepare(command, &[], &[]).await;
            assert_eq!(run.run(), Some(expected), "{command}");
            let end = run.trace.end().expect("the job recorded its end");
            assert_eq!(end.exit_code, expected, "{command}");
            assert!(!run.path("never").exists());
        }
    }

    /// SLURM's `--signal=B:USR1@60` signals the batch shell alone.
    #[tokio::test]
    async fn a_signal_to_the_batch_shell_reaches_the_command() {
        let run = ScriptRun::prepare(
            "trap 'echo saved > checkpoint; exit 0' USR1\ntouch ready\nwhile :; do sleep 0.1; done",
            &[],
            &["checkpoint"],
        )
        .await;
        let mut child = run.command().spawn().unwrap();
        while !run.path("ready").exists() {
            std::thread::sleep(Duration::from_millis(20));
        }
        std::process::Command::new("kill")
            .args(["-USR1", &child.id().to_string()])
            .status()
            .unwrap();
        assert!(child.wait().unwrap().success());
        assert_eq!(run.trace.end().unwrap().exit_code, 0);
        assert_eq!(run.trace.check_outputs(&run.job), Ok(()));
    }

    /// The second start of a requeued job resumes what the first computed
    /// from the inputs of that time.
    #[tokio::test]
    async fn a_requeued_job_keeps_its_first_inputs() {
        let run = ScriptRun::prepare("cat in > out", &["in"], &["out"]).await;
        std::fs::write(run.path("in"), "first").unwrap();
        assert_eq!(run.run(), Some(0));
        std::fs::write(run.path("in"), "second start").unwrap();
        assert_eq!(run.run(), Some(0));
        assert_eq!(
            run.trace.check_inputs(&run.job),
            Err(TraceMismatch::InputChanged(run.path("in")))
        );
        assert_eq!(run.trace.check_outputs(&run.job), Ok(()));
    }

    #[test]
    fn standard_error_goes_to_the_same_log() {
        let job = test_job("j-010", "echo hello");
        let staging = PathBuf::from("/scratch/my runs/run-001");
        let script = generate(&job, &test_config(), &staging, &[], &test_project_dir()).unwrap();
        assert!(
            script.contains("#SBATCH --output=\"/scratch/my runs/run-001/j-010/slurm-%j.log\"\n"),
            "{script}"
        );
        assert!(!script.contains("--error"), "{script}");
    }

    #[test]
    fn excluded_nodes_in_script() {
        let job = test_job("j-002", "hostname");
        let config = test_config();
        let staging = PathBuf::from("/scratch/staging/run-001");

        let script = generate(
            &job,
            &config,
            &staging,
            &["c3".into(), "c7".into()],
            &test_project_dir(),
        )
        .unwrap();
        assert!(script.contains("#SBATCH --exclude=c3,c7"));
    }

    #[test]
    fn script_creates_output_dirs() {
        let mut job = test_job("j-005", "echo hello > data/alpha.txt");
        job.outputs = vec![
            ResolvedOutput {
                reference: OutputRef::File(PathBuf::from("data/alpha.txt")),
                name: None,
                format: None,
                lifecycle: OutputLifecycle::default(),
                materialize: MaterializePolicy::default(),
            },
            ResolvedOutput {
                reference: OutputRef::File(PathBuf::from("results/sub/out.csv")),
                name: None,
                format: None,
                lifecycle: OutputLifecycle::default(),
                materialize: MaterializePolicy::default(),
            },
        ];
        let config = test_config();
        let staging = PathBuf::from("/scratch/staging/run-001");

        let script = generate(&job, &config, &staging, &[], &test_project_dir()).unwrap();

        assert!(
            script.contains("mkdir -p \"data\""),
            "script should create data dir, got:\n{script}"
        );
        assert!(
            script.contains("mkdir -p \"results/sub\""),
            "script should create results/sub dir, got:\n{script}"
        );
    }

    #[test]
    fn script_no_mkdir_for_root_outputs() {
        let mut job = test_job("j-006", "echo hello > out.txt");
        job.outputs = vec![ResolvedOutput {
            reference: OutputRef::File(PathBuf::from("out.txt")),
            name: None,
            format: None,
            lifecycle: OutputLifecycle::default(),
            materialize: MaterializePolicy::default(),
        }];
        let config = test_config();
        let staging = PathBuf::from("/scratch/staging/run-001");

        let script = generate(&job, &config, &staging, &[], &test_project_dir()).unwrap();

        assert!(
            !script.contains("mkdir -p"),
            "script should not mkdir for root-level outputs, got:\n{script}"
        );
    }

    /// The script of every environment a compute node can enter holds the
    /// wrapped command, and no step that resolves or downloads anything (#73).
    #[test]
    fn each_environment_wraps_the_command_without_installing() {
        let mut job = test_job("j-100", "python train.py");
        for (environment, expected) in [
            (
                EnvSpec::Uv {
                    project: Some("pyproject.toml".into()),
                    requirements: None,
                },
                "uv run --no-sync --offline -- '/bin/bash' -c 'set -euo pipefail\ntrap \"exit 143\" TERM\npython train.py'",
            ),
            (
                EnvSpec::Uv {
                    project: None,
                    requirements: Some("requirements.txt".into()),
                },
                "uv run --no-sync --offline --with-requirements 'requirements.txt' -- '/bin/bash' -c 'set -euo pipefail\ntrap \"exit 143\" TERM\npython train.py'",
            ),
            (
                EnvSpec::Apptainer {
                    image: "image.sif".into(),
                },
                "apptainer exec --bind \"$PWD\" 'image.sif' '/bin/bash' -c 'set -euo pipefail\ntrap \"exit 143\" TERM\npython train.py'",
            ),
            (
                EnvSpec::Nix {
                    expr: ".#default".into(),
                },
                "nix develop --offline '.#default' -c '/bin/bash' -c 'set -euo pipefail\ntrap \"exit 143\" TERM\npython train.py'",
            ),
        ] {
            job.environment = Some(environment.clone());
            let script = generate(
                &job,
                &test_config(),
                &PathBuf::from("/scratch/staging"),
                &[],
                &test_project_dir(),
            )
            .unwrap();
            assert!(script.contains(expected), "{environment:?}: {script}");
            for installs in [
                "uv pip install",
                "uv sync",
                "uv run --with-requirements",
                "conda env create",
                "conda env update",
                "module load",
            ] {
                assert!(!script.contains(installs), "{installs}: {script}");
            }
        }
    }

    /// conda is entered in the command's own shell: no `conda run` stands
    /// between SLURM's signals and the program. `conda activate` sources the
    /// activation scripts of the packages, some of which read variables that
    /// are not set, so `set -u` is off around it (#73).
    #[test]
    fn conda_is_activated_in_the_command_shell() {
        let mut job = test_job("j-101", "python train.py");
        job.environment = Some(EnvSpec::Conda { env: "ml".into() });
        let script = generate(
            &job,
            &test_config(),
            &PathBuf::from("/scratch/staging"),
            &[],
            &test_project_dir(),
        )
        .unwrap();
        assert!(
            script.contains(
                "set +u\neval \"$(conda shell.bash hook)\"\nconda activate 'ml'\nset -u\n"
            ),
            "{script}"
        );
        assert!(!script.contains("conda run"), "{script}");
        // The site's own `conda` is loaded before `ox run`, not here.
        assert!(!script.contains("module load"), "{script}");
        assert!(script.contains("\npython train.py\n"), "{script}");
    }

    /// A conda YAML file names the environment the preparation made from it;
    /// activating the file name itself fails (#73).
    #[test]
    fn a_conda_file_activates_the_environment_it_describes() {
        let mut job = test_job("j-102", "python train.py");
        job.environment = Some(EnvSpec::Conda {
            env: "configs/ml-env.yaml".into(),
        });
        let script = generate(
            &job,
            &test_config(),
            &PathBuf::from("/scratch/staging"),
            &[],
            &test_project_dir(),
        )
        .unwrap();
        assert!(script.contains("conda activate 'ml-env'"), "{script}");
        assert!(
            !script.contains("conda activate 'configs/ml-env.yaml'"),
            "{script}"
        );
    }

    /// An environment no job script can enter has no script at all: the run
    /// stops before `sbatch` rather than produce outputs under a cache key
    /// that names an environment the job never entered (#73).
    #[test]
    fn a_refused_environment_has_no_script() {
        let mut job = test_job("j-103", "python train.py");
        for (environment, named) in [
            (
                EnvSpec::Docker {
                    image: "python:3.12".into(),
                },
                "apptainer",
            ),
            (
                EnvSpec::Apptainer {
                    image: "docker://python:3.12".into(),
                },
                "docker://python:3.12",
            ),
        ] {
            job.environment = Some(environment.clone());
            let error = generate(
                &job,
                &test_config(),
                &PathBuf::from("/scratch/staging"),
                &[],
                &test_project_dir(),
            )
            .unwrap_err()
            .to_string();
            assert!(error.contains(named), "{environment:?}: {error}");
            assert!(error.contains("test_rule"), "{environment:?}: {error}");
        }
    }

    /// Wrapping must not change what the command means: quotes, a newline, a
    /// `$VARIABLE` and a line that fails give the same output and the same
    /// exit code with and without a wrapper around the command (#73).
    #[test]
    fn a_wrapped_command_gives_the_same_result() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        // A `uv` that runs what follows `--`, as `uv run` does.
        let uv = dir.path().join("uv");
        std::fs::write(
            &uv,
            "#!/bin/bash\nwhile [ $# -gt 0 ] && [ \"$1\" != -- ]; do shift; done\nshift || true\nexec \"$@\"\n",
        )
        .unwrap();
        std::fs::set_permissions(&uv, std::fs::Permissions::from_mode(0o755)).unwrap();

        let command =
            "printf '%s\\n' \"a'b\" \"$OX_PROBE\"\nfalse || printf 'after\\n'\nprintf 'end\\n'";
        let mut job = test_job("j-104", command);
        job.env.insert("OX_PROBE".into(), "a b$c".into());
        let run = |job: &ConcreteJob| {
            let script = generate(
                job,
                &test_config(),
                &PathBuf::from("/scratch/staging"),
                &[],
                dir.path(),
            )
            .unwrap();
            // The record steps need a job directory on a compute node, so run
            // the command section on its own, with the options the script sets.
            let body = script
                .split_once("# --- Execute command ---\n")
                .expect("the script runs a command")
                .1
                .split_once("# --- Record the outputs for ox ---")
                .expect("the script records its outputs")
                .0
                .to_string();
            let path = std::env::var("PATH").unwrap_or_default();
            let output = std::process::Command::new("/bin/bash")
                .arg("-c")
                .arg(format!("set -euo pipefail\n{body}exit \"$ox_status\"\n"))
                .env("PATH", format!("{}:{path}", dir.path().display()))
                .env("OX_PROBE", "a b$c")
                .output()
                .unwrap();
            (
                String::from_utf8_lossy(&output.stdout).to_string(),
                output.status.code(),
            )
        };

        let bare = run(&job);
        job.environment = Some(EnvSpec::Uv {
            project: Some("pyproject.toml".into()),
            requirements: None,
        });
        let wrapped = run(&job);
        assert_eq!(bare, ("a'b\na b$c\nafter\nend\n".to_string(), Some(0)));
        assert_eq!(wrapped, bare);
    }

    /// Every task of an array runs in the declared environment too (#73).
    #[test]
    fn an_array_wraps_every_task() {
        let mut job = test_job("j-105", "python train.py");
        job.environment = Some(EnvSpec::Uv {
            project: Some("pyproject.toml".into()),
            requirements: None,
        });
        let spec = JobArraySpec {
            rule: job.rule.clone(),
            jobs: vec![job],
        };
        let (script, params) = generate_array(
            &spec,
            &test_config(),
            &PathBuf::from("/scratch/staging"),
            &[],
            &test_project_dir(),
            None,
        )
        .unwrap();
        assert!(params.contains("uv run --no-sync --offline"), "{params}");
        assert!(!script.contains("module load"), "{script}");
    }

    fn test_wildcard_job(id: &str, sample: &str) -> ConcreteJob {
        let mut job = test_job(id, &format!("process --sample={sample}"));
        job.rule = RuleName::from("align");
        job.wildcards.insert("sample".into(), sample.into());
        job
    }

    /// H25: job names longer than 255 bytes must be truncated on a UTF-8
    /// character boundary — a raw byte slice panics when byte 255 falls
    /// inside a multi-byte character (rule names are user input).
    #[test]
    fn long_non_ascii_job_name_does_not_panic() {
        // "a" + 90 × "日" (3 bytes each) → byte 255 of the final job name
        // falls inside a character.
        let mut job = test_job("j-utf8", "echo hello");
        job.rule = RuleName::from(format!("a{}", "日".repeat(90)).as_str());
        let config = test_config();
        let staging = PathBuf::from("/scratch/staging/run-001");

        let script = generate(&job, &config, &staging, &[], &test_project_dir()).unwrap();

        let name_line = script
            .lines()
            .find(|l| l.starts_with("#SBATCH --job-name="))
            .expect("job-name directive present");
        let name = name_line.trim_start_matches("#SBATCH --job-name=");
        assert!(
            name.len() <= 255,
            "job name must fit SLURM's 255-byte limit"
        );
        assert!(name.starts_with("ox_a日"));
    }

    /// H25 (array variant): same guarantee for `generate_array`.
    #[test]
    fn long_non_ascii_array_job_name_does_not_panic() {
        let mut j1 = test_wildcard_job("j-1", "A");
        let rule = RuleName::from(format!("a{}", "日".repeat(90)).as_str());
        j1.rule = rule.clone();
        let spec = JobArraySpec {
            rule,
            jobs: vec![j1],
        };
        let config = test_config();
        let staging = PathBuf::from("/scratch/staging/run-001");

        let (script, _) =
            generate_array(&spec, &config, &staging, &[], &test_project_dir(), None).unwrap();
        let name_line = script
            .lines()
            .find(|l| l.starts_with("#SBATCH --job-name="))
            .expect("job-name directive present");
        assert!(name_line.trim_start_matches("#SBATCH --job-name=").len() <= 255);
    }

    #[test]
    fn generates_array_script() {
        let spec = JobArraySpec {
            rule: RuleName::from("align"),
            jobs: vec![
                test_wildcard_job("j-1", "A"),
                test_wildcard_job("j-2", "B"),
                test_wildcard_job("j-3", "C"),
            ],
        };
        let config = test_config();
        let staging = PathBuf::from("/scratch/staging/run-001/array_align");

        let (script, params) =
            generate_array(&spec, &config, &staging, &[], &test_project_dir(), None).unwrap();

        // Script basics
        assert!(script.starts_with("#!/bin/bash\n"));
        assert!(script.contains("#SBATCH --job-name=ox_array_align"));
        assert!(script.contains("#SBATCH --array=0-2"));
        assert!(script.contains("#SBATCH --partition=gpu"));
        assert!(script.contains("#SBATCH --account=lab-01"));

        // Array dispatch mechanism
        assert!(script.contains("PARAMS_FILE="));
        assert!(script.contains("SLURM_ARRAY_TASK_ID"));
        assert!(script.contains("array_params.jsonl"));
        assert!(script.contains("eval \"$TASK_CMD\""));

        // Wildcard exports
        assert!(script.contains("OX_WC_sample"));

        // Params file has 3 lines (one per task)
        let lines: Vec<&str> = params.lines().collect();
        assert_eq!(lines.len(), 3);

        // Each line is valid JSON with expected fields
        let entry0: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(entry0["index"], 0);
        assert_eq!(entry0["job_id"], "j-1");
        assert_eq!(entry0["wildcards"]["sample"], "A");
        assert!(entry0["env"].is_object());
        assert!(entry0["command"].as_str().unwrap().contains("--sample=A"));

        let entry2: serde_json::Value = serde_json::from_str(lines[2]).unwrap();
        assert_eq!(entry2["index"], 2);
        assert_eq!(entry2["job_id"], "j-3");
        assert_eq!(entry2["wildcards"]["sample"], "C");
    }

    #[test]
    fn array_script_with_throttle() {
        let spec = JobArraySpec {
            rule: RuleName::from("count"),
            jobs: vec![
                test_wildcard_job("j-1", "X"),
                test_wildcard_job("j-2", "Y"),
                test_wildcard_job("j-3", "Z"),
            ],
        };
        let config = test_config();
        let staging = PathBuf::from("/scratch/staging/run-001/array_count");

        let (script, _) =
            generate_array(&spec, &config, &staging, &[], &test_project_dir(), Some(2)).unwrap();

        assert!(
            script.contains("#SBATCH --array=0-2%2"),
            "expected throttled array flag, got:\n{script}"
        );
    }

    #[test]
    fn array_script_uses_percent_a_for_logs() {
        let spec = JobArraySpec {
            rule: RuleName::from("align"),
            jobs: vec![test_wildcard_job("j-1", "A"), test_wildcard_job("j-2", "B")],
        };
        let config = test_config();
        let staging = PathBuf::from("/scratch/staging/run-001");

        let (script, _) =
            generate_array(&spec, &config, &staging, &[], &test_project_dir(), None).unwrap();

        // Array jobs should use %A (parent ID) and %a (task index) in log paths
        assert!(
            script.contains("%A_%a"),
            "expected array log pattern %%A_%%a, got:\n{script}"
        );
    }

    #[test]
    fn array_script_cds_to_project_dir() {
        let spec = JobArraySpec {
            rule: RuleName::from("align"),
            jobs: vec![test_wildcard_job("j-1", "A")],
        };
        let config = test_config();
        let staging = PathBuf::from("/scratch/staging/run-001");
        let project = PathBuf::from("/data/projects/pipeline");

        let (script, _) = generate_array(&spec, &config, &staging, &[], &project, None).unwrap();

        assert!(script.contains("cd \"/data/projects/pipeline\""));
    }

    #[test]
    fn array_script_empty_spec_fails() {
        let spec = JobArraySpec {
            rule: RuleName::from("empty"),
            jobs: vec![],
        };
        let config = test_config();
        let staging = PathBuf::from("/scratch/staging");

        let result = generate_array(&spec, &config, &staging, &[], &test_project_dir(), None);
        assert!(result.is_err());
    }

    // ----------------------------------------------------------------------
    // Signals (#72): the cases of the trial that settled the relay, run
    // against the script this module generates.
    // ----------------------------------------------------------------------

    /// What a scheduler sends.
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum Sent {
        /// To the batch shell alone, as `--signal=B:USR1@<notice>` does.
        Usr1,
        Usr2,
        /// To every process of the job, as the time limit and `scancel` do.
        TermToAll,
        /// To the batch shell alone, as they do where SLURM tracks processes
        /// by cgroup; the second time, 20 ms later again.
        Term,
        TermTwice,
        Nothing,
    }

    impl Sent {
        /// SIGUSR1 and SIGUSR2 are 10 and 12 on Linux, 30 and 31 on BSD.
        fn number(self) -> i32 {
            match self {
                Sent::Usr1 if cfg!(target_os = "linux") => 10,
                Sent::Usr1 => 30,
                Sent::Usr2 if cfg!(target_os = "linux") => 12,
                Sent::Usr2 => 31,
                _ => 15,
            }
        }

        fn name(self) -> &'static str {
            match self {
                Sent::Usr1 => "USR1",
                Sent::Usr2 => "USR2",
                _ => "TERM",
            }
        }
    }

    /// One case of the trial: a command, what the scheduler sends it, and
    /// what the command must have seen.
    struct Case {
        /// Its number in the trial, so a failure here names the case to run
        /// again there.
        number: u32,
        command: &'static str,
        sent: Sent,
        /// Exit code of the script. `None` when nobody handled the signal
        /// and it stopped the command: `128 +` its number, which is not the
        /// same on Linux and on BSD.
        status: Option<i32>,
        /// What the command left in `OUT`; `None` for a file never written.
        wrote: Option<&'static str>,
        /// The command runs inside the `uv` environment of its rule.
        wrapped: bool,
        /// Also asserted where there is no `/proc`. There the signal reaches
        /// the command's own shell and goes no further, which for these
        /// cases is the same answer; every other case needs `/proc` to walk
        /// the processes, so Linux runs it and this host does not.
        everywhere: bool,
    }

    fn case(
        number: u32,
        sent: Sent,
        status: Option<i32>,
        wrote: Option<&'static str>,
        command: &'static str,
    ) -> Case {
        Case {
            number,
            command,
            sent,
            status,
            wrote,
            wrapped: false,
            everywhere: false,
        }
    }

    fn wrapped(case: Case) -> Case {
        Case {
            wrapped: true,
            ..case
        }
    }

    fn everywhere(case: Case) -> Case {
        Case {
            everywhere: true,
            ..case
        }
    }

    /// `compte.py` counts the signals it is given, writes the count, and
    /// fails if it was given none.
    const COUNTS: &str = "python3 compte.py OUT";

    fn cases() -> Vec<Case> {
        use Sent::{Nothing, Term, TermToAll, TermTwice, Usr1, Usr2};
        vec![
            case(1, Usr1, Some(0), Some("1 "), COUNTS),
            case(
                2,
                Usr1,
                Some(0),
                Some("1 "),
                "cd . && python3 compte.py OUT",
            ),
            case(
                3,
                Usr1,
                Some(0),
                Some("1 "),
                "python3 compte.py OUT\necho after",
            ),
            case(
                4,
                Usr1,
                Some(0),
                Some("1 "),
                "python3 compte.py OUT | tee piped\n[ \"$(cat piped)\" = fin ]",
            ),
            everywhere(case(
                5,
                Usr1,
                Some(0),
                Some("trap\n"),
                "trap 'echo trap > OUT; exit 0' USR1\nwhile :; do sleep 0.1; done",
            )),
            everywhere(case(
                6,
                Usr1,
                Some(0),
                Some("trap\n"),
                "trap 'echo trap > OUT' USR1\npython3 -c 'import os, time; time.sleep(float(os.environ[chr(83)]))' & p=$!\nwait $p || wait $p",
            )),
            case(7, Usr1, Some(0), Some("1 "), "exec python3 compte.py OUT"),
            case(8, Usr1, Some(0), Some("1 "), "bash train.sh OUT"),
            case(
                9,
                Usr1,
                Some(0),
                Some("1 "),
                "sh -c 'python3 compte.py OUT; true'",
            ),
            case(
                10,
                Usr1,
                Some(0),
                Some("1, morts 0"),
                "python3 ouvriers.py OUT",
            ),
            case(11, Usr1, Some(0), Some("1 1 "), "python3 lanceur.py OUT"),
            case(
                12,
                Usr1,
                None,
                None,
                "cd . && python3 -c 'import time; time.sleep(60) #TOKEN' | cat",
            ),
            everywhere(case(13, Nothing, Some(3), None, "(exit 3)")),
            case(
                14,
                TermToAll,
                Some(143),
                Some("1 "),
                "cd . && python3 compte.py OUT\necho after >> OUT",
            ),
            everywhere(case(15, TermToAll, Some(143), Some("1 "), COUNTS)),
            case(16, Usr1, Some(0), Some("1 menage\n"), "bash menage.sh OUT"),
            case(17, Usr2, None, None, COUNTS),
            case(18, Usr1, None, Some("menage\n"), "bash seul.sh OUT"),
            case(
                19,
                Usr1,
                Some(0),
                Some("1 menage\n"),
                "bash transmet.sh OUT",
            ),
            case(
                20,
                Usr1,
                Some(0),
                Some("1 menage\n"),
                "trap 'echo menage >> OUT' EXIT\npython3 compte.py OUT",
            ),
            case(21, Usr1, Some(0), Some("trap\n"), "bash fichier.sh OUT"),
            case(
                22,
                Usr1,
                Some(0),
                Some("1 "),
                "cd . && python3 attend.py OUT",
            ),
            case(23, Usr1, None, Some("copie_menage\n"), "bash copie.sh OUT"),
            case(
                24,
                Usr1,
                Some(0),
                Some("vivant\n"),
                "cd . && python3 -c 'import os, signal, time; signal.signal(signal.SIGUSR1, signal.SIG_IGN); time.sleep(float(os.environ[chr(83)]))' && echo vivant > OUT",
            ),
            // The same through the wrapper of an environment, which is not a
            // program of the command: cases 26 to 29 of the trial.
            wrapped(case(
                26,
                Usr1,
                Some(0),
                Some("1 "),
                "cd . && python3 compte.py OUT",
            )),
            wrapped(case(
                27,
                TermToAll,
                Some(143),
                Some("1 "),
                "cd . && python3 compte.py OUT\necho after >> OUT",
            )),
            wrapped(case(
                28,
                Usr1,
                None,
                None,
                "cd . && python3 -c 'import time; time.sleep(60) #TOKEN' | cat",
            )),
            wrapped(case(
                29,
                Usr1,
                Some(0),
                Some("trap\n"),
                "trap 'echo trap > OUT; exit 0' USR1\nwhile :; do sleep 0.1; done",
            )),
            // SIGTERM to the batch shell alone. The program has it once, and no
            // other command starts: neither the next of the rule, nor the next
            // of a script it runs.
            case(
                31,
                Term,
                Some(143),
                Some("1 "),
                "cd . && python3 compte.py OUT\necho after >> OUT",
            ),
            case(32, Term, Some(143), Some("1 "), "bash suite.sh OUT"),
            case(33, TermTwice, Some(143), Some("1 "), COUNTS),
            // What stands beside the program lives until it has ended: `tee`
            // has its last line, its workers do not die under it.
            case(
                34,
                Term,
                Some(143),
                Some("fin\n"),
                "python3 compte.py counted | tee OUT",
            ),
            case(
                35,
                Term,
                Some(143),
                Some("1, morts 0"),
                "python3 ouvriers.py OUT",
            ),
            case(36, Term, Some(143), Some("1 1 "), "python3 lanceur.py OUT"),
            // Nobody handles it: it stops the whole command.
            case(37, Term, Some(143), Some("menage\n"), "bash seul.sh OUT"),
            // A shell with a trap of its own runs it after its program, which
            // has to be told too.
            case(
                38,
                Term,
                Some(0),
                Some("1 menage\n"),
                "trap 'echo menage >> OUT' TERM\npython3 compte.py OUT",
            ),
            // `srun` would kill its tasks, which SLURM has told itself.
            case(39, Term, Some(143), Some("fini\n"), "srun etape.sh OUT"),
            // `uv` passes it on: a second one would reach the program.
            case(
                40,
                Term,
                Some(143),
                Some("1 "),
                "uv run -- python3 compte.py OUT",
            ),
            wrapped(case(
                41,
                Term,
                Some(143),
                Some("1 "),
                "cd . && python3 compte.py OUT\necho after >> OUT",
            )),
        ]
    }

    /// How long the command is given to start before the signal, how long
    /// its program then waits for one, and how long a program that must
    /// outlive the signal sleeps. The trial used 1.5, 5.5 and 3 seconds; a
    /// host running the rest of a test suite at the same time took longer
    /// than that to reach the program, so each is wider here.
    const BEFORE_SIGNAL: Duration = Duration::from_secs(3);
    const PROGRAM_LIFE: &str = "20";
    const PROGRAM_SLEEP: &str = "6";

    /// The programs of the trial, written where the command finds them.
    fn write_trial_programs(dir: &Path) {
        let write = |name: &str, body: &str| std::fs::write(dir.join(name), body).unwrap();
        write(
            "compte.py",
            "import os, signal, sys, time\n\
             n = 0\n\
             def got(*_):\n\
             \x20   global n; n += 1\n\
             for s in (signal.SIGUSR1, signal.SIGTERM): signal.signal(s, got)\n\
             end = time.time() + float(os.environ.get('VIE', 5))\n\
             while time.time() < end and not n: time.sleep(0.05)\n\
             if n: time.sleep(0.8)\n\
             open(sys.argv[1], 'a').write(f'{n} '); print('fin', flush=True); sys.exit(0 if n else 9)\n",
        );
        write(
            "attend.py",
            "import os, signal, sys, threading, time\n\
             signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGUSR1}); recu = []\n\
             threading.Thread(target=lambda: recu.append(signal.sigwait({signal.SIGUSR1})), daemon=True).start()\n\
             end = time.time() + float(os.environ.get('VIE', 5))\n\
             while time.time() < end and not recu: time.sleep(0.05)\n\
             if recu: time.sleep(0.8)\n\
             open(sys.argv[1], 'a').write(f'{len(recu)} '); sys.exit(0 if recu else 9)\n",
        );
        write(
            "lanceur.py",
            "import subprocess, sys\n\
             kids = [subprocess.Popen([sys.executable, __file__.replace('lanceur', 'compte'), sys.argv[1]]) for _ in range(2)]\n\
             sys.exit(max(k.wait() for k in kids))\n",
        );
        write(
            "ouvriers.py",
            "import os, signal, subprocess, sys, time\n\
             kids = [subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']) for _ in range(2)]; n = 0\n\
             def got(*_):\n\
             \x20   global n; n += 1\n\
             for s in (signal.SIGUSR1, signal.SIGTERM): signal.signal(s, got)\n\
             end = time.time() + float(os.environ.get('VIE', 5))\n\
             while time.time() < end and not n: time.sleep(0.05)\n\
             time.sleep(0.5); open(sys.argv[1], 'a').write(f'{n}, morts {sum(k.poll() is not None for k in kids)}'); [k.kill() for k in kids]; sys.exit(0 if n else 9)\n",
        );
        write("train.sh", "python3 compte.py $1\necho after\n");
        write("suite.sh", "python3 compte.py $1\necho after >> $1\n");
        write(
            "etape.sh",
            "trap 'echo told >> $1' TERM\nfor i in $(seq 80); do sleep 0.1; done\necho fini >> $1\n",
        );
        write(
            "menage.sh",
            "trap \"echo menage >> $1\" EXIT\npython3 compte.py $1\n",
        );
        write(
            "transmet.sh",
            "trap \"echo menage >> $1\" EXIT\ntrap \"kill -USR1 \\$p\" USR1\npython3 compte.py $1 & p=$!\nwait $p || wait $p\n",
        );
        write(
            "copie.sh",
            "trap \"echo menage >> $1\" EXIT\ntrap \"sleep 1; printf copie_ >> $1\" USR1\npython3 -c 'import time; time.sleep(60) #TOKEN'\n",
        );
        write(
            "fichier.sh",
            "trap \"echo trap >> $1\" USR1\npython3 -c 'import os, time; time.sleep(float(os.environ[chr(83)]))' & p=$!\nwait $p || wait $p\n",
        );
        write(
            "seul.sh",
            "trap \"echo menage >> $1\" EXIT\npython3 -c 'import time; time.sleep(60) #TOKEN'\n",
        );
    }

    /// A `uv` that treats signals as the real one does: it catches them and
    /// passes them to the shell it started, which would then die without the
    /// program ever being told. The relay knows a program by the file it runs,
    /// so this is a copy of `bash` named `uv`, reading `run`, written beside
    /// the command, as its script.
    fn write_fake_uv(bin: &Path, project: &Path) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::create_dir_all(bin).unwrap();
        std::fs::copy("/bin/bash", bin.join("uv")).unwrap();
        std::fs::set_permissions(bin.join("uv"), std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::write(
            project.join("run"),
            "while [ $# -gt 0 ] && [ \"$1\" != -- ]; do shift; done\nshift || true\n\
             \"$@\" &\nchild=$!\n\
             for s in HUP INT QUIT USR1 USR2 TERM; do trap \"kill -s $s $child 2> /dev/null || true\" \"$s\"; done\n\
             status=0\nwhile :; do\n    status=0\n    wait \"$child\" || status=$?\n\
             \x20   [ \"$status\" -gt 128 ] && kill -0 \"$child\" 2> /dev/null || break\ndone\nexit \"$status\"\n",
        )
        .unwrap();
    }

    /// An `srun` for the relay to recognise, by the file it runs: `srun` stands
    /// between the command and tasks that SLURM signals itself.
    fn write_fake_srun(bin: &Path) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::copy("/bin/bash", bin.join("srun")).unwrap();
        std::fs::set_permissions(bin.join("srun"), std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    /// Every process of the tree rooted at `pid`, parents before children.
    fn process_tree(pid: u32) -> Vec<u32> {
        let listing = std::process::Command::new("ps")
            .args(["-A", "-o", "pid=,ppid="])
            .output()
            .expect("ps lists the processes");
        let mut children: HashMap<u32, Vec<u32>> = HashMap::new();
        for line in String::from_utf8_lossy(&listing.stdout).lines() {
            let mut fields = line.split_whitespace();
            if let (Some(Ok(child)), Some(Ok(parent))) = (
                fields.next().map(str::parse::<u32>),
                fields.next().map(str::parse::<u32>),
            ) {
                children.entry(parent).or_default().push(child);
            }
        }
        let mut tree = vec![pid];
        let mut seen = 0;
        while seen < tree.len() {
            if let Some(kids) = children.get(&tree[seen]) {
                let kids = kids.clone();
                tree.extend(kids);
            }
            seen += 1;
        }
        tree
    }

    /// Whether a process still runs a command naming `token`. `-ww` so that
    /// a long command line is not cut before the token at its end.
    fn anything_left(token: &str) -> bool {
        let listing = std::process::Command::new("ps")
            .args(["-A", "-ww", "-o", "command="])
            .output()
            .expect("ps lists the processes");
        String::from_utf8_lossy(&listing.stdout)
            .lines()
            .any(|line| line.contains(token))
    }

    fn kill_processes(signal: &str, pids: &[u32]) {
        let mut command = std::process::Command::new("kill");
        command.arg(format!("-{signal}"));
        for pid in pids {
            command.arg(pid.to_string());
        }
        let _ = command.stderr(Stdio::null()).status();
    }

    /// Run one case and say what went wrong, so that one failure does not
    /// hide the others.
    fn check(case: &Case) -> Result<(), String> {
        let home = tempfile::tempdir().unwrap();
        let dir = home.path().canonicalize().unwrap();
        let token = format!("ox-signal-{}-{}", case.number, std::process::id());
        let out = dir.join("out");
        let bin = dir.join("bin");
        write_trial_programs(&dir);
        write_fake_uv(&bin, &dir);
        write_fake_srun(&bin);
        for name in ["copie.sh", "seul.sh"] {
            let body = std::fs::read_to_string(dir.join(name)).unwrap();
            std::fs::write(dir.join(name), body.replace("TOKEN", &token)).unwrap();
        }

        let command = case
            .command
            .replace("OUT", &out.display().to_string())
            .replace("TOKEN", &token);
        let mut job = test_job(&format!("case-{}", case.number), &command);
        if case.wrapped {
            job.environment = Some(EnvSpec::Uv {
                project: None,
                requirements: None,
            });
        }
        let staging = dir.join("staging");
        std::fs::create_dir_all(staging.join(job.id.as_str())).unwrap();
        let script = generate(&job, &test_config(), &staging, &[], &dir).unwrap();
        let script_path = dir.join("job.sh");
        std::fs::write(&script_path, &script).unwrap();

        let path = std::env::var("PATH").unwrap_or_default();
        let mut child = std::process::Command::new("bash")
            .arg(&script_path)
            .current_dir(&dir)
            .env("PATH", format!("{}:{path}", bin.display()))
            .env("VIE", PROGRAM_LIFE)
            .env("S", PROGRAM_SLEEP)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| format!("case {}: the script did not start: {e}", case.number))?;
        std::thread::sleep(BEFORE_SIGNAL);
        match case.sent {
            Sent::Nothing => {}
            Sent::TermToAll => kill_processes("TERM", &process_tree(child.id())),
            Sent::TermTwice => {
                kill_processes("TERM", &[child.id()]);
                std::thread::sleep(Duration::from_millis(20));
                kill_processes("TERM", &[child.id()]);
            }
            sent => kill_processes(sent.name(), &[child.id()]),
        }

        let deadline = Instant::now() + Duration::from_secs(90);
        let status = loop {
            match child.try_wait().unwrap() {
                Some(status) => break status,
                None if Instant::now() >= deadline => {
                    kill_processes("KILL", &process_tree(child.id()));
                    let _ = child.wait();
                    return Err(format!("case {}: the script never ended", case.number));
                }
                None => std::thread::sleep(Duration::from_millis(50)),
            }
        };

        let expected = case.status.unwrap_or_else(|| 128 + case.sent.number());
        let mut wrong = Vec::new();
        if status.code() != Some(expected) {
            wrong.push(format!("ended {:?}, not {expected}", status.code()));
        }
        let wrote = std::fs::read_to_string(&out).ok();
        if wrote.as_deref() != case.wrote {
            wrong.push(format!("wrote {wrote:?}, not {:?}", case.wrote));
        }
        if anything_left(&token) {
            wrong.push("left a program running".into());
        }
        if wrong.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "case {} ({:?}, {:?}): {}",
                case.number,
                case.command,
                case.sent,
                wrong.join("; ")
            ))
        }
    }

    /// A signal the batch shell alone receives goes once to each program of
    /// the command that has decided what to do with it — it catches, blocks
    /// or ignores it — wherever it stands; if there is none, it stops the
    /// whole command. SIGTERM is passed on in the same way where SLURM sends
    /// it to the batch shell alone, and left as it is where it sends it to
    /// every process; the script waits for the running program and the next
    /// commands of the rule do not start (#72).
    ///
    /// These are the cases of the trial that settled the form. Walking the
    /// processes needs `/proc`, so a host without one runs only the cases
    /// whose answer does not depend on it.
    #[test]
    fn a_signal_reaches_the_programs_of_the_command() {
        let cases = cases();
        let chosen: Vec<&Case> = cases
            .iter()
            .filter(|case| cfg!(target_os = "linux") || case.everywhere)
            .collect();
        let mut wrong = Vec::new();
        // In groups, so that a loaded host still starts every program before
        // its signal, and the whole set still takes seconds.
        for group in chosen.chunks(6) {
            let failures: Vec<Option<String>> = std::thread::scope(|scope| {
                let running: Vec<_> = group
                    .iter()
                    .map(|case| scope.spawn(move || check(case).err()))
                    .collect();
                running.into_iter().map(|t| t.join().unwrap()).collect()
            });
            wrong.extend(failures.into_iter().flatten());
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// Nothing is recorded while a program the relay signalled is still
    /// alive: a wrong guess may cost a status, never a checkpoint. Here the
    /// command's script writes the output a second after it is told, and its
    /// own program handles nothing — so the relay stops the whole command
    /// and the script's exit code is lost, while the output is not.
    #[cfg_attr(not(target_os = "linux"), ignore = "the relay walks /proc")]
    #[tokio::test]
    async fn an_output_written_after_the_signal_is_still_recorded() {
        let run = ScriptRun::prepare("bash checkpoint.sh", &[], &["checkpoint"]).await;
        std::fs::write(
            run.path("checkpoint.sh"),
            "trap 'sleep 1; echo saved > checkpoint' USR1\ntrap 'echo over >> done' EXIT\n\
             touch ready\npython3 -c 'import time; time.sleep(60)'\n",
        )
        .unwrap();
        let mut child = run.command().spawn().unwrap();
        while !run.path("ready").exists() {
            std::thread::sleep(Duration::from_millis(20));
        }
        std::thread::sleep(Duration::from_millis(200));
        kill_processes("USR1", &[child.id()]);
        let status = child.wait().unwrap();

        // Nobody handled it, so it stopped the command: 128 + SIGUSR1.
        assert_eq!(status.code(), Some(138));
        assert_eq!(
            std::fs::read_to_string(run.path("checkpoint")).unwrap(),
            "saved\n"
        );
        let end = run.trace.end().expect("the job recorded its end");
        assert_eq!(end.exit_code, 138);
        assert_eq!(
            run.trace.outputs(),
            [run.path("checkpoint").display().to_string()],
            "the record was written before the checkpoint"
        );
        assert_eq!(run.trace.check_outputs(&run.job), Ok(()));
    }

    /// The relay is the form the trial measured, and each signal goes to it.
    #[test]
    fn the_script_carries_the_relay() {
        let script = run_command("train", None);
        assert!(SIGNAL_RELAY.contains("ox_signal() {"), "{SIGNAL_RELAY}");
        // Through a wrapper, down to the programs it hides.
        assert!(
            SIGNAL_RELAY.contains("/proc/${pids[i]}/exe"),
            "{SIGNAL_RELAY}"
        );
        assert!(script.starts_with(SIGNAL_RELAY), "{script}");
        assert!(
            script.contains("for ox_signal in HUP INT QUIT USR1 USR2; do"),
            "{script}"
        );
        // SIGTERM once, however many SLURM sends.
        assert!(
            script.contains("\ntrap '((ox_terms++)) || ox_terminate' TERM\n"),
            "{script}"
        );
        // The command's own shell keeps the rule's next command from starting.
        assert!(script.contains("trap 'exit 143' TERM\ntrain\n"), "{script}");
        // And nothing is recorded while a program it told is alive.
        assert!(
            script.contains("while [ -n \"${ox_told:-}\" ] && kill -0 $ox_told"),
            "{script}"
        );
    }
}
