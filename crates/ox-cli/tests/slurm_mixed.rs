//! Issue #85: a mixed SLURM run records its jobs.
//!
//! A graph with an active `executor = "local"` rule is driven by the
//! scheduler, which stays alive for the whole run. These tests check that the
//! number `sbatch` answers reaches `state.db` all the same, that the next run
//! takes those jobs over instead of submitting them again, and that `ox
//! cancel` and `ox status` reach them whether or not the `ox` that submitted
//! them is still there.
//!
//! The imitation of SLURM lives in `fake_slurm/mod.rs`, shared with
//! `slurm_detached.rs`.
#![cfg(unix)]

mod fake_slurm;

use fake_slurm::*;

/// A lease short enough that a killed session reads as dead within a test.
/// `ox run` heartbeats every third of it, at least once a second.
const SHORT_LEASE: [(&str, &str); 1] = [("OX_SESSION_LEASE_SECS", "2")];

/// A local rule and one SLURM rule that reads what it writes. `ox run
/// a.txt --executor slurm` is a mixed run: `seed` runs on this host while
/// `a` goes to the queue.
const MIXED_ONE: &str = r#"[rule.seed]
output = ["seed.txt"]
executor = "local"
shell = "echo seed > seed.txt"
[rule.a]
input = ["seed.txt"]
output = ["a.txt"]
shell = "cat seed.txt > a.txt"
"#;

/// The same with a second local rule, downstream of the SLURM one. A run
/// killed before `tail` has run leaves that rule to do, so the run started
/// again is mixed as well — which is what makes it take the SLURM job over
/// through the scheduler rather than as a detached graph.
const MIXED_CHAIN: &str = r#"[rule.seed]
output = ["seed.txt"]
executor = "local"
shell = "echo seed > seed.txt"
[rule.a]
input = ["seed.txt"]
output = ["a.txt"]
shell = "cat seed.txt > a.txt"
[rule.tail]
input = ["a.txt"]
output = ["tail.txt"]
executor = "local"
shell = "cat a.txt > tail.txt"
"#;

/// A local rule that holds the run at its first line until a `go` file
/// appears, so a test can act between the rows being registered and the
/// first `sbatch`.
const GATED_LOCAL: &str = r#"[rule.seed]
output = ["seed.txt"]
executor = "local"
shell = "until [ -e go ]; do sleep 0.1; done; echo seed > seed.txt"
[rule.a]
input = ["seed.txt"]
output = ["a.txt"]
shell = "cat seed.txt > a.txt"
"#;

/// The same, where the SLURM rule asks for three attempts: a failure is tried
/// again, a cancellation is not.
const MIXED_RETRIED: &str = r#"[rule.seed]
output = ["seed.txt"]
executor = "local"
shell = "echo seed > seed.txt"
[rule.a]
input = ["seed.txt"]
output = ["a.txt"]
retries = 3
shell = "cat seed.txt > a.txt"
"#;

/// Start a mixed run for `targets` and kill it with SIGKILL once `jobs`
/// submissions are recorded, as a lost login node does.
fn killed_mixed_run(fake: &Fake, targets: &[&str], jobs: usize) {
    let mut command = vec!["run"];
    command.extend_from_slice(targets);
    command.extend_from_slice(&["--executor", "slurm"]);
    let mut child = fake.spawn_env(&command, "un", &SHORT_LEASE);
    fake.kill_after_submission(&mut child, jobs);
}

/// A project of `rules` with the fake SLURM on `ox`'s path.
fn mixed(rules: &str) -> Fake {
    Fake::new(&workflow(None, rules))
}

// --------------------------------------------------------------------------
// 1. The number reaches state.db as soon as sbatch has answered
// --------------------------------------------------------------------------

/// What the issue reports: `ox` is killed while its SLURM job waits in the
/// queue, and the job is still nameable afterwards — with its number, its log
/// and the run that owns it.
#[test]
fn a_killed_mixed_run_leaves_its_job_recorded() {
    let fake = mixed(MIXED_ONE);
    killed_mixed_run(&fake, &["a.txt"], 1);

    let jobs = fake.submissions();
    assert_eq!(jobs.len(), 1, "{jobs:?}");
    let (submission, log, run) = fake.submission_row("a");
    assert_eq!(submission.as_deref(), Some(jobs["a"].to_string().as_str()));
    assert!(log.is_some(), "the job was recorded without its log");
    assert!(run.is_some(), "the job was recorded without its run");
    // The definition goes in with the script, for the next run to compare.
    let script = std::fs::read_to_string(fake.job_dir("a").join("job.sh")).unwrap();
    assert!(
        script.contains("# ox-definition: "),
        "the script of job 'a' carries no definition:\n{script}"
    );
}

/// `ox cancel <job>` reaches a job of a killed mixed run: it asks SLURM,
/// which has the job, and says what it did to it.
#[test]
fn ox_cancel_reaches_the_job_of_a_killed_mixed_run() {
    let fake = mixed(MIXED_ONE);
    killed_mixed_run(&fake, &["a.txt"], 1);
    let jobs = fake.submissions();

    let output = fake.output(&["cancel", "a"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let said = String::from_utf8_lossy(&output.stdout).to_string();
    assert!(
        said.contains(&format!("SLURM job {} cancelled", jobs["a"])),
        "{said}"
    );
    assert!(fake.is_cancelled(jobs["a"]), "{}", fake.state(jobs["a"]));
    assert!(
        fake.calls("scancel")
            .iter()
            .any(|call| call.contains(&jobs["a"].to_string())),
        "{:?}",
        fake.calls("scancel")
    );
}

// --------------------------------------------------------------------------
// 2. The next run takes over what the killed one left
// --------------------------------------------------------------------------

/// The job is still queued: the next run waits for it and submits nothing.
#[test]
fn a_queued_job_is_adopted_not_submitted_again() {
    let fake = mixed(MIXED_CHAIN);
    killed_mixed_run(&fake, &["tail.txt"], 1);
    let jobs = fake.submissions();

    let mut second = fake.spawn_env(
        &["run", "tail.txt", "--executor", "slurm"],
        "deux",
        &SHORT_LEASE,
    );
    assert!(
        fake.wait_for(|| fake.log("deux").contains("waiting for it")),
        "the second run did not take the queued job over: {}",
        fake.log("deux")
    );
    // The queue runs it only now: until here it was still pending.
    fake.run_job(jobs["a"]);
    assert!(
        ended(&mut second, "the second run").success(),
        "{}",
        fake.log("deux")
    );

    assert_eq!(fake.sbatch_calls(), 1, "the job was submitted twice");
    assert_eq!(fake.statuses()["a"], "completed");
    assert!(fake.at("tail.txt").exists(), "the local rule did not run");
}

/// The job is running: same answer, and the second run does not restart it.
#[test]
fn a_running_job_is_adopted_not_submitted_again() {
    let fake = mixed(MIXED_CHAIN);
    killed_mixed_run(&fake, &["tail.txt"], 1);
    let jobs = fake.submissions();
    fake.set_state(jobs["a"], "RUNNING");

    let mut second = fake.spawn_env(
        &["run", "tail.txt", "--executor", "slurm"],
        "deux",
        &SHORT_LEASE,
    );
    assert!(
        fake.wait_for(|| fake.log("deux").contains("waiting for it")),
        "the second run did not take the job over: {}",
        fake.log("deux")
    );
    fake.set_state(jobs["a"], "PENDING");
    fake.run_job(jobs["a"]);
    assert!(
        ended(&mut second, "the second run").success(),
        "{}",
        fake.log("deux")
    );
    assert_eq!(fake.sbatch_calls(), 1, "the job was submitted twice");
}

/// The job ended while nobody watched: the next run settles it, caches what
/// it computed and submits nothing — as after a detached run.
#[test]
fn a_job_that_ended_meanwhile_is_settled_and_cached() {
    let fake = mixed(MIXED_CHAIN);
    killed_mixed_run(&fake, &["tail.txt"], 1);
    let jobs = fake.submissions();
    fake.run_job(jobs["a"]);

    let output = fake.output_env(&["run", "tail.txt", "--executor", "slurm"], &SHORT_LEASE);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fake.sbatch_calls(), 1, "the job was submitted again");
    assert_eq!(fake.statuses()["a"], "completed");
    assert!(fake.at("a.txt").exists(), "the output was not cached back");
}

/// A rule changed since the job was submitted stops the run, by name. The
/// refusal is the one a detached run already gives.
#[test]
fn a_changed_rule_stops_a_mixed_run_that_would_adopt() {
    let fake = mixed(MIXED_CHAIN);
    killed_mixed_run(&fake, &["tail.txt"], 1);

    fake.write(
        "Oxymakefile.toml",
        &workflow(
            None,
            r#"[rule.seed]
output = ["seed.txt"]
executor = "local"
shell = "echo seed > seed.txt"
[rule.a]
input = ["seed.txt"]
output = ["a.txt"]
shell = "cat seed.txt > a.txt && echo more >> a.txt"
[rule.tail]
input = ["a.txt"]
output = ["tail.txt"]
executor = "local"
shell = "cat a.txt > tail.txt"
"#,
        ),
    );
    let output = fake.output_env(&["run", "tail.txt", "--executor", "slurm"], &SHORT_LEASE);
    assert!(!output.status.success(), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("its rule has changed since it was submitted"),
        "{}",
        stderr(&output)
    );
    assert_eq!(fake.sbatch_calls(), 1, "a job was submitted");
}

/// A killed `ox` counts as alive until its lease ends, so a command started
/// at once waits for that peer — and then has to adopt the job rather than
/// submit it. This is the order, not just the outcome.
#[test]
fn the_next_run_waits_for_the_dead_peer_then_adopts_the_job() {
    let fake = mixed(MIXED_CHAIN);
    killed_mixed_run(&fake, &["tail.txt"], 1);
    let jobs = fake.submissions();
    // The killed session still holds the row: its heartbeat is seconds old.
    assert_eq!(fake.statuses()["a"], "running");

    let mut second = fake.spawn_env(
        &["run", "tail.txt", "--executor", "slurm"],
        "deux",
        &SHORT_LEASE,
    );
    assert!(
        fake.wait_for(|| fake.log("deux").contains("waiting for it")),
        "the second run never took the job over: {}",
        fake.log("deux")
    );
    fake.run_job(jobs["a"]);
    assert!(
        ended(&mut second, "the second run").success(),
        "{}",
        fake.log("deux")
    );
    assert_eq!(fake.sbatch_calls(), 1, "the job was submitted twice");
}

/// The run of an `ox` that died does not stay open once a later run has taken
/// its jobs over.
#[test]
fn the_run_of_a_killed_mixed_ox_does_not_stay_open() {
    let fake = mixed(MIXED_CHAIN);
    killed_mixed_run(&fake, &["tail.txt"], 1);
    let abandoned = fake.run_of("a");
    let jobs = fake.submissions();
    fake.run_job(jobs["a"]);

    let output = fake.output_env(&["run", "tail.txt", "--executor", "slurm"], &SHORT_LEASE);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_ne!(
        fake.run_of("a"),
        abandoned,
        "the job stayed with the old run"
    );
    let (completed_at, _, _) = fake.run_row(&abandoned);
    assert!(
        completed_at.is_some(),
        "the run of the killed ox is still open"
    );
}

// --------------------------------------------------------------------------
// 3. `ox cancel` while the `ox` of the run is alive
// --------------------------------------------------------------------------

/// One of two SLURM jobs is cancelled by name. SLURM is asked about that job
/// alone, the `ox` process gets no signal, and the other job completes.
#[test]
fn cancelling_one_slurm_job_leaves_the_other_and_the_ox_alone() {
    let fake = mixed(MIXED_TWO);
    let mut run = fake.spawn_env(
        &["run", "a.txt", "b.txt", "--executor", "slurm", "-j", "4"],
        "un",
        &SHORT_LEASE,
    );
    assert!(
        fake.wait_for(|| fake.submissions().len() == 2),
        "both jobs were never submitted: {}",
        fake.log("un")
    );
    let jobs = fake.submissions();

    let output = fake.output(&["cancel", "a"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(fake.is_cancelled(jobs["a"]), "{}", fake.state(jobs["a"]));
    assert_eq!(
        fake.state(jobs["b"]),
        "PENDING",
        "the other job was cancelled"
    );
    // The run goes on: its other job is still to be run.
    fake.run_job(jobs["b"]);
    let status = ended(&mut run, "the mixed run");
    assert_eq!(status.code(), Some(1), "{}", fake.log("un"));
    assert!(fake.at("b.txt").exists(), "the other job did not finish");
    assert_eq!(fake.statuses()["a"], "cancelled");
    assert_eq!(fake.statuses()["b"], "completed");
}

/// A cancellation is a decision, not a fault: a rule that asks for three
/// attempts is not submitted again after `ox cancel`.
#[test]
fn a_cancelled_job_is_not_tried_again() {
    let fake = mixed(MIXED_RETRIED);
    let mut run = fake.spawn_env(&["run", "a.txt", "--executor", "slurm"], "un", &SHORT_LEASE);
    assert!(
        fake.wait_for(|| fake.submissions().len() == 1),
        "the job was never submitted: {}",
        fake.log("un")
    );
    let jobs = fake.submissions();

    assert!(fake.output(&["cancel", "a"]).status.success());
    let status = ended(&mut run, "the mixed run");
    assert_eq!(status.code(), Some(1), "{}", fake.log("un"));
    assert!(fake.is_cancelled(jobs["a"]), "{}", fake.state(jobs["a"]));
    assert_eq!(
        fake.sbatch_calls(),
        1,
        "the cancelled job was submitted again"
    );
    assert_eq!(fake.statuses()["a"], "cancelled");
}

/// The same when the cancellation did not come from `ox` at all: an
/// administrator's `scancel`, which `ox` learns of from SLURM's answer. The
/// rule asks for three attempts and the `ox` of the run is alive.
#[test]
fn a_job_cancelled_at_slurm_is_not_tried_again() {
    let fake = mixed(MIXED_RETRIED);
    let mut run = fake.spawn_env(&["run", "a.txt", "--executor", "slurm"], "un", &SHORT_LEASE);
    assert!(
        fake.wait_for(|| fake.submissions().len() == 1),
        "the job was never submitted: {}",
        fake.log("un")
    );
    let jobs = fake.submissions();

    // Nobody told `ox`: the state is all it has to go by.
    fake.set_state(jobs["a"], "CANCELLED");
    let status = ended(&mut run, "the mixed run");
    assert_eq!(status.code(), Some(1), "{}", fake.log("un"));
    assert_eq!(
        fake.sbatch_calls(),
        1,
        "the cancelled job was submitted again: {}",
        fake.log("un")
    );
    assert_eq!(fake.statuses()["a"], "cancelled");
}

// --------------------------------------------------------------------------
// 4. What reading commands say while an `ox` waits
// --------------------------------------------------------------------------

/// `ox status` during the wait, and after the job's end but before the `ox`
/// waiting for it has seen that end: it says what SLURM says and leaves the
/// row and the run as they are.
#[test]
fn status_says_what_slurm_says_and_settles_nothing() {
    let fake = mixed(MIXED_ONE);
    let mut run = fake.spawn_env(&["run", "a.txt", "--executor", "slurm"], "un", &SHORT_LEASE);
    assert!(
        fake.wait_for(|| fake.submissions().len() == 1),
        "the job was never submitted: {}",
        fake.log("un")
    );
    let jobs = fake.submissions();
    let run_id = fake.run_of("a");

    // During the wait: the submission ID and the executor are there.
    let units = json(
        &fake
            .output(&["status", "--json", "--units", "--run", &run_id])
            .stdout,
    );
    let unit = |units: &serde_json::Value, rule: &str| -> serde_json::Value {
        units["units"]
            .as_array()
            .unwrap()
            .iter()
            .find(|unit| unit["rule"] == rule)
            .unwrap_or_else(|| panic!("no {rule} in {units}"))
            .clone()
    };
    let a = unit(&units, "a");
    assert_eq!(a["executor"], "slurm", "{a}");
    assert_eq!(a["submission_id"], jobs["a"].to_string(), "{a}");

    // The job ends, and `ox status` runs before the waiting `ox` has seen it.
    fake.set_state(jobs["a"], "PENDING");
    fake.run_job(jobs["a"]);
    let before = fake.output(&["status", "--json", "--units", "--run", &run_id]);
    assert!(before.status.success(), "{}", stderr(&before));
    let a = unit(&json(&before.stdout), "a");
    assert_eq!(a["slurm_state"], "COMPLETED", "{a}");
    assert_eq!(a["state"], "running", "status settled the job: {a}");
    let (completed_at, _, _) = fake.run_row(&run_id);
    assert!(completed_at.is_none(), "status closed a live run");

    assert!(
        ended(&mut run, "the mixed run").success(),
        "{}",
        fake.log("un")
    );
    assert_eq!(fake.statuses()["a"], "completed");
}

/// A second `ox run` while the first is alive neither submits the job again
/// nor settles it: the claim makes it wait for its peer.
#[test]
fn a_peer_run_neither_submits_nor_settles() {
    let fake = mixed(MIXED_CHAIN);
    let mut first = fake.spawn_env(&["run", "tail.txt", "--executor", "slurm"], "un", &[]);
    assert!(
        fake.wait_for(|| fake.submissions().len() == 1),
        "the job was never submitted: {}",
        fake.log("un")
    );
    let jobs = fake.submissions();

    // The peer runs with the default lease, so the first `ox` reads as alive,
    // and its own `tail` is still to do, so it is a mixed run too: the claim
    // makes it wait instead of touching the job.
    let mut peer = fake.spawn_env(&["run", "tail.txt", "--executor", "slurm"], "deux", &[]);
    fake.run_job(jobs["a"]);
    assert!(
        ended(&mut first, "the first run").success(),
        "{}",
        fake.log("un")
    );
    assert!(
        ended(&mut peer, "the peer run").success(),
        "{}",
        fake.log("deux")
    );
    assert_eq!(fake.sbatch_calls(), 1, "the peer submitted the job again");
    assert_eq!(fake.statuses()["a"], "completed");
    let peer_said = fake.log("deux");
    assert!(
        !peer_said.contains("waiting for it instead of submitting it"),
        "the peer took a job of a living run over: {peer_said}"
    );
    assert!(
        !peer_said.contains("still with SLURM"),
        "the peer refused to run: {peer_said}"
    );
}

// --------------------------------------------------------------------------
// 5. A record that cannot be kept, an interruption, a retry
// --------------------------------------------------------------------------

/// A number SLURM gave that `state.db` cannot hold is cancelled at once and
/// the run fails naming it: a job no row holds can neither be cancelled nor
/// adopted afterwards, so it must not be left running.
#[test]
fn a_submission_that_cannot_be_recorded_is_cancelled() {
    let fake = mixed(GATED_LOCAL);
    let mut run = fake.spawn_env(&["run", "a.txt", "--executor", "slurm"], "un", &[]);
    // The local rule holds the run at its first line, which leaves time to
    // make the record impossible: the rows exist, `sbatch` has not run.
    assert!(
        fake.wait_for(|| !fake.statuses().is_empty()),
        "the run never registered its jobs: {}",
        fake.log("un")
    );
    fake.db()
        .execute_batch(
            "CREATE TRIGGER no_record BEFORE UPDATE OF executor_submission_id ON jobs
             BEGIN SELECT RAISE(ABORT, 'the record is refused'); END;",
        )
        .unwrap();
    fake.write("go", "");

    let status = ended(&mut run, "the run");
    assert!(!status.success(), "{}", fake.log("un"));
    let said = fake.log("un");
    assert!(
        said.contains(&format!("job {FIRST_ID}")),
        "the failure does not name the job: {said}"
    );
    assert_eq!(fake.sbatch_calls(), 1, "{said}");
    assert!(
        fake.is_cancelled(FIRST_ID),
        "the job SLURM accepted was left running: {}",
        fake.state(FIRST_ID)
    );
}

/// Ctrl+C: the run cancels the SLURM jobs it has in flight and says so.
#[test]
fn an_interrupted_mixed_run_cancels_its_slurm_jobs() {
    let fake = mixed(MIXED_ONE);
    let mut run = fake.spawn_env(&["run", "a.txt", "--executor", "slurm"], "un", &SHORT_LEASE);
    assert!(
        fake.wait_for(|| fake.submissions().len() == 1),
        "the job was never submitted: {}",
        fake.log("un")
    );
    let jobs = fake.submissions();

    interrupt(&run);
    let status = ended(&mut run, "the interrupted run");
    assert_eq!(status.code(), Some(130), "{}", fake.log("un"));
    assert!(fake.is_cancelled(jobs["a"]), "{}", fake.state(jobs["a"]));
    // And it says so, rather than leave the job unaccounted for.
    let said = fake.log("un");
    assert!(said.contains("cancel"), "{said}");
}

/// A retry replaces the number of the attempt that failed, so only the last
/// one is the job's.
#[test]
fn a_retry_replaces_the_recorded_number() {
    let fake = Fake::new(&workflow(
        None,
        r#"[rule.seed]
output = ["seed.txt"]
executor = "local"
shell = "echo seed > seed.txt"
[rule.a]
input = ["seed.txt"]
output = ["a.txt"]
retries = 2
shell = "exit 3"
"#,
    ));
    fake.flag("auto_run", true);
    let output = fake.output_env(&["run", "a.txt", "--executor", "slurm"], &SHORT_LEASE);
    assert!(!output.status.success(), "{}", stderr(&output));
    assert_eq!(
        fake.sbatch_calls(),
        2,
        "the job was not submitted again: {}",
        stderr(&output)
    );
    let jobs = fake.submissions();
    assert_eq!(
        jobs["a"],
        FIRST_ID + 1,
        "the row kept the number of the first attempt"
    );
}

/// An adopted job may be a task of an array: a sweep an earlier run submitted
/// as one array leaves `<array>_<index>` in every row, and a mixed run takes
/// those over by that number like any other.
#[test]
fn an_adopted_job_may_be_a_task_of_an_array() {
    let fake = Fake::new(&workflow_with(
        None,
        "poll_interval = 1\n",
        r#"[config]
samples = ["a", "b"]
[rule.sweep]
input = ["in/{sample}.txt"]
output = ["out/{sample}.txt"]
shell = "cat {input} > {output}"
[rule.tail]
input = ["out/a.txt", "out/b.txt"]
output = ["tail.txt"]
executor = "local"
shell = "cat out/a.txt out/b.txt > tail.txt"
"#,
    ));
    for sample in ["a", "b"] {
        fake.write(&format!("in/{sample}.txt"), &format!("{sample}\n"));
    }

    // No local rule is selected, so this run is detached and the sweep goes
    // in as one array. Its session keeps the rows under the lease it was
    // started with, which is why this one is short too.
    let output = fake.output_env(
        &["run", "out/a.txt", "out/b.txt", "--executor", "slurm"],
        &SHORT_LEASE,
    );
    assert!(output.status.success(), "{}", stderr(&output));
    let tasks: Vec<String> = fake
        .ids()
        .into_iter()
        .filter(|(job, _)| job.starts_with("sweep-"))
        .map(|(_, submission)| submission)
        .collect();
    assert_eq!(tasks.len(), 2, "{tasks:?}");
    assert!(
        tasks.iter().all(|task| task.contains('_')),
        "the sweep was not submitted as an array: {tasks:?}"
    );
    // `tail` is local, so this run is mixed: the scheduler dispatches each
    // task, reads the `<array>_<index>` number of its row and waits for that
    // task. Both are still queued, so what shows it took one over is that it
    // asks SLURM about a task without submitting anything. The notice it
    // emits is not rendered for the tasks of a sweep.
    let before = fake.sbatch_calls();
    let mut second = fake.spawn_env(
        &["run", "tail.txt", "--executor", "slurm"],
        "deux",
        &SHORT_LEASE,
    );
    assert!(
        fake.wait_for(|| {
            fake.calls("sacct")
                .iter()
                .any(|call| tasks.iter().any(|task| call.contains(task.as_str())))
        }),
        "the run did not wait for a task of the array: {} (rows {:?})",
        fake.log("deux"),
        fake.statuses()
    );
    assert_eq!(fake.sbatch_calls(), before, "a task was submitted again");

    for task in &tasks {
        fake.run_job(task);
    }
    assert!(
        ended(&mut second, "the mixed run").success(),
        "{}",
        fake.log("deux")
    );
    assert_eq!(fake.sbatch_calls(), before, "a task was submitted again");
    assert_eq!(
        std::fs::read_to_string(fake.at("tail.txt")).unwrap(),
        "a\nb\n"
    );
}
