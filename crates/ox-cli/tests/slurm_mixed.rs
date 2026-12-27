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

/// A local rule that says `held`, then holds the run at its first line until a
/// `go` file appears, so a test can act between the rows being registered and
/// the first `sbatch`.
const GATED_LOCAL: &str = r#"[rule.seed]
output = ["seed.txt"]
executor = "local"
shell = "touch held; until [ -e go ]; do sleep 0.1; done; echo seed > seed.txt"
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

/// What a run says under `-vv` when it takes a job over. Without it, a run
/// that waits for a peer says "waiting for its result", which is not that.
const TAKEN_OVER: &str = "waiting for it instead of submitting it";

/// Start a mixed run for `targets` and kill it with SIGKILL once `jobs`
/// submissions are recorded, as a lost login node does.
fn killed_mixed_run(fake: &Fake, targets: &[&str], jobs: usize) {
    let mut command = vec!["run"];
    command.extend_from_slice(targets);
    command.extend_from_slice(&["--executor", "slurm"]);
    let mut child = fake.spawn_env(&command, "un", &SHORT_LEASE);
    fake.kill_after_submission(&mut child, jobs);
}

/// Wait until a run of [`GATED_LOCAL`] has started its local rule, which then
/// holds it until the test writes `go`.
fn held_at_its_local_rule(fake: &Fake) {
    assert!(
        fake.wait_for(|| fake.at("held").exists()),
        "the run never started its local rule: {}",
        fake.log("un")
    );
}

/// Give the row of `job` to another session, as a peer does once the lease of
/// the one that had it is over.
fn taken_by_a_peer(fake: &Fake, job: &str) {
    fake.db()
        .execute_batch(&format!(
            "INSERT INTO sessions (id, pid, hostname, started_at, heartbeat_at, status)
             VALUES ('peer', 1, 'elsewhere', unixepoch(), unixepoch(), 'active');
             UPDATE jobs SET session_id = 'peer' WHERE id = '{job}';"
        ))
        .unwrap();
}

/// A running `ox` that does nothing until this is dropped, as on a machine put
/// to sleep.
struct Asleep(u32);

impl Asleep {
    fn new(ox: &std::process::Child) -> Self {
        let asleep = Self(ox.id());
        assert!(asleep.send("STOP"), "could not stop ox");
        asleep
    }

    fn send(&self, signal: &str) -> bool {
        std::process::Command::new("kill")
            .args(["-s", signal, &self.0.to_string()])
            .status()
            .is_ok_and(|status| status.success())
    }
}

impl Drop for Asleep {
    fn drop(&mut self) {
        self.send("CONT");
    }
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
        &["run", "tail.txt", "--executor", "slurm", "-vv"],
        "deux",
        &SHORT_LEASE,
    );
    assert!(
        fake.wait_for(|| fake.log("deux").contains(TAKEN_OVER)),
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
        &["run", "tail.txt", "--executor", "slurm", "-vv"],
        "deux",
        &SHORT_LEASE,
    );
    assert!(
        fake.wait_for(|| fake.log("deux").contains(TAKEN_OVER)),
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

/// A run may look at a job it takes over long after the job read its inputs:
/// with one slot, once the job before it has ended. What changed in between is
/// not what the result was computed from, so the result is not cached (#95).
#[test]
fn a_job_taken_over_is_not_cached_under_an_input_that_changed_since_it_ran() {
    let fake = mixed(
        r#"[rule.a]
output = ["a.txt"]
priority = 1
shell = "echo a > a.txt"
[rule.b]
input = ["b.in"]
output = ["b.txt"]
shell = "cat b.in > b.txt"
[rule.tail]
input = ["a.txt", "b.txt"]
output = ["tail.txt"]
executor = "local"
shell = "cat a.txt b.txt > tail.txt"
"#,
    );
    fake.write("b.in", "one\n");
    killed_mixed_run(&fake, &["tail.txt", "-j", "2"], 2);
    let jobs = fake.submissions();

    let mut second = fake.spawn_env(
        &["run", "tail.txt", "--executor", "slurm", "-j", "1", "-vv"],
        "deux",
        &SHORT_LEASE,
    );
    assert!(
        fake.wait_for(|| fake.log("deux").contains(TAKEN_OVER)),
        "the second run did not take 'a' over: {}",
        fake.log("deux")
    );
    // 'b' runs to its end while the run still waits for 'a'.
    fake.run_job(jobs["b"]);
    fake.write("b.in", "two\n");
    fake.run_job(jobs["a"]);
    assert!(
        ended(&mut second, "the second run").success(),
        "{}",
        fake.log("deux")
    );
    assert_eq!(fake.sbatch_calls(), 2, "a job was submitted twice");
    assert_eq!(
        std::fs::read_to_string(fake.at("b.txt")).unwrap(),
        "one\n",
        "the job did not read its input before it changed"
    );
    let said = fake.log("deux");
    assert!(
        said.contains("not caching job b: input b.in changed while it ran"),
        "{said}"
    );
    assert!(!said.contains("not caching job a"), "{said}");

    let plan = fake.output(&["plan", "tail.txt", "--json"]);
    let planned: Vec<String> = json(&plan.stdout)["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|job| job["job_id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(planned, ["b", "tail"], "{}", stderr(&plan));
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
        &["run", "tail.txt", "--executor", "slurm", "-vv"],
        "deux",
        &SHORT_LEASE,
    );
    assert!(
        fake.wait_for(|| fake.log("deux").contains(TAKEN_OVER)),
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

/// An `ox` that has read the end of its job puts the job's directory away and
/// its log with the others, then writes the end. Killed in between, it leaves a
/// row that leads to the logs of the whole project: the next run takes the end
/// over and leaves them alone.
#[test]
fn taking_over_a_job_whose_directory_is_gone_keeps_the_logs() {
    let fake = mixed(MIXED_CHAIN);
    killed_mixed_run(&fake, &["tail.txt"], 1);
    let number = fake.submissions()["a"];
    fake.run_job(number);
    fake.write(".oxymake/logs/a.log", "what a said\n");
    fake.write(".oxymake/logs/other.log", "what another job said\n");
    std::fs::remove_dir_all(fake.job_dir("a")).unwrap();
    // The killed session is within its lease for a few seconds more, so the
    // next run waits for it before it takes the job over.
    fake.db()
        .execute_batch(
            "UPDATE jobs SET log_path = '.oxymake/logs/a.log', locked_by = session_id
             WHERE id = 'a';
             UPDATE sessions SET heartbeat_at = unixepoch() + 4;",
        )
        .unwrap();

    let output = fake.output_env(
        &["run", "tail.txt", "--executor", "slurm", "-vv"],
        &SHORT_LEASE,
    );
    let said = stderr(&output);
    assert!(output.status.success(), "{said}");
    assert!(said.contains(TAKEN_OVER), "{said}");
    assert_eq!(fake.sbatch_calls(), 1, "the job was submitted again");
    assert_eq!(fake.statuses()["a"], "completed");
    for (log, text) in [("a", "what a said\n"), ("other", "what another job said\n")] {
        let path = fake.at(&format!(".oxymake/logs/{log}.log"));
        assert_eq!(
            std::fs::read_to_string(&path).unwrap_or_default(),
            text,
            "the log of {log} is gone"
        );
    }
}

/// Two SLURM jobs that wait for nothing, and a local rule that reads both.
const TWO_THEN_LOCAL: &str = r#"[rule.a]
output = ["a.txt"]
shell = "echo a > a.txt"
[rule.b]
output = ["b.txt"]
shell = "echo b > b.txt"
[rule.tail]
input = ["a.txt", "b.txt"]
output = ["tail.txt"]
executor = "local"
shell = "cat a.txt b.txt > tail.txt"
"#;

/// Two jobs are queued when their `ox` dies. The next run has one slot: it
/// takes one job over, is interrupted, and cancels that one. It says that the
/// other is still with SLURM, and the run after it takes that one over.
#[test]
fn an_interrupted_run_leaves_the_jobs_it_had_not_come_to() {
    let fake = mixed(TWO_THEN_LOCAL);
    killed_mixed_run(&fake, &["tail.txt", "-j", "3"], 2);
    let jobs = fake.submissions();
    let run = |name: &str, slots: &str| {
        let command = ["run", "tail.txt", "--executor", "slurm", "-vv", "-j", slots];
        fake.spawn_env(&command, name, &SHORT_LEASE)
    };

    let mut second = run("deux", "1");
    assert!(
        fake.wait_for(|| fake.log("deux").contains(TAKEN_OVER)),
        "the second run took nothing over: {}",
        fake.log("deux")
    );
    interrupt(&second);
    let status = ended(&mut second, "the interrupted run");
    let said = fake.log("deux");
    assert_eq!(status.code(), Some(130), "{said}");
    let (cancelled, left): (Vec<_>, Vec<_>) = jobs
        .iter()
        .partition(|(_, number)| fake.is_cancelled(*number));
    assert_eq!((cancelled.len(), left.len()), (1, 1), "{jobs:?} {said}");
    assert!(said.contains("1 job(s) may still be with SLURM"), "{said}");

    let (job, number) = left[0];
    let mut third = run("trois", "3");
    assert!(
        fake.wait_for(|| fake.sbatch_calls() == 3 && fake.submissions().len() == 2),
        "the cancelled job was not submitted again: {}",
        fake.log("trois")
    );
    assert!(
        fake.wait_for(|| fake.log("trois").contains(TAKEN_OVER)),
        "the job left in the queue was not taken over: {}",
        fake.log("trois")
    );
    assert_eq!(fake.submissions()[job], *number, "{}", fake.log("trois"));
    for number in fake.submissions().values() {
        fake.run_job(number);
    }
    assert!(
        ended(&mut third, "the third run").success(),
        "{}",
        fake.log("trois")
    );
    assert_eq!(fake.sbatch_calls(), 3, "a job was submitted twice");
}

/// `--forcerun` submits a job whose outputs are up to date, and its `ox` dies.
/// The next run waits for it all the same: SLURM is about to write them again.
#[test]
fn a_forced_job_left_with_slurm_is_waited_for() {
    let fake = mixed(MIXED_CHAIN);
    fake.flag("auto_run", true);
    let output = fake.output_env(&["run", "tail.txt", "--executor", "slurm"], &SHORT_LEASE);
    assert!(output.status.success(), "{}", stderr(&output));
    fake.flag("auto_run", false);
    let forced = ["run", "tail.txt", "--forcerun", "a", "--executor", "slurm"];
    let mut run = fake.spawn_env(&forced, "un", &SHORT_LEASE);
    let again = FIRST_ID + 1;
    assert!(
        fake.wait_for(|| fake.submissions().get("a") == Some(&again)),
        "the forced job was not recorded: {}",
        fake.log("un")
    );
    run.kill().unwrap();
    run.wait().unwrap();

    let mut second = fake.spawn_env(
        &["run", "tail.txt", "--executor", "slurm", "-vv"],
        "deux",
        &SHORT_LEASE,
    );
    assert!(
        fake.wait_for(|| fake.log("deux").contains(TAKEN_OVER)),
        "the second run did not wait for the job SLURM has: {}",
        fake.log("deux")
    );
    fake.run_job(again);
    assert!(
        ended(&mut second, "the second run").success(),
        "{}",
        fake.log("deux")
    );
    assert_eq!(fake.sbatch_calls(), 2, "the job was submitted again");
    assert_eq!(fake.statuses()["a"], "completed");
}

/// The rule became `local` while SLURM has its job. This host does not run it
/// beside the one in the queue: both would write the same file.
#[test]
fn a_job_slurm_has_does_not_run_on_this_host_too() {
    let fake = mixed(MIXED_CHAIN);
    killed_mixed_run(&fake, &["tail.txt"], 1);
    let local = MIXED_CHAIN.replace(
        "output = [\"a.txt\"]\n",
        "output = [\"a.txt\"]\nexecutor = \"local\"\n",
    );
    fake.write("Oxymakefile.toml", &workflow(None, &local));

    let output = fake.output_env(&["run", "tail.txt", "--executor", "slurm"], &SHORT_LEASE);
    let said = stderr(&output);
    assert!(!output.status.success(), "{said}");
    assert!(said.contains("still with SLURM: a."), "{said}");
    assert!(!fake.at("a.txt").exists(), "the job ran here");
}

/// The number of a job means nothing at another address: a run that submits
/// there would wait for a job of someone else, and `ox cancel` would cancel it.
#[test]
fn a_run_at_another_address_takes_nothing_over() {
    let fake = mixed(MIXED_CHAIN);
    killed_mixed_run(&fake, &["tail.txt"], 1);
    let left = fake.submission_row("a");

    let elsewhere = "http://127.0.0.1:9";
    let output = fake.output_env(
        &[
            "run",
            "tail.txt",
            "--executor",
            "slurm",
            "--slurm-api",
            elsewhere,
        ],
        &SHORT_LEASE,
    );
    let said = stderr(&output);
    assert!(!output.status.success(), "{said}");
    assert!(
        said.contains("(a), submitted through sbatch") && said.contains(elsewhere),
        "{said}"
    );
    assert_eq!(fake.submission_row("a"), left, "the row was moved: {said}");
}

/// The next run starts while the first is alive and its job not submitted yet,
/// so it has nothing to compare then. When the first dies, what it left with
/// SLURM is compared before it is taken over: the rule has changed in between,
/// and the two jobs would write the same file. What the run says to do about
/// it reaches that job.
#[test]
fn a_job_submitted_since_the_run_started_is_compared_before_it_is_taken_over() {
    let fake = mixed(GATED_LOCAL);
    let run = ["run", "a.txt", "--executor", "slurm"];
    let mut first = fake.spawn_env(&run, "un", &SHORT_LEASE);
    held_at_its_local_rule(&fake);
    let first_run = fake.run_of("a");
    // The new `a` also reads what `late` writes, which keeps the second run
    // from claiming it before the first has submitted its own.
    let changed = GATED_LOCAL.replace(
        r#"input = ["seed.txt"]"#,
        r#"input = ["seed.txt", "late.txt"]"#,
    ) + r#"[rule.late]
output = ["late.txt"]
executor = "local"
shell = "until [ -e go_on ]; do sleep 0.1; done; echo late > late.txt"
"#;
    fake.write("Oxymakefile.toml", &workflow(None, &changed));
    let mut second = fake.spawn_env(&run, "deux", &SHORT_LEASE);
    assert!(
        fake.wait_for(|| fake.run_of("a") != first_run),
        "the second run never registered its jobs: {}",
        fake.log("deux")
    );

    fake.write("go", "");
    fake.kill_after_submission(&mut first, 1);
    fake.write("go_on", "");
    let jobs = fake.submissions();
    let status = ended(&mut second, "the second run");
    let said = fake.log("deux");
    assert_eq!(status.code(), Some(1), "{said}");
    assert!(
        said.contains(&format!("still with SLURM (job {})", jobs["a"]))
            && said.contains("its rule has changed since it was submitted"),
        "{said}"
    );
    assert_eq!(fake.sbatch_calls(), 1, "a job was submitted beside it");
    assert_eq!(
        fake.state(jobs["a"]),
        "PENDING",
        "the job was not left alone"
    );

    let output = fake.output(&["cancel", "a"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(fake.is_cancelled(jobs["a"]), "{}", fake.state(jobs["a"]));
}

/// `--forcerun` submits a job whose outputs are up to date. Its row says so
/// and names it for as long as SLURM has it, like that of any other.
#[test]
fn a_forced_job_is_recorded_while_slurm_has_it() {
    let fake = mixed(MIXED_CHAIN);
    fake.flag("auto_run", true);
    let output = fake.output_env(&["run", "tail.txt", "--executor", "slurm"], &SHORT_LEASE);
    assert!(output.status.success(), "{}", stderr(&output));
    fake.flag("auto_run", false);

    let mut run = fake.spawn_env(
        &["run", "tail.txt", "--executor", "slurm", "--forcerun", "a"],
        "un",
        &SHORT_LEASE,
    );
    let again = FIRST_ID + 1;
    assert!(
        fake.wait_for(|| fake.submissions().get("a") == Some(&again)),
        "the forced job was not recorded: {}",
        fake.log("un")
    );
    assert_eq!(fake.statuses()["a"], "running");
    fake.run_job(again);
    assert!(
        ended(&mut run, "the forced run").success(),
        "{}",
        fake.log("un")
    );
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

/// SLURM has completed the job, and the `ox` waiting for it has yet to ask.
/// There is nothing left to cancel: the row must not say otherwise when the run
/// succeeds.
#[test]
fn a_job_slurm_has_completed_is_not_cancelled() {
    let fake = mixed(MIXED_ONE);
    let mut run = fake.spawn_env(&["run", "a.txt", "--executor", "slurm"], "un", &[]);
    // It asks about the job again and again, and does nothing else by then:
    // stopped, it holds no lock.
    assert!(
        fake.wait_for(|| fake.calls("sacct").len() >= 2),
        "the run did not ask about its job: {}",
        fake.log("un")
    );
    let asleep = Asleep::new(&run);
    fake.run_job(FIRST_ID);

    let output = fake.output(&["cancel", "a"]);
    drop(asleep);
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("a: SLURM has completed it"),
        "{}",
        stderr(&output)
    );
    assert!(
        fake.calls("scancel").is_empty(),
        "{:?}",
        fake.calls("scancel")
    );
    assert!(
        ended(&mut run, "the mixed run").success(),
        "{}",
        fake.log("un")
    );
    assert_eq!(fake.statuses()["a"], "completed");
}

/// With one slot, the second job waits for the first to end. Cancelled there,
/// it was never with SLURM, and the `ox` that would have submitted it goes on
/// with the first.
#[test]
fn cancelling_a_job_that_waits_for_a_slot_leaves_the_run_alone() {
    let fake = mixed(MIXED_TWO);
    let mut run = fake.spawn_env(
        &["run", "a.txt", "b.txt", "--executor", "slurm", "-j", "1"],
        "un",
        &SHORT_LEASE,
    );
    assert!(
        fake.wait_for(|| fake.submissions().len() == 1),
        "no job was submitted: {}",
        fake.log("un")
    );
    let jobs = fake.submissions();
    let (submitted, waiting) = match jobs.contains_key("a") {
        true => ("a", "b"),
        false => ("b", "a"),
    };

    let output = fake.output(&["cancel", waiting]);
    assert!(output.status.success(), "{}", stderr(&output));
    let said = String::from_utf8_lossy(&output.stdout).to_string();
    assert!(
        said.contains(&format!("{waiting}: had not started")),
        "{said}"
    );

    fake.run_job(jobs[submitted]);
    let status = ended(&mut run, "the mixed run");
    assert_eq!(status.code(), Some(1), "{}", fake.log("un"));
    let statuses = fake.statuses();
    assert_eq!(statuses[submitted], "completed");
    assert_eq!(statuses[waiting], "cancelled");
    assert_eq!(fake.sbatch_calls(), 1, "the cancelled job was submitted");
}

/// Two slots, and one submission at a time: the second job is claimed and
/// waits its turn. Cancelled there it is cancelled alone, whether its turn
/// comes before the command or after it.
#[test]
fn cancelling_a_job_that_waits_its_turn_leaves_the_run_alone() {
    let fake = mixed(MIXED_TWO);
    fake.flag("hold", true);
    let mut run = fake.spawn_env(
        &["run", "a.txt", "b.txt", "--executor", "slurm", "-j", "4"],
        "un",
        &SHORT_LEASE,
    );
    assert!(
        fake.wait_for(|| {
            let statuses = fake.statuses();
            let claimed = |job| statuses.get(job).is_some_and(|status| status == "running");
            fake.sbatch_calls() == 1 && claimed("a") && claimed("b")
        }),
        "no submission was under way: {}",
        fake.log("un")
    );
    let (submitted, waiting) = match fake.calls("sbatch")[0].ends_with("/a/job.sh") {
        true => ("a", "b"),
        false => ("b", "a"),
    };

    let mut cancel = fake.spawn(&["cancel", waiting], "annule");
    fake.flag("release", true);
    assert!(
        ended(&mut cancel, "ox cancel").success(),
        "{}",
        fake.log("annule")
    );
    assert!(
        fake.wait_for(|| fake.submissions().contains_key(submitted)),
        "the other job was not recorded: {}",
        fake.log("un")
    );
    fake.run_job(fake.submissions()[submitted]);
    let status = ended(&mut run, "the mixed run");
    assert_eq!(status.code(), Some(1), "{}", fake.log("un"));
    let statuses = fake.statuses();
    assert_eq!(statuses[submitted], "completed");
    assert_eq!(statuses[waiting], "cancelled");
    if let Some(number) = fake.submissions().get(waiting) {
        assert!(fake.is_cancelled(number), "{}", fake.state(number));
    }
}

/// A job cancelled while it waits for another one does not run when that one
/// ends. The hold is for the runs of that moment: asked for again, it runs.
#[test]
fn a_job_cancelled_before_its_turn_is_not_submitted() {
    let fake = mixed(GATED_LOCAL);
    let mut run = fake.spawn_env(&["run", "a.txt", "--executor", "slurm"], "un", &SHORT_LEASE);
    held_at_its_local_rule(&fake);
    let output = fake.output(&["cancel", "a"]);
    assert!(output.status.success(), "{}", stderr(&output));

    fake.write("go", "");
    let status = ended(&mut run, "the mixed run");
    assert_eq!(status.code(), Some(1), "{}", fake.log("un"));
    assert_eq!(fake.sbatch_calls(), 0, "the cancelled job was submitted");
    let statuses = fake.statuses();
    assert_eq!(statuses["seed"], "completed");
    assert_eq!(statuses["a"], "cancelled");

    fake.flag("auto_run", true);
    let output = fake.output(&["run", "a.txt", "--executor", "slurm", "--follow"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fake.statuses()["a"], "completed");
}

/// SLURM took the node back for another job, which decided nothing about this
/// one: its rule asks for three attempts, and it gets the second.
#[test]
fn a_preempted_job_is_tried_again() {
    let fake = mixed(MIXED_RETRIED);
    let mut run = fake.spawn_env(&["run", "a.txt", "--executor", "slurm"], "un", &SHORT_LEASE);
    assert!(
        fake.wait_for(|| fake.submissions().len() == 1),
        "the job was never submitted: {}",
        fake.log("un")
    );
    fake.set_state(FIRST_ID, "PREEMPTED");
    let again = FIRST_ID + 1;
    assert!(
        fake.wait_for(|| fake.submissions().get("a") == Some(&again)),
        "the preempted job was not submitted again: {}",
        fake.log("un")
    );
    assert_eq!(fake.statuses()["a"], "running", "SLURM has the job");
    fake.run_job(again);
    assert!(
        ended(&mut run, "the mixed run").success(),
        "{}",
        fake.log("un")
    );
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

/// SLURM still has the job of an `ox` that died: it is queued there, and
/// `ox status` does not call it abandoned.
#[test]
fn the_queued_job_of_a_dead_ox_is_said_to_be_queued() {
    let fake = mixed(MIXED_CHAIN);
    killed_mixed_run(&fake, &["tail.txt"], 1);
    let number = fake.submissions()["a"].to_string();
    // Its lease is over.
    fake.db()
        .execute_batch("UPDATE sessions SET heartbeat_at = 0")
        .unwrap();

    let status = json(&fake.output(&["status", "--json"]).stdout);
    assert_eq!(status["jobs"]["orphaned"], 0, "{status}");
    assert_eq!(status["jobs"]["pending"], 2, "{status}");
    let pending = |rule: &str| -> serde_json::Value {
        status["pending_jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|job| job["name"] == rule)
            .unwrap_or_else(|| panic!("no {rule} in {status}"))
            .clone()
    };
    assert_eq!(pending("a")["submission_id"], number, "{status}");
    assert_eq!(
        pending("tail")["waiting_for_orphaned"],
        serde_json::json!([]),
        "{status}"
    );
    let output = fake.output(&["status"]);
    let said = String::from_utf8_lossy(&output.stdout).to_string();
    assert!(
        said.contains(&format!("queued as SLURM job {number}")),
        "{said}"
    );
}

/// Before any job has ended, each unit of a mixed run names what runs it.
#[test]
fn status_tells_the_local_job_of_a_live_run_from_those_of_slurm() {
    let fake = mixed(GATED_LOCAL);
    let mut run = fake.spawn_env(&["run", "a.txt", "--executor", "slurm"], "un", &[]);
    let executor = |rule: &str| -> serde_json::Value {
        let status = json(&fake.output(&["status", "--json", "--units"]).stdout);
        let units = status["units"].as_array().unwrap().clone();
        units.iter().find(|unit| unit["rule"] == rule).unwrap()["executor"].clone()
    };
    held_at_its_local_rule(&fake);
    assert_eq!(executor("seed"), "local");
    fake.write("go", "");
    assert!(
        fake.wait_for(|| fake.submissions().len() == 1),
        "the job was never submitted: {}",
        fake.log("un")
    );
    assert_eq!(executor("a"), "slurm");
    fake.run_job(FIRST_ID);
    assert!(
        ended(&mut run, "the mixed run").success(),
        "{}",
        fake.log("un")
    );
}

/// A later run registers the jobs of a living one as its own, which leaves
/// the first without a row. Another command does not close it for all that.
#[test]
fn a_command_does_not_close_the_run_of_a_living_ox() {
    let fake = mixed(GATED_LOCAL);
    let run = ["run", "a.txt", "--executor", "slurm"];
    let mut first = fake.spawn_env(&run, "un", &[]);
    held_at_its_local_rule(&fake);
    let first_run = fake.run_of("a");
    let mut second = fake.spawn_env(&run, "deux", &[]);
    assert!(
        fake.wait_for(|| fake.run_of("a") != first_run),
        "the second run never registered its jobs: {}",
        fake.log("deux")
    );

    let output = fake.output(&["status"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let (completed_at, _, _) = fake.run_row(&first_run);
    assert_eq!(completed_at, None, "status closed the run of a living ox");

    fake.write("go", "");
    assert!(
        fake.wait_for(|| fake.submissions().len() == 1),
        "the job was never submitted: {}",
        fake.log("un")
    );
    fake.run_job(FIRST_ID);
    assert!(
        ended(&mut first, "the first run").success(),
        "{}",
        fake.log("un")
    );
    assert!(
        ended(&mut second, "the second run").success(),
        "{}",
        fake.log("deux")
    );
    let (completed_at, succeeded, _) = fake.run_row(&first_run);
    assert!(completed_at.is_some(), "the first run did not close itself");
    assert_eq!(succeeded, Some(2));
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
    let mut peer = fake.spawn_env(
        &["run", "tail.txt", "--executor", "slurm", "-vv"],
        "deux",
        &[],
    );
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
        !peer_said.contains(TAKEN_OVER),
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

/// The machine slept for longer than the lease while `sbatch` had the job, and
/// a peer took the job over. The number that comes back is cancelled, not
/// written over the peer's.
#[test]
fn a_job_a_peer_took_over_meanwhile_is_cancelled() {
    let fake = mixed(MIXED_ONE);
    fake.flag("hold_answer", true);
    let mut run = fake.spawn_env(&["run", "a.txt", "--executor", "slurm"], "un", &[]);
    assert!(
        fake.wait_for(|| fake.state(FIRST_ID).trim() == "PENDING"),
        "SLURM never had the job: {}",
        fake.log("un")
    );
    taken_by_a_peer(&fake, "a");
    fake.flag("release", true);

    let status = ended(&mut run, "the run");
    assert!(!status.success(), "{}", fake.log("un"));
    assert!(fake.is_cancelled(FIRST_ID), "{}", fake.state(FIRST_ID));
    assert_eq!(fake.submission_row("a").0, None, "{}", fake.log("un"));
    assert_eq!(fake.statuses()["a"], "running", "the peer has it");
}

/// The same for a job that still waited its turn: it is not submitted at all.
#[test]
fn a_job_a_peer_took_over_before_its_turn_is_not_submitted() {
    let fake = mixed(MIXED_TWO);
    fake.flag("hold", true);
    let mut run = fake.spawn_env(
        &["run", "a.txt", "b.txt", "--executor", "slurm", "-j", "3"],
        "un",
        &[],
    );
    let claimed = || {
        let statuses = fake.statuses();
        ["a", "b"]
            .iter()
            .all(|job| statuses.get(*job).is_some_and(|s| s == "running"))
    };
    assert!(
        fake.wait_for(|| fake.sbatch_calls() == 1 && claimed()),
        "no submission was under way: {}",
        fake.log("un")
    );
    let waiting = if fake.calls("sbatch")[0].contains("/a/job.sh") {
        "b"
    } else {
        "a"
    };
    taken_by_a_peer(&fake, waiting);
    fake.flag("auto_run", true);
    fake.flag("release", true);

    let status = ended(&mut run, "the run");
    let said = fake.log("un");
    assert!(!status.success(), "{said}");
    assert!(
        said.contains(&format!("another ox took job '{waiting}' over")),
        "{said}"
    );
    assert_eq!(fake.sbatch_calls(), 1, "{said}");
}

/// Ctrl+C: the run cancels the SLURM jobs it has in flight and says so. It asks
/// SLURM once: the grace period, here none, is for the processes of this host.
#[test]
fn an_interrupted_mixed_run_cancels_its_slurm_jobs() {
    let fake = mixed(MIXED_ONE);
    let no_grace = [SHORT_LEASE[0], ("OX_SHUTDOWN_GRACE_SECS", "0")];
    let mut run = fake.spawn_env(&["run", "a.txt", "--executor", "slurm"], "un", &no_grace);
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
    let orders = fake.calls("scancel");
    assert_eq!(orders.len(), 1, "{orders:?}");
    // And it says so, rather than leave the job unaccounted for.
    let said = fake.log("un");
    assert!(said.contains("cancel"), "{said}");
}

/// Ctrl+C while a submission is under way: the job `sbatch` has is cancelled
/// once SLURM has numbered it, and those that wait their turn are not
/// submitted.
#[test]
fn an_interrupted_run_submits_nothing_more() {
    let fake = mixed(MIXED_THREE);
    fake.flag("hold", true);
    let mut run = fake.spawn_env(
        &[
            "run",
            "a.txt",
            "b.txt",
            "c.txt",
            "--executor",
            "slurm",
            "-j",
            "4",
        ],
        "un",
        &SHORT_LEASE,
    );
    let with_status = |wanted: &str| {
        let statuses = fake.statuses();
        statuses.values().filter(|status| *status == wanted).count()
    };
    assert!(
        fake.wait_for(|| fake.sbatch_calls() == 1 && with_status("running") == 3),
        "no submission was under way: {}",
        fake.log("un")
    );
    interrupt(&run);
    assert!(
        fake.wait_for(|| with_status("cancelled") == 3),
        "the interruption was not recorded: {:?} {}",
        fake.statuses(),
        fake.log("un")
    );
    fake.flag("release", true);

    let status = ended(&mut run, "the interrupted run");
    assert_eq!(status.code(), Some(130), "{}", fake.log("un"));
    assert_eq!(fake.sbatch_calls(), 1, "a job was submitted after Ctrl+C");
    assert!(fake.is_cancelled(FIRST_ID), "{}", fake.state(FIRST_ID));
    assert_eq!(with_status("cancelled"), 3, "{:?}", fake.statuses());
}

/// Ctrl+C in a terminal reaches every process `ox` runs there. `sbatch` is
/// left to finish: SLURM may already have the job, and only its number
/// cancels it.
#[test]
fn a_ctrl_c_during_a_submission_cancels_its_job() {
    let fake = mixed(MIXED_ONE);
    fake.flag("hold_answer", true);
    let mut run = fake.spawn_in_terminal(&["run", "a.txt", "--executor", "slurm"], "un");
    assert!(
        fake.wait_for(|| fake.state(FIRST_ID) == "PENDING"),
        "SLURM never had the job: {}",
        fake.log("un")
    );
    ctrl_c(&run);
    assert!(
        fake.wait_for(|| fake.log("un").contains("Interrupted")),
        "{}",
        fake.log("un")
    );
    fake.flag("release", true);

    let status = ended(&mut run, "the interrupted run");
    assert_eq!(status.code(), Some(130), "{}", fake.log("un"));
    assert!(fake.is_cancelled(FIRST_ID), "{}", fake.state(FIRST_ID));
    assert_eq!(fake.statuses()["a"], "cancelled", "{:?}", fake.statuses());
}

/// A second Ctrl+C leaves at once and takes `sbatch` along: nothing submits a
/// job once `ox` is gone, and the run says that SLURM may have one.
#[test]
fn a_second_ctrl_c_stops_sbatch_too() {
    let fake = mixed(MIXED_ONE);
    fake.flag("hold", true);
    let mut run = fake.spawn_in_terminal(&["run", "a.txt", "--executor", "slurm"], "un");
    assert!(
        fake.wait_for(|| fake.sbatch_calls() == 1),
        "the job was never submitted: {}",
        fake.log("un")
    );
    ctrl_c(&run);
    assert!(
        fake.wait_for(|| fake.log("un").contains("Interrupted")),
        "{}",
        fake.log("un")
    );
    assert!(fake.sbatch_runs(), "the first Ctrl+C stopped sbatch");
    ctrl_c(&run);

    let status = ended(&mut run, "the interrupted run");
    let said = fake.log("un");
    assert_eq!(status.code(), Some(130), "{said}");
    assert!(said.contains("a submission was cut short"), "{said}");
    assert!(fake.wait_for(|| !fake.sbatch_runs()), "sbatch outlived ox");
    assert_eq!(fake.statuses()["a"], "cancelled", "{:?}", fake.statuses());
}

/// Ctrl+C while SLURM does not answer, and again to leave at once: the job
/// could not be cancelled. The run says so, and the row still leads to it.
#[test]
fn a_job_an_interruption_could_not_cancel_stays_recorded() {
    let fake = mixed(MIXED_ONE);
    let mut run = fake.spawn_env(&["run", "a.txt", "--executor", "slurm"], "un", &SHORT_LEASE);
    assert!(
        fake.wait_for(|| fake.submissions().len() == 1),
        "the job was never submitted: {}",
        fake.log("un")
    );
    let job = fake.submissions()["a"];
    fake.flag("down", true);
    interrupt(&run);
    assert!(
        fake.wait_for(|| fake
            .log("un")
            .contains(&format!("SLURM job {job} was not cancelled"))),
        "{}",
        fake.log("un")
    );
    interrupt(&run);
    let status = ended(&mut run, "the interrupted run");
    let said = fake.log("un");
    assert_eq!(status.code(), Some(130), "{said}");
    assert!(said.contains("1 job(s) may still be with SLURM"), "{said}");
    assert!(!said.contains("a submission was cut short"), "{said}");

    fake.flag("down", false);
    let output = fake.output(&["status"]);
    let said = String::from_utf8_lossy(&output.stdout).to_string();
    assert!(
        said.contains(&format!("queued as SLURM job {job}")),
        "{said}"
    );
    let output = fake.output(&["cancel", "a"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(fake.is_cancelled(job), "{}", fake.state(job));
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
retries = 1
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
    // task.
    let before = fake.sbatch_calls();
    let mut second = fake.spawn_env(
        &["run", "tail.txt", "--executor", "slurm", "-vv", "-j", "2"],
        "deux",
        &SHORT_LEASE,
    );
    assert!(
        fake.wait_for(|| {
            let said = fake.log("deux");
            tasks
                .iter()
                .all(|task| said.contains(&format!("SLURM job {task} from an earlier run")))
        }),
        "the run did not take the tasks of the array over: {} (rows {:?})",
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
