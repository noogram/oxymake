//! Issue #70: the SLURM options of a rule, identical through `sbatch` and
//! through `slurmrestd`.
//!
//! Each test drives the real `ox` binary. The CLI path uses a fake SLURM on a
//! private `PATH` whose `sbatch` runs the script at once; the REST path uses a
//! `slurmrestd` mock that records the submission bodies. The scripts and the
//! bodies are then compared field by field.
#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};
use tempfile::TempDir;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Every `ox` call is bounded: a defect of the submission path is a hang.
const LIMIT: Duration = Duration::from_secs(60);

/// Two rules, two accounts, two constraints. The configuration sets an
/// account and a constraint of its own, which every rule overrides. `extra`
/// is further `[executor.slurm]` lines, `extra_flags` included.
fn two_rules(staging: &Path, rest: Option<&str>, extra: &str) -> String {
    let mut toml = String::from("format_version = \"2\"\nox_version = \">=0.7.0\"\n\n");
    toml.push_str("[executor.slurm]\n");
    toml.push_str("poll_interval = 1\n");
    toml.push_str("partition = \"debug\"\n");
    toml.push_str("account = \"site@cpu\"\n");
    if !extra.contains("extra_flags") {
        toml.push_str("extra_flags = [\"--constraint=generic\"]\n");
    }
    toml.push_str(extra);
    toml.push_str(&format!("staging_dir = {:?}\n", staging.to_str().unwrap()));
    if let Some(url) = rest {
        toml.push_str(&format!("api_url = {url:?}\n"));
    }
    toml.push_str(
        r#"
[rule.prep]
output = ["prep.txt"]
resources = { cpu = 2, mem = "512M", time = "0:04:00", constraint = "cpu_only", account = "proj@cpu", hint = "nomultithread" }
shell = "echo prep > prep.txt"

[rule.train]
input = ["prep.txt"]
output = ["train.txt"]
resources = { cpu = 4, mem_mb = 1024, time = "90", constraint = "h100", account = "proj@h100", gpu = 2 }
shell = "cp prep.txt train.txt"
"#,
    );
    toml
}

// --------------------------------------------------------------------------
// A fake SLURM whose sbatch runs the script at once.
// --------------------------------------------------------------------------

struct Fake {
    _dir: TempDir,
    root: PathBuf,
    staging: PathBuf,
    path: std::ffi::OsString,
}

impl Fake {
    fn new(workflow: impl Fn(&Path) -> String) -> Self {
        let dir = TempDir::new().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let bin = root.join("bin");
        let control = root.join("slurm");
        let staging = root.join("staging");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(control.join("jobs")).unwrap();
        fs::write(control.join("next_id"), "1001").unwrap();
        let control = control.display().to_string();
        for (name, body) in [
            ("sbatch", SBATCH),
            ("sacct", SACCT),
            ("squeue", SQUEUE),
            ("scancel", "exit 0\n"),
            ("sinfo", SINFO),
        ] {
            let script = bin.join(name);
            fs::write(&script, format!("#!/bin/bash\nF={control}\n{body}")).unwrap();
            fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
        }
        fs::write(root.join("Oxymakefile.toml"), workflow(&staging)).unwrap();
        let path = std::env::join_paths(
            std::iter::once(bin).chain(std::env::split_paths(&std::env::var_os("PATH").unwrap())),
        )
        .unwrap();
        Self {
            _dir: dir,
            root,
            staging,
            path,
        }
    }

    fn ox(&self, args: &[&str]) -> std::process::Output {
        assert_cmd::Command::new(assert_cmd::cargo::cargo_bin("ox"))
            .current_dir(&self.root)
            .env("PATH", &self.path)
            .args(args)
            .timeout(LIMIT)
            .output()
            .unwrap()
    }

    /// The generated script of the job of `rule`, read from the staging tree.
    fn script(&self, rule: &str) -> String {
        script_of(&self.staging, rule)
    }
}

/// The one `job.sh` under `staging` whose `--job-name` names `rule`.
fn script_of(staging: &Path, rule: &str) -> String {
    let needle = format!("--job-name=ox_{rule}_");
    let mut found = Vec::new();
    let mut stack = vec![staging.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                stack.push(p);
            } else if p.file_name().is_some_and(|n| n == "job.sh") {
                let body = fs::read_to_string(&p).unwrap();
                if body.contains(&needle) {
                    found.push(body);
                }
            }
        }
    }
    assert_eq!(
        found.len(),
        1,
        "expected one script for rule {rule} under {}, found {}",
        staging.display(),
        found.len()
    );
    found.pop().unwrap()
}

/// The `#SBATCH` directives of a script, in order, without the `#SBATCH `.
fn directives(script: &str) -> Vec<String> {
    script
        .lines()
        .filter_map(|l| l.strip_prefix("#SBATCH "))
        .map(str::to_string)
        .collect()
}

/// The value of the single `flag` directive, or `None` when absent. Panics
/// when the script carries the same flag twice: `sbatch` keeps the last one,
/// so a repeated option is a option list computed twice.
fn directive(script: &str, flag: &str) -> Option<String> {
    let prefix = format!("{flag}=");
    let mut values: Vec<String> = directives(script)
        .into_iter()
        .filter_map(|d| d.strip_prefix(&prefix).map(str::to_string))
        .collect();
    assert!(
        values.len() <= 1,
        "{flag} appears {} times in the script",
        values.len()
    );
    values.pop()
}

// --------------------------------------------------------------------------
// Through sbatch
// --------------------------------------------------------------------------

#[test]
fn sbatch_gets_the_account_and_the_constraint_of_each_rule() {
    let fake = Fake::new(|staging| two_rules(staging, None, ""));
    let out = fake.ox(&["run", "train.txt", "--executor", "slurm", "--no-cache"]);
    assert!(
        out.status.success(),
        "ox run failed: {}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );

    let prep = fake.script("prep");
    assert_eq!(directive(&prep, "--account").as_deref(), Some("proj@cpu"));
    assert_eq!(
        directive(&prep, "--constraint").as_deref(),
        Some("cpu_only"),
        "the rule must win over extra_flags: {prep}"
    );
    assert_eq!(directive(&prep, "--cpus-per-task").as_deref(), Some("2"));
    assert_eq!(directive(&prep, "--mem").as_deref(), Some("512M"));
    assert_eq!(directive(&prep, "--time").as_deref(), Some("00:04:00"));
    assert_eq!(
        directive(&prep, "--hint").as_deref(),
        Some("nomultithread"),
        "hint is a documented key: {prep}"
    );
    assert_eq!(directive(&prep, "--partition").as_deref(), Some("debug"));

    let train = fake.script("train");
    assert_eq!(directive(&train, "--account").as_deref(), Some("proj@h100"));
    assert_eq!(directive(&train, "--constraint").as_deref(), Some("h100"));
    assert_eq!(directive(&train, "--cpus-per-task").as_deref(), Some("4"));
    assert_eq!(directive(&train, "--mem").as_deref(), Some("1024M"));
    assert_eq!(
        directive(&train, "--time").as_deref(),
        Some("01:30:00"),
        "90 is 90 minutes: {train}"
    );
    assert_eq!(directive(&train, "--gpus").as_deref(), Some("2"));
}

#[test]
fn omit_flags_drops_the_memory_on_the_sbatch_path() {
    let fake = Fake::new(|staging| {
        two_rules(
            staging,
            None,
            "omit_flags = [\"--mem\", \"--mem-per-cpu\"]\n",
        )
    });
    let out = fake.ox(&["run", "train.txt", "--executor", "slurm", "--no-cache"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let prep = fake.script("prep");
    assert_eq!(directive(&prep, "--mem"), None, "{prep}");
    assert_eq!(
        directive(&prep, "--cpus-per-task").as_deref(),
        Some("2"),
        "only the omitted option goes: {prep}"
    );
    assert!(
        !String::from_utf8_lossy(&out.stdout).contains("--mem"),
        "an omitted option is silent"
    );
}

// --------------------------------------------------------------------------
// Through slurmrestd
// --------------------------------------------------------------------------

/// A `slurmrestd` that accepts every submission and reports every job
/// complete. Returns the bodies it received, in submission order.
async fn rest_submissions(extra: &str) -> (Vec<Value>, TempDir, PathBuf, String) {
    let server = MockServer::start().await;
    let dir = TempDir::new().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let staging = root.join("staging");
    fs::write(
        root.join("Oxymakefile.toml"),
        two_rules(&staging, Some(&server.uri()), extra),
    )
    .unwrap();

    Mock::given(method("GET"))
        .and(path("/slurm/v0.0.44/nodes"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"nodes": [{"name": "c1", "state": ["idle"]}]})),
        )
        .mount(&server)
        .await;
    let next = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(1001));
    Mock::given(method("POST"))
        .and(path("/slurm/v0.0.44/job/submit"))
        .respond_with(move |_: &wiremock::Request| {
            let id = next.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            ResponseTemplate::new(200).set_body_json(json!({"job_id": id}))
        })
        .mount(&server)
        .await;
    for id in [1001u32, 1002] {
        Mock::given(method("GET"))
            .and(path(format!("/slurm/v0.0.44/job/{id}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "jobs": [{
                    "job_id": id,
                    "job_state": ["COMPLETED"],
                    "exit_code": {"return_code": {"number": 0, "set": true}}
                }]
            })))
            .mount(&server)
            .await;
    }

    let root_for_run = root.clone();
    let output = tokio::task::spawn_blocking(move || {
        assert_cmd::Command::new(assert_cmd::cargo::cargo_bin("ox"))
            .current_dir(&root_for_run)
            .args(["run", "train.txt", "--executor", "slurm", "--no-cache"])
            .timeout(LIMIT)
            .output()
            .unwrap()
    })
    .await
    .unwrap();

    let bodies = server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.url.path().ends_with("/job/submit"))
        .map(|r| serde_json::from_slice::<Value>(&r.body).unwrap())
        .collect();
    let printed = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    (bodies, dir, staging, printed)
}

/// The submission whose job name holds `rule`.
fn submission<'a>(bodies: &'a [Value], rule: &str) -> &'a Value {
    let needle = format!("ox_{rule}_");
    bodies
        .iter()
        .find(|b| {
            b["job"]["name"]
                .as_str()
                .is_some_and(|n| n.starts_with(&needle))
        })
        .unwrap_or_else(|| panic!("no submission for rule {rule} in {bodies:#?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slurmrestd_gets_the_same_options_as_the_script() {
    let (bodies, _dir, staging, _printed) = rest_submissions("").await;
    assert_eq!(bodies.len(), 2, "two jobs were submitted: {bodies:#?}");

    let prep = &submission(&bodies, "prep")["job"];
    assert_eq!(prep["account"], json!("proj@cpu"));
    assert_eq!(prep["constraints"], json!("cpu_only"));
    assert_eq!(prep["partition"], json!("debug"));
    assert_eq!(prep["cpus_per_task"], json!(2));
    assert_eq!(prep["memory_per_node"]["number"], json!(512));
    assert_eq!(prep["memory_per_node"]["set"], json!(true));
    assert_eq!(prep["time_limit"]["number"], json!(4));
    assert_eq!(
        prep["threads_per_core"],
        json!(1),
        "hint = nomultithread has no REST field of its own"
    );

    let train = &submission(&bodies, "train")["job"];
    assert_eq!(train["account"], json!("proj@h100"));
    assert_eq!(train["constraints"], json!("h100"));
    assert_eq!(train["cpus_per_task"], json!(4));
    assert_eq!(train["memory_per_node"]["number"], json!(1024));
    assert_eq!(train["time_limit"]["number"], json!(90));
    assert_eq!(train["tres_per_job"], json!("gres/gpu:2"));

    // The script and the request say the same thing.
    for (rule, fields) in [
        (
            "prep",
            [("--account", "account"), ("--constraint", "constraints")],
        ),
        (
            "train",
            [("--account", "account"), ("--constraint", "constraints")],
        ),
    ] {
        let script = script_of(&staging, rule);
        let job = &submission(&bodies, rule)["job"];
        for (flag, field) in fields {
            assert_eq!(
                directive(&script, flag).as_deref(),
                job[field].as_str(),
                "{rule}: {flag} and {field} disagree"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slurmrestd_says_extra_flags_it_cannot_send() {
    let (_bodies, _dir, _staging, printed) = rest_submissions("").await;
    // `--constraint=generic` of extra_flags is mapped, so it is sent. Nothing
    // is lost here, and the run says nothing about extra_flags.
    assert!(
        !printed.contains("extra_flags"),
        "a mapped extra flag is sent, not reported: {printed}"
    );

    // `--contiguous` has no field: it reaches the script and nothing else.
    // (`--exclusive` had none either until #89 gave it the `shared` field.)
    let (_bodies, _dir, _staging, printed) =
        rest_submissions("extra_flags = [\"--contiguous\"]\n").await;
    let said: Vec<&str> = printed
        .lines()
        .filter(|l| l.contains("extra_flags"))
        .collect();
    assert_eq!(
        said.len(),
        1,
        "one warning per run, naming the entry: {printed}"
    );
    assert!(said[0].contains("--contiguous"), "{printed}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn omit_flags_drops_the_memory_on_the_rest_path() {
    let (bodies, _dir, _staging, _printed) =
        rest_submissions("omit_flags = [\"--mem\", \"--mem-per-cpu\"]\n").await;
    let prep = &submission(&bodies, "prep")["job"];
    assert!(
        prep.get("memory_per_node").is_none(),
        "an omitted option is sent on neither path: {prep:#?}"
    );
    assert_eq!(prep["cpus_per_task"], json!(2));
}

// --------------------------------------------------------------------------
// Warnings and the dry run
// --------------------------------------------------------------------------

/// A workflow with one rule that declares a resource only the local scheduler
/// counts, and one that declares none.
fn with_a_local_resource(staging: &Path) -> String {
    format!(
        r#"format_version = "2"
ox_version = ">=0.7.0"

[executor.slurm]
partition = "debug"
staging_dir = {:?}

[rule.prep]
output = ["prep.txt"]
resources = {{ cpu = 2, api_slots = 1 }}
shell = "echo prep > prep.txt"
"#,
        staging.to_str().unwrap()
    )
}

#[test]
fn a_resource_slurm_does_not_use_is_named_once_with_its_rule() {
    let fake = Fake::new(with_a_local_resource);
    let out = fake.ox(&[
        "run",
        "prep.txt",
        "--executor",
        "slurm",
        "--no-cache",
        "--dry-run",
    ]);
    let printed = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        printed.contains("api_slots") && printed.contains("prep"),
        "the warning names the rule and the key: {printed}"
    );
    assert_eq!(
        printed.matches("api_slots").count(),
        1,
        "one warning per rule and per key: {printed}"
    );
    assert!(
        !printed.contains("cpu'") && !printed.contains("\"cpu\""),
        "a documented key draws no warning: {printed}"
    );
}

/// `exclusive` may come from `[config]`, as the other resources may, and a
/// value it does not take stops the command by name (#89).
#[test]
fn exclusive_may_come_from_the_configuration() {
    let fake = Fake::new(|staging| {
        format!(
            r#"ox_version = "0.1"
[config]
sharing = "user"
[executor.slurm]
staging_dir = {:?}
[rule.whole]
output = ["whole.txt"]
resources = {{ exclusive = "{{config.sharing}}" }}
shell = "echo whole > whole.txt"
"#,
            staging.to_str().unwrap()
        )
    });
    let dry_run = |set: &[&str]| {
        let command = ["run", "whole.txt", "--executor", "slurm", "--dry-run"];
        fake.ox(&[&command[..], set].concat())
    };
    let printed = String::from_utf8_lossy(&dry_run(&[]).stdout).to_string();
    assert!(printed.contains("--exclusive=user"), "{printed}");
    let refused = dry_run(&["--set", "sharing=weekly"]);
    let said = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success(), "{said}");
    assert!(said.contains("weekly") && said.contains("whole"), "{said}");
}

/// A run whose local rules are all cached is not mixed: SLURM is given the
/// whole graph and nothing retries. The dry run says so, as the run does (#90).
#[test]
fn a_dry_run_whose_local_rule_is_cached_says_nothing_retries() {
    let fake = Fake::new(|staging| {
        format!(
            r#"ox_version = "0.1"
[executor.slurm]
staging_dir = {:?}
[rule.prep]
output = ["prep.txt"]
executor = "local"
shell = "echo prep > prep.txt"
[rule.train]
input = ["prep.txt"]
output = ["train.txt"]
retries = 2
shell = "cp prep.txt train.txt"
"#,
            staging.to_str().unwrap()
        )
    });
    let warned = |more: &[&str]| {
        let command = ["run", "train.txt", "--executor", "slurm", "--dry-run"];
        let out = fake.ox(&[&command[..], more].concat());
        assert!(out.status.success(), "{out:?}");
        String::from_utf8_lossy(&out.stderr).contains("rule 'train' asks for 2 retries")
    };
    assert!(
        !warned(&[]),
        "the scheduler retries the jobs of a mixed run"
    );
    assert!(fake.ox(&["run", "prep.txt"]).status.success());
    assert!(warned(&[]), "nothing retries the jobs of a detached run");
    assert!(!warned(&["--forcerun", "prep"]), "'prep' runs again here");
}

#[test]
fn dry_run_shows_the_options_of_each_job() {
    let fake = Fake::new(|staging| two_rules(staging, None, ""));
    let out = fake.ox(&[
        "run",
        "train.txt",
        "--executor",
        "slurm",
        "--no-cache",
        "--dry-run",
    ]);
    let printed = String::from_utf8_lossy(&out.stdout);
    assert!(
        printed.contains("--constraint=cpu_only") && printed.contains("--constraint=h100"),
        "the dry run shows each job's options: {printed}"
    );
    assert!(
        printed.contains("--account=proj@cpu") && printed.contains("--account=proj@h100"),
        "{printed}"
    );
}

#[test]
fn dry_run_json_carries_the_options() {
    let fake = Fake::new(|staging| two_rules(staging, None, ""));
    let out = fake.ox(&[
        "run",
        "train.txt",
        "--executor",
        "slurm",
        "--no-cache",
        "--dry-run",
        "--json",
    ]);
    let printed = String::from_utf8_lossy(&out.stdout);
    let jobs: Vec<Value> = printed
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|v| v["event"] == json!("dry_run_job"))
        .collect();
    assert_eq!(jobs.len(), 2, "two jobs in the dry run: {printed}");
    for body in &jobs {
        let options = body["slurm_options"]
            .as_array()
            .unwrap_or_else(|| panic!("no slurm_options in {body:#?}"));
        let options: Vec<&str> = options.iter().filter_map(Value::as_str).collect();
        assert!(
            options.iter().any(|o| o.starts_with("--account=")),
            "{options:?}"
        );
        assert!(
            options.iter().any(|o| o.starts_with("--constraint=")),
            "{options:?}"
        );
    }
}

// --------------------------------------------------------------------------
// A bad value is refused before anything is submitted
// --------------------------------------------------------------------------

#[test]
fn a_hint_reaches_the_script_and_stops_a_slurmrestd_run() {
    // Every hint `sbatch` takes still reaches `sbatch`.
    let fake = Fake::new(|staging| {
        format!(
            r#"format_version = "2"
ox_version = ">=0.7.0"

[executor.slurm]
staging_dir = {:?}

[rule.prep]
output = ["prep.txt"]
resources = {{ hint = "compute_bound" }}
shell = "echo prep > prep.txt"
"#,
            staging.to_str().unwrap()
        )
    });
    let out = fake.ox(&["run", "prep.txt", "--executor", "slurm", "--no-cache"]);
    let printed = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.status.success(), "{printed}");
    assert_eq!(
        directive(&fake.script("prep"), "--hint").as_deref(),
        Some("compute_bound")
    );

    // `slurmrestd` has no field for it: the run stops before it asks for a
    // connection, which is why the message is about the hint and not about
    // an unreachable endpoint.
    let fake = Fake::new(|staging| {
        format!(
            r#"format_version = "2"
ox_version = ">=0.7.0"

[executor.slurm]
staging_dir = {:?}
api_url = "http://127.0.0.1:1"

[rule.prep]
output = ["prep.txt"]
resources = {{ hint = "compute_bound" }}
shell = "echo prep > prep.txt"
"#,
            staging.to_str().unwrap()
        )
    });
    let out = fake.ox(&["run", "prep.txt", "--executor", "slurm", "--no-cache"]);
    let printed = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !out.status.success(),
        "a hint SLURM has no field for must stop the run: {printed}"
    );
    assert!(
        printed.contains("compute_bound"),
        "the message names the value, not the endpoint: {printed}"
    );
}

#[test]
fn omit_flags_rejects_what_is_not_an_option_name() {
    let fake = Fake::new(|staging| two_rules(staging, None, "omit_flags = [\"mem\"]\n"));
    let out = fake.ox(&["run", "train.txt", "--executor", "slurm", "--no-cache"]);
    let printed = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!out.status.success(), "{printed}");
    assert!(printed.contains("omit_flags"), "{printed}");
}

// --------------------------------------------------------------------------
// The fake SLURM
// --------------------------------------------------------------------------

/// `sbatch --parsable [--dependency=afterok:…] <script>`: queue the job and
/// run it at once, so `ox run` reaches its end without a compute node.
const SBATCH: &str = r#"
echo "sbatch $*" >> "$F/calls"
for argument do script="$argument"; done
id=$(cat "$F/next_id")
echo $((id + 1)) > "$F/next_id"
d="$F/jobs/$id"
mkdir -p "$d"
cp "$script" "$d/script"
printf '%s\n' "$@" > "$d/args"
out=$(sed -n 's/^#SBATCH --output=//p' "$d/script" | head -1)
out=${out#\"}
out=${out%\"}
log="${out//%j/$id}"
echo "$log" > "$d/log"
echo "$id"
mkdir -p "$(dirname "$log")"
date +%s > "$d/start"
bash "$d/script" > "$log" 2>&1
code=$?
echo "$code" > "$d/exit"
date +%s > "$d/end"
if [ "$code" -eq 0 ]; then echo COMPLETED > "$d/state"; else echo FAILED > "$d/state"; fi
exit 0
"#;

/// `sacct -j <ids> --parsable2 --noheader -o <fields>`.
const SACCT: &str = r#"
ids=""
while [ $# -gt 0 ]; do
    case "$1" in -j) ids="$2"; shift 2 ;; *) shift ;; esac
done
IFS=',' read -ra IDS <<< "$ids"
for id in "${IDS[@]}"; do
    d="$F/jobs/$id"
    [ -n "$id" ] && [ -d "$d" ] || continue
    state=$(cat "$d/state" 2> /dev/null || echo RUNNING)
    code=$(cat "$d/exit" 2> /dev/null || echo 0)
    start=$(cat "$d/start" 2> /dev/null || echo Unknown)
    end=$(cat "$d/end" 2> /dev/null || echo Unknown)
    if [ "${SLURM_TIME_FORMAT:-}" != "%s" ]; then
        [ "$start" != Unknown ] && start=2026-06-01T09:00:00
        [ "$end" != Unknown ] && end=2026-06-01T09:00:01
    fi
    echo "$id|$state|$code:0||00:00:01|c1|$start|$end"
done
exit 0
"#;

/// `squeue -j <ids> -h -t all -o <format>`: the fake runs every job at once,
/// so the queue is always empty.
const SQUEUE: &str = r#"
exit 0
"#;

const SINFO: &str = r#"
case "$1" in
    --version) echo "slurm 25.11.8" ;;
    *) echo "c1 1 debug idle" ;;
esac
exit 0
"#;
