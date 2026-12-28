//! `ox_plan` of `ox serve --mcp` says what `ox run` would run (#98).
//!
//! Each test speaks the JSON-RPC protocol of the server on its standard input
//! and output, as an agent does, and compares what it answers with what the
//! project actually holds.

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::time::Duration;

use serde_json::{Value, json};
use tempfile::TempDir;

/// Three jobs, two of them in a chain, so one changed source gives a cache
/// miss, an upstream rebuild and a job that stays cached in the same plan.
const WORKFLOW: &str = r#"ox_version = "0.1"

[rule.mid]
input = ["src.txt"]
output = ["mid.txt"]
shell = "cat {input} > {output}"

[rule.out]
input = ["mid.txt"]
output = ["out.txt"]
shell = "tr a-z A-Z < {input} > {output}"

[rule.side]
output = ["side.txt"]
shell = "echo side > {output}"
"#;

const TARGETS: [&str; 2] = ["out.txt", "side.txt"];

/// No answer may take longer than this; a server that stops answering fails
/// the test instead of holding it open.
const REPLY: Duration = Duration::from_secs(60);

fn ox_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_ox"))
}

/// A project with the workflow above and its one source file. `config` is the
/// directory every command reads the user-global configuration from, so the
/// one on this machine cannot decide what the tests observe.
struct Project {
    dir: TempDir,
    config: TempDir,
}

impl Project {
    fn new() -> Self {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("Oxymakefile.toml"), WORKFLOW).unwrap();
        std::fs::write(dir.path().join("src.txt"), "first\n").unwrap();
        Self {
            dir,
            config: TempDir::new().unwrap(),
        }
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(ox_binary());
        command
            .current_dir(self.path())
            .env("XDG_CONFIG_HOME", self.config.path())
            .env_remove("OX_CACHE_VALIDATION")
            .args(args);
        command
    }

    /// Build everything, so the cache holds a result for all three jobs.
    fn run(&self) {
        let mut args = vec!["run"];
        args.extend_from_slice(&TARGETS);
        let output = self.command(&args).output().unwrap();
        assert!(output.status.success(), "ox run: {output:?}");
    }

    /// The jobs `ox plan --json` says would run, with their reasons.
    fn plan(&self) -> Vec<(String, Value)> {
        let mut args = vec!["plan", "--json"];
        args.extend_from_slice(&TARGETS);
        let output = self.command(&args).output().unwrap();
        assert!(output.status.success(), "ox plan: {output:?}");
        let plan: Value = serde_json::from_slice(&output.stdout).unwrap();
        plan["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|job| {
                (
                    job["job_id"].as_str().unwrap().to_string(),
                    job["reason"].clone(),
                )
            })
            .collect()
    }

    /// Change the source, with a content of another length so no comparison
    /// of size and modification time can take it for the one before.
    fn change_source(&self) {
        std::fs::write(
            self.path().join("src.txt"),
            "a much longer second content\n",
        )
        .unwrap();
    }
}

/// One `ox serve --mcp`, spoken to over its standard input and output.
struct Server {
    child: Child,
    stdin: ChildStdin,
    lines: Receiver<String>,
    next_id: u64,
}

impl Server {
    /// Start a server from `cwd`, serving `workdir` when one is given.
    fn start(project: &Project, cwd: &Path, workdir: Option<&str>) -> Self {
        let mut command = Command::new(ox_binary());
        command
            .current_dir(cwd)
            .env("XDG_CONFIG_HOME", project.config.path())
            .env_remove("OX_CACHE_VALIDATION")
            .args(["serve", "--mcp", "--log-level", "quiet"]);
        if let Some(workdir) = workdir {
            command.args(["--workdir", workdir]);
        }
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (sender, lines) = channel();
        // Reading in a thread is what makes the time limit real: the test
        // waits on the channel, not on a pipe that may never be written to.
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        let mut server = Self {
            child,
            stdin,
            lines,
            next_id: 1,
        };
        server.request(
            "initialize",
            json!({"protocolVersion": "2024-11-05", "capabilities": {}}),
        );
        server
    }

    /// Send one request and read its answer, or fail.
    fn request(&mut self, method: &str, params: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        let request = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        writeln!(self.stdin, "{request}").unwrap();
        self.stdin.flush().unwrap();
        match self.lines.recv_timeout(REPLY) {
            Ok(line) => {
                let response: Value = serde_json::from_str(&line).unwrap();
                assert_eq!(response["id"], id, "{line}");
                response["result"].clone()
            }
            Err(RecvTimeoutError::Timeout) => panic!("{method} got no answer in {REPLY:?}"),
            Err(RecvTimeoutError::Disconnected) => panic!("{method}: the server stopped"),
        }
    }

    /// Call `ox_plan` and read the document it answers with.
    fn plan(&mut self, args: Value) -> Value {
        let mut arguments = json!({"targets": TARGETS});
        for (key, value) in args.as_object().into_iter().flatten() {
            arguments[key] = value.clone();
        }
        let result = self.request(
            "tools/call",
            json!({"name": "ox_plan", "arguments": arguments}),
        );
        serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The nodes of a plan as `(id, status, reason)`, sorted by name: the order
/// the server gives them in is the graph's, which this does not test.
fn sorted_nodes(plan: &Value) -> Vec<(String, String, Value)> {
    let mut nodes = nodes(plan);
    nodes.sort_by(|left, right| left.0.cmp(&right.0));
    nodes
}

/// The nodes of a plan as `(id, status, reason)`, in the order they are given.
fn nodes(plan: &Value) -> Vec<(String, String, Value)> {
    plan["nodes"]
        .as_array()
        .unwrap_or_else(|| panic!("no nodes: {plan}"))
        .iter()
        .map(|node| {
            (
                node["id"].as_str().unwrap().to_string(),
                node["status"].as_str().unwrap().to_string(),
                node["reason"].clone(),
            )
        })
        .collect()
}

#[test]
fn a_project_that_never_ran_has_every_job_to_run_with_its_reason() {
    let project = Project::new();
    let mut server = Server::start(&project, project.path(), None);
    let plan = server.plan(json!({}));
    assert_eq!(plan["total_nodes"], 3, "{plan}");
    assert_eq!(plan["to_run"], 3, "{plan}");
    assert_eq!(plan["cached"], 0, "{plan}");
    for (id, status, reason) in nodes(&plan) {
        assert_eq!(status, "to_run", "{id}: {plan}");
        assert!(reason.is_string(), "{id} has no reason: {plan}");
    }
    // A tool an agent reads with leaves a project that never ran as it is.
    assert!(!project.path().join(".oxymake").exists());
}

#[test]
fn after_a_complete_run_nothing_is_left_to_run() {
    let project = Project::new();
    project.run();
    let mut server = Server::start(&project, project.path(), None);
    let plan = server.plan(json!({}));
    assert_eq!(plan["to_run"], 0, "{plan}");
    assert_eq!(plan["cached"], 3, "{plan}");
    for (id, status, reason) in nodes(&plan) {
        assert_eq!(status, "cached", "{id}: {plan}");
        assert!(reason.is_null(), "{id} is cached and has a reason: {plan}");
    }
}

#[test]
fn a_changed_input_gives_the_jobs_and_the_reasons_of_ox_plan() {
    let project = Project::new();
    project.run();
    project.change_source();
    let mut server = Server::start(&project, project.path(), None);
    let plan = server.plan(json!({}));
    let to_run: Vec<(String, Value)> = nodes(&plan)
        .into_iter()
        .filter(|(_, status, _)| status == "to_run")
        .map(|(id, _, reason)| (id, reason))
        .collect();
    assert_eq!(to_run.len(), 2, "{plan}");
    assert_eq!(plan["cached"], 1, "{plan}");
    // The command writes to the cache; stop the server before it does.
    drop(server);
    // The same jobs, in the same order, with the same reasons as the command.
    assert_eq!(to_run, project.plan(), "{plan}");
}

#[test]
fn a_deleted_output_gives_the_reason_of_ox_plan() {
    let project = Project::new();
    project.run();
    std::fs::remove_file(project.path().join("side.txt")).unwrap();
    let mut server = Server::start(&project, project.path(), None);
    let plan = server.plan(json!({}));
    let to_run: Vec<(String, Value)> = nodes(&plan)
        .into_iter()
        .filter(|(_, status, _)| status == "to_run")
        .map(|(id, _, reason)| (id, reason))
        .collect();
    assert_eq!(plan["cached"], 2, "{plan}");
    // A reader cannot write the marker a missing output leaves behind, and
    // must still name the output rather than report no cache entry.
    assert_eq!(
        to_run,
        vec![("side".to_string(), json!("output missing: side.txt"))],
        "{plan}"
    );
    drop(server);
    assert_eq!(to_run, project.plan(), "{plan}");
}

/// `--workdir` is where the server answers from: one it cannot enter stops it,
/// naming the directory, instead of answering about another one.
#[test]
fn a_workdir_the_server_cannot_enter_stops_it() {
    let project = Project::new();
    let missing = project.path().join("not-here");
    let output = project
        .command(&["serve", "--mcp", "--workdir"])
        .arg(&missing)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!output.status.success(), "{output:?}");
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(said.contains("not-here"), "{said}");
}

#[test]
fn rule_keeps_the_jobs_of_the_rules_it_names() {
    let project = Project::new();
    project.run();
    project.change_source();
    let mut server = Server::start(&project, project.path(), None);

    let by_name = server.plan(json!({"rule": "out"}));
    // The decision is made on the whole graph and then filtered: `out` is
    // rebuilt because `mid` is, which only the jobs left out can say.
    assert_eq!(
        nodes(&by_name),
        vec![("out".into(), "to_run".into(), json!("upstream rebuilt"))],
        "{by_name}"
    );
    assert_eq!(by_name["total_nodes"], 1, "{by_name}");
    assert_eq!(by_name["to_run"], 1, "{by_name}");
    assert_eq!(by_name["cached"], 0, "{by_name}");

    let by_expression = server.plan(json!({"rule": "/^(mid|side)$/"}));
    assert_eq!(
        sorted_nodes(&by_expression),
        vec![
            ("mid".into(), "to_run".into(), json!("no cache entry")),
            ("side".into(), "cached".into(), Value::Null),
        ],
        "{by_expression}"
    );
    assert_eq!(by_expression["to_run"], 1, "{by_expression}");
    assert_eq!(by_expression["cached"], 1, "{by_expression}");

    // An expression that does not compile is an error that names it, not a
    // plan with nothing in it.
    let wrong = server.plan(json!({"rule": "/[/"}));
    assert_eq!(wrong["error"]["code"], "INVALID_RULE", "{wrong}");
    assert!(
        wrong["error"]["message"].as_str().unwrap().contains("/[/"),
        "{wrong}"
    );
    assert!(wrong["nodes"].is_null(), "{wrong}");
}

#[test]
fn a_server_started_elsewhere_answers_about_the_directory_it_serves() {
    let project = Project::new();
    project.run();
    let elsewhere = TempDir::new().unwrap();
    let absolute = project.path().to_string_lossy().to_string();
    let mut server = Server::start(&project, elsewhere.path(), Some(&absolute));
    let plan = server.plan(json!({}));
    assert_eq!(plan["cached"], 3, "absolute --workdir: {plan}");
    assert_eq!(plan["to_run"], 0, "absolute --workdir: {plan}");
    drop(server);

    // The same directory, named relative to the one the server starts from.
    let parent = project.path().parent().unwrap().to_path_buf();
    let name = project
        .path()
        .file_name()
        .unwrap()
        .to_string_lossy()
        .to_string();
    let mut server = Server::start(&project, &parent, Some(&name));
    let plan = server.plan(json!({}));
    assert_eq!(plan["cached"], 3, "relative --workdir: {plan}");
    assert_eq!(plan["to_run"], 0, "relative --workdir: {plan}");
}
