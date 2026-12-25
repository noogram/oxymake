//! Issue #70: the command a workflow file gives for a slurmrestd token is not
//! sent to another server.
//!
//! A project may hold several workflow files, each naming its own `api_url`
//! and its own `token_cmd`. `ox status`, `ox cancel` and `ox run` read every
//! run of the project, whichever file is on the command line, so the token of
//! one cluster used to be offered to the other.
#![cfg(unix)]

use std::fs;
use std::time::Duration;

use assert_cmd::Command;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const API: &str = "slurm/v0.0.44";

/// A workflow that submits one rule through `address`, with its own token.
fn workflow(rule: &str, address: &str, token: &str) -> String {
    format!(
        "ox_version = \"0.1\"\n\
         [executor.slurm]\n\
         api_url = \"{address}\"\n\
         token_cmd = \"echo {token}\"\n\
         poll_interval = 1\n\
         [rule.{rule}]\n\
         output = [\"{rule}.out\"]\n\
         shell = \"touch {rule}.out\"\n"
    )
}

/// A slurmrestd that accepts one submission and keeps the job running, so the
/// `ox` process that submitted it may end while the job is with SLURM.
async fn server(job_id: u32) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(format!("/{API}/nodes")))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"nodes":[{"name":"n1","state":["idle"]}]})),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(format!("/{API}/job/submit")))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"job_id": job_id})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/{API}/job/{job_id}")))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(
                serde_json::json!({"jobs":[{"job_id":job_id,"job_state":["RUNNING"]}]}),
            ),
        )
        .mount(&server)
        .await;
    server
}

/// Every token `server` was offered when asked about a job, in order.
async fn tokens_received(server: &MockServer, job_id: u32) -> Vec<String> {
    let asked = format!("/{API}/job/{job_id}");
    server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .filter(|request| request.url.path() == asked)
        .map(|request| {
            request
                .headers
                .get("X-SLURM-USER-TOKEN")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .to_string()
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_token_command_is_not_sent_to_the_address_of_another_file() {
    let theirs = server(42).await;
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path();
    fs::write(
        project.join("theirs.toml"),
        workflow("theirs", &theirs.uri(), "token-theirs"),
    )
    .unwrap();
    // The other file names another server, and a command that authenticates
    // to it alone. The server itself need not exist: nothing may be sent to
    // it here either.
    fs::write(
        project.join("ours.toml"),
        workflow("ours", "http://127.0.0.1:1", "token-ours"),
    )
    .unwrap();

    let ox = |args: &[&str], jwt: Option<&str>| {
        let mut command = Command::cargo_bin("ox").unwrap();
        command
            .args(args)
            .current_dir(project)
            .env_remove("SLURM_JWT")
            .timeout(Duration::from_secs(60));
        if let Some(jwt) = jwt {
            command.env("SLURM_JWT", jwt);
        }
        command.output().unwrap()
    };

    // One job is with the first server, submitted with that file's token.
    let submitted = ox(&["run", "-f", "theirs.toml", "--executor", "slurm"], None);
    assert!(
        submitted.status.success(),
        "{}",
        String::from_utf8_lossy(&submitted.stderr)
    );

    // `ox status` with the other file must not offer that file's token to the
    // server holding the job, and must say which address it could not read.
    let status = ox(&["status", "-f", "ours.toml"], None);
    let printed = format!(
        "{}{}",
        String::from_utf8_lossy(&status.stdout),
        String::from_utf8_lossy(&status.stderr)
    );
    assert_eq!(
        tokens_received(&theirs, 42).await,
        Vec::<String>::new(),
        "the token of another file reached the server: {printed}"
    );
    assert!(
        printed.contains(&theirs.uri()),
        "nothing named the address that could not be read: {printed}"
    );

    // With `SLURM_JWT` set, the run is read again — with the environment's
    // token, never the other file's.
    let status = ox(
        &["status", "-f", "ours.toml"],
        Some("jwt-from-the-environment"),
    );
    let printed = format!(
        "{}{}",
        String::from_utf8_lossy(&status.stdout),
        String::from_utf8_lossy(&status.stderr)
    );
    assert!(
        status.status.success(),
        "ox status failed with SLURM_JWT set: {printed}"
    );
    assert_eq!(
        tokens_received(&theirs, 42).await,
        vec!["jwt-from-the-environment".to_string()],
        "{printed}"
    );
}
