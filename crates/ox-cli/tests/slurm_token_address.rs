//! Issue #70: the command a workflow file gives for a slurmrestd token is not
//! sent to another server.
//!
//! A project may hold several workflow files, each naming its own `api_url`
//! and its own `token_cmd`. `ox status`, `ox cancel` and `ox run` read every
//! run of the project, whichever file is on the command line, so the token of
//! one cluster used to be offered to the other.
#![cfg(unix)]

use std::fs;
use std::path::Path;
use std::time::Duration;

use assert_cmd::Command;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const API: &str = "slurm/v0.0.44";
const ENV_TOKEN: &str = "jwt-from-the-environment";

/// A workflow that submits one rule through `address`, with its own token.
fn workflow(rule: &str, address: &str) -> String {
    format!(
        "ox_version = \"0.1\"\n\
         [executor.slurm]\n\
         api_url = \"{address}\"\n\
         token_cmd = \"echo token-{rule}\"\n\
         poll_interval = 1\n\
         [rule.{rule}]\n\
         output = [\"{rule}.out\"]\n\
         shell = \"touch {rule}.out\"\n"
    )
}

/// A slurmrestd that accepts one submission and keeps the job running, so the
/// `ox` process that submitted it ends while the job is still with SLURM.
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
    Mock::given(method("DELETE"))
        .and(path(format!("/{API}/job/{job_id}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&server)
        .await;
    server
}

/// Every token `server` was offered when asked about its job, in order.
async fn tokens_asking(server: &MockServer, job_id: u32) -> Vec<String> {
    requests(server, job_id, "GET").await
}

/// Every token it was offered when told to cancel its job.
async fn tokens_cancelling(server: &MockServer, job_id: u32) -> Vec<String> {
    requests(server, job_id, "DELETE").await
}

/// Which tokens, not how many times each: a command may ask twice.
async fn requests(server: &MockServer, job_id: u32, verb: &str) -> Vec<String> {
    let asked = format!("/{API}/job/{job_id}");
    server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .filter(|request| request.url.path() == asked && request.method.as_str() == verb)
        .map(|request| {
            request
                .headers
                .get("X-SLURM-USER-TOKEN")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .to_string()
        })
        .collect::<std::collections::BTreeSet<String>>()
        .into_iter()
        .collect()
}

/// Run `ox` in `project`, with `SLURM_JWT` set only when `jwt` says so.
fn ox(project: &Path, args: &[&str], jwt: Option<&str>) -> std::process::Output {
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
}

fn printed(output: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// Two servers, two workflow files, one job with each: the state every test
/// here starts from.
async fn two_clusters() -> (tempfile::TempDir, MockServer, MockServer) {
    let theirs = server(42).await;
    let ours = server(43).await;
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path();
    fs::write(
        project.join("theirs.toml"),
        workflow("theirs", &theirs.uri()),
    )
    .unwrap();
    fs::write(project.join("ours.toml"), workflow("ours", &ours.uri())).unwrap();
    for file in ["theirs.toml", "ours.toml"] {
        let submitted = ox(project, &["run", "-f", file, "--executor", "slurm"], None);
        assert!(submitted.status.success(), "{}", printed(&submitted));
    }
    (dir, theirs, ours)
}

/// Each file reads its own address and leaves the other alone, and the
/// address it cannot read is named.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_token_command_is_not_sent_to_the_address_of_another_file() {
    let (dir, theirs, ours) = two_clusters().await;
    let project = dir.path();

    // Submission alone asks neither server about a job.
    assert!(tokens_asking(&theirs, 42).await.is_empty());
    assert!(tokens_asking(&ours, 43).await.is_empty());

    let status = ox(project, &["status", "-f", "ours.toml"], None);
    let said = printed(&status);
    assert!(
        tokens_asking(&theirs, 42).await.is_empty(),
        "the token of another file reached the server: {said}"
    );
    assert_eq!(
        tokens_asking(&ours, 43).await,
        vec!["token-ours".to_string()],
        "the run at this file's own address was not read: {said}"
    );
    assert!(
        said.contains(&theirs.uri()),
        "nothing named the address that could not be read: {said}"
    );

    // The mirror: the other file reads the other address, and names this one.
    let status = ox(project, &["status", "-f", "theirs.toml"], None);
    let said = printed(&status);
    assert_eq!(
        tokens_asking(&theirs, 42).await,
        vec!["token-theirs".to_string()],
        "{said}"
    );
    assert_eq!(
        tokens_asking(&ours, 43).await,
        vec!["token-ours".to_string()],
        "the token of another file reached the server: {said}"
    );
    assert!(said.contains(&ours.uri()), "{said}");

    // With `SLURM_JWT` set, the other address is read again — with the
    // environment's token, never the other file's.
    let status = ox(project, &["status", "-f", "ours.toml"], Some(ENV_TOKEN));
    let said = printed(&status);
    assert!(status.status.success(), "{said}");
    assert_eq!(
        tokens_asking(&theirs, 42).await,
        vec![ENV_TOKEN.to_string(), "token-theirs".to_string()],
        "{said}"
    );
}

/// `ox cancel` never records as cancelled a job SLURM was not asked to
/// cancel: that job is still running and its submission ID is the only way
/// back to it. The jobs at the other addresses are cancelled all the same,
/// and the command ends in an error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_never_records_a_job_it_could_not_ask_slurm_to_cancel() {
    let (dir, theirs, ours) = two_clusters().await;
    let project = dir.path();

    // Naming only the job at the address it holds no token for: nothing is
    // cancelled anywhere, and both rows still lead back to SLURM.
    let cancel = ox(project, &["cancel", "-f", "ours.toml", "theirs"], None);
    let said = printed(&cancel);
    assert!(!cancel.status.success(), "{said}");
    assert!(said.contains(&theirs.uri()), "{said}");
    assert!(
        tokens_cancelling(&theirs, 42).await.is_empty(),
        "a cancellation reached the address it holds no token for: {said}"
    );
    assert_eq!(in_flight(project), vec!["ours", "theirs"], "{said}");

    // The whole selection: the job at this file's own address is cancelled,
    // the other keeps its row, and the command still ends in an error.
    let cancel = ox(project, &["cancel", "-f", "ours.toml"], None);
    let said = printed(&cancel);
    assert!(!cancel.status.success(), "{said}");
    assert!(said.contains(&theirs.uri()), "{said}");
    assert_eq!(
        tokens_cancelling(&ours, 43).await,
        vec!["token-ours".to_string()],
        "the job at this file's own address was not cancelled: {said}"
    );
    assert!(
        tokens_cancelling(&theirs, 42).await.is_empty(),
        "a cancellation reached the address it holds no token for: {said}"
    );
    assert_eq!(in_flight(project), vec!["theirs"], "{said}");

    // With the file that names that address, the cancellation goes through.
    let cancel = ox(project, &["cancel", "-f", "theirs.toml"], None);
    let said = printed(&cancel);
    assert!(cancel.status.success(), "{said}");
    assert_eq!(
        tokens_cancelling(&theirs, 42).await,
        vec!["token-theirs".to_string()],
        "{said}"
    );
    assert!(in_flight(project).is_empty(), "{said}");
}

/// The jobs state.db still has as pending or running, by name.
fn in_flight(project: &Path) -> Vec<String> {
    let db = rusqlite::Connection::open(project.join(".oxymake/state.db")).unwrap();
    let mut statement = db
        .prepare("SELECT id FROM jobs WHERE status IN ('pending','running') ORDER BY id")
        .unwrap();
    statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}
