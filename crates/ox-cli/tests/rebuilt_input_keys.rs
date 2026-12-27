//! Cache records must describe the inputs consumed after an upstream rebuild.
use assert_cmd::Command;
use serde_json::Value;
use std::{fs, path::Path, time::Duration};

const WORKFLOW: &str = r#"ox_version = "0.1"
[config]
greeting = "hello"
[rule.first]
input = ["input"]
output = ["first"]
shell = "echo {config.greeting} > first; cat input >> first"
[rule.second]
input = ["first"]
output = ["second"]
shell = "cat first > second"
"#;

fn checkout(root: &Path) {
    fs::create_dir_all(root).unwrap();
    fs::write(root.join("Oxymakefile.toml"), WORKFLOW).unwrap();
    fs::write(root.join("input"), "data\n").unwrap();
}

fn run(root: &Path, remote: Option<&Path>, greeting: &str) {
    let mut cmd = Command::cargo_bin("ox").unwrap();
    cmd.current_dir(root)
        .args(["run", "second", "--set"])
        .arg(format!("greeting={greeting}"))
        .timeout(Duration::from_secs(30));
    if let Some(remote) = remote {
        cmd.arg("--cache-remote").arg(remote);
    }
    cmd.assert().success();
    let expected = format!("{greeting}\ndata\n");
    for name in ["first", "second"] {
        assert_eq!(fs::read(root.join(name)).unwrap(), expected.as_bytes());
    }
}

fn consumer_records(root: &Path) -> Vec<(String, Value, String)> {
    let db = rusqlite::Connection::open(root.join(".oxymake/cache/cache.db")).unwrap();
    let mut query = db
        .prepare(
            "SELECT e.cache_key, e.input_hashes_json, o.content_hash
             FROM cache_entries e JOIN output_records o USING (cache_key)
             WHERE o.path = 'second' ORDER BY e.cache_key",
        )
        .unwrap();
    query
        .query_map([], |row| {
            let provenance: String = row.get(1)?;
            Ok((
                row.get(0)?,
                serde_json::from_str(&provenance).unwrap(),
                row.get(2)?,
            ))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn rebuilt_input_keys(remote_enabled: bool) {
    let temp = tempfile::tempdir().unwrap();
    let a = temp.path().join("writer");
    let reference = temp.path().join("reference");
    let remote_dir = temp.path().join("remote");
    let remote = remote_enabled.then_some(remote_dir.as_path());
    checkout(&a);
    checkout(&reference);
    run(&a, remote, "hello");
    let initial = consumer_records(&a);
    assert_eq!(initial.len(), 1);
    run(&a, remote, "bye");
    // A cold execution has no pre-rebuild input memo. Its key must agree with
    // the rebuilt execution, and provenance is checked against literal bytes.
    run(&reference, None, "bye");
    let expected = consumer_records(&reference);
    assert_eq!(expected.len(), 1);
    let input_hash = blake3::hash(b"bye\ndata\n").to_hex().to_string();
    assert_eq!(expected[0].1, serde_json::json!([["first", input_hash]]));
    assert_eq!(expected[0].2, input_hash);
    let rebuilt = consumer_records(&a);
    assert!(
        rebuilt.contains(&expected[0]),
        "rebuilt: {rebuilt:?}; expected: {expected:?}"
    );
    assert!(
        rebuilt.contains(&initial[0]),
        "old computation was overwritten"
    );
    // Revisit the original computation in the same checkout. Remote hits may
    // rewrite intermediates here too, and must refresh the input memo.
    run(&a, remote, "hello");
    assert!(consumer_records(&a).contains(&initial[0]));

    if let Some(remote) = remote {
        for record in [&initial[0], &expected[0]] {
            let key = &record.0;
            let path = remote
                .join("entries")
                .join(&key[..2])
                .join(format!("{key}.json"));
            let entry: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
            assert_eq!(entry["cache_key"], *key);
            assert_eq!(entry["provenance"]["input_hashes"], record.1);
            assert_eq!(entry["outputs"][0]["content_hash"], record.2);
        }
        for greeting in ["hello", "bye"] {
            let fresh = temp.path().join(format!("fresh-{greeting}"));
            checkout(&fresh);
            run(&fresh, Some(remote), greeting);
            assert_eq!(consumer_records(&fresh).len(), 1);
        }
    }
}

#[test]
fn local_record_uses_rebuilt_input_hash() {
    rebuilt_input_keys(false);
}

#[test]
fn remote_record_uses_rebuilt_input_hash_and_restores_coherent_chain() {
    rebuilt_input_keys(true);
}

// ---------------------------------------------------------------------------
// An input that changes while its job runs (#95)
// ---------------------------------------------------------------------------

/// A rule whose command says when it started and then waits for `go`, so the
/// test can change its input while the job holds.
const HELD: &str = r#"ox_version = "0.1"
[rule.copy]
input = ["in.txt"]
output = ["out.txt"]
shell = "touch started; for i in $(seq 1 2000); do [ -f go ] && break; sleep 0.01; done; cp in.txt out.txt"
"#;

/// Start a run of `HELD` and wait until its job is running.
fn held_run(root: &Path) -> std::process::Child {
    let binary = assert_cmd::cargo::cargo_bin("ox");
    let mut child = std::process::Command::new(&binary)
        .args(["run", "out.txt"])
        .current_dir(root)
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    for _ in 0..2000 {
        if root.join("started").exists() {
            return child;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    // Reaped here: the run is the test's and nothing else will wait for it.
    let _ = child.kill();
    let _ = child.wait();
    panic!("the job never started");
}

/// Run `HELD` again, with `go` already there, and say whether the job was
/// computed instead of being called cached.
fn ran_again(root: &Path) -> bool {
    fs::remove_file(root.join("started")).unwrap();
    Command::cargo_bin("ox")
        .unwrap()
        .current_dir(root)
        .args(["run", "out.txt"])
        .timeout(Duration::from_secs(60))
        .assert()
        .success();
    root.join("started").exists()
}

/// The sequence of #95. A job's input changes while the job runs, so its result
/// was computed from content the cache key does not name. Nothing is recorded,
/// the run says which input changed, and the next run computes the job again
/// instead of calling it cached and keeping an output that was never computed
/// from the input it names.
#[test]
fn an_input_that_changed_while_its_job_ran_is_not_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("Oxymakefile.toml"), HELD).unwrap();
    fs::write(root.join("in.txt"), "one\n").unwrap();

    let child = held_run(root);
    fs::write(root.join("in.txt"), "two\n").unwrap();
    fs::write(root.join("go"), "").unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    // The command read the input as it stood when it ran.
    assert_eq!(fs::read_to_string(root.join("out.txt")).unwrap(), "two\n");
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(
        said.contains("not caching job") && said.contains("in.txt"),
        "the run said nothing about the input that changed: {said}"
    );
    assert!(ran_again(root), "the job was called cached");
}

/// An input that was only touched holds the same content, so the result is
/// recorded as usual and the next run is a cache hit (#95).
#[test]
fn an_input_that_was_only_touched_costs_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("Oxymakefile.toml"), HELD).unwrap();
    fs::write(root.join("in.txt"), "one\n").unwrap();

    let child = held_run(root);
    fs::write(root.join("in.txt"), "one\n").unwrap();
    fs::write(root.join("go"), "").unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(
        !said.contains("not caching job"),
        "a touched input was taken for a changed one: {said}"
    );
    assert!(!ran_again(root), "the job was computed again for nothing");
}
