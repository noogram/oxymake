//! Integration tests for the OxyMake CLI binary.

use assert_cmd::Command;
use predicates::prelude::PredicateBooleanExt;
use std::fs;
use tempfile::TempDir;

/// Path to the simple fixture Oxymakefile.
fn simple_fixture() -> String {
    let manifest = env!("CARGO_MANIFEST_DIR");
    format!("{}/../../tests/fixtures/simple/Oxymakefile.toml", manifest)
}

/// Create a Command for the `oxymake` binary.
fn ox() -> Command {
    Command::cargo_bin("oxymake").expect("binary should exist")
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn local_benchmark_usage(path: &std::path::Path) -> (f64, f64) {
    let contents = fs::read_to_string(path).expect("benchmark file should be readable");
    let lines: Vec<&str> = contents.lines().collect();
    assert_eq!(
        lines.len(),
        2,
        "benchmark should contain a header and one row"
    );
    assert_eq!(lines[0], "s\th:m:s\tmax_rss\tcpu_time");

    let fields: Vec<&str> = lines[1].split('\t').collect();
    assert_eq!(fields.len(), 4, "benchmark row should keep four columns");
    (
        fields[2].parse().expect("measured RSS"),
        fields[3].parse().expect("measured CPU"),
    )
}

// ---------------------------------------------------------------------------
// Help and version
// ---------------------------------------------------------------------------

#[test]
fn help_shows_usage() {
    ox().arg("--help")
        .assert()
        .success()
        .stdout(predicates::str::contains("OxyMake"));
}

#[test]
fn run_help_does_not_promise_atomic_writes() {
    // Commands write to their final output paths; only post-success
    // finalization uses temp-then-rename. A hard kill can leave a partial file.
    ox().args(["run", "--help"]).assert().success().stdout(
        predicates::str::contains("atomically")
            .not()
            .and(predicates::str::contains("never leaves partial files").not())
            .and(predicates::str::contains("hard kill")),
    );
}

#[test]
fn version_shows_version() {
    ox().arg("--version")
        .assert()
        .success()
        .stdout(predicates::str::contains(env!("CARGO_PKG_VERSION")));
}

fn seed_empty_runs(dir: &std::path::Path, ids: &[&str]) {
    let oxdir = dir.join(".oxymake");
    fs::create_dir_all(&oxdir).unwrap();
    let db = ox_state::db::StateDb::open(&oxdir.join("state.db")).unwrap();
    for id in ids {
        db.begin_run(id, None, 0, None).unwrap();
    }
}

#[test]
fn explicit_run_selectors_are_exact_case_sensitive_keys() {
    let dir = TempDir::new().unwrap();
    let legacy = "legacy-Run-A";
    let canonical = "run-550e8400-e29b-41d4-a716-446655440000";
    let extension = "run-550e8400-e29b-41d4-a716-446655440000-extra";
    seed_empty_runs(
        dir.path(),
        &[legacy, canonical, extension, "prefix-one", "prefix-two"],
    );

    for args in [
        vec!["history", "--run-id", legacy],
        vec!["history", "--run-id", canonical],
        vec!["status", "--run", legacy],
        vec!["status", "--run", canonical],
    ] {
        ox().current_dir(dir.path()).args(args).assert().success();
    }

    for (command, flag, selector) in [
        ("history", "--run-id", "LEGACY-RUN-A"),
        ("history", "--run-id", "legacy-Run"),
        ("history", "--run-id", "run-550e8400"),
        ("history", "--run-id", "prefix-"),
        ("status", "--run", "LEGACY-RUN-A"),
        ("status", "--run", "legacy-Run"),
        ("status", "--run", "run-550e8400"),
        ("status", "--run", "prefix-"),
    ] {
        ox().current_dir(dir.path())
            .args([command, flag, selector])
            .assert()
            .failure()
            .stdout(predicates::str::is_empty())
            .stderr(predicates::str::contains(format!(
                "run '{selector}' not found"
            )));
    }
}

#[test]
fn missing_explicit_run_json_is_one_stderr_diagnostic() {
    let dir = TempDir::new().unwrap();
    seed_empty_runs(dir.path(), &["known-empty"]);

    for (command, flag) in [("history", "--run-id"), ("status", "--run")] {
        let output = ox()
            .current_dir(dir.path())
            .args([command, flag, "Missing-Exact", "--json"])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        let stderr = std::str::from_utf8(&output.stderr).unwrap();
        assert_eq!(stderr.lines().count(), 1, "{stderr:?}");
        let diagnostic: serde_json::Value = serde_json::from_str(stderr).unwrap();
        assert_eq!(diagnostic["error"]["code"], "run_not_found");
        assert_eq!(diagnostic["error"]["selector"], "Missing-Exact");
    }

    ox().current_dir(dir.path())
        .args(["history", "--run-id", "known-empty", "--json"])
        .assert()
        .success()
        .stdout(predicates::str::is_empty());
}

#[test]
fn new_runs_preserve_legacy_rows_and_artifacts_byte_for_byte() {
    let dir = TempDir::new().unwrap();
    let legacy = "run-72860";
    seed_empty_runs(dir.path(), &[legacy]);
    let legacy_event = dir.path().join(format!(".oxymake/events/{legacy}.ndjson"));
    fs::create_dir_all(legacy_event.parent().unwrap()).unwrap();
    let original = b"{\"event\":\"legacy\",\"run_id\":\"run-72860\"}\n";
    fs::write(&legacy_event, original).unwrap();
    let copied = TempDir::new().unwrap();
    fs::create_dir_all(copied.path().join(".oxymake")).unwrap();
    fs::copy(
        dir.path().join(".oxymake/state.db"),
        copied.path().join(".oxymake/state.db"),
    )
    .unwrap();
    ox().current_dir(copied.path())
        .args(["history", "--run-id", legacy, "--json"])
        .assert()
        .success()
        .stdout(predicates::str::is_empty());
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        "[rule.a]\noutput=['out.txt']\nshell='printf new > out.txt'\n",
    )
    .unwrap();

    ox().current_dir(dir.path()).arg("run").assert().success();

    assert_eq!(fs::read(&legacy_event).unwrap(), original);
    let db = ox_state::db::StateDb::open(&dir.path().join(".oxymake/state.db")).unwrap();
    assert!(db.list_runs().unwrap().iter().any(|run| run.id == legacy));
    assert_eq!(db.list_runs().unwrap().len(), 2);
}

/// A `state.db` that cannot be opened is a degraded audit trail, never a
/// failed run. The all-cached fast path is the only writer for a warm run, so
/// it is where this contract is observable: a read-only checkout, a
/// restrictive mode or a restored CI artifact must still let the run succeed.
/// Run identity stays strict — `runs.id` is a primary key and a collision
/// still fails registration (ADR-020).
#[test]
#[cfg(unix)]
fn fully_cached_run_survives_an_unopenable_state_db() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        "[rule.a]\noutput=['out.txt']\nshell='printf warm > out.txt'\n",
    )
    .unwrap();

    // First run populates the cache and the state database.
    ox().current_dir(dir.path()).arg("run").assert().success();

    let db_path = dir.path().join(".oxymake/state.db");
    let restore = fs::metadata(&db_path).unwrap().permissions();
    fs::set_permissions(&db_path, fs::Permissions::from_mode(0o000)).unwrap();

    // Every job is a cache hit, so this takes the fast path and is the only
    // code that would touch state.db for this run.
    let assertion = ox()
        .current_dir(dir.path())
        .arg("run")
        .assert()
        .success()
        .stdout(predicates::str::contains("up-to-date"));

    fs::set_permissions(&db_path, restore).unwrap();
    drop(assertion);

    // The output the cache guaranteed is still in place.
    assert_eq!(
        fs::read_to_string(dir.path().join("out.txt")).unwrap(),
        "warm"
    );
}

/// A read-only `state.db` opens, then refuses the run registration with
/// "attempt to write a readonly database". That is a degraded audit trail like
/// an unopenable database, not a run-identity collision (ADR-020), so neither
/// the all-cached fast path nor the scheduled path may fail on it.
#[test]
#[cfg(unix)]
fn runs_survive_a_read_only_state_db() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        "[rule.a]\noutput=['out.txt']\nshell='printf warm > out.txt'\n",
    )
    .unwrap();
    ox().current_dir(dir.path()).arg("run").assert().success();

    let db_path = dir.path().join(".oxymake/state.db");
    let restore = fs::metadata(&db_path).unwrap().permissions();
    fs::set_permissions(&db_path, fs::Permissions::from_mode(0o444)).unwrap();

    let cached = ox().current_dir(dir.path()).arg("run").output().unwrap();
    // `--forcerun` sends the job through the scheduler.
    let scheduled = ox()
        .current_dir(dir.path())
        .args(["run", "--forcerun", "a"])
        .output()
        .unwrap();

    fs::set_permissions(&db_path, restore).unwrap();

    assert!(
        cached.status.success(),
        "cached run failed: {}",
        String::from_utf8_lossy(&cached.stderr)
    );
    assert!(
        String::from_utf8_lossy(&cached.stdout).contains("up-to-date"),
        "the second run should take the all-cached fast path"
    );
    assert!(
        scheduled.status.success(),
        "scheduled run failed: {}",
        String::from_utf8_lossy(&scheduled.stderr)
    );
    let stderr = String::from_utf8_lossy(&scheduled.stderr);
    assert!(
        stderr.contains("warning"),
        "degradation is reported: {stderr}"
    );
}

/// The scheduled path refuses to start when its event log cannot be created,
/// so an unwritable `.oxymake/events` fails both paths alike, and before the
/// run is recorded: a run that exits 1 must not appear completed in state.db,
/// and no job may have executed.
#[test]
#[cfg(unix)]
fn unwritable_event_dir_fails_both_paths_before_recording_the_run() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        "[rule.a]\noutput=['out.txt']\nshell='printf x >> runs.log; printf warm > out.txt'\n",
    )
    .unwrap();
    ox().current_dir(dir.path()).arg("run").assert().success();

    let events = dir.path().join(".oxymake/events");
    let restore = fs::metadata(&events).unwrap().permissions();
    fs::set_permissions(&events, fs::Permissions::from_mode(0o555)).unwrap();

    let cached = ox().current_dir(dir.path()).arg("run").output().unwrap();
    let scheduled = ox()
        .current_dir(dir.path())
        .args(["run", "--forcerun", "a"])
        .output()
        .unwrap();

    fs::set_permissions(&events, restore).unwrap();

    for (path, output) in [("cached", &cached), ("scheduled", &scheduled)] {
        assert!(!output.status.success(), "{path} run should fail");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("event log"),
            "{path} run names the cause: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let db = ox_state::db::StateDb::open(&dir.path().join(".oxymake/state.db")).unwrap();
    assert_eq!(
        db.list_runs().unwrap().len(),
        1,
        "no failed run is recorded"
    );
    assert_eq!(
        fs::read_to_string(dir.path().join("runs.log")).unwrap(),
        "x",
        "the job did not execute again"
    );
}

/// A completed run records where each artefact was produced and whether its
/// rule opted into cross-platform reuse. The scope column must also make all
/// `any` entries directly enumerable for recall.
#[test]
fn run_records_cache_platform_provenance_and_enumerates_any_entries() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();
    let oxymakefile = base.join("Oxymakefile.toml");
    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.exact]
output = ["exact.txt"]
shell = "printf exact > exact.txt"

[rule.portable]
output = ["portable.txt"]
shell = "printf portable > portable.txt"
cache_platform = "any"
"#,
    )
    .unwrap();

    for target in ["exact.txt", "portable.txt"] {
        ox().args(["run", target, "-f", oxymakefile.to_str().unwrap()])
            .current_dir(base)
            .assert()
            .success();
    }

    let conn = rusqlite::Connection::open(base.join(".oxymake/cache/cache.db")).unwrap();
    let rows: Vec<(String, String)> = conn
        .prepare("SELECT platform, platform_scope FROM cache_entries ORDER BY platform_scope")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();

    let platform = ox_cache::current_platform();
    assert_eq!(
        rows,
        vec![(platform.clone(), "any".into()), (platform, "exact".into())]
    );

    let any_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM cache_entries WHERE platform_scope = 'any'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(any_count, 1);
}

/// A transferred product becomes a trusted leaf even when the producer's raw
/// input is intentionally absent in the consuming tree.
#[test]
fn cache_export_import_continues_without_raw_inputs() {
    let producer = TempDir::new().unwrap();
    let consumer = TempDir::new().unwrap();
    let manifest = producer.path().join("portable-cache.json");
    let workflow = r#"ox_version = "0.1"

[rule.upstream]
input = ["raw.txt"]
output = ["product.txt"]
shell = "printf upstream-ran >> executions.log; cat raw.txt > product.txt"
cache_platform = "any"

[rule.downstream]
input = ["product.txt"]
output = ["final.txt"]
shell = "printf downstream-ran >> executions.log; cat product.txt > final.txt"
"#;
    for root in [producer.path(), consumer.path()] {
        fs::write(root.join("Oxymakefile.toml"), workflow).unwrap();
    }
    fs::write(producer.path().join("raw.txt"), "foreign result\n").unwrap();

    ox().args(["run", "product.txt"])
        .current_dir(producer.path())
        .assert()
        .success();
    ox().args([
        "cache-export",
        "product.txt",
        "--output",
        manifest.to_str().unwrap(),
    ])
    .current_dir(producer.path())
    .assert()
    .success();
    fs::copy(
        producer.path().join("product.txt"),
        consumer.path().join("product.txt"),
    )
    .unwrap();

    fs::write(consumer.path().join("product.txt"), "tampered\n").unwrap();
    ox().args(["cache-import", manifest.to_str().unwrap()])
        .current_dir(consumer.path())
        .assert()
        .failure()
        .stderr(predicates::str::contains("output hash mismatch"));
    fs::copy(
        producer.path().join("product.txt"),
        consumer.path().join("product.txt"),
    )
    .unwrap();

    ox().args(["cache-import", manifest.to_str().unwrap()])
        .current_dir(consumer.path())
        .assert()
        .success();
    assert!(!consumer.path().join("raw.txt").exists());

    ox().args(["run", "final.txt"])
        .current_dir(consumer.path())
        .assert()
        .success();
    assert_eq!(
        fs::read_to_string(consumer.path().join("final.txt")).unwrap(),
        "foreign result\n"
    );
    assert_eq!(
        fs::read_to_string(consumer.path().join("executions.log")).unwrap(),
        "downstream-ran"
    );
}

#[test]
fn adoption_accepts_a_foreign_origin_only_with_any_platform_scope() {
    for scope in ["any", "exact"] {
        let producer = TempDir::new().unwrap();
        let consumer = TempDir::new().unwrap();
        let manifest = producer.path().join("manifest.json");
        let workflow = format!(
            "ox_version=\"0.1\"\n[rule.produce]\noutput=[\"out\"]\nshell=\"echo bytes > out\"\ncache_platform=\"{scope}\"\n"
        );
        for root in [producer.path(), consumer.path()] {
            fs::write(root.join("Oxymakefile.toml"), &workflow).unwrap();
        }
        ox().args(["run", "out"])
            .current_dir(producer.path())
            .assert()
            .success();
        ox().args(["cache-export", "out", "--output"])
            .arg(&manifest)
            .current_dir(producer.path())
            .assert()
            .success();
        let mut value: serde_json::Value =
            serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
        value["entries"][0]["origin_platform"] = "other/arch".into();
        fs::write(&manifest, serde_json::to_vec(&value).unwrap()).unwrap();
        fs::copy(producer.path().join("out"), consumer.path().join("out")).unwrap();
        let imported = ox()
            .arg("cache-import")
            .arg(&manifest)
            .current_dir(consumer.path())
            .timeout(std::time::Duration::from_secs(30))
            .assert();
        if scope == "any" {
            imported.success();
            let db = rusqlite::Connection::open(consumer.path().join(".oxymake/cache/cache.db"))
                .unwrap();
            let attribution: (String, i64) = db
                .query_row("SELECT platform, adopted FROM cache_entries", [], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })
                .unwrap();
            assert_eq!(attribution, ("other/arch".into(), 1));
        } else {
            imported
                .failure()
                .stderr(predicates::str::contains("exact platform scope"));
        }
    }
}

#[test]
fn unsupported_future_adoption_manifest_reports_version_before_body_schema() {
    let dir = TempDir::new().unwrap();
    let manifest = dir.path().join("future.json");
    fs::write(
        &manifest,
        r#"{
  "kind": "oxymake.cache-adoption-manifest",
  "format_version": 2,
  "producer_version": "0.4.0",
  "new_required_field": true
}"#,
    )
    .unwrap();

    ox().args(["cache-import", manifest.to_str().unwrap()])
        .current_dir(dir.path())
        .assert()
        .failure()
        .stderr(predicates::str::contains("format version 2"))
        .stderr(predicates::str::contains("produced by ox 0.4.0"))
        .stderr(predicates::str::contains("upgrade ox on this machine"))
        .stderr(predicates::str::contains("missing field").not());
}

#[test]
fn cache_import_rejects_the_wrong_manifest_kind_before_workflow_loading() {
    let dir = TempDir::new().unwrap();
    let manifest = dir.path().join("other.json");
    fs::write(
        &manifest,
        r#"{
  "kind": "some.other.document",
  "format_version": 1,
  "producer_version": "0.3.0",
  "entries": []
}"#,
    )
    .unwrap();

    ox().args(["cache-import", manifest.to_str().unwrap()])
        .current_dir(dir.path())
        .assert()
        .failure()
        .stderr(predicates::str::contains("not an adoption manifest"));
}

/// A directory remote cache restores a missing output from the shared
/// content-addressed artifact store instead of re-executing the job.
#[test]
fn run_restores_missing_output_from_directory_remote_cache() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();
    let remote = base.join("shared-cache");
    let oxymakefile = base.join("Oxymakefile.toml");
    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.copy]
input = ["input.txt"]
output = ["output.txt"]
shell = "cat {input} > {output}"
"#,
    )
    .unwrap();
    fs::write(base.join("input.txt"), "remote cache contents\n").unwrap();

    ox().args([
        "run",
        "--cache-remote",
        remote.to_str().unwrap(),
        "-f",
        oxymakefile.to_str().unwrap(),
    ])
    .current_dir(base)
    .assert()
    .success();
    assert!(base.join("output.txt").exists());

    fs::remove_file(base.join("output.txt")).unwrap();

    ox().args([
        "run",
        "--cache-remote",
        remote.to_str().unwrap(),
        "-f",
        oxymakefile.to_str().unwrap(),
    ])
    .current_dir(base)
    .assert()
    .success()
    .stdout(predicates::str::contains("1 of 1 job(s) up-to-date"));

    assert_eq!(
        fs::read_to_string(base.join("output.txt")).unwrap(),
        "remote cache contents\n"
    );
}

/// Identical workflow checkouts compute the same key and can restore through
/// the directory blob store when the local SQLite index is also available.
/// The copied index is intentional: DirectoryCache transports blobs only,
/// not the computation-key-to-output manifest.
#[test]
fn directory_remote_cache_hits_from_a_second_identical_checkout() {
    let dir = TempDir::new().unwrap();
    let first = dir.path().join("checkout-a");
    let second = dir.path().join("checkout-b");
    let remote = dir.path().join("shared-blobs");
    fs::create_dir_all(&first).unwrap();
    fs::create_dir_all(&second).unwrap();

    let first_workflow = first.join("Oxymakefile.toml");
    fs::write(
        &first_workflow,
        r#"ox_version = "0.1"

[rule.copy]
input = ["input.txt"]
output = ["output.txt"]
shell = "cat {input} > {output}"
"#,
    )
    .unwrap();
    fs::write(first.join("input.txt"), "portable cache key\n").unwrap();
    fs::copy(&first_workflow, second.join("Oxymakefile.toml")).unwrap();
    fs::copy(first.join("input.txt"), second.join("input.txt")).unwrap();

    ox().args([
        "run",
        "--cache-remote",
        remote.to_str().unwrap(),
        "-f",
        first_workflow.to_str().unwrap(),
    ])
    .current_dir(&first)
    .assert()
    .success()
    .stdout(predicates::str::contains("1 succeeded"));

    let first_cache = first.join(".oxymake/cache");
    let second_cache = second.join(".oxymake/cache");
    fs::create_dir_all(&second_cache).unwrap();
    for file in ["cache.db", "cache.db-wal", "cache.db-shm"] {
        let source = first_cache.join(file);
        if source.exists() {
            fs::copy(source, second_cache.join(file)).unwrap();
        }
    }

    ox().args([
        "run",
        "--cache-remote",
        remote.to_str().unwrap(),
        "-f",
        second.join("Oxymakefile.toml").to_str().unwrap(),
    ])
    .current_dir(&second)
    .assert()
    .success()
    .stdout(predicates::str::contains("1 of 1 job(s) up-to-date"));

    assert_eq!(
        fs::read_to_string(second.join("output.txt")).unwrap(),
        "portable cache key\n"
    );
}

/// The operator handbook must be reachable through both surfaces — `ox guide`
/// (runs the command) and `ox help guide` (clap long help) — and both must
/// carry the stable anchor string from the handbook text.
#[test]
fn guide_and_help_guide_both_print_handbook() {
    const ANCHOR: &str = "OxyMake — operator handbook";

    ox().arg("guide")
        .assert()
        .success()
        .stdout(predicates::str::contains(ANCHOR));

    ox().args(["help", "guide"])
        .assert()
        .success()
        .stdout(predicates::str::contains(ANCHOR));
}

// ---------------------------------------------------------------------------
// Lint
// ---------------------------------------------------------------------------

#[test]
fn lint_valid_oxymakefile() {
    ox().args(["lint", "-f", &simple_fixture()])
        .assert()
        .success()
        .stdout(predicates::str::contains("Oxymakefile is valid"));
}

#[test]
fn lint_accepts_the_documented_schema2_materialize_form() {
    const START: &str = "<!-- schema2-materialize-example-start -->";
    const END: &str = "<!-- schema2-materialize-example-end -->";

    let reference = fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../docs/book/src/reference/format.md"),
    )
    .unwrap();
    let example = reference
        .split_once(START)
        .expect("format reference must retain the schema-2 materialize example")
        .1
        .split_once(END)
        .expect("format reference must close the schema-2 materialize example")
        .0
        .trim()
        .strip_prefix("```toml")
        .and_then(|text| text.strip_suffix("```"))
        .expect("schema-2 materialize example must remain a TOML code block")
        .trim();

    let dir = TempDir::new().unwrap();
    let file = dir.path().join("Oxymakefile.toml");
    fs::write(&file, example).unwrap();

    ox().args(["lint", "-f", file.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicates::str::contains("Oxymakefile is valid"));
}

#[test]
fn lint_invalid_toml() {
    let dir = TempDir::new().unwrap();
    let bad_file = dir.path().join("Oxymakefile.toml");
    fs::write(&bad_file, "this is not [[ valid toml").unwrap();

    ox().args(["lint", "-f", bad_file.to_str().unwrap()])
        .assert()
        .failure()
        .stderr(predicates::str::contains("error"));
}

#[test]
fn lint_missing_file() {
    ox().args(["lint", "-f", "/nonexistent/Oxymakefile.toml"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("cannot read"));
}

#[test]
fn lint_json_valid_outputs_json() {
    let output = ox()
        .args(["lint", "--json", "-f", &simple_fixture()])
        .output()
        .expect("command should run");

    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let parsed: serde_json::Value =
        serde_json::from_str(&stdout).expect("stdout should be valid JSON");
    assert_eq!(parsed["valid"], true);
    assert!(parsed["rule_count"].as_u64().unwrap() > 0);
    assert!(parsed["errors"].as_array().unwrap().is_empty());
    // stderr must be empty — no human text leaked
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.is_empty(),
        "stderr should be empty in JSON mode, got: {stderr}"
    );
}

#[test]
fn lint_json_missing_file_outputs_json() {
    let output = ox()
        .args(["lint", "--json", "-f", "/nonexistent/Oxymakefile.toml"])
        .output()
        .expect("command should run");

    assert!(!output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let parsed: serde_json::Value =
        serde_json::from_str(&stdout).expect("stdout should be valid JSON");
    assert_eq!(parsed["valid"], false);
    assert!(!parsed["errors"].as_array().unwrap().is_empty());
}

/// A `[gate.*]` whose `before` names a rule that does not exist is a
/// validation error (issue #2, verification finding 2): a misspelled rule
/// name must not leave the rule it meant to guard unguarded. The message
/// names the gate and the unknown rule, in human and `--json` output.
#[test]
fn lint_rejects_gate_naming_unknown_rule() {
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("Oxymakefile.toml");
    fs::write(
        &file,
        r#"ox_version = "0.1"
format_version = "1"

[gate.approval]
after = []
before = ["typo_rule"]

[rule.guarded]
input = []
output = ["out.txt"]
shell = "echo RAN > out.txt"
"#,
    )
    .unwrap();

    ox().args(["lint", "-f", file.to_str().unwrap()])
        .assert()
        .failure()
        .stderr(predicates::str::contains(
            "gate `approval` lists unknown rule `typo_rule` in `before`",
        ));

    let output = ox()
        .args(["lint", "--json", "-f", file.to_str().unwrap()])
        .output()
        .expect("command should run");
    assert!(!output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let parsed: serde_json::Value =
        serde_json::from_str(&stdout).expect("stdout should be valid JSON");
    assert_eq!(parsed["valid"], false);
    let errors = parsed["errors"].as_array().unwrap();
    assert_eq!(errors.len(), 1);
    assert!(
        errors[0]
            .as_str()
            .unwrap()
            .contains("gate `approval` lists unknown rule `typo_rule` in `before`"),
        "{errors:?}"
    );
}

/// A well-formed gate produces no warning: the "enforcement is not wired"
/// stopgap warning was removed once gates started to block.
#[test]
fn lint_valid_gate_produces_only_legacy_warning() {
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("Oxymakefile.toml");
    fs::write(
        &file,
        r#"ox_version = "0.1"
format_version = "1"

[gate.approval]
after = []
before = ["guarded"]

[rule.guarded]
input = []
output = ["out.txt"]
shell = "echo RAN > out.txt"
"#,
    )
    .unwrap();

    let output = ox()
        .args(["lint", "--json", "-f", file.to_str().unwrap()])
        .output()
        .expect("command should run");
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let parsed: serde_json::Value =
        serde_json::from_str(&stdout).expect("stdout should be valid JSON");
    assert_eq!(parsed["valid"], true);
    let warnings = parsed["warnings"].as_array().unwrap();
    assert_eq!(warnings.len(), 1);
    assert!(
        warnings[0]
            .as_str()
            .unwrap()
            .contains("no binary requirement is enforced")
    );
    assert!(!stdout.contains("not wired"));
}

/// An Oxymakefile without any `[gate.*]` section produces no gate-related
/// warnings.
#[test]
fn lint_no_gate_warning_without_gates() {
    let output = ox()
        .args(["lint", "--json", "-f", &simple_fixture()])
        .output()
        .expect("command should run");
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let parsed: serde_json::Value =
        serde_json::from_str(&stdout).expect("stdout should be valid JSON");
    let warnings = parsed["warnings"].as_array().unwrap();
    assert_eq!(warnings.len(), 1);
    assert!(
        warnings[0]
            .as_str()
            .unwrap()
            .contains("no binary requirement is enforced")
    );
}

#[test]
fn lint_json_invalid_toml_outputs_json() {
    let dir = TempDir::new().unwrap();
    let bad_file = dir.path().join("Oxymakefile.toml");
    fs::write(&bad_file, "this is not [[ valid toml").unwrap();

    let output = ox()
        .args(["lint", "--json", "-f", bad_file.to_str().unwrap()])
        .output()
        .expect("command should run");

    assert!(!output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let parsed: serde_json::Value =
        serde_json::from_str(&stdout).expect("stdout should be valid JSON");
    assert_eq!(parsed["valid"], false);
    assert!(!parsed["errors"].as_array().unwrap().is_empty());
}

#[test]
fn unresolved_resource_placeholder_fails_lint_dry_run_and_run() {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        r#"[rule.process]
output = ["out.txt"]
shell = "echo {resources.memory} > {output}"
resources = { mem = "8G" }
"#,
    )
    .unwrap();

    let lint = ox()
        .current_dir(dir.path())
        .args(["lint", "--json"])
        .assert()
        .failure()
        .get_output()
        .stdout
        .clone();
    let lint: serde_json::Value = serde_json::from_slice(&lint).unwrap();
    assert_eq!(lint["valid"], false);
    let errors = lint["errors"].as_array().unwrap();
    assert!(errors.iter().any(|error| {
        let error = error.as_str().unwrap();
        error.contains("rule `process`")
            && error.contains("{resources.memory}")
            && error.contains("mem")
    }));

    for args in [
        &["plan", "out.txt"][..],
        &["run", "--dry-run", "out.txt"][..],
        &["run", "out.txt"][..],
    ] {
        ox().current_dir(dir.path())
            .args(args)
            .assert()
            .failure()
            .stderr(
                predicates::str::contains("rule `process`")
                    .and(predicates::str::contains("{resources.memory}"))
                    .and(predicates::str::contains("mem")),
            );
    }
    assert!(!dir.path().join("out.txt").exists());
}

#[test]
fn ordinary_shell_braces_validate_and_execute() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("input.txt"), "first second\n").unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        r#"[rule.process]
input = ["input.txt"]
output = ["out.txt"]
shell = '''awk '{print $1}' input.txt > out.txt; printf '%s\n' "${HOME}" '{"ok":true}' >> out.txt'''
"#,
    )
    .unwrap();

    ox().current_dir(dir.path()).arg("lint").assert().success();
    ox().current_dir(dir.path())
        .args(["run", "out.txt"])
        .assert()
        .success();
    let output = fs::read_to_string(dir.path().join("out.txt")).unwrap();
    assert!(output.starts_with("first\n"), "{output}");
    assert!(output.contains("{\"ok\":true}"), "{output}");
}

/// `--set` may introduce a config key that no `[config]` section declares, and
/// overrides are applied after validation. A static check on `{config.NAME}`
/// would reject this workflow even though it resolves; the resolver checks the
/// key instead, once the override set is complete.
#[test]
fn config_placeholder_supplied_only_by_an_override_resolves() {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        r#"[rule.process]
output = ["out.txt"]
shell = "echo dir={config.outdir} > {output}"
"#,
    )
    .unwrap();

    ox().current_dir(dir.path()).arg("lint").assert().success();
    ox().current_dir(dir.path())
        .args(["run", "out.txt", "--set", "outdir=/tmp"])
        .assert()
        .success();
    assert_eq!(
        fs::read_to_string(dir.path().join("out.txt")).unwrap(),
        "dir=/tmp\n"
    );
}

/// The same placeholder with no declaration and no override is still an error,
/// reported by the resolver before any job runs.
#[test]
fn unknown_config_placeholder_in_a_command_fails_before_execution() {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        r#"[rule.process]
output = ["out.txt"]
shell = "echo dir={config.outdir} > {output}"
"#,
    )
    .unwrap();

    ox().current_dir(dir.path())
        .args(["run", "out.txt"])
        .assert()
        .failure()
        .stderr(
            predicates::str::contains("unknown config key `outdir`")
                .and(predicates::str::contains("--set")),
        );
    assert!(!dir.path().join("out.txt").exists());
}

// ---------------------------------------------------------------------------
// Plan
// ---------------------------------------------------------------------------

#[test]
fn plan_shows_job_count() {
    // The simple fixture has 3 samples (A, B, C) and a process rule,
    // but we need source files to exist for resolve to succeed.
    // Use --level=rules to just show the rule graph instead.
    ox().args(["plan", "--level=rules", "-f", &simple_fixture()])
        .assert()
        .success()
        .stdout(predicates::str::contains("rules"));
}

#[test]
fn plan_with_source_files() {
    let dir = TempDir::new().unwrap();

    // Create Oxymakefile.
    let oxymakefile = dir.path().join("Oxymakefile.toml");
    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[config]
samples = ["A", "B"]

[rule.all]
input = ["results/{sample}.txt"]

[rule.process]
input = ["data/{sample}.csv"]
output = ["results/{sample}.txt"]
shell = "cat {input} | sort > {output}"
"#,
    )
    .unwrap();

    // Create source data files.
    let data_dir = dir.path().join("data");
    fs::create_dir_all(&data_dir).unwrap();
    fs::write(data_dir.join("A.csv"), "data_a").unwrap();
    fs::write(data_dir.join("B.csv"), "data_b").unwrap();

    ox().args(["plan", "-f", oxymakefile.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicates::str::contains("2 jobs"));
}

fn write_two_rule_workflow(base: &std::path::Path) -> std::path::PathBuf {
    let oxymakefile = base.join("Oxymakefile.toml");
    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.a]
output = ["a.txt"]
shell = "printf 'constant\\n' > {output}"

[rule.b]
input = ["a.txt"]
output = ["b.txt"]
shell = "cat {input} > {output}"
"#,
    )
    .unwrap();
    oxymakefile
}

fn run_two_rule_workflow(base: &std::path::Path, oxymakefile: &std::path::Path) -> String {
    let output = ox()
        .args(["run", "b.txt", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .output()
        .expect("run should execute");
    assert!(output.status.success(), "run failed: {output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn planned_jobs(base: &std::path::Path, oxymakefile: &std::path::Path) -> Vec<serde_json::Value> {
    let output = ox()
        .args([
            "plan",
            "b.txt",
            "--json",
            "-f",
            oxymakefile.to_str().unwrap(),
        ])
        .current_dir(base)
        .output()
        .expect("plan should run");
    assert!(output.status.success(), "plan failed: {output:?}");
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    json["jobs"].as_array().unwrap().clone()
}

struct RunObservation {
    started_jobs: Vec<String>,
    succeeded: u64,
    skipped: u64,
}

fn observe_run(base: &std::path::Path, oxymakefile: &std::path::Path) -> RunObservation {
    let output = ox()
        .args([
            "run",
            "b.txt",
            "--json",
            "-f",
            oxymakefile.to_str().unwrap(),
        ])
        .current_dir(base)
        .output()
        .expect("run should execute");
    assert!(output.status.success(), "run failed: {output:?}");
    let events: Vec<serde_json::Value> = output
        .stdout
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .filter_map(|line| serde_json::from_slice::<serde_json::Value>(line).ok())
        .collect();
    let started_jobs = events
        .iter()
        .filter(|event| event["event"] == "job_started")
        .map(|event| event["job_id"].as_str().unwrap().to_owned())
        .collect();
    let completed = events
        .iter()
        .find(|event| event["event"] == "run_completed")
        .unwrap();
    RunObservation {
        started_jobs,
        succeeded: completed["succeeded"].as_u64().unwrap(),
        skipped: completed["skipped"].as_u64().unwrap(),
    }
}

fn job_field(jobs: &[serde_json::Value], field: &str) -> Vec<String> {
    jobs.iter()
        .map(|job| job[field].as_str().unwrap().to_owned())
        .collect()
}

/// A missing intermediate must not make `plan` stop at an existing final output.
#[test]
fn plan_resolves_full_chain_when_intermediate_output_is_missing() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();
    let oxymakefile = write_two_rule_workflow(base);
    assert!(run_two_rule_workflow(base, &oxymakefile).contains("2 succeeded"));

    fs::remove_file(base.join("a.txt")).unwrap();
    let jobs = planned_jobs(base, &oxymakefile);
    assert_eq!(job_field(&jobs, "rule"), ["a", "b"]);
    assert_eq!(
        job_field(&jobs, "reason"),
        ["output missing: a.txt", "upstream rebuilt"]
    );

    let run = observe_run(base, &oxymakefile);
    // Plan is an upper bound: it cannot predict that a rebuild is byte-identical.
    let planned = job_field(&jobs, "job_id");
    assert!(run.started_jobs.iter().all(|id| planned.contains(id)));
    assert_eq!(run.started_jobs, ["a"]);
    assert_eq!((run.succeeded, run.skipped), (1, 1));
}

/// A missing final output selects only its producer when upstream is cached.
#[test]
fn plan_resolves_full_chain_when_final_output_is_missing() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();
    let oxymakefile = write_two_rule_workflow(base);
    assert!(run_two_rule_workflow(base, &oxymakefile).contains("2 succeeded"));

    fs::remove_file(base.join("b.txt")).unwrap();
    let jobs = planned_jobs(base, &oxymakefile);
    assert_eq!(job_field(&jobs, "rule"), ["b"]);
    assert_eq!(job_field(&jobs, "reason"), ["output missing: b.txt"]);

    let run = observe_run(base, &oxymakefile);
    // The plan's upper bound is exact here: no consumer can benefit from an
    // identical producer rebuild (only the final output is missing, or all hit).
    assert_eq!(job_field(&jobs, "job_id"), run.started_jobs);
    assert_eq!((run.succeeded, run.skipped), (1, 1));
}

#[test]
fn plan_reports_no_jobs_when_everything_is_up_to_date() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();
    let oxymakefile = write_two_rule_workflow(base);
    assert!(run_two_rule_workflow(base, &oxymakefile).contains("2 succeeded"));

    let jobs = planned_jobs(base, &oxymakefile);
    assert!(jobs.is_empty());
    let run = observe_run(base, &oxymakefile);
    // The plan's upper bound is exact here: no consumer can benefit from an
    // identical producer rebuild (only the final output is missing, or all hit).
    assert_eq!(job_field(&jobs, "job_id"), run.started_jobs);
    assert_eq!((run.succeeded, run.skipped), (0, 2));
}

/// `ox plan` on an Oxymakefile that carries `source_line` (as the translator
/// emits) and fails with `no rule produces output` must cite the original
/// Snakefile line in its error message — either directly (`Snakefile:N`)
/// or by pointing at the `.escalations.toml` sidecar that records the
/// dropped rule.
#[test]
fn plan_failure_on_translated_oxymakefile_cites_snakefile_line() {
    let dir = TempDir::new().unwrap();
    let oxymakefile = dir.path().join("Oxymakefile.toml");
    // A workflow that requests `results/out.txt` but ships no rule that
    // produces it — mimicking a Snakemake rule the translator dropped.
    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.all]
input = ["results/out.txt"]

[rule.untranslated_stub]
source_line = 42
output = ["unrelated.txt"]
shell = "touch {output}"
"#,
    )
    .unwrap();

    let escalations = dir.path().join("Oxymakefile.toml.escalations.toml");
    fs::write(
        &escalations,
        r#"
[meta]
total_escalations = 1
tier_counts = { mechanical_deferred = 0, assisted = 0, human = 1 }

[[escalation]]
id = "esc-0001"
tier = "Human"
category = "SilentDrop"
severity = "Correctness"
rule_name = "produce_results"
construct = "rule"
source_line = 17
original_code = """
rule produce_results:
    output: "results/out.txt"
    shell: "touch {output}"
"""
"#,
    )
    .unwrap();

    let assert = ox()
        .args(["plan", "-f", oxymakefile.to_str().unwrap()])
        .assert()
        .failure();
    let stderr = String::from_utf8_lossy(&assert.get_output().stderr).into_owned();
    assert!(
        stderr.contains("results/out.txt"),
        "expected the missing path in stderr, got:\n{stderr}"
    );
    assert!(
        stderr.contains("Snakefile:17") || stderr.contains("dropped by translation"),
        "expected a Snakefile line cite or a dropped-by-translation hint in stderr, got:\n{stderr}"
    );
}

// ---------------------------------------------------------------------------
// Init
// ---------------------------------------------------------------------------

#[test]
fn init_creates_oxymakefile() {
    let dir = TempDir::new().unwrap();
    let target = dir.path().join("new_project");

    ox().args(["init", target.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicates::str::contains("Initialized"));

    assert!(target.join("Oxymakefile.toml").exists());
    assert!(target.join(".oxymake").exists());
}

#[test]
fn init_refuses_overwrite_without_force() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("Oxymakefile.toml"), "existing").unwrap();

    ox().args(["init", dir.path().to_str().unwrap()])
        .assert()
        .failure()
        .stderr(predicates::str::contains("already exists"));
}

#[test]
fn init_force_overwrites() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("Oxymakefile.toml"), "existing").unwrap();

    ox().args(["init", "--force", dir.path().to_str().unwrap()])
        .assert()
        .success();

    let content = fs::read_to_string(dir.path().join("Oxymakefile.toml")).unwrap();
    assert!(content.contains("ox_version"));
}

// ---------------------------------------------------------------------------
// Run (dry-run mode)
// ---------------------------------------------------------------------------

#[test]
fn run_dry_run_with_source_files() {
    let dir = TempDir::new().unwrap();

    let oxymakefile = dir.path().join("Oxymakefile.toml");
    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[config]
samples = ["X"]

[rule.all]
input = ["results/{sample}.txt"]

[rule.process]
input = ["data/{sample}.csv"]
output = ["results/{sample}.txt"]
shell = "cat data/{sample}.csv > results/{sample}.txt"
"#,
    )
    .unwrap();

    let data_dir = dir.path().join("data");
    fs::create_dir_all(&data_dir).unwrap();
    fs::write(data_dir.join("X.csv"), "x_data").unwrap();

    ox().args(["run", "--dry-run", "-f", oxymakefile.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicates::str::contains("1 job(s) would execute"));
}

#[test]
fn run_dry_run_json_outputs_ndjson() {
    let dir = TempDir::new().unwrap();

    let oxymakefile = dir.path().join("Oxymakefile.toml");
    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[config]
samples = ["X"]

[rule.all]
input = ["results/{sample}.txt"]

[rule.process]
input = ["data/{sample}.csv"]
output = ["results/{sample}.txt"]
shell = "cat data/{sample}.csv > results/{sample}.txt"
"#,
    )
    .unwrap();

    let data_dir = dir.path().join("data");
    fs::create_dir_all(&data_dir).unwrap();
    fs::write(data_dir.join("X.csv"), "x_data").unwrap();

    let output = ox()
        .args([
            "run",
            "--dry-run",
            "--json",
            "-f",
            oxymakefile.to_str().unwrap(),
        ])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();

    let stdout = String::from_utf8(output).unwrap();
    let lines: Vec<serde_json::Value> = stdout
        .lines()
        .map(|l| serde_json::from_str(l).expect("each line should be valid JSON"))
        .collect();

    // Every line carries the same envelope as the run event stream.
    for line in &lines {
        assert_eq!(line["schema_version"], 1, "{line}");
        assert!(
            line["ts"].as_str().is_some_and(|ts| ts.ends_with('Z')),
            "{line}"
        );
    }

    // First line: dry_run_summary
    assert_eq!(lines[0]["event"], "dry_run_summary");
    assert_eq!(lines[0]["total_jobs"], 1);

    // Second line: dry_run_job
    assert_eq!(lines[1]["event"], "dry_run_job");
    assert_eq!(lines[1]["rule"], "process");
    assert!(lines[1]["outputs"].is_array());
    assert!(lines[1]["inputs"].is_array());
}

#[cfg(unix)]
#[test]
fn run_dry_run_shell_matches_the_command_that_executes() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TempDir::new().unwrap();
    let recorder = dir.path().join("record-execution");
    fs::write(&recorder, "#!/bin/sh\nprintf '%s' \"$0 $*\" > \"$3\"\n").unwrap();
    let mut permissions = fs::metadata(&recorder).unwrap().permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&recorder, permissions).unwrap();

    fs::write(dir.path().join("input.txt"), "input").unwrap();
    let oxymakefile = dir.path().join("Oxymakefile.toml");
    fs::write(
        &oxymakefile,
        format!(
            r#"ox_version = "0.1"

[rule.record]
input = ["input.txt"]
output = ["executed.txt"]
shell = "{} {{input}} {{threads}} {{output}}"

[rule.record.resources]
cpu = 3
"#,
            recorder.display()
        ),
    )
    .unwrap();

    let dry_output = ox()
        .current_dir(dir.path())
        .args(["run", "--dry-run", "--json", "executed.txt"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let dry_job: serde_json::Value = String::from_utf8(dry_output)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .find(|event: &serde_json::Value| event["event"] == "dry_run_job")
        .unwrap();
    let announced = dry_job["execution"]["command"].as_str().unwrap();

    ox().current_dir(dir.path())
        .args(["run", "executed.txt"])
        .assert()
        .success();
    let executed = fs::read_to_string(dir.path().join("executed.txt")).unwrap();

    assert_eq!(announced, executed);
    assert_eq!(dry_job["execution"]["type"], "shell");
}

#[test]
fn run_dry_run_expands_cpus_alias_and_preserves_old_lines() {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        r#"ox_version = "0.1"

[rule.alias_mismatch]
output = ["result.txt"]
shell = "tool --threads {threads} > {output}"

[rule.alias_mismatch.resources]
cpus = 3
"#,
    )
    .unwrap();

    let output = ox()
        .current_dir(dir.path())
        .args(["run", "--dry-run", "result.txt"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let stdout = String::from_utf8(output).unwrap();

    assert!(stdout.contains("Dry run: 1 job(s) would execute for 1 target(s)"));
    assert!(stdout.contains("rule=alias_mismatch outputs=[result.txt]"));
    assert!(stdout.contains("execution (shell):\n      | tool --threads 3 > result.txt"));
}

#[test]
fn threads_expands_from_cpu_and_cpus_in_real_execution() {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        r#"[rule.a]
output = ["a.txt"]
resources = { cpus = 2, mem = "8G" }
shell = "echo cpu={threads} mem={resources.mem} > {output}"

[rule.b]
output = ["b.txt"]
resources = { cpu = 2, mem = "8G" }
shell = "echo cpu={threads} mem={resources.mem} > {output}"
"#,
    )
    .unwrap();

    ox().current_dir(dir.path())
        .args(["run", "a.txt", "b.txt", "--no-cache"])
        .assert()
        .success();
    assert_eq!(
        fs::read_to_string(dir.path().join("a.txt")).unwrap(),
        "cpu=2 mem=8G\n"
    );
    assert_eq!(
        fs::read_to_string(dir.path().join("b.txt")).unwrap(),
        "cpu=2 mem=8G\n"
    );
}

#[test]
fn run_dry_run_shows_every_execution_mode() {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        r#"ox_version = "0.1"

[rule.inline]
output = ["inline.txt"]
lang = "python3"
run = "open('{output}', 'w').write('inline')"

[rule.external]
output = ["script.txt"]
lang = "python3"
script = "scripts/build.py"

[rule.function]
output = [{ path = "call.txt", format = "json" }]
lang = "python"
call = "pipeline.build:make"
"#,
    )
    .unwrap();

    let output = ox()
        .current_dir(dir.path())
        .args(["run", "--dry-run", "inline.txt", "script.txt", "call.txt"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let stdout = String::from_utf8(output).unwrap();

    assert!(
        stdout
            .contains("execution (run, python3):\n      | open('inline.txt', 'w').write('inline')")
    );
    assert!(stdout.contains("execution (script):\n      | python3 scripts/build.py"));
    assert!(stdout.contains("execution (call):\n      | python pipeline.build:make"));

    let output = ox()
        .current_dir(dir.path())
        .args([
            "run",
            "--dry-run",
            "--json",
            "inline.txt",
            "script.txt",
            "call.txt",
        ])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let executions: Vec<serde_json::Value> = String::from_utf8(output)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .filter(|event: &serde_json::Value| event["event"] == "dry_run_job")
        .map(|event| event["execution"].clone())
        .collect();
    assert_eq!(executions.len(), 3);
    assert!(executions.iter().all(|execution| !execution.is_null()));
}

#[test]
fn run_dry_run_json_round_trips_multiline_shell() {
    let dir = TempDir::new().unwrap();
    let command = "printf 'first\\n' > {output}\nprintf 'second\\n' >> {output}\n";
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        format!(
            "ox_version = \"0.1\"\n\n[rule.multiline]\noutput = [\"out.txt\"]\nshell = '''{command}'''\n"
        ),
    )
    .unwrap();

    let output = ox()
        .current_dir(dir.path())
        .args(["run", "--dry-run", "--json", "out.txt"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let job: serde_json::Value = String::from_utf8(output)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .find(|event: &serde_json::Value| event["event"] == "dry_run_job")
        .unwrap();

    assert_eq!(
        job["execution"]["command"],
        command.replace("{output}", "out.txt")
    );
}

// ---------------------------------------------------------------------------
// Run (actual execution)
// ---------------------------------------------------------------------------

#[test]
fn run_executes_simple_workflow() {
    let dir = TempDir::new().unwrap();

    let oxymakefile = dir.path().join("Oxymakefile.toml");
    let results_dir = dir.path().join("results");
    let data_dir = dir.path().join("data");

    fs::create_dir_all(&data_dir).unwrap();
    fs::create_dir_all(&results_dir).unwrap();
    fs::write(data_dir.join("A.csv"), "zebra\napple\nbanana\n").unwrap();

    // Use absolute paths in the shell command so it works from any cwd.
    let data_path = data_dir.display();
    let results_path = results_dir.display();

    fs::write(
        &oxymakefile,
        format!(
            r#"ox_version = "0.1"

[config]
samples = ["A"]

[rule.all]
input = ["results/{{sample}}.txt"]

[rule.process]
input = ["data/{{sample}}.csv"]
output = ["results/{{sample}}.txt"]
shell = "sort {data_path}/{{sample}}.csv > {results_path}/{{sample}}.txt"
"#
        ),
    )
    .unwrap();

    ox().args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(dir.path())
        .assert()
        .success()
        .stdout(predicates::str::contains("1 succeeded"));

    // Verify the output was created with sorted content.
    let output = fs::read_to_string(results_dir.join("A.txt")).unwrap();
    assert!(output.contains("apple"));
}

/// Regression test (pre-pub blocker): translated Snakemake `run:` blocks
/// must actually execute, not just translate and dry-run.
///
/// Snakemake injects `input`, `output`, `params`, `wildcards`, `threads`,
/// and `log` as objects into the `run:` namespace. The executor must provide
/// an equivalent preamble — otherwise `input[0]` resolves to the Python
/// builtin `input` function and the first real run crashes with
/// `TypeError: 'builtin_function_or_method' object is not subscriptable`.
#[test]
fn run_executes_translated_snakemake_run_block() {
    let dir = TempDir::new().unwrap();

    let manifest = env!("CARGO_MANIFEST_DIR");
    let fixture = format!(
        "{}/../ox-translate/tests/fixtures/python/Snakefile",
        manifest
    );
    fs::copy(&fixture, dir.path().join("Snakefile")).unwrap();

    fs::create_dir_all(dir.path().join("data")).unwrap();
    fs::write(dir.path().join("data/sample1.csv"), "a,b\n1,2\n3,4\n").unwrap();

    // Command 1: translate the Snakefile.
    ox().args(["translate", "Snakefile", "-o", "Oxymakefile.toml"])
        .current_dir(dir.path())
        .assert()
        .success();

    // Command 2: run it for real (the rule is wildcard-only, so name a
    // concrete target).
    ox().args(["run", "-f", "Oxymakefile.toml", "results/sample1.json"])
        .current_dir(dir.path())
        .assert()
        .success()
        .stdout(predicates::str::contains("1 succeeded"));

    // The run: block counted the CSV rows and wrote them as JSON.
    let output = fs::read_to_string(dir.path().join("results/sample1.json")).unwrap();
    assert_eq!(output.trim(), r#"{"rows": 3}"#);
}

/// Regression test for ox-49z: state.db must be created even with --no-cache.
///
/// When cache is disabled, .oxymake/ was never created, causing StateDb::open
/// to fail silently. This left ox status/history broken after execution.
#[test]
fn run_creates_state_db_without_cache() {
    let dir = TempDir::new().unwrap();

    let oxymakefile = dir.path().join("Oxymakefile.toml");
    let results_dir = dir.path().join("results");
    let data_dir = dir.path().join("data");

    fs::create_dir_all(&data_dir).unwrap();
    fs::create_dir_all(&results_dir).unwrap();
    fs::write(data_dir.join("A.csv"), "zebra\napple\nbanana\n").unwrap();

    let data_path = data_dir.display();
    let results_path = results_dir.display();

    fs::write(
        &oxymakefile,
        format!(
            r#"ox_version = "0.1"

[config]
samples = ["A"]

[rule.all]
input = ["results/{{sample}}.txt"]

[rule.process]
input = ["data/{{sample}}.csv"]
output = ["results/{{sample}}.txt"]
shell = "sort {data_path}/{{sample}}.csv > {results_path}/{{sample}}.txt"
"#
        ),
    )
    .unwrap();

    ox().args(["run", "--no-cache", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(dir.path())
        .assert()
        .success()
        .stdout(predicates::str::contains("1 succeeded"));

    // state.db must exist even without cache — this is the ox-49z regression.
    assert!(
        dir.path().join(".oxymake/state.db").exists(),
        "state.db must be created regardless of cache setting"
    );
}

// ---------------------------------------------------------------------------
// Snapshot diff — identical snapshots
// ---------------------------------------------------------------------------

/// Regression test (ox-wed): `ox snapshot diff --json` on two identical snapshots
/// must emit a summary line with `{"type":"summary","unchanged":N,...}` so that
/// consumers can distinguish "identical" from "error" (previously produced zero
/// output lines and exit 0).
#[test]
fn snapshot_diff_identical_emits_summary_json() {
    let dir = TempDir::new().unwrap();

    let oxymakefile = dir.path().join("Oxymakefile.toml");
    let results_dir = dir.path().join("results");
    let data_dir = dir.path().join("data");

    fs::create_dir_all(&data_dir).unwrap();
    fs::create_dir_all(&results_dir).unwrap();
    fs::write(data_dir.join("A.csv"), "hello\n").unwrap();

    let data_path = data_dir.display();
    let results_path = results_dir.display();

    fs::write(
        &oxymakefile,
        format!(
            r#"ox_version = "0.1"

[config]
samples = ["A"]

[rule.all]
input = ["results/{{sample}}.txt"]

[rule.process]
input = ["data/{{sample}}.csv"]
output = ["results/{{sample}}.txt"]
shell = "cp {data_path}/{{sample}}.csv {results_path}/{{sample}}.txt"
"#
        ),
    )
    .unwrap();

    // Run the workflow to populate state.db
    ox().args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(dir.path())
        .assert()
        .success();

    // Create two snapshots at the same state — they should be identical.
    ox().args([
        "snapshot",
        "create",
        "snap1",
        "-f",
        oxymakefile.to_str().unwrap(),
    ])
    .current_dir(dir.path())
    .assert()
    .success();

    ox().args([
        "snapshot",
        "create",
        "snap2",
        "-f",
        oxymakefile.to_str().unwrap(),
    ])
    .current_dir(dir.path())
    .assert()
    .success();

    // Diff the two identical snapshots with --json
    let output = ox()
        .args(["snapshot", "diff", "snap1", "snap2", "--json"])
        .current_dir(dir.path())
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();

    let stdout = String::from_utf8(output).unwrap();
    let lines: Vec<serde_json::Value> = stdout
        .lines()
        .map(|l| serde_json::from_str(l).expect("each line should be valid JSON"))
        .collect();

    // Must have at least one line (the summary)
    assert!(
        !lines.is_empty(),
        "snapshot diff --json on identical snapshots must produce output"
    );

    // Find the summary line
    let summary = lines
        .iter()
        .find(|l| l["type"] == "summary")
        .expect("must contain a summary line");

    assert_eq!(summary["changed"], 0);
    assert_eq!(summary["added"], 0);
    assert_eq!(summary["removed"], 0);
    // The workflow has 1 job (process:A), so unchanged should be 1
    assert!(
        summary["unchanged"].as_u64().unwrap() > 0,
        "identical snapshots must report unchanged count"
    );
}

/// Verify text mode also reports unchanged count for identical snapshots.
#[test]
fn snapshot_diff_identical_reports_unchanged_text() {
    let dir = TempDir::new().unwrap();

    let oxymakefile = dir.path().join("Oxymakefile.toml");
    let results_dir = dir.path().join("results");
    let data_dir = dir.path().join("data");

    fs::create_dir_all(&data_dir).unwrap();
    fs::create_dir_all(&results_dir).unwrap();
    fs::write(data_dir.join("A.csv"), "hello\n").unwrap();

    let data_path = data_dir.display();
    let results_path = results_dir.display();

    fs::write(
        &oxymakefile,
        format!(
            r#"ox_version = "0.1"

[config]
samples = ["A"]

[rule.all]
input = ["results/{{sample}}.txt"]

[rule.process]
input = ["data/{{sample}}.csv"]
output = ["results/{{sample}}.txt"]
shell = "cp {data_path}/{{sample}}.csv {results_path}/{{sample}}.txt"
"#
        ),
    )
    .unwrap();

    ox().args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(dir.path())
        .assert()
        .success();

    ox().args([
        "snapshot",
        "create",
        "snap1",
        "-f",
        oxymakefile.to_str().unwrap(),
    ])
    .current_dir(dir.path())
    .assert()
    .success();

    ox().args([
        "snapshot",
        "create",
        "snap2",
        "-f",
        oxymakefile.to_str().unwrap(),
    ])
    .current_dir(dir.path())
    .assert()
    .success();

    // Text mode should report unchanged count
    ox().args(["snapshot", "diff", "snap1", "snap2"])
        .current_dir(dir.path())
        .assert()
        .success()
        .stdout(predicates::str::contains("unchanged"));
}

// ---------------------------------------------------------------------------
// Invalidate
// ---------------------------------------------------------------------------

/// Regression test: `ox invalidate --rule` must match cache entries even when
/// the output files already exist on disk (i.e. after a successful `ox run`).
/// Previously, the resolver treated existing outputs as source files and
/// silently produced zero jobs, so invalidation found nothing to remove.
#[test]
fn invalidate_rule_matches_existing_outputs() {
    let dir = TempDir::new().unwrap();

    let oxymakefile = dir.path().join("Oxymakefile.toml");
    let results_dir = dir.path().join("results");
    let data_dir = dir.path().join("data");

    fs::create_dir_all(&data_dir).unwrap();
    fs::create_dir_all(&results_dir).unwrap();
    fs::write(data_dir.join("A.csv"), "data_a").unwrap();
    fs::write(data_dir.join("B.csv"), "data_b").unwrap();

    // Simulate completed outputs already on disk.
    fs::write(results_dir.join("A.txt"), "result_a").unwrap();
    fs::write(results_dir.join("B.txt"), "result_b").unwrap();

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[config]
samples = ["A", "B"]

[rule.all]
input = ["results/{sample}.txt"]

[rule.process]
input = ["data/{sample}.csv"]
output = ["results/{sample}.txt"]
shell = "cp data/{sample}.csv results/{sample}.txt"
"#,
    )
    .unwrap();

    // Seed a cache manifest with entries keyed by the output paths.
    let oxymake_dir = dir.path().join(".oxymake");
    let cache_dir = oxymake_dir.join("cache");
    fs::create_dir_all(&cache_dir).unwrap();
    fs::write(
        cache_dir.join("manifest.json"),
        r#"{
  "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa": {
    "cache_key": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "output_hashes": { "results/A.txt": "1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a" },
    "output_mtimes": {},
    "completed_at": 1000
  },
  "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb": {
    "cache_key": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    "output_hashes": { "results/B.txt": "1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b" },
    "output_mtimes": {},
    "completed_at": 1000
  }
}"#,
    )
    .unwrap();

    // Invalidate by rule name.
    ox().args([
        "invalidate",
        "--rule",
        "process",
        "-f",
        oxymakefile.to_str().unwrap(),
    ])
    .current_dir(dir.path())
    .assert()
    .success()
    .stdout(predicates::str::contains("Invalidated 2 cache entry(ies)"));
}

/// Regression test: `ox invalidate` must delete output files from disk so that
/// the mtime-based cache check (the default) correctly forces a rebuild.
/// Previously, invalidation only cleared the DB — the stateless mtime check
/// still saw existing outputs and skipped the rebuild.
#[test]
fn invalidate_deletes_output_files() {
    let dir = TempDir::new().unwrap();

    let oxymakefile = dir.path().join("Oxymakefile.toml");
    let results_dir = dir.path().join("results");
    let data_dir = dir.path().join("data");

    fs::create_dir_all(&data_dir).unwrap();
    fs::create_dir_all(&results_dir).unwrap();
    fs::write(data_dir.join("A.csv"), "data_a").unwrap();

    // Create an output file that looks like a completed run.
    let output_file = results_dir.join("A.txt");
    fs::write(&output_file, "result_a").unwrap();

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.process]
input = ["data/A.csv"]
output = ["results/A.txt"]
shell = "cp data/A.csv results/A.txt"
"#,
    )
    .unwrap();

    // Seed a cache manifest.
    let oxymake_dir = dir.path().join(".oxymake");
    let cache_dir = oxymake_dir.join("cache");
    fs::create_dir_all(&cache_dir).unwrap();
    fs::write(
        cache_dir.join("manifest.json"),
        r#"{
  "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa": {
    "cache_key": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "output_hashes": { "results/A.txt": "1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a" },
    "output_mtimes": {},
    "completed_at": 1000
  }
}"#,
    )
    .unwrap();

    // Invalidate by rule name — should remove cache AND delete output file.
    ox().args([
        "invalidate",
        "--rule",
        "process",
        "-f",
        oxymakefile.to_str().unwrap(),
    ])
    .current_dir(dir.path())
    .assert()
    .success()
    .stdout(predicates::str::contains("Deleted"));

    assert!(
        !output_file.exists(),
        "output file should be deleted after invalidation"
    );
}

/// Verify `--keep-outputs` preserves output files on disk.
#[test]
fn invalidate_keep_outputs_preserves_files() {
    let dir = TempDir::new().unwrap();

    let oxymakefile = dir.path().join("Oxymakefile.toml");
    let results_dir = dir.path().join("results");
    let data_dir = dir.path().join("data");

    fs::create_dir_all(&data_dir).unwrap();
    fs::create_dir_all(&results_dir).unwrap();
    fs::write(data_dir.join("A.csv"), "data_a").unwrap();

    let output_file = results_dir.join("A.txt");
    fs::write(&output_file, "result_a").unwrap();

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.process]
input = ["data/A.csv"]
output = ["results/A.txt"]
shell = "cp data/A.csv results/A.txt"
"#,
    )
    .unwrap();

    let oxymake_dir = dir.path().join(".oxymake");
    let cache_dir = oxymake_dir.join("cache");
    fs::create_dir_all(&cache_dir).unwrap();
    fs::write(
        cache_dir.join("manifest.json"),
        r#"{
  "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa": {
    "cache_key": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "output_hashes": { "results/A.txt": "1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a" },
    "output_mtimes": {},
    "completed_at": 1000
  }
}"#,
    )
    .unwrap();

    // Invalidate with --keep-outputs — output file should remain.
    ox().args([
        "invalidate",
        "--rule",
        "process",
        "--keep-outputs",
        "-f",
        oxymakefile.to_str().unwrap(),
    ])
    .current_dir(dir.path())
    .assert()
    .success()
    .stdout(predicates::str::contains("Invalidated"));

    assert!(
        output_file.exists(),
        "output file should be preserved with --keep-outputs"
    );
}

// ---------------------------------------------------------------------------
// Run --json (actual execution) — regression test for ox-6cm
// ---------------------------------------------------------------------------

/// Regression test for ox-6cm: `ox run --json` must produce only valid NDJSON
/// on stdout. Previously, a human-readable "Completed: N succeeded..." summary
/// line was appended after the NDJSON events, breaking JSON parsers.
#[test]
fn run_json_stdout_is_pure_ndjson() {
    let dir = TempDir::new().unwrap();

    let oxymakefile = dir.path().join("Oxymakefile.toml");
    let results_dir = dir.path().join("results");
    let data_dir = dir.path().join("data");

    fs::create_dir_all(&data_dir).unwrap();
    fs::create_dir_all(&results_dir).unwrap();
    fs::write(data_dir.join("A.csv"), "hello\n").unwrap();

    let data_path = data_dir.display();
    let results_path = results_dir.display();

    fs::write(
        &oxymakefile,
        format!(
            r#"ox_version = "0.1"

[config]
samples = ["A"]

[rule.all]
input = ["results/{{sample}}.txt"]

[rule.process]
input = ["data/{{sample}}.csv"]
output = ["results/{{sample}}.txt"]
shell = "cp {data_path}/{{sample}}.csv {results_path}/{{sample}}.txt"
"#
        ),
    )
    .unwrap();

    let output = ox()
        .args(["run", "--json", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(dir.path())
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();

    let stdout = String::from_utf8(output).unwrap();
    assert!(!stdout.is_empty(), "stdout must not be empty in JSON mode");

    // Every non-empty line must be valid JSON — no human-readable summary.
    for (i, line) in stdout.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        serde_json::from_str::<serde_json::Value>(line)
            .unwrap_or_else(|e| panic!("line {i} is not valid JSON: {e}\nline content: {line}"));
    }
}

/// The same when there is something to tell about the cache, the selection,
/// the files touched, or a project without a target.
#[test]
fn run_json_stdout_stays_ndjson_after_the_first_run() {
    let (dir, oxymakefile) = create_three_step_workflow();
    let empty = dir.path().join("empty.toml");
    fs::write(&empty, "ox_version = \"0.1\"\n").unwrap();
    for (file, options, told) in [
        (&oxymakefile, &[][..], ""),
        (&oxymakefile, &[], "3 of 3 job(s) up-to-date"),
        (&oxymakefile, &["--until", "b.txt"], "1 job(s) excluded"),
        (&oxymakefile, &["--touch"], "Touched 3 job output(s)"),
        (&empty.to_str().unwrap().to_owned(), &[], "Nothing to do"),
    ] {
        let output = ox()
            .args(["run", "--json", "-f", file])
            .args(options)
            .current_dir(dir.path())
            .output()
            .unwrap();
        assert!(output.status.success(), "{options:?}: {output:?}");
        for line in String::from_utf8_lossy(&output.stdout).lines() {
            serde_json::from_str::<serde_json::Value>(line)
                .unwrap_or_else(|e| panic!("{options:?}: {e}: {line}"));
        }
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(told), "{options:?}: {stderr}");
    }
}

// ---------------------------------------------------------------------------
// Stub commands
// ---------------------------------------------------------------------------

#[test]
fn status_no_state() {
    let dir = TempDir::new().unwrap();
    ox().args(["status"])
        .current_dir(dir.path())
        .assert()
        .success()
        .stdout(predicates::str::contains("No OxyMake state found"));
}

/// `ox status --json` must always emit valid JSON on stdout, even when no
/// state exists yet — an agent parsing stdout as JSON must not crash on a
/// human-readable sentence. Absence of state is reported as a structured
/// object, not an error.
#[test]
fn status_no_state_json_is_parseable() {
    let dir = TempDir::new().unwrap();
    let output = ox()
        .args(["status", "--json"])
        .current_dir(dir.path())
        .assert()
        .success();
    let stdout = String::from_utf8_lossy(&output.get_output().stdout);
    let v: serde_json::Value =
        serde_json::from_str(stdout.trim()).expect("status --json must emit valid JSON");
    assert_eq!(v["state"], "absent", "got: {stdout}");
    assert!(v["hint"].is_string(), "missing actionable hint: {stdout}");
}

/// Regression test for ox-pabj: `ox status` must sync results.json from the
/// Ray driver *before* reading job counts, so that the very first call shows
/// consistent, up-to-date state instead of stale pending counts.
#[test]
fn status_syncs_results_before_counting() {
    let dir = TempDir::new().unwrap();
    let oxdir = dir.path().join(".oxymake");
    fs::create_dir_all(&oxdir).unwrap();

    // 1. Create state.db with a run and one pending job.
    let db = ox_state::db::StateDb::open(&oxdir.join("state.db")).unwrap();
    db.begin_run("run-001", None, 1, None).unwrap();
    db.record_dag_submission("run-001", "ray", Some("http://127.0.0.1:19999"), 1)
        .unwrap();
    db.register_jobs(&[ox_state::db::JobRecord {
        id: "job-1".into(),
        rule_name: "build".into(),
        wildcards: "{}".into(),
        tags: "{}".into(),
        cache_key: None,
        run_id: Some("run-001".into()),
    }])
    .unwrap();
    // Verify the job starts as pending.
    let counts = db.job_counts_for_run("run-001").unwrap();
    assert_eq!(counts.pending, 1);
    assert_eq!(counts.completed, 0);
    drop(db);

    // 2. Create a run directory with meta.json (Ray executor) and
    //    results.json marking the job as completed.
    let run_dir = oxdir.join("runs/run-001");
    fs::create_dir_all(&run_dir).unwrap();
    fs::write(
        run_dir.join("meta.json"),
        r#"{"executor":"ray","ray_address":"http://127.0.0.1:19999","ray_job_id":"test","active_jobs":1,"skipped_jobs":0,"total_jobs":1}"#,
    )
    .unwrap();
    fs::write(
        run_dir.join("results.json"),
        r#"{"job-1":{"status":"completed","exit_code":0}}"#,
    )
    .unwrap();

    // 3. Run `ox status` — it should show 1 completed (not 1 pending).
    //    The Ray API call will fail (no server), but the results.json sync
    //    should happen before counting.
    ox().current_dir(dir.path())
        .args(["status"])
        .assert()
        .success()
        .stdout(predicates::str::contains("1 completed"))
        .stdout(predicates::str::contains("0 pending"));
}

/// Regression test for #5: a `running` row left behind by an interrupted
/// session must not be reported as live work.  The screen in the issue —
/// "Sessions: 0 active" printed next to "Running: 1 jobs in progress" — is
/// the contradiction this asserts is gone.
#[test]
fn status_reports_an_interrupted_sessions_row_as_orphaned_not_running() {
    use predicates::prelude::PredicateBooleanExt;
    let dir = TempDir::new().unwrap();
    let oxdir = dir.path().join(".oxymake");
    fs::create_dir_all(&oxdir).unwrap();

    let db = ox_state::db::StateDb::open(&oxdir.join("state.db")).unwrap();
    db.begin_run("run-72860", None, 2, None).unwrap();
    db.register_jobs(&[
        ox_state::db::JobRecord {
            id: "substrate_tests".into(),
            rule_name: "substrate_tests".into(),
            wildcards: "{}".into(),
            tags: "{}".into(),
            cache_key: None,
            run_id: Some("run-72860".into()),
        },
        ox_state::db::JobRecord {
            id: "repro_spheres".into(),
            rule_name: "repro_spheres".into(),
            wildcards: "{}".into(),
            tags: "{}".into(),
            cache_key: None,
            run_id: Some("run-72860".into()),
        },
    ])
    .unwrap();
    db.register_edges(
        &["repro_spheres".into()],
        &[("substrate_tests".into(), "repro_spheres".into())],
    )
    .unwrap();

    // A session claims the job and is then interrupted, leaving the row
    // at 'running' with nobody executing it.
    let sid = db.create_session(424242, "localhost", None).unwrap();
    db.claim_job("substrate_tests", &sid).unwrap();
    db.interrupt_session(&sid).unwrap();
    assert!(db.active_sessions().unwrap().is_empty());
    // The declared row is still 'running' — the fix is on the read side.
    assert_eq!(
        db.job_status("substrate_tests").unwrap().as_deref(),
        Some("running")
    );
    drop(db);

    ox().current_dir(dir.path())
        .args(["status"])
        .assert()
        .success()
        .stdout(predicates::str::contains("Sessions: 0 active"))
        .stdout(predicates::str::contains("0 running"))
        .stdout(predicates::str::contains("1 orphaned"))
        .stdout(predicates::str::contains("substrate_tests"))
        .stdout(predicates::str::contains("owning session was interrupted"))
        // The upstream is named as orphaned on the pending line, not as work
        // in progress.
        .stdout(predicates::str::contains(
            "waiting for: substrate_tests (orphaned)",
        ))
        .stdout(predicates::str::contains("jobs in progress").not());

    // `ox status` is read-only: the row it just reported as orphaned is
    // still 'running' in the ledger — reclaiming stays with `ox run`.
    let db = ox_state::db::StateDb::open(&oxdir.join("state.db")).unwrap();
    assert_eq!(
        db.job_status("substrate_tests").unwrap().as_deref(),
        Some("running")
    );
    drop(db);

    let output = ox()
        .current_dir(dir.path())
        .args(["status", "--json"])
        .output()
        .unwrap();
    let json: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("status --json must emit valid JSON");
    assert_eq!(json["jobs"]["running"], 0);
    assert_eq!(json["jobs"]["orphaned"], 1);
    assert_eq!(json["sessions"], 0);
    assert!(json["running_jobs"].as_array().unwrap().is_empty());
    let orphans = json["orphaned_jobs"].as_array().unwrap();
    assert_eq!(orphans.len(), 1);
    assert_eq!(orphans[0]["reason"], "session_interrupted");
    assert_eq!(orphans[0]["declared_status"], "running");
    assert_eq!(
        json["pending_jobs"][0]["waiting_for_orphaned"][0],
        "substrate_tests"
    );
}

/// A job claimed by a session that is still alive stays `running`: the
/// derivation must not turn healthy work into an orphan.
#[test]
fn status_keeps_a_live_sessions_row_running() {
    use predicates::prelude::PredicateBooleanExt;
    let dir = TempDir::new().unwrap();
    let oxdir = dir.path().join(".oxymake");
    fs::create_dir_all(&oxdir).unwrap();

    let db = ox_state::db::StateDb::open(&oxdir.join("state.db")).unwrap();
    db.begin_run("run-1", None, 1, None).unwrap();
    db.register_jobs(&[ox_state::db::JobRecord {
        id: "job-1".into(),
        rule_name: "build".into(),
        wildcards: "{}".into(),
        tags: "{}".into(),
        cache_key: None,
        run_id: Some("run-1".into()),
    }])
    .unwrap();
    let sid = db
        .create_session(std::process::id(), "localhost", None)
        .unwrap();
    db.claim_job("job-1", &sid).unwrap();
    drop(db);

    ox().current_dir(dir.path())
        .args(["status"])
        .assert()
        .success()
        .stdout(predicates::str::contains("Sessions: 1 active"))
        .stdout(predicates::str::contains("1 running"))
        .stdout(predicates::str::contains("1 jobs in progress"))
        .stdout(predicates::str::contains("orphaned").not());
}

#[test]
fn cancel_no_state() {
    ox().args(["cancel"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("No OxyMake state found"));
}

#[test]
fn clean_no_oxymake_dir() {
    ox().args(["clean"])
        .assert()
        .success()
        .stdout(predicates::str::contains("Nothing to clean"));
}

/// Write a corrupt state.db with every sidecar a crash can leave behind.
///
/// `-journal` is the rollback journal, which is what a database on a network
/// filesystem uses: after a crash during a commit it is a hot journal, and
/// SQLite replays it into whatever database it finds at that path.
fn corrupt_state_db_with_sidecars(oxdir: &std::path::Path) {
    std::fs::create_dir_all(oxdir).unwrap();
    std::fs::write(oxdir.join("state.db"), b"garbage, not a sqlite database").unwrap();
    std::fs::write(oxdir.join("state.db-wal"), b"stale wal").unwrap();
    std::fs::write(oxdir.join("state.db-shm"), b"stale shm").unwrap();
    std::fs::write(oxdir.join("state.db-journal"), b"stale rollback journal").unwrap();
}

fn assert_no_state_db_left(oxdir: &std::path::Path) {
    assert!(!oxdir.join("state.db").exists(), "state.db must be removed");
    for sidecar in ["state.db-wal", "state.db-shm", "state.db-journal"] {
        assert!(
            !oxdir.join(sidecar).exists(),
            "stale {sidecar} must be removed with the main file"
        );
    }
}

/// `ox clean --state` is the corruption escape hatch: it must delete
/// state.db (and every sidecar) WITHOUT opening the database,
/// because a corrupt DB cannot be opened.
#[test]
fn clean_state_removes_corrupt_state_db() {
    let dir = tempfile::tempdir().unwrap();
    let oxdir = dir.path().join(".oxymake");
    corrupt_state_db_with_sidecars(&oxdir);

    ox().args(["clean", "--state", "--yes"])
        .current_dir(dir.path())
        .assert()
        .success()
        .stdout(predicates::str::contains("state.db"));

    assert_no_state_db_left(&oxdir);

    // The next open regenerates a fully usable DB at the latest schema.
    let db = ox_state::db::StateDb::open(&oxdir.join("state.db")).unwrap();
    assert_eq!(db.schema_version().unwrap(), 16);
}

/// `ox clean --all` removes the database too, and must take the same
/// sidecars with it: one left behind is applied to the next database
/// created at that path.
///
/// Unlike `--state`, this path opens the database and removes it only when
/// there is something to remove, so the fixture is a real run: a sound
/// database with an audit trail, and the sidecars a crash leaves beside it.
#[test]
fn clean_all_removes_state_db_sidecars() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        "ox_version = \"0.1\"\n\n[rule.only]\noutput = [\"out.txt\"]\nshell = \"echo done > out.txt\"\n",
    )
    .unwrap();
    ox().args(["run"])
        .current_dir(dir.path())
        .assert()
        .success();

    let oxdir = dir.path().join(".oxymake");
    for sidecar in ["state.db-wal", "state.db-shm", "state.db-journal"] {
        fs::write(oxdir.join(sidecar), b"").unwrap();
    }

    ox().args(["clean", "--all", "--yes"])
        .current_dir(dir.path())
        .assert()
        .success();

    assert_no_state_db_left(&oxdir);
}

/// A corrupt state.db hit by the normal clean path (which opens the DB)
/// must point the user at the `ox clean --state` escape hatch.
#[test]
fn clean_corrupt_db_mentions_escape_hatch() {
    let dir = tempfile::tempdir().unwrap();
    let oxdir = dir.path().join(".oxymake");
    std::fs::create_dir_all(&oxdir).unwrap();
    std::fs::write(oxdir.join("state.db"), b"garbage, not a sqlite database").unwrap();

    ox().args(["clean", "--state-only", "--yes"])
        .current_dir(dir.path())
        .assert()
        .failure()
        .stderr(predicates::str::contains("ox clean --state"));
}

#[test]
fn clean_dry_run() {
    let dir = tempfile::tempdir().unwrap();
    let oxdir = dir.path().join(".oxymake");
    std::fs::create_dir_all(oxdir.join("cache")).unwrap();
    std::fs::create_dir_all(oxdir.join("logs")).unwrap();
    std::fs::write(oxdir.join("cache/manifest.json"), "{}").unwrap();
    std::fs::write(oxdir.join("logs/test.log"), "log data").unwrap();

    ox().args(["clean", "--dry-run"])
        .current_dir(dir.path())
        .assert()
        .success()
        .stdout(predicates::str::contains("dry run"));
}

/// H17: `ox clean` must refuse to clear execution state while a live
/// (non-stale) session exists — wiping a running session's jobs makes
/// its audit trail read an empty table mid-flight. `--force` overrides.
#[test]
fn clean_refuses_when_live_session_exists() {
    let dir = tempfile::tempdir().unwrap();
    let oxdir = dir.path().join(".oxymake");
    std::fs::create_dir_all(&oxdir).unwrap();

    // A session with a fresh heartbeat = a run in flight.
    let db = ox_state::db::StateDb::open(&oxdir.join("state.db")).unwrap();
    let sid = db
        .create_session(std::process::id(), "localhost", None)
        .unwrap();
    let jobs = vec![ox_state::db::JobRecord {
        id: "j1".into(),
        rule_name: "build".into(),
        wildcards: "{}".into(),
        tags: "{}".into(),
        cache_key: None,
        run_id: None,
    }];
    db.register_jobs(&jobs).unwrap();
    assert!(db.claim_job("j1", &sid).unwrap());
    db.close().unwrap();

    // Without --force: refuse and leave state intact.
    ox().args(["clean", "--state-only", "--yes"])
        .current_dir(dir.path())
        .assert()
        .failure()
        .stderr(predicates::str::contains("live session"));

    let db = ox_state::db::StateDb::open(&oxdir.join("state.db")).unwrap();
    assert_eq!(
        db.job_status("j1").unwrap().as_deref(),
        Some("running"),
        "live session's job must survive a refused clean"
    );
    db.close().unwrap();

    // With --force: proceed.
    ox().args(["clean", "--state-only", "--yes", "--force"])
        .current_dir(dir.path())
        .assert()
        .success();

    let db = ox_state::db::StateDb::open(&oxdir.join("state.db")).unwrap();
    assert_eq!(db.job_status("j1").unwrap(), None, "--force clears state");
}

/// Regression test for ox-jxdw: cache invalidation must cascade through the DAG.
///
/// Pipeline: step_a → step_b → step_c (linear chain).
/// 1. Run once — all 3 jobs execute.
/// 2. Run again — all 3 are cached (0 to run).
/// 3. Change what step_a produces and delete its output — step_a re-executes,
///    transitively invalidating step_b and step_c even though their outputs
///    still exist on disk from the first run.
#[test]
fn cache_invalidation_cascades_through_dag() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.all]
input = ["c.txt"]

[rule.step_a]
output = ["a.txt"]
shell = "cat producer-bytes.txt > a.txt"

[rule.step_b]
input = ["a.txt"]
output = ["b.txt"]
shell = "cat a.txt > b.txt && echo step_b >> b.txt"

[rule.step_c]
input = ["b.txt"]
output = ["c.txt"]
shell = "cat b.txt > c.txt && echo step_c >> c.txt"
"#,
    )
    .unwrap();

    // Deliberately leave this control file out of the inputs: exercise changed
    // produced bytes with the SAME producer cache key (not just a cache miss).
    fs::write(base.join("producer-bytes.txt"), "step_a\n").unwrap();

    // Run 1: all 3 jobs should execute.
    ox().args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success()
        .stdout(predicates::str::contains("3 succeeded"));

    // Verify outputs exist.
    assert!(base.join("a.txt").exists());
    assert!(base.join("b.txt").exists());
    assert!(base.join("c.txt").exists());

    // Run 2: all cached.
    ox().args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success()
        .stdout(predicates::str::contains("up-to-date"));

    fs::write(base.join("producer-bytes.txt"), "changed step_a\n").unwrap();
    // Delete step_a's output to force re-execution.
    fs::remove_file(base.join("a.txt")).unwrap();

    // Run 3: step_a must re-execute, and its downstream (step_b, step_c)
    // must also re-execute even though b.txt and c.txt still exist on disk.
    let output = ox()
        .args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success();

    let stdout = String::from_utf8_lossy(&output.get_output().stdout);
    // All 3 jobs should have re-executed (not just step_a).
    assert!(
        stdout.contains("3 succeeded"),
        "Expected all 3 jobs to re-execute after upstream invalidation, got: {stdout}"
    );
}

// ---------------------------------------------------------------------------
// Selective execution: --until, --omit-from, --touch, --forcerun
// ---------------------------------------------------------------------------

/// Helper: create a 3-step linear workflow (step_a → step_b → step_c) in a
/// temp dir. Returns (dir, oxymakefile_path).
fn create_three_step_workflow() -> (TempDir, String) {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");
    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.all]
input = ["c.txt"]

[rule.step_a]
output = ["a.txt"]
shell = "echo step_a > a.txt"

[rule.step_b]
input = ["a.txt"]
output = ["b.txt"]
shell = "cat a.txt > b.txt && echo step_b >> b.txt"

[rule.step_c]
input = ["b.txt"]
output = ["c.txt"]
shell = "cat b.txt > c.txt && echo step_c >> c.txt"
"#,
    )
    .unwrap();

    let path = oxymakefile.to_str().unwrap().to_string();
    (dir, path)
}

#[test]
fn run_until_stops_at_target() {
    let (dir, oxymakefile) = create_three_step_workflow();
    let base = dir.path();

    // --until b.txt: should run step_a and step_b, but NOT step_c.
    let output = ox()
        .args(["run", "-f", &oxymakefile, "--until", "b.txt"])
        .current_dir(base)
        .assert()
        .success();

    let stdout = String::from_utf8_lossy(&output.get_output().stdout);
    assert!(
        stdout.contains("2 succeeded"),
        "Expected 2 jobs (step_a + step_b), got: {stdout}"
    );
    assert!(base.join("a.txt").exists(), "a.txt should exist");
    assert!(base.join("b.txt").exists(), "b.txt should exist");
    assert!(!base.join("c.txt").exists(), "c.txt should NOT exist");
}

#[test]
fn run_until_dry_run_filters_output() {
    let (dir, oxymakefile) = create_three_step_workflow();
    let base = dir.path();

    // --dry-run --until b.txt: should show 2 jobs, not 3.
    let output = ox()
        .args(["run", "--dry-run", "-f", &oxymakefile, "--until", "b.txt"])
        .current_dir(base)
        .assert()
        .success();

    let stdout = String::from_utf8_lossy(&output.get_output().stdout);
    assert!(
        stdout.contains("2 job(s) would execute"),
        "Expected 2 jobs in dry run, got: {stdout}"
    );
}

#[test]
fn run_omit_from_skips_target_and_downstream() {
    let (dir, oxymakefile) = create_three_step_workflow();
    let base = dir.path();

    // --omit-from b.txt: should run step_a only (b and c are excluded).
    let output = ox()
        .args(["run", "-f", &oxymakefile, "--omit-from", "b.txt"])
        .current_dir(base)
        .assert()
        .success();

    let stdout = String::from_utf8_lossy(&output.get_output().stdout);
    assert!(
        stdout.contains("1 succeeded"),
        "Expected 1 job (step_a only), got: {stdout}"
    );
    assert!(base.join("a.txt").exists(), "a.txt should exist");
    assert!(!base.join("b.txt").exists(), "b.txt should NOT exist");
    assert!(!base.join("c.txt").exists(), "c.txt should NOT exist");
}

#[test]
fn run_touch_creates_outputs_without_executing() {
    let (dir, oxymakefile) = create_three_step_workflow();
    let base = dir.path();

    // --touch: should create output files but not actually run shell commands.
    let output = ox()
        .args(["run", "-f", &oxymakefile, "--touch"])
        .current_dir(base)
        .assert()
        .success();

    let stdout = String::from_utf8_lossy(&output.get_output().stdout);
    assert!(
        stdout.contains("Touched 3 job output(s)"),
        "Expected 3 touched outputs, got: {stdout}"
    );
    // Files should exist but be empty (touched, not computed).
    assert!(base.join("a.txt").exists(), "a.txt should exist");
    assert!(base.join("b.txt").exists(), "b.txt should exist");
    assert!(base.join("c.txt").exists(), "c.txt should exist");
    assert_eq!(
        fs::read_to_string(base.join("a.txt")).unwrap(),
        "",
        "a.txt should be empty (touched, not executed)"
    );
}

#[test]
fn run_forcerun_bypasses_cache() {
    let (dir, oxymakefile) = create_three_step_workflow();
    let base = dir.path();

    // First run: all 3 jobs execute and get cached.
    ox().args(["run", "-f", &oxymakefile])
        .current_dir(base)
        .assert()
        .success();

    // Second run without forcerun: all cached.
    let output = ox()
        .args(["run", "-f", &oxymakefile])
        .current_dir(base)
        .assert()
        .success();
    let stdout = String::from_utf8_lossy(&output.get_output().stdout);
    assert!(
        stdout.contains("3 of 3 job(s) up-to-date"),
        "Expected all cached on second run, got: {stdout}"
    );

    // Third run with --forcerun step_b: step_b and step_c should re-execute.
    let output = ox()
        .args(["run", "-f", &oxymakefile, "--forcerun", "step_b"])
        .current_dir(base)
        .assert()
        .success();
    let stdout = String::from_utf8_lossy(&output.get_output().stdout);
    assert!(
        stdout.contains("2 succeeded"),
        "Expected 2 re-executed (step_b + step_c), got: {stdout}"
    );
}

/// The job `--forcerun` names runs because it was named, the one it takes
/// along because of its upstream (#92).
#[test]
fn run_forcerun_gives_each_job_its_reason() {
    let (dir, oxymakefile) = create_three_step_workflow();
    let run = |options: &[&str]| {
        let output = ox()
            .args(["run", "-f", &oxymakefile, "--json"])
            .args(options)
            .current_dir(dir.path())
            .assert()
            .success();
        String::from_utf8_lossy(&output.get_output().stdout)
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .filter(|event| event["event"] == "job_started")
            .map(|event| format!("{} {}", event["job_id"], event["reason"]))
            .collect::<Vec<_>>()
    };
    run(&[]);
    assert_eq!(
        run(&["--forcerun", "step_b"]),
        [r#""step_b" "forced""#, r#""step_c" "upstream_rebuilt""#]
    );
}

/// A command that only reads creates nothing in a project that never ran, with
/// its source missing or there (#92).
#[test]
fn reading_a_project_that_never_ran_creates_nothing() {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        r#"ox_version = "0.1"

[rule.copy]
input = ["source.txt"]
output = ["copy.txt"]
shell = "cp {input} {output}"
"#,
    )
    .unwrap();
    let files = || {
        let mut names: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    };
    for there in [false, true] {
        if there {
            fs::write(dir.path().join("source.txt"), "data").unwrap();
        }
        let before = files();
        for (command, resolves) in [
            (&["plan"][..], true),
            (&["run", "--dry-run"], true),
            (&["explain", "copy.txt"], true),
            (&["query", "deps(copy)"], false),
            (&["check-consistency"], false),
            (&["lint"], false),
            (&["dag"], false),
            (&["status"], false),
            (&["history"], false),
        ] {
            let output = ox().args(command).current_dir(dir.path()).output().unwrap();
            if resolves {
                assert_eq!(output.status.success(), there, "{command:?}: {output:?}");
            }
            assert_eq!(files(), before, "{command:?}");
        }
    }
}

// ---------------------------------------------------------------------------
// Executor: ray
// ---------------------------------------------------------------------------

/// Regression test for ox-d86d: `--executor ray` should be recognised (not
/// "unknown executor"). It will fail because no Ray dashboard is running, but
/// the error must come from Ray init, not from the executor dispatcher.
#[test]
fn executor_ray_is_recognised() {
    let output = ox()
        .args([
            "run",
            "-f",
            &simple_fixture(),
            "--executor",
            "ray",
            "--ray-address",
            "http://127.0.0.1:19999",
        ])
        .assert()
        .failure();

    let stderr = String::from_utf8_lossy(&output.get_output().stderr);
    assert!(
        !stderr.contains("unknown executor"),
        "ray executor should be wired, but got: {stderr}"
    );
}

// ===========================================================================
// Extended QA suite: wildcard resolution, config, multi-executor, cache,
// error recovery, concurrent execution (ox-xaog)
// ===========================================================================

// ---------------------------------------------------------------------------
// Wildcard resolution edge cases
// ---------------------------------------------------------------------------

/// Multiple wildcards with Cartesian product expansion.
#[test]
fn wildcard_cartesian_product_two_wildcards() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");
    let data_dir = base.join("data");
    let results_dir = base.join("results");
    fs::create_dir_all(&data_dir).unwrap();
    fs::create_dir_all(&results_dir).unwrap();

    // Create source files for 2 samples × 2 methods = 4 combinations.
    for s in &["X", "Y"] {
        for m in &["fast", "slow"] {
            fs::write(data_dir.join(format!("{s}_{m}.csv")), "data").unwrap();
        }
    }

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[config]
sample = ["X", "Y"]
method = ["fast", "slow"]

[rule.all]
input = ["results/{sample}_{method}.txt"]

[rule.process]
input = ["data/{sample}_{method}.csv"]
output = ["results/{sample}_{method}.txt"]
shell = "cp data/{sample}_{method}.csv results/{sample}_{method}.txt"
"#,
    )
    .unwrap();

    let output = ox()
        .args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success();

    let stdout = String::from_utf8_lossy(&output.get_output().stdout);
    assert!(
        stdout.contains("4 succeeded"),
        "Expected 4 jobs (2×2 product), got: {stdout}"
    );
}

/// Zip expansion mode — lists must be equal length, combined 1:1.
#[test]
fn wildcard_zip_expansion() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");
    let data_dir = base.join("data");
    let results_dir = base.join("results");
    fs::create_dir_all(&data_dir).unwrap();
    fs::create_dir_all(&results_dir).unwrap();

    // Zip: sample=["A","B","C"] × tag=["x","y","z"] → 3 jobs (not 9).
    fs::write(data_dir.join("A_x.csv"), "d").unwrap();
    fs::write(data_dir.join("B_y.csv"), "d").unwrap();
    fs::write(data_dir.join("C_z.csv"), "d").unwrap();

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[config]
sample = ["A", "B", "C"]
tag = ["x", "y", "z"]

[rule.process]
input = ["data/{sample}_{tag}.csv"]
output = ["results/{sample}_{tag}.txt"]
expand = "zip"
shell = "cp data/{sample}_{tag}.csv results/{sample}_{tag}.txt"
"#,
    )
    .unwrap();

    // Run targeting all process outputs explicitly via the zip-expanded outputs.
    let output = ox()
        .args([
            "run",
            "-f",
            oxymakefile.to_str().unwrap(),
            "results/A_x.txt",
            "results/B_y.txt",
            "results/C_z.txt",
        ])
        .current_dir(base)
        .assert()
        .success();

    let stdout = String::from_utf8_lossy(&output.get_output().stdout);
    assert!(
        stdout.contains("3 succeeded"),
        "Expected 3 jobs (zip, not product), got: {stdout}"
    );

    // Verify only the zipped pairs exist, not cross-products.
    assert!(base.join("results/A_x.txt").exists());
    assert!(base.join("results/B_y.txt").exists());
    assert!(base.join("results/C_z.txt").exists());
    assert!(!base.join("results/A_y.txt").exists());
}

/// Single sample — degenerate case where config has only one element.
#[test]
fn wildcard_single_sample() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");
    fs::create_dir_all(base.join("data")).unwrap();
    fs::write(base.join("data/only.csv"), "d").unwrap();

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[config]
sample = ["only"]

[rule.all]
input = ["out/{sample}.txt"]

[rule.process]
input = ["data/{sample}.csv"]
output = ["out/{sample}.txt"]
shell = "cp data/{sample}.csv out/{sample}.txt"
"#,
    )
    .unwrap();

    ox().args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success()
        .stdout(predicates::str::contains("1 succeeded"));

    assert!(base.join("out/only.txt").exists());
}

/// Empty config list results in nothing to do.
#[test]
fn wildcard_empty_config_list() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");
    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[config]
sample = []

[rule.all]
input = ["out/{sample}.txt"]

[rule.process]
input = ["data/{sample}.csv"]
output = ["out/{sample}.txt"]
shell = "cp data/{sample}.csv out/{sample}.txt"
"#,
    )
    .unwrap();

    // Empty config list means no targets — nothing to do.
    ox().args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success()
        .stdout(predicates::str::contains("Nothing to do"));
}

// ---------------------------------------------------------------------------
// Config: profiles
// ---------------------------------------------------------------------------

/// Profile applies --no-cache flag from the Oxymakefile.
#[test]
fn profile_applies_no_cache() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[profile.fresh]
no_cache = true

[rule.step_a]
output = ["a.txt"]
shell = "echo hello > a.txt"

[rule.all]
input = ["a.txt"]
"#,
    )
    .unwrap();

    // First run: executes.
    ox().args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success()
        .stdout(predicates::str::contains("1 succeeded"));

    // Second run without profile: cached.
    ox().args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success()
        .stdout(predicates::str::contains("up-to-date"));

    // The plan of that profile says what its run does.
    for (options, jobs) in [(&[][..], 0), (&["--profile", "fresh"][..], 1)] {
        assert_eq!(planned_outputs(base, options).len(), jobs, "{options:?}");
    }

    // Third run with --profile fresh: should re-execute (no cache).
    ox().args([
        "run",
        "-f",
        oxymakefile.to_str().unwrap(),
        "--profile",
        "fresh",
    ])
    .current_dir(base)
    .assert()
    .success()
    .stdout(predicates::str::contains("1 succeeded"));
}

// ---------------------------------------------------------------------------
// Config: --set overrides
// ---------------------------------------------------------------------------

/// The outputs of the jobs `ox plan` lists with these options, sorted.
fn planned_outputs(dir: &std::path::Path, options: &[&str]) -> Vec<String> {
    let output = ox()
        .args(["plan", "--json"])
        .args(options)
        .current_dir(dir)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{options:?}: {stderr}");
    let plan: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let mut outputs: Vec<String> = plan["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|job| job["outputs"].as_array().unwrap())
        .map(|path| path.as_str().unwrap().to_owned())
        .collect();
    outputs.sort();
    outputs
}

/// `--set` and `--profile` reach the default targets, a target written with
/// `{config.X}`, and the plan (#96). The targets used to keep the values of
/// the file: the run stopped, or built what the options had replaced.
#[test]
fn options_change_what_is_built_by_default() {
    let workflow = r#"ox_version = "0.1"

[config]
work = "out"
sample = ["a", "b"]

[profile.big.set]
work = "big"

[rule.all]
input = ["{config.work}/{sample}.txt"]

[rule.make]
output = ["{config.work}/{sample}.txt"]
shell = "echo {sample} > {output}"
"#;
    let cases: [(&[&str], &[&str]); 5] = [
        (&["--set", "work=other"], &["other/a.txt", "other/b.txt"]),
        (&["--set", "sample=c"], &["out/c.txt"]),
        (&["--profile", "big"], &["big/a.txt", "big/b.txt"]),
        // The command line wins over the profile.
        (
            &["--profile", "big", "--set", "work=last"],
            &["last/a.txt", "last/b.txt"],
        ),
        (
            &["{config.work}/a.txt", "--set", "work=other"],
            &["other/a.txt"],
        ),
    ];
    for (options, expected) in cases {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("Oxymakefile.toml"), workflow).unwrap();
        assert_eq!(planned_outputs(dir.path(), options), expected);

        ox().arg("run")
            .args(options)
            .current_dir(dir.path())
            .assert()
            .success()
            .stdout(predicates::str::contains(format!(
                "{} succeeded",
                expected.len()
            )));
        let mut built: Vec<String> = ["out", "other", "big", "last"]
            .iter()
            .filter_map(|name| Some((name, fs::read_dir(dir.path().join(name)).ok()?)))
            .flat_map(|(name, files)| {
                files.map(move |file| {
                    format!("{name}/{}", file.unwrap().file_name().to_string_lossy())
                })
            })
            .collect();
        built.sort();
        assert_eq!(built, expected, "{options:?}");
    }

    // What would change nothing is a mistake, for the plan too.
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("Oxymakefile.toml"), workflow).unwrap();
    for command in ["run", "plan"] {
        for (options, message) in [
            (["--profile", "bgi"], "available: big"),
            (["--set", "work"], "expected KEY=VALUE"),
            (["--set", "cache_validation=never"], "cache_validation"),
        ] {
            ox().arg(command)
                .args(options)
                .current_dir(dir.path())
                .assert()
                .failure()
                .stderr(predicates::str::contains(message));
        }
    }
    assert!(!dir.path().join("out").exists());
}

/// A job asks for what the options say, as its command does (#96). It used
/// to ask for the value of the file.
#[test]
fn options_change_the_resources_a_job_asks_for() {
    for (options, asked) in [
        (&[][..], "4G"),
        (&["--set", "mem=8G"], "8G"),
        (&["--profile", "big"], "16G"),
        (&["--profile", "big", "--set", "mem=8G"], "8G"),
    ] {
        let dir = TempDir::new().unwrap();
        fs::write(
            dir.path().join("Oxymakefile.toml"),
            r#"ox_version = "0.1"

[config]
mem = "4G"

[profile.big.set]
mem = "16G"

[rule.make]
output = ["asked.txt"]
resources = { mem = "{config.mem}" }
shell = "echo {resources.mem} {config.mem} > {output}"
"#,
        )
        .unwrap();
        ox().arg("run")
            .args(options)
            .current_dir(dir.path())
            .assert()
            .success();
        assert_eq!(
            fs::read_to_string(dir.path().join("asked.txt")).unwrap(),
            format!("{asked} {asked}\n"),
            "{options:?}"
        );
    }
}

/// `--set` overrides a config list — explicit target bypasses aggregation rule.
#[test]
fn set_overrides_config_list() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");
    fs::create_dir_all(base.join("data")).unwrap();
    fs::write(base.join("data/Z.csv"), "z_data").unwrap();

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[config]
sample = ["A", "B"]

[rule.process]
input = ["data/{sample}.csv"]
output = ["out/{sample}.txt"]
shell = "cp data/{sample}.csv out/{sample}.txt"
"#,
    )
    .unwrap();

    // With --set sample=Z and explicit target: resolve using overridden config.
    let output = ox()
        .args([
            "run",
            "--dry-run",
            "-f",
            oxymakefile.to_str().unwrap(),
            "--set",
            "sample=Z",
            "out/Z.txt",
        ])
        .current_dir(base)
        .assert()
        .success();

    let stdout = String::from_utf8_lossy(&output.get_output().stdout);
    assert!(
        stdout.contains("1 job(s) would execute"),
        "Expected 1 job for explicit target with --set, got: {stdout}"
    );
}

// ---------------------------------------------------------------------------
// Multiple samples in a diamond DAG
// ---------------------------------------------------------------------------

/// Diamond DAG: two intermediate rules converge on a final target.
#[test]
fn diamond_dag_converges_correctly() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.all]
input = ["merged.txt"]

[rule.source]
output = ["source.txt"]
shell = "echo source > source.txt"

[rule.left]
input = ["source.txt"]
output = ["left.txt"]
shell = "cat source.txt > left.txt && echo left >> left.txt"

[rule.right]
input = ["source.txt"]
output = ["right.txt"]
shell = "cat source.txt > right.txt && echo right >> right.txt"

[rule.merge]
input = ["left.txt", "right.txt"]
output = ["merged.txt"]
shell = "cat left.txt right.txt > merged.txt"
"#,
    )
    .unwrap();

    ox().args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success()
        .stdout(predicates::str::contains("4 succeeded"));

    let content = fs::read_to_string(base.join("merged.txt")).unwrap();
    assert!(
        content.contains("left"),
        "merged.txt should contain left branch"
    );
    assert!(
        content.contains("right"),
        "merged.txt should contain right branch"
    );
}

// ---------------------------------------------------------------------------
// Cache behavior
// ---------------------------------------------------------------------------

/// Cache hit on second run: all jobs are cached and reported as up-to-date.
#[test]
fn cache_hit_second_run_all_cached() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");
    fs::create_dir_all(base.join("data")).unwrap();
    fs::write(base.join("data/A.csv"), "data_a").unwrap();
    fs::write(base.join("data/B.csv"), "data_b").unwrap();

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[config]
sample = ["A", "B"]

[rule.all]
input = ["out/{sample}.txt"]

[rule.process]
input = ["data/{sample}.csv"]
output = ["out/{sample}.txt"]
shell = "cp data/{sample}.csv out/{sample}.txt"
"#,
    )
    .unwrap();

    // First run: 2 jobs execute.
    ox().args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success()
        .stdout(predicates::str::contains("2 succeeded"));

    // Second run: all cached.
    ox().args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success()
        .stdout(predicates::str::contains("up-to-date"));
}

// ---------------------------------------------------------------------------
// Rule-name filtering: --rule
// ---------------------------------------------------------------------------

/// `--rule` filter restricts execution to matching rule names.
#[test]
fn rule_name_filter() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");
    fs::create_dir_all(base.join("data")).unwrap();
    fs::write(base.join("data/A.csv"), "d").unwrap();
    fs::write(base.join("data/B.csv"), "d").unwrap();

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[config]
sample = ["A", "B"]

[rule.all]
input = ["out/{sample}.txt"]

[rule.process]
input = ["data/{sample}.csv"]
output = ["out/{sample}.txt"]
shell = "cp data/{sample}.csv out/{sample}.txt"
"#,
    )
    .unwrap();

    // --rule process should show 2 jobs (both samples).
    let output = ox()
        .args([
            "run",
            "--dry-run",
            "-f",
            oxymakefile.to_str().unwrap(),
            "--rule",
            "process",
        ])
        .current_dir(base)
        .assert()
        .success();

    let stdout = String::from_utf8_lossy(&output.get_output().stdout);
    assert!(
        stdout.contains("2 job(s) would execute"),
        "Expected 2 jobs for --rule process, got: {stdout}"
    );
}

// ---------------------------------------------------------------------------
// Cache validation strategies
// ---------------------------------------------------------------------------

/// `--cache-validation hash` forces hash-based validation.
#[test]
fn cache_validation_hash_strategy() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.step_a]
output = ["a.txt"]
shell = "echo hello > a.txt"

[rule.all]
input = ["a.txt"]
"#,
    )
    .unwrap();

    // Run with hash validation.
    ox().args([
        "run",
        "-f",
        oxymakefile.to_str().unwrap(),
        "--cache-validation",
        "hash",
    ])
    .current_dir(base)
    .assert()
    .success()
    .stdout(predicates::str::contains("1 succeeded"));

    // Second run should cache even with hash validation.
    ox().args([
        "run",
        "-f",
        oxymakefile.to_str().unwrap(),
        "--cache-validation",
        "hash",
    ])
    .current_dir(base)
    .assert()
    .success()
    .stdout(predicates::str::contains("up-to-date"));
}

/// `--cache-validation mtime+hash` hybrid strategy.
#[test]
fn cache_validation_mtime_plus_hash() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.step_a]
output = ["a.txt"]
shell = "echo hello > a.txt"

[rule.all]
input = ["a.txt"]
"#,
    )
    .unwrap();

    ox().args([
        "run",
        "-f",
        oxymakefile.to_str().unwrap(),
        "--cache-validation",
        "mtime+hash",
    ])
    .current_dir(base)
    .assert()
    .success()
    .stdout(predicates::str::contains("1 succeeded"));

    ox().args([
        "run",
        "-f",
        oxymakefile.to_str().unwrap(),
        "--cache-validation",
        "mtime+hash",
    ])
    .current_dir(base)
    .assert()
    .success()
    .stdout(predicates::str::contains("up-to-date"));
}

// ---------------------------------------------------------------------------
// Error recovery: --keep-going
// ---------------------------------------------------------------------------

/// `--keep-going` continues execution on independent branches after a failure.
#[test]
fn keep_going_continues_independent_branches() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");

    // Two independent branches: failing_branch and ok_branch.
    // With --keep-going, ok_branch should still execute.
    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.all]
input = ["fail.txt", "ok.txt"]

[rule.failing_step]
output = ["fail.txt"]
shell = "exit 1"

[rule.ok_step]
output = ["ok.txt"]
shell = "echo ok > ok.txt"
"#,
    )
    .unwrap();

    let output = ox()
        .args(["run", "-k", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .failure();

    let stdout = String::from_utf8_lossy(&output.get_output().stdout);
    // ok_step should still have run despite failing_step.
    assert!(
        stdout.contains("1 succeeded") || stdout.contains("1 failed"),
        "Expected keep-going to run independent branches, got: {stdout}"
    );
    assert!(
        base.join("ok.txt").exists(),
        "ok.txt should exist — ok_step should run despite failing_step"
    );
}

/// Without --keep-going, failure in one branch may prevent reporting.
#[test]
fn no_keep_going_fails_on_first_error() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.step_a]
output = ["a.txt"]
shell = "exit 1"

[rule.all]
input = ["a.txt"]
"#,
    )
    .unwrap();

    ox().args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .failure()
        .stdout(predicates::str::contains("1 failed"));
}

// ---------------------------------------------------------------------------
// Concurrent execution: -j N
// ---------------------------------------------------------------------------

/// `-j 4` runs multiple independent jobs concurrently.
#[test]
fn concurrent_execution_j4() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");

    // Four independent jobs — with -j 4 they should all run concurrently.
    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.all]
input = ["a.txt", "b.txt", "c.txt", "d.txt"]

[rule.job_a]
output = ["a.txt"]
shell = "echo a > a.txt"

[rule.job_b]
output = ["b.txt"]
shell = "echo b > b.txt"

[rule.job_c]
output = ["c.txt"]
shell = "echo c > c.txt"

[rule.job_d]
output = ["d.txt"]
shell = "echo d > d.txt"
"#,
    )
    .unwrap();

    ox().args(["run", "-j", "4", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success()
        .stdout(predicates::str::contains("4 succeeded"));

    for f in &["a.txt", "b.txt", "c.txt", "d.txt"] {
        assert!(base.join(f).exists(), "{f} should exist");
    }
}

/// `-j 2` limits concurrency to 2 on a 4-job independent DAG.
#[test]
fn concurrent_execution_j2_limits_parallelism() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.all]
input = ["a.txt", "b.txt", "c.txt", "d.txt"]

[rule.job_a]
output = ["a.txt"]
shell = "echo a > a.txt"

[rule.job_b]
output = ["b.txt"]
shell = "echo b > b.txt"

[rule.job_c]
output = ["c.txt"]
shell = "echo c > c.txt"

[rule.job_d]
output = ["d.txt"]
shell = "echo d > d.txt"
"#,
    )
    .unwrap();

    // -j 2: still completes all 4, but serializes into 2 waves.
    ox().args(["run", "-j", "2", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success()
        .stdout(predicates::str::contains("4 succeeded"));
}

/// Process-wide child counters must not let an allocating job lend resource
/// figures to a trivial neighbour running in the same `-j 2` window.
#[test]
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn concurrent_local_benchmarks_measure_each_child() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    fs::write(
        base.join("Oxymakefile.toml"),
        r#"ox_version = "0.1"

[rule.all]
input = ["allocated.txt", "trivial.txt"]

[rule.allocate]
output = ["allocated.txt"]
benchmark = "allocate.tsv"
shell = "while [ ! -f trivial.started ]; do sleep 0.01; done; python3 -c 'import time; x = bytearray(64 * 1024 * 1024); open(\"allocated.ready\", \"w\").close(); time.sleep(0.2); open(\"allocated.txt\", \"w\").write(\"allocated\")'"

[rule.trivial]
output = ["trivial.txt"]
benchmark = "trivial.tsv"
shell = "touch trivial.started; while [ ! -f allocated.ready ]; do sleep 0.01; done; sleep 0.3; printf trivial > trivial.txt"
"#,
    )
    .unwrap();

    ox().args(["run", "-j", "2"])
        .current_dir(base)
        .assert()
        .success()
        .stdout(predicates::str::contains("2 succeeded"));

    let (allocated, allocated_cpu) = local_benchmark_usage(&base.join("allocate.tsv"));
    let (trivial, trivial_cpu) = local_benchmark_usage(&base.join("trivial.tsv"));
    // 64 MiB touched allocation plus interpreter: accept 64..192 MiB on
    // macOS and Linux, while the shell-only neighbour must stay below 32 MiB.
    assert!(
        (64.0..192.0).contains(&allocated),
        "allocated: {allocated} MiB"
    );
    assert!((0.0..32.0).contains(&trivial), "trivial: {trivial} MiB");
    assert!(trivial > 0.0);
    let db = ox_state::db::StateDb::open(&base.join(".oxymake/state.db")).unwrap();
    let run_id = db.list_runs().unwrap()[0].id.clone();
    let history = ox()
        .args(["history", "--run-id", &run_id, "--json"])
        .current_dir(base)
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let rows: Vec<serde_json::Value> = String::from_utf8(history)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    for (rule, rss, cpu) in [
        ("allocate", allocated, allocated_cpu),
        ("trivial", trivial, trivial_cpu),
    ] {
        let row = rows.iter().find(|r| r["rule_name"] == rule).unwrap();
        let mib = row["peak_mem_mb"].as_u64().expect("history RSS");
        assert!((mib as f64 - rss).abs() <= 1.01, "{row}");
        // The same child's CPU time reaches history, in milliseconds.
        let cpu_ms = row["cpu_time_ms"].as_u64().expect("history CPU time");
        assert!(
            (cpu_ms as f64 / 1000.0 - cpu).abs() <= 0.002,
            "{row} vs {cpu}"
        );
        assert!(row["node"].is_null(), "{row}");
    }
    let text = ox()
        .args(["history", "--run-id", &run_id])
        .current_dir(base)
        .env("NO_COLOR", "1")
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let text = String::from_utf8(text).unwrap();
    assert!(text.contains("MEM MiB"));
    for row in rows {
        let fields: Vec<_> = text
            .lines()
            .find(|line| line.starts_with(row["job_id"].as_str().unwrap()))
            .unwrap()
            .split_whitespace()
            .collect();
        assert_eq!(
            fields[fields.len() - 2].parse::<u64>().unwrap(),
            row["peak_mem_mb"].as_u64().unwrap()
        );
    }
}

/// Fork-mode warm dispatch usage must cross both publication paths: benchmark
/// TSV and the SQLite-backed history row. The second dispatch shares the same
/// retained template but must not inherit the first child's allocation peak.
#[test]
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn warm_fork_usage_reaches_benchmark_and_job_history() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();
    fs::write(
        base.join("warm_usage.py"),
        r#"def allocate():
    allocation = bytearray(64 * 1024 * 1024)
    for offset in range(0, len(allocation), 4096):
        allocation[offset] = 1
    return {"size": len(allocation)}

def trivial(previous):
    return {"ok": len(previous) > 0}
"#,
    )
    .unwrap();
    fs::write(
        base.join("Oxymakefile.toml"),
        r#"ox_version = "0.1"

[rule.allocate]
output = ["allocated.json"]
benchmark = "allocate.tsv"
call = "warm_usage:allocate"

[rule.trivial]
input = [{ path = "allocated.json", name = "previous" }]
output = ["trivial.json"]
benchmark = "trivial.tsv"
call = "warm_usage:trivial"
"#,
    )
    .unwrap();

    ox().args(["run", "trivial.json", "--warm-workers", "fork"])
        .current_dir(base)
        .assert()
        .success()
        .stdout(predicates::str::contains("2 succeeded"));

    let (allocated_rss, allocated_cpu) = local_benchmark_usage(&base.join("allocate.tsv"));
    let (trivial_rss, trivial_cpu) = local_benchmark_usage(&base.join("trivial.tsv"));
    assert!(allocated_cpu >= 0.0 && trivial_cpu >= 0.0);
    assert!(
        allocated_rss > trivial_rss + 32.0,
        "warm child peaks were not dispatch-local: allocated={allocated_rss}, trivial={trivial_rss}"
    );

    let db = ox_state::db::StateDb::open(&base.join(".oxymake/state.db")).unwrap();
    let run_id = db.list_runs().unwrap()[0].id.clone();
    let rows = db.job_history_for_run(&run_id).unwrap();
    for (rule, rss) in [("allocate", allocated_rss), ("trivial", trivial_rss)] {
        let row = rows.iter().find(|row| row.rule_name == rule).unwrap();
        let history_mib = row.peak_mem_mb.expect("warm fork history RSS");
        assert!(
            (history_mib as f64 - rss).abs() <= 1.01,
            "history/TSV mismatch for {rule}: history={history_mib}, TSV={rss}"
        );
    }
}

/// Serial cold launches also publish measured RSS and CPU.
#[test]
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn serial_local_benchmark_measures_child() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    fs::write(
        base.join("Oxymakefile.toml"),
        r#"ox_version = "0.1"

[rule.serial]
output = ["serial.txt"]
benchmark = "serial.tsv"
shell = "printf serial > serial.txt"
"#,
    )
    .unwrap();

    ox().args(["run", "-j", "1"])
        .current_dir(base)
        .assert()
        .success()
        .stdout(predicates::str::contains("1 succeeded"));

    // Parsing both fields rejects missing measurements ("-"). A short child
    // may legitimately have CPU time rounded to zero in the TSV.
    let (rss, _) = local_benchmark_usage(&base.join("serial.tsv"));
    assert!(rss > 0.0);
}

// ---------------------------------------------------------------------------
// Explain command
// ---------------------------------------------------------------------------

/// `explain` shows the dependency chain for a target.
#[test]
fn explain_shows_dependency_chain() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");
    fs::create_dir_all(base.join("data")).unwrap();
    fs::write(base.join("data/A.csv"), "d").unwrap();

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[config]
sample = ["A"]

[rule.all]
input = ["results/{sample}.txt"]

[rule.process]
input = ["data/{sample}.csv"]
output = ["results/{sample}.txt"]
shell = "cp data/{sample}.csv results/{sample}.txt"
"#,
    )
    .unwrap();

    ox().args([
        "explain",
        "results/A.txt",
        "-f",
        oxymakefile.to_str().unwrap(),
    ])
    .current_dir(base)
    .assert()
    .success()
    .stdout(predicates::str::contains("process"));
}

/// `explain --json` outputs JSON format.
#[test]
fn explain_json_output() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");
    fs::create_dir_all(base.join("data")).unwrap();
    fs::write(base.join("data/A.csv"), "d").unwrap();

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[config]
sample = ["A"]

[rule.all]
input = ["results/{sample}.txt"]

[rule.process]
input = ["data/{sample}.csv"]
output = ["results/{sample}.txt"]
shell = "cp data/{sample}.csv results/{sample}.txt"
"#,
    )
    .unwrap();

    let output = ox()
        .args([
            "explain",
            "--json",
            "results/A.txt",
            "-f",
            oxymakefile.to_str().unwrap(),
        ])
        .current_dir(base)
        .output()
        .expect("command should run");

    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let _parsed: serde_json::Value =
        serde_json::from_str(&stdout).expect("explain --json should produce valid JSON");
}

/// A missing intermediate must not truncate `explain` at an existing final output.
#[test]
fn explain_resolves_full_chain_when_intermediate_output_is_missing() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();
    let oxymakefile = write_two_rule_workflow(base);
    assert!(run_two_rule_workflow(base, &oxymakefile).contains("2 succeeded"));

    fs::remove_file(base.join("a.txt")).unwrap();
    let output = ox()
        .args([
            "explain",
            "b.txt",
            "--json",
            "-f",
            oxymakefile.to_str().unwrap(),
        ])
        .current_dir(base)
        .output()
        .expect("explain should run");
    assert!(output.status.success(), "explain failed: {output:?}");
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let rules: Vec<_> = json["chain"]
        .as_array()
        .unwrap()
        .iter()
        .map(|job| job["rule"].as_str().unwrap())
        .collect();
    assert_eq!(rules, ["b", "a"]);

    // The full dependency explanation does not promise that every job runs:
    // identical rebuilt bytes let the consumer pass its normal cache check.
    let run = observe_run(base, &oxymakefile);
    assert_eq!(run.started_jobs, ["a"]);
    assert_eq!((run.succeeded, run.skipped), (1, 1));
}

// ---------------------------------------------------------------------------
// Query command
// ---------------------------------------------------------------------------

/// `query deps(X)` shows dependencies of a rule.
#[test]
fn query_deps_shows_dependencies() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");

    // Use a static DAG (no wildcards) so deps resolve deterministically.
    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.all]
input = ["c.txt"]

[rule.step_a]
output = ["a.txt"]
shell = "echo a > a.txt"

[rule.step_b]
input = ["a.txt"]
output = ["b.txt"]
shell = "cat a.txt > b.txt"

[rule.step_c]
input = ["b.txt"]
output = ["c.txt"]
shell = "cat b.txt > c.txt"
"#,
    )
    .unwrap();

    // Query deps of c.txt — should include b.txt (and transitively a.txt).
    ox().args(["query", "deps(c.txt)", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success()
        .stdout(predicates::str::contains("b.txt"));
}

// ---------------------------------------------------------------------------
// DAG visualization
// ---------------------------------------------------------------------------

/// `dag` command produces output.
#[test]
fn dag_produces_output() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");
    fs::create_dir_all(base.join("data")).unwrap();
    fs::write(base.join("data/A.csv"), "d").unwrap();

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[config]
sample = ["A"]

[rule.all]
input = ["results/{sample}.txt"]

[rule.process]
input = ["data/{sample}.csv"]
output = ["results/{sample}.txt"]
shell = "cp data/{sample}.csv results/{sample}.txt"
"#,
    )
    .unwrap();

    ox().args(["dag", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success();
}

// ---------------------------------------------------------------------------
// Multiple rules in a chain with wildcards
// ---------------------------------------------------------------------------

/// Multi-step pipeline with wildcards flows correctly through the DAG.
#[test]
fn multi_step_wildcard_pipeline() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");
    fs::create_dir_all(base.join("raw")).unwrap();
    fs::write(base.join("raw/A.dat"), "raw_a").unwrap();
    fs::write(base.join("raw/B.dat"), "raw_b").unwrap();

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[config]
sample = ["A", "B"]

[rule.all]
input = ["final/{sample}.out"]

[rule.clean]
input = ["raw/{sample}.dat"]
output = ["cleaned/{sample}.dat"]
shell = "mkdir -p cleaned && cp raw/{sample}.dat cleaned/{sample}.dat"

[rule.transform]
input = ["cleaned/{sample}.dat"]
output = ["final/{sample}.out"]
shell = "mkdir -p final && cp cleaned/{sample}.dat final/{sample}.out"
"#,
    )
    .unwrap();

    ox().args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success()
        .stdout(predicates::str::contains("4 succeeded"));

    assert!(base.join("final/A.out").exists());
    assert!(base.join("final/B.out").exists());
}

// ---------------------------------------------------------------------------
// Verbose output
// ---------------------------------------------------------------------------

/// `-v` flag enables verbose output showing job details.
#[test]
fn verbose_output_shows_job_details() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.step_a]
output = ["a.txt"]
shell = "echo hello > a.txt"

[rule.all]
input = ["a.txt"]
"#,
    )
    .unwrap();

    let output = ox()
        .args(["run", "-v", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success();

    let stderr = String::from_utf8_lossy(&output.get_output().stderr);
    // Verbose mode should show job execution details on stderr.
    assert!(
        stderr.contains("step_a") || stderr.contains("exit"),
        "Verbose mode should show job details on stderr, got: {stderr}"
    );
}

// ---------------------------------------------------------------------------
// Timings
// ---------------------------------------------------------------------------

/// `--timings` flag shows per-phase timing breakdown.
#[test]
fn timings_flag_shows_breakdown() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.step_a]
output = ["a.txt"]
shell = "echo hello > a.txt"

[rule.all]
input = ["a.txt"]
"#,
    )
    .unwrap();

    let output = ox()
        .args(["run", "--timings", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success();

    let stderr = String::from_utf8_lossy(&output.get_output().stderr);
    // --timings should produce timing information on stderr.
    assert!(
        stderr.contains("ms") || stderr.contains("µs") || stderr.contains("s"),
        "Timings should show duration info on stderr, got: {stderr}"
    );
}

// ---------------------------------------------------------------------------
// Forcerun with regex pattern
// ---------------------------------------------------------------------------

/// `--forcerun /regex/` matches rule names by regex.
#[test]
fn forcerun_regex_pattern() {
    let dir = TempDir::new().unwrap();
    let base = dir.path();

    let oxymakefile = base.join("Oxymakefile.toml");

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.all]
input = ["c.txt"]

[rule.step_a]
output = ["a.txt"]
shell = "echo step_a > a.txt"

[rule.step_b]
input = ["a.txt"]
output = ["b.txt"]
shell = "cat a.txt > b.txt && echo step_b >> b.txt"

[rule.step_c]
input = ["b.txt"]
output = ["c.txt"]
shell = "cat b.txt > c.txt && echo step_c >> c.txt"
"#,
    )
    .unwrap();

    // First run.
    ox().args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(base)
        .assert()
        .success();

    // Forcerun with regex matching step_a and step_b.
    let output = ox()
        .args([
            "run",
            "-f",
            oxymakefile.to_str().unwrap(),
            "--forcerun",
            "/step_[ab]/",
        ])
        .current_dir(base)
        .assert()
        .success();

    let stdout = String::from_utf8_lossy(&output.get_output().stdout);
    // step_a, step_b forced + step_c cascades = 3 re-executed.
    assert!(
        stdout.contains("3 succeeded"),
        "Expected 3 re-executed with regex forcerun, got: {stdout}"
    );
}

// ---------------------------------------------------------------------------
// translate — default surface (no -o) writes files and prints summary
// ---------------------------------------------------------------------------

#[test]
fn translate_default_writes_translated_file_next_to_input() {
    let tmp = TempDir::new().unwrap();
    let input = tmp.path().join("Snakefile");
    fs::write(
        &input,
        r#"rule process:
    input:
        "data/{sample}.csv"
    output:
        "results/{sample}.txt"
    shell:
        "sort {input} > {output}"
"#,
    )
    .unwrap();

    ox().args(["translate", input.to_str().unwrap()])
        .assert()
        .success()
        .stderr(predicates::str::contains("translated: 1 rules"))
        .stderr(predicates::str::contains("includes: 0 files NOT followed"));

    let expected = tmp.path().join("Snakefile.translated.toml");
    assert!(
        expected.exists(),
        "expected {} to exist",
        expected.display()
    );
    let body = fs::read_to_string(&expected).unwrap();
    assert!(body.contains("[rule.process]"), "body: {body}");

    let esc = tmp
        .path()
        .join("Snakefile.translated.toml.escalations.toml");
    assert!(
        !esc.exists(),
        "no escalations expected — {} should not exist",
        esc.display()
    );
}

#[test]
fn translate_default_exits_non_zero_when_escalations_present() {
    let tmp = TempDir::new().unwrap();
    let input = tmp.path().join("Snakefile");
    fs::write(
        &input,
        r#"report: "report.html"

rule process:
    input:
        "data/{sample}.csv"
    output:
        "results/{sample}.txt"
    shell:
        "sort {input} > {output}"
"#,
    )
    .unwrap();

    let output = ox()
        .args(["translate", input.to_str().unwrap()])
        .assert()
        .code(2);

    let stderr = String::from_utf8_lossy(&output.get_output().stderr);
    assert!(stderr.contains("translated: 1 rules"), "stderr: {stderr}");
    assert!(
        stderr.contains("escalation"),
        "expected escalation hint in stderr, got: {stderr}"
    );

    let esc = tmp
        .path()
        .join("Snakefile.translated.toml.escalations.toml");
    assert!(
        esc.exists(),
        "escalation file should be written even on non-zero exit"
    );
}

#[test]
fn translate_counts_unsupported_top_level_constructs() {
    let tmp = TempDir::new().unwrap();
    let input = tmp.path().join("Snakefile");
    fs::write(
        &input,
        r#"from os import path
import sys

rule process:
    input:
        "data/{sample}.csv"
    output:
        "results/{sample}.txt"
    shell:
        "sort {input} > {output}"
"#,
    )
    .unwrap();

    let output = ox()
        .args(["translate", input.to_str().unwrap()])
        .assert()
        .success();

    let stderr = String::from_utf8_lossy(&output.get_output().stderr);
    assert!(
        stderr.contains("dropped: 2 unsupported top-level constructs"),
        "stderr: {stderr}"
    );
}

#[test]
fn translate_counts_includes_not_followed() {
    let tmp = TempDir::new().unwrap();
    let input = tmp.path().join("Snakefile");
    fs::write(
        &input,
        r#"include: "common.smk"
include: "utils.smk"

rule process:
    input:
        "data/{sample}.csv"
    output:
        "results/{sample}.txt"
    shell:
        "sort {input} > {output}"
"#,
    )
    .unwrap();

    let output = ox()
        .args(["translate", input.to_str().unwrap()])
        .assert()
        .success();

    let stderr = String::from_utf8_lossy(&output.get_output().stderr);
    assert!(
        stderr.contains("includes: 2 files NOT followed"),
        "stderr: {stderr}"
    );
}

// ---------------------------------------------------------------------------
// translate — unsupported constructs and --lossy
// ---------------------------------------------------------------------------

#[test]
fn translate_checkpoint_fails_without_lossy() {
    let dir = TempDir::new().unwrap();
    let snakefile = dir.path().join("Snakefile");
    fs::write(
        &snakefile,
        "\ncheckpoint split:\n    output:\n        \"x.txt\"\n    shell:\n        \"echo\"\n",
    )
    .unwrap();

    ox().args(["translate", snakefile.to_str().unwrap()])
        .assert()
        .failure()
        .stderr(predicates::str::contains(
            "unsupported construct 'checkpoint'",
        ))
        .stderr(predicates::str::contains("use --lossy to opt out"));

    // No output file should be written when translation is rejected.
    let translated = dir.path().join("Snakefile.translated.toml");
    assert!(
        !translated.exists(),
        "rejected Snakefile should not produce {}",
        translated.display()
    );
}

#[test]
fn translate_checkpoint_succeeds_with_lossy() {
    let dir = TempDir::new().unwrap();
    let snakefile = dir.path().join("Snakefile");
    fs::write(
        &snakefile,
        "\ncheckpoint split:\n    output:\n        \"x.txt\"\n    shell:\n        \"echo\"\n",
    )
    .unwrap();

    ox().args(["translate", "--lossy", snakefile.to_str().unwrap()])
        .assert()
        .success();
}

// ---------------------------------------------------------------------------
// run — -j 0 must be rejected at parse time (H27)
// ---------------------------------------------------------------------------

#[test]
fn run_rejects_zero_jobs() {
    // `-j 0` used to be accepted and hung forever: the scheduler's
    // semaphore never issued a single permit. It must be a clap-level
    // parse error, before any scheduling starts.
    ox().args(["run", "-j", "0"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("invalid value '0'"));
}

// ---------------------------------------------------------------------------
// run --report-json (H28 — documented stable in STATUS.md, must exist)
// ---------------------------------------------------------------------------

#[test]
fn run_report_json_writes_ndjson_file() {
    let dir = TempDir::new().unwrap();

    let oxymakefile = dir.path().join("Oxymakefile.toml");
    let data_dir = dir.path().join("data");
    fs::create_dir_all(&data_dir).unwrap();
    fs::write(data_dir.join("A.csv"), "hello\n").unwrap();

    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[config]
samples = ["A"]

[rule.all]
input = ["results/{sample}.txt"]

[rule.process]
input = ["data/{sample}.csv"]
output = ["results/{sample}.txt"]
shell = "mkdir -p results && cp data/{sample}.csv results/{sample}.txt"
"#,
    )
    .unwrap();

    let report = dir.path().join("report.ndjson");
    ox().args([
        "run",
        "--report-json",
        report.to_str().unwrap(),
        "-f",
        oxymakefile.to_str().unwrap(),
    ])
    .current_dir(dir.path())
    .assert()
    .success();

    let content = fs::read_to_string(&report).expect("--report-json must write the file");
    assert!(!content.is_empty(), "report file must not be empty");
    for line in content.lines() {
        let v: serde_json::Value =
            serde_json::from_str(line).expect("each line must be valid JSON");
        assert!(v.get("event").is_some(), "each event has a discriminator");
    }
    assert!(
        content.lines().any(|l| l.contains("run_started")),
        "report must contain run_started"
    );
}

const CACHED_CHAIN: &str = r#"[rule.all]
input = ["second.txt"]

[rule.first]
output = ["first.txt"]
shell = "printf 1 > first.txt"

[rule.second]
input = ["first.txt"]
output = ["second.txt"]
shell = "cat first.txt > second.txt"
"#;

fn cached_run_events(dir: &std::path::Path, extra: &[&str]) -> Vec<serde_json::Value> {
    let output = ox()
        .args(["run", "--json"])
        .args(extra)
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .filter(|line| line.starts_with('{'))
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// The all-cached fast path emits the scheduler's order: every `job_planned`
/// right after `run_started`, before any job settles.
#[test]
fn fully_cached_run_plans_every_job_before_skipping_any() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("Oxymakefile.toml"), CACHED_CHAIN).unwrap();
    ox().arg("run").current_dir(dir.path()).assert().success();

    let events: Vec<String> = cached_run_events(dir.path(), &[])
        .iter()
        .map(|line| line["event"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        events,
        [
            "run_started",
            "job_planned",
            "job_planned",
            "job_skipped",
            "job_skipped",
            "run_completed"
        ]
    );
}

/// `all_cached` means every skipped job was a cache hit. A job excluded by
/// `--until` or `--omit-from` was skipped without being a hit, so a run whose
/// other jobs were all cached is a plain `success`.
#[test]
fn not_selected_skips_do_not_make_a_run_all_cached() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("Oxymakefile.toml"), CACHED_CHAIN).unwrap();
    ox().arg("run").current_dir(dir.path()).assert().success();

    for selector in [["--until", "first"], ["--omit-from", "second"]] {
        let events = cached_run_events(dir.path(), &selector);
        let skips: Vec<&str> = events
            .iter()
            .filter(|line| line["event"] == "job_skipped")
            .map(|line| line["reason"].as_str().unwrap())
            .collect();
        assert_eq!(skips, ["cached", "not selected"], "{selector:?}");
        let terminal = events.last().unwrap();
        assert_eq!(terminal["event"], "run_completed");
        assert_eq!(terminal["status"], "success", "{selector:?}");
    }

    let all_hits = cached_run_events(dir.path(), &[]);
    assert_eq!(all_hits.last().unwrap()["status"], "all_cached");
}

/// The same holds when the run goes through the scheduler (a selected job has
/// to run): the excluded job is `not selected`, and state.db does not record
/// it as a cache hit.
#[test]
fn scheduled_run_reports_excluded_jobs_as_not_selected() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("Oxymakefile.toml"), CACHED_CHAIN).unwrap();
    ox().arg("run").current_dir(dir.path()).assert().success();
    fs::remove_file(dir.path().join("first.txt")).unwrap();

    let events = cached_run_events(dir.path(), &["--omit-from", "second"]);
    let settled: Vec<(&str, &str)> = events
        .iter()
        .filter(|line| line["event"] == "job_completed" || line["event"] == "job_skipped")
        .map(|line| {
            (
                line["job_id"].as_str().unwrap(),
                line["reason"].as_str().unwrap_or(""),
            )
        })
        .collect();
    assert_eq!(settled.len(), 2, "{settled:?}");
    assert!(settled.contains(&("second", "not selected")), "{settled:?}");
    let started = events.first().unwrap();
    assert_eq!(started["event"], "run_started");
    assert_eq!(started["cached"], 0);

    // Both runs can start within the same second: name this one.
    let run_id = started["run_id"].as_str().unwrap();
    let output = ox()
        .args(["status", "--json", "--units", "--run", run_id])
        .current_dir(dir.path())
        .output()
        .unwrap();
    assert!(output.status.success());
    let status: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let units = status["units"].as_array().unwrap();
    let excluded = units
        .iter()
        .find(|unit| unit["job_id"] == "second")
        .expect("the excluded job has a unit");
    assert_ne!(excluded["cache_hit"], true, "{excluded}");
}

#[test]
fn default_event_log_records_plans_and_the_all_cached_terminal_outcome() {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        r#"ox_version = "0.1"

[rule.all]
input = ["out.txt"]

[rule.make]
output = ["out.txt"]
shell = "printf done > out.txt"
"#,
    )
    .unwrap();

    ox().arg("run").current_dir(dir.path()).assert().success();
    ox().arg("run").current_dir(dir.path()).assert().success();

    let events_dir = dir.path().join(".oxymake/events");
    let mut logs: Vec<_> = fs::read_dir(&events_dir)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "ndjson")
        })
        .collect();
    logs.sort_by_key(|path| fs::metadata(path).unwrap().modified().unwrap());

    let event_streams: Vec<Vec<serde_json::Value>> = logs
        .iter()
        .map(|path| {
            let content = fs::read_to_string(path).unwrap();
            assert!(
                !content.is_empty(),
                "published event log {} must not be empty",
                path.display()
            );
            let lines: Vec<serde_json::Value> = content
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(lines.first().unwrap()["event"], "run_started");
            lines
        })
        .collect();
    assert_eq!(event_streams.len(), 2);
    let run_ids: Vec<&str> = event_streams
        .iter()
        .map(|lines| lines[0]["run_id"].as_str().unwrap())
        .collect();
    assert_ne!(run_ids[0], run_ids[1]);
    for (path, run_id) in logs.iter().zip(&run_ids) {
        assert_eq!(run_id.len(), 40);
        let uuid = uuid::Uuid::parse_str(run_id.strip_prefix("run-").unwrap()).unwrap();
        assert_eq!(uuid.get_version_num(), 4);
        assert_eq!(path.file_stem().unwrap().to_str().unwrap(), *run_id);
    }
    let db = ox_state::db::StateDb::open(&dir.path().join(".oxymake/state.db")).unwrap();
    let db_ids: std::collections::HashSet<String> = db
        .list_runs()
        .unwrap()
        .into_iter()
        .map(|run| run.id)
        .collect();
    assert_eq!(db_ids, run_ids.iter().map(|id| (*id).to_string()).collect());
    let normal_run = event_streams
        .iter()
        .find(|lines| lines.iter().any(|line| line["event"] == "job_completed"))
        .expect("cache-miss run event log");
    let normal_started = normal_run.first().unwrap();
    assert!(normal_started["run_id"].as_str().is_some());
    assert_eq!(normal_started["workflow_path"], "Oxymakefile.toml");
    assert_eq!(normal_started["total_jobs"], 1);

    let content = fs::read_to_string(logs.last().expect("cached run event log")).unwrap();
    let lines: Vec<serde_json::Value> = content
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(lines.first().unwrap()["event"], "run_started");
    assert!(lines.iter().all(|line| {
        line["schema_version"] == 1
            && line["ts"]
                .as_str()
                .is_some_and(|ts| ts.contains('T') && ts.ends_with('Z'))
    }));
    assert!(lines.iter().any(|line| line["event"] == "job_planned"));
    assert!(lines.iter().any(|line| line["event"] == "job_skipped"));
    let terminal = lines.last().unwrap();
    assert_eq!(terminal["event"], "run_completed");
    assert_eq!(terminal["status"], "all_cached");

    ox().args(["clean", "--events", "--dry-run", "--json"])
        .current_dir(dir.path())
        .assert()
        .success()
        .stdout(predicates::str::contains("retained event log"));
    ox().args(["clean", "--events", "--yes"])
        .current_dir(dir.path())
        .assert()
        .success();
    assert!(fs::read_dir(&events_dir).unwrap().next().is_none());
}

#[test]
fn default_event_log_records_failed_terminal_outcome() {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        "[rule.fail]\noutput = [\"out.txt\"]\nshell = \"exit 3\"\n",
    )
    .unwrap();

    ox().args(["run", "out.txt"])
        .current_dir(dir.path())
        .timeout(std::time::Duration::from_secs(30))
        .assert()
        .code(1);

    let events = only_event_log(dir.path());
    let failed = events
        .iter()
        .find(|event| event["event"] == "job_failed")
        .expect("the failing rule must report job_failed");
    assert_eq!(failed["exit_code"], 3);
    let terminal = events.last().unwrap();
    assert_eq!(terminal["event"], "run_completed");
    assert_eq!(terminal["status"], "failed");
}

fn only_event_log(dir: &std::path::Path) -> Vec<serde_json::Value> {
    let logs: Vec<_> = fs::read_dir(dir.join(".oxymake/events"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(logs.len(), 1, "one published journal for one run");
    assert_eq!(logs[0].extension().unwrap(), "ndjson");
    fs::read_to_string(&logs[0])
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[test]
#[cfg(unix)]
fn default_event_log_records_interrupted_terminal_outcome() {
    use std::process::{Command as StdCommand, Stdio};
    use std::time::{Duration, Instant};

    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("Oxymakefile.toml"),
        "[rule.slow]\noutput = [\"out.txt\"]\nshell = \"touch started.txt && sleep 60 && touch out.txt\"\n",
    )
    .unwrap();
    let mut child = StdCommand::new(env!("CARGO_BIN_EXE_oxymake"))
        .args(["run", "out.txt"])
        .current_dir(dir.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    // Dispatch follows signal-handler installation. Wait for the shell rather
    // than sleeping a fixed interval that can race startup on a busy machine.
    let deadline = Instant::now() + Duration::from_secs(30);
    while !dir.path().join("started.txt").exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "run exited before dispatch"
        );
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("job did not start within 30 s");
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(
        StdCommand::new("kill")
            .args(["-INT", &child.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    assert_eq!(wait_for_exit(&mut child, 15).code(), Some(130));

    let events = only_event_log(dir.path());
    let cancelled = events
        .iter()
        .position(|event| event["event"] == "job_cancelled")
        .expect("SIGINT must cancel the running job");
    let terminal = events.last().unwrap();
    assert_eq!(terminal["event"], "run_completed");
    assert_eq!(terminal["status"], "interrupted");
    assert!(cancelled < events.len() - 1);
}

#[test]
fn run_report_json_unwritable_path_fails_cleanly() {
    let dir = TempDir::new().unwrap();
    let oxymakefile = dir.path().join("Oxymakefile.toml");
    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.all]
input = ["out.txt"]

[rule.make]
output = ["out.txt"]
shell = "touch out.txt"
"#,
    )
    .unwrap();

    ox().args([
        "run",
        "--report-json",
        "/nonexistent-dir/report.ndjson",
        "-f",
        oxymakefile.to_str().unwrap(),
    ])
    .current_dir(dir.path())
    .assert()
    .failure()
    .stderr(predicates::str::contains("failed to create report file"));
}

// ---------------------------------------------------------------------------
// include expansion end-to-end (H29)
// ---------------------------------------------------------------------------

#[test]
fn run_executes_rule_from_included_file() {
    let dir = TempDir::new().unwrap();

    fs::write(
        dir.path().join("lib.toml"),
        r#"
[rule.copy]
input = ["data/{sample}.csv"]
output = ["results/{sample}.txt"]
shell = "mkdir -p results && cp data/{sample}.csv results/{sample}.txt"
"#,
    )
    .unwrap();

    let oxymakefile = dir.path().join("Oxymakefile.toml");
    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"
include = ["lib.toml"]

[config]
samples = ["A"]

[rule.all]
input = ["results/{sample}.txt"]
"#,
    )
    .unwrap();

    let data_dir = dir.path().join("data");
    fs::create_dir_all(&data_dir).unwrap();
    fs::write(data_dir.join("A.csv"), "hello\n").unwrap();

    ox().args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(dir.path())
        .assert()
        .success();

    assert!(
        dir.path().join("results/A.txt").exists(),
        "rule from included file must execute"
    );
}

// ---------------------------------------------------------------------------
// SIGTERM graceful shutdown (B8 — `ox cancel` sends SIGTERM to `ox run`)
// ---------------------------------------------------------------------------

/// `ox run` must handle SIGTERM on the same graceful path as SIGINT:
/// print the interrupt message, cancel children, and exit — instead of
/// dying on the default disposition and orphaning job subprocesses (B8).
#[test]
#[cfg(unix)]
fn run_handles_sigterm_gracefully() {
    use std::process::{Command as StdCommand, Stdio};
    use std::time::{Duration, Instant};

    let dir = TempDir::new().unwrap();
    let oxymakefile = dir.path().join("Oxymakefile.toml");
    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.all]
input = ["out.txt"]

[rule.slow]
output = ["out.txt"]
shell = "touch started.txt && sleep 30 && touch out.txt"
"#,
    )
    .unwrap();

    let mut child = StdCommand::new(env!("CARGO_BIN_EXE_oxymake"))
        .args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(dir.path())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn ox run");

    // Wait until the slow job has actually started (sentinel file). The
    // signal handler is installed before jobs dispatch, so this guarantees
    // SIGTERM arrives after installation rather than during startup.
    let sentinel = dir.path().join("started.txt");
    let start_deadline = Instant::now() + Duration::from_secs(30);
    while !sentinel.exists() {
        if let Some(status) = child.try_wait().expect("try_wait") {
            panic!("ox run exited before the job started: {status:?}");
        }
        if Instant::now() > start_deadline {
            let _ = child.kill();
            panic!("slow job did not start within 30 s");
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    // Send SIGTERM — what `ox cancel` does.
    StdCommand::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .expect("send SIGTERM");

    // The process must exit on its own well before the 30 s job would end.
    let deadline = Instant::now() + Duration::from_secs(15);
    let status = loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("ox run did not exit within 15 s of SIGTERM");
        }
        std::thread::sleep(Duration::from_millis(100));
    };

    // Graceful path: the interrupt message was printed (the default
    // SIGTERM disposition kills the process before any output).
    let mut stderr = String::new();
    use std::io::Read;
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(
        stderr.contains("Interrupted"),
        "SIGTERM must take the graceful shutdown path; stderr: {stderr:?}, status: {status:?}"
    );
}

// ---------------------------------------------------------------------------
// Bounded interruption (#4 — the ledger never keeps a `running` row behind)
// ---------------------------------------------------------------------------

/// Read `(id, status)` for every job row of `session_id` in a state DB.
#[cfg(unix)]
fn jobs_of_session(db_path: &std::path::Path, session_id: &str) -> Vec<(String, String)> {
    let conn = rusqlite::Connection::open(db_path).expect("open state.db");
    let mut stmt = conn
        .prepare("SELECT id, status FROM jobs WHERE session_id = ?1")
        .expect("prepare");
    let rows = stmt
        .query_map([session_id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })
        .expect("query");
    rows.map(|r| r.expect("row")).collect()
}

/// The single session recorded in a state DB (this fixture only ever runs one).
#[cfg(unix)]
fn only_session(db_path: &std::path::Path) -> (String, String) {
    let conn = rusqlite::Connection::open(db_path).expect("open state.db");
    let mut stmt = conn
        .prepare("SELECT id, status FROM sessions")
        .expect("prepare");
    let rows: Vec<(String, String)> = stmt
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .expect("query")
        .map(|r| r.expect("row"))
        .collect();
    assert_eq!(rows.len(), 1, "fixture must record exactly one session");
    rows.into_iter().next().unwrap()
}

/// Spawn `ox run` on a job that ignores SIGTERM and wait until it is live.
#[cfg(unix)]
fn spawn_sigterm_deaf_run(
    dir: &std::path::Path,
    grace_secs: &str,
) -> (std::process::Child, std::path::PathBuf) {
    use std::process::{Command as StdCommand, Stdio};
    use std::time::{Duration, Instant};

    let oxymakefile = dir.join("Oxymakefile.toml");
    // The trap makes the job's shell deaf to SIGTERM: it records the signal
    // in `term-seen.txt` and keeps looping; the inner sleeps die on the group
    // signal but the shell (and the process group) stays alive, so only
    // SIGKILL ends it. `job.pid` lets the test check the process is gone.
    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.all]
input = ["out.txt"]

[rule.deaf]
output = ["out.txt"]
shell = "echo $$ > job.pid; trap 'touch term-seen.txt' TERM; touch started.txt; while true; do sleep 0.2; done"
"#,
    )
    .unwrap();

    let child = StdCommand::new(env!("CARGO_BIN_EXE_oxymake"))
        .args(["run", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(dir)
        .env("OX_SHUTDOWN_GRACE_SECS", grace_secs)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn ox run");

    let sentinel = dir.join("started.txt");
    let deadline = Instant::now() + Duration::from_secs(30);
    while !sentinel.exists() {
        if Instant::now() > deadline {
            panic!("deaf job did not start within 30 s");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    // The signal handler is installed before dispatch; give the scheduler a
    // moment to reach its select! loop.
    std::thread::sleep(Duration::from_millis(200));

    (child, dir.join(".oxymake/state.db"))
}

/// `kill -0`: true while a process with this PID exists (zombies included,
/// which is why callers poll — the parent `ox run` is gone and init reaps).
#[cfg(unix)]
fn pid_alive(pid: u32) -> bool {
    std::process::Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

#[cfg(unix)]
fn wait_for_exit(child: &mut std::process::Child, secs: u64) -> std::process::ExitStatus {
    use std::time::{Duration, Instant};
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            return status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("ox run did not exit within {secs} s");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// A single SIGINT on a job that ignores SIGTERM must still terminate within
/// the shutdown grace period: the child is SIGKILLed, its row lands on
/// `cancelled`, the session stays `interrupted`, and nothing is left
/// `running` (#4, hole 2).
#[test]
#[cfg(unix)]
fn interrupt_escalates_to_sigkill_and_leaves_no_running_row() {
    use std::process::Command as StdCommand;

    use std::time::{Duration, Instant};

    let dir = TempDir::new().unwrap();
    let (mut child, db_path) = spawn_sigterm_deaf_run(dir.path(), "2");
    let job_pid: u32 = fs::read_to_string(dir.path().join("job.pid"))
        .expect("job.pid")
        .trim()
        .parse()
        .expect("job pid");

    let signalled_at = Instant::now();
    StdCommand::new("kill")
        .args(["-INT", &child.id().to_string()])
        .status()
        .expect("send SIGINT");

    // Grace is 2 s; allow generous margin for CI scheduling.
    wait_for_exit(&mut child, 40);
    let elapsed = signalled_at.elapsed();

    // The run must have waited out the grace period before killing: exiting
    // earlier means the child was never escalated and is leaked. (A lower
    // bound with a little slack for timer granularity.)
    assert!(
        elapsed >= Duration::from_millis(1800),
        "ox run exited {elapsed:?} after SIGINT, before the 2 s grace elapsed — no escalation happened"
    );
    // SIGTERM was delivered first (the trap ran), then SIGKILL ended the shell.
    assert!(
        dir.path().join("term-seen.txt").exists(),
        "the job never saw SIGTERM: graceful cancellation did not reach it"
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while pid_alive(job_pid) {
        assert!(
            Instant::now() < deadline,
            "job process {job_pid} is still alive after ox run exited: it was not SIGKILLed"
        );
        std::thread::sleep(Duration::from_millis(100));
    }

    let (session_id, session_status) = only_session(&db_path);
    assert_eq!(
        session_status, "interrupted",
        "a signalled session must stay 'interrupted'"
    );

    let jobs = jobs_of_session(&db_path, &session_id);
    assert!(
        !jobs.iter().any(|(_, st)| st == "running"),
        "no row of the interrupted session may stay 'running': {jobs:?}"
    );
    assert!(
        jobs.iter()
            .any(|(id, st)| id == "deaf" && st == "cancelled"),
        "the SIGKILLed job must be recorded 'cancelled': {jobs:?}"
    );
}

/// Two quick signals force-exit with 130 — and the force-exit path must
/// terminalize this session's rows before it calls `process::exit` (#4,
/// hole 1).
#[test]
#[cfg(unix)]
fn double_interrupt_force_exits_without_leaving_running_rows() {
    use std::os::unix::process::ExitStatusExt;
    use std::process::Command as StdCommand;
    use std::time::Duration;

    let dir = TempDir::new().unwrap();
    // A long grace keeps the run parked in graceful shutdown, so the second
    // signal is what ends it.
    let (mut child, db_path) = spawn_sigterm_deaf_run(dir.path(), "600");

    let pid = child.id().to_string();
    StdCommand::new("kill")
        .args(["-INT", &pid])
        .status()
        .expect("send first SIGINT");
    std::thread::sleep(Duration::from_millis(500));
    StdCommand::new("kill")
        .args(["-INT", &pid])
        .status()
        .expect("send second SIGINT");

    let status = wait_for_exit(&mut child, 30);
    assert_eq!(
        status.code(),
        Some(130),
        "a second signal must force-exit with 130 (signal: {:?})",
        status.signal()
    );

    let (session_id, session_status) = only_session(&db_path);
    assert_eq!(session_status, "interrupted");

    let jobs = jobs_of_session(&db_path, &session_id);
    assert!(
        !jobs.iter().any(|(_, st)| st == "running"),
        "force-exit must not leave a 'running' row behind: {jobs:?}"
    );

    // The orphaned job's process group is not this test's business (the
    // force-exit path is deliberately ledger-only), but leave nothing behind.
    if let Ok(pid) = fs::read_to_string(dir.path().join("job.pid")) {
        let _ = StdCommand::new("kill").args(["-KILL", pid.trim()]).status();
    }
}

/// After a job fails (no `--keep-going`) the run stops dispatching and lets
/// the jobs already running finish. A Ctrl+C in that phase must still cancel
/// them with the bounded shutdown — it used to be ignored until the force-exit,
/// leaving a SIGTERM-deaf sibling alive and its row `running` (#4, QA round 2).
#[test]
#[cfg(unix)]
fn interrupt_during_post_failure_wait_cancels_running_siblings() {
    use std::process::{Command as StdCommand, Stdio};
    use std::time::{Duration, Instant};

    let dir = TempDir::new().unwrap();
    let oxymakefile = dir.path().join("Oxymakefile.toml");
    fs::write(
        &oxymakefile,
        r#"ox_version = "0.1"

[rule.all]
input = ["fail.txt", "deaf.txt"]

[rule.fail]
output = ["fail.txt"]
shell = "touch fail-started.txt; sleep 1; exit 1"

[rule.deaf]
output = ["deaf.txt"]
shell = "echo $$ > job.pid; trap ': > term-seen.txt' TERM; touch started.txt; while true; do sleep 0.2; done"
"#,
    )
    .unwrap();

    let mut child = StdCommand::new(env!("CARGO_BIN_EXE_oxymake"))
        .args(["run", "-j", "2", "-f", oxymakefile.to_str().unwrap()])
        .current_dir(dir.path())
        .env("OX_SHUTDOWN_GRACE_SECS", "2")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn ox run");

    let db_path = dir.path().join(".oxymake/state.db");
    let deadline = Instant::now() + Duration::from_secs(30);
    while !dir.path().join("started.txt").exists() {
        assert!(
            Instant::now() < deadline,
            "deaf job did not start within 30 s"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let job_pid: u32 = fs::read_to_string(dir.path().join("job.pid"))
        .expect("job.pid")
        .trim()
        .parse()
        .expect("job pid");

    // Wait for the failure verdict on `fail`. The ledger writes that row
    // while the scheduler may still be handling the completion, before it is
    // back waiting on the running sibling, so the interrupt below can land in
    // either phase.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let conn = rusqlite::Connection::open(&db_path).expect("open state.db");
        let failed: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM jobs WHERE id = 'fail' AND status = 'failed'",
                [],
                |r| r.get(0),
            )
            .unwrap_or(0);
        if failed == 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "fail job did not fail within 30 s"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        child.try_wait().expect("try_wait").is_none(),
        "the run must still be waiting on the running sibling"
    );

    let signalled_at = Instant::now();
    StdCommand::new("kill")
        .args(["-INT", &child.id().to_string()])
        .status()
        .expect("send SIGINT");
    let status = wait_for_exit(&mut child, 40);
    let elapsed = signalled_at.elapsed();

    // A job did fail: that verdict outranks the interruption in the exit code.
    assert_eq!(status.code(), Some(1), "a run with a failed job exits 1");
    assert!(
        elapsed < Duration::from_secs(20),
        "SIGINT during the post-failure wait was ignored: run took {elapsed:?} to exit"
    );
    assert!(
        dir.path().join("term-seen.txt").exists(),
        "the running sibling never saw SIGTERM"
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while pid_alive(job_pid) {
        assert!(
            Instant::now() < deadline,
            "sibling {job_pid} is still alive after ox run exited"
        );
        std::thread::sleep(Duration::from_millis(100));
    }

    let (session_id, session_status) = only_session(&db_path);
    assert_eq!(session_status, "interrupted");
    let jobs = jobs_of_session(&db_path, &session_id);
    assert!(
        jobs.iter()
            .any(|(id, st)| id == "deaf" && st == "cancelled"),
        "the interrupted sibling must be recorded 'cancelled': {jobs:?}"
    );
    assert!(
        !jobs.iter().any(|(_, st)| st == "running"),
        "no row may stay 'running': {jobs:?}"
    );
}

#[test]
fn clean_events_refuses_live_session_unless_forced() {
    let dir = TempDir::new().unwrap();
    let events = dir.path().join(".oxymake/events");
    fs::create_dir_all(&events).unwrap();
    let log = events.join("run-test.ndjson");
    fs::write(&log, "{}\n").unwrap();
    let temporary = events.join(".run-test.ndjson.tmp-123-0");
    fs::write(&temporary, "").unwrap();
    fs::File::options()
        .write(true)
        .open(&temporary)
        .unwrap()
        .set_times(
            fs::FileTimes::new()
                .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(600)),
        )
        .unwrap();
    let db = ox_state::db::StateDb::open(&dir.path().join(".oxymake/state.db")).unwrap();
    let sid = db
        .create_session(std::process::id(), "localhost", None)
        .unwrap();
    db.close().unwrap();

    ox().args(["clean", "--events", "--yes"])
        .current_dir(dir.path())
        .assert()
        .failure()
        .stderr(predicates::str::contains("live session"));
    assert!(log.exists());
    assert!(temporary.exists());
    ox().args(["clean", "--events", "--yes", "--force"])
        .current_dir(dir.path())
        .assert()
        .success();
    assert!(!log.exists());
    assert!(!temporary.exists());
    let db = ox_state::db::StateDb::open(&dir.path().join(".oxymake/state.db")).unwrap();
    assert!(db.active_sessions().unwrap().iter().any(|s| s.id == sid));
}

#[test]
fn clean_events_removes_only_old_temporaries_and_lists_dry_run() {
    let dir = TempDir::new().unwrap();
    let events = dir.path().join(".oxymake/events");
    fs::create_dir_all(&events).unwrap();
    let old = events.join(".run-old.ndjson.tmp-123-0");
    let recent = events.join(".run-recent.ndjson.tmp-123-1");
    let unrelated = events.join(".run-other.ndjson.tmp-invalid");
    for path in [&old, &recent, &unrelated] {
        fs::write(path, "").unwrap();
    }
    let past = std::time::SystemTime::now() - std::time::Duration::from_secs(600);
    for path in [&old, &unrelated] {
        fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_times(fs::FileTimes::new().set_modified(past))
            .unwrap();
    }
    ox().args(["clean", "--events", "--dry-run", "--json"])
        .current_dir(dir.path())
        .assert()
        .success()
        .stdout(predicates::str::contains(".run-old.ndjson.tmp-123-0"));
    assert!(old.exists());
    assert!(recent.exists());
    ox().args(["clean", "--events", "--yes", "--json"])
        .current_dir(dir.path())
        .assert()
        .success()
        .stdout(predicates::str::contains("\"event_logs\": 1"));
    assert!(!old.exists());
    assert!(recent.exists());
    assert!(unrelated.exists());
}
