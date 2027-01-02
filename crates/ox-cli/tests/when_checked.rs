//! A `when` that can never match is refused under schema 2 and warned about
//! under schema 1 (#107), and schema 1 names the rule keys it ignores (#110).
//!
//! Every test starts the real program, because the answer is a matter of
//! exit code, of stdout against stderr, and of the configuration the command
//! resolved the file with — none of which a unit test on the parser sees.

use assert_cmd::Command;
use std::{fs, path::Path, time::Duration};

/// The five lines of the table of #107: the condition, what the message must
/// name besides the rule and the key, and how many values are at fault.
const DEFECTS: &[(&str, &str, usize)] = &[
    (
        r#"{ op = "in", field = "s", values = ["@typo"] }"#,
        "no list `typo`",
        1,
    ),
    (
        r#"{ op = "not_in", field = "s", values = ["@typo"] }"#,
        "no list `typo`",
        1,
    ),
    (
        r#"{ op = "in", field = "s", values = [1, 3] }"#,
        "not a string",
        2,
    ),
    (
        r#"{ op = "eq", field = "nosuch", value = "1" }"#,
        "no wildcard `nosuch`",
        1,
    ),
    (
        r#"{ op = "regex", field = "s", pattern = "[" }"#,
        "not a regular expression",
        1,
    ),
];

const SCHEMA_2: &str = "format_version = \"2\"\nox_version = \">=0.1.0\"\n";

fn workflow(header: &str, when: &str) -> String {
    format!(
        "{header}[config]\npicked = [\"1\"]\n\n[rule.a]\noutput = [\"{{s}}.txt\"]\nshell = \"echo {{s}} > {{output}}\"\nwhen = {when}\n"
    )
}

fn write(dir: &Path, body: &str) {
    fs::write(dir.join("Oxymakefile.toml"), body).unwrap();
}

fn ox(dir: &Path) -> Command {
    let mut command = Command::cargo_bin("ox").unwrap();
    command.current_dir(dir).timeout(Duration::from_secs(60));
    command
}

#[test]
fn schema_2_refuses_every_condition_that_can_never_match() {
    for &(when, expected, _) in DEFECTS {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), &workflow(SCHEMA_2, when));
        let output = ox(dir.path()).arg("lint").assert().failure();
        let stderr = String::from_utf8_lossy(&output.get_output().stderr).to_string();
        assert!(stderr.contains(expected), "{when}: {stderr}");
        assert!(stderr.contains("rule `a`"), "{when}: {stderr}");
        assert!(stderr.contains("Oxymakefile.toml"), "{when}: {stderr}");
    }
}

#[test]
fn schema_1_warns_about_the_same_conditions_and_keeps_reading_the_file() {
    for &(when, expected, times) in DEFECTS {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), &workflow("", when));
        let output = ox(dir.path()).arg("lint").assert().success();
        let stderr = String::from_utf8_lossy(&output.get_output().stderr).to_string();
        let stdout = String::from_utf8_lossy(&output.get_output().stdout).to_string();
        // One line per value at fault, and the command prints it once.
        assert_eq!(
            stderr.matches(expected).count(),
            times,
            "{when}: on stderr: {stderr}"
        );
        assert!(!stdout.contains(expected), "{when}: on stdout: {stdout}");
        assert!(stdout.contains("valid"), "{when}: {stdout}");
    }
}

/// Under schema 1 the warning is printed once for the command, whichever
/// command reads the file — not once per rule and not once per target.
#[test]
fn schema_1_says_it_once_per_command() {
    let commands: [&[&str]; 4] = [&["lint"], &["plan", "1.txt"], &["run", "1.txt"], &["dag"]];
    for command in commands {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), &workflow("", DEFECTS[0].0));
        let output = ox(dir.path()).args(command).assert();
        let stderr = String::from_utf8_lossy(&output.get_output().stderr).to_string();
        assert_eq!(
            stderr.matches("no list `typo`").count(),
            1,
            "{command:?}: {stderr}"
        );
    }
}

/// A condition refused under schema 2 leaves the program where any other
/// error of the file leaves it: same exit code, same document on stdout.
#[test]
fn a_refused_condition_answers_like_the_other_errors_of_the_file() {
    let envelope = |body: &str| {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), body);
        let output = ox(dir.path()).args(["lint", "--json"]).assert().failure();
        let code = output.get_output().status.code();
        let stdout = String::from_utf8_lossy(&output.get_output().stdout).to_string();
        let document: serde_json::Value = serde_json::from_str(&stdout).unwrap();
        (code, document)
    };
    let (condition_code, condition) = envelope(&workflow(SCHEMA_2, DEFECTS[0].0));
    // An unknown structural key: the error schema 2 already gave.
    let (key_code, key) = envelope(&format!(
        "{SCHEMA_2}[rule.a]\noutput = [\"1.txt\"]\nshell = \"touch 1.txt\"\ntypo = 1\n"
    ));
    assert_eq!(condition_code, key_code, "exit code");
    assert_eq!(condition_code, Some(1));
    let fields = |document: &serde_json::Value| {
        let mut names: Vec<String> = document.as_object().unwrap().keys().cloned().collect();
        names.sort();
        names
    };
    assert_eq!(fields(&condition), fields(&key));
    assert_eq!(condition["valid"], serde_json::json!(false));
    for document in [&condition, &key] {
        let message = document["errors"][0].as_str().unwrap();
        assert!(message.starts_with("parse error in "), "{message}");
    }
}

/// `ox plan` and `ox run` load a workflow too, and answer the same; so do
/// the commands that take no target. Those that take neither `--set` nor
/// `--profile` refuse every mistake but the missing list.
#[test]
fn every_command_that_loads_a_workflow_refuses_it() {
    let strict: [&[&str]; 3] = [&["lint"], &["plan", "1.txt"], &["run", "1.txt"]];
    let others: [&[&str]; 2] = [&["dag"], &["explain", "1.txt"]];
    let refused = |command: &[&str], (when, expected, _): (&str, &str, usize)| {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), &workflow(SCHEMA_2, when));
        let output = ox(dir.path()).args(command).assert().failure();
        let stderr = String::from_utf8_lossy(&output.get_output().stderr).to_string();
        assert!(stderr.contains(expected), "{command:?}: {stderr}");
        assert!(
            !dir.path().join("1.txt").exists(),
            "{command:?} built the target it refused"
        );
    };
    for command in strict {
        refused(command, DEFECTS[0]);
    }
    for command in strict.into_iter().chain(others) {
        refused(command, DEFECTS[4]);
    }
}

/// A run may have been given its list with `--set`. The commands that read
/// the file afterwards cannot be given it: they say so and keep answering,
/// for the other rules too.
#[test]
fn a_command_that_cannot_be_given_the_list_warns_and_keeps_answering() {
    let dir = tempfile::tempdir().unwrap();
    write(
        dir.path(),
        &format!(
            "{SCHEMA_2}[rule.picked]\noutput = [\"{{s}}.txt\"]\nshell = \"echo {{s}} > {{output}}\"\nwhen = {{ op = \"in\", field = \"s\", values = [\"@given\"] }}\n\n[rule.other]\noutput = [\"other.out\"]\nshell = \"echo x > {{output}}\"\n"
        ),
    );
    ox(dir.path())
        .args(["run", "1.txt", "other.out", "--set", "given=1,2"])
        .assert()
        .success();

    let commands: [&[&str]; 4] = [
        &["explain", "other.out"],
        &["query", "deps(other.out)"],
        &["dag"],
        &["cancel", "other.out"],
    ];
    for command in commands {
        let output = ox(dir.path()).args(command).assert().success();
        let stderr = String::from_utf8_lossy(&output.get_output().stderr).to_string();
        assert_eq!(
            stderr.matches("no list `given`").count(),
            1,
            "{command:?}: {stderr}"
        );
    }
}

/// A list that a profile of the file sets is defined by the file: `ox lint`
/// accepts it, and a run without the profile is still refused.
#[test]
fn a_list_set_by_a_profile_is_accepted_by_lint() {
    let dir = tempfile::tempdir().unwrap();
    write(
        dir.path(),
        &format!(
            "{SCHEMA_2}[profile.big]\nset = {{ given = \"1,2\" }}\n\n[rule.a]\noutput = [\"{{s}}.txt\"]\nshell = \"echo {{s}} > {{output}}\"\nwhen = {{ op = \"in\", field = \"s\", values = [\"@given\"] }}\n"
        ),
    );
    let output = ox(dir.path()).arg("lint").assert().success();
    let stderr = String::from_utf8_lossy(&output.get_output().stderr).to_string();
    assert!(!stderr.contains("no list"), "{stderr}");

    ox(dir.path())
        .args(["plan", "1.txt", "--profile", "big"])
        .assert()
        .success();
    let output = ox(dir.path()).args(["plan", "1.txt"]).assert().failure();
    let stderr = String::from_utf8_lossy(&output.get_output().stderr).to_string();
    assert!(stderr.contains("no list `given`"), "{stderr}");
}

#[test]
fn a_mistake_nested_in_not_inside_and_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let when = r#"{ op = "and", conditions = [
  { op = "eq", field = "s", value = "1" },
  { op = "not", condition = { op = "in", field = "s", values = ["@typo"] } },
] }"#;
    write(dir.path(), &workflow(SCHEMA_2, when));
    let output = ox(dir.path()).arg("lint").assert().failure();
    let stderr = String::from_utf8_lossy(&output.get_output().stderr).to_string();
    assert!(stderr.contains("no list `typo`"), "{stderr}");
}

/// The judgement is made on the configuration the command really uses: the
/// same file is refused by `ox lint` and accepted by a run that provides the
/// list on the command line.
#[test]
fn a_list_set_on_the_command_line_is_not_a_mistake() {
    let dir = tempfile::tempdir().unwrap();
    let body = format!(
        "{SCHEMA_2}[rule.a]\noutput = [\"{{s}}.txt\"]\nshell = \"echo {{s}} > {{output}}\"\nwhen = {{ op = \"in\", field = \"s\", values = [\"@given\"] }}\n"
    );
    write(dir.path(), &body);

    ox(dir.path())
        .args(["plan", "1.txt", "--set", "given=1,2"])
        .assert()
        .success();

    let output = ox(dir.path()).arg("lint").assert().failure();
    let stderr = String::from_utf8_lossy(&output.get_output().stderr).to_string();
    assert!(stderr.contains("no list `given`"), "{stderr}");
}

/// A rule of an included file is named by that file, and the list the
/// included file defines counts.
#[test]
fn an_included_file_brings_its_rules_and_its_lists() {
    let dir = tempfile::tempdir().unwrap();
    write(
        dir.path(),
        &format!("{SCHEMA_2}include = [\"parts.toml\"]\n"),
    );
    fs::write(
        dir.path().join("parts.toml"),
        format!(
            "{SCHEMA_2}[config]\nhere = [\"1\"]\n\n[rule.good]\noutput = [\"good/{{s}}.txt\"]\nshell = \"echo {{s}} > {{output}}\"\nwhen = {{ op = \"in\", field = \"s\", values = [\"@here\"] }}\n\n[rule.bad]\noutput = [\"bad/{{s}}.txt\"]\nshell = \"echo {{s}} > {{output}}\"\nwhen = {{ op = \"in\", field = \"s\", values = [\"@typo\"] }}\n"
        ),
    )
    .unwrap();
    let output = ox(dir.path()).arg("lint").assert().failure();
    let stderr = String::from_utf8_lossy(&output.get_output().stderr).to_string();
    assert!(stderr.contains("no list `typo`"), "{stderr}");
    assert!(stderr.contains("rule `bad`"), "{stderr}");
    assert!(stderr.contains("parts.toml"), "{stderr}");
    assert!(!stderr.contains("rule `good`"), "{stderr}");
}

/// Every operator, written correctly, passes under both schemas.
#[test]
fn a_correct_condition_of_every_op_is_accepted_without_a_word() {
    let conditions = [
        r#"{ op = "in", field = "s", values = ["@picked", "2"] }"#,
        r#"{ op = "not_in", field = "s", values = ["@picked"] }"#,
        r#"{ op = "eq", field = "s", value = "1" }"#,
        r#"{ op = "not_eq", field = "s", value = "1" }"#,
        r#"{ op = "regex", field = "s", pattern = "^[0-9]+$" }"#,
        r#"{ op = "config_eq", key = "mode", value = "fast" }"#,
        r#"{ op = "env_set", var = "CI" }"#,
        r#"{ op = "env_eq", var = "CI", value = "1" }"#,
        r#"{ op = "file_exists", path = "a.txt" }"#,
        r#"{ op = "not", condition = { op = "env_set", var = "CI" } }"#,
        r#"{ op = "and", conditions = [{ op = "eq", field = "s", value = "1" }, { op = "env_set", var = "CI" }] }"#,
        r#"{ op = "or", conditions = [{ op = "in", field = "s", values = ["@picked"] }, { op = "file_exists", path = "a.txt" }] }"#,
    ];
    for header in [SCHEMA_2, ""] {
        for when in conditions {
            let dir = tempfile::tempdir().unwrap();
            write(dir.path(), &workflow(header, when));
            let output = ox(dir.path()).arg("lint").assert().success();
            let stderr = String::from_utf8_lossy(&output.get_output().stderr).to_string();
            assert!(
                !stderr.contains("can never") && !stderr.contains("no list"),
                "{when}: {stderr}"
            );
            assert!(!stderr.contains("no wildcard"), "{when}: {stderr}");
            assert!(!stderr.contains("not a regular"), "{when}: {stderr}");
        }
    }
}

// ---------------------------------------------------------------------------
// Keys schema 1 ignores (#110)
// ---------------------------------------------------------------------------

/// The example of the issue: every key of the rule is misspelled.
#[test]
fn schema_1_names_the_rule_keys_it_ignores() {
    let dir = tempfile::tempdir().unwrap();
    write(
        dir.path(),
        "[rule.a]\noutputs = [\"a.txt\"]\ncommand = \"echo a > a.txt\"\n",
    );
    let output = ox(dir.path()).arg("lint").assert().success();
    let stderr = String::from_utf8_lossy(&output.get_output().stderr).to_string();
    let lines: Vec<&str> = stderr
        .lines()
        .filter(|line| line.contains("schema 1 ignores"))
        .collect();
    assert_eq!(lines.len(), 1, "one line for the rule: {stderr}");
    assert!(lines[0].contains("rule `a`"), "{stderr}");
    assert!(
        lines[0].contains("`outputs` (did you mean `output`?)"),
        "{stderr}"
    );
    // `command` is not close to `shell`, nor to any other accepted name.
    assert!(lines[0].contains("`command`"), "{stderr}");
    assert!(!lines[0].contains("`command` (did you mean"), "{stderr}");
}

#[test]
fn a_rule_without_an_unknown_key_says_nothing() {
    let dir = tempfile::tempdir().unwrap();
    write(
        dir.path(),
        "[rule.a]\noutput = [\"a.txt\"]\nshell = \"echo a > a.txt\"\n",
    );
    let output = ox(dir.path()).arg("lint").assert().success();
    let stderr = String::from_utf8_lossy(&output.get_output().stderr).to_string();
    assert!(!stderr.contains("schema 1 ignores"), "{stderr}");
}

#[test]
fn two_rules_give_two_lines() {
    let dir = tempfile::tempdir().unwrap();
    write(
        dir.path(),
        "[rule.a]\noutputs = [\"a.txt\"]\nshell = \"echo a > a.txt\"\n\n[rule.b]\noutput = [\"b.txt\"]\nshell = \"echo b > b.txt\"\nshel = \"typo\"\n",
    );
    let output = ox(dir.path()).arg("lint").assert().success();
    let stderr = String::from_utf8_lossy(&output.get_output().stderr).to_string();
    let lines: Vec<&str> = stderr
        .lines()
        .filter(|line| line.contains("schema 1 ignores"))
        .collect();
    assert_eq!(lines.len(), 2, "{stderr}");
    assert!(lines[0].contains("rule `a`"), "{stderr}");
    assert!(lines[1].contains("rule `b`"), "{stderr}");
    assert!(
        lines[1].contains("`shel` (did you mean `shell`?)"),
        "{stderr}"
    );
}

/// Under `--json`, stdout holds one document and every line of it parses;
/// nothing meant for a person is printed there.
#[test]
fn json_keeps_the_warnings_off_stdout() {
    let dir = tempfile::tempdir().unwrap();
    write(
        dir.path(),
        "[rule.a]\noutputs = [\"a.txt\"]\ncommand = \"echo a > a.txt\"\n",
    );
    let output = ox(dir.path()).args(["lint", "--json"]).assert().success();
    let stdout = String::from_utf8_lossy(&output.get_output().stdout).to_string();
    assert!(!stdout.contains("warning:"), "{stdout}");
    let document: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(document["valid"], serde_json::json!(true));

    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), &workflow(SCHEMA_2, DEFECTS[0].0));
    let output = ox(dir.path()).args(["lint", "--json"]).assert().failure();
    let stdout = String::from_utf8_lossy(&output.get_output().stdout).to_string();
    let document: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(document["valid"], serde_json::json!(false));
    assert!(
        document["errors"][0]
            .as_str()
            .unwrap()
            .contains("no list `typo`"),
        "{stdout}"
    );
}

/// The warning about schema 1 reads what the operator wrote, not a Rust
/// debug value (#110).
#[test]
fn the_schema_1_warning_quotes_the_declaration_as_written() {
    let rule = "[rule.a]\noutput = [\"a.txt\"]\nshell = \"echo a > a.txt\"\n";

    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), rule);
    let output = ox(dir.path()).arg("lint").assert().success();
    let stderr = String::from_utf8_lossy(&output.get_output().stderr).to_string();
    assert!(stderr.contains("no `ox_version` declared"), "{stderr}");
    assert!(!stderr.contains("ox_version None"), "{stderr}");

    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), &format!("ox_version = \"0.1\"\n{rule}"));
    let output = ox(dir.path()).arg("lint").assert().success();
    let stderr = String::from_utf8_lossy(&output.get_output().stderr).to_string();
    assert!(stderr.contains("`ox_version = \"0.1\"`"), "{stderr}");
    assert!(!stderr.contains("Some("), "{stderr}");
}

/// The file `ox init` writes is schema 1: it must not warn about its own keys.
#[test]
fn the_starter_workflow_gains_no_warning() {
    let dir = tempfile::tempdir().unwrap();
    ox(dir.path()).arg("init").assert().success();
    let output = ox(dir.path()).arg("lint").assert().success();
    let stderr = String::from_utf8_lossy(&output.get_output().stderr).to_string();
    assert!(!stderr.contains("schema 1 ignores"), "{stderr}");
}
