//! `ox export wdl` writes valid WDL or refuses, naming the rule (#109).

use assert_cmd::Command;
use std::fs;
use tempfile::TempDir;

fn ox() -> Command {
    Command::cargo_bin("oxymake").expect("binary should exist")
}

/// The two rules of issue #109: `b` reads what `a` produces.
const TWO_RULES: &str = r#"
[rule.a]
output = ["a.txt"]
shell = "echo a > {output}"

[rule.b]
input = ["a.txt"]
output = ["b.txt"]
shell = "cat {input} > {output}"
"#;

fn project(toml: &str) -> TempDir {
    let dir = TempDir::new().expect("tempdir");
    fs::write(dir.path().join("Oxymakefile.toml"), toml).expect("write");
    dir
}

#[test]
fn the_export_of_issue_109_names_its_declarations_and_links_its_calls() {
    let dir = project(TWO_RULES);
    let out = ox()
        .current_dir(dir.path())
        .args(["export", "wdl"])
        .assert()
        .success();
    let wdl = String::from_utf8(out.get_output().stdout.clone()).expect("utf-8");

    // The command names the declaration, not `~{input}`, and the output by
    // its literal path: a WDL command cannot refer to an output.
    assert!(wdl.contains("cat ~{input_0} > b.txt"), "{wdl}");
    assert!(!wdl.contains("~{input}"), "{wdl}");
    assert!(!wdl.contains("~{output}"), "{wdl}");
    assert!(wdl.contains("File input_0"), "{wdl}");
    assert!(wdl.contains("File output_0 = \"b.txt\""), "{wdl}");
    // The call of `b` receives the output of `a`, so the dependency holds.
    assert!(wdl.contains("input_0 = a.output_0"), "{wdl}");
}

#[test]
fn the_exported_wdl_translates_back_to_the_same_two_rules() {
    let dir = project(TWO_RULES);
    let wdl_path = dir.path().join("out.wdl");
    ox().current_dir(dir.path())
        .args(["export", "wdl", "-o", "out.wdl"])
        .assert()
        .success();

    let back = dir.path().join("back.toml");
    ox().current_dir(dir.path())
        .args([
            "translate",
            wdl_path.to_str().unwrap(),
            "-o",
            back.to_str().unwrap(),
        ])
        .assert()
        .success();
    let toml = fs::read_to_string(&back).expect("read back");
    assert!(toml.contains("[rule.a]"), "{toml}");
    assert!(toml.contains("[rule.b]"), "{toml}");
    assert!(toml.contains("b.txt"), "{toml}");
}

#[test]
fn two_rules_reading_the_same_external_file_share_one_workflow_input() {
    let dir = project(
        r#"
[rule.one]
input = ["shared.csv"]
output = ["one.txt"]
shell = "cat {input} > {output}"

[rule.two]
input = ["shared.csv"]
output = ["two.txt"]
shell = "wc -l {input} > {output}"
"#,
    );
    let out = ox()
        .current_dir(dir.path())
        .args(["export", "wdl"])
        .assert()
        .success();
    let wdl = String::from_utf8(out.get_output().stdout.clone()).expect("utf-8");
    assert_eq!(
        wdl.matches("File shared_csv = \"shared.csv\"").count(),
        1,
        "{wdl}"
    );
    assert_eq!(wdl.matches("input_0 = shared_csv").count(), 2, "{wdl}");
}

#[test]
fn a_rule_named_like_a_wdl_keyword_is_renamed() {
    let dir = project("[rule.task]\noutput = [\"t.txt\"]\nshell = \"echo > {output}\"\n");
    let out = ox()
        .current_dir(dir.path())
        .args(["export", "wdl"])
        .assert()
        .success();
    let wdl = String::from_utf8(out.get_output().stdout.clone()).expect("utf-8");
    assert!(wdl.contains("task task_ {"), "{wdl}");
    assert!(wdl.contains("call task_"), "{wdl}");
}

/// Each refusal: exit code 1, the rule's name and the reason on stderr,
/// nothing on stdout, and no file written with `-o`.
#[test]
fn a_refusal_names_the_rule_and_writes_nothing() {
    let cases: &[(&str, &str, &str)] = &[
        (
            "[rule.widecard]\ninput = [\"in/{s}.csv\"]\noutput = [\"out/{s}.txt\"]\nshell = \"cp {input} {output}\"\n",
            "rule 'widecard'",
            "wildcard",
        ),
        (
            "[rule.pyblock]\noutput = [\"r.txt\"]\nrun = \"print(1)\"\n",
            "rule 'pyblock'",
            "'run' block",
        ),
        (
            "[rule.scripted]\noutput = [\"s.txt\"]\nscript = \"s.py\"\n",
            "rule 'scripted'",
            "'script' rule",
        ),
        (
            "[rule.called]\noutput = [\"c.txt\"]\ncall = \"mod:func\"\n",
            "rule 'called'",
            "'call' rule",
        ),
        (
            "[rule.condaized]\noutput = [\"c.txt\"]\nshell = \"echo > {output}\"\nenvironment = { conda = \"e.yaml\" }\n",
            "rule 'condaized'",
            "conda environment",
        ),
        (
            "format_version = \"2\"\nox_version = \">=0.1.0\"\n[config]\npicked = [\"1\"]\n[rule.guarded]\noutput = [\"{s}.txt\"]\nshell = \"echo {s} > {output}\"\nwhen = { op = \"in\", field = \"s\", values = [\"1\"] }\n",
            "rule 'guarded'",
            "'when' guard",
        ),
        (
            "[rule.logged]\noutput = [\"p.txt\"]\nshell = \"echo {log} > {output}\"\nlog = { stdout = \"p.log\" }\n",
            "rule 'logged'",
            "{log}",
        ),
        (
            "[rule.varied]\noutput = [\"v.txt\"]\nshell = \"echo > {output}\"\nenv = { SEED = \"1\" }\n",
            "rule 'varied'",
            "environment variables",
        ),
        (
            "[rule.kept]\noutput = [\"k.txt\"]\nshell = \"echo > {output}\"\n[gate.review]\nafter = [\"kept\"]\nbefore = []\nmessage = \"look\"\n",
            "gate 'review'",
            "no WDL equivalent",
        ),
    ];

    for (toml, named, reason) in cases {
        let dir = project(toml);
        let assertion = ox()
            .current_dir(dir.path())
            .args(["export", "wdl", "-o", "out.wdl"])
            .assert()
            .code(1);
        let output = assertion.get_output();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("cannot be exported to WDL 1.0"),
            "{named}: the refusal should say so: {stderr}"
        );
        assert!(
            stderr.contains(named),
            "stderr should name {named}: {stderr}"
        );
        assert!(
            stderr.contains(reason),
            "stderr should give the reason {reason}: {stderr}"
        );
        assert!(
            output.stdout.is_empty(),
            "{named}: stdout should stay empty: {:?}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert!(
            !dir.path().join("out.wdl").exists(),
            "{named}: no file should be written"
        );
    }
}

#[test]
fn the_snakemake_export_is_unchanged() {
    let dir = project(TWO_RULES);
    let out = ox()
        .current_dir(dir.path())
        .args(["export", "snakemake"])
        .assert()
        .success();
    let snake = String::from_utf8(out.get_output().stdout.clone()).expect("utf-8");
    assert!(snake.contains("rule a:"), "{snake}");
    assert!(snake.contains("rule b:"), "{snake}");
    assert!(snake.contains("\"a.txt\""), "{snake}");
    assert!(snake.contains("cat {input} > {output}"), "{snake}");
}

/// The warnings of the file reach the user as they do for `ox run`: on
/// stderr, once, and never in the document on stdout.
#[test]
fn the_warnings_of_the_file_are_printed_beside_the_export() {
    let dir = project(
        "[rule.a]\noutput = [{ path = \"a.txt\", materialize = \"never\" }]\n\
         shell = \"echo a > {output}\"\n",
    );
    let out = ox()
        .current_dir(dir.path())
        .args(["export", "wdl"])
        .assert()
        .success();
    let stderr = String::from_utf8_lossy(&out.get_output().stderr).into_owned();
    let stdout = String::from_utf8_lossy(&out.get_output().stdout).into_owned();
    assert_eq!(stderr.matches("saves no disk write").count(), 1, "{stderr}");
    assert!(!stdout.contains("materialize"), "{stdout}");
}
