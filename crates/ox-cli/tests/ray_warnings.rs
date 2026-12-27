//! What a Ray run does not apply is named before anything is submitted, as a
//! SLURM run names what it leaves out (#86). A key that silently does nothing
//! is a wrong result waiting to be cached.
use std::process::Command;

const WORKFLOW: &str = r#"ox_version = "0.1"
[rule.measured]
output = ["out/{sample}.txt"]
benchmark = "bench/{sample}.tsv"
shell = "mkdir -p out && touch {output}"

[rule.lenient]
output = ["lenient.txt"]
error_strategy = "ignore"
shell = "touch {output}"

[rule.plain]
output = ["plain.txt"]
shell = "touch {output}"
"#;

/// `--dry-run` submits nothing, so no address is needed: the operator is told
/// before the work starts, not after it is cached.
fn dry_run(targets: &[&str]) -> String {
    let project = tempfile::tempdir().unwrap();
    std::fs::write(project.path().join("Oxymakefile.toml"), WORKFLOW).unwrap();
    let output = Command::new(assert_cmd::cargo::cargo_bin("ox"))
        .current_dir(project.path())
        .arg("run")
        .args(targets)
        .args(["--executor", "ray", "--dry-run"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn a_ray_run_names_the_keys_it_does_not_apply_once_per_rule() {
    // Two jobs of the rule `measured`: the operator is told once about it.
    let stderr = dry_run(&["out/s1.txt", "out/s2.txt", "lenient.txt", "plain.txt"]);

    let about = |rule: &str, key: &str| {
        stderr
            .lines()
            .filter(|line| {
                line.starts_with("warning:") && line.contains(rule) && line.contains(key)
            })
            .count()
    };
    assert_eq!(about("'measured'", "benchmark"), 1, "{stderr}");
    assert_eq!(about("'lenient'", "error_strategy"), 1, "{stderr}");
    // A rule that declares neither is not mentioned.
    assert_eq!(
        stderr
            .lines()
            .filter(|line| line.starts_with("warning:") && line.contains("'plain'"))
            .count(),
        0,
        "{stderr}"
    );
    // And what *is* applied is not warned about.
    assert!(
        !stderr.contains("'measured' asks for error_strategy"),
        "{stderr}"
    );
}
