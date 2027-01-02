//! A changed Nix flake invalidates the cache (#112).
//!
//! The rule's reference is a flake reference, not the path of a file:
//! `flake.nix#devShell` names a flake whose `flake.nix` and `flake.lock`
//! decide what `nix develop` installs. Up to 0.11.0 the key held neither, so
//! `nix flake update` left the rule reported as up to date.
//!
//! `nix` is a stand-in here: only the key is in question, and it does not
//! depend on what `nix develop` actually does.
use std::fs;
use std::process::Command;

use assert_cmd::cargo::cargo_bin;
use tempfile::TempDir;

/// Runs the command `nix develop <ref> -c <shell> -c <command>` carries,
/// without a Nix store: skip to the first `-c` and exec the rest.
const NIX_STAND_IN: &str = r#"#!/bin/sh
while [ $# -gt 0 ]; do
  if [ "$1" = "-c" ]; then shift; exec "$@"; fi
  shift
done
exit 0
"#;

const WORKFLOW: &str = r#"format_version = "2"
ox_version = ">=0.7.0"

[rule.one]
output = ["a.txt"]
environment = { nix = "flake.nix#devShell" }
shell = "cp flake.lock a.txt"
"#;

fn project() -> TempDir {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("Oxymakefile.toml"), WORKFLOW).unwrap();
    fs::write(dir.path().join("flake.nix"), "{ outputs = _: {}; }\n").unwrap();
    fs::write(dir.path().join("flake.lock"), "lock 2\n").unwrap();
    let bin = dir.path().join("bin");
    fs::create_dir_all(&bin).unwrap();
    let nix = bin.join("nix");
    fs::write(&nix, NIX_STAND_IN).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&nix, fs::Permissions::from_mode(0o755)).unwrap();
    }
    dir
}

fn run(dir: &TempDir) -> std::process::Output {
    let path = format!(
        "{}:{}",
        dir.path().join("bin").display(),
        std::env::var("PATH").unwrap_or_default()
    );
    Command::new(cargo_bin("ox"))
        .current_dir(dir.path())
        .args(["run", "a.txt"])
        .env("PATH", path)
        .output()
        .unwrap()
}

fn ran(output: &std::process::Output) -> bool {
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    !String::from_utf8_lossy(&output.stdout).contains("1 of 1 job(s) up-to-date")
}

/// The whole route of #112 with the real program: a run, an edited
/// `flake.lock`, a second run. Up to 0.11.0 the second run was a cache hit
/// and `a.txt` kept the former lock.
#[test]
#[cfg_attr(not(unix), ignore = "the stand-in for nix is a shell script")]
fn a_changed_flake_lock_recomputes_the_rule() {
    let dir = project();
    assert!(ran(&run(&dir)), "the first run must compute the rule");
    assert_eq!(
        fs::read_to_string(dir.path().join("a.txt")).unwrap(),
        "lock 2\n"
    );

    // Nothing changed: the cache answers.
    assert!(!ran(&run(&dir)), "an unchanged rule must stay cached");

    fs::write(dir.path().join("flake.lock"), "lock 3\n").unwrap();
    assert!(
        ran(&run(&dir)),
        "a changed flake.lock must recompute the rule"
    );
    assert_eq!(
        fs::read_to_string(dir.path().join("a.txt")).unwrap(),
        "lock 3\n"
    );
}

/// The flake itself, which the reference names with an attribute.
#[test]
#[cfg_attr(not(unix), ignore = "the stand-in for nix is a shell script")]
fn a_changed_flake_recomputes_the_rule() {
    let dir = project();
    assert!(ran(&run(&dir)));
    assert!(!ran(&run(&dir)));
    fs::write(
        dir.path().join("flake.nix"),
        "{ outputs = _: { devShell = 1; }; }\n",
    )
    .unwrap();
    assert!(
        ran(&run(&dir)),
        "a changed flake.nix must recompute the rule"
    );
}
