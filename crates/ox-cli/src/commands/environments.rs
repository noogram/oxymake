//! The step of `ox run` that prepares, on the submitting host, the
//! environments the jobs it is about to submit declare.
//!
//! A compute node of many sites — Jean Zay among them — has no route to the
//! network, so nothing in a job script resolves or downloads anything: the
//! submitting host, which shares the project and the home directory with the
//! nodes, does that work first. A refusal or a failure here stops the run
//! before the first `sbatch`, rather than after a wait in the queue (#73).

use std::collections::HashSet;
use std::path::Path;
use std::process::{Command, Stdio};

use anyhow::{Result, bail};
use ox_core::environment::{self, PrepareStep};
use ox_core::model::{ConcreteJob, EnvSpec};

/// Prepare each distinct environment of `jobs` once, in `project_dir`.
///
/// `jobs` are the jobs this run is about to submit, in topological order, so
/// that the rule a message names is the same from one run to the next. One
/// line per environment goes to standard error: standard output carries the
/// event stream under `--json`.
///
/// Returns how many environments were prepared.
///
/// # Errors
///
/// An environment no job script can enter, a file one names that is not
/// there, or a preparation command that failed — each naming the rule, the
/// environment, and what went wrong.
pub(super) fn prepare(jobs: &[&ConcreteJob], project_dir: &Path) -> Result<usize> {
    let mut seen: HashSet<&EnvSpec> = HashSet::new();
    let mut prepared = 0;
    for job in jobs {
        let Some(declared) = job.environment.as_ref() else {
            continue;
        };
        if !seen.insert(declared) {
            continue;
        }
        let named = environment::label(declared);
        let preparation = environment::preparation(declared)
            .map_err(|refused| anyhow::anyhow!("rule '{}' declares {refused}", job.rule))?;
        if preparation.file.is_none() && preparation.steps.is_empty() {
            continue;
        }
        eprintln!("Preparing {named} for rule '{}'", job.rule);
        if let Some(file) = &preparation.file {
            let path = project_dir.join(file);
            if !path.is_file() {
                bail!(
                    "nothing was submitted: rule '{}' declares {named}, and {} is not a file on \
                     this host; a compute node cannot fetch it",
                    job.rule,
                    path.display()
                );
            }
        }
        for step in &preparation.steps {
            run(step, project_dir, &job.rule.to_string(), &named)?;
        }
        prepared += 1;
    }
    Ok(prepared)
}

/// Run one preparation command, with its output kept rather than printed: a
/// `conda env create` writes to its own standard output, and under `--json`
/// every line of ours has to parse.
fn run(step: &PrepareStep, project_dir: &Path, rule: &str, named: &str) -> Result<()> {
    let command = step.display();
    let output = Command::new(&step.argv[0])
        .args(&step.argv[1..])
        .current_dir(project_dir)
        .stdin(Stdio::null())
        .output();
    let failure = match output {
        Ok(output) if output.status.success() => return Ok(()),
        Ok(output) => {
            let mut said = String::from_utf8_lossy(&output.stderr).into_owned();
            if said.trim().is_empty() {
                said = String::from_utf8_lossy(&output.stdout).into_owned();
            }
            format!("{}: {}", status_of(&output.status), tail(&said))
        }
        Err(e) => format!("{e}"),
    };
    if step.optional {
        return Ok(());
    }
    bail!(
        "nothing was submitted: preparing {named} for rule '{rule}' failed. \
         The command was '{command}', run in {}, and it said: {failure}",
        project_dir.display()
    );
}

fn status_of(status: &std::process::ExitStatus) -> String {
    match status.code() {
        Some(code) => format!("exit code {code}"),
        None => "killed by a signal".into(),
    }
}

/// The last lines of what a command said, so that one failure is one message.
fn tail(said: &str) -> String {
    let lines: Vec<&str> = said
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    lines[lines.len().saturating_sub(3)..].join(" / ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use ox_core::model::*;
    use std::collections::BTreeMap;

    fn job(rule: &str, environment: Option<EnvSpec>) -> ConcreteJob {
        ConcreteJob {
            id: JobId::from(rule),
            rule: RuleName::from(rule),
            wildcards: BTreeMap::new(),
            tags: BTreeMap::new(),
            inputs: vec![],
            outputs: vec![],
            execution: ExecutionBlock::Shell {
                command: "true".into(),
            },
            resources: BTreeMap::new(),
            env: Default::default(),
            environment,
            error_strategy: ErrorStrategy::Terminate,
            timeout: None,
            executor: Some("slurm".into()),
            priority: None,
            benchmark: None,
            params: BTreeMap::new(),
            param_files: Vec::new(),
            log: LogConfig::default(),
            shell_executable: None,
            clean_outputs: Default::default(),
            platform_scope: Default::default(),
            reproducibility: ReproducibilityClass::default(),
        }
    }

    #[test]
    fn a_run_without_environments_prepares_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let jobs = [job("a", None), job("b", Some(EnvSpec::System))];
        let jobs: Vec<&ConcreteJob> = jobs.iter().collect();
        assert_eq!(prepare(&jobs, dir.path()).unwrap(), 0);
    }

    #[test]
    fn a_missing_image_is_named_with_its_rule() {
        let dir = tempfile::tempdir().unwrap();
        let jobs = [job(
            "render",
            Some(EnvSpec::Apptainer {
                image: "images/tools.sif".into(),
            }),
        )];
        let jobs: Vec<&ConcreteJob> = jobs.iter().collect();
        let said = prepare(&jobs, dir.path()).unwrap_err().to_string();
        assert!(said.contains("'render'"), "{said}");
        assert!(said.contains("images/tools.sif"), "{said}");
    }

    #[test]
    fn an_image_that_is_there_needs_no_command() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("tools.sif"), "image").unwrap();
        let jobs = [job(
            "render",
            Some(EnvSpec::Apptainer {
                image: "tools.sif".into(),
            }),
        )];
        let jobs: Vec<&ConcreteJob> = jobs.iter().collect();
        assert_eq!(prepare(&jobs, dir.path()).unwrap(), 1);
    }

    #[test]
    fn a_refused_environment_names_its_rule() {
        let dir = tempfile::tempdir().unwrap();
        let jobs = [job(
            "build",
            Some(EnvSpec::Docker {
                image: "alpine".into(),
            }),
        )];
        let jobs: Vec<&ConcreteJob> = jobs.iter().collect();
        let said = prepare(&jobs, dir.path()).unwrap_err().to_string();
        assert!(said.contains("'build'"), "{said}");
        assert!(said.contains("apptainer"), "{said}");
    }

    #[test]
    fn two_rules_with_one_environment_prepare_it_once() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("tools.sif"), "image").unwrap();
        let image = EnvSpec::Apptainer {
            image: "tools.sif".into(),
        };
        let jobs = [
            job("a", Some(image.clone())),
            job("b", Some(image)),
            job("c", None),
        ];
        let jobs: Vec<&ConcreteJob> = jobs.iter().collect();
        assert_eq!(prepare(&jobs, dir.path()).unwrap(), 1);
    }

    #[test]
    fn a_preparation_command_that_fails_names_the_command() {
        let dir = tempfile::tempdir().unwrap();
        let jobs = [job(
            "train",
            Some(EnvSpec::Nix {
                expr: ".#default".into(),
            }),
        )];
        let jobs: Vec<&ConcreteJob> = jobs.iter().collect();
        // `nix` is not installed on the machines this test runs on; a site
        // that has it answers with a non-zero status for a flake that is not
        // there. Either way the message has to carry the command.
        let said = prepare(&jobs, dir.path()).unwrap_err().to_string();
        assert!(said.contains("nix develop .#default -c true"), "{said}");
        assert!(said.contains("'train'"), "{said}");
    }
}
