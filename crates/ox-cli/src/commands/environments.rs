//! The step of `ox run` that prepares, on the submitting host, the
//! environments of the jobs it is about to run.
//!
//! A compute node of many sites — Jean Zay among them — has no route to the
//! network, so nothing in a job script resolves or downloads anything: the
//! submitting host, which shares the project and the home directory with the
//! nodes, does that work first. A refusal or a failure here stops the run
//! before the first `sbatch`, rather than after a wait in the queue (#73).

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::process::{Command, Stdio};

use anyhow::{Result, bail};
use ox_core::environment::{self, Preparation, PrepareStep};
use ox_core::model::{ConcreteJob, EnvSpec};

/// Prepare each distinct environment of `jobs` once, in `project_dir`.
///
/// `jobs` are the jobs whose environment this host must make ready, in
/// topological order, so that the rule a message names is the same from one
/// run to the next. Two jobs share a preparation when they declare the same
/// environment *and* the same variables a tool of it may read
/// ([`environment::tool_variables`]): an `[env] UV_CACHE_DIR` that names a
/// directory the nodes can read has to reach the preparation too, or the job
/// looks for the resolution somewhere else and, offline, finds nothing.
///
/// One line per environment goes to standard error: standard output carries
/// the event stream under `--json`.
///
/// Returns how many environments were prepared.
///
/// # Errors
///
/// An environment no job script can enter, a path one names that is not
/// there, or a preparation command that failed — each naming the rule, the
/// environment, and what went wrong.
pub(super) fn prepare(jobs: &[&ConcreteJob], project_dir: &Path) -> Result<usize> {
    // First pass, which runs nothing: every environment of the run must be one
    // a compute node can enter, and every path one names must be there. A rule
    // at the end of the graph that is refused must not cost the preparation of
    // the ones before it.
    type Key = (EnvSpec, BTreeMap<String, String>);
    let mut seen: HashSet<Key> = HashSet::new();
    let mut plan: Vec<(String, String, Preparation, BTreeMap<String, String>)> = Vec::new();
    for job in jobs {
        let Some(declared) = job.environment.as_ref() else {
            continue;
        };
        let variables = environment::tool_variables(&job.env);
        if !seen.insert((declared.clone(), variables.clone())) {
            continue;
        }
        let named = environment::label(declared);
        let preparation = environment::preparation(declared).map_err(|refused| {
            anyhow::anyhow!(
                "nothing was submitted: rule '{}' declares {refused}",
                job.rule
            )
        })?;
        if preparation.paths.is_empty() && preparation.steps.is_empty() {
            continue;
        }
        for named_path in &preparation.paths {
            // An Apptainer image may be a directory (a sandbox image), so the
            // question is whether it is there, not whether it is a file.
            let path = project_dir.join(named_path);
            if !path.exists() {
                bail!(
                    "nothing was submitted: rule '{}' declares {named}, and {} is not there on \
                     this host; a compute node cannot fetch it",
                    job.rule,
                    path.display()
                );
            }
        }
        plan.push((job.rule.to_string(), named, preparation, variables));
    }

    // Second pass: the work itself.
    for (rule, named, preparation, variables) in &plan {
        eprintln!("Preparing {named} for rule '{rule}'");
        for step in &preparation.steps {
            run(step, project_dir, rule, named, variables)?;
        }
    }
    Ok(plan.len())
}

/// Run one preparation command, with its output kept rather than printed: a
/// `conda env update` writes to its own standard output, and under `--json`
/// every line of ours has to parse.
fn run(
    step: &PrepareStep,
    project_dir: &Path,
    rule: &str,
    named: &str,
    variables: &BTreeMap<String, String>,
) -> Result<()> {
    let command = step.display();
    let output = Command::new(&step.argv[0])
        .args(&step.argv[1..])
        .current_dir(project_dir)
        .envs(variables)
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
        Err(e) => e.to_string(),
    };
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
            resume: None,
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
        assert!(said.contains("is not there"), "{said}");
    }

    #[test]
    fn a_sandbox_image_is_a_directory() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("sandbox")).unwrap();
        let jobs = [job(
            "render",
            Some(EnvSpec::Apptainer {
                image: "sandbox".into(),
            }),
        )];
        let jobs: Vec<&ConcreteJob> = jobs.iter().collect();
        assert_eq!(prepare(&jobs, dir.path()).unwrap(), 1);
    }

    /// A variable a tool reads makes a second preparation; one of the rule's
    /// own does not (#73).
    #[test]
    fn the_variables_a_tool_reads_tell_two_preparations_apart() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("tools.sif"), "image").unwrap();
        let image = EnvSpec::Apptainer {
            image: "tools.sif".into(),
        };
        let with = |name: &str, value: &str| {
            let mut job = job(name, Some(image.clone()));
            job.env.insert(name.to_string(), value.to_string());
            job
        };
        let mut a = with("APPTAINER_BIND", "/scratch");
        a.rule = RuleName::from("a");
        let mut b = with("APPTAINER_BIND", "/elsewhere");
        b.rule = RuleName::from("b");
        let mut c = with("SEED", "17");
        c.rule = RuleName::from("c");
        let mut d = with("SEED", "18");
        d.rule = RuleName::from("d");
        let jobs = [a, b];
        let jobs: Vec<&ConcreteJob> = jobs.iter().collect();
        assert_eq!(prepare(&jobs, dir.path()).unwrap(), 2);
        let jobs = [c, d];
        let jobs: Vec<&ConcreteJob> = jobs.iter().collect();
        assert_eq!(prepare(&jobs, dir.path()).unwrap(), 1);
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
    fn a_refusal_anywhere_in_the_graph_runs_nothing() {
        let dir = tempfile::tempdir().unwrap();
        // The nix rule comes first and its preparation would fail; the run
        // must stop on the docker rule without having run it.
        let jobs = [
            job(
                "train",
                Some(EnvSpec::Nix {
                    expr: ".#default".into(),
                }),
            ),
            job(
                "build",
                Some(EnvSpec::Docker {
                    image: "alpine".into(),
                }),
            ),
        ];
        let jobs: Vec<&ConcreteJob> = jobs.iter().collect();
        let said = prepare(&jobs, dir.path()).unwrap_err().to_string();
        assert!(said.contains("'build'"), "{said}");
        assert!(!said.contains("nix develop"), "{said}");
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
