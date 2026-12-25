//! The environment a rule declares, turned into the command that enters it.
//!
//! One wrapper serves both executors. The local executor runs on the
//! submitting host, where a wrapper may resolve and download what the
//! environment needs. A SLURM job runs on a compute node, and the compute
//! nodes of many sites — Jean Zay among them — have no route to the network:
//! there the wrapper resolves nothing, and whatever the environment needs is
//! made ready before submission, by [`preparation`] (#73).

use std::path::Path;

use crate::model::EnvSpec;

/// An environment the command cannot be run inside where it is going.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    /// What the rule declares, as the message names it.
    pub environment: String,
    /// Why it cannot be entered, and what to do instead.
    pub reason: String,
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.environment, self.reason)
    }
}

impl std::error::Error for Refused {}

/// Quote `s` so that a shell reads it back as one word, unchanged.
fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

/// Whether a conda `env` value names a YAML file describing the environment
/// rather than an environment that already exists.
pub fn is_conda_file(env: &str) -> bool {
    env.ends_with(".yaml") || env.ends_with(".yml")
}

/// The name of the conda environment a rule declares: the value itself when
/// it names an environment, and the file stem when it names a YAML file, so
/// that repeated runs reuse the environment the file describes.
pub fn conda_env_name(env: &str) -> &str {
    if is_conda_file(env) {
        Path::new(env)
            .file_stem()
            .and_then(|stem| stem.to_str())
            .unwrap_or("oxymake_env")
    } else {
        env
    }
}

/// Whether an image reference names a file or a registry to pull from.
fn is_image_uri(image: &str) -> bool {
    image.contains("://")
}

/// How the container runner is spelled here: `apptainer`, or `singularity`
/// on a site that has only the older name. Read on the host that generates
/// the command, which for a SLURM run is the submitting host.
pub fn container_command() -> &'static str {
    fn on_path(program: &str) -> bool {
        std::env::var_os("PATH")
            .is_some_and(|path| std::env::split_paths(&path).any(|dir| dir.join(program).is_file()))
    }
    if !on_path("apptainer") && on_path("singularity") {
        "singularity"
    } else {
        "apptainer"
    }
}

/// How to wrap a command in the environment its rule declares.
#[derive(Debug, Clone, Copy)]
pub struct Wrap<'a> {
    /// The shell the rule's command is written for.
    pub shell: &'a str,
    /// The command runs where nothing can be resolved or downloaded: the
    /// wrapper is told to stay offline, and the environment is prepared
    /// before the command is sent there.
    pub offline: bool,
    /// What [`container_command`] found, or `apptainer` where the question
    /// does not arise.
    pub container: &'a str,
}

impl<'a> Wrap<'a> {
    /// A wrapper for a command this host is about to run itself.
    pub fn here(shell: &'a str) -> Self {
        Self {
            shell,
            offline: false,
            container: "apptainer",
        }
    }
}

/// A command in its environment.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Wrapped {
    /// Lines the job's own shell runs before the command. Empty but for a
    /// conda environment entered offline, which is activated in the shell
    /// that runs the command so that no `conda run` stands between the
    /// scheduler's signals and the program.
    pub prelude: String,
    /// The command, inside the environment.
    pub command: String,
}

/// The options a generated job script sets for itself, kept for a command a
/// wrapper hands to a shell of its own: without them a line that fails in the
/// middle of a wrapped command would no longer end the job.
fn keep_options(shell: &str) -> &'static str {
    let bash_like = shell.ends_with("bash") || shell.ends_with("zsh");
    if bash_like {
        "set -euo pipefail\n"
    } else {
        "set -eu\n"
    }
}

/// Turn `command` into the command that runs it inside `env`.
///
/// # Errors
///
/// [`Refused`] when the environment cannot be entered where the command is
/// going: a Docker image on a compute node, or an image named by a URI that
/// would have to be pulled from there.
pub fn wrap(command: &str, env: Option<&EnvSpec>, how: &Wrap<'_>) -> Result<Wrapped, Refused> {
    let plain = |command: String| {
        Ok(Wrapped {
            prelude: String::new(),
            command,
        })
    };
    // Offline, the command is handed to a shell of the wrapper's own, which
    // does not inherit the options the job script set.
    let inner = || {
        if how.offline {
            format!("{}{command}", keep_options(how.shell))
        } else {
            command.to_string()
        }
    };
    match env {
        None | Some(EnvSpec::System) => plain(command.to_string()),
        Some(EnvSpec::Conda { env: name }) => {
            let env_name = conda_env_name(name);
            if how.offline {
                // `conda activate` sources the activation scripts of the
                // installed packages, and some of them read variables that
                // are not set, which `set -u` turns into a failure.
                Ok(Wrapped {
                    prelude: format!(
                        "set +u\neval \"$(conda shell.bash hook)\"\nconda activate {}\nset -u\n",
                        quote(env_name)
                    ),
                    command: command.to_string(),
                })
            } else if is_conda_file(name) {
                plain(format!(
                    "conda env create -f {} -n {} --yes 2>/dev/null || \
                     conda env update -f {} -n {} --prune; \
                     conda run --no-capture-output -n {} -- {} -c {}",
                    quote(name),
                    quote(env_name),
                    quote(name),
                    quote(env_name),
                    quote(env_name),
                    quote(how.shell),
                    quote(command),
                ))
            } else {
                plain(format!(
                    "conda run --no-capture-output -n {} -- {} -c {}",
                    quote(env_name),
                    quote(how.shell),
                    quote(command),
                ))
            }
        }
        Some(EnvSpec::Docker { image }) => {
            if how.offline {
                return Err(Refused {
                    environment: format!("docker = \"{image}\""),
                    reason: "a Docker daemon is not there to run it on a compute node; \
                             use apptainer = \"<image>.sif\" instead"
                        .into(),
                });
            }
            plain(format!(
                "docker run --rm {} {} -c {}",
                quote(image),
                quote(how.shell),
                quote(command),
            ))
        }
        Some(EnvSpec::Uv { requirements, .. }) => {
            // The project file is discovered by uv itself and never passed on
            // the command line. Offline, nothing is resolved: `--no-sync`
            // uses the virtual environment `uv sync` made before submission,
            // and `--with-requirements` finds in the cache what the
            // preparation resolved there.
            let flags = match (how.offline, requirements) {
                (false, None) => String::new(),
                (false, Some(req)) => format!(" --with-requirements {}", quote(req)),
                (true, None) => " --no-sync --offline".into(),
                (true, Some(req)) => format!(" --offline --with-requirements {}", quote(req)),
            };
            plain(format!(
                "uv run{flags} -- {} -c {}",
                quote(how.shell),
                quote(&inner())
            ))
        }
        Some(EnvSpec::Nix { expr }) => {
            let offline = if how.offline { " --offline" } else { "" };
            plain(format!(
                "nix develop{offline} {} -c {} -c {}",
                quote(expr),
                quote(how.shell),
                quote(&inner()),
            ))
        }
        Some(EnvSpec::Apptainer { image }) => {
            if how.offline && is_image_uri(image) {
                return Err(Refused {
                    environment: format!("apptainer = \"{image}\""),
                    reason: "a compute node has no route to the registry this URI names; \
                             pull the image to a file first (apptainer pull) and name that file"
                        .into(),
                });
            }
            plain(format!(
                "{} exec {} {} -c {}",
                how.container,
                quote(image),
                quote(how.shell),
                quote(&inner()),
            ))
        }
    }
}

/// How a message names the environment a rule declares.
pub fn label(env: &EnvSpec) -> String {
    match env {
        EnvSpec::System => "the system environment".into(),
        EnvSpec::Uv {
            requirements: Some(req),
            ..
        } => format!("the uv requirements of {req}"),
        EnvSpec::Uv { project, .. } => match project {
            Some(file) => format!("the uv project of {file}"),
            None => "the uv project".into(),
        },
        EnvSpec::Conda { env } if is_conda_file(env) => {
            format!("the conda environment of {env}")
        }
        EnvSpec::Conda { env } => format!("the conda environment {env}"),
        EnvSpec::Docker { image } => format!("the Docker image {image}"),
        EnvSpec::Nix { expr } => format!("the nix environment {expr}"),
        EnvSpec::Apptainer { image } => format!("the Apptainer image {image}"),
    }
}

/// One command of a preparation, run on the submitting host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrepareStep {
    /// The program and its arguments, run without a shell.
    pub argv: Vec<String>,
    /// A failure of this step is one of its expected outcomes — the
    /// environment is already there — and does not stop the run.
    pub optional: bool,
}

impl PrepareStep {
    fn required(argv: &[&str]) -> Self {
        Self {
            argv: argv.iter().map(|word| (*word).to_string()).collect(),
            optional: false,
        }
    }

    fn optional(argv: &[&str]) -> Self {
        Self {
            optional: true,
            ..Self::required(argv)
        }
    }

    /// The command, as a message names it.
    pub fn display(&self) -> String {
        self.argv.join(" ")
    }
}

/// What must hold on the submitting host before a job that declares this
/// environment is sent to a node that cannot resolve or download anything.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Preparation {
    /// A file the rule names, which must be there before submission.
    pub file: Option<String>,
    /// Commands to run, in order, in the project directory.
    pub steps: Vec<PrepareStep>,
}

/// The preparation `env` needs on the submitting host.
///
/// # Errors
///
/// [`Refused`] for an environment no job script can enter, the same refusals
/// as [`wrap`] with `offline` on, so that a run stops before the first
/// submission rather than at script generation.
pub fn preparation(env: &EnvSpec) -> Result<Preparation, Refused> {
    // The refusals belong to the wrapper: asking it here keeps one answer to
    // the question of what a compute node can enter.
    wrap(
        "true",
        Some(env),
        &Wrap {
            shell: "/bin/sh",
            offline: true,
            container: "apptainer",
        },
    )?;
    Ok(match env {
        EnvSpec::System => Preparation::default(),
        EnvSpec::Uv {
            requirements: Some(req),
            ..
        } => Preparation {
            file: Some(req.clone()),
            // Resolved and downloaded into uv's cache, where the job finds it
            // again with `--offline --with-requirements`.
            steps: vec![PrepareStep::required(&[
                "uv",
                "run",
                "--with-requirements",
                req,
                "--",
                "true",
            ])],
        },
        EnvSpec::Uv { .. } => Preparation {
            file: None,
            // uv discovers the project file itself, here as in the job.
            steps: vec![PrepareStep::required(&["uv", "sync"])],
        },
        EnvSpec::Conda { env: name } => {
            let env_name = conda_env_name(name);
            if is_conda_file(name) {
                Preparation {
                    file: Some(name.clone()),
                    steps: vec![
                        PrepareStep::optional(&[
                            "conda", "env", "create", "-f", name, "-n", env_name, "--yes",
                        ]),
                        PrepareStep::required(&[
                            "conda", "env", "update", "-f", name, "-n", env_name, "--prune",
                        ]),
                    ],
                }
            } else {
                Preparation {
                    file: None,
                    // Not a creation: a named environment the submitting host
                    // cannot enter is a mistake in the rule, not something to
                    // build here.
                    steps: vec![PrepareStep::required(&[
                        "conda", "run", "-n", env_name, "--", "true",
                    ])],
                }
            }
        }
        EnvSpec::Apptainer { image } => Preparation {
            file: Some(image.clone()),
            steps: vec![],
        },
        EnvSpec::Nix { expr } => Preparation {
            file: None,
            steps: vec![PrepareStep::required(&[
                "nix", "develop", expr, "-c", "true",
            ])],
        },
        // Refused above.
        EnvSpec::Docker { .. } => Preparation::default(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHELL: &str = "/bin/bash";

    fn offline(shell: &str) -> Wrap<'_> {
        Wrap {
            shell,
            offline: true,
            container: "apptainer",
        }
    }

    #[test]
    fn a_conda_file_names_the_environment_it_describes() {
        assert_eq!(conda_env_name("configs/ml-env.yaml"), "ml-env");
        assert_eq!(conda_env_name("environment.yml"), "environment");
        assert_eq!(conda_env_name("bioinfo"), "bioinfo");
        assert!(!is_conda_file("yaml_env"));
    }

    #[test]
    fn offline_wrappers_resolve_nothing() {
        for (env, expected) in [
            (
                EnvSpec::Uv {
                    project: Some("pyproject.toml".into()),
                    requirements: None,
                },
                "uv run --no-sync --offline -- '/bin/bash' -c 'set -euo pipefail\nwork'",
            ),
            (
                EnvSpec::Uv {
                    project: None,
                    requirements: Some("requirements.txt".into()),
                },
                "uv run --offline --with-requirements 'requirements.txt' -- '/bin/bash' -c 'set -euo pipefail\nwork'",
            ),
            (
                EnvSpec::Nix {
                    expr: ".#default".into(),
                },
                "nix develop --offline '.#default' -c '/bin/bash' -c 'set -euo pipefail\nwork'",
            ),
            (
                EnvSpec::Apptainer {
                    image: "img.sif".into(),
                },
                "apptainer exec 'img.sif' '/bin/bash' -c 'set -euo pipefail\nwork'",
            ),
        ] {
            let wrapped = wrap("work", Some(&env), &offline(SHELL)).unwrap();
            assert_eq!(wrapped.command, expected, "{env:?}");
            assert!(wrapped.prelude.is_empty(), "{env:?}");
        }
    }

    #[test]
    fn a_shell_without_pipefail_keeps_the_options_it_has() {
        let wrapped = wrap(
            "work",
            Some(&EnvSpec::Nix { expr: ".#d".into() }),
            &offline("/bin/dash"),
        )
        .unwrap();
        assert!(wrapped.command.contains("'set -eu\nwork'"), "{wrapped:?}");
    }

    #[test]
    fn conda_offline_is_activated_and_wraps_nothing() {
        let wrapped = wrap(
            "work",
            Some(&EnvSpec::Conda {
                env: "env.yaml".into(),
            }),
            &offline(SHELL),
        )
        .unwrap();
        assert_eq!(wrapped.command, "work");
        assert_eq!(
            wrapped.prelude,
            "set +u\neval \"$(conda shell.bash hook)\"\nconda activate 'env'\nset -u\n"
        );
    }

    #[test]
    fn what_a_compute_node_cannot_enter_is_refused() {
        for env in [
            EnvSpec::Docker {
                image: "python:3.12".into(),
            },
            EnvSpec::Apptainer {
                image: "docker://python:3.12".into(),
            },
        ] {
            assert!(
                wrap("work", Some(&env), &offline(SHELL)).is_err(),
                "{env:?}"
            );
            assert!(preparation(&env).is_err(), "{env:?}");
            // The same environments are legal on the submitting host.
            assert!(
                wrap("work", Some(&env), &Wrap::here(SHELL)).is_ok(),
                "{env:?}"
            );
        }
    }

    #[test]
    fn a_singularity_only_site_uses_the_name_it_has() {
        let wrapped = wrap(
            "work",
            Some(&EnvSpec::Apptainer {
                image: "img.sif".into(),
            }),
            &Wrap {
                shell: SHELL,
                offline: true,
                container: "singularity",
            },
        )
        .unwrap();
        assert!(
            wrapped.command.starts_with("singularity exec "),
            "{wrapped:?}"
        );
    }

    #[test]
    fn preparations_resolve_what_the_job_will_not() {
        let prepared = |env: EnvSpec| {
            let prep = preparation(&env).unwrap();
            (
                prep.file,
                prep.steps
                    .iter()
                    .map(|step| (step.display(), step.optional))
                    .collect::<Vec<_>>(),
            )
        };
        assert_eq!(
            prepared(EnvSpec::Uv {
                project: Some("pyproject.toml".into()),
                requirements: None
            }),
            (None, vec![("uv sync".into(), false)])
        );
        assert_eq!(
            prepared(EnvSpec::Uv {
                project: None,
                requirements: Some("req.txt".into())
            }),
            (
                Some("req.txt".into()),
                vec![("uv run --with-requirements req.txt -- true".into(), false)]
            )
        );
        assert_eq!(
            prepared(EnvSpec::Apptainer {
                image: "img.sif".into()
            }),
            (Some("img.sif".into()), vec![])
        );
        assert_eq!(
            prepared(EnvSpec::Nix { expr: ".#d".into() }),
            (None, vec![("nix develop .#d -c true".into(), false)])
        );
        assert_eq!(
            prepared(EnvSpec::Conda { env: "ml".into() }),
            (None, vec![("conda run -n ml -- true".into(), false)])
        );
        assert_eq!(
            prepared(EnvSpec::Conda {
                env: "env.yaml".into()
            }),
            (
                Some("env.yaml".into()),
                vec![
                    ("conda env create -f env.yaml -n env --yes".into(), true),
                    ("conda env update -f env.yaml -n env --prune".into(), false)
                ]
            )
        );
    }
}
