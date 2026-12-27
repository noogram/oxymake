//! The environment a rule declares, turned into the command that enters it.
//!
//! One wrapper serves both executors. The local executor runs on the
//! submitting host, where a wrapper may resolve and download what the
//! environment needs. A SLURM job runs on a compute node, and the compute
//! nodes of many sites — Jean Zay among them — have no route to the network:
//! there the wrapper resolves nothing, and whatever the environment needs is
//! made ready before submission, by [`preparation`] (#73).

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::OnceLock;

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
///
/// Two rules whose files have the same name therefore share one environment,
/// whatever directory each file is in.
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

/// How `conda run` is told which environment to enter: by name, or by path
/// when the rule names one. conda refuses a name that contains a separator
/// (`CondaValueError: Environment names cannot contain path separators`), and
/// on a cluster with a small home an environment under a project directory is
/// the usual way to have one. conda expands `$VAR` and `~` in such a value
/// itself, so the value is passed through.
pub fn conda_target(env: &str) -> (&'static str, &str) {
    if is_conda_file(env) {
        ("-n", conda_env_name(env))
    } else if env.contains('/') {
        ("-p", env)
    } else {
        ("-n", env)
    }
}

/// Whether an image reference names a path or a registry to pull from.
fn is_image_uri(image: &str) -> bool {
    image.contains("://")
}

/// `--project <parent>` for a preparation command, as [`uv_project`] gives it
/// to a shell command.
fn project_argv(project: Option<&String>) -> Vec<String> {
    project
        .map(Path::new)
        .and_then(Path::parent)
        .filter(|parent| !parent.as_os_str().is_empty())
        .map(|parent| {
            vec![
                "--project".to_string(),
                parent.to_string_lossy().into_owned(),
            ]
        })
        .unwrap_or_default()
}

/// uv looks for a project from the working directory upwards, so a project
/// file in a sub-directory is not found and the command runs outside it. When
/// the rule names one, the directory is passed; the working directory is
/// unchanged either way.
fn uv_project(project: Option<&String>) -> String {
    project
        .map(Path::new)
        .and_then(Path::parent)
        .filter(|parent| !parent.as_os_str().is_empty())
        .map(|parent| format!(" --project {}", quote(&parent.to_string_lossy())))
        .unwrap_or_default()
}

/// How the container runner is spelled here: `apptainer`, or `singularity`
/// on a site that has only the older name. Read from `PATH` once per process,
/// and only for a rule that names a container.
pub fn container_command() -> &'static str {
    static FOUND: OnceLock<&'static str> = OnceLock::new();
    FOUND.get_or_init(|| container_command_in(&std::env::var_os("PATH").unwrap_or_default()))
}

/// The container runner the directories of `path` have.
fn container_command_in(path: &OsStr) -> &'static str {
    let has = |program: &str| std::env::split_paths(path).any(|dir| dir.join(program).exists());
    if !has("apptainer") && has("singularity") {
        "singularity"
    } else {
        "apptainer"
    }
}

/// What `docker run` needs from the executor that spawns it, and the rule
/// does not say.
///
/// A Docker image is the one environment the wrapper cannot describe on its
/// own: the container sees nothing of the host until a directory is bound
/// into it, and it runs as whatever user the executor names. The values are
/// given here so that one function builds the command line (#87).
#[derive(Debug, Clone, Copy, Default)]
pub struct DockerRun<'a> {
    /// The project directory, bound at this same path and made the working
    /// directory, so that a rule reads its inputs and writes its outputs
    /// where the rest of the run looks for them. Nothing else is bound.
    pub project_dir: &'a str,
    /// The container's own name, so that the executor can remove a container
    /// whose client was killed. Two runs of one job must not share one.
    pub name: &'a str,
    /// `--user`, as `uid:gid`: the calling user, who is the container's root
    /// under rootless Docker. Empty on a platform without user ids.
    ///
    /// Given to `docker` as it stands, unquoted: the executor supplies it and
    /// a rule never does, so it is either digits or a variable the executor's
    /// own driver sets (the Ray driver decides on the worker, which is the
    /// only place that can ask its Docker whether it is rootless).
    pub user: &'a str,
    /// A writable `HOME`, for an image that does not know the calling user
    /// and would otherwise give it `/`. Empty when the rule declares its own.
    pub home: &'a str,
    /// Names of the declared variables, passed through from this process.
    pub variables: &'a [String],
    /// Keep the container's stdin open (`--interactive`): a warm worker
    /// speaks to the command over stdin and stdout (#93).
    pub stdin: bool,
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
    /// The container runner to use, or empty to ask [`container_command`]
    /// when the rule actually names a container.
    pub container: &'a str,
    /// What a `docker run` needs beyond the image. Left at its default by a
    /// caller that cannot run a container.
    pub docker: DockerRun<'a>,
}

impl<'a> Wrap<'a> {
    /// A wrapper for a command this host is about to run itself.
    pub fn here(shell: &'a str) -> Self {
        Self {
            shell,
            offline: false,
            container: "apptainer",
            docker: DockerRun::default(),
        }
    }

    /// A wrapper for a command that will run where nothing can be resolved.
    pub fn offline(shell: &'a str) -> Self {
        Self {
            shell,
            offline: true,
            container: "",
            docker: DockerRun::default(),
        }
    }
}

/// The `docker run` that enters `image` and runs `command` under `shell`.
///
/// `--init` so that PID 1 passes SIGTERM on to the command: without it a
/// stopped job's program never hears the signal. `--rm` is the client's own
/// doing, so a client that is killed leaves the container behind; that is why
/// it carries a name the executor can remove.
///
/// # Errors
///
/// [`Refused`] when the project directory cannot be named to `docker`.
fn docker_run(command: &str, image: &str, how: &Wrap<'_>) -> Result<String, Refused> {
    let refuse = |reason: String| Refused {
        environment: format!("docker = \"{image}\""),
        reason,
    };
    if how.offline {
        return Err(refuse(
            "a Docker daemon is not there to run it on a compute node; \
             use apptainer = \"<image>.sif\" instead"
                .into(),
        ));
    }
    let docker = &how.docker;
    let project = docker.project_dir;
    if project.is_empty() {
        return Err(refuse(
            "this executor does not bind the project directory into a container, \
             so no rule that reads or writes a file could run in one"
                .into(),
        ));
    }
    if project.contains(':') {
        return Err(refuse(format!(
            "the project directory {project} contains a ':', which docker reads as the \
             separator of --volume: no path with a ':' can be bound into a container"
        )));
    }
    let mut argv = String::from("docker run --rm --init");
    if docker.stdin {
        argv.push_str(" --interactive");
    }
    if !docker.name.is_empty() {
        write!(argv, " --name {}", quote(docker.name)).expect("writing to a String");
    }
    write!(
        argv,
        " --volume {} --workdir {}",
        quote(&format!("{project}:{project}")),
        quote(project)
    )
    .expect("writing to a String");
    if !docker.user.is_empty() {
        write!(argv, " --user {}", docker.user).expect("writing to a String");
    }
    if !docker.home.is_empty() {
        write!(argv, " --env {}", quote(&format!("HOME={}", docker.home)))
            .expect("writing to a String");
    }
    for name in docker.variables {
        write!(argv, " --env {}", quote(name)).expect("writing to a String");
    }
    write!(
        argv,
        " {} {} -c {}",
        quote(image),
        quote(how.shell),
        quote(command)
    )
    .expect("writing to a String");
    Ok(argv)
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
/// middle of a wrapped command would no longer end the job. Only for a shell
/// that has them — a command written for `fish` or for `python` is left alone.
///
/// Public because a job script hands the command to the rule's own shell
/// itself where no environment tool does it (#88), and the two must give that
/// shell the same options.
///
/// `trap "exit 143" TERM` goes with them. A job that is stopped gets SIGTERM,
/// from the scheduler or from the job script, and this shell is told with the
/// program it runs; without the trap it would die at once and the next command
/// of the rule would start while the program before it was still writing. With
/// it the shell waits for the running program, as the job script's own
/// subshell does (#72).
pub fn keep_options(shell: &str) -> &'static str {
    let name = Path::new(shell)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(shell);
    match name {
        "bash" | "zsh" | "ksh" => "set -euo pipefail\ntrap \"exit 143\" TERM\n",
        "sh" | "dash" => "set -eu\ntrap \"exit 143\" TERM\n",
        _ => "",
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
            } else {
                // A file is created or updated once, before the first job, by
                // the step of `ox run` that prepares environments: several
                // jobs updating one environment at the same time destroy it.
                // No `--` before the shell: conda 24.5 takes it for the command
                // (`--: command not found`); conda 26.11 accepts both forms.
                let (flag, target) = conda_target(name);
                plain(format!(
                    "conda run --no-capture-output {flag} {} {} -c {}",
                    quote(target),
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
            plain(docker_run(command, image, how)?)
        }
        Some(EnvSpec::Uv {
            project,
            requirements,
        }) => {
            // Offline, nothing is resolved: `--no-sync` uses the virtual
            // environment the preparation made, and `--with-requirements`
            // finds in the cache what the preparation resolved there. Without
            // `--no-sync`, uv syncs a project it finds beside the
            // requirements file, which offline it cannot.
            let flags = match (how.offline, requirements) {
                (false, None) => String::new(),
                (false, Some(req)) => format!(" --with-requirements {}", quote(req)),
                (true, None) => " --no-sync --offline".into(),
                (true, Some(req)) => {
                    format!(" --no-sync --offline --with-requirements {}", quote(req))
                }
            };
            plain(format!(
                "uv run{}{flags} -- {} -c {}",
                uv_project(project.as_ref()),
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
            let runner = if how.container.is_empty() {
                container_command()
            } else {
                how.container
            };
            // The project directory is mounted by name. By itself the runner
            // mounts the current directory only if its path is in the image or
            // can be made there, and singularity 3 otherwise starts the command
            // in the home directory without a word: the outputs land there.
            plain(format!(
                "{runner} exec --bind \"$PWD\" {} {} -c {}",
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

/// The declared variables the tool of an environment may read, so that two
/// jobs share one preparation when their environment *and* these agree. A
/// variable of the rule's own (`SEED = "{sample}"`) must not make one
/// preparation per job.
pub fn tool_variables(declared: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    const PREFIXES: [&str; 6] = [
        "UV_",
        "CONDA_",
        "NIX_",
        "APPTAINER_",
        "SINGULARITY_",
        "XDG_",
    ];
    declared
        .iter()
        .filter(|(name, _)| {
            matches!(name.as_str(), "PATH" | "HOME")
                || PREFIXES.iter().any(|prefix| name.starts_with(prefix))
        })
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

/// One command of a preparation, run on the submitting host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrepareStep {
    /// The program and its arguments, run without a shell.
    pub argv: Vec<String>,
}

impl PrepareStep {
    fn new(argv: &[&str]) -> Self {
        Self {
            argv: argv.iter().map(|word| (*word).to_string()).collect(),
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
    /// What the rule names and the host must already have. An Apptainer image
    /// may be a directory (a sandbox), so these are checked for existence,
    /// not for being files.
    pub paths: Vec<String>,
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
    wrap("true", Some(env), &Wrap::offline("/bin/sh"))?;
    Ok(match env {
        EnvSpec::System => Preparation::default(),
        EnvSpec::Uv {
            project,
            requirements: Some(req),
        } => {
            // Resolved and downloaded into uv's cache, where the job finds it
            // again with `--offline --with-requirements`, and the project is
            // named here as it is in the command.
            let mut argv = vec!["uv".to_string(), "run".to_string()];
            argv.extend(project_argv(project.as_ref()));
            argv.extend([
                "--with-requirements".to_string(),
                req.clone(),
                "--".to_string(),
                "true".to_string(),
            ]);
            Preparation {
                paths: project.iter().chain([req]).cloned().collect(),
                steps: vec![PrepareStep { argv }],
            }
        }
        EnvSpec::Uv {
            project,
            requirements: None,
        } => {
            // Not `uv sync`: it uninstalls what the project's extras put in
            // the environment (`uv sync --extra gpu` then `uv sync` removes
            // the extra), and on a GPU site that extra is often torch.
            // `uv run -- true` is what the local executor does before a
            // command, and it leaves the environment as the rule found it.
            let mut argv = vec!["uv".to_string(), "run".to_string()];
            argv.extend(project_argv(project.as_ref()));
            argv.push("--".into());
            argv.push("true".into());
            Preparation {
                paths: project.iter().cloned().collect(),
                steps: vec![PrepareStep { argv }],
            }
        }
        EnvSpec::Conda { env: name } => {
            let env_name = conda_env_name(name);
            if is_conda_file(name) {
                Preparation {
                    paths: vec![name.clone()],
                    // Not `conda env create --yes`, which removes an
                    // environment that is already there and builds it again,
                    // under the jobs still using it. `env update` creates a
                    // missing environment and leaves an existing one in place.
                    steps: vec![PrepareStep::new(&[
                        "conda", "env", "update", "-f", name, "-n", env_name, "--prune",
                    ])],
                }
            } else {
                let (flag, target) = conda_target(name);
                Preparation {
                    paths: vec![],
                    // Not a creation: an environment the submitting host
                    // cannot enter is a mistake in the rule, not something to
                    // build here.
                    steps: vec![PrepareStep::new(&["conda", "run", flag, target, "true"])],
                }
            }
        }
        EnvSpec::Apptainer { image } => Preparation {
            paths: vec![image.clone()],
            steps: vec![],
        },
        EnvSpec::Nix { expr } => Preparation {
            paths: vec![],
            steps: vec![PrepareStep::new(&["nix", "develop", expr, "-c", "true"])],
        },
        // Refused above.
        EnvSpec::Docker { .. } => Preparation::default(),
    })
}

/// What a compute node must build before it can enter `env`, with a key that
/// changes when what would be built changes.
///
/// Only an environment the node can build itself: the one a conda YAML file
/// describes, and the virtual environment of a uv project. An image, and a
/// conda environment named rather than described, are the site's to provide;
/// nothing here pulls or creates one.
///
/// Several tasks that build one environment at the same time destroy it, so
/// the caller runs these steps once per node and per key, under a lock (#73).
/// The key carries the content of the files the steps read: an environment
/// file edited between two runs must be built again.
///
/// Unlike [`preparation`], this asks nothing of the network being absent: the
/// node has one, and it is the node that resolves.
pub fn built_on_the_node(env: &EnvSpec, project_dir: &Path) -> Option<(String, Vec<PrepareStep>)> {
    let builds = match env {
        EnvSpec::Conda { env: name } => is_conda_file(name),
        EnvSpec::Uv { .. } => true,
        EnvSpec::System
        | EnvSpec::Docker { .. }
        | EnvSpec::Nix { .. }
        | EnvSpec::Apptainer { .. } => false,
    };
    if !builds {
        return None;
    }
    let prepared = preparation(env).ok()?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(label(env).as_bytes());
    for step in &prepared.steps {
        hasher.update(step.display().as_bytes());
    }
    for path in &prepared.paths {
        if let Ok(bytes) = std::fs::read(project_dir.join(path)) {
            hasher.update(&bytes);
        }
    }
    let digest = hasher.finalize().to_hex();
    Some((digest[..32].to_string(), prepared.steps))
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHELL: &str = "/bin/bash";

    fn offline(shell: &str) -> Wrap<'_> {
        Wrap {
            container: "apptainer",
            ..Wrap::offline(shell)
        }
    }

    fn uv(project: Option<&str>, requirements: Option<&str>) -> EnvSpec {
        EnvSpec::Uv {
            project: project.map(str::to_string),
            requirements: requirements.map(str::to_string),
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
                uv(Some("pyproject.toml"), None),
                "uv run --no-sync --offline -- '/bin/bash' -c 'set -euo pipefail\ntrap \"exit 143\" TERM\nwork'",
            ),
            (
                uv(None, Some("requirements.txt")),
                "uv run --no-sync --offline --with-requirements 'requirements.txt' -- '/bin/bash' -c 'set -euo pipefail\ntrap \"exit 143\" TERM\nwork'",
            ),
            (
                EnvSpec::Nix {
                    expr: ".#default".into(),
                },
                "nix develop --offline '.#default' -c '/bin/bash' -c 'set -euo pipefail\ntrap \"exit 143\" TERM\nwork'",
            ),
            (
                EnvSpec::Apptainer {
                    image: "img.sif".into(),
                },
                "apptainer exec --bind \"$PWD\" 'img.sif' '/bin/bash' -c 'set -euo pipefail\ntrap \"exit 143\" TERM\nwork'",
            ),
        ] {
            let wrapped = wrap("work", Some(&env), &offline(SHELL)).unwrap();
            assert_eq!(wrapped.command, expected, "{env:?}");
            assert!(wrapped.prelude.is_empty(), "{env:?}");
        }
    }

    /// uv looks for a project from the working directory upwards, so one in a
    /// sub-directory has to be named (#73).
    #[test]
    fn a_uv_project_in_a_sub_directory_is_named() {
        let env = uv(Some("env/pyproject.toml"), None);
        assert_eq!(
            wrap("work", Some(&env), &Wrap::here(SHELL))
                .unwrap()
                .command,
            "uv run --project 'env' -- '/bin/bash' -c 'work'"
        );
        assert_eq!(
            wrap("work", Some(&env), &offline(SHELL)).unwrap().command,
            "uv run --project 'env' --no-sync --offline -- '/bin/bash' -c 'set -euo pipefail\ntrap \"exit 143\" TERM\nwork'"
        );
        assert_eq!(
            preparation(&env).unwrap().steps[0].display(),
            "uv run --project env -- true"
        );
        // A requirements file beside that project names it too.
        assert_eq!(
            preparation(&uv(Some("env/pyproject.toml"), Some("env/req.txt")))
                .unwrap()
                .steps[0]
                .display(),
            "uv run --project env --with-requirements env/req.txt -- true"
        );
        // A project file in the working directory is not named, as before.
        assert_eq!(
            wrap(
                "work",
                Some(&uv(Some("pyproject.toml"), None)),
                &Wrap::here(SHELL)
            )
            .unwrap()
            .command,
            "uv run -- '/bin/bash' -c 'work'"
        );
    }

    #[test]
    fn a_shell_without_the_options_is_left_alone() {
        for (shell, expected) in [
            (
                "/bin/bash",
                "'set -euo pipefail\ntrap \"exit 143\" TERM\nwork'",
            ),
            (
                "/usr/bin/zsh",
                "'set -euo pipefail\ntrap \"exit 143\" TERM\nwork'",
            ),
            ("/bin/sh", "'set -eu\ntrap \"exit 143\" TERM\nwork'"),
            ("/bin/dash", "'set -eu\ntrap \"exit 143\" TERM\nwork'"),
            ("/usr/bin/fish", "'work'"),
            ("python3", "'work'"),
        ] {
            let wrapped = wrap(
                "work",
                Some(&EnvSpec::Nix { expr: ".#d".into() }),
                &offline(shell),
            )
            .unwrap();
            assert!(wrapped.command.ends_with(expected), "{shell}: {wrapped:?}");
        }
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

    /// A conda file is created once by the preparation, not by every job that
    /// declares it: several jobs updating one environment at the same time
    /// destroy it. So the local command is the same for a file as for a name.
    #[test]
    fn a_conda_file_is_run_like_a_name() {
        let file = wrap(
            "work",
            Some(&EnvSpec::Conda {
                env: "configs/ml-env.yaml".into(),
            }),
            &Wrap::here(SHELL),
        )
        .unwrap();
        assert_eq!(
            file.command,
            "conda run --no-capture-output -n 'ml-env' '/bin/bash' -c 'work'"
        );
        assert!(!file.command.contains("env create"), "{file:?}");
        assert!(!file.command.contains("env update"), "{file:?}");
    }

    /// conda refuses a name that contains a separator, so an environment the
    /// rule names by its path is entered with `-p` (#73).
    #[test]
    fn a_conda_environment_named_by_its_path_is_entered() {
        let env = EnvSpec::Conda {
            env: "/work/envs/ml".into(),
        };
        assert_eq!(
            wrap("work", Some(&env), &Wrap::here(SHELL))
                .unwrap()
                .command,
            "conda run --no-capture-output -p '/work/envs/ml' '/bin/bash' -c 'work'"
        );
        assert_eq!(
            preparation(&env).unwrap().steps[0].display(),
            "conda run -p /work/envs/ml true"
        );
        // `conda activate` takes a path as it takes a name.
        assert_eq!(
            wrap("work", Some(&env), &offline(SHELL)).unwrap().prelude,
            "set +u\neval \"$(conda shell.bash hook)\"\nconda activate '/work/envs/ml'\nset -u\n"
        );
        // A name is still a name, and a file still gives its stem.
        assert_eq!(conda_target("ml"), ("-n", "ml"));
        assert_eq!(conda_target("configs/ml-env.yaml"), ("-n", "ml-env"));
    }

    /// The whole command line, option by option: one exact string says what a
    /// container binds, who it runs as, and what it is called (#87).
    #[test]
    fn a_container_is_built_option_by_option() {
        let variables = ["SEED".to_string(), "MODE".to_string()];
        let how = Wrap {
            docker: DockerRun {
                project_dir: "/work/pro ject",
                name: "oxymake-abc-1",
                user: "501:20",
                home: "/tmp",
                variables: &variables,
                stdin: true,
            },
            ..Wrap::here(SHELL)
        };
        assert_eq!(
            docker_run("echo hi", "python:3.12", &how).unwrap(),
            "docker run --rm --init --interactive --name 'oxymake-abc-1' \
             --volume '/work/pro ject:/work/pro ject' --workdir '/work/pro ject' \
             --user 501:20 --env 'HOME=/tmp' --env 'SEED' --env 'MODE' \
             'python:3.12' '/bin/bash' -c 'echo hi'"
        );

        // And with every option the executor may leave out.
        let bare = Wrap {
            docker: DockerRun {
                project_dir: "/work",
                ..DockerRun::default()
            },
            ..Wrap::here(SHELL)
        };
        assert_eq!(
            docker_run("echo hi", "python:3.12", &bare).unwrap(),
            "docker run --rm --init --volume '/work:/work' --workdir '/work' \
             'python:3.12' '/bin/bash' -c 'echo hi'"
        );
    }

    /// A path `docker` reads as two is refused by name, before the job runs.
    #[test]
    fn a_project_path_with_a_colon_is_refused_by_name() {
        let how = Wrap {
            docker: DockerRun {
                project_dir: "/work/a:b",
                ..DockerRun::default()
            },
            ..Wrap::here(SHELL)
        };
        let refused = docker_run("true", "python:3.12", &how).unwrap_err();
        assert_eq!(refused.environment, "docker = \"python:3.12\"");
        assert!(refused.reason.contains("/work/a:b"), "{refused:?}");
        assert!(refused.reason.contains("--volume"), "{refused:?}");
    }

    /// What a worker builds for itself, and what the key is made of (#86).
    #[test]
    fn what_a_node_builds_and_the_key_it_builds_it_under() {
        let project = tempfile::tempdir().unwrap();
        std::fs::write(project.path().join("ml.yaml"), "name: ml\n").unwrap();
        std::fs::write(project.path().join("req.txt"), "numpy\n").unwrap();

        // Nothing to build: the site provides these.
        for env in [
            EnvSpec::System,
            EnvSpec::Conda { env: "ml".into() },
            EnvSpec::Docker {
                image: "python:3.12".into(),
            },
            EnvSpec::Nix {
                expr: ".#default".into(),
            },
            EnvSpec::Apptainer {
                image: "img.sif".into(),
            },
        ] {
            assert!(built_on_the_node(&env, project.path()).is_none(), "{env:?}");
        }

        // A conda YAML file and a uv environment are built there.
        let conda = EnvSpec::Conda {
            env: "ml.yaml".into(),
        };
        let (key, steps) = built_on_the_node(&conda, project.path()).unwrap();
        // Pinned: the key is made of the environment's label, the display of
        // every step and the bytes of every file the steps read, so dropping
        // any of the three changes this one value. A node rebuilds what it
        // had built when it changes, which is the point of the key.
        assert_eq!(key, "bf55073f243ef0ea1986094efe8a182c");
        assert_eq!(steps.len(), 1);
        assert!(steps[0].display().contains("conda env update"), "{steps:?}");
        let (uv_key, uv_steps) = built_on_the_node(
            &EnvSpec::Uv {
                project: None,
                requirements: Some("req.txt".into()),
            },
            project.path(),
        )
        .unwrap();
        assert!(!uv_steps.is_empty());
        assert_ne!(uv_key, key);

        // The key carries the content of the file the steps read...
        std::fs::write(
            project.path().join("ml.yaml"),
            "name: ml\ndependencies: [numpy]\n",
        )
        .unwrap();
        let (changed, _) = built_on_the_node(&conda, project.path()).unwrap();
        assert_ne!(changed, key);
        // ...and the steps themselves.
        let other = EnvSpec::Conda {
            env: "other.yaml".into(),
        };
        std::fs::write(
            project.path().join("other.yaml"),
            "name: ml\ndependencies: [numpy]\n",
        )
        .unwrap();
        let (other_key, _) = built_on_the_node(&other, project.path()).unwrap();
        assert_ne!(other_key, changed);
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
            // The same environments are legal on the submitting host, where a
            // container binds the project directory.
            let here = Wrap {
                docker: DockerRun {
                    project_dir: "/project",
                    ..DockerRun::default()
                },
                ..Wrap::here(SHELL)
            };
            assert!(wrap("work", Some(&env), &here).is_ok(), "{env:?}");
        }
    }

    /// An executor that binds nothing cannot run a rule that reads or writes a
    /// file in a container: that was the whole of #87, and it is refused by
    /// name rather than run outside the project.
    #[test]
    fn a_container_without_the_project_is_refused() {
        let refused = wrap(
            "work",
            Some(&EnvSpec::Docker {
                image: "python:3.12".into(),
            }),
            &Wrap::here(SHELL),
        )
        .unwrap_err();
        assert!(refused.reason.contains("project directory"), "{refused:?}");
    }

    #[test]
    fn a_singularity_only_site_uses_the_name_it_has() {
        let wrapped = wrap(
            "work",
            Some(&EnvSpec::Apptainer {
                image: "img.sif".into(),
            }),
            &Wrap {
                container: "singularity",
                ..Wrap::offline(SHELL)
            },
        )
        .unwrap();
        assert!(
            wrapped.command.starts_with("singularity exec "),
            "{wrapped:?}"
        );
    }

    /// Where both names are there, or neither, the command is `apptainer`.
    #[test]
    fn the_container_runner_is_the_one_the_path_has() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().as_os_str();
        assert_eq!(container_command_in(path), "apptainer");
        std::fs::write(dir.path().join("singularity"), "").unwrap();
        assert_eq!(container_command_in(path), "singularity");
        std::fs::write(dir.path().join("apptainer"), "").unwrap();
        assert_eq!(container_command_in(path), "apptainer");

        let own = std::env::var_os("PATH").unwrap_or_default();
        assert_eq!(container_command(), container_command_in(&own));
    }

    /// `ox run` says what it prepares, and what it refuses, in these words.
    #[test]
    fn messages_name_the_environment_the_rule_declares() {
        for (env, expected) in [
            (EnvSpec::System, "the system environment"),
            (uv(None, Some("req.txt")), "the uv requirements of req.txt"),
            (
                uv(Some("env/pyproject.toml"), None),
                "the uv project of env/pyproject.toml",
            ),
            (uv(None, None), "the uv project"),
            (
                EnvSpec::Conda {
                    env: "ml.yaml".into(),
                },
                "the conda environment of ml.yaml",
            ),
            (
                EnvSpec::Conda { env: "ml".into() },
                "the conda environment ml",
            ),
            (
                EnvSpec::Docker {
                    image: "python:3.12".into(),
                },
                "the Docker image python:3.12",
            ),
            (
                EnvSpec::Nix {
                    expr: ".#dev".into(),
                },
                "the nix environment .#dev",
            ),
            (
                EnvSpec::Apptainer {
                    image: "img.sif".into(),
                },
                "the Apptainer image img.sif",
            ),
        ] {
            assert_eq!(label(&env), expected);
        }

        let docker = EnvSpec::Docker {
            image: "python:3.12".into(),
        };
        let refused = wrap("work", Some(&docker), &offline(SHELL)).unwrap_err();
        assert_eq!(
            refused.to_string(),
            "docker = \"python:3.12\": a Docker daemon is not there to run it on a compute node; \
             use apptainer = \"<image>.sif\" instead"
        );
    }

    #[test]
    fn preparations_resolve_what_the_job_will_not() {
        let prepared = |env: EnvSpec| {
            let prep = preparation(&env).unwrap();
            (
                prep.paths,
                prep.steps
                    .iter()
                    .map(PrepareStep::display)
                    .collect::<Vec<_>>(),
            )
        };
        // Not `uv sync`: it uninstalls what an extra put in the environment.
        assert_eq!(
            prepared(uv(Some("pyproject.toml"), None)),
            (
                vec!["pyproject.toml".to_string()],
                vec!["uv run -- true".to_string()]
            )
        );
        assert_eq!(
            prepared(uv(None, Some("req.txt"))),
            (
                vec!["req.txt".to_string()],
                vec!["uv run --with-requirements req.txt -- true".to_string()]
            )
        );
        assert_eq!(
            prepared(EnvSpec::Apptainer {
                image: "img.sif".into()
            }),
            (vec!["img.sif".to_string()], vec![])
        );
        assert_eq!(
            prepared(EnvSpec::Nix { expr: ".#d".into() }),
            (vec![], vec!["nix develop .#d -c true".to_string()])
        );
        assert_eq!(
            prepared(EnvSpec::Conda { env: "ml".into() }),
            (vec![], vec!["conda run -n ml true".to_string()])
        );
        // Not `conda env create --yes`, which removes the environment the
        // jobs still running are in and builds it again.
        assert_eq!(
            prepared(EnvSpec::Conda {
                env: "env.yaml".into()
            }),
            (
                vec!["env.yaml".to_string()],
                vec!["conda env update -f env.yaml -n env --prune".to_string()]
            )
        );
    }

    /// A preparation reads the variables a tool of the environment may read,
    /// and nothing else: a rule's own `SEED` must not make one preparation
    /// per job (#73).
    #[test]
    fn only_the_variables_a_tool_reads_tell_two_preparations_apart() {
        let declared = BTreeMap::from([
            ("UV_CACHE_DIR".to_string(), "/work/cache".to_string()),
            ("CONDA_PKGS_DIRS".to_string(), "/work/pkgs".to_string()),
            ("APPTAINER_BIND".to_string(), "/scratch".to_string()),
            ("SINGULARITY_NV".to_string(), "1".to_string()),
            ("NIX_PATH".to_string(), "/nix".to_string()),
            ("XDG_CACHE_HOME".to_string(), "/work/xdg".to_string()),
            ("PATH".to_string(), "/opt/bin".to_string()),
            ("HOME".to_string(), "/work/home".to_string()),
            ("SEED".to_string(), "17".to_string()),
            ("SAMPLE".to_string(), "s01".to_string()),
        ]);
        let read = tool_variables(&declared);
        assert_eq!(read.len(), 8, "{read:?}");
        assert_eq!(
            read.get("UV_CACHE_DIR").map(String::as_str),
            Some("/work/cache")
        );
        assert!(!read.contains_key("SEED"), "{read:?}");
        assert!(!read.contains_key("SAMPLE"), "{read:?}");
    }
}
