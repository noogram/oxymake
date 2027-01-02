//! DAG driver script generation for Ray.
//!
//! Instead of submitting N individual Ray jobs and polling for upstream
//! completion sequentially, this module generates a single Python driver
//! script that encodes the entire DAG using `@ray.remote` functions and
//! ObjectRef dependency chaining. The driver is submitted as ONE Ray job;
//! Ray schedules all tasks optimally via its internal scheduler.
//!
//! Benefits:
//! - One Ray job submission instead of N
//! - Ray handles all scheduling, retries, and placement
//! - `ray.cancel()` on the driver cascades to downstream tasks
//! - The Ray dashboard shows the full task graph
//! - `submit_dag()` returns immediately (fire-and-forget)

use std::collections::{HashMap, HashSet};
use std::fmt::Write;

use ox_core::job_graph::JobGraph;
use ox_core::model::{ConcreteJob, ExecutionBlock, JobId};
use ox_core::traits::executor::ExecContext;

use crate::call_mode;
use crate::error::RayError;

/// Generate a Python driver script that encodes the uncached DAG for Ray.
///
/// Jobs whose IDs appear in `skip_jobs` are omitted from the generated
/// script — they are cached and don't need re-execution.
///
/// The generated script:
/// 1. Connects to the Ray cluster via `ray.init()`
/// 2. Defines a `@ray.remote` function that runs shell commands
/// 3. Submits only uncached jobs as Ray tasks with ObjectRef dependencies
/// 4. Waits for all submitted tasks to complete
/// 5. Reports results
pub fn generate_driver(
    graph: &JobGraph,
    ctx: &ExecContext,
    staging_dir: &std::path::Path,
    skip_jobs: &HashSet<JobId>,
) -> Result<String, RayError> {
    generate_driver_with_python(graph, ctx, staging_dir, skip_jobs, "python3")
}

/// Generate a DAG driver whose call wrappers use the selected Python executable.
pub(crate) fn generate_driver_with_python(
    graph: &JobGraph,
    ctx: &ExecContext,
    staging_dir: &std::path::Path,
    skip_jobs: &HashSet<JobId>,
    python: &str,
) -> Result<String, RayError> {
    let topo_order = graph
        .priority_topological_order()
        .map_err(|e| RayError::CallModeError(format!("topological sort failed: {e}")))?;

    // Filter out cached jobs.
    let active_order: Vec<&JobId> = topo_order
        .into_iter()
        .filter(|id| !skip_jobs.contains(id))
        .collect();

    if active_order.is_empty() {
        return Ok(empty_driver());
    }

    let mut script = String::with_capacity(8192);

    write_header(&mut script);
    write_remote_functions(&mut script, staging_dir);
    write_dag_tasks(&mut script, graph, &active_order, ctx, staging_dir, python)?;
    write_wait_and_report(&mut script, graph, &active_order, staging_dir);

    Ok(script)
}

/// Generate an empty driver that immediately exits (for empty DAGs).
fn empty_driver() -> String {
    "#!/usr/bin/env python3\nimport sys\nprint('OxyMake: empty DAG, nothing to do')\nsys.exit(0)\n"
        .to_string()
}

/// Write the script header with imports.
fn write_header(script: &mut String) {
    writeln!(script, "#!/usr/bin/env python3").unwrap();
    writeln!(
        script,
        "\"\"\"Auto-generated OxyMake DAG driver for Ray.\n\
         \n\
         This script encodes the full job DAG using @ray.remote tasks with\n\
         ObjectRef dependency chaining. Ray handles scheduling, parallelism,\n\
         and failure propagation natively.\"\"\""
    )
    .unwrap();
    writeln!(script, "import json").unwrap();
    writeln!(script, "import os").unwrap();
    writeln!(script, "import shutil").unwrap();
    writeln!(script, "import signal").unwrap();
    writeln!(script, "import socket").unwrap();
    writeln!(script, "import subprocess").unwrap();
    writeln!(script, "import sys").unwrap();
    writeln!(script, "import tempfile").unwrap();
    writeln!(script, "import threading").unwrap();
    writeln!(script, "import time").unwrap();
    writeln!(script).unwrap();
    writeln!(script, "import ray").unwrap();
    writeln!(script).unwrap();
    writeln!(script, "ray.init()").unwrap();
    writeln!(script).unwrap();
}

/// Python helpers shared by the task functions: build the environment the
/// rule declares (once per node, under a lock), run the task's single child
/// in its own process group so a timeout reaches all of it, read its
/// `os.wait4` usage, and publish the per-task record (see
/// [`crate::task_record`]) by writing a temporary file and renaming it.
/// Expects `TASKS_DIR` to be defined before it.
const MEASURED_TASK_HELPERS: &str = r#"
try:
    import fcntl
except ImportError:  # No file locking here; the preparation runs unguarded.
    fcntl = None

# The command's own process group, so that a timeout reaches the whole of it.
_GROUP = {'process_group': 0} if sys.version_info >= (3, 11) else {'start_new_session': True}
# The same grace period the local executor gives a job between TERM and KILL.
_GRACE = float(os.environ.get('OX_SHUTDOWN_GRACE_SECS', '10'))


def _record_path(job_id):
    name = job_id.replace('%', '%25').replace('/', '%2F') + '.json'
    return os.path.join(TASKS_DIR, name)


def _write_record(record):
    """Publish a task record atomically. A record never fails its task."""
    try:
        os.makedirs(TASKS_DIR, exist_ok=True)
        path = _record_path(record['job_id'])
        temporary = f'{path}.tmp-{os.getpid()}'
        with open(temporary, 'w') as f:
            json.dump(record, f)
        os.replace(temporary, path)
    except Exception as e:
        print(f"OxyMake: could not write the record of {record['job_id']}: {e}", file=sys.stderr)


def _node_id():
    try:
        return ray.get_runtime_context().get_node_id()
    except Exception:
        return None


def _container_command():
    """apptainer, or singularity on a node that has only the older name."""
    if shutil.which('apptainer') is None and shutil.which('singularity') is not None:
        return 'singularity'
    return 'apptainer'


def _docker_user():
    """What `--user` must be on this node.

    Rootless Docker maps the container's root onto the calling user, so `0:0`
    is that user and any other id writes files nobody can remove. Rootful
    Docker needs the calling user named, or the outputs belong to root.
    """
    try:
        info = subprocess.run(['docker', 'info', '--format', '{{.SecurityOptions}}'],
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    except OSError:
        return '%d:%d' % (os.getuid(), os.getgid())
    if b'rootless' in (info.stdout or b''):
        return '0:0'
    return '%d:%d' % (os.getuid(), os.getgid())


def _remove_container(name):
    """`docker run --rm` is the client's own doing, so a client that was
    killed leaves the container running; and a retry would then be refused
    the name."""
    if not name:
        return
    try:
        subprocess.run(['docker', 'rm', '--force', '--volumes', name],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except OSError:
        pass


def _prepare(key, steps, work_dir, env):
    """Build an environment on this node, once per run, per node and per key.

    Several tasks that create or update one conda environment at the same time
    destroy it, so the steps run under a lock and leave a stamp. Both are
    node-local: it is the node's own environment that is being built. The key
    carries the run, as a local run prepares once per run: an environment
    somebody changed by hand between two runs is built again rather than
    leaving every task of the next run to fail. The directory carries the
    user: a second user of the node cannot write in the first one's.
    """
    base = os.path.join(tempfile.gettempdir(), 'oxymake-environments-%d' % os.getuid())
    os.makedirs(base, exist_ok=True)
    stamp = os.path.join(base, key + '.done')
    guard = open(os.path.join(base, key + '.lock'), 'w')
    try:
        if fcntl is not None:
            fcntl.flock(guard, fcntl.LOCK_EX)
        if os.path.exists(stamp):
            return
        for step in steps:
            done = subprocess.run(step, cwd=work_dir, env=env,
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            if done.returncode != 0:
                said = (done.stderr or done.stdout or b'').decode(errors='replace').strip()
                raise RuntimeError(
                    'preparing the environment failed: %s (exit %d): %s'
                    % (' '.join(step), done.returncode, said[-2000:]))
        with open(stamp, 'w'):
            pass
    finally:
        guard.close()


def _kill_group(pid, sig):
    # The command leads its group, which outlives it: its own pid names it.
    try:
        os.killpg(pid, sig)
    except OSError:
        pass


def _end_group(pid, until):
    """Leave nothing of a command that passed its limit.

    The shell dies at SIGTERM while a program it started may still be ending,
    or be deaf to the signal: the rest of the group has until the end of the
    grace period.
    """
    while time.monotonic() < until:
        try:
            os.killpg(pid, 0)
        except OSError:
            return
        time.sleep(0.05)
    _kill_group(pid, signal.SIGKILL)


def _remove_output(path):
    try:
        os.remove(path)
    except OSError:
        pass  # Match local best-effort remove_file cleanup.


def _output_identity(path):
    try:
        stat = os.stat(path)
        return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns
    except OSError:
        return None


def _cleanup_outputs(outputs, clean_outputs, before=None):
    kept = []
    for path, temporary in outputs:
        if clean_outputs != 'never':
            previous = before.get(path) if before is not None else None
            if previous is not None and previous == _output_identity(path):
                kept.append(path)
            else:
                _remove_output(path)
        _remove_output(temporary)
    return ('; kept, unchanged by this attempt: ' + ', '.join(kept)) if kept else ''


def _finalize_outputs(outputs, clean_outputs, before=None):
    for path, _ in outputs:
        if not os.path.exists(path):
            kept = _cleanup_outputs(outputs, clean_outputs, before)
            raise RuntimeError(f'OutputMissing: {path}{kept}')
    if clean_outputs == 'never':
        for _, temporary in outputs:
            _remove_output(temporary)
        return
    staged = []
    for path, temporary in outputs:
        try:
            os.replace(path, temporary)
        except OSError as e:
            for original, scratch in staged:
                try:
                    os.replace(scratch, original)
                except OSError:
                    pass
            raise RuntimeError(f'AtomicWriteFailed: {path}: stage rename failed: {e}') from e
        staged.append((path, temporary))
    for path, temporary in outputs:
        try:
            os.replace(temporary, path)
        except OSError as e:
            _cleanup_outputs(outputs, clean_outputs)
            raise RuntimeError(f'AtomicWriteFailed: {path}: commit rename failed: {e}') from e


def _run_measured(job_id, args, work_dir, env_vars, outputs, clean_outputs,
                  timeout_s, prepare, container):
    """Run one command and record its usage, wherever and however it ends.

    `args` is the command the local executor would run, inside the environment
    the rule declares: the rule's own shell, and the interpreter of a `script`,
    `run` or `call` rule (#86). The child is reaped with os.wait4 rather than
    read from RUSAGE_CHILDREN: Ray reuses worker processes, and that counter
    accumulates across tasks.
    """
    outputs = [(os.path.join(work_dir, path), os.path.join(work_dir, temporary))
               for path, temporary in outputs]
    # Match local pre-execution cleanup: scratch first, then outputs only
    # for the default policy. Removal is best effort for every path.
    for path, temporary in outputs:
        _remove_output(temporary)
        if clean_outputs == 'always':
            _remove_output(path)
    before = {path: _output_identity(path) for path, _ in outputs}
    env = {**os.environ, **env_vars}
    env['OX_CONTAINER_RUNNER'] = _container_command()
    if container:
        env['OX_DOCKER_USER'] = _docker_user()
    start = time.time()
    record = {'job_id': job_id, 'started_at': start, 'node_id': _node_id(),
              'hostname': socket.gethostname()}
    expired = []
    try:
        # The local executor creates the parent directory of every declared
        # output before it runs the command; the worker has to do the same,
        # on every attempt, or a rule whose output sits in a directory that
        # does not exist yet fails (#118).
        for path, _ in outputs:
            directory = os.path.dirname(path)
            if directory:
                try:
                    os.makedirs(directory, exist_ok=True)
                except OSError as e:
                    raise RuntimeError(f'OutputDirectoryFailed: {directory}: {e}') from e
        if prepare:
            _prepare(prepare[0], prepare[1], work_dir, env)
        # A container the previous attempt left behind would take the name.
        _remove_container(container)
        with tempfile.TemporaryFile() as err:
            child = subprocess.Popen(args, cwd=work_dir, env=env,
                                     stdout=subprocess.DEVNULL, stderr=err, **_GROUP)
            finished = threading.Event()
            timer = None
            if timeout_s:
                def _expire():
                    expired.append(time.monotonic() + _GRACE)
                    _kill_group(child.pid, signal.SIGTERM)
                    if not finished.wait(_GRACE):
                        _kill_group(child.pid, signal.SIGKILL)
                timer = threading.Timer(timeout_s, _expire)
                timer.daemon = True
                timer.start()
            try:
                if hasattr(os, 'wait4'):
                    _, status, usage = os.wait4(child.pid, 0)
                    child.returncode = os.WEXITSTATUS(status) if os.WIFEXITED(status) else -os.WTERMSIG(status)
                else:  # No per-child usage on this platform (Windows).
                    child.wait()
                    usage = None
                if expired:
                    _end_group(child.pid, expired[0])
            except BaseException:
                # SIGTERM reaches a Ray worker as SystemExit, which is not an
                # Exception. The command has a group of its own, so killing
                # the shell alone would leave it running — and a container of
                # it writing into the project.
                _kill_group(child.pid, signal.SIGKILL)
                child.kill()
                child.wait()
                raise
            finally:
                finished.set()
                if timer is not None:
                    timer.cancel()
            err.seek(0, os.SEEK_END)
            err.seek(max(0, err.tell() - 8192))
            stderr = err.read().decode(errors='replace')
    except BaseException as e:
        # BaseException and not Exception: `ray job stop` and `ox cancel` end
        # the worker with SystemExit, and the container must go with it.
        _remove_container(container)
        kept = _cleanup_outputs(outputs, clean_outputs, before)
        end = time.time()
        record.update(status='failed', exit_code=None, ended_at=end,
                      wall_time_ms=int((end - start) * 1000), cpu_time_ms=None,
                      peak_rss_bytes=None, error=(str(e) + kept)[-500:])
        _write_record(record)
        if isinstance(e, Exception):
            raise RuntimeError(str(e) + kept) from e
        raise
    _remove_container(container)
    end = time.time()
    elapsed = end - start
    record.update(
        status='completed' if child.returncode == 0 and not expired else 'failed',
        exit_code=child.returncode,
        ended_at=end,
        wall_time_ms=int(elapsed * 1000),
        cpu_time_ms=None if usage is None else int(round((usage.ru_utime + usage.ru_stime) * 1000)),
        # ru_maxrss is in bytes on macOS and in KiB on Linux.
        peak_rss_bytes=None if usage is None else usage.ru_maxrss * (1 if sys.platform == 'darwin' else 1024),
    )
    if expired:
        kept = _cleanup_outputs(outputs, clean_outputs, before)
        msg = f'TimedOut: the job exceeded its timeout of {timeout_s}s{kept}'
        record['error'] = msg[-500:]
        _write_record(record)
        raise RuntimeError(f'Job {job_id} {msg}')
    if child.returncode != 0:
        kept = _cleanup_outputs(outputs, clean_outputs, before)
        msg = (stderr[-2000:] if stderr else '(no stderr)') + kept
        record['error'] = msg[-500:]
        _write_record(record)
        raise RuntimeError(f'Job {job_id} failed (exit {child.returncode}, {elapsed:.1f}s): {msg}')
    try:
        _finalize_outputs(outputs, clean_outputs, before)
    except Exception as e:
        record.update(status='failed', error=str(e)[-500:])
        _write_record(record)
        raise
    _write_record(record)
    print(f'Job {job_id} succeeded ({elapsed:.1f}s)')
    return child.returncode

"#;

/// Write the `@ray.remote` task functions.
fn write_remote_functions(script: &mut String, staging_dir: &std::path::Path) {
    let tasks_dir = staging_dir.join(crate::task_record::TASKS_DIR);
    writeln!(
        script,
        "TASKS_DIR = \"{}\"",
        python_string_escape(&tasks_dir.to_string_lossy())
    )
    .unwrap();
    script.push_str(MEASURED_TASK_HELPERS);
    writeln!(script).unwrap();

    // One task function for every kind of rule: the command is decided on the
    // submitting host, by the same function the local executor asks (#86).
    // *deps are ObjectRefs — Ray waits for them before scheduling this task.
    writeln!(script, "@ray.remote").unwrap();
    writeln!(
        script,
        "def run_shell(job_id, argv, work_dir, env_vars, outputs, clean_outputs, timeout_s, prepare, container, *deps):"
    )
    .unwrap();
    writeln!(
        script,
        "    \"\"\"Run one rule's command. *deps are ObjectRefs — Ray waits for them.\"\"\""
    )
    .unwrap();
    writeln!(
        script,
        "    return _run_measured(job_id, argv, work_dir, env_vars, outputs, clean_outputs, timeout_s, prepare, container)"
    )
    .unwrap();
    writeln!(script).unwrap();
}

/// Write the DAG task submissions with ObjectRef dependency chaining.
fn write_dag_tasks(
    script: &mut String,
    graph: &JobGraph,
    topo_order: &[&JobId],
    ctx: &ExecContext,
    staging_dir: &std::path::Path,
    python: &str,
) -> Result<(), RayError> {
    writeln!(script, "# --- DAG task submissions ---").unwrap();
    writeln!(
        script,
        "print(f'OxyMake: submitting DAG with {} tasks to Ray')",
        topo_order.len()
    )
    .unwrap();
    writeln!(script).unwrap();

    // Map job IDs to Python variable names for ObjectRef references.
    let var_names: HashMap<&str, String> = topo_order
        .iter()
        .enumerate()
        .map(|(i, id)| (id.as_str(), format!("ref_{i}")))
        .collect();

    for job_id in topo_order {
        let job = match graph.get_job(job_id) {
            Some(j) => j,
            None => continue,
        };

        let var_name = &var_names[job_id.as_str()];

        // Build the dependency argument list (upstream ObjectRefs).
        let upstream_ids = graph.upstream(job_id);
        let deps_args: Vec<String> = upstream_ids
            .iter()
            .filter_map(|uid| var_names.get(uid.as_str()).cloned())
            .collect();

        let deps_str = if deps_args.is_empty() {
            String::new()
        } else {
            format!(", {}", deps_args.join(", "))
        };

        // Emit the task submission based on execution block type.
        write_task_submission(script, job, var_name, &deps_str, ctx, staging_dir, python)?;
    }

    Ok(())
}

/// Write a single task submission line.
fn write_task_submission(
    script: &mut String,
    job: &ConcreteJob,
    var_name: &str,
    deps_str: &str,
    ctx: &ExecContext,
    staging_dir: &std::path::Path,
    python: &str,
) -> Result<(), RayError> {
    let project_dir = ctx.project_dir.display();
    let job_id_str = job.id.as_str();
    let escaped_id = python_string_escape(job_id_str);

    // Build resource options string for .options() if resources are specified.
    let resources = crate::resource_mapper::map_resources(&job.resources)?;
    let mut options_parts: Vec<String> = Vec::new();
    if let Some(cpus) = resources.num_cpus {
        options_parts.push(format!("num_cpus={cpus}"));
    }
    if let Some(gpus) = resources.num_gpus {
        options_parts.push(format!("num_gpus={gpus}"));
    }
    if let Some(memory_bytes) = resources.memory_bytes {
        options_parts.push(format!("memory={memory_bytes}"));
    }

    // `retries = N` allows N executions after the first, which is what Ray's
    // own `max_retries` counts (#90). Ray retries an exception only when told
    // to (#86). A rule without `retries` keeps Ray's default.
    let executions = job.error_strategy.max_executions();
    if executions > 1 {
        options_parts.push(format!("max_retries={}", executions - 1));
        options_parts.push("retry_exceptions=True".to_string());
    }

    if !resources.custom.is_empty() {
        let data = serde_json::to_string(&resources.custom).expect("validated finite resources");
        options_parts.push(format!(
            "resources=json.loads(\"{}\")",
            python_string_escape(&data)
        ));
    }

    let options_suffix = if options_parts.is_empty() {
        String::new()
    } else {
        format!(".options({})", options_parts.join(", "))
    };
    let env_json = serde_json::to_string(&job.env).expect("environment variables serialize");
    let env_arg = format!("json.loads(\"{}\")", python_string_escape(&env_json));

    // Resolve staging pairs with the same path function as local. A `call`
    // rule's files participate like any other: its wrapper writes each
    // declared file whatever the output's `materialize` says, so each is
    // staged, checked and finalized here (#105).
    let outputs: Vec<_> = job
        .outputs
        .iter()
        .filter_map(|output| match &output.reference {
            ox_core::model::OutputRef::File(path) => {
                Some((path.clone(), ox_core::atomic_output::temp_path(path)))
            }
            _ => None,
        })
        .collect();
    let output_json = serde_json::to_string(&outputs).expect("output paths serialize");
    let output_args = format!(
        ", json.loads(\"{}\"), \"{}\"",
        python_string_escape(&output_json),
        job.clean_outputs
    );

    // The command, decided once for every executor, then wrapped in the
    // environment the rule declares (#86). A `call` rule has no command of
    // its own: its wrapper is generated here and run like any other.
    let command = match &job.execution {
        ExecutionBlock::Call { .. } => {
            let wrapper = call_mode::generate_wrapper(job)?;
            let wrapper_file = staging_dir.join(format!("{job_id_str}.call_wrapper.py"));
            std::fs::create_dir_all(staging_dir).map_err(RayError::Io)?;
            std::fs::write(&wrapper_file, wrapper).map_err(RayError::Io)?;
            // `--ray-python` names the interpreter that has Ray. Inside a
            // declared environment the interpreter is the environment's. The
            // wrapper imports `ray` only to read an object-store input, which
            // no workflow file produces, so the environment does not have to
            // hold `ray` for a `call` rule that reads and writes files.
            let interpreter = if job.environment.is_some() {
                "python3"
            } else {
                python
            };
            call_mode::wrapper_command_with_python(&wrapper_file, interpreter)
        }
        _ => ox_core::job_command::command(job).expect("only a call rule has no command"),
    };
    let shell = job
        .shell_executable
        .as_deref()
        .unwrap_or(ox_core::model::DEFAULT_SHELL);
    let container = matches!(
        job.environment,
        Some(ox_core::model::EnvSpec::Docker { .. })
    )
    .then(|| container_name(&ctx.run_id, job_id_str));
    let project = ctx.project_dir.to_string_lossy().into_owned();
    let variables: Vec<String> = job.env.keys().cloned().collect();
    let wrapped = ox_core::environment::wrap(
        &command,
        job.environment.as_ref(),
        &ox_core::environment::Wrap {
            shell,
            offline: false,
            // Whichever name the node that takes the task has; the driver
            // sets both variables before it runs the command.
            container: "\"$OX_CONTAINER_RUNNER\"",
            docker: ox_core::environment::DockerRun {
                project_dir: &project,
                name: container.as_deref().unwrap_or_default(),
                user: "$OX_DOCKER_USER",
                home: container.as_ref().map_or("", |_| "/tmp"),
                variables: &variables,
                stdin: false,
            },
        },
    )
    .map_err(|refused| RayError::UnsupportedEnv(refused.to_string()))?;
    debug_assert!(wrapped.prelude.is_empty());
    let argv =
        serde_json::to_string(&[shell, "-c", &wrapped.command]).expect("a command serializes");
    let argv_arg = format!("json.loads(\"{}\")", python_string_escape(&argv));

    // What the node builds before it can enter the environment, once per node
    // and per content, under a lock: several tasks that build one conda
    // environment at the same time destroy it (#73).
    let prepare = job
        .environment
        .as_ref()
        .and_then(|env| ox_core::environment::built_on_the_node(env, &ctx.project_dir))
        .map(|(key, steps)| {
            let argv: Vec<Vec<String>> = steps.into_iter().map(|step| step.argv).collect();
            // Once per run, per node and per content: a local run prepares
            // once per run, and an environment somebody changed by hand
            // between two runs must be built again rather than leaving every
            // task of the next run to fail.
            let key = format!("{}-{key}", ctx.run_id);
            let data = serde_json::to_string(&(key, argv)).expect("a preparation serializes");
            format!("json.loads(\"{}\")", python_string_escape(&data))
        })
        .unwrap_or_else(|| "None".to_string());
    let timeout = job
        .timeout
        .map(|d| d.as_secs_f64().to_string())
        .unwrap_or_else(|| "None".to_string());
    let container_arg = match &container {
        Some(name) => format!("\"{}\"", python_string_escape(name)),
        None => "None".to_string(),
    };

    writeln!(
        script,
        "{var_name} = run_shell{options_suffix}.remote(\"{escaped_id}\", {argv_arg}, \
         \"{project_dir}\", {env_arg}{output_args}, {timeout}, {prepare}, {container_arg}{deps_str})"
    )
    .unwrap();

    Ok(())
}

/// Write the final wait-and-report block.
///
/// The driver waits for each task individually and writes a JSON results
/// file so that `ox status` can sync results back to state.db without
/// requiring the Ray Jobs API to expose per-task status.
fn write_wait_and_report(
    script: &mut String,
    _graph: &JobGraph,
    topo_order: &[&JobId],
    staging_dir: &std::path::Path,
) {
    writeln!(script).unwrap();
    writeln!(script, "import json").unwrap();
    writeln!(script).unwrap();
    writeln!(script, "# --- Collect results per task ---").unwrap();

    let total = topo_order.len();

    // Build a list of (var_name, job_id) for all tasks.
    writeln!(script, "task_refs = [").unwrap();
    for (i, job_id) in topo_order.iter().enumerate() {
        let escaped_id = python_string_escape(job_id.as_str());
        writeln!(script, "    (ref_{i}, \"{escaped_id}\"),").unwrap();
    }
    writeln!(script, "]").unwrap();
    writeln!(script).unwrap();

    // Wait for each task and record results.
    writeln!(script, "results = {{}}").unwrap();
    writeln!(script, "failed_count = 0").unwrap();
    writeln!(script, "for ref_obj, job_id in task_refs:").unwrap();
    writeln!(script, "    try:").unwrap();
    writeln!(script, "        ray.get(ref_obj)").unwrap();
    writeln!(
        script,
        "        results[job_id] = {{\"status\": \"completed\", \"exit_code\": 0}}"
    )
    .unwrap();
    writeln!(script, "    except Exception as e:").unwrap();
    writeln!(
        script,
        "        print(f'Job {{job_id}} failed: {{e}}', file=sys.stderr)"
    )
    .unwrap();
    writeln!(
        script,
        "        results[job_id] = {{\"status\": \"failed\", \"exit_code\": 1, \"error\": str(e)[:500]}}"
    )
    .unwrap();
    writeln!(script, "        failed_count += 1").unwrap();
    writeln!(script).unwrap();

    // Write results file for ox status to read.
    let results_path = staging_dir.join("results.json");
    let results_path_display = results_path.display();
    writeln!(script, "with open(\"{results_path_display}\", \"w\") as f:").unwrap();
    writeln!(script, "    json.dump(results, f)").unwrap();
    writeln!(script).unwrap();

    writeln!(script, "succeeded = {total} - failed_count").unwrap();
    writeln!(
        script,
        "print(f'OxyMake: {{succeeded}}/{total} tasks succeeded, {{failed_count}} failed')"
    )
    .unwrap();
    writeln!(script, "if failed_count > 0:").unwrap();
    writeln!(script, "    sys.exit(1)").unwrap();
}

/// The name of the container a Docker rule's command runs in, on whatever
/// node takes the task.
///
/// One name per rule and per run: two attempts of one task are sequential,
/// and the driver removes a container the previous attempt left behind. A job
/// id is not a Docker name (`[a-zA-Z0-9][a-zA-Z0-9_.-]*`), so it is hashed.
pub(crate) fn container_name(run_id: &str, job_id: &str) -> String {
    let digest = blake3::hash(format!("{run_id}\u{0}{job_id}").as_bytes()).to_hex();
    format!("oxymake-{}", &digest[..16])
}

/// Escape a string for embedding in a Python double-quoted string.
fn python_string_escape(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
        .replace('\t', "\\t")
}

#[cfg(test)]
mod tests {
    use super::*;
    use ox_core::job_graph::JobGraph;
    use ox_core::model::*;
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    fn shell_job(
        id: &str,
        command: &str,
        inputs: Vec<ResolvedInput>,
        outputs: Vec<ResolvedOutput>,
    ) -> ConcreteJob {
        ConcreteJob {
            resume: None,
            id: JobId::from(id),
            rule: RuleName::from("test-rule"),
            wildcards: BTreeMap::new(),
            tags: BTreeMap::new(),
            inputs,
            outputs,
            execution: ExecutionBlock::Shell {
                command: command.to_string(),
            },
            resources: BTreeMap::new(),
            env: Default::default(),
            environment: None,
            error_strategy: ErrorStrategy::default(),
            timeout: None,
            executor: None,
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

    /// A `call` job reading and writing files, for the materialization tests.
    fn call_job_with(
        id: &str,
        function: &str,
        inputs: Vec<&str>,
        outputs: Vec<(&str, MaterializePolicy)>,
    ) -> ConcreteJob {
        let inputs = inputs
            .into_iter()
            .map(|path| ResolvedInput {
                reference: OutputRef::File(path.into()),
                name: None,
                format: None,
            })
            .collect();
        let outputs = outputs
            .into_iter()
            .map(|(path, materialize)| ResolvedOutput {
                reference: OutputRef::File(path.into()),
                name: None,
                lifecycle: OutputLifecycle::Permanent,
                materialize,
                format: None,
            })
            .collect();
        let mut job = shell_job(id, "", inputs, outputs);
        job.execution = ExecutionBlock::Call {
            function: function.to_string(),
            lang: "python".into(),
        };
        job
    }

    fn ctx() -> ExecContext {
        ExecContext {
            global_job_limit: 8,
            run_id: "test-run".into(),
            log_dir: PathBuf::from("/tmp/logs"),
            project_dir: PathBuf::from("/tmp/project"),
            trusted_dirs: vec![],
            input_data: std::collections::HashMap::new(),
            memory_map: None,
        }
    }

    fn no_skip() -> HashSet<JobId> {
        HashSet::new()
    }

    fn submitted_ids(script: &str) -> Vec<String> {
        script
            .lines()
            .filter(|line| line.starts_with("ref_") && line.contains(".remote("))
            .map(|line| {
                let args = line.split_once(".remote(").unwrap().1;
                serde_json::from_str(args.split_once(", ").unwrap().0).unwrap()
            })
            .collect()
    }

    #[test]
    fn submission_order_preserves_independent_target_order() {
        // Deliberately different from alphabetical order.
        let graph = JobGraph::build(vec![
            shell_job("z-first", "true", vec![], vec![]),
            shell_job("a-second", "true", vec![], vec![]),
        ])
        .unwrap();
        let staging = tempfile::tempdir().unwrap();
        let script = generate_driver(&graph, &ctx(), staging.path(), &no_skip()).unwrap();
        assert_eq!(submitted_ids(&script), ["z-first", "a-second"]);
    }

    #[test]
    fn submission_order_prioritizes_ready_jobs() {
        let low = shell_job("low", "true", vec![], vec![]);
        let mut high = shell_job("high", "true", vec![], vec![]);
        high.priority = Some(u32::MAX);
        let other = shell_job("other", "true", vec![], vec![]);
        let graph = JobGraph::build(vec![low, high, other]).unwrap();
        let staging = tempfile::tempdir().unwrap();
        let script = generate_driver(&graph, &ctx(), staging.path(), &no_skip()).unwrap();
        assert_eq!(submitted_ids(&script), ["high", "low", "other"]);
    }

    /// The line a task is submitted on, for the job of that id.
    fn submission(script: &str, id: &str) -> String {
        script
            .lines()
            .find(|line| line.starts_with("ref_") && line.contains(&format!("(\"{id}\", ")))
            .unwrap_or_else(|| panic!("no submission of {id} in:\n{script}"))
            .to_string()
    }

    /// Every environment is entered on the worker, by the wrapper every
    /// backend shares, and the command keeps the rule's own shell (#86).
    /// Before, the command went to `/bin/sh` with no environment at all.
    #[test]
    fn a_task_enters_the_environment_its_rule_declares() {
        for (environment, expected) in [
            (
                EnvSpec::Conda {
                    env: "study".into(),
                },
                "conda run --no-capture-output -n 'study' '/bin/bash' -c 'true'",
            ),
            (
                EnvSpec::Uv {
                    project: None,
                    requirements: Some("req.txt".into()),
                },
                "uv run --with-requirements 'req.txt' -- '/bin/bash' -c 'true'",
            ),
            (
                EnvSpec::Nix {
                    expr: ".#default".into(),
                },
                "nix develop '.#default' -c '/bin/bash' -c 'true'",
            ),
            (
                // Whichever name the worker has, decided on the worker.
                EnvSpec::Apptainer {
                    image: "img.sif".into(),
                },
                "OX_CONTAINER_RUNNER", // the name is read on the worker
            ),
        ] {
            let mut job = shell_job("a", "true", vec![], vec![]);
            job.environment = Some(environment.clone());
            let graph = JobGraph::build(vec![job]).unwrap();
            let staging = tempfile::tempdir().unwrap();
            let script = generate_driver(&graph, &ctx(), staging.path(), &no_skip()).unwrap();
            let line = submission(&script, "a");
            assert!(line.contains(expected), "{environment:?}\n{line}");
            if matches!(environment, EnvSpec::Apptainer { .. }) {
                assert!(line.contains("exec --bind"), "{line}");
            }
        }
    }

    /// A container binds the project, carries a name the driver can remove,
    /// and asks the worker's own Docker who to run as (#87).
    #[test]
    fn a_container_task_binds_the_project_and_is_named() {
        let mut job = shell_job("a", "true", vec![], vec![]);
        job.environment = Some(EnvSpec::Docker {
            image: "python:3.12".into(),
        });
        let graph = JobGraph::build(vec![job]).unwrap();
        let staging = tempfile::tempdir().unwrap();
        let script = generate_driver(&graph, &ctx(), staging.path(), &no_skip()).unwrap();
        let line = submission(&script, "a");
        assert!(
            line.contains("docker run --rm --init --name 'oxymake-"),
            "{line}"
        );
        assert!(
            line.contains("--volume '/tmp/project:/tmp/project' --workdir '/tmp/project'"),
            "{line}"
        );
        assert!(line.contains("--user $OX_DOCKER_USER"), "{line}");
        // The same name is passed on its own, so the driver can remove it.
        assert!(line.contains(", \"oxymake-"), "{line}");
    }

    /// `script`, `run` and `call` reach the same interpreter as locally: one
    /// function decides it (#86).
    #[test]
    fn a_task_runs_the_command_the_local_executor_would() {
        let mut job = shell_job("a", "true", vec![], vec![]);
        job.execution = ExecutionBlock::Script {
            path: PathBuf::from("scripts/plot.R"),
            lang: Some("Rscript".into()),
        };
        let graph = JobGraph::build(vec![job.clone()]).unwrap();
        let staging = tempfile::tempdir().unwrap();
        let script = generate_driver(&graph, &ctx(), staging.path(), &no_skip()).unwrap();
        assert!(
            submission(&script, "a").contains("Rscript scripts/plot.R"),
            "{script}"
        );

        // A `run` block carries its code, with the Snakemake preamble, as the
        // local executor does; no file is staged for it any more.
        job.execution = ExecutionBlock::Run {
            code: "print(1)".into(),
            lang: "julia".into(),
        };
        let graph = JobGraph::build(vec![job]).unwrap();
        let staging = tempfile::tempdir().unwrap();
        let script = generate_driver(&graph, &ctx(), staging.path(), &no_skip()).unwrap();
        assert!(submission(&script, "a").contains("julia -c "), "{script}");
        assert!(!staging.path().join("a.script").exists());
    }

    /// `retries = N` gives N executions on Ray as it does locally, through
    /// Ray's own retries; a rule without it keeps Ray's default (#86).
    #[test]
    fn retries_become_rays_own() {
        let mut job = shell_job("a", "true", vec![], vec![]);
        job.error_strategy = ErrorStrategy::Retry {
            count: 3,
            backoff: Backoff::Constant,
        };
        let graph = JobGraph::build(vec![job]).unwrap();
        let staging = tempfile::tempdir().unwrap();
        let script = generate_driver(&graph, &ctx(), staging.path(), &no_skip()).unwrap();
        let line = submission(&script, "a");
        assert!(line.contains("max_retries=3"), "{line}");
        assert!(line.contains("retry_exceptions=True"), "{line}");
        assert_eq!(
            ErrorStrategy::Retry {
                count: 3,
                backoff: Backoff::Constant
            }
            .max_executions(),
            4
        );

        let plain = shell_job("b", "true", vec![], vec![]);
        let graph = JobGraph::build(vec![plain]).unwrap();
        let script = generate_driver(&graph, &ctx(), staging.path(), &no_skip()).unwrap();
        assert!(
            !submission(&script, "b").contains("max_retries"),
            "{script}"
        );
    }

    /// An environment that has to be built is built on the node, under a
    /// lock, before the first task that needs it (#73).
    #[test]
    fn a_built_environment_is_prepared_under_a_lock() {
        let mut job = shell_job("a", "true", vec![], vec![]);
        job.environment = Some(EnvSpec::Conda {
            env: "ml.yaml".into(),
        });
        job.timeout = Some(std::time::Duration::from_secs(90));
        let graph = JobGraph::build(vec![job]).unwrap();
        let staging = tempfile::tempdir().unwrap();
        let script = generate_driver(&graph, &ctx(), staging.path(), &no_skip()).unwrap();
        let line = submission(&script, "a");
        assert!(line.contains("conda\\\",\\\"env\\\",\\\"update"), "{line}");
        assert!(line.contains("90"), "{line}");
        assert!(script.contains("fcntl.flock"), "{script}");
        // A named conda environment is the site's to provide: nothing is built.
        let mut named = shell_job("b", "true", vec![], vec![]);
        named.environment = Some(EnvSpec::Conda { env: "ml".into() });
        let graph = JobGraph::build(vec![named]).unwrap();
        let script = generate_driver(&graph, &ctx(), staging.path(), &no_skip()).unwrap();
        assert!(
            submission(&script, "b").contains(", None, None"),
            "{script}"
        );
    }

    #[test]
    fn dag_tasks_receive_declared_environment() {
        let mut job = shell_job("a", "true", vec![], vec![]);
        job.env
            .insert("DECLARED_VALUE".into(), "quotes \" and $()".into());
        let graph = JobGraph::build(vec![job]).unwrap();
        let staging = tempfile::tempdir().unwrap();
        let script = generate_driver(&graph, &ctx(), staging.path(), &no_skip()).unwrap();

        assert!(script.contains("env = {**os.environ, **env_vars}"));
        assert!(script.contains("DECLARED_VALUE"));
        assert!(script.contains("quotes"));
        assert!(script.contains("$()"));
        let parsed = std::process::Command::new("python3")
            .args(["-c", "import ast,sys; ast.parse(sys.stdin.read())"])
            .stdin(std::process::Stdio::piped())
            .spawn()
            .and_then(|mut child| {
                use std::io::Write;
                child.stdin.as_mut().unwrap().write_all(script.as_bytes())?;
                child.wait()
            })
            .unwrap();
        assert!(parsed.success());
    }

    #[test]
    fn task_resources_round_trip_every_task_kind_and_memory_alias() {
        let kinds = [
            ExecutionBlock::Shell {
                command: "true".into(),
            },
            ExecutionBlock::Script {
                path: "task.py".into(),
                lang: Some("python".into()),
            },
            ExecutionBlock::Run {
                code: "pass".into(),
                lang: "python".into(),
            },
            ExecutionBlock::Call {
                function: "tasks:work".into(),
                lang: "python".into(),
            },
        ];
        let memory_aliases = [
            ("mem", ResourceValue::Int(17), 17_u64),
            ("memory", ResourceValue::Str("2KiB".into()), 2_048),
            ("mem_mb", ResourceValue::Int(3), 3 * 1_048_576),
            (
                "mem_gb",
                ResourceValue::Float(ox_core::OrderedFloat(0.5)),
                536_870_912,
            ),
        ];
        let name = "metal'\"\\é";
        for execution in kinds {
            for (memory_key, memory_value, expected_bytes) in &memory_aliases {
                let mut job = shell_job("a", "true", vec![], vec![]);
                job.execution = execution.clone();
                job.resources.insert("cpu".into(), ResourceValue::Int(2));
                job.resources.insert(name.into(), ResourceValue::Int(1));
                job.resources
                    .insert((*memory_key).into(), memory_value.clone());
                let graph = JobGraph::build(vec![job]).unwrap();
                let staging = tempfile::tempdir().unwrap();
                let script = generate_driver(&graph, &ctx(), staging.path(), &no_skip()).unwrap();
                let source = staging.path().join("driver.py");
                std::fs::write(&source, script).unwrap();
                // Decode actual Python syntax, without importing Ray or executing recipes.
                let output = std::process::Command::new("python3")
                    .args(["-c", r#"import ast, json, sys
root = ast.parse(open(sys.argv[1]).read())
options = [n for n in ast.walk(root) if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == 'options']
assert len(options) == 1
values = {k.arg: eval(compile(ast.Expression(k.value), '<options>', 'eval'), {'json': json}) for k in options[0].keywords}
print(json.dumps(values))
"#]).arg(source).output().unwrap();
                assert!(
                    output.status.success(),
                    "{}",
                    String::from_utf8_lossy(&output.stderr)
                );
                let actual: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
                assert_eq!(
                    actual,
                    serde_json::json!({
                        "memory": expected_bytes,
                        "num_cpus": 2,
                        "resources": {name: 1.0}
                    }),
                    "memory alias {memory_key}"
                );
            }
        }
    }

    #[test]
    fn explicit_zero_memory_is_emitted_but_absent_memory_is_not() {
        for (memory, expected) in [(Some(0), true), (None, false)] {
            let mut job = shell_job("a", "true", vec![], vec![]);
            if let Some(memory) = memory {
                job.resources
                    .insert("memory".into(), ResourceValue::Int(memory));
            }
            let graph = JobGraph::build(vec![job]).unwrap();
            let staging = tempfile::tempdir().unwrap();
            let script = generate_driver(&graph, &ctx(), staging.path(), &no_skip()).unwrap();
            assert_eq!(script.contains(".options(memory=0)"), expected);
        }
    }

    #[test]
    fn custom_resource_emission_is_byte_deterministic() {
        let mut job = shell_job("a", "true", vec![], vec![]);
        job.resources = BTreeMap::from([
            ("cpu".into(), ResourceValue::Int(2)),
            ("memory".into(), ResourceValue::Int(4096)),
            ("zeta".into(), ResourceValue::Int(3)),
            ("alpha".into(), ResourceValue::Int(1)),
            ("metal".into(), ResourceValue::Float(0.5.into())),
        ]);
        let graph = JobGraph::build(vec![job]).unwrap();
        let staging = tempfile::tempdir().unwrap();
        let expected = "ref_0 = run_shell.options(num_cpus=2, memory=4096, resources=json.loads(\"{\\\"alpha\\\":1.0,\\\"metal\\\":0.5,\\\"zeta\\\":3.0}\")).remote(\"a\", json.loads(\"[\\\"/bin/bash\\\",\\\"-c\\\",\\\"true\\\"]\"), \"/tmp/project\", json.loads(\"{}\"), json.loads(\"[]\"), \"always\", None, None, None)";

        for _ in 0..32 {
            let script = generate_driver(&graph, &ctx(), staging.path(), &no_skip()).unwrap();
            let emitted = script
                .lines()
                .find(|line| line.starts_with("ref_0 ="))
                .unwrap();
            assert_eq!(emitted, expected);
        }
    }

    #[test]
    fn task_failure_reaches_driver_logs_and_results() {
        let graph = JobGraph::build(vec![shell_job("a", "must not run", vec![], vec![])]).unwrap();
        let staging = tempfile::tempdir().unwrap();
        let source = generate_driver(&graph, &ctx(), staging.path(), &no_skip()).unwrap();
        let path = staging.path().join("driver.py");
        std::fs::write(&path, source).unwrap();
        // Exercise failure reporting only; this stub does not model scheduling.
        std::fs::write(
            staging.path().join("ray.py"),
            r#"
def init(): pass
class Task:
    def remote(self, *args): return object()
def remote(function): return Task()
def get(ref): raise RuntimeError('synthetic task failure')
"#,
        )
        .unwrap();
        let output = std::process::Command::new("python3")
            .arg(path)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(String::from_utf8_lossy(&output.stderr).contains("synthetic task failure"));
        let results: serde_json::Value =
            serde_json::from_slice(&std::fs::read(staging.path().join("results.json")).unwrap())
                .unwrap();
        assert_eq!(results["a"]["status"], "failed");
        assert_eq!(results["a"]["error"], "synthetic task failure");
    }

    /// Synchronous stand-in for Ray: each `.remote()` runs its task at once,
    /// so recipes really execute. `OX_STUB_KILL_AFTER=n` SIGKILLs the driver
    /// before the (n+1)-th task, as `ray job stop` or an OOM kill would.
    const SYNC_RAY_STUB: &str = r#"
import os, signal
_runs = 0
# A Ray worker turns SIGTERM into SystemExit, which `except Exception` does
# not catch: the stand-in does the same, or a stopped task would look clean.
def _term(*_):
    raise SystemExit(1)
signal.signal(signal.SIGTERM, _term)
class _Context:
    def get_node_id(self): return 'stub-node'
def get_runtime_context(): return _Context()
def init(): pass
class _Stored:
    def hex(self): return '00'
def put(value): return _Stored()
class _Ref:
    def __init__(self, value=None, error=None): self.value, self.error = value, error
class _Task:
    def __init__(self, fn): self.fn, self.opts = fn, {}
    def options(self, **kw):
        self.opts = kw
        return self
    def remote(self, *args):
        global _runs
        # Ray's own retries: max_retries more executions after the first.
        attempts = 1 + (self.opts.get('max_retries', 0)
                        if self.opts.get('retry_exceptions') else 0)
        for attempt in range(attempts):
            limit = os.environ.get('OX_STUB_KILL_AFTER')
            if limit is not None and _runs >= int(limit):
                os.kill(os.getpid(), signal.SIGKILL)
            _runs += 1
            try:
                return _Ref(value=self.fn(*args))
            except Exception as e:
                error = e
        return _Ref(error=error)
def remote(fn): return _Task(fn)
def get(ref):
    if ref.error is not None:
        raise ref.error
    return ref.value
"#;

    /// A command past its limit is stopped where Ray runs it, the task fails
    /// naming the limit, its record says so, and nothing of it survives (#86).
    #[test]
    fn a_task_past_its_timeout_is_stopped_and_its_record_says_so() {
        stop_past_its_timeout("sh -c 'echo $$ > alive && sleep 60'");
    }

    /// The shell dies at SIGTERM. A program it started may be deaf to it, and
    /// goes at the end of the grace period.
    #[test]
    fn a_program_deaf_to_the_signal_does_not_outlive_its_shell() {
        stop_past_its_timeout(
            "sh -c 'trap \"\" TERM; echo $$ > alive; sleep 60; sleep 60'; echo ended",
        );
    }

    /// Run a command that writes its pid in `alive` and outlasts its limit.
    fn stop_past_its_timeout(command: &str) {
        let dir = tempfile::tempdir().unwrap();
        let witness = dir.path().join("alive");
        let mut job = shell_job("slow", command, vec![], vec![]);
        job.timeout = Some(std::time::Duration::from_millis(400));
        let graph = JobGraph::build(vec![job]).unwrap();
        let ctx = ExecContext {
            project_dir: dir.path().into(),
            ..ctx()
        };
        let source = generate_driver(&graph, &ctx, dir.path(), &no_skip()).unwrap();
        std::fs::write(dir.path().join("driver.py"), source).unwrap();
        std::fs::write(dir.path().join("ray.py"), SYNC_RAY_STUB).unwrap();
        let started = std::time::Instant::now();
        let output = std::process::Command::new("python3")
            .arg(dir.path().join("driver.py"))
            .current_dir(dir.path())
            // The grace period between TERM and KILL, as the local executor's.
            .env("OX_SHUTDOWN_GRACE_SECS", "1")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(started.elapsed() < std::time::Duration::from_secs(30));
        let records = crate::task_record::read_all(&dir.path().join(crate::task_record::TASKS_DIR));
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(records[0].status, crate::task_record::TaskStatus::Failed);
        let said = records[0].error.clone().unwrap_or_default();
        assert!(said.contains("timeout of 0.4"), "{said}");
        // The whole group went, not the shell alone.
        let pid = std::fs::read_to_string(&witness)
            .unwrap()
            .trim()
            .to_string();
        let alive = std::process::Command::new("ps")
            .args(["-p", &pid])
            .output()
            .unwrap();
        if String::from_utf8_lossy(&alive.stdout).contains(&pid) {
            let _ = std::process::Command::new("kill")
                .args(["-9", &pid])
                .status();
            panic!("the command outlived its task: {pid}");
        }
    }

    /// `retries = N` gives N executions, the number the local scheduler
    /// gives, and a task that fails once ends as a success (#86).
    #[test]
    fn a_task_that_fails_once_succeeds_on_its_retry() {
        let dir = tempfile::tempdir().unwrap();
        let mut job = shell_job(
            "flaky",
            "if [ -e attempted ]; then echo second > done.txt; else touch attempted; exit 1; fi",
            vec![],
            vec![ResolvedOutput {
                reference: OutputRef::File("done.txt".into()),
                name: None,
                lifecycle: OutputLifecycle::Permanent,
                materialize: MaterializePolicy::default(),
                format: None,
            }],
        );
        job.error_strategy = ErrorStrategy::Retry {
            count: 2,
            backoff: Backoff::Constant,
        };
        let graph = JobGraph::build(vec![job]).unwrap();
        let ctx = ExecContext {
            project_dir: dir.path().into(),
            ..ctx()
        };
        let source = generate_driver(&graph, &ctx, dir.path(), &no_skip()).unwrap();
        assert_eq!(run_with_stub(dir.path(), source, None), 0);
        assert_eq!(
            std::fs::read_to_string(dir.path().join("done.txt")).unwrap(),
            "second\n"
        );
        let records = crate::task_record::read_all(&dir.path().join(crate::task_record::TASKS_DIR));
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(records[0].status, crate::task_record::TaskStatus::Completed);
    }

    /// A task Ray stops takes its command with it: SIGTERM reaches a worker as
    /// `SystemExit`, which `except Exception` would let through (#86).
    #[test]
    fn a_task_ray_stops_takes_its_command_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let witness = dir.path().join("alive");
        let job = shell_job(
            "slow",
            &format!("sh -c 'echo $$ > {} && sleep 60'", witness.display()),
            vec![],
            vec![],
        );
        let graph = JobGraph::build(vec![job]).unwrap();
        let ctx = ExecContext {
            project_dir: dir.path().into(),
            ..ctx()
        };
        let source = generate_driver(&graph, &ctx, dir.path(), &no_skip()).unwrap();
        std::fs::write(dir.path().join("driver.py"), source).unwrap();
        std::fs::write(dir.path().join("ray.py"), SYNC_RAY_STUB).unwrap();
        let mut driver = std::process::Command::new("python3")
            .arg(dir.path().join("driver.py"))
            .current_dir(dir.path())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let started = std::time::Instant::now();
        let pid = loop {
            if let Ok(text) = std::fs::read_to_string(&witness)
                && !text.trim().is_empty()
            {
                break text.trim().to_string();
            }
            assert!(started.elapsed() < std::time::Duration::from_secs(20));
            std::thread::sleep(std::time::Duration::from_millis(50));
        };
        assert!(
            std::process::Command::new("kill")
                .args(["-TERM", &driver.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
        driver.wait().unwrap();
        // The command of the task is gone with it.
        for _ in 0..40 {
            let alive = std::process::Command::new("ps")
                .args(["-p", &pid])
                .output()
                .unwrap();
            if !String::from_utf8_lossy(&alive.stdout).contains(&pid) {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        panic!("a stopped task left its command running: {pid}");
    }

    /// A recipe that holds `mib` MiB resident and burns `cpu_s` seconds of CPU.
    fn allocate_and_burn(mib: u64, cpu_s: f64) -> String {
        format!(
            "python3 -c \"import time; b = b'x' * ({mib} << 20); t = time.process_time(); \
             [0 for _ in iter(lambda: time.process_time() - t < {cpu_s}, False)]\""
        )
    }

    fn run_with_stub(staging: &std::path::Path, script: String, kill_after: Option<u32>) -> i32 {
        let path = staging.join("driver.py");
        std::fs::write(&path, script).unwrap();
        std::fs::write(staging.join("ray.py"), SYNC_RAY_STUB).unwrap();
        let mut command = std::process::Command::new("python3");
        command.arg(path);
        if let Some(n) = kill_after {
            command.env("OX_STUB_KILL_AFTER", n.to_string());
        }
        let output = command.output().unwrap();
        output.status.code().unwrap_or(-1)
    }

    /// The staging directory a real run uses: under the project, not the
    /// project itself, so the wrapper of a `call` rule does not sit beside
    /// the module it imports (#119).
    fn staging_under(project: &std::path::Path) -> PathBuf {
        let staging = project.join(".oxymake/runs/test-run");
        std::fs::create_dir_all(&staging).unwrap();
        staging
    }

    fn file_output(path: &str) -> ResolvedOutput {
        ResolvedOutput {
            reference: OutputRef::File(path.into()),
            name: None,
            lifecycle: OutputLifecycle::Permanent,
            materialize: MaterializePolicy::Always,
            format: None,
        }
    }

    /// Run one job's driver with the `ray` stand-in, staging kept apart from
    /// the project, and return the exit code.
    fn run_one(project: &std::path::Path, job: ConcreteJob) -> i32 {
        let staging = staging_under(project);
        let graph = JobGraph::build(vec![job]).unwrap();
        let ctx = ExecContext {
            project_dir: project.into(),
            ..ctx()
        };
        let script = generate_driver(&graph, &ctx, &staging, &no_skip()).unwrap();
        run_with_stub(&staging, script, None)
    }

    /// Regression (#118): a declared output in a directory that does not
    /// exist failed the job, where the local executor creates it in
    /// `prepare_workspace`. A `shell` and a `call` rule, two directories deep.
    #[test]
    fn ray_creates_the_directory_of_every_declared_output() {
        for call in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(
                dir.path().join("recipe.py"),
                "def produce():\n    return {'answer': 42}\n",
            )
            .unwrap();
            let job = if call {
                let mut job = call_job_with(
                    "deep",
                    "recipe:produce",
                    vec![],
                    vec![("out/two/deep.json", MaterializePolicy::Always)],
                );
                // This case is about the directory, not about the path the
                // wrapper builds for itself (#119): name the project so the
                // import works whatever that path is.
                job.env
                    .insert("PYTHONPATH".to_string(), dir.path().display().to_string());
                job
            } else {
                shell_job(
                    "deep",
                    "echo 1 > out/two/deep.json",
                    vec![],
                    vec![file_output("out/two/deep.json")],
                )
            };
            assert_eq!(run_one(dir.path(), job), 0, "call={call}");
            assert!(
                dir.path().join("out/two/deep.json").is_file(),
                "call={call}"
            );
        }
    }

    /// Each attempt creates the directory again: the first one removes it.
    #[test]
    fn every_attempt_creates_the_directory_again() {
        let dir = tempfile::tempdir().unwrap();
        let mut job = shell_job(
            "flaky-dir",
            "if [ -e attempted ]; then echo second > out/deep.txt; \
             else touch attempted; rmdir out; exit 1; fi",
            vec![],
            vec![file_output("out/deep.txt")],
        );
        job.error_strategy = ErrorStrategy::Retry {
            count: 2,
            backoff: Backoff::Constant,
        };
        assert_eq!(run_one(dir.path(), job), 0);
        assert_eq!(
            std::fs::read_to_string(dir.path().join("out/deep.txt")).unwrap(),
            "second\n"
        );
    }

    /// A directory that cannot be created fails the job, is recorded like any
    /// other failure, and the message names the directory.
    #[test]
    fn a_directory_that_cannot_be_created_fails_the_job_and_names_it() {
        let dir = tempfile::tempdir().unwrap();
        // A regular file where the directory must go.
        std::fs::write(dir.path().join("out"), "not a directory").unwrap();
        let staging = staging_under(dir.path());
        let job = shell_job(
            "blocked",
            "echo 1 > out/deep.txt",
            vec![],
            vec![file_output("out/deep.txt")],
        );
        let graph = JobGraph::build(vec![job]).unwrap();
        let ctx = ExecContext {
            project_dir: dir.path().into(),
            ..ctx()
        };
        let script = generate_driver(&graph, &ctx, &staging, &no_skip()).unwrap();
        assert_eq!(run_with_stub(&staging, script, None), 1);

        let tasks = staging.join(crate::task_record::TASKS_DIR);
        let record = crate::task_record::read(&tasks, "blocked").expect("a recorded failure");
        assert_eq!(record.status, crate::task_record::TaskStatus::Failed);
        let error = record.error.as_deref().unwrap_or_default();
        assert!(error.contains("OutputDirectoryFailed"), "{record:?}");
        assert!(
            error.contains(&dir.path().join("out").display().to_string()),
            "{record:?}"
        );
    }

    /// Regression (#119): on Ray the wrapper is written under
    /// `.oxymake/runs/`, so a module beside the Oxymakefile was not on
    /// `sys.path`. It must be found with no `PYTHONPATH`, and the project
    /// must win over a module of the same name that `PYTHONPATH` names.
    #[test]
    fn a_call_rule_imports_the_module_beside_the_workflow() {
        for decoy in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(
                dir.path().join("m.py"),
                "def produce():\n    return {'answer': 42}\n",
            )
            .unwrap();
            let mut job = call_job_with(
                "one",
                "m:produce",
                vec![],
                vec![("out.json", MaterializePolicy::Always)],
            );
            if decoy {
                let other = dir.path().join("elsewhere");
                std::fs::create_dir_all(&other).unwrap();
                std::fs::write(
                    other.join("m.py"),
                    "def produce():\n    return {'answer': 7}\n",
                )
                .unwrap();
                job.env
                    .insert("PYTHONPATH".to_string(), other.display().to_string());
            }
            assert_eq!(run_one(dir.path(), job), 0, "decoy={decoy}");
            let value: serde_json::Value = serde_json::from_str(
                &std::fs::read_to_string(dir.path().join("out.json")).unwrap(),
            )
            .unwrap();
            assert_eq!(value["answer"], 42, "decoy={decoy}");
        }
    }

    /// Every declared file of a `call` rule is written, checked and finalized,
    /// for each of the four `materialize` values. Up to 0.11.0 only `always`
    /// was, and the other three left the job green without its output (#105).
    #[test]
    fn ray_call_finalizes_every_declared_file() {
        for materialize in [
            MaterializePolicy::Always,
            MaterializePolicy::Auto,
            MaterializePolicy::Never,
            MaterializePolicy::Final,
        ] {
            for fail in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let body = if fail {
                    "def produce():\n    open('out.json', 'w').write('partial')\n    open('out.json.oxytmp', 'w').write('scratch')\n    raise RuntimeError('failed call')\n"
                } else {
                    "def produce():\n    return {'answer': 42}\n"
                };
                std::fs::write(dir.path().join("recipe.py"), body).unwrap();
                let output = ResolvedOutput {
                    reference: OutputRef::File("out.json".into()),
                    name: None,
                    lifecycle: OutputLifecycle::Permanent,
                    materialize,
                    format: None,
                };
                let mut job = shell_job("produce", "", vec![], vec![output]);
                job.execution = ExecutionBlock::Call {
                    function: "recipe:produce".into(),
                    lang: "python".into(),
                };
                let graph = JobGraph::build(vec![job]).unwrap();
                let ctx = ExecContext {
                    project_dir: dir.path().into(),
                    ..ctx()
                };
                let source = generate_driver(&graph, &ctx, dir.path(), &no_skip()).unwrap();
                assert_eq!(
                    run_with_stub(dir.path(), source, None),
                    if fail { 1 } else { 0 },
                    "{materialize}"
                );
                // A failed attempt leaves neither the partial output nor the
                // scratch path behind, as it does for a shell rule.
                assert_eq!(dir.path().join("out.json").exists(), !fail, "{materialize}");
                assert!(
                    !dir.path().join("out.json.oxytmp").exists(),
                    "{materialize}"
                );
                if !fail {
                    let value: serde_json::Value = serde_json::from_str(
                        &std::fs::read_to_string(dir.path().join("out.json")).unwrap(),
                    )
                    .unwrap();
                    assert_eq!(value["answer"], 42, "{materialize}");
                }
            }
        }
    }

    /// The two rules of #105: `one` writes the value, `two` reads it from the
    /// file and writes its own. Both files exist and the value arrives, with
    /// the policy on either rule, for each of the four values.
    #[test]
    fn ray_call_passes_a_value_through_the_file_for_every_policy() {
        for materialize in [
            MaterializePolicy::Always,
            MaterializePolicy::Auto,
            MaterializePolicy::Never,
            MaterializePolicy::Final,
        ] {
            for on_last in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                std::fs::write(
                    dir.path().join("m.py"),
                    r#"def one():
    return {'answer': 42}


def two(mid):
    return {'doubled': mid['answer'] * 2}
"#,
                )
                .unwrap();
                let graph = JobGraph::build(vec![
                    call_job_with(
                        "one",
                        "m:one",
                        vec![],
                        vec![(
                            "mid.json",
                            if on_last {
                                MaterializePolicy::Always
                            } else {
                                materialize
                            },
                        )],
                    ),
                    call_job_with(
                        "two",
                        "m:two",
                        vec!["mid.json"],
                        vec![(
                            "final.json",
                            if on_last {
                                materialize
                            } else {
                                MaterializePolicy::Always
                            },
                        )],
                    ),
                ])
                .unwrap();
                let ctx = ExecContext {
                    project_dir: dir.path().into(),
                    ..ctx()
                };
                let source = generate_driver(&graph, &ctx, dir.path(), &no_skip()).unwrap();
                assert_eq!(run_with_stub(dir.path(), source, None), 0, "{materialize}");
                let read = |name: &str| -> serde_json::Value {
                    serde_json::from_str(
                        &std::fs::read_to_string(dir.path().join(name)).unwrap_or_else(|e| {
                            panic!("{materialize} on_last={on_last}: {name}: {e}")
                        }),
                    )
                    .unwrap()
                };
                assert_eq!(read("mid.json")["answer"], 42, "{materialize}");
                assert_eq!(read("final.json")["doubled"], 84, "{materialize}");
            }
        }
    }

    /// A wrapper that does not write its declared file fails the job, with
    /// `never` as with `always`: a job is not recorded as completed without
    /// the output it declared (#105).
    #[test]
    fn ray_call_fails_when_the_wrapper_writes_no_file() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("m.py"),
            r#"def one():
    return {}
"#,
        )
        .unwrap();
        let graph = JobGraph::build(vec![call_job_with(
            "one",
            "m:one",
            vec![],
            vec![("mid.json", MaterializePolicy::Never)],
        )])
        .unwrap();
        let ctx = ExecContext {
            project_dir: dir.path().into(),
            ..ctx()
        };
        let source = generate_driver(&graph, &ctx, dir.path(), &no_skip()).unwrap();
        // The driver wrote the wrapper beside itself; replace it with one that
        // produces nothing, which is what a user function silently could.
        std::fs::write(dir.path().join("one.call_wrapper.py"), "pass\n").unwrap();
        assert_eq!(run_with_stub(dir.path(), source, None), 1);
        assert!(!dir.path().join("mid.json").exists());
        let records = crate::task_record::read_all(&dir.path().join(crate::task_record::TASKS_DIR));
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(records[0].status, crate::task_record::TaskStatus::Failed);
        let said = records[0].error.clone().unwrap_or_default();
        assert!(said.contains("OutputMissing"), "{said}");
        assert!(said.contains("mid.json"), "{said}");
    }

    #[test]
    fn ray_output_finalization_rename_failures() {
        for phase in ["stage", "commit"] {
            let dir = tempfile::tempdir().unwrap();
            let outputs = ["a", "b"]
                .map(|name| ResolvedOutput {
                    reference: OutputRef::File(name.into()),
                    name: None,
                    lifecycle: OutputLifecycle::Permanent,
                    materialize: MaterializePolicy::Always,
                    format: None,
                })
                .to_vec();
            let graph = JobGraph::build(vec![shell_job(
                "produce",
                "echo a > a; echo b > b",
                vec![],
                outputs,
            )])
            .unwrap();
            let ctx = ExecContext {
                project_dir: dir.path().into(),
                ..ctx()
            };
            let source = generate_driver(&graph, &ctx, dir.path(), &no_skip()).unwrap();
            let hook = format!(
                r#"
_real_replace = os.replace
def _fail_replace(source, target):
    if (source.endswith('/b') and target.endswith('/b.oxytmp') and '{phase}' == 'stage') or (source.endswith('/b.oxytmp') and target.endswith('/b') and '{phase}' == 'commit'):
        raise OSError('injected rename failure')
    return _real_replace(source, target)
os.replace = _fail_replace
"#
            );
            let source = source.replace(
                "# --- DAG task submissions ---",
                &format!("{hook}\n# --- DAG task submissions ---"),
            );
            assert_eq!(run_with_stub(dir.path(), source, None), 1);
            let record = crate::task_record::read(
                &dir.path().join(crate::task_record::TASKS_DIR),
                "produce",
            )
            .unwrap();
            assert_eq!(record.status, crate::task_record::TaskStatus::Failed);
            assert!(
                record
                    .error
                    .unwrap()
                    .contains(&format!("{phase} rename failed"))
            );
            for name in ["a", "b"] {
                // A stage failure rolls back previous renames like local;
                // a commit failure removes all outputs and scratch.
                assert_eq!(dir.path().join(name).exists(), phase == "stage");
                assert!(!dir.path().join(format!("{name}.oxytmp")).exists());
            }
        }
    }

    #[test]
    fn ray_cleans_outputs_before_execution() {
        for execution_mode in ["shell", "script", "run"] {
            for policy in [
                CleanOutputs::Always,
                CleanOutputs::OnFailure,
                CleanOutputs::Never,
            ] {
                let dir = tempfile::tempdir().unwrap();
                std::fs::write(dir.path().join("out"), "existing").unwrap();
                std::fs::write(dir.path().join("out.oxytmp"), "stale scratch").unwrap();
                let predicate = if policy == CleanOutputs::Always {
                    "! -e"
                } else {
                    "-e"
                };
                let command = format!(
                    "test {predicate} out || exit 42; test ! -e out.oxytmp || exit 43; echo updated > out"
                );
                let mut job = shell_job(
                    "produce",
                    &command,
                    vec![],
                    vec![ResolvedOutput {
                        reference: OutputRef::File("out".into()),
                        name: None,
                        lifecycle: OutputLifecycle::Permanent,
                        materialize: MaterializePolicy::Always,
                        format: None,
                    }],
                );
                job.clean_outputs = policy;
                if execution_mode == "script" {
                    let path = dir.path().join("recipe.sh");
                    std::fs::write(&path, &command).unwrap();
                    job.execution = ExecutionBlock::Script {
                        path,
                        lang: Some("bash".into()),
                    };
                } else if execution_mode == "run" {
                    job.execution = ExecutionBlock::Run {
                        code: command,
                        lang: "bash".into(),
                    };
                }
                let graph = JobGraph::build(vec![job]).unwrap();
                let ctx = ExecContext {
                    project_dir: dir.path().into(),
                    ..ctx()
                };
                let source = generate_driver(&graph, &ctx, dir.path(), &no_skip()).unwrap();
                assert_eq!(
                    run_with_stub(dir.path(), source, None),
                    0,
                    "{execution_mode}, {policy}"
                );
                assert_eq!(
                    std::fs::read_to_string(dir.path().join("out")).unwrap(),
                    "updated\n"
                );
                assert!(!dir.path().join("out.oxytmp").exists());
            }
        }
    }

    #[test]
    fn ray_on_failure_cleans_only_outputs_changed_by_attempt() {
        for execution_mode in ["shell", "script", "run"] {
            for case in [
                "unchanged",
                "created",
                "rewritten",
                "retimed",
                "replaced",
                "missing",
            ] {
                let dir = tempfile::tempdir().unwrap();
                let out = dir.path().join("out");
                if case != "created" {
                    std::fs::write(&out, "existing").unwrap();
                }
                let before = std::fs::metadata(&out).ok().map(|m| m.modified().unwrap());
                let command = match case {
                    "unchanged" => "test ! -e out || exit 1",
                    "created" | "rewritten" => "echo changed-and-longer > out; exit 1",
                    "retimed" => {
                        r#"python3 -c 'import os; t=os.stat("out").st_mtime_ns; os.utime("out", ns=(t+1,t+1))'; exit 1"#
                    }
                    "replaced" => "cp -pf out replacement; mv -f replacement out; exit 1",
                    "missing" => "true",
                    _ => unreachable!(),
                };
                let mut outputs = vec![ResolvedOutput {
                    reference: OutputRef::File("out".into()),
                    name: None,
                    lifecycle: OutputLifecycle::Permanent,
                    materialize: MaterializePolicy::Always,
                    format: None,
                }];
                if case == "missing" {
                    outputs.push(ResolvedOutput {
                        reference: OutputRef::File("missing".into()),
                        ..outputs[0].clone()
                    });
                }
                let mut job = shell_job("produce", command, vec![], outputs);
                job.clean_outputs = CleanOutputs::OnFailure;
                if execution_mode == "script" {
                    let path = dir.path().join("recipe.sh");
                    std::fs::write(&path, command).unwrap();
                    job.execution = ExecutionBlock::Script {
                        path,
                        lang: Some("bash".into()),
                    };
                } else if execution_mode == "run" {
                    job.execution = ExecutionBlock::Run {
                        code: command.into(),
                        lang: "bash".into(),
                    };
                }
                let graph = JobGraph::build(vec![job]).unwrap();
                let ctx = ExecContext {
                    project_dir: dir.path().into(),
                    ..ctx()
                };
                let source = generate_driver(&graph, &ctx, dir.path(), &no_skip()).unwrap();
                assert_eq!(run_with_stub(dir.path(), source, None), 1);
                let kept = matches!(case, "unchanged" | "missing");
                assert_eq!(out.exists(), kept, "{execution_mode}, {case}");
                if kept {
                    assert_eq!(std::fs::read_to_string(&out).unwrap(), "existing");
                    assert_eq!(
                        std::fs::metadata(&out).unwrap().modified().unwrap(),
                        before.unwrap()
                    );
                    let record = crate::task_record::read_all(&dir.path().join("tasks"))
                        .pop()
                        .unwrap();
                    let message = record.error.unwrap();
                    assert!(
                        message.contains("kept, unchanged by this attempt:"),
                        "{message}"
                    );
                    assert!(message.contains(out.to_str().unwrap()), "{message}");
                }
            }
        }
    }

    #[test]
    fn ray_output_finalization_contract() {
        for execution_mode in ["shell", "script", "run"] {
            for policy in [
                CleanOutputs::Always,
                CleanOutputs::OnFailure,
                CleanOutputs::Never,
            ] {
                for case in ["failure", "missing", "success"] {
                    let dir = tempfile::tempdir().unwrap();
                    let output = PathBuf::from("résultat 'quoted'.txt");
                    let absolute = dir.path().join("absolute.txt");
                    let outputs = [output.clone(), absolute.clone()]
                        .map(|path| ResolvedOutput {
                            reference: OutputRef::File(path),
                            name: None,
                            lifecycle: OutputLifecycle::Permanent,
                            materialize: MaterializePolicy::Always,
                            format: None,
                        })
                        .to_vec();
                    let command = format!(
                        "echo attempt >> attempts; echo partial > \"{}\"; echo scratch > \"{}.oxytmp\"; {}",
                        output.display(),
                        output.display(),
                        match case {
                            "failure" => "exit 7".to_string(),
                            "missing" => "true".to_string(),
                            _ => format!("echo complete > '{}'", absolute.display()),
                        }
                    );
                    let mut job = shell_job("produce", &command, vec![], outputs);
                    job.clean_outputs = policy;
                    if execution_mode == "script" {
                        let path = dir.path().join("recipe.sh");
                        std::fs::write(&path, &command).unwrap();
                        job.execution = ExecutionBlock::Script {
                            path,
                            lang: Some("bash".into()),
                        };
                    } else if execution_mode == "run" {
                        job.execution = ExecutionBlock::Run {
                            code: command,
                            lang: "bash".into(),
                        };
                    }
                    let graph = JobGraph::build(vec![job]).unwrap();
                    let ctx = ExecContext {
                        project_dir: dir.path().into(),
                        ..ctx()
                    };
                    let source = generate_driver(&graph, &ctx, dir.path(), &no_skip()).unwrap();
                    let hook = r#"
_real_replace = os.replace
def _trace_replace(source, target):
    if source.endswith('.oxytmp') or target.endswith('.oxytmp'):
        with open(os.path.join(os.path.dirname(TASKS_DIR), 'renames'), 'a') as f:
            f.write(json.dumps([source, target]) + '\n')
    return _real_replace(source, target)
os.replace = _trace_replace
"#;
                    let source = source.replace(
                        "# --- DAG task submissions ---",
                        &format!("{hook}\n# --- DAG task submissions ---"),
                    );
                    for attempt in 1..=2 {
                        let code = run_with_stub(dir.path(), source.clone(), None);
                        assert_eq!(
                            code,
                            if case == "success" { 0 } else { 1 },
                            "{case}, {policy}, execution={execution_mode}"
                        );
                        let record = crate::task_record::read(
                            &dir.path().join(crate::task_record::TASKS_DIR),
                            "produce",
                        )
                        .unwrap();
                        assert_eq!(
                            record.status,
                            if case == "success" {
                                crate::task_record::TaskStatus::Completed
                            } else {
                                crate::task_record::TaskStatus::Failed
                            }
                        );
                        if case == "missing" {
                            assert!(record.error.unwrap().contains("OutputMissing"));
                        }
                        assert_eq!(
                            dir.path().join(&output).exists(),
                            case == "success" || policy == CleanOutputs::Never
                        );
                        assert_eq!(absolute.exists(), case == "success");
                        if case == "success" && policy != CleanOutputs::Never {
                            let lines =
                                std::fs::read_to_string(dir.path().join("renames")).unwrap();
                            let pairs: Vec<(PathBuf, PathBuf)> = lines
                                .lines()
                                .map(|line| serde_json::from_str(line).unwrap())
                                .collect();
                            let first = dir.path().join(&output);
                            let paths = [&first, &absolute];
                            let expected: Vec<_> =
                                paths
                                    .iter()
                                    .map(|p| ((*p).clone(), ox_core::atomic_output::temp_path(p)))
                                    .chain(paths.iter().map(|p| {
                                        (ox_core::atomic_output::temp_path(p), (*p).clone())
                                    }))
                                    .collect();
                            assert_eq!(&pairs[(attempt - 1) * 4..attempt * 4], expected.as_slice());
                        }
                        // Scratch belongs to the engine even for script-owned files.
                        assert!(
                            !dir.path()
                                .join(format!("{}.oxytmp", output.display()))
                                .exists()
                        );
                        assert!(!dir.path().join("absolute.txt.oxytmp").exists());
                        assert_eq!(
                            std::fs::read_to_string(dir.path().join("attempts"))
                                .unwrap()
                                .lines()
                                .count(),
                            attempt
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn every_task_records_its_usage_and_node_when_it_ends() {
        // Job IDs with `/` and `%` exercise the shared file-name rule.
        let jobs = vec![
            shell_job("small", &allocate_and_burn(20, 0.05), vec![], vec![]),
            shell_job("big/x%y", &allocate_and_burn(200, 0.5), vec![], vec![]),
            shell_job("bad", "echo boom >&2; exit 3", vec![], vec![]),
        ];
        let graph = JobGraph::build(jobs).unwrap();
        let staging = tempfile::tempdir().unwrap();
        let ctx = ExecContext {
            project_dir: staging.path().into(),
            ..ctx()
        };
        let script = generate_driver(&graph, &ctx, staging.path(), &no_skip()).unwrap();
        assert_eq!(run_with_stub(staging.path(), script, None), 1);

        let tasks = staging.path().join(crate::task_record::TASKS_DIR);
        let small = crate::task_record::read(&tasks, "small").expect("small record");
        let big = crate::task_record::read(&tasks, "big/x%y").expect("big record");
        let bad = crate::task_record::read(&tasks, "bad").expect("failed task record");
        const MIB: u64 = 1 << 20;

        for record in [&small, &big] {
            assert_eq!(record.status, crate::task_record::TaskStatus::Completed);
            assert_eq!(record.exit_code, Some(0));
            assert_eq!(record.node_id.as_deref(), Some("stub-node"));
            assert!(!record.hostname.as_deref().unwrap_or("").is_empty());
            assert!(record.started_at <= record.ended_at);
        }
        let (small_rss, big_rss) = (small.peak_rss_bytes.unwrap(), big.peak_rss_bytes.unwrap());
        assert!((20 * MIB..100 * MIB).contains(&small_rss), "{small:?}");
        assert!(big_rss >= 200 * MIB, "{big:?}");
        let (small_cpu, big_cpu) = (small.cpu_time_ms.unwrap(), big.cpu_time_ms.unwrap());
        assert!(
            small_cpu >= 50 && big_cpu >= 500 && big_cpu > small_cpu,
            "{small:?} {big:?}"
        );
        assert!(big.wall_time_ms >= 500, "{big:?}");

        assert_eq!(bad.status, crate::task_record::TaskStatus::Failed);
        assert_eq!(bad.exit_code, Some(3));
        assert!(bad.error.as_deref().unwrap().contains("boom"), "{bad:?}");

        // Records are renamed into place: no temporary survives.
        let names: Vec<String> = std::fs::read_dir(&tasks)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names.len(), 3, "{names:?}");
        // The end-of-run summary is still written for compatibility.
        assert!(staging.path().join("results.json").is_file());
    }

    #[test]
    fn a_killed_driver_leaves_the_records_of_finished_tasks() {
        let jobs = vec![
            shell_job("first", "true", vec![], vec![]),
            shell_job("second", "true", vec![], vec![]),
        ];
        let graph = JobGraph::build(jobs).unwrap();
        let staging = tempfile::tempdir().unwrap();
        let ctx = ExecContext {
            project_dir: staging.path().into(),
            ..ctx()
        };
        let script = generate_driver(&graph, &ctx, staging.path(), &no_skip()).unwrap();
        assert_eq!(run_with_stub(staging.path(), script, Some(1)), -1);

        let records =
            crate::task_record::read_all(&staging.path().join(crate::task_record::TASKS_DIR));
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(records[0].status, crate::task_record::TaskStatus::Completed);
        assert!(!staging.path().join("results.json").exists());
    }

    #[test]
    fn ray_python_reaches_call_wrappers_inside_dag_driver() {
        let mut job = shell_job("call", "", vec![], vec![]);
        job.execution = ExecutionBlock::Call {
            function: "pipeline:compute".into(),
            lang: "python".into(),
        };
        let graph = JobGraph::build(vec![job]).unwrap();
        let staging = tempfile::Builder::new()
            .prefix("ray project's ")
            .tempdir()
            .unwrap();
        for python in ["python3", "/opt/ray env's/bin/python;false"] {
            let source =
                generate_driver_with_python(&graph, &ctx(), staging.path(), &no_skip(), python)
                    .unwrap();
            let command = call_mode::wrapper_command_with_python(
                &staging.path().join("call.call_wrapper.py"),
                python,
            );
            // The wrapper is run like any other command: the rule's own shell
            // receives it, inside the task's argv (#86).
            let argv = serde_json::to_string(&[
                ox_core::model::DEFAULT_SHELL.to_string(),
                "-c".to_string(),
                command,
            ])
            .unwrap();
            assert!(source.contains(&python_string_escape(&argv)), "{source}");
        }
    }

    #[test]
    fn test_empty_dag() {
        let graph = JobGraph::build(vec![]).unwrap();
        let script =
            generate_driver(&graph, &ctx(), &PathBuf::from("/tmp/staging"), &no_skip()).unwrap();
        assert!(script.contains("empty DAG"));
    }

    #[test]
    fn test_single_job() {
        let jobs = vec![shell_job(
            "job-a",
            "echo hello",
            vec![],
            vec![ResolvedOutput {
                reference: OutputRef::File(PathBuf::from("out.txt")),
                name: None,
                lifecycle: OutputLifecycle::Permanent,
                materialize: MaterializePolicy::Always,
                format: None,
            }],
        )];
        let graph = JobGraph::build(jobs).unwrap();
        let staging = tempfile::tempdir().unwrap();
        let script = generate_driver(&graph, &ctx(), staging.path(), &no_skip()).unwrap();

        assert!(script.contains("ray.init()"));
        assert!(script.contains("@ray.remote"));
        assert!(script.contains("run_shell"));
        assert!(script.contains("echo hello"));
        assert!(script.contains("ray.get("));
    }

    #[test]
    fn test_diamond_dag() {
        // A -> B, A -> C, B -> D, C -> D
        let out_a = PathBuf::from("a.txt");
        let out_b = PathBuf::from("b.txt");
        let out_c = PathBuf::from("c.txt");
        let out_d = PathBuf::from("d.txt");

        let jobs = vec![
            shell_job(
                "A",
                "echo A",
                vec![],
                vec![ResolvedOutput {
                    reference: OutputRef::File(out_a.clone()),
                    name: None,
                    lifecycle: OutputLifecycle::Permanent,
                    materialize: MaterializePolicy::Always,
                    format: None,
                }],
            ),
            shell_job(
                "B",
                "echo B",
                vec![ResolvedInput {
                    reference: OutputRef::File(out_a.clone()),
                    name: None,
                    format: None,
                }],
                vec![ResolvedOutput {
                    reference: OutputRef::File(out_b.clone()),
                    name: None,
                    lifecycle: OutputLifecycle::Permanent,
                    materialize: MaterializePolicy::Always,
                    format: None,
                }],
            ),
            shell_job(
                "C",
                "echo C",
                vec![ResolvedInput {
                    reference: OutputRef::File(out_a.clone()),
                    name: None,
                    format: None,
                }],
                vec![ResolvedOutput {
                    reference: OutputRef::File(out_c.clone()),
                    name: None,
                    lifecycle: OutputLifecycle::Permanent,
                    materialize: MaterializePolicy::Always,
                    format: None,
                }],
            ),
            shell_job(
                "D",
                "echo D",
                vec![
                    ResolvedInput {
                        reference: OutputRef::File(out_b),
                        name: None,
                        format: None,
                    },
                    ResolvedInput {
                        reference: OutputRef::File(out_c),
                        name: None,
                        format: None,
                    },
                ],
                vec![ResolvedOutput {
                    reference: OutputRef::File(out_d),
                    name: None,
                    lifecycle: OutputLifecycle::Permanent,
                    materialize: MaterializePolicy::Always,
                    format: None,
                }],
            ),
        ];

        let graph = JobGraph::build(jobs).unwrap();
        let staging = tempfile::tempdir().unwrap();
        let script = generate_driver(&graph, &ctx(), staging.path(), &no_skip()).unwrap();

        // Should have 4 task submissions.
        let ref_count = script.matches("ref_").count();
        assert!(ref_count >= 4, "expected at least 4 refs, got {ref_count}");

        // D should depend on B and C (passed as ObjectRef args).
        // The leaf task (D) should be in the final ray.get() call.
        assert!(script.contains("ray.get("));
    }

    #[test]
    fn test_skip_cached_jobs() {
        // A -> B -> C: if A and B are cached, only C should appear in the driver.
        let out_a = PathBuf::from("a.txt");
        let out_b = PathBuf::from("b.txt");
        let out_c = PathBuf::from("c.txt");

        let jobs = vec![
            shell_job(
                "A",
                "echo A",
                vec![],
                vec![ResolvedOutput {
                    reference: OutputRef::File(out_a.clone()),
                    name: None,
                    lifecycle: OutputLifecycle::Permanent,
                    materialize: MaterializePolicy::Always,
                    format: None,
                }],
            ),
            shell_job(
                "B",
                "echo B",
                vec![ResolvedInput {
                    reference: OutputRef::File(out_a),
                    name: None,
                    format: None,
                }],
                vec![ResolvedOutput {
                    reference: OutputRef::File(out_b.clone()),
                    name: None,
                    lifecycle: OutputLifecycle::Permanent,
                    materialize: MaterializePolicy::Always,
                    format: None,
                }],
            ),
            shell_job(
                "C",
                "echo C",
                vec![ResolvedInput {
                    reference: OutputRef::File(out_b),
                    name: None,
                    format: None,
                }],
                vec![ResolvedOutput {
                    reference: OutputRef::File(out_c),
                    name: None,
                    lifecycle: OutputLifecycle::Permanent,
                    materialize: MaterializePolicy::Always,
                    format: None,
                }],
            ),
        ];

        let graph = JobGraph::build(jobs).unwrap();
        let staging = tempfile::tempdir().unwrap();

        let mut skip = HashSet::new();
        skip.insert(JobId::from("A"));
        skip.insert(JobId::from("B"));

        let script = generate_driver(&graph, &ctx(), staging.path(), &skip).unwrap();

        // Only C should be submitted — A and B are cached.
        assert!(script.contains("echo C"), "C should be in the driver");
        assert!(!script.contains("echo A"), "A should be skipped (cached)");
        assert!(!script.contains("echo B"), "B should be skipped (cached)");
        // Should report 1 task, not 3.
        assert!(script.contains("submitting DAG with 1 tasks"));
    }

    #[test]
    fn test_all_cached_returns_empty_driver() {
        let jobs = vec![shell_job(
            "only-job",
            "echo hello",
            vec![],
            vec![ResolvedOutput {
                reference: OutputRef::File(PathBuf::from("out.txt")),
                name: None,
                lifecycle: OutputLifecycle::Permanent,
                materialize: MaterializePolicy::Always,
                format: None,
            }],
        )];
        let graph = JobGraph::build(jobs).unwrap();
        let staging = tempfile::tempdir().unwrap();

        let mut skip = HashSet::new();
        skip.insert(JobId::from("only-job"));

        let script = generate_driver(&graph, &ctx(), staging.path(), &skip).unwrap();
        assert!(script.contains("empty DAG"), "all cached = empty driver");
    }

    #[test]
    fn test_python_string_escape() {
        assert_eq!(python_string_escape("hello"), "hello");
        assert_eq!(python_string_escape("it's \"fine\""), "it's \\\"fine\\\"");
        assert_eq!(python_string_escape("a\nb"), "a\\nb");
    }
}
