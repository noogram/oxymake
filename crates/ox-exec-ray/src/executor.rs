//! Ray executor — submits jobs to Ray clusters via the Ray Jobs API and polls
//! completion via HTTP.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

use ox_core::model::{ConcreteJob, ExecutionBlock, JobId};
use ox_core::traits::executor::*;

use crate::autoscaler::{AutoscalerAdvisor, aggregate_cluster_resources};
use crate::call_mode;
use crate::error::RayError;
use crate::object_store;
use crate::ray_client::{JobSubmitRequest, RayClient, RayJobStatus};
use crate::resource_mapper;
use crate::runtime_env;

/// Configuration for the Ray executor.
#[derive(Debug, Clone)]
pub struct RayConfig {
    /// Allow tasks to wait for capacity on nodes that may join later.
    pub allow_pending: bool,
    /// Ray dashboard address (default: `http://127.0.0.1:8265`).
    pub dashboard_address: String,
    /// Python executable on Ray hosts for the DAG driver and call wrappers.
    pub python: String,
    /// Maximum concurrent submissions (rate limiting).
    pub max_submit: Option<usize>,
    /// Working directory on shared filesystem.
    pub working_dir: PathBuf,
    /// Minimum polling interval.
    pub poll_interval_min: Duration,
    /// Maximum polling interval.
    pub poll_interval_max: Duration,
    /// Extra entrypoint args appended to the job command.
    pub extra_args: Vec<String>,
    /// Optional metadata attached to all submitted jobs.
    pub metadata: HashMap<String, String>,
    /// Enable autoscaler-aware concurrency management.
    pub autoscaler_aware: bool,
    /// Minimum concurrency when autoscaler is active (floor).
    pub min_concurrency: usize,
}

impl Default for RayConfig {
    fn default() -> Self {
        Self {
            allow_pending: false,
            dashboard_address: "http://127.0.0.1:8265".to_string(),
            python: "python3".to_string(),
            max_submit: None,
            working_dir: PathBuf::from("/tmp/oxymake-ray"),
            poll_interval_min: Duration::from_secs(2),
            poll_interval_max: Duration::from_secs(30),
            extra_args: vec![],
            metadata: HashMap::new(),
            autoscaler_aware: false,
            min_concurrency: 1,
        }
    }
}

/// Internal tracking info for a submitted Ray job.
#[derive(Debug, Clone)]
struct RayJobInfo {
    /// Ray submission ID returned by the Jobs API.
    submission_id: String,
    /// When the job was submitted (for timeout detection).
    #[allow(dead_code)]
    submitted_at: Instant,
}

/// Workspace state held between `prepare_workspace` and `finalize_workspace`.
#[derive(Debug)]
struct RayWorkspaceState {
    /// The staging directory for this job.
    #[allow(dead_code)]
    job_staging_dir: PathBuf,
    /// Path to the generated entrypoint script.
    #[allow(dead_code)]
    script_path: PathBuf,
}

/// Ray executor — submits OxyMake jobs to a Ray cluster via the Jobs API.
///
/// # Usage
///
/// ```no_run
/// use ox_exec_ray::{RayExecutor, RayConfig};
///
/// let config = RayConfig {
///     dashboard_address: "http://ray-head:8265".into(),
///     working_dir: "/shared/oxymake".into(),
///     ..RayConfig::default()
/// };
/// let executor = RayExecutor::new(config).expect("failed to create executor");
/// ```
#[derive(Debug)]
pub struct RayExecutor {
    config: RayConfig,
    /// HTTP client for the Ray Jobs API.
    client: RayClient,
    /// Maps OxyMake job IDs to Ray submission tracking info.
    running_jobs: Arc<Mutex<HashMap<String, RayJobInfo>>>,
    /// Autoscaler-aware concurrency advisor.
    autoscaler: AutoscalerAdvisor,
    /// Jobs to skip (cached) during DAG submission.
    /// Set via [`set_skip_jobs`] before calling [`submit_dag`].
    skip_jobs: Mutex<HashSet<JobId>>,
}

impl RayExecutor {
    /// Create a new Ray executor with the given configuration.
    ///
    /// Creates and canonicalizes the staging directory, resolving symlinks.
    /// With [`RayConfig::default()`], this creates `/tmp/oxymake-ray` if absent.
    ///
    /// Returns an error if the staging directory cannot be created or resolved,
    /// the HTTP client cannot be constructed (e.g. TLS backend unavailable),
    /// or Ray token authentication cannot be configured.
    pub fn new(mut config: RayConfig) -> Result<Self, RayError> {
        // Ray executes DAG driver paths from the head's job working directory.
        // Keep the staging root absolute so the generated path remains valid
        // when that working directory differs from OxyMake's project directory.
        std::fs::create_dir_all(&config.working_dir).map_err(|source| RayError::StagingIo {
            path: config.working_dir.clone(),
            source,
        })?;
        config.working_dir =
            std::fs::canonicalize(&config.working_dir).map_err(|source| RayError::StagingIo {
                path: config.working_dir.clone(),
                source,
            })?;

        let http_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()?;

        let client = RayClient::new(config.dashboard_address.clone(), http_client)?;
        let autoscaler = AutoscalerAdvisor::new(config.max_submit, config.min_concurrency);
        Ok(Self {
            config,
            client,
            running_jobs: Arc::new(Mutex::new(HashMap::new())),
            autoscaler,
            skip_jobs: Mutex::new(HashSet::new()),
        })
    }

    /// Create a Ray executor with a custom HTTP client (for testing).
    #[cfg(any(test, feature = "ray-integration"))]
    pub fn with_client(config: RayConfig, client: RayClient) -> Self {
        let autoscaler = AutoscalerAdvisor::new(config.max_submit, config.min_concurrency);
        Self {
            config,
            client,
            running_jobs: Arc::new(Mutex::new(HashMap::new())),
            autoscaler,
            skip_jobs: Mutex::new(HashSet::new()),
        }
    }

    /// Access the underlying Ray API client (for dashboard metrics, etc.).
    pub fn client(&self) -> &RayClient {
        &self.client
    }

    /// Access the autoscaler advisor.
    pub fn autoscaler(&self) -> &AutoscalerAdvisor {
        &self.autoscaler
    }

    /// Set the jobs to skip (cached) during the next DAG submission.
    ///
    /// Call this before `submit_dag()` to ensure cached jobs are omitted
    /// from the generated Ray driver script.
    pub async fn set_skip_jobs(&self, jobs: HashSet<JobId>) {
        *self.skip_jobs.lock().await = jobs;
    }

    /// Refresh autoscaler state from the cluster.
    ///
    /// Called automatically during `init()` and can be called manually
    /// to update concurrency recommendations.
    pub async fn refresh_autoscaler(&self) -> Result<(), RayError> {
        if !self.config.autoscaler_aware {
            return Ok(());
        }
        let nodes_resp = self.client.get_nodes().await?;
        let resources = aggregate_cluster_resources(&nodes_resp.data);
        self.autoscaler.update(resources).await;
        Ok(())
    }
}

impl Executor for RayExecutor {
    fn executor_name(&self, _job: &ConcreteJob) -> &str {
        "ray"
    }

    fn endpoint(&self, _job: &ConcreteJob) -> Option<String> {
        Some(self.config.dashboard_address.clone())
    }

    type Error = RayError;

    async fn init(&self) -> Result<(), Self::Error> {
        // Verify Ray dashboard is reachable.
        let version = self.client.version().await?;
        tracing_log(&format!(
            "Ray executor initialized: Ray v{}",
            version.ray_version
        ));
        tracing_log(&format!("Dashboard: {}", self.config.dashboard_address));

        // Create working directory.
        tokio::fs::create_dir_all(&self.config.working_dir).await?;

        // Initialize autoscaler state if enabled.
        if self.config.autoscaler_aware
            && let Err(e) = self.refresh_autoscaler().await
        {
            tracing_log(&format!(
                "Warning: failed to initialize autoscaler state: {e}"
            ));
        }
        Ok(())
    }

    async fn health_check(&self) -> Result<(), Self::Error> {
        // Lightweight check that the Ray dashboard is reachable.
        let _version = self.client.version().await?;
        Ok(())
    }

    async fn cleanup(&self) -> Result<(), Self::Error> {
        // Stop all tracked running jobs.
        let running = self.running_jobs.lock().await;
        for info in running.values() {
            if let Err(e) = self.client.stop_job(&info.submission_id).await {
                tracing_log(&format!(
                    "Warning: failed to stop Ray job {}: {e}",
                    info.submission_id
                ));
            }
        }
        Ok(())
    }

    fn capabilities(&self) -> ExecutorCapabilities {
        ExecutorCapabilities {
            supports_gpu: true,
            supports_streaming: false,
            supports_shadow_dirs: false,
            supports_memory_passing: true,
            max_timeout: None,
            supports_job_arrays: true,
            supports_dag_submission: true,
        }
    }

    fn max_concurrency(&self) -> Option<usize> {
        // When autoscaler is not enabled, return the static config.
        // When enabled, the caller should use autoscaler().recommended_concurrency()
        // for dynamic values, but we still return the base as a ceiling.
        self.config.max_submit
    }

    async fn prepare_workspace(
        &self,
        job: &ConcreteJob,
        ctx: &ExecContext,
    ) -> Result<Workspace, Self::Error> {
        // Create per-job staging directory.
        let run_staging = self.config.working_dir.join(&ctx.run_id);
        let job_staging = run_staging.join(job.id.as_str());
        tokio::fs::create_dir_all(&job_staging).await?;

        // Only a `call` rule needs a file written here: every other kind of
        // rule carries its own command, as it does locally (#86).
        let script_path = match &job.execution {
            ExecutionBlock::Call { .. } => {
                // Generate a Python wrapper script for call-mode execution.
                let wrapper = call_mode::generate_wrapper(job)?;
                let path = job_staging.join("call_wrapper.py");
                tokio::fs::write(&path, &wrapper).await?;
                path
            }
            _ => job_staging.join("entrypoint.sh"),
        };

        Ok(Workspace::with_state(
            job_staging.clone(),
            RayWorkspaceState {
                job_staging_dir: job_staging,
                script_path,
            },
        ))
    }

    async fn execute(
        &self,
        job: &ConcreteJob,
        workspace: &Workspace,
        ctx: &ExecContext,
    ) -> Result<JobResult, Self::Error> {
        // The command, from the one function every executor asks, wrapped in
        // the environment the rule declares — the same wrapper the DAG driver
        // uses, so that one Ray job per rule and one driver for the graph run
        // the same thing (#86).
        let shell = job
            .shell_executable
            .as_deref()
            .unwrap_or(ox_core::model::DEFAULT_SHELL);
        let inner = match &job.execution {
            ExecutionBlock::Call { .. } => {
                // Call-mode: run the generated Python wrapper script. Inside a
                // declared environment the interpreter is the environment's;
                // `--ray-python` names the one that has Ray.
                let script_path = workspace.work_dir.join("call_wrapper.py");
                let interpreter = if job.environment.is_some() {
                    "python3"
                } else {
                    self.config.python.as_str()
                };
                call_mode::wrapper_command_with_python(&script_path, interpreter)
            }
            _ => ox_core::job_command::command(job)
                .expect("only a call rule has no command of its own"),
        };
        let container = matches!(
            job.environment,
            Some(ox_core::model::EnvSpec::Docker { .. })
        )
        .then(|| crate::driver_script::container_name(&ctx.run_id, job.id.as_str()));
        let project = ctx.project_dir.to_string_lossy().into_owned();
        let variables: Vec<String> = job.env.keys().cloned().collect();
        let wrapped = ox_core::environment::wrap(
            &inner,
            job.environment.as_ref(),
            &ox_core::environment::Wrap {
                shell,
                offline: false,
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
        // Ray hands an entrypoint to `/bin/sh`, so the rule's own shell has to
        // be named here as the driver names it in its `argv`; and the two
        // variables the wrapper reads are the *node's* answer, so they are
        // read where the entrypoint runs rather than here (#86).
        let mut prelude = String::new();
        if matches!(
            job.environment,
            Some(ox_core::model::EnvSpec::Apptainer { .. })
        ) {
            prelude.push_str(
                "OX_CONTAINER_RUNNER=apptainer; command -v apptainer >/dev/null 2>&1 || \
                 OX_CONTAINER_RUNNER=singularity; export OX_CONTAINER_RUNNER; ",
            );
        }
        if container.is_some() {
            prelude.push_str(
                "OX_DOCKER_USER=\"$(id -u):$(id -g)\"; docker info --format \
                 '{{.SecurityOptions}}' 2>/dev/null | grep -q rootless && OX_DOCKER_USER=0:0; \
                 export OX_DOCKER_USER; ",
            );
        }
        let mut entrypoint = format!(
            "{prelude}cd {} && {} -c {}",
            ox_core::job_command::shell_escape(&project),
            ox_core::job_command::shell_escape(shell),
            ox_core::job_command::shell_escape(&wrapped.command)
        );

        // Append extra args if configured.
        if !self.config.extra_args.is_empty() {
            entrypoint.push(' ');
            entrypoint.push_str(&self.config.extra_args.join(" "));
        }

        // Map resources.
        let resources = resource_mapper::map_resources(&job.resources)?;

        // The environment is entered by the wrapper above, not by Ray's
        // `runtime_env`: one answer to what a rule's environment means.
        let declared_runtime = runtime_env::declared_env_runtime_env(&job.env);
        let mem_runtime = resources.memory_bytes.map(runtime_env::memory_runtime_env);
        let merged_runtime = runtime_env::merge_runtime_env(declared_runtime, mem_runtime);

        // Build submission request.
        let mut metadata = self.config.metadata.clone();
        metadata.insert("oxymake_job_id".to_string(), job.id.to_string());
        metadata.insert("oxymake_rule".to_string(), job.rule.to_string());
        metadata.insert("oxymake_run_id".to_string(), ctx.run_id.clone());

        // Build runtime_env with environment variables for call-mode jobs.
        let call_mode = matches!(job.execution, ExecutionBlock::Call { .. });
        let call_runtime = if call_mode {
            let mut env_vars = serde_json::Map::new();
            env_vars.insert(
                "OXYMAKE_WORKSPACE".to_string(),
                serde_json::Value::String(workspace.work_dir.display().to_string()),
            );
            if self.client.token_mode() {
                env_vars.insert(
                    "RAY_AUTH_MODE".to_string(),
                    serde_json::Value::String("token".to_string()),
                );
            }

            // Object refs for InMemory inputs are passed via the job's params.
            // The scheduler populates these from the upstream job's object manifest.
            for (i, input) in job.inputs.iter().enumerate() {
                if let ox_core::model::OutputRef::InMemory { .. } = &input.reference {
                    let env_key = format!("OXYMAKE_OBJREF_{i}");
                    if let Some(val) = job.params.get(&env_key) {
                        env_vars.insert(env_key, serde_json::Value::String(val.clone()));
                    }
                }
            }

            let mut runtime = serde_json::Map::new();
            runtime.insert("env_vars".to_string(), serde_json::Value::Object(env_vars));
            Some(serde_json::Value::Object(runtime))
        } else {
            None
        };
        let runtime_env = runtime_env::merge_runtime_env(merged_runtime, call_runtime);

        let request = JobSubmitRequest {
            entrypoint,
            submission_id: None,
            entrypoint_num_cpus: resources.num_cpus,
            entrypoint_num_gpus: resources.num_gpus,
            entrypoint_resources: if resources.custom.is_empty() {
                None
            } else {
                Some(resources.custom.into_iter().collect())
            },
            runtime_env,
            metadata: Some(metadata),
        };

        // Submit to Ray.
        let submit_response = self.client.submit_job(&request).await?;
        let submission_id = submit_response.submission_id;
        tracing_log(&format!("Submitted {} as Ray job {submission_id}", job.id));

        // Track the job.
        {
            let mut running = self.running_jobs.lock().await;
            running.insert(
                job.id.to_string(),
                RayJobInfo {
                    submission_id: submission_id.clone(),
                    submitted_at: Instant::now(),
                },
            );
        }

        // Poll until terminal state with adaptive backoff.
        let start = Instant::now();
        let mut interval = self.config.poll_interval_min;
        loop {
            tokio::time::sleep(interval).await;

            // Opportunistically refresh autoscaler state during long polls.
            if self.config.autoscaler_aware && self.autoscaler.needs_refresh().await {
                let _ = self.refresh_autoscaler().await;
            }

            let details = self.client.get_job_details(&submission_id).await?;

            match details.status {
                RayJobStatus::Succeeded => {
                    let mut running = self.running_jobs.lock().await;
                    running.remove(job.id.as_str());

                    let log_path = ctx.log_dir.join(format!("{}.log", job.id));
                    return Ok(JobResult {
                        job_id: job.id.clone(),
                        exit_code: 0,
                        duration: start.elapsed(),
                        peak_memory_bytes: None,
                        cpu_time: None,
                        log_path: Some(log_path),
                        stderr_tail: None,
                    });
                }
                RayJobStatus::Failed => {
                    let mut running = self.running_jobs.lock().await;
                    running.remove(job.id.as_str());

                    let log_path = ctx.log_dir.join(format!("{}.log", job.id));
                    let stderr_tail = details.message.clone();
                    return Ok(JobResult {
                        job_id: job.id.clone(),
                        exit_code: 1,
                        duration: start.elapsed(),
                        peak_memory_bytes: None,
                        cpu_time: None,
                        log_path: Some(log_path),
                        stderr_tail,
                    });
                }
                RayJobStatus::Stopped => {
                    let mut running = self.running_jobs.lock().await;
                    running.remove(job.id.as_str());

                    return Ok(JobResult {
                        job_id: job.id.clone(),
                        exit_code: 137, // SIGKILL-like
                        duration: start.elapsed(),
                        peak_memory_bytes: None,
                        cpu_time: None,
                        log_path: None,
                        stderr_tail: Some("Job was stopped".into()),
                    });
                }
                RayJobStatus::Pending | RayJobStatus::Running => {
                    // Still running — adapt backoff.
                    if details.status == RayJobStatus::Running {
                        // Reset to min when we first see Running.
                        interval = self.config.poll_interval_min;
                    } else {
                        interval = (interval.mul_f64(1.5)).min(self.config.poll_interval_max);
                    }
                }
            }
        }
    }

    async fn finalize_workspace(
        &self,
        workspace: Workspace,
        result: &JobResult,
    ) -> Result<(), Self::Error> {
        // For successful call-mode jobs, read the object manifest.
        if result.exit_code == 0 {
            let manifest_path = workspace.work_dir.join(object_store::MANIFEST_FILENAME);
            if manifest_path.exists() {
                match object_store::read_manifest(&workspace.work_dir).await {
                    Ok(manifest) => {
                        tracing_log(&format!(
                            "Read object manifest with {} refs",
                            manifest.refs.len()
                        ));
                        // The manifest is available for the scheduler to read
                        // and pass object refs to downstream jobs. In a full
                        // integration, this would be returned via a channel or
                        // stored in the job result metadata.
                    }
                    Err(e) => {
                        tracing_log(&format!("Warning: failed to read object manifest: {e}"));
                    }
                }
            }
        }

        // Clean up the job staging directory.
        if let Err(e) = tokio::fs::remove_dir_all(&workspace.work_dir).await {
            tracing_log(&format!(
                "Warning: failed to clean staging dir {}: {e}",
                workspace.work_dir.display()
            ));
        }
        Ok(())
    }

    async fn cancel(&self, job_id: &JobId) -> Result<(), Self::Error> {
        let running = self.running_jobs.lock().await;
        if let Some(info) = running.get(job_id.as_str()) {
            self.client.stop_job(&info.submission_id).await?;
        }
        Ok(())
    }

    async fn poll_status(&self, job_id: &JobId) -> Result<JobStatus, Self::Error> {
        let running = self.running_jobs.lock().await;
        let info = running
            .get(job_id.as_str())
            .ok_or_else(|| RayError::JobNotTracked {
                job_id: job_id.to_string(),
            })?;
        let submission_id = info.submission_id.clone();
        drop(running);

        let details = self.client.get_job_details(&submission_id).await?;
        Ok(match details.status {
            RayJobStatus::Failed => JobStatus::Failed(
                details
                    .message
                    .unwrap_or_else(|| "Ray driver failed".into()),
            ),
            _ => ray_status_to_job_status(&details.status),
        })
    }

    async fn submit_dag(
        &self,
        graph: &ox_core::job_graph::JobGraph,
        ctx: &ExecContext,
    ) -> Result<DagSubmission, Self::Error> {
        let skip_jobs = self.skip_jobs.lock().await.clone();
        for id in graph.job_ids() {
            let job = graph.get_job(id).expect("graph job");
            if !skip_jobs.contains(id) && job.executor.as_deref() == Some("local") {
                return Err(RayError::CallModeError(format!(
                    "rule '{}' declares executor = \"local\", which Ray DAG submission cannot honour; run these targets separately with ox run --executor local",
                    job.rule
                )));
            }
        }
        use std::collections::HashMap;

        let topo_order = graph
            .topological_order()
            .map_err(|e| RayError::CallModeError(format!("topological sort failed: {e}")))?;

        let total_jobs = topo_order.len();

        let skipped_count = topo_order
            .iter()
            .filter(|id| skip_jobs.contains(id))
            .count();
        let active_count = total_jobs - skipped_count;

        if active_count == 0 {
            return Ok(DagSubmission {
                run_id: ctx.run_id.clone(),
                total_jobs,
                submitted: 0,
                pending: 0,
                skipped: skipped_count,
                job_submissions: HashMap::new(),
            });
        }

        // Validate every active request even when the user allows future nodes.
        let requests = topo_order
            .iter()
            .filter(|id| !skip_jobs.contains(*id))
            .filter_map(|id| graph.get_job(id))
            .map(|job| {
                Ok((
                    job.rule.as_str(),
                    resource_mapper::map_resources(&job.resources)?,
                ))
            })
            .collect::<Result<Vec<_>, RayError>>()?;
        if !self.config.allow_pending {
            let nodes = self
                .client
                .inspect_node_capacities(Duration::from_secs(10))
                .await?;
            if nodes.is_empty() {
                tracing_log(
                    "Warning: Ray resource feasibility could not be checked because no live node was visible; submitting the DAG so it can wait for future capacity",
                );
            } else {
                for (rule, resources) in &requests {
                    crate::feasibility::check_request(rule, resources, &nodes)?;
                }
            }
        }

        tracing_log(&format!(
            "Submitting DAG with {} active jobs ({} cached, {} total) as native Ray driver to {}",
            active_count, skipped_count, total_jobs, self.config.dashboard_address
        ));

        // Create a staging directory for the driver script and any
        // inline code / call-mode wrapper files it references.
        let run_staging = self.config.working_dir.join(&ctx.run_id);
        tokio::fs::create_dir_all(&run_staging)
            .await
            .map_err(|source| RayError::StagingIo {
                path: run_staging.clone(),
                source,
            })?;

        // Generate a single Python driver script that encodes only the
        // uncached subgraph using @ray.remote tasks with ObjectRef
        // dependency chaining. Cached jobs are omitted — their outputs
        // already exist on disk.
        let driver_source = crate::driver_script::generate_driver_with_python(
            graph,
            ctx,
            &run_staging,
            &skip_jobs,
            &self.config.python,
        )
        .map_err(|error| match error {
            RayError::Io(source) => RayError::StagingIo {
                path: run_staging.clone(),
                source,
            },
            other => other,
        })?;

        let driver_path = run_staging.join("oxymake_dag_driver.py");
        tokio::fs::write(&driver_path, &driver_source)
            .await
            .map_err(|source| RayError::StagingIo {
                path: driver_path.clone(),
                source,
            })?;

        // The Jobs API receives this as a path, rather than an uploaded
        // runtime_env. Fail locally with the shared-filesystem requirement if
        // the path we are about to submit is not a usable absolute file.
        let driver_exists = tokio::fs::metadata(&driver_path)
            .await
            .map(|metadata| metadata.is_file())
            .unwrap_or(false);
        if !driver_path.is_absolute() || !driver_exists {
            return Err(RayError::DriverUnavailable { path: driver_path });
        }

        // Write run metadata so `ox status` can detect the executor type
        // and poll Ray instead of relying solely on state.db.
        let meta = serde_json::json!({
            "executor": "ray",
            "ray_address": self.config.dashboard_address,
            "run_id": ctx.run_id,
            "total_jobs": total_jobs,
            "active_jobs": active_count,
            "skipped_jobs": skipped_count,
        });
        let meta_path = run_staging.join("meta.json");
        tokio::fs::write(&meta_path, serde_json::to_string_pretty(&meta).unwrap())
            .await
            .map_err(|source| RayError::StagingIo {
                path: meta_path.clone(),
                source,
            })?;

        tracing_log(&format!(
            "Generated DAG driver: {} ({} tasks)",
            driver_path.display(),
            active_count
        ));

        // Build metadata for the single driver job.
        let mut metadata = self.config.metadata.clone();
        metadata.insert("oxymake_run_id".to_string(), ctx.run_id.clone());
        metadata.insert("oxymake_dag_driver".to_string(), "true".to_string());
        metadata.insert(
            "oxymake_dag_total_jobs".to_string(),
            active_count.to_string(),
        );

        // Submit the driver as a single Ray job.
        let entrypoint = call_mode::wrapper_command_with_python(&driver_path, &self.config.python);
        let request = JobSubmitRequest {
            entrypoint,
            submission_id: None,
            entrypoint_num_cpus: Some(0.0),
            entrypoint_num_gpus: None,
            entrypoint_resources: None,
            runtime_env: runtime_env::ray_auth_runtime_env(self.client.token_mode()),
            metadata: Some(metadata),
        };

        let submit_response = self.client.submit_job(&request).await?;
        let submission_id = submit_response.submission_id.clone();

        tracing_log(&format!(
            "DAG driver submitted as Ray job {submission_id} ({active_count} active tasks, {skipped_count} cached)"
        ));

        // Update meta.json with the Ray job submission ID.
        let meta = serde_json::json!({
            "executor": "ray",
            "ray_address": self.config.dashboard_address,
            "ray_job_id": submission_id,
            "run_id": ctx.run_id,
            "total_jobs": total_jobs,
            "active_jobs": active_count,
            "skipped_jobs": skipped_count,
        });
        let _ = tokio::fs::write(&meta_path, serde_json::to_string_pretty(&meta).unwrap()).await;

        // Track the driver job so poll_status() and cancel() work. The
        // driver is a single Ray job carrying the whole DAG, so every
        // uncached job ID is indexed to the same driver submission —
        // cancelling any job by its OxyMake ID cascades to `ray job stop`
        // on the driver (and thereby all its tasks).
        {
            let mut running = self.running_jobs.lock().await;
            running.insert(
                ctx.run_id.clone(),
                RayJobInfo {
                    submission_id: submission_id.clone(),
                    submitted_at: Instant::now(),
                },
            );
            for job_id in &topo_order {
                if !skip_jobs.contains(job_id) {
                    running.insert(
                        job_id.to_string(),
                        RayJobInfo {
                            submission_id: submission_id.clone(),
                            submitted_at: Instant::now(),
                        },
                    );
                }
            }
        }

        // Map: only uncached job IDs point to the driver submission ID.
        // Cached jobs are not submitted and have no submission ID.
        let mut job_submissions: HashMap<String, String> = HashMap::new();
        for job_id in &topo_order {
            if !skip_jobs.contains(job_id) {
                job_submissions.insert(job_id.to_string(), submission_id.clone());
            }
        }

        tracing_log(&format!(
            "DAG submission complete: 1 driver job for {} tasks (run_id: {})",
            active_count, ctx.run_id
        ));

        Ok(DagSubmission {
            run_id: ctx.run_id.clone(),
            total_jobs,
            submitted: 1,
            pending: active_count.saturating_sub(1),
            skipped: skipped_count,
            job_submissions,
        })
    }
}

/// Convert a Ray job status to an OxyMake `JobStatus`.
fn ray_status_to_job_status(status: &RayJobStatus) -> JobStatus {
    match status {
        RayJobStatus::Pending => JobStatus::Queued,
        RayJobStatus::Running => JobStatus::Running,
        RayJobStatus::Succeeded => JobStatus::Completed,
        RayJobStatus::Failed => JobStatus::Failed("Ray job failed".into()),
        RayJobStatus::Stopped => JobStatus::Cancelled,
    }
}

/// Simple logging helper.
fn tracing_log(msg: &str) {
    #[cfg(test)]
    if TEST_LOG_CAPTURE.with(|capture| {
        if let Some(messages) = capture.borrow_mut().as_mut() {
            messages.push(msg.to_string());
            true
        } else {
            false
        }
    }) {
        return;
    }
    eprintln!("[ox-exec-ray] {msg}");
}

#[cfg(test)]
thread_local! {
    static TEST_LOG_CAPTURE: std::cell::RefCell<Option<Vec<String>>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn begin_log_capture() {
    TEST_LOG_CAPTURE.with(|capture| *capture.borrow_mut() = Some(Vec::new()));
}

#[cfg(test)]
fn take_captured_logs() -> Vec<String> {
    TEST_LOG_CAPTURE.with(|capture| capture.borrow_mut().take().unwrap_or_default())
}

#[cfg(test)]
mod tests {

    #[tokio::test]
    async fn unsupported_local_override_dag() {
        let mut job = ox_core::job_graph::make_test_job("on_host", &[], &["a"]);
        job.executor = Some("local".into());
        let graph = ox_core::job_graph::JobGraph::build(vec![job]).unwrap();
        let executor = RayExecutor::new(RayConfig {
            dashboard_address: "http://127.0.0.1:1".into(),
            ..RayConfig::default()
        })
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let ctx = ExecContext {
            global_job_limit: 1,
            run_id: "override-test".into(),
            log_dir: dir.path().into(),
            project_dir: dir.path().into(),
            trusted_dirs: vec![],
            input_data: Default::default(),
            memory_map: None,
        };
        let err = executor
            .submit_dag(&graph, &ctx)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("on_host") && err.contains("local") && err.contains("DAG"),
            "{err}"
        );

        executor
            .set_skip_jobs(graph.job_ids().into_iter().cloned().collect())
            .await;
        let submission = executor.submit_dag(&graph, &ctx).await.unwrap();
        assert_eq!(submission.submitted, 0);
        assert_eq!(submission.skipped, 1);
    }

    use super::*;
    use ox_core::job_graph::JobGraph;
    use ox_core::model::*;
    use std::collections::BTreeMap;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// Helper to create a minimal ConcreteJob for testing.
    fn test_job(id: &str, command: &str) -> ConcreteJob {
        ConcreteJob {
            resume: None,
            id: JobId::from(id),
            rule: RuleName::from("test-rule"),
            wildcards: BTreeMap::new(),
            tags: BTreeMap::new(),
            inputs: vec![],
            outputs: vec![],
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

    #[test]
    fn test_ray_status_mapping() {
        assert_eq!(
            ray_status_to_job_status(&RayJobStatus::Pending),
            JobStatus::Queued
        );
        assert_eq!(
            ray_status_to_job_status(&RayJobStatus::Running),
            JobStatus::Running
        );
        assert_eq!(
            ray_status_to_job_status(&RayJobStatus::Succeeded),
            JobStatus::Completed
        );
        assert_eq!(
            ray_status_to_job_status(&RayJobStatus::Stopped),
            JobStatus::Cancelled
        );
        assert!(matches!(
            ray_status_to_job_status(&RayJobStatus::Failed),
            JobStatus::Failed(_)
        ));
    }

    #[tokio::test]
    async fn test_ray_config_default() {
        let config = RayConfig::default();
        assert_eq!(config.python, "python3");
        assert_eq!(config.dashboard_address, "http://127.0.0.1:8265");
        assert_eq!(config.poll_interval_min, Duration::from_secs(2));
        assert_eq!(config.poll_interval_max, Duration::from_secs(30));
    }

    #[test]
    fn ray_python_entrypoint_quotes_executable_and_script_as_single_arguments() {
        let python = "/opt/ray env's/bin/python;false";
        let script = PathBuf::from("/shared/work dir's/driver.py");
        assert_eq!(
            call_mode::wrapper_command_with_python(&script, python),
            r"'/opt/ray env'\''s/bin/python;false' '/shared/work dir'\''s/driver.py'"
        );
        assert_eq!(
            call_mode::wrapper_command_with_python(&script, &RayConfig::default().python),
            call_mode::wrapper_command(&script)
        );
    }

    #[test]
    fn test_new_returns_result() {
        let config = RayConfig::default();
        let result = RayExecutor::new(config);
        assert!(
            result.is_ok(),
            "RayExecutor::new should return Ok with default config"
        );
    }

    #[tokio::test]
    async fn token_mode_driver_payload_and_artifacts_never_contain_the_token() {
        assert_dag_python_submission("python3").await;
    }

    #[tokio::test]
    async fn ray_python_reaches_dag_submission() {
        assert_dag_python_submission("/opt/ray env's/bin/python;false").await;
    }

    async fn assert_dag_python_submission(python: &str) {
        const TOKEN: &str = "distinctive-driver-token-a91e";
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/v0/nodes"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "result": true,
                "data": {"result": {
                    "total": 1,
                    "num_after_truncation": 1,
                    "num_filtered": 1,
                    "result": [{
                        "node_ip": "127.0.0.1",
                        "state": "ALIVE",
                        "resources_total": {"CPU": 2},
                        "resources_available": {"CPU": 2}
                    }]
                }}
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/jobs/"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"submission_id": "driver-id"})),
            )
            .mount(&server)
            .await;

        let root = tempfile::tempdir().unwrap();
        let config = RayConfig {
            dashboard_address: server.uri(),
            python: python.into(),
            working_dir: root.path().join("staging"),
            ..RayConfig::default()
        };
        let client = RayClient::with_test_token(server.uri(), reqwest::Client::new(), TOKEN);
        let executor = RayExecutor::with_client(config, client);
        let graph = JobGraph::build(vec![test_job("token-job", "echo safe")]).unwrap();
        let context = ExecContext {
            global_job_limit: 1,
            run_id: "token-run".into(),
            log_dir: root.path().join("logs"),
            project_dir: root.path().into(),
            trusted_dirs: vec![],
            input_data: HashMap::new(),
            memory_map: None,
        };

        begin_log_capture();
        executor.submit_dag(&graph, &context).await.unwrap();
        let captured_logs = take_captured_logs().join("\n");
        let requests = server.received_requests().await.unwrap();
        let submission = requests
            .iter()
            .find(|request| request.url.path() == "/api/jobs/")
            .unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&submission.body).unwrap();
        let expected_script = root.path().join("staging/token-run/oxymake_dag_driver.py");
        assert_eq!(
            payload["entrypoint"],
            call_mode::wrapper_command_with_python(&expected_script, python)
        );
        assert_eq!(
            payload.pointer("/runtime_env/env_vars/RAY_AUTH_MODE"),
            Some(&serde_json::Value::String("token".into()))
        );

        let driver =
            std::fs::read_to_string(root.path().join("staging/token-run/oxymake_dag_driver.py"))
                .unwrap();
        let metadata =
            std::fs::read_to_string(root.path().join("staging/token-run/meta.json")).unwrap();
        for (surface, rendered) in [
            ("payload", serde_json::to_string(&payload).unwrap()),
            ("driver", driver),
            ("metadata", metadata),
            ("logs", captured_logs),
            ("debug", format!("{executor:?}")),
        ] {
            assert!(!rendered.contains(TOKEN), "token leaked through {surface}");
        }
    }

    #[tokio::test]
    async fn token_mode_reaches_per_job_call_wrapper_without_leaking_token() {
        assert_call_python_submission("python3").await;
    }

    #[tokio::test]
    async fn ray_python_reaches_call_submission() {
        assert_call_python_submission("/opt/ray env's/bin/python;false").await;
    }

    /// The entrypoint of one Ray job per rule: Ray hands it to `/bin/sh`, so
    /// the rule's own shell is named in it, and the two answers the wrapper
    /// needs from the *node* are read there and not here (#86).
    async fn submitted_entrypoint(environment: Option<EnvSpec>) -> String {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/jobs/"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"submission_id": "one"})),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/jobs/one"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"status": "SUCCEEDED"})),
            )
            .mount(&server)
            .await;
        let root = tempfile::tempdir().unwrap();
        let executor = RayExecutor::new(RayConfig {
            dashboard_address: server.uri(),
            working_dir: root.path().join("staging"),
            poll_interval_min: Duration::from_millis(1),
            poll_interval_max: Duration::from_millis(2),
            ..RayConfig::default()
        })
        .unwrap();
        let mut job = test_job("one-job", "echo hi");
        job.environment = environment;
        let context = ExecContext {
            global_job_limit: 1,
            run_id: "one-run".into(),
            log_dir: root.path().join("logs"),
            project_dir: root.path().into(),
            trusted_dirs: vec![],
            input_data: HashMap::new(),
            memory_map: None,
        };
        let workspace = executor.prepare_workspace(&job, &context).await.unwrap();
        executor.execute(&job, &workspace, &context).await.unwrap();
        let requests = server.received_requests().await.unwrap();
        let submission = requests
            .iter()
            .find(|request| request.url.path() == "/api/jobs/")
            .unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&submission.body).unwrap();
        payload["entrypoint"].as_str().unwrap().to_string()
    }

    #[tokio::test]
    async fn a_rule_without_an_environment_keeps_its_shell() {
        let entrypoint = submitted_entrypoint(None).await;
        assert!(
            entrypoint.contains(&format!(
                "{} -c 'echo hi'",
                ox_core::job_command::shell_escape(ox_core::model::DEFAULT_SHELL)
            )),
            "{entrypoint}"
        );
    }

    #[tokio::test]
    async fn an_apptainer_rule_reads_the_runner_name_on_the_node() {
        let entrypoint = submitted_entrypoint(Some(EnvSpec::Apptainer {
            image: "img.sif".into(),
        }))
        .await;
        assert!(
            entrypoint.starts_with("OX_CONTAINER_RUNNER=apptainer; "),
            "{entrypoint}"
        );
        // Nothing stands between `cd` and the command: a project the node does
        // not have stops the job instead of running it somewhere else.
        assert!(
            entrypoint.contains("export OX_CONTAINER_RUNNER; cd "),
            "{entrypoint}"
        );
        assert!(
            entrypoint.contains("OX_CONTAINER_RUNNER=singularity"),
            "{entrypoint}"
        );
        assert!(entrypoint.contains("exec --bind"), "{entrypoint}");
    }

    #[tokio::test]
    async fn a_docker_rule_reads_the_user_on_the_node() {
        let entrypoint = submitted_entrypoint(Some(EnvSpec::Docker {
            image: "python:3.12".into(),
        }))
        .await;
        assert!(
            entrypoint.contains("OX_DOCKER_USER=\"$(id -u):$(id -g)\""),
            "{entrypoint}"
        );
        assert!(entrypoint.contains("rootless"), "{entrypoint}");
        assert!(
            entrypoint.contains("docker run --rm --init --name")
                && entrypoint.contains("--user $OX_DOCKER_USER"),
            "{entrypoint}"
        );
        // And nothing of this reached the host: the names are the node's.
        assert!(entrypoint.contains("--volume"), "{entrypoint}");
    }

    async fn assert_call_python_submission(python: &str) {
        const TOKEN: &str = "distinctive-call-token-b28f";
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/jobs/"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"submission_id": "call-id"})),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/jobs/call-id"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "SUCCEEDED"
            })))
            .mount(&server)
            .await;

        let root = tempfile::tempdir().unwrap();
        let config = RayConfig {
            dashboard_address: server.uri(),
            python: python.into(),
            working_dir: root.path().join("staging"),
            poll_interval_min: Duration::from_millis(1),
            poll_interval_max: Duration::from_millis(2),
            ..RayConfig::default()
        };
        let client = RayClient::with_test_token(server.uri(), reqwest::Client::new(), TOKEN);
        let executor = RayExecutor::with_client(config, client);
        let mut job = test_job("call-token-job", "");
        job.execution = ExecutionBlock::Call {
            function: "pipeline.features:compute".into(),
            lang: "python".into(),
        };
        let context = ExecContext {
            global_job_limit: 1,
            run_id: "call-token-run".into(),
            log_dir: root.path().join("logs"),
            project_dir: root.path().into(),
            trusted_dirs: vec![],
            input_data: HashMap::new(),
            memory_map: None,
        };

        let workspace = executor.prepare_workspace(&job, &context).await.unwrap();
        executor.execute(&job, &workspace, &context).await.unwrap();

        let requests = server.received_requests().await.unwrap();
        let submission = requests
            .iter()
            .find(|request| request.url.path() == "/api/jobs/")
            .unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&submission.body).unwrap();
        let expected_script = workspace.work_dir.join("call_wrapper.py");
        // Ray hands an entrypoint to `/bin/sh`: the rule's own shell is named
        // in it, as the DAG driver names it in a task's argv (#86).
        let escape = ox_core::job_command::shell_escape;
        assert_eq!(
            payload["entrypoint"].as_str().unwrap(),
            format!(
                "cd {} && {} -c {}",
                escape(&context.project_dir.to_string_lossy()),
                escape(ox_core::model::DEFAULT_SHELL),
                escape(&call_mode::wrapper_command_with_python(
                    &expected_script,
                    python
                ))
            )
        );
        assert_eq!(
            payload.pointer("/runtime_env/env_vars/RAY_AUTH_MODE"),
            Some(&serde_json::Value::String("token".into()))
        );
        assert!(
            payload
                .pointer("/runtime_env/env_vars/OXYMAKE_WORKSPACE")
                .is_some()
        );
        assert!(!serde_json::to_string(&payload).unwrap().contains(TOKEN));
    }
}
