//! What a run would execute: the cache decision shared by `ox run`, `ox plan`
//! and the MCP server.
//!
//! One pass decides, for one filesystem and one cache, which jobs are
//! satisfied by the cache and why each of the others would run. Every caller
//! reads the same answer, so a plan and the run it describes cannot disagree.
//!
//! The paths a job declares are read from the directory of the process, as
//! `ox` has always read them: a caller that serves another directory has to
//! be in it.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

use ox_cache::{
    CacheHitStatus, CacheKeySpec, CacheStore, CacheValidation, compute_cache_key, current_platform,
    env_spec_content_hash, hash_file, workflow_relative_path,
};
use ox_core::hashing::{hash_kv_map, update_field, update_opt_field};
use ox_core::job_graph::JobGraph;
use ox_core::model::{
    ConcreteJob, ContentHash, EnvSpec, ExecutionBlock, JobId, OutputRef, RunReason,
};
use ox_core::resolver::Config;

fn execution_source(job: &ConcreteJob) -> String {
    // Serialize the execution block deterministically via serde_json.
    // Falls back to Display if serialization fails.
    serde_json::to_string(&job.execution).unwrap_or_else(|_| job.execution.to_string())
}

/// Collect the file-system paths from a job's outputs (only File outputs).
pub fn output_file_paths(job: &ConcreteJob) -> Vec<PathBuf> {
    job.outputs
        .iter()
        .filter_map(|o| match &o.reference {
            OutputRef::File(p) => Some(p.clone()),
            _ => None,
        })
        .collect()
}

pub fn input_file_paths(job: &ConcreteJob) -> Vec<PathBuf> {
    job.inputs
        .iter()
        .filter_map(|i| match &i.reference {
            OutputRef::File(p) => Some(p.clone()),
            _ => None,
        })
        .collect()
}

/// The files whose content is a cache dimension of `job`: its inputs, its param
/// files and its script.
///
/// The script's *content* counts (audit B2) — the execution block only carries
/// its path. Call mode retains a residual exclusion: the referenced function's
/// module source is not content-tracked unless declared as an input.
pub fn keyed_files(job: &ConcreteJob) -> impl Iterator<Item = &Path> {
    let script = match &job.execution {
        ExecutionBlock::Script { path, .. } => Some(path.as_path()),
        _ => None,
    };
    job.inputs
        .iter()
        .filter_map(|input| match &input.reference {
            OutputRef::File(path) => Some(path.as_path()),
            _ => None,
        })
        .chain(job.param_files.iter().map(PathBuf::as_path))
        .chain(script)
}

/// Components of a cache key computation, preserving intermediate hashes
/// for provenance tracking (Stage 2).
pub struct CacheKeyComponents {
    /// Invocation selection identity; it does not enter the computation key.
    pub job_id: JobId,
    /// The final cache key (BLAKE3 of all components).
    pub cache_key: ContentHash,
    /// Content hashes of each input file, paired with their path.
    pub input_hashes: Vec<(String, String)>,
    /// BLAKE3 hash of the job specification (rule source + params + env).
    pub job_spec_hash: String,
    /// Local rule policy; it does not enter the computation key.
    pub reproducibility: ox_core::model::ReproducibilityClass,
    /// Hash of the resolved wildcard bindings, `None` when the job has none.
    pub params_hash: Option<String>,
    /// Content hash of the environment spec, `None` when undeclared.
    pub env_hash: Option<String>,
}

fn job_spec_parts(job: &ConcreteJob) -> (String, Option<String>, Option<String>, String) {
    let rule_source = execution_source(job);
    let params_hash = (!job.wildcards.is_empty()).then(|| hash_kv_map(&job.wildcards));
    let software_env_hash = job.environment.as_ref().map(env_spec_content_hash);
    let env_hash = if job.env.is_empty() {
        // Preserve every pre-feature cache key byte-for-byte.
        software_env_hash
    } else {
        let mut hasher = blake3::Hasher::new();
        update_opt_field(
            &mut hasher,
            "software",
            software_env_hash.as_deref().map(str::as_bytes),
        );
        update_field(&mut hasher, "variables", hash_kv_map(&job.env).as_bytes());
        Some(hasher.finalize().to_hex().to_string())
    };
    let mut spec_hasher = blake3::Hasher::new();
    update_field(&mut spec_hasher, "rule", rule_source.as_bytes());
    update_opt_field(
        &mut spec_hasher,
        "params",
        params_hash.as_deref().map(str::as_bytes),
    );
    update_opt_field(
        &mut spec_hasher,
        "env",
        env_hash.as_deref().map(str::as_bytes),
    );
    update_opt_field(
        &mut spec_hasher,
        "shell",
        job.shell_executable.as_deref().map(str::as_bytes),
    );
    update_field(
        &mut spec_hasher,
        "clean_outputs",
        job.clean_outputs.to_string().as_bytes(),
    );
    (
        rule_source,
        params_hash,
        env_hash,
        spec_hasher.finalize().to_hex().to_string(),
    )
}

/// Identity of what a job computes, the content of its inputs aside. A job
/// submitted earlier with the same definition computes the same thing from the
/// same inputs.
pub fn job_definition(job: &ConcreteJob) -> String {
    let (_, _, _, job_spec_hash) = job_spec_parts(job);
    let mut hasher = blake3::Hasher::new();
    update_field(&mut hasher, "spec", job_spec_hash.as_bytes());
    // Up to #73 a job with one of these environments ran outside it, and was
    // deliberately not cached. Its script now enters it, so its definition has
    // to say so: the record such a job left behind no longer matches, and the
    // job runs again instead of being cached under a key that names an
    // environment it never entered. Every other job's definition is unchanged.
    if matches!(
        job.environment,
        Some(EnvSpec::Uv { .. } | EnvSpec::Nix { .. } | EnvSpec::Apptainer { .. })
    ) {
        update_field(&mut hasher, "environment", b"entered");
    }
    let mut inputs = input_file_paths(job);
    inputs.extend(job.param_files.iter().cloned());
    if let ExecutionBlock::Script { path, .. } = &job.execution {
        inputs.push(path.clone());
    }
    for (field, paths) in [("input", inputs), ("output", output_file_paths(job))] {
        for path in paths {
            update_field(&mut hasher, field, path.to_string_lossy().as_bytes());
        }
    }
    hasher.finalize().to_hex().to_string()
}

/// Reconstruct a local cache key from transferred provenance without reading
/// source inputs that may intentionally be absent on this machine.
pub fn job_cache_key_from_provenance(
    job: &ConcreteJob,
    provenance: &ox_core::model::ArtifactProvenance,
) -> Result<ContentHash> {
    let (rule_source, params_hash, env_hash, job_spec_hash) = job_spec_parts(job);
    if job_spec_hash != provenance.job_spec_hash {
        bail!(
            "manifest job specification does not match rule '{}'",
            job.rule
        );
    }
    let inputs = provenance
        .input_hashes
        .iter()
        .map(|(path, hash)| {
            ContentHash::from_hex(hash.clone())
                .map(|hash| (path.clone(), hash))
                .with_context(|| format!("invalid input hash for {path}"))
        })
        .collect::<Result<Vec<_>>>()?;
    let platform = current_platform();
    Ok(compute_cache_key(&CacheKeySpec {
        rule_source: &rule_source,
        inputs: &inputs,
        params_hash: params_hash.as_deref(),
        env_hash: env_hash.as_deref(),
        shell_executable: job.shell_executable.as_deref(),
        clean_outputs: job.clean_outputs,
        platform_scope: job.platform_scope,
        platform: &platform,
    }))
}

/// Compute cache key for a job, returning components for provenance tracking.
///
/// When `store` is provided, input file hashes use the mtime-based fast path:
/// if a file's mtime+size haven't changed since the last run, the stored
/// BLAKE3 hash is reused without re-reading the file. This reduces cache-key
/// computation for large, unchanged inputs from full-file I/O to a single
/// `stat()` call.
///
/// See `job_cache_key` (test-only) for the version that discards components.
pub fn job_cache_key_with_components(
    job: &ConcreteJob,
    mut store: Option<&mut CacheStore>,
) -> Option<CacheKeyComponents> {
    // OxyMake defines the workflow root as the execution directory, not the
    // parent of the file passed through `-f`. This is the sole root used when
    // converting input paths for portable cache keys.
    let execution_root = std::env::current_dir().ok()?;
    // Hash every content-tracked file as a (path, hash) pair, binding each
    // content hash to the path it was computed for.
    let mut input_pairs: Vec<(String, ContentHash)> = Vec::new();
    for p in keyed_files(job) {
        if !p.exists() {
            // File doesn't exist yet (e.g. produced by an upstream job).
            // We can't compute a cache key until it is available.
            return None;
        }
        let h = match &mut store {
            Some(s) => s.hash_input_cached(p).ok()?,
            None => hash_file(p).ok()?,
        };
        input_pairs.push((workflow_relative_path(p, &execution_root), h));
    }

    let (rule_source, params_hash, env_hash, job_spec_hash) = job_spec_parts(job);
    let shell_executable = job.shell_executable.as_deref();

    let platform = current_platform();
    let cache_key = compute_cache_key(&CacheKeySpec {
        rule_source: &rule_source,
        inputs: &input_pairs,
        params_hash: params_hash.as_deref(),
        env_hash: env_hash.as_deref(),
        shell_executable,
        clean_outputs: job.clean_outputs,
        platform_scope: job.platform_scope,
        platform: &platform,
    });

    Some(CacheKeyComponents {
        job_id: job.id.clone(),
        cache_key,
        input_hashes: input_pairs
            .into_iter()
            .map(|(p, h)| (p, h.to_string()))
            .collect(),
        job_spec_hash,
        reproducibility: job.reproducibility,
        params_hash,
        env_hash,
    })
}

/// Compute cache key for a job by hashing its inputs, rule source, and env.
///
/// Thin wrapper over [`job_cache_key_with_components`] that discards the
/// provenance components.
#[cfg(test)]
fn job_cache_key(job: &ConcreteJob, store: Option<&mut CacheStore>) -> Option<ContentHash> {
    job_cache_key_with_components(job, store).map(|c| c.cache_key)
}

/// Build the audit-trail provenance for one job from the components its
/// cache key was computed from.
///
/// `output_hashes` is the cache entry's recorded output hashes when they
/// are known (after a `record`, or on a hit against a stored entry).
pub fn job_provenance(
    job: &ConcreteJob,
    components: &CacheKeyComponents,
    output_hashes: Option<&std::collections::BTreeMap<String, ContentHash>>,
) -> ox_state::db::JobProvenance {
    let artifact = ox_core::model::ArtifactProvenance {
        input_hashes: components.input_hashes.clone(),
        job_spec_hash: components.job_spec_hash.clone(),
        reproducibility: job.reproducibility,
    };
    let output_hashes = output_hashes.and_then(|map| {
        let plain: std::collections::BTreeMap<&str, &str> =
            map.iter().map(|(p, h)| (p.as_str(), h.as_str())).collect();
        serde_json::to_string(&plain).ok()
    });
    ox_state::db::JobProvenance {
        cache_key: Some(components.cache_key.as_str().to_string()),
        input_hashes: serde_json::to_string(&components.input_hashes).ok(),
        output_hashes,
        params_hash: components.params_hash.clone(),
        env_hash: components.env_hash.clone(),
        reproducibility_class: Some(job.reproducibility.to_string()),
        artifact_provenance_json: serde_json::to_string(&artifact).ok(),
    }
}

// ---------------------------------------------------------------------------
// Rule selection
// ---------------------------------------------------------------------------

/// The rules a caller names: an exact rule name, or a regular expression
/// between slashes. `ox run --forcerun` and the MCP `rule` argument read a
/// pattern the same way.
pub enum RuleSelector {
    /// The rule whose name is exactly this.
    Name(String),
    /// Every rule whose name the expression matches.
    Pattern(regex::Regex),
}

impl RuleSelector {
    /// Read one pattern. Between slashes it is a regular expression, and one
    /// that does not compile is this error; anything else is a rule name, a
    /// single `/` included.
    pub fn parse(pattern: &str) -> std::result::Result<Self, regex::Error> {
        match pattern
            .strip_prefix('/')
            .and_then(|rest| rest.strip_suffix('/'))
        {
            Some(expression) => regex::Regex::new(expression).map(RuleSelector::Pattern),
            None => Ok(RuleSelector::Name(pattern.to_string())),
        }
    }

    /// Whether the rule of this name is one of those named.
    pub fn matches(&self, rule: &str) -> bool {
        match self {
            RuleSelector::Name(name) => rule == name,
            RuleSelector::Pattern(expression) => expression.is_match(rule),
        }
    }
}

// ---------------------------------------------------------------------------
// Validation strategy
// ---------------------------------------------------------------------------

/// Resolve the cache validation strategy using the same precedence as `run`.
pub fn resolve_cache_validation(
    cli_value: Option<&str>,
    config: &Config,
) -> Result<CacheValidation> {
    if let Some(value) = cli_value {
        return value
            .parse::<CacheValidation>()
            .map_err(|error| anyhow::anyhow!("{error}"));
    }
    if let Ok(value) = std::env::var("OX_CACHE_VALIDATION") {
        return value
            .parse::<CacheValidation>()
            .map_err(|error| anyhow::anyhow!("OX_CACHE_VALIDATION: {error}"));
    }
    if let Some(value) = config.scalars.get("cache_validation") {
        return value
            .parse::<CacheValidation>()
            .map_err(|error| anyhow::anyhow!("config cache_validation: {error}"));
    }
    if let Some(value) = load_global_config().and_then(|table| {
        table
            .get("cache_validation")
            .and_then(|value| value.as_str())
            .map(String::from)
    }) {
        return value
            .parse::<CacheValidation>()
            .map_err(|error| anyhow::anyhow!("global config cache_validation: {error}"));
    }
    Ok(CacheValidation::default())
}

/// Read the user-global OxyMake configuration table.
pub fn load_global_config() -> Option<toml::Table> {
    let config_dir = std::env::var("XDG_CONFIG_HOME")
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| {
            let home = std::env::var("HOME").unwrap_or_default();
            format!("{home}/.config")
        });
    let path = PathBuf::from(config_dir).join("oxymake/config.toml");
    std::fs::read_to_string(path).ok()?.parse().ok()
}

// ---------------------------------------------------------------------------
// The decision
// ---------------------------------------------------------------------------

/// Restores one job's outputs from a remote cache and says whether it did.
///
/// `ox run` passes one; `ox plan` and the MCP server pass none and read only
/// the local cache.
pub type RestoreFromRemote<'a> =
    &'a mut dyn FnMut(&mut CacheStore, &ConcreteJob, &CacheKeyComponents, &[PathBuf]) -> bool;

/// The jobs satisfied by cache and the reason every other job may execute.
pub struct ExecutionPlan {
    /// The jobs the cache answers for: they do not run.
    pub skip_jobs: HashSet<JobId>,
    /// Why each of the other jobs would run.
    pub run_reasons: HashMap<JobId, RunReason>,
    /// What each cache hit was keyed on, for the audit trail (#12). Only
    /// hits appear here: a job that runs is keyed again by the scheduler.
    pub provenance: HashMap<String, ox_state::db::JobProvenance>,
}

/// Determine which jobs would execute for the current filesystem and cache.
///
/// This is the single selection pass used by `ox plan`, `ox run` and the MCP
/// server. Invariant: with the same tree and cache settings, plan reports an
/// upper bound of what run executes. A stale job selects its downstream
/// consumers as UpstreamRebuilt because planning cannot know the produced
/// bytes. At runtime, bytes matching hashes recorded under the same cache key
/// let consumers pass their normal cache check. A changed producer key still
/// forces consumers, even when the produced bytes are identical.
pub fn determine_execution(
    job_graph: &JobGraph,
    cache_enabled: bool,
    validation: CacheValidation,
    mut store: Option<&mut CacheStore>,
    mut restore: Option<RestoreFromRemote<'_>>,
) -> ExecutionPlan {
    let mut skip_jobs = HashSet::new();
    let mut run_reasons = HashMap::new();
    let mut provenance = HashMap::new();

    if !cache_enabled {
        for job_id in job_graph.job_ids() {
            run_reasons.insert(job_id.clone(), RunReason::CacheDisabled);
        }
        return ExecutionPlan {
            skip_jobs,
            run_reasons,
            provenance,
        };
    }

    let mut stale_jobs = HashSet::new();
    if let Ok(topo) = job_graph.topological_order() {
        for job_id in topo {
            if stale_jobs.contains(job_id) {
                run_reasons.insert(job_id.clone(), RunReason::UpstreamRebuilt);
                for downstream in job_graph.downstream(job_id) {
                    stale_jobs.insert(downstream.clone());
                }
                continue;
            }

            let mut is_hit = false;
            if let Some(job) = job_graph.get_job(job_id) {
                let output_paths = output_file_paths(job);
                let output_refs: Vec<&Path> = output_paths.iter().map(|p| p.as_path()).collect();

                if output_paths.is_empty() {
                    run_reasons.insert(job_id.clone(), RunReason::NotCacheable);
                } else if validation == CacheValidation::Mtime {
                    let input_paths = input_file_paths(job);
                    let input_refs: Vec<&Path> = input_paths.iter().map(|p| p.as_path()).collect();
                    match CacheStore::check_mtime_stateless(&input_refs, &output_refs) {
                        Ok(CacheHitStatus::Hit) => {
                            is_hit = true;
                            skip_jobs.insert(job_id.clone());
                        }
                        Ok(CacheHitStatus::Mismatch { path }) => {
                            run_reasons.insert(job_id.clone(), RunReason::OutputStale { path });
                        }
                        Ok(CacheHitStatus::OutputMissing { path }) => {
                            run_reasons.insert(job_id.clone(), RunReason::OutputMissing { path });
                        }
                        Ok(CacheHitStatus::Miss) | Err(_) => {
                            run_reasons.insert(job_id.clone(), RunReason::CacheMiss);
                        }
                    }
                } else if let Some(cache_store) = store.as_deref_mut() {
                    if let Some(components) =
                        job_cache_key_with_components(job, Some(&mut *cache_store))
                    {
                        let cache_key = components.cache_key.clone();
                        let status = if let Some(restore) = restore.as_mut() {
                            if restore(cache_store, job, &components, &output_paths) {
                                CacheHitStatus::Hit
                            } else {
                                cache_store
                                    .check_cached(&cache_key, &output_refs)
                                    .unwrap_or(CacheHitStatus::Miss)
                            }
                        } else {
                            cache_store
                                .check_cached(&cache_key, &output_refs)
                                .unwrap_or(CacheHitStatus::Miss)
                        };
                        match status {
                            CacheHitStatus::Hit => {
                                is_hit = true;
                                skip_jobs.insert(job_id.clone());
                                let entry = cache_store.get(&cache_key);
                                provenance.insert(
                                    job_id.as_str().to_string(),
                                    job_provenance(
                                        job,
                                        &components,
                                        entry.as_ref().map(|e| &e.output_hashes),
                                    ),
                                );
                            }
                            CacheHitStatus::Mismatch { path } => {
                                run_reasons.insert(job_id.clone(), RunReason::OutputStale { path });
                            }
                            CacheHitStatus::OutputMissing { path } => {
                                run_reasons
                                    .insert(job_id.clone(), RunReason::OutputMissing { path });
                            }
                            CacheHitStatus::Miss => {
                                run_reasons.insert(job_id.clone(), RunReason::CacheMiss);
                            }
                        }
                    } else {
                        run_reasons.insert(job_id.clone(), RunReason::NotCacheable);
                    }
                } else {
                    run_reasons.insert(job_id.clone(), RunReason::CacheMiss);
                }
            }

            if !is_hit {
                for downstream in job_graph.downstream(job_id) {
                    stale_jobs.insert(downstream.clone());
                }
            }
        }
    }

    ExecutionPlan {
        skip_jobs,
        run_reasons,
        provenance,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use ox_core::model::{EnvSpec, ResourceValue, RuleName};

    fn make_job(execution: ExecutionBlock) -> ConcreteJob {
        ConcreteJob {
            resume: None,
            id: JobId("job-1".into()),
            rule: RuleName("test".into()),
            wildcards: Default::default(),
            tags: Default::default(),
            inputs: vec![],
            outputs: vec![],
            execution,
            resources: Default::default(),
            env: Default::default(),
            environment: None,
            error_strategy: Default::default(),
            timeout: None,
            executor: None,
            priority: None,
            benchmark: None,
            params: Default::default(),
            param_files: Vec::new(),
            log: Default::default(),
            shell_executable: None,
            clean_outputs: Default::default(),
            platform_scope: Default::default(),
            reproducibility: Default::default(),
        }
    }

    /// `resume` says how a job is run, not what it computes: a rule that
    /// gains one keeps its cache entries (#72).
    #[test]
    fn resume_is_not_part_of_what_a_job_computes() {
        let job = make_job(ExecutionBlock::Shell {
            command: "true".into(),
        });
        let without = job_definition(&job);
        let with = job_definition(&ConcreteJob {
            resume: Some(ox_core::model::Resume {
                attempts: 4,
                notice: std::time::Duration::from_secs(600),
            }),
            ..job
        });
        assert_eq!(without, with);
    }

    /// Up to #73 a `uv`, `nix` or `apptainer` job ran outside the environment
    /// its rule declared and was deliberately not cached. Its script enters it
    /// now, so its definition says so: the record such a job left behind under
    /// the previous version no longer matches, and the job runs again instead
    /// of being cached under a key that names an environment it never entered.
    /// Every other job's definition is the one it had.
    #[test]
    fn only_a_job_that_now_enters_its_environment_has_a_new_definition() {
        let mut job = make_job(ExecutionBlock::Shell {
            command: "true".into(),
        });
        // The definition as it was computed before this change.
        let before = |job: &ConcreteJob| {
            let (_, _, _, job_spec_hash) = job_spec_parts(job);
            let mut hasher = blake3::Hasher::new();
            update_field(&mut hasher, "spec", job_spec_hash.as_bytes());
            let mut inputs = input_file_paths(job);
            inputs.extend(job.param_files.iter().cloned());
            if let ExecutionBlock::Script { path, .. } = &job.execution {
                inputs.push(path.clone());
            }
            for (field, paths) in [("input", inputs), ("output", output_file_paths(job))] {
                for path in paths {
                    update_field(&mut hasher, field, path.to_string_lossy().as_bytes());
                }
            }
            hasher.finalize().to_hex().to_string()
        };
        for environment in [
            None,
            Some(EnvSpec::System),
            Some(EnvSpec::Conda { env: "ml".into() }),
            Some(EnvSpec::Docker {
                image: "alpine".into(),
            }),
        ] {
            job.environment = environment.clone();
            assert_eq!(job_definition(&job), before(&job), "{environment:?}");
        }
        for environment in [
            EnvSpec::Uv {
                project: Some("pyproject.toml".into()),
                requirements: None,
            },
            EnvSpec::Nix {
                expr: ".#default".into(),
            },
            EnvSpec::Apptainer {
                image: "img.sif".into(),
            },
        ] {
            job.environment = Some(environment.clone());
            assert_ne!(job_definition(&job), before(&job), "{environment:?}");
        }
    }

    /// Audit B2 — editing a script file must change the cache key, even
    /// though the execution block (which only carries the path) is
    /// unchanged.
    #[test]
    fn script_content_changes_cache_key() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("script.py");
        std::fs::write(&script, "print('v1')").unwrap();

        let job = make_job(ExecutionBlock::Script {
            path: script.clone(),
            lang: Some("python".into()),
        });

        let k1 = job_cache_key(&job, None).expect("key with existing script");
        std::fs::write(&script, "print('v2')").unwrap();
        let k2 = job_cache_key(&job, None).expect("key after script edit");

        assert_ne!(k1, k2, "script content must enter the cache key");
    }

    /// A script-mode job whose script file is missing has no cache key
    /// (it can never be a cache hit).
    #[test]
    fn missing_script_yields_no_key() {
        let job = make_job(ExecutionBlock::Script {
            path: PathBuf::from("/nonexistent/script.py"),
            lang: None,
        });
        assert_eq!(job_cache_key(&job, None), None);
    }

    /// Resource declarations do not contribute to concrete job identity.
    #[test]
    fn resource_declarations_do_not_change_concrete_job_cache_key() {
        let mut job = make_job(ExecutionBlock::Shell {
            command: "echo resource-stable".into(),
        });
        job.resources = BTreeMap::from([
            ("cpus".into(), ResourceValue::Int(4)),
            ("mem_gb".into(), ResourceValue::Int(16)),
            ("metal".into(), ResourceValue::Float(0.5.into())),
        ]);

        // Compare distinct declarations on the same platform, not a golden hash.
        let mut other = job.clone();
        other.resources = BTreeMap::from([
            ("cpu".into(), ResourceValue::Int(1)),
            ("memory".into(), ResourceValue::Str("1GiB".into())),
        ]);
        assert_ne!(job.resources, other.resources);
        let before = job_cache_key(&other, None).unwrap();
        let raw = job.resources.clone();
        let normalized = ox_core::resource::normalize_resources(&job.resources)
            .expect("the declarations above are valid");
        assert!(normalized.cpu.is_some(), "normalization ran");
        let after = job_cache_key(&job, None).unwrap();
        assert_eq!(
            before.as_str(),
            after.as_str(),
            "resource declarations must not contribute to the concrete-job cache key"
        );
        assert_eq!(
            job.resources, raw,
            "normalization must leave the raw declarations untouched"
        );
    }

    /// #70 added `constraint`, `account` and `hint` to the keys a rule may
    /// declare. A rule that names a node feature asks for different hardware,
    /// not for different work: its outputs stay the same, so the key must not
    /// move and a run on another machine must still hit the cache.
    #[test]
    fn a_slurm_constraint_does_not_change_the_cache_key() {
        let plain = make_job(ExecutionBlock::Shell {
            command: "echo constrained".into(),
        });
        let mut constrained = plain.clone();
        constrained.resources = BTreeMap::from([
            ("cpu".into(), ResourceValue::Int(24)),
            ("constraint".into(), ResourceValue::Str("h100".into())),
            ("account".into(), ResourceValue::Str("abc@h100".into())),
            ("hint".into(), ResourceValue::Str("nomultithread".into())),
        ]);
        assert_ne!(plain.resources, constrained.resources);
        assert_eq!(
            job_cache_key(&plain, None).unwrap().as_str(),
            job_cache_key(&constrained, None).unwrap().as_str(),
            "a SLURM constraint, account or hint must not contribute to the cache key"
        );
    }

    #[test]
    fn declared_environment_changes_cache_key_only_when_present() {
        let legacy = make_job(ExecutionBlock::Shell {
            command: "echo stable".into(),
        });
        let explicitly_empty = legacy.clone();
        let rule_source = execution_source(&legacy);
        let platform = current_platform();
        let pre_feature_key = compute_cache_key(&CacheKeySpec {
            rule_source: &rule_source,
            inputs: &[],
            params_hash: None,
            env_hash: None,
            shell_executable: None,
            clean_outputs: legacy.clean_outputs,
            platform_scope: legacy.platform_scope,
            platform: &platform,
        });
        assert_eq!(
            job_cache_key(&legacy, None),
            Some(pre_feature_key),
            "an empty declared environment contributes no cache-key bytes"
        );
        assert_eq!(
            job_cache_key(&legacy, None),
            job_cache_key(&explicitly_empty, None)
        );

        let mut first = legacy.clone();
        first.env.insert("MODE".into(), "one".into());
        let mut second = legacy;
        second.env.insert("MODE".into(), "two".into());
        assert_ne!(job_cache_key(&first, None), job_cache_key(&second, None));
    }

    #[test]
    fn threads_alias_fix_has_narrow_and_stable_cache_effect() {
        let cpu_before = make_job(ExecutionBlock::Shell {
            command: "echo --threads 2".into(),
        });
        let cpu_after = cpu_before.clone();
        assert_eq!(
            job_cache_key(&cpu_before, None),
            job_cache_key(&cpu_after, None),
            "the existing cpu spelling must preserve its cache identity"
        );

        let cpus_before = make_job(ExecutionBlock::Shell {
            command: "echo --threads {threads}".into(),
        });
        let cpus_after = make_job(ExecutionBlock::Shell {
            command: "echo --threads 2".into(),
        });
        let old_key = job_cache_key(&cpus_before, None);
        let new_key = job_cache_key(&cpus_after, None);
        assert_ne!(
            old_key, new_key,
            "fixing cpus interpolation must rerun once"
        );
        assert_eq!(
            new_key,
            job_cache_key(&cpus_after, None),
            "the corrected key must be stable across runs"
        );
    }

    #[test]
    fn clean_outputs_changes_cache_key_and_job_spec_hash() {
        use ox_core::model::CleanOutputs;
        let mut job = make_job(ExecutionBlock::Shell {
            command: "true".into(),
        });
        let mut keys = std::collections::HashSet::new();
        let mut specs = std::collections::HashSet::new();
        for policy in [
            CleanOutputs::Always,
            CleanOutputs::OnFailure,
            CleanOutputs::Never,
        ] {
            job.clean_outputs = policy;
            let components = job_cache_key_with_components(&job, None).unwrap();
            assert!(keys.insert(components.cache_key));
            assert!(specs.insert(components.job_spec_hash));
        }
    }

    /// Audit H5 — the shell executable must enter the cache key: the same
    /// command under /bin/bash and /bin/zsh can behave differently.
    #[test]
    fn shell_executable_changes_cache_key() {
        let mut j1 = make_job(ExecutionBlock::Shell {
            command: "echo hello".into(),
        });
        let mut j2 = j1.clone();
        j1.shell_executable = None;
        j2.shell_executable = Some("/bin/zsh".into());

        let k1 = job_cache_key(&j1, None).unwrap();
        let k2 = job_cache_key(&j2, None).unwrap();
        assert_ne!(k1, k2, "shell executable must enter the cache key");
    }

    /// Audit H4 — editing the environment file's content (not its path)
    /// must change the cache key.
    #[test]
    fn env_file_content_changes_cache_key() {
        let dir = tempfile::tempdir().unwrap();
        let req = dir.path().join("requirements.txt");
        std::fs::write(&req, "numpy==1.0").unwrap();

        let mut job = make_job(ExecutionBlock::Shell {
            command: "python train.py".into(),
        });
        job.environment = Some(EnvSpec::Uv {
            project: None,
            requirements: Some(req.display().to_string()),
        });

        let k1 = job_cache_key(&job, None).unwrap();
        std::fs::write(&req, "numpy==2.0").unwrap();
        let k2 = job_cache_key(&job, None).unwrap();

        assert_ne!(k1, k2, "env file content must enter the cache key");
    }

    /// The script file appears in the provenance input pairs, bound to
    /// its path.
    #[test]
    fn script_appears_in_provenance_inputs() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("script.py");
        std::fs::write(&script, "print('hi')").unwrap();

        let job = make_job(ExecutionBlock::Script {
            path: script.clone(),
            lang: None,
        });
        let components = job_cache_key_with_components(&job, None).unwrap();
        let normalized_script = std::fs::canonicalize(&script)
            .unwrap()
            .display()
            .to_string();
        assert!(
            components
                .input_hashes
                .iter()
                .any(|(p, _)| p == &normalized_script),
            "script path must appear among provenance inputs"
        );
    }

    /// A pattern between slashes is a regular expression; one slash alone, or
    /// a slash at one end only, is a rule name.
    #[test]
    fn a_rule_selector_needs_both_delimiters_to_be_an_expression() {
        assert!(matches!(
            RuleSelector::parse("/te.t/"),
            Ok(RuleSelector::Pattern(_))
        ));
        for pattern in ["test", "/test", "test/", "/"] {
            assert!(
                matches!(RuleSelector::parse(pattern), Ok(RuleSelector::Name(name)) if name == pattern),
                "{pattern}"
            );
        }
        assert!(RuleSelector::parse("/[/").is_err());
    }
}
