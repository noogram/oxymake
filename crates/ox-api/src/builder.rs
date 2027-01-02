//! Session builder — fluent API for configuring an OxyMake build session.
//!
//! # Example
//!
//! ```no_run
//! use ox_api::SessionBuilder;
//!
//! let session = SessionBuilder::new("Oxymakefile.toml")
//!     .targets(["results/A.bam", "results/B.bam"])
//!     .config_override("genome", "hg38")
//!     .build()
//!     .unwrap();
//! ```

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use ox_core::job_graph::JobGraph;
use ox_core::resolver::{Config, ResolveRequest};
use ox_format::parse::Workflow;

use crate::error::ApiError;

/// A fully-configured, ready-to-inspect build session.
///
/// Holds the parsed workflow, resolved job graph, and configuration.
/// Use [`SessionBuilder`] to construct one.
pub struct Session {
    /// The original parsed workflow.
    pub workflow: Workflow,
    /// The resolved and dependency-ordered job graph.
    pub job_graph: JobGraph,
    /// Resolver config used to expand wildcards.
    pub config: Config,
    /// The path to the Oxymakefile that was loaded.
    pub file_path: PathBuf,
}

/// Fluent builder for configuring a build session.
pub struct SessionBuilder {
    file_path: PathBuf,
    targets: Vec<String>,
    overrides: BTreeMap<String, String>,
    list_overrides: BTreeMap<String, Vec<String>>,
}

impl SessionBuilder {
    /// Create a builder that will load the given Oxymakefile.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            file_path: path.into(),
            targets: Vec::new(),
            overrides: BTreeMap::new(),
            list_overrides: BTreeMap::new(),
        }
    }

    /// Set explicit build targets (output file paths).
    ///
    /// If not called, targets are inferred from the workflow (the `all` rule
    /// or the first rule's outputs).
    pub fn targets(mut self, targets: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.targets = targets.into_iter().map(Into::into).collect();
        self
    }

    /// Override a scalar config value (e.g. `genome=hg38`).
    pub fn config_override(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.overrides.insert(key.into(), value.into());
        self
    }

    /// Override a list config value (e.g. `samples=["A","B","C"]`).
    pub fn config_list_override(
        mut self,
        key: impl Into<String>,
        values: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.list_overrides
            .insert(key.into(), values.into_iter().map(Into::into).collect());
        self
    }

    /// Parse, validate, resolve, and build the job graph.
    ///
    /// Returns a [`Session`] ready for inspection or execution.
    pub fn build(self) -> Result<Session, ApiError> {
        // 1. Load & parse.
        let mut workflow = load_workflow(&self.file_path)?;

        // 2. Build resolver config from the workflow's [config] section.
        let mut config = ox_format::targets::workflow_config(&workflow);

        // 3. Apply user overrides.
        for (key, value) in &self.overrides {
            config.scalars.insert(key.clone(), value.clone());
            if config.lists.contains_key(key) {
                config.lists.insert(key.clone(), vec![value.clone()]);
            }
        }
        for (key, values) in &self.list_overrides {
            config.lists.insert(key.clone(), values.clone());
        }
        ox_format::targets::resolve_resources(&mut workflow, &config);

        // 4. Validate. A `when` is judged on the configuration above, so a
        // list an override provides is not a mistake (#107).
        let warnings =
            ox_format::guards::check(&workflow, &config, ox_format::guards::MissingList::Refused)?;
        workflow.warnings.extend(warnings);
        ox_format::validate::validate(&workflow).map_err(ApiError::Validation)?;

        // 5. Determine targets — shared implementation with the CLI and
        // MCP surfaces, including {config.X} substitution (H34).
        let targets = ox_format::targets::resolve_targets(&workflow, &config, &self.targets);

        // 6. Discover source files with the shared output/provenance policy.
        let existing_files =
            crate::resolution::discover_source_files(&self.file_path, &workflow, &config, true);

        // 7. Resolve to concrete jobs.
        let request = ResolveRequest {
            targets,
            config: config.clone(),
            existing_files,
        };
        let result = crate::resolution::resolve(&self.file_path, &workflow.rules, &request)?;

        // 8. Build job graph.
        let job_graph = JobGraph::build(result.jobs)?;

        Ok(Session {
            workflow,
            job_graph,
            config,
            file_path: self.file_path,
        })
    }
}

// ---------------------------------------------------------------------------
// Internal helpers (ported from ox-cli common.rs to avoid a dependency on
// ox-cli, which carries clap and other CLI-only deps).
// ---------------------------------------------------------------------------

/// Read and parse an Oxymakefile.
fn load_workflow(path: &Path) -> Result<Workflow, ApiError> {
    let content = std::fs::read_to_string(path).map_err(|e| ApiError::ReadFile {
        path: path.to_path_buf(),
        source: e,
    })?;
    Ok(ox_format::parse::parse_workflow(&content, path)?)
}
