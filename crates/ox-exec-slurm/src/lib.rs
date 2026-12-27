//! # SLURM Executor
//!
//! Submits OxyMake jobs to SLURM clusters. Supports two modes:
//!
//! - **CLI mode** (default): shells out to `sbatch`/`sacct`/`squeue`.
//! - **REST mode**: talks to `slurmrestd` via HTTP/JSON (v0.0.40+).
//!
//! Select REST mode by setting `SlurmConfig::api_url` or passing
//! `--slurm-api http://host:6820` on the command line.
//!
//! ## Architecture
//!
//! - **Job submission**: generates a bash script with `#SBATCH` directives,
//!   submits via `sbatch --parsable` (CLI) or `POST /slurm/v0.0.40/job/submit`
//!   (REST), captures the SLURM job ID.
//! - **Status polling**: adaptive backoff using `sacct`/REST job endpoint
//!   (primary) with `squeue` fallback (CLI only).
//! - **Cancellation**: `scancel` (CLI) or `DELETE /slurm/v0.0.40/job/{id}` (REST).
//!
//! ## State.db locality (ADR-004)
//!
//! `state.db` lives beside the project, on a local disk or on a shared
//! filesystem whose file locks reach every host that opens it; it takes a
//! rollback journal there, since SQLite's WAL does not work on
//! NFS/Lustre/GPFS. Compute nodes access workflow data via shared
//! filesystems but never touch `state.db`.

pub mod error;
pub mod executor;
pub mod job_array;
pub mod job_options;
pub mod job_script;
pub mod job_trace;
pub mod slurm_cli;
pub mod slurm_rest;
pub mod status_parser;
pub mod submission;

pub use error::SlurmError;
pub use executor::{
    DEFAULT_POLL_INTERVAL, JobRecords, POLL_BACKOFF, Recorded, SlurmConfig, SlurmExecutor,
    Submission, SubmissionContext, Turn, never_ran, still_with_slurm,
};
pub use job_array::{Candidate, JobArrayConfig, Task, Unit};
pub use job_options::{ComputedOptions, JobOptions};
pub use slurm_cli::Interruption;
pub use slurm_rest::SlurmRestClient;
pub use submission::SubmissionId;
