//! Error types for the SLURM executor.

/// Errors that can occur during SLURM job submission, polling, or cancellation.
#[derive(Debug, thiserror::Error)]
pub enum SlurmError {
    /// `sbatch` command failed or returned unexpected output.
    #[error("sbatch submission failed: {0}")]
    SubmitFailed(String),

    /// The user stopped the run between two submissions.
    #[error("interrupted")]
    Interrupted,

    /// `scancel` refused to cancel a job.
    #[error("scancel failed: {0}")]
    CancelFailed(String),

    /// SLURM job not found in `sacct` or `squeue` output.
    #[error("SLURM job {slurm_job_id} not found")]
    JobNotFound {
        slurm_job_id: crate::submission::SubmissionId,
    },

    /// Failed to parse output from `sacct`, `squeue`, or `sinfo`.
    #[error("failed to parse SLURM output: {0}")]
    ParseError(String),

    /// Cannot reach the SLURM controller (slurmctld).
    #[error("SLURM cluster unreachable: {0}")]
    ClusterUnreachable(String),

    /// Mutually exclusive resources specified (e.g., both `mem` and `mem_per_cpu`).
    #[error("resource conflict: {0}")]
    ResourceConflict(String),

    /// A SLURM option whose value cannot be read, or cannot be sent on the
    /// path this run uses.
    #[error("invalid SLURM option: {0}")]
    InvalidOption(String),

    /// A `call` rule: only the local executor and Ray can call its function.
    #[error(
        "a SLURM job cannot run a `call` rule; write it with `script` or `run`, or give it \
         `executor = \"local\"`"
    )]
    CallRule,

    /// A compute node failed during job execution.
    #[error("node failure on {node}: SLURM job {slurm_job_id}")]
    NodeFail {
        node: String,
        slurm_job_id: crate::submission::SubmissionId,
    },

    /// Job exceeded its time limit.
    #[error("SLURM job timed out after {timeout_secs}s")]
    Timeout { timeout_secs: u64 },

    /// OxyMake job ID not found in the executor's tracking map.
    #[error("job {job_id} not tracked by SLURM executor")]
    JobNotTracked { job_id: String },

    /// slurmrestd returned a non-success HTTP status.
    #[error("slurmrestd API error (HTTP {status}): {body}")]
    ApiError { status: u16, body: String },

    /// I/O error (file creation, process spawning, etc.).
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
}
