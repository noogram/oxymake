//! CLI command implementations.
//!
//! Each subcommand has its own module with argument definitions and execution logic.
//! Stub commands are grouped together in the `stubs` module.

mod cache_export;
mod cache_import;
mod cancel;
mod check_consistency;
mod clean;
mod common;
mod dag;
mod dashboard;
mod environments;
mod execution_plan;
mod explain;
mod export;
mod gate;
mod guide;
mod history;
mod init;
mod invalidate;
mod lint;
mod lock;
mod logo;
mod logs;
mod plan;
mod query;
mod ray_records;
mod ray_remote;
mod remote_cache;
mod remote_follow;
mod resume;
mod run;
mod serve;
mod slurm_records;
mod snapshot;
mod status;
mod stubs;
mod submit_lock;
mod subscribe;
mod test;
mod translate;

#[derive(Debug)]
pub(crate) struct ReportedError;

impl std::fmt::Display for ReportedError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("diagnostic already reported")
    }
}

impl std::error::Error for ReportedError {}

pub(crate) fn selector_error(code: &str, selector: &str, reason: Option<&str>) -> anyhow::Error {
    let mut error = serde_json::json!({
        "code": code,
        "selector": selector,
    });
    if let Some(reason) = reason {
        error["reason"] = reason.into();
    }
    eprintln!("{}", serde_json::json!({ "error": error }));
    ReportedError.into()
}

pub(crate) fn exact_run_exists(db: &ox_state::db::StateDb, selector: &str) -> anyhow::Result<bool> {
    Ok(db.list_runs()?.iter().any(|run| run.id == selector))
}

pub use cache_export::{CacheExportArgs, cmd_cache_export};
pub use cache_import::{CacheImportArgs, cmd_cache_import};
pub use cancel::{CancelArgs, cmd_cancel};
pub use check_consistency::{CheckConsistencyArgs, cmd_check_consistency};
pub use clean::{CleanArgs, cmd_clean};
pub use dag::{DagArgs, cmd_dag};
pub use dashboard::{DashboardArgs, cmd_dashboard};
pub use explain::{ExplainArgs, cmd_explain};
pub use export::{ExportArgs, cmd_export};
pub use gate::{GateArgs, cmd_gate};
pub use guide::{HANDBOOK, cmd_guide};
pub use history::{HistoryArgs, cmd_history};
pub use init::{InitArgs, cmd_init};
pub use invalidate::{InvalidateArgs, cmd_invalidate};
pub use lint::{LintArgs, cmd_lint};
pub use lock::{LockArgs, cmd_lock};
pub use logo::cmd_logo;
pub use logs::{LogsArgs, cmd_logs};
pub use plan::{PlanArgs, cmd_plan};
pub use query::{QueryArgs, cmd_query};
pub use run::{RunArgs, cmd_run};
pub use serve::{ServeArgs, cmd_serve};
pub use snapshot::{SnapshotArgs, cmd_snapshot};
pub use status::{StatusArgs, cmd_status};
pub use stubs::{TopArgs, cmd_top};
pub use subscribe::{SubscribeArgs, cmd_subscribe};
pub use test::{TestArgs, cmd_test};
pub use translate::{TranslateArgs, cmd_translate};

mod migrate;
pub use migrate::{MigrateArgs, cmd_migrate};
