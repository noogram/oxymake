//! `ox serve` — Start server modes (MCP, HTTP, etc.)

use std::path::PathBuf;

use anyhow::{Context, Result, bail};

use ox_mcp::{LogLevel, ServerConfig};

#[derive(clap::Args)]
pub struct ServeArgs {
    /// Start the MCP (Model Context Protocol) server over stdio
    #[arg(long)]
    pub mcp: bool,

    /// Working directory for Oxymakefile resolution
    #[arg(long)]
    pub workdir: Option<String>,

    /// Log level for stderr diagnostics
    #[arg(long, default_value = "info")]
    pub log_level: String,
}

pub fn cmd_serve(args: ServeArgs) -> Result<()> {
    if !args.mcp {
        bail!("ox serve requires --mcp flag. Usage: ox serve --mcp");
    }

    // The jobs a tool inspects carry the paths their rules declare, and the
    // cache key is computed against the directory of the process: a server
    // that stayed elsewhere would answer about other files, or about none.
    // Enter the directory it serves, once, before serving it.
    let workdir = match args.workdir {
        Some(ref p) => {
            let path = PathBuf::from(p);
            std::fs::canonicalize(&path).with_context(|| format!("--workdir {}", path.display()))?
        }
        None => std::env::current_dir()?,
    };
    std::env::set_current_dir(&workdir)
        .with_context(|| format!("cannot enter --workdir {}", workdir.display()))?;
    // `canonicalize` resolves the links of the path it is given; the process
    // directory may still be reported through another one. Serve the
    // directory as the process reads it, so both name the same files.
    let workdir = std::env::current_dir()?;

    let log_level = match args.log_level.as_str() {
        "quiet" | "none" => LogLevel::Quiet,
        "debug" | "trace" => LogLevel::Debug,
        _ => LogLevel::Info,
    };

    let config = ServerConfig { workdir, log_level };

    ox_mcp::run_stdio(config)
}
