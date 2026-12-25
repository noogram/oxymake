//! The lock one `ox` process holds while it submits a graph to SLURM.

use std::fs::{File, OpenOptions, TryLockError};
use std::path::Path;

use anyhow::{Context, Result};

/// Name of the lock file inside `.oxymake/`.
const LOCK_FILE: &str = "slurm-submit.lock";

/// What a process waiting for the lock prints, once.
const WAITING: &str = "Waiting for another 'ox' process to finish submitting to SLURM…";

/// Held while a process decides what to submit to SLURM and submits it.
///
/// Two `ox run --executor slurm` of one project each read `state.db` before
/// the other had recorded a submission, so each submitted the whole graph and
/// two allocations wrote the same outputs. `ox cancel` takes it too: a job
/// submitted while it worked kept the status `cancelled` with nothing able to
/// reach it. The lock belongs to the open file, so the operating system
/// releases it however the process ends.
pub(super) struct SubmitLock {
    /// Closing the file is what releases the lock; nothing reads it.
    _file: File,
}

impl SubmitLock {
    /// Take the lock on `<oxymake_dir>/slurm-submit.lock`, waiting for
    /// whoever holds it and saying so.
    pub(super) fn take(oxymake_dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(oxymake_dir)
            .with_context(|| format!("could not create {}", oxymake_dir.display()))?;
        let path = oxymake_dir.join(LOCK_FILE);
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .with_context(|| format!("could not open {}", path.display()))?;
        // `File::lock` takes an `flock` lock, which a network filesystem may
        // serve for this host only, or not at all. The mount options say
        // which, and the operator can act on an option name.
        let fs = ox_core::filesystem::network_filesystem(&path);
        if let Some(fs) = fs.as_ref() {
            ox_core::filesystem::warn_if_node_local(
                fs,
                &path,
                ox_core::filesystem::LockKind::Flock,
            );
        }
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                eprintln!("{WAITING}");
                file.lock()
                    .with_context(|| format!("could not lock {}", path.display()))?;
            }
            // Without a lock nothing keeps two submissions apart, so refuse
            // rather than submit a graph a second process may submit again.
            Err(TryLockError::Error(e)) => {
                let what = match fs.as_ref() {
                    Some(fs) => ox_core::filesystem::lock_failure_message(
                        fs,
                        &path,
                        ox_core::filesystem::LockKind::Flock,
                    ),
                    None => format!(
                        "{} cannot be locked, so two 'ox' processes could submit the same jobs at once",
                        path.display()
                    ),
                };
                return Err(e).with_context(|| format!("nothing was submitted: {what}"));
            }
        }
        Ok(Self { _file: file })
    }
}
