//! What a job leaves in its directory for `ox` to read once it has ended.
//!
//! No `ox` process lives while a SLURM job runs, so the job itself records
//! what only it can see: its inputs as it found them, its outputs as it left
//! them, its exit code and its times. A later `ox` command reads the record
//! back to tell whether the outputs still belong to the inputs, and to learn
//! how the job ended when accounting does not say.
//!
//! A file is recognised by its size and modification time, both reported by
//! the filesystem: two observations of one file are compared, never the
//! clocks of two hosts.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use ox_core::model::{ConcreteJob, ExecutionBlock, OutputRef};
use ox_core::output_visibility::output_exists;

use crate::job_script::shell_quote;

/// Written by `ox` at submission.
pub(crate) const SCRIPT: &str = "job.sh";
/// Written by the job: a header line, then one `size mtime path` line per file.
const STARTED: &str = "started";
const ENDED: &str = "ended";
/// The number of the execution running now, written by a job whose rule
/// declares `resume` (#72). `sacct` and `squeue` do not report it, and a job
/// requeued by SLURM alone counts too, so the job itself says.
pub(crate) const ATTEMPT: &str = "attempt";

/// Last line of the script, before the identity of what the job computes.
const DEFINITION: &str = "# ox-definition: ";

/// The directory of one submitted job.
#[derive(Debug, Clone)]
pub struct JobTrace {
    dir: PathBuf,
}

/// The end of a job, as the job recorded it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobEnd {
    pub exit_code: i32,
    /// Seconds since the epoch, on the compute node's clock. The start is the
    /// first one of a job SLURM ran more than once.
    pub started_at: Option<u64>,
    pub ended_at: u64,
    /// Which execution ended, when the job recorded it ([`JobTrace::attempt`]).
    pub attempt: Option<u32>,
}

/// Why the files of a job cannot be taken for what the job read or wrote.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TraceMismatch {
    /// The job was killed first, or was submitted by a version that did not
    /// keep this record.
    #[error("the job left no record of its {0}")]
    Unrecorded(&'static str),
    #[error("{} changed after the job started", .0.display())]
    InputChanged(PathBuf),
    #[error("{} changed after the job ended", .0.display())]
    OutputChanged(PathBuf),
}

impl JobTrace {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    /// The trace of the job whose log is `log_path`: the log is written in
    /// the job's directory, and state.db keeps its path.
    pub fn of_log(log_path: &Path) -> Option<Self> {
        log_path.parent().map(Self::new)
    }

    /// Whether this is the directory of one job: its script is there. The
    /// path of a log also leads to the directory every log of the project ends
    /// in, which belongs to no job.
    pub fn is_job_directory(&self) -> bool {
        self.dir.join(SCRIPT).is_file()
    }

    /// Write the job's script, with the identity of what it computes for a
    /// later run to compare. Returns the script's path.
    pub async fn write_script(
        &self,
        script: &str,
        definition: Option<&str>,
    ) -> io::Result<PathBuf> {
        tokio::fs::create_dir_all(&self.dir).await?;
        let path = self.dir.join(SCRIPT);
        let definition = definition
            .map(|definition| format!("{DEFINITION}{definition}\n"))
            .unwrap_or_default();
        tokio::fs::write(&path, format!("{script}{definition}")).await?;
        Ok(path)
    }

    /// Identity of what the job computes, as given at submission.
    pub fn definition(&self) -> Option<String> {
        let script = self.read(SCRIPT)?;
        let definition = script.lines().next_back()?.strip_prefix(DEFINITION)?;
        Some(definition.into())
    }

    /// Whether the job has started and recorded its inputs.
    pub fn has_started(&self) -> bool {
        self.read(STARTED).is_some()
    }

    /// The end the job recorded, or `None` while it runs and when it was
    /// killed before it could.
    pub fn end(&self) -> Option<JobEnd> {
        let record = self.read(ENDED)?;
        let (exit_code, ended_at) = record.lines().next()?.split_once(' ')?;
        Some(JobEnd {
            exit_code: exit_code.parse().ok()?,
            started_at: self
                .read(STARTED)
                .and_then(|started| started.lines().next()?.parse().ok()),
            ended_at: ended_at.parse().ok()?,
            attempt: self.attempt(),
        })
    }

    /// Which execution of the job is the current one, as the script recorded
    /// it at its first line: 1 for a job SLURM has not requeued. `None` for a
    /// job whose rule does not resume, and for one submitted before #72.
    pub fn attempt(&self) -> Option<u32> {
        self.read(ATTEMPT)?.trim().parse().ok()
    }

    /// Files the job left, among its declared outputs.
    pub fn outputs(&self) -> Vec<String> {
        self.read(ENDED)
            .map(|record| files(&record).map(|(path, _)| path.into()).collect())
            .unwrap_or_default()
    }

    /// Check that the inputs of `job` are still those it found when it first
    /// started.
    pub fn check_inputs(&self, job: &ConcreteJob) -> Result<(), TraceMismatch> {
        let record = self
            .read(STARTED)
            .ok_or(TraceMismatch::Unrecorded("inputs"))?;
        check(&inputs_of(job), &record).map_err(TraceMismatch::InputChanged)
    }

    /// Why this job does not compute what `job` does, `definition` being the
    /// identity of `job`: its rule, or an input, has changed since. A job that
    /// did not record them, or has not started, is taken for the same.
    pub fn changed(&self, job: &ConcreteJob, definition: &str) -> Option<String> {
        if self.definition().is_some_and(|own| own != definition) {
            return Some("its rule has changed since it was submitted".into());
        }
        match self.check_inputs(job) {
            Err(changed @ TraceMismatch::InputChanged(_)) => Some(changed.to_string()),
            _ => None,
        }
    }

    /// Check that the outputs of `job` are still those it left.
    pub fn check_outputs(&self, job: &ConcreteJob) -> Result<(), TraceMismatch> {
        let record = self
            .read(ENDED)
            .ok_or(TraceMismatch::Unrecorded("outputs"))?;
        check(&outputs_of(job), &record).map_err(TraceMismatch::OutputChanged)
    }

    fn read(&self, name: &str) -> Option<String> {
        let path = self.dir.join(name);
        output_exists(&path)
            .then(|| std::fs::read_to_string(&path).ok())
            .flatten()
    }
}

/// Files whose content the command may depend on: those the cache key covers.
fn inputs_of(job: &ConcreteJob) -> Vec<&Path> {
    let script = match &job.execution {
        ExecutionBlock::Script { path, .. } => Some(path.as_path()),
        _ => None,
    };
    job.inputs
        .iter()
        .filter_map(|input| file(&input.reference))
        .chain(job.param_files.iter().map(PathBuf::as_path))
        .chain(script)
        .collect()
}

pub(crate) fn outputs_of(job: &ConcreteJob) -> Vec<&Path> {
    job.outputs
        .iter()
        .filter_map(|output| file(&output.reference))
        .collect()
}

fn file(reference: &OutputRef) -> Option<&Path> {
    match reference {
        OutputRef::File(path) => Some(path),
        _ => None,
    }
}

/// Compare files with a record of them; the first that differs is the error.
fn check(paths: &[&Path], record: &str) -> Result<(), PathBuf> {
    let recorded: HashMap<&str, Fingerprint> = files(record).collect();
    for path in paths {
        let then = recorded.get(path.to_string_lossy().as_ref());
        let now = Fingerprint::of(path);
        if !matches!((then, now), (Some(then), Some(now)) if then.matches(&now)) {
            return Err(path.to_path_buf());
        }
    }
    Ok(())
}

/// The file lines of a record, after its header.
fn files(record: &str) -> impl Iterator<Item = (&str, Fingerprint)> {
    record.lines().skip(1).filter_map(parse_line)
}

/// Size and modification time of a file, links followed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Fingerprint {
    size: u64,
    seconds: u64,
    nanos: u32,
}

impl Fingerprint {
    fn of(path: &Path) -> Option<Self> {
        // On a network filesystem, a file that another host has just written
        // may be found only after a look at its directory.
        let metadata = match std::fs::metadata(path) {
            Err(_) if output_exists(path) => std::fs::metadata(path),
            metadata => metadata,
        }
        .ok()?;
        let modified = metadata.modified().ok()?.duration_since(UNIX_EPOCH).ok()?;
        Some(Self {
            size: metadata.len(),
            seconds: modified.as_secs(),
            nanos: modified.subsec_nanos(),
        })
    }

    /// Two readings of one file match when their times differ by less than a
    /// microsecond. The Rust coreutils `stat` of Ubuntu 26.04 prints `%.9Y`
    /// through a double, so its nanoseconds differ from the real ones by up to
    /// 238 ns and the rounding can land in the next second; the times are
    /// therefore compared whole, seconds and nanoseconds together. Lustre keeps
    /// whole seconds, and the host that wrote a file may still report the
    /// fraction the others do not see.
    fn matches(&self, other: &Self) -> bool {
        if self.size != other.size {
            return false;
        }
        let whole = |fingerprint: &Self| {
            u128::from(fingerprint.seconds) * 1_000_000_000 + u128::from(fingerprint.nanos)
        };
        whole(self).abs_diff(whole(other)) < 1_000
            || (self.seconds == other.seconds && (self.nanos == 0 || other.nanos == 0))
    }
}

/// `size seconds.fraction path`
fn parse_line(line: &str) -> Option<(&str, Fingerprint)> {
    let mut fields = line.splitn(3, ' ');
    let size = fields.next()?.parse().ok()?;
    let (seconds, fraction) = {
        let time = fields.next()?;
        time.split_once('.').unwrap_or((time, "0"))
    };
    let fingerprint = Fingerprint {
        size,
        seconds: seconds.parse().ok()?,
        nanos: format!("{fraction:0<9}").parse().ok()?,
    };
    Some((fields.next()?, fingerprint))
}

/// Shell lines that record the inputs of `job` in `job_dir`. They belong after
/// the script has entered the workflow directory.
pub(crate) fn record_start(job: &ConcreteJob, job_dir: &Path) -> String {
    let job_dir = shell_quote(&job_dir.display().to_string());
    let inputs = quoted(&inputs_of(job));
    format!(
        r#"ox_dir={job_dir}
if stat --version > /dev/null 2>&1; then
    ox_stat() {{ printf '%s\0' "$@" | LC_ALL=C xargs -0 stat -L --printf '%s %.9Y %n\n'; }}
else
    ox_stat() {{ printf '%s\0' "$@" | LC_ALL=C xargs -0 stat -L -f '%z %Fm %N'; }}
fi
rm -f "$ox_dir/{ENDED}"
# A requeued job keeps the record of its first start: what it resumes was
# computed from those files.
if [ ! -e "$ox_dir/{STARTED}" ]; then
    {{ date +%s; ox_stat {inputs}; }} > "$ox_dir/{STARTED}.part" 2> /dev/null || true
    mv -f "$ox_dir/{STARTED}.part" "$ox_dir/{STARTED}" 2> /dev/null || true
fi
"#
    )
}

/// Shell lines that check the outputs of `job`, then record them and its exit
/// code, which the script has in `$ox_status`.
pub(crate) fn record_end(job: &ConcreteJob) -> String {
    let outputs = quoted(&outputs_of(job));
    let check = if outputs.is_empty() {
        String::new()
    } else {
        format!(
            r#"# Without a declared output the job has failed, as it has in a local run: SLURM,
# which knows only the exit code, must not start the jobs that need the file.
if [ "$ox_status" -eq 0 ]; then
    for ox_output in {outputs}; do
        # Reading the directory makes an NFS client look for the file again.
        [ -e "$ox_output" ] || ls "$(dirname -- "$ox_output")" > /dev/null 2>&1 || true
        [ -e "$ox_output" ] || {{ echo "ox: output not produced: $ox_output" >&2; ox_status=1; }}
    done
fi
"#
        )
    };
    format!(
        r#"{check}{{ echo "$ox_status $(date +%s)"; ox_stat {outputs}; }} > "$ox_dir/{ENDED}.part" 2> /dev/null || true
mv -f "$ox_dir/{ENDED}.part" "$ox_dir/{ENDED}" 2> /dev/null || true
"#
    )
}

pub(crate) fn quoted(paths: &[&Path]) -> String {
    paths
        .iter()
        .map(|path| shell_quote(&path.to_string_lossy()))
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fingerprint(size: u64, seconds: u64, nanos: u32) -> Fingerprint {
        Fingerprint {
            size,
            seconds,
            nanos,
        }
    }

    #[test]
    fn a_line_carries_size_time_and_a_path_with_spaces() {
        assert_eq!(
            parse_line("12 1798114475.214352721 data/in a.csv"),
            Some(("data/in a.csv", fingerprint(12, 1_798_114_475, 214_352_721)))
        );
        assert_eq!(
            parse_line("12 1798114475 in.csv"),
            Some(("in.csv", fingerprint(12, 1_798_114_475, 0)))
        );
        for line in ["", "12", "12 1798114475", "x 1 in.csv", "12 , in.csv"] {
            assert_eq!(parse_line(line), None, "{line:?}");
        }
    }

    #[test]
    fn whole_seconds_match_a_time_with_a_fraction() {
        let exact = fingerprint(12, 100, 500);
        assert!(exact.matches(&fingerprint(12, 100, 500)));
        assert!(exact.matches(&fingerprint(12, 100, 0)));
        // A nanosecond apart is within the tolerance a rounded `stat` needs.
        assert!(exact.matches(&fingerprint(12, 100, 501)));
        assert!(!exact.matches(&fingerprint(12, 101, 500)));
        assert!(!exact.matches(&fingerprint(13, 100, 500)));
    }

    /// Each pair is one file read twice in an Ubuntu 26.04 container: what
    /// `stat -L --printf '%s %.9Y %n'` printed, and the `st_mtime_ns` of the
    /// same file. There the printed time was 67 ns above the real one, then
    /// 90 ns below it.
    #[test]
    fn a_printed_time_matches_the_exact_one_it_rounds() {
        let printed = fingerprint(3, 1_798_128_952, 758_014_400);
        assert!(printed.matches(&fingerprint(3, 1_798_128_952, 758_014_333)));
        let printed = fingerprint(12, 1_798_128_913, 44_149_900);
        assert!(printed.matches(&fingerprint(12, 1_798_128_913, 44_149_990)));
    }

    /// Rounding carried the printed time into the next second: the same
    /// container printed 1798114476.000000000 for a file whose `st_mtime_ns`
    /// ended in 999999900.
    #[test]
    fn a_time_rounded_into_the_next_second_still_matches() {
        let printed = fingerprint(12, 1_798_114_476, 0);
        let exact = fingerprint(12, 1_798_114_475, 999_999_900);
        assert!(printed.matches(&exact));
        assert!(exact.matches(&printed));
    }

    #[test]
    fn a_file_rewritten_a_millisecond_later_does_not_match() {
        let before = fingerprint(4, 1_798_114_475, 123_456_000);
        assert!(!before.matches(&fingerprint(4, 1_798_114_475, 124_456_000)));
        let before = fingerprint(4, 1_798_114_475, 999_500_000);
        assert!(!before.matches(&fingerprint(4, 1_798_114_476, 500_000)));
    }
}
