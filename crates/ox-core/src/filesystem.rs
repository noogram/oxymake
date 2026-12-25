//! What kind of filesystem a path lives on, and what that implies for SQLite.
//!
//! On an HPC site the project directory — and with it `.oxymake` — lives on
//! shared storage seen from several login nodes. SQLite's write-ahead log
//! shares memory between the processes that open a database, which a network
//! filesystem does not provide between hosts, so SQLite documents WAL as
//! unsupported there. [`journal_for_path`] picks the rollback journal on such
//! a filesystem and WAL everywhere else; `OX_SQLITE_JOURNAL` overrides the
//! choice.
//!
//! The same mount options decide whether file locks work at all. Without
//! them two processes cannot share a database, or a submission lock, on any
//! journal; when locks stop at the node, two hosts do not see each other's
//! locks. [`NetworkFilesystem::lock_scope`] reads the options,
//! [`lock_failure_message`] and [`node_local_lock_warning`] turn the answer
//! into something an operator can act on.
//!
//! ```
//! use std::path::Path;
//! use ox_core::filesystem::{parse_mountinfo, LockKind, LockScope};
//!
//! let mountinfo = "996 21 924:600476 / /scratch rw shared:532 \
//!                  - lustre 10.0.0.1@o2ib2:/fswork rw,flock,lazystatfs\n";
//! let fs = parse_mountinfo(mountinfo, Path::new("/scratch/p/.oxymake/state.db")).unwrap();
//! assert_eq!(fs.kind, "lustre");
//! assert_eq!(fs.lock_scope(LockKind::Fcntl), LockScope::Shared);
//! ```

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// Name of the variable that forces the SQLite journal mode.
pub const JOURNAL_ENV: &str = "OX_SQLITE_JOURNAL";

/// Filesystem types that are served over a network, so that a database on
/// one of them is reachable from more than one host.
///
/// These are the names the **Linux** kernel writes in
/// `/proc/self/mountinfo`; macOS spells several of them differently
/// (`smbfs`, `afpfs`) and does not need the list at all, because `statfs`
/// states outright whether the mount is local.
///
/// Anything absent from this list is treated as local on Linux, which is
/// what every release before this one assumed everywhere.
const NETWORK_FILESYSTEMS: &[&str] = &[
    "nfs", "nfs4", "lustre", "gpfs", "cifs", "smb3", "beegfs", "ceph", "afs", "panfs", "9p",
];

/// A network filesystem a path lives on, as its mount declares it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NetworkFilesystem {
    /// Filesystem type, lowercase, as the kernel names it (`lustre`, `nfs4`).
    pub kind: String,
    /// Mount point the path resolved to.
    pub mount_point: PathBuf,
    /// Mount options, per-mount and superblock options together
    /// (`rw`, `flock`, `local_lock=posix`, …). Empty when unknown.
    pub options: Vec<String>,
}

/// Which locking call a caller relies on.
///
/// SQLite takes `fcntl` byte-range locks; [`std::fs::File::lock`], which the
/// SLURM submission lock uses, takes `flock`. A mount can serve one and not
/// the other, so the question has to name which.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockKind {
    /// `fcntl` byte-range locks — what SQLite uses.
    Fcntl,
    /// `flock` whole-file locks — what `File::lock` uses.
    Flock,
}

/// How far a lock taken on a filesystem reaches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockScope {
    /// Every host that mounts the filesystem sees the lock.
    Shared,
    /// The lock stays on this node; another host does not see it.
    NodeLocal,
    /// The filesystem serves no lock of this kind at all.
    Absent,
    /// The mount options do not say.
    Unknown,
}

/// Which journal a SQLite database must use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JournalMode {
    /// Write-ahead log: concurrent readers and one writer, shared memory
    /// between the processes of one host.
    Wal,
    /// Rollback journal (`DELETE`): no shared memory, so it works between
    /// hosts as long as file locks do.
    Rollback,
}

impl JournalMode {
    /// The value `PRAGMA journal_mode` takes for this mode.
    pub fn pragma_value(self) -> &'static str {
        match self {
            Self::Wal => "WAL",
            Self::Rollback => "DELETE",
        }
    }

    /// Read what `PRAGMA journal_mode` reported, whatever its case.
    ///
    /// Every durable rollback journal (`delete`, `truncate`, `persist`)
    /// counts as [`Self::Rollback`]: none of them needs shared memory, so
    /// none has to be converted. `memory` and `off` keep no journal a crash
    /// can be rolled back from, so they are not one of these modes and are
    /// converted like WAL.
    pub fn from_pragma(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "wal" => Some(Self::Wal),
            "delete" | "truncate" | "persist" => Some(Self::Rollback),
            _ => None,
        }
    }
}

/// `OX_SQLITE_JOURNAL` held something other than `wal` or `rollback`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{JOURNAL_ENV} must be 'wal' or 'rollback', not {value:?}")]
pub struct JournalOverrideError {
    /// The value that was set.
    pub value: String,
}

impl NetworkFilesystem {
    /// Whether the mount carries `name` as a bare option (`flock`, `nolock`).
    ///
    /// Whole options only: a mount with `localflock` does not carry `flock`.
    pub fn has_option(&self, name: &str) -> bool {
        self.options.iter().any(|opt| opt == name)
    }

    /// The value of `name=…`, when the mount carries it.
    pub fn option_value(&self, name: &str) -> Option<&str> {
        self.options
            .iter()
            .find_map(|opt| opt.strip_prefix(name)?.strip_prefix('='))
    }

    /// How far a `kind` lock taken on this filesystem reaches.
    ///
    /// Lustre serves locks only when mounted with `flock`, and keeps them on
    /// the node with `localflock`; both options cover `fcntl` and `flock`
    /// alike. An NFS mount serves both by default and is narrowed by
    /// `nolock` (both), `local_lock=posix` (`fcntl` only),
    /// `local_lock=flock` (`flock` only) and `local_lock=all` (both).
    /// Other filesystems say nothing in their options, so the answer is
    /// [`LockScope::Unknown`] and a failure has to be waited for instead.
    pub fn lock_scope(&self, kind: LockKind) -> LockScope {
        match self.kind.as_str() {
            "lustre" => {
                if self.has_option("localflock") {
                    LockScope::NodeLocal
                } else if self.has_option("flock") {
                    LockScope::Shared
                } else {
                    LockScope::Absent
                }
            }
            "nfs" | "nfs4" => {
                if self.has_option("nolock") {
                    return LockScope::NodeLocal;
                }
                match (self.option_value("local_lock"), kind) {
                    (Some("all"), _) => LockScope::NodeLocal,
                    (Some("posix"), LockKind::Fcntl) => LockScope::NodeLocal,
                    (Some("flock"), LockKind::Flock) => LockScope::NodeLocal,
                    _ => LockScope::Shared,
                }
            }
            _ => LockScope::Unknown,
        }
    }
}

/// What an operator has to ask the site for to get locks on `kind`.
///
/// `nolock` and `local_lock` are not the answer on NFS: with either of them
/// the lock *succeeds*, on this node alone — they explain a warning, not a
/// refusal. A refused lock on NFS is `ENOLCK`, which is the lock service,
/// not a mount option.
fn lock_mount_advice(kind: &str) -> &'static str {
    match kind {
        "lustre" => "ask for it to be mounted with the `flock` option",
        "nfs" | "nfs4" => {
            "ask the site to check that the lock service (`lockd`, `statd`) is running, \
             or to mount it with NFS version 4, which carries its own locks"
        }
        _ => "ask the site how to enable file locks on it",
    }
}

/// What to tell an operator whose filesystem served no lock.
///
/// Names the filesystem, the path and the mount option to ask for.
///
/// ```
/// use std::path::{Path, PathBuf};
/// use ox_core::filesystem::{lock_failure_message, LockKind, NetworkFilesystem};
///
/// let fs = NetworkFilesystem {
///     kind: "lustre".into(),
///     mount_point: PathBuf::from("/scratch"),
///     options: vec!["rw".into()],
/// };
/// let msg = lock_failure_message(&fs, Path::new("/scratch/p/.oxymake/state.db"), LockKind::Fcntl);
/// assert!(msg.contains("lustre"));
/// assert!(msg.contains("flock"));
/// ```
pub fn lock_failure_message(fs: &NetworkFilesystem, path: &Path, kind: LockKind) -> String {
    let call = match kind {
        LockKind::Fcntl => "fcntl",
        LockKind::Flock => "flock",
    };
    format!(
        "{} is on a {} filesystem mounted at {} that serves no {} lock, \
         so two 'ox' processes cannot be kept apart on it — {}",
        path.display(),
        fs.kind,
        fs.mount_point.display(),
        call,
        lock_mount_advice(&fs.kind),
    )
}

/// What to tell an operator whose locks stop at the node.
///
/// A second host does not see them, so only one host may use the project.
pub fn node_local_lock_warning(fs: &NetworkFilesystem, path: &Path, kind: LockKind) -> String {
    let call = match kind {
        LockKind::Fcntl => "fcntl",
        LockKind::Flock => "flock",
    };
    format!(
        "warning: {} is on a {} filesystem whose mount options keep {} locks on this node, \
         so another host would not see them — use one login node for this project",
        path.display(),
        fs.kind,
        call,
    )
}

/// The line `ox run` prints when the databases use the rollback journal, or
/// nothing when they use WAL.
pub fn journal_notice(mode: JournalMode, fs: Option<&NetworkFilesystem>) -> Option<String> {
    if mode == JournalMode::Wal {
        return None;
    }
    Some(match fs {
        Some(fs) => format!(
            "State and cache use SQLite's rollback journal: .oxymake is on a {} filesystem, \
             where SQLite does not support the write-ahead log.",
            fs.kind,
        ),
        None => format!("State and cache use SQLite's rollback journal: {JOURNAL_ENV}=rollback.",),
    })
}

/// What `OX_SQLITE_JOURNAL` forces, when it is set.
pub fn journal_override() -> Result<Option<JournalMode>, JournalOverrideError> {
    let raw = match std::env::var(JOURNAL_ENV) {
        Ok(raw) => raw,
        Err(_) => return Ok(None),
    };
    match raw.trim().to_ascii_lowercase().as_str() {
        "wal" => Ok(Some(JournalMode::Wal)),
        "rollback" => Ok(Some(JournalMode::Rollback)),
        _ => Err(JournalOverrideError { value: raw }),
    }
}

/// Which journal a database at `path` must use, and the network filesystem
/// that decided it.
///
/// `OX_SQLITE_JOURNAL` decides instead when it is set; the filesystem is
/// still reported, because the lock advice depends on it.
pub fn journal_for_path(
    path: &Path,
) -> Result<(JournalMode, Option<NetworkFilesystem>), JournalOverrideError> {
    let fs = network_filesystem(path);
    let mode = journal_override()?.unwrap_or_else(|| journal_for_filesystem(fs.as_ref()));
    Ok((mode, fs))
}

/// Which journal a database on `fs` must use when nothing overrides it: the
/// rollback journal on a network filesystem, WAL on a local one.
pub fn journal_for_filesystem(fs: Option<&NetworkFilesystem>) -> JournalMode {
    match fs {
        Some(_) => JournalMode::Rollback,
        None => JournalMode::Wal,
    }
}

/// How SQLite reported a failure, reduced to what the mount options can
/// explain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqliteFailure {
    /// A lock call the filesystem refused: the extended codes
    /// `SQLITE_IOERR_LOCK`, `_RDLOCK`, `_UNLOCK` and
    /// `_CHECKRESERVEDLOCK`, and nothing else.
    ///
    /// Not plain `SQLITE_IOERR`: SQLite answers a full quota, a stale
    /// handle or a server that went away with `SQLITE_IOERR_WRITE`,
    /// `_READ` or `_FSYNC`, which say nothing about locks.
    LockRefused,
    /// `SQLITE_BUSY` or `SQLITE_LOCKED`.
    Busy,
    /// Anything else, an I/O error on a read or a write included.
    Other,
}

/// Whether a failure is SQLite saying it could not lock the file.
///
/// A refused lock call is one. Busy or locked is ordinary contention — two
/// processes taking turns is what locks are for — unless the mount options
/// say there is no lock to contend for, in which case it is the same failure
/// by another code.
pub fn is_missing_lock_failure(fs: &NetworkFilesystem, failure: SqliteFailure) -> bool {
    match failure {
        SqliteFailure::LockRefused => true,
        SqliteFailure::Busy => fs.lock_scope(LockKind::Fcntl) == LockScope::Absent,
        SqliteFailure::Other => false,
    }
}

/// Say once that `kind` locks on `fs` stay on this node, when they do.
pub fn warn_if_node_local(fs: &NetworkFilesystem, path: &Path, kind: LockKind) {
    if fs.lock_scope(kind) == LockScope::NodeLocal {
        warn_once(&node_local_lock_warning(fs, path, kind));
    }
}

/// What to say when a database has to stay in WAL mode because another
/// process is using it.
///
/// Refusing to open it would stop `ox status` during a run, so the opening
/// carries on and the conversion is tried again next time. Said whatever
/// asked for the rollback journal, the filesystem or the variable: an
/// operator who asked and did not get it has to hear so.
pub fn wal_conversion_blocked_warning(fs: Option<&NetworkFilesystem>, path: &Path) -> String {
    match fs {
        Some(fs) => format!(
            "warning: {} is on a {} filesystem, where SQLite does not support the write-ahead \
             log, but another process is using it in WAL mode — carrying on in WAL; it is \
             converted by the first 'ox' command that opens it alone",
            path.display(),
            fs.kind,
        ),
        None => format!(
            "warning: {} is in WAL mode and another process is using it, so \
             {JOURNAL_ENV}=rollback could not be applied — carrying on in WAL; it is converted \
             by the first 'ox' command that opens it alone",
            path.display(),
        ),
    }
}

/// Messages [`warn_once`] has already printed.
static WARNED: Mutex<Option<HashSet<String>>> = Mutex::new(None);

/// Print `message` on stderr the first time this process is given it.
///
/// `ox top` and the dashboard open the same database again and again; a
/// warning about the filesystem is about the filesystem, not about the
/// opening, so it is printed once.
pub fn warn_once(message: &str) {
    let mut guard = match WARNED.lock() {
        Ok(guard) => guard,
        // A poisoned mutex means another thread panicked while warning;
        // saying it twice is better than not saying it.
        Err(poisoned) => poisoned.into_inner(),
    };
    let seen = guard.get_or_insert_with(HashSet::new);
    if seen.insert(message.to_string()) {
        eprintln!("{message}");
    }
}

/// The network filesystem `path` lives on, or `None` when it is local, of an
/// unrecognised kind, or cannot be determined.
///
/// The path does not have to exist: the nearest existing ancestor answers,
/// which is what a database about to be created needs.
pub fn network_filesystem(path: &Path) -> Option<NetworkFilesystem> {
    mounted_on(&canonical_existing(path)?)
}

/// `path` made absolute and canonical, or its nearest existing ancestor.
fn canonical_existing(path: &Path) -> Option<PathBuf> {
    let absolute = std::path::absolute(path).ok()?;
    let mut candidate = absolute.as_path();
    loop {
        if let Ok(canonical) = candidate.canonicalize() {
            return Some(canonical);
        }
        candidate = candidate.parent()?;
    }
}

#[cfg(target_os = "macos")]
use macos::mounted_on;

#[cfg(not(target_os = "macos"))]
fn mounted_on(path: &Path) -> Option<NetworkFilesystem> {
    parse_mountinfo(&mount_table()?, path)
}

/// The mounts this process sees, or `None` on a system without `/proc`.
#[cfg(not(target_os = "macos"))]
fn mount_table() -> Option<String> {
    // Bytes, not a string: one mount point that is not UTF-8 would make
    // `read_to_string` fail on the whole file and turn the detection off for
    // every path, including the one we are asked about.
    let mountinfo = std::fs::read("/proc/self/mountinfo").ok()?;
    Some(String::from_utf8_lossy(&mountinfo).into_owned())
}

/// macOS has no `/proc`: `statfs` reports whether the mount is local, and
/// which filesystem it is, but not its options.
#[cfg(target_os = "macos")]
mod macos {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::path::{Path, PathBuf};

    use super::NetworkFilesystem;

    pub(super) fn mounted_on(path: &Path) -> Option<NetworkFilesystem> {
        let c_path = CString::new(path.as_os_str().as_bytes()).ok()?;
        let mut buf: libc::statfs = unsafe { std::mem::zeroed() };
        // SAFETY: `c_path` is a NUL-terminated string that outlives the call,
        // and `statfs` only writes the struct it is handed.
        if unsafe { libc::statfs(c_path.as_ptr(), &mut buf) } != 0 {
            return None;
        }
        // `MNT_LOCAL` is declared signed; the flag word is not.
        if buf.f_flags & (libc::MNT_LOCAL as u32) != 0 {
            return None;
        }
        // No name filter here: the flag has already said the mount is not
        // local, and the names macOS uses are not the ones in
        // NETWORK_FILESYSTEMS.
        Some(NetworkFilesystem {
            kind: text(&buf.f_fstypename)?.to_ascii_lowercase(),
            mount_point: PathBuf::from(text(&buf.f_mntonname)?),
            options: Vec::new(),
        })
    }

    /// Read a NUL-terminated field of a `statfs` struct.
    fn text(field: &[libc::c_char]) -> Option<String> {
        let bytes: Vec<u8> = field
            .iter()
            .take_while(|c| **c != 0)
            .map(|c| *c as u8)
            .collect();
        String::from_utf8(bytes).ok()
    }
}

/// The network filesystem `path` lives on according to `mountinfo`, the text
/// of `/proc/self/mountinfo`.
///
/// `path` must be absolute and canonical. The entry that answers is the one
/// whose mount point is the longest prefix of `path`; when several share
/// that mount point, the last one listed, because it is the one mounted over
/// the others.
///
/// Field layout, from `proc(5)`:
///
/// ```text
/// 36 35 98:0 /mnt1 /mnt2 rw,noatime shared:1 - ext3 /dev/root rw,errors=continue
/// id parent dev root point options  optional - type  source    super options
/// ```
///
/// The number of optional fields varies, so the `-` separates them from the
/// rest. Mount points carry `\040` for a space, `\011` for a tab, `\012` for
/// a newline and `\134` for a backslash.
pub fn parse_mountinfo(mountinfo: &str, path: &Path) -> Option<NetworkFilesystem> {
    let mut best: Option<(usize, NetworkFilesystem)> = None;

    for line in mountinfo.lines() {
        let Some(entry) = parse_mountinfo_line(line) else {
            continue;
        };
        if !covers(&entry.mount_point, path) {
            continue;
        }
        let depth = entry.mount_point.as_os_str().len();
        // `>=` keeps the last of several entries on one mount point: a later
        // mount is mounted over an earlier one.
        if best
            .as_ref()
            .is_none_or(|(best_depth, _)| depth >= *best_depth)
        {
            best = Some((depth, entry));
        }
    }

    let (_, entry) = best?;
    NETWORK_FILESYSTEMS
        .contains(&entry.kind.as_str())
        .then_some(entry)
}

/// One line of `/proc/self/mountinfo`, or `None` when it is malformed.
fn parse_mountinfo_line(line: &str) -> Option<NetworkFilesystem> {
    let mut fields = line.split(' ');
    let mount_point = unescape_octal(fields.clone().nth(4)?);
    // Skip id, parent, dev, root, point, then the per-mount options.
    let options = fields.nth(5)?.to_string();
    // Optional fields, terminated by a lone `-`.
    let mut after_separator = fields.skip_while(|field| *field != "-").skip(1);
    let kind = after_separator.next()?.to_ascii_lowercase();
    let _source = after_separator.next()?;
    let super_options = after_separator.next().unwrap_or("");

    let options = options
        .split(',')
        .chain(super_options.split(','))
        .filter(|opt| !opt.is_empty())
        .map(str::to_string)
        .collect();

    Some(NetworkFilesystem {
        kind,
        mount_point: PathBuf::from(mount_point),
        options,
    })
}

/// Whether `mount_point` contains `path`, by whole path components.
fn covers(mount_point: &Path, path: &Path) -> bool {
    path.starts_with(mount_point)
}

/// Replace the octal escapes `/proc/self/mountinfo` writes in a path.
///
/// Byte by byte, because a mount point is bytes: anything that is not an
/// escape is copied as it is, so a multi-byte character survives.
fn unescape_octal(field: &str) -> String {
    let mut out: Vec<u8> = Vec::with_capacity(field.len());
    let mut rest = field.as_bytes();
    while let Some((&byte, tail)) = rest.split_first() {
        // The three bytes after a backslash may be anything, half a character
        // included: this function takes any text, not only what the kernel
        // wrote.
        let code = tail
            .get(..3)
            .filter(|_| byte == b'\\')
            .and_then(|digits| std::str::from_utf8(digits).ok())
            .and_then(|digits| u8::from_str_radix(digits, 8).ok());
        out.push(code.unwrap_or(byte));
        rest = if code.is_some() { &tail[3..] } else { tail };
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The Lustre mount of a login node, as `/proc/self/mountinfo` writes it
    /// (addresses changed).
    const LUSTRE: &str = "996 21 924:600476 / /lustre/fswork rw shared:532 \
         - lustre 10.0.0.1@o2ib2:10.0.0.2@o2ib2:/fswork rw,flock,lazystatfs";

    fn mountinfo(lines: &[&str]) -> String {
        format!("{}\n", lines.join("\n"))
    }

    #[test]
    fn reads_a_lustre_mount_with_its_options() {
        let fs = parse_mountinfo(
            &mountinfo(&[LUSTRE]),
            Path::new("/lustre/fswork/project/.oxymake/state.db"),
        )
        .expect("the path is under the Lustre mount");

        assert_eq!(fs.kind, "lustre");
        assert_eq!(fs.mount_point, PathBuf::from("/lustre/fswork"));
        assert!(fs.has_option("flock"));
        assert!(fs.has_option("lazystatfs"));
        assert_eq!(fs.lock_scope(LockKind::Fcntl), LockScope::Shared);
        assert_eq!(fs.lock_scope(LockKind::Flock), LockScope::Shared);
    }

    #[test]
    fn a_local_mount_is_not_a_network_filesystem() {
        let lines = mountinfo(&["25 1 8:1 / / rw,relatime shared:1 - ext4 /dev/sda1 rw"]);
        assert_eq!(
            parse_mountinfo(&lines, Path::new("/home/u/p/state.db")),
            None
        );
    }

    #[test]
    fn a_sibling_directory_of_the_mount_point_is_not_under_it() {
        // `/lustre/fsworkother` starts with the same letters as the mount
        // point but is not inside it.
        let lines = mountinfo(&[
            "25 1 8:1 / / rw,relatime shared:1 - ext4 /dev/sda1 rw",
            LUSTRE,
        ]);
        assert_eq!(
            parse_mountinfo(&lines, Path::new("/lustre/fsworkother/state.db")),
            None
        );
    }

    #[test]
    fn the_longest_mount_point_answers_for_nested_mounts() {
        let lines = mountinfo(&[
            "25 1 8:1 / / rw,relatime shared:1 - ext4 /dev/sda1 rw",
            LUSTRE,
            "997 996 0:71 / /lustre/fswork/project/local rw - ext4 /dev/sdb1 rw",
            "998 21 0:72 / /lustre rw - ext4 /dev/sdc1 rw",
        ]);

        // Inside the nested local mount: local, even though Lustre is above.
        assert_eq!(
            parse_mountinfo(&lines, Path::new("/lustre/fswork/project/local/state.db")),
            None
        );
        // Beside it: still Lustre.
        let fs = parse_mountinfo(&lines, Path::new("/lustre/fswork/project/state.db")).unwrap();
        assert_eq!(fs.kind, "lustre");
        // Above the Lustre mount: the shorter `/lustre` mount, which is ext4.
        assert_eq!(parse_mountinfo(&lines, Path::new("/lustre/other")), None);
    }

    #[test]
    fn a_bind_mount_is_read_from_its_own_mount_point() {
        // A bind mount repeats the device with a non-`/` root and its own
        // mount point; the mount point is what a path is matched against.
        let lines = mountinfo(&[
            "25 1 8:1 / / rw,relatime shared:1 - ext4 /dev/sda1 rw",
            LUSTRE,
            "999 25 924:600476 /project /work rw shared:533 \
             - lustre 10.0.0.1@o2ib2:10.0.0.2@o2ib2:/fswork rw,flock,lazystatfs",
        ]);

        let fs = parse_mountinfo(&lines, Path::new("/work/.oxymake/state.db")).unwrap();
        assert_eq!(fs.kind, "lustre");
        assert_eq!(fs.mount_point, PathBuf::from("/work"));
    }

    #[test]
    fn a_mount_point_with_a_space_is_unescaped() {
        let lines = mountinfo(&[
            "25 1 8:1 / / rw,relatime shared:1 - ext4 /dev/sda1 rw",
            "996 25 0:50 / /mnt/my\\040share rw - nfs4 server:/export rw,vers=4.2",
        ]);

        let fs = parse_mountinfo(&lines, Path::new("/mnt/my share/.oxymake/state.db")).unwrap();
        assert_eq!(fs.kind, "nfs4");
        assert_eq!(fs.mount_point, PathBuf::from("/mnt/my share"));
    }

    #[test]
    fn a_line_with_several_optional_fields_still_parses() {
        let lines = mountinfo(&[
            "996 21 924:600476 / /scratch rw shared:532 master:7 propagate_from:2 \
             - lustre server:/fs rw,flock",
        ]);
        let fs = parse_mountinfo(&lines, Path::new("/scratch/p")).unwrap();
        assert_eq!(fs.kind, "lustre");
        assert!(fs.has_option("flock"));
    }

    #[test]
    fn lustre_without_flock_serves_no_lock() {
        let lines = mountinfo(&["996 21 924:60 / /scratch rw - lustre server:/fs rw,lazystatfs"]);
        let fs = parse_mountinfo(&lines, Path::new("/scratch/p")).unwrap();
        assert_eq!(fs.lock_scope(LockKind::Fcntl), LockScope::Absent);
        assert_eq!(fs.lock_scope(LockKind::Flock), LockScope::Absent);
    }

    #[test]
    fn lustre_with_localflock_keeps_locks_on_the_node() {
        let lines = mountinfo(&["996 21 924:60 / /scratch rw - lustre server:/fs rw,localflock"]);
        let fs = parse_mountinfo(&lines, Path::new("/scratch/p")).unwrap();
        // `localflock` must not read as `flock`.
        assert!(!fs.has_option("flock"));
        assert_eq!(fs.lock_scope(LockKind::Fcntl), LockScope::NodeLocal);
        assert_eq!(fs.lock_scope(LockKind::Flock), LockScope::NodeLocal);
    }

    #[test]
    fn nfs_local_lock_narrows_one_call_at_a_time() {
        let cases = [
            ("rw,vers=4.2", LockScope::Shared, LockScope::Shared),
            ("rw,local_lock=none", LockScope::Shared, LockScope::Shared),
            (
                "rw,local_lock=posix",
                LockScope::NodeLocal,
                LockScope::Shared,
            ),
            (
                "rw,local_lock=flock",
                LockScope::Shared,
                LockScope::NodeLocal,
            ),
            (
                "rw,local_lock=all",
                LockScope::NodeLocal,
                LockScope::NodeLocal,
            ),
            ("rw,nolock", LockScope::NodeLocal, LockScope::NodeLocal),
        ];
        for (options, fcntl, flock) in cases {
            let line = format!("996 25 0:50 / /mnt/nfs rw - nfs4 server:/export {options}");
            let fs = parse_mountinfo(&mountinfo(&[&line]), Path::new("/mnt/nfs/p")).unwrap();
            assert_eq!(fs.lock_scope(LockKind::Fcntl), fcntl, "fcntl for {options}");
            assert_eq!(fs.lock_scope(LockKind::Flock), flock, "flock for {options}");
        }
    }

    #[test]
    fn an_unlisted_network_filesystem_says_nothing_about_locks() {
        let lines = mountinfo(&["996 25 0:50 / /mnt/g rw - gpfs gpfs_dev rw"]);
        let fs = parse_mountinfo(&lines, Path::new("/mnt/g/p")).unwrap();
        assert_eq!(fs.kind, "gpfs");
        assert_eq!(fs.lock_scope(LockKind::Fcntl), LockScope::Unknown);
    }

    #[test]
    fn a_network_filesystem_takes_the_rollback_journal() {
        let fs = NetworkFilesystem {
            kind: "lustre".into(),
            mount_point: PathBuf::from("/scratch"),
            options: vec!["flock".into()],
        };
        assert_eq!(
            journal_for_filesystem(Some(&fs)),
            JournalMode::Rollback,
            "a network filesystem keeps no shared memory between hosts"
        );
        assert_eq!(journal_for_filesystem(None), JournalMode::Wal);
    }

    #[test]
    fn pragma_values_round_trip() {
        assert_eq!(JournalMode::Wal.pragma_value(), "WAL");
        assert_eq!(JournalMode::Rollback.pragma_value(), "DELETE");
        assert_eq!(JournalMode::from_pragma("wal"), Some(JournalMode::Wal));
        assert_eq!(JournalMode::from_pragma("WAL"), Some(JournalMode::Wal));
        assert_eq!(
            JournalMode::from_pragma("delete"),
            Some(JournalMode::Rollback)
        );
        assert_eq!(
            JournalMode::from_pragma("truncate"),
            Some(JournalMode::Rollback)
        );
        assert_eq!(JournalMode::from_pragma("nonsense"), None);
        // No journal at all is not a rollback journal: it is converted too.
        assert_eq!(JournalMode::from_pragma("memory"), None);
        assert_eq!(JournalMode::from_pragma("off"), None);
    }

    #[test]
    fn the_notice_names_what_decided_the_rollback_journal() {
        let fs = NetworkFilesystem {
            kind: "lustre".into(),
            mount_point: PathBuf::from("/scratch"),
            options: Vec::new(),
        };
        assert_eq!(journal_notice(JournalMode::Wal, Some(&fs)), None);
        let on_fs = journal_notice(JournalMode::Rollback, Some(&fs)).unwrap();
        assert!(on_fs.contains("lustre"), "{on_fs}");
        let forced = journal_notice(JournalMode::Rollback, None).unwrap();
        assert!(forced.contains(JOURNAL_ENV), "{forced}");
    }

    #[test]
    fn the_lock_failure_message_names_the_filesystem_path_and_option() {
        for (kind, option) in [("lustre", "flock"), ("nfs4", "lockd")] {
            let fs = NetworkFilesystem {
                kind: kind.into(),
                mount_point: PathBuf::from("/scratch"),
                options: Vec::new(),
            };
            let msg = lock_failure_message(
                &fs,
                Path::new("/scratch/p/.oxymake/state.db"),
                LockKind::Fcntl,
            );
            assert!(msg.contains(kind), "{msg}");
            assert!(msg.contains("/scratch/p/.oxymake/state.db"), "{msg}");
            assert!(msg.contains(option), "{msg}");
            // A lost line continuation leaves the indentation in the text.
            assert!(!msg.contains("  "), "{msg}");
        }
    }

    #[test]
    fn an_escape_that_cuts_a_character_does_not_panic() {
        // The kernel escapes every backslash, so this cannot come from
        // `/proc`; the function is public and takes any text.
        assert_eq!(unescape_octal("/mnt/\\abé"), "/mnt/\\abé");
        assert_eq!(unescape_octal("/mnt/é\\"), "/mnt/é\\");
        assert_eq!(unescape_octal("/mnt/a\\04"), "/mnt/a\\04");
        // A real escape still works, and a multi-byte name survives.
        assert_eq!(unescape_octal("/mnt/é\\040b"), "/mnt/é b");
    }

    #[test]
    fn only_a_refused_lock_counts_as_a_missing_lock() {
        let fs = NetworkFilesystem {
            kind: "lustre".into(),
            mount_point: PathBuf::from("/scratch"),
            options: vec!["flock".into()],
        };
        assert!(is_missing_lock_failure(&fs, SqliteFailure::LockRefused));
        // A full quota or a server that went away is an I/O error too, and
        // must not send the operator to ask for a mount option.
        assert!(!is_missing_lock_failure(&fs, SqliteFailure::Other));
        // Busy on a mount that serves locks is ordinary contention.
        assert!(!is_missing_lock_failure(&fs, SqliteFailure::Busy));

        let lockless = NetworkFilesystem {
            options: Vec::new(),
            ..fs.clone()
        };
        assert_eq!(lockless.lock_scope(LockKind::Fcntl), LockScope::Absent);
        assert!(is_missing_lock_failure(&lockless, SqliteFailure::Busy));
    }

    fn lustre(option: &str) -> NetworkFilesystem {
        NetworkFilesystem {
            kind: "lustre".into(),
            mount_point: PathBuf::from("/scratch"),
            options: vec![option.into()],
        }
    }

    /// Whether this process has printed `message`.
    fn said(message: &str) -> bool {
        let guard = WARNED.lock().unwrap();
        guard.as_ref().is_some_and(|seen| seen.contains(message))
    }

    #[test]
    fn only_a_lock_that_stops_at_the_node_is_warned_about() {
        let path = Path::new("/scratch/one-node/.oxymake/state.db");
        let warning = node_local_lock_warning(&lustre("localflock"), path, LockKind::Flock);
        for part in ["lustre", "flock", "/scratch/one-node/", "one login node"] {
            assert!(warning.contains(part), "{part} is missing: {warning}");
        }
        assert!(!warning.contains("  "), "{warning}");

        warn_if_node_local(&lustre("flock"), path, LockKind::Flock);
        assert!(!said(&warning), "a lock every host sees needs no warning");
        warn_if_node_local(&lustre("localflock"), path, LockKind::Flock);
        assert!(said(&warning));
    }

    #[test]
    fn a_blocked_conversion_names_the_database_and_what_asked_for_it() {
        let path = Path::new("/scratch/p/.oxymake/state.db");
        let on_fs = wal_conversion_blocked_warning(Some(&lustre("flock")), path);
        let forced = wal_conversion_blocked_warning(None, path);
        assert!(on_fs.contains("lustre"), "{on_fs}");
        assert!(forced.contains(JOURNAL_ENV), "{forced}");
        for message in [on_fs, forced] {
            assert!(message.contains("/scratch/p/.oxymake/state.db"));
            assert!(!message.contains("  "), "{message}");
        }
    }

    /// The only test of this process that touches the variable.
    #[test]
    fn the_variable_forces_the_journal_and_refuses_anything_else() {
        let with = |value: &str| {
            unsafe { std::env::set_var(JOURNAL_ENV, value) };
            let read = journal_override();
            unsafe { std::env::remove_var(JOURNAL_ENV) };
            read
        };
        assert_eq!(with("wal"), Ok(Some(JournalMode::Wal)));
        assert_eq!(with(" Rollback "), Ok(Some(JournalMode::Rollback)));
        let error = with("journal").expect_err("not a journal").to_string();
        assert!(
            error.contains(JOURNAL_ENV) && error.contains("journal"),
            "{error}"
        );
        assert_eq!(journal_override(), Ok(None));
    }

    #[test]
    fn a_path_that_does_not_exist_answers_from_its_nearest_ancestor() {
        let dir = tempfile::TempDir::new().unwrap();
        let real = dir.path().canonicalize().unwrap();
        assert_eq!(canonical_existing(dir.path()), Some(real.clone()));
        assert_eq!(canonical_existing(&dir.path().join("a/b.db")), Some(real));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_mount_table_of_this_process_lists_the_root() {
        let table = mount_table().expect("Linux has /proc/self/mountinfo");
        let mut mounts = table.lines().filter_map(parse_mountinfo_line);
        assert!(
            mounts.any(|entry| entry.mount_point == Path::new("/")),
            "{table}"
        );
    }

    #[test]
    fn warn_once_prints_a_message_once() {
        let unique = format!("warning: test message {}", std::process::id());
        warn_once(&unique);
        warn_once(&unique);
        assert!(said(&unique));
    }

    #[test]
    fn a_local_path_has_no_network_filesystem() {
        let dir = tempfile::TempDir::new().unwrap();
        // A path that does not exist yet answers from its parent.
        assert_eq!(network_filesystem(&dir.path().join("state.db")), None);
    }
}
