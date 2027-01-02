//! Cache key computation.
//!
//! The cache key uniquely identifies a job's computation by hashing together
//! the rule source, all input content hashes (bound to their paths), the
//! parameter hash, environment content hash, shell executable, and platform.
//! This ensures that any change in inputs, code, or environment produces a
//! different key.
//!
//! # Key format v7 (injective framing)
//!
//! Every field is framed via [`ox_core::hashing`] (length-prefixed tag +
//! presence byte + length-prefixed value), so the encoding is injective:
//! two different [`CacheKeySpec`]s can never serialize to the same byte
//! stream. Input hashes are hashed as `(path, hash)` pairs sorted by path,
//! binding each content hash to the path it was computed for. Optional
//! fields (params, env, shell, platform) carry explicit presence tags, so an absent
//! field never collides with an empty or shifted one.
//!
//! The format version tag is the first framed field. Bumping
//! [`CACHE_KEY_FORMAT_VERSION`] changes every key, so caches written under
//! an older format are cleanly missed (never mis-reused).

use blake3::Hasher;
use ox_core::hashing::{update_field, update_opt_field};
use ox_core::model::{CleanOutputs, ContentHash, EnvSpec, PlatformScope};
use std::path::{Component, Path, PathBuf};

/// Version tag of the cache key format, hashed into every key.
///
/// Bump this whenever the set of hashed ingredients or their encoding
/// changes: old cache entries then become unreachable (clean invalidation)
/// instead of being wrongly reused under the new semantics.
pub const CACHE_KEY_FORMAT_VERSION: &str = "oxymake-cache-key-v7";

/// Express an in-workflow path relative to the workflow root before it enters
/// a cache key.
///
/// This keeps byte-identical checkouts portable across different absolute
/// locations. Both the root and path are normalized lexically first; an
/// existing path and root are additionally canonicalized to account for
/// symlinks. A relative path is interpreted from `workflow_root`, rather than
/// trusted as already in-root. Paths outside the workflow root stay absolute
/// because their location is part of the workflow's dependency.
pub fn workflow_relative_path(path: &Path, workflow_root: &Path) -> String {
    let root = absolute_lexically_normalized(workflow_root);
    let path = if path.is_absolute() {
        lexical_normalize(path)
    } else {
        lexical_normalize(&root.join(path))
    };

    // Canonicalization is deliberately opportunistic: output paths may not
    // exist when a key is computed, while existing inputs must not escape the
    // root through a symlink.
    let root = std::fs::canonicalize(&root)
        .map(|p| lexical_normalize(&p))
        .unwrap_or(root);
    let path = std::fs::canonicalize(&path)
        .map(|p| lexical_normalize(&p))
        .unwrap_or(path);

    path.strip_prefix(&root)
        .unwrap_or(&path)
        .to_string_lossy()
        .to_string()
}

/// Make a path absolute using the process working directory, then resolve
/// lexical `.` and `..` components without requiring it to exist.
fn absolute_lexically_normalized(path: &Path) -> PathBuf {
    let path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    };
    lexical_normalize(&path)
}

/// Resolve lexical `.` and `..` components without following symlinks.
fn lexical_normalize(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            component => normalized.push(component.as_os_str()),
        }
    }
    normalized
}

/// All ingredients of a cache key (format v7).
#[derive(Debug, Clone)]
pub struct CacheKeySpec<'a> {
    /// Serialized execution block (command, inline code, script path +
    /// language, or function reference).
    pub rule_source: &'a str,
    /// `(path, content_hash)` pairs for every content-tracked file:
    /// declared inputs, param files, and the script file in script mode.
    /// Order does not matter — pairs are sorted by path before hashing.
    pub inputs: &'a [(String, ContentHash)],
    /// Hash of the resolved wildcard/parameter values, if any.
    pub params_hash: Option<&'a str>,
    /// Content hash of the environment spec (see [`env_spec_content_hash`]).
    pub env_hash: Option<&'a str>,
    /// Shell executable override (e.g. `/bin/zsh`), if any.
    pub shell_executable: Option<&'a str>,
    /// Declared output cleanup policy.
    pub clean_outputs: CleanOutputs,
    /// Whether the platform value participates in this cache key.
    pub platform_scope: PlatformScope,
    /// Platform string, e.g. `"linux/x86_64"` (see [`current_platform`]).
    pub platform: &'a str,
}

/// Compute the cache key for a job.
///
/// ```text
/// cache_key = blake3(
///     framed(format_version) ‖
///     framed(rule_source)    ‖
///     framed(inputs as sorted (path, hash) pairs) ‖
///     framed_opt(params_hash) ‖
///     framed_opt(env_hash)    ‖
///     framed_opt(shell_executable) ‖
///     framed(clean_outputs) ‖
///     framed_opt(platform)
/// )
/// ```
///
/// Input pairs are sorted by path (then hash) for determinism — the order
/// in which inputs are declared does not affect the cache key. The platform
/// is present under [`PlatformScope::Exact`] and absent under
/// [`PlatformScope::Any`].
pub fn compute_cache_key(spec: &CacheKeySpec<'_>) -> ContentHash {
    let mut hasher = Hasher::new();
    update_field(&mut hasher, "format", CACHE_KEY_FORMAT_VERSION.as_bytes());
    update_field(&mut hasher, "rule", spec.rule_source.as_bytes());

    // Sort (path, hash) pairs by path for determinism, binding each
    // content hash to the path it was computed for.
    let mut sorted: Vec<&(String, ContentHash)> = spec.inputs.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.as_str().cmp(b.1.as_str())));
    update_field(
        &mut hasher,
        "inputs.count",
        &(sorted.len() as u64).to_le_bytes(),
    );
    for (path, hash) in sorted {
        update_field(&mut hasher, "input.path", path.as_bytes());
        update_field(&mut hasher, "input.hash", hash.as_str().as_bytes());
    }

    update_opt_field(&mut hasher, "params", spec.params_hash.map(str::as_bytes));
    update_opt_field(&mut hasher, "env", spec.env_hash.map(str::as_bytes));
    update_opt_field(
        &mut hasher,
        "shell",
        spec.shell_executable.map(str::as_bytes),
    );
    update_field(
        &mut hasher,
        "clean_outputs",
        spec.clean_outputs.to_string().as_bytes(),
    );
    update_opt_field(
        &mut hasher,
        "platform",
        match spec.platform_scope {
            PlatformScope::Any => None,
            _ => Some(spec.platform.as_bytes()),
        },
    );

    ContentHash::from(hasher.finalize())
}

/// The platform string hashed into cache keys: `"<os>/<arch>"`.
///
/// Included so cross-platform caches don't collide (outputs built on
/// macos/aarch64 are not served to linux/x86_64).
pub fn current_platform() -> String {
    format!("{}/{}", std::env::consts::OS, std::env::consts::ARCH)
}

/// Hash an environment spec by *content*, not by its literal serialization.
///
/// For specs that reference a file on disk (uv requirements, conda YAML,
/// nix expression), the file's bytes are hashed alongside the reference,
/// so editing `requirements.txt` invalidates the cache even though the
/// spec string is unchanged. When the reference is not a readable file
/// (e.g. a named conda environment), only the literal reference is hashed.
///
/// For a Nix environment the reference is a flake reference rather than a
/// path: the `#attribute` and `?query` are stripped before it is read, and the
/// bytes of the `flake.nix` it designates and of the `flake.lock` beside it
/// are hashed as well (#112). A reference to something that is not a local
/// path (`github:…`, `nixpkgs#hello`) reads nothing, and a file the flake
/// imports is not read.
///
/// For uv environments, the bytes of every `.python-version` in the process
/// working directory (the workflow root, where `uv run` starts its discovery)
/// and in each of its ancestors are also hashed. This is deliberately a
/// superset of the pin uv selects: which one it reads depends on the command,
/// the uv version and the project or workspace layout, so the key does not
/// re-implement that choice. A pin uv ignores can cost a re-run, never a stale
/// output. Key computation reads the filesystem only and never spawns uv.
///
/// **Documented divergences**:
///
/// - `UV_PYTHON` and changes to the set of installed interpreters are not
///   represented in uv environment hashes. Use a checked-in `.python-version`
///   when interpreter selection must invalidate outputs.
/// - A file a flake `import`s, and the store paths `nix develop` resolves the
///   flake's inputs to, are not represented: only `flake.nix` and `flake.lock`
///   are read.
/// - Container image references (`docker:`, `apptainer:`) are hashed as written
///   — a mutable tag like `python:3.12-slim` is *not* resolved to a digest, so
///   re-tagged images do not invalidate the cache. Pin images by digest
///   (`python@sha256:…`) when this matters. See the paper's limitations section.
pub fn env_spec_content_hash(env: &EnvSpec) -> String {
    let mut hasher = Hasher::new();
    match env {
        EnvSpec::System => {
            update_field(&mut hasher, "env.system", b"");
        }
        EnvSpec::Uv {
            project,
            requirements,
        } => {
            update_opt_field(
                &mut hasher,
                "env.uv.requirements",
                requirements.as_deref().map(str::as_bytes),
            );
            let content = requirements.as_deref().and_then(|r| std::fs::read(r).ok());
            update_opt_field(
                &mut hasher,
                "env.uv.requirements_content",
                content.as_deref(),
            );
            // A project file declares the dependencies just as a
            // requirements file does, so its bytes — and those of the
            // adjacent `uv.lock`, which pins what actually gets installed —
            // must enter the key (issue #8).
            update_opt_field(
                &mut hasher,
                "env.uv.project",
                project.as_deref().map(str::as_bytes),
            );
            let project_content = project.as_deref().and_then(|p| std::fs::read(p).ok());
            update_opt_field(
                &mut hasher,
                "env.uv.project_content",
                project_content.as_deref(),
            );
            let lock_content = project
                .as_deref()
                .map(|p| {
                    std::path::Path::new(p)
                        .parent()
                        .unwrap_or(std::path::Path::new(""))
                        .join("uv.lock")
                })
                .and_then(|lock| std::fs::read(lock).ok());
            update_opt_field(&mut hasher, "env.uv.lock_content", lock_content.as_deref());
            // Issue #18: the interpreter pin selects what the rule runs under.
            if let Ok(cwd) = std::env::current_dir() {
                hash_python_version_pins(&mut hasher, &cwd);
            }
        }
        EnvSpec::Conda { env } => {
            update_field(&mut hasher, "env.conda.spec", env.as_bytes());
            let content = std::fs::read(env).ok();
            update_opt_field(&mut hasher, "env.conda.content", content.as_deref());
        }
        EnvSpec::Docker { image } => {
            update_field(&mut hasher, "env.docker.image", image.as_bytes());
        }
        EnvSpec::Nix { expr } => {
            update_field(&mut hasher, "env.nix.expr", expr.as_bytes());
            let content = std::fs::read(expr).ok();
            update_opt_field(&mut hasher, "env.nix.content", content.as_deref());
            // Issue #112: the reference is a flake reference, not a path.
            // `flake.nix#devShell` names a file the line above cannot read,
            // and `flake.lock` pins what `nix develop` actually installs.
            let base = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
            hash_nix_flake(&mut hasher, expr, &base);
        }
        EnvSpec::Apptainer { image } => {
            update_field(&mut hasher, "env.apptainer.image", image.as_bytes());
        }
    }
    hasher.finalize().to_hex().to_string()
}

/// Hash the flake a Nix reference designates, and the `flake.lock` beside it.
///
/// Both are optional fields, so a flake that appears or is removed changes the
/// hash. Nothing is started and nothing is fetched: an unreadable file is an
/// absent one, as for `uv.lock`. A file the flake imports is not read.
fn hash_nix_flake(hasher: &mut Hasher, reference: &str, base: &Path) {
    let flake = nix_flake_file(reference, base);
    let content = flake.as_deref().and_then(|path| std::fs::read(path).ok());
    update_opt_field(hasher, "env.nix.flake_content", content.as_deref());
    let lock = flake
        .as_deref()
        .and_then(Path::parent)
        .and_then(|directory| std::fs::read(directory.join("flake.lock")).ok());
    update_opt_field(hasher, "env.nix.flake_lock_content", lock.as_deref());
}

/// The `flake.nix` a Nix reference designates, when it names one under `base`.
///
/// The reference is a flake reference, not a path: an `#attribute` and a
/// `?query` are not part of it, except `dir=`, which names a directory inside
/// it. `path:` and `git+file:` are prefixes a path may carry, and any other
/// scheme (`github:`, `git+https:`) names nothing on this machine. A name
/// without a dot is a registry entry: `nixpkgs#hello` reads nothing even
/// beside a `nixpkgs/` directory. A directory is searched for `flake.nix`,
/// then its parents, as Nix does, up to and including the one that holds
/// `.git`.
fn nix_flake_file(reference: &str, base: &Path) -> Option<PathBuf> {
    let reference = reference
        .split_once('#')
        .map_or(reference, |(head, _)| head);
    let (reference, query) = reference.split_once('?').unwrap_or((reference, ""));
    let inner = query
        .split('&')
        .find_map(|pair| pair.strip_prefix("dir="))
        .unwrap_or("");
    let local = ["path://", "path:", "git+file://", "git+file:"]
        .iter()
        .find_map(|scheme| reference.strip_prefix(scheme));
    let reference = local.unwrap_or(reference);
    // `#devShell` alone is the flake of the working directory. A registry
    // name has no dot, so one in the first component makes it a path.
    let written_as_a_path = local.is_some()
        || reference.is_empty()
        || reference.starts_with('/')
        || reference
            .split('/')
            .next()
            .is_some_and(|first| first.contains('.') && !first.contains(':'));
    if !written_as_a_path && reference.contains(':') {
        return None;
    }
    let path = lexical_normalize(&base.join(reference).join(inner));
    let metadata = std::fs::metadata(&path).ok()?;
    if metadata.is_file() {
        return Some(path);
    }
    // A bare name that is not a file is a registry entry, whatever a
    // directory of that name happens to hold.
    if !metadata.is_dir() || !written_as_a_path {
        return None;
    }
    for directory in path.ancestors() {
        let candidate = directory.join("flake.nix");
        if candidate.is_file() {
            return Some(candidate);
        }
        // `.git` is a directory in a checkout and a file in a worktree; the
        // flake Nix reads is never outside the repository.
        if directory.join(".git").exists() {
            break;
        }
    }
    None
}

/// Hash every `.python-version` in `start` and its ancestors, framed by its
/// distance from `start` so a pin moving between directories changes the key.
/// The distance, not the absolute path, is hashed: the key stays independent
/// of where the workflow is checked out.
fn hash_python_version_pins(hasher: &mut Hasher, start: &Path) {
    for (depth, directory) in start.ancestors().enumerate() {
        if let Ok(content) = std::fs::read(directory.join(".python-version")) {
            update_field(
                hasher,
                "env.uv.python_version.depth",
                depth.to_string().as_bytes(),
            );
            update_field(hasher, "env.uv.python_version.content", &content);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ox_core::model::PlatformScope;

    /// Build a spec with a fixed platform so tests are machine-independent.
    fn spec<'a>(
        rule: &'a str,
        inputs: &'a [(String, ContentHash)],
        params: Option<&'a str>,
        env: Option<&'a str>,
    ) -> CacheKeySpec<'a> {
        CacheKeySpec {
            rule_source: rule,
            inputs,
            params_hash: params,
            env_hash: env,
            shell_executable: None,
            clean_outputs: Default::default(),
            platform_scope: Default::default(),
            platform: "linux/x86_64",
        }
    }

    fn pairs(items: &[(&str, &str)]) -> Vec<(String, ContentHash)> {
        items
            .iter()
            .map(|(p, h)| (p.to_string(), ContentHash::from(blake3::hash(h.as_bytes()))))
            .collect()
    }

    #[test]
    fn deterministic_same_inputs() {
        let inputs = pairs(&[("a.txt", "aaa"), ("b.txt", "bbb")]);
        let k1 = compute_cache_key(&spec("echo hello", &inputs, None, None));
        let k2 = compute_cache_key(&spec("echo hello", &inputs, None, None));
        assert_eq!(k1, k2);
    }

    #[test]
    fn order_independent() {
        let inputs_a = pairs(&[("a.txt", "aaa"), ("b.txt", "bbb")]);
        let inputs_b = pairs(&[("b.txt", "bbb"), ("a.txt", "aaa")]);
        let k1 = compute_cache_key(&spec("echo hello", &inputs_a, None, None));
        let k2 = compute_cache_key(&spec("echo hello", &inputs_b, None, None));
        assert_eq!(k1, k2, "input order should not affect cache key");
    }

    #[test]
    fn changes_when_rule_changes() {
        let inputs = pairs(&[("a.txt", "aaa")]);
        let k1 = compute_cache_key(&spec("echo hello", &inputs, None, None));
        let k2 = compute_cache_key(&spec("echo world", &inputs, None, None));
        assert_ne!(k1, k2);
    }

    #[test]
    fn changes_when_inputs_change() {
        let inputs1 = pairs(&[("a.txt", "aaa")]);
        let inputs2 = pairs(&[("a.txt", "bbb")]);
        let k1 = compute_cache_key(&spec("echo hello", &inputs1, None, None));
        let k2 = compute_cache_key(&spec("echo hello", &inputs2, None, None));
        assert_ne!(k1, k2);
    }

    #[test]
    fn changes_with_params() {
        let inputs = pairs(&[("a.txt", "aaa")]);
        let k1 = compute_cache_key(&spec("echo hello", &inputs, None, None));
        let k2 = compute_cache_key(&spec("echo hello", &inputs, Some("param1"), None));
        assert_ne!(k1, k2);
    }

    #[test]
    fn changes_with_env() {
        let inputs = pairs(&[("a.txt", "aaa")]);
        let k1 = compute_cache_key(&spec("echo hello", &inputs, None, None));
        let k2 = compute_cache_key(&spec("echo hello", &inputs, None, Some("env1")));
        assert_ne!(k1, k2);
    }

    #[test]
    fn changes_with_clean_outputs() {
        use ox_core::model::CleanOutputs;
        let mut spec = spec("echo hi", &[], None, None);
        let keys: Vec<_> = [
            CleanOutputs::Always,
            CleanOutputs::OnFailure,
            CleanOutputs::Never,
        ]
        .into_iter()
        .map(|policy| {
            spec.clean_outputs = policy;
            compute_cache_key(&spec)
        })
        .collect();
        assert_ne!(keys[0], keys[1]);
        assert_ne!(keys[0], keys[2]);
        assert_ne!(keys[1], keys[2]);
    }

    #[test]
    fn changes_with_shell_executable() {
        let inputs = pairs(&[("a.txt", "aaa")]);
        let mut s1 = spec("echo hello", &inputs, None, None);
        let mut s2 = s1.clone();
        s1.shell_executable = None;
        s2.shell_executable = Some("/bin/zsh");
        let k1 = compute_cache_key(&s1);
        let k2 = compute_cache_key(&s2);
        assert_ne!(k1, k2, "shell executable must enter the cache key");
    }

    #[test]
    fn changes_with_platform() {
        let inputs = pairs(&[("a.txt", "aaa")]);
        let mut s1 = spec("echo hello", &inputs, None, None);
        let mut s2 = s1.clone();
        s1.platform = "linux/x86_64";
        s2.platform = "macos/aarch64";
        assert_ne!(compute_cache_key(&s1), compute_cache_key(&s2));
    }

    #[test]
    fn platform_any_suppresses_platform_but_nothing_else() {
        let inputs = pairs(&[("a.txt", "aaa")]);

        // (1) INVARIANCE — the key ignores the platform argument under `Any`.
        let mut s1 = spec("echo hello", &inputs, None, None);
        s1.platform_scope = PlatformScope::Any;
        s1.platform = "linux/x86_64";
        let mut s2 = s1.clone();
        s2.platform = "macos/aarch64";
        assert_eq!(compute_cache_key(&s1), compute_cache_key(&s2));

        // (2) NON-COLLAPSE — every remaining ingredient still discriminates under
        //     `Any`; dropping platform did not vacate a framing slot.
        let mut s3 = s1.clone();
        s3.clean_outputs = CleanOutputs::Never;
        assert_ne!(compute_cache_key(&s1), compute_cache_key(&s3));
        let mut s4 = s1.clone();
        s4.shell_executable = Some("/bin/zsh");
        assert_ne!(compute_cache_key(&s1), compute_cache_key(&s4));
        let mut s5 = s1.clone();
        s5.params_hash = Some("p");
        assert_ne!(compute_cache_key(&s1), compute_cache_key(&s5));

        // (3) DEFAULT UNCHANGED — under `Exact`, `golden_key_stability`'s constant
        //     is byte-identical. Asserted by leaving that test untouched: adding
        //     `platform_scope` must NOT change it.
    }

    #[test]
    fn empty_inputs() {
        let k = compute_cache_key(&spec("echo hello", &[], None, None));
        assert_eq!(k.as_str().len(), 64);
    }

    #[test]
    fn workflow_paths_are_relative_to_the_root() {
        let root_a = Path::new("/build/worker-a/project");
        let root_b = Path::new("/home/dev/project");
        assert_eq!(
            workflow_relative_path(&root_a.join("data/input.csv"), root_a),
            workflow_relative_path(&root_b.join("data/input.csv"), root_b),
        );
    }

    #[test]
    fn workflow_path_normalization_keeps_relative_escapes_absolute() {
        let root = Path::new("/workspace/project");

        assert_eq!(
            workflow_relative_path(Path::new("../outside/input.csv"), root),
            "/workspace/outside/input.csv"
        );
        assert_eq!(
            workflow_relative_path(Path::new("data/../input.csv"), root),
            "input.csv"
        );
    }

    #[test]
    fn workflow_path_normalization_keeps_absolute_outside_paths_absolute() {
        let root = Path::new("/workspace/project");

        assert_eq!(
            workflow_relative_path(Path::new("/workspace/project-other/input.csv"), root),
            "/workspace/project-other/input.csv"
        );
    }

    #[cfg(unix)]
    #[test]
    fn workflow_path_normalization_rejects_symlink_escapes() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("workflow");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("input.csv"), "contents").unwrap();
        symlink(&outside, root.join("linked-outside")).unwrap();

        assert_eq!(
            workflow_relative_path(&root.join("linked-outside/input.csv"), &root),
            std::fs::canonicalize(outside.join("input.csv"))
                .unwrap()
                .to_string_lossy(),
        );
    }

    // ── Injectivity (domain separation) — audit B1 ─────────────────────

    /// Bytes must not be able to migrate across the rule/params field
    /// boundary: ("ab", params "c") and ("a", params "bc") are different
    /// job specs and must have different keys.
    #[test]
    fn field_boundary_injective() {
        let k1 = compute_cache_key(&spec("ab", &[], Some("c"), None));
        let k2 = compute_cache_key(&spec("a", &[], Some("bc"), None));
        assert_ne!(k1, k2, "rule/params boundary must be framed");
    }

    /// A value in the params slot must not collide with the same value in
    /// the env slot (presence tags on optional fields).
    #[test]
    fn option_slots_injective() {
        let k1 = compute_cache_key(&spec("rule", &[], Some("x"), None));
        let k2 = compute_cache_key(&spec("rule", &[], None, Some("x")));
        assert_ne!(k1, k2, "params and env slots must be domain-separated");
    }

    /// Input hashes must be framed individually: the multisets
    /// {"aaa", "bbb"} and {"aaab", "bb"} concatenate to the same byte
    /// string after sorting but are different input sets.
    #[test]
    fn input_list_injective() {
        let a = pairs(&[("x", "aaa"), ("y", "bbb")]);
        let b = pairs(&[("x", "aaab"), ("y", "bb")]);
        let k1 = compute_cache_key(&spec("rule", &a, None, None));
        let k2 = compute_cache_key(&spec("rule", &b, None, None));
        assert_ne!(k1, k2, "input hash list must be length-framed");
    }

    /// Path↔content binding: swapping which hash belongs to which path
    /// must change the key, even though the multiset of hashes is equal.
    #[test]
    fn path_content_binding() {
        let a = pairs(&[("x", "aaa"), ("y", "bbb")]);
        let b = pairs(&[("x", "bbb"), ("y", "aaa")]);
        let k1 = compute_cache_key(&spec("rule", &a, None, None));
        let k2 = compute_cache_key(&spec("rule", &b, None, None));
        assert_ne!(k1, k2, "hashes must be bound to their paths");
    }

    /// Absent params must differ from present-but-empty params.
    #[test]
    fn none_differs_from_empty() {
        let k1 = compute_cache_key(&spec("rule", &[], None, None));
        let k2 = compute_cache_key(&spec("rule", &[], Some(""), None));
        assert_ne!(k1, k2, "None and Some(\"\") must hash differently");
    }

    // ── Format stability — golden key ──────────────────────────────────

    /// Golden key for a fixed spec. If this test fails, the cache key
    /// format changed: bump [`CACHE_KEY_FORMAT_VERSION`] (so old caches
    /// are cleanly invalidated) and update this constant.
    #[test]
    fn golden_key_stability() {
        let inputs = pairs(&[
            ("data/a.csv", "1111111111111111"),
            ("data/b.csv", "2222222222222222"),
        ]);
        let key = compute_cache_key(&CacheKeySpec {
            rule_source: r#"{"type":"shell","command":"echo hello"}"#,
            inputs: &inputs,
            params_hash: Some("0123456789abcdef"),
            env_hash: Some("fedcba9876543210"),
            shell_executable: Some("/bin/bash"),
            clean_outputs: Default::default(),
            platform_scope: Default::default(),
            platform: "linux/x86_64",
        });
        assert_eq!(
            key.as_str(),
            "7eb7b98391844dd195a6c5b0c9368ff1e4f5f043f8b144185192e3895426a83c",
            "cache key format drifted — bump CACHE_KEY_FORMAT_VERSION and update the golden value"
        );
    }

    #[test]
    fn golden_key_platform_any_stability() {
        let inputs = pairs(&[
            ("data/a.csv", "1111111111111111"),
            ("data/b.csv", "2222222222222222"),
        ]);
        let key = compute_cache_key(&CacheKeySpec {
            rule_source: r#"{"type":"shell","command":"echo hello"}"#,
            inputs: &inputs,
            params_hash: Some("0123456789abcdef"),
            env_hash: Some("fedcba9876543210"),
            shell_executable: Some("/bin/bash"),
            clean_outputs: Default::default(),
            platform_scope: PlatformScope::Any,
            platform: "linux/x86_64",
        });
        assert_eq!(
            key.as_str(),
            "4b498f88d78d84eb09c5084e3558a35d84992631e4f6329844d0cc851da85389"
        );
    }

    // ── Environment content hashing — audit H4 ─────────────────────────

    #[test]
    fn env_hash_tracks_requirements_content() {
        let dir = tempfile::tempdir().unwrap();
        let req = dir.path().join("requirements.txt");
        std::fs::write(&req, "numpy==1.0").unwrap();
        let env = EnvSpec::Uv {
            project: None,
            requirements: Some(req.display().to_string()),
        };

        let h1 = env_spec_content_hash(&env);
        std::fs::write(&req, "numpy==2.0").unwrap();
        let h2 = env_spec_content_hash(&env);

        assert_ne!(h1, h2, "requirements content must enter the env hash");
    }

    #[test]
    fn env_hash_tracks_project_file_content() {
        // Regression (#8): `environment = { uv = "pyproject.toml" }` used to
        // contribute a constant to the key, so editing `dependencies` never
        // invalidated the rule's outputs.
        let dir = tempfile::tempdir().unwrap();
        let proj = dir.path().join("pyproject.toml");
        std::fs::write(&proj, "[project]\ndependencies = []\n").unwrap();
        let env = EnvSpec::Uv {
            project: Some(proj.display().to_string()),
            requirements: None,
        };

        let h1 = env_spec_content_hash(&env);
        std::fs::write(&proj, "[project]\ndependencies = [\"six\"]\n").unwrap();
        let h2 = env_spec_content_hash(&env);

        assert_ne!(h1, h2, "pyproject.toml content must enter the env hash");
    }

    #[test]
    fn env_hash_tracks_uv_lock_content() {
        let dir = tempfile::tempdir().unwrap();
        let proj = dir.path().join("pyproject.toml");
        std::fs::write(&proj, "[project]\ndependencies = [\"six\"]\n").unwrap();
        let env = EnvSpec::Uv {
            project: Some(proj.display().to_string()),
            requirements: None,
        };

        let h1 = env_spec_content_hash(&env);
        std::fs::write(dir.path().join("uv.lock"), "version = 1\n").unwrap();
        let h2 = env_spec_content_hash(&env);
        assert_ne!(h1, h2, "uv.lock must enter the env hash when present");

        std::fs::write(dir.path().join("uv.lock"), "version = 2\n").unwrap();
        let h3 = env_spec_content_hash(&env);
        assert_ne!(h2, h3, "uv.lock content must enter the env hash");
    }

    // ── Nix flake references — #112 ────────────────────────────────────

    /// The flake part of a Nix environment hash, under a chosen base so that
    /// a relative reference can be tested without moving the process.
    fn flake_hash(reference: &str, base: &Path) -> String {
        let mut hasher = Hasher::new();
        hash_nix_flake(&mut hasher, reference, base);
        hasher.finalize().to_hex().to_string()
    }

    /// A project with a flake and its lock, under `base/<sub>`.
    fn flake_project(base: &Path, sub: &str) -> PathBuf {
        let dir = if sub.is_empty() {
            base.to_path_buf()
        } else {
            base.join(sub)
        };
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("flake.nix"), "{ outputs = _: {}; }\n").unwrap();
        std::fs::write(dir.join("flake.lock"), "{ \"nodes\": {} }\n").unwrap();
        dir
    }

    /// Every form of reference the documentation shows reaches the same
    /// flake: a changed `flake.lock` changes the hash for each of them.
    #[test]
    fn every_local_form_of_nix_reference_reads_the_flake_and_its_lock() {
        let dir = tempfile::tempdir().unwrap();
        let project = flake_project(dir.path(), "");
        let sub = flake_project(dir.path(), "sub");
        let forms: Vec<(String, PathBuf)> = vec![
            (".".into(), project.clone()),
            ("./sub".into(), sub.clone()),
            ("flake.nix#devShell".into(), project.clone()),
            ("./flake.nix".into(), project.clone()),
            (project.display().to_string(), project.clone()),
            (format!("{}#devShell", project.display()), project.clone()),
            (format!("path:{}", sub.display()), sub.clone()),
            ("path:sub".into(), sub.clone()),
            (".?ref=main#devShell".into(), project.clone()),
            (".?ref=main&dir=sub#devShell".into(), sub.clone()),
            (
                format!("git+file://{}?dir=sub", project.display()),
                sub.clone(),
            ),
            ("git+file:.".into(), project.clone()),
            ("#devShell".into(), project.clone()),
        ];
        for (reference, holder) in forms {
            let before = flake_hash(&reference, dir.path());
            let lock = holder.join("flake.lock");
            let kept = std::fs::read(&lock).unwrap();
            std::fs::write(&lock, "{ \"nodes\": { \"x\": {} } }\n").unwrap();
            let after = flake_hash(&reference, dir.path());
            std::fs::write(&lock, kept).unwrap();
            assert_ne!(
                before, after,
                "flake.lock must enter the key for {reference}"
            );
        }
    }

    /// The whole environment hash, not just the helper: the `EnvSpec::Nix`
    /// arm must reach the flake the reference designates. The reference is
    /// absolute, so the result does not depend on the process directory.
    #[test]
    fn the_nix_environment_hash_follows_the_flake_and_its_lock() {
        let dir = tempfile::tempdir().unwrap();
        let project = flake_project(dir.path(), "");
        let env = EnvSpec::Nix {
            expr: format!("{}#devShell", project.join("flake.nix").display()),
        };
        let first = env_spec_content_hash(&env);
        std::fs::write(project.join("flake.lock"), "{ \"nodes\": { \"x\": {} } }\n").unwrap();
        let second = env_spec_content_hash(&env);
        assert_ne!(first, second, "flake.lock must enter the environment hash");
        std::fs::write(project.join("flake.nix"), "{ outputs = _: { x = 1; }; }\n").unwrap();
        assert_ne!(
            second,
            env_spec_content_hash(&env),
            "flake.nix must enter the environment hash"
        );
    }

    #[test]
    fn an_attribute_reference_reads_the_flake_itself() {
        // Regression (#112): `flake.nix#devShell` is not the path of a file,
        // so editing the flake invalidated nothing.
        let dir = tempfile::tempdir().unwrap();
        let project = flake_project(dir.path(), "");
        let before = flake_hash("flake.nix#devShell", dir.path());
        std::fs::write(project.join("flake.nix"), "{ outputs = _: { x = 1; }; }\n").unwrap();
        assert_ne!(before, flake_hash("flake.nix#devShell", dir.path()));
    }

    #[test]
    fn a_flake_that_appears_or_is_removed_changes_the_hash() {
        let dir = tempfile::tempdir().unwrap();
        // The upward search must not leave the temporary directory.
        std::fs::create_dir(dir.path().join(".git")).unwrap();
        let absent = flake_hash(".", dir.path());
        let project = flake_project(dir.path(), "");
        let present = flake_hash(".", dir.path());
        assert_ne!(absent, present, "a flake that appears changes the hash");
        std::fs::remove_file(project.join("flake.lock")).unwrap();
        let without_lock = flake_hash(".", dir.path());
        assert_ne!(present, without_lock, "a removed lock changes the hash");
        std::fs::remove_file(project.join("flake.nix")).unwrap();
        assert_eq!(
            absent,
            flake_hash(".", dir.path()),
            "a removed flake returns the hash to the one with none"
        );
    }

    #[test]
    fn a_remote_nix_reference_reads_nothing() {
        let dir = tempfile::tempdir().unwrap();
        // A registry name is not the directory of that name, even when that
        // directory holds a flake.
        let nixpkgs = flake_project(dir.path(), "nixpkgs");
        for reference in [
            "github:NixOS/nixpkgs#hello",
            "git+https://example.org/nixpkgs",
            "nixpkgs#hello",
            "nixpkgs",
        ] {
            let before = flake_hash(reference, dir.path());
            std::fs::write(nixpkgs.join("flake.lock"), "{ \"nodes\": { \"y\": {} } }\n").unwrap();
            assert_eq!(
                before,
                flake_hash(reference, dir.path()),
                "{reference} must read nothing"
            );
        }
    }

    #[test]
    fn a_directory_without_a_flake_is_searched_upwards_to_the_repository() {
        let dir = tempfile::tempdir().unwrap();
        let root = flake_project(dir.path(), "repo");
        std::fs::write(root.join(".git"), "gitdir: elsewhere\n").unwrap();
        let deep = root.join("a/b");
        std::fs::create_dir_all(&deep).unwrap();
        let reference = format!("path:{}", deep.display());
        let before = flake_hash(&reference, dir.path());
        std::fs::write(root.join("flake.nix"), "{ outputs = _: { x = 1; }; }\n").unwrap();
        assert_ne!(before, flake_hash(&reference, dir.path()));
    }

    #[test]
    fn the_search_stops_at_the_directory_that_holds_git() {
        let dir = tempfile::tempdir().unwrap();
        // The flake is above the repository root: Nix never reaches it.
        let outer = flake_project(dir.path(), "outer");
        let repo = outer.join("repo");
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        let reference = format!("path:{}", repo.display());
        let before = flake_hash(&reference, dir.path());
        std::fs::write(outer.join("flake.nix"), "{ outputs = _: { x = 1; }; }\n").unwrap();
        assert_eq!(before, flake_hash(&reference, dir.path()));
    }

    #[test]
    fn a_nix_reference_to_a_file_that_is_not_a_flake_keeps_its_content() {
        // `nix = "shell.nix"` still hashes the file's bytes, as before #112.
        let dir = tempfile::tempdir().unwrap();
        let shell = dir.path().join("shell.nix");
        std::fs::write(&shell, "{ }\n").unwrap();
        let env = EnvSpec::Nix {
            expr: shell.display().to_string(),
        };
        let before = env_spec_content_hash(&env);
        std::fs::write(&shell, "{ x = 1; }\n").unwrap();
        assert_ne!(before, env_spec_content_hash(&env));
    }

    #[test]
    fn a_flake_changes_no_other_kind_of_environment() {
        // #112 changes the key of Nix rules only. A rule that declares no
        // environment never reaches this function at all: `job_spec_parts`
        // maps over `Option<EnvSpec>`, so its key carries no environment
        // field; the kinds that do reach it must ignore a flake.
        let dir = tempfile::tempdir().unwrap();
        let conda = dir.path().join("environment.yml");
        std::fs::write(&conda, "name: x\n").unwrap();
        let others = [
            EnvSpec::System,
            EnvSpec::Docker {
                image: "python:3.12".into(),
            },
            EnvSpec::Apptainer {
                image: "python.sif".into(),
            },
            EnvSpec::Conda {
                env: conda.display().to_string(),
            },
        ];
        let before: Vec<String> = others.iter().map(env_spec_content_hash).collect();
        flake_project(dir.path(), "");
        let after: Vec<String> = others.iter().map(env_spec_content_hash).collect();
        assert_eq!(before, after);
    }

    fn pins_hash(start: &Path) -> String {
        let mut hasher = Hasher::new();
        hash_python_version_pins(&mut hasher, start);
        hasher.finalize().to_hex().to_string()
    }

    #[test]
    fn python_version_pin_in_workflow_root_changes_hash() {
        // Regression (#18): `uv run` selects the interpreter from
        // `.python-version`, but the pin was absent from the cache key.
        let dir = tempfile::tempdir().unwrap();
        let pin = dir.path().join(".python-version");
        std::fs::write(&pin, "3.11\n").unwrap();
        let h1 = pins_hash(dir.path());
        std::fs::write(&pin, "3.13\n").unwrap();
        assert_ne!(h1, pins_hash(dir.path()));
    }

    #[test]
    fn python_version_pin_above_workflow_root_changes_hash() {
        // uv 0.5.9 reads the workspace-root pin for a member, and a
        // requirements-only run inherits a pin from any ancestor of its
        // working directory: both live above the workflow root.
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("workspace/packages/member");
        std::fs::create_dir_all(&root).unwrap();
        let pin = dir.path().join("workspace/.python-version");
        std::fs::write(&pin, "3.11\n").unwrap();
        let h1 = pins_hash(&root);
        std::fs::write(&pin, "3.13\n").unwrap();
        assert_ne!(h1, pins_hash(&root));
    }

    #[test]
    fn python_version_pin_below_workflow_root_is_not_hashed() {
        // uv starts from the working directory; a pin beside a spec file in
        // a subdirectory is never read by `uv run`.
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("envs")).unwrap();
        let h1 = pins_hash(dir.path());
        std::fs::write(dir.path().join("envs/.python-version"), "3.12\n").unwrap();
        assert_eq!(h1, pins_hash(dir.path()));
    }

    #[test]
    fn python_version_pin_moving_between_levels_changes_hash() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("root");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join(".python-version"), "3.12\n").unwrap();
        let h1 = pins_hash(&root);
        std::fs::remove_file(root.join(".python-version")).unwrap();
        std::fs::write(dir.path().join(".python-version"), "3.12\n").unwrap();
        assert_ne!(h1, pins_hash(&root));
    }

    #[test]
    fn env_hash_distinguishes_variants() {
        let docker = EnvSpec::Docker {
            image: "python:3.12".into(),
        };
        let apptainer = EnvSpec::Apptainer {
            image: "python:3.12".into(),
        };
        assert_ne!(
            env_spec_content_hash(&docker),
            env_spec_content_hash(&apptainer),
            "same reference under different env kinds must differ"
        );
    }

    #[test]
    fn env_hash_missing_file_falls_back_to_literal() {
        let env = EnvSpec::Conda {
            env: "named-env-not-a-file".into(),
        };
        // Must not panic and must be deterministic.
        assert_eq!(env_spec_content_hash(&env), env_spec_content_hash(&env));
    }

    // ── Property tests ─────────────────────────────────────────────────

    mod proptests {
        use super::*;
        use proptest::prelude::*;

        /// Strategy for a hex-like content hash string.
        fn hash_str() -> impl Strategy<Value = String> {
            "[a-f0-9]{8,16}"
        }

        /// Strategy for (path, hash) input pairs with distinct paths.
        fn input_pairs() -> impl Strategy<Value = Vec<(String, ContentHash)>> {
            proptest::collection::btree_map("[a-z/.]{1,12}", hash_str(), 0..8).prop_map(|m| {
                m.into_iter()
                    .map(|(p, h)| (p, ContentHash::from(blake3::hash(h.as_bytes()))))
                    .collect()
            })
        }

        proptest! {
            /// Cache key is deterministic: same inputs always produce the same key.
            #[test]
            fn deterministic(
                rule in "[a-z ]{1,30}",
                inputs in input_pairs(),
                params in proptest::option::of("[a-z0-9]{1,10}"),
                env in proptest::option::of("[a-z0-9]{1,10}"),
                shell in proptest::option::of("[a-z/]{1,12}"),
            ) {
                let s = CacheKeySpec {
                    rule_source: &rule,
                    inputs: &inputs,
                    params_hash: params.as_deref(),
                    env_hash: env.as_deref(),
                    shell_executable: shell.as_deref(),
                    clean_outputs: Default::default(),
                    platform_scope: Default::default(),
                    platform: "linux/x86_64",
                };
                prop_assert_eq!(compute_cache_key(&s), compute_cache_key(&s));
            }

            /// Cache key is order-independent: any permutation of input pairs
            /// produces the same key.
            #[test]
            fn order_independent(
                rule in "[a-z ]{1,30}",
                inputs in input_pairs(),
            ) {
                let mut reversed = inputs.clone();
                reversed.reverse();
                let k1 = compute_cache_key(&spec(&rule, &inputs, None, None));
                let k2 = compute_cache_key(&spec(&rule, &reversed, None, None));
                prop_assert_eq!(k1, k2, "key should be independent of input order");
            }

            /// Changing the rule source changes the cache key.
            #[test]
            fn different_rules_differ(
                rule1 in "[a-z]{1,10}",
                rule2 in "[a-z]{1,10}",
                inputs in input_pairs(),
            ) {
                prop_assume!(rule1 != rule2);
                let k1 = compute_cache_key(&spec(&rule1, &inputs, None, None));
                let k2 = compute_cache_key(&spec(&rule2, &inputs, None, None));
                prop_assert_ne!(k1, k2);
            }

            /// Injectivity on the input axis: two different (path → hash)
            /// maps always produce different keys.
            #[test]
            fn different_inputs_differ(
                rule in "[a-z]{1,10}",
                inputs1 in input_pairs(),
                inputs2 in input_pairs(),
            ) {
                prop_assume!(inputs1 != inputs2);
                let k1 = compute_cache_key(&spec(&rule, &inputs1, None, None));
                let k2 = compute_cache_key(&spec(&rule, &inputs2, None, None));
                prop_assert_ne!(k1, k2);
            }

            /// Injectivity across the optional slots: differing
            /// (params, env, shell) triples produce different keys.
            #[test]
            fn different_option_slots_differ(
                rule in "[a-z]{1,10}",
                params1 in proptest::option::of("[a-z0-9]{0,10}"),
                env1 in proptest::option::of("[a-z0-9]{0,10}"),
                shell1 in proptest::option::of("[a-z/]{0,10}"),
                params2 in proptest::option::of("[a-z0-9]{0,10}"),
                env2 in proptest::option::of("[a-z0-9]{0,10}"),
                shell2 in proptest::option::of("[a-z/]{0,10}"),
            ) {
                prop_assume!((& params1, &env1, &shell1) != (&params2, &env2, &shell2));
                let s1 = CacheKeySpec {
                    rule_source: &rule,
                    inputs: &[],
                    params_hash: params1.as_deref(),
                    env_hash: env1.as_deref(),
                    shell_executable: shell1.as_deref(),
                    clean_outputs: Default::default(),
                    platform_scope: Default::default(),
                    platform: "linux/x86_64",
                };
                let s2 = CacheKeySpec {
                    params_hash: params2.as_deref(),
                    env_hash: env2.as_deref(),
                    shell_executable: shell2.as_deref(),
                    clean_outputs: Default::default(),
                    ..s1.clone()
                };
                prop_assert_ne!(compute_cache_key(&s1), compute_cache_key(&s2));
            }

            /// Cache key is always a 64-character hex string (blake3 output).
            #[test]
            fn key_is_valid_hex_64(
                rule in ".*",
                inputs in input_pairs(),
                params in proptest::option::of(".*"),
                env in proptest::option::of(".*"),
            ) {
                let key = compute_cache_key(&spec(
                    &rule,
                    &inputs,
                    params.as_deref(),
                    env.as_deref(),
                ));
                prop_assert_eq!(key.as_str().len(), 64);
                prop_assert!(
                    key.as_str().chars().all(|c| c.is_ascii_hexdigit()),
                    "key should be hex, got: {}", key.as_str()
                );
            }
        }
    }
}
