//! The `runtime_env` a Ray submission carries: declared variables and a
//! memory limit.
//!
//! The environment a rule declares is *not* here. Ray's `runtime_env` can
//! name a conda environment or a container image, but what it would do with
//! them differs from what every other executor does with the same rule; since
//! #86 the environment is entered by `ox_core::environment::wrap`, the one
//! wrapper the local, SLURM and Ray backends share, so that a rule means the
//! same thing wherever it is computed.

use std::collections::BTreeMap;

use serde_json::{Value, json};

/// Merge a base `runtime_env` with an overlay (e.g., memory limits from resources).
///
/// The overlay values take precedence. `env_vars` maps are merged by variable
/// name so independent executor features do not discard one another.
pub fn merge_runtime_env(base: Option<Value>, overlay: Option<Value>) -> Option<Value> {
    match (base, overlay) {
        (None, None) => None,
        (Some(b), None) => Some(b),
        (None, Some(o)) => Some(o),
        (Some(Value::Object(mut b)), Some(Value::Object(o))) => {
            for (k, v) in o {
                if k == "env_vars"
                    && let Value::Object(overlay_vars) = &v
                    && let Some(Value::Object(base_vars)) = b.get_mut(&k)
                {
                    base_vars.extend(overlay_vars.clone());
                    continue;
                }
                b.insert(k, v);
            }
            Some(Value::Object(b))
        }
        (_, Some(o)) => Some(o),
    }
}

/// Build a Ray runtime environment from resolved workflow variables.
pub fn declared_env_runtime_env(env: &BTreeMap<String, String>) -> Option<Value> {
    (!env.is_empty()).then(|| json!({ "env_vars": env }))
}

/// Build a `runtime_env` overlay for memory limits from resource mapping.
pub fn memory_runtime_env(memory_bytes: u64) -> Value {
    // Ray's runtime_env doesn't directly limit memory, but we can set
    // environment variables that Ray or user code can respect.
    json!({
        "env_vars": {
            "OXYMAKE_MEMORY_LIMIT_BYTES": memory_bytes.to_string(),
        }
    })
}

/// Build the runtime environment needed by a token-authenticated Ray driver.
///
/// The token is deliberately absent: the driver reads its own cluster-local
/// token using Ray's normal lookup rules.
pub fn ray_auth_runtime_env(token_mode: bool) -> Option<Value> {
    token_mode.then(|| {
        json!({
            "env_vars": {
                "RAY_AUTH_MODE": "token",
            }
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_merge_runtime_env() {
        let base = Some(json!({"pip": ["numpy"]}));
        let overlay = Some(json!({"env_vars": {"FOO": "bar"}}));
        let merged = merge_runtime_env(base, overlay).unwrap();
        assert_eq!(merged["pip"][0], "numpy");
        assert_eq!(merged["env_vars"]["FOO"], "bar");
    }

    #[test]
    fn declared_environment_survives_backend_overlays() {
        let declared = BTreeMap::from([
            ("OMP_NUM_THREADS".into(), "4".into()),
            ("OXYMAKE_MEMORY_LIMIT_BYTES".into(), "user-value".into()),
        ]);
        let runtime = declared_env_runtime_env(&declared);
        let merged = merge_runtime_env(runtime, Some(memory_runtime_env(1024))).unwrap();
        assert_eq!(merged["env_vars"]["OMP_NUM_THREADS"], "4");
        assert_eq!(merged["env_vars"]["OXYMAKE_MEMORY_LIMIT_BYTES"], "1024");
    }

    #[test]
    fn test_merge_none_base() {
        let merged = merge_runtime_env(None, Some(json!({"pip": ["torch"]})));
        assert!(merged.is_some());
    }

    #[test]
    fn test_merge_both_none() {
        assert!(merge_runtime_env(None, None).is_none());
    }
}
