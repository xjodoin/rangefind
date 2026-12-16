//! Shared by the native and Wasm hosts, including lazily opened shards.
use crate::{Error, Result};
use semver::Version;
use serde_json::Value;

pub(super) fn check(manifest: &Value) -> Result<()> {
    let Some(raw) = manifest.get("min_rangefind_version") else {
        return Ok(()); // Pre-versioned indexes.
    };
    let minimum = raw
        .as_str()
        .and_then(|s| Version::parse(s).ok())
        .ok_or_else(|| Error::new("Invalid min_rangefind_version in the search index manifest."))?;
    let current = Version::parse(env!("CARGO_PKG_VERSION")).expect("Cargo package version");
    if current.cmp_precedence(&minimum).is_lt() {
        return Err(Error::incompatible_index(&minimum.to_string()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn minimum_is_inclusive_and_compared_numerically() {
        check(&json!({})).unwrap();
        check(&json!({"min_rangefind_version":env!("CARGO_PKG_VERSION")})).unwrap();
        check(&json!({"min_rangefind_version":"1.2.9"})).unwrap();
        let err = check(&json!({"min_rangefind_version":"1.30.0"})).unwrap_err();
        assert_eq!(err.minimum_version(), Some("1.30.0"));
        assert_eq!(err.code(), Some("RANGEFIND_INDEX_INCOMPATIBLE"));
        for invalid in [json!("latest"), json!(123), Value::Null] {
            assert!(check(&json!({"min_rangefind_version":invalid}))
                .unwrap_err()
                .code()
                .is_none());
        }
    }
}
