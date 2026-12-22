//! The format of the scenarios, `sous-conformance/v1`, as `sdk/conformance`
//! defines it in `format.go` and `README.md`.
//!
//! A member this runner does not know is refused rather than ignored: a
//! scenario that uses a feature of the format the runner lacks must fail, not
//! pass by skipping it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The version of the format that this runner reads.
pub const FORMAT: &str = "sous-conformance/v1";

/// How long one attempt of a step may take when it says nothing.
pub const DEFAULT_TIMEOUT_MS: u64 = 60_000;

/// The directory of the suite, `sdk/conformance`.
pub fn suite_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../conformance")
}

/// A path the environment gives in variable `name`, or else `default`. An
/// empty value counts as none.
fn path_from_env(get: impl Fn(&str) -> Option<String>, name: &str, default: PathBuf) -> PathBuf {
    get(name)
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .unwrap_or(default)
}

/// `scenarios.json`: `SOUS_CONFORMANCE_SUITE` when it is set, or else the
/// one of the repository.
pub fn suite_file(get: impl Fn(&str) -> Option<String>) -> PathBuf {
    path_from_env(
        get,
        "SOUS_CONFORMANCE_SUITE",
        suite_dir().join("scenarios.json"),
    )
}

/// The directory of the fixtures: `SOUS_CONFORMANCE_FIXTURES` when it is set,
/// or else the one of the repository.
pub fn fixtures_dir(get: impl Fn(&str) -> Option<String>) -> PathBuf {
    path_from_env(
        get,
        "SOUS_CONFORMANCE_FIXTURES",
        suite_dir().join("fixtures"),
    )
}

/// `scenarios.json`: every scenario.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Suite {
    pub format: String,
    pub scenarios: Vec<Scenario>,
}

impl Suite {
    /// Reads a suite and refuses another format.
    pub fn load(path: &Path) -> Result<Suite, String> {
        let raw = std::fs::read(path).map_err(|e| format!("read {}: {e}", path.display()))?;
        let suite: Suite =
            serde_json::from_slice(&raw).map_err(|e| format!("parse {}: {e}", path.display()))?;
        if suite.format != FORMAT {
            return Err(format!(
                "{} is format {:?}; this runner reads {FORMAT:?}",
                path.display(),
                suite.format
            ));
        }
        Ok(suite)
    }
}

/// A scenario: steps against one Sous, and the steps that clean up.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scenario {
    pub name: String,
    /// What the scenario proves; read so that the format is checked, and
    /// left out of the one-line reports.
    #[serde(default)]
    #[allow(dead_code)]
    pub description: String,
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default)]
    pub vars: BTreeMap<String, String>,
    pub steps: Vec<Step>,
    #[serde(default)]
    pub cleanup: Vec<Step>,
}

/// A call of a method and what it must give.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Step {
    #[serde(default)]
    pub name: Option<String>,
    pub call: String,
    #[serde(default, rename = "as")]
    pub principal: Option<String>,
    #[serde(default)]
    pub tenant: Option<String>,
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default)]
    pub args: serde_json::Map<String, Value>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub eventually: Option<Eventually>,
    #[serde(default)]
    pub expect: Option<Expect>,
    #[serde(default)]
    pub save: BTreeMap<String, String>,
}

impl Step {
    /// How the step is named in a report: its call, and its name when it has
    /// one.
    pub fn label(&self) -> String {
        match &self.name {
            Some(name) if !name.is_empty() => format!("{} \"{name}\"", self.call),
            _ => self.call.clone(),
        }
    }
}

/// Try a step again while its outcome does not meet its expectation.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Eventually {
    pub timeout_ms: u64,
    pub interval_ms: u64,
}

/// What a step must give: an error, or a result that matches `result` and
/// meets `list`.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Expect {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub list: Option<ListExpectation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ExpectedError>,
}

/// What the items of a list must be.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ListExpectation {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub count: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_count: Option<usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub contains: Vec<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub excludes: Vec<Value>,
}

/// The API error a step must end with.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExpectedError {
    pub status: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// `present` or `absent`, or no check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_suite_of_the_repository_reads() {
        let suite = Suite::load(&suite_dir().join("scenarios.json")).expect("scenarios.json");
        assert!(!suite.scenarios.is_empty());
        let mut names: Vec<&str> = suite.scenarios.iter().map(|s| s.name.as_str()).collect();
        let len = names.len();
        names.dedup();
        assert_eq!(names.len(), len, "scenario names repeat");
    }

    #[test]
    fn the_environment_may_name_the_suite_and_the_fixtures() {
        let set = |name: &str| match name {
            "SOUS_CONFORMANCE_SUITE" => Some("/srv/suite/scenarios.json".to_owned()),
            "SOUS_CONFORMANCE_FIXTURES" => Some(" /srv/suite/fixtures ".to_owned()),
            _ => None,
        };
        assert_eq!(suite_file(set), PathBuf::from("/srv/suite/scenarios.json"));
        assert_eq!(fixtures_dir(set), PathBuf::from("/srv/suite/fixtures"));

        // Unset or empty, they are those of the repository.
        let unset = |_: &str| None;
        let empty = |_: &str| Some("  ".to_owned());
        for get in [&unset as &dyn Fn(&str) -> Option<String>, &empty] {
            assert_eq!(suite_file(get), suite_dir().join("scenarios.json"));
            assert_eq!(fixtures_dir(get), suite_dir().join("fixtures"));
        }
        assert!(suite_file(unset).is_file());
        assert!(fixtures_dir(unset).join("hello/manifest.json").is_file());
    }

    #[test]
    fn another_format_and_unknown_members_are_refused() {
        let dir =
            std::env::temp_dir().join(format!("sous-conformance-format-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let file = dir.join("s.json");
        std::fs::write(&file, r#"{"format":"sous-conformance/v2","scenarios":[]}"#).expect("write");
        assert!(Suite::load(&file).expect_err("v2").contains("v2"));
        std::fs::write(
            &file,
            r#"{"format":"sous-conformance/v1","scenarios":[{"name":"x","description":"","steps":[{"call":"info.get","retries":3}]}]}"#,
        )
        .expect("write");
        assert!(
            Suite::load(&file)
                .expect_err("unknown member")
                .contains("retries")
        );
        let _ = std::fs::remove_dir_all(dir);
    }
}
