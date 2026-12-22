//! The crate holds to the host contract of the repository,
//! spec/cs.host.v1.json: the codes of the platform and the context.

use std::collections::BTreeSet;
use std::path::Path;

use serde_json::Value;
use sous_function::{Context, code};

fn contract() -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../../spec/cs.host.v1.json");
    let raw = std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    serde_json::from_slice(&raw).expect("the contract is JSON")
}

fn keys(object: &Value) -> BTreeSet<String> {
    object
        .as_object()
        .expect("an object")
        .keys()
        .cloned()
        .collect()
}

#[test]
fn the_codes_are_those_a_host_call_fails_with() {
    let contract = contract();
    let want = keys(&contract["errors"]["hostCalls"]["codes"]);
    let got: BTreeSet<String> = code::ALL.iter().map(|c| (*c).to_string()).collect();
    assert_eq!(got, want);
}

#[test]
fn the_context_has_the_fields_of_ctx() {
    let contract = contract();
    let ctx = &contract["ctx"];
    let got = keys(&serde_json::to_value(Context::default()).expect("JSON"));
    assert_eq!(got, keys(&ctx["properties"]));
    let required: BTreeSet<String> = ctx["required"]
        .as_array()
        .expect("a list")
        .iter()
        .map(|v| v.as_str().expect("a name").to_string())
        .collect();
    assert_eq!(got, required);
    for nested in ["ref", "trigger", "principal"] {
        let got = keys(&serde_json::to_value(Context::default()).expect("JSON")[nested]);
        assert_eq!(
            got,
            keys(&ctx["properties"][nested]["properties"]),
            "{nested}"
        );
    }
}
