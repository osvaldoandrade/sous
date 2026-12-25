//! The types against the schemas of `api/openapi/openapi.json`: the same
//! field names, the same required fields, and the same values of each
//! enumeration.

use std::collections::BTreeSet;

use schemars::{JsonSchema, schema_for};
use serde_json::Value;

use super::*;

/// The operations that are not part of the client API.
const EXCLUDED: &[&str] = &["getMetrics", "getOpenAPIJSON", "getOpenAPIYAML"];

fn openapi() -> Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../api/openapi/openapi.json"
    );
    let raw = std::fs::read(path).expect("read api/openapi/openapi.json");
    serde_json::from_slice(&raw).expect("parse api/openapi/openapi.json")
}

fn schema<T: JsonSchema>() -> Value {
    serde_json::to_value(schema_for!(T)).expect("schema as JSON")
}

/// The schema of the Rust type of each schema of the document.
fn rust_schema(name: &str) -> Option<Value> {
    Some(match name {
        "ErrorEnvelope" => schema::<ErrorEnvelope>(),
        "ErrorBody" => schema::<ErrorBody>(),
        "ErrorDetail" => schema::<ErrorDetail>(),
        "ErrorCode" => schema::<ErrorCode>(),
        "WorkflowNonDeterministicError" => schema::<WorkflowNonDeterministicError>(),
        "DeterminismViolation" => schema::<DeterminismViolation>(),
        "HealthStatus" => schema::<HealthStatus>(),
        "ReadyStatus" => schema::<ReadyStatus>(),
        "DeletedStatus" => schema::<DeletedStatus>(),
        "Info" => schema::<Info>(),
        "InfoLimits" => schema::<InfoLimits>(),
        "InfoFeatures" => schema::<InfoFeatures>(),
        "LoginInfo" => schema::<LoginInfo>(),
        "Whoami" => schema::<Whoami>(),
        "CreateFunctionRequest" => schema::<CreateFunctionRequest>(),
        "Function" => schema::<Function>(),
        "FunctionDetail" => schema::<FunctionDetail>(),
        "UploadDraftRequest" => schema::<UploadDraftRequest>(),
        "DraftUploaded" => schema::<DraftUploaded>(),
        "PublishVersionRequest" => schema::<PublishVersionRequest>(),
        "VersionConfig" => schema::<VersionConfig>(),
        "VersionAuthz" => schema::<VersionAuthz>(),
        "Version" => schema::<Version>(),
        "BundleSignature" => schema::<BundleSignature>(),
        "VersionPublished" => schema::<VersionPublished>(),
        "SetAliasRequest" => schema::<SetAliasRequest>(),
        "Alias" => schema::<Alias>(),
        "AliasList" => schema::<List<Alias>>(),
        "FunctionList" => schema::<List<Function>>(),
        "Namespace" => schema::<Namespace>(),
        "NamespaceList" => schema::<List<Namespace>>(),
        "VersionList" => schema::<List<Version>>(),
        "InvokeAPIRequest" => schema::<InvokeAPIRequest>(),
        "InvokeResult" => schema::<InvokeResult>(),
        "InvokeQueued" => schema::<InvokeQueued>(),
        "FunctionResponse" => schema::<FunctionResponse>(),
        "InvocationError" => schema::<InvocationError>(),
        "Activation" => schema::<Activation>(),
        "FunctionRef" => schema::<FunctionRef>(),
        "Trigger" => schema::<Trigger>(),
        "SamplingPolicy" => schema::<SamplingPolicy>(),
        "ActivationLogs" => schema::<ActivationLogs>(),
        "LogEntry" => schema::<LogEntry>(),
        "LogTrailer" => schema::<LogTrailer>(),
        "ActivationList" => schema::<List<Activation>>(),
        "ActivationTree" => schema::<ActivationTree>(),
        "ActivationTreeNode" => schema::<ActivationTreeNode>(),
        "ScheduleRef" => schema::<ScheduleRef>(),
        "CreateScheduleRequest" => schema::<CreateScheduleRequest>(),
        "UpdateScheduleRequest" => schema::<UpdateScheduleRequest>(),
        "Schedule" => schema::<Schedule>(),
        "ScheduleList" => schema::<List<Schedule>>(),
        "WorkerBindingRef" => schema::<WorkerBindingRef>(),
        "CreateWorkerBindingRequest" => schema::<CreateWorkerBindingRequest>(),
        "WorkerBinding" => schema::<WorkerBinding>(),
        "WorkerBindingList" => schema::<List<WorkerBinding>>(),
        "CreateSubscriptionRequest" => schema::<CreateSubscriptionRequest>(),
        "UpdateSubscriptionRequest" => schema::<UpdateSubscriptionRequest>(),
        "Subscription" => schema::<Subscription>(),
        "SubscriptionList" => schema::<List<Subscription>>(),
        "EgressPolicy" => schema::<EgressPolicy>(),
        "AppliedEgressPolicy" => schema::<AppliedEgressPolicy>(),
        "AuditEvent" => schema::<AuditEvent>(),
        "AuditEventList" => schema::<List<AuditEvent>>(),
        "SigningKey" => schema::<SigningKey>(),
        "RotatedSigningKey" => schema::<RotatedSigningKey>(),
        _ => return None,
    })
}

/// Follows `$ref` to `#/components/...` of the document.
fn deref<'a>(doc: &'a Value, value: &'a Value) -> &'a Value {
    let mut value = value;
    while let Some(pointer) = value.get("$ref").and_then(Value::as_str) {
        let pointer = pointer.trim_start_matches('#');
        value = doc
            .pointer(pointer)
            .unwrap_or_else(|| panic!("no {pointer} in the document"));
    }
    value
}

/// The names of the component schemas `value` refers to, directly or through
/// the schemas, responses and bodies it names.
fn referenced(doc: &Value, value: &Value, found: &mut BTreeSet<String>) {
    match value {
        Value::Object(map) => {
            if let Some(pointer) = map.get("$ref").and_then(Value::as_str) {
                if let Some(name) = pointer.strip_prefix("#/components/schemas/") {
                    if !found.insert(name.to_owned()) {
                        return;
                    }
                }
                referenced(doc, deref(doc, value), found);
            }
            for item in map.values() {
                referenced(doc, item, found);
            }
        }
        Value::Array(items) => {
            for item in items {
                referenced(doc, item, found);
            }
        }
        _ => {}
    }
}

/// The properties and the required fields of a schema of the document, the
/// parts of an `allOf` merged.
fn shape(doc: &Value, schema: &Value) -> Option<(BTreeSet<String>, BTreeSet<String>)> {
    let schema = deref(doc, schema);
    let mut properties = BTreeSet::new();
    let mut required = BTreeSet::new();
    let mut parts = vec![schema];
    if let Some(all) = schema.get("allOf").and_then(Value::as_array) {
        parts.extend(all.iter().map(|part| deref(doc, part)));
    }
    let mut any = false;
    for part in parts {
        if let Some(props) = part.get("properties").and_then(Value::as_object) {
            any = true;
            properties.extend(props.keys().cloned());
        }
        if let Some(names) = part.get("required").and_then(Value::as_array) {
            required.extend(names.iter().filter_map(Value::as_str).map(str::to_owned));
        }
    }
    any.then_some((properties, required))
}

/// The properties of a schema of the document, the parts of an `allOf` merged.
fn properties_of<'a>(doc: &'a Value, schema: &'a Value) -> Vec<(&'a String, &'a Value)> {
    let schema = deref(doc, schema);
    let mut parts = vec![schema];
    if let Some(all) = schema.get("allOf").and_then(Value::as_array) {
        parts.extend(all.iter().map(|part| deref(doc, part)));
    }
    parts
        .into_iter()
        .filter_map(|part| part.get("properties").and_then(Value::as_object))
        .flat_map(|props| props.iter())
        .collect()
}

/// A schema generated for a Rust type, through its `$ref`s and the `null` of
/// an `Option`.
fn resolve<'a>(root: &'a Value, value: &'a Value) -> &'a Value {
    let mut value = value;
    loop {
        if let Some(pointer) = value.get("$ref").and_then(Value::as_str) {
            value = root
                .pointer(pointer.trim_start_matches('#'))
                .unwrap_or_else(|| panic!("no {pointer} in the generated schema"));
            continue;
        }
        let branches = value
            .get("anyOf")
            .or_else(|| value.get("oneOf"))
            .and_then(Value::as_array);
        if let Some(branches) = branches {
            let real: Vec<&Value> = branches
                .iter()
                .filter(|b| b.get("type").and_then(Value::as_str) != Some("null"))
                .collect();
            if real.len() == 1 {
                value = real[0];
                continue;
            }
        }
        return value;
    }
}

fn rust_shape(root: &Value, schema: &Value) -> (BTreeSet<String>, BTreeSet<String>) {
    let schema = resolve(root, schema);
    let properties = schema
        .get("properties")
        .and_then(Value::as_object)
        .map(|p| p.keys().cloned().collect())
        .unwrap_or_default();
    let required = schema
        .get("required")
        .and_then(Value::as_array)
        .map(|r| {
            r.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    (properties, required)
}

fn enum_values(schema: &Value) -> Option<BTreeSet<String>> {
    schema.get("enum").and_then(Value::as_array).map(|values| {
        values
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()
    })
}

/// Compares a schema of the document with the generated schema of its Rust
/// type, and the inline objects and enumerations of its properties.
fn compare(
    doc: &Value,
    what: &str,
    openapi: &Value,
    root: &Value,
    rust: &Value,
    strict: bool,
    problems: &mut Vec<String>,
) {
    let openapi = deref(doc, openapi);
    let rust = resolve(root, rust);

    if let Some(expected) = enum_values(openapi) {
        match enum_values(rust) {
            Some(actual) if actual == expected => {}
            actual => problems.push(format!(
                "{what}: enum {expected:?}, the Rust type has {actual:?}"
            )),
        }
    }

    let Some((properties, required)) = shape(doc, openapi) else {
        return;
    };
    let (rust_properties, rust_required) = rust_shape(root, rust);
    if properties != rust_properties {
        problems.push(format!(
            "{what}: fields {properties:?}, the Rust type has {rust_properties:?}"
        ));
    }
    if (strict || !required.is_empty()) && required != rust_required {
        problems.push(format!(
            "{what}: required {required:?}, the Rust type requires {rust_required:?}"
        ));
    }

    let rust_props = resolve(root, rust)
        .get("properties")
        .and_then(Value::as_object);
    for (name, property) in properties_of(doc, openapi) {
        if property.get("$ref").is_some() {
            // Checked as a schema of its own.
            continue;
        }
        let Some(rust_property) = rust_props.and_then(|p| p.get(name)) else {
            continue;
        };
        let inline_object = property.get("properties").is_some() || property.get("allOf").is_some();
        if inline_object || property.get("enum").is_some() {
            compare(
                doc,
                &format!("{what}.{name}"),
                property,
                root,
                rust_property,
                false,
                problems,
            );
        }
    }
}

#[test]
fn every_schema_has_a_rust_type_with_its_fields() {
    let doc = openapi();
    let schemas = doc
        .pointer("/components/schemas")
        .and_then(Value::as_object)
        .expect("components.schemas");

    let mut used = BTreeSet::new();
    let paths = doc.get("paths").and_then(Value::as_object).expect("paths");
    for item in paths.values() {
        for (method, operation) in item.as_object().expect("path item") {
            if !matches!(
                method.as_str(),
                "get" | "put" | "post" | "delete" | "patch" | "head" | "options"
            ) {
                continue;
            }
            let id = operation
                .get("operationId")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if !EXCLUDED.contains(&id) {
                referenced(&doc, operation, &mut used);
            }
        }
    }
    assert!(
        used.len() > 40,
        "found only {} schemas used by the operations",
        used.len()
    );

    let mut problems = Vec::new();
    for name in schemas.keys() {
        let Some(rust) = rust_schema(name) else {
            let use_note = if used.contains(name) {
                "used by an operation"
            } else {
                "unused"
            };
            problems.push(format!("{name} ({use_note}) has no Rust type"));
            continue;
        };
        compare(
            &doc,
            name,
            &schemas[name],
            &rust,
            &rust,
            true,
            &mut problems,
        );
    }
    for name in &used {
        if !schemas.contains_key(name) {
            problems.push(format!("{name} is used but not in components.schemas"));
        }
    }
    assert!(
        problems.is_empty(),
        "{} problems:\n{}",
        problems.len(),
        problems.join("\n")
    );
}

#[test]
fn the_check_finds_what_differs() {
    let doc = openapi();
    let mut problems = Vec::new();
    // A type of other fields.
    let alias = schema::<Alias>();
    compare(
        &doc,
        "Function",
        &doc["components"]["schemas"]["Function"],
        &alias,
        &alias,
        true,
        &mut problems,
    );
    assert_eq!(problems.len(), 2, "{problems:?}");
    // A field that is required in the document but optional in Rust.
    let mut problems = Vec::new();
    let mut function = schema::<Function>();
    function["required"] = serde_json::json!(["tenant"]);
    compare(
        &doc,
        "Function",
        &doc["components"]["schemas"]["Function"],
        &function,
        &function,
        true,
        &mut problems,
    );
    assert_eq!(problems.len(), 1, "{problems:?}");
    // An enumeration with a value less.
    let mut problems = Vec::new();
    let mut request = schema::<CreateScheduleRequest>();
    let defs = request["$defs"].as_object_mut().expect("$defs");
    defs.insert(
        "OverlapPolicy".into(),
        serde_json::json!({"type": "string", "enum": ["skip"]}),
    );
    compare(
        &doc,
        "CreateScheduleRequest",
        &doc["components"]["schemas"]["CreateScheduleRequest"],
        &request,
        &request,
        true,
        &mut problems,
    );
    assert_eq!(problems.len(), 1, "{problems:?}");
}

#[test]
fn the_error_codes_are_those_of_the_document() {
    let doc = openapi();
    let codes: BTreeSet<&str> = doc
        .pointer("/components/schemas/ErrorCode/enum")
        .and_then(Value::as_array)
        .expect("ErrorCode enum")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    let known: BTreeSet<&str> = ErrorCode::KNOWN.iter().copied().collect();
    assert_eq!(codes, known);
    for code in codes {
        assert!(
            !matches!(ErrorCode::from(code), ErrorCode::Other(_)),
            "{code}"
        );
        assert_eq!(ErrorCode::from(code).as_str(), code);
    }
}

#[test]
fn answers_of_the_server_read_back() {
    // What the Go types of package api write, nil slices and maps included.
    let function: FunctionDetail = serde_json::from_str(
        r#"{"function":{"tenant":"acme","namespace":"default","name":"hello","runtime":"cs-js",
            "entry":"function.js","handler":"default","created_at_ms":1,"deleted_at_ms":null},
            "aliases":null,"latest_version":null}"#,
    )
    .expect("function detail");
    assert!(function.aliases.is_empty() && function.latest_version.is_none());

    let key: SigningKey = serde_json::from_str(
        r#"{"kid":"k1","algorithm":"ed25519","public_key":"AAEC","created_at_ms":5}"#,
    )
    .expect("signing key");
    assert_eq!(key.public_key, vec![0, 1, 2]);
    assert_eq!(
        serde_json::to_value(&key).expect("json")["public_key"],
        "AAEC"
    );

    let activation: Activation = serde_json::from_str(
        r#"{"activation_id":"a","tenant":"t","namespace":"n","function":"f","ref":{"function":"f","alias":"prod"},
            "trigger":{"type":"api","source":null},"status":"retrying","start_ms":1,"result_truncated":false}"#,
    )
    .expect("activation");
    assert_eq!(
        activation.status,
        ActivationStatus::Other("retrying".into())
    );
    assert!(activation.status.is_terminal());
    assert!(activation.trigger.source.is_empty());

    let request = CreateScheduleRequest {
        name: "nightly".into(),
        r#ref: FunctionRef::alias("report", "prod"),
        overlap_policy: Some(OverlapPolicy::Skip),
        ..Default::default()
    };
    assert_eq!(
        serde_json::to_value(&request).expect("json"),
        serde_json::json!({"name": "nightly", "ref": {"function": "report", "alias": "prod"}, "overlap_policy": "skip"})
    );
}
