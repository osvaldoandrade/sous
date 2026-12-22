//! Variables, templates and generators.

use std::collections::BTreeMap;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Map, Value};

/// The variables of a run of a scenario, by name: `run`, `env.*`, the
/// scenario's `vars` and what its steps saved.
pub type Vars = BTreeMap<String, Value>;

/// 8 characters from `a-z0-9`, new for each call.
pub fn run_token() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    hasher.write_u128(nanos);
    let mut bits = hasher.finish();
    (0..8)
        .map(|_| {
            let c = ALPHABET[(bits % ALPHABET.len() as u64) as usize];
            bits /= ALPHABET.len() as u64;
            c as char
        })
        .collect()
}

/// A reference `${name}` in a template.
struct Reference<'a> {
    start: usize,
    end: usize,
    name: &'a str,
}

/// The references of a template, in order.
fn references(template: &str) -> Result<Vec<Reference<'_>>, String> {
    let mut found = Vec::new();
    let mut from = 0;
    while let Some(at) = template[from..].find("${") {
        let start = from + at;
        let Some(close) = template[start + 2..].find('}') else {
            return Err(format!("{template:?}: a ${{ is not closed"));
        };
        let end = start + 2 + close + 1;
        found.push(Reference {
            start,
            end,
            name: &template[start + 2..end - 1],
        });
        from = end;
    }
    Ok(found)
}

/// The names of the variables a template refers to.
pub fn names(template: &str) -> Result<Vec<String>, String> {
    Ok(references(template)?
        .into_iter()
        .map(|r| r.name.to_owned())
        .collect())
}

/// The names of the variables the strings of a value refer to.
pub fn names_in(value: &Value, out: &mut Vec<String>) -> Result<(), String> {
    match value {
        Value::String(s) => out.extend(names(s)?),
        Value::Array(items) => {
            for item in items {
                names_in(item, out)?;
            }
        }
        Value::Object(map) => {
            for item in map.values() {
                names_in(item, out)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn lookup<'a>(vars: &'a Vars, name: &str) -> Result<&'a Value, String> {
    vars.get(name)
        .ok_or_else(|| format!("${{{name}}} is not set"))
}

/// The text of a value inside a longer template.
fn text(name: &str, value: &Value) -> Result<String, String> {
    match value {
        Value::String(s) => Ok(s.clone()),
        Value::Bool(b) => Ok(b.to_string()),
        Value::Number(n) => Ok(match (n.as_i64(), n.as_u64(), n.as_f64()) {
            (Some(i), _, _) => i.to_string(),
            (_, Some(u), _) => u.to_string(),
            (_, _, Some(f)) if f.fract() == 0.0 && f.abs() < 9.007_199_254_740_992e15 => {
                format!("{}", f as i64)
            }
            _ => n.to_string(),
        }),
        Value::Null | Value::Array(_) | Value::Object(_) => Err(format!(
            "${{{name}}} holds {}, which cannot be part of a longer template",
            kind(value)
        )),
    }
}

fn kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "an object",
    }
}

/// Evaluates a template: one `${name}` and nothing else takes the value of
/// the variable with its JSON type; any other template is text.
pub fn template(template: &str, vars: &Vars) -> Result<Value, String> {
    let refs = references(template)?;
    if let [only] = refs.as_slice() {
        if only.start == 0 && only.end == template.len() {
            return lookup(vars, only.name).cloned();
        }
    }
    let mut out = String::with_capacity(template.len());
    let mut from = 0;
    for r in refs {
        out.push_str(&template[from..r.start]);
        out.push_str(&text(r.name, lookup(vars, r.name)?)?);
        from = r.end;
    }
    out.push_str(&template[from..]);
    Ok(Value::String(out))
}

/// A template that must give a string, such as a tenant or a namespace.
pub fn template_text(source: &str, vars: &Vars) -> Result<String, String> {
    match template(source, vars)? {
        Value::String(s) => Ok(s),
        other => text(source, &other),
    }
}

/// Evaluates every string of a value as a template: an expectation.
pub fn evaluate(value: &Value, vars: &Vars) -> Result<Value, String> {
    Ok(match value {
        Value::String(s) => template(s, vars)?,
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| evaluate(item, vars))
                .collect::<Result<_, _>>()?,
        ),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| Ok((k.clone(), evaluate(v, vars)?)))
                .collect::<Result<Map<_, _>, String>>()?,
        ),
        other => other.clone(),
    })
}

/// Evaluates the arguments of a step: templates, and generators, objects
/// with one member whose name starts with `$`.
pub fn arguments(value: &Value, vars: &Vars, fixtures: &Path) -> Result<Value, String> {
    Ok(match value {
        Value::String(s) => template(s, vars)?,
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| arguments(item, vars, fixtures))
                .collect::<Result<_, _>>()?,
        ),
        Value::Object(map) => {
            if let Some((name, operand)) = generator(map) {
                let operand = evaluate(operand, vars)?;
                return generate(name, &operand, fixtures);
            }
            Value::Object(
                map.iter()
                    .map(|(k, v)| Ok((k.clone(), arguments(v, vars, fixtures)?)))
                    .collect::<Result<Map<_, _>, String>>()?,
            )
        }
        other => other.clone(),
    })
}

fn generator(map: &Map<String, Value>) -> Option<(&str, &Value)> {
    if map.len() != 1 {
        return None;
    }
    map.iter()
        .next()
        .filter(|(k, _)| k.starts_with('$'))
        .map(|(k, v)| (k.as_str(), v))
}

fn whole_number(value: Option<&Value>, what: &str) -> Result<u64, String> {
    let Some(value) = value else {
        return Ok(0);
    };
    if let Some(n) = value.as_u64() {
        return Ok(n);
    }
    match value.as_f64() {
        Some(f) if f >= 0.0 && f.fract() == 0.0 => Ok(f as u64),
        _ => Err(format!(
            "{what} must be a whole number of 0 or more, not {value}"
        )),
    }
}

/// The value a generator makes.
fn generate(name: &str, operand: &Value, fixtures: &Path) -> Result<Value, String> {
    match name {
        "$base64_fill" => {
            let fill = operand
                .as_object()
                .ok_or_else(|| format!("$base64_fill takes {{bytes, plus}}, not {operand}"))?;
            if !fill.contains_key("bytes") {
                return Err("$base64_fill: bytes is missing".into());
            }
            let bytes = whole_number(fill.get("bytes"), "$base64_fill.bytes")?;
            let plus = whole_number(fill.get("plus"), "$base64_fill.plus")?;
            let total = usize::try_from(bytes + plus).map_err(|e| format!("$base64_fill: {e}"))?;
            Ok(Value::String(STANDARD.encode(vec![b'a'; total])))
        }
        "$fixture_files" => {
            let fixture = operand.as_str().ok_or_else(|| {
                format!("$fixture_files takes the name of a fixture, not {operand}")
            })?;
            fixture_files(&fixtures.join(fixture)).map(Value::Object)
        }
        other => Err(format!("{other} is not a generator")),
    }
}

/// `manifest.json` of a fixture and the file its `entry` names, each in
/// standard base64 by its name.
pub fn fixture_files(dir: &Path) -> Result<Map<String, Value>, String> {
    let read = |name: &str| {
        std::fs::read(dir.join(name)).map_err(|e| format!("read {}: {e}", dir.join(name).display()))
    };
    let manifest = read("manifest.json")?;
    let parsed: Value = serde_json::from_slice(&manifest)
        .map_err(|e| format!("{}/manifest.json: {e}", dir.display()))?;
    let entry = parsed
        .get("entry")
        .and_then(Value::as_str)
        .filter(|e| !e.is_empty())
        .ok_or_else(|| format!("{}/manifest.json names no entry", dir.display()))?;
    let mut files = Map::new();
    files.insert(
        "manifest.json".into(),
        Value::String(STANDARD.encode(&manifest)),
    );
    files.insert(
        entry.to_owned(),
        Value::String(STANDARD.encode(read(entry)?)),
    );
    Ok(files)
}

/// The value at a path of a result: names of members and indexes of arrays,
/// separated by dots, or `.` for the whole result.
pub fn at_path<'a>(result: &'a Value, path: &str) -> Option<&'a Value> {
    if path == "." {
        return Some(result);
    }
    path.split('.').try_fold(result, |value, part| match value {
        Value::Object(map) => map.get(part),
        Value::Array(items) => part.parse::<usize>().ok().and_then(|i| items.get(i)),
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn vars() -> Vars {
        let mut vars = Vars::new();
        vars.insert("run".into(), json!("ab12cd34"));
        vars.insert("env.tenant".into(), json!("acme"));
        vars.insert("n".into(), json!(42));
        vars.insert("half".into(), json!(2.5));
        vars.insert("whole".into(), json!(3.0));
        vars.insert("flag".into(), json!(true));
        vars.insert("obj".into(), json!({"a": [1]}));
        vars
    }

    #[test]
    fn a_whole_reference_keeps_the_type_of_its_value() {
        let vars = vars();
        assert_eq!(template("${n}", &vars), Ok(json!(42)));
        assert_eq!(template("${obj}", &vars), Ok(json!({"a": [1]})));
        assert_eq!(template("${flag}", &vars), Ok(json!(true)));
    }

    #[test]
    fn a_longer_template_is_text() {
        let vars = vars();
        assert_eq!(
            template("conf-${run}-${env.tenant}", &vars),
            Ok(json!("conf-ab12cd34-acme"))
        );
        assert_eq!(
            template("n=${n} h=${half} w=${whole} f=${flag}", &vars),
            Ok(json!("n=42 h=2.5 w=3 f=true"))
        );
        assert_eq!(template("no references", &vars), Ok(json!("no references")));
        assert!(template("x ${obj}", &vars).is_err());
        assert!(
            template("${missing}", &vars)
                .expect_err("unset")
                .contains("missing")
        );
        assert!(
            template("a ${run", &vars)
                .expect_err("open")
                .contains("not closed")
        );
    }

    #[test]
    fn evaluation_reaches_into_objects_and_arrays_and_matchers() {
        let value = json!({"name": "conf-${run}", "list": ["${n}", {"$contains": "${env.tenant}"}], "k": 1});
        assert_eq!(
            evaluate(&value, &vars()),
            Ok(json!({"name": "conf-ab12cd34", "list": [42, {"$contains": "acme"}], "k": 1}))
        );
    }

    #[test]
    fn generators_make_their_values() {
        let fixtures = crate::format::suite_dir().join("fixtures");
        let args = json!({
            "fill": {"$base64_fill": {"bytes": "${n}", "plus": 1}},
            "small": {"$base64_fill": {"bytes": 2}},
            "files": {"$fixture_files": "hello"}
        });
        let made = arguments(&args, &vars(), &fixtures).expect("generated");
        let fill = STANDARD
            .decode(made["fill"].as_str().expect("string"))
            .expect("base64");
        assert_eq!(fill, vec![b'a'; 43]);
        assert_eq!(made["small"], json!("YWE="));
        let files = made["files"].as_object().expect("files");
        assert_eq!(files.len(), 2);
        let manifest = STANDARD
            .decode(files["manifest.json"].as_str().expect("string"))
            .expect("base64");
        assert!(String::from_utf8_lossy(&manifest).contains("\"entry\""));
        assert!(files.contains_key("function.js"));
        assert!(arguments(&json!({"$nope": 1}), &vars(), &fixtures).is_err());
        assert!(arguments(&json!({"$base64_fill": {"plus": 1}}), &vars(), &fixtures).is_err());
    }

    #[test]
    fn a_path_leads_into_a_result() {
        let result = json!({"items": [{"name": "a"}], "limits": {"max": 7}});
        assert_eq!(at_path(&result, "items.0.name"), Some(&json!("a")));
        assert_eq!(at_path(&result, "limits.max"), Some(&json!(7)));
        assert_eq!(at_path(&result, "."), Some(&result));
        assert_eq!(at_path(&result, "items.1.name"), None);
        assert_eq!(at_path(&result, "limits.max.x"), None);
    }

    #[test]
    fn run_tokens_are_eight_characters_and_differ() {
        let a = run_token();
        let b = run_token();
        assert_eq!(a.len(), 8);
        assert!(
            a.chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        );
        assert_ne!(a, b);
    }
}
