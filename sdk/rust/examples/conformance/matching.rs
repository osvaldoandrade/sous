//! Outcomes of a call, and whether they meet an expectation.

use std::time::Duration;

use serde_json::Value;

use crate::format::{Expect, ExpectedError, ListExpectation};

/// What a call gave.
#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    /// The method returned; its result as the JSON of the wire.
    Result(Value),
    /// The SDK's error of an answer outside 2xx.
    ApiError {
        status: u16,
        code: String,
        retry_after: Option<Duration>,
    },
    /// Anything else: no answer, an attempt that took too long, an answer the
    /// SDK could not read, or an argument the runner could not give.
    Failure(String),
}

impl Outcome {
    /// The outcome of a call of the SDK.
    pub fn of<T: serde::Serialize>(result: sous_client::Result<T>) -> Outcome {
        match result {
            Ok(value) => match serde_json::to_value(value) {
                Ok(json) => Outcome::Result(json),
                Err(e) => Outcome::Failure(format!("the result is not JSON: {e}")),
            },
            Err(err) => Outcome::from_error(err),
        }
    }

    /// The outcome of an error of the SDK.
    pub fn from_error(err: sous_client::Error) -> Outcome {
        match err {
            sous_client::Error::Api {
                status,
                code,
                retry_after,
                ..
            } => Outcome::ApiError {
                status,
                code: code.as_str().to_owned(),
                retry_after,
            },
            other => Outcome::Failure(chain(&other)),
        }
    }

    /// The outcome, for a report.
    pub fn describe(&self) -> String {
        match self {
            Outcome::Result(value) => format!("the result {}", shorten(&value.to_string())),
            Outcome::ApiError {
                status,
                code,
                retry_after,
            } => {
                let retry = match retry_after {
                    Some(d) => format!("Retry-After {}s", d.as_secs()),
                    None => "no Retry-After".into(),
                };
                format!("the API error {status} {code} with {retry}")
            }
            Outcome::Failure(why) => format!("a failure: {}", shorten(why)),
        }
    }
}

/// An error and its causes, on one line.
fn chain(err: &dyn std::error::Error) -> String {
    let mut text = err.to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        if !text.contains(&cause_text) {
            text.push_str(": ");
            text.push_str(&cause_text);
        }
        source = cause.source();
    }
    text
}

/// Cuts a long text for a report, which is one line.
fn shorten(text: &str) -> String {
    const MAX: usize = 2000;
    let one_line = text.replace('\n', "\\n");
    if one_line.len() <= MAX {
        return one_line;
    }
    let mut end = MAX;
    while !one_line.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}... ({} bytes)", &one_line[..end], one_line.len())
}

/// Whether an outcome meets an expectation; why not, when it does not.
pub fn meets(expect: Option<&Expect>, outcome: &Outcome) -> Result<(), String> {
    if let Outcome::Failure(_) = outcome {
        return Err("a failure never passes".into());
    }
    let Some(expect) = expect else {
        return match outcome {
            Outcome::Result(_) => Ok(()),
            _ => Err("expected a result".into()),
        };
    };
    if let Some(error) = &expect.error {
        return meets_error(error, outcome);
    }
    let Outcome::Result(result) = outcome else {
        return Err("expected a result".into());
    };
    if let Some(expected) = &expect.result {
        if let Some(why) = mismatch(expected, Some(result), "result") {
            return Err(why);
        }
    }
    if let Some(list) = &expect.list {
        meets_list(list, result)?;
    }
    Ok(())
}

fn meets_error(expected: &ExpectedError, outcome: &Outcome) -> Result<(), String> {
    let Outcome::ApiError {
        status,
        code,
        retry_after,
    } = outcome
    else {
        return Err("expected an API error".into());
    };
    if *status != expected.status {
        return Err(format!("expected status {}", expected.status));
    }
    if let Some(want) = &expected.code {
        if want != code {
            return Err(format!("expected code {want}"));
        }
    }
    let present = retry_after.is_some_and(|d| !d.is_zero());
    match expected.retry_after.as_deref() {
        Some("present") if !present => Err("expected a Retry-After".into()),
        Some("absent") if present => Err("expected no Retry-After".into()),
        Some(other) if other != "present" && other != "absent" => Err(format!(
            "retry_after {other:?} is neither present nor absent"
        )),
        _ => Ok(()),
    }
}

fn meets_list(list: &ListExpectation, result: &Value) -> Result<(), String> {
    let items = match result {
        Value::Array(items) => items,
        Value::Object(page) => match page.get("items") {
            Some(Value::Array(items)) => items,
            _ => return Err("the result is not a list: it has no items".into()),
        },
        _ => return Err("the result is not a list".into()),
    };
    if let Some(count) = list.count {
        if items.len() != count {
            return Err(format!("expected {count} items, got {}", items.len()));
        }
    }
    if let Some(min) = list.min_count {
        if items.len() < min {
            return Err(format!(
                "expected at least {min} items, got {}",
                items.len()
            ));
        }
    }
    for wanted in &list.contains {
        if !items.iter().any(|item| matches(wanted, Some(item))) {
            return Err(format!("no item matches {wanted}"));
        }
    }
    for unwanted in &list.excludes {
        if items.iter().any(|item| matches(unwanted, Some(item))) {
            return Err(format!("an item matches {unwanted}"));
        }
    }
    Ok(())
}

/// Whether an object is a matcher: every member's name starts with `$`.
fn is_matcher(map: &serde_json::Map<String, Value>) -> bool {
    !map.is_empty() && map.keys().all(|k| k.starts_with('$'))
}

/// The value a missing member stands for: it matches `null`, `""`, `0`,
/// `false`, `[]` and `{}`, and nothing else.
fn empty(expected: &Value) -> bool {
    match expected {
        Value::Null => true,
        Value::Bool(b) => !b,
        Value::Number(n) => n.as_f64() == Some(0.0),
        Value::String(s) => s.is_empty(),
        Value::Array(items) => items.is_empty(),
        Value::Object(map) => map.is_empty(),
    }
}

fn same_number(a: &serde_json::Number, b: &serde_json::Number) -> bool {
    match (a.as_i64(), b.as_i64()) {
        (Some(x), Some(y)) => x == y,
        _ => match (a.as_u64(), b.as_u64()) {
            (Some(x), Some(y)) => x == y,
            _ => a.as_f64() == b.as_f64(),
        },
    }
}

/// Whether `actual`, a value of a result or `None` for a member it does not
/// have, matches `expected` as a subset.
pub fn matches(expected: &Value, actual: Option<&Value>) -> bool {
    mismatch(expected, actual, "result").is_none()
}

fn show(value: Option<&Value>) -> String {
    match value {
        Some(value) => shorten(&value.to_string()),
        None => "nothing".into(),
    }
}

/// Where and how `actual` does not match `expected`, or `None` when it does.
/// `at` is the path of `actual` in the result, for the report.
pub fn mismatch(expected: &Value, actual: Option<&Value>, at: &str) -> Option<String> {
    if let Value::Object(map) = expected {
        if is_matcher(map) {
            return map
                .iter()
                .find(|(name, operand)| !matcher(name, operand, actual))
                .map(|(name, operand)| {
                    format!("{at}: want {{{name:?}: {operand}}}, got {}", show(actual))
                });
        }
    }
    let Some(actual) = actual else {
        return (!empty(expected)).then(|| format!("{at}: want {expected}, it is missing"));
    };
    match (expected, actual) {
        (Value::Object(want), Value::Object(have)) => want
            .iter()
            .find_map(|(k, v)| mismatch(v, have.get(k), &format!("{at}.{k}"))),
        (Value::Array(want), Value::Array(have)) if want.len() == have.len() => want
            .iter()
            .zip(have)
            .enumerate()
            .find_map(|(i, (w, h))| mismatch(w, Some(h), &format!("{at}[{i}]"))),
        (Value::Number(want), Value::Number(have)) if same_number(want, have) => None,
        (Value::String(want), Value::String(have)) if want == have => None,
        (Value::Bool(want), Value::Bool(have)) if want == have => None,
        (Value::Null, Value::Null) => None,
        _ => Some(format!("{at}: want {expected}, got {}", show(Some(actual)))),
    }
}

fn number(value: &Value) -> Option<f64> {
    value.as_f64()
}

fn matcher(name: &str, operand: &Value, actual: Option<&Value>) -> bool {
    match name {
        "$type" => {
            let actual = actual.unwrap_or(&Value::Null);
            match operand.as_str() {
                Some("string") => actual.is_string(),
                Some("number") => actual.is_number(),
                Some("integer") => {
                    actual.is_i64()
                        || actual.is_u64()
                        || actual.as_f64().is_some_and(|f| f.fract() == 0.0)
                }
                Some("boolean") => actual.is_boolean(),
                Some("object") => actual.is_object(),
                Some("array") => actual.is_array(),
                Some("null") => actual.is_null(),
                _ => false,
            }
        }
        "$contains" => match actual {
            Some(Value::String(text)) => operand.as_str().is_some_and(|part| text.contains(part)),
            Some(Value::Array(items)) => items.iter().any(|item| matches(operand, Some(item))),
            _ => false,
        },
        "$not" => !matches(operand, actual),
        "$len" => match (actual, operand.as_u64()) {
            (Some(Value::Array(items)), Some(n)) => items.len() as u64 == n,
            _ => false,
        },
        "$gte" => match (actual.and_then(number), number(operand)) {
            (Some(have), Some(min)) => have >= min,
            _ => false,
        },
        "$lte" => match (actual.and_then(number), number(operand)) {
            (Some(have), Some(max)) => have <= max,
            _ => false,
        },
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn m(expected: Value, actual: Value) -> bool {
        matches(&expected, Some(&actual))
    }

    #[test]
    fn an_object_matches_as_a_subset() {
        assert!(m(json!({"a": 1}), json!({"a": 1, "b": 2})));
        assert!(m(
            json!({"a": {"b": "x"}}),
            json!({"a": {"b": "x", "c": 1}})
        ));
        assert!(!m(json!({"a": 1}), json!({"a": 2})));
        assert!(!m(json!({"a": 1}), json!([1])));
        assert!(m(json!({}), json!({"anything": true})));
    }

    #[test]
    fn an_array_matches_item_by_item_at_the_same_length() {
        assert!(m(json!([{"a": 1}, 2]), json!([{"a": 1, "b": 0}, 2])));
        assert!(!m(json!([1]), json!([1, 2])));
        assert!(!m(json!([2, 1]), json!([1, 2])));
    }

    #[test]
    fn numbers_match_by_value() {
        assert!(m(json!(1), json!(1.0)));
        assert!(m(json!(1.5), json!(1.5)));
        assert!(!m(json!(1), json!("1")));
        assert!(m(json!(null), json!(null)));
        assert!(!m(json!(null), json!(0)));
    }

    #[test]
    fn a_missing_member_matches_the_empty_values_only() {
        for empty in [
            json!(null),
            json!(""),
            json!(0),
            json!(false),
            json!([]),
            json!({}),
        ] {
            assert!(m(json!({"x": empty}), json!({})), "{empty}");
        }
        for full in [
            json!("a"),
            json!(1),
            json!(true),
            json!([1]),
            json!({"a": 1}),
        ] {
            assert!(!m(json!({"x": full}), json!({})), "{full}");
        }
    }

    #[test]
    fn a_mismatch_says_where() {
        let result = json!({"items": [{"name": "a"}], "status": "ok"});
        assert_eq!(
            mismatch(&json!({"status": "ready"}), Some(&result), "result"),
            Some("result.status: want \"ready\", got \"ok\"".into())
        );
        assert_eq!(
            mismatch(&json!({"items": [{"name": "b"}]}), Some(&result), "result"),
            Some("result.items[0].name: want \"b\", got \"a\"".into())
        );
        assert_eq!(
            mismatch(&json!({"next": "x"}), Some(&result), "result"),
            Some("result.next: want \"x\", it is missing".into())
        );
        assert!(
            mismatch(
                &json!({"status": {"$type": "integer"}}),
                Some(&result),
                "result"
            )
            .is_some_and(|why| why.starts_with("result.status: want {\"$type\": \"integer\"}"))
        );
        assert_eq!(
            mismatch(&json!({"status": "ok"}), Some(&result), "result"),
            None
        );
    }

    #[test]
    fn matchers() {
        assert!(m(json!({"$type": "string"}), json!("x")));
        assert!(m(json!({"$type": "integer"}), json!(3)));
        assert!(m(json!({"$type": "integer"}), json!(3.0)));
        assert!(!m(json!({"$type": "integer"}), json!(3.5)));
        assert!(m(json!({"$type": "number"}), json!(3.5)));
        assert!(m(json!({"x": {"$type": "null"}}), json!({})));
        assert!(m(json!({"$type": "array"}), json!([])));
        assert!(m(json!({"$type": "object"}), json!({})));
        assert!(m(json!({"$type": "boolean"}), json!(false)));

        assert!(m(json!({"$contains": "ell"}), json!("hello")));
        assert!(m(
            json!({"$contains": {"a": 1}}),
            json!([{"a": 2}, {"a": 1, "b": 3}])
        ));
        assert!(!m(json!({"$contains": "z"}), json!(["a"])));
        assert!(!m(json!({"x": {"$contains": "a"}}), json!({})));

        assert!(m(json!({"$type": "string", "$not": ""}), json!("x")));
        assert!(!m(json!({"$type": "string", "$not": ""}), json!("")));
        assert!(!m(json!({"x": {"$type": "string", "$not": ""}}), json!({})));
        assert!(m(
            json!({"$contains": "a", "$not": {"$contains": "b"}}),
            json!(["a", "c"])
        ));

        assert!(m(json!({"$len": 2}), json!([1, 2])));
        assert!(!m(json!({"$len": 2}), json!([1])));
        assert!(!m(json!({"x": {"$len": 0}}), json!({})));
        assert!(m(json!({"$gte": 1, "$lte": 3}), json!(2)));
        assert!(!m(json!({"$gte": 3}), json!(2)));
        assert!(!m(json!({"x": {"$gte": 0}}), json!({})));
        assert!(!m(json!({"$unknown": 1}), json!(1)));
    }

    fn expect(json: Value) -> Expect {
        serde_json::from_value(json).expect("expect")
    }

    #[test]
    fn an_expectation_of_a_result_and_a_list() {
        let result =
            Outcome::Result(json!({"items": [{"name": "a"}, {"name": "b"}], "next_cursor": ""}));
        assert!(meets(None, &result).is_ok());
        assert!(
            meets(
                Some(&expect(json!({"result": {"next_cursor": ""}}))),
                &result
            )
            .is_ok()
        );
        let list = |l: Value| expect(json!({"list": l}));
        assert!(meets(Some(&list(json!({"count": 2, "min_count": 1}))), &result).is_ok());
        assert!(meets(Some(&list(json!({"count": 3}))), &result).is_err());
        assert!(meets(Some(&list(json!({"min_count": 3}))), &result).is_err());
        assert!(meets(Some(&list(json!({"contains": [{"name": "b"}]}))), &result).is_ok());
        assert!(meets(Some(&list(json!({"contains": [{"name": "c"}]}))), &result).is_err());
        assert!(meets(Some(&list(json!({"excludes": [{"name": "c"}]}))), &result).is_ok());
        assert!(meets(Some(&list(json!({"excludes": [{"name": "a"}]}))), &result).is_err());
        assert!(
            meets(
                Some(&list(json!({"count": 1}))),
                &Outcome::Result(json!(["x"]))
            )
            .is_ok()
        );
        assert!(
            meets(
                Some(&list(json!({"count": 1}))),
                &Outcome::Result(json!("x"))
            )
            .is_err()
        );
    }

    #[test]
    fn an_expectation_of_an_error() {
        let error = Outcome::ApiError {
            status: 429,
            code: "CS_RATE_LIMITED".into(),
            retry_after: Some(Duration::from_secs(1)),
        };
        let e = |v: Value| expect(json!({"error": v}));
        assert!(meets(Some(&e(json!({"status": 429}))), &error).is_ok());
        assert!(
            meets(
                Some(&e(
                    json!({"status": 429, "code": "CS_RATE_LIMITED", "retry_after": "present"})
                )),
                &error
            )
            .is_ok()
        );
        assert!(
            meets(
                Some(&e(json!({"status": 429, "retry_after": "absent"}))),
                &error
            )
            .is_err()
        );
        assert!(meets(Some(&e(json!({"status": 404}))), &error).is_err());
        assert!(
            meets(
                Some(&e(json!({"status": 429, "code": "CS_NOT_FOUND"}))),
                &error
            )
            .is_err()
        );
        let zero = Outcome::ApiError {
            status: 404,
            code: "CS_NOT_FOUND".into(),
            retry_after: Some(Duration::ZERO),
        };
        assert!(
            meets(
                Some(&e(json!({"status": 404, "retry_after": "absent"}))),
                &zero
            )
            .is_ok()
        );
        // A result where an error is expected, and the other way round.
        assert!(
            meets(
                Some(&e(json!({"status": 404}))),
                &Outcome::Result(json!({}))
            )
            .is_err()
        );
        assert!(meets(None, &zero).is_err());
        assert!(meets(Some(&expect(json!({"result": {}}))), &zero).is_err());
    }

    #[test]
    fn a_failure_never_passes() {
        let failure = Outcome::Failure("connection refused".into());
        assert!(meets(None, &failure).is_err());
        assert!(meets(Some(&expect(json!({"error": {"status": 500}}))), &failure).is_err());
    }
}
