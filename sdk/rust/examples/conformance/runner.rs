//! Runs a scenario: its variables, its steps one after the other, and its
//! cleanup.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use serde_json::Value;
use sous_client::Client;

use crate::dispatch;
use crate::format::{DEFAULT_TIMEOUT_MS, Expect, Scenario, Step};
use crate::matching::{Outcome, meets};
use crate::values::{self, Vars};

/// A principal: the variable of its tenant and of its API key.
struct Principal {
    name: &'static str,
    tenant: &'static str,
    credential: &'static str,
}

/// The principals of the suite, and where the environment gives them.
const PRINCIPALS: &[Principal] = &[
    Principal {
        name: "default",
        tenant: "SOUS_STACK_TENANT",
        credential: "SOUS_STACK_LOGIN_CREDENTIAL",
    },
    Principal {
        name: "reader",
        tenant: "SOUS_STACK_TENANT",
        credential: "SOUS_STACK_READER_CREDENTIAL",
    },
    Principal {
        name: "throttled",
        tenant: "SOUS_STACK_THROTTLED_TENANT",
        credential: "SOUS_STACK_THROTTLED_CREDENTIAL",
    },
    Principal {
        name: "admin",
        tenant: "SOUS_STACK_ADMIN_TENANT",
        credential: "SOUS_STACK_ADMIN_CREDENTIAL",
    },
];

/// The values `${env.<key>}` names, and the variables that hold them.
const ENV_KEYS: &[(&str, &str)] = &[
    ("tenant", "SOUS_STACK_TENANT"),
    ("other_tenant", "SOUS_STACK_OTHER_TENANT"),
    ("throttled_tenant", "SOUS_STACK_THROTTLED_TENANT"),
    ("admin_tenant", "SOUS_STACK_ADMIN_TENANT"),
];

/// What the runner needs to run scenarios: a client per principal, the
/// `env.*` values and the fixtures.
pub struct Context {
    pub principals: BTreeMap<String, Client>,
    pub env: BTreeMap<String, String>,
    pub fixtures: PathBuf,
}

impl Context {
    /// The context the environment describes. It fails, naming every
    /// variable that is missing, when one is.
    pub fn from_env(get: impl Fn(&str) -> Option<String>) -> Result<Context, String> {
        let mut missing = Vec::new();
        let mut need = |name: &str| match get(name).filter(|v| !v.trim().is_empty()) {
            Some(value) => value.trim().to_owned(),
            None => {
                if !missing.iter().any(|m| m == name) {
                    missing.push(name.to_owned());
                }
                String::new()
            }
        };
        let base_url = need("SOUS_CONFORMANCE_BASE_URL");
        let gateway_url = need("SOUS_CONFORMANCE_GATEWAY_URL");
        let mut env = BTreeMap::new();
        for (key, var) in ENV_KEYS {
            env.insert((*key).to_owned(), need(var));
        }
        let mut credentials = Vec::new();
        for principal in PRINCIPALS {
            credentials.push((
                principal,
                need(principal.tenant),
                need(principal.credential),
            ));
        }
        if !missing.is_empty() {
            return Err(format!(
                "the environment does not set {}",
                missing.join(", ")
            ));
        }

        let mut principals = BTreeMap::new();
        for (principal, tenant, credential) in credentials {
            let client = Client::builder()
                .base_url(base_url.as_str())
                .gateway_url(gateway_url.as_str())
                .tenant(tenant)
                .api_key(credential)
                .user_agent("sous-conformance")
                .build()
                .map_err(|e| format!("the client of {}: {e}", principal.name))?;
            principals.insert(principal.name.to_owned(), client);
        }
        Ok(Context {
            principals,
            env,
            fixtures: crate::format::suite_dir().join("fixtures"),
        })
    }

    /// The variables every scenario starts with: `run` and `env.*`.
    fn base_vars(&self) -> Vars {
        let mut vars = Vars::new();
        vars.insert("run".into(), Value::String(values::run_token()));
        for (key, value) in &self.env {
            vars.insert(format!("env.{key}"), Value::String(value.clone()));
        }
        vars
    }

    /// The client of a step: its principal's, for its tenant and namespace.
    fn client(&self, scenario: &Scenario, step: &Step, vars: &Vars) -> Result<Client, String> {
        let principal = step.principal.as_deref().unwrap_or("default");
        let mut client = self
            .principals
            .get(principal)
            .ok_or_else(|| format!("{principal:?} is not a principal of the suite"))?
            .clone();
        if let Some(tenant) = step.tenant.as_deref() {
            client = client.with_tenant(values::template_text(tenant, vars)?);
        }
        if let Some(namespace) = step.namespace.as_deref().or(scenario.namespace.as_deref()) {
            client = client.with_namespace(values::template_text(namespace, vars)?);
        }
        Ok(client)
    }
}

/// Calls the method of a step once, bounded by its timeout.
async fn attempt(
    ctx: &Context,
    client: &Client,
    step: &Step,
    args: &serde_json::Map<String, Value>,
) -> Outcome {
    let timeout = Duration::from_millis(
        step.timeout_ms
            .filter(|t| *t > 0)
            .unwrap_or(DEFAULT_TIMEOUT_MS),
    );
    match tokio::time::timeout(
        timeout,
        dispatch::call(client, &step.call, args, &ctx.fixtures),
    )
    .await
    {
        Ok(outcome) => outcome,
        Err(_) => Outcome::Failure(format!(
            "the attempt took longer than {} ms",
            timeout.as_millis()
        )),
    }
}

/// The arguments of a step, evaluated.
fn arguments(
    ctx: &Context,
    step: &Step,
    vars: &Vars,
) -> Result<serde_json::Map<String, Value>, String> {
    match values::arguments(&Value::Object(step.args.clone()), vars, &ctx.fixtures)? {
        Value::Object(args) => Ok(args),
        other => Err(format!("the arguments are {other}, not an object")),
    }
}

/// The expectation of a step, its templates evaluated.
fn expectation(step: &Step, vars: &Vars) -> Result<Option<Expect>, String> {
    let Some(expect) = &step.expect else {
        return Ok(None);
    };
    let mut expect = expect.clone();
    if let Some(result) = &expect.result {
        expect.result = Some(values::evaluate(result, vars)?);
    }
    if let Some(list) = &mut expect.list {
        list.contains = list
            .contains
            .iter()
            .map(|v| values::evaluate(v, vars))
            .collect::<Result<_, _>>()?;
        list.excludes = list
            .excludes
            .iter()
            .map(|v| values::evaluate(v, vars))
            .collect::<Result<_, _>>()?;
    }
    if let Some(error) = &mut expect.error {
        if let Some(code) = &error.code {
            error.code = Some(values::template_text(code, vars)?);
        }
    }
    Ok(Some(expect))
}

fn describe(expect: Option<&Expect>) -> String {
    match expect {
        None => "a result".into(),
        Some(expect) => serde_json::to_string(expect).unwrap_or_else(|_| format!("{expect:?}")),
    }
}

/// Runs one step, and saves what it says once it has passed.
async fn run_step(
    ctx: &Context,
    scenario: &Scenario,
    step: &Step,
    vars: &mut Vars,
) -> Result<(), String> {
    let client = ctx.client(scenario, step, vars)?;
    let args = arguments(ctx, step, vars)?;
    let expect = expectation(step, vars)?;
    let first = Instant::now();
    let outcome = loop {
        let outcome = attempt(ctx, &client, step, &args).await;
        match meets(expect.as_ref(), &outcome) {
            Ok(()) => break outcome,
            Err(why) => {
                let again = step
                    .eventually
                    .filter(|e| first.elapsed() < Duration::from_millis(e.timeout_ms));
                let Some(eventually) = again else {
                    return Err(format!(
                        "expected {}, got {} ({why})",
                        describe(expect.as_ref()),
                        outcome.describe()
                    ));
                };
                tokio::time::sleep(Duration::from_millis(eventually.interval_ms)).await;
            }
        }
    };
    if !step.save.is_empty() {
        let Outcome::Result(result) = &outcome else {
            return Err("save: the step has no result to save from".into());
        };
        for (name, path) in &step.save {
            let value = values::at_path(result, path)
                .ok_or_else(|| format!("save {name}: the path {path} leads nowhere in {result}"))?;
            vars.insert(name.clone(), value.clone());
        }
    }
    Ok(())
}

/// Whether a cleanup step refers to a variable that is not set, such as one
/// that a step that did not run would have saved.
fn unset_reference(scenario: &Scenario, step: &Step, vars: &Vars) -> Result<bool, String> {
    let mut names = Vec::new();
    values::names_in(&Value::Object(step.args.clone()), &mut names)?;
    for template in [&step.tenant, &step.namespace, &scenario.namespace]
        .into_iter()
        .flatten()
    {
        names.extend(values::names(template)?);
    }
    Ok(names.iter().any(|name| !vars.contains_key(name)))
}

/// Runs a cleanup step: it passes on a result and on a 404.
async fn run_cleanup(
    ctx: &Context,
    scenario: &Scenario,
    step: &Step,
    vars: &Vars,
) -> Result<(), String> {
    if unset_reference(scenario, step, vars)? {
        return Ok(());
    }
    let client = ctx.client(scenario, step, vars)?;
    let args = arguments(ctx, step, vars)?;
    match attempt(ctx, &client, step, &args).await {
        Outcome::Result(_) | Outcome::ApiError { status: 404, .. } => Ok(()),
        other => Err(format!("got {}", other.describe())),
    }
}

/// Runs a scenario. `Err` says why it failed, on one line.
pub async fn run(ctx: &Context, scenario: &Scenario) -> Result<(), String> {
    // A method this runner lacks fails the scenario before it changes
    // anything, rather than halfway.
    for step in scenario.steps.iter().chain(&scenario.cleanup) {
        if !dispatch::METHODS.contains(&step.call.as_str()) {
            return Err(format!("{} is not a method this runner knows", step.call));
        }
    }
    let mut vars = ctx.base_vars();
    let base = vars.clone();
    let mut failure = None;
    for (name, template) in &scenario.vars {
        match values::template(template, &base) {
            Ok(value) => {
                vars.insert(name.clone(), value);
            }
            Err(why) => {
                failure = Some(format!("vars.{name}: {why}"));
                break;
            }
        }
    }
    if failure.is_none() {
        for (i, step) in scenario.steps.iter().enumerate() {
            if let Err(why) = run_step(ctx, scenario, step, &mut vars).await {
                failure = Some(format!("step {} ({}): {why}", i + 1, step.label()));
                break;
            }
        }
    }
    let mut cleanup = Vec::new();
    for (i, step) in scenario.cleanup.iter().enumerate() {
        if let Err(why) = run_cleanup(ctx, scenario, step, &vars).await {
            cleanup.push(format!("cleanup step {} ({}): {why}", i + 1, step.label()));
        }
    }
    match (failure, cleanup.is_empty()) {
        (None, true) => Ok(()),
        (None, false) => Err(cleanup.join("; ")),
        (Some(failure), true) => Err(failure),
        (Some(failure), false) => Err(format!("{failure}; and {}", cleanup.join("; "))),
    }
}
