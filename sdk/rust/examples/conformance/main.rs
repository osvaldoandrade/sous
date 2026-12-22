//! The conformance runner of the Rust SDK.
//!
//! It runs the scenarios of `sdk/conformance/scenarios.json` against a Sous on
//! the local stack, as `sdk/conformance/README.md` specifies, and prints a
//! line per scenario: `PASS <name>`, or `FAIL <name>: <reason>`. It exits
//! with 1 when a scenario fails, and with 2 when it cannot run: a variable it
//! needs is missing, `scenarios.json` is of another format, or the filter
//! matches no scenario.
//!
//! ```bash
//! env $(hack/stack/stack.sh env | xargs) \
//!   SOUS_CONFORMANCE_BASE_URL=http://127.0.0.1:8080 SOUS_CONFORMANCE_GATEWAY_URL=http://127.0.0.1:8081 \
//!   cargo run --locked --manifest-path sdk/rust/Cargo.toml --example conformance
//! ```
//!
//! `SOUS_CONFORMANCE_RUN`, a regular expression, runs only the scenarios
//! whose names it matches. `SOUS_CONFORMANCE_SUITE` and
//! `SOUS_CONFORMANCE_FIXTURES`, when they are set, name `scenarios.json` and
//! the directory of the fixtures; without them, the runner reads those of
//! `sdk/conformance` in the repository it was built from.

mod dispatch;
mod format;
mod matching;
mod runner;
mod values;

#[cfg(test)]
mod tests;

use std::process::ExitCode;

use regex::Regex;

#[tokio::main]
async fn main() -> ExitCode {
    let ctx = match runner::Context::from_env(|name| std::env::var(name).ok()) {
        Ok(ctx) => ctx,
        Err(why) => {
            eprintln!("conformance: {why}");
            return ExitCode::from(2);
        }
    };
    let path = format::suite_file(|name| std::env::var(name).ok());
    let suite = match format::Suite::load(&path) {
        Ok(suite) => suite,
        Err(why) => {
            eprintln!("conformance: {why}");
            return ExitCode::from(2);
        }
    };
    let filter = match std::env::var("SOUS_CONFORMANCE_RUN") {
        Ok(pattern) if !pattern.is_empty() => match Regex::new(&pattern) {
            Ok(filter) => Some(filter),
            Err(e) => {
                eprintln!("conformance: SOUS_CONFORMANCE_RUN is not a regular expression: {e}");
                return ExitCode::from(2);
            }
        },
        _ => None,
    };

    let mut ran = 0;
    let mut failed = 0;
    for scenario in &suite.scenarios {
        if filter.as_ref().is_some_and(|f| !f.is_match(&scenario.name)) {
            continue;
        }
        ran += 1;
        match runner::run(&ctx, scenario).await {
            Ok(()) => println!("PASS {}", scenario.name),
            Err(why) => {
                failed += 1;
                println!("FAIL {}: {why}", scenario.name);
            }
        }
    }
    if ran == 0 {
        eprintln!("conformance: no scenario matches SOUS_CONFORMANCE_RUN");
        return ExitCode::from(2);
    }
    if failed > 0 {
        eprintln!("conformance: {failed} of {ran} scenarios failed");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
